// Package preflight is GoArchive 3.0's preflight (spec §8): the checks that run before any
// row is read, chosen by the job's type, over facts from dbsgomysql.
//
// It reads every table's primary key from MySQL, which is the only source of key SQL (R31),
// and returns those definitions with the effective statement caps. The documented
// primary_key, foreign_key and references of the job are checked against the facts; the
// policy checks (permissions, triggers, foreign-key coverage, destination compatibility)
// are the 2.x checks carried over, with the key-shaped ones reworked for composite keys;
// the packet size is 3.0's (M7c).
//
// goarchive never queries information_schema; every schema fact comes from the library.
package preflight

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	dbsrepl "github.com/dbsmedya/dbsgomysql/pkg/replication"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
	"github.com/dbsmedya/goarchive/v3/internal/key"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
)

// Error is a preflight check failure: the schema or the account is not fit for the job.
// A plain error from Run means preflight could not find out.
type Error struct {
	Check   string
	Message string
	Tables  []string
}

func (e *Error) Error() string {
	if len(e.Tables) > 0 {
		return fmt.Sprintf("%s: %s (tables: %v)", e.Check, e.Message, e.Tables)
	}
	return fmt.Sprintf("%s: %s", e.Check, e.Message)
}

// Profile is the subset of checks a job type needs (spec §8.1).
type Profile int

const (
	// ProfileFull is archive: every check.
	ProfileFull Profile = iota
	// ProfileSourceOnly is purge: no destination-table checks. The job schema permission
	// check stays, because tracking lives there.
	ProfileSourceOnly
	// ProfileNonDestructive is copy-only: no delete permission, delete trigger, cascade or
	// self-reference delete-rule checks, and no foreign-key visibility proof.
	ProfileNonDestructive
)

// ProfileFor returns the profile of a job type. validate and dry-run use it too, so a
// purge job is never asked for destination tables (R5).
func ProfileFor(t jobspec.Type) Profile {
	switch t {
	case jobspec.Purge:
		return ProfileSourceOnly
	case jobspec.CopyOnly:
		return ProfileNonDestructive
	default:
		return ProfileFull
	}
}

// Config is one preflight run.
type Config struct {
	Source         *sql.DB
	SourceDatabase string
	// SourceServerUUID is the source's server_uuid, which the engine and validate read before
	// preflight (database.ReadServerIdentity). It is the source's data identity unless the source
	// is an ONLINE member of a group (Identity); empty only in tests that do not read it.
	SourceServerUUID string

	// Destination is the destination connection. Every job type needs it: the tracking
	// tables live in JobSchema on the destination server (spec §6.1), purge included.
	Destination         *sql.DB
	DestinationDatabase string
	JobSchema           string

	// Spec is a job returned by jobspec.Load: validated, with references filled in.
	Spec *jobspec.Spec
	// Verification is the job's effective verification (Spec.EffectiveVerification, after
	// any --verification). A charset difference on a non-key column is fatal unless it is
	// sha256, the only method that would detect a changed value.
	Verification jobspec.Verification
	// ForceTriggers accepts source DELETE triggers (--force-triggers).
	ForceTriggers bool
	// SkipPolicy skips every policy check (--skip-dangerously-validate-preflight-allow-experimental). The key
	// definitions are still read, because the SQL is built from them (spec §8.3).
	SkipPolicy bool
	// AllowMultiPrimary accepts a group that is in multi-primary mode, or whose mode cannot be read
	// (--allow-multi-primary): GROUP_MULTI_PRIMARY_CHECK then says which case it covered and passes (spec §4.6).
	// It is the one bypass of that check, and SkipPolicy does not skip the check.
	AllowMultiPrimary bool
	// Processing is the job's effective processing block (Spec.EffectiveProcessing). The
	// engine sends at most BatchSize keys in a statement, BatchDeleteSize in the source's
	// deletes, so MAX_ALLOWED_PACKET_CHECK bounds each statement there (M7c-F4). Both
	// must be at least 1.
	Processing config.ProcessingConfig

	// Replication is the job's replication block, and ReplicaPools the pools opened on its servers,
	// index-paired with Replication.Servers (database.Manager.Replicas). They matter to an archive and a
	// purge with the block enabled: REPLICATION_TYPE_CHECK reads each `type: group` server through its pool,
	// and the banner needs the block alone (GR C5).
	Replication  config.ReplicationConfig
	ReplicaPools []*sql.DB

	Logger *logger.Logger
	// Banner emits a warning with a run banner's visibility (R45): on stderr and in the log,
	// past the level and file_only. Nil logs it with Logger.Warn (JSN-1).
	Banner func(string)

	// groupRead reads the GroupReplication fact of server i of Replication.Servers. Nil reads it through
	// ReplicaPools; a test supplies the answers.
	groupRead func(ctx context.Context, i int) (dbsrepl.GroupReplication, error)
}

// Result is what a passing preflight learned.
type Result struct {
	// Keys holds every table's primary key as the source reports it, by the job's table
	// name.
	Keys map[string]key.Def
	// Caps are the effective statement caps (spec §4.3), in copy order.
	Caps []Cap
	// Group is what preflight read about Group Replication on both servers, and the source's
	// identity. It is read on every preflight, whatever checks are skipped.
	Group Group
	// DestinationMaxAllowedPacket is the destination's max_allowed_packet as MAX_ALLOWED_PACKET_CHECK read it: the
	// baseline the copy sizes its INSERTs under, with the copy writer's own value (L2). It is 0 when the check did not
	// run (--skip-dangerously-validate-preflight-allow-experimental).
	DestinationMaxAllowedPacket uint64
}

// Run checks the job against both servers and returns the source key definitions.
func Run(ctx context.Context, cfg Config) (*Result, error) {
	if cfg.Source == nil || cfg.SourceDatabase == "" {
		return nil, errors.New("preflight: the source connection and database are required")
	}
	if cfg.Destination == nil || cfg.DestinationDatabase == "" || cfg.JobSchema == "" {
		return nil, errors.New("preflight: the destination connection, database and job schema are required")
	}
	return run(ctx, cfg, newMySQLServer(cfg.Source, cfg.SourceDatabase),
		newMySQLServer(cfg.Destination, cfg.DestinationDatabase))
}

// run is Run over any server pair, so tests can supply facts.
func run(ctx context.Context, cfg Config, src, dst server) (*Result, error) {
	if cfg.Spec == nil {
		return nil, errors.New("preflight: a job is required")
	}
	if cfg.Processing.BatchSize < 1 || cfg.Processing.BatchDeleteSize < 1 {
		return nil, fmt.Errorf("preflight: processing batch_size and batch_delete_size must be at least 1, got %d and %d",
			cfg.Processing.BatchSize, cfg.Processing.BatchDeleteSize)
	}
	if cfg.Logger == nil {
		cfg.Logger = logger.NewDefault()
	}
	if cfg.groupRead == nil {
		cfg.groupRead = poolGroupRead(cfg.ReplicaPools)
	}
	f := newFacts(cfg, src, dst)
	for _, st := range stages(cfg) {
		if !st.enabled {
			continue
		}
		if err := st.run(ctx, f); err != nil {
			return nil, err
		}
	}
	return &Result{Keys: f.keys, Caps: f.caps, Group: f.group, DestinationMaxAllowedPacket: f.dstPacket}, nil
}

// stage is one ordered check. A failure stops the run, so a later check can never report
// ahead of an earlier one.
type stage struct {
	name    string
	enabled bool
	run     func(context.Context, *facts) error
}

// stages is the one registry of check order and applicability.
func stages(cfg Config) []stage {
	profile := ProfileFor(cfg.Spec.Type)
	policy := !cfg.SkipPolicy
	destination := policy && profile != ProfileSourceOnly
	deletes := policy && profile != ProfileNonDestructive
	gated := cfg.Replication.Enabled && profile != ProfileNonDestructive

	return []stage{
		// The group facts come before every other statement, under SkipPolicy too: each side's
		// ReplicationConfig first, judged by the two read-only checks (G9, G13), then the plugin's
		// state on each side, then the view (spec §4.2, In which order; §4.5). The identity and
		// the report depend on them, and no flag skips either check.
		{"ReadOnly", true, checkReadOnly},
		{"GroupFacts", true, readGroupFacts},
		// The mode of each side that is configured for a group (G10), for every job type and under SkipPolicy
		// too: --allow-multi-primary is the one bypass (spec §4.6).
		{"MultiPrimary", true, checkMultiPrimary},
		// A copy-only run on a read-only primary is warned, before its first table read, that a newly elected primary may
		// hold its reads (GR C8). Information, so under SkipPolicy too.
		{"ReadOnlyPrimaryWarning", profile == ProfileNonDestructive, warnReadOnlyPrimary},
		// The replication block's group servers, for the jobs the gate serves: an archive and a purge with
		// the block enabled (GR C5). The check is a policy check; the banner is information and is given
		// whatever is skipped.
		{"ReplicationType", policy && gated, checkReplicationType},
		{"ReplicationBanner", gated, warnUnmonitoredGroup},
		// Each data session's PAD_CHAR_TO_FULL_LENGTH bit, for every job type and under SkipPolicy too: the two
		// servers would return CHAR values differently, and no flag allows it (PAD-1).
		{"PadCharMode", true, checkPadCharMode},

		// Structure first: the earliest actionable failure.
		{"TablesExist", policy, checkTablesExist},
		{"Keys", true, readKeys},
		{"PrimaryKeyColumns", policy, checkPrimaryKeyColumns},
		{"StorageEngine", policy, checkStorageEngine},
		{"RelationKeys", policy, checkRelationKeys},
		// Under SkipPolicy, in RelationKeys' place, the relation's CHAR and VARCHAR rule alone: the loss is silent and no
		// verification sees it (CVR-1). Exactly one of the two runs.
		{"RelationKeyTypes", !policy, checkRelationKeyTypes},
		{"ForeignKeyIndexes", policy, checkForeignKeyIndexes},

		// The tracking schema is on the destination server for every job type.
		{"JobSchemaPermissions", policy, checkJobSchemaPermissions},
		{"DestinationTablesExist", destination, checkDestinationTablesExist},
		{"DestinationStorageEngine", destination, checkDestinationStorageEngine},
		// Every job type, under SkipPolicy too: the loss is silent and no verification sees it
		// (CHS-1).
		{"ColumnCharsets", true, checkColumnCharsets},
		// With the PAD bit on both sides, a job addressing rows by a CHAR column, for every job type and under
		// SkipPolicy too: rows are skipped or lost without an error (PAD-1).
		{"PadCharKeys", true, checkPadCharKeys},
		// Archive and copy-only, under SkipPolicy too: count and none cannot see a JSON value
		// the destination's parser changes, so the operator is told which columns (JSN-1).
		{"JSONVerification", profile != ProfileSourceOnly, checkJSONVerification},
		{"DestinationKeys", destination, checkDestinationKeys},
		{"DestinationSchemaCompatibility", destination, checkDestinationSchemaCompatibility},
		{"DestinationWritePermissions", destination, checkDestinationWritePermissions},
		// Visibility must be proven before the trigger check trusts an empty list (beta audit A2).
		{"DestinationInsertTriggerVisibility", destination, checkDestinationInsertTriggerVisibility},
		{"DestinationInsertTriggers", destination, checkDestinationInsertTriggers},
		// Under SkipPolicy the destination keys are still read, unjudged: the destination
		// statement caps are computed from them (spec §8.3).
		{"DestinationKeyRead", cfg.SkipPolicy && profile != ProfileSourceOnly, readDestinationKeys},

		// Visibility must be proven before coverage relies on the discovered set.
		{"ForeignKeyMetadataVisibility", deletes, checkForeignKeyMetadataVisibility},
		{"ForeignKeyCoverage", policy, checkForeignKeyCoverage},
		{"InternalForeignKeys", policy, checkInternalForeignKeys},
		{"SelfForeignKeys", deletes, checkSelfForeignKeys},

		{"SourceSelectPermissions", policy, checkSourceSelectPermissions},
		{"SourceDeletePermissions", deletes, checkSourceDeletePermissions},
		{"DeleteTriggerVisibility", deletes, checkDeleteTriggerVisibility},
		{"DeleteTriggers", deletes, func(ctx context.Context, f *facts) error {
			return checkDeleteTriggers(ctx, f, cfg.ForceTriggers)
		}},
		{"CascadeRules", deletes, warnCascadeRules},

		{"StatementCaps", true, reportStatementCaps},
		{"MaxAllowedPacket", policy, checkMaxAllowedPacket},
	}
}
