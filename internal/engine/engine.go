// Package engine is GoArchive 3.0's run engine (spec §7): one run loop for the three job
// types, which differ only in the phases of a batch.
//
//	archive:   fetch → discover → [destination tx: copy → verify → log copied] → delete → log completed
//	copy-only: fetch → (resume: drop logged roots) → discover → [destination tx: copy → verify → log completed]
//	purge:     fetch → discover → log deleting → delete → log completed
//
// Startup runs once for every type, in the order spec §7.1 and §6.4 require: preflight,
// the tracking schema, the advisory locks, the job's registry row with its log-key and
// binding checks, then recovery. Keys are tuples throughout (internal/key), and every
// key-addressed statement is checked against the keys it was given (spec §7.1a).
//
// The engine takes open connection pools; the commands (M6) load the configuration, open
// the pools with internal/database and handle signals.
package engine

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/database"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
	"github.com/dbsmedya/goarchive/v3/internal/preflight"
	"github.com/dbsmedya/goarchive/v3/internal/tracking"
	"github.com/dbsmedya/goarchive/v3/internal/tuning"
)

// LagGate is the replication lag gate (internal/replication's *Gate). It applies to archive
// and purge: the engine waits on it before every source delete chunk, in the batch loop and
// in recovery, and before a purge batch logs its roots (spec §6.4, §7.1). stop is the run's
// stop channel: a stop ends a hold, never a pass (LAG-1).
type LagGate interface {
	WaitForLag(ctx context.Context, stop <-chan struct{}) error
}

// Config is one run of one job.
type Config struct {
	// Name and Spec are the job, as jobspec.Document.Job returned it for the subcommand.
	Name string
	Spec *jobspec.Spec

	// Source and Destination are the pools internal/database opened, every session pinned
	// to UTC (spec §4.5). Each pool's DATABASE() is the connection's database.
	Source, Destination *sql.DB
	// JobSchema is destination.job_schema, which holds the tracking tables (spec §6.1).
	JobSchema string

	// Processing is the job's effective processing block (Spec.EffectiveProcessing). It is the
	// run's starting values: preflight proved its statement bounds, and the settings store's
	// ceilings are its sizes.
	Processing config.ProcessingConfig
	// Tuning is the settings store the run reads: batch_size once per batch and per recovery
	// page, batch_delete_size immediately before each DELETE, the sleeps at the start of each
	// sleep and on each change, and the socket pause beside the sentinel file. Nil means a store
	// that never changes, which is the configuration's behaviour. A store must start at the
	// values of Processing.
	Tuning *tuning.Store
	// Verification is the job's effective verification, after any --verification.
	Verification jobspec.Verification
	// DisableForeignKeyChecks is safety.disable_foreign_key_checks: the destination copy
	// runs with FOREIGN_KEY_CHECKS=0.
	DisableForeignKeyChecks bool

	// ForceTriggers and SkipPolicy are preflight's (--force-triggers,
	// --skip-dangerously-validate-preflight-allow-experimental). Neither skips the log-key or binding check (spec §6.4).
	ForceTriggers, SkipPolicy bool
	// AllowMultiPrimary is preflight's (--allow-multi-primary): a group in multi-primary mode, or whose mode cannot
	// be read, is accepted on the source or the destination, with a banner that names the case (spec §4.6).
	AllowMultiPrimary bool

	// Lag is the replication lag gate; nil means none.
	Lag LagGate
	// TellSource is called once, when preflight returns and before the run's first call of Lag, with the source's member
	// id when it is an ONLINE member of a group and "" when it is not: the gate is built before preflight has read the
	// source's facts, and a group server is not judged without them (spec §4.3). The command supplies it when it has
	// built a gate; nil is no telling.
	TellSource func(memberID string)
	// Replication is the job's replication block and ReplicaPools the pools opened on its servers,
	// index-paired with its servers (database.Manager.Replicas): preflight's REPLICATION_TYPE_CHECK and
	// the banner of a member source that no group server watches read them (GR C5). The gate is Lag.
	Replication  config.ReplicationConfig
	ReplicaPools []*sql.DB
	// Stop closes on the first signal: the run stops at the next batch boundary, or at once
	// during a replication hold (LAG-1).
	Stop <-chan struct{}
	// Logger defaults to logger.NewDefault().
	Logger *logger.Logger
	// Banner is preflight's: it emits a warning with a run banner's visibility (JSN-1).
	Banner func(string)
	// Tracker is the run's progress, which the control socket's status reads (TEL-1): the phase, the
	// activity, the counters of committed work and the pause. The command builds it before the socket
	// binds and every run has one; nil means the run keeps its own, which nothing else reads.
	Tracker *Progress
	// Progress is --progress's interval; zero disables it (R50). Out receives the progress
	// lines and defaults to os.Stdout.
	Progress time.Duration
	Out      io.Writer
	// ProgressLog writes --progress as log entries, past the level filter, instead of lines on
	// Out: the log is JSON on the console (spec §3.2 C).
	ProgressLog bool

	began time.Time // Run's start, for --progress's elapsed (spec §3.5)

	// Test seams, nil in production. fault may rewrite a key-addressed statement before it
	// runs (spec §10, key-set tests); at is called at each crash point.
	fault func(*statement)
	at    func(point)
	// preflighted may change preflight's result, for the statement-cap tests.
	preflighted func(*preflight.Result)
	// testWriterPacket lowers the copy writer's max_allowed_packet that the INSERT planner sizes by, so a test splits a
	// group on a server whose packet holds it (L2). The planner takes the smaller of it and the session's; zero is the
	// session's. The long-data threshold follows the packet the planner is given, so a test that sets it uses values the
	// threshold does not move, such as integers, as TestMySQLCopyRollbackOnLateSubInsertFailure does. No configuration,
	// flag or environment sets it.
	testWriterPacket uint64
}

// point is a place in a batch where a crash leaves distinct durable state (spec §10).
type point string

const (
	atCommitted point = "committed" // the destination transaction committed
	atLogged    point = "logged"    // purge: deleting committed, before any delete
	atDeleted   point = "deleted"   // one source delete chunk committed
	atMarked    point = "marked"    // startup: the job is marked running, before its first heartbeat
	atRunning   point = "running"   // startup: the job is marked running and has beaten once

	// A commit's writes are done and it is not committed: the guarded commit's lock check
	// comes next (source-table-locks spec §4 step 4).
	atDeleteWritten point = "delete-written" // a source delete chunk
	atCopyWritten   point = "copy-written"   // the destination copy, its verification and log insert
	atLogWritten    point = "log-written"    // a log-only destination transaction

	// The run's own job-lock session has lost the lock, and its final status is about to be
	// written on a fresh session that takes the lock again first (Codex P1).
	atFinalWrite point = "final-write"

	// The run's work is done and committed, its heartbeat is stopped, and its final status is about to be written
	// (GR C8: a test fails the destination over here, so that the write meets the fence).
	atFinished point = "finished"

	// The boundaries of the delete path, for a test that proves D16's order (spec §4.5): in each
	// deleteTree call, the first DELETE has no sleep before it, and every later one is sleep, gate
	// decision, source session, chunk and statement, in that order. Observation only: nothing waits
	// at them and nothing depends on them.
	atDeleteTree    point = "delete-tree"    // a deleteTree call begins: a batch's or a page's deletes
	atDeleteSleep   point = "delete-sleep"   // the inter-delete sleep begins
	atDeleteSlept   point = "delete-slept"   // the sleep ends
	atDeleteGate    point = "delete-gate"    // the gate decision begins
	atDeleteGated   point = "delete-gated"   // the gate decision returned
	atDeleteSession point = "delete-session" // a source session was taken
	atDeleteIssue   point = "delete-issue"   // the chunk is taken and the statement goes out next
)

// Report is what a run did.
type Report struct {
	Batches   int   // batches processed, including copy-only batches whose roots were all skipped
	Roots     int64 // roots archived, purged or copied
	Skipped   int64 // copy-only resume: roots this job had already copied
	Recovered int64 // logged roots that recovery finished
	Copied    map[string]int64
	Deleted   map[string]int64
	// Conversions are the conversion warnings accepted under verification: none, by table
	// and code. They are counted only for committed batches.
	Conversions map[string]map[uint16]uint64
	// Stopped reports that a graceful stop ended the run before the where range was done.
	Stopped bool
	// Verification is the method the run's copies were verified by; empty for purge.
	Verification jobspec.Verification
	// Verified holds, by table, the copied rows whose verification passed, for committed
	// batches. It is empty when nothing was compared (verification: none, or purge).
	Verified map[string]int64
	// Elapsed is the run's wall time, from Run's start until it returns.
	Elapsed time.Duration
}

func (c *Config) validate() error {
	switch {
	case c.Spec == nil:
		return errors.New("engine: no job")
	case !c.Spec.Type.Valid():
		return fmt.Errorf("engine: job %q has job_type %q", c.Name, c.Spec.Type)
	case c.Source == nil || c.Destination == nil:
		return fmt.Errorf("engine: job %q needs a source and a destination pool", c.Name)
	case c.JobSchema == "":
		return fmt.Errorf("engine: job %q has no job_schema", c.Name)
	case c.Processing.BatchSize < 1 || c.Processing.BatchDeleteSize < 1:
		return fmt.Errorf("engine: job %q needs batch_size and batch_delete_size of at least 1", c.Name)
	case c.Spec.Type != jobspec.Purge && !c.Verification.Valid():
		return fmt.Errorf("engine: job %q has verification %q", c.Name, c.Verification)
	}
	return c.checkTuning()
}

// checkTuning refuses a settings store that starts anywhere but at the job's processing values:
// its starting values are the ceilings of the two sizes, and a ceiling other than the
// configuration would let a size past what preflight proved.
func (c *Config) checkTuning() error {
	if c.Tuning == nil {
		return nil
	}
	st, p := c.Tuning.Start(), c.Processing
	for _, d := range []struct {
		key         tuning.Key
		store, file string
	}{
		{tuning.BatchSize, st.Text(tuning.BatchSize), tuning.Settings{BatchSize: p.BatchSize}.Text(tuning.BatchSize)},
		{tuning.BatchDeleteSize, st.Text(tuning.BatchDeleteSize), tuning.Settings{BatchDeleteSize: p.BatchDeleteSize}.Text(tuning.BatchDeleteSize)},
		{tuning.SleepSeconds, st.Text(tuning.SleepSeconds), tuning.Settings{SleepSeconds: p.SleepSeconds}.Text(tuning.SleepSeconds)},
		{tuning.DeleteSleepSeconds, st.Text(tuning.DeleteSleepSeconds), tuning.Settings{DeleteSleepSeconds: p.DeleteSleepSeconds}.Text(tuning.DeleteSleepSeconds)},
	} {
		if d.store != d.file {
			return fmt.Errorf("engine: job %q: the settings store starts at %s %s, but the job's processing block has %s", c.Name, d.key, d.store, d.file)
		}
	}
	return nil
}

// checkPool refuses a pool too small for a run (M5-F6): a smaller one would wait forever. A loaded
// file is refused earlier, by the same minimums (config.MinSourceConnections,
// config.MinDestinationConnections; POOL-1); this guards a pool that was not built from one.
func (c *Config) checkPool() error {
	if n := c.Source.Stats().MaxOpenConnections; n > 0 && n < config.MinSourceConnections {
		return fmt.Errorf("engine: the source pool allows %d connections, and a run needs at least %d "+
			"(source.max_connections): the source table locks hold one for the whole run while the batch works on another",
			n, config.MinSourceConnections)
	}
	if n := c.Destination.Stats().MaxOpenConnections; n > 0 && n < config.MinDestinationConnections {
		return fmt.Errorf("engine: the destination pool allows %d connections, and a run needs at least %d "+
			"(destination.max_connections): the job lock holds one for the whole run while the registry, the copy "+
			"and the heartbeat use the others", n, config.MinDestinationConnections)
	}
	return nil
}

// Run runs one job: startup, recovery, then batches until the where range is exhausted or a
// graceful stop is requested. It returns what it did, even when it fails part way.
func Run(ctx context.Context, cfg Config) (rep *Report, err error) {
	began := time.Now()
	defer func() {
		if rep != nil {
			rep.Elapsed = time.Since(began)
		}
	}()
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := cfg.checkPool(); err != nil {
		return nil, err
	}
	if cfg.Logger == nil {
		cfg.Logger = logger.NewDefault()
	}
	src, dst, res, err := prepare(ctx, cfg)
	if err != nil {
		return nil, err
	}
	// A run logs its statement caps and its Group Replication block; validate and dry-run print them
	// instead (spec §3.7, §4.7).
	for _, c := range res.Caps {
		cfg.Logger.Infof("Statement cap: %s: %d key tuples per statement", c, c.Tuples)
	}
	logGroupReport(cfg.Logger, res, cfg.Processing)
	// The gate is told whether the source is a member before anything can call it: start is the first step that
	// does, recovery's gate calls included.
	if cfg.TellSource != nil {
		cfg.TellSource(res.Group.SourceMemberID())
	}
	cfg.began = began
	binding, err := bindingOf(cfg.Spec, src, dst, res)
	if err != nil {
		return nil, err
	}
	return start(ctx, cfg, binding, whoOf(src, res), res)
}

// bindingOf is the job binding of a run (spec §4.2, GR C9). Its source value is the source's data identity as preflight
// decided it: the Group Replication group's name when the source is an ONLINE member, the server's uuid otherwise. It is
// never the pool's server_uuid as read, which on a member would bind the job to a server the group may replace, and it is
// never empty: a job cannot be bound to nothing.
func bindingOf(spec *jobspec.Spec, src, dst database.ServerIdentity, res *preflight.Result) (tracking.Binding, error) {
	if res.Group.Identity == "" {
		return tracking.Binding{}, errors.New("engine: preflight returned no data identity for the source (neither a Group Replication " +
			"group's name nor a server_uuid), so the job cannot be bound to it. This run did nothing")
	}
	return tracking.Binding{
		SourceServerUUID: res.Group.Identity, SourceDatabase: src.Schema, DestinationDatabase: dst.Schema,
		Fingerprint: tracking.FingerprintOf(spec),
	}, nil
}

// whoOf is the source as the unfinished-work guard sees it: preflight's identity, the pool's server_uuid and the group name
// configured on the server, in any member state.
func whoOf(src database.ServerIdentity, res *preflight.Result) sourceWho {
	return sourceWho{identity: res.Group.Identity, serverUUID: src.ServerUUID, groupName: res.Group.Source.GroupName}
}

// prepare runs the startup checks that come before any lock, for Run and Explain: each
// pool's identity and its UTC pin, then preflight (spec §7.1).
func prepare(ctx context.Context, cfg Config) (src, dst database.ServerIdentity, res *preflight.Result, err error) {
	src, err = database.ReadServerIdentity(ctx, cfg.Source)
	if err != nil {
		return src, dst, nil, fmt.Errorf("engine: source identity: %w", err)
	}
	dst, err = database.ReadServerIdentity(ctx, cfg.Destination)
	if err != nil {
		return src, dst, nil, fmt.Errorf("engine: destination identity: %w", err)
	}
	for _, p := range []struct {
		name string
		db   *sql.DB
	}{{"source", cfg.Source}, {"destination", cfg.Destination}} {
		if err := assertUTC(ctx, p.db); err != nil {
			return src, dst, nil, fmt.Errorf("engine: %s: %w", p.name, err)
		}
	}
	res, err = preflight.Run(ctx, preflight.Config{
		Source: cfg.Source, SourceDatabase: src.Schema, SourceServerUUID: src.ServerUUID,
		Destination: cfg.Destination, DestinationDatabase: dst.Schema, JobSchema: cfg.JobSchema,
		Spec: cfg.Spec, Verification: cfg.Verification,
		ForceTriggers: cfg.ForceTriggers, SkipPolicy: cfg.SkipPolicy, AllowMultiPrimary: cfg.AllowMultiPrimary,
		Processing: cfg.Processing, Logger: cfg.Logger,
		Banner:      cfg.Banner,
		Replication: cfg.Replication, ReplicaPools: cfg.ReplicaPools,
	})
	if err != nil {
		return src, dst, nil, err
	}
	if cfg.preflighted != nil {
		cfg.preflighted(res)
	}
	return src, dst, res, nil
}

// logGroupReport logs spec §4.7's Group Replication block one entry per line, in its order and with
// each line's leading spaces, so every line has the time and the job (FLD-3); nothing for a pair
// with no group in it. The console of a run is not changed.
func logGroupReport(log *logger.Logger, res *preflight.Result, proc config.ProcessingConfig) {
	block := res.GroupReport(proc)
	if block == "" {
		return
	}
	for _, line := range strings.Split(block, "\n") {
		log.Info(line)
	}
}

// utcProbe returns 86400 only in a session whose time zone is UTC.
const utcProbe = "SELECT CAST(UNIX_TIMESTAMP('1970-01-02 00:00:00') AS SIGNED)"

// assertUTC refuses a pool whose sessions are not pinned to UTC: TIMESTAMP key text and
// its DATETIME(n) binding agree only there (spec §4.5, M5-4).
func assertUTC(ctx context.Context, db *sql.DB) error {
	var got int64
	if err := db.QueryRowContext(ctx, utcProbe).Scan(&got); err != nil {
		return fmt.Errorf("read the session time zone: %w", err)
	}
	if got != 86400 {
		return fmt.Errorf("the session time zone is not UTC (UNIX_TIMESTAMP('1970-01-02 00:00:00') = %d); every GoArchive session is pinned to '+00:00'", got)
	}
	return nil
}

// start runs everything after preflight: the tracking schema, the locks, the registry
// checks, recovery and the loop.
func start(ctx context.Context, cfg Config, binding tracking.Binding, who sourceWho, res *preflight.Result) (*Report, error) {
	log := cfg.Logger
	root, ok := res.Keys[cfg.Spec.RootTable]
	if !ok {
		return nil, fmt.Errorf("engine: preflight returned no key for the root table %s", cfg.Spec.RootTable)
	}
	store, err := tracking.Open(ctx, cfg.Destination, cfg.JobSchema)
	if err != nil {
		return nil, err
	}
	if w := store.InitWait(); w > 0 {
		log.Debugf("Tracking schema %s: opened under the schema lock after %s", cfg.JobSchema, w.Round(time.Millisecond))
	}
	// runCtx is cancelled with the reason when a lock set is lost or the heartbeat fails,
	// from the moment the first lock is held (spec §4 step 3).
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	held, err := lockJob(runCtx, cancel, cfg, store, binding, who)
	if err != nil {
		return nil, withCause(runCtx, err)
	}
	defer held.release(log)

	job, err := store.Attach(runCtx, tracking.JobInput{Name: cfg.Name, Type: cfg.Spec.Type, RootKey: root, Binding: binding})
	if err != nil {
		return nil, withCause(runCtx, err)
	}
	r, err := newRun(runCtx, cfg, res, job, binding.SourceDatabase)
	if err != nil {
		return nil, withCause(runCtx, err)
	}
	r.locks = held
	if err := job.SetStatus(runCtx, tracking.JobRunning); err != nil {
		return nil, withCause(runCtx, err)
	}
	r.reached(atMarked)
	if err := job.Heartbeat(runCtx); err != nil {
		finalStatus(ctx, cfg, job, tracking.JobFailed, held.job)
		return nil, withCause(runCtx, err)
	}
	r.reached(atRunning)

	stopBeat := heartbeat(runCtx, cancel, job, log)
	err = r.execute(runCtx)
	stopBeat()
	err = withCause(runCtx, err)
	r.reached(atFinished)

	final := tracking.JobIdle
	if err != nil {
		final = tracking.JobFailed
	}
	if taker := finalStatus(ctx, cfg, job, final, held.job); taker != 0 && err != nil {
		err = fmt.Errorf("%w; job %q is now run by destination connection %d, which owns its status", err, cfg.Name, taker)
	}
	return r.report, err
}
