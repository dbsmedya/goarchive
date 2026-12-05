# `internal/preflight`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Schema-compatibility policy | `internal/preflight/destination.go` → `judgeSchema` |
| Destination unique-index rule (deviation D3) | `internal/preflight/destination.go` → `checkDestinationUniqueness` |
| Per-diff-kind disposition, fail-closed `default`. It **parses** the library's `SpecDiff.A`/`.B` strings, so their format in a dbsgomysql release is goarchive policy | `internal/preflight/destination.go` → `disposeDiff`, `typesCompatible` |
| Destination key identity and the utf8mb3→utf8mb4 twin (R32) | `internal/preflight/destination.go` → `checkDestinationKeys`, `twinCollation` |
| Packet bound of each statement cap (`MAX_ALLOWED_PACKET_CHECK`) | `internal/preflight/packet.go` → `checkMaxAllowedPacket`; `internal/key/chunk.go` → `StatementBytes` |
| Storage engine checks, source and destination (`STORAGE_ENGINE_CHECK`, `DEST_STORAGE_ENGINE_CHECK`) | `internal/preflight/checks.go` → `checkStorageEngine`, `checkDestinationStorageEngine`, `judgeStorageEngine` |
| Trigger checks and their visibility proof: grants and triggers read on one session (`DELETE_TRIGGER_VISIBILITY_CHECK`, `DEST_INSERT_TRIGGER_VISIBILITY_CHECK`) | `internal/preflight/checks.go` → `checkDeleteTriggerVisibility`, `checkDestinationInsertTriggerVisibility`, `checkDeleteTriggers`, `checkDestinationInsertTriggers`; `facts.go` → `mysqlServer.TriggerProof` |
| Group Replication facts (preflight's `GroupFacts` stage, under `SkipPolicy` too), `Result.Group`, `SOURCE_GROUP_VIEW_PERMISSION_CHECK`, and the report block of `validate`, `dry-run` and the run log, where it is one entry per line | `internal/preflight/group.go` → `readGroupFacts`, `Group`, `Identity`, `(*Result).GroupReport`; `preflight.go` → `stages`; `cmd/goarchive/cmd/output.go` → `printGroupReport`, `printValidation`; `internal/engine/engine.go` → `logGroupReport` |
| A read-only source or destination (`SOURCE_READ_ONLY_CHECK`, `DEST_READ_ONLY_CHECK`): preflight's first stage, outside `SkipPolicy`; the source's refusal names its cause from its own row of the view | `internal/preflight/group.go` → `checkReadOnly`, `readOnlyVariables`, `readOnlyGeneral`, `readOnlySourceCause`, `readOnlyViewGrant`, `memberAddress`; `preflight.go` → `stages` (`ReadOnly`) |
| Copy-only's warning of a read-only primary (spec §4.5), before the first table read, under `SkipPolicy` too | `internal/preflight/group.go` → `warnReadOnlyPrimary`; `preflight.go` → `stages` (`ReadOnlyPrimaryWarning`) |
| The multi-primary refusal (`GROUP_MULTI_PRIMARY_CHECK`, G10), for every job type and under `SkipPolicy` too; `--allow-multi-primary` is the one bypass and turns each refusal into a banner; the report's mode word | `internal/preflight/multiprimary.go` → `checkMultiPrimary`, `modeRefusal`, `modeWord`; `preflight.go` → `stages` (`MultiPrimary`), `Config.AllowMultiPrimary`; `group.go` → `sourceLine`, `destinationLine`; `internal/engine/engine.go` → `Config.AllowMultiPrimary`; `cmd/goarchive/cmd/runjob.go` → `registerAllowMultiPrimaryFlag`, `allowMultiPrimaryFlag` |
| `REPLICATION_TYPE_CHECK` (a `type: group` server must be configured for the source's group) and the banner of a member source no group server watches | `internal/preflight/replication.go` → `checkReplicationType`, `warnUnmonitoredGroup`, `poolGroupRead`; `preflight.go` → `stages` (`ReplicationType`, `ReplicationBanner`), `Config.Replication`, `Config.ReplicaPools` |
| The source handover: preflight's answer, the engine's call when preflight returns, the command's wiring | `internal/preflight/group.go` → `Group.SourceMemberID`; `internal/engine/engine.go` → `Config.TellSource`; `cmd/goarchive/cmd/runjob.go` → `runJob` |
| Key definitions read from MySQL; documented `primary_key` check (R31) | `internal/preflight/keys.go` → `readKeys`, `checkPrimaryKeyColumns` |
| Relationship pairing, `foreign_key` index, declared-FK pairing; a self-reference's delete rule (`SELF_FK_DELETE_RULE_CHECK`) | `internal/preflight/relations.go` → `checkRelationKeys`, `checkForeignKeyIndexes`, `checkInternalForeignKeys`, `checkSelfForeignKeys` |
| Check order and applicability by job type (R5) | `internal/preflight/preflight.go` → `stages`, `ProfileFor` |
| Job columns refused outside the character sets that survive the `utf8mb4` session (`COLUMN_CHARSET_CHECK`); the supported list | `internal/preflight/charsets.go` → `checkColumnCharsets`, `supportedCharsets` |
| JSON columns named in a warning under `count` and `none` (the JSON warning, banner-visible through `Config.Banner`) | `internal/preflight/json.go` → `checkJSONVerification`; `internal/preflight/preflight.go` → `Config.Banner` |
| Integer display-width normalization (`bigint(20)` ≡ `bigint`) | library, unexported; goarchive reads `ColumnSpec.NormalizedType` |
| A pair whose data sessions differ in `PAD_CHAR_TO_FULL_LENGTH` is refused, every job type and under `SkipPolicy` too (`PAD_CHAR_TO_FULL_LENGTH_CHECK`, PAD-1) | `internal/preflight/padchar.go` → `checkPadCharMode`; `preflight.go` → `stages` (`PadCharMode`); `facts.go` → `mysqlServer.SessionSQLMode`; `internal/database/pad_char.go` → `PadCharOn` |
| A job addressing rows by a `CHAR` column is refused when both data sessions have `PAD_CHAR_TO_FULL_LENGTH` on (`PAD_CHAR_KEY_CHECK`, PAD-1) | `internal/preflight/padchar.go` → `checkPadCharKeys`; `preflight.go` → `stages` (`PadCharKeys`) |
| A relation that pairs a `CHAR` with a `VARCHAR` column is refused by `RELATION_KEY_CHECK`, under `SkipPolicy` too (CVR-1) | `internal/preflight/relations.go` → `charWithVarchar`, `pairMismatch`, `checkRelationKeyTypes`; `preflight.go` → `stages` (`RelationKeyTypes`) |
