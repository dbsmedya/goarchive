# `internal/engine`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| The run loop and its in-memory cursor; phases per job type | `internal/engine/run.go` → `(*run).loop`, `(*run).batch` |
| Log status writes, inside the transaction that does the work | `internal/engine/run.go` → `logDeleting`, `complete`; `internal/engine/copy.go` → `(*run).copy`, `logInsertError` (a root the log already holds: `internal/engine/errors.go` → `RecurringRootError`); `internal/tracking/log.go` → `(*Job).Insert`, `Transition` |
| Key-set checks: copy-read identity, verification counts, delete row counts, warning 3170 | `internal/engine/copy.go` → `read`; `verify.go` → `verifyCount`, `verifyHash`; `delete.go` → `deleteOne` |
| Startup recovery (delete-only replay; refused before any delete when the destination lacks a rediscovered row, GH #7) | `internal/engine/recover.go` → `recover`, `replay`, `checkHeld`; `internal/engine/errors.go` → `UncopiedError` |
| Startup locking, in order: the schema lock (a new tracking schema only), the job lock, the source table locks, then the unfinished-work guard | `internal/engine/startup.go` → `lockJob`, `OverlapError`; `internal/tracking/blockers.go` → `(*Store).Blockers`, `storedTables` |
| Same source data, the unfinished-work guard's five rules (spec §4.2): 1 identity (own uuid or configured group name), 2 a group name is configured, 3 `gtid_mode` is not `ON`, 4 the stored value is not a well-formed uuid, 5 the stored value is in `gtid_executed`. The guard reads only `GTIDStatus`, under the source table locks | `internal/engine/sourcedata.go` → `sourceWho`, `sameData`, `readSourceData`; `engine.go` → `whoOf`; `startup.go` → `lockJob` |
| Group Replication's refusals 3100 (a commit, `GroupCommitError`) and 3231 (the write set, `GroupWriteSetError`), named with that side's size limit; a 3231 transaction is rolled back, never committed | `internal/engine/errors.go` → `GroupCommitError`, `GroupWriteSetError`, `Commit`; `run.go` → `(*run).groupCommitError`, `(*run).groupWriteSetError`, `(*run).endedBy`, `inDestinationTx`; `copy.go` → `(*run).copy`; `delete.go` → `deleteOne`; `internal/preflight/group.go` → `Group.SourceSizeLimit`, `Group.DestinationSizeLimit` |
| Guarded commit (write → check → `COMMIT`) at every commit site | `internal/engine/run.go` → `(*run).commit` |
| Final status written only on a session that holds the job lock; skipped, naming the taker, when another run holds it | `internal/engine/startup.go` → `finalStatus`; `internal/lock/set.go` → `(*Set).Do` |
| A sha256 mismatch on a table with JSON columns names them | `internal/engine/errors.go` → `VerificationError`; `internal/engine/columns.go` → `columnMetadataFromFacts` |
| INSERT diagnostic session, collection and classification | `internal/engine/diagnostics.go` → `readDiagnosticSession`, `collectInsertDiagnostics`, `classifyInsertDiagnostics`, `insertDiagnosticError` |
| The incomplete-diagnostics refusal, `INSERT_DIAGNOSTICS_UNPROVEN`, names `max_error_count` and `batch_size` as the remedies (XRV-9) | `internal/engine/diagnostics.go` → `classifyInsertDiagnostics`, `insertDiagnosticError` |
| The binding's source value (spec §4.2): the source's data identity from preflight (the group's name for an `ONLINE` member, the server's uuid otherwise), never the pool's `server_uuid` as read and never empty | `internal/engine/engine.go` → `bindingOf`; `internal/tracking/binding.go` → `Binding`, `changedParts`, `BindingError`; `job.go` → `(*Store).Attach`, `bind` |
| The progress tracker every run has, fed at each commit | `internal/engine/progress.go` → `Progress`, `Progress.Status` |
| The root estimate is capped at `MaxInt64`, and an estimate that is NaN gives 1 (XRV-8) | `internal/engine/estimate.go` → `estimateRoots` |
| An ETA that overflows a duration is reported as `unknown` (XRV-8) | `internal/engine/progress.go` → `progressSnapshot.eta`, `progressSnapshot.etaString` |
| Copy INSERTs are sized by bytes under the writer's and the destination's `max_allowed_packet`: a group that fits stays one INSERT, else it is cut or refused with `PacketError` (L2) | `internal/engine/diagnostics.go` → `planInsertChunks`, `insertPacketBudget`, `fitsActual`; `internal/engine/copy.go` → `(*run).insert`; `engine.go` → `Config.testWriterPacket`; `errors.go` → `PacketError`; `internal/preflight/preflight.go` → `Result.DestinationMaxAllowedPacket` |
| A value the driver cannot send fails the copy before any INSERT, naming its table and column (L2) | `internal/engine/diagnostics.go` → `normalizeRows`, `normalizeInsertValue`, `encodeError`, `callValuerValue` |
| A batch's or recovery's error prints one leading `engine: ` prefix and unwraps to its cause (GR-C3-1) | `internal/engine/errors.go` → `stageError`; `run.go` → `(*run).execute`, `(*run).loop` |
| A source read that MySQL ends with error 3024, in EXPLAIN or recovery's membership read, is recorded as the source's (AR2-1) | `internal/engine/explain.go` → `explainOne`; `internal/engine/recover.go` → `(*run).present`; `internal/engine/run.go` → `onSource` |
| A writer packet below 2 bytes holds no INSERT, whatever the rows (AR2-2) | `internal/engine/diagnostics.go` → `fitsActual` |
| A row whose length is not the columns' is refused, naming the table and both counts and no value (AR2-3) | `internal/engine/diagnostics.go` → `normalizeRows` |
