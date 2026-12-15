# `cmd/goarchive/cmd`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Exit codes; an unfinished-work refusal exits 4 only while every blocker is live (EXC-1) | `cmd/goarchive/cmd/exit.go` → `exitCode`; `internal/engine/startup.go` → `live`, `(*OverlapError).Live` |
| The named stops for MySQL errors 3781 and 3797 (a statement a Group Replication fence held past `wait_timeout`); the exit code stays 1 | `cmd/goarchive/cmd/output.go` → `heldStatementTimeout`, `failureText`, `logOutcome`; `exit.go` → `finish`; `validate.go` → `printFailure` |
| A named stop keeps the statement's own error after `Cause:` on the `Error:` and `FAILED:` lines and as `cause` in the JSON `Command failed` entry (XRV-2) | `cmd/goarchive/cmd/output.go` → `failureLine`, `heldStatementTimeout`; `exit.go` → `finish`; `validate.go` → `printFailure` |
| Run banners (`--skip-…`, `--force-triggers`, `verification: count` and `none`, FK checks off) | `cmd/goarchive/cmd/output.go` → `banners`, `emitBanners` |
| Per-job logging inheritance | `cmd/goarchive/cmd/root.go` → `effectiveJobLogging` |
| A command's start entry with the binary's version, before its banners: always in a log file; a console log keeps a run's entry on its level and has none from `validate` or `dry-run` | `cmd/goarchive/cmd/output.go` → `emitStart`, called from `runJob`, `runValidate` and `runDryrun` |
| `--log-level` and `--log-format`, each value judged when the command line is parsed; the per-value rule shared with the file | `cmd/goarchive/cmd/root.go` → `checkedString`; `internal/config/validation.go` → `ValidateLogLevel`, `ValidateLogFormat`, `validateLoggingConfig` |
| The control socket in a run: the settings store and tracker every run builds, the server before connect, the adapters, the end order, the closing line, exit 4, the `Control socket:` entry | `cmd/goarchive/cmd/controlrun.go` → `newRunStore`, `startControl`, `controlRun.end`, `runtimeChanges`, `logControlSocket`; `runjob.go` → `runJob`; `exit.go` → `exitCode` |
| The client, `goarchive control`: the command line judged before connecting, the endpoint looked at without following links, a failed connect classified, the reply's envelope judged; exit codes 1 and 5 to 9 | `cmd/goarchive/cmd/control.go` → `controlLine`, `controlClient.ask`, `checkEndpoint`, `classifyConnect`, `judgeReply`; `control_other.go`, `control_windows.go` → `isQueueFull`; `exit.go` → `controlError`, `exitCode` |
| The client closes its writing side after the request line and before reading the reply to the end, best effort (CTL-W2) | `cmd/goarchive/cmd/control.go` → `controlClient.ask` |
| A validated `OK` reply the client cannot write to stdout exits 9, with the error `could not write the reply` | `cmd/goarchive/cmd/control.go` → `runControl`; `exit.go` → `exitTransport`, `controlError` |
| A read MySQL ends with error 3024 is reported with its endpoint's configured `max_execution_time` in the command's failure output (MXE-1) | `cmd/goarchive/cmd/timer.go` → `executionTimesOf`, `withExecutionTimes` (called from `runJob`, `runValidate` and `runDryrun`), `executionTimeout`; `output.go` → `failureText`; `internal/database/execution_time.go` → `ExecutionTimeError`, `OnEndpoint`, `IsExecutionTimeout`, `openingConnector`; `internal/database/database.go` → `OpenPool`; `internal/engine/run.go` → `onSource`, `onDestination`; `verify.go` → `onVerified`; `internal/tracking/store.go` → `onDestination` |
