# Operations Reference

Commands, flags, tuning, pausing and crash recovery: running GoArchive day to day.

**Related:** [Configuration](README_CONFIGURATION.md) ·
[Validation & Preflight](README_VALIDATION.md) ·
[Permissions](README_PERMISSIONS.md) · [Limitations](README_LIMITATIONS.md) ·
[Tracking tables](README_JOBS_SCHEMA.md) · [← Back to README](../README.md)

---

## Contents

- [Supported versions](#supported-versions)
- [Commands](#commands)
- [Flags](#flags)
  - [Output and exit codes](#output-and-exit-codes)
- [Recommended operator workflow](#recommended-operator-workflow)
- [What a run does](#what-a-run-does)
- [Tuning throughput](#tuning-throughput)
- [Pausing a run: `sentinel_file`](#pausing-a-run-sentinel_file)
- [Replication gating](#replication-gating)
- [Group Replication](#group-replication)
- [Runtime control](#runtime-control)
- [Crash recovery](#crash-recovery)
- [Resume semantics](#resume-semantics)
- [Concurrency and locking](#concurrency-and-locking)

---

## Supported versions

This section is the single source of truth for supported versions. README.md, INSTALL.md and the
other docs link here rather than restating it (README's badges show only the floors).

- **MySQL**: Oracle MySQL or Percona Server **8.0.40+**, with **InnoDB** tables. Each release is
  gated on Oracle MySQL 8.0.40, 8.4.11 and 9.7.1, and on Percona Server 8.0.46, 8.4.11 and 9.7.1.
  Group Replication support is gated on Oracle MySQL 8.0, 8.4 and 9.7. Percona Server is not in that gate:
  GoArchive's group suites passed once on Percona Server 8.0.46, 8.4.11 and 9.7.1, outside the gate.
- **Go**: 1.26 or later to build from source
  ([Installation from Source](../INSTALL.md#installation-from-source)).
- **dbsgomysql**: the [dbsgomysql](https://github.com/dbsmedya/dbsgomysql) library supplies the
  schema, privilege and replication facts that preflight judges. GoArchive's own session probes
  read the rest ([the division of labour](README_dbsgomysql.md#the-division-of-labour)).

---

## Commands

| Command | Description | Deletes from source? |
|---------|-------------|:--------------------:|
| `archive` | Copy, verify, then delete each batch | **yes** |
| `copy-only` | Copy and verify; never deletes | no |
| `purge` | Delete without copying | **yes** |
| `dry-run` | Preflight, the `where` count, then the job, its orders, settings, caps and the first batch's plans; writes nothing | no |
| `validate` | Load the file and run preflight for every job, or one with `--job` | no |
| `plan` | The relation tree, copy order and delete order, with the processing and verification settings, without connecting | no |
| `list-jobs` | The jobs in the file, with their type, keys and relations, without connecting | no |
| `version` | The version, commit, Go version and platform | no |
| `control <socket-path> …` | Send one request to a running job's [control socket](README_RUNTIME_CONTROL.md#the-client-goarchive-control): an action, `-s <key>=<value>` or `-g <key>`. Reads no configuration file | no |
| `completion <shell>` | A shell completion script (`bash`, `zsh`, `fish`, `powershell`) on stdout | no |
| `help [command]` | Help for any command, as `--help` | no |

A job runs only under the command its `job_type` names: `goarchive copy-only --job j` refuses an
archive job before connecting.

---

## Flags

### Persistent flags — every command

| Flag | Default | Description |
|------|---------|-------------|
| `-c`, `--config <path>` | `archiver.yaml` | The configuration file |
| `--log-level <level>` | — | Override the log level (`debug`, `info`, `warn`, `error`) |
| `--log-format <format>` | — | Override the log format (`json`, `text`) |
| `-h`, `--help` | — | Help for the command |

`control` is the one command that refuses `-c`/`--config`, set before or after it: it finds the run by its
socket path and reads no file ([the client](README_RUNTIME_CONTROL.md#the-client-goarchive-control)).

`goarchive -v` or `goarchive --version` prints the version on one line; `goarchive version` adds
the commit, Go version and platform.

`--log-level` takes `debug`, `info`, `warn` or `error`, and `--log-format` takes `json` or `text`.
Any other value, an empty one (`--log-level=`) included, is a usage error (exit 2) on every command,
`version` and `--help` included: the one `Error:` line names the flag, the value and the values it
takes. A flag not given leaves the file's `logging` block as it is.

Processing settings (`batch_size`, sleeps, `sentinel_file`) have no flags
([how configuration is loaded](README_CONFIGURATION.md#how-configuration-is-loaded)).

### Command flags

| Command | Flags |
|---------|-------|
| `archive` | `-j`, `--job` · `--verification` · `--skip-dangerously-validate-preflight-allow-experimental` · `--force-triggers` · `--allow-multi-primary` · `--progress[=<interval>]` |
| `copy-only` | `-j`, `--job` · `--verification` · `--skip-dangerously-validate-preflight-allow-experimental` · `--allow-multi-primary` · `--progress[=<interval>]` |
| `purge` | `-j`, `--job` · `--skip-dangerously-validate-preflight-allow-experimental` · `--force-triggers` · `--allow-multi-primary` · `--progress[=<interval>]` |
| `validate` | `-j`, `--job` · `--verification` · `--force-triggers` · `--allow-multi-primary` |
| `dry-run` | `-j`, `--job` · `--verification` · `--skip-dangerously-validate-preflight-allow-experimental` · `--force-triggers` · `--allow-multi-primary` |
| `plan` | `-j`, `--job` |
| `control` | `-s`, `--set` · `-g`, `--get` (one action, or one of these; `-c`/`--config` is refused) |

| Flag | Meaning |
|------|---------|
| `-j`, `--job <name>` | The job to run; required except for `validate`, which checks every job without it |
| `--verification=<sha256\|count\|none>` | Overrides the job's and the file's `verification` for this run ([`verification`](README_CONFIGURATION.md#verification)). Ignored for a purge job under `validate` and `dry-run` |
| `--force-triggers` | Accept source DELETE triggers that preflight can list; they fire on every delete ([`DELETE_TRIGGER_CHECK`](README_VALIDATION.md#delete_trigger_check)). Under `validate` and `dry-run` it has no effect on a copy-only job and prints no warning there |
| `--allow-multi-primary` | Accept a Group Replication group that is in multi-primary mode, or whose mode cannot be read, on the source or the destination: advisory locks are local to one member, so two runs on different members are not serialized ([`GROUP_MULTI_PRIMARY_CHECK`](README_VALIDATION.md#group_multi_primary_check)). A command-line flag only, with no configuration key; the skip flag below does not stand in for it |
| `--skip-dangerously-validate-preflight-allow-experimental` | **Dangerous.** Skips preflight's policy checks ([Bypassing preflight](README_VALIDATION.md#bypassing-preflight)) |
| `--progress[=<interval>]` | Periodic progress, a start line and a closing block ([Progress display](#progress-display), [Output and exit codes](#output-and-exit-codes)) |
| `-s`, `--set <key>=<value>` | `control` only: change one setting of a running job, sent as `<key>=<value>`. Given once per call |
| `-g`, `--get <key>` | `control` only: read one setting of a running job, sent as `<key>=?`. Given once per call |

Before a run starts, each setting that weakens its checks is reported once on stderr, whatever
the log level, and recorded in the log:
`--skip-dangerously-validate-preflight-allow-experimental` on any job; `--force-triggers` on
archive and purge jobs; `verification: count`, `verification: none` and
`safety.disable_foreign_key_checks` on archive and copy-only jobs (purge copies nothing). Under
`count` or `none`, a job with JSON columns gets one more, naming them
([Warnings](README_VALIDATION.md#warnings)). With `logging.output: stderr` the warning is one log
entry on stderr, in the log's format; otherwise it is a plain `WARNING:` line. `dry-run` and
`validate` print them too.

A group that `--allow-multi-primary` accepted gets one banner for each side it accepted, naming the case (a source
that is a running member of a group in multi-primary mode, a server configured for multi-primary mode, or a mode
that could not be read), also under the skip flag; a job whose servers are not in such a group gets none, flag or
not ([`GROUP_MULTI_PRIMARY_CHECK`](README_VALIDATION.md#group_multi_primary_check)).

An archive or purge job whose source is an `ONLINE` Group Replication member, with `replication.enabled: true`
and no server of `type: group` listed, gets one more, also under the skip flag:
`WARNING: replication: the source is a Group Replication member and no server of type group is monitored: the
group's backlog does not hold this job`. It is a banner and not a refusal, because gating only an asynchronous
replica is a legitimate choice. A job with replication off, or a source that is no member, gets none.

A replication lag tolerance or a group bound (`group_applier_queue_within`,
`group_certifier_queue_within`) raised above its configured value over the
[control socket](README_RUNTIME_CONTROL.md#the-tolerances-step-rule-and-the-warning) is reported the
same way, each time it is raised, while the run is going.

### Progress display

A bare `--progress` reports every 30 seconds; `--progress=10s` or `--progress=1m30s` sets the
interval, and a bare integer is seconds (minimum one second). The value must be attached with
`=`: `--progress 10s` is refused with that hint.

```text
Job archive_old_orders (archive): starting. Log: /var/log/goarchive/orders.log
progress: roots  4000/~12000 ( 33.3%)  remaining=8000   copied_rows=21640      deleted_rows=21640      elapsed=42s      eta=1m18s
progress: roots  8000/~12000 ( 66.7%)  remaining=4000   copied_rows=43310      deleted_rows=43310      elapsed=1m12s    eta=36s
progress: roots 12000/~12000 (100.0%)  remaining=0      copied_rows=64920      deleted_rows=64920      elapsed=1m49s    eta=0s
```

The columns have fixed widths, so successive lines line up; a count wider than its column
pushes the rest of its own line. With the log as JSON on the console, each line is instead a
`progress` log entry with the fields `roots_done`, `roots_total`, `percent`, `remaining`,
`copied_rows`, `deleted_rows`, `elapsed_seconds` and `eta`, and, while paused, `paused`
([Output and exit codes](#output-and-exit-codes)).

- `roots`, the percentage, `remaining` and the ETA count root rows. The total is MySQL's
  optimizer estimate of the `where` range, read once after recovery from an `EXPLAIN`; nothing is
  counted, so `--progress` adds no pass over the source. `~` marks the estimate: it is close when
  an index serves the `where`, and can be far off in either direction when the `where` filters
  each row with a subquery or a function. The percentage caps at 100 and `remaining` at zero; the
  ETA shows `calculating` until a root is done and `unknown` past the estimate, and a run that
  finishes shows its done count as the total. `dry-run` counts the range exactly
  ([its report](#recommended-operator-workflow) says what that count costs).
- If that `EXPLAIN` fails, or its plan has no row GoArchive can read for the root table, the run
  fails before its first batch (`engine: --progress estimate on <table>: …`); run without
  `--progress` to proceed.
- `copied_rows` and `deleted_rows` count rows of every table: archive shows both, copy-only
  `copied_rows`, purge `deleted_rows`.
- While the run is [paused](#pausing-a-run-sentinel_file), `eta=paused` and `[PAUSED: …]` are shown, naming
  what holds it: `control socket`, `sentinel file "…" present`, or both. A change of the reason during a
  pause is logged.
- `elapsed` counts from the run's start (when the command began, before it connected), while the
  closing block's duration counts from after connecting, when the engine starts; the ETA's rate
  counts from the first batch, so startup and recovery do not slow it.
- Once the first batch has started, one final line is printed on every exit; a run that ends
  naturally shows `remaining=0`. A run that stops or fails during startup or recovery prints no
  progress line.

### Output and exit codes

goarchive writes a command's **result** on stdout, **diagnostics** on stderr, and **every log
entry** to the log, as `logging` configures it. Nothing reaches stdout that you did not ask for,
and an error always reaches stderr.

| Stream | Carries |
|---|---|
| stdout | The `validate`, `dry-run`, `plan` and `list-jobs` reports, `control`'s `OK` reply body, `version`, `--version`, `completion` and the help. For a run, only with `--progress`: the start line, the progress lines and the closing block. The log, when `logging.output` is `stdout` (the default). |
| stderr | Every error; the `WARNING:` banners; with `--progress` and a log file, the warnings and errors (as `level` keeps them) and live events. The log, when `logging.output` is `stderr`. |
| log | Every entry, in its `format`, at its `level`. A log file is the run's record. |

**Three logging setups.**

- **A log file** (`output: <path>`), the setup for cron. Without `--progress` a run is silent: it
  prints nothing when it completes or stops, and on a failure prints a summary and the error on
  stderr:

  ```text
  Job archive_old_orders (archive): failed in 61.240s. Log: /var/log/goarchive/orders.log
  Error: engine: …
  ```

  A failure before the run's startup completes (connecting, preflight, locks, registration) says
  `failed before the first batch.`; a failure in recovery shows its duration. With `--progress`, the
  start line, the progress lines and the closing block go to stdout (a failure before startup
  completes prints its summary there instead of the block), and the log's warnings and errors (as
  `level` keeps them) go to stderr as text lines, with the live events whatever the level: a
  replication hold, the replica recovering, a stop ending a hold, the gate passing again or
  re-judging after a runtime change, a sentinel or control-socket pause and its end, accepted
  runtime-control changes, and recovery replaying. `file_only: true` keeps every log entry off the console;
  the banners and errors still reach stderr. Whatever the `level`, the first entry a run appends
  to its log file is `Run starting` with the binary's `version`
  ([`logging:`](README_CONFIGURATION.md#logging)).
- **The log on the console as text** (`output: stdout` or `stderr`, `format: text`): the log
  stream is plain text, with no colour codes. `--progress` adds the start line, its progress lines
  and the closing block on stdout.
- **The log on the console as JSON** (`output: stdout` or `stderr`, `format: json`), the default
  and the setup for containers: every line of the log stream is one JSON object. `--progress`
  writes `Run starting`, `progress` and the closing entry there, whatever the level, instead of
  printing lines; the closing entry carries the counts. On a failure with `output: stdout`, one
  plain `Error:` line goes to stderr; with `output: stderr` the error is the closing entry itself.
  The one exception: an error found before the log exists (a flag, the config file, an unknown job)
  is a plain `Error:` line. `validate` and `dry-run` print their reports as text on stdout in every
  setup; in a container, set `logging.output: stderr` for them, so stdout carries only the
  report and stderr only the log.

The closing block of a run with `--progress`:

```text
Job archive_old_orders (archive): completed in 109.412s
  roots: 12000 in 12 batches

  table          copied  deleted  verified (sha256)
  orders          12000    12000              12000
  order_details   40920    40920              40920
  shipment        12000    12000              12000
```

The status is `completed`, `stopped before the end of the where range: run the job again to
continue`, or `failed` (the error follows on stderr). Purge shows `deleted`, copy-only `copied`
and `verified`; under `verification: none` there is no `verified` column. `recovered`, `skipped`
and accepted conversions are listed under `roots`.

A run whose [control socket](README_RUNTIME_CONTROL.md#runtime-control) accepted changes lists them under `roots` too, and the run's
closing log entry carries the same line as its `runtime_changes` field:

```text
  runtime changes: batch_delete_size 500 -> 100 (2 changes); paused 1 time for 4m10s
```

For each setting that was changed it names the configured value, the final value and the number of
changes (a setting changed and then restored is still listed); a lag tolerance or a group bound that ends
above its configured value is marked, as in `seconds_behind_source_within 10 -> 40 (3 changes, above the
configured value)` or `group_applier_queue_within 1000 -> 3000 (3 changes, above the configured value)`. The
line is bounded by the eight settings, however often they were changed. A run that accepted nothing prints
and logs nothing new. A run's console is otherwise unchanged
with control enabled: the socket's path is in the log only (`Control socket: <path>`), and a successful
cron-style run stays silent.

**Exit codes.**

| Code | Meaning |
|---|---|
| 0 | Done: the run exhausted the `where` range, or `validate`, `dry-run`, `plan`, `list-jobs` or `version` printed its result, or `control` printed a run's `OK` reply |
| 1 | Failed: a check refused, a stopped job's unfinished work holds this run's tables, or the run failed part way. Read stderr and the log. For `control`: the run answered `ERR`, refusing the request, and **1 always means that** there |
| 2 | Usage or configuration error, found before anything connected: a flag, the config file, an unknown job; for `control`, a malformed command line ([the client](README_RUNTIME_CONTROL.md#the-client-goarchive-control)) |
| 3 | Stopped before the end of the `where` range, without error (a graceful stop): the next run continues |
| 4 | Not started: another live run holds the job, a source table, or work on the same data, is still creating a new tracking schema, or serves the job's control socket. Nothing was done |
| 5 | `control` only. No socket: nothing is at the path, or a socket file is there and the connection is refused because nothing listens on it, as after a run that was killed. The message names the path: the job is not running, control is not enabled for it, or the path is wrong |
| 6 | `control` only. Timeout: the client's own deadline passed. The connection was not made within 5 seconds, or the exchange did not finish within 10 |
| 7 | `control` only. Malformed reply: the first line is neither `OK` nor `ERR <reason> <message>`, an `ERR` line is followed by more, the reply is empty, does not end with a line feed, or is over 1 MiB. Nothing is printed |
| 8 | `control` only. Refused endpoint: the client's own check of the socket's directory or of the socket failed ([the client](README_RUNTIME_CONTROL.md#the-client-goarchive-control)); nothing was connected or sent |
| 9 | `control` only. Transport or output failure: any other failure to connect or to exchange (for example a permission error on connect, or a connection reset before the reply was complete), or a failed write of a validated `OK` reply to stdout |

```bash
goarchive archive -c archiver.yaml -j archive_old_orders
case $? in
  0|3) ;;                     # done, or stopped: the next run continues
  4)   exit 0 ;;              # another run holds the work: try later
  *)   exit 1 ;;              # failed or misused: read stderr and the log
esac
```

`goarchive control` never returns 3 or 4, which describe a run; 5 to 9 are its own, so that a collector
that polls `status-json` between cron runs can tell "no run answers at this path" (5) from every other way
of failing to get an answer, without reading stderr:

```bash
goarchive control "$SOCK" status-json || [ $? -eq 5 ]   # a run that is not there is not an error
```

A stop that meets an error exits 1. A [`stop` over the control socket](#graceful-shutdown) changes no rule: the
code is decided as for a signal, and `OK` to the request acknowledges it, not an outcome.

**Containers.** Keep the default logging, JSON to stdout, and `docker logs` and log drivers read
the run with no file or mount. On a Linux host, a log file on a mounted directory belongs to the
user the container runs as, and the container reads a mounted config only if that user may: pass
`--user "$(id -u):$(id -g)"` to run as yourself
([INSTALL.md](../INSTALL.md#run-the-published-image)). A foreground `docker run` returns
goarchive's code (Docker's own launch failures are 125–127). For a detached container, the code is the number `docker wait
<name>` prints, or `docker inspect -f '{{.State.ExitCode}}' <name>`; the exit status of
`docker wait` itself only says whether the wait worked. `docker stop` sends SIGTERM, a
[graceful stop](#graceful-shutdown): the batch in flight finishes and the run exits 3, if it gets
there before Docker's deadline (10 seconds by default; then SIGKILL, and the next run recovers
what the log holds). Set `docker stop --time`, or compose's `stop_grace_period`, above one batch's
duration. A stop during a replication hold ends the hold without waiting for the replicas, though it
may wait for one replica check in progress ([Graceful shutdown](#graceful-shutdown)).

---

## Recommended operator workflow

```bash
goarchive validate -c archiver.yaml                         # 1. preflight for every job
goarchive dry-run  -c archiver.yaml -j archive_old_orders   # 2. the first batch's plans
goarchive archive  -c archiver.yaml -j archive_old_orders   # 3. the run
```

`dry-run` runs the job's preflight, counts the rows the `where` range matches, reads the first
batch of root keys, and prints a report:

- **Job**: the root table and key, the `where`, the matching roots and about how many batches.
  The count reads the whole `where` range on the source, so on a large range it takes as long as
  that count takes; the range can change before the run.
- **Copy order** and **delete order**, with each table's rows in the first batch.
- **Settings** the run would use: `processing`, the verification (after `--verification`), the
  foreign-key checks, the replication gate and its servers, and the
  [control socket](README_RUNTIME_CONTROL.md#enabling-it-and-where-the-socket-is): `control socket: <path>`, with the default
  directory marked as the invoking user's, or `off`. `validate` prints the same line under each job.
- The **statement caps**.
- **Plans for the first batch**: the root fetch, then each child table's first discovery chunk,
  each statement as sent (the `where` as written, the `LIMIT` and the number of parent tuples in
  place of placeholders; no key value), then MySQL's `EXPLAIN FORMAT=TRADITIONAL` rows, one line
  each: `full table scan`, `full index scan on <key>`, `<type> on <key>`, or the optimizer's
  message, with the estimated rows and filter. A note sits under the statement it concerns, for
  example a fetch that sorts every batch, or a `where` subquery that sorts.

It takes no lock, writes no tracking row and changes no data. Read the plans for full scans
before a long run. `plan` shows the relation tree and both orders at any time without
connecting.

---

## What a run does

1. **Load** the file and the job, before any connection.
2. **Connect**: the [connection checks](README_VALIDATION.md#connection-checks) and the session
   settings.
3. **Preflight** under the job's type ([checks](README_VALIDATION.md#which-checks-run-for-which-command)).
4. **Startup**: create or check the [tracking schema](README_JOBS_SCHEMA.md), take the locks
   ([below](#concurrency-and-locking)), check the job's registration and binding, read every job
   table's column list once (archive and copy-only; purge reads none), mark it running.
5. **Recovery** of the roots an interrupted run left in the log ([below](#crash-recovery)).
6. **Batches** from the start of the `where` range, each continuing after the previous batch's
   last root key: discover every child row parent-first, then per job type:
   - **archive** — copy, verify and log the roots `copied` in one destination transaction, then
     delete child-first in chunks, then mark the roots `completed`;
   - **copy-only** — copy, verify and log the roots `completed` in one destination transaction;
   - **purge** — log the roots `deleting`, delete child-first in chunks, mark them `completed`.

   Each delete chunk is its own source transaction, committed only when it deleted exactly the
   rows asked for, so the source's row locks are held for one chunk's `DELETE` at a time, not for
   the whole batch.

   The column lists come from startup, so a source column renamed or dropped while the job runs
   fails the next archive or copy-only batch in its copy read, before that batch's destination
   transaction commits: nothing of the batch is logged or deleted.
7. **End** when a batch comes back short, on a graceful stop, or on an error; the job is marked
   idle or failed. With `--progress`, a closing block shows the status, the duration and the
   counts per table ([Output and exit codes](#output-and-exit-codes)); without it, the outcome is
   the exit code, the log's closing entry and, on a failure, stderr.

The run's log ends with one entry saying how the run ended, with the report's counts:
`Run completed`, `Run stopped before the end of the where range: run the job again to continue`,
or, at error level, `Run failed` with the error. A run that fails before its logger exists, on a
configuration error, logs nothing. A copy-only rerun with `resume: true` counts `skipped` roots;
under `verification: none`, accepted conversions are listed per table.

---

## Tuning throughput

### `batch_size` — the root batch and every statement's key count

Each batch fetches up to `batch_size` root keys and discovers their whole subtree; copy reads,
verification and discovery then address at most `batch_size` keys per statement, and fewer
where a [statement cap](README_VALIDATION.md#max_allowed_packet_check) is lower. It also drives
memory: discovery holds the batch's whole descendant key set
([why it is unbounded](README_LIMITATIONS.md#deep-or-wide-graphs-can-exhaust-memory)). On deep,
high-fanout schemas start at `100` and raise it while watching memory.

### `batch_delete_size` — keys per delete chunk

How many rows one `DELETE` statement removes, each in its own transaction. Lower it to reduce
binlog volume and replication lag on the source's replicas; it does not affect the copy.

### Two pacing knobs

| Knob | Pauses | Use when |
|------|--------|----------|
| `sleep_seconds` | between batches | general load on the source or destination is the concern |
| `delete_sleep_seconds` | between consecutive delete chunks of a batch, across tables | replication lag from delete binlog volume is the bottleneck |

Pair a small `batch_delete_size` with a non-zero `delete_sleep_seconds` when replication lag,
not source load, limits you. Both accept fractional seconds and can be set per job
([per-job overrides](README_CONFIGURATION.md#per-job-overrides-and-precedence)).

Each `DELETE` after the first of a batch sleeps `delete_sleep_seconds` first, and only then is the
[replication gate](#replication-gating) asked, so the gate decision comes after the pause, just
before the statement. The decision may be a pass that is still valid in the gate's cache
(`cache_ttl`), which lets the `DELETE` go without a new check. A first stop request does not shorten
the pause. After it, a healthy gate lets the batch finish; if the gate sees an unhealthy replica, the
hold ends at once ([Graceful shutdown](#graceful-shutdown)) and the next run's
[recovery](#crash-recovery) finishes the unfinished batch.

### Memory

Go sets no memory limit from cgroups. `GOMEMLIMIT` is a soft limit on the memory the Go runtime
manages, not a hard RSS cap: under a container or systemd `MemoryMax`, set `GOMEMLIMIT` below
that limit. CPU quotas are honoured by default.

### INSERT diagnostics and subdivision

Every copy is a strict multi-row `INSERT`; there is no `INSERT IGNORE`, so a row already in the
destination fails the batch with a duplicate-key error. After every INSERT, GoArchive reads
`SHOW COUNT(*) WARNINGS` and, when it is positive, the complete `SHOW WARNINGS` on the same
transaction. Any condition it cannot prove harmless fails the batch's copy transaction
(`INSERT_DIAGNOSTIC_REJECTED`, or `INSERT_DIAGNOSTICS_UNPROVEN` when the list cannot be read in
full), before anything is logged or deleted. The one exception: under `verification: none`, the
conversions MySQL reports while still writing a changed value (codes 1264, 1265, 1292, 1366) are
accepted and counted in the run report; the source originals may then be deleted.

GoArchive limits each INSERT to `max_error_count` rows (1024 by default) and 65,535 placeholders.
At the default, a 5,000-row chunk of a 13-column table becomes INSERTs of 1024, 1024, 1024, 1024
and 904 rows in the same transaction when each fits the packet (below). Each copy reads the
session's `sql_notes`, `sql_mode`, `max_error_count` and `max_allowed_packet` first and refuses
facts it cannot prove.
DATE, DATETIME and TIMESTAMP values are read and copied as SQL text, never normalized.

MySQL keeps at most `max_error_count` warnings per statement. One row can raise several warnings,
for example when MySQL converts values in two columns. If the list is incomplete, the copy fails
with `INSERT_DIAGNOSTICS_UNPROVEN` even under `verification: none`.

Raising `max_error_count` can also increase the number of rows in one INSERT.
Divide the error's `count` by `rows` for the average warnings per row in that INSERT.
For the next run, use the most warnings any one row can raise.
Set `batch_size` to at most the session's `max_error_count` divided by that maximum, rounded down.
Or set the destination's global `max_error_count` for new sessions to at least `batch_size` times
that maximum. The limit is 65535.
A smaller batch cannot help if one row alone exceeds the warning limit.

Every key-addressed statement (copy read, verification, discovery, delete chunk) is checked the
same way for warning 3170, the range optimizer's fall-back to a full scan: it fails the batch,
and so does a session that kept fewer warnings than the statement raised, since the 3170 could
be among the rest.

An INSERT must also fit the destination's `max_allowed_packet`, as its statement text and as its
values. The driver sends a long value on its own, as long data, and every other value inline, so
many short values can make one INSERT larger than the packet. The copy sizes each INSERT by those
bytes, against its connection's `max_allowed_packet` and, unless preflight's policy was skipped,
the destination's value preflight read, and cuts a group of rows that does not fit into INSERTs
that do; a group that fits stays one INSERT. The INSERTs of a cut group run in the batch's one
destination transaction, each followed by the read of its conditions: the transaction is no
smaller, so a Group Replication transaction size limit applies as before.

One value larger than the destination's `max_allowed_packet` cannot be sent: its batch fails, and
nothing of the batch is logged or deleted. The error names the table, the column and the size of
the value. Raise `max_allowed_packet` on the destination above that size, then rerun. When the copy
finds no INSERT it can send, for one row whose values go inline and exceed the packet, or rarely
for rows of very different widths at a small packet, the batch fails the same way and the error
names the table: raise `max_allowed_packet` on the destination, then reconnect and rerun, as a
session keeps the value it connected with. A lower `batch_size` may not help: one row can need more
bytes than two.

Source and destination SQL modes need not match, with one exception: `PAD_CHAR_TO_FULL_LENGTH` must be on for
both data connections or off for both ([`PAD_CHAR_TO_FULL_LENGTH_CHECK`](README_VALIDATION.md#pad_char_to_full_length_check)),
and with it on for both, a job may not address rows by a `CHAR` column
([`PAD_CHAR_KEY_CHECK`](README_VALIDATION.md#pad_char_key_check)). To accept legacy temporal values, a DBA can set
the destination's global `sql_mode` (or an `init_connect` policy) for new sessions, then restart
the job; this affects other applications on that server. GoArchive appends
`NO_AUTO_VALUE_ON_ZERO` to the inherited mode and never changes a global.

### `max_error_count` during a run

Every new source and destination connection raises a session `max_error_count` of 0 to 1024, or
fails with [`MAX_ERROR_COUNT_CHECK`](README_VALIDATION.md#max_error_count_check). Pools retire a
connection 10 minutes after it opened, or after 5 minutes idle, so a global lowered to 0 mid-run
reaches the next replacement connection: if the account lacks `SESSION_VARIABLES_ADMIN`, the run
stops there. Only the open transaction rolls back; committed copies and delete chunks stay, and
the next run's [recovery](#crash-recovery) finishes the batch once the setting or grant is fixed.
The two lock sessions, which the run holds throughout, keep the value they started with; a
delete chunk takes a pool session like any other.

### `max_execution_time` during a run

Every source and destination session takes its endpoint's
[`max_execution_time`](README_CONFIGURATION.md#source--destination), `0` (no limit) unless the file sets one; the
two lock sessions take it too. The replication gate's monitor sessions and the session that waits for the tracking
schema's creation lock run at `0` whatever the file sets. Only session values change, and setting a session's own
`max_execution_time` needs no privilege beyond the [documented grants](README_PERMISSIONS.md). The driver's first
read on a new connection, `SELECT @@max_allowed_packet`, runs before the value is set, under the server's global
([What a new connection sends](#what-a-new-connection-sends)).

#### A read that runs out of time

With a budget set, MySQL ends a read-only SELECT that runs longer with error 3024 (HY000), and the command stops with
exit code 1. The error keeps MySQL's text, names the read it ended (`engine: root fetch on r`, for example), and adds
the budget the file configured for the server that ran it once, for example
`(configured source.max_execution_time=1000 ms)`. An error that did not record its server names both values, source
first; a gate monitor's names its fixed `0`; a connection that failed while it opened adds that the driver's first read
runs under the server's global. The command's diagnostic, a run's closing
log entry (the statement's own error stays in the entry's `cause` field) and `validate`'s `FAILED:` line for the job
show the same text.

A read that fails is evidence of nothing, so nothing is deleted on it. A copy or verification read that fails rolls
back the batch's open copy transaction. Earlier batches and delete chunks stay committed and are counted in the run's
report, and the next run's [recovery](#crash-recovery) finishes the roots the log holds. The same read runs out of
time again at the same budget: before you lower a budget, run `dry-run` and read its plans. Its exact count is a
SELECT too, so it can run out of time before the plans print.

When a run finds its job lock or a source table lock held, it reads the holder's connection id with one more
SELECT. If that read runs out of time, the run is refused all the same, with exit code 4, and the message says the
lock was held, or the table in use, a moment ago, without a connection id.

### What a new connection sends

Every new source and destination connection, at startup or opened later by its pool, is proved before the pool hands it
out: the driver's three statements (`max_allowed_packet`, `SET NAMES` and the one `SET` of the session pins), the
reads of [`max_error_count`](#max_error_count-during-a-run), of the session's character set and of its `sql_mode`
([`PAD_CHAR_TO_FULL_LENGTH_CHECK`](README_VALIDATION.md#pad_char_to_full_length_check)), and the library's reads of
the Group Replication plugin's state and the session's `group_replication_consistency`
([`GROUP_CONSISTENCY_CHECK`](README_VALIDATION.md#group_consistency_check)). A new connection to a server without the
plugin sends **ten** statements (measured on Percona Server 8.4.11), four of them the last reads, which cost a small
read each and touch no table of the job; to a server whose plugin is `ACTIVE`, nine, and thirteen when the session was
`EVENTUAL` and is set to `BEFORE_ON_PRIMARY_FAILOVER` (both measured on the primary of a MySQL 8.4.13 group). Replica
connections are pinned and not checked. Pools retire a connection after 10 minutes, so a long run opens a replacement
now and then and each pays the same. The
[`max_execution_time`](#max_execution_time-during-a-run) pin is one more setting in the pins' one `SET`, so it adds no
statement to these counts; the first statement, the `max_allowed_packet` read, runs before the pins, under the
server's global `max_execution_time`.

---

## Pausing a run: `sentinel_file`

```yaml
processing:
  sentinel_file: /var/run/goarchive/pause.flag
```

Before each batch, and before each page of recovery, GoArchive checks whether that file exists.
**While it is present, the run pauses**, re-checking every second and logging a reminder about
every 30 seconds. Remove the file to resume. Presence is the only signal; contents are ignored.
Empty (the default) disables it. A path that cannot be checked (for example, permission denied)
counts as absent: the run logs one warning and does not pause.

```bash
touch /var/run/goarchive/pause.flag   # pause, e.g. to relieve a struggling replica
rm /var/run/goarchive/pause.flag      # resume
```

- A paused run still holds both lock sets, so for the length of the pause a second run of the
  same job is refused as already running, and so is any run whose tables overlap.
- A first `Ctrl-C` or `SIGTERM` ends the pause and stops the run; a second signal cancels at
  once.

**A second input: the control socket.** With [runtime control](README_RUNTIME_CONTROL.md#runtime-control) enabled, `pause` over the
socket holds the run at the same places, and `resume` ends it; the sentinel file and the socket pause are two
inputs to one wait, and the run waits while either holds. `pause` takes effect at the next boundary and the
batch in flight finishes first. `resume` with the sentinel file still present clears the socket pause and
says so: the run stays paused, and its log says `Pause continues: control socket pause cleared, but sentinel
file … is still present`. A socket pause lives in the process: it ends with the run, and a rerun starts
unpaused, while the sentinel file persists across runs. The pause lines in the log and the `[PAUSED: …]`
reason name the inputs that hold, and `status` shows how long a pause has lasted.

---

## Replication gating

With `replication.enabled: true` ([options](README_CONFIGURATION.md#replication)), GoArchive
checks every configured replica **immediately before every delete chunk**, recovery's included
(after that chunk's `delete_sleep_seconds` pause, so the check is the last step before the
statement), and before a purge batch logs its roots, and **holds the job** while any of them is
unhealthy. The same run continues once the whole fleet is healthy again unless a
[stop ends the hold](#what-you-see-while-it-holds). Copy-only
never deletes, so it is never gated; throttle it with `sleep_seconds` or pause it with the
[sentinel](#pausing-a-run-sentinel_file).

A replica is unhealthy when it is unreachable, when replication is not configured or not
running, when it is further behind than `seconds_behind_source_within`, or when its status
cannot be read, a privilege error included: an account lacking
[`REPLICATION CLIENT`](README_PERMISSIONS.md#monitored-replicas-optional) holds the job rather
than being skipped. By default **every channel counts**; `channels` narrows that
([channel selection](README_CONFIGURATION.md#channel-selection)).

A server listed without a type is an asynchronous replica and needs a replication channel. A Group Replication
member with no asynchronous channel of its own reports none, since the group's own channels do not count, so
listed that way it holds the job with `REPLICATION_CONFIGURED`, whose detail ends with the hint that a Group
Replication member is listed with `type: group`. A member that also replicates from an outside source reports that
channel, and listed that way is judged by that channel alone. To watch a member, list it
with [`type: group`](README_CONFIGURATION.md#servers) and the two group bounds. `validate`, `dry-run` and a run's
start check the listing ([`REPLICATION_TYPE_CHECK`](README_VALIDATION.md#replication_type_check)). The rules for a group server are in [Group Replication](README_GROUP_REPLICATION.md).

### What you see while it holds

One `WARN` line when a server's hold begins, with the reason, and one at once whenever its cause
changes (`unreachable`, `unreadable`, `unhealthy`), with the cause it had and the time held so far.
While the cause stays the same, the line is written again, with the time held so far, on the first
failing check that comes a minute or more after that server's last hold line; each server has its
own minute, and the checks between write nothing. The checks keep their `check_interval`: at an
interval of a minute or more, with no wait cut short by a settings change, every check writes its
line. A repeated line carries the reason of the check it is written on: a reason that came and went
between two lines is not in the log. During a hold, `status` on the
[control socket](README_RUNTIME_CONTROL.md#runtime-control) shows the latest check's reason and
figures whether or not a line was written, so it shows such a reason while it lasts.

```
replication hold: server replica1.internal:3306 unhealthy (channel <default>: lag=42s tolerance=10s); job held, retrying in 5s
```

Healthy servers stay silent. Each recovered server gets one `INFO` line. Once all are healthy,
the gate checks for a stop before logging `job resuming` with the total hold time.
With `--progress` and a log file, the hold, recovery and resumption lines also reach stderr.
If the reason changes while a server is still down, the held time keeps accumulating.
A hold keeps no source session open, so it can last as long as the
replicas need. A first `SIGTERM` or `SIGINT` ends it without waiting for them to recover
([Graceful shutdown](#graceful-shutdown) names the one check it may wait for), with one more `WARN` line, which reaches stderr as the
hold lines do:

```
replication hold ended by a stop request; job held 2h14m5s
```

A stop that arrives while the gate is writing the `job resuming` line still ends the hold.
That line stays. One more `INFO` line says `the pass above does not stand, and the job does not resume`.
The `WARN` line follows. No `DELETE` runs on that pass. If a second signal cancels the run
during the same write, the gate writes only the `INFO` correction.

### What can change while it runs

With [runtime control](README_RUNTIME_CONTROL.md#runtime-control), `seconds_behind_source_within` and `check_interval` can be
changed while the run goes, and so can `group_applier_queue_within` and `group_certifier_queue_within` where
the gate lists a server of `type: group`. A change applies to every `DELETE` whose gate decision has not yet
been made. A probe round judges every server by the tolerance it loaded when it began, and every group server
by the one pair of bounds it loaded then, and a pass is valid only for the settings it was judged under: a
round that passes while the tolerance or a bound is lowered is discarded and judged again at once, so a delete
is never let through on a verdict made under settings that have since been replaced. The settings are read once more as the very last step of a pass, after the line that says the job
is resuming has been written and after a cached pass has been looked up, so a change made while those were
under way is not missed. What the log shows depends on when the change is found:

- **A round that passes under settings replaced while it ran** is discarded without a line. A server that
  looked recovered in it is not logged as recovered: that line waits for a round that stands. The call
  judges again at once, and a server that still fails continues its hold from where it began.
- **A failing round whose wait a gate setting cuts short** says so: `replication gate settings changed: the
  fleet is judged again at once, not in 5s`, since the last hold line written may have said
  `retrying in 5s`.
- **A gate setting change during the log writes** triggers a retry unless a stop or cancellation
  ends the hold. On a retry the "recovered" and "job resuming" lines stay. One more line says
  the pass above does not stand (`replication gate settings changed while the pass was being written: …`).
  The call keeps its original hold time and the same stop rules. Each "recovered" line ended
  that server's hold, so a server that still fails at the new settings starts a new one.

A tolerance or a group bound raised above its configured value goes
one step at a time ([the step rule](README_RUNTIME_CONTROL.md#the-tolerances-step-rule-and-the-warning)). `cache_ttl` is startup
configuration only: over the socket it is an unknown key.

### `cache_ttl` and the bounded detection delay

A **passing** verdict is cached for `cache_ttl` seconds, so a fast loop does not re-query healthy
replicas before every chunk; failures are never cached. For up to `cache_ttl` seconds after a
pass, a replica that has just become unhealthy is not noticed. `cache_ttl: 0` checks every time.

---

## Group Replication

Group Replication has its own document, [Group Replication](README_GROUP_REPLICATION.md). For a group, this reference still holds the
[replication gate](#replication-gating), the [runtime settings and status fields](README_RUNTIME_CONTROL.md#runtime-control) and the
[exit codes](#output-and-exit-codes).

## Runtime control

Enabling a run's control socket and its path, the `goarchive control` client, the protocol contract, the runtime settings, the `status-json` fields, the tolerance's step rule and security are in [Runtime control](README_RUNTIME_CONTROL.md).

---

## Crash recovery

There is no checkpoint. Each job's log records the roots of each batch with a status, written
in the same transaction as the work it describes
([statuses](README_JOBS_SCHEMA.md#ga_status-values)).

Rerun the same command to recover; there is no resume subcommand. Before its first batch, a run
replays its log, page by page:

- **archive** — `copied` roots: their trees are rediscovered from the source by key and checked
  against the destination; when the destination holds every rediscovered row, they are deleted
  child-first and the roots marked `completed`. Nothing is copied again.
- **purge** — `deleting` roots: their trees are rediscovered and deleted the same way; there is
  no destination to check.
- **copy-only** — nothing: each batch's copy, verification and log are one transaction, so a
  batch either happened or did not.

A root already gone from the source was deleted before the run stopped: by a crash after its
deletes and before it was marked completed, by a run that lost its locks between the same two
steps, or by another run that took the job over after a stall. Recovery deletes only the roots
still present, and warns about the rest. Then the run starts at the beginning of the `where`
range: completed archive and purge roots are gone from the source, so they are not seen again.

An archive page whose rediscovered rows the destination does not all hold is refused before any
delete: recovery stops, names the missing rows by table, and leaves the page's roots `copied`.
Every start checks again, so the refusal holds until the rows are resolved, and meanwhile no
other job sharing the tables runs.

- **A missing child row** was either written into its root's tree after the root was copied,
  against the [run contract](README_LIMITATIONS.md#no-ddl-and-no-concurrent-writes-during-a-run-contract),
  or lost by the destination. Copy it into the destination and rerun: recovery then deletes it
  with its tree. Remove it from the source only once you know it is not wanted, since the source
  may hold its last copy.
- **A missing root** was logged in the transaction that copied it, so the destination lost it
  (a restore, a failover that lost transactions, a retention job on the archive tables). Restore
  it to the destination and rerun, or
  [abandon the logged roots](README_JOBS_SCHEMA.md#abandoning-logged-roots).

A root gone from both the source and the destination exists on neither server; recovery warns,
naming it, and finishes the page.

### Changing `PAD_CHAR_TO_FULL_LENGTH` with unfinished work

[`PAD_CHAR_TO_FULL_LENGTH_CHECK`](README_VALIDATION.md#pad_char_to_full_length_check) and
[`PAD_CHAR_KEY_CHECK`](README_VALIDATION.md#pad_char_key_check) refuse a job before it takes its locks, attaches to
its log or replays it, so a refused job changes nothing in the database (its control socket may already be open,
and its log lines written). Neither can tell whether the job has unfinished work: preflight does not read the log.

The log does not record the setting it was written under. Its key columns have the root key's own types
([`archiver_job_log_<id>`](README_JOBS_SCHEMA.md#archiver_job_log_id)), so a logged `CHAR` key reads back as the
current session returns it: padded to the column's width with the mode on, without the padding with it off. Measured
on jobs that a GoArchive without these checks left unfinished with the mode on both servers, started again with it off
on both:

| Unfinished work | What the next run did |
|---|---|
| Archive and purge, a `CHAR(8)` key and a `CHAR(8)` relation column, under a NO PAD and a PAD SPACE collation | Recovery finished both logged roots and the run found no new one; both servers as a clean run leaves them |
| Archive whose copy had committed, a `CHAR(8)` parent key and a `CHAR(12)` child `foreign_key` with an `ON DELETE CASCADE` | The copy had missed the children. Recovery found them, saw that the destination did not hold them, and stopped before any delete, naming them; nothing was lost |
| Purge whose `where` selects other rows without the mode | Recovery finished its one logged root; the run then selected a root the `where` had not matched before, and deleted its tree |

These are three cases, not a rule for every job: a destructive job resumes straight into whatever its `where` then
selects. Before changing the setting of a server that a job with unfinished work uses:

1. Reconcile the job's logged roots and their children on both servers.
2. Where children could have been missed (an archive of `CHAR` keys with the mode on both servers, before this check
   existed), compare the archive with an independent copy of the source from before the run: the log records roots,
   not how many children each had.
3. Before resuming a destructive job under the other setting, review every root its `where` then selects.
   [`dry-run`](#commands) prints the count and the first batch only, and does not replay the log.

### Graceful shutdown

The first `SIGTERM` or `SIGINT` lets the batch or recovery page in flight finish, then stops the
run with exit code 3; with `--progress` the closing block says so, and the run's log ends with
`Run stopped …`. During a [replication hold](#replication-gating) the first signal ends the hold
without waiting for the replicas: the run stops there with exit code 3, nothing is rolled back,
and the held batch's roots stay logged for the next run's [recovery](#crash-recovery) (a purge
held before it logs its roots leaves nothing). One wait remains: a signal that lands while the
gate is making a chunk's first check of the replicas waits for that check to return, which for an
unreachable replica can be the connection timeout, longer than a container's grace period. Once
the gate has seen an unhealthy replica, a signal ends the hold at once. The closing counts then read: `roots` and
`batches`, the work completed; `copied` and `deleted`, the rows committed, the stopped batch's
included. A second signal cancels at once: the open transaction rolls back, the log ends with
`Run failed`, the cancellation and the counts so far, and the next run's recovery finishes what
the log holds. A third terminates the process.

A `stop` over the [control socket](README_RUNTIME_CONTROL.md#runtime-control) is the first phase, exactly as the first `SIGTERM` is:
the same log line and the same stop, so the same boundary stop and the same immediate end of a replication
hold. `OK` acknowledges the request, not an outcome: the exit code is decided as for a signal (3 if the run
stopped before the end of the `where` range without an error, 0 if the batch in flight was the last short
batch and the run completed, 1 if an error met the stop). A second `stop` says it is already stopping, and no
socket command cancels a run: a real signal after a `stop` is the second phase. `status` answers until the
run ends.

---

## Resume semantics

What a rerun does with work already done:

- **archive and purge** — recovery finishes the logged roots, then the scan starts over; the
  rows already archived or purged are no longer in the source. A root key that returns to the
  `where` range after its job finished it fails its batch, naming the root: that is outside the
  run contract, and the error names the log row to delete to process it again.
- **copy-only, `resume: false`** (the default) — a plain copy. A root already in the destination
  fails its batch on the duplicate key (or, when its destination rows are gone, on its completed
  log row), the batch rolls back, the run stops, and the error suggests `resume: true`.
- **copy-only, `resume: true`** — each batch drops the roots this job logged as copied before,
  and copies the rest. Every run rescans the whole `where` range.

Before any of this, startup checks the job against its registration: its type, root table and
root key are fixed, and while it has logged work, the config that work depends on must not
change ([Startup checks](README_JOBS_SCHEMA.md#startup-checks)).

---

## Concurrency and locking

GoArchive runs [sequentially by design](README_LIMITATIONS.md#sequential-by-design): two runs
that would touch the same source table never run together, whatever their job names, root
tables or destinations. A run holds two sets of MySQL user-level locks (`GET_LOCK()`) for its
whole length, each on a dedicated session, and on a new tracking schema a third lock for a
moment before them. They are names in MySQL's lock registry, **not table
locks**: GoArchive never runs `LOCK TABLES`, and a name locks no table or row, so the
application's reads and writes are not blocked by it. It only stops another GoArchive run.

**The schema lock**, on the destination, is held only while a run creates a new tracking schema
(a `job_schema` with no `3.1` label yet). One run at a time creates the tables and the label;
another run starting then waits for it, up to 60 seconds, finds the schema ready and goes on.
If the lock is still held after 60 seconds the run does not start (exit code 4) and names the
connection holding it. A schema already labelled takes no lock. Then:

1. **The job lock**, on the destination, beside the tracking tables. It is taken first (after
   the schema lock, on a new tracking schema), so a second run of the same job is refused as
   `job "<name>" is already running: its advisory lock is held by another session
   (destination connection <id>)`.
2. **A lock name for every table of the job's tree**, root included, on the **source**: the
   one server every run that could conflict shares. A run whose tree shares a table with a
   running job is refused before it does anything:
   `the source table <database>.<table> is in use by another GoArchive run (source connection
   <id>). Jobs whose tables overlap run one at a time; this run did nothing`. This holds for
   every job type and across destinations: the same source tables archived to two
   destinations run one after the other, and so do two copy-only jobs reading the same tables.
3. **The unfinished-work guard**, while both lock sets are held. A live job is already refused
   by the table lock names; the guard protects a job that stopped (a crash, an error, a stop
   during recovery) until its own rerun finishes that work. The run is refused before it does
   anything when another job in this run's registry
   ([limits](README_LIMITATIONS.md#sequential-by-design)):
   - is on **the same source data**,
   - shares a table of its tree with this run's,
   - and is marked running, or holds unfinished roots (`copied` or `deleting`) in its log,
     whatever its status.

   *The same source data* is:
   - this server's own: its `server_uuid`, or the group name configured on it (a run on an
     `ONLINE` member records the group's name, [the binding](README_JOBS_SCHEMA.md#startup-checks));
   - that of a server whose transactions are in this server's `gtid_executed`: a promoted
     replica, a clone, shards provisioned from one another (which keep each other's uuids in
     `gtid_executed`), a server this source replicates from, and, for a job recorded on a
     group's name, a server outside the group that replicates from a member (the group's
     transactions carry its name). A server that replicates from this source holds this
     source's data, not the other way round, so a job recorded there is another server's;
   - where the server cannot tell, every server's database of the same name in the registry,
     counted as one:
     - on a server with a Group Replication group name configured, whatever the state of its
       membership (`ONLINE`, `RECOVERING`, `OFFLINE`, or no row of its own): a group logs its
       transactions under its name, not a member's uuid, so another member's uuid need not be in
       any `gtid_executed`;
     - without `gtid_mode = ON`.

   The refusal lists each job with its state and the tables it shares, and the way out: rerun
   that job so its recovery finishes its work. A job marked running with nothing in its log,
   whose process is gone, is cleared as before
   ([Clearing a stale running job](README_JOBS_SCHEMA.md#clearing-a-stale-running-job)). The
   refusal exits 4 while every job it names is live (marked running, heartbeat within the last
   60 seconds), and 1 otherwise: a stopped job's work waits for that job's rerun, by its
   schedule or by an operator.

Every lock name is a prefix and a hash, so any table or job name fits MySQL's 64-character
limit. MySQL computes the same names, so you can find a holder from SQL:

```sql
-- the job lock of job_name in job_schema (run on the destination)
SELECT IS_USED_LOCK(CONCAT('goarchive:j:', LEFT(SHA2(CONCAT(LOWER('<job_schema>'), CHAR(0), LOWER('<job_name>')), 256), 32)));
-- the lock on database.table (run on the source)
SELECT IS_USED_LOCK(CONCAT('goarchive:t:', LEFT(SHA2(CONCAT(LOWER('<database>'), CHAR(0), LOWER('<table>')), 256), 32)));
-- the schema lock of a new tracking schema (run on the destination)
SELECT IS_USED_LOCK(CONCAT('goarchive:s:', LEFT(SHA2(CONCAT(LOWER('<job_schema>'), CHAR(0), LOWER('')), 256), 32)));
```

The result is the holding connection id (`SHOW PROCESSLIST`), or `NULL` when the lock is free.
A run also logs each lock with the job or table it stands for, at debug level.

A run needs at least two source connections and three destination connections
(`max_connections`).

### Heartbeat and keepalive timing

| Constant | Value |
|----------|-------|
| Heartbeat write interval | 15 seconds |
| Staleness threshold | 60 seconds |
| Consecutive heartbeat failures before the run stops | 3 |
| Lock-ownership check, each lock set | 30 seconds, and before every commit |
| Lock session `wait_timeout` | 300 seconds |
| Schema-lock wait, new tracking schema | 60 seconds |

### The lock sessions must stay alive

Every 30 seconds, and again before every transaction the run commits, the run checks that its
own sessions still hold both lock sets. If either is lost, the run stops and the transaction
in flight rolls back: GoArchive never commits a copy, a delete or a log write without its
locks. The check comes after the transaction's writes and before its `COMMIT`.

Each lock session runs with `wait_timeout = 300`, and the 30-second check keeps it from
idling that long. If goarchive's process dies, the server frees its locks at once. If its
host or network is lost, the server frees them within 5 minutes: a run started before then is
refused at once (the job and table locks never wait; only the schema lock of a new tracking
schema waits, up to 60 seconds), and the next start after that goes through.

A run that lost its job lock may find the job already started again by another run. It then
leaves the job's status to that run and its error names that run's destination connection.
