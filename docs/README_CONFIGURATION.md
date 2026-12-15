# Configuration Reference

Every block, option, default and precedence rule in `archiver.yaml`. An annotated example ships
as [`configs/archiver.yaml.example`](../configs/archiver.yaml.example).

**Related:** [Validation & Preflight](README_VALIDATION.md) ·
[Permissions](README_PERMISSIONS.md) · [Operations](README_OPERATIONS.md) ·
[Limitations](README_LIMITATIONS.md) · [Upgrading to 3.0](README_UPGRADING_3_0.md) ·
[Upgrading to 3.1](README_UPGRADING_3_1.md) · [← Back to README](../README.md)

---

## Contents

- [How configuration is loaded](#how-configuration-is-loaded)
- [`source:` / `destination:`](#source--destination)
- [Session settings](#session-settings)
- [`replication:`](#replication)
- [`jobs:`](#jobs)
- [`processing:`](#processing)
- [`safety:`](#safety)
- [`verification:`](#verification)
- [`logging:`](#logging)
- [`control:`](#control)
- [Per-job overrides and precedence](#per-job-overrides-and-precedence)
- [Identifier rules](#identifier-rules)

---

## How configuration is loaded

GoArchive reads **exactly one** YAML file, `--config`/`-c` (default `archiver.yaml` in the
working directory). There is no merging, no directory scan and no fallback chain. Values the
file leaves out take the defaults below.

The file is read strictly. A validation error names the field it concerns; an unknown key also
its line; a YAML parse error reports the line where the parser has one:

- **Unknown keys are refused.** Key names are exact and lowercase.
- **One YAML document per file:** a second document after `---` is refused.
- **Each job type accepts only the settings it uses** ([`jobs:`](#jobs)).
- **Values are taken as written.** The file expands no environment variable: `${NAME}` is sent as
  those characters. To keep a password out of the file, use
  [`login_path` or `password_file`](#where-the-user-and-password-come-from).

Only `--log-level`, `--log-format` and `--verification` override the file. Batch sizes, sleeps
and the sentinel file are file-only at the start of a run, deliberately: one file holds many jobs,
and one CLI value cannot suit them all. A run that has [runtime control](README_RUNTIME_CONTROL.md#runtime-control)
enabled can change some of them while it works; a runtime change is **run-scoped**: it lasts until the run
ends, and the next run starts from the file again. `goarchive validate` loads the file and runs preflight for every job, or
for one with `--job`.

---

## `source:` / `destination:`

Connection settings. Both blocks take the same options except `job_schema`, which is the
destination's only: a `source.job_schema` is refused when the file loads, since the tracking tables
live on the destination server.

| Option | Description | Default |
|--------|-------------|---------|
| `host` | Database host | **required** |
| `port` | Database port (1–65535) | `3306` |
| `user` | Username | **required** unless `login_path` |
| `password` | Password | — |
| `login_path` | A login path of MySQL's login file, which gives `user` and `password` ([Where the user and password come from](#where-the-user-and-password-come-from)). Not with `user`, `password` or `password_file` | — |
| `password_file` | The absolute path of a file holding the password, for the `user` written in the block ([Where the user and password come from](#where-the-user-and-password-come-from)). Not with `password` or `login_path` | — |
| `database` | Database name | **required** |
| `tls` | `disable`, `preferred`, `skip-verify` or `required` ([TLS and login](#tls-and-login)) | `preferred` |
| `max_connections` | Max open connections, not negative; `0` means the default. A pool below 2 on the source or 3 on the destination is refused when the file loads, by every command that reads it (`validate` and `dry-run` included): a run needs that many at once | `10` |
| `max_idle_connections` | Max idle connections, not negative; `0` means the default, and never more than `max_connections` | `5` |
| `max_execution_time` | The SELECT budget of this endpoint's sessions, in milliseconds, from `0` to `4294967295`: MySQL ends a read-only SELECT that runs longer with error 3024, and the command fails ([A read that runs out of time](README_OPERATIONS.md#a-read-that-runs-out-of-time)). `0` means no limit, whatever the server's global. Read like the file's other whole numbers: `1.5` is 1, and a key with no value, or `null`, is `0`. It holds for every job in the file and is set on each connection as the connection opens: no flag and no [runtime setting](README_RUNTIME_CONTROL.md#runtime-control) changes it | `0` |

Source and destination must be different databases
([`SRC_DEST_IDENTITY_CHECK`](README_VALIDATION.md#src_dest_identity_check)).

Nothing in either block says whether the server is a Group Replication member: point them at one
as at any server. Whether it is a member is a fact the server reports, and `validate`, `dry-run` and
the run's log print what was found ([Group Replication](README_GROUP_REPLICATION.md#what-you-see)).
What the replication gate watches is declared, not detected: list the members to watch under
[`replication.servers`](#servers) with `type: group`.

### TLS and login

`tls` sets how the connections to a server are protected. The same four values apply to each
[`replication.servers`](#servers) entry.

| `tls` | The connection |
|-------|----------------|
| `disable` | Plain TCP |
| `preferred` (default) | TLS when the server offers it, plain TCP when it does not. The server's certificate is not checked |
| `skip-verify` | Always TLS. The certificate is not checked: the connection is encrypted, but a host that poses as the server is not detected |
| `required` | Always TLS, with the certificate chain and the host name verified: the certificate must be signed by a CA the machine running GoArchive trusts, and name the host in its subject alternative names |

The account logs in with the authentication plugin the server sets for it; the file has no option
for it.

- **`caching_sha2_password`**, MySQL's default, works. A login the server has cached sends only a
  scramble of the password. A full login (the cache is empty, for example after a server restart)
  sends the password itself: over TLS when the connection has it, otherwise encrypted with the RSA
  public key the server sends, which is not checked against a key you hold.
- **`mysql_native_password`** works where the server still offers it (MySQL 8.4 turns it off by
  default, and 9.x removes it).
- **`mysql_clear_password`**, used for PAM and LDAP logins, cannot log in, over TLS or not:
  GoArchive leaves the driver's `AllowCleartextPasswords` option off, and that plugin needs it.

`preferred`, `skip-verify` and a plain connection do not prove the server's identity, so a full
login can hand the password to a host that poses as the server. On a network you do not trust, use
`tls: required`.

#### Where the user and password come from

`source`, `destination` and each [`replication.servers`](#servers) entry take their user and
password from one of three places:

- **The job file:** `user` and `password`.
- **A login path**, `login_path: <name>`: the user and the password of that login path of MySQL's
  login file, which `mysql_config_editor` writes. The block holds no `user`, `password` or
  `password_file`.
- **A password file**, `password_file: <absolute path>`: the password, read from the file. The
  block's `user` stays in the job file, and the block holds no `password` or `login_path`.

So one person can write a job file as a template, with `login_path` or `password_file` and no
password, and another can run it with their own credentials. `host`, `port` and `tls` always come
from the job file: a login path's own `host`, `port` and `socket` are not used.

GoArchive reads these files when it loads the job file, for every command, and every `replication.servers`
entry is read, with replication disabled too. It reads them once, like the job file itself. A run opens every
connection with the user and password it read at its start. It can open new connections throughout the run.
Its pools retire a connection after 10 minutes or after 5 minutes idle. So a password changed during a run, on
the server and in the file, is not seen by that run: the connections it holds keep working, and the server
refuses the next one it opens. To change a password while a run is in progress, keep the old one valid until
the run ends, which MySQL's
[dual passwords](https://dev.mysql.com/doc/refman/8.4/en/password-management.html#dual-passwords) do:
`ALTER USER … IDENTIFIED BY '<new>' RETAIN CURRENT PASSWORD`, then `ALTER USER … DISCARD OLD PASSWORD` once no
run that read the old one is left.

A problem in these keys or files is refused (exit 2), naming the block and the key:

- **One source per secret.** `login_path` beside `user`, `password` or `password_file`, and
  `password_file` beside `password`, are refused. The keys are judged after YAML anchors and merge
  keys (`<<`) apply, and a key counts when it is present, even empty.
- **An empty `login_path` or `password_file`** is refused, as a template value left unfilled. A `password_file`
  path must be absolute. On Windows it must also begin with a drive letter, as in `C:\secrets\source.pw`: a
  network path (`\\server\share\…`, `//server/share/…`) and a device path (`\\?\…`, `\\.\…`) are refused, and
  nothing is opened. A share mapped to a drive letter is accepted.
- **No refusal prints the value of `login_path`**, in case a password was left there by mistake. **A refusal
  prints the value of `password_file` in two cases only:** the file's mode is refused, or the system denies
  permission to open it, on the file or on a directory on the way to it. In both, the value names a file, or
  leads through a directory, that the system found: it is a path. Every other refusal gives its cause without
  the value: a value that is empty, begins with `~`, is relative or, on Windows, does not begin with a drive
  letter; a path that names no file; and any other failure to open it.

**The login file** is the one MySQL's clients read: the path in `MYSQL_TEST_LOGIN_FILE` when it is
set, which must be absolute; otherwise `.mylogin.cnf` in `$HOME`, or `MySQL\.mylogin.cnf` in
`%APPDATA%` on Windows. On Linux and macOS a file that its group or others can access, or its owner
can execute, is refused, as MySQL's clients ignore it: give it mode `0600`. Only the named login path
is read, and it must hold a `user`, not empty, and a `password`; an empty `password` is an empty
password. The `mysql` client also fills a missing option from `[client]` and `[mysql]`, so a
`mysql --login-path=<name>` login that works does not prove that the login path holds both: check it
with `mysql_config_editor print --login-path=<name>`. The file is obfuscated, not encrypted: its key
is inside it, so anyone who can read the file can decode the password. What protects it is its mode,
and that the password is not in the job file.

**A password file** holds the password alone, at most 4096 bytes. One final line end, LF or CRLF, is removed,
as `echo` and secret stores often add one; every other byte is kept, spaces included. A file that begins with
a UTF-8 byte order mark, which some Windows editors write, is refused: save it without one. A file that holds
nothing, or only that line end, is refused as holding no password. A file that holds another line end
or a NUL byte is refused as an invalid one-line password file. On Linux and macOS its owner may read
and write it, its group may only read it, and others get nothing: `0600`, `0400`,
`0640` and `0440` are accepted, and `0644`, `0444` and `0660` are refused.

Both files are opened through links, and must be regular files.

- **In Docker**, mount the file read-only, readable by the user the container runs as. The image
  runs as UID 65532, so either the file belongs to that user, or the container runs as you, with
  `--user "$(id -u):$(id -g)"` ([INSTALL.md](../INSTALL.md#run-the-published-image)). For a login
  path, also set `MYSQL_TEST_LOGIN_FILE` to the file's absolute path in the container: the image's
  user has no home directory of its own. The variable does not make a `0600` file readable by
  another user.
- **In Kubernetes**, mount the password from a secret volume with `defaultMode: 0440` and the pod's
  `fsGroup`, and name it with `password_file`. A secret volume's default mode, `0644`, and Docker
  swarm's `0444` are refused.

### `job_schema` (destination only)

| Option | Description | Default |
|--------|-------------|---------|
| `job_schema` | Schema holding the tracking tables (`archiver_job`, `archiver_job_log_<id>`, `goarchive_meta`) | same as `database` |

```yaml
destination:
  database: archive
  job_schema: goarchive
```

**A DBA must create this schema.** GoArchive never issues `CREATE DATABASE`; it creates the
tracking tables, so its account needs `CREATE` there
([Permissions](README_PERMISSIONS.md#why-create-on-the-tracking-schema)). The tables:
[Job Tracking Schema](README_JOBS_SCHEMA.md).

**One `job_schema` per source server where database names repeat.** A job that stopped with
unfinished work holds its tables against the other jobs in its registry on the same source
data. Where a server cannot tell its data from another's (no `gtid_mode = ON`, or a Group
Replication member), every source database of the same name in one registry counts as one, and
shards provisioned from one another carry each other's uuids in `gtid_executed`, so one server's
stopped job holds the same-named tables of the other server
([Sequential by design](README_LIMITATIONS.md#sequential-by-design)). A
`job_schema` per source server keeps them apart.

---

## Session settings

GoArchive sets these on every connection it opens, at session scope only; it never changes a
server's global. Only `max_execution_time` is configurable, for each endpoint.

| Setting | Value | Why |
|---------|-------|-----|
| `time_zone` | `'+00:00'` | MySQL converts `TIMESTAMP` through the session zone on every read and write; UTC on both sides keeps each value the same instant. Startup refuses a server or proxy that does not honour it. `DATETIME`, `DATE` and `TIME` are unaffected |
| `autocommit` | `1` | Tracking writes outside the copy and delete transactions must not stay open under a global `autocommit = 0` |
| `sql_mode` | the inherited mode plus `NO_AUTO_VALUE_ON_ZERO` | An explicit zero in an AUTO_INCREMENT column stays zero ([`AUTO_INCREMENT_ZERO_MODE_CHECK`](README_VALIDATION.md#auto_increment_zero_mode_check)) |
| `sql_notes` | `1` | Notes are kept, so INSERT diagnostics see them |
| `sql_select_limit` | `18446744073709551615` (no limit) | A server's global limit would cap every read without its own `LIMIT`: column lists and discovery would silently see only that many rows, and verification would hash only the columns read; a short copy read or row count fails loudly |
| `wait_timeout` | `GREATEST(@@GLOBAL.wait_timeout, 28800)`; `300` on the two lock sessions | A batch's source session waits while the destination copies, verifies and commits; a shorter server value could close it under the batch. No batch session is held through a pause or a replication hold; the two lock sessions are. A lock session is checked every 30 seconds, and its 300 seconds bound how long a lost host keeps its locks ([The lock sessions must stay alive](README_OPERATIONS.md#the-lock-sessions-must-stay-alive)) |
| `max_execution_time` | the endpoint's [`max_execution_time`](#source--destination), `0` when the file leaves it out; `0` on the replication gate's monitor sessions and on the session that waits for the tracking schema's creation lock | A server's global SELECT budget would end a long discovery, copy, verification or tracking read with MySQL error 3024. The driver's first read on a new connection, `SELECT @@max_allowed_packet`, runs before this value is set, under the server's global: a global short enough to end that read fails the connection whatever the file sets |
| character set | `utf8mb4`, collated `utf8mb4_general_ci` (`SET NAMES` after authentication, so after any `init_connect`) | GoArchive reads and binds every value through the session's character set; a narrowed session would read text it cannot hold as `?` ([`SESSION_CHARSET_CHECK`](README_VALIDATION.md#session_charset_check)) |
| `max_error_count` | raised from 0 to 1024 (source and destination) | GoArchive reads every statement's warnings ([`MAX_ERROR_COUNT_CHECK`](README_VALIDATION.md#max_error_count_check)) |
| `group_replication_consistency` | set to `BEFORE_ON_PRIMARY_FAILOVER` when the session is `EVENTUAL` and the Group Replication plugin is `ACTIVE` (source and destination); a stronger value is kept, and a server without the plugin is left alone | A session behind this fence is held on a newly elected primary until it has applied its backlog, so no read or write is served from before it ([`GROUP_CONSISTENCY_CHECK`](README_VALIDATION.md#group_consistency_check)) |

The `sql_mode` pin adds `NO_AUTO_VALUE_ON_ZERO` and nothing else, so a job's `where` means what it means in the
operator's own session. `PAD_CHAR_TO_FULL_LENGTH` in particular is kept as the server sets it; the two data
connections must agree on it, and with it on, a job may not address rows by a `CHAR` column
([`PAD_CHAR_TO_FULL_LENGTH_CHECK`](README_VALIDATION.md#pad_char_to_full_length_check),
[`PAD_CHAR_KEY_CHECK`](README_VALIDATION.md#pad_char_key_check)).

---

## `replication:`

Optional. Holds the job while any monitored replica is unhealthy, before every delete chunk, and
continues the same run once they all recover
([Replication gating](README_OPERATIONS.md#replication-gating)). Copy-only never deletes and is
never gated. Absent, monitoring is off.

| Option | Description | Default |
|--------|-------------|---------|
| `enabled` | Turn replication gating on | `false` |
| `seconds_behind_source_within` | Lag tolerance in seconds for the asynchronous servers; `0` demands exact sync. Not negative | `10` |
| `group_applier_queue_within` | The transactions any member of a `type: group` server's view may have waiting to be applied; `0` tolerates none. Not negative. **Required, with no default, when a server is `type: group`**, whether or not the block is enabled; without one it may be absent, and a value that is set is still validated | — |
| `group_certifier_queue_within` | The same for the transactions waiting to be certified. Both bounds are also runtime settings of a run whose gate lists a group server: the file's value is where the run starts and what a raise above it is measured by ([the setters](README_RUNTIME_CONTROL.md#the-tolerances-step-rule-and-the-warning)) | — |
| `check_interval` | Seconds between re-checks while holding; positive **when enabled**, and at most `9223372036` (the interval must fit a duration) | `5` |
| `cache_ttl` | Seconds a **passing** verdict stays fresh; `0` checks every time. Not negative | `15` |
| `servers` | The servers to monitor, asynchronous replicas and Group Replication members; at least one **when enabled** | — |

The 2.0 `replica:` block and `safety.lag_threshold` / `safety.check_interval` are refused
([Upgrading to 3.0](README_UPGRADING_3_0.md#configuration-changes)).

### `servers[]`

| Option | Description | Default |
|--------|-------------|---------|
| `host` | Replica host, without a newline or carriage return | required |
| `port` | Replica port (1–65535) | `3306` |
| `user` | Account that reads replication status | required unless `login_path` |
| `password` | Account password | — |
| `login_path` | A login path giving `user` and `password`, as in [`source:` / `destination:`](#source--destination) | — |
| `password_file` | The absolute path of a file holding the password, as in [`source:` / `destination:`](#source--destination) | — |
| `tls` | `disable`, `preferred`, `skip-verify` or `required` ([TLS and login](#tls-and-login)) | `preferred` |
| `type` | `async`, a replica with replication channels, or `group`, a member of a Group Replication group. Any other value is refused, naming both | `async` |
| `channels` | The replication channels to gate on. **Asynchronous servers only**: a `type: group` server takes none, because a group has no channels to select, and a file that lists some is refused | _(all)_ |

A `type: group` server needs both group bounds above. The listing is checked by
[`REPLICATION_TYPE_CHECK`](README_VALIDATION.md#replication_type_check) in `validate`, `dry-run` and a
run's start: its plugin must be active, with a group name, and the source's own group when the source is a
member. A member with no asynchronous channel of its own, listed without a type, is an asynchronous server with
no channel to gate on, and holds the job; a member that also replicates from an outside source, listed that way,
is judged by that channel ([Replication gating](README_OPERATIONS.md#replication-gating)).

The gate judges a group server by what the group says of itself: the state of every member of its view and the size of
the applier and certification queues, against the two bounds above, and not by a lag
([Group Replication members](README_GROUP_REPLICATION.md#group-replication-members)). Its account needs `SELECT` on two
`performance_schema` tables instead of `REPLICATION CLIENT`
([Permissions](README_PERMISSIONS.md#monitored-replicas-optional)).

### Channel selection

MySQL's default channel is **named `""`** — an empty name, not an absence:

| `channels` value | Gates on |
|---|---|
| omitted, or `[]` | every channel the server reports |
| `[""]` | the default channel only |
| `["", "billing"]` | the default channel **and** `billing` |

A listed channel missing from the server fails the check rather than being ignored. Logs show
the default channel as `<default>`. Two servers may not share a `host:port`, and one server may
not list a channel twice. Each monitored asynchronous replica's account needs
[`REPLICATION CLIENT`](README_PERMISSIONS.md#monitored-replicas-optional) (a `type: group` server
uses the two `performance_schema` grants instead). Per-server settings
are validated whenever present, even with `enabled: false`, so a disabled block cannot hide a
typo.

---

## `jobs:`

A map of job name → job. At least one job is required. **Job names** are kept as written and
must be printable ASCII without spaces, not starting with `-` (the command line would read it as a
flag), at most 255 characters; two names that differ only in letter case are refused. The name on
the command line must match exactly.

| Option | Description | Required |
|--------|-------------|----------|
| `job_type` | `archive`, `purge` or `copy-only`; the job runs only under that command | yes |
| `root_table` | The table the job starts from | yes |
| `primary_key` | The root's primary key: a column, or a list for a composite key | yes |
| `where` | SQL condition selecting the root rows | yes |
| `relations` | The child tables | no |
| `resume` | Copy-only only: `true` skips the roots this job copied before ([Resume semantics](README_OPERATIONS.md#resume-semantics)) | no (`false`) |
| `processing` | [Per-job processing](#per-job-overrides-and-precedence); a copy-only job may not set `batch_delete_size` or `delete_sleep_seconds` | no |
| `verification` | [Per-job verification](#verification); not on purge jobs | no |
| `logging` | [Per-job logging](#per-job-overrides-and-precedence) | no |
| `control` | [Per-job runtime control](#per-job-overrides-and-precedence) | no |

### `where` is mandatory

There is no implicit "archive everything": an empty `where` fails validation. To process a whole
table, say so: `where: "1=1"`.

`where` is a **raw SQL condition**, trusted operator input
([Trust model](README_LIMITATIONS.md#trust-model)). GoArchive defends against the operator's
**mistakes**, not against the operator. Each database call carries one statement, so
text that adds a second fails with a syntax error. The root table is queried without an alias,
so a subquery refers to the row being tested by the table name (`orders.id`). Every run starts
at the beginning of the `where` range; the rows it selects must stay unchanged while GoArchive
handles them ([the run contract](README_LIMITATIONS.md#no-ddl-and-no-concurrent-writes-during-a-run-contract)).

`where` runs **in a UTC session** ([Session settings](#session-settings)). A `TIMESTAMP` column
compared with `NOW()` is unaffected, but a `DATETIME` column compared with `NOW()`, a `TIMESTAMP`
column compared with a bare literal, and `CURDATE()` / `DATE()` day boundaries sit at UTC rather
than the server's zone. To pin a local boundary, give the literal an offset
(`created_at < '2025-01-01 00:00:00+03:00'`) or use `CONVERT_TZ`.

### `primary_key` documents the key

`primary_key` is required on the root and on every relation. It documents the key: GoArchive
reads every key from MySQL and builds all SQL from that, and preflight refuses a `primary_key`
that does not name exactly the table's `PRIMARY KEY` columns, in key order and spelling
([Primary key checks](README_VALIDATION.md#primary-key-checks)). A composite key is a list:

```yaml
primary_key: [order_id, line_no]
```

### `relations:`

Each relation is one child table; relations nest for grandchildren, at most 10 levels deep. A
table may appear once in a job.

| Option | Description | Required |
|--------|-------------|----------|
| `table` | The child table | yes |
| `primary_key` | The child's primary key: a column or a list | yes |
| `foreign_key` | The child's column, or list of columns, that holds the parent's key | yes |
| `references` | The parent's key columns, paired with `foreign_key` by position; each parent key column exactly once | only when the parent key has more than one column |
| `dependency_type` | `1-1` or `1-N`, shown by `plan` | no |
| `relations` | Nested child relations | no |

```yaml
relations:
  - table: order_lines
    primary_key: [order_id, line_no]
    foreign_key: order_id                  # parent key (id) has one column: references may be omitted
    relations:
      - table: line_notes
        primary_key: id
        foreign_key: [order_id, line_no]
        references: [order_id, line_no]    # pairs with foreign_key by position
```

A relation needs no foreign key in the database: relations an application manages are declared
here like any other. Each child needs an index whose leading columns are its `foreign_key`
columns ([`FK_INDEX_CHECK`](README_VALIDATION.md#fk_index_check)). Where the database does declare
foreign keys, the relations must mirror them, nesting and pairing included
([Foreign key checks](README_VALIDATION.md#foreign-key-checks)).

---

## `processing:`

| Option | Description | Default |
|--------|-------------|---------|
| `batch_size` | Root keys per batch, and the most keys any copy, verification or discovery statement addresses. Positive | `1000` |
| `batch_delete_size` | Keys per `DELETE` chunk. Positive | `500` |
| `sleep_seconds` | Pause between batches; fractions accepted. Not negative, finite, and must fit a duration (less than `9.2e9` seconds) | `1` |
| `delete_sleep_seconds` | Pause between consecutive delete chunks of a batch, across tables; fractions accepted. Not negative, finite, and must fit a duration (less than `9.2e9` seconds) | `0` |
| `sentinel_file` | While this path exists, the run pauses before its next batch | _(empty)_ |

How to choose values: [Tuning throughput](README_OPERATIONS.md#tuning-throughput). The statement
sizes `batch_size` must fit: [`MAX_ALLOWED_PACKET_CHECK`](README_VALIDATION.md#max_allowed_packet_check).
The sentinel: [Pausing a run](README_OPERATIONS.md#pausing-a-run-sentinel_file).

---

## `safety:`

| Option | Description | Default |
|--------|-------------|---------|
| `disable_foreign_key_checks` | Copy with `FOREIGN_KEY_CHECKS = 0` on the destination | `false` |

### `disable_foreign_key_checks`

Enable it when the destination was created from a schema-only dump and its lookup tables
(outside the job) are empty but still carry foreign keys: copying child rows that reference them
otherwise fails with error 1452. Do not enable it to cover a relation tree whose order you have
not checked. The setting applies to the copy's own destination connection and is reset to `1`
before that connection returns to the pool. Every archive and copy-only run with it prints a
warning.

---

## `verification:`

One value, globally or per job:

| Value | Compares | Notes |
|-------|----------|-------|
| `sha256` (default) | a row count and one SHA-256 over every copied row, per table, on both servers | Detects a changed value ([how rows are hashed](README_VALIDATION.md#sha256-verification)) |
| `count` | each table's row count on both servers against the keys requested | Proves which keys landed, not their values: a transliterated or truncated text goes unseen, so a non-key charset difference is fatal under it ([Charset and collation](README_VALIDATION.md#charset-and-collation)); a warning is printed before the run, and a further one names the job's JSON columns ([why](README_COMPAT.md#json-values-that-do-not-survive-a-text-copy)) |
| `none` | nothing | Conversion warnings (1264, 1265, 1292, 1366) are accepted and counted, and an archive then deletes the source rows. As under `count`, a non-key charset difference is fatal ([Charset and collation](README_VALIDATION.md#charset-and-collation)); a warning is printed before the run, and a further one names the job's JSON columns |

```yaml
verification: sha256          # global
jobs:
  copy_old_orders:
    verification: count       # this job only
```

Verification runs inside the batch's destination transaction, before anything is logged or
deleted: a mismatch rolls the batch back and stops the run. Purge copies nothing and takes no
`verification`. The 2.x `method` / `skip_verification` block is refused
([Upgrading to 3.0](README_UPGRADING_3_0.md#configuration-changes)).

---

## `logging:`

| Option | Description | Default |
|--------|-------------|---------|
| `level` | `debug`, `info`, `warn`, `error` | `info` |
| `format` | `json` or `text` | `json` |
| `output` | `stdout`, `stderr`, or a file path | `stdout` |
| `file_only` | Keep every log entry off the console when `output` is a file path | `false` |

- A **file path** in `output` logs every entry to the file, in `format`. A run with `--progress`
  also tees the file's warnings and errors, as `level` keeps them, to **stderr**, one text line
  each, and the live events whatever the level: a replication hold, the replica recovering, a stop
  ending a hold, the gate passing again or re-judging after a runtime change, a sentinel or
  control-socket pause and its end, accepted runtime-control changes, and recovery replaying. `file_only: true` turns that tee off. Without `--progress` nothing is
  teed, so a cron run prints only a failure
  ([Output and exit codes](README_OPERATIONS.md#output-and-exit-codes)).
- `stdout` or `stderr` makes the log that stream, in `format`. Text has no colour codes; JSON is
  one object per line, the container setup.
- An empty `level`, `format` or `output` (`format: ""`) is the same as leaving the key out: in the
  global block it gives the default above, in a job's block the global block's value
  ([Per-job overrides](#per-job-overrides-and-precedence)).
- `file_only: true` is refused unless `output` is a file path.
- **A log file GoArchive creates is readable by its owner only** (`0600`), since the log names
  tables, keys and servers. An existing file is appended to and keeps its owner and mode: when a
  log collector or another user must read the log, create the file first with the mode they
  need. On Windows the file takes its folder's permissions.
- Every entry is tagged `job=<name>`. Logs never contain credentials or DSNs.
- **In a log file, the first entry a run appends is `Run starting`**, with `job_type` and
  `version`, the binary's version as `goarchive version` prints it. It is written whatever the
  `level` and with `--progress`, before the banners, and never teed. `validate` and `dry-run` begin
  what they append to a log file the same way, with `Validate starting` or `Dry-run starting`, one
  for each job whose log they open. A console log keeps `Run starting` on its `level`; with
  `--progress`, a JSON console writes it whatever the level and a text console has the start line
  instead. On a console log `validate` and `dry-run` write no start entry; their banners are still
  written there.
- A run's last entry says how it ended, with its counts and the same `version`: `Run completed`,
  `Run stopped …`, or `Run failed` with the error
  ([the report](README_OPERATIONS.md#what-a-run-does)). Under `level: error` the closing entry is
  written only for a failure, `Run failed`, except on a JSON console with `--progress`, where it is
  written whatever the level; in a log file the first entry a run appends is still `Run starting`.
- Preflight's advisories are warnings, so `level: error` hides them.

**No log rotation.** Files are opened in append mode and held for the whole run, so rotate with
logrotate's `copytruncate`, or between runs.

---

## `control:`

| Option | Description | Default |
|--------|-------------|---------|
| `enabled` | `true`: the run listens on its control socket. `false`: nothing listens | `false` |
| `socket_dir` | The directory of the socket. An absolute path | `<home>/.goarchive/run` |

What the socket is for, its protocol and its security:
[Runtime control](README_RUNTIME_CONTROL.md#runtime-control). The command that talks to it is
[`goarchive control`](README_RUNTIME_CONTROL.md#the-client-goarchive-control), which finds the run by its socket
path and reads no configuration file.

- **Only the file enables it.** There is no flag and no environment variable, and it is off by default.
  It can be set per job ([below](#per-job-overrides-and-precedence)); `archive`, `purge` and `copy-only` bind
  the socket, and `validate`, `dry-run`, `plan` and `list-jobs` never do.
- **`socket_dir` is an absolute path.** A relative path is refused when the file loads, since it would
  depend on the directory the run was started from, and cron and a shell differ there. So is a path that
  begins with `~`, with its own message: the file expands no `~`.
- **The default is `<home>/.goarchive/run`**, where `<home>` is the home directory the system's user
  database records for the user the run runs as. It is not `$HOME`: cron, a service manager and a shell can
  each carry another one, and the place must not depend on how the run was started. A user with no entry in
  the user database, or no absolute home in it, has no default, and an enabled run is refused before it
  connects, naming the user and the remedy: set `socket_dir`. The published image's user has none, so an
  enabled run in the image needs `socket_dir`. A job with control off causes no lookup and creates nothing;
  a job with `socket_dir` set causes no lookup, and its run checks the directory, or creates its last
  element with mode `0700`.
- **The socket is `<socket_dir>/<job>.sock`.** With control enabled the job's name is a file name, so it must
  match `[A-Za-z0-9_-][A-Za-z0-9_.-]*`, or the file is refused at load. The path is limited by the
  platform to 103 bytes on macOS and 107 on Linux and Windows; what that leaves for the name is
  `limit − len(socket_dir) − 1 − 5` bytes. A path over the limit is refused at load when `socket_dir` is set,
  and at the start of the run for the default directory.

### Windows

Runtime control works on Windows on a best-effort basis, as the log file's mode does: the socket is an
AF_UNIX socket (Windows 10 version 1803 and later), `socket_dir` must be an absolute Windows path, and the
default directory is `<profile>\.goarchive\run`, where `<profile>` is the profile directory Windows records
for the account, not `%USERPROFILE%` or `%LOCALAPPDATA%`; an account with no profile directory has no
default. Not enforced there: the directory's owner and mode, the socket's mode, and the same-user rule
([Security](README_RUNTIME_CONTROL.md#security)). A client other than `goarchive control` follows the
protocol's Windows rule ([The protocol contract](README_RUNTIME_CONTROL.md#the-protocol-contract)).

On Windows a job with control enabled may not carry a reserved device name. Windows reserves `CON`, `PRN`,
`AUX`, `NUL`, `COM1` to `COM9` and `LPT1` to `LPT9` in every directory, in any letter case and, by Microsoft's
naming rules, also when an extension follows, so `<job>.sock` would name a device, not a file. A job whose
name, taken up to its first `.` and compared without regard to case, is one of them is refused when the file
loads, with the job and the reserved name in the message: rename the job. `con`, `Nul` and `com1.daily` are
refused; `console`, `com10` and `daily.con` are not. The rule applies on Windows only, and to jobs with control
enabled.

---

## Per-job overrides and precedence

`processing`, `verification`, `logging` and `control` may be set per job:

- **`processing`** — each field the job sets wins, even `0`; each it omits keeps the global value.
  The merged result is validated per job.
- **`verification`** — the job's value wins over the global one.
- **`logging`** — each of `level`, `format`, `output` and `file_only` the job sets wins; each it
  omits keeps the global value.
- **`control`** — each of `enabled` and `socket_dir` the job sets wins; each it omits keeps the global
  value, so a job can switch control off under a global `true` and on under a global `false`.

```yaml
processing:
  sleep_seconds: 5
jobs:
  fast_job:
    processing:
      sleep_seconds: 0     # explicit 0 disables the global 5 s sleep
```

| Setting | CLI flag | Per-job | Global |
|---------|----------|---------|--------|
| `logging.level` | `--log-level` | ✅ | ✅ |
| `logging.format` | `--log-format` | ✅ | ✅ |
| `logging.output`, `logging.file_only` | — | ✅ | ✅ |
| `verification` | `--verification` | ✅ | ✅ |
| `processing.*` | — | ✅ | ✅ |
| `control.*` | — | ✅ | ✅ |
| `safety.*`, `replication.*` | — | — | ✅ |

A CLI flag wins over the job, which wins over the global block.

---

## Identifier rules

These must match `[A-Za-z0-9_]+`, letters, digits and underscores only:

- `root_table` and every `relations[].table`;
- every column in `primary_key`, `foreign_key` and `references`;
- `destination.job_schema`.

A name with `$`, a dot, a space or a hyphen is refused when the file loads. A relation therefore
cannot name a table in another schema
([consequence](README_LIMITATIONS.md#uncovered-incoming-foreign-keys)).
