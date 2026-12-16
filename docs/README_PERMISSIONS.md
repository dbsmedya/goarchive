# Permissions Reference

The MySQL privileges GoArchive needs, why, and grant recipes.

**Related:** [Configuration](README_CONFIGURATION.md) ·
[Validation & Preflight](README_VALIDATION.md) ·
[Operations](README_OPERATIONS.md) · [Limitations](README_LIMITATIONS.md) ·
[← Back to README](../README.md)

---

## Contents

- [Grant recipes](#grant-recipes)
- [Privilege matrix](#privilege-matrix)
- [The provable-grant rule](#the-provable-grant-rule)
- [Troubleshooting](#troubleshooting)

---

## Grant recipes

These grants pass every permission check, with or without `@@global.partial_revokes`, because
each privilege is granted directly: the schema privileges on their schema, and `PROCESS` and
`REPLICATION CLIENT` on `*.*`, the only scope they have
([the provable-grant rule](#the-provable-grant-rule)).

### Source

```sql
GRANT SELECT, DELETE, TRIGGER ON `<source_schema>`.* TO '<user>'@'<host>';  -- DELETE, TRIGGER: archive and purge jobs
GRANT PROCESS ON *.* TO '<user>'@'<host>';                                  -- archive and purge jobs (see the version note below)
```

`PROCESS` is server-wide by definition; MySQL has no narrower scope for it.

A source that is a **Group Replication member** also needs, for every job type:

```sql
GRANT SELECT ON performance_schema.replication_group_members TO '<user>'@'<host>';  -- a source that is a Group Replication member
```

Without it the job is refused before anything is locked
([`SOURCE_GROUP_VIEW_PERMISSION_CHECK`](README_VALIDATION.md#source_group_view_permission_check)).
A source without Group Replication needs nothing more.

### Destination — tracking tables in the destination database (default)

When `job_schema` is unset it is `destination.database`, so one grant covers the data and the
tracking tables:

```sql
GRANT SELECT, INSERT, CREATE, UPDATE, TRIGGER ON `<destination_schema>`.* TO '<user>'@'<host>';
```

### Destination — tracking tables in a separate schema

With `destination.job_schema` set, grant the two separately. A DBA creates that schema first;
GoArchive never does ([`job_schema`](README_CONFIGURATION.md#job_schema-destination-only)).

```sql
GRANT SELECT, INSERT, TRIGGER ON `<destination_schema>`.* TO '<user>'@'<host>';
GRANT CREATE, SELECT, INSERT, UPDATE ON `<job_schema>`.* TO '<user>'@'<host>';
```

### Monitored replicas (optional)

```sql
-- On EACH asynchronous server in replication.servers, for that entry's user.
GRANT REPLICATION CLIENT ON *.* TO 'monitor'@'%';
```

Only with `replication.enabled: true`. A server whose account lacks it holds the job rather than
being skipped ([Replication gating](README_OPERATIONS.md#replication-gating)).

A server listed with `type: group` needs two other grants **in place of** `REPLICATION CLIENT`, which it does not
use, for the two reads its probe makes ([Group Replication members](README_GROUP_REPLICATION.md#group-replication-members)):

```sql
-- On EACH server listed with type: group, for that entry's user.
GRANT SELECT ON performance_schema.replication_group_members TO 'monitor'@'%';
GRANT SELECT ON performance_schema.replication_group_member_stats TO 'monitor'@'%';
```

An account that lacks either holds the job as `unreadable`, and the line names the table and the grant. Checking that a
listed server is a group member needs no privilege
([`REPLICATION_TYPE_CHECK`](README_VALIDATION.md#replication_type_check)).

### Tracking-table maintenance (a DBA account)

Pruning, abandoning, retiring and dropping in the tracking schema
([Job Tracking Schema](README_JOBS_SCHEMA.md#maintenance-what-is-safe-to-delete)) need `DELETE`
and `DROP`. GoArchive never does any of it: grant them to a DBA account, not to GoArchive's.

---

## Privilege matrix

By job type; `validate` and `dry-run` need what the job's type needs, since they run its
preflight.

| Server | Privileges | archive | purge | copy-only | Used for |
|--------|-----------|:---:|:---:|:---:|----------|
| **Source** | `SELECT` | ✅ | ✅ | ✅ | Reading rows |
| **Source** | `DELETE` | ✅ | ✅ | — | Deleting archived rows |
| **Source** | `TRIGGER` | ✅ | ✅ | — | Listing DELETE triggers (`DELETE_TRIGGER_VISIBILITY_CHECK`) |
| **Source** (a Group Replication member only) | `SELECT` on `performance_schema.replication_group_members` | ✅ | ✅ | ✅ | Reading the group's view ([`SOURCE_GROUP_VIEW_PERMISSION_CHECK`](README_VALIDATION.md#source_group_view_permission_check)) |
| **Source** | `PROCESS` (global) | ✅ | ✅ | — | Proving foreign-key metadata complete (`FK_COVERAGE_VISIBILITY_CHECK`); not needed on MySQL 8.0.40 (below) |
| **Destination** (data) | `INSERT` | ✅ | — | ✅ | Copying rows |
| **Destination** (data) | `SELECT` | ✅ | — | ✅ | Reading copies back under `verification: sha256` or `count`, and archive recovery's check of what the destination holds |
| **Destination** (data) | `TRIGGER` | ✅ | — | ✅ | Listing INSERT triggers (`DEST_INSERT_TRIGGER_VISIBILITY_CHECK`) |
| **Tracking schema** (`job_schema`) | `CREATE`, `SELECT`, `INSERT`, `UPDATE` | ✅ | ✅ | ✅ | The registry, the per-job logs, the label |
| **Source** and **destination** (optional, global) | `SESSION_VARIABLES_ADMIN` | ✅ | ✅ | ✅ | Only on a server whose global `max_error_count` is 0 ([`MAX_ERROR_COUNT_CHECK`](README_VALIDATION.md#max_error_count_check)) |
| **Each monitored replica** (optional) | `REPLICATION CLIENT` | ✅ | ✅ | — | Replication gating |
| **Each monitored group member** (a `type: group` server; optional) | `SELECT` on `performance_schema.replication_group_members` and on `performance_schema.replication_group_member_stats` | ✅ | ✅ | — | Replication gating on a group's applier and certification queues, in place of `REPLICATION CLIENT` |

- **Destination `SELECT`.** Preflight proves `INSERT` only, and `validate` and `dry-run` never read
  copies. A run that verifies (`sha256` or `count`) reads them back, and archive recovery reads
  them before it deletes a logged root's tree, so an account without `SELECT` fails there, before
  any delete; under `verification: none` only archive recovery reads them. The recipes grant it.
- **`PROCESS` and the MySQL version.** The proof reads InnoDB's foreign-key registry. MySQL
  8.0.46 and later refuse that read without `PROCESS`; MySQL 8.0.40 serves it unfiltered without
  `PROCESS`, so the check passes there without the grant and still sees every foreign key
  ([compatibility notes](README_COMPAT.md)).
- **`TRIGGER` lists the triggers.** MySQL shows a table's triggers only to an account holding
  `TRIGGER` on it, so without it an empty list proves nothing and preflight refuses the job
  ([trigger checks](README_VALIDATION.md#trigger-checks)). MySQL has no read-only form: `TRIGGER`
  also permits `CREATE TRIGGER` and `DROP TRIGGER` on those tables, which GoArchive never runs.
  Granting it on each job table instead of the schema narrows it to those tables.
- **Locks need no privilege.** `GET_LOCK()`, `IS_USED_LOCK()`, `RELEASE_LOCK()` and
  `RELEASE_ALL_LOCKS()` need no grant, on the source or the destination, and work on a
  `super_read_only` server; neither does the session `max_execution_time = 0` the schema
  lock's session sets for its wait. Reading `performance_schema.metadata_locks` (the upgrade
  check in [README_UPGRADING_3_0.md](README_UPGRADING_3_0.md#moving-from-30-alpha0)) needs `SELECT` on
  `performance_schema`: run it as a DBA account, not as GoArchive's.
- **The SELECT budget needs no privilege.** Each connection's `max_execution_time`, the endpoint's
  [`max_execution_time`](README_CONFIGURATION.md#source--destination) or `0` on a gate monitor, is set in
  the one `SET` every connection runs, and a session may set its own value without a grant.
- **The session character set needs no privilege.** The `SET NAMES` every connection runs, and
  the read of its result ([`SESSION_CHARSET_CHECK`](README_VALIDATION.md#session_charset_check)),
  are session statements any account may run.
- **The failover fence needs no privilege beyond the documented ones.** On a server whose Group Replication
  plugin is `ACTIVE`, a new connection reads the plugin's state and its own `group_replication_consistency`
  (from `performance_schema`, which any account that can connect may read) and, for a session at `EVENTUAL`, runs
  `SET SESSION group_replication_consistency = 'BEFORE_ON_PRIMARY_FAILOVER'`. The `SET` was accepted for the
  documented grants on MySQL 8.0.46, 8.4.13 and 9.7.4; a server or account that refuses it fails the connection with
  [`GROUP_CONSISTENCY_CHECK`](README_VALIDATION.md#group_consistency_check), which names the two ways out.
- **The server facts need no privilege, but one.** The unfinished-work guard reads the source's
  `gtid_mode` and `gtid_executed` through dbsgomysql, and preflight reads each side's `read_only`
  and `super_read_only` settings, plugin state, group name, transaction size limit and
  single-primary mode; none of these needs a grant beyond connecting
  ([Concurrency and locking](README_OPERATIONS.md#concurrency-and-locking)). The one that does is
  the source's view of its group, `performance_schema.replication_group_members`, read only from
  a server whose plugin is `ACTIVE` with a group name
  ([Group Replication](README_GROUP_REPLICATION.md#what-is-read)).
- **`SESSION_VARIABLES_ADMIN`** also lets the account change other restricted session variables,
  so raising the global `max_error_count` is usually the better remedy. The recipes above do not
  include it.

### Why `CREATE` on the tracking schema

`CREATE` is needed at run time, not once: each job's `archiver_job_log_<id>` is created the first
time the job runs. A grant without it fails at startup with `JOB_SCHEMA_PERMISSION_CHECK`.

---

## The provable-grant rule

A permission check passes only when the privilege is **established for the specific object**.
A privilege held only through a role, or a global grant while `@@global.partial_revokes` is
enabled, cannot be proven — MySQL does not show the account a role's grant rows — and fails
closed as `unconfirmed`. So does a privilege granted nowhere, to an account that cannot read the
`mysql` schema: only such a read can tell `absent` from `unconfirmed`. Grant `SELECT`, `DELETE`, `INSERT` and `TRIGGER`
**directly** to the account GoArchive connects as, at schema or table scope, and the tracking-schema privileges
directly at **schema** scope. How each check
reports what it saw: [Permission checks](README_VALIDATION.md#permission-checks).

**`PROCESS` is the exception: a role-held `PROCESS` is accepted.** The visibility proof is a
successful read of the registry, and a role-held `PROCESS` produces the same read. `TRIGGER` is not
an exception: without it MySQL returns an empty trigger list, not an error, so the only proof is
the grant itself, and a role's grant rows cannot be read.

---

## Troubleshooting

**A check lists tables you believe are granted.** Check that the grant targets the account
`CURRENT_USER()` resolves to (not the one you connected as, with proxying or host patterns); that
it is granted **directly**, not through a role; and that it is on the right schema and server:
source `DELETE` and destination `INSERT` are separate grants on separate servers.

**`FK_COVERAGE_VISIBILITY_CHECK` on a schema with no cross-schema foreign keys.** Expected: the
check proves that discovery was complete, whatever the schema holds
([the check](README_VALIDATION.md#fk_coverage_visibility_check)).

**Least-privilege deployments.** Running `validate` or `dry-run` from a more privileged account is
diagnostic only: `archive`, `purge` and `copy-only` run preflight again with their own accounts,
which must hold every privilege their job type needs.
`--skip-dangerously-validate-preflight-allow-experimental` skips the policy permission checks (not
`SOURCE_GROUP_VIEW_PERMISSION_CHECK` on a Group Replication source), not the
privileges: a missing `SELECT`, `DELETE` or `INSERT` then fails mid-run, while a missing `TRIGGER`
fails nothing and the run proceeds with triggers it cannot see
([Bypassing preflight](README_VALIDATION.md#bypassing-preflight)).
