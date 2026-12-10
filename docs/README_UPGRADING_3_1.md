# Upgrading to 3.1

What changed from 3.0 in the tracking tables, how to move a registry of jobs to 3.1, and the input 3.1
refuses that 3.0 accepted. Coming from 2.x, or from
a 3.0 prerelease: read [Upgrading to 3.0](README_UPGRADING_3_0.md) first.

**Related:** [Upgrading to 3.0](README_UPGRADING_3_0.md) · [Group Replication](README_GROUP_REPLICATION.md) ·
[Tracking tables](README_JOBS_SCHEMA.md) ·
[Operations](README_OPERATIONS.md) · [Limitations](README_LIMITATIONS.md) ·
[← Back to README](../README.md)

---

## Contents

- [The short version](#the-short-version)
- [Moving from 3.0](#moving-from-30)
  - [What the binary can and cannot verify](#what-the-binary-can-and-cannot-verify)
  - [A row left unconverted](#a-row-left-unconverted)
  - [The upgrade is one way](#the-upgrade-is-one-way)
- [Configuration and flag changes](#configuration-and-flag-changes)
- [`PAD_CHAR_TO_FULL_LENGTH`: jobs refused that 3.0 ran](#pad_char_to_full_length-jobs-refused-that-30-ran)
- [`CHAR` and `VARCHAR` relation columns: jobs refused that 3.0 ran](#char-and-varchar-relation-columns-jobs-refused-that-30-ran)
- [Copy INSERTs sized by bytes](#copy-inserts-sized-by-bytes)

---

## The short version

1. Stop every GoArchive process that uses the tracking schema, whatever its version.
2. **No source of yours is a Group Replication member:** relabel the schema (step 6 of
   [Moving from 3.0](#moving-from-30)) and nothing else in the tracking schema. Check your files and
   command lines against [Configuration and flag changes](#configuration-and-flag-changes).
3. **A source of yours is a Group Replication member:** follow every step of
   [Moving from 3.0](#moving-from-30). Most of the work is step 3, knowing each pending job's history.
4. Run 3.1. A schema still labelled `3.0` is refused with a message that names this procedure and
   leaves the tables as they are.

The tracking tables have the same columns as in 3.0. The label changes because a column's meaning
does: `archiver_job.source_server_uuid` now holds the group's name when the job's source was an
`ONLINE` member of a Group Replication group, and the server's uuid otherwise.

---

## Moving from 3.0

**What changed.** A 3.0 run recorded the uuid of the server it read. A 3.1 run on an `ONLINE`
member of a Group Replication group records the **group's name** instead, so a job's pending work
is found again from any member after a failover, with no re-bind
([Group Replication](README_GROUP_REPLICATION.md)). A run on any other server records that
server's uuid, as before. The check that compares the stored value with the run's has no exception:
equal means the same source, and anything else is a different source.

So a row written by 3.0 on a member holds that member's uuid, and 3.1 meets it on a member as a
different source: a job with pending work is refused (`BindingError`), and a job without any has its
row rewritten to the group's name. A 3.1 run never decides that a row on a member's uuid is the
group's, because nothing in the data proves where its work was done. Converting such a row is
therefore a deliberate act of yours, and the steps below treat it as one.

3.1 refuses a schema labelled `3.0`, whatever its contents, and changes nothing in it. A 2.x schema
is refused as before ([Moving from 2.2](README_UPGRADING_3_0.md#moving-from-22)).

The statements below are for the destination's tracking schema, written `<job_schema>` (the
destination's [`job_schema`](README_CONFIGURATION.md#job_schema-destination-only), which is its `database` when unset). Stop every GoArchive process that
uses it first, whatever its version, and take a backup of the schema.

1. **List every binding, with what depends on it.** One statement gives each job; a second, per
   job, counts its pending roots (`copied` for an archive and `deleting` for a purge, which are
   status `1` and `4`; `completed` for a copy-only job, status `2`):

   ```sql
   SELECT id, job_name, job_type, source_server_uuid, source_database
     FROM <job_schema>.archiver_job ORDER BY id;

   SELECT ga_status, COUNT(*) FROM <job_schema>.archiver_job_log_<job id> GROUP BY ga_status;
   ```

2. **Decide which rows need anything.** Only a row that holds pending work, and whose stored value
   is a server's uuid, can need converting. A row without pending work is left alone: its job's
   first run under 3.1 rewrites it. If no source of yours is a Group Replication member, go to
   step 6.

3. **Classify each of those rows.** For each one, answer one question: *was this job's pending
   work done on this group, while that server was a member of it?* The row's uuid being in today's
   view of the group does not answer it: a server that was standalone when the job ran and joined
   the group later, by clone or by distributed recovery, is in the view too, and its job's log
   describes data the group never held. Nor does a uuid's absence from the view answer it: a
   member that has since left the group wrote group data. You know this from the job's history and
   the group's. Each row is one of:
   - **a group job**: its work was done on a member of this group, one that is present now or one
     that has left;
   - **not a group job**: its work was done on a server that was not a member then;
   - **not known**.

4. **Write the mapping down and review it.** One line per row of step 2, and a second pair of eyes
   on it:

   | Job id | Old value | Source database | Class | Group name (a group job) |
   |---|---|---|---|---|
   | | | | | |

   The group's name is `group_replication_group_name`, read on any member.

5. **Convert the group jobs only, one statement per job**, each scoped to its row and to the value
   the mapping recorded:

   ```sql
   UPDATE <job_schema>.archiver_job
      SET source_server_uuid = '<group name>'
    WHERE id = <job id>
      AND source_server_uuid = '<old value>'
      AND source_database = '<source database>';
   -- must report exactly one row changed
   ```

   A statement that changes every row of one member's uuid at once is a shortcut, and is right
   only when the mapping shows that **every** row with that uuid is a group job:

   ```sql
   UPDATE <job_schema>.archiver_job
      SET source_server_uuid = '<group name>'
    WHERE source_server_uuid = '<member uuid>';
   ```

   **A row that is "not a group job" or "not known" is not converted.** It stays as it is, and its
   job is refused by the binding check until you resolve it: by
   [abandoning its logged roots](README_JOBS_SCHEMA.md#abandoning-logged-roots), or by a re-bind
   once the question of step 3 has an answer.

6. **Relabel the schema:**

   ```sql
   UPDATE <job_schema>.goarchive_meta SET schema_version = '3.1' WHERE id = 1;
   ```

   Then run 3.1. A converted group job continues on any member of the group, with no re-bind. A job
   you left unconverted is refused, with nothing replayed, skipped or deleted.

### What the binary can and cannot verify

No fact lets 3.1 prove where an old job's work was done, so it verifies nothing about the
conversion. What it guarantees is that an unconverted row is never accepted silently: with pending
work, its job is refused.

### A row left unconverted

On a member, the [unfinished-work guard](README_OPERATIONS.md#concurrency-and-locking) still sees a
job that is recorded on another member's uuid, because a server configured for a group counts every
server's database of that name in the registry as one. A reader outside the group is as it was in
3.0: a job still recorded on a member's own uuid is not found from a server that does not hold that
uuid in its `gtid_executed`
([Sequential by design](README_LIMITATIONS.md#sequential-by-design)). That is true of a row left
"not known", and of a row for a member that had left the group and was overlooked. The conversion is
complete when step 3 has classified every row of step 2, a departed member's included.

### The upgrade is one way

Going back from 3.1 to 3.0 is not supported, and there is no procedure for it. A 3.0 binary
pointed at a schema labelled `3.1` refuses it as a label it did not write: tables written by a later
release belong to that release, so run that release, and do not drop them.

---

## Configuration and flag changes

Three inputs are refused by 3.1 earlier or more strictly than by 3.0: two that 3.0 accepted without
honouring them, and a pool that 3.0 refused only when a run started. Each can stop a file or a
command line that 3.0 let through, and each refusal names the setting and the way out. Four more
items are not refusals: a value 3.1 accepts as 3.0 did but reads differently, a server global 3.1
no longer inherits, two new keys, and a user name that now reaches the server as written.

- **A non-empty `source.job_schema`** is refused when the file loads (exit 2). 3.0 accepted it and ignored it:
  the tracking tables live on the destination server. Remove it, and set
  [`destination.job_schema`](README_CONFIGURATION.md#job_schema-destination-only) if that is what it
  was meant to be.
- **An unknown `--log-level` or `--log-format` value** is a usage error (exit 2) on every command.
  3.0 fell back to `info` or `text`. A flag given with an empty value (`--log-level=`) is refused
  too: leave the flag out instead. In the file an empty `logging.level`, `logging.format` or
  `logging.output` is still accepted, and is the same as leaving the key out.
- **An empty global `logging.format`** (`format: ""`) now gives the default, `json`, where 3.0 gave
  `text`. Write `format: text` to keep text.
- **A pool too small for a run**, `source.max_connections: 1` or `destination.max_connections: 1`
  or `2`, is refused when the file loads (exit 2), so `validate` and `dry-run` refuse it too. 3.0
  refused it only when a run started (exit 1). `0` still means the default
  ([`max_connections`](README_CONFIGURATION.md#source--destination)).
- **A server's global `max_execution_time`** no longer reaches GoArchive's source and destination
  sessions. 3.0 inherited it, so a global SELECT budget could end a long discovery, copy or
  verification read with MySQL error 3024. 3.1 sets every source and destination session to its
  endpoint's [`max_execution_time`](README_CONFIGURATION.md#source--destination), which is `0`, no
  limit, in a file that does not set it. To keep a budget, set `source.max_execution_time` or
  `destination.max_execution_time`, in milliseconds.
- **`login_path` and `password_file`** are new, optional keys of `source`, `destination` and each
  `replication.servers` entry. They give the user and the password from MySQL's login file, or the
  password from a file, so the job file need not hold a password
  ([Where the user and password come from](README_CONFIGURATION.md#where-the-user-and-password-come-from)).
  No file that 3.0 accepted is refused because of them.
- **A `user` containing `:`** now reaches the server as written. 3.0 and the earlier 3.1 alphas sent
  the part before the first `:` as the user, and the rest in front of the password, so such an
  account could not log in.

---

## `PAD_CHAR_TO_FULL_LENGTH`: jobs refused that 3.0 ran

With `PAD_CHAR_TO_FULL_LENGTH` in a session's `sql_mode`, MySQL returns a `CHAR` value padded with spaces to the
column's width, and GoArchive binds the bytes it reads back as keys. 3.1 refuses two kinds of job that 3.0 and the
earlier 3.1 alphas ran, for every job type and under
`--skip-dangerously-validate-preflight-allow-experimental` too:

- **A pair whose data connections differ**, the mode on one server and not the other
  ([`PAD_CHAR_TO_FULL_LENGTH_CHECK`](README_VALIDATION.md#pad_char_to_full_length_check)), whatever the job's columns,
  so a job that 3.0 ran to the end on such a pair, a purge with integer keys for one, is refused now too. (Under
  `sha256` verification, the default, an archive or copy-only that copied a `CHAR` value on such a pair failed in 3.0
  at its verification.) A connection a run opens later is refused too when its setting differs from the earlier
  connections to its server.
- **A job that addresses rows by a `CHAR` column with the mode on both servers**
  ([`PAD_CHAR_KEY_CHECK`](README_VALIDATION.md#pad_char_key_check)): a `CHAR` column of a primary key or of a relation,
  on the source, and for archive and copy-only the destination's columns of those names and its own primary key.

**What 3.0 and the earlier 3.1 alphas could lose without an error**, on a pair with the mode on both servers: with a `CHAR(8)` parent key, a
`CHAR(12)` child `foreign_key` and a NO PAD collation (`utf8mb4_0900_ai_ci`), an archive found no children, and the
parent's delete let an `ON DELETE CASCADE` remove them uncopied; with a `VARCHAR` parent key and a `CHAR` child
`foreign_key`, the children were left on the source; and a root whose `CHAR` key sorts below the padded key before
it (measured: `'a'` followed by a tab, after `'a'`) was skipped, in an archive and a purge alike. Each run
reported success. If such a job ran, compare its archive with an independent copy of the source from before the run:
the log records roots, not how many children each had.

Turning the mode off for both data connections lets such a job run, but changes which rows a `where` over `CHAR`
columns selects, and a job with unfinished work resumes under the new setting: first read
[Changing PAD_CHAR_TO_FULL_LENGTH with unfinished work](README_OPERATIONS.md#changing-pad_char_to_full_length-with-unfinished-work),
which says how to reconcile the logged roots and what to review before a destructive job resumes.

---

## `CHAR` and `VARCHAR` relation columns: jobs refused that 3.0 ran

3.1 refuses a relation whose `foreign_key` column is a `CHAR` and the parent key column it references a `VARCHAR`,
or the reverse, at any level of the tree and any position of a composite relation
([`RELATION_KEY_CHECK`](README_VALIDATION.md#relation_key_check)). It refuses it for every job type, in every
collation and whatever the SQL mode, and under `--skip-dangerously-validate-preflight-allow-experimental` too. 3.0
and the earlier 3.1 alphas ran such a job.

**What they could do with it**, with the SQL modes at their defaults and a NO PAD collation (the `utf8mb4` collations
with `0900` in their name, the default `utf8mb4_0900_ai_ci` among them): InnoDB holds the foreign key on the `CHAR`
value's padded bytes, while the server returns that value without its padding and the collation counts trailing
spaces, so discovery missed every child linked by a value shorter than the `CHAR` column's width. An archive or a
purge then deleted those children uncopied through `ON DELETE CASCADE`, or detached them on the source through
`ON DELETE SET NULL`; a copy-only left them out of the copy. With a `VARCHAR`
parent key and a `CHAR` child `foreign_key` under `ON DELETE RESTRICT`, where the parent table held both `'x'` and
`'x'` padded with spaces, a child of the other parent was moved or deleted. Each of these runs exited 0. Measured on 3.0.0: with a `CHAR(8)` parent key, a
`VARCHAR(8)` child `foreign_key` and a cascade, an archive of three parents copied one child of three and the cascade
deleted the other two, as the 3.1 alphas did.

**Checking an archive already made.** `count` and `sha256` verification compare only the rows discovery found, so a
finished run proves nothing here. Compare the archive's parent-to-child associations with a copy of the source from
before the run.

This rule is not [`PAD_CHAR_KEY_CHECK`](README_VALIDATION.md#pad_char_key_check), which refuses `CHAR` keys only
while both data sessions have `PAD_CHAR_TO_FULL_LENGTH` on: a `CHAR` with a `VARCHAR` is refused with the mode off
too. **Fix:** give both columns one type, `CHAR` or `VARCHAR`, on the source and the destination.

---

## Copy INSERTs sized by bytes

3.1 sizes each copy INSERT by the bytes the driver sends, against the destination's `max_allowed_packet`, and
splits a group of rows that does not fit, within the batch's one destination transaction
([INSERT diagnostics and subdivision](README_OPERATIONS.md#insert-diagnostics-and-subdivision)). With the same rows
and writer settings, 3.1 keeps each copy INSERT that previously fit. It splits common oversized groups, such as many
short values that the driver sends inline. A mixed-width group at a small packet can still be refused if the copy
cannot find a split.

The refusal's remedy changed. When no INSERT of a batch can be sent, the error names the table and asks you to raise
`max_allowed_packet` on the destination, then reconnect and rerun. 3.0 and the earlier 3.1 alphas also offered a lower
`batch_size`, which may not help: the driver sends a value apart from the INSERT only when it is long for the number
of values sharing the packet, so one row can need more bytes than two. A single value larger than the packet is
refused as before, by its column and size.
