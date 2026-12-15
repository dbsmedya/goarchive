# Group Replication source for the environment matrix

`compose_group_replication.yaml` and `gr-bootstrap.sh` are copied unchanged from dbsgomysql
**v1.4.0** (`tests/docker/`; the two files are identical in v1.5.0, v1.6.0 and v1.7.0, the current pin), the library's own Group Replication test topology: a
three-member single-primary InnoDB Cluster (gr1 the primary) and three standalone servers.
Copy them again, unchanged, when the dbsgomysql pin moves and the library's files change.

For the `group_replication_source` row in [rows.tsv](../rows.tsv),
[run-matrix.sh](../run-matrix.sh) starts `gr1`, `gr2`, `gr3` and `gr-bootstrap`
with its dependency `gr-ext`. The source is `gr1`. The destination is a plain
server running the same image. The cluster's root password is `root`.

This row runs a subset of tests for the unfinished-work guard and locks.
The runner selects `TestMySQLGuard`, `TestMySQLBlockers` and `TestMySQLConcurrency`
by name. The first pattern also matches `TestMySQLGuardedCommit`.

[The group estate](../../README.md#the-group-estate) runs the full integration
and E2E suites. As documented there, a group member allows creation of a table
without a primary key but rejects writes to it with `ERROR 3098`.
