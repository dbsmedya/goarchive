# GoArchive Documentation

Detailed specifications for GoArchive. Start at the
[project README](../README.md) for the overview, basic usage, and architecture.

| Document | Covers |
|----------|--------|
| [Configuration](README_CONFIGURATION.md) | Every config block, option, default, and precedence rule; the `where` rules; identifier rules |
| [Validation & Preflight](README_VALIDATION.md) | Every preflight and connection-time check, the checks by job type, schema compatibility rules, SHA256 verification |
| [Permissions](README_PERMISSIONS.md) | Grant recipes, the privilege matrix, the provable-grant rule, troubleshooting |
| [Limitations](README_LIMITATIONS.md) | Hard constraints and the run contract, model limitations, operational cautions, trust model |
| [Operations](README_OPERATIONS.md) | Supported versions, commands and flags, operator workflow, tuning and memory, pausing, replication gating, crash recovery and resume, concurrency and locking |
| [Runtime control](README_RUNTIME_CONTROL.md) | The run's control socket: enabling it and its path, the `goarchive control` client, the protocol contract, runtime settings, `status-json`, the tolerance's step rule, security |
| [Group Replication](README_GROUP_REPLICATION.md) | Running a job on a Group Replication group: what is supported, where to point GoArchive, how to choose each value, what is read and printed, and two worked examples (ProxySQL, MySQL Router) |
| [Job Tracking Schema](README_JOBS_SCHEMA.md) | DBA guide: the tracking tables, the startup checks, inspection queries, what is safe to delete, failover re-binding |
| [Duplicate cleanup](README_DUPLICATE_CLEANUP.md) | Removing duplicate rows with one job: keep the minimum primary key per key |
| [Testing](README_TESTING.md) | What each test layer proves |
| [Upgrading to 3.0](README_UPGRADING_3_0.md) | Moving from 2.x and from each 3.0 prerelease (alpha.0 to RC.1): the tracking tables, configuration and command-line changes, changed limits |
| [Upgrading to 3.1](README_UPGRADING_3_1.md) | Moving from 3.0 to 3.1: what to check before the one-way relabel, the tracking-schema label and group-binding conversion, Group Replication grants and refusals, configuration and flag changes, `PAD_CHAR_TO_FULL_LENGTH` and `CHAR`/`VARCHAR` refusals, byte-sized INSERTs, and what a log parser or monitor sees |
| [Character sets](README_CHARSETS.md) | The session pin, the supported and refused character sets, converting a refused column |
| [MySQL compatibility notes](README_COMPAT.md) | MySQL server behaviours that change how GoArchive binds keys or copies values, the path it takes for each, and what is still open |
| [Why GoArchive uses dbsgomysql](README_dbsgomysql.md) | What the validation library provides, the fact/policy split, and the consumer boundary |

## Elsewhere in the repository

| Location | Covers |
|----------|--------|
| [`../README.md`](../README.md) | Overview, philosophy, basic usage, architecture |
| [`../INSTALL.md`](../INSTALL.md) | Installing (release binary, published image, from source) and building |
| [`../tests/README.md`](../tests/README.md) | **Source of truth** for running every test layer |
| [`../configs/archiver.yaml.example`](../configs/archiver.yaml.example) | Annotated example configuration |

## Where to start

- **Setting up a first job** → [Configuration](README_CONFIGURATION.md), then
  [Permissions](README_PERMISSIONS.md)
- **A preflight check is failing** → [Validation & Preflight](README_VALIDATION.md)
- **A column's character set is refused** → [Character sets](README_CHARSETS.md)
- **Deciding whether GoArchive fits your schema** → [Limitations](README_LIMITATIONS.md)
- **A run is too slow, or needs pausing or resuming** → [Operations](README_OPERATIONS.md)
- **Pausing, stopping or retuning a run over its control socket** → [Runtime control](README_RUNTIME_CONTROL.md)
- **Running a job on a Group Replication group** → [Group Replication](README_GROUP_REPLICATION.md)
- **Maintaining the tracking tables, or clearing a crashed job** → [Job Tracking Schema](README_JOBS_SCHEMA.md)
- **Upgrading from 2.x or a 3.0 prerelease** → [Upgrading to 3.0](README_UPGRADING_3_0.md)
- **Upgrading from 3.0** → [Upgrading to 3.1](README_UPGRADING_3_1.md)
