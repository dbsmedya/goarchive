# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

**This file is a map, not a copy.** Behavior is documented in `docs/`, testing in
`tests/README.md`. Anything duplicated here rots — record it in its owning file and point at
it from here.

## Project Overview

GoArchive is a Go CLI tool for safely archiving MySQL relational data across servers. It walks
each job's table tree from its declared relations, recovers an interrupted run by replaying the
job's typed log, and works in key-ordered batches.

Recommended for archival of cold data. 3.0 has one edition: there is no Community/Enterprise
split, and the version carries no edition suffix.

The current version is the `Makefile`'s `RELEASE_VERSION` (see *Versioning* below); `README.md` also states which release is stable.

**dbsgomysql** (`github.com/dbsmedya/dbsgomysql`, see `docs/README_dbsgomysql.md`):

- The library owns fact acquisition (schema capture, diffing, permission and FK-visibility
  proofs) and verifies it on MySQL 8.0, 8.4 and 9.7; goarchive owns the *policy* applied to the
  facts. GoArchive **must not query `information_schema` directly**: `make consumer-policy`
  fails the build if it does.
- The dependency is always a released tag: no `replace`, no pseudo-versions, no committed
  `go.work`.
- **Library gaps are fixed in the library** (a dbsgomysql release and a pin bump), never by
  compensating logic here. Where the library is stricter than goarchive's pre-2.0 behaviour,
  adopt it and document the change.
- A library bump is judged by goarchive's baselines alone: an unchanged integration inventory
  passes. Only a change that moves goarchive's operator-visible acceptance needs a goarchive test.

### Versioning (read before bumping the version)

From 3.0 the version is SemVer with no edition suffix (`MAJOR.MINOR.PATCH`); a prerelease adds `-alpha.N`,
`-beta.N` or `-RC.N` (2.x versions carry `-community`). A bump updates four sites, listed with the release
procedure in `.ayder/RELEASING.md`. `TestVersionSitesMatchReleaseVersion`
(`tests/harness/version_drift_test.go`) fails `make check` when a site differs from the `Makefile`'s
`RELEASE_VERSION`, **or when the release version appears in any other tracked file**: cite a release
elsewhere by its bare number; an exception needs an allow-list entry in that test, approved by the
operator. `cmd/goarchive/cmd/version_test.go`'s `1.2.3` is a fixture, not the project version.

**Releases are automatic and irreversible:** `release.yml` publishes on any pushed `v*` tag, and
no tests run on a tag. **Agents never create tags or releases; the operator does.**

### Release lines

- **2.x is fixes only** (branch `release/2.2`, checkout `../goarchive-v2`, which this checkout never
  modifies): no features, refactors, tracking-schema changes or config breaks. Features go to 3.1.
  Placement is decided in the roadmaps,
  `../goarchive/.ayder/roadmaps/roadmap_v2.x-community.md` and `roadmap_v3.md` (numbered design
  decisions in its §2; cite them rather than restating them).
- **Port the test, not the patch.** A fix lands as a `test` commit, then a `fix` commit, never
  squashed. Moving a fix between lines cherry-picks the test and re-implements the fix. Never
  merge between lines.

### The 3.1 line (this checkout)

- This checkout is branch `dev/goarchive-3.1`, the 3.1 line.
- The approved design is `.ayder/superpowers_20261007/specs/2026-10-07-3.0-core-design.md`.
- The test containers db1/db2/db3 are dedicated to this checkout (R55). Run nothing else on
  them while `make test-reset`, `e2e` or the gate runs, and ask the operator before a reset
  drops a schema that is not the suite's own.
- **Development flow.** How a run is built, who does what, which checks run at which stage, the
  branch and commit rules and what the last run taught are in `.ayder/PLAYBOOK.md`: read it before
  starting work. It is rewritten after each run's retrospective. A run's own rulings are its
  decision record under `.ayder/superpowers_<date>/decisions/`. Two rules hold whatever else
  changes:
  1. A pull request is opened only on the operator's word, and only for a finished prerelease's
     branch (`dev/goarchive-3.1.<prerelease>` into `dev/goarchive-3.1`) or for the line's PR into
     `main`. No other change gets one, a change to documents included.
  2. Agents never create tags or releases.

## Build & guards

```bash
go build -o goarchive ./cmd/goarchive     # build
go test ./... -count=1                    # unit tests (no DB)
gofmt -w .                                # format
make lint                                 # golangci-lint v2.11.4, pinned in the Makefile
make deadcode                             # unreachable-code guard (issue #9) — must stay clean
make consumer-policy                      # fails if goarchive queries information_schema directly
make check                                # fmt-check vet lint consumer-policy deadcode test-unit build — what CI runs
```

## Architecture

```
CLI (Cobra) → Config (internal/jobspec) → Preflight → Engine → Data Layer
```

**Stack:** Go 1.26+ (builds pinned to go1.26.8 by go.mod's toolchain line), Cobra (CLI), yaml.v3
(config, `internal/jobspec`), Zap (logging), MySQL 8.0.40+ InnoDB only, `dbsgomysql` for validation facts.

### Package Layout

| Directory | Purpose |
|-----------|---------|
| `cmd/` | CLI command implementations (Cobra), including `goarchive control`, the client of a run's control socket (`control.go`) |
| `internal/config/` | The shared configuration blocks (source, destination, replication, processing, safety, logging, control) and their validation; `internal/jobspec` loads the file |
| `internal/control/` | The runtime control socket of a run (TEL-1): the listener and its lifecycle, the lock and identity checks, the protocol, the command table, the status, the audit emitter. Imports neither `engine` nor `replication`: `cmd` adapts their types to its read interfaces |
| `internal/controlpath/` | Where a run's control socket lives and whether a thing found there may be used: the path, the job-name and length rules, the judging of a directory and a socket. Imports nothing of goarchive, so the loader, the run and the client share one answer |
| `internal/database/` | Database connection management, the session checks of every new connection (`max_error_count`, the character set, the failover fence G12), signal handling (`Shutdown`: two-phase stop, also requested from code) |
| `internal/engine/` | 3.0 run engine: one run loop for archive, purge and copy-only; startup, recovery, discovery, copy and verification, deletes, INSERT diagnostics |
| `internal/jobspec/` | 3.0 job model: strict config loading, job rules, the table tree and the `references` projection |
| `internal/key/` | 3.0 key model: key definitions from MySQL facts, typed keys, key SQL shapes, statement cap |
| `internal/lock/` | MySQL advisory locking for job concurrency |
| `internal/logger/` | Structured logging (Zap wrapper) |
| `internal/mermaidascii/` | ASCII diagram rendering for plan command |
| `internal/preflight/` | 3.0 preflight: checks by job type over dbsgomysql facts, key definitions, statement caps |
| `internal/replication/` | Replication lag gate over the library's replica status |
| `internal/testestate/` | Test support, not production: what the integration suites of different packages share on one estate (the replica's lock, the base-state checks, the fence harness, whose sessions come from `OpenUnfenced`). Nothing in the binary imports it |
| `internal/tracking/` | 3.0 tracking: the `3.0` schema label, the job registry and binding, the typed per-job log |
| `internal/tuning/` | A run's runtime settings store: snapshots and revisions, the writer lock, the ceilings and the step rule of the tolerance and of the two group bounds, the bounded audit queue. Every run reads one; only the control server writes it |
| `internal/types/` | Temporal column metadata and the temporal read contracts |

SQL identifier quoting and validation now live in the **library**
(`github.com/dbsmedya/dbsgomysql/pkg/sqlutil`); there is no `internal/sqlutil/`.

### Run flow and tracking: where to read

The run's steps are `docs/README_OPERATIONS.md` → *What a run does* (code: `internal/engine`,
`Run` in `engine.go`, `(*run).loop` and `batch` in `run.go`; spec §7). The tracking tables, their
statuses and the startup checks are `docs/README_JOBS_SCHEMA.md` (code: `internal/tracking`).

**Tracking-schema label rule (for changes here):** a release that changes the tracking tables'
layout **or a column's meaning** bumps `SchemaLabel` (`internal/tracking/tracking.go`) and adds a
procedure row to `docs/README_JOBS_SCHEMA.md` → *Tracking-schema upgrade procedures*.

## Triage rules

- **Security findings: the mistake test.** GoArchive defends against the operator's
  *mistakes*, not against the operator, who already holds the credentials and a `mysql`
  client. A finding is a weakness only if it widens a forgivable mistake. If only a deliberate
  act reaches it, the privilege matrix (`docs/README_PERMISSIONS.md`) owns it, and the finding
  is closed citing `roadmap_v3.md` decision 14.
- **Rarity is not severity.** A real defect found late, or found by a new model, is fixed
  promptly. The mistake test decides *whether* it is a weakness; rarity never decides that in
  either direction.
- **Design within the operator contracts:** the run contract is published in
  `docs/README_LIMITATIONS.md` → *No DDL and no concurrent writes during a run (contract)*
  (spec §3, which replaces 2.x's monotonic-eligibility rule). Contract violations are
  documented, not detected: add no mid-run drift probe or DML tolerance without the operator's
  direction.

## Behavior — `docs/` owns it, this file does not

Do not restate behavior here. When behavior changes, update the owning file below.

| Topic | Owning doc |
|-------|-----------|
| Index of the whole documentation set | `docs/README.md` |
| Schema compatibility (`DEST_SCHEMA_COMPATIBILITY_CHECK`), every preflight check, the check-to-command matrix | `docs/README_VALIDATION.md` |
| Privilege matrix, grant recipes, `PROCESS` requirement, provable-grant rule | `docs/README_PERMISSIONS.md` |
| Every config block, option, default, precedence rule; logging config | `docs/README_CONFIGURATION.md` |
| Commands/flags, tuning, pausing, crash recovery, resume gates | `docs/README_OPERATIONS.md` |
| Group Replication: running a job on a group, what is supported, the members in the gate and their two bounds, the ProxySQL and MySQL Router examples, following a proxy's threshold during a run, grants | `docs/README_GROUP_REPLICATION.md` |
| Hard constraints, model limits, operational cautions | `docs/README_LIMITATIONS.md` |
| Tracking table DDL, DBA maintenance, safe-truncate rules | `docs/README_JOBS_SCHEMA.md` |
| Removing duplicate rows with one job (keep the minimum primary key) | `docs/README_DUPLICATE_CLEANUP.md` |
| What the dbsgomysql integration changed, and why | `docs/README_dbsgomysql.md` |
| Moving from 2.x to 3.0: tracking tables, config and flag changes | `docs/README_UPGRADING_3_0.md` |
| MySQL server behaviours that change how GoArchive binds keys (compatibility issues) | `docs/README_COMPAT.md` |
| Character sets: the session pin, the supported and refused lists, converting a column | `docs/README_CHARSETS.md` |
| Runtime control: enabling and the path, the protocol contract (version, grammar, actions, settings, reason words, `status-json` fields), when a change applies, the ceilings, the step rule of the tolerance and the group bounds, security | `docs/README_RUNTIME_CONTROL.md` (the `control:` block: `docs/README_CONFIGURATION.md`) |

### Where behavior lives in code

The one thing `docs/` structurally cannot carry is internal symbols, for navigation. Each package holds
its own map, a `CLAUDE.md` beside its code, loaded when a file of that package is read: `cmd/goarchive/cmd`, `internal/config`, `internal/control`, `internal/controlpath`, `internal/database`, `internal/engine`, `internal/key`, `internal/lock`, `internal/logger`, `internal/preflight`, `internal/replication`, `internal/tracking`, `internal/tuning` and `internal/types`. The maps of the packages a run touched are brought up to date before its gate by the `symbol-mapping-agent` (`.claude/agents/symbol-mapping-agent.md`); a package the run did not touch needs no revision.

> **Do not rename a doc heading that an error message names.** Operators are pointed at those
> headings by name, in `docs/README_LIMITATIONS.md`, `README_OPERATIONS.md`, `README_JOBS_SCHEMA.md`,
> `README_COMPAT.md` and `README_UPGRADING_3_1.md`. `TestErrorMessagesQuoteDocHeadings`
> (`tests/harness/doc_quotes_test.go`) finds each message and fails `make check` on a renamed one.

## Documentation Layout (RULE)

Two distinct trees. Putting a file in the wrong one is a mistake — `docs/` ships to users,
`.ayder/` does not (it is gitignored, 0 tracked files).

| Tree | Audience | Contents |
|------|----------|----------|
| `README.md`, `INSTALL.md`, `docs/`, `tests/README.md` | **Users / operators** | Published documentation. Tracked in git. |
| `.ayder/` | **Development only** | Internal working documents. Gitignored, never shipped. |

`README.md` keeps only: philosophy, problem statement, pt-archiver comparison, features, quick
start, **Basic Usage**, **Architecture**, and project status. Reference material belongs in
`docs/`.

### Internal documents go under `.ayder/`

Specs, plans, decision records and PR evidence go under
`.ayder/superpowers_<YYYYMMDD>/{specs,plans,decisions,pr}/`, dated by the day the work started;
reviews under `.ayder/reviews/`. Name files `YYYY-MM-DD-<topic>.md`, designs `-design.md`.
Never put an internal document in `docs/`.

### Search the docs with RAG first, grep second

Query `mcp__dbs-vector__search_md_goarchive_3_search` before `grep` (if it 404s,
`mcp__dbs-vector__list_engines` names the current tool). Grep finds which files contain a token;
the failure here is two documents that agree in tokens and disagree in meaning. Before changing
a fact stated in more than one document (a count, a command, a version, a default, a rule),
search for every statement of it. Never set `min_similarity`, and an empty result is not proof
of absence.

## Running tests

- **`tests/README.md` is the single source of truth** for how goarchive's tests are defined
  and run. It is written for people; read it before adding or changing a test.
- **Agents follow [`tests/AGENTS.md`](tests/AGENTS.md)** to run tests and the gate. It turns
  `tests/README.md` into steps, cites its sections, and defines nothing of its own. It is the
  gate instructions file and the owner of the measured baseline (the integration inventory).
