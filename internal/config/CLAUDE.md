# `internal/config`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| `replication.servers[].type` (async or group), the two group bounds and the load rules (no channels on a group server, both bounds required with one) | `internal/config/config.go` → `ReplicationConfig`, `ReplicationServerConfig`; `validation.go` → `validateReplication`, `validateGroupBounds` |
| Input refused when the file loads: a non-empty `source.job_schema`; a pool too small for a run, which the engine checks again | `internal/config/validation.go` → `validateDatabase`, `poolMinimum`, `MinSourceConnections`, `MinDestinationConnections`; `internal/engine/engine.go` → `checkPool` |
| Config identifier rule (`[A-Za-z0-9_]+`) | library → `sqlutil.IsSimpleIdentifier`, called from `internal/config/validation.go` |
