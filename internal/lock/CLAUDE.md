# `internal/lock`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Lock names (hashed, case-folded) and the lock set: one session, `wait_timeout` 300, keep-alive, discard on release; a waiting lock on its own session, `max_execution_time` 0 | `internal/lock/names.go` → `TableLockName`, `JobLockName`, `SchemaLockName`; `internal/lock/set.go` → `Set`; `internal/lock/wait.go` → `Wait` |
