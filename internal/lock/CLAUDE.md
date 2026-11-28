# `internal/lock`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). A change that adds or moves a
behaviour updates this table in the same commit.

| Behavior | Symbol |
|----------|--------|
| Lock names (hashed, case-folded) and the lock set: one session, `wait_timeout` 300, keep-alive, discard on release; a waiting lock on its own session, `max_execution_time` 0 | `internal/lock/names.go` → `TableLockName`, `JobLockName`, `SchemaLockName`; `internal/lock/set.go` → `Set`; `internal/lock/wait.go` → `Wait` |
