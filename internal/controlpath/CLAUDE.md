# `internal/controlpath`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Job-name rule for a control socket, with Windows' reserved device names | `internal/controlpath/controlpath.go` → `JobNameError`, `ReservedOnWindows`; `internal/jobspec/validate.go` → `validateControl` |
