# `internal/controlpath`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). A change that adds or moves a
behaviour updates this table in the same commit.

| Behavior | Symbol |
|----------|--------|
| Job-name rule for a control socket, with Windows' reserved device names | `internal/controlpath/controlpath.go` → `JobNameError`, `ReservedOnWindows`; `internal/jobspec/validate.go` → `validateControl` |
