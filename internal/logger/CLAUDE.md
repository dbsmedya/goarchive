# `internal/logger`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Log files created owner-only (`0600`); a run's closing log entry (completed, stopped, failed), with the binary's version | `internal/logger/logger.go` → `New`; `cmd/goarchive/cmd/output.go` → `logOutcome`, called from `runJob` (`runjob.go`) |
