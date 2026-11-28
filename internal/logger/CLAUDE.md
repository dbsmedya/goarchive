# `internal/logger`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). A change that adds or moves a
behaviour updates this table in the same commit.

| Behavior | Symbol |
|----------|--------|
| Log files created owner-only (`0600`); a run's closing log entry (completed, stopped, failed), with the binary's version | `internal/logger/logger.go` → `New`; `cmd/goarchive/cmd/output.go` → `logOutcome`, called from `runJob` (`runjob.go`) |
