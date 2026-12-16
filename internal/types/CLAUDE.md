# `internal/types`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Temporal projection and representation contracts | `internal/types/temporal.go` → `ColumnMetadata`, `TemporalText`, `TemporalReadContractError` |
