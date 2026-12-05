# `internal/tracking`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Tracking schema creation, one run at a time under the schema lock; a labelled schema takes no lock (TRK-1) | `internal/tracking/schema.go` → `ensureSchema`, `SchemaLockedError` |
| Sticky `root_table` and job type; log-key and binding checks | `internal/tracking/job.go` → `(*Store).Attach` |
| The tracking-schema label `3.1`, and the remedies for a `3.0` label, a missing label row and an unknown label | `internal/tracking/tracking.go` → `SchemaLabel`, `label30`; `schema.go` → `classify`, `remedy30`, `remedyMissingLabel`, `remedyUnknownLabel` |
