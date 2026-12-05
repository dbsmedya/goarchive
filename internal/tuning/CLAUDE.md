# `internal/tuning`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| Runtime settings store: the writer lock, the shared per-value validators, the ceilings (D7), the tolerance's step rule (D15) over the gate's completed rounds, the terminal transition | `internal/tuning/store.go` → `Store.Set`, `candidate`, `raise`, `RoundCompleted`, `Terminal`; `internal/config/validation.go` → `ValidateBatchSize`… `ValidateCheckInterval` |
| The two group bounds as runtime settings (C7s, G6, G15): applicable only with a `type: group` server; the step rule on a raise; one gate revision and one probe round with the tolerance and the interval; the pair recorded on each verdict | `internal/tuning/keys.go` → `GroupApplierQueueWithin`, `GroupCertifierQueueWithin`, `Applicability.Group`, `Key.stepped`; `internal/tuning/store.go` → `candidate`, `(*Store).raise`; `internal/config/validation.go` → `ValidateGroupApplierQueueWithin`, `ValidateGroupCertifierQueueWithin`, `validateGroupBounds`; `internal/replication/gate.go` → `New` (the constant store and the store check), `WaitForLag`, `record`, `ServerVerdict`; `internal/replication/group.go` → `groupProbe`, `groupBounds`; `internal/control/commands.go` → `settingHelp`; `emitter.go` → `warnIfRaised`; `cmd/goarchive/cmd/controlrun.go` → `newRunStore` |
