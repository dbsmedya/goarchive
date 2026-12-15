# `internal/replication`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| REPLICATION_CONFIGURED's unconditional hint | `internal/replication/problem.go` → `renderProblem`, `groupTypeHint` |
| The configured check judges what the server reported: a mis-named channel on a server with channels holds by `CHANNEL_NOT_FOUND` alone | `internal/replication/evaluate.go` → `evaluate`, `selectChannels` |
| The gate's group server (RG-1): the probe (the view, then the stats), the judgement with coverage and the source rule, the verdict's type and queues | `internal/replication/group.go` → `groupProbe`, `(*groupProbe).read`, `evaluateGroup`, `uncovered`, `sourceProblems`, `largestQueues`, `groupReadDetail`, `(*Gate).SetSource`; `gate.go` → `New`, `WaitForLag`, `record`, `ServerVerdict` |
| The gate on the store: settings read per probe round, a pass valid only for its gate revision, the per-server verdict record | `internal/replication/gate.go` → `WaitForLag`, `wait`, `cachedPass`, `Record` |
| The hold line: at once for a hold's first probe and a change of cause, then on the first failing probe a minute or more after that server's last line | `internal/replication/gate.go` → `transition`, `holdInfo`, `holdRepeat` |
| A stop during a held call's recovery logging ends the hold with `ErrStopped`; the pass is not cached, no DELETE runs, and a correction line says so (RC1-1) | `internal/replication/gate.go` → `WaitForLag`, `stopHold`, `finishPass`, `endHold` |
