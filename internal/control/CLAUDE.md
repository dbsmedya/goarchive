# `internal/control`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| The status fields of a group server and the two bounds, in `status` and `status-json` (protocol 1) | `internal/control/status.go` → `ServerVerdict`, `Info`, `verdictJSON`, `replicationJSON`, `verdictText`, `(*view).groupBounds`, `groupBoundsText`; `cmd/goarchive/cmd/controlrun.go` → `gateSlot.Record`, `groupBounds` |
| Control socket start, end and lifecycle: the directory, the lock, live or stale (only `ECONNREFUSED` is stale), removal by identity, the fixed end order | `internal/control/server.go` → `Start`, `clearStaleSocket`, `Ending`, `Drain`, `Close`; `startup.go` → `prepareDir`, `classifyStartAttempt`, `removeIfSame`; `identity*.go` → `identityAt`, `sameFile`, `inspect` |
| The identity watch (directory, lock, socket once a minute; reports, repairs nothing) | `internal/control/watch.go` → `checkIdentities` |
| Protocol framing and lexical form; the command table and its reason words; replies | `internal/control/protocol.go` → `readRequest`, `parseRequest`, `reply.wire`; `commands.go` → `commands.execute` |
| A socket `stop` after a signal has already asked the run to stop answers `already stopping` (XRV-6) | `internal/control/commands.go` → `(*commands).stop`, `newCommands`; `server.go` → `Start`; `status.go` → `ShutdownSource` |
| Same user only (D11) | `internal/control/peer.go` → `judgePeer`; `platform_*.go` → `peerUID` |
| The audit emitter: the one place the control server writes output, the bounded queue, the cutoff and drain, the raise WARNING through `Banner` | `internal/control/emitter.go` → `emitter`; `internal/tuning/audit.go` → `Audit` |
| The status: the state word's precedence, `status` text, `status-json` | `internal/control/status.go` → `view.text`, `view.jsonLine`, `read.state` |
| The client's help is the server's table | `internal/control/commands.go` → `HelpTable`, `(*commands).help`; the client's request limit is `control.MaxRequest` |
