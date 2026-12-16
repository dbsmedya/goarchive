# `internal/database`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| The driver reads each server's `max_allowed_packet` (large values go as long data); an INSERT value that still does not fit the destination's packet | `internal/database/database.go` → `BuildDSN`; `internal/engine/copy.go` → `packetError`; `internal/engine/errors.go` → `PacketError` |
| The failover fence (G12, `GROUP_CONSISTENCY_CHECK`): on every new source and destination connection, with the plugin `ACTIVE` an `EVENTUAL` session is set to `BEFORE_ON_PRIMARY_FAILOVER` and read back; stronger values are kept; anything unreadable, unfamiliar or refused refuses the connection, which is closed and not handed out. The session's own value decides, never the global. A server's decision is not retried, a failed or cancelled read is transient; a server without the plugin costs four small reads | `internal/database/group_consistency.go` → `ensureGroupConsistency`, `GroupConsistencyError`, `groupConsistencyFailure`; `internal/database/max_error_count.go` → `warningsConnector.Connect`; `internal/database/database.go` → `openOn` |
| Source/destination identity guard (`SRC_DEST_IDENTITY_CHECK`) | `internal/database/identity.go` → `assertDistinctDatabases`, called from `Manager.Connect` |
| AUTO_INCREMENT zero connection initialization and assertion | `internal/database/database.go` → `BuildDSN`, `OpenPool`; `internal/database/auto_zero.go` → `assertAutoIncrementZeroMode` |
| Session pins on every connection (UTC, `sql_notes`, `sql_mode`, `autocommit`, `sql_select_limit`, `utf8mb4`); the one opener, and a test's emulated server global | `internal/database/database.go` → `BuildDSN`, `OpenPool`; `internal/database/globals.go` → `Global` |
| Session character set proven on every new source and destination connection (`SESSION_CHARSET_CHECK`) | `internal/database/session_charset.go` → `ensureSessionCharset`; `internal/database/max_error_count.go` → `warningsConnector` |
| Session `max_error_count` raised from 0 on every new source and destination connection (`MAX_ERROR_COUNT_CHECK`) | `internal/database/max_error_count.go` → `ensureMaxErrorCount`, `warningsConnector`, `poolConnector`; `internal/database/database.go` → `OpenPool` |
| A stop requested from code (the socket's `stop`), handed to the signal goroutine | `internal/database/signal.go` → `Shutdown.RequestFirst` |
| Each source and destination connection reads its session's `PAD_CHAR_TO_FULL_LENGTH` bit and is refused when it differs from its pool's (`PAD_CHAR_TO_FULL_LENGTH_CHECK`, PAD-1) | `internal/database/pad_char.go` → `readSessionPadChar`, `PadCharOn`, `PadCharSessionError`, `(*padCharRecord).admit`; `internal/database/max_error_count.go` → `warningsConnector.Connect`; `internal/database/database.go` → `openOn` |
| `Global` refuses `max_execution_time` at any value and a name given twice, naming the variable and the reason (GLB-1) | `internal/database/globals.go` → `applyGlobals`, `Global` |
| A connection keeps the configured user and password, a user holding `:` included (LGP-1) | `internal/database/database.go` → `dsnConfig`; `internal/database/max_error_count.go` → `poolConnector` |
