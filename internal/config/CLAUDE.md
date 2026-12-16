# `internal/config`: where its behaviours live

For navigation: the symbol to start from for each behaviour. Behaviour itself is documented in
`docs/` (the root `CLAUDE.md` names each topic's owning document). The table is brought up to date
before each run's gate by the `symbol-mapping-agent` (`.claude/agents/`), when the run touched this package.

| Behavior | Symbol |
|----------|--------|
| `replication.servers[].type` (async or group), the two group bounds and the load rules (no channels on a group server, both bounds required with one) | `internal/config/config.go` → `ReplicationConfig`, `ReplicationServerConfig`; `validation.go` → `validateReplication`, `validateGroupBounds` |
| Input refused when the file loads: a non-empty `source.job_schema`; a pool too small for a run, which the engine checks again | `internal/config/validation.go` → `validateDatabase`, `poolMinimum`, `MinSourceConnections`, `MinDestinationConnections`; `internal/engine/engine.go` → `checkPool` |
| Config identifier rule (`[A-Za-z0-9_]+`) | library → `sqlutil.IsSimpleIdentifier`, called from `internal/config/validation.go` |
| The per-endpoint `max_execution_time` key: range check at load, pinned on every session of the endpoint's pools, a gate monitor's at 0 (MXE-1) | `internal/config/config.go` → `DatabaseConfig`, `maxExecutionTimeLimit`; `validation.go` → `validateDatabase`; `internal/database/database.go` → `BuildDSN`, `replicaDatabaseConfig` |
| An empty global `logging.level`, `format` or `output` is the same as leaving the key out and takes its default (FLD-7) | `internal/config/shared.go` → `(*Config).Normalize`; `validation.go` → `validateLoggingConfig` |
| `login_path` and `password_file` on `source`, `destination` and each `replication.servers` entry: the one-source rule, an empty selector or a relative `password_file` refused, read when the file loads (LGP-1) | `internal/config/credentials.go` → `(*Config).ResolveCredentials`, `(*credentialReader).resolve`, `CredentialKeys`; `internal/jobspec/load.go` → `Parse`; `internal/jobspec/credentials.go` → `credentialKeys`, `effectiveValue` |
| The login file a `login_path` reads: its location (`MYSQL_TEST_LOGIN_FILE`, `$HOME`, `%APPDATA%`), its mode, and the named login path's `user` and `password`, read as MySQL's clients do (LGP-1) | `internal/config/loginfile.go` → `loginFilePath`, `readLoginFile`, `parseLoginFile`, `(*loginFile).credentials` |
| A `password_file` holds the password alone, at most 4096 bytes, one final line end removed; its group may only read it (LGP-1) | `internal/config/passwordfile.go` → `readPasswordFile`, `maxPasswordFile`, `passwordFileMode` |
| A `password_file` path is shown in a refusal only when its mode is refused or permission to open it is denied (XRV-1) | `internal/config/passwordfile.go` → `readPasswordFile`; `internal/config/credentials.go` → `(*credentialReader).resolve` |
| A `password_file` that begins with a UTF-8 byte order mark, or holds no password because it is empty or only a line end, is refused (XRV-10) | `internal/config/passwordfile.go` → `readPasswordFile` |
| On Windows a `password_file` value must begin with a drive letter, so a network or device path is refused and not opened (XRV-13) | `internal/config/credentials.go` → `windowsDrivePath`, `(*credentialReader).resolve` |
| Both credential files are opened through links, never waiting on a named pipe, and refused when not regular or when the mode holds a refused bit (LGP-1) | `internal/config/credfile.go` → `errNotRegular`, `modeError`; `internal/config/credfile_unix.go` → `openCredentialFile`; `internal/config/credfile_other.go` → `openCredentialFile` |
| A block whose `login_path` is refused gets no second "user is required" (LGP-1) | `internal/config/config.go` → `Config.loginPathFailed`; `internal/config/credentials.go` → `(*Config).ResolveCredentials`; `internal/config/validation.go` → `validateDatabase`, `validateReplication` |
