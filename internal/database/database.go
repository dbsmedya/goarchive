// Package database provides MySQL database connection management for GoArchive.
package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"net"
	"strconv"
	"time"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/config"
)

const (
	defaultMaxOpenConns = 10
	defaultMaxIdleConns = 5
	defaultConnMaxLife  = 10 * time.Minute
	defaultConnMaxIdle  = 5 * time.Minute
)

// Manager handles database connections for source, destination, and the
// monitored replica fleet.
type Manager struct {
	Source      *sql.DB
	Destination *sql.DB
	// Replicas is index-paired with config.Replication.Servers, so
	// Replicas[i] is the handle for Servers[i] and Servers[i].Addr() is its
	// identity in logs and errors.
	Replicas []*sql.DB
	config   *config.Config

	// open opens each attempt's pool (nil: OpenPool), and backoff is the first retry's wait
	// (0: 1 s). Tests set them.
	open    func(ctx context.Context, cfg *config.DatabaseConfig, readsWarnings bool) (*sql.DB, error)
	backoff time.Duration
}

// replicaDatabaseConfig maps a fleet entry onto the DSN builder's input.
// TLS now propagates (the old inline replicaCfg dropped it — fixed here).
func replicaDatabaseConfig(s config.ReplicationServerConfig) *config.DatabaseConfig {
	return &config.DatabaseConfig{Host: s.Host, Port: s.Port, User: s.User,
		Password: s.Password, TLS: s.TLS}
}

// utcSessionProbe proves a session honours the time_zone the DSN pinned
// (issue #16). It measures the EFFECTIVE offset instead of reading
// @@session.time_zone: two servers can both say SYSTEM and mean different
// zones. Under '+00:00' the answer is exactly one day of seconds. CAST keeps
// the column an integer whatever the server's fractional-second defaults.
const utcSessionProbe = "SELECT CAST(UNIX_TIMESTAMP('1970-01-02 00:00:00') AS SIGNED)"

const utcSessionProbeWant int64 = 86400

func assertUTCSession(ctx context.Context, db *sql.DB) error {
	var got int64
	if err := db.QueryRowContext(ctx, utcSessionProbe).Scan(&got); err != nil {
		return fmt.Errorf("session time-zone check failed: %w", err)
	}
	if got != utcSessionProbeWant {
		return fmt.Errorf("session time zone is not UTC: %s returned %d, expected %d. GoArchive pins every session to time_zone='+00:00' so TIMESTAMP values keep their instant across servers; a proxy or server setting is overriding it", utcSessionProbe, got, utcSessionProbeWant)
	}
	return nil
}

// NewManager creates a new database manager from configuration.
func NewManager(cfg *config.Config) *Manager {
	return &Manager{
		config: cfg,
	}
}

// Connect establishes connections to all configured databases.
func (m *Manager) Connect(ctx context.Context) error {
	if m == nil {
		return fmt.Errorf("database manager is nil")
	}
	if m.config == nil {
		return fmt.Errorf("database manager config is nil")
	}

	var err error

	if err := m.closeExistingConnections(); err != nil {
		return fmt.Errorf("failed to close existing connections: %w", err)
	}

	// Connect to source database
	m.Source, err = m.connectWithRetry(ctx, "source", EndpointSource, &m.config.Source, true)
	if err != nil {
		return fmt.Errorf("failed to connect to source database: %w", err)
	}

	// Connect to destination database
	m.Destination, err = m.connectWithRetry(ctx, "destination", EndpointDestination, &m.config.Destination, true)
	if err != nil {
		_ = m.Source.Close() // Ignore error during cleanup of failed connection
		m.Source = nil
		return fmt.Errorf("failed to connect to destination database: %w", err)
	}

	// Issue #13: source and destination must be different databases. The check
	// lives here — after both pools are open, before any command reaches
	// preflight or writes a tracking row — because no flag reaches Connect.
	// See assertDistinctDatabases and docs/README_LIMITATIONS.md.
	if err := assertDistinctDatabases(ctx, m.Source, m.Destination); err != nil {
		_ = m.Destination.Close() // Ignore errors during cleanup of a refused connection set
		_ = m.Source.Close()
		m.Destination = nil
		m.Source = nil
		return err
	}

	// Connect to every monitored replica. Startup is fail-closed per server:
	// one unreachable member aborts Connect and releases every handle already
	// opened, including the healthy replicas ahead of it.
	if m.config.Replication.Enabled {
		for _, s := range m.config.Replication.Servers {
			addr := s.Addr()

			replica, replicaErr := m.connectWithRetry(ctx, "replica "+addr, EndpointReplica, replicaDatabaseConfig(s), false)
			if replicaErr != nil {
				// Ignore errors during cleanup of a failed connection set.
				for _, opened := range m.Replicas {
					_ = opened.Close()
				}
				_ = m.Destination.Close()
				_ = m.Source.Close()
				m.Replicas = nil
				m.Destination = nil
				m.Source = nil
				return fmt.Errorf("failed to connect to replica %s: %w", addr, replicaErr)
			}

			m.Replicas = append(m.Replicas, replica)
		}
	}

	return nil
}

// connectWithRetry opens a pool through OpenPool (m.open in tests), retrying with
// exponential backoff only a failure OpenPool marks retryable. endpoint is the pool's role,
// which marks a connection that MySQL's error 3024 ends while it opens (MXE-1). readsWarnings is
// true for the source and destination pools, whose statements read warnings (warningsConnector).
func (m *Manager) connectWithRetry(ctx context.Context, name string, endpoint Endpoint, cfg *config.DatabaseConfig, readsWarnings bool) (*sql.DB, error) {
	open := m.open
	if open == nil {
		open = func(ctx context.Context, cfg *config.DatabaseConfig, readsWarnings bool) (*sql.DB, error) {
			return OpenPool(ctx, cfg, endpoint, readsWarnings)
		}
	}
	backoff := m.backoff
	if backoff == 0 {
		backoff = time.Second
	}

	var err error
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		db, openErr := open(ctx, cfg, readsWarnings)
		if openErr == nil {
			return db, nil
		}
		retry, ok := errors.AsType[*retryableError](openErr)
		if !ok {
			// A property of the server, the account or a proxy, not a transient: no retry.
			return nil, fmt.Errorf("%s: %w", name, openErr)
		}
		err = retry.err

		if i < maxRetries-1 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(backoff):
				backoff *= 2 // Exponential backoff
			}
		}
	}

	return nil, fmt.Errorf("failed after %d retries: %w", maxRetries, err)
}

// retryableError marks an OpenPool failure that may be transient: the pool could not be
// built, or its first connection failed for another reason than the connector's checks.
// Its text is the failure's own.
type retryableError struct{ err error }

func (e *retryableError) Error() string { return e.err.Error() }
func (e *retryableError) Unwrap() error { return e.err }

// OpenPool opens a pool as goarchive opens its source and destination (readsWarnings true) and
// replica pools: BuildDSN's settings, the per-connection checks when readsWarnings, Manager's
// pool limits, then a ping, the UTC probe and the AUTO_INCREMENT zero assertion. It does not
// retry. A failure closes the pool, and the error carries no prefix of its own. globals emulate
// server globals under the pins (Global); Manager passes none. endpoint is the pool's role, which
// marks a connection that MySQL's error 3024 ends while it opens (MXE-1): Manager passes its
// pool's, and a caller that opens a pool of no role passes EndpointUnknown.
func OpenPool(ctx context.Context, cfg *config.DatabaseConfig, endpoint Endpoint, readsWarnings bool, globals ...Global) (*sql.DB, error) {
	mc, err := dsnConfig(cfg, globals)
	if err != nil {
		return nil, err
	}
	connector, err := poolConnector(mc, net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port)), endpoint, readsWarnings)
	if err != nil {
		return nil, &retryableError{err}
	}
	return openOn(ctx, connector, cfg)
}

// openOn opens a pool on c with cfg's pool limits and proves its first session.
func openOn(ctx context.Context, c driver.Connector, cfg *config.DatabaseConfig) (*sql.DB, error) {
	db := sql.OpenDB(c)

	// Configure connection pool
	maxOpen := cfg.MaxConnections
	if maxOpen <= 0 {
		maxOpen = defaultMaxOpenConns
	}
	db.SetMaxOpenConns(maxOpen)

	maxIdle := cfg.MaxIdleConnections
	if maxIdle <= 0 {
		maxIdle = defaultMaxIdleConns
	}
	if maxIdle > maxOpen {
		maxIdle = maxOpen
	}
	db.SetMaxIdleConns(maxIdle)

	db.SetConnMaxLifetime(defaultConnMaxLife)
	db.SetConnMaxIdleTime(defaultConnMaxIdle)

	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		// The first connection ran the max_error_count, session charset, PAD and failover fence
		// checks: a property of the server and the account, not a transient, so no retry.
		if _, ok := errors.AsType[*MaxErrorCountError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*SessionCharsetError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*GroupConsistencyError](err); ok {
			return nil, err
		}
		if _, ok := errors.AsType[*PadCharSessionError](err); ok {
			return nil, err
		}
		return nil, &retryableError{err}
	}
	// A property of the server or proxy, not a transient: no retry.
	if err := assertUTCSession(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := assertAutoIncrementZeroMode(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

// waitTimeoutExpression is the session wait_timeout BuildDSN pins: the server's global, or
// 8 h (MySQL's default) when the global is lower. MySQL accepts the expression for this
// variable only in the CAST form; GREATEST or IF alone fail with 1232 (M7c-2 probe PR-8).
const waitTimeoutExpression = "CAST(GREATEST(@@GLOBAL.wait_timeout, 28800) AS UNSIGNED)"

// dsnConfig is the driver configuration of cfg's pools: BuildDSN's DSN, parsed as sql.Open
// parses it, with globals layered under the pins (Global). A DSN the driver cannot parse (a
// host that validation accepts, such as root@localhost) is marked retryable, as the old
// connect's connector error was; a refused Global is not. The user and the password are set
// back from cfg after the parse: a DSN does not escape them, and the driver splits the user at
// its first ':', so a user team:reader would reach the server as team (LGP-1).
func dsnConfig(cfg *config.DatabaseConfig, globals []Global) (*mysql.Config, error) {
	mc, err := mysql.ParseDSN(BuildDSN(cfg))
	if err != nil {
		return nil, &retryableError{err}
	}
	mc.User, mc.Passwd = cfg.User, cfg.Password
	if err := applyGlobals(mc.Params, globals); err != nil {
		return nil, err
	}
	return mc, nil
}

// BuildDSN constructs a MySQL DSN from configuration.
func BuildDSN(cfg *config.DatabaseConfig) string {
	// Start from NewConfig() so the driver's safe defaults are preserved.
	// A bare mysql.Config{} literal would zero AllowNativePasswords (default
	// true) and CheckConnLiveness (default true), emitting
	// allowNativePasswords=false — which breaks any server whose user
	// authenticates with the mysql_native_password plugin (e.g. MySQL 8.4 /
	// Cloud SQL) with "this user requires mysql native password authentication".
	dsnCfg := mysql.NewConfig()
	dsnCfg.User = cfg.User
	dsnCfg.Passwd = cfg.Password
	dsnCfg.Net = "tcp"
	dsnCfg.Addr = net.JoinHostPort(cfg.Host, strconv.Itoa(cfg.Port))
	dsnCfg.DBName = cfg.Database
	dsnCfg.ParseTime = true
	// CHS-1: every value is read and bound through the session's character set. A narrowing
	// init_connect, a proxy, or 8.0's --skip-character-set-client-handshake under a latin1
	// server default left utf8mb4 text reading back as '?', and a key binding a look-alike
	// row. The driver runs SET NAMES after authentication, so after init_connect, on every
	// new connection, and closes one the server refuses. The collation is the handshake's
	// own (45), so comparisons in the where and the key SQL do not change.
	// SESSION_CHARSET_CHECK proves the result. The option cannot fail.
	_ = dsnCfg.Apply(mysql.Charset("utf8mb4", "utf8mb4_general_ci"))
	// M7c-F1: read each server's max_allowed_packet at connect instead of the driver's
	// default 64 MiB. The driver sends a value as long data when it reaches
	// max_allowed_packet/(parameters+1); against a smaller server, 64 MiB put values inline
	// that the server's limit could not hold, and it dropped the connection over the INSERT.
	// With the server's value a row larger than the packet fits, and the engine cuts the copy's
	// INSERTs by their bytes under it (L2). What can still fail is one value larger than the
	// packet, which the server refuses by name (1105), or an INSERT the engine finds no way to
	// split; both are engine PacketError. A session's max_allowed_packet is fixed at connect,
	// so the value read is the one the session keeps.
	dsnCfg.MaxAllowedPacket = 0
	// Issue #16: MySQL converts TIMESTAMP through the SESSION zone on every
	// read and write, so a copied value is the same instant on both servers
	// only if both sessions share one zone. Pin it. The driver sends this as
	// "SET time_zone = '+00:00'" on every new connection — pooled and
	// reconnected sessions included — and fails the connection if the server
	// rejects it. Offset form: needs no time-zone tables.
	// Issue #108: preserve explicit AUTO_INCREMENT zero without replacing
	// inherited strict/date modes. The driver initializes every new session.
	// M7c F1: tracking writes outside an explicit transaction rely on each statement
	// committing on its own. A server whose global autocommit is 0 would leave them open,
	// holding their locks, so the session pins it.
	// M7c-2 P4: a batch's source session waits while the destination copies, verifies and
	// commits, and a server wait_timeout shorter than that closes it under the batch. The
	// session keeps at least 8 h (waitTimeoutExpression), never less than the server's own
	// value. The lock sessions set their own (internal/lock), and no session is held through
	// a replication hold (LAG-1).
	// Beta audit A1: a server's global sql_select_limit is every new session's default and
	// caps any SELECT without its own LIMIT, silently. None of GoArchive's multi-row reads
	// carries one: under a global limit of 20 the library's column list, discovery, the copy and
	// verification each read at most 20 rows, so a wide table lost its last columns and an
	// order left every line past the 20th behind, while the run reported success. 2^64-1 is
	// the server's maximum, no limit; DEFAULT would mean the global value.
	// MXE-1: a server's global max_execution_time is every new session's SELECT budget, and a
	// root fetch, a discovery, a copy read or a verification read that ran longer failed the run
	// with error 3024. Each endpoint's session takes the file's value instead: 0, no limit, unless
	// the file sets source.max_execution_time or destination.max_execution_time. A replica pool's
	// configuration never carries one (replicaDatabaseConfig), so a gate monitor is pinned at 0.
	// The driver's own SELECT @@max_allowed_packet runs before this SET and still has the
	// server's budget.
	dsnCfg.Params = map[string]string{
		"sql_select_limit":   "18446744073709551615",
		"sql_notes":          "1",
		"time_zone":          "'+00:00'",
		"sql_mode":           autoZeroMode("@@SESSION.sql_mode"),
		"autocommit":         "1",
		"wait_timeout":       waitTimeoutExpression,
		"max_execution_time": strconv.FormatInt(cfg.MaxExecutionTime, 10),
	}

	switch cfg.TLS {
	case "disable":
		dsnCfg.TLSConfig = "false"
	case "required":
		// Full verification: chain + hostname/IP. Use a CA-signed cert with the
		// host in its SAN, or choose "skip-verify" for self-signed/Cloud SQL.
		dsnCfg.TLSConfig = "true"
	case "skip-verify":
		// Encrypted but the server certificate is NOT validated. Needed for
		// self-signed or Cloud SQL certs whose CN/SAN cannot pass Go's x509
		// checks (e.g. no IP SANs, non-RFC-compliant CN). No MITM protection.
		dsnCfg.TLSConfig = "skip-verify"
	case "preferred", "":
		dsnCfg.TLSConfig = "preferred"
	}

	return dsnCfg.FormatDSN()
}

// Close closes all database connections gracefully.
func (m *Manager) Close() error {
	var errs []error

	for i, replica := range m.Replicas {
		if replica == nil {
			continue
		}
		if err := replica.Close(); err != nil {
			errs = append(errs, fmt.Errorf("replica %s close: %w", m.replicaAddr(i), err))
		}
	}
	m.Replicas = nil

	if m.Destination != nil {
		if err := m.Destination.Close(); err != nil {
			errs = append(errs, fmt.Errorf("destination close: %w", err))
		}
		m.Destination = nil
	}

	if m.Source != nil {
		if err := m.Source.Close(); err != nil {
			errs = append(errs, fmt.Errorf("source close: %w", err))
		}
		m.Source = nil
	}

	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	return nil
}

func (m *Manager) closeExistingConnections() error {
	return m.Close()
}

// replicaAddr names fleet member i for logs and errors. Replicas is
// index-paired with the configured servers; the index itself is the fallback
// if a caller ever populates the fleet without matching config (tests do).
func (m *Manager) replicaAddr(i int) string {
	if m.config != nil && i < len(m.config.Replication.Servers) {
		return m.config.Replication.Servers[i].Addr()
	}
	return "#" + strconv.Itoa(i)
}
