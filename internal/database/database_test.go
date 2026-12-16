package database

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/go-sql-driver/mysql"
)

func TestBuildDSN(t *testing.T) {
	tests := []struct {
		name             string
		cfg              *config.DatabaseConfig
		expectedContains []string
	}{
		{
			name: "basic DSN",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      "preferred",
			},
			expectedContains: []string{"root:secret@tcp(localhost:3306)/testdb?", "parseTime=true", "tls=preferred"},
		},
		{
			name: "DSN without database",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				TLS:      "preferred",
			},
			expectedContains: []string{"root:secret@tcp(localhost:3306)/?", "parseTime=true", "tls=preferred"},
		},
		{
			name: "DSN with TLS disabled",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      "disable",
			},
			expectedContains: []string{"root:secret@tcp(localhost:3306)/testdb?", "parseTime=true", "tls=false"},
		},
		{
			name: "DSN with TLS required",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      "required",
			},
			expectedContains: []string{"root:secret@tcp(localhost:3306)/testdb?", "parseTime=true", "tls=true"},
		},
		{
			name: "DSN with custom port",
			cfg: &config.DatabaseConfig{
				Host:     "remote-host",
				Port:     3307,
				User:     "admin",
				Password: "p@ssw0rd!",
				Database: "mydb",
				TLS:      "preferred",
			},
			expectedContains: []string{"admin:p@ssw0rd!@tcp(remote-host:3307)/mydb?", "parseTime=true", "tls=preferred"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := BuildDSN(tt.cfg)
			for _, expected := range tt.expectedContains {
				if !contains(result, expected) {
					t.Errorf("BuildDSN() = %q, expected to contain %q", result, expected)
				}
			}
		})
	}
}

func TestNewManager(t *testing.T) {
	cfg := &config.Config{
		Source: config.DatabaseConfig{
			Host:     "localhost",
			Port:     3306,
			User:     "root",
			Password: "secret",
			Database: "sourcedb",
		},
		Destination: config.DatabaseConfig{
			Host:     "archive-host",
			Port:     3306,
			User:     "root",
			Password: "secret",
			Database: "archivedb",
		},
		Replication: config.ReplicationConfig{
			Enabled: false,
		},
	}

	manager := NewManager(cfg)
	if manager == nil {
		t.Fatal("NewManager() returned nil")
	}

	if manager.config != cfg {
		t.Error("manager.config should point to provided config")
	}

	if manager.Source != nil {
		t.Error("Source should be nil before Connect()")
	}

	if manager.Destination != nil {
		t.Error("Destination should be nil before Connect()")
	}

	if len(manager.Replicas) != 0 {
		t.Errorf("Replicas should be empty when replication is not enabled, got %d", len(manager.Replicas))
	}
}

func TestManagerCloseWithoutConnect(t *testing.T) {
	cfg := &config.Config{
		Source:      config.DatabaseConfig{Host: "localhost"},
		Destination: config.DatabaseConfig{Host: "archive"},
		Replication: config.ReplicationConfig{Enabled: false},
	}

	manager := NewManager(cfg)

	// Should not panic when closing unconnected manager
	err := manager.Close()
	if err != nil {
		t.Errorf("Close() returned error for unconnected manager: %v", err)
	}
}

// Additional tests for Phase 2

func TestBuildDSN_EdgeCases(t *testing.T) {
	tests := []struct {
		name             string
		cfg              *config.DatabaseConfig
		expectedContains []string
	}{
		{
			name: "Empty password",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "",
				Database: "testdb",
				TLS:      "preferred",
			},
			expectedContains: []string{"root@tcp(localhost:3306)/testdb?", "parseTime=true", "tls=preferred"},
		},
		{
			name: "Special characters in password",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "p@ss!w0rd#123",
				Database: "testdb",
				TLS:      "disable",
			},
			expectedContains: []string{"root:p@ss!w0rd#123@tcp(localhost:3306)/testdb?", "parseTime=true", "tls=false"},
		},
		{
			name: "IPv6 host",
			cfg: &config.DatabaseConfig{
				Host:     "::1",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      "preferred",
			},
			expectedContains: []string{"root:secret@tcp([::1]:3306)/testdb?", "parseTime=true", "tls=preferred"},
		},
		{
			name: "Non-standard port",
			cfg: &config.DatabaseConfig{
				Host:     "localhost",
				Port:     33060,
				User:     "admin",
				Password: "admin123",
				Database: "testdb",
				TLS:      "required",
			},
			expectedContains: []string{"admin:admin123@tcp(localhost:33060)/testdb?", "parseTime=true", "tls=true"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := BuildDSN(tt.cfg)
			for _, expected := range tt.expectedContains {
				if !contains(result, expected) {
					t.Errorf("BuildDSN() = %q, expected to contain %q", result, expected)
				}
			}
		})
	}
}

func TestNewManager_NilConfig(t *testing.T) {
	manager := NewManager(nil)
	if manager == nil {
		t.Fatal("NewManager() should not return nil even with nil config")
	}
	if manager.config != nil {
		t.Error("manager.config should be nil when provided nil config")
	}
	if err := manager.Connect(context.Background()); err == nil {
		t.Fatal("Connect() should fail with nil manager config")
	}
}

func TestNewManager_WithReplicaEnabled(t *testing.T) {
	cfg := &config.Config{
		Source: config.DatabaseConfig{
			Host:     "localhost",
			Port:     3306,
			User:     "root",
			Password: "secret",
			Database: "sourcedb",
		},
		Destination: config.DatabaseConfig{
			Host:     "archive-host",
			Port:     3306,
			User:     "root",
			Password: "secret",
			Database: "archivedb",
		},
		Replication: config.ReplicationConfig{
			Enabled: true,
			Servers: []config.ReplicationServerConfig{
				{Host: "replica-host", Port: 3306, User: "replica", Password: "secret", TLS: "preferred", Type: "async"},
			},
		},
	}

	manager := NewManager(cfg)
	if manager == nil {
		t.Fatal("NewManager() returned nil")
	}

	if manager.config.Replication.Enabled != true {
		t.Error("Replication should be enabled in manager config")
	}

	if len(manager.Replicas) != 0 {
		t.Errorf("Replicas should be empty before Connect(), got %d", len(manager.Replicas))
	}
}

func TestBuildDSN_TLSVariants(t *testing.T) {
	tests := []struct {
		name        string
		tlsValue    string
		expectedTLS string
	}{
		{name: "TLS preferred", tlsValue: "preferred", expectedTLS: "tls=preferred"},
		{name: "TLS disable", tlsValue: "disable", expectedTLS: "tls=false"},
		{name: "TLS required", tlsValue: "required", expectedTLS: "tls=true"},
		{name: "TLS skip-verify", tlsValue: "skip-verify", expectedTLS: "tls=skip-verify"},
		{name: "TLS empty defaults to preferred", tlsValue: "", expectedTLS: "tls=preferred"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      tt.tlsValue,
			}
			result := BuildDSN(cfg)
			if !contains(result, tt.expectedTLS) {
				t.Errorf("BuildDSN() = %q, should contain %q", result, tt.expectedTLS)
			}
		})
	}
}

// TestBuildDSN_MultiStatementsOff pins that production connections never carry
// the driver's multi-statement capability, whatever the TLS setting: every
// database call is exactly one SQL statement, so text that appends a second
// statement fails with a syntax error instead of running.
func TestBuildDSN_MultiStatementsOff(t *testing.T) {
	for _, tlsValue := range []string{"disable", "preferred", "skip-verify", "required"} {
		t.Run(tlsValue, func(t *testing.T) {
			cfg := &config.DatabaseConfig{
				Host:     "localhost",
				Port:     3306,
				User:     "root",
				Password: "secret",
				Database: "testdb",
				TLS:      tlsValue,
			}
			parsed, err := mysql.ParseDSN(BuildDSN(cfg))
			if err != nil {
				t.Fatalf("ParseDSN(BuildDSN(tls=%s)): %v", tlsValue, err)
			}
			if parsed.MultiStatements {
				t.Errorf("BuildDSN(tls=%s): MultiStatements = true, want false", tlsValue)
			}
		})
	}
}

// TestBuildDSN_AllowsNativePasswords guards against the struct-literal
// regression that emitted allowNativePasswords=false, breaking servers whose
// users authenticate via the mysql_native_password plugin (MySQL 8.4 / Cloud SQL).
func TestBuildDSN_AllowsNativePasswords(t *testing.T) {
	cfg := &config.DatabaseConfig{
		Host:     "localhost",
		Port:     3306,
		User:     "sinan",
		Password: "secret",
		Database: "testdb",
		TLS:      "skip-verify",
	}
	result := BuildDSN(cfg)
	if contains(result, "allowNativePasswords=false") {
		t.Errorf("BuildDSN() = %q, must not disable native passwords", result)
	}
}

func TestBuildDSN_RequiredParams(t *testing.T) {
	cfg := &config.DatabaseConfig{
		Host:     "localhost",
		Port:     3306,
		User:     "root",
		Password: "secret",
		Database: "testdb",
		TLS:      "preferred",
	}

	dsn := BuildDSN(cfg)

	// Verify required parameters are present
	required := []string{
		"parseTime=true",
		// Issue #16: url.QueryEscape("'+00:00'"); the driver turns it into
		// SET time_zone = '+00:00' on every new connection.
		"time_zone=%27%2B00%3A00%27",
	}

	for _, param := range required {
		if !contains(dsn, param) {
			t.Errorf("BuildDSN() should contain %q", param)
		}
	}
}

func TestAssertUTCSession(t *testing.T) {
	cases := []struct {
		name    string
		seconds int64
		wantErr string
	}{
		{name: "utc session passes", seconds: 86400},
		{name: "+03:00 session refuses", seconds: 75600, wantErr: "session time zone is not UTC"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mock.ExpectQuery("UNIX_TIMESTAMP").
				WillReturnRows(sqlmock.NewRows([]string{"secs"}).AddRow(tc.seconds))

			err = assertUTCSession(context.Background(), db)
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("expected pass, got %v", err)
				}
			} else if err == nil || !contains(err.Error(), tc.wantErr) || !contains(err.Error(), "75600") {
				t.Fatalf("expected refusal naming %q and the measured 75600, got %v", tc.wantErr, err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}

	t.Run("query failure is attributed", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		mock.ExpectQuery("UNIX_TIMESTAMP").WillReturnError(errors.New("boom"))

		err = assertUTCSession(context.Background(), db)
		if err == nil || !contains(err.Error(), "session time-zone check failed") || !contains(err.Error(), "boom") {
			t.Fatalf("expected an attributed failure, got %v", err)
		}
	})
}

func TestManager_FieldsInitialization(t *testing.T) {
	cfg := &config.Config{
		Source:      config.DatabaseConfig{Host: "localhost"},
		Destination: config.DatabaseConfig{Host: "archive"},
		Replication: config.ReplicationConfig{Enabled: false},
	}

	manager := NewManager(cfg)

	// Verify all connection fields are nil initially
	if manager.Source != nil {
		t.Error("Source should be nil before Connect()")
	}
	if manager.Destination != nil {
		t.Error("Destination should be nil before Connect()")
	}
	if manager.Replicas != nil {
		t.Error("Replicas should be nil before Connect()")
	}

	// Verify config is set
	if manager.config == nil {
		t.Error("config should not be nil")
	}
	if manager.config.Source.Host != "localhost" {
		t.Error("Source host should match config")
	}
}

// TestReplicaDatabaseConfig_MapsAllFields pins the fleet-entry → DSN-input
// mapping. TLS is the field the old inline replicaCfg silently dropped, so it
// is asserted through BuildDSN rather than by struct comparison alone.
func TestReplicaDatabaseConfig_MapsAllFields(t *testing.T) {
	server := config.ReplicationServerConfig{
		Host:     "replica-host",
		Port:     3308,
		User:     "monitor",
		Password: "s3cret",
		TLS:      "required",
		Type:     "async",
		Channels: []string{"billing"},
	}

	got := replicaDatabaseConfig(server)

	if got.Host != "replica-host" {
		t.Errorf("Host = %q, want %q", got.Host, "replica-host")
	}
	if got.Port != 3308 {
		t.Errorf("Port = %d, want %d", got.Port, 3308)
	}
	if got.User != "monitor" {
		t.Errorf("User = %q, want %q", got.User, "monitor")
	}
	if got.Password != "s3cret" {
		t.Errorf("Password = %q, want %q", got.Password, "s3cret")
	}
	if got.TLS != "required" {
		t.Errorf("TLS = %q, want %q", got.TLS, "required")
	}

	dsn := BuildDSN(got)
	if !contains(dsn, "tls=true") {
		t.Errorf("BuildDSN(replicaDatabaseConfig(...)) = %q, should carry TLS required as %q", dsn, "tls=true")
	}
	if !contains(dsn, "replica-host:3308") {
		t.Errorf("BuildDSN(replicaDatabaseConfig(...)) = %q, should address %q", dsn, "replica-host:3308")
	}
}

// TestManagerConnect_ReplicationDisabled_LeavesFleetEmpty proves the disabled
// path never populates the fleet AND that Connect's opening
// closeExistingConnections() resets a fleet left over from a previous Connect.
// A stale handle is seeded first so the assertion cannot pass vacuously.
func TestManagerConnect_ReplicationDisabled_LeavesFleetEmpty(t *testing.T) {
	cfg := &config.Config{
		// Port 1 is unbound: Connect fails at the source, well before any
		// replica would be dialed.
		Source:      config.DatabaseConfig{Host: "127.0.0.1", Port: 1, User: "u", Password: "p", Database: "d"},
		Destination: config.DatabaseConfig{Host: "127.0.0.1", Port: 1, User: "u", Password: "p", Database: "d"},
		Replication: config.ReplicationConfig{Enabled: false},
	}

	manager := NewManager(cfg)
	manager.Replicas = []*sql.DB{openLazyHandle(t), openLazyHandle(t)}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // keep connectWithRetry's backoff from sleeping through 3 retries

	if err := manager.Connect(ctx); err == nil {
		t.Fatal("Connect() to an unbound port returned nil error")
	}

	if manager.Replicas != nil {
		t.Errorf("Replicas = %d entries, want nil when replication is disabled", len(manager.Replicas))
	}
}

// TestManagerClose_PopulatedFleet proves Close() closes every fleet member,
// nils the slice, and is idempotent.
func TestManagerClose_PopulatedFleet(t *testing.T) {
	cfg := &config.Config{
		Source:      config.DatabaseConfig{Host: "localhost"},
		Destination: config.DatabaseConfig{Host: "archive"},
		Replication: config.ReplicationConfig{Enabled: true},
	}

	manager := NewManager(cfg)
	first, second := openLazyHandle(t), openLazyHandle(t)
	manager.Replicas = []*sql.DB{first, second}

	if err := manager.Close(); err != nil {
		t.Fatalf("Close() with a populated fleet returned error: %v", err)
	}
	if manager.Replicas != nil {
		t.Errorf("Replicas = %d entries after Close(), want nil", len(manager.Replicas))
	}

	// Every member is genuinely closed, not merely dropped from the slice.
	for i, db := range []*sql.DB{first, second} {
		err := db.PingContext(context.Background())
		if err == nil || !contains(err.Error(), "database is closed") {
			t.Errorf("Replicas[%d] after Close(): Ping error = %v, want a closed-database error", i, err)
		}
	}

	// Idempotent: the second Close() on the now-nil fleet returns nil.
	if err := manager.Close(); err != nil {
		t.Errorf("second Close() returned error: %v", err)
	}
}

// TestManagerReplicaAddr covers both branches of the fleet-member naming
// helper: the config-mapped address, and the fallback used when the index has
// no matching server entry (or the manager carries no config at all).
func TestManagerReplicaAddr(t *testing.T) {
	cfg := &config.Config{
		Replication: config.ReplicationConfig{
			Enabled: true,
			Servers: []config.ReplicationServerConfig{
				{Host: "replica-a", Port: 3306, User: "monitor", TLS: "disable", Type: "async"},
				{Host: "2001:db8::1", Port: 3308, User: "monitor", TLS: "disable", Type: "async"},
			},
		},
	}

	t.Run("config-mapped address", func(t *testing.T) {
		m := NewManager(cfg)
		if got, want := m.replicaAddr(0), "replica-a:3306"; got != want {
			t.Errorf("replicaAddr(0) = %q, want %q", got, want)
		}
		// IPv6 arrives bracketed via net.JoinHostPort.
		if got, want := m.replicaAddr(1), "[2001:db8::1]:3308"; got != want {
			t.Errorf("replicaAddr(1) = %q, want %q", got, want)
		}
	})

	t.Run("index beyond the configured servers", func(t *testing.T) {
		m := NewManager(cfg)
		if got, want := m.replicaAddr(2), "#2"; got != want {
			t.Errorf("replicaAddr(2) = %q, want %q", got, want)
		}
	})

	t.Run("manager without config", func(t *testing.T) {
		m := &Manager{}
		if got, want := m.replicaAddr(0), "#0"; got != want {
			t.Errorf("replicaAddr(0) with no config = %q, want %q", got, want)
		}
	})
}

// openLazyHandle returns a real *sql.DB that has never dialed anything —
// sql.Open does not connect — so fleet lifecycle can be tested without a server.
func openLazyHandle(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("mysql", BuildDSN(&config.DatabaseConfig{
		Host: "127.0.0.1", Port: 1, User: "u", Password: "p", Database: "d",
	}))
	if err != nil {
		t.Fatalf("sql.Open: %v", err)
	}
	return db
}

// Helper function
func contains(s, substr string) bool {
	return len(s) >= len(substr) && (s == substr || len(s) > len(substr) && (s[:len(substr)] == substr || s[len(s)-len(substr):] == substr || containsSubstring(s, substr)))
}

func containsSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}

// ---------------------------------------------------------------------------
// Source/destination identity (issue #13)
// ---------------------------------------------------------------------------

const (
	identityTestUUIDA = "0b4a15c5-a8f2-11f1-b13a-7a3eaef47bfa"
	identityTestUUIDB = "0b4cb2c2-a8f2-11f1-bac2-e677d186e916"
)

// identityProbeRows builds the one-row result serverIdentityProbe returns.
// schema is interface{} so a test can hand in nil for SQL NULL.
func identityProbeRows(uuid string, schema interface{}, host string, port int) *sqlmock.Rows {
	return sqlmock.NewRows([]string{"@@GLOBAL.server_uuid", "DATABASE()", "@@GLOBAL.hostname", "@@GLOBAL.port"}).
		AddRow(uuid, schema, host, port)
}

func TestReadServerIdentity(t *testing.T) {
	t.Run("parses the probe row", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		mock.ExpectQuery("server_uuid").
			WillReturnRows(identityProbeRows(identityTestUUIDA, "app", "db1.local", 3306))

		got, err := ReadServerIdentity(context.Background(), db)
		if err != nil {
			t.Fatalf("ReadServerIdentity: %v", err)
		}
		want := ServerIdentity{ServerUUID: identityTestUUIDA, Schema: "app", Hostname: "db1.local", Port: 3306}
		if got != want {
			t.Fatalf("ReadServerIdentity = %+v, want %+v", got, want)
		}
		if err := mock.ExpectationsWereMet(); err != nil {
			t.Fatal(err)
		}
	})

	// The DSN always selects a schema, so a NULL or empty DATABASE() means a
	// proxy or server rewrote the session. Comparing an empty schema would make
	// two unrelated schemas look equal — refuse instead.
	for _, tc := range []struct {
		name   string
		schema interface{}
	}{
		{name: "NULL schema fails closed", schema: nil},
		{name: "empty schema fails closed", schema: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			mock.ExpectQuery("server_uuid").
				WillReturnRows(identityProbeRows(identityTestUUIDA, tc.schema, "db1.local", 3306))

			_, err = ReadServerIdentity(context.Background(), db)
			if err == nil || !contains(err.Error(), "no selected schema") {
				t.Fatalf("expected the no-selected-schema refusal, got %v", err)
			}
		})
	}

	t.Run("query failure is wrapped and attributed", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = db.Close() }()
		sentinel := errors.New("boom")
		mock.ExpectQuery("server_uuid").WillReturnError(sentinel)

		_, err = ReadServerIdentity(context.Background(), db)
		if !errors.Is(err, sentinel) || !contains(err.Error(), "identity probe failed") {
			t.Fatalf("expected a wrapped, attributed probe failure, got %v", err)
		}
	})
}

// Each row is the witness for one mutation of the predicate (spec §5): the
// fold, the uuid term, the schema term. A mutation that drops one term still
// refuses identical endpoints, so only the acceptance rows can see it.
func TestSameDatabase(t *testing.T) {
	id := func(uuid, schema string) ServerIdentity { return ServerIdentity{ServerUUID: uuid, Schema: schema} }
	cases := []struct {
		name string
		a, b ServerIdentity
		want bool
	}{
		{name: "same server, same schema", a: id(identityTestUUIDA, "app"), b: id(identityTestUUIDA, "app"), want: true},
		{name: "same server, schema differs only in letter case (fold)", a: id(identityTestUUIDA, "app"), b: id(identityTestUUIDA, "App"), want: true},
		{name: "different servers, same schema name (uuid term)", a: id(identityTestUUIDA, "app"), b: id(identityTestUUIDB, "app"), want: false},
		{name: "same server, different schema (schema term)", a: id(identityTestUUIDA, "app"), b: id(identityTestUUIDA, "app_archive"), want: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := sameDatabase(tc.a, tc.b); got != tc.want {
				t.Fatalf("sameDatabase(%+v, %+v) = %v, want %v", tc.a, tc.b, got, tc.want)
			}
		})
	}
}

func TestSameDatabaseErrorNamesBothSidesAndTheRemedies(t *testing.T) {
	err := &SameDatabaseError{
		Source:      ServerIdentity{ServerUUID: identityTestUUIDA, Schema: "App", Hostname: "db1.local", Port: 3306},
		Destination: ServerIdentity{ServerUUID: identityTestUUIDA, Schema: "app", Hostname: "db1.local", Port: 3306},
	}
	for _, want := range []string{
		"SRC_DEST_IDENTITY_CHECK",
		identityTestUUIDA,
		"source schema=App at db1.local:3306",
		"destination schema=app at db1.local:3306",
		"letter case",
		"auto.cnf",
		"README_LIMITATIONS.md",
	} {
		if !contains(err.Error(), want) {
			t.Errorf("SameDatabaseError.Error() lacks %q:\n%s", want, err.Error())
		}
	}
}

func TestAssertDistinctDatabases(t *testing.T) {
	newPool := func(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
		t.Helper()
		db, mock, err := sqlmock.New()
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db, mock
	}

	t.Run("refuses identical identities with the typed error", func(t *testing.T) {
		src, srcMock := newPool(t)
		dst, dstMock := newPool(t)
		srcMock.ExpectQuery("server_uuid").WillReturnRows(identityProbeRows(identityTestUUIDA, "app", "db1.local", 3306))
		dstMock.ExpectQuery("server_uuid").WillReturnRows(identityProbeRows(identityTestUUIDA, "app", "db1.local", 3306))

		err := assertDistinctDatabases(context.Background(), src, dst)
		var same *SameDatabaseError
		if !errors.As(err, &same) {
			t.Fatalf("expected *SameDatabaseError, got %v", err)
		}
		if same.Source.Schema != "app" || same.Destination.Schema != "app" {
			t.Fatalf("error carries the wrong identities: %+v", same)
		}
	})

	t.Run("accepts different servers", func(t *testing.T) {
		src, srcMock := newPool(t)
		dst, dstMock := newPool(t)
		srcMock.ExpectQuery("server_uuid").WillReturnRows(identityProbeRows(identityTestUUIDA, "app", "db1.local", 3306))
		dstMock.ExpectQuery("server_uuid").WillReturnRows(identityProbeRows(identityTestUUIDB, "app", "db2.local", 3306))

		if err := assertDistinctDatabases(context.Background(), src, dst); err != nil {
			t.Fatalf("expected acceptance, got %v", err)
		}
	})

	t.Run("source probe failure is attributed and inspectable", func(t *testing.T) {
		src, srcMock := newPool(t)
		dst, _ := newPool(t)
		sentinel := errors.New("boom")
		srcMock.ExpectQuery("server_uuid").WillReturnError(sentinel)

		err := assertDistinctDatabases(context.Background(), src, dst)
		if !errors.Is(err, sentinel) || !contains(err.Error(), "source identity check failed") {
			t.Fatalf("expected a source-attributed wrapped failure, got %v", err)
		}
	})

	t.Run("destination probe failure is attributed and inspectable", func(t *testing.T) {
		src, srcMock := newPool(t)
		dst, dstMock := newPool(t)
		srcMock.ExpectQuery("server_uuid").WillReturnRows(identityProbeRows(identityTestUUIDA, "app", "db1.local", 3306))
		sentinel := errors.New("boom")
		dstMock.ExpectQuery("server_uuid").WillReturnError(sentinel)

		err := assertDistinctDatabases(context.Background(), src, dst)
		if !errors.Is(err, sentinel) || !contains(err.Error(), "destination identity check failed") {
			t.Fatalf("expected a destination-attributed wrapped failure, got %v", err)
		}
	})
}

func TestBuildDSNDiagnosticInitialization(t *testing.T) {
	dsn, err := mysql.ParseDSN(BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"}))
	if err != nil {
		t.Fatal(err)
	}
	if dsn.Params["sql_notes"] != "1" || dsn.Params["sql_mode"] != autoZeroMode("@@SESSION.sql_mode") {
		t.Fatalf("diagnostic DSN initialization missing or auto-zero expression changed: %#v", dsn.Params)
	}
}

// TestBuildDSNReadsTheServersPacket (M7c-F1): the driver reads each server's
// max_allowed_packet at connect (MaxAllowedPacket 0) instead of assuming its own 64 MiB.
// Against a smaller server it would otherwise put values inline that the server's limit
// cannot hold, and the server drops the connection over the INSERT; with the server's value
// the driver sends them as long data and the INSERT fits.
func TestBuildDSNReadsTheServersPacket(t *testing.T) {
	dsn, err := mysql.ParseDSN(BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"}))
	if err != nil {
		t.Fatal(err)
	}
	if dsn.MaxAllowedPacket != 0 {
		t.Fatalf("DSN MaxAllowedPacket = %d, want 0 (read the server's max_allowed_packet at connect)", dsn.MaxAllowedPacket)
	}
}

// TestBuildDSNPinsSelectLimit (beta audit A1): a server's global sql_select_limit must not
// reach a session. Every read without its own LIMIT — the library's column lists, discovery,
// copy, verification — would return at most that many rows, silently.
func TestBuildDSNPinsSelectLimit(t *testing.T) {
	dsn, err := mysql.ParseDSN(BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := dsn.Params["sql_select_limit"]; got != "18446744073709551615" {
		t.Fatalf("DSN sql_select_limit = %q, want 18446744073709551615 (the server's maximum: no limit)", got)
	}
}

// TestBuildDSNPinsAutocommit (M7c F1): every session commits each statement on its own,
// whatever the server's global autocommit. Tracking writes outside a transaction rely on
// it: under a global autocommit=0 they would never commit and would hold their locks.
func TestBuildDSNPinsAutocommit(t *testing.T) {
	dsn, err := mysql.ParseDSN(BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"}))
	if err != nil {
		t.Fatal(err)
	}
	if got := dsn.Params["autocommit"]; got != "1" {
		t.Fatalf("DSN autocommit = %q, want \"1\" (params %#v)", got, dsn.Params)
	}
}

// TestBuildDSNPinsWaitTimeout (M7c-2 P4): every session keeps at least 8 h of idle time, so
// a server whose wait_timeout is shorter than the lock keep-alive's 30 s does not close the
// job lock's dedicated session (which releases GET_LOCK while the run goes on deleting), nor
// a source session pinned through a lag wait. It never lowers the server's own value.
// MySQL takes this expression only in the CAST form (1232 for GREATEST and IF alone,
// M7c-2 probe PR-8).
func TestBuildDSNPinsWaitTimeout(t *testing.T) {
	dsn, err := mysql.ParseDSN(BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"}))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := dsn.Params["wait_timeout"], "CAST(GREATEST(@@GLOBAL.wait_timeout, 28800) AS UNSIGNED)"; got != want {
		t.Fatalf("DSN wait_timeout = %q, want %q (params %#v)", got, want, dsn.Params)
	}
}

// TestBuildDSNPinsCharset (CHS-1): every value is read and bound through the session's
// character set, so every session is utf8mb4 / utf8mb4_general_ci. The driver sets it with
// SET NAMES after authentication, so after any init_connect.
func TestBuildDSNPinsCharset(t *testing.T) {
	raw := BuildDSN(&config.DatabaseConfig{Host: "localhost", Port: 3306, User: "test", Database: "test", TLS: "disable"})
	dsn, err := mysql.ParseDSN(raw)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(raw, "charset=utf8mb4&") && !strings.HasSuffix(raw, "charset=utf8mb4") {
		t.Errorf("DSN %q does not set charset=utf8mb4", raw)
	}
	if dsn.Collation != "utf8mb4_general_ci" {
		t.Errorf("DSN collation = %q, want utf8mb4_general_ci, the handshake's own (45)", dsn.Collation)
	}
}

// credentialPairUser and credentialPairPassword are a user and a password that a DSN cannot carry as written: the
// driver splits the user at its first ':', and the password holds every DSN delimiter (LGP-1, spec §2, §3.4).
const (
	credentialPairUser     = "team:reader"
	credentialPairPassword = `p@ss/w:rd?x=y\z`
)

// TestDSNConfigKeepsUserAndPassword: a pool's driver configuration holds the user and the password as configured,
// although they pass through a DSN on the way.
func TestDSNConfigKeepsUserAndPassword(t *testing.T) {
	cfg := &config.DatabaseConfig{Host: "127.0.0.1", Port: 3306, User: credentialPairUser,
		Password: credentialPairPassword, Database: "db", TLS: "disable"}
	mc, err := dsnConfig(cfg, nil)
	if err != nil {
		t.Fatalf("dsnConfig() error = %v", err)
	}
	if mc.User != credentialPairUser || mc.Passwd != credentialPairPassword {
		t.Errorf("dsnConfig() user = %q, password = %q; want %q, %q", mc.User, mc.Passwd, credentialPairUser,
			credentialPairPassword)
	}
}

// TestPoolConnectorKeepsUserAndPassword: the user and the password reach the driver's connector as configured, with
// and without the warnings wrapper. A BeforeConnect callback records them and returns a sentinel, so nothing dials:
// the address is numeric loopback and the context is already canceled, in case the callback were lost.
func TestPoolConnectorKeepsUserAndPassword(t *testing.T) {
	sentinel := errors.New("recorded; no connection")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, reads := range []bool{false, true} {
		cfg := &config.DatabaseConfig{Host: "127.0.0.1", Port: 1, User: credentialPairUser,
			Password: credentialPairPassword, Database: "db", TLS: "disable"}
		mc, err := dsnConfig(cfg, nil)
		if err != nil {
			t.Fatalf("dsnConfig() error = %v", err)
		}
		var user, password string
		recorded := false
		if err := mc.Apply(mysql.BeforeConnect(func(_ context.Context, c *mysql.Config) error {
			user, password, recorded = c.User, c.Passwd, true
			return sentinel
		})); err != nil {
			t.Fatal(err)
		}
		connector, err := poolConnector(mc, "127.0.0.1:1", EndpointSource, reads)
		if err != nil {
			t.Fatalf("poolConnector(readsWarnings=%v) error = %v", reads, err)
		}
		conn, err := connector.Connect(ctx)
		if conn != nil {
			_ = conn.Close()
		}
		if !errors.Is(err, sentinel) {
			t.Errorf("readsWarnings=%v: Connect() error = %v, want the callback's sentinel", reads, err)
		}
		if !recorded || user != credentialPairUser || password != credentialPairPassword {
			t.Errorf("readsWarnings=%v: the connector got user %q, password %q (recorded %v); want %q, %q",
				reads, user, password, recorded, credentialPairUser, credentialPairPassword)
		}
	}
}
