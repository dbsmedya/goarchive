//go:build integration

package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"testing"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
)

// sessionExecutionTime borrows a connection of db, reads its id and session max_execution_time,
// and retires it: the pool closes it, so the next borrow opens a replacement.
func sessionExecutionTime(t *testing.T, db *sql.DB) (id, ms int64) {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := conn.QueryRowContext(ctx, "SELECT CONNECTION_ID(), @@SESSION.max_execution_time").Scan(&id, &ms); err != nil {
		t.Fatal(err)
	}
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	return id, ms
}

// maxExecutionTimeRow is the environment-matrix row whose servers' global max_execution_time is
// 1000 ms (tests/envmatrix/rows.tsv). TestMatrixExecutionTimeRowDeclared (tests/harness) ties it to
// the row, so a rename of either fails make check rather than silently dropping the global check.
const maxExecutionTimeRow = "max_execution_time_1000"

// TestMySQLDataPoolExecutionTimes (MXE-1): the file's source.max_execution_time and
// destination.max_execution_time are the session values of their pools, on the first connection and
// on a replacement; a gate monitor's pool, pointed here at the destination's server, is pinned at
// 0. On the matrix row maxExecutionTimeRow the servers' global is 1000, so the monitor's 0 is
// the pin and not the server's default; on the estate the globals are whatever they are.
func TestMySQLDataPoolExecutionTimes(t *testing.T) {
	src, dst := estateDatabaseConfig(t, "TEST_SOURCE"), estateDatabaseConfig(t, "TEST_DEST")
	endpoint := func(c config.DatabaseConfig, ms int) string {
		return fmt.Sprintf("  host: %s\n  port: %d\n  user: %s\n  password: %q\n  database: %s\n  tls: disable\n  max_execution_time: %d\n",
			c.Host, c.Port, c.User, c.Password, c.Database, ms)
	}
	yaml := "source:\n" + endpoint(src, 2000) + "destination:\n" + endpoint(dst, 3000) +
		"replication:\n  enabled: true\n  seconds_behind_source_within: 10\n  check_interval: 5\n  cache_ttl: 15\n  servers:\n" +
		fmt.Sprintf("    - host: %s\n      port: %d\n      user: %s\n      password: %q\n      tls: disable\n", dst.Host, dst.Port, dst.User, dst.Password) +
		"jobs:\n  j:\n    job_type: purge\n    root_table: t\n    primary_key: id\n    where: \"1=1\"\n"
	doc, err := jobspec.Parse([]byte(yaml))
	if err != nil {
		t.Fatalf("Parse refused source 2000 and destination 3000: %v", err)
	}
	m := NewManager(doc.Shared)
	t.Cleanup(func() { _ = m.Close() })
	if err := m.Connect(context.Background()); err != nil {
		t.Fatal(err)
	}
	if row := os.Getenv("TEST_MATRIX_ROW"); row == maxExecutionTimeRow {
		var global int64
		if err := m.Replicas[0].QueryRowContext(context.Background(), "SELECT @@GLOBAL.max_execution_time").Scan(&global); err != nil {
			t.Fatal(err)
		}
		if global != 1000 {
			t.Fatalf("row %s: the monitor's server has a global max_execution_time of %d, want 1000: the row's setup did not apply", row, global)
		}
	}
	for _, p := range []struct {
		name string
		db   *sql.DB
		want int64
	}{{"source", m.Source, 2000}, {"destination", m.Destination, 3000}, {"monitor", m.Replicas[0], 0}} {
		first, ms := sessionExecutionTime(t, p.db)
		if ms != p.want {
			t.Errorf("the %s pool's session max_execution_time = %d, want %d", p.name, ms, p.want)
		}
		second, ms := sessionExecutionTime(t, p.db)
		if second == first {
			t.Errorf("the %s pool lent connection %d again after it was retired", p.name, first)
		}
		if ms != p.want {
			t.Errorf("the %s pool's replacement connection %d has max_execution_time = %d, want %d", p.name, second, ms, p.want)
		}
	}
}
