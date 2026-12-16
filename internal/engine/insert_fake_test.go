package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"testing"
)

// insertDB is a fake destination for (*run).insert and the diagnostics it reads. Connections are numbered in the
// order they open, and every statement is recorded with its connection's number ("c2 exec"). The diagnostic session
// read (diagnosticSessionSQL, whatever its columns) is answered from session by expression. After the k-th INSERT the
// connection that ran it holds warnings[k], or the INSERT fails with fails[k]; a connection's held warnings answer
// SHOW COUNT(*) WARNINGS in full and SHOW WARNINGS up to the session's max_error_count.
type insertDB struct {
	mu       sync.Mutex
	opened   int
	events   []string
	inserts  []insertCall
	session  map[string]driver.Value
	warnings map[int][]insertDiagnostic
	fails    map[int]error
	held     map[int][]insertDiagnostic
}

// insertCall is one INSERT the fake ran: its connection, its text and its bound values, as the driver received them.
type insertCall struct {
	conn  int
	query string
	args  []driver.Value
}

// newInsertDB is a fake destination whose sessions have capacity for maxErrorCount conditions, sql_notes on and
// max_allowed_packet packet, and the pool on it.
func newInsertDB(t *testing.T, maxErrorCount int64, packet int64) (*insertDB, *sql.DB) {
	t.Helper()
	f := &insertDB{
		session: map[string]driver.Value{"@@SESSION.max_error_count": maxErrorCount, "@@SESSION.sql_notes": int64(1),
			"@@SESSION.sql_mode": "STRICT_TRANS_TABLES", "@@SESSION.max_allowed_packet": packet},
		warnings: map[int][]insertDiagnostic{}, fails: map[int]error{}, held: map[int][]insertDiagnostic{},
	}
	db := sql.OpenDB(f)
	t.Cleanup(func() { _ = db.Close() })
	return f, db
}

func (f *insertDB) record(conn int, what string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.events = append(f.events, fmt.Sprintf("c%d %s", conn, what))
}

// since returns the events recorded after the first n.
func (f *insertDB) since(n int) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.events[n:])
}

func (f *insertDB) Connect(context.Context) (driver.Conn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.opened++
	return &insertConn{f, f.opened}, nil
}

func (f *insertDB) Driver() driver.Driver { return insertDriver{} }

type insertDriver struct{}

func (insertDriver) Open(string) (driver.Conn, error) { return nil, errors.New("fake: opened by name") }

type insertConn struct {
	db *insertDB
	n  int
}

func (c *insertConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("fake: no prepared statements")
}
func (c *insertConn) Close() error              { return nil }
func (c *insertConn) Begin() (driver.Tx, error) { c.db.record(c.n, "begin"); return insertTx{c}, nil }

type insertTx struct{ c *insertConn }

func (t insertTx) Commit() error   { t.c.db.record(t.c.n, "commit"); return nil }
func (t insertTx) Rollback() error { t.c.db.record(t.c.n, "rollback"); return nil }

func (c *insertConn) ExecContext(_ context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	if !strings.HasPrefix(query, "INSERT INTO ") {
		c.db.record(c.n, "exec "+query)
		return driver.RowsAffected(0), nil
	}
	c.db.record(c.n, "exec")
	f := c.db
	f.mu.Lock()
	defer f.mu.Unlock()
	values := make([]driver.Value, len(args))
	for i, a := range args {
		values[i] = a.Value
	}
	k := len(f.inserts)
	f.inserts = append(f.inserts, insertCall{c.n, query, values})
	if err := f.fails[k]; err != nil {
		return nil, err
	}
	f.held[c.n] = f.warnings[k]
	return driver.RowsAffected(strings.Count(query, "), (") + 1), nil
}

func (c *insertConn) QueryContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	f := c.db
	switch {
	case strings.HasPrefix(query, "SELECT @@SESSION."):
		c.db.record(c.n, "session")
		exprs := strings.Split(strings.TrimPrefix(query, "SELECT "), ", ")
		row := make([]driver.Value, len(exprs))
		f.mu.Lock()
		for i, e := range exprs {
			v, ok := f.session[e]
			if !ok {
				f.mu.Unlock()
				return nil, fmt.Errorf("fake: no session value for %s", e)
			}
			row[i] = v
		}
		f.mu.Unlock()
		return &fakeQueryRows{cols: exprs, rows: [][]driver.Value{row}}, nil
	case query == diagnosticCountSQL:
		c.db.record(c.n, "count")
		f.mu.Lock()
		n := int64(len(f.held[c.n]))
		f.mu.Unlock()
		return &fakeQueryRows{cols: []string{"@@session.warning_count"}, rows: [][]driver.Value{{n}}}, nil
	case query == diagnosticDetailsSQL:
		c.db.record(c.n, "details")
		f.mu.Lock()
		limit := f.session["@@SESSION.max_error_count"].(int64)
		var rows [][]driver.Value
		for i, d := range f.held[c.n] {
			if int64(i) >= limit {
				break
			}
			rows = append(rows, []driver.Value{d.Level, int64(d.Code), d.Message})
		}
		f.mu.Unlock()
		return &fakeQueryRows{cols: []string{"Level", "Code", "Message"}, rows: rows}, nil
	}
	return nil, fmt.Errorf("fake: unexpected query %q", query)
}

type fakeQueryRows struct {
	cols []string
	rows [][]driver.Value
}

func (r *fakeQueryRows) Columns() []string { return r.cols }
func (r *fakeQueryRows) Close() error      { return nil }
func (r *fakeQueryRows) Next(dest []driver.Value) error {
	if len(r.rows) == 0 {
		return io.EOF
	}
	copy(dest, r.rows[0])
	r.rows = r.rows[1:]
	return nil
}
