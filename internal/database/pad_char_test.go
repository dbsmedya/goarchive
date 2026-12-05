package database

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/config"
)

// The two sql_mode values the PAD tests give a session: the PAD bit off and on (PAD-1).
const (
	padOff = "STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO"
	padOn  = "PAD_CHAR_TO_FULL_LENGTH,STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO"
)

// padServers is a model connector whose connections are servers without the Group Replication plugin, each with the
// next of modes as its session's sql_mode.
func padServers(modes ...string) *modelConnector {
	var mu sync.Mutex
	next := 0
	return &modelConnector{make: func() driver.Conn {
		mu.Lock()
		defer mu.Unlock()
		s := newFenceServer("", "")
		s.sqlMode = modes[next%len(modes)]
		next++
		return s
	}}
}

// padRefusal requires err to be the PAD_CHAR_TO_FULL_LENGTH_CHECK refusal of a connection whose bit differs from its
// pool's: on is the new connection's bit.
func padRefusal(t *testing.T, err error, addr string, on bool) {
	t.Helper()
	have, had := "off", "on"
	if on {
		have, had = "on", "off"
	}
	want := "PAD_CHAR_TO_FULL_LENGTH_CHECK: " + addr + ": a new connection has PAD_CHAR_TO_FULL_LENGTH " + have +
		", and this run's earlier connections to the server had it " + had + ". The server's sql_mode changed during the run, " +
		"or a proxy sent the connection to a server with another setting. The connection was closed and no job statement ran on it."
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

// TestPadCharPoolAgreesOnEveryConnection (PAD-1, spec §4): a pool's first connection that passes every check records
// its session's PAD bit; a later connection with the other bit, a replacement after idle eviction included, is refused
// by name and closed and never reaches the pool, in either direction, and one with the same bit is handed out.
func TestPadCharPoolAgreesOnEveryConnection(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first string
		other string
		on    bool // the other connection's bit
	}{
		{"off, then on", padOff, padOn, true},
		{"on, then off", padOn, padOff, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inner := padServers(tc.first, tc.first, tc.other)
			db := sql.OpenDB(dataConnector(inner, "db1:3306"))
			db.SetMaxIdleConns(0) // every returned connection is closed, so each Conn opens a replacement
			t.Cleanup(func() { _ = db.Close() })
			ctx := context.Background()
			for i := range 2 {
				conn, err := db.Conn(ctx)
				if err != nil {
					t.Fatalf("connection %d with the pool's bit: %v", i+1, err)
				}
				_ = conn.Close()
			}
			conn, err := db.Conn(ctx)
			if conn != nil {
				_ = conn.Close()
			}
			padRefusal(t, err, "db1:3306", tc.on)
			if n := db.Stats().OpenConnections; n != 0 {
				t.Errorf("OpenConnections = %d after the refusal, want 0", n)
			}
			if got := len(inner.conns); got != 3 {
				t.Fatalf("%d connections opened, want 3", got)
			}
			if !serverOf(t, inner.conns[2]).wasClosed() {
				t.Error("the refused connection was left open")
			}
		})
	}
}

// TestPadCharFirstOpensMeet (spec §4): two first connections of one pool that are opened at the same time, and meet at
// the max_error_count read before either has passed its checks, both get the pool's one record: with equal bits both are
// handed out; with unequal bits exactly one is, the other is refused and closed, and the pool keeps the winner's bit.
func TestPadCharFirstOpensMeet(t *testing.T) {
	for _, tc := range []struct {
		name  string
		modes [2]string
	}{
		{"equal bits", [2]string{padOn, padOn}},
		{"unequal bits", [2]string{padOff, padOn}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var met sync.WaitGroup
			met.Add(2)
			var mu sync.Mutex
			made, later := 0, ""
			inner := &modelConnector{make: func() driver.Conn {
				mu.Lock()
				defer mu.Unlock()
				s := newFenceServer("", "")
				made++
				if made > 2 {
					s.sqlMode = later
					return s
				}
				// The first two wait for each other at their first statement, the max_error_count read.
				s.sqlMode = tc.modes[made-1]
				once := sync.Once{}
				s.onQuery = func(q string) {
					if strings.Contains(q, "max_error_count") {
						once.Do(func() { met.Done(); met.Wait() })
					}
				}
				return s
			}}
			c := dataConnector(inner, "db1:3306")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			type result struct {
				conn driver.Conn
				err  error
			}
			results := make(chan result, 2)
			for range 2 {
				go func() {
					conn, err := c.Connect(ctx)
					results <- result{conn, err}
				}()
			}
			var handed []driver.Conn
			var refused []error
			for range 2 {
				r := <-results
				if r.err != nil {
					refused = append(refused, r.err)
				} else {
					handed = append(handed, r.conn)
				}
			}
			if tc.modes[0] == tc.modes[1] {
				if len(refused) != 0 {
					t.Fatalf("equal bits: refused %v, want both handed out", refused)
				}
				return
			}
			if len(handed) != 1 || len(refused) != 1 {
				t.Fatalf("unequal bits: %d handed out and %d refused (%v), want one of each", len(handed), len(refused), refused)
			}
			winner := serverOf(t, handed[0])
			winnerOn := winner.sqlMode == padOn
			padRefusal(t, refused[0], "db1:3306", !winnerOn)
			for _, conn := range inner.conns {
				if s := serverOf(t, conn); s != winner && !s.wasClosed() {
					t.Error("the refused connection was left open")
				}
			}
			// The pool keeps the winner's bit: a third connection with it is handed out.
			mu.Lock()
			later = winner.sqlMode
			mu.Unlock()
			if _, err := c.Connect(ctx); err != nil {
				t.Errorf("a connection with the winner's bit: %v", err)
			}
		})
	}
}

// TestPadCharRefusedFirstAttemptClaimsNothing (spec §4): the claim comes after the failover fence, so a first connection
// that the fence refuses leaves the pool's record unset, and the next connection that passes every check sets it.
func TestPadCharRefusedFirstAttemptClaimsNothing(t *testing.T) {
	made := 0
	inner := &modelConnector{make: func() driver.Conn {
		made++
		switch made {
		case 1: // the fence refuses an unfamiliar value; the session has the bit on
			s := newFenceServer("ACTIVE", "SOMETHING_NEW")
			s.sqlMode = padOn
			return s
		case 2:
			s := newFenceServer("", "")
			s.sqlMode = padOff
			return s
		default:
			s := newFenceServer("", "")
			s.sqlMode = padOn
			return s
		}
	}}
	c := dataConnector(inner, "gr2:3306")
	ctx := context.Background()
	if _, err := c.Connect(ctx); err == nil || !strings.Contains(err.Error(), "GROUP_CONSISTENCY_CHECK") {
		t.Fatalf("the first Connect = %v, want the fence's refusal", err)
	}
	if _, err := c.Connect(ctx); err != nil {
		t.Fatalf("the second Connect, the first to pass every check, with the bit off: %v", err)
	}
	conn, err := c.Connect(ctx)
	if conn != nil {
		t.Errorf("a connection with the other bit was handed out: %T", conn)
	}
	padRefusal(t, err, "gr2:3306", true)
}

// TestPadCharReadFailures (spec §4): a read of the session's sql_mode that fails closes the connection and keeps its
// cause with the server's address, and publishes nothing to the pool's record. A server's refusal of the read, or a
// reply of the wrong shape, is the server's decision: named PAD_CHAR_TO_FULL_LENGTH_CHECK, and not retried when a pool
// opens. A transport failure or a cancellation stays unnamed, so the pool's retry and the caller's context decide.
func TestPadCharReadFailures(t *testing.T) {
	denied := &mysql.MySQLError{Number: 1142, Message: "SELECT command denied"}
	for _, tc := range []struct {
		name   string
		fail   func(s *fenceServer, cancel context.CancelFunc)
		named  bool
		cause  error // in the chain
		reason string
	}{
		{name: "the server refuses the read", named: true, cause: denied, reason: "1142",
			fail: func(s *fenceServer, _ context.CancelFunc) {
				s.failQuery = map[string]error{"@@SESSION.sql_mode": denied}
			}},
		{name: "a reply with no row", named: true, reason: "no row",
			fail: func(s *fenceServer, _ context.CancelFunc) {
				s.sqlModeRows = rowsOf([]string{"@@SESSION.sql_mode"}, nil)
			}},
		{name: "a reply of two columns", named: true, reason: "2 columns",
			fail: func(s *fenceServer, _ context.CancelFunc) {
				s.sqlModeRows = rowsOf([]string{"a", "b"}, [][]driver.Value{{[]byte("x"), []byte("y")}})
			}},
		{name: "a NULL", named: true, reason: "NULL",
			fail: func(s *fenceServer, _ context.CancelFunc) {
				s.sqlModeRows = rowsOf([]string{"@@SESSION.sql_mode"}, [][]driver.Value{{nil}})
			}},
		{name: "a transport failure", cause: driver.ErrBadConn,
			fail: func(s *fenceServer, _ context.CancelFunc) {
				s.failQuery = map[string]error{"@@SESSION.sql_mode": fmt.Errorf("read tcp: %w", driver.ErrBadConn)}
			}},
		{name: "a cancellation", cause: context.Canceled,
			fail: func(s *fenceServer, cancel context.CancelFunc) {
				s.onQuery = func(q string) {
					if strings.Contains(q, "@@SESSION.sql_mode") {
						cancel()
					}
				}
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			made := 0
			var failing *fenceServer
			inner := &modelConnector{make: func() driver.Conn {
				made++
				s := newFenceServer("", "")
				switch made {
				case 1:
					s.sqlMode = padOn
					tc.fail(s, cancel)
					failing = s
				case 2:
					s.sqlMode = padOff
				default:
					s.sqlMode = padOn
				}
				return s
			}}
			c := dataConnector(inner, "db2:3306")
			conn, err := c.Connect(ctx)
			if conn != nil || err == nil {
				t.Fatalf("Connect = %T, %v, want the read's failure", conn, err)
			}
			if !failing.wasClosed() {
				t.Error("the connection whose read failed was left open")
			}
			if !strings.Contains(err.Error(), "db2:3306") {
				t.Errorf("error = %v, want the server's address", err)
			}
			if tc.cause != nil && !errors.Is(err, tc.cause) {
				t.Errorf("error = %v, want its cause %v kept", err, tc.cause)
			}
			if named := strings.HasPrefix(err.Error(), "PAD_CHAR_TO_FULL_LENGTH_CHECK: db2:3306: "); named != tc.named {
				t.Errorf("error = %v: named = %v, want %v", err, named, tc.named)
			}
			if tc.reason != "" && !strings.Contains(err.Error(), tc.reason) {
				t.Errorf("error = %v, want it to say %q", err, tc.reason)
			}
			// Nothing was published: the next connection that passes every check sets the pool's bit, off here,
			// and one with the bit on is then refused.
			if _, err := c.Connect(context.Background()); err != nil {
				t.Fatalf("the next connection, bit off: %v", err)
			}
			_, err = c.Connect(context.Background())
			padRefusal(t, err, "db2:3306", true)
		})
	}
}

// TestPadCharOpenPoolClassification (spec §4): when a pool opens, a refused PAD read and a connection whose bit differs
// from the pool's are decisions, returned without a retry, as the other checks' refusals are; a transport failure of the
// read stays retryable.
func TestPadCharOpenPoolClassification(t *testing.T) {
	denied := &mysql.MySQLError{Number: 1142, Message: "SELECT command denied"}
	for _, tc := range []struct {
		name      string
		connector func() warningsConnector
		retryable bool
	}{
		{"the server refuses the read", func() warningsConnector {
			return dataConnector(&modelConnector{make: func() driver.Conn {
				s := newFenceServer("", "")
				s.failQuery = map[string]error{"@@SESSION.sql_mode": denied}
				return s
			}}, "db1:3306")
		}, false},
		{"a transport failure of the read", func() warningsConnector {
			return dataConnector(&modelConnector{make: func() driver.Conn {
				s := newFenceServer("", "")
				s.failQuery = map[string]error{"@@SESSION.sql_mode": fmt.Errorf("read tcp: %w", driver.ErrBadConn)}
				return s
			}}, "db1:3306")
		}, true},
		{"a connection whose bit differs from the pool's", func() warningsConnector {
			c := dataConnector(padServers(padOn, padOff), "db1:3306")
			if _, err := c.Connect(context.Background()); err != nil { // the pool's bit: on
				panic(err)
			}
			return c
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := openOn(context.Background(), tc.connector(), &config.DatabaseConfig{})
			if err == nil {
				t.Fatal("openOn accepted the pool")
			}
			if !strings.Contains(err.Error(), "db1:3306") || (!tc.retryable && !strings.HasPrefix(err.Error(), "PAD_CHAR_TO_FULL_LENGTH_CHECK: ")) {
				t.Errorf("error = %v, want the PAD read's failure on db1:3306", err)
			}
			if _, retry := errors.AsType[*retryableError](err); retry != tc.retryable {
				t.Errorf("%v: retryable = %v, want %v", err, retry, tc.retryable)
			}
		})
	}
}

// TestPadCharPoolsAreIndependent (controls, spec §3, §4): two pools, at one address even, keep a record each, so a source
// pool and a destination pool with different bits each hand out their own connections; and a replica pool is not
// wrapped in the connector that reads the bit, so its sessions are never read for it.
func TestPadCharPoolsAreIndependent(t *testing.T) {
	ctx := context.Background()
	on := dataConnector(padServers(padOn), "db1:3306")
	off := dataConnector(padServers(padOff), "db1:3306")
	for i := range 2 {
		if _, err := on.Connect(ctx); err != nil {
			t.Errorf("pool with the bit on, connection %d: %v", i+1, err)
		}
		if _, err := off.Connect(ctx); err != nil {
			t.Errorf("pool with the bit off, connection %d: %v", i+1, err)
		}
	}
	mc, err := dsnConfig(&config.DatabaseConfig{Host: "127.0.0.1", Port: 3308, User: "u"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	replica, err := poolConnector(mc, "127.0.0.1:3308", EndpointReplica, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, checked := replica.(warningsConnector); checked {
		t.Error("a replica pool is wrapped in the checking connector, which reads the PAD bit")
	}
}

// TestPadCharOn (PAD-1, spec §2): the bit is one of the sql_mode's comma-separated tokens, trimmed and compared without
// case, as the AUTO_INCREMENT zero check compares its own; a token that only contains the name is not it.
func TestPadCharOn(t *testing.T) {
	for mode, want := range map[string]bool{
		"":                        false,
		"PAD_CHAR_TO_FULL_LENGTH": true,
		padOn:                     true,
		padOff:                    false,
		"STRICT_TRANS_TABLES, pad_char_to_full_length ": true,
		"NO_PAD_CHAR_TO_FULL_LENGTH":                    false,
		"PAD_CHAR_TO_FULL_LENGTHS,ANSI":                 false,
		"PAD_CHAR":                                      false,
	} {
		if got := PadCharOn(mode); got != want {
			t.Errorf("PadCharOn(%q) = %v, want %v", mode, got, want)
		}
	}
}

// TestPadCharRecordStates (spec §4): a record is unset, then off or on; the first admission claims it, a later one
// with the same bit is admitted and one with the other bit is not, and a refusal leaves the claimed bit as it was.
func TestPadCharRecordStates(t *testing.T) {
	for _, first := range []bool{false, true} {
		var r padCharRecord
		if r.known {
			t.Fatal("a new record is set")
		}
		if !r.admit(first) || !r.known || r.on != first {
			t.Fatalf("the first admission of %v: known %v, on %v", first, r.known, r.on)
		}
		if !r.admit(first) {
			t.Errorf("a second connection with the pool's bit %v was refused", first)
		}
		if r.admit(!first) {
			t.Errorf("a connection with %v was admitted to a pool with %v", !first, first)
		}
		if r.on != first {
			t.Errorf("a refusal changed the pool's bit to %v", r.on)
		}
	}
}
