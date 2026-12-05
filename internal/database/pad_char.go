package database

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"

	mysql "github.com/go-sql-driver/mysql"
)

// PAD_CHAR_TO_FULL_LENGTH makes MySQL return a CHAR value padded to its column's width, and GoArchive binds the
// returned bytes back as keys (PAD-1). A session keeps its server's setting: the pins add NO_AUTO_VALUE_ON_ZERO and
// nothing else (autoZeroMode). Preflight refuses a pair whose two data sessions differ, and a CHAR-keyed job when both
// have it; a pool keeps every one of its connections on the bit its first one had, so one read on any connection is
// the pool's.

const (
	padCharToken = "PAD_CHAR_TO_FULL_LENGTH"
	sqlModeProbe = "SELECT @@SESSION.sql_mode"
)

// PadCharOn reports whether mode, a session's sql_mode, has PAD_CHAR_TO_FULL_LENGTH among its comma-separated tokens,
// compared as the AUTO_INCREMENT zero check compares its own token: trimmed, case-insensitive.
func PadCharOn(mode string) bool {
	for _, token := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(token), padCharToken) {
			return true
		}
	}
	return false
}

// padCharRecord is one pool's PAD bit: unset until a connection has passed every check, then that connection's. The
// connector is a value, so the pool's one record is shared by reference; two pools at one address have two.
type padCharRecord struct {
	mu        sync.Mutex
	known, on bool
}

// admit claims the record for on when it is unset, in one step with the comparison, and reports whether on is the
// pool's bit.
func (r *padCharRecord) admit(on bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.known {
		r.known, r.on = true, on
		return true
	}
	return r.on == on
}

// PadCharSessionError refuses a new connection of a pool: its session's PAD bit, On, differs from the bit the pool's
// earlier connections had, or, with Cause set, the server refused the read of its sql_mode or answered it in the
// wrong shape. The connection was closed. The code is the pair check's: it is the same rule, broken later.
type PadCharSessionError struct {
	Addr  string
	On    bool
	Cause error
}

func (e *PadCharSessionError) Error() string {
	if e.Cause != nil {
		return fmt.Sprintf("PAD_CHAR_TO_FULL_LENGTH_CHECK: %s: cannot read the session's sql_mode: %v", e.Addr, e.Cause)
	}
	have, had := "off", "on"
	if e.On {
		have, had = "on", "off"
	}
	return fmt.Sprintf("PAD_CHAR_TO_FULL_LENGTH_CHECK: %s: a new connection has PAD_CHAR_TO_FULL_LENGTH %s, and this run's earlier "+
		"connections to the server had it %s. The server's sql_mode changed during the run, or a proxy sent the connection to a "+
		"server with another setting. The connection was closed and no job statement ran on it.", e.Addr, have, had)
}

func (e *PadCharSessionError) Unwrap() error { return e.Cause }

// readSessionPadChar reads the session's sql_mode on conn and reports its PAD bit. A server decision (a MySQL error, a
// result of the wrong shape) is named; any other failure is returned unnamed, as the other probes do, so it stays
// transient.
func readSessionPadChar(ctx context.Context, conn driver.Conn, addr string) (bool, error) {
	c, ok := conn.(sessionConn)
	if !ok {
		return false, &PadCharSessionError{Addr: addr, Cause: fmt.Errorf("%w: the driver connection (%T) cannot run the read", errProbeShape, conn)}
	}
	mode, err := readSQLMode(ctx, c)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) || errors.Is(err, errProbeShape) {
			return false, &PadCharSessionError{Addr: addr, Cause: err}
		}
		return false, fmt.Errorf("sql_mode probe on %s: %w", addr, err)
	}
	return PadCharOn(mode), nil
}

// readSQLMode runs the read. The text protocol returns the value as []byte; string is accepted too. A NULL, or any
// other shape, wraps errProbeShape.
func readSQLMode(ctx context.Context, c driver.QueryerContext) (string, error) {
	rows, err := c.QueryContext(ctx, sqlModeProbe, nil)
	if err != nil {
		return "", err
	}
	defer func() { _ = rows.Close() }()
	dest := make([]driver.Value, len(rows.Columns()))
	if len(dest) != 1 {
		return "", fmt.Errorf("%w: %s returned %d columns, want 1", errProbeShape, sqlModeProbe, len(dest))
	}
	if err := rows.Next(dest); err != nil {
		if errors.Is(err, io.EOF) {
			return "", fmt.Errorf("%w: %s returned no row", errProbeShape, sqlModeProbe)
		}
		return "", err
	}
	switch v := dest[0].(type) {
	case []byte:
		return string(v), nil
	case string:
		return v, nil
	case nil:
		return "", fmt.Errorf("%w: %s returned NULL", errProbeShape, sqlModeProbe)
	default:
		return "", fmt.Errorf("%w: %s returned %v (%T), want a string", errProbeShape, sqlModeProbe, v, v)
	}
}
