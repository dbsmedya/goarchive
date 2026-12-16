package engine

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"strings"
	"time"

	"github.com/dbsmedya/dbsgomysql/pkg/sqlutil"

	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
)

// INSERT diagnostics, kept from 2.x (spec §7.4, §9). After every INSERT the engine reads the
// statement's conditions on the same transaction and refuses any it cannot prove harmless.
// 3.0 has no INSERT IGNORE (decision 8), so a duplicate is an error, never a condition, and
// conversions (1264, 1265, 1292, 1366) are accepted only under verification: none, which
// the operator chose knowing nothing compares the values (spec §3).

const diagnosticCountSQL = "SHOW COUNT(*) WARNINGS"
const diagnosticDetailsSQL = "SHOW WARNINGS"
const diagnosticSessionSQL = "SELECT @@SESSION.max_error_count, @@SESSION.sql_notes, @@SESSION.sql_mode, @@SESSION.max_allowed_packet"

type insertDiagnostic struct {
	Level   string
	Code    uint16
	Message string
}

type diagnosticKey struct {
	Level string
	Code  uint16
}

type insertDiagnostics struct {
	Rows            int // rows in this INSERT after all splits
	Count, Retained uint64
	ByKind          map[diagnosticKey]uint64
	Preview         []insertDiagnostic
}

type diagnosticSession struct {
	MaxErrorCount int
	SQLNotes      bool
	SQLMode       string
	// MaxAllowedPacket is the copy writer's max_allowed_packet, which the driver read when it connected: the most it
	// sends in one packet on this connection, and what the copy sizes its INSERTs by (L2).
	MaxAllowedPacket uint64
}

// insertDiagnosticError is INSERT_DIAGNOSTIC_REJECTED (a condition the policy refuses) or
// INSERT_DIAGNOSTICS_UNPROVEN (the conditions could not be read completely).
type insertDiagnosticError struct {
	Identifier, Table, Reason string
	Count, Retained           uint64
	Rows                      int // only for an incomplete list
	Preview                   []insertDiagnostic
	Cause                     error
}

func (e *insertDiagnosticError) Error() string {
	message := fmt.Sprintf("%s: table=%s count=%d retained=%d", e.Identifier, e.Table, e.Count, e.Retained)
	if e.Rows > 0 {
		message += fmt.Sprintf(" rows=%d", e.Rows)
	}
	message += ": " + e.Reason
	if e.Identifier == "INSERT_DIAGNOSTIC_REJECTED" {
		message += fmt.Sprintf("; diagnostics=%v", e.Preview)
	}
	if e.Cause != nil {
		message += ": " + e.Cause.Error()
	}
	return message
}

func (e *insertDiagnosticError) Unwrap() error { return e.Cause }

type diagnosticQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// readDiagnosticSession reads the destination session's diagnostic capacity once per copy, and
// its max_allowed_packet, in the same statement. Without sql_notes a note would go unseen, so it
// must be on.
func readDiagnosticSession(ctx context.Context, conn *sql.Conn) (diagnosticSession, error) {
	var s diagnosticSession
	fail := func(reason string, cause error) (diagnosticSession, error) {
		return s, &insertDiagnosticError{Identifier: "INSERT_DIAGNOSTICS_UNPROVEN", Reason: reason, Cause: cause}
	}
	if err := conn.QueryRowContext(ctx, diagnosticSessionSQL).Scan(&s.MaxErrorCount, &s.SQLNotes, &s.SQLMode, &s.MaxAllowedPacket); err != nil {
		return fail("diagnostic session unavailable", err)
	}
	if s.MaxErrorCount < 0 || s.MaxErrorCount > 65535 {
		return fail("diagnostic session unavailable: capacity out of range", nil)
	}
	if s.MaxAllowedPacket == 0 {
		return fail("diagnostic session unavailable: max_allowed_packet is 0", nil)
	}
	if !s.SQLNotes {
		return fail("sql_notes must be 1", nil)
	}
	return s, nil
}

func diagnosticPreview(message string) string {
	message = strings.NewReplacer("\r", " ", "\n", " ", "\t", " ").Replace(message)
	if len(message) > 240 {
		message = strings.ToValidUTF8(message[:240], "")
	}
	return message
}

// collectInsertDiagnostics reads the conditions of the statement q just ran.
func collectInsertDiagnostics(ctx context.Context, q diagnosticQueryer, table string) (insertDiagnostics, error) {
	d := insertDiagnostics{ByKind: map[diagnosticKey]uint64{}}
	fail := func(reason string, cause error) (insertDiagnostics, error) {
		return d, &insertDiagnosticError{Identifier: "INSERT_DIAGNOSTICS_UNPROVEN", Table: table, Reason: reason, Count: d.Count, Retained: d.Retained, Cause: cause}
	}
	if err := q.QueryRowContext(ctx, diagnosticCountSQL).Scan(&d.Count); err != nil {
		return fail("warning count unreadable", err)
	}
	if d.Count == 0 {
		return d, nil
	}
	rows, err := q.QueryContext(ctx, diagnosticDetailsSQL)
	if err != nil {
		return fail("warning details unreadable", err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var item insertDiagnostic
		if err := rows.Scan(&item.Level, &item.Code, &item.Message); err != nil {
			return fail("warning row unreadable", err)
		}
		d.Retained++
		d.ByKind[diagnosticKey{item.Level, item.Code}]++
		if len(d.Preview) < 5 {
			item.Message = diagnosticPreview(item.Message)
			d.Preview = append(d.Preview, item)
		}
	}
	if err := rows.Err(); err != nil {
		return fail("warning iteration failed", err)
	}
	if err := rows.Close(); err != nil {
		return fail("warning close failed", err)
	}
	return d, nil
}

func sortedDiagnosticKeys(m map[diagnosticKey]uint64) []diagnosticKey {
	keys := make([]diagnosticKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Code == keys[j].Code {
			return keys[i].Level < keys[j].Level
		}
		return keys[i].Code < keys[j].Code
	})
	return keys
}

// isConversion reports the conditions a strict INSERT can raise while still writing a
// changed value: out of range, truncated, incorrect value.
func isConversion(code uint16) bool {
	return code == 1264 || code == 1265 || code == 1292 || code == 1366
}

// classifyInsertDiagnostics returns the conversions accepted under verification: none, by
// code, or the error that fails the batch. Every condition is refused otherwise.
func classifyInsertDiagnostics(table string, v jobspec.Verification, d insertDiagnostics) (map[uint16]uint64, error) {
	reject := func(reason string) error {
		return &insertDiagnosticError{Identifier: "INSERT_DIAGNOSTIC_REJECTED", Table: table, Reason: reason, Count: d.Count, Retained: d.Retained, Preview: d.Preview}
	}
	unproven := func(reason string) *insertDiagnosticError {
		return &insertDiagnosticError{Identifier: "INSERT_DIAGNOSTICS_UNPROVEN", Table: table, Reason: reason, Count: d.Count, Retained: d.Retained}
	}
	var sum uint64
	for _, n := range d.ByKind {
		if n > ^uint64(0)-sum {
			return nil, unproven("diagnostic count overflow")
		}
		sum += n
	}
	if d.Count != d.Retained || sum != d.Retained {
		err := unproven("incomplete diagnostic list. Raising max_error_count can also enlarge the INSERT. " +
			"Rerun with batch_size at most the session's max_error_count divided by the most warnings one row can raise (rounded down), " +
			"or set the destination's global max_error_count for new sessions to at least batch_size times that maximum (limit 65535).")
		err.Rows = d.Rows
		return nil, err
	}
	accepted := map[uint16]uint64{}
	for _, k := range sortedDiagnosticKeys(d.ByKind) {
		if k.Level != "Warning" && k.Level != "Note" {
			return nil, reject("unexpected diagnostic level")
		}
		if v == jobspec.VerifyNone && isConversion(k.Code) {
			accepted[k.Code] += d.ByKind[k]
			continue
		}
		return nil, reject(fmt.Sprintf("condition %d is not allowed", k.Code))
	}
	return accepted, nil
}

// maxPlaceholders is MySQL's limit on the parameters of one prepared statement.
const maxPlaceholders = 65535

// insertRows caps the row count by the placeholder limit and any positive session max_error_count.
// One row can raise several warnings, so the copy still checks the list for completeness.
func insertRows(want, columns, maxErrorCount int) int {
	n := want
	if columns > 0 && n > maxPlaceholders/columns {
		n = maxPlaceholders / columns
	}
	if maxErrorCount > 0 && n > maxErrorCount {
		n = maxErrorCount
	}
	if n < 1 {
		n = 1
	}
	return n
}

// Copy INSERT sizing (L2). The driver (go-sql-driver/mysql v1.11.0, whose byte layout is v1.10.0's, unchanged by
// source comparison, DRV-1) sends an INSERT of k rows of M columns as a COM_STMT_PREPARE of its text, then a
// COM_STMT_EXECUTE of its p = k·M values, and refuses either packet when it is larger than the session's
// max_allowed_packet less one (ErrPktTooLarge; a refused PREPARE reads driver.ErrBadConn). A []byte or string value
// of at least max(that/(p+1), 64) bytes goes ahead of the EXECUTE as long data, in packets of its own, and adds
// nothing to it; the server refuses such a value larger than its packet (1105). Every other value is inline. So fewer
// rows can need a larger packet: their values pass the threshold and go inline. The planner keeps a group of rows
// that fits as one INSERT, and cuts one that does not into INSERTs that do.

// insertPacketBudget is what a piece of a cut group is sized to: the packet less a margin of half the packet up to
// 8 KiB, 4,096 bytes up to 64 KiB, and a sixteenth above.
func insertPacketBudget(packet uint64) uint64 {
	return packet - min(packet/2, max(packet/16, 4096))
}

// lenEncBytes is the length of n as a length-encoded integer, the prefix of a value's bytes.
func lenEncBytes(n uint64) uint64 {
	switch {
	case n < 251:
		return 1
	case n < 1<<16:
		return 3
	case n < 1<<24:
		return 4
	}
	return 9
}

// timeEncodedBytes is what the driver sends for t, its length prefix included: '0000-00-00' for the zero time,
// otherwise t in UTC (the DSN's loc) as its date, its time of day unless it is midnight, and its fraction without
// trailing zeros. The driver refuses a year outside 1 to 9999, before it sends anything.
func timeEncodedBytes(t time.Time) (uint64, error) {
	if t.IsZero() {
		return 11, nil
	}
	u := t.In(time.UTC)
	if y := u.Year(); y < 1 || y > 9999 {
		return 0, fmt.Errorf("year %d is not in the range [1, 9999]", y)
	}
	h, m, s := u.Clock()
	ns := u.Nanosecond()
	if h == 0 && m == 0 && s == 0 && ns == 0 {
		return 11, nil
	}
	if ns == 0 {
		return 20, nil
	}
	digits := uint64(9)
	for ; ns%10 == 0; ns /= 10 {
		digits--
	}
	return 21 + digits, nil
}

// insertValueWire is the inline bytes of one converted value in an EXECUTE: none for NULL, which is a bit of the
// bitmap; 8 for an integer or a float, 1 for a bool, and the length-prefixed bytes of a []byte or a string. A time
// counts at its encoded length when exact, otherwise at its 30-byte upper bound.
func insertValueWire(v any, exact bool) (uint64, error) {
	switch v := v.(type) {
	case nil:
		return 0, nil
	case int64, uint64, float64:
		return 8, nil
	case bool:
		return 1, nil
	case []byte:
		if v == nil {
			return 0, nil
		}
		return lenEncBytes(uint64(len(v))) + uint64(len(v)), nil
	case string:
		return lenEncBytes(uint64(len(v))) + uint64(len(v)), nil
	case time.Time:
		if !exact {
			return 30, nil
		}
		return timeEncodedBytes(v)
	}
	return 0, fmt.Errorf("cannot convert type: %T", v)
}

// streamed is the length of a value the driver may send as long data: a non-nil []byte or a string.
func streamed(v any) (uint64, bool) {
	switch v := v.(type) {
	case []byte:
		return uint64(len(v)), v != nil
	case string:
		return uint64(len(v)), true
	}
	return 0, false
}

// prepPayloadBytes is the COM_STMT_PREPARE of an INSERT of k rows into table: a command byte and insertSQL's text.
func prepPayloadBytes(table string, cols []string, k int) uint64 {
	head := uint64(1 + len("INSERT INTO ") + len(sqlutil.QuoteIdentifier(table)) + len(" (") + len(quotedColumnList(cols)) + len(") VALUES "))
	return head + uint64(k)*(3*uint64(len(cols))+2) - 2
}

// execOverheadBytes is a COM_STMT_EXECUTE of k rows of m columns before its values: the command, the statement's id,
// its flags and iteration count, the NULL bitmap, the bound flag and two type bytes for each of its p parameters.
func execOverheadBytes(k, m int) uint64 {
	p := uint64(k) * uint64(m)
	return 11 + (p+7)/8 + 2*p
}

// fitStatus is whether the driver can send an INSERT.
type fitStatus int

const (
	fitOK            fitStatus = iota // it can be sent
	fitOversize                       // its PREPARE or its EXECUTE is larger than the packet
	fitValueOversize                  // one of its values is larger than the packet
	fitEncodeErr                      // one of its values cannot be encoded
)

// fit is fitsActual's answer: the INSERT's PREPARE and EXECUTE bytes, and for fitValueOversize the largest such
// value's column and length, for fitEncodeErr the value's column and the error.
type fit struct {
	status     fitStatus
	prep, exec uint64
	column     int
	value      uint64
	err        error
}

// fitsActual is whether one INSERT of rows into table can be sent on a writer whose max_allowed_packet is writer, as
// the driver sends it: each value under the long-data threshold inline at its encoded length, each value at or above
// it as long data of at most writer bytes, and each packet at most writer-1 bytes.
func fitsActual(table string, cols []string, rows [][]any, writer uint64) fit {
	// Nothing fits a packet that cannot hold one byte (AR2-2); a writer of 0 would also wrap wireMax to the largest
	// uint64, and every INSERT would fit.
	if writer < 2 {
		return fit{status: fitOversize}
	}
	wireMax := writer - 1
	longData := max(wireMax/(uint64(len(rows))*uint64(len(cols))+1), 64)
	f := fit{prep: prepPayloadBytes(table, cols, len(rows)), exec: execOverheadBytes(len(rows), len(cols))}
	for _, row := range rows {
		for c, v := range row {
			if n, ok := streamed(v); ok && n >= longData {
				if n > writer && n > f.value {
					f.status, f.column, f.value = fitValueOversize, c, n
				}
				continue
			}
			w, err := insertValueWire(v, true)
			if err != nil {
				return fit{status: fitEncodeErr, column: c, err: err}
			}
			f.exec += w
		}
	}
	if f.status == fitOK && (f.prep > wireMax || f.exec > wireMax) {
		f.status = fitOversize
	}
	return f
}

// planInsertChunks is the INSERTs that carry one group of converted rows into table (L2), in order. writer is the
// copy writer's max_allowed_packet, the hard limit; baseline is the destination's as preflight read it, or 0 when
// preflight's policy was skipped. A group that fits the writer is one INSERT, as before L2, even inside the margin.
// Otherwise its rows are cut in order into pieces under the budget of the smaller packet, each sized as if every
// value went inline and a time took 30 bytes; a rest that fits the writer is kept whole; and when the last piece is a
// single row that does not fit, one row of the piece before it moves to it, if both then fit. A piece that cannot be
// sent refuses the group, before any INSERT of it: a value larger than the packet names its column, any other the
// table. No other boundaries are searched (L2-SPLIT, 3.2).
func planInsertChunks(table string, cols []string, rows [][]any, baseline, writer uint64) ([][][]any, error) {
	base := writer
	if baseline > 0 {
		base = min(baseline, writer)
	}
	budget := insertPacketBudget(base)
	cost := make([]uint64, len(rows))
	var total uint64
	for i, row := range rows {
		for c, v := range row {
			w, err := insertValueWire(v, false)
			if err != nil {
				return nil, encodeError(table, cols[c], err)
			}
			cost[i] += w
		}
		total += cost[i]
	}
	under := func(k int, bytes uint64) bool {
		return prepPayloadBytes(table, cols, k) <= budget && execOverheadBytes(k, len(cols))+bytes <= budget
	}
	refuse := func(f fit) error {
		switch f.status {
		case fitEncodeErr:
			return encodeError(table, cols[f.column], f.err)
		case fitValueOversize:
			return &PacketError{Table: table, Column: cols[f.column], Bytes: int(f.value)}
		}
		return &PacketError{Table: table}
	}
	if under(len(rows), total) {
		return [][][]any{rows}, nil
	}
	if f := fitsActual(table, cols, rows, writer); f.status == fitOK {
		return [][][]any{rows}, nil
	} else if f.status != fitOversize || len(rows) == 1 {
		return nil, refuse(f)
	}
	ends := []int{}
	for start := 0; start < len(rows); {
		if start > 0 && fitsActual(table, cols, rows[start:], writer).status == fitOK {
			ends = append(ends, len(rows))
			break
		}
		end, bytes := start+1, cost[start]
		for end < len(rows) && under(end-start+1, bytes+cost[end]) {
			bytes += cost[end]
			end++
		}
		ends = append(ends, end)
		start = end
	}
	if n := len(ends); n > 1 && ends[n-1]-ends[n-2] == 1 {
		from := 0
		if n > 2 {
			from = ends[n-3]
		}
		last := rows[ends[n-2]:]
		if ends[n-2]-from > 1 && fitsActual(table, cols, last, writer).status != fitOK &&
			fitsActual(table, cols, rows[from:ends[n-2]-1], writer).status == fitOK &&
			fitsActual(table, cols, rows[ends[n-2]-1:], writer).status == fitOK {
			ends[n-2]--
		}
	}
	pieces := make([][][]any, 0, len(ends))
	start := 0
	for _, end := range ends {
		if f := fitsActual(table, cols, rows[start:end], writer); f.status != fitOK {
			return nil, refuse(f)
		}
		pieces = append(pieces, rows[start:end])
		start = end
	}
	return pieces, nil
}

// encodeError is a value of table.column that cannot be sent.
func encodeError(table, column string, err error) error {
	return fmt.Errorf("engine: encode %s.%s: %w", table, column, err)
}

// normalizeRows converts every value of rows once, as the driver's converter does before it sends one
// (go-sql-driver/mysql v1.11.0, statement.go, unchanged from v1.10.0), so that the copy sizes and binds the same
// value and calls a driver.Valuer once. A value the driver could not send names its table and column, before any
// INSERT of rows. A row whose length is not the columns' is refused first (AR2-3): INSERT arguments are flattened
// across rows, so a short row and a long one could offset each other. The message prints no value.
func normalizeRows(table string, cols []string, rows [][]any) ([][]any, error) {
	out := make([][]any, len(rows))
	for i, row := range rows {
		if len(row) != len(cols) {
			return nil, fmt.Errorf("engine: a row of %s holds %d values for %d columns", table, len(row), len(cols))
		}
		out[i] = make([]any, len(row))
		for c, v := range row {
			nv, err := normalizeInsertValue(v)
			if err != nil {
				return nil, encodeError(table, cols[c], err)
			}
			out[i][c] = nv
		}
	}
	return out, nil
}

// normalizeInsertValue is v as the driver sends it: a value it takes as it is; a driver.Valuer's value; a pointer's
// target, nil for a nil pointer; and an integer, float, bool, byte slice or string of another type as int64, uint64,
// float64, bool, []byte or string. A nil []byte or json.RawMessage is NULL, as the driver sends it; a time is checked
// against the driver's years.
func normalizeInsertValue(v any) (any, error) {
	if nv, ok, err := normalizeBase(v); ok {
		return nv, err
	}
	if vr, ok := v.(driver.Valuer); ok {
		sv, err := callValuerValue(vr)
		if err != nil {
			return nil, err
		}
		switch sv.(type) {
		case nil, int64, uint64, float64, bool, string, []byte, time.Time:
			nv, _, err := normalizeBase(sv)
			return nv, err
		}
		return nil, fmt.Errorf("non-Value type %T returned from Value", sv)
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		return normalizeInsertValue(rv.Elem().Interface())
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return rv.Int(), nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return rv.Uint(), nil
	case reflect.Float32, reflect.Float64:
		return rv.Float(), nil
	case reflect.Bool:
		return rv.Bool(), nil
	case reflect.Slice:
		if rv.Type().Elem().Kind() != reflect.Uint8 {
			return nil, fmt.Errorf("unsupported type %T, a slice of %s", v, rv.Type().Elem().Kind())
		}
		if rv.IsNil() {
			return nil, nil
		}
		return rv.Bytes(), nil
	case reflect.String:
		return rv.String(), nil
	}
	return nil, fmt.Errorf("unsupported type %T, a %s", v, rv.Kind())
}

// normalizeBase converts a value of a type the driver sends as it is, and reports whether v is one.
func normalizeBase(v any) (any, bool, error) {
	switch v := v.(type) {
	case nil:
		return nil, true, nil
	case int64, uint64, float64, bool, string:
		return v, true, nil
	case []byte:
		if v == nil {
			return nil, true, nil
		}
		return v, true, nil
	case json.RawMessage:
		if v == nil {
			return nil, true, nil
		}
		return []byte(v), true, nil
	case time.Time:
		if _, err := timeEncodedBytes(v); err != nil {
			return nil, true, err
		}
		return v, true, nil
	}
	return nil, false, nil
}

var valuerType = reflect.TypeFor[driver.Valuer]()

// callValuerValue is vr.Value(), except that a nil pointer to a type whose Value has a value receiver is NULL, as
// database/sql and the driver treat it.
func callValuerValue(vr driver.Valuer) (driver.Value, error) {
	if rv := reflect.ValueOf(vr); rv.Kind() == reflect.Pointer && rv.IsNil() && rv.Type().Elem().Implements(valuerType) {
		return nil, nil
	}
	return vr.Value()
}
