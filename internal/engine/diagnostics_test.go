package engine

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
	"github.com/dbsmedya/goarchive/v3/internal/types"
)

func diags(kinds map[diagnosticKey]uint64) insertDiagnostics {
	var n uint64
	for _, c := range kinds {
		n += c
	}
	return insertDiagnostics{Count: n, Retained: n, ByKind: kinds}
}

func TestClassifyInsertDiagnostics(t *testing.T) {
	conversion := map[diagnosticKey]uint64{{"Warning", 1265}: 2, {"Warning", 1366}: 1}
	for _, tc := range []struct {
		name   string
		v      jobspec.Verification
		d      insertDiagnostics
		want   string // "" accepted, else the identifier
		counts map[uint16]uint64
	}{
		{"none clean", jobspec.VerifyNone, diags(nil), "", map[uint16]uint64{}},
		{"none accepts conversions", jobspec.VerifyNone, diags(conversion), "", map[uint16]uint64{1265: 2, 1366: 1}},
		{"sha256 refuses a conversion", jobspec.VerifySHA256, diags(conversion), "INSERT_DIAGNOSTIC_REJECTED", nil},
		{"count refuses a conversion", jobspec.VerifyCount, diags(conversion), "INSERT_DIAGNOSTIC_REJECTED", nil},
		{"a duplicate warning is refused", jobspec.VerifyNone, diags(map[diagnosticKey]uint64{{"Warning", 1062}: 1}), "INSERT_DIAGNOSTIC_REJECTED", nil},
		{"another code is refused", jobspec.VerifyNone, diags(map[diagnosticKey]uint64{{"Note", 1287}: 1}), "INSERT_DIAGNOSTIC_REJECTED", nil},
		{"an error level is refused", jobspec.VerifyNone, diags(map[diagnosticKey]uint64{{"Error", 1265}: 1}), "INSERT_DIAGNOSTIC_REJECTED", nil},
		{"an incomplete list is unproven", jobspec.VerifyNone, insertDiagnostics{Count: 3, Retained: 2, ByKind: map[diagnosticKey]uint64{{"Warning", 1265}: 2}}, "INSERT_DIAGNOSTICS_UNPROVEN", nil},
	} {
		got, err := classifyInsertDiagnostics("t", tc.v, tc.d)
		var de *insertDiagnosticError
		switch {
		case tc.want == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.want == "":
			if len(got) != len(tc.counts) {
				t.Errorf("%s: accepted %v, want %v", tc.name, got, tc.counts)
			}
			for code, n := range tc.counts {
				if got[code] != n {
					t.Errorf("%s: accepted %v, want %v", tc.name, got, tc.counts)
				}
			}
		case !errors.As(err, &de) || de.Identifier != tc.want:
			t.Errorf("%s: err = %v, want %s", tc.name, err, tc.want)
		}
	}
}

func TestInsertRows(t *testing.T) {
	for _, tc := range []struct{ want, columns, maxErrors, rows int }{
		{1000, 10, 1024, 1000},
		{1000, 100, 0, 655}, // 65,535 placeholders
		{1000, 10, 64, 64},  // max_error_count caps the number of rows per INSERT
		{1, 70000, 1024, 1}, // never below one row
		{500, 0, 0, 500},
	} {
		if got := insertRows(tc.want, tc.columns, tc.maxErrors); got != tc.rows {
			t.Errorf("insertRows(%d, %d, %d) = %d, want %d", tc.want, tc.columns, tc.maxErrors, got, tc.rows)
		}
	}
}

// TestInsertDiagnosticsUseTransactionSession (M7a-F3): every INSERT's conditions are read on the transaction that ran
// it, right after it: a pool read would land on another connection, whose own conditions are not the statement's.
// The fake destination's connection 1 holds a 1264 from earlier work and waits idle in the pool, where a pool read
// would find it; connection 2 runs the copy transaction. At max_error_count 1 the two rows are two INSERTs: the
// first leaves no condition, the second one 1264, accepted under verification none. Green on arrival (the reads were
// always on the transaction); it guards the order and the connection as the copy INSERT is subdivided.
func TestInsertDiagnosticsUseTransactionSession(t *testing.T) {
	ctx := context.Background()
	fake, db := newInsertDB(t, 1, 4<<20)
	idle, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	writer, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = writer.Close() }()
	fake.held[1] = []insertDiagnostic{{"Warning", 1264, "Out of range value for column 'n' at row 1"}}
	if err := idle.Close(); err != nil { // back to the pool, idle
		t.Fatal(err)
	}
	session, err := readDiagnosticSession(ctx, writer)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := writer.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	fake.warnings[1] = []insertDiagnostic{{"Warning", 1264, "Out of range value for column 'n' at row 1"}}
	r := &run{log: logger.NewDefault(), typ: jobspec.Archive, cfg: Config{Destination: db, Verification: jobspec.VerifyNone},
		meta: map[string]types.ColumnMetadata{"r": {Names: []string{"id", "n"}}}}
	accepted := map[string]map[uint16]uint64{}
	mark := len(fake.since(0))
	if err := r.insert(ctx, tx, session, "r", [][]any{{int64(1), int64(5)}, {int64(2), int64(300)}}, accepted); err != nil {
		t.Fatalf("insert: %v", err)
	}
	if got, want := fake.since(mark), []string{"c2 exec", "c2 count", "c2 exec", "c2 count", "c2 details"}; !slices.Equal(got, want) {
		t.Errorf("statements = %v, want %v: each INSERT, then its count, and its details when there are any, on the transaction", got, want)
	}
	if got := accepted["r"][1264]; got != 1 || len(accepted) != 1 || len(accepted["r"]) != 1 {
		t.Errorf("accepted = %v, want r's one 1264", accepted)
	}
}

// L2: the copy sizes each INSERT by the bytes the driver sends and splits a group that does not fit the writer's
// max_allowed_packet. The byte counts below were measured with go-sql-driver/mysql v1.10.0 on 8.0.46, 8.4.13 and
// 9.7.4 (plan §1), and v1.11.0 builds the same packets (source comparison, DRV-1): a COM_STMT_PREPARE of
// 1+len(text), and a COM_STMT_EXECUTE of 11 + (p+7)/8 + 2p bytes for p parameters plus each inline value; a value of
// at least max(wireMax/(p+1), 64) bytes goes as long data instead.

// columnNames is n columns: id, then c1 … c(n-1).
func columnNames(n int) []string {
	cols := []string{"id"}
	for k := 1; k < n; k++ {
		cols = append(cols, "c"+strconv.Itoa(k))
	}
	return cols
}

// filled is n rows of an int64 key and values made by value(row, column).
func filled(n, values int, value func(row, col int) any) [][]any {
	rows := make([][]any, n)
	for i := range rows {
		rows[i] = []any{int64(i + 1)}
		for k := range values {
			rows[i] = append(rows[i], value(i, k))
		}
	}
	return rows
}

// bytesOf is a value of n bytes.
func bytesOf(n int) func(int, int) any {
	return func(int, int) any { return []byte(strings.Repeat("v", n)) }
}

func sizes(pieces [][][]any) []int {
	var out []int
	for _, p := range pieces {
		out = append(out, len(p))
	}
	return out
}

func TestInsertPacketBudget(t *testing.T) {
	for _, tc := range []struct{ packet, want uint64 }{
		{2048, 1024}, {4096, 2048}, {8192, 4096}, // half the packet up to 8 KiB
		{16384, 12288}, {65536, 61440}, // 4096 bytes up to 64 KiB
		{65552, 61455}, {4 << 20, 3932160}, // a sixteenth above
	} {
		if got := insertPacketBudget(tc.packet); got != tc.want {
			t.Errorf("insertPacketBudget(%d) = %d, want %d", tc.packet, got, tc.want)
		}
	}
}

func TestEncodedLengths(t *testing.T) {
	for _, tc := range []struct{ n, want uint64 }{
		{0, 1}, {250, 1}, {251, 3}, {65535, 3}, {65536, 4}, {16777215, 4}, {16777216, 9},
	} {
		if got := lenEncBytes(tc.n); got != tc.want {
			t.Errorf("lenEncBytes(%d) = %d, want %d", tc.n, got, tc.want)
		}
	}
	day := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		t    time.Time
		want uint64
	}{
		{time.Time{}, 11}, {day, 11}, {day.Add(time.Second), 20}, {day.Add(500 * time.Millisecond), 22},
		{day.Add(123456 * time.Microsecond), 27}, {day.Add(time.Nanosecond), 30},
		{time.Date(2026, 12, 5, 0, 0, 0, 0, time.FixedZone("x", 3600)), 20}, // 23:00 UTC the day before
	} {
		got, err := timeEncodedBytes(tc.t)
		if err != nil || got != tc.want {
			t.Errorf("timeEncodedBytes(%v) = %d, %v; want %d", tc.t, got, err, tc.want)
		}
	}
	for _, y := range []int{0, 10000} {
		if _, err := timeEncodedBytes(time.Date(y, 1, 2, 0, 0, 0, 0, time.UTC)); err == nil {
			t.Errorf("timeEncodedBytes in year %d: no error, want the driver's range", y)
		}
	}
	// The PREPARE is the statement's text and its command byte, escaped identifiers included.
	for _, tc := range []struct {
		table string
		cols  []string
	}{{"r", []string{"id"}}, {"we`ird", []string{"a`b", "c", "``"}}, {"t64", columnNames(64)}} {
		for _, k := range []int{1, 3, 1000} {
			if got, want := prepPayloadBytes(tc.table, tc.cols, k), uint64(1+len(insertSQL(tc.table, tc.cols, k))); got != want {
				t.Errorf("prepPayloadBytes(%q, %d cols, %d) = %d, want %d", tc.table, len(tc.cols), k, got, want)
			}
		}
	}
	if got := execOverheadBytes(2, 125); got != 543 {
		t.Errorf("execOverheadBytes(2, 125) = %d, want 543", got)
	}
}

// TestPlanInsertChunks: which INSERTs carry one group of rows. A group that fits the writer is kept whole, even
// inside the margin; one that does not is cut under the budget, keeping a tail that fits whole, with one row moved back
// when the last piece is a single row that does not fit; a piece that still cannot be sent refuses the group before
// any INSERT.
func TestPlanInsertChunks(t *testing.T) {
	const kib, mib = 1 << 10, 1 << 20
	inline63 := func(n int) [][]any { return filled(n, 63, bytesOf(63)) } // E1's shape: 64 columns
	blobs := func(n int) [][]any { return filled(n, 124, bytesOf(259)) }  // E2's: 125 columns
	for _, tc := range []struct {
		name             string
		cols             int
		rows             [][]any
		baseline, writer uint64
		want             []int // the pieces' rows; nil for a refusal
		refusal          PacketError
	}{
		// 4 MiB: 1,004 rows send 4,192,715 bytes, under the packet and over the budget: the group is kept. 1,023 send
		// 4,272,059: 941 rows fill the budget and the 82 left fit.
		{"4 MiB, 1004 rows inside the margin", 64, inline63(1004), 4 * mib, 4 * mib, []int{1004}, PacketError{}},
		{"4 MiB, 1023 rows", 64, inline63(1023), 4 * mib, 4 * mib, []int{941, 82}, PacketError{}},
		{"4 MiB, 1023 rows, no baseline", 64, inline63(1023), 0, 4 * mib, []int{941, 82}, PacketError{}},
		// The writer's packet is the hard limit and sets the long-data threshold, whatever the baseline: two rows of
		// 259-byte BLOBs stream them (559 bytes), one row sends them inline (32,773 bytes) and cannot be sent.
		{"32 KiB writer, 4 MiB baseline, two rows", 125, blobs(2), 4 * mib, 32 * kib, []int{2}, PacketError{}},
		{"32 KiB writer, no baseline, two rows", 125, blobs(2), 0, 32 * kib, []int{2}, PacketError{}},
		{"32 KiB writer, 4 MiB baseline, one row", 125, blobs(1), 4 * mib, 32 * kib, nil, PacketError{Table: "t"}},
		{"32 KiB writer, no baseline, one row", 125, blobs(1), 0, 32 * kib, nil, PacketError{Table: "t"}},
		// The recorded refusal (L2-SPLIT, 3.2): a 259-byte row and four 63-byte rows. The cut [1, 3, 1] leaves the
		// first row alone, inline and too large; [2, 3] would fit, but no boundary search runs.
		{"32 KiB mixed widths", 125, append(blobs(1), filled(4, 124, bytesOf(63))...), 0, 32 * kib, nil, PacketError{Table: "t"}},
		// The one-row rebalance: two narrow rows and a wide one at 8 KiB. [2, 1] leaves the wide row alone at 8,271
		// bytes; [1, 2] sends 1,897 and 6,907, the wide row's 64-byte values streamed.
		{"8 KiB rebalance", 125, append(filled(2, 124, bytesOf(12)), filled(1, 124, func(_, k int) any {
			if k < 74 {
				return []byte(strings.Repeat("w", 63))
			}
			return []byte(strings.Repeat("w", 64))
		})...), 0, 8 * kib, []int{1, 2}, PacketError{}},
		// A value larger than the packet fails whatever the split.
		{"5 MiB value at 4 MiB", 2, filled(2, 1, func(i, _ int) any { return []byte(strings.Repeat("b", 5*mib*i+1)) }),
			4 * mib, 4 * mib, nil, PacketError{Table: "t", Column: columnNames(2)[1], Bytes: 5*mib + 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cols := columnNames(tc.cols)
			pieces, err := planInsertChunks("t", cols, tc.rows, tc.baseline, tc.writer)
			if tc.want == nil {
				if pe, ok := errors.AsType[*PacketError](err); !ok || *pe != tc.refusal {
					t.Errorf("err = %v, want the PacketError %+v", err, tc.refusal)
				}
				if pieces != nil {
					t.Errorf("pieces = %v with the refusal, want none", sizes(pieces))
				}
				return
			}
			if err != nil {
				t.Fatalf("planInsertChunks: %v", err)
			}
			if got := sizes(pieces); !slices.Equal(got, tc.want) {
				t.Errorf("pieces = %v, want %v", got, tc.want)
			}
			var all [][]any
			for _, p := range pieces {
				all = append(all, p...)
				if f := fitsActual("t", cols, p, tc.writer); f.status != fitOK {
					t.Errorf("piece of %d rows: %+v, want it to fit", len(p), f)
				}
			}
			if !slices.EqualFunc(all, tc.rows, func(a, b []any) bool { return &a[0] == &b[0] }) {
				t.Errorf("pieces do not carry the group's rows in order")
			}
		})
	}

	t.Run("8 KiB rebalance sizes", func(t *testing.T) {
		cols := columnNames(125)
		narrow, wide := filled(1, 124, bytesOf(12)), filled(1, 124, func(_, k int) any {
			if k < 74 {
				return []byte(strings.Repeat("w", 63))
			}
			return []byte(strings.Repeat("w", 64))
		})
		for _, tc := range []struct {
			rows [][]any
			want uint64
			ok   bool
		}{{narrow, 1897, true}, {append(narrow, wide...), 6907, true}, {wide, 8271, false}} {
			f := fitsActual("t", cols, tc.rows, 8*kib)
			if f.exec != tc.want || (f.status == fitOK) != tc.ok {
				t.Errorf("%d rows: %+v, want EXECUTE %d bytes, fits %v", len(tc.rows), f, tc.want, tc.ok)
			}
		}
	})

	// 64 KiB, 25 columns of NULLs: the PREPARE is the larger packet. 849 rows' text exceeds it; every piece's
	// fits the budget.
	t.Run("64 KiB PREPARE", func(t *testing.T) {
		cols := columnNames(25)
		rows := filled(1000, 24, func(int, int) any { return nil })
		pieces, err := planInsertChunks("t", cols, rows, 64*kib, 64*kib)
		if err != nil {
			t.Fatal(err)
		}
		if len(pieces) < 2 {
			t.Fatalf("pieces = %v, want a split", sizes(pieces))
		}
		for i, p := range pieces {
			if got := prepPayloadBytes("t", cols, len(p)); i < len(pieces)-1 && got > insertPacketBudget(64*kib) {
				t.Errorf("piece %d of %d rows prepares %d bytes, over the budget", i, len(p), got)
			}
			if f := fitsActual("t", cols, p, 64*kib); f.status != fitOK {
				t.Errorf("piece of %d rows: %+v", len(p), f)
			}
		}
	})

	// 1,000 midnight dates at 32 KiB: 23,261 bytes as sent, 42,261 at the 30-byte bound. The group is kept.
	t.Run("32 KiB midnight times", func(t *testing.T) {
		cols := columnNames(2)
		rows := filled(1000, 1, func(i, _ int) any { return time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, i) })
		f := fitsActual("t", cols, rows, 32*kib)
		if f.status != fitOK || f.exec != 23261 {
			t.Errorf("fitsActual = %+v, want EXECUTE 23,261 bytes", f)
		}
		if got := execOverheadBytes(1000, 2) + 1000*(8+30); got != 42261 {
			t.Errorf("the conservative bound = %d, want 42,261", got)
		}
		pieces, err := planInsertChunks("t", cols, rows, 0, 32*kib)
		if err != nil || !slices.Equal(sizes(pieces), []int{1000}) {
			t.Errorf("pieces = %v, %v; want [1000]", sizes(pieces), err)
		}
	})

	// Through insert: the placeholder limit groups 1,024 rows of 64 columns as 1,023 and 1 first, then bytes cut the
	// first group. Cut by bytes alone they would be 941 and 83.
	t.Run("4 MiB, 1024 rows through insert", func(t *testing.T) {
		ctx := context.Background()
		fake, db := newInsertDB(t, 65535, 4*mib)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		session, err := readDiagnosticSession(ctx, conn)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = tx.Rollback() }()
		r := &run{log: logger.NewDefault(), typ: jobspec.Archive, dstPacket: 4 * mib, cfg: Config{Destination: db, Verification: jobspec.VerifyCount},
			meta: map[string]types.ColumnMetadata{"t64": {Names: columnNames(64)}}}
		if err := r.insert(ctx, tx, session, "t64", inline63(1024), map[string]map[uint16]uint64{}); err != nil {
			t.Fatal(err)
		}
		var got []int
		for _, in := range fake.inserts {
			got = append(got, strings.Count(in.query, "), (")+1)
		}
		if !slices.Equal(got, []int{941, 82, 1}) {
			t.Errorf("INSERTs of %v rows, want [941 82 1]", got)
		}
	})

	// The four outcomes stay apart: a value it cannot encode is not a size. A writer below 2 bytes
	// holds no INSERT (AR2-2): 0 must not wrap to the largest packet, and at 1 a value at the
	// long-data threshold is not the reason.
	t.Run("fit outcomes", func(t *testing.T) {
		cols := columnNames(2)
		for _, tc := range []struct {
			name   string
			rows   [][]any
			packet uint64
			want   fitStatus
		}{
			{"fits", filled(1, 1, bytesOf(10)), 1024, fitOK},
			{"too large", filled(1, 1, func(int, int) any { return int64(1) }), 16, fitOversize},
			{"a value too large", filled(1, 1, bytesOf(1025)), 1024, fitValueOversize},
			{"cannot encode", filled(1, 1, func(int, int) any { return struct{}{} }), 1024, fitEncodeErr},
			{"a writer of 0", filled(1, 1, func(int, int) any { return int64(1) }), 0, fitOversize},
			{"a writer of 1", filled(1, 1, func(int, int) any { return strings.Repeat("v", 64) }), 1, fitOversize},
		} {
			if f := fitsActual("t", cols, tc.rows, tc.packet); f.status != tc.want {
				t.Errorf("%s: %+v, want status %d", tc.name, f, tc.want)
			}
		}
	})
}

// TestNormalizeRowsRefusesARowOfTheWrongLength (AR2-3): a row holding more or fewer values than the
// table's columns is refused before any INSERT, naming its table and both counts and none of its
// values. INSERT arguments are flattened across rows, so a short row and a long one could offset
// each other's counts.
func TestNormalizeRowsRefusesARowOfTheWrongLength(t *testing.T) {
	cols := []string{"id", "name"}
	for _, tc := range []struct {
		name string
		row  []any
		want string
	}{
		{"one value more", []any{int64(7001), "value-7002", "value-7003"},
			"engine: a row of orders holds 3 values for 2 columns"},
		{"one value fewer", []any{int64(7004)},
			"engine: a row of orders holds 1 values for 2 columns"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := normalizeRows("orders", cols, [][]any{{int64(1), "value-1"}, tc.row})
			if err == nil {
				t.Fatal("no error, want the row refused")
			}
			if err.Error() != tc.want {
				t.Errorf("error %q, want %q", err, tc.want)
			}
			for _, v := range []string{"700", "value-"} {
				if strings.Contains(err.Error(), v) {
					t.Errorf("error %q prints a value (%q)", err, v)
				}
			}
		})
	}
}

// countingValuer returns a new value on every call.
type countingValuer struct{ calls *int }

func (v countingValuer) Value() (driver.Value, error) {
	*v.calls++
	return int64(100 + *v.calls), nil
}

var errValuer = errors.New("valuer refused")

type failingValuer struct{}

func (failingValuer) Value() (driver.Value, error) { return nil, errValuer }

// nullValuer has a value receiver: a nil *nullValuer is SQL NULL, as database/sql and the driver treat it.
type nullValuer struct{}

func (nullValuer) Value() (driver.Value, error) { return "never", nil }

// insertRun is a run whose table r has columns id and n, on a fake destination of capacity maxErrorCount and
// packet bytes.
func insertRun(t *testing.T, maxErrorCount, packet int64, v jobspec.Verification) (*insertDB, *run, diagnosticSession, func([][]any) error) {
	t.Helper()
	ctx := context.Background()
	fake, db := newInsertDB(t, maxErrorCount, packet)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	session, err := readDiagnosticSession(ctx, conn)
	if err != nil {
		t.Fatal(err)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	r := &run{log: logger.NewDefault(), typ: jobspec.Archive, cfg: Config{Destination: db, Verification: v},
		meta: map[string]types.ColumnMetadata{"r": {Names: []string{"id", "n"}}}}
	return fake, r, session, func(rows [][]any) error {
		return r.insert(ctx, tx, session, "r", rows, map[string]map[uint16]uint64{})
	}
}

func TestIncompleteInsertDiagnosticsReportStatementRows(t *testing.T) {
	t.Run("incomplete list on the second INSERT", func(t *testing.T) {
		fake, r, _, insert := insertRun(t, 3, 4<<20, jobspec.VerifyNone)
		r.meta["r"] = types.ColumnMetadata{Names: []string{"id", "a", "b"}}
		// Each of the last two rows raises two warnings. The session keeps only three.
		fake.warnings[1] = []insertDiagnostic{
			{"Warning", 1264, "Out of range value for column 'a' at row 1"},
			{"Warning", 1264, "Out of range value for column 'b' at row 1"},
			{"Warning", 1264, "Out of range value for column 'a' at row 2"},
			{"Warning", 1264, "Out of range value for column 'b' at row 2"},
		}
		err := insert([][]any{{1, 1, 1}, {2, 2, 2}, {3, 3, 3}, {4, 999, 999}, {5, 999, 999}})
		var sizes []int
		for _, call := range fake.inserts {
			sizes = append(sizes, strings.Count(call.query, "), (")+1)
		}
		if !slices.Equal(sizes, []int{3, 2}) {
			t.Fatalf("INSERT sizes = %v, want [3 2]; err = %v", sizes, err)
		}
		de, ok := errors.AsType[*insertDiagnosticError](err)
		if !ok || de.Identifier != "INSERT_DIAGNOSTICS_UNPROVEN" || de.Count != 4 || de.Retained != 3 {
			t.Fatalf("got %v, want four warnings with three retained", err)
		}
		t.Log(err.Error())
		const header = "INSERT_DIAGNOSTICS_UNPROVEN: table=r count=4 retained=3 rows=2:"
		if !strings.HasPrefix(err.Error(), header) {
			t.Errorf("want error starting with %q", header)
		}
	})

	t.Run("complete list with a rejected condition", func(t *testing.T) {
		fake, _, _, insert := insertRun(t, 3, 4<<20, jobspec.VerifyNone)
		fake.warnings[0] = []insertDiagnostic{{"Warning", 1062, "Duplicate entry"}}
		err := insert([][]any{{1, 1}})
		de, ok := errors.AsType[*insertDiagnosticError](err)
		if !ok || de.Identifier != "INSERT_DIAGNOSTIC_REJECTED" || strings.Contains(err.Error(), "rows=") {
			t.Errorf("got %v, want INSERT_DIAGNOSTIC_REJECTED without rows=", err)
		}
	})
}

// TestEncodingAndWriterRules: every value is converted once, as the driver converts it, before the first INSERT of
// the call, and the INSERT binds the converted value; one that cannot be converted names its table and column and
// sends nothing.
func TestEncodingAndWriterRules(t *testing.T) {
	t.Run("a Valuer is called once", func(t *testing.T) {
		fake, _, _, insert := insertRun(t, 1024, 4<<20, jobspec.VerifyCount)
		calls := 0
		if err := insert([][]any{{int64(1), countingValuer{&calls}}}); err != nil {
			t.Fatal(err)
		}
		if calls != 1 || len(fake.inserts) != 1 || fake.inserts[0].args[1] != int64(101) {
			t.Errorf("Value called %d times, bound %v; want once, 101 bound", calls, fake.inserts)
		}
	})
	t.Run("bound as the driver binds", func(t *testing.T) {
		fake, _, _, insert := insertRun(t, 1024, 4<<20, jobspec.VerifyCount)
		var nilValuer *nullValuer
		in := [][]any{{int64(1), float32(1.5)}, {int64(2), nilValuer}, {int64(3), []byte(nil)}, {int64(4), []byte{}},
			{int64(5), json.RawMessage(nil)}, {int64(6), json.RawMessage(`{}`)}, {int64(7), new(int32)}}
		if err := insert(in); err != nil {
			t.Fatal(err)
		}
		want := []any{float64(1.5), nil, nil, []byte{}, nil, []byte(`{}`), int64(0)}
		if len(fake.inserts) != 1 {
			t.Fatalf("inserts = %d, want 1", len(fake.inserts))
		}
		for i, w := range want {
			got := fake.inserts[0].args[2*i+1]
			if b, ok := w.([]byte); ok {
				if g, ok := got.([]byte); !ok || g == nil || string(g) != string(b) {
					t.Errorf("row %d: bound %#v, want %#v", i+1, got, w)
				}
				continue
			}
			if got != w {
				t.Errorf("row %d: bound %#v, want %#v", i+1, got, w)
			}
		}
		for _, tc := range []struct {
			v    any
			want uint64
		}{{nil, 0}, {[]byte{}, 1}, {int64(1), 8}, {true, 1}, {"abc", 4}} {
			if got, err := insertValueWire(tc.v, true); err != nil || got != tc.want {
				t.Errorf("insertValueWire(%#v) = %d, %v; want %d", tc.v, got, err, tc.want)
			}
		}
	})
	for _, tc := range []struct {
		name  string
		bad   any
		cause func(error) bool
	}{
		{"a failing Valuer", failingValuer{}, func(err error) bool { return errors.Is(err, errValuer) }},
		{"an unsupported type", struct{ X int }{1}, func(err error) bool { return strings.Contains(err.Error(), "unsupported type") }},
		{"a year the driver refuses", time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC),
			func(err error) bool { return strings.Contains(err.Error(), "year 10000") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// At max_error_count 1 each row is its own INSERT: the valid first row is not sent either.
			fake, _, _, insert := insertRun(t, 1, 4<<20, jobspec.VerifyCount)
			err := insert([][]any{{int64(1), int64(2)}, {int64(2), tc.bad}})
			if err == nil || !tc.cause(err) || !strings.HasPrefix(err.Error(), "engine: encode r.n: ") {
				t.Errorf("err = %v, want engine: encode r.n: and the cause", err)
			}
			if len(fake.inserts) != 0 {
				t.Errorf("inserts = %d, want none", len(fake.inserts))
			}
		})
	}
}

// TestReadDiagnosticSessionMaxAllowedPacket (L2): the copy's session read carries the writer's max_allowed_packet, and
// a session that cannot prove it is INSERT_DIAGNOSTICS_UNPROVEN, as one without its other values is.
func TestReadDiagnosticSessionMaxAllowedPacket(t *testing.T) {
	ctx := context.Background()
	fake, db := newInsertDB(t, 1024, 32<<10)
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	s, err := readDiagnosticSession(ctx, conn)
	if err != nil || s.MaxAllowedPacket != 32<<10 || s.MaxErrorCount != 1024 {
		t.Errorf("session = %+v, %v; want max_allowed_packet 32768, max_error_count 1024", s, err)
	}
	fake.session["@@SESSION.max_allowed_packet"] = int64(0)
	_, err = readDiagnosticSession(ctx, conn)
	if de, ok := errors.AsType[*insertDiagnosticError](err); !ok || de.Identifier != "INSERT_DIAGNOSTICS_UNPROVEN" {
		t.Errorf("at 0: %v, want INSERT_DIAGNOSTICS_UNPROVEN", err)
	}
	delete(fake.session, "@@SESSION.max_allowed_packet")
	_, err = readDiagnosticSession(ctx, conn)
	if de, ok := errors.AsType[*insertDiagnosticError](err); !ok || de.Identifier != "INSERT_DIAGNOSTICS_UNPROVEN" || de.Cause == nil {
		t.Errorf("unreadable: %v, want INSERT_DIAGNOSTICS_UNPROVEN with its cause", err)
	}
}

// TestInsertByteSplitDiagnostics (L2, M7a-F3): a group split by bytes is several INSERTs on the transaction, each
// followed by its own diagnostics read; their accepted conversions add up, and a later piece's refusal ends the call
// after the earlier piece ran. At 8 KiB, ten rows of fifteen 63-byte values send 10,031 bytes: four rows fill the
// 4,096-byte budget and the six left fit (6,023 bytes).
func TestInsertByteSplitDiagnostics(t *testing.T) {
	ctx := context.Background()
	rows := filled(10, 15, bytesOf(63))
	setup := func(t *testing.T) (*insertDB, *run, func(map[string]map[uint16]uint64) error) {
		fake, db := newInsertDB(t, 65535, 8<<10)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		session, err := readDiagnosticSession(ctx, conn)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := conn.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = tx.Rollback() })
		r := &run{log: logger.NewDefault(), typ: jobspec.Archive, cfg: Config{Destination: db, Verification: jobspec.VerifyNone},
			meta: map[string]types.ColumnMetadata{"r": {Names: columnNames(16)}}}
		return fake, r, func(accepted map[string]map[uint16]uint64) error {
			return r.insert(ctx, tx, session, "r", rows, accepted)
		}
	}
	t.Run("accumulates", func(t *testing.T) {
		fake, _, insert := setup(t)
		fake.warnings[0] = []insertDiagnostic{{"Warning", 1264, "Out of range value"}}
		fake.warnings[1] = []insertDiagnostic{{"Warning", 1265, "Data truncated"}, {"Warning", 1265, "Data truncated"}}
		mark := len(fake.since(0))
		accepted := map[string]map[uint16]uint64{}
		if err := insert(accepted); err != nil {
			t.Fatal(err)
		}
		if got := []int{strings.Count(fake.inserts[0].query, "), (") + 1, strings.Count(fake.inserts[1].query, "), (") + 1}; len(fake.inserts) != 2 || !slices.Equal(got, []int{4, 6}) {
			t.Errorf("INSERTs of %v rows, want [4 6]", got)
		}
		if got, want := fake.since(mark), []string{"c1 exec", "c1 count", "c1 details", "c1 exec", "c1 count", "c1 details"}; !slices.Equal(got, want) {
			t.Errorf("statements = %v, want %v", got, want)
		}
		if got := accepted["r"]; len(got) != 2 || got[1264] != 1 || got[1265] != 2 {
			t.Errorf("accepted = %v, want 1264: 1, 1265: 2", accepted)
		}
	})
	t.Run("a later piece refused", func(t *testing.T) {
		fake, _, insert := setup(t)
		fake.warnings[0] = []insertDiagnostic{{"Warning", 1264, "Out of range value"}}
		fake.fails[1] = &mysql.MySQLError{Number: 1062, Message: "Duplicate entry '7' for key 'r.PRIMARY'"}
		mark := len(fake.since(0))
		accepted := map[string]map[uint16]uint64{}
		err := insert(accepted)
		if de, ok := errors.AsType[*DuplicateError](err); !ok || de.Table != "r" || de.Key != "7" {
			t.Errorf("err = %v, want the DuplicateError of r's 7", err)
		}
		if got, want := fake.since(mark), []string{"c1 exec", "c1 count", "c1 details", "c1 exec"}; !slices.Equal(got, want) {
			t.Errorf("statements = %v, want %v", got, want)
		}
		if got := accepted["r"]; len(got) != 1 || got[1264] != 1 {
			t.Errorf("accepted = %v, want the first piece's 1264, which the rollback discards with the call's error", accepted)
		}
	})
}
