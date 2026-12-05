package engine

import (
	"context"
	"errors"
	"slices"
	"testing"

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
		{1000, 10, 64, 64},  // every condition of the statement must be retained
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
