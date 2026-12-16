//go:build integration

package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/dbsmedya/goarchive/v3/tests/envmatrix/witness"
)

// The environment-matrix rows that turn PAD_CHAR_TO_FULL_LENGTH on (tests/envmatrix/rows.tsv): on both servers, and on
// the destination only. TestMatrixPadCharRowsDeclared (tests/harness) ties each to its row, so a rename of either
// cannot make its witness below skip on its own row. A refusal row proves little by itself: the judge accepts one
// with no failing test, so each row has a witness that must pass there (PAD-1).
const (
	padCharBothRow = "sql_mode_pad_char"
	padCharDstRow  = "sql_mode_pad_char_dst"
)

// padBit reports whether db's sessions have PAD_CHAR_TO_FULL_LENGTH among their sql_mode's tokens.
func padBit(t *testing.T, db *sql.DB) bool {
	t.Helper()
	var mode string
	if err := db.QueryRowContext(context.Background(), "SELECT @@SESSION.sql_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	for _, token := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(token), "PAD_CHAR_TO_FULL_LENGTH") {
			return true
		}
	}
	return false
}

// padRow reads both servers' PAD bits as goarchive's own pools see them, with no fixture override. On row it requires
// the bits want; elsewhere it skips when they differ, so a setup that did not apply cannot pass empty on its own row.
func padRow(t *testing.T, row string, wantSrc, wantDst bool) {
	t.Helper()
	got := os.Getenv("TEST_MATRIX_ROW")
	src, dst := padBit(t, serverFor(t, "TEST_SOURCE").open(t, "")), padBit(t, serverFor(t, "TEST_DEST").open(t, ""))
	if src == wantSrc && dst == wantDst {
		t.Logf("row %q: PAD_CHAR_TO_FULL_LENGTH source %v, destination %v", got, src, dst)
		return
	}
	why := fmt.Sprintf("row %q: PAD_CHAR_TO_FULL_LENGTH source %v, destination %v; the witness needs %v and %v", got, src, dst, wantSrc, wantDst)
	if got == row {
		t.Fatalf("the row's setup did not apply: %s", why)
	}
	t.Skip(why)
}

// padJobs is an archive of parents with their children, addressed by CHAR columns: the consult's fixture.
const padJobs = `
  archive_parents:
    job_type: archive
    root_table: parentrows
    primary_key: id
    where: "1=1"
    relations:
      - table: children
        primary_key: id
        foreign_key: parent_id
`

// padWitness runs validate and the archive of padJobs on f and requires code in each one's output, and both servers'
// rows unchanged. Its failures print no refusal code: the judge accepts a failing test whose output cites one of its
// row's codes, and sql_mode_pad_char_dst's row accepts PAD_CHAR_KEY_CHECK beside its witness's own, so a failure that
// printed the command's output as it came could pass the row. What a failure prints goes through witness.Redact,
// which writes each code's _CHECK as _check; the row-count failures print counts only.
func padWitness(t *testing.T, f fixture, code string) {
	t.Helper()
	ddl := []string{
		"CREATE TABLE parentrows (id CHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL PRIMARY KEY) ENGINE=InnoDB",
		"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, parent_id CHAR(12) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci, " +
			"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES parentrows (id) ON DELETE CASCADE) ENGINE=InnoDB",
	}
	mustExec(t, f.src, ddl...)
	mustExec(t, f.dst, ddl...)
	mustExec(t, f.src, "INSERT INTO parentrows VALUES ('o1'), ('o1x')", "INSERT INTO children VALUES (1, 'o1'), (2, 'o1x')")
	for _, args := range [][]string{
		{"validate", "-c", f.config, "--job", "archive_parents"},
		{"archive", "-c", f.config, "--job", "archive_parents"},
	} {
		out, err := execute(t, args...)
		if err == nil {
			t.Fatal(witness.Redact(fmt.Sprintf("%s accepted the job (codes end in _check here):\n%s", args[0], out)))
		}
		if !strings.Contains(out, code+": ") && !strings.Contains(err.Error(), code+": ") {
			t.Error(witness.Redact(fmt.Sprintf("%s: the row's refusal is not in its output (codes end in _check here):\n%s\nerror: %v",
				args[0], out, err)))
		}
	}
	for _, c := range []struct {
		db    *sql.DB
		q     string
		want  int64
		where string
	}{
		{f.src, "SELECT COUNT(*) FROM parentrows", 2, "source parentrows"},
		{f.src, "SELECT COUNT(*) FROM children", 2, "source children"},
		{f.dst, "SELECT COUNT(*) FROM parentrows", 0, "destination parentrows"},
		{f.dst, "SELECT COUNT(*) FROM children", 0, "destination children"},
	} {
		if got := scalar(t, c.db, c.q); got != c.want {
			t.Errorf("%s = %d, want %d", c.where, got, c.want)
		}
	}
}

// TestMySQLPadCharRowBothOn (PAD-1): on the row with PAD_CHAR_TO_FULL_LENGTH on both servers, validate and a run of a
// job with CHAR keys are refused by PAD_CHAR_KEY_CHECK and change nothing. It skips on every other row.
func TestMySQLPadCharRowBothOn(t *testing.T) {
	padRow(t, padCharBothRow, true, true)
	padWitness(t, newFixture(t, "padboth", padJobs), "PAD_CHAR_KEY_CHECK")
}

// TestMySQLPadCharRowDestinationOnly (PAD-1): on the row with PAD_CHAR_TO_FULL_LENGTH on the destination only, validate
// and a run are refused by PAD_CHAR_TO_FULL_LENGTH_CHECK and change nothing. It skips on every other row.
func TestMySQLPadCharRowDestinationOnly(t *testing.T) {
	padRow(t, padCharDstRow, false, true)
	padWitness(t, newFixture(t, "paddst", padJobs), "PAD_CHAR_TO_FULL_LENGTH_CHECK")
}
