//go:build integration

package cmd

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// slowRootDDL is one table of integer roots, the same on both servers.
const slowRootDDL = "CREATE TABLE r (id INT NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB"

// executionTimeConfig writes f's configuration with src and dst as source.max_execution_time and
// destination.max_execution_time, batches of one root, a JSON log at logPath, and one archive job
// over r whose where predicate sleeps 1.5 s on root 2 only.
func executionTimeConfig(t *testing.T, f fixture, src, dst int, logPath string) string {
	t.Helper()
	ss, ds := serverFor(t, "TEST_SOURCE"), serverFor(t, "TEST_DEST")
	return writeConfig(t, fmt.Sprintf(`
source:
  host: %s
  port: %d
  user: %s
  password: %q
  database: %s
  tls: disable
  max_execution_time: %d
destination:
  host: %s
  port: %d
  user: %s
  password: %q
  database: %s
  tls: disable
  max_execution_time: %d
processing:
  batch_size: 1
  batch_delete_size: 1
logging:
  level: info
  format: json
  output: %s
jobs:
  mxe_archive:
    job_type: archive
    root_table: r
    primary_key: id
    where: "IF(id = 2, SLEEP(1.5), 0) = 0"
`, ss.host, ss.port, ss.user, ss.pass, f.srcName, src, ds.host, ds.port, ds.user, ds.pass, f.dstName, dst, logPath))
}

// TestMySQLMaxExecutionTimeFailure (MXE-1): a configured source.max_execution_time ends a source
// SELECT that runs longer with MySQL error 3024, and the run fails loudly, exit 1, with the
// configured budget named once after MySQL's own text. Root 1 is fast and root 2 sleeps 1.5 s
// under a source budget of 1000 ms: validate passes; dry-run's exact count fails; archive copies,
// verifies and deletes root 1, then fails at the second root fetch, leaving root 2 on the source
// for the next run. A rerun with the source's budget at 0 finishes it.
func TestMySQLMaxExecutionTimeFailure(t *testing.T) {
	f := newFixture(t, "mxe", "")
	mustExec(t, f.src, slowRootDDL, "INSERT INTO r VALUES (1), (2)")
	mustExec(t, f.dst, slowRootDDL)
	dir := t.TempDir()
	const budget = "configured source.max_execution_time=1000 ms"

	cfg := executionTimeConfig(t, f, 1000, 3000, filepath.Join(dir, "validate.log"))
	if stdout, stderr, code := mainStreams(t, "validate", "-c", cfg, "-j", "mxe_archive"); code != exitOK {
		t.Fatalf("validate: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}

	cfg = executionTimeConfig(t, f, 1000, 3000, filepath.Join(dir, "dryrun.log"))
	stdout, stderr, code := mainStreams(t, "dry-run", "-c", cfg, "-j", "mxe_archive")
	if code != exitFailed || !strings.Contains(stderr, "engine: dry-run count on r: Error 3024") || strings.Count(stderr, budget) != 1 {
		t.Errorf("dry-run: exit %d, want 1, the count's 3024 and %q once\nstdout: %s\nstderr: %s", code, budget, stdout, stderr)
	}

	logPath := filepath.Join(dir, "archive.log")
	cfg = executionTimeConfig(t, f, 1000, 3000, logPath)
	stdout, stderr, code = mainStreams(t, "archive", "-c", cfg, "-j", "mxe_archive")
	if code != exitFailed || !strings.Contains(stderr, "engine: root fetch on r: Error 3024") || strings.Count(stderr, budget) != 1 {
		t.Errorf("archive: exit %d, want 1, the fetch's 3024 and %q once\nstdout: %s\nstderr: %s", code, budget, stdout, stderr)
	}
	e := lastEntry(t, logPath)
	errText, _ := e["error"].(string)
	cause, _ := e["cause"].(string)
	if e["msg"] != "Run failed" || strings.Count(errText, budget) != 1 || !strings.Contains(errText, "Error 3024") {
		t.Errorf("closing entry = %v, want Run failed with the 3024 and %q once in error", e, budget)
	}
	if !strings.Contains(cause, "Error 3024") || strings.Contains(cause, "max_execution_time=") {
		t.Errorf("closing entry's cause = %q, want MySQL's own 3024 text without the configured budget", cause)
	}
	for _, field := range []string{"copied", "verified", "deleted"} {
		if counts, _ := e[field].(map[string]any); counts["r"] != 1.0 {
			t.Errorf("closing entry's %s = %v, want r=1, the first batch's committed root", field, e[field])
		}
	}
	if n, id := scalar(t, f.src, "SELECT COUNT(*) FROM r"), scalar(t, f.src, "SELECT MAX(id) FROM r"); n != 1 || id != 2 {
		t.Errorf("source holds %d roots, the last %d; want root 2 alone", n, id)
	}
	if n, id := scalar(t, f.dst, "SELECT COUNT(*) FROM r"), scalar(t, f.dst, "SELECT MAX(id) FROM r"); n != 1 || id != 1 {
		t.Errorf("destination holds %d roots, the last %d; want root 1 alone", n, id)
	}
	job := scalar(t, f.dst, "SELECT id FROM archiver_job WHERE job_name = 'mxe_archive'")
	logTable := fmt.Sprintf("archiver_job_log_%d", job)
	if all, done := scalar(t, f.dst, "SELECT COUNT(*) FROM "+logTable),
		scalar(t, f.dst, "SELECT COUNT(*) FROM "+logTable+" WHERE k1 = 1 AND ga_status = 2"); all != 1 || done != 1 {
		t.Errorf("the log holds %d rows, %d of them root 1 completed; want root 1 completed alone", all, done)
	}

	cfg = executionTimeConfig(t, f, 0, 3000, filepath.Join(dir, "rerun.log"))
	if stdout, stderr, code := mainStreams(t, "archive", "-c", cfg, "-j", "mxe_archive"); code != exitOK {
		t.Fatalf("rerun at a source budget of 0: exit %d, want 0\nstdout: %s\nstderr: %s", code, stdout, stderr)
	}
	if n := scalar(t, f.src, "SELECT COUNT(*) FROM r"); n != 0 {
		t.Errorf("source holds %d roots after the rerun, want none", n)
	}
	if n := scalar(t, f.dst, "SELECT COUNT(*) FROM r"); n != 2 {
		t.Errorf("destination holds %d roots after the rerun, want both", n)
	}
}

// maxExecutionTimeRow is the environment-matrix row whose servers' global max_execution_time is
// 1000 ms (tests/envmatrix/rows.tsv). TestMatrixExecutionTimeRowDeclared (tests/harness) ties it to
// the row, so a rename of either fails make check rather than leaving the row unwitnessed.
const maxExecutionTimeRow = "max_execution_time_1000"

// TestMySQLMaxExecutionTimeMatrixDefault (MXE-1): a file that leaves both max_execution_time keys
// out pins goarchive's data sessions at 0, so a server's global SELECT budget does not end its
// reads. Environment pair (R56): on the matrix row maxExecutionTimeRow both globals are 1000, the
// sessions of goarchive's pools read 0 and an archive whose where predicate sleeps 1.5 s on every
// root completes; without the pin the sessions inherit 1000 and the first root fetch ends with
// error 3024. The test skips on the estate and every other row; on its own row a skip is a
// failure, so a setup that did not apply cannot pass empty.
func TestMySQLMaxExecutionTimeMatrixDefault(t *testing.T) {
	row := os.Getenv("TEST_MATRIX_ROW")
	if row != maxExecutionTimeRow {
		t.Skipf("row %q: the default pin is witnessed on the matrix row %s, whose servers' global max_execution_time is 1000", row, maxExecutionTimeRow)
	}
	t.Cleanup(func() {
		if t.Skipped() {
			t.Errorf("skipped on its own row %s, where it must run", maxExecutionTimeRow)
		}
	})
	for _, prefix := range []string{"TEST_SOURCE", "TEST_DEST"} {
		if got := scalar(t, serverFor(t, prefix).open(t, ""), "SELECT @@GLOBAL.max_execution_time"); got != 1000 {
			t.Fatalf("row %s: %s's global max_execution_time = %d, want 1000: the row's setup did not apply", row, prefix, got)
		}
	}

	f := newFixture(t, "mxedefault", `
  mxe_default:
    job_type: archive
    root_table: r
    primary_key: id
    where: "IF(id > 0, SLEEP(1.5), 1) = 0"
`)
	mustExec(t, f.src, slowRootDDL, "INSERT INTO r VALUES (1), (2)")
	mustExec(t, f.dst, slowRootDDL)
	// The fixture's pools are goarchive's own (database.OpenPool) on configurations without the
	// key. A wrong session value is recorded, and the archive still runs, so a red shows both.
	for _, p := range []struct {
		name  string
		value int64
	}{{"source", scalar(t, f.src, "SELECT @@SESSION.max_execution_time")}, {"destination", scalar(t, f.dst, "SELECT @@SESSION.max_execution_time")}} {
		if p.value != 0 {
			t.Errorf("the %s session's max_execution_time = %d under a global of 1000, want the pin's 0", p.name, p.value)
		}
	}
	if out, err := execute(t, "archive", "-c", f.config, "--job", "mxe_default"); err != nil {
		t.Fatalf("archive under a global max_execution_time of 1000: %v\n%s", err, out)
	}
	if n := scalar(t, f.src, "SELECT COUNT(*) FROM r"); n != 0 {
		t.Errorf("source holds %d roots after the archive, want none", n)
	}
	if n := scalar(t, f.dst, "SELECT COUNT(*) FROM r"); n != 2 {
		t.Errorf("destination holds %d roots after the archive, want both", n)
	}
	job := scalar(t, f.dst, "SELECT id FROM archiver_job WHERE job_name = 'mxe_default'")
	if n := scalar(t, f.dst, fmt.Sprintf("SELECT COUNT(*) FROM archiver_job_log_%d WHERE ga_status = 2", job)); n != 2 {
		t.Errorf("the log holds %d completed roots, want both copied, verified and deleted", n)
	}
}
