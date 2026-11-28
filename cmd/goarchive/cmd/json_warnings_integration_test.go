//go:build integration

package cmd

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestMySQLCountWarnings (JSN-1): a run under --verification=count warns before it starts, and
// names a JSON column, on stderr and in the log, even with the log on a file and file_only set:
// the operator chose a weaker check, and the run says what it gives up. validate and dry-run,
// which run the same preflight, print both once too (Fable's final review F5; a control).
func TestMySQLCountWarnings(t *testing.T) {
	f := orderFixture(t, "jsn_count")
	mustExec(t, f.src, "ALTER TABLE orders ADD COLUMN doc JSON")
	mustExec(t, f.dst, "ALTER TABLE orders ADD COLUMN doc JSON")
	logPath := filepath.Join(t.TempDir(), "run.log")
	setLogging(t, f, "logging:\n  level: error\n  output: "+logPath+"\n  file_only: true\n")
	want := []string{
		"WARNING: verification: count: copied rows are counted by key, not compared, so a value the copy changes goes unseen. The source rows are then deleted.",
		"WARNING: verification: count: JSON columns orders.doc: a JSON value is copied as MySQL's printed text",
	}
	// The log accumulates across commands, so each one is judged on the bytes it appended.
	logged := func() string {
		b, err := os.ReadFile(logPath)
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return string(b)
	}
	// validate and dry-run first: they change nothing, so archive still has rows to move.
	start := map[string]string{"validate": "Validate starting", "dry-run": "Dry-run starting", "archive": "Run starting"}
	for _, command := range []string{"validate", "dry-run", "archive"} {
		t.Run(command, func(t *testing.T) {
			before := len(logged())
			out, errOut, code := mainStreams(t, command, "-c", f.config, "--job", "archive_orders", "--verification=count")
			if code != 0 {
				// validate prints a job's refusal on stdout, the others on stderr: show both, so a
				// refusal is named whichever command made it (the matrix judge reads this line).
				t.Fatalf("exit %d, stdout %q, stderr %q", code, out, errOut)
			}
			log := logged()[before:]
			// The first entry each command appends says what wrote the bytes, past level error
			// (FLD-0 spec §3.1, §3.3).
			if recs := logRecords(t, log); len(recs) == 0 || recs[0]["msg"] != start[command] || recs[0]["level"] != "info" ||
				recs[0]["version"] != Version {
				t.Errorf("this run's log does not begin with %q at info with version %q:\n%s", start[command], Version, log)
			}
			for _, w := range want {
				if strings.Count(errOut, w) != 1 {
					t.Errorf("stderr holds %q %d times, want once:\n%s", w, strings.Count(errOut, w), errOut)
				}
				if strings.Count(log, w) != 1 {
					t.Errorf("this run's log holds %q %d times, want once:\n%s", w, strings.Count(log, w), log)
				}
			}
			if strings.Contains(out, "WARNING:") {
				t.Errorf("stdout carries a warning, want it on stderr only (the log is file_only):\n%s", out)
			}
		})
	}
}
