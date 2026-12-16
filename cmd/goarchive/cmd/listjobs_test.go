package cmd

import (
	"fmt"
	"strings"
	"testing"
)

const listConfig = `
source:
  host: h
  user: u
  database: s
destination:
  host: h
  user: u
  database: d
jobs:
  archive_orders:
    job_type: archive
    root_table: orders
    primary_key: id
    where: "placed < '2020-01-01'"
    processing:
      batch_size: 50
    relations:
      - table: order_lines
        primary_key: [order_id, line_no]
        foreign_key: order_id
        relations:
          - table: line_notes
            primary_key: note_id
            foreign_key: [order_id, line_no]
            references: [order_id, line_no]
  copy_orders:
    job_type: copy-only
    root_table: orders
    primary_key: id
    where: "1=1"
    resume: true
    verification: count
`

// TestListJobsOutput: list-jobs reads the file with jobspec and shows each job's type, keys
// and relations at every depth, in name order, without a connection.
func TestListJobsOutput(t *testing.T) {
	cfg := writeConfig(t, listConfig)
	out, err := execute(t, "list-jobs", "-c", cfg)
	if err != nil {
		t.Fatalf("list-jobs: %v\n%s", err, out)
	}
	for _, w := range []string{
		"Jobs defined in " + cfg + ":",
		"1. archive_orders (archive)",
		"   Root Table:    orders (primary key: id)",
		"   WHERE:         placed < '2020-01-01'",
		"   Relations:     2 table(s)",
		"      - order_lines (FK: order_id -> id, 1-N)",
		"         - line_notes (FK: order_id, line_no -> order_id, line_no, 1-N)",
		"   Processing:    batch_size=50, batch_delete_size=500",
		"2. copy_orders (copy-only)",
		"   Resume:        true",
		"   Verification:  count",
		"Total: 2 job(s)",
	} {
		if !strings.Contains(out, w) {
			t.Errorf("list-jobs lacks %q:\n%s", w, out)
		}
	}
	if strings.Index(out, "archive_orders") > strings.Index(out, "copy_orders") {
		t.Error("jobs are not in name order")
	}
}

// TestListJobsRefusesACredentialSourceWithoutTheSecret (LGP-1, spec §2, §3.3): a migration mistake, the old password
// kept as the value of password_file, is refused as a load error, exit 2, by the absolute-path rule, and neither
// stream prints the value.
func TestListJobsRefusesACredentialSourceWithoutTheSecret(t *testing.T) {
	const secret = "Syn7hetic-Secr3t-LGP1"
	yaml := strings.Replace(listConfig, "source:\n  host: h\n  user: u\n", "source:\n  host: h\n  user: u\n  password_file: "+secret+"\n", 1)
	if yaml == listConfig {
		t.Fatal("the source block was not found in listConfig")
	}
	stdout, stderr, code := mainStreams(t, "list-jobs", "-c", writeConfig(t, yaml))
	if code != 2 {
		t.Errorf("exit code = %d, want 2\nstderr: %s", code, stderr)
	}
	if !strings.Contains(stderr, "source.password_file") || !strings.Contains(stderr, "it must be absolute") {
		t.Errorf("stderr does not name the absolute-path rule for source.password_file:\n%s", stderr)
	}
	if strings.Contains(stdout, secret) || strings.Contains(stderr, secret) {
		t.Errorf("the refusal prints the secret:\nstdout: %s\nstderr: %s", stdout, stderr)
	}
}

// TestListJobsRefusesA2xFile: a 2.x file fails loudly with the upgrade guide (spec §5).
func TestListJobsRefusesA2xFile(t *testing.T) {
	old := writeConfig(t, "\nsource:\n  host: h\n  user: u\n  database: s\ndestination:\n  host: h\n  user: u\n  database: d\njobs:\n  j:\n    root_table: t\n    primary_key: id\n    where: \"1=1\"\n")
	if _, err := execute(t, "list-jobs", "-c", old); err == nil || !strings.Contains(err.Error(), "docs/README_UPGRADING_3_0.md") {
		t.Errorf("list-jobs on a 2.x file = %v", err)
	}
}

// TestListJobsExecutionTime (MXE-1): a file with source.max_execution_time and
// destination.max_execution_time loads, and list-jobs lists its job; a value out of MySQL's range
// is a usage error, exit 2, naming the endpoint's key and the range, before anything connects
// (the servers here refuse every connection).
func TestListJobsExecutionTime(t *testing.T) {
	file := func(src, dst string) string {
		return writeConfig(t, fmt.Sprintf(`
source:
  host: 127.0.0.1
  port: 1
  user: u
  database: src
  max_execution_time: %s
destination:
  host: 127.0.0.1
  port: 1
  user: u
  database: dst
  max_execution_time: %s
jobs:
  purge_old:
    job_type: purge
    root_table: t
    primary_key: id
    where: "1=1"
`, src, dst))
	}
	for _, tc := range []struct{ src, dst string }{{"42", "0"}, {"1.5", "4294967295"}} {
		stdout, stderr, code := mainStreams(t, "list-jobs", "-c", file(tc.src, tc.dst))
		if code != exitOK || !strings.Contains(stdout, "1. purge_old (purge)") {
			t.Errorf("list-jobs with source %s, destination %s: exit %d, want 0 and the job listed\nstdout: %s\nstderr: %s",
				tc.src, tc.dst, code, stdout, stderr)
		}
	}
	for _, tc := range []struct{ src, dst, want string }{
		{"-1", "0", "source.max_execution_time: must be between 0 and 4294967295 milliseconds"},
		{"0", "4294967296", "destination.max_execution_time: must be between 0 and 4294967295 milliseconds"},
	} {
		stdout, stderr, code := mainStreams(t, "list-jobs", "-c", file(tc.src, tc.dst))
		if code != exitUsage || !strings.Contains(stderr, tc.want) {
			t.Errorf("list-jobs with source %s, destination %s: exit %d, want 2 and %q\nstdout: %s\nstderr: %s",
				tc.src, tc.dst, code, tc.want, stdout, stderr)
		}
	}
}

func TestListJobsIsAddedToRoot(t *testing.T) {
	for _, c := range rootCmd.Commands() {
		if c.Name() == "list-jobs" {
			return
		}
	}
	t.Error("list-jobs is not a subcommand")
}
