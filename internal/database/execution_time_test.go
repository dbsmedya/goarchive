package database

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"testing"

	mysql "github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
)

// executionTimeYAML is a configuration file with src and dst as the raw value text of
// source.max_execution_time and destination.max_execution_time ("-": the key is left out), and
// extra appended at the top level before the jobs block. jobExtra is appended to the job.
func executionTimeYAML(src, dst, extra, jobExtra string) string {
	endpoint := func(name, database, value string) string {
		b := fmt.Sprintf("%s:\n  host: h\n  user: u\n  database: %s\n", name, database)
		if value != "-" {
			b += strings.TrimRight("  max_execution_time: "+value, " ") + "\n"
		}
		return b
	}
	return endpoint("source", "s", src) + endpoint("destination", "d", dst) + extra +
		"jobs:\n  j:\n    job_type: purge\n    root_table: t\n    primary_key: id\n    where: \"1=1\"\n" + jobExtra
}

// keyLine is the 1-based line of the first key max_execution_time in yaml at or after the line
// that begins with section.
func keyLine(t *testing.T, yaml, section string) int {
	t.Helper()
	in := false
	for i, line := range strings.Split(yaml, "\n") {
		if strings.HasPrefix(line, section) {
			in = true
		}
		if in && strings.Contains(line, "max_execution_time") {
			return i + 1
		}
	}
	t.Fatalf("no max_execution_time under %q in:\n%s", section, yaml)
	return 0
}

// dsnExecutionTime is the max_execution_time parameter of the DSN BuildDSN writes for cfg, and
// whether it has one.
func dsnExecutionTime(t *testing.T, dsn string) (string, bool) {
	t.Helper()
	mc, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	v, ok := mc.Params["max_execution_time"]
	return v, ok
}

// TestExecutionTimeConfig (MXE-1): source.max_execution_time and destination.max_execution_time
// are each endpoint's SELECT budget in milliseconds, 0 (no limit) when left out, loaded by the
// file's ordinary integer decoding and pinned on that endpoint's sessions by BuildDSN; a gate
// monitor's sessions are pinned at 0 whatever the endpoints say. A value out of MySQL's range is
// refused with the endpoint's key; a value of the wrong type with the decoder's reason and line;
// the key anywhere else is unknown.
func TestExecutionTimeConfig(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		for _, tc := range []struct {
			name, src, dst string
			want           [2]string
		}{
			{"an old file", "-", "-", [2]string{"0", "0"}},
			{"distinct endpoints", "5000", "0", [2]string{"5000", "0"}},
			{"the source left out", "-", "3000", [2]string{"0", "3000"}},
			{"the destination left out", "2000", "-", [2]string{"2000", "0"}},
			{"a key with no value", "", "7", [2]string{"0", "7"}},
			{"a tilde", "~", "-", [2]string{"0", "0"}},
			{"null", "-", "null", [2]string{"0", "0"}},
			{"an explicit 0", "0", "0", [2]string{"0", "0"}},
			{"a fraction, as every integer key of the file", "1.5", "-", [2]string{"1", "0"}},
			{"MySQL's maximum", "4294967295", "4294967295", [2]string{"4294967295", "4294967295"}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				doc, err := jobspec.Parse([]byte(executionTimeYAML(tc.src, tc.dst, "", "")))
				if err != nil {
					t.Fatalf("Parse refused source %q, destination %q: %v", tc.src, tc.dst, err)
				}
				for i, side := range []struct {
					name string
					dsn  string
				}{{"source", BuildDSN(&doc.Shared.Source)}, {"destination", BuildDSN(&doc.Shared.Destination)}} {
					got, ok := dsnExecutionTime(t, side.dsn)
					if !ok {
						t.Errorf("the %s DSN has no max_execution_time parameter, want %s: %s", side.name, tc.want[i], side.dsn)
						continue
					}
					if got != tc.want[i] {
						t.Errorf("the %s DSN's max_execution_time = %q, want %q", side.name, got, tc.want[i])
					}
				}
			})
		}
	})

	t.Run("a gate monitor is pinned at 0", func(t *testing.T) {
		doc, err := jobspec.Parse([]byte(executionTimeYAML("2000", "3000",
			"replication:\n  enabled: true\n  seconds_behind_source_within: 10\n  check_interval: 5\n  cache_ttl: 15\n"+
				"  servers:\n    - host: d\n      user: u\n", "")))
		if err != nil {
			t.Fatal(err)
		}
		got, ok := dsnExecutionTime(t, BuildDSN(replicaDatabaseConfig(doc.Shared.Replication.Servers[0])))
		if !ok || got != "0" {
			t.Errorf("the monitor's DSN max_execution_time = %q (present %v), want 0 under endpoints of 2000 and 3000", got, ok)
		}
	})

	t.Run("out of range", func(t *testing.T) {
		for _, tc := range []struct{ src, dst, want string }{
			{"-1", "-", "source.max_execution_time: must be between 0 and 4294967295 milliseconds"},
			{"-", "4294967296", "destination.max_execution_time: must be between 0 and 4294967295 milliseconds"},
		} {
			_, err := jobspec.Parse([]byte(executionTimeYAML(tc.src, tc.dst, "", "")))
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("source %q, destination %q: Parse = %v, want %q", tc.src, tc.dst, err, tc.want)
			}
		}
	})

	t.Run("the wrong type", func(t *testing.T) {
		for _, tc := range []struct{ src, dst, section string }{
			{`"5"`, "-", "source:"},
			{"-", `""`, "destination:"},
			{"true", "-", "source:"},
			{"-", "[1]", "destination:"},
		} {
			yaml := executionTimeYAML(tc.src, tc.dst, "", "")
			want := fmt.Sprintf("line %d: cannot unmarshal", keyLine(t, yaml, tc.section))
			_, err := jobspec.Parse([]byte(yaml))
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("source %s, destination %s: Parse = %v, want the decoder's %q", tc.src, tc.dst, err, want)
			}
		}
	})

	// Each placement beside an accepted endpoint key: only the misplaced key is refused.
	t.Run("only the two endpoints take it", func(t *testing.T) {
		for _, tc := range []struct{ name, extra, jobExtra, want string }{
			{"a job", "", "    max_execution_time: 1000\n", "jobs.j.max_execution_time: unknown key"},
			{"processing", "processing:\n  max_execution_time: 1000\n", "", "processing.max_execution_time: unknown key"},
			{"a gate server",
				"replication:\n  enabled: true\n  seconds_behind_source_within: 10\n  check_interval: 5\n  cache_ttl: 15\n" +
					"  servers:\n    - host: d\n      user: u\n      max_execution_time: 1000\n", "",
				"replication.servers[0].max_execution_time: unknown key"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := jobspec.Parse([]byte(executionTimeYAML("1000", "-", tc.extra, tc.jobExtra)))
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("Parse = %v, want %q", err, tc.want)
				}
				if err != nil && strings.Contains(err.Error(), "source.max_execution_time") {
					t.Errorf("Parse = %v, want the source's key accepted", err)
				}
			})
		}
	})
}

// refusingConnector is a driver connector whose every connection attempt fails with err.
type refusingConnector struct{ err error }

func (c refusingConnector) Connect(context.Context) (driver.Conn, error) { return nil, c.err }
func (refusingConnector) Driver() driver.Driver                          { return nil }

// TestExecutionTimeErrorMarks (MXE-1): MySQL error 3024 is marked with the endpoint whose pool ran
// the statement, by the read that met it, and a later caller does not mark it again; a connection
// attempt that error 3024 ends is marked as its pool's open failure, and openOn still retries it.
// The marks leave the error's text as MySQL's; any other error passes as it is.
func TestExecutionTimeErrorMarks(t *testing.T) {
	timeout := &mysql.MySQLError{Number: 3024, SQLState: [5]byte{'H', 'Y', '0', '0', '0'},
		Message: "Query execution was interrupted, maximum statement execution time exceeded"}
	denied := &mysql.MySQLError{Number: 1045, Message: "Access denied"}

	if OnEndpoint(EndpointSource, nil) != nil {
		t.Error("OnEndpoint(nil) is not nil")
	}
	if got := OnEndpoint(EndpointSource, denied); got != error(denied) {
		t.Errorf("OnEndpoint(1045) = %#v, want it unchanged", got)
	}
	read := fmt.Errorf("engine: root fetch on r: %w", timeout)
	marked := OnEndpoint(EndpointSource, read)
	if et, ok := errors.AsType[*ExecutionTimeError](marked); !ok || et.Endpoint != EndpointSource || et.Open {
		t.Errorf("OnEndpoint(source, 3024) = %#v, want a source read's mark", marked)
	}
	if marked.Error() != read.Error() {
		t.Errorf("the mark's text = %q, want %q", marked.Error(), read.Error())
	}
	if again := OnEndpoint(EndpointDestination, fmt.Errorf("engine: batch 1: %w", marked)); !errors.Is(again, marked) {
		t.Errorf("a later caller marked it again: %#v", again)
	} else if et, _ := errors.AsType[*ExecutionTimeError](again); et.Endpoint != EndpointSource {
		t.Errorf("endpoint = %v after a later caller, want the read's source", et.Endpoint)
	}

	for _, tc := range []struct {
		err    error
		marked bool
	}{{timeout, true}, {denied, false}} {
		db, err := openOn(context.Background(), openingConnector{Connector: refusingConnector{tc.err}, endpoint: EndpointDestination},
			&config.DatabaseConfig{})
		if db != nil || err == nil {
			t.Fatalf("openOn = %v, %v; want nil and an error", db, err)
		}
		if _, ok := errors.AsType[*retryableError](err); !ok {
			t.Errorf("openOn(%v) = %v, want it retryable as before", tc.err, err)
		}
		if err.Error() != tc.err.Error() {
			t.Errorf("openOn's text = %q, want the driver's %q", err.Error(), tc.err.Error())
		}
		et, ok := errors.AsType[*ExecutionTimeError](err)
		if ok != tc.marked || (ok && (et.Endpoint != EndpointDestination || !et.Open)) {
			t.Errorf("openOn(%v) mark = %#v, want marked %v as the destination's open failure", tc.err, et, tc.marked)
		}
	}
}
