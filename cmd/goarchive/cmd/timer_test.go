package cmd

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/database"
)

// err3024 is the error MySQL ends a SELECT with when it runs past its session's max_execution_time.
func err3024() error {
	return &mysql.MySQLError{Number: 3024, SQLState: [5]byte{'H', 'Y', '0', '0', '0'},
		Message: "Query execution was interrupted, maximum statement execution time exceeded"}
}

// TestExecutionTimeDiagnostic (MXE-1): a failure that holds MySQL error 3024 is printed with the
// max_execution_time the file configured for the endpoint whose read MySQL ended, once, after the
// error's own text, which the carriers leave unchanged: on stderr, in the closing log entry (whose
// cause keeps the text alone) and on validate's line for the job, before the aggregate drops the
// cause. An error that did not record its endpoint names both values; a gate monitor's fixed 0 is
// named as such; a connection that failed while it opened says that the driver's first read runs
// under the server's own budget. Any other failure is printed as before. A batch's and recovery's
// errors are built as the engine builds them, through its stage wrapper (oneStage, GR-C3-1): one
// engine prefix, and errors.As still reaches MySQL's 3024 beneath it.
func TestExecutionTimeDiagnostic(t *testing.T) {
	savedStarted, savedJSON := started, diagJSON
	started, diagJSON = true, nil
	t.Cleanup(func() { started, diagJSON = savedStarted, savedJSON })
	times := executionTimes{source: 1000, destination: 3000}
	open := func(e database.Endpoint) error {
		return fmt.Errorf("failed to connect: failed after 3 retries: %w", &database.ExecutionTimeError{Endpoint: e, Open: true, Cause: err3024()})
	}

	for _, tc := range []struct {
		name   string
		err    error
		suffix string
	}{
		{"a source read in a batch",
			&oneStage{"batch 2", database.OnEndpoint(database.EndpointSource, fmt.Errorf("engine: root fetch on r: %w", err3024()))},
			" (configured source.max_execution_time=1000 ms)"},
		{"a destination read in recovery",
			&oneStage{"recovery", database.OnEndpoint(database.EndpointDestination, fmt.Errorf("tracking: read the log of job %q: %w", "j", err3024()))},
			" (configured destination.max_execution_time=3000 ms)"},
		{"the read's own endpoint, not a later caller's",
			database.OnEndpoint(database.EndpointDestination,
				&oneStage{"batch 1", database.OnEndpoint(database.EndpointSource, fmt.Errorf("engine: root fetch on r: %w", err3024()))}),
			" (configured source.max_execution_time=1000 ms)"},
		{"a read that did not record its endpoint",
			fmt.Errorf("SOURCE_SELECT_PERMISSION_CHECK: %w", err3024()),
			" (configured source.max_execution_time=1000 ms, destination.max_execution_time=3000 ms)"},
		{"a source connection that failed while it opened", open(database.EndpointSource),
			" (configured source.max_execution_time=1000 ms; " + bootstrapText + ")"},
		{"a destination connection that failed while it opened", open(database.EndpointDestination),
			" (configured destination.max_execution_time=3000 ms; " + bootstrapText + ")"},
		{"a gate monitor that failed while it opened", open(database.EndpointReplica),
			" (a replication gate monitor's sessions have max_execution_time=0 ms, which is not configurable; " + bootstrapText + ")"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := withExecutionTimes(tc.err, times)
			text := tc.err.Error()
			if err.Error() != text {
				t.Errorf("the carrier's text = %q, want the error's own %q", err.Error(), text)
			}
			if !strings.Contains(text, "Error 3024 (HY000): Query execution was interrupted") {
				t.Errorf("the error's text %q lost MySQL's own", text)
			}
			if n := strings.Count(text, "engine: "); n > 1 {
				t.Errorf("the error's text %q has %d engine prefixes, want one at most", text, n)
			}
			if my, ok := errors.AsType[*mysql.MySQLError](err); !ok || my.Number != 3024 {
				t.Errorf("errors.As does not reach MySQL's 3024 beneath %q", text)
			}
			if got := failureText(err); got != text+tc.suffix {
				t.Errorf("failureText = %q, want %q", got, text+tc.suffix)
			}
			var stderr bytes.Buffer
			if code := finish(err, &stderr); code != exitFailed || stderr.String() != "Error: "+text+tc.suffix+"\n" {
				t.Errorf("finish: exit %d, stderr %q, want %d and %q", code, stderr.String(), exitFailed, "Error: "+text+tc.suffix+"\n")
			}
			e := lastLogEntry(t, nil, err)
			if e["error"] != text+tc.suffix || e["cause"] != text {
				t.Errorf("closing entry: error %q, cause %q; want %q and %q", e["error"], e["cause"], text+tc.suffix, text)
			}
			var out bytes.Buffer
			printFailure(&out, err)
			if got, want := out.String(), "   FAILED: "+text+tc.suffix+"\n\n"; got != want {
				t.Errorf("validate's line = %q, want %q", got, want)
			}
		})
	}

	for _, tc := range []struct {
		name string
		err  error
		want string
	}{
		{"a cancelled context", fmt.Errorf("engine: root fetch on r: %w", context.Canceled), ""},
		{"a text that only says 3024", errors.New("engine: root fetch on r: Error 3024 (HY000): Query execution was interrupted"), ""},
		{"another MySQL error", database.OnEndpoint(database.EndpointSource, fmt.Errorf("engine: root fetch on r: %w",
			&mysql.MySQLError{Number: 1205, Message: "Lock wait timeout exceeded; try restarting transaction"})), ""},
		{"error 3781", &oneStage{"batch 4", fmt.Errorf("engine: insert into r: %w", err3781())}, heldStop},
		{"error 3797", &oneStage{"batch 4", fmt.Errorf("engine: insert into r: %w", err3797())}, heldBeforeStop},
	} {
		t.Run("control: "+tc.name, func(t *testing.T) {
			err := withExecutionTimes(tc.err, times)
			want := tc.want
			if want == "" {
				want = tc.err.Error()
			}
			if got := failureText(err); got != want {
				t.Errorf("failureText = %q, want %q", got, want)
			}
		})
	}

	t.Run("control: error 3024 without the file's values", func(t *testing.T) {
		err := database.OnEndpoint(database.EndpointSource, err3024())
		if got := failureText(err); got != err.Error() {
			t.Errorf("failureText = %q, want the error's own text %q: no configured value is known", got, err.Error())
		}
	})
}
