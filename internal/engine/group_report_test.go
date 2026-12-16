package engine

import (
	"slices"
	"strings"
	"testing"

	dbsrepl "github.com/dbsmedya/dbsgomysql/pkg/replication"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
	"github.com/dbsmedya/goarchive/v3/internal/preflight"
)

// groupReports picks each Group Replication report out of an observed log: the entry that is exactly
// "Group Replication:", and the entries after it that begin with two spaces.
func groupReports(all []observer.LoggedEntry) [][]observer.LoggedEntry {
	var reports [][]observer.LoggedEntry
	in := false
	for _, le := range all {
		switch {
		case le.Message == "Group Replication:":
			reports, in = append(reports, []observer.LoggedEntry{le}), true
		case in && strings.HasPrefix(le.Message, "  "):
			reports[len(reports)-1] = append(reports[len(reports)-1], le)
		default:
			in = false
		}
	}
	return reports
}

// reportLine is the message of the report's entry that begins with prefix, empty when it has none.
func reportLine(report []observer.LoggedEntry, prefix string) string {
	for _, le := range report {
		if strings.HasPrefix(le.Message, prefix) {
			return le.Message
		}
	}
	return ""
}

// TestRunLogsTheGroupReportOnce: a run's log carries spec §4.7's block for a member source as one
// entry per line (FLD-3), each at info level with the logger's job field, in the block's order and
// with each line's leading spaces; for a plain pair it carries nothing (GR C2). validate and
// dry-run print the block instead.
func TestRunLogsTheGroupReportOnce(t *testing.T) {
	proc := config.ProcessingConfig{BatchSize: 1000, BatchDeleteSize: 500}
	member := &preflight.Result{Group: preflight.Group{
		Source: dbsrepl.GroupReplication{PluginStatus: "ACTIVE", GroupName: "8a94f357-0000-4000-8000-0000000000aa",
			TransactionSizeLimit: 150000000, TransactionSizeLimitKnown: true},
		Members: []dbsrepl.GroupMember{{MemberID: "11111111-1111-4111-8111-111111111111", State: "ONLINE", Role: "PRIMARY", Self: true}},
	}}
	for _, tc := range []struct {
		name string
		res  *preflight.Result
		want []string
	}{{"a member source", member, strings.Split(member.GroupReport(proc), "\n")}, {"a plain pair", &preflight.Result{}, nil}} {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zapcore.DebugLevel)
			logGroupReport(&logger.Logger{SugaredLogger: zap.New(core).Sugar().With("job", "archive_docs")}, tc.res, proc)
			var got []string
			for _, e := range logs.All() {
				got = append(got, e.Message)
				if e.Level != zapcore.InfoLevel || e.ContextMap()["job"] != "archive_docs" {
					t.Errorf("entry %q: level %s, fields %v, want info with job archive_docs", e.Message, e.Level, e.ContextMap())
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("log entries = %q, want %q", got, tc.want)
			}
			if tc.want == nil {
				return
			}
			if reports := groupReports(logs.All()); len(reports) != 1 || len(reports[0]) != 4 ||
				!strings.HasPrefix(reportLine(reports[0], "  source:"), "  source:      member of group ") ||
				reportLine(reports[0], "  sizes:") != "  sizes:       batch_size 1000, batch_delete_size 500 (each transaction must fit the limit of its side)" {
				t.Errorf("reports = %v, want one of four entries: the header, source, destination and sizes", reports)
			}
		})
	}
}
