package control

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dbsmedya/goarchive/v3/internal/tuning"
)

// The status (spec §4.8): the state word by its precedence, the counters, the fields of
// status-json and the labelled lines of status, read from the four sources without a write.

var (
	statusStart = time.Date(2026, 11, 15, 12, 0, 0, 0, time.UTC)
	statusNow   = statusStart.Add(6*time.Minute + 2*time.Second)
)

// statusFixture is a run of 6m02s that is held for 2m10s by a replica 42 s behind a tolerance of
// 10, as the spec's example is, with batch_delete_size lowered from 500 to 100.
type statusFixture struct {
	store    *tuning.Store
	tracker  *fakeTracker
	gate     *fakeGate
	shutdown *fakeShutdown
	view     *view
}

func newStatusFixture(t *testing.T, applies tuning.Applicability) *statusFixture {
	t.Helper()
	store, _ := newTestStore(t, applies)
	f := &statusFixture{store: store, tracker: &fakeTracker{}, gate: &fakeGate{}, shutdown: &fakeShutdown{}}
	f.tracker.set(TrackerStatus{
		Phase: PhaseRunning, Step: "delete", Table: "order_details",
		Batches: 13, Roots: 12000, RowsCopied: 64920, RowsDeleted: 61500,
		Tables: []TableCounts{{Name: "orders", Copied: 12000, Deleted: 11000}, {Name: "order_details", Copied: 52920, Deleted: 50500}},
	})
	lag := int64(42)
	f.gate.set(GateRecord{
		HoldingSince: statusNow.Add(-2*time.Minute - 10*time.Second),
		LastPass:     statusNow.Add(-5 * time.Minute),
		Servers: []ServerVerdict{{
			Server: "replica1.internal:3306", Cause: "unhealthy", Detail: "channel <default>: lag=42s tolerance=10s",
			Lag: &lag, Tolerance: 10, CheckedAt: statusNow.Add(-3 * time.Second),
		}},
	})
	f.view = &view{
		info: Info{
			Version: "0.0.0-test", Job: "archive_old_orders", JobType: "archive",
			ConfigFile: "/etc/goarchive/archiver.yaml", PID: 4242, StartedAt: statusStart,
			ReplicationEnabled: true, CacheTTL: 15,
		},
		socket:   "/home/archiver/.goarchive/run/archive_old_orders.sock",
		store:    store,
		tracker:  f.tracker,
		gate:     f.gate,
		shutdown: f.shutdown,
		now:      func() time.Time { return statusNow },
	}
	return f
}

func (f *statusFixture) json(t *testing.T) map[string]any {
	t.Helper()
	line, err := f.view.jsonLine()
	if err != nil {
		t.Fatal(err)
	}
	if strings.ContainsAny(line, "\n\r") {
		t.Fatalf("status-json is not one line: %q", line)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(line), &out); err != nil {
		t.Fatalf("status-json is not JSON: %v\n%s", err, line)
	}
	return out
}

// TestStatusStates (spec §4.8): one state word, by this precedence: ending, stopping, held,
// paused, recovering, running, starting. A pause requested while a batch is in flight shows
// `running` with the pause listed as requested; `paused` means the run is actually waiting.
func TestStatusStates(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(f *statusFixture)
		want  string
	}{
		{"starting", func(f *statusFixture) { f.tracker.set(TrackerStatus{Phase: PhaseStarting}); f.gate.set(GateRecord{}) }, "starting"},
		{"running", func(f *statusFixture) { f.gate.set(GateRecord{}) }, "running"},
		{"recovering", func(f *statusFixture) {
			f.tracker.set(TrackerStatus{Phase: PhaseRecovering})
			f.gate.set(GateRecord{})
		}, "recovering"},
		{"paused", func(f *statusFixture) {
			f.tracker.set(TrackerStatus{Phase: PhaseRunning, WaitingSince: statusNow.Add(-time.Minute)})
			f.gate.set(GateRecord{})
		}, "paused"},
		{"paused beats recovering", func(f *statusFixture) {
			f.tracker.set(TrackerStatus{Phase: PhaseRecovering, WaitingSince: statusNow.Add(-time.Minute)})
			f.gate.set(GateRecord{})
		}, "paused"},
		{"held", func(f *statusFixture) {}, "held"},
		{"held beats paused", func(f *statusFixture) {
			f.tracker.set(TrackerStatus{Phase: PhaseRunning, WaitingSince: statusNow.Add(-time.Minute)})
		}, "held"},
		{"stopping by a socket stop", func(f *statusFixture) {
			if _, err := f.store.Stop(testPeer); err != nil {
				t.Fatal(err)
			}
		}, "stopping"},
		{"stopping by a signal", func(f *statusFixture) { f.shutdown.set(true) }, "stopping"},
		{"ending", func(f *statusFixture) { f.shutdown.set(true); f.store.Terminal() }, "ending"},
	} {
		f := newStatusFixture(t, archiveApplies)
		tc.setup(f)
		if got := f.json(t)["state"]; got != tc.want {
			t.Errorf("%s: state = %v, want %s", tc.name, got, tc.want)
		}
		if first := f.view.text()[0]; !strings.Contains(first, ": "+tc.want) {
			t.Errorf("%s: the summary line %q does not carry the state word", tc.name, first)
		}
	}
}

// TestStatusPauseRequested: a socket pause set while a batch is in flight is listed as requested
// and the state stays `running`; once the loop is waiting the state is `paused` and since when.
func TestStatusPauseRequested(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	f.gate.set(GateRecord{})
	if _, err := f.store.Pause(testPeer); err != nil {
		t.Fatal(err)
	}
	j := f.json(t)
	pause := j["pause"].(map[string]any)
	if j["state"] != "running" || !sameStrings(pause["requested"], "socket") || pause["waiting_since"] != nil {
		t.Errorf("a pause requested in flight: state %v, pause %v, want running, [socket], waiting_since null", j["state"], pause)
	}
	f.tracker.set(TrackerStatus{Phase: PhaseRunning, WaitingSince: statusNow.Add(-90 * time.Second), Sentinel: true})
	j = f.json(t)
	pause = j["pause"].(map[string]any)
	if j["state"] != "paused" || !sameStrings(pause["requested"], "socket", "sentinel") || pause["waiting_since"] != statusNow.Add(-90*time.Second).Format(time.RFC3339) {
		t.Errorf("a waiting loop: state %v, pause %v, want paused, [socket sentinel], waiting_since", j["state"], pause)
	}
}

func sameStrings(v any, want ...string) bool {
	list, ok := v.([]any)
	if !ok || len(list) != len(want) {
		return false
	}
	for i := range want {
		if list[i] != want[i] {
			return false
		}
	}
	return true
}

// TestStatusJSON (spec §4.8, §7 row 8's JSON half): one object with every field the spec names,
// the protocol version among them, times in RFC 3339 UTC and durations in seconds.
func TestStatusJSON(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	f.view.info.SentinelFile = "/var/run/goarchive/pause"
	if _, err := f.store.Set(tuning.BatchDeleteSize, "100", testPeer); err != nil {
		t.Fatal(err)
	}
	f.tracker.set(TrackerStatus{
		Phase: PhaseRunning, Step: "delete", Table: "order_details",
		Batches: 13, Roots: 12000, RootsSkipped: 2, RootsRecovered: 7, RowsCopied: 64920, RowsDeleted: 61500,
		Tables:   []TableCounts{{Name: "orders", Copied: 12000, Deleted: 11000}},
		Estimate: &Estimate{Roots: 20000, Percent: 60, ETA: 4 * time.Minute, ETAKnown: true},
	})
	j := f.json(t)

	for key, want := range map[string]any{
		"protocol": float64(1), "version": "0.0.0-test", "job": "archive_old_orders", "job_type": "archive",
		"config_file": "/etc/goarchive/archiver.yaml", "pid": float64(4242),
		"socket":     "/home/archiver/.goarchive/run/archive_old_orders.sock",
		"started_at": "2026-11-15T12:00:00Z", "now": "2026-11-15T12:06:02Z", "elapsed_seconds": float64(362),
		"state": "held", "stop_requested": false, "changes": float64(1),
	} {
		if j[key] != want {
			t.Errorf("%s = %v (%T), want %v", key, j[key], j[key], want)
		}
	}
	if got := j["activity"]; !equalJSON(got, map[string]any{"step": "delete", "table": "order_details"}) {
		t.Errorf("activity = %v", got)
	}
	if got := j["counters"]; !equalJSON(got, map[string]any{"batches": 13.0, "roots": 12000.0, "roots_skipped": 2.0, "roots_recovered": 7.0, "rows_copied": 64920.0, "rows_deleted": 61500.0}) {
		t.Errorf("counters = %v", got)
	}
	if got := j["tables"]; !equalJSON(got, map[string]any{"orders": map[string]any{"copied": 12000.0, "deleted": 11000.0}}) {
		t.Errorf("tables = %v", got)
	}
	if got := j["progress"]; !equalJSON(got, map[string]any{"roots_estimate": 20000.0, "percent": 60.0, "eta": 240.0}) {
		t.Errorf("progress = %v", got)
	}
	if got := j["pause"]; !equalJSON(got, map[string]any{"requested": []any{}, "waiting_since": nil, "sentinel_file": "/var/run/goarchive/pause"}) {
		t.Errorf("pause = %v", got)
	}
	hold := j["hold"].(map[string]any)
	if hold["since"] != "2026-11-15T12:03:52Z" {
		t.Errorf("hold.since = %v", hold["since"])
	}
	if servers := hold["servers"].([]any); len(servers) != 1 || servers[0].(map[string]any)["server"] != "replica1.internal:3306" {
		t.Errorf("hold.servers = %v", hold["servers"])
	}

	settings := j["settings"].(map[string]any)
	if len(settings) != 6 {
		t.Errorf("settings has %d entries, want the six a gated archive run accepts: %v", len(settings), settings)
	}
	if got := settings["batch_delete_size"]; !equalJSON(got, map[string]any{"value": 100.0, "configured": 500.0}) {
		t.Errorf("batch_delete_size = %v", got)
	}
	if got := settings["sleep_seconds"]; !equalJSON(got, map[string]any{"value": 1.0, "configured": 1.0}) {
		t.Errorf("sleep_seconds = %v", got)
	}
	if _, has := settings["cache_ttl"]; has {
		t.Error("settings lists cache_ttl, which is no setting")
	}

	repl := j["replication"].(map[string]any)
	if repl["enabled"] != true || repl["used"] != true || repl["cache_ttl"] != 15.0 || repl["last_pass_at"] != "2026-11-15T12:01:02Z" {
		t.Errorf("replication = %v", repl)
	}
	server := repl["servers"].([]any)[0].(map[string]any)
	for key, want := range map[string]any{
		"server": "replica1.internal:3306", "healthy": false, "cause": "unhealthy",
		"detail": "channel <default>: lag=42s tolerance=10s", "lag_seconds": 42.0, "tolerance": 10.0,
		"checked_at": "2026-11-15T12:05:59Z",
	} {
		if server[key] != want {
			t.Errorf("replication.servers[0].%s = %v, want %v", key, server[key], want)
		}
	}
}

func equalJSON(a, b any) bool {
	x, _ := json.Marshal(a)
	y, _ := json.Marshal(b)
	return string(x) == string(y)
}

// TestStatusJSONNulls: what a run does not have is null, not absent: no hold, no estimate, no wait,
// a server never probed, a lag that is NULL.
func TestStatusJSONNulls(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	f.tracker.set(TrackerStatus{Phase: PhaseStarting})
	f.gate.set(GateRecord{Servers: []ServerVerdict{{Server: "replica1:3306"}}})
	j := f.json(t)
	for _, key := range []string{"hold", "progress", "activity"} {
		if v, has := j[key]; !has || v != nil {
			t.Errorf("%s = %v (present %v), want null", key, v, has)
		}
	}
	repl := j["replication"].(map[string]any)
	if repl["last_pass_at"] != nil {
		t.Errorf("last_pass_at = %v, want null", repl["last_pass_at"])
	}
	server := repl["servers"].([]any)[0].(map[string]any)
	if server["checked_at"] != nil || server["lag_seconds"] != nil {
		t.Errorf("a server never probed: %v, want checked_at and lag_seconds null", server)
	}
	if pause := j["pause"].(map[string]any); pause["waiting_since"] != nil {
		t.Errorf("waiting_since = %v, want null", pause["waiting_since"])
	} else if _, has := pause["sentinel_file"]; has {
		t.Error("sentinel_file is present for a run without one")
	}
}

// TestStatusSettingsFollowApplicability (spec §4.4): the snapshot's settings hold only the settings
// the run accepts, and the replication object says whether the gate is used.
func TestStatusSettingsFollowApplicability(t *testing.T) {
	for _, tc := range []struct {
		name    string
		applies tuning.Applicability
		want    int
		used    bool
	}{
		{"all", archiveApplies, 6, true},
		{"all, with a group server in the gate", groupApplies, 8, true},
		{"no gate", noGateApplies, 4, false},
		{"copy-only", copyOnlyApplies, 2, false},
	} {
		f := newStatusFixture(t, tc.applies)
		if !tc.used {
			f.view.gate = nil
		}
		j := f.json(t)
		if got := len(j["settings"].(map[string]any)); got != tc.want {
			t.Errorf("%s: %d settings, want %d", tc.name, got, tc.want)
		}
		if got := j["replication"].(map[string]any)["used"]; got != tc.used {
			t.Errorf("%s: replication.used = %v, want %v", tc.name, got, tc.used)
		}
	}
}

// TestStatusText (spec §4.8): the first body line is the summary and the rest is the same content
// in labelled lines. The spec's example lines come first, as it shows them and in its order; the
// content its JSON has that the example does not show follows them: the replication gate, the
// changes accepted, and the per-table counts. (progress is one more line, when there is an
// estimate; TestStatusTextOtherStates shows it.)
func TestStatusText(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	if _, err := f.store.Set(tuning.BatchDeleteSize, "100", testPeer); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(f.view.text(), "\n")
	want := strings.Join([]string{
		"archive_old_orders (archive): held 2m10s, batch 13, roots 12000, copied 64920, deleted 61500, elapsed 6m02s",
		"  run:       pid 4242, config /etc/goarchive/archiver.yaml",
		"  socket:    /home/archiver/.goarchive/run/archive_old_orders.sock",
		"  activity:  delete on order_details",
		"  hold:      replica1.internal:3306 unhealthy (channel <default>: lag=42s tolerance=10s), checked 3s ago",
		"  pause:     none",
		"  settings:  batch_size 1000   batch_delete_size 100 (configured 500)   sleep_seconds 1   delete_sleep_seconds 0",
		"             seconds_behind_source_within 10   check_interval 5",
		"  version:   0.0.0-test (protocol 1)",
		"  time:      started 2026-11-15T12:00:00Z, now 2026-11-15T12:06:02Z",
		"  stop:      not requested",
		"  replication: enabled, used, cache_ttl 15s, last pass 5m00s ago (2026-11-15T12:01:02Z)",
		"               replica1.internal:3306 unhealthy (channel <default>: lag=42s tolerance=10s), lag 42s, tolerance 10s, checked 3s ago (2026-11-15T12:05:59Z)",
		"  changes:   1 accepted runtime change",
		"  roots:     skipped 0, recovered 0",
		"  tables:    orders copied 12000, deleted 11000",
		"             order_details copied 52920, deleted 50500",
	}, "\n")
	if got != want {
		t.Errorf("status text:\n%s\nwant:\n%s", got, want)
	}
}

// TestStatusTextReplication: the replication line says whether the replication block is enabled and
// whether this run uses the gate; for a run that does, the configured cache_ttl, when the last pass
// was, and one line per server with its last verdict and when it was checked.
func TestStatusTextReplication(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	lag := int64(0)
	checked := statusNow.Add(-3 * time.Second)
	f.gate.set(GateRecord{Servers: []ServerVerdict{
		{Server: "replica2:3306", Healthy: true, Lag: &lag, Tolerance: 10, CheckedAt: checked},
		{Server: "replica3:3306", Cause: "unreachable", Detail: "dial tcp: connection refused", Tolerance: 10, CheckedAt: checked},
		{Server: "replica4:3306"},
	}})
	text := strings.Join(f.view.text(), "\n")
	for _, want := range []string{
		"  replication: enabled, used, cache_ttl 15s, last pass never",
		"               replica2:3306 healthy, lag 0s, tolerance 10s, checked 3s ago (2026-11-15T12:05:59Z)",
		"               replica3:3306 unreachable (dial tcp: connection refused), lag unknown, tolerance 10s, checked 3s ago (2026-11-15T12:05:59Z)",
		"               replica4:3306 not checked yet",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("status text lacks %q:\n%s", want, text)
		}
	}

	// Enabled in the file, but this run does not use the gate (a copy-only job): said so.
	f = newStatusFixture(t, copyOnlyApplies)
	f.view.gate = nil
	if got := strings.Join(f.view.text(), "\n"); !strings.Contains(got, "  replication: enabled, not used by this run") {
		t.Errorf("a run that does not use the gate:\n%s", got)
	}
	f.view.info.ReplicationEnabled = false
	if got := strings.Join(f.view.text(), "\n"); !strings.Contains(got, "  replication: not enabled") {
		t.Errorf("a run without replication:\n%s", got)
	}
}

// TestStatusTextTail: after the spec's example lines come replication, changes, progress (only when
// there is an estimate) and tables (only when there is a table), in that order; a run that has
// accepted nothing says `none`.
func TestStatusTextTail(t *testing.T) {
	f := newStatusFixture(t, noGateApplies)
	f.view.gate = nil
	f.tracker.set(TrackerStatus{Phase: PhaseRunning, Estimate: &Estimate{Roots: 20000, Percent: 60, ETA: 4 * time.Minute, ETAKnown: true},
		Tables: []TableCounts{{Name: "orders", Copied: 1, Deleted: 2}}})
	text := strings.Join(f.view.text(), "\n")
	last := -1
	for _, label := range []string{"  settings:", "  replication:", "  changes:   none", "  progress:  about 20000 roots, 60%, ETA 4m00s", "  tables:    orders copied 1, deleted 2"} {
		at := strings.Index(text, label)
		if at < 0 || at < last {
			t.Fatalf("%q is not after the lines before it (at %d, after %d):\n%s", label, at, last, text)
		}
		last = at
	}

	// Without an estimate and without a table those two lines are absent.
	f.tracker.set(TrackerStatus{Phase: PhaseRunning})
	text = strings.Join(f.view.text(), "\n")
	for _, label := range []string{"  progress:", "  tables:"} {
		if strings.Contains(text, label) {
			t.Errorf("status text has %q with nothing to say:\n%s", label, text)
		}
	}
	if !strings.Contains(text, "  changes:   none") {
		t.Errorf("a run with no change:\n%s", text)
	}
	if _, err := f.store.Set(tuning.BatchSize, "10", testPeer); err != nil {
		t.Fatal(err)
	}
	if _, err := f.store.Pause(testPeer); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(f.view.text(), "\n"); !strings.Contains(got, "  changes:   2 accepted runtime changes") {
		t.Errorf("two accepted changes:\n%s", got)
	}
}

// TestStatusTextOtherStates: a run that is not held says so in its words, and the optional lines
// appear only when there is something to say.
func TestStatusTextOtherStates(t *testing.T) {
	f := newStatusFixture(t, noGateApplies)
	f.view.gate = nil
	f.tracker.set(TrackerStatus{
		Phase: PhaseRunning, WaitingSince: statusNow.Add(-4 * time.Minute), Sentinel: true,
		Estimate: &Estimate{Roots: 20000, Percent: 60, ETA: 4 * time.Minute, ETAKnown: true},
	})
	if _, err := f.store.Pause(testPeer); err != nil {
		t.Fatal(err)
	}
	text := strings.Join(f.view.text(), "\n")
	for _, want := range []string{
		"paused 4m00s,",
		"  activity:  none",
		"  hold:      none",
		"  pause:     waiting for 4m00s (control socket, sentinel file)",
		"  progress:  about 20000 roots, 60%, ETA 4m00s",
	} {
		if !strings.Contains(text, want) {
			t.Errorf("status text lacks %q:\n%s", want, text)
		}
	}
	if strings.Contains(text, "seconds_behind_source_within") {
		t.Errorf("status text lists a gate setting for a run without the gate:\n%s", text)
	}

	f = newStatusFixture(t, noGateApplies)
	f.view.gate = nil
	if _, err := f.store.Pause(testPeer); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(strings.Join(f.view.text(), "\n"), "  pause:     requested (control socket)") {
		t.Errorf("a pause not yet waited on: %s", strings.Join(f.view.text(), "\n"))
	}
}

// TestStatusIsPure (spec §4.8): a status read changes nothing and asks each source once.
func TestStatusIsPure(t *testing.T) {
	f := newStatusFixture(t, archiveApplies)
	before := f.store.Load()
	f.json(t)
	f.view.text()
	if f.store.Load() != before {
		t.Error("a status read replaced the store's snapshot")
	}
	if f.gate.n != 2 {
		t.Errorf("the gate's record was read %d times for two renderings, want 2", f.gate.n)
	}
}

// TestFormatDuration: the status shows whole seconds, as 6m02s and 2m10s; under a minute just the
// seconds, from an hour the hours too.
func TestFormatDuration(t *testing.T) {
	for _, tc := range []struct {
		d    time.Duration
		want string
	}{
		{0, "0s"}, {900 * time.Millisecond, "0s"}, {5 * time.Second, "5s"}, {59 * time.Second, "59s"},
		{time.Minute, "1m00s"}, {2*time.Minute + 10*time.Second, "2m10s"}, {6*time.Minute + 2*time.Second, "6m02s"},
		{time.Hour, "1h00m00s"}, {3*time.Hour + 4*time.Minute + 5*time.Second, "3h04m05s"}, {-time.Second, "0s"},
	} {
		if got := FormatDuration(tc.d); got != tc.want {
			t.Errorf("FormatDuration(%v) = %q, want %q", tc.d, got, tc.want)
		}
	}
}

// TestStatusEstimateWithoutAnETA: an estimate whose ETA cannot be told yet (no root done, or past the
// estimate) says so, not 0s: status-json has `eta` null and the text says the ETA is unknown.
func TestStatusEstimateWithoutAnETA(t *testing.T) {
	f := newStatusFixture(t, noGateApplies)
	f.view.gate = nil
	f.tracker.set(TrackerStatus{Phase: PhaseRunning, Estimate: &Estimate{Roots: 20000, Percent: 0}})
	progress := f.json(t)["progress"].(map[string]any)
	if progress["roots_estimate"] != 20000.0 || progress["percent"] != 0.0 {
		t.Errorf("progress = %v", progress)
	}
	if v, has := progress["eta"]; !has || v != nil {
		t.Errorf("eta = %v (present %v), want null", v, has)
	}
	if text := strings.Join(f.view.text(), "\n"); !strings.Contains(text, "  progress:  about 20000 roots, 0%, ETA unknown") {
		t.Errorf("status text:\n%s\nwant the ETA said to be unknown", text)
	}
}

// TestStatusTextCoversTheJSON (Codex batch 2 finding 4; spec §4.8, the same-content ruling): the text
// says everything status-json says, in labelled lines, however the run is. Every top-level field of the
// JSON has a rule here that names what its text must contain; a field with no rule fails the test, so a
// field added to the JSON cannot be left out of the text unnoticed. The scenarios give the counters
// nonzero skipped and recovered counts, and cover a running, a recovering, a paused and an ending run
// (where the state word hides the stop request and the hold) and a run that does not use the gate.
func TestStatusTextCoversTheJSON(t *testing.T) {
	counted := func(f *statusFixture, ts TrackerStatus) {
		ts.Batches, ts.Roots, ts.RootsSkipped, ts.RootsRecovered = 13, 12000, 4, 120
		ts.RowsCopied, ts.RowsDeleted = 64920, 61500
		ts.Tables = []TableCounts{{Name: "orders", Copied: 12000, Deleted: 11000}}
		f.tracker.set(ts)
	}
	healthy := func(f *statusFixture) {
		lag := int64(3)
		f.gate.set(GateRecord{LastPass: statusNow.Add(-time.Minute), Servers: []ServerVerdict{
			{Server: "replica1:3306", Healthy: true, Lag: &lag, Tolerance: 10, CheckedAt: statusNow.Add(-2 * time.Second)}}})
	}
	for _, sc := range []struct {
		name  string
		setup func(f *statusFixture)
	}{
		{"running", func(f *statusFixture) {
			healthy(f)
			counted(f, TrackerStatus{Phase: PhaseRunning, Step: "copy", Table: "orders",
				Estimate: &Estimate{Roots: 20000, Percent: 60, ETA: 4 * time.Minute, ETAKnown: true}})
		}},
		{"recovery", func(f *statusFixture) {
			healthy(f)
			counted(f, TrackerStatus{Phase: PhaseRecovering, Step: "delete", Table: "orders"})
		}},
		{"paused, with a sentinel file and a change", func(f *statusFixture) {
			healthy(f)
			f.view.info.SentinelFile = "/var/run/goarchive/pause"
			counted(f, TrackerStatus{Phase: PhaseRunning, WaitingSince: statusNow.Add(-4 * time.Minute), Sentinel: true})
			if _, err := f.store.Pause(testPeer); err != nil {
				t.Fatal(err)
			}
			if _, err := f.store.Set(tuning.BatchDeleteSize, "100", testPeer); err != nil {
				t.Fatal(err)
			}
		}},
		{"ending, held and stopped (the state word hides both)", func(f *statusFixture) {
			counted(f, TrackerStatus{Phase: PhaseRunning, Step: "delete", Table: "orders"})
			f.shutdown.set(true)
			f.store.Terminal()
		}},
		{"held, with verdicts that are not about lag and were judged by another tolerance", func(f *statusFixture) {
			counted(f, TrackerStatus{Phase: PhaseRunning, Step: "delete", Table: "orders"})
			three, forty := int64(3), int64(40)
			f.gate.set(GateRecord{
				HoldingSince: statusNow.Add(-90 * time.Second), LastPass: statusNow.Add(-time.Hour),
				Servers: []ServerVerdict{
					// A stopped SQL thread: the detail says nothing of the lag (3) or the tolerance (17) it was judged by.
					{Server: "replica2:3306", Cause: "unhealthy", Detail: "channel <default>: io=Yes sql=No", Lag: &three, Tolerance: 17, CheckedAt: statusNow.Add(-4 * time.Second)},
					{Server: "replica3:3306", Cause: "unreachable", Detail: "dial tcp: connection refused", Tolerance: 17, CheckedAt: statusNow.Add(-4 * time.Second)},
					{Server: "replica4:3306", Healthy: true, Lag: &forty, Tolerance: 60, CheckedAt: statusNow.Add(-4 * time.Second)},
					{Server: "replica5:3306"},
				},
			})
		}},
		{"a gated fleet with group servers: healthy, unhealthy, a failed read and never probed", func(f *statusFixture) {
			counted(f, TrackerStatus{Phase: PhaseRunning, Step: "delete", Table: "orders"})
			f.view.info.GroupApplierQueueWithin, f.view.info.GroupCertifierQueueWithin = ip(1000), ip(500)
			checked := statusNow.Add(-3 * time.Second)
			f.gate.set(GateRecord{HoldingSince: statusNow.Add(-90 * time.Second), LastPass: statusNow.Add(-time.Hour), Servers: []ServerVerdict{
				{Server: "replica1:3306", Type: "async", Healthy: true, Lag: i64(0), Tolerance: 10, CheckedAt: checked},
				{Server: "gr2:3306", Type: "group", Healthy: true, Tolerance: 10, CheckedAt: checked, ApplierQueue: i64(12), CertifierQueue: i64(3)},
				{Server: "gr3:3306", Type: "group", Cause: "unhealthy", Detail: "GROUP_REPLICATION_APPLIER_QUEUE_WITHIN: over", Tolerance: 10, CheckedAt: checked, ApplierQueue: i64(4210), CertifierQueue: i64(0)},
				{Server: "gr4:3306", Type: "group", Cause: "unreadable", Detail: "denied", Tolerance: 10, CheckedAt: checked},
				{Server: "gr5:3306", Type: "group"},
			}})
		}},
		{"a run that does not use the gate, replication enabled", func(f *statusFixture) {
			f.view.gate = nil
			counted(f, TrackerStatus{Phase: PhaseRunning})
		}},
		{"a run that does not use the gate, replication not enabled", func(f *statusFixture) {
			f.view.gate = nil
			f.view.info.ReplicationEnabled = false
			counted(f, TrackerStatus{Phase: PhaseRunning})
		}},
		// status-json reports the configured group bounds whenever a group server is listed, so the text must say them
		// where the gate is unused too (Codex batch 1, finding 2): a copy-only run, and a block that is not enabled.
		{"a run that does not use the gate, replication enabled, with group bounds", func(f *statusFixture) {
			f.view.gate = nil
			f.view.info.GroupApplierQueueWithin, f.view.info.GroupCertifierQueueWithin = ip(1000), ip(500)
			counted(f, TrackerStatus{Phase: PhaseRunning})
		}},
		{"a run that does not use the gate, replication not enabled, with group bounds", func(f *statusFixture) {
			f.view.gate = nil
			f.view.info.ReplicationEnabled = false
			f.view.info.GroupApplierQueueWithin, f.view.info.GroupCertifierQueueWithin = ip(1000), ip(500)
			counted(f, TrackerStatus{Phase: PhaseRunning})
		}},
	} {
		t.Run(sc.name, func(t *testing.T) {
			f := newStatusFixture(t, archiveApplies)
			sc.setup(f)
			j, text := f.json(t), strings.Join(f.view.text(), "\n")
			for field, needles := range statusParityNeedles(t, f, j) {
				for _, n := range needles {
					if !textHas(text, n) {
						t.Errorf("status-json's %q is not in the text: no %q in:\n%s", field, strings.ReplaceAll(n, "\x00", " ... "), text)
					}
				}
			}
		})
	}
}

// statusParityNeedles maps every top-level field of a status-json object to the strings its text must
// contain. A field without a rule is reported, so the rules cannot fall behind the JSON.
func statusParityNeedles(t *testing.T, f *statusFixture, j map[string]any) map[string][]string {
	t.Helper()
	num := func(v any) int64 { return int64(v.(float64)) }
	str := func(v any) string { return v.(string) }
	at := func(v any) time.Time {
		ts, err := time.Parse(time.RFC3339, str(v))
		if err != nil {
			t.Fatalf("%v is not a time: %v", v, err)
		}
		return ts
	}
	now := at(j["now"])
	obj := func(k string) map[string]any { m, _ := j[k].(map[string]any); return m }

	needles := map[string][]string{}
	needles["protocol"] = []string{fmt.Sprintf("(protocol %d)", num(j["protocol"]))}
	needles["version"] = []string{"  version:   " + str(j["version"])}
	needles["job"] = []string{str(j["job"]) + " (" + str(j["job_type"]) + "): "}
	needles["job_type"] = nil // with the job, in the summary
	needles["config_file"] = []string{"config " + str(j["config_file"])}
	needles["pid"] = []string{fmt.Sprintf("pid %d", num(j["pid"]))}
	needles["socket"] = []string{"  socket:    " + str(j["socket"])}
	needles["started_at"] = []string{"started " + str(j["started_at"])}
	needles["now"] = []string{"now " + str(j["now"])}
	needles["elapsed_seconds"] = []string{"elapsed " + FormatDuration(time.Duration(j["elapsed_seconds"].(float64)*float64(time.Second)))}
	needles["state"] = []string{"): " + str(j["state"])}
	if j["stop_requested"].(bool) {
		needles["stop_requested"] = []string{"  stop:      requested"}
	} else {
		needles["stop_requested"] = []string{"  stop:      not requested"}
	}

	if a := obj("activity"); a == nil {
		needles["activity"] = []string{"  activity:  none"}
	} else if table, ok := a["table"].(string); ok {
		needles["activity"] = []string{"  activity:  " + str(a["step"]) + " on " + table}
	} else {
		needles["activity"] = []string{"  activity:  " + str(a["step"])}
	}

	p := obj("pause")
	req, _ := p["requested"].([]any)
	for _, r := range req {
		switch str(r) {
		case "socket":
			needles["pause"] = append(needles["pause"], "control socket")
		case "sentinel":
			needles["pause"] = append(needles["pause"], "sentinel file")
		}
	}
	if w, ok := p["waiting_since"].(string); ok {
		needles["pause"] = append(needles["pause"], "waiting for "+FormatDuration(now.Sub(at(w))))
	}
	if len(req) == 0 && p["waiting_since"] == nil {
		needles["pause"] = append(needles["pause"], "  pause:     none")
	}
	if sf, ok := p["sentinel_file"].(string); ok {
		needles["pause"] = append(needles["pause"], sf)
	}

	if h := obj("hold"); h == nil {
		needles["hold"] = []string{"  hold:      none"}
	} else {
		since := at(h["since"])
		if j["state"] == "held" {
			needles["hold"] = append(needles["hold"], "held "+FormatDuration(now.Sub(since)))
		} else {
			needles["hold"] = append(needles["hold"], str(h["since"])) // the state word hides it
		}
		for _, s := range h["servers"].([]any) {
			needles["hold"] = append(needles["hold"], str(s.(map[string]any)["server"]))
		}
	}

	c := obj("counters")
	needles["counters"] = []string{
		fmt.Sprintf("batch %d, roots %d, copied %d, deleted %d", num(c["batches"]), num(c["roots"]), num(c["rows_copied"]), num(c["rows_deleted"])),
		fmt.Sprintf("  roots:     skipped %d, recovered %d", num(c["roots_skipped"]), num(c["roots_recovered"])),
	}
	for name, v := range obj("tables") {
		tc := v.(map[string]any)
		needles["tables"] = append(needles["tables"], fmt.Sprintf("%s copied %d, deleted %d", name, num(tc["copied"]), num(tc["deleted"])))
	}
	if pr := obj("progress"); pr != nil {
		needles["progress"] = []string{fmt.Sprintf("about %d roots, %.0f%%", num(pr["roots_estimate"]), pr["percent"].(float64))}
	} else {
		needles["progress"] = nil
	}
	for k := range obj("settings") {
		item := k + " " + f.store.Load().Text(tuning.Key(k))
		if configured := f.store.Start().Text(tuning.Key(k)); configured != f.store.Load().Text(tuning.Key(k)) {
			item += " (configured " + configured + ")"
		}
		needles["settings"] = append(needles["settings"], item)
	}

	r := obj("replication")
	word := "not enabled"
	if r["enabled"].(bool) {
		word = "enabled"
	}
	needles["replication"] = []string{"  replication: " + word, fmt.Sprintf("cache_ttl %ds", num(r["cache_ttl"]))}
	if r["enabled"].(bool) && !r["used"].(bool) {
		needles["replication"] = append(needles["replication"], "not used by this run")
	}
	if lp, ok := r["last_pass_at"].(string); ok {
		needles["replication"] = append(needles["replication"], lp)
	}
	if a, ok := r["group_applier_queue_within"].(float64); ok {
		needles["replication"] = append(needles["replication"], fmt.Sprintf("applier %d", int64(a)), fmt.Sprintf("certifier %d", int64(r["group_certifier_queue_within"].(float64))))
	}
	for _, v := range r["servers"].([]any) {
		sv := v.(map[string]any)
		name := str(sv["server"])
		if sv["healthy"] == nil {
			needles["replication"] = append(needles["replication"], name+" not checked yet")
			continue
		}
		if sv["type"] == "group" {
			// A group server's line says its verdict, its detail and its two queues instead of a lag and a tolerance.
			queue := func(k string) string {
				if sv[k] == nil {
					return "unknown"
				}
				return fmt.Sprint(num(sv[k]))
			}
			// each queue is said with the bound it was judged by, where the verdict names one
			bound := func(k string) string {
				if sv[k] == nil {
					return ""
				}
				return fmt.Sprintf(" (bound %d)", num(sv[k]))
			}
			parts := []string{name, "applier queue " + queue("applier_queue") + bound("applier_queue_within"),
				"certifier queue " + queue("certifier_queue") + bound("certifier_queue_within"), "checked ", str(sv["checked_at"])}
			if cause := str(sv["cause"]); cause != "" {
				parts = append(parts, " "+cause+" (", str(sv["detail"]))
			} else {
				parts = append(parts, name+" healthy")
			}
			needles["replication"] = append(needles["replication"], strings.Join(parts, "\x00"))
			continue
		}
		// One line says it all: the server, its verdict and the detail of a cause, the measured lag or
		// that it is unknown, the tolerance it was judged by (not the current setting) and when.
		lag := "lag unknown"
		if sv["lag_seconds"] != nil {
			lag = fmt.Sprintf("lag %ds", num(sv["lag_seconds"]))
		}
		parts := []string{name, lag, fmt.Sprintf("tolerance %ds", num(sv["tolerance"])), "checked ", str(sv["checked_at"])}
		if cause := str(sv["cause"]); cause != "" {
			parts = append(parts, " "+cause+" (", str(sv["detail"]))
		} else {
			parts = append(parts, name+" healthy")
		}
		needles["replication"] = append(needles["replication"], strings.Join(parts, "\x00"))
	}
	needles["changes"] = []string{changesText(uint64(num(j["changes"])))}

	for field := range j {
		if _, ok := needles[field]; !ok {
			t.Errorf("status-json has the field %q and the parity test has no rule for it: put it in the text and add its rule", field)
		}
	}
	return needles
}

// textHas reports whether text holds needle; a needle with NUL separators holds when one line of the
// text contains every part, so that a verdict's fields must be on the verdict's own line.
func textHas(text, needle string) bool {
	parts := strings.Split(needle, "\x00")
	if len(parts) == 1 {
		return strings.Contains(text, needle)
	}
	for _, line := range strings.Split(text, "\n") {
		all := true
		for _, p := range parts {
			all = all && strings.Contains(line, p)
		}
		if all {
			return true
		}
	}
	return false
}
