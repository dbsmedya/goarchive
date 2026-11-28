package replication

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	dbsrepl "github.com/dbsmedya/dbsgomysql/pkg/replication"
	mysql "github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/logger"
	"github.com/dbsmedya/goarchive/v3/internal/tuning"
)

// newTestLogger returns a real file-backed JSON logger plus a reader that
// decodes what it has written so far. It deliberately uses the existing logger
// API — a test-only export in a production package is reachable by nothing and
// fails the dead-code guard.
func newTestLogger(t *testing.T) (*logger.Logger, func() []map[string]any) {
	t.Helper()

	path := filepath.Join(t.TempDir(), "gate.log")
	log, err := logger.New(&config.LoggingConfig{
		Level:  "debug",
		Format: "json",
		Output: path,
		// FileOnly keeps the assertions off the console stream.
		FileOnly: true,
	}, logger.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })

	lines := func() []map[string]any {
		_ = log.Sync()
		data, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var out []map[string]any
		for _, l := range bytes.Split(data, []byte("\n")) {
			if len(l) == 0 {
				continue
			}
			var m map[string]any
			if err := json.Unmarshal(l, &m); err != nil {
				t.Fatalf("non-JSON log line %q: %v", l, err)
			}
			out = append(out, m)
		}

		return out
	}

	return log, lines
}

// msgsAt returns every message logged at one level, in order.
func msgsAt(lines []map[string]any, level string) []string {
	var out []string
	for _, m := range lines {
		if m["level"] != level {
			continue
		}
		if s, ok := m["msg"].(string); ok {
			out = append(out, s)
		}
	}

	return out
}

// hasMsg reports whether an exact message was logged at that level.
func hasMsg(lines []map[string]any, level, msg string) bool {
	for _, s := range msgsAt(lines, level) {
		if s == msg {
			return true
		}
	}

	return false
}

// openIdleDB returns a *sql.DB that has never dialed anything: sql.Open only
// validates the DSN, so no server is involved.
func openIdleDB(t *testing.T) *sql.DB {
	t.Helper()

	db, err := sql.Open("mysql", "gate:gate@tcp(127.0.0.1:1)/gate")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	return db
}

func TestGateNewDisabled(t *testing.T) {
	log, lines := newTestLogger(t)

	g, err := New(config.ReplicationConfig{Enabled: false}, nil, log, nil)
	if err != nil {
		t.Fatalf("New returned %v, want nil", err)
	}
	if g == nil {
		t.Fatal("New returned a nil Gate")
	}
	if g.enabled {
		t.Error("gate.enabled = true, want false")
	}

	decoded := lines()
	const want = "Replication monitoring is DISABLED (no replication block enabled)"
	if !hasMsg(decoded, "info", want) {
		t.Errorf("info lines = %#v, want one equal to %q", msgsAt(decoded, "info"), want)
	}
	for _, m := range msgsAt(decoded, "info") {
		if strings.Contains(m, "ENABLED:") {
			t.Errorf("logged %q, want no startup summary for a disabled gate", m)
		}
	}
}

func TestGateNewCountMismatch(t *testing.T) {
	log, _ := newTestLogger(t)

	cfg := config.ReplicationConfig{
		Enabled: true,
		Servers: []config.ReplicationServerConfig{
			{Host: "10.0.0.1", Port: 3306},
			{Host: "10.0.0.2", Port: 3306},
		},
	}

	g, err := New(cfg, []*sql.DB{openIdleDB(t)}, log, nil)
	if err == nil {
		t.Fatal("New returned nil error, want a construction error")
	}
	if g != nil {
		t.Error("New returned a non-nil Gate alongside an error")
	}
	const want = "replication: 2 server configs but 1 connections"
	if err.Error() != want {
		t.Errorf("error = %q, want %q", err.Error(), want)
	}
}

func TestGateNewNilHandle(t *testing.T) {
	log, _ := newTestLogger(t)

	cfg := config.ReplicationConfig{
		Enabled: true,
		Servers: []config.ReplicationServerConfig{
			{Host: "10.0.0.1", Port: 3306},
			{Host: "::1", Port: 3307},
		},
	}

	g, err := New(cfg, []*sql.DB{openIdleDB(t), nil}, log, nil)
	if err == nil {
		t.Fatal("New returned nil error, want a construction error")
	}
	if g != nil {
		t.Error("New returned a non-nil Gate alongside an error")
	}
	if !strings.Contains(err.Error(), "[::1]:3307") {
		t.Errorf("error = %q, want it to name %q", err.Error(), "[::1]:3307")
	}
}

func TestGateNewNilLoggerTolerated(t *testing.T) {
	g, err := New(config.ReplicationConfig{Enabled: false}, nil, nil, nil)
	if err != nil {
		t.Fatalf("New returned %v, want nil", err)
	}
	if g.logger == nil {
		t.Error("gate.logger is nil, want the default logger")
	}
}

func TestGateNewStartupSummary(t *testing.T) {
	log, lines := newTestLogger(t)

	cfg := config.ReplicationConfig{
		Enabled:                   true,
		SecondsBehindSourceWithin: 10,
		CheckInterval:             5,
		CacheTTL:                  15,
		Servers: []config.ReplicationServerConfig{
			{Host: "10.0.0.1", Port: 3306},
			{Host: "::1", Port: 3307, Channels: []string{"", "billing"}},
		},
	}

	g, err := New(cfg, []*sql.DB{openIdleDB(t), openIdleDB(t)}, log, nil)
	if err != nil {
		t.Fatalf("New returned %v, want nil", err)
	}

	if !g.enabled {
		t.Error("gate.enabled = false, want true")
	}
	if got := g.store.Load(); got.SecondsBehindSourceWithin != 10 || got.CheckInterval != 5 {
		t.Errorf("gate store = tolerance %d, interval %d, want the configured 10 and 5", got.SecondsBehindSourceWithin, got.CheckInterval)
	}
	if g.ttl != 15*time.Second {
		t.Errorf("gate.ttl = %s, want 15s", g.ttl)
	}
	if g.now == nil || g.sleep == nil {
		t.Error("gate.now/gate.sleep are nil, want defaulted seams")
	}
	if len(g.servers) != 2 {
		t.Fatalf("gate.servers = %d, want 2", len(g.servers))
	}
	if g.servers[0].id != "10.0.0.1:3306" || g.servers[1].id != "[::1]:3307" {
		t.Errorf("server ids = %q/%q, want %q/%q",
			g.servers[0].id, g.servers[1].id, "10.0.0.1:3306", "[::1]:3307")
	}
	if len(g.servers[0].channels) != 0 {
		t.Errorf("server 0 channels = %#v, want none (all channels)", g.servers[0].channels)
	}
	if len(g.servers[1].channels) != 2 {
		t.Errorf("server 1 channels = %#v, want two", g.servers[1].channels)
	}
	if g.servers[0].reader == nil || g.servers[1].reader == nil {
		t.Error("gate.servers carry nil readers, want an inspector each")
	}

	decoded := lines()
	for _, want := range []string{
		"Replication monitoring ENABLED: 2 server(s), tolerance 10s, interval 5s, cache TTL 15s",
		"  server 10.0.0.1:3306 channels: all",
		"  server [::1]:3307 channels: <default>, billing",
	} {
		if !hasMsg(decoded, "info", want) {
			t.Errorf("info lines = %#v, want one equal to %q", msgsAt(decoded, "info"), want)
		}
	}
	if len(msgsAt(decoded, "error")) != 0 {
		t.Errorf("error lines = %#v, want none", msgsAt(decoded, "error"))
	}
}

// --- WaitForLag fixtures -----------------------------------------------------
//
// Everything below is deterministic: no goroutines, no wall clock, no
// time.Sleep. The clock and sleep seams are injected, so a whole hold-and-
// recover scenario runs in microseconds. The exception is the LAG-1 stop cases,
// whose subject is a context the stop cancels from another goroutine.

// readerResult is one scripted ReplicaStatus response. before, when set, runs
// immediately before the response is returned — the cancellation case uses it
// to kill the context mid-read. block waits for the probe's context to end and
// returns its error, as a probe of a replica whose host is down blocks for the
// connect timeout (LAG-1); grace waits up to grace for the probe's context to
// end, counting a cut, else returns the scripted result.
type readerResult struct {
	snapshot []dbsrepl.ChannelStatus
	err      error
	before   func()
	block    bool
	grace    time.Duration
}

func okRes(snapshot []dbsrepl.ChannelStatus) readerResult {
	return readerResult{snapshot: snapshot}
}

func errRes(err error) readerResult {
	return readerResult{err: err}
}

// fakeReader pops one scripted response per call and repeats its final
// response once the script is exhausted. Every script below therefore ends in
// a response that lets the loop terminate: a repeating failure under a live
// context is a hang, and a test bug by definition. cut counts the probes whose
// context ended under them.
type fakeReader struct {
	responses []readerResult
	calls     int
	cut       int
}

func (r *fakeReader) ReplicaStatus(ctx context.Context) ([]dbsrepl.ChannelStatus, error) {
	i := r.calls
	if i >= len(r.responses) {
		i = len(r.responses) - 1
	}
	r.calls++

	res := r.responses[i]
	if res.before != nil {
		res.before()
	}
	if res.block {
		<-ctx.Done()
		r.cut++

		return nil, ctx.Err()
	}
	if res.grace > 0 {
		select {
		case <-ctx.Done():
			r.cut++

			return nil, ctx.Err()
		case <-time.After(res.grace):
		}
	}

	return res.snapshot, res.err
}

// fakeClock is the injected now() seam.
type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time { return c.t }

type gateHarness struct {
	gate       *Gate
	store      *tuning.Store
	clock      *fakeClock
	sleepCalls int
	lines      func() []map[string]any
}

// newGateHarness builds a Gate over scripted readers. Tolerance is 10s and the
// interval 5s throughout, so every held duration in the assertions is an exact
// multiple of one tick.
func newGateHarness(t *testing.T, ttl time.Duration, readers ...*fakeReader) *gateHarness {
	t.Helper()

	return newStoreHarness(t, ttl, 10, 5, readers...)
}

// newStoreHarness is newGateHarness with the configured tolerance and interval
// (seconds) the gate's store starts at; the gate reads both from the store.
func newStoreHarness(t *testing.T, ttl time.Duration, tolerance, interval int, readers ...*fakeReader) *gateHarness {
	t.Helper()

	log, lines := newTestLogger(t)
	h := &gateHarness{
		clock: &fakeClock{t: time.Date(2026, 8, 19, 12, 0, 0, 0, time.UTC)},
		lines: lines,
		store: tuning.New(tuning.Options{
			Start: tuning.Settings{
				BatchSize: 1000, BatchDeleteSize: 500, SleepSeconds: 1,
				SecondsBehindSourceWithin: tolerance, CheckInterval: interval,
				// A group server of the harness is bounded at 1000 and 1000, which the store holds (GR C7s).
				GroupApplierQueueWithin: 1000, GroupCertifierQueueWithin: 1000,
			},
			Applies: tuning.Applicability{Delete: true, Gate: true, Group: true},
		}),
	}

	servers := make([]server, 0, len(readers))
	for i, r := range readers {
		servers = append(servers, server{id: fmt.Sprintf("replica%d:3306", i+1), reader: r})
	}

	h.gate = &Gate{
		enabled: true,
		servers: servers,
		store:   h.store,
		ttl:     ttl,
		now:     h.clock.now,
		sleep:   h.advance,
		logger:  log,
	}

	// Case 11, enforced for every harness-based scenario: zap attaches a stack
	// trace at Error level, so no line in the gate may be logged at one.
	t.Cleanup(func() {
		if errs := msgsAt(h.lines(), "error"); len(errs) != 0 {
			t.Errorf("error-level lines = %#v, want none anywhere in the gate", errs)
		}
	})

	return h
}

// advance is the default injected sleep: it advances the fake clock, counts
// the call, and reports whether the context died. Nothing blocks.
func (h *gateHarness) advance(ctx context.Context, _ <-chan struct{}, _ <-chan struct{}, d time.Duration) error {
	h.sleepCalls++
	h.clock.t = h.clock.t.Add(d)

	return ctx.Err()
}

func (h *gateHarness) tick(d time.Duration) { h.clock.t = h.clock.t.Add(d) }

func healthySnapshot() []dbsrepl.ChannelStatus {
	return []dbsrepl.ChannelStatus{ch("", "Yes", "Yes", 0, true)}
}

func stoppedSnapshot() []dbsrepl.ChannelStatus {
	return []dbsrepl.ChannelStatus{ch("", "Yes", "No", 0, true)}
}

// countWith counts the messages containing sub.
func countWith(msgs []string, sub string) int {
	n := 0
	for _, m := range msgs {
		if strings.Contains(m, sub) {
			n++
		}
	}

	return n
}

// Task 8's disabled-gate contract, completed here: an inert gate answers
// without reading anything.
func TestGateWaitDisabled(t *testing.T) {
	log, lines := newTestLogger(t)

	g, err := New(config.ReplicationConfig{Enabled: false}, nil, log, nil)
	if err != nil {
		t.Fatalf("New returned %v, want nil", err)
	}
	if err := g.WaitForLag(context.Background(), nil); err != nil {
		t.Errorf("WaitForLag on a disabled gate = %v, want nil", err)
	}
	if n := len(msgsAt(lines(), "warn")); n != 0 {
		t.Errorf("warn lines = %d, want none", n)
	}
}

// Case 1: a passing verdict inside the TTL costs zero round trips.
func TestGateWaitCacheHit(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("first WaitForLag = %v, want nil", err)
	}
	if reader.calls != 1 {
		t.Fatalf("reader calls = %d after the first pass, want 1", reader.calls)
	}

	h.tick(time.Second)
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("second WaitForLag = %v, want nil", err)
	}
	if reader.calls != 1 {
		t.Errorf("reader calls = %d within the TTL, want 1", reader.calls)
	}
	if h.sleepCalls != 0 {
		t.Errorf("sleep calls = %d, want 0", h.sleepCalls)
	}
}

// Case 2: past the TTL the gate reads again.
func TestGateWaitCacheExpiry(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("first WaitForLag = %v, want nil", err)
	}

	h.tick(16 * time.Second)
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("second WaitForLag = %v, want nil", err)
	}
	if reader.calls != 2 {
		t.Errorf("reader calls = %d after the TTL expired, want 2", reader.calls)
	}
}

// Case 3: cache_ttl 0 restores check-every-time behavior.
func TestGateWaitCacheDisabled(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	h := newGateHarness(t, 0, reader)

	for i := range 2 {
		if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
			t.Fatalf("WaitForLag %d = %v, want nil", i+1, err)
		}
	}
	if reader.calls != 2 {
		t.Errorf("reader calls = %d with cache_ttl 0, want 2", reader.calls)
	}
}

// Case 4: a failure is never cached, and the documented bounded detection
// delay is exactly one TTL — the cached pass conceals the new failure until it
// expires, after which the failure is observed and then recovers.
func TestGateWaitFailureNeverCached(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{
		okRes(healthySnapshot()), // call A
		okRes(stoppedSnapshot()), // call C, tick 1
		okRes(healthySnapshot()), // call C, tick 2
	}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("call A = %v, want nil", err)
	}
	if reader.calls != 1 {
		t.Fatalf("reader calls = %d after call A, want 1", reader.calls)
	}

	h.tick(time.Second)
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("call B = %v, want nil", err)
	}
	if reader.calls != 1 {
		t.Errorf("reader calls = %d for the cached call B, want 1", reader.calls)
	}
	if n := len(msgsAt(h.lines(), "warn")); n != 0 {
		t.Errorf("warn lines = %d after the cached call, want none", n)
	}

	h.tick(15 * time.Second)
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("call C = %v, want nil", err)
	}
	if reader.calls != 3 {
		t.Errorf("reader calls = %d after call C, want 3", reader.calls)
	}

	decoded := h.lines()
	if n := countWith(msgsAt(decoded, "warn"), "replication hold:"); n != 1 {
		t.Errorf("hold lines = %d, want 1", n)
	}
	if n := countWith(msgsAt(decoded, "info"), "replication recovered:"); n != 1 {
		t.Errorf("recovery lines = %d, want 1", n)
	}
	if n := countWith(msgsAt(decoded, "info"), "replication gate passed:"); n != 1 {
		t.Errorf("fleet resume lines = %d, want 1", n)
	}
}

// Case 5: hold then recover on a single-server fleet — the exact line shapes,
// and BOTH recovery lines. The same cause 5s later writes no line: a hold line
// repeats once a minute (FLD-4).
func TestGateWaitHoldThenRecover(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()),
		okRes(stoppedSnapshot()),
		okRes(healthySnapshot()),
	}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}

	decoded := h.lines()
	wantWarns := []string{
		"replication hold: server replica1:3306 unhealthy (channel <default>: io=Yes sql=No); job held, retrying in 5s",
	}
	if got := msgsAt(decoded, "warn"); !reflect.DeepEqual(got, wantWarns) {
		t.Errorf("warn lines =\n%#v\nwant\n%#v", got, wantWarns)
	}
	wantInfos := []string{
		"replication recovered: server replica1:3306 healthy; held 10s",
		"replication gate passed: all 1 servers healthy; job resuming after 10s held",
	}
	if got := msgsAt(decoded, "info"); !reflect.DeepEqual(got, wantInfos) {
		t.Errorf("info lines =\n%#v\nwant\n%#v", got, wantInfos)
	}
}

// Case 6: a healthy server is silent while its sick peer holds the fleet.
func TestGateWaitTwoServersOneSick(t *testing.T) {
	a := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	b := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, a, b)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}

	decoded := h.lines()
	all := append(msgsAt(decoded, "warn"), msgsAt(decoded, "info")...)
	if n := countWith(all, "replica1:3306"); n != 0 {
		t.Errorf("lines naming the healthy server = %d, want 0 (%#v)", n, all)
	}
	if got := msgsAt(decoded, "warn"); len(got) != 1 {
		t.Errorf("warn lines = %#v, want exactly one", got)
	}
	wantInfos := []string{
		"replication recovered: server replica2:3306 healthy; held 5s",
		"replication gate passed: all 2 servers healthy; job resuming after 5s held",
	}
	if got := msgsAt(decoded, "info"); !reflect.DeepEqual(got, wantInfos) {
		t.Errorf("info lines =\n%#v\nwant\n%#v", got, wantInfos)
	}
}

// Case 7: one server recovers while another still holds; the gate returns only
// when the whole fleet is healthy. replica1's hold 5s on writes no line inside
// its minute (FLD-4).
func TestGateWaitRecoveryWhileAnotherHolds(t *testing.T) {
	a := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()), okRes(stoppedSnapshot()), okRes(healthySnapshot()),
	}}
	b := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()), okRes(healthySnapshot()), okRes(healthySnapshot()),
	}}
	h := newGateHarness(t, 15*time.Second, a, b)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	if a.calls != 3 || b.calls != 3 {
		t.Errorf("reader calls = %d/%d, want 3/3", a.calls, b.calls)
	}

	decoded := h.lines()
	warns := msgsAt(decoded, "warn")
	if len(warns) != 2 || !strings.Contains(warns[0], "replica1:3306") || !strings.Contains(warns[1], "replica2:3306") {
		t.Fatalf("warn lines = %#v, want the two first hold lines and no repeat inside the minute", warns)
	}
	wantInfos := []string{
		"replication recovered: server replica2:3306 healthy; held 5s",
		"replication recovered: server replica1:3306 healthy; held 10s",
		"replication gate passed: all 2 servers healthy; job resuming after 10s held",
	}
	if got := msgsAt(decoded, "info"); !reflect.DeepEqual(got, wantInfos) {
		t.Errorf("info lines =\n%#v\nwant\n%#v", got, wantInfos)
	}
}

// Case 8: a cause change reports the new cause and the previous one, and does
// NOT reset the held duration. It is written at once, inside the minute of the
// first line, and starts the minute again: the new cause is written next a
// minute after it, not a minute after the first line (FLD-4).
func TestGateWaitCauseChange(t *testing.T) {
	dial := &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}
	responses := []readerResult{okRes(stoppedSnapshot())}
	for range 14 { // unreachable from 5s to 70s
		responses = append(responses, errRes(dial))
	}
	reader := &fakeReader{responses: append(responses, okRes(healthySnapshot()))}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}

	decoded := h.lines()
	warns := msgsAt(decoded, "warn")
	if len(warns) != 3 {
		t.Fatalf("warn lines = %#v, want three: the first, the change at 5s, the new cause again at 65s", warns)
	}
	if !strings.Contains(warns[1], "unreachable") {
		t.Errorf("second warn = %q, want the new cause", warns[1])
	}
	if !strings.Contains(warns[1], "(was: unhealthy; held 5s)") {
		t.Errorf("second warn = %q, want %q", warns[1], "(was: unhealthy; held 5s)")
	}
	if !strings.Contains(warns[2], "unreachable") || !strings.HasSuffix(warns[2], "retrying in 5s (held 1m5s)") {
		t.Errorf("third warn = %q, want the new cause a minute after the change, held 1m5s", warns[2])
	}
	wantInfos := []string{
		"replication recovered: server replica1:3306 healthy; held 1m15s",
		"replication gate passed: all 1 servers healthy; job resuming after 1m15s held",
	}
	if got := msgsAt(decoded, "info"); !reflect.DeepEqual(got, wantInfos) {
		t.Errorf("info lines =\n%#v\nwant\n%#v", got, wantInfos)
	}
}

// heldFor scripts a reader: n failing probes, then healthy.
func heldFor(n int) *fakeReader {
	r := &fakeReader{}
	for range n {
		r.responses = append(r.responses, okRes(stoppedSnapshot()))
	}
	r.responses = append(r.responses, okRes(healthySnapshot()))

	return r
}

// TestGateHoldRepeatsOnceAMinute (FLD-4): while a server's cause stays the same, its hold line is
// written again on the first failing probe a minute or more after its last one. Probed every 5s
// for 125s, the lines are at the first probe, at one minute and at two, each with the time held
// so far; the probes between write none.
func TestGateHoldRepeatsOnceAMinute(t *testing.T) {
	reader := heldFor(26) // failing at 0s, 5s, ..., 125s
	h := newGateHarness(t, 0, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	const line = "replication hold: server replica1:3306 unhealthy (channel <default>: io=Yes sql=No); job held, retrying in 5s"
	want := []string{line, line + " (held 1m0s)", line + " (held 2m0s)"}
	if got := msgsAt(h.lines(), "warn"); !reflect.DeepEqual(got, want) {
		t.Errorf("warn lines =\n%#v\nwant\n%#v", got, want)
	}
	wantInfos := []string{
		"replication recovered: server replica1:3306 healthy; held 2m10s",
		"replication gate passed: all 1 servers healthy; job resuming after 2m10s held",
	}
	if got := msgsAt(h.lines(), "info"); reader.calls != 27 || !reflect.DeepEqual(got, wantInfos) {
		t.Errorf("reads = %d, info lines = %#v: want 27 probes, and %#v", reader.calls, got, wantInfos)
	}
}

// TestGateHoldRepeatsOnEachServersMinute (FLD-4): two servers whose holds began at different
// probes each repeat on their own minute: replica1 from 0s, at 60s and 120s; replica2 from 20s,
// at 80s.
func TestGateHoldRepeatsOnEachServersMinute(t *testing.T) {
	a := heldFor(26) // failing at 0s to 125s
	b := &fakeReader{}
	for i := range 26 { // healthy at 0s to 15s, failing at 20s to 125s
		if i < 4 {
			b.responses = append(b.responses, okRes(healthySnapshot()))
		} else {
			b.responses = append(b.responses, okRes(stoppedSnapshot()))
		}
	}
	b.responses = append(b.responses, okRes(healthySnapshot()))
	h := newGateHarness(t, 0, a, b)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	line := func(n int) string {
		return fmt.Sprintf("replication hold: server replica%d:3306 unhealthy (channel <default>: io=Yes sql=No); job held, retrying in 5s", n)
	}
	want := []string{line(1), line(2), line(1) + " (held 1m0s)", line(2) + " (held 1m0s)", line(1) + " (held 2m0s)"}
	if got := msgsAt(h.lines(), "warn"); !reflect.DeepEqual(got, want) {
		t.Errorf("warn lines =\n%#v\nwant\n%#v", got, want)
	}
}

// TestGateHoldAtALongIntervalWritesEveryProbe (FLD-4): with a check_interval of two minutes and no
// wait cut short, every failing probe is a minute or more after the last line, so each writes one.
func TestGateHoldAtALongIntervalWritesEveryProbe(t *testing.T) {
	h := newStoreHarness(t, 0, 10, 120, heldFor(3))

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	const line = "replication hold: server replica1:3306 unhealthy (channel <default>: io=Yes sql=No); job held, retrying in 2m0s"
	want := []string{line, line + " (held 2m0s)", line + " (held 4m0s)"}
	if got := msgsAt(h.lines(), "warn"); !reflect.DeepEqual(got, want) {
		t.Errorf("warn lines =\n%#v\nwant\n%#v", got, want)
	}
}

// Case 9: a relapse inside one call is a fresh hold — new entry line, and the
// held duration restarts from it.
func TestGateWaitRelapseWithinOneCall(t *testing.T) {
	a := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()),
		okRes(healthySnapshot()),
		okRes(stoppedSnapshot()),
		okRes(healthySnapshot()),
	}}
	b := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()),
		okRes(stoppedSnapshot()),
		okRes(stoppedSnapshot()),
		okRes(healthySnapshot()),
	}}
	h := newGateHarness(t, 15*time.Second, a, b)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	if a.calls != 4 || b.calls != 4 {
		t.Errorf("reader calls = %d/%d, want 4/4", a.calls, b.calls)
	}

	decoded := h.lines()
	warns := msgsAt(decoded, "warn")
	infos := msgsAt(decoded, "info")

	// An entry line carries no "(held ...)" suffix; an ongoing one does.
	entryA, ongoingA := 0, 0
	for _, m := range warns {
		if !strings.Contains(m, "replica1:3306") {
			continue
		}
		if strings.Contains(m, "held ") {
			ongoingA++
		} else {
			entryA++
		}
	}
	if entryA != 2 {
		t.Errorf("entry holds for replica1 = %d, want 2 (%#v)", entryA, warns)
	}
	if ongoingA != 0 {
		t.Errorf("ongoing holds for replica1 = %d, want 0 (%#v)", ongoingA, warns)
	}

	entryB := 0
	for _, m := range warns {
		if strings.Contains(m, "replica2:3306") && !strings.Contains(m, "held ") {
			entryB++
		}
	}
	if entryB != 1 {
		t.Errorf("entry holds for replica2 = %d, want 1 (%#v)", entryB, warns)
	}

	wantInfos := []string{
		"replication recovered: server replica1:3306 healthy; held 5s",
		"replication recovered: server replica1:3306 healthy; held 5s",
		"replication recovered: server replica2:3306 healthy; held 15s",
		"replication gate passed: all 2 servers healthy; job resuming after 15s held",
	}
	if !reflect.DeepEqual(infos, wantInfos) {
		t.Errorf("info lines =\n%#v\nwant\n%#v", infos, wantInfos)
	}
}

// Case 10: cancellation observed right after a read returns — no
// classification, no hold line, and sleep is never reached.
func TestGateWaitCancelAfterRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{responses: []readerResult{{
		snapshot: stoppedSnapshot(),
		before:   cancel,
	}}}
	h := newGateHarness(t, 15*time.Second, reader)

	err := h.gate.WaitForLag(ctx, nil)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitForLag = %v, want context.Canceled", err)
	}
	if reader.calls != 1 {
		t.Errorf("reader calls = %d, want 1", reader.calls)
	}
	decoded := h.lines()
	if n := len(msgsAt(decoded, "warn")); n != 0 {
		t.Errorf("warn lines = %#v, want none — the read was aborted, not classified",
			msgsAt(decoded, "warn"))
	}
	if h.sleepCalls != 0 {
		t.Errorf("sleep calls = %d, want 0", h.sleepCalls)
	}
}

// Case 10b: cancellation during the inter-tick sleep leaves the loop through
// the sleep seam, which is genuinely exercised.
func TestGateWaitCancelDuringSleep(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)
	h.gate.sleep = func(context.Context, <-chan struct{}, <-chan struct{}, time.Duration) error {
		h.sleepCalls++
		cancel()

		return context.Canceled
	}

	err := h.gate.WaitForLag(ctx, nil)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitForLag = %v, want context.Canceled", err)
	}
	if h.sleepCalls != 1 {
		t.Errorf("sleep calls = %d, want 1", h.sleepCalls)
	}
	if n := len(msgsAt(h.lines(), "warn")); n != 1 {
		t.Errorf("warn lines = %d, want the single entry hold", n)
	}
}

// LAG-1: a stop ends a hold, never a pass. stopLine is the one line a stop logs.
const stopLine = "replication hold ended by a stop request"

func closedStop() chan struct{} {
	stop := make(chan struct{})
	close(stop)

	return stop
}

// Stop closed before the call, first probe unhealthy: the hold line, then the stop line with
// held 0s and ErrStopped; no sleep.
//
// The script ends healthy, as every fixture's must: before the fix the loop ignores the stop,
// probes again and passes, and the test fails on its assertions instead of spinning.
func TestGateStopBeforeCallHolds(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	h := newGateHarness(t, 0, reader)

	err := h.gate.WaitForLag(context.Background(), closedStop())

	if !errors.Is(err, ErrStopped) {
		t.Fatalf("WaitForLag = %v, want ErrStopped", err)
	}
	warns := msgsAt(h.lines(), "warn")
	if countWith(warns, "replication hold: server replica1:3306") != 1 || !reflect.DeepEqual(warns[len(warns)-1], stopLine+"; job held 0s") {
		t.Errorf("warn lines = %#v, want the hold line, then %q", warns, stopLine+"; job held 0s")
	}
	if h.sleepCalls != 0 || reader.calls != 1 {
		t.Errorf("sleep calls = %d, probes = %d, want 0 and 1", h.sleepCalls, reader.calls)
	}
}

// Stop closed before the call, first probe healthy: a pass, cached, and no stop line.
func TestGateStopNeverCutsAPass(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), closedStop()); err != nil {
		t.Fatalf("WaitForLag = %v, want nil: a stop never cuts a pass short", err)
	}
	if err := h.gate.WaitForLag(context.Background(), closedStop()); err != nil || reader.calls != 1 {
		t.Errorf("second call = %v after %d probes, want the cached pass", err, reader.calls)
	}
	if n := len(msgsAt(h.lines(), "warn")); n != 0 {
		t.Errorf("warn lines = %#v, want none", msgsAt(h.lines(), "warn"))
	}
}

// The first probe of a call runs on ctx alone: a stop while it is under way does not cut it,
// and its healthy result passes.
func TestGateStopDuringFirstProbe(t *testing.T) {
	stop := make(chan struct{})
	reader := &fakeReader{responses: []readerResult{{
		snapshot: healthySnapshot(), before: func() { close(stop) }, grace: 100 * time.Millisecond,
	}}}
	h := newGateHarness(t, 0, reader)

	if err := h.gate.WaitForLag(context.Background(), stop); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}
	if reader.cut != 0 {
		t.Errorf("the first probe was cut by the stop; it must run on ctx alone")
	}
}

// In a hold, a stop during a probe that blocks ends the call at once: ErrStopped, the stop
// line, and no cause logged for the aborted probe. Before the fix the second probe runs on
// the Background context and never returns: the 5-second bound fails the test, leaving that
// goroutine blocked until the test binary exits.
func TestGateStopDuringHeldProbe(t *testing.T) {
	stop := make(chan struct{})
	reader := &fakeReader{responses: []readerResult{
		okRes(stoppedSnapshot()),
		{block: true, before: func() { close(stop) }},
	}}
	h := newGateHarness(t, 0, reader)

	done := make(chan error, 1)
	go func() { done <- h.gate.WaitForLag(context.Background(), stop) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WaitForLag still blocked 5 s after a stop during a held probe")
	}
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("WaitForLag = %v, want ErrStopped", err)
	}
	warns := msgsAt(h.lines(), "warn")
	if countWith(warns, "replication hold: server") != 1 || countWith(warns, stopLine) != 1 {
		t.Errorf("warn lines = %#v, want one hold line (the first probe's) and the stop line", warns)
	}
}

// In the first round of a call over a fleet, once one server has reported unhealthy, the
// call is a hold: a stop during the next server's blocking probe ends it at once, not when
// that probe returns (Fable final review F1). Each script ends in a response that lets the
// loop terminate.
func TestGateStopDuringFirstRoundSecondProbe(t *testing.T) {
	stop := make(chan struct{})
	a := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	b := &fakeReader{responses: []readerResult{{block: true, before: func() { close(stop) }}, okRes(healthySnapshot())}}
	h := newGateHarness(t, 0, a, b)

	done := make(chan error, 1)
	go func() { done <- h.gate.WaitForLag(context.Background(), stop) }()
	var err error
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("WaitForLag still blocked 5 s after a stop during the second server's probe in a hold")
	}
	if !errors.Is(err, ErrStopped) {
		t.Fatalf("WaitForLag = %v, want ErrStopped", err)
	}
	warns := msgsAt(h.lines(), "warn")
	if countWith(warns, "replication hold: server replica1:3306") != 1 || countWith(warns, "replication hold: server replica2:3306") != 0 || countWith(warns, stopLine) != 1 {
		t.Errorf("warn lines = %#v, want replica1's hold line and the stop line only", warns)
	}
}

// A stop during the sleep ends the hold without another probe.
func TestGateStopDuringSleep(t *testing.T) {
	stop := make(chan struct{})
	// Ends healthy so that, before the fix, the loop's second probe passes and the test fails
	// on its assertions.
	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	h := newGateHarness(t, 0, reader)
	h.gate.sleep = func(_ context.Context, _ <-chan struct{}, _ <-chan struct{}, d time.Duration) error {
		h.sleepCalls++
		h.tick(d)
		close(stop)

		return nil
	}

	err := h.gate.WaitForLag(context.Background(), stop)

	if !errors.Is(err, ErrStopped) {
		t.Fatalf("WaitForLag = %v, want ErrStopped", err)
	}
	if reader.calls != 1 {
		t.Errorf("probes = %d, want 1: a stop during the sleep ends the hold without probing again", reader.calls)
	}
	if !hasMsg(h.lines(), "warn", stopLine+"; job held 5s") {
		t.Errorf("warn lines = %#v, want %q", msgsAt(h.lines(), "warn"), stopLine+"; job held 5s")
	}
}

// A second signal that lands with the first during the sleep wins: with stop closed and ctx
// cancelled when the loop resumes, the context error and no stop line, whichever the sleep
// returned (Codex MR R1). The seam returns nil, as the production sleep does when its stop
// arm is chosen.
func TestGateCancelledDuringSleepWithStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	stop := make(chan struct{})
	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	h := newGateHarness(t, 0, reader)
	h.gate.sleep = func(context.Context, <-chan struct{}, <-chan struct{}, time.Duration) error {
		h.sleepCalls++
		close(stop)
		cancel()

		return nil
	}

	err := h.gate.WaitForLag(ctx, stop)

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("WaitForLag = %v, want context.Canceled: the second signal outranks the first", err)
	}
	if countWith(msgsAt(h.lines(), "warn"), stopLine) != 0 {
		t.Errorf("warn lines = %#v, want no stop line", msgsAt(h.lines(), "warn"))
	}
}

// The same through the production sleep, whose select may choose either ready arm: every
// call returns the context error (Codex MR R1 measured 35 of 64 calls returning the stop).
func TestGateCancelledDuringProductionSleepWithStop(t *testing.T) {
	for i := 0; i < 64; i++ {
		ctx, cancel := context.WithCancel(context.Background())
		stop := make(chan struct{})
		reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
		h := newGateHarness(t, 0, reader)
		h.gate.sleep = func(ctx context.Context, stop2 <-chan struct{}, wake <-chan struct{}, d time.Duration) error {
			close(stop)
			cancel()

			return sleepUntil(ctx, stop2, wake, d)
		}

		err := h.gate.WaitForLag(ctx, stop)
		cancel()

		if !errors.Is(err, context.Canceled) {
			t.Fatalf("call %d: WaitForLag = %v, want context.Canceled", i, err)
		}
	}
}

// In a hold, a stop that arrives during a probe ends the call even when the probe returns
// healthy before the stop aborts it: no pass, no "gate passed" line, nothing cached (Codex
// MR R2). For one server, and for the last server of a fleet.
func TestGateStopDuringHeldHealthyProbe(t *testing.T) {
	for _, tc := range []struct {
		name    string
		readers func(stop chan struct{}) []*fakeReader
	}{
		{"one server", func(stop chan struct{}) []*fakeReader {
			return []*fakeReader{{responses: []readerResult{
				okRes(stoppedSnapshot()),
				{snapshot: healthySnapshot(), before: func() { close(stop) }},
				okRes(healthySnapshot()),
			}}}
		}},
		{"the last server of two", func(stop chan struct{}) []*fakeReader {
			return []*fakeReader{
				{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}},
				{responses: []readerResult{okRes(healthySnapshot()), {snapshot: healthySnapshot(), before: func() { close(stop) }}, okRes(healthySnapshot())}},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stop := make(chan struct{})
			readers := tc.readers(stop)
			h := newGateHarness(t, 15*time.Second, readers...)

			err := h.gate.WaitForLag(context.Background(), stop)

			if !errors.Is(err, ErrStopped) {
				t.Fatalf("WaitForLag = %v, want ErrStopped: the call was holding when the stop arrived", err)
			}
			if countWith(msgsAt(h.lines(), "warn"), stopLine) != 1 || countWith(msgsAt(h.lines(), "info"), "replication gate passed") != 0 {
				t.Errorf("lines = warn %#v, info %#v; want the stop line and no gate-passed line",
					msgsAt(h.lines(), "warn"), msgsAt(h.lines(), "info"))
			}
			calls := readers[0].calls
			if err := h.gate.WaitForLag(context.Background(), nil); err != nil || readers[0].calls == calls {
				t.Errorf("next call = %v after %d probes of the first server, want a fresh probe: the stopped call cached no pass", err, readers[0].calls-calls)
			}
		})
	}
}

// A second signal wins: with ctx cancelled and stop closed, the context error.
func TestGateCancelledAndStopped(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot())}}
	h := newGateHarness(t, 0, reader)

	err := h.gate.WaitForLag(ctx, closedStop())

	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrStopped) {
		t.Fatalf("WaitForLag = %v, want context.Canceled", err)
	}
}

// A disabled gate and a fresh cached pass return nil whatever stop holds.
func TestGateStopDisabledAndCached(t *testing.T) {
	if err := (&Gate{enabled: false}).WaitForLag(context.Background(), closedStop()); err != nil {
		t.Errorf("disabled gate = %v, want nil", err)
	}
	reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	if err := h.gate.WaitForLag(context.Background(), closedStop()); err != nil {
		t.Errorf("cached pass with a stop = %v, want nil", err)
	}
}

// Case 11, stated non-vacuously: a scenario that logs plenty still logs
// nothing at Error level, whatever the cause.
func TestGateWaitNeverLogsErrorLevel(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{
		errRes(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}),
		errRes(errors.New("malformed packet")),
		okRes(stoppedSnapshot()),
		okRes(healthySnapshot()),
	}}
	h := newGateHarness(t, 15*time.Second, reader)

	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatalf("WaitForLag = %v, want nil", err)
	}

	decoded := h.lines()
	if n := len(msgsAt(decoded, "warn")); n != 3 {
		t.Errorf("warn lines = %#v, want three", msgsAt(decoded, "warn"))
	}
	if n := len(msgsAt(decoded, "error")); n != 0 {
		t.Errorf("error lines = %#v, want none", msgsAt(decoded, "error"))
	}
	for _, m := range decoded {
		if _, ok := m["stacktrace"]; ok {
			t.Errorf("log line %v carries a stack trace, want none", m)
		}
	}
}

// TestGateInvalidStatusNeverPasses exercises the real WaitForLag loop for
// every fail-closed status shape used by the purge replication witnesses. A
// bad observation must consume a sleep/read cycle; only a later healthy
// observation may release the same call.
func TestGateInvalidStatusNeverPasses(t *testing.T) {
	cases := []struct {
		name string
		bad  readerResult
	}{
		{name: "stopped", bad: okRes(stoppedSnapshot())},
		{name: "null-lag", bad: okRes([]dbsrepl.ChannelStatus{ch("", "Yes", "Yes", 0, false)})},
		{name: "query-error", bad: errRes(&mysql.MySQLError{Number: 1227, Message: "denied"})},
		{name: "unreachable", bad: errRes(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reader := &fakeReader{responses: []readerResult{tc.bad, okRes(healthySnapshot())}}
			h := newGateHarness(t, 0, reader)

			if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
				t.Fatalf("WaitForLag = %v, want recovery on the same call", err)
			}
			if reader.calls != 2 {
				t.Errorf("reader calls = %d, want 2 (bad observation then healthy)", reader.calls)
			}
			if h.sleepCalls != 1 {
				t.Errorf("sleep calls = %d, want 1 (bad status must hold)", h.sleepCalls)
			}
			if got := countWith(msgsAt(h.lines(), "warn"), "replication hold:"); got != 1 {
				t.Errorf("hold lines = %d, want 1", got)
			}
			if got := countWith(msgsAt(h.lines(), "info"), "replication gate passed:"); got != 1 {
				t.Errorf("gate-passed lines = %d, want 1 after recovery", got)
			}
		})
	}

	t.Run("healthy", func(t *testing.T) {
		reader := &fakeReader{responses: []readerResult{okRes(healthySnapshot())}}
		h := newGateHarness(t, 0, reader)

		if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
			t.Fatalf("WaitForLag = %v, want nil", err)
		}
		if reader.calls != 1 {
			t.Errorf("reader calls = %d, want 1", reader.calls)
		}
		if h.sleepCalls != 0 {
			t.Errorf("sleep calls = %d, want 0 for a healthy fleet", h.sleepCalls)
		}
		if got := countWith(msgsAt(h.lines(), "warn"), "replication hold:"); got != 0 {
			t.Errorf("hold lines = %d, want 0", got)
		}
	})
}

// TestGateInvalidStatusCancellation proves an indefinitely unhealthy status
// never becomes a cached pass: cancellation during the first retry sleep is
// returned for every bad-state class.
func TestGateInvalidStatusCancellation(t *testing.T) {
	cases := []struct {
		name string
		bad  readerResult
	}{
		{name: "stopped", bad: okRes(stoppedSnapshot())},
		{name: "null-lag", bad: okRes([]dbsrepl.ChannelStatus{ch("", "Yes", "Yes", 0, false)})},
		{name: "query-error", bad: errRes(&mysql.MySQLError{Number: 1227, Message: "denied"})},
		{name: "unreachable", bad: errRes(&net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			reader := &fakeReader{responses: []readerResult{tc.bad}}
			h := newGateHarness(t, 0, reader)
			h.gate.sleep = func(context.Context, <-chan struct{}, <-chan struct{}, time.Duration) error {
				h.sleepCalls++
				cancel()
				return context.Canceled
			}

			err := h.gate.WaitForLag(ctx, nil)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("WaitForLag = %v, want context.Canceled", err)
			}
			if reader.calls != 1 || h.sleepCalls != 1 {
				t.Errorf("reader/sleep calls = %d/%d, want 1/1", reader.calls, h.sleepCalls)
			}
			if !h.gate.lastPass.IsZero() {
				t.Errorf("lastPass = %v, want zero after cancelled hold", h.gate.lastPass)
			}
			if got := countWith(msgsAt(h.lines(), "warn"), "replication hold:"); got != 1 {
				t.Errorf("hold lines = %d, want 1", got)
			}
		})
	}
}

// TestGateRecoveryIsLive (spec §3.3): with a file log's tee, a hold's end reaches stderr like
// the hold, so the console never ends on "held".
func TestGateRecoveryIsLive(t *testing.T) {
	reader := &fakeReader{responses: []readerResult{okRes(stoppedSnapshot()), okRes(healthySnapshot())}}
	h := newGateHarness(t, 15*time.Second, reader)
	var errb bytes.Buffer
	// At level error: the hold and its end are live, so the level hides neither (Codex MR R1).
	log, err := logger.New(&config.LoggingConfig{Level: "error", Format: "json", Output: filepath.Join(t.TempDir(), "tee.log")},
		logger.Options{Stderr: &errb, Tee: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	h.gate.logger = log
	if err := h.gate.WaitForLag(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
	got := errb.String()
	for _, w := range []string{"WARN  replication hold:", "INFO  replication recovered: server replica1:3306 healthy", "INFO  replication gate passed:"} {
		if !strings.Contains(got, w) {
			t.Errorf("tee lacks %q:\n%s", w, got)
		}
	}
}
