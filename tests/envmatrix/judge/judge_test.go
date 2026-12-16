package main

import (
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/dbsmedya/goarchive/v3/tests/envmatrix/witness"
)

// stream concatenates testdata fixtures: real `go test -json` output of small packages,
// captured once with the paths rewritten (pass, fail, nested, nestedok, panic, timeout,
// build, skip, wantonly, interrupted, parent, parent-go126).
func stream(t *testing.T, names ...string) io.Reader {
	t.Helper()
	var b strings.Builder
	for _, n := range names {
		data, err := os.ReadFile(filepath.Join("testdata", n+".json"))
		if err != nil {
			t.Fatal(err)
		}
		b.Write(data)
	}
	return strings.NewReader(b.String())
}

// TestJudge (M7c-2 P2): a row meets its expectation only when every failing leaf test cites
// an expected code ("refuse:") or nothing fails ("pass"), and nothing panicked, timed out or
// failed to build.
func TestJudge(t *testing.T) {
	cases := []struct {
		name, expect string
		fixtures     []string
		ok           bool
		reason       string // a substring of one reason when !ok
	}{
		{"clean pass", "pass", []string{"pass"}, true, ""},
		{"a skip is not a failure", "pass", []string{"skip"}, true, ""},
		{"a failure under pass", "pass", []string{"fail"}, false, "jfix/fail TestA"},
		{"one failure cites nothing", "refuse:MAX_ALLOWED_PACKET_CHECK", []string{"fail"}, false, "jfix/fail TestB cites no expected code"},
		{"every leaf cites a code", "refuse:A_CHECK|B_CHECK", []string{"nestedok"}, true, ""},
		{"a leaf cites another code", "refuse:A_CHECK", []string{"nestedok"}, false, "jfix/nestedok TestA/two cites no expected code"},
		{"a parent's output does not count for its leaf", "refuse:SOURCE_SELECT_PERMISSION_CHECK|JOB_SCHEMA_PERMISSION_CHECK", []string{"nested"}, false, "jfix/nested TestA/two cites no expected code"},
		{"a panic fails any row", "refuse:A_CHECK", []string{"panic"}, false, "panic"},
		{"a timeout fails the row", "pass", []string{"timeout"}, false, "timed out"},
		{"a build failure fails the row", "pass", []string{"build"}, false, "package jfix/build failed"},
		{"many packages", "refuse:A_CHECK|B_CHECK", []string{"pass", "skip", "nestedok"}, true, ""},
		// Fable M7c-2 review F1: a code the test only wants is no citation; the run said
		// something else. B_CHECK is cited by the error itself, before its "want".
		{"a wanted code is no citation", "refuse:A_CHECK|B_CHECK", []string{"wantonly"}, false, "jfix/wantonly TestA cites no expected code"},
		{"a cited code before its want", "refuse:B_CHECK", []string{"wantonly"}, false, "jfix/wantonly TestA cites no expected code"},
		// Codex M7c-2 review B2: a stream cut off after a passing test (the process group
		// killed) has started a test and a package that never finished.
		{"an interrupted stream", "pass", []string{"interrupted"}, false, "jfix/interrupted TestLast started but did not finish"},
		{"an interrupted package", "pass", []string{"interrupted"}, false, "package jfix/interrupted started but did not finish"},
		// Codex M7c-2 review B3: a parent's own assertion fails beside a child's named
		// refusal; the parent's line must cite a code too. Captured with go1.27 and with
		// go1.26.8, which marks no OutputType.
		{"a parent's own assertion", "refuse:MAX_ALLOWED_PACKET_CHECK", []string{"parent"}, false, "jfix/parent TestParent cites no expected code"},
		{"a parent's own assertion, go1.26", "refuse:MAX_ALLOWED_PACKET_CHECK", []string{"parent-go126"}, false, "jfix/parent TestParent cites no expected code"},
		{"a parent's own assertion under pass", "pass", []string{"parent-go126"}, false, "jfix/parent TestParent failed"},
		{"a parent's log is no assertion", "refuse:JOB_SCHEMA_PERMISSION_CHECK|SOURCE_SELECT_PERMISSION_CHECK", []string{"nested"}, false, "jfix/nested TestA/two cites no expected code"},
		{"no events", "pass", nil, false, "no test ran"},
		{"empty refuse", "refuse:", []string{"pass"}, false, "expectation"},
		{"unknown expectation", "maybe", []string{"pass"}, false, "expectation"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			v := Judge(c.expect, stream(t, c.fixtures...))
			if v.OK != c.ok {
				t.Fatalf("OK = %v, want %v; reasons %q", v.OK, c.ok, v.Reasons)
			}
			if c.ok && len(v.Reasons) != 0 {
				t.Errorf("reasons %q on a row that is OK", v.Reasons)
			}
			if !c.ok && !strings.Contains(strings.Join(v.Reasons, "\n"), c.reason) {
				t.Errorf("reasons %q lack %q", v.Reasons, c.reason)
			}
		})
	}
}

// TestJudgeCounts: the counts are of test results at every level, as M7c-1's summaries
// counted them, and the failing list names leaves only.
func TestJudgeCounts(t *testing.T) {
	v := Judge("refuse:A_CHECK|B_CHECK", stream(t, "pass", "skip", "nestedok"))
	if v.Pass != 3 || v.Fail != 3 || v.Skip != 1 {
		t.Errorf("pass/fail/skip = %d/%d/%d, want 3/3/1", v.Pass, v.Fail, v.Skip)
	}
	if want := []string{"jfix/nestedok TestA/one", "jfix/nestedok TestA/two"}; !reflect.DeepEqual(v.Failing, want) {
		t.Errorf("failing = %q, want %q", v.Failing, want)
	}
}

// TestJudgeWantIsNoCitation (Fable M7c-2 review F1): in wantonly, TestB's error cites
// B_CHECK before its "want nil", and TestA only wants A_CHECK. Under refuse:B_CHECK
// exactly TestA is uncited.
func TestJudgeWantIsNoCitation(t *testing.T) {
	v := Judge("refuse:A_CHECK|B_CHECK", stream(t, "wantonly"))
	if len(v.Reasons) != 1 || !strings.Contains(v.Reasons[0], "TestA cites no expected code") {
		t.Errorf("reasons = %q, want exactly TestA uncited", v.Reasons)
	}
}

// TestJudgeExit (Codex M7c-2 review B2): the runner hands the judge go test's exit status,
// which must agree with the stream: 0 with no failure, 1 with one, and anything else (a
// signal, a crash) fails the row whatever the stream says.
func TestJudgeExit(t *testing.T) {
	for _, c := range []struct {
		name, expect, fixture string
		exit                  int
		ok                    bool
		reason                string
	}{
		{"clean pass, exit 0", "pass", "pass", 0, true, ""},
		{"clean pass, exit 1", "pass", "pass", 1, false, "go test exited 1 with no failure in its stream"},
		{"named refusals, exit 1", "refuse:A_CHECK|B_CHECK", "nestedok", 1, true, ""},
		{"named refusals, exit 0", "refuse:A_CHECK|B_CHECK", "nestedok", 0, false, "go test exited 0 though its stream failed"},
		{"killed", "pass", "pass", 143, false, "go test exited 143"},
		{"not reported", "pass", "pass", -1, true, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			v := Judge(c.expect, stream(t, c.fixture))
			v.Exit(c.exit)
			if v.OK != c.ok {
				t.Fatalf("OK = %v, want %v; reasons %q", v.OK, c.ok, v.Reasons)
			}
			if !c.ok && !strings.Contains(strings.Join(v.Reasons, "\n"), c.reason) {
				t.Errorf("reasons %q lack %q", v.Reasons, c.reason)
			}
		})
	}
}

// TestJudgeReadsNoRedactedCode (alpha.2 diff read, finding 1): sql_mode_pad_char_dst accepts PAD_CHAR_KEY_CHECK beside
// PAD_CHAR_TO_FULL_LENGTH_CHECK, so its witness, failing because the key check refused instead, would pass the row if
// its failure printed the command's output as it came. The witness prints it through witness.Redact. For each PAD code
// the judge cites the raw text, so the stream is read, and not the redacted one: the row fails on its failing witness.
func TestJudgeReadsNoRedactedCode(t *testing.T) {
	const expect = "refuse:PAD_CHAR_TO_FULL_LENGTH_CHECK|PAD_CHAR_KEY_CHECK"
	for _, code := range []string{"PAD_CHAR_TO_FULL_LENGTH_CHECK", "PAD_CHAR_KEY_CHECK"} {
		t.Run(code, func(t *testing.T) {
			text := "archive: the row's refusal is not in its output:\n" +
				"Error: " + code + ": both data sessions have PAD_CHAR_TO_FULL_LENGTH on; no flag allows it.\n" +
				"error: " + code + ": both data sessions have PAD_CHAR_TO_FULL_LENGTH on; no flag allows it."
			if v := Judge(expect, failingWitness(t, text)); !v.OK {
				t.Fatalf("raw: OK = false, want true; reasons %q", v.Reasons)
			}
			redacted := witness.Redact(text)
			v := Judge(expect, failingWitness(t, redacted))
			if v.OK {
				t.Fatalf("redacted: OK = true, want false: the row passed on a failing witness that printed\n%s", redacted)
			}
			if want := "TestMySQLPadCharRowDestinationOnly cites no expected code"; !strings.Contains(strings.Join(v.Reasons, "\n"), want) {
				t.Errorf("reasons %q lack %q", v.Reasons, want)
			}
		})
	}
}

// failingWitness is the go test -json stream of TestMySQLPadCharRowDestinationOnly failing with text as its one error,
// framed as go1.26.8 frames it: the error's first line after the file and line, the others indented below it.
func failingWitness(t *testing.T, text string) io.Reader {
	t.Helper()
	const pkg, test = "github.com/dbsmedya/goarchive/v3/cmd/goarchive/cmd", "TestMySQLPadCharRowDestinationOnly"
	line := func(output string) event { return event{Action: "output", Package: pkg, Test: test, Output: output} }
	first, rest, _ := strings.Cut(text, "\n")
	events := []event{
		{Action: "start", Package: pkg},
		{Action: "run", Package: pkg, Test: test},
		line("=== RUN   " + test + "\n"),
		line("    pad_char_integration_test.go:90: " + first + "\n"),
	}
	for l := range strings.Lines(rest) {
		events = append(events, line("        "+strings.TrimSuffix(l, "\n")+"\n"))
	}
	events = append(events,
		line("--- FAIL: "+test+" (0.42s)\n"),
		event{Action: "fail", Package: pkg, Test: test},
		event{Action: "output", Package: pkg, Output: "FAIL\n"},
		event{Action: "fail", Package: pkg},
	)
	var b strings.Builder
	enc := json.NewEncoder(&b)
	for _, e := range events {
		if err := enc.Encode(e); err != nil {
			t.Fatal(err)
		}
	}
	return strings.NewReader(b.String())
}
