package harness

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

const packetTest = "TestMySQLArchiveValueLargerThanThePacket"

// rowWitness is a test keyed on one environment-matrix row's name, which a const of its file
// holds: a test that skips everywhere but the row, or one that checks the row's setting only there
// (MXE-1's pool test). It names the file (under the repository), the test, the const, whether the
// row sets the destination only (a "dst:" setup) or both servers, and the verdict the row expects.
type rowWitness struct {
	file, test, constName string
	dstOnly               bool
	verdict               string
}

var (
	// packetWitness is PKT-1's: a value larger than the destination's packet only.
	packetWitness = rowWitness{"cmd/goarchive/cmd/packet_integration_test.go", packetTest, "packetDstRow", true, "pass"}
	// inlineWitness is L2's: many short values sent inline, whose INSERT is larger than a 4 MiB packet. It runs
	// everywhere; on the destination-only row it asserts the 4 MiB destination, so a setup that did not apply fails.
	inlineWitness = rowWitness{"cmd/goarchive/cmd/packet_integration_test.go", "TestMySQLArchiveInlineValuesWiderThanThePacket",
		"packetDstRow", true, "pass"}
	// The PAD-1 witnesses pass on refusal rows: the judge accepts a refusal row with no failing
	// test, so each row has a test that must pass there, which a rename must not silence.
	padBothWitness = rowWitness{"cmd/goarchive/cmd/pad_char_integration_test.go", "TestMySQLPadCharRowBothOn", "padCharBothRow", false,
		"refuse:PAD_CHAR_KEY_CHECK"}
	padDstWitness = rowWitness{"cmd/goarchive/cmd/pad_char_integration_test.go", "TestMySQLPadCharRowDestinationOnly", "padCharDstRow", true,
		"refuse:PAD_CHAR_TO_FULL_LENGTH_CHECK|PAD_CHAR_KEY_CHECK"}
	// MXE-1's: the witness that archives under a global max_execution_time of 1000 and skips
	// elsewhere, and the pool test whose check that the row's global is 1000 runs on the row only.
	executionTimeWitness = rowWitness{"cmd/goarchive/cmd/execution_time_integration_test.go", "TestMySQLMaxExecutionTimeMatrixDefault",
		"maxExecutionTimeRow", false, "pass"}
	executionTimePoolsWitness = rowWitness{"internal/database/execution_time_integration_test.go", "TestMySQLDataPoolExecutionTimes",
		"maxExecutionTimeRow", false, "pass"}
)

// packetRowProblem says why the matrix row, w's test and the skip lists do not tie the test to
// its row, or returns "" when they do. rows is rows.tsv, read with the runner's own filter
// (run-matrix.sh rows(): drop '#' lines and blank lines, split on TAB); src is w's file; skips
// is gh-skip.txt; runner is run-matrix.sh.
func packetRowProblem(w rowWitness, rows, src, skips, runner string) string {
	file, err := parser.ParseFile(token.NewFileSet(), filepath.Base(w.file), src, 0)
	if err != nil {
		return "parse: " + err.Error()
	}
	name := ""
	var test *ast.FuncDecl
	for _, d := range file.Decls {
		switch d := d.(type) {
		case *ast.GenDecl:
			if d.Tok != token.CONST {
				continue
			}
			for _, s := range d.Specs {
				vs := s.(*ast.ValueSpec)
				for i, n := range vs.Names {
					if n.Name != w.constName || i >= len(vs.Values) {
						continue
					}
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						name, _ = strconv.Unquote(lit.Value)
					}
				}
			}
		case *ast.FuncDecl:
			if d.Name.Name == w.test {
				test = d
			}
		}
	}
	if name == "" {
		return "no const " + w.constName
	}
	if test == nil {
		return "no " + w.test
	}
	uses := false
	ast.Inspect(test.Body, func(n ast.Node) bool {
		if id, ok := n.(*ast.Ident); ok && id.Name == w.constName {
			uses = true
		}
		return !uses
	})
	if !uses {
		return w.test + " does not use " + w.constName
	}
	found := false
	for _, line := range strings.Split(rows, "\n") {
		if strings.HasPrefix(line, "#") || strings.TrimSpace(line) == "" {
			continue
		}
		if f := strings.Split(line, "\t"); f[0] == name {
			switch {
			case w.dstOnly && (len(f) < 4 || f[1] != "dynamic" || !strings.HasPrefix(f[2], "dst:")):
				return "row " + name + " is not a dynamic dst: row"
			case !w.dstOnly && (len(f) < 4 || f[1] != "dynamic" || strings.HasPrefix(f[2], "dst:")):
				return "row " + name + " is not a dynamic row of both servers"
			case f[3] != w.verdict:
				return "row " + name + " expects " + f[3] + ", not " + w.verdict
			}
			found = true
		}
	}
	if !found {
		return "no row " + name + " in rows.tsv"
	}
	// Each gh-skip.txt name is appended to the runner's pattern as read, never shell-expanded,
	// so each is a whole regexp alternative of its own.
	for _, line := range strings.Split(skips, "\n") {
		if f := strings.Fields(line); len(f) > 0 && !strings.HasPrefix(f[0], "#") && skipsTest(f[0], w.test) {
			return "gh-skip.txt skips " + w.test
		}
	}
	// The runner's own pattern, built as bash builds it: SKIP= sets it, SKIP+= appends. A value
	// holding a shell expansion cannot be read here, so it fails closed.
	pattern := ""
	for _, line := range strings.Split(runner, "\n") {
		line = strings.TrimSpace(line)
		for _, assign := range []string{"SKIP=", "SKIP+="} {
			v, ok := strings.CutPrefix(line, assign)
			if !ok {
				continue
			}
			v = strings.Trim(v, `"'`)
			if shellExpansion.MatchString(v) {
				return "run-matrix.sh builds SKIP from a shell expansion"
			}
			if assign == "SKIP=" {
				pattern = v
			} else {
				pattern += v
			}
		}
	}
	if pattern != "" && skipsTest(pattern, w.test) {
		return "run-matrix.sh skips " + w.test
	}
	return ""
}

// shellExpansion finds $name, ${...} and $(...) in a SKIP value; a "$" anchor is not one.
var shellExpansion = regexp.MustCompile(`\$[A-Za-z_{(]`)

// skipsTest says whether a go test -skip pattern skips test. go test matches the pattern
// anywhere in the name, so a prefix skips the test as surely as its full name, an anchored
// ^name$ skips it, and an empty alternative ("a|") skips every test. The pattern is compiled
// whole, as go test compiles it; one that does not compile counts as a skip (fail closed).
func skipsTest(pattern, test string) bool {
	re, err := regexp.Compile(pattern)
	return err != nil || re.MatchString(test)
}

// TestMatrixPacketRowDeclared (PKT-1, Sonnet F2 and R2-2): the packet test skips everywhere but
// its matrix row, keyed on the row's name, so the name must be one literal in rows.tsv and in
// the test, the row must set the destination only, and nothing may skip the test. Green on
// arrival; its red is the table of mismatched copies, each failing for the reason it names.
func TestMatrixPacketRowDeclared(t *testing.T) {
	read := func(p string) string { return readFixture(t, filepath.Join("..", "..", p)) }
	rows, src := read("tests/envmatrix/rows.tsv"), read("cmd/goarchive/cmd/packet_integration_test.go")
	skips, runner := read("tests/envmatrix/gh-skip.txt"), read("tests/envmatrix/run-matrix.sh")
	if why := packetRowProblem(packetWitness, rows, src, skips, runner); why != "" {
		t.Fatalf("committed files: %s", why)
	}
	swap := func(s, old, new string) string {
		t.Helper()
		if !strings.Contains(s, old) {
			t.Fatalf("fixture lacks %q", old)
		}
		return strings.Replace(s, old, new, 1)
	}
	for _, tc := range []struct {
		name, rows, src, skips, runner, says string
	}{
		{"a renamed row", swap(rows, "max_allowed_packet_dst_4m\tdynamic", "max_allowed_packet_dst_4mb\tdynamic"), src, skips, runner,
			"no row max_allowed_packet_dst_4m in rows.tsv"},
		{"a commented-out row", swap(rows, "max_allowed_packet_dst_4m\tdynamic", "#max_allowed_packet_dst_4m\tdynamic"), src, skips, runner,
			"no row max_allowed_packet_dst_4m in rows.tsv"},
		{"a mistyped prefix", swap(rows, "\tdst: SET GLOBAL", "\tdest: SET GLOBAL"), src, skips, runner,
			"row max_allowed_packet_dst_4m is not a dynamic dst: row"},
		{"a renamed const", rows, swap(src, `packetDstRow = "max_allowed_packet_dst_4m"`, `packetDstRow = "max_allowed_packet_dst_8m"`), skips, runner,
			"no row max_allowed_packet_dst_8m in rows.tsv"},
		{"a renamed test", rows, swap(src, "func "+packetTest+"(", "func TestMySQLArchiveValueOverThePacket("), skips, runner,
			"no " + packetTest},
		{"a test that ignores the row", rows, swap(src, "if row == packetDstRow {", `if row == "" {`), skips, runner,
			packetTest + " does not use packetDstRow"},
		{"skipped on GitHub", rows, src, skips + packetTest + " # no reason\n", runner,
			"gh-skip.txt skips " + packetTest},
		{"skipped by the runner", rows, src, skips, swap(runner, `SKIP="TestMySQLLiveReplicationGate|`, `SKIP="`+packetTest+`|TestMySQLLiveReplicationGate|`),
			"run-matrix.sh skips " + packetTest},
		// go test -skip matches each alternative anywhere in the name, so a prefix skips the
		// test as surely as its full name (Sonnet final review M1).
		{"skipped on GitHub by a prefix", rows, src, skips + "TestMySQLArchiveValue # a prefix\n", runner,
			"gh-skip.txt skips " + packetTest},
		{"skipped by the runner on a line of its own", rows, src, skips,
			swap(runner, "\nif [[ -n ${MX_SKIP_FILE:-} ]]; then\n", "\nSKIP+=\"|"+packetTest+"\"\nif [[ -n ${MX_SKIP_FILE:-} ]]; then\n"),
			"run-matrix.sh skips " + packetTest},
		{"skipped by the runner by a prefix", rows, src, skips, swap(runner, `|TestMySQLStopNeverCutsAPass"`, `|TestMySQLStopNeverCutsAPass|TestMySQLArchiveValue"`),
			"run-matrix.sh skips " + packetTest},
		// An anchored pattern and an empty alternative are ordinary regexps to go test -skip:
		// the first names the test, the second matches every test (Codex review R1).
		{"skipped on GitHub by an anchored pattern", rows, src, skips + "^" + packetTest + "$ # anchored\n", runner,
			"gh-skip.txt skips " + packetTest},
		{"skipped by the runner by an anchored pattern", rows, src, skips, swap(runner, `|TestMySQLStopNeverCutsAPass"`, `|TestMySQLStopNeverCutsAPass|^`+packetTest+`$"`),
			"run-matrix.sh skips " + packetTest},
		{"skipped on GitHub by an empty alternative", rows, src, skips + "DoesNotMatch| # every test\n", runner,
			"gh-skip.txt skips " + packetTest},
		{"skipped by the runner by an empty alternative", rows, src, skips, swap(runner, `|TestMySQLStopNeverCutsAPass"`, `|TestMySQLStopNeverCutsAPass|"`),
			"run-matrix.sh skips " + packetTest},
		{"a runner skip that the harness cannot read", rows, src, skips,
			swap(runner, "\nif [[ -n ${MX_SKIP_FILE:-} ]]; then\n", "\nSKIP+=\"|$MORE_SKIPS\"\nif [[ -n ${MX_SKIP_FILE:-} ]]; then\n"),
			"run-matrix.sh builds SKIP from a shell expansion"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := packetRowProblem(packetWitness, tc.rows, tc.src, tc.skips, tc.runner); got != tc.says {
				t.Errorf("problem = %q, want %q", got, tc.says)
			}
		})
	}
}

// TestMatrixPadCharRowsDeclared (PAD-1): each PAD_CHAR_TO_FULL_LENGTH row has a witness that
// skips everywhere but there and must pass there, keyed on the row's name: the name is one
// literal in rows.tsv and in the test, the row sets the servers the witness needs and expects
// its refusal, and nothing skips the witness. Green on arrival; its red is the table of
// mismatched copies, each failing for the reason it names.
func TestMatrixPadCharRowsDeclared(t *testing.T) {
	for _, w := range []struct {
		rowWitness
		row, call string
	}{
		{padBothWitness, "sql_mode_pad_char", "padRow(t, padCharBothRow, "},
		{padDstWitness, "sql_mode_pad_char_dst", "padRow(t, padCharDstRow, "},
	} {
		t.Run(w.test, func(t *testing.T) {
			checkRowWitness(t, w.rowWitness, w.row, "TestMySQLPadCharRow", func(src string) string {
				return swapOnce(t, src, w.call, `padRow(t, "", `)
			})
		})
	}
}

// TestMatrixExecutionTimeRowDeclared (MXE-1, the branch review's finding 3): the row
// max_execution_time_1000 has a witness that skips everywhere but there and must pass there, and
// a pool test whose check that the row's global is 1000 runs there only. Each is keyed on the row's
// name by a const of its own file, so a renamed row or const, or a test that compares the row with
// a copy of its name, fails here instead of leaving the row unwitnessed or the check unrun while
// the test stays green. Green on arrival; its red is the table of mismatched copies, each failing
// for the reason it names.
func TestMatrixExecutionTimeRowDeclared(t *testing.T) {
	const row = "max_execution_time_1000"
	for _, w := range []struct {
		rowWitness
		prefix string
	}{{executionTimeWitness, "TestMySQLMaxExecutionTime"}, {executionTimePoolsWitness, "TestMySQLDataPool"}} {
		t.Run(w.test, func(t *testing.T) {
			checkRowWitness(t, w.rowWitness, row, w.prefix, func(src string) string {
				// A test that compares TEST_MATRIX_ROW with a copy of the row's name.
				i := strings.Index(src, "func "+w.test+"(")
				if i < 0 {
					t.Fatalf("fixture lacks %s", w.test)
				}
				return src[:i] + strings.ReplaceAll(src[i:], w.constName, strconv.Quote(row))
			})
		})
	}
}

// TestMatrixInlinePacketRowDeclared (L2): the inline-values archive checks its setup on max_allowed_packet_dst_4m,
// keyed on the row's name by packetDstRow, and nothing skips it, so a renamed row or const, or a test that compares
// the row with a copy of its name, fails here instead of leaving the row's check unrun while the test stays green.
// Green on arrival; its red is the table of mismatched copies, each failing for the reason it names.
func TestMatrixInlinePacketRowDeclared(t *testing.T) {
	checkRowWitness(t, inlineWitness, "max_allowed_packet_dst_4m", "TestMySQLArchiveInline", func(src string) string {
		return swapOnce(t, src, `os.Getenv("TEST_MATRIX_ROW"); row == packetDstRow {`, `os.Getenv("TEST_MATRIX_ROW"); row == "" {`)
	})
}

// swapOnce returns s with its first old replaced by new, and fails the test when s lacks old.
func swapOnce(t *testing.T, s, old, new string) string {
	t.Helper()
	if !strings.Contains(s, old) {
		t.Fatalf("fixture lacks %q", old)
	}
	return strings.Replace(s, old, new, 1)
}

// checkRowWitness checks w, the witness of row, on the committed files, then on the table of
// mismatched copies, each failing for the reason it names. prefix is a prefix of w's test that a
// skip list could hold; ignore returns w's file with its test no longer reading w.constName.
func checkRowWitness(t *testing.T, w rowWitness, row, prefix string, ignore func(src string) string) {
	t.Helper()
	read := func(p string) string { return readFixture(t, filepath.Join("..", "..", p)) }
	rows, src := read("tests/envmatrix/rows.tsv"), read(w.file)
	skips, runner := read("tests/envmatrix/gh-skip.txt"), read("tests/envmatrix/run-matrix.sh")
	if why := packetRowProblem(w, rows, src, skips, runner); why != "" {
		t.Fatalf("committed files: %s", why)
	}
	const decl = "\tdynamic\t"
	// The row's own line, to give it another verdict: pass for a refusal row, a refusal for a
	// pass row.
	start := strings.Index(rows, "\n"+row+decl) + 1
	line := rows[start : start+strings.Index(rows[start:], "\n")]
	other := "pass"
	if w.verdict == "pass" {
		other = "refuse:MAX_ERROR_COUNT_CHECK"
	}
	// The row's setup moved to the servers w does not need: a destination-only row loses its
	// "dst:", a row of both servers gains one.
	var side, sideSays string
	if w.dstOnly {
		side, sideSays = swapOnce(t, rows, "\n"+row+decl+"dst: ", "\n"+row+decl), "row "+row+" is not a dynamic dst: row"
	} else {
		side, sideSays = swapOnce(t, rows, "\n"+row+decl, "\n"+row+decl+"dst: "), "row "+row+" is not a dynamic row of both servers"
	}
	for _, tc := range []struct {
		name, rows, src, skips, runner, says string
	}{
		{"a renamed row", swapOnce(t, rows, "\n"+row+decl, "\n"+row+"_x"+decl), src, skips, runner,
			"no row " + row + " in rows.tsv"},
		{"a commented-out row", swapOnce(t, rows, "\n"+row+decl, "\n#"+row+decl), src, skips, runner,
			"no row " + row + " in rows.tsv"},
		{"a renamed const", rows, swapOnce(t, src, `"`+row+`"`, `"`+row+`_x"`), skips, runner,
			"no row " + row + "_x in rows.tsv"},
		{"a renamed test", rows, swapOnce(t, src, "func "+w.test+"(", "func "+w.test+"Renamed2("), skips, runner,
			"no " + w.test},
		{"a test that ignores the row", rows, ignore(src), skips, runner,
			w.test + " does not use " + w.constName},
		{"another verdict", swapOnce(t, rows, line, strings.TrimSuffix(line, "\t"+w.verdict)+"\t"+other), src, skips, runner,
			"row " + row + " expects " + other + ", not " + w.verdict},
		{"the other servers", side, src, skips, runner, sideSays},
		{"skipped on GitHub", rows, src, skips + w.test + " # no reason\n", runner,
			"gh-skip.txt skips " + w.test},
		{"skipped on GitHub by a prefix", rows, src, skips + prefix + " # a prefix\n", runner,
			"gh-skip.txt skips " + w.test},
		{"skipped by the runner", rows, src, skips, swapOnce(t, runner, `SKIP="TestMySQLLiveReplicationGate|`, `SKIP="`+w.test+`|TestMySQLLiveReplicationGate|`),
			"run-matrix.sh skips " + w.test},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := packetRowProblem(w, tc.rows, tc.src, tc.skips, tc.runner); got != tc.says {
				t.Errorf("problem = %q, want %q", got, tc.says)
			}
		})
	}
}
