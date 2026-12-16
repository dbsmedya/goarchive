package harness

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// writerPacketSeam is the engine's test seam that lowers the copy writer's max_allowed_packet the INSERT planner sizes
// by (L2, engine.Config).
const writerPacketSeam = "testWriterPacket"

// TestWriterPacketSeamNeverSet (L2): the writer-packet seam changes how the copy splits its INSERTs, so a path to it
// from a configuration key, a flag or an environment variable would be a silent opt-out. It is an unexported field of
// engine.Config, which no other package can name; outside its tests, internal/engine itself only declares it and reads
// it. A file of the module that names it elsewhere, or sets it (an assignment, a composite-literal key, an increment
// or its address), fails here; so does a module with no read of it, where the check would prove nothing. Its red is the
// table of seeded sources, each failing for the reason it names.
func TestWriterPacketSeamNeverSet(t *testing.T) {
	root := moduleRoot(t)
	fset := token.NewFileSet()
	var problems []string
	reads := 0
	err := policyWalk(root, func(path string, entry fs.DirEntry) error {
		if !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
		rel, _ := filepath.Rel(root, path)
		n, p := seamUses(filepath.ToSlash(rel), file)
		reads += n
		problems = append(problems, p...)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, p := range problems {
		t.Error(p)
	}
	if reads == 0 {
		t.Errorf("no file reads %s: the engine no longer reads the seam, or this check no longer finds it", writerPacketSeam)
	}

	for _, tc := range []struct {
		name, rel, src, says string
	}{
		{"the read", "internal/engine/copy.go", "package engine\nfunc f(r *run) uint64 { return r.cfg.testWriterPacket }", ""},
		{"named in cmd", "cmd/goarchive/cmd/archive.go", "package cmd\nfunc f(c *engine.Config) { _ = c.testWriterPacket }", "outside internal/engine"},
		{"assigned", "internal/engine/engine.go", "package engine\nfunc f(c *Config) { c.testWriterPacket = 64 }", "sets"},
		{"a literal key", "internal/engine/engine.go", "package engine\nvar c = Config{testWriterPacket: 64}", "sets"},
		{"incremented", "internal/engine/engine.go", "package engine\nfunc f(c *Config) { c.testWriterPacket++ }", "sets"},
		{"its address", "internal/engine/engine.go", "package engine\nfunc f(c *Config) *uint64 { return &c.testWriterPacket }", "sets"},
	} {
		file, err := parser.ParseFile(token.NewFileSet(), tc.rel, tc.src, 0)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		n, p := seamUses(tc.rel, file)
		switch {
		case tc.says == "" && (len(p) != 0 || n != 1):
			t.Errorf("%s: %d reads, problems %v; want one read and none", tc.name, n, p)
		case tc.says != "" && !slices.ContainsFunc(p, func(s string) bool { return strings.Contains(s, tc.says) }):
			t.Errorf("%s: problems %v, want one that %s", tc.name, p, tc.says)
		}
	}
}

// seamUses counts the reads of the writer-packet seam in one non-test file at rel, and names every other use.
func seamUses(rel string, file *ast.File) (reads int, problems []string) {
	engine := strings.HasPrefix(rel, "internal/engine/")
	set := map[ast.Node]bool{} // the uses that set the seam
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.AssignStmt:
			for _, l := range n.Lhs {
				set[l] = true
			}
		case *ast.IncDecStmt:
			set[n.X] = true
		case *ast.UnaryExpr:
			if n.Op == token.AND {
				set[n.X] = true
			}
		case *ast.KeyValueExpr:
			set[n.Key] = true
		}
		return true
	})
	ast.Inspect(file, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.Field:
			for _, name := range n.Names {
				if name.Name == writerPacketSeam && !engine {
					problems = append(problems, fmt.Sprintf("%s declares %s outside internal/engine", rel, writerPacketSeam))
				}
			}
		case *ast.SelectorExpr:
			if n.Sel.Name != writerPacketSeam {
				return true
			}
			switch {
			case !engine:
				problems = append(problems, fmt.Sprintf("%s names %s outside internal/engine", rel, writerPacketSeam))
			case set[n]:
				problems = append(problems, fmt.Sprintf("%s sets %s; only tests may", rel, writerPacketSeam))
			default:
				reads++
			}
		case *ast.Ident:
			if n.Name == writerPacketSeam && set[n] {
				problems = append(problems, fmt.Sprintf("%s sets %s; only tests may", rel, writerPacketSeam))
			}
		}
		return true
	})
	return reads, problems
}
