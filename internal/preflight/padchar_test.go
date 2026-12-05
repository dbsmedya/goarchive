package preflight

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/dbsmedya/dbsgomysql/pkg/validations"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
)

// The sql_mode values the PAD tests give a session: the PAD bit off and on (PAD-1).
const (
	sqlModeOff = "STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO"
	sqlModeOn  = "PAD_CHAR_TO_FULL_LENGTH,STRICT_TRANS_TABLES,NO_AUTO_VALUE_ON_ZERO"
)

const utf8mb4CI = "utf8mb4 utf8mb4_0900_ai_ci"

func countCalls(calls []string, name string) int {
	n := 0
	for _, c := range calls {
		if c == name {
			n++
		}
	}
	return n
}

// padPairMessage is PAD_CHAR_TO_FULL_LENGTH_CHECK's refusal of a pair whose sessions differ (spec §5).
func padPairMessage(src, dst string) string {
	return "PAD_CHAR_TO_FULL_LENGTH_CHECK: the source session has PAD_CHAR_TO_FULL_LENGTH " + src + " and the destination session has it " + dst +
		". The two servers then return the same CHAR value differently, so the job is refused; no flag allows it. " +
		"Give both data connections the same setting (the server's global sql_mode, or its init_connect where that applies to the account) and reconnect. " +
		"A where over CHAR columns matches other rows under another setting. " +
		"If the job has unfinished work, reconcile it on both servers before changing a setting; before resuming, review every root the where then selects, " +
		"not only the dry-run's first batch."
}

// padKeysMessage is PAD_CHAR_KEY_CHECK's refusal naming columns (spec §5).
func padKeysMessage(columns string) string {
	return "PAD_CHAR_KEY_CHECK: both data sessions have PAD_CHAR_TO_FULL_LENGTH on, and this job addresses rows by CHAR columns: " + columns +
		". Under this mode GoArchive can skip roots and miss child rows of such keys without an error, so the job is refused; no flag allows it. " +
		"Turning the mode off for both data connections changes which rows a where over CHAR columns matches. " +
		"If the job has unfinished work, reconcile it on both servers before changing the mode; before resuming, review every root the where then selects, " +
		"not only the dry-run's first batch."
}

// tableFacts are the calls that read a table's facts: none may come before the pair check.
var tableFacts = []string{"Tables", "PrimaryKeys", "TableSpec", "ForeignKeys", "TriggerProof", "Privileges"}

// TestPadCharPairRefused (PAD-1, spec §5): a source and a destination session whose PAD bits differ refuse every job
// type, in either direction and under the bypass too, with the two sides as observed, before any table fact is read.
func TestPadCharPairRefused(t *testing.T) {
	for _, typ := range []jobspec.Type{jobspec.Archive, jobspec.Purge, jobspec.CopyOnly} {
		for _, skip := range []bool{false, true} {
			for _, dir := range []struct{ src, dst, srcWord, dstWord string }{
				{sqlModeOn, sqlModeOff, "on", "off"},
				{sqlModeOff, sqlModeOn, "off", "on"},
			} {
				t.Run(string(typ)+"/"+dir.srcWord+"-"+dir.dstWord, func(t *testing.T) {
					w := healthy(t, typ)
					w.cfg.SkipPolicy = skip
					w.src.sqlMode, w.dst.sqlMode = dir.src, dir.dst
					_, err := w.run()
					if err == nil || err.Error() != padPairMessage(dir.srcWord, dir.dstWord) {
						t.Fatalf("skip=%v: run() = %v, want %q", skip, err, padPairMessage(dir.srcWord, dir.dstWord))
					}
					if pe := new(Error); !errors.As(err, &pe) || pe.Check != "PAD_CHAR_TO_FULL_LENGTH_CHECK" {
						t.Errorf("err = %T, want a *preflight.Error", err)
					}
					for _, side := range []*fakeServer{w.src, w.dst} {
						for _, c := range side.calls {
							if slices.Contains(tableFacts, c) {
								t.Errorf("%s: %s was read before the pair was judged", side.schema, c)
							}
						}
					}
				})
			}
		}
	}
}

// TestPadCharModeReadFailure (spec §5): a read of either side's sql_mode that fails stops preflight with the side and
// the cause.
func TestPadCharModeReadFailure(t *testing.T) {
	for _, side := range []string{"source", "destination"} {
		w := healthy(t, jobspec.Archive)
		boom := errors.New("read the session sql_mode: boom")
		if side == "source" {
			w.src.sqlModeErr = boom
		} else {
			w.dst.sqlModeErr = boom
		}
		_, err := w.run()
		if want := "preflight pad_char_mode inspection failed: " + side + ": read the session sql_mode: boom"; err == nil || err.Error() != want {
			t.Errorf("%s: run() = %v, want %q", side, err, want)
		}
		if !errors.Is(err, boom) {
			t.Errorf("%s: %v does not keep its cause", side, err)
		}
	}
}

// setPK replaces table t's PRIMARY KEY on server s.
func setPK(s *fakeServer, t string, cols ...string) {
	spec := s.specs[t]
	var indexes []validations.IndexSpec
	for _, idx := range spec.Indexes {
		if idx.Name != "PRIMARY" {
			indexes = append(indexes, idx)
		}
	}
	spec.Indexes = append([]validations.IndexSpec{index("PRIMARY", true, cols...)}, indexes...)
	s.specs[t] = spec
}

// renameColumn renames column from of table t on server s, keeping its place.
func renameColumn(s *fakeServer, t, from string, c validations.ColumnSpec) {
	spec := s.specs[t]
	cols := slices.Clone(spec.Columns)
	for i := range cols {
		if cols[i].Name == from {
			c.Ordinal = cols[i].Ordinal
			cols[i] = c
		}
	}
	spec.Columns = cols
	s.specs[t] = spec
}

// The job of T2's fixture (spec §8): a parent with a CHAR key and a child whose foreign_key is a wider CHAR.
const padJob = `
    root_table: parentrows
    primary_key: id
    where: "1=1"
    relations:
      - table: children
        primary_key: id
        foreign_key: parent_id
`

func padSpecs() map[string]validations.TableSpec {
	return map[string]validations.TableSpec{
		"parentrows": table("parentrows", []validations.ColumnSpec{col("id", "char(8)", utf8mb4CI)}, []string{"id"}),
		"children": table("children", []validations.ColumnSpec{col("id", "int", ""), col("parent_id", "char(12)", utf8mb4CI)},
			[]string{"id"}, index("ix_parent", false, "parent_id")),
	}
}

func padWorld(t *testing.T, typ jobspec.Type) *world {
	w := healthy(t, typ)
	w.jobYAML = padJob
	w.src.specs, w.dst.specs = padSpecs(), padSpecs()
	w.src.fks = []validations.ForeignKey{fk("fk_children_parent", "children", []string{"parent_id"}, "parentrows", []string{"id"})}
	w.src.sqlMode, w.dst.sqlMode = sqlModeOn, sqlModeOn
	return w
}

// TestPadCharKeysRefused (PAD-1, spec §5): with the PAD bit on both sides, a job is refused when a column it addresses
// rows by has the base type char: a component of a table's key, a column of a relation, and, for archive and
// copy-only, the destination's counterpart of either and every part of the destination's own primary key. Each
// column is named once, in the tree's order, with its type and its roles; a destination column is marked.
func TestPadCharKeysRefused(t *testing.T) {
	t.Run("T2's fixture, purge: the source's columns only", func(t *testing.T) {
		w := padWorld(t, jobspec.Purge)
		w.dst.specs = nil
		_, err := w.run()
		if want := padKeysMessage("parentrows.id char(8) (key), children.parent_id char(12) (foreign_key)"); err == nil || err.Error() != want {
			t.Fatalf("run() = %v,\nwant %q", err, want)
		}
	})
	t.Run("T2's fixture, archive: both sides", func(t *testing.T) {
		_, err := padWorld(t, jobspec.Archive).run()
		want := padKeysMessage("parentrows.id char(8) (key), destination:parentrows.id char(8) (key), " +
			"children.parent_id char(12) (foreign_key), destination:children.parent_id char(12) (foreign_key)")
		if err == nil || err.Error() != want {
			t.Fatalf("run() = %v,\nwant %q", err, want)
		}
	})
	for _, tc := range []struct {
		name  string
		typ   jobspec.Type
		skip  bool
		setup func(w *world)
		want  []string // entries the message names
		not   []string // entries it must not name
	}{
		{name: "the root's key", typ: jobspec.CopyOnly,
			setup: func(w *world) {
				for _, c := range []struct{ t, c string }{{"orders", "id"}, {"order_lines", "order_id"}, {"line_notes", "order_id"}} {
					setColumns(w, c.t, col(c.c, "char(8)", utf8mb4CI))
				}
			},
			want: []string{"orders.id char(8) (key)", "destination:orders.id char(8) (key)", "order_lines.order_id char(8) (key, foreign_key)",
				"line_notes.order_id char(8) (foreign_key)", "destination:line_notes.order_id char(8) (foreign_key)"}},
		{name: "a non-first component of a key and of a nested relation's tuple", typ: jobspec.Archive,
			setup: func(w *world) {
				setColumns(w, "order_lines", col("line_no", "char(4)", utf8mb4CI))
				setColumns(w, "line_notes", col("line_no", "char(4)", utf8mb4CI))
			},
			want: []string{"order_lines.line_no char(4) (key)", "line_notes.line_no char(4) (foreign_key)",
				"destination:order_lines.line_no char(4) (key)", "destination:line_notes.line_no char(4) (foreign_key)"},
			not: []string{"orders.id"}},
		{name: "the destination's own primary key, under the bypass", typ: jobspec.Archive, skip: true,
			setup: func(w *world) {
				setColumn(w.dst, "orders", col("code", "char(8)", utf8mb4CI))
				setPK(w.dst, "orders", "id", "code")
			},
			want: []string{"destination:orders.code char(8) (primary key)"},
			not:  []string{", orders.", ": orders."}},
		{name: "the destination's own primary key", typ: jobspec.CopyOnly,
			setup: func(w *world) {
				setColumn(w.dst, "orders", col("code", "char(8)", utf8mb4CI))
				setPK(w.dst, "orders", "id", "code")
			},
			want: []string{"destination:orders.code char(8) (primary key)"}},
		{name: "a destination relation column under another case, under the bypass", typ: jobspec.Archive, skip: true,
			setup: func(w *world) {
				renameColumn(w.dst, "line_notes", "line_no", col("LINE_NO", "char(4)", utf8mb4CI))
			},
			want: []string{"destination:line_notes.LINE_NO char(4) (foreign_key)"},
			not:  []string{", line_notes.line_no", ": line_notes.line_no"}},
		{name: "NATIONAL CHAR, which MySQL reports as char", typ: jobspec.Purge,
			setup: func(w *world) {
				setColumns(w, "order_lines", col("line_no", "char(2)", "utf8mb3 utf8mb3_general_ci"))
				setColumns(w, "line_notes", col("line_no", "char(2)", "utf8mb3 utf8mb3_general_ci"))
			},
			want: []string{"order_lines.line_no char(2) (key)", "line_notes.line_no char(2) (foreign_key)"},
			not:  []string{"destination:"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := healthy(t, tc.typ)
			w.cfg.SkipPolicy = tc.skip
			w.src.sqlMode, w.dst.sqlMode = sqlModeOn, sqlModeOn
			tc.setup(w)
			_, err := w.run()
			if err == nil || !strings.HasPrefix(err.Error(), padKeysMessage("")[:strings.Index(padKeysMessage(""), ": .")+2]) {
				t.Fatalf("run() = %v, want PAD_CHAR_KEY_CHECK", err)
			}
			for _, s := range tc.want {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("message lacks %q:\n%s", s, err)
				}
			}
			for _, s := range tc.not {
				if strings.Contains(err.Error(), s) {
					t.Errorf("message has %q:\n%s", s, err)
				}
			}
			if pe := new(Error); !errors.As(err, &pe) || pe.Check != "PAD_CHAR_KEY_CHECK" {
				t.Errorf("err = %T, want a *preflight.Error", err)
			}
		})
	}
}

// TestPadCharKeysPass (spec §5): the key check judges nothing unless both bits are on, counts only the base type char
// (BINARY keeps its zero padding under the mode), and a purge does not judge the destination's columns.
func TestPadCharKeysPass(t *testing.T) {
	for _, tc := range []struct {
		name     string
		typ      jobspec.Type
		src, dst string
		setup    func(w *world)
	}{
		{"both off, CHAR keys", jobspec.Archive, sqlModeOff, sqlModeOff, func(w *world) {
			setColumns(w, "order_lines", col("line_no", "char(4)", utf8mb4CI))
			setColumns(w, "line_notes", col("line_no", "char(4)", utf8mb4CI))
		}},
		{"both on, no CHAR key", jobspec.Archive, sqlModeOn, sqlModeOn, func(*world) {}},
		{"both on, a CHAR column that is only copied", jobspec.Archive, sqlModeOn, sqlModeOn, func(w *world) {
			setColumns(w, "order_lines", col("sku", "char(32)", utf8mb4CI))
		}},
		{"both on, BINARY keys", jobspec.Archive, sqlModeOn, sqlModeOn, func(w *world) {
			setColumns(w, "order_lines", col("line_no", "binary(2)", ""))
			setColumns(w, "line_notes", col("line_no", "binary(2)", ""))
		}},
		{"both on, a purge with a CHAR column on the destination only", jobspec.Purge, sqlModeOn, sqlModeOn, func(w *world) {
			setColumn(w.dst, "orders", col("code", "char(8)", utf8mb4CI))
			setPK(w.dst, "orders", "id", "code")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := healthy(t, tc.typ)
			w.src.sqlMode, w.dst.sqlMode = tc.src, tc.dst
			tc.setup(w)
			w.mustPass()
		})
	}
}

// TestPadCharStagesOrder (spec §5): the pair check comes directly after the replication banner, so the read-only and
// group checks keep their place first, and the key check directly after the column charsets, for an archive and a purge
// with replication on, with and without the bypass.
func TestPadCharStagesOrder(t *testing.T) {
	for _, typ := range []jobspec.Type{jobspec.Archive, jobspec.Purge} {
		for _, skip := range []bool{false, true} {
			got := enabledStages(Config{Spec: &jobspec.Spec{Type: typ}, SkipPolicy: skip, Replication: config.ReplicationConfig{Enabled: true}})
			for _, pair := range [][2]string{{"ReplicationBanner", "PadCharMode"}, {"ColumnCharsets", "PadCharKeys"}} {
				i, j := slices.Index(got, pair[0]), slices.Index(got, pair[1])
				if i < 0 || j != i+1 {
					t.Errorf("%s skip=%v: %s at %d, want directly after %s at %d (stages %v)", typ, skip, pair[1], j, pair[0], i, got)
				}
			}
		}
	}
}
