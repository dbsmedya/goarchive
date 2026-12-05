package preflight

import (
	"context"
	"fmt"
	"strings"

	"github.com/dbsmedya/dbsgomysql/pkg/validations"

	"github.com/dbsmedya/goarchive/v3/internal/database"
)

// PAD_CHAR_TO_FULL_LENGTH makes MySQL return a CHAR value padded to its column's width, and GoArchive binds the returned
// bytes back as keys (PAD-1). Each data session keeps its server's bit; database's connector holds every connection of
// a pool on one bit, so one read per pool is the pool's.

// checkPadCharMode reads each data session's sql_mode and refuses a pair whose PAD bits differ
// (PAD_CHAR_TO_FULL_LENGTH_CHECK): the two servers then return the same CHAR value differently. It keeps both bits
// for checkPadCharKeys. Every job type, under SkipPolicy too: no flag allows it.
func checkPadCharMode(ctx context.Context, f *facts) error {
	for _, side := range []struct {
		name string
		s    server
		bit  *bool
	}{{"source", f.src, &f.srcPad}, {"destination", f.dst, &f.dstPad}} {
		mode, err := side.s.SessionSQLMode(ctx)
		if err != nil {
			return inspectionError("pad_char_mode", fmt.Errorf("%s: %w", side.name, err))
		}
		*side.bit = database.PadCharOn(mode)
	}
	if f.srcPad == f.dstPad {
		return nil
	}
	word := func(on bool) string {
		if on {
			return "on"
		}
		return "off"
	}
	return &Error{Check: "PAD_CHAR_TO_FULL_LENGTH_CHECK", Message: fmt.Sprintf("the source session has PAD_CHAR_TO_FULL_LENGTH %s and the "+
		"destination session has it %s. The two servers then return the same CHAR value differently, so the job is refused; no "+
		"flag allows it. Give both data connections the same setting (the server's global sql_mode, or its init_connect where that "+
		"applies to the account) and reconnect. A where over CHAR columns matches other rows under another setting. If the job has "+
		"unfinished work, reconcile it on both servers before changing a setting; before resuming, review every root the where then "+
		"selects, not only the dry-run's first batch.", word(f.srcPad), word(f.dstPad))}
}

// padColumn is one column a job addresses rows by, with the roles it is found by, in the order found.
type padColumn struct {
	name  string // "table.column", "destination:table.column" on the destination
	typ   string
	roles []string
}

// checkPadCharKeys refuses, when both data sessions have PAD_CHAR_TO_FULL_LENGTH on, a job that addresses rows by a
// column whose base type is char, of any length and collation (PAD_CHAR_KEY_CHECK): a component of the source key of
// any table of the tree (key); a relation's column, the child's foreign_key columns (foreign_key) or the parent's columns
// they refer to (references); and, for archive and copy-only, the destination's column of each of those names, found as
// MySQL resolves a column name, and every part of the destination table's own primary key (primary key), which under
// SkipPolicy is otherwise read later and not judged. A purge reads, binds and logs source columns only. Each column is
// named once, in the tree's order, with its type and the roles it is found by; a relation's references are its parent's
// key columns (RelationKeys), so references is named only for a column that is not one. Every job type, under
// SkipPolicy too: no flag allows it.
func checkPadCharKeys(ctx context.Context, f *facts) error {
	if !f.srcPad || !f.dstPad {
		return nil
	}
	src, err := f.sourceSpecs(ctx)
	if err != nil {
		return inspectionError("pad_char_keys", err)
	}
	purge := ProfileFor(f.cfg.Spec.Type) == ProfileSourceOnly
	var dst map[string]validations.TableSpec
	dstPK := map[string][]string{}
	if !purge {
		if dst, err = f.destSpecs(ctx); err != nil {
			return inspectionError("pad_char_keys", err)
		}
		pks, err := f.destPKs(ctx)
		if err != nil {
			return inspectionError("pad_char_keys", err)
		}
		for _, pk := range pks {
			dstPK[pk.Table] = pk.Columns
		}
	}
	isChar := func(c validations.ColumnSpec) bool { return strings.EqualFold(baseType(c.Type), "char") }

	var offenders []padColumn
	for _, t := range f.tables {
		n := f.tree.Node(t)
		// The source columns of t that address rows, with their roles, in the order found.
		type addressed struct {
			col   string
			roles []string
		}
		var cols []addressed
		add := func(col, role string) {
			for i := range cols {
				if asciiFoldEqual(cols[i].col, col) {
					for _, r := range cols[i].roles {
						if r == role {
							return
						}
					}
					cols[i].roles = append(cols[i].roles, role)
					return
				}
			}
			cols = append(cols, addressed{col, []string{role}})
		}
		for _, c := range f.keys[t].Names() {
			add(c, "key")
		}
		for _, c := range n.ForeignKey {
			add(c, "foreign_key")
		}
		for _, child := range n.Children {
			for _, c := range child.References {
				add(c, "references")
			}
		}
		named := func(roles []string) []string {
			for _, r := range roles {
				if r == "key" {
					out := roles[:0:0]
					for _, r := range roles {
						if r != "references" {
							out = append(out, r)
						}
					}
					return out
				}
			}
			return roles
		}
		for _, a := range cols {
			if c, ok := foldColumn(src[t], a.col); ok && isChar(c) {
				offenders = append(offenders, padColumn{t + "." + c.Name, c.Type, named(a.roles)})
			}
		}
		if purge {
			continue
		}
		var found []string // the destination columns already named
		for _, a := range cols {
			if c, ok := foldColumn(dst[t], a.col); ok {
				found = append(found, c.Name)
				if isChar(c) {
					offenders = append(offenders, padColumn{"destination:" + t + "." + c.Name, c.Type, named(a.roles)})
				}
			}
		}
		for _, p := range dstPK[t] {
			c, ok := foldColumn(dst[t], p)
			if !ok || !isChar(c) || containsFold(found, c.Name) {
				continue
			}
			offenders = append(offenders, padColumn{"destination:" + t + "." + c.Name, c.Type, []string{"primary key"}})
		}
	}
	if len(offenders) == 0 {
		return nil
	}
	parts := make([]string, len(offenders))
	for i, o := range offenders {
		parts[i] = fmt.Sprintf("%s %s (%s)", o.name, o.typ, strings.Join(o.roles, ", "))
	}
	return &Error{Check: "PAD_CHAR_KEY_CHECK", Message: "both data sessions have PAD_CHAR_TO_FULL_LENGTH on, and this job addresses rows by " +
		"CHAR columns: " + strings.Join(parts, ", ") + ". Under this mode GoArchive can skip roots and miss child rows of such keys " +
		"without an error, so the job is refused; no flag allows it. Turning the mode off for both data connections changes which " +
		"rows a where over CHAR columns matches. If the job has unfinished work, reconcile it on both servers before changing the " +
		"mode; before resuming, review every root the where then selects, not only the dry-run's first batch."}
}

func containsFold(names []string, name string) bool {
	for _, n := range names {
		if asciiFoldEqual(n, name) {
			return true
		}
	}
	return false
}
