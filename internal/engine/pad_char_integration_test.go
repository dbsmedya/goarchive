//go:build integration

package engine

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
	"github.com/dbsmedya/goarchive/v3/internal/key"
	"github.com/dbsmedya/goarchive/v3/internal/tracking"
)

// PAD-1: PAD_CHAR_TO_FULL_LENGTH makes MySQL return a CHAR value padded to its column's width, and goarchive binds
// the returned bytes back as keys. Every test here sets both pools' modes itself, through database.Global (no SET
// GLOBAL), so a matrix row's global cannot supply half of a fixture, and first asserts the bit each pool reports.

const (
	padOnMode  = "'PAD_CHAR_TO_FULL_LENGTH,STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'"
	padOffMode = "'STRICT_TRANS_TABLES,NO_ENGINE_SUBSTITUTION'"

	noPad    = "CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci" // NO PAD
	padSpace = "CHARACTER SET utf8mb4 COLLATE utf8mb4_bin"        // PAD SPACE
)

// sessionPadBit reports whether db's sessions have PAD_CHAR_TO_FULL_LENGTH among their sql_mode's tokens, compared as
// the AUTO_INCREMENT zero check compares its own token: trimmed, case-insensitive.
func sessionPadBit(t *testing.T, db *sql.DB) bool {
	t.Helper()
	var mode string
	if err := db.QueryRowContext(context.Background(), "SELECT @@SESSION.sql_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	for _, token := range strings.Split(mode, ",") {
		if strings.EqualFold(strings.TrimSpace(token), "PAD_CHAR_TO_FULL_LENGTH") {
			return true
		}
	}
	return false
}

// withOwnPad is mode, one quoted sql_mode literal, with PAD_CHAR_TO_FULL_LENGTH added when db's sessions have it. A
// fixture that replaces a pool's whole mode keeps the server's own PAD bit through it, so on a matrix row with the
// bit on both servers its pair stays equal and its job is judged as the row's other jobs are.
func withOwnPad(t *testing.T, db *sql.DB, mode string) string {
	t.Helper()
	if !sessionPadBit(t, db) {
		return mode
	}
	if inner := strings.Trim(mode, "'"); inner != "" {
		return "'PAD_CHAR_TO_FULL_LENGTH," + inner + "'"
	}
	return "'PAD_CHAR_TO_FULL_LENGTH'"
}

// padPool opens a pool on prefix's server, schema schema, whose sessions have the PAD bit on or off, and asserts it.
func padPool(t *testing.T, prefix, schema string, on bool) *sql.DB {
	t.Helper()
	mode := padOffMode
	if on {
		mode = padOnMode
	}
	db := openServer(t, prefix, schema, map[string]string{"sql_mode": mode})
	if got := sessionPadBit(t, db); got != on {
		t.Fatalf("%s pool: PAD_CHAR_TO_FULL_LENGTH = %v, want %v", prefix, got, on)
	}
	return db
}

// padPools is e with its two pools replaced by pools whose sessions have the given PAD bits.
func (e env) padPools(t *testing.T, srcOn, dstOn bool) env {
	t.Helper()
	e.src = padPool(t, "TEST_SOURCE", e.srcSchema, srcOn)
	e.dst = padPool(t, "TEST_DEST", e.dstSchema, dstOn)
	return e
}

// hexRows is table's rows on db as rows returns them, each column as HEX(), read on one connection of a pool whose
// sessions have the PAD bit off, so a session's padding cannot pass for a change.
func hexRows(t *testing.T, prefix, schema, table, orderBy string) []string {
	t.Helper()
	return rows(t, padPool(t, prefix, schema, false), table, orderBy)
}

// noJob requires that the job schema on e's destination holds no row of job j: a refused start does not register it.
func noJob(t *testing.T, e env) {
	t.Helper()
	var name string
	err := e.dst.QueryRowContext(context.Background(), "SHOW TABLES FROM `"+e.dstSchema+"` LIKE 'archiver_job'").Scan(&name)
	if err == sql.ErrNoRows {
		return
	}
	if err != nil {
		t.Fatal(err)
	}
	if n := count(t, e.dst, "SELECT COUNT(*) FROM `"+e.dstSchema+"`.archiver_job WHERE job_name = 'j'"); n != 0 {
		t.Errorf("job j has %d rows in the registry, want none: the refusal came before tracking", n)
	}
}

// padPairText is the start of PAD_CHAR_TO_FULL_LENGTH_CHECK's refusal of a pair whose sessions differ.
func padPairText(srcOn bool) string {
	src, dst := "off", "on"
	if srcOn {
		src, dst = "on", "off"
	}
	return "PAD_CHAR_TO_FULL_LENGTH_CHECK: the source session has PAD_CHAR_TO_FULL_LENGTH " + src +
		" and the destination session has it " + dst + ". "
}

const padKeyText = "PAD_CHAR_KEY_CHECK: both data sessions have PAD_CHAR_TO_FULL_LENGTH on, and this job addresses rows by CHAR columns: "

// wantPadKeyRefusal requires err to be PAD_CHAR_KEY_CHECK's refusal naming every entry of names.
func wantPadKeyRefusal(t *testing.T, err error, names ...string) {
	t.Helper()
	if err == nil || !strings.Contains(err.Error(), padKeyText) {
		t.Fatalf("Run = %v, want PAD_CHAR_KEY_CHECK", err)
	}
	for _, n := range names {
		if !strings.Contains(err.Error(), n) {
			t.Errorf("the refusal does not name %q:\n%s", n, err)
		}
	}
}

// TestMySQLPadCharPairRefused (PAD-1 T1): a source and a destination session whose PAD bits differ refuse the job, in
// each direction, for the three job types and under the bypass: PAD_CHAR_TO_FULL_LENGTH_CHECK names both settings,
// both servers' rows are unchanged, and no job or log row is written. The keys are integers, so only the pair decides.
func TestMySQLPadCharPairRefused(t *testing.T) {
	for _, typ := range []jobspec.Type{jobspec.Archive, jobspec.Purge, jobspec.CopyOnly} {
		for _, skip := range []bool{false, true} {
			for _, srcOn := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/skip=%v/source on=%v", typ, skip, srcOn), func(t *testing.T) {
					e := newEnv(t, "padpair")
					e.both(t, "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, c CHAR(4) "+noPad+") ENGINE=InnoDB")
					execAll(t, e.src, "INSERT INTO r VALUES (1, 'a'), (2, 'b')")
					p := e.padPools(t, srcOn, !srcOn)
					cfg := p.config(t, job(t, typ, "\n    root_table: r\n    primary_key: id\n    where: \"1=1\"\n"))
					cfg.SkipPolicy = skip
					_, err := p.run(t, cfg)
					if err == nil || !strings.HasPrefix(err.Error(), padPairText(srcOn)) {
						t.Fatalf("Run = %v, want %q", err, padPairText(srcOn))
					}
					if got := hexRows(t, "TEST_SOURCE", e.srcSchema, "r", "id"); !equal(got, []string{"1|61", "2|62"}) {
						t.Errorf("source r = %v, want both rows", got)
					}
					if n := count(t, e.dst, "SELECT COUNT(*) FROM r"); n != 0 {
						t.Errorf("destination r = %d rows, want 0", n)
					}
					noJob(t, e)
				})
			}
		}
	}
}

// The consult's fixture (PAD-1 T2): a CHAR(8) parent key and a CHAR(12) child foreign_key with a real InnoDB cascade.
// Under the mode on both sessions a stock archive found no children, and the parent's delete cascaded them uncopied.
func parentChildTables(parentKey, childFK string) []string {
	return []string{
		"CREATE TABLE parentrows (id " + parentKey + " NOT NULL PRIMARY KEY) ENGINE=InnoDB",
		"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, parent_id " + childFK + ", " +
			"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES parentrows (id) ON DELETE CASCADE) ENGINE=InnoDB",
	}
}

const parentChildJob = `
    root_table: parentrows
    primary_key: id
    where: "1=1"
    relations:
      - table: children
        primary_key: id
        foreign_key: parent_id
`

// TestMySQLPadCharKeysRefused (PAD-1 T2, T2b to T2f): with the PAD bit on both sessions, a job that addresses rows by
// a CHAR column is refused by PAD_CHAR_KEY_CHECK, which names the column, and both servers' rows are unchanged.
func TestMySQLPadCharKeysRefused(t *testing.T) {
	t.Run("T2: CHAR(8) to CHAR(12), a real cascade", func(t *testing.T) {
		e := newEnv(t, "padkeys")
		e.both(t, parentChildTables("CHAR(8) "+noPad, "CHAR(12) "+noPad)...)
		execAll(t, e.src, "INSERT INTO parentrows VALUES ('o1'), ('o1x')", "INSERT INTO children VALUES (1, 'o1'), (2, 'o1x')")
		p := e.padPools(t, true, true)
		_, err := p.run(t, p.config(t, job(t, jobspec.Archive, parentChildJob)))
		wantPadKeyRefusal(t, err, "parentrows.id char(8) (key)", "children.parent_id char(12) (foreign_key)")
		if got := hexRows(t, "TEST_SOURCE", e.srcSchema, "children", "id"); !equal(got, []string{"1|6F31", "2|6F3178"}) {
			t.Errorf("source children = %v, want both", got)
		}
		if got := hexRows(t, "TEST_SOURCE", e.srcSchema, "parentrows", "id"); !equal(got, []string{"6F31", "6F3178"}) {
			t.Errorf("source parentrows = %v, want both", got)
		}
		for _, tbl := range []string{"parentrows", "children"} {
			if n := count(t, e.dst, "SELECT COUNT(*) FROM "+tbl); n != 0 {
				t.Errorf("destination %s = %d rows, want 0", tbl, n)
			}
		}
		noJob(t, e)
	})

	// T2b: one table, a CHAR(8) key, 'a' and 'a' + a real tab + 'x', batch size 1. Under the mode the first page's
	// padded 'a' is the cursor, and the tab key sorts below it, so a stock run skipped it.
	for _, typ := range []jobspec.Type{jobspec.Archive, jobspec.Purge} {
		t.Run("T2b: a skipped root, "+string(typ), func(t *testing.T) {
			e := newEnv(t, "padroot")
			e.both(t, "CREATE TABLE r (id CHAR(8) "+noPad+" NOT NULL PRIMARY KEY) ENGINE=InnoDB")
			execAll(t, e.src, "INSERT INTO r VALUES ('a'), (CONCAT('a', CHAR(9), 'x'))")
			p := e.padPools(t, true, true)
			cfg := p.config(t, job(t, typ, "\n    root_table: r\n    primary_key: id\n    where: \"1=1\"\n"))
			cfg.Processing.BatchSize = 1
			_, err := p.run(t, cfg)
			wantPadKeyRefusal(t, err, "r.id char(8) (key)")
			if got := hexRows(t, "TEST_SOURCE", e.srcSchema, "r", "HEX(id)"); !equal(got, []string{"61", "610978"}) {
				t.Errorf("source r = %v, want 61 and 610978", got)
			}
			noJob(t, e)
		})
	}

	// T2c: a VARCHAR(8) parent key and a CHAR(8) child foreign_key, no declared foreign key: with the mode on both
	// sessions a stock run left the children behind. A relation never pairs a CHAR with a VARCHAR column (CVR-1), and
	// RelationKeys runs before PadCharKeys, so with both sessions off or both on RELATION_KEY_CHECK refuses it; a
	// differing pair is refused by PadCharMode first, as every job is (T1).
	for _, on := range []bool{false, true} {
		t.Run(fmt.Sprintf("T2c: VARCHAR(8) to CHAR(8), both sessions on=%v", on), func(t *testing.T) {
			e := newEnv(t, "padvc")
			e.both(t, "CREATE TABLE parentrows (id VARCHAR(8) "+noPad+" NOT NULL PRIMARY KEY) ENGINE=InnoDB",
				"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, parent_id CHAR(8) "+noPad+", KEY ix_parent (parent_id)) ENGINE=InnoDB")
			execAll(t, e.src, "INSERT INTO parentrows VALUES ('p1'), ('p2')", "INSERT INTO children VALUES (1, 'p1'), (2, 'p2')")
			p := e.padPools(t, on, on)
			_, err := p.run(t, p.config(t, job(t, jobspec.Archive, parentChildJob)))
			const want = "children.parent_id (char(8)) -> parentrows.id (varchar(8)): CHAR and VARCHAR do not pair"
			if err == nil || !strings.HasPrefix(err.Error(), "RELATION_KEY_CHECK: ") || !strings.Contains(err.Error(), want) {
				t.Fatalf("Run = %v, want RELATION_KEY_CHECK naming %q", err, want)
			}
			if n := count(t, e.src, "SELECT COUNT(*) FROM children"); n != 2 {
				t.Errorf("source children = %d, want 2", n)
			}
			if n := count(t, e.src, "SELECT COUNT(*) FROM parentrows"); n != 2 {
				t.Errorf("source parentrows = %d, want 2", n)
			}
			for _, tbl := range []string{"parentrows", "children"} {
				if n := count(t, e.dst, "SELECT COUNT(*) FROM "+tbl); n != 0 {
					t.Errorf("destination %s = %d rows, want 0", tbl, n)
				}
			}
			noJob(t, e)
		})
	}

	// T2d, under the bypass: the source key is (id); the destination's own primary key is (id, code CHAR(8)), which a
	// source-only walk would not see.
	t.Run("T2d: the destination's own primary key, under the bypass", func(t *testing.T) {
		e := newEnv(t, "paddpk")
		execAll(t, e.src, "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, code CHAR(8) "+noPad+" NOT NULL) ENGINE=InnoDB",
			"INSERT INTO r VALUES (1, 'a'), (2, 'b')")
		execAll(t, e.dst, "CREATE TABLE r (id BIGINT NOT NULL, code CHAR(8) "+noPad+" NOT NULL, PRIMARY KEY (id, code)) ENGINE=InnoDB")
		p := e.padPools(t, true, true)
		cfg := p.config(t, job(t, jobspec.Archive, "\n    root_table: r\n    primary_key: id\n    where: \"1=1\"\n"))
		cfg.SkipPolicy = true
		_, err := p.run(t, cfg)
		wantPadKeyRefusal(t, err, "destination:r.code char(8) (primary key)")
		if n := count(t, e.src, "SELECT COUNT(*) FROM r"); n != 2 {
			t.Errorf("source r = %d rows, want 2", n)
		}
		if n := count(t, e.dst, "SELECT COUNT(*) FROM r"); n != 0 {
			t.Errorf("destination r = %d rows, want 0", n)
		}
	})

	// T2e, under the bypass: no CHAR key anywhere; the only CHAR is the destination's relation column, under a name in
	// another case (source parent_id VARCHAR(8), destination PARENT_ID CHAR(8)). It is found by MySQL's identifier
	// comparison, apart from T2d's primary-key walk.
	t.Run("T2e: a destination relation column in another case, under the bypass", func(t *testing.T) {
		e := newEnv(t, "padcase")
		execAll(t, e.src, "CREATE TABLE parentrows (id VARCHAR(8) "+noPad+" NOT NULL PRIMARY KEY) ENGINE=InnoDB",
			"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, parent_id VARCHAR(8) "+noPad+", KEY ix_parent (parent_id)) ENGINE=InnoDB",
			"INSERT INTO parentrows VALUES ('p1')", "INSERT INTO children VALUES (1, 'p1')")
		execAll(t, e.dst, "CREATE TABLE parentrows (id VARCHAR(8) "+noPad+" NOT NULL PRIMARY KEY) ENGINE=InnoDB",
			"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, PARENT_ID CHAR(8) "+noPad+", KEY ix_parent (PARENT_ID)) ENGINE=InnoDB")
		p := e.padPools(t, true, true)
		cfg := p.config(t, job(t, jobspec.Archive, parentChildJob))
		cfg.SkipPolicy = true
		_, err := p.run(t, cfg)
		wantPadKeyRefusal(t, err, "destination:children.PARENT_ID char(8) (foreign_key)")
		if n := count(t, e.src, "SELECT COUNT(*) FROM children"); n != 1 {
			t.Errorf("source children = %d, want 1", n)
		}
		if n := count(t, e.dst, "SELECT COUNT(*) FROM children"); n != 0 {
			t.Errorf("destination children = %d, want 0", n)
		}
	})

	// T2f: a nested relation whose only CHAR columns are one non-first component of its tuple, CHAR on both sides: the
	// parent's key column and the child's foreign_key column.
	t.Run("T2f: a non-first component of a nested relation's tuple", func(t *testing.T) {
		e := newEnv(t, "padtuple")
		e.both(t, "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY) ENGINE=InnoDB",
			"CREATE TABLE mid (id INT NOT NULL, code CHAR(4) "+noPad+" NOT NULL, r_id BIGINT NOT NULL, PRIMARY KEY (id, code), "+
				"KEY ix_r (r_id)) ENGINE=InnoDB",
			"CREATE TABLE leaf (id INT NOT NULL PRIMARY KEY, mid_id INT, mid_code CHAR(4) "+noPad+", KEY ix_mid (mid_id, mid_code)) ENGINE=InnoDB")
		execAll(t, e.src, "INSERT INTO r VALUES (1)", "INSERT INTO mid VALUES (10, 'a', 1)", "INSERT INTO leaf VALUES (100, 10, 'a')")
		p := e.padPools(t, true, true)
		_, err := p.run(t, p.config(t, job(t, jobspec.Archive, `
    root_table: r
    primary_key: id
    where: "1=1"
    relations:
      - table: mid
        primary_key: [id, code]
        foreign_key: r_id
        relations:
          - table: leaf
            primary_key: id
            foreign_key: [mid_id, mid_code]
            references: [id, code]
`)))
		wantPadKeyRefusal(t, err, "mid.code char(4) (key)", "leaf.mid_code char(4) (foreign_key)")
		for _, tbl := range []string{"r", "mid", "leaf"} {
			if n := count(t, e.src, "SELECT COUNT(*) FROM "+tbl); n != 1 {
				t.Errorf("source %s = %d rows, want 1", tbl, n)
			}
		}
	})
}

// TestMySQLPadCharPayloadControl (PAD-1 T3, the control): with the PAD bit on both sessions, integer keys and a short
// CHAR payload run. Both sessions return the payload padded to its full width, the copy is counted, and a where that
// matches differently without the mode still selects by the mode: LENGTH(c) = 8 holds for every row under it.
func TestMySQLPadCharPayloadControl(t *testing.T) {
	e := newEnv(t, "padpay")
	e.both(t, "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY, c CHAR(8) "+noPad+") ENGINE=InnoDB")
	execAll(t, e.src, "INSERT INTO r VALUES (1, 'ab'), (2, 'cd'), (3, 'abcdefgh')")
	if n := count(t, padPool(t, "TEST_SOURCE", e.srcSchema, false), "SELECT COUNT(*) FROM r WHERE LENGTH(c) = 8"); n != 1 {
		t.Fatalf("without the mode the where matches %d rows, want 1", n)
	}
	p := e.padPools(t, true, true)
	rep := p.mustRun(t, p.config(t, job(t, jobspec.CopyOnly, "\n    root_table: r\n    primary_key: id\n    where: \"LENGTH(c) = 8\"\n")))
	if rep.Copied["r"] != 3 {
		t.Errorf("copied %d rows of r, want 3: %+v", rep.Copied["r"], rep)
	}
	want := []string{"1|6162202020202020", "2|6364202020202020", "3|6162636465666768"}
	for _, side := range []struct {
		name string
		db   *sql.DB
	}{{"source", p.src}, {"destination", p.dst}} {
		if got := rows(t, side.db, "r", "id"); !equal(got, want) {
			t.Errorf("%s session's rows = %v, want %v", side.name, got, want)
		}
	}
}

// pendingState is what a refused start must leave as it was: the log's rows, the job's status, both servers' row
// counts. It is read on one connection per server, of one mode, so a session's padding cannot pass for a change.
func pendingState(t *testing.T, src, dst *sql.Conn, jobSchema string, tables []string) string {
	t.Helper()
	ctx := context.Background()
	var id int64
	var status int
	if err := dst.QueryRowContext(ctx, "SELECT id, job_status FROM `"+jobSchema+"`.archiver_job WHERE job_name = 'j'").Scan(&id, &status); err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "job status %d\n", status)
	logRows, err := dst.QueryContext(ctx, fmt.Sprintf("SELECT * FROM `%s`.archiver_job_log_%d", jobSchema, id))
	if err != nil {
		t.Fatal(err)
	}
	cols, _ := logRows.Columns()
	_ = logRows.Close()
	hexed := make([]string, len(cols))
	for i, c := range cols {
		hexed[i] = "IFNULL(HEX(`" + c + "`), 'NULL')"
	}
	q := fmt.Sprintf("SELECT CONCAT_WS('|', %s) FROM `%s`.archiver_job_log_%d ORDER BY 1", strings.Join(hexed, ", "), jobSchema, id)
	lr, err := dst.QueryContext(ctx, q)
	if err != nil {
		t.Fatal(err)
	}
	for lr.Next() {
		var s string
		if err := lr.Scan(&s); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&b, "log %s\n", s)
	}
	_ = lr.Close()
	for _, side := range []struct {
		name string
		conn *sql.Conn
	}{{"source", src}, {"destination", dst}} {
		for _, tbl := range tables {
			var n int64
			if err := side.conn.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+tbl).Scan(&n); err != nil {
				t.Fatal(err)
			}
			fmt.Fprintf(&b, "%s %s %d\n", side.name, tbl, n)
		}
	}
	return b.String()
}

// TestMySQLPadCharPendingWork (PAD-1 T4): a job with a committed, unfinished log entry from a run with both sessions
// off, started with both on, is refused before it attaches: the log's keys and statuses, the job's status and both
// servers' rows are as they were. On stock the start replayed the entry.
func TestMySQLPadCharPendingWork(t *testing.T) {
	e := newEnv(t, "padpend")
	e.both(t, orderTables(noPad)...)
	seedOrders(t, e, 3)
	off := e.padPools(t, false, false)
	off.interrupted(t, off.config(t, job(t, jobspec.Archive, orderJob)), atCommitted)
	if st := statuses(t, e.dst, e.dstSchema); st[int(tracking.StatusCopied)] != 2 {
		t.Fatalf("log = %v, want 2 copied entries pending", st)
	}

	ctx := context.Background()
	srcConn, err := padPool(t, "TEST_SOURCE", e.srcSchema, false).Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = srcConn.Close() }()
	dstConn, err := padPool(t, "TEST_DEST", e.dstSchema, false).Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = dstConn.Close() }()
	tables := []string{"orders", "order_lines", "line_notes"}
	before := pendingState(t, srcConn, dstConn, e.dstSchema, tables)

	on := e.padPools(t, true, true)
	_, err = on.run(t, on.config(t, job(t, jobspec.Archive, orderJob)))
	wantPadKeyRefusal(t, err, "orders.id char(36) (key)")
	if after := pendingState(t, srcConn, dstConn, e.dstSchema, tables); after != before {
		t.Errorf("the refused start changed the pending state:\nbefore:\n%s\nafter:\n%s", before, after)
	}
}

// legacySeed writes what a stock run with both sessions on left (PAD-1 T4b): the fixed binary refuses such a run
// before it attaches to tracking, so the state cannot be made by running. Identities and preflight's result come from
// cfg's pools, both off; the writer's pools have the bit on: the tracking store, the job's normal locks and its
// attachment as start makes them, the roots the where selects read with the root key's definition (asserted padded),
// and in one destination transaction copy's business rows, then the log entry of status st. The locks are released
// before it returns, or the next run would meet them.
func (e env) legacySeed(t *testing.T, cfg Config, roots string, st tracking.Status, copyRows func(tx *sql.Tx, src *sql.DB, keys []key.Key)) []key.Key {
	t.Helper()
	ctx := context.Background()
	src, dst, res, err := prepare(ctx, cfg)
	if err != nil {
		t.Fatalf("prepare with both sessions off: %v", err)
	}
	binding, err := bindingOf(cfg.Spec, src, dst, res)
	if err != nil {
		t.Fatal(err)
	}
	on := e.padPools(t, true, true)
	w := cfg
	w.Source, w.Destination = on.src, on.dst
	e.record(w)
	store, err := tracking.Open(ctx, on.dst, w.JobSchema)
	if err != nil {
		t.Fatal(err)
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	held, err := lockJob(runCtx, cancel, w, store, binding, whoOf(src, res))
	if err != nil {
		t.Fatal(err)
	}
	defer held.release(w.Logger)
	rootKey := res.Keys[w.Spec.RootTable]
	j, err := store.Attach(runCtx, tracking.JobInput{Name: w.Name, Type: w.Spec.Type, RootKey: rootKey, Binding: binding})
	if err != nil {
		t.Fatal(err)
	}
	r, err := on.src.QueryContext(ctx, roots)
	if err != nil {
		t.Fatal(err)
	}
	var keys []key.Key
	for r.Next() {
		k, err := rootKey.Scan(r)
		if err != nil {
			t.Fatal(err)
		}
		if b, ok := k[0].([]byte); !ok || len(b) != 8 {
			t.Fatalf("root key %q read with the mode: want 8 bytes, padded", k[0])
		}
		keys = append(keys, k)
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	_ = r.Close()
	tx, err := on.dst.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if copyRows != nil {
		copyRows(tx, on.src, keys)
	}
	if err := j.Insert(ctx, tx, st, keys); err != nil {
		_ = tx.Rollback()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	return keys
}

// copyTables returns a copyRows that inserts every row of each table on the source, read with the mode, into tx.
func copyTables(t *testing.T, tables ...string) func(*sql.Tx, *sql.DB, []key.Key) {
	return func(tx *sql.Tx, src *sql.DB, _ []key.Key) {
		t.Helper()
		ctx := context.Background()
		for _, tbl := range tables {
			r, err := src.QueryContext(ctx, "SELECT * FROM "+tbl)
			if err != nil {
				t.Fatal(err)
			}
			cols, _ := r.Columns()
			var batch [][]any
			for r.Next() {
				vals := make([]any, len(cols))
				ptrs := make([]any, len(cols))
				for i := range vals {
					ptrs[i] = &vals[i]
				}
				if err := r.Scan(ptrs...); err != nil {
					t.Fatal(err)
				}
				batch = append(batch, vals)
			}
			_ = r.Close()
			ph := "(" + strings.TrimSuffix(strings.Repeat("?, ", len(cols)), ", ") + ")"
			for _, vals := range batch {
				if _, err := tx.ExecContext(ctx, "INSERT INTO "+tbl+" VALUES "+ph, vals...); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
}

// TestMySQLPadCharLegacyLog (PAD-1 T4b, the record of spec §6's three rows): a job a stock run left pending with both
// sessions on, started with both off and every check enabled. The typed log reads its keys back as the current
// session returns them. Green before and after: no code here acts on a changed mode.
func TestMySQLPadCharLegacyLog(t *testing.T) {
	// Equal widths, CHAR(8) to CHAR(8), under each collation: recovery replays both roots and the fetch finds no new one.
	for _, cs := range []struct{ name, spec string }{{"NO PAD", noPad}, {"PAD SPACE", padSpace}} {
		for _, typ := range []jobspec.Type{jobspec.Archive, jobspec.Purge} {
			t.Run(string(typ)+", CHAR(8) to CHAR(8), "+cs.name, func(t *testing.T) {
				e := newEnv(t, "padlegacy")
				e.both(t, parentChildTables("CHAR(8) "+cs.spec, "CHAR(8) "+cs.spec)...)
				execAll(t, e.src, "INSERT INTO parentrows VALUES ('o1'), ('o2')", "INSERT INTO children VALUES (1, 'o1'), (2, 'o2')")
				off := e.padPools(t, false, false)
				cfg := off.config(t, job(t, typ, parentChildJob))
				st := tracking.StatusDeleting
				var copyRows func(*sql.Tx, *sql.DB, []key.Key)
				if typ == jobspec.Archive {
					st, copyRows = tracking.StatusCopied, copyTables(t, "parentrows", "children")
				}
				e.legacySeed(t, cfg, "SELECT id FROM parentrows ORDER BY id", st, copyRows)

				rep := off.mustRun(t, off.config(t, job(t, typ, parentChildJob)))
				if rep.Recovered != 2 || rep.Roots != 0 {
					t.Errorf("report %+v, want 2 recovered and no new root", rep)
				}
				for _, tbl := range []string{"parentrows", "children"} {
					if n := count(t, e.src, "SELECT COUNT(*) FROM "+tbl); n != 0 {
						t.Errorf("source %s = %d rows, want 0", tbl, n)
					}
				}
				if typ == jobspec.Archive {
					if got := hexRows(t, "TEST_DEST", e.dstSchema, "children", "id"); !equal(got, []string{"1|6F31", "2|6F32"}) {
						t.Errorf("destination children = %v, want both", got)
					}
				}
			})
		}
	}

	// The wider cascade, CHAR(8) to CHAR(12), NO PAD: the stock copy missed the children. Recovery rediscovers them,
	// finds the destination without them and stops before any delete; nothing is lost.
	t.Run("archive, CHAR(8) to CHAR(12), NO PAD, a cascade", func(t *testing.T) {
		e := newEnv(t, "padlegacyw")
		e.both(t, parentChildTables("CHAR(8) "+noPad, "CHAR(12) "+noPad)...)
		execAll(t, e.src, "INSERT INTO parentrows VALUES ('o1'), ('o2')", "INSERT INTO children VALUES (1, 'o1'), (2, 'o2')")
		off := e.padPools(t, false, false)
		e.legacySeed(t, off.config(t, job(t, jobspec.Archive, parentChildJob)), "SELECT id FROM parentrows ORDER BY id",
			tracking.StatusCopied, copyTables(t, "parentrows"))

		_, err := off.run(t, off.config(t, job(t, jobspec.Archive, parentChildJob)))
		ue := wantErr[*UncopiedError](t, err)
		if len(ue.Missing) != 1 || ue.Missing[0].Table != "children" || ue.Missing[0].Count != 2 {
			t.Errorf("missing = %+v, want the two children", ue.Missing)
		}
		for _, tbl := range []string{"parentrows", "children"} {
			if n := count(t, e.src, "SELECT COUNT(*) FROM "+tbl); n != 2 {
				t.Errorf("source %s = %d rows, want 2", tbl, n)
			}
		}
		if st := statuses(t, e.dst, e.dstSchema); st[int(tracking.StatusCopied)] != 2 {
			t.Errorf("log = %v, want the 2 entries still copied", st)
		}
	})

	// A purge whose where matches differently without the mode: under it LENGTH(RTRIM(c)) = LENGTH(c) holds for the
	// full-width value only. Recovery replays the one logged root; the fetch then selects the other and deletes it.
	t.Run("purge, a where that matches differently", func(t *testing.T) {
		e := newEnv(t, "padlegacyp")
		execAll(t, e.src, "CREATE TABLE parentrows (id CHAR(8) "+noPad+" NOT NULL PRIMARY KEY, c CHAR(4) "+noPad+") ENGINE=InnoDB",
			"CREATE TABLE children (id INT NOT NULL PRIMARY KEY, parent_id CHAR(8) "+noPad+", "+
				"CONSTRAINT fk_children_parent FOREIGN KEY (parent_id) REFERENCES parentrows (id)) ENGINE=InnoDB",
			"INSERT INTO parentrows VALUES ('a', 'abcd'), ('b', 'ab')", "INSERT INTO children VALUES (1, 'a'), (2, 'b')")
		const where = "LENGTH(RTRIM(c)) = LENGTH(c)"
		body := strings.Replace(parentChildJob, `"1=1"`, `"`+where+`"`, 1)
		off := e.padPools(t, false, false)
		keys := e.legacySeed(t, off.config(t, job(t, jobspec.Purge, body)), "SELECT id FROM parentrows WHERE "+where+" ORDER BY id",
			tracking.StatusDeleting, nil)
		if len(keys) != 1 || !slices.Equal(keys[0][0].([]byte), []byte("a       ")) {
			t.Fatalf("the where selected %q under the mode, want only 'a'", keys)
		}

		rep := off.mustRun(t, off.config(t, job(t, jobspec.Purge, body)))
		if rep.Recovered != 1 || rep.Roots != 1 {
			t.Errorf("report %+v, want 1 recovered and 1 newly selected root", rep)
		}
		for _, tbl := range []string{"parentrows", "children"} {
			if n := count(t, e.src, "SELECT COUNT(*) FROM "+tbl); n != 0 {
				t.Errorf("source %s = %d rows, want 0: both trees deleted", tbl, n)
			}
		}
	})
}

// TestMySQLPadCharDryRun (PAD-1 T5): dry-run runs the same two refusals, through Explain.
func TestMySQLPadCharDryRun(t *testing.T) {
	t.Run("a differing pair", func(t *testing.T) {
		e := newEnv(t, "paddrypair")
		e.both(t, "CREATE TABLE r (id BIGINT NOT NULL PRIMARY KEY) ENGINE=InnoDB")
		p := e.padPools(t, false, true)
		_, err := Explain(context.Background(), p.config(t, job(t, jobspec.Archive, "\n    root_table: r\n    primary_key: id\n    where: \"1=1\"\n")))
		if err == nil || !strings.HasPrefix(err.Error(), padPairText(false)) {
			t.Fatalf("Explain = %v, want %q", err, padPairText(false))
		}
	})
	t.Run("a CHAR key on a both-on pair", func(t *testing.T) {
		e := newEnv(t, "paddrykeys")
		e.both(t, parentChildTables("CHAR(8) "+noPad, "CHAR(12) "+noPad)...)
		execAll(t, e.src, "INSERT INTO parentrows VALUES ('o1')", "INSERT INTO children VALUES (1, 'o1')")
		p := e.padPools(t, true, true)
		_, err := Explain(context.Background(), p.config(t, job(t, jobspec.Archive, parentChildJob)))
		wantPadKeyRefusal(t, err, "parentrows.id char(8) (key)", "children.parent_id char(12) (foreign_key)")
	})
}
