//go:build integration

package cmd

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/dbsmedya/goarchive/v3/internal/engine"
)

// pageJobs archives old documents with their pages.
const pageJobs = `
  archive_docs:
    job_type: archive
    root_table: docs
    primary_key: id
    where: "placed < '2020-01-01'"
    relations:
      - table: pages
        primary_key: [doc_id, page_no]
        foreign_key: doc_id
`

// TestMySQLArchiveRowsWiderThanThePacket (M7c-F1): a row, and so an INSERT, may be larger
// than the destination's max_allowed_packet; only each value must fit it. Every page has two
// values of three fifths of the destination's packet (at most 2.5 MiB), so a page is 1.2
// packets and each INSERT (batch_size 2 rows) 2.4. Environment pair (R56): on the estate
// (64 MiB) the values are 2.5 MiB and everything fits either way; under the matrix row
// max_allowed_packet_4m the server dropped the connection over the INSERT while the driver
// assumed its own 64 MiB and sent the values inline.
func TestMySQLArchiveRowsWiderThanThePacket(t *testing.T) {
	f := newFixture(t, "packet", pageJobs)
	ddl := []string{
		"CREATE TABLE docs (id INT NOT NULL, placed DATE NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB",
		"CREATE TABLE pages (doc_id INT NOT NULL, page_no INT NOT NULL, body LONGBLOB, scan LONGBLOB, " +
			"PRIMARY KEY (doc_id, page_no), CONSTRAINT fk_pages_doc FOREIGN KEY (doc_id) REFERENCES docs (id)) ENGINE=InnoDB",
	}
	mustExec(t, f.src, ddl...)
	mustExec(t, f.dst, ddl...)
	packet := scalar(t, f.dst, "SELECT @@GLOBAL.max_allowed_packet")
	size := min(5<<19, packet*3/5)
	for doc, placed := range []string{"2019-01-01", "2019-02-01", "2024-01-01"} {
		mustExec(t, f.src, fmt.Sprintf("INSERT INTO docs VALUES (%d, '%s')", doc, placed))
		for page := range 2 {
			mustExec(t, f.src, fmt.Sprintf("INSERT INTO pages VALUES (%d, %d, REPEAT('b', %d), NULL)", doc, page, size),
				fmt.Sprintf("UPDATE pages SET scan = REPEAT('s', %d) WHERE doc_id = %d AND page_no = %d", size, doc, page))
		}
	}

	if out, err := execute(t, "archive", "-c", f.config, "--job", "archive_docs"); err != nil {
		t.Fatalf("archive of %d-byte pages into a %d-byte packet: %v\n%s", 2*size, packet, err, out)
	}
	if got := scalar(t, f.src, "SELECT COUNT(*) FROM pages"); got != 2 {
		t.Errorf("source pages = %d, want the recent document's 2", got)
	}
	if got := scalar(t, f.dst, fmt.Sprintf("SELECT COUNT(*) FROM pages WHERE LENGTH(body) = %d AND LENGTH(scan) = %d", size, size)); got != 4 {
		t.Errorf("destination pages of 2 × %d bytes = %d, want the old documents' 4", size, got)
	}
}

// packetDstRow is the environment-matrix row that lowers the destination's
// max_allowed_packet only (tests/envmatrix/rows.tsv). TestMatrixPacketRowDeclared
// (tests/harness) ties the two, so a rename of either cannot make the test below skip on
// its own row.
const packetDstRow = "max_allowed_packet_dst_4m"

// TestMySQLArchiveValueLargerThanThePacket (PKT-1, M7c-F1): one value larger than the
// destination's max_allowed_packet cannot be sent, so its batch fails with PacketError
// naming the table, column and size, and nothing of it is copied, logged or deleted. Such a
// value exists only where the source's packet is larger than the destination's: the matrix
// row packetDstRow. Environment pair (R56): the test runs there and skips on the estate and
// every other row; on packetDstRow a skip is a failure, so a setup that did not apply cannot
// pass empty.
func TestMySQLArchiveValueLargerThanThePacket(t *testing.T) {
	row := os.Getenv("TEST_MATRIX_ROW")
	srcPacket := scalar(t, serverFor(t, "TEST_SOURCE").open(t, ""), "SELECT @@GLOBAL.max_allowed_packet")
	dstPacket := scalar(t, serverFor(t, "TEST_DEST").open(t, ""), "SELECT @@GLOBAL.max_allowed_packet")
	size := dstPacket + 1<<20
	// The seed's REPEAT must fit the source session: string functions return NULL past it.
	if srcPacket < size+1<<20 {
		why := fmt.Sprintf("row %q: source max_allowed_packet %d, destination %d: no value can exceed the destination's and fit the source's",
			row, srcPacket, dstPacket)
		if row == packetDstRow {
			t.Fatalf("the row's destination-only setup did not apply: %s", why)
		}
		t.Skip(why)
	}
	t.Logf("row %q: source max_allowed_packet %d, destination %d; a value of %d bytes", row, srcPacket, dstPacket, size)

	f := newFixture(t, "packetvalue", pageJobs)
	ddl := []string{
		"CREATE TABLE docs (id INT NOT NULL, placed DATE NOT NULL, PRIMARY KEY (id)) ENGINE=InnoDB",
		"CREATE TABLE pages (doc_id INT NOT NULL, page_no INT NOT NULL, body LONGBLOB, scan LONGBLOB, " +
			"PRIMARY KEY (doc_id, page_no), CONSTRAINT fk_pages_doc FOREIGN KEY (doc_id) REFERENCES docs (id)) ENGINE=InnoDB",
	}
	mustExec(t, f.src, ddl...)
	mustExec(t, f.dst, ddl...)
	for doc, placed := range []string{"2019-01-01", "2019-02-01", "2024-01-01"} {
		mustExec(t, f.src, fmt.Sprintf("INSERT INTO docs VALUES (%d, '%s')", doc, placed),
			fmt.Sprintf("INSERT INTO pages VALUES (%d, 0, 'body', NULL)", doc))
	}
	mustExec(t, f.src, fmt.Sprintf("UPDATE pages SET scan = REPEAT('s', %d) WHERE doc_id = 0", size))
	if got := scalar(t, f.src, "SELECT COALESCE(LENGTH(scan), 0) FROM pages WHERE doc_id = 0"); got != size {
		t.Fatalf("seeded scan = %d bytes, want %d", got, size)
	}

	out, err := execute(t, "archive", "-c", f.config, "--job", "archive_docs")
	var pe *engine.PacketError
	if !errors.As(err, &pe) {
		t.Fatalf("archive of a %d-byte value into a %d-byte packet: err = %v, want a PacketError\n%s", size, dstPacket, err, out)
	}
	if pe.Table != "pages" || pe.Column != "scan" || int64(pe.Bytes) != size {
		t.Errorf("PacketError = %+v, want pages.scan of %d bytes", *pe, size)
	}
	for table, want := range map[string]int64{"docs": 3, "pages": 3} {
		if got := scalar(t, f.src, "SELECT COUNT(*) FROM "+table); got != want {
			t.Errorf("source %s = %d, want all %d kept", table, got, want)
		}
		if got := scalar(t, f.dst, "SELECT COUNT(*) FROM "+table); got != 0 {
			t.Errorf("destination %s = %d, want none", table, got)
		}
	}
	id := scalar(t, f.dst, "SELECT id FROM archiver_job WHERE job_name = 'archive_docs'")
	if got := scalar(t, f.dst, fmt.Sprintf("SELECT COUNT(*) FROM archiver_job_log_%d", id)); got != 0 {
		t.Errorf("log rows = %d, want none", got)
	}
}

// inlineColumns is t64's value columns: with the integer key, 64 columns.
const inlineColumns = 63

// inlineJobs archives t64 under sha256 verification.
const inlineJobs = `
  archive_t64:
    job_type: archive
    root_table: t64
    primary_key: id
    where: "1=1"
    verification: sha256
`

// inlineValue is the SQL of row id's value in column k: 63 ASCII bytes, unique to the row and column.
func inlineValue(id string, k int) string {
	return fmt.Sprintf("LPAD(CONCAT(%s, ':%d'), 63, '.')", id, k)
}

// TestMySQLArchiveInlineValuesWiderThanThePacket (L2): an INSERT of many short values is larger than the
// destination's max_allowed_packet although no value is near it. The driver sends a value shorter than
// max_allowed_packet/(parameters+1) inline, so 1,023 rows of 64 columns with 63-byte values need about 4.27 MB in one
// EXECUTE, more than a 4 MiB packet allows, and the batch fails whole (Codex's measurement: PacketError at 4 MiB,
// "driver: bad connection" at 64 KiB, the source kept). The copy now sizes each INSERT by bytes and splits it, so the
// archive of 1,050 rows at batch_size 1024 completes with every value intact. On the estate (64 MiB) it is a smoke
// test; on the matrix row packetDstRow it asserts the 4 MiB destination and a stock INSERT of at least 1,005 rows,
// the measured failing size, so a setup that did not apply cannot pass; the rows max_allowed_packet_4m and
// max_allowed_packet_64k run it too.
func TestMySQLArchiveInlineValuesWiderThanThePacket(t *testing.T) {
	const rows = 1050
	f := newFixture(t, "packetinline", inlineJobs)
	setConfig(t, f, "processing:\n  batch_size: 2\n  batch_delete_size: 2\n", "processing:\n  batch_size: 1024\n  batch_delete_size: 1024\n")
	if row := os.Getenv("TEST_MATRIX_ROW"); row == packetDstRow {
		packet := scalar(t, f.dst, "SELECT @@GLOBAL.max_allowed_packet")
		capacity := scalar(t, f.dst, "SELECT @@GLOBAL.max_error_count")
		if capacity == 0 {
			capacity = 1024 // the pool raises a session at 0 (MAX_ERROR_COUNT_CHECK)
		}
		chunk := min(1024, 65535/(inlineColumns+1), capacity)
		if packet != 4<<20 || chunk < 1005 {
			t.Fatalf("row %s: destination max_allowed_packet %d and a stock INSERT of %d rows; want 4194304 and at least 1005: "+
				"the row's setup did not apply", row, packet, chunk)
		}
	}
	cols, values, same := []string{"id INT NOT NULL PRIMARY KEY"}, []string{"n"}, []string{}
	for k := 1; k <= inlineColumns; k++ {
		cols = append(cols, fmt.Sprintf("c%d VARCHAR(63) CHARACTER SET ascii NOT NULL", k))
		values = append(values, inlineValue("n", k))
		same = append(same, fmt.Sprintf("c%d = %s", k, inlineValue("id", k)))
	}
	ddl := "CREATE TABLE t64 (" + strings.Join(cols, ", ") + ") ENGINE=InnoDB"
	mustExec(t, f.src, ddl)
	mustExec(t, f.dst, ddl)
	digits := "(SELECT 0 d UNION ALL SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3 UNION ALL SELECT 4 UNION ALL SELECT 5 " +
		"UNION ALL SELECT 6 UNION ALL SELECT 7 UNION ALL SELECT 8 UNION ALL SELECT 9)"
	mustExec(t, f.src, fmt.Sprintf("INSERT INTO t64 SELECT %s FROM (SELECT a.d + 10*b.d + 100*c.d + 1000*e.d AS n "+
		"FROM %s a, %s b, %s c, (SELECT 0 d UNION ALL SELECT 1) e) s WHERE n < %d", strings.Join(values, ", "), digits, digits, digits, rows))

	if out, err := execute(t, "archive", "-c", f.config, "--job", "archive_t64"); err != nil {
		t.Fatalf("archive of %d rows of %d inline values: %v\n%s", rows, inlineColumns, err, out)
	}
	if got := scalar(t, f.src, "SELECT COUNT(*) FROM t64"); got != 0 {
		t.Errorf("source t64 = %d rows, want none", got)
	}
	if got := scalar(t, f.dst, "SELECT COUNT(*) FROM t64 WHERE id BETWEEN 0 AND 1049 AND "+strings.Join(same, " AND ")); got != rows {
		t.Errorf("destination t64 rows with every value as seeded = %d, want %d", got, rows)
	}
}

// packet32kRun names the explicit run of TestMySQLArchiveTwoRowLongDataControl: a throwaway server whose global
// max_allowed_packet is 32768, as both the source's and the destination's server (TEST_DEST_*).
const packet32kRun = "TEST_PACKET_32K"

// blobJobs archives blobs under sha256 verification.
const blobJobs = `
  archive_blobs:
    job_type: archive
    root_table: blobs
    primary_key: id
    where: "1=1"
    verification: sha256
`

// TestMySQLArchiveTwoRowLongDataControl (L2, Codex review finding 1): fewer rows can need a larger packet. With
// an integer key and 124 BLOBs of 259 bytes, one row's EXECUTE is 32,773 bytes at a 32 KiB packet, as the driver
// sends a value under max_allowed_packet/(parameters+1) inline (260 bytes for one row), while two rows stream every
// BLOB as long data (130 bytes) and send 559. So an INSERT that fits is kept whole: at batch_size 2 the archive
// completes; at batch_size 1 the one row cannot be sent at all, and the batch fails with the table's PacketError,
// whose remedy is the packet, not a smaller batch, and nothing is copied, logged or deleted. It runs only in its
// named run (packet32kRun=1, TEST_DEST_* on a throwaway 32 KiB server, tests/README.md); elsewhere it skips, and
// in its run a skip is a failure.
func TestMySQLArchiveTwoRowLongDataControl(t *testing.T) {
	if os.Getenv(packet32kRun) != "1" {
		t.Skipf("%s is not 1: the control needs a throwaway destination whose max_allowed_packet is 32768", packet32kRun)
	}
	t.Cleanup(func() {
		if t.Skipped() {
			t.Errorf("skipped in its named run %s=1, where it must run", packet32kRun)
		}
	})
	if got := scalar(t, serverFor(t, "TEST_DEST").open(t, ""), "SELECT @@GLOBAL.max_allowed_packet"); got != 32768 {
		t.Fatalf("%s=1, but TEST_DEST's max_allowed_packet is %d, want 32768: the run's server is not set up", packet32kRun, got)
	}
	cols, lengths := []string{"id INT NOT NULL PRIMARY KEY"}, []string{}
	for k := 1; k <= 124; k++ {
		cols = append(cols, fmt.Sprintf("b%d BLOB", k))
		lengths = append(lengths, fmt.Sprintf("LENGTH(b%d)", k))
	}
	ddl := "CREATE TABLE blobs (" + strings.Join(cols, ", ") + ") ENGINE=InnoDB"
	seed := func(t *testing.T, f fixture, fill byte) {
		t.Helper()
		for id := 1; id <= 2; id++ {
			values := []string{fmt.Sprint(id)}
			for k := 1; k <= 124; k++ {
				values = append(values, fmt.Sprintf("REPEAT('%c', 259)", fill+byte((id+k)%20)))
			}
			mustExec(t, f.src, "INSERT INTO blobs VALUES ("+strings.Join(values, ", ")+")")
		}
	}
	logRows := func(t *testing.T, f fixture) int64 {
		t.Helper()
		id := scalar(t, f.dst, "SELECT id FROM archiver_job WHERE job_name = 'archive_blobs'")
		return scalar(t, f.dst, fmt.Sprintf("SELECT COUNT(*) FROM archiver_job_log_%d", id))
	}

	t.Run("two rows in one INSERT", func(t *testing.T) {
		f := newFixtureOn(t, "TEST_DEST", "pk32two", blobJobs)
		mustExec(t, f.src, ddl)
		mustExec(t, f.dst, ddl)
		seed(t, f, 'a')
		if out, err := execute(t, "archive", "-c", f.config, "--job", "archive_blobs"); err != nil {
			t.Fatalf("archive of two rows at batch_size 2: %v\n%s", err, out)
		}
		if src, dst := scalar(t, f.src, "SELECT COUNT(*) FROM blobs"), scalar(t, f.dst, "SELECT COUNT(*) FROM blobs"); src != 0 || dst != 2 {
			t.Errorf("source/destination blobs = %d/%d, want 0/2", src, dst)
		}
		if got := scalar(t, f.dst, "SELECT SUM("+strings.Join(lengths, " + ")+") FROM blobs"); got != 2*124*259 {
			t.Errorf("destination BLOB bytes = %d, want %d", got, 2*124*259)
		}
		if got := logRows(t, f); got != 2 {
			t.Errorf("log rows = %d, want the 2 roots", got)
		}
	})

	t.Run("one row alone", func(t *testing.T) {
		f := newFixtureOn(t, "TEST_DEST", "pk32one", blobJobs)
		setConfig(t, f, "processing:\n  batch_size: 2\n  batch_delete_size: 2\n", "processing:\n  batch_size: 1\n  batch_delete_size: 1\n")
		mustExec(t, f.src, ddl)
		mustExec(t, f.dst, ddl)
		seed(t, f, 'k')
		out, err := execute(t, "archive", "-c", f.config, "--job", "archive_blobs")
		var pe *engine.PacketError
		if !errors.As(err, &pe) {
			t.Fatalf("archive of one row at batch_size 1: err = %v, want a PacketError\n%s", err, out)
		}
		if pe.Table != "blobs" || pe.Column != "" {
			t.Errorf("PacketError = %+v, want the table blobs, no column", *pe)
		}
		msg := err.Error()
		if !strings.Contains(msg, "then reconnect and rerun") || strings.Contains(msg, "batch_size") {
			t.Errorf("error %q: want the packet remedy, reconnect and rerun, and no batch_size", msg)
		}
		if !strings.HasPrefix(msg, "engine: batch 1: ") || strings.Count(msg, "engine: ") != 1 {
			t.Errorf("error %q: want one engine prefix, the batch's", msg)
		}
		if src, dst := scalar(t, f.src, "SELECT COUNT(*) FROM blobs"), scalar(t, f.dst, "SELECT COUNT(*) FROM blobs"); src != 2 || dst != 0 {
			t.Errorf("source/destination blobs = %d/%d, want 2/0", src, dst)
		}
		if got := logRows(t, f); got != 0 {
			t.Errorf("log rows = %d, want none", got)
		}
	})
}
