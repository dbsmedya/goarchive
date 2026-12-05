//go:build integration

package cmd

import (
	"strings"
	"testing"
)

// The sweep's F1 fixture (CVR-1): a CHAR(8) parent key and a VARCHAR(8) child foreign_key under a NO PAD collation,
// with a real cascade. InnoDB holds each child to the padded parent ('o1      '), and discovery binds the unpadded
// value the server returns ('o1'), so a stock archive copied only the full-width parent's child and the cascade
// deleted the other two uncopied, at exit 0.
var charVarcharDDL = []string{
	"CREATE TABLE parentrows (id CHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci NOT NULL PRIMARY KEY) ENGINE=InnoDB",
	"CREATE TABLE children (cid INT NOT NULL PRIMARY KEY, parent_id VARCHAR(8) CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci, " +
		"KEY ix_pid (parent_id), CONSTRAINT fk_c_p FOREIGN KEY (parent_id) REFERENCES parentrows (id) ON DELETE CASCADE) ENGINE=InnoDB",
}

const charVarcharJobs = `
  archive_cv:
    job_type: archive
    root_table: parentrows
    primary_key: id
    where: "1=1"
    relations:
      - table: children
        primary_key: cid
        foreign_key: parent_id
`

// charVarcharRefusal is what RELATION_KEY_CHECK names for the fixture's relation.
const charVarcharRefusal = "children.parent_id (varchar(8)) -> parentrows.id (char(8)): CHAR and VARCHAR do not pair"

// charVarcharFixture creates the tables on both servers and seeds the source.
func charVarcharFixture(t *testing.T, name string) fixture {
	t.Helper()
	f := newFixture(t, name, charVarcharJobs)
	mustExec(t, f.src, charVarcharDDL...)
	mustExec(t, f.dst, charVarcharDDL...)
	mustExec(t, f.src, "INSERT INTO parentrows VALUES ('o1'), ('o1x'), ('12345678')",
		"INSERT INTO children VALUES (1, 'o1      '), (2, 'o1x     '), (3, '12345678')")
	return f
}

// TestMySQLCharVarcharRelationValidate (CVR-1 E1): validate refuses the relation with RELATION_KEY_CHECK, naming the
// pair with both types and the reason, on the job's FAILED line. A failure prints what the command wrote, so on a
// matrix row where an earlier check refuses first the row's own code is in this test's output.
func TestMySQLCharVarcharRelationValidate(t *testing.T) {
	f := charVarcharFixture(t, "cvrvalidate")
	stdout, stderr, code := mainStreams(t, "validate", "-c", f.config, "--job", "archive_cv")
	failed := ""
	for _, line := range strings.Split(stdout, "\n") {
		if strings.Contains(line, "FAILED: ") {
			failed = line
		}
	}
	if code != 1 || !strings.Contains(failed, "FAILED: RELATION_KEY_CHECK: ") || !strings.Contains(failed, charVarcharRefusal) {
		t.Errorf("validate: exit %d and its FAILED line is not the relation's refusal; stdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
}

// TestMySQLCharVarcharRelationUnderTheBypass (CVR-1 E2): an archive with
// --skip-dangerously-validate-preflight-allow-experimental is refused too, before any row moves: the reported failure
// names the pair and the reason (the bare code proves nothing, as the bypass's banner prints it) and says that the flag,
// named through skipPolicyFlag so a renamed flag fails here, does not skip the check; the source keeps its three
// parents and three children as seeded, and the destination stays empty.
func TestMySQLCharVarcharRelationUnderTheBypass(t *testing.T) {
	f := charVarcharFixture(t, "cvrbypass")
	stdout, stderr, code := mainStreams(t, "archive", "-c", f.config, "--job", "archive_cv", "--"+skipPolicyFlag)
	if code != 1 || !strings.Contains(stdout+stderr, "RELATION_KEY_CHECK: ") || !strings.Contains(stdout+stderr, charVarcharRefusal) {
		t.Errorf("archive under the bypass: exit %d and no refusal of the relation; stdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	if notSkipped := "--" + skipPolicyFlag + " does not skip this check"; !strings.Contains(stdout+stderr, notSkipped) {
		t.Errorf("archive under the bypass: the refusal does not say %q; stdout:\n%s\nstderr:\n%s", notSkipped, stdout, stderr)
	}
	if got := scalar(t, f.src, "SELECT COUNT(*) FROM parentrows"); got != 3 {
		t.Errorf("source parentrows = %d, want 3", got)
	}
	var hexes []string
	rows, err := f.src.Query("SELECT HEX(parent_id) FROM children ORDER BY cid")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var h string
		if err := rows.Scan(&h); err != nil {
			t.Fatal(err)
		}
		hexes = append(hexes, h)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := "6F31202020202020 6F31782020202020 3132333435363738"; strings.Join(hexes, " ") != want {
		t.Errorf("source children's parent_id = %v, want %s", hexes, want)
	}
	for _, tbl := range []string{"parentrows", "children"} {
		if got := scalar(t, f.dst, "SELECT COUNT(*) FROM "+tbl); got != 0 {
			t.Errorf("destination %s = %d rows, want 0", tbl, got)
		}
	}
}
