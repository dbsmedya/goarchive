package engine

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/go-sql-driver/mysql"

	"github.com/dbsmedya/goarchive/v3/internal/database"
	"github.com/dbsmedya/goarchive/v3/internal/key"
)

// err3024 is the error MySQL ends a SELECT with when it runs past its session's max_execution_time.
func err3024() *mysql.MySQLError {
	return &mysql.MySQLError{Number: 3024, SQLState: [5]byte{'H', 'Y', '0', '0', '0'},
		Message: "Query execution was interrupted, maximum statement execution time exceeded"}
}

// TestSourceReadsRecordTheirServer (AR2-1): a read of the source that MySQL ends with error 3024
// records the source as its endpoint, so the command's diagnostic names source.max_execution_time
// alone: EXPLAIN (dry-run's fetch and discovery plans, --progress's estimate), whether the error
// ends the query or arrives with its first row, and recovery's membership read. The error still
// unwraps to MySQL's own.
func TestSourceReadsRecordTheirServer(t *testing.T) {
	ctx := context.Background()
	check := func(t *testing.T, err error, cause *mysql.MySQLError) {
		t.Helper()
		ete, ok := errors.AsType[*database.ExecutionTimeError](err)
		if !ok {
			t.Fatalf("error %v holds no *database.ExecutionTimeError", err)
		}
		if ete.Endpoint != database.EndpointSource {
			t.Errorf("endpoint %v, want the source", ete.Endpoint)
		}
		if !errors.Is(err, cause) {
			t.Errorf("error %v does not unwrap to MySQL's 3024", err)
		}
	}
	mock := func(t *testing.T) (*sql.DB, sqlmock.Sqlmock) {
		t.Helper()
		db, m, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = db.Close() })
		return db, m
	}

	t.Run("EXPLAIN ended by its query", func(t *testing.T) {
		db, m := mock(t)
		cause := err3024()
		m.ExpectQuery(explainFormat + "SELECT 1").WillReturnError(cause)
		_, err := explainOne(ctx, db, "t", "SELECT 1")
		check(t, err, cause)
	})

	t.Run("EXPLAIN ended with its first row", func(t *testing.T) {
		db, m := mock(t)
		cause := err3024()
		m.ExpectQuery(explainFormat + "SELECT 1").WillReturnRows(
			sqlmock.NewRows([]string{"id", "table"}).AddRow("1", "t").RowError(0, cause))
		_, err := explainOne(ctx, db, "t", "SELECT 1")
		check(t, err, cause)
	})

	t.Run("recovery's membership read", func(t *testing.T) {
		db, m := mock(t)
		cause := err3024()
		r := &run{root: key.Def{Table: "r", Columns: []key.Column{intCol("id")}}}
		m.ExpectQuery(byKeySQL(r.root, 1)).WithArgs(int64(1)).WillReturnError(cause)
		conn, err := db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		_, err = r.present(ctx, conn, []key.Key{{int64(1)}})
		check(t, err, cause)
	})
}
