package database

import (
	"context"
	"database/sql/driver"
	"errors"

	mysql "github.com/go-sql-driver/mysql"
)

// Endpoint names the server whose pool ran a statement, for the diagnostic of MySQL error 3024
// (MXE-1): the command prints the max_execution_time configured for that endpoint.
type Endpoint int

const (
	// EndpointUnknown is a statement whose pool the error did not record; the diagnostic names
	// both configured values.
	EndpointUnknown Endpoint = iota
	EndpointSource
	EndpointDestination
	// EndpointReplica is a replication gate monitor, whose sessions are pinned at 0.
	EndpointReplica
)

// mysqlQueryTimeout is ER_QUERY_TIMEOUT: a SELECT ran longer than its session's
// max_execution_time and MySQL ended it.
const mysqlQueryTimeout = 3024

// ExecutionTimeError marks MySQL error 3024 with the endpoint whose pool ran the statement, and
// with Open when it ended a connection while the connection opened: the driver reads
// @@max_allowed_packet before it sets the DSN's max_execution_time, so that read has the server's
// own budget whatever the file configures. Its text is the cause's, unchanged; only the command's
// failure output adds to it.
type ExecutionTimeError struct {
	Endpoint Endpoint
	Open     bool
	Cause    error
}

func (e *ExecutionTimeError) Error() string { return e.Cause.Error() }
func (e *ExecutionTimeError) Unwrap() error { return e.Cause }

// IsExecutionTimeout reports whether err's chain holds MySQL error 3024, by its number alone.
func IsExecutionTimeout(err error) bool {
	me, ok := errors.AsType[*mysql.MySQLError](err)
	return ok && me.Number == mysqlQueryTimeout
}

// OnEndpoint returns err marked with the endpoint whose pool ran the failed read, when err is
// MySQL error 3024 that no deeper call has marked; any other error, and nil, it returns as it is.
// A caller applies it where it reads, so an operation around the read cannot mark it for another
// endpoint.
func OnEndpoint(endpoint Endpoint, err error) error {
	if err == nil || !IsExecutionTimeout(err) {
		return err
	}
	if _, ok := errors.AsType[*ExecutionTimeError](err); ok {
		return err
	}
	return &ExecutionTimeError{Endpoint: endpoint, Cause: err}
}

// openingConnector marks MySQL error 3024 that ends the driver's connection attempt as an open
// failure of its pool's endpoint, on every physical connection the pool opens, its replacements
// included.
type openingConnector struct {
	driver.Connector
	endpoint Endpoint
}

func (c openingConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil && IsExecutionTimeout(err) {
		return nil, &ExecutionTimeError{Endpoint: c.endpoint, Open: true, Cause: err}
	}
	return conn, err
}
