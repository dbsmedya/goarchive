package cmd

import (
	"errors"
	"fmt"

	"github.com/dbsmedya/goarchive/v3/internal/database"
	"github.com/dbsmedya/goarchive/v3/internal/jobspec"
)

// executionTimes are the file's source.max_execution_time and destination.max_execution_time, in
// milliseconds: what the diagnostic of MySQL error 3024 names (MXE-1). A command reads them from
// the parsed document before it connects, so they describe the configuration, not a session.
type executionTimes struct{ source, destination int64 }

func executionTimesOf(doc *jobspec.Document) executionTimes {
	return executionTimes{source: doc.Shared.Source.MaxExecutionTime, destination: doc.Shared.Destination.MaxExecutionTime}
}

// timedError carries the file's executionTimes on a command's error to the places that print it
// (failureText). Its text is the error's own.
type timedError struct {
	err   error
	times executionTimes
}

func (e *timedError) Error() string { return e.err.Error() }
func (e *timedError) Unwrap() error { return e.err }

// withExecutionTimes returns err carrying times; nil stays nil.
func withExecutionTimes(err error, times executionTimes) error {
	if err == nil {
		return nil
	}
	return &timedError{err: err, times: times}
}

// bootstrapText explains a connection that MySQL's error 3024 ended while it opened.
const bootstrapText = "the connection failed while it opened: the MySQL driver reads @@max_allowed_packet " +
	"before it sets the session's max_execution_time, so that read runs under the server's own global max_execution_time"

// executionTimeout is what failureText appends to the text of an error that holds MySQL error
// 3024, found by its number alone: the max_execution_time configured for the endpoint whose read
// MySQL ended, both values when the error did not record the endpoint, a replication gate
// monitor's fixed 0, and why a connection that failed while it opened could fail at any setting.
// It is "" for any other error, and for an error that carries no file's values.
func executionTimeout(err error) string {
	if !database.IsExecutionTimeout(err) {
		return ""
	}
	te, ok := errors.AsType[*timedError](err)
	if !ok {
		return ""
	}
	var endpoint database.Endpoint
	var open bool
	if et, ok := errors.AsType[*database.ExecutionTimeError](err); ok {
		endpoint, open = et.Endpoint, et.Open
	}
	var text string
	switch endpoint {
	case database.EndpointSource:
		text = fmt.Sprintf("configured source.max_execution_time=%d ms", te.times.source)
	case database.EndpointDestination:
		text = fmt.Sprintf("configured destination.max_execution_time=%d ms", te.times.destination)
	case database.EndpointReplica:
		text = "a replication gate monitor's sessions have max_execution_time=0 ms, which is not configurable"
	default:
		text = fmt.Sprintf("configured source.max_execution_time=%d ms, destination.max_execution_time=%d ms",
			te.times.source, te.times.destination)
	}
	if open {
		text += "; " + bootstrapText
	}
	return " (" + text + ")"
}
