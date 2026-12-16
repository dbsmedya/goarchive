package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

// TestStageErrorPrintsOneEnginePrefix (GR-C3-1, spec §10): a batch's and recovery's error is "engine: <stage>: "
// before its cause's text with the cause's one leading "engine: " left out. A bare cause, another package's prefix
// and a later "engine: " read as they are.
func TestStageErrorPrintsOneEnginePrefix(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stage string
		cause error
		want  string
	}{
		{"a prefixed cause, batch", "batch 7", errors.New("engine: delete from children: boom"), "engine: batch 7: delete from children: boom"},
		{"a prefixed cause, recovery", "recovery", errors.New("engine: delete from children: boom"), "engine: recovery: delete from children: boom"},
		{"a bare cause", "batch 1", context.Canceled, "engine: batch 1: context canceled"},
		{"a tracking cause", "recovery", errors.New("tracking: read the log of job \"j\": boom"),
			"engine: recovery: tracking: read the log of job \"j\": boom"},
		{"a later engine prefix stays", "batch 2", errors.New("begin the copy: engine: insert into r: boom"),
			"engine: batch 2: begin the copy: engine: insert into r: boom"},
		{"only one leading prefix is left out", "batch 3", errors.New("engine: engine: x"), "engine: batch 3: engine: x"},
	} {
		if got := (&stageError{stage: tc.stage, err: tc.cause}).Error(); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestStageErrorUnwrapsToItsCause (spec §10): errors.Is and errors.As see the cause, as with %w: a cancelled context,
// an engine type and the MySQL error under it.
func TestStageErrorUnwrapsToItsCause(t *testing.T) {
	if err := (&stageError{stage: "batch 1", err: fmt.Errorf("engine: root fetch: %w", context.Canceled)}); !errors.Is(err, context.Canceled) {
		t.Errorf("errors.Is(%v, context.Canceled) = false", err)
	}
	me := &mysql.MySQLError{Number: 3781, Message: "held"}
	ks := &KeySetError{Table: "orders", Statement: "delete", Requested: 2, Matched: 1}
	for _, cause := range []error{
		fmt.Errorf("engine: delete from orders: %w", me),
		fmt.Errorf("engine: delete from orders: %w", ks),
	} {
		err := error(&stageError{stage: "recovery", err: cause})
		if errors.Unwrap(err) != cause {
			t.Errorf("Unwrap(%v) is not the cause itself", err)
		}
		if _, ok := errors.AsType[*KeySetError](cause); ok {
			if got, ok := errors.AsType[*KeySetError](err); !ok || got != ks {
				t.Errorf("errors.As(%v, *KeySetError) = %v, %v", err, got, ok)
			}
			continue
		}
		if got, ok := errors.AsType[*mysql.MySQLError](err); !ok || got.Number != 3781 {
			t.Errorf("errors.As(%v, *mysql.MySQLError) = %v, %v", err, got, ok)
		}
	}
}
