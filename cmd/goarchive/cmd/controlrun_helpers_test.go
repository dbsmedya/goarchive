package cmd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/dbsmedya/goarchive/v3/internal/database"
)

// newTestShutdown is a shutdown handler whose log lines go nowhere.
func newTestShutdown(t *testing.T) *database.Shutdown {
	t.Helper()
	return database.SetupGracefulShutdown(func(os.Signal) {}, func(os.Signal) {})
}

// askSocket sends one request line to the socket at path and returns everything it answers.
func askSocket(t *testing.T, path, request string) string {
	t.Helper()
	c, err := net.DialTimeout("unix", path, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", path, err)
	}
	defer c.Close()
	return socketReply(t, c, request)
}

// A peer can answer and close before a write or half-close finishes. Judge the bytes
// it sent, but never let a deadline stand in for the end of the reply (CTL-W2).
func checkSocketDeadline(t *testing.T, err error) {
	t.Helper()
	if errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("control socket deadline passed: %v", err)
	}
}

func socketReply(t *testing.T, c net.Conn, request string) string {
	t.Helper()
	if err := c.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatalf("set socket deadline: %v", err)
	}
	_, err := c.Write([]byte(request + "\n"))
	checkSocketDeadline(t, err)
	if unix, ok := c.(*net.UnixConn); ok {
		checkSocketDeadline(t, unix.CloseWrite())
	}
	b, err := io.ReadAll(c)
	checkSocketDeadline(t, err)
	return string(b)
}

// safeBuffer is a bytes.Buffer safe to read while a run writes to it.
type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}
