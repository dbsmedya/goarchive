//go:build unix

package jobspec

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/dbsmedya/goarchive/v3/internal/testestate"
)

// LGP-1's file checks that need Unix modes, links and named pipes (spec §2.1, §2.2, §3.2). Windows checks no mode,
// and a link there needs a privilege; credentials_windows_test.go holds its own cases.

// parseWithin is credRefuse, failing the test if Parse does not return within a few seconds: opening a named pipe
// with no writer must not wait. Only Parse runs on the second goroutine; the checks, which may stop the test, run on
// the test's own.
func parseWithin(t *testing.T, yaml, field, cause string) {
	t.Helper()
	type result struct {
		d   *Document
		err error
	}
	done := make(chan result, 1) // buffered, so a Parse that returns after the timeout does not block forever
	go func() {
		d, err := Parse([]byte(yaml))
		done <- result{d, err}
	}()
	select {
	case r := <-done:
		credRefused(t, r.d, r.err, field, cause)
	case <-time.After(10 * time.Second):
		t.Fatal("Parse is still waiting on a named pipe after 10 s")
	}
}

// TestCredentialsLoginFileModes: a login file that its group or others can access, or that its owner can execute, is
// refused, naming the path and the mode, as MySQL ignores it; a directory and a named pipe are refused, the pipe
// without waiting for a writer; a link to a regular 0600 file is followed.
func TestCredentialsLoginFileModes(t *testing.T) {
	const plaintext = "[p]\nuser = u\npassword = " + credSecret + "\n"
	yaml := credFile("  login_path: p\n", plainUser)
	for _, mode := range []os.FileMode{0o400, 0o600} {
		t.Run(fmt.Sprintf("%04o accepted", mode), func(t *testing.T) {
			path := useLoginFile(t, plaintext)
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", credSecret)
		})
	}
	for _, mode := range []os.FileMode{0o640, 0o644, 0o700} {
		t.Run(fmt.Sprintf("%04o refused", mode), func(t *testing.T) {
			path := useLoginFile(t, plaintext)
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			errs := credRefuse(t, yaml, "source.login_path", fmt.Sprintf("has mode %04o", mode))
			if !hasError(errs, "source.login_path", path) || !hasError(errs, "source.login_path", "chmod 600") {
				t.Errorf("want the path and the remedy chmod 600, got:\n%v", errs)
			}
		})
	}
	t.Run("a directory", func(t *testing.T) {
		t.Setenv("MYSQL_TEST_LOGIN_FILE", t.TempDir())
		credRefuse(t, yaml, "source.login_path", "is not a regular file")
	})
	t.Run("a named pipe", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "fifo")
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		t.Setenv("MYSQL_TEST_LOGIN_FILE", path)
		parseWithin(t, yaml, "source.login_path", "is not a regular file")
	})
	t.Run("a link to a regular 0600 file", func(t *testing.T) {
		target := useLoginFile(t, plaintext)
		link := filepath.Join(t.TempDir(), "mylogin.cnf")
		if err := os.Symlink(target, link); err != nil {
			t.Fatal(err)
		}
		t.Setenv("MYSQL_TEST_LOGIN_FILE", link)
		wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", credSecret)
	})
}

// TestCredentialsPasswordFileModes: the owner may read and write a password file, its group may only read it, and
// others nothing; the refusal names the path, the mode and the remedy. A link to a regular file is followed; a
// directory and a named pipe are refused, the pipe without waiting.
func TestCredentialsPasswordFileModes(t *testing.T) {
	yamlFor := func(path string) string {
		return credFile(plainUser+"  password_file: "+yamlString(path)+"\n", plainUser)
	}
	for _, mode := range []os.FileMode{0o400, 0o440, 0o600, 0o640} {
		t.Run(fmt.Sprintf("%04o accepted", mode), func(t *testing.T) {
			path := passwordFile(t, credSecret+"\n")
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			wantCredentials(t, "source", credLoad(t, yamlFor(path)).Shared.Source, "u", credSecret)
		})
	}
	for _, mode := range []os.FileMode{0o660, 0o644, 0o604, 0o444, 0o700} {
		t.Run(fmt.Sprintf("%04o refused", mode), func(t *testing.T) {
			path := passwordFile(t, credSecret+"\n")
			if err := os.Chmod(path, mode); err != nil {
				t.Fatal(err)
			}
			errs := credRefuse(t, yamlFor(path), "source.password_file", fmt.Sprintf("has mode %04o", mode))
			if !hasError(errs, "source.password_file", path) || !hasError(errs, "source.password_file", "chmod 600") {
				t.Errorf("want the path and the remedy, got:\n%v", errs)
			}
		})
	}
	t.Run("a link to a regular file", func(t *testing.T) {
		link := filepath.Join(t.TempDir(), "password")
		if err := os.Symlink(passwordFile(t, credSecret+"\n"), link); err != nil {
			t.Fatal(err)
		}
		wantCredentials(t, "source", credLoad(t, yamlFor(link)).Shared.Source, "u", credSecret)
	})
	t.Run("a directory", func(t *testing.T) {
		credRefuse(t, yamlFor(t.TempDir()), "source.password_file", "is not a regular file")
	})
	t.Run("a named pipe", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "fifo")
		if err := syscall.Mkfifo(path, 0o600); err != nil {
			t.Fatal(err)
		}
		parseWithin(t, yamlFor(path), "source.password_file", "is not a regular file")
	})
}

// Only a permission denial while opening a password file names the path.
func TestCredentialsPasswordFileOpenFailures(t *testing.T) {
	link := filepath.Join(t.TempDir(), "loop")
	if err := os.Symlink(link, link); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, path string }{
		{"a file where a directory is expected", filepath.Join(passwordFile(t, "pw"), credSecret)},
		{"a link that loops", filepath.Join(link, credSecret)},
		{"a name too long", filepath.Join(t.TempDir(), strings.Repeat(credSecret, 13))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yaml := credFile(plainUser+"  password_file: "+yamlString(tc.path)+"\n", plainUser)
			credRefuse(t, yaml, "source.password_file", "cannot open password_file: ")
		})
	}
	t.Run("a file its owner may not read", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("uid 0 can read a file of mode 0000")
		}
		path := filepath.Join(t.TempDir(), "password")
		writeMode(t, path, []byte(credSecret), 0o000)
		yaml := credFile(plainUser+"  password_file: "+yamlString(path)+"\n", plainUser)
		credRefuse(t, yaml, "source.password_file", "cannot open password_file "+path+": permission denied")
	})
}

func TestCredentialsLeadingDoubleSlash(t *testing.T) {
	path := "/" + passwordFile(t, credSecret+"\n")
	yaml := credFile(plainUser+"  password_file: "+yamlString(path)+"\n", plainUser)
	wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", credSecret)
}

// TestCredentialsHomeFallback: without MYSQL_TEST_LOGIN_FILE, the login file is $HOME/.mylogin.cnf, MySQL's rule, so
// it is the file mysql_config_editor wrote for the same user.
func TestCredentialsHomeFallback(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	// Unset, not empty, which is refused; t.Setenv first, so the variable is restored after the test.
	t.Setenv("MYSQL_TEST_LOGIN_FILE", "")
	if err := os.Unsetenv("MYSQL_TEST_LOGIN_FILE"); err != nil {
		t.Fatal(err)
	}
	yaml := credFile("  login_path: p\n", plainUser)
	path := filepath.Join(home, ".mylogin.cnf")
	errs := credRefuse(t, yaml, "source.login_path", "no login file at "+path)
	if !hasError(errs, "source.login_path", "MYSQL_TEST_LOGIN_FILE") {
		t.Errorf("the refusal does not name MYSQL_TEST_LOGIN_FILE:\n%v", errs)
	}
	if err := testestate.WriteLoginFile(path, "[p]\nuser = u\npassword = pw\n"); err != nil {
		t.Fatal(err)
	}
	wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", "pw")
}

// TestCredentialsNoHome: with neither MYSQL_TEST_LOGIN_FILE nor HOME set, MySQL's clients have no login file to read,
// and a login path is refused, naming the variable that would give one.
func TestCredentialsNoHome(t *testing.T) {
	// Unset, not empty; t.Setenv first, so both variables are restored after the test.
	for _, name := range []string{"MYSQL_TEST_LOGIN_FILE", "HOME"} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	credRefuse(t, credFile("  login_path: p\n", plainUser), "source.login_path",
		"neither MYSQL_TEST_LOGIN_FILE nor HOME is set")
}
