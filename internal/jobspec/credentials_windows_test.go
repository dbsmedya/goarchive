//go:build windows

package jobspec

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/dbsmedya/goarchive/v3/internal/testestate"
)

// LGP-1's Windows cases (spec §2.1, §2.2, §3.2): the login file's fallback location, and a directory refused as a
// file. Windows checks no mode; credentials_unix_test.go holds the mode, link and named-pipe cases.

// TestCredentialsAppDataFallback: without MYSQL_TEST_LOGIN_FILE, the login file is %APPDATA%\MySQL\.mylogin.cnf,
// MySQL's rule on Windows.
func TestCredentialsAppDataFallback(t *testing.T) {
	appData := t.TempDir()
	t.Setenv("APPDATA", appData)
	// Unset, not empty, which is refused; t.Setenv first, so the variable is restored after the test.
	t.Setenv("MYSQL_TEST_LOGIN_FILE", "")
	if err := os.Unsetenv("MYSQL_TEST_LOGIN_FILE"); err != nil {
		t.Fatal(err)
	}
	yaml := credFile("  login_path: p\n", plainUser)
	path := appData + `\MySQL\.mylogin.cnf`
	errs := credRefuse(t, yaml, "source.login_path", "no login file at "+path)
	if !hasError(errs, "source.login_path", "MYSQL_TEST_LOGIN_FILE") {
		t.Errorf("the refusal does not name MYSQL_TEST_LOGIN_FILE:\n%v", errs)
	}
	if err := os.Mkdir(filepath.Join(appData, "MySQL"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := testestate.WriteLoginFile(path, "[p]\nuser = u\npassword = pw\n"); err != nil {
		t.Fatal(err)
	}
	wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", "pw")
}

// TestCredentialsDirectoriesOnWindows: a directory is refused as the login file and as a password file, as
// elsewhere.
func TestCredentialsDirectoriesOnWindows(t *testing.T) {
	t.Setenv("MYSQL_TEST_LOGIN_FILE", t.TempDir())
	credRefuse(t, credFile("  login_path: p\n", plainUser), "source.login_path", "is not a regular file")
	credRefuse(t, credFile(plainUser+"  password_file: "+yamlString(t.TempDir())+"\n", plainUser),
		"source.password_file", "is not a regular file")
}

// TestCredentialsNoAppData: with neither MYSQL_TEST_LOGIN_FILE nor APPDATA set, MySQL's clients have no login file
// to read, and a login path is refused, naming the variable that would give one.
func TestCredentialsNoAppData(t *testing.T) {
	// Unset, not empty; t.Setenv first, so both variables are restored after the test.
	for _, name := range []string{"MYSQL_TEST_LOGIN_FILE", "APPDATA"} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	credRefuse(t, credFile("  login_path: p\n", plainUser), "source.login_path",
		"neither MYSQL_TEST_LOGIN_FILE nor APPDATA is set")
}
