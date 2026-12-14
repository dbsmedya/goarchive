package jobspec

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/dbsmedya/goarchive/v3/internal/config"
	"github.com/dbsmedya/goarchive/v3/internal/testestate"
)

// LGP-1 (spec §2, §3): login_path and password_file give a block's user and password from files outside the job
// file. Every case goes through Parse, the load every command runs. A refusal is checked for its rule's cause and
// its field, and no refusal may print credSecret, which the files and the YAML hold wherever a mistake could leak it.

// credSecret is a distinctive synthetic password.
const credSecret = "Syn7hetic-Secr3t-LGP1"

const credJobs = `jobs:
  j:
    job_type: purge
    root_table: t
    primary_key: id
    where: "1=1"
`

// credFile is a file whose source block holds the key lines source (each indented two spaces) besides its host and
// database, and whose destination holds dest's.
func credFile(source, dest string) string {
	return "source:\n  host: src\n  database: s\n" + source + "destination:\n  host: dst\n  database: d\n" + dest + credJobs
}

// plainUser is a block's credential lines that read no file.
const plainUser = "  user: u\n"

// credParse parses yaml; on a refusal it returns the errors, after checking that none prints credSecret.
func credParse(t *testing.T, yaml string) (*Document, config.ValidationErrors) {
	t.Helper()
	d, err := Parse([]byte(yaml))
	return credResult(t, d, err)
}

// credResult is credParse's check of Parse's result, for a caller that ran Parse itself.
func credResult(t *testing.T, d *Document, err error) (*Document, config.ValidationErrors) {
	t.Helper()
	if err == nil {
		return d, nil
	}
	var ve config.ValidationErrors
	if !errors.As(err, &ve) {
		t.Fatalf("Parse() = %v (%T), want config.ValidationErrors", err, err)
	}
	if strings.Contains(err.Error(), credSecret) {
		t.Errorf("a refusal prints the secret:\n%v", err)
	}
	return nil, ve
}

// credLoad parses yaml and fails the test on a refusal.
func credLoad(t *testing.T, yaml string) *Document {
	t.Helper()
	d, errs := credParse(t, yaml)
	if errs != nil {
		t.Fatalf("Parse() refused:\n%v", errs)
	}
	return d
}

// credRefuse parses yaml and fails the test unless an error on field holds cause.
func credRefuse(t *testing.T, yaml, field, cause string) []config.ValidationError {
	t.Helper()
	d, err := Parse([]byte(yaml))
	return credRefused(t, d, err, field, cause)
}

// credRefused is credRefuse's check of Parse's result, for a caller that ran Parse itself.
func credRefused(t *testing.T, d *Document, err error, field, cause string) []config.ValidationError {
	t.Helper()
	d, errs := credResult(t, d, err)
	if errs == nil {
		t.Fatalf("Parse() accepted; want %s: …%s…\nsource: %+v", field, cause, d.Shared.Source)
	}
	if !hasError(errs, field, cause) {
		t.Errorf("want %s: …%s…, got:\n%v", field, cause, errs)
	}
	return errs
}

// wantCredentials fails the test unless db holds user and password.
func wantCredentials(t *testing.T, block string, db config.DatabaseConfig, user, password string) {
	t.Helper()
	if db.User != user || db.Password != password {
		t.Errorf("%s: user, password = %q, %q; want %q, %q", block, db.User, db.Password, user, password)
	}
}

// useLoginFile writes plaintext as a login file, points MYSQL_TEST_LOGIN_FILE at it, and returns its path.
func useLoginFile(t *testing.T, plaintext string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mylogin.cnf")
	if err := testestate.WriteLoginFile(path, plaintext); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MYSQL_TEST_LOGIN_FILE", path)
	return path
}

// useLoginBytes writes data as a login file, mode 0600, and points MYSQL_TEST_LOGIN_FILE at it.
func useLoginBytes(t *testing.T, data []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "mylogin.cnf")
	writeMode(t, path, data, 0o600)
	t.Setenv("MYSQL_TEST_LOGIN_FILE", path)
	return path
}

// useFixture copies the tracked fixture testdata/mylogin/name into a new file of mode 0600, which a checkout does not
// keep, and points MYSQL_TEST_LOGIN_FILE at it.
func useFixture(t *testing.T, name string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "mylogin", name))
	if err != nil {
		t.Fatal(err)
	}
	useLoginBytes(t, data)
}

// writeMode writes data to path and sets mode with an explicit chmod, so the umask cannot change it.
func writeMode(t *testing.T, path string, data []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// passwordFile writes content to a new file of mode 0600 and returns its absolute path.
func passwordFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "password")
	writeMode(t, path, []byte(content), 0o600)
	return path
}

// yamlString is s as a YAML single-quoted scalar, which keeps a Windows path's backslashes.
func yamlString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// TestCredentialsEditorFiles (spec §3.1): login files that mysql_config_editor wrote on 8.0, 8.4 and 9.7 are read
// as my_print_defaults --show read them on the same image (testdata/mylogin/README.md).
func TestCredentialsEditorFiles(t *testing.T) {
	for _, file := range []string{"editor-8.0.cnf", "editor-8.4.cnf", "editor-9.7.cnf"} {
		t.Run(file, func(t *testing.T) {
			useFixture(t, file)
			d := credLoad(t, credFile("  login_path: plain\n", "  login_path: quoted\n"))
			wantCredentials(t, "source", d.Shared.Source, "ga_plain", "pw1")
			wantCredentials(t, "destination", d.Shared.Destination, "ga_quoted", `s3cr#t "pw\ x`)
		})
	}
}

// ruleCase is a login file built for MySQL's reading rules (spec §2.1, §3.1): its plaintext, the login path the
// source names, and what my_print_defaults --show read from the same file on percona-server 8.4
// (testdata/mylogin/README.md): every --user and --password value, in order. goarchive takes the last of each. A
// case with refused set is refused with that cause.
type ruleCase struct {
	name      string
	plaintext string
	loginPath string
	users     []string
	passwords []string
	refused   string
}

var ruleCases = []ruleCase{
	{name: "unquoted, spaces trimmed", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword =  plain pw \t \n",
		users:     []string{"ga_rule"}, passwords: []string{"plain pw"}},
	{name: "single quotes", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword = ' quoted pw '\n",
		users:     []string{"ga_rule"}, passwords: []string{" quoted pw "}},
	{name: "double quotes and every escape", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\n" + `password = "a\nb\tc\rd\be\sf\"g\'h\\i"` + "\n",
		users:     []string{"ga_rule"}, passwords: []string{"a\nb\tc\rd\be f\"g'h\\i"}},
	{name: "an unknown escape keeps both characters", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\n" + `password = a\qb` + "\n",
		users:     []string{"ga_rule"}, passwords: []string{`a\qb`}},
	{name: "a final backslash is kept", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\n" + `password = abc\` + "\n",
		users:     []string{"ga_rule"}, passwords: []string{`abc\`}},
	{name: "a final backslash inside quotes is kept", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\n" + `password = "abc\"` + "\n",
		users:     []string{"ga_rule"}, passwords: []string{`abc\`}},
	{name: "an inline # or ; is data", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword = pw#x ;y\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw#x ;y"}},
	{name: "whole-line comments and empty lines", loginPath: "rules",
		plaintext: "# c\n[rules]\n  ; c\nuser = ga_rule\n\n\t# c\npassword = pw\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "a group name matches without regard to case", loginPath: "rules",
		plaintext: "[RuLeS]\nuser = ga_rule\npassword = pw\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "a longer or shorter group name does not match", loginPath: "rules",
		plaintext: "[rules_x]\nuser = no1\npassword = no1\n[rule]\nuser = no2\npassword = no2\n[rules]\nuser = ga_rule\npassword = pw\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "the last value across matching groups wins", loginPath: "rules",
		plaintext: "[rules]\nuser = first\npassword = p1\n[client]\npassword = from_client\n[RULES]\npassword = p2\n[rules]\nuser = second\n",
		users:     []string{"first", "second"}, passwords: []string{"p1", "p2"}},
	{name: "spaces around a name and before ]", loginPath: "rules",
		plaintext: "[rules  ]\n   user   =   ga_rule   \npassword=pw\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "unmatched quotes are kept", loginPath: "rules",
		plaintext: "[rules]\nuser = '\npassword = \"abc'\n",
		users:     []string{"'"}, passwords: []string{`"abc'`}},
	{name: "an empty value is an empty password", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword =\n",
		users:     []string{"ga_rule"}, passwords: []string{""}},
	{name: "empty quotes are an empty password", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword = \"\"\n",
		users:     []string{"ga_rule"}, passwords: []string{""}},
	{name: "Latin-1 spaces", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\r\npassword = \x0b\x0c\xa0pw\xa0\x0c\x0b\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "group names compare as Latin-1 bytes", loginPath: "中",
		plaintext: "[\xc4\xb8\xad]\nuser = ga_rule\npassword = pw\n",
		users:     []string{"ga_rule"}, passwords: []string{"pw"}},
	{name: "UTF-8 letters are not folded", loginPath: "ÉTÉ",
		plaintext: "[été]\nuser = ga_rule\npassword = pw\n",
		refused:   "holds no login path of that name"},
	{name: "a named group without password beside a [client] that has one", loginPath: "rules",
		plaintext: "[client]\npassword = " + credSecret + "\n[rules]\nuser = ga_rule\n",
		users:     []string{"ga_rule"}, refused: "holds no password"},
	{name: "a bare password line is no value", loginPath: "rules",
		plaintext: "[rules]\nuser = ga_rule\npassword\n",
		users:     []string{"ga_rule"}, refused: "holds no password"},
	{name: "no user", loginPath: "rules",
		plaintext: "[rules]\npassword = " + credSecret + "\n",
		passwords: []string{credSecret}, refused: "holds no user"},
	{name: "an empty user", loginPath: "rules",
		plaintext: "[rules]\nuser =\npassword = " + credSecret + "\n",
		users:     []string{""}, passwords: []string{credSecret}, refused: "has an empty user"},
	{name: "an unknown login path", loginPath: "rules",
		plaintext: "[client]\nuser = c\npassword = " + credSecret + "\n",
		refused:   "holds no login path of that name"},
}

// TestCredentialsRuleFiles (spec §3.1, §3.3): each rule case is read as my_print_defaults read it, the last value of
// each option winning, or refused naming source.login_path.
func TestCredentialsRuleFiles(t *testing.T) {
	for _, tc := range ruleCases {
		t.Run(tc.name, func(t *testing.T) {
			useLoginFile(t, tc.plaintext)
			yaml := credFile("  login_path: "+yamlString(tc.loginPath)+"\n", plainUser)
			if tc.refused != "" {
				credRefuse(t, yaml, "source.login_path", tc.refused)
				return
			}
			d := credLoad(t, yaml)
			wantCredentials(t, "source", d.Shared.Source, tc.users[len(tc.users)-1], tc.passwords[len(tc.passwords)-1])
		})
	}
}

// loginHeader is a login file's first 24 bytes as WriteLoginFile writes them: 4 unused bytes, then the key.
func loginHeader() []byte {
	return append(make([]byte, 4), testestate.LoginFileKey[:]...)
}

// record is plaintext as one well-formed record.
func record(plaintext string) []byte {
	return testestate.AppendLoginRecord(nil, testestate.LoginFileBlock(testestate.Pad([]byte(plaintext))))
}

// lengthOnly is a record's length field holding n, with no ciphertext after it.
func lengthOnly(n int32) []byte {
	return []byte{byte(n), byte(n >> 8), byte(n >> 16), byte(n >> 24)}
}

// TestCredentialsDamagedLoginFiles (spec §2.1, §3.1): a file that is not what mysql_config_editor writes is refused
// as not a MySQL login file, without a panic, even after the wanted login path was read; and the refusal prints no
// line of it.
func TestCredentialsDamagedLoginFiles(t *testing.T) {
	valid := slices.Concat(loginHeader(), record("[p]\n"), record("user = u\n"), record("password = "+credSecret+"\n"))
	badPadding := make([]byte, 16) // a final byte of 0 is no PKCS#7 padding
	for _, tc := range []struct {
		name  string
		data  []byte
		cause string
	}{
		{"a short header", loginHeader()[:10], "shorter than its 24-byte header"},
		{"a negative record length", slices.Concat(loginHeader(), lengthOnly(-16)), "has length -16"},
		{"a zero record length", slices.Concat(loginHeader(), lengthOnly(0)), "has length 0"},
		{"a record length not a multiple of 16", slices.Concat(loginHeader(), lengthOnly(20), make([]byte, 20)), "has length 20"},
		{"a record cut short", slices.Concat(loginHeader(), lengthOnly(32), make([]byte, 16)), "is cut short"},
		{"a record with bad padding", slices.Concat(loginHeader(), testestate.AppendLoginRecord(nil, testestate.LoginFileBlock(badPadding))), "padding"},
		{"a damaged record after a valid group", slices.Concat(valid, testestate.AppendLoginRecord(nil, testestate.LoginFileBlock(badPadding))), "padding"},
		{"a file ending inside a record length", slices.Concat(valid, []byte{16, 0}), "ends inside the length of record 4"},
		{"an include directive", slices.Concat(valid, record("!include /etc/mysql/extra.cnf\n")), "line 4 is a directive"},
		{"an option before any group", slices.Concat(loginHeader(), record("password = "+credSecret+"\n"), record("[p]\n"), record("user = u\n")), "line 1 is an option outside any [group]"},
		{"a group with no closing bracket", slices.Concat(valid, record("[q\n")), "line 4 opens a group with no closing ]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := useLoginBytes(t, tc.data)
			errs := credRefuse(t, credFile("  login_path: p\n", plainUser), "source.login_path", "is not a MySQL login file")
			if !hasError(errs, "source.login_path", tc.cause) || !hasError(errs, "source.login_path", path) {
				t.Errorf("want the file %s and the cause %q, got:\n%v", path, tc.cause, errs)
			}
		})
	}
}

// TestCredentialsSizeBounds (spec §2.1, §2.2): a login-file record is at most 4096 bytes of ciphertext, MySQL's
// reader's limit, and a password file at most 4096 bytes. A 4097-byte record would also fail the 16-byte block size,
// so the record bound is witnessed by a complete 4112-byte record.
func TestCredentialsSizeBounds(t *testing.T) {
	line := func(n int) string { // a password line of n bytes, its line end included
		return "password = " + strings.Repeat("x", n-len("password = ")-1) + "\n"
	}
	t.Run("a 4096-byte record", func(t *testing.T) {
		useLoginFile(t, "[p]\nuser = u\n"+line(4095))
		d := credLoad(t, credFile("  login_path: p\n", plainUser))
		wantCredentials(t, "source", d.Shared.Source, "u", strings.Repeat("x", 4095-len("password = ")-1))
	})
	t.Run("a 4112-byte record", func(t *testing.T) {
		useLoginFile(t, "[p]\nuser = u\n"+line(4096))
		credRefuse(t, credFile("  login_path: p\n", plainUser), "source.login_path", "has length 4112")
	})
	t.Run("a 4096-byte password file", func(t *testing.T) {
		pw := strings.Repeat("y", 4096)
		d := credLoad(t, credFile(plainUser+"  password_file: "+yamlString(passwordFile(t, pw))+"\n", plainUser))
		wantCredentials(t, "source", d.Shared.Source, "u", pw)
	})
	t.Run("a 4097-byte password file", func(t *testing.T) {
		yaml := credFile(plainUser+"  password_file: "+yamlString(passwordFile(t, strings.Repeat("y", 4097)))+"\n", plainUser)
		credRefuse(t, yaml, "source.password_file", "larger than 4096 bytes")
	})
}

// TestCredentialsLoginFileLocation (spec §2.1, §3.2): MYSQL_TEST_LOGIN_FILE names the login file when set, and must
// be an absolute path; a missing file names the path tried and the variable. The file is located only for a block
// that names login_path, so a bad variable stops no other file.
func TestCredentialsLoginFileLocation(t *testing.T) {
	yaml := credFile("  login_path: p\n", plainUser)
	t.Run("absolute", func(t *testing.T) {
		useLoginFile(t, "[p]\nuser = u\npassword = pw\n")
		wantCredentials(t, "source", credLoad(t, yaml).Shared.Source, "u", "pw")
	})
	t.Run("empty", func(t *testing.T) {
		t.Setenv("MYSQL_TEST_LOGIN_FILE", "")
		credRefuse(t, yaml, "source.login_path", "MYSQL_TEST_LOGIN_FILE is set but empty")
	})
	t.Run("relative", func(t *testing.T) {
		t.Setenv("MYSQL_TEST_LOGIN_FILE", "mylogin.cnf")
		credRefuse(t, yaml, "source.login_path", "MYSQL_TEST_LOGIN_FILE is a relative path")
	})
	t.Run("missing", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.cnf")
		t.Setenv("MYSQL_TEST_LOGIN_FILE", path)
		errs := credRefuse(t, yaml, "source.login_path", "no login file at "+path)
		if !hasError(errs, "source.login_path", "MYSQL_TEST_LOGIN_FILE") {
			t.Errorf("the refusal does not name MYSQL_TEST_LOGIN_FILE:\n%v", errs)
		}
	})
	t.Run("not used without login_path", func(t *testing.T) {
		t.Setenv("MYSQL_TEST_LOGIN_FILE", "")
		credLoad(t, credFile(plainUser+"  password: pw\n", plainUser))
	})
}

// TestCredentialsConfigRules (spec §2, §3.3): one source per secret, judged on the keys a block holds once anchors and
// merge keys apply, a key counting when present even empty; an empty or null selector is refused; a password_file
// path is absolute; and the migration mistakes, the old password kept as the value of password_file or pasted into
// login_path, are refused without printing it.
func TestCredentialsConfigRules(t *testing.T) {
	useLoginFile(t, "[p]\nuser = from_login\npassword = login_pw\n[q]\nuser = from_q\npassword = q_pw\n")
	pw := yamlString(passwordFile(t, "file_pw\n"))
	pw2 := yamlString(passwordFile(t, "file_pw2\n"))
	for _, tc := range []struct {
		name, yaml, field, cause string
	}{
		{"login_path and user", credFile("  login_path: p\n  user: u\n", plainUser), "source.login_path", "login_path and user cannot both be set"},
		{"login_path and password", credFile("  login_path: p\n  password: "+credSecret+"\n", plainUser), "source.login_path", "login_path and password cannot both be set"},
		{"login_path and an empty password", credFile("  login_path: p\n  password: \"\"\n", plainUser), "source.login_path", "login_path and password cannot both be set"},
		{"login_path and password_file", credFile("  login_path: p\n  password_file: "+pw+"\n", plainUser), "source.login_path", "login_path and password_file cannot both be set"},
		{"password_file and password", credFile(plainUser+"  password_file: "+pw+"\n  password: "+credSecret+"\n", plainUser), "source.password_file", "password_file and password cannot both be set"},
		{"password_file without user", credFile("  password_file: "+pw+"\n", plainUser), "source.password_file", "password_file needs user in the same block"},
		{"an inherited password beside a local password_file",
			"destination: &dst\n  host: dst\n  database: d\n  user: u\n  password: " + credSecret + "\nsource:\n  <<: *dst\n  host: src\n  password_file: " + pw + "\n" + credJobs,
			"source.password_file", "password_file and password cannot both be set"},
		{"an inherited empty password through a merge key written with its full tag",
			"destination: &dst\n  host: dst\n  database: d\n  user: u\n  password: \"\"\nsource:\n  !<tag:yaml.org,2002:merge> <<: *dst\n  host: src\n  password_file: " + pw + "\n" + credJobs,
			"source.password_file", "password_file and password cannot both be set"},
		{"an inherited empty user beside a local login_path",
			"destination: &dst\n  host: dst\n  database: d\n  user: \"\"\nsource:\n  <<: *dst\n  host: src\n  login_path: q\n" + credJobs,
			"source.login_path", "login_path and user cannot both be set"},
		{"an empty login_path", credFile("  login_path: \"\"\n", plainUser), "source.login_path", "login_path is empty"},
		{"a null login_path", credFile("  login_path:\n", plainUser), "source.login_path", "login_path is empty"},
		{"a local null over an inherited login_path",
			"destination: &dst\n  host: dst\n  database: d\n  login_path: q\nsource:\n  <<: *dst\n  host: src\n  login_path: ~\n" + credJobs,
			"source.login_path", "login_path is empty"},
		{"an empty password_file", credFile(plainUser+"  password_file: \"\"\n", plainUser), "source.password_file", "password_file is empty"},
		{"a null password_file", credFile(plainUser+"  password_file:\n", plainUser), "source.password_file", "password_file is empty"},
		{"a relative password_file", credFile(plainUser+"  password_file: secrets/pw\n", plainUser), "source.password_file", "is a relative path"},
		{"a password_file beginning with ~", credFile(plainUser+"  password_file: ~/pw\n", plainUser), "source.password_file", "begins with ~"},
		{"the old password kept as password_file", credFile(plainUser+"  password_file: "+credSecret+"\n", plainUser), "source.password_file", "is a relative path"},
		{"the old password pasted into login_path", credFile("  login_path: "+credSecret+"\n", plainUser), "source.login_path", "holds no login path of that name"},
		{"a missing password_file", credFile(plainUser+"  password_file: "+yamlString(filepath.Join(t.TempDir(), credSecret))+"\n", plainUser), "source.password_file", "cannot open password_file: "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			credRefuse(t, tc.yaml, tc.field, tc.cause)
		})
	}

	t.Run("a local password_file over an inherited one", func(t *testing.T) {
		d := credLoad(t, "destination: &dst\n  host: dst\n  database: d\n  user: u\n  password_file: "+pw+"\nsource:\n  <<: *dst\n  host: src\n  password_file: "+pw2+"\n"+credJobs)
		wantCredentials(t, "source", d.Shared.Source, "u", "file_pw2")
		wantCredentials(t, "destination", d.Shared.Destination, "u", "file_pw")
	})
	t.Run("login_path in both blocks", func(t *testing.T) {
		d := credLoad(t, credFile("  login_path: p\n", "  login_path: Q\n"))
		wantCredentials(t, "source", d.Shared.Source, "from_login", "login_pw")
		wantCredentials(t, "destination", d.Shared.Destination, "from_q", "q_pw")
	})
	t.Run("without either key nothing changes", func(t *testing.T) {
		d := credLoad(t, credFile(plainUser+"  password: \"\"\n", plainUser))
		wantCredentials(t, "source", d.Shared.Source, "u", "")
		credRefuse(t, credFile("  password: pw\n", plainUser), "source.user", "user is required")
	})
	t.Run("a refused login path adds no second user is required", func(t *testing.T) {
		errs := credRefuse(t, credFile("  login_path: absent\n", plainUser), "source.login_path", "holds no login path of that name")
		if hasError(errs, "source.user", "user is required") {
			t.Errorf("a refused login path is also reported as a missing user:\n%v", errs)
		}
	})
}

// TestCredentialsPasswordFileContent (spec §2.2, §3.3): the password is the file's bytes less one final LF or CRLF,
// spaces kept. A leading byte order mark, an empty result and a remaining CR, LF or NUL are refused.
func TestCredentialsPasswordFileContent(t *testing.T) {
	for _, tc := range []struct{ name, content, want string }{
		{"one final LF", "pw\n", "pw"},
		{"one final CRLF", "pw\r\n", "pw"},
		{"no line end", "pw", "pw"},
		{"spaces at the start, inside and at the end", "  p w  \n", "  p w  "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d := credLoad(t, credFile(plainUser+"  password_file: "+yamlString(passwordFile(t, tc.content))+"\n", plainUser))
			wantCredentials(t, "source", d.Shared.Source, "u", tc.want)
		})
	}
	for _, tc := range []struct{ name, content, cause string }{
		{"a byte order mark", "\xEF\xBB\xBF" + credSecret + "\n", "byte order mark"},
		{"empty", "", "holds no password"},
		{"a line end alone", "\n", "holds no password"},
		{"two lines", credSecret + "\nsecond\n", "not a one-line password file"},
		{"a blank line at the end", credSecret + "\n\n", "not a one-line password file"},
		{"a final CR alone", credSecret + "\r", "not a one-line password file"},
		{"a NUL", credSecret + "\x00\n", "not a one-line password file"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			yaml := credFile(plainUser+"  password_file: "+yamlString(passwordFile(t, tc.content))+"\n", plainUser)
			credRefuse(t, yaml, "source.password_file", tc.cause)
		})
	}
}

// TestCredentialsReplicationServers (spec §2, §3.3): every declared server is resolved, under disabled replication
// too; the keys of a server are read where the decoder reads it, through a root merge key; and a null item, which
// the decoder drops, is skipped, so a refusal names the server's decoded index.
func TestCredentialsReplicationServers(t *testing.T) {
	useLoginFile(t, "[rep]\nuser = rep_user\npassword = rep_pw\n")
	base := credFile(plainUser, plainUser)
	t.Run("under disabled replication", func(t *testing.T) {
		d := credLoad(t, base+"replication:\n  enabled: false\n  servers:\n    - host: r1\n      login_path: rep\n")
		if s := d.Shared.Replication.Servers[0]; s.User != "rep_user" || s.Password != "rep_pw" {
			t.Errorf("server 0: user, password = %q, %q; want rep_user, rep_pw", s.User, s.Password)
		}
		credRefuse(t, base+"replication:\n  enabled: false\n  servers:\n    - host: r1\n      login_path: absent\n",
			"replication.servers[0].login_path", "holds no login path of that name")
	})
	t.Run("a root-merged replication block", func(t *testing.T) {
		yaml := base + "<<: {replication: {enabled: false, servers: [{host: r1, user: \"\", login_path: rep}]}}\n"
		credRefuse(t, yaml, "replication.servers[0].login_path", "login_path and user cannot both be set")
	})
	t.Run("a null server before a real one", func(t *testing.T) {
		pw := yamlString(passwordFile(t, "pw\n"))
		yaml := base + "replication:\n  enabled: false\n  servers:\n    - ~\n    - host: r1\n      user: u\n      password: \"\"\n      password_file: " + pw + "\n"
		credRefuse(t, yaml, "replication.servers[0].password_file", "password_file and password cannot both be set")
	})
}
