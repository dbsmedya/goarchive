package config

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
)

// MySQL's login file (.mylogin.cnf), written by mysql_config_editor, read as MySQL's clients read it (LGP-1, spec
// §2.1; MySQL mysys/my_default.cc: my_default_get_login_file, check_file_permissions, mysql_file_getline,
// search_default_file_with_ext). The expected readings are captured from MySQL's own tools in
// internal/jobspec/testdata/mylogin/README.md.

// loginFileEnv names the login file when set; MySQL's clients read the same variable.
const loginFileEnv = "MYSQL_TEST_LOGIN_FILE"

const (
	loginHeaderSize = 4 + 20 // unused bytes, then the key
	maxLoginRecord  = 4096   // MySQL's reader stops at a longer record
)

// loginFileMode is the mode bits MySQL's clients refuse in a login file: owner execute, and any group or other bit.
const loginFileMode fs.FileMode = 0o177

// loginRemedy is the command that writes a login path; the name stays a placeholder (spec §2).
const loginRemedy = "mysql_config_editor set --login-path=<name> --user=… --password"

// loginFile is a login file's options, in file order.
type loginFile struct {
	path    string
	options []loginOption
}

// loginOption is one option line: its group, and its name and value as MySQL's reader leaves them. A line without
// "=" has no value.
type loginOption struct {
	group, name, value []byte
	hasValue           bool
}

// loginFilePath is where MySQL's clients look for the login file, and how that place was chosen, for a refusal.
func loginFilePath() (path, from string, err error) {
	if v, ok := os.LookupEnv(loginFileEnv); ok {
		switch {
		case v == "":
			return "", "", fmt.Errorf("%s is set but empty: unset it to use the login file of your home directory, "+
				"or set it to the absolute path of a login file", loginFileEnv)
		case !filepath.IsAbs(v):
			return "", "", fmt.Errorf("%s is a relative path; it must be absolute, because a relative path depends on "+
				"the directory the run was started from", loginFileEnv)
		}
		return v, "the path " + loginFileEnv + " gives", nil
	}
	// MySQL appends the name to the variable as text, without cleaning the path.
	home, sep, name := "HOME", "/", ".mylogin.cnf"
	if runtime.GOOS == "windows" {
		home, sep, name = "APPDATA", `\`, `MySQL\.mylogin.cnf`
	}
	dir, ok := os.LookupEnv(home)
	if !ok {
		return "", "", fmt.Errorf("neither %s nor %s is set, so there is no login file to read: set %s to the "+
			"absolute path of the login file", loginFileEnv, home, loginFileEnv)
	}
	return dir + sep + name, "the path from " + home + ", as " + loginFileEnv + " is not set", nil
}

// readLoginFile locates, opens, checks and reads the login file. Any damage is refused, even after the record a
// login path needs, as MySQL's reader stops at it without a word.
func readLoginFile() (*loginFile, error) {
	path, from, err := loginFilePath()
	if err != nil {
		return nil, err
	}
	f, err := openCredentialFile(path, loginFileMode)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return nil, fmt.Errorf("no login file at %s, %s: write it with %s, or set %s to the absolute path of a login file",
			path, from, loginRemedy, loginFileEnv)
	case errors.Is(err, errNotRegular):
		return nil, fmt.Errorf("the login file %s is not a regular file", path)
	case err != nil:
		var mode *modeError
		if errors.As(err, &mode) {
			return nil, fmt.Errorf("the login file %s has mode %04o, which MySQL's clients ignore: its owner must not "+
				"execute it, and its group and others must have no access; run chmod 600 %s", path, mode.mode, path)
		}
		return nil, fmt.Errorf("cannot open the login file %s: %w", path, pathCause(err))
	}
	defer func() { _ = f.Close() }()
	lf, err := parseLoginFile(bufio.NewReader(f))
	if err != nil {
		var damage *loginDamage
		if errors.As(err, &damage) {
			return nil, fmt.Errorf("%s is not a MySQL login file: %w", path, err)
		}
		return nil, fmt.Errorf("cannot read the login file %s: %w", path, pathCause(err))
	}
	lf.path = path
	return lf, nil
}

// loginDamage is a login file that is not what mysql_config_editor writes. Its text never quotes a line.
type loginDamage struct{ reason string }

func (d *loginDamage) Error() string { return d.reason }

func damaged(format string, args ...any) error { return &loginDamage{fmt.Sprintf(format, args...)} }

// parseLoginFile decodes the records and reads their lines.
func parseLoginFile(r io.Reader) (*loginFile, error) {
	var header [loginHeaderSize]byte
	if _, err := io.ReadFull(r, header[:]); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, damaged("it is shorter than its 24-byte header")
		}
		return nil, err
	}
	// MySQL folds the 20-byte key into AES-128's 16 bytes by XOR.
	var key [aes.BlockSize]byte
	for i, b := range header[4:] {
		key[i%aes.BlockSize] ^= b
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return nil, err
	}
	lf := &loginFile{}
	var group []byte
	inGroup := false
	for n := 1; ; n++ {
		var size [4]byte
		if _, err := io.ReadFull(r, size[:]); err != nil {
			if errors.Is(err, io.EOF) {
				return lf, nil
			}
			if errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, damaged("it ends inside the length of record %d", n)
			}
			return nil, err
		}
		length := int32(binary.LittleEndian.Uint32(size[:]))
		if length <= 0 || length > maxLoginRecord || length%aes.BlockSize != 0 {
			return nil, damaged("record %d has length %d; a record is 16 to %d bytes, in whole 16-byte blocks",
				n, length, maxLoginRecord)
		}
		cipher := make([]byte, length)
		if _, err := io.ReadFull(r, cipher); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return nil, damaged("record %d is cut short", n)
			}
			return nil, err
		}
		for i := 0; i < len(cipher); i += aes.BlockSize {
			block.Decrypt(cipher[i:i+aes.BlockSize], cipher[i:i+aes.BlockSize])
		}
		pad := int(cipher[len(cipher)-1])
		if pad < 1 || pad > aes.BlockSize || !bytes.Equal(cipher[len(cipher)-pad:], bytes.Repeat([]byte{byte(pad)}, pad)) {
			return nil, damaged("record %d has no valid padding", n)
		}
		line := cipher[:len(cipher)-pad]
		// Each record is one line, read as a C string.
		if i := bytes.IndexByte(line, 0); i >= 0 {
			line = line[:i]
		}
		if err := lf.readLine(n, line, &group, &inGroup); err != nil {
			return nil, err
		}
	}
}

// readLine reads one line, the login-file branch of MySQL's search_default_file_with_ext: no end-of-line
// comments, and no directive goarchive would follow.
func (lf *loginFile) readLine(n int, line []byte, group *[]byte, inGroup *bool) error {
	p := trimLeftLatin1(line)
	switch {
	case len(p) == 0 || p[0] == '#' || p[0] == ';':
		return nil
	case p[0] == '!':
		return damaged("line %d is a directive (!include or !includedir), which goarchive does not follow", n)
	case p[0] == '[':
		end := bytes.IndexByte(p[1:], ']')
		if end < 0 {
			return damaged("line %d opens a group with no closing ]", n)
		}
		*group, *inGroup = trimRightLatin1(p[1:1+end]), true
		return nil
	case !*inGroup:
		return damaged("line %d is an option outside any [group]", n)
	}
	eq := bytes.IndexByte(p, '=')
	if eq < 0 {
		lf.options = append(lf.options, loginOption{group: *group, name: trimRightLatin1(p)})
		return nil
	}
	lf.options = append(lf.options, loginOption{
		group: *group, name: trimRightLatin1(p[:eq]), value: optionValue(p[eq+1:]), hasValue: true,
	})
	return nil
}

// optionValue is a value as MySQL's reader leaves it: spaces trimmed, one pair of matching quotes removed, then
// \n \t \r \b \s \" \' \\ unescaped. An unknown escape keeps both characters, and a final lone \ is kept.
func optionValue(v []byte) []byte {
	v = trimRightLatin1(trimLeftLatin1(v))
	if len(v) >= 2 && (v[0] == '"' || v[0] == '\'') && v[len(v)-1] == v[0] {
		v = v[1 : len(v)-1]
	}
	out := make([]byte, 0, len(v))
	for i := 0; i < len(v); i++ {
		if v[i] != '\\' || i == len(v)-1 {
			out = append(out, v[i])
			continue
		}
		i++
		switch v[i] {
		case 'n':
			out = append(out, '\n')
		case 't':
			out = append(out, '\t')
		case 'r':
			out = append(out, '\r')
		case 'b':
			out = append(out, '\b')
		case 's':
			out = append(out, ' ')
		case '"', '\'', '\\':
			out = append(out, v[i])
		default:
			out = append(out, '\\', v[i])
		}
	}
	return out
}

// credentials is the user and the password of the login path name: the options of every group whose name equals it
// without regard to case (MySQL's Latin-1 upper-case table), in file order, the last value of each winning. Only
// the named login path is read: MySQL's clients fill a missing option from [client] and their own groups, so a
// mysql login that works does not show what the login path holds.
func (lf *loginFile) credentials(name string) (user, password string, err error) {
	var found, hasUser, hasPassword bool
	for _, o := range lf.options {
		if !equalFoldLatin1(o.group, []byte(name)) {
			continue
		}
		found = true
		if !o.hasValue {
			continue
		}
		switch string(o.name) {
		case "user":
			user, hasUser = string(o.value), true
		case "password":
			password, hasPassword = string(o.value), true
		}
	}
	switch {
	case !found:
		return "", "", fmt.Errorf("the login file %s holds no login path of that name (the name is not shown): write "+
			"it with %s, and check it with mysql_config_editor print --login-path=<name>", lf.path, loginRemedy)
	case !hasUser && !hasPassword:
		return "", "", fmt.Errorf("the login path in the login file %s holds no user and no password: write them with %s",
			lf.path, loginRemedy)
	case !hasUser:
		return "", "", fmt.Errorf("the login path in the login file %s holds no user: write it with %s", lf.path, loginRemedy)
	case user == "":
		return "", "", fmt.Errorf("the login path in the login file %s has an empty user: write it with %s", lf.path,
			loginRemedy)
	case !hasPassword:
		return "", "", fmt.Errorf("the login path in the login file %s holds no password; goarchive does not take one "+
			"from [client] or another group: write it with %s", lf.path, loginRemedy)
	}
	return user, password, nil
}

// isSpaceLatin1 is MySQL's my_isspace over my_charset_latin1: tab, line feed, vertical tab, form feed, carriage
// return, space and no-break space (testdata/mylogin/README.md).
func isSpaceLatin1(b byte) bool {
	return b == ' ' || (b >= '\t' && b <= '\r') || b == 0xA0
}

func trimLeftLatin1(b []byte) []byte {
	for len(b) > 0 && isSpaceLatin1(b[0]) {
		b = b[1:]
	}
	return b
}

func trimRightLatin1(b []byte) []byte {
	for len(b) > 0 && isSpaceLatin1(b[len(b)-1]) {
		b = b[:len(b)-1]
	}
	return b
}

// upperLatin1 is MySQL's to_upper_latin1 table: a–z to A–Z, and 0xE0–0xFE to 0xC0–0xDE except 0xF7
// (testdata/mylogin/README.md).
func upperLatin1(b byte) byte {
	if (b >= 'a' && b <= 'z') || (b >= 0xE0 && b <= 0xFE && b != 0xF7) {
		return b - 0x20
	}
	return b
}

// equalFoldLatin1 compares a group name with a login path's name as MySQL's find_type does: byte by byte, through
// upperLatin1, over the whole name.
func equalFoldLatin1(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if upperLatin1(a[i]) != upperLatin1(b[i]) {
			return false
		}
	}
	return true
}

// pathCause is err without the path an *fs.PathError repeats.
func pathCause(err error) error {
	var pe *fs.PathError
	if errors.As(err, &pe) {
		return pe.Err
	}
	return err
}
