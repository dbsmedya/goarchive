package config

import (
	"fmt"
	"path/filepath"
	"runtime"
	"strings"
)

// LGP-1: login_path and password_file give a block's user and password from files outside the job file, so a job
// file can be written without a password and run by someone else with their own. ResolveCredentials applies them
// when the file loads, before validation; loginfile.go reads MySQL's login file, passwordfile.go a password file.
//
// A migration can rename password and leave its value in place. Messages omit passwords, file contents
// and login path names. They may name the login file, and the password file only when its mode is refused
// or the system denies permission to open it.

// CredentialKeys says which credential keys one block holds once YAML anchors and merge keys (<<) apply. A key
// counts when present, even empty or null, so a template's unfilled value is refused, not ignored.
type CredentialKeys struct {
	User, Password, LoginPath, PasswordFile bool
}

// CredentialBlocks is CredentialKeys for each block that takes credentials. Servers[i] is the decoded
// replication.servers[i]: a null item, which the decoder drops, has no entry.
type CredentialBlocks struct {
	Source, Destination CredentialKeys
	Servers             []CredentialKeys
}

// ResolveCredentials applies each block's login_path or password_file (spec §2): it refuses a combination of keys
// outside the one-source rule and an empty selector, then reads the file and sets the block's User and Password.
// Every declared replication server is resolved, with replication disabled too. The login file is read at most
// once, and only when a block names login_path, so a bad MYSQL_TEST_LOGIN_FILE stops no other file. A block whose
// login_path is refused is recorded, so validation adds no second "user is required" for it.
func (c *Config) ResolveCredentials(keys CredentialBlocks) ValidationErrors {
	var r credentialReader
	var errs ValidationErrors
	resolve := func(prefix string, k CredentialKeys, user, password *string, loginPath, passwordFile string) {
		// A key the walk missed but the decoder filled still counts: the walk only adds what the decoded values
		// cannot show, a key present but empty.
		k.User = k.User || *user != ""
		k.Password = k.Password || *password != ""
		k.LoginPath = k.LoginPath || loginPath != ""
		k.PasswordFile = k.PasswordFile || passwordFile != ""
		blockErrs := r.resolve(prefix, k, user, password, loginPath, passwordFile)
		if k.LoginPath && len(blockErrs) > 0 {
			if c.loginPathFailed == nil {
				c.loginPathFailed = make(map[string]bool)
			}
			c.loginPathFailed[prefix] = true
		}
		errs = append(errs, blockErrs...)
	}
	resolve("source", keys.Source, &c.Source.User, &c.Source.Password, c.Source.LoginPath, c.Source.PasswordFile)
	resolve("destination", keys.Destination, &c.Destination.User, &c.Destination.Password, c.Destination.LoginPath,
		c.Destination.PasswordFile)
	for i := range c.Replication.Servers {
		s := &c.Replication.Servers[i]
		var k CredentialKeys
		if i < len(keys.Servers) {
			k = keys.Servers[i]
		}
		resolve(fmt.Sprintf("replication.servers[%d]", i), k, &s.User, &s.Password, s.LoginPath, s.PasswordFile)
	}
	return errs
}

// credentialReader resolves the blocks of one load. It keeps the login file once read, or the error reading it.
type credentialReader struct {
	login     *loginFile
	loginErr  error
	loginRead bool
}

// oneSourceRule is the remedy every refused combination shares.
const oneSourceRule = "; keep one of them. A key counts when it is present, even empty, and when a merge key (<<) brings it"

// resolve applies prefix's block: k says which keys it holds, and user and password receive what the files give.
func (r *credentialReader) resolve(prefix string, k CredentialKeys, user, password *string, loginPath, passwordFile string) ValidationErrors {
	refuse := func(key, message string) ValidationErrors {
		return ValidationErrors{{Field: prefix + "." + key, Message: message}}
	}
	switch {
	case k.LoginPath:
		var errs ValidationErrors
		for _, other := range []struct {
			present bool
			key     string
			gives   string
		}{
			{k.User, "user", "the user"},
			{k.Password, "password", "the password"},
			{k.PasswordFile, "password_file", "the password"},
		} {
			if other.present {
				errs = append(errs, refuse("login_path", fmt.Sprintf(
					"login_path and %s cannot both be set: each gives %s%s", other.key, other.gives, oneSourceRule))...)
			}
		}
		if len(errs) > 0 {
			return errs
		}
		if loginPath == "" {
			return refuse("login_path", "login_path is empty: name a login path of MySQL's login file, or remove the key")
		}
		if !r.loginRead {
			r.login, r.loginErr = readLoginFile()
			r.loginRead = true
		}
		if r.loginErr != nil {
			return refuse("login_path", r.loginErr.Error())
		}
		u, p, err := r.login.credentials(loginPath)
		if err != nil {
			return refuse("login_path", err.Error())
		}
		*user, *password = u, p
		return nil

	case k.PasswordFile:
		var errs ValidationErrors
		if k.Password {
			errs = append(errs, refuse("password_file",
				"password_file and password cannot both be set: each gives the password"+oneSourceRule)...)
		}
		if !k.User {
			errs = append(errs, refuse("password_file",
				"password_file needs user in the same block: the file gives only the password")...)
		}
		if len(errs) > 0 {
			return errs
		}
		switch {
		case passwordFile == "":
			return refuse("password_file", "password_file is empty: write the absolute path of the password file, or remove the key")
		case strings.HasPrefix(passwordFile, "~"):
			return refuse("password_file", "password_file begins with ~, which the file does not expand: write the absolute "+
				"path of the password file (the value is not shown, in case it is a password)")
		case !filepath.IsAbs(passwordFile):
			return refuse("password_file", "password_file is a relative path; it must be absolute, because a relative path "+
				"depends on the directory the run was started from (the value is not shown, in case it is a password)")
		case runtime.GOOS == "windows" && !windowsDrivePath(passwordFile):
			return refuse("password_file", `password_file must begin with a drive letter on Windows, as in C:\secrets\source.pw: `+
				`a value that begins with \\ or // names a network or device path, and is not opened (the value is not shown, in case it is a password)`)
		}
		p, err := readPasswordFile(passwordFile)
		if err != nil {
			return refuse("password_file", err.Error())
		}
		*password = p
		return nil
	}
	return nil
}

// windowsDrivePath checks the prefix before any lookup. An absolute path on Windows
// can also name a network share or a device.
func windowsDrivePath(value string) bool {
	if len(value) < 3 || value[1] != ':' || (value[2] != '\\' && value[2] != '/') {
		return false
	}
	c := value[0]
	return 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z'
}
