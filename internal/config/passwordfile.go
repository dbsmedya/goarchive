package config

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
)

// A password file holds one password, for a block whose user is written in the job file (LGP-1, spec §2.2).

// maxPasswordFile is the largest password file read: a larger one is not a password, and is not read further.
const maxPasswordFile = 4096

// passwordFileMode is the mode bits refused in a password file: owner execute, group write and execute, and any
// other bit. Group read is what Kubernetes gives a container that is not root (defaultMode 0440 with fsGroup).
const passwordFileMode fs.FileMode = 0o137

// readPasswordFile reads the password at path, an absolute path: the file's bytes less one final LF or CRLF. Its
// path is named only when permission to open it is denied or its mode is refused.
func readPasswordFile(path string) (string, error) {
	f, err := openCredentialFile(path, passwordFileMode)
	switch {
	case errors.Is(err, errNotRegular):
		return "", errors.New("password_file is not a regular file")
	case err != nil:
		var mode *modeError
		if errors.As(err, &mode) {
			return "", fmt.Errorf("password_file %s has mode %04o: its owner may read and write it, its group only read "+
				"it, and others nothing; run chmod 600 %s, or chmod 440 for a group that reads it", path, mode.mode, path)
		}
		// openCredentialFile also returns errors from Stat on the opened file.
		if pe, ok := errors.AsType[*fs.PathError](err); ok && pe.Op == "open" && errors.Is(err, fs.ErrPermission) {
			return "", fmt.Errorf("cannot open password_file %s: %w", path, pathCause(err))
		}
		return "", fmt.Errorf("cannot open password_file: %w (the value is not shown, in case it is a password)", pathCause(err))
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxPasswordFile+1))
	if err != nil {
		return "", fmt.Errorf("cannot read password_file: %w", pathCause(err))
	}
	if len(data) > maxPasswordFile {
		return "", fmt.Errorf("password_file is larger than %d bytes, so it is not a password file", maxPasswordFile)
	}
	if bytes.HasPrefix(data, []byte("\xEF\xBB\xBF")) {
		return "", errors.New("the file that password_file names begins with a UTF-8 byte order mark, which some Windows editors write: save it without one")
	}
	if bytes.HasSuffix(data, []byte("\r\n")) {
		data = data[:len(data)-2]
	} else if bytes.HasSuffix(data, []byte("\n")) {
		data = data[:len(data)-1]
	}
	if len(data) == 0 {
		return "", errors.New("the file that password_file names holds no password: it is empty, or holds only a line end")
	}
	if bytes.ContainsAny(data, "\r\n\x00") {
		return "", errors.New("password_file is not a one-line password file: once one final line end is removed, " +
			"it must hold the password alone, without another line end or a NUL byte")
	}
	return string(data), nil
}
