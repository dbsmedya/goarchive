package config

import (
	"errors"
	"io/fs"
)

// Opening a credential file, the login file or a password file (LGP-1, spec §2.1, §2.2): the path is followed through
// links, and the type and the mode are judged on the opened file, whose handle is then read. A Kubernetes secret
// volume is made of links whose target is replaced on rotation, so judging the link itself would refuse a normal
// mount. openCredentialFile is per platform: credfile_unix.go, credfile_other.go.

// errNotRegular is a credential file that is a directory, a named pipe, a device or another non-regular file.
var errNotRegular = errors.New("not a regular file")

// modeError is a credential file whose mode holds a refused bit.
type modeError struct{ mode fs.FileMode }

func (e *modeError) Error() string { return "refused mode" }
