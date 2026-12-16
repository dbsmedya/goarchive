//go:build unix

package config

import (
	"io/fs"
	"os"
	"syscall"
)

// openCredentialFile opens path for reading without waiting, so a named pipe is refused at once instead of waiting
// for a writer. Before any read, it refuses a file that is not regular, or whose permission bits include one of refused.
func openCredentialFile(path string, refused fs.FileMode) (*os.File, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	switch {
	case err != nil:
	case !info.Mode().IsRegular():
		err = errNotRegular
	case info.Mode().Perm()&refused != 0:
		err = &modeError{mode: info.Mode().Perm()}
	default:
		return f, nil
	}
	_ = f.Close()
	return nil, err
}
