//go:build !unix

package config

import (
	"io/fs"
	"os"
)

// openCredentialFile opens path for reading. Before any read, it refuses a file that is not regular. The mode is not
// judged here (Windows), where it holds only the read-only attribute; MySQL's clients do not judge it there either.
func openCredentialFile(path string, _ fs.FileMode) (*os.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	switch {
	case err != nil:
	case !info.Mode().IsRegular():
		err = errNotRegular
	default:
		return f, nil
	}
	_ = f.Close()
	return nil, err
}
