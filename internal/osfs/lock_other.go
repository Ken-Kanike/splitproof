//go:build !(darwin || dragonfly || freebsd || linux || netbsd || openbsd || windows)

package osfs

import "os"

// lockFile only opens the file. The standard library has no lock for this
// operating system, so it is up to the user not to start two servers with the
// same directory.
func lockFile(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_RDWR|os.O_CREATE, fileMode)
}
