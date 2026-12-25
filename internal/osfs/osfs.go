// Package osfs stores a node's files in a directory on a real disk. It
// implements wal.FS.
package osfs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"

	"github.com/Ken-Kanike/splitproof/internal/wal"
)

const (
	lockName = "LOCK"

	// The files hold everything the database knows, so only the user that
	// runs the server may read them.
	dirMode  = 0o700
	fileMode = 0o600
)

// ErrLocked means that another process is using the directory.
var ErrLocked = errors.New("osfs: the directory is in use by another process")

// FS is one directory. No other process can open it until Close is called.
type FS struct {
	dir  string
	lock *os.File
	// handle is the open directory itself, which is what SyncDir syncs.
	handle *os.File
}

var _ wal.FS = (*FS)(nil)

// New opens dir and creates it if it does not exist.
//
// The directory is locked, because two servers that write to the same log would
// destroy it. The operating system drops the lock when the process ends, no
// matter how, so a crash never leaves a stale one behind.
func New(dir string) (*FS, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := makeDir(dir); err != nil {
		return nil, err
	}
	lock, err := lockFile(filepath.Join(dir, lockName))
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", dir, err)
	}
	handle, err := os.Open(dir)
	if err != nil {
		lock.Close()
		return nil, err
	}
	return &FS{dir: dir, lock: lock, handle: handle}, nil
}

// Close releases the directory. Files that are still open must not be used
// afterwards.
func (f *FS) Close() error {
	return errors.Join(f.handle.Close(), f.lock.Close())
}

// List returns the names of all files, sorted. The lock file is left out.
func (f *FS) List() ([]string, error) {
	entries, err := os.ReadDir(f.dir) // sorts by name
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && e.Name() != lockName {
			names = append(names, e.Name())
		}
	}
	return names, nil
}

// ReadFile returns a file's contents.
func (f *FS) ReadFile(name string) ([]byte, error) { return os.ReadFile(f.path(name)) }

// Create opens an empty file for writing.
func (f *FS) Create(name string) (wal.File, error) {
	file, err := os.OpenFile(f.path(name), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, fileMode)
	if err != nil {
		return nil, err // not file: a nil *os.File in an interface is not nil
	}
	return file, nil
}

// OpenAppend opens a file for writing after its first size bytes and discards
// the rest.
func (f *FS) OpenAppend(name string, size int64) (wal.File, error) {
	file, err := os.OpenFile(f.path(name), os.O_WRONLY, 0)
	if err != nil {
		return nil, err
	}
	if err := cut(file, size); err != nil {
		file.Close()
		return nil, err
	}
	return file, nil
}

func cut(file *os.File, size int64) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	// Truncate would fill a file that is too short with zeros. That hides a
	// problem, because the caller has just read size bytes from it.
	if info.Size() < size {
		return fmt.Errorf("osfs: %s has %d bytes, expected at least %d", file.Name(), info.Size(), size)
	}
	if info.Size() > size {
		if err := file.Truncate(size); err != nil {
			return err
		}
	}
	_, err = file.Seek(size, io.SeekStart)
	return err
}

// Rename gives a file a new name in one step and replaces any file that has it.
func (f *FS) Rename(oldName, newName string) error {
	return os.Rename(f.path(oldName), f.path(newName))
}

// Remove deletes a file.
func (f *FS) Remove(name string) error { return os.Remove(f.path(name)) }

// SyncDir makes creates, renames and removes permanent. Windows has no such
// operation. There it does nothing, and the order of changes after a power cut
// is up to the journal of the filesystem.
func (f *FS) SyncDir() error {
	if runtime.GOOS == "windows" {
		return nil
	}
	return f.handle.Sync()
}

func (f *FS) path(name string) string { return filepath.Join(f.dir, name) }

// makeDir creates dir and any missing parents. A new directory is an entry in
// its parent, so the parent has to be synced as well. Otherwise a power cut
// could take away the whole directory, with a perfectly synced log inside.
func makeDir(dir string) error {
	info, err := os.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("osfs: %s is not a directory", dir)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(dir)
	if err := makeDir(parent); err != nil {
		return err
	}
	// Another process may create the directory at the same moment. The lock
	// decides later which of the two may use it.
	if err := os.Mkdir(dir, dirMode); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if runtime.GOOS == "windows" {
		return nil
	}
	handle, err := os.Open(parent)
	if err != nil {
		return err
	}
	return errors.Join(handle.Sync(), handle.Close())
}
