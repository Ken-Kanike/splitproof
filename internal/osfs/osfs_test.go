package osfs_test

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/osfs"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func newFS(t testing.TB, dir string) *osfs.FS {
	t.Helper()
	fs, err := osfs.New(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fs.Close() })
	return fs
}

func write(t *testing.T, f wal.File, err error, data string) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.Write([]byte(data))
	if err := errors.Join(writeErr, f.Sync(), f.Close()); err != nil {
		t.Fatal(err)
	}
}

func TestFiles(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "not", "there", "yet")
	fs := newFS(t, dir)
	want := func(name, data string) {
		t.Helper()
		if got, err := fs.ReadFile(name); err != nil || string(got) != data {
			t.Errorf("%s holds %q, %v; want %q", name, got, err, data)
		}
	}

	f, err := fs.Create("b")
	write(t, f, err, "hello world")
	f, err = fs.OpenAppend("b", 5)
	write(t, f, err, "!")
	want("b", "hello!")
	f, err = fs.OpenAppend("b", 6)
	write(t, f, err, "!")
	want("b", "hello!!")
	if _, err := fs.OpenAppend("b", 100); err == nil {
		t.Error("OpenAppend made a file longer")
	}
	if f, err := fs.OpenAppend("missing", 0); err == nil || f != nil {
		t.Errorf("OpenAppend of a missing file returned %v, %v", f, err)
	}

	f, err = fs.Create("a")
	write(t, f, err, "other")
	if err := os.Mkdir(filepath.Join(dir, "directory"), 0o700); err != nil {
		t.Fatal(err)
	}
	if names, err := fs.List(); err != nil || !slices.Equal(names, []string{"a", "b"}) {
		t.Errorf("List returned %v, %v", names, err)
	}
	if err := errors.Join(fs.Rename("a", "b"), fs.SyncDir()); err != nil {
		t.Fatal(err)
	}
	want("b", "other")
	f, err = fs.Create("b")
	write(t, f, err, "")
	want("b", "")
	if err := fs.Remove("b"); err != nil {
		t.Fatal(err)
	}
	if names, err := fs.List(); err != nil || len(names) != 0 {
		t.Errorf("List returned %v, %v", names, err)
	}

	if runtime.GOOS != "windows" {
		for path, mode := range map[string]os.FileMode{dir: 0o700, filepath.Join(dir, "LOCK"): 0o600} {
			if info, err := os.Stat(path); err != nil || info.Mode().Perm() != mode {
				t.Errorf("%s has mode %v, %v; want %v", path, info.Mode().Perm(), err, mode)
			}
		}
	}
}

func TestPathIsAFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := osfs.New(path); err == nil {
		t.Error("New accepted a file as its directory")
	}
}

const lockedDirVariable = "SPLITPROOF_TEST_LOCKED_DIR"

func TestLock(t *testing.T) {
	// This test starts itself as a second process, which comes in here.
	if dir := os.Getenv(lockedDirVariable); dir != "" {
		_, err := osfs.New(dir)
		fmt.Printf("locked: %v\n", errors.Is(err, osfs.ErrLocked))
		return
	}

	dir := t.TempDir()
	fs := newFS(t, dir)
	if _, err := osfs.New(dir); !errors.Is(err, osfs.ErrLocked) {
		t.Errorf("a second New returned %v", err)
	}
	fromOtherProcess := func() string {
		cmd := exec.Command(os.Args[0], "-test.run=^TestLock$")
		cmd.Env = append(os.Environ(), lockedDirVariable+"="+dir)
		out, err := cmd.Output()
		if err != nil {
			t.Fatal(err)
		}
		line, _, _ := bytes.Cut(out, []byte("\n"))
		return string(line)
	}
	if got := fromOtherProcess(); got != "locked: true" {
		t.Errorf("the other process printed %q", got)
	}
	if err := fs.Close(); err != nil {
		t.Fatal(err)
	}
	if got := fromOtherProcess(); got != "locked: false" {
		t.Errorf("after Close, the other process printed %q", got)
	}
	newFS(t, dir)
}

// Most of the time here is the disk's sync, which is why a server collects
// writes that arrive together and saves them as one batch.
func BenchmarkSave(b *testing.B) {
	for _, n := range []int{1, 100} {
		b.Run(fmt.Sprintf("entries=%d", n), func(b *testing.B) {
			log, _, err := wal.Open(newFS(b, b.TempDir()), wal.Options{})
			if err != nil {
				b.Fatal(err)
			}
			defer log.Close()
			entries := make([]raft.Entry, n)
			for i := range entries {
				entries[i] = raft.Entry{Term: 1, Data: make([]byte, 128)}
			}
			next := uint64(1)
			b.ReportAllocs()
			for b.Loop() {
				for i := range entries {
					entries[i].Index = next
					next++
				}
				if err := log.Save(nil, entries); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "entries/s")
		})
	}
}
