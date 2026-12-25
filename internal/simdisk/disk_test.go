package simdisk_test

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/simdisk"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

func newDisk(seed uint64) *simdisk.Disk {
	return simdisk.New(rand.New(rand.NewPCG(seed, 0)).IntN)
}

func create(t *testing.T, d *simdisk.Disk, name, data string) wal.File {
	t.Helper()
	f, err := d.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte(data)); err != nil {
		t.Fatal(err)
	}
	return f
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func contents(t *testing.T, d *simdisk.Disk) string {
	t.Helper()
	names, err := d.List()
	check(t, err)
	var b bytes.Buffer
	for _, name := range names {
		data, err := d.ReadFile(name)
		check(t, err)
		fmt.Fprintf(&b, "%s=%q ", name, data)
	}
	return b.String()
}

func TestSyncedDataSurvives(t *testing.T) {
	for seed := range uint64(100) {
		d := newDisk(seed)
		f := create(t, d, "a", "synced")
		check(t, f.Sync())
		check(t, d.SyncDir())
		_, err := f.Write([]byte("-lost?"))
		check(t, err)
		for range 3 {
			d.Crash()
			d.Restart()
		}
		data, err := d.ReadFile("a")
		check(t, err)
		if !bytes.HasPrefix(data, []byte("synced")) {
			t.Fatalf("seed %d: the file holds %q", seed, data)
		}
	}
}

// Everything the package promises can happen has to happen for some seed.
func TestEveryOutcomeHappens(t *testing.T) {
	const front, back = "front|", "0123456789"
	seen := map[string]bool{}
	for seed := range uint64(500) {
		d := newDisk(seed)
		f := create(t, d, "a", front)
		check(t, f.Sync())
		check(t, d.SyncDir())
		_, err := f.Write([]byte(back))
		check(t, err)
		create(t, d, "b", "")
		check(t, d.Rename("b", "c"))
		create(t, d, "d", "")
		d.Crash()
		d.Restart()

		data, err := d.ReadFile("a")
		check(t, err)
		switch rest := data[len(front):]; {
		case len(rest) == 0:
			seen["nothing"] = true
		case string(rest) == back:
			seen["everything"] = true
		case bytes.HasPrefix([]byte(back), rest):
			seen["the front"] = true
		case bytes.Equal(rest, make([]byte, len(back))):
			seen["zeros"] = true
		default:
			seen["rubbish"] = true
		}
		names, err := d.List()
		check(t, err)
		seen[fmt.Sprint(names)] = true
	}
	for _, want := range []string{
		"nothing", "everything", "the front", "zeros", "rubbish",
		"[a]", "[a b]", "[a c]", "[a c d]", // the first few changes
		"[a d]", "[a b d]", // a selection of them
	} {
		if !seen[want] {
			t.Errorf("never saw %s", want)
		}
	}
}

func TestOldContentsComeBack(t *testing.T) {
	seen := map[string]bool{}
	for seed := range uint64(200) {
		d := newDisk(seed)
		check(t, create(t, d, "a", "old").Sync())
		check(t, d.SyncDir())
		create(t, d, "a", "new")
		d.Crash()
		d.Restart()
		data, err := d.ReadFile("a")
		check(t, err)
		seen[string(data)] = true
	}
	if !seen["old"] || !seen["new"] {
		t.Errorf("saw %v", seen)
	}
}

func TestRenameIsAtomic(t *testing.T) {
	for seed := range uint64(200) {
		d := newDisk(seed)
		check(t, create(t, d, "a", "old").Sync())
		check(t, d.SyncDir())
		check(t, create(t, d, "tmp", "new").Sync())
		check(t, d.Rename("tmp", "a"))
		d.Crash()
		d.Restart()
		if data, err := d.ReadFile("a"); err != nil || (string(data) != "old" && string(data) != "new") {
			t.Fatalf("seed %d: the file holds %q, %v", seed, data, err)
		}
	}
}

func TestCrashAfter(t *testing.T) {
	d := newDisk(1)
	d.CrashAfter(3)
	f := create(t, d, "a", "x") // operations 1 and 2
	if _, err := d.List(); err != nil {
		t.Errorf("List counted as a change: %v", err)
	}
	if err := f.Sync(); !errors.Is(err, simdisk.ErrCrashed) || !d.Crashed() {
		t.Fatalf("Sync returned %v", err)
	}

	_, listErr := d.List()
	_, readErr := d.ReadFile("a")
	_, createErr := d.Create("b")
	_, appendErr := d.OpenAppend("a", 0)
	for _, err := range []error{listErr, readErr, createErr, appendErr, d.Rename("a", "b"), d.Remove("a"), d.SyncDir()} {
		if !errors.Is(err, simdisk.ErrCrashed) {
			t.Errorf("an operation after the crash returned %v", err)
		}
	}

	d.Restart()
	if d.Crashed() {
		t.Error("still down after Restart")
	}
	_, writeErr := f.Write([]byte("y"))
	for _, err := range []error{writeErr, f.Sync(), f.Close()} {
		if !errors.Is(err, simdisk.ErrCrashed) {
			t.Errorf("a file from before the crash returned %v", err)
		}
	}
	check(t, create(t, d, "b", "x").Close())

	d.CrashAfter(1)
	d.CrashAfter(0)
	check(t, d.SyncDir())
}

func TestIgnoreSync(t *testing.T) {
	lost := 0
	for seed := range uint64(100) {
		d := newDisk(seed)
		d.IgnoreSync(true)
		check(t, create(t, d, "a", "x").Sync())
		check(t, d.SyncDir())
		d.Crash()
		d.Restart()
		if contents(t, d) != `a="x" ` {
			lost++
		}
	}
	if lost < 50 {
		t.Errorf("only %d of 100 disks lost anything", lost)
	}
}

func TestMisuse(t *testing.T) {
	d := newDisk(1)
	f := create(t, d, "a", "abc")
	check(t, f.Close())
	if _, err := f.Write([]byte("x")); !errors.Is(err, fs.ErrClosed) {
		t.Errorf("Write to a closed file returned %v", err)
	}
	if _, err := d.OpenAppend("a", 4); err == nil {
		t.Error("OpenAppend made a file longer")
	}
	_, readErr := d.ReadFile("b")
	_, appendErr := d.OpenAppend("b", 0)
	for _, err := range []error{readErr, appendErr, d.Rename("b", "c"), d.Remove("b")} {
		if !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("an operation on a missing file returned %v", err)
		}
	}
}

// The simulator replays a run from its seed, so nothing here may depend on the
// order of a map.
func TestSameSeedSameDisk(t *testing.T) {
	run := func(seed uint64) string {
		d := newDisk(seed)
		var history bytes.Buffer
		for round := range 5 {
			var names []string
			for i := range 20 {
				name := fmt.Sprint("file", (round*7+i)%30)
				names = append(names, name)
				if f := create(t, d, name, string(bytes.Repeat([]byte{byte(i)}, 700))); i%3 == 0 {
					check(t, f.Sync())
				}
			}
			slices.Reverse(names)
			check(t, d.Rename(names[0], "renamed"))
			d.Crash()
			d.Restart()
			history.WriteString(contents(t, d))
		}
		return history.String()
	}
	for seed := range uint64(5) {
		if first, second := run(seed), run(seed); first != second {
			t.Fatalf("seed %d gave two different disks", seed)
		}
	}
	if run(1) == run(2) {
		t.Error("the seed makes no difference")
	}
}
