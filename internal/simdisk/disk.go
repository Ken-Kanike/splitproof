// Package simdisk provides a disk that lives in memory and can lose power.
//
// A real disk and operating system together keep two versions of everything:
// what programs see, and what is still there after a power cut. The two only
// become equal at a sync. Code that forgets a sync works perfectly until the
// day the power fails, so an ordinary test cannot catch it. Disk models both
// versions and lets a test cut the power at any point.
//
// # Model
//
// File contents. Writes and truncations are visible at once. Sync makes them
// permanent. At a power cut, the bytes since the last sync end up in one of
// these states: all lost, all kept, only the front kept, or damaged. In the
// last case each 512-byte sector is, independently, intact, all zeros, random
// bytes, or what was there before. Bytes that were synced are never touched.
//
// Names. Creating, renaming and removing a file is visible at once and
// permanent after SyncDir. At a power cut, either the first few operations
// since then survive, or any selection of them. Each one happens completely or
// not at all: a rename never leaves a file without a name. Syncing a file does
// not make its name permanent, as POSIX warns.
//
// Crashes. Most crashes are power cuts. About one in eight only kills the
// process: then nothing is lost, but what was not synced is still not
// permanent, and the next power cut can take it. A program that trusts what it
// reads after a restart, without syncing it first, is caught by this.
//
// Every choice comes from the random function given to New, and is made in
// a fixed order. The same function results and the same calls therefore give
// the same disk.
package simdisk

import (
	"errors"
	"io/fs"
	"maps"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// ErrCrashed is returned by every operation between a crash and Restart, and
// forever by files that were opened before a crash.
var ErrCrashed = errors.New("simdisk: the machine has crashed")

// sectorSize is the unit in which a disk writes. A sector is the smallest thing
// that can be old while its neighbour is new.
const sectorSize = 512

// Disk is a directory on a simulated disk. It implements wal.FS. It is not safe
// for concurrent use.
type Disk struct {
	rand func(n int) int

	// files is the directory as programs see it, durable is the directory as
	// it would be after a power cut, and pending is what happened in between.
	files   map[string]*inode
	durable map[string]*inode
	pending []dirChange

	crashed bool
	// boot counts crashes. A handle from an earlier boot is dead.
	boot int
	// countdown is the number of operations until the planned crash. Zero
	// means that none is planned.
	countdown  int
	operations int
	ignoreSync bool
}

var _ wal.FS = (*Disk)(nil)

// New returns an empty disk. rand must return a number in [0, n).
func New(rand func(n int) int) *Disk {
	return &Disk{
		rand:    rand,
		files:   make(map[string]*inode),
		durable: make(map[string]*inode),
	}
}

// Crash stops the machine now. It does nothing if the machine is down already.
func (d *Disk) Crash() {
	if d.crashed {
		return
	}
	d.crashed = true
	d.boot++
	d.countdown = 0
	if d.rand(8) != 0 {
		d.losePower()
	}
}

// CrashAfter plans a crash during the n-th operation from now that changes
// something, counting from 1: Create, OpenAppend, Write, Sync, Rename, Remove
// or SyncDir. That operation returns ErrCrashed, but any part of it may have
// happened. With n = 0 the plan is cancelled.
func (d *Disk) CrashAfter(n int) { d.countdown = max(n, 0) }

// Restart brings the machine back after a crash and cancels a planned crash.
// The disk then holds whatever survived.
func (d *Disk) Restart() {
	d.crashed = false
	d.countdown = 0
}

// Crashed reports whether the machine is down.
func (d *Disk) Crashed() bool { return d.crashed }

// Operations counts every operation so far that changed something.
func (d *Disk) Operations() int { return d.operations }

// IgnoreSync makes Sync and SyncDir claim success without making anything
// permanent, like a program that forgot to call them. A test that still passes
// with this switched on is not testing much.
func (d *Disk) IgnoreSync(on bool) { d.ignoreSync = on }

// List returns the names of all files, sorted.
func (d *Disk) List() ([]string, error) {
	if d.crashed {
		return nil, ErrCrashed
	}
	return slices.Sorted(maps.Keys(d.files)), nil
}

// ReadFile returns a copy of a file's contents.
func (d *Disk) ReadFile(name string) ([]byte, error) {
	f, err := d.lookup("read", name)
	if err != nil {
		return nil, err
	}
	return append([]byte{}, f.data...), nil
}

// Create opens an empty file for writing.
func (d *Disk) Create(name string) (wal.File, error) {
	if d.crashed {
		return nil, ErrCrashed
	}
	f := d.files[name]
	if f == nil {
		f = &inode{}
		d.change(dirChange{file: f, name: name})
	} else {
		// Emptying a file changes its contents, not the directory. The old
		// contents can come back until the file is synced.
		f.truncate(0)
	}
	if d.crashNow() {
		return nil, ErrCrashed
	}
	return &handle{disk: d, file: f, boot: d.boot}, nil
}

// OpenAppend opens a file for writing after its first size bytes.
func (d *Disk) OpenAppend(name string, size int64) (wal.File, error) {
	f, err := d.lookup("open", name)
	if err != nil {
		return nil, err
	}
	if size < 0 || size > int64(len(f.data)) {
		return nil, &fs.PathError{Op: "open", Path: name, Err: errors.New("file is shorter than expected")}
	}
	f.truncate(int(size))
	if d.crashNow() {
		return nil, ErrCrashed
	}
	return &handle{disk: d, file: f, boot: d.boot}, nil
}

// Rename gives a file a new name and replaces any file that has it.
func (d *Disk) Rename(oldName, newName string) error {
	f, err := d.lookup("rename", oldName)
	if err != nil {
		return err
	}
	d.change(dirChange{file: f, name: newName})
	if d.crashNow() {
		return ErrCrashed
	}
	return nil
}

// Remove deletes a file.
func (d *Disk) Remove(name string) error {
	f, err := d.lookup("remove", name)
	if err != nil {
		return err
	}
	d.change(dirChange{file: f})
	if d.crashNow() {
		return ErrCrashed
	}
	return nil
}

// SyncDir makes all names permanent.
func (d *Disk) SyncDir() error {
	if d.crashed || d.crashNow() {
		return ErrCrashed
	}
	if d.ignoreSync {
		return nil
	}
	d.syncNames()
	return nil
}

func (d *Disk) syncNames() {
	for _, c := range d.pending {
		c.apply(d.durable)
	}
	d.pending = nil
}

// SyncAll makes everything permanent, even while IgnoreSync is on. Together the
// two model a program that writes to disk but does not wait for it.
func (d *Disk) SyncAll() {
	d.syncNames()
	for _, f := range d.files {
		f.sync()
	}
}

func (d *Disk) lookup(op, name string) (*inode, error) {
	if d.crashed {
		return nil, ErrCrashed
	}
	f := d.files[name]
	if f == nil {
		return nil, &fs.PathError{Op: op, Path: name, Err: fs.ErrNotExist}
	}
	return f, nil
}

func (d *Disk) change(c dirChange) {
	c.apply(d.files)
	d.pending = append(d.pending, c)
}

// crashNow counts one operation. If this is the one that CrashAfter chose, it
// crashes the machine and reports true.
//
// Most operations take effect before they call it. That covers every partial
// outcome, because the crash itself then decides how much of the unsynced
// effect survives. Syncs call it first, because a sync that finished cannot be
// told apart from a crash that happened to keep everything.
func (d *Disk) crashNow() bool {
	d.operations++
	if d.countdown == 0 {
		return false
	}
	d.countdown--
	if d.countdown > 0 {
		return false
	}
	d.Crash()
	return true
}

func (d *Disk) losePower() {
	inOrder := d.rand(2) == 0
	n := d.rand(len(d.pending) + 1)
	for i, c := range d.pending {
		if inOrder && i < n || !inOrder && d.rand(2) == 0 {
			c.apply(d.durable)
		}
	}
	d.pending = nil
	d.files = maps.Clone(d.durable)
	// The order of a Go map changes from run to run. Sorting the names keeps
	// the random choices the same for the same seed.
	for _, name := range slices.Sorted(maps.Keys(d.files)) {
		d.files[name].losePower(d.rand)
	}
}

// dirChange says that a file now has this name and no other. An empty name
// means that the file is gone. Creating, renaming and removing are all of this
// form.
type dirChange struct {
	file *inode
	name string
}

func (c dirChange) apply(dir map[string]*inode) {
	maps.DeleteFunc(dir, func(_ string, f *inode) bool { return f == c.file })
	if c.name != "" {
		dir[c.name] = c.file
	}
}

// inode is a file's contents, apart from its name.
type inode struct {
	data   []byte // what programs read
	synced []byte // what is certain to survive a power cut
	// same is the length of the front part in which both are known to be
	// equal. Everything after it is at risk.
	same int
}

func (f *inode) truncate(size int) {
	f.data = f.data[:size]
	f.same = min(f.same, size)
}

func (f *inode) sync() {
	f.synced = append(f.synced[:f.same], f.data[f.same:]...)
	f.same = len(f.data)
}

func (f *inode) losePower(rand func(n int) int) {
	before, after := f.synced[f.same:], f.data[f.same:]
	if len(before) == 0 && len(after) == 0 {
		return
	}
	var left []byte
	switch rand(4) {
	case 0:
		left = before
	case 1:
		left = after
	case 2:
		left = after[:rand(len(after)+1)]
	case 3:
		left = damage(rand, before, after, f.same)
	}
	f.data = append(f.data[:f.same], left...)
	f.synced = append(f.synced[:f.same], f.data[f.same:]...)
	f.same = len(f.data)
}

// damage returns a mix of what a file held before and after an unsynced write.
// Both start at the given offset of the file, which decides where the sector
// boundaries are.
func damage(rand func(n int) int, before, after []byte, offset int) []byte {
	left := slices.Clone(after)
	for start := 0; start < len(left); {
		end := min(len(left), start+sectorSize-(offset+start)%sectorSize)
		sector := left[start:end]
		switch rand(4) {
		case 0: // the sector was written
		case 1:
			clear(sector)
		case 2:
			for i := range sector {
				sector[i] = byte(rand(256))
			}
		case 3: // the sector was not written
			clear(sector)
			if start < len(before) {
				copy(sector, before[start:])
			}
		}
		start = end
	}
	return left
}

// handle is an open file.
type handle struct {
	disk   *Disk
	file   *inode
	boot   int
	closed bool
}

func (h *handle) check() error {
	switch {
	case h.disk.crashed || h.boot != h.disk.boot:
		return ErrCrashed
	case h.closed:
		return fs.ErrClosed
	}
	return nil
}

func (h *handle) Write(p []byte) (int, error) {
	if err := h.check(); err != nil {
		return 0, err
	}
	if h.disk.countdown == 1 {
		// The process may die when only the front has been copied.
		p = p[:h.disk.rand(len(p)+1)]
	}
	h.file.data = append(h.file.data, p...)
	if h.disk.crashNow() {
		return 0, ErrCrashed
	}
	return len(p), nil
}

func (h *handle) Sync() error {
	if err := h.check(); err != nil {
		return err
	}
	if h.disk.crashNow() {
		return ErrCrashed
	}
	if !h.disk.ignoreSync {
		h.file.sync()
	}
	return nil
}

func (h *handle) Close() error {
	if err := h.check(); err != nil {
		return err
	}
	h.closed = true
	return nil
}
