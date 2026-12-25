// Package wal is the write-ahead log: the file that lets a node keep its
// promises across a power cut.
//
// A Raft node promises things to others ("I voted for you in term 7", "I have
// entry 41"). It must still know them after a crash, so it writes them here and
// waits for the disk before it sends the message.
//
// # What a crash can do
//
// A successful write only means that the operating system has the bytes in
// memory. They are on the disk once Sync returns. A crash in between can leave
// any part of them behind: nothing, the front, or a file of the right length in
// which some 512-byte sectors are zeros or old rubbish. Names behave the same
// way: a file that was created, renamed or removed is only certain to stay that
// way after SyncDir. Every rule below follows from this.
//
// # Files
//
// The log is a series of segment files called wal-<sequence>.log, where the
// sequence number is 16 hexadecimal digits and grows by one per file. All
// numbers in a file are little-endian. A segment starts with a header:
//
//	 0  magic       8 bytes  "SPLITWAL"
//	 8  version     uint32   1
//	12  flags       uint32   bit 0: this segment is a checkpoint
//	16  sequence    uint64   the same number as in the file name
//	24  body        uint64   bytes of checkpoint that follow the header
//	32  checksum    uint32   CRC-32C of the 32 bytes above
//
// Records follow, one directly after the other:
//
//	0  length       uint32   bytes of payload
//	4  type         uint8    1 = batch, 2 = checkpoint
//	5  payload
//	   checksum     uint32   CRC-32C of sequence, offset, length, type, payload
//
// The checksum also covers the segment's sequence number and the record's
// offset in the file, although neither is stored in the record. A record is
// therefore only valid in the one place it was written to. Without that, a copy
// of a record inside a user's value, or an old disk block that shows up in the
// wrong file, would look like the real thing.
//
// A batch payload is a flag byte (bit 0: a hard state follows), then the hard
// state as two varints if there is one, then entries until the payload ends.
// One call of Save is one record, one write and one Sync. So at any moment at
// most one record is not yet safe, and it is the last one.
//
// # Checkpoints
//
// A checkpoint segment holds the complete state, so nothing older is needed.
// Recovery starts at the newest checkpoint and removes whatever is older. The
// first segment of a new log is a checkpoint of the empty state, with no body.
//
// Reset writes later checkpoints: under a temporary name first, then Sync, then
// rename, then SyncDir. Only then does it remove the older segments, oldest
// first. The rename is what makes this safe. If the replacement were written
// under its real name, a crash halfway would leave a newest checkpoint that is
// incomplete, and recovery could take that for the whole log and lose entries
// that were already on the disk.
//
// The body length in the header covers the records that Reset wrote. They were
// all synced before the file got its name, so damage there is never the result
// of a crash and is always reported.
//
// When a segment has grown past Options.SegmentBytes, the next Save starts a
// new one. The old segment is synced first, and the new one has its header and
// its name synced before any record goes into it.
//
// # Recovery
//
// Open has to tell two things apart. A record that a crash cut short was never
// confirmed to anyone, so it must be dropped quietly, or the node could not
// start after a power cut. A record that was confirmed and is damaged now must
// never be dropped quietly, because the node would forget a promise. The rules:
//
//   - A bad record in the last segment, with no intact record anywhere after
//     it, is a torn write. The file is cut there, and the cut is synced.
//   - A last segment with a bad header and no intact record is a segment whose
//     creation was cut short. It is treated as if it had never been created.
//     This needs an older segment to fall back to. The very first segment is
//     the exception: the log is then new, and nothing can have been promised.
//   - Everything else is ErrCorrupt: a bad record with an intact one after it,
//     bad bytes in an earlier segment or in a checkpoint body, a missing
//     segment, a gap in the entries, or a term that goes backwards.
//
// A range of zeros is a torn write too. No record has type 0, so zeros never
// look like an empty record.
//
// Open syncs what it found before it returns. A process that died between
// writing a record and syncing it leaves a record that can be read but is not
// yet safe, and the node is about to act on it.
//
// # Limits
//
// If a bit flips in the very last record that was synced, the result looks
// exactly like a torn write, and that record is dropped. No format of this kind
// can tell the two apart, because the proof that a record was synced is the
// next record.
//
// A checksum is not a signature. It catches accidents, not somebody who edits
// the files on purpose. A user who could guess the exact offset of a value in
// the file could also hide a valid record in it. The worst result is that a
// torn write is taken for damage, so Open refuses. It never invents data.
package wal

import (
	"errors"
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// FS is the small part of a filesystem that storage needs. All names are plain
// file names inside one directory. The real server passes a directory on disk;
// the simulator passes a disk that it can crash.
type FS interface {
	// List returns the names of all files, sorted.
	List() ([]string, error)
	// ReadFile returns a file's contents. The caller owns the returned slice.
	ReadFile(name string) ([]byte, error)
	// Create opens a new file for writing. It empties the file if it exists.
	Create(name string) (File, error)
	// OpenAppend opens an existing file, cuts it to size bytes, and writes
	// from there on. It fails if the file is shorter than size.
	OpenAppend(name string, size int64) (File, error)
	// Rename gives a file a new name in one step. If a file already has the
	// new name, it is replaced.
	Rename(oldName, newName string) error
	Remove(name string) error
	// SyncDir makes earlier creates, renames and removes survive a crash.
	SyncDir() error
}

// File is a file that is open for writing at its end.
type File interface {
	Write(p []byte) (int, error)
	// Sync returns once everything written so far would survive a crash.
	Sync() error
	Close() error
}

// ErrCorrupt means that the log on disk is damaged in a way that a crash does
// not explain. Data that this node confirmed may be missing, so it must not
// take part in the cluster with this log.
var ErrCorrupt = errors.New("wal: log is damaged")

var errClosed = errors.New("wal: log is closed")

// defaultSegmentBytes keeps the number of files small and still lets
// compaction give disk space back in reasonable steps.
const defaultSegmentBytes = 16 << 20

// keepBuffer is the largest encode buffer that is kept for the next call. One
// huge batch should not hold on to its memory forever.
const keepBuffer = 4 << 20

// Options tune a log. The zero value is a good choice.
type Options struct {
	// SegmentBytes is the size after which a segment is full. Zero means
	// 16 MiB.
	SegmentBytes int64
}

// Position names one entry of the log.
type Position struct{ Index, Term uint64 }

// State is what a log remembers.
type State struct {
	HardState raft.HardState
	// Base is the entry just before the log starts. It is zero until the log
	// is compacted for the first time.
	Base Position
	// Entries are contiguous and start at Base.Index+1.
	Entries []raft.Entry
	// Torn is the number of bytes that were discarded because a crash cut
	// their write short. It is only meant for a log message.
	Torn int
}

// WAL is an open log. It is not safe for concurrent use.
type WAL struct {
	fs    FS
	limit int64

	file   File   // the last segment
	seq    uint64 // its sequence number
	size   int64  // its length, which is where the next record goes
	oldest uint64 // the first segment that is still on disk

	log outline
	buf []byte // reused for encoding

	// err is set by the first filesystem error and never cleared. After a
	// failed Sync the operating system may drop the unsaved data and still
	// report success the next time, so trying again proves nothing. The only
	// safe reaction is to stop and find out at the next start what the disk
	// really holds.
	err error
}

// Save appends a hard state (unless hs is nil) and entries as one record. When
// it returns nil, both would survive a crash. If the first entry is not past
// the end of the log, it replaces that entry and everything after it.
//
// After a filesystem error the log is unusable: this call and every later one
// return that error, and the caller must stop the node. An error about the
// arguments, on the other hand, means that nothing was written.
func (w *WAL) Save(hs *raft.HardState, entries []raft.Entry) error {
	if w.err != nil {
		return w.err
	}
	if hs == nil && len(entries) == 0 {
		return nil
	}
	if err := w.log.check(hs, entries); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	b := beginRecord(w.buf[:0], typeBatch)
	b = appendBatch(b, hs, entries)
	if err := checkPayload(b); err != nil {
		return err
	}
	if w.size > w.limit {
		if err := w.roll(); err != nil {
			return w.fail(err)
		}
	}
	// The record can only be sealed now. Its checksum covers its place, and
	// starting a new segment changes the place.
	b = sealRecord(b, 0, w.seq, w.size)
	w.keep(b)
	if _, err := w.file.Write(b); err != nil {
		return w.fail(err)
	}
	if err := w.file.Sync(); err != nil {
		return w.fail(err)
	}
	w.size += int64(len(b))
	w.log.apply(hs, entries)
	return nil
}

// Reset replaces the whole log with a new one: base, the hard state, and the
// entries that follow base. A crash leaves either the old log or the new one.
//
// The snapshot that covers base must already be safe on disk, because Reset
// throws away the entries that the snapshot replaces. A node calls Reset both
// after it made a snapshot of its own and after it received one from a leader.
//
// Errors work as they do for Save.
func (w *WAL) Reset(base Position, hs raft.HardState, entries []raft.Entry) error {
	if w.err != nil {
		return w.err
	}
	if hs.Term < w.log.term {
		return fmt.Errorf("wal: term goes back from %d to %d", w.log.term, hs.Term)
	}
	next := outline{base: base, term: hs.Term, last: base.Index}
	if err := next.check(nil, entries); err != nil {
		return fmt.Errorf("wal: %w", err)
	}
	seq := w.seq + 1
	b, err := encodeCheckpoint(w.buf, seq, base, hs, entries)
	if err != nil {
		return err
	}
	w.keep(b)
	next.apply(nil, entries)
	if err := w.install(seq, b); err != nil {
		return w.fail(err)
	}
	w.log = next
	return nil
}

// install makes the encoded checkpoint b the new start of the log.
func (w *WAL) install(seq uint64, b []byte) error {
	tmp, name := tempName(seq), segmentName(seq)
	f, err := w.fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	// Windows refuses to rename or remove a file that is open, so both files
	// are closed first.
	if err := f.Close(); err != nil {
		return err
	}
	if err := w.fs.Rename(tmp, name); err != nil {
		return err
	}
	if err := w.fs.SyncDir(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	if w.file, err = w.fs.OpenAppend(name, int64(len(b))); err != nil {
		return err
	}
	// The new checkpoint is safe now, and only now may the old log go. These
	// removals need no SyncDir: if a crash brings a file back, the next Open
	// sees that it is older than the checkpoint and removes it again.
	for old := w.oldest; old < seq; old++ {
		if err := w.fs.Remove(segmentName(old)); err != nil {
			return err
		}
	}
	w.seq, w.oldest, w.size = seq, seq, int64(len(b))
	return nil
}

// roll finishes the current segment and starts the next one.
func (w *WAL) roll() error {
	// Recovery treats any damage before the last segment as corruption. That
	// is only fair if a segment is complete on disk before it has a successor.
	if err := w.file.Sync(); err != nil {
		return err
	}
	if err := w.file.Close(); err != nil {
		return err
	}
	return w.startSegment(header{seq: w.seq + 1})
}

// startSegment creates a segment that has no records yet. It returns once the
// file and its name are both safe, because a record in a file that a crash can
// make disappear is not safe either.
func (w *WAL) startSegment(h header) error {
	f, err := w.fs.Create(segmentName(h.seq))
	if err != nil {
		return err
	}
	w.file = f
	if _, err := f.Write(appendHeader(nil, h)); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := w.fs.SyncDir(); err != nil {
		return err
	}
	w.seq, w.size = h.seq, headerSize
	return nil
}

// Close closes the log's file. Every successful Save is already on disk, so
// there is nothing left to write.
func (w *WAL) Close() error {
	err := w.err
	if w.file != nil {
		if closeErr := w.file.Close(); err == nil {
			err = closeErr
		}
		w.file = nil
	}
	if w.err == nil {
		w.err = errClosed
	}
	return err
}

func (w *WAL) fail(err error) error {
	w.err = fmt.Errorf("wal: the log cannot be used after a failed disk operation: %w", err)
	return w.err
}

func (w *WAL) keep(b []byte) {
	if cap(b) <= keepBuffer {
		w.buf = b
	}
}

// outline is the shape of the log without its data: enough to tell whether a
// record fits. Save and recovery use the same check, so Save can never write a
// log that Open would later refuse.
type outline struct {
	base Position
	term uint64 // the hard state's term
	last uint64 // index of the last entry, or of base if there is none
	// starts holds the first entry of each term. It has one item per
	// election, not one per entry, so it stays small.
	starts []Position
}

func (o *outline) check(hs *raft.HardState, entries []raft.Entry) error {
	if hs != nil && hs.Term < o.term {
		return fmt.Errorf("term goes back from %d to %d", o.term, hs.Term)
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first <= o.base.Index || first > o.last+1 {
		return fmt.Errorf("entry %d does not fit a log that holds %d to %d", first, o.base.Index+1, o.last)
	}
	term := o.termAt(first - 1)
	for i, e := range entries {
		switch {
		case e.Index != first+uint64(i):
			return fmt.Errorf("entry %d follows entry %d", e.Index, first+uint64(i)-1)
		case e.Term < term:
			return fmt.Errorf("entry %d has term %d after term %d", e.Index, e.Term, term)
		case e.Type > raft.EntryNoop:
			return fmt.Errorf("entry %d has unknown type %d", e.Index, e.Type)
		}
		term = e.Term
	}
	return nil
}

// apply records a change that passed check.
func (o *outline) apply(hs *raft.HardState, entries []raft.Entry) {
	if hs != nil {
		o.term = hs.Term
	}
	if len(entries) == 0 {
		return
	}
	first := entries[0].Index
	term := o.termAt(first - 1)
	for len(o.starts) > 0 && o.starts[len(o.starts)-1].Index >= first {
		o.starts = o.starts[:len(o.starts)-1]
	}
	for _, e := range entries {
		if e.Term != term {
			o.starts = append(o.starts, Position{Index: e.Index, Term: e.Term})
			term = e.Term
		}
	}
	o.last = entries[len(entries)-1].Index
}

// termAt returns the term of an entry between base and the last entry. It looks
// from the end, because that is where the log changes.
func (o *outline) termAt(index uint64) uint64 {
	for i := len(o.starts) - 1; i >= 0; i-- {
		if o.starts[i].Index <= index {
			return o.starts[i].Term
		}
	}
	return o.base.Term
}
