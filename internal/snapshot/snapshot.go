// Package snapshot stores copies of the whole database state on disk.
//
// A log that only grows would fill the disk, and a restart would have to apply
// every change ever made. So a node now and then saves its complete state as of
// some entry, and the log up to that entry can go.
//
// # File format
//
// A snapshot is one file called snap-<index>-<term>.snap. Both numbers have 16
// hexadecimal digits and name the last entry that the snapshot contains. All
// numbers in the file are little-endian:
//
//	 0  magic     8 bytes  "SPLITSNP"
//	 8  version   uint32   1
//	12  index     uint64
//	20  term      uint64
//	28  length    uint64   bytes of data
//	36  data
//	    checksum  uint32   CRC-32C of everything before it
//
// # Crashes
//
// Save writes to a temporary name, syncs the file, renames it and syncs the
// directory. A file with a snapshot's name is therefore always complete, and a
// crash cannot be the reason for damage in it. Older snapshots are removed only
// after all that, so there is a complete one at any moment.
//
// Damage in the newest snapshot is an error that a person has to look at. An
// older snapshot would be no replacement: the entries between the two may be
// gone from the log already, and a node that carried on without them would give
// wrong answers.
package snapshot

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"strings"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

const (
	magic        = "SPLITSNP"
	version      = 1
	headerSize   = 36
	checksumSize = 4

	filePrefix = "snap-"
	fileSuffix = ".snap"
	tempSuffix = ".tmp"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// ErrCorrupt means that a snapshot on disk is damaged.
var ErrCorrupt = errors.New("snapshot: file is damaged")

// Store keeps the newest snapshot in a directory. The directory may hold other
// files, such as the log. A Store is not safe for concurrent use.
type Store struct {
	fs wal.FS
	// newest is the file name of the newest snapshot, or empty.
	newest string
	// err is the first failed disk operation. After a failed sync nobody
	// knows what the disk holds, so a Store refuses all work from then on, as
	// a wal.WAL does.
	err error
}

// Open looks for snapshots in fs and removes what a crash left unfinished.
func Open(fs wal.FS) (*Store, error) {
	names, err := fs.List()
	if err != nil {
		return nil, err
	}
	s := &Store{fs: fs}
	for _, name := range names {
		if strings.HasPrefix(name, filePrefix) && strings.HasSuffix(name, tempSuffix) {
			if err := fs.Remove(name); err != nil {
				return nil, err
			}
		} else if isSnapshot(name) {
			// The numbers have a fixed width, so the last name is the newest.
			s.newest = name
		}
	}
	// The last process may have died after a rename and before it synced the
	// directory. The caller is about to rely on the file that we found, so its
	// name must be safe.
	if err := fs.SyncDir(); err != nil {
		return nil, err
	}
	return s, nil
}

// Load returns the newest snapshot, or false if there is none. If the file is
// damaged, the error wraps ErrCorrupt and names it.
func (s *Store) Load() (raft.Snapshot, bool, error) {
	if s.err != nil {
		return raft.Snapshot{}, false, s.err
	}
	if s.newest == "" {
		return raft.Snapshot{}, false, nil
	}
	b, err := s.fs.ReadFile(s.newest)
	if err != nil {
		return raft.Snapshot{}, false, err
	}
	snap, err := decode(b)
	if err == nil && fileName(snap) != s.newest {
		err = fmt.Errorf("%w: it holds the snapshot of entry %d, term %d", ErrCorrupt, snap.Index, snap.Term)
	}
	if err != nil {
		return raft.Snapshot{}, false, fmt.Errorf("%s: %w", s.newest, err)
	}
	return snap, true, nil
}

// Save stores a snapshot and removes older ones. When it returns nil, the
// snapshot would survive a crash, and the log up to it may be discarded.
//
// After a failed disk operation the store is unusable: this call and every
// later one return the same error, and the caller must stop the node.
func (s *Store) Save(snap raft.Snapshot) error {
	if s.err != nil {
		return s.err
	}
	name := fileName(snap)
	if name < s.newest {
		return fmt.Errorf("snapshot: %s is older than %s", name, s.newest)
	}
	if err := s.save(name, snap); err != nil {
		s.err = fmt.Errorf("snapshot: the store cannot be used after a failed disk operation: %w", err)
		return s.err
	}
	return nil
}

func (s *Store) save(name string, snap raft.Snapshot) error {
	tmp := strings.TrimSuffix(name, fileSuffix) + tempSuffix
	f, err := s.fs.Create(tmp)
	if err != nil {
		return err
	}
	if err := write(f, snap); err != nil {
		f.Close()
		return err
	}
	// Windows refuses to rename a file that is open.
	if err := f.Close(); err != nil {
		return err
	}
	if err := s.fs.Rename(tmp, name); err != nil {
		return err
	}
	if err := s.fs.SyncDir(); err != nil {
		return err
	}
	s.newest = name

	names, err := s.fs.List()
	if err != nil {
		return err
	}
	for _, old := range names {
		if isSnapshot(old) && old < name {
			// If a crash undoes this, the next Save removes the file again.
			if err := s.fs.Remove(old); err != nil {
				return err
			}
		}
	}
	return nil
}

// write writes and syncs a snapshot. The data can be large, so it goes to the
// file directly and not through a second copy in memory.
func write(f wal.File, snap raft.Snapshot) error {
	b := make([]byte, 0, headerSize)
	b = append(b, magic...)
	b = binary.LittleEndian.AppendUint32(b, version)
	b = binary.LittleEndian.AppendUint64(b, snap.Index)
	b = binary.LittleEndian.AppendUint64(b, snap.Term)
	b = binary.LittleEndian.AppendUint64(b, uint64(len(snap.Data)))
	crc := crc32.Update(crc32.Checksum(b, castagnoli), castagnoli, snap.Data)
	for _, part := range [][]byte{b, snap.Data, binary.LittleEndian.AppendUint32(nil, crc)} {
		if _, err := f.Write(part); err != nil {
			return err
		}
	}
	return f.Sync()
}

func decode(b []byte) (raft.Snapshot, error) {
	if len(b) < headerSize+checksumSize {
		return raft.Snapshot{}, fmt.Errorf("%w: it has only %d bytes", ErrCorrupt, len(b))
	}
	body, sum := b[:len(b)-checksumSize], b[len(b)-checksumSize:]
	if string(b[:8]) != magic || binary.LittleEndian.Uint32(sum) != crc32.Checksum(body, castagnoli) {
		return raft.Snapshot{}, fmt.Errorf("%w: the checksum does not match", ErrCorrupt)
	}
	if v := binary.LittleEndian.Uint32(b[8:]); v != version {
		return raft.Snapshot{}, fmt.Errorf("snapshot: format version %d is not supported", v)
	}
	data := body[headerSize:]
	if n := binary.LittleEndian.Uint64(b[28:]); n != uint64(len(data)) {
		return raft.Snapshot{}, fmt.Errorf("%w: it has %d bytes of data instead of %d", ErrCorrupt, len(data), n)
	}
	return raft.Snapshot{
		Index: binary.LittleEndian.Uint64(b[12:]),
		Term:  binary.LittleEndian.Uint64(b[20:]),
		// Without the limit on the capacity, an append to Data would write
		// into the checksum. That is harmless today and surprising tomorrow.
		Data: data[:len(data):len(data)],
	}, nil
}

func fileName(snap raft.Snapshot) string {
	return fmt.Sprintf("%s%016x-%016x%s", filePrefix, snap.Index, snap.Term, fileSuffix)
}

// isSnapshot reports whether Save could have written a file with this name.
func isSnapshot(name string) bool {
	var snap raft.Snapshot
	if n, err := fmt.Sscanf(name, filePrefix+"%016x-%016x"+fileSuffix, &snap.Index, &snap.Term); n != 2 || err != nil {
		return false
	}
	return fileName(snap) == name
}
