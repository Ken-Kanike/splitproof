package wal

import (
	"errors"
	"fmt"
	"slices"
)

// firstSeq is the sequence number of a new log's first segment.
const firstSeq = 1

// segment is a segment file that was read into memory for recovery.
type segment struct {
	header
	name string
	data []byte
	// last says that no other segment follows. Only here can a crash have cut
	// a write short.
	last bool
}

// Open recovers the log that is stored in fs, or starts a new one. It returns
// an error that wraps ErrCorrupt if the log is damaged; see the package comment
// for what counts as damage.
//
// Everything in the returned State is safe on disk.
func Open(fs FS, opts Options) (*WAL, State, error) {
	w := &WAL{fs: fs, limit: opts.SegmentBytes}
	if w.limit <= 0 {
		w.limit = defaultSegmentBytes
	}
	st, err := w.recover()
	if err != nil {
		if w.file != nil {
			w.file.Close()
		}
		return nil, State{}, err
	}
	return w, st, nil
}

func (w *WAL) recover() (State, error) {
	seqs, err := w.listSegments()
	if err != nil {
		return State{}, err
	}
	segs, torn, err := w.readSegments(seqs)
	if err != nil {
		return State{}, err
	}

	if len(segs) == 0 {
		// Either the directory has no log, or its first segment never got as
		// far as a complete header.
		w.oldest = firstSeq
		if err := w.startSegment(header{seq: firstSeq, checkpoint: true}); err != nil {
			return State{}, fmt.Errorf("wal: start a new log: %w", err)
		}
		return State{Torn: torn}, nil
	}

	st := State{Torn: torn}
	var end int
	for i := range segs {
		if end, err = w.replay(&segs[i], &st); err != nil {
			return State{}, err
		}
		segs[i].data = nil // the entries were copied out of it
	}
	oldest, newest := segs[0], segs[len(segs)-1]

	// What we read may still be only in the operating system's memory: the
	// last process may have died between a write and its Sync, or between a
	// rename and SyncDir. The caller will act on this state, so it has to be
	// safe first. If a torn record is cut off here, this syncs the cut as well.
	if w.file, err = w.fs.OpenAppend(newest.name, int64(end)); err != nil {
		return State{}, err
	}
	if err := w.file.Sync(); err != nil {
		return State{}, err
	}
	if !newest.last {
		// The segment after this one has no usable header.
		if err := w.fs.Remove(segmentName(newest.seq + 1)); err != nil {
			return State{}, err
		}
	}
	if err := w.fs.SyncDir(); err != nil {
		return State{}, err
	}
	// The checkpoint's name is safe now, so the log it replaced can go.
	for _, seq := range seqs {
		if seq >= oldest.seq {
			break
		}
		if err := w.fs.Remove(segmentName(seq)); err != nil {
			return State{}, err
		}
	}
	w.seq, w.oldest, w.size = newest.seq, oldest.seq, int64(end)
	return st, nil
}

// listSegments returns the sequence numbers of all segments, oldest first. It
// removes temporary files: whatever they were meant to become, it was never
// finished.
func (w *WAL) listSegments() ([]uint64, error) {
	names, err := w.fs.List()
	if err != nil {
		return nil, err
	}
	var seqs []uint64
	for _, name := range names {
		if isTemp(name) {
			if err := w.fs.Remove(name); err != nil {
				return nil, err
			}
		} else if seq, ok := parseSegmentName(name); ok {
			// The number has a fixed width, so names sort like numbers.
			seqs = append(seqs, seq)
		}
	}
	return seqs, nil
}

// readSegments reads the segments that recovery needs: from the newest one back
// to the newest checkpoint. It returns them oldest first. If the last segment
// was never completely created, it is left out, and torn is its size.
func (w *WAL) readSegments(seqs []uint64) (segs []segment, torn int, err error) {
	for i := len(seqs) - 1; i >= 0; i-- {
		s := segment{name: segmentName(seqs[i]), last: i == len(seqs)-1}
		if s.data, err = w.fs.ReadFile(s.name); err != nil {
			return nil, 0, err
		}
		s.header, err = parseHeader(s.data)
		if errors.Is(err, errBadHeader) && s.last && noRecordFrom(s.data, seqs[i], 0) {
			// A crash cut the creation of this segment short. No record can
			// be missing, because the first one is only written after the
			// header is safe. The log before it must be there, though, unless
			// this is the first segment that the log ever had.
			if len(seqs) > 1 || seqs[i] == firstSeq {
				torn = len(s.data)
				continue
			}
		}
		if errors.Is(err, errBadHeader) {
			return nil, 0, corrupt(s.name, 0, err)
		}
		if err != nil {
			// The header is intact, but a different version wrote it.
			return nil, 0, fmt.Errorf("wal: %s: %w", s.name, err)
		}
		if s.seq != seqs[i] {
			return nil, 0, corrupt(s.name, 0, fmt.Errorf("the header belongs to segment %d", s.seq))
		}
		if !s.last && seqs[i+1] != s.seq+1 {
			return nil, 0, corrupt(segmentName(s.seq+1), 0, errors.New("the segment is missing"))
		}
		segs = append(segs, s)
		if s.checkpoint {
			// Older segments only matter to a crash that interrupted Reset.
			slices.Reverse(segs)
			return segs, torn, nil
		}
	}
	if len(segs) > 0 {
		return nil, 0, corrupt(segs[len(segs)-1].name, 0, errors.New("no checkpoint comes before this segment"))
	}
	return nil, torn, nil
}

// replay applies the records of one segment to st. It returns the offset at
// which the next record belongs.
func (w *WAL) replay(s *segment, st *State) (int, error) {
	if s.body > uint64(len(s.data)-headerSize) {
		return 0, corrupt(s.name, len(s.data), errors.New("the checkpoint is incomplete"))
	}
	bodyEnd := headerSize + int(s.body)
	off := headerSize
	for off < len(s.data) {
		recordType, payload, ok := parseRecord(s.data, s.seq, off)
		if !ok {
			if s.last && off >= bodyEnd && noRecordFrom(s.data, s.seq, off+1) {
				st.Torn = len(s.data) - off
				return off, nil
			}
			return 0, corrupt(s.name, off, errors.New("damaged record"))
		}
		var err error
		if off == headerSize && s.body > 0 {
			err = w.replayCheckpoint(recordType, payload, st)
		} else {
			err = w.replayBatch(recordType, payload, st)
		}
		if err != nil {
			return 0, corrupt(s.name, off, err)
		}
		off += recordHead + len(payload) + recordTail
	}
	return off, nil
}

func (w *WAL) replayCheckpoint(recordType byte, payload []byte, st *State) error {
	if recordType != typeCheckpoint {
		return errPayload
	}
	base, hs, err := decodeCheckpoint(payload)
	if err != nil {
		return err
	}
	st.Base, st.HardState = base, hs
	w.log = outline{base: base, term: hs.Term, last: base.Index}
	return nil
}

func (w *WAL) replayBatch(recordType byte, payload []byte, st *State) error {
	if recordType != typeBatch {
		return errPayload
	}
	hs, entries, err := decodeBatch(payload)
	if err != nil {
		return err
	}
	if err := w.log.check(hs, entries); err != nil {
		return err
	}
	w.log.apply(hs, entries)
	if hs != nil {
		st.HardState = *hs
	}
	if len(entries) > 0 {
		keep := entries[0].Index - st.Base.Index - 1
		st.Entries = append(st.Entries[:keep], entries...)
	}
	return nil
}

func corrupt(name string, offset int, reason error) error {
	return fmt.Errorf("%w: %s at offset %d: %w", ErrCorrupt, name, offset, reason)
}
