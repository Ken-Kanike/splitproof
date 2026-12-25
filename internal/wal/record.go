package wal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"
	"strings"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

const (
	magic   = "SPLITWAL"
	version = 1

	headerSize     = 36
	flagCheckpoint = 1

	recordHead = 5 // length and type
	recordTail = 4 // checksum

	typeBatch      = 1
	typeCheckpoint = 2

	flagHardState = 1

	// maxPayload bounds one record. A length above it is certainly damaged.
	maxPayload = 256 << 20

	// checkpointChunk is roughly how many bytes of entries Reset puts into one
	// record. A long log must not run into maxPayload.
	checkpointChunk = 1 << 20

	filePrefix = "wal-"
	fileSuffix = ".log"
	tempSuffix = ".tmp"
)

// castagnoli is the polynomial behind CRC-32C. Processors have an instruction
// for it, so checking costs almost nothing next to a disk write.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

func segmentName(seq uint64) string { return fmt.Sprintf("%s%016x%s", filePrefix, seq, fileSuffix) }
func tempName(seq uint64) string    { return fmt.Sprintf("%s%016x%s", filePrefix, seq, tempSuffix) }

func isTemp(name string) bool {
	return strings.HasPrefix(name, filePrefix) && strings.HasSuffix(name, tempSuffix)
}

// parseSegmentName returns the sequence number in a segment's file name. It
// reports false for files that are not segments: the directory is shared with
// snapshots.
func parseSegmentName(name string) (uint64, bool) {
	digits := strings.TrimSuffix(strings.TrimPrefix(name, filePrefix), fileSuffix)
	seq, err := strconv.ParseUint(digits, 16, 64)
	// Comparing with the name we would have written rejects upper case, a
	// missing prefix, and anything else that is only nearly right.
	return seq, err == nil && segmentName(seq) == name
}

type header struct {
	seq        uint64
	checkpoint bool
	// body is how many bytes of records after the header belong to the
	// checkpoint. They were synced before the file got its name.
	body uint64
}

func appendHeader(b []byte, h header) []byte {
	start := len(b)
	var flags uint32
	if h.checkpoint {
		flags |= flagCheckpoint
	}
	b = append(b, magic...)
	b = binary.LittleEndian.AppendUint32(b, version)
	b = binary.LittleEndian.AppendUint32(b, flags)
	b = binary.LittleEndian.AppendUint64(b, h.seq)
	b = binary.LittleEndian.AppendUint64(b, h.body)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b[start:], castagnoli))
}

// errBadHeader means that a header is missing, incomplete or damaged. That is
// the one header problem that a crash can cause.
var errBadHeader = errors.New("damaged segment header")

func parseHeader(b []byte) (header, error) {
	if len(b) < headerSize || string(b[:8]) != magic {
		return header{}, errBadHeader
	}
	if binary.LittleEndian.Uint32(b[32:]) != crc32.Checksum(b[:32], castagnoli) {
		return header{}, errBadHeader
	}
	if v := binary.LittleEndian.Uint32(b[8:]); v != version {
		return header{}, fmt.Errorf("format version %d is not supported", v)
	}
	flags := binary.LittleEndian.Uint32(b[12:])
	if flags&^flagCheckpoint != 0 {
		return header{}, fmt.Errorf("unknown flags %#x", flags)
	}
	return header{
		seq:        binary.LittleEndian.Uint64(b[16:]),
		checkpoint: flags&flagCheckpoint != 0,
		body:       binary.LittleEndian.Uint64(b[24:]),
	}, nil
}

// beginRecord appends the front of a record. The caller appends the payload and
// then calls sealRecord, which fills in the length.
func beginRecord(b []byte, recordType byte) []byte {
	return append(b, 0, 0, 0, 0, recordType)
}

// sealRecord completes the record that begins at b[start:] and reaches to the
// end of b. The record will be at the given offset of segment seq.
func sealRecord(b []byte, start int, seq uint64, offset int64) []byte {
	binary.LittleEndian.PutUint32(b[start:], uint32(len(b)-start-recordHead))
	return binary.LittleEndian.AppendUint32(b, recordChecksum(seq, uint64(offset), b[start:]))
}

// checkPayload reports an error if the unsealed record rec is too long.
func checkPayload(rec []byte) error {
	if n := len(rec) - recordHead; n > maxPayload {
		return fmt.Errorf("wal: a record of %d bytes is over the limit of %d", n, maxPayload)
	}
	return nil
}

// recordChecksum covers the place of a record as well as its bytes.
func recordChecksum(seq, offset uint64, rec []byte) uint32 {
	return crc32.Update(placeChecksum(seq, offset), castagnoli, rec)
}

// placeChecksum is the CRC-32C of the two numbers in little-endian order. It is
// spelled out because handing a small array to the crc32 package would cost an
// allocation per record.
func placeChecksum(seq, offset uint64) uint32 {
	crc := ^uint32(0)
	for _, v := range [2]uint64{seq, offset} {
		for range 8 {
			crc = castagnoli[byte(crc)^byte(v)] ^ crc>>8
			v >>= 8
		}
	}
	return ^crc
}

// recordAt reads the front of a record at b[off:] and returns the record
// without its checksum. It reports false if the type is unknown or if the
// record would not fit into b. It does not look at the checksum.
func recordAt(b []byte, off int) ([]byte, bool) {
	room := len(b) - off - recordHead - recordTail
	if room < 0 {
		return nil, false
	}
	if t := b[off+4]; t != typeBatch && t != typeCheckpoint {
		return nil, false
	}
	length := binary.LittleEndian.Uint32(b[off:])
	if length > maxPayload || uint64(length) > uint64(room) {
		return nil, false
	}
	return b[off : off+recordHead+int(length)], true
}

// parseRecord returns the type and payload of the record at b[off:], or false
// if there is no intact record. A record takes up its payload plus recordHead
// and recordTail bytes.
func parseRecord(b []byte, seq uint64, off int) (recordType byte, payload []byte, ok bool) {
	rec, ok := recordAt(b, off)
	if !ok || recordChecksum(seq, uint64(off), rec) != binary.LittleEndian.Uint32(b[off+len(rec):]) {
		return 0, nil, false
	}
	return rec[4], rec[recordHead:], true
}

func appendBatch(b []byte, hs *raft.HardState, entries []raft.Entry) []byte {
	if hs == nil {
		b = append(b, 0)
	} else {
		b = append(b, flagHardState)
		b = appendHardState(b, *hs)
	}
	for _, e := range entries {
		b = raft.AppendEntry(b, e)
	}
	return b
}

func appendHardState(b []byte, hs raft.HardState) []byte {
	b = binary.AppendUvarint(b, hs.Term)
	return binary.AppendUvarint(b, uint64(hs.Vote))
}

var errPayload = errors.New("a record with a valid checksum makes no sense")

func decodeBatch(p []byte) (hs *raft.HardState, entries []raft.Entry, err error) {
	if len(p) == 0 || p[0]&^flagHardState != 0 {
		return nil, nil, errPayload
	}
	hasHardState := p[0]&flagHardState != 0
	p = p[1:]
	if hasHardState {
		var v [2]uint64
		if p, err = decodeUvarints(p, v[:]); err != nil {
			return nil, nil, err
		}
		hs = &raft.HardState{Term: v[0], Vote: raft.NodeID(v[1])}
	}
	for len(p) > 0 {
		var e raft.Entry
		if e, p, err = raft.DecodeEntry(p); err != nil {
			return nil, nil, errPayload
		}
		entries = append(entries, e)
	}
	return hs, entries, nil
}

// encodeCheckpoint encodes a whole checkpoint segment: the header, one
// checkpoint record with base and hard state, and the entries as batches. It
// overwrites buf, or grows it if it is too small.
func encodeCheckpoint(buf []byte, seq uint64, base Position, hs raft.HardState, entries []raft.Entry) ([]byte, error) {
	// The header holds the length of the body, so it is filled in at the end.
	b := append(buf[:0], make([]byte, headerSize)...)

	b = beginRecord(b, typeCheckpoint)
	b = binary.AppendUvarint(b, base.Index)
	b = binary.AppendUvarint(b, base.Term)
	b = appendHardState(b, hs)
	b = sealRecord(b, headerSize, seq, headerSize)

	for len(entries) > 0 {
		n, bytes := 0, 0
		for n < len(entries) && bytes < checkpointChunk {
			bytes += len(entries[n].Data) + 24
			n++
		}
		start := len(b)
		b = beginRecord(b, typeBatch)
		b = appendBatch(b, nil, entries[:n])
		if err := checkPayload(b[start:]); err != nil {
			return nil, err
		}
		b = sealRecord(b, start, seq, int64(start))
		entries = entries[n:]
	}

	copy(b, appendHeader(nil, header{seq: seq, checkpoint: true, body: uint64(len(b) - headerSize)}))
	return b, nil
}

func decodeCheckpoint(p []byte) (Position, raft.HardState, error) {
	var v [4]uint64
	rest, err := decodeUvarints(p, v[:])
	if err != nil || len(rest) != 0 {
		return Position{}, raft.HardState{}, errPayload
	}
	return Position{Index: v[0], Term: v[1]}, raft.HardState{Term: v[2], Vote: raft.NodeID(v[3])}, nil
}

// decodeUvarints fills v from the front of p and returns the rest of p.
func decodeUvarints(p []byte, v []uint64) ([]byte, error) {
	for i := range v {
		x, n := binary.Uvarint(p)
		if n <= 0 {
			return nil, errPayload
		}
		v[i], p = x, p[n:]
	}
	return p, nil
}
