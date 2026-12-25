package wire

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestReaderReadsWhatWasWritten(t *testing.T) {
	b := []byte{7}
	b = binary.AppendUvarint(b, 1<<50)
	b = AppendBytes(b, "key")
	b = AppendBytes(b, []byte{1, 2})
	b = AppendBytes(b, "")
	r := NewReader(b)
	if r.Byte() != 7 || r.Uvarint() != 1<<50 || r.String() != "key" || string(r.Bytes()) != "\x01\x02" || r.Bytes() != nil {
		t.Fatal("fields do not match")
	}
	if r.End(); r.Err() != nil {
		t.Fatal(r.Err())
	}
}

func TestReaderStopsAtTheFirstError(t *testing.T) {
	for name, read := range map[string]func(*Reader){
		"empty byte":        func(r *Reader) { r.Byte(); r.Byte(); r.Byte() },
		"unfinished number": func(r *Reader) { r.Byte(); r.Uvarint() },
		"length too large":  func(r *Reader) { _ = r.String() },
		"count too large":   func(r *Reader) { r.Count(2) },
		"left over":         func(r *Reader) { r.Byte(); r.End() },
	} {
		r := NewReader([]byte{3, 0xff})
		read(r)
		if !errors.Is(r.Err(), ErrCorrupt) {
			t.Errorf("%s: err = %v", name, r.Err())
		}
		if r.Byte() != 0 || r.Uvarint() != 0 || r.String() != "" {
			t.Errorf("%s: reads after an error must return zero values", name)
		}
	}
}
