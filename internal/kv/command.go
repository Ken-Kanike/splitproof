// Package kv is the key-value state machine that every server runs. Given the
// same commands in the same order, every copy ends in the same state.
package kv

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/Ken-Kanike/splitproof/internal/wire"
)

// Limits on what one command may carry. They keep log entries, and therefore
// messages and snapshots, to a predictable size.
const (
	MaxKeyBytes   = 1 << 10
	MaxValueBytes = 1 << 20
)

// Op is what a command does.
type Op uint8

const (
	OpPut Op = iota + 1
	OpDelete
	OpCompareAndSwap
	// OpOpenSession registers a client that wants to retry writes safely.
	OpOpenSession
	maxOp = OpOpenSession
)

func (o Op) String() string {
	switch o {
	case OpPut:
		return "put"
	case OpDelete:
		return "delete"
	case OpCompareAndSwap:
		return "cas"
	case OpOpenSession:
		return "session"
	}
	return fmt.Sprintf("op(%d)", uint8(o))
}

// Value is the content of a key. Exists is false when the key is not there,
// which is different from an empty string.
type Value struct {
	Exists bool
	Data   string
}

// Some returns the value of a key that exists.
func Some(data string) Value { return Value{Exists: true, Data: data} }

// Command is a change to the store. Reads are not commands: they do not go
// through the log.
type Command struct {
	Op    Op
	Key   string
	Value string
	// Expect is what a compare-and-swap requires the key to hold.
	Expect Value

	// Session and Seq identify a write so that a retry is applied only once.
	// A client sends one write at a time and gives each a higher Seq than the
	// last, starting at 1. Session zero means the write is not protected.
	Session uint64
	Seq     uint64
}

// Validate checks a command before it is proposed.
func (c Command) Validate() error {
	switch {
	case c.Op == 0 || c.Op > maxOp:
		return errors.New("unknown operation")
	case c.Op == OpOpenSession:
		return nil
	case c.Key == "":
		return errors.New("key must not be empty")
	case c.Session != 0 && c.Seq == 0:
		// A new session has seen nothing, which it stores as zero. A write with
		// that number would pass for a retry: it would be confirmed and never
		// applied.
		return errors.New("a write in a session must have a sequence number of at least 1")
	case len(c.Key) > MaxKeyBytes:
		return fmt.Errorf("key is longer than %d bytes", MaxKeyBytes)
	case len(c.Value) > MaxValueBytes || len(c.Expect.Data) > MaxValueBytes:
		return fmt.Errorf("value is longer than %d bytes", MaxValueBytes)
	}
	return nil
}

// Encode returns the command as bytes for a log entry.
func (c Command) Encode() []byte {
	b := []byte{byte(c.Op)}
	b = binary.AppendUvarint(b, c.Session)
	b = binary.AppendUvarint(b, c.Seq)
	b = wire.AppendBytes(b, c.Key)
	b = wire.AppendBytes(b, c.Value)
	return appendValue(b, c.Expect)
}

// DecodeCommand reverses Encode.
func DecodeCommand(b []byte) (Command, error) {
	r := wire.NewReader(b)
	var c Command
	c.Op = Op(r.Byte())
	c.Session = r.Uvarint()
	c.Seq = r.Uvarint()
	c.Key = r.String()
	c.Value = r.String()
	c.Expect = readValue(r)
	r.End()
	if r.Err() != nil {
		return Command{}, r.Err()
	}
	return c, c.Validate()
}

func appendValue(b []byte, v Value) []byte {
	if !v.Exists {
		return append(b, 0)
	}
	return wire.AppendBytes(append(b, 1), v.Data)
}

func readValue(r *wire.Reader) Value {
	switch r.Byte() {
	case 0:
		return Value{}
	case 1:
		return Some(r.String())
	}
	r.Fail()
	return Value{}
}
