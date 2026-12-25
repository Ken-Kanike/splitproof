package kv

import (
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/Ken-Kanike/splitproof/internal/wire"
)

// Status is how applying a command went.
type Status uint8

const (
	// OK means the command took effect.
	OK Status = iota
	// Mismatch means a compare-and-swap found something else and changed
	// nothing.
	Mismatch
	// Invalid means the log entry was not a command. It changes nothing.
	Invalid
	// SessionExpired means the client's session is not known, so it is
	// impossible to tell whether this write was applied before. It was not
	// applied now.
	SessionExpired
	// Superseded means the client has already moved on to a later write.
	Superseded
	maxStatus = Superseded
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case Mismatch:
		return "mismatch"
	case Invalid:
		return "invalid"
	case SessionExpired:
		return "session expired"
	case Superseded:
		return "superseded"
	}
	return fmt.Sprintf("status(%d)", uint8(s))
}

// Result is what applying a command returned.
type Result struct {
	Status Status
	// Current is what the key holds when the status is Mismatch.
	Current Value
	// Session is the new session's ID after OpOpenSession.
	Session uint64
}

// Machine is the state built by applying the log in order. It is not safe for
// concurrent use.
type Machine struct {
	data     map[string]string
	sessions *sessions

	// IgnoreSessions applies every copy of a retried write. It exists to prove
	// that the simulator notices, and must be false everywhere else.
	IgnoreSessions bool
}

// New returns an empty store.
func New() *Machine { return newMachine(MaxSessions) }

func newMachine(maxSessions int) *Machine {
	return &Machine{data: map[string]string{}, sessions: newSessions(maxSessions)}
}

// Apply carries out the log entry at the given index. The outcome depends only on the entry and
// on the entries before it. Clocks, random numbers and map order must never
// play a part, or the servers would drift apart.
func (m *Machine) Apply(index uint64, data []byte) Result {
	c, err := DecodeCommand(data)
	if err != nil {
		// Every server reaches the same verdict, so skipping is safe.
		return Result{Status: Invalid}
	}
	if c.Op == OpOpenSession {
		// Log indexes are never reused, so they make unique session IDs.
		m.sessions.add(&session{id: index})
		return Result{Session: index}
	}
	if c.Session == 0 || m.IgnoreSessions {
		return m.execute(c)
	}
	s := m.sessions.use(c.Session)
	switch {
	case s == nil:
		return Result{Status: SessionExpired}
	case c.Seq < s.seq:
		return Result{Status: Superseded}
	case c.Seq > s.seq:
		s.seq = c.Seq
		s.result = m.execute(c)
	}
	return s.result
}

func (m *Machine) execute(c Command) Result {
	switch c.Op {
	case OpPut:
		m.data[c.Key] = c.Value
	case OpDelete:
		delete(m.data, c.Key)
	case OpCompareAndSwap:
		if current := m.Get(c.Key); current != c.Expect {
			return Result{Status: Mismatch, Current: current}
		}
		m.data[c.Key] = c.Value
	}
	return Result{Status: OK}
}

// Get returns what a key holds.
func (m *Machine) Get(key string) Value {
	data, ok := m.data[key]
	return Value{Exists: ok, Data: data}
}

// Len returns the number of keys.
func (m *Machine) Len() int { return len(m.data) }

// Keys returns every key in sorted order.
func (m *Machine) Keys() []string { return slices.Sorted(maps.Keys(m.data)) }

const snapshotVersion = 1

// Snapshot encodes the whole state. Equal states give equal bytes on every
// server, so snapshots can be compared to find servers that disagree.
func (m *Machine) Snapshot() []byte {
	b := []byte{snapshotVersion}
	b = binary.AppendUvarint(b, uint64(len(m.data)))
	for _, k := range m.Keys() {
		b = wire.AppendBytes(b, k)
		b = wire.AppendBytes(b, m.data[k])
	}
	// A snapshot replaces the log, so it must also carry what the log would
	// have taught a server about which retries to ignore.
	return m.sessions.appendTo(b)
}

// Restore replaces the whole state with a snapshot. On error nothing changes.
func (m *Machine) Restore(b []byte) error {
	r := wire.NewReader(b)
	if v := r.Byte(); v != snapshotVersion && r.Err() == nil {
		return fmt.Errorf("kv: snapshot version %d is not supported", v)
	}
	n := r.Count(2)
	data := make(map[string]string, n)
	for range n {
		k := r.String()
		data[k] = r.String()
	}
	sessions := readSessions(r, m.sessions.max)
	r.End()
	if r.Err() != nil {
		return fmt.Errorf("kv: read snapshot: %w", r.Err())
	}
	if len(data) != n {
		return errors.New("kv: snapshot repeats a key")
	}
	m.data = data
	m.sessions = sessions
	return nil
}
