package kv

import (
	"bytes"
	"testing"
)

// client issues commands under a session, the way a real client would.
type client struct {
	session, seq uint64
}

func (c *client) next(cmd Command) Command {
	c.seq++
	cmd.Session, cmd.Seq = c.session, c.seq
	return cmd
}

func TestRetriedWriteIsAppliedOnce(t *testing.T) {
	m := New()
	a := client{session: m.Apply(1, Command{Op: OpOpenSession}.Encode()).Session}
	create := a.next(cas("k", Value{}, "mine")).Encode()

	if got := m.Apply(2, create); got.Status != OK {
		t.Fatalf("first attempt: %+v", got)
	}
	// Someone else changes the key before the retry arrives.
	m.Apply(3, put("k", "theirs").Encode())
	if got := m.Apply(4, create); got.Status != OK {
		t.Fatalf("the retry must get the first answer, got %+v", got)
	}
	if got := m.Get("k"); got != Some("theirs") {
		t.Fatalf("the retry was applied again: key holds %+v", got)
	}
}

func TestSessionRules(t *testing.T) {
	m := New()
	id := m.Apply(1, Command{Op: OpOpenSession}.Encode()).Session
	send := func(session, seq uint64, v string) Status {
		c := put("k", v)
		c.Session, c.Seq = session, seq
		return m.Apply(9, c.Encode()).Status
	}
	for _, tc := range []struct {
		name         string
		session, seq uint64
		value        string
		want         Status
		after        string
	}{
		{"first write", id, 1, "a", OK, "a"},
		{"skipping a number is fine", id, 5, "b", OK, "b"},
		{"late copy of an old write", id, 1, "a", Superseded, "b"},
		{"unknown session", 777, 1, "c", SessionExpired, "b"},
		{"no session", 0, 0, "d", OK, "d"},
	} {
		if got := send(tc.session, tc.seq, tc.value); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
		if got := m.Get("k"); got != Some(tc.after) {
			t.Errorf("%s: key holds %+v, want %q", tc.name, got, tc.after)
		}
	}
}

func TestSessionsSurviveASnapshot(t *testing.T) {
	a := New()
	c := client{session: a.Apply(1, Command{Op: OpOpenSession}.Encode()).Session}
	write := c.next(cas("k", Some("x"), "y")).Encode() // fails: the key is missing
	first := a.Apply(2, write)
	a.Apply(3, put("k", "x").Encode())

	b := New()
	if err := b.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if got := b.Apply(4, write); got != first {
		t.Fatalf("after a restore the retry returned %+v, want the first answer %+v", got, first)
	}
	if b.Get("k") != Some("x") {
		t.Fatal("after a restore the retry was applied again")
	}
}

func TestOldestSessionIsForgottenFirst(t *testing.T) {
	m := newMachine(2)
	open := func(index uint64) uint64 { return m.Apply(index, Command{Op: OpOpenSession}.Encode()).Session }
	a, b := client{session: open(1)}, client{session: open(2)}
	m.Apply(3, a.next(put("k", "a")).Encode()) // now b is the least recently used
	open(4)

	// A restored copy must forget the same client next.
	n := newMachine(2)
	if err := n.Restore(m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	for _, x := range []*Machine{m, n} {
		if got := x.Apply(5, b.next(put("k", "b")).Encode()); got.Status != SessionExpired {
			t.Errorf("forgotten client got %v, want session expired", got.Status)
		}
		c := a
		if got := x.Apply(6, c.next(put("k", "a2")).Encode()); got.Status != OK {
			t.Errorf("remembered client got %v, want ok", got.Status)
		}
	}
	if !bytes.Equal(m.Snapshot(), n.Snapshot()) {
		t.Error("the restored copy drifted from the original")
	}
}

// A new session has seen nothing, which it stores as sequence number zero. A
// write with that number would look like a retry of a write that never was.
func TestSequenceNumbersStartAtOne(t *testing.T) {
	m := New()
	id := m.Apply(1, Command{Op: OpOpenSession}.Encode()).Session
	c := put("k", "v")
	c.Session = id
	if c.Validate() == nil {
		t.Error("a write with sequence number zero is allowed")
	}
	if got := m.Apply(2, c.Encode()); got.Status == OK && m.Get("k") != Some("v") {
		t.Error("a write was confirmed and not applied")
	}
}
