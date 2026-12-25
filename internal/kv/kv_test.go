package kv

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
)

func put(k, v string) Command { return Command{Op: OpPut, Key: k, Value: v} }
func del(k string) Command    { return Command{Op: OpDelete, Key: k} }
func cas(k string, expect Value, v string) Command {
	return Command{Op: OpCompareAndSwap, Key: k, Expect: expect, Value: v}
}

func TestCommands(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup []Command
		cmd   Command
		want  Result
		after Value
	}{
		{"put a new key", nil, put("k", "1"), Result{}, Some("1")},
		{"replace a key", []Command{put("k", "1")}, put("k", "2"), Result{}, Some("2")},
		{"an empty value still exists", nil, put("k", ""), Result{}, Some("")},
		{"delete", []Command{put("k", "1")}, del("k"), Result{}, Value{}},
		{"delete a missing key", nil, del("k"), Result{}, Value{}},
		{"swap when it matches", []Command{put("k", "1")}, cas("k", Some("1"), "2"), Result{}, Some("2")},
		{"no swap when it differs", []Command{put("k", "1")}, cas("k", Some("9"), "2"), Result{Status: Mismatch, Current: Some("1")}, Some("1")},
		{"create only if missing", nil, cas("k", Value{}, "1"), Result{}, Some("1")},
		{"create fails if present", []Command{put("k", "1")}, cas("k", Value{}, "2"), Result{Status: Mismatch, Current: Some("1")}, Some("1")},
		{"missing is not empty", nil, cas("k", Some(""), "1"), Result{Status: Mismatch}, Value{}},
	} {
		m := New()
		for _, c := range tc.setup {
			m.Apply(1, c.Encode())
		}
		if got := m.Apply(1, tc.cmd.Encode()); got != tc.want {
			t.Errorf("%s: result %+v, want %+v", tc.name, got, tc.want)
		}
		if got := m.Get("k"); got != tc.after {
			t.Errorf("%s: key holds %+v, want %+v", tc.name, got, tc.after)
		}
	}
}

func TestCommandRoundTrip(t *testing.T) {
	for _, want := range []Command{put("k", "v"), put("k", ""), del("k"), cas("k", Value{}, "1"), cas("k", Some(""), "1"), cas("k", Some("\x00é"), "1")} {
		got, err := DecodeCommand(want.Encode())
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, %v; want %+v", got, err, want)
		}
	}
}

func TestValidate(t *testing.T) {
	for _, tc := range []struct {
		cmd  Command
		want string
	}{
		{put("", "v"), "must not be empty"},
		{put(strings.Repeat("k", MaxKeyBytes+1), "v"), "key is longer"},
		{put("k", strings.Repeat("v", MaxValueBytes+1)), "value is longer"},
		{Command{Op: 99, Key: "k"}, "unknown operation"},
	} {
		if err := tc.cmd.Validate(); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("err = %v, want it to mention %q", err, tc.want)
		}
	}
}

func TestGarbageChangesNothing(t *testing.T) {
	m := New()
	m.Apply(1, put("k", "1").Encode())
	before := m.Snapshot()
	for _, b := range [][]byte{nil, {0}, {1, 1}, append(put("k", "2").Encode(), 0)} {
		if got := m.Apply(1, b); got.Status != Invalid {
			t.Errorf("Apply(%v) = %+v, want invalid", b, got)
		}
	}
	if !bytes.Equal(before, m.Snapshot()) {
		t.Error("garbage changed the state")
	}
}

func TestSnapshotDependsOnlyOnTheState(t *testing.T) {
	a, b := New(), New()
	for _, k := range []string{"x", "y", "z"} {
		a.Apply(1, put(k, k).Encode())
	}
	for _, k := range []string{"z", "gone", "y", "x"} {
		b.Apply(1, put(k, k).Encode())
	}
	b.Apply(1, del("gone").Encode())
	if !bytes.Equal(a.Snapshot(), b.Snapshot()) {
		t.Fatal("equal states gave different snapshots")
	}
	c := New()
	c.Apply(1, put("old", "1").Encode())
	if err := c.Restore(a.Snapshot()); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(a.Snapshot(), c.Snapshot()) {
		t.Fatal("restoring did not give back the same state")
	}
}

func TestBadSnapshotIsRefused(t *testing.T) {
	m := New()
	m.Apply(1, put("k", "1").Encode())
	good := m.Snapshot()
	for n := range good {
		if err := m.Restore(good[:n]); err == nil {
			t.Errorf("accepted a snapshot cut to %d of %d bytes", n, len(good))
		}
	}
	if err := m.Restore([]byte{9}); err == nil {
		t.Error("accepted an unknown version")
	}
	if m.Get("k") != Some("1") {
		t.Error("a refused snapshot changed the state")
	}
}

func FuzzRestore(f *testing.F) {
	m := New()
	m.Apply(1, put("k", "1").Encode())
	f.Add(m.Snapshot())
	f.Fuzz(func(t *testing.T, b []byte) {
		m := New()
		if m.Restore(b) != nil {
			return
		}
		again := New()
		if err := again.Restore(m.Snapshot()); err != nil {
			t.Fatal(err)
		}
	})
}
