package raft

import (
	"errors"
	"reflect"
	"testing"

	"github.com/Ken-Kanike/splitproof/internal/wire"
)

func sampleMessages() []Message {
	return []Message{
		{Type: MsgPreVote, From: 1, To: 2, Term: 7, Index: 12, LogTerm: 6},
		{Type: MsgPreVoteResp, From: 2, To: 1, Term: 7},
		{Type: MsgVote, From: 1, To: 2, Term: 7, Index: 12, LogTerm: 6},
		{Type: MsgVoteResp, From: 2, To: 1, Term: 7, Reject: true},
		{Type: MsgApp, From: 1, To: 3, Term: 1 << 40, Index: 9, LogTerm: 2, Commit: 8, Entries: []Entry{
			{Term: 3, Index: 10, Type: EntryNoop},
			{Term: 3, Index: 11, Data: []byte("hello")},
		}},
		{Type: MsgAppResp, From: 3, To: 1, Term: 3, Index: 9, Reject: true, ConflictIndex: 4, ConflictTerm: 2},
		{Type: MsgHeartbeat, From: 1, To: 2, Term: 3, Commit: 11, ReadRound: 300},
		{Type: MsgHeartbeatResp, From: 2, To: 1, Term: 3, ReadRound: 300},
		{Type: MsgSnapshot, From: 1, To: 2, Term: 4, Snapshot: &Snapshot{Index: 90, Term: 3, Data: []byte("state")}},
	}
}

func TestMessageRoundTrip(t *testing.T) {
	var all []byte
	for _, m := range sampleMessages() {
		all = AppendMessage(all, m)
	}
	for _, want := range sampleMessages() {
		got, rest, err := DecodeMessage(all)
		if err != nil {
			t.Fatalf("%v: %v", want.Type, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %+v, want %+v", got, want)
		}
		all = rest
	}
	if len(all) != 0 {
		t.Errorf("%d bytes left over", len(all))
	}
}

func TestSizeIsNeverTooSmall(t *testing.T) {
	const big = 1<<64 - 1
	largest := Message{Type: MsgSnapshot, From: big, To: big, Term: big, Index: big, LogTerm: big, Commit: big,
		Reject: true, ConflictIndex: big, ConflictTerm: big, ReadRound: big,
		Entries:  []Entry{{Term: big, Index: big, Data: make([]byte, 1000)}, {Term: big, Index: big}},
		Snapshot: &Snapshot{Index: big, Term: big, Data: make([]byte, 1000)}}
	for _, m := range append(sampleMessages(), largest) {
		if encoded := len(AppendMessage(nil, m)); m.Size() < encoded {
			t.Errorf("%v: Size is %d, but the encoding has %d bytes", m.Type, m.Size(), encoded)
		}
	}
}

func TestDecodeRejectsTruncatedMessages(t *testing.T) {
	for _, m := range sampleMessages() {
		b := AppendMessage(nil, m)
		for n := range b {
			if _, _, err := DecodeMessage(b[:n]); !errors.Is(err, wire.ErrCorrupt) {
				t.Errorf("%v cut to %d of %d bytes: err = %v", m.Type, n, len(b), err)
			}
		}
	}
}

func FuzzDecodeMessage(f *testing.F) {
	for _, m := range sampleMessages() {
		f.Add(AppendMessage(nil, m))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		m, _, err := DecodeMessage(b)
		if err != nil {
			return
		}
		again, rest, err := DecodeMessage(AppendMessage(nil, m))
		if err != nil || len(rest) != 0 || !reflect.DeepEqual(m, again) {
			t.Fatalf("decoded %+v, but it re-encodes to %+v (rest %d, err %v)", m, again, len(rest), err)
		}
	})
}
