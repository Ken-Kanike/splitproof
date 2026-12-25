package raft

import (
	"errors"
	"reflect"
	"testing"
)

func TestReadIsConfirmedByAMajority(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		c := newCluster(t, n)
		lead := c.elect(1)
		for id := uint64(1); id <= 3; id++ {
			if err := lead.ReadIndex(id); err != nil {
				t.Fatal(err)
			}
		}
		before := c.sent
		c.settle()
		if got := c.reads[1]; !reflect.DeepEqual(got, []uint64{1, 2, 3}) {
			t.Errorf("%d nodes: confirmed reads %v, want [1 2 3]", n, got)
		}
		// One heartbeat and one answer per follower, however many reads.
		if got, want := c.sent-before, 2*(n-1); got != want {
			t.Errorf("%d nodes: three reads cost %d messages, want %d", n, got, want)
		}
	}
}

func TestFollowerRefusesReads(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	if err := c.nodes[2].ReadIndex(1); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("err = %v, want ErrNotLeader", err)
	}
}

// TestDeposedLeaderDoesNotServeStaleReads is the case ReadIndex exists for: a
// leader that was replaced while cut off, and does not know it.
func TestDeposedLeaderDoesNotServeStaleReads(t *testing.T) {
	c := newCluster(t, 3)
	old := c.elect(1)
	c.isolate(1)
	c.ids = []NodeID{2, 3}
	c.tick(100)
	next := c.nodes[c.leaders()[0]]
	propose(t, next, "newer")
	c.settle()

	c.ids = []NodeID{1, 2, 3}
	if old.role != Leader {
		t.Fatal("test setup: node 1 should still believe it is the leader")
	}
	if err := old.ReadIndex(7); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(c.reads[1]) != 0 {
		t.Fatal("the old leader served a read although a newer leader has committed a write")
	}
	c.tick(20)
	if got := c.lost[1]; !reflect.DeepEqual(got, []uint64{7}) {
		t.Fatalf("lost reads %v, want [7]: the client must be told", got)
	}
}

func TestOldAnswersDoNotConfirmANewRead(t *testing.T) {
	c := newCluster(t, 3)
	lead := c.elect(1)
	var old []Message
	c.filter = func(m Message) bool {
		if m.Type == MsgHeartbeatResp {
			old = append(old, m)
		}
		return true
	}
	c.tick(5)
	c.filter = nil
	if err := lead.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	c.cut[[2]NodeID{2, 1}], c.cut[[2]NodeID{3, 1}] = true, true
	c.settle()
	for _, m := range old {
		lead.Step(m)
	}
	c.settle()
	if len(c.reads[1]) != 0 {
		t.Fatal("answers sent before the read arrived were taken as proof")
	}
	c.heal()
	c.tick(5)
	if len(c.reads[1]) != 1 {
		t.Fatal("the read was not confirmed by a later heartbeat")
	}
}

func TestNewLeaderWaitsForItsOwnEntryBeforeReading(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	propose(t, c.nodes[1], "x")
	c.settle()
	c.isolate(1)
	c.ids = []NodeID{2, 3}
	// Let node 2 win but lose its appends, so its no-op cannot commit.
	c.filter = func(m Message) bool { return m.Type != MsgApp }
	for len(c.leaders()) == 0 {
		c.tick(1)
	}
	lead := c.nodes[c.leaders()[0]]
	if err := lead.ReadIndex(1); err != nil {
		t.Fatal(err)
	}
	c.settle()
	if len(c.reads[lead.id]) != 0 {
		t.Fatal("the new leader answered before it knew what was committed")
	}
	c.filter = nil
	c.tick(5)
	if len(c.reads[lead.id]) != 1 {
		t.Fatal("the read was never confirmed")
	}
}
