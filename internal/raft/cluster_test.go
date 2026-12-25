package raft

import (
	"math/rand"
	"testing"
)

// cluster runs several nodes in lockstep with instant delivery. It is enough
// for rule-by-rule tests; the simulator covers timing and faults.
type cluster struct {
	t     *testing.T
	nodes map[NodeID]*Raft
	ids   []NodeID
	// cut holds the one-way links that lose every message.
	cut map[[2]NodeID]bool
	// filter, when set, decides whether a message is delivered.
	filter func(Message) bool
	// applied collects each node's committed entries in order.
	applied map[NodeID][]Entry
	// installed lists the snapshots each node received.
	installed map[NodeID][]uint64

	reads map[NodeID][]uint64
	lost  map[NodeID][]uint64
	sent  int
}

func newCluster(t *testing.T, n int, edit ...func(*Config)) *cluster {
	t.Helper()
	c := &cluster{t: t, nodes: map[NodeID]*Raft{}, cut: map[[2]NodeID]bool{}, applied: map[NodeID][]Entry{},
		installed: map[NodeID][]uint64{}, reads: map[NodeID][]uint64{}, lost: map[NodeID][]uint64{}}
	for i := 1; i <= n; i++ {
		c.ids = append(c.ids, NodeID(i))
	}
	for _, id := range c.ids {
		cfg := testConfig(id, c.ids...)
		cfg.Rand = rand.New(rand.NewSource(int64(id))).Intn
		for _, f := range edit {
			f(&cfg)
		}
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = r
	}
	return c
}

// settle carries out all pending work until every node is quiet.
func (c *cluster) settle() {
	c.t.Helper()
	for range 10_000 {
		var msgs []Message
		busy := false
		for _, id := range c.ids {
			rd := c.nodes[id].Ready()
			if rd.Empty() {
				continue
			}
			busy = true
			if rd.Snapshot != nil {
				c.installed[id] = append(c.installed[id], rd.Snapshot.Index)
				c.applied[id] = c.applied[id][:0]
			}
			c.applied[id] = append(c.applied[id], rd.Committed...)
			c.reads[id] = append(c.reads[id], rd.Reads...)
			c.lost[id] = append(c.lost[id], rd.LostReads...)
			msgs = append(msgs, rd.Messages...)
			c.nodes[id].Advance()
		}
		if !busy {
			return
		}
		for _, m := range msgs {
			c.sent++
			if c.cut[[2]NodeID{m.From, m.To}] || c.filter != nil && !c.filter(m) {
				continue
			}
			c.nodes[m.To].Step(m)
		}
	}
	c.t.Fatal("cluster never settled")
}

func (c *cluster) tick(n int) {
	c.t.Helper()
	for range n {
		for _, id := range c.ids {
			c.nodes[id].Tick()
		}
		c.settle()
	}
}

// elect makes one node stand for election and requires it to win.
func (c *cluster) elect(id NodeID) *Raft {
	c.t.Helper()
	c.nodes[id].campaign()
	c.settle()
	if c.nodes[id].role != Leader {
		c.t.Fatalf("node %d did not win: %+v", id, c.nodes[id].Status())
	}
	return c.nodes[id]
}

func (c *cluster) isolate(id NodeID) {
	for _, p := range c.ids {
		c.cut[[2]NodeID{id, p}] = true
		c.cut[[2]NodeID{p, id}] = true
	}
}

func (c *cluster) heal() { c.cut = map[[2]NodeID]bool{} }

func (c *cluster) leaders() []NodeID {
	var ids []NodeID
	for _, id := range c.ids {
		if c.nodes[id].role == Leader {
			ids = append(ids, id)
		}
	}
	return ids
}

// drain returns the messages a lone node wants to send.
func drain(r *Raft) []Message {
	var out []Message
	for {
		rd := r.Ready()
		if rd.Empty() {
			return out
		}
		out = append(out, rd.Messages...)
		r.Advance()
	}
}
