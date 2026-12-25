package raft

import "testing"

func TestClusterElectsOneLeader(t *testing.T) {
	for _, n := range []int{1, 2, 3, 5} {
		c := newCluster(t, n)
		c.tick(100)
		if got := c.leaders(); len(got) != 1 {
			t.Fatalf("%d nodes: leaders are %v, want exactly one", n, got)
		}
		lead := c.leaders()[0]
		for _, id := range c.ids {
			if c.nodes[id].lead != lead {
				t.Errorf("%d nodes: node %d thinks the leader is %d, want %d", n, id, c.nodes[id].lead, lead)
			}
		}
	}
}

func TestNewLeaderAfterTheOldOneDisappears(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	c.isolate(1)
	c.ids = []NodeID{2, 3}
	c.tick(100)
	if got := c.leaders(); len(got) != 1 {
		t.Fatalf("leaders among the survivors: %v, want exactly one", got)
	}
}

func TestNoLeaderWithoutAMajority(t *testing.T) {
	c := newCluster(t, 5)
	for _, id := range []NodeID{1, 2, 3} {
		c.isolate(id)
	}
	c.tick(200)
	if got := c.leaders(); len(got) != 0 {
		t.Fatalf("leaders %v were elected without a majority", got)
	}
}

func TestVoteRules(t *testing.T) {
	for _, tc := range []struct {
		name        string
		vote        NodeID
		index, term uint64 // the candidate's last entry
		want        bool
	}{
		{"free vote, equal log", None, 2, 2, true},
		{"free vote, better log", None, 1, 3, true},
		{"free vote, shorter log", None, 1, 2, false},
		{"free vote, longer but older log", None, 9, 1, false},
		{"already voted for this candidate", 2, 2, 2, true},
		{"already voted for another", 3, 2, 2, false},
	} {
		cfg := testConfig(1, 1, 2, 3)
		cfg.HardState = HardState{Term: 5, Vote: tc.vote}
		cfg.Entries = entriesOf(1, 2)
		r, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 5, Index: tc.index, LogTerm: tc.term})
		rd := r.Ready()
		if len(rd.Messages) != 1 || rd.Messages[0].Reject == tc.want {
			t.Errorf("%s: answer %+v, want granted=%v", tc.name, rd.Messages, tc.want)
		}
		if tc.want && rd.HardState.Vote != 2 {
			t.Errorf("%s: the vote is not in the state to persist: %+v", tc.name, rd.HardState)
		}
	}
}

func TestAVoteIsPersistedWithTheMessageThatPromisesIt(t *testing.T) {
	r, err := New(testConfig(1, 1, 2, 3))
	if err != nil {
		t.Fatal(err)
	}
	r.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 1})
	rd := r.Ready()
	if !rd.HardStateChanged || rd.HardState != (HardState{Term: 1, Vote: 2}) {
		t.Fatalf("hard state to persist is %+v (changed=%v), want term 1, vote 2", rd.HardState, rd.HardStateChanged)
	}
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResp || rd.Messages[0].Reject {
		t.Fatalf("messages: %+v, want one granted vote", rd.Messages)
	}
}

func TestHigherTermDeposesALeader(t *testing.T) {
	c := newCluster(t, 3)
	r := c.elect(1)
	r.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: r.term + 1})
	if r.role != Follower || r.lead != 2 {
		t.Fatalf("status: %+v, want a follower of node 2", r.Status())
	}
}

func TestDuplicateVotesCountOnce(t *testing.T) {
	r, err := New(testConfig(1, 1, 2, 3, 4, 5))
	if err != nil {
		t.Fatal(err)
	}
	r.campaign()
	drain(r)
	for range 5 {
		r.Step(Message{Type: MsgVoteResp, From: 2, To: 1, Term: 1})
	}
	if r.role != Candidate {
		t.Fatalf("two of five votes made node 1 a %v", r.role)
	}
	r.Step(Message{Type: MsgVoteResp, From: 3, To: 1, Term: 1})
	if r.role != Leader {
		t.Fatalf("three of five votes made node 1 a %v", r.role)
	}
}

func TestMessagesFromStrangersAreIgnored(t *testing.T) {
	r, err := New(testConfig(1, 1, 2, 3))
	if err != nil {
		t.Fatal(err)
	}
	r.Step(Message{Type: MsgHeartbeat, From: 9, To: 1, Term: 7})
	r.Step(Message{Type: MsgHeartbeat, From: 2, To: 3, Term: 7})
	if r.term != 0 {
		t.Fatalf("term became %d because of a message that was not for us", r.term)
	}
}

func TestDeposedLeaderFollowsTheNewOneWhenItReturns(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	c.isolate(1)
	c.tick(100)
	c.heal()
	c.tick(50)
	if got := c.leaders(); len(got) != 1 {
		t.Fatalf("leaders after healing: %v, want exactly one", got)
	}
}
