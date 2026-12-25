package raft

import (
	"strings"
	"testing"
)

func testConfig(id NodeID, peers ...NodeID) Config {
	return Config{
		ID:                   id,
		Peers:                peers,
		ElectionTicks:        10,
		HeartbeatTicks:       2,
		MaxEntriesPerMessage: 64,
		MaxBytesPerMessage:   1 << 20,
		MaxInflight:          16,
		MaxUncommitted:       1024,
		SnapshotRetryTicks:   20,
		Rand:                 func(n int) int { return int(id) % n },
	}
}

func TestNewRejectsBadConfig(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*Config)
		want string
	}{
		{"zero ID", func(c *Config) { c.ID = None }, "must not be zero"},
		{"not a member", func(c *Config) { c.ID = 9 }, "not in its own peer list"},
		{"duplicate peer", func(c *Config) { c.Peers = []NodeID{1, 2, 2} }, "duplicate"},
		{"election too short", func(c *Config) { c.ElectionTicks = 2 }, "greater than HeartbeatTicks"},
		{"no randomness", func(c *Config) { c.Rand = nil }, "Rand is required"},
		{"no batch limit", func(c *Config) { c.MaxInflight = 0 }, "limits must be positive"},
		{"gap in recovered log", func(c *Config) {
			c.HardState.Term = 1
			c.Entries = []Entry{{Term: 1, Index: 2}}
		}, "has index 2"},
		{"entry from a future term", func(c *Config) { c.Entries = []Entry{{Term: 1, Index: 1}} }, "impossible term"},
	} {
		cfg := testConfig(1, 1, 2, 3)
		tc.edit(&cfg)
		if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want it to mention %q", tc.name, err, tc.want)
		}
	}
}

func TestRestartKeepsTermVoteAndLog(t *testing.T) {
	cfg := testConfig(1, 1, 2, 3)
	cfg.HardState = HardState{Term: 4, Vote: 2}
	cfg.Entries = entriesOf(1, 3, 4)
	r, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	s := r.Status()
	if s.Role != Follower || s.Term != 4 || s.Vote != 2 || s.LastIndex != 3 || s.Leader != None {
		t.Errorf("status after restart: %+v", s)
	}
	if rd := r.Ready(); !rd.Empty() {
		t.Errorf("a freshly restarted node has nothing to do, got %+v", rd)
	}
}
