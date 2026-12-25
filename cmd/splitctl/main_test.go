package main

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/api"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/node"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// store is a server that never fails.
type store struct {
	mu      sync.Mutex
	machine *kv.Machine
	index   uint64
}

func (s *store) Propose(_ context.Context, c kv.Command) (kv.Result, uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.index++
	return s.machine.Apply(s.index, c.Encode()), s.index, nil
}

func (s *store) Read(_ context.Context, key string) (kv.Value, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.machine.Get(key), nil
}

func (s *store) Status() node.Status {
	return node.Status{Status: raft.Status{ID: 4, Role: raft.Leader, Term: 2, Leader: 4}}
}
func (s *store) Err() error { return nil }

func TestCommands(t *testing.T) {
	server := httptest.NewServer(api.New(api.Config{Node: &store{machine: kv.New()}, Timeout: time.Second, Log: slog.New(slog.DiscardHandler)}))
	defer server.Close()
	for _, c := range []struct {
		args           []string
		code           int
		stdout, stderr string // must be part of the output
	}{
		{[]string{"get", "k"}, exitNotFound, "", "does not exist"},
		{[]string{"put", "k", "v 1"}, exitOK, "", ""},
		{[]string{"get", "k"}, exitOK, "v 1\n", ""},
		{[]string{"cas", "k", "v2", "-expect", "v 1"}, exitOK, "", ""},
		{[]string{"cas", "-expect", "v 1", "k", "v3"}, exitMismatch, "", `holds "v2"`},
		{[]string{"cas", "-expect-missing", "k", "v3"}, exitMismatch, "", `holds "v2"`},
		{[]string{"cas", "-expect", "x", "other", "v"}, exitMismatch, "", "does not exist"},
		{[]string{"put", "--", "-k", "-5"}, exitOK, "", ""},
		{[]string{"get", "--", "-k"}, exitOK, "-5\n", ""},
		{[]string{"delete", "k"}, exitOK, "", ""},
		{[]string{"get", "k"}, exitNotFound, "", ""},
		{[]string{"put", "", "v"}, exitRefused, "", "must not be empty"},
		{[]string{"status"}, exitOK, "leader", ""},
		{[]string{"status", "-leader"}, exitOK, "4\n", ""},
		{[]string{"bench", "-duration", "50ms", "-clients", "3", "-mix", "mixed", "-keys", "5"}, exitOK, "throughput", ""},
		{[]string{"bench", "-duration", "50ms", "-failover"}, exitOK, "longest gap", ""},

		{[]string{"put", "k"}, exitUsage, "", "<key> <value>"},
		{[]string{"put", "k", "-5"}, exitUsage, "", "-5"},
		{[]string{"cas", "k", "v"}, exitUsage, "", "either"},
		{[]string{"cas", "-expect", "a", "-expect-missing", "k", "v"}, exitUsage, "", "either"},
		{[]string{"bench", "-mix", "other"}, exitUsage, "", "-mix"},
		{[]string{"nope"}, exitUsage, "", "no command"},
	} {
		var stdout, stderr bytes.Buffer
		args := c.args
		if c.args[0] != "nope" {
			args = append([]string{c.args[0], "-servers", server.URL}, c.args[1:]...)
		}
		code := run(t.Context(), args, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.stderr) {
			t.Errorf("%q: exit code %d, want %d\nstdout: %s\nstderr: %s", c.args, code, c.code, &stdout, &stderr)
		}
	}
	if code := run(t.Context(), []string{"put", "k", "v", "-servers", "http://127.0.0.1:1", "-timeout", "50ms"}, io.Discard, io.Discard); code != exitRefused {
		t.Errorf("without a server: exit code %d", code)
	}
	if code := run(t.Context(), nil, io.Discard, io.Discard); code != exitUsage {
		t.Errorf("without a command: exit code %d", code)
	}
}

func TestLongestGap(t *testing.T) {
	r := benchResult{took: 10, ends: []time.Duration{1, 2, 7, 9}}
	if gap, at := r.longestGap(); gap != 5 || at != 2 {
		t.Errorf("gap %d at %d, want 5 at 2", gap, at)
	}
	r.ends = r.ends[:2]
	if gap, at := r.longestGap(); gap != 8 || at != 2 {
		t.Errorf("gap %d at %d, want 8 at 2", gap, at)
	}
}
