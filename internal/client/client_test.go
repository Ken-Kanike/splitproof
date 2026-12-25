package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/api"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/node"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// cluster is a store that never fails, behind servers that misbehave as each
// test wants. The servers speak through the real package api.
type cluster struct {
	mu      sync.Mutex
	machine *kv.Machine
	index   uint64
	applied []kv.Command // everything that reached the store, copies included
	servers []*httptest.Server
	// faults are used up one per request, in order. They see the request
	// before the store does. Nil means that nothing goes wrong.
	faults []fault
	random func() fault // used when faults is empty
}

// fault handles a request in place of a healthy server. It may call next to let
// the store have it.
type fault func(w http.ResponseWriter, r *http.Request, next http.Handler)

// noAnswer lets the request through and then cuts the connection.
func noAnswer(_ http.ResponseWriter, r *http.Request, next http.Handler) {
	next.ServeHTTP(httptest.NewRecorder(), r)
	panic(http.ErrAbortHandler)
}

// noRequest cuts the connection before the request arrives.
func noRequest(http.ResponseWriter, *http.Request, http.Handler) { panic(http.ErrAbortHandler) }

// tooSlow lets the request through and answers long after the client has left.
func tooSlow(w http.ResponseWriter, r *http.Request, next http.Handler) {
	recorder := httptest.NewRecorder()
	next.ServeHTTP(recorder, r)
	<-r.Context().Done()
	w.WriteHeader(recorder.Code)
	_, _ = w.Write(recorder.Body.Bytes())
}

// says answers with a fixed error.
func says(status int, body string) fault {
	return func(w http.ResponseWriter, _ *http.Request, _ http.Handler) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

var (
	busy      = says(503, `{"error":"busy","message":"Busy.","applied":"no"}`)
	noLeader  = says(503, `{"error":"no_leader","message":"No leader.","applied":"no"}`)
	forgotten = says(410, `{"error":"session_expired","message":"Forgotten.","applied":"no"}`)
	stranger  = says(200, `<html>Welcome to the hotel network</html>`)
)

// unknown lets the request through and says that nobody knows.
func unknown(w http.ResponseWriter, r *http.Request, next http.Handler) {
	next.ServeHTTP(httptest.NewRecorder(), r)
	says(504, `{"error":"outcome_unknown","message":"Unknown.","applied":"unknown"}`)(w, r, next)
}

func (c *cluster) Propose(_ context.Context, command kv.Command) (kv.Result, uint64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.index++
	c.applied = append(c.applied, command)
	return c.machine.Apply(c.index, command.Encode()), c.index, nil
}

func (c *cluster) Read(_ context.Context, key string) (kv.Value, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.machine.Get(key), nil
}

func (c *cluster) Status() node.Status {
	return node.Status{Status: raft.Status{ID: 1, Role: raft.Leader, Term: 3, Leader: 1}, Keys: 7}
}
func (c *cluster) Err() error { return nil }

func (c *cluster) nextFault() fault {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.faults) > 0 {
		f := c.faults[0]
		c.faults = c.faults[1:]
		return f
	}
	if c.random != nil {
		return c.random()
	}
	return nil
}

func (c *cluster) commands() []kv.Command {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]kv.Command(nil), c.applied...)
}

func (c *cluster) urls() (all []string) {
	for _, s := range c.servers {
		all = append(all, s.URL)
	}
	return all
}

func newCluster(t *testing.T, size int, faults ...fault) *cluster {
	t.Helper()
	c := &cluster{machine: kv.New(), faults: faults}
	real := api.New(api.Config{Node: c, Timeout: time.Second, Log: slog.New(slog.DiscardHandler)})
	for range size {
		s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if f := c.nextFault(); f != nil {
				f(w, r, real)
				return
			}
			real.ServeHTTP(w, r)
		}))
		s.Config.ErrorLog = slog.NewLogLogger(slog.DiscardHandler, 0)
		s.Start()
		t.Cleanup(s.Close)
		c.servers = append(c.servers, s)
	}
	return c
}

func newClient(t *testing.T, servers ...string) *Client {
	t.Helper()
	transport := NewTransport(1)
	t.Cleanup(transport.CloseIdleConnections)
	c, err := New(Config{Servers: servers, AttemptTimeout: 100 * time.Millisecond, Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func within(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func text(s string) *string { return &s }

func TestOperations(t *testing.T) {
	c := newClient(t, newCluster(t, 1).urls()...)
	ctx := within(t, 5*time.Second)
	const key = "a/b c?d%é"
	if _, ok, err := c.Get(ctx, key); ok || err != nil {
		t.Fatalf("get a missing key: %v, %v", ok, err)
	}
	if err := c.Put(ctx, key, ""); err != nil {
		t.Fatal(err)
	}
	if v, ok, err := c.Get(ctx, key); v != "" || !ok || err != nil {
		t.Fatalf("get an empty value: %q, %v, %v", v, ok, err)
	}
	if swapped, _, err := c.CompareAndSwap(ctx, key, text(""), "x"); !swapped || err != nil {
		t.Fatalf("cas that matches: %v, %v", swapped, err)
	}
	if swapped, current, err := c.CompareAndSwap(ctx, key, nil, "y"); swapped || err != nil || current == nil || *current != "x" {
		t.Fatalf("cas on a key that exists: %v, %v, %v", swapped, current, err)
	}
	if err := c.Delete(ctx, key); err != nil {
		t.Fatal(err)
	}
	if swapped, current, err := c.CompareAndSwap(ctx, key, text("x"), "y"); swapped || current != nil || err != nil {
		t.Fatalf("cas on a missing key: %v, %v, %v", swapped, current, err)
	}
	if swapped, _, err := c.CompareAndSwap(ctx, key, nil, "y"); !swapped || err != nil {
		t.Fatalf("cas that creates: %v, %v", swapped, err)
	}
}

// Whatever goes wrong on the way, a write that succeeds in the end was applied
// exactly once.
func TestRepeatedWritesHappenOnce(t *testing.T) {
	for name, faults := range map[string][]fault{
		"no answer":              {nil, noAnswer},
		"no request":             {nil, noRequest},
		"a late answer":          {nil, tooSlow, tooSlow},
		"unknown":                {nil, unknown, noAnswer, unknown},
		"busy":                   {nil, busy, busy},
		"no leader":              {nil, noLeader, noLeader, noLeader, noLeader},
		"a stranger answers":     {nil, stranger},
		"trouble with a session": {noAnswer, tooSlow, busy, unknown, nil, noAnswer},
	} {
		t.Run(name, func(t *testing.T) {
			servers := newCluster(t, 3, faults...)
			c := newClient(t, servers.urls()...)
			// If this were applied twice, the second answer would be different.
			swapped, current, err := c.CompareAndSwap(within(t, 5*time.Second), "k", nil, "v")
			if err != nil || !swapped {
				t.Fatalf("swapped = %v, current = %v, err = %v", swapped, current, err)
			}
			seen := map[[2]uint64]bool{}
			for _, command := range servers.commands() {
				if command.Op == kv.OpCompareAndSwap {
					seen[[2]uint64{command.Session, command.Seq}] = true
				}
			}
			if len(seen) != 1 {
				t.Errorf("the write was sent as %v, want one session and number", seen)
			}
		})
	}
}

// The answer to a repeated write can be that the session is gone. Then a copy
// may have been applied before, and starting over would apply it again.
func TestForgottenSession(t *testing.T) {
	servers := newCluster(t, 1, nil, noAnswer, forgotten)
	c := newClient(t, servers.urls()...)
	ctx := within(t, 5*time.Second)
	if err := c.Put(ctx, "k", "v"); !errors.Is(err, ErrUnknown) || errors.Is(err, ErrRefused) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if n := len(servers.commands()); n != 2 { // the session and the write
		t.Fatalf("%d commands reached the store, want 2: %+v", n, servers.commands())
	}
	// The next write opens a new session.
	if err := c.Put(ctx, "k", "w"); err != nil {
		t.Fatal(err)
	}
	commands := servers.commands()
	if last := commands[len(commands)-1]; last.Session != 3 || last.Seq != 1 {
		t.Errorf("the next write has session %d and number %d", last.Session, last.Seq)
	}

	// If the first copy is turned down, nothing happened yet, and the client
	// can sort it out by itself.
	servers = newCluster(t, 1, nil, busy, forgotten)
	c = newClient(t, servers.urls()...)
	if err := c.Put(ctx, "k", "v"); err != nil {
		t.Fatalf("err = %v, want the client to open a new session", err)
	}
	// But not for ever.
	servers = newCluster(t, 1, nil, forgotten, nil, forgotten)
	c = newClient(t, servers.urls()...)
	if err := c.Put(ctx, "k", "v"); !errors.Is(err, ErrRefused) {
		t.Fatalf("err = %v, want ErrRefused", err)
	}
}

func TestOutcomeWhenTimeRunsOut(t *testing.T) {
	always := func(f fault) func() fault { return func() fault { return f } }
	for _, c := range []struct {
		name   string
		faults []fault
		then   fault
		want   error
	}{
		{"every server is busy", []fault{nil}, busy, ErrRefused},
		{"there is no leader", []fault{nil}, noLeader, ErrRefused},
		{"nobody answers", []fault{nil}, tooSlow, ErrUnknown},
		{"one write is lost and then all are refused", []fault{nil, noRequest}, busy, ErrUnknown},
		// The write was never sent, so there is no doubt about it.
		{"no session can be opened", nil, tooSlow, ErrRefused},
	} {
		t.Run(c.name, func(t *testing.T) {
			servers := newCluster(t, 2, c.faults...)
			servers.random = always(c.then)
			client := newClient(t, servers.urls()...)
			started := time.Now()
			err := client.Put(within(t, 300*time.Millisecond), "k", "v")
			if !errors.Is(err, c.want) || errors.Is(err, ErrRefused) && errors.Is(err, ErrUnknown) {
				t.Errorf("err = %v, want %v", err, c.want)
			}
			if took := time.Since(started); took > 2*time.Second {
				t.Errorf("it took %v", took)
			}
		})
	}
	t.Run("no server is running", func(t *testing.T) {
		client := newClient(t, "http://127.0.0.1:1", "http://127.0.0.1:2")
		ctx := within(t, 200*time.Millisecond)
		if err := client.Put(ctx, "k", "v"); !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "refused") {
			t.Errorf("put: %v", err)
		}
		if _, _, err := client.Get(ctx, "k"); !errors.Is(err, ErrRefused) {
			t.Errorf("get: %v", err)
		}
	})
}

// The leader need not be on the client's own list.
func TestFollowsHints(t *testing.T) {
	leader := newCluster(t, 1)
	follower := newCluster(t, 1)
	follower.random = func() fault {
		return says(421, `{"error":"not_leader","message":"Not me.","applied":"no","leader":{"id":2,"url":"`+leader.servers[0].URL+`"}}`)
	}
	c := newClient(t, follower.urls()...)
	if err := c.Put(within(t, 5*time.Second), "k", "v"); err != nil {
		t.Fatal(err)
	}
	if n := len(leader.commands()); n != 2 {
		t.Errorf("the leader got %d commands, want 2", n)
	}
	// If the leader dies, the client goes back to its list.
	leader.servers[0].Close()
	follower.mu.Lock()
	follower.random = nil
	follower.mu.Unlock()
	if _, _, err := c.Get(within(t, 5*time.Second), "k"); err != nil {
		t.Error(err)
	}
}

// A server that refuses a large body may cut the connection while the client is
// still sending. The next refusal settles what happened to the first copy.
func TestRefusalOfTheContentCoversLostCopies(t *testing.T) {
	servers := newCluster(t, 1, nil, noRequest)
	c := newClient(t, servers.urls()...)
	err := c.Put(within(t, 5*time.Second), "k", strings.Repeat("v", kv.MaxValueBytes+1))
	if !errors.Is(err, ErrRefused) || errors.Is(err, ErrUnknown) {
		t.Errorf("err = %v, want refused", err)
	}
}

func TestRefusalsAreNotRepeated(t *testing.T) {
	servers := newCluster(t, 3)
	c := newClient(t, servers.urls()...)
	ctx := within(t, 5*time.Second)
	if err := c.Put(ctx, strings.Repeat("k", kv.MaxKeyBytes+1), "v"); !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "1024 bytes") {
		t.Errorf("a long key: %v", err)
	}
	if err := c.Put(ctx, "k", strings.Repeat("v", kv.MaxValueBytes+1)); !errors.Is(err, ErrRefused) {
		t.Errorf("a large value: %v", err)
	}
	if err := c.Put(ctx, "k", "\xff"); !errors.Is(err, ErrRefused) {
		t.Errorf("a value that is not text: %v", err)
	}
	if _, _, err := c.Get(ctx, ""); !errors.Is(err, ErrRefused) {
		t.Errorf("an empty key: %v", err)
	}
	for _, command := range servers.commands() {
		if command.Op == kv.OpPut {
			t.Errorf("%.20q reached the store", command.Key)
		}
	}
}

// Many clients count up together while everything goes wrong at random. Each
// step is a compare-and-swap, so a write that is lost or applied twice shows.
func TestCountingUnderFaults(t *testing.T) {
	servers := newCluster(t, 3)
	faults := []fault{noAnswer, noRequest, busy, noLeader, unknown, stranger, nil}
	servers.random = func() fault {
		if rand.IntN(3) > 0 {
			return nil
		}
		return faults[rand.IntN(len(faults))]
	}
	const clients, steps = 4, 40
	var wg sync.WaitGroup
	for range clients {
		wg.Go(func() {
			c := newClient(t, servers.urls()...)
			ctx := within(t, 60*time.Second)
			for range steps {
				for done := false; !done; {
					v, ok, err := c.Get(ctx, "counter")
					if err != nil {
						t.Error(err)
						return
					}
					var expect *string
					if ok {
						expect = &v
					}
					n, _ := strconv.Atoi(v)
					if done, _, err = c.CompareAndSwap(ctx, "counter", expect, fmt.Sprint(n+1)); err != nil {
						t.Error(err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
	if got := servers.machine.Get("counter").Data; got != fmt.Sprint(clients*steps) {
		t.Errorf("the counter is at %s after %d steps", got, clients*steps)
	}
}

func TestOneOperationAtATime(t *testing.T) {
	servers := newCluster(t, 1, tooSlow)
	c := newClient(t, servers.urls()...)
	first := make(chan error, 1)
	go func() { first <- c.Put(within(t, 5*time.Second), "k", "v") }()
	for len(servers.commands()) == 0 {
		time.Sleep(time.Millisecond)
	}
	if err := c.Put(within(t, 10*time.Millisecond), "k", "w"); !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "still running") {
		t.Errorf("err = %v", err)
	}
	if err := <-first; err != nil {
		t.Error(err)
	}
}

func TestStatus(t *testing.T) {
	c := newClient(t, newCluster(t, 1).servers[0].URL, "http://127.0.0.1:1", newCluster(t, 1, stranger).servers[0].URL)
	all := c.Status(within(t, 5*time.Second))
	if len(all) != 3 || all[0].Err != nil || all[0].ID != 1 || all[0].Keys != 7 || all[1].Err == nil || all[2].Err == nil {
		t.Fatalf("status = %+v", all)
	}
	if leader, ok := Leader(append(all, Status{ID: 5, Role: "leader", Term: 2})); !ok || leader.ID != 1 {
		t.Errorf("leader = %+v, %v", leader, ok)
	}
	if _, ok := Leader(all[1:]); ok {
		t.Error("a leader among servers that do not answer")
	}
}

func TestNewRejects(t *testing.T) {
	for _, servers := range [][]string{nil, {""}, {"127.0.0.1:8001"}, {"http://"}, {"http://a/v1"}, {"ftp://a"}} {
		if _, err := New(Config{Servers: servers}); err == nil {
			t.Errorf("%q was accepted", servers)
		}
	}
}
