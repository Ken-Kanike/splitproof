package main

import (
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/check"
)

// This test runs the real program: three processes with real disks and a real
// network between them. The simulator covers far more situations. What it cannot
// show is that the parts around the shared core work, and that is the purpose
// here. A kill does not cut the power, so nothing in here proves that the disk
// is synced. The tests on the simulated disk do that.

// process is one server that can be killed and started again.
type process struct {
	id     int
	url    string
	args   []string
	binary string
	cmd    *exec.Cmd
	output *safeBuffer // of all lives
}

type safeBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func (p *process) start(t *testing.T) {
	t.Helper()
	// The test's context ends before its cleanup functions run, whatever the
	// reason, and that kills the process.
	p.cmd = exec.CommandContext(t.Context(), p.binary, p.args...)
	p.cmd.Stdout, p.cmd.Stderr = p.output, p.output
	if err := p.cmd.Start(); err != nil {
		t.Fatal(err)
	}
}

// kill ends the process the way a crash would: it gets no chance to clean up.
func (p *process) kill() {
	if p.cmd == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	_ = p.cmd.Wait()
	p.cmd = nil
}

func startCluster(t *testing.T, size int) []*process {
	t.Helper()
	dir := t.TempDir()
	binary := filepath.Join(dir, "splitproof")
	if runtime.GOOS == "windows" {
		binary += ".exe"
	}
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("go build: %v\n%s", err, out)
	}
	var (
		cluster        []*process
		peers, clients []string
		peerAddresses  []string
	)
	for i := range size {
		client, peer := freeAddress(t), freeAddress(t)
		cluster = append(cluster, &process{id: i + 1, url: "http://" + client, binary: binary, output: new(safeBuffer)})
		peerAddresses = append(peerAddresses, peer)
		clients = append(clients, fmt.Sprintf("%d=http://%s", i+1, client))
		peers = append(peers, fmt.Sprintf("%d=http://%s", i+1, peer))
	}
	t.Cleanup(func() {
		for _, p := range cluster {
			p.kill()
			if t.Failed() {
				t.Logf("output of server %d:\n%s", p.id, p.output)
			}
		}
	})
	for i, p := range cluster {
		p.args = []string{
			"-id", fmt.Sprint(p.id), "-data", filepath.Join(dir, fmt.Sprint("data", p.id)),
			"-listen-client", strings.TrimPrefix(p.url, "http://"), "-listen-peer", peerAddresses[i],
			"-peers", strings.Join(peers, ","), "-clients", strings.Join(clients, ","),
			// Often enough that servers restart from snapshots, and that one of
			// them has to get a snapshot from the leader.
			"-snapshot-every", "300",
		}
		p.start(t)
	}
	return cluster
}

// waitForLeader returns the server that the majority of the cluster follows.
func waitForLeader(t *testing.T, cluster []*process) *process {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		votes := map[int]int{}
		for _, p := range cluster {
			code, body := request(t, "GET", p.url+"/v1/status", "")
			var s struct{ Leader *struct{ ID int } }
			if code == 200 && json.Unmarshal([]byte(body), &s, json.MatchCaseInsensitiveNames(true)) == nil && s.Leader != nil {
				votes[s.Leader.ID]++
			}
		}
		for id, n := range votes {
			if n > len(cluster)/2 && cluster[id-1].cmd != nil {
				return cluster[id-1]
			}
		}
	}
	t.Fatal("no leader")
	return nil
}

// history records what the clients saw. The clock only counts, because the
// checker needs nothing but the order.
type history struct {
	clock atomic.Int64
	mu    sync.Mutex
	ops   []check.Op
}

func (h *history) add(op check.Op) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.ops = append(h.ops, op)
}

// user is a very small client. It sends one operation at a time and is honest
// about what it does not know.
type user struct {
	id      int
	cluster []*process
	history *history
	http    *http.Client
	target  int
	// A user with a session repeats a write until it knows what happened.
	session, seq uint64
}

// reply is an answer. In an error answer, applied is "no" or "unknown".
type reply struct {
	status  int
	applied string

	Value   *string `json:"value"`
	Swapped *bool   `json:"swapped"`
	Current *string `json:"current"`
	Session uint64  `json:"session"`
	Error   string  `json:"error"`
	Applied string  `json:"applied"`
}

func (u *user) send(ctx context.Context, method, path string, body any, inSession bool) reply {
	b, err := json.Marshal(body)
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, method, u.cluster[u.target].url+path, bytes.NewReader(b))
	if err != nil {
		panic(err)
	}
	if inSession {
		req.Header.Set("Splitproof-Session", fmt.Sprint(u.session))
		req.Header.Set("Splitproof-Seq", fmt.Sprint(u.seq))
	}
	resp, err := u.http.Do(req)
	if err != nil {
		var dial *net.OpError
		if errors.As(err, &dial) && dial.Op == "dial" {
			return reply{applied: "no"} // the server never heard of it
		}
		return reply{applied: "unknown"}
	}
	defer resp.Body.Close()
	answer, err := io.ReadAll(resp.Body)
	r := reply{status: resp.StatusCode}
	if err != nil || json.Unmarshal(answer, &r) != nil {
		return reply{applied: "unknown"}
	}
	r.applied = r.Applied
	return r
}

// do carries out one operation and records it. It reports whether the outcome
// is known and the operation took place.
func (u *user) do(ctx context.Context, op check.Op) (check.Op, bool) {
	op.Client = u.id
	op.Call = u.history.clock.Add(1)
	inSession := u.session != 0 && op.Kind != check.Get
	u.seq++
	uncertain := false
	for ctx.Err() == nil {
		var r reply
		switch op.Kind {
		case check.Get:
			r = u.send(ctx, "GET", "/v1/kv/"+op.Key, nil, false)
		case check.Put:
			r = u.send(ctx, "PUT", "/v1/kv/"+op.Key, map[string]string{"value": op.Arg}, inSession)
		case check.Delete:
			r = u.send(ctx, "DELETE", "/v1/kv/"+op.Key, nil, inSession)
		case check.CAS:
			var expect *string
			if op.Expect.Present {
				expect = &op.Expect.Data
			}
			r = u.send(ctx, "POST", "/v1/cas/"+op.Key, map[string]*string{"expect": expect, "value": &op.Arg}, inSession)
		}
		switch {
		case r.status == 200 || r.Error == "not_found" || r.Swapped != nil:
			if r.Value != nil {
				op.Out = check.Value{Present: true, Data: *r.Value}
			}
			op.Swapped = r.Swapped != nil && *r.Swapped
			op.Return = u.history.clock.Add(1)
			u.history.add(op)
			return op, true
		case r.applied == "unknown" && op.Kind != check.Get:
			uncertain = true
			if !inSession {
				op.Unknown = true
				u.history.add(op)
				u.target = rand.IntN(len(u.cluster))
				return op, false
			}
		}
		u.target = rand.IntN(len(u.cluster))
		time.Sleep(time.Duration(5+rand.IntN(20)) * time.Millisecond)
	}
	if uncertain {
		op.Unknown = true
		u.history.add(op)
	}
	return op, false
}

func (u *user) openSession(ctx context.Context) {
	for ctx.Err() == nil && u.session == 0 {
		u.session = u.send(ctx, "POST", "/v1/session", nil, false).Session
		if u.session == 0 {
			u.target = rand.IntN(len(u.cluster))
			time.Sleep(10 * time.Millisecond)
		}
	}
}

func TestClusterSurvivesKills(t *testing.T) {
	if testing.Short() {
		t.Skip("starts real servers")
	}
	cluster := startCluster(t, 3)
	waitForLeader(t, cluster)

	var (
		h         history
		wg        sync.WaitGroup
		confirmed sync.Map // values of keys that are written only once
		writes    atomic.Int64
	)
	pool := &http.Transport{MaxIdleConnsPerHost: 20}
	defer pool.CloseIdleConnections()
	newUser := func(id int) *user {
		return &user{id: id, cluster: cluster, history: &h, http: &http.Client{Transport: pool}, target: id % len(cluster)}
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	started := time.Now()
	const users = 8
	for id := range users {
		wg.Go(func() {
			u := newUser(id)
			if id%2 == 0 {
				u.openSession(ctx)
			}
			for n := 0; ctx.Err() == nil; n++ {
				value := fmt.Sprintf("%d-%d", id, n)
				if id < 3 {
					// Everything ever confirmed under these keys must be there
					// in the end.
					if _, ok := u.do(ctx, check.Op{Kind: check.Put, Key: "once/" + value, Arg: value}); ok {
						confirmed.Store("once/"+value, value)
						writes.Add(1)
					}
					continue
				}
				// The others compete for a few keys. New ones come up all the
				// time, because the checker has to try every order of the
				// writes with an unknown outcome on a key.
				key := fmt.Sprintf("shared/%d/%d", time.Since(started)/(300*time.Millisecond), rand.IntN(3))
				read, ok := u.do(ctx, check.Op{Kind: check.Get, Key: key})
				if !ok {
					continue
				}
				switch rand.IntN(6) {
				case 0:
					u.do(ctx, check.Op{Kind: check.Delete, Key: key})
				case 1, 2:
					u.do(ctx, check.Op{Kind: check.Put, Key: key, Arg: value})
				default:
					u.do(ctx, check.Op{Kind: check.CAS, Key: key, Expect: read.Out, Arg: value})
				}
			}
		})
	}

	const kills = 5
	for range kills {
		time.Sleep(400 * time.Millisecond)
		leader := waitForLeader(t, cluster)
		before := writes.Load()
		leader.kill()
		// The other two must carry on without it.
		for end := time.Now().Add(10 * time.Second); writes.Load() < before+100; time.Sleep(5 * time.Millisecond) {
			if time.Now().After(end) {
				t.Fatalf("server %d was killed, and since then only %d writes succeeded", leader.id, writes.Load()-before)
			}
		}
		leader.start(t)
	}
	time.Sleep(400 * time.Millisecond)
	stop()
	wg.Wait()

	verify := func(when string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		u := newUser(users)
		missing := 0
		confirmed.Range(func(key, want any) bool {
			op, ok := u.do(ctx, check.Op{Kind: check.Get, Key: key.(string)})
			if !ok {
				t.Fatalf("%s: cannot read %v", when, key)
			}
			if op.Out != (check.Value{Present: true, Data: want.(string)}) {
				missing++
				t.Errorf("%s: %v holds %+v, but %v was confirmed", when, key, op.Out, want)
			}
			return missing < 10
		})
		shared := map[string]bool{}
		for _, op := range h.ops {
			if strings.HasPrefix(op.Key, "shared/") && !shared[op.Key] {
				shared[op.Key] = true
				if _, ok := u.do(ctx, check.Op{Kind: check.Get, Key: op.Key}); !ok {
					t.Fatalf("%s: cannot read %s", when, op.Key)
				}
			}
		}
	}
	verify("after the last restart")

	for _, p := range cluster {
		p.kill()
	}
	for _, p := range cluster {
		p.start(t)
	}
	waitForLeader(t, cluster)
	verify("after all servers were killed at once")

	unknown := 0
	for _, op := range h.ops {
		if op.Unknown {
			unknown++
		}
	}
	t.Logf("%d operations, %d with an unknown outcome, %d kills", len(h.ops), unknown, kills+len(cluster))
	if r := check.Check(h.ops, 0); r.Verdict != check.Consistent {
		t.Errorf("%v on key %q\n%s", r.Verdict, r.Key, r.Explain())
	}
	for _, p := range cluster {
		if strings.Contains(p.output.String(), "level=ERROR") {
			t.Errorf("server %d reported an error", p.id)
		}
	}
}
