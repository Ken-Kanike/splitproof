package transport

import (
	"bytes"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

var quiet = slog.New(slog.DiscardHandler)

// inbox collects what a transport received.
type inbox struct {
	mu       sync.Mutex
	messages []raft.Message
	requests int
}

func (i *inbox) receive(ms []raft.Message) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.messages = append(i.messages, ms...)
	i.requests++
}

func (i *inbox) got() ([]raft.Message, int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	return slices.Clone(i.messages), i.requests
}

// pair is two transports that can reach each other.
type pair struct {
	a, b     *Transport
	toA, toB inbox
}

func newPair(t *testing.T) *pair {
	t.Helper()
	p := &pair{}
	la, lb := listen(t), listen(t)
	peers := map[raft.NodeID]string{1: "http://" + la.Addr().String(), 2: "http://" + lb.Addr().String()}
	p.a, p.b = newTransport(t, 1, peers), newTransport(t, 2, peers)
	serve(t, la, p.a.Handler(p.toA.receive))
	serve(t, lb, p.b.Handler(p.toB.receive))
	return p
}

func listen(t *testing.T) net.Listener {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func serve(t *testing.T, l net.Listener, h http.Handler) *httptest.Server {
	s := &httptest.Server{Listener: l, Config: &http.Server{Handler: h, ErrorLog: slog.NewLogLogger(quiet.Handler(), slog.LevelError)}}
	s.Start()
	t.Cleanup(s.Close)
	return s
}

func newTransport(t *testing.T, id raft.NodeID, peers map[raft.NodeID]string) *Transport {
	t.Helper()
	tr, err := New(Config{ID: id, Peers: peers, Log: quiet})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(tr.Close)
	return tr
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("this never happened: %s", what)
}

func heartbeat(from, to raft.NodeID, round uint64) raft.Message {
	return raft.Message{Type: raft.MsgHeartbeat, From: from, To: to, Term: 1, ReadRound: round}
}

func TestMessagesArriveInOrder(t *testing.T) {
	p := newPair(t)
	const n = 400
	for i := range uint64(n) {
		p.a.Send([]raft.Message{heartbeat(1, 2, i)})
	}
	p.b.Send([]raft.Message{{Type: raft.MsgApp, From: 2, To: 1, Term: 3, Entries: []raft.Entry{{Term: 3, Index: 1, Data: []byte("x")}}}})
	eventually(t, "all messages arrive", func() bool { ms, _ := p.toB.got(); return len(ms) == n })
	messages, requests := p.toB.got()
	for i, m := range messages {
		if m.ReadRound != uint64(i) {
			t.Fatalf("message %d is number %d", i, m.ReadRound)
		}
	}
	if requests >= n {
		t.Errorf("%d requests for %d messages: nothing was batched", requests, n)
	}
	eventually(t, "the entry arrives", func() bool {
		ms, _ := p.toA.got()
		return len(ms) == 1 && string(ms[0].Entries[0].Data) == "x"
	})
	eventually(t, "the counters agree", func() bool {
		return p.a.peers[2].sent.Value() == n && p.b.peers[1].received.Value() == n && p.a.peers[2].dropped.Value() == 0
	})
}

func TestQueueForgetsTheOldest(t *testing.T) {
	q := queue{wake: make(chan struct{}, 1)}
	dropped := 0
	for i := range uint64(maxQueuedMessages + 10) {
		dropped += q.push(heartbeat(1, 2, i))
	}
	if dropped != 10 || q.messages[0].ReadRound != 10 {
		t.Errorf("dropped %d messages and the first left is number %d, want 10 and 10", dropped, q.messages[0].ReadRound)
	}
	if got := q.take(1 << 30); len(got) != maxQueuedMessages || q.bytes != 0 {
		t.Errorf("took %d messages, %d bytes are left", len(got), q.bytes)
	}

	// Large messages reach the limit on bytes first.
	big := raft.Message{Type: raft.MsgApp, Entries: []raft.Entry{{Data: make([]byte, maxQueuedBytes/4)}}}
	dropped = 0
	for range 10 {
		dropped += q.push(big)
	}
	if dropped != 7 || q.bytes > maxQueuedBytes {
		t.Errorf("dropped %d of 10 large messages and kept %d bytes", dropped, q.bytes)
	}
	// Each of them is more than a batch may hold, and goes alone.
	if got := q.take(100); len(got) != 1 {
		t.Errorf("took %d messages", len(got))
	}
}

// A peer that is gone must cost nothing but its own messages.
func TestSendNeverWaits(t *testing.T) {
	l := listen(t) // accepts connections and never answers
	defer l.Close()
	tr := newTransport(t, 1, map[raft.NodeID]string{1: "http://127.0.0.1:1", 2: "http://" + l.Addr().String()})
	started := time.Now()
	const n = 50_000
	for i := range uint64(n) {
		tr.Send([]raft.Message{heartbeat(1, 2, i)})
	}
	if took := time.Since(started); took > 2*time.Second {
		t.Errorf("sending took %v", took)
	}
	if got := tr.peers[2].dropped.Value(); got < n-2*maxQueuedMessages {
		t.Errorf("only %d messages were dropped", got)
	}
}

func TestDeliveryResumesWhenAPeerComesBack(t *testing.T) {
	p := newPair(t)
	var down sync.Mutex
	broken := true
	flaky := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		down.Lock()
		defer down.Unlock()
		if broken {
			panic(http.ErrAbortHandler) // closes the connection without an answer
		}
		p.b.Handler(p.toB.receive).ServeHTTP(w, r)
	})
	l := listen(t)
	serve(t, l, flaky)
	p.a.peers[2].url = "http://" + l.Addr().String()

	p.a.Send([]raft.Message{heartbeat(1, 2, 1)})
	eventually(t, "a failure is counted", func() bool { return p.a.peers[2].failures.Value() > 0 && p.a.peers[2].dropped.Value() > 0 })
	down.Lock()
	broken = false
	down.Unlock()
	started := time.Now()
	eventually(t, "a message arrives", func() bool {
		p.a.Send([]raft.Message{heartbeat(1, 2, 2)})
		ms, _ := p.toB.got()
		return len(ms) > 0
	})
	if took := time.Since(started); took > time.Second {
		t.Errorf("it took %v to notice that the peer is back", took)
	}
}

// Heartbeats have to get through while a snapshot is on its way.
func TestSnapshotDoesNotHoldUpHeartbeats(t *testing.T) {
	p := newPair(t)
	release := make(chan struct{})
	l := listen(t)
	serve(t, l, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == snapshotPath {
			<-release
		}
		p.b.Handler(p.toB.receive).ServeHTTP(w, r)
	}))
	p.a.peers[2].url = "http://" + l.Addr().String()

	snap := raft.Message{Type: raft.MsgSnapshot, From: 1, To: 2, Term: 1, Snapshot: &raft.Snapshot{Index: 9, Term: 1, Data: bytes.Repeat([]byte("state"), 1<<20)}}
	// The second one is refused, because the first is still running.
	p.a.Send([]raft.Message{snap, snap, heartbeat(1, 2, 7)})
	eventually(t, "the heartbeat overtakes the snapshot", func() bool {
		ms, _ := p.toB.got()
		return len(ms) == 1 && ms[0].ReadRound == 7
	})
	close(release)
	eventually(t, "the snapshot arrives", func() bool {
		ms, _ := p.toB.got()
		return len(ms) == 2 && bytes.Equal(ms[1].Snapshot.Data, snap.Snapshot.Data)
	})
	if got := p.a.peers[2].dropped.Value(); got != 1 {
		t.Errorf("dropped %d messages, want 1", got)
	}
	eventually(t, "the next snapshot is accepted", func() bool {
		p.a.Send([]raft.Message{snap})
		ms, _ := p.toB.got()
		return len(ms) >= 3
	})
}

func TestRequestWithoutProgressIsGivenUp(t *testing.T) {
	p := newPair(t)
	p.a.messagesPatience = 50 * time.Millisecond
	hang := make(chan struct{})
	l := listen(t)
	serve(t, l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-hang }))
	defer close(hang)
	started := time.Now()
	err := p.a.post("http://"+l.Addr().String(), []byte("body"), p.a.messagesPatience)
	if err == nil || !strings.Contains(err.Error(), "no progress") || time.Since(started) > 5*time.Second {
		t.Errorf("err = %v after %v", err, time.Since(started))
	}
}

func TestReceiverRefuses(t *testing.T) {
	p := newPair(t)
	p.b.maxSnapshotBody = 100
	good := raft.AppendMessage(nil, heartbeat(1, 2, 1))
	for _, c := range []struct {
		name   string
		path   string
		body   []byte
		header map[string]string
		status int
		reason string
	}{
		{name: "nothing wrong", status: 204},
		{name: "another cluster", header: map[string]string{headerCluster: "feedface"}, status: 403, reason: "-peers"},
		{name: "no cluster", header: map[string]string{headerCluster: ""}, status: 403},
		{name: "another protocol", header: map[string]string{headerProtocol: "2"}, status: 400, reason: "version"},
		{name: "a stranger", header: map[string]string{headerFrom: "9"}, status: 403, reason: "not a member"},
		{name: "no sender", header: map[string]string{headerFrom: ""}, status: 403},
		{name: "our own ID", header: map[string]string{headerFrom: "2"}, status: 403, reason: "both servers"},
		{name: "somebody else's message", body: raft.AppendMessage(nil, heartbeat(2, 2, 1)), status: 400},
		{name: "a message for somebody else", body: raft.AppendMessage(nil, heartbeat(1, 3, 1)), status: 400},
		{name: "rubbish", body: []byte("rubbish"), status: 400, reason: "corrupt"},
		{name: "rubbish after a message", body: append(slices.Clone(good), 0xff), status: 400, reason: "message 2"},
		{name: "an empty body", body: []byte{}, status: 400},
		{name: "a large body", body: make([]byte, maxMessagesBody+1), status: 413},
		{name: "a large snapshot", path: snapshotPath, body: make([]byte, 101), status: 413},
		{name: "another path", path: "/raft/v1/other", status: 404},
	} {
		// Once with the length announced and once without, because the limit
		// has to hold for both.
		for _, announced := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/%v", c.name, announced), func(t *testing.T) {
				path, body := c.path, c.body
				if path == "" {
					path = messagesPath
				}
				if body == nil {
					body = good
				}
				before, _ := p.toB.got()
				req, err := http.NewRequest(http.MethodPost, p.a.peers[2].url+path, io.MultiReader(bytes.NewReader(body)))
				if err != nil {
					t.Fatal(err)
				}
				if announced {
					req.ContentLength = int64(len(body))
				}
				req.Header.Set(headerProtocol, protocolVersion)
				req.Header.Set(headerCluster, p.a.cluster)
				req.Header.Set(headerFrom, "1")
				for k, v := range c.header {
					req.Header.Set(k, v)
				}
				resp, err := http.DefaultTransport.RoundTrip(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				reason, _ := io.ReadAll(resp.Body)
				if resp.StatusCode != c.status || !strings.Contains(string(reason), c.reason) {
					t.Errorf("status %d %q, want %d %q", resp.StatusCode, reason, c.status, c.reason)
				}
				if after, _ := p.toB.got(); (len(after) > len(before)) != (c.status == 204) {
					t.Errorf("status %d, but %d messages were passed on", c.status, len(after)-len(before))
				}
			})
		}
	}
	if resp, err := http.Get(p.a.peers[2].url + messagesPath); err != nil || resp.StatusCode != 405 {
		t.Errorf("GET: %v, %v", resp, err)
	}
}

func TestClustersKeepApart(t *testing.T) {
	p := newPair(t)
	// The same address, but a list with one more server.
	other := newTransport(t, 1, map[raft.NodeID]string{1: "http://127.0.0.1:1", 2: p.a.peers[2].url, 3: "http://127.0.0.1:2"})
	other.Send([]raft.Message{heartbeat(1, 2, 1)})
	eventually(t, "the message is refused", func() bool { return other.peers[2].failures.Value() > 0 })
	if ms, _ := p.toB.got(); len(ms) != 0 {
		t.Errorf("a message from another cluster got through: %+v", ms)
	}
}

func TestParseURL(t *testing.T) {
	for raw, want := range map[string]string{
		"http://Node-1:7001/": "http://node-1:7001",
		"https://10.0.0.1":    "https://10.0.0.1",
		"http://[::1]:7001":   "http://[::1]:7001",
		"node-1:7001":         "",
		"127.0.0.1:7001":      "",
		"http://":             "",
		"http://h/path":       "",
		"http://h?q=1":        "",
		"http://user@h":       "",
		"ftp://h":             "",
	} {
		got, err := ParseURL(raw)
		if got != want || (err != nil) != (want == "") {
			t.Errorf("%q: got %q, %v", raw, got, err)
		}
	}
}

func TestNewRejectsAWrongList(t *testing.T) {
	for _, peers := range []map[raft.NodeID]string{nil, {2: "http://h:1"}, {1: "h"}} {
		if tr, err := New(Config{ID: 1, Peers: peers, Log: quiet}); err == nil {
			tr.Close()
			t.Errorf("%v was accepted", peers)
		}
	}
}

func TestCloseLeavesNothingBehind(t *testing.T) {
	before := runtime.NumGoroutine()
	hang := make(chan struct{})
	l := listen(t)
	s := serve(t, l, http.HandlerFunc(func(http.ResponseWriter, *http.Request) { <-hang }))
	tr, err := New(Config{ID: 1, Log: quiet, Peers: map[raft.NodeID]string{
		1: "http://127.0.0.1:1", 2: "http://" + l.Addr().String(), 3: "http://127.0.0.1:2",
	}})
	if err != nil {
		t.Fatal(err)
	}
	snap := raft.Message{Type: raft.MsgSnapshot, From: 1, To: 2, Snapshot: &raft.Snapshot{Index: 1, Term: 1}}
	tr.Send([]raft.Message{heartbeat(1, 2, 1), heartbeat(1, 3, 1), snap})
	time.Sleep(20 * time.Millisecond) // the requests are waiting for an answer now
	started := time.Now()
	tr.Close()
	if took := time.Since(started); took > time.Second {
		t.Errorf("Close took %v", took)
	}
	tr.Send([]raft.Message{heartbeat(1, 2, 2)}) // must do no harm
	close(hang)
	s.Close()
	eventually(t, "all goroutines end", func() bool { return runtime.NumGoroutine() <= before })
}

func TestMetrics(t *testing.T) {
	p := newPair(t)
	p.a.Send([]raft.Message{heartbeat(1, 2, 1)})
	eventually(t, "the message is counted", func() bool { return p.a.peers[2].sent.Value() == 1 })
	var w metrics.Writer
	p.a.WriteMetrics(&w)
	if want := `splitproof_raft_messages_sent_total{peer="2"} 1` + "\n"; !strings.Contains(w.String(), want) {
		t.Errorf("missing %q in:\n%s", want, w.String())
	}
}
