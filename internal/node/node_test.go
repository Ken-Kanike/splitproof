package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/osfs"
	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/wal"
)

// testDisk is a real directory whose syncs can be made slow, stopped or broken.
type testDisk struct {
	wal.FS
	delay  time.Duration
	broken atomic.Bool
	gate   sync.RWMutex // locked by a test that wants syncs to hang
}

var errBroken = errors.New("input/output error")

func (d *testDisk) sync() error {
	time.Sleep(d.delay)
	d.gate.RLock()
	defer d.gate.RUnlock()
	if d.broken.Load() {
		return errBroken
	}
	return nil
}

func (d *testDisk) Create(name string) (wal.File, error) { return d.wrap(d.FS.Create(name)) }
func (d *testDisk) OpenAppend(name string, size int64) (wal.File, error) {
	return d.wrap(d.FS.OpenAppend(name, size))
}
func (d *testDisk) wrap(f wal.File, err error) (wal.File, error) {
	if err != nil {
		return nil, err
	}
	return &testFile{f, d}, nil
}

type testFile struct {
	wal.File
	d *testDisk
}

func (f *testFile) Sync() error { return f.d.sync() }

func newTestDisk(t *testing.T) *testDisk {
	t.Helper()
	fs, err := osfs.New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { fs.Close() })
	return &testDisk{FS: fs}
}

// network passes messages straight to the other nodes.
type network struct {
	mu    sync.Mutex
	nodes map[raft.NodeID]*Node
	cut   map[raft.NodeID]bool // servers that nobody can reach and that reach nobody
	sent  map[raft.NodeID]int
}

func newNetwork() *network {
	return &network{nodes: map[raft.NodeID]*Node{}, cut: map[raft.NodeID]bool{}, sent: map[raft.NodeID]int{}}
}

type port struct {
	net  *network
	from raft.NodeID
}

func (p port) Send(messages []raft.Message) {
	p.net.mu.Lock()
	defer p.net.mu.Unlock()
	p.net.sent[p.from] += len(messages)
	for _, m := range messages {
		if to := p.net.nodes[m.To]; to != nil && !p.net.cut[m.From] && !p.net.cut[m.To] {
			to.Receive([]raft.Message{m})
		}
	}
}

func (w *network) isolate(id raft.NodeID, on bool) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.cut[id] = on
}

func (w *network) sentBy(id raft.NodeID) int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.sent[id]
}

func (w *network) start(t *testing.T, id raft.NodeID, size int, fs wal.FS) *Node {
	t.Helper()
	cfg := Config{
		ID: id, FS: fs, Transport: port{w, id}, Log: slog.New(slog.DiscardHandler),
		Tick: 2 * time.Millisecond, ElectionTicks: 25, HeartbeatTicks: 3, SnapshotEvery: 1000,
	}
	for i := range size {
		cfg.Peers = append(cfg.Peers, raft.NodeID(i+1))
	}
	n, err := Start(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	w.mu.Lock()
	w.nodes[id] = n
	w.mu.Unlock()
	return n
}

// cluster starts servers 1 to size and waits for a leader.
func cluster(t *testing.T, size int) (*network, []*Node, *Node) {
	t.Helper()
	w := newNetwork()
	var nodes []*Node
	for i := range size {
		nodes = append(nodes, w.start(t, raft.NodeID(i+1), size, newTestDisk(t)))
	}
	return w, nodes, leaderOf(t, nodes)
}

func leaderOf(t *testing.T, nodes []*Node) (leader *Node) {
	t.Helper()
	eventually(t, "a leader is elected", func() bool {
		for _, n := range nodes {
			if n.Status().Role == raft.Leader {
				leader = n
				return true
			}
		}
		return false
	})
	return leader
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

func soon(t *testing.T, d time.Duration) context.Context {
	ctx, cancel := context.WithTimeout(t.Context(), d)
	t.Cleanup(cancel)
	return ctx
}

func put(k, v string) kv.Command { return kv.Command{Op: kv.OpPut, Key: k, Value: v} }

func mustPut(t *testing.T, n *Node, k, v string) {
	t.Helper()
	if r, index, err := n.Propose(soon(t, 5*time.Second), put(k, v)); err != nil || r.Status != kv.OK || index == 0 {
		t.Fatalf("put %s: %+v at %d, %v", k, r, index, err)
	}
}

// putSomewhere writes to whichever node is the leader at the moment.
func putSomewhere(t *testing.T, nodes []*Node, k, v string) {
	t.Helper()
	eventually(t, "a write succeeds", func() bool {
		_, _, err := leaderOf(t, nodes).Propose(soon(t, time.Second), put(k, v))
		return err == nil
	})
}

func wantValue(t *testing.T, n *Node, k string, want kv.Value) {
	t.Helper()
	if got, err := n.Read(soon(t, 5*time.Second), k); err != nil || got != want {
		t.Fatalf("read %s: %+v, %v, want %+v", k, got, err, want)
	}
}

func (w *waiting) len() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.byID)
}

func TestWriteReadAndRestart(t *testing.T) {
	disk := newTestDisk(t)
	n := newNetwork().start(t, 1, 1, disk)
	leaderOf(t, []*Node{n})
	mustPut(t, n, "k", "v")
	wantValue(t, n, "k", kv.Some("v"))
	wantValue(t, n, "other", kv.Value{})
	if _, _, err := n.Propose(t.Context(), put("", "v")); err == nil || errors.Is(err, ErrUnknown) {
		t.Errorf("an invalid command gave %v", err)
	}
	if n.Err() != nil {
		t.Errorf("Err = %v while the node runs", n.Err())
	}
	n.Stop()
	if n.Err() != nil {
		t.Errorf("Err = %v after Stop", n.Err())
	}

	n = newNetwork().start(t, 1, 1, disk)
	leaderOf(t, []*Node{n})
	wantValue(t, n, "k", kv.Some("v"))
	if s := n.Status(); s.Keys != 1 {
		t.Errorf("%d keys after the restart", s.Keys)
	}
}

func TestFollowersNameTheLeader(t *testing.T) {
	_, nodes, leader := cluster(t, 3)
	mustPut(t, leader, "k", "v")
	for _, n := range nodes {
		if n == leader {
			continue
		}
		eventually(t, "the follower knows the leader", func() bool { return n.Status().Leader == leader.cfg.ID })
		_, _, writeErr := n.Propose(soon(t, time.Second), put("k", "w"))
		_, readErr := n.Read(soon(t, time.Second), "k")
		for _, err := range []error{writeErr, readErr} {
			var hint *NotLeaderError
			if !errors.Is(err, ErrNotLeader) || !errors.As(err, &hint) || hint.Leader != leader.cfg.ID {
				t.Errorf("err = %v, want one that names server %d", err, leader.cfg.ID)
			}
		}
	}
	wantValue(t, leader, "k", kv.Some("v"))
}

func TestConcurrentWritesShareSyncs(t *testing.T) {
	disk := newTestDisk(t)
	disk.delay = 2 * time.Millisecond
	n := newNetwork().start(t, 1, 1, disk)
	leaderOf(t, []*Node{n})
	before := n.disk.syncs.Value()
	const writes = 400
	var wg sync.WaitGroup
	for i := range writes {
		wg.Go(func() {
			if _, _, err := n.Propose(soon(t, 10*time.Second), put(fmt.Sprint("k", i), "v")); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if syncs := n.disk.syncs.Value() - before; syncs > writes/10 {
		t.Errorf("%d writes needed %d syncs", writes, syncs)
	}
	if s := n.Status(); s.Keys != writes {
		t.Errorf("%d keys, want %d", s.Keys, writes)
	}
}

func TestFailedDiskStopsTheNode(t *testing.T) {
	w := newNetwork()
	disks := []*testDisk{newTestDisk(t), newTestDisk(t), newTestDisk(t)}
	var nodes []*Node
	for i, d := range disks {
		nodes = append(nodes, w.start(t, raft.NodeID(i+1), 3, d))
	}
	leader := leaderOf(t, nodes)
	mustPut(t, leader, "k", "v")

	id := leader.cfg.ID
	disk := disks[id-1]
	disk.gate.Lock() // the write below hangs until the disk is broken
	result := make(chan error, 1)
	go func() {
		_, _, err := leader.Propose(soon(t, 10*time.Second), put("k", "w"))
		result <- err
	}()
	// The node may still send heartbeats until it gets to the write.
	eventually(t, "the node waits for its disk", func() bool {
		sent := w.sentBy(id)
		time.Sleep(20 * time.Millisecond)
		return w.sentBy(id) == sent
	})
	sent := w.sentBy(id)
	disk.broken.Store(true)
	disk.gate.Unlock()

	if err := <-result; !errors.Is(err, ErrUnknown) {
		t.Errorf("the write gave %v, want ErrUnknown", err)
	}
	<-leader.Done()
	if err := leader.Err(); !errors.Is(err, errBroken) {
		t.Errorf("Err = %v, want the disk's error", err)
	}
	if got := w.sentBy(id); got != sent {
		t.Errorf("the node sent %d messages after its disk failed", got-sent)
	}
	if _, _, err := leader.Propose(t.Context(), put("k", "x")); !errors.Is(err, ErrStopped) {
		t.Errorf("a write to a dead node gave %v", err)
	}
	if _, err := leader.Read(t.Context(), "k"); !errors.Is(err, ErrStopped) {
		t.Errorf("a read from a dead node gave %v", err)
	}
	leader.Receive([]raft.Message{{Type: raft.MsgHeartbeat}}) // must do no harm

	// The others carry on.
	var rest []*Node
	for _, n := range nodes {
		if n != leader {
			rest = append(rest, n)
		}
	}
	putSomewhere(t, rest, "k", "y")
}

func TestFailedCheckStopsTheNode(t *testing.T) {
	w := newNetwork()
	n := w.start(t, 1, 3, newTestDisk(t))
	// A leader never names an entry that the follower did not confirm. If one
	// does, this server has lost its log.
	n.Receive([]raft.Message{{Type: raft.MsgHeartbeat, From: 2, To: 1, Term: 5, Commit: 99}})
	<-n.Done()
	if err := n.Err(); err == nil || !strings.Contains(err.Error(), "lost entries") {
		t.Errorf("Err = %v", err)
	}
}

// waitTaken waits until the replica has a write that it cannot commit.
func waitTaken(t *testing.T, n *Node) {
	t.Helper()
	eventually(t, "the write is in the log", func() bool { s := n.Status(); return s.LastIndex > s.Committed })
}

func TestStopAnswersWaitingWrites(t *testing.T) {
	w, nodes, leader := cluster(t, 3)
	mustPut(t, leader, "k", "v")
	for _, n := range nodes {
		if n != leader {
			w.isolate(n.cfg.ID, true)
		}
	}
	before := runtime.NumGoroutine()
	results := make(chan error)
	const writes = 5
	for range writes {
		go func() {
			_, _, err := leader.Propose(t.Context(), put("k", "w"))
			results <- err
		}()
	}
	waitTaken(t, leader)
	leader.Stop()
	for range writes {
		if err := <-results; !errors.Is(err, ErrUnknown) && !errors.Is(err, ErrStopped) && !errors.Is(err, ErrNotLeader) {
			t.Errorf("err = %v", err)
		}
	}
	if got := leader.waiting.len(); got != 0 {
		t.Errorf("%d requests are still registered", got)
	}
	eventually(t, "the goroutines end", func() bool { return runtime.NumGoroutine() < before })
	leader.Stop() // once more must do no harm
}

// A write whose caller has left can still go through. Nobody waits for the
// answer then, and that must not disturb anything.
func TestTimeoutDuringAWrite(t *testing.T) {
	w, nodes, leader := cluster(t, 3)
	mustPut(t, leader, "k", "v")
	var others []raft.NodeID
	for _, n := range nodes {
		if n != leader {
			others = append(others, n.cfg.ID)
			w.isolate(n.cfg.ID, true)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	result := make(chan error)
	go func() {
		_, _, err := leader.Propose(ctx, put("k", "w"))
		result <- err
	}()
	waitTaken(t, leader)
	cancel()
	err := <-result
	if !errors.Is(err, ErrUnknown) || !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want ErrUnknown", err)
	}
	if got := leader.waiting.len(); got != 0 {
		t.Fatalf("%d requests are still registered", got)
	}
	for _, id := range others {
		w.isolate(id, false)
	}
	putSomewhere(t, nodes, "other", "x")
	eventually(t, "every answer was dropped", func() bool { s := leader.Status(); return s.Applied == s.LastIndex })
}

// If the node never looked at a request, the caller learns that nothing
// happened, which is worth more than "unknown".
func TestTimeoutBeforeAWrite(t *testing.T) {
	disk := newTestDisk(t)
	n := newNetwork().start(t, 1, 1, disk)
	leaderOf(t, []*Node{n})
	mustPut(t, n, "k", "v")

	disk.gate.Lock()
	first := make(chan error, 1)
	go func() {
		_, _, err := n.Propose(t.Context(), put("first", "x"))
		first <- err
	}()
	eventually(t, "the node takes the first write", func() bool {
		n.waiting.mu.Lock()
		defer n.waiting.mu.Unlock()
		for _, r := range n.waiting.byID {
			return r.state.Load() == taken
		}
		return false
	})
	if _, _, err := n.Propose(soon(t, 20*time.Millisecond), put("k", "w")); !errors.Is(err, ErrBusy) || errors.Is(err, ErrUnknown) {
		t.Errorf("err = %v, want ErrBusy", err)
	}
	if _, err := n.Read(soon(t, 20*time.Millisecond), "k"); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("read: err = %v", err)
	}
	disk.gate.Unlock()
	if err := <-first; err != nil {
		t.Errorf("the first write gave %v", err)
	}
	wantValue(t, n, "k", kv.Some("v"))
}

// The limits are too high to reach in a test, so this one takes over from the
// goroutine that runs the node.
func TestLimits(t *testing.T) {
	w := newNetwork()
	n := w.start(t, 1, 1, newTestDisk(t))
	leaderOf(t, []*Node{n})
	n.Stop()
	begin := func(r *request, room int) error {
		r.id = n.lastID.Add(1)
		r.answer = make(chan answer, 1)
		n.waiting.add(r)
		n.begin(r, room)
		select {
		case a := <-r.answer:
			return a.err
		default:
			return nil
		}
	}
	if err := begin(&request{command: put("k", "value")}, 6); err != nil {
		t.Errorf("a write that fits: %v", err)
	}
	if err := begin(&request{command: put("k", "value")}, 5); !errors.Is(err, ErrBusy) {
		t.Errorf("a write that does not fit: %v", err)
	}
	for range maxPendingReads {
		if err := begin(&request{read: true, key: "k"}, 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := begin(&request{read: true, key: "k"}, 0); !errors.Is(err, ErrBusy) {
		t.Errorf("one read too many: %v", err)
	}
	r := &request{read: true, key: "k"}
	r.state.Store(withdrawn)
	if err := begin(r, 0); err != nil {
		t.Errorf("a request whose caller has left was looked at: %v", err)
	}
}

func TestInbox(t *testing.T) {
	b := inbox{wake: make(chan struct{}, 1)}
	small := make([]raft.Message, maxInboxMessages+3)
	for i := range small {
		small[i].ReadRound = uint64(i)
	}
	if got := b.push(small); got != 3 {
		t.Errorf("dropped %d messages, want 3", got)
	}
	if got := b.take(10 * small[0].Size()); len(got) != 10 || got[9].ReadRound != 9 {
		t.Errorf("took %d messages", len(got))
	}
	select {
	case <-b.wake:
	default:
		t.Error("nothing says that more messages are waiting")
	}
	b.take(1 << 40)

	large := raft.Message{Snapshot: &raft.Snapshot{Data: make([]byte, maxInboxBytes)}}
	if got := b.push([]raft.Message{large, small[0]}); got != 1 {
		t.Errorf("dropped %d messages after a large one, want 1", got)
	}
	if got := b.take(1); len(got) != 1 || b.bytes != 0 {
		t.Errorf("took %d messages, %d bytes are left", len(got), b.bytes)
	}
}

func TestMetrics(t *testing.T) {
	n := newNetwork().start(t, 1, 1, newTestDisk(t))
	leaderOf(t, []*Node{n})
	mustPut(t, n, "k", "v")
	var w metrics.Writer
	n.WriteMetrics(&w)
	for _, want := range []string{
		"splitproof_is_leader 1\n", `splitproof_role{role="leader"} 1`, "splitproof_keys 1\n",
		"splitproof_elections_total 1\n", "splitproof_leader_changes_total 1\n", "splitproof_commit_index 2\n",
	} {
		if !strings.Contains(w.String(), want) {
			t.Errorf("missing %q in:\n%s", want, w.String())
		}
	}
	if strings.Contains(w.String(), "splitproof_fsyncs_total 0\n") || n.counters.flushes.Count() == 0 {
		t.Error("no syncs were counted")
	}
}
