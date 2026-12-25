// Package transport carries consensus messages between servers over HTTP.
//
// Consensus copes with messages that are lost, late or repeated. It does not
// cope with a server that stands still. So everything here would rather lose a
// message than wait: sending never blocks, and a peer that is slow or gone
// costs nobody but itself.
//
// # Protocol
//
//	POST /raft/v1/messages   one or more messages, up to 8 MiB
//	POST /raft/v1/snapshot   one snapshot message, up to 1 GiB
//
// The body holds messages in the encoding of package raft, one directly after
// the other. Three headers say where they come from: Splitproof-Protocol is the
// version of this protocol, Splitproof-Cluster a fingerprint of the list of
// servers, and Splitproof-From the ID of the sender.
//
// The answer is 204 as soon as the messages are decoded and handed over. It
// does not promise that anything was done with them. Where that matters, there
// is a message of its own that says so.
//
// Nothing here proves who the sender is. The fingerprint catches mistakes, not
// attackers, so the port must only be reachable for the other servers.
package transport

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

const (
	protocolVersion = "1"

	messagesPath = "/raft/v1/messages"
	snapshotPath = "/raft/v1/snapshot"

	headerProtocol = "Splitproof-Protocol"
	headerCluster  = "Splitproof-Cluster"
	headerFrom     = "Splitproof-From"

	// maxBatch is how much a sender puts into one request. The receiver takes
	// twice as much, because a single message can be larger than a batch.
	maxBatch        = 4 << 20
	maxMessagesBody = 2 * maxBatch
	maxSnapshotBody = 1 << 30

	// A queue has room for everything that a leader sends to one follower
	// before it waits for an answer. Whatever is older than that is stale by
	// the time the peer comes back.
	maxQueuedMessages = 512
	maxQueuedBytes    = 48 << 20

	// A request is given up when no bytes have moved for this long. A limit on
	// the whole request would have to guess how fast the network is.
	messagesPatience = 2 * time.Second
	snapshotPatience = 10 * time.Second

	// After a failure the sender waits a moment. The longest wait is about as
	// long as the time between two heartbeats, so that a peer that comes back
	// hears from the leader before it starts an election.
	minBackoff = 5 * time.Millisecond
	maxBackoff = 80 * time.Millisecond
)

// Config describes one end of the connections between servers.
type Config struct {
	// ID is this server.
	ID raft.NodeID
	// Peers holds the base URL of every server in the cluster, including this
	// one. It must be the same list everywhere.
	Peers map[raft.NodeID]string
	Log   *slog.Logger
}

// Transport sends messages to the other servers and receives theirs.
type Transport struct {
	id      raft.NodeID
	cluster string
	peers   map[raft.NodeID]*peer
	client  *http.Client
	log     *slog.Logger

	// ctx ends when Close is called.
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	// These are fields so that tests need not wait for the real ones.
	messagesPatience, snapshotPatience time.Duration
	maxSnapshotBody                    int64
}

// New starts the senders. The caller must call Close in the end.
func New(cfg Config) (*Transport, error) {
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("transport: server %d is not in the list of peers", cfg.ID)
	}
	t := &Transport{
		id:    cfg.ID,
		peers: map[raft.NodeID]*peer{},
		client: &http.Client{
			Transport: &http.Transport{
				// Servers of one cluster talk to each other directly, whatever
				// proxy the environment recommends for the rest of the world.
				Proxy:       nil,
				DialContext: (&net.Dialer{Timeout: time.Second, KeepAlive: 15 * time.Second}).DialContext,
				// One connection for messages and one for snapshots.
				MaxIdleConnsPerHost: 2,
				// Shorter than the receiver's limit. If both sides gave up on
				// an idle connection at the same moment, a request could be
				// lost, and it might be the one that asks for a vote.
				IdleConnTimeout:    time.Minute,
				DisableCompression: true,
			},
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		log:              cfg.Log,
		messagesPatience: messagesPatience,
		snapshotPatience: snapshotPatience,
		maxSnapshotBody:  maxSnapshotBody,
	}
	urls := make(map[raft.NodeID]string, len(cfg.Peers))
	for id, raw := range cfg.Peers {
		u, err := ParseURL(raw)
		if err != nil {
			return nil, fmt.Errorf("transport: server %d: %w", id, err)
		}
		urls[id] = u
		if id != cfg.ID {
			t.peers[id] = newPeer(id, u)
		}
	}
	t.cluster = fingerprint(urls)
	t.ctx, t.cancel = context.WithCancel(context.Background())
	for _, p := range t.peers {
		t.wg.Go(func() { t.sendMessages(p) })
		t.wg.Go(func() { t.sendSnapshots(p) })
	}
	return t, nil
}

// ParseURL checks the base URL of a server and returns it in the one spelling
// that everything else uses.
func ParseURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	switch {
	case u.Scheme != "http" && u.Scheme != "https":
		return "", fmt.Errorf("%q must begin with http:// or https://", raw)
	case u.Hostname() == "":
		return "", fmt.Errorf("%q has no host", raw)
	case u.User != nil || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.Fragment != "":
		return "", fmt.Errorf("%q must be only a scheme, a host and a port", raw)
	}
	return u.Scheme + "://" + strings.ToLower(u.Host), nil
}

// fingerprint is a short name for a list of servers. Two lists that differ in
// any ID or address have different ones.
func fingerprint(urls map[raft.NodeID]string) string {
	h := sha256.New()
	for _, id := range slices.Sorted(maps.Keys(urls)) {
		fmt.Fprintf(h, "%d=%s\n", id, urls[id])
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

// Close stops the senders and drops what is still queued.
func (t *Transport) Close() {
	t.cancel()
	t.wg.Wait()
	t.client.CloseIdleConnections()
}

// Send queues messages for their receivers and returns at once.
func (t *Transport) Send(messages []raft.Message) {
	for _, m := range messages {
		p := t.peers[m.To]
		switch {
		case p == nil:
			t.log.Error("message for an unknown server", "to", m.To)
		case m.Type == raft.MsgSnapshot:
			// One snapshot at a time is enough. If this one is refused and the
			// other fails, consensus sends the next one a little later.
			if p.sendingSnapshot.CompareAndSwap(false, true) {
				p.snapshots <- m
			} else {
				p.dropped.Inc()
			}
		default:
			p.dropped.Add(p.queue.push(m))
		}
	}
}

// WriteMetrics adds this package's counters to a page.
func (t *Transport) WriteMetrics(w *metrics.Writer) {
	for _, m := range []struct {
		name, help string
		value      func(*peer) uint64
	}{
		{"splitproof_raft_messages_sent_total", "Consensus messages that a peer accepted.", func(p *peer) uint64 { return p.sent.Value() }},
		{"splitproof_raft_messages_received_total", "Consensus messages that arrived from a peer.", func(p *peer) uint64 { return p.received.Value() }},
		{"splitproof_raft_messages_dropped_total", "Consensus messages that never reached a peer. The protocol repeats what matters.", func(p *peer) uint64 { return p.dropped.Value() }},
		{"splitproof_raft_send_failures_total", "Requests to a peer that failed.", func(p *peer) uint64 { return p.failures.Value() }},
	} {
		w.Counter(m.name, m.help)
		for _, id := range slices.Sorted(maps.Keys(t.peers)) {
			w.Value(m.value(t.peers[id]), "peer", strconv.FormatUint(uint64(id), 10))
		}
	}
}

// refusal is an answer from a peer that does not want our messages.
type refusal struct {
	status int
	reason string
}

func (e *refusal) Error() string {
	return fmt.Sprintf("the peer refused the messages with status %d: %s", e.status, e.reason)
}

func isRefusal(err error) bool {
	var r *refusal
	return errors.As(err, &r)
}
