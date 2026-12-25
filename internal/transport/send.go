package transport

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// peer is one other server. It has two lanes. A snapshot can take minutes to
// transfer, and if heartbeats had to wait behind it, the receiver would think
// that the leader is gone.
type peer struct {
	id    raft.NodeID
	url   string
	queue queue

	snapshots       chan raft.Message
	sendingSnapshot atomic.Bool

	sent, received, dropped, failures metrics.Counter
}

func newPeer(id raft.NodeID, url string) *peer {
	return &peer{
		id:        id,
		url:       url,
		queue:     queue{wake: make(chan struct{}, 1)},
		snapshots: make(chan raft.Message, 1),
	}
}

// queue holds the messages that wait for one peer.
type queue struct {
	mu       sync.Mutex
	messages []raft.Message
	bytes    int
	wake     chan struct{} // holds a token if there may be something to take
}

// push adds a message. If the queue is full it drops the oldest ones, which are
// the least useful, and returns how many that were.
func (q *queue) push(m raft.Message) (dropped int) {
	q.mu.Lock()
	q.messages = append(q.messages, m)
	q.bytes += m.Size()
	for len(q.messages) > maxQueuedMessages || q.bytes > maxQueuedBytes && len(q.messages) > 1 {
		q.bytes -= q.messages[0].Size()
		q.messages[0] = raft.Message{} // let go of its data
		q.messages = q.messages[1:]
		dropped++
	}
	q.mu.Unlock()
	select {
	case q.wake <- struct{}{}:
	default:
	}
	return dropped
}

// take removes the messages for one request: as many as fit into limit bytes,
// but at least one if there are any.
func (q *queue) take(limit int) []raft.Message {
	q.mu.Lock()
	defer q.mu.Unlock()
	n, size := 0, 0
	for n < len(q.messages) {
		s := q.messages[n].Size()
		if n > 0 && size+s > limit {
			break
		}
		size += s
		n++
	}
	batch := q.messages[:n:n]
	q.messages = q.messages[n:]
	q.bytes -= size
	if len(q.messages) == 0 {
		q.messages = nil
	}
	return batch
}

// sendMessages delivers everything except snapshots to one peer. Whatever
// piled up while one request was running goes into the next.
func (t *Transport) sendMessages(p *peer) {
	line := line{t: t, p: p}
	for {
		select {
		case <-t.ctx.Done():
			return
		case <-p.queue.wake:
		}
		for t.ctx.Err() == nil {
			batch := p.queue.take(maxBatch)
			if len(batch) == 0 {
				break
			}
			size := 0
			for _, m := range batch {
				size += m.Size()
			}
			// The buffer is not reused. The HTTP client may still read from it
			// after a request has failed.
			body := make([]byte, 0, size)
			for _, m := range batch {
				body = raft.AppendMessage(body, m)
			}
			line.finish(len(batch), t.post(p.url+messagesPath, body, t.messagesPatience))
		}
	}
}

// sendSnapshots delivers snapshots to one peer.
func (t *Transport) sendSnapshots(p *peer) {
	line := line{t: t, p: p}
	for {
		select {
		case <-t.ctx.Done():
			return
		case m := <-p.snapshots:
			var err error
			body := raft.AppendMessage(make([]byte, 0, m.Size()), m)
			if int64(len(body)) > t.maxSnapshotBody {
				// The peer would refuse it as well, after a long transfer.
				err = &refusal{http.StatusRequestEntityTooLarge, fmt.Sprintf("the snapshot has %d bytes, and the limit is %d", len(body), t.maxSnapshotBody)}
			} else {
				err = t.post(p.url+snapshotPath, body, t.snapshotPatience)
			}
			p.sendingSnapshot.Store(false)
			line.finish(1, err)
		}
	}
}

// line remembers how the last request went, to pace the next one and to log
// only what is new.
type line struct {
	t       *Transport
	p       *peer
	state   string
	backoff time.Duration
}

// finish counts and logs the outcome of a request, and waits a moment if it
// failed. The messages are not sent again: consensus repeats what is still
// needed, and by then it knows better what that is.
func (l *line) finish(messages int, err error) {
	if l.t.ctx.Err() != nil {
		return
	}
	state := "reachable"
	switch {
	case err == nil:
		l.p.sent.Add(messages)
	case isRefusal(err):
		state = "refusing"
	default:
		state = "unreachable"
	}
	if state != l.state {
		if err != nil {
			l.t.log.Warn("cannot send to peer", "peer", l.p.id, "url", l.p.url, "err", err)
		} else if l.state != "" {
			l.t.log.Info("peer is reachable again", "peer", l.p.id)
		}
		l.state = state
	}
	if err == nil {
		l.backoff = 0
		return
	}
	l.p.failures.Inc()
	l.p.dropped.Add(messages)
	l.backoff = min(max(2*l.backoff, minBackoff), maxBackoff)
	select {
	case <-l.t.ctx.Done():
	case <-time.After(l.backoff):
	}
}

// post sends one request and waits for the answer. It gives up when nothing
// has moved for as long as patience.
func (t *Transport) post(url string, body []byte, patience time.Duration) error {
	ctx, cancel := context.WithCancel(t.ctx)
	defer cancel()
	watch := time.AfterFunc(patience, cancel)
	defer watch.Stop()

	open := func() io.ReadCloser {
		return io.NopCloser(&progressReader{r: bytes.NewReader(body), moved: func() { watch.Reset(patience) }})
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, open())
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(body))
	// With this the client may use another connection when the one it kept
	// turns out to be closed.
	req.GetBody = func() (io.ReadCloser, error) { return open(), nil }
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set(headerProtocol, protocolVersion)
	req.Header.Set(headerCluster, t.cluster)
	req.Header.Set(headerFrom, strconv.FormatUint(uint64(t.id), 10))
	resp, err := t.client.Do(req)
	if err != nil {
		if ctx.Err() != nil && t.ctx.Err() == nil {
			return fmt.Errorf("no progress for %v", patience)
		}
		return err
	}
	defer resp.Body.Close()
	// Only a connection whose answer was read to the end can be used again.
	reason, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
	if resp.StatusCode != http.StatusNoContent {
		return &refusal{resp.StatusCode, strings.TrimSpace(string(reason))}
	}
	return nil
}

// progressReader calls moved whenever data passes through.
type progressReader struct {
	r     io.Reader
	moved func()
}

func (p *progressReader) Read(b []byte) (int, error) {
	p.moved()
	return p.r.Read(b)
}
