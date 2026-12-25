package transport

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// Handler accepts messages from the other servers and passes them to receive,
// which must not block. The messages of one request all come from one sender.
//
// The handler sets its own deadlines for reading and writing. The http.Server
// around it needs only a limit for headers and for idle connections.
func (t *Transport) Handler(receive func([]raft.Message)) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+messagesPath, func(w http.ResponseWriter, r *http.Request) {
		t.accept(w, r, maxMessagesBody, t.messagesPatience, receive)
	})
	mux.HandleFunc("POST "+snapshotPath, func(w http.ResponseWriter, r *http.Request) {
		t.accept(w, r, t.maxSnapshotBody, t.snapshotPatience, receive)
	})
	return mux
}

func (t *Transport) accept(w http.ResponseWriter, r *http.Request, limit int64, patience time.Duration, receive func([]raft.Message)) {
	p, status, err := t.checkSender(r)
	if err != nil {
		t.refuse(w, r, status, err)
		return
	}
	if r.ContentLength > limit {
		t.refuse(w, r, http.StatusRequestEntityTooLarge, fmt.Errorf("the body has %d bytes, and the limit is %d", r.ContentLength, limit))
		return
	}
	body, err := readBody(w, r, limit, patience)
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			t.refuse(w, r, http.StatusRequestEntityTooLarge, err)
			return
		}
		t.refuse(w, r, http.StatusBadRequest, err)
		return
	}
	messages, err := t.decode(body, p.id)
	if err != nil {
		t.refuse(w, r, http.StatusBadRequest, err)
		return
	}
	p.received.Add(len(messages))
	receive(messages)
	w.WriteHeader(http.StatusNoContent)
}

// checkSender finds out whether the request comes from a member of this
// cluster, before anything of its body is read.
func (t *Transport) checkSender(r *http.Request) (*peer, int, error) {
	if v := r.Header.Get(headerProtocol); v != protocolVersion {
		return nil, http.StatusBadRequest, fmt.Errorf("this server speaks version %s of the protocol, not %q", protocolVersion, v)
	}
	if c := r.Header.Get(headerCluster); c != t.cluster {
		return nil, http.StatusForbidden, fmt.Errorf("server %d has a different list of servers (%s) than the sender (%q): the -peers flag must be the same everywhere", t.id, t.cluster, c)
	}
	id, err := strconv.ParseUint(r.Header.Get(headerFrom), 10, 64)
	if p := t.peers[raft.NodeID(id)]; err == nil && p != nil {
		return p, 0, nil
	}
	if err == nil && raft.NodeID(id) == t.id {
		return nil, http.StatusForbidden, fmt.Errorf("both servers have the ID %d", id)
	}
	return nil, http.StatusForbidden, fmt.Errorf("server %q is not a member of the cluster", r.Header.Get(headerFrom))
}

func readBody(w http.ResponseWriter, r *http.Request, limit int64, patience time.Duration) ([]byte, error) {
	control := http.NewResponseController(w)
	// The deadlines move along with the data. An error only means that the
	// connection has none, which is the case in some tests.
	extend := func() {
		deadline := time.Now().Add(patience)
		_ = control.SetReadDeadline(deadline)
		_ = control.SetWriteDeadline(deadline)
	}
	defer extend() // for the answer
	var b bytes.Buffer
	// The announced length is only a claim, so no more than a little memory is
	// set aside for it. The rest is allocated as the data arrives.
	b.Grow(int(min(max(r.ContentLength, 0), 1<<20)) + bytes.MinRead)
	_, err := b.ReadFrom(&progressReader{r: http.MaxBytesReader(w, r.Body, limit), moved: extend})
	return b.Bytes(), err
}

// decode reads all messages of a body. A single bad one means that the body
// cannot be trusted, so then none of them counts.
func (t *Transport) decode(body []byte, from raft.NodeID) ([]raft.Message, error) {
	if len(body) == 0 {
		return nil, errors.New("the body is empty")
	}
	var messages []raft.Message
	for len(body) > 0 {
		m, rest, err := raft.DecodeMessage(body)
		if err != nil {
			return nil, fmt.Errorf("message %d: %w", len(messages)+1, err)
		}
		if m.From != from || m.To != t.id {
			return nil, fmt.Errorf("message %d is from server %d to server %d, but the request is from %d to %d", len(messages)+1, m.From, m.To, from, t.id)
		}
		messages = append(messages, m)
		body = rest
	}
	return messages, nil
}

// refuse answers a request that this server does not accept. The sender logs
// the reason once, so here it is only worth a line for debugging.
func (t *Transport) refuse(w http.ResponseWriter, r *http.Request, status int, err error) {
	t.log.Debug("refused messages", "remote", r.RemoteAddr, "status", status, "reason", err)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(status)
	_, _ = io.WriteString(w, err.Error()+"\n")
}
