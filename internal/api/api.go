// Package api is the HTTP interface that clients use.
//
//	GET    /v1/kv/{key}    read a key
//	PUT    /v1/kv/{key}    {"value": "..."}
//	DELETE /v1/kv/{key}
//	POST   /v1/cas/{key}   {"expect": "..." or null, "value": "..."}
//	POST   /v1/session     open a session for safe retries
//	GET    /v1/status      what this server knows about itself
//	GET    /healthz        is the process fit to run?
//	GET    /metrics        counters in the Prometheus text format
//
// Everything after the prefix is the key, slashes included. Characters with a
// meaning in URLs, above all % and ?, have to be percent-encoded.
//
// # Reads
//
// A read returns the newest confirmed value, or 404. It never returns old data,
// not even from a leader that was replaced and has not noticed.
//
// # Writes
//
// A write is answered with 200 once a majority has it on disk. Every other
// answer to a write has a field "applied". If it says "no", nothing happened,
// and it is safe to try again. If it says "unknown", the write may have been
// applied, or may still be. Sending it again could then apply it twice.
//
// # Sessions
//
// A session makes it safe to repeat a write. The client opens one, and sends
// each write with the headers Splitproof-Session and Splitproof-Seq. It numbers
// its writes 1, 2, 3 and so on, and finishes one before it starts the next. To
// repeat a write it sends the same number again. The servers then apply it at
// most once and give every copy the same answer.
//
// Servers remember a limited number of sessions and forget the one that was
// idle for longest. A write in a forgotten session is refused with 410. That
// says nothing about earlier copies of the same write.
package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/node"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

const (
	kvPrefix  = "/v1/kv/"
	casPrefix = "/v1/cas/"

	// HeaderSession and HeaderSeq mark a write that may be repeated.
	HeaderSession = "Splitproof-Session"
	HeaderSeq     = "Splitproof-Seq"
	// HeaderLeader holds the address of the leader in an answer from a server
	// that is not.
	HeaderLeader = "Splitproof-Leader"
)

// Node is the server that this interface gives access to.
type Node interface {
	Propose(context.Context, kv.Command) (result kv.Result, index uint64, err error)
	Read(context.Context, string) (kv.Value, error)
	Status() node.Status
	Err() error
}

// Config describes the interface of one server.
type Config struct {
	Node Node
	// Clients holds the URLs at which clients reach each server. A server
	// that is missing here can only be named by its ID.
	Clients map[raft.NodeID]string
	// Peers holds the URLs that the servers use among themselves. They are
	// only shown.
	Peers map[raft.NodeID]string
	// Timeout is how long a request may wait for the cluster.
	Timeout time.Duration
	Version string
	Log     *slog.Logger
	// Metrics add the counters of other parts of the server to the page.
	Metrics []func(*metrics.Writer)
}

type server struct {
	Config
	started  time.Time
	counters counters
}

// New returns the handler for all paths above.
func New(cfg Config) http.Handler {
	s := &server{Config: cfg, started: time.Now(), counters: newCounters()}
	// The interface has no passwords, and it often listens on a developer's own
	// machine. Without this check, any web page open in a browser there could
	// send writes to it.
	guard := http.NewCrossOriginProtection()
	guard.SetDenyHandler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		s.send(w, &failure{status: http.StatusForbidden, Code: "cross_origin", Message: "Web pages from another origin may not change anything here."})
	}))
	return guard.Handler(s)
}

// ServeHTTP finds the handler for a path. http.ServeMux is not used, because it
// tidies up paths: it would redirect /v1/kv/a//b to /v1/kv/a/b, which is a
// different key.
func (s *server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path
	if key, ok := strings.CutPrefix(path, kvPrefix); ok {
		switch r.Method {
		case http.MethodGet, http.MethodHead:
			s.handle(w, r, "get", key, s.get)
		case http.MethodPut:
			s.handle(w, r, "put", key, s.put)
		case http.MethodDelete:
			s.handle(w, r, "delete", key, s.delete)
		default:
			s.wrongMethod(w, "GET, HEAD, PUT, DELETE")
		}
		return
	}
	if key, ok := strings.CutPrefix(path, casPrefix); ok {
		if r.Method != http.MethodPost {
			s.wrongMethod(w, "POST")
			return
		}
		s.handle(w, r, "cas", key, s.compareAndSwap)
		return
	}
	if path == "/v1/session" {
		if r.Method != http.MethodPost {
			s.wrongMethod(w, "POST")
			return
		}
		s.handle(w, r, "session", "", s.openSession)
		return
	}
	show := map[string]http.HandlerFunc{"/v1/status": s.showStatus, "/healthz": s.showHealth, "/metrics": s.showMetrics}[path]
	switch {
	case show == nil:
		s.send(w, &failure{status: http.StatusNotFound, Code: "unknown_path", Message: "There is nothing at this path. Keys are under " + kvPrefix + "."})
	case r.Method != http.MethodGet && r.Method != http.MethodHead:
		s.wrongMethod(w, "GET, HEAD")
	default:
		show(w, r)
	}
}

func (s *server) wrongMethod(w http.ResponseWriter, allowed string) {
	w.Header().Set("Allow", allowed)
	s.send(w, &failure{status: http.StatusMethodNotAllowed, Code: "method_not_allowed", Message: "This path accepts only " + allowed + "."})
}

// operation carries out one request on a key. Its error is a *failure or comes
// from the node.
type operation func(w http.ResponseWriter, r *http.Request, key string) (answer any, err error)

// handle runs an operation, answers the client and counts the outcome.
func (s *server) handle(w http.ResponseWriter, r *http.Request, op, key string, do operation) {
	started := time.Now()
	answer, err := do(w, r, key)
	code := "ok"
	if err != nil {
		f := s.explain(err, op != "get")
		code, answer = f.Code, f
	}
	took := time.Since(started)
	s.counters.count(op, code, took)
	s.Log.Debug("request", "op", op, "outcome", code, "took", took, "remote", r.RemoteAddr)
	s.send(w, answer)
}

// send writes an answer as JSON.
func (s *server) send(w http.ResponseWriter, answer any) {
	status := http.StatusOK
	h := w.Header()
	switch a := answer.(type) {
	case *failure:
		status = a.status
		if a.Leader != nil && a.Leader.URL != "" {
			h.Set(HeaderLeader, a.Leader.URL)
		}
		if status == http.StatusServiceUnavailable {
			h.Set("Retry-After", "1")
		}
	case swap:
		if !a.Swapped {
			status = http.StatusConflict
		}
	}
	b, err := json.Marshal(answer)
	if err != nil {
		// Every text in an answer was checked on its way in, so this is a
		// mistake in this package.
		s.Log.Error("cannot encode an answer", "err", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	h.Set("Content-Type", "application/json")
	h.Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n')) // fails only if the client is gone
}

type serverURL struct {
	ID  raft.NodeID `json:"id"`
	URL string      `json:"url,omitempty"`
}

func (s *server) showStatus(w http.ResponseWriter, _ *http.Request) {
	st := s.Node.Status()
	answer := struct {
		ID       raft.NodeID `json:"id"`
		Role     string      `json:"role"`
		Term     uint64      `json:"term"`
		Leader   *serverURL  `json:"leader"`
		Commit   uint64      `json:"commit"`
		Applied  uint64      `json:"applied"`
		Last     uint64      `json:"last_index"`
		Snapshot uint64      `json:"snapshot_index"`
		Keys     int         `json:"keys"`
		Peers    []serverURL `json:"peers"`
		Uptime   float64     `json:"uptime_seconds"`
		Version  string      `json:"version"`
	}{
		ID: st.ID, Role: st.Role.String(), Term: st.Term, Leader: s.leader(st.Leader),
		Commit: st.Committed, Applied: st.Applied, Last: st.LastIndex, Snapshot: st.Snapshot,
		Keys: st.Keys, Uptime: time.Since(s.started).Seconds(), Version: s.Version,
	}
	for _, id := range slices.Sorted(maps.Keys(s.Peers)) {
		answer.Peers = append(answer.Peers, serverURL{id, s.Peers[id]})
	}
	s.send(w, answer)
}

// leader names a server for a client, or returns nil if there is none.
func (s *server) leader(id raft.NodeID) *serverURL {
	if id == raft.None {
		return nil
	}
	return &serverURL{id, s.Clients[id]}
}

// showHealth answers 200 if the process runs and its storage works. That is
// what a supervisor should ask before it restarts a server. It does not mean
// that the cluster has a majority: restarting a healthy server because others
// are down would only make things worse. The field "ready" says whether this
// server knows a leader.
func (s *server) showHealth(w http.ResponseWriter, _ *http.Request) {
	if err := s.Node.Err(); err != nil {
		s.send(w, &failure{status: http.StatusServiceUnavailable, Code: "failed", Message: "This server has stopped: " + err.Error()})
		return
	}
	s.send(w, struct {
		OK    bool `json:"ok"`
		Ready bool `json:"ready"`
	}{true, s.Node.Status().Leader != raft.None})
}

func (s *server) showMetrics(w http.ResponseWriter, _ *http.Request) {
	var page metrics.Writer
	page.Gauge("splitproof_build_info", "Always 1. The label has the version.").Value(1, "version", s.Version)
	page.Gauge("splitproof_uptime_seconds", "Time since the server started.").Seconds(time.Since(s.started))
	s.counters.write(&page)
	for _, add := range s.Metrics {
		add(&page)
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(page.String()))
}

// failure is the body of every answer that reports a problem.
type failure struct {
	status int
	// Code never changes, so programs can rely on it.
	Code string `json:"error"`
	// Message is a sentence for people.
	Message string `json:"message"`
	// Applied says what became of a write: "no" or "unknown".
	Applied string     `json:"applied,omitempty"`
	Leader  *serverURL `json:"leader,omitempty"`
}

func (f *failure) Error() string { return f.Code + ": " + f.Message }

// explain turns an error of an operation into an answer.
func (s *server) explain(err error, write bool) *failure {
	var (
		f         *failure
		notLeader *node.NotLeaderError
	)
	switch {
	case errors.As(err, &f):
	case errors.As(err, &notLeader) && notLeader.Leader != raft.None:
		f = &failure{status: http.StatusMisdirectedRequest, Code: "not_leader", Leader: s.leader(notLeader.Leader),
			Message: fmt.Sprintf("Only the leader can answer this. It is server %d.", notLeader.Leader)}
	case errors.Is(err, node.ErrNotLeader):
		f = &failure{status: http.StatusServiceUnavailable, Code: "no_leader",
			Message: "There is no leader at the moment, as far as this server knows. An election usually takes about a second."}
	case errors.Is(err, node.ErrUnknown):
		return &failure{status: http.StatusGatewayTimeout, Code: "outcome_unknown", Applied: "unknown",
			Message: "The cluster did not confirm this write in time. It may have been applied, or may still be. Only a write in a session can be repeated safely."}
	case errors.Is(err, node.ErrLost):
		f = &failure{status: http.StatusServiceUnavailable, Code: "retry",
			Message: "The leader changed and this write was dropped. It was not applied and never will be."}
	case errors.Is(err, node.ErrBusy):
		f = &failure{status: http.StatusServiceUnavailable, Code: "busy",
			Message: "The server has too much to do and did not look at this request."}
	case errors.Is(err, node.ErrStopped):
		f = &failure{status: http.StatusServiceUnavailable, Code: "stopping",
			Message: "This server is shutting down and did not look at this request."}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		f = &failure{status: http.StatusGatewayTimeout, Code: "timeout",
			Message: "No majority of servers confirmed in time that the answer is current."}
	default:
		s.Log.Error("unexpected error", "err", err)
		f = &failure{status: http.StatusInternalServerError, Code: "internal", Message: "Something is wrong inside this server. Its log says more."}
	}
	if write && f.Applied == "" {
		f.Applied = "no"
	}
	return f
}
