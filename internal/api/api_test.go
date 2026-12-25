package api

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/node"
	"github.com/Ken-Kanike/splitproof/internal/raft"
)

// fake applies commands to a store of its own, or fails with err.
type fake struct {
	machine *kv.Machine
	index   uint64
	err     error
	failed  error
	status  node.Status
	seen    []kv.Command
}

func (f *fake) Propose(ctx context.Context, c kv.Command) (kv.Result, uint64, error) {
	if _, ok := ctx.Deadline(); !ok {
		return kv.Result{}, 0, errors.New("the request has no time limit")
	}
	f.seen = append(f.seen, c)
	if err := c.Validate(); err != nil {
		return kv.Result{}, 0, err
	}
	if f.err != nil {
		return kv.Result{}, 0, f.err
	}
	f.index++
	return f.machine.Apply(f.index, c.Encode()), f.index, nil
}

func (f *fake) Read(_ context.Context, key string) (kv.Value, error) {
	return f.machine.Get(key), f.err
}

func (f *fake) Status() node.Status { return f.status }
func (f *fake) Err() error          { return f.failed }

func newServer(t *testing.T) (*fake, *httptest.Server) {
	t.Helper()
	f := &fake{machine: kv.New(), status: node.Status{
		Status: raft.Status{ID: 1, Role: raft.Follower, Term: 4, Leader: 2, LastIndex: 9, Committed: 8, Applied: 7, Snapshot: 6},
		Keys:   5,
	}}
	s := httptest.NewServer(New(Config{
		Node:    f,
		Clients: map[raft.NodeID]string{1: "http://one:8001", 2: "http://two:8001"},
		Peers:   map[raft.NodeID]string{2: "http://two:7001", 1: "http://one:7001", 3: "http://three:7001"},
		Timeout: time.Second, Version: "v1", Log: slog.New(slog.DiscardHandler),
		Metrics: []func(*metrics.Writer){func(w *metrics.Writer) { w.Counter("extra_total", "More.").Value(3) }},
	}))
	t.Cleanup(s.Close)
	return f, s
}

type result struct {
	status int
	header http.Header
	body   string
}

// call sends a request exactly as written. Headers are given as "Name: value".
func call(t *testing.T, s *httptest.Server, method, path, body string, headers ...string) result {
	t.Helper()
	req, err := http.NewRequest(method, s.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range headers {
		name, value, _ := strings.Cut(h, ": ")
		req.Header.Add(name, value)
	}
	resp, err := http.DefaultTransport.RoundTrip(req) // follows no redirects
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return result{resp.StatusCode, resp.Header, strings.TrimSpace(string(b))}
}

func (r result) want(t *testing.T, what string, status int, body string) {
	t.Helper()
	if r.status != status || r.body != body {
		t.Errorf("%s: got %d %s, want %d %s", what, r.status, r.body, status, body)
	}
}

// wantFailure checks an error answer, which must always have the same form.
func (r result) wantFailure(t *testing.T, what string, status int, code, applied string) {
	t.Helper()
	var f struct {
		Error   string     `json:"error"`
		Message string     `json:"message"`
		Applied string     `json:"applied"`
		Leader  *serverURL `json:"leader"`
	}
	if err := json.Unmarshal([]byte(r.body), &f, json.RejectUnknownMembers(true)); err != nil {
		t.Errorf("%s: %q is not an error answer: %v", what, r.body, err)
		return
	}
	if r.status != status || f.Error != code || f.Applied != applied || f.Message == "" {
		t.Errorf("%s: got %d %s, want %d %q with applied %q", what, r.status, r.body, status, code, applied)
	}
	if ct := r.header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("%s: content type %q", what, ct)
	}
	if retry := r.header.Get("Retry-After"); (retry != "") != (status == 503) {
		t.Errorf("%s: status %d with Retry-After %q", what, status, retry)
	}
}

func TestReadsAndWrites(t *testing.T) {
	_, s := newServer(t)
	call(t, s, "GET", "/v1/kv/a", "").wantFailure(t, "get a missing key", 404, "not_found", "")
	call(t, s, "PUT", "/v1/kv/a", `{"value":"<1>"}`).want(t, "put", 200, `{"ok":true,"index":1}`)
	call(t, s, "GET", "/v1/kv/a", "").want(t, "get", 200, `{"key":"a","value":"<1>"}`)
	call(t, s, "POST", "/v1/cas/a", `{"expect":"<1>","value":"2"}`).want(t, "cas that matches", 200, `{"swapped":true}`)
	call(t, s, "POST", "/v1/cas/a", `{"expect":"<1>","value":"3"}`).want(t, "cas that does not", 409, `{"swapped":false,"current":"2"}`)
	call(t, s, "POST", "/v1/cas/a", `{"expect":null,"value":"3"}`).want(t, "cas on a key that exists", 409, `{"swapped":false,"current":"2"}`)
	call(t, s, "DELETE", "/v1/kv/a", "").want(t, "delete", 200, `{"ok":true,"index":5}`)
	call(t, s, "POST", "/v1/cas/a", `{"expect":"2","value":"3"}`).want(t, "cas on a missing key", 409, `{"swapped":false,"current":null}`)
	call(t, s, "POST", "/v1/cas/a", `{"value":"","expect":null}`).want(t, "cas that creates", 200, `{"swapped":true}`)
	call(t, s, "GET", "/v1/kv/a", "").want(t, "an empty value is a value", 200, `{"key":"a","value":""}`)
	call(t, s, "HEAD", "/v1/kv/a", "").want(t, "head", 200, "")
}

// Every key that the store accepts must be reachable, and no request may end up
// at a key other than the one it names.
func TestKeysAreTakenLiterally(t *testing.T) {
	f, s := newServer(t)
	longest := strings.Repeat("é", kv.MaxKeyBytes/2)
	for path, key := range map[string]string{
		"a/b/c":                       "a/b/c",
		"a%2Fb":                       "a/b",
		"a//b/":                       "a//b/",
		"/":                           "/",
		"../../status":                "../../status",
		"%2E%2E/.":                    "../.",
		"what%3F":                     "what?",
		"100%25":                      "100%",
		"a+b%20c":                     "a+b c",
		"%00%0A":                      "\x00\n",
		"gr%C3%BC%C3%9Fe":             "grüße",
		strings.ToLower("%C3%A9"):     "é",
		strings.Repeat("%C3%A9", 512): longest,
	} {
		f.seen = nil
		got := call(t, s, "PUT", "/v1/kv/"+path, `{"value":"v"}`)
		if got.status != 200 || len(f.seen) != 1 || f.seen[0].Key != key {
			t.Errorf("%.50q: %d %s, commands %+v", path, got.status, got.body, f.seen)
		}
		var read struct{ Key, Value string }
		got = call(t, s, "GET", "/v1/kv/"+path, "")
		if err := json.Unmarshal([]byte(got.body), &read, json.MatchCaseInsensitiveNames(true)); err != nil || read.Key != key || read.Value != "v" {
			t.Errorf("%.50q: read %d %s", path, got.status, got.body)
		}
	}
	for what, path := range map[string]string{
		"no key": "", "a query": "what?", "a longer query": "a?b=c", "bytes that are not text": "%FF",
		"a long key": strings.Repeat("k", kv.MaxKeyBytes+1),
	} {
		f.seen = nil
		call(t, s, "GET", "/v1/kv/"+path, "").wantFailure(t, what, 400, "bad_key", "")
		call(t, s, "PUT", "/v1/kv/"+path, `{"value":"v"}`).wantFailure(t, what, 400, "bad_key", "no")
		call(t, s, "POST", "/v1/cas/"+path, `{"value":"v","expect":null}`).wantFailure(t, what, 400, "bad_key", "no")
		if len(f.seen) != 0 {
			t.Errorf("%s: %+v was proposed", what, f.seen)
		}
	}
}

func TestStrictBodies(t *testing.T) {
	f, s := newServer(t)
	for _, body := range []string{
		``, `null`, `[]`, `"v"`, `{`, `{}`, `{"value":null}`, `{"value":1}`, `{"Value":"v"}`, `{"value":"v","ttl":1}`,
		`{"value":"v"}{}`, `{"value":"v"} x`, `{"value":"v","value":"w"}`, `{"value":"\ud800"}`, "{\"value\":\"\xff\"}",
		"{\"\xff\":1}", `{"` + strings.Repeat("x", 100_000) + `":1}`,
	} {
		r := call(t, s, "PUT", "/v1/kv/a", body)
		r.wantFailure(t, fmt.Sprintf("put %.40q", body), 400, "bad_body", "no")
		if len(r.body) > 1000 {
			t.Errorf("put %.40q: the answer has %d bytes", body, len(r.body))
		}
	}
	for _, body := range []string{
		`{"value":"v"}`, `{"expect":null}`, `{"expect":1,"value":"v"}`, `{"expect":{"a":1},"value":"v"}`, `{"expect":"x","value":null}`,
	} {
		call(t, s, "POST", "/v1/cas/a", body).wantFailure(t, "cas "+body, 400, "bad_body", "no")
	}
	if len(f.seen) != 0 {
		t.Errorf("%+v was proposed", f.seen)
	}
}

func TestSizes(t *testing.T) {
	_, s := newServer(t)
	largest := strings.Repeat("x", kv.MaxValueBytes)
	call(t, s, "PUT", "/v1/kv/a", `{"value":"`+largest+`"}`).want(t, "the largest value", 200, `{"ok":true,"index":1}`)
	call(t, s, "PUT", "/v1/kv/a", `{"value":"`+strings.Repeat(`\u0001`, kv.MaxValueBytes)+`"}`).
		want(t, "the largest value in its longest spelling", 200, `{"ok":true,"index":2}`)
	call(t, s, "PUT", "/v1/kv/a", `{"value":"`+largest+`x"}`).wantFailure(t, "a larger value", 413, "too_large", "no")
	call(t, s, "PUT", "/v1/kv/a", strings.Repeat(" ", maxBodyPerValue+1)).wantFailure(t, "a larger body", 413, "too_large", "no")
	call(t, s, "POST", "/v1/cas/a", `{"value":"","expect":"`+largest+`x"}`).wantFailure(t, "a larger expected value", 413, "too_large", "no")
}

func TestSessions(t *testing.T) {
	f, s := newServer(t)
	call(t, s, "POST", "/v1/session", "").want(t, "open", 200, `{"session":1}`)
	first := []string{"Splitproof-Session: 1", "Splitproof-Seq: 1"}
	second := []string{"Splitproof-Session: 1", "Splitproof-Seq: 2"}
	create := `{"expect":null,"value":"mine"}`
	call(t, s, "POST", "/v1/cas/a", create, first...).want(t, "a write", 200, `{"swapped":true}`)
	call(t, s, "POST", "/v1/cas/a", create, first...).want(t, "its repetition", 200, `{"swapped":true}`)
	call(t, s, "POST", "/v1/cas/a", create, second...).want(t, "another write", 409, `{"swapped":false,"current":"mine"}`)
	call(t, s, "POST", "/v1/cas/a", create, first...).wantFailure(t, "an old write", 409, "superseded", "no")
	call(t, s, "DELETE", "/v1/kv/a", "", "Splitproof-Session: 99", "Splitproof-Seq: 1").wantFailure(t, "an unknown session", 410, "session_expired", "no")

	f.seen = nil
	for _, headers := range [][]string{
		{"Splitproof-Session: 1"}, {"Splitproof-Seq: 1"},
		{"Splitproof-Session: 1", "Splitproof-Seq: 0"}, {"Splitproof-Session: 0", "Splitproof-Seq: 3"},
		{"Splitproof-Session: 1", "Splitproof-Seq: -3"}, {"Splitproof-Session: x", "Splitproof-Seq: 3"},
		{"Splitproof-Session: 1", "Splitproof-Seq: 3", "Splitproof-Seq: 4"}, {"Splitproof-Session: 1", "Splitproof-Seq: "},
	} {
		call(t, s, "PUT", "/v1/kv/a", `{"value":"v"}`, headers...).wantFailure(t, fmt.Sprint(headers), 400, "bad_session", "no")
	}
	if len(f.seen) != 0 {
		t.Errorf("%+v was proposed", f.seen)
	}
}

func TestErrorsOfTheNode(t *testing.T) {
	f, s := newServer(t)
	for _, c := range []struct {
		err       error
		status    int
		code      string
		applied   string // of a write
		writeOnly bool
	}{
		{err: &node.NotLeaderError{Leader: 2}, status: 421, code: "not_leader", applied: "no"},
		{err: &node.NotLeaderError{Leader: 3}, status: 421, code: "not_leader", applied: "no"},
		{err: &node.NotLeaderError{}, status: 503, code: "no_leader", applied: "no"},
		{err: fmt.Errorf("%w: %w", node.ErrBusy, context.DeadlineExceeded), status: 503, code: "busy", applied: "no"},
		{err: node.ErrLost, status: 503, code: "retry", applied: "no", writeOnly: true},
		{err: node.ErrStopped, status: 503, code: "stopping", applied: "no"},
		{err: fmt.Errorf("%w: %w", node.ErrUnknown, context.DeadlineExceeded), status: 504, code: "outcome_unknown", applied: "unknown", writeOnly: true},
		{err: context.DeadlineExceeded, status: 504, code: "timeout", applied: "no"},
		{err: errors.New("surprise"), status: 500, code: "internal", applied: "no"},
	} {
		f.err = c.err
		put := call(t, s, "PUT", "/v1/kv/a", `{"value":"v"}`)
		put.wantFailure(t, "put: "+c.err.Error(), c.status, c.code, c.applied)
		answers := []result{put}
		if !c.writeOnly {
			get := call(t, s, "GET", "/v1/kv/a", "")
			get.wantFailure(t, "get: "+c.err.Error(), c.status, c.code, "")
			answers = append(answers, get)
		}
		for _, r := range answers {
			hint, header := "", ""
			var notLeader *node.NotLeaderError
			if errors.As(c.err, &notLeader) {
				switch notLeader.Leader {
				case 2:
					hint, header = `"leader":{"id":2,"url":"http://two:8001"}`, "http://two:8001"
				case 3: // nobody told this server where clients can reach it
					hint = `"leader":{"id":3}`
				}
			}
			if !strings.Contains(r.body, hint) || r.header.Get("Splitproof-Leader") != header || hint == "" && strings.Contains(r.body, "leader\":") {
				t.Errorf("%v: hint in %s, header %q", c.err, r.body, r.header.Get("Splitproof-Leader"))
			}
		}
	}
}

func TestPathsAndMethods(t *testing.T) {
	_, s := newServer(t)
	for _, path := range []string{"/", "/v1/kv", "/v1/cas", "/v1", "/v1/status/", "/healthz/x", "/v1/session/1"} {
		call(t, s, "GET", path, "").wantFailure(t, path, 404, "unknown_path", "")
	}
	for path, allowed := range map[string]string{
		"/v1/kv/a": "GET, HEAD, PUT, DELETE", "/v1/cas/a": "POST", "/v1/session": "POST",
		"/v1/status": "GET, HEAD", "/healthz": "GET, HEAD", "/metrics": "GET, HEAD",
	} {
		r := call(t, s, "PATCH", path, "")
		r.wantFailure(t, path, 405, "method_not_allowed", "")
		if got := r.header.Get("Allow"); got != allowed {
			t.Errorf("%s allows %q, want %q", path, got, allowed)
		}
	}
}

func TestWebPagesCannotWrite(t *testing.T) {
	f, s := newServer(t)
	call(t, s, "POST", "/v1/cas/a", `{"expect":null,"value":"v"}`, "Origin: https://example.com", "Content-Type: text/plain").
		wantFailure(t, "another origin", 403, "cross_origin", "")
	if len(f.seen) != 0 {
		t.Errorf("%+v was proposed", f.seen)
	}
	call(t, s, "PUT", "/v1/kv/a", `{"value":"v"}`, "Origin: "+s.URL).want(t, "the same origin", 200, `{"ok":true,"index":1}`)
}

func TestStatusHealthAndMetrics(t *testing.T) {
	f, s := newServer(t)
	r := call(t, s, "GET", "/v1/status", "")
	for _, want := range []string{
		`{"id":1,"role":"follower","term":4,"leader":{"id":2,"url":"http://two:8001"},"commit":8,"applied":7,"last_index":9,"snapshot_index":6,"keys":5,`,
		`"peers":[{"id":1,"url":"http://one:7001"},{"id":2,"url":"http://two:7001"},{"id":3,"url":"http://three:7001"}],"uptime_seconds":`, `"version":"v1"}`,
	} {
		if r.status != 200 || !strings.Contains(r.body, want) {
			t.Errorf("missing %s in %d %s", want, r.status, r.body)
		}
	}
	call(t, s, "GET", "/healthz", "").want(t, "health", 200, `{"ok":true,"ready":true}`)
	f.status.Leader = raft.None
	call(t, s, "GET", "/healthz", "").want(t, "health without a leader", 200, `{"ok":true,"ready":false}`)
	if r := call(t, s, "GET", "/v1/status", ""); !strings.Contains(r.body, `"leader":null`) {
		t.Errorf("status without a leader: %s", r.body)
	}
	f.failed = errors.New("disk on fire")
	call(t, s, "GET", "/healthz", "").wantFailure(t, "health after a failure", 503, "failed", "")

	call(t, s, "PUT", "/v1/kv/a", `{"value":"v"}`)
	call(t, s, "PUT", "/v1/kv/a", `oops`)
	call(t, s, "GET", "/v1/kv/a", "")
	call(t, s, "GET", "/v1/kv/b", "")
	r = call(t, s, "GET", "/metrics", "")
	for _, want := range []string{
		"# TYPE splitproof_requests_total counter\n" +
			`splitproof_requests_total{op="get",outcome="not_found"} 1` + "\n" +
			`splitproof_requests_total{op="get",outcome="ok"} 1` + "\n" +
			`splitproof_requests_total{op="put",outcome="bad_body"} 1` + "\n" +
			`splitproof_requests_total{op="put",outcome="ok"} 1` + "\n",
		`splitproof_request_duration_seconds_count{kind="read"} 2` + "\n",
		`splitproof_request_duration_seconds_count{kind="write"} 1` + "\n",
		`splitproof_build_info{version="v1"} 1` + "\n",
		"extra_total 3",
	} {
		if !strings.Contains(r.body, want) {
			t.Errorf("missing %q in:\n%s", want, r.body)
		}
	}
	if ct := r.header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain; version=0.0.4") {
		t.Errorf("content type %q", ct)
	}
}
