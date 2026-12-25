// Package client talks to a Splitproof cluster.
//
// The network can fail after a request was sent and before its answer came
// back. The client then cannot know whether the servers acted on it. So every
// operation has one of three outcomes: it was done, it was refused and nothing
// happened (ErrRefused), or nobody knows (ErrUnknown). A program that treats
// the third like the second will sooner or later do something twice.
//
// The client makes the third outcome rare. It sends every write in a session,
// which lets it repeat the write until the answer is certain, and the servers
// apply it once at most. Only when time runs out first is the outcome unknown.
package client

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
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrRefused means that the operation did not happen and never will.
	ErrRefused = errors.New("refused")
	// ErrUnknown means that the write may have happened, or may still happen.
	ErrUnknown = errors.New("outcome unknown")
)

// Config describes a client.
type Config struct {
	// Servers holds the client URLs of the servers, in any order. One that
	// works is enough to find the leader, if the servers know their -clients.
	Servers []string
	// AttemptTimeout is how long to wait for one answer before asking again,
	// perhaps somewhere else. Zero means two seconds.
	AttemptTimeout time.Duration
	// Transport can be shared by many clients. Nil means a new one.
	Transport http.RoundTripper
}

// Client does one operation at a time. Several goroutines may use it, but they
// wait for each other, because the writes of a session have an order. For more
// speed, give each goroutine a client of its own and let them share a
// Transport.
type Client struct {
	servers []string
	timeout time.Duration
	http    http.Client

	// turn holds one token, which the running operation takes. Unlike with a
	// mutex, a caller can stop waiting for it.
	turn chan struct{}

	// The rest belongs to whoever has the token.
	target       string // the server that answered last
	session, seq uint64
}

// New creates a client. It does not contact any server yet.
func New(cfg Config) (*Client, error) {
	c := &Client{timeout: cfg.AttemptTimeout, turn: make(chan struct{}, 1)}
	for _, s := range cfg.Servers {
		u, err := parseURL(s)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(c.servers, u) {
			c.servers = append(c.servers, u)
		}
	}
	if len(c.servers) == 0 {
		return nil, errors.New("client: no servers are given")
	}
	if c.timeout <= 0 {
		c.timeout = 2 * time.Second
	}
	c.target = c.servers[rand.IntN(len(c.servers))]
	c.http.Transport = cfg.Transport
	if c.http.Transport == nil {
		c.http.Transport = NewTransport(1)
	}
	c.http.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c.turn <- struct{}{}
	return c, nil
}

// NewTransport returns a transport that keeps enough connections open for the
// given number of clients.
func NewTransport(clients int) *http.Transport {
	return &http.Transport{
		// A database is usually on the same network. A proxy that is meant for
		// the internet would only get in the way.
		Proxy:               nil,
		DialContext:         (&net.Dialer{Timeout: time.Second}).DialContext,
		MaxIdleConnsPerHost: max(clients, 1),
		// Less than the servers' own limit, so that they do not close a
		// connection just when a request goes out on it.
		IdleConnTimeout:    time.Minute,
		DisableCompression: true,
	}
}

func parseURL(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("client: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" || u.Host == "" || strings.Trim(u.Path, "/") != "" || u.RawQuery != "" || u.User != nil {
		return "", fmt.Errorf("client: %q is not of the form http://host:port", raw)
	}
	return u.Scheme + "://" + strings.ToLower(u.Host), nil
}

// Get returns the current value of a key. It reports false if the key does not
// exist.
func (c *Client) Get(ctx context.Context, key string) (value string, ok bool, err error) {
	if err := c.begin(ctx); err != nil {
		return "", false, err
	}
	defer c.end()
	a, _, err := c.repeat(ctx, request{method: http.MethodGet, path: "/v1/kv/" + url.PathEscape(key)})
	if err != nil {
		return "", false, err
	}
	if a.Value == nil {
		return "", false, nil
	}
	return *a.Value, true, nil
}

// Put sets a key.
func (c *Client) Put(ctx context.Context, key, value string) error {
	_, err := c.write(ctx, http.MethodPut, "/v1/kv/"+url.PathEscape(key), map[string]string{"value": value})
	return err
}

// Delete removes a key. It is not an error if the key does not exist.
func (c *Client) Delete(ctx context.Context, key string) error {
	_, err := c.write(ctx, http.MethodDelete, "/v1/kv/"+url.PathEscape(key), nil)
	return err
}

// CompareAndSwap sets a key if it holds what is expected, where nil stands for
// a key that does not exist. If the key holds something else, nothing changes,
// and current is what it holds.
func (c *Client) CompareAndSwap(ctx context.Context, key string, expect *string, value string) (swapped bool, current *string, err error) {
	a, err := c.write(ctx, http.MethodPost, "/v1/cas/"+url.PathEscape(key), map[string]*string{"expect": expect, "value": &value})
	if err != nil {
		return false, nil, err
	}
	return a.Swapped != nil && *a.Swapped, a.Current, nil
}

// begin waits until no other operation is running.
func (c *Client) begin(ctx context.Context) error {
	select {
	case <-c.turn:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%w: another operation of this client was still running", ErrRefused)
	}
}

func (c *Client) end() { c.turn <- struct{}{} }

// write carries out a write once and only once.
func (c *Client) write(ctx context.Context, method, path string, body any) (answer, error) {
	r := request{method: method, path: path}
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return answer{}, fmt.Errorf("%w: %w", ErrRefused, err) // text that is not UTF-8
		}
		r.body = b
	}
	if err := c.begin(ctx); err != nil {
		return answer{}, err
	}
	defer c.end()
	for first := true; ; first = false {
		if err := c.openSession(ctx); err != nil {
			return answer{}, err
		}
		// Every write gets a number of its own, even after one that failed. If
		// that one is still on its way, this one makes the servers ignore it.
		c.seq++
		r.session, r.seq = c.session, c.seq
		a, open, err := c.repeat(ctx, r)
		if a.Code != "session_expired" {
			return a, err
		}
		// The servers have forgotten the session, because so many others were
		// used since. A new session knows nothing of the copies that were sent
		// under the old one. So only a write that certainly did not happen may
		// move to a new session, or it could happen twice.
		c.session, c.seq = 0, 0
		if open || !first {
			return answer{}, err
		}
	}
}

// openSession makes sure that there is a session. It may ask several times. Only
// the session from the answer that it returns with is ever used. The others are
// forgotten by the servers in time.
func (c *Client) openSession(ctx context.Context) error {
	if c.session != 0 {
		return nil
	}
	a, _, err := c.repeat(ctx, request{method: http.MethodPost, path: "/v1/session"})
	if err != nil {
		// The write itself was not sent yet, so its outcome is certain.
		return fmt.Errorf("%w: cannot open a session: %s", ErrRefused, a.reason())
	}
	c.session, c.seq = a.Session, 0
	return nil
}

// request is one operation. It can be sent any number of times.
type request struct {
	method, path string
	body         []byte
	session, seq uint64
}

// answer is what one attempt led to.
type answer struct {
	verdict verdict
	err     error // if there was no answer at all

	// The fields of all possible answers.
	Value   *string `json:"value"`
	Swapped *bool   `json:"swapped"`
	Current *string `json:"current"`
	Session uint64  `json:"session"`
	OK      bool    `json:"ok"`
	Code    string  `json:"error"`
	Message string  `json:"message"`
	Applied string  `json:"applied"`
	Leader  *struct {
		URL string `json:"url"`
	} `json:"leader"`
}

func (a answer) reason() string {
	if a.err != nil {
		return a.err.Error()
	}
	return a.Message
}

type verdict int

const (
	// done means that the answer is final and good.
	done verdict = iota
	// rejected means that asking again would lead to the same refusal.
	rejected
	// tryAgain means that this attempt did nothing, but another one might.
	tryAgain
	// lost means that nobody knows what this attempt did.
	lost
)

// repeat sends a request until the answer is certain or ctx ends. It goes from
// server to server and follows their hints. Only after a round in which every
// server was asked does it pause.
//
// open reports whether some attempt may have taken effect without an answer.
// If there is an error, it says so as well: ErrUnknown if open, or else
// ErrRefused.
func (c *Client) repeat(ctx context.Context, r request) (a answer, open bool, err error) {
	fail := func(why string) (answer, bool, error) {
		if open {
			return a, open, fmt.Errorf("%w: %s", ErrUnknown, why)
		}
		return a, open, fmt.Errorf("%w: %s", ErrRefused, why)
	}
	pause := 10 * time.Millisecond
	asked := map[string]bool{}
	for {
		previous := a
		a = c.attempt(ctx, r)
		if a.err != nil && ctx.Err() != nil && previous.reason() != "" {
			// Time ran out during this attempt. Why the one before it failed
			// says more about the problem.
			previous.verdict, a = a.verdict, previous
		}
		switch a.verdict {
		case done:
			return a, open, nil
		case rejected:
			switch a.Code {
			case "too_large", "bad_key", "bad_body":
				// Every server judges the content alike, so the earlier copies
				// were refused as well. A server may close the connection
				// before it has read all of a body that is too large, and then
				// its first refusal never gets here.
				open = false
			}
			return fail(a.Message)
		case lost:
			open = open || r.method != http.MethodGet // a read has no effect
		}
		if ctx.Err() != nil {
			return fail("out of time; the last problem was: " + a.reason())
		}
		asked[c.target] = true
		if next := c.next(a, asked); next != "" {
			c.target = next
			continue
		}
		clear(asked)
		// The random part keeps many clients from coming back all at once.
		select {
		case <-ctx.Done():
			return fail("out of time; the last problem was: " + a.reason())
		case <-time.After(pause/2 + rand.N(pause)):
		}
		pause = min(2*pause, 200*time.Millisecond)
	}
}

// next picks the server to ask after a failed attempt: the leader if the answer
// named one, or else any that was not asked in this round. It returns "" if
// there is none left.
func (c *Client) next(a answer, asked map[string]bool) string {
	if a.Leader != nil {
		if u, err := parseURL(a.Leader.URL); err == nil && !asked[u] {
			return u
		}
	}
	for _, s := range c.servers {
		if !asked[s] {
			return s
		}
	}
	return ""
}

// maxAnswer is more than any answer of a server can have.
const maxAnswer = 16 << 20

// attempt sends a request to one server and sorts the answer.
func (c *Client) attempt(ctx context.Context, r request) answer {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, r.method, c.target+r.path, bytes.NewReader(r.body))
	if err != nil {
		return answer{verdict: rejected, Message: err.Error()}
	}
	if r.body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.session != 0 {
		req.Header.Set("Splitproof-Session", strconv.FormatUint(r.session, 10))
		req.Header.Set("Splitproof-Seq", strconv.FormatUint(r.seq, 10))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" {
			return answer{verdict: tryAgain, err: err} // nothing was sent
		}
		return answer{verdict: lost, err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err != nil {
		return answer{verdict: lost, err: err}
	}
	var a answer
	if err := json.Unmarshal(b, &a); err != nil {
		// Something between us and the server answered in its place.
		return answer{verdict: lost, err: fmt.Errorf("%s answered with status %s and a body that is not from Splitproof", c.target, resp.Status)}
	}
	a.verdict = sortAnswer(resp.StatusCode, a, r)
	if a.verdict == lost && a.Message == "" {
		a.err = fmt.Errorf("%s answered with status %s and nothing that explains it", c.target, resp.Status)
	}
	return a
}

func sortAnswer(status int, a answer, r request) verdict {
	switch {
	case status == http.StatusOK && (a.OK || a.Value != nil || a.Swapped != nil || a.Session != 0),
		status == http.StatusConflict && a.Swapped != nil,
		status == http.StatusNotFound && a.Code == "not_found":
		return done
	case a.Code == "":
		return lost
	}
	switch a.Code {
	case "not_leader", "no_leader", "busy", "retry", "stopping", "timeout", "failed":
		return tryAgain
	case "outcome_unknown":
		return lost
	}
	if r.method != http.MethodGet && a.Applied != "no" && a.Applied != "" {
		return lost // a new kind of answer that does not rule it out
	}
	return rejected
}
