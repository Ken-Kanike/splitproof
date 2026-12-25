package sim

import (
	"errors"

	"github.com/Ken-Kanike/splitproof/internal/check"
	"github.com/Ken-Kanike/splitproof/internal/kv"
	"github.com/Ken-Kanike/splitproof/internal/replica"
)

// Client talks to the cluster the way a careful real client would. It follows
// leader hints, retries under a session, and admits when it does not know
// whether a write happened.
type Client struct {
	w    *World
	id   int
	rand *Rand

	// Sessions makes retries safe. Without them a write is sent only once.
	Sessions bool
	// Timeout is how long to wait for one answer, and GiveUp how long to keep
	// trying one operation.
	Timeout, GiveUp Time

	session, seq uint64
	target       int // server to try next
	current      *attempt
}

// Outcome is how an operation ended for the client.
type Outcome uint8

const (
	// Done means the cluster answered.
	Done Outcome = iota
	// Refused means the operation did not happen.
	Refused
	// Unknown means it may have happened, or may still happen.
	Unknown
)

type attempt struct {
	op       check.Op
	deadline Time
	done     func(check.Op, Outcome)
	command  kv.Command
	// open counts requests that were sent and could still take effect.
	open int
	try  int // increases with every request, so that old timers are ignored
}

// NewClient adds a client.
func (w *World) NewClient(sessions bool, timeout, giveUp Time) *Client {
	w.clients++
	c := &Client{w: w, id: w.clients, rand: w.clientRand.Fork(), Sessions: sessions, Timeout: timeout, GiveUp: giveUp}
	c.target = c.rand.Intn(len(w.nodes)) + 1
	return c
}

// ID identifies the client in the history.
func (c *Client) ID() int { return c.id }

// Busy reports whether an operation is still running.
func (c *Client) Busy() bool { return c.current != nil }

// Pending returns the operation that is still running, marked as unknown. A
// write may take effect before its client hears about it, and others can see
// it from then on.
func (c *Client) Pending() (check.Op, bool) {
	if c.current == nil {
		return check.Op{}, false
	}
	op := c.current.op
	op.Unknown = true
	return op, true
}

// Do starts an operation and calls done when it ends. Only one can run at a
// time.
func (c *Client) Do(op check.Op, done func(check.Op, Outcome)) {
	if c.current != nil {
		panic("sim: client is busy")
	}
	w := c.w
	op.Client = c.id
	w.stamp++
	op.Call = w.stamp
	a := &attempt{op: op, deadline: w.now + c.GiveUp, done: done}
	switch op.Kind {
	case check.Put:
		a.command = kv.Command{Op: kv.OpPut, Key: op.Key, Value: op.Arg}
	case check.Delete:
		a.command = kv.Command{Op: kv.OpDelete, Key: op.Key}
	case check.CAS:
		a.command = kv.Command{Op: kv.OpCompareAndSwap, Key: op.Key, Value: op.Arg,
			Expect: kv.Value{Exists: op.Expect.Present, Data: op.Expect.Data}}
	}
	c.current = a
	rec := Record{Kind: Called, Node: c.id, A: uint64(op.Kind)<<32 | hashBytes(op.Key)>>32, B: hashBytes(op.Arg)}
	if w.wantText() {
		rec.Text = describeOp(op)
	}
	w.record(rec)
	w.after(c.GiveUp, func() {
		if c.current == a {
			c.giveUp(a)
		}
	})
	if op.Kind != check.Get && c.Sessions && c.session == 0 {
		c.openSession(a)
		return
	}
	c.prepare(a)
	c.send(a)
}

// prepare gives a write its place in the session.
func (c *Client) prepare(a *attempt) {
	if a.op.Kind != check.Get && c.Sessions {
		c.seq++
		a.command.Session, a.command.Seq = c.session, c.seq
	}
}

// openSession asks for a session before the first write. Asking twice does no
// harm: a session that nobody uses is forgotten in time.
func (c *Client) openSession(a *attempt) {
	c.ask(a, request{command: kv.Command{Op: kv.OpOpenSession}}, func(r reply) {
		if c.session != 0 {
			// An earlier request was answered late and the write is already on
			// its way. Moving it to a second session would apply it twice.
			return
		}
		if r.Err != nil {
			c.retry(a, r, c.openSession)
			return
		}
		c.session, c.seq = r.Result.Session, 0
		c.prepare(a)
		c.send(a)
	}, func() { c.openSession(a) })
}

func (c *Client) send(a *attempt) {
	if a.op.Kind == check.Get {
		c.ask(a, request{read: true, key: a.op.Key}, func(r reply) {
			if r.Err != nil {
				c.retry(a, r, c.send)
				return
			}
			a.op.Out = check.Value{Present: r.Value.Exists, Data: r.Value.Data}
			c.finish(a, Done)
		}, func() { c.send(a) })
		return
	}
	a.open++
	c.ask(a, request{command: a.command}, func(r reply) {
		if r.Err == nil {
			c.w.rules.confirmed(c.w, c.id, r.Index, a.command)
		}
		switch {
		case r.Err == nil && r.Result.Status == kv.OK:
			a.op.Swapped = a.op.Kind == check.CAS
			c.finish(a, Done)
		case r.Err == nil && r.Result.Status == kv.Mismatch:
			c.finish(a, Done)
		case r.Err == nil:
			// The session is gone. This request did nothing, but an earlier
			// one may have.
			a.open--
			c.session = 0
			c.giveUp(a)
		case errors.Is(r.Err, replica.ErrUnknown):
			if !c.Sessions {
				c.giveUp(a)
				return
			}
			c.retry(a, r, c.send)
		default:
			a.open--
			c.retry(a, r, c.send)
		}
	}, func() {
		if !c.Sessions {
			c.giveUp(a) // sending it again could apply it twice
			return
		}
		c.send(a)
	})
}

// ask sends one request to one server. Exactly one of answered and timedOut is
// called, unless the operation ends first. A late answer to an earlier request
// of the same operation is as good as any other.
func (c *Client) ask(a *attempt, req request, answered func(reply), timedOut func()) {
	w := c.w
	a.try++
	try := a.try
	n := w.nodes[c.target-1]
	heard := false
	w.after(c.travel(), func() {
		if !n.up {
			return
		}
		n.request(req, func(r reply) {
			w.after(c.travel(), func() {
				if c.current == a && !heard {
					heard = true
					answered(r)
				}
			})
		})
	})
	w.after(c.Timeout, func() {
		if c.current == a && a.try == try && !heard {
			c.nextServer(0)
			timedOut()
		}
	})
}

// travel is the time a request or an answer takes between client and server.
func (c *Client) travel() Time { return c.rand.Between(c.w.net.MinDelay, c.w.net.MaxDelay) }

// retry tries again after an answer that says nothing happened.
func (c *Client) retry(a *attempt, r reply, again func(*attempt)) {
	c.nextServer(r.leader)
	try := a.try
	c.w.after(c.rand.Between(c.Timeout/20, c.Timeout/5), func() {
		if c.current == a && a.try == try {
			again(a)
		}
	})
}

func (c *Client) nextServer(hint int) {
	if hint != 0 && hint != c.target {
		c.target = hint
		return
	}
	c.target = c.rand.Intn(len(c.w.nodes)) + 1
}

func (c *Client) giveUp(a *attempt) {
	if a.open > 0 {
		c.finish(a, Unknown)
	} else {
		c.finish(a, Refused)
	}
}

func (c *Client) finish(a *attempt, o Outcome) {
	w := c.w
	c.current = nil
	w.stamp++
	a.op.Return = w.stamp
	a.op.Unknown = o == Unknown
	if o != Refused {
		// An operation that certainly did not happen puts no limits on the
		// others, so it is left out.
		w.history = append(w.history, a.op)
		w.Stats.Operations++
	}
	if o == Unknown {
		w.Stats.Unknown++
	}
	rec := Record{Kind: Returned, Node: c.id, A: uint64(o), B: hashBytes(a.op.Out.Data)}
	if a.op.Out.Present || a.op.Swapped {
		rec.B++
	}
	if w.wantText() {
		rec.Text = describeOutcome(a.op, o)
	}
	w.record(rec)
	if a.done != nil {
		a.done(a.op, o)
	}
}
