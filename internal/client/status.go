package client

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"
)

// Status is what one server says about itself.
type Status struct {
	// Server is the URL that was asked, and Err why it did not answer. If Err
	// is set, the other fields mean nothing.
	Server string `json:"-"`
	Err    error  `json:"-"`

	ID     uint64 `json:"id"`
	Role   string `json:"role"`
	Term   uint64 `json:"term"`
	Leader *struct {
		ID uint64 `json:"id"`
	} `json:"leader"`
	Commit   uint64  `json:"commit"`
	Applied  uint64  `json:"applied"`
	Last     uint64  `json:"last_index"`
	Snapshot uint64  `json:"snapshot_index"`
	Keys     int     `json:"keys"`
	Uptime   float64 `json:"uptime_seconds"`
	Version  string  `json:"version"`
}

// Status asks every server about itself, all at the same time. The result has
// the order in which the servers were configured.
func (c *Client) Status(ctx context.Context) []Status {
	all := make([]Status, len(c.servers))
	var wg sync.WaitGroup
	for i, s := range c.servers {
		wg.Go(func() {
			all[i] = c.statusOf(ctx, s)
			all[i].Server = s
		})
	}
	wg.Wait()
	return all
}

func (c *Client) statusOf(ctx context.Context, server string) (s Status) {
	ctx, cancel := context.WithTimeout(ctx, min(c.timeout, 2*time.Second))
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, server+"/v1/status", nil)
	if err != nil {
		return Status{Err: err}
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return Status{Err: err}
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxAnswer))
	if err == nil {
		err = json.Unmarshal(b, &s)
	}
	if err != nil || resp.StatusCode != http.StatusOK || s.ID == 0 {
		return Status{Err: fmt.Errorf("answered with status %s, and not like a Splitproof server", resp.Status)}
	}
	return s
}

// Leader returns the server that leads according to the given answers, or false
// if there is none. A leader that was cut off can still believe in itself for a
// moment, so the one with the highest term counts.
func Leader(all []Status) (leader Status, ok bool) {
	for _, s := range all {
		if s.Err == nil && s.Role == "leader" && s.Term > leader.Term {
			leader, ok = s, true
		}
	}
	return leader, ok
}
