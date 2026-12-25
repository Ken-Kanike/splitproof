package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/api"
	"github.com/Ken-Kanike/splitproof/internal/metrics"
	"github.com/Ken-Kanike/splitproof/internal/node"
	"github.com/Ken-Kanike/splitproof/internal/osfs"
	"github.com/Ken-Kanike/splitproof/internal/transport"
)

const (
	// maxHeaderBytes leaves room for the longest key, percent-encoded.
	maxHeaderBytes = 32 << 10
	headerTimeout  = 5 * time.Second
	// bodyTimeout is how long a client may take to send or to receive a value.
	bodyTimeout = 30 * time.Second
	// idleTimeout must be longer than the time after which the transport closes
	// a connection that it does not use.
	idleTimeout = 2 * time.Minute

	// stopTimeout is how long the node may take to end. It needs that long only
	// if its disk hangs.
	stopTimeout = 10 * time.Second
)

// serve runs the server until ctx ends or something goes wrong. It returns nil
// only if ctx ended and everything was closed properly.
func serve(ctx context.Context, cfg config, log *slog.Logger) (err error) {
	forClients, err := listen(cfg.listenClient, log)
	if err != nil {
		return fmt.Errorf("listen for clients (-listen-client): %w", err)
	}
	defer forClients.Close()
	forPeers, err := listen(cfg.listenPeer, log)
	if err != nil {
		return fmt.Errorf("listen for other servers (-listen-peer): %w", err)
	}
	defer forPeers.Close()

	fs, err := osfs.New(cfg.data)
	if err != nil {
		return fmt.Errorf("open the data directory (-data): %w", err)
	}
	defer fs.Close()
	network, err := transport.New(transport.Config{ID: cfg.id, Peers: cfg.peers, Log: log})
	if err != nil {
		return err
	}
	defer network.Close()
	n, err := node.Start(node.Config{
		ID:             cfg.id,
		Peers:          slices.Collect(maps.Keys(cfg.peers)),
		FS:             fs,
		Transport:      network,
		Log:            log,
		Tick:           cfg.tick,
		ElectionTicks:  cfg.electionTicks,
		HeartbeatTicks: cfg.heartbeatTicks,
		SnapshotEvery:  cfg.snapshotEvery,
	})
	if err != nil {
		return fmt.Errorf("recover from %s: %w", cfg.data, err)
	}

	unused := unusedConns{open: map[net.Conn]struct{}{}}
	clients := &http.Server{
		Handler: api.New(api.Config{
			Node:    n,
			Clients: cfg.clients,
			Peers:   cfg.peers,
			Timeout: cfg.requestTimeout,
			Version: buildVersion(),
			Log:     log,
			Metrics: []func(*metrics.Writer){n.WriteMetrics, network.WriteMetrics},
		}),
		ReadHeaderTimeout: headerTimeout,
		ReadTimeout:       bodyTimeout,
		// This one runs from the end of the headers to the end of the answer.
		WriteTimeout:   bodyTimeout + cfg.requestTimeout + bodyTimeout,
		IdleTimeout:    idleTimeout,
		MaxHeaderBytes: maxHeaderBytes,
		ConnState:      unused.track,
		ErrorLog:       slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}
	// The handler sets the deadlines for bodies itself. A snapshot may take as
	// long as it needs, provided that it keeps moving.
	peers := &http.Server{
		Handler:           network.Handler(n.Receive),
		ReadHeaderTimeout: headerTimeout,
		IdleTimeout:       idleTimeout,
		MaxHeaderBytes:    maxHeaderBytes,
		ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelDebug),
	}
	failed := make(chan error, 2)
	go func() { failed <- clients.Serve(forClients) }()
	go func() { failed <- peers.Serve(forPeers) }()
	log.Info("serving", "clients", forClients.Addr().String(), "peers", forPeers.Addr().String(),
		"servers", len(cfg.peers), "data", cfg.data, "version", buildVersion())

	// A client that is already waiting gets its answer before the node ends,
	// unless the node has ended by itself. Then there is nothing to wait for.
	patience := cfg.requestTimeout + time.Second
	select {
	case <-ctx.Done():
		log.Info("shutting down")
	case <-n.Done():
		err = n.Err()
		patience = time.Second
	case err = <-failed:
		patience = time.Second
	}
	wait, cancel := context.WithTimeout(context.Background(), patience)
	defer cancel()
	unused.close()
	if clients.Shutdown(wait) != nil {
		clients.Close()
	}
	if !stop(n) {
		err = errors.Join(err, fmt.Errorf("the disk has not answered for %v", stopTimeout))
	}
	peers.Close()
	if err == nil {
		log.Info("stopped")
	}
	return err
}

// stop ends the node and reports whether it did so in time.
func stop(n *node.Node) bool {
	ended := make(chan struct{})
	go func() {
		n.Stop()
		close(ended)
	}()
	select {
	case <-ended:
		return true
	case <-time.After(stopTimeout):
		return false
	}
}

// unusedConns keeps track of connections on which no request has arrived yet.
// Many clients open one more connection than they need. A shutdown of the
// standard library waits five seconds for each of them, in case a request is
// on its way, and that would be the time that every restart takes.
type unusedConns struct {
	mu      sync.Mutex
	open    map[net.Conn]struct{}
	closing bool
}

func (u *unusedConns) track(c net.Conn, state http.ConnState) {
	u.mu.Lock()
	defer u.mu.Unlock()
	switch {
	case state != http.StateNew:
		delete(u.open, c)
	case u.closing:
		c.Close()
	default:
		u.open[c] = struct{}{}
	}
}

// close closes them all, and every new one from now on.
func (u *unusedConns) close() {
	u.mu.Lock()
	defer u.mu.Unlock()
	u.closing = true
	for c := range u.open {
		c.Close()
	}
}

func listen(address string, log *slog.Logger) (net.Listener, error) {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return nil, err
	}
	if a, ok := l.Addr().(*net.TCPAddr); ok && !a.IP.IsLoopback() {
		log.Warn("other machines can reach this address, and it has no passwords and no encryption; do not expose it to the internet", "address", a.String())
	}
	return l, nil
}
