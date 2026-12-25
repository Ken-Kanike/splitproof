// Splitproof runs one server of a replicated key-value database.
//
// Without any flags it is a cluster of its own:
//
//	splitproof
//
// A real cluster has three or five servers, each on its own machine, and every
// one of them gets the same -peers and -clients:
//
//	splitproof -id 1 -data /var/lib/splitproof \
//	    -listen-client 10.0.0.1:8001 -listen-peer 10.0.0.1:7001 \
//	    -peers   1=http://10.0.0.1:7001,2=http://10.0.0.2:7001,3=http://10.0.0.3:7001 \
//	    -clients 1=http://10.0.0.1:8001,2=http://10.0.0.2:8001,3=http://10.0.0.3:8001
//
// Clients and servers use different ports, so that a firewall can keep the
// second one private. Neither has passwords or encryption. Do not expose them
// to a network that you do not trust.
//
// The exit code is 0 after a normal stop (SIGINT or SIGTERM), 1 if the server
// could not start or had to stop by itself, and 2 for wrong flags.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/raft"
	"github.com/Ken-Kanike/splitproof/internal/transport"
)

const (
	exitOK    = 0
	exitFatal = 1
	exitUsage = 2
)

// version can be set when building, with -ldflags "-X main.version=v1.2.3".
var version string

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	switch {
	case errors.Is(err, flag.ErrHelp):
		return exitOK
	case err != nil:
		fmt.Fprintf(stderr, "splitproof: %v\nRun splitproof -h for a list of flags.\n", err)
		return exitUsage
	case cfg.showVersion:
		fmt.Fprintln(stdout, "splitproof", buildVersion())
		return exitOK
	case cfg.healthcheck != "":
		if err := checkHealth(cfg.healthcheck); err != nil {
			fmt.Fprintln(stderr, "splitproof:", err)
			return exitFatal
		}
		return exitOK
	}

	options := &slog.HandlerOptions{Level: cfg.logLevel}
	var handler slog.Handler = slog.NewTextHandler(stderr, options)
	if cfg.logFormat == "json" {
		handler = slog.NewJSONHandler(stderr, options)
	}
	log := slog.New(handler).With("id", cfg.id)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	// A second signal ends the process at once. That is always safe, because
	// nothing is confirmed before it is on disk.
	context.AfterFunc(ctx, cancel)
	if err := serve(ctx, cfg, log); err != nil {
		log.Error("the server has stopped", "err", err)
		return exitFatal
	}
	return exitOK
}

type config struct {
	id             raft.NodeID
	data           string
	listenClient   string
	listenPeer     string
	peers          map[raft.NodeID]string
	clients        map[raft.NodeID]string
	tick           time.Duration
	electionTicks  int
	heartbeatTicks int
	snapshotEvery  int
	requestTimeout time.Duration
	logFormat      string
	logLevel       slog.Level
	healthcheck    string
	showVersion    bool
}

const usage = `Splitproof runs one server of a replicated key-value database.

Every server of a cluster gets the same -peers and -clients. Without -peers the
server is a cluster of its own, which is good enough for a first try. There are
no passwords and no encryption: keep both ports away from networks that you do
not trust.

Flags:
`

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var (
		c              config
		id             uint64
		peers, clients string
	)
	flags := flag.NewFlagSet("splitproof", flag.ContinueOnError)
	// The caller prints errors. The package would add the whole usage text to
	// each of them, and the error itself would scroll out of sight.
	flags.SetOutput(io.Discard)
	flags.Uint64Var(&id, "id", 1, "ID of this server, a `number` of at least 1")
	flags.StringVar(&c.data, "data", "", "`directory` for the log and snapshots (default data/<id>)")
	flags.StringVar(&c.listenClient, "listen-client", "127.0.0.1:8001", "`address` for clients")
	flags.StringVar(&c.listenPeer, "listen-peer", "127.0.0.1:7001", "`address` for the other servers")
	flags.StringVar(&peers, "peers", "", "`list` of all servers and the URLs at which they reach each other, such as 1=http://10.0.0.1:7001,2=http://10.0.0.2:7001,3=http://10.0.0.3:7001")
	flags.StringVar(&clients, "clients", "", "`list` of the URLs at which clients reach the servers, in the same form; it lets a server send clients on to the leader")
	flags.DurationVar(&c.tick, "tick", 20*time.Millisecond, "unit of time for the next two flags")
	flags.IntVar(&c.electionTicks, "election-ticks", 25, "`ticks` without a sign of the leader before a server stands for election; the real wait is one to two times as long")
	flags.IntVar(&c.heartbeatTicks, "heartbeat-ticks", 3, "`ticks` between two signs of the leader")
	flags.IntVar(&c.snapshotEvery, "snapshot-every", 10_000, "`entries` between two snapshots; large values make snapshots more frequent than that")
	flags.DurationVar(&c.requestTimeout, "request-timeout", 5*time.Second, "how long a client's request may wait for the cluster")
	flags.StringVar(&c.logFormat, "log-format", "text", "text or json")
	flags.TextVar(&c.logLevel, "log-level", slog.LevelInfo, "debug, info, warn or error")
	flags.StringVar(&c.healthcheck, "healthcheck", "", "ask the server at this `URL` whether it is healthy, and exit with 0 if it is")
	flags.BoolVar(&c.showVersion, "version", false, "print the version and exit")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stderr, usage)
			flags.SetOutput(stderr)
			flags.PrintDefaults()
		}
		return config{}, err
	}
	if flags.NArg() > 0 {
		return config{}, fmt.Errorf("unexpected argument %q", flags.Arg(0))
	}
	if id == 0 {
		return config{}, errors.New("-id must be at least 1")
	}
	c.id = raft.NodeID(id)
	if c.data == "" {
		c.data = filepath.Join("data", strconv.FormatUint(id, 10))
	}
	if peers == "" {
		// Nobody will ever use this address, because there is nobody else.
		peers = fmt.Sprintf("%d=http://%s", id, "localhost")
	}
	var err error
	if c.peers, err = parseServers(peers); err != nil {
		return config{}, fmt.Errorf("-peers: %w", err)
	}
	if _, ok := c.peers[c.id]; !ok {
		return config{}, fmt.Errorf("-peers has no entry for this server, whose ID is %d", id)
	}
	if clients != "" {
		if c.clients, err = parseServers(clients); err != nil {
			return config{}, fmt.Errorf("-clients: %w", err)
		}
	}
	for id := range c.clients {
		if _, ok := c.peers[id]; !ok {
			return config{}, fmt.Errorf("-clients names server %d, which is not in -peers", id)
		}
	}
	switch {
	case c.tick <= 0:
		return config{}, errors.New("-tick must be positive")
	case c.heartbeatTicks <= 0:
		return config{}, errors.New("-heartbeat-ticks must be positive")
	case c.electionTicks <= c.heartbeatTicks:
		return config{}, errors.New("-election-ticks must be greater than -heartbeat-ticks, and about ten times as large to be useful")
	case c.snapshotEvery <= 0:
		return config{}, errors.New("-snapshot-every must be positive")
	case c.requestTimeout <= 0:
		return config{}, errors.New("-request-timeout must be positive")
	case c.logFormat != "text" && c.logFormat != "json":
		return config{}, fmt.Errorf("-log-format must be text or json, not %q", c.logFormat)
	}
	return c, nil
}

// parseServers reads a list such as 1=http://a:7001,2=http://b:7001.
func parseServers(list string) (map[raft.NodeID]string, error) {
	servers := map[raft.NodeID]string{}
	byURL := map[string]uint64{}
	for item := range strings.SplitSeq(list, ",") {
		number, raw, ok := strings.Cut(strings.TrimSpace(item), "=")
		id, err := strconv.ParseUint(number, 10, 64)
		if !ok || err != nil || id == 0 {
			return nil, fmt.Errorf("%q is not of the form 1=http://host:port", item)
		}
		url, err := transport.ParseURL(raw)
		if err != nil {
			return nil, err
		}
		if servers[raft.NodeID(id)] != "" {
			return nil, fmt.Errorf("server %d appears twice", id)
		}
		if other, taken := byURL[url]; taken {
			return nil, fmt.Errorf("servers %d and %d have the same URL", other, id)
		}
		servers[raft.NodeID(id)], byURL[url] = url, id
	}
	return servers, nil
}

func buildVersion() string {
	if version != "" {
		return version
	}
	if info, ok := debug.ReadBuildInfo(); ok && info.Main.Version != "" {
		return info.Main.Version
	}
	return "unknown"
}

// checkHealth asks a running server for its health. Containers use it, so that
// their image needs no other program for this.
func checkHealth(url string) error {
	client := http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}
