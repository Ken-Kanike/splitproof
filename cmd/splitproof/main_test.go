package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/osfs"
)

// freeAddress returns a local address that nobody uses at the moment.
//
// The system would hand out a free port as well, but from the range that it
// also uses for outgoing connections. A server that is down for a moment could
// lose its port to one of the many connections that a test opens.
func freeAddress(t *testing.T) string {
	t.Helper()
	for range 100 {
		address := fmt.Sprintf("127.0.0.1:%d", 10_000+rand.IntN(20_000))
		if l, err := net.Listen("tcp", address); err == nil {
			l.Close()
			return address
		}
	}
	t.Fatal("found no free port")
	return ""
}

func TestUsageErrors(t *testing.T) {
	for args, want := range map[string]string{
		"-nope":                                "not defined",
		"-id x":                                "-id",
		"-id 0":                                "at least 1",
		"extra":                                "unexpected argument",
		"-id 3 -peers 1=http://a,2=http://b":   "no entry for this server",
		"-peers http://a":                      "not of the form",
		"-peers 0=http://a":                    "not of the form",
		"-peers 1=a:7001":                      "http://",
		"-peers 1=http://a,1=http://b":         "appears twice",
		"-peers 1=http://a,2=http://A/":        "same URL",
		"-peers 1=http://a, -id 1":             "not of the form",
		"-clients 2=http://a":                  "not in -peers",
		"-clients 1=http://a/path":             "only a scheme",
		"-tick 0":                              "-tick",
		"-heartbeat-ticks 0":                   "-heartbeat-ticks",
		"-election-ticks 3 -heartbeat-ticks 3": "-election-ticks",
		"-snapshot-every 0":                    "-snapshot-every",
		"-request-timeout 0":                   "-request-timeout",
		"-log-format xml":                      "text or json",
		"-log-level loud":                      "-log-level",
	} {
		var stdout, stderr bytes.Buffer
		code := run(strings.Fields(args), &stdout, &stderr)
		if code != exitUsage || !strings.Contains(stderr.String(), want) || stdout.Len() > 0 {
			t.Errorf("%s: exit code %d, stdout %q, stderr %q, want %q", args, code, &stdout, &stderr, want)
		}
	}
}

func TestInformation(t *testing.T) {
	var stdout, stderr bytes.Buffer
	if code := run([]string{"-version"}, &stdout, &stderr); code != exitOK || !strings.HasPrefix(stdout.String(), "splitproof ") {
		t.Errorf("-version: exit code %d, stdout %q", code, &stdout)
	}
	if code := run([]string{"-h"}, &stdout, &stderr); code != exitOK || !strings.Contains(stderr.String(), "-listen-peer") {
		t.Errorf("-h: exit code %d, stderr %q", code, &stderr)
	}
}

// running is a server inside the test's own process.
type running struct {
	url  string
	stop func() error
}

func startServer(t *testing.T, dir string) running {
	t.Helper()
	address := freeAddress(t)
	cfg, err := parseFlags([]string{"-data", dir, "-listen-client", address, "-listen-peer", freeAddress(t), "-tick", "2ms"}, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- serve(ctx, cfg, slog.New(slog.DiscardHandler)) }()
	r := running{url: "http://" + address}
	r.stop = func() error {
		cancel()
		return <-ended
	}
	for end := time.Now().Add(10 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		if _, body := request(t, "GET", r.url+"/healthz", ""); strings.Contains(body, `"ready":true`) {
			return r
		}
		select {
		case err := <-ended:
			t.Fatalf("the server ended: %v", err)
		default:
		}
	}
	t.Fatal("the server is not ready")
	return r
}

func request(t *testing.T, method, url, body string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err.Error()
	}
	return resp.StatusCode, strings.TrimSpace(string(b))
}

func TestServeStopAndRestart(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "dir")
	s := startServer(t, dir)
	if code, body := request(t, "PUT", s.url+"/v1/kv/k", `{"value":"v"}`); code != 200 {
		t.Fatalf("put: %d %s", code, body)
	}
	if err := checkHealth(s.url + "/healthz"); err != nil {
		t.Errorf("health check: %v", err)
	}
	if err := checkHealth(s.url + "/nowhere"); err == nil || !strings.Contains(err.Error(), "404") {
		t.Errorf("health check of a wrong path: %v", err)
	}
	if code, body := request(t, "GET", s.url+"/metrics", ""); code != 200 || !strings.Contains(body, "splitproof_fsyncs_total") || !strings.Contains(body, "splitproof_raft_messages_sent_total") {
		t.Errorf("metrics: %d %s", code, body)
	}
	// A connection without a request must not hold up the end.
	unused, err := net.Dial("tcp", strings.TrimPrefix(s.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	defer unused.Close()
	started := time.Now()
	if err := s.stop(); err != nil {
		t.Fatalf("stopped with %v", err)
	}
	if took := time.Since(started); took > 3*time.Second {
		t.Errorf("stopping took %v", took)
	}
	if err := checkHealth(s.url + "/healthz"); err == nil {
		t.Error("the server still answers")
	}
	s = startServer(t, dir)
	if code, body := request(t, "GET", s.url+"/v1/kv/k", ""); code != 200 || body != `{"key":"k","value":"v"}` {
		t.Errorf("after the restart: %d %s", code, body)
	}
	if err := s.stop(); err != nil {
		t.Fatalf("stopped with %v", err)
	}
}

func TestCannotStart(t *testing.T) {
	taken, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer taken.Close()

	locked := t.TempDir()
	lock, err := osfs.New(locked)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	damaged := t.TempDir()
	s := startServer(t, damaged)
	for range 10 {
		request(t, "PUT", s.url+"/v1/kv/k", `{"value":"some text that takes up a little room"}`)
	}
	if err := s.stop(); err != nil {
		t.Fatal(err)
	}
	logs, _ := filepath.Glob(filepath.Join(damaged, "wal-*.log"))
	if len(logs) != 1 {
		t.Fatalf("log files: %v", logs)
	}
	b, err := os.ReadFile(logs[0])
	if err != nil {
		t.Fatal(err)
	}
	b[len(b)/2] ^= 1
	if err := os.WriteFile(logs[0], b, 0o600); err != nil {
		t.Fatal(err)
	}

	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name string
		args []string
		want []string
	}{
		{"client port in use", []string{"-listen-client", taken.Addr().String()}, []string{"-listen-client", "address already in use"}},
		{"peer port in use", []string{"-listen-peer", taken.Addr().String()}, []string{"-listen-peer", "address already in use"}},
		{"data directory in use", []string{"-data", locked}, []string{"-data", locked, "in use by another process"}},
		{"data directory is a file", []string{"-data", file}, []string{"-data", "not a directory"}},
		{"damaged log", []string{"-data", damaged}, []string{damaged, "log is damaged", filepath.Base(logs[0]), "offset"}},
	} {
		var stderr bytes.Buffer
		args := append([]string{"-data", t.TempDir(), "-listen-client", "127.0.0.1:0", "-listen-peer", "127.0.0.1:0"}, c.args...)
		if code := run(args, io.Discard, &stderr); code != exitFatal {
			t.Errorf("%s: exit code %d", c.name, code)
		}
		for _, want := range c.want {
			if !strings.Contains(stderr.String(), want) {
				t.Errorf("%s: missing %q in %s", c.name, want, &stderr)
			}
		}
	}
	// A server that refuses a damaged log must not have changed it either.
	if after, err := os.ReadFile(logs[0]); err != nil || !bytes.Equal(after, b) {
		t.Error("the damaged log was changed")
	}
}
