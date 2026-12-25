// Splitctl is the command line client of Splitproof.
//
//	splitctl put greeting hello
//	splitctl get greeting
//	splitctl cas -expect hello greeting goodbye
//	splitctl status
//	splitctl bench -duration 10s -clients 16
//
// Run it without arguments for a list of commands and exit codes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"text/tabwriter"
	"time"

	"github.com/Ken-Kanike/splitproof/internal/client"
)

// The exit codes let a script tell apart what went wrong. After exitRefused
// nothing has happened. After exitUnknown a write may have happened.
const (
	exitOK       = 0
	exitRefused  = 1
	exitUsage    = 2
	exitNotFound = 3
	exitUnknown  = 4
	exitMismatch = 5
)

const defaultServers = "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003"

const usage = `Usage: splitctl <command> [flags] [arguments]

Commands:
  get <key>                          print a value
  put <key> <value>                  set a value
  delete <key>                       remove a key
  cas -expect <old> <key> <value>    set a value only if the key holds <old>
  cas -expect-missing <key> <value>  set a value only if the key does not exist
  status                             show what every server knows
  bench                              measure throughput and latency

Flags of every command:
  -servers <list>   client URLs of the servers, separated by commas
                    (default ` + defaultServers + `)
  -timeout <time>   how long to keep trying (default 10s)

Run "splitctl <command> -h" for the other flags. If a key or a value begins with
a dash, write -- before the arguments.

Exit codes:
  0  done
  1  refused: nothing was changed
  2  wrong usage
  3  the key does not exist
  4  outcome unknown: the write may have happened, or may still happen
  5  the key did not hold what cas expected, so nothing was changed
`

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}

// command is one invocation.
type command struct {
	name           string
	flags          *flag.FlagSet
	servers        string
	timeout        time.Duration
	stdout, stderr io.Writer
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(stderr, usage)
		return exitUsage
	}
	if args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		fmt.Fprint(stdout, usage)
		return exitOK
	}
	c := &command{name: args[0], stdout: stdout, stderr: stderr}
	c.flags = flag.NewFlagSet("splitctl "+c.name, flag.ContinueOnError)
	c.flags.SetOutput(stderr)
	c.flags.StringVar(&c.servers, "servers", defaultServers, "client `URLs` of the servers, separated by commas")
	c.flags.DurationVar(&c.timeout, "timeout", 10*time.Second, "how long to keep trying")
	do, ok := map[string]func(context.Context, []string) int{
		"get": c.get, "put": c.put, "delete": c.delete, "cas": c.cas, "status": c.status, "bench": c.bench,
	}[c.name]
	if !ok {
		fmt.Fprintf(stderr, "splitctl: there is no command %q. Run splitctl without arguments for a list.\n", c.name)
		return exitUsage
	}
	return do(ctx, args[1:])
}

// parse reads flags and exactly as many arguments as there are names. Flags may
// come before, between and after the arguments. If something is wrong, ok is
// false and code is the exit code.
func (c *command) parse(args []string, names ...string) (values []string, code int, ok bool) {
	for len(args) > 0 {
		if err := c.flags.Parse(args); err != nil {
			if errors.Is(err, flag.ErrHelp) {
				return nil, exitOK, false
			}
			return nil, exitUsage, false
		}
		rest := c.flags.Args()
		if n := len(args) - len(rest); n > 0 && args[n-1] == "--" {
			values = append(values, rest...)
			break
		}
		if len(rest) == 0 {
			break
		}
		values = append(values, rest[0])
		args = rest[1:]
	}
	if len(values) != len(names) {
		want := "no arguments"
		if len(names) > 0 {
			want = "<" + strings.Join(names, "> <") + ">"
		}
		return nil, c.wrong(fmt.Sprintf("got %d arguments, want %s", len(values), want)), false
	}
	if c.timeout <= 0 {
		return nil, c.wrong("-timeout must be positive"), false
	}
	return values, 0, true
}

func (c *command) wrong(problem string) int {
	fmt.Fprintf(c.stderr, "splitctl %s: %s\n", c.name, problem)
	return exitUsage
}

// connect returns a client, or nil after it has said what is wrong.
func (c *command) connect() *client.Client {
	cl, err := client.New(client.Config{Servers: strings.Split(c.servers, ",")})
	if err != nil {
		c.wrong(strings.TrimPrefix(err.Error(), "client: "))
	}
	return cl
}

// result reports an error and chooses the exit code.
func (c *command) result(err error) int {
	if err == nil {
		return exitOK
	}
	fmt.Fprintln(c.stderr, "splitctl:", err)
	if errors.Is(err, client.ErrUnknown) {
		fmt.Fprintln(c.stderr, "The write may have happened, or may still happen. Read the key before you try again.")
		return exitUnknown
	}
	return exitRefused
}

// with parses the arguments of a command on a key and carries it out.
func (c *command) with(ctx context.Context, args, names []string, do func(context.Context, *client.Client, []string) int) int {
	values, code, ok := c.parse(args, names...)
	if !ok {
		return code
	}
	cl := c.connect()
	if cl == nil {
		return exitUsage
	}
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	return do(ctx, cl, values)
}

func (c *command) get(ctx context.Context, args []string) int {
	return c.with(ctx, args, []string{"key"}, func(ctx context.Context, cl *client.Client, v []string) int {
		value, found, err := cl.Get(ctx, v[0])
		if err != nil {
			return c.result(err)
		}
		if !found {
			fmt.Fprintln(c.stderr, "splitctl: the key does not exist")
			return exitNotFound
		}
		fmt.Fprintln(c.stdout, value)
		return exitOK
	})
}

func (c *command) put(ctx context.Context, args []string) int {
	return c.with(ctx, args, []string{"key", "value"}, func(ctx context.Context, cl *client.Client, v []string) int {
		return c.result(cl.Put(ctx, v[0], v[1]))
	})
}

func (c *command) delete(ctx context.Context, args []string) int {
	return c.with(ctx, args, []string{"key"}, func(ctx context.Context, cl *client.Client, v []string) int {
		return c.result(cl.Delete(ctx, v[0]))
	})
}

func (c *command) cas(ctx context.Context, args []string) int {
	var expect *string
	c.flags.Func("expect", "the `value` that the key must hold", func(s string) error {
		expect = &s
		return nil
	})
	missing := c.flags.Bool("expect-missing", false, "the key must not exist")
	return c.with(ctx, args, []string{"key", "value"}, func(ctx context.Context, cl *client.Client, v []string) int {
		if (expect != nil) == *missing {
			return c.wrong("give either -expect or -expect-missing")
		}
		swapped, current, err := cl.CompareAndSwap(ctx, v[0], expect, v[1])
		switch {
		case err != nil:
			return c.result(err)
		case swapped:
			return exitOK
		case current == nil:
			fmt.Fprintln(c.stderr, "splitctl: nothing was changed, because the key does not exist")
		default:
			fmt.Fprintf(c.stderr, "splitctl: nothing was changed, because the key holds %q\n", *current)
		}
		return exitMismatch
	})
}

// status exits with 0 if one of the servers is the leader, so that a script can
// wait for that.
func (c *command) status(ctx context.Context, args []string) int {
	leaderOnly := c.flags.Bool("leader", false, "print only the ID of the leader")
	return c.with(ctx, args, nil, func(ctx context.Context, cl *client.Client, _ []string) int {
		all := cl.Status(ctx)
		leader, found := client.Leader(all)
		if !*leaderOnly {
			c.showStatus(all)
		}
		if !found {
			fmt.Fprintln(c.stderr, "splitctl: there is no leader")
			return exitRefused
		}
		if *leaderOnly {
			fmt.Fprintln(c.stdout, leader.ID)
		}
		return exitOK
	})
}

func (c *command) showStatus(all []client.Status) {
	w := tabwriter.NewWriter(c.stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SERVER\tID\tROLE\tTERM\tLEADER\tCOMMIT\tAPPLIED\tLAST\tSNAPSHOT\tKEYS\tUPTIME")
	for _, s := range all {
		if s.Err != nil {
			fmt.Fprintf(w, "%s\t-\tunreachable\t\t\t\t\t\t\t\t\n", s.Server)
			continue
		}
		leader := "none"
		if s.Leader != nil {
			leader = fmt.Sprint(s.Leader.ID)
		}
		uptime := time.Duration(s.Uptime * float64(time.Second)).Round(time.Second)
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%v\n",
			s.Server, s.ID, s.Role, s.Term, leader, s.Commit, s.Applied, s.Last, s.Snapshot, s.Keys, uptime)
	}
	w.Flush()
}
