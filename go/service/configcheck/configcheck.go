// Package configcheck is `<binary> check-config`, which every generated w17
// server binary answers: it holds this service's configuration to its types
// and asks each server a DSN names whether it takes the connection, as the
// service would connect. Read-only; the binary's own server is not started.
//
// A deploy runs it in the NEW image with the values about to go live, before
// it migrates a database or replaces a service, so a wrong key stops there
// with the running version untouched. It names every problem, not the first.
//
// What the values are is not known here a second time: the command reads the
// service's rendered .env.example (--spec), whose `# type` markers are what
// `w17ctl secrets fetch` checks by, and the values from the environment as
// the service does.
//
// Egress clients (mail, REST) are not asked here: `check-clients` is theirs.
package configcheck

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/binroots"
)

// Command is the argv[1] word the binary answers to.
const Command = binroots.CheckConfig

// Header is the report's first line, printed before anything is read or
// asked. A deploy tells by it a binary that answers the command from one built
// before it existed, also when the check then fails or hangs.
const Header = "check-config: v1"

const (
	// defaultTimeout is how long a server may take to answer, all attempts
	// together: a restart or a failover is not a wrong value, and the service
	// waits as long at its start.
	defaultTimeout = 30 * time.Second
	// perServer bounds one attempt, for each server the DSN names: a driver
	// tries them in turn.
	perServer    = 10 * time.Second
	defaultPause = 2 * time.Second
)

const usage = `usage: <binary> check-config --spec FILE [--skip-hosts HOST,…] [--pool VAR=N]…

Hold this service's configuration to its types and connect, read-only, to every
server a DSN of it names. The values come from the environment.

Exit 0 when nothing is wrong, 1 naming every variable that is.

  --spec FILE          the service's rendered .env.example (its "# type" markers)
  --skip-hosts LIST    hosts not asked: the ones the deploy itself is about to start
  --pool VAR=N         the service opens up to N connections with VAR, all its
                       processes together; printed beside the server's limit
  --timeout DURATION   how long a server that does not answer is asked again
                       (default 30s)
`

type pools map[string]int

func (p pools) String() string { return "" }
func (p pools) Set(s string) error {
	k, v, _ := strings.Cut(s, "=")
	n, err := strconv.Atoi(v)
	if k == "" || err != nil || n < 0 {
		return errors.New("want VAR=N")
	}
	p[k] = n
	return nil
}

// Options are the seams of Run; the zero value is the process's own.
type Options struct {
	Out    io.Writer
	Getenv func(string) string
	// Pause is the wait between two attempts (default 2s).
	Pause time.Duration
}

// Run is the command; args are the words after it.
func Run(ctx context.Context, args []string, o Options) error {
	if o.Out == nil {
		o.Out = os.Stdout
	}
	if o.Getenv == nil {
		o.Getenv = os.Getenv
	}
	if o.Pause == 0 {
		o.Pause = defaultPause
	}
	fs := flag.NewFlagSet(Command, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	spec := fs.String("spec", "", "")
	skip := fs.String("skip-hosts", "", "")
	timeout := fs.Duration("timeout", defaultTimeout, "")
	pool := pools{}
	fs.Var(pool, "pool", "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(o.Out, usage)
			return nil
		}
		return fmt.Errorf("check-config: %w\n\n%s", err, usage)
	}
	if fs.NArg() > 0 || *spec == "" || *timeout <= 0 {
		return fmt.Errorf("check-config: --spec names the file to check by, --timeout is positive, and nothing follows the flags\n\n%s", usage)
	}
	fmt.Fprintln(o.Out, Header)
	body, err := os.ReadFile(*spec)
	if err != nil {
		return fmt.Errorf("check-config: %w", err)
	}
	types, err := configtype.Markers(body)
	if err != nil {
		return fmt.Errorf("check-config: %s: %w", *spec, err)
	}
	writes := writerVars(body)
	skipped := strings.FieldsFunc(*skip, func(r rune) bool { return r == ',' || r == ' ' })

	vars := make([]string, 0, len(types))
	for v := range types {
		vars = append(vars, v)
	}
	sort.Strings(vars)
	lines := make([][]string, len(vars))
	bad := make([]bool, len(vars))
	var wg sync.WaitGroup
	for i, v := range vars {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := check{name: v, spec: types[v], value: o.Getenv(v), writer: writes[v], skip: skipped, pool: pool[v], timeout: *timeout, pause: o.Pause}
			lines[i], bad[i] = c.run(ctx)
		}()
	}
	wg.Wait()

	var wrong []string
	for i, v := range vars {
		for _, l := range lines[i] {
			fmt.Fprintln(o.Out, l)
		}
		if bad[i] {
			wrong = append(wrong, v)
		}
	}
	if len(wrong) > 0 {
		return fmt.Errorf("check-config: wrong or not answering: %s", strings.Join(wrong, ", "))
	}
	return nil
}

type check struct {
	name, value    string
	spec           configtype.Spec
	writer         bool
	skip           []string
	pool           int
	timeout, pause time.Duration
}

func (c check) run(ctx context.Context) (lines []string, bad bool) {
	if c.value == "" {
		return nil, false // whether it is required is the fetch's to say
	}
	if err := c.spec.Check(c.value); err != nil {
		return []string{fmt.Sprintf("FAIL %s: %v", c.name, err), "refused " + c.name}, true
	}
	servers := c.spec.Servers(c.value)
	label := c.name
	if len(servers) > 0 {
		label += " " + strings.Join(servers, ",")
	}
	if len(servers) > 0 && !slices.ContainsFunc(servers, func(s string) bool { return !slices.Contains(c.skip, hostOf(s)) }) {
		return []string{"skip " + label + ": the deploy starts it"}, false
	}
	res, asked, err := c.ask(ctx, perServer*time.Duration(max(len(servers), 1)))
	switch {
	case !asked:
		return nil, false
	case err != nil:
		lines = append(lines, fmt.Sprintf("FAIL %s: %s", label, oneLine(err.Error())))
		if configtype.IsRefused(err) {
			lines = append(lines, "refused "+c.name)
		}
		return lines, true
	case res.Warning != "":
		lines = append(lines, "warn "+label+": "+res.Warning)
	default:
		lines = append(lines, "ok   "+label+": "+res.Note)
	}
	if c.pool > 0 && res.MaxConns > 0 && len(servers) > 0 {
		lines = append(lines, fmt.Sprintf("pool %s %s need=%d limit=%d", c.name, strings.Join(servers, ","), c.pool, res.MaxConns))
	}
	return lines, false
}

// ask probes until the server gives an answer or the check's time is up. An
// attempt the end cuts short does not replace what an earlier one learned.
func (c check) ask(ctx context.Context, attempt time.Duration) (res configtype.ProbeResult, asked bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	for {
		actx, done := context.WithTimeout(ctx, attempt)
		r, ok, e := configtype.RunProbe(actx, c.spec, configtype.ProbeRequest{DSN: c.value, Writer: c.writer})
		done()
		if err == nil || ctx.Err() == nil || e == nil {
			res, asked, err = r, ok, e
		}
		if err == nil || !configtype.IsTransient(err) {
			return res, asked, err
		}
		select {
		case <-time.After(c.pause):
		case <-ctx.Done():
			return res, asked, err
		}
	}
}

func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

func hostOf(server string) string {
	if h, _, err := net.SplitHostPort(server); err == nil {
		return h
	}
	return server
}

// writerVars are the variables of the object stores the service writes: the
// `# store <name> OBJECT writer` marker stands above the store's variable.
func writerVars(body []byte) map[string]bool {
	out := map[string]bool{}
	writer := false
	for _, l := range strings.Split(string(body), "\n") {
		l = strings.TrimSpace(l)
		if f := strings.Fields(l); len(f) >= 5 && f[0] == "#" && f[1] == "store" {
			writer = f[3] == "OBJECT" && f[4] == "writer"
			continue
		}
		if k, _, ok := strings.Cut(l, "="); ok && !strings.HasPrefix(l, "#") {
			out[k] = writer
			writer = false
		}
	}
	return out
}
