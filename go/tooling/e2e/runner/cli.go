package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/tooling/e2e/internal/runtime"
)

// The CLI transports run the project's generated CLI (`(w17.cli)`) the way a
// deployment runs it: the bundle's own binary, `<binary> cli <command> …`, in
// a one-off container of the bundle's image with the bundle's environment,
// mounts and network — what a scheduled job is on every target (infra
// swarm.Job: "a one-off container of the ACTIVE colour with the service's own
// environment, mounts and network"). The CLI dials the private backends, so
// it is not reachable from outside the deployment at all: the runner reaches
// it only through the stack it was started against, which `w17ctl test`
// describes in CLIEnv.
//
//   - "cli" runs one command with the step's arguments, as an operator does.
//   - "schedule" runs a scheduled command exactly as its job does:
//     `cli --each-organization|--once --timeout <t> <command> <schedule.args>`,
//     under the scheduled-run principal the CLI stamps itself, and reads the
//     run's record — its started and finished|failed lines, one trace — back
//     into the response.
//
// A step's input is `args` (what follows the command: positionals, then
// flags, as strings), `stdin`, and `org`: an organization's id or slug,
// which runs the command in that organization alone (`cli --org <org>
// <command> <args>`, the run a scheduled job makes for it) — what a command
// over organization-scoped models needs, since the CLI reads no W17-Org
// header. A "schedule" step takes none of them, since the job passes nothing
// else. The response is
//
//	exit_code    the process's exit code
//	stdout       the one JSON document the command printed, decoded (absent
//	             when it printed none, or several)
//	outputs      every JSON document it printed, in order — one per
//	             organization in a scheduled run
//	stdout_text  stdout as printed
//	stderr       stderr as printed
//	run          a "schedule" step's record: trace_id, outcome ("finished" or
//	             "failed"), exit_code, command, organizations
//
// A non-zero exit is a refusal: a CallError whose Code is the gRPC status the
// CLI printed (`rpc error: code = NotFound …`, in the SCREAMING_SNAKE spelling
// every transport uses) and whose Status is the exit code, so `expect_error`
// asserts it as on any surface. One with no status (a usage error, exit 2)
// has no Code; a step asserts it with `expect: {exit_code: 2, stderr: …}`,
// which is matched against the response the caller returns beside the error.
//
// Authentication is the CLI's own: a step that names a token (`token_from`)
// hands it to the container as <PREFIX>_TOKEN, which the CLI presents to the
// surface's auth method (principal.Operator). Without one the command runs as
// an operator with no token does — and a scheduled run as its job does, with
// none. The token travels in the environment of the `docker` process, never
// on its command line.

// CLIEnv names the variable `w17ctl test` describes the stack's CLI in, as
// JSON (CLIConfig). Unset: no CLI scenario can run, and they are skipped.
const CLIEnv = "W17_E2E_CLI"

// CLIStepTimeout bounds one CLI step: a command that never ends would
// otherwise hold the whole run. A scheduled run's own --timeout is longer
// (24h by default) and means the deployment's scheduler, not a test.
var CLIStepTimeout = 10 * time.Minute

// CLIConfig is how the runner reaches the stack's CLI.
type CLIConfig struct {
	// Exec is the command the runner appends [-e <NAME>] <service> cli
	// <command> <args> to: a `docker compose … run --rm --no-deps -T`
	// invocation on the run's own compose project, so the command runs in a
	// one-off container of that service and never touches anything else.
	Exec []string `json:"exec"`
	// Services maps a domain to the compose service whose image carries the
	// domain's CLI (its gateway, or the composed binary that absorbs it).
	Services map[string]string `json:"services"`
	// Storage maps a domain to the service of its standalone storage tier,
	// where a scheduled run with a Root (the file GC) runs; a domain absent
	// here runs it on its Services entry (a composed binary).
	Storage map[string]string `json:"storage,omitempty"`
}

// ParseCLIConfig reads a CLIEnv value. Empty is no configuration (nil).
func ParseCLIConfig(s string) (*CLIConfig, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var c CLIConfig
	dec := json.NewDecoder(strings.NewReader(s))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("%s: %w", CLIEnv, err)
	}
	if len(c.Exec) == 0 {
		return nil, fmt.Errorf("%s: no exec — the command the CLI runs under", CLIEnv)
	}
	return &c, nil
}

// Caller is the CLI caller of domain: scheduled for the "schedule"
// transport. Nil when the configuration names no service for it.
func (c *CLIConfig) Caller(domain string, scheduled bool) *CLICaller {
	if c == nil {
		return nil
	}
	svc := c.Services[domain]
	if svc == "" {
		return nil
	}
	return &CLICaller{Exec: slices.Clone(c.Exec), Service: svc, StorageService: c.Storage[domain], TokenEnv: CLITokenEnv(domain), Scheduled: scheduled}
}

// CLITokenEnv is the variable the domain's CLI reads its token from:
// <DOMAIN>_GATEWAY_TOKEN, the gateway's environment prefix.
func CLITokenEnv(domain string) string {
	return strings.ToUpper(strings.NewReplacer("-", "_", ".", "_").Replace(domain)) + "_GATEWAY_TOKEN"
}

// CLICaller runs the CLI's commands. See CLIEnv for what it runs and how.
type CLICaller struct {
	Exec    []string
	Service string
	// StorageService runs a scheduled run with a Root (Service when empty).
	StorageService string
	TokenEnv       string
	Scheduled      bool
}

// cliRun is one finished run of the CLI.
type cliRun struct {
	argv           []string
	exit           int
	stdout, stderr []byte
}

// Call runs the step's command and answers its response (see CLIEnv).
func (c *CLICaller) Call(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string, files []FilePart) (map[string]any, error) {
	op := "cli " + strings.Join(ep.Command, " ")
	if c.Scheduled {
		op = "scheduled " + op
	}
	switch {
	case len(ep.Command) == 0:
		return nil, fmt.Errorf("%s: %s names no CLI command", op, ep.Ref)
	case len(headers) > 0:
		return nil, fmt.Errorf("%s: a CLI step sends no headers — the CLI reads none", op)
	case credential != "":
		return nil, fmt.Errorf("%s: a CLI step presents no Authorization value — name the token with token_from, which the CLI presents as %s", op, c.TokenEnv)
	case len(files) > 0:
		return nil, fmt.Errorf("%s: a CLI step uploads no files", op)
	case c.Scheduled && ep.Schedule == nil:
		return nil, fmt.Errorf("%s: %s has no schedule — run it under tests/cli/", op, ep.Ref)
	}
	args, stdin, org, err := cliInput(input)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	if c.Scheduled && (len(args) > 0 || stdin != "" || org != "") {
		return nil, fmt.Errorf("%s: a scheduled run takes no args, stdin or org — its job passes the schedule's own (schedule.args) and runs once per organization, and the step runs it as the job does", op)
	}
	run, err := c.run(ctx, ep, args, stdin, org, token)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", op, err)
	}
	resp := cliResponse(run)
	if c.Scheduled {
		rec, err := scheduledRecord(run.stderr, ep.Command, run.exit)
		if err != nil {
			return nil, fmt.Errorf("%s: %w\n  stderr: %s", op, err, truncate(run.stderr, 1024))
		}
		resp["run"] = rec
	}
	if run.exit != 0 {
		return resp, cliCallError(op, run)
	}
	return resp, nil
}

// argv is the command line the step runs.
func (c *CLICaller) argv(ep Endpoint, args []string, org, token string) []string {
	out := slices.Clone(c.Exec)
	if token != "" {
		// The name alone: docker takes the value from its own environment,
		// so the token never stands on a command line.
		out = append(out, "-e", c.TokenEnv)
	}
	if c.Scheduled && ep.Schedule.Root != "" {
		// A binary root of its own (the file GC): `<binary> gc --timeout
		// <t>`, on the storage tier's service, as its job runs it.
		svc := c.StorageService
		if svc == "" {
			svc = c.Service
		}
		out = append(out, svc, ep.Schedule.Root)
		if ep.Schedule.Timeout != "" {
			out = append(out, "--timeout", ep.Schedule.Timeout)
		}
		return append(out, ep.Schedule.Args...)
	}
	out = append(out, c.Service, "cli")
	if c.Scheduled {
		mode := "--each-organization"
		if ep.Schedule.Once {
			mode = "--once"
		}
		out = append(out, mode)
		if ep.Schedule.Timeout != "" {
			out = append(out, "--timeout", ep.Schedule.Timeout)
		}
		out = append(out, ep.Command...)
		return append(out, ep.Schedule.Args...)
	}
	if org != "" {
		out = append(out, "--org", org)
	}
	out = append(out, ep.Command...)
	return append(out, args...)
}

func (c *CLICaller) run(ctx context.Context, ep Endpoint, args []string, stdin, org, token string) (cliRun, error) {
	if len(c.Exec) == 0 || c.Service == "" {
		return cliRun{}, errors.New("no CLI configured (" + CLIEnv + ")")
	}
	ctx, cancel := context.WithTimeout(ctx, CLIStepTimeout)
	defer cancel()
	argv := c.argv(ep, args, org, token)
	cmd := exec.CommandContext(ctx, argv[0], argv[1:]...)
	cmd.Env = os.Environ()
	if token != "" {
		cmd.Env = append(cmd.Env, c.TokenEnv+"="+token)
	}
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if stdin != "" {
		cmd.Stdin = strings.NewReader(stdin)
	} else {
		cmd.Stdin = eofReader{}
	}
	err := cmd.Run()
	run := cliRun{argv: argv, stdout: stdout.Bytes(), stderr: stderr.Bytes()}
	var ee *exec.ExitError
	switch {
	case err == nil:
	case ctx.Err() != nil:
		return run, fmt.Errorf("did not finish within %s: %w\n  stderr: %s", CLIStepTimeout, ctx.Err(), truncate(run.stderr, 1024))
	case errors.As(err, &ee):
		run.exit = ee.ExitCode()
	default:
		return run, fmt.Errorf("could not run %s: %w", argv[0], err)
	}
	return run, nil
}

// eofReader is an empty stdin.
type eofReader struct{}

func (eofReader) Read([]byte) (int, error) { return 0, io.EOF }

// cliInput reads a step's input: `args`, a list of scalars, `stdin`, and
// `org`, the organization to run in.
func cliInput(input map[string]any) (args []string, stdin, org string, err error) {
	for k, v := range input {
		switch k {
		case "args":
			list, ok := v.([]any)
			if !ok {
				return nil, "", "", fmt.Errorf("input.args is %T — give a list of the arguments that follow the command", v)
			}
			for i, a := range list {
				switch a.(type) {
				case map[string]any, []any, nil:
					return nil, "", "", fmt.Errorf("input.args[%d] is %T — an argument is a scalar (a message-valued flag takes its JSON as a string)", i, a)
				}
				args = append(args, runtime.Text(a))
			}
		case "stdin":
			s, ok := v.(string)
			if !ok {
				return nil, "", "", fmt.Errorf("input.stdin is %T — give the text the command reads", v)
			}
			stdin = s
		case "org":
			s, ok := v.(string)
			if !ok || strings.TrimSpace(s) == "" {
				return nil, "", "", fmt.Errorf("input.org is %T %v — give the id or slug of the organization the command runs in", v, v)
			}
			org = s
		default:
			return nil, "", "", fmt.Errorf("input.%s: a CLI step's input is `args`, `stdin` and `org`", k)
		}
	}
	return args, stdin, org, nil
}

// cliResponse is a run as the response a step matches.
func cliResponse(run cliRun) map[string]any {
	resp := map[string]any{
		"exit_code":   float64(run.exit),
		"stdout_text": string(run.stdout),
		"stderr":      string(run.stderr),
	}
	if docs, ok := jsonDocuments(run.stdout); ok {
		resp["outputs"] = docs
		if len(docs) == 1 {
			resp["stdout"] = docs[0]
		}
	}
	return resp
}

// jsonDocuments decodes stdout as a sequence of JSON documents (the CLI
// prints one per command, so one per organization of a scheduled run). ok is
// false when stdout is not that.
func jsonDocuments(out []byte) ([]any, bool) {
	dec := json.NewDecoder(bytes.NewReader(out))
	docs := []any{}
	for {
		var v any
		err := dec.Decode(&v)
		if errors.Is(err, io.EOF) {
			return docs, true
		}
		if err != nil {
			return nil, false
		}
		docs = append(docs, v)
	}
}

// rpcStatusRe finds the status the CLI printed for a refused call
// (`<binary>: rpc error: code = NotFound desc = …`).
var rpcStatusRe = regexp.MustCompile(`rpc error: code = ([A-Za-z]+) desc = (.*)`)

// cliCallError is a non-zero exit as the refusal every transport answers.
func cliCallError(op string, run cliRun) *CallError {
	e := &CallError{Op: fmt.Sprintf("%s (exit %d)", op, run.exit), Status: run.exit, Raw: truncate(run.stderr, 512)}
	if m := rpcStatusRe.FindSubmatch(run.stderr); m != nil {
		e.Code = screamingSnake(string(m[1]))
		e.Message = strings.TrimSpace(string(m[2]))
	}
	return e
}

// Error lines of a scheduled run (the generated CLI's eachOrganization).
var (
	schedStartedRe  = regexp.MustCompile(`(?m)^[^:\n]*: scheduled run of "(.*)" started \(trace ([0-9a-f]{32})\)$`)
	schedFinishedRe = regexp.MustCompile(`(?m)^[^:\n]*: scheduled run (finished|failed \(exit (\d+)\)) in \S+ \(trace ([0-9a-f]{32})\)$`)
	schedOrgRe      = regexp.MustCompile(`(?m)^[^:\n]*: organization (\S+)$`)
)

// scheduledRecord reads a scheduled run's record off its stderr: the started
// line first and the finished or failed line last, naming one trace — what
// the job's log holds. A run whose record is missing a line, names two
// traces, or reports an outcome its exit code contradicts fails the step: the
// record is the run's history in a deployment, and one that does not say
// what happened is a defect.
func scheduledRecord(stderr []byte, command []string, exit int) (map[string]any, error) {
	start := schedStartedRe.FindAllSubmatch(stderr, -1)
	if len(start) != 1 {
		return nil, fmt.Errorf("the scheduled run wrote %d \"started\" line(s), want one — its record does not say it started", len(start))
	}
	end := schedFinishedRe.FindAllSubmatch(stderr, -1)
	if len(end) != 1 {
		return nil, fmt.Errorf("the scheduled run wrote %d \"finished\"/\"failed\" line(s), want one — its record does not say how it ended", len(end))
	}
	if got, want := string(start[0][1]), strings.Join(command, " "); got != want {
		return nil, fmt.Errorf("the scheduled run's record names the command %q, want %q", got, want)
	}
	trace := string(start[0][2])
	if t := string(end[0][3]); t != trace {
		return nil, fmt.Errorf("the scheduled run started under trace %s and ended under %s — one run is one trace", trace, t)
	}
	outcome, code := "finished", 0
	if strings.HasPrefix(string(end[0][1]), "failed") {
		outcome = "failed"
		_, _ = fmt.Sscan(string(end[0][2]), &code)
	}
	if code != exit {
		return nil, fmt.Errorf("the scheduled run's record says exit %d and the process exited %d", code, exit)
	}
	orgs := []any{}
	for _, m := range schedOrgRe.FindAllSubmatch(stderr, -1) {
		orgs = append(orgs, string(m[1]))
	}
	return map[string]any{
		"trace_id":      trace,
		"outcome":       outcome,
		"exit_code":     float64(code),
		"command":       strings.Join(command, " "),
		"organizations": orgs,
	}, nil
}

var _ Caller = (*CLICaller)(nil)
