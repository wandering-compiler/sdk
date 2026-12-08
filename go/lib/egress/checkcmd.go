package egress

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/encoding/protojson"

	checkpb "github.com/wandering-compiler/sdk/go/pb/w17/egresscheck"
	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/binroots"
)

// CheckCommand is the word a bundle's binary runs its clients' checks
// under: `<binary> check-clients [--client NAME]… [--json]`. It is one of the
// binary's reserved words (binroots), so the compiler refuses a project
// command that would be shadowed by it.
const CheckCommand = binroots.CheckClients

// The exit codes of [CheckCommand]: every client OK; a client FAILED (its
// configuration is wrong) or the command could not run; no client failed
// but one's vendor did not answer in a way that tells (UNAVAILABLE).
const (
	CheckExitOK          = 0
	CheckExitFailed      = 1
	CheckExitUnavailable = 3
)

const checkUsage = `usage: <binary> check-clients [--client NAME]... [--json]

Check that this bundle's egress clients (proto/clients/) are configured for
the environment it runs in: each DSN parses, its host resolves, TLS
handshakes and the vendor accepts the credential — or what the client's
(w17.egress_client).check says instead. The vendor is contacted: run it
where the bundle runs, never in a test suite.

Exit status: 0 every client OK (or deliberately unconfigured here); 1 a
client FAILED (or the check could not run); 3 none failed, but a vendor did
not answer in a way that tells (UNAVAILABLE: a timeout, a 5xx).

  --client NAME   check only this client (repeatable); default every one
  --json          print the response as JSON (w17.egresscheck.EgressCheckResponse)
`

// DispatchCheck runs [CheckCommand] when argv starts with it: register
// serves the bundle's clients and their check (the generated egress
// package's Register) on an in-process connection of its own, configured
// as the bundle's boot configures them, and the checks run over it — the
// same process image, environment and network as the serving bundle, none
// of its state. It reports whether argv was the command, and the exit code
// (CheckExit*); the report goes to out.
func DispatchCheck(ctx context.Context, argv []string, register func(grpc.ServiceRegistrar) error, out io.Writer) (handled bool, code int) {
	if len(argv) == 0 || argv[0] != CheckCommand {
		return false, 0
	}
	fs := flag.NewFlagSet(CheckCommand, flag.ContinueOnError)
	fs.SetOutput(out)
	fs.Usage = func() { fmt.Fprint(out, checkUsage) }
	var clients multiFlag
	fs.Var(&clients, "client", "")
	asJSON := fs.Bool("json", false, "")
	if err := fs.Parse(argv[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return true, CheckExitOK
		}
		return true, CheckExitFailed
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(out, "check-clients: unexpected argument %q\n\n%s", fs.Arg(0), checkUsage)
		return true, CheckExitFailed
	}
	conn := inprocgrpc.New()
	if err := register(conn); err != nil {
		fmt.Fprintf(out, "check-clients: %v\n", err)
		return true, CheckExitFailed
	}
	resp, err := checkpb.NewEgressCheckClient(conn).Check(ctx, &checkpb.EgressCheckRequest{Clients: clients})
	if err != nil {
		fmt.Fprintf(out, "check-clients: %v\n", err)
		return true, CheckExitFailed
	}
	if *asJSON {
		b, err := protojson.MarshalOptions{Multiline: true, Indent: "  "}.Marshal(resp)
		if err != nil {
			fmt.Fprintf(out, "check-clients: %v\n", err)
			return true, CheckExitFailed
		}
		fmt.Fprintln(out, string(b))
	} else {
		WriteCheckReport(out, resp)
	}
	return true, CheckExitCode(resp)
}

// CheckExitCode is the exit code a response makes: FAILED wins over
// UNAVAILABLE.
func CheckExitCode(resp *checkpb.EgressCheckResponse) int {
	code := CheckExitOK
	for _, r := range resp.GetResults() {
		switch r.GetStatus() {
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_OK, checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNCONFIGURED:
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNAVAILABLE:
			if code == CheckExitOK {
				code = CheckExitUnavailable
			}
		default:
			return CheckExitFailed
		}
	}
	return code
}

// WriteCheckReport prints a response for a person (and a deploy log): one
// line per client, its notes indented under it.
func WriteCheckReport(out io.Writer, resp *checkpb.EgressCheckResponse) {
	env := resp.GetEnvironment()
	if env == "" {
		env = "(W17_ENV unset)"
	}
	fmt.Fprintf(out, "egress client checks — environment %s\n", env)
	if len(resp.GetResults()) == 0 {
		fmt.Fprintln(out, "  no egress clients")
	}
	for _, r := range resp.GetResults() {
		verdict := "ok"
		switch r.GetStatus() {
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_FAILED:
			verdict = "FAILED"
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNAVAILABLE:
			verdict = "UNAVAILABLE"
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNCONFIGURED:
			verdict = "unconfigured"
		case checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_OK:
		default:
			verdict = "?"
		}
		fmt.Fprintf(out, "  %-11s %s (%s)\n", verdict, r.GetClient(), r.GetDuration())
		for _, n := range r.GetNotes() {
			fmt.Fprintf(out, "              %s\n", n)
		}
		if r.GetReason() != "" {
			fmt.Fprintf(out, "              → %s\n", r.GetReason())
		}
	}
}

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }

func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}
