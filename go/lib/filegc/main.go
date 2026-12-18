package filegc

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/binroots"
)

// Command is the binary root that runs a collection: `<binary> gc`.
const Command = binroots.GC

// DefaultTimeout bounds a run started without --timeout. The scheduled job
// passes its own, shorter than the time between two of its ticks.
const DefaultTimeout = time.Hour

// Summary is the one JSON document a run prints on stdout.
type Summary struct {
	Deleted        int      `json:"deleted"`
	Referenced     int      `json:"referenced"`
	Refused        int      `json:"refused"`
	Failed         int      `json:"failed"`
	PendingUnknown int      `json:"pending_unknown"`
	Connections    []Report `json:"connections"`
}

// Main is `<binary> gc [--timeout <d>] [--batch <n>] [--connection <name>]`.
//
// It writes the record every scheduled run writes — `gc: scheduled run of
// "gc" started (trace <id>)` first and `gc: scheduled run finished|failed
// (exit 1) in <d> (trace <id>)` last, on stderr — and the Summary on stdout.
// A connection whose database fails stops only itself; the run fails (exit
// 1) when any connection failed or any delete did.
func Main(ctx context.Context, args []string, cfg *Config, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet(Command, flag.ContinueOnError)
	fs.SetOutput(stderr)
	timeout := fs.Duration("timeout", DefaultTimeout, "stop starting new work after this long")
	batch := fs.Int("batch", DefaultBatch, "rows of one field read at a time")
	only := fs.String("connection", "", "collect this connection only")
	fs.Usage = func() {
		fmt.Fprint(stderr, "usage: <binary> gc [--timeout <d>] [--batch <n>] [--connection <name>]\n\n"+
			"Deletes the uploaded files no row references any more, once their field's\n"+
			"retention has passed, and records each decision in the connection's w17_gc.\n\n")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil // asked for, and answered
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("gc: unexpected argument %q", fs.Arg(0))
	}
	if cfg == nil || len(cfg.Connections) == 0 {
		return errors.New("gc: this bundle has no file field with a retention — nothing is collected (declare `retention` on the field's upload or its store)")
	}
	if *timeout <= 0 {
		return fmt.Errorf("gc: --timeout %s must be positive", *timeout)
	}
	var conns []Connection
	for _, c := range cfg.Connections {
		if *only == "" || c.Name == *only {
			conns = append(conns, c)
		}
	}
	if len(conns) == 0 {
		return fmt.Errorf("gc: --connection %q is not one this bundle collects", *only)
	}

	trace := tracectx.New("").TraceIDString()
	started := time.Now()
	fmt.Fprintf(stderr, "gc: scheduled run of %q started (trace %s)\n", Command, trace)
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()

	sum := Summary{Connections: []Report{}}
	var failed []error
	for _, c := range conns {
		rep, err := runConnection(ctx, c, cfg.OpenStore, Options{Batch: *batch, Log: func(f string, a ...any) { fmt.Fprintf(stderr, f+"\n", a...) }})
		sum.Connections = append(sum.Connections, rep)
		sum.Deleted += rep.Deleted
		sum.Referenced += rep.Referenced
		sum.Refused += rep.Refused
		sum.Failed += rep.Failed
		sum.PendingUnknown += rep.PendingUnknown
		if err != nil {
			fmt.Fprintf(stderr, "gc: %v\n", err)
			failed = append(failed, err)
		}
	}
	out, err := json.Marshal(sum)
	if err == nil {
		_, err = fmt.Fprintf(stdout, "%s\n", out)
	}
	if err != nil {
		failed = append(failed, err)
	}
	elapsed := time.Since(started).Round(time.Millisecond)
	if len(failed) > 0 {
		fmt.Fprintf(stderr, "gc: scheduled run failed (exit 1) in %s (trace %s)\n", elapsed, trace)
		return fmt.Errorf("gc: %d connection(s) did not finish cleanly: %w", len(failed), errors.Join(failed...))
	}
	fmt.Fprintf(stderr, "gc: scheduled run finished in %s (trace %s)\n", elapsed, trace)
	return nil
}

func runConnection(ctx context.Context, c Connection, open func(context.Context, string) (Deleter, error), opts Options) (Report, error) {
	if c.Open == nil {
		return Report{Connection: c.Name}, fmt.Errorf("connection %s: no opener", c.Name)
	}
	db, err := c.Open(ctx)
	if err != nil {
		return Report{Connection: c.Name}, fmt.Errorf("connection %s: %w", c.Name, err)
	}
	defer db.Close()
	return Run(ctx, db, c, open, opts)
}
