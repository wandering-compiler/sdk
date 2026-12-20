package exporter

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// Set is the exporters a bundle registered, for its system-events
// subscriber: the generated plugin wiring adds each plugin's exporters
// (plugin.yaml `exporters:`, registered by the plugin on its
// HandlerRegistry), and the generated subscriber starts them, hands them to
// subscriber.Serve, and flushes and stops them in its drain.
//
// Generated-code runtime: Set carries no compatibility promise (the
// package documentation).
type Set struct {
	// StartTimeout bounds each exporter's Start. 0 → the environment's
	// W17_EXPORTER_START_TIMEOUT ([EnvStartTimeout]), else
	// [DefaultStartTimeout].
	StartTimeout time.Duration

	mu      sync.Mutex
	list    []*entry
	started bool
}

// DefaultStartTimeout bounds an exporter's Start when neither
// Set.StartTimeout nor W17_EXPORTER_START_TIMEOUT says otherwise.
const DefaultStartTimeout = 30 * time.Second

// EnvStartTimeout is the environment Set.Start reads the bound of an
// exporter's Start from: a Go duration (45s); unset, or not a positive
// duration (said in the log), is DefaultStartTimeout.
const EnvStartTimeout = "W17_EXPORTER_START_TIMEOUT"

// startTimeout is the bound of one exporter's Start.
func (s *Set) startTimeout() time.Duration {
	if s.StartTimeout > 0 {
		return s.StartTimeout
	}
	v := strings.TrimSpace(os.Getenv(EnvStartTimeout))
	if v == "" {
		return DefaultStartTimeout
	}
	d, err := time.ParseDuration(v)
	if err != nil || d <= 0 {
		log.Printf("exporter: %s=%q is not a positive duration; using %s", EnvStartTimeout, v, DefaultStartTimeout) //nolint:gosec // G706: %q quotes the value.
		return DefaultStartTimeout
	}
	return d
}

// startOne runs x's Start within timeout. An exporter that does not return
// by then — one that ignores its ctx — is abandoned: the boot fails naming
// it, and it is not stopped (its Start never finished).
func startOne(ctx context.Context, x *entry, host Host, timeout time.Duration) error {
	sctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("panic: %v", r)
			}
		}()
		done <- x.exp.Start(sctx, host)
	}()
	select {
	case err := <-done:
		if err == nil {
			return nil
		}
		if errors.Is(err, context.DeadlineExceeded) && sctx.Err() != nil && ctx.Err() == nil {
			return fmt.Errorf("exporter %s: start did not finish within %s (%s): %w", x.name, timeout, EnvStartTimeout, err)
		}
		return fmt.Errorf("exporter %s: start: %w", x.name, err)
	case <-sctx.Done():
		if ctx.Err() != nil {
			return fmt.Errorf("exporter %s: start: %w", x.name, ctx.Err())
		}
		return fmt.Errorf("exporter %s: start did not return within %s (%s) — abandoned", x.name, timeout, EnvStartTimeout)
	}
}

type entry struct {
	name    string
	exp     Exporter
	decl    Declaration
	sources subscriber.Sources
	started bool
}

var nameRe = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)

// Add registers e under name — its identity in the subscriber's metrics and
// logs (`exporter-<name>`); the generated plugin registry passes
// `<activation>-<exporter>`. Its declaration is read and checked now: an
// unknown pressure, a negative buffer, a Sources list that does not parse
// or an unknown purpose refuse it, as does a second exporter of the name or
// an Add after Start.
func (s *Set) Add(name string, e Exporter) error {
	if !nameRe.MatchString(name) {
		return fmt.Errorf("exporter: name %q: want 1–64 of A–Z a–z 0–9 _ -", name)
	}
	if e == nil {
		return fmt.Errorf("exporter %s: nil", name)
	}
	d := e.Declare()
	if d.Pressure != Drop && d.Pressure != Slow {
		return fmt.Errorf("exporter %s: Declaration.Pressure is %s: say Drop or Slow", name, d.Pressure)
	}
	if d.Buffer < 0 {
		return fmt.Errorf("exporter %s: Declaration.Buffer %d is negative", name, d.Buffer)
	}
	for _, p := range d.Purposes {
		if p != PurposeMarketing && p != PurposeAudit {
			return fmt.Errorf("exporter %s: Declaration.Purposes: %d is not a purpose", name, p)
		}
	}
	src, err := subscriber.ParseSources(d.Sources)
	if err != nil {
		return fmt.Errorf("exporter %s: Declaration.Sources: %w", name, err)
	}
	d.Purposes = slices.Clone(d.Purposes)
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.started {
		return fmt.Errorf("exporter %s: registered after the subscriber started", name)
	}
	for _, x := range s.list {
		if x.name == name {
			return fmt.Errorf("exporter %s: registered twice", name)
		}
	}
	s.list = append(s.list, &entry{name: name, exp: e, decl: d, sources: src})
	return nil
}

// Len is how many exporters are registered.
func (s *Set) Len() int {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.list)
}

// Started is what [Set.Start] hands the subscriber and the bundle.
type Started struct {
	// Consumers are the exporters as the subscriber registers them, in
	// registration order: append them to subscriber.Options.Consumers.
	Consumers []subscriber.Registered
	// Endpoints are the [EndpointExporter]s' endpoints, for the bundle's
	// exporter listener ([Handler]).
	Endpoints []Endpoint
}

// Start starts every exporter (Start, in registration order) and is what
// the subscriber registers. Each Start is bounded by the start timeout
// (Set.StartTimeout, W17_EXPORTER_START_TIMEOUT, else 30s): one that fails,
// panics or has not returned by then fails the boot with an error naming
// the exporter. A failed Start stops the exporters started before it and
// is returned: the bundle does not boot. A nil Set starts nothing.
func (s *Set) Start(ctx context.Context, host Host) (Started, error) {
	var out Started
	if s == nil {
		return out, nil
	}
	s.mu.Lock()
	s.started = true
	list := slices.Clone(s.list)
	s.mu.Unlock()
	paths := map[string]string{}
	timeout := s.startTimeout()
	for _, x := range list {
		if err := startOne(ctx, x, host, timeout); err != nil {
			// The ones started before it are stopped within a bound of
			// their own: ctx may be what just ended.
			sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
			err = errors.Join(err, s.Stop(sctx))
			cancel()
			return Started{}, err
		}
		x.started = true
		out.Consumers = append(out.Consumers, x.registered())
		if ee, ok := x.exp.(EndpointExporter); ok {
			for _, ep := range ee.Endpoints() {
				if !validEndpointPath(ep.Path) || ep.Handler == nil {
					return Started{}, errors.Join(fmt.Errorf("exporter %s: endpoint %q: want a literal path (/ then segments of A–Z a–z 0–9 . _ ~ -, none . or .., an optional trailing /; no method, host or {wildcard}) and a handler", x.name, ep.Path), s.Stop(ctx))
				}
				if other, dup := paths[ep.Path]; dup {
					return Started{}, errors.Join(fmt.Errorf("exporter %s: endpoint %s is served by exporter %s already", x.name, ep.Path, other), s.Stop(ctx))
				}
				paths[ep.Path] = x.name
				out.Endpoints = append(out.Endpoints, ep)
			}
		}
	}
	return out, nil
}

// Stop flushes, then stops, every started exporter — Flush on all of them
// first, then Stop, each in registration order, within ctx (the bundle's
// drain). Called once the subscriber has returned: no Export runs. Errors
// are joined and logged by the caller; a nil Set stops nothing.
func (s *Set) Stop(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	list := slices.Clone(s.list)
	s.mu.Unlock()
	var errs []error
	for _, x := range list {
		if x.started {
			if err := x.exp.Flush(ctx); err != nil {
				errs = append(errs, fmt.Errorf("exporter %s: flush: %w", x.name, err))
			}
		}
	}
	for _, x := range list {
		if x.started {
			x.started = false
			if err := x.exp.Stop(ctx); err != nil {
				errs = append(errs, fmt.Errorf("exporter %s: stop: %w", x.name, err))
			}
		}
	}
	return errors.Join(errs...)
}

// validEndpointPath: p is a literal path http.ServeMux registers as itself
// — never read as a pattern (a method, a host, a {wildcard}), so Handler's
// mux.Handle cannot panic on it, and no two valid distinct paths conflict.
func validEndpointPath(p string) bool {
	if p == "/" {
		return true
	}
	if !strings.HasPrefix(p, "/") {
		return false
	}
	segs := strings.Split(strings.TrimSuffix(p[1:], "/"), "/")
	for _, seg := range segs {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') && c != '.' && c != '_' && c != '~' && c != '-' {
				return false
			}
		}
	}
	return true
}

// Handler serves endpoints on one mux (nil for none): what the bundle's
// exporter listener serves.
func Handler(endpoints []Endpoint) http.Handler {
	if len(endpoints) == 0 {
		return nil
	}
	mux := http.NewServeMux()
	for _, ep := range endpoints {
		mux.Handle(ep.Path, ep.Handler)
	}
	return mux
}

// registered is the exporter as the subscriber registers it. Its
// declaration becomes the subscriber's: the parts no exporter reads are
// not decoded, the inner calls' bodies it does not read are not recorded
// (subscriber.Registered.BodySources, declared by subscriber.Serve), and
// the batches are narrowed to what it selects.
func (x *entry) registered() subscriber.Registered {
	r := subscriber.Registered{Name: "exporter-" + x.name, DropBuffer: x.decl.Buffer}
	if x.decl.Pressure == Drop {
		r.Strategy = subscriber.Drop
	}
	if !x.decl.Metadata {
		r.Omits |= subscriber.Metadata
	}
	switch {
	case !x.decl.Bodies:
		r.Omits |= subscriber.Bodies
	case !x.sources.IsZero():
		src := x.sources
		r.BodySources = &src
	case len(x.decl.Purposes) > 0:
		// The gateway calls of its purposes only: their bodies are
		// recorded by the purposes; no inner call's.
		r.BodySources = &subscriber.Sources{}
	}
	r.Consumer = &consumer{entry: x}
	return r
}

// BatchOf is a subscriber batch as an exporter's, every event of it: for
// the SDK's own adapters (lib/eventlog). Like Set it carries no
// compatibility promise.
func BatchOf(b *subscriber.Batch) Batch {
	if b == nil {
		return Batch{}
	}
	return Batch{header: headerOf(b), events: b.Events}
}

func headerOf(b *subscriber.Batch) Header {
	return Header{Service: b.Service, Instance: b.Instance, Environment: b.Environment, ServiceVersion: b.ServiceVersion, Dropped: b.Dropped}
}

// consumer is an exporter as a subscriber.Consumer.
type consumer struct{ *entry }

// hidden are the parts the exporter's declaration does not read.
func (x *entry) hidden() hidden {
	var h hidden
	if !x.decl.Bodies {
		h |= hideBodies
	}
	if !x.decl.Metadata {
		h |= hideMetadata
	}
	return h
}

func (c *consumer) Consume(ctx context.Context, b *subscriber.Batch) error {
	if b == nil {
		return nil
	}
	// The batch is shared by every consumer of the subscriber, decoded
	// for the one that reads the most: this exporter is handed only what
	// its declaration reads.
	batch := newBatch(headerOf(b), c.selected(b.Events), c.hidden())
	if len(batch.events) == 0 && batch.header.Dropped == 0 {
		return nil
	}
	err := c.exp.Export(ctx, batch)
	if err != nil && c.decl.Pressure == Drop {
		log.Printf("exporter %s: %v", c.name, err)
		return nil
	}
	return err
}

// selected are the events the declaration selects: events itself when it
// narrows nothing (no copy).
func (c *consumer) selected(events []*subscriber.Event) []*subscriber.Event {
	if c.sources.IsZero() && len(c.decl.Purposes) == 0 {
		return events
	}
	var out []*subscriber.Event
	for i, ev := range events {
		if !c.wants(ev) {
			if out == nil {
				out = make([]*subscriber.Event, i, len(events))
				copy(out, events[:i])
			}
			continue
		}
		if out != nil {
			out = append(out, ev)
		}
	}
	if out == nil {
		return events
	}
	return out
}

// wants is whether the declaration selects ev (Declaration's rules).
func (c *consumer) wants(ev *subscriber.Event) bool {
	raw := ev.Raw()
	if raw.GetKind() == syseventspb.Kind_KIND_METRICS {
		return false // narrowed: snapshots are never selected
	}
	if !c.sources.IsZero() && !c.sources.Selects(raw) {
		return false
	}
	if len(c.decl.Purposes) == 0 {
		return true
	}
	edge := raw.GetEdge()
	if edge == nil {
		// An inner call: of the exporter's purposes when its Sources chose it.
		return !c.sources.IsZero()
	}
	for _, p := range edge.GetPurposes() {
		for _, want := range c.decl.Purposes {
			if p == want.wire() {
				return true
			}
		}
	}
	return false
}
