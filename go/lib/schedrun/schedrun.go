// Package schedrun is a scheduled run of a CLI command ((w17.cli).schedule)
// as the generated CLI starts it: the scheduled-run principal and one trace
// on every call the run makes, and the organization range it holds.
//
// The generated CLI is its one caller. A run is a ROOT: it is started from a
// context that serves no call (the CLI's own, under the job the target's
// scheduler started), and both writers refuse a context that does — a
// request's handler can neither turn itself into a scheduled run nor move
// its calls into an organization this way. What they write is what the
// scope guards and the readers already know: principal kind "schedule"
// ([principal.KindSchedule]), no user, and for one organization its whole
// range (x-w17-data-scope "org", its id under every organization scope).
// Nothing grants anything for the kind.
package schedrun

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// ErrServedCall refuses a context that serves a call: a scheduled run starts
// from none.
var ErrServedCall = errors.New("schedrun: a scheduled run starts from a context that serves no call")

// ErrNotARun refuses [Organization] on a context [Start] did not return.
var ErrNotARun = errors.New("schedrun: not a scheduled run's context")

// Run is one scheduled run: its trace and when it started.
type Run struct {
	trace   tracectx.Trace
	started time.Time
}

// TraceID is the run's trace id (lower-case hex), which every call of the
// run carries and its log lines name.
func (r *Run) TraceID() string { return r.trace.TraceIDString() }

// Elapsed is how long the run has taken so far.
func (r *Run) Elapsed() time.Duration { return time.Since(r.started) }

// Start begins a scheduled run: ctx whose calls carry the scheduled-run
// principal (principal kind "schedule", no user: any principal ctx was to
// send is dropped) and a new root trace. A ctx
// that serves a call (it carries incoming metadata) is refused.
func Start(ctx context.Context) (context.Context, *Run, error) {
	if !callmeta.Incoming(ctx).Empty() {
		return ctx, nil, ErrServedCall
	}
	r := &Run{trace: tracectx.New(""), started: time.Now()}
	ctx = tracectx.NewContext(ctx, r.trace)
	ctx, err := callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error {
		// The run IS the schedule principal: one the CLI authenticated
		// as before (principal.Operator) does not ride along with it.
		b.DropRelayed().Set(callmeta.Kind, principal.KindSchedule)
		return nil
	})
	return ctx, r, err
}

// Organization is a run's ctx holding organization org's whole range: the
// data scope "org" and org under every organization scope name of the
// domain (scopes: `org_id`, …), replacing any organization it held. The
// same names carry org as broadcast labels (`w17-label-org_id`), so an
// event the run emits — and one its subscribers emit in turn — is labelled
// with the organization it belongs to: a hub that partitions its events by
// label delivers it to that organization's members, where an unlabelled
// event reaches nobody (restgw's entitled rule). Refused
// on a ctx [Start] did not return, on one that serves a call, and for an
// empty org.
func Organization(ctx context.Context, org string, scopes []string) (context.Context, error) {
	if !callmeta.Incoming(ctx).Empty() {
		return ctx, ErrServedCall
	}
	out := callmeta.Outgoing(ctx)
	if k := out.Values(callmeta.Kind); len(k) != 1 || k[0] != principal.KindSchedule {
		return ctx, ErrNotARun
	}
	if org == "" {
		return ctx, errors.New("schedrun: an organization's run needs its id")
	}
	return callmeta.EditOutgoing(ctx, func(b *callmeta.Builder) error {
		b.Set(callmeta.DataScope, principal.DataScopeOrg)
		list := []string{org} // shared by every scope: never written again
		for _, s := range scopes {
			b.SetScopeOwned(strings.ToLower(principal.ScopeKey(s)), list)
			b.SetLabel(strings.ToLower(s), org)
		}
		return nil
	})
}
