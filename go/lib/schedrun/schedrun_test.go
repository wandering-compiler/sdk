package schedrun_test

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/core/tracectx"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/schedrun"
	authpb "github.com/wandering-compiler/sdk/go/pb/consoleapi/auth"
)

// What one hop of a run's call delivers, read as the callee reads it.
func delivered(ctx context.Context) context.Context {
	return callmeta.Callee(context.Background(), callmeta.ForHop(ctx))
}

func TestARunCarriesTheSchedulePrincipalAndItsTrace(t *testing.T) {
	ctx, run, err := schedrun.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	callee := delivered(ctx)
	if !principal.Scheduled(callee) {
		t.Error("the callee does not see a scheduled run")
	}
	if principal.CallerUserID(callee) != "" || principal.DataScope(callee) != "" {
		t.Error("a run without an organization carries a user or a range")
	}
	tr, ok := tracectx.FromContext(ctx)
	if !ok || tr.TraceIDString() != run.TraceID() || len(run.TraceID()) != 32 {
		t.Errorf("trace = %v %v, run %s", tr, ok, run.TraceID())
	}
	if got := callmeta.Incoming(callee).Values(callmeta.Traceparent); len(got) != 1 || got[0] != tr.Traceparent() {
		t.Errorf("callee traceparent = %v, want the run's %s", got, tr.Traceparent())
	}
}

func TestAnOrganizationsRunHoldsItsWholeRange(t *testing.T) {
	ctx, _, err := schedrun.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	octx, err := schedrun.Organization(ctx, "org-a", []string{"org_id", "tenant_id"})
	if err != nil {
		t.Fatal(err)
	}
	// The next organization replaces the last one, never adds to it.
	octx, err = schedrun.Organization(octx, "org-b", []string{"org_id", "tenant_id"})
	if err != nil {
		t.Fatal(err)
	}
	callee := delivered(octx)
	if principal.DataScope(callee) != principal.DataScopeOrg || !principal.Scheduled(callee) {
		t.Errorf("range %q, scheduled %v", principal.DataScope(callee), principal.Scheduled(callee))
	}
	for _, s := range []string{"org_id", "tenant_id"} {
		if got := callmeta.Incoming(callee).Lookup(principal.ScopeKey(s)); len(got) != 1 || got[0] != "org-b" {
			t.Errorf("%s = %v, want [org-b]", s, got)
		}
	}
	// The run's own context is unchanged: the next organization starts clean.
	if got := callmeta.Incoming(delivered(ctx)).Lookup(principal.ScopeKey("org_id")); len(got) != 0 {
		t.Errorf("the run's context carries %v", got)
	}
}

// An organization's run labels what it emits with that organization (under
// every organization scope name), replacing the last one: a hub that
// partitions by label delivers its events to the organization's members.
// A run without an organization carries no labels.
func TestAnOrganizationsRunLabelsItsEvents(t *testing.T) {
	ctx, _, err := schedrun.Start(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := eventbus.LabelsFromContext(delivered(ctx)); got != nil {
		t.Errorf("a run without an organization carries labels %v", got)
	}
	octx, err := schedrun.Organization(ctx, "org-a", []string{"org_id", "Tenant_ID"})
	if err != nil {
		t.Fatal(err)
	}
	octx, err = schedrun.Organization(octx, "org-b", []string{"org_id", "Tenant_ID"})
	if err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]context.Context{"the run's own emit": octx, "its callee's emit": delivered(octx)} {
		got := eventbus.LabelsFromContext(c)
		if len(got) != 2 || got["org_id"] != "org-b" || got["tenant_id"] != "org-b" {
			t.Errorf("%s: labels %v, want org_id and tenant_id = org-b", name, got)
		}
	}
}

// A served call can neither become a run nor move its calls into an
// organization: both writers refuse a context with incoming metadata.
func TestAServedCallIsNeverARun(t *testing.T) {
	served := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", "env", "x-w17-scope-org_id", "org-a"))
	if _, _, err := schedrun.Start(served); !errors.Is(err, schedrun.ErrServedCall) {
		t.Errorf("Start on a served call: %v", err)
	}
	if _, err := schedrun.Organization(served, "org-b", []string{"org_id"}); !errors.Is(err, schedrun.ErrServedCall) {
		t.Errorf("Organization on a served call: %v", err)
	}
	if _, err := schedrun.Organization(context.Background(), "org-b", []string{"org_id"}); !errors.Is(err, schedrun.ErrNotARun) {
		t.Errorf("Organization outside a run: %v", err)
	}
	ctx, _, _ := schedrun.Start(context.Background())
	if _, err := schedrun.Organization(ctx, "", []string{"org_id"}); err == nil {
		t.Error("an empty organization was accepted")
	}
}

func TestARunReplacesAnOperatorsPrincipal(t *testing.T) {
	ctx, err := principal.Operator(context.Background(), principal.OperatorPrincipal{
		Envelope: &authpb.SignInResp{UserId: "u-ops"},
		Scopes:   map[string]string{"org_id": "org-a"},
		Device:   "jkt",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, _, err = schedrun.Start(ctx)
	if err != nil {
		t.Fatal(err)
	}
	callee := delivered(ctx)
	if !principal.Scheduled(callee) || principal.CallerUserID(callee) != "" {
		t.Errorf("scheduled %v, user %q", principal.Scheduled(callee), principal.CallerUserID(callee))
	}
	if _, ok := principal.Scope(callee, "org_id"); ok {
		t.Error("the operator's scope rode along with the run")
	}
	if _, ok := principal.DeviceID(callee); ok {
		t.Error("the operator's device rode along with the run")
	}
}
