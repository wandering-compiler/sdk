package mdcontract_test

// Multi-value semantics: how the SDK readers (and the event filter) read a
// key that arrives with several values, delivered in-process and over the
// wire.

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	"github.com/wandering-compiler/sdk/go/lib/reqmeta"
)

// sendRaw calls each backend with pairs appended to its outgoing metadata
// and hands the served context to read.
func sendRaw(t *testing.T, pairs []string, read func(t *testing.T, name string, ctx context.Context)) {
	t.Helper()
	for _, mk := range transports {
		var served context.Context
		tr := mk(t, func(ctx context.Context) error {
			served = ctx
			return nil
		})
		t.Run(tr.name, func(t *testing.T) {
			if err := callEcho(callmetatest.AppendToOutgoingContext(context.Background(), pairs...), tr.cc); err != nil {
				t.Fatal(err)
			}
			read(t, tr.name, served)
		})
	}
}

// x-w17-data-scope: one known value is the range; several values, an
// unknown value or an empty one read as "owner" (the narrowest), never as
// "no audience". Deliberate change (report 01a280aa-0c94, item 5): the
// generated storage guard (the platform's storage generator,
// emitScopeGuardPreamble, reading reqmeta's DataScope) kept an unknown
// single value as it was; it reads the same rule now.
func TestMultiValue_DataScope(t *testing.T) {
	cases := []struct {
		vals []string
		want string
	}{
		{nil, ""},
		{[]string{"owner"}, "owner"},
		{[]string{"org"}, "org"},
		{[]string{"all"}, "all"},
		{[]string{"org", "org"}, "owner"},
		{[]string{"org", "all"}, "owner"},
		{[]string{"bogus"}, "owner"},
		{[]string{""}, "owner"},
	}
	for _, c := range cases {
		var pairs []string
		for _, v := range c.vals {
			pairs = append(pairs, principal.DataScopeMetadataKey, v)
		}
		t.Run(c.want+"/"+joinVals(c.vals), func(t *testing.T) {
			sendRaw(t, pairs, func(t *testing.T, name string, ctx context.Context) {
				if got := principal.DataScope(ctx); got != c.want {
					t.Errorf("DataScope(%q) = %q, want %q", c.vals, got, c.want)
				}
				if got := reqmeta.From(ctx).DataScope(); got != c.want {
					t.Errorf("reqmeta DataScope(%q) = %q, want %q (the storage guard's reading)", c.vals, got, c.want)
				}
			})
		})
	}
}

func joinVals(vs []string) string {
	if vs == nil {
		return "none"
	}
	s := ""
	for i, v := range vs {
		if i > 0 {
			s += ","
		}
		s += "[" + v + "]"
	}
	return s
}

// Gateway-owned keys sent twice: the first value is what the readers read
// — except where a reader refuses ambiguity: DeviceID and KindFrom answer
// nothing for two values, EnvelopeBytes refuses them.
func TestMultiValue_GatewayOwnedFirstValue(t *testing.T) {
	pairs := []string{
		"x-w17-user", userEnc(authResp("first")),
		"x-w17-user", userEnc(authResp("second")),
		"x-w17-scope-org_id", "o-first",
		"x-w17-scope-org_id", "o-second",
		"w17-label-org", "l-first",
		"w17-label-org", "l-second",
		"x-w17-device", "d1",
		"x-w17-device", "d2",
		"x-w17-principal-kind", "web",
		"x-w17-principal-kind", "web",
		"x-w17-host", "h1",
		"x-w17-host", "h2",
		"x-w17-audience", " a1 ",
		"x-w17-audience", "a2",
	}
	sendRaw(t, pairs, func(t *testing.T, name string, ctx context.Context) {
		r := readAll(ctx)
		if r.CallerUserID != "first" || r.Scopes["org_id"] != "o-first" || r.Labels["org"] != "l-first" ||
			r.Host != "h1" || r.Audience != "a1" || r.Proof != "d1" {
			t.Errorf("readers = %+v", r)
		}
		if r.DeviceOK || r.DeviceID != "" {
			t.Errorf("DeviceID = %q, %v; want none for two values", r.DeviceID, r.DeviceOK)
		}
		if r.Kind != "" {
			t.Errorf("KindFrom = %q; want none for two values", r.Kind)
		}
		if l, ok := principal.Label(ctx, "org"); !ok || l != "l-first" {
			t.Errorf("Label = %q, %v", l, ok)
		}
		if _, present, err := principal.EnvelopeBytes(ctx); !present || !errors.Is(err, principal.ErrNoPrincipal) {
			t.Errorf("EnvelopeBytes: present %v, err %v; want a refusal", present, err)
		}
		// The event keeps the first value of a gateway-owned key too.
		snap := eventbus.MetadataFromContext(ctx)
		// Deliberate change (report 01a280aa-0c94, item 6): the event kept
		// the audience raw (" a1 ") where principal.Audience reads "a1"; it
		// keeps what the reader reads.
		for k, want := range map[string]string{"x-w17-scope-org_id": "o-first", "w17-label-org": "l-first", "x-w17-host": "h1", "x-w17-audience": "a1"} {
			if snap[k] != want {
				t.Errorf("event %s = %q, want %q", k, snap[k], want)
			}
		}
		if got := eventbus.LabelsFromContext(ctx); !reflect.DeepEqual(got, map[string]string{"org": "l-first"}) {
			t.Errorf("LabelsFromContext = %v", got)
		}
	})
}

// Language and format locale: the last non-blank value wins, in the readers
// and in the event; the event keeps the last value when every one is blank.
func TestMultiValue_LocaleLastNonBlank(t *testing.T) {
	pairs := []string{
		"w17-language", "de",
		"w17-language", "cs",
		"w17-language", "  ",
		"w17-format-locale", "fr-FR",
		"w17-format-locale", "",
		"x-custom", "a",
		"x-custom", "b",
		"x-blank", "",
		"x-blank", " ",
	}
	sendRaw(t, pairs, func(t *testing.T, name string, ctx context.Context) {
		r := readAll(ctx)
		if r.Locale != "cs" || r.FormatLocale != "fr-FR" {
			t.Errorf("locale %q, format %q; want cs, fr-FR", r.Locale, r.FormatLocale)
		}
		snap := eventbus.MetadataFromContext(ctx)
		for k, want := range map[string]string{"w17-language": "cs", "w17-format-locale": "fr-FR", "x-custom": "b", "x-blank": " "} {
			if v, ok := snap[k]; !ok || v != want {
				t.Errorf("event %s = %q (present %v), want %q", k, v, ok, want)
			}
		}
	})
}
