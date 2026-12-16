package callmeta

import (
	"reflect"
	"strings"
	"testing"

	"google.golang.org/grpc/metadata"
)

// A client's metadata keeps only what a client may state; every system
// key, credential and transport key is dropped, and a bad value drops its
// key whole.
func TestParseUntrusted(t *testing.T) {
	DeclarePluginCustom("untrustedtest", true, "w17-untrustedtest-ticket")
	DeclarePluginCustom("untrustedtest2", false, "w17-untrustedtest-hint")
	got := ParseUntrusted(metadata.MD{
		"x-w17-user": {"forged"}, "x-w17-scope-org_id": {"evil"}, "w17-label-org": {"evil"},
		"x-w17-data-scope": {"all"}, "w17-tx-id": {"tx"}, "w17-origins": {"o"},
		"authorization": {"Bearer t"}, "cookie": {"c"}, "dpop": {"p"},
		":authority": {"h"}, "content-type": {"application/grpc"}, "user-agent": {"ua"},
		"grpc-timeout": {"1S"}, "grpcgateway-cookie": {"c"}, "x-trace-bin": {"b"},
		"w17-untrustedtest-ticket": {"t"}, "w17-untrustedtest-hint": {"h"},
		"w17-language": {"de"}, "w17-format-locale": {"de-DE"}, "w17-org": {"o1"},
		"traceparent": {"tp"}, "tracestate": {"ts"}, "baggage": {"b=1"},
		"x-request-id": {"rid-1"}, "x-custom": {"a", "b"},
		"x-ctl": {"bad\nvalue"}, "x-many": make([]string, MaxValues+1),
		"x-long": {strings.Repeat("v", MaxValueLen+1)},
	}).MD()
	want := metadata.MD{
		"w17-untrustedtest-hint": {"h"},
		"w17-language":           {"de"}, "w17-format-locale": {"de-DE"}, "w17-org": {"o1"},
		"traceparent": {"tp"}, "tracestate": {"ts"}, "baggage": {"b=1"},
		"x-request-id": {"rid-1"}, "x-custom": {"a", "b"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("ParseUntrusted\n got %v\nwant %v", got, want)
	}
	if got := ParseUntrusted(metadata.MD{"x-request-id": {"bad id"}}).MD(); len(got) != 0 {
		t.Errorf("a malformed request id was accepted: %v", got)
	}
}

// The trusted writers classify a wire key as Parse does, keep the
// principal in step with x-w17-user, and the wire key of a scope or label
// is the one parsed or built once.
func TestWireWriters(t *testing.T) {
	var b Builder
	b.AppendWire("X-W17-Scope-Org_id", "o1").AppendWire("x-w17-scope-org_id", "o2").
		SetWire("w17-label-org", "o1").AppendWire("x-other", "1").SetWire("x-w17-user", "ZW52")
	m := b.Meta()
	if v, n := m.Scope("org_id"); v != "o1" || n != 2 {
		t.Errorf("scope %q %d", v, n)
	}
	if v, _ := m.Label("org"); v != "o1" || !m.Principal().OK() {
		t.Errorf("label %q principal %v", v, m.Principal().OK())
	}
	m = m.Edit().SetWire("x-w17-scope-org_id").SetWire("x-w17-user").Meta()
	if _, n := m.Scope("org_id"); n != 0 || m.Principal().OK() {
		t.Error("SetWire without values left the key")
	}
	env := ParseEnvelope(map[string]string{"W17-Language": "cs", "w17-tx-id": "t", "x-w17-scope-org_id": "o"},
		func(k string) bool { return k == "w17-tx-id" })
	if !reflect.DeepEqual(env.MD(), metadata.MD{"w17-language": {"cs"}, "x-w17-scope-org_id": {"o"}}) {
		t.Errorf("envelope %v", env.MD())
	}
	var keys []string
	Parse(metadata.MD{"x-w17-scope-a": {"1"}, "w17-label-b": {"2"}}).RangeWire(func(k string, _ []string) bool {
		keys = append(keys, k)
		return true
	})
	if len(keys) != 2 || testing.AllocsPerRun(10, func() {
		Parse(metadata.MD{}).RangeWire(func(string, []string) bool { return true })
	}) > 1 {
		t.Errorf("RangeWire keys %v", keys)
	}
}
