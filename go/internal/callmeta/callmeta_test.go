package callmeta

import (
	"encoding/base64"
	"errors"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/encoding/protowire"
)

func authResp(uid string) []byte {
	b := protowire.AppendTag(nil, 2, protowire.BytesType)
	return protowire.AppendString(b, uid)
}

// wireShapes are metadata the tiers send today: a gateway build, multiple
// values, scopes and labels, custom and foreign keys.
func wireShapes() map[string]metadata.MD {
	env := base64.StdEncoding.EncodeToString(authResp("u-1"))
	return map[string]metadata.MD{
		"empty": {},
		"gateway build": {
			"x-w17-user": {env}, "x-w17-scope-org_id": {"o1"}, "x-w17-scope-user_id": {"u-1"},
			"w17-label-org": {"o1"}, "x-w17-data-scope": {"org"}, "x-w17-device": {"jkt"},
			"x-w17-audience": {"client"}, "x-w17-host": {"a.example", "b.example"},
			"w17-language": {"cs", "", "de"}, "traceparent": {"00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"},
			"w17-origins": {"rest,storage"}, "x-request-id": {"rid"}, "x-w17-paging-limit": {"20"},
			"w17-tx-id": {"tx"}, "w17-conn-id": {"c"}, "x-w17-sort-by": {"3"},
		},
		"multi data scope": {"x-w17-data-scope": {"org", "all"}},
		"custom and foreign": {
			"stripe-signature": {"t=1,v1=ab"}, "x-custom": {"1", "2"}, "tracestate": {"k=v"},
			"baggage": {"a=b"}, "w17-cluster-node": {"n1"}, "x-w17-unknown": {"z"}, "w17-label-": {"x"},
			":authority": {"h"}, "content-type": {"application/grpc"},
		},
		"empty custom value": {"x-custom": {""}},
	}
}

// The codec is lossless for everything the wire carries: Parse then MD is
// the metadata parsed, key by key and value by value.
func TestCodec_RoundTrip(t *testing.T) {
	DeclareCustom("stripe-signature")
	for name, md := range wireShapes() {
		t.Run(name, func(t *testing.T) {
			got := Parse(md).MD()
			if !reflect.DeepEqual(got, md) {
				t.Errorf("Parse(md).MD()\n got %v\nwant %v", got, md)
			}
			// And again: a parsed Meta re-parses to itself.
			if again := Parse(got).MD(); !reflect.DeepEqual(again, md) {
				t.Errorf("second round trip %v", again)
			}
		})
	}
	// A scope or a label whose first value is empty names nothing and is
	// not kept (report 01a280aa-0c94, item 3: it used to round-trip as
	// present-but-empty while every reader read it as absent).
	if got := Parse(metadata.MD{"x-w17-scope-empty": {""}, "w17-label-none": {"", "x"}, "x-w17-scope-o": {"o1", ""}}).MD(); !reflect.DeepEqual(got, metadata.MD{"x-w17-scope-o": {"o1", ""}}) {
		t.Errorf("empty scope / label: %v", got)
	}
	// A key with no values is not carried (the wire never sends one), and
	// upper-case keys are lower-cased as grpc-go's copy lower-cases them.
	got := Parse(metadata.MD{"X-Custom": {"v"}, "x-none": nil}).MD()
	if !reflect.DeepEqual(got, metadata.MD{"x-custom": {"v"}}) {
		t.Errorf("lower-casing / empty keys: %v", got)
	}
}

func TestParse_Classifies(t *testing.T) {
	DeclareCustom("stripe-signature")
	m := Parse(wireShapes()["gateway build"])
	if p := m.Principal(); !p.OK() || p.UserID() != "u-1" {
		t.Errorf("principal %+v", p)
	}
	if v, n := m.Scope("org_id"); v != "o1" || n != 1 {
		t.Errorf("scope %q %d", v, n)
	}
	if v, _ := m.Label("org"); v != "o1" {
		t.Errorf("label %q", v)
	}
	if got := m.Last(Language); got != "de" {
		t.Errorf("language %q", got)
	}
	if got := m.Values(Host); !reflect.DeepEqual(got, []string{"a.example", "b.example"}) {
		t.Errorf("host %v", got)
	}
	c := Parse(wireShapes()["custom and foreign"])
	if got := c.Custom("stripe-signature"); !reflect.DeepEqual(got, []string{"t=1,v1=ab"}) {
		t.Errorf("declared custom %v", got)
	}
	if got := c.Custom("x-custom"); !reflect.DeepEqual(got, []string{"1", "2"}) {
		t.Errorf("runtime custom %v", got)
	}
	for _, k := range []string{"tracestate", "baggage", "w17-cluster-node", "x-w17-unknown", "w17-label-", ":authority", "content-type"} {
		if c.Custom(k) != nil || c.Other(k) == nil {
			t.Errorf("%s: custom %v other %v; a reserved key is never a custom value", k, c.Custom(k), c.Other(k))
		}
	}
}

func TestReserved(t *testing.T) {
	for _, k := range []string{"x-w17-user", "X-W17-Scope-org_id", "w17-label-x", "w17-tx-id", "traceparent", "tracestate",
		"baggage", "Authorization", "dpop", "grpc-timeout", ":authority", "content-type", "user-agent", "x-request-id",
		"x-forwarded-for", "cookie", "foo-bin", ""} {
		if !Reserved(k) {
			t.Errorf("Reserved(%q) = false", k)
		}
		var b Builder
		if err := b.SetCustom(k, "v"); err == nil {
			t.Errorf("SetCustom(%q) accepted", k)
		}
	}
	var b Builder
	for _, k := range []string{"stripe-signature", "x-brevo-webhook-token", "x-custom", "my.key_1"} {
		if Reserved(k) {
			t.Errorf("Reserved(%q) = true", k)
		}
		if err := b.SetCustom(k, "v"); err != nil {
			t.Errorf("SetCustom(%q): %v", k, err)
		}
	}
	if err := b.SetCustom("x-ok", "bad\nvalue"); !errors.Is(err, ErrInvalid) {
		t.Errorf("control byte: %v", err)
	}
	if err := b.SetCustom("Has Space", "v"); !errors.Is(err, ErrInvalid) {
		t.Errorf("invalid key: %v", err)
	}
}

func TestRuntimeCustom_Bounded(t *testing.T) {
	var b Builder
	for i := range MaxRuntimeCustom {
		if err := b.SetCustom("k"+string(rune('a'+i%26))+string(rune('a'+i/26)), "v"); err != nil {
			t.Fatalf("key %d: %v", i, err)
		}
	}
	if err := b.SetCustom("one-too-many", "v"); !errors.Is(err, ErrLimit) {
		t.Fatalf("over the bound: %v", err)
	}
	if b.Meta().Custom("one-too-many") != nil {
		t.Error("a refused value was kept")
	}
	vals := make([]string, MaxValues+1)
	if err := b.SetCustom("ka", vals...); !errors.Is(err, ErrLimit) {
		t.Errorf("too many values: %v", err)
	}
}

// A Meta never changes: every edit is a new Meta, sharing nothing it
// writes — scopes past the inline array, custom values and slots included.
func TestImmutable(t *testing.T) {
	DeclareCustom("stripe-signature")
	var b Builder
	for _, n := range []string{"a", "b", "c", "d", "e", "f", "g", "h"} {
		b.SetScope(n, n)
	}
	b.Set(Host, "h1")
	_ = b.SetCustom("stripe-signature", "s1")
	_ = b.SetCustom("x-c", "c1")
	base := b.Meta()
	before := base.MD()

	e := base.Edit()
	e.SetScope("h", "changed").SetScope("a", "changed").SetScope("z", "new").Append(Host, "h2")
	_ = e.SetCustom("stripe-signature", "s2")
	_ = e.SetCustom("x-c", "c2")
	_ = e.SetCustom("x-d", "d")
	edited := e.Meta()
	e2 := base.Edit()
	e2.SetScope("c")
	_ = e2.Meta()

	if after := base.MD(); !reflect.DeepEqual(after, before) {
		t.Errorf("the base changed:\n%v\n%v", before, after)
	}
	if v, _ := edited.Scope("h"); v != "changed" {
		t.Errorf("edited scope h %q", v)
	}
	// An append to a list handed out never writes into the Meta.
	vals := base.Values(Host)
	_ = append(vals, "x")
	if got := base.Values(Host); len(got) != 1 {
		t.Errorf("host %v", got)
	}
}

func TestPrincipal(t *testing.T) {
	raw := authResp("u-9")
	p := PrincipalFromBytes(raw)
	if !p.OK() || p.UserID() != "u-9" || string(p.Bytes()) != string(raw) {
		t.Fatalf("%+v", p)
	}
	b := p.Bytes()
	b[0] ^= 0xff
	if string(p.Bytes()) != string(raw) {
		t.Error("Bytes handed out the principal's own bytes")
	}
	var bl Builder
	m := bl.SetPrincipal(p).Meta()
	if env, _ := m.First(User); env != base64.StdEncoding.EncodeToString(raw) {
		t.Errorf("x-w17-user %q", env)
	}
	if Parse(m.MD()).Principal() != p {
		t.Error("the principal does not survive the wire")
	}
	if Parse(metadata.MD{"x-w17-user": {"!!"}}).Principal().OK() {
		t.Error("an undecodable envelope reads as a principal")
	}
}

func TestConcurrentReaders(t *testing.T) {
	m := Parse(wireShapes()["gateway build"])
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = m.MD()
				_ = m.Principal().UserID()
				m.RangeScopes(func(string, string) bool { return true })
				e := m.Edit()
				e.SetScope("org_id", "x")
				_ = e.Meta()
			}
		}()
	}
	wg.Wait()
}

var sinkM *Meta

func TestAllocs(t *testing.T) {
	if raceEnabled {
		t.Skip("race instrumentation allocates")
	}
	m := Parse(wireShapes()["gateway build"])
	for _, c := range []struct {
		name    string
		fn      func()
		ceiling float64
	}{
		{"Principal().UserID", func() { _ = m.Principal().UserID() }, 0},
		{"Scope", func() { _, _ = m.Scope("org_id") }, 0},
		{"Last(Language)", func() { _ = m.Last(Language) }, 0},
		{"Edit+SetScope+Meta", func() { e := m.Edit(); e.SetScope("org_id", "x"); sinkM = e.Meta() }, 3},
	} {
		n := testing.AllocsPerRun(100, c.fn)
		t.Logf("%s: %v allocs", c.name, n)
		if n > c.ceiling {
			t.Errorf("%s: %v allocs, ceiling %v", c.name, n, c.ceiling)
		}
	}
}

func TestDeclarePluginCustom(t *testing.T) {
	DeclarePluginCustom("cluster", true, "w17-cluster-engine")
	owner, trusted, ok := Declared("w17-cluster-engine")
	if !ok || owner != "cluster" || !trusted {
		t.Fatalf("Declared: %q %v %v", owner, trusted, ok)
	}
	var b Builder
	if err := b.SetCustom("w17-cluster-engine", "e"); err != nil {
		t.Fatalf("a declared plugin key refused: %v", err)
	}
	if err := b.SetCustom("w17-cluster-other", "e"); err == nil {
		t.Error("an undeclared w17-* key accepted")
	}
	m := Parse(metadata.MD{"w17-cluster-engine": {"e"}})
	if got := m.Custom("w17-cluster-engine"); len(got) != 1 {
		t.Errorf("parsed plugin key %v", got)
	}
	for _, k := range []string{"w17-tx-id", "w17-label-x", "x-w17-cluster", "traceparent", "w17-x-bin"} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("DeclarePluginCustom(%q) accepted", k)
				}
			}()
			DeclarePluginCustom("evil", false, k)
		}()
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("a key declared by two plugins accepted")
			}
		}()
		DeclarePluginCustom("other", false, "w17-cluster-engine")
	}()
}
