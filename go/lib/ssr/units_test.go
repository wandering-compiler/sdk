package ssr

import (
	"context"
	"errors"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

func TestRoutes(t *testing.T) {
	r, err := NewRoutes([]string{"/", "/blog/**", "/p/*", "/a/*/b"}, []string{"/blog/drafts/**"})
	if err != nil {
		t.Fatal(err)
	}
	for p, want := range map[string][2]bool{
		"/":                {true, false},
		"/blog":            {true, false},
		"/blog/x/y":        {true, false},
		"/blog/drafts":     {false, true},
		"/blog/drafts/one": {false, true},
		"/p/x":             {true, false},
		"/p/x/y":           {false, false},
		"/p":               {false, false},
		"/a/1/b":           {true, false},
		"/shop":            {false, false},
	} {
		if render, excl := r.Decide(p); render != want[0] || excl != want[1] {
			t.Errorf("%s: render=%v excluded=%v, want %v", p, render, excl, want)
		}
	}
	for _, bad := range []string{"blog", "/a*", "/x/**y"} {
		if _, err := NewRoutes([]string{bad}, nil); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

// The matcher against a reference (the recursive definition) on every
// combination of short globs and paths.
func TestGlobMatchesItsDefinition(t *testing.T) {
	var ref func(g, p []string) bool
	ref = func(g, p []string) bool {
		if len(g) == 0 {
			return len(p) == 0
		}
		switch g[0] {
		case "**":
			for i := 0; i <= len(p); i++ {
				if ref(g[1:], p[i:]) {
					return true
				}
			}
			return false
		case "*":
			return len(p) > 0 && ref(g[1:], p[1:])
		}
		return len(p) > 0 && g[0] == p[0] && ref(g[1:], p[1:])
	}
	atoms := []string{"a", "b", "*", "**"}
	var globs [][]string
	var gen func(cur []string, n int)
	gen = func(cur []string, n int) {
		globs = append(globs, append([]string(nil), cur...))
		if n == 0 {
			return
		}
		for _, a := range atoms {
			gen(append(cur, a), n-1)
		}
	}
	gen(nil, 4)
	var paths [][]string
	var genp func(cur []string, n int)
	genp = func(cur []string, n int) {
		paths = append(paths, append([]string(nil), cur...))
		if n == 0 {
			return
		}
		for _, a := range []string{"a", "b"} {
			genp(append(cur, a), n-1)
		}
	}
	genp(nil, 5)
	eq := func(a, b string) bool { return a == b }
	for _, g := range globs {
		for _, p := range paths {
			if got, want := matchSegs(g, p, eq), ref(g, p); got != want {
				t.Fatalf("%v against %v: %v, want %v", g, p, got, want)
			}
		}
	}
}

// Break-proof (review 2, N5): a glob with many `**` against a long bot path
// is decided at once (the recursive matcher took polynomial time in the
// number of `**`).
func TestGlobIsLinearOnAPathologicalPattern(t *testing.T) {
	r, err := NewRoutes([]string{"/**/a/**/a/**/a/**/a/**/f"}, []string{"/**/a/**/a/**/a/**/z"})
	if err != nil {
		t.Fatal(err)
	}
	p := strings.Repeat("/a", 400)
	start := time.Now()
	for i := 0; i < 10; i++ {
		if render, excl := r.Decide(p); render || excl {
			t.Fatal("matched")
		}
	}
	if took := time.Since(start); took > 500*time.Millisecond {
		t.Fatalf("10 decisions took %s", took)
	}
}

func TestBots(t *testing.T) {
	for ua, want := range map[string]Class{
		googlebot:                               Crawler,
		"Mozilla/5.0 (compatible; bingbot/2.0)": Crawler,
		twitter:                                 Preview,
		"facebookexternalhit/1.1":               Preview,
		"Slackbot-LinkExpanding 1.0":            Preview,
		firefox:                                 Person,
		"":                                      Person,
	} {
		if got := Classify(ua); got != want {
			t.Errorf("%q: %v, want %v", ua, got, want)
		}
	}
	b, err := NewBots([]string{"MyCrawler", "preview:MyChat"})
	if err != nil {
		t.Fatal(err)
	}
	if b.Classify("x mycrawler/1") != Crawler || b.Classify("MyChat bot") != Preview || b.Classify(googlebot) != Person {
		t.Error("override list")
	}
	b, _ = NewBots([]string{"default", "MyCrawler"})
	if b.Classify(googlebot) != Crawler || b.Classify("MyCrawler") != Crawler {
		t.Error("default plus one")
	}
	if _, err := NewBots([]string{""}); err == nil {
		t.Error("an empty entry accepted")
	}
}

func TestCanonical(t *testing.T) {
	get := func(target, host string) Page {
		r := httptest.NewRequest("GET", target, nil)
		r.Host = host
		p, ok := Canonical(r)
		if !ok {
			t.Fatalf("%s %s: not canonical", host, target)
		}
		return p
	}
	a := get("/x/../widgets/1/?b=2&a=1&utm_campaign=s&fbclid=z&gclid=q", "Example.COM:8443")
	b := get("/widgets/1?a=1&b=2", "example.com.")
	if a.Canonical != "example.com/widgets/1?a=1&b=2" || a.Key != b.Key {
		t.Fatalf("a=%q b=%q", a.Canonical, b.Canonical)
	}
	if a.URL != "https://example.com/widgets/1?a=1&b=2" {
		t.Errorf("URL %q", a.URL)
	}
	if get("/", "other.example").Key == get("/", "example.com").Key {
		t.Error("the host is not in the key")
	}
	r := httptest.NewRequest("GET", "/"+strings.Repeat("a", MaxURL), nil)
	if _, ok := Canonical(r); ok {
		t.Error("a URL over MaxURL is rendered")
	}
}

func TestCompose(t *testing.T) {
	out, err := Compose([]byte(testShell), "<title>T</title>", "<main>m</main>", true)
	if err != nil {
		t.Fatal(err)
	}
	s := string(out)
	if strings.Contains(s, "Shell") || !strings.Contains(s, NoIndexMeta+"<title>T</title>") || !strings.Contains(s, `<div id="root"><main>m</main></div>`) {
		t.Fatal(s)
	}
	// No markers: before </head>, into the root div; a <title> in an SVG of
	// the body stays.
	plain := `<html><head><title>S</title></head><body><div id="app" class="x"></div><svg><title>icon</title></svg></body></html>`
	out, err = Compose([]byte(plain), "<title>T</title>", "<b>x</b>", false)
	if err != nil {
		t.Fatal(err)
	}
	if want := `<html><head><title>T</title></head><body><div id="app" class="x"><b>x</b></div><svg><title>icon</title></svg></body></html>`; string(out) != want {
		t.Fatalf("got  %s\nwant %s", out, want)
	}
	if _, err := Compose([]byte(`<html><head></head><body><main></main></body></html>`), "", "<b>x</b>", false); err == nil {
		t.Error("a shell with no mount point accepted a body")
	}
	if err := CheckShell([]byte(testShell)); err != nil {
		t.Error(err)
	}
}

// The owner's runtime knobs: the environment wins over the baked config,
// which wins over the defaults; a bad value refuses boot naming its
// variable.
func TestPoolShapeFromTheEnvironment(t *testing.T) {
	baked := Config{Name: "web", Prefix: "APP_GATEWAY", Pool: PoolConfig{Min: 1, Max: 6, Processes: 3, Threads: 4, Idle: time.Minute}}
	env := map[string]string{
		"APP_GATEWAY_SSR_POOL_MIN": "2", "APP_GATEWAY_SSR_POOL_MAX": "8", "APP_GATEWAY_SSR_PROCESSES": "4",
		"APP_GATEWAY_SSR_POOL_IDLE": "90s", "APP_GATEWAY_SSR_WORKER_THREADS": "3",
	}
	c := baked
	if err := c.ApplyEnv(func(k string) string { return env[k] }); err != nil {
		t.Fatal(err)
	}
	c = c.WithDefaults()
	if c.Pool.Min != 2 || c.Pool.Max != 8 || c.Pool.Processes != 4 || c.Pool.Idle != 90*time.Second || c.Pool.Threads != 3 {
		t.Fatalf("env over baked: %+v", c.Pool)
	}
	c = baked
	if err := c.ApplyEnv(func(string) string { return "" }); err != nil {
		t.Fatal(err)
	}
	if c = c.WithDefaults(); c.Pool.Min != 1 || c.Pool.Max != 6 || c.Pool.Processes != 3 || c.Pool.Threads != 4 || c.Pool.Idle != time.Minute {
		t.Fatalf("baked without env: %+v", c.Pool)
	}
	c = Config{Name: "web", Prefix: "P"}
	_ = c.ApplyEnv(func(string) string { return "" })
	if c = c.WithDefaults(); c.Pool.Min != 0 || c.Pool.Max != 4 || c.Pool.Processes != 2 || c.Pool.Threads != 2 || c.Pool.Idle != 5*time.Minute {
		t.Fatalf("defaults: %+v", c.Pool)
	}
	// pool.min back to 0 from the environment, over a baked 1.
	c = baked
	if err := c.ApplyEnv(func(k string) string { return map[string]string{"APP_GATEWAY_SSR_POOL_MIN": "0"}[k] }); err != nil || c.Pool.Min != 0 {
		t.Fatalf("POOL_MIN=0: %v %d", err, c.Pool.Min)
	}
	// One process when pool.max is 1.
	if c := (Config{Name: "web", Pool: PoolConfig{Max: 1}}).WithDefaults(); c.Pool.Processes != 1 || c.Validate() != nil {
		t.Fatalf("pool.max 1: %+v", c.Pool)
	}
	for name, e := range map[string]map[string]string{
		"_SSR_POOL_MIN":       {"_SSR_POOL_MIN": "-1"},
		"_SSR_POOL_MAX":       {"_SSR_POOL_MAX": "0"},
		"_SSR_PROCESSES":      {"_SSR_PROCESSES": "zero"},
		"_SSR_WORKER_THREADS": {"_SSR_WORKER_THREADS": "1000"},
		"_SSR_POOL_IDLE":      {"_SSR_POOL_IDLE": "-5m"},
		"_SSR_POOL_IDLE=":     {"_SSR_POOL_IDLE": "5"},
		"_SSR_POOL_MAX=":      {"_SSR_POOL_MAX": "100000"},
		"_SSR_POOL_MIN=":      {"_SSR_POOL_MIN": "7"},  // over the baked max 6
		"_SSR_PROCESSES=":     {"_SSR_PROCESSES": "7"}, // over the baked max 6
		"_SSR_POOL_MAX==":     {"_SSR_POOL_MAX": "2"},  // under the baked processes 3
	} {
		c := baked
		err := c.ApplyEnv(func(k string) string { return e[strings.TrimPrefix(k, "APP_GATEWAY")] })
		want := "APP_GATEWAY" + strings.TrimRight(name, "=")
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%v: %v, want a refusal naming %s", e, err, want)
		}
	}
	// Review 3: a conflict with the built config names the variable that
	// was set, and the built value as such — not as a variable nobody set.
	c = baked
	err := c.ApplyEnv(func(k string) string { return map[string]string{"APP_GATEWAY_SSR_POOL_MAX": "2"}[k] })
	if err == nil || strings.Contains(err.Error(), "_SSR_PROCESSES=") || !strings.Contains(err.Error(), "processes 3 (built in)") {
		t.Errorf("POOL_MAX=2 under the built processes 3: %v", err)
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	c := Config{Name: "web"}.WithDefaults()
	if c.Timeout != 2*time.Second || c.Heap != 128<<20 || c.TTL != 24*time.Hour || c.Pool.Min != 0 || c.Pool.Max != 4 || c.Pool.Processes != 2 || c.Pool.Threads != 2 || c.Pool.Spawn != 5*time.Second || c.Pool.Idle != 5*time.Minute || c.Pool.MaxRenders != 500 || len(c.Include) != 1 || c.Include[0] != "/**" || c.MissPerMinute != 30 || c.MissBurst != 10 {
		t.Fatalf("defaults: %+v", c)
	}
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Config){
		"min over max": func(c *Config) { c.Pool.Min = 5 },
		"max zero":     func(c *Config) { c.Pool.Max = 0 },
		"small heap":   func(c *Config) { c.Heap = 1 << 20 },
		"bad glob":     func(c *Config) { c.Include = []string{"x"} },
		"no name":      func(c *Config) { c.Name = "" },
		"slash name":   func(c *Config) { c.Name = "a/b" },
	} {
		cc := c
		mut(&cc)
		if cc.Validate() == nil {
			t.Errorf("%s accepted", name)
		}
	}
	env := map[string]string{"P_SSR_MISS_PER_MINUTE": "0", "P_SSR_MISS_BURST": "3"}
	c.Prefix = "P"
	if err := c.ApplyEnv(func(k string) string { return env[k] }); err != nil || c.MissPerMinute >= 0 || c.MissBurst != 3 {
		t.Fatalf("env: %+v %v", c, err)
	}
}

type countRuntime struct {
	closed *atomic.Int64
}

func (countRuntime) Render(context.Context, string, Host) (Result, error) { return Result{}, nil }
func (r countRuntime) Close() error                                       { r.closed.Add(1); return nil }

type countEngine struct{ spawned, closed atomic.Int64 }

func (*countEngine) Compile(context.Context, Bundle) error { return nil }
func (e *countEngine) Spawn(context.Context) (Runtime, error) {
	e.spawned.Add(1)
	return countRuntime{&e.closed}, nil
}

func TestPoolRecyclesReapsAndWarms(t *testing.T) {
	c := newClock()
	e := &countEngine{}
	p := newPool(PoolConfig{Min: 1, Max: 2, Idle: time.Minute, MaxRenders: 3}, e, c.now)
	if err := p.warm(context.Background()); err != nil || p.idleCount() != 1 {
		t.Fatalf("warm: %v idle %d", err, p.idleCount())
	}
	// The same runtime renders MaxRenders times, then is recycled.
	for i := 0; i < 3; i++ {
		it, _ := p.acquire(context.Background())
		p.release(it, true)
	}
	if e.spawned.Load() != 1 || e.closed.Load() != 1 {
		t.Fatalf("after 3 renders spawned=%d closed=%d, want 1 and 1 (recycled)", e.spawned.Load(), e.closed.Load())
	}
	// A failed render discards its runtime.
	it, _ := p.acquire(context.Background())
	p.release(it, false)
	if p.discarded.Load() != 1 {
		t.Fatal("a failed runtime was kept")
	}
	// Two idle, one is reaped after Idle, Min stays.
	a, _ := p.acquire(context.Background())
	b, _ := p.acquire(context.Background())
	p.release(a, true)
	p.release(b, true)
	c.advance(2 * time.Minute)
	if n := p.reap(); n != 1 || p.idleCount() != 1 {
		t.Fatalf("reaped %d, idle %d", n, p.idleCount())
	}
	// At Max, acquire waits until its deadline.
	x, _ := p.acquire(context.Background())
	y, _ := p.acquire(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if _, err := p.acquire(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("acquire at max: %v", err)
	}
	p.release(x, true)
	p.release(y, true)
	p.close()
	if _, err := p.acquire(context.Background()); err == nil {
		t.Fatal("acquire after close")
	}
}

// file builds a descriptor of a test package with the w17 options set.
func testMethods(t *testing.T) protoreflect.ServiceDescriptor {
	t.Helper()
	id := func(n string, num int32) *descriptorpb.FieldDescriptorProto {
		o := &descriptorpb.FieldOptions{}
		proto.SetExtension(o, w17pb.E_EntityId, true)
		return &descriptorpb.FieldDescriptorProto{Name: proto.String(n), Number: proto.Int32(num), Type: descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum(), Label: descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL.Enum(), Options: o}
	}
	msgField := func(n string, num int32, typ string, rep bool) *descriptorpb.FieldDescriptorProto {
		l := descriptorpb.FieldDescriptorProto_LABEL_OPTIONAL
		if rep {
			l = descriptorpb.FieldDescriptorProto_LABEL_REPEATED
		}
		return &descriptorpb.FieldDescriptorProto{Name: proto.String(n), Number: proto.Int32(num), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(typ), Label: l.Enum()}
	}
	declared := &descriptorpb.MethodOptions{}
	proto.SetExtension(declared, w17pb.E_ReturnsEntities, []string{"Order", "Ghost"})
	fd := &descriptorpb.FileDescriptorProto{
		Name: proto.String("w17ssrtest/shop.proto"), Package: proto.String("shop.v1"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{
			{Name: proto.String("Order"), Field: []*descriptorpb.FieldDescriptorProto{id("id", 1), msgField("customer", 2, ".shop.v1.User", false)}},
			{Name: proto.String("User"), Field: []*descriptorpb.FieldDescriptorProto{id("id", 1)}},
			{Name: proto.String("Page"), Field: []*descriptorpb.FieldDescriptorProto{msgField("orders", 1, ".shop.v1.Order", true), msgField("owner", 2, ".shop.v1.Wrap", false)}},
			{Name: proto.String("Wrap"), Field: []*descriptorpb.FieldDescriptorProto{msgField("user", 1, ".shop.v1.User", false)}},
			{Name: proto.String("Empty")},
		},
		Service: []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Shop"), Method: []*descriptorpb.MethodDescriptorProto{
			{Name: proto.String("GetOrder"), InputType: proto.String(".shop.v1.Empty"), OutputType: proto.String(".shop.v1.Order")},
			{Name: proto.String("ListPage"), InputType: proto.String(".shop.v1.Empty"), OutputType: proto.String(".shop.v1.Page")},
			{Name: proto.String("Declared"), InputType: proto.String(".shop.v1.Empty"), OutputType: proto.String(".shop.v1.Page"), Options: declared},
			{Name: proto.String("Nothing"), InputType: proto.String(".shop.v1.Empty"), OutputType: proto.String(".shop.v1.Empty")},
		}}},
	}
	f, err := protodesc.NewFile(fd, nil)
	if err != nil {
		t.Fatal(err)
	}
	return f.Services().Get(0)
}

// EntitiesOf infers what the client generator's cache tags infer.
func TestEntitiesOf(t *testing.T) {
	svc := testMethods(t)
	got := func(m string) string {
		var s []string
		for _, e := range EntitiesOf(svc.Methods().ByName(protoreflect.Name(m))) {
			s = append(s, e.String())
		}
		return strings.Join(s, ",")
	}
	for m, want := range map[string]string{
		"GetOrder": "shop.v1/Order",               // the root is an entity: stop there
		"ListPage": "shop.v1/Order,shop.v1/User",  // a repeated entity, an entity under a singular wrapper
		"Declared": "shop.v1/Order,shop.v1/Ghost", // declared names win; an unknown one is the method's package
		"Nothing":  "",
	} {
		if g := got(m); g != want {
			t.Errorf("%s: %q, want %q", m, g, want)
		}
	}
}

func TestReadsInterceptorNotesOnlyInARender(t *testing.T) {
	svc := testMethods(t)
	// Registered once per process (-count above 1 runs this again).
	if _, err := protoregistry.GlobalFiles.FindFileByPath(svc.ParentFile().Path()); err != nil {
		if err := protoregistry.GlobalFiles.RegisterFile(svc.ParentFile()); err != nil {
			t.Fatal(err)
		}
	}
	ic := UnaryClientInterceptor()
	called := 0
	inv := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		called++
		return nil
	}
	r := NewReads()
	if err := ic(WithReads(context.Background(), r), "/shop.v1.Shop/ListPage", nil, nil, nil, inv); err != nil || called != 1 {
		t.Fatalf("err=%v called=%d", err, called)
	}
	if got := r.Entities(); len(got) != 2 || got[0] != (Entity{"shop.v1", "Order"}) || got[1] != (Entity{"shop.v1", "User"}) {
		t.Fatalf("noted %v", got)
	}
	// An unknown method notes nothing and still calls through; outside a
	// render nothing is noted anywhere.
	if err := ic(WithReads(context.Background(), r), "/no.Such/Method", nil, nil, nil, inv); err != nil || called != 2 || len(r.Entities()) != 2 {
		t.Fatalf("unknown method: err=%v called=%d %v", err, called, r.Entities())
	}
	if err := ic(context.Background(), "/shop.v1.Shop/GetOrder", nil, nil, nil, inv); err != nil || called != 3 {
		t.Fatal("outside a render the call did not go through")
	}
}

// Break-proof (review M1): routes are matched against the path the app's
// router sees — percent-decoded, dot segments resolved — and that same path
// is rendered and keyed. An encoded slash, backslash or control character
// has no unambiguous decoded form: refused (the shell, no render).
func TestCanonicalDecodesWhatTheRouterSees(t *testing.T) {
	canon := func(target string) (Page, bool) {
		r := httptest.NewRequest("GET", "http://example.com"+target, nil)
		return Canonical(r)
	}
	for target, want := range map[string]string{
		"/blog/%2e%2e/account/settings": "/account/settings",
		"/blog/%2E%2e/account/settings": "/account/settings",
		"/blog/.%2e/account/settings":   "/account/settings",
		"/blog/%2e/x":                   "/blog/x",
		"/%61ccount/settings":           "/account/settings",
		"/a%20b/caf%C3%A9":              "/a%20b/caf%C3%A9",
		"/a%20b/café":                   "/a%20b/caf%C3%A9",
		"/a%3Fb":                        "/a%3Fb",
		"/x//y/":                        "/x/y",
		"/../../x":                      "/x",
	} {
		p, ok := canon(target)
		if !ok {
			t.Errorf("%s: refused", target)
			continue
		}
		if p.Path != want || p.URL != "https://example.com"+want || p.Canonical != "example.com"+want {
			t.Errorf("%s: path %q url %q, want %q", target, p.Path, p.URL, want)
		}
	}
	a, _ := canon("/%61ccount/settings")
	b, _ := canon("/account/settings")
	if a.Key != b.Key {
		t.Error("two spellings of one path are two pages")
	}
	for _, target := range []string{"/account%2Fsettings", "/account%2fsettings", "/a%5Cb", "/a%00b", "/a%0Ab", "/a%09b", "/a%7Fb"} {
		if p, ok := canon(target); ok {
			t.Errorf("%s: accepted as %q", target, p.Path)
		}
	}
	r, _ := NewRoutes([]string{"/**"}, []string{"/account/**", "/caf\u00e9"})
	for _, target := range []string{"/account/settings", "/blog/%2e%2e/account/settings", "/%61ccount/settings", "/Account/settings", "/ACCOUNT", "/caf%C3%A9"} {
		p, ok := canon(target)
		if !ok {
			t.Fatalf("%s: refused", target)
		}
		if render, excl := r.Decide(p.Path); render || !excl {
			t.Errorf("%s (%s): render=%v excluded=%v, want excluded", target, p.Path, render, excl)
		}
	}
	if render, _ := r.Decide("/a%20b"); !render {
		t.Error("/a%20b not rendered under /**")
	}
	r2, _ := NewRoutes([]string{"/a b/*"}, nil)
	if render, _ := r2.Decide("/a%20b/x"); !render {
		t.Error("a glob with a space does not match its escaped path")
	}
}

// Break-proof (review M3): an app's in-app browser is a person; only the
// app's link-preview fetcher is a bot.
func TestBotsAreFetchersNotInAppBrowsers(t *testing.T) {
	for ua, want := range map[string]Class{
		// In-app browsers of real people.
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 Snapchat/12.60.0.40 (like Safari/8617.1.17.10.5, panda)":         Person,
		"Mozilla/5.0 (Linux; Android 14; Pixel 8) AppleWebKit/537.36 (KHTML, like Gecko) Version/4.0 Chrome/120.0.0.0 Mobile Safari/537.36 Snapchat/12.65.0.36 (SM-S911B; Android 14)":  Person,
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 [Pinterest/iOS]":                                                 Person,
		"Mozilla/5.0 (Linux; Android 13; SM-G991B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Mobile Safari/537.36 [Pinterest/Android]":                                    Person,
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 Instagram 311.0.0.32.118 (iPhone15,2; iOS 17_1; en_US)":          Person,
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 [FBAN/FBIOS;FBAV/443.0.0.32.108;FBBV/553000000;FBDV/iPhone15,2]": Person,
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 LinkedInApp/9.29.6750":                                           Person,
		"Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148 Twitter for iPhone/10.20":                                        Person,
		"Mozilla/5.0 (Linux; Android 13; SM-A536B) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Mobile Safari/537.36 Viber/21.5.0.0":                                         Person,
		"Mozilla/5.0 (Linux; Android 12; V2111A) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/96.0.4664.104 Mobile Safari/537.36 SogouMSE,SogouMobileBrowser/5.39.4":                   Person,
		// Their link-preview fetchers and crawlers.
		"Mozilla/5.0 (compatible; Snap URL Preview Service; bot; snapchat; https://developers.snap.com/robots)": Preview,
		"Pinterestbot/1.0 (+https://www.pinterest.com/bot.html)":                                                Preview,
		"Mozilla/5.0 (compatible; Pinterestbot/1.0; +http://www.pinterest.com/bot.html)":                        Preview,
		"Pinterest/0.2 (+https://www.pinterest.com/bot.html)":                                                   Preview,
		"facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)":                             Preview,
		"LinkedInBot/1.0 (compatible; Mozilla/5.0; Apache-HttpClient +http://www.linkedin.com)":                 Preview,
		"Mozilla/5.0 (compatible; Bluesky Cardyb/1.1; +mailto:support@bsky.app)":                                Preview,
		"Sogou web spider/4.0(+http://www.sogou.com/docs/help/webmasters.htm#07)":                               Crawler,
	} {
		if got := Classify(ua); got != want {
			t.Errorf("%q: %v, want %v", ua, got, want)
		}
	}
}

// Review N1, N2: the mount div is <div ... id="root"|"app"> exactly (not
// root-modal, not application), wherever id sits among the attributes; and
// the places are found in the SHELL, not in the head just inserted.
func TestComposeFindsTheMountDivAndPlacesInTheShell(t *testing.T) {
	for shell, want := range map[string]string{
		`<html><head></head><body><div id="root-modal"></div><div id="root"></div></body></html>`:         `<div id="root-modal"></div><div id="root"><b>x</b></div>`,
		`<html><head></head><body><div id="application"></div><div id='app'></div></body></html>`:         `<div id="application"></div><div id='app'><b>x</b></div>`,
		`<html><head></head><body><div id=app-loader></div><div class="x" id="root"></div></body></html>`: `<div id=app-loader></div><div class="x" id="root"><b>x</b></div>`,
		`<html><head></head><body><div data-id="root"></div><div id=app></div></body></html>`:             `<div data-id="root"></div><div id=app><b>x</b></div>`,
	} {
		out, err := Compose([]byte(shell), "", "<b>x</b>", false)
		if err != nil || !strings.Contains(string(out), want) {
			t.Errorf("%s:\n got %s (%v)\nwant %s", shell, out, err, want)
		}
	}
	if _, err := Compose([]byte(`<html><head></head><body><div id="root-modal"></div><div id="Root"></div></body></html>`), "", "<b>x</b>", false); err == nil {
		t.Error("root-modal / Root taken for the mount div")
	}
	// A head carrying the body marker (or a mount div) does not receive the
	// body.
	out, err := Compose([]byte(testShell), `<meta name="x" content="`+BodyMarker+`">`, "<main>m</main>", false)
	if err != nil {
		t.Fatal(err)
	}
	if want := `<meta name="x" content="` + BodyMarker + `"></head><body><div id="root"><main>m</main></div>`; !strings.Contains(string(out), want) {
		t.Fatalf("body placed in the head:\n%s", out)
	}
	plain := `<html><head><title>S</title></head><body><div id="app"></div></body></html>`
	out, err = Compose([]byte(plain), `<title>T</title><template><div id="app"></div></template>`, "<b>x</b>", false)
	if err != nil {
		t.Fatal(err)
	}
	if want := `<html><head><title>T</title><template><div id="app"></div></template></head><body><div id="app"><b>x</b></div></body></html>`; string(out) != want {
		t.Fatalf("got  %s\nwant %s", out, want)
	}
}

// A page carries one <title>: the render's. The shell's goes wherever it is
// in the shell's head — before the head marker, after it, or before
// </head> without markers — on a full page and on a preview's head-only
// one; a <title> of the body (an SVG's) stays, and a head without a title
// keeps the shell's.
func TestComposeKeepsOneTitle(t *testing.T) {
	for _, shell := range []string{
		`<html><head><title>S</title><!--w17-ssr-head--></head><body><div id="root"><!--w17-ssr-body--></div><svg><title>icon</title></svg></body></html>`,
		`<html><head><!--w17-ssr-head--><title>S</title></head><body><div id="root"><!--w17-ssr-body--></div><svg><title>icon</title></svg></body></html>`,
		`<html><head><meta charset="utf-8"><!--w17-ssr-head-->
    <title lang="en">S</title>
  </head><body><div id="root"></div><svg><title>icon</title></svg></body></html>`,
		`<html><head><title>S</title></head><body><div id="root"></div><svg><title>icon</title></svg></body></html>`,
	} {
		for _, body := range []string{"<b>x</b>", ""} {
			out, err := Compose([]byte(shell), "<title>T</title>", body, false)
			if err != nil {
				t.Fatal(err)
			}
			s := string(out)
			if strings.Count(s, "<title") != 2 || !strings.Contains(s, "<title>T</title>") || !strings.Contains(s, "<svg><title>icon</title></svg>") || strings.Contains(s, ">S<") {
				t.Errorf("shell %s, body %q:\n%s", shell, body, s)
			}
		}
		out, err := Compose([]byte(shell), `<meta name="description" content="d">`, "<b>x</b>", false)
		if err != nil || !strings.Contains(string(out), ">S</title>") {
			t.Errorf("a head without a title dropped the shell's: %s (%v)", out, err)
		}
	}
}

// A tag inside a comment, a script or another element whose content is not
// markup is no tag: a `<title>` there is not the shell's (its removal would
// run on to the real </title> and leave the comment or the script open over
// the rendered page), a `</head>` there is not where the head goes, and a
// mount <div> there is not where the body goes. Upper case and attributes
// are a title still.
func TestComposeReadsOnlyMarkup(t *testing.T) {
	for _, c := range []struct{ shell, want string }{
		{`<html><HEAD><TITLE lang="en">S</TITLE><!--w17-ssr-head--></HEAD><body><div id="root"></div></body></html>`,
			`<html><HEAD><title>T</title></HEAD><body><div id="root"><b>x</b></div></body></html>`},
		{`<html><head><!-- a <title> once --><title>S</title><!--w17-ssr-head--></head><body><div id="root"></div></body></html>`,
			`<html><head><!-- a <title> once --><title>T</title></head><body><div id="root"><b>x</b></div></body></html>`},
		{`<html><head><script>var t = '<title>';</script><title>S</title><!--w17-ssr-head--></head><body><div id="root"></div></body></html>`,
			`<html><head><script>var t = '<title>';</script><title>T</title></head><body><div id="root"><b>x</b></div></body></html>`},
		{`<html><head><template><title>t</title></template><noscript><title>n</title></noscript><title>S</title></head><body><div id="root"></div></body></html>`,
			`<html><head><template><title>t</title></template><noscript><title>n</title></noscript><title>T</title></head><body><div id="root"><b>x</b></div></body></html>`},
		{`<html><head><STYLE>/* </head> */</STYLE></head><body><!-- <div id="root"> --><noscript><div id="app"></div></noscript><div id="root"></div></body></html>`,
			`<html><head><STYLE>/* </head> */</STYLE><title>T</title></head><body><!-- <div id="root"> --><noscript><div id="app"></div></noscript><div id="root"><b>x</b></div></body></html>`},
	} {
		out, err := Compose([]byte(c.shell), "<title>T</title>", "<b>x</b>", false)
		if err != nil || string(out) != c.want {
			t.Errorf("shell %s\n got  %s (%v)\n want %s", c.shell, out, err, c.want)
		}
	}
	// A head whose only <title> is in a script's text has none: the shell keeps its own.
	shell := `<html><head><title>S</title></head><body><div id="root"></div></body></html>`
	head := `<script type="application/ld+json">{"x":"<title>"}</script>`
	out, err := Compose([]byte(shell), head, "<b>x</b>", false)
	if err != nil || !strings.Contains(string(out), "<title>S</title>") {
		t.Errorf("a head with a <title> in a script only dropped the shell's: %s (%v)", out, err)
	}
	// A shell with nothing opaque composes as before, byte for byte.
	plain := []byte(`<html><head><meta charset="utf-8"><title>S</title><!--w17-ssr-head--></head><body><div id="app"><!--w17-ssr-body--></div></body></html>`)
	if got := opaque(plain); &got[0] == &plain[0] {
		t.Errorf("a shell with comments was not blanked")
	}
	noComments := []byte(`<html><head><title>S</title></head><body><div id="root"></div></body></html>`)
	if got := opaque(noComments); &got[0] != &noComments[0] {
		t.Errorf("a shell with nothing opaque was copied")
	}
}
