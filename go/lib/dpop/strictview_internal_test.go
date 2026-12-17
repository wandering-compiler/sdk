package dpop

import (
	"container/heap"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// prevStrictObject is strictObject as it was before it scanned a read-only
// view of its input into a caller's backing array (sdk ab8fed2c): it copied
// the input into a string and grew the members slice from nil. The view
// decoder must answer exactly what it answered — the same members, values
// and order, and the same refusals with the same messages.
func prevStrictObject(raw []byte) (jsonObject, error) {
	if !json.Valid(raw) {
		return strictObjectTokens(raw)
	}
	s := string(raw)
	i := skipSpace(s, 0)
	if s[i] != '{' {
		return strictObjectTokens(raw)
	}
	i = skipSpace(s, i+1)
	var out jsonObject
	if s[i] == '}' {
		return out, nil
	}
	var seen map[string]struct{}
	for {
		end := stringEnd(s, i)
		name, err := decodeName(s[i:end])
		if err != nil {
			return nil, err
		}
		if seen == nil && len(out) == 16 {
			seen = make(map[string]struct{}, 64)
			for _, m := range out {
				seen[m.name] = struct{}{}
			}
		}
		if seen != nil {
			if _, dup := seen[name]; dup {
				return nil, fmt.Errorf("duplicate key %q", name)
			}
			seen[name] = struct{}{}
		} else {
			for _, m := range out {
				if m.name == name {
					return nil, fmt.Errorf("duplicate key %q", name)
				}
			}
		}
		i = skipSpace(s, end)
		i = skipSpace(s, i+1)
		vend := valueEnd(s, i)
		out = append(out, jsonMember{name: name, raw: s[i:vend]})
		i = skipSpace(s, vend)
		if s[i] == '}' {
			return out, nil
		}
		i = skipSpace(s, i+1)
	}
}

// membersObject is an object of n members m0..n-1, each value written by val.
func membersObject(n int, val func(i int) string) string {
	var b strings.Builder
	b.WriteByte('{')
	for i := range n {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `"m%d":%s`, i, val(i))
	}
	b.WriteByte('}')
	return b.String()
}

func viewCorpus() []string {
	num := func(i int) string { return fmt.Sprint(i) }
	c := append([]string(nil), strictCorpus...)
	c = append(c,
		// malformed
		`{`, `}`, `{"a":}`, `{"a" 1}`, `{"a":1 "b":2}`, `{"a":[1,2}`, `{"a":"x}`, `{"a":1}}`, `{{}}`,
		`{"a":01}`, `{"a":1.}`, `{"a":-}`, `{"a":"\u12"}`, `{"a":"\q"}`, "{\"a\":1}\x00", `{"a":1}]`,
		`  `, "\t{\"a\":1}\n", `[{"a":1}]`, `123`, `true`,
		// duplicates, plain, escaped and non-ASCII, early and late
		`{"a":1,"b":2,"a":3}`, `{"\u0061":1,"a":2}`, `{"a":1,"\u0061":2}`, `{"é":1,"\u00e9":2}`,
		`{"\ud83d\ude00":1,"😀":2}`, `{"a\/b":1,"a/b":2}`, `{"\ud800":1,"\ufffd":2}`,
		// escapes and non-ASCII that are not duplicates
		`{"\n":1,"\t":2,"\"":3,"\\":4,"\/":5,"\b":6,"\f":7,"\r":8,"\u0000":9}`,
		`{"ключ":"значение","鍵":"値","😀":"\ud83d\ude00"}`, "{\"\xc3\x28\":1}", "{\"a\":\"\xed\xa0\x80\"}",
		// values of every shape around the members
		`{"a":{"b":{"c":[1,{"d":"]}"}]}},"e":"}","f":[[],[[]]],"g":"\"}"}`,
		` { "a" : [ 1 , 2 ] , "b" : { } , "c" : "" } `,
	)
	// Around the backing array's eight members, and the scan's sixteen.
	for _, n := range []int{1, 7, 8, 9, 15, 16, 17, 33, 100, 1000} {
		c = append(c, membersObject(n, num))
		// A duplicate of the first member, as the last one.
		o := membersObject(n, num)
		c = append(c, o[:len(o)-1]+`,"m0":1}`)
		// A duplicate of the ninth member, past the backing array.
		if n > 9 {
			c = append(c, o[:len(o)-1]+`,"m8":1}`)
		}
		// Malformed past the backing array: a missing value at the end.
		c = append(c, o[:len(o)-1]+`,"z":}`)
	}
	// Escaped and non-ASCII names past the backing array.
	c = append(c, membersObject(12, num)[:len(membersObject(12, num))-1]+`,"\u006d9":0}`)
	c = append(c, membersObject(12, func(i int) string { return `"\u00e9` + fmt.Sprint(i) + `"` }))
	// Huge: a value as long as a proof may be, and a thousand nested arrays.
	c = append(c, `{"big":"`+strings.Repeat("x", MaxProofBytes)+`","b":1}`)
	c = append(c, `{"deep":`+strings.Repeat("[", 1000)+strings.Repeat("]", 1000)+`}`)
	c = append(c, `{"deep":`+strings.Repeat("[", 1000)+strings.Repeat("]", 999)+`}`)
	return c
}

// checkViewAgrees: strictObject, with a backing array and without, answers
// exactly what prevStrictObject answers for in.
func checkViewAgrees(t *testing.T, in []byte) {
	t.Helper()
	want, werr := prevStrictObject(in)
	var backing [strictObjectMembers]jsonMember
	for _, b := range []*[strictObjectMembers]jsonMember{nil, &backing} {
		got, gerr := strictObject(in, b)
		if (werr == nil) != (gerr == nil) || (werr != nil && werr.Error() != gerr.Error()) {
			t.Fatalf("%.200q (backing %v): error %v, want %v", in, b != nil, gerr, werr)
		}
		if werr != nil {
			if got != nil {
				t.Fatalf("%.200q: members %v beside the error", in, got)
			}
			continue
		}
		if len(got) != len(want) {
			t.Fatalf("%.200q (backing %v): %d members, want %d", in, b != nil, len(got), len(want))
		}
		for i := range want {
			if got[i] != want[i] {
				t.Fatalf("%.200q (backing %v): member %d = %q, want %q", in, b != nil, i, got[i], want[i])
			}
		}
	}
}

// TestStrictObject_ViewAgreesWithTheCopy: the view decoder against the
// copying one it replaced, over malformed JSON, duplicates, escapes,
// non-ASCII names, objects around and well past the backing array's eight
// members, and objects as large as a proof may be.
func TestStrictObject_ViewAgreesWithTheCopy(t *testing.T) {
	for _, in := range viewCorpus() {
		checkViewAgrees(t, []byte(in))
	}
}

func FuzzStrictObjectView(f *testing.F) {
	for _, s := range viewCorpus() {
		if len(s) < 2048 {
			f.Add([]byte(s))
		}
	}
	f.Fuzz(func(t *testing.T, in []byte) { checkViewAgrees(t, in) })
}

// An object larger than the backing array is decoded whole: nothing is
// truncated, and the backing array holds the first members.
func TestStrictObject_GrowsPastTheBacking(t *testing.T) {
	var backing [strictObjectMembers]jsonMember
	o, err := strictObject([]byte(membersObject(20, func(i int) string { return fmt.Sprint(i) })), &backing)
	if err != nil || len(o) != 20 {
		t.Fatalf("%d members, %v; want 20", len(o), err)
	}
	for i, m := range o {
		if m.name != fmt.Sprintf("m%d", i) || m.raw != fmt.Sprint(i) {
			t.Fatalf("member %d = %+v", i, m)
		}
	}
}

// TestStrictObject_AliasesItsInput shows why every call site must own its
// buffer: the members are views of raw, not copies, so a write to raw after
// the call would change them. The verifier's call sites pass only buffers
// they decoded themselves and never write (TestStrictObject_CallSitesOwnTheirBuffers).
func TestStrictObject_AliasesItsInput(t *testing.T) {
	raw := []byte(`{"alg":"ES256"}`)
	o, err := strictObject(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	copy(raw[8:], "XX")
	if v, _ := o.get("alg"); v != `"XX256"` {
		t.Fatalf("alg = %s: the members are no longer views of the input — the ownership rule is stale", v)
	}
}

// memberBytes answers a sub-slice of the decoded buffer, capped so an
// append can never write into it; a value outside the buffer is copied.
func TestMemberBytes_SubSliceCapped(t *testing.T) {
	raw := []byte(`{"jwk":{"kty":"EC"},"z":1}`)
	o, err := strictObject(raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, ok := o.memberBytes(raw, "jwk")
	if !ok || string(b) != `{"kty":"EC"}` || &b[0] != &raw[7] || cap(b) != len(b) {
		t.Fatalf("memberBytes = %q (cap %d), want the sub-slice raw[7:19:19]", b, cap(b))
	}
	_ = append(b, 'X')
	if string(raw) != `{"jwk":{"kty":"EC"},"z":1}` {
		t.Fatalf("an append to the sub-slice wrote into the buffer: %s", raw)
	}
	other := jsonObject{{name: "jwk", raw: `{"kty":"OKP"}`}}
	if b, ok := other.memberBytes(raw, "jwk"); !ok || string(b) != `{"kty":"OKP"}` {
		t.Fatalf("a value outside the buffer: %q", b)
	}
	if subBytes(raw, "") != nil || subBytes(nil, "x") != nil || subBytes(raw[:5], string(raw[3:9])) != nil {
		t.Fatal("subBytes answered a slice for a string not within the buffer")
	}
}

// TestStrictObject_CallSitesOwnTheirBuffers pins the ownership rule of
// strictObject's read-only view by construction: the package uses unsafe in
// exactly strictObject, subBytes and stringBytes; strictObject is called only
// by readHeader, proofHeaderThumbprint and parseClaims, each with a buffer
// the function decoded itself (base64 DecodeString), a sub-slice of it
// (memberBytes), or — parseClaims — the payload parseCompact decoded for
// checkProof (decodePayload: into the request's new entry's own array, or
// onto the heap). No exported API passes a caller's []byte into the view.
// And stringBytes's view of a string is only ever handed to a function that
// reads it and keeps none of it.
func TestStrictObject_CallSitesOwnTheirBuffers(t *testing.T) {
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	unsafeIn := map[string]bool{}
	type call struct{ fn, arg string }
	var calls, views []call
	origins := map[string]map[string]string{} // fn → ident → what assigned it
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parser.ParseFile(fset, name, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			fn := fd.Name.Name
			origins[fn] = map[string]string{}
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.SelectorExpr:
					if id, ok := n.X.(*ast.Ident); ok && id.Name == "unsafe" {
						unsafeIn[fn] = true
					}
				case *ast.AssignStmt:
					if len(n.Rhs) == 1 {
						if c, ok := n.Rhs[0].(*ast.CallExpr); ok {
							for _, l := range n.Lhs {
								if id, ok := l.(*ast.Ident); ok {
									origins[fn][id.Name] = srcOf(src, fset, c.Fun)
								}
							}
						}
					}
				case *ast.CallExpr:
					if id, ok := n.Fun.(*ast.Ident); ok && id.Name == "strictObject" {
						calls = append(calls, call{fn, srcOf(src, fset, n.Args[0])})
					}
					for _, a := range n.Args {
						if c, ok := a.(*ast.CallExpr); ok {
							if id, ok := c.Fun.(*ast.Ident); ok && id.Name == "stringBytes" {
								views = append(views, call{fn, srcOf(src, fset, n.Fun)})
							}
						}
					}
				}
				return true
			})
		}
	}
	if got := fmt.Sprint(keys(unsafeIn)); got != "[strictObject stringBytes subBytes]" {
		t.Errorf("unsafe is used in %s; want only [strictObject stringBytes subBytes] — a new use needs its own ownership argument", got)
	}
	if len(calls) != 5 {
		t.Fatalf("%d strictObject calls, want 5 (the header and the jwk in readHeader and proofHeaderThumbprint, the claims in parseClaims): %v", len(calls), calls)
	}
	for _, c := range calls {
		origin := origins[c.fn][c.arg]
		switch {
		case (c.fn == "readHeader" || c.fn == "proofHeaderThumbprint") && c.arg == "raw" && origin == "base64.RawURLEncoding.DecodeString":
		case (c.fn == "readHeader" || c.fn == "proofHeaderThumbprint") && c.arg == "rawJWK" && origin == "h.memberBytes":
		case c.fn == "parseClaims" && c.arg == "payload":
		default:
			t.Errorf("strictObject(%s) in %s (from %q): not a buffer the caller owns by construction", c.arg, c.fn, origin)
		}
	}
	// parseClaims's payload is parseCompact's own decode of the proof.
	if o := origins["checkProof"]["payload"]; o != "parseCompact" {
		t.Errorf("checkProof's payload comes from %q", o)
	}
	if o := origins["parseCompact"]["payload"]; o != "decodePayload" {
		t.Errorf("parseCompact's payload comes from %q, not its own decode", o)
	}
	if o := origins["decodePayload"]["out"]; o != "base64.RawURLEncoding.DecodeString" {
		t.Errorf("decodePayload's heap payload comes from %q, not its own decode", o)
	}
	// The buffer checkProof decodes into is the payload array of the entry
	// it has just allocated (e = new(onceEntry); c := &e.claims), never one
	// it was handed.
	if o := origins["checkProof"]["e"]; o != "new" {
		t.Errorf("checkProof's entry comes from %q, not new", o)
	}
	// stringBytes's views go only to readers that keep nothing.
	if len(views) == 0 {
		t.Fatal("no stringBytes call found")
	}
	for _, c := range views {
		switch c.arg {
		case "sha256.Sum256", "ed25519.Verify", "base64.RawURLEncoding.Decode", "subtle.ConstantTimeCompare":
		default:
			t.Errorf("stringBytes's view handed to %s in %s: not a read-only consumer", c.arg, c.fn)
		}
	}
}

func srcOf(src []byte, fset *token.FileSet, e ast.Expr) string {
	return string(src[fset.Position(e.Pos()).Offset:fset.Position(e.End()).Offset])
}

func keys(m map[string]bool) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	for i := range out {
		for j := i + 1; j < len(out); j++ {
			if out[j] < out[i] {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	return out
}

// A caller's buffer cannot reach the view: the proof is a string, so a
// buffer the caller built it from and writes afterwards changes nothing the
// verifier answered or keeps.
func TestVerify_CallerBufferWrittenAfterwards(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	v, err := NewVerifier(Config{Origin: "https://api.example.com", Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	k, err := GenerateKey(KeyP256)
	if err != nil {
		t.Fatal(err)
	}
	p, err := SignClaims(k, Claims{JTI: "jti-1", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix()})
	if err != nil {
		t.Fatal(err)
	}
	buf := []byte(p)
	ctx := WithVerifyOnce(context.Background())
	req := Request{Method: "GET", Path: "/r", Proofs: []string{string(buf)}}
	if _, err := v.Verify(ctx, req); err != nil {
		t.Fatal(err)
	}
	e := onceSlotFrom(ctx).Load().(*onceEntry)
	jti, htu := *e.claims.JTI, *e.claims.HTU
	for i := range buf {
		buf[i] = 'A'
	}
	if *e.claims.JTI != "jti-1" || *e.claims.HTU != "https://api.example.com/r" || jti != "jti-1" || htu != "https://api.example.com/r" {
		t.Fatalf("the kept claims changed with the caller's buffer: %q %q", *e.claims.JTI, *e.claims.HTU)
	}
	if e.hash != proofSum(sha256.Sum256([]byte(p))) {
		t.Fatal("the kept hash changed with the caller's buffer")
	}
	// The same proof again inside its reuse window: still the same proof.
	if _, err := v.Verify(context.Background(), req); err != nil {
		t.Fatalf("the same proof again: %v", err)
	}
}

// prevSigCache is the reuse cache as it was, keyed by the hex string of the
// proof's hash: the reference the [32]byte-keyed cache must agree with.
type prevSigCache struct {
	reuse    time.Duration
	cacheMax int
	cache    map[string]time.Time
	exp      refHeap[string]
}

func (v *prevSigCache) cached(hash string, now time.Time) bool {
	if v.reuse <= 0 {
		return false
	}
	until, ok := v.cache[hash]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(v.cache, hash)
		return false
	}
	return true
}

func (v *prevSigCache) remember(hash string, now time.Time) {
	if v.reuse <= 0 {
		return
	}
	for len(v.exp) > 0 && !now.Before(v.exp[0].expires) {
		x := heap.Pop(&v.exp).(expiry[string])
		if until, ok := v.cache[x.key]; ok && until.Equal(x.expires) {
			delete(v.cache, x.key)
		}
	}
	if _, ok := v.cache[hash]; !ok && len(v.cache) >= v.cacheMax {
		return
	}
	until := now.Add(v.reuse)
	v.cache[hash] = until
	heap.Push(&v.exp, expiry[string]{key: hash, expires: until})
}

// TestSignatureCache_AgreesWithTheHexKeyedCache drives the cache and the
// hex-keyed one it replaced with the same random presentations — a few
// proofs, a moving clock, a small cap, reuse on and off — and requires the
// same verdicts and the same entries at every step: the reuse window, the
// expiry-order eviction and the cap behave exactly as before.
func TestSignatureCache_AgreesWithTheHexKeyedCache(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for _, reuse := range []time.Duration{0, time.Second, 10 * time.Second} {
		for _, max := range []int{1, 3, 8} {
			v := &Verifier{reuse: reuse, cacheMax: max, cache: map[proofSum]time.Time{}}
			ref := &prevSigCache{reuse: reuse, cacheMax: max, cache: map[string]time.Time{}}
			now := time.Unix(1_000, 0)
			for step := range 20_000 {
				now = now.Add(time.Duration(rng.Intn(1500)) * time.Millisecond)
				proof := fmt.Sprintf("proof-%d", rng.Intn(12))
				sum := sumProof(proof)
				h := sha256.Sum256([]byte(proof))
				hx := hex.EncodeToString(h[:])
				var got, want bool
				if rng.Intn(2) == 0 {
					got, want = v.cached(&sum, now), ref.cached(hx, now)
				} else {
					v.remember(&sum, now)
					ref.remember(hx, now)
				}
				if got != want || len(v.cache) != len(ref.cache) || len(v.exp) != len(ref.exp) {
					t.Fatalf("reuse %s, max %d, step %d (%s): cached %v/%v, entries %d/%d, heap %d/%d",
						reuse, max, step, proof, got, want, len(v.cache), len(ref.cache), len(v.exp), len(ref.exp))
				}
				for k, until := range v.cache {
					if r, ok := ref.cache[hex.EncodeToString(k[:])]; !ok || !r.Equal(until) {
						t.Fatalf("step %d: entry %x until %v, reference %v %v", step, k, until, r, ok)
					}
				}
			}
		}
	}
}

// The reuse window ends exactly at first sight + window; the cap refuses an
// entry while full of live ones and takes it once one has expired.
func TestSignatureCache_WindowAndCap(t *testing.T) {
	v := &Verifier{reuse: 30 * time.Second, cacheMax: 2, cache: map[proofSum]time.Time{}}
	t0 := time.Unix(1_000, 0)
	a, b, c := sumProof("a"), sumProof("b"), sumProof("c")
	v.remember(&a, t0)
	if !v.cached(&a, t0.Add(30*time.Second-time.Nanosecond)) || v.cached(&a, t0.Add(30*time.Second)) {
		t.Fatal("the window is not [first sight, first sight + reuse)")
	}
	v.remember(&a, t0.Add(31*time.Second))
	v.remember(&b, t0.Add(31*time.Second))
	v.remember(&c, t0.Add(32*time.Second))
	if v.cached(&c, t0.Add(32*time.Second)) || !v.cached(&a, t0.Add(32*time.Second)) || !v.cached(&b, t0.Add(32*time.Second)) {
		t.Fatal("the cap: a full cache of live entries took another, or lost one")
	}
	v.remember(&c, t0.Add(61*time.Second))
	if !v.cached(&c, t0.Add(61*time.Second)) || len(v.cache) != 1 {
		t.Fatalf("after expiry: %d entries, c cached %v", len(v.cache), v.cached(&c, t0.Add(61*time.Second)))
	}
}

// recordingStore keeps every record it is given.
type recordingStore struct {
	*MemoryJTIStore
	recs []JTIRecord
	keys []JTIKey
}

func (s *recordingStore) Record(ctx context.Context, key JTIKey, rec JTIRecord, ttl time.Duration) (JTIRecord, bool, error) {
	s.recs = append(s.recs, rec)
	s.keys = append(s.keys, key)
	return s.MemoryJTIStore.Record(ctx, key, rec, ttl)
}

// The record's ProofSum is the proof's SHA-256 — the bytes whose lowercase
// hex the record held before it was typed, which the stores still persist
// (dpopstore) — and its key is the thumbprint and the jti, whose canonical
// bytes are the string the key was: records written by an earlier verifier
// (another replica, a Redis store) are found and compare equal to this
// one's, so a proof presented again is still the same proof and a different
// proof with the same jti still a replay.
func TestVerify_RecordProofSumAndKey(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	store := &recordingStore{MemoryJTIStore: NewMemoryJTIStore(0)}
	v, err := NewVerifier(Config{Origin: "https://api.example.com", JTIs: NewMemoryJTIStore(0), MintJTIs: store, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	k, _ := GenerateKey(KeyP256)
	cl := Claims{JTI: "j", HTM: "GET", HTU: "https://api.example.com/r", IAT: now.Unix()}
	p, _ := SignClaims(k, cl)
	req := Request{Method: "GET", Path: "/r", Proofs: []string{p}}
	if _, err := v.Verify(context.Background(), req); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(p))
	if len(store.recs) != 1 || store.recs[0].ProofSum != sum {
		t.Fatalf("records %+v, want the sha256 of the proof", store.recs)
	}
	if tp := k.Thumbprint(); store.keys[0] != (JTIKey{Thumb: tp, JTI: "j"}) || string(store.keys[0].AppendBytes(nil)) != tp+"\x00j" ||
		store.keys[0].Sum() != sha256.Sum256([]byte(tp+"\x00j")) {
		t.Fatalf("key %+v, want the thumbprint and the jti, joined by NUL as before", store.keys[0])
	}
	// Presented again: the stored hex compares equal.
	if _, err := v.Verify(context.Background(), req); err != nil {
		t.Fatalf("same proof again: %v", err)
	}
	// Another proof, same jti: a replay.
	p2, _ := SignClaims(k, cl)
	if _, err := v.Verify(context.Background(), Request{Method: "GET", Path: "/r", Proofs: []string{p2}}); err == nil || !strings.Contains(err.Error(), "replayed") {
		t.Fatalf("new proof, same jti: %v", err)
	}
}

// HeaderProofKey is HeaderProof as net/http keys it: indexing a server's
// request headers by it reads what Header.Values(HeaderProof) reads.
func TestHeaderProofKey_IsCanonical(t *testing.T) {
	if got := http.CanonicalHeaderKey(HeaderProof); got != HeaderProofKey {
		t.Fatalf("canonical %q, HeaderProofKey %q", got, HeaderProofKey)
	}
	h := http.Header{}
	h.Add("dpop", "a")
	h.Add(HeaderProof, "b")
	if got := h[HeaderProofKey]; len(got) != 2 || fmt.Sprint(got) != fmt.Sprint(h.Values(HeaderProof)) {
		t.Fatalf("h[HeaderProofKey] = %q, Values = %q", got, h.Values(HeaderProof))
	}
}

// encProof is a compact proof with header h and any claims and signature.
func encProof(h string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(h)) + ".e30.sig"
}
