package callmeta

import (
	"encoding/base64"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/metadata"
)

// declared is the process's declared custom keys: an immutable snapshot,
// replaced whole by DeclareCustom (generated code, at init).
type declaredSet struct {
	index map[string]int
	names []string
	// owner is the plugin that owns a declared key ("" for a project's own
	// declaration); trusted says only trusted tiers set it (the gateway
	// drops it from client input otherwise).
	owner   []string
	trusted []bool
}

var (
	declared   atomic.Pointer[declaredSet]
	declaredMu sync.Mutex
)

// DeclareCustom registers custom keys declared at codegen (a plugin's
// forwarded headers, metadata_propagation, header renames, metadata
// bindings), each getting an indexed slot: no map lookup per call. It
// panics on a reserved or invalid key — a generated declaration is never
// one. Declaring a key twice keeps its slot.
func DeclareCustom(keys ...string) { declare("", false, keys) }

// DeclarePluginCustom registers keys an installed plugin's manifest
// declares, owned by plugin. Unlike DeclareCustom it may name a key inside
// the w17-* namespace (the plugin's own wire names, e.g. the cluster's
// w17-cluster-ticket) — never a system value's key, a scope or label key,
// x-w17-* or any other reserved key. Such keys are custom values (typed
// slots), never system values. trusted: only trusted tiers set it, and the
// gateway drops it from client input (the default, false, means the same
// at the gateway: a declared plugin key is untrusted client input unless
// the manifest says trusted tiers alone set it — then it is dropped too;
// a plugin that accepts it from clients declares it untrusted and reads it
// as such). It panics on a key it may not take.
func DeclarePluginCustom(plugin string, trusted bool, keys ...string) {
	if plugin == "" {
		panic("callmeta: DeclarePluginCustom needs the plugin's name")
	}
	declare(plugin, trusted, keys)
}

func declare(owner string, trusted bool, keys []string) {
	declaredMu.Lock()
	defer declaredMu.Unlock()
	cur := declared.Load()
	next := &declaredSet{index: map[string]int{}}
	if cur != nil {
		for k, i := range cur.index {
			next.index[k] = i
		}
		next.names = append(next.names, cur.names...)
		next.owner = append(next.owner, cur.owner...)
		next.trusted = append(next.trusted, cur.trusted...)
	}
	for _, k := range keys {
		k = strings.ToLower(k)
		if !validCustomKey(k) && !(owner != "" && pluginKeyAllowed(k)) {
			panic(fmt.Sprintf("callmeta: declaring custom key %q: %v", k, ErrReserved))
		}
		if i, ok := next.index[k]; ok {
			if next.owner[i] != owner {
				panic(fmt.Sprintf("callmeta: custom key %q declared by %q and %q", k, next.owner[i], owner))
			}
			continue
		}
		next.index[k] = len(next.names)
		next.names = append(next.names, k)
		next.owner = append(next.owner, owner)
		next.trusted = append(next.trusted, trusted)
	}
	declared.Store(next)
}

// pluginKeyAllowed: a plugin may own a w17-* key that is no system value
// and no label key; nothing else reserved.
func pluginKeyAllowed(k string) bool {
	if !strings.HasPrefix(k, "w17-") || strings.HasPrefix(k, LabelPrefix) || strings.HasSuffix(k, "-bin") {
		return false
	}
	if _, sys := KeyOf(k); sys {
		return false
	}
	for i := 0; i < len(k); i++ {
		c := k[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return len(k) <= 128
}

// Declared reports whether key is a declared custom key, its owning plugin
// ("" for the project's own) and whether only trusted tiers set it.
func Declared(key string) (owner string, trusted, ok bool) {
	d := declared.Load()
	if d == nil {
		return "", false, false
	}
	i, ok := d.index[key]
	if !ok {
		return "", false, false
	}
	return d.owner[i], d.trusted[i], true
}

func declaredIndex(key string) (int, bool) {
	d := declared.Load()
	if d == nil {
		return 0, false
	}
	i, ok := d.index[key]
	return i, ok
}

func declaredName(i int) string { return declared.Load().names[i] }

// Builder makes a new Meta. The zero value starts empty; [Meta.Edit] starts
// from a Meta. Nothing it writes reaches the Meta it started from.
type Builder struct {
	m Meta
}

// Edit is a builder starting from m's values.
func (m *Meta) Edit() *Builder {
	b := &Builder{}
	if m != nil {
		b.m = *m
	}
	return b
}

// EditValue is [Meta.Edit] as a value, for a caller that keeps the
// builder inside a value of its own (one allocation fewer).
func (m *Meta) EditValue() Builder {
	if m == nil {
		return Builder{}
	}
	return Builder{m: *m}
}

// Meta is a snapshot of the Meta built so far. The builder may go on:
// nothing it writes later reaches a Meta it made (every list is capped and
// replaced, never written into; a shared spill or slot list is copied
// before a write).
func (b *Builder) Meta() *Meta {
	m := b.m
	return &m
}

// Empty reports whether the builder holds nothing.
func (b *Builder) Empty() bool { return b.m.Empty() }

// Lookup is the values the builder holds under the (lower-case) wire key,
// read-only.
func (b *Builder) Lookup(key string) []string { return b.m.Lookup(key) }

// SetWireOwned makes list the (any case) wire key's only values, taking the
// list as it is: it is never written again by anyone (capped, so an append
// copies), the builder's from here on. The key is classified as [Parse]
// classifies it. For an SDK writer that carves a call's values out of one
// backing array (lib/reqmd); trusted to write any key, never client input.
func (b *Builder) SetWireOwned(key string, list []string) *Builder {
	if len(list) == 0 {
		return b.DeleteWire(key)
	}
	k := lowerKey(key)
	b.setWire(k, capped(list))
	if k == wireName[User] {
		b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	}
	return b
}

// DeleteWire removes the (any case) wire key.
func (b *Builder) DeleteWire(key string) *Builder {
	k := lowerKey(key)
	b.deleteWire(k)
	if k == wireName[User] {
		b.m.principal = Principal{}
	}
	return b
}

// lowerKey is key lower-cased, without a copy when it is already.
func lowerKey(key string) string {
	for i := 0; i < len(key); i++ {
		if c := key[i]; 'A' <= c && c <= 'Z' {
			return strings.ToLower(key)
		}
	}
	return key
}

// Set makes vals k's only values (none deletes it).
func (b *Builder) Set(k Key, vals ...string) *Builder {
	if len(vals) == 0 {
		b.m.sys[k] = nil
	} else {
		b.m.sys[k] = capped(append([]string(nil), vals...))
	}
	if k == User {
		b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	}
	return b
}

// Append adds v after k's values.
func (b *Builder) Append(k Key, v string) *Builder {
	b.m.sys[k] = capped(append(b.m.sys[k], v))
	if k == User {
		b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	}
	return b
}

// SetPrincipal stamps the verified principal: x-w17-user is its base64
// envelope, as the gateway writes it.
func (b *Builder) SetPrincipal(p Principal) *Builder {
	if !p.ok {
		b.m.sys[User], b.m.principal = nil, Principal{}
		return b
	}
	b.m.sys[User] = []string{base64.StdEncoding.EncodeToString([]byte(p.raw))}
	b.m.principal = p
	return b
}

// SetPrincipalEnvelopeOwned stamps the verified principal p with env, its
// x-w17-user envelope (base64 of p's bytes) the caller already holds,
// taking the list as it is (capped, never written again): no encode and
// no decode. env must be p's envelope — a gateway's memo of both.
func (b *Builder) SetPrincipalEnvelopeOwned(list []string, p Principal) *Builder {
	if len(list) != 1 || !p.ok {
		panic("callmeta: SetPrincipalEnvelopeOwned needs one envelope and a principal")
	}
	b.m.sys[User], b.m.principal = capped(list), p
	return b
}

// SetScope / SetLabel make vals the scope's / label's only values (none
// deletes it).
func (b *Builder) SetScope(name string, vals ...string) *Builder {
	setNamed(&b.m.scopes, ScopePrefix, name, vals)
	return b
}

// SetLabel: see SetScope.
func (b *Builder) SetLabel(name string, vals ...string) *Builder {
	setNamed(&b.m.labels, LabelPrefix, name, vals)
	return b
}

// SetScopeOwned makes list the only values of the scope whose wire key is
// wire (ScopePrefix+name), taking both as they are: list is never written
// again by anyone (it may be shared by several Metas), wire is the key
// already built. For an SDK writer setting one value on several sides.
func (b *Builder) SetScopeOwned(wire string, list []string) *Builder {
	name, ok := strings.CutPrefix(wire, ScopePrefix)
	if !ok || name == "" || len(list) == 0 {
		panic("callmeta: SetScopeOwned needs a scope key and a value")
	}
	if NamedAbsent(list) {
		b.m.scopes.del(name)
		return b
	}
	b.m.scopes.set(name, wire, capped(list))
	return b
}

// ClearScopes / ClearLabels drop every scope / label.
func (b *Builder) ClearScopes() *Builder { b.m.scopes = named{}; return b }

// ClearLabels: see ClearScopes.
func (b *Builder) ClearLabels() *Builder { b.m.labels = named{}; return b }

func setNamed(v *named, prefix, name string, vals []string) {
	if NamedAbsent(vals) {
		v.del(name)
		return
	}
	wire := ""
	if v.find(name) < 0 {
		wire = prefix + name
	}
	v.set(name, wire, capped(append([]string(nil), vals...)))
}

// SetCustom makes vals the custom key's only values (none deletes it). A
// reserved or invalid key, a value too long or with a control byte, or
// more than the slow path's bound is refused, and nothing is written.
func (b *Builder) SetCustom(key string, vals ...string) error {
	key = strings.ToLower(key)
	_, declared := declaredIndex(key)
	if !declared && !validCustomKey(key) {
		if Reserved(key) {
			return fmt.Errorf("%w: %q", ErrReserved, key)
		}
		return fmt.Errorf("%w: %q", ErrInvalid, key)
	}
	if len(vals) > MaxValues {
		return fmt.Errorf("%w: %d values for %q", ErrLimit, len(vals), key)
	}
	// A declared key's value is bounded by the transport alone (a
	// plugin's own list, such as a relay's ban set, may be long); a
	// runtime-only key's by MaxValueLen.
	maxLen := MaxValueLen
	if declared {
		maxLen = MaxDeclaredValueLen
	}
	for _, v := range vals {
		if len(v) > maxLen || !printable(v) {
			return fmt.Errorf("%w: value of %q", ErrInvalid, key)
		}
	}
	b.setCustom(key, vals)
	if b.m.custom.n > MaxRuntimeCustom {
		b.m.custom.del(key)
		return fmt.Errorf("%w: more than %d runtime custom keys", ErrLimit, MaxRuntimeCustom)
	}
	return nil
}

// setCustom writes without validation (trusted sources: the wire parse,
// the gateway's declared keys).
func (b *Builder) setCustom(key string, vals []string) {
	var cp []string
	if len(vals) > 0 {
		cp = capped(append([]string(nil), vals...))
	}
	if i, ok := declaredIndex(key); ok {
		if i >= len(b.m.slots) {
			grown := make([][]string, i+1)
			copy(grown, b.m.slots)
			b.m.slots = grown
		} else {
			b.m.slots = append([][]string(nil), b.m.slots...)
		}
		b.m.slots[i] = cp
		return
	}
	if cp == nil {
		b.m.custom.del(key)
		return
	}
	b.m.custom.set(key, key, cp)
}

// validValue: a printable-ASCII metadata value gRPC carries as is (RFC 7230
// field content without control bytes), bounded.
func validValue(v string) bool { return len(v) <= MaxValueLen && printable(v) }

// printable reports whether v has no control byte.
func printable(v string) bool {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
}

// AuthorizationKey is the metadata key of a caller's credential.
const AuthorizationKey = "authorization"

// SetCredential makes v the `authorization` the next call presents ("":
// none) — a credential for another surface's gateway (reqmeta.
// WithCredential). A value with a control byte, or longer than a declared
// value may be, is refused and nothing is written.
func (b *Builder) SetCredential(v string) error {
	if v == "" {
		b.m.other.del(AuthorizationKey)
		return nil
	}
	if len(v) > MaxDeclaredValueLen || !printable(v) {
		return fmt.Errorf("%w: value of %q", ErrInvalid, AuthorizationKey)
	}
	b.m.other.set(AuthorizationKey, AuthorizationKey, []string{v})
	return nil
}

// DropOther drops every key that is neither system nor custom.
func (b *Builder) DropOther() *Builder { b.m.other = named{}; return b }

func first(vals []string) string {
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

// Parse is the Meta a trusted wire delivered (another tier of the
// deployment): every key of md, lower-cased, classified — a system value,
// a scope, a label, a custom value (declared, else the slow path), or
// other — keeping every value in order. Keys without values are dropped
// (the wire never carries one). It is the inverse of [Meta.AppendMD] for
// every metadata the wire can carry: Parse(m.MD()) answers m's values.
func Parse(md metadata.MD) *Meta { return parse(md, true) }

// parse is Parse; with copy false the Meta shares md's lists (capped) — for
// a map that is never written again (a hop's delivered map).
func parse(md metadata.MD, copyLists bool) *Meta {
	m := new(Meta)
	parseInto(m, md, copyLists)
	return m
}

// parseInto parses md into *dst (a zero Meta).
func parseInto(dst *Meta, md metadata.MD, copyLists bool) {
	var bv Builder
	b := &bv
	for k, vals := range md {
		if len(vals) == 0 {
			continue
		}
		if copyLists {
			vals = append([]string(nil), vals...)
		}
		b.setWire(strings.ToLower(k), capped(vals))
	}
	b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	*dst = b.m
}

// setWire makes vals (capped, the Meta's own) the lower-case wire key k's
// values, classified as [Parse] classifies it; the principal is not
// re-derived (the caller does).
func (b *Builder) setWire(k string, vals []string) {
	if sk, ok := KeyOf(k); ok {
		b.m.sys[sk] = vals
		return
	}
	if n, ok := strings.CutPrefix(k, ScopePrefix); ok && n != "" {
		// An empty first value names no scope (NamedAbsent): not kept.
		if NamedAbsent(vals) {
			b.m.scopes.del(n)
			return
		}
		b.m.scopes.set(n, k, vals)
		return
	}
	if n, ok := strings.CutPrefix(k, LabelPrefix); ok && n != "" {
		if NamedAbsent(vals) {
			b.m.labels.del(n)
			return
		}
		b.m.labels.set(n, k, vals)
		return
	}
	if _, ok := declaredIndex(k); ok {
		b.setCustom(k, vals)
		return
	}
	if b.m.custom.find(k) >= 0 || (validCustomKey(k) && b.m.custom.n < MaxRuntimeCustom) {
		b.m.custom.set(k, k, vals)
		return
	}
	b.m.other.set(k, k, vals)
}

// AppendWire adds vals after the (any case) wire key's values, the key
// classified as [Parse] classifies it: what metadata.AppendToOutgoingContext
// did, for an SDK source that is trusted to write any key (a restored
// envelope, a declared binding the gateway resolved). Never for client
// input.
func (b *Builder) AppendWire(key string, vals ...string) *Builder {
	if len(vals) == 0 {
		return b
	}
	k := strings.ToLower(key)
	cur := b.m.Lookup(k)
	b.setWire(k, capped(append(cur[:len(cur):len(cur)], vals...)))
	if k == wireName[User] {
		b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	}
	return b
}

// SetWire makes vals the (any case) wire key's only values (none deletes
// it), the key classified as [Parse] classifies it: md.Set over the
// outgoing metadata, for an SDK source trusted to write any key (a
// gateway's own stamps). Never for client input.
func (b *Builder) SetWire(key string, vals ...string) *Builder {
	k := strings.ToLower(key)
	var cp []string
	if len(vals) > 0 {
		cp = capped(append([]string(nil), vals...))
	}
	if cp == nil {
		b.deleteWire(k)
	} else {
		b.setWire(k, cp)
	}
	if k == wireName[User] {
		b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
	}
	return b
}

// deleteWire removes the lower-case wire key k.
func (b *Builder) deleteWire(k string) {
	if sk, ok := KeyOf(k); ok {
		b.m.sys[sk] = nil
		return
	}
	if n, ok := strings.CutPrefix(k, ScopePrefix); ok && n != "" {
		b.m.scopes.del(n)
		return
	}
	if n, ok := strings.CutPrefix(k, LabelPrefix); ok && n != "" {
		b.m.labels.del(n)
		return
	}
	if _, ok := declaredIndex(k); ok {
		b.setCustom(k, nil)
		return
	}
	b.m.custom.del(k)
	b.m.other.del(k)
}

// ParseEnvelope is the Meta an event's (or an accepted queued write's)
// persisted metadata names: one value per key, keys in any case (an old
// envelope's included), every key skip reports dropped.
func ParseEnvelope(env map[string]string, skip func(key string) bool) *Meta {
	var b Builder
	for k, v := range env {
		if skip != nil && skip(k) {
			continue
		}
		b.AppendWire(k, v)
	}
	return b.Meta()
}

// AppendMD writes every value of m into md under its wire key — what the
// tiers have always sent — and returns md (made when nil). Each list is
// m's own, capped: md's writer must replace a list, never write into it
// (grpc-go only reads it).
func (m *Meta) AppendMD(md metadata.MD) metadata.MD {
	if md == nil {
		md = make(metadata.MD, m.keyCount())
	}
	if m == nil {
		return md
	}
	for k := Key(0); k < numKeys; k++ {
		if v := m.sys[k]; len(v) > 0 {
			md[wireName[k]] = v
		}
	}
	for i := 0; i < m.scopes.n; i++ {
		if e := m.scopes.at(i); len(e.vals) > 0 {
			md[e.wire] = e.vals
		}
	}
	for i := 0; i < m.labels.n; i++ {
		if e := m.labels.at(i); len(e.vals) > 0 {
			md[e.wire] = e.vals
		}
	}
	m.RangeCustom(func(k string, vals []string) bool { md[k] = vals; return true })
	for i := 0; i < m.other.n; i++ {
		if e := m.other.at(i); len(e.vals) > 0 {
			md[e.name] = e.vals
		}
	}
	return md
}

// MD is m as a new metadata.MD (AppendMD onto a map sized for it).
func (m *Meta) MD() metadata.MD { return m.AppendMD(nil) }

func (m *Meta) keyCount() int {
	if m == nil {
		return 0
	}
	n := m.scopes.n + m.labels.n + m.custom.n + m.other.n
	for k := range m.sys {
		if len(m.sys[k]) > 0 {
			n++
		}
	}
	for _, s := range m.slots {
		if len(s) > 0 {
			n++
		}
	}
	return n
}

// RelayCustom sets a custom value read off another Meta (already validated
// when it was set or parsed as a custom value), without the slow path's
// count bound being re-applied beyond what that Meta held.
func (b *Builder) RelayCustom(key string, vals []string) { b.setCustom(key, vals) }

// ReplacePrincipalIncoming is m with its verified principal replaced: the
// relayed system values and every scope and label dropped, then p and
// scopes stamped (lib/reqmeta/authority).
func (m *Meta) ReplacePrincipalIncoming(p Principal, scopes map[string]string) *Meta {
	b := m.Edit()
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) {
			b.m.sys[k] = nil
		}
	}
	b.m.scopes, b.m.labels = named{}, named{}
	b.SetPrincipal(p)
	for n, v := range scopes {
		b.SetScope(n, v)
	}
	return b.Meta()
}

// DropRelayed drops every relayed system value, scope and label: the
// verified principal a hop relays (principal.Without's set).
func (b *Builder) DropRelayed() *Builder {
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) {
			b.m.sys[k] = nil
		}
	}
	b.m.scopes, b.m.labels, b.m.principal = named{}, named{}, Principal{}
	return b
}

// WithoutPrincipal is m without the relayed system values, scopes and
// labels (principal.Without's set).
func (m *Meta) WithoutPrincipal() *Meta {
	b := m.Edit()
	for k := Key(0); k < numKeys; k++ {
		if Relayed(k) {
			b.m.sys[k] = nil
		}
	}
	b.m.scopes, b.m.labels, b.m.principal = named{}, named{}, Principal{}
	return b.Meta()
}

// ClientStatable reports whether a public client may state a system value
// itself: its language, its formatting locale, the organization it asks
// for, and its trace context. Every other system value is the gateway's
// alone (the principal, the scopes, the device, the transaction, …).
func ClientStatable(k Key) bool {
	switch k {
	case Language, FormatLocale, Org, Traceparent:
		return true
	}
	return false
}

// validRequestID is the REST edge's rule for a client's request id: non-
// empty, at most 128 characters safe to echo into a header and a log line.
func validRequestID(id string) bool {
	if id == "" || len(id) > 128 {
		return false
	}
	for i := 0; i < len(id); i++ {
		switch c := id[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9':
		case c == '-' || c == '_' || c == '.' || c == ':':
		default:
			return false
		}
	}
	return true
}

// ParseUntrusted is the Meta a public edge accepts of a client's metadata
// (the rpc surface's): never a trusted parse. It keeps exactly
//
//   - the system values a client may state ([ClientStatable]) and the W3C
//     trace context beside traceparent (tracestate, baggage), and one
//     well-formed request id (the REST edge's rule);
//   - a declared custom key that trusted tiers alone do not own
//     (DeclareCustom, DeclarePluginCustom with trusted false);
//   - any other valid, unreserved custom key, on the bounded slow path
//     (MaxRuntimeCustom keys);
//
// each key with at most MaxValues values, every value printable and at
// most MaxValueLen long (a key failing that is dropped whole). Everything
// else is dropped: every other system value and namespace (x-w17-*, w17-*,
// scope and label keys), credentials (authorization, cookie, dpop), the
// transport's own keys (:authority, content-type, user-agent, te, grpc-*,
// *-bin) and forwarding headers. Lists are copied.
//
// A traceparent sent more than once is dropped, and the tracestate with
// it: W3C Trace Context has a receiver that cannot use the traceparent it
// got start a new trace rather than fail the call, and a tracestate
// belongs to the traceparent it came with.
func ParseUntrusted(md metadata.MD) *Meta {
	var b Builder
	restart := len(md.Get("traceparent")) > 1
	for k, vals := range md {
		if len(vals) == 0 || len(vals) > MaxValues {
			continue
		}
		ok := true
		for _, v := range vals {
			if !validValue(v) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}
		k = strings.ToLower(k)
		if restart && (k == "traceparent" || k == "tracestate") {
			continue
		}
		cp := capped(append([]string(nil), vals...))
		if sk, sys := KeyOf(k); sys {
			if ClientStatable(sk) || (sk == RequestID && len(cp) == 1 && validRequestID(cp[0])) {
				b.m.sys[sk] = cp
			}
			continue
		}
		if k == "tracestate" || k == "baggage" {
			b.m.other.set(k, k, cp)
			continue
		}
		if _, trusted, declared := Declared(k); declared {
			if !trusted {
				b.setCustom(k, cp)
			}
			continue
		}
		if validCustomKey(k) && (b.m.custom.find(k) >= 0 || b.m.custom.n < MaxRuntimeCustom) {
			b.m.custom.set(k, k, cp)
		}
	}
	return b.Meta()
}
