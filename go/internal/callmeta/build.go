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
func DeclareCustom(keys ...string) {
	declaredMu.Lock()
	defer declaredMu.Unlock()
	cur := declared.Load()
	next := &declaredSet{index: map[string]int{}}
	if cur != nil {
		for k, i := range cur.index {
			next.index[k] = i
		}
		next.names = append(next.names, cur.names...)
	}
	for _, k := range keys {
		k = strings.ToLower(k)
		if !validCustomKey(k) {
			panic(fmt.Sprintf("callmeta: DeclareCustom(%q): %v", k, ErrReserved))
		}
		if _, ok := next.index[k]; ok {
			continue
		}
		next.index[k] = len(next.names)
		next.names = append(next.names, k)
	}
	declared.Store(next)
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

// Meta is the Meta built: the builder must not be used after.
func (b *Builder) Meta() *Meta {
	m := b.m
	return &m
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

// SetScope / SetLabel make vals the scope's / label's only values (none
// deletes it).
func (b *Builder) SetScope(name string, vals ...string) *Builder {
	setNamed(&b.m.scopes, name, vals)
	return b
}

// SetLabel: see SetScope.
func (b *Builder) SetLabel(name string, vals ...string) *Builder {
	setNamed(&b.m.labels, name, vals)
	return b
}

// ClearScopes / ClearLabels drop every scope / label.
func (b *Builder) ClearScopes() *Builder { b.m.scopes = named{}; return b }

// ClearLabels: see ClearScopes.
func (b *Builder) ClearLabels() *Builder { b.m.labels = named{}; return b }

func setNamed(v *named, name string, vals []string) {
	if len(vals) == 0 {
		v.del(name)
		return
	}
	v.set(name, capped(append([]string(nil), vals...)))
}

// SetCustom makes vals the custom key's only values (none deletes it). A
// reserved or invalid key, a value too long or with a control byte, or
// more than the slow path's bound is refused, and nothing is written.
func (b *Builder) SetCustom(key string, vals ...string) error {
	key = strings.ToLower(key)
	if !validCustomKey(key) {
		if Reserved(key) {
			return fmt.Errorf("%w: %q", ErrReserved, key)
		}
		return fmt.Errorf("%w: %q", ErrInvalid, key)
	}
	if len(vals) > MaxValues {
		return fmt.Errorf("%w: %d values for %q", ErrLimit, len(vals), key)
	}
	for _, v := range vals {
		if !validValue(v) {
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
	b.m.custom.set(key, cp)
}

// validValue: a printable-ASCII metadata value gRPC carries as is (RFC 7230
// field content without control bytes), bounded.
func validValue(v string) bool {
	if len(v) > MaxValueLen {
		return false
	}
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 || c == 0x7f {
			return false
		}
	}
	return true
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
	b := &Builder{}
	for k, vals := range md {
		if len(vals) == 0 {
			continue
		}
		k = strings.ToLower(k)
		if copyLists {
			vals = append([]string(nil), vals...)
		}
		vals = capped(vals)
		if sk, ok := KeyOf(k); ok {
			b.m.sys[sk] = vals
			continue
		}
		if n, ok := strings.CutPrefix(k, ScopePrefix); ok && n != "" {
			b.m.scopes.set(n, vals)
			continue
		}
		if n, ok := strings.CutPrefix(k, LabelPrefix); ok && n != "" {
			b.m.labels.set(n, vals)
			continue
		}
		if _, ok := declaredIndex(k); ok {
			b.setCustom(k, vals)
			continue
		}
		if validCustomKey(k) && b.m.custom.n < MaxRuntimeCustom {
			b.m.custom.set(k, vals)
			continue
		}
		b.m.other.set(k, vals)
	}
	b.m.principal = principalFromEnvelope(first(b.m.sys[User]))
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
			md[ScopePrefix+e.name] = e.vals
		}
	}
	for i := 0; i < m.labels.n; i++ {
		if e := m.labels.at(i); len(e.vals) > 0 {
			md[LabelPrefix+e.name] = e.vals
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
