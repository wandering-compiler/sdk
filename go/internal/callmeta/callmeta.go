// Package callmeta is a call's request metadata as one strongly typed,
// immutable value: the system values the SDK and generated code set (the
// verified principal, the data scope, the device, the trace, the
// transaction, the locale, paging, …) in fixed fields, the caller's scopes
// and labels as small vectors, and custom values — declared ones in indexed
// slots, runtime-only ones on a bounded slow path.
//
// It replaces grpc-go's metadata.MD as the in-process representation. The
// wire keeps its format: [Meta.AppendMD] writes exactly the metadata today's
// tiers send (the py/ts/rs business SDKs read it by name), and [Parse] reads
// it back. A Meta is never written once built: every change is a new Meta
// ([Builder], [Meta.Edit]); lists are capped at their length, so an append to
// one copies.
package callmeta

import (
	"encoding/base64"
	"errors"
	"slices"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

// Key names one system value.
type Key uint8

// The system values, each one metadata key on the wire.
const (
	User Key = iota
	DataScope
	Device
	DPoPJKT
	Kind
	Credential
	Audience
	MembershipKinds
	OrgFrom
	Host
	RestPrefix
	Product
	Surface
	Method
	MCPResource
	ClientAddr
	Caller
	CallerDomain
	Traceparent
	Origins
	TxID
	ConnID
	Language
	FormatLocale
	Org
	PagingLimit
	PagingTotal
	PagingBoundaries
	SortBy
	RequestID
	// Entry is the entry point the call chain entered the deployment
	// through (principal.EntryKey): stamped by generated code only, relayed
	// with the principal.
	Entry
	numKeys
)

// wireName is each system value's metadata key.
var wireName = [numKeys]string{ // #nosec G101 -- metadata key names, not credentials
	User:             "x-w17-user",
	DataScope:        "x-w17-data-scope",
	Device:           "x-w17-device",
	DPoPJKT:          "x-w17-dpop-jkt",
	Kind:             "x-w17-principal-kind",
	Credential:       "x-w17-credential",
	Audience:         "x-w17-audience",
	MembershipKinds:  "x-w17-membership-kinds",
	OrgFrom:          "x-w17-org-from",
	Host:             "x-w17-host",
	RestPrefix:       "x-w17-rest-prefix",
	Product:          "x-w17-product",
	Surface:          "x-w17-surface",
	Method:           "x-w17-method",
	MCPResource:      "x-w17-mcp-resource",
	ClientAddr:       "x-w17-client-addr",
	Caller:           "x-w17-caller",
	CallerDomain:     "x-w17-caller-domain",
	Traceparent:      "traceparent",
	Origins:          "w17-origins",
	TxID:             "w17-tx-id",
	ConnID:           "w17-conn-id",
	Language:         "w17-language",
	FormatLocale:     "w17-format-locale",
	Org:              "w17-org",
	PagingLimit:      "x-w17-paging-limit",
	PagingTotal:      "x-w17-paging-total",
	PagingBoundaries: "x-w17-paging-boundaries",
	SortBy:           "x-w17-sort-by",
	RequestID:        "x-request-id",
	Entry:            "x-w17-entry",
}

// The namespaces of per-name system values.
const (
	ScopePrefix = "x-w17-scope-"
	LabelPrefix = "w17-label-"
)

// WireName is k's metadata key.
func (k Key) WireName() string { return wireName[k] }

// WireNames are every system value's metadata key, in Key order (a copy).
func WireNames() []string { return append([]string(nil), wireName[:]...) }

// KeyOf is the system value a (lower-case) metadata key names.
func KeyOf(name string) (Key, bool) {
	for k := Key(0); k < numKeys; k++ {
		if wireName[k] == name {
			return k, true
		}
	}
	return 0, false
}

// System reports whether the (lower-case) wire key is a system value's, a
// scope's or a label's.
func System(key string) bool {
	if _, ok := KeyOf(key); ok {
		return true
	}
	return strings.HasPrefix(key, ScopePrefix) || strings.HasPrefix(key, LabelPrefix)
}

// Reserved reports whether key (any case) belongs to the system: a custom
// value may never use it, so it can never spoof a system value, a
// transport key or a credential.
func Reserved(key string) bool {
	k := strings.ToLower(key)
	switch {
	case k == "",
		strings.HasPrefix(k, ":"),
		strings.HasPrefix(k, "x-w17-"),
		strings.HasPrefix(k, "w17-"),
		strings.HasPrefix(k, "grpc-"),
		strings.HasPrefix(k, "grpcgateway-"),
		strings.HasSuffix(k, "-bin"):
		return true
	}
	switch k {
	case "traceparent", "tracestate", "baggage", "authorization", "proxy-authorization", "dpop", "cookie", "set-cookie",
		"content-type", "user-agent", "te", "host", "forwarded",
		"x-request-id", "x-forwarded-for", "x-forwarded-host", "x-forwarded-proto", "x-real-ip":
		return true
	}
	return false
}

// ValidCustomKey is [validCustomKey], exported for a generator choosing
// what to declare.
func ValidCustomKey(key string) bool { return validCustomKey(key) }

// validCustomKey reports whether key is a metadata key a custom value may
// take: lower-case ASCII letters, digits, '-', '_', '.', and not reserved.
func validCustomKey(key string) bool {
	if key == "" || len(key) > 128 || Reserved(key) {
		return false
	}
	for i := 0; i < len(key); i++ {
		c := key[i]
		if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' && c != '.' {
			return false
		}
	}
	return true
}

// Limits of the runtime-only custom slow path: what a Meta carries beyond
// the declared slots is bounded, so no caller grows it without end.
const (
	MaxRuntimeCustom = 32
	MaxValues        = 16
	MaxValueLen      = 8 << 10
	// MaxDeclaredValueLen bounds a declared key's value written through
	// SetCustom: what grpc-go's default header list limit lets through.
	MaxDeclaredValueLen = 1 << 20
)

// ErrReserved / ErrInvalid / ErrLimit refuse a custom value.
var (
	ErrReserved = errors.New("callmeta: the key is reserved for a system value")
	ErrInvalid  = errors.New("callmeta: not a valid custom metadata key or value")
	ErrLimit    = errors.New("callmeta: too many custom values")
)

// entry is one named value list (a scope, a label, a custom or other key).
// wire is its metadata key (prefix+name for a scope or label, kept so no
// reader builds it again; name is then a substring of it).
type entry struct {
	name string
	wire string
	vals []string
}

// inlineNamed is how many named entries a vector keeps without allocating
// a slice (scopes ≤ 6 and labels ≤ 2 are typical).
const inlineNamed = 6

// named is a small vector of entries: inline first, then spill. Never
// truncated.
type named struct {
	n      int
	inline [inlineNamed]entry
	spill  []entry
}

func (v *named) len() int { return v.n }

func (v *named) at(i int) *entry {
	if i < inlineNamed {
		return &v.inline[i]
	}
	return &v.spill[i-inlineNamed]
}

func (v *named) find(name string) int {
	for i := 0; i < v.n; i++ {
		if v.at(i).name == name {
			return i
		}
	}
	return -1
}

// set makes vals name's list (replacing it or adding it last; wire is its
// metadata key when added). The spill is
// copied before a write: a Meta's vectors may be shared with the Meta it was
// derived from.
func (v *named) set(name, wire string, vals []string) {
	if i := v.find(name); i >= 0 {
		if i >= inlineNamed {
			v.spill = slices.Clone(v.spill)
		}
		v.at(i).vals = vals
		return
	}
	if v.n < inlineNamed {
		v.inline[v.n] = entry{name, wire, vals}
	} else {
		v.spill = append(v.spill[:len(v.spill):len(v.spill)], entry{name, wire, vals})
	}
	v.n++
}

func (v *named) del(name string) {
	i := v.find(name)
	if i < 0 {
		return
	}
	all := make([]entry, 0, v.n-1)
	for j := 0; j < v.n; j++ {
		if j != i {
			all = append(all, *v.at(j))
		}
	}
	*v = named{}
	for _, e := range all {
		v.set(e.name, e.wire, e.vals)
	}
}

func (v *named) get(name string) []string {
	if i := v.find(name); i >= 0 {
		return v.at(i).vals
	}
	return nil
}

// Meta is one call's request metadata. Immutable: built by a [Builder] or
// [Parse], changed only into a new Meta ([Meta.Edit]). The zero value is an
// empty metadata; a nil *Meta reads as one.
type Meta struct {
	sys    [numKeys][]string
	scopes named
	labels named
	// slots are the declared custom values, by the index DeclareCustom
	// handed out.
	slots []([]string)
	// custom are runtime-only custom values (bounded).
	custom named
	// other are keys a trusted wire carried that are neither system nor
	// custom (another SDK's, the tracing SDK's tracestate/baggage): kept so
	// the codec relays exactly what it read where a hop relays it.
	other named

	principal Principal
}

// Principal is the verified caller as the gateway stamped it: the auth
// response, parsed once. Immutable: its fields are unexported strings, and
// Bytes hands out a copy.
type Principal struct {
	raw    string // the marshalled auth response (decoded x-w17-user)
	userID string // field 2
	ok     bool
}

// OK reports whether the call carries a principal that decodes.
func (p Principal) OK() bool { return p.ok }

// UserID is the auth response's user id (field 2), "" when none.
func (p Principal) UserID() string { return p.userID }

// HasPermission reports whether the auth response's permission ids (field 1,
// `repeated int32 permission_ids = 1`, fixed by contract like user_id = 2:
// docs/decisions/authresp-user-id-is-a-contract.md) hold id. It parses the
// field on each call — the only callers are the security contract's checks —
// and fails closed: no principal, an unparsable one, or a negative id
// answer false.
func (p Principal) HasPermission(id int32) bool {
	if !p.ok || id <= 0 {
		return false
	}
	found := false
	if !eachPermissionID([]byte(p.raw), func(v int32) bool {
		if v == id {
			found = true
			return false
		}
		return true
	}) {
		return false
	}
	return found
}

// eachPermissionID walks field 1 of a marshalled auth response, packed or
// not, calling fn per id until it answers false. It reports false when the
// message does not parse.
func eachPermissionID(b []byte, fn func(int32) bool) bool {
	off := 0
	for off < len(b) {
		num, typ, n := protowire.ConsumeTag(b[off:])
		if n < 0 {
			return false
		}
		off += n
		if num == 1 {
			switch typ {
			case protowire.VarintType:
				v, m := protowire.ConsumeVarint(b[off:])
				if m < 0 {
					return false
				}
				off += m
				if !fn(int32(v)) {
					return true
				}
				continue
			case protowire.BytesType:
				packed, m := protowire.ConsumeBytes(b[off:])
				if m < 0 {
					return false
				}
				off += m
				for len(packed) > 0 {
					v, k := protowire.ConsumeVarint(packed)
					if k < 0 {
						return false
					}
					packed = packed[k:]
					if !fn(int32(v)) {
						return true
					}
				}
				continue
			default:
				return false
			}
		}
		m := protowire.ConsumeFieldValue(num, typ, b[off:])
		if m < 0 {
			return false
		}
		off += m
	}
	return true
}

// Bytes is a copy of the marshalled auth response, nil when none.
func (p Principal) Bytes() []byte {
	if !p.ok {
		return nil
	}
	return []byte(p.raw)
}

// Raw is the marshalled auth response as an immutable string.
func (p Principal) Raw() string { return p.raw }

// PrincipalFromBytes is the principal for a marshalled auth response.
func PrincipalFromBytes(b []byte) Principal {
	if len(b) == 0 {
		return Principal{}
	}
	return principalOf(string(b))
}

// principalOf is the principal for raw (immutable): the user id is a
// substring of it, no copy.
func principalOf(raw string) Principal {
	p := Principal{raw: raw, ok: true}
	if i, j := userIDSpan([]byte(raw)); i >= 0 {
		p.userID = raw[i:j]
	}
	return p
}

// envelopeStack is how many decoded envelope bytes are decoded on the
// stack before the one string copy.
const envelopeStack = 1024

func principalFromEnvelope(env string) Principal {
	if env == "" {
		return Principal{}
	}
	var stack [envelopeStack]byte
	var dst []byte
	if n := base64.StdEncoding.DecodedLen(len(env)); n <= len(stack) {
		dst = stack[:n]
	} else {
		dst = make([]byte, n)
	}
	n, err := base64.StdEncoding.Decode(dst, []byte(env))
	if err != nil || n == 0 {
		return Principal{}
	}
	return principalOf(string(dst[:n]))
}

// userIDSpan is the byte span of field 2 in a marshalled auth response,
// -1 when absent or unparsable.
func userIDSpan(b []byte) (int, int) {
	off := 0
	for off < len(b) {
		num, typ, n := protowire.ConsumeTag(b[off:])
		if n < 0 {
			return -1, -1
		}
		off += n
		if num == 2 && typ == protowire.BytesType {
			v, m := protowire.ConsumeBytes(b[off:])
			if m < 0 {
				return -1, -1
			}
			start := off + (m - len(v))
			return start, start + len(v)
		}
		m := protowire.ConsumeFieldValue(num, typ, b[off:])
		if m < 0 {
			return -1, -1
		}
		off += m
	}
	return -1, -1
}

// capped is vals capped at its length, so an append copies.
func capped(vals []string) []string { return vals[:len(vals):len(vals)] }

// Values is k's values (read-only), nil when none.
func (m *Meta) Values(k Key) []string {
	if m == nil {
		return nil
	}
	return m.sys[k]
}

// First is k's first value and how many it has.
func (m *Meta) First(k Key) (string, int) {
	v := m.Values(k)
	if len(v) == 0 {
		return "", 0
	}
	return v[0], len(v)
}

// Last is k's last non-blank value, "" when none (the locale's reading).
func (m *Meta) Last(k Key) string {
	v := m.Values(k)
	for i := len(v) - 1; i >= 0; i-- {
		if strings.TrimSpace(v[i]) != "" {
			return v[i]
		}
	}
	return ""
}

// Principal is the call's verified principal (parsed once).
func (m *Meta) Principal() Principal {
	if m == nil {
		return Principal{}
	}
	return m.principal
}

// Scope is the first value of the scope name, and how many it has: none
// when the scope is absent or its first value is empty (an empty scope
// names nothing — [NamedAbsent]).
func (m *Meta) Scope(name string) (string, int) {
	if m == nil {
		return "", 0
	}
	v := m.scopes.get(name)
	if NamedAbsent(v) {
		return "", 0
	}
	return v[0], len(v)
}

// Label is the first value of the label name, and how many it has (none
// for an empty first value, as [Meta.Scope]).
func (m *Meta) Label(name string) (string, int) {
	if m == nil {
		return "", 0
	}
	v := m.labels.get(name)
	if NamedAbsent(v) {
		return "", 0
	}
	return v[0], len(v)
}

// NamedAbsent reports whether a scope's or a label's values name nothing:
// none, or an empty first value. Every reader has always read an empty
// first value as absent (principal.Scope, principal.Label, the storage
// guard through reqmeta); since report 01a280aa-0c94 the Meta does not
// keep such an entry at all — a trusted parse, a gateway stamp, a restored
// envelope and a relay drop it — so it never reaches the next tier, an
// event or a guard as present-but-empty.
func NamedAbsent(vals []string) bool { return len(vals) == 0 || vals[0] == "" }

// DataScopeRange is the range of rows the call's audience sees
// (x-w17-data-scope), the ONE reading every reader applies — principal.
// DataScope, reqmeta's DataScope and through it the generated storage
// guard: "" when the call carries none; the value when it carries exactly
// one known value ("owner", "org", "all"); otherwise — several values, an
// unknown or an empty one — "owner", the narrowest, never "no audience".
func (m *Meta) DataScopeRange() string {
	v := m.Values(DataScope)
	switch {
	case len(v) == 0:
		return ""
	case len(v) == 1:
		switch v[0] {
		case "owner", "org", "all":
			return v[0]
		}
	}
	return "owner"
}

// RangeScopes / RangeLabels call fn with every name and its first value,
// in the order written, until fn returns false.
func (m *Meta) RangeScopes(fn func(name, first string) bool) { m.rangeNamed(&m.scopes, fn) }

// RangeLabels: see RangeScopes.
func (m *Meta) RangeLabels(fn func(name, first string) bool) { m.rangeNamed(&m.labels, fn) }

func (m *Meta) rangeNamed(v *named, fn func(string, string) bool) {
	if m == nil {
		return
	}
	for i := 0; i < v.len(); i++ {
		e := v.at(i)
		if len(e.vals) == 0 {
			continue
		}
		if !fn(e.name, e.vals[0]) {
			return
		}
	}
}

// Custom is the custom key's values (read-only), nil when none.
func (m *Meta) Custom(key string) []string {
	if m == nil {
		return nil
	}
	if i, ok := declaredIndex(key); ok {
		if i < len(m.slots) {
			return m.slots[i]
		}
		return nil
	}
	return m.custom.get(key)
}

// RangeCustom calls fn with every custom key and its values, declared slots
// first, until fn returns false.
func (m *Meta) RangeCustom(fn func(key string, vals []string) bool) {
	if m == nil {
		return
	}
	for i, vals := range m.slots {
		if len(vals) > 0 && !fn(declaredName(i), vals) {
			return
		}
	}
	for i := 0; i < m.custom.len(); i++ {
		if e := m.custom.at(i); len(e.vals) > 0 && !fn(e.name, e.vals) {
			return
		}
	}
}

// Other is a key the wire carried that is neither system nor custom.
func (m *Meta) Other(key string) []string {
	if m == nil {
		return nil
	}
	return m.other.get(key)
}

// Empty reports whether m carries nothing.
func (m *Meta) Empty() bool {
	if m == nil {
		return true
	}
	for k := range m.sys {
		if len(m.sys[k]) > 0 {
			return false
		}
	}
	for _, s := range m.slots {
		if len(s) > 0 {
			return false
		}
	}
	return m.scopes.n == 0 && m.labels.n == 0 && m.custom.n == 0 && m.other.n == 0
}

// Lookup is the values m carries under the (lower-case) wire key, nil when
// none — whatever the key's class (system, scope, label, custom, other).
func (m *Meta) Lookup(key string) []string {
	if m == nil {
		return nil
	}
	if k, ok := KeyOf(key); ok {
		return m.sys[k]
	}
	if n, ok := strings.CutPrefix(key, ScopePrefix); ok && n != "" {
		return m.scopes.get(n)
	}
	if n, ok := strings.CutPrefix(key, LabelPrefix); ok && n != "" {
		return m.labels.get(n)
	}
	if v := m.Custom(key); v != nil {
		return v
	}
	return m.other.get(key)
}

// RangeWire calls fn with every wire key m carries and its values (READ-
// ONLY), until fn returns false.
func (m *Meta) RangeWire(fn func(key string, vals []string) bool) {
	if m == nil {
		return
	}
	for k := Key(0); k < numKeys; k++ {
		if v := m.sys[k]; len(v) > 0 && !fn(wireName[k], v) {
			return
		}
	}
	for _, v := range [...]*named{&m.scopes, &m.labels, &m.other} {
		for i := 0; i < v.n; i++ {
			if e := v.at(i); len(e.vals) > 0 && !fn(e.wire, e.vals) {
				return
			}
		}
	}
	stop := false
	m.RangeCustom(func(k string, vals []string) bool {
		stop = !fn(k, vals)
		return !stop
	})
}
