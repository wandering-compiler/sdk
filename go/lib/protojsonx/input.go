package protojsonx

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"unsafe"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// CheckInput refuses a JSON request body for desc that the w17 JSON input
// does not take. It is the strict half of every gateway's JSON decode (REST
// bodies and forms, WS frames, MCP tool arguments, the admin), run on what
// the client sent, before any rewrite:
//
//   - a key must be a field's proto name, a genuine oneof's own name (the
//     collapsed dialect), [DiscriminatorKey] inside a collapsed message arm,
//     or a rest_alias (aliasOf; nil on a surface without them). A field's
//     lowerCamel JSON name is a [*JSONNameError] naming the proto name; any
//     other key is an [*InputError] UNKNOWN_FIELD;
//   - an enum given as a string must be one of its value names exactly, or a
//     decimal int32 (what the generated clients send for a value their
//     build does not name); a JSON number is taken as it is;
//   - a collapsed oneof's value must be exactly one arm: a message arm by
//     its discriminator, a bare value by its JSON type (or, a string, by
//     naming an enum arm's value), an object without a discriminator only
//     as the oneof's one object-shaped arm;
//   - no key is given twice in one object, and no field twice under two
//     spellings (a rest_alias and its proto name, a collapsed oneof and its
//     arm).
//
// Map keys and the contents of google.protobuf.Struct, Value, ListValue and
// Any are data, checked only for a key given twice. JSON null is "absent"
// for every field.
//
// The body is read once, as a stream of tokens against the descriptor: no
// tree is built, and a body the rules take allocates nothing (keys and
// strings with escapes are decoded, a map or data object of more than 16
// keys gets a set, collapsed arms nested deep enough that their pre-reads
// would rescan the body get a table of where objects end). The first
// refusal in document order is returned. A body that is not JSON passes,
// whatever it holds, so that the decoder reports it; so does one that is
// not an object.
func CheckInput(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) error {
	return checkInput(raw, desc, aliasOf, false)
}

// CheckFormInput is [CheckInput] for an HTML form's POST turned into JSON,
// with one rule less: a key that names nothing is left for the decoder to
// drop instead of refused. A form comes from a page the project may not
// write — an OAuth provider's response_mode=form_post callback (Sign in
// with Apple posts id_token and user beside code and state; others add
// iss or session_state) — so its extra fields are not the caller's
// mistake. A lowerCamel key, an enum name that is no value and the rest
// are refused as in JSON.
func CheckFormInput(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) error {
	return checkInput(raw, desc, aliasOf, true)
}

func checkInput(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc, keepUnknown bool) error {
	if desc == nil {
		return nil
	}
	s := inputScan{buf: raw, aliasOf: aliasOf, keepUnknown: keepUnknown}
	s.ws()
	if s.peek() != '{' {
		return nil
	}
	s.message(desc, false)
	if s.err == nil {
		return nil
	}
	// A refusal stands only for a body that is JSON: the decoder's syntax
	// error is the better answer for one that is not.
	if !json.Valid(raw) {
		return nil
	}
	return s.err
}

// CheckDuplicateKeys refuses a JSON document that gives a key twice in any
// object (DUPLICATE_FIELD, as CheckInput does). It is for a body that is
// decoded into a Go map before CheckInput sees it — a rewrite hook, a
// tool's own arguments — where the map keeps the last value and the
// duplicate is gone by the time the strict check runs. A document that is
// not JSON passes, for the decoder to report.
func CheckDuplicateKeys(raw []byte) error {
	s := inputScan{buf: raw}
	s.ws()
	if s.pos >= len(s.buf) {
		return nil
	}
	s.data()
	if s.err == nil || !json.Valid(raw) {
		return nil
	}
	return s.err
}

// maxScanDepth is encoding/json's nesting limit: a body nested deeper is
// not JSON to the decoder either, so the walk stops there.
const maxScanDepth = 10000

type inputScan struct {
	buf     []byte
	pos     int
	depth   int
	aliasOf AliasFunc
	// keepUnknown: a key that names nothing is skipped (CheckFormInput).
	keepUnknown bool
	// err: the refusal. bad: the body broke off (not JSON). Either ends the
	// walk.
	err error
	bad bool
	// stepped counts the bytes skipValue has stepped through. Past a few times
	// the body (a collapsed arm nested in an arm, each pre-read for its
	// discriminator before it is walked) skipValue records where each
	// container it steps over ends (ends, by the offset of its opening
	// byte; opened, the containers it is inside) and steps over a recorded
	// one at once: the pre-reads stay linear in the body instead of
	// depth × size. Below that nothing is recorded, so a common body
	// allocates nothing.
	stepped int
	ends    map[int]int
	opened  []int
}

func (s *inputScan) done() bool { return s.err != nil || s.bad }

func (s *inputScan) peek() byte {
	if s.pos >= len(s.buf) {
		return 0
	}
	return s.buf[s.pos]
}

func (s *inputScan) ws() {
	for s.pos < len(s.buf) {
		switch s.buf[s.pos] {
		case ' ', '\t', '\n', '\r':
			s.pos++
		default:
			return
		}
	}
}

// open enters the container at pos ('{' or '['). It reports false for a
// broken body, and for an empty container (whose closing byte it consumed).
func (s *inputScan) open(closing byte) bool {
	s.depth++
	if s.depth > maxScanDepth {
		s.bad = true
		return false
	}
	s.pos++
	s.ws()
	if s.peek() == closing {
		s.pos++
		s.depth--
		return false
	}
	return true
}

// next consumes the separator after a member or element: true at ',' (one
// more follows), false at the closing byte or a broken body.
func (s *inputScan) next(closing byte) bool {
	s.ws()
	switch s.peek() {
	case ',':
		s.pos++
		s.ws()
		return true
	case closing:
		s.pos++
		s.depth--
		return false
	}
	s.bad = true
	return false
}

// colon consumes the ':' after a key.
func (s *inputScan) colon() bool {
	s.ws()
	if s.peek() != ':' {
		s.bad = true
		return false
	}
	s.pos++
	s.ws()
	return true
}

// fieldSet records the fields (by index) an object has given, and which of
// them came by their rest_alias: the duplicate check of a message object.
// Inline for up to 256 fields; a larger message gets a slice.
type fieldSet struct {
	small, smallAlias [4]uint64
	big, bigAlias     []uint64
}

func (f *fieldSet) words(n int) (seen, alias []uint64) {
	if n <= 256 {
		return f.small[:], f.smallAlias[:]
	}
	if f.big == nil {
		f.big, f.bigAlias = make([]uint64, (n+63)/64), make([]uint64, (n+63)/64)
	}
	return f.big, f.bigAlias
}

// message walks the object at pos as a desc. armDisc: the object is a
// collapsed oneof's message arm, so DiscriminatorKey is one of its keys.
func (s *inputScan) message(desc protoreflect.MessageDescriptor, armDisc bool) {
	if isDataWKT(desc) {
		s.data()
		return
	}
	if !s.open('}') {
		return
	}
	var seen fieldSet
	var oneofs uint64 // genuine oneofs given collapsed, by index (< 64)
	disc := false
	for {
		key, ok := s.str()
		if !ok || !s.colon() {
			return
		}
		s.member(desc, key, armDisc, &seen, &oneofs, &disc)
		if s.done() || !s.next('}') {
			return
		}
	}
}

// member checks one key of a desc object and walks its value.
func (s *inputScan) member(desc protoreflect.MessageDescriptor, key string, armDisc bool, seen *fieldSet, oneofs *uint64, disc *bool) {
	fields := desc.Fields()
	fd := fields.ByName(protoreflect.Name(key))
	viaAlias := false
	if fd == nil && s.aliasOf != nil {
		for i := 0; i < fields.Len(); i++ {
			if f := fields.Get(i); s.aliasOf(f) == key {
				fd, viaAlias = f, true
				break
			}
		}
	}
	if fd != nil {
		if s.given(desc, seen, fd, viaAlias, key) {
			return
		}
		s.fieldValue(fd, key)
		return
	}
	if od := desc.Oneofs().ByName(protoreflect.Name(key)); od != nil && !od.IsSynthetic() {
		if i := od.Index(); i < 64 {
			if *oneofs&(1<<i) != 0 {
				s.fail(CodeDuplicateField, key, nil, fmt.Sprintf("field %q given twice", key))
				return
			}
			*oneofs |= 1 << i
		}
		s.collapsedOneof(desc, od, key, seen)
		return
	}
	if armDisc && key == DiscriminatorKey {
		if *disc {
			s.fail(CodeDuplicateField, key, nil, fmt.Sprintf("field %q given twice", key))
			return
		}
		*disc = true
		s.data()
		return
	}
	if byJSON := fields.ByJSONName(key); byJSON != nil {
		s.err = &JSONNameError{Key: strings.Clone(key), Want: string(byJSON.Name())}
		return
	}
	all := desc.Oneofs()
	for i := 0; i < all.Len(); i++ {
		if od := all.Get(i); !od.IsSynthetic() && camelEquals(string(od.Name()), key) {
			s.err = &JSONNameError{Key: strings.Clone(key), Want: string(od.Name())}
			return
		}
	}
	if s.keepUnknown {
		s.data()
		return
	}
	s.fail(CodeUnknownField, key, nil, fmt.Sprintf("unknown field %q", key))
}

// given marks fd as given by key; a field given before is a duplicate.
func (s *inputScan) given(desc protoreflect.MessageDescriptor, set *fieldSet, fd protoreflect.FieldDescriptor, viaAlias bool, key string) bool {
	seen, alias := set.words(desc.Fields().Len())
	i := fd.Index()
	w, b := i/64, uint64(1)<<(i%64)
	if seen[w]&b == 0 {
		seen[w] |= b
		if viaAlias {
			alias[w] |= b
		}
		return false
	}
	name := string(fd.Name())
	if firstAlias := alias[w]&b != 0; firstAlias != viaAlias && s.aliasOf != nil {
		s.fail(CodeDuplicateField, name, nil, fmt.Sprintf("field %q given twice: as its rest_alias %q and its proto name %q", name, s.aliasOf(fd), name))
		return true
	}
	s.fail(CodeDuplicateField, name, nil, fmt.Sprintf("field %q given twice", key))
	return true
}

func (s *inputScan) fail(code, field string, params map[string]string, msg string) {
	s.err = &InputError{Code: code, Field: strings.Clone(field), Params: params, msg: msg}
}

// fieldValue walks a field's value: a list's elements, a map's values (its
// keys are data), or the one value.
func (s *inputScan) fieldValue(fd protoreflect.FieldDescriptor, key string) {
	switch {
	case fd.IsMap():
		if s.peek() != '{' {
			s.data()
			return
		}
		s.mapValues(fd.MapValue(), key)
	case fd.IsList():
		if s.peek() != '[' {
			s.data()
			return
		}
		if !s.open(']') {
			return
		}
		for {
			s.value(fd, key)
			if s.done() || !s.next(']') {
				return
			}
		}
	default:
		s.value(fd, key)
	}
}

// value walks one value of fd's kind: a message as its message, an enum
// string against its names, anything else as data (the decoder judges a
// scalar).
func (s *inputScan) value(fd protoreflect.FieldDescriptor, key string) {
	switch fd.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		if s.peek() == '{' {
			s.message(fd.Message(), false)
			return
		}
	case protoreflect.EnumKind:
		if s.peek() == '"' {
			v, ok := s.str()
			if ok && !enumStringOK(fd.Enum(), v) {
				s.fail(CodeInvalidValue, key, map[string]string{"enum": string(fd.Enum().FullName())},
					fmt.Sprintf("field %q: %q is not a value of %s", key, v, fd.Enum().FullName()))
			}
			return
		}
	}
	s.data()
}

// enumStringOK reports whether v is a string an enum field takes: one of its
// value names exactly, or a decimal int32.
func enumStringOK(ed protoreflect.EnumDescriptor, v string) bool {
	if ed.Values().ByName(protoreflect.Name(v)) != nil {
		return true
	}
	_, err := strconv.ParseInt(v, 10, 32)
	return err == nil
}

// mapValues walks a map object: its keys are data (checked for a key given
// twice), its values valFd's.
func (s *inputScan) mapValues(valFd protoreflect.FieldDescriptor, key string) {
	if !s.open('}') {
		return
	}
	var keys keySet
	for {
		k, ok := s.str()
		if !ok || !s.colon() {
			return
		}
		if !keys.add(k) {
			s.fail(CodeDuplicateField, key, map[string]string{"map_key": strings.Clone(k)}, fmt.Sprintf("field %q: map key %q given twice", key, k))
			return
		}
		s.value(valFd, key)
		if s.done() || !s.next('}') {
			return
		}
	}
}

// collapsedOneof walks a collapsed oneof's value and marks the arm it is
// (a flat key for the same arm is then a duplicate). JSON null is no arm,
// as protojson reads null for any field.
func (s *inputScan) collapsedOneof(desc protoreflect.MessageDescriptor, od protoreflect.OneofDescriptor, key string, seen *fieldSet) {
	flds := od.Fields()
	unresolved := func(why string) {
		s.fail(CodeInvalidValue, key, map[string]string{"oneof": string(od.Name())}, fmt.Sprintf("oneof %q: %s", key, why))
	}
	var arm protoreflect.FieldDescriptor
	switch c := s.peek(); {
	case c == 'n':
		s.data()
		return
	case c == '{':
		start := s.pos
		disc, has, isString := s.discriminator()
		if s.done() {
			return
		}
		end := s.pos
		if has {
			if !isString {
				unresolved(DiscriminatorKey + " is not a string")
				return
			}
			arm = flds.ByName(protoreflect.Name(disc))
			if arm == nil {
				if byJSON := flds.ByJSONName(disc); byJSON != nil {
					s.err = &JSONNameError{Key: strings.Clone(disc), Want: string(byJSON.Name())}
					return
				}
				unresolved(fmt.Sprintf("%s %q names no arm", DiscriminatorKey, disc))
				return
			}
			if arm.Message() == nil || !IsDiscriminatorArm(arm) {
				unresolved(fmt.Sprintf("arm %q is not a message", disc))
				return
			}
			if s.given(desc, seen, arm, false, string(arm.Name())) {
				return
			}
			s.pos = start
			s.message(arm.Message(), true)
			return
		}
		arm = objectArm(flds)
		if arm == nil {
			unresolved("an object without " + DiscriminatorKey + " is no arm")
			return
		}
		if isRangeArm(arm) {
			s.pos = start
			if !s.rangeShaped() {
				if !s.done() {
					s.pos = end
					unresolved(fmt.Sprintf("arm %q takes only start and end", arm.Name()))
				}
				return
			}
		}
		if s.given(desc, seen, arm, false, string(arm.Name())) {
			return
		}
		s.pos = start
		s.message(arm.Message(), false)
		return
	case c == '[':
		arm = objectArm(flds)
		if arm == nil || isRangeArm(arm) {
			unresolved("a list is no arm")
			return
		}
	case c == '"':
		start := s.pos
		v, ok := s.str()
		if !ok {
			return
		}
		if arm = enumArmNaming(flds, v); arm == nil {
			arm = bareArm(flds, "string")
		}
		if arm == nil {
			unresolved(fmt.Sprintf("no arm takes the string %q", v))
			return
		}
		s.pos = start
	case c == 't' || c == 'f':
		if arm = bareArm(flds, "boolean"); arm == nil {
			unresolved("no arm takes a boolean")
			return
		}
	case c == '-' || (c >= '0' && c <= '9'):
		if arm = bareArm(flds, "number"); arm == nil {
			unresolved("no arm takes a number")
			return
		}
	default:
		s.data() // not JSON: the decoder reports it
		return
	}
	if s.given(desc, seen, arm, false, string(arm.Name())) {
		return
	}
	s.data()
}

// bareArm is the first arm whose bare value is a JSON kind (resolveArm's
// by-primitive match).
func bareArm(flds protoreflect.FieldDescriptors, kind string) protoreflect.FieldDescriptor {
	for j := 0; j < flds.Len(); j++ {
		if fd := flds.Get(j); scalarJSONKind(fd) == kind {
			return fd
		}
	}
	return nil
}

// objectArm is the oneof's one object-shaped WKT arm, nil when it has none
// or more than one (resolveArm's object branch).
func objectArm(flds protoreflect.FieldDescriptors) protoreflect.FieldDescriptor {
	var arm protoreflect.FieldDescriptor
	for j := 0; j < flds.Len(); j++ {
		if fd := flds.Get(j); isObjectWKTArm(fd) {
			if arm != nil {
				return nil
			}
			arm = fd
		}
	}
	return arm
}

// discriminator reads the object at pos for its DiscriminatorKey, leaving
// pos past the object: the last value given (a second is refused by the
// walk that follows), whether one was, and whether it is a string.
func (s *inputScan) discriminator() (disc string, has, isString bool) {
	if !s.open('}') {
		return "", false, false
	}
	for {
		key, ok := s.str()
		if !ok || !s.colon() {
			return "", false, false
		}
		if key == DiscriminatorKey {
			has = true
			if s.peek() == '"' {
				disc, isString = s.str()
			} else {
				disc, isString = "", false
				s.skipValue()
			}
		} else {
			s.skipValue()
		}
		if s.bad {
			return "", false, false
		}
		if !s.next('}') {
			return disc, has, isString && !s.bad
		}
	}
}

// rangeShaped reads the object at pos and reports whether its keys are all
// "start" or "end" (a w17.time range), leaving pos past it.
func (s *inputScan) rangeShaped() bool {
	if !s.open('}') {
		return !s.bad
	}
	shaped := true
	for {
		key, ok := s.str()
		if !ok || !s.colon() {
			return false
		}
		if key != "start" && key != "end" {
			shaped = false
		}
		s.skipValue()
		if s.bad || !s.next('}') {
			return shaped && !s.bad
		}
	}
}

// data walks a value whose keys are not fields — a map value of a scalar
// kind, a Struct, a scalar — refusing only an object key given twice.
func (s *inputScan) data() {
	switch s.peek() {
	case '{':
		if !s.open('}') {
			return
		}
		var keys keySet
		for {
			k, ok := s.str()
			if !ok || !s.colon() {
				return
			}
			if !keys.add(k) {
				s.fail(CodeDuplicateField, k, nil, fmt.Sprintf("field %q given twice", k))
				return
			}
			s.data()
			if s.done() || !s.next('}') {
				return
			}
		}
	case '[':
		if !s.open(']') {
			return
		}
		for {
			s.data()
			if s.done() || !s.next(']') {
				return
			}
		}
	case '"':
		s.skipString()
	default:
		s.skipScalar()
	}
}

// skipValue steps over the value at pos without looking inside it (the
// pre-reads of discriminator and rangeShaped; the walk that follows checks
// it). Brackets are counted, strings stepped over.
func (s *inputScan) skipValue() {
	if s.ends == nil && s.stepped > 4*len(s.buf)+4096 {
		s.ends = map[int]int{}
	}
	start, jumped := s.pos, 0
	defer func() { s.stepped += s.pos - start - jumped }()
	depth := 0
	s.opened = s.opened[:0]
	for s.pos < len(s.buf) {
		switch s.buf[s.pos] {
		case '"':
			if !s.skipString() {
				return
			}
			if depth == 0 {
				return
			}
		case '{', '[':
			if end, ok := s.ends[s.pos]; ok {
				jumped += end - s.pos
				s.pos = end
				if depth == 0 {
					return
				}
				continue
			}
			if s.ends != nil {
				s.opened = append(s.opened, s.pos)
			}
			depth++
			s.pos++
		case '}', ']':
			if depth == 0 {
				return
			}
			depth--
			s.pos++
			if s.ends != nil && len(s.opened) > 0 {
				s.ends[s.opened[len(s.opened)-1]] = s.pos
				s.opened = s.opened[:len(s.opened)-1]
			}
			if depth == 0 {
				return
			}
		default:
			if depth == 0 {
				s.skipScalar()
				return
			}
			s.pos++
		}
	}
	if depth > 0 {
		s.bad = true
	}
}

// skipScalar steps over a number or literal: up to the next delimiter. A
// malformed one is the decoder's to report.
func (s *inputScan) skipScalar() {
	start := s.pos
	for s.pos < len(s.buf) {
		switch s.buf[s.pos] {
		case ',', '}', ']', ' ', '\t', '\n', '\r', ':', '"', '{', '[':
			if s.pos == start {
				s.bad = true
			}
			return
		}
		s.pos++
	}
	if s.pos == start {
		s.bad = true
	}
}

// str reads the JSON string at pos. A plain-ASCII string with no escape
// comes back as a view of the body — it is compared and looked up, and
// cloned before it is kept — and anything else is decoded as encoding/json
// would.
func (s *inputScan) str() (string, bool) {
	if s.peek() != '"' {
		s.bad = true
		return "", false
	}
	start := s.pos + 1
	plain := true
	i := start
	for ; i < len(s.buf); i++ {
		c := s.buf[i]
		if c == '"' {
			break
		}
		if c == '\\' {
			plain = false
			i++
			continue
		}
		if c < 0x20 {
			s.bad = true
			return "", false
		}
		if c >= 0x80 {
			plain = false
		}
	}
	if i >= len(s.buf) {
		s.bad = true
		return "", false
	}
	s.pos = i + 1
	if plain {
		if i == start {
			return "", true
		}
		return unsafe.String(&s.buf[start], i-start), true //nolint:gosec // G103: a view of the body for lookups only; cloned before it is kept
	}
	var out string
	if err := json.Unmarshal(s.buf[start-1:i+1], &out); err != nil {
		s.bad = true
		return "", false
	}
	return out, true
}

// skipString steps over the JSON string at pos.
func (s *inputScan) skipString() bool {
	if s.peek() != '"' {
		s.bad = true
		return false
	}
	for i := s.pos + 1; i < len(s.buf); i++ {
		switch s.buf[i] {
		case '"':
			s.pos = i + 1
			return true
		case '\\':
			i++
		}
	}
	s.bad = true
	return false
}

// keySet is the keys one map or data object has given: inline for 16, a set
// past that.
type keySet struct {
	small [16]string
	n     int
	big   map[string]struct{}
}

func (k *keySet) add(key string) bool {
	if k.big != nil {
		if _, dup := k.big[key]; dup {
			return false
		}
		k.big[strings.Clone(key)] = struct{}{}
		return true
	}
	for _, have := range k.small[:k.n] {
		if have == key {
			return false
		}
	}
	if k.n < len(k.small) {
		k.small[k.n] = key
		k.n++
		return true
	}
	k.big = make(map[string]struct{}, 2*len(k.small))
	for _, have := range k.small {
		k.big[strings.Clone(have)] = struct{}{}
	}
	k.big[strings.Clone(key)] = struct{}{}
	return true
}

// isDataWKT reports whether desc is a well-known type with a JSON form of
// its own: a scalar (Timestamp, Duration, FieldMask, the wrappers) or free
// data (Struct, Value, ListValue, Any). Any other google.protobuf message —
// Empty, the descriptor messages — is an object of its fields like any.
func isDataWKT(desc protoreflect.MessageDescriptor) bool {
	switch desc.FullName() {
	case "google.protobuf.Any", "google.protobuf.Struct", "google.protobuf.Value", "google.protobuf.ListValue",
		"google.protobuf.Timestamp", "google.protobuf.Duration", "google.protobuf.FieldMask",
		"google.protobuf.BoolValue", "google.protobuf.BytesValue", "google.protobuf.StringValue",
		"google.protobuf.DoubleValue", "google.protobuf.FloatValue",
		"google.protobuf.Int32Value", "google.protobuf.Int64Value",
		"google.protobuf.UInt32Value", "google.protobuf.UInt64Value":
		return true
	}
	return false
}

// camelEquals reports whether key is snakeToCamel(name), without building
// it.
func camelEquals(name, key string) bool {
	j := 0
	up := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c == '_' {
			up = true
			continue
		}
		if up && c >= 'a' && c <= 'z' {
			c -= 'a' - 'A'
		}
		up = false
		if j >= len(key) || key[j] != c {
			return false
		}
		j++
	}
	return j == len(key)
}
