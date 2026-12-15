package restgw

import (
	"encoding/base64"
	"errors"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
	"unsafe"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// Generated JSON unmarshalers: the request-side counterpart of the
// generated marshalers (jsoncodec.go). A generated per-message
// JSONUnmarshalFunc reads a request body straight into the message — no
// oneof expansion, alias restore or enum coercion rewrite, no protojson, no
// reflection — allocating only what the message keeps: a string per string
// field, the bytes of a bytes field, a slice per repeated field, a struct per
// nested message.
//
// It is a FAST PATH, never a second dialect. [UnmarshalProto] calls it only
// after the strict input check (protojsonx.CheckInput) has taken the body,
// and only for a JSON body (not an HTML form). Whatever the generated code
// is not certain to decode exactly as the reflective path would — a syntax
// error, a value of the wrong type, an escape in a key, an integer written
// with a fraction or an exponent, an enum string that is no canonical
// number, invalid UTF-8, two arms of one oneof, … — makes it decline, and
// the reflective path decodes the body from the start, with the error (or
// the result) it always gave. So a request the reflective path refuses is
// refused with the same error, and one it takes decodes to the same message
// (proto.Equal) whichever path served it; the platform's differential test
// (internal/jctest) holds the two to that. A message the generator cannot
// fully handle is simply not registered.
//
// Registration happens from generated init() functions, single-threaded,
// so the registry needs no lock; after init it is read-only.

// JSONUnmarshalFunc decodes data — a JSON body the strict input check has
// taken — into m, which the caller has reset. Any error declines: the
// caller resets m and decodes reflectively. The concrete generated function
// type-asserts m to its message type.
type JSONUnmarshalFunc func(data []byte, m proto.Message) error

var jsonUnmarshalers = map[protoreflect.FullName]JSONUnmarshalFunc{}

// RegisterJSONUnmarshaler records the generated unmarshaler for a message
// type. Called only from generated init() (single-threaded) — no lock.
func RegisterJSONUnmarshaler(name protoreflect.FullName, fn JSONUnmarshalFunc) {
	jsonUnmarshalers[name] = fn
}

// lookupJSONUnmarshaler returns the registered unmarshaler for desc, or nil
// — also when the reflective decoder's options are not the dialect's (the
// generated code bakes them in) or desc's tree is not all proto3 (whose
// decode never checks required fields).
func lookupJSONUnmarshaler(desc protoreflect.MessageDescriptor) JSONUnmarshalFunc {
	if desc == nil || len(jsonUnmarshalers) == 0 {
		return nil
	}
	fn := jsonUnmarshalers[desc.FullName()]
	if fn == nil {
		return nil
	}
	if u := Unmarshaller; u.AllowPartial || !u.DiscardUnknown || u.Resolver != nil || u.RecursionLimit != 0 {
		return nil
	}
	if !allProto3(desc) {
		return nil
	}
	return fn
}

var proto3Cache sync.Map // protoreflect.MessageDescriptor → bool

// allProto3 reports whether desc and every message reachable from it are
// declared in proto3 files.
func allProto3(desc protoreflect.MessageDescriptor) bool {
	if v, ok := proto3Cache.Load(desc); ok {
		return v.(bool)
	}
	ok := walkProto3(desc, map[protoreflect.MessageDescriptor]bool{})
	proto3Cache.Store(desc, ok)
	return ok
}

func walkProto3(desc protoreflect.MessageDescriptor, seen map[protoreflect.MessageDescriptor]bool) bool {
	if seen[desc] {
		return true
	}
	seen[desc] = true
	if f := desc.ParentFile(); f == nil || f.Syntax() != protoreflect.Proto3 {
		return false
	}
	fields := desc.Fields()
	for i := 0; i < fields.Len(); i++ {
		if m := fields.Get(i).Message(); m != nil && !walkProto3(m, seen) {
			return false
		}
	}
	return true
}

// errJSONDecline is the one error a generated unmarshaler returns: the
// fast path declines and the reflective path answers.
var errJSONDecline = errors.New("restgw: the generated JSON unmarshaler declined; decoded reflectively")

// maxFastDepth bounds the nesting the fast path walks; deeper bodies are
// the reflective decoder's (it has its own limit and error).
const maxFastDepth = 100

// JSONDecoder is the scanner a generated unmarshaler reads a body with.
// Its methods read one value each and assume the generated code calls them
// where the JSON grammar puts that value; any surprise marks the decoder
// failed, after which every method is a no-op returning a zero value, and
// the generated code returns [JSONDecoder.End]'s error. Not for use outside
// generated code.
type JSONDecoder struct {
	buf   []byte
	pos   int
	depth int
	// first: an object or array was just opened and its first member is
	// next (no comma before it).
	first bool
	bad   bool
	key   string // the current object key: a view of buf
	// scanned: the bytes every Discriminator pre-read so far has stepped
	// over, held under maxDiscriminatorScan times the body.
	scanned int
}

// NewJSONDecoder starts a decoder on data.
func NewJSONDecoder(data []byte) JSONDecoder { return JSONDecoder{buf: data} }

// Fail marks the decoder failed (the generated code met a key or a value
// it does not take).
func (d *JSONDecoder) Fail() { d.bad = true }

// Failed reports whether the decoder has failed.
func (d *JSONDecoder) Failed() bool { return d.bad }

// End finishes the decode: nil when every value was read and only
// whitespace follows the top-level object, the decline error otherwise.
func (d *JSONDecoder) End() error {
	if d.bad {
		return errJSONDecline
	}
	d.ws()
	if d.pos != len(d.buf) || d.depth != 0 {
		d.bad = true
		return errJSONDecline
	}
	return nil
}

func (d *JSONDecoder) ws() {
	for d.pos < len(d.buf) {
		switch d.buf[d.pos] {
		case ' ', '\t', '\n', '\r':
			d.pos++
		default:
			return
		}
	}
}

// Peek is the first byte of the next value (0 at the end or once failed).
func (d *JSONDecoder) Peek() byte {
	if d.bad {
		return 0
	}
	d.ws()
	if d.pos >= len(d.buf) {
		return 0
	}
	return d.buf[d.pos]
}

func (d *JSONDecoder) enter() bool {
	d.depth++
	if d.depth > maxFastDepth {
		d.bad = true
		return false
	}
	return true
}

// ObjectStart opens the object that must come next. It reports false for an
// empty object (consumed whole) and once failed; true when a member follows,
// to be read with NextKey or NextMapKey.
func (d *JSONDecoder) ObjectStart() bool { return d.open('{', '}') }

// ArrayStart opens the array that must come next: false for an empty one
// (consumed whole) and once failed; true when an element follows (ArrayNext).
func (d *JSONDecoder) ArrayStart() bool { return d.open('[', ']') }

func (d *JSONDecoder) open(o, c byte) bool {
	if d.Peek() != o || !d.enter() {
		d.bad = true
		return false
	}
	d.pos++
	d.ws()
	if d.pos < len(d.buf) && d.buf[d.pos] == c {
		d.pos++
		d.depth--
		return false
	}
	d.first = true
	return true
}

// next consumes what separates a member from the one before: nothing for
// the first, a comma otherwise. False at the closing byte (consumed) or once
// failed.
func (d *JSONDecoder) next(c byte) bool {
	if d.bad {
		return false
	}
	if d.first {
		d.first = false
		return true
	}
	d.ws()
	if d.pos < len(d.buf) {
		switch d.buf[d.pos] {
		case ',':
			d.pos++
			d.ws()
			return true
		case c:
			d.pos++
			d.depth--
			return false
		}
	}
	d.bad = true
	return false
}

// ArrayNext reports whether another element follows (and is next to read).
func (d *JSONDecoder) ArrayNext() bool { return d.next(']') }

// NextKey reads the next key of a message object and its colon: false at the
// closing brace and once failed. The key ([JSONDecoder.Key]) must be written
// without escapes — the field names and aliases a case compares it with
// have none, and a key that spells one through an escape is declined.
func (d *JSONDecoder) NextKey() bool {
	if !d.next('}') {
		return false
	}
	k, ok := d.plainString()
	if !ok || !d.colon() {
		d.bad = true
		return false
	}
	d.key = k
	return true
}

// NextMapKey is NextKey for a map object: its key is data, unescaped and
// checked as a string value is ([JSONDecoder.Key]; [JSONDecoder.MapKeyString]
// copies it).
func (d *JSONDecoder) NextMapKey() bool {
	if !d.next('}') {
		return false
	}
	k, ok := d.stringView()
	if !ok || !d.colon() {
		d.bad = true
		return false
	}
	d.key = k
	return true
}

// Key is the key NextKey or NextMapKey read: a view of the body, valid for
// comparisons and lookups.
func (d *JSONDecoder) Key() string { return d.key }

func (d *JSONDecoder) colon() bool {
	d.ws()
	if d.pos >= len(d.buf) || d.buf[d.pos] != ':' {
		return false
	}
	d.pos++
	return true
}

// Null consumes a JSON null if one is next and reports whether it did.
func (d *JSONDecoder) Null() bool {
	if d.Peek() != 'n' {
		return false
	}
	if !d.literal("null") {
		d.bad = true
		return false
	}
	return true
}

func (d *JSONDecoder) literal(s string) bool {
	if len(d.buf)-d.pos < len(s) || string(d.buf[d.pos:d.pos+len(s)]) != s {
		return false
	}
	d.pos += len(s)
	return true
}

// plainString reads the string that must come next when it has no escape
// and is valid UTF-8, as a view of the body; false otherwise (nothing is
// marked failed and the position is unspecified).
func (d *JSONDecoder) plainString() (string, bool) {
	if d.Peek() != '"' {
		return "", false
	}
	start := d.pos + 1
	ascii := true
	for i := start; i < len(d.buf); i++ {
		c := d.buf[i]
		switch {
		case c == '"':
			d.pos = i + 1
			b := d.buf[start:i]
			if !ascii && !utf8.Valid(b) {
				return "", false
			}
			return bview(b), true
		case c == '\\' || c < 0x20:
			return "", false
		case c >= utf8.RuneSelf:
			ascii = false
		}
	}
	return "", false
}

// stringView reads the string that must come next, unescaped, as a view: of
// the body when it has no escape, of a new array when it does. False for a
// string protojson would not take (a control character, invalid UTF-8, a
// bad escape) — and for a \u escape of a surrogate, which is declined
// rather than reproduced.
func (d *JSONDecoder) stringView() (string, bool) {
	start := d.pos
	if s, ok := d.plainString(); ok {
		return s, true
	}
	d.pos = start
	if d.Peek() != '"' {
		return "", false
	}
	i := d.pos + 1
	out := make([]byte, 0, 16)
	for i < len(d.buf) {
		c := d.buf[i]
		switch {
		case c == '"':
			d.pos = i + 1
			return bview(out), true
		case c < 0x20:
			return "", false
		case c >= utf8.RuneSelf:
			r, n := utf8.DecodeRune(d.buf[i:])
			if r == utf8.RuneError && n == 1 {
				return "", false
			}
			out = append(out, d.buf[i:i+n]...)
			i += n
			continue
		case c != '\\':
			out = append(out, c)
			i++
			continue
		}
		if i+1 >= len(d.buf) {
			return "", false
		}
		switch e := d.buf[i+1]; e {
		case '"', '\\', '/':
			out = append(out, e)
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+6 > len(d.buf) {
				return "", false
			}
			v, err := strconv.ParseUint(bview(d.buf[i+2:i+6]), 16, 16)
			if err != nil || (v >= 0xD800 && v <= 0xDFFF) {
				return "", false
			}
			out = utf8.AppendRune(out, rune(v))
			i += 6
			continue
		default:
			return "", false
		}
		i += 2
	}
	return "", false
}

// bview is a string view of b (no copy): b is never written after.
func bview(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b)) //nolint:gosec // G103: a view of an array nothing writes again
}

// String reads a string value (copied).
func (d *JSONDecoder) String() string {
	if d.bad {
		return ""
	}
	s, ok := d.stringView()
	if !ok {
		d.bad = true
		return ""
	}
	return strings.Clone(s)
}

// MapKeyString is the current map key, copied.
func (d *JSONDecoder) MapKeyString() string { return strings.Clone(d.key) }

// MapKeyInt32 … MapKeyBool parse the current map key as protojson does
// (strconv in base 10; "true" / "false").
func (d *JSONDecoder) MapKeyInt32() int32 {
	n, err := strconv.ParseInt(d.key, 10, 32)
	if err != nil {
		d.bad = true
	}
	return int32(n)
}

func (d *JSONDecoder) MapKeyInt64() int64 {
	n, err := strconv.ParseInt(d.key, 10, 64)
	if err != nil {
		d.bad = true
	}
	return n
}

func (d *JSONDecoder) MapKeyUint32() uint32 {
	n, err := strconv.ParseUint(d.key, 10, 32)
	if err != nil {
		d.bad = true
	}
	return uint32(n)
}

func (d *JSONDecoder) MapKeyUint64() uint64 {
	n, err := strconv.ParseUint(d.key, 10, 64)
	if err != nil {
		d.bad = true
	}
	return n
}

func (d *JSONDecoder) MapKeyBool() bool {
	switch d.key {
	case "true":
		return true
	case "false":
		return false
	}
	d.bad = true
	return false
}

// Bool reads true or false.
func (d *JSONDecoder) Bool() bool {
	switch d.Peek() {
	case 't':
		if d.literal("true") {
			return true
		}
	case 'f':
		if d.literal("false") {
			return false
		}
	}
	d.bad = true
	return false
}

// number reads a JSON number, strictly to the grammar, and reports whether
// it is a plain integer (no fraction, no exponent).
func (d *JSONDecoder) number() (raw string, plain bool) {
	if d.Peek() == 0 {
		d.bad = true
		return "", false
	}
	n, plain := numberLen(d.buf[d.pos:])
	if n == 0 {
		d.bad = true
		return "", false
	}
	raw = bview(d.buf[d.pos : d.pos+n])
	d.pos += n
	return raw, plain
}

// numberLen is the length of the JSON number at the start of b (0 when
// there is none) and whether it is a plain integer.
func numberLen(b []byte) (int, bool) {
	i := 0
	if i < len(b) && b[i] == '-' {
		i++
	}
	switch {
	case i < len(b) && b[i] == '0':
		i++
	case i < len(b) && b[i] >= '1' && b[i] <= '9':
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
	default:
		return 0, false
	}
	plain := true
	if i < len(b) && b[i] == '.' {
		plain = false
		i++
		j := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == j {
			return 0, false
		}
	}
	if i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		plain = false
		i++
		if i < len(b) && (b[i] == '+' || b[i] == '-') {
			i++
		}
		j := i
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			i++
		}
		if i == j {
			return 0, false
		}
	}
	return i, plain
}

// isPlainInt reports whether s is, whole, a JSON number without fraction or
// exponent.
func isPlainInt(s string) bool {
	if s == "" {
		return false
	}
	n, plain := numberLen(unsafe.Slice(unsafe.StringData(s), len(s))) //nolint:gosec // G103: read only
	return plain && n == len(s)
}

// intText is the decimal text of an integer value: a plain JSON number, or
// a string holding exactly one. Anything else (a fraction or an exponent,
// which protojson normalises, spaces, a sign protojson refuses) declines.
func (d *JSONDecoder) intText() string {
	if d.Peek() == '"' {
		s, ok := d.stringView()
		if !ok || !isPlainInt(s) {
			d.bad = true
			return ""
		}
		return s
	}
	raw, plain := d.number()
	if !plain {
		d.bad = true
		return ""
	}
	return raw
}

func (d *JSONDecoder) Int32() int32 {
	if d.bad {
		return 0
	}
	n, err := strconv.ParseInt(d.intText(), 10, 32)
	if err != nil {
		d.bad = true
	}
	return int32(n)
}

func (d *JSONDecoder) Int64() int64 {
	if d.bad {
		return 0
	}
	n, err := strconv.ParseInt(d.intText(), 10, 64)
	if err != nil {
		d.bad = true
	}
	return n
}

func (d *JSONDecoder) Uint32() uint32 {
	if d.bad {
		return 0
	}
	s := d.intText()
	if strings.HasPrefix(s, "-") {
		d.bad = true // "-0": protojson's own reading, not reproduced
		return 0
	}
	n, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		d.bad = true
	}
	return uint32(n)
}

func (d *JSONDecoder) Uint64() uint64 {
	if d.bad {
		return 0
	}
	s := d.intText()
	if strings.HasPrefix(s, "-") {
		d.bad = true
		return 0
	}
	n, err := strconv.ParseUint(s, 10, 64)
	if err != nil {
		d.bad = true
	}
	return n
}

func (d *JSONDecoder) float(bitSize int) float64 {
	if d.bad {
		return 0
	}
	var s string
	if d.Peek() == '"' {
		v, ok := d.stringView()
		if !ok {
			d.bad = true
			return 0
		}
		switch v {
		case "NaN":
			return math.NaN()
		case "Infinity":
			return math.Inf(1)
		case "-Infinity":
			return math.Inf(-1)
		}
		if n, _ := numberLen(unsafe.Slice(unsafe.StringData(v), len(v))); n == 0 || n != len(v) { //nolint:gosec // G103: read only
			d.bad = true
			return 0
		}
		s = v
	} else {
		s, _ = d.number()
		if d.bad {
			return 0
		}
	}
	f, err := strconv.ParseFloat(s, bitSize)
	if err != nil {
		d.bad = true
	}
	return f
}

func (d *JSONDecoder) Float32() float32 { return float32(d.float(32)) }
func (d *JSONDecoder) Float64() float64 { return d.float(64) }

// Bytes reads base64 as protojson does: standard or URL alphabet (URL when
// '-' or '_' appears), padded or not (not when the length is no multiple of
// four). Never nil: an empty string is an empty value, as protojson keeps it
// in a proto3 optional field, a oneof arm, a list or a map ([ImplicitBytes]
// is the singular field without presence).
func (d *JSONDecoder) Bytes() []byte {
	if d.bad {
		return nil
	}
	s, ok := d.stringView()
	if !ok {
		d.bad = true
		return nil
	}
	enc := base64.StdEncoding
	if strings.ContainsAny(s, "-_") {
		enc = base64.URLEncoding
	}
	if len(s)%4 != 0 {
		enc = enc.WithPadding(base64.NoPadding)
	}
	out := make([]byte, enc.DecodedLen(len(s)))
	n, err := enc.Decode(out, unsafe.Slice(unsafe.StringData(s), len(s))) //nolint:gosec // G103: read only
	if err != nil {
		d.bad = true
		return nil
	}
	return out[:n]
}

// ImplicitBytes is Bytes for a singular bytes field without presence and
// for a BytesValue's value: nil for an empty value, as protojson leaves
// such a field (its setter drops an empty slice; proto.Equal cannot tell,
// a caller testing for nil can).
func (d *JSONDecoder) ImplicitBytes() []byte {
	if b := d.Bytes(); len(b) > 0 {
		return b
	}
	return nil
}

// Enum reads an enum value: its number, the name of one of ed's values, or a
// string holding a canonical decimal int32 (the reflective path's numeric-
// string coercion). Any other string declines.
func (d *JSONDecoder) Enum(ed protoreflect.EnumDescriptor) int32 {
	if d.bad {
		return 0
	}
	if d.Peek() == '"' {
		s, ok := d.stringView()
		if !ok {
			d.bad = true
			return 0
		}
		if v := ed.Values().ByName(protoreflect.Name(s)); v != nil {
			return int32(v.Number())
		}
		if !isPlainInt(s) {
			d.bad = true
			return 0
		}
		n, err := strconv.ParseInt(s, 10, 32)
		if err != nil {
			d.bad = true
		}
		return int32(n)
	}
	raw, plain := d.number()
	if !plain {
		d.bad = true
		return 0
	}
	n, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		d.bad = true
	}
	return int32(n)
}

// PeekString is the string value that comes next, unescaped, without
// consuming it (false when no string protojson takes is next). A collapsed
// oneof reads it to find the enum arm a value name belongs to.
func (d *JSONDecoder) PeekString() (string, bool) {
	if d.bad {
		return "", false
	}
	start := d.pos
	s, ok := d.stringView()
	d.pos = start
	return s, ok
}

// maxDiscriminatorScan bounds the Discriminator pre-reads of one body
// together: they step over at most this many times the body's length. Each
// pre-read steps over the arm object up to its discriminator, and an arm
// nested in an arm is stepped over again by its own pre-read, so without a
// bound a body of arms nested d deep costs d times its length. A body that
// would need more is declined (the reflective path answers it), which keeps
// the fast path linear in the body. Four is room for the arms a client
// writes — w17_discriminator often comes last (encoding/json sorts it
// there), so each level of nesting costs about the arm's size once more.
const maxDiscriminatorScan = 4

// Discriminator is the w17_discriminator of the object that comes next,
// without consuming it: the value of that key when it is a plain string
// (false when it is missing, or not one, or the object is not JSON, or the
// pre-reads of the body went past maxDiscriminatorScan — the generated code
// then declines).
//
// It reads the object's keys up to the discriminator and steps over their
// values without reading them (skipRaw): it allocates nothing, and what it
// steps over is read, and checked, by the decode that follows.
func (d *JSONDecoder) Discriminator() (string, bool) {
	if d.bad {
		return "", false
	}
	start, depth := d.pos, d.depth
	budget := maxDiscriminatorScan*len(d.buf) - d.scanned
	disc, found := "", false
	if d.ObjectStart() {
		for d.NextKey() {
			if d.key == DiscriminatorKey {
				disc, found = d.plainString()
				break
			}
			d.skipRaw()
			if d.pos-start > budget {
				break
			}
		}
	}
	d.scanned += d.pos - start
	ok := found && !d.bad && d.pos-start <= budget
	d.pos, d.depth, d.bad, d.first = start, depth, false, false
	if !ok {
		return "", false
	}
	return disc, true
}

// skipRaw steps over the value that comes next without reading it: a
// string to its closing quote, an object or an array to its matching
// close, anything else to the delimiter after it. It allocates nothing and
// checks nothing (Discriminator's pre-read: the decode that follows reads
// every value it steps over); an unterminated string or nesting fails the
// decoder.
func (d *JSONDecoder) skipRaw() {
	if d.Peek() == 0 {
		d.bad = true
		return
	}
	nest := 0
	for i := d.pos; i < len(d.buf); i++ {
		switch d.buf[i] {
		case '"':
			j := i + 1
			for j < len(d.buf) && d.buf[j] != '"' {
				if d.buf[j] == '\\' {
					j++
				}
				j++
			}
			if j >= len(d.buf) {
				d.bad = true
				return
			}
			i = j
			if nest == 0 {
				d.pos = i + 1
				return
			}
		case '{', '[':
			nest++
		case '}', ']':
			if nest == 0 {
				d.pos = i
				return
			}
			nest--
			if nest == 0 {
				d.pos = i + 1
				return
			}
		case ',', ':', ' ', '\t', '\n', '\r':
			if nest == 0 {
				d.pos = i
				return
			}
		}
	}
	if nest != 0 {
		d.bad = true
		return
	}
	d.pos = len(d.buf)
}

// SkipValue steps over the value that comes next, checking it is JSON as
// protojson would (strings unescaped and checked, numbers to the grammar).
func (d *JSONDecoder) SkipValue() {
	switch d.Peek() {
	case '{':
		if d.ObjectStart() {
			for d.NextMapKey() {
				d.SkipValue()
			}
		}
	case '[':
		if d.ArrayStart() {
			for d.ArrayNext() {
				d.SkipValue()
			}
		}
	case '"':
		if _, ok := d.stringView(); !ok {
			d.bad = true
		}
	case 't', 'f':
		d.Bool()
	case 'n':
		d.Null()
	default:
		d.number()
	}
}

// ---- well-known types ----

const (
	maxTimestampSeconds  = 253402300799
	minTimestampSeconds  = -62135596800
	maxSecondsInDuration = 315576000000
)

// Timestamp reads an RFC 3339 string exactly as protojson does
// (time.RFC3339Nano, the protobuf range, at most nine fractional digits).
func (d *JSONDecoder) Timestamp() *timestamppb.Timestamp {
	if d.bad {
		return nil
	}
	s, ok := d.stringView()
	if !ok {
		d.bad = true
		return nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		d.bad = true
		return nil
	}
	secs := t.Unix()
	if secs < minTimestampSeconds || secs > maxTimestampSeconds {
		d.bad = true
		return nil
	}
	i := strings.LastIndexByte(s, '.')
	j := strings.LastIndexAny(s, "Z-+")
	if i >= 0 && j >= i && j-i > len(".999999999") {
		d.bad = true
		return nil
	}
	return &timestamppb.Timestamp{Seconds: secs, Nanos: int32(t.Nanosecond())} //nolint:gosec // G115: < 1e9
}

// Duration reads a "<seconds>[.<fraction>]s" string exactly as protojson
// does.
func (d *JSONDecoder) Duration() *durationpb.Duration {
	if d.bad {
		return nil
	}
	s, ok := d.stringView()
	if !ok {
		d.bad = true
		return nil
	}
	secs, nanos, ok := parseJSONDuration(s)
	if !ok || secs < -maxSecondsInDuration || secs > maxSecondsInDuration {
		d.bad = true
		return nil
	}
	return &durationpb.Duration{Seconds: secs, Nanos: nanos}
}

// parseJSONDuration is protojson's parseDuration over a string.
func parseJSONDuration(b string) (int64, int32, bool) {
	size := len(b)
	if size < 2 || b[size-1] != 's' {
		return 0, 0, false
	}
	b = b[:size-1]
	neg := false
	switch b[0] {
	case '-':
		neg = true
		b = b[1:]
	case '+':
		b = b[1:]
	}
	if len(b) == 0 {
		return 0, 0, false
	}
	var intp string
	switch {
	case b[0] == '0':
		b = b[1:]
	case '1' <= b[0] && b[0] <= '9':
		n := 1
		for n < len(b) && '0' <= b[n] && b[n] <= '9' {
			n++
		}
		intp, b = b[:n], b[n:]
	case b[0] == '.':
	default:
		return 0, 0, false
	}
	hasFrac := false
	var frac [9]byte
	if len(b) > 0 {
		if b[0] != '.' {
			return 0, 0, false
		}
		b = b[1:]
		n := 0
		for len(b) > 0 && n < 9 && '0' <= b[0] && b[0] <= '9' {
			frac[n] = b[0]
			n++
			b = b[1:]
		}
		if len(b) > 0 {
			return 0, 0, false
		}
		for i := n; i < 9; i++ {
			frac[i] = '0'
		}
		hasFrac = true
	}
	var secs int64
	if intp != "" {
		var err error
		if secs, err = strconv.ParseInt(intp, 10, 64); err != nil {
			return 0, 0, false
		}
	}
	var nanos int64
	if hasFrac {
		k := 0
		for k < 9 && frac[k] == '0' {
			k++
		}
		if k < 9 {
			var err error
			if nanos, err = strconv.ParseInt(bview(frac[k:]), 10, 32); err != nil {
				return 0, 0, false
			}
		}
	}
	if neg {
		if secs > 0 {
			secs = -secs
		}
		if nanos > 0 {
			nanos = -nanos
		}
	}
	return secs, int32(nanos), true //nolint:gosec // G115: nine digits
}

func (d *JSONDecoder) StringValue() *wrapperspb.StringValue {
	return &wrapperspb.StringValue{Value: d.String()}
}
func (d *JSONDecoder) BytesValue() *wrapperspb.BytesValue {
	return &wrapperspb.BytesValue{Value: d.ImplicitBytes()}
}
func (d *JSONDecoder) BoolValue() *wrapperspb.BoolValue {
	return &wrapperspb.BoolValue{Value: d.Bool()}
}
func (d *JSONDecoder) Int32Value() *wrapperspb.Int32Value {
	return &wrapperspb.Int32Value{Value: d.Int32()}
}
func (d *JSONDecoder) Int64Value() *wrapperspb.Int64Value {
	return &wrapperspb.Int64Value{Value: d.Int64()}
}
func (d *JSONDecoder) UInt32Value() *wrapperspb.UInt32Value {
	return &wrapperspb.UInt32Value{Value: d.Uint32()}
}
func (d *JSONDecoder) UInt64Value() *wrapperspb.UInt64Value {
	return &wrapperspb.UInt64Value{Value: d.Uint64()}
}
func (d *JSONDecoder) FloatValue() *wrapperspb.FloatValue {
	return &wrapperspb.FloatValue{Value: d.Float32()}
}
func (d *JSONDecoder) DoubleValue() *wrapperspb.DoubleValue {
	return &wrapperspb.DoubleValue{Value: d.Float64()}
}

// ---- enum assignment, for generated code that does not name the enum's
// Go type (it may live in a package the generated file does not import) ----

// SetEnum stores v in an enum field.
func SetEnum[E ~int32](p *E, v int32) { *p = E(v) }

// SetEnumPtr stores v in a proto3 optional enum field.
func SetEnumPtr[E ~int32](p **E, v int32) {
	e := E(v)
	*p = &e
}

// AppendEnum appends v to a repeated enum field.
func AppendEnum[E ~int32](s []E, v int32) []E { return append(s, E(v)) }

// PutEnum stores v under k in an enum-valued map.
func PutEnum[K comparable, E ~int32](mp map[K]E, k K, v int32) { mp[k] = E(v) }

// EnsureMap makes the map field *p when it is nil: protojson makes a map
// field's map for any map object, an empty one included.
func EnsureMap[M ~map[K]V, K comparable, V any](p *M) {
	if *p == nil {
		*p = make(M)
	}
}

// EnumNamed reports whether ed declares a value named s (a collapsed oneof's
// bare string belongs to the first enum arm that does).
func EnumNamed(ed protoreflect.EnumDescriptor, s string) bool {
	return ed.Values().ByName(protoreflect.Name(s)) != nil
}
