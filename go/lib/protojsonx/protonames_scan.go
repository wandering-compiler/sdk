package protojsonx

import (
	"encoding/json"
	"unsafe"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// scanForJSONNames reports whether raw, a request body for desc, carries a
// key that [checkNames] refuses — the same keys at the same places — by
// walking it as a stream of keys against the descriptor. It builds no tree
// and, for a body whose keys and discriminators are plain ASCII, allocates
// nothing.
//
// The walk sees every key of every object it descends into exactly once,
// so a later refusal of unknown keys belongs in the same pass, at the
// marked branch of [nameScan.member].
//
// Its answer is exact for a body that is JSON. A body that is not may
// answer either way: a false answer lets it through to the decoder, which
// reports it, and a true one hands it to [DecodeTree], which refuses
// nothing for it. With a key given twice, the walk checks both values and
// the tree only the last; the decoder refuses the duplicate anyway.
func scanForJSONNames(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) bool {
	s := nameScan{buf: raw, aliasOf: aliasOf}
	s.ws()
	if s.peek() != '{' {
		return false
	}
	s.message(desc)
	return s.hit && !s.bad
}

// maxScanDepth is encoding/json's nesting limit: a body nested deeper is
// not JSON to [DecodeTree] either, so the walk stops there.
const maxScanDepth = 10000

type nameScan struct {
	buf     []byte
	pos     int
	depth   int
	aliasOf AliasFunc
	// hit: a refusable key was seen. bad: the body broke off. Either ends
	// the walk.
	hit, bad bool
}

func (s *nameScan) done() bool { return s.hit || s.bad }

func (s *nameScan) peek() byte {
	if s.pos >= len(s.buf) {
		return 0
	}
	return s.buf[s.pos]
}

func (s *nameScan) ws() {
	for s.pos < len(s.buf) {
		switch s.buf[s.pos] {
		case ' ', '\t', '\n', '\r':
			s.pos++
		default:
			return
		}
	}
}

// open enters the container at pos ('{' or '['), counting its depth.
func (s *nameScan) open() bool {
	s.depth++
	if s.depth > maxScanDepth {
		s.bad = true
		return false
	}
	s.pos++
	s.ws()
	return true
}

// next consumes the separator after a member or element: true at ',' (one
// more follows), false at the closing byte or a broken body.
func (s *nameScan) next(closing byte) bool {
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

// message walks the object at pos as a desc (checkNames).
func (s *nameScan) message(desc protoreflect.MessageDescriptor) {
	if isWKT(desc) {
		s.skip()
		return
	}
	if !s.open() {
		return
	}
	if s.peek() == '}' {
		s.pos++
		s.depth--
		return
	}
	for {
		key, ok := s.str()
		if !ok {
			return
		}
		s.ws()
		if s.peek() != ':' {
			s.bad = true
			return
		}
		s.pos++
		s.ws()
		s.member(desc, key)
		if s.done() || !s.next('}') {
			return
		}
	}
}

// member checks one key of a desc object and walks its value, in
// checkNames' order: proto name, rest_alias, collapsed oneof, then the
// refusals.
func (s *nameScan) member(desc protoreflect.MessageDescriptor, key string) {
	fields := desc.Fields()
	fd := fields.ByName(protoreflect.Name(key))
	if fd == nil && s.aliasOf != nil {
		for i := 0; i < fields.Len(); i++ {
			if s.aliasOf(fields.Get(i)) == key {
				fd = fields.Get(i)
				break
			}
		}
	}
	if fd != nil {
		s.fieldValue(fd)
		return
	}
	if od := desc.Oneofs().ByName(protoreflect.Name(key)); od != nil && !od.IsSynthetic() {
		s.collapsedArm(od)
		return
	}
	if fields.ByJSONName(key) != nil {
		s.hit = true
		return
	}
	oneofs := desc.Oneofs()
	for i := 0; i < oneofs.Len(); i++ {
		if od := oneofs.Get(i); !od.IsSynthetic() && camelEquals(string(od.Name()), key) {
			s.hit = true
			return
		}
	}
	// Unknown: the decoder discards it. (A refusal of unknown keys goes
	// here.)
	s.skip()
}

// fieldValue walks a field's value (checkValue): a message, the elements
// of a list of messages, the values of a map of messages. A value of
// another shape is skipped, as the tree walk ignores it.
func (s *nameScan) fieldValue(fd protoreflect.FieldDescriptor) {
	m := fieldMessage(fd)
	switch {
	case m == nil:
		s.skip()
	case fd.IsMap():
		if s.peek() != '{' {
			s.skip()
			return
		}
		s.mapValues(m)
	case fd.IsList():
		if s.peek() != '[' {
			s.skip()
			return
		}
		s.listItems(m)
	default:
		s.messageOrSkip(m)
	}
}

func (s *nameScan) messageOrSkip(m protoreflect.MessageDescriptor) {
	if s.peek() == '{' {
		s.message(m)
		return
	}
	s.skip()
}

// mapValues walks the values of a map object as m. Its keys are data.
func (s *nameScan) mapValues(m protoreflect.MessageDescriptor) {
	if !s.open() {
		return
	}
	if s.peek() == '}' {
		s.pos++
		s.depth--
		return
	}
	for {
		if !s.skipString() {
			return
		}
		s.ws()
		if s.peek() != ':' {
			s.bad = true
			return
		}
		s.pos++
		s.ws()
		s.messageOrSkip(m)
		if s.done() || !s.next('}') {
			return
		}
	}
}

// listItems walks the elements of an array as m.
func (s *nameScan) listItems(m protoreflect.MessageDescriptor) {
	if !s.open() {
		return
	}
	if s.peek() == ']' {
		s.pos++
		s.depth--
		return
	}
	for {
		s.messageOrSkip(m)
		if s.done() || !s.next(']') {
			return
		}
	}
}

// collapsedArm walks a collapsed oneof's value (checkCollapsedArm). The
// arm is named by the object's DiscriminatorKey, which may come after the
// arm's own keys, so the object is read twice: once for its discriminator
// (the last one, as the tree keeps), then as the arm's message.
func (s *nameScan) collapsedArm(od protoreflect.OneofDescriptor) {
	if s.peek() != '{' {
		s.skip()
		return
	}
	start := s.pos
	disc, ok := s.discriminator()
	if s.done() || !ok {
		return
	}
	fd := od.Fields().ByName(protoreflect.Name(disc))
	if fd == nil {
		// An arm named by its JSON name is refused like a key.
		if od.Fields().ByJSONName(disc) != nil {
			s.hit = true
		}
		return
	}
	if fd.Message() == nil {
		return
	}
	end := s.pos
	s.pos = start
	s.message(fd.Message())
	if !s.done() && s.pos != end {
		s.bad = true
	}
}

// discriminator reads the object at pos for its DiscriminatorKey string,
// leaving pos past the object. ok is false when the last such key is
// absent or not a string.
func (s *nameScan) discriminator() (disc string, ok bool) {
	if !s.open() {
		return "", false
	}
	if s.peek() == '}' {
		s.pos++
		s.depth--
		return "", false
	}
	for {
		key, kok := s.str()
		if !kok {
			return "", false
		}
		s.ws()
		if s.peek() != ':' {
			s.bad = true
			return "", false
		}
		s.pos++
		s.ws()
		if key == DiscriminatorKey {
			if s.peek() == '"' {
				disc, ok = s.str()
				if s.bad {
					return "", false
				}
			} else {
				disc, ok = "", false
				s.skip()
			}
		} else {
			s.skip()
		}
		if s.bad {
			return "", false
		}
		if !s.next('}') {
			return disc, ok && !s.bad
		}
	}
}

// str reads the JSON string at pos. A plain-ASCII string with no escape
// comes back as a view of the body — it is only compared and looked up,
// never kept — and anything else is decoded as encoding/json would.
func (s *nameScan) str() (string, bool) {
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
		return unsafe.String(&s.buf[start], i-start), true //nolint:gosec // G103: a view of the body for lookups only; never kept past the walk
	}
	var out string
	if err := json.Unmarshal(s.buf[start-1:i+1], &out); err != nil {
		s.bad = true
		return "", false
	}
	return out, true
}

// skipString steps over the JSON string at pos.
func (s *nameScan) skipString() bool {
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

// skip steps over the value at pos without looking inside it: brackets are
// counted, strings stepped over, anything else — numbers, literals — read
// up to the next delimiter. It is lenient on a broken value; the decoder
// refuses that body anyway.
func (s *nameScan) skip() {
	depth := 0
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
			depth++
			s.pos++
		case '}', ']':
			if depth == 0 {
				return
			}
			depth--
			s.pos++
			if depth == 0 {
				return
			}
		case ',', ':':
			if depth == 0 {
				return
			}
			s.pos++
		case ' ', '\t', '\n', '\r':
			if depth == 0 {
				return
			}
			s.pos++
		default:
			s.pos++
			if depth == 0 {
				for s.pos < len(s.buf) {
					switch s.buf[s.pos] {
					case ',', '}', ']', ' ', '\t', '\n', '\r':
						return
					}
					s.pos++
				}
				return
			}
		}
	}
	if depth > 0 {
		s.bad = true
	}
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
