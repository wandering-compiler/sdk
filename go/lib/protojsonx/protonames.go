package protojsonx

import (
	"fmt"
	"sort"
	"sync"

	"google.golang.org/protobuf/reflect/protoreflect"
)

// JSONNameError refuses a request key that names a field by its lowerCamel
// JSON name (`checkInDay`) instead of its proto name (`check_in_day`). The
// w17 JSON input takes proto names only — what every w17 JSON surface
// writes — so a lowerCamel key is refused rather than accepted (stock
// protojson takes both) or dropped as an unknown field (which would lose
// the value without a word).
type JSONNameError struct {
	// Key is the key the request sent; Want the proto name it meant.
	Key, Want string
}

func (e *JSONNameError) Error() string {
	return fmt.Sprintf("unknown field %q: use %q", e.Key, e.Want)
}

// nameInfo is what [CheckProtoNames] needs to know about a message tree
// before it reads a body: whether anything in it can be named by a key
// that is not a proto name, and whether one of those names could be
// written without an upper-case letter.
type nameInfo struct {
	// camel: a field (or genuine oneof) somewhere in the tree has a JSON
	// name that differs from its proto name.
	camel bool
	// caseless: one of those JSON names has no A–Z byte — a digit after an
	// underscore (field_2 → field2) or a custom json_name. Without one, a
	// refusable key always carries an upper-case letter.
	caseless bool
}

// camelCache memoises nameInfo per message descriptor.
var camelCache sync.Map // protoreflect.MessageDescriptor → nameInfo

func nameInfoOf(desc protoreflect.MessageDescriptor) nameInfo {
	if v, ok := camelCache.Load(desc); ok {
		return v.(nameInfo)
	}
	var info nameInfo
	walkJSONNames(desc, map[protoreflect.MessageDescriptor]bool{}, &info)
	camelCache.Store(desc, info)
	return info
}

// HasAnyJSONName reports whether desc, or a message reachable from it,
// has a field (or genuine oneof) whose lowerCamel JSON name differs from
// its proto name — the trees [CheckProtoNames] has anything to refuse in.
// Cached per message.
func HasAnyJSONName(desc protoreflect.MessageDescriptor) bool {
	if desc == nil {
		return false
	}
	return nameInfoOf(desc).camel
}

func walkJSONNames(desc protoreflect.MessageDescriptor, seen map[protoreflect.MessageDescriptor]bool, info *nameInfo) {
	if seen[desc] || isWKT(desc) {
		return
	}
	seen[desc] = true
	note := func(jsonName string) {
		info.camel = true
		if !hasUpper(jsonName) {
			info.caseless = true
		}
	}
	oneofs := desc.Oneofs()
	for i := 0; i < oneofs.Len(); i++ {
		if od := oneofs.Get(i); !od.IsSynthetic() {
			if camel := snakeToCamel(string(od.Name())); camel != string(od.Name()) {
				note(camel)
			}
		}
	}
	fields := desc.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.JSONName() != string(fd.Name()) {
			note(fd.JSONName())
		}
		if m := fieldMessage(fd); m != nil {
			walkJSONNames(m, seen, info)
		}
	}
}

func hasUpper(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i]-'A' < 26 {
			return true
		}
	}
	return false
}

// fieldMessage is the message a field's JSON value holds: the field's own
// type, or a map's value type. nil for a scalar.
func fieldMessage(fd protoreflect.FieldDescriptor) protoreflect.MessageDescriptor {
	if fd.IsMap() {
		return fd.MapValue().Message()
	}
	return fd.Message()
}

// CheckProtoNames refuses a request body for desc that names a field by
// its lowerCamel JSON name instead of its proto name, at any depth:
// nested messages, list elements, map values, the arm of a collapsed
// oneof (named by [DiscriminatorKey]) and a collapsed oneof's own key. The
// error is a [*JSONNameError] for the first such key (in key order, so the
// answer is stable).
//
// Only that case is refused. A key that names nothing — neither a proto
// name, nor a JSON name, nor a rest_alias (aliasOf, nil when the surface
// has none) — is left for the decoder, which discards unknown fields.
// Well-known types are not walked: a Struct's keys are data.
//
// raw that is not a JSON object (or not JSON) passes: the decoder reports
// it.
//
// It runs on nearly every JSON body, so the common answer — nothing to
// refuse — costs one pass over the bytes and builds nothing: a body with no
// upper-case letter (and no escape) is skipped outright when no name in the
// tree could be written without one, and any other body is walked as a
// stream of keys against the descriptor. Only a body the walk finds a
// refusable key in is decoded into a tree, which names the first key in
// key order and, for a body that turns out not to be JSON, refuses nothing.
func CheckProtoNames(raw []byte, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) error {
	if desc == nil {
		return nil
	}
	info := nameInfoOf(desc)
	if !info.camel {
		return nil
	}
	if !info.caseless && !mayNameCamel(raw) {
		return nil
	}
	if !scanForJSONNames(raw, desc, aliasOf) {
		return nil
	}
	node, err := DecodeTree(raw)
	if err != nil {
		return nil
	}
	return checkNames(node, desc, aliasOf)
}

// mayNameCamel reports whether raw could spell a key with an upper-case
// letter: a literal A–Z byte, or an escape (`\u0049` is an `I`).
func mayNameCamel(raw []byte) bool {
	for _, c := range raw {
		if c-'A' < 26 || c == '\\' {
			return true
		}
	}
	return false
}

func checkNames(node any, desc protoreflect.MessageDescriptor, aliasOf AliasFunc) error {
	obj, ok := node.(map[string]any)
	if !ok || desc == nil || isWKT(desc) {
		return nil
	}
	keys := make([]string, 0, len(obj))
	for k := range obj {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fields := desc.Fields()
	for _, k := range keys {
		v := obj[k]
		fd := fields.ByName(protoreflect.Name(k))
		if fd == nil && aliasOf != nil {
			for i := 0; i < fields.Len(); i++ {
				if aliasOf(fields.Get(i)) == k {
					fd = fields.Get(i)
					break
				}
			}
		}
		if fd != nil {
			if err := checkValue(v, fd, aliasOf); err != nil {
				return err
			}
			continue
		}
		if od := desc.Oneofs().ByName(protoreflect.Name(k)); od != nil && !od.IsSynthetic() {
			if err := checkCollapsedArm(v, od, aliasOf); err != nil {
				return err
			}
			continue
		}
		if fd := fields.ByJSONName(k); fd != nil {
			return &JSONNameError{Key: k, Want: string(fd.Name())}
		}
		oneofs := desc.Oneofs()
		for i := 0; i < oneofs.Len(); i++ {
			if od := oneofs.Get(i); !od.IsSynthetic() && snakeToCamel(string(od.Name())) == k {
				return &JSONNameError{Key: k, Want: string(od.Name())}
			}
		}
		// Unknown: the decoder discards it.
	}
	return nil
}

// checkCollapsedArm walks a collapsed oneof's value: a message arm is an
// object naming its arm in DiscriminatorKey (a proto name; the decoder
// drops one it does not know), its other keys that arm's fields.
func checkCollapsedArm(v any, od protoreflect.OneofDescriptor, aliasOf AliasFunc) error {
	obj, ok := v.(map[string]any)
	if !ok {
		return nil
	}
	disc, ok := obj[DiscriminatorKey].(string)
	if !ok {
		return nil
	}
	fd := od.Fields().ByName(protoreflect.Name(disc))
	if fd == nil {
		// The discriminator names an arm by its JSON name: refused like a
		// key, or the arm would be dropped without a word.
		if byJSON := od.Fields().ByJSONName(disc); byJSON != nil {
			return &JSONNameError{Key: disc, Want: string(byJSON.Name())}
		}
		return nil
	}
	if fd.Message() == nil {
		return nil
	}
	return checkNames(obj, fd.Message(), aliasOf)
}

func checkValue(v any, fd protoreflect.FieldDescriptor, aliasOf AliasFunc) error {
	m := fieldMessage(fd)
	if m == nil {
		return nil
	}
	switch {
	case fd.IsMap():
		mm, ok := v.(map[string]any)
		if !ok {
			return nil
		}
		keys := make([]string, 0, len(mm))
		for k := range mm {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if err := checkNames(mm[k], m, aliasOf); err != nil {
				return err
			}
		}
	case fd.IsList():
		list, ok := v.([]any)
		if !ok {
			return nil
		}
		for _, e := range list {
			if err := checkNames(e, m, aliasOf); err != nil {
				return err
			}
		}
	default:
		return checkNames(v, m, aliasOf)
	}
	return nil
}
