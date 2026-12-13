package protojsonx

import (
	"fmt"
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

// The codes of an [InputError], the `details[].code` a gateway answers it
// with. UNKNOWN_FIELD and INVALID_VALUE are the vocabulary the stores and
// the gateway already answer with.
const (
	// CodeUnknownField: a key that names no field (Field is the key).
	CodeUnknownField = "UNKNOWN_FIELD"
	// CodeInvalidValue: a value the field cannot take — an enum string that
	// is not one of its value names (Params["enum"]), or a collapsed oneof
	// whose value is no single arm (Params["oneof"]).
	CodeInvalidValue = "INVALID_VALUE"
	// CodeDuplicateField: a key given twice in one object, or one field
	// given under two spellings (Field is the field's proto name).
	CodeDuplicateField = "DUPLICATE_FIELD"
)

// InputError refuses a request body the w17 JSON input does not take:
// an unknown key, an enum string that names no value, a collapsed oneof
// that is no single arm, a key given twice. [JSONNameError] is the fifth
// kind, a lowerCamel key, kept apart for the name it carries.
type InputError struct {
	// Code is one of the Code* constants above.
	Code string
	// Field is the key the refusal is about, as the request spelled it (a
	// value's refusal names the key of the field it was given for).
	Field string
	// Params are the facts that make the refusal actionable; nil when none.
	Params map[string]string
	msg    string
}

func (e *InputError) Error() string { return e.msg }

// camelCache memoises HasAnyJSONName per message descriptor.
var camelCache sync.Map // protoreflect.MessageDescriptor → bool

// HasAnyJSONName reports whether desc, or a message reachable from it,
// has a field (or genuine oneof) whose lowerCamel JSON name differs from
// its proto name. Cached per message.
func HasAnyJSONName(desc protoreflect.MessageDescriptor) bool {
	if desc == nil {
		return false
	}
	if v, ok := camelCache.Load(desc); ok {
		return v.(bool)
	}
	got := hasJSONName(desc, map[protoreflect.MessageDescriptor]bool{})
	camelCache.Store(desc, got)
	return got
}

func hasJSONName(desc protoreflect.MessageDescriptor, seen map[protoreflect.MessageDescriptor]bool) bool {
	if seen[desc] || isWKT(desc) {
		return false
	}
	seen[desc] = true
	oneofs := desc.Oneofs()
	for i := 0; i < oneofs.Len(); i++ {
		if od := oneofs.Get(i); !od.IsSynthetic() && snakeToCamel(string(od.Name())) != string(od.Name()) {
			return true
		}
	}
	fields := desc.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if fd.JSONName() != string(fd.Name()) {
			return true
		}
		if m := fieldMessage(fd); m != nil && hasJSONName(m, seen) {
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
