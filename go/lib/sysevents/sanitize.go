package sysevents

import (
	"strings"
	"unicode/utf8"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// validUTF8 is ev with every string that is not UTF-8 made valid, each
// invalid byte sequence replaced by U+FFFD — what eventlog does to the
// client facts it records. An event's strings are diagnostic text (a
// status message, a header value in the metadata, a user agent), so the
// call stays recorded with that text marked rather than refused: neither
// proto.Marshal nor the hand encoder writes a string that is not UTF-8,
// and a batch holding one would be retried until Close.
//
// It returns a copy: ev's maps and slices may be shared with other events
// (a chain, a client's utm), so ev itself is left as it is.
func validUTF8(ev *syseventspb.SystemEvent) *syseventspb.SystemEvent {
	c := proto.Clone(ev).(*syseventspb.SystemEvent)
	fixUTF8(c.ProtoReflect())
	return c
}

func toValidUTF8(s string) string { return strings.ToValidUTF8(s, "\uFFFD") }

// fixUTF8 makes every string field of m, its lists, maps and nested
// messages, valid UTF-8, in place.
func fixUTF8(m protoreflect.Message) {
	m.Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		switch {
		case fd.IsMap():
			fixMap(m.Mutable(fd).Map(), fd.MapKey(), fd.MapValue())
		case fd.IsList():
			l := m.Mutable(fd).List()
			for i := range l.Len() {
				switch fd.Kind() {
				case protoreflect.StringKind:
					if s := l.Get(i).String(); !utf8.ValidString(s) {
						l.Set(i, protoreflect.ValueOfString(toValidUTF8(s)))
					}
				case protoreflect.MessageKind, protoreflect.GroupKind:
					fixUTF8(l.Get(i).Message())
				}
			}
		case fd.Kind() == protoreflect.StringKind:
			if s := v.String(); !utf8.ValidString(s) {
				m.Set(fd, protoreflect.ValueOfString(toValidUTF8(s)))
			}
		case fd.Message() != nil:
			fixUTF8(m.Mutable(fd).Message())
		}
		return true
	})
}

// fixMap makes a map's string keys and values valid UTF-8. A key is
// replaced by its valid form (should that collide with a key already
// there, one of the two values is kept).
func fixMap(mp protoreflect.Map, kd, vd protoreflect.FieldDescriptor) {
	type rekey struct {
		old protoreflect.MapKey
		key string
		val protoreflect.Value
	}
	var rekeys []rekey
	mp.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
		switch vd.Kind() {
		case protoreflect.StringKind:
			if s := v.String(); !utf8.ValidString(s) {
				v = protoreflect.ValueOfString(toValidUTF8(s))
				mp.Set(k, v)
			}
		case protoreflect.MessageKind, protoreflect.GroupKind:
			fixUTF8(v.Message())
		}
		if kd.Kind() == protoreflect.StringKind {
			if s := k.String(); !utf8.ValidString(s) {
				rekeys = append(rekeys, rekey{old: k, key: toValidUTF8(s), val: v})
			}
		}
		return true
	})
	for _, r := range rekeys {
		mp.Clear(r.old)
		mp.Set(protoreflect.ValueOfString(r.key).MapKey(), r.val)
	}
}
