package redact

import (
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Verbatim reports whether [Set.Append] (without a ceiling) would write m
// whole: m's type has a plan, and nothing m holds is a value Append leaves
// out — no field its plan skips, no field of a type without declared content
// (`Any`, `Struct`, …), no nested message of a type the set has no plan for,
// no unknown field and no extension, at any depth. A caller holding m's full
// encoding (proto.Marshal's, any field order) may then record that encoding
// instead of Append's: the two decode to the same message.
//
// It decides without encoding anything: per message type it looks only at
// the fields that could make a difference — the ones Append would leave out
// (each must be unset: an empty string, bytes, list or map, a nil message, an
// unset oneof arm) and the message-typed ones (each value walked the same
// way). What a type needs looked at is derived from the plans once and kept
// until the next Register.
//
// Any doubt answers false: the caller then encodes through Append.
func (s *Set) Verbatim(m proto.Message) bool {
	if m == nil {
		return false
	}
	snap := s.snap.Load()
	if snap == nil {
		return false
	}
	mr := m.ProtoReflect()
	if !mr.IsValid() {
		return false
	}
	if _, ok := snap.plans[mr.Descriptor().FullName()]; !ok {
		return false
	}
	return snap.verbatim(mr)
}

// check is what decides, for one message type, whether a value of it is
// written whole: the fields that must be unset, and the message-typed fields
// whose values are walked in turn.
type check struct {
	// never: a value of this type cannot be decided field by field (it
	// takes extensions, which Append never writes).
	never  bool
	absent []protoreflect.FieldDescriptor
	nested []protoreflect.FieldDescriptor
}

func (s *snapshot) check(md protoreflect.MessageDescriptor) *check {
	if c, ok := s.checks.Load(md); ok {
		return c.(*check)
	}
	c := s.derive(md)
	actual, _ := s.checks.LoadOrStore(md, c)
	return actual.(*check)
}

// derive mirrors encoder.message field by field: a field it skips or denies,
// and a message-typed field whose type it does not write, must be unset; a
// message-typed field it writes is walked.
func (s *snapshot) derive(md protoreflect.MessageDescriptor) *check {
	c := &check{never: md.ExtensionRanges().Len() > 0}
	plan := s.plans[md.FullName()]
	fields := md.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		if skipped(plan.Skip, fd.Number()) || denied(fd) {
			c.absent = append(c.absent, fd)
			continue
		}
		vd := fd
		if fd.IsMap() {
			vd = fd.MapValue()
		}
		if vd.Message() == nil {
			continue
		}
		if !s.writable(vd.Message().FullName()) {
			c.absent = append(c.absent, fd)
			continue
		}
		c.nested = append(c.nested, fd)
	}
	return c
}

// writable is encoder.writable over the snapshot's plans.
func (s *snapshot) writable(n protoreflect.FullName) bool {
	if _, ok := s.plans[n]; ok {
		return true
	}
	return plainWKT(n)
}

func (s *snapshot) verbatim(m protoreflect.Message) bool {
	if len(m.GetUnknown()) > 0 {
		return false
	}
	c := s.check(m.Descriptor())
	if c.never {
		return false
	}
	for _, fd := range c.absent {
		if m.Has(fd) {
			return false
		}
	}
	for _, fd := range c.nested {
		if !m.Has(fd) {
			continue
		}
		v := m.Get(fd)
		switch {
		case fd.IsMap():
			ok := true
			v.Map().Range(func(_ protoreflect.MapKey, mv protoreflect.Value) bool {
				ok = s.verbatim(mv.Message())
				return ok
			})
			if !ok {
				return false
			}
		case fd.IsList():
			l := v.List()
			for i := 0; i < l.Len(); i++ {
				if !s.verbatim(l.Get(i).Message()) {
					return false
				}
			}
		default:
			if !s.verbatim(v.Message()) {
				return false
			}
		}
	}
	return true
}
