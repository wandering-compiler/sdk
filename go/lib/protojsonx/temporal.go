package protojsonx

import (
	"encoding/json"
	"fmt"
	"strconv"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/lib/w17time"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

// The w17.time values (w17/time/time.proto) travel on JSON as strings —
// "2026-12-13", "09:30:00", "2026-12-13T10:00:00", "2026-12", "--12-24",
// "P1Y2M3W4D", "2026-12-13T10:00:00+01:00[Europe/Prague]" — and a range
// as {"start": …, "end": …} of its bounds' strings. protojson knows them
// only as messages (objects of their fields), so a request body is
// rewritten to protojson's shape before it decodes ([TemporalIn]) and a
// response after it encodes ([TemporalOut]).

const temporalPkg = "w17.time"

var temporalCache sync.Map // protoreflect.FullName → bool

// HasAnyTemporal reports whether a w17.time value is reachable from desc,
// so a message without one skips both rewrites.
func HasAnyTemporal(desc protoreflect.MessageDescriptor) bool {
	if v, ok := temporalCache.Load(desc.FullName()); ok {
		return v.(bool)
	}
	got := hasTemporal(desc, map[protoreflect.FullName]bool{})
	temporalCache.Store(desc.FullName(), got)
	return got
}

func hasTemporal(desc protoreflect.MessageDescriptor, seen map[protoreflect.FullName]bool) bool {
	if seen[desc.FullName()] {
		return false
	}
	seen[desc.FullName()] = true
	fields := desc.Fields()
	for i := 0; i < fields.Len(); i++ {
		fd := fields.Get(i)
		m := fd.Message()
		if fd.IsMap() {
			m = fd.MapValue().Message()
		}
		if m == nil {
			continue
		}
		if m.ParentFile().Package() == temporalPkg {
			return true
		}
		if hasTemporal(m, seen) {
			return true
		}
	}
	return false
}

// IsTemporal reports a w17.time message.
func IsTemporal(m protoreflect.MessageDescriptor) bool {
	return m != nil && m.ParentFile().Package() == temporalPkg
}

// TemporalIn rewrites a request body's w17.time strings into the objects
// protojson decodes. A string that is not a valid value is an error (the
// caller answers 400).
func TemporalIn(raw []byte, desc protoreflect.MessageDescriptor) ([]byte, error) {
	node, err := DecodeTree(raw)
	if err != nil {
		return raw, nil // protojson reports the parse error
	}
	out, err := walkTemporal(node, desc, true)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

// TemporalOut rewrites protojson's objects for the w17.time values of a
// response into their strings.
func TemporalOut(raw []byte, desc protoreflect.MessageDescriptor) ([]byte, error) {
	node, err := DecodeTree(raw)
	if err != nil {
		return nil, err
	}
	out, err := walkTemporal(node, desc, false)
	if err != nil {
		return nil, err
	}
	return json.Marshal(out)
}

func walkTemporal(node any, desc protoreflect.MessageDescriptor, in bool) (any, error) {
	obj, ok := node.(map[string]any)
	if !ok {
		return node, nil
	}
	fields := desc.Fields()
	for key, v := range obj {
		fd := fields.ByJSONName(key)
		if fd == nil {
			fd = fields.ByName(protoreflect.Name(key))
		}
		if fd == nil || v == nil {
			continue
		}
		var m protoreflect.MessageDescriptor
		switch {
		case fd.IsMap():
			m = fd.MapValue().Message()
		default:
			m = fd.Message()
		}
		if m == nil {
			continue
		}
		conv := func(x any) (any, error) {
			if IsTemporal(m) {
				if in {
					return temporalToProtoJSON(x, m, key)
				}
				return temporalFromProtoJSON(x, m)
			}
			return walkTemporal(x, m, in)
		}
		switch {
		case fd.IsList():
			list, ok := v.([]any)
			if !ok {
				continue
			}
			for i, e := range list {
				c, err := conv(e)
				if err != nil {
					return nil, err
				}
				list[i] = c
			}
		case fd.IsMap():
			mm, ok := v.(map[string]any)
			if !ok {
				continue
			}
			for k, e := range mm {
				c, err := conv(e)
				if err != nil {
					return nil, err
				}
				mm[k] = c
			}
		default:
			c, err := conv(v)
			if err != nil {
				return nil, err
			}
			obj[key] = c
		}
	}
	return obj, nil
}

// temporalToProtoJSON turns one w17 JSON value (a string; a range's
// object of strings) into protojson's shape for message m.
func temporalToProtoJSON(v any, m protoreflect.MessageDescriptor, key string) (any, error) {
	if isRange(m) {
		obj, ok := v.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("%s: a range is an object {\"start\": …, \"end\": …}", key)
		}
		for _, b := range []string{"start", "end"} {
			bv, ok := obj[b]
			if !ok || bv == nil {
				continue
			}
			fd := m.Fields().ByName(protoreflect.Name(b))
			if fd.Message() != nil && IsTemporal(fd.Message()) {
				c, err := temporalToProtoJSON(bv, fd.Message(), key+"."+b)
				if err != nil {
					return nil, err
				}
				obj[b] = c
			}
		}
		return obj, nil
	}
	s, ok := v.(string)
	if !ok {
		// Already protojson's object (a client speaking the message form).
		return v, nil
	}
	msg, err := ParseTemporal(m.FullName(), s)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", key, err)
	}
	raw, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(msg)
	if err != nil {
		return nil, err
	}
	var out any
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}

// temporalFromProtoJSON turns protojson's object for message m into the
// w17 JSON value.
func temporalFromProtoJSON(v any, m protoreflect.MessageDescriptor) (any, error) {
	obj, ok := v.(map[string]any)
	if !ok {
		return v, nil
	}
	if isRange(m) {
		for _, b := range []string{"start", "end"} {
			bv, ok := obj[b]
			if !ok || bv == nil {
				continue
			}
			fd := m.Fields().ByName(protoreflect.Name(b))
			if fd.Message() != nil && IsTemporal(fd.Message()) {
				c, err := temporalFromProtoJSON(bv, fd.Message())
				if err != nil {
					return nil, err
				}
				obj[b] = c
			}
		}
		return obj, nil
	}
	raw, err := json.Marshal(obj)
	if err != nil {
		return nil, err
	}
	msg := newTemporal(m.FullName())
	if msg == nil {
		return v, nil
	}
	if err := (protojson.UnmarshalOptions{DiscardUnknown: true}).Unmarshal(raw, msg); err != nil {
		return nil, err
	}
	return FormatTemporal(msg), nil
}

func isRange(m protoreflect.MessageDescriptor) bool {
	switch m.FullName() {
	case "w17.time.DateRange", "w17.time.InstantRange", "w17.time.PlainDateTimeRange",
		"w17.time.Int32Range", "w17.time.Int64Range", "w17.time.DecimalRange":
		return true
	}
	return false
}

func newTemporal(name protoreflect.FullName) proto.Message {
	switch name {
	case "w17.time.Date":
		return &timepb.Date{}
	case "w17.time.TimeOfDay":
		return &timepb.TimeOfDay{}
	case "w17.time.PlainDateTime":
		return &timepb.PlainDateTime{}
	case "w17.time.YearMonth":
		return &timepb.YearMonth{}
	case "w17.time.MonthDay":
		return &timepb.MonthDay{}
	case "w17.time.Period":
		return &timepb.Period{}
	case "w17.time.ZonedDateTime":
		return &timepb.ZonedDateTime{}
	}
	return nil
}

// ParseTemporal reads the w17 JSON string of a (non-range) w17.time
// message.
func ParseTemporal(name protoreflect.FullName, s string) (proto.Message, error) {
	switch name {
	case "w17.time.Date":
		return w17time.ParseDate(s)
	case "w17.time.TimeOfDay":
		return w17time.ParseTimeOfDay(s)
	case "w17.time.PlainDateTime":
		return w17time.ParsePlainDateTime(s)
	case "w17.time.YearMonth":
		return w17time.ParseYearMonth(s)
	case "w17.time.MonthDay":
		return w17time.ParseMonthDay(s)
	case "w17.time.Period":
		return w17time.ParsePeriod(s)
	case "w17.time.ZonedDateTime":
		return w17time.ParseZonedDateTime(s)
	}
	return nil, fmt.Errorf("%s has no string form", name)
}

// FormatTemporal writes the w17 JSON string of a (non-range) w17.time
// message, "" for any other message.
func FormatTemporal(msg proto.Message) string {
	switch v := msg.(type) {
	case *timepb.Date:
		return w17time.FormatDate(v)
	case *timepb.TimeOfDay:
		return w17time.FormatTimeOfDay(v)
	case *timepb.PlainDateTime:
		return w17time.FormatPlainDateTime(v)
	case *timepb.YearMonth:
		return w17time.FormatYearMonth(v)
	case *timepb.MonthDay:
		return w17time.FormatMonthDay(v)
	case *timepb.Period:
		return w17time.FormatPeriod(v)
	case *timepb.ZonedDateTime:
		return w17time.FormatZonedDateTime(v)
	}
	return ""
}

// AppendTemporalJSON appends the w17 JSON of a w17.time message (a
// quoted string; a range's object) — the generated response codec's
// helper. A nil message appends null.
func AppendTemporalJSON(dst []byte, msg proto.Message) []byte {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return append(dst, "null"...)
	}
	if s := FormatTemporal(msg); s != "" || newTemporal(msg.ProtoReflect().Descriptor().FullName()) != nil {
		return strconv.AppendQuote(dst, s)
	}
	dst = append(dst, '{')
	first := true
	bound := func(name string, write func([]byte) []byte) {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = append(dst, '"')
		dst = append(dst, name...)
		dst = append(dst, `":`...)
		dst = write(dst)
	}
	ts := func(t *timestamppb.Timestamp) func([]byte) []byte {
		return func(b []byte) []byte {
			return strconv.AppendQuote(b, t.AsTime().UTC().Format(time.RFC3339Nano))
		}
	}
	switch v := msg.(type) {
	case *timepb.DateRange:
		if v.Start != nil {
			bound("start", func(b []byte) []byte { return strconv.AppendQuote(b, w17time.FormatDate(v.Start)) })
		}
		if v.End != nil {
			bound("end", func(b []byte) []byte { return strconv.AppendQuote(b, w17time.FormatDate(v.End)) })
		}
	case *timepb.InstantRange:
		if v.Start != nil {
			bound("start", ts(v.Start))
		}
		if v.End != nil {
			bound("end", ts(v.End))
		}
	case *timepb.PlainDateTimeRange:
		if v.Start != nil {
			bound("start", func(b []byte) []byte { return strconv.AppendQuote(b, w17time.FormatPlainDateTime(v.Start)) })
		}
		if v.End != nil {
			bound("end", func(b []byte) []byte { return strconv.AppendQuote(b, w17time.FormatPlainDateTime(v.End)) })
		}
	case *timepb.Int32Range:
		if v.Start != nil {
			bound("start", func(b []byte) []byte { return strconv.AppendInt(b, int64(*v.Start), 10) })
		}
		if v.End != nil {
			bound("end", func(b []byte) []byte { return strconv.AppendInt(b, int64(*v.End), 10) })
		}
	case *timepb.Int64Range:
		// int64 as a JSON string, as protojson writes every int64.
		if v.Start != nil {
			bound("start", func(b []byte) []byte { return strconv.AppendQuote(b, strconv.FormatInt(*v.Start, 10)) })
		}
		if v.End != nil {
			bound("end", func(b []byte) []byte { return strconv.AppendQuote(b, strconv.FormatInt(*v.End, 10)) })
		}
	case *timepb.DecimalRange:
		if v.Start != nil {
			bound("start", func(b []byte) []byte { return strconv.AppendQuote(b, *v.Start) })
		}
		if v.End != nil {
			bound("end", func(b []byte) []byte { return strconv.AppendQuote(b, *v.End) })
		}
	}
	return append(dst, '}')
}
