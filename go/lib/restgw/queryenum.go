package restgw

import (
	"github.com/wandering-compiler/sdk/go/lib/protojsonx"

	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// SetEnumField assigns an enum-typed request field from its URL
// query-string form.
//
// Enum query params used to be unrepresentable: the gateway's decode
// generator skipped every enum field, and so did the OpenAPI and client
// emitters, so a body-less method (GET / SSE stream) simply dropped it.
// The field could not be recovered from a JSON body either, because such
// a method has no body — the filter silently did nothing.
//
// The value is resolved against the field's own descriptor, accepting
// either the enum VALUE NAME (the protojson form, e.g. "WIDGET_STATUS_
// ACTIVE") or its decimal number — the same pair protojson itself
// accepts, so a query param and a JSON body spell the value the same way,
// and accept the same values (an undeclared number on an open enum too).
//
// Errors name the field and list the accepted values, so a caller who
// guesses a spelling gets told the right one instead of a silent no-op.
func SetEnumField(msg proto.Message, field, raw string) error {
	if msg == nil {
		return fmt.Errorf("set enum %q: nil message", field)
	}
	m := msg.ProtoReflect()
	fd := m.Descriptor().Fields().ByName(protoreflect.Name(field))
	if fd == nil {
		return fmt.Errorf("set enum %q: no such field on %s", field, m.Descriptor().FullName())
	}
	// A w17.time value (a date, a time of day, …) is the other field the
	// gateway sets from its URL form reflectively: its JSON string.
	if fd.Kind() == protoreflect.MessageKind && protojsonx.IsTemporal(fd.Message()) {
		v, err := protojsonx.ParseTemporal(fd.Message().FullName(), raw)
		if err != nil {
			return fmt.Errorf("query param %s: %w", field, err)
		}
		m.Set(fd, protoreflect.ValueOfMessage(v.ProtoReflect()))
		return nil
	}
	if fd.Kind() != protoreflect.EnumKind {
		return fmt.Errorf("set enum %q: field is %s, not an enum", field, fd.Kind())
	}
	num, err := enumNumber(fd.Enum(), raw)
	if err != nil {
		return fmt.Errorf("query param %s: %w", field, err)
	}
	m.Set(fd, protoreflect.ValueOfEnum(num))
	return nil
}

// enumNumber resolves one enum value from its name or decimal number.
//
// A NAME must be declared: a name is what a typo looks like, and the error
// lists the accepted values. A NUMBER is a wire value, and an open (proto3)
// enum takes one it does not declare, as a JSON body does — the JSON wire
// carries enums as numbers, so a client built against a newer schema holds
// numbers this server has not heard of, and the same filter must not mean
// one thing in a POST body and a 400 on the URL of a GET. A closed enum
// keeps refusing an undeclared number, as protojson does.
func enumNumber(ed protoreflect.EnumDescriptor, raw string) (protoreflect.EnumNumber, error) {
	values := ed.Values()
	if v := values.ByName(protoreflect.Name(raw)); v != nil {
		return v.Number(), nil
	}
	if n, ok := jsonEnumNumber(raw); ok {
		if v := values.ByNumber(n); v != nil || !ed.IsClosed() {
			return n, nil
		}
	}
	return 0, fmt.Errorf("%q is not a value of %s (accepted: %s)",
		raw, ed.FullName(), enumValueList(ed))
}

// enumValueList renders the declared values for an error message as
// `NAME=number` pairs. Both spellings are accepted, and the NUMBER is
// what the JSON wire carries (restgw.Marshaller sets UseEnumNumbers),
// so a caller reading a response and then building a query needs to
// see the mapping — a list of bare names would leave them guessing why
// the `2` they just received is not in the accepted set.
func enumValueList(ed protoreflect.EnumDescriptor) string {
	values := ed.Values()
	out := make([]byte, 0, values.Len()*20)
	for i := 0; i < values.Len(); i++ {
		if i > 0 {
			out = append(out, ',', ' ')
		}
		v := values.Get(i)
		out = append(out, v.Name()...)
		out = append(out, '=')
		out = strconv.AppendInt(out, int64(v.Number()), 10)
	}
	return string(out)
}

// jsonNumber is the grammar of a JSON number token.
var jsonNumber = regexp.MustCompile(`^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$`)

// jsonEnumNumber reads raw as protojson reads an enum given as a JSON
// number: any spelling of the JSON number grammar that is an integer in
// int32 (`7`, `-0`, `1e2`, `1.0`), nothing else (`07`, `+7`, `1.5`). The
// query string and a JSON body then accept the same values.
func jsonEnumNumber(raw string) (protoreflect.EnumNumber, bool) {
	if !jsonNumber.MatchString(raw) {
		return 0, false
	}
	// A URL is the caller's: an exponent large enough to make big.Rat build
	// a number of millions of digits is refused before it does. No int32
	// needs one past 1e±40, except a zero.
	mant, exp, hasExp := strings.Cut(strings.ToLower(raw), "e")
	if hasExp {
		e, err := strconv.Atoi(exp)
		if err != nil || e > 40 || e < -40 {
			if strings.Trim(mant, "-0.") == "" {
				return 0, true
			}
			return 0, false
		}
	}
	// Exactly, not through a float: 1.0000000000000001 is no integer.
	r, ok := new(big.Rat).SetString(raw)
	if !ok || !r.IsInt() || !r.Num().IsInt64() {
		return 0, false
	}
	n := r.Num().Int64()
	if n < math.MinInt32 || n > math.MaxInt32 {
		return 0, false
	}
	return protoreflect.EnumNumber(n), true
}
