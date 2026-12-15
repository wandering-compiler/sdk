package restgw

import (
	"math"
	"math/rand"
	"runtime"
	"strconv"
	"strings"
	"testing"

	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// The fast path's one promise, value by value: what a JSONDecoder method
// takes, protojson takes too, as the same value. (What it declines is the
// reflective path's to answer, so declining more is allowed — but each
// form the generated clients send must be taken, or the fast path buys
// nothing; the "must take" lists pin those.)

// decodeOne runs read over value as the whole body and reports what it
// read, or false when it declined.
func decodeOne[T any](value string, read func(*JSONDecoder) T) (T, bool) {
	d := NewJSONDecoder([]byte(value))
	v := read(&d)
	return v, d.End() == nil
}

// wkt pairs a decoder method with the well-known type protojson decodes the
// same JSON value into (a wrapper is read with the field's scalar rules).
type wkt struct {
	name string
	read func(*JSONDecoder) proto.Message
	zero func() proto.Message
}

var wkts = []wkt{
	{"int32", func(d *JSONDecoder) proto.Message { return wrapperspb.Int32(d.Int32()) }, func() proto.Message { return &wrapperspb.Int32Value{} }},
	{"int64", func(d *JSONDecoder) proto.Message { return wrapperspb.Int64(d.Int64()) }, func() proto.Message { return &wrapperspb.Int64Value{} }},
	{"uint32", func(d *JSONDecoder) proto.Message { return wrapperspb.UInt32(d.Uint32()) }, func() proto.Message { return &wrapperspb.UInt32Value{} }},
	{"uint64", func(d *JSONDecoder) proto.Message { return wrapperspb.UInt64(d.Uint64()) }, func() proto.Message { return &wrapperspb.UInt64Value{} }},
	{"float", func(d *JSONDecoder) proto.Message { return wrapperspb.Float(d.Float32()) }, func() proto.Message { return &wrapperspb.FloatValue{} }},
	{"double", func(d *JSONDecoder) proto.Message { return wrapperspb.Double(d.Float64()) }, func() proto.Message { return &wrapperspb.DoubleValue{} }},
	{"bool", func(d *JSONDecoder) proto.Message { return wrapperspb.Bool(d.Bool()) }, func() proto.Message { return &wrapperspb.BoolValue{} }},
	{"string", func(d *JSONDecoder) proto.Message { return wrapperspb.String(d.String()) }, func() proto.Message { return &wrapperspb.StringValue{} }},
	{"bytes", func(d *JSONDecoder) proto.Message { return wrapperspb.Bytes(d.Bytes()) }, func() proto.Message { return &wrapperspb.BytesValue{} }},
	{"timestamp", func(d *JSONDecoder) proto.Message { return d.Timestamp() }, func() proto.Message { return &timestamppb.Timestamp{} }},
	{"duration", func(d *JSONDecoder) proto.Message { return d.Duration() }, func() proto.Message { return &durationpb.Duration{} }},
}

// checkValue fails t when the decoder took value as something protojson
// does not take, or as another value.
func checkValue(t *testing.T, w wkt, value string) (taken bool) {
	t.Helper()
	got, ok := decodeOne(value, w.read)
	want := w.zero()
	perr := protojson.Unmarshal([]byte(value), want)
	if !ok {
		return false
	}
	if perr != nil {
		t.Fatalf("%s %q: the fast path took it as %v; protojson refuses: %v", w.name, value, got, perr)
	}
	if !proto.Equal(got, want) && !bothNaN(got, want) {
		t.Fatalf("%s %q: the fast path read %v, protojson %v", w.name, value, got, want)
	}
	return true
}

func bothNaN(a, b proto.Message) bool {
	switch x := a.(type) {
	case *wrapperspb.DoubleValue:
		return math.IsNaN(x.GetValue()) && math.IsNaN(b.(*wrapperspb.DoubleValue).GetValue())
	case *wrapperspb.FloatValue:
		return math.IsNaN(float64(x.GetValue())) && math.IsNaN(float64(b.(*wrapperspb.FloatValue).GetValue()))
	}
	return false
}

func TestJSONDecoder_ValuesMatchProtojson(t *testing.T) {
	mustTake := map[string][]string{
		"int32":     {"0", "-1", "2147483647", "-2147483648", `"12"`, `"-7"`},
		"int64":     {"9007199254740993", `"9223372036854775807"`, `"-9223372036854775808"`, "-0"},
		"uint32":    {"4294967295", `"5"`},
		"uint64":    {`"18446744073709551615"`, "18446744073709551615"},
		"float":     {"1.5", "-0", "3e38", `"NaN"`, `"Infinity"`, `"-Infinity"`, `"2.5"`},
		"double":    {"1e308", "0.1", "-2.5e-10", `"1e2"`, "5"},
		"bool":      {"true", "false"},
		"string":    {`""`, `"x"`, `"é€😀"`, `"a\"b\\c\/d\b\f\n\r\t"`, `"\u00e9\u20ac\u0000"`},
		"bytes":     {`""`, `"aGVsbG8="`, `"aGVsbG8"`, `"-_-_"`, `"+/+/"`},
		"timestamp": {`"2026-12-15T10:11:12Z"`, `"2026-12-15T10:11:12.123456789Z"`, `"2026-12-15T10:11:12+01:00"`, `"0001-01-01T00:00:00Z"`, `"9999-12-31T23:59:59.999999999Z"`},
		"duration":  {`"1s"`, `"-1.5s"`, `"0.000000001s"`, `"+3s"`, `".5s"`, `"315576000000s"`, `"-0.1s"`},
	}
	for _, w := range wkts {
		for _, v := range mustTake[w.name] {
			if !checkValue(t, w, v) {
				t.Errorf("%s %q: declined — a form the clients send must be taken by the fast path", w.name, v)
			}
		}
	}
	// Forms it may decline or take, but never take differently.
	edges := []string{
		"", " ", "1.0", "1e2", "1E+2", "01", "-", "+1", "0x10", "1.", ".5", "1e", "NaN", "Infinity",
		`"1.0"`, `"1e2"`, `" 1"`, `"1 "`, `"+1"`, `"-0"`, `""`, `"1"`, `"0x1"`,
		"2147483648", "-2147483649", "4294967296", "18446744073709551616", "-1", `"-1"`,
		"1e39", "3.5e38", `"1e400"`, "1e400", "true", "false", "null", "tru", "nul",
		`"\ud83d\ude00"`, `"\ud800"`, `"\x"`, "\"a\x01\"", "\"\xff\"", "\"\xc3\x28\"", `"abc`,
		`"aGVsbG8=="`, `"a"`, `"ab=c"`, `"YQ"`, `"YQ="`, `"YQ=="`,
		`"2026-12-15T10:11:12.1234567891Z"`, `"2026-12-15 10:11:12Z"`, `"10000-01-01T00:00:00Z"`, `"2026-12-15T10:11:12z"`,
		`"1"`, `"s"`, `"1.s"`, `"1.0000000001s"`, `"315576000001s"`, `"-.s"`, `"00s"`, `"1 s"`,
		"[]", "{}", `["x"]`, "1 2", "1,", `"x"x`,
	}
	for _, w := range wkts {
		for _, v := range edges {
			checkValue(t, w, v)
		}
	}
}

// Random values over the bytes that decide a JSON scalar's reading.
func TestJSONDecoder_ValuesDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(4))
	alphabet := []string{"0", "1", "9", "5", "-", "+", ".", "e", "E", `"`, `"`, " ", "\\", "u", "0", "a", "s", "T", "Z", ":", "=", "/", "_", "N", "a", "n", "\xc3", "\xa9", "x", "2026-12-15T10:11:12", "00", "\\u00e9"}
	taken := 0
	for i := 0; i < 80000; i++ {
		var b strings.Builder
		if rng.Intn(2) == 0 {
			b.WriteByte('"')
		}
		for n := rng.Intn(9); n > 0; n-- {
			b.WriteString(alphabet[rng.Intn(len(alphabet))])
		}
		if rng.Intn(2) == 0 {
			b.WriteByte('"')
		}
		v := b.String()
		for _, w := range wkts {
			if checkValue(t, w, v) {
				taken++
			}
		}
	}
	if taken == 0 {
		t.Fatal("the fast path took no random value at all: the test exercises nothing")
	}
}

func FuzzJSONDecoderValues(f *testing.F) {
	for _, s := range []string{"1", `"1"`, "1.5", `"aGk="`, `"2026-12-15T10:11:12Z"`, `"1.5s"`, `"xé"`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, v string) {
		for _, w := range wkts {
			checkValue(t, w, v)
		}
	})
}

// An enum: a number, a value name, or a string holding a canonical number.
func TestJSONDecoder_EnumMatchesTheReflectivePath(t *testing.T) {
	ed := healthpb.HealthCheckResponse_SERVING.Descriptor()
	for _, c := range []struct {
		v    string
		take bool
	}{
		{"1", true}, {"7", true}, {"-3", true}, {`"SERVING"`, true}, {`"NOT_SERVING"`, true}, {`"2"`, true}, {`"-0"`, true},
		{`"+2"`, false}, {`"02"`, false}, {"1.0", false}, {"2147483648", false}, {`"serving"`, false}, {`" 1"`, false},
	} {
		got, ok := decodeOne(c.v, func(d *JSONDecoder) int32 { return d.Enum(ed) })
		if ok != c.take {
			t.Errorf("enum %s: taken=%v, want %v", c.v, ok, c.take)
			continue
		}
		if !ok {
			continue
		}
		var want healthpb.HealthCheckResponse
		if err := UnmarshalProtoReflective([]byte(`{"status":`+c.v+`}`), &want); err != nil {
			t.Errorf("enum %s: taken as %d; the reflective path refuses: %v", c.v, got, err)
			continue
		}
		if int32(want.GetStatus()) != got {
			t.Errorf("enum %s: fast %d, reflective %d", c.v, got, want.GetStatus())
		}
	}
}

// The scanner's structure: objects, arrays, keys, nulls, skipping, the end.
func TestJSONDecoder_Structure(t *testing.T) {
	read := func(body string) (keys []string, ok bool) {
		d := NewJSONDecoder([]byte(body))
		if d.ObjectStart() {
			for d.NextKey() {
				keys = append(keys, d.Key())
				if d.Null() {
					continue
				}
				d.SkipValue()
			}
		}
		return keys, d.End() == nil
	}
	for _, c := range []struct {
		body string
		ok   bool
		keys string
	}{
		{`{}`, true, ""},
		{` { } `, true, ""},
		{`{"a":1,"b":[1,{"c":null}],"d":null}`, true, "a,b,d"},
		{"{\n\t\"a\" : \"x\" }\r\n", true, "a"},
		{`{"a":1,}`, false, ""},
		{`{,"a":1}`, false, ""},
		{`{"a":1 "b":2}`, false, ""},
		{`{"a" 1}`, false, ""},
		{`{"a":1}x`, false, ""},
		{`{"a":1}{}`, false, ""},
		{`{"a":[1,]}`, false, ""},
		{`{"a":[,1]}`, false, ""},
		{`{"a\u0062":1}`, false, ""}, // an escape in a key declines
		{`{"a":nul}`, false, ""},
		{`{"a":01}`, false, ""},
		{`{"a":{"b":1}`, false, ""},
		{`[]`, false, ""},
		{``, false, ""},
		{`{"a":"\ud800"}`, false, ""},
	} {
		keys, ok := read(c.body)
		if ok != c.ok {
			t.Errorf("%q: ok=%v, want %v", c.body, ok, c.ok)
			continue
		}
		if ok && strings.Join(keys, ",") != c.keys {
			t.Errorf("%q: keys %v, want %s", c.body, keys, c.keys)
		}
	}
	deep := strings.Repeat(`{"a":`, maxFastDepth+1) + "1" + strings.Repeat("}", maxFastDepth+1)
	if _, ok := read(deep); ok {
		t.Error("a body nested past maxFastDepth was taken")
	}
}

func TestJSONDecoder_Discriminator(t *testing.T) {
	for _, c := range []struct {
		body, want string
		ok         bool
	}{
		{`{"w17_discriminator":"contact","email":"x"}`, "contact", true},
		{`{"email":"x","w17_discriminator":"contact"}`, "contact", true},
		{`{"email":"x"}`, "", false},
		{`{"w17_discriminator":1}`, "", false},
		{`{"w17_discriminator":"c\u006f"}`, "", false},
		// The pre-read stops at the discriminator: what follows it is the
		// decode's to read (and to decline, as it declines this comma).
		{`{"w17_discriminator":"contact",}`, "contact", true},
		{`{"email":"x\"}","w17_discriminator":"contact"}`, "contact", true},
		{`{"a":{"w17_discriminator":"no"},"b":["}",{"c":1}],"w17_discriminator":"contact"}`, "contact", true},
		{`{"email":"x`, "", false},
		{`{"a":{"b":1`, "", false},
	} {
		d := NewJSONDecoder([]byte(c.body))
		got, ok := d.Discriminator()
		if got != c.want || ok != c.ok {
			t.Errorf("%s: %q %v, want %q %v", c.body, got, ok, c.want, c.ok)
		}
		if d.pos != 0 || d.Failed() {
			t.Errorf("%s: the pre-read moved the decoder (pos %d, failed %v)", c.body, d.pos, d.Failed())
		}
	}
}

// healthCheckRequestJSON is a hand-written unmarshaler of the shape the
// generator emits, for the plumbing tests below.
func healthCheckRequestJSON(data []byte, mm proto.Message) error {
	m := mm.(*healthpb.HealthCheckRequest)
	d := NewJSONDecoder(data)
	if d.ObjectStart() {
		for d.NextKey() {
			switch d.Key() {
			case "service":
				if d.Null() {
					continue
				}
				m.Service = d.String()
			default:
				d.Fail()
			}
		}
	}
	return d.End()
}

func withHealthCheckUnmarshaler(t *testing.T, served *int) {
	t.Helper()
	name := (&healthpb.HealthCheckRequest{}).ProtoReflect().Descriptor().FullName()
	RegisterJSONUnmarshaler(name, func(data []byte, m proto.Message) error {
		err := healthCheckRequestJSON(data, m)
		if err == nil && served != nil {
			*served++
		}
		return err
	})
	t.Cleanup(func() { delete(jsonUnmarshalers, name) })
}

// UnmarshalProto serves a body the generated unmarshaler takes through it,
// and any other through the reflective path, with its error: the same
// answer either way.
func TestUnmarshalProto_GeneratedThenReflective(t *testing.T) {
	served := 0
	withHealthCheckUnmarshaler(t, &served)
	for _, c := range []struct {
		body   string
		fast   bool
		errSub string
	}{
		{`{"service":"a"}`, true, ""},
		{`{"service":null}`, true, ""},
		{` {"service":"\u00e9"} `, true, ""},
		{`{"service":1}`, false, "invalid value for string field service"},
		{`{"service":"a"`, false, "unexpected EOF"},
		{`{"service":"a","service":"b"}`, false, `field "service" given twice`},
		{`{"srv":"a"}`, false, `unknown field "srv"`},
		{`{"service":"\ud83d\ude00"}`, false, ""}, // declined, taken reflectively
		{"null", false, ""},
		{"", false, ""},
	} {
		served = 0
		var fast, refl healthpb.HealthCheckRequest
		ferr := UnmarshalProto([]byte(c.body), &fast)
		rerr := UnmarshalProtoReflective([]byte(c.body), &refl)
		if (ferr == nil) != (rerr == nil) || (ferr != nil && ferr.Error() != rerr.Error()) {
			t.Errorf("%s: UnmarshalProto %v, reflective %v", c.body, ferr, rerr)
		}
		if c.errSub != "" && (ferr == nil || !strings.Contains(ferr.Error(), c.errSub)) {
			t.Errorf("%s: error %v, want it to name %q", c.body, ferr, c.errSub)
		}
		if ferr == nil && !proto.Equal(&fast, &refl) {
			t.Errorf("%s: fast %v, reflective %v", c.body, &fast, &refl)
		}
		if (served == 1) != c.fast {
			t.Errorf("%s: served by the generated unmarshaler %d times, want fast=%v", c.body, served, c.fast)
		}
	}
	// A form is never the generated unmarshaler's.
	served = 0
	var m healthpb.HealthCheckRequest
	if err := unmarshalProto([]byte(`{"service":"a"}`), &m, true, true); err != nil || m.GetService() != "a" || served != 0 {
		t.Errorf("form: %v %v served=%d", err, &m, served)
	}
}

// What the decode of a body costs: the reflective path's rewrites and
// protojson against the generated unmarshaler, which keeps only the string.
func TestUnmarshalProto_GeneratedAllocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	withHealthCheckUnmarshaler(t, nil)
	body := []byte(`{"service":"notes.v1.NoteService"}`)
	var m healthpb.HealthCheckRequest
	fast := testing.AllocsPerRun(500, func() { _ = UnmarshalProto(body, &m) })
	refl := testing.AllocsPerRun(500, func() { _ = UnmarshalProtoReflective(body, &m) })
	if fast > 1 {
		t.Errorf("generated unmarshaler: %v allocations, want at most 1 (the string)", fast)
	}
	t.Logf("allocs: reflective %v, generated %v", refl, fast)
	_ = strconv.Itoa
}

// nodeJSON is a hand-written unmarshaler of the shape the generator emits
// for a message whose collapsed oneof has a message arm of its own type,
//
//	message Node { string text = 1; oneof sel { Node node = 2; } }
//
// so a body nests arms in arms, each found by its Discriminator pre-read.
func nodeJSON(d *JSONDecoder, disc bool) {
	if !d.ObjectStart() {
		return
	}
	for d.NextKey() {
		switch d.Key() {
		case "text":
			if d.Null() {
				continue
			}
			_ = d.String()
		case "sel":
			if d.Null() {
				continue
			}
			switch d.Peek() {
			case '{':
				switch arm, _ := d.Discriminator(); arm {
				case "node":
					nodeJSON(d, true)
				default:
					d.Fail()
				}
			default:
				d.Fail()
			}
		default:
			if disc && d.Key() == DiscriminatorKey {
				d.SkipValue()
				continue
			}
			d.Fail()
		}
	}
}

// nodeBody is depth Nodes nested arm in arm, the innermost carrying a
// string of n escaped characters; the discriminator first or last.
func nodeBody(depth, n int, discLast bool) []byte {
	var b strings.Builder
	for i := 0; i < depth; i++ {
		switch {
		case i == 0:
			b.WriteString(`{"sel":`)
		case discLast:
			b.WriteString(`{"text":"t","sel":`)
		default:
			b.WriteString(`{"w17_discriminator":"node","text":"t","sel":`)
		}
	}
	b.WriteString(`{"text":"` + strings.Repeat(`\u00e9`, n) + `"`)
	if depth > 0 {
		b.WriteString(`,"w17_discriminator":"node"`)
	}
	b.WriteString("}")
	for i := 0; i < depth; i++ {
		if i < depth-1 && discLast {
			b.WriteString(`,"w17_discriminator":"node"`)
		}
		b.WriteString("}")
	}
	return []byte(b.String())
}

// decodeNode decodes body, reporting whether it was taken, the bytes the
// pre-reads stepped over, and the bytes the decode allocated.
func decodeNode(body []byte) (taken bool, scanned int, alloc uint64) {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	d := NewJSONDecoder(body)
	nodeJSON(&d, false)
	taken = d.End() == nil
	runtime.ReadMemStats(&after)
	return taken, d.scanned, after.TotalAlloc - before.TotalAlloc
}

// TestJSONDecoder_DiscriminatorIsLinear: a body of collapsed arms nested
// in arms — up to the fast path's depth limit, with a long escaped string
// at the bottom — costs the decode work and allocation in proportion to
// the body, not to the body times its depth. The pre-reads step over at
// most maxDiscriminatorScan times the body together, allocate nothing (the
// innermost string's unescape and copy are the decode's own), and a body
// that would need more is declined to the reflective path; one a client
// writes (a few levels, the discriminator first or last) is still taken.
func TestJSONDecoder_DiscriminatorIsLinear(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	for _, n := range []int{1 << 16, 1 << 18} {
		for _, discLast := range []bool{false, true} {
			body := nodeBody(maxFastDepth-2, n, discLast)
			taken, scanned, alloc := decodeNode(body)
			t.Logf("n=%d last=%v: %d bytes, taken %v, pre-reads stepped over %d, allocated %d", n, discLast, len(body), taken, scanned, alloc)
			if scanned > (maxDiscriminatorScan+1)*len(body) {
				t.Errorf("n=%d last=%v: the pre-reads stepped over %d bytes of a %d-byte body", n, discLast, scanned, len(body))
			}
			// The innermost string, unescaped (a third of its text) into a
			// growing array and copied once: under twice the body. (Before
			// the bound, each level's pre-read unescaped it again: the
			// depth times that.)
			if ceiling := 2*uint64(len(body)) + 64<<10; alloc > ceiling {
				t.Errorf("n=%d last=%v: the decode allocated %d bytes for a %d-byte body (ceiling %d)", n, discLast, alloc, len(body), ceiling)
			}
			if !discLast && !taken {
				t.Errorf("n=%d: the discriminator-first body was declined", n)
			}
		}
	}
	for depth := 1; depth <= 3; depth++ {
		if taken, _, _ := decodeNode(nodeBody(depth, 1<<12, true)); !taken {
			t.Errorf("depth %d, discriminator last: declined", depth)
		}
	}
}
