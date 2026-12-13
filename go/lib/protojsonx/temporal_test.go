package protojsonx_test

import (
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/lib/protojsonx"
	timepb "github.com/wandering-compiler/sdk/go/pb/w17/time"
)

func TestTemporal_StringsInAndOut(t *testing.T) {
	desc := (&timepb.DateRange{}).ProtoReflect().Descriptor()
	in, err := protojsonx.TemporalIn([]byte(`{"start":"2026-01-01","end":"2026-02-01"}`), desc)
	if err != nil {
		t.Fatal(err)
	}
	var r timepb.DateRange
	if err := protojson.Unmarshal(in, &r); err != nil {
		t.Fatalf("%s: %v", in, err)
	}
	if !proto.Equal(&r, &timepb.DateRange{Start: &timepb.Date{Year: 2026, Month: 1, Day: 1}, End: &timepb.Date{Year: 2026, Month: 2, Day: 1}}) {
		t.Fatalf("decoded %v", &r)
	}
	raw, _ := protojson.MarshalOptions{UseProtoNames: true}.Marshal(&r)
	out, err := protojsonx.TemporalOut(raw, desc)
	if err != nil || string(out) != `{"end":"2026-02-01","start":"2026-01-01"}` {
		t.Fatalf("out %s %v", out, err)
	}
	if _, err := protojsonx.TemporalIn([]byte(`{"start":"2026-02-30"}`), desc); err == nil || !strings.Contains(err.Error(), "start") {
		t.Errorf("a bad date: %v", err)
	}
	if got := string(protojsonx.AppendTemporalJSON(nil, &r)); got != `{"start":"2026-01-01","end":"2026-02-01"}` {
		t.Errorf("append %s", got)
	}
	z := &timepb.ZonedDateTime{Instant: timestamppb.New(time.Date(2026, 12, 13, 9, 0, 0, 0, time.UTC)), TimeZone: "Europe/Prague"}
	if got := string(protojsonx.AppendTemporalJSON(nil, z)); got != `"2026-12-13T10:00:00+01:00[Europe/Prague]"` {
		t.Errorf("zoned %s", got)
	}
	if got := string(protojsonx.AppendTemporalJSON(nil, &timepb.TimeOfDay{})); got != `"00:00:00"` {
		t.Errorf("midnight %s", got)
	}
}
