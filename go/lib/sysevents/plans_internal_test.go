package sysevents

import "github.com/wandering-compiler/sdk/go/lib/redact"

// The tests record wrappers (google.protobuf.StringValue, Int64Value) as
// requests and responses. A recorder writes only a message whose type has a
// redaction plan — generated types register theirs at init — and the
// well-known wrappers have none, so the tests give these two one that
// leaves nothing out. Every other unplanned type (BoolValue, say) stays
// unplanned: deny by default is tested with it.
func init() {
	redact.Register(map[string]redact.Plan{
		"google.protobuf.StringValue": {},
		"google.protobuf.Int64Value":  {},
		// A list page as a response (allocs_internal_test.go): repeated
		// nested messages with maps, nothing sensitive.
		"w17.sysevents.MetricsSnapshot": {},
		"w17.sysevents.MetricSeries":    {},
		"w17.sysevents.HistogramData":   {},
	})
}
