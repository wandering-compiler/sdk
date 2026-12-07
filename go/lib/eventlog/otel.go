package eventlog

import (
	"encoding/json"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// emitTelemetry writes one sampled record to the telemetry backend as an OTel
// log record (through package observx, which installs the sink: code
// generated for w17 0.2 and older), carrying the request's trace and span ids so the backend joins
// it to the span (a span cannot be added to once it ended). The body is the
// record as JSON — meta, the redacted request and response — decoded from
// the bytes the envelope already holds, so it is exactly what the stream
// carries. Runs in the batcher, off the request path.
func emitTelemetry(rec *Record, meta *w17pb.RequestEventMeta, req, resp []byte) {
	body := map[string]json.RawMessage{}
	if b, err := protojson.Marshal(meta); err == nil {
		body["meta"] = b
	}
	if rec.req != nil && len(req) > 0 {
		if b := redactedJSON(rec.req, req); b != nil {
			body["request"] = b
		}
	}
	if rec.resp != nil && len(resp) > 0 {
		if b := redactedJSON(rec.resp, resp); b != nil {
			body["response"] = b
		}
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return
	}
	emit := otelhook.EmitRequestLog
	if emit == nil {
		return
	}
	attrs := []otelhook.KV{
		{Key: "w17.request.domain", Value: rec.s.r.domain},
		{Key: "w17.request.api", Value: apiToken(rec.s.api)},
		{Key: "w17.request.method", Value: rec.method.FullName},
		{Key: "w17.request.grpc_code", Value: int(rec.grpcCode)},
		{Key: "w17.request.duration_us", Value: rec.dur.Microseconds()},
	}
	if rec.httpStatus != 0 {
		attrs = append(attrs, otelhook.KV{Key: "http.response.status_code", Value: int(rec.httpStatus)})
	}
	emit(otelhook.RequestLog{Start: rec.start, Body: string(raw), Attrs: attrs, Span: rec.span})
}

// redactedJSON renders the redacted bytes of a message of m's type.
func redactedJSON(m proto.Message, b []byte) json.RawMessage {
	view := m.ProtoReflect().New().Interface()
	if proto.Unmarshal(b, view) != nil {
		return nil
	}
	out, err := protojson.MarshalOptions{UseProtoNames: true}.Marshal(view)
	if err != nil {
		return nil
	}
	return out
}
