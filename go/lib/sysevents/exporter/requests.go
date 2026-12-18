package exporter

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// RequestView reads system events as REQUEST RECORDS: the shape the
// gateway's request stream gave marketing and audit integrations
// (w17.RequestEventMeta — the method, route, status, timing, the caller,
// the client and its UTM tags), for an exporter of a purpose. It is what the
// deprecated lib/eventlog adapter hands its consumers, so an exporter
// ported from a MarketingConsumer or an AuditConsumer reads exactly the
// records it read.
//
// A call becomes a record when
//
//   - without Sources: it is a gateway call (rest, rpc, cli, mcp, admin)
//     recorded for the view's purpose;
//   - with Sources: the list selects it, and it entered by a gateway surface
//     (its chain's root); a gateway call still needs the purpose, an inner
//     call counts as of the purpose;
//
// and, for marketing, a signed-in user made it.
//
// A record's id is derived from the event's trace and span ids: a
// redelivered batch carries the same ids, so a consumer deduplicating on it
// holds.
type RequestView struct {
	purpose Purpose
	domain  string
	auth    AuthFields
	sources subscriber.Sources
}

// NewRequestView is the view of purpose's records of the host's domain;
// sources as [Declaration.Sources] ("" for the gateway calls of the
// purpose).
func NewRequestView(host Host, purpose Purpose, sources string) (*RequestView, error) {
	if purpose != PurposeMarketing && purpose != PurposeAudit {
		return nil, errors.New("exporter: a request view needs a purpose (marketing or audit)")
	}
	if host.Domain == "" {
		return nil, errors.New("exporter: a request view needs the domain it reads")
	}
	s, err := subscriber.ParseSources(sources)
	if err != nil {
		return nil, err
	}
	return &RequestView{purpose: purpose, domain: host.Domain, auth: host.Auth, sources: s}, nil
}

// RequestRecord is one call as a request record.
type RequestRecord struct {
	// Meta is the record: never nil.
	Meta *w17pb.RequestEventMeta
	// Subject is the surface the request entered by,
	// `w17.requests.<domain>.<api>` (cli reads as rpc).
	Subject string
	// Request and Response are the event's redacted bodies; nil when the
	// exporter does not read Bodies, or the body was not recorded.
	Request, Response proto.Message
}

// RequestGroup is a batch's records of one subject, in recorded order.
type RequestGroup struct {
	Subject string
	Records []RequestRecord
}

// Groups are the batch's records, one group per subject in the order the
// subjects first appear — how the request stream delivered them.
func (v *RequestView) Groups(b Batch) []RequestGroup {
	var out []RequestGroup
	at := map[string]int{}
	for i := 0; i < b.Len(); i++ {
		rec, ok := v.Record(b.Event(i))
		if !ok {
			continue
		}
		j, seen := at[rec.Subject]
		if !seen {
			j = len(out)
			at[rec.Subject] = j
			out = append(out, RequestGroup{Subject: rec.Subject})
		}
		out[j].Records = append(out[j].Records, rec)
	}
	return out
}

// Record is ev as a record of the view; false when it is not one.
func (v *RequestView) Record(ev Event) (RequestRecord, bool) {
	raw := ev.Raw()
	edge := raw.GetEdge()
	var api w17pb.RequestApi
	if v.sources.IsZero() {
		// The default: the edge calls, as the request stream recorded.
		if api = apiOf(raw.GetOrigin()); edge == nil || api == w17pb.RequestApi_REQUEST_API_UNSPECIFIED {
			return RequestRecord{}, false
		}
	} else {
		// The exporter's choice, by origin and chain; the record is of the
		// surface the request entered by.
		if !v.sources.Selects(raw) {
			return RequestRecord{}, false
		}
		if api = apiOf(subscriber.Root(raw)); api == w17pb.RequestApi_REQUEST_API_UNSPECIFIED {
			return RequestRecord{}, false
		}
	}
	meta := &w17pb.RequestEventMeta{
		Id:               RecordID(raw.GetTraceId(), raw.GetSpanId()),
		Api:              api,
		Domain:           v.domain,
		Method:           ev.Method(),
		Route:            edge.GetRoute(),
		HttpStatus:       int32(edge.GetHttpStatus()), //nolint:gosec // G115: an HTTP status is small.
		GrpcCode:         int32(raw.GetCode()),        //nolint:gosec // G115: a gRPC code is small.
		Start:            timestamppb.New(time.Unix(0, raw.GetStartUnixNano())),
		DurationMicros:   raw.GetDurationNanos() / 1000,
		MarketingConsent: edgeConsent(edge),
		TraceId:          hex.EncodeToString(raw.GetTraceId()),
		RequestId:        edge.GetRequestId(),
		MessagesSent:     int64(raw.GetMessagesOut()),
		MessagesReceived: int64(raw.GetMessagesIn()),
		Truncated:        len(raw.GetTruncated()) > 0,
		TruncatedPaths:   slices.Clone(raw.GetTruncated()), // the event is shared by every exporter
	}
	caller(meta, raw.GetMetadata(), v.auth)
	if cl := edge.GetClient(); cl != nil {
		meta.Client = &w17pb.RequestClient{Ip: cl.GetIp(), UserAgent: cl.GetUserAgent(), Referrer: cl.GetReferrer(), Utm: utmNames(cl.GetUtm())}
	}
	purposes := edge.GetPurposes()
	if edge == nil {
		// An inner call the view's Sources chose: of its purpose.
		purposes = []syseventspb.Purpose{v.purpose.wire()}
	}
	for _, p := range purposes {
		switch p {
		case syseventspb.Purpose_PURPOSE_AUDIT:
			meta.Purposes = append(meta.Purposes, w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT)
		case syseventspb.Purpose_PURPOSE_MARKETING:
			// Marketing records signed-in calls only.
			if meta.GetUserId() != "" {
				meta.Purposes = append(meta.Purposes, w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING)
			}
		}
	}
	if !slices.Contains(meta.GetPurposes(), requestPurpose(v.purpose)) {
		return RequestRecord{}, false
	}
	return RequestRecord{Meta: meta, Subject: Subject(v.domain, api), Request: ev.Request(), Response: ev.Response()}, true
}

// Subject is a surface's subject, `w17.requests.<domain>.<api>`.
func Subject(domain string, api w17pb.RequestApi) string {
	return "w17.requests." + domain + "." + strings.ToLower(strings.TrimPrefix(api.String(), "REQUEST_API_"))
}

// RecordID is a record's id: a UUID (version 8) derived from the event's
// trace and span ids, the same on every delivery of the event.
func RecordID(traceID, spanID []byte) []byte {
	h := sha256.New()
	h.Write([]byte("w17-sysevents-record\x00"))
	h.Write(traceID)
	h.Write([]byte{0})
	h.Write(spanID)
	id := h.Sum(nil)[:16]
	id[6] = id[6]&0x0f | 0x80 // version 8
	id[8] = id[8]&0x3f | 0x80 // RFC 4122 variant
	return id
}

func requestPurpose(p Purpose) w17pb.RequestPurpose {
	switch p {
	case PurposeMarketing:
		return w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING
	case PurposeAudit:
		return w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT
	}
	return w17pb.RequestPurpose_REQUEST_PURPOSE_UNSPECIFIED
}

// apiOf is the request stream's surface of an edge origin; a CLI's calls
// reach the gateway's RPC surface.
func apiOf(origin string) w17pb.RequestApi {
	switch origin {
	case sysevents.OriginREST:
		return w17pb.RequestApi_REQUEST_API_REST
	case sysevents.OriginRPC, sysevents.OriginCLI:
		return w17pb.RequestApi_REQUEST_API_RPC
	case sysevents.OriginMCP:
		return w17pb.RequestApi_REQUEST_API_MCP
	case sysevents.OriginAdmin:
		return w17pb.RequestApi_REQUEST_API_ADMIN
	}
	return w17pb.RequestApi_REQUEST_API_UNSPECIFIED
}

// edgeConsent is the consent the edge read (nil: none, or no edge).
func edgeConsent(e *syseventspb.Edge) *bool {
	if e == nil {
		return nil
	}
	return e.MarketingConsent
}

// utmNames are the utm parameters by the names the request stream used:
// without the `utm_` prefix.
func utmNames(utm map[string]string) map[string]string {
	if len(utm) == 0 {
		return nil
	}
	out := make(map[string]string, len(utm))
	for k, v := range utm {
		out[strings.TrimPrefix(k, "utm_")] = v
	}
	return out
}

// caller fills the caller from the event's verified metadata: user_id,
// membership_kind and (when the edge did not set it) marketing_consent
// from the stamped auth response, the organization from the stamped
// `x-w17-scope-org_id` (else the response's scopes), and a private
// surface's calling domain.
func caller(meta *w17pb.RequestEventMeta, md map[string]string, auth AuthFields) {
	if v := md["x-w17-caller"]; v != "" {
		meta.CallerService = v
	} else if v := md["x-w17-caller-domain"]; v != "" {
		meta.CallerService = v
	}
	org := md["x-w17-scope-org_id"]
	raw, err := base64.StdEncoding.DecodeString(md["x-w17-user"])
	if err != nil || len(raw) == 0 {
		meta.OrgId = org
		return
	}
	consentKnown := meta.MarketingConsent != nil
	kind, consent, scopes := protowire.Number(auth.MembershipKind), protowire.Number(auth.MarketingConsent), protowire.Number(auth.Scopes)
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			break
		}
		raw = raw[n:]
		switch {
		case num == 2 && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			meta.UserId = string(b)
			raw = raw[n:]
			continue
		case kind != 0 && num == kind && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			meta.MembershipKind = string(b)
			raw = raw[n:]
			continue
		case !consentKnown && consent != 0 && num == consent && typ == protowire.VarintType:
			x, n := protowire.ConsumeVarint(raw)
			if n < 0 {
				return
			}
			v := x != 0
			meta.MarketingConsent = &v
			raw = raw[n:]
			continue
		case org == "" && scopes != 0 && num == scopes && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			if k, v := mapEntry(b); k == "org_id" && v != "" {
				org = v
			}
			raw = raw[n:]
			continue
		}
		n = protowire.ConsumeFieldValue(num, typ, raw)
		if n < 0 {
			break
		}
		raw = raw[n:]
	}
	if !consentKnown && consent != 0 && meta.MarketingConsent == nil {
		f := false // declared, unset: proto3's false
		meta.MarketingConsent = &f
	}
	meta.OrgId = org
}

// mapEntry is a map<string,string> entry's key and value.
func mapEntry(b []byte) (key, val string) {
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return
		}
		b = b[n:]
		if typ != protowire.BytesType {
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return
			}
			b = b[n:]
			continue
		}
		v, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return
		}
		b = b[n:]
		switch num {
		case 1:
			key = string(v)
		case 2:
			val = string(v)
		}
	}
	return
}
