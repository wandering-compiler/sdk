package eventlog

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/lib/sysevents"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	syseventspb "github.com/wandering-compiler/sdk/go/pb/w17/sysevents"
)

// The compatibility adapter: on the 0.3 contract the request event stream
// is retired, and every node records the calls it serves as system events
// (package sysevents), read by ONE subscriber per domain (package
// subscriber). A consumer written against this package — a
// [MarketingConsumer], an [AuditConsumer], registered on [Consumers] — keeps
// working unchanged: the adapter hands it the edge events of its purpose as
// the [ConsumedBatch] it always read.
//
// What changes underneath: a record is built from a system event, so its
// meta carries no envelope numbers (request_field, response_field); it is
// truncated (truncated, truncated_paths) when the recorder cut a body to
// the record's ceiling (sysevents.RecordCeiling); its Request and Response
// are the subscriber's redacted messages, RequestRaw and ResponseRaw their
// encoding — nil for a body not recorded (SystemEvent.omitted): an edge
// call records its request for its purpose, its response only when the
// method records it. Its id is derived
// from the event's trace and span ids, so a redelivered batch carries the
// same ids and a consumer's deduplication on the record id holds.

// SystemEventsOptions configure the adapter.
type SystemEventsOptions struct {
	// Domain is the domain whose events the subscriber reads: the records'
	// domain and their subject (w17.requests.<domain>.<api>).
	Domain string
	// Auth are the auth response's fields the caller is read from (the
	// response the gateway stamps as x-w17-user): its membership_kind, its
	// marketing_consent when the event carries none, its scopes when the
	// organization is not stamped. user_id is field 2 by contract.
	Auth AuthFields
	// Sources, when set, are the calls the consumer reads instead of the
	// edge calls of its purpose: an edge call it selects still needs the
	// purpose (the surface's or the method's), an inner call it selects
	// (storage, business, … under an edge, by its chain) counts as of the
	// consumer's purpose — choosing it is the opt-in. Either way the call
	// must have entered by an edge (its chain's root names a gateway
	// surface: the record's api and subject), and a marketing record must
	// be a signed-in user's. [Consumers.SystemEvents] sets it from each
	// [SourcedConsumer].
	Sources subscriber.Sources
}

// MarketingSystemEvents is c as a system-event consumer: the edge events
// recorded for marketing, signed-in ones only, on the subjects given (none:
// every subject).
//
// Generated-code runtime: like the sysevents subscriber it registers on, it
// carries no compatibility promise (the SDK's go/README.md, "What carries a
// compatibility promise"); the consumer interfaces it takes do.
func MarketingSystemEvents(c MarketingConsumer, opts SystemEventsOptions, subjects ...string) (subscriber.Consumer, error) {
	return SystemEventsConsumer(w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING, c.ConsumeMarketing, opts, subjects...)
}

// AuditSystemEvents is c as a system-event consumer: the edge events
// recorded for audit, refused ones included.
//
// Generated-code runtime: like the sysevents subscriber it registers on, it
// carries no compatibility promise (the SDK's go/README.md, "What carries a
// compatibility promise"); the consumer interfaces it takes do.
func AuditSystemEvents(c AuditConsumer, opts SystemEventsOptions, subjects ...string) (subscriber.Consumer, error) {
	return SystemEventsConsumer(w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT, c.ConsumeAudit, opts, subjects...)
}

// SystemEventsConsumer turns each subscriber batch into the ConsumedBatches
// consume reads — one per subject, in the order the events were recorded —
// keeping only the edge events (a gateway's REST, RPC, MCP, admin or CLI
// calls) whose purposes include purpose. Marketing keeps the signed-in
// calls only, as the request stream did. A batch with nothing of the
// purpose calls nothing.
//
// Generated-code runtime: like the sysevents subscriber it registers on, it
// carries no compatibility promise (the SDK's go/README.md, "What carries a
// compatibility promise"); the consumer interfaces it takes do.
func SystemEventsConsumer(purpose w17pb.RequestPurpose, consume func(context.Context, *ConsumedBatch) error, opts SystemEventsOptions, subjects ...string) (subscriber.Consumer, error) {
	if purpose == w17pb.RequestPurpose_REQUEST_PURPOSE_UNSPECIFIED {
		return nil, errors.New("eventlog: a system-event consumer needs a purpose")
	}
	if consume == nil {
		return nil, errors.New("eventlog: a system-event consumer needs its consumer")
	}
	if opts.Domain == "" {
		return nil, errors.New("eventlog: a system-event consumer needs the domain it reads")
	}
	for _, s := range subjects {
		if err := checkSubject(s); err != nil {
			return nil, err
		}
	}
	return &sysConsumer{purpose: purpose, consume: consume, opts: opts, subjects: subjects}, nil
}

// SystemEvents is every registered consumer as a system-event consumer, in
// registration order, each named `<purpose>-<name>` — what the generated
// subscriber hands subscriber.Run. Each is a Slow consumer: its failure
// fails the delivery, which is redelivered, as the request stream offered a
// failed batch again.
//
// Generated-code runtime: like the sysevents subscriber it registers on, it
// carries no compatibility promise (the SDK's go/README.md, "What carries a
// compatibility promise"); the consumer interfaces it takes do.
func (cs *Consumers) SystemEvents(opts SystemEventsOptions) ([]subscriber.Registered, error) {
	cs.mu.Lock()
	list := append([]registered(nil), cs.list...)
	cs.mu.Unlock()
	out := make([]subscriber.Registered, 0, len(list))
	for _, r := range list {
		// The request stream's default subject: every domain's.
		var subjects []string
		if !(len(r.subjects) == 1 && r.subjects[0] == SubjectPrefix+".>") {
			subjects = r.subjects
		}
		copts := opts
		if r.sources != "" {
			s, err := subscriber.ParseSources(r.sources)
			if err != nil {
				return nil, fmt.Errorf("eventlog: consumer %s: %w", r.name, err)
			}
			copts.Sources = s
		}
		c, err := SystemEventsConsumer(r.purpose, r.consume, copts, subjects...)
		if err != nil {
			return nil, fmt.Errorf("eventlog: consumer %s: %w", r.name, err)
		}
		// What it reads of the inner calls' bodies: those its Sources
		// select — none without Sources, which reads edge calls only (an
		// edge call's bodies are recorded by its purposes).
		sources := copts.Sources
		out = append(out, subscriber.Registered{Name: purposeName(r.purpose) + "-" + r.name, Consumer: c, BodySources: &sources})
	}
	return out, nil
}

func checkSubject(s string) error {
	if s != SubjectPrefix+".>" && !strings.HasPrefix(s, SubjectPrefix+".") {
		return fmt.Errorf("eventlog: subject %q is not under %s", s, SubjectPrefix)
	}
	return nil
}

type sysConsumer struct {
	purpose  w17pb.RequestPurpose
	consume  func(context.Context, *ConsumedBatch) error
	opts     SystemEventsOptions
	subjects []string
}

func (c *sysConsumer) Consume(ctx context.Context, b *subscriber.Batch) error {
	var order []string
	bySubject := map[string][]ConsumedRecord{}
	for _, ev := range b.Events {
		rec, subject, ok := c.record(ev)
		if !ok {
			continue
		}
		if _, seen := bySubject[subject]; !seen {
			order = append(order, subject)
		}
		bySubject[subject] = append(bySubject[subject], rec)
	}
	var errs []error
	for _, subject := range order {
		recs := bySubject[subject]
		if err := c.consume(ctx, &ConsumedBatch{ID: batchID(recs), Subject: subject, Records: recs}); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", subject, err))
		}
	}
	return errors.Join(errs...)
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

// record is ev as the request stream recorded it, and its subject; false
// when it is not an edge event of the consumer's purpose and subjects.
func (c *sysConsumer) record(ev *subscriber.Event) (ConsumedRecord, string, bool) {
	raw := ev.Raw()
	edge := raw.GetEdge()
	var api w17pb.RequestApi
	if c.opts.Sources.IsZero() {
		// The default: the edge calls, as the request stream recorded.
		if api = apiOf(raw.GetOrigin()); edge == nil || api == w17pb.RequestApi_REQUEST_API_UNSPECIFIED {
			return ConsumedRecord{}, "", false
		}
	} else {
		// The consumer's choice, by origin and chain; the record is of the
		// surface the request entered by.
		if !c.opts.Sources.Selects(raw) {
			return ConsumedRecord{}, "", false
		}
		if api = apiOf(subscriber.Root(raw)); api == w17pb.RequestApi_REQUEST_API_UNSPECIFIED {
			return ConsumedRecord{}, "", false
		}
	}
	subject := Subject(c.opts.Domain, api)
	if len(c.subjects) > 0 && !matchesAny(c.subjects, subject) {
		return ConsumedRecord{}, "", false
	}
	meta := &w17pb.RequestEventMeta{
		Id:               recordID(raw.GetTraceId(), raw.GetSpanId()),
		Api:              api,
		Domain:           c.opts.Domain,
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
		TruncatedPaths:   slices.Clone(raw.GetTruncated()), // the event is shared by every consumer
	}
	caller(meta, raw.GetMetadata(), c.opts.Auth)
	if cl := edge.GetClient(); cl != nil {
		meta.Client = &w17pb.RequestClient{Ip: cl.GetIp(), UserAgent: cl.GetUserAgent(), Referrer: cl.GetReferrer(), Utm: utmNames(cl.GetUtm())}
	}
	purposes := edge.GetPurposes()
	if edge == nil {
		// An inner call the consumer's Sources chose: of its purpose.
		purposes = []syseventspb.Purpose{syseventsPurpose(c.purpose)}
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
	if !hasPurpose(meta, c.purpose) {
		return ConsumedRecord{}, "", false
	}
	rec := ConsumedRecord{Meta: meta, Request: ev.Request(), Response: ev.Response()}
	if ev.Request() != nil {
		rec.RequestRaw, _ = proto.Marshal(ev.Request())
	}
	if ev.Response() != nil {
		rec.ResponseRaw, _ = proto.Marshal(ev.Response())
	}
	return rec, subject, true
}

// edgeConsent is the consent the edge read (nil: none, or no edge).
func edgeConsent(e *syseventspb.Edge) *bool {
	if e == nil {
		return nil
	}
	return e.MarketingConsent
}

// syseventsPurpose is a request purpose as the system events name it.
func syseventsPurpose(p w17pb.RequestPurpose) syseventspb.Purpose {
	switch p {
	case w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING:
		return syseventspb.Purpose_PURPOSE_MARKETING
	case w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT:
		return syseventspb.Purpose_PURPOSE_AUDIT
	}
	return syseventspb.Purpose_PURPOSE_UNSPECIFIED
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
		case auth.MembershipKind != 0 && num == auth.MembershipKind && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			meta.MembershipKind = string(b)
			raw = raw[n:]
			continue
		case !consentKnown && auth.MarketingConsent != 0 && num == auth.MarketingConsent && typ == protowire.VarintType:
			x, n := protowire.ConsumeVarint(raw)
			if n < 0 {
				return
			}
			v := x != 0
			meta.MarketingConsent = &v
			raw = raw[n:]
			continue
		case org == "" && auth.Scopes != 0 && num == auth.Scopes && typ == protowire.BytesType:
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
	if !consentKnown && auth.MarketingConsent != 0 && meta.MarketingConsent == nil {
		f := false // declared, unset: proto3's false
		meta.MarketingConsent = &f
	}
	meta.OrgId = org
}

// recordID is the record's id: a UUID (version 8) derived from the event's
// trace and span ids, the same on every delivery of the event.
func recordID(traceID, spanID []byte) []byte {
	h := sha256.New()
	h.Write([]byte("w17-sysevents-record\x00"))
	h.Write(traceID)
	h.Write([]byte{0})
	h.Write(spanID)
	var id uuid.UUID
	copy(id[:], h.Sum(nil))
	id[6] = id[6]&0x0f | 0x80 // version 8
	id[8] = id[8]&0x3f | 0x80 // RFC 4122 variant
	return id[:]
}

// batchID is a batch's id: derived from its records' ids, so a redelivered
// batch has the same.
func batchID(recs []ConsumedRecord) uuid.UUID {
	h := sha256.New()
	h.Write([]byte("w17-sysevents-batch\x00"))
	for _, r := range recs {
		h.Write(r.Meta.GetId())
	}
	var id uuid.UUID
	copy(id[:], h.Sum(nil))
	id[6] = id[6]&0x0f | 0x80
	id[8] = id[8]&0x3f | 0x80
	return id
}

// matchesAny reports whether subject matches one of the NATS subject
// patterns (`*` one token, `>` the rest).
func matchesAny(patterns []string, subject string) bool {
	for _, p := range patterns {
		if matchSubject(p, subject) {
			return true
		}
	}
	return false
}

func matchSubject(pattern, subject string) bool {
	ps, ss := strings.Split(pattern, "."), strings.Split(subject, ".")
	for i, p := range ps {
		if p == ">" {
			return i < len(ss)
		}
		if i >= len(ss) || (p != "*" && p != ss[i]) {
			return false
		}
	}
	return len(ps) == len(ss)
}
