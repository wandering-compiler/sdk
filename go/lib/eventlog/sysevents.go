package eventlog

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/sysevents/exporter"
	"github.com/wandering-compiler/sdk/go/lib/sysevents/subscriber"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// The compatibility adapter: on the 0.3 contract the request event stream
// is retired, and every node records the calls it serves as system events
// (package sysevents), read by ONE subscriber per domain (package
// subscriber). A consumer written against this package — a
// [MarketingConsumer], an [AuditConsumer], registered on [Consumers] — keeps
// working unchanged: the adapter hands it the edge events of its purpose as
// the [ConsumedBatch] it always read.
//
// The adapter is DEPRECATED, and planned to be removed before 1.0: a plugin
// reads the system events as an EXPORTER (sdk lib/sysevents/exporter,
// plugin.yaml `exporters:`), and an exporter ported from a consumer reads the
// same records through exporter.RequestView — this adapter is built on it.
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
//
// Deprecated: a plugin reads the system events as an exporter
// (lib/sysevents/exporter; exporter.RequestView reads these records).
// Planned to be removed before 1.0.
func MarketingSystemEvents(c MarketingConsumer, opts SystemEventsOptions, subjects ...string) (subscriber.Consumer, error) {
	return SystemEventsConsumer(w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING, c.ConsumeMarketing, opts, subjects...)
}

// AuditSystemEvents is c as a system-event consumer: the edge events
// recorded for audit, refused ones included.
//
// Generated-code runtime: like the sysevents subscriber it registers on, it
// carries no compatibility promise (the SDK's go/README.md, "What carries a
// compatibility promise"); the consumer interfaces it takes do.
//
// Deprecated: a plugin reads the system events as an exporter
// (lib/sysevents/exporter; exporter.RequestView reads these records).
// Planned to be removed before 1.0.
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
//
// Deprecated: a plugin reads the system events as an exporter
// (lib/sysevents/exporter; exporter.RequestView reads these records).
// Planned to be removed before 1.0.
func SystemEventsConsumer(purpose w17pb.RequestPurpose, consume func(context.Context, *ConsumedBatch) error, opts SystemEventsOptions, subjects ...string) (subscriber.Consumer, error) {
	var p exporter.Purpose
	switch purpose {
	case w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING:
		p = exporter.PurposeMarketing
	case w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT:
		p = exporter.PurposeAudit
	default:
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
	host := exporter.Host{Domain: opts.Domain, Auth: exporter.AuthFields{
		Scopes:           int32(opts.Auth.Scopes),
		MarketingConsent: int32(opts.Auth.MarketingConsent),
		MembershipKind:   int32(opts.Auth.MembershipKind),
	}}
	view, err := exporter.NewRequestView(host, p, opts.Sources.String())
	if err != nil {
		return nil, fmt.Errorf("eventlog: %w", err)
	}
	return &sysConsumer{view: view, consume: consume, subjects: subjects}, nil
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
//
// Deprecated: a plugin reads the system events as an exporter
// (lib/sysevents/exporter, registered from plugin.yaml `exporters:`).
// Planned to be removed before 1.0, with the consumers it adapts.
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
	view     *exporter.RequestView
	consume  func(context.Context, *ConsumedBatch) error
	subjects []string
}

func (c *sysConsumer) Consume(ctx context.Context, b *subscriber.Batch) error {
	var errs []error
	for _, g := range c.view.Groups(exporter.BatchOf(b)) {
		if len(c.subjects) > 0 && !matchesAny(c.subjects, g.Subject) {
			continue
		}
		recs := make([]ConsumedRecord, len(g.Records))
		for i, r := range g.Records {
			recs[i] = ConsumedRecord{Meta: r.Meta, Request: r.Request, Response: r.Response}
			if r.Request != nil {
				recs[i].RequestRaw, _ = proto.Marshal(r.Request)
			}
			if r.Response != nil {
				recs[i].ResponseRaw, _ = proto.Marshal(r.Response)
			}
		}
		if err := c.consume(ctx, &ConsumedBatch{ID: batchID(recs), Subject: g.Subject, Records: recs}); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", g.Subject, err))
		}
	}
	return errors.Join(errs...)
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
