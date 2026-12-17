package eventlog

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus"
	"github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus/admin"
	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/redis/rueidis"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
	"github.com/wandering-compiler/sdk/go/lib/redact"
	"github.com/wandering-compiler/sdk/go/lib/redis"
	"github.com/wandering-compiler/sdk/go/lib/reqmd"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// The request event stream on the event bus: subject
// `w17.requests.<domain>.<api>`, stored in the W17_REQUESTS stream.
const (
	SubjectPrefix = "w17.requests"
	StreamName    = "W17_REQUESTS"
)

// Subject is a surface's subject.
func Subject(domain string, api w17pb.RequestApi) string {
	return SubjectPrefix + "." + domain + "." + apiToken(api)
}

func apiToken(api w17pb.RequestApi) string {
	return strings.ToLower(strings.TrimPrefix(api.String(), "REQUEST_API_"))
}

// EnvelopeMetaField is the envelope's RequestEventMeta field
// (w17.lock.requests.proto).
const EnvelopeMetaField protowire.Number = 50001

// DefaultRecordCeiling bounds one record's encoding.
const DefaultRecordCeiling = 64 << 10

// AuthFields are the numbers of the project's auth response fields the
// record reads the caller from: user_id is 2 by contract; scopes (a
// map<string,string>), marketing_consent (a bool) and membership_kind (a
// string) are the project's, 0 when it does not declare them.
type AuthFields struct {
	Scopes, MarketingConsent, MembershipKind protowire.Number
}

// Purposes are what a surface's records serve.
type Purposes struct{ Marketing, Audit bool }

// Method is one recorded method's static settings (generated per surface).
type Method struct {
	// FullName is the backend method, `/<package>.<Service>/<Method>`.
	FullName string
	// Route is the route template on HTTP surfaces.
	Route string
	// RequestTag / ResponseTag are the envelope's oneof numbers;
	// ResponseTag 0 = the response is not recorded.
	RequestTag, ResponseTag protowire.Number
	// Drop: a marketing record does not wait for room.
	Drop bool
	// Sync: an audit record of this method holds its request until the
	// stream acknowledged it (within RecorderConfig.SyncWait).
	Sync bool
	// URLCredential: the route carries its credential in the URL
	// (`RestEndpoint.credential`). The page that called it is then one a
	// capability link opened, and its address (the Referer) holds that
	// credential too, so the record leaves the referrer out.
	URLCredential bool
}

// RecorderConfig configures a [Recorder].
type RecorderConfig struct {
	Domain string
	// JS publishes the batches; NC gives the server's payload limit.
	JS jetstream.JetStream
	NC *nats.Conn
	// Redis, instead of JS and NC, stores the batches on the Redis request
	// stream ([RedisStreamKey]) — a project whose bus is Redis Streams.
	Redis *redis.Client
	// ServiceBus, instead of JS and NC, sends the batches to the Service Bus
	// request topic ([ServiceBusRequestTopic]); ServiceBusAdmin creates the
	// topic (nil: it is not ours to create — the emulator).
	ServiceBus      *azservicebus.Client
	ServiceBusAdmin *admin.Client
	// Purposes per surface with the stream on.
	Surfaces map[w17pb.RequestApi]Purposes
	Auth     AuthFields
	// RecordCeiling bounds one record; default DefaultRecordCeiling.
	RecordCeiling int
	// Stream bounds the W17_REQUESTS stream the recorder ensures.
	Stream StreamLimits
	// Fail overrides the failure path (tests); default: a report and a
	// structured log line per record, see [Recorder.fail].
	Fail func(Failure)
	// Pipeline settings, defaults as in [Config].
	BlockTimeout time.Duration
	QueueBytes   int64
	// SyncWait bounds how long a sync audit record holds its request for
	// the stream's acknowledgement, the wait for queue room included.
	// Default 2s.
	SyncWait time.Duration
	// Sink overrides the NATS / Redis sink (tests).
	Sink func(api w17pb.RequestApi) func(context.Context, *Batch) error
}

// Recorder records the requests of one gateway's surfaces.
type Recorder struct {
	domain   string
	ceiling  int
	auth     AuthFields
	surfaces map[w17pb.RequestApi]*Surface
	fail     func(Failure)

	conn       *nats.Conn           // owned when [Open] dialed it
	redis      rueidis.Client       // owned when [Open] dialed it
	serviceBus *azservicebus.Client // owned when [Open] dialed it

	syncWait time.Duration
	syncLate atomic.Int64 // last sync-wait report, unix nanos

	reported atomic.Int64 // last failure report, unix nanos
	failures atomic.Uint64
}

// Surface records one surface's requests. A nil Surface records nothing,
// so a hook on a surface with the stream off costs a nil check.
type Surface struct {
	r        *Recorder
	api      w17pb.RequestApi
	purposes Purposes
	pipe     *Pipeline[*Record]

	// credentialPages are the referrers seen on a credential route
	// (Method.URLCredential): the capability-link pages that called it. A
	// later call from the same page carries the same credential in its
	// referrer, so it records none either. Bounded, oldest out first.
	credMu          sync.Mutex
	credentialPages map[string]struct{}
	credentialOrder []string
}

// maxCredentialPages bounds [Surface.credentialPages].
const maxCredentialPages = 1024

func (s *Surface) noteCredentialPage(referrer string) {
	s.credMu.Lock()
	defer s.credMu.Unlock()
	if _, ok := s.credentialPages[referrer]; ok {
		return
	}
	if s.credentialPages == nil {
		s.credentialPages = map[string]struct{}{}
	}
	if len(s.credentialOrder) >= maxCredentialPages {
		delete(s.credentialPages, s.credentialOrder[0])
		s.credentialOrder = s.credentialOrder[1:]
	}
	s.credentialPages[referrer] = struct{}{}
	s.credentialOrder = append(s.credentialOrder, referrer)
}

func (s *Surface) isCredentialPage(referrer string) bool {
	s.credMu.Lock()
	defer s.credMu.Unlock()
	_, ok := s.credentialPages[referrer]
	return ok
}

// referrerPage is the referrer without its query and fragment, where a page
// most often carries a token (`?token=`, `#access_token=`).
func referrerPage(referrer string) string {
	if i := strings.IndexAny(referrer, "?#"); i >= 0 {
		return referrer[:i]
	}
	return referrer
}

// NewRecorder ensures the stream and starts one pipeline per surface.
func NewRecorder(ctx context.Context, cfg RecorderConfig) (*Recorder, error) {
	if cfg.Domain == "" {
		return nil, errors.New("eventlog: Recorder needs the domain")
	}
	r := &Recorder{domain: cfg.Domain, ceiling: cfg.RecordCeiling, auth: cfg.Auth, surfaces: map[w17pb.RequestApi]*Surface{}}
	if r.ceiling <= 0 {
		r.ceiling = DefaultRecordCeiling
	}
	r.syncWait = cfg.SyncWait
	if r.syncWait <= 0 {
		r.syncWait = 2 * time.Second
	}
	r.fail = cfg.Fail
	if r.fail == nil {
		r.fail = r.reportFailure
	}
	batchBytes := 1<<20 - natsHeaderRoom // NATS's default max_payload until the server says
	var ensure func(context.Context) error
	if cfg.Sink == nil && cfg.ServiceBus != nil {
		batchBytes = ServiceBusBatchBytes
	} else if cfg.Sink == nil && cfg.Redis != nil {
		batchBytes = RedisBatchBytes
	} else if cfg.Sink == nil {
		if cfg.JS == nil || cfg.NC == nil {
			return nil, errors.New("eventlog: Recorder needs a JetStream connection")
		}
		ensure = func(ctx context.Context) error {
			return EnsureStream(ctx, cfg.JS, StreamName, []string{SubjectPrefix + ".>"}, cfg.Stream)
		}
		// Not fatal: NATS may not be up yet. The sink creates the stream on
		// the first publish that finds none; until then batches take the
		// failure path, reported.
		ectx, cancel := context.WithTimeout(ctx, 2*time.Second) // a gateway's boot does not wait on NATS
		err := ensure(ectx)
		cancel()
		if err != nil {
			obscore.ReportError(ctx, fmt.Errorf("eventlog: domain %s: the request stream is not ready yet, creating it on first publish: %w", cfg.Domain, err))
		}
		if mp := NATSBatchBytes(cfg.NC); mp > 64 {
			batchBytes = mp
		}
	}
	for api, purposes := range cfg.Surfaces {
		if !purposes.Marketing && !purposes.Audit {
			continue
		}
		sink := cfg.Sink
		var sf func(context.Context, *Batch) error
		switch {
		case sink != nil:
			sf = sink(api)
		case cfg.ServiceBus != nil:
			sf = (&ServiceBusSink{Client: cfg.ServiceBus, Admin: cfg.ServiceBusAdmin, Subject: Subject(cfg.Domain, api), Stream: cfg.Stream}).Sink
		case cfg.Redis != nil:
			sf = (&RedisSink{Client: cfg.Redis, Subject: Subject(cfg.Domain, api), Stream: cfg.Stream}).Sink
		default:
			sf = (&NATSSink{JS: cfg.JS, Subject: Subject(cfg.Domain, api), Ensure: ensure}).Sink
		}
		s := &Surface{r: r, api: api, purposes: purposes}
		if cfg.Sink == nil && cfg.Redis == nil && cfg.ServiceBus == nil {
			// The server's max_payload is 0 until the connection is up
			// (a recorder opened before NATS): learn it on each publish
			// and lower the batch bound to it, so the batches after the
			// first fit a server whose limit is below NATS's default.
			inner, nc := sf, cfg.NC
			sf = func(ctx context.Context, b *Batch) error {
				if s.pipe != nil {
					s.pipe.LowerBatchBytes(NATSBatchBytes(nc))
				}
				return inner(ctx, b)
			}
		}
		p, err := New(Config[*Record]{
			Size:         recordSize,
			Encode:       r.encode,
			EncodeFailed: r.encodeFailed,
			Sink:         sf,
			Fail:         r.fail,
			Tag:          func(rec *Record) string { return rec.orgID },
			BatchBytes:   batchBytes,
			BlockTimeout: cfg.BlockTimeout,
			QueueBytes:   cfg.QueueBytes,
		})
		if err != nil {
			return nil, err
		}
		s.pipe = p
		r.surfaces[api] = s
	}
	return r, nil
}

// Surface returns the recorder of one surface, nil when its stream is off
// (or r is nil).
func (r *Recorder) Surface(api w17pb.RequestApi) *Surface {
	if r == nil {
		return nil
	}
	return r.surfaces[api]
}

// Close drains every surface's pipeline, bounded by ctx, then closes the
// connection when the recorder owns it.
func (r *Recorder) Close(ctx context.Context) error {
	if r == nil {
		return nil
	}
	var errs []error
	for _, s := range r.surfaces {
		if err := s.pipe.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if r.conn != nil {
		if err := r.conn.Drain(); err != nil {
			r.conn.Close()
		}
	}
	if r.redis != nil {
		r.redis.Close()
	}
	if r.serviceBus != nil {
		_ = r.serviceBus.Close(context.Background())
	}
	return errors.Join(errs...)
}

// Open dials NATS at dsn and starts a recorder over it, owning the
// connection. NATS not up yet is not an error: the connection keeps trying
// (and the stream is created on the first publish), and every drop and
// return is logged — a stream that stops must be visible in the log.
//
// A redis:// or rediss:// dsn stores the stream on Redis Streams instead
// (see [RedisSink]), for a project that runs no NATS.
func Open(ctx context.Context, dsn string, cfg RecorderConfig) (*Recorder, error) {
	// Said once: the consumers pick the stream's transport from their own
	// environment, so this line beside theirs is where a split shows.
	log.Printf("eventlog: recording requests to the %s request stream at %s", streamTransport(dsn), dsnredact.String(dsn))
	if IsServiceBusDSN(dsn) {
		c, a, err := dialServiceBus(dsn)
		if err != nil {
			return nil, err
		}
		cfg.ServiceBus, cfg.ServiceBusAdmin = c, a
		r, err := NewRecorder(ctx, cfg)
		if err != nil {
			_ = c.Close(context.Background())
			return nil, err
		}
		r.serviceBus = c
		return r, nil
	}
	if IsRedisDSN(dsn) {
		c, err := dialRedis(ctx, dsn)
		if err != nil {
			return nil, err
		}
		cfg.Redis = redisclient.Wrap(c)
		r, err := NewRecorder(ctx, cfg)
		if err != nil {
			c.Close()
			return nil, err
		}
		r.redis = c
		return r, nil
	}
	nc, err := nats.Connect(dsn,
		nats.Name("w17-requests-"+cfg.Domain),
		nats.RetryOnFailedConnect(true),
		nats.MaxReconnects(-1),
		nats.NoCallbacksAfterClientClose(),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			log.Printf("eventlog nats: connection LOST (%v) — request records wait, then take the failure path", err)
		}),
		nats.ReconnectHandler(func(c *nats.Conn) {
			log.Printf("eventlog nats: reconnected to %s", dsnredact.String(c.ConnectedUrl()))
		}),
	)
	if err != nil {
		return nil, fmt.Errorf("eventlog: nats connect: %w", dsnredact.Err(err))
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("eventlog: jetstream: %w", err)
	}
	cfg.NC, cfg.JS = nc, js
	r, err := NewRecorder(ctx, cfg)
	if err != nil {
		nc.Close()
		return nil, err
	}
	r.conn = nc
	return r, nil
}

// Record is one request on its way to the stream. The surface hook fills
// it between [Surface.Start] and [Record.Done]; the batcher builds the
// envelope from it, so the request path allocates nothing but the record.
type Record struct {
	s      *Surface
	method *Method
	start  time.Time
	dur    time.Duration

	req, resp  proto.Message
	httpStatus int32
	grpcCode   int32

	userID, orgID, kind, traceID, requestID string
	callerService                           string
	span                                    any  // the OTel span context (otelhook.SpanContext)
	otel                                    bool // sampled for the telemetry sink
	consent, consentKnown                   bool
	purposes                                uint8 // bit 0 audit, bit 1 marketing

	ip, userAgent, referrer string
	utm                     map[string]string
	clientCut               []string // the client fields SetClient cut, as truncated paths

	// A stream's messages, counted from the goroutines that send and
	// receive them (a WebSocket's pump is a second one).
	sent, received atomic.Int64

	finished bool // Finish ran: a later call (the middleware's) does nothing
}

const (
	purposeAudit uint8 = 1 << iota
	purposeMarketing
)

// Start begins a record of one request of m; nil when the surface records
// nothing (a nil Record's methods are no-ops).
func (s *Surface) Start(m *Method) *Record {
	if s == nil || m == nil {
		return nil
	}
	return &Record{s: s, method: m, start: time.Now()}
}

// SetClient records what the request says about the client. The referrer is
// kept without its query and fragment, and left out on a method that takes
// its credential in the URL (Method.URLCredential) — the page that called it
// was opened from a capability link — and on any later record of the surface
// whose referrer is a page seen calling such a method.
// It does nothing once the record is finished: the batcher may be reading it.
func (rec *Record) SetClient(ip, userAgent, referrer string, utm map[string]string) {
	if rec == nil || rec.finished {
		return
	}
	rec.clientCut = rec.clientCut[:0]
	var cut bool
	if ip, cut = boundClient(ip, MaxClientField); cut {
		rec.clientCut = append(rec.clientCut, "client.ip")
	}
	if userAgent, cut = boundClient(userAgent, MaxClientField); cut {
		rec.clientCut = append(rec.clientCut, "client.user_agent")
	}
	referrer, cut = boundClient(referrerPage(referrer), MaxClientField)
	switch {
	case referrer == "" || rec.s == nil:
	case rec.method.URLCredential:
		rec.s.noteCredentialPage(referrer)
		referrer = ""
	case rec.s.isCredentialPage(referrer):
		referrer = ""
	}
	if cut && referrer != "" {
		rec.clientCut = append(rec.clientCut, "client.referrer")
	}
	if utm, cut = boundUTM(utm); cut {
		rec.clientCut = append(rec.clientCut, "client.utm")
	}
	rec.ip, rec.userAgent, rec.referrer, rec.utm = ip, userAgent, referrer, utm
}

// Bounds of the client facts a record keeps. The record ceiling bounds the
// request and the response; these bound the meta, which comes from request
// headers and the query string an unauthenticated client controls: without
// them a megabyte Referer made the record larger than a batch, and the
// request went unaudited.
const (
	// MaxClientField is the most bytes kept of the user agent, the referrer
	// and the request id.
	MaxClientField = 2 << 10
	// MaxUTMParams is the most UTM parameters kept (by name, in order).
	MaxUTMParams = 8
	// MaxUTMField is the most bytes kept of one UTM parameter's name or value.
	MaxUTMField = 256
)

// boundClient makes s valid UTF-8 (a proto string must be; an invalid byte
// would fail the whole record) and cuts it to max bytes on a rune boundary.
// It reports whether anything was cut or replaced.
func boundClient(s string, limit int) (string, bool) {
	changed := false
	if !utf8.ValidString(s) {
		s, changed = strings.ToValidUTF8(s, "\uFFFD"), true
	}
	if len(s) <= limit {
		return s, changed
	}
	n := limit
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n], true
}

// boundUTM keeps at most MaxUTMParams parameters, the first by name, each
// name and value bounded by MaxUTMField; it reports whether anything was
// dropped or cut. The input map is not modified.
func boundUTM(utm map[string]string) (map[string]string, bool) {
	if len(utm) == 0 {
		return utm, false
	}
	keys := make([]string, 0, len(utm))
	for k := range utm {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	cut := len(keys) > MaxUTMParams
	if cut {
		keys = keys[:MaxUTMParams]
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		v := utm[k]
		bk, ck := boundClient(k, MaxUTMField)
		bv, cv := boundClient(v, MaxUTMField)
		cut = cut || ck || cv
		out[bk] = bv
	}
	return out, cut
}

// SetRequestID records the request id the surface assigned; nothing once the
// record is finished.
func (rec *Record) SetRequestID(id string) {
	if rec != nil && !rec.finished {
		var cut bool
		if rec.requestID, cut = boundClient(id, MaxClientField); cut {
			rec.clientCut = append(rec.clientCut, "request_id")
		}
	}
}

// SetRequest records the decoded request — as soon as it is decoded, so a
// request refused after decoding still carries it. The record keeps its own
// copy: it is encoded after the call, on the pipeline's goroutine, and the
// caller's message may change meanwhile (a stream handler reusing its
// receive buffer, a handler editing what it decoded).
func (rec *Record) SetRequest(req proto.Message) {
	if rec != nil && !rec.finished && req != nil {
		rec.req = proto.Clone(req)
	}
}

// SetRequestAny is SetRequest for a gRPC interceptor's untyped request.
func (rec *Record) SetRequestAny(req any) {
	if m, ok := req.(proto.Message); ok {
		rec.SetRequest(m)
	}
}

func (rec *Record) setResultAny(resp any, err error) {
	m, _ := resp.(proto.Message)
	rec.SetResult(m, err)
}

// FinishUnary is SetResult and Finish for a gRPC interceptor: its untyped
// response and error, no HTTP status.
func (rec *Record) FinishUnary(ctx context.Context, resp any, err error) {
	if rec == nil || rec.finished {
		return
	}
	rec.setResultAny(resp, err)
	rec.Finish(ctx, 0)
}

// MessageSent counts one message of a stream written to the client.
func (rec *Record) MessageSent() {
	if rec != nil {
		rec.sent.Add(1)
	}
}

// MessageReceived counts one message of a stream read from the client.
func (rec *Record) MessageReceived() {
	if rec != nil {
		rec.received.Add(1)
	}
}

// CountStream wraps a gRPC server stream so the record counts its messages
// and holds the first message the client sent as its request (a
// server-streaming call's only one). A nil Record returns ss unchanged.
func (rec *Record) CountStream(ss grpc.ServerStream) grpc.ServerStream {
	if rec == nil {
		return ss
	}
	return &countedStream{ServerStream: ss, rec: rec}
}

// FinishStream is Finish for a streaming RPC: its error (the gRPC code), no
// response (a stream has many) and no HTTP status.
func (rec *Record) FinishStream(ctx context.Context, err error) {
	if rec == nil || rec.finished {
		return
	}
	rec.grpcCode = int32(status.Code(err))
	rec.Finish(ctx, 0)
}

type countedStream struct {
	grpc.ServerStream
	rec *Record
}

func (s *countedStream) SendMsg(m any) error {
	err := s.ServerStream.SendMsg(m)
	if err == nil {
		s.rec.sent.Add(1)
	}
	return err
}

func (s *countedStream) RecvMsg(m any) error {
	err := s.ServerStream.RecvMsg(m)
	if err == nil && s.rec.received.Add(1) == 1 {
		s.rec.SetRequestAny(m)
	}
	return err
}

// SetResult records the call's outcome: its error (the gRPC code) and,
// when the method opts in and the call succeeded, its response.
func (rec *Record) SetResult(resp proto.Message, err error) {
	if rec == nil || rec.finished {
		return
	}
	rec.grpcCode = int32(status.Code(err))
	if rec.method.ResponseTag != 0 && err == nil {
		rec.resp = resp
	}
}

// SetCaller records the verified caller from the metadata the gateway
// stamped (`x-w17-user`, the organization's `x-w17-scope-*`): the outgoing
// metadata it sends the backend, or the incoming metadata on the rpc surface.
func (rec *Record) SetCaller(md metadata.MD) {
	if rec != nil && !rec.finished {
		rec.readCaller(md.Get)
	}
}

// SetCallerService records the calling service on a private surface: its
// verified identity (`spiffe://w17/<domain>/<bundle>`).
func (rec *Record) SetCallerService(identity string) {
	if rec != nil && !rec.finished {
		rec.callerService = identity
	}
}

// SetCallerOutgoing records the caller from the metadata ctx carries out —
// what an HTTP gateway stamped for the backend call.
func (rec *Record) SetCallerOutgoing(ctx context.Context) {
	if rec == nil || rec.finished {
		return
	}
	// What a backend call made with ctx carries — built from the request's
	// metadata when the gateway keeps it in its state (lib/reqmd).
	if md, ok := reqmd.Metadata(ctx); ok {
		rec.readCaller(md.Get)
	}
}

// SetCallerIncoming records the caller from the metadata ctx carries in —
// the rpc gateway's, after it stamped the verified principal.
func (rec *Record) SetCallerIncoming(ctx context.Context) {
	if rec == nil || rec.finished {
		return
	}
	if m := callmeta.Incoming(ctx); m != nil {
		rec.readCaller(m.Lookup)
	}
}

// Finish closes the record and hands it to the stream; httpStatus is 0 on a
// non-HTTP surface. Nothing may touch the request or response after it.
//
// A sync audit record (Method.Sync) holds the caller until the stream
// acknowledged its batch, at most SyncWait and never past ctx: a surface
// finishes it BEFORE it answers the client, so a crash after the answer
// cannot lose the record. A wait that runs out is reported and the request
// goes on — the record stays in the pipeline, delivered or failed as any
// other. Finish runs once; later calls do nothing.
func (rec *Record) Finish(ctx context.Context, httpStatus int) {
	if rec == nil || rec.finished {
		return
	}
	rec.finished = true
	s := rec.s
	rec.dur = time.Since(rec.start)
	rec.httpStatus = int32(httpStatus)
	if spanOf := otelhook.SpanContext; spanOf != nil {
		if id, sc, ok := spanOf(ctx); ok {
			rec.traceID, rec.span = id, sc
		}
	}
	// The telemetry sink: W17_OBSERVX_REQUEST_DATA=all, sampled.
	rec.otel = otelhook.SampleRequestLog != nil && otelhook.SampleRequestLog()
	if s.purposes.Audit {
		rec.purposes |= purposeAudit
	}
	// Marketing records signed-in requests only, whatever the caller's
	// marketing consent: the record carries it for the consumer that sends
	// messages, and is written either way.
	if s.purposes.Marketing && rec.userID != "" {
		rec.purposes |= purposeMarketing
	}
	if rec.purposes == 0 {
		return
	}
	if rec.method.Drop && rec.purposes&purposeAudit == 0 {
		_ = s.pipe.TrySubmit(rec)
		return
	}
	if rec.method.Sync && rec.purposes&purposeAudit != 0 {
		wctx, cancel := context.WithTimeout(ctx, s.r.syncWait)
		defer cancel()
		if err := s.pipe.SubmitWait(wctx, rec); err != nil && wctx.Err() != nil {
			s.r.reportSyncLate(rec.method.FullName, err)
		}
		return
	}
	_ = s.pipe.Submit(ctx, rec)
}

// Done is SetResult, SetCaller and Finish in one, for a surface that has
// all of them at one place (the rpc interceptor, an MCP tool call).
func (rec *Record) Done(ctx context.Context, resp proto.Message, httpStatus int, err error, md metadata.MD) {
	rec.SetResult(resp, err)
	rec.SetCaller(md)
	rec.Finish(ctx, httpStatus)
}

// orgScopes are the data scopes that name the caller's organization, in
// precedence: the auth plugin stamps org_id with `org_membership`.
var orgScopes = [...]string{"org_id"}

// readCaller decodes the caller from the stamped metadata: the auth
// response's user_id (field 2), marketing_consent and membership_kind, and
// the organization from the scopes ([orgScopes]): the stamped
// `x-w17-scope-*` first, the auth response's scopes map when the metadata
// carries none.
func (rec *Record) readCaller(get func(key string) []string) {
	org, rank := "", len(orgScopes)
	take := func(key, val string) {
		for i, k := range orgScopes {
			if k == key && i < rank && val != "" {
				org, rank = val, i
			}
		}
	}
	for _, k := range orgScopes {
		if v := get("x-w17-scope-" + k); len(v) > 0 {
			take(k, v[0])
		}
	}
	stamped := org != ""
	defer func() {
		if org != "" {
			rec.orgID = org
		}
	}()
	v := get("x-w17-user")
	if len(v) == 0 || v[0] == "" {
		return
	}
	raw, err := base64.StdEncoding.DecodeString(v[0])
	if err != nil {
		return
	}
	auth := rec.s.r.auth
	for len(raw) > 0 {
		num, typ, n := protowire.ConsumeTag(raw)
		if n < 0 {
			return
		}
		raw = raw[n:]
		switch {
		case num == 2 && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			rec.userID = string(b)
			raw = raw[n:]
			continue
		case auth.MembershipKind != 0 && num == auth.MembershipKind && typ == protowire.BytesType:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			rec.kind = string(b)
			raw = raw[n:]
			continue
		case auth.MarketingConsent != 0 && num == auth.MarketingConsent && typ == protowire.VarintType:
			x, n := protowire.ConsumeVarint(raw)
			if n < 0 {
				return
			}
			rec.consent, rec.consentKnown = x != 0, true
			raw = raw[n:]
			continue
		case auth.Scopes != 0 && num == auth.Scopes && typ == protowire.BytesType && !stamped:
			b, n := protowire.ConsumeBytes(raw)
			if n < 0 {
				return
			}
			take(mapEntry(b))
			raw = raw[n:]
			continue
		}
		n = protowire.ConsumeFieldValue(num, typ, raw)
		if n < 0 {
			return
		}
		raw = raw[n:]
	}
	if auth.MarketingConsent != 0 && !rec.consentKnown {
		rec.consentKnown = true // declared, unset: proto3's false
	}
}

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

func recordSize(rec *Record) int {
	n := 256 + len(rec.method.FullName) + len(rec.userAgent) + len(rec.referrer) + len(rec.requestID)
	for k, v := range rec.utm {
		n += len(k) + len(v) + 8
	}
	if rec.req != nil {
		n += proto.Size(rec.req)
	}
	if rec.resp != nil {
		n += proto.Size(rec.resp)
	}
	return n
}

var metas = sync.Pool{New: func() any { return new(w17pb.RequestEventMeta) }}

// encode writes one envelope: the request and response by their
// redaction plans (cut to share the ceiling), then the meta.
func (r *Recorder) encode(dst []byte, rec *Record) ([]byte, error) {
	return r.encodeRecord(dst, rec, true)
}

// encodeFailed encodes a record that never reached a batch, for the failure
// path: no telemetry, which only a recorded request gets.
func (r *Recorder) encodeFailed(dst []byte, rec *Record) ([]byte, error) {
	return r.encodeRecord(dst, rec, false)
}

func (r *Recorder) encodeRecord(dst []byte, rec *Record, telemetry bool) ([]byte, error) {
	reqBudget := r.ceiling - 4<<10 // the meta's room
	if rec.resp != nil {
		reqBudget /= 2
	}
	var cut []string
	var err error
	var reqAt, respAt [2]int // the redacted messages' bytes in dst
	if rec.req != nil && rec.method.RequestTag != 0 {
		dst, cut, reqAt, err = appendRedacted(dst, rec.method.RequestTag, rec.req, reqBudget, "request.", cut)
		if err != nil {
			return dst, err
		}
	}
	if rec.resp != nil && rec.method.ResponseTag != 0 {
		dst, cut, respAt, err = appendRedacted(dst, rec.method.ResponseTag, rec.resp, reqBudget, "response.", cut)
		if err != nil {
			return dst, err
		}
	}
	m := metas.Get().(*w17pb.RequestEventMeta)
	defer func() {
		proto.Reset(m)
		metas.Put(m)
	}()
	id, idErr := uuid.NewV7()
	if idErr != nil {
		id = uuid.New()
	}
	m.Id = id[:]
	if rec.purposes&purposeAudit != 0 {
		m.Purposes = append(m.Purposes, w17pb.RequestPurpose_REQUEST_PURPOSE_AUDIT)
	}
	if rec.purposes&purposeMarketing != 0 {
		m.Purposes = append(m.Purposes, w17pb.RequestPurpose_REQUEST_PURPOSE_MARKETING)
	}
	m.Api = rec.s.api
	m.Domain = r.domain
	m.Method = rec.method.FullName
	m.Route = rec.method.Route
	m.HttpStatus = rec.httpStatus
	m.GrpcCode = rec.grpcCode
	m.Start = timestamppb.New(rec.start)
	m.DurationMicros = rec.dur.Microseconds()
	m.UserId = rec.userID
	m.OrgId = rec.orgID
	m.MembershipKind = rec.kind
	m.CallerService = rec.callerService
	m.MessagesSent = rec.sent.Load()
	m.MessagesReceived = rec.received.Load()
	if rec.consentKnown {
		m.MarketingConsent = proto.Bool(rec.consent)
	}
	if rec.ip != "" || rec.userAgent != "" || rec.referrer != "" || len(rec.utm) > 0 {
		m.Client = &w17pb.RequestClient{Ip: rec.ip, UserAgent: rec.userAgent, Referrer: rec.referrer, Utm: rec.utm}
	}
	cut = append(cut, rec.clientCut...)
	m.Truncated = len(cut) > 0
	m.TruncatedPaths = cut
	m.TraceId = rec.traceID
	m.RequestId = rec.requestID
	if reqAt[1] > 0 {
		m.RequestField = int32(rec.method.RequestTag)
	}
	if respAt[1] > 0 {
		m.ResponseField = int32(rec.method.ResponseTag)
	}
	dst = protowire.AppendTag(dst, EnvelopeMetaField, protowire.BytesType)
	dst = protowire.AppendVarint(dst, uint64(proto.Size(m)))
	dst, err = proto.MarshalOptions{}.MarshalAppend(dst, m)
	if err == nil && telemetry && rec.otel {
		emitTelemetry(rec, m, dst[reqAt[0]:reqAt[1]], dst[respAt[0]:respAt[1]])
	}
	return dst, err
}

// appendRedacted writes msg as field num, redacted and cut to ceiling, and
// reports where the message's own bytes are in the result.
func appendRedacted(dst []byte, num protowire.Number, msg proto.Message, ceiling int, prefix string, cut []string) ([]byte, []string, [2]int, error) {
	dst = protowire.AppendTag(dst, num, protowire.BytesType)
	start := len(dst)
	dst = append(dst, 0, 0, 0) // room for a 3-byte length (up to 2 MiB)
	out, paths, err := redact.Default.Append(dst, msg, ceiling)
	if err != nil {
		return dst[:start-protowire.SizeTag(num)], cut, [2]int{}, fmt.Errorf("eventlog: %s%w", prefix, err)
	}
	n := len(out) - start - 3
	w := protowire.SizeVarint(uint64(n))
	if w > 3 {
		return dst[:start-protowire.SizeTag(num)], cut, [2]int{}, fmt.Errorf("eventlog: %s record over 2 MiB", prefix)
	}
	copy(out[start+w:], out[start+3:])
	out = out[:len(out)-(3-w)]
	protowire.AppendVarint(out[start:start], uint64(n))
	for _, p := range paths {
		cut = append(cut, prefix+p)
	}
	return out, cut, [2]int{start + w, start + w + n}, nil
}

// failureLineChunk keeps one log line under the json-file driver's 16 KiB.
const failureLineChunk = 12 << 10

// reportFailure is the default failure path: every record that was not
// delivered is written as structured log lines (its encoding, base64, in
// numbered parts — re-deliverable by hand, deduplicated by its id), and the
// failure is reported as an error at most once a second, with the count.
func (r *Recorder) reportFailure(f Failure) {
	total := r.failures.Add(uint64(f.Count))
	for _, rec := range f.Records {
		enc := base64.StdEncoding.EncodeToString(rec)
		parts := (len(enc) + failureLineChunk - 1) / failureLineChunk
		for i := 0; i < parts; i++ {
			end := min((i+1)*failureLineChunk, len(enc))
			log.Printf("eventlog: undelivered record domain=%s batch=%s reason=%q part=%d/%d data=%s",
				r.domain, f.BatchID, f.Err.Error(), i+1, parts, enc[i*failureLineChunk:end])
		}
	}
	if missing := f.Count - len(f.Records); missing > 0 {
		log.Printf("eventlog: %d undelivered record(s) without an encoding domain=%s reason=%q", missing, r.domain, f.Err.Error())
	}
	now := time.Now().UnixNano()
	if last := r.reported.Load(); now-last >= int64(time.Second) && r.reported.CompareAndSwap(last, now) {
		obscore.ReportError(context.Background(), fmt.Errorf("eventlog: %d request record(s) not delivered (%d so far): %w", f.Count, total, f.Err))
	}
}

// reportSyncLate: a sync audit record was not acknowledged in time — the
// request went on. At most once a minute.
func (r *Recorder) reportSyncLate(method string, err error) {
	now := time.Now().UnixNano()
	if last := r.syncLate.Load(); now-last >= int64(time.Minute) && r.syncLate.CompareAndSwap(last, now) {
		obscore.ReportError(context.Background(), fmt.Errorf(
			"eventlog: domain %s: a sync audit record of %s was not acknowledged within %s — the request went on, the record stays queued: %w",
			r.domain, method, r.syncWait, err))
	}
}

// streamTransport names the broker a request-stream DSN points at, for the
// boot lines of the recorder and the consumers.
func streamTransport(dsn string) string {
	if IsServiceBusDSN(dsn) {
		return "Azure Service Bus"
	}
	if IsRedisDSN(dsn) {
		return "Redis Streams"
	}
	return "NATS"
}
