package restgw

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// EventbusEventSource is the EventSource implementation that
// reads from a project's eventbus and forwards filtered
// deliveries to the w17-events SSE handler. C3.2 ship — the
// adapter is generic; the per-domain envelope decoding goes
// through the caller-supplied TranscodeFunc so this package
// stays domain-agnostic.
//
// **Shared fan-out hub (1 bus subscriber per channel → N SSE
// clients).** The source opens ONE bus Subscriber per configured
// channel — lazily on the first connecting client — and fans
// every delivery out to all currently-connected SSE clients,
// filtered per-client by the topic set each one asked for. A
// domain whose public events span several (broker) channels
// composes them here: every channel feeds the SAME hub, and the
// domain-wide transcode dispatches each delivery by its topic
// regardless of which channel carried it: a small fixed number of
// long-lived bus subscriptions (one per channel) regardless of
// how many browser tabs are open, instead of one subscription per
// client. Each delivery is transcoded ONCE (not once per client)
// and the resulting frame is fanned out.
//
// The shared subscriber is opened against context.Background()
// (it outlives any single request) and is never torn down for
// the source's lifetime — the source is constructed once in the
// generated gateway main and lives for the process. When zero
// clients are connected the handler still runs but finds nobody
// interested, so the cost is one idle subscription. (The
// original additionally drained the subscription on SIGTERM;
// this read-only fan-out has nothing to ack, so the bus
// subscription simply dies with the process — a deliberate
// simplification.)
//
// **Subscribe semantics.** Per the eventbus subscriber
// convention, the adapter
// Subscribes with the catch-all `**` topic filter and re-checks
// each client's requested topic set during fan-out. Keeps the
// per-channel Subscribe count at one.
//
// **Transcode contract.** The eventbus delivers raw envelope
// bytes (proto-encoded, domain-specific wrapper type). The
// TranscodeFunc unmarshals the envelope, extracts the inner
// event payload, and re-marshals as protojson — the shape
// the FE expects. Generated gateway main (C3.3) supplies the
// per-domain transcode; tests + non-generated callers can
// supply a stub (e.g. identity for raw-passthrough scenarios).
type EventbusEventSource struct {
	factory   eventbus.SubscriberFactory
	channels  []string
	transcode TranscodeFunc
	principal PrincipalLabelsFunc

	// orgScopes / ownerScopes / principalScopes: set by
	// [EventbusEventSource.WithRowScopes] on an audience gateway, so a
	// cache invalidation reaches the clients who may read the rows it
	// names.
	orgScopes       []string
	ownerScopes     []string
	principalScopes PrincipalLabelsFunc
	// eventRows reads a domain event's row scopes (WithEventRows);
	// ownerLifted are the entities whose invalidations this audience does
	// not narrow by owner (WithOwnerLifted).
	eventRows   EventRowsFunc
	ownerLifted map[string]bool

	// openMu serializes lazy-open attempts. It is deliberately NOT mu: the
	// open path talks to the broker and, when an attempt fails, drains what
	// it opened — and a drain waits for in-flight handler callbacks, which
	// take mu. Holding mu across either would make the hub's control path
	// wait on its own data path. See ensureOpen.
	openMu sync.Mutex

	mu      sync.Mutex
	opened  bool
	subs    []eventbus.Subscriber
	clients map[*hubClient]struct{}

	// transcodeReports throttles the transcode-failure report per topic
	// (topic → *transcodeReport); now is its clock.
	transcodeReports sync.Map
	now              func() time.Time
}

// transcodeReportEvery is the window of the per-topic transcode-failure
// report: a producer writing envelopes the hub cannot read fails every
// delivery of its topic alike, and one report per window says what all of
// them would.
const transcodeReportEvery = time.Minute

// transcodeReport is one topic's throttle: the time of the last report and
// the failures suppressed since.
type transcodeReport struct {
	mu         sync.Mutex
	last       time.Time
	suppressed int
}

// hubClient is one connected SSE client: the topic set it asked
// for, the principal's labels (for per-principal broadcast
// filtering), plus the channel deliveries are pushed onto. out
// is closed by the per-client cleanup goroutine once the request
// context cancels (the client disconnected).
type hubClient struct {
	wanted map[string]struct{}
	labels map[string]string
	// scopes are the client's data scopes (AuthResp.scopes, by name), on
	// a hub with an owner range only.
	scopes map[string]string
	// user is the principal's user id (AuthResp.user_id, [PrincipalOf]):
	// the one audience of a batched write's outcome (eventbus
	// W17WrittenTopic / W17FailedTopic). "" for an anonymous client.
	user string
	out  chan Event
	// ended is closed (under the hub's mu, once — overflowed guards it) when
	// the client could not take an invalidation: its cleanup goroutine then
	// ends the stream, so the browser reconnects and refetches.
	ended      chan struct{}
	overflowed bool
}

// hubClientBuffer bounds each client's pending-frame queue.
// Fan-out is non-blocking: when a client's buffer is full the
// frame is dropped FOR THAT CLIENT only, so one slow consumer
// can never stall the shared hub (and thereby every other
// client). SSE is fire-and-forget — a dropped frame is a missed
// event, not a corrupted stream; dashboards re-fetch state.
//
// Except an invalidation (`w17.invalidate`): it is the generated client
// cache's correctness signal, and a dropped one leaves a stale list on a
// healthy stream. A client whose buffer cannot take one is ENDED instead:
// its EventSource reconnects and the client refetches what it shows.
const hubClientBuffer = 64

// TranscodeFunc turns one raw envelope delivery into the
// per-event JSON payload + the event's broadcast labels. Returns
// (skip=true) when the topic shouldn't be forwarded (e.g.
// a delivery the handler doesn't recognise); the source
// drops without erroring. Returns (err) when the envelope
// is corrupt — the source logs it (with channel and topic),
// reports it to the error reporter and drops the event; the SSE
// connection stays open.
//
// labels are the event's org/scope labels (envelope.labels,
// stamped at emit time). The source delivers the frame to a
// connected client only when every event label is satisfied by
// the client's principal labels (see [PrincipalLabelsFunc] +
// labelsSubset). Empty/nil event labels = broadcast to every
// authenticated client (the single-organization default).
type TranscodeFunc func(envelopeTopic string, envelope []byte) (payloadJSON []byte, labels map[string]string, skip bool, err error)

// PrincipalLabelsFunc derives a connected client's principal
// labels from its marshaled AuthResp bytes (userData from
// RequireAuth). The generated gateway supplies the domain
// specific implementation (proto.Unmarshal the AuthResp →
// AuthResp.Labels); a nil func or nil/empty userData yields a
// label-less principal — it then receives only unlabelled events.
type PrincipalLabelsFunc func(userData []byte) map[string]string

// NewEventbusEventSource wires the adapter against a
// SubscriberFactory + the set of channels that carry the domain's
// public events (+ the invalidate relay) + the domain-specific
// transcode. Callers (generated gateway main) pass every channel
// the FE's events are emitted on; the hub opens one bus
// subscriber per channel and composes them into a single SSE
// surface (one /w17-events route), so a public event on any of
// the domain's channels reaches the browser. The channel list
// should be non-empty and deterministically ordered by the
// caller.
// principal may be nil — every connected client is then
// label-less and the broadcast degrades to topic-only filtering
// (every authenticated client sees every public event, the
// single-organization posture).
func NewEventbusEventSource(factory eventbus.SubscriberFactory, channels []string, transcode TranscodeFunc, principal PrincipalLabelsFunc) *EventbusEventSource {
	return &EventbusEventSource{
		factory:   factory,
		channels:  channels,
		transcode: transcode,
		principal: principal,
		clients:   map[*hubClient]struct{}{},
		now:       time.Now,
	}
}

// WithRowScopes makes the hub deliver cache invalidations (the reserved
// w17.invalidate topic) by the data range of the audience it serves: to
// the clients who may READ the rows an invalidation names, whoever wrote
// them — a staff member, a job, a subscriber. The invalidation carries
// those rows' data-scope values, by scope name (eventbus.RowScopes:
// the row's own value when the mutation returned the row, else what
// storage held every touched row to); principalScopes derives a connected
// client's scopes from its AuthResp (`scopes`).
//
// orgScopes are the organization-axis scopes of the domain's models;
// ownerScopes the owner-axis ones, passed only by an audience whose range
// is the caller's own rows (`default_scope: OWNER`). For each of them an
// invalidation that carries a value reaches only a client holding that
// same value; a client without it never matches. A scope the invalidation
// does not carry is unknown — the rows of a staff member's organization-
// range write may be anyone's in the organization — and does not narrow
// it: the organization (labels, or the org-axis values) still does. An
// invalidation that carries no labels is delivered, on an isolating hub,
// only when it carries every org-axis value and they are the client's.
//
// A domain event carries a row's DATA, not only its id, so on this hub it
// reaches no one its row would not: see [EventbusEventSource.WithEventRows].
// Returns e for chaining. Call before the first Subscribe.
func (e *EventbusEventSource) WithRowScopes(orgScopes, ownerScopes []string, principalScopes PrincipalLabelsFunc) *EventbusEventSource {
	e.orgScopes = append([]string(nil), orgScopes...)
	e.ownerScopes = append([]string(nil), ownerScopes...)
	e.principalScopes = principalScopes
	return e
}

// EventRowsFunc reads the row a domain event carries off its envelope: the
// row's data-scope values by scope name — present for every scope of the
// row's model, "" where the event does not carry the value — and whether
// the event carries a row at all. Codegen writes one per audience gateway.
type EventRowsFunc func(topic string, envelope []byte) (scopes map[string]string, row bool)

// WithEventRows makes a row-scoped hub ([EventbusEventSource.WithRowScopes])
// deliver a domain event by the row it carries, as the audience's reads
// would return that row:
//
//   - each org- or owner-axis scope the row's model has must be the
//     client's own value. A value the event does not carry is unknown: an
//     unknown OWNER value reaches nobody (the row could be anyone's in the
//     organization, and the event carries its contents); an unknown org
//     value leaves the organization to the labels.
//   - an event that carries no row (rows reports false, or no reader is
//     set) is delivered by its labels on an organization-range hub, and to
//     NOBODY on an owner-range one: its payload is not tied to a row the
//     client may read, and labels partition by organization only — a
//     member would receive what her colleagues' reads never return to her.
//
// Returns e for chaining. Call before the first Subscribe.
func (e *EventbusEventSource) WithEventRows(rows EventRowsFunc) *EventbusEventSource {
	e.eventRows = rows
	return e
}

// WithOwnerLifted names the entities (touched model names, as an
// invalidation carries them, or `<group>.<name>` when another module's
// model shares the name) this audience serves at the organization
// range although its default is the owner's — a method of it widens to the
// organization (`(w17.widen_scope)`) and returns that model. Their
// invalidations are not narrowed by owner, so a member's list of the
// organization's rows hears about a colleague's row changing, as the
// method that lists them shows it. Returns e for chaining.
func (e *EventbusEventSource) WithOwnerLifted(entities ...string) *EventbusEventSource {
	if len(entities) == 0 {
		return e
	}
	e.ownerLifted = map[string]bool{}
	for _, n := range entities {
		e.ownerLifted[n] = true
	}
	return e
}

// Subscribe implements EventSource.Subscribe. Registers a new
// client with the shared hub (opening the single bus subscriber
// on the first client), returns the client's receive channel,
// and spawns a cleanup goroutine that deregisters + closes the
// channel when the request context cancels.
func (e *EventbusEventSource) Subscribe(ctx context.Context, topics []string, userData []byte) (<-chan Event, error) {
	if e.factory == nil {
		return nil, fmt.Errorf("eventbus source: nil factory")
	}
	if e.transcode == nil {
		return nil, fmt.Errorf("eventbus source: nil transcode")
	}
	if err := e.ensureOpen(); err != nil {
		return nil, err
	}

	wanted := make(map[string]struct{}, len(topics))
	for _, t := range topics {
		wanted[t] = struct{}{}
	}
	var labels map[string]string
	if e.principal != nil {
		labels = e.principal(userData)
	}
	c := &hubClient{wanted: wanted, labels: labels, user: PrincipalOf(userData), out: make(chan Event, hubClientBuffer), ended: make(chan struct{})}
	if e.rowScoped() {
		c.scopes = e.principalScopes(userData)
	}

	e.mu.Lock()
	e.clients[c] = struct{}{}
	e.mu.Unlock()

	// The labels above are the principal's entitlement AT CONNECT. When the
	// stream runs under the re-auth watchdog (WatchStreamAuth), every probe
	// publishes the principal's current AuthResp; a membership removed or a
	// role changed since connect shows up there with the credential still
	// valid. Without this the hub kept delivering on the connect-time labels
	// for the life of the connection. A changed entitlement ENDS the client
	// rather than swapping its labels in place: the browser reconnects and
	// is admitted on the fresh principal through the same path as everyone
	// else, and no frame is ever filtered by a mix of old and new labels.
	var changed <-chan struct{}
	watch := streamPrincipalFrom(ctx)
	if watch != nil && e.principal != nil {
		changed = watch.changed
	}

	go func() {
	wait:
		for {
			select {
			case <-ctx.Done():
				break wait
			case <-c.ended:
				break wait
			case <-changed:
				// The labels, and on a row-scoped hub the data scopes the
				// client is filtered by: a scope value can move while the
				// labels stay (an axis carried in scopes only).
				latest := watch.latest()
				if labelsEqual(e.principal(latest), labels) &&
					(!e.rowScoped() || labelsEqual(e.principalScopes(latest), c.scopes)) {
					continue
				}
				break wait
			}
		}
		e.mu.Lock()
		delete(e.clients, c)
		e.mu.Unlock()
		// Safe to close outside the lock: deliveries push to
		// c.out only while holding e.mu, and the delete above
		// (under the same lock) happens-before this close — so
		// no fan-out can send to c.out after it's deleted.
		close(c.out)
	}()
	return c.out, nil
}

// labelsEqual reports whether two principal label sets are the same
// entitlement. nil and empty are the same set.
func labelsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if bv, ok := b[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// openDrainTimeout bounds the cleanup drain of a FAILED open attempt.
// The drain's stop half — cancelling the consume loops — is synchronous and
// already done when the wait begins; only the wait for callbacks that are
// already inside a handler is bounded here. Without a bound one wedged
// handler would pin the open path (and therefore every connecting client)
// for the process lifetime.
const openDrainTimeout = 10 * time.Second

// ensureOpen lazily opens one shared bus subscriber per channel
// on the first client. `opened` flips true only after EVERY
// channel opened, so a transient subscribe failure lets the next
// connecting client retry the whole set (rather than wedging the
// surface for the process lifetime). All channels feed the same
// handleDelivery, so deliveries from every channel land in the one
// shared hub.
//
// **Nothing here runs under e.mu.** e.mu guards the client set, and the
// hub's own bus handler takes it on every delivery (handleDelivery →
// anyInterested). The open path does broker I/O, and on failure it drains
// what it opened — and both shipped adapters' Drain waits for in-flight
// handler callbacks. Draining under e.mu therefore closed a cycle: the
// drain waited for a delivery that was waiting for e.mu, with no timeout
// on either side, so one transient subscribe failure coinciding with one
// delivery in flight held the client-set lock for the rest of the process.
// Every later /w17-events request and every delivery blocked behind it.
// openMu serializes the attempts instead, so concurrent first clients still
// open the set exactly once while deliveries keep flowing throughout.
func (e *EventbusEventSource) ensureOpen() error {
	if e.isOpened() {
		return nil
	}
	if len(e.channels) == 0 {
		return fmt.Errorf("eventbus source: no channels configured")
	}

	e.openMu.Lock()
	defer e.openMu.Unlock()
	// Re-check: a concurrent attempt may have opened the set while we queued.
	if e.isOpened() {
		return nil
	}

	subs := make([]eventbus.Subscriber, 0, len(e.channels))
	// Retrying the whole set is only cheap if a failed attempt leaves nothing
	// behind. Channels opened before the failing one are already subscribed
	// and their consume loops are already running; dropping the slice on the
	// floor leaks one set of them per retry, and a broker outage retries once
	// per reconnecting client.
	drainAll := func() {
		ctx, cancel := context.WithTimeout(context.Background(), openDrainTimeout)
		defer cancel()
		for _, sub := range subs {
			_ = sub.Drain(ctx)
		}
	}
	for _, channel := range e.channels {
		sub, err := e.factory.Subscriber(context.Background(), channel)
		if err != nil {
			drainAll()
			return fmt.Errorf("eventbus source: subscriber for channel %q: %w", channel, err)
		}
		ch := channel
		handler := func(ctx context.Context, topic string, envelope []byte) error {
			return e.handleDelivery(ctx, ch, topic, envelope)
		}
		// EveryTopic, not `**`: the hub forwards the reserved `w17.*`
		// topics (cache invalidation) as well as the domain's events, and
		// `**` leaves the reserved ones out for the domain subscribers that
		// cannot decode them.
		if err := sub.Subscribe(context.Background(), eventbus.EveryTopic, handler); err != nil {
			// Drain this one too: Subscriber() handed back a live handle
			// whether or not the subscription took.
			subs = append(subs, sub)
			drainAll()
			return fmt.Errorf("eventbus source: subscribe on channel %q: %w", channel, err)
		}
		subs = append(subs, sub)
	}

	e.mu.Lock()
	e.subs = subs
	e.opened = true
	e.mu.Unlock()
	return nil
}

// isOpened reads the lazy-open flag under the client-set lock. Split out so
// the open path can consult it without holding that lock across any broker
// call or drain.
func (e *EventbusEventSource) isOpened() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.opened
}

// handleDelivery is the single shared bus handler. Skips the
// transcode entirely when no connected client wants the topic,
// transcodes once otherwise, then fans the frame out to every
// interested client. Returning nil acks the delivery (the bus
// protocol is at-least-once / fire-and-forget at this layer —
// there's no error envelope into the FE).
//
// A transcode error means the envelope could not be decoded — a corrupt
// payload or a producer/consumer schema mismatch. The event is dropped for
// every client (it cannot be rendered), and the drop is logged with its
// channel and topic and reported, since nothing downstream will ever see it.
func (e *EventbusEventSource) handleDelivery(ctx context.Context, channel, topic string, envelope []byte) error {
	if !e.anyInterested(topic) {
		return nil
	}
	if eventbus.IsWriteOutcomeTopic(topic) {
		// A batched write's outcome is the SDK's own message, decoded here
		// rather than by the domain's transcode, and it has one audience:
		// the caller who sent the row.
		payload, user, err := transcodeWriteOutcome(envelope)
		if err != nil {
			e.reportTranscodeFailure(ctx, channel, topic, err)
			return nil
		}
		e.fanOut(topic, delivery{outcome: true, user: user}, Event{Topic: topic, Data: payload})
		return nil
	}
	payload, labels, skip, err := e.transcode(topic, envelope)
	if err != nil {
		e.reportTranscodeFailure(ctx, channel, topic, err)
		return nil
	}
	if skip {
		return nil
	}
	d := delivery{labels: labels}
	if e.rowScoped() {
		if topic == eventbus.W17InvalidateTopic {
			d.scopes = invalidateScopes(envelope)
			if e.ownerLiftedEntity(envelope) {
				for _, name := range e.ownerScopes {
					delete(d.scopes, name)
				}
			}
		} else {
			d.domain = true
			if e.eventRows != nil {
				d.scopes, d.row = e.eventRows(topic, envelope)
			}
		}
	}
	e.fanOut(topic, d, Event{Topic: topic, Data: payload})
	return nil
}

// delivery is what decides who receives one event.
type delivery struct {
	labels map[string]string
	// scopes: an invalidation's rows' values (nil off a row-scoped hub);
	// a domain event's row's (EventRowsFunc).
	scopes map[string]string
	// domain: a domain event on a row-scoped hub; row: it carries a row.
	domain, row bool
	// outcome: a batched write's outcome, for user's connections only.
	outcome bool
	user    string
}

// transcodeWriteOutcome decodes a batched write's outcome
// (w17pb.WriteOutcome) into the frame body and its audience. The routing
// fields are cleared before marshaling: a client is not told the key it
// was selected by.
func transcodeWriteOutcome(envelope []byte) (payload []byte, user string, err error) {
	var out w17pb.WriteOutcome
	if err := proto.Unmarshal(envelope, &out); err != nil {
		return nil, "", fmt.Errorf("write outcome unmarshal: %w", err)
	}
	user = out.GetUser()
	out.User = ""
	out.Labels = nil
	payload, err = MarshalProto(&out)
	if err != nil {
		return nil, "", fmt.Errorf("write outcome marshal: %w", err)
	}
	return payload, user, nil
}

// rowScoped reports a hub configured by [EventbusEventSource.WithRowScopes].
func (e *EventbusEventSource) rowScoped() bool {
	return e.principalScopes != nil && (len(e.orgScopes) > 0 || len(e.ownerScopes) > 0)
}

// invalidateScopes reads an InvalidateEvent's `scopes` (field 5): the data
// scopes of the rows it names, by scope name. Read off the wire, so the
// hub needs no type; a field that does not parse yields what was read
// before it — fewer known scopes, which narrow less but never admit a
// client a carried value excludes.
// ownerLiftedEntity reports whether an invalidation names an entity the
// audience lifts (WithOwnerLifted): by its name alone, or by
// `<group>.<name>` — how an entity whose name another module's model
// shares is lifted, so the other module's invalidations stay narrowed.
func (e *EventbusEventSource) ownerLiftedEntity(envelope []byte) bool {
	if len(e.ownerLifted) == 0 {
		return false
	}
	group, message := invalidateEntity(envelope)
	return e.ownerLifted[message] || (group != "" && e.ownerLifted[group+"."+message])
}

// invalidateEntity reads InvalidateEvent.group (field 1) and .message
// (field 2) — the touched entity's group and name — off the wire bytes.
func invalidateEntity(envelope []byte) (group, message string) {
	b := envelope
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return group, message
		}
		b = b[n:]
		if (num == 1 || num == 2) && typ == protowire.BytesType {
			v, n := protowire.ConsumeBytes(b)
			if n < 0 {
				return group, message
			}
			if num == 1 {
				group = string(v)
			} else {
				message = string(v)
			}
			b = b[n:]
			continue
		}
		if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
			return group, message
		}
		b = b[n:]
	}
	return group, message
}

func invalidateScopes(envelope []byte) map[string]string {
	const field = 5
	out := map[string]string{}
	b := envelope
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return out
		}
		b = b[n:]
		if num != field || typ != protowire.BytesType {
			if n = protowire.ConsumeFieldValue(num, typ, b); n < 0 {
				return out
			}
			b = b[n:]
			continue
		}
		entry, n := protowire.ConsumeBytes(b)
		if n < 0 {
			return out
		}
		b = b[n:]
		var k, v string
		for len(entry) > 0 {
			en, et, m := protowire.ConsumeTag(entry)
			if m < 0 || et != protowire.BytesType {
				break
			}
			entry = entry[m:]
			val, m := protowire.ConsumeBytes(entry)
			if m < 0 {
				break
			}
			entry = entry[m:]
			switch en {
			case 1:
				k = string(val)
			case 2:
				v = string(val)
			}
		}
		if k != "" && v != "" {
			out[k] = v
		}
	}
	return out
}

// reportTranscodeFailure logs and reports a dropped, untranscodable
// delivery: at most once per topic per [transcodeReportEvery], the line
// carrying how many failures of that topic were suppressed since the last.
func (e *EventbusEventSource) reportTranscodeFailure(ctx context.Context, channel, topic string, err error) {
	v, _ := e.transcodeReports.LoadOrStore(topic, &transcodeReport{})
	r := v.(*transcodeReport)
	now := time.Now()
	if e.now != nil {
		now = e.now()
	}
	r.mu.Lock()
	if !r.last.IsZero() && now.Sub(r.last) < transcodeReportEvery {
		r.suppressed++
		r.mu.Unlock()
		return
	}
	suppressed := r.suppressed
	r.last, r.suppressed = now, 0
	r.mu.Unlock()
	more := ""
	if suppressed > 0 {
		more = fmt.Sprintf(" (%d more on this topic since the last report)", suppressed)
	}
	// channel and topic are %q-quoted (no line breaks reach the log), more is
	// a count, and err is the transcoder's.
	log.Printf("restgw: /w17-events dropped an event it could not transcode (channel %q, topic %q): %v%s", channel, topic, err, more) //nolint:gosec // G706: see above
	obscore.ReportError(ctx, fmt.Errorf("w17-events transcode (channel %q, topic %q)%s: %w", channel, topic, more, err))
}

// anyInterested reports whether at least one connected client
// subscribed to `topic` — a cheap gate so an unwanted delivery
// skips the (potentially non-trivial) transcode.
func (e *EventbusEventSource) anyInterested(topic string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	for c := range e.clients {
		if _, ok := c.wanted[topic]; ok {
			return true
		}
	}
	return false
}

// fanOut pushes one already-transcoded frame to every client
// subscribed to its topic AND entitled to it — the principal's
// labels must satisfy every event label (labelsSubset). Non-
// blocking per client (drop on full buffer); the send happens
// under e.mu so it can never race the close in the per-client
// cleanup goroutine.
func (e *EventbusEventSource) fanOut(topic string, d delivery, ev Event) {
	e.mu.Lock()
	defer e.mu.Unlock()
	// Label-based organization isolation is active when a principal-labels
	// deriver was configured.
	isolation := e.principal != nil
	for c := range e.clients {
		if _, ok := c.wanted[topic]; !ok {
			continue
		}
		switch {
		case d.outcome:
			// A write's outcome reaches the connections of the caller who
			// sent the row, and an outcome without one reaches nobody —
			// whatever the labels say: it is about one call, not about data
			// an organization shares.
			if d.user == "" || c.user != d.user {
				continue
			}
		case d.domain && !d.row:
			// A domain event that carries no row: by labels on an
			// organization-range hub, to no one on an owner-range one.
			if len(e.ownerScopes) > 0 || !entitled(isolation, d.labels, c.labels) {
				continue
			}
		case d.domain:
			// A row's data: the row's scopes decide, unknown owner = no one.
			if !e.mayReadRow(d.scopes, c.scopes) {
				continue
			}
			if !entitled(isolation, d.labels, c.labels) && !e.orgKnown(d.scopes) {
				continue
			}
		case d.scopes != nil:
			// An invalidation on a row-scoped hub: its rows' scopes decide,
			// on top of the organization.
			if !e.mayReadRows(d.scopes, c.scopes) {
				continue
			}
			if !entitled(isolation, d.labels, c.labels) && !e.orgKnown(d.scopes) {
				continue
			}
		default:
			if !entitled(isolation, d.labels, c.labels) {
				continue
			}
		}
		if c.overflowed {
			continue
		}
		select {
		case c.out <- ev:
		default:
			if topic == eventbus.W17InvalidateTopic {
				// A missed invalidation is a stale cache: end the stream
				// (after what it holds), so the client reconnects and
				// refetches. Nothing more is queued for it.
				c.overflowed = true
				if c.ended != nil {
					close(c.ended)
				}
				log.Printf("w17-events: a client could not take an invalidation (%d frames pending); its stream is ended so it reconnects and refetches", len(c.out))
				continue
			}
			// Buffer full — drop for this client only.
		}
	}
}

// entitled decides whether a connected principal receives an event.
//
// When organization isolation is active (a principal-labels
// deriver is configured — i.e. the surface declares the labels field it
// partitions by), an UNLABELLED event is delivered to NOBODY. It cannot
// be scoped to any organization, so there is no principal it can be shown to
// safely. A LABELLED event keeps the subset rule; with isolation off
// (no deriver — the single-organization default) an unlabelled event still
// broadcasts to every connected client.
//
// The rule got here in two steps, and both halves matter:
//
//  1. `labelsSubset(empty, …)` was vacuously true, so any event emitted
//     without labels — notably the reserved `w17.invalidate`, which
//     carries entity IDs — leaked to every connected organization.
//  2. Withholding it from LABEL-BEARING principals only (delivering it
//     to the label-less ones) inverted the fail-closed branch it shares
//     with the row side: a scope decorator that cannot resolve an
//     unambiguous value deliberately stamps neither scope nor label, so
//     a scoped model refuses for that caller — and this consumer then
//     made that same caller the one audience for every unlabelled event
//     in the deployment. `len(orgs) != 1` includes ZERO memberships, so
//     the least-privileged principal was the widest audience.
//     Failing to resolve must never widen delivery.
//
// Consequence: on an isolating surface every event has to carry the
// label it is partitioned by — including cross-organization cache
// invalidation, which is why [eventbus.EmitInvalidate] labels
// InvalidateEvent from the emitting request's context. An event emitted
// outside any labelled request reaches nobody, by design: that is the
// fail-closed direction, and it is the same answer the row side gives.
func entitled(isolation bool, eventLabels, principalLabels map[string]string) bool {
	if isolation && len(eventLabels) == 0 {
		return false
	}
	return labelsSubset(eventLabels, principalLabels)
}

// mayReadRows: every org- and owner-axis scope the invalidation carries
// a value for is the client's own value. A scope it does not carry is
// unknown and narrows nothing; a client missing a carried scope matches
// nothing.
func (e *EventbusEventSource) mayReadRows(rowScopes, clientScopes map[string]string) bool {
	for _, names := range [][]string{e.orgScopes, e.ownerScopes} {
		for _, name := range names {
			v := rowScopes[name]
			if v == "" {
				continue
			}
			if c := clientScopes[name]; c == "" || c != v {
				return false
			}
		}
	}
	return true
}

// mayReadRow: the domain event's row is one the client's reads would
// return. For every org- and owner-axis scope the row's model has (a key
// of rowScopes), its value is the client's own; an owner value the event
// does not carry ("") reaches no one, an org value it does not carry is
// left to the labels. A scope the row's model does not have narrows
// nothing.
func (e *EventbusEventSource) mayReadRow(rowScopes, clientScopes map[string]string) bool {
	for _, name := range e.ownerScopes {
		v, has := rowScopes[name]
		if !has {
			continue
		}
		if c := clientScopes[name]; v == "" || c == "" || c != v {
			return false
		}
	}
	for _, name := range e.orgScopes {
		v := rowScopes[name]
		if v == "" {
			continue
		}
		if c := clientScopes[name]; c == "" || c != v {
			return false
		}
	}
	return true
}

// orgKnown: the invalidation carries a value for every org-axis scope, so
// [mayReadRows] already held the client to the rows' organization — an
// unlabelled invalidation (a job's, a subscriber's) can be delivered by it.
func (e *EventbusEventSource) orgKnown(rowScopes map[string]string) bool {
	if len(e.orgScopes) == 0 {
		return false
	}
	for _, name := range e.orgScopes {
		if rowScopes[name] == "" {
			return false
		}
	}
	return true
}

// labelsSubset reports whether every (key,value) in eventLabels is
// present with the same value in principalLabels — a principal is
// entitled to a labelled event iff it "possesses" all of the event's
// labels. (See [entitled] for the unlabelled-event isolation rule.)
func labelsSubset(eventLabels, principalLabels map[string]string) bool {
	for k, v := range eventLabels {
		// Presence, not the zero value: a missing key reads as "", which
		// would match an empty-valued event label.
		if pv, ok := principalLabels[k]; !ok || pv != v {
			return false
		}
	}
	return true
}
