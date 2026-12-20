package runner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// AwaitEvent is a step's optional assertion that a PUBLIC event arrives on
// the gateway's `/w17-events` SSE stream after the step's call succeeds.
//
// The event is asynchronous — it lands after the triggering RPC returns and
// its state change commits (see the server-tier emit contract). So a step
// carrying an AwaitEvent runs subscribe→trigger→await: the runner opens the
// stream BEFORE issuing the call (the stream has no replay; a late subscribe
// would miss an event that fired between the response and the subscribe),
// runs the call and asserts its response, then waits up to the timeout for
// the first frame on Topic and matches its payload.
type AwaitEvent struct {
	// Topic is the `(w17.event).topic` to await (e.g. "task.created"). It
	// is both the assertion discriminator and the `?topics=` filter the
	// runner subscribes with.
	Topic string

	// Path is the events route on the gateway — baked from the REST
	// surface prefix, e.g. "/api/v1/w17-events". Joined onto the REST base
	// URL the runner targets.
	Path string

	// TimeoutMs bounds the wait for the event. Zero → DefaultAwaitTimeoutMs.
	TimeoutMs int

	// Match asserts against the received event's decoded payload, using the
	// SAME matcher vocabulary as Step.Expect (not_empty, regex, count,
	// capture, nested, exact). An empty Match asserts only that the event
	// arrived. Capture matchers bind into the shared scenario scope, so a
	// later step can use an id the event carried.
	//
	// Match also ATTRIBUTES the event: an event on Topic whose payload does
	// not match is skipped and the wait goes on, so a late event from an
	// earlier step's call cannot stand in for this one. A Match that pins
	// something this call produced (an id it returned, `${id}`) is what
	// makes the attribution exact; frames that arrived before this step's
	// call was sent are never considered.
	Match map[string]any

	// Absent turns the await into the opposite assertion: NO event on Topic
	// matching Match is delivered within the window (TimeoutMs, else
	// DefaultAwaitTimeoutMs). It is how a suite proves an event is not
	// delivered — to another organization, to a signed-out subscriber. The whole
	// window is waited out; a closed or failing stream fails the step,
	// since it proves nothing about delivery. Match may not capture.
	Absent bool

	// TokenFrom names the capture whose value is the bearer this
	// subscription presents, in place of the step's own principal — the
	// OTHER organization whose stream must stay silent, for example. Empty means
	// the step's principal.
	TokenFrom string

	// Headers, when non-nil, replace the step's headers on this
	// subscription (interpolated the same way). A header such as `W17-Org`
	// decides which principal a token resolves to, so a subscription made
	// as another principal usually needs its own.
	Headers map[string]string
}

// DefaultAwaitTimeoutMs is the await window applied when
// AwaitEvent.TimeoutMs is zero.
const DefaultAwaitTimeoutMs = 5000

// ErrAwaitTimeout is what [Subscription.Await] wraps when no event on the
// topic arrived within the timeout.
var ErrAwaitTimeout = errors.New("timeout")

// Event is one delivered SSE event: its topic (the `event:` line) and the
// decoded JSON payload (the `data:` line).
type Event struct {
	Topic string
	Data  map[string]any

	// Raw is the `data:` text as it arrived. Data is empty for a payload
	// that is not a JSON object, and a failure reported from Data alone
	// would then say `null` about a frame that said something.
	Raw string
}

// EventSubscriber opens a live subscription to the gateway's public event
// stream. The generated runner wires an [SSESubscriber] built from the REST
// target; a test double implements this interface directly.
type EventSubscriber interface {
	// Subscribe opens a stream for topics with the bearer token (empty when
	// the surface has no auth). The returned Subscription is live — the
	// server-side bus subscription is registered — by the time Subscribe
	// returns, so the caller may trigger the event immediately after.
	//
	// headers are the step's own `headers:` (already interpolated). They
	// matter here for the same reason they matter on the call: the gateway
	// forwards every request header to the auth method, and a
	// client-chosen header can decide WHICH principal the token resolves
	// to — `W17-Org` picks the active org, and the org's id is the
	// broadcast label the hub partitions by. Subscribing without them
	// authenticates the stream as a DIFFERENT (label-less) principal than
	// the call it is meant to observe, and on an isolating surface a
	// label-less principal receives nothing at all: the await would time
	// out while the feature under test worked.
	Subscribe(ctx context.Context, path string, topics []string, token string, headers map[string]string) (Subscription, error)
}

// Subscription is a live event stream. Await blocks for the next event on a
// topic; Close releases the underlying connection.
type Subscription interface {
	Await(ctx context.Context, topic string, timeout time.Duration) (Event, error)
	Close() error
}

// CredentialSubscriber is an [EventSubscriber] that can open a stream with a
// whole `Authorization` value rather than a bearer token — what a step with
// its own Credential needs, so the stream it observes is that credential's
// principal's. [SSESubscriber] implements it; a step with a Credential that
// awaits an event through a subscriber without it fails rather than
// subscribing as somebody else.
type CredentialSubscriber interface {
	SubscribeWithCredential(ctx context.Context, path string, topics []string, authorization string, headers map[string]string) (Subscription, error)
}

// Settable is a [Subscription] that can be told to ignore every frame it
// received before a moment. The runner marks the moment it sends the step's
// call, so a frame already delivered by then — an earlier step's late event
// — is never taken for this call's.
type Settable interface {
	IgnoreBefore(t time.Time)
}

// SSESubscriber subscribes to the gateway's `/w17-events` SSE broadcast over
// HTTP. It is the production [EventSubscriber]; the generated runner builds
// one from the REST target URL.
type SSESubscriber struct {
	BaseURL string
	Client  *http.Client

	signs bool
}

// WithSigner makes the subscriber sign with device keys, as
// [RESTCaller.WithSigner] does: the subscribe request is an authenticated
// call like any other. It returns s.
func (s *SSESubscriber) WithSigner(sg Signer) *SSESubscriber {
	s.Client = sg.Client(s.Client, s.BaseURL)
	s.signs = true
	return s
}

// NewSSESubscriber builds an SSE subscriber against baseURL (the REST base,
// e.g. "http://localhost:8080"). A nil client uses a fresh timeout-less
// client — the stream is long-lived, so per-await deadlines (not a client
// timeout) bound the wait.
func NewSSESubscriber(baseURL string, client *http.Client) *SSESubscriber {
	gateHost(baseURL)
	if client == nil {
		client = &http.Client{}
	}
	return &SSESubscriber{BaseURL: strings.TrimRight(baseURL, "/"), Client: client}
}

// Subscribe opens GET <base><path>?topics=<t,...> with an SSE Accept header,
// the bearer token and the step's own headers, and returns once the response
// headers arrive — at which point the gateway has already registered the bus
// subscription (HandleW17Events subscribes before flushing headers), so an
// event triggered next can't be missed.
//
// The step's headers are applied AFTER the built-ins and skip Authorization
// and Accept, so a `headers:` entry can override neither the credential nor
// the SSE content negotiation — the same rule [RESTCaller.Call] applies to
// the call itself.
func (s *SSESubscriber) Subscribe(ctx context.Context, path string, topics []string, token string, headers map[string]string) (Subscription, error) {
	if s.signs {
		return s.subscribe(withCallAuth(ctx, token, false), path, topics, "", headers)
	}
	authorization := ""
	if token != "" {
		authorization = "Bearer " + token
	}
	return s.subscribe(ctx, path, topics, authorization, headers)
}

// SubscribeWithCredential is Subscribe presenting authorization as the whole
// `Authorization` header (empty: none) — see [CredentialSubscriber]. Signing
// (WithSigner), a credential of the DPoP scheme is signed for like a token.
func (s *SSESubscriber) SubscribeWithCredential(ctx context.Context, path string, topics []string, authorization string, headers map[string]string) (Subscription, error) {
	if tok, ok := signedCredential(authorization); ok && s.signs {
		return s.Subscribe(ctx, path, topics, tok, headers)
	}
	return s.subscribe(ctx, path, topics, authorization, headers)
}

func (s *SSESubscriber) subscribe(ctx context.Context, path string, topics []string, authorization string, headers map[string]string) (Subscription, error) {
	streamCtx, cancel := context.WithCancel(ctx)
	target := s.BaseURL + path + "?topics=" + url.QueryEscape(strings.Join(topics, ","))
	req, err := http.NewRequestWithContext(streamCtx, http.MethodGet, target, nil)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("await_event: build subscribe request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") || strings.EqualFold(k, "Accept") {
			continue
		}
		req.Header.Set(k, v)
	}
	resp, err := s.Client.Do(req)
	if err != nil {
		cancel()
		return nil, fmt.Errorf("await_event: subscribe %s: %w", target, err)
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		cancel()
		return nil, fmt.Errorf("await_event: subscribe %s: status %d: %s", target, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return newSSESub(cancel, resp.Body), nil
}

// sseSub is one live SSE subscription: a reader goroutine parses frames off
// the response body into the frames channel; Await consumes them.
type sseSub struct {
	cancel    context.CancelFunc
	body      io.ReadCloser
	frames    chan sseFrame
	done      chan struct{}
	closeOnce sync.Once
	readErr   error

	mu    sync.Mutex
	since time.Time
}

// sseFrame is one parsed frame, when the reader parsed it, and why its
// `data:` could not be decoded (nil when it could).
type sseFrame struct {
	ev        Event
	at        time.Time
	decodeErr error
}

func newSSESub(cancel context.CancelFunc, body io.ReadCloser) *sseSub {
	sub := &sseSub{
		cancel: cancel,
		body:   body,
		frames: make(chan sseFrame, 16),
		done:   make(chan struct{}),
	}
	go sub.read()
	return sub
}

// IgnoreBefore implements [Settable].
func (s *sseSub) IgnoreBefore(t time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.since = t
}

// stale reports a frame received before the IgnoreBefore mark.
func (s *sseSub) stale(f sseFrame) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return f.at.Before(s.since)
}

// notJSON is the failure for a frame whose data is not a JSON object. An
// empty payload would read as "an event with no fields", which a Match
// asserting nothing accepts — a green over a frame nobody could read.
func notJSON(ev Event, err error) error {
	return fmt.Errorf("frame on topic %q carries data that is not a JSON object (%w): %q", ev.Topic, err, ev.Raw)
}

// read parses SSE frames (`event:` / `data:` lines, blank-line separated)
// off the body until the stream ends or the subscription is closed. Comment
// lines (`:` heartbeats) are ignored.
func (s *sseSub) read() {
	defer close(s.frames)
	sc := bufio.NewScanner(s.body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	var event, data string
	flush := func() {
		if event == "" && data == "" {
			return
		}
		var payload map[string]any
		var decodeErr error
		if data != "" {
			decodeErr = json.Unmarshal([]byte(data), &payload)
		}
		f := sseFrame{ev: Event{Topic: event, Data: payload, Raw: data}, at: time.Now(), decodeErr: decodeErr}
		select {
		case s.frames <- f:
		case <-s.done:
		}
		event, data = "", ""
	}
	for sc.Scan() {
		line := sc.Text()
		switch {
		case line == "":
			flush()
		case strings.HasPrefix(line, ":"):
			// SSE comment / heartbeat — ignore.
		case strings.HasPrefix(line, "event:"):
			event = strings.TrimSpace(line[len("event:"):])
		case strings.HasPrefix(line, "data:"):
			d := strings.TrimSpace(line[len("data:"):])
			if data == "" {
				data = d
			} else {
				data += "\n" + d
			}
		}
	}
	flush() // a final frame not terminated by a trailing blank line
	if err := sc.Err(); err != nil {
		s.readErr = err
	}
}

// Await blocks until the next event on topic arrives, the timeout fires, or
// the stream closes. Frames on other topics and heartbeats are skipped; an
// `error` frame is surfaced as a failure.
func (s *sseSub) Await(ctx context.Context, topic string, timeout time.Duration) (Event, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case <-ctx.Done():
			return Event{}, ctx.Err()
		case <-deadline.C:
			return Event{}, fmt.Errorf("%w after %s waiting for event on topic %q", ErrAwaitTimeout, timeout, topic)
		case f, ok := <-s.frames:
			if !ok {
				if s.readErr != nil {
					return Event{}, fmt.Errorf("event stream closed: %w", s.readErr)
				}
				return Event{}, fmt.Errorf("event stream closed before an event on topic %q arrived", topic)
			}
			if s.stale(f) {
				continue // delivered before this step's call was sent
			}
			ev := f.ev
			if ev.Topic == "error" {
				return Event{}, fmt.Errorf("event stream error frame: %s", ev.Raw)
			}
			if ev.Topic == topic {
				if f.decodeErr != nil {
					return Event{}, notJSON(ev, f.decodeErr)
				}
				return ev, nil
			}
			// A different topic (we asked for one, but stay tolerant of a
			// broadcast that carries siblings) — keep waiting.
		}
	}
}

// Next returns the next frame off the stream in ARRIVAL ORDER, whatever its
// topic — the read half an endpoint stream needs, where [sseSub.Await] is the
// broadcast-bus half that skips to a topic.
//
// The two must not be confused. `await_events` asks "did this topic show up
// among whatever the bus is carrying", and skipping siblings is correct
// there. An endpoint's own stream has no siblings: the frames ARE the
// response, so their order is part of the contract and a reader that skipped
// would turn "wrong order" into "passes".
//
// A closed stream is reported as [ErrStreamClosed] so the caller can tell
// "the server finished" from "the server went quiet", which is the whole
// difference between a stream that ended and one that hung.
func (s *sseSub) Next(ctx context.Context, timeout time.Duration) (Event, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	select {
	case <-ctx.Done():
		return Event{}, ctx.Err()
	case <-deadline.C:
		return Event{}, fmt.Errorf("timeout after %s waiting for the next frame", timeout)
	case f, ok := <-s.frames:
		if !ok {
			if s.readErr != nil {
				// BOTH wrapped: a caller matching ErrStreamClosed must
				// still be able to reach the read error underneath it.
				return Event{}, fmt.Errorf("%w: %w", ErrStreamClosed, s.readErr)
			}
			return Event{}, ErrStreamClosed
		}
		if f.ev.Topic == "error" {
			return Event{}, streamErrorFrame(f.ev)
		}
		if f.decodeErr != nil {
			return Event{}, notJSON(f.ev, f.decodeErr)
		}
		return f.ev, nil
	}
}

// Close cancels the request and unblocks the reader. Idempotent.
func (s *sseSub) Close() error {
	s.closeOnce.Do(func() {
		close(s.done)
		s.cancel()
		_ = s.body.Close()
	})
	return nil
}
