package ssr

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/lib/eventbus"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Stamps are the invalidation stamps of one frontend: per entity type, the
// time of the last `w17.invalidate` for it. A cached page that read a type is
// stale when the type's stamp is not older than the page's render start.
//
// The store is the record (`<alias path>/<frontend>/inv/<group>/<Message>`,
// 8 bytes of Unix nanoseconds, not bundle-scoped); memory mirrors one value
// per type, read lazily from the store the first time a page needs it and
// moved by the subscriber. Every replica receives every event, so each
// replica's mirror follows; a replica started after an event reads it from
// the store.
type Stamps struct {
	d    kvfs.Driver
	base string
	now  func() time.Time

	mu  sync.Mutex
	mem map[Entity]stamp
}

type stamp struct {
	t      time.Time
	loaded bool
}

// NewStamps returns the stamps of one frontend on d under the alias path.
func NewStamps(d kvfs.Driver, aliasPath, frontend string, now func() time.Time) *Stamps {
	if now == nil {
		now = time.Now
	}
	return &Stamps{d: d, base: joinKey(aliasPath, frontend, "inv"), now: now, mem: map[Entity]stamp{}}
}

// segment is what a group or message may be in a key: a proto package or
// message name.
var segment = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.]{0,127}$`)

func (s *Stamps) key(e Entity) (string, bool) {
	if !segment.MatchString(e.Group) || !segment.MatchString(e.Message) {
		return "", false
	}
	return s.base + "/" + e.Group + "/" + e.Message, true
}

// Max returns the latest stamp of the given types (zero when none was ever
// invalidated).
func (s *Stamps) Max(ctx context.Context, es []Entity) (time.Time, error) {
	var max time.Time
	for _, e := range es {
		t, err := s.get(ctx, e)
		if err != nil {
			return time.Time{}, err
		}
		if t.After(max) {
			max = t
		}
	}
	return max, nil
}

func (s *Stamps) get(ctx context.Context, e Entity) (time.Time, error) {
	s.mu.Lock()
	st, ok := s.mem[e]
	s.mu.Unlock()
	if ok && st.loaded {
		return st.t, nil
	}
	k, valid := s.key(e)
	if !valid {
		return time.Time{}, nil
	}
	stored, err := s.stored(ctx, k)
	if err != nil {
		return time.Time{}, fmt.Errorf("ssr: invalidation stamp %s: %w", e, err)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	st = s.mem[e]
	if stored.After(st.t) {
		st.t = stored
	}
	st.loaded = true
	s.mem[e] = st
	return st.t, nil
}

// stored reads the stamp at k from the store (zero when there is none).
func (s *Stamps) stored(ctx context.Context, k string) (time.Time, error) {
	rc, err := s.d.Open(ctx, k)
	switch {
	case errors.Is(err, kvfs.ErrNotFound):
		return time.Time{}, nil
	case err != nil:
		return time.Time{}, err
	}
	defer func() { _ = rc.Close() }()
	var b [8]byte
	if _, err := io.ReadFull(rc, b[:]); err != nil {
		return time.Time{}, nil
	}
	return time.Unix(0, int64(binary.BigEndian.Uint64(b[:]))), nil
}

// Bump records an invalidation of e at t: in memory at once, then in the
// store unless the store already holds a later one (read, then written: two
// replicas bumping at the same moment may still leave the earlier of the two
// stored, by the few milliseconds between their receipts; each replica's own
// mirror holds its own).
func (s *Stamps) Bump(ctx context.Context, e Entity, t time.Time) error {
	k, valid := s.key(e)
	if !valid {
		return fmt.Errorf("ssr: invalidation of %q/%q: not an entity type", e.Group, e.Message)
	}
	s.mu.Lock()
	st := s.mem[e]
	if !t.After(st.t) {
		s.mu.Unlock()
		return nil
	}
	st.t = t
	s.mem[e] = st
	s.mu.Unlock()
	if stored, err := s.stored(ctx, k); err == nil && !t.After(stored) {
		return nil
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(t.UnixNano()))
	return putBytes(ctx, s.d, k, b[:])
}

// Handle is the bus handler: a `w17.invalidate` event bumps its type's stamp
// to now. Other topics are ignored; an event that does not decode is dropped
// (returning nil acks it: a retry would not decode either).
func (s *Stamps) Handle(ctx context.Context, topic string, envelope []byte) error {
	if topic != eventbus.W17InvalidateTopic {
		return nil
	}
	var ev w17pb.InvalidateEvent
	if proto.Unmarshal(envelope, &ev) != nil || ev.GetGroup() == "" || ev.GetMessage() == "" {
		return nil
	}
	_ = s.Bump(ctx, Entity{Group: ev.GetGroup(), Message: ev.GetMessage()}, s.now())
	return nil
}

// Subscribe follows `w17.invalidate` on each channel (the gateway's hub
// channels) through the gateway's subscriber factory. The factory must
// deliver every event to every replica, as the /w17-events hub needs too.
// stop drains the subscriptions. Without a factory (no broker) only the TTL
// bounds a page.
func (s *Stamps) Subscribe(ctx context.Context, f eventbus.SubscriberFactory, channels []string) (stop func(context.Context) error, err error) {
	var subs []eventbus.Subscriber
	stop = func(ctx context.Context) error {
		var errs []error
		for _, sub := range subs {
			errs = append(errs, sub.Drain(ctx))
		}
		return errors.Join(errs...)
	}
	for _, ch := range channels {
		sub, err := f.Subscriber(ctx, ch)
		if err != nil {
			_ = stop(ctx)
			return nil, fmt.Errorf("ssr: invalidation subscriber on %q: %w", ch, err)
		}
		subs = append(subs, sub)
		if err := sub.Subscribe(ctx, eventbus.W17InvalidateTopic, s.Handle); err != nil {
			_ = stop(ctx)
			return nil, fmt.Errorf("ssr: subscribe to %s on %q: %w", eventbus.W17InvalidateTopic, ch, err)
		}
	}
	return stop, nil
}
