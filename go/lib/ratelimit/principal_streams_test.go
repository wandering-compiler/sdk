package ratelimit

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"testing"

	"google.golang.org/grpc/peer"
)

// openPrincipal opens n streams as principal from remote and reports how
// many were admitted; the release funcs are returned so a test can close
// some.
func openPrincipal(l *Limiter, principal, remote string, n int) (opened int, releases []func()) {
	for range n {
		if ok, rel := l.OpenPrincipalStream(principal, streamReq(remote)); ok {
			opened++
			releases = append(releases, rel)
		}
	}
	return opened, releases
}

// A signed-in caller's streams are capped like an anonymous client's: the
// per-principal limit carries a stream cap — DefaultMaxStreams when nothing
// is stated — even with its per-minute rate off (the default: no
// principal_rate, no PER_MINUTE). The pentest's W17-ABUSE-03 found an
// authenticated client holding 64 SSE streams open on a gateway whose
// anonymous streams were capped at 32.
func TestNewPrincipal_StreamCapDefaultWithRateOff(t *testing.T) {
	l := NewPrincipal("SVCP", "REST", 0, 0)
	if l == nil {
		t.Fatal("NewPrincipal with the rate off returned nil: nothing caps a signed-in caller's streams")
	}
	if ok, _ := l.AllowPrincipal("u1", 1); !ok {
		t.Error("the rate is off: a call must be admitted without spending")
	}
	if got, _ := openPrincipal(l, "u1", "203.0.113.9:1", DefaultMaxStreams+5); got != DefaultMaxStreams {
		t.Errorf("%d streams opened by one principal, want the default cap %d", got, DefaultMaxStreams)
	}
}

// The cap is per principal, whatever address it comes from; an address holds
// sharedAddressStreams times the cap over all its accounts, so an office has
// room and accounts without end do not get allowances without end. A closed
// stream frees its slot.
func TestOpenPrincipalStream_PerPrincipalAndPerAddress(t *testing.T) {
	t.Setenv("SVCQ_PRINCIPAL_RATELIMIT_MAX_STREAMS", "3")
	l := NewPrincipal("SVCQ", "REST", 0, 0)
	n, rels := openPrincipal(l, "u1", "203.0.113.9:1", 5)
	if n != 3 {
		t.Fatalf("u1 opened %d, want 3", n)
	}
	total := n
	for i := range 2 * sharedAddressStreams {
		got, _ := openPrincipal(l, fmt.Sprintf("office-%d", i), "203.0.113.9:2", 3)
		total += got
	}
	if total != 3*sharedAddressStreams {
		t.Errorf("one address holds %d streams over all its accounts, want %d", total, 3*sharedAddressStreams)
	}
	if got, _ := openPrincipal(l, "u1", "198.51.100.7:1", 1); got != 0 {
		t.Error("the same principal from another address got a fresh allowance: the principal cap is not applied")
	}
	if got, _ := openPrincipal(l, "u3", "198.51.100.8:1", 3); got != 3 {
		t.Errorf("an unrelated principal on another address opened %d, want 3", got)
	}
	rels[0]()
	rels[0]() // a second release does nothing
	if got, _ := openPrincipal(l, "u1", "203.0.113.9:1", 2); got != 1 {
		t.Errorf("after one close u1 opened %d, want exactly 1", got)
	}
}

// Behind a proxy the deployment did not name as trusted every client has the
// proxy's address: signed-in callers keep their own caps, and the anonymous
// ones share a cap sized for many clients, not for one.
func TestStreamCaps_BehindAnUnnamedProxy(t *testing.T) {
	forwarded := func() *http.Request {
		r := streamReq("10.1.2.3:1")
		r.Header.Set("X-Forwarded-For", "203.0.113.50")
		return r
	}
	l := NewPrincipal("SVCU", "REST", 0, 0)
	for i := range DefaultMaxStreams + 8 {
		if ok, _ := l.OpenPrincipalStream(fmt.Sprintf("u%d", i), forwarded()); !ok {
			t.Fatalf("signed-in caller %d behind the proxy was refused its first stream", i+1)
		}
	}
	pub, opened := NewMethods("SVCU", "PUBLIC", "").Streams(), 0
	for range DefaultMaxStreams * (sharedAddressStreams + 1) {
		if ok, _ := pub.OpenStream(forwarded()); ok {
			opened++
		}
	}
	if opened != DefaultMaxStreams*sharedAddressStreams {
		t.Errorf("anonymous streams behind the proxy: %d opened, want %d", opened, DefaultMaxStreams*sharedAddressStreams)
	}
}

// The knob: the per-transport variable beats the surface one, 0 switches the
// cap off (and with the rate off the limiter is nil again), an unreadable
// value leaves the default standing.
func TestNewPrincipal_MaxStreamsKnob(t *testing.T) {
	t.Setenv("SVCK_PRINCIPAL_RATELIMIT_MAX_STREAMS", "5")
	t.Setenv("SVCK_PRINCIPAL_RATELIMIT_REST_MAX_STREAMS", "2")
	if got, _ := openPrincipal(NewPrincipal("SVCK", "REST", 0, 0), "u", "203.0.113.9:1", 9); got != 2 {
		t.Errorf("transport value: %d opened, want 2", got)
	}
	if got, _ := openPrincipal(NewPrincipal("SVCK", "RPC", 0, 0), "u", "203.0.113.9:1", 9); got != 5 {
		t.Errorf("surface value: %d opened, want 5", got)
	}
	t.Setenv("SVCK_PRINCIPAL_RATELIMIT_REST_MAX_STREAMS", "0")
	if l := NewPrincipal("SVCK", "REST", 0, 0); l != nil {
		t.Errorf("cap 0 and rate off: want nil (admits everything), got %+v", l.cfg)
	}
	t.Setenv("SVCK_PRINCIPAL_RATELIMIT_REST_MAX_STREAMS", "lots")
	if got, _ := openPrincipal(NewPrincipal("SVCK", "REST", 0, 0), "u", "203.0.113.9:1", 9); got != 5 {
		t.Errorf("unreadable transport value: %d opened, want the surface's 5 (a typo never lifts a bound)", got)
	}
	// With the rate on the cap holds too.
	t.Setenv("SVCK_PRINCIPAL_RATELIMIT_PER_MINUTE", "600")
	if got, _ := openPrincipal(NewPrincipal("SVCK", "RPC", 0, 0), "u", "203.0.113.9:1", 9); got != 5 {
		t.Errorf("rate on: %d opened, want 5", got)
	}
}

// Behind a trusted terminator that forwarded no usable address every client
// shares the terminator's key: the address half is skipped there (it would
// cap every signed-in client together), the principal half still holds.
func TestOpenPrincipalStream_CollapsedAddressCapsPerPrincipalOnly(t *testing.T) {
	t.Setenv("SVCC_PRINCIPAL_RATELIMIT_MAX_STREAMS", "2")
	t.Setenv("SVCC_PUBLIC_RATELIMIT_TRUSTED_PROXIES", "10.0.0.0/8")
	l := NewPrincipal("SVCC", "REST", 0, 0)
	if got, _ := openPrincipal(l, "u1", "10.1.2.3:1", 5); got != 2 {
		t.Errorf("u1 behind the terminator opened %d, want 2", got)
	}
	if got, _ := openPrincipal(l, "u2", "10.1.2.3:2", 5); got != 2 {
		t.Errorf("u2 behind the same terminator opened %d, want its own 2", got)
	}
	// A forwarded address is believed from the trusted terminator.
	r := streamReq("10.1.2.3:3")
	r.Header.Set("X-Forwarded-For", "203.0.113.50")
	if ok, _ := l.OpenPrincipalStream("u3", r); !ok {
		t.Fatal("u3's first stream from a forwarded address was refused")
	}
	r2 := streamReq("10.1.2.3:4")
	r2.Header.Set("X-Forwarded-For", "203.0.113.50")
	ok1, _ := l.OpenPrincipalStream("u4", r2)
	ok2, _ := l.OpenPrincipalStream("u4", r2)
	ok3, _ := l.OpenPrincipalStream("u4", r2)
	if !ok1 || !ok2 || ok3 {
		t.Errorf("u4 behind the terminator: got %v %v %v, want its cap of 2", ok1, ok2, ok3)
	}
}

func grpcPeer(ip string) context.Context {
	return peer.NewContext(context.Background(), &peer.Peer{Addr: &net.TCPAddr{IP: net.ParseIP(ip), Port: 1}})
}

// gRPC streams are capped like REST ones: the gateway's rpc transport had no
// stream cap at all, for anonymous or signed-in callers. OpenStreamCtx caps
// a call's client address (the public set's cap, DefaultMaxStreams by
// default); OpenPrincipalStreamCtx caps a signed-in caller per principal and
// per address.
func TestStreamCapsOverGRPC(t *testing.T) {
	pub := NewMethods("SVCG", "PUBLIC", "RPC")
	opened := 0
	var rels []func()
	for range DefaultMaxStreams + 3 {
		if ok, rel := pub.Streams().OpenStreamCtx(grpcPeer("203.0.113.9")); ok {
			opened++
			rels = append(rels, rel)
		}
	}
	if opened != DefaultMaxStreams {
		t.Errorf("anonymous gRPC streams from one address: %d opened, want %d", opened, DefaultMaxStreams)
	}
	if ok, _ := pub.Streams().OpenStreamCtx(grpcPeer("198.51.100.1")); !ok {
		t.Error("another address was refused")
	}
	rels[0]()
	if ok, _ := pub.Streams().OpenStreamCtx(grpcPeer("203.0.113.9")); !ok {
		t.Error("a closed stream did not free its slot")
	}

	t.Setenv("SVCG_PRINCIPAL_RATELIMIT_RPC_MAX_STREAMS", "2")
	pl := NewPrincipal("SVCG", "RPC", 0, 0)
	ok1, _ := pl.OpenPrincipalStreamCtx(grpcPeer("203.0.113.9"), "u1")
	ok2, _ := pl.OpenPrincipalStreamCtx(grpcPeer("203.0.113.9"), "u1")
	ok3, _ := pl.OpenPrincipalStreamCtx(grpcPeer("198.51.100.2"), "u1")
	ok4, _ := pl.OpenPrincipalStreamCtx(grpcPeer("203.0.113.9"), "u2")
	ok5, _ := pl.OpenPrincipalStreamCtx(grpcPeer("198.51.100.3"), "u3")
	if !ok1 || !ok2 || ok3 || !ok4 || !ok5 {
		t.Errorf("signed-in gRPC streams: got %v %v %v %v %v, want true true false (principal full) true true", ok1, ok2, ok3, ok4, ok5)
	}
	var nl *Limiter
	if ok, _ := nl.OpenStreamCtx(grpcPeer("203.0.113.9")); !ok {
		t.Error("nil limiter refused")
	}
}

// A nil limiter admits every stream.
func TestOpenPrincipalStream_NilAdmits(t *testing.T) {
	var l *Limiter
	if ok, rel := l.OpenPrincipalStream("u", streamReq("203.0.113.9:1")); !ok || rel == nil {
		t.Error("nil limiter must admit")
	}
}
