package sysevents

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// A sync method's event is stored before the handler answers: Finish
// returns once the sink took it, and the middleware records it only once.
func TestSync_HTTPFinishStoresBeforeTheAnswer(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", BatchWait: time.Hour, Sink: sink})
	var storedAtAnswer int
	h := r.HTTPMiddleware(HTTPOptions{Origin: OriginREST})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.Describe(&Method{FullMethod: method, Sync: true})
		c.Finish(req.Context(), http.StatusCreated)
		storedAtAnswer = len(sink.events())
		w.WriteHeader(http.StatusCreated)
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/x", nil))
	closeOK(t, r)
	if storedAtAnswer != 1 {
		t.Fatalf("events stored when the handler answered: %d, want 1 (BatchWait is an hour: only the sync close writes it)", storedAtAnswer)
	}
	evs := sink.events()
	if len(evs) != 1 || evs[0].GetEdge().GetHttpStatus() != http.StatusCreated {
		t.Fatalf("events: %v", evs)
	}
}

// Finish on a method that is not sync does nothing: the middleware records
// the call after the answer, as always.
func TestSync_NotSyncIsTheEdgesAsBefore(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", BatchWait: time.Hour, Sink: sink})
	var stored int
	h := r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.Describe(&Method{FullMethod: method})
		c.Finish(req.Context(), http.StatusOK)
		stored = len(sink.events())
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/x", nil))
	closeOK(t, r)
	if stored != 0 || len(sink.events()) != 1 {
		t.Fatalf("stored at answer %d, after close %d", stored, len(sink.events()))
	}
}

// A sink that does not take the batch bounds the wait at SyncWait: the
// call goes on, its event still queued and written later.
func TestSync_WaitIsBounded(t *testing.T) {
	sink := newCollect()
	g := newGate(sink)
	r := New(Config{Service: "gw", SyncWait: 50 * time.Millisecond, Sink: g})
	h := r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		c := CallFrom(req.Context())
		c.Describe(&Method{FullMethod: method, Sync: true})
		start := time.Now()
		c.Finish(req.Context(), http.StatusOK)
		if d := time.Since(start); d < 40*time.Millisecond || d > 2*time.Second {
			t.Errorf("Finish waited %s, want about SyncWait", d)
		}
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/x", nil))
	close(g.open)
	closeOK(t, r)
	if len(sink.events()) != 1 {
		t.Fatalf("the late event: %d", len(sink.events()))
	}
}

// A gRPC edge (rpc, cli, MCP) waits in end, before it answers.
func TestSync_EdgeEndWaits(t *testing.T) {
	sink := newCollect()
	r := New(Config{Service: "gw", BatchWait: time.Hour, Sink: sink})
	ctx, end, err := r.StartEdge(context.Background(), EdgeStart{Origin: OriginRPC})
	if err != nil {
		t.Fatal(err)
	}
	CallFrom(ctx).Describe(&Method{FullMethod: method, Sync: true})
	end()
	if n := len(sink.events()); n != 1 {
		t.Fatalf("stored when end returned: %d", n)
	}
	end()
	closeOK(t, r)
	if n := len(sink.events()); n != 1 {
		t.Fatalf("after close: %d", n)
	}
}

func TestConfigFromEnv_SyncWait(t *testing.T) {
	env := func(m map[string]string) func(string) string { return func(k string) string { return m[k] } }
	if cfg, _ := configFromEnv("x", env(map[string]string{EnvSyncWait: "250ms"})); cfg.SyncWait != 250*time.Millisecond {
		t.Fatalf("set: %s", cfg.SyncWait)
	}
	if cfg, _ := configFromEnv("x", env(nil)); cfg.withDefaults().SyncWait != DefaultSyncWait {
		t.Fatalf("default: %s", cfg.withDefaults().SyncWait)
	}
}

// A call is recorded once, by whoever claims it first: a sync call's
// Finish made after the request ended — from a goroutine the handler left
// behind, racing the middleware's own end — records nothing more (and,
// under -race, shares nothing with it unguarded).
func TestSync_FinishAfterTheRequestRecordsOnce(t *testing.T) {
	for range 20 {
		sink := newCollect()
		r := New(Config{Service: "gw", Sink: sink})
		done := make(chan struct{})
		h := r.HTTPMiddleware(HTTPOptions{})(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
			c := CallFrom(req.Context())
			c.Describe(&Method{FullMethod: method, Sync: true})
			go func() {
				defer close(done)
				c.Finish(context.Background(), http.StatusAccepted)
			}()
		}))
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/x", nil))
		<-done
		closeOK(t, r)
		if evs := sink.events(); len(evs) != 1 {
			t.Fatalf("%d events, want 1", len(evs))
		}
	}
}
