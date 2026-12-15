package inprocgrpc

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"google.golang.org/grpc"
)

// recordingUnary returns an interceptor that appends name to *log on the
// way in, checks it was handed the call's info, and calls its handler
// `calls` times, returning the last result.
func recordingUnary(t *testing.T, name string, log *[]string, wantInfo *grpc.UnaryServerInfo, calls int) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		if info != wantInfo {
			t.Errorf("%s: got info %p, want %p", name, info, wantInfo)
		}
		*log = append(*log, name)
		var resp any
		var err error
		for range calls {
			resp, err = h(ctx, req)
		}
		return resp, err
	}
}

type ctxKey struct{}

func TestChainUnary_OrderInfoAndPropagation(t *testing.T) {
	var log []string
	info := &grpc.UnaryServerInfo{FullMethod: "/x/Y"}
	ints := []grpc.UnaryServerInterceptor{
		recordingUnary(t, "a", &log, info, 1),
		// b rewrites ctx and req; c and the handler must see the rewrite.
		func(ctx context.Context, req any, info *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
			log = append(log, "b")
			return h(context.WithValue(ctx, ctxKey{}, "b"), req.(string)+"+b")
		},
		recordingUnary(t, "c", &log, info, 1),
	}
	wantErr := errors.New("boom")
	resp, err := chainUnary(ints)(context.Background(), "req", info, func(ctx context.Context, req any) (any, error) {
		log = append(log, "handler")
		if ctx.Value(ctxKey{}) != "b" || req != "req+b" {
			t.Errorf("handler got ctx value %v, req %v", ctx.Value(ctxKey{}), req)
		}
		return "resp", wantErr
	})
	if resp != "resp" || err != wantErr {
		t.Errorf("got %v, %v; want resp, %v", resp, err, wantErr)
	}
	if want := []string{"a", "b", "c", "handler"}; !reflect.DeepEqual(log, want) {
		t.Errorf("order %v, want %v", log, want)
	}
}

// An interceptor may call its handler more than once (a retry); every
// call must run the rest of the chain and the final handler afresh.
func TestChainUnary_HandlerCalledTwice(t *testing.T) {
	var log []string
	info := &grpc.UnaryServerInfo{FullMethod: "/x/Y"}
	ints := []grpc.UnaryServerInterceptor{
		recordingUnary(t, "a", &log, info, 1),
		recordingUnary(t, "retry", &log, info, 2),
		recordingUnary(t, "c", &log, info, 1),
		recordingUnary(t, "d", &log, info, 1),
	}
	n := 0
	resp, err := chainUnary(ints)(context.Background(), "req", info, func(ctx context.Context, req any) (any, error) {
		n++
		log = append(log, "handler")
		return n, nil
	})
	if resp != 2 || err != nil {
		t.Errorf("got %v, %v; want the second call's result", resp, err)
	}
	want := []string{"a", "retry", "c", "d", "handler", "c", "d", "handler"}
	if !reflect.DeepEqual(log, want) {
		t.Errorf("order %v, want %v", log, want)
	}
}

func TestChainUnary_Empty(t *testing.T) {
	if chainUnary(nil) != nil {
		t.Error("an empty chain must be nil")
	}
}

func passUnary(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	return h(ctx, req)
}

func finalUnary(context.Context, any) (any, error) { return nil, nil }

// TestChainUnary_Allocs pins the per-call cost of the chain itself: one
// handler closure per level except the innermost.
func TestChainUnary_Allocs(t *testing.T) {
	ctx := context.Background()
	info := &grpc.UnaryServerInfo{}
	for _, tc := range []struct {
		n   int
		max float64
	}{{2, 1}, {3, 2}} {
		ints := make([]grpc.UnaryServerInterceptor, tc.n)
		for i := range ints {
			ints[i] = passUnary
		}
		chained := chainUnary(ints)
		got := testing.AllocsPerRun(100, func() { _, _ = chained(ctx, nil, info, finalUnary) })
		if got > tc.max {
			t.Errorf("n=%d: %v allocs per call, want <= %v", tc.n, got, tc.max)
		}
	}
}

func TestChainStream_OrderInfoAndRetry(t *testing.T) {
	var log []string
	info := &grpc.StreamServerInfo{FullMethod: "/x/S"}
	rec := func(name string, calls int) grpc.StreamServerInterceptor {
		return func(srv any, ss grpc.ServerStream, gotInfo *grpc.StreamServerInfo, h grpc.StreamHandler) error {
			if gotInfo != info {
				t.Errorf("%s: wrong info", name)
			}
			log = append(log, name)
			var err error
			for range calls {
				err = h(srv, ss)
			}
			return err
		}
	}
	wantErr := errors.New("boom")
	err := chainStream([]grpc.StreamServerInterceptor{rec("a", 1), rec("retry", 2), rec("c", 1)})("srv", nil, info,
		func(srv any, ss grpc.ServerStream) error {
			if srv != "srv" {
				t.Errorf("handler got srv %v", srv)
			}
			log = append(log, "handler")
			return wantErr
		})
	if err != wantErr {
		t.Errorf("got %v, want %v", err, wantErr)
	}
	want := []string{"a", "retry", "c", "handler", "c", "handler"}
	if !reflect.DeepEqual(log, want) {
		t.Errorf("order %v, want %v", log, want)
	}
	if chainStream(nil) != nil {
		t.Error("an empty chain must be nil")
	}
}

func passStream(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, h grpc.StreamHandler) error {
	return h(srv, ss)
}

func finalStream(any, grpc.ServerStream) error { return nil }

func TestChainStream_Allocs(t *testing.T) {
	info := &grpc.StreamServerInfo{}
	for _, tc := range []struct {
		n   int
		max float64
	}{{2, 1}, {3, 2}} {
		ints := make([]grpc.StreamServerInterceptor, tc.n)
		for i := range ints {
			ints[i] = passStream
		}
		chained := chainStream(ints)
		got := testing.AllocsPerRun(100, func() { _ = chained(nil, nil, info, finalStream) })
		if got > tc.max {
			t.Errorf("n=%d: %v allocs per call, want <= %v", tc.n, got, tc.max)
		}
	}
}
