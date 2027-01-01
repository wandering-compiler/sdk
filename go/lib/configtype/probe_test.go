package configtype

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestServers(t *testing.T) {
	for _, tc := range []struct {
		kind, dsn string
		want      []string
	}{
		{KindSQL, "postgres://u:p@db.example.com/app", []string{"db.example.com:5432"}},
		{KindSQL, "host=a,b port=6432 user=u password=p", []string{"a:6432", "b:6432"}},
		{KindSQL, "host=/var/run/postgresql user=u", nil},
		{KindKV, "rediss://:p@cache.example.com:6380/1", []string{"cache.example.com:6380"}},
		{KindKVConn, "cache:6379", []string{"cache:6379"}},
		{KindBus, "nats://tok@n1:4222, nats://tok@n2:4222", []string{"n1:4222", "n2:4222"}},
		{KindObjectStore, "s3://K:S@bucket?endpoint=https://minio.example.com", []string{"minio.example.com"}},
		{KindObjectStore, "s3://bucket", nil},
		{KindObjectStore, "/var/lib/store", nil},
	} {
		got := Spec{Type: DSN, Kind: tc.kind}.Servers(tc.dsn)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.dsn, got, tc.want)
		}
	}
}

// Whatever a driver quotes, no credential of the value reaches the report.
func TestRunProbe_TheErrorCarriesNoCredential(t *testing.T) {
	defer swapProbes()()
	echo := func(_ context.Context, r ProbeRequest) (ProbeResult, error) {
		return ProbeResult{}, fmt.Errorf("cannot connect to %s", r.DSN)
	}
	RegisterProbe(KindSQL, "postgres", echo)
	RegisterProbe(KindSQL, SchemeKeywords, echo)
	RegisterProbe(KindBus, "nats", echo)
	for kind, dsns := range map[string][]string{
		KindSQL: {"postgres://app:s%2Fecret@h/db", "host=h user=app password=s/ecret", "postgres://h/db?user=app&password=s%2Fecret"},
		KindBus: {"nats://s%2Fecret@h:4222"},
	} {
		for _, dsn := range dsns {
			_, ok, err := RunProbe(context.Background(), Spec{Type: DSN, Kind: kind}, ProbeRequest{DSN: dsn})
			if !ok || err == nil {
				t.Fatalf("%s: not probed (%v)", dsn, err)
			}
			if strings.Contains(err.Error(), "s/ecret") || strings.Contains(err.Error(), "s%2Fecret") {
				t.Errorf("the error quotes the password: %v", err)
			}
		}
	}
}

func TestRunProbe_EndsWithItsContext(t *testing.T) {
	defer swapProbes()()
	release := make(chan struct{})
	defer close(release)
	RegisterProbe(KindKV, "redis", func(context.Context, ProbeRequest) (ProbeResult, error) { <-release; return ProbeResult{}, nil })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	// Also a bare host:port, and a Redis bus, by the KV probe.
	for _, r := range []struct{ kind, dsn string }{{KindKV, "redis://h"}, {KindKVConn, "h:6379"}, {KindBus, "redis://h"}} {
		_, ok, err := RunProbe(ctx, Spec{Type: DSN, Kind: r.kind}, ProbeRequest{DSN: r.dsn})
		if !ok || !IsTransient(err) {
			t.Errorf("%s %s: ok=%v err=%v, want a transient error", r.kind, r.dsn, ok, err)
		}
	}
}

func TestRunProbe_NothingToAsk(t *testing.T) {
	defer swapProbes()()
	for _, s := range []Spec{{Type: Port}, {Type: DSN, Kind: KindMail}, {Type: DSN, Kind: KindObjectStore}} {
		if _, ok, err := RunProbe(context.Background(), s, ProbeRequest{DSN: "/var/lib/x"}); ok || err != nil {
			t.Errorf("%+v: ok=%v err=%v", s, ok, err)
		}
	}
	if IsTransient(errors.New("password authentication failed")) {
		t.Error("a refusal is not transient")
	}
}

func swapProbes() func() {
	old := probes.m
	probes.m = map[string]Probe{}
	return func() { probes.m = old }
}
