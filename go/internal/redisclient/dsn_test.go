package redisclient

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/rueidis"
)

func TestParse(t *testing.T) {
	for _, c := range []struct {
		dsn     string
		cluster bool
		err     string
		check   func(t *testing.T, o rueidis.ClientOption)
	}{
		{dsn: "redis://bus:6379/0", check: func(t *testing.T, o rueidis.ClientOption) {
			if !slices.Equal(o.InitAddress, []string{"bus:6379"}) || !o.ForceSingleClient || o.SelectDB != 0 || o.TLSConfig != nil {
				t.Errorf("%+v", o)
			}
			if o.ConnWriteTimeout != DefaultTimeout || o.Dialer.Timeout != DefaultDialTimeout || o.ReadBufferEachConn != BufferEachConn ||
				o.WriteBufferEachConn != BufferEachConn || o.BlockingPoolSize != DefaultPoolSize() || !o.DisableCache || o.DisableRetry || o.RetryDelay == nil {
				t.Errorf("defaults %+v", o)
			}
		}},
		{dsn: "redis://bus", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.InitAddress[0] != "bus:6379" {
				t.Errorf("%v", o.InitAddress)
			}
		}},
		{dsn: "rediss://u:p@bus:6379/2?dial_timeout=3", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.Username != "u" || o.Password != "p" || o.SelectDB != 2 || o.TLSConfig == nil || o.TLSConfig.ServerName != "bus" || o.Dialer.Timeout != 3*time.Second {
				t.Errorf("%+v", o)
			}
		}},
		{dsn: "redis://:secret@bus/?db=4&protocol=2&client_name=me", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.Username != "" || o.Password != "secret" || o.SelectDB != 4 || !o.AlwaysRESP2 || o.ClientName != "me" {
				t.Errorf("%+v", o)
			}
		}},
		{dsn: "redis://bus?read_timeout=1s&write_timeout=2", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.ConnWriteTimeout != 2*time.Second {
				t.Errorf("timeout %v", o.ConnWriteTimeout)
			}
		}},
		{dsn: "redis://bus?read_timeout=-1&write_timeout=0", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.ConnWriteTimeout != -1 {
				t.Errorf("timeout %v", o.ConnWriteTimeout)
			}
		}},
		{dsn: "redis://bus?max_retries=0", check: func(t *testing.T, o rueidis.ClientOption) {
			if !o.DisableRetry {
				t.Error("retries left on")
			}
		}},
		{dsn: "redis://bus?pool_size=7&conn_max_lifetime=1h&conn_max_idle_time=-1", check: func(t *testing.T, o rueidis.ClientOption) {
			if o.BlockingPoolSize != 7 || o.ConnLifetime != time.Hour || o.BlockingPoolCleanup != 0 {
				t.Errorf("%+v", o)
			}
		}},
		{dsn: "rediss://h?skip_verify=true", check: func(t *testing.T, o rueidis.ClientOption) {
			if !o.TLSConfig.InsecureSkipVerify {
				t.Error("verify kept")
			}
		}},
		{dsn: "rediss://u:p@cfg.example:6379?cluster=true", cluster: true, check: func(t *testing.T, o rueidis.ClientOption) {
			if o.ForceSingleClient || !slices.Equal(o.InitAddress, []string{"cfg.example:6379"}) {
				t.Errorf("%+v", o)
			}
		}},
		{dsn: "redis://a:7000/0?cluster=1&addr=b:7001&addr=c:7002,d", cluster: true, check: func(t *testing.T, o rueidis.ClientOption) {
			if !slices.Equal(o.InitAddress, []string{"a:7000", "b:7001", "c:7002", "d:6379"}) {
				t.Errorf("%v", o.InitAddress)
			}
		}},
		{dsn: "redis://a:7000/?cluster=false"},
		{dsn: "redis://a:7000/3?cluster=true", err: "database 0 only"},
		{dsn: "redis://a:7000?cluster=yes", err: "want true or false"},
		{dsn: "redis://a:7000?cluster=true&cluster=true", err: "2 times"},
		{dsn: "redis://a:7000/x", err: "invalid database"},
		{dsn: "redis://a?addr=b:1", err: "cluster seed"},
		{dsn: "redis://a?skip_verify=true", err: "rediss"},
		{dsn: "redis://a?protocol=4", err: "protocol"},
		{dsn: "redis://a?dial_timeout=soon", err: "dial_timeout"},
		{dsn: "redis://a?pool_timeout=1s", err: "option pool_timeout tunes go-redis's connection pool"},
		{dsn: "redis://a?min_idle_conns=2", err: "min_idle_conns"},
		{dsn: "redis://a?route_randomly=true", err: "route_randomly"},
		{dsn: "redis://a?frobnicate=1", err: "unknown option frobnicate"},
		{dsn: "nats://a:4222", err: "scheme"},
		{dsn: "redis://", err: "no host"},
	} {
		o, cluster, err := Parse(c.dsn)
		if c.err != "" {
			if err == nil || !strings.Contains(err.Error(), c.err) {
				t.Errorf("Parse(%q) err %v, want %q", c.dsn, err, c.err)
			}
			continue
		}
		if err != nil || cluster != c.cluster {
			t.Errorf("Parse(%q) = %v, %v; want cluster %v", c.dsn, cluster, err, c.cluster)
			continue
		}
		if c.check != nil {
			c.check(t, o)
		}
	}
}

func TestRetryDelay_StopsAfterMaxAndBacksOff(t *testing.T) {
	f := retryDelay(3, 8*time.Millisecond, 20*time.Millisecond)
	var got []time.Duration
	for a := 1; a <= 4; a++ {
		got = append(got, f(a, rueidis.Completed{}, nil))
	}
	if want := []time.Duration{8 * time.Millisecond, 16 * time.Millisecond, 20 * time.Millisecond, -1}; !slices.Equal(got, want) {
		t.Errorf("delays %v, want %v", got, want)
	}
	if d := retryDelay(1, -1, -1)(1, rueidis.Completed{}, nil); d != 0 {
		t.Errorf("no backoff gave %v", d)
	}
}

func TestOpen_PicksTheClientTheDSNNames(t *testing.T) {
	m := miniredis.RunT(t)
	c, err := OpenDriver("redis://" + m.Addr() + "/0")
	if err != nil {
		t.Fatal(err)
	}
	if g, ok := c.(guarded); !ok || !g.single {
		t.Errorf("single DSN gave %T", c)
	}
	ctx := context.Background()
	if err := c.Do(ctx, c.B().Set().Key("k").Value("v").Build()).Error(); err != nil {
		t.Fatal(err)
	}
	c.Close()
	// A server that cannot be reached yet still gives a single client: it
	// dials again on use.
	c, err = OpenDriver("redis://127.0.0.1:1/0")
	if err != nil {
		t.Fatalf("unreachable single server: %v", err)
	}
	if err := c.Do(ctx, c.B().Ping().Build()).Error(); err == nil {
		t.Error("ping to nothing answered")
	}
	c.Close()
	// A cluster client needs the slots.
	if _, err := Open("redis://127.0.0.1:1/0?cluster=true"); err == nil {
		t.Error("a cluster with no reachable seed opened")
	}
	if _, err := Open("redis://127.0.0.1:1/0?cluster=maybe"); err == nil {
		t.Error("a bad cluster option opened")
	}
}

func TestHint_SaysToAddClusterOnMOVEDOnly(t *testing.T) {
	moved := errors.New("MOVED 12682 10.0.0.3:6379")
	got, ok := hint(moved)
	if !ok || !errors.Is(got, ErrClusterServer) || !errors.Is(got, moved) || !strings.Contains(got.Error(), "cluster=true") {
		t.Errorf("hint(MOVED) = %v, %v", got, ok)
	}
	if _, again := hint(got); again {
		t.Error("hinted twice")
	}
	for _, e := range []error{nil, rueidis.Nil, errors.New("NOGROUP no such key")} {
		if _, changed := hint(e); changed {
			t.Errorf("hint(%v) changed it", e)
		}
	}
	r := hintResult(rueidis.NewErrorResult(moved))
	if !errors.Is(r.Error(), ErrClusterServer) {
		t.Errorf("result not hinted: %v", r.Error())
	}
}

// A call whose context is done fails at once, without reaching (or
// opening) a connection; the client serves the next live call.
func TestOpen_ADoneContextFailsAtOnce(t *testing.T) {
	m := miniredis.RunT(t)
	c, err := OpenDriver("redis://" + m.Addr())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	done, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Do(done, c.B().Ping().Build()).Error(); !errors.Is(err, context.Canceled) {
		t.Errorf("Do on a done context = %v, want context.Canceled", err)
	}
	for _, r := range c.DoMulti(done, c.B().Ping().Build(), c.B().Ping().Build()) {
		if !errors.Is(r.Error(), context.Canceled) {
			t.Errorf("DoMulti on a done context = %v, want context.Canceled", r.Error())
		}
	}
	if err := c.Do(context.Background(), c.B().Ping().Build()).Error(); err != nil {
		t.Errorf("a live call after the done ones: %v", err)
	}
}
