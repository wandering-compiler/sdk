// Package redisclient is the SDK's one door to its Redis driver (rueidis).
//
// Generated code and the SDK's public API never name a driver type: they see
// [Client] (re-exported as lib/redis.Client) and its operations. Only the
// SDK's own packages reach the driver behind it, through [Driver] — this
// package is internal, so nothing outside the SDK can. Upgrading the driver,
// or replacing it, changes this package and the SDK packages that use
// [Driver], never a generated tree.
//
// This file opens a client from a DSN: one server, or a cluster.
//
// A DSN is `redis://` or `rediss://` (TLS), `[user:password@]host[:port]`,
// an optional database path `/N`, and options. One option is this
// package's: `cluster=true` names a cluster-mode server — a Redis Cluster,
// or ElastiCache / MemoryDB with cluster mode on — and the client then
// follows the cluster's slots, starting from the DSN's host (a
// configuration endpoint) and any `addr=` the DSN lists. Without it the
// client talks to the one server the DSN names; when that server is a
// cluster, every key another shard holds is refused with MOVED, and the
// error then says to add `cluster=true`. The client never guesses: a
// server is a cluster only when the DSN says so.
//
// A cluster has database 0 only, so a cluster DSN names no other.
//
// The driver is rueidis: commands that goroutines issue at the same time
// are pipelined onto a few shared connections (auto-pipelining), and a
// blocking read (XREADGROUP BLOCK) takes a connection of its own from a
// bounded pool.
//
// The options are the ones the go-redis DSN accepted, each mapped onto the
// multiplexed client (see Parse). An option that has no meaning for it — a
// connection-pool knob of go-redis — or that this package does not know is
// refused, naming it: rueidis's own parser would drop it silently.
package redisclient

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"math"
	"net"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/redis/rueidis"
)

// ClusterParam is the DSN option that names a cluster-mode server.
const ClusterParam = "cluster"

// The defaults a DSN does not override.
const (
	// DefaultTimeout bounds how long a connection waits for the replies
	// to what it sent (go-redis's read and write timeouts were 3 s, and
	// rueidis's own default is 10 s): a server that stops answering is
	// detected in this long. A blocking read is exempt; it waits for its
	// BLOCK and the caller's context.
	DefaultTimeout = 3 * time.Second
	// DefaultDialTimeout bounds opening one connection.
	DefaultDialTimeout = 5 * time.Second
	// BufferEachConn is the read and the write buffer of each connection
	// (rueidis's default is 0.5 MiB each). Every blocking read holds a
	// connection of its own, so the bus pays this per subscriber.
	BufferEachConn = 128 << 10
	// DefaultMaxRetries is how often a read-only command is retried
	// after a network error (go-redis's default). Writes are never
	// retried: a write that may have run must not run twice.
	DefaultMaxRetries = 3
	// DefaultMinRetryBackoff and DefaultMaxRetryBackoff bound the wait
	// before a retry (go-redis's defaults).
	DefaultMinRetryBackoff = 8 * time.Millisecond
	DefaultMaxRetryBackoff = 512 * time.Millisecond
	// DefaultConnMaxIdleTime closes a blocking-pool connection idle this
	// long (go-redis's default for its pool).
	DefaultConnMaxIdleTime = 30 * time.Minute
)

// DefaultPoolSize is the size of the pool blocking reads take their
// connections from: go-redis's pool size, so a process never holds more
// connections than it did.
func DefaultPoolSize() int { return 10 * runtime.GOMAXPROCS(0) }

// IsCluster reports whether dsn names a cluster-mode server.
func IsCluster(dsn string) (bool, error) {
	_, cluster, err := Parse(dsn)
	return cluster, err
}

// Open returns the client dsn names: a cluster client with `cluster=true`,
// else a single-server client.
//
// A single-server client is returned even when the server cannot be
// reached yet: it dials again on use, and the first command reports the
// failure. A cluster client needs the cluster's slots, so Open fails when
// none of its seed addresses answers.
func Open(dsn string) (*Client, error) {
	d, err := OpenDriver(dsn)
	if err != nil {
		return nil, err
	}
	return &Client{c: d}, nil
}

// OpenDriver is Open's driver client, for the SDK's own packages.
func OpenDriver(dsn string) (rueidis.Client, error) {
	opt, cluster, err := Parse(dsn)
	if err != nil {
		return nil, err
	}
	c, err := rueidis.NewClient(opt)
	if cluster {
		if err != nil {
			return nil, fmt.Errorf("redis cluster: %w", err)
		}
		return guarded{Client: c}, nil
	}
	if c == nil {
		return nil, fmt.Errorf("redis: %w", err)
	}
	return guarded{Client: c, single: true}, nil
}

// refused are go-redis DSN options that have no meaning for a multiplexed
// client: they tune go-redis's connection pool (or its cluster routing).
var refused = map[string]bool{
	"pool_fifo": true, "pool_timeout": true, "min_idle_conns": true, "max_idle_conns": true,
	"max_active_conns": true, "max_concurrent_dials": true, "conn_max_lifetime_jitter": true,
	"read_only": true, "route_by_latency": true, "route_randomly": true, "max_redirects": true,
}

// Parse turns dsn into the client's options and reports whether it names a
// cluster. It maps the go-redis options:
//
//	path /N, db          the database (a cluster: 0 only)
//	user:password@       AUTH
//	rediss://            TLS, verifying the host's name; skip_verify=true skips it
//	protocol             2 or 3 (RESP)
//	client_name          CLIENT SETNAME
//	dial_timeout         one connection's dial (default 5 s)
//	read_timeout,
//	write_timeout        one timeout, the larger of the two (default 3 s); -1 none
//	max_retries          retries of a read-only command (default 3; 0 or -1 none)
//	min_retry_backoff,
//	max_retry_backoff    the wait between them (default 8 ms … 512 ms)
//	pool_size            the blocking-read pool (default 10 × GOMAXPROCS)
//	conn_max_lifetime    a connection's lifetime (alias max_conn_age)
//	conn_max_idle_time   a blocking-pool connection's idle time (alias idle_timeout; default 30 min, -1 never)
//	addr                 more cluster seed addresses (cluster only)
//
// A duration is Go's (`3s`, `500ms`) or a number of seconds, where a number
// that is not positive means none. An option given twice (but addr) and
// every option not listed is refused.
func Parse(dsn string) (rueidis.ClientOption, bool, error) {
	var opt rueidis.ClientOption
	u, err := url.Parse(dsn)
	if err != nil {
		return opt, false, errors.New("redis DSN: not a URL")
	}
	if u.Scheme != "redis" && u.Scheme != "rediss" {
		return opt, false, fmt.Errorf("redis DSN: scheme %q, want redis or rediss", u.Scheme)
	}
	if u.Opaque != "" || u.Host == "" {
		return opt, false, errors.New("redis DSN: no host")
	}
	q := u.Query()
	for k, v := range q {
		if len(v) != 1 && k != "addr" {
			return opt, false, fmt.Errorf("redis DSN: %s given %d times", k, len(v))
		}
	}
	cluster := false
	if raw, set := q[ClusterParam]; set {
		if cluster, err = strconv.ParseBool(raw[0]); err != nil {
			return opt, false, fmt.Errorf("redis DSN: %s=%q, want true or false", ClusterParam, raw[0])
		}
		q.Del(ClusterParam)
	}
	host, addr := hostPort(u.Host)
	opt.InitAddress = []string{addr}
	if cluster {
		for _, a := range q["addr"] {
			for _, s := range strings.Split(a, ",") {
				if s = strings.TrimSpace(s); s != "" {
					_, sa := hostPort(s)
					opt.InitAddress = append(opt.InitAddress, sa)
				}
			}
		}
		q.Del("addr")
	} else {
		opt.ForceSingleClient = true
	}
	if u.User != nil {
		opt.Username = u.User.Username()
		opt.Password, _ = u.User.Password()
	}
	db, err := database(u.Path, q)
	if err != nil {
		return opt, false, err
	}
	if cluster && db != 0 {
		return opt, false, fmt.Errorf("redis DSN: database %d — a cluster has database 0 only", db)
	}
	opt.SelectDB = db
	if u.Scheme == "rediss" {
		opt.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
	}
	if err := applyOptions(&opt, q, u.Scheme == "rediss"); err != nil {
		return opt, false, err
	}
	return opt, cluster, nil
}

// hostPort returns the host and `host:port` of an address, the port 6379
// when it names none.
func hostPort(hp string) (host, addr string) {
	h, p, err := net.SplitHostPort(hp)
	if err != nil {
		h, p = strings.TrimSuffix(strings.TrimPrefix(hp, "["), "]"), ""
	}
	if h == "" {
		h = "localhost"
	}
	if p == "" {
		p = "6379"
	}
	return h, net.JoinHostPort(h, p)
}

// database reads the database from the path and the `db` option (which
// wins, as in go-redis).
func database(path string, q url.Values) (int, error) {
	db := 0
	if p := strings.Trim(path, "/"); p != "" {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return 0, fmt.Errorf("redis DSN: invalid database %q", p)
		}
		db = n
	}
	if v, set := q["db"]; set {
		n, err := strconv.Atoi(v[0])
		if err != nil || n < 0 {
			return 0, fmt.Errorf("redis DSN: invalid database %q", v[0])
		}
		db = n
		q.Del("db")
	}
	return db, nil
}

// applyOptions maps the remaining options onto opt and refuses the rest.
func applyOptions(opt *rueidis.ClientOption, q url.Values, tlsOn bool) error {
	opt.DisableCache = true
	opt.DialCtxFn = dial
	opt.ReadBufferEachConn = BufferEachConn
	opt.WriteBufferEachConn = BufferEachConn
	opt.Dialer.Timeout = DefaultDialTimeout
	opt.ConnWriteTimeout = DefaultTimeout
	opt.BlockingPoolSize = DefaultPoolSize()
	opt.BlockingPoolCleanup = DefaultConnMaxIdleTime
	maxRetries := DefaultMaxRetries
	minBackoff, maxBackoff := DefaultMinRetryBackoff, DefaultMaxRetryBackoff
	var readTO, writeTO *time.Duration
	for name, vals := range q {
		v := vals[0]
		var err error
		switch name {
		case "protocol":
			switch v {
			case "2":
				opt.AlwaysRESP2 = true
			case "3":
			default:
				err = errors.New("want 2 or 3")
			}
		case "client_name":
			opt.ClientName = v
		case "dial_timeout":
			var d time.Duration
			if d, err = duration(v); err == nil && d > 0 {
				opt.Dialer.Timeout = d
			}
		case "read_timeout":
			var d time.Duration
			if d, err = duration(v); err == nil {
				readTO = &d
			}
		case "write_timeout":
			var d time.Duration
			if d, err = duration(v); err == nil {
				writeTO = &d
			}
		case "max_retries":
			maxRetries, err = strconv.Atoi(v)
		case "min_retry_backoff":
			minBackoff, err = duration(v)
		case "max_retry_backoff":
			maxBackoff, err = duration(v)
		case "pool_size":
			var n int
			if n, err = strconv.Atoi(v); err == nil && n > 0 {
				opt.BlockingPoolSize = n
			}
		case "conn_max_lifetime", "max_conn_age":
			var d time.Duration
			if d, err = duration(v); err == nil && d > 0 {
				opt.ConnLifetime = d
			}
		case "conn_max_idle_time", "idle_timeout":
			var d time.Duration
			if d, err = duration(v); err == nil {
				switch {
				case d < 0:
					opt.BlockingPoolCleanup = 0 // never close an idle connection
				case d > 0:
					opt.BlockingPoolCleanup = d
				}
			}
		case "skip_verify":
			if !tlsOn {
				return errors.New("redis DSN: skip_verify needs rediss://")
			}
			var b bool
			if b, err = strconv.ParseBool(v); err == nil {
				opt.TLSConfig.InsecureSkipVerify = b
			}
		case "addr":
			return errors.New("redis DSN: addr lists cluster seed addresses; add " + ClusterParam + "=true or remove it")
		default:
			if refused[name] {
				return fmt.Errorf("redis DSN: option %s tunes go-redis's connection pool and has no meaning for the multiplexed client; remove it", name)
			}
			return fmt.Errorf("redis DSN: unknown option %s", name)
		}
		if err != nil {
			return fmt.Errorf("redis DSN: %s=%q: %w", name, v, err)
		}
	}
	if readTO != nil || writeTO != nil {
		to := time.Duration(math.MinInt64)
		for _, d := range []*time.Duration{readTO, writeTO} {
			if d != nil && *d > to {
				to = *d
			}
		}
		switch {
		case to == 0:
			to = DefaultTimeout
		case to < 0:
			to = -1 // no timeout
		}
		opt.ConnWriteTimeout = to
	}
	if maxRetries <= 0 {
		opt.DisableRetry = true
	} else {
		opt.RetryDelay = retryDelay(maxRetries, minBackoff, maxBackoff)
	}
	return nil
}

// dial opens one connection. A connection the client shares is opened by
// whichever call needs it first, and every call waiting on it gets the
// result; so the dial does not end with that one caller's cancellation
// (Dialer.Timeout still bounds it). The connection's handshake does run
// under the caller's context: a reconnect begun by a call already cancelled
// fails the calls waiting on it, once — the next call reconnects.
func dial(ctx context.Context, dst string, d *net.Dialer, tlsCfg *tls.Config) (net.Conn, error) {
	ctx = context.WithoutCancel(ctx)
	if tlsCfg != nil {
		return (&tls.Dialer{NetDialer: d, Config: tlsCfg}).DialContext(ctx, "tcp", dst)
	}
	return d.DialContext(ctx, "tcp", dst)
}

// duration reads a number of seconds or a Go duration, as go-redis did: a
// number that is not positive is -1 (none).
func duration(v string) (time.Duration, error) {
	if n, err := strconv.Atoi(v); err == nil {
		if n <= 0 {
			return -1, nil
		}
		return time.Duration(n) * time.Second, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		return 0, errors.New("want a duration")
	}
	return d, nil
}

// retryDelay allows max retries of a read-only command, backing off
// exponentially between lo and hi (a negative bound: no wait).
func retryDelay(max int, lo, hi time.Duration) rueidis.RetryDelayFn {
	return func(attempts int, _ rueidis.Completed, _ error) time.Duration {
		if attempts > max {
			return -1
		}
		if lo <= 0 || hi <= 0 {
			return 0
		}
		d := lo << min(attempts-1, 30)
		if d <= 0 || d > hi {
			d = hi
		}
		return d
	}
}

// guarded is the client Open returns. A call whose context is done
// already fails at once, before it reaches a connection: rueidis opens its
// pipelined connections lazily, one shared by every call that needs it, and
// a connection whose handshake ran under a done context fails every call
// waiting on it — a cancelled request would fail its live neighbours.
// A single-server client also turns a MOVED reply — the server is a
// cluster and another shard holds the key — into an error that says what to
// change.
//
// rueidis's MGet/MSet-style helpers tell a cluster client by its concrete
// type, so they do not split a cluster's keys by slot through this wrapper:
// the SDK sends every multi-key command same-slot by construction instead.
type guarded struct {
	rueidis.Client
	single bool // a single-server client: MOVED gets the hint
}

func (c guarded) Do(ctx context.Context, cmd rueidis.Completed) rueidis.RedisResult {
	if err := ctx.Err(); err != nil {
		return rueidis.NewErrorResult(err)
	}
	r := c.Client.Do(ctx, cmd)
	if c.single {
		return hintResult(r)
	}
	return r
}

func (c guarded) DoMulti(ctx context.Context, multi ...rueidis.Completed) []rueidis.RedisResult {
	if err := ctx.Err(); err != nil {
		return doneResults(len(multi), err)
	}
	rs := c.Client.DoMulti(ctx, multi...)
	if c.single {
		return hintResults(rs)
	}
	return rs
}

func (c guarded) DoCache(ctx context.Context, cmd rueidis.Cacheable, ttl time.Duration) rueidis.RedisResult {
	if err := ctx.Err(); err != nil {
		return rueidis.NewErrorResult(err)
	}
	r := c.Client.DoCache(ctx, cmd, ttl)
	if c.single {
		return hintResult(r)
	}
	return r
}

func (c guarded) DoMultiCache(ctx context.Context, multi ...rueidis.CacheableTTL) []rueidis.RedisResult {
	if err := ctx.Err(); err != nil {
		return doneResults(len(multi), err)
	}
	rs := c.Client.DoMultiCache(ctx, multi...)
	if c.single {
		return hintResults(rs)
	}
	return rs
}

func (c guarded) Dedicated(fn func(rueidis.DedicatedClient) error) error {
	if !c.single {
		return c.Client.Dedicated(fn)
	}
	return c.Client.Dedicated(func(d rueidis.DedicatedClient) error {
		return fn(movedHintDedicated{d})
	})
}

func (c guarded) Dedicate() (rueidis.DedicatedClient, func()) {
	d, cancel := c.Client.Dedicate()
	if !c.single {
		return d, cancel
	}
	return movedHintDedicated{d}, cancel
}

func doneResults(n int, err error) []rueidis.RedisResult {
	rs := make([]rueidis.RedisResult, n)
	for i := range rs {
		rs[i] = rueidis.NewErrorResult(err)
	}
	return rs
}

// movedHintDedicated is a single-server client's dedicated connection.
type movedHintDedicated struct{ rueidis.DedicatedClient }

func (d movedHintDedicated) Do(ctx context.Context, cmd rueidis.Completed) rueidis.RedisResult {
	return hintResult(d.DedicatedClient.Do(ctx, cmd))
}

func (d movedHintDedicated) DoMulti(ctx context.Context, multi ...rueidis.Completed) []rueidis.RedisResult {
	return hintResults(d.DedicatedClient.DoMulti(ctx, multi...))
}

func hintResult(r rueidis.RedisResult) rueidis.RedisResult {
	if hinted, ok := hint(r.Error()); ok {
		return rueidis.NewErrorResult(hinted)
	}
	return r
}

func hintResults(rs []rueidis.RedisResult) []rueidis.RedisResult {
	for i, r := range rs {
		rs[i] = hintResult(r)
	}
	return rs
}

// ErrClusterServer marks a MOVED reply to a client that is not a cluster
// client.
var ErrClusterServer = errors.New("the Redis server runs in cluster mode: add " + ClusterParam + "=true to the DSN")

// hint wraps a MOVED reply in ErrClusterServer; ok is false (and err
// unchanged) for any other error, or one already wrapped.
func hint(err error) (hinted error, ok bool) {
	if err == nil || errors.Is(err, ErrClusterServer) || !strings.HasPrefix(err.Error(), "MOVED ") {
		return err, false
	}
	return fmt.Errorf("%w (%w)", ErrClusterServer, err), true
}
