package redisclient

import (
	"context"
	"errors"

	"github.com/redis/rueidis"
)

// Client is a Redis client: one server, or a cluster (see Open). It is safe
// for concurrent use; commands that goroutines issue at the same time share
// a few pipelined connections.
//
// Its operations are the ones generated code needs. Each is a thin, concrete
// call onto the driver — no interface boxing, no allocation the driver call
// itself does not make (the alloc ceiling tests pin that). The SDK's own
// packages that need more of Redis (streams, scripts, cluster topology) take
// the driver client with [Driver].
type Client struct {
	c rueidis.Client
}

// ErrNil is the error of a read whose key (or hash field) does not exist.
var ErrNil = errors.New("redis: nil")

// IsNil reports whether err is [ErrNil].
func IsNil(err error) bool { return err == ErrNil || errors.Is(err, ErrNil) }

// Wrap returns the Client over a driver client (nil for nil). SDK-internal:
// tests and the SDK's own packages that built a driver client themselves.
func Wrap(c rueidis.Client) *Client {
	if c == nil {
		return nil
	}
	return &Client{c: c}
}

// Driver returns the driver client behind c (nil for nil). SDK-internal: it
// is the one place a driver type leaves this package.
func Driver(c *Client) rueidis.Client {
	if c == nil {
		return nil
	}
	return c.c
}

// nilErr turns the driver's nil reply into ErrNil.
func nilErr(err error) error {
	if rueidis.IsRedisNil(err) {
		return ErrNil
	}
	return err
}

// Close closes the client's connections. It always returns nil; the error
// is there so a Client is an io.Closer.
func (c *Client) Close() error {
	c.c.Close()
	return nil
}

// Ping sends PING.
func (c *Client) Ping(ctx context.Context) error {
	return c.c.Do(ctx, c.c.B().Ping().Build()).Error()
}

// Get reads key: GET. A missing key is [ErrNil].
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	b, err := c.c.Do(ctx, c.c.B().Get().Key(key).Build()).AsBytes()
	if err != nil {
		return nil, nilErr(err)
	}
	return b, nil
}

// Set writes key: SET, with an expiry of ttlSeconds when it is positive and
// none otherwise (a SET without EX also discards a previous TTL).
func (c *Client) Set(ctx context.Context, key string, value []byte, ttlSeconds int64) error {
	return c.c.Do(ctx, setCmd(c.c, key, value, ttlSeconds)).Error()
}

func setCmd(c rueidis.Client, key string, value []byte, ttlSeconds int64) rueidis.Completed {
	if ttlSeconds > 0 {
		return c.B().Set().Key(key).Value(rueidis.BinaryString(value)).ExSeconds(ttlSeconds).Build()
	}
	return c.B().Set().Key(key).Value(rueidis.BinaryString(value)).Build()
}

// Del removes key: DEL. A missing key is not an error.
func (c *Client) Del(ctx context.Context, key string) error {
	return c.c.Do(ctx, c.c.B().Del().Key(key).Build()).Error()
}

// Expire sets key's TTL: EXPIRE. As in Redis, a TTL that is not positive
// removes the key, and a missing key is not an error.
func (c *Client) Expire(ctx context.Context, key string, seconds int64) error {
	return c.c.Do(ctx, c.c.B().Expire().Key(key).Seconds(seconds).Build()).Error()
}

// Persist removes key's TTL: PERSIST.
func (c *Client) Persist(ctx context.Context, key string) error {
	return c.c.Do(ctx, c.c.B().Persist().Key(key).Build()).Error()
}

// HGet reads one field of the hash at key: HGET. A missing key or field is
// [ErrNil].
func (c *Client) HGet(ctx context.Context, key, field string) ([]byte, error) {
	b, err := c.c.Do(ctx, c.c.B().Hget().Key(key).Field(field).Build()).AsBytes()
	if err != nil {
		return nil, nilErr(err)
	}
	return b, nil
}

// HSet writes one field of the hash at key: HSET.
func (c *Client) HSet(ctx context.Context, key, field string, value []byte) error {
	return c.c.Do(ctx, c.c.B().Hset().Key(key).FieldValue().FieldValue(field, rueidis.BinaryString(value)).Build()).Error()
}

// HDel removes one field of the hash at key: HDEL.
func (c *Client) HDel(ctx context.Context, key, field string) error {
	return c.c.Do(ctx, c.c.B().Hdel().Key(key).Field(field).Build()).Error()
}

// HGetAll reads the hash at key: HGETALL. A missing key is an empty map,
// not an error.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	return c.c.Do(ctx, c.c.B().Hgetall().Key(key).Build()).AsStrMap()
}

// MGet reads keys in one MGET. A single-server command: on a cluster the
// keys must share a slot.
func (c *Client) MGet(ctx context.Context, keys []string) (Values, error) {
	ms, err := c.c.Do(ctx, c.c.B().Mget().Key(keys...).Build()).ToArray()
	if err != nil {
		return Values{}, err
	}
	return Values{ms: ms}, nil
}

// Values is MGet's answer, one value per key in order.
type Values struct {
	ms []rueidis.RedisMessage
}

// Len is the number of values.
func (v Values) Len() int { return len(v.ms) }

// Bytes returns the i-th value; ok is false when its key does not exist.
func (v Values) Bytes(i int) (b []byte, ok bool, err error) {
	m := &v.ms[i]
	if m.IsNil() {
		return nil, false, nil
	}
	if b, err = m.AsBytes(); err != nil {
		return nil, false, err
	}
	return b, true, nil
}

// HGetAllMulti reads the hashes at keys: one HGETALL each, sent together in
// one round trip (not atomically). Each answer carries its own error.
func (c *Client) HGetAllMulti(ctx context.Context, keys []string) Hashes {
	cmds := make(rueidis.Commands, len(keys))
	for i, k := range keys {
		cmds[i] = c.c.B().Hgetall().Key(k).Build()
	}
	return Hashes{rs: c.c.DoMulti(ctx, cmds...)}
}

// Hashes is HGetAllMulti's answer, one hash per key in order.
type Hashes struct {
	rs []rueidis.RedisResult
}

// Len is the number of hashes.
func (h Hashes) Len() int { return len(h.rs) }

// Map returns the i-th hash: empty when its key does not exist.
func (h Hashes) Map(i int) (map[string]string, error) { return h.rs[i].AsStrMap() }

// Multi starts a transaction: the commands queued on the Tx run atomically,
// between MULTI and EXEC, when Exec sends them — all in one round trip.
func (c *Client) Multi() Tx {
	cmds := make(rueidis.Commands, 1, txCap)
	cmds[0] = c.c.B().Multi().Build()
	return Tx{c: c.c, cmds: cmds}
}

// txCap is the room a Tx starts with: MULTI, EXEC and up to six commands
// queue without growing it.
const txCap = 8

// Tx is a transaction Multi started. Its commands answer nothing until
// Exec: a transaction cannot read what it writes.
type Tx struct {
	c    rueidis.Client
	cmds rueidis.Commands
}

// Set queues a SET (see Client.Set).
func (t *Tx) Set(key string, value []byte, ttlSeconds int64) {
	t.cmds = append(t.cmds, setCmd(t.c, key, value, ttlSeconds))
}

// Del queues a DEL.
func (t *Tx) Del(key string) {
	t.cmds = append(t.cmds, t.c.B().Del().Key(key).Build())
}

// HSet queues one HSET of the hash at key with fieldValues: field, value,
// field, value, … (an odd last element is ignored).
func (t *Tx) HSet(key string, fieldValues []string) {
	cmd := t.c.B().Hset().Key(key).FieldValue()
	for i := 0; i+1 < len(fieldValues); i += 2 {
		cmd = cmd.FieldValue(fieldValues[i], fieldValues[i+1])
	}
	t.cmds = append(t.cmds, cmd.Build())
}

// Expire queues an EXPIRE (see Client.Expire).
func (t *Tx) Expire(key string, seconds int64) {
	t.cmds = append(t.cmds, t.c.B().Expire().Key(key).Seconds(seconds).Build())
}

// Exec sends the transaction and returns its first error: a command the
// server refused while queueing it (which aborts the whole transaction), or
// one that failed while EXEC ran it (an element of EXEC's answer).
func (t *Tx) Exec(ctx context.Context) error {
	t.cmds = append(t.cmds, t.c.B().Exec().Build())
	rs := t.c.DoMulti(ctx, t.cmds...)
	for _, r := range rs {
		if err := r.Error(); err != nil {
			return err
		}
	}
	ms, err := rs[len(rs)-1].ToArray()
	if err != nil {
		return err
	}
	for i := range ms {
		if err := ms[i].Error(); err != nil {
			return err
		}
	}
	return nil
}
