//go:build !race

// The race detector changes what escapes and allocates, so allocation counts
// are only measured without it.

package redisclient

import (
	"context"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/redis/rueidis"
)

// The facade costs nothing: each operation generated code calls allocates no
// more than the driver calls the generated code made before the facade (the
// "direct" side of each case is that code, as the templates emitted it). The
// ceiling of each operation is therefore the driver's own count, measured
// beside it, so a driver upgrade that changes its pools moves both sides.
//
// Against the live Redis (W17_REDIS_ADDR): AllocsPerRun counts the whole
// process, so an in-process miniredis would count the server too. A garbage
// collection empties the driver's pools and a run it lands in counts the
// refills, so each count is the lowest of three runs.
func TestFacade_AllocatesNoMoreThanTheDriverCalls(t *testing.T) {
	addr := os.Getenv("W17_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("W17_REQUIRE_LIVE_REDIS") == "1" {
			t.Fatal("W17_REQUIRE_LIVE_REDIS=1 but W17_REDIS_ADDR is not set — refusing to skip-green")
		}
		t.Skip("W17_REDIS_ADDR not set — live Redis test skipped")
	}
	d, err := OpenDriver("redis://" + addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(d.Close)
	c := Wrap(d)
	ctx := context.Background()
	p := "w17:test:facade:" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	k, miss, h := p+"k", p+"miss", p+"h"
	val := []byte(`{"id":"1","name":"a"}`)
	keys := []string{p + "m1", p + "m2", p + "m3"}
	hkeys := []string{p + "h1", p + "h2", p + "h3"}
	pairs := []string{"id", "1", "name", "a", "count", "3"}
	for _, key := range append([]string{k}, keys...) {
		if err := c.Set(ctx, key, val, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, key := range append([]string{h}, hkeys...) {
		tx := c.Multi()
		tx.Del(key)
		tx.HSet(key, pairs)
		if err := tx.Exec(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.HSet(ctx, h, "f", val); err != nil {
		t.Fatal(err)
	}
	fail := func(err error) {
		if err != nil && !rueidis.IsRedisNil(err) && !IsNil(err) {
			t.Fatal(err)
		}
	}
	lowest := func(f func()) float64 {
		n := testing.AllocsPerRun(200, f)
		for range 2 {
			n = min(n, testing.AllocsPerRun(200, f))
		}
		return n
	}
	cases := []struct {
		name           string
		facade, direct func()
	}{
		{"Get", func() {
			_, err := c.Get(ctx, k)
			fail(err)
		}, func() {
			_, err := d.Do(ctx, d.B().Get().Key(k).Build()).AsBytes()
			fail(err)
		}},
		{"Get miss", func() {
			_, err := c.Get(ctx, miss)
			fail(err)
		}, func() {
			_, err := d.Do(ctx, d.B().Get().Key(miss).Build()).AsBytes()
			fail(err)
		}},
		{"Set", func() {
			fail(c.Set(ctx, k, val, 0))
		}, func() {
			fail(d.Do(ctx, d.B().Set().Key(k).Value(rueidis.BinaryString(val)).Build()).Error())
		}},
		{"Set with TTL", func() {
			fail(c.Set(ctx, k, val, 3600))
		}, func() {
			var cmd rueidis.Completed
			if ttl := int64(3600); ttl > 0 {
				cmd = d.B().Set().Key(k).Value(rueidis.BinaryString(val)).ExSeconds(ttl).Build()
			} else {
				cmd = d.B().Set().Key(k).Value(rueidis.BinaryString(val)).Build()
			}
			fail(d.Do(ctx, cmd).Error())
		}},
		{"Del", func() {
			fail(c.Del(ctx, miss))
		}, func() {
			fail(d.Do(ctx, d.B().Del().Key(miss).Build()).Error())
		}},
		{"Expire", func() {
			fail(c.Expire(ctx, k, 3600))
		}, func() {
			fail(d.Do(ctx, d.B().Expire().Key(k).Seconds(3600).Build()).Error())
		}},
		{"Persist", func() {
			fail(c.Persist(ctx, k))
		}, func() {
			fail(d.Do(ctx, d.B().Persist().Key(k).Build()).Error())
		}},
		{"HGet", func() {
			_, err := c.HGet(ctx, h, "f")
			fail(err)
		}, func() {
			_, err := d.Do(ctx, d.B().Hget().Key(h).Field("f").Build()).AsBytes()
			fail(err)
		}},
		{"HSet", func() {
			fail(c.HSet(ctx, h, "f", val))
		}, func() {
			fail(d.Do(ctx, d.B().Hset().Key(h).FieldValue().FieldValue("f", rueidis.BinaryString(val)).Build()).Error())
		}},
		{"HDel", func() {
			fail(c.HDel(ctx, h, "nope"))
		}, func() {
			fail(d.Do(ctx, d.B().Hdel().Key(h).Field("nope").Build()).Error())
		}},
		{"HGetAll", func() {
			_, err := c.HGetAll(ctx, hkeys[0])
			fail(err)
		}, func() {
			_, err := d.Do(ctx, d.B().Hgetall().Key(hkeys[0]).Build()).AsStrMap()
			fail(err)
		}},
		{"MGet", func() {
			vs, err := c.MGet(ctx, keys)
			fail(err)
			for i := range vs.Len() {
				_, _, err := vs.Bytes(i)
				fail(err)
			}
		}, func() {
			vs, err := d.Do(ctx, d.B().Mget().Key(keys...).Build()).ToArray()
			fail(err)
			for _, v := range vs {
				if v.IsNil() {
					continue
				}
				_, err := v.AsBytes()
				fail(err)
			}
		}},
		{"HGetAllMulti", func() {
			hs := c.HGetAllMulti(ctx, hkeys)
			for i := range hs.Len() {
				_, err := hs.Map(i)
				fail(err)
			}
		}, func() {
			cmds := make(rueidis.Commands, len(hkeys))
			for i, key := range hkeys {
				cmds[i] = d.B().Hgetall().Key(key).Build()
			}
			for _, r := range d.DoMulti(ctx, cmds...) {
				_, err := r.AsStrMap()
				fail(err)
			}
		}},
		{"Multi SET DEL", func() {
			tx := c.Multi()
			tx.Set(keys[0], val, 3600)
			tx.Del(miss)
			fail(tx.Exec(ctx))
		}, func() {
			tx := rueidis.Commands{d.B().Multi().Build()}
			if ttl := int64(3600); ttl > 0 {
				tx = append(tx, d.B().Set().Key(keys[0]).Value(rueidis.BinaryString(val)).ExSeconds(ttl).Build())
			} else {
				tx = append(tx, d.B().Set().Key(keys[0]).Value(rueidis.BinaryString(val)).Build())
			}
			tx = append(tx, d.B().Del().Key(miss).Build())
			tx = append(tx, d.B().Exec().Build())
			directExec(t, d.DoMulti(ctx, tx...))
		}},
		{"Multi hash replace", func() {
			tx := c.Multi()
			tx.Del(hkeys[1])
			tx.HSet(hkeys[1], pairs)
			tx.Expire(hkeys[1], 3600)
			fail(tx.Exec(ctx))
		}, func() {
			hset := d.B().Hset().Key(hkeys[1]).FieldValue()
			for i := 0; i+1 < len(pairs); i += 2 {
				hset = hset.FieldValue(pairs[i], pairs[i+1])
			}
			directExec(t, d.DoMulti(ctx,
				d.B().Multi().Build(),
				d.B().Del().Key(hkeys[1]).Build(),
				hset.Build(),
				d.B().Expire().Key(hkeys[1]).Seconds(3600).Build(),
				d.B().Exec().Build(),
			))
		}},
	}
	for _, tc := range cases {
		facade, direct := lowest(tc.facade), lowest(tc.direct)
		t.Logf("%s: facade %v, driver %v allocations", tc.name, facade, direct)
		if facade > direct {
			t.Errorf("%s: the facade allocates %v times, the driver call it replaces %v — the facade must not add one", tc.name, facade, direct)
		}
	}
}

// directExec is the generated transaction check before the facade.
func directExec(t *testing.T, rs []rueidis.RedisResult) {
	for _, r := range rs {
		if err := r.Error(); err != nil {
			t.Fatal(err)
		}
	}
	ms, err := rs[len(rs)-1].ToArray()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range ms {
		if err := m.Error(); err != nil {
			t.Fatal(err)
		}
	}
}
