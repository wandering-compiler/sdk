package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
)

// configGetter is the part of a Redis client the eviction check uses.
type configGetter interface {
	ConfigGet(ctx context.Context, parameter string) *redis.MapStringStringCmd
}

// serverPolicy is one server's answer.
type serverPolicy struct {
	maxmemory int64
	policy    string
}

// readPolicy asks one server for maxmemory and maxmemory-policy.
func readPolicy(ctx context.Context, c configGetter) (serverPolicy, error) {
	mm, err := c.ConfigGet(ctx, "maxmemory").Result()
	if err != nil {
		return serverPolicy{}, err
	}
	pol, err := c.ConfigGet(ctx, "maxmemory-policy").Result()
	if err != nil {
		return serverPolicy{}, err
	}
	raw, ok := mm["maxmemory"]
	if !ok {
		return serverPolicy{}, errors.New("CONFIG GET maxmemory answered nothing")
	}
	n, err := strconv.ParseInt(strings.TrimSpace(raw), 10, 64)
	if err != nil {
		return serverPolicy{}, fmt.Errorf("CONFIG GET maxmemory: %q", raw)
	}
	p, ok := pol["maxmemory-policy"]
	if !ok {
		return serverPolicy{}, errors.New("CONFIG GET maxmemory-policy answered nothing")
	}
	return serverPolicy{maxmemory: n, policy: strings.ToLower(strings.TrimSpace(p))}, nil
}

// checkEviction is the boot check of a KV store: with maxmemory 0 the
// server never evicts and nothing is checked; with maxmemory > 0 an
// EvictionNone store on a server whose policy is not noeviction refuses the
// boot, and an EvictionAllowed store on a noeviction server is logged once.
// A server that will not answer CONFIG (a managed Redis hiding it, a server
// not reachable yet) is logged once with the policy the store needs.
//
// On a cluster every master is asked: each holds a share of the keys.
func checkEviction(ctx context.Context, spec StoreSpec, env string, c redis.UniversalClient, log *slog.Logger) error {
	var answers []serverPolicy
	var readErr error
	if cc, ok := c.(*redis.ClusterClient); ok {
		ch := make(chan serverPolicy, 64)
		readErr = cc.ForEachMaster(ctx, func(ctx context.Context, m *redis.Client) error {
			p, err := readPolicy(ctx, m)
			if err == nil {
				ch <- p
			}
			return err
		})
		close(ch)
		for p := range ch {
			answers = append(answers, p)
		}
	} else {
		p, err := readPolicy(ctx, c)
		readErr = err
		if err == nil {
			answers = append(answers, p)
		}
	}
	if readErr != nil {
		logOnce(log, "evict-unread:"+spec.Name, func(l *slog.Logger) {
			l.Warn("storage: the store's Redis did not answer CONFIG GET, so its eviction policy is not checked; make sure it has the one the store needs",
				"store", spec.Name, "variable", env, "eviction", spec.Eviction.String(), "needs", neededPolicy(spec.Eviction), "error", readErr.Error())
		})
		return nil
	}
	for _, p := range answers {
		if err := judgePolicy(spec, env, p, log); err != nil {
			return err
		}
	}
	return nil
}

// judgePolicy applies the rule to one server's answer.
func judgePolicy(spec StoreSpec, env string, p serverPolicy, log *slog.Logger) error {
	if p.maxmemory <= 0 {
		return nil
	}
	evicts := p.policy != "noeviction"
	switch {
	case spec.Eviction == EvictionNone && evicts:
		return fmt.Errorf("store %q (%s) is declared eviction NONE, but its Redis evicts: maxmemory %d with maxmemory-policy %s — set maxmemory-policy noeviction (or maxmemory 0), or give the store a Redis of its own",
			spec.Name, env, p.maxmemory, p.policy)
	case spec.Eviction == EvictionAllowed && !evicts:
		logOnce(log, "evict-noeviction:"+spec.Name, func(l *slog.Logger) {
			l.Warn("storage: a cache store's Redis does not evict: once full, its writes fail with an out-of-memory error instead of evicting",
				"store", spec.Name, "variable", env, "maxmemory", p.maxmemory, "maxmemory_policy", p.policy, "fix", "set an allkeys-* or volatile-* policy")
		})
	}
	return nil
}

func neededPolicy(e Eviction) string {
	if e == EvictionAllowed {
		return "an evicting policy (allkeys-lru, …) with a maxmemory"
	}
	return "noeviction (or maxmemory 0)"
}
