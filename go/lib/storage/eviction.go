package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"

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
// On a cluster every master is asked: each holds a share of the keys. Every
// answer that arrives is judged; a master that does not answer is logged once
// by address, and the ones that did answer are still checked.
func checkEviction(ctx context.Context, spec StoreSpec, env string, c redis.UniversalClient, log *slog.Logger) error {
	if cc, ok := c.(*redis.ClusterClient); ok {
		return checkMasters(ctx, spec, env, clusterMasters(cc), log)
	}
	p, err := readPolicy(ctx, c)
	if err != nil {
		if cerr := bootDone(ctx, spec, env); cerr != nil {
			return cerr
		}
		warnUnread(spec, env, err, log)
		return nil
	}
	return judgePolicy(spec, env, p, log)
}

// bootDone is the boot context's error, when it is done: a server that did
// not answer a boot that gave up is not a silent server, and its
// once-per-process warning is kept for a boot that does reach it.
func bootDone(ctx context.Context, spec StoreSpec, env string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("store %q (%s): the eviction check was cut short: %w", spec.Name, env, err)
	}
	return nil
}

// eachMaster calls fn for every master of a cluster, concurrently, and
// returns once every call has (redis.ClusterClient.ForEachMaster).
type eachMaster func(ctx context.Context, fn func(ctx context.Context, addr string, c configGetter) error) error

func clusterMasters(cc *redis.ClusterClient) eachMaster {
	return func(ctx context.Context, fn func(context.Context, string, configGetter) error) error {
		return cc.ForEachMaster(ctx, func(ctx context.Context, m *redis.Client) error {
			return fn(ctx, m.Options().Addr, m)
		})
	}
}

// readMasters asks every master. The answers and the failures are collected
// under one mutex — never through a bounded channel, which a cluster with
// more masters than its buffer would fill while ForEachMaster still waits
// for every call to return. err is ForEachMaster's own failure (the cluster
// could not be listed at all).
func readMasters(ctx context.Context, each eachMaster) (answers []serverPolicy, failed []string, err error) {
	var mu sync.Mutex
	err = each(ctx, func(ctx context.Context, addr string, c configGetter) error {
		p, rerr := readPolicy(ctx, c)
		mu.Lock()
		defer mu.Unlock()
		if rerr != nil {
			failed = append(failed, addr+": "+rerr.Error())
			return nil
		}
		answers = append(answers, p)
		return nil
	})
	sort.Strings(failed)
	return answers, failed, err
}

// checkMasters judges every master's answer. A master that did not answer
// does not hide one that did: the answers are judged, and the silent masters
// are logged once.
func checkMasters(ctx context.Context, spec StoreSpec, env string, each eachMaster, log *slog.Logger) error {
	answers, failed, err := readMasters(ctx, each)
	if cerr := bootDone(ctx, spec, env); cerr != nil {
		return cerr
	}
	if len(answers) == 0 {
		switch {
		case err != nil:
		case len(failed) > 0:
			err = errors.New(strings.Join(failed, "; "))
		default:
			err = errors.New("the cluster listed no master")
		}
		warnUnread(spec, env, err, log)
		return nil
	}
	for _, p := range answers {
		if err := judgePolicy(spec, env, p, log); err != nil {
			return err
		}
	}
	if len(failed) > 0 || err != nil {
		detail := strings.Join(failed, "; ")
		if err != nil {
			detail = strings.TrimPrefix(detail+"; "+err.Error(), "; ")
		}
		logOnce(log, "evict-partial:"+spec.Name, func(l *slog.Logger) {
			l.Warn("storage: some masters of the store's Redis cluster did not answer CONFIG GET, so their eviction policy is not checked; the ones that answered were",
				"store", spec.Name, "variable", env, "eviction", spec.Eviction.String(), "needs", neededPolicy(spec.Eviction),
				"answered", len(answers), "unanswered", len(failed), "error", detail)
		})
	}
	return nil
}

func warnUnread(spec StoreSpec, env string, err error, log *slog.Logger) {
	logOnce(log, "evict-unread:"+spec.Name, func(l *slog.Logger) {
		l.Warn("storage: the store's Redis did not answer CONFIG GET, so its eviction policy is not checked; make sure it has the one the store needs",
			"store", spec.Name, "variable", env, "eviction", spec.Eviction.String(), "needs", neededPolicy(spec.Eviction), "error", err.Error())
	})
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
