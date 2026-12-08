package ssr

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/ssr/ssrcore"
)

// Previews says what a link-preview bot gets.
type Previews int

const (
	// PreviewsHead (the default): the shell with the render's head
	// (title, og:*, twitter:*, canonical) — all a preview reads.
	PreviewsHead Previews = iota
	// PreviewsFull: the whole page, as a search crawler gets it.
	PreviewsFull
)

func (p Previews) String() string {
	if p == PreviewsFull {
		return "full"
	}
	return "head"
}

// PoolConfig bounds the runtimes.
type PoolConfig struct {
	// Min runtimes are kept warm (default 0: with no bot traffic there is
	// no runtime, and under lib/ssr/procengine no worker process; the first
	// bot's request starts one). Max render at once (default 4).
	Min, Max int
	// Idle closes a runtime unused this long, down to Min (default 5m).
	Idle time.Duration
	// Processes is the most worker processes the runtimes are divided
	// among (lib/ssr/procengine; default 2, at most Max), Threads each
	// one's GOMAXPROCS (default 2).
	Processes, Threads int
	// Spawn bounds a cold start — a runtime started for a waiting render
	// (with lib/ssr/procengine, a worker process too) — on its own, before
	// the render's own render.timeout starts (default 5s). Past it the bot
	// gets 503 with Retry-After and a ColdStartError is reported.
	Spawn time.Duration
	// MaxRenders recycles a runtime after this many renders (default 500), so
	// whatever the app's module state accumulates is bounded.
	MaxRenders int
}

// Config is one frontend's SSR, as codegen bakes it from w17/infra.yaml's
// `frontend.ssr:` block. Zero values take the defaults ([Config.WithDefaults]).
type Config struct {
	// Name is the frontend's workload name: the page cache's key segment and
	// the name in messages.
	Name string
	// Prefix is the gateway's env prefix (`APP_GATEWAY`): [Config.ApplyEnv]
	// reads `<Prefix>_SSR*`.
	Prefix string
	// Entry is the server bundle's path in the frontend's build, for messages.
	Entry string
	// Include are the routes rendered (default ["/**"]); Exclude are never
	// rendered and get the shell with noindex. Globs: `*` one path segment,
	// `**` any number of them.
	Include, Exclude []string
	// Bots overrides the bots recognised: nil or ["default"] is the
	// maintained list ([DefaultBots]); "default" in a longer list includes
	// it; another entry is a User-Agent substring of a search crawler, or of
	// a preview bot when written `preview:<substring>`.
	Bots []string
	// Previews is what a preview bot gets.
	Previews Previews
	// Locale is the engine's default locale (a BCP 47 tag), used only by a
	// URL that names none: the app's router decides from the URL. [New]
	// hands it and Heap to an engine that is an [EngineConfigurer].
	Locale string
	Pool   PoolConfig
	// Timeout bounds one render (default 2s); a bot also waits at most this
	// long for a free runtime.
	Timeout time.Duration
	// Heap caps one runtime's JavaScript heap (default 128 MiB).
	Heap int64
	// TTL is how long a cached page is served (default 24h).
	TTL time.Duration
	// MissPerMinute and MissBurst limit the renders one client address may
	// start (default 30 a minute, burst 10); a negative MissPerMinute is no
	// limit. A cache hit and joining a render already in flight are never
	// limited.
	MissPerMinute float64
	MissBurst     int
	// Off is the kill switch (`<Prefix>_SSR=off`): every request gets the
	// shell, as without SSR, with `Vary: User-Agent` kept.
	Off bool
}

// Defaults of [Config].
const (
	DefaultTimeout       = 2 * time.Second
	DefaultHeap          = ssrcore.DefaultHeap
	DefaultTTL           = 24 * time.Hour
	DefaultPoolMin       = 0
	DefaultPoolSpawn     = 5 * time.Second
	DefaultProcesses     = 2
	DefaultWorkerThreads = 2
	DefaultPoolMax       = 4
	DefaultPoolIdle      = 5 * time.Minute
	DefaultMaxRenders    = 500
	DefaultMissPerMinute = 30
	DefaultMissBurst     = 10
	// MinHeap is the smallest heap cap accepted: below it a bundle does not
	// load.
	MinHeap = ssrcore.MinHeap
)

// WithDefaults fills every zero value.
func (c Config) WithDefaults() Config {
	if len(c.Include) == 0 {
		c.Include = []string{"/**"}
	}
	if c.Timeout == 0 {
		c.Timeout = DefaultTimeout
	}
	if c.Heap == 0 {
		c.Heap = DefaultHeap
	}
	if c.TTL == 0 {
		c.TTL = DefaultTTL
	}
	if c.Pool.Max == 0 {
		c.Pool.Max = DefaultPoolMax
	}
	if c.Pool.Spawn == 0 {
		c.Pool.Spawn = DefaultPoolSpawn
	}
	if c.Pool.Processes == 0 {
		c.Pool.Processes = min(DefaultProcesses, c.Pool.Max)
	}
	if c.Pool.Threads == 0 {
		c.Pool.Threads = DefaultWorkerThreads
	}
	if c.Pool.Idle == 0 {
		c.Pool.Idle = DefaultPoolIdle
	}
	if c.Pool.MaxRenders == 0 {
		c.Pool.MaxRenders = DefaultMaxRenders
	}
	if c.MissPerMinute == 0 {
		c.MissPerMinute = DefaultMissPerMinute
	}
	if c.MissBurst == 0 {
		c.MissBurst = DefaultMissBurst
	}
	return c
}

// Validate refuses what cannot run: a bad glob, a pool whose min is over its
// max, a heap under MinHeap, a negative duration.
func (c Config) Validate() error {
	if c.Name == "" || strings.ContainsAny(c.Name, "/\\") || c.Name == "." || c.Name == ".." {
		return fmt.Errorf("ssr: frontend name %q is not one path segment", c.Name)
	}
	if _, err := NewRoutes(c.Include, c.Exclude); err != nil {
		return fmt.Errorf("ssr: frontend %s: %w", c.Name, err)
	}
	if _, err := NewBots(c.Bots); err != nil {
		return fmt.Errorf("ssr: frontend %s: %w", c.Name, err)
	}
	switch {
	case c.Pool.Max < 1:
		return fmt.Errorf("ssr: frontend %s: pool.max %d: want at least 1", c.Name, c.Pool.Max)
	case c.Pool.Min < 0 || c.Pool.Min > c.Pool.Max:
		return fmt.Errorf("ssr: frontend %s: pool.min %d: want 0 to pool.max (%d)", c.Name, c.Pool.Min, c.Pool.Max)
	case c.Pool.Processes < 1 || c.Pool.Processes > c.Pool.Max:
		return fmt.Errorf("ssr: frontend %s: %d worker processes: want 1 to pool.max (%d)", c.Name, c.Pool.Processes, c.Pool.Max)
	case c.Pool.Threads < 1 || c.Pool.Threads > maxThreads:
		return fmt.Errorf("ssr: frontend %s: %d worker threads: want 1 to %d", c.Name, c.Pool.Threads, maxThreads)
	case c.Pool.Max > maxPool:
		return fmt.Errorf("ssr: frontend %s: pool.max %d: want at most %d", c.Name, c.Pool.Max, maxPool)
	case c.Pool.Idle < 0, c.Pool.Spawn < 0, c.Timeout < 0, c.TTL < 0:
		return fmt.Errorf("ssr: frontend %s: a negative duration", c.Name)
	case c.Pool.MaxRenders < 1:
		return fmt.Errorf("ssr: frontend %s: pool recycling after %d renders: want at least 1", c.Name, c.Pool.MaxRenders)
	case c.Heap < MinHeap:
		return fmt.Errorf("ssr: frontend %s: render.heap %d bytes: want at least %d (16Mi)", c.Name, c.Heap, MinHeap)
	case c.MissBurst < 0:
		return fmt.Errorf("ssr: frontend %s: a negative miss burst", c.Name)
	}
	return nil
}

// The variables [Config.ApplyEnv] reads, after the gateway's env prefix.
// They win over the baked config (infra.yaml through codegen), which wins
// over the defaults.
const (
	// EnvSwitch, `off`, turns SSR off for this process (the kill switch);
	// `on` or unset leaves it as built.
	EnvSwitch = "_SSR"
	// EnvMissPerMinute and EnvMissBurst override the miss limit.
	EnvMissPerMinute = "_SSR_MISS_PER_MINUTE"
	EnvMissBurst     = "_SSR_MISS_BURST"
	// EnvPoolMin is the warm runtimes (pool.min, default 0), EnvPoolMax the
	// renders at once, which is the runtimes in all (pool.max, default 4).
	EnvPoolMin = "_SSR_POOL_MIN"
	EnvPoolMax = "_SSR_POOL_MAX"
	// EnvProcesses is the most worker processes (default 2, 1 to pool.max).
	EnvProcesses = "_SSR_PROCESSES"
	// EnvPoolIdle is how long an unused runtime lives (a Go duration,
	// default 5m); a worker process ends with its last runtime.
	EnvPoolIdle = "_SSR_POOL_IDLE"
	// EnvWorkerThreads is a worker process's GOMAXPROCS (default 2).
	EnvWorkerThreads = "_SSR_WORKER_THREADS"
)

// Upper bounds of what the environment (and the config) may set.
const (
	maxPool    = 256
	maxThreads = 256
	maxIdle    = 7 * 24 * time.Hour
)

// ApplyEnv reads the kill switch, the miss limit and the pool's shape from
// the environment (getenv nil = os.Getenv). A value it cannot read, or one
// out of bounds (pool.min over pool.max, more processes than pool.max), is
// refused, naming the variable.
func (c *Config) ApplyEnv(getenv func(string) string) error {
	if getenv == nil {
		getenv = os.Getenv
	}
	switch v := strings.ToLower(strings.TrimSpace(getenv(c.Prefix + EnvSwitch))); v {
	case "", "on", "1", "true":
	case "off", "0", "false":
		c.Off = true
	default:
		return fmt.Errorf("ssr: %s%s=%q: want on or off", c.Prefix, EnvSwitch, v)
	}
	if v := strings.TrimSpace(getenv(c.Prefix + EnvMissPerMinute)); v != "" {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || f < 0 || f != f || f > 1e9 {
			return fmt.Errorf("ssr: %s%s=%q: want a number of renders a minute (0 = no limit)", c.Prefix, EnvMissPerMinute, v)
		}
		if f == 0 {
			f = -1 // explicit "no limit", distinct from "unset"
		}
		c.MissPerMinute = f
	}
	if v := strings.TrimSpace(getenv(c.Prefix + EnvMissBurst)); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 {
			return fmt.Errorf("ssr: %s%s=%q: want a positive integer", c.Prefix, EnvMissBurst, v)
		}
		c.MissBurst = n
	}
	set := map[string]bool{}
	for _, iv := range []struct {
		env    string
		dst    *int
		lo, hi int
		want   string
	}{
		{EnvPoolMax, &c.Pool.Max, 1, maxPool, "renders at once"},
		{EnvPoolMin, &c.Pool.Min, 0, maxPool, "warm runtimes"},
		{EnvProcesses, &c.Pool.Processes, 1, maxPool, "worker processes"},
		{EnvWorkerThreads, &c.Pool.Threads, 1, maxThreads, "threads of a worker process"},
	} {
		v := strings.TrimSpace(getenv(c.Prefix + iv.env))
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < iv.lo || n > iv.hi {
			return fmt.Errorf("ssr: %s%s=%q: want %d to %d %s", c.Prefix, iv.env, v, iv.lo, iv.hi, iv.want)
		}
		*iv.dst = n
		set[iv.env] = true
	}
	if v := strings.TrimSpace(getenv(c.Prefix + EnvPoolIdle)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 || d > maxIdle {
			return fmt.Errorf("ssr: %s%s=%q: want a positive Go duration up to %s (5m, 30s)", c.Prefix, EnvPoolIdle, v, maxIdle)
		}
		c.Pool.Idle = d
	}
	eff := c.WithDefaults()
	// name is a value as the operator set it: the variable, or the built
	// config's key when the environment left it.
	name := func(env, key string, v int) string {
		if set[env] {
			return fmt.Sprintf("%s%s=%d", c.Prefix, env, v)
		}
		return fmt.Sprintf("%s %d (built in)", key, v)
	}
	if (set[EnvPoolMin] || set[EnvPoolMax]) && eff.Pool.Min > eff.Pool.Max {
		return fmt.Errorf("ssr: %s is over %s: the warm runtimes are at most the runtimes in all", name(EnvPoolMin, "pool.min", eff.Pool.Min), name(EnvPoolMax, "pool.max", eff.Pool.Max))
	}
	if (set[EnvProcesses] || set[EnvPoolMax]) && eff.Pool.Processes > eff.Pool.Max {
		return fmt.Errorf("ssr: %s is over %s: a worker process holds at least one runtime", name(EnvProcesses, "processes", eff.Pool.Processes), name(EnvPoolMax, "pool.max", eff.Pool.Max))
	}
	return nil
}
