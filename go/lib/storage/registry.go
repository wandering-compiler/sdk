package storage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/redis/rueidis"

	"github.com/wandering-compiler/sdk/go/internal/redisclient"
	"github.com/wandering-compiler/sdk/go/lib/dsnredact"
	"github.com/wandering-compiler/sdk/go/lib/fieldcrypt"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/crypted"
	kvfsstore "github.com/wandering-compiler/sdk/go/lib/kvfs/store"
	"github.com/wandering-compiler/sdk/go/lib/storage/internal/sysaccess"
)

// StoreSpec is a store the process opens, as codegen declares it.
type StoreSpec struct {
	// Name is the store's declared name.
	Name string
	Kind Kind
	// Eviction applies to a KV store only.
	Eviction Eviction
	// Legacy lists the 0.2 variables that named this store's location
	// (an upload root `<GW>_UPLOAD_<C>_ROOT`, a surface's
	// `<P>_DPOP_REDIS_DSN`), read in this order when the store's own
	// variable is unset — with one warning. Two set ones that differ refuse
	// the boot: they are one store now.
	Legacy []string
	// DevOptional lets the store stay unset under Config.Dev: its aliases
	// then answer ErrNotConfigured and the feature falls back (the DPoP
	// replay store's in-memory store on a dev process). Outside dev an
	// unset store refuses the boot as any other.
	DevOptional bool
	// Crypted keeps every object of this (object) store encrypted with the
	// project's field keyring (kvfs/crypted): its file fields are declared
	// `crypted`. The tier then needs the keyring (Config.Keys, else
	// W17_FIELD_KEYS) and refuses to boot without it.
	Crypted bool
}

// AliasSpec is an alias the tier may open.
type AliasSpec struct {
	// Key is the alias's declared key.
	Key string
	// Store names a StoreSpec of the same Config.
	Store string
	// Path is the alias's path on the store (object: `/`-separated,
	// normalised by [ObjectPath]; KV: a [KVPath] key prefix).
	Path string
	// Access is the tier's entitlement. Ignored for a system alias.
	Access Access
	// Feature marks a system feature's alias: opened only through
	// lib/storage/system, by feature, never by key.
	Feature Feature
	// DefaultTTL is a KV alias's `default_ttl` (0 = none).
	DefaultTTL time.Duration
}

// Config is what generated wiring knows about one tier.
type Config struct {
	// Tier names the tier in messages ("business", "gateway").
	Tier string
	// ProjectStores is EVERY store name of the project, not only the ones
	// this process opens: a W17_STORE_* variable naming another process's
	// store is normal in a shared env file and is not logged.
	ProjectStores []string
	// Stores are the stores this tier's aliases are on.
	Stores []StoreSpec
	// Aliases are the aliases this tier may open.
	Aliases []AliasSpec
	// Dev is W17_ENV=dev (see StoreSpec.DevOptional).
	Dev bool
	// LookupEnv and Environ read the environment (default os.LookupEnv,
	// os.Environ).
	LookupEnv func(string) (string, bool)
	Environ   func() []string
	// Logger receives the boot's warnings (default slog.Default()).
	Logger *slog.Logger
	// Keys is the field keyring a Crypted store encrypts with (default
	// fieldcrypt.FromEnv: W17_FIELD_KEYS, the public development key only
	// under W17_ENV=dev).
	Keys crypted.Keys
}

// Registry is one tier's opened aliases.
type Registry struct {
	tier    string
	aliases map[string]Handle
	system  map[Feature]sysaccess.Raw
	sysErr  map[Feature]error
	closers []func() error
}

// Handle is any alias handle: *ObjectReader, *ObjectWriter, *KVReader or
// *KVWriter.
type Handle interface {
	// Alias is the handle's alias key.
	Alias() string
	// Store is the store the alias is on.
	Store() string
	isHandle()
}

type openedStore struct {
	spec StoreSpec
	// env is the store's own variable (W17_STORE_<NAME>_DSN): what an
	// unset store asks to set.
	env string
	// from names the variable the value was read from, for messages: env,
	// or a legacy one as "<OLD> (the old name of W17_STORE_…)".
	from   string
	unset  bool
	object kvfs.Driver
	// local is a local object store's directory ("" otherwise).
	local string
	redis rueidis.Client
	// client is redis as a system feature receives it.
	client *redisclient.Client
}

// Open checks cfg, reads each store's variable, opens the stores and builds
// the tier's handles. It refuses: a store whose variable is unset ("store
// `media` is not configured: set W17_STORE_MEDIA_DSN"); a value whose
// scheme does not fit the declared kind; an EvictionNone store on a Redis
// that evicts (maxmemory > 0 and a policy other than noeviction); a
// configuration codegen should never produce (an alias on an undeclared
// store, a path that is not one, two aliases of one key).
func Open(ctx context.Context, cfg Config) (*Registry, error) {
	if cfg.LookupEnv == nil {
		cfg.LookupEnv = os.LookupEnv
	}
	if cfg.Environ == nil {
		cfg.Environ = os.Environ
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	specs, aliases, err := checkConfig(cfg)
	if err != nil {
		return nil, err
	}
	warnUnknownVars(cfg, log)

	r := &Registry{tier: cfg.Tier, aliases: map[string]Handle{}, system: map[Feature]sysaccess.Raw{}, sysErr: map[Feature]error{}}
	opened := map[string]*openedStore{}
	for _, name := range sortedKeys(specs) {
		spec := specs[name]
		o, err := r.openStore(ctx, cfg, spec, aliases, log)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		opened[name] = o
	}
	for _, a := range aliases {
		o := opened[a.Store]
		if a.Feature != 0 {
			if o.unset {
				r.sysErr[a.Feature] = notConfigured(o.spec.Name, o.env)
				continue
			}
			raw := sysaccess.Raw{Alias: a.Key, Store: a.Store, Env: o.env, Object: o.spec.Kind == KindObject, Path: a.Path, Redis: o.client}
			if o.object != nil {
				raw.Objects = &confinedDriver{confinedReader{d: o.object, path: a.Path, alias: a.Key, root: o.local}}
			}
			r.system[a.Feature] = raw
			continue
		}
		r.aliases[a.Key] = newHandle(a, o)
	}
	// A boot that gave up (a driver that does not look at the context)
	// gets no registry either.
	if err := ctx.Err(); err != nil {
		_ = r.Close()
		return nil, fmt.Errorf("storage: open: %w", err)
	}
	return r, nil
}

func newHandle(a AliasSpec, o *openedStore) Handle {
	if o.unset {
		return &unconfigured{alias: a.Key, store: a.Store, err: notConfigured(o.spec.Name, o.env)}
	}
	if o.spec.Kind == KindObject {
		rd := ObjectReader{alias: a.Key, store: a.Store, path: a.Path, r: confinedReader{d: o.object, path: a.Path, alias: a.Key, root: o.local}}
		if a.Access == AccessWrite {
			return &ObjectWriter{ObjectReader: rd, d: confinedDriver{rd.r}}
		}
		return &rd
	}
	kr := KVReader{alias: a.Key, store: a.Store, prefix: a.Path + ":", rdb: o.redis, defaultTTL: a.DefaultTTL}
	if a.Access == AccessWrite {
		return &KVWriter{KVReader: kr}
	}
	return &kr
}

// checkConfig refuses a configuration codegen must never produce, and
// returns the stores to open (only those an alias uses) and the aliases
// with their paths normalised.
func checkConfig(cfg Config) (map[string]StoreSpec, []AliasSpec, error) {
	all := map[string]StoreSpec{}
	envs := map[string]string{}
	for _, s := range cfg.Stores {
		if s.Name == "" {
			return nil, nil, errors.New("storage: a store without a name")
		}
		if s.Kind != KindObject && s.Kind != KindKV {
			return nil, nil, fmt.Errorf("storage: store %q has no kind", s.Name)
		}
		if s.Kind == KindObject && s.Eviction != EvictionNone {
			return nil, nil, fmt.Errorf("storage: store %q: eviction is a KV store's setting", s.Name)
		}
		env := EnvName(s.Name)
		if prev, dup := envs[env]; dup {
			return nil, nil, fmt.Errorf("storage: stores %q and %q both read %s", prev, s.Name, env)
		}
		envs[env] = s.Name
		all[s.Name] = s
	}
	used := map[string]StoreSpec{}
	keys := map[string]bool{}
	features := map[Feature]string{}
	out := make([]AliasSpec, 0, len(cfg.Aliases))
	for _, a := range cfg.Aliases {
		s, ok := all[a.Store]
		if !ok {
			return nil, nil, fmt.Errorf("storage: alias %q is on store %q, which this tier does not declare", a.Key, a.Store)
		}
		if a.Key == "" {
			return nil, nil, fmt.Errorf("storage: an alias on store %q without a key", a.Store)
		}
		if keys[a.Key] {
			return nil, nil, fmt.Errorf("storage: alias %q is declared twice", a.Key)
		}
		keys[a.Key] = true
		switch s.Kind {
		case KindObject:
			p, err := ObjectPath(a.Path)
			if err != nil {
				return nil, nil, fmt.Errorf("storage: alias %q: %w", a.Key, err)
			}
			a.Path = p
			if a.DefaultTTL != 0 {
				return nil, nil, fmt.Errorf("storage: alias %q: default_ttl is a KV alias's setting", a.Key)
			}
		case KindKV:
			if err := KVPath(a.Path); err != nil {
				return nil, nil, fmt.Errorf("storage: alias %q: %w", a.Key, err)
			}
			if a.DefaultTTL < 0 {
				return nil, nil, fmt.Errorf("storage: alias %q: a negative default_ttl", a.Key)
			}
		}
		if a.Feature != 0 {
			if prev, dup := features[a.Feature]; dup {
				return nil, nil, fmt.Errorf("storage: aliases %q and %q both serve %s", prev, a.Key, a.Feature)
			}
			features[a.Feature] = a.Key
			if err := checkFeature(a, s); err != nil {
				return nil, nil, err
			}
		} else if a.Access != AccessRead && a.Access != AccessWrite {
			return nil, nil, fmt.Errorf("storage: alias %q has no access (reader or writer)", a.Key)
		}
		used[s.Name] = s
		out = append(out, a)
	}
	return used, out, nil
}

func checkFeature(a AliasSpec, s StoreSpec) error {
	switch a.Feature {
	case FeatureDPoPReplay:
		if s.Kind != KindKV || s.Eviction != EvictionNone {
			return fmt.Errorf("storage: alias %q serves DPOP_REPLAY, which needs a KV store with eviction NONE (an evicted jti reopens a replay window); store %q is %s", a.Key, s.Name, describe(s))
		}
	case FeatureGeoIP:
		if s.Kind != KindObject {
			return fmt.Errorf("storage: alias %q serves GEOIP, which needs an OBJECT store; store %q is KV", a.Key, s.Name)
		}
	case FeatureSSRPageCache:
	default:
		return fmt.Errorf("storage: alias %q: unknown feature %d", a.Key, int(a.Feature))
	}
	return nil
}

func describe(s StoreSpec) string {
	if s.Kind == KindKV {
		return "KV with eviction " + s.Eviction.String()
	}
	return s.Kind.String()
}

func (r *Registry) openStore(ctx context.Context, cfg Config, spec StoreSpec, aliases []AliasSpec, log *slog.Logger) (*openedStore, error) {
	o := &openedStore{spec: spec, env: EnvName(spec.Name)}
	dsn, from, err := resolveDSN(cfg, spec, o.env, log)
	if err != nil {
		return nil, err
	}
	o.from = o.env
	if from != "" && from != o.env {
		o.from = from + " (the old name of " + o.env + ")"
	}
	if dsn == "" {
		if cfg.Dev && spec.DevOptional {
			o.unset = true
			return o, nil
		}
		return nil, notConfigured(spec.Name, o.env)
	}
	if err := checkScheme(spec, o.from, dsn); err != nil {
		return nil, err
	}
	switch spec.Kind {
	case KindObject:
		// Only a writer creates a missing root (a fresh dev stack); a
		// reader that created its own would turn a typo into an empty
		// store. A system alias on an object store writes (the GeoIP
		// cache).
		ensure := false
		for _, a := range aliases {
			if a.Store == spec.Name && (a.Access == AccessWrite || a.Feature != 0) {
				ensure = true
			}
		}
		d, err := kvfsstore.Open(ctx, dsn, ensure)
		if err != nil {
			return nil, storeErr(spec.Name, o.from, dsn, err)
		}
		if spec.Crypted {
			keys := cfg.Keys
			if keys == nil {
				kr, err := fieldcrypt.FromLookup(cfg.LookupEnv)
				if err != nil {
					return nil, fmt.Errorf("storage: store %q keeps its files encrypted (upload `crypted`), and the %s tier has no field keyring: %w", spec.Name, cfg.Tier, err)
				}
				keys = kr
			}
			d = crypted.Wrap(d, keys)
		}
		o.object = d
		o.local = localDir(dsn)
	case KindKV:
		if spec.Crypted {
			return nil, fmt.Errorf("storage: store %q is a KV store and cannot be crypted (only an object store's files are)", spec.Name)
		}
		c, err := redisclient.OpenDriver(dsn)
		if err != nil {
			return nil, storeErr(spec.Name, o.from, dsn, err)
		}
		r.closers = append(r.closers, func() error { c.Close(); return nil })
		if err := checkEviction(ctx, spec, o.from, c, log); err != nil {
			return nil, err
		}
		o.redis = c
		o.client = redisclient.Wrap(c)
	}
	return o, nil
}

// resolveDSN reads the store's variable, then its legacy names, and
// returns the value with the variable it came from ("" when none is set).
func resolveDSN(cfg Config, spec StoreSpec, env string, log *slog.Logger) (string, string, error) {
	if v, _ := cfg.LookupEnv(env); strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v), env, nil
	}
	var from, val string
	for _, old := range spec.Legacy {
		v, _ := cfg.LookupEnv(old)
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if from == "" {
			from, val = old, v
			continue
		}
		if v != val {
			return "", "", fmt.Errorf("store %q: %s is unset, and its old variables %s and %s name different places — they are one store now: set %s", spec.Name, env, from, old, env)
		}
	}
	if from != "" {
		logOnce(log, "legacy:"+spec.Name+":"+from, func(l *slog.Logger) {
			l.Warn("storage: store read from an old variable; it is read only through 0.3", "store", spec.Name, "variable", from, "set", env)
		})
	}
	return val, from, nil
}

// localDir is a local object store's directory, from its value.
func localDir(dsn string) string {
	switch {
	case strings.HasPrefix(dsn, "file://"):
		if u, err := url.Parse(dsn); err == nil {
			return u.Path
		}
	case strings.HasPrefix(dsn, "/"):
		return dsn
	}
	return ""
}

// storeErr wraps a driver's refusal of a store's value. The value can carry
// a credential, and a driver error may repeat it (a parse error quotes its
// input), so the message is redacted here, for every driver, by one rule:
// the value itself wherever it appears, dsnredact's structured rules
// (userinfo, `name=value` of a secret parameter), and each of the value's
// own secrets (secrets) wherever it appears on its own. A secret shorter
// than minLiteralSecret is replaced only as a whole token, never inside a
// word or a number: replacing every "e" or "6" would garble the message
// the operator needs. errors.Is and errors.As still see the driver's error.
func storeErr(store, from, dsn string, err error) error {
	msg := strings.ReplaceAll(err.Error(), dsn, dsnredact.String(dsn))
	for _, s := range secrets(dsn) {
		if len(s) >= minLiteralSecret {
			msg = strings.ReplaceAll(msg, s, dsnredact.Mask)
		} else {
			msg = replaceToken(msg, s, dsnredact.Mask)
		}
	}
	msg = dsnredact.String(msg)
	return &redactedError{msg: fmt.Sprintf("store %q (%s): %s", store, from, msg), err: err}
}

// minLiteralSecret is the shortest secret storeErr replaces wherever it
// occurs; a shorter one only as a whole token (replaceToken).
const minLiteralSecret = 8

// replaceToken replaces every occurrence of s in msg that is a whole token:
// neither neighbour is a character a credential continues with.
func replaceToken(msg, s, with string) string {
	var b strings.Builder
	for {
		i := strings.Index(msg, s)
		if i < 0 {
			b.WriteString(msg)
			return b.String()
		}
		end := i + len(s)
		if (i == 0 || !tokenByte(msg[i-1])) && (end == len(msg) || !tokenByte(msg[end])) {
			b.WriteString(msg[:i])
			b.WriteString(with)
		} else {
			b.WriteString(msg[:end])
		}
		msg = msg[end:]
	}
}

// tokenByte is a byte a credential token continues with.
func tokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("%-._~+", c) >= 0
}

// secrets are the credentials dsn carries, each as written and as decoded:
// its userinfo password and the value of every query parameter that names
// a secret (dsnredact.SecretParam: an Azure `key` or `sas`, a client
// secret, a password). Longest first, so a secret that contains another is
// replaced whole.
func secrets(dsn string) []string {
	_, rest, ok := strings.Cut(dsn, "://")
	if !ok {
		return nil
	}
	var out []string
	keep := func(s string) {
		if s != "" && !slices.Contains(out, s) {
			out = append(out, s)
		}
	}
	add := func(raw string) {
		keep(raw)
		if dec, err := url.QueryUnescape(raw); err == nil {
			keep(dec)
		}
		if dec, err := url.PathUnescape(raw); err == nil {
			keep(dec)
		}
	}
	host, query := rest, ""
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		host = rest[:i]
	}
	if _, q, ok := strings.Cut(rest, "?"); ok {
		query, _, _ = strings.Cut(q, "#")
	}
	if at := strings.LastIndex(host, "@"); at >= 0 {
		if _, pw, ok := strings.Cut(host[:at], ":"); ok {
			add(pw)
		}
	}
	for _, kv := range strings.Split(query, "&") {
		if name, val, ok := strings.Cut(kv, "="); ok && dsnredact.SecretParam(name) {
			add(val)
		}
	}
	slices.SortStableFunc(out, func(a, b string) int { return len(b) - len(a) })
	return out
}

// redactedError carries a redacted message over the error it wraps.
type redactedError struct {
	msg string
	err error
}

func (e *redactedError) Error() string { return e.msg }
func (e *redactedError) Unwrap() error { return e.err }

func notConfigured(name, env string) error {
	return fmt.Errorf("store `%s` is %w: set %s", name, ErrNotConfigured, env)
}

// checkScheme refuses a value whose scheme does not fit the declared kind.
// It names the store, the variable the value was read from (from) and the
// scheme — never the value, which can carry a credential.
func checkScheme(spec StoreSpec, from, dsn string) error {
	scheme, _, hasScheme := strings.Cut(dsn, "://")
	scheme = strings.ToLower(scheme)
	switch spec.Kind {
	case KindObject:
		if !hasScheme && strings.HasPrefix(dsn, "/") {
			return nil
		}
		switch scheme {
		case "file", "s3", "azblob":
			return nil
		}
		if !hasScheme {
			return fmt.Errorf("store %q is an OBJECT store: %s must be file:///<dir>, an absolute path, s3:// or azblob://", spec.Name, from)
		}
		return fmt.Errorf("store %q is an OBJECT store, but %s has the scheme %q: want file://, an absolute path, s3:// or azblob://", spec.Name, from, scheme)
	case KindKV:
		switch scheme {
		case "redis", "rediss":
			return nil
		}
		if !hasScheme {
			return fmt.Errorf("store %q is a KV store: %s must be redis:// or rediss://", spec.Name, from)
		}
		return fmt.Errorf("store %q is a KV store, but %s has the scheme %q: want redis:// or rediss://", spec.Name, from, scheme)
	}
	return nil
}

// warnUnknownVars logs, once, every W17_STORE_* variable that names no
// store of the project (a typo), with the declared names. A variable naming
// another process's store is normal and not logged.
func warnUnknownVars(cfg Config, log *slog.Logger) {
	known := map[string]bool{}
	var names []string
	for _, n := range cfg.ProjectStores {
		known[EnvName(n)] = true
		names = append(names, n)
	}
	for _, s := range cfg.Stores {
		if !known[EnvName(s.Name)] {
			known[EnvName(s.Name)] = true
			names = append(names, s.Name)
		}
	}
	sort.Strings(names)
	var unknown []string
	for _, kv := range cfg.Environ() {
		k, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, EnvPrefix) && !known[k] {
			unknown = append(unknown, k)
		}
	}
	sort.Strings(unknown)
	for _, k := range unknown {
		logOnce(log, "unknown:"+k, func(l *slog.Logger) {
			l.Warn("storage: this variable names no store of the project — a typo?", "variable", k, "stores", strings.Join(names, ", "))
		})
	}
}

// logged holds the messages already logged, so a warning is said once per
// process even when several tiers of one process open registries.
var logged sync.Map

func logOnce(log *slog.Logger, key string, fn func(*slog.Logger)) {
	if _, dup := logged.LoadOrStore(key, true); !dup {
		fn(log)
	}
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Close closes the registry's Redis clients.
func (r *Registry) Close() error {
	var errs []error
	for _, c := range r.closers {
		errs = append(errs, c())
	}
	r.closers = nil
	return errors.Join(errs...)
}

// Aliases lists the aliases this tier may open by key, sorted.
func (r *Registry) Aliases() []string {
	return sortedKeys(r.aliases)
}

func (r *Registry) unknown(key, want string) error {
	have := strings.Join(r.Aliases(), ", ")
	if have == "" {
		have = "none"
	}
	tier := r.tier
	if tier == "" {
		tier = "this"
	}
	return fmt.Errorf("%w %q: the %s tier has no %s for it (its aliases: %s)", ErrUnknownAlias, key, tier, want, have)
}

// Instance returns the handle the tier is entitled to for key — a writer
// where it writes, else a reader — for code that picks an alias at run
// time. The generated typed getters are the documented path.
func (r *Registry) Instance(key string) (Handle, error) {
	h, ok := r.aliases[key]
	if !ok {
		return nil, r.unknown(key, "alias")
	}
	if u, isU := h.(*unconfigured); isU {
		return nil, u.err
	}
	return h, nil
}

// ObjectReader returns the reader of object alias key (a writer alias also
// has one).
func (r *Registry) ObjectReader(key string) (*ObjectReader, error) {
	h, err := r.Instance(key)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *ObjectReader:
		return v, nil
	case *ObjectWriter:
		rd := v.ObjectReader
		return &rd, nil
	}
	return nil, fmt.Errorf("%w: alias %q is on a KV store", ErrWrongKind, key)
}

// ObjectWriter returns the writer of object alias key; refused when this
// tier only reads it.
func (r *Registry) ObjectWriter(key string) (*ObjectWriter, error) {
	h, err := r.Instance(key)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *ObjectWriter:
		return v, nil
	case *ObjectReader:
		return nil, r.unknown(key, "writer (it only reads the alias)")
	}
	return nil, fmt.Errorf("%w: alias %q is on a KV store", ErrWrongKind, key)
}

// KVReader returns the reader of KV alias key (a writer alias also has
// one).
func (r *Registry) KVReader(key string) (*KVReader, error) {
	h, err := r.Instance(key)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *KVReader:
		return v, nil
	case *KVWriter:
		rd := v.KVReader
		return &rd, nil
	}
	return nil, fmt.Errorf("%w: alias %q is on an object store", ErrWrongKind, key)
}

// KVWriter returns the writer of KV alias key; refused when this tier only
// reads it.
func (r *Registry) KVWriter(key string) (*KVWriter, error) {
	h, err := r.Instance(key)
	if err != nil {
		return nil, err
	}
	switch v := h.(type) {
	case *KVWriter:
		return v, nil
	case *KVReader:
		return nil, r.unknown(key, "writer (it only reads the alias)")
	}
	return nil, fmt.Errorf("%w: alias %q is on an object store", ErrWrongKind, key)
}

// unconfigured stands for an alias on a DevOptional store left unset.
type unconfigured struct {
	alias, store string
	err          error
}

func (u *unconfigured) Alias() string { return u.alias }
func (u *unconfigured) Store() string { return u.store }
func (*unconfigured) isHandle()       {}

func init() {
	sysaccess.Resolve = func(reg any, feature int) (sysaccess.Raw, error) {
		r, ok := reg.(*Registry)
		if !ok || r == nil {
			return sysaccess.Raw{}, errors.New("storage/system: not a *storage.Registry")
		}
		f := Feature(feature)
		if err, unset := r.sysErr[f]; unset {
			return sysaccess.Raw{}, err
		}
		raw, ok := r.system[f]
		if !ok {
			return sysaccess.Raw{}, fmt.Errorf("storage/system: the %s tier has no alias for %s", r.tier, f)
		}
		return raw, nil
	}
}
