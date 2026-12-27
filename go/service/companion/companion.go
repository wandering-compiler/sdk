// Package companion is the business companion: the Go half of a
// business tier written in another language (Python, TypeScript). A Go
// business tier serves two things in-process that such a tier cannot
// reproduce exactly — the project's egress clients (package
// lib/egress) and the domain's upload file stores (package lib/kvfs) — and
// the companion serves the same Go code to it over gRPC:
//
//   - every egress client's own `<Name>Api` service, unchanged, configured
//     from its W17_CLIENT_<NAME>_DSN through the secret chain, exactly as a Go
//     tier registers it ([egress.RegisterClientFromEnv]);
//   - w17.common.files.W17Files (lib/kvfs/kvfsgrpc) over the stores of the
//     domain's UPLOADED_FILE / UPLOADED_IMAGE connections, each opened from
//     the same root variable the gateway and a Go tier read;
//   - w17.common.stores.W17Stores (lib/storage/storagegrpc) over the store
//     aliases the business tier may open (0.3, the manifest's
//     `companion.stores`), each store opened from its W17_STORE_<NAME>_DSN
//     through the secret chain, as a Go tier's registry is.
//
// Everything it serves is read from the business bundle's manifest
// (w17-business.json, its `companion` section) and its descriptor set, so
// nothing is generated per project: the split bundle's `main` is [Main], and
// a composed binary that folds the companion calls [Load] and [Register] on
// its internal listener.
//
// It links no OpenTelemetry: a codegen 0.3 companion reports through system
// events. Package bizcompanion is the same companion for code generated
// before 0.3, with the OpenTelemetry spans and metrics it always had.
//
// The caller's principal, trace context and labels arrive as the call's
// incoming metadata — what an egress handler receives in a Go tier, where
// the in-process connection applies the same forward. The SDKs never send a
// transaction id to the companion: a file or an HTTP call is not part of a
// storage transaction.
package companion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/wandering-compiler/sdk/go/core/envcompat"
	"github.com/wandering-compiler/sdk/go/lib/egress"
	"github.com/wandering-compiler/sdk/go/lib/kvfs"
	"github.com/wandering-compiler/sdk/go/lib/kvfs/kvfsgrpc"
	kvfsstore "github.com/wandering-compiler/sdk/go/lib/kvfs/store"
	"github.com/wandering-compiler/sdk/go/lib/storage"
	"github.com/wandering-compiler/sdk/go/lib/storage/storagegrpc"
	filespb "github.com/wandering-compiler/sdk/go/pb/common/files"
	storespb "github.com/wandering-compiler/sdk/go/pb/common/stores"
)

// The manifest formats this package reads. The format is the schema MAJOR:
// format 1 has no companion section, format 2 is the first with one, and
// codegen 0.3 on writes 2 always — what a manifest needs beyond it is
// listed in its `requires`.
const (
	ManifestFormatMin = 1
	ManifestFormatMax = 2
)

// KnownFeatures are the features a manifest's `requires` may name: the ones
// this companion has. A manifest requiring another is refused, as the SDKs
// refuse it.
var KnownFeatures = []string{"companion", "stores"}

// FilesService is the only file service a manifest may name.
const FilesService = "w17.common.files.W17Files"

// StoresService is the only store service a manifest may name.
const StoresService = "w17.common.stores.W17Stores"

// Config is what the companion serves: the manifest's identity, its
// `companion` section and the descriptor set's services.
type Config struct {
	Format    int
	Domain    string
	Bundle    string
	EnvPrefix string
	// DescriptorSet is the descriptor set's path, resolved against the
	// manifest's directory.
	DescriptorSet string
	// Companion is the manifest's `companion` section; nil when the domain
	// needs none (a format-1 manifest).
	Companion *Companion
	// Files is the descriptor set, as a registry.
	Files *protoregistry.Files
	// Requires is the manifest's `requires`: the features it needs.
	Requires []string
	// EnvLegacy is the manifest's `env_legacy`: each env variable the 0.3
	// contract renamed, with its 0.2 names. [Main] applies it
	// ([envcompat.Apply]) before it reads the environment.
	EnvLegacy []envcompat.Rename
}

// Companion is the manifest's `companion` section.
type Companion struct {
	AddressEnv     string        `json:"address_env"`
	DefaultAddress string        `json:"default_address"`
	Egress         []EgressEntry `json:"egress"`
	FileStorage    *FileStorage  `json:"files"`
	Stores         *StoreSection `json:"stores"`
}

// StoreSection is the `companion.stores` section (0.3): the business tier's
// store aliases. A manifest with it lists "stores" in `requires`, so a
// companion or SDK without the feature refuses it instead of ignoring it.
type StoreSection struct {
	Service string `json:"service"`
	// ProjectStores is every store name of the project, so a W17_STORE_*
	// variable naming another process's store is not logged as a typo.
	ProjectStores []string         `json:"project_stores"`
	Stores        []StoreEntry     `json:"stores"`
	Aliases       []AliasEntry     `json:"aliases"`
	Placements    []StorePlacement `json:"placements"`
}

// StoreEntry is one store the business tier's aliases are on.
type StoreEntry struct {
	Name string `json:"name"`
	// Kind is OBJECT or KV.
	Kind string `json:"kind"`
	// Eviction is NONE (the default) or ALLOWED, on a KV store only.
	Eviction string `json:"eviction"`
	// LegacyEnv are the 0.2 variables read when W17_STORE_<NAME>_DSN is
	// unset.
	LegacyEnv []string `json:"legacy_env"`
	// Crypted keeps the store's files encrypted with the field keyring
	// (W17_FIELD_KEYS): the domain's file fields on it are upload.crypted.
	Crypted bool `json:"crypted"`
}

// AliasEntry is one alias the business tier may open.
type AliasEntry struct {
	Key   string `json:"key"`
	Store string `json:"store"`
	Path  string `json:"path"`
	// Kind is the store's kind, OBJECT or KV: what a client may call.
	Kind string `json:"kind"`
	// Writable is true when the business tier writes the alias.
	Writable bool `json:"writable"`
	// DefaultTTLMs is a KV alias's default_ttl in milliseconds (0 = none).
	DefaultTTLMs uint64 `json:"default_ttl_ms"`
}

// StorePlacement is one business-written table field on an object alias.
type StorePlacement struct {
	Field           string `json:"field"`
	Alias           string `json:"alias"`
	BucketPath      string `json:"bucket_path"`
	ExpectedObjects uint64 `json:"expected_objects"`
	MaxPerBucket    uint32 `json:"max_per_bucket"`
	MaxSizeBytes    uint64 `json:"max_size_bytes"`
}

// EgressEntry is one egress client the companion serves.
type EgressEntry struct {
	Client  string `json:"client"`
	Service string `json:"service"`
	DSNEnv  string `json:"dsn_env"`

	// descriptor is Service, resolved in the descriptor set by Load.
	descriptor protoreflect.ServiceDescriptor
}

// FileStorage is the `companion.files` section.
type FileStorage struct {
	Service     string           `json:"service"`
	Connections []FileConnection `json:"connections"`
	Placements  []FilePlacement  `json:"placements"`
}

// FileConnection is one upload connection of the domain.
type FileConnection struct {
	Name string `json:"name"`
	// RootEnv is the variable naming the store: a directory (a path or
	// file:///…), a bucket (s3://…) or a container (azblob://…). The
	// gateway reads the same one.
	RootEnv string `json:"root_env"`
	// DefaultRoot is the value the bundles' .env.defaults write for it;
	// the companion itself requires the variable, as a Go tier does.
	DefaultRoot string `json:"default_root"`
	// Writable is true when the business tier writes the connection
	// (`upload.writer: BUSINESS`).
	Writable bool `json:"writable"`
}

// FilePlacement is one `writer: BUSINESS` table field.
type FilePlacement struct {
	Field           string `json:"field"`
	Name            string `json:"name"`
	Connection      string `json:"connection"`
	BucketPath      string `json:"bucket_path"`
	ExpectedObjects uint64 `json:"expected_objects"`
	MaxPerBucket    uint32 `json:"max_per_bucket"`
	MaxSizeBytes    uint64 `json:"max_size_bytes"`
}

// manifest is the part of w17-business.json the companion reads; every
// other key is the business tier's.
type manifest struct {
	Format        *int            `json:"format"`
	Domain        string          `json:"domain"`
	Bundle        string          `json:"bundle"`
	EnvPrefix     string          `json:"env_prefix"`
	DescriptorSet string          `json:"descriptor_set"`
	Companion     json.RawMessage `json:"companion"`
	Requires      []string        `json:"requires"`
	EnvLegacy     []envLegacy     `json:"env_legacy"`
}

// envLegacy is one entry of the manifest's `env_legacy`.
type envLegacy struct {
	Env    string   `json:"env"`
	Legacy []string `json:"legacy"`
}

// checkRequires refuses a feature this companion does not have, an empty
// or duplicate entry, and a manifest requiring "companion" without one.
func checkRequires(requires []string, hasCompanion bool) error {
	seen := make(map[string]bool, len(requires))
	for _, f := range requires {
		if f == "" {
			return errors.New("companion manifest: requires must be a list of feature names, not an empty one")
		}
		if seen[f] {
			return fmt.Errorf("companion manifest: requires: feature %s is listed twice", f)
		}
		seen[f] = true
		if !slices.Contains(KnownFeatures, f) {
			return fmt.Errorf("companion manifest: requires %q, which this companion does not have — use the companion of the project's sdk_version", f)
		}
	}
	if seen["companion"] && !hasCompanion {
		return errors.New(`companion manifest: requires "companion" but has no companion section`)
	}
	return nil
}

// checkStoresRequired holds the `stores` feature and the section together:
// either both or neither.
func checkStoresRequired(requires []string, c *Companion) error {
	req := slices.Contains(requires, "stores")
	has := c != nil && c.Stores != nil
	switch {
	case has && !req:
		return errors.New(`companion manifest: a companion.stores section needs "stores" in requires`)
	case req && !has:
		return errors.New(`companion manifest: requires "stores" but has no companion.stores section`)
	}
	return nil
}

// envRenames checks the manifest's `env_legacy` and converts it.
func envRenames(entries []envLegacy) ([]envcompat.Rename, error) {
	out := make([]envcompat.Rename, 0, len(entries))
	seen := make(map[string]bool, len(entries))
	for _, e := range entries {
		if e.Env == "" {
			return nil, errors.New("companion manifest: env_legacy[].env must be a variable name")
		}
		if e.Legacy == nil || slices.Contains(e.Legacy, "") {
			return nil, fmt.Errorf("companion manifest: env_legacy[].legacy of %s must be a list of variable names", e.Env)
		}
		if seen[e.Env] {
			return nil, fmt.Errorf("companion manifest: env_legacy: env %s is listed twice", e.Env)
		}
		seen[e.Env] = true
		out = append(out, envcompat.Rename{New: e.Env, Old: slices.Clone(e.Legacy)})
	}
	return out, nil
}

// Load reads the manifest at path and the descriptor set it names, and
// checks the `companion` section against it: every egress service exists in
// the set, the file service is [FilesService], every placement names one of
// the connections. A format it does not read is refused before anything
// else, as the SDKs refuse it.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path) // #nosec G304 -- the operator's manifest
	if err != nil {
		return nil, fmt.Errorf("companion manifest: %w", err)
	}
	var m manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("companion manifest: %s is not a manifest: %w", path, err)
	}
	if m.Format == nil || *m.Format < ManifestFormatMin || *m.Format > ManifestFormatMax {
		got := "none"
		if m.Format != nil {
			got = fmt.Sprint(*m.Format)
		}
		what := "is not one this companion reads"
		if m.Format != nil && *m.Format > ManifestFormatMax {
			what = "is a newer manifest schema than this companion reads"
		}
		return nil, fmt.Errorf("companion manifest: format %s %s (it reads %d to %d) — use the companion of the project's sdk_version",
			got, what, ManifestFormatMin, ManifestFormatMax)
	}
	hasCompanion := len(m.Companion) > 0 && string(m.Companion) != "null"
	if err := checkRequires(m.Requires, hasCompanion); err != nil {
		return nil, err
	}
	renames, err := envRenames(m.EnvLegacy)
	if err != nil {
		return nil, err
	}
	if m.Domain == "" {
		return nil, errors.New("companion manifest: domain is required")
	}
	cfg := &Config{
		Format:        *m.Format,
		Domain:        m.Domain,
		Bundle:        m.Bundle,
		EnvPrefix:     m.EnvPrefix,
		DescriptorSet: m.DescriptorSet,
		Requires:      m.Requires,
		EnvLegacy:     renames,
	}
	if cfg.Bundle == "" {
		cfg.Bundle = m.Domain + "-business"
	}
	if cfg.EnvPrefix == "" {
		return nil, errors.New("companion manifest: env_prefix is required")
	}
	if cfg.DescriptorSet == "" {
		cfg.DescriptorSet = "descriptors.binpb"
	}
	if !filepath.IsAbs(cfg.DescriptorSet) {
		cfg.DescriptorSet = filepath.Join(filepath.Dir(path), cfg.DescriptorSet)
	}
	if hasCompanion {
		if cfg.Format < 2 {
			return nil, fmt.Errorf("companion manifest: format %d has no companion section; a manifest with one is format 2", cfg.Format)
		}
		c, err := decodeCompanion(m.Companion)
		if err != nil {
			return nil, fmt.Errorf("companion manifest: companion: %w", err)
		}
		cfg.Companion = c
	}
	if err := checkStoresRequired(cfg.Requires, cfg.Companion); err != nil {
		return nil, err
	}
	if cfg.Files, err = loadDescriptors(cfg.DescriptorSet); err != nil {
		return nil, err
	}
	if cfg.Companion != nil {
		if err := cfg.Companion.check(cfg.Files); err != nil {
			return nil, fmt.Errorf("companion manifest: %w", err)
		}
	}
	return cfg, nil
}

// decodeCompanion decodes the `companion` section into the typed structs —
// a string field takes a JSON string, an integer one an integer literal in
// its type's range, a bool true or false, a list an array, an object an
// object, and null is a field's zero value — read as the SDKs' JSON readers
// read it (py manifest.py, ts manifest.ts): a key's last occurrence wins
// (encoding/json would keep the type error of an earlier one) and a key is
// matched exactly (encoding/json would also take "ADDRESS_ENV", or one
// spelled with U+017F for an s, as address_env — refused here, so no
// reader takes it).
func decodeCompanion(raw json.RawMessage) (*Companion, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber() // re-encoded as written: -0 and 1.0 stay what they were
	var tree any
	if err := dec.Decode(&tree); err != nil {
		return nil, err
	}
	if err := exactKeys(tree, reflect.TypeFor[Companion](), "companion"); err != nil {
		return nil, err
	}
	last, err := json.Marshal(tree)
	if err != nil {
		return nil, err
	}
	var c Companion
	if err := json.Unmarshal(last, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

// exactKeys refuses a key of v that is not one of t's JSON names but that
// encoding/json would match to one case-insensitively. A value of the wrong
// JSON type is left to the typed decode that follows.
func exactKeys(v any, t reflect.Type, where string) error {
	switch t.Kind() {
	case reflect.Pointer:
		return exactKeys(v, t.Elem(), where)
	case reflect.Slice:
		list, _ := v.([]any)
		for i, x := range list {
			if err := exactKeys(x, t.Elem(), fmt.Sprintf("%s[%d]", where, i)); err != nil {
				return err
			}
		}
	case reflect.Struct:
		obj, _ := v.(map[string]any)
		fields := make(map[string]reflect.Type, t.NumField())
		for i := range t.NumField() {
			f := t.Field(i)
			if name, _, _ := strings.Cut(f.Tag.Get("json"), ","); f.IsExported() && name != "" && name != "-" {
				fields[name] = f.Type
			}
		}
		for _, k := range slices.Sorted(maps.Keys(obj)) {
			if ft, ok := fields[k]; ok {
				if err := exactKeys(obj[k], ft, where+"."+k); err != nil {
					return err
				}
				continue
			}
			for _, name := range slices.Sorted(maps.Keys(fields)) {
				if strings.EqualFold(k, name) {
					return fmt.Errorf("%s: key %q is not %q — keys are matched exactly", where, k, name)
				}
			}
		}
	}
	return nil
}

// loadDescriptors reads a FileDescriptorSet (with its imports). The
// options of the w17 annotation protos are decoded as the linked extension
// types (this package links sdk/go/pb/w17 through lib/egress), so an egress
// client loaded here is the one a generated Go package would register.
func loadDescriptors(path string) (*protoregistry.Files, error) {
	raw, err := os.ReadFile(path) // #nosec G304 -- the bundle's own descriptor set
	if err != nil {
		return nil, fmt.Errorf("companion descriptor set: %w", err)
	}
	var set descriptorpb.FileDescriptorSet
	if err := proto.Unmarshal(raw, &set); err != nil {
		return nil, fmt.Errorf("companion descriptor set %s: %w", path, err)
	}
	files, err := protodesc.NewFiles(&set)
	if err != nil {
		return nil, fmt.Errorf("companion descriptor set %s: %w", path, err)
	}
	return files, nil
}

// check refuses what the SDKs refuse in the same section (py manifest.py,
// ts manifest.ts): the three must agree on which manifests boot.
func (c *Companion) check(files *protoregistry.Files) error {
	if c.AddressEnv == "" {
		return errors.New("address_env is required")
	}
	clients := make(map[string]bool, len(c.Egress))
	services := make(map[string]bool, len(c.Egress))
	for i := range c.Egress {
		e := &c.Egress[i]
		if e.Client == "" || e.Service == "" || e.DSNEnv == "" {
			return fmt.Errorf("egress[%d]: client, service and dsn_env are required", i)
		}
		if clients[e.Client] {
			return fmt.Errorf("egress: client %s is listed twice", e.Client)
		}
		clients[e.Client] = true
		// One gRPC server registers a service once (a second registration
		// is a fatal error there), and a tier could not tell them apart.
		if services[e.Service] {
			return fmt.Errorf("egress: service %s is listed twice", e.Service)
		}
		services[e.Service] = true
		d, err := files.FindDescriptorByName(protoreflect.FullName(e.Service))
		if err != nil {
			return fmt.Errorf("egress client %s: service %s is not in the descriptor set", e.Client, e.Service)
		}
		svc, ok := d.(protoreflect.ServiceDescriptor)
		if !ok {
			return fmt.Errorf("egress client %s: %s is not a service", e.Client, e.Service)
		}
		e.descriptor = svc
	}
	if err := c.Stores.check(); err != nil {
		return err
	}
	fs := c.FileStorage
	if fs == nil {
		return nil
	}
	if fs.Service != FilesService {
		return fmt.Errorf("files.service is %q; the companion serves %s", fs.Service, FilesService)
	}
	conns := make(map[string]bool, len(fs.Connections))
	for _, cn := range fs.Connections {
		if cn.Name == "" || cn.RootEnv == "" {
			return errors.New("files.connections[]: name and root_env are required")
		}
		if conns[cn.Name] {
			return fmt.Errorf("files.connections: %s is listed twice", cn.Name)
		}
		conns[cn.Name] = true
	}
	fields := make(map[string]bool, len(fs.Placements))
	for _, p := range fs.Placements {
		if p.Field == "" || p.Connection == "" {
			return errors.New("files.placements[]: field and connection are required")
		}
		if fields[p.Field] {
			return fmt.Errorf("files.placements: %s is listed twice", p.Field)
		}
		fields[p.Field] = true
		if !conns[p.Connection] {
			return fmt.Errorf("files.placements: %s is on connection %s, which is not in files.connections", p.Field, p.Connection)
		}
	}
	return nil
}

// check refuses what the SDKs refuse in `companion.stores`.
func (s *StoreSection) check() error {
	if s == nil {
		return nil
	}
	if s.Service != StoresService {
		return fmt.Errorf("stores.service is %q; the companion serves %s", s.Service, StoresService)
	}
	kinds := make(map[string]string, len(s.Stores))
	for _, st := range s.Stores {
		if st.Name == "" {
			return errors.New("stores.stores[]: name is required")
		}
		if reservedName(st.Name) {
			return fmt.Errorf("stores.stores: %s is a reserved name: names starting with w17 are the platform's", st.Name)
		}
		if _, dup := kinds[st.Name]; dup {
			return fmt.Errorf("stores.stores: %s is listed twice", st.Name)
		}
		switch st.Kind {
		case "OBJECT", "KV":
		default:
			return fmt.Errorf("stores.stores: %s has kind %q; want OBJECT or KV", st.Name, st.Kind)
		}
		switch st.Eviction {
		case "", "NONE":
		case "ALLOWED":
			if st.Kind != "KV" {
				return fmt.Errorf("stores.stores: %s: eviction is a KV store's setting", st.Name)
			}
		default:
			return fmt.Errorf("stores.stores: %s has eviction %q; want NONE or ALLOWED", st.Name, st.Eviction)
		}
		if slices.Contains(st.LegacyEnv, "") {
			return fmt.Errorf("stores.stores: %s: legacy_env must be a list of variable names", st.Name)
		}
		kinds[st.Name] = st.Kind
	}
	aliases := make(map[string]AliasEntry, len(s.Aliases))
	for _, a := range s.Aliases {
		if a.Key == "" || a.Store == "" || a.Path == "" {
			return errors.New("stores.aliases[]: key, store and path are required")
		}
		if reservedName(a.Key) {
			return fmt.Errorf("stores.aliases: %s is a reserved key: keys starting with w17 are the platform's", a.Key)
		}
		if _, dup := aliases[a.Key]; dup {
			return fmt.Errorf("stores.aliases: %s is listed twice", a.Key)
		}
		kind, ok := kinds[a.Store]
		if !ok {
			return fmt.Errorf("stores.aliases: %s is on store %s, which is not in stores.stores", a.Key, a.Store)
		}
		if a.Kind != kind {
			return fmt.Errorf("stores.aliases: %s has kind %q; its store %s is %s", a.Key, a.Kind, a.Store, kind)
		}
		if a.DefaultTTLMs != 0 && kind != "KV" {
			return fmt.Errorf("stores.aliases: %s: default_ttl_ms is a KV alias's setting", a.Key)
		}
		aliases[a.Key] = a
	}
	fields := make(map[string]bool, len(s.Placements))
	for _, p := range s.Placements {
		if p.Field == "" || p.Alias == "" {
			return errors.New("stores.placements[]: field and alias are required")
		}
		if fields[p.Field] {
			return fmt.Errorf("stores.placements: %s is listed twice", p.Field)
		}
		fields[p.Field] = true
		a, ok := aliases[p.Alias]
		if !ok {
			return fmt.Errorf("stores.placements: %s is on alias %s, which is not in stores.aliases", p.Field, p.Alias)
		}
		if a.Kind != "OBJECT" || !a.Writable {
			return fmt.Errorf("stores.placements: %s is on alias %s, which is not an object alias this tier writes", p.Field, p.Alias)
		}
		// The placement's objects are written under its bucket path; one
		// outside the alias would boot and then refuse every put_field.
		bp, err := storage.ObjectPath(p.BucketPath)
		if err != nil {
			return fmt.Errorf("stores.placements: %s has bucket_path %q: %w", p.Field, p.BucketPath, err)
		}
		ap, err := storage.ObjectPath(a.Path)
		if err != nil {
			return fmt.Errorf("stores.aliases: %s: %w", a.Key, err)
		}
		if bp != ap && !strings.HasPrefix(bp, ap+"/") {
			return fmt.Errorf("stores.placements: %s has bucket_path %q, which is not under its alias %s's path %s", p.Field, bp, p.Alias, ap)
		}
	}
	return nil
}

// MaxPutBytesEnv caps the body of a W17Stores Put by name (a positive
// byte count); unset, storagegrpc.DefaultMaxPutBytes. A field Put is capped
// by its placement's max_size_bytes.
const MaxPutBytesEnv = "W17_STORES_MAX_PUT_BYTES"

// maxPutBytes reads MaxPutBytesEnv through lookup: 0 when unset or blank.
func maxPutBytes(lookup func(string) (string, bool)) (uint64, error) {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	v, _ := lookup(MaxPutBytesEnv)
	v = strings.TrimSpace(v)
	if v == "" {
		return 0, nil
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil || n == 0 {
		return 0, fmt.Errorf("%s must be a positive number of bytes, not %q", MaxPutBytesEnv, v)
	}
	return n, nil
}

// reservedName reports a store name or alias key the platform reserves
// (`w17*`, any case): its system stores and feature aliases. A companion
// never opens one — the manifest has no way to name a feature, and this
// keeps a system namespace (the DPoP replay keys) out of a KV handle.
func reservedName(s string) bool {
	return len(s) >= 3 && strings.EqualFold(s[:3], "w17")
}

// isDev is W17_ENV=dev, read through lookup like every other variable of
// the section (os.LookupEnv when nil).
func isDev(lookup func(string) (string, bool)) bool {
	if lookup == nil {
		lookup = os.LookupEnv
	}
	v, _ := lookup("W17_ENV")
	return strings.TrimSpace(v) == "dev"
}

// registry is the section as a storage configuration for the business
// tier.
func (s *StoreSection) registry(lookup func(string) (string, bool)) storage.Config {
	cfg := storage.Config{
		Tier:          "business",
		ProjectStores: slices.Clone(s.ProjectStores),
		Dev:           isDev(lookup),
		LookupEnv:     lookup,
	}
	for _, st := range s.Stores {
		spec := storage.StoreSpec{Name: st.Name, Kind: storage.KindObject, Legacy: slices.Clone(st.LegacyEnv), Crypted: st.Crypted}
		if st.Kind == "KV" {
			spec.Kind = storage.KindKV
		}
		if st.Eviction == "ALLOWED" {
			spec.Eviction = storage.EvictionAllowed
		}
		cfg.Stores = append(cfg.Stores, spec)
	}
	for _, a := range s.Aliases {
		access := storage.AccessRead
		if a.Writable {
			access = storage.AccessWrite
		}
		cfg.Aliases = append(cfg.Aliases, storage.AliasSpec{
			Key: a.Key, Store: a.Store, Path: a.Path, Access: access,
			DefaultTTL: time.Duration(a.DefaultTTLMs) * time.Millisecond,
		})
	}
	return cfg
}

// RegisterCheck serves cfg's egress clients and their check
// (w17.egresscheck.EgressCheck, [egress.RegisterCheck]) on reg, each
// configured from its DSN through lookup: what `<binary> check-clients`
// checks over. No file store is opened and no upstream is contacted here.
func RegisterCheck(reg grpc.ServiceRegistrar, cfg *Config, lookup func(string) (string, bool), opts ...egress.Option) error {
	var targets []egress.CheckTarget
	if cfg != nil && cfg.Companion != nil {
		for _, e := range cfg.Companion.Egress {
			if e.descriptor == nil {
				return fmt.Errorf("companion: egress client %s was not resolved — build the Config with Load", e.Client)
			}
			if err := egress.RegisterClientFromEnv(reg, e.descriptor, e.Client, e.DSNEnv, lookup, opts...); err != nil {
				return fmt.Errorf("companion: egress client %s: %w", e.Client, err)
			}
			targets = append(targets, egress.CheckTarget{Service: e.descriptor, Client: e.Client, Env: e.DSNEnv})
		}
	}
	return egress.RegisterCheck(reg, targets, lookup, opts...)
}

// Register serves cfg's companion on reg: every egress client
// ([egress.RegisterClientFromEnv], its DSN read through lookup — the secret chain,
// secret.NewResolver().Lookup) and, when the domain has upload connections,
// W17Files over a store per connection, opened from the connection's root
// variable in the process environment (kvfs/store.Open; a writable
// connection's root is created, a read-only one must exist).
//
// It fails, naming the variable and never its value, on a DSN that does not
// parse and on a root that is unset or cannot be opened — a Go tier refuses
// the same at boot. An unset DSN is not an error: the client is served
// refusing every call with FAILED_PRECONDITION naming the variable. No
// upstream is contacted here.
//
// The returned closer releases what Register opened; call it after the
// server has stopped.
func Register(ctx context.Context, reg grpc.ServiceRegistrar, cfg *Config, lookup func(string) (string, bool)) (closer func(context.Context) error, err error) {
	if cfg == nil || cfg.Companion == nil {
		return nil, errors.New("companion: the manifest has no companion section — this domain's business tier needs no companion")
	}
	c := cfg.Companion
	for _, e := range c.Egress {
		svc := e.descriptor
		if svc == nil {
			return nil, fmt.Errorf("companion: egress client %s was not resolved — build the Config with Load", e.Client)
		}
		if err := egress.RegisterClientFromEnv(reg, svc, e.Client, e.DSNEnv, lookup); err != nil {
			return nil, fmt.Errorf("companion: egress client %s: %w", e.Client, err)
		}
	}
	if c.FileStorage != nil {
		conns := make(map[string]kvfsgrpc.Conn, len(c.FileStorage.Connections))
		for _, cn := range c.FileStorage.Connections {
			root := os.Getenv(cn.RootEnv)
			if root == "" {
				return nil, fmt.Errorf("companion: upload connection %q: %s is required", cn.Name, cn.RootEnv)
			}
			d, err := kvfsstore.Open(ctx, root, cn.Writable)
			if err != nil {
				return nil, fmt.Errorf("companion: upload connection %q (%s): %w", cn.Name, cn.RootEnv, err)
			}
			conns[cn.Name] = kvfsgrpc.Conn{Driver: d, Writable: cn.Writable}
		}
		placements := make(map[string]kvfsgrpc.Placement, len(c.FileStorage.Placements))
		for _, p := range c.FileStorage.Placements {
			placements[p.Field] = kvfsgrpc.Placement{Connection: p.Connection, Placement: kvfs.Placement{
				BucketPath:      p.BucketPath,
				ExpectedObjects: p.ExpectedObjects,
				MaxPerBucket:    p.MaxPerBucket,
				MaxSizeBytes:    p.MaxSizeBytes,
			}}
		}
		filespb.RegisterW17FilesServer(reg, kvfsgrpc.NewServer(conns, placements))
	}
	closer = func(context.Context) error { return nil }
	if s := c.Stores; s != nil {
		maxPut, err := maxPutBytes(lookup)
		if err != nil {
			return nil, fmt.Errorf("companion: %w", err)
		}
		stores, err := storage.Open(ctx, s.registry(lookup))
		if err != nil {
			return nil, fmt.Errorf("companion: %w", err)
		}
		placements := make(map[string]storagegrpc.Placement, len(s.Placements))
		for _, p := range s.Placements {
			placements[p.Field] = storagegrpc.Placement{Alias: p.Alias, Placement: kvfs.Placement{
				BucketPath:      p.BucketPath,
				ExpectedObjects: p.ExpectedObjects,
				MaxPerBucket:    p.MaxPerBucket,
				MaxSizeBytes:    p.MaxSizeBytes,
			}}
		}
		storespb.RegisterW17StoresServer(reg, storagegrpc.NewServer(stores, placements, storagegrpc.WithMaxPutBytes(maxPut)))
		// The registry's Redis clients are what needs closing.
		closer = func(context.Context) error { return stores.Close() }
	}
	return closer, nil
}
