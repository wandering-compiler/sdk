// Package bizcompanion is the business companion for code generated before
// codegen 0.3: package [companion] with the OpenTelemetry spans and metrics
// a companion always had (the blank import of observx installs them). A
// 0.3 companion imports package companion, which links no OpenTelemetry.
package bizcompanion

import (
	"context"

	"google.golang.org/grpc"

	_ "github.com/wandering-compiler/sdk/go/core/observx" // OpenTelemetry for pre-0.3 bundles
	"github.com/wandering-compiler/sdk/go/lib/egress"
	"github.com/wandering-compiler/sdk/go/service/bootstrap"
	"github.com/wandering-compiler/sdk/go/service/companion"
)

// The manifest, listen and shutdown constants of package companion.
const (
	ManifestEnv       = companion.ManifestEnv
	DefaultListenAddr = companion.DefaultListenAddr
	ShutdownTimeout   = companion.ShutdownTimeout
	ManifestFormatMin = companion.ManifestFormatMin
	ManifestFormatMax = companion.ManifestFormatMax
	FilesService      = companion.FilesService
)

// KnownFeatures are the manifest `requires` features the companion knows.
var KnownFeatures = companion.KnownFeatures

// The manifest's companion section, as package companion reads it.
type (
	Config         = companion.Config
	Companion      = companion.Companion
	EgressEntry    = companion.EgressEntry
	FileStorage    = companion.FileStorage
	FileConnection = companion.FileConnection
	FilePlacement  = companion.FilePlacement
)

// Main is the split companion bundle's main ([companion.Main]).
func Main() { companion.Main() }

// Load reads the business bundle's manifest ([companion.Load]).
func Load(path string) (*Config, error) { return companion.Load(path) }

// Register serves the companion's services on reg ([companion.Register]).
func Register(ctx context.Context, reg grpc.ServiceRegistrar, cfg *Config, lookup func(string) (string, bool)) (func(context.Context) error, error) {
	return companion.Register(ctx, reg, cfg, lookup)
}

// RegisterCheck serves the egress check ([companion.RegisterCheck]).
func RegisterCheck(reg grpc.ServiceRegistrar, cfg *Config, lookup func(string) (string, bool), opts ...egress.Option) error {
	return companion.RegisterCheck(reg, cfg, lookup, opts...)
}

// Component is the companion as a bootstrap component ([companion.Component]).
func Component(cfg *Config, addr string) bootstrap.Component { return companion.Component(cfg, addr) }

// ListenEnv names the companion's listen variable ([companion.ListenEnv]).
func ListenEnv(cfg *Config) string { return companion.ListenEnv(cfg) }

// ListenAddr is the companion's listen address ([companion.ListenAddr]).
func ListenAddr(cfg *Config, getenv func(string) string) string {
	return companion.ListenAddr(cfg, getenv)
}

// ServiceName is the companion's service name ([companion.ServiceName]).
func ServiceName(cfg *Config) string { return companion.ServiceName(cfg) }
