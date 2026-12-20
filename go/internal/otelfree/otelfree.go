// Package otelfree holds the proof that code generated for w17 0.3 links
// no OpenTelemetry: its test lists every SDK package the 0.3 templates
// import ([V03Packages]) and fails when the import graph of any of them
// reaches the OpenTelemetry API or SDK, an exporter, the contrib
// instrumentation or the Prometheus client library.
//
// Code generated for w17 0.2 and older imports core/observx, which links
// all of that on purpose; it is not in the list, and the test checks that
// it still does (so the check cannot pass because the listing failed).
package otelfree

// V03Packages are the SDK packages (module-relative) code generated for w17
// 0.3 imports, by what imports them:
//
//   - storage main and its tiers: bootstrap, runtime, grpcserver,
//     healthcheck, secret, the transactions, dbsession, dbwait, pgdriver,
//     kvposture, redis,
//     sqlitecollate, fieldcrypt, kvfs, eventbus, queuedwrite, batchwrite,
//     materialize, adaptive, pluginhook, i18n, sysevents, its subscriber,
//     eventlog (the system-event adapter), the exporter contract the
//     plugins' exporters are registered on, migratecli;
//   - business main: the same runtime, egress and egress/mail (the
//     clients), inprocgrpc, obscore;
//   - gateway (REST, rpc, MCP): restgw, dpopgw, grpcclient, grpcx, mcp,
//     acllock, captcha, dpop, dpopstore, fileref, geoip, imagevariant,
//     oauthas, paging, principal, privatesurface, ratelimit, secheaders,
//     redis, lifecycle, healthz, envcompat, grpcerr, companion;
//   - admin: restgw, listsort, paging, randstr, typere, redact;
//   - eventbus subscriber binary: bootstrap, eventbus, grpcclient;
//   - the e2e runner bundle: tooling/e2e/runner.
//
// And what the OTel-free path itself adds: metrics, tracectx.
var V03Packages = []string{
	"core/envcompat",
	"core/grpcerr",
	"core/grpcerr/gen",
	"core/grpcx",
	"core/healthz",
	"core/lifecycle",
	"core/observx/obscore",
	"core/tracectx",
	"lib/acllock",
	"lib/adaptive",
	"lib/batchwrite",
	"lib/captcha",
	"lib/dbsession",
	"lib/dbwait",
	"lib/dpop",
	"lib/dpop/dpopstore",
	"lib/dqlbind",
	"lib/egress",
	"lib/egress/mail",
	"lib/eventbus",
	"lib/eventlog",
	"lib/fieldcrypt",
	"lib/fileref",
	"lib/geoip",
	"lib/grpcclient",
	"lib/grpcserver",
	"lib/i18n",
	"lib/imagevariant",
	"lib/kvfs",
	"lib/kvfs/store",
	"lib/kvposture",
	"lib/listsort",
	"lib/materialize",
	"lib/loadstat",
	"lib/loadstat/cloud",
	"lib/loadstat/report",
	"lib/mcp",
	"lib/metrics",
	"lib/oauthas",
	"lib/paging",
	"lib/pgdriver",
	"lib/pluginhook",
	"lib/principal",
	"lib/privatesurface",
	"lib/queuedwrite",
	"lib/randstr",
	"lib/ratelimit",
	"lib/redact",
	"lib/redis",
	"lib/restgw",
	"lib/restgw/dpopgw",
	"lib/secheaders",
	"lib/sqlitecollate",
	"lib/sysevents",
	"lib/sysevents/exporter",
	"lib/sysevents/subscriber",
	"lib/typere",
	"service/companion",
	"service/bootstrap",
	"service/healthcheck",
	"service/inprocgrpc",
	"service/runtime",
	"service/secret",
	"service/tx/distx",
	"service/tx/grpcrollback",
	"service/tx/txregistry",
	"tooling/e2e/runner",
	"tooling/migrate/migratecli",
}

// Forbidden are the import path prefixes no 0.3 package may reach: the
// OpenTelemetry API and SDK (go.opentelemetry.io/otel and everything under
// it, exporters included), the contrib instrumentation, and the Prometheus
// client library — and, since the telemetry exporter moved into the
// `telemetry` plugin (decision exporters-are-plugins), the OTLP protobuf
// definitions (go.opentelemetry.io/proto) too: no SDK package a generated
// binary links speaks OTLP; the plugin that exports it does.
var Forbidden = []string{
	"go.opentelemetry.io/otel",
	"go.opentelemetry.io/contrib",
	"go.opentelemetry.io/proto",
	"github.com/prometheus/client_golang",
}
