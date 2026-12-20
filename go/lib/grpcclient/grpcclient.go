// Package grpcclient is the wandering-compiler's unified
// client-side gRPC dial helper. Both generated `main.go` files
// and authored plugins call into this single Dial path so:
//
//   - TLS posture is a single STACK-WIDE switch, not a per-binary
//     knob. Encrypting the internal service mesh is an infra-shaped,
//     all-or-nothing property of the whole deployment (see
//     [TLSDialOption]); the dial helper reads one global env var,
//     so no service can silently diverge from its neighbours.
//   - W3C trace context propagates across every dial: the system-event
//     recorder puts the call's `traceparent` on the outgoing metadata,
//     and with package observx linked (code generated for w17 0.2 and
//     older) the standard `otelgrpc.NewClientHandler()` stats handler
//     chains the spans into the OTel pipeline observx configured.
//   - resiliency is ON by default and uniform across every w17
//     client: a retry service config ([DefaultServiceConfig])
//     replays an RPC that failed `UNAVAILABLE` before any handler
//     answered it (see [DefaultServiceConfig] for exactly when) — with a
//     channel-level throttle that stops a backend outage being amplified
//     into a retry storm; and application keepalive
//     ([DefaultClientKeepalive]) holds an idle service-to-service
//     connection open across NAT / LB / firewall idle reapers and
//     detects a half-dead peer mid-call. Both are PAIRED with the
//     server side (`sdk/go/service/runtime` + the generated
//     gateway/console servers set a matching `EnforcementPolicy`) —
//     a client pinging faster than the server permits is killed
//     with GOAWAY "too_many_pings", so the two sides move together.
//     Callers append `opts` to override either (last DialOption wins).
//
// **Sharing.** Today every binary holds one `*grpc.ClientConn`
// per backend. HTTP/2 multiplexing means one connection handles
// thousands of concurrent streams without issue, so the
// "shared per (host:port)" pattern is a natural lift point —
// but premature today (each w17 binary has exactly one
// backend). Keeping the surface as `Dial(addr, ...)` lets a
// future `Pool` slot in behind the same name without breaking
// callers.
//
// **Bootstrap pattern (generated `main.go` + plugin alike):**
//
//	conn, err := grpcclient.Dial(backendAddr, os.Getenv)
//	if err != nil {
//	    log.Fatalf("dial %s: %v", backendAddr, err)
//	}
//	defer conn.Close()
//
// The TLS posture comes from the stack-wide `W17_INTERNAL_TLS`
// switch read through `lookup` — see [TLSDialOption]. A nil
// `lookup` (or the switch off, the default) dials plain h2c: the
// internal mesh is a trusted network the infra secures, so
// plaintext between services is a legitimate default, not an
// accident.
//
// # Compatibility
//
// This package is runtime support for generated code and carries no
// compatibility promise: its API may change in any release, as
// core/grpcerr/gen's does. Hand-written code does not import it; see
// "What carries a compatibility promise" in the SDK's go/README.md.
package grpcclient

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/otelhook"
	"github.com/wandering-compiler/sdk/go/lib/backendlimit"
)

// DefaultServiceConfig is the channel-level gRPC service config
// applied to every w17 client connection. gRPC already reconnects a
// dropped backend transparently (connection-level exponential
// backoff), but an RPC that lands on the connection in the window
// BEFORE the reconnect completes returns `UNAVAILABLE` — and without a
// retry policy that error escapes to the caller even though the very
// next dial would succeed.
//
// The policy names only `UNAVAILABLE`, and grpc-go replays a retryable
// status only when the response was Trailers-Only (the server sent no
// headers before it). That covers a failure in transport — no
// connection, a refused or reset stream, a server going away — where the
// request reached no handler. A handler's own `UNAVAILABLE` is a
// Trailers-Only response too, and it may follow work the handler already
// did (a write committed, an upstream called), so it is NOT safe to
// replay: a w17 server (sdk/go/service/runtime, grpcerr's recovery
// interceptors) sends it with the `w17-answered` header
// (grpcerr.AnsweredHeader), which makes the response not Trailers-Only,
// and the client returns it to its caller. The one handler answer that
// stays retryable is one marked grpcerr.ReplaySafe: a database that could
// not be reached at all, so no statement ran. A server that is not a w17
// server sends no such header, and its handler's `UNAVAILABLE` IS
// replayed — do not point these clients at one that answers
// `UNAVAILABLE` after a side effect.
//
// Codes where the server may have already applied the write
// (`ABORTED`, `DEADLINE_EXCEEDED`, …) are never retried.
// `retryThrottling` is a channel-level token bucket — sustained failures
// drain it and suspend retries, so a backend outage can't be amplified
// into a retry storm.
const DefaultServiceConfig = `{
  "methodConfig": [{
    "name": [{}],
    "retryPolicy": {
      "maxAttempts": 3,
      "initialBackoff": "0.1s",
      "maxBackoff": "1s",
      "backoffMultiplier": 2.0,
      "retryableStatusCodes": ["UNAVAILABLE"]
    }
  }],
  "retryThrottling": {
    "maxTokens": 100,
    "tokenRatio": 0.1
  }
}`

// DefaultClientKeepalive keeps an idle service-to-service connection
// alive across NAT / LB / firewall idle reapers and detects a
// half-dead peer during a long-running call (the connection is torn
// after Timeout with no ping ack). `Time` is paired with the
// server-side `keepalive.EnforcementPolicy` (`MinTime` <= 30s,
// `PermitWithoutStream` true) — a client pinging faster than the
// server permits is killed with GOAWAY "too_many_pings", so both sides
// MUST move together.
var DefaultClientKeepalive = keepalive.ClientParameters{
	Time:                30 * time.Second,
	Timeout:             10 * time.Second,
	PermitWithoutStream: true,
}

// LookupFunc is the signature the TLS option uses to read
// environment knobs. Production callers pass `os.Getenv`;
// tests pass a closure over a fixture map.
type LookupFunc func(string) string

// Internal-mesh TLS env keys — a single, GLOBAL (non-prefixed) set
// read identically by every w17 binary, client and [grpcserver]
// side alike, so the whole stack shares one posture. Encrypting the
// internal mesh is an all-or-nothing infra decision; there is
// deliberately no per-service knob to forget.
const (
	// EnvInternalTLS is the stack-wide switch. "on"/"true"/"1"/"yes"
	// turns internal TLS on; "terminated" means the platform terminates
	// it in front of every service; unset or "off"/"false"/"0"/"no" is
	// off (the default). Any other value is a misconfiguration that
	// [CheckInternalTLS] reports, and that the dial and listen helpers
	// refuse rather than read as off.
	EnvInternalTLS = "W17_INTERNAL_TLS"
	// EnvInternalTLSCA is the CA bundle a CLIENT uses to verify the
	// server leaf (RootCAs). Unset = system trust roots (prod PKI).
	EnvInternalTLSCA = "W17_INTERNAL_TLS_CA"
	// EnvInternalTLSCert / EnvInternalTLSKey are THIS node's leaf. A
	// server presents it; a client presents it only under mTLS (when
	// the server pins a client CA — see [grpcserver]).
	EnvInternalTLSCert = "W17_INTERNAL_TLS_CERT"
	EnvInternalTLSKey  = "W17_INTERNAL_TLS_KEY"
)

// InternalTLSEnabled reports whether the stack-wide internal-TLS
// switch ([EnvInternalTLS]) is on — whether a w17 SERVER listens with TLS.
// Shared spelling so the client and [grpcserver] agree on what "on" means.
//
// It answers false for a value it does not recognise; callers that act on
// the switch call [CheckInternalTLS] first so a typo is refused instead of
// silently meaning plaintext.
func InternalTLSEnabled(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "on", "true", "1", "yes":
		return true
	}
	return false
}

// internalTLSOff reports whether v is one of the explicit "off" spellings
// (or unset).
func internalTLSOff(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "", "off", "false", "0", "no":
		return true
	}
	return false
}

// CheckInternalTLS returns an error when v, the value of [EnvInternalTLS],
// is not one of the recognised spellings. The switch decides whether the
// whole internal mesh is encrypted, so a value nobody meant ("enabled",
// "required", a stray character) must not quietly fall through to
// plaintext on every side. The error names the variable, the value and
// every accepted spelling.
func CheckInternalTLS(v string) error {
	if InternalTLSEnabled(v) || InternalTLSTerminated(v) || internalTLSOff(v) {
		return nil
	}
	return fmt.Errorf("%s=%q is not a recognised value; accepted: on|true|1|yes (TLS), terminated (TLS ends at the platform; servers listen plain), off|false|0|no or unset (plaintext)",
		EnvInternalTLS, v)
}

// InternalTLSTerminated is the switch's third value, "terminated": the
// platform terminates TLS in front of every service (Cloud Run's front end),
// so a SERVER listens in plaintext while a CLIENT must dial TLS against the
// system roots — the platform's certificate, not the stack's.
func InternalTLSTerminated(v string) bool {
	return strings.EqualFold(strings.TrimSpace(v), "terminated")
}

// InternalTLSDial reports whether a CLIENT dials TLS: the switch is on, or
// the platform terminates it.
func InternalTLSDial(v string) bool {
	return InternalTLSEnabled(v) || InternalTLSTerminated(v)
}

// Dial opens a non-blocking client connection to addr. Wires
// the convention-driven dial options first (TLS posture from the
// stack-wide `W17_INTERNAL_TLS` switch + otelgrpc trace propagation),
// then appends `opts` so callers can layer per-call overrides
// (UserAgent, custom interceptors, …).
//
// Returns the connection in the IDLE state — gRPC's standard
// non-blocking behaviour. The first RPC triggers the dial; if
// the backend is down at startup, that first RPC carries the
// `Unavailable` error rather than `main.go` exploding.
//
// `lookup` is the env reader. Pass `os.Getenv` in production;
// any closure works in tests. Nil `lookup` defaults to
// `os.Getenv` so callers without a test seam stay terse.
//
// Errors only on TLS env misconfig (partial mTLS pair, missing
// CA file, etc.). Returns the error verbatim so the caller
// surfaces it with their own context.
func Dial(addr string, lookup LookupFunc, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if lookup == nil {
		lookup = os.Getenv
	}
	tlsOpt, err := TLSDialOption(lookup)
	if err != nil {
		return nil, err
	}
	dialOpts := []grpc.DialOption{tlsOpt}
	if h := otelhook.GRPCClientStatsHandler; h != nil {
		dialOpts = append(dialOpts, grpc.WithStatsHandler(h()))
	}
	dialOpts = append(dialOpts,
		grpc.WithDefaultServiceConfig(DefaultServiceConfig),
		grpc.WithKeepaliveParams(DefaultClientKeepalive),
	)
	// The SDK's one client-side serializer (internal/callmeta): the call
	// carries the hop's typed metadata — the caller's outgoing side with the
	// verified principal relayed, the trace context and chain of the call —
	// as its whole metadata; raw metadata a context carries never crosses.
	dialOpts = append(dialOpts, callmeta.DialOptions()...)
	dialOpts = append(dialOpts, opts...)
	return grpc.NewClient(addr, dialOpts...)
}

// BackendLimit is the dial options that put a gateway's calls to one of its
// backends (tier STORAGE or BUSINESS, dialled at addr) under an adaptive
// concurrency limit, configured from the gateway's environment
// (`<prefix>_BACKEND_MAX_PARALLEL`, `_BACKEND_MAX_WAIT`,
// `_BACKEND_LATENCY_TOLERANCE`, `_<tier>_LOAD_SERVICE`) — see package
// backendlimit. A value that does not parse is an error; a limit turned off
// is no option. Pass them to Dial: `Dial(addr, lookup, opts...)`.
func BackendLimit(prefix, tier, addr string, lookup LookupFunc) ([]grpc.DialOption, error) {
	if lookup == nil {
		lookup = os.Getenv
	}
	return backendlimit.DialOptionsFromEnv(prefix, tier, addr, lookup)
}

// ExternalDialOptions are the dial options of a connection to ANOTHER
// deployment's public surface (a generated client package's Dial, a
// program's client of a gateway): the caller's own typed outgoing metadata
// (a credential it set with reqmeta.WithCredential, its language, …) and
// the call's trace context, written over whatever raw metadata the program
// set itself, and the verified principal of a call being served never
// relayed — it is this deployment's, never a remote gateway's to read.
func ExternalDialOptions() []grpc.DialOption {
	return callmeta.ExternalDialOptions()
}

// TLSDialOption returns one DialOption carrying the internal-mesh
// TLS posture, driven by the STACK-WIDE switch (not a per-service
// knob):
//
//	W17_INTERNAL_TLS        — off (unset / "off") → plain h2c.
//	                          "on" → dial TLS, verifying the server.
//	                          "terminated" → dial TLS (system roots only;
//	                          the CA and client pair below are ignored) to
//	                          a server whose platform terminates TLS in
//	                          front of it; the server itself listens plain.
//	W17_INTERNAL_TLS_CA     — CA bundle to verify the server leaf
//	                          (RootCAs). Unset = system trust roots.
//	W17_INTERNAL_TLS_CERT   — this node's leaf cert, presented only
//	W17_INTERNAL_TLS_KEY      when the server pins a client CA (mTLS).
//
// Why a global switch: whether the internal mesh is encrypted is an
// infra-shaped, all-or-nothing property of the deployment — the whole
// network is either secured by the platform (k8s CNI / service mesh,
// so app-level TLS is redundant), deliberately plaintext on a trusted
// LAN, or hardened end to end. Half the services doing TLS and half
// not is never a real configuration; it is only a bug (a bundle whose
// emitter forgot a knob). So there is ONE switch, read identically by
// every binary, and NO InsecureSkipVerify: if you turn internal TLS
// on you have real, SAN-correct leaves (dev PKI or prod CA) and verify
// them properly.
//
// Off is the DEFAULT and a legitimate posture, not an accident — the
// public edge (REST/gRPC gateway) terminates its TLS at the operator's
// LB/proxy exactly the same way; internal hops follow the same "infra
// owns transport security" model. A composed single-binary reaches its
// absorbed tiers in-process, never touches the wire, and so stays
// plaintext regardless of the switch.
//
// Errors when the switch holds an unrecognised value (see
// [CheckInternalTLS]) or env vars are partially set (mTLS cert without key,
// unreadable CA, etc.) so misconfiguration surfaces at startup instead
// of at dial-time. Exposed separately from [Dial] for callers that own
// their full DialOption list and just need the TLS slot.
func TLSDialOption(lookup LookupFunc) (grpc.DialOption, error) {
	tlsCfg, err := ClientTLSConfig(lookup)
	if err != nil {
		return nil, err
	}
	if tlsCfg == nil {
		// Switch off (default): plain h2c. The internal mesh is trusted
		// / infra-secured; plaintext between services is intended here.
		return grpc.WithTransportCredentials(insecure.NewCredentials()), nil
	}
	return grpc.WithTransportCredentials(credentials.NewTLS(tlsCfg)), nil
}

// ClientTLSConfig is the tls.Config a w17 client dials the internal mesh
// with, built from the same switch and knobs as [TLSDialOption]; nil means
// the switch is off and the client dials plaintext. Exposed for other
// clients that must follow the mesh posture (the telemetry exporter).
//
// Under "terminated" the server's certificate is the PLATFORM's, issued by
// a public CA, so the client verifies it against the system roots only and
// presents no client certificate: the stack's private CA and this node's
// leaf are ignored, with a warning when they are set, rather than making
// verification of the platform certificate fail.
//
// A nil lookup reads the process environment, as [Dial] does: a nil that
// meant "plaintext" would dial in the clear while the switch is on, and let
// an unrecognised switch value through unrefused.
func ClientTLSConfig(lookup LookupFunc) (*tls.Config, error) {
	if lookup == nil {
		lookup = os.Getenv
	}
	switchVal := lookup(EnvInternalTLS)
	if err := CheckInternalTLS(switchVal); err != nil {
		return nil, err
	}
	if !InternalTLSDial(switchVal) {
		return nil, nil
	}

	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}

	if InternalTLSTerminated(switchVal) {
		var ignored []string
		for _, k := range []string{EnvInternalTLSCA, EnvInternalTLSCert, EnvInternalTLSKey} {
			if lookup(k) != "" {
				ignored = append(ignored, k)
			}
		}
		if len(ignored) > 0 {
			warnf("grpcclient: %s=terminated verifies the platform certificate against the system roots; ignoring %s",
				EnvInternalTLS, strings.Join(ignored, ", "))
		}
		return tlsCfg, nil
	}

	if caPath := lookup(EnvInternalTLSCA); caPath != "" {
		caPEM, err := os.ReadFile(caPath)
		if err != nil {
			return nil, fmt.Errorf("reading %s at %q: %w", EnvInternalTLSCA, caPath, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, fmt.Errorf("%s at %q: no PEM certs found", EnvInternalTLSCA, caPath)
		}
		tlsCfg.RootCAs = pool
	}

	// Optional mTLS: present this node's leaf so a zero-trust server
	// (one that pins a client CA) can verify the dialer too. Server-auth
	// TLS — the common "encrypt the wire" case — needs no client cert.
	clientCert := lookup(EnvInternalTLSCert)
	clientKey := lookup(EnvInternalTLSKey)
	switch {
	case clientCert != "" && clientKey != "":
		cert, err := tls.LoadX509KeyPair(clientCert, clientKey)
		if err != nil {
			return nil, fmt.Errorf("loading mTLS client cert/key (%s/%s): %w", EnvInternalTLSCert, EnvInternalTLSKey, err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	case clientCert != "" || clientKey != "":
		return nil, fmt.Errorf("%s and %s must be set together (mTLS needs both)", EnvInternalTLSCert, EnvInternalTLSKey)
	}
	return tlsCfg, nil
}

// warnf is where a configuration warning goes; a test replaces it.
var warnf = log.Printf
