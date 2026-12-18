package runner

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/wandering-compiler/sdk/go/lib/envgate"
)

// BasicAuthEnv names the credentials of an environment closed behind basic
// auth (infra.yaml basic_auth, sdk lib/envgate), as `user:password`. Set, the
// runner's calls carry them beside their own Authorization — the
// `W17-Basic-Auth` header over HTTP (REST, SSE, WebSocket upgrades, MCP, the
// events stream), the `w17-basic-auth` metadata over gRPC — so `w17ctl test`
// and `w17ctl stress` reach a test server before launch. They go only to the
// hosts the runner was pointed at (its callers' base URLs), never to a host a
// redirect or a discovery document names.
const BasicAuthEnv = "W17_E2E_BASIC_AUTH"

var gate struct {
	once  sync.Once
	value string // base64 user:password; "" = unset
	mu    sync.RWMutex
	hosts map[string]bool
}

// gateValue is the encoded credential, or "" when BasicAuthEnv is unset.
func gateValue() string {
	gate.once.Do(func() {
		if v := os.Getenv(BasicAuthEnv); strings.Contains(v, ":") {
			gate.value = base64.StdEncoding.EncodeToString([]byte(v))
			http.DefaultTransport = gateTransport{base: http.DefaultTransport}
		}
	})
	return gate.value
}

// gateHost names base's host as one the credential may be sent to.
func gateHost(base string) {
	if gateValue() == "" {
		return
	}
	host := base
	if u, err := url.Parse(base); err == nil && u.Host != "" {
		host = u.Host
	}
	gate.mu.Lock()
	if gate.hosts == nil {
		gate.hosts = map[string]bool{}
	}
	gate.hosts[strings.ToLower(host)] = true
	gate.mu.Unlock()
}

func gateFor(host string) string {
	v := gateValue()
	if v == "" {
		return ""
	}
	gate.mu.RLock()
	defer gate.mu.RUnlock()
	if !gate.hosts[strings.ToLower(host)] {
		return ""
	}
	return v
}

// GateHeader is the header a load caller adds to a request for host, or ""
// (stress).
func GateHeader(host string) (name, value string) {
	if v := gateFor(host); v != "" {
		return envgate.Header, v
	}
	return "", ""
}

// GateHost is gateHost for a caller outside this package (stress).
func GateHost(base string) { gateHost(base) }

// gateTransport adds the credential to a request for a named host. It
// clones the request: a RoundTripper must not change the caller's.
type gateTransport struct{ base http.RoundTripper }

func (t gateTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if v := gateFor(r.URL.Host); v != "" && r.Header.Get(envgate.Header) == "" {
		r = r.Clone(r.Context())
		r.Header.Set(envgate.Header, v)
	}
	return t.base.RoundTrip(r)
}

// gateDialOptions are the interceptors that add the credential to a gRPC
// call to target, or none.
func gateDialOptions(target string) []grpc.DialOption {
	gateHost(target)
	v := gateFor(target)
	if v == "" {
		return nil
	}
	add := func(ctx context.Context) context.Context {
		return metadata.AppendToOutgoingContext(ctx, envgate.GRPCMetadata, v)
	}
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(add(ctx), method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(add(ctx), desc, cc, method, opts...)
		}),
	}
}
