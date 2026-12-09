// Package egress is the runtime of a generated egress client: the gRPC
// service `<Name>Api` that `w17ctl client generate` declares for a
// third-party REST API, served in-process, each call an HTTP request.
//
// There is no per-client generated server. Everything a call needs is in the
// client's proto — the options of proto/w17/egress.proto say each method's
// HTTP method and path, where each request field goes and what each JSON key
// is — so one implementation reads them off the service descriptor and
// serves any client: [Register]. The project's generated `egress` package
// only registers each client on a bundle's in-process connection and hands
// out its typed gRPC client.
//
// What a call does: the request message is split onto the path, query,
// headers and body (package wire); the DSN's credential is set; the request
// is sent with the call policy — retries with a capped back-off on 429, 502,
// 503, 504 and transport errors, only for a method a retry cannot double
// (GET, HEAD, PUT, DELETE, OPTIONS, or a POST/PATCH with an idempotency
// header, its key generated once per call), Retry-After honoured within the
// cap, every retry a span event — and the success body is decoded, capped
// at [MaxResponseBytes]. A failure is a gRPC status whose code describes the
// caller's situation and which carries a google.rpc.ErrorInfo (domain = the
// client) with the upstream status, the attempt count and the upstream's
// error body, truncated. The DSN never appears in an error or a span.
//
// A project may serve a client by hand instead: implement `<Name>ApiServer`,
// register it on a connection of its own and point the project's `egress`
// package at that connection (its Use); callers do not change.
package egress

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/lib/egress/mail"
	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Option configures [Register].
type Option func(*options)

type options struct {
	transport http.RoundTripper
	tls       *tls.Config
	// environment names the environment in a check's results; envSet: it
	// was given (WithEnvironment), so W17_ENV is not read.
	environment string
	envSet      bool
}

// WithTransport sends the client's requests through rt instead of a
// transport built from the DSN (whose proxy it then ignores). For tests,
// and for a transport the project instruments itself.
func WithTransport(rt http.RoundTripper) Option { return func(o *options) { o.transport = rt } }

// WithTLSConfig is the TLS configuration of the client's connections — its
// roots, for a test server — where no WithTransport replaces them: the
// transport built from the DSN, a mail client's SMTP connection and a
// check's handshake.
func WithTLSConfig(c *tls.Config) Option { return func(o *options) { o.tls = c } }

// WithEnvironment names the environment a check's results report, in place
// of the process's W17_ENV.
func WithEnvironment(name string) Option {
	return func(o *options) { o.environment, o.envSet = name, true }
}

// Name is the egress name of the client svc belongs to: its file's
// (w17.egress_client).name.
func Name(svc protoreflect.ServiceDescriptor) string {
	if c := wire.Client(svc.ParentFile()); c != nil && c.GetName() != "" {
		return c.GetName()
	}
	return string(svc.Name())
}

// RegisterClient serves svc on reg, every call an HTTP request to the upstream dsn
// names. client is the egress client's name, as `w17ctl client generate`
// named it (its file's `(w17.egress_client).name`; "" reads it from there,
// [Name]): it names the client in every error, as the domain of its
// google.rpc.ErrorInfo. It refuses a service that is not an egress client, or
// one with a streaming method, at wiring time. The upstream is not contacted
// here: an unreachable third party must not keep a bundle from starting.
//
// The generated egress package (`w17/stubs/egress`) calls it; package mail's
// Register takes the same arguments.
func RegisterClient(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, client string, dsn *DSN, opts ...Option) error {
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	client = clientName(svc, client)
	if err := wire.CheckClient(wire.Client(svc.ParentFile())); err != nil {
		return fmt.Errorf("egress client %s: %w", client, err)
	}
	if IsMail(svc) {
		return fmt.Errorf("egress client %s is a mail client: its DSN is a mail one — RegisterClientFromEnv, or mail.Register", client)
	}
	if err := matchesClient(svc, dsn); err != nil {
		return fmt.Errorf("egress client %s: %w", client, err)
	}
	c := newCaller(client, dsn, o.transport, o.tls)
	desc, err := serviceDesc(svc, func(m *method, in, out proto.Message) func(context.Context) error {
		return func(ctx context.Context) error { return c.do(ctx, m, in, out) }
	})
	if err != nil {
		return err
	}
	reg.RegisterService(desc, struct{}{})
	return nil
}

// clientName is client, or the service's own egress name when it is "".
func clientName(svc protoreflect.ServiceDescriptor, client string) string {
	if client == "" {
		return Name(svc)
	}
	return client
}

// IsMail reports a mail client (`(w17.egress_client) = { kind:
// EGRESS_KIND_MAIL }`, or `mail: true` as written before 0.3): its one method
// sends a w17.MailMessage, served by package mail.
func IsMail(svc protoreflect.ServiceDescriptor) bool {
	c := wire.Client(svc.ParentFile())
	return c != nil && wire.Kind(c) == w17pb.EgressKind_EGRESS_KIND_MAIL
}

// RegisterClientUnconfigured serves svc refusing every call with
// FAILED_PRECONDITION naming env: a bundle whose environment carries no DSN
// for the client still links its callers, and a call is how they learn.
// client is [Register]'s.
func RegisterClientUnconfigured(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, client, env string) error {
	client = clientName(svc, client)
	if IsMail(svc) {
		return mail.RegisterUnconfigured(reg, svc, client, env)
	}
	desc, err := serviceDesc(svc, func(*method, proto.Message, proto.Message) func(context.Context) error {
		return func(context.Context) error {
			return callError(codes.FailedPrecondition, client, ReasonUnconfigured,
				"the client is not configured in this bundle: set "+env, map[string]string{"env": env})
		}
	})
	if err != nil {
		return err
	}
	reg.RegisterService(desc, struct{}{})
	return nil
}

// RegisterClientFromEnv registers svc configured from the env var env, read
// through lookup (the project's secret resolution): [Register] when it is
// set, [RegisterClientUnconfigured] when it is not — package mail's for a mail
// client. A DSN that is set but does not parse is an error — a
// misconfiguration, reported at boot; the message names the variable and
// never its value. client is [Register]'s.
func RegisterClientFromEnv(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, client, env string, lookup func(string) (string, bool), opts ...Option) error {
	client = clientName(svc, client)
	if err := wire.CheckClient(wire.Client(svc.ParentFile())); err != nil {
		return fmt.Errorf("egress client %s: %w", client, err)
	}
	if IsMail(svc) {
		var o options
		for _, opt := range opts {
			opt(&o)
		}
		mopts := o.mailOptions()
		return mail.RegisterFromEnv(reg, svc, client, env, lookup, mopts...)
	}
	v, ok := lookup(env)
	if !ok || v == "" {
		return RegisterClientUnconfigured(reg, svc, client, env)
	}
	dsn, err := ParseDSN(v)
	if err != nil {
		return fmt.Errorf("%s: %w", env, err)
	}
	return RegisterClient(reg, svc, client, dsn, opts...)
}

type invoke func(m *method, in, out proto.Message) func(context.Context) error

// serviceDesc builds the grpc.ServiceDesc of svc at run time, its unary
// handlers allocating the method's own message types.
func serviceDesc(svc protoreflect.ServiceDescriptor, run invoke) (*grpc.ServiceDesc, error) {
	client := Name(svc)
	desc := &grpc.ServiceDesc{
		ServiceName: string(svc.FullName()),
		// Any implementation satisfies an empty interface: the handlers
		// close over their state and never look at it.
		HandlerType: (*any)(nil),
		Metadata:    svc.ParentFile().Path(),
	}
	methods := svc.Methods()
	for i := 0; i < methods.Len(); i++ {
		md := methods.Get(i)
		if md.IsStreamingClient() || md.IsStreamingServer() {
			return nil, fmt.Errorf("egress: %s is streaming; an egress call is one request and one response", md.FullName())
		}
		call := wire.Call(md)
		// A SOAP operation posts to the endpoint itself: it has no path.
		if call == nil || call.GetMethod() == "" || (call.GetPath() == "" && !wire.IsSOAP(call)) {
			return nil, fmt.Errorf("egress: %s has no (w17.egress_call) — is this an egress client?", md.FullName())
		}
		m := &method{client: client, name: string(md.Name()), call: call}
		inType, outType := messageType(md.Input()), messageType(md.Output())
		fullName := "/" + string(svc.FullName()) + "/" + string(md.Name())
		desc.Methods = append(desc.Methods, grpc.MethodDesc{
			MethodName: string(md.Name()),
			Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
				in := inType.New().Interface()
				if err := dec(in); err != nil {
					return nil, err
				}
				handle := func(ctx context.Context, req any) (any, error) {
					out := outType.New().Interface()
					if err := run(m, req.(proto.Message), out)(ctx); err != nil {
						return nil, err
					}
					return out, nil
				}
				if interceptor == nil {
					return handle(ctx, in)
				}
				return interceptor(ctx, in, &grpc.UnaryServerInfo{Server: srv, FullMethod: fullName}, handle)
			},
		})
	}
	return desc, nil
}

// messageType is md's linked Go type, or a dynamic one when the program has
// none (a descriptor built at run time).
func messageType(md protoreflect.MessageDescriptor) protoreflect.MessageType {
	if mt, err := protoregistry.GlobalTypes.FindMessageByName(md.FullName()); err == nil && mt.Descriptor() == md {
		return mt
	}
	return dynamicpb.NewMessageType(md)
}

// matchesClient holds a DSN to what the client's proto declares: a client
// that takes its credential per call needs a DSN that says `per_call` (a real
// one there would be sent with every customer's call), and one that takes its
// destination per call needs a `dynamic?…` policy; the reverse is refused
// too, because the project's getter would then supply nothing the DSN expects.
func matchesClient(svc protoreflect.ServiceDescriptor, dsn *DSN) error {
	c := wire.Client(svc.ParentFile())
	perCall, inPath := wire.PerCall(c)
	// A TLS client certificate that comes with the call (tls_cert=per_call)
	// is a credential of the call too: with it, the auth scheme may be the
	// DSN's own, or none.
	takes := dsn.PerCall || dsn.CertPerCall
	switch {
	case perCall && !takes && dsn.Auth == AuthNone:
		return fmt.Errorf("the client takes its credential with each call; its DSN names no auth scheme (auth=bearer&token=per_call, say, or tls_cert=per_call for a TLS client certificate)")
	case perCall && !takes:
		return fmt.Errorf("the client takes its credential with each call; its DSN carries one — write it per_call (token=per_call, key=per_call or user=per_call), or tls_cert=per_call for a TLS client certificate")
	case !perCall && dsn.PerCall:
		return fmt.Errorf("the DSN says the credential comes with the call (per_call), but the client does not take one — regenerate it with --per-call-credential, or put the credential in the DSN")
	case !perCall && dsn.CertPerCall:
		return fmt.Errorf("the DSN says the TLS client certificate comes with the call (tls_cert=per_call), but the client does not take a credential with the call — regenerate it with --per-call-credential, or put the certificate in the DSN (tls_p12=)")
	}
	switch {
	case inPath != "" && !(dsn.Auth == AuthAPIKey && dsn.KeyInPath && dsn.KeyName == inPath):
		return fmt.Errorf("the client takes its credential in the path parameter {%s}; its DSN must say auth=api_key&key=per_call&in=path&key_name=%s", inPath, inPath)
	case inPath == "" && dsn.KeyInPath:
		return fmt.Errorf("the DSN puts the key in the path (in=path), but the client does not take it there — regenerate it with --per-call-credential-in-path %s", dsn.KeyName)
	}
	switch dyn := c.GetPerCallDestination(); {
	case dyn && !dsn.Dynamic:
		return fmt.Errorf("the client takes its destination with each call; its DSN must be a policy, `dynamic?…`, not an address")
	case !dyn && dsn.Dynamic:
		return fmt.Errorf("the DSN is `dynamic`, but the client's destination is fixed — regenerate it with --per-call-destination, or give the DSN its base URL")
	}
	return nil
}

// Register is [RegisterClient] under the service's own egress name — the
// form code generated before 0.3 calls.
//
// Deprecated: generated code calls RegisterClient; Register goes in 0.4.
func Register(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, dsn *DSN, opts ...Option) error {
	return RegisterClient(reg, svc, "", dsn, opts...)
}

// RegisterUnconfigured is [RegisterClientUnconfigured] under the service's
// own egress name — the form code generated before 0.3 calls.
//
// Deprecated: generated code calls RegisterClientUnconfigured; it goes in 0.4.
func RegisterUnconfigured(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, env string) error {
	return RegisterClientUnconfigured(reg, svc, "", env)
}

// RegisterFromEnv is [RegisterClientFromEnv] under the service's own egress
// name — the form code generated before 0.3 calls.
//
// Deprecated: generated code calls RegisterClientFromEnv; it goes in 0.4.
func RegisterFromEnv(reg grpc.ServiceRegistrar, svc protoreflect.ServiceDescriptor, env string, lookup func(string) (string, bool), opts ...Option) error {
	return RegisterClientFromEnv(reg, svc, "", env, lookup, opts...)
}

// mailOptions are the options a mail client takes of these.
func (o options) mailOptions() []mail.Option {
	var mopts []mail.Option
	if o.transport != nil {
		mopts = append(mopts, mail.WithTransport(o.transport))
	}
	if o.tls != nil {
		mopts = append(mopts, mail.WithTLSConfig(o.tls))
	}
	return mopts
}
