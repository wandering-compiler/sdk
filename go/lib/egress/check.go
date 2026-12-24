package egress

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/wandering-compiler/sdk/go/lib/egress/mail"
	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
	"github.com/wandering-compiler/sdk/go/lib/httpheader"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	checkpb "github.com/wandering-compiler/sdk/go/pb/w17/egresscheck"
)

// The bounds of one client's check: its `(w17.egress_client).check.timeout`,
// or the default.
const (
	DefaultCheckTimeout = 10 * time.Second
	MaxCheckTimeout     = 30 * time.Second
)

// CheckTarget is one client a bundle serves, as its check needs it: the
// service, the client's name ("" = [Name]) and its DSN variable.
type CheckTarget struct {
	Service protoreflect.ServiceDescriptor
	Client  string
	Env     string
}

// lookupHost resolves a check's host; a variable so tests can answer for a
// resolver.
var lookupHost = net.DefaultResolver.LookupHost

// RegisterCheck serves w17.egresscheck.EgressCheck on reg (the bundle's
// egress connection, beside the clients): each call checks the targets it
// names, every one when it names none, each configured from its DSN as
// lookup resolves it now — the value the bundle's clients were registered
// with, unless the secret chain changed since. opts are the clients' own
// (WithTransport, WithTLSConfig), and WithEnvironment.
//
// A check contacts the vendor: it is
// for an environment, never for a test suite.
func RegisterCheck(reg grpc.ServiceRegistrar, targets []CheckTarget, lookup func(string) (string, bool), opts ...Option) error {
	k, err := newChecker(targets, lookup, opts)
	if err != nil {
		return err
	}
	checkpb.RegisterEgressCheckServer(reg, k)
	return nil
}

type checker struct {
	checkpb.UnimplementedEgressCheckServer
	targets map[string]CheckTarget
	names   []string
	lookup  func(string) (string, bool)
	o       options
}

func newChecker(targets []CheckTarget, lookup func(string) (string, bool), opts []Option) (*checker, error) {
	k := &checker{targets: map[string]CheckTarget{}, lookup: lookup}
	for _, opt := range opts {
		opt(&k.o)
	}
	if !k.o.envSet {
		k.o.environment = os.Getenv("W17_ENV")
	}
	for _, t := range targets {
		if t.Service == nil {
			return nil, errors.New("egress check: a target without its service")
		}
		t.Client = clientName(t.Service, t.Client)
		if _, dup := k.targets[t.Client]; dup {
			return nil, fmt.Errorf("egress check: client %s is listed twice", t.Client)
		}
		k.targets[t.Client] = t
		k.names = append(k.names, t.Client)
	}
	sort.Strings(k.names)
	return k, nil
}

// Check runs the checks the request names, one after another.
func (k *checker) Check(ctx context.Context, req *checkpb.EgressCheckRequest) (*checkpb.EgressCheckResponse, error) {
	names := req.GetClients()
	if len(names) == 0 {
		names = k.names
	}
	resp := &checkpb.EgressCheckResponse{Environment: k.o.environment}
	for _, n := range names {
		t, ok := k.targets[n]
		if !ok {
			return nil, status.Errorf(codes.InvalidArgument, "egress check: this bundle serves no client %q (it serves %s)", n, strings.Join(k.names, ", "))
		}
		resp.Results = append(resp.Results, k.checkOne(ctx, t))
	}
	return resp, nil
}

// checkRun is one client's check as it goes: its notes, and the verdict.
type checkRun struct {
	client, env string
	notes       []string
	// unconfigured: the environment gives the client no DSN.
	unconfigured bool
}

func (r *checkRun) note(format string, args ...any) {
	r.notes = append(r.notes, fmt.Sprintf(format, args...))
}

// verdict is the result; err nil = OK, a *mail.CheckError says which kind
// of failure.
func (r *checkRun) verdict(err error, took time.Duration) *checkpb.EgressCheckResult {
	res := &checkpb.EgressCheckResult{Client: r.client, Notes: r.notes, Duration: took.Round(time.Millisecond).String(),
		Status: checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_OK}
	if err == nil {
		if r.unconfigured {
			res.Status = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNCONFIGURED
		}
		return res
	}
	res.Status = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_FAILED
	var f *mail.CheckError
	if errors.As(err, &f) && f.Unavailable {
		res.Status = checkpb.EgressCheckStatus_EGRESS_CHECK_STATUS_UNAVAILABLE
	}
	where := "client " + r.client
	if r.env != "" {
		where += " in " + r.env
	}
	res.Reason = where + ": " + err.Error()
	return res
}

func failed(format string, args ...any) error {
	return &mail.CheckError{Msg: fmt.Sprintf(format, args...)}
}

func unavailable(format string, args ...any) error {
	return &mail.CheckError{Unavailable: true, Msg: fmt.Sprintf(format, args...)}
}

// netFailure classifies a network error as mail's check does: a name that
// does not exist or a certificate that does not verify is the
// configuration's, anything else may be the network's.
func netFailure(what string, err error) error {
	if mail.ConfigurationError(err) {
		return failed("%s: %s", what, transportText(err))
	}
	return unavailable("%s: %s", what, transportText(err))
}

// checkOne is one client's check, bounded by its timeout.
func (k *checker) checkOne(ctx context.Context, t CheckTarget) *checkpb.EgressCheckResult {
	start := time.Now()
	r := &checkRun{client: t.Client, env: k.o.environment}
	spec := wire.Client(t.Service.ParentFile()).GetCheck()
	timeout := DefaultCheckTimeout
	if s := spec.GetTimeout(); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil || d <= 0 || d > MaxCheckTimeout {
			return r.verdict(failed("its check's timeout %q is not a duration of at most %s — regenerate the client", s, MaxCheckTimeout), time.Since(start))
		}
		timeout = d
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	err := k.run(ctx, r, t, spec)
	if err != nil && ctx.Err() != nil {
		var f *mail.CheckError
		if !errors.As(err, &f) || !f.Unavailable {
			err = unavailable("no answer within %s (%v)", timeout, err)
		}
	}
	return r.verdict(err, time.Since(start))
}

func (k *checker) run(ctx context.Context, r *checkRun, t CheckTarget, spec *w17pb.EgressCheck) error {
	if err := wire.CheckClient(wire.Client(t.Service.ParentFile())); err != nil {
		return failed("%v", err)
	}
	v, ok := k.lookup(t.Env)
	if !ok || v == "" {
		r.unconfigured = true
		r.note("not configured: %s is empty in this environment, so every call answers FAILED_PRECONDITION — nothing to check", t.Env)
		return nil
	}
	if IsMail(t.Service) {
		dsn, err := mail.ParseDSN(v)
		if err != nil {
			return failed("%s: %v", t.Env, err)
		}
		r.note("config: %s parses (%s)", t.Env, dsn.String())
		if mode := spec.GetMode(); mode == w17pb.EgressCheckMode_EGRESS_CHECK_MODE_CONFIG {
			r.note("the client's check is configuration only: nothing contacted")
			return nil
		}
		notes, err := mail.Check(ctx, dsn, k.o.mailOptions()...)
		r.notes = append(r.notes, notes...)
		return err
	}
	dsn, err := ParseDSN(v)
	if err != nil {
		return failed("%s: %v", t.Env, err)
	}
	if err := matchesClient(t.Service, dsn); err != nil {
		return failed("%s: %v", t.Env, err)
	}
	r.note("config: %s parses and matches the client (%s)", t.Env, dsn.String())
	mode := spec.GetMode()
	switch {
	case mode == w17pb.EgressCheckMode_EGRESS_CHECK_MODE_CONFIG:
		r.note("the client's check is configuration only: nothing contacted")
		return nil
	case dsn.Dynamic:
		r.note("the destination comes with each call: there is no fixed host to contact, so the configuration is all there is to check")
		return nil
	}
	if err := k.connect(ctx, r, dsn); err != nil {
		return err
	}
	if mode == w17pb.EgressCheckMode_EGRESS_CHECK_MODE_CONNECT {
		return nil
	}
	c := newCaller(t.Client, dsn, k.o.transport, k.o.tls)
	if mode == w17pb.EgressCheckMode_EGRESS_CHECK_MODE_OPERATION {
		if dsn.PerCall || dsn.CertPerCall {
			r.note("the credential comes with each call: the check has none to call %s with, so it stops at the connection", spec.GetOperation())
			return nil
		}
		return k.operation(ctx, r, c, t, spec.GetOperation())
	}
	return k.credential(ctx, r, c)
}

// connect resolves, dials and (https) handshakes with the base URL's host —
// or, through a proxy, dials the proxy, whose the rest then is.
func (k *checker) connect(ctx context.Context, r *checkRun, dsn *DSN) error {
	host, port := dsn.Base.Hostname(), dsn.Base.Port()
	if port == "" {
		port = map[string]string{"https": "443", "http": "80"}[dsn.Base.Scheme]
	}
	var d net.Dialer
	if dsn.Proxy != nil {
		pp := dsn.Proxy.Port()
		if pp == "" {
			pp = map[string]string{"https": "443"}[dsn.Proxy.Scheme]
			if pp == "" {
				pp = "80"
			}
		}
		addr := net.JoinHostPort(dsn.Proxy.Hostname(), pp)
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return netFailure("tcp: connect to the proxy "+addr, err)
		}
		_ = conn.Close()
		r.note("tcp: connected to the proxy %s; resolving %s and its TLS are the proxy's", addr, host)
		return nil
	}
	addrs := []string{host}
	if net.ParseIP(host) == nil {
		var err error
		if addrs, err = lookupHost(ctx, host); err != nil {
			var dnsErr *net.DNSError
			if errors.As(err, &dnsErr) && dnsErr.IsNotFound {
				return failed("dns: %s does not resolve", host)
			}
			return unavailable("dns: %s: %s", host, transportText(err))
		}
		if len(addrs) == 0 {
			return failed("dns: %s resolves to no address", host)
		}
		r.note("dns: %s resolves (%d address%s)", host, len(addrs), plural(len(addrs)))
	}
	// The addresses just resolved, in order, until one answers: the
	// connection is to what the check found, not to a second lookup.
	addr := net.JoinHostPort(host, port)
	var conn net.Conn
	var err error
	for _, a := range addrs {
		if conn, err = d.DialContext(ctx, "tcp", net.JoinHostPort(a, port)); err == nil {
			break
		}
	}
	if err != nil {
		return netFailure("tcp: connect to "+addr, err)
	}
	defer func() { _ = conn.Close() }()
	r.note("tcp: connected to %s", addr)
	if dsn.Base.Scheme != "https" {
		r.note("tls: none — the DSN is http://")
		return nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if k.o.tls != nil {
		cfg = k.o.tls.Clone()
	}
	if cfg.ServerName == "" {
		cfg.ServerName = host
	}
	if dsn.ClientCert != nil {
		cfg = withCertificate(cfg, dsn.ClientCert)
	}
	tc := tls.Client(conn, cfg)
	if err := tc.HandshakeContext(ctx); err != nil {
		return netFailure("tls: handshake with "+addr, err)
	}
	r.note("tls: handshake with %s (%s), certificate valid for %s", addr, tls.VersionName(tc.ConnectionState().Version), host)
	return nil
}

// credential presents the DSN's credential once: HEAD of the base URL, or
// GET where HEAD is not allowed. A refusal (401, 403) fails the check; any
// other answer passes — the vendor did not refuse the credential.
func (k *checker) credential(ctx context.Context, r *checkRun, c *caller) error {
	dsn := c.dsn
	switch {
	case dsn.Auth == AuthNone:
		r.note("auth: the DSN carries no credential — nothing to present")
		return nil
	case dsn.PerCall:
		r.note("auth: the credential comes with each call — none to present")
		return nil
	case dsn.CertPerCall:
		r.note("auth: the TLS client certificate comes with each call — none to present")
		return nil
	case dsn.Auth == AuthAWSSigV4:
		// An AWS endpoint answers a request for no action 403 (or 404)
		// however well it is signed, so a HEAD of the base URL would fail a
		// good key. What the check can prove is that there is one to sign
		// with.
		if err := c.awsCredentials(ctx); err != nil {
			return failed("aws_sigv4: %v", err)
		}
		r.note("aws_sigv4: AWS credentials resolved (%s) — signing for %s in %s; no request sent", c.awsSource(), dsn.Service, dsn.Region)
		return nil
	}
	cv, err := c.resolve(ctx)
	if err != nil {
		return failed("%v", err)
	}
	if c.tokens != nil {
		tok, err := c.tokens.token(ctx, c, cv)
		if err != nil {
			var te tokenTransportError
			if errors.As(err, &te) {
				return unavailable("oauth2: %v", err)
			}
			var se stopError
			if errors.As(err, &se) {
				err = se.err
			}
			return failed("oauth2: the token endpoint refused the client: %s", status.Convert(err).Message())
		}
		cv.token = tok
		r.note("oauth2: the token endpoint issued a token")
	}
	target := *dsn.Base
	if target.Path == "" {
		target.Path = "/"
	}
	if dsn.Auth == AuthAPIKey && dsn.KeyInQuery {
		q := target.Query()
		q.Set(dsn.KeyName, cv.key)
		target.RawQuery = q.Encode()
	}
	where := target.Path
	st, err := k.present(ctx, c, cv, http.MethodHead, target.String())
	method := http.MethodHead
	if err == nil && (st == http.StatusMethodNotAllowed || st == http.StatusNotImplemented) {
		method = http.MethodGet
		st, err = k.present(ctx, c, cv, method, target.String())
	}
	if err != nil {
		return netFailure(method+" "+where, err)
	}
	switch {
	case st == http.StatusUnauthorized || st == http.StatusForbidden:
		return failed("%s %s: HTTP %d — the vendor refused the credential", method, where, st)
	case st == http.StatusTooManyRequests || st >= 500:
		return unavailable("%s %s: HTTP %d", method, where, st)
	}
	r.note("%s %s: HTTP %d — the credential was not refused", method, where, st)
	return nil
}

// present sends one request with the credential and answers its status.
func (k *checker) present(ctx context.Context, c *caller, cv callEnv, method, target string) (int, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set(httpheader.Accept, "application/json")
	c.authorize(req, cv)
	resp, err := cv.http.Do(req)
	if err != nil {
		return 0, err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBody))
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}

// operation calls the client's own check operation with an empty request,
// through the call policy every call has.
func (k *checker) operation(ctx context.Context, r *checkRun, c *caller, t CheckTarget, name string) error {
	md := t.Service.Methods().ByName(protoreflect.Name(name))
	if md == nil {
		return failed("its check names the operation %s, which the client does not have — regenerate the client", name)
	}
	call := wire.Call(md)
	if call == nil {
		return failed("its check's operation %s is not an egress call — regenerate the client", name)
	}
	m := &method{client: t.Client, name: name, call: call}
	in := messageType(md.Input()).New().Interface()
	out := messageType(md.Output()).New().Interface()
	err := c.do(ctx, m, in, out)
	if err == nil {
		r.note("%s: answered — the vendor accepted the credential", name)
		return nil
	}
	st := status.Convert(err)
	reason := ""
	for _, d := range st.Details() {
		if info, ok := d.(*errdetails.ErrorInfo); ok {
			reason = info.GetReason()
		}
	}
	if code, ok := UpstreamStatus(err); ok {
		switch {
		case code == http.StatusUnauthorized || code == http.StatusForbidden:
			return failed("%s: HTTP %d — the vendor refused the credential", name, code)
		case code == http.StatusTooManyRequests || code >= 500:
			return unavailable("%s: HTTP %d", name, code)
		}
		return failed("%s: HTTP %d", name, code)
	}
	switch reason {
	case ReasonUndecodable:
		// A 2xx the response message does not describe: the vendor answered,
		// credential and all; the client's decoding is another matter.
		r.note("%s: answered 2xx, with a body the client does not decode (%s)", name, st.Message())
		return nil
	case ReasonSOAPFault:
		if st.Code() == codes.InvalidArgument {
			return failed("%s: %s", name, st.Message())
		}
		return unavailable("%s: %s", name, st.Message())
	}
	switch st.Code() {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return unavailable("%s: %s", name, st.Message())
	}
	return failed("%s: %s", name, st.Message())
}

func plural(n int) string {
	if n == 1 {
		return ""
	}
	return "es"
}
