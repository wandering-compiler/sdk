package runner

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// RPCCaller drives the RPC surface: native gRPC to the gateway's RPC
// listener. The runner has no generated stubs, so it calls dynamically: the
// codegen bakes the surface's descriptors into the runner (Descriptors), the
// step's JSON input becomes the request message through protojson, and the
// answer comes back as JSON in the shape REST writes (proto field names,
// enums as numbers), so the matchers and captures apply unchanged.
//
// The token goes out as `authorization: Bearer <token>` metadata, a
// credential as the whole `authorization` value, and a step's headers as
// metadata (lower-cased, as gRPC requires). A refusal is a CallError whose
// Code is the status code in the SCREAMING_SNAKE spelling every transport
// uses, with the w17.ErrorDetail entries as Details.
type RPCCaller struct {
	conn  *grpc.ClientConn
	files *protoregistry.Files
}

// NewRPCCaller dials target and reads the baked descriptors, a serialized
// google.protobuf.FileDescriptorSet. Nothing is sent until the first call.
// A bare `host:port` (`localhost:8082`) is plaintext h2c, as the local test
// stack's listener serves it; `grpcs://host:port` dials TLS, verified against
// the system roots, for an rpc port behind a TLS front.
func NewRPCCaller(target string, descriptors []byte) (*RPCCaller, error) {
	return NewRPCCallerWith(target, descriptors, RPCDial{})
}

// RPCDial says how [NewRPCCallerWith] reaches the listener, for a caller
// that addresses it by a public name it must not resolve (a test that maps
// the environment's host names to a local edge). The zero value is
// [NewRPCCaller]'s: the name resolved, a grpcs:// target verified against
// the system roots.
type RPCDial struct {
	// Dial, when set, opens every connection to addr (host:port as the
	// target names it); no name is resolved. The TLS server name stays the
	// target's host.
	Dial func(ctx context.Context, addr string) (net.Conn, error)
	// RootCAs, when set, are what a grpcs:// target's certificate is
	// verified against instead of the system roots.
	RootCAs *x509.CertPool
}

// NewRPCCallerWith is [NewRPCCaller] reaching the listener as d says.
func NewRPCCallerWith(target string, descriptors []byte, d RPCDial) (*RPCCaller, error) {
	set := &descriptorpb.FileDescriptorSet{}
	if err := proto.Unmarshal(descriptors, set); err != nil {
		return nil, fmt.Errorf("rpc: the baked descriptors: %w", err)
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		return nil, fmt.Errorf("rpc: the baked descriptors: %w", err)
	}
	creds := insecure.NewCredentials()
	if rest, ok := strings.CutPrefix(target, "grpcs://"); ok {
		target, creds = rest, credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: d.RootCAs})
	}
	opts := append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, gateDialOptions(target)...)
	dialTarget := target
	if d.Dial != nil {
		// passthrough: the dialer gets the target's host:port, and grpc
		// resolves nothing; the authority (the TLS server name) stays the
		// target's host. A target naming no port gets gRPC's default
		// (443), as the dns resolver would give it.
		if _, _, err := net.SplitHostPort(target); err != nil {
			target = net.JoinHostPort(target, "443")
		}
		opts = append(opts, grpc.WithContextDialer(d.Dial))
		dialTarget = "passthrough:///" + target
	}
	conn, err := grpc.NewClient(dialTarget, opts...)
	if err != nil {
		return nil, fmt.Errorf("rpc: dial %s: %w", target, err)
	}
	return &RPCCaller{conn: conn, files: files}, nil
}

// Close closes the connection.
func (c *RPCCaller) Close() error { return c.conn.Close() }

func (c *RPCCaller) message(name string) (*dynamicpb.Message, error) {
	d, err := c.files.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return nil, fmt.Errorf("rpc: message %s is not in the baked descriptors: %w", name, err)
	}
	md, ok := d.(protoreflect.MessageDescriptor)
	if !ok {
		return nil, fmt.Errorf("rpc: %s is not a message", name)
	}
	return dynamicpb.NewMessage(md), nil
}

var (
	rpcUnmarshal = protojson.UnmarshalOptions{DiscardUnknown: false}
	rpcMarshal   = protojson.MarshalOptions{UseProtoNames: true, UseEnumNumbers: true}
)

// Fire makes one unary call for load: the answer is read off the wire and
// dropped (load measures the outcome and the latency, not the contract), and
// the outcome is the status code — codes.OK on success. A non-nil error is a
// call that could not be made: a request that does not fit, or no status.
func (c *RPCCaller) Fire(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string) (codes.Code, error) {
	req, err := c.message(ep.RPCRequest)
	if err != nil {
		return codes.Unknown, err
	}
	resp, err := c.message(ep.RPCResponse)
	if err != nil {
		return codes.Unknown, err
	}
	if len(input) > 0 {
		raw, err := json.Marshal(input)
		if err != nil {
			return codes.Unknown, err
		}
		if err := rpcUnmarshal.Unmarshal(raw, req); err != nil {
			return codes.Unknown, fmt.Errorf("rpc %s: input does not fit %s: %w", ep.FullMethod, ep.RPCRequest, err)
		}
	}
	md := rpcHeaders(headers)
	// The run's token goes out with every op, as the REST load sends it
	// (LoadCaller's fasthttp path): which caller hits a public method does
	// not depend on the wire under load.
	if token != "" && !ep.CredentialInURL && !ep.Mint {
		md.Set("authorization", "Bearer "+token)
	}
	if len(md) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	err = c.conn.Invoke(ctx, ep.FullMethod, req, resp)
	if err == nil {
		return codes.OK, nil
	}
	if st, ok := status.FromError(err); ok {
		return st.Code(), nil
	}
	return codes.Unavailable, err
}

// rpcHeaders are a step's or an op's static headers as outgoing metadata.
// An Authorization header is never one of them — the REST caller drops it
// too: a step that means to replace the credential says so with
// `credential:`, which is the difference between an override and an
// accident.
func rpcHeaders(headers map[string]string) metadata.MD {
	md := metadata.MD{}
	for k, v := range headers {
		if strings.EqualFold(k, "Authorization") {
			continue
		}
		md.Append(k, v)
	}
	return md
}

// Call makes one unary call.
func (c *RPCCaller) Call(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string, files []FilePart) (map[string]any, error) {
	op := "rpc " + ep.FullMethod
	if len(files) > 0 {
		return nil, fmt.Errorf("%s: files: is multipart, which the RPC surface does not speak — send the bytes as a field", op)
	}
	if ep.Stream {
		return nil, fmt.Errorf("%s: a streaming method; the runner drives unary RPC calls only", op)
	}
	req, err := c.message(ep.RPCRequest)
	if err != nil {
		return nil, err
	}
	resp, err := c.message(ep.RPCResponse)
	if err != nil {
		return nil, err
	}
	if len(input) > 0 {
		raw, err := json.Marshal(input)
		if err != nil {
			return nil, fmt.Errorf("%s: input: %w", op, err)
		}
		if err := rpcUnmarshal.Unmarshal(raw, req); err != nil {
			return nil, fmt.Errorf("%s: input does not fit %s: %w", op, ep.RPCRequest, err)
		}
	}
	md := rpcHeaders(headers)
	switch {
	case credential != "":
		md.Set("authorization", credential)
	case token != "" && ep.AuthRequired && !ep.CredentialInURL && !ep.Mint:
		md.Set("authorization", "Bearer "+token)
	}
	if len(md) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	if err := c.conn.Invoke(ctx, ep.FullMethod, req, resp); err != nil {
		return nil, rpcCallError(op, err)
	}
	out, err := rpcMarshal.Marshal(resp)
	if err != nil {
		return nil, fmt.Errorf("%s: answer: %w", op, err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(out, &m); err != nil {
		return nil, fmt.Errorf("%s: answer: %w", op, err)
	}
	return m, nil
}

// OpenStream opens a streaming method of the RPC surface (server, client
// or bidi streaming), sends input as its one request message, half-closes
// and reads the first answer: the first message, or the status the stream
// ended with. It is the transport of a probe that asks whether a stream is
// admitted at all — the credential and permission checks run before the
// first message — and drives no conversation. io.EOF before any message
// is a stream that ended OK with nothing to say (nil, nil).
func (c *RPCCaller) OpenStream(ctx context.Context, ep Endpoint, input map[string]any, token string, headers map[string]string, credential string) (map[string]any, error) {
	op := "rpc stream " + ep.FullMethod
	req, err := c.message(ep.RPCRequest)
	if err != nil {
		return nil, err
	}
	resp, err := c.message(ep.RPCResponse)
	if err != nil {
		return nil, err
	}
	if len(input) > 0 {
		raw, err := json.Marshal(input)
		if err != nil {
			return nil, fmt.Errorf("%s: input: %w", op, err)
		}
		if err := rpcUnmarshal.Unmarshal(raw, req); err != nil {
			return nil, fmt.Errorf("%s: input does not fit %s: %w", op, ep.RPCRequest, err)
		}
	}
	md := rpcHeaders(headers)
	switch {
	case credential != "":
		md.Set("authorization", credential)
	case token != "" && ep.AuthRequired && !ep.CredentialInURL && !ep.Mint:
		md.Set("authorization", "Bearer "+token)
	}
	if len(md) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cs, err := c.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, ep.FullMethod)
	if err != nil {
		return nil, rpcCallError(op, err)
	}
	if err := cs.SendMsg(req); err != nil && !errors.Is(err, io.EOF) {
		return nil, rpcCallError(op, err)
	}
	if err := cs.CloseSend(); err != nil {
		return nil, rpcCallError(op, err)
	}
	if err := cs.RecvMsg(resp); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, rpcCallError(op, err)
	}
	out, err := rpcMarshal.Marshal(resp)
	if err != nil {
		return nil, fmt.Errorf("%s: answer: %w", op, err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(out, &m); err != nil {
		return nil, fmt.Errorf("%s: answer: %w", op, err)
	}
	return m, nil
}

// HeldStream is a stream [RPCCaller.HoldStream] opened and keeps open.
type HeldStream struct {
	// Header and Trailer are the metadata the server sent (the trailer only
	// once the stream ended): a refusal's DPoP challenge rides there.
	// Plain maps (lower-case keys), so a caller needs no gRPC import.
	Header, Trailer map[string][]string
	// Ended: the server ended the stream (OK) before the caller closed it.
	Ended  bool
	cancel context.CancelFunc
	gone   chan struct{}
}

// Close ends a held stream; a nil one, or a second call, does nothing.
func (h *HeldStream) Close() {
	if h != nil && h.cancel != nil {
		h.cancel()
	}
}

// Gone reports whether the stream is no longer open: the server ended it
// (or it failed) before Close.
func (h *HeldStream) Gone() bool {
	if h == nil || h.Ended {
		return true
	}
	if h.gone == nil {
		return true // never admitted open
	}
	select {
	case <-h.gone:
		return true
	default:
		return false
	}
}

// HoldStream opens a streaming method of the RPC surface as [RPCCaller.OpenStream]
// does — input as its one request message, half-closed, the first answer
// awaited — but leaves the stream OPEN when it is admitted: the caller
// closes it. A probe of how many streams one client may hold at once needs
// them held. md is sent as the call's metadata as it is (the credential and
// any proof included). The error is the refusal (a [CallError]); the held
// stream is returned with it, for the metadata the refusal carried.
func (c *RPCCaller) HoldStream(ctx context.Context, ep Endpoint, input map[string]any, md map[string][]string) (*HeldStream, error) {
	op := "rpc stream " + ep.FullMethod
	req, err := c.message(ep.RPCRequest)
	if err != nil {
		return nil, err
	}
	resp, err := c.message(ep.RPCResponse)
	if err != nil {
		return nil, err
	}
	if len(input) > 0 {
		raw, err := json.Marshal(input)
		if err != nil {
			return nil, fmt.Errorf("%s: input: %w", op, err)
		}
		if err := rpcUnmarshal.Unmarshal(raw, req); err != nil {
			return nil, fmt.Errorf("%s: input does not fit %s: %w", op, ep.RPCRequest, err)
		}
	}
	if len(md) > 0 {
		ctx = metadata.NewOutgoingContext(ctx, md)
	}
	ctx, cancel := context.WithCancel(ctx)
	h := &HeldStream{cancel: cancel}
	cs, err := c.conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, ep.FullMethod)
	if err != nil {
		cancel()
		return h, rpcCallError(op, err)
	}
	if err := cs.SendMsg(req); err != nil && !errors.Is(err, io.EOF) {
		h.Trailer = cs.Trailer()
		cancel()
		return h, rpcCallError(op, err)
	}
	if err := cs.CloseSend(); err != nil {
		cancel()
		return h, rpcCallError(op, err)
	}
	err = cs.RecvMsg(resp)
	h.Header, _ = cs.Header()
	switch {
	case err == nil:
		// Drained in the background, so a server that ends the stream on its
		// own is seen (Gone) — a stream that is no longer open holds no slot.
		h.gone = make(chan struct{})
		go func() {
			defer close(h.gone)
			for cs.RecvMsg(resp) == nil {
			}
		}()
		return h, nil
	case errors.Is(err, io.EOF):
		h.Ended, h.Trailer = true, cs.Trailer()
		return h, nil
	default:
		h.Trailer = cs.Trailer()
		cancel()
		return h, rpcCallError(op, err)
	}
}

// rpcCallError is a status as the CallError every transport answers with;
// an error that is no status (the listener unreachable) stays a transport
// failure.
func rpcCallError(op string, err error) error {
	st, ok := status.FromError(err)
	if !ok {
		return fmt.Errorf("%s: %w", op, err)
	}
	e := &CallError{Op: op, Code: screamingSnake(st.Code().String()), Message: st.Message(), Raw: truncate([]byte(st.Message()), 512)}
	for _, d := range st.Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok {
			e.Details = append(e.Details, CallErrorDetail{Field: ed.GetField(), Code: ed.GetCode(), Message: ed.GetMessage()})
		}
	}
	return e
}

var _ Caller = (*RPCCaller)(nil)
