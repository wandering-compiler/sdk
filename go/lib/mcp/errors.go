package mcp

import (
	"context"
	"strings"

	"github.com/mark3labs/mcp-go/mcp"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/wandering-compiler/sdk/go/core/observx/obscore"
	"github.com/wandering-compiler/sdk/go/lib/restgw"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// Tool errors follow the same two-audience rule as the REST gateway.
//
// mcp-go turns a handler error into a JSON-RPC error whose message is
// err.Error(), verbatim. A backend status message is written for an operator
// (it carries the `<Service>.<Method>` prefix, constraint and table names, and
// whatever prose a handler put there), so it must never be that string. The
// operator's copy goes to observability; the client gets a gRPC status built
// from the code, the catalog sentence (or the backend's request-level detail)
// and the field details — the same parts restgw.ClientError gives the REST
// envelope. The error text keeps the `rpc error: code = X desc = Y` shape, so
// clients that branch on the code keep working, and Y is the same sentence a
// REST client reads for the same failure.

// publicError maps an error from the backend (or from the auth backend) to
// the status a client may see, reporting the original.
func publicError(ctx context.Context, err error) error {
	c, msg, details := restgw.ClientError(ctx, err)
	// Classified like every other surface: a refusal the backend decided is
	// the caller's outcome, not a server fault.
	report(ctx, c, err)
	st := status.New(c, msg)
	if len(details) > 0 {
		pb := make([]*w17pb.ErrorDetail, 0, len(details))
		for _, d := range details {
			pb = append(pb, &w17pb.ErrorDetail{Field: d.Field, Code: d.Code, Message: d.Message, Msgid: d.Msgid, Params: d.Params})
		}
		if withDetails, derr := withErrorDetails(st, pb); derr == nil {
			st = withDetails
		}
	}
	return st.Err()
}

func withErrorDetails(st *status.Status, details []*w17pb.ErrorDetail) (*status.Status, error) {
	out := st
	for _, d := range details {
		var err error
		if out, err = out.WithDetails(d); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// refusal is a failure the proxy decided itself (permission gate, argument
// decode, response encode). operator is the developer's description; it
// reaches observability only, and the client gets the code's catalog
// sentence.
func refusal(ctx context.Context, c codes.Code, operator error) error {
	report(ctx, c, operator)
	return status.Error(c, restgw.ClientSentence(ctx, c))
}

// report sends the operator's copy down the channel its code belongs on:
// server faults are exceptions, everything else is an expected outcome of a
// request and goes to the non-exception channel.
func report(ctx context.Context, c codes.Code, err error) {
	if restgw.IsServerFault(c) {
		if obscore.AlreadyReported(err) {
			return // reported by the tier that failed, with its cause
		}
		obscore.ReportError(ctx, err)
		return
	}
	obscore.ReportRefusal(ctx, err)
}

// toolErrorResult is how a failed tool call reaches the client: a tool
// result with isError, whose text is the code, the client sentence and the
// field details — what the model reads and can act on. A JSON-RPC error
// (-32603 with `rpc error: code = …`) is the protocol's way of saying the
// call itself was malformed, and a client shows it as a broken server. err
// is already the public status (CallUnary's errors are built by publicError
// and refusal); anything else is reduced to its code's sentence.
func toolErrorResult(ctx context.Context, err error) *mcp.CallToolResult {
	st, ok := status.FromError(err)
	if !ok {
		st = status.New(codes.Internal, "")
	}
	if st.Message() == "" {
		// A status with no sentence (a recovered panic, an error that is
		// not a status) gets its code's catalog sentence, in the caller's
		// language — never an English literal.
		st = status.New(st.Code(), restgw.ClientSentence(withLanguage(ctx, requestLanguageFromHeaders(HTTPHeadersFromContext(ctx))), st.Code()))
	}
	var b strings.Builder
	b.WriteString(st.Code().String())
	if msg := st.Message(); msg != "" {
		b.WriteString(": ")
		b.WriteString(msg)
	}
	for _, d := range st.Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok {
			b.WriteString("\n- ")
			if ed.GetField() != "" {
				b.WriteString(ed.GetField())
				b.WriteString(": ")
			}
			if ed.GetCode() != "" {
				b.WriteString(ed.GetCode())
				if ed.GetMessage() != "" {
					b.WriteString(" — ")
				}
			}
			b.WriteString(ed.GetMessage())
		}
	}
	return mcp.NewToolResultError(b.String())
}
