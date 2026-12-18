package paging

import (
	"context"
	"encoding/base64"
	"strconv"

	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	"google.golang.org/protobuf/proto"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/internal/mdview"
)

// BoundariesMDKey is the gRPC metadata key the gateway uses
// to forward cursor-decoded paging boundaries to the storage
// service. Lowercase per gRPC convention (canonical mixed-case
// is normalised by the grpc-go runtime).
//
// The header value is `base64.RawURLEncoding(MarshalledBoundaryList)`
// — a small proto envelope carrying the boundary value list
// + direction.
const BoundariesMDKey = "x-w17-paging-boundaries"

// LimitMDKey is the gRPC metadata key the gateway uses to
// forward the gateway-clamped page-size value to storage.
// The header value is the limit as a base-10 ASCII integer
// (no padding). Storage's emitted SQL uses it as the LIMIT
// argument via the `__paging_limit` scope param.
//
// Absent header → storage applies the endpoint's default limit, baked
// into the generated query. A present header is clamped to [MaxLimit]
// on the storage side ([LimitFromIncomingMD]), so no header value makes
// a page unbounded.
const LimitMDKey = "x-w17-paging-limit"

// TotalMDKey carries the cached row count from a resumed
// cursor. When the gateway decodes
// a non-empty ?cursor=, it threads the cursor's `total` field
// to storage via this header; the storage handler then sets
// `resp.Paging.Total = <header>` and SKIPS the COUNT(*) query
// it would otherwise run for first-page requests.
//
// Absent header (first page, no cursor) → storage runs
// COUNT(*) over the filter as before. COUNT runs once per
// pagination session and is cached in the cursor, not on
// every page.
const TotalMDKey = "x-w17-paging-total"

// boundaryListEnvelope is the wire shape of the metadata
// header value. Reuses w17pb types (KeysetValue, Direction)
// rather than introducing a third proto file just for this
// internal envelope.
//
// Since we want to evolve this independently of PageCursor
// (which carries the request bytes + total + schema_version
// alongside boundaries), we serialise as a discrete proto
// using a tiny manual struct → bytes mapping.
//
// In practice we marshal a PageCursor with empty Request +
// total + schema_version, populated only Direction +
// Boundaries fields. Receivers MUST ignore the empty fields
// because the value is purely a boundary carrier here.

// EncodeBoundariesMD returns the base64-url-safe value the
// gateway sets under `BoundariesMDKey` in its outgoing gRPC
// metadata. `nil` boundaries → empty string (caller should
// skip the metadata.AppendToOutgoingContext call entirely in
// that case).
func EncodeBoundariesMD(boundaries []*w17pb.KeysetValue, direction w17pb.Direction) (string, error) {
	if len(boundaries) == 0 {
		return "", nil
	}
	env := &w17pb.PageCursor{
		Boundaries: boundaries,
		Direction:  direction,
	}
	b, err := proto.Marshal(env)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// DecodeBoundariesMD reverses EncodeBoundariesMD. Returns
// `(nil, false)` when the value is empty or malformed —
// callers treat both as "no boundaries this request".
func DecodeBoundariesMD(value string) (*Boundaries, bool) {
	if value == "" {
		return nil, false
	}
	raw, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return nil, false
	}
	env := &w17pb.PageCursor{}
	if err := proto.Unmarshal(raw, env); err != nil {
		return nil, false
	}
	if len(env.GetBoundaries()) == 0 {
		return nil, false
	}
	// Every boundary must carry a set oneof. A crafted metadata header
	// whose KeysetValue oneof is empty (valid proto wire) would otherwise
	// reach ScalarOf in emitted storage code and panic. The client-facing
	// cursor path guards this in DecodeCursor; mirror it here for the
	// separate gateway→storage metadata-boundary decoder. Treat as
	// malformed → "no boundaries this request" per this decoder's contract.
	for _, b := range env.GetBoundaries() {
		if b.GetValue() == nil {
			return nil, false
		}
	}
	return &Boundaries{Values: env.GetBoundaries(), Direction: env.GetDirection()}, true
}

// BoundariesFromIncomingMD pulls boundaries out of the
// incoming gRPC metadata attached to `ctx`. Returns
// `(nil, false)` when the metadata header is absent or
// malformed.
//
// Used as a fallback inside FromContext when no context-value
// boundaries are set — production callers (the REST gateway)
// thread boundaries via metadata; tests + direct in-process
// callers may use WithBoundaries + ctx values instead. Both
// paths converge at FromContext.
func BoundariesFromIncomingMD(ctx context.Context) (*Boundaries, bool) {
	v, n := mdview.Get(ctx, BoundariesMDKey)
	if n == 0 {
		return nil, false
	}
	return DecodeBoundariesMD(v)
}

// EncodeLimitMD renders the gateway-clamped limit as the
// metadata header value (base-10 ASCII int). Zero → empty
// (caller skips the header).
func EncodeLimitMD(limit uint32) string {
	if limit == 0 {
		return ""
	}
	return strconv.FormatUint(uint64(limit), 10)
}

// LimitFromIncomingMD reads the gateway-clamped page size
// from incoming gRPC metadata. Returns `(0, false)` when the
// header is absent, malformed or zero — storage's emitted query
// then falls back to its baked default.
//
// A present value is clamped to [MaxLimit]. Storage used to take the
// header as given, and the header is only as trustworthy as whoever
// reached the storage port: a direct gRPC caller, or a gateway endpoint
// declared without a max_limit, could ask for any page size, and the
// emitted LIMIT carried it. The gateway's own clamp still applies first
// ([ClampLimit]); this is the ceiling that holds when it did not run.
func LimitFromIncomingMD(ctx context.Context) (uint32, bool) {
	v, cnt := mdview.Get(ctx, LimitMDKey)
	if cnt == 0 {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil || n == 0 {
		return 0, false
	}
	if n > MaxLimit {
		n = MaxLimit
	}
	return uint32(n), true
}

// EncodeTotalMD renders the cached total as the metadata
// header value (base-10 ASCII uint64). Zero → empty string
// (caller skips the header — zero total is the "no cached
// value" sentinel, distinct from "filter has zero matches"
// which the cursor would not have been emitted for in the
// first place).
func EncodeTotalMD(total uint64) string {
	if total == 0 {
		return ""
	}
	return strconv.FormatUint(total, 10)
}

// TotalFromIncomingMD reads the cached total from incoming
// gRPC metadata. Returns `(0, false)` when the header is
// absent or malformed — storage then runs the COUNT(*) query
// on every page.
func TotalFromIncomingMD(ctx context.Context) (uint64, bool) {
	v, cnt := mdview.Get(ctx, TotalMDKey)
	if cnt == 0 {
		return 0, false
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

// WithLimit is ctx asking the storage calls it makes for pages of limit
// rows (x-w17-paging-limit on the outgoing side, replacing any): for a
// tier that reads a list whole (storage clamps it to MaxLimit).
func WithLimit(ctx context.Context, limit uint32) context.Context {
	return callmeta.WithOutgoing(ctx, callmeta.Outgoing(ctx).Edit().Set(callmeta.PagingLimit, EncodeLimitMD(limit)).Meta())
}

// WithResume is ctx asking the storage calls it makes for the page after
// boundaries (a previous page's x-w17-paging-next, as EncodeBoundariesMD
// wrote it) with the total that page reported (x-w17-paging-total), each
// replacing any; "" leaves that one out. For a tier that walks a list page
// by page (the generated CLI listing every organization).
func WithResume(ctx context.Context, boundaries, total string) context.Context {
	b := callmeta.Outgoing(ctx).Edit()
	if boundaries != "" {
		b.Set(callmeta.PagingBoundaries, boundaries)
	} else {
		b.Set(callmeta.PagingBoundaries)
	}
	if total != "" {
		b.Set(callmeta.PagingTotal, total)
	} else {
		b.Set(callmeta.PagingTotal)
	}
	return callmeta.WithOutgoing(ctx, b.Meta())
}
