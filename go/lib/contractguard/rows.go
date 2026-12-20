package contractguard

import (
	"context"
	"database/sql"
	"errors"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/structpb"

	grpcerrgen "github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
	distxpb "github.com/wandering-compiler/sdk/go/pb/common/distx"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// RowsServiceName is the gRPC service a storage bundle registers when a
// business method of its domain declares `(w17.contract).row`. It is served
// on the storage tier's internal listener — the one its business tier and
// gateway dial — and on no public surface: no gateway routes it.
const RowsServiceName = "w17.ContractRows"

// checkMethod is the full method name of [RowsServer.Check].
const checkMethod = "/" + RowsServiceName + "/Check"

// The request's fields. The request is a google.protobuf.Struct so the
// service needs no generated message of its own.
const (
	fieldMethod = "method"
	fieldKey    = "key"
)

// RowsServer is the storage side: Check answers whether the row a contracted
// business method acts on is in the caller's scope, in a source state of one
// of the method's transitions, and admits the caller under that
// transition's actor rules — or the refusal that says which of those failed.
type RowsServer interface {
	Check(ctx context.Context, req *structpb.Struct) (*emptypb.Empty, error)
}

// RegisterW17ContractRowsServer registers srv on reg (a *grpc.Server or a
// composed binary's in-process registrar).
func RegisterW17ContractRowsServer(reg grpc.ServiceRegistrar, srv RowsServer) {
	reg.RegisterService(&rowsServiceDesc, srv)
}

var rowsServiceDesc = grpc.ServiceDesc{
	ServiceName: RowsServiceName,
	HandlerType: (*RowsServer)(nil),
	Methods: []grpc.MethodDesc{{
		MethodName: "Check",
		Handler:    checkHandler,
	}},
	Streams:  []grpc.StreamDesc{},
	Metadata: "w17/contractguard",
}

func checkHandler(srv any, ctx context.Context, dec func(any) error, interceptor grpc.UnaryServerInterceptor) (any, error) {
	in := new(structpb.Struct)
	if err := dec(in); err != nil {
		return nil, err
	}
	if interceptor == nil {
		return srv.(RowsServer).Check(ctx, in)
	}
	info := &grpc.UnaryServerInfo{Server: srv, FullMethod: checkMethod}
	return interceptor(ctx, in, info, func(ctx context.Context, req any) (any, error) {
		return srv.(RowsServer).Check(ctx, req.(*structpb.Struct))
	})
}

// Rows is the business side: the client of the storage tier's
// `w17.ContractRows`.
type Rows interface {
	// Check asks the storage tier about the row of the business method
	// `method` (its full gRPC name) whose key is `key`. nil admits the call;
	// any other answer is the refusal to return as is. ctx carries the
	// caller's principal and data scopes as outgoing metadata — the
	// generated inter-tier dial relays them (principal.ForwardToOutgoing) —
	// and, under lock_row, the distributed transaction's routing.
	Check(ctx context.Context, method, key string) error
}

// NewRows returns the client over the connection conn returns: the same
// connection the business tier's generated storage clients use (the same
// pool and dial options, or the same in-process conn), so the call carries
// what theirs carry. A conn that cannot be had refuses the call
// (UNAVAILABLE): the body never runs unchecked.
func NewRows(conn func() (grpc.ClientConnInterface, error)) Rows { return &rowsClient{conn: conn} }

type rowsClient struct {
	conn func() (grpc.ClientConnInterface, error)
}

func (c *rowsClient) Check(ctx context.Context, method, key string) error {
	cc, err := c.conn()
	if err != nil {
		return status.Errorf(codes.Unavailable, "%s: the storage tier's row check: %v", method, err)
	}
	req := &structpb.Struct{Fields: map[string]*structpb.Value{
		fieldMethod: structpb.NewStringValue(method),
		fieldKey:    structpb.NewStringValue(key),
	}}
	return cc.Invoke(ctx, checkMethod, req, new(emptypb.Empty))
}

// Deps is what a generated wrapper checks through, handed to it by the
// bundle's registry: the storage tier's row check and the distributed
// transaction client lock_row opens its transaction with. A zero Deps (a
// ClientSet the bundle did not build) refuses every method that needs one
// rather than running it unchecked.
type Deps struct {
	Rows Rows
	Tx   distxpb.W17DistributedTransactionClient
}

// Check is Rows.Check, refusing when the bundle wired no row check.
func (d Deps) Check(ctx context.Context, method, key string) error {
	if d.Rows == nil {
		return Unavailable(method)
	}
	return d.Rows.Check(ctx, method, key)
}

// Unavailable is what a wrapper whose storage tier it cannot ask answers: a
// ClientSet the bundle did not build (a test's) carries no connection for
// the check, and a contracted method is then refused rather than run
// unchecked.
func Unavailable(method string) error {
	return status.Errorf(codes.Internal, "%s: the security contract's row check is not wired (no storage connection)", method)
}

// KeyKind is how a row's primary key is bound.
type KeyKind int

const (
	// KeyString binds the key as it is.
	KeyString KeyKind = iota
	// KeyInt binds the key as a base-10 int64; a key that is not one is no
	// row (NOT_FOUND), never a coerced number.
	KeyInt
	// KeyUUID binds the key when it is a UUID (36-character canonical form
	// or 32 hex digits, either case); anything else is no row (NOT_FOUND)
	// rather than a database error.
	KeyUUID
)

// Arg is one bound parameter of a [Row]'s query, in placeholder order.
type Arg struct {
	// Scope names the data scope whose caller value binds here; empty = the
	// row's key.
	Scope string
	// Owner marks an OWNER-axis scope, lifted (bound NULL) under an
	// organization range exactly as the model's generated reads lift it.
	Owner bool
}

// KeyArg binds the row's key.
func KeyArg() Arg { return Arg{} }

// ScopeArg binds the caller's value of an organization-axis scope.
func ScopeArg(name string) Arg { return Arg{Scope: name} }

// OwnerArg binds the caller's value of an owner-axis scope (NULL when the
// request's range lifts the owner axis).
func OwnerArg(name string) Arg { return Arg{Scope: name, Owner: true} }

// Actor is one actor column the query selects after the state.
type Actor struct {
	// FoldCase compares the caller's id case-insensitively: a UUID column,
	// whose text the database may spell in either case.
	FoldCase bool
}

// Transition is one transition the method performs, as the check needs it.
type Transition struct {
	// From are the source states, spelled as the state column stores them
	// (the enum value name for a string carrier, the number otherwise).
	From []string
	// DistinctFrom / SameAs index Row.Actors; -1 for none.
	DistinctFrom int
	SameAs       int
}

// Querier is what a [Row] reads through: a *sql.DB or an adopted *sql.Tx.
type Querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Row is the check of one contracted business method.
type Row struct {
	// Method is the business method's full gRPC name ("/pkg.Svc/Method").
	Method string
	// Connection is the model's connection name: the one a caller's
	// distributed transaction is adopted on.
	Connection string
	// DB is the connection's pool.
	DB Querier
	// Dialect classifies database errors.
	Dialect grpcerrgen.Dialect
	// Query selects the state then the actor columns (or a constant, for a
	// method that checks the row's existence only) of the row whose key and
	// scopes the Args bind. LockQuery is Query with the dialect's row lock
	// ("" on a dialect without one: Query is then used).
	Query     string
	LockQuery string
	// Lock: the method declares lock_row. The read must ride the caller's
	// transaction (the wrapper's), and it locks the row.
	Lock bool
	Key  KeyKind
	Args []Arg
	// Actors are the columns selected after the state, in order.
	Actors []Actor
	// Transitions are the method's transitions; empty = an existence check
	// (the query selects one constant column).
	Transitions []Transition
}

// NewRowsServer serves Check over rows. reg is the storage bundle's
// distributed-transaction registry, which a lock_row read is adopted from.
func NewRowsServer(reg txregistry.Registry, rows ...Row) RowsServer {
	s := &rowsServer{reg: reg, rows: map[string]*Row{}}
	for i := range rows {
		s.rows[rows[i].Method] = &rows[i]
	}
	return s
}

type rowsServer struct {
	reg  txregistry.Registry
	rows map[string]*Row
}

func (s *rowsServer) Check(ctx context.Context, in *structpb.Struct) (*emptypb.Empty, error) {
	method := in.GetFields()[fieldMethod].GetStringValue()
	row, ok := s.rows[method]
	if !ok {
		// Only generated wrappers call this, with the methods generated
		// beside it: an unknown name is a mismatched deploy, not a caller.
		return nil, status.Errorf(codes.InvalidArgument, "contract rows: %q is no contracted business method of this domain", method)
	}
	if err := s.check(ctx, row, in.GetFields()[fieldKey].GetStringValue()); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *rowsServer) check(ctx context.Context, row *Row, rawKey string) error {
	key, ok := bindKey(row.Key, rawKey)
	if !ok {
		return NotFound(ctx, row.Method, row.Dialect)
	}
	args, err := bindArgs(ctx, row.Args, key)
	if err != nil {
		return err
	}
	var conn Querier = row.DB
	query := row.Query
	tx, adopted, release, aerr := txregistry.AdoptTx(ctx, s.reg, row.Connection)
	if aerr != nil {
		return status.Errorf(codes.InvalidArgument, "tx adoption: %v", aerr)
	}
	defer release()
	if adopted {
		conn = tx
	}
	if row.Lock {
		// lock_row: the check and the body's write are atomic only inside
		// the wrapper's transaction. A read outside one locks nothing, so
		// it is refused rather than answered as if it had.
		if !adopted {
			return status.Errorf(codes.Internal, "%s: lock_row read outside the wrapper's transaction", row.Method)
		}
		if row.LockQuery != "" {
			query = row.LockQuery
		}
	}
	n := 1 + len(row.Actors)
	if len(row.Transitions) == 0 {
		n = 1
	}
	cols := make([]sql.NullString, n)
	dest := make([]any, n)
	for i := range cols {
		dest[i] = &cols[i]
	}
	if err := conn.QueryRowContext(ctx, query, args...).Scan(dest...); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return NotFound(ctx, row.Method, row.Dialect)
		}
		return grpcerrgen.Wrap(ctx, row.Method, err, nil, row.Dialect)
	}
	if len(row.Transitions) == 0 {
		return nil
	}
	return evaluate(ctx, row, cols)
}

// evaluate applies the state and actor rules to the scanned row. A
// transition applies when the row's state is one of its sources; none
// applying is TRANSITION_NOT_ALLOWED. Of the applying ones, the call is
// admitted when any one admits the caller — the body decides which it
// makes, and the storage handler holds that one to its own rules — and
// otherwise refused with the first one's refusal.
func evaluate(ctx context.Context, row *Row, cols []sql.NullString) error {
	state := cols[0]
	var first error
	applies := false
	for _, t := range row.Transitions {
		if !state.Valid || !slices.Contains(t.From, state.String) {
			continue
		}
		applies = true
		err := actorRules(ctx, row, t, cols[1:])
		if err == nil {
			return nil
		}
		if first == nil {
			first = err
		}
	}
	if !applies {
		return TransitionNotAllowed(ctx, row.Method)
	}
	return first
}

// actorRules checks t's distinct_from and same_as against the caller. An
// earlier actor that is not recorded (NULL) fails both closed, and so does a
// call with no verified user.
func actorRules(ctx context.Context, row *Row, t Transition, actors []sql.NullString) error {
	if t.DistinctFrom < 0 && t.SameAs < 0 {
		return nil
	}
	caller := principal.CallerUserID(ctx)
	if i := t.DistinctFrom; i >= 0 {
		if caller == "" || i >= len(actors) || !actors[i].Valid || actors[i].String == "" ||
			sameID(row.Actors[i], actors[i].String, caller) {
			return DifferentActorRequired(ctx, row.Method)
		}
	}
	if i := t.SameAs; i >= 0 {
		if caller == "" || i >= len(actors) || !actors[i].Valid || actors[i].String == "" ||
			!sameID(row.Actors[i], actors[i].String, caller) {
			return SameActorRequired(ctx, row.Method)
		}
	}
	return nil
}

func sameID(a Actor, stored, caller string) bool {
	if a.FoldCase {
		return strings.EqualFold(stored, caller)
	}
	return stored == caller
}

// bindKey converts the wire key to what the key column compares with; false
// when no row can have it.
func bindKey(kind KeyKind, raw string) (any, bool) {
	if raw == "" || !utf8.ValidString(raw) {
		return nil, false
	}
	switch kind {
	case KeyInt:
		n, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return nil, false
		}
		return n, true
	case KeyUUID:
		if !isUUID(raw) {
			return nil, false
		}
		return raw, true
	}
	for _, r := range raw {
		if r == 0 {
			return nil, false
		}
	}
	return raw, true
}

func isUUID(s string) bool {
	switch len(s) {
	case 32:
		return allHex(s)
	case 36:
		if s[8] != '-' || s[13] != '-' || s[18] != '-' || s[23] != '-' {
			return false
		}
		return allHex(s[0:8] + s[9:13] + s[14:18] + s[19:23] + s[24:])
	}
	return false
}

func allHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !(c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F') {
			return false
		}
	}
	return true
}

// bindArgs resolves the query's arguments against the caller's metadata,
// the way the model's generated reads bind them: an organization-axis scope
// is required exactly once and non-empty (refused as missing, as the
// storage guard refuses it); an owner-axis one is lifted (NULL) under an
// organization range and required otherwise.
func bindArgs(ctx context.Context, args []Arg, key any) ([]any, error) {
	md := callmeta.Incoming(ctx)
	lifted := false
	switch md.DataScopeRange() {
	case principal.DataScopeOrg, principal.DataScopeAll:
		lifted = true
	}
	out := make([]any, 0, len(args))
	for _, a := range args {
		if a.Scope == "" {
			out = append(out, key)
			continue
		}
		if a.Owner && lifted {
			out = append(out, nil)
			continue
		}
		v, n := md.Scope(a.Scope)
		if n != 1 || v == "" {
			return nil, MissingScope(a.Scope)
		}
		out = append(out, v)
	}
	return out, nil
}
