package contractguard_test

import (
	"context"
	"database/sql"
	"encoding/base64"
	"net"
	"path/filepath"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite"

	grpcerrgen "github.com/wandering-compiler/sdk/go/core/grpcerr/gen"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	"github.com/wandering-compiler/sdk/go/lib/contractguard"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

const (
	approve  = "/app.ExpenseService/Approve"
	withdraw = "/app.ExpenseService/Withdraw"
	locked   = "/app.ExpenseService/ApproveLocked"
	exists   = "/app.ExpenseService/Touch"
	either   = "/app.ExpenseService/Decide"
)

// envelope is the gateway-stamped `x-w17-user` value naming user (field 2).
func envelope(user string) string {
	env := protowire.AppendTag(nil, 2, protowire.BytesType)
	env = protowire.AppendString(env, user)
	return base64.StdEncoding.EncodeToString(env)
}

type harness struct {
	db   *sql.DB
	reg  *txregistry.Memory
	rows contractguard.Rows
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	db, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "rows.sqlite"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, q := range []string{
		`CREATE TABLE expenses (id INTEGER PRIMARY KEY, org_id TEXT NOT NULL, state TEXT NOT NULL, submitted_by TEXT)`,
		`INSERT INTO expenses (id, org_id, state, submitted_by) VALUES (1, 'org-a', 'SUBMITTED', 'alice')`,
		`INSERT INTO expenses (id, org_id, state, submitted_by) VALUES (2, 'org-b', 'SUBMITTED', 'carol')`,
		`INSERT INTO expenses (id, org_id, state, submitted_by) VALUES (3, 'org-a', 'APPROVED', 'alice')`,
		`INSERT INTO expenses (id, org_id, state, submitted_by) VALUES (4, 'org-a', 'SUBMITTED', NULL)`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	reg := txregistry.NewMemory(map[string]*sql.DB{"main": db})
	query := `SELECT state, submitted_by FROM expenses WHERE id = ? AND org_id = ?`
	args := []contractguard.Arg{contractguard.KeyArg(), contractguard.ScopeArg("org_id")}
	base := contractguard.Row{
		Connection: "main", DB: db, Dialect: grpcerrgen.DialectSQLite,
		Query: query, Key: contractguard.KeyInt, Args: args,
		Actors: []contractguard.Actor{{}},
	}
	approveRow := base
	approveRow.Method = approve
	approveRow.Transitions = []contractguard.Transition{{From: []string{"SUBMITTED"}, DistinctFrom: 0, SameAs: -1}}
	withdrawRow := base
	withdrawRow.Method = withdraw
	withdrawRow.Transitions = []contractguard.Transition{{From: []string{"SUBMITTED"}, DistinctFrom: -1, SameAs: 0}}
	lockedRow := approveRow
	lockedRow.Method = locked
	lockedRow.Lock = true
	existsRow := base
	existsRow.Method = exists
	existsRow.Query = `SELECT 1 FROM expenses WHERE id = ? AND org_id = ?`
	existsRow.Actors = nil
	eitherRow := base
	eitherRow.Method = either
	eitherRow.Transitions = []contractguard.Transition{
		{From: []string{"SUBMITTED"}, DistinctFrom: 0, SameAs: -1},  // approve: four eyes
		{From: []string{"SUBMITTED"}, DistinctFrom: -1, SameAs: -1}, // reject: anyone
	}
	srv := contractguard.NewRowsServer(reg, approveRow, withdrawRow, lockedRow, existsRow, eitherRow)

	lis := bufconn.Listen(1 << 20)
	gs := callmetatest.NewServer()
	contractguard.RegisterW17ContractRowsServer(gs, srv)
	go func() { _ = gs.Serve(lis) }()
	t.Cleanup(gs.Stop)
	conn, err := callmetatest.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return &harness{db: db, reg: reg, rows: contractguard.NewRows(func() (grpc.ClientConnInterface, error) { return conn, nil })}
}

func caller(user, org string, extra ...string) context.Context {
	kv := append([]string{}, extra...)
	if user != "" {
		kv = append(kv, "x-w17-user", envelope(user))
	}
	if org != "" {
		kv = append(kv, "x-w17-scope-org_id", org)
	}
	return callmetatest.NewOutgoingContext(context.Background(), metadata.Pairs(kv...))
}

func detailCode(err error) string {
	for _, d := range status.Convert(err).Details() {
		if ed, ok := d.(*w17pb.ErrorDetail); ok {
			return ed.GetCode()
		}
	}
	return ""
}

func TestCheck_ScopeStateActor(t *testing.T) {
	h := newHarness(t)
	bob := caller("bob", "org-a")
	alice := caller("alice", "org-a")
	cases := []struct {
		name   string
		ctx    context.Context
		method string
		key    string
		code   codes.Code
		detail string
	}{
		{"four eyes, another user", bob, approve, "1", codes.OK, ""},
		{"four eyes, the submitter", alice, approve, "1", codes.PermissionDenied, contractguard.CodeDifferentActorRequired},
		{"four eyes, submitter not recorded (NULL) fails closed", bob, approve, "4", codes.PermissionDenied, contractguard.CodeDifferentActorRequired},
		{"four eyes, no verified user fails closed", caller("", "org-a"), approve, "1", codes.PermissionDenied, contractguard.CodeDifferentActorRequired},
		{"wrong state", bob, approve, "3", codes.FailedPrecondition, contractguard.CodeTransitionNotAllowed},
		{"another organization's row", bob, approve, "2", codes.NotFound, "NOT_FOUND"},
		{"a key never issued", bob, approve, "99", codes.NotFound, "NOT_FOUND"},
		{"a key that is no integer", bob, approve, "1 OR 1=1", codes.NotFound, "NOT_FOUND"},
		{"same actor, the submitter", alice, withdraw, "1", codes.OK, ""},
		{"same actor, someone else", bob, withdraw, "1", codes.PermissionDenied, contractguard.CodeSameActorRequired},
		{"same actor, NULL fails closed", alice, withdraw, "4", codes.PermissionDenied, contractguard.CodeSameActorRequired},
		{"existence only, in scope", bob, exists, "3", codes.OK, ""},
		{"existence only, foreign", bob, exists, "2", codes.NotFound, "NOT_FOUND"},
		{"one of two transitions admits the submitter", alice, either, "1", codes.OK, ""},
		{"no organization scope", caller("bob", ""), approve, "1", codes.PermissionDenied, ""},
		{"an ambiguous organization scope", caller("bob", "org-a", "x-w17-scope-org_id", "org-b"), approve, "1", codes.PermissionDenied, ""},
		{"lock_row outside a transaction", bob, locked, "1", codes.Internal, ""},
		{"an unknown method", bob, "/app.ExpenseService/Nope", "1", codes.InvalidArgument, ""},
	}
	for _, c := range cases {
		err := h.rows.Check(c.ctx, c.method, c.key)
		if got := status.Code(err); got != c.code {
			t.Errorf("%s: code %v (%v), want %v", c.name, got, err, c.code)
			continue
		}
		if c.detail != "" && detailCode(err) != c.detail {
			t.Errorf("%s: detail %q, want %q (%v)", c.name, detailCode(err), c.detail, err)
		}
	}
}

// TestCheck_ForeignRowIsByteIdenticalToMissing: AUTHZ-04 — another
// organization's row and a key never issued answer the same status, byte
// for byte, and the same as the storage tier's own not-found.
func TestCheck_ForeignRowIsByteIdenticalToMissing(t *testing.T) {
	h := newHarness(t)
	bob := caller("bob", "org-a")
	foreign := status.Convert(h.rows.Check(bob, approve, "2")).Proto()
	missing := status.Convert(h.rows.Check(bob, approve, "99")).Proto()
	malformed := status.Convert(h.rows.Check(bob, approve, "x")).Proto()
	a, _ := proto.MarshalOptions{Deterministic: true}.Marshal(foreign)
	b, _ := proto.MarshalOptions{Deterministic: true}.Marshal(missing)
	c, _ := proto.MarshalOptions{Deterministic: true}.Marshal(malformed)
	if string(a) != string(b) || string(a) != string(c) {
		t.Fatalf("foreign %v / missing %v / malformed %v differ", foreign, missing, malformed)
	}
	storage := status.Convert(grpcerrgen.Wrap(context.Background(), approve, sql.ErrNoRows, nil, grpcerrgen.DialectSQLite)).Proto()
	d, _ := proto.MarshalOptions{Deterministic: true}.Marshal(storage)
	if string(a) != string(d) {
		t.Fatalf("contract not-found %v differs from the storage tier's %v", foreign, storage)
	}
}

// TestCheck_LockRowReadsInsideTheTransaction: a lock_row read is adopted
// from the caller's transaction — it sees that transaction's own,
// uncommitted state — and is refused outside one.
func TestCheck_LockRowReadsInsideTheTransaction(t *testing.T) {
	h := newHarness(t)
	txID, err := h.reg.Begin(context.Background(), txregistry.BeginOptions{ConnectionName: "main"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.reg.Rollback(context.Background(), txID) })
	tx, release, err := h.reg.LookupTx(context.Background(), txID, "main")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := tx.Exec(`INSERT INTO expenses (id, org_id, state, submitted_by) VALUES (10, 'org-a', 'SUBMITTED', 'alice')`); err != nil {
		t.Fatal(err)
	}
	release()
	inTx := caller("bob", "org-a", txregistry.HeaderName, txID)
	if err := h.rows.Check(inTx, locked, "10"); err != nil {
		t.Fatalf("inside the transaction: %v", err)
	}
	if code := status.Code(h.rows.Check(caller("bob", "org-a"), locked, "10")); code != codes.Internal {
		t.Fatalf("outside a transaction: %v, want Internal", code)
	}
	if code := status.Code(h.rows.Check(caller("bob", "org-a", txregistry.HeaderName, "no-such-tx"), locked, "10")); code != codes.InvalidArgument {
		t.Fatalf("an unknown transaction: %v, want InvalidArgument", code)
	}
}

// The CLI checks the principal it stamped on its own calls (the outgoing
// side): no token is no user; the scopes are its run's range.
func TestRequireOperator(t *testing.T) {
	if code := status.Code(contractguard.RequireOperator(caller("", ""), approve, true)); code != codes.Unauthenticated {
		t.Errorf("no user: %v, want Unauthenticated", code)
	}
	if code := status.Code(contractguard.RequireOperator(caller("u", ""), approve, true)); code != codes.OK {
		t.Errorf("user: %v", code)
	}
	if code := status.Code(contractguard.RequireOperator(caller("u", ""), approve, true, "org_id")); code != codes.PermissionDenied {
		t.Errorf("user without the organization: %v, want PermissionDenied", code)
	}
	if code := status.Code(contractguard.RequireOperator(caller("", "org-a"), approve, false, "org_id")); code != codes.OK {
		t.Errorf("a scheduled run's organization, no identity required: %v", code)
	}
	// What a served call received is not the CLI's principal.
	in := callmetatest.NewIncomingContext(context.Background(), metadata.Pairs("x-w17-user", envelope("u")))
	if code := status.Code(contractguard.RequireOperator(in, approve, true)); code != codes.Unauthenticated {
		t.Errorf("an incoming principal: %v, want Unauthenticated", code)
	}
}

func TestContextChecks(t *testing.T) {
	in := func(kv ...string) context.Context {
		return callmetatest.NewIncomingContext(context.Background(), metadata.Pairs(kv...))
	}
	if code := status.Code(contractguard.RequireUser(in(), approve)); code != codes.Unauthenticated {
		t.Errorf("no user: %v", code)
	}
	if code := status.Code(contractguard.RequireUser(in("x-w17-user", envelope("u")), approve)); code != codes.OK {
		t.Errorf("user: %v", code)
	}
	if code := status.Code(contractguard.RequireScopes(in(), "org_id")); code != codes.PermissionDenied {
		t.Errorf("no scope: %v", code)
	}
	if code := status.Code(contractguard.RequireScopes(in("x-w17-scope-org_id", ""), "org_id")); code != codes.PermissionDenied {
		t.Errorf("empty scope: %v", code)
	}
	if code := status.Code(contractguard.RequireScopes(in("x-w17-scope-org_id", "a", "x-w17-scope-org_id", "b"), "org_id")); code != codes.PermissionDenied {
		t.Errorf("two scopes: %v", code)
	}
	if code := status.Code(contractguard.RequireScopes(in("x-w17-scope-org_id", "a"), "org_id")); code != codes.OK {
		t.Errorf("scope: %v", code)
	}
	perm := func(ids ...byte) context.Context {
		env := protowire.AppendTag(nil, 1, protowire.BytesType)
		env = protowire.AppendBytes(env, ids)
		return in("x-w17-user", base64.StdEncoding.EncodeToString(env))
	}
	if err := contractguard.RequirePermission(perm(3, 7), approve, 7); err != nil {
		t.Errorf("held: %v", err)
	}
	err := contractguard.RequirePermission(perm(3), approve, 7)
	if status.Code(err) != codes.PermissionDenied || detailCode(err) != "MISSING_PERMISSION" {
		t.Errorf("not held: %v", err)
	}
	var none contractguard.Deps
	if code := status.Code(none.RunLocked(context.Background(), approve, "main", func(context.Context) error { t.Fatal("ran"); return nil })); code != codes.Internal {
		t.Errorf("RunLocked without a client: %v", code)
	}
	if code := status.Code(none.Check(context.Background(), approve, "1")); code != codes.Internal {
		t.Errorf("Check without a row client: %v", code)
	}
	unreachable := contractguard.NewRows(func() (grpc.ClientConnInterface, error) { return nil, context.DeadlineExceeded })
	if code := status.Code(unreachable.Check(context.Background(), approve, "1")); code != codes.Unavailable {
		t.Errorf("Check with no connection: %v", code)
	}
}
