package distx_test

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/wandering-compiler/sdk/go/core/grpcerr"
	"github.com/wandering-compiler/sdk/go/internal/callmeta/callmetatest"
	distxpb "github.com/wandering-compiler/sdk/go/pb/common/distx"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
	"github.com/wandering-compiler/sdk/go/service/tx/distx"
	"github.com/wandering-compiler/sdk/go/service/tx/txregistry"
)

// commitFailDriver is a database/sql driver whose COMMIT fails with the
// error the DSN names: what PostgreSQL or MySQL answer when a transaction
// cannot be serialized, or deadlocks, at its COMMIT.
type commitFailDriver struct{}
type commitFailConn struct{ err error }
type commitFailTx struct{ err error }

var commitFailures = map[string]error{
	"pg-40001":    &pgconn.PgError{Code: "40001", Severity: "ERROR", Message: "could not serialize access due to read/write dependencies among transactions"},
	"pg-40P01":    &pgconn.PgError{Code: "40P01", Severity: "ERROR", Message: "deadlock detected"},
	"mysql-1213":  &mysql.MySQLError{Number: 1213, Message: "Deadlock found when trying to get lock"},
	"pg-other-xx": &pgconn.PgError{Code: "XX000", Severity: "ERROR", Message: "internal error"},
	// A deferred key a statement of the transaction left broken, raised at
	// COMMIT ((w17.db.column).deferrable).
	"pg-23503": &pgconn.PgError{Code: "23503", Severity: "ERROR", Message: "insert or update on table \"line\" violates foreign key constraint \"line_order_fk\"",
		ConstraintName: "line_order_fk", TableName: "line"},
	"pg-23505": &pgconn.PgError{Code: "23505", Severity: "ERROR", Message: "duplicate key value violates unique constraint \"order_no_key\"",
		ConstraintName: "order_no_key", TableName: "order"},
}

func (commitFailDriver) Open(dsn string) (driver.Conn, error) {
	return commitFailConn{err: commitFailures[dsn]}, nil
}
func (commitFailConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("no statements") }
func (commitFailConn) Close() error                        { return nil }
func (c commitFailConn) Begin() (driver.Tx, error)         { return commitFailTx(c), nil }
func (t commitFailTx) Commit() error                       { return t.err }
func (commitFailTx) Rollback() error                       { return nil }

func init() { sql.Register("distx-commit-fail", commitFailDriver{}) }

// newServerOn serves a coordinator over one database over bufconn.
func newServerOn(t *testing.T, db *sql.DB) (distxpb.W17DistributedTransactionClient, *txregistry.Memory) {
	t.Helper()
	reg := txregistry.NewMemory(map[string]*sql.DB{"main": db})
	srv := callmetatest.NewServer()
	distxpb.RegisterW17DistributedTransactionServer(srv, distx.NewServer(reg))
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := callmetatest.NewClient("passthrough://bufconn",
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return distxpb.NewW17DistributedTransactionClient(conn), reg
}

// A serialization failure or a deadlock raised at COMMIT is what the same
// failure at a statement is: Aborted with CONFLICT_RETRY, the caller's signal
// to run the whole transaction again — not an Internal fault. Any other
// COMMIT failure stays Internal.
func TestServer_Commit_ASerializationFailureAtCommitIsAborted(t *testing.T) {
	for dsn, want := range map[string]codes.Code{
		"pg-40001":    codes.Aborted,
		"pg-40P01":    codes.Aborted,
		"mysql-1213":  codes.Aborted,
		"pg-other-xx": codes.Internal,
	} {
		t.Run(dsn, func(t *testing.T) {
			db, err := sql.Open("distx-commit-fail", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			cl, _ := newServerOn(t, db)
			b, err := cl.Begin(context.Background(), &distxpb.BeginRequest{ConnectionName: "main"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = cl.Commit(context.Background(), &distxpb.CommitRequest{TxId: b.GetTxId()})
			st, _ := status.FromError(err)
			if st.Code() != want {
				t.Fatalf("COMMIT failing with %s answered %v %q, want %v", dsn, st.Code(), st.Message(), want)
			}
			var code string
			for _, d := range st.Details() {
				if ed, ok := d.(*w17pb.ErrorDetail); ok {
					code = ed.GetCode()
				}
			}
			if want == codes.Aborted && code != grpcerr.CodeConflictRetry {
				t.Fatalf("detail code = %q, want %q", code, grpcerr.CodeConflictRetry)
			}
			// Not committed: the transaction is gone, a second Commit is NotFound.
			_, err = cl.Commit(context.Background(), &distxpb.CommitRequest{TxId: b.GetTxId()})
			if status.Code(err) != codes.NotFound {
				t.Fatalf("second commit = %v, want NotFound", err)
			}
		})
	}
}

// A deferred key a statement of the transaction left broken fails at
// COMMIT, and is answered as the same violation at a statement is:
// InvalidArgument with CONSTRAINT_AT_COMMIT, not Internal; the transaction
// did not commit. The live test proves the database half on PostgreSQL;
// this one the mapping, with no database.
func TestServer_Commit_AConstraintBrokenAtCommitIsInvalidArgument(t *testing.T) {
	for _, dsn := range []string{"pg-23503", "pg-23505"} {
		t.Run(dsn, func(t *testing.T) {
			db, err := sql.Open("distx-commit-fail", dsn)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			cl, _ := newServerOn(t, db)
			b, err := cl.Begin(context.Background(), &distxpb.BeginRequest{ConnectionName: "main"})
			if err != nil {
				t.Fatal(err)
			}
			_, err = cl.Commit(context.Background(), &distxpb.CommitRequest{TxId: b.GetTxId()})
			st, _ := status.FromError(err)
			if st.Code() != codes.InvalidArgument {
				t.Fatalf("COMMIT failing with %s answered %v %q, want InvalidArgument", dsn, st.Code(), st.Message())
			}
			var code string
			for _, d := range st.Details() {
				if ed, ok := d.(*w17pb.ErrorDetail); ok {
					code = ed.GetCode()
				}
			}
			if code != grpcerr.CodeConstraintAtCommit {
				t.Errorf("detail code = %q, want %q", code, grpcerr.CodeConstraintAtCommit)
			}
			if _, err := cl.Commit(context.Background(), &distxpb.CommitRequest{TxId: b.GetTxId()}); status.Code(err) != codes.NotFound {
				t.Errorf("second commit = %v, want NotFound (the transaction did not commit and is gone)", err)
			}
		})
	}
}

// The Commit reply does not wait for after-commit work past the caller's
// deadline: a registry hook slower than the deadline (N deferred emits ×
// the bus PublishTimeout during a broker outage) used to push the reply past
// it, and the caller reported a COMMITTED transaction as
// ErrCommitOutcomeUnknown. The hook still runs, after the commit, to its end.
func TestServer_Commit_ASlowAfterCommitHookDoesNotDelayTheReply(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	cl, reg := newServerOn(t, db)
	ran := make(chan struct{}, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = distx.Run(ctx, cl, &distxpb.BeginRequest{ConnectionName: "main"}, func(txCtx context.Context) error {
		md, _ := callmetatest.FromOutgoingContext(txCtx)
		id := ""
		if v := md.Get(txregistry.HeaderName); len(v) > 0 {
			id = v[0]
		}
		if !reg.OnCommit(id, func() { time.Sleep(900 * time.Millisecond); ran <- struct{}{} }) {
			t.Fatalf("OnCommit refused for %q", id)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("the transaction committed; Run = %v", err)
	}
	if d := time.Since(start); d > 300*time.Millisecond {
		t.Fatalf("Run took %s, past the caller's deadline", d)
	}
	select {
	case <-ran:
	case <-time.After(3 * time.Second):
		t.Fatal("the after-commit hook never ran")
	}
	wctx, wcancel := context.WithTimeout(context.Background(), time.Second)
	defer wcancel()
	if err := txregistry.WaitAfterCommit(wctx); err != nil {
		t.Fatalf("WaitAfterCommit: %v", err)
	}
}
