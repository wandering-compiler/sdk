package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	applyfetchpb "github.com/wandering-compiler/sdk/go/pb/applyfetch"
	"github.com/wandering-compiler/sdk/go/tooling/migrate"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/postgres"
)

// A seed upserts rows an application may hold locked. Behind a transaction
// that never ends (an idle-in-transaction leak) the seed used to wait for its
// whole lifetime — holding every row it had already written, and the deploy
// step that waits on it. Each row wait is bounded: the seed fails, naming the
// lock it waited for, while the caller's context still has hours left.
func TestPG_ExecSeed_DoesNotWaitForeverBehindARowLock_Live(t *testing.T) {
	defer postgres.SetSeedLockTimeoutForTest(time.Second)()
	dsn := liveDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	a, err := postgres.New(ctx, dsn)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer func() { _ = a.Close() }()
	if err := a.Apply(ctx, &applyfetchpb.Migration{UpSql: `CREATE TABLE "seeded" (id BIGINT PRIMARY KEY, name TEXT NOT NULL); INSERT INTO "seeded" VALUES (1, 'app');`}); err != nil {
		t.Fatal(err)
	}

	holder, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("holder connect: %v", err)
	}
	defer func() { _ = holder.Close(context.Background()) }()
	htx, err := holder.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = htx.Rollback(context.Background()) }()
	if _, err := htx.Exec(ctx, `SELECT 1 FROM "seeded" WHERE id = 1 FOR UPDATE`); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	start := time.Now()
	go func() {
		done <- a.ExecSeed(ctx, []migrate.SeedStmt{{
			SQL:  `INSERT INTO "seeded" (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name`,
			Args: []any{int64(1), "seed"},
			File: "app/base",
		}})
	}()
	select {
	case err := <-done:
		var pg *pgconn.PgError
		if !errors.As(err, &pg) || pg.Code != "55P03" {
			t.Fatalf("ExecSeed behind a row lock = %v, want lock_not_available (55P03)", err)
		}
		t.Logf("seed refused after %v: %v", time.Since(start), err)
	case <-time.After(15 * time.Second):
		cancel()
		<-done
		t.Fatal("ExecSeed still waiting behind another session's row lock after 15s; a seed must not wait for the lifetime of a transaction it does not own")
	}

	// The neighbour: once the holder ends, the same seed applies.
	if err := htx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if err := a.ExecSeed(ctx, []migrate.SeedStmt{{
		SQL:  `INSERT INTO "seeded" (id, name) VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET name = EXCLUDED.name`,
		Args: []any{int64(1), "seed"},
		File: "app/base",
	}}); err != nil {
		t.Fatalf("ExecSeed with nothing in its way: %v", err)
	}
	var got string
	if err := holder.QueryRow(ctx, `SELECT name FROM "seeded" WHERE id = 1`).Scan(&got); err != nil || !strings.EqualFold(got, "seed") {
		t.Fatalf("seeded name = %q, %v", got, err)
	}
}
