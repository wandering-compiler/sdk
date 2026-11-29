//go:build dockertest

package postgres_test

import (
	"bytes"
	"context"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/wandering-compiler/sdk/go/tooling/fingerprint"
	"github.com/wandering-compiler/sdk/go/tooling/migrate/internal/postgres"
)

// TestSnapshotter_RoundTrip verifies the dev-snapshot round trip:
// dump → wipe → restore →
// fingerprint equal against a throwaway PG.
//
// Gated by `//go:build dockertest` (needs docker) and additionally
// skips when the pg_dump / psql client binaries are absent — the
// Snapshotter shells out to them, so the round-trip is only meaningful
// where they exist. Run via:
//
//	go test -tags=dockertest ./domains/console/apply/postgres/
func TestSnapshotter_RoundTrip(t *testing.T) {
	for _, bin := range []string{"pg_dump", "psql"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s not on PATH — skipping snapshot round-trip", bin)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	dsn := startThrowawayPG(ctx, t)

	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())

	// Seed a non-trivial schema + data so the fingerprint has something
	// to compare and the dump carries rows, not just DDL.
	seed := []string{
		`CREATE TABLE widget (id BIGINT PRIMARY KEY, name TEXT NOT NULL, qty INT DEFAULT 0)`,
		`CREATE INDEX widget_name_idx ON widget (name)`,
		`INSERT INTO widget (id, name, qty) VALUES (1, 'a', 3), (2, 'b', 7)`,
	}
	for _, q := range seed {
		if _, err := conn.Exec(ctx, q); err != nil {
			t.Fatalf("seed %q: %v", q, err)
		}
	}

	before, err := fingerprint.ExtractPostgres(ctx, conn)
	if err != nil {
		t.Fatalf("fingerprint before: %v", err)
	}

	snap, err := postgres.NewSnapshotter(dsn)
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}

	// Dump.
	var dump bytes.Buffer
	if err := snap.Dump(ctx, &dump); err != nil {
		t.Fatalf("Dump: %v", err)
	}
	if dump.Len() == 0 {
		t.Fatal("Dump produced no output")
	}

	// Wipe: drop everything in the public schema.
	if _, err := conn.Exec(ctx, `DROP SCHEMA public CASCADE; CREATE SCHEMA public`); err != nil {
		t.Fatalf("wipe: %v", err)
	}
	wiped, err := fingerprint.ExtractPostgres(ctx, conn)
	if err != nil {
		t.Fatalf("fingerprint wiped: %v", err)
	}
	if wiped.FingerprintHex() == before.FingerprintHex() {
		t.Fatal("wipe did not change the schema fingerprint — setup is wrong")
	}

	// Restore.
	if err := snap.Restore(ctx, bytes.NewReader(dump.Bytes())); err != nil {
		t.Fatalf("Restore: %v", err)
	}

	after, err := fingerprint.ExtractPostgres(ctx, conn)
	if err != nil {
		t.Fatalf("fingerprint after: %v", err)
	}
	if after.FingerprintHex() != before.FingerprintHex() {
		t.Fatalf("fingerprint mismatch after round-trip:\n before=%s\n  after=%s", before.FingerprintHex(), after.FingerprintHex())
	}

	// Spot-check the data came back too (fingerprint is schema-only).
	var qty int
	if err := conn.QueryRow(ctx, `SELECT qty FROM widget WHERE id = 2`).Scan(&qty); err != nil {
		t.Fatalf("post-restore data read: %v", err)
	}
	if qty != 7 {
		t.Errorf("restored qty = %d, want 7", qty)
	}
}

// TestSnapshotter_RestoreOverAnotherBranchSchema restores a snapshot over a
// store built from another branch: the live database has a foreign key the
// snapshot does not (another name) and a schema the snapshot never had. The
// dump's own DROPs name only the snapshot's objects, so replayed as they are
// they stopped on the unique constraint that foreign key depends on (an
// adopter, 2026-11-29). The store must come back as exactly the snapshot, and
// a restore that fails must leave the store as it was.
func TestSnapshotter_RestoreOverAnotherBranchSchema(t *testing.T) {
	for _, bin := range []string{"pg_dump", "psql"} {
		if _, err := exec.LookPath(bin); err != nil {
			t.Skipf("%s not on PATH — skipping snapshot restore", bin)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	dsn := startThrowawayPG(ctx, t)
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())
	exec1 := func(qs ...string) {
		t.Helper()
		for _, q := range qs {
			if _, err := conn.Exec(ctx, q); err != nil {
				t.Fatalf("%q: %v", q, err)
			}
		}
	}

	// The snapshot's branch.
	exec1(
		`CREATE EXTENSION IF NOT EXISTS pgcrypto`,
		`CREATE TABLE expenses (org_id INT, id INT, note TEXT, CONSTRAINT expenses_org_id_id_key UNIQUE (org_id, id))`,
		`CREATE TABLE cash_movements (id INT PRIMARY KEY, org_id INT, expense_id INT, CONSTRAINT cm_expense_fk FOREIGN KEY (org_id, expense_id) REFERENCES expenses (org_id, id))`,
		`INSERT INTO expenses VALUES (1, 1, 'snapshot')`,
	)
	before, err := fingerprint.ExtractPostgres(ctx, conn)
	if err != nil {
		t.Fatalf("fingerprint before: %v", err)
	}
	snap, err := postgres.NewSnapshotter(dsn)
	if err != nil {
		t.Fatalf("NewSnapshotter: %v", err)
	}
	var dump bytes.Buffer
	if err := snap.Dump(ctx, &dump); err != nil {
		t.Fatalf("Dump: %v", err)
	}

	// The other branch: the foreign key under another name, a schema of its own.
	exec1(
		`ALTER TABLE cash_movements DROP CONSTRAINT cm_expense_fk`,
		`ALTER TABLE cash_movements ADD CONSTRAINT cash_movements_org_id_expense_id_fkey FOREIGN KEY (org_id, expense_id) REFERENCES expenses (org_id, id)`,
		`CREATE SCHEMA audit`, `CREATE TABLE audit.log (x INT)`,
		`INSERT INTO expenses VALUES (1, 2, 'branch')`,
	)

	if err := snap.Restore(ctx, bytes.NewReader(dump.Bytes())); err != nil {
		t.Fatalf("Restore over another branch's schema: %v", err)
	}
	after, err := fingerprint.ExtractPostgres(ctx, conn)
	if err != nil {
		t.Fatalf("fingerprint after: %v", err)
	}
	if after.FingerprintHex() != before.FingerprintHex() {
		t.Fatalf("the store is not the snapshot:\n before=%s\n  after=%s", before.FingerprintHex(), after.FingerprintHex())
	}
	var notes string
	if err := conn.QueryRow(ctx, `SELECT string_agg(note, ',' ORDER BY id) FROM expenses`).Scan(&notes); err != nil {
		t.Fatalf("read rows: %v", err)
	}
	if notes != "snapshot" {
		t.Errorf("rows = %q, want the snapshot's alone", notes)
	}
	var audit bool
	if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'audit')`).Scan(&audit); err != nil {
		t.Fatalf("read schemas: %v", err)
	}
	if audit {
		t.Error("the other branch's schema survived the restore")
	}

	// A restore that fails changes nothing.
	exec1(`INSERT INTO expenses VALUES (1, 3, 'live')`)
	broken := append(append([]byte{}, dump.Bytes()...), []byte("\nSELECT 1/0;\n")...)
	if err := snap.Restore(ctx, bytes.NewReader(broken)); err == nil {
		t.Fatal("a failing restore reported success")
	}
	if err := conn.QueryRow(ctx, `SELECT string_agg(note, ',' ORDER BY id) FROM expenses`).Scan(&notes); err != nil {
		t.Fatalf("read rows after the failed restore: %v", err)
	}
	if notes != "snapshot,live" {
		t.Errorf("after a failed restore rows = %q, want the store as it was (snapshot,live)", notes)
	}
}

// startThrowawayPG runs a disposable postgres container, waits for it
// to accept connections, and returns a DSN pointing at it. The
// container is removed on test cleanup (--rm + explicit stop).
func startThrowawayPG(ctx context.Context, t *testing.T) string {
	t.Helper()
	const (
		image = "postgres:18-alpine"
		pass  = "snaptest"
		db    = "snaptest"
	)
	out, err := exec.CommandContext(ctx, "docker", "run", "-d", "--rm",
		"-e", "POSTGRES_PASSWORD="+pass,
		"-e", "POSTGRES_DB="+db,
		image,
	).Output()
	if err != nil {
		t.Skipf("docker run failed (no docker?): %v", err)
	}
	id := strings.TrimSpace(string(out))
	t.Cleanup(func() {
		_ = exec.Command("docker", "stop", id).Run()
	})

	ip := containerIP(ctx, t, id)
	dsn := fmt.Sprintf("postgres://postgres:%s@%s:5432/%s?sslmode=disable", pass, ip, db)

	// Poll until ready.
	deadline := time.Now().Add(90 * time.Second)
	for {
		c, err := pgx.Connect(ctx, dsn)
		if err == nil {
			pingErr := c.Ping(ctx)
			_ = c.Close(context.Background())
			if pingErr == nil {
				return dsn
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("postgres did not become ready: %v", err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("ctx cancelled waiting for postgres: %v", ctx.Err())
		case <-time.After(time.Second):
		}
	}
}
