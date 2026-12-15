package pgdriver

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dqlbind"
)

// noteItem is the matrix-admin Note list item the generated query scans.
type noteItem struct {
	Id, OwnerId, Title, Body string
	CreatedAt                time.Time
}

const (
	noteList = `SELECT id, owner_id, title, body, created_at FROM pgdriver_note ORDER BY created_at LIMIT 100`
	noteGet  = `SELECT id, owner_id, title, body, created_at FROM pgdriver_note WHERE id = $1`
)

func setupNotes(t testing.TB, db *sql.DB) string {
	t.Helper()
	for _, q := range []string{
		`DROP TABLE IF EXISTS pgdriver_note`,
		`CREATE TABLE pgdriver_note (id uuid PRIMARY KEY, owner_id uuid NOT NULL, title text NOT NULL, body text NOT NULL, created_at timestamptz NOT NULL)`,
		`INSERT INTO pgdriver_note SELECT md5(g::text)::uuid, md5('owner' || (g % 7))::uuid, 'Note title ' || g, repeat('body ', 20) || g, timestamptz '2024-01-01 00:00:00+00' + g * interval '1 minute' FROM generate_series(1, 100) g`,
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	t.Cleanup(func() { _, _ = db.Exec(`DROP TABLE IF EXISTS pgdriver_note`) })
	var id string
	if err := db.QueryRow(`SELECT id FROM pgdriver_note LIMIT 1`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// listNotes is the generated list's read loop.
func listNotes(ctx context.Context, db *sql.DB, items []noteItem) ([]noteItem, error) {
	rows, err := db.QueryContext(ctx, noteList)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	items = items[:0]
	for rows.Next() {
		var item noteItem
		var createdAtTime time.Time
		if err := rows.Scan(&item.Id, &item.OwnerId, &item.Title, &item.Body, dqlbind.ScanTime(&createdAtTime)); err != nil {
			return nil, err
		}
		item.CreatedAt = createdAtTime
		items = append(items, item)
	}
	return items, rows.Err()
}

func getNote(ctx context.Context, db *sql.DB, id string) (noteItem, error) {
	var item noteItem
	var createdAtTime time.Time
	err := db.QueryRowContext(ctx, noteGet, id).Scan(&item.Id, &item.OwnerId, &item.Title, &item.Body, dqlbind.ScanTime(&createdAtTime))
	item.CreatedAt = createdAtTime
	return item, err
}

// Allocation ceilings of the Note list (100 rows) and get through this
// driver, whole round trip (query, rows, scans, close). Measured when the
// driver was written (pgx v5.10.0, Go 1.27): pgx's own driver list 1122, get
// 35; this one list 611, get 19. Per row it saves the 5 boxes of the
// driver.Value row (4 strings, 1 time); per query, stdlib's per-column decode
// closures and their captured variables (11 for 5 columns) become one slice.
// pgx v5.13.0's driver scans by column too but still boxes each value: list
// 1121, get 34; this one unchanged at 611 and 19.
const (
	noteListCeiling = 615
	noteGetCeiling  = 20
)

func TestAllocs_NoteListAndGet(t *testing.T) {
	ctx := context.Background()
	ref, ours := openPair(t, liveDSN(t))
	id := setupNotes(t, ref)
	for _, db := range []*sql.DB{ref, ours} {
		db.SetMaxOpenConns(1)
		db.SetMaxIdleConns(1)
		db.SetConnMaxIdleTime(time.Hour)
	}
	measure := func(db *sql.DB) (list, get float64) {
		items := make([]noteItem, 0, 100)
		var err error
		for range 3 { // warm the connection and its statement cache
			if items, err = listNotes(ctx, db, items); err != nil || len(items) != 100 {
				t.Fatalf("list: %d items, %v", len(items), err)
			}
			if _, err := getNote(ctx, db, id); err != nil {
				t.Fatal(err)
			}
		}
		list = testing.AllocsPerRun(50, func() { items, _ = listNotes(ctx, db, items) })
		get = testing.AllocsPerRun(50, func() { _, _ = getNote(ctx, db, id) })
		return list, get
	}
	refList, refGet := measure(ref)
	list, get := measure(ours)
	t.Logf("Note list 100 rows: pgx stdlib %.0f allocs → pgdriver %.0f", refList, list)
	t.Logf("Note get: pgx stdlib %.0f allocs → pgdriver %.0f", refGet, get)
	if list > noteListCeiling {
		t.Errorf("Note list: %.0f allocs, ceiling %d", list, noteListCeiling)
	}
	if get > noteGetCeiling {
		t.Errorf("Note get: %.0f allocs, ceiling %d", get, noteGetCeiling)
	}
	a, err := listNotes(ctx, ref, nil)
	if err != nil {
		t.Fatal(err)
	}
	b, err := listNotes(ctx, ours, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(a) != len(b) {
		t.Fatalf("lists differ in length: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if render(a[i]) != render(b[i]) {
			t.Fatalf("item %d:\n got %s\nwant %s", i, render(b[i]), render(a[i]))
		}
	}
}
