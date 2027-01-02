package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wandering-compiler/sdk/go/tooling/migrate"
)

var _ migrate.EnvironmentCapable = (*Applier)(nil)

// Environment reads the environment's name recorded on the ledger.
func (a *Applier) Environment(ctx context.Context) (string, error) {
	comment, err := ledgerComment(ctx, a.conn)
	if err != nil {
		return "", err
	}
	return migrate.EnvironmentOfComment(comment), nil
}

// MarkEnvironment records env on the ledger — see migrate.EnvironmentCapable.
// The ledger is locked against another marker between the read and the write,
// so two first deploys cannot each believe the database theirs.
func (a *Applier) MarkEnvironment(ctx context.Context, env, from string) (string, error) {
	tx, err := a.conn.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("postgres environment: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL lock_timeout = %d", seedLockTimeout.Milliseconds())); err != nil {
		return "", fmt.Errorf("postgres environment: bound the lock wait: %w", err)
	}
	// The lock COMMENT itself takes; reads and writes of the ledger go on.
	if _, err := tx.Exec(ctx, `LOCK TABLE w17_migrations IN SHARE UPDATE EXCLUSIVE MODE`); err != nil {
		return "", notRecordable(err)
	}
	comment, err := ledgerComment(ctx, tx)
	if err != nil {
		return "", err
	}
	if was := migrate.EnvironmentOfComment(comment); was != from {
		return was, nil
	}
	next, err := migrate.CommentWithEnvironment(comment, env)
	if err != nil {
		return "", err
	}
	// COMMENT takes no parameter. An escape string reads the same whatever
	// standard_conforming_strings is set to.
	lit := "E'" + strings.NewReplacer(`\`, `\\`, `'`, `''`).Replace(next) + "'"
	if _, err := tx.Exec(ctx, `COMMENT ON TABLE w17_migrations IS `+lit); err != nil {
		return "", notRecordable(err)
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("postgres environment: commit: %w", err)
	}
	return env, nil
}

// notRecordable turns "no ledger" (42P01) and "not this role's" (42501) into
// migrate.ErrEnvironmentNotRecordable.
func notRecordable(err error) error {
	var pg *pgconn.PgError
	if errors.As(err, &pg) && (pg.Code == "42P01" || pg.Code == "42501") {
		return fmt.Errorf("%w: %s", migrate.ErrEnvironmentNotRecordable, pg.Message)
	}
	return fmt.Errorf("postgres environment: %w", err)
}

type rowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func ledgerComment(ctx context.Context, q rowQuerier) (string, error) {
	var c *string
	if err := q.QueryRow(ctx, migrate.LedgerCommentSQL).Scan(&c); err != nil {
		return "", fmt.Errorf("postgres environment: read the ledger's comment: %w", err)
	}
	if c == nil {
		return "", nil
	}
	return *c, nil
}
