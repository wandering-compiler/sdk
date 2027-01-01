package pgdriver

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
	"github.com/wandering-compiler/sdk/go/lib/dbsession"
)

// A SQL DSN is probed by connecting with it and reading the server's
// connection limit: one connection, no table touched. It is opened with the
// session parameters a service opens it with: sslmode=require when nothing
// names one, search_path, standard_conforming_strings.
func init() {
	for _, scheme := range []string{"postgres", "postgresql", configtype.SchemeKeywords} {
		configtype.RegisterProbe(configtype.KindSQL, scheme, probe)
	}
}

// limitSQL: the connections an ordinary role may open, and those open now.
// pg_stat_activity shows every backend's row to every role; only its query
// text is restricted.
const limitSQL = `SELECT current_setting('max_connections')::int
     - current_setting('superuser_reserved_connections')::int
     - COALESCE(current_setting('reserved_connections', true), '0')::int,
  (SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type = 'client backend')::int`

func probe(ctx context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
	db, err := sql.Open(DriverName, dbsession.ApplyPGDSNParams(r.DSN))
	if err != nil {
		return configtype.ProbeResult{}, err
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		var pg *pgconn.PgError
		if errors.As(err, &pg) {
			switch pg.Code {
			case "57P03", "53300": // starting up; too many connections
				return configtype.ProbeResult{}, configtype.Transient(err)
			}
			return configtype.ProbeResult{}, refusal{fmt.Sprintf("the server refused the connection: %s (SQLSTATE %s)", pg.Message, pg.Code)}
		}
		return configtype.ProbeResult{}, dbsession.PGConnectError(r.DSN, err)
	}
	var limit, used int
	if err := db.QueryRowContext(ctx, limitSQL).Scan(&limit, &used); err != nil {
		// Connected, which is what was asked; a pooler in front may not
		// answer the rest.
		return configtype.ProbeResult{Note: "connected", Warning: "connected, but its connection limit could not be read"}, nil
	}
	return configtype.ProbeResult{Note: fmt.Sprintf("connected, %d of %d connections open", used, limit), MaxConns: limit}, nil
}

// refusal is a server's answer, without the network error pgx wraps it in:
// another attempt gets the same one.
type refusal struct{ msg string }

func (r refusal) Error() string { return r.msg }
