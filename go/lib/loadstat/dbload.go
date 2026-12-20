package loadstat

import (
	"context"
	"database/sql"
	"log"
	"reflect"
	"strings"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/adaptive"
)

// The database's load on swarm. A managed database on a cloud target has
// its provider's CPU metric, read as the connection's sample by the cloud
// store's watch; a Postgres container on swarm runs no w17 binary and so
// reported nothing, and the limits on its pools had no pressure to read.
// The storage binaries that use it report it instead: every pool the
// storage main named (adaptive.NameTarget, the connection's name) is asked,
// every interval, how loaded its server is, and the answer is put in the
// store as that connection's sample, from this instance. Several storage
// binaries on one database each report the same server-wide figures, and
// the view's mean of them is that figure.

// pgLoadQuery is one round trip: usable connections, client backends,
// those running a statement, and a replica's replay lag. The lag is 0 when
// the replica has replayed everything it received — an idle primary sends
// nothing, and pg_last_xact_replay_timestamp alone would read that as lag.
const pgLoadQuery = `SELECT
  current_setting('max_connections')::int - current_setting('superuser_reserved_connections')::int,
  count(*) FILTER (WHERE backend_type = 'client backend'),
  count(*) FILTER (WHERE backend_type = 'client backend' AND state = 'active'),
  CASE WHEN pg_is_in_recovery() AND pg_last_wal_receive_lsn() IS DISTINCT FROM pg_last_wal_replay_lsn()
       THEN COALESCE(EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()), 0)::float8
       ELSE 0 END
FROM pg_stat_activity`

// isPostgres reports a pool whose driver is a Postgres one: the SDK's
// pgdriver, pgx's stdlib driver or lib/pq. Read from the driver's package so
// loadstat links none of them.
func isPostgres(db *sql.DB) bool {
	t := reflect.TypeOf(db.Driver())
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil {
		return false
	}
	p := t.PkgPath()
	return strings.HasSuffix(p, "/lib/pgdriver") || strings.Contains(p, "github.com/jackc/pgx") || p == "github.com/lib/pq"
}

// ProbePostgres reads a Postgres server's load as a sample: CPU, memory and
// disk unknown (SQL does not see the server's machine), Connections, Active
// and ReplicaLag measured.
func ProbePostgres(ctx context.Context, db *sql.DB) (Sample, error) {
	var usable, clients, active int64
	var lag float64
	if err := db.QueryRowContext(ctx, pgLoadQuery).Scan(&usable, &clients, &active, &lag); err != nil {
		return Sample{}, err
	}
	s := Sample{CPU: -1, Memory: -1, Disk: -1}
	if usable > 0 {
		s.Connections = clamp(float64(clients) / float64(usable))
		s.Active = clamp(float64(active) / float64(usable))
	}
	if lag > 0 {
		s.ReplicaLag = lag
	}
	return s, nil
}

// ReportDatabases puts, every interval until ctx ends, the load of every
// Postgres pool named with adaptive.NameTarget as the sample of the
// service it was named (the connection), from instance. Pools named later
// (a storage main names them after the reporter started) are picked up on
// the next round. A pool whose probe fails is skipped for that round,
// logged once per streak; a pool of another engine is never probed.
func ReportDatabases(ctx context.Context, store Store, instance string, interval time.Duration) {
	reportDatabases(ctx, store, instance, interval, ProbePostgres, isPostgres)
}

func reportDatabases(ctx context.Context, store Store, instance string, interval time.Duration,
	probe func(context.Context, *sql.DB) (Sample, error), eligible func(*sql.DB) bool) {
	if interval <= 0 {
		interval = DefaultInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	failing := map[string]bool{}
	for {
		adaptive.EachTarget(func(r any, target string) bool {
			db, ok := r.(*sql.DB)
			if !ok || target == "" || !eligible(db) {
				return true
			}
			pctx, cancel := context.WithTimeout(ctx, interval)
			s, err := probe(pctx, db)
			if err == nil {
				s.Service, s.Instance, s.At = target, instance, time.Now()
				err = store.Put(pctx, s)
			}
			cancel()
			switch {
			case err != nil && !failing[target] && ctx.Err() == nil:
				log.Printf("loadstat: database %s: its load is not reported: %v", target, err)
				failing[target] = true
			case err == nil && failing[target]:
				log.Printf("loadstat: database %s: its load is reported again", target)
				failing[target] = false
			}
			return ctx.Err() == nil
		})
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
