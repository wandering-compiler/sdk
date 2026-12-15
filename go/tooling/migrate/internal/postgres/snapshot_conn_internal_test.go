package postgres

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
)

// conn() password routing: a URL DSN carrying a password strips it from
// the returned dbname (so it never lands on the client argv) and routes it
// via PGPASSWORD in the child env. Every other DSN form passes through.
func TestSnapshotterConn(t *testing.T) {
	t.Run("url with password strips + routes PGPASSWORD", func(t *testing.T) {
		s := &Snapshotter{dsn: "postgres://alice:s3cret@db.local:5432/app"}
		dbname, env := s.conn()
		if strings.Contains(dbname, "s3cret") {
			t.Errorf("password leaked into dbname: %q", dbname)
		}
		if !strings.Contains(dbname, "alice@db.local") {
			t.Errorf("username/host not preserved: %q", dbname)
		}
		var found bool
		for _, kv := range env {
			if kv == "PGPASSWORD=s3cret" {
				found = true
			}
		}
		if !found {
			t.Errorf("PGPASSWORD not set in child env: %v", env)
		}
	})

	// No password to route: the DSN passes through as it is, and the child
	// env carries no PGPASSWORD (it carries the sslmode default, see
	// TestSnapshotter_ConnCarriesTheSSLModeDefault).
	t.Run("url without password passes through", func(t *testing.T) {
		s := &Snapshotter{dsn: "postgres://bob@db.local:5432/app"}
		dbname, env := s.conn()
		if dbname != s.dsn {
			t.Errorf("dbname = %q, want pass-through %q", dbname, s.dsn)
		}
		for _, kv := range env {
			if strings.HasPrefix(kv, "PGPASSWORD=") && !slicesContains(os.Environ(), kv) {
				t.Errorf("env sets %q for a DSN with no password", kv)
			}
		}
	})

	// The password is read as libpq reads it: `+` stays a plus, `#` is no
	// fragment, and a multi-host URL is a URL; the rest stays byte for byte.
	t.Run("url password read as libpq reads it", func(t *testing.T) {
		s := &Snapshotter{dsn: "postgres://alice:a+b#c%40d@h1:5432,h2:5433/app?sslmode=disable"}
		dbname, env := s.conn()
		if dbname != "postgres://alice@h1:5432,h2:5433/app?sslmode=disable" {
			t.Errorf("dbname = %q", dbname)
		}
		if !slicesContains(env, "PGPASSWORD=a+b#c@d") {
			t.Errorf("PGPASSWORD not the decoded password: %v", env)
		}
	})

	t.Run("libpq keyword/value DSN passes through", func(t *testing.T) {
		s := &Snapshotter{dsn: "host=db.local user=bob dbname=app"}
		if dbname, _ := s.conn(); dbname != s.dsn {
			t.Errorf("dbname = %q, want pass-through", dbname)
		}
	})
}

func slicesContains(xs []string, x string) bool {
	for _, v := range xs {
		if v == x {
			return true
		}
	}
	return false
}

// Dump / Restore happy paths: point the client binaries at trivial stand-in
// commands so the round-trip exercises the exec.CommandContext wiring
// without a live DB. `true` exits 0; `cat` echoes for Dump's stdout writer.
func TestSnapshotterDumpRestore_StubBinaries(t *testing.T) {
	s := &Snapshotter{dsn: "postgres://x@h/d", dumpBin: "/bin/echo", restoreBin: "/usr/bin/true"}

	var buf bytes.Buffer
	if err := s.Dump(context.Background(), &buf); err != nil {
		t.Fatalf("Dump with /bin/echo stub: %v", err)
	}
	if buf.Len() == 0 {
		t.Error("Dump wrote nothing to w")
	}
	if err := s.Restore(context.Background(), strings.NewReader("SELECT 1;\n")); err != nil {
		t.Fatalf("Restore with /usr/bin/true stub: %v", err)
	}
}

// Dump / Restore error paths: a missing client binary surfaces a wrapped
// error naming the binary.
func TestSnapshotterDumpRestore_MissingBinary(t *testing.T) {
	s := &Snapshotter{dsn: "postgres://x@h/d", dumpBin: "pg_dump_does_not_exist", restoreBin: "psql_does_not_exist"}
	if err := s.Dump(context.Background(), &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "Dump") {
		t.Fatalf("Dump missing-binary error = %v", err)
	}
	if err := s.Restore(context.Background(), strings.NewReader("x")); err == nil || !strings.Contains(err.Error(), "Restore") {
		t.Fatalf("Restore missing-binary error = %v", err)
	}
}

// Guard the stub binaries the happy-path test relies on actually exist on
// this host; skip rather than spuriously fail on an exotic layout.
func TestStubBinariesPresent(t *testing.T) {
	for _, bin := range []string{"/bin/echo", "/usr/bin/true"} {
		if _, err := os.Stat(bin); err != nil {
			t.Skipf("stub binary %s absent: %v", bin, err)
		}
	}
}
