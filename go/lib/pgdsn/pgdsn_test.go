package pgdsn

import (
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// differential is the table every parity test runs: DSNs whose reading
// changed when pgx moved to libpq's URI rules (v5.11), and the keyword/value
// corners. Each is parsed by Parse and by pgconn.ParseConfig and the two
// readings must agree.
var differential = []string{
	// `+` is a literal plus, a space is %20, %2B is a plus too.
	"postgres://u:pw@db/app?options=-c+search_path%3Dx",
	"postgres://u:pw@db/app?options=-c%20search_path%3Dx",
	"postgres://u:pw@db/app?application_name=a+b",
	"postgres://u:pw@db/app?application_name=a%2Bb",
	"postgres://u:pw@db/app?application_name=a%20b",
	"postgres://u:a+b@db/app",
	"postgres://u:a%2Bb%20c@db/app",
	"postgres://u+v:pw@db/my+db",
	// Repeated parameters: the last one wins.
	"postgres://u:pw@db/app?search_path=a&search_path=b",
	"postgres://u:pw@db/app?application_name=a&application_name=&application_name=c",
	"postgres://u:pw@db/app?sslmode=disable&ssl=true",
	"postgres://u:pw@db/app?ssl=true&sslmode=disable",
	"postgres://u:pw@db/app?dbname=other",
	// A raw `=` inside a value, a bare key, bad escapes, %00, raw spaces.
	"postgres://u:pw@db/app?options=-c search_path=x",
	"postgres://u:pw@db/app?options=-c%20search_path=x",
	"postgres://u:pw@db/app?flag",
	"postgres://u:pw@db/app?a=b&&c=d",
	"postgres://u:pw@db/app?application_name=%zz",
	"postgres://u:pw@db/app?application_name=%4",
	"postgres://u:pw@db/app?application_name=%00",
	"postgres://u:pw@db/app?application_name=a b",
	"postgres://u:pw@db/app?application_name=%20%20a%20",
	"postgres://u:pw@db/app?application_name=  a  ",
	"postgres://u:p%zzw@db/app",
	// No fragment, `?` and `@` placement, multiple hosts, IPv6.
	"postgres://u:pw@db/app?application_name=a#b",
	"postgres://u:p#w@db/app",
	"postgres://u:p?w@db/app",
	"postgres://u:pw@db/app?application_name=x@y",
	"postgres://u:pw@h1:5432,h2:5433/app",
	"postgres://u:pw@h1,h2/app",
	"postgres://u:pw@[::1]:5433/app",
	"postgres://u:pw@[::1]x/app",
	"postgresql://u@db",
	"postgres://db?sslmode=disable",
	"postgres://db/?sslmode=disable",
	"postgres://u:pw@db/app?",
	"postgres://u:pw@db/app?sslmode=disable&",
	"postgres://u:@db/app",
	// Unicode, raw and encoded.
	"postgres://u:p%C3%A9@db/caf%C3%A9?application_name=%E2%9C%93",
	"postgres://u:pé@db/café?application_name=✓",
	// Backslashes: literal in a URL, escapes in keyword/value form.
	`postgres://u:pw@db/app?application_name=C:\dir\x`,
	`postgres://u:pw@db/app?application_name=C:%5Cdir`,
	`host=db application_name=C:\\dir\\x`,
	`host=db application_name='C:\\dir\\x'`,
	`host=db application_name=C:\dir`,
	`host=db application_name=a\ b`,
	`host=db application_name=tail\`,
	`host=db application_name='tail\`,
	`host=db application_name='it\'s'`,
	// Keyword/value form.
	"host=db dbname=app options='-c search_path=x'",
	"host=db dbname=app options=-c\\ search_path=x",
	"host = db  dbname= app\tsearch_path =org",
	"host=db search_path=a search_path=b",
	"host=db application_name=",
	"host=db application_name= user=u",
	"host=db user= password=x",
	"host=db application_name='a b",
	"host=db app lication_name=x",
	"host=db =x",
	"host",
	"",
	"   ",
	"host=db application_name=✓",
	"host=db application_name=a+b%20c",
}

// notRuntime are the settings pgx keeps out of RuntimeParams (pgconn
// config.go, notRuntimeParams); the ones it exposes as fields are compared
// through those fields.
var notRuntime = map[string]bool{
	"host": true, "port": true, "database": true, "user": true, "password": true,
	"passfile": true, "connect_timeout": true, "sslmode": true, "sslkey": true,
	"sslcert": true, "sslcertmode": true, "sslrootcert": true, "sslnegotiation": true,
	"sslpassword": true, "sslsni": true, "krbspn": true, "krbsrvname": true,
	"target_session_attrs": true, "service": true, "servicefile": true,
	"min_protocol_version": true, "max_protocol_version": true,
	"channel_binding": true, "require_auth": true,
}

// isolate keeps the environment out of pgx's reading: only the connection
// string should speak.
func isolate(t testing.TB) {
	for _, v := range []string{
		"PGHOST", "PGPORT", "PGDATABASE", "PGUSER", "PGPASSWORD", "PGPASSFILE",
		"PGAPPNAME", "PGCONNECT_TIMEOUT", "PGSSLMODE", "PGSSLKEY", "PGSSLCERT",
		"PGSSLROOTCERT", "PGSSLPASSWORD", "PGSSLSNI", "PGSERVICE", "PGSERVICEFILE",
		"PGTARGETSESSIONATTRS", "PGOPTIONS", "PGSSLCERTMODE", "PGSSLNEGOTIATION",
		"PGMINPROTOCOLVERSION", "PGMAXPROTOCOLVERSION", "PGCHANNELBINDING", "PGREQUIREAUTH",
	} {
		// Setenv registers the restore; pgx treats a present-but-empty
		// PGSSLCERTMODE as a value, so the variable is then removed.
		t.Setenv(v, "")
		_ = os.Unsetenv(v)
	}
}

// agree checks that Parse and pgconn.ParseConfig read dsn the same way.
// Where Parse refuses, pgx must refuse; where pgx accepts, Parse must accept
// and every setting must match. pgx may refuse a DSN Parse accepts — it
// validates values (a port, an sslmode), Parse only reads them.
// It reports whether pgx accepted dsn.
func agree(t testing.TB, dsn string) bool {
	t.Helper()
	ours, err := Parse(dsn)
	cfg, pgxErr := pgconn.ParseConfig(dsn)
	if err != nil {
		if pgxErr == nil {
			t.Errorf("%q: Parse refuses (%v), pgx accepts", dsn, err)
		}
		return pgxErr == nil
	}
	if pgxErr != nil {
		return false
	}
	for k, v := range ours {
		var got string
		switch k {
		case "host":
			first := strings.Split(v, ",")[0]
			if first == "" {
				continue
			}
			got, v = cfg.Host, first
		case "port":
			first := strings.Split(v, ",")[0]
			if first == "" {
				continue
			}
			// pgx validates and converts the port; compare the number.
			n, err := strconv.ParseUint(first, 10, 16)
			if err != nil {
				t.Errorf("%q: pgx accepted port %q", dsn, first)
				continue
			}
			got, v = strconv.Itoa(int(cfg.Port)), strconv.Itoa(int(n))
		case "database":
			got = cfg.Database
		case "user":
			got = cfg.User
		case "password":
			got = cfg.Password
		default:
			if notRuntime[k] {
				continue
			}
			var ok bool
			if got, ok = cfg.RuntimeParams[k]; !ok {
				t.Errorf("%q: Parse reads %s=%q, pgx sends no such parameter", dsn, k, v)
				continue
			}
		}
		if got != v {
			t.Errorf("%q: %s: Parse reads %q, pgx %q", dsn, k, v, got)
		}
	}
	for k, v := range cfg.RuntimeParams {
		if have, ok := ours[k]; !ok || have != v {
			t.Errorf("%q: pgx sends %s=%q, Parse reads %q (present %v)", dsn, k, v, have, ok)
		}
	}
	if _, ok := ours["database"]; !ok && cfg.Database != "" {
		t.Errorf("%q: pgx reads database %q, Parse none", dsn, cfg.Database)
	}
	if _, ok := ours["password"]; !ok && cfg.Password != "" {
		t.Errorf("%q: pgx reads a password, Parse none", dsn)
	}
	return true
}

func TestParse_AgreesWithPgx(t *testing.T) {
	isolate(t)
	accepted := 0
	for _, dsn := range differential {
		if agree(t, dsn) {
			accepted++
		}
	}
	// A table pgx refused wholesale (an environment it reads, say) would
	// compare nothing and pass.
	if accepted < len(differential)/2 {
		t.Errorf("pgx accepted only %d of %d DSNs", accepted, len(differential))
	}
	t.Logf("pgx accepted %d of %d DSNs", accepted, len(differential))
}

// The rules the package documents, pinned on their own so a reader of a
// failure sees which one broke.
func TestParse_LibpqRules(t *testing.T) {
	for _, tc := range []struct {
		dsn, key, want string
	}{
		{"postgres://db/app?options=-c+search_path%3Dx", "options", "-c+search_path=x"},
		{"postgres://db/app?options=-c%20search_path%3Dx", "options", "-c search_path=x"},
		{"postgres://db/app?search_path=a&search_path=b", "search_path", "b"},
		{"postgres://db/app?application_name=a#b", "application_name", "a#b"},
		{"postgres://db/app?ssl=true", "sslmode", "require"},
		{"postgres://u:a+b@db", "password", "a+b"},
		{`host=db sslrootcert=C:\\certs\\ca.pem`, "sslrootcert", `C:\certs\ca.pem`},
		{`host=db sslrootcert=C:\certs\ca.pem`, "sslrootcert", `C:certsca.pem`},
		{"host=db dbname=app", "database", "app"},
	} {
		got, err := Parse(tc.dsn)
		if err != nil || got[tc.key] != tc.want {
			t.Errorf("%q: %s = %q (%v), want %q", tc.dsn, tc.key, got[tc.key], err, tc.want)
		}
	}
}

// Append writes a setting pgx reads back exactly, whatever it holds, and
// leaves everything the DSN already said as it was.
func TestAppend_PgxReadsItBack(t *testing.T) {
	isolate(t)
	values := []string{"public", "a b", "a+b", "x=y&z", "a#b", "50%", `C:\dir`, "it's", "✓", "-c search_path=x", ""}
	bases := []string{
		"postgres://u:pw@db/app",
		"postgres://u:pw@db/app?sslmode=disable",
		"postgres://u:pw@db/app?",
		"postgres://u:pw@db/app?sslmode=disable&",
		"postgres://u:pw@db",
		"postgres://db",
		"postgres://u:pw@h1:5432,h2:5433/app",
		"postgres://u:p?w@db",
		"postgres://u:pw@db/app?application_name=a#b",
		"host=db user=u dbname=app",
		"host=db user=u dbname=app ",
		"",
	}
	for _, base := range bases {
		before, err := pgconn.ParseConfig(base)
		if err != nil {
			t.Fatalf("%q: %v", base, err)
		}
		for _, v := range values {
			got, ok := Append(base, "application_name", v)
			if !ok {
				t.Errorf("%q + %q: refused", base, v)
				continue
			}
			if !strings.HasPrefix(got, strings.TrimRight(base, " ")) {
				t.Errorf("%q + %q: the DSN's own text changed: %q", base, v, got)
			}
			cfg, err := pgconn.ParseConfig(got)
			if err != nil {
				t.Errorf("%q + %q: pgx refuses %q: %v", base, v, got, err)
				continue
			}
			if cfg.RuntimeParams["application_name"] != v {
				t.Errorf("%q + %q: pgx reads %q from %q", base, v, cfg.RuntimeParams["application_name"], got)
			}
			if cfg.Host != before.Host || cfg.Port != before.Port || cfg.Database != before.Database ||
				cfg.User != before.User || cfg.Password != before.Password {
				t.Errorf("%q + %q: the connection target changed: %q", base, v, got)
			}
			agree(t, got)
		}
	}
	for _, bad := range []string{"postgres://db/app?x=%zz", "host='db", `host=db application_name=tail\`} {
		if got, ok := Append(bad, "a", "b"); ok || got != bad {
			t.Errorf("%q: appended to (%q, %v)", bad, got, ok)
		}
	}
}

// WithoutPassword takes exactly the password out: pgx reads the rest as before.
func TestWithoutPassword(t *testing.T) {
	isolate(t)
	for _, tc := range []struct{ dsn, want string }{
		{"postgres://u:a+b@db/app?sslmode=disable", "a+b"},
		{"postgres://u:p%40ss%3Aw@db/app", "p@ss:w"},
		{"postgres://u:p?w#x@h1:5432,h2:5433/app", "p?w#x"},
		{"postgresql://u:p/w@db/app", ""},
		{"postgres://u@db/app", ""},
		{"postgres://u:@db/app", ""},
		{"host=db password=x", ""},
	} {
		stripped, pw, ok := WithoutPassword(tc.dsn)
		if tc.want == "" {
			if ok || stripped != tc.dsn {
				t.Errorf("%q: stripped to %q (%v)", tc.dsn, stripped, ok)
			}
			continue
		}
		if !ok || pw != tc.want {
			t.Errorf("%q: password %q (%v), want %q", tc.dsn, pw, ok, tc.want)
			continue
		}
		before, err := pgconn.ParseConfig(tc.dsn)
		if err != nil {
			t.Fatal(err)
		}
		after, err := pgconn.ParseConfig(stripped)
		if err != nil {
			t.Fatalf("%q: %v", stripped, err)
		}
		if before.Password != pw || after.Password != "" || after.User != before.User ||
			after.Host != before.Host || after.Database != before.Database {
			t.Errorf("%q → %q: before %+v after %+v", tc.dsn, stripped, before, after)
		}
	}
}

// FuzzParse_AgreesWithPgx widens the table: any string Parse refuses, pgx
// refuses, and any pgx accepts reads the same through Parse. `go test` runs
// the seeds; `go test -fuzz` explores.
func FuzzParse_AgreesWithPgx(f *testing.F) {
	for _, dsn := range differential {
		f.Add(dsn)
	}
	f.Fuzz(func(t *testing.T, dsn string) {
		// A service or a key file would make pgx read the filesystem.
		for _, k := range []string{"service", "sslrootcert", "sslcert", "sslkey", "passfile"} {
			if strings.Contains(dsn, k) {
				t.Skip()
			}
		}
		isolate(t)
		agree(t, dsn)
	})
}
