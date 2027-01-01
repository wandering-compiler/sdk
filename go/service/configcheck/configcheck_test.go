package configcheck

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
	_ "github.com/wandering-compiler/sdk/go/lib/eventbus"
	_ "github.com/wandering-compiler/sdk/go/lib/kvfs/s3"
	_ "github.com/wandering-compiler/sdk/go/lib/pgdriver"
)

func report(t *testing.T, spec string, env map[string]string, args ...string) (string, error) {
	t.Helper()
	f := filepath.Join(t.TempDir(), ".env.example")
	if err := os.WriteFile(f, []byte(spec), 0o600); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	err := Run(context.Background(), append([]string{"--spec", f, "--timeout", "2s"}, args...),
		Options{Out: &out, Getenv: func(k string) string { return env[k] }, Pause: time.Millisecond})
	if !strings.HasPrefix(out.String(), Header+"\n") {
		t.Fatalf("the report does not start with its header:\n%s", out.String())
	}
	return out.String(), err
}

func TestRun_NamesEveryProblem(t *testing.T) {
	out, err := report(t, `# type A_PORT port
A_PORT=
# type APP_POSTGRES_DSN dsn schemes=postgres,postgresql
APP_POSTGRES_DSN=
# type W17_BUS_NATS_DSN dsn schemes=nats,tls
W17_BUS_NATS_DSN=
# type UNSET port
UNSET=
`, map[string]string{
		"A_PORT":           "http",
		"APP_POSTGRES_DSN": "postgres://app:hunter22@127.0.0.1:1/app",
		"W17_BUS_NATS_DSN": "nats://hunter22@127.0.0.1:1",
	})
	if err == nil || !strings.Contains(err.Error(), "APP_POSTGRES_DSN, A_PORT, W17_BUS_NATS_DSN") {
		t.Fatalf("err = %v\n%s", err, out)
	}
	if strings.Contains(out+err.Error(), "hunter22") {
		t.Errorf("the report holds a password:\n%s", out)
	}
	if !strings.Contains(out, "\nrefused A_PORT\n") || strings.Contains(out, "refused APP_POSTGRES_DSN") || strings.Contains(out, "refused W17_BUS") {
		t.Errorf("only the wrong shape is about the value, the servers were not reached:\n%s", out)
	}
	if strings.Contains(out, "UNSET") {
		t.Errorf("an unset value is reported:\n%s", out)
	}
}

func TestRun_AHostTheDeployStartsIsNotAsked(t *testing.T) {
	const spec = "# type APP_POSTGRES_DSN dsn schemes=postgres,postgresql\nAPP_POSTGRES_DSN=\n"
	out, err := report(t, spec, map[string]string{"APP_POSTGRES_DSN": "postgres://a:b@postgres:5432/app"}, "--skip-hosts", "nats,postgres")
	if err != nil || !strings.Contains(out, "skip APP_POSTGRES_DSN postgres:5432") {
		t.Fatalf("%v\n%s", err, out)
	}
	// One of two hosts is the stack's: the other is asked.
	if _, err = report(t, spec, map[string]string{"APP_POSTGRES_DSN": "postgres://a:b@postgres:5432,127.0.0.1:1/app"}, "--skip-hosts", "postgres"); err == nil {
		t.Fatal("a server outside the stack was not asked")
	}
}

func TestRun_AsksAgainOnlyWhenAnotherAnswerIsPossible(t *testing.T) {
	var asked atomic.Int32
	configtype.RegisterProbe(configtype.KindKV, "rediss", func(_ context.Context, r configtype.ProbeRequest) (configtype.ProbeResult, error) {
		n := asked.Add(1)
		if r.DSN == "rediss://starting" && n < 3 {
			return configtype.ProbeResult{}, configtype.Transient(context.DeadlineExceeded)
		}
		if r.DSN == "rediss://refuses" {
			return configtype.ProbeResult{}, os.ErrPermission
		}
		return configtype.ProbeResult{Note: "up", MaxConns: 97}, nil
	})
	const spec = "# type C dsn schemes=redis,rediss\nC=\n"
	out, err := report(t, spec, map[string]string{"C": "rediss://starting"}, "--pool", "C=60")
	if err != nil || asked.Load() != 3 || !strings.Contains(out, "pool C starting need=60 limit=97") {
		t.Fatalf("%v after %d\n%s", err, asked.Load(), out)
	}
	asked.Store(0)
	if _, err := report(t, spec, map[string]string{"C": "rediss://refuses"}); err == nil || asked.Load() != 1 {
		t.Fatalf("a refusal was asked %d times (%v)", asked.Load(), err)
	}
}

// The end of the time cuts an attempt short; what an earlier one learned is
// the reason reported.
func TestRun_KeepsTheReasonWhenTimeEnds(t *testing.T) {
	var asked atomic.Int32
	configtype.RegisterProbe(configtype.KindKV, "rediss", func(ctx context.Context, _ configtype.ProbeRequest) (configtype.ProbeResult, error) {
		if asked.Add(1) == 1 {
			return configtype.ProbeResult{}, configtype.Transient(errors.New("connection refused"))
		}
		<-ctx.Done()
		return configtype.ProbeResult{}, ctx.Err()
	})
	out, err := report(t, "# type C dsn schemes=redis,rediss\nC=\n", map[string]string{"C": "rediss://down"}, "--timeout", "50ms")
	if err == nil || !strings.Contains(out, "FAIL C down") || !strings.Contains(out, "connection refused") {
		t.Fatalf("%v\n%s", err, out)
	}
}

func TestRun_HeaderComesBeforeAnythingCanFail(t *testing.T) {
	var out strings.Builder
	err := Run(context.Background(), []string{"--spec", "/no/such/file"}, Options{Out: &out})
	if err == nil || !strings.HasPrefix(out.String(), Header+"\n") {
		t.Fatalf("%v: %q", err, out.String())
	}
}

// What an S3 store answers a HEAD and the GET behind it, and the verdict.
func TestRun_S3(t *testing.T) {
	for _, tc := range []struct {
		name   string
		head   int
		code   string // the GET's error code; "" = it lists
		access string
		want   string
		fails  bool
	}{
		{"it answers", 200, "", "writer", "ok   ", false},
		{"no bucket yet", 404, "", "writer", "warn ", false},
		{"wrong key", 403, "InvalidAccessKeyId", "reader", "FAIL ", true},
		{"wrong secret", 403, "SignatureDoesNotMatch", "writer", "FAIL ", true},
		{"a reader that may not list", 403, "AccessDenied", "reader", "warn ", false},
		{"a writer that may not list", 403, "AccessDenied", "writer", "FAIL ", true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch {
			case r.Method == http.MethodHead:
				w.WriteHeader(tc.head)
			case r.Method != http.MethodGet:
				t.Errorf("%s: the check sent a %s", tc.name, r.Method)
			case tc.code != "":
				w.WriteHeader(http.StatusForbidden)
				_, _ = w.Write([]byte(`<Error><Code>` + tc.code + `</Code><Message>no</Message></Error>`))
			default:
				_, _ = w.Write([]byte(`<ListBucketResult></ListBucketResult>`))
			}
		}))
		out, err := report(t, "# store files OBJECT "+tc.access+"\n# type S dsn schemes=file,s3,azblob\nS=\n",
			map[string]string{"S": "s3://AKID:hunter22@bucket?endpoint=" + srv.URL})
		srv.Close()
		if (err != nil) != tc.fails || strings.Contains(out, "\nrefused S\n") != tc.fails || !strings.Contains(out, "\n"+tc.want) || strings.Contains(out, "hunter22") {
			t.Errorf("%s: err=%v\n%s", tc.name, err, out)
		}
	}
}
