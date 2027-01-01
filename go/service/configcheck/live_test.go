package configcheck

import (
	"os"
	"strings"
	"testing"

	_ "github.com/wandering-compiler/sdk/go/lib/redis"
)

// Against real servers, when the environment names them: the right value
// passes, a wrong credential is the server's refusal, said without it.
func TestRun_Live(t *testing.T) {
	ran := false
	for env, marker := range map[string]string{
		"W17_PG_DSN":               "schemes=postgres,postgresql",
		"W17_CHECK_LIVE_REDIS_DSN": "schemes=redis,rediss",
		"W17_CHECK_LIVE_NATS_DSN":  "schemes=nats,tls",
	} {
		dsn := os.Getenv(env)
		if dsn == "" {
			continue
		}
		ran = true
		spec := "# type V dsn " + marker + "\nV=\n"
		if out, err := report(t, spec, map[string]string{"V": dsn}); err != nil || !strings.Contains(out, "\nok   V ") {
			t.Errorf("%s: %v\n%s", env, err, out)
		}
		secret := os.Getenv(env + "_SECRET")
		if secret == "" {
			continue
		}
		wrong := strings.Replace(dsn, secret, "wrong-"+secret, 1)
		out, err := report(t, spec, map[string]string{"V": wrong})
		t.Log(out)
		if err == nil || strings.Contains(out, secret) || !strings.Contains(out, "\nrefused V\n") {
			t.Errorf("%s with a wrong credential: %v\n%s", env, err, out)
		}
	}
	if !ran {
		t.Skip("no live server named")
	}
}
