package envcheck

import (
	"encoding/base64"
	"strings"
	"testing"
)

// A value's type is its marker's (lib/configtype): Value infers none from
// what a value looks like. Each of these is a form its reader takes, and the
// first is the one the 0.3.2 production deploy was refused on.
func TestValue_NoTypeIsInferredFromShape(t *testing.T) {
	for _, v := range []string{
		"brevo://?api_key=xkeysib-abc",
		"postmark://servertoken@?stream=outbound",
		"sendgrid://SG.key@",
		"ses://?region=eu-central-1",
		"fake://",
		"postgres:///app?host=/run/postgresql",
		"postgres://app:p#w@postgres:5432/app",
		"cloudwatch://?namespace=W17/Load",
		"dns:///app-storage:50051",
		"unix:///run/app.sock",
		"s3://media?endpoint=http://minio:9000&region=us-east-1",
		"redis://:short@cache:6379/0",
	} {
		if p := Value("APP_SOME_DSN", v); p != "" {
			t.Errorf("%q: %s", v, p)
		}
	}
}

// What the env file's format refuses, it refuses for every value.
func TestValue_TheEnvFileFormat(t *testing.T) {
	for v, want := range map[string]string{
		"pa$$word":           "$",
		"a\nb":               "line break",
		"CHANGE_ME":          "placeholder",
		"s3://BUCKET/prefix": "placeholder",
		"#commented":         "starts with #",
		`say "hi"`:           "double quote",
	} {
		if p := Value("APP_X", v); !strings.Contains(p, want) {
			t.Errorf("%q: %q, want it to mention %q", v, p, want)
		}
	}
}

func TestCheckValue_AnEmptyValueIsNotChecked(t *testing.T) {
	for _, k := range []string{"W17_FIELD_KEYS", "W17_ENV", "APP_GATEWAY_UPLOAD_FILES_ROOT", "APP_DPOP_NONCE_KEY"} {
		if p := Value(k, ""); p != "" {
			t.Errorf("Value(%s, \"\") = %q, want none", k, p)
		}
	}
}

// A role's password is compared with the DSN's as pgx reads it: decoded,
// from the userinfo or password=, for every host.
func TestCrossFile_PostgresPasswords(t *testing.T) {
	db := map[string]string{"APP_DB_PASSWORD": "p@ss"}
	for v, refused := range map[string]bool{
		"postgres://app:p%40ss@postgres:5432/app":           false,
		"postgres://app@postgres:5432/app?password=p%40ss":  false,
		"postgres://app:WRONG@postgres:5432/app":            true,
		"postgres://app:p%40ss@postgres/app?password=WRONG": true, // the last one wins in pgx
		"postgres://app:WRONG@postgres?sslmode=disable":     true,
		"postgres://app:WRONG@other,postgres:5432/app":      true,
		"postgres://app:WRONG@elsewhere:5432/app":           false, // not a server of this stack
		"host=postgres user=app password=WRONG":             false, // keyword form: not compared
	} {
		got := crossFileProblems(map[string]map[string]string{"postgres": db, "app": {"APP_POSTGRES_DSN": v}})
		if (len(got) > 0) != refused {
			t.Errorf("%q: %q, want refused=%v", v, got, refused)
		}
		for _, p := range got {
			if strings.Contains(p, "WRONG") || strings.Contains(p, "p@ss") {
				t.Errorf("%q: the problem repeats a password: %s", v, p)
			}
		}
	}
}

// Every server of a nats list naming the stack's nats carries its token,
// tls:// as nats://.
func TestCrossFile_NATSToken(t *testing.T) {
	tok := strings.Repeat("a", 32)
	nats := map[string]string{"NATS_TOKEN": tok}
	for v, want := range map[string]string{
		"nats://" + tok + "@nats:4222":                        "",
		"tls://" + tok + "@nats:4222":                         "",
		"tls://other@nats:4222":                               "not nats's NATS_TOKEN",
		"nats://" + tok + "@nats:4222,nats://other@nats:4222": "not nats's NATS_TOKEN",
		"nats://nats:4222":                                    "without a token",
		"nats://u:p@nats:4222":                                "user and password",
	} {
		got := strings.Join(crossFileProblems(map[string]map[string]string{"nats": nats, "app": {"W17_BUS_NATS_DSN": v}}), "; ")
		if (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("%q: %q, want %q", v, got, want)
		}
	}
}

// A device key is either form everywhere: the PEM itself, with its line
// breaks, passes as its one-line base64 does.
func TestValue_DeviceKeyPEM(t *testing.T) {
	if p := Value(DeviceKeyVar, "-----BEGIN PRIVATE KEY-----\nnot a key\n-----END PRIVATE KEY-----"); p == "" || strings.Contains(p, "line break") {
		t.Errorf("a broken PEM: %q, want the key's own problem", p)
	}
}

// The environment's one gateway key and its previous keys are held to what the
// gateways that derive from them read.
func TestValue_GatewayKey(t *testing.T) {
	good := base64.StdEncoding.EncodeToString(make([]byte, 32))
	for _, c := range []struct {
		key, value string
		ok         bool
	}{
		{"W17_GATEWAY_KEY", good, true},
		{"W17_GATEWAY_KEY", "c2hvcnQ=", false},
		{"W17_GATEWAY_KEY", good + "," + good, false},
		{"W17_GATEWAY_PREVIOUS_KEYS", good + "," + good, true},
		{"W17_GATEWAY_PREVIOUS_KEYS", good + ",c2hvcnQ=", false},
	} {
		if p := Value(c.key, c.value); (p == "") != c.ok {
			t.Errorf("%s=%q: %q, want ok=%v", c.key, c.value, p, c.ok)
		}
	}
}
