package configtype_test

import (
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

func i64(n int64) *int64 { return &n }

func TestCheck(t *testing.T) {
	for _, c := range []struct {
		spec   configtype.Spec
		ok, no []string
	}{
		{configtype.Spec{Type: configtype.Int, Min: i64(0), Unit: "seconds"}, []string{"0", "300"}, []string{"-1", "5m", "1.5"}},
		{configtype.Spec{Type: configtype.Port}, []string{"1", "8080", "65535"}, []string{"0", "65536", "http"}},
		{configtype.Spec{Type: configtype.Bool}, []string{"true", "0"}, []string{"yes", "TRUE"}},
		{configtype.Spec{Type: configtype.Duration}, []string{"90s", "1h30m"}, []string{"90", "soon"}},
		{configtype.Spec{Type: configtype.Enum, Choices: []string{"required", "optional"}}, []string{"optional"}, []string{"Required", "off"}},
		{configtype.Spec{Type: configtype.URL, Schemes: []string{"https"}}, []string{"https://app.example.com/x"}, []string{"http://app.example.com", "app.example.com", "https://"}},
		{configtype.Spec{Type: configtype.URL, Placeholders: []string{"token"}}, []string{"https://a.test/setup?t={token}"}, []string{"https://a.test/{id}"}},
		{configtype.Spec{Type: configtype.URL}, []string{"http://localhost:8080"}, []string{"https://a.test/{token}"}},
		{configtype.Spec{Type: configtype.DSN, Schemes: []string{"postgres", "postgresql"}}, []string{"postgres://u:p@db:5432/app?sslmode=disable", "postgres://u:p@h1:5432,h2:5433/app", "postgresql://u:a+b@db/app?options=-c%20search_path%3Dx"}, []string{"mysql://db/app", "host=db user=u", "postgres://db/app?options=-c search_path=x", "postgres://db/app?x=%zz"}},
		{configtype.Spec{Type: configtype.Host}, []string{"example.com", "localhost", "10.0.0.2", "::1"}, []string{"https://example.com", "a b", "example.com:80"}},
		{configtype.Spec{Type: configtype.Host, List: true}, []string{"claude.ai, cursor.com", "a.test b.test"}, []string{"claude.ai,https://x.test"}},
		{configtype.Spec{Type: configtype.HostPort}, []string{":50051", "storage:50051", "[::1]:80"}, []string{"storage", "storage:http", "a b:1"}},
		{configtype.Spec{Type: configtype.Email, List: true}, []string{"a@b.test,c@d.test"}, []string{"Ann <a@b.test>", "nope"}},
		{configtype.Spec{Type: configtype.AgeRecipient}, []string{"age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p"}, []string{"age1short", "ssh-ed25519 AAAA"}},
		{configtype.Spec{Type: configtype.Currency}, []string{"usd", "EUR"}, []string{"us", "dollar"}},
	} {
		for _, v := range append(c.ok, "") {
			if err := c.spec.Check(v); err != nil {
				t.Errorf("%s: %q refused: %v", c.spec.Marker("X"), v, err)
			}
		}
		for _, v := range c.no {
			if err := c.spec.Check(v); err == nil {
				t.Errorf("%s: %q accepted", c.spec.Marker("X"), v)
			}
		}
	}
}

// A marker reads back as the spec that wrote it.
func TestMarkerRoundTrip(t *testing.T) {
	for _, s := range []configtype.Spec{
		{Type: configtype.Int, Min: i64(0), Max: i64(10), Unit: "hours"},
		{Type: configtype.Enum, Choices: []string{"a", "b"}},
		{Type: configtype.URL, Schemes: []string{"https"}, Placeholders: []string{"token"}, List: true},
		{Type: configtype.DSN, Schemes: []string{"redis", "rediss"}},
		{Type: configtype.String},
		{Type: configtype.HostPort, Service: "app-storage"},
	} {
		m := s.Marker("APP_X")
		v, got, ok, err := configtype.ParseMarker(m)
		if err != nil || !ok || v != "APP_X" || got.Marker("APP_X") != m {
			t.Errorf("%s: read back %q %q %v %v", m, v, got.Marker("APP_X"), ok, err)
		}
	}
	for _, prose := range []string{"# type the value below", "# types: see the guide", "FOO=1", "# store pages OBJECT writer"} {
		if _, _, ok, err := configtype.ParseMarker(prose); ok || err != nil {
			t.Errorf("%q read as a marker: %v %v", prose, ok, err)
		}
	}
	for _, bad := range []string{"# type APP_X int unit=weeks", "# type APP_X enum", "# type APP_X dsn", "# type APP_X int min=a", "# type APP_X url color=red", "# type APP_X port service=app-storage", "# type APP_X host_port service=App_Storage"} {
		if _, _, _, err := configtype.ParseMarker(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
}

func TestMarkersAndCheckEnv(t *testing.T) {
	body := "# type APP_TTL int unit=seconds min=0\nAPP_TTL=300\n# type APP_MODE enum choices=a,b\nAPP_MODE=a\n"
	m, err := configtype.Markers([]byte(body))
	if err != nil || len(m) != 2 || m["APP_MODE"].Type != configtype.Enum {
		t.Fatalf("%v %v", m, err)
	}
	if _, err := configtype.Markers([]byte(body + "# type APP_TTL int\n")); err == nil {
		t.Error("a second marker for one variable accepted")
	}
	env := map[string]string{"APP_TTL": "-5", "APP_MODE": "c"}
	err = configtype.CheckEnv(func(k string) string { return env[k] }, "# type APP_TTL int unit=seconds min=0", "# type APP_MODE enum choices=a,b")
	if err == nil || !strings.Contains(err.Error(), "APP_TTL: -5 is below 0") || !strings.Contains(err.Error(), "APP_MODE: not one of a, b") {
		t.Errorf("CheckEnv: %v", err)
	}
}

func TestHostOf(t *testing.T) {
	for v, want := range map[string]string{"app-storage:50051": "app-storage", ":50051": "", "nope": "", "[::1]:80": "::1"} {
		if got := configtype.HostOf(v); got != want {
			t.Errorf("HostOf(%q) = %q, want %q", v, got, want)
		}
	}
}
