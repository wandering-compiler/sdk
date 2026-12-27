package envcheck

import (
	"strings"
	"testing"
)

func TestS3DSNProblem(t *testing.T) {
	const q = "?endpoint=https://hel1.example.com&region=hel1"
	for _, c := range []struct {
		name, v string
		svc     map[string]string
		want    string // a fragment of the problem; "" = none
	}{
		{"keys in the URL", "s3://AKID:sec%2Fret@bucket/p" + q, nil, ""},
		{"no key, no endpoint: AWS, a role may grant it", "s3://bucket?region=eu-central-1", nil, ""},
		{"no key, the service has AWS_ACCESS_KEY_ID", "s3://bucket/p" + q, map[string]string{"AWS_ACCESS_KEY_ID": "AKID"}, ""},
		{"no key, a profile", "s3://bucket/p" + q + "&profile=ops", nil, ""},
		{"placeholder is reported elsewhere", "s3://CHANGE_ME", nil, ""},
		{"no key anywhere, an endpoint", "s3://bucket/geo/radar" + q, nil, "carries no key"},
		{"half a pair", "s3://AKID:@bucket" + q, nil, "half a key pair"},
		{"an unescaped / in the key", "s3://AKID:se/cret@bucket" + q, nil, "percent-encoded"},
	} {
		got := S3DSNProblem(c.v, c.svc)
		if (c.want == "") != (got == "") || !strings.Contains(got, c.want) {
			t.Errorf("%s: S3DSNProblem = %q, want it to mention %q", c.name, got, c.want)
		}
		if strings.Contains(got, "sec") || strings.Contains(got, "AKID") {
			t.Errorf("%s: the problem repeats the value: %q", c.name, got)
		}
	}
}

func TestValuesProblems_AKeylessS3StoreIsRefused(t *testing.T) {
	got := Values(map[string]map[string]string{
		"app-server": {"APP_GATEWAY_UPLOAD_FILES_ROOT": "s3://bucket/files?endpoint=https://s3.example.com&region=x"},
	})
	if len(got) != 1 || !strings.HasPrefix(got[0], "app-server: APP_GATEWAY_UPLOAD_FILES_ROOT ") {
		t.Fatalf("Values = %q, want the one store refused, naming the service and key", got)
	}
}

func TestURLProblem(t *testing.T) {
	for v, want := range map[string]string{
		"postgres://app:pw@db:5432/app?sslmode=disable": "",
		"nats://tok@nats-1:4222,nats://tok@nats-2:4222": "",
		"file:///var/lib/w17/uploads":                   "",
		"https://hel1.example.com":                      "",
		"not a url at all":                              "",
		"postgres://app:p/w@db:5432/app":                "percent-encoded",
		"redis://:a#b@cache:6379":                       "percent-encoded",
		"https://":                                      "no host",
	} {
		got := URLProblem(v)
		if (want == "") != (got == "") || !strings.Contains(got, want) {
			t.Errorf("URLProblem(%q) = %q, want %q", v, got, want)
		}
	}
}

func TestCheckValue_AnEmptyValueIsNotChecked(t *testing.T) {
	for _, k := range []string{"W17_FIELD_KEYS", "W17_ENV", "APP_GATEWAY_UPLOAD_FILES_ROOT", "APP_DPOP_NONCE_KEY"} {
		if p := Value(k, "", nil); p != "" {
			t.Errorf("Value(%s, \"\") = %q, want none", k, p)
		}
	}
}
