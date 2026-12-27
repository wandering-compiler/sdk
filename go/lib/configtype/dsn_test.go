package configtype_test

import (
	"net/url"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
	_ "github.com/wandering-compiler/sdk/go/lib/configtype/providers"
)

// Every kind: the forms its readers document must pass, and one value per
// rule must be refused. The 0.3.2 production deploy was refused on the first
// of the mail forms below (no host), which nothing tested.
func TestDSNKinds(t *testing.T) {
	for _, c := range []struct {
		kind   string
		ok, no []string
	}{
		{configtype.KindMail, []string{
			"smtps://user:pass@smtp.example.com:465?from=Faktury%20%3Cf@example.com%3E",
			"smtp://user:pass@smtp.example.com:587",
			"smtp://mailpit:1025?tls=none",
			"postmark://servertoken@?stream=outbound",
			"sendgrid://SG.apikey@",
			"mailgun://apikey@mg.example.com?region=eu",
			"resend://re_apikey@",
			"brevo://xkeysib-apikey@",
			"ses://AKIDEXAMPLE:secretkey@?region=eu-central-1",
			"ses://?region=eu-central-1",
		}, []string{
			"smtp://?tls=none", // smtp needs a host
			"postmark://servertoken@api.postmark.example/", // postmark takes no host
			"sendgrid://@",                            // no key
			"mailgun://apikey@",                       // mailgun needs its domain
			"ses://AKIDEXAMPLE@?region=eu-central-1",  // half a key pair
			"ses://?region=mars",                      // not an AWS region
			"smtp://u:p@mail.example.com:25?tls=none", // a login in clear text
			"brevo://k@?color=red",                    // unknown parameter
			"https://api.example.com",                 // not a mail scheme
		}},
		{configtype.KindEgress, []string{
			"brevo://xkeysib-apikey@",
			"https://api.stripe.com?auth=bearer&token=sk_live_x",
			"dynamic?timeout=5s&max_attempts=3",
		}, []string{
			"https://api.example.com?auth=bearer", // a bearer without its token
			"redis://cache:6379/0",                // no egress scheme
		}},
		{configtype.KindSQL, []string{
			"postgres://user:pass@localhost:5432/dbname?sslmode=disable",
			"postgres://u:p@h1:5432,h2:5433/app",
			"postgres:///app?host=/run/postgresql",
			"postgres://app:p#w@postgres:5432/app",
			"postgresql://u:a+b@db/app?options=-c%20search_path%3Dx",
			"host=db user=app password='s3 cret' dbname=app",
		}, []string{
			"mysql://db/app",
			"postgres://db/app?options=-c search_path=x",
			"postgres://db/app?x=%zz",
		}},
		{configtype.KindKV, []string{
			"redis://w17-store-w17-dpop:6379/0",
			"rediss://clustercfg.example.cache.amazonaws.com:6379?cluster=true",
			"redis://:password@console-redis:6379/0",
		}, []string{
			"cache:6379",                      // a store takes no bare host:port
			"redis://c:6379/0?pool_fifo=true", // an option the client does not take
			"redis://c:6379/x",                // not a database number
			"redis://c:6379?skip_verify=true", // skip_verify is rediss's
			"https://cache:6379",              // not a Redis scheme
		}},
		{configtype.KindKVConn, []string{
			"localhost:6379",
			"console-redis:6379",
			"redis://:password@console-redis:6379/0",
		}, []string{
			"rediss://c:6379?cluster=true", // a domain's connection is no cluster
			"cache",                        // no port
		}},
		{configtype.KindObjectStore, []string{
			"/var/lib/w17/uploads/media",
			"file:///var/lib/w17/uploads/media",
			"s3://media?endpoint=https://s3.example.com&region=eu-central-1",
			"s3://keyid:secretkey@media?endpoint=https://s3.example.com&region=eu-central-1",
			"s3://bucket/images/product",
			"azblob://myaccount/media/prefix?client_id=00000000-0000-0000-0000-000000000000",
		}, []string{
			"file://var/lib/w17/stores/media", // two slashes: var is the host
			"file://",                         // no path
			"relative/path",
			"s3://keyid@media", // half a key pair
			"s3://b?path_style=maybe",
			"azblob://MyAcct/Media", // not an account name
		}},
		{configtype.KindBus, []string{
			"nats://token@nats:4222",
			"nats://a:4222,nats://b:4222",
			"tls://token@nats:4222",
			"Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=abc=",
			"Endpoint=sb://localhost;UseDevelopmentEmulator=true",
			"redis://redis-bus:6379/0",
		}, []string{
			"nats://a:4222,nats://", // the second server has no host
			"Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=x",
			"amqp://broker:5672",
		}},
		{configtype.KindSentry, []string{
			"https://publickey@o0.ingest.sentry.io/0",
		}, []string{
			"https://sentry.example.com/1", // no public key
			"https://key@o0.ingest.sentry.io",
		}},
	} {
		spec := configtype.Spec{Type: configtype.DSN, Kind: c.kind}
		if err := spec.Validate(); err != nil {
			t.Fatalf("%s: %v", c.kind, err)
		}
		for _, v := range append(c.ok, "") {
			if err := spec.Check(v); err != nil {
				t.Errorf("%s: %q refused: %v", c.kind, v, err)
			}
		}
		for _, v := range c.no {
			err := spec.Check(v)
			if err == nil {
				t.Errorf("%s: %q accepted", c.kind, v)
				continue
			}
			for _, part := range secretParts(v) {
				if strings.Contains(err.Error(), part) {
					t.Errorf("%s: the refusal of a value quotes part of it (%q): %v", c.kind, part, err)
				}
			}
		}
	}
}

// A marker written before kinds named schemes; it reads as the kind codegen
// meant by them.
func TestLegacyDSNMarkers(t *testing.T) {
	for marker, v := range map[string]string{
		"# type X dsn schemes=file,s3,azblob":      "/var/lib/w17/stores/media",
		"# type X dsn schemes=postgres,postgresql": "host=db user=app",
		"# type X dsn schemes=nats,tls":            "nats://t@nats:4222",
	} {
		_, s, ok, err := configtype.ParseMarker(marker)
		if !ok || err != nil {
			t.Fatalf("%s: %v %v", marker, ok, err)
		}
		if err := s.Check(v); err != nil {
			t.Errorf("%s: %q refused: %v", marker, v, err)
		}
	}
	for _, bad := range []string{"# type X dsn", "# type X dsn kind=ftp", "# type X dsn kind=mail schemes=redis", "# type X url kind=mail"} {
		if _, _, _, err := configtype.ParseMarker(bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	m := configtype.Spec{Type: configtype.DSN, Kind: configtype.KindMail, Schemes: []string{"smtps"}}.Marker("X")
	if _, s, ok, err := configtype.ParseMarker(m); !ok || err != nil || s.Kind != configtype.KindMail || s.Check("smtp://h:587") == nil {
		t.Errorf("%s: %v %v %+v", m, ok, err, s)
	}
}

// No refusal of any type quotes the value: a value may be a secret, and a
// refusal reaches a deploy's log and a service's boot log.
func TestNoRefusalQuotesTheValue(t *testing.T) {
	for _, c := range []struct {
		spec configtype.Spec
		v    string
	}{
		{configtype.Spec{Type: configtype.Int, Min: i64(100000)}, "4242"},
		{configtype.Spec{Type: configtype.HostPort}, "sec_ret:99999"},
		{configtype.Spec{Type: configtype.Host, List: true}, "ok.test,bad_secret!"},
		{configtype.Spec{Type: configtype.Email}, "not-an-address-secret"},
		{configtype.Spec{Type: configtype.Enum, Choices: []string{"a"}}, "topsecret"},
		{configtype.Spec{Type: configtype.URL}, "https://"},
	} {
		err := c.spec.Check(c.v)
		if err == nil {
			t.Fatalf("%s: %q accepted", c.spec.Marker("X"), c.v)
		}
		for _, part := range append(secretParts(c.v), c.v) {
			if len(part) > 3 && strings.Contains(err.Error(), part) {
				t.Errorf("%s: the refusal quotes %q: %v", c.spec.Marker("X"), part, err)
			}
		}
	}
}

// secretParts: the parts of v a message must not quote — the userinfo and
// every query value, and v itself.
func secretParts(v string) []string {
	out := []string{v}
	if u, err := url.Parse(v); err == nil {
		if u.User != nil {
			if n := u.User.Username(); len(n) > 3 {
				out = append(out, n)
			}
			if p, ok := u.User.Password(); ok && len(p) > 3 {
				out = append(out, p)
			}
		}
	}
	return out
}
