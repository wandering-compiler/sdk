package egress

import (
	"strings"
	"testing"
)

// A fixed header is read per name, canonical, every value kept; the headers
// the runtime writes, the API key's header, a bad name and a value that
// would split the header are refused.
func TestParseDSN_Headers(t *testing.T) {
	d, err := ParseDSN("https://api.example.com/v3?header.user-agent=Acme+%28ops%40example.com%29&header.X-Trace=a&header.X-Trace=b")
	if err != nil {
		t.Fatal(err)
	}
	if got := d.Headers.Get("User-Agent"); got != "Acme (ops@example.com)" {
		t.Errorf("User-Agent = %q", got)
	}
	if got := d.Headers.Values("X-Trace"); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("X-Trace = %q, want both values in order", got)
	}
	if strings.Contains(d.String(), "Acme") {
		t.Errorf("String() = %q prints a header value", d.String())
	}
	for _, bad := range []string{
		"https://a.example.com?header.Authorization=x",
		"https://a.example.com?header.content-type=x",
		"https://a.example.com?header.Host=x",
		"https://a.example.com?auth=api_key&key=k&header.x-api-key=x",
		"https://a.example.com?auth=api_key&key=k&key_name=X-Key&header.X-Key=x",
		"https://a.example.com?header.a%20b=x",
		"https://a.example.com?header.=x",
		"https://a.example.com?header.X-A=",
		"https://a.example.com?header.X-A=a%0D%0AX-B:%20b",
	} {
		if _, err := ParseDSN(bad); err == nil {
			t.Errorf("ParseDSN(%q) accepted", bad)
		}
	}
	// The API key's header is free once the key goes in the query.
	if _, err := ParseDSN("https://a.example.com?auth=api_key&key=k&in=query&key_name=k&header.X-API-Key=x"); err != nil {
		t.Errorf("a key in the query refused header.X-API-Key: %v", err)
	}
	// A dynamic DSN takes fixed headers too.
	if d, err := ParseDSN("dynamic?header.User-Agent=w17"); err != nil || d.Headers.Get("User-Agent") != "w17" {
		t.Errorf("dynamic: %v, %v", d, err)
	}
}

// Fakturoid wants its User-Agent on every request, the token request
// included: a fixed header reaches both.
func TestOAuth2CC_FixedHeadersReachTheCallAndTheTokenRequest(t *testing.T) {
	ok := reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`}
	up, ts, call := oauthServe(t, false, "&header.User-Agent=Acme+%28ops%40example.com%29", ok)
	if err := call(nil, "GetOrdersByOrderId", `{"orderId":"o1"}`); err != nil {
		t.Fatal(err)
	}
	const want = "Acme (ops@example.com)"
	if got := ts.headers[0].Get("User-Agent"); got != want {
		t.Errorf("token request User-Agent = %q, want %q", got, want)
	}
	if got := ts.headers[0].Get("Content-Type"); got != "application/x-www-form-urlencoded" {
		t.Errorf("token request Content-Type = %q", got)
	}
	last := up.reqs[len(up.reqs)-1]
	if got := last.Header.Get("User-Agent"); got != want {
		t.Errorf("call User-Agent = %q, want %q", got, want)
	}
	if got := last.Header.Get("Authorization"); got != "Bearer tok1" {
		t.Errorf("call Authorization = %q", got)
	}
}
