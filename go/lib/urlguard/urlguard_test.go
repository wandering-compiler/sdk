package urlguard

import "testing"

func TestFetchableRefuses(t *testing.T) {
	for _, raw := range []string{
		"file:///etc/passwd",
		"gopher://example.com/",
		"ftp://example.com/x",
		"data:text/plain,hi",
		"javascript:alert(1)",
		"//example.com/x",
		"http:example.com",
		"https://user:pass@example.com/",
		"https://user@example.com/",
		"http://localhost/",
		"http://LOCALHOST./",
		"http://api.localhost:8080/",
		"http://127.0.0.1/",
		"http://127.1/",
		"http://2130706433/",
		"http://0177.0.0.1/",
		"http://0x7f.0.0.1/",
		"http://0x7f000001/",
		"http://017700000001/",
		"http://0/",
		"http://0.0.0.0/",
		"http://10.0.0.1/",
		"http://172.16.5.4/",
		"http://192.168.1.1/",
		"http://100.64.0.1/",
		"http://169.254.169.254/latest/meta-data/",
		"http://[::1]/",
		"http://[::]/",
		"http://[0:0:0:0:0:0:0:1]/",
		"http://[::ffff:127.0.0.1]/",
		"http://[::ffff:7f00:1]/",
		"http://[::ffff:169.254.169.254]/",
		"http://[::127.0.0.1]/",
		"http://[64:ff9b::a9fe:a9fe]/",
		"http://[2002:7f00:1::]/",
		"http://[fe80::1%25eth0]/",
		"http://[fd00::1]/",
		"http://[fc00::1]/",
		"http://[ff02::1]/",
		"http://224.0.0.1/",
		"http://255.255.255.255/",
		"http://1.2.3.4.5/",
		"http://256.0.0.1/",
		"http://1.2.3.999/",
		"http://exa mple.com/",
		"http://example.com\\@evil/",
		" http://example.com/",
		"http://example.com/\n",
		"https:///nohost",
	} {
		if Fetchable(raw) {
			t.Errorf("Fetchable(%q) = true, want refused", raw)
		}
	}
}

func TestFetchableAdmits(t *testing.T) {
	for _, raw := range []string{
		"",
		"https://example.com/",
		"http://example.com:8080/feed.xml?x=1",
		"https://8.8.8.8/",
		"https://[2001:4860:4860::8888]/",
		"https://hooks.example.com/w17/events",
		"https://xn--bcher-kva.example/",
		"HTTPS://Example.COM/",
	} {
		if !Fetchable(raw) {
			t.Errorf("Fetchable(%q) = false (%s), want admitted", raw, CheckFetchable(raw))
		}
	}
}

func TestRedirectTarget(t *testing.T) {
	SetRedirectHosts([]string{"app.example.com", "*.shop.example", " Admin.Example.com. ", "*", "localhost"})
	t.Cleanup(func() { SetRedirectHosts(nil) })
	admit := []string{
		"",
		"/",
		"/orders/42?tab=items#top",
		"https://app.example.com/after",
		"https://APP.example.com./x",
		"https://admin.example.com/",
		"https://eu.shop.example/cart",
		"https://app.example.com:8443/",
		"http://localhost:3000/cb",
	}
	refuse := []string{
		"https://evil.example",
		"https://evil.example/https://app.example.com",
		"//evil.example",
		"///evil.example",
		"/\\evil.example",
		"/%2Fevil.example",
		"/%5cevil.example",
		"\\\\evil.example",
		"https:evil.example",
		"https:/evil.example",
		"https:\\\\evil.example",
		"https://app.example.com\\@evil.example/",
		"https://app.example.com@evil.example/",
		"https://user@app.example.com/",
		"http://app.example.com/",
		"https://shop.example/",
		"https://app.example.com.evil.example/",
		"javascript:alert(1)",
		"data:text/html,x",
		"orders/42",
		"evil.example",
		"/\t/evil.example",
		" /x",
		"https://evil.example /",
		"ftp://app.example.com/",
	}
	for _, raw := range admit {
		if !RedirectTarget(raw) {
			t.Errorf("RedirectTarget(%q) = false (%s), want admitted", raw, CheckRedirectTarget(raw))
		}
	}
	for _, raw := range refuse {
		if RedirectTarget(raw) {
			t.Errorf("RedirectTarget(%q) = true, want refused", raw)
		}
	}
}

func TestRedirectTargetFailsClosed(t *testing.T) {
	SetRedirectHosts(nil)
	if RedirectTarget("https://app.example.com/") {
		t.Fatal("an absolute URL passed with no allow-list")
	}
	// A native app's loopback callback (RFC 8252 §7.3) is on no allow-list:
	// a deployment's list names what it serves, never 127.0.0.1. Refused, a
	// CLI login through a redirect_target field failed everywhere.
	for _, raw := range []string{"http://127.0.0.1:53682/callback", "http://[::1]:8080/cb", "http://localhost/cb", "https://127.0.0.1:9000/cb"} {
		if !RedirectTarget(raw) {
			t.Errorf("RedirectTarget(%q) = false (%s), want a loopback callback admitted", raw, CheckRedirectTarget(raw))
		}
	}
	for _, raw := range []string{"http://127.0.0.1.evil.example/cb", "http://user@127.0.0.1/cb", "http://10.0.0.1/cb", "https://169.254.169.254/"} {
		if RedirectTarget(raw) {
			t.Errorf("RedirectTarget(%q) = true, want refused", raw)
		}
	}
	if !RedirectTarget("/x") {
		t.Fatal("a relative path refused with no allow-list")
	}
}

func TestRedirectHostsFromEnv(t *testing.T) {
	t.Setenv(RedirectHostsEnv, "a.example, *.b.example")
	l := parseHosts([]string{"a.example", " *.b.example"})
	if !l.allows("a.example") || !l.allows("x.b.example") || l.allows("b.example") || l.allows("c.example") {
		t.Fatalf("parseHosts: %+v", l)
	}
}
