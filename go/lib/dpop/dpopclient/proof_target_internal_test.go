package dpopclient

import (
	"net/url"
	"testing"
)

// A request sent with its path byte for byte (url.URL.Opaque, as a raw
// caller sends one) prints as "http:/path" — no host, so the proof's htu was
// refused before the request left ("want scheme://host"). Its proof names
// scheme://host + that path; any other URL is named as it prints.
func TestProofTarget(t *testing.T) {
	opaque := &url.URL{Scheme: "http", Host: "gw:8080", Opaque: "/staff/v1/notes", RawQuery: "a=1"}
	if got, want := proofTarget(opaque), "http://gw:8080/staff/v1/notes?a=1"; got != want {
		t.Errorf("opaque path: %q, want %q", got, want)
	}
	abs := &url.URL{Scheme: "http", Host: "gw:8080", Opaque: "//gw:8080/x"}
	if got := proofTarget(abs); got != abs.String() {
		t.Errorf("absolute-form opaque: %q, want %q", got, abs.String())
	}
	plain, _ := url.Parse("https://api.example/v1/items/1?x=2")
	if got := proofTarget(plain); got != plain.String() {
		t.Errorf("plain URL: %q", got)
	}
}
