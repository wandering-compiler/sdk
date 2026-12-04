package restgw

import (
	"testing"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/dynamicpb"
)

// A number on the URL is read as the same number in a JSON body: every JSON
// number the body takes (1e2, 1.0, -0) the URL takes with the same value,
// and every spelling the body refuses (07, +7, 1.5, " 7") the URL refuses —
// the dialect promises one set of values for both. Two departures, both
// towards RFC 8259: whitespace is no part of a JSON number (a body's is
// between tokens), so a URL value carrying it is refused; and a dangling
// exponent ("1e", "0.0e"), which the body decoder's scanner lets through, is
// not a JSON number and is refused on the URL.
func TestSetEnumField_NumberSpellingsAreTheBodys(t *testing.T) {
	md := enumFieldDescriptor(t)
	for _, raw := range []string{" 7", "7 "} {
		if err := SetEnumField(dynamicpb.NewMessage(md), "status", raw); err == nil {
			t.Errorf("%q: accepted on the URL", raw)
		}
	}
	for _, raw := range []string{"1", "3", "7", "-1", "0", "-0", "1e2", "1.0", "1E0", "07", "+7", "1.5", "0x7", "2147483648", "1e10", "1.0000000000000001", "1e400", "-2147483648", "21474836.47e2", "1e999999999", "0e999999999", "-0.0e-99999", "OPEN", "open", ""} {
		body := dynamicpb.NewMessage(md)
		bodyErr := protojson.Unmarshal([]byte(`{"status":`+jsonToken(raw)+`}`), body)
		url := dynamicpb.NewMessage(md)
		urlErr := SetEnumField(url, "status", raw)
		if (bodyErr == nil) != (urlErr == nil) {
			t.Errorf("%q: body err = %v, URL err = %v; want the same verdict", raw, bodyErr, urlErr)
			continue
		}
		if bodyErr != nil {
			continue
		}
		fd := md.Fields().ByName("status")
		if b, u := body.Get(fd).Enum(), url.Get(fd).Enum(); b != u {
			t.Errorf("%q: body reads %d, URL %d", raw, b, u)
		}
	}
}

// jsonToken writes raw as the JSON body would carry it: a name as a string,
// anything else verbatim (a number token, or the bad spelling itself).
func jsonToken(raw string) string {
	for _, c := range raw {
		if (c < '0' || c > '9') && c != '-' && c != '+' && c != '.' && c != 'e' && c != 'E' && c != ' ' && c != 'x' {
			return `"` + raw + `"`
		}
	}
	if raw == "" {
		return `""`
	}
	return raw
}
