package egress

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// A plain-XML REST call end to end: it asks for XML, decodes the root's
// content, fills a response header field — and an upstream that answers
// something else is an undecodable body, not a success.
func TestCall_PlainXMLResponse(t *testing.T) {
	src, err := os.ReadFile("wire/testdata/feature_xml.proto")
	if err != nil {
		t.Fatal(err)
	}
	fd := compile("clients/feature_xml/feature_xml.proto", string(src))
	s := fd.Services().ByName("FeatureXmlApi")
	m := s.Methods().ByName("GetDaily")

	body := `<?xml version="1.0"?><gesmes:Envelope xmlns:gesmes="http://www.gesmes.org/xml/2002-08-01" xmlns="http://www.ecb.int/vocabulary/2002-08-01/eurofxref"><Cube><Cube time="2026-12-23"><Cube currency="USD" rate="1.0678"/></Cube></Cube></gesmes:Envelope>`
	var accept string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		accept = r.Header.Get("Accept")
		w.Header().Set("Content-Type", "text/xml")
		w.Header().Set("Date", "Wed, 23 Dec 2026 15:00:00 GMT")
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	dsn, err := ParseDSN(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	conn := inprocgrpc.New()
	if err := RegisterClient(conn, s, "", dsn); err != nil {
		t.Fatal(err)
	}
	path := "/clients.feature_xml.FeatureXmlApi/GetDaily"
	out := dynamicpb.NewMessage(m.Output())
	if err := conn.Invoke(context.Background(), path, dynamicpb.NewMessage(m.Input()), out); err != nil {
		t.Fatal(err)
	}
	if accept != "application/xml, text/xml" {
		t.Errorf("Accept = %q", accept)
	}
	get := func(m protoreflect.Message, n string) protoreflect.Value {
		return m.Get(m.Descriptor().Fields().ByName(protoreflect.Name(n)))
	}
	if got := get(out, "date").String(); got != "Wed, 23 Dec 2026 15:00:00 GMT" {
		t.Errorf("date header field = %q", got)
	}
	day := get(get(out, "cube").Message(), "days").List().Get(0).Message()
	usd := get(day, "cube").List().Get(0).Message()
	if get(usd, "rate").Float() != 1.0678 {
		t.Errorf("USD rate = %v", get(usd, "rate").Float())
	}

	body = `{"not":"xml"}`
	err = conn.Invoke(context.Background(), path, dynamicpb.NewMessage(m.Input()), dynamicpb.NewMessage(m.Output()))
	if err == nil || info(t, err).Reason != ReasonUndecodable {
		t.Errorf("a JSON answer: err = %v, want %s", err, ReasonUndecodable)
	}
}
