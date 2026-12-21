package restgw_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"

	"github.com/wandering-compiler/sdk/go/lib/restgw"
)

// A body is decoded only in a format the gateway has a decoder for. Every
// other media type — and a body that names none — is refused with 415 before
// the body is read: text/plain and an untyped body are CORS-simple, so
// decoding them as JSON accepted a JSON request a browser had never
// preflighted.
func TestDecodeRequest_RefusesAMediaTypeWithNoDecoder(t *testing.T) {
	for _, ct := range []string{
		"text/plain",
		"text/plain; charset=utf-8",
		"application/xml",
		"text/xml",
		"application/yaml",
		"multipart/form-data; boundary=x",
		"application/octet-stream",
		"application/+json", // a suffix with no subtype is no +json type
		"text/json",
		"", // a body with no Content-Type
	} {
		t.Run(ct, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader(`{"name":"a"}`))
			if ct != "" {
				r.Header.Set("Content-Type", ct)
			}
			msg := &descriptorpb.FileDescriptorProto{}
			err := restgw.DecodeRequest(r, msg)
			var me *restgw.UnsupportedMediaTypeError
			if !errors.As(err, &me) {
				t.Fatalf("DecodeRequest(%q) = %v, want *UnsupportedMediaTypeError", ct, err)
			}
			if msg.GetName() != "" {
				t.Fatalf("the refused body was decoded anyway: %q", msg.GetName())
			}
			w := httptest.NewRecorder()
			restgw.WriteDecodeError(context.Background(), w, err)
			if w.Code != http.StatusUnsupportedMediaType {
				t.Fatalf("status %d, want 415", w.Code)
			}
			var env struct {
				Error struct {
					Code    string `json:"code"`
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
				t.Fatalf("envelope: %v (%s)", err, w.Body)
			}
			if env.Error.Code != "INVALID_ARGUMENT" {
				t.Errorf("code %q, want INVALID_ARGUMENT", env.Error.Code)
			}
			if ct != "" && strings.Contains(w.Body.String(), strings.SplitN(ct, ";", 2)[0]) {
				t.Errorf("the envelope echoes the media type back: %s", w.Body)
			}
		})
	}
}

// The formats the gateway decodes keep decoding: JSON and every
// application/*+json type, protobuf under both spellings, an HTML form.
func TestDecodeRequest_DecodesTheFormatsItHasADecoderFor(t *testing.T) {
	for _, tc := range []struct{ ct, body string }{
		{"application/json", `{"name":"a"}`},
		{"application/json; charset=utf-8", `{"name":"a"}`},
		{"Application/JSON", `{"name":"a"}`},
		{"application/merge-patch+json", `{"name":"a"}`},
		{"application/vnd.acme.v1+json", `{"name":"a"}`},
		{"application/x-www-form-urlencoded", `name=a`},
		{"application/protobuf", "\x0a\x01a"},
		{"application/x-protobuf", "\x0a\x01a"},
	} {
		t.Run(tc.ct, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader(tc.body))
			r.Header.Set("Content-Type", tc.ct)
			msg := &descriptorpb.FileDescriptorProto{}
			if err := restgw.DecodeRequest(r, msg); err != nil {
				t.Fatalf("DecodeRequest(%q): %v", tc.ct, err)
			}
			if msg.GetName() != "a" {
				t.Fatalf("name %q, want a", msg.GetName())
			}
		})
	}
}

// A request with no body has nothing to decode, so its header is never a
// reason to refuse it: a GET, or a POST of an empty request, whatever
// Content-Type a client attached.
func TestDecodeRequest_ABodilessRequestIsNeverRefusedForItsType(t *testing.T) {
	for _, ct := range []string{"", "text/plain", "application/xml"} {
		r := httptest.NewRequest(http.MethodPost, "/x", http.NoBody)
		if ct != "" {
			r.Header.Set("Content-Type", ct)
		}
		if err := restgw.DecodeRequest(r, &structpb.Struct{}); err != nil {
			t.Errorf("DecodeRequest(no body, %q) = %v, want nil", ct, err)
		}
		g := httptest.NewRequest(http.MethodGet, "/x", nil)
		if ct != "" {
			g.Header.Set("Content-Type", ct)
		}
		if err := restgw.DecodeRequest(g, &structpb.Struct{}); err != nil {
			t.Errorf("DecodeRequest(GET, %q) = %v, want nil", ct, err)
		}
	}
}

// The refusal comes before the read: a body of a refused type is not
// consumed (a 10 MiB text/plain upload costs the gateway nothing).
func TestDecodeRequest_ARefusedBodyIsNotRead(t *testing.T) {
	body := &countingReader{r: strings.NewReader(strings.Repeat("x", 4096))}
	r := httptest.NewRequest(http.MethodPost, "/x", body)
	r.ContentLength = 4096
	r.Header.Set("Content-Type", "text/plain")
	if err := restgw.DecodeRequest(r, &structpb.Struct{}); err == nil {
		t.Fatal("text/plain decoded")
	}
	if body.n != 0 {
		t.Fatalf("%d bytes of the refused body were read", body.n)
	}
}

type countingReader struct {
	r io.Reader
	n int
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += n
	return n, err
}
