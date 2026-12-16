package restgw

import (
	"mime"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// legacyHasWholeBody is hasWholeBody as it was before the multipart check
// stopped calling mime.ParseMediaType on every request: the reference the
// differential tests hold the new check to.
func legacyHasWholeBody(r *http.Request) bool {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return false
	}
	if strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		return false
	}
	if mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err == nil && strings.HasPrefix(mt, "multipart/") {
		return false
	}
	return true
}

// contentTypeCorpus is Content-Type values the multipart decision must
// answer exactly as mime.ParseMediaType did, malformed ones included: a
// value ParseMediaType refused counted as NOT multipart.
var contentTypeCorpus = []string{
	"",
	" ",
	"\t",
	";",
	"application/json",
	"application/json; charset=utf-8",
	"APPLICATION/JSON",
	"text/plain",
	"multipart/form-data",
	"multipart/form-data; boundary=abc",
	"multipart/form-data; boundary=\"a b c\"",
	"multipart/form-data;boundary=abc",
	"Multipart/Form-Data; Boundary=abc",
	"MULTIPART/MIXED",
	"  multipart/form-data  ; boundary=x",
	"\tmultipart/related\t",
	"multipart/",
	"multipart/ ",
	"multipart/;boundary=x",
	"multipart",
	"multipart; boundary=x",
	"multipartform-data",
	"multipart/form-data/extra",
	"multipart/form data",
	"multipart/form-data; boundary",
	"multipart/form-data; =x",
	"multipart/form-data; boundary=x; boundary=y",
	"multipart/form-data; boundary=\"unterminated",
	"multipart/form-data; boundary=a\"b",
	"multipart/form-data; title*=utf-8''%e2%82%ac",
	"multipart/form-data; title*0=a; title*1=b",
	"multipart/form-data; ;",
	"multipart/form-data;;boundary=x",
	"multipart/(comment)",
	"multipart/@",
	"multipart/form-data\x00",
	"multipart/form-dat\xff",
	"MULTİPART/FORM-DATA",
	"multıpart/form-data",
	" multipart/form-data",
	"multipart/form-data ",
	" multipart/mixed",
	"Kultipart/form-data",
	"/multipart",
	"/",
	"garbage",
	"@@@",
	"a/b/c",
	"text/html; charset=\"utf-8\"",
	"application/x-www-form-urlencoded",
	"multipart/x-mixed-replace; boundary=--frame",
}

func requestWithContentType(ct string, present bool) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
	if present {
		r.Header.Set("Content-Type", ct)
	} else {
		r.Header.Del("Content-Type")
	}
	return r
}

// The multipart check decides exactly what mime.ParseMediaType decided, for
// every value of the corpus — well-formed, malformed, non-ASCII.
func TestHasWholeBody_SameDecisionAsParseMediaType(t *testing.T) {
	for _, ct := range contentTypeCorpus {
		r := requestWithContentType(ct, true)
		if got, want := hasWholeBody(r), legacyHasWholeBody(r); got != want {
			t.Errorf("Content-Type %q: hasWholeBody = %v, ParseMediaType decided %v", ct, got, want)
		}
	}
	r := requestWithContentType("", false)
	if got, want := hasWholeBody(r), legacyHasWholeBody(r); got != want {
		t.Errorf("no Content-Type: hasWholeBody = %v, ParseMediaType decided %v", got, want)
	}
}

// FuzzHasWholeBody_SameDecisionAsParseMediaType holds the new multipart
// check to the old one over arbitrary Content-Type values (the corpus is
// the seed set, run by every go test).
func FuzzHasWholeBody_SameDecisionAsParseMediaType(f *testing.F) {
	for _, ct := range contentTypeCorpus {
		f.Add(ct)
	}
	f.Fuzz(func(t *testing.T, ct string) {
		r := httptest.NewRequest(http.MethodPost, "/x", strings.NewReader("{}"))
		r.Header["Content-Type"] = []string{ct}
		if got, want := hasWholeBody(r), legacyHasWholeBody(r); got != want {
			t.Errorf("Content-Type %q: hasWholeBody = %v, ParseMediaType decided %v", ct, got, want)
		}
	})
}

// deadlineWriter sets read deadlines itself, as net/http's own writers
// (HTTP/1 and HTTP/2) do.
type deadlineWriter struct {
	http.ResponseWriter
	set int
}

func (w *deadlineWriter) SetReadDeadline(time.Time) error { w.set++; return nil }

// unwrappingWriter is a middleware's wrapper that reaches the writer
// below through Unwrap, as http.ResponseController expects.
type unwrappingWriter struct{ http.ResponseWriter }

func (w *unwrappingWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// The deadline reaches the writer that sets it, also through a chain of
// Unwrap wrappers (http.ResponseController's rule), and a writer that
// cannot set one is left alone.
func TestBodyReadDeadline_SetsThroughUnwrap(t *testing.T) {
	h := BodyReadDeadline(time.Minute)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	direct := &deadlineWriter{ResponseWriter: httptest.NewRecorder()}
	h.ServeHTTP(direct, requestWithContentType("application/json", true))
	if direct.set != 1 {
		t.Errorf("direct writer: deadline set %d times, want 1", direct.set)
	}
	inner := &deadlineWriter{ResponseWriter: httptest.NewRecorder()}
	h.ServeHTTP(&unwrappingWriter{&unwrappingWriter{inner}}, requestWithContentType("application/json", true))
	if inner.set != 1 {
		t.Errorf("wrapped writer: deadline set %d times, want 1", inner.set)
	}
	multipart := &deadlineWriter{ResponseWriter: httptest.NewRecorder()}
	h.ServeHTTP(multipart, requestWithContentType("multipart/form-data; boundary=x", true))
	if multipart.set != 0 {
		t.Errorf("multipart upload: deadline set %d times, want 0", multipart.set)
	}
	h.ServeHTTP(httptest.NewRecorder(), requestWithContentType("application/json", true)) // no deadline support: no panic
}

// The body-deadline step of a JSON request allocates nothing: no
// http.ResponseController (the writer's own SetReadDeadline is found
// without one, through Unwrap wrappers too) and no media-type parameter
// map to ask whether the body is multipart.
func TestBodyReadDeadline_Allocations(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector's instrumentation allocates")
	}
	h := BodyReadDeadline(time.Minute)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	req := requestWithContentType("application/json; charset=utf-8", true)
	for name, w := range map[string]http.ResponseWriter{
		"direct":     &deadlineWriter{ResponseWriter: httptest.NewRecorder()},
		"unwrapped":  &unwrappingWriter{&deadlineWriter{ResponseWriter: httptest.NewRecorder()}},
		"no-support": httptest.NewRecorder(),
	} {
		allocs := testing.AllocsPerRun(200, func() { h.ServeHTTP(w, req) })
		t.Logf("%s: allocs per request: %.0f", name, allocs)
		if allocs != 0 {
			t.Errorf("%s: body-deadline step allocates %.0f per request, want 0", name, allocs)
		}
	}
}

// net/http's own writer sets read deadlines itself, so a server's request
// reaches the deadline without an http.ResponseController or an Unwrap.
func TestBodyReadDeadline_ServerWriterSetsDeadlineDirectly(t *testing.T) {
	ok := make(chan bool, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, direct := w.(readDeadliner)
		ok <- direct
	}))
	defer srv.Close()
	resp, err := http.Post(srv.URL, "application/json", strings.NewReader("{}"))
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !<-ok {
		t.Fatal("net/http's ResponseWriter does not set read deadlines itself")
	}
}
