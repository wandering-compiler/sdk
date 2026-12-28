package restgw

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"google.golang.org/protobuf/types/known/structpb"
)

// The answer to a credentialed request is private to its caller: no
// Cache-Control of the handler's own → `no-store`; a declared one is kept and
// the answer varies on the credential. An anonymous answer is untouched.
func TestWriteResponse_CredentialedAnswerIsPrivate(t *testing.T) {
	msg, _ := structpb.NewStruct(map[string]any{"owner": "a"})
	for _, c := range []struct {
		name       string
		reqHeader  http.Header
		preset     string // a Cache-Control the handler set itself
		wantCC     string
		wantVaryIn []string
		wantNoVary []string
	}{
		{name: "bearer", reqHeader: http.Header{"Authorization": {"Bearer t"}}, wantCC: "no-store", wantNoVary: []string{"Authorization"}},
		{name: "dpop", reqHeader: http.Header{"Authorization": {"DPoP t"}, "Dpop": {"proof"}}, wantCC: "no-store"},
		{name: "cookie", reqHeader: http.Header{"Cookie": {"s=1"}}, wantCC: "no-store"},
		{name: "API key", reqHeader: http.Header{"X-Api-Key": {"k"}}, wantCC: "no-store"},
		{name: "declared cacheable, API key", reqHeader: http.Header{"X-Api-Key": {"k"}}, preset: "max-age=60",
			wantCC: "max-age=60", wantVaryIn: []string{"X-Api-Key"}},
		{name: "anonymous", reqHeader: http.Header{}, wantCC: "", wantNoVary: []string{"Authorization", "Cookie"}},
		{name: "declared cacheable, bearer", reqHeader: http.Header{"Authorization": {"Bearer t"}}, preset: "private, max-age=60",
			wantCC: "private, max-age=60", wantVaryIn: []string{"Accept", "Authorization"}, wantNoVary: []string{"Cookie"}},
		{name: "declared cacheable, bearer and cookie", reqHeader: http.Header{"Authorization": {"Bearer t"}, "Cookie": {"s=1"}}, preset: "max-age=60",
			wantCC: "max-age=60", wantVaryIn: []string{"Authorization", "Cookie"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/x", nil)
			r.Header = c.reqHeader
			w := httptest.NewRecorder()
			if c.preset != "" {
				w.Header().Set("Cache-Control", c.preset)
			}
			WriteResponse(w, http.StatusOK, msg, r)
			if got := w.Header().Get("Cache-Control"); got != c.wantCC {
				t.Errorf("Cache-Control %q, want %q", got, c.wantCC)
			}
			vary := strings.Join(w.Header().Values("Vary"), ",")
			for _, v := range c.wantVaryIn {
				if !strings.Contains(vary, v) {
					t.Errorf("Vary %q lacks %s", vary, v)
				}
			}
			for _, v := range c.wantNoVary {
				if strings.Contains(vary, v) {
					t.Errorf("Vary %q has %s", vary, v)
				}
			}
		})
	}
}

// The shared no-store value is never changed through one response.
func TestPrivateAnswer_SharedValueUntouched(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/x", nil)
	r.Header.Set("Authorization", "Bearer t")
	h := http.Header{}
	privateAnswer(h, r)
	h.Add("Cache-Control", "private")
	if len(ccNoStore) != 1 || ccNoStore[0] != "no-store" {
		t.Fatalf("the shared value changed: %q", ccNoStore)
	}
}
