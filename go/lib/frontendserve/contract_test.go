package frontendserve

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestContract(t *testing.T) {
	refuse := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "no", http.StatusNotFound)
	})
	h := Contract(refuse, "abc123")
	for range 2 {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/gone", nil))
		if got := rec.Header().Get(ContractHeader); got != "abc123" || rec.Code != http.StatusNotFound {
			t.Fatalf("status %d, %s %q: an error must name the contract too", rec.Code, ContractHeader, got)
		}
		rec.Header().Add(ContractHeader, "x") // must not reach the next response
	}
	rec := httptest.NewRecorder()
	Contract(refuse, "").ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if _, set := rec.Header()[contractKey]; set {
		t.Fatal("a gateway without a digest sent the header")
	}
}
