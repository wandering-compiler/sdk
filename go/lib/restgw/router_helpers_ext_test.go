package restgw_test

import (
	"net/http"
	"sync"

	"github.com/wandering-compiler/sdk/go/lib/httproute"
)

// testRouter is the generated gateway's router (lib/httproute) with the
// GET shorthand these tests register through. It freezes on first use.
type testRouter struct {
	*httproute.Router
	once sync.Once
}

func newTestRouter() *testRouter { return &testRouter{Router: httproute.NewRouter(nil, nil)} }

func (r *testRouter) Get(pattern string, h http.HandlerFunc) { r.Handle(http.MethodGet, pattern, h) }

func (r *testRouter) Post(pattern string, h http.HandlerFunc) { r.Handle(http.MethodPost, pattern, h) }

func (r *testRouter) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.once.Do(func() {
		if err := r.Freeze(); err != nil {
			panic(err)
		}
	})
	r.Router.ServeHTTP(w, req)
}
