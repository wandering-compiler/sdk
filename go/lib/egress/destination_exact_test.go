package egress

import (
	"net/url"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/egress/wire"
	w17pb "github.com/wandering-compiler/sdk/go/pb/w17"
)

// TestTarget_AnOperationAtTheRootIsTheDestinationItself — a webhook goes to
// the URL the customer registered, not to it with a slash appended (which many
// servers answer with 404 or a redirect the client does not follow; an adopter,
// 2026-11-29). Every other operation still appends its path, and a DSN's base
// is unchanged.
func TestTarget_AnOperationAtTheRootIsTheDestinationItself(t *testing.T) {
	dest := func(raw string) callEnv {
		t.Helper()
		d, err := To(raw)
		if err != nil {
			t.Fatalf("To(%q): %v", raw, err)
		}
		return callEnv{base: d.base, exact: d.exact}
	}
	dsnBase, _ := url.Parse("https://api.example.com/v2")
	c := &caller{dsn: &DSN{}}
	for _, tc := range []struct {
		name string
		cv   callEnv
		path string
		q    url.Values
		want string
	}{
		{"registered, no slash", dest("https://shop.example/hooks/orders"), "/", nil, "https://shop.example/hooks/orders"},
		{"registered with a slash", dest("https://shop.example/hooks/orders/"), "/", nil, "https://shop.example/hooks/orders/"},
		{"a bare host", dest("https://shop.example"), "/", nil, "https://shop.example"},
		{"an escaped path, as given", dest("https://shop.example/hooks/a%2Fb"), "/", nil, "https://shop.example/hooks/a%2Fb"},
		{"the query still goes", dest("https://shop.example/hooks/orders"), "/", url.Values{"v": {"1"}}, "https://shop.example/hooks/orders?v=1"},
		{"another operation appends", dest("https://shop.example/hooks/orders/"), "/events", nil, "https://shop.example/hooks/orders/events"},
		{"a DSN's base is unchanged", callEnv{base: dsnBase}, "/", nil, "https://api.example.com/v2/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, err := c.target(&w17pb.EgressCall{Path: tc.path}, &wire.Request{Query: tc.q}, tc.cv)
			if err != nil {
				t.Fatal(err)
			}
			if got := u.String(); got != tc.want {
				t.Errorf("target = %s, want %s", got, tc.want)
			}
		})
	}
}
