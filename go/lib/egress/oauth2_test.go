package egress

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// tokenServer is a fake token endpoint: it records every token request and
// answers with the next scripted reply (a token numbered by the request,
// valid an hour, when nothing is scripted).
type tokenServer struct {
	mu      sync.Mutex
	forms   []url.Values
	basics  []string
	headers []http.Header
	replies []reply
	gate    chan struct{} // when set, every request waits for it
}

func (ts *tokenServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if ts.gate != nil {
		<-ts.gate
	}
	b, _ := io.ReadAll(r.Body)
	f, _ := url.ParseQuery(string(b))
	u, p, _ := r.BasicAuth()
	ts.mu.Lock()
	ts.forms = append(ts.forms, f)
	ts.basics = append(ts.basics, u+":"+p)
	ts.headers = append(ts.headers, r.Header.Clone())
	n := len(ts.forms)
	rep := reply{status: 200, body: `{"access_token":"tok` + strconv.Itoa(n) + `","token_type":"Bearer","expires_in":3600}`}
	if len(ts.replies) > 0 {
		rep, ts.replies = ts.replies[0], ts.replies[1:]
	}
	ts.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(rep.status)
	_, _ = io.WriteString(w, rep.body)
}

func (ts *tokenServer) requests() int {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	return len(ts.forms)
}

// oauthServe registers the shop client (per-call when perCall) against a
// fake upstream and token endpoint, behind an oauth2_cc DSN with extra.
func oauthServe(t *testing.T, perCall bool, extra string, replies ...reply) (*upstream, *tokenServer, func(cred *Credential, method, in string) error) {
	t.Helper()
	takeSlept()
	up := &upstream{t: t, replies: replies}
	srv := httptest.NewServer(up)
	t.Cleanup(srv.Close)
	ts := &tokenServer{}
	tsrv := httptest.NewServer(ts)
	t.Cleanup(tsrv.Close)
	s := svc
	creds := "client_id=app&client_secret=s%26cret"
	if perCall {
		s = shopWith(t, "per_call_credential: true")
		creds = "client_id=per_call"
	}
	conn, err := register(t, s, srv.URL+"/v2?auth=oauth2_cc&token_url="+url.QueryEscape(tsrv.URL+"/oauth/token")+"&"+creds+extra)
	if err != nil {
		t.Fatal(err)
	}
	call := func(cred *Credential, method, in string) error {
		cc := Bind(conn, nil, cred)
		if cred == nil {
			return conn.Invoke(context.Background(), svcPath+method, msgOf(t, s, method, in), outOf(s, method))
		}
		return cc.Invoke(context.Background(), svcPath+method, msgOf(t, s, method, in), outOf(s, method))
	}
	return up, ts, call
}

// The DSN's client trades its id and secret once, sends the token as a
// bearer, and asks again only when the token is due for renewal.
func TestOAuth2CC_TheTokenIsFetchedOnceAndRenewedAheadOfExpiry(t *testing.T) {
	ok := reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`}
	up, ts, call := oauthServe(t, false, "&scope=invoices+read&audience=api&token_param.application_id=42", ok, ok, ok)
	t.Cleanup(func() { now = time.Now })
	clock := time.Now()
	now = func() time.Time { return clock }

	for range 2 {
		if err := call(nil, "GetOrdersByOrderId", `{"orderId":"o1"}`); err != nil {
			t.Fatal(err)
		}
	}
	if ts.requests() != 1 {
		t.Fatalf("token requests = %d, want 1 for two calls", ts.requests())
	}
	f := ts.forms[0]
	if f.Get("grant_type") != "client_credentials" || f.Get("scope") != "invoices read" || f.Get("audience") != "api" || f.Get("application_id") != "42" || f.Get("client_secret") != "" {
		t.Errorf("token form = %v", f)
	}
	if ts.basics[0] != "app:s%26cret" {
		t.Errorf("HTTP Basic = %q, want the id and secret form-encoded (RFC 6749 2.3.1)", ts.basics[0])
	}
	if got := up.reqs[1].Header.Get("Authorization"); got != "Bearer tok1" {
		t.Errorf("Authorization = %q", got)
	}

	// An hour's token is renewed a minute before it ends.
	clock = clock.Add(59*time.Minute + time.Second)
	if err := call(nil, "GetOrdersByOrderId", `{"orderId":"o1"}`); err != nil {
		t.Fatal(err)
	}
	if ts.requests() != 2 || up.reqs[2].Header.Get("Authorization") != "Bearer tok2" {
		t.Errorf("after 59 min: %d token requests, Authorization %q", ts.requests(), up.reqs[2].Header.Get("Authorization"))
	}
}

// Every customer has a token of their own; calls of one customer at once
// share one token request.
func TestOAuth2CC_PerCallTokensAreKeptPerCredentialAndFetchedOnce(t *testing.T) {
	var replies []reply
	for range 12 {
		replies = append(replies, reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`})
	}
	up, ts, call := oauthServe(t, true, "&client_auth=body", replies...)
	ts.gate = make(chan struct{})

	a := ClientCredentials("cust-a", "secret-a").With("application_id", "7")
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- call(&a, "GetOrdersByOrderId", `{"orderId":"o1"}`)
		}()
	}
	time.Sleep(50 * time.Millisecond)
	close(ts.gate)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if ts.requests() != 1 {
		t.Fatalf("token requests = %d, want 1 for ten concurrent calls of one customer", ts.requests())
	}
	if f := ts.forms[0]; f.Get("client_id") != "cust-a" || f.Get("client_secret") != "secret-a" || f.Get("application_id") != "7" || ts.basics[0] != ":" {
		t.Errorf("client_auth=body: form %v, basic %q", f, ts.basics[0])
	}

	b := ClientCredentials("cust-b", "secret-b")
	if err := call(&b, "GetOrdersByOrderId", `{"orderId":"o1"}`); err != nil {
		t.Fatal(err)
	}
	if ts.requests() != 2 || up.reqs[len(up.reqs)-1].Header.Get("Authorization") != "Bearer tok2" {
		t.Errorf("another customer: %d token requests, Authorization %q", ts.requests(), up.reqs[len(up.reqs)-1].Header.Get("Authorization"))
	}
	if s := (ClientCredentials("x", "the-secret")).String(); strings.Contains(s, "the-secret") {
		t.Errorf("String() leaks the secret: %s", s)
	}
	// A call without the credential is refused, as for any per-call client.
	if err := call(nil, "GetOrdersByOrderId", `{"orderId":"o1"}`); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("no credential: %v", err)
	}
}

// A 401 from the upstream drops the token and the call is tried once more
// with a new one, even a POST that is not retried otherwise; a second 401 is
// the answer.
func TestOAuth2CC_A401RenewsTheTokenOnce(t *testing.T) {
	up, ts, call := oauthServe(t, true, "",
		reply{status: 401, body: `{"error":"token revoked"}`},
		reply{status: 201, body: `{"id":"o9","status":"requires_payment","customer":"c"}`},
		reply{status: 401, body: `{"error":"no"}`},
		reply{status: 401, body: `{"error":"still no"}`},
	)
	c := ClientCredentials("cust", "s")
	if err := call(&c, "CreateOrder", `{"body":{"customer":"c"}}`); err != nil {
		t.Fatal(err)
	}
	if ts.requests() != 2 || up.reqs[0].Header.Get("Authorization") != "Bearer tok1" || up.reqs[1].Header.Get("Authorization") != "Bearer tok2" {
		t.Fatalf("after a 401: %d token requests, %q then %q", ts.requests(), up.reqs[0].Header.Get("Authorization"), up.reqs[1].Header.Get("Authorization"))
	}
	err := call(&c, "CreateOrder", `{"body":{"customer":"c"}}`)
	if status.Code(err) != codes.InvalidArgument || len(up.reqs) != 4 || ts.requests() != 3 {
		t.Errorf("two 401s: %v after %d requests and %d token requests, want INVALID_ARGUMENT after 4 and 3", err, len(up.reqs), ts.requests())
	}
}

// The token endpoint refusing a customer's credentials is the caller's
// INVALID_ARGUMENT, with the endpoint's error and nothing of the secret; a
// failing endpoint is retried like the upstream; a 2xx without a bearer
// token is INTERNAL.
func TestOAuth2CC_TokenEndpointFailures(t *testing.T) {
	ok := reply{status: 200, body: `{"id":"o1","status":"paid","customer":"c"}`}
	up, ts, call := oauthServe(t, true, "", ok)
	c := ClientCredentials("cust", "very-secret")

	ts.replies = []reply{{status: 401, body: `{"error":"invalid_client","error_description":"bad secret"}`}}
	err := call(&c, "GetOrdersByOrderId", `{"orderId":"o1"}`)
	if status.Code(err) != codes.InvalidArgument || info(t, err).GetReason() != ReasonTokenRefused || info(t, err).GetMetadata()["error"] != "invalid_client" || strings.Contains(err.Error(), "very-secret") {
		t.Errorf("refused: %v", err)
	}

	ts.replies = []reply{{status: 503, body: `busy`}}
	if err := call(&c, "GetOrdersByOrderId", `{"orderId":"o1"}`); err != nil {
		t.Errorf("a 503 from the token endpoint is retried: %v", err)
	}
	if len(up.reqs) != 1 {
		t.Errorf("upstream requests = %d, want 1", len(up.reqs))
	}

	// Nothing reached the upstream, so even a POST is retried.
	cp := ClientCredentials("cust-post", "s")
	up.replies = []reply{{status: 201, body: `{"id":"o9","status":"requires_payment","customer":"c"}`}}
	ts.replies = []reply{{status: 502, body: `bad gateway`}}
	if err := call(&cp, "CreateOrder", `{"body":{"customer":"c"}}`); err != nil {
		t.Errorf("a POST after a failed token request: %v", err)
	}

	c2 := ClientCredentials("cust2", "s")
	ts.replies = []reply{{status: 200, body: `{"access_token":"t","token_type":"mac"}`}}
	err = call(&c2, "GetOrdersByOrderId", `{"orderId":"o1"}`)
	if status.Code(err) != codes.Internal || info(t, err).GetReason() != ReasonTokenUndecodable {
		t.Errorf("a mac token: %v", err)
	}
}

func TestParseDSN_OAuth2CC(t *testing.T) {
	d, err := ParseDSN("https://api.example.com/v3?auth=oauth2_cc&token_url=https%3A%2F%2Fid.example.com%2Ftoken&client_id=per_call&scope=a+b&token_param.application_id=9&client_auth=body")
	if err != nil {
		t.Fatal(err)
	}
	if !d.PerCall || d.TokenURL.Host != "id.example.com" || d.Scope != "a b" || d.TokenParams.Get("application_id") != "9" || !d.ClientAuthInBody {
		t.Errorf("dsn = %+v", d)
	}
	if _, err := ParseDSN("https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fid.example.com&client_id=app&client_secret=s"); err != nil {
		t.Errorf("a fixed client: %v", err)
	}
	for _, bad := range []string{
		"https://api.example.com?auth=oauth2_cc&client_id=a&client_secret=s",
		"https://api.example.com?auth=oauth2_cc&token_url=ftp%3A%2F%2Fx&client_id=a&client_secret=s",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fu%3Ap%40x&client_id=a&client_secret=s",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_secret=s",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=a",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=per_call&client_secret=s",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=a&client_secret=per_call",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=a&client_secret=s&client_auth=jwt",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=a&client_secret=s&token_param.grant_type=x",
		"https://api.example.com?auth=oauth2_cc&token_url=https%3A%2F%2Fx&client_id=a&client_secret=s&tokn=x",
	} {
		if _, err := ParseDSN(bad); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
}
