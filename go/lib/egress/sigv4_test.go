package egress

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// resign signs a copy of what the upstream received, at the time it carries,
// with the key the DSN holds: the same Authorization proves the client
// signed exactly the request that arrived — method, path, query, headers and
// the body's hash.
func resign(t *testing.T, r *http.Request, body, key, secret, token, service, region string) string {
	t.Helper()
	at, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
	if err != nil {
		t.Fatalf("X-Amz-Date %q: %v", r.Header.Get("X-Amz-Date"), err)
	}
	cp, _ := http.NewRequest(r.Method, "http://"+r.Host+r.URL.RequestURI(), nil)
	cp.ContentLength = int64(len(body))
	cp.Header = r.Header.Clone()
	cp.Header.Del("Authorization")
	cp.Header.Del("Accept-Encoding") // the transport adds it after signing
	sum := sha256.Sum256([]byte(body))
	if err := v4.NewSigner().SignHTTP(context.Background(), aws.Credentials{AccessKeyID: key, SecretAccessKey: secret, SessionToken: token},
		cp, hex.EncodeToString(sum[:]), service, region, at); err != nil {
		t.Fatal(err)
	}
	return cp.Header.Get("Authorization")
}

func TestSigV4_EveryAttemptIsSignedOverWhatIsSent(t *testing.T) {
	conn, up := serve(t, "auth=aws_sigv4&region=eu-central-1&service=ses&access_key_id=AKIDEXAMPLE&secret_access_key=s3cr%2Bt&session_token=tok&header.X-Tenant=t1",
		reply{status: 503, body: `busy`},
		reply{status: 201, body: `{"id":"o9","status":"requires_payment","customer":"cus_9"}`})
	in := msg(t, "CreateOrderRequest", `{"body":{"customer":"cus_9","metadata":{"ref":"42"}}}`)
	if err := conn.Invoke(context.Background(), svcPath+"CreateOrder", in, out("CreateOrder")); err != nil {
		t.Fatal(err)
	}
	if len(up.reqs) != 2 {
		t.Fatalf("%d requests, want the retry too", len(up.reqs))
	}
	for i, r := range up.reqs {
		got := r.Header.Get("Authorization")
		if !strings.HasPrefix(got, "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/") || !strings.Contains(got, "/eu-central-1/ses/aws4_request") {
			t.Errorf("attempt %d: Authorization = %q, want a SigV4 signature scoped to ses in eu-central-1", i+1, got)
		}
		if r.Header.Get("X-Amz-Security-Token") != "tok" {
			t.Errorf("attempt %d: the session token was not sent", i+1)
		}
		if want := resign(t, r, up.bodies[i], "AKIDEXAMPLE", "s3cr+t", "tok", "ses", "eu-central-1"); got != want {
			t.Errorf("attempt %d: the signature does not cover the request sent\n got %s\nwant %s", i+1, got, want)
		}
		if strings.Contains(r.URL.RawQuery, "s3cr") {
			t.Errorf("attempt %d: the secret reached the query", i+1)
		}
	}
}

func TestSigV4_NoCredentialsEndsTheCallUnconfiguredUnsent(t *testing.T) {
	up := &upstream{t: t}
	c, m, _ := limitCaller(t, "auth=aws_sigv4&region=eu-central-1&service=ses&access_key_id=a&secret_access_key=b", up)
	c.aws, c.awsErr = nil, errors.New("no credential source")
	err := deleteOrder(t, c, m)
	if status.Code(err) != codes.Internal || info(t, err).Reason != ReasonUnconfigured {
		t.Fatalf("err = %v, want INTERNAL %s", err, ReasonUnconfigured)
	}
	if len(up.reqs) != 0 {
		t.Errorf("%d requests sent unsigned", len(up.reqs))
	}
}

func TestSigV4_DSN(t *testing.T) {
	d, err := ParseDSN("https://email.eu-central-1.amazonaws.com?auth=aws_sigv4&region=eu-central-1&service=ses")
	if err != nil {
		t.Fatal(err)
	}
	if d.Region != "eu-central-1" || d.Service != "ses" || d.AccessKeyID != "" {
		t.Errorf("dsn = %+v", d)
	}
	d, err = ParseDSN("https://email.eu-central-1.amazonaws.com?auth=aws_sigv4&region=eu-central-1&service=ses&access_key_id=AKID&secret_access_key=sec")
	if err != nil {
		t.Fatal(err)
	}
	if s := d.String(); strings.Contains(s, "AKID") || strings.Contains(s, "sec") {
		t.Errorf("String() leaks the key: %s", s)
	}
	for _, bad := range []string{
		"https://x.amazonaws.com?auth=aws_sigv4&service=ses",
		"https://x.amazonaws.com?auth=aws_sigv4&region=eu-central-1",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&access_key_id=a",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&secret_access_key=b",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&session_token=t",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&access_key_id=per_call&secret_access_key=per_call",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&token=x",
		"https://x.amazonaws.com?auth=aws_sigv4&region=r&service=s&header.X-Amz-Date=1",
		"https://x.amazonaws.com?auth=bearer&token=x&region=r",
	} {
		if _, err := ParseDSN(bad); err == nil {
			t.Errorf("%s: accepted", bad)
		}
	}
}
