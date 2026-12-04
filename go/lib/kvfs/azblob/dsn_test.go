package azblob

import (
	"net/url"
	"strings"
	"testing"
)

// A SAS token as the portal hands it out: a query string of its own, whose
// signature is base64 with "+", "/" and "=".
const testSAS = "sv=2024-11-04&ss=b&srt=co&sp=rwdlc&se=2030-01-01T00:00:00Z&sig=ab%2Bcd%2Fe%3D"

func TestParseDSN(t *testing.T) {
	for _, tc := range []struct {
		dsn  string
		want Config
	}{
		// Neither key nor sas: a managed identity, against the public cloud.
		{"azblob://acct/media", Config{Account: "acct", Container: "media", Endpoint: "https://acct.blob.core.windows.net"}},
		{"azblob://acct/media/uploads/v1/", Config{Account: "acct", Container: "media", Prefix: "uploads/v1", Endpoint: "https://acct.blob.core.windows.net"}},
		{"azblob://acct/media?client_id=0000-11", Config{Account: "acct", Container: "media", ClientID: "0000-11", Endpoint: "https://acct.blob.core.windows.net"}},
		// The account key: a "+" pasted as-is stays a "+" (url.ParseQuery
		// would make it a space), and a percent-encoded one decodes.
		{"azblob://acct/media?key=ab+c/d==", Config{Account: "acct", Container: "media", AccountKey: "ab+c/d==", Endpoint: "https://acct.blob.core.windows.net"}},
		{"azblob://acct/media?key=ab%2Bc%2Fd%3D%3D", Config{Account: "acct", Container: "media", AccountKey: "ab+c/d==", Endpoint: "https://acct.blob.core.windows.net"}},
		// Azurite: an http endpoint with the account in its path.
		{"azblob://devstoreaccount1/media?key=a2V5&endpoint=http://azurite:10000/devstoreaccount1/", Config{Account: "devstoreaccount1", Container: "media", AccountKey: "a2V5", Endpoint: "http://azurite:10000/devstoreaccount1"}},
		// A SAS, percent-encoded as one value, with or without its "?".
		{"azblob://acct/media?sas=" + url.QueryEscape(testSAS), Config{Account: "acct", Container: "media", SAS: testSAS, Endpoint: "https://acct.blob.core.windows.net"}},
		{"azblob://acct/media?sas=" + url.QueryEscape("?"+testSAS) + "&endpoint=https://acct.blob.core.chinacloudapi.cn", Config{Account: "acct", Container: "media", SAS: testSAS, Endpoint: "https://acct.blob.core.chinacloudapi.cn"}},
	} {
		got, err := ParseDSN(tc.dsn)
		if err != nil {
			t.Errorf("%s: %v", tc.dsn, err)
			continue
		}
		if got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.dsn, got, tc.want)
		}
	}
}

func TestParseDSN_Refuses(t *testing.T) {
	for _, tc := range []struct{ dsn, want string }{
		{"s3://media", "expected an azblob:// DSN"},
		{"azblob://", "no valid storage account"},
		{"azblob://Acct/media", "no valid storage account"},
		{"azblob://acct", "names no container"},
		{"azblob://acct/", "names no container"},
		{"azblob://acct/Media", "not a container name"},
		{"azblob://acct/a--b", "not a container name"},
		{"azblob://acct:secret@acct/media", "userinfo"},
		{"azblob://acct/media?key=secret!", "not a base64 account key"},
		{"azblob://acct/media?key=c2VjcmV0&sas=" + url.QueryEscape(testSAS), "both key and sas"},
		{"azblob://acct/media?key=c2VjcmV0&client_id=x", "client_id"},
		{"azblob://acct/media?sas=secret", "not a SAS token"},
		// A SAS pasted without encoding: its own parameters are refused by
		// name, and the signature is not echoed.
		{"azblob://acct/media?sas=sv=2024&sig=secret", `unknown DSN parameter "sig"`},
		{"azblob://acct/media?region=x", `unknown DSN parameter "region"`},
		{"azblob://acct/media?key=c2VjcmV0&key=c2VjcmV0", "key twice"},
		{"azblob://acct/media?key=%zz", "not percent-encoded"},
		{"azblob://acct/media?endpoint=ftp://x", "endpoint is not"},
		{"azblob://acct/media?key=c2VjcmV0&endpoint=http://x?secret=1", "endpoint is not"},
		{"azblob://acct/media?endpoint=http://azurite:10000/acct", "needs key or sas"},
	} {
		_, err := ParseDSN(tc.dsn)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v, want %q", tc.dsn, err, tc.want)
		}
		if err != nil && (strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "c2VjcmV0")) {
			t.Errorf("%s: the refusal echoes the DSN's secret: %v", tc.dsn, err)
		}
	}
}

// A DSN without key or sas builds an identity credential and dials nothing:
// New must succeed off Azure (the first call is where a missing identity shows).
func TestNew_ManagedIdentityDialsNothing(t *testing.T) {
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", "")
	if _, err := New(t.Context(), "azblob://acct/media?client_id=00000000-0000-0000-0000-000000000000"); err != nil {
		t.Fatalf("managed identity: %v", err)
	}
	t.Setenv("AZURE_FEDERATED_TOKEN_FILE", "/var/run/secrets/azure/tokens/azure-identity-token")
	t.Setenv("AZURE_TENANT_ID", "00000000-0000-0000-0000-000000000000")
	t.Setenv("AZURE_CLIENT_ID", "00000000-0000-0000-0000-000000000000")
	if _, err := New(t.Context(), "azblob://acct/media"); err != nil {
		t.Fatalf("workload identity: %v", err)
	}
}
