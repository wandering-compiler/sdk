package dsnredact

import (
	"net/url"
	"strings"
	"testing"
)

func TestString_MasksCredentials(t *testing.T) {
	cases := map[string]string{
		"postgress://app:s3cret@db:5432/main":         "postgress://app:xxxxx@db:5432/main",
		"mysql://root:p@ss@w0rd@db/x":                 "mysql://root:xxxxx@db/x",
		"redis://:s3cret@cache:6379/0":                "redis://:xxxxx@cache:6379/0",
		"host=db user=app password=s3cret dbname=x":   "host=db user=app password=xxxxx dbname=x",
		"host=db password='s 3cret' dbname=x":         "host=db password=xxxxx dbname=x",
		"pg://db/x?sslmode=require&password=s3cret&a": "pg://db/x?sslmode=require&password=xxxxx&a",
		"postgres://db:5432/main?sslmode=disable":     "postgres://db:5432/main?sslmode=disable",
		"sqlite://./data/app.db":                      "sqlite://./data/app.db",
		"nats://716668ed4248c9@console-nats:4222":     "nats://xxxxx@console-nats:4222",
		"tls://s3cret@broker:4222":                    "tls://xxxxx@broker:4222",
		"nats://app:s3cret@broker:4222":               "nats://app:xxxxx@broker:4222",
		"nats://broker:4222":                          "nats://broker:4222",
		"postgres://app@db:5432/main":                 "postgres://app@db:5432/main",
		"azblob://acct/c?key=s3cret&x=1":              "azblob://acct/c?key=xxxxx&x=1",
		"azblob://acct/c?sas=sv%3D1%26sig%3Ds3cret":   "azblob://acct/c?sas=xxxxx",
		"https://a.blob/c?sv=1&sig=s3cret":            "https://a.blob/c?sv=1&sig=xxxxx",
		"azblob://acct/c?client_secret=s3cret":        "azblob://acct/c?client_secret=xxxxx",
		"s3://b?access_key=AKIA&secret_key=s3cret":    "s3://b?access_key=xxxxx&secret_key=xxxxx",
		"AccountName=a;AccountKey=s3cret":             "AccountName=a;AccountKey=xxxxx",
		"monkey=banana":                               "monkey=banana",
		`host=db password='it\'s 3' dbname=x`:         "host=db password=xxxxx dbname=x",
		`host=db password=s\ 3cret dbname=x`:          "host=db password=xxxxx dbname=x",
		`host=db password='unterminated 3cret`:        "host=db password=xxxxx",
		`host=db password=tail\`:                      "host=db password=xxxxx",
	}
	for in, want := range cases {
		if got := String(in); got != want {
			t.Errorf("String(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestErr_RedactsAURLError(t *testing.T) {
	_, err := url.Parse("postgres://app:s3cret@db:bad port/x") //nolint:staticcheck // SA1007: an invalid URL is the input under test
	if err == nil {
		t.Fatal("expected a parse error")
	}
	if !strings.Contains(err.Error(), "s3cret") {
		t.Skip("the standard library no longer quotes the input; nothing to redact")
	}
	if got := Err(err).Error(); strings.Contains(got, "s3cret") {
		t.Fatalf("password survived: %s", got)
	}
}

func TestSecretParam(t *testing.T) {
	for _, n := range []string{"key", "SAS", "sig", "password", "client_secret", "AccountKey", "secret_key", "token"} {
		if !SecretParam(n) {
			t.Errorf("SecretParam(%q) = false", n)
		}
	}
	for _, n := range []string{"path_style", "region", "cluster", "monkey", "endpoint"} {
		if SecretParam(n) {
			t.Errorf("SecretParam(%q) = true", n)
		}
	}
}
