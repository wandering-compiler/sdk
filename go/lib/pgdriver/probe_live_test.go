package pgdriver

import (
	"context"
	"net/url"
	"strings"
	"testing"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

func TestProbe_Live(t *testing.T) {
	dsn := liveDSN(t)
	s := configtype.Spec{Type: configtype.DSN, Kind: configtype.KindSQL}
	res, ok, err := configtype.RunProbe(context.Background(), s, configtype.ProbeRequest{DSN: dsn})
	if err != nil || !ok || res.MaxConns <= 0 {
		t.Fatalf("%+v %v %v", res, ok, err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Skip("not a URL DSN")
	}
	u.Path = "/w17_no_such_database"
	_, _, err = configtype.RunProbe(context.Background(), s, configtype.ProbeRequest{DSN: u.String()})
	if err == nil || configtype.IsTransient(err) || !strings.Contains(err.Error(), "3D000") {
		t.Fatalf("a database that does not exist: %v, want the server's refusal", err)
	}
}
