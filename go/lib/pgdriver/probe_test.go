package pgdriver

import (
	"context"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/configtype"
)

// A server that offers no TLS: the service, which requires it unless told
// otherwise, would not start — and the probe says so instead of falling back
// to plaintext.
func TestProbe_NoTLSIsRefusedByDefault(t *testing.T) {
	t.Setenv("PGSSLMODE", "")
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = l.Close() }()
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer func() { _ = c.Close() }()
				if _, err := io.ReadFull(c, make([]byte, 8)); err == nil { // SSLRequest
					_, _ = c.Write([]byte("N"))
				}
			}()
		}
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = probe(ctx, configtype.ProbeRequest{DSN: "postgres://u:p@" + l.Addr().String() + "/app"})
	if err == nil || !strings.Contains(err.Error(), "refused TLS") || !strings.Contains(err.Error(), "sslmode=disable") {
		t.Fatalf("got %v", err)
	}
}
