package egress

import (
	"testing"

	"github.com/wandering-compiler/sdk/go/service/inprocgrpc"
)

// Code generated before 0.3 calls Register, RegisterUnconfigured and
// RegisterFromEnv without a client name, and a project on a frozen engine
// keeps that code while its SDK moves on: the old forms must keep compiling
// and wiring the service.
func TestRegister_PreClientNameFormsStillWire(t *testing.T) {
	if err := RegisterFromEnv(inprocgrpc.New(), svc, "W17_CLIENT_FEATURE_SHOP_DSN", func(string) (string, bool) { return "", false }); err != nil {
		t.Fatalf("RegisterFromEnv: %v", err)
	}
	if err := RegisterUnconfigured(inprocgrpc.New(), svc, "W17_CLIENT_FEATURE_SHOP_DSN"); err != nil {
		t.Fatalf("RegisterUnconfigured: %v", err)
	}
	dsn, err := ParseDSN("https://api.example.com")
	if err != nil {
		t.Fatal(err)
	}
	if err := Register(inprocgrpc.New(), svc, dsn); err != nil {
		t.Fatalf("Register: %v", err)
	}
}
