package migratecli

import (
	"strings"
	"testing"
)

// W17_CONSOLE_TLS_SKIP_VERIFY skips verification for a development host only,
// and says so every time; for a production console it is ignored, loudly.
func TestConsoleTLSConfig_SkipVerifyIsForDevelopmentHostsOnly(t *testing.T) {
	env := func(k string) string {
		if k == envSkipVerify {
			return "true"
		}
		return ""
	}
	for target, skip := range map[string]bool{
		"localhost:13444":    true,
		"console-tls:443":    true,
		"api.w17.app:50051":  false,
		"203.0.113.10:50051": false,
	} {
		var warn strings.Builder
		cfg := consoleTLSConfig(env, target, &warn)
		if cfg.InsecureSkipVerify != skip {
			t.Errorf("%s: InsecureSkipVerify = %v, want %v", target, cfg.InsecureSkipVerify, skip)
		}
		if !strings.Contains(warn.String(), target) {
			t.Errorf("%s: no warning naming it: %q", target, warn.String())
		}
	}
	var quiet strings.Builder
	if cfg := consoleTLSConfig(func(string) string { return "" }, "localhost:1", &quiet); cfg.InsecureSkipVerify || quiet.Len() != 0 {
		t.Errorf("unset: skip=%v warn=%q", cfg.InsecureSkipVerify, quiet.String())
	}
}
