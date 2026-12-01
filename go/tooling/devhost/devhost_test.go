package devhost

import "testing"

func TestIsLocal(t *testing.T) {
	for addr, want := range map[string]bool{
		"localhost:13444":                true,
		"grpcs://127.0.0.1:443":          true,
		"[::1]:50051":                    true,
		"console-tls:443":                true,
		"grpcs://console-tls:443":        true,
		"10.0.3.4:50051":                 true,
		"192.168.1.10":                   true,
		"172.20.0.5:443":                 true,
		"dev.console.internal:443":       true,
		"w17.localhost":                  true,
		"grpcs://api.w17.app:50051":      false,
		"api.w17.app":                    false,
		"8.8.8.8:443":                    false,
		"172.32.0.1:443":                 false,
		"localhost.attacker.example:443": false,
		"internal.example.com:443":       false,
		"":                               false,
	} {
		if got := IsLocal(addr); got != want {
			t.Errorf("IsLocal(%q) = %v, want %v", addr, got, want)
		}
	}
}
