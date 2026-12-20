package eventbus

import (
	"math/rand/v2"
	"strings"
	"sync"
	"testing"

	"github.com/wandering-compiler/sdk/go/internal/callmeta"
	"github.com/wandering-compiler/sdk/go/lib/principal"
)

// metadataEntryOracle is MetadataEntry as it was before the verdict table:
// both predicates evaluated for every entry. The table must agree with it
// on every key.
func metadataEntryOracle(k string, vs []string) (string, bool) {
	if len(vs) == 0 || ReservedMetadataKey(k) {
		return "", false
	}
	if k == principal.HostKey || k == principal.AudienceKey {
		// Trimmed as principal.Host / principal.Audience read it; blank
		// is none (report 01a280aa-0c94, item 6).
		v := strings.TrimSpace(vs[0])
		return v, v != ""
	}
	if principal.IsGatewayOwnedKey(k) {
		if vs[0] == "" && (strings.HasPrefix(k, "x-w17-scope-") || strings.HasPrefix(k, "w17-label-")) {
			return "", false // an empty scope / label names nothing
		}
		return vs[0], true
	}
	return lastNonEmpty(vs), true
}

// verdictKeys are the keys the SDK emits or meets, credential shapes and
// near misses among them.
func verdictKeys() []string {
	keys := callmeta.WireNames()
	keys = append(keys,
		"authorization", "proxy-authorization", "cookie", "set-cookie", "dpop", "x-w17-credential",
		"x-api-key", "x-auth-token", "x-amz-security-token", "x-session-id", "x-csrf-token", "x-client-secret",
		"x-hub-signature", "x-access-key", "x-user-pass", "x-otp", "x-bearer", "api_key", "x-api.key",
		"grpcgateway-cookie", "grpcgateway-authorization", "grpcgateway-x-request-id", " Authorization ", "COOKIE",
		"x-author-id", "x-keyboard-layout", "x-w17-scope-org_id", "x-w17-scope-token", "x-w17-scope-secret",
		"w17-label-env", "w17-label-session", "x-w17-label-key", "w17-tx-id", "W17-TX-ID", "w17-conn-id", "w17-origins",
		"traceparent", "tracestate", "baggage", "x-request-id", "user-agent", "content-type", "x-w17-user",
		"x-w17-org-from", "x-w17-host", "x-w17-audience", ":authority", "te", "host", "grpc-timeout", "w17-language", "w17-format-locale", "x-forwarded-for", "", "-", "_", "x--key", "key",
	)
	return keys
}

// fuzzKey is a random key from credential and gateway fragments.
func fuzzKey(r *rand.Rand) string {
	parts := []string{"x", "w17", "scope", "label", "api", "key", "token", "auth", "session", "grpcgateway", "author", "id", "org", "pass", "Secret", "COOKIE", "user", "", " "}
	seps := []string{"-", "_", ".", ""}
	var b strings.Builder
	for i := 0; i < 1+r.IntN(5); i++ {
		if i > 0 {
			b.WriteString(seps[r.IntN(len(seps))])
		}
		b.WriteString(parts[r.IntN(len(parts))])
	}
	return b.String()
}

func TestMetadataVerdict_MatchesTheOracle(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 11))
	keys := verdictKeys()
	for range 20000 {
		keys = append(keys, fuzzKey(r))
	}
	values := [][]string{nil, {}, {"a"}, {"first", "last"}, {"first", " ", ""}, {"", "x", "  "}}
	// Twice: the first pass fills the table (and runs past its bound), the
	// second reads it back.
	for pass := range 2 {
		for _, k := range keys {
			for _, vs := range values {
				gv, gok := MetadataEntry(k, vs)
				wv, wok := metadataEntryOracle(k, vs)
				if gv != wv || gok != wok {
					t.Fatalf("pass %d key %q values %q: got (%q,%v), oracle (%q,%v)", pass, k, vs, gv, gok, wv, wok)
				}
			}
		}
	}
	if n := len(*verdicts.Load()); n > maxVerdicts {
		t.Fatalf("the table grew past its bound: %d", n)
	}
}

func TestMetadataVerdict_Concurrent(t *testing.T) {
	keys := verdictKeys()
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			r := rand.New(rand.NewPCG(uint64(g), 3))
			for range 2000 {
				k := keys[r.IntN(len(keys))]
				if r.IntN(2) == 0 {
					k = fuzzKey(r)
				}
				gv, gok := MetadataEntry(k, []string{"a", "b"})
				wv, wok := metadataEntryOracle(k, []string{"a", "b"})
				if gv != wv || gok != wok {
					t.Errorf("key %q: got (%q,%v), oracle (%q,%v)", k, gv, gok, wv, wok)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
