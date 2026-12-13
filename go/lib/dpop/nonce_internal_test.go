package dpop

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"sync"
	"testing"
	"time"
)

// oldMAC and oldIssue are HMACNonces as they were before the pooled MAC
// (sdk 0d16588): the reference the nonces must equal byte for byte.
func oldMAC(key []byte, bucket uint64, thumbprint string) []byte {
	m := hmac.New(sha256.New, key)
	m.Write([]byte("w17-dpop-nonce\x00"))
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], bucket)
	m.Write(b[:])
	m.Write([]byte(thumbprint))
	return m.Sum(nil)
}

func oldIssue(key []byte, bucket uint64, thumbprint string) string {
	out := make([]byte, 8, 8+nonceMACBytes)
	binary.BigEndian.PutUint64(out, bucket)
	out = append(out, oldMAC(key, bucket, thumbprint)...)
	return base64.RawURLEncoding.EncodeToString(out)
}

func oldValid(key []byte, cur uint64, nonce, thumbprint string) bool {
	raw, err := base64.RawURLEncoding.DecodeString(nonce)
	if err != nil || len(raw) != 8+nonceMACBytes {
		return false
	}
	bucket := binary.BigEndian.Uint64(raw[:8])
	if bucket != cur && bucket+1 != cur {
		return false
	}
	return hmac.Equal(raw[8:], oldMAC(key, bucket, thumbprint))
}

// The pooled MAC, the cached nonce and the allocation-free check give
// exactly the old nonces and the old verdicts.
func TestHMACNonces_SameAsBefore(t *testing.T) {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	now := time.Unix(1_800_000_000, 0)
	n, err := NewHMACNonces(key, WithNonceClock(func() time.Time { return now }))
	if err != nil {
		t.Fatal(err)
	}
	thumbs := []string{"", "a", "l8tFrhx-34tV3hRICRDY9zCkDlpBhF42UQUfWVAWBFs", string(make([]byte, 300)), "é\x00\xff"}
	for step := 0; step < 4; step++ {
		cur := n.current()
		for _, tp := range thumbs {
			for rep := 0; rep < 2; rep++ { // the second one comes from the cache
				got, _ := n.Issue(tp)
				if want := oldIssue(key, cur, tp); got != want {
					t.Fatalf("Issue(%q) = %q, want %q", tp, got, want)
				}
			}
			for _, nonce := range []string{
				oldIssue(key, cur, tp), oldIssue(key, cur-1, tp), oldIssue(key, cur-2, tp), oldIssue(key, cur+1, tp),
				oldIssue(key, cur, tp+"x"), oldIssue(key, cur, tp)[1:], oldIssue(key, cur, tp) + "A", "", "!!!!",
				base64.RawURLEncoding.EncodeToString(make([]byte, 40)), base64.StdEncoding.EncodeToString(make([]byte, 40)),
				// DecodeString skips CR and LF: a line break inside an
				// otherwise valid nonce did not change the old verdict.
				oldIssue(key, cur, tp)[:20] + "\n" + oldIssue(key, cur, tp)[20:],
				oldIssue(key, cur, tp)[:20] + "\r\n" + oldIssue(key, cur, tp)[20:],
				oldIssue(key, cur, tp)[:19] + "\n" + oldIssue(key, cur, tp)[20:],
			} {
				if got, want := n.Valid(nonce, tp), oldValid(key, cur, nonce, tp); got != want {
					t.Fatalf("Valid(%q, %q) = %v, want %v", nonce, tp, got, want)
				}
			}
			if good := oldIssue(key, cur, tp); !n.Valid(good[:20]+"\r\n"+good[20:], tp) {
				t.Fatalf("Valid refused a current nonce with an embedded CR LF (the old path accepted it)")
			}
		}
		now = now.Add(DefaultNonceBucket)
	}
}

func TestHMACNonces_Concurrent(t *testing.T) {
	key := make([]byte, 32)
	n, _ := NewHMACNonces(key)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 500; i++ {
				tp := fmt.Sprintf("tp-%d-%d", g, i%7)
				nonce, _ := n.Issue(tp)
				if !n.Valid(nonce, tp) || n.Valid(nonce, tp+"x") {
					t.Error("verdict")
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
