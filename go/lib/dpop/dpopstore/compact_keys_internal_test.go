package dpopstore

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// oldKeys and oldEncode are the compact store's key names and value as they
// were made before the name caches (sdk 0d16588): the stored layout must not
// move, or a deploy would stop seeing the entries already in Redis.
func oldKeys(prefix, key string, rec dpop.JTIRecord, ttl time.Duration) (entry, counters, total0 string) {
	w := max(ttl.Milliseconds()/CompactBuckets, 1)
	now := rec.FirstSeen.UnixMilli()
	idx := now / w
	if now < 0 && now%w != 0 {
		idx--
	}
	tp := sha256.Sum256([]byte(rec.Thumbprint))
	id := sha256.Sum256([]byte(key))
	tagged := prefix + "{" + base64.RawURLEncoding.EncodeToString(tp[:9]) + "}"
	ws := ":" + strconv.FormatInt(w, 36)
	return tagged + base64.RawURLEncoding.EncodeToString(id[:16]), tagged + ws, prefix + "{t}" + ws + ":" + strconv.FormatInt(idx, 36)
}

// oldRecord is the record as it was before its sum was typed.
type oldRecord struct {
	FirstSeen time.Time
	ProofHash string
}

func oldEncode(rec oldRecord) string {
	b := make([]byte, 9, 9+len(rec.ProofHash))
	binary.BigEndian.PutUint64(b, uint64(rec.FirstSeen.UnixMilli()))
	if raw, err := hex.DecodeString(rec.ProofHash); err == nil && len(raw) == sha256.Size && hex.EncodeToString(raw) == rec.ProofHash {
		b[8] = compactHex
		return string(append(b, raw...))
	}
	b[8] = compactRaw
	return string(append(b, rec.ProofHash...))
}

func TestCompactKeys_SameNamesAsBefore(t *testing.T) {
	s := &CompactRedisJTIStore{redisConfig: newRedisConfig(nil)}
	h := sha256.Sum256([]byte("p"))
	base := time.Unix(1_800_000_000, 0)
	for i := 0; i < 400; i++ {
		if i == 200 {
			s.prefix = "w17:dpop:alias:" // a store on an alias names its keys after it
		}
		rec := dpop.JTIRecord{Thumbprint: fmt.Sprintf("tp-%d", i%5), FirstSeen: base.Add(time.Duration(i) * 7 * time.Second), ProofSum: h}
		if i%3 == 0 {
			rec.FirstSeen = time.UnixMilli(-int64(i) * 1001)
		}
		ttl := []time.Duration{4 * time.Minute, time.Millisecond, 10 * time.Minute}[i%3]
		jti := "jti-" + strconv.Itoa(i)
		// The key was the string thumbprint, NUL, jti before it was typed:
		// the entry is named after the same bytes.
		key := rec.Thumbprint + "\x00" + jti
		k := s.keys(dpop.JTIKey{Thumb: rec.Thumbprint, JTI: jti}, rec, ttl)
		e, c, t0 := oldKeys(s.prefix, key, rec, ttl)
		if k.entry != e || k.counters != c || k.total(0) != t0 {
			t.Fatalf("%d: keys %q %q %q, want %q %q %q", i, k.entry, k.counters, k.total(0), e, c, t0)
		}
		for j := int64(1); j <= CompactBuckets; j++ {
			if want := k.totalBase + strconv.FormatInt(k.idx-j, 36); k.total(j) != want {
				t.Fatalf("total(%d) = %q, want %q", j, k.total(j), want)
			}
		}
	}
}

// The value the verifier's records are stored as is byte for byte what the
// code before typed sums wrote for them (the sum's hex, decoded), and every
// value that code could have stored still reads back: the verifier's as the
// sum, a caller's non-hex text as the zero sum no proof matches.
func TestCompactValue_SameAsBefore(t *testing.T) {
	base := time.Unix(1_800_000_000, 0)
	for i := range 50 {
		sum := sha256.Sum256([]byte(strconv.Itoa(i)))
		rec := dpop.JTIRecord{FirstSeen: base.Add(time.Duration(i) * time.Second), ProofSum: sum}
		old := oldEncode(oldRecord{FirstSeen: rec.FirstSeen, ProofHash: hex.EncodeToString(sum[:])})
		if got := encodeCompact(rec); got != old {
			t.Fatalf("encodeCompact = %x, want %x", got, old)
		}
		if back, _, err := decodeCompact(old, rec); err != nil || back.ProofSum != sum || !back.FirstSeen.Equal(rec.FirstSeen) {
			t.Fatalf("decode of the old value = %+v, %v", back, err)
		}
	}
	sum := sha256.Sum256([]byte("p"))
	lower := hex.EncodeToString(sum[:])
	for _, tc := range []struct {
		hash string
		want [sha256.Size]byte
	}{
		{lower, sum},
		// Not lowercase hex of 32 bytes: the old comparison with the
		// verifier's lowercase hex never matched; the zero sum never does.
		{strings.ToUpper(lower), [sha256.Size]byte{}},
		{lower[:62], [sha256.Size]byte{}},
		{lower + "00", [sha256.Size]byte{}},
		{"", [sha256.Size]byte{}},
		{"not hex", [sha256.Size]byte{}},
	} {
		old := oldEncode(oldRecord{FirstSeen: base, ProofHash: tc.hash})
		back, _, err := decodeCompact(old, dpop.JTIRecord{Thumbprint: "tp"})
		if err != nil || back.ProofSum != tc.want || back.Thumbprint != "tp" || !back.FirstSeen.Equal(base) {
			t.Fatalf("decode of the old value for %q = %+v, %v; want sum %x", tc.hash, back, err, tc.want)
		}
	}
	// A compactHex value of the wrong length (no code wrote one) is no sum.
	if back, _, err := decodeCompact(encodeCompact(dpop.JTIRecord{FirstSeen: base, ProofSum: sum})[:20], dpop.JTIRecord{}); err != nil || back.ProofSum != ([sha256.Size]byte{}) {
		t.Fatalf("short compactHex value = %+v, %v", back, err)
	}
	if _, _, err := decodeCompact("12345678?", dpop.JTIRecord{}); err == nil {
		t.Fatal("an unknown kind was read")
	}
}

// ph and jk are the external tests' helpers (helpers_test.go), for the
// internal ones.
func ph(s string) [sha256.Size]byte { return sha256.Sum256([]byte(s)) }

func jk(s string) dpop.JTIKey {
	tp, jti, _ := strings.Cut(s, "\x00")
	return dpop.JTIKey{Thumb: tp, JTI: jti}
}
