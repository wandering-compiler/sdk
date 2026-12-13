package dpopstore

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"strconv"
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

func oldEncode(rec dpop.JTIRecord) string {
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
	hexHash := hex.EncodeToString(h[:])
	base := time.Unix(1_800_000_000, 0)
	for i := 0; i < 400; i++ {
		if i == 200 {
			s.prefix = "w17:dpop:alias:" // a store on an alias names its keys after it
		}
		rec := dpop.JTIRecord{Thumbprint: fmt.Sprintf("tp-%d", i%5), FirstSeen: base.Add(time.Duration(i) * 7 * time.Second), ProofHash: hexHash}
		if i%3 == 0 {
			rec.FirstSeen = time.UnixMilli(-int64(i) * 1001)
		}
		ttl := []time.Duration{4 * time.Minute, time.Millisecond, 10 * time.Minute}[i%3]
		key := rec.Thumbprint + "\x00jti-" + strconv.Itoa(i)
		k := s.keys(key, rec, ttl)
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
	for _, ph := range []string{hexHash, "ABCDEF" + hexHash[6:], hexHash[:62], "", "not hex", hexHash + "00"} {
		rec := dpop.JTIRecord{FirstSeen: base, ProofHash: ph}
		if got, want := encodeCompact(rec), oldEncode(rec); got != want {
			t.Fatalf("encodeCompact(%q) = %x, want %x", ph, got, want)
		}
		if back, _, err := decodeCompact(encodeCompact(rec), rec); err != nil || back.ProofHash != ph {
			t.Fatalf("round trip of %q: %q, %v", ph, back.ProofHash, err)
		}
	}
}
