package dpop

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"hash"
	"sync"
	"time"
)

// NonceSource issues and checks server nonces. A nonce is bound to the key
// thumbprint it was issued for.
type NonceSource interface {
	// Issue returns a nonce for the key with this thumbprint.
	Issue(thumbprint string) (string, error)
	// Valid reports whether nonce is current for this thumbprint.
	Valid(nonce, thumbprint string) bool
	// Lifetime is the longest a nonce stays valid after it is issued. The
	// verifier keeps a jti at least this long.
	Lifetime() time.Duration
}

// DefaultNonceBucket is the default time bucket of [HMACNonces]: a nonce is
// valid for one to two buckets.
const DefaultNonceBucket = 5 * time.Minute

// MinNonceKeyBytes is the shortest key [NewHMACNonces] accepts.
const MinNonceKeyBytes = 32

// nonceMACBytes is the length of the HMAC-SHA-256 tag a nonce carries.
const nonceMACBytes = sha256.Size

// nonceEncodedLen is the length of every nonce [HMACNonces.Issue] returns.
var nonceEncodedLen = base64.RawURLEncoding.EncodedLen(8 + nonceMACBytes)

// HMACNonces is the stateless [NonceSource]: a nonce is the bucket number and
// HMAC-SHA-256(key, label ‖ bucket ‖ thumbprint). Every replica configured
// with the same key and bucket issues and accepts the same nonces, with no
// shared state. Nonces of the current and the previous bucket are valid.
type HMACNonces struct {
	key    []byte
	bucket time.Duration
	now    func() time.Time

	// macs holds keyed HMACs (*nonceMAC), reset between uses: a fresh
	// hmac.New per nonce built two SHA-256 states and the key pads each time.
	macs sync.Pool
	// issued is the nonce last issued per thumbprint with its bucket: the
	// value is a function of (bucket, thumbprint), so within a bucket it is
	// handed out again instead of being computed and encoded once more.
	issuedMu sync.RWMutex
	issued   map[string]issuedNonce
}

// issuedNonce is one entry of HMACNonces.issued.
type issuedNonce struct {
	bucket uint64
	nonce  string
}

// maxIssuedNonces bounds HMACNonces.issued; past it, the map starts over.
const maxIssuedNonces = 16384

// nonceMAC is one pooled keyed HMAC with the scratch space a nonce needs.
type nonceMAC struct {
	h   hash.Hash
	in  []byte                  // label ‖ bucket ‖ thumbprint
	sum [sha256.Size]byte       // the tag
	raw [8 + nonceMACBytes]byte // a decoded nonce
	enc []byte                  // a nonce's text, copied for decoding
}

// HMACNoncesOption configures [NewHMACNonces].
type HMACNoncesOption func(*HMACNonces)

// WithNonceBucket sets the bucket length; d <= 0 keeps [DefaultNonceBucket].
// A bucket shorter than a second is rounded up to one second.
func WithNonceBucket(d time.Duration) HMACNoncesOption {
	return func(n *HMACNonces) {
		if d > 0 {
			n.bucket = max(d, time.Second)
		}
	}
}

// WithNonceClock sets the clock; nil keeps time.Now.
func WithNonceClock(now func() time.Time) HMACNoncesOption {
	return func(n *HMACNonces) {
		if now != nil {
			n.now = now
		}
	}
}

// NewHMACNonces returns a nonce source keyed with key, which must be at least
// [MinNonceKeyBytes] long and the same on every replica. The key is copied.
func NewHMACNonces(key []byte, opts ...HMACNoncesOption) (*HMACNonces, error) {
	if len(key) < MinNonceKeyBytes {
		return nil, errors.New("dpop: nonce key shorter than 32 bytes")
	}
	n := &HMACNonces{key: append([]byte(nil), key...), bucket: DefaultNonceBucket, now: time.Now}
	for _, o := range opts {
		o(n)
	}
	return n, nil
}

func (n *HMACNonces) current() uint64 {
	return uint64(n.now().UnixNano() / int64(n.bucket))
}

// nonceLabel starts every MAC input.
const nonceLabel = "w17-dpop-nonce\x00"

func (n *HMACNonces) getMAC() *nonceMAC {
	if m, ok := n.macs.Get().(*nonceMAC); ok {
		return m
	}
	return &nonceMAC{h: hmac.New(sha256.New, n.key)}
}

// mac is HMAC-SHA-256(key, label ‖ bucket ‖ thumbprint), in m.sum.
func (m *nonceMAC) mac(bucket uint64, thumbprint string) []byte {
	m.in = append(m.in[:0], nonceLabel...)
	m.in = binary.BigEndian.AppendUint64(m.in, bucket)
	m.in = append(m.in, thumbprint...)
	m.h.Reset()
	m.h.Write(m.in)
	return m.h.Sum(m.sum[:0])
}

// Issue returns the nonce of the current bucket for thumbprint.
func (n *HMACNonces) Issue(thumbprint string) (string, error) {
	bucket := n.current()
	n.issuedMu.RLock()
	e, ok := n.issued[thumbprint]
	n.issuedMu.RUnlock()
	if ok && e.bucket == bucket {
		return e.nonce, nil
	}
	m := n.getMAC()
	var out [8 + nonceMACBytes]byte
	binary.BigEndian.PutUint64(out[:8], bucket)
	copy(out[8:], m.mac(bucket, thumbprint))
	n.macs.Put(m)
	nonce := base64.RawURLEncoding.EncodeToString(out[:])
	n.issuedMu.Lock()
	if n.issued == nil || len(n.issued) >= maxIssuedNonces {
		n.issued = make(map[string]issuedNonce)
	}
	n.issued[thumbprint] = issuedNonce{bucket: bucket, nonce: nonce}
	n.issuedMu.Unlock()
	return nonce, nil
}

// Valid reports whether nonce was issued for thumbprint in the current or the
// previous bucket.
func (n *HMACNonces) Valid(nonce, thumbprint string) bool {
	m := n.getMAC()
	defer n.macs.Put(m)
	var raw []byte
	if len(nonce) == nonceEncodedLen {
		// The length every issued nonce has: decoded into the pooled
		// scratch, without an allocation.
		m.enc = append(m.enc[:0], nonce...)
		k, err := base64.RawURLEncoding.Decode(m.raw[:], m.enc)
		if err != nil || k != 8+nonceMACBytes {
			return false
		}
		raw = m.raw[:]
	} else {
		// Any other length takes the path Valid always took, so the
		// verdict stays the same for every input — DecodeString skips
		// CR and LF, so a nonce with a line break in it still decodes.
		var err error
		raw, err = base64.RawURLEncoding.DecodeString(nonce)
		if err != nil || len(raw) != 8+nonceMACBytes {
			return false
		}
	}
	bucket := binary.BigEndian.Uint64(raw[:8])
	cur := n.current()
	if bucket != cur && bucket+1 != cur {
		return false
	}
	return hmac.Equal(raw[8:], m.mac(bucket, thumbprint))
}

// Lifetime is two buckets: a nonce issued at the start of a bucket stays
// valid through the next one.
func (n *HMACNonces) Lifetime() time.Duration { return 2 * n.bucket }
