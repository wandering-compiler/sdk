package dpop

import (
	"crypto/sha256"
	"encoding/base64"
)

// RFC 7638 thumbprints of the two device key types, without go-jose. Their
// canonical JWK (the required members only, sorted, no whitespace) has a
// fixed shape and a fixed length, so it is built in a stack buffer and the
// returned string is the only allocation. go-jose's JSONWebKey.Thumbprint
// turns the key back into math/big coordinates, base64-encodes them into new
// strings and formats the JSON with fmt: about twenty allocations a proof.
//
// go-jose stays the path for every other key type ([Thumbprint]) and is the
// oracle the tests compare these against.

const (
	tpECPrefix  = `{"crv":"P-256","kty":"EC","x":"`
	tpECMiddle  = `","y":"`
	tpOKPPrefix = `{"crv":"Ed25519","kty":"OKP","x":"`
	tpSuffix    = `"}`

	// tpB64Len is the base64url length, without padding, of 32 bytes: a
	// P-256 coordinate, an Ed25519 key and a SHA-256 sum alike.
	tpB64Len = 43

	// p256PointLen is an uncompressed P-256 point: 0x04, then x and y.
	p256PointLen = 1 + 2*32
)

// p256Thumbprint is the thumbprint of the P-256 key whose uncompressed point
// is point (p256PointLen bytes, as ecdsa.PublicKey.Bytes returns it).
func p256Thumbprint(point []byte) string {
	var buf [len(tpECPrefix) + tpB64Len + len(tpECMiddle) + tpB64Len + len(tpSuffix)]byte
	n := copy(buf[:], tpECPrefix)
	base64.RawURLEncoding.Encode(buf[n:n+tpB64Len], point[1:33])
	n += tpB64Len
	n += copy(buf[n:], tpECMiddle)
	base64.RawURLEncoding.Encode(buf[n:n+tpB64Len], point[33:65])
	n += tpB64Len
	copy(buf[n:], tpSuffix)
	return thumbprintOf(buf[:])
}

// ed25519Thumbprint is the thumbprint of the 32-byte Ed25519 public key pub.
func ed25519Thumbprint(pub []byte) string {
	var buf [len(tpOKPPrefix) + tpB64Len + len(tpSuffix)]byte
	n := copy(buf[:], tpOKPPrefix)
	base64.RawURLEncoding.Encode(buf[n:n+tpB64Len], pub[:32])
	n += tpB64Len
	copy(buf[n:], tpSuffix)
	return thumbprintOf(buf[:])
}

// thumbprintOf is base64url, without padding, of the SHA-256 of a canonical
// JWK.
func thumbprintOf(canonical []byte) string {
	sum := sha256.Sum256(canonical)
	var out [tpB64Len]byte
	base64.RawURLEncoding.Encode(out[:], sum[:])
	return string(out[:])
}
