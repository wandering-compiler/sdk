package dpopstore_test

import (
	"crypto/sha256"
	"strings"

	"github.com/wandering-compiler/sdk/go/lib/dpop"
)

// ph is a proof sum for tests: the SHA-256 of s.
func ph(s string) [sha256.Size]byte { return sha256.Sum256([]byte(s)) }

// jk is the JTIKey whose canonical bytes are s: thumbprint, NUL, jti.
func jk(s string) dpop.JTIKey {
	tp, jti, _ := strings.Cut(s, "\x00")
	return dpop.JTIKey{Thumb: tp, JTI: jti}
}
