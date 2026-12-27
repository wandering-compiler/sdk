// Package fieldcrypt encrypts CRYPTED_SECRET column values.
//
// The generated storage layer calls it on the way into the database and on the
// way out; a handler never sees ciphertext and never chooses a mode. What it
// buys is narrow and worth stating plainly: an attacker holding the DATABASE
// and not the key gets nothing. It does not defend against a compromised
// application server, which holds both.
//
// # Two modes, chosen by the schema and not by the caller
//
// A column declared `unique` is encrypted DETERMINISTICALLY — the same
// plaintext always produces the same ciphertext, which is what lets an index
// enforce anything and `WHERE col = :x` find anything. Everything else is
// RANDOMISED, where the same plaintext stores differently every time and the
// database does not reveal even which two rows match.
//
// Deterministic mode leaks equality. On a high-entropy secret that is nothing;
// on a low-entropy column it is a frequency table. The schema decides, because
// the schema is where somebody already wrote down that they need to compare
// the values.
//
// # The stored form
//
//	w17c.<key-version>.<mode>.<base64url(nonce || ciphertext)>
//
// The version is what makes rotation possible: a keyring holds several keys at
// once, decrypts with whichever version a value names, and encrypts randomised
// values with the newest. Without it in the value there is no way to
// re-encrypt a table gradually, and rotation becomes a flag day nobody
// schedules.
//
// # Deterministic values do not follow the newest key
//
// A deterministic value is only useful while EVERY row holding the same
// plaintext holds the same ciphertext: that is what an equality lookup binds
// and what a UNIQUE index compares. Encrypting it under the newest key would
// break both the moment a key is added — a lookup would miss every row written
// before the rotation, and the index would accept a second row with the same
// plaintext under the new version. So deterministic mode always uses the
// LOWEST version in the keyring (see [Keyring.DeterministicVersion]), which
// adding a key does not change.
//
// The price is that deterministic columns cannot be re-keyed gradually: they
// move to a new key only when the old one is dropped, and before that every
// deterministic value has to be rewritten under the version that becomes the
// lowest — a maintenance step with writes to those columns stopped, not a
// background job.
//
// The mode travels with the value too. That is why a column whose mode changed
// still decrypts row by row — and why the migrator refuses the change anyway:
// reading keeps working while the uniqueness guarantee silently does not.
package fieldcrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

// EnvKeys is the environment variable the keyring is built from.
//
// Its own variable, and not a reuse of anything else the deployment already
// has. Django's SECRET_KEY serves ten purposes at once and they now recommend
// splitting it; there is no reason to arrive at the same place on purpose.
const EnvKeys = "W17_FIELD_KEYS"

// DevKeys is the keyring every generated .env.defaults carries, so the local
// stack boots with nothing to set up. It is PUBLIC — the key is sha256 of a
// fixed sentence — and protects nothing: [FromEnv] (and so [Init]) refuses a
// keyring holding it unless W17_ENV=dev, the infra renderers replace it with
// CHANGE_ME, and `w17ctl secrets seal` refuses it. A deployment's own:
// NewKeySpec.
const DevKeys = "1:EjeJTfdvxIRaZpA9Jx6z4RZ9ZL9yhQxalMwx0kHtsD4="

// EnvEnvironment names the deployment environment; [DevEnvironment] is the
// one value under which [FromEnv] accepts [DevKeys].
const (
	EnvEnvironment = "W17_ENV"
	DevEnvironment = "dev"
)

// ErrDevKeys is returned by [FromEnv] for a keyring that holds the public
// development key outside the development environment.
var ErrDevKeys = errors.New("fieldcrypt: the keyring holds the public development key")

// devKey is DevKeys' raw key: sha256 of a published sentence.
var devKey = func() []byte {
	sum := sha256.Sum256([]byte("w17 public development field key - never a secret"))
	return sum[:]
}()

// NewKeySpec returns spec with a fresh random key appended as the next
// version — `1:<key>` for an empty spec. New randomised values are then
// encrypted with it and the existing versions keep decrypting, which is a
// rotation's first step. Deterministic values stay on the lowest version (see
// the package documentation).
func NewKeySpec(spec string) (string, error) {
	next := 1
	if strings.TrimSpace(spec) != "" {
		kr, err := Parse(spec)
		if err != nil {
			return "", err
		}
		next = kr.current + 1
	}
	key := make([]byte, KeyBytes)
	if _, err := rand.Read(key); err != nil {
		return "", fmt.Errorf("fieldcrypt: random key: %w", err)
	}
	entry := strconv.Itoa(next) + ":" + base64.StdEncoding.EncodeToString(key)
	if strings.TrimSpace(spec) == "" {
		return entry, nil
	}
	return strings.TrimSpace(spec) + "," + entry, nil
}

// prefix marks a value this package produced. A column that was converted from
// plaintext still holds rows without it, and saying so beats returning
// gibberish — see ErrNotEncrypted.
const prefix = "w17c"

const (
	modeRandomised    = "r"
	modeDeterministic = "d"
)

// KeyBytes is the raw key length every configured key must have: AES-256.
const KeyBytes = 32

// ErrNotEncrypted is returned for a stored value that this package did not
// write. The likely cause is a column that held plaintext before it became a
// CRYPTED_SECRET, which is a data migration nobody ran.
var ErrNotEncrypted = errors.New("fieldcrypt: value is not encrypted")

// ErrMalformed is returned for a stored value that carries this package's
// envelope (`w17c.<version>.<mode>.<body>`) but cannot be read as one: a
// version that is not a number, an unknown mode letter, a body that is not
// base64 or is shorter than the nonce. The value IS ours and was damaged
// (truncated, altered, re-encoded); unlike [ErrNotEncrypted], running the
// plaintext data migration is not the remedy.
var ErrMalformed = errors.New("fieldcrypt: encrypted value is malformed")

// ErrUnknownKeyVersion is returned when a value names a key the keyring does
// not hold. During a rotation this means a retired key was dropped before its
// rows were re-encrypted; the fix is to put it back until they are.
var ErrUnknownKeyVersion = errors.New("fieldcrypt: no key for the version this value names")

// Keyring holds every key a deployment can decrypt with, and the one it
// encrypts with.
type Keyring struct {
	current int
	// deterministic is the version deterministic values are written
	// under: the lowest one held, so adding a key never changes it.
	deterministic int
	keys          map[int]*keyset
	// devKey records that one of the versions is the public DevKeys key.
	devKey bool
}

type keyset struct {
	aead cipher.AEAD
	// mac derives the DETERMINISTIC nonce from the plaintext. A separate
	// subkey, because deriving it with the encryption key would be reusing one
	// key for two jobs inside a single construction.
	mac []byte
}

// FromEnv builds the keyring from W17_FIELD_KEYS.
//
//	W17_FIELD_KEYS=1:<base64 32 bytes>,2:<base64 32 bytes>
//
// The HIGHEST version is the one new randomised values are encrypted with; the
// LOWEST is the one deterministic values are (see the package documentation);
// every listed version can still be decrypted. Rotation is therefore: append a key, deploy,
// re-encrypt in the background, drop the old entry once nothing names it.
//
// A service with a CRYPTED_SECRET column and no keys must REFUSE TO BOOT
// rather than start and fail on the first read — an error hours later on a
// machine nobody is watching is the same outage with the cause removed. This
// function returns an error; calling it during start-up is the contract.
//
// A keyring that holds the public [DevKeys] key, under any version, is
// refused unless W17_ENV is "dev": values encrypted with it are readable by
// anyone, so a deployment that inherited the development default must not
// start. This was documented as the generated boot's job and nothing did it,
// so a host that called Init itself booted on the public key.
func FromEnv() (*Keyring, error) { return FromLookup(os.LookupEnv) }

// FromLookup is [FromEnv] reading the environment through lookup (a host
// with an injected environment, a test).
func FromLookup(lookup func(string) (string, bool)) (*Keyring, error) {
	get := func(k string) string { v, _ := lookup(k); return v }
	kr, err := Parse(get(EnvKeys))
	if err != nil {
		return nil, err
	}
	if kr.devKey && get(EnvEnvironment) != DevEnvironment {
		return nil, fmt.Errorf("%w: it is public, so values encrypted with it protect nothing; it is accepted only with %s=%s — "+
			"generate a deployment key (fieldcrypt.NewKeySpec, or `w17ctl secrets`) and set %s to it", ErrDevKeys, EnvEnvironment, DevEnvironment, EnvKeys)
	}
	return kr, nil
}

// Parse builds a keyring from the W17_FIELD_KEYS syntax.
func Parse(spec string) (*Keyring, error) {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil, fmt.Errorf("fieldcrypt: %s is empty — a project with a CRYPTED_SECRET column "+
			"cannot read or write it without a key, so this is refused at start-up rather than at "+
			"the first query (set %s=1:<base64 of %d random bytes>)", EnvKeys, EnvKeys, KeyBytes)
	}
	kr := &Keyring{keys: map[int]*keyset{}}
	for _, entry := range strings.Split(spec, ",") {
		entry = strings.TrimSpace(entry)
		if entry == "" {
			continue
		}
		verStr, b64, ok := strings.Cut(entry, ":")
		if !ok {
			return nil, fmt.Errorf("fieldcrypt: %s entry %q is not <version>:<base64 key>", EnvKeys, entry)
		}
		ver, err := strconv.Atoi(strings.TrimSpace(verStr))
		if err != nil || ver <= 0 {
			return nil, fmt.Errorf("fieldcrypt: %s entry %q has a non-positive version", EnvKeys, entry)
		}
		if _, dup := kr.keys[ver]; dup {
			return nil, fmt.Errorf("fieldcrypt: %s lists version %d twice", EnvKeys, ver)
		}
		raw, err := decodeKey(strings.TrimSpace(b64))
		if err != nil {
			return nil, fmt.Errorf("fieldcrypt: %s version %d: %w", EnvKeys, ver, err)
		}
		ks, err := newKeyset(raw)
		if err != nil {
			return nil, fmt.Errorf("fieldcrypt: %s version %d: %w", EnvKeys, ver, err)
		}
		kr.keys[ver] = ks
		if subtle.ConstantTimeCompare(raw, devKey) == 1 {
			kr.devKey = true
		}
		if ver > kr.current {
			kr.current = ver
		}
		if kr.deterministic == 0 || ver < kr.deterministic {
			kr.deterministic = ver
		}
	}
	if len(kr.keys) == 0 {
		return nil, fmt.Errorf("fieldcrypt: %s listed no usable keys", EnvKeys)
	}
	return kr, nil
}

func decodeKey(b64 string) ([]byte, error) {
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if raw, err := enc.DecodeString(b64); err == nil {
			if len(raw) != KeyBytes {
				return nil, fmt.Errorf("key is %d bytes, want %d (AES-256)", len(raw), KeyBytes)
			}
			return raw, nil
		}
	}
	return nil, errors.New("key is not valid base64")
}

// newKeyset derives the two subkeys this construction needs.
//
// HKDF with distinct info strings rather than using the configured bytes
// directly: one secret drives two different primitives here, and separating
// them is what keeps the nonce derivation from leaking anything about the
// encryption key.
func newKeyset(raw []byte) (*keyset, error) {
	encKey, err := hkdf.Key(sha256.New, raw, nil, "w17 fieldcrypt aes-256-gcm", KeyBytes)
	if err != nil {
		return nil, err
	}
	macKey, err := hkdf.Key(sha256.New, raw, nil, "w17 fieldcrypt synthetic nonce", KeyBytes)
	if err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(encKey)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &keyset{aead: aead, mac: macKey}, nil
}

// CurrentVersion is the key version new randomised values are written under.
func (k *Keyring) CurrentVersion() int { return k.current }

// DeterministicVersion is the key version deterministic values are written
// under: the lowest one in the keyring, so a rotation that adds a key leaves
// equality lookups and UNIQUE enforcement intact.
func (k *Keyring) DeterministicVersion() int { return k.deterministic }

// EncryptRandomised is the default mode: a fresh nonce per call, so the same
// plaintext never stores the same way twice.
func (k *Keyring) EncryptRandomised(plain string) (string, error) {
	ks := k.keys[k.current]
	nonce := make([]byte, ks.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return "", fmt.Errorf("fieldcrypt: nonce: %w", err)
	}
	return seal(ks, k.current, modeRandomised, nonce, plain), nil
}

// EncryptDeterministic derives the nonce FROM the plaintext, so the same input
// always produces the same output and an index over the column means something.
//
// The nonce is an HMAC of the plaintext under a subkey that is not the
// encryption key — the SIV shape. The HMAC is truncated to GCM's 96-bit nonce,
// so two different plaintexts share a nonce with the probability of a 96-bit
// collision: by the birthday bound, around 2^48 distinct values under one key
// before it becomes likely, and negligible for any realistic column. A shared
// nonce for two different messages is the case GCM must never meet.
//
// It is written under [Keyring.DeterministicVersion], not the newest key, so
// the same plaintext keeps the same ciphertext across a rotation.
func (k *Keyring) EncryptDeterministic(plain string) (string, error) {
	ks := k.keys[k.deterministic]
	mac := hmac.New(sha256.New, ks.mac)
	mac.Write([]byte(plain))
	nonce := mac.Sum(nil)[:ks.aead.NonceSize()]
	return seal(ks, k.deterministic, modeDeterministic, nonce, plain), nil
}

func seal(ks *keyset, version int, mode string, nonce []byte, plain string) string {
	sealed := ks.aead.Seal(nil, nonce, []byte(plain), nil)
	body := make([]byte, 0, len(nonce)+len(sealed))
	body = append(body, nonce...)
	body = append(body, sealed...)
	return strings.Join([]string{prefix, strconv.Itoa(version), mode,
		base64.RawURLEncoding.EncodeToString(body)}, ".")
}

// Decrypt reads a value back, whichever mode and key version wrote it.
//
// Mode-agnostic on purpose: the nonce is stored, so opening does not care how
// it was chosen. That is what lets a column keep being READ after its mode
// changed — and exactly why the migrator refuses that change anyway, since
// reading is the half that keeps working.
func (k *Keyring) Decrypt(stored string) (string, error) {
	parts := strings.SplitN(stored, ".", 4)
	if len(parts) != 4 || parts[0] != prefix {
		return "", ErrNotEncrypted
	}
	// From here on the value carries this package's envelope: a failure to
	// read it is damage to an encrypted value (ErrMalformed), not a
	// plaintext row. No message quotes the stored bytes.
	ver, err := strconv.Atoi(parts[1])
	if err != nil {
		return "", fmt.Errorf("%w: the key version is not a number", ErrMalformed)
	}
	ks, ok := k.keys[ver]
	if !ok {
		return "", fmt.Errorf("%w: version %d (keyring holds %s)", ErrUnknownKeyVersion, ver, k.versions())
	}
	if parts[2] != modeRandomised && parts[2] != modeDeterministic {
		return "", fmt.Errorf("%w: unknown mode (key version %d)", ErrMalformed, ver)
	}
	body, err := base64.RawURLEncoding.DecodeString(parts[3])
	if err != nil {
		return "", fmt.Errorf("%w: the body is not base64 (key version %d)", ErrMalformed, ver)
	}
	ns := ks.aead.NonceSize()
	if len(body) < ns {
		return "", fmt.Errorf("%w: the body is shorter than its nonce (key version %d)", ErrMalformed, ver)
	}
	plain, err := ks.aead.Open(nil, body[:ns], body[ns:], nil)
	if err != nil {
		// Authentication failure: the right key version, the wrong key, or a
		// tampered row. Not ErrNotEncrypted — this value IS ours.
		return "", fmt.Errorf("fieldcrypt: value does not authenticate under key version %d "+
			"(wrong key material, or the row was altered)", ver)
	}
	return string(plain), nil
}

func (k *Keyring) versions() string {
	out := make([]string, 0, len(k.keys))
	for v := range k.keys {
		out = append(out, strconv.Itoa(v))
	}
	sort.Strings(out)
	return strings.Join(out, ",")
}
