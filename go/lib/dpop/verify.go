package dpop

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
	"unsafe"

	jose "github.com/go-jose/go-jose/v4"
)

// Refusal causes. Every error [Verifier.Verify] returns for a bad request
// matches exactly one of these with errors.Is; any other error (a failing
// [JTIStore], for instance) is a server fault, not a verdict on the proof.
var (
	// ErrMissingProof: the request has no DPoP header.
	ErrMissingProof = errors.New("dpop: missing proof")
	// ErrMalformed: more than one DPoP header, an oversized proof, a value
	// that is not a compact JWS, or claims that are missing or mistyped.
	ErrMalformed = errors.New("dpop: malformed proof")
	// ErrBadAlg: alg is not ES256 or EdDSA.
	ErrBadAlg = errors.New("dpop: proof algorithm not allowed")
	// ErrBadType: typ is not dpop+jwt.
	ErrBadType = errors.New("dpop: proof typ is not dpop+jwt")
	// ErrBadKey: jwk is missing, carries private members, or does not fit
	// alg.
	ErrBadKey = errors.New("dpop: proof key not acceptable")
	// ErrBadSignature: the signature does not verify with the embedded key.
	ErrBadSignature = errors.New("dpop: proof signature invalid")
	// ErrUseNonce: the nonce is missing or no longer valid. The error is a
	// [*NonceError] holding the fresh nonce to send back.
	ErrUseNonce = errors.New("dpop: proof needs a fresh nonce")
	// ErrStaleProof: with nonces off, iat is outside the accepted window.
	ErrStaleProof = errors.New("dpop: proof iat outside the accepted window")
	// ErrReplay: this jti was already used by a different proof, or the same
	// proof's reuse window has closed.
	ErrReplay = errors.New("dpop: proof replayed")
	// ErrHTMMismatch: htm is not the request method.
	ErrHTMMismatch = errors.New("dpop: proof htm does not match the request")
	// ErrHTUMismatch: htu is not the configured origin plus the request path.
	ErrHTUMismatch = errors.New("dpop: proof htu does not match the request")
	// ErrATHMismatch: ath is not the hash of the presented access token, is
	// missing while a token is presented, or is present while none is.
	ErrATHMismatch = errors.New("dpop: proof ath does not match the access token")
	// ErrBindingMismatch: the proof's key is not the key the credential is
	// bound to.
	ErrBindingMismatch = errors.New("dpop: proof key does not match the credential binding")
)

// ErrUnavailable is not a verdict on the proof: the replay store could not
// record it — it is full ([ErrJTIStoreFull], also matched) or failing. The
// request is refused, never accepted unrecorded (the one opt-in exception is
// an unbound proof meeting a full mint store, [Config.MintFull]), and the
// caller answers
// 503 Service Unavailable with Retry-After (gRPC: codes.Unavailable), which
// [HTTPStatus], [GRPCCode] and [SetChallenge] do. Entries expire within a
// nonce lifetime, so the condition clears by itself.
var ErrUnavailable = errors.New("dpop: replay store unavailable; retry later")

// NonceError is the [ErrUseNonce] refusal. The caller answers it with
// `use_dpop_nonce` and Nonce ([SetChallenge], [ChallengeMetadata]).
type NonceError struct {
	// Nonce is a fresh nonce for the proof's key.
	Nonce string
	// Missing is true when the proof carried no nonce at all.
	Missing bool
}

func (e *NonceError) Error() string {
	if e.Missing {
		return ErrUseNonce.Error() + ": nonce missing"
	}
	return ErrUseNonce.Error() + ": nonce invalid or expired"
}

// Is makes errors.Is(err, ErrUseNonce) hold.
func (e *NonceError) Is(target error) bool { return target == ErrUseNonce }

// Limits and defaults of the verifier.
const (
	// MaxProofBytes bounds a DPoP header value; a longer one is malformed
	// before any parsing.
	MaxProofBytes = 8 << 10
	// MaxJTIBytes bounds the jti claim.
	MaxJTIBytes = 256
	// DefaultReuseWindow is how long the same proof may be presented again.
	DefaultReuseWindow = 30 * time.Second
	// MaxReuseWindow is the longest reuse window [NewVerifier] accepts.
	MaxReuseWindow = 300 * time.Second
	// DefaultIATWindow is the accepted |now - iat| when nonces are off.
	DefaultIATWindow = 60 * time.Second
	// DefaultSignatureCacheEntries bounds the reuse cache.
	DefaultSignatureCacheEntries = 10_000
	// DefaultMaxMintJTIs bounds the default store of unbound (mint) proofs.
	DefaultMaxMintJTIs = 50_000
)

// AllowedAlgs are the proof algorithms the verifier accepts.
var AllowedAlgs = []jose.SignatureAlgorithm{jose.ES256, jose.EdDSA}

// Config configures a [Verifier].
type Config struct {
	// Origin is the public origin clients address, scheme://host[:port]
	// (e.g. https://api.example.com). Required. htu is compared against
	// Origin + Request.Path, never against a Host header.
	Origin string
	// AlsoOrigins are further public origins the same surface is reached at
	// (scheme://host[:port], no path): the white-label hosts a gateway that
	// takes the organization from the host answers on. A proof's htu may name
	// any of them; it is still compared against this configured set, never
	// against the request's Host.
	AlsoOrigins []string
	// Nonces issues and checks server nonces. nil turns nonces off: then
	// iat must lie within IATWindow of the verifier's clock.
	Nonces NonceSource
	// JTIs records accepted bound proofs (Request.Binding set). nil means a
	// [MemoryJTIStore] with the default limits, correct only for a single
	// replica.
	JTIs JTIStore
	// MintJTIs records accepted unbound proofs (a mint endpoint: no token,
	// no binding). It is kept apart from JTIs because anyone can sign an
	// unbound proof with a throwaway key: a mint flood can fill MintJTIs and
	// stall minting, but never the store authenticated requests need. nil
	// means a [MemoryJTIStore] of [DefaultMaxMintJTIs] when JTIs is nil too;
	// setting JTIs without MintJTIs, or both to the same store, is an error.
	MintJTIs JTIStore
	// MintFull is what an unbound (mint) proof meets when MintJTIs is full
	// ([ErrJTIStoreFull]). The default, [MintFullRefuse], refuses it with
	// [ErrUnavailable] like any other unrecordable proof.
	// [MintFullAcceptUnrecorded] accepts it without recording its jti and
	// reports that in [Result.MintUnrecorded], so the caller can log it:
	// replay protection for minting becomes best-effort, which a deployment
	// may prefer to a mint outage, since a replayed unbound proof only yields
	// a token bound to a key the replayer does not hold. It never applies to
	// bound proofs, nor to a store that fails rather than being full.
	//
	// MintFullRefuse is the recommended setting. Under
	// MintFullAcceptUnrecorded a replayed unbound proof reaches the mint
	// handler again, so everything that handler does runs again: a one-time
	// or MFA code is burned, lockout counters move, Device rows are written,
	// events are emitted. Use it only behind per-address limits on the mint
	// endpoints, with an alert on Result.MintUnrecorded.
	MintFull MintFullPolicy
	// ReuseWindow is how long a proof may be presented again byte for byte.
	// 0 means [DefaultReuseWindow]; a negative value turns reuse off (every
	// repeat is a replay); more than [MaxReuseWindow] is an error.
	ReuseWindow time.Duration
	// IATWindow is the accepted clock difference when nonces are off. 0
	// means [DefaultIATWindow]; negative is an error. Ignored with nonces.
	IATWindow time.Duration
	// SignatureCacheEntries bounds the reuse cache; 0 means
	// [DefaultSignatureCacheEntries]. A full cache stops caching; it never
	// refuses a request.
	SignatureCacheEntries int
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// MintFullPolicy is [Config.MintFull].
type MintFullPolicy int

const (
	// MintFullRefuse refuses an unbound proof the full mint store cannot
	// record ([ErrUnavailable] wrapping [ErrJTIStoreFull]). The default, and
	// the recommended setting.
	MintFullRefuse MintFullPolicy = iota
	// MintFullAcceptUnrecorded accepts an unbound proof the full mint store
	// cannot record, without recording it, and sets [Result.MintUnrecorded].
	// A replay then re-runs the mint handler (see [Config.MintFull]); use it
	// only behind per-address mint limits, alerting on MintUnrecorded.
	MintFullAcceptUnrecorded
)

// Result is what [Verifier.VerifyResult] established for one request.
type Result struct {
	// Thumbprint is the RFC 7638 thumbprint of the key that signed the
	// proof.
	Thumbprint string
	// MintUnrecorded is true when an unbound proof was accepted without its
	// jti being recorded, because the mint store was full and
	// [Config.MintFull] is [MintFullAcceptUnrecorded]. The proof could be
	// presented again until the store has room; log it.
	MintUnrecorded bool
	// Nonce is the nonce the proof carried, as it carried it: a nonce the
	// verifier accepted, or "" with nonces off. A response compares it with
	// [Verifier.Nonce] to send a new `DPoP-Nonce` only when the client's is
	// no longer the current one (RFC 9449 §8.2: a server MAY send a new
	// nonce on any response; nothing asks for one on every response).
	Nonce string
}

// Request is what the verifier needs from one request.
type Request struct {
	// Method is the HTTP method; POST for gRPC.
	Method string
	// Path is the request path as sent (r.URL.EscapedPath()), or the full
	// gRPC method name ("/package.Service/Method"). It must start with "/";
	// a query is ignored.
	Path string
	// Proofs are all values of the DPoP header (gRPC: the `dpop` metadata).
	// Exactly one is required.
	Proofs []string
	// AccessToken is the token from `Authorization: DPoP <token>`, or ""
	// when the request carries none (a mint endpoint); then ath must be
	// absent.
	AccessToken string
	// Binding is the thumbprint the presented credential is bound to, or ""
	// on a mint endpoint, where no binding exists yet. A request with an
	// AccessToken and no Binding is refused (fail closed): a caller that
	// verifies a token must say which key it is bound to.
	Binding string
	// BindingLookup, when Binding is empty and AccessToken is set, answers
	// the binding instead. The verifier calls it only once the proof's
	// signature, nonce, target and ath checks passed, so a proof that does
	// not verify never costs the lookup (typically a call to the auth
	// backend). Its error is returned as it is.
	BindingLookup func(ctx context.Context) (string, error)
	// TokenBindingLookup is BindingLookup handed AccessToken, consulted the
	// same way when BindingLookup is nil: a caller can pass one lookup made
	// once instead of a closure over each request's token.
	TokenBindingLookup func(ctx context.Context, accessToken string) (string, error)
	// BindingFromProof, when Binding is empty, takes the binding from the
	// proof itself: the RFC 7638 thumbprint of the `jwk` its header names,
	// computed from the members as the header writes them. The verifier
	// still compares it with the thumbprint of the key the signature is
	// checked with, so it asks only whether the proof is good and signed by
	// the key it names — the possession check of an edge that learns the
	// token's binding later, from the auth method. Result.Thumbprint is
	// then that thumbprint; a header with no usable key gives no binding,
	// which refuses a request with an AccessToken as Binding "" does.
	BindingFromProof bool
}

// Verifier checks DPoP proofs. It is safe for concurrent use.
type Verifier struct {
	origin string
	also   []string // AlsoOrigins, normalised, no trailing slash
	// htu is origin then also, taken apart once for the htu fast path.
	htu      []htuOrigin
	nonces   NonceSource
	jtis     JTIStore
	mintJTIs JTIStore
	mintFull MintFullPolicy
	reuse    time.Duration
	iat      time.Duration
	jtiTTL   time.Duration
	now      func() time.Time
	cacheMax int

	mu    sync.Mutex
	cache map[proofSum]time.Time // proof hash → end of its reuse window
	// exp holds the cache's entries in expiry order, so making room drops
	// the expired ones without scanning the cache (a full cache of live
	// entries used to be scanned on every verified proof, under mu).
	exp expiryHeap[proofSum]
}

// proofSum is the SHA-256 of a whole compact proof: the key of the reuse
// cache and the [JTIRecord.ProofSum] that tells a proof presented again from
// another proof with the same jti.
type proofSum [sha256.Size]byte

// sumProof hashes proof without copying it ([stringBytes]).
func sumProof(proof string) proofSum {
	return sha256.Sum256(stringBytes(proof))
}

// stringBytes is a []byte view of s's own bytes, without a copy. A Go string
// is immutable, so the view can never change; it MUST only ever be read.
// Every caller hands it to a function that only reads its input and keeps
// none of it: sha256.Sum256, ed25519.Verify, base64 Decode's source and
// subtle.ConstantTimeCompare.
func stringBytes(s string) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s)) //nolint:gosec // G103: a read-only view of an immutable string
}

// NewVerifier validates cfg and returns a verifier.
func NewVerifier(cfg Config) (*Verifier, error) {
	origin, err := NormalizeHTU(cfg.Origin)
	if err != nil || !strings.HasSuffix(origin, "/") || strings.Count(origin, "/") != 3 {
		return nil, fmt.Errorf("dpop: Origin %q: want scheme://host[:port] with no path", cfg.Origin)
	}
	var also []string
	for _, o := range cfg.AlsoOrigins {
		n, err := NormalizeHTU(o)
		if err != nil || !strings.HasSuffix(n, "/") || strings.Count(n, "/") != 3 {
			return nil, fmt.Errorf("dpop: AlsoOrigins %q: want scheme://host[:port] with no path", o)
		}
		also = append(also, strings.TrimSuffix(n, "/"))
	}
	v := &Verifier{
		also:     also,
		origin:   strings.TrimSuffix(origin, "/"),
		nonces:   cfg.Nonces,
		jtis:     cfg.JTIs,
		mintJTIs: cfg.MintJTIs,
		mintFull: cfg.MintFull,
		reuse:    cfg.ReuseWindow,
		iat:      cfg.IATWindow,
		now:      cfg.Now,
		cacheMax: cfg.SignatureCacheEntries,
		cache:    make(map[proofSum]time.Time),
	}
	switch {
	case v.reuse == 0:
		v.reuse = DefaultReuseWindow
	case v.reuse < 0:
		v.reuse = 0
	case v.reuse > MaxReuseWindow:
		return nil, fmt.Errorf("dpop: ReuseWindow %s exceeds %s", cfg.ReuseWindow, MaxReuseWindow)
	}
	switch {
	case v.iat == 0:
		v.iat = DefaultIATWindow
	case v.iat < 0:
		return nil, fmt.Errorf("dpop: IATWindow %s is negative", cfg.IATWindow)
	}
	switch cfg.MintFull {
	case MintFullRefuse, MintFullAcceptUnrecorded:
	default:
		return nil, fmt.Errorf("dpop: unknown MintFull policy %d", cfg.MintFull)
	}
	switch {
	case cfg.JTIs != nil && cfg.MintJTIs == nil:
		return nil, errors.New("dpop: JTIs set without MintJTIs: unbound proofs need their own store")
	case cfg.JTIs != nil && cfg.MintJTIs == cfg.JTIs:
		return nil, errors.New("dpop: MintJTIs is the same store as JTIs: a mint flood would fill both")
	}
	if v.jtis == nil {
		v.jtis = NewMemoryJTIStore(0)
	}
	if v.mintJTIs == nil {
		v.mintJTIs = NewMemoryJTIStore(DefaultMaxMintJTIs)
	}
	if v.now == nil {
		v.now = time.Now
	}
	if v.cacheMax <= 0 {
		v.cacheMax = DefaultSignatureCacheEntries
	}
	// A jti must be remembered for as long as its proof could be accepted.
	if v.nonces != nil {
		v.jtiTTL = v.nonces.Lifetime()
	} else {
		v.jtiTTL = 2 * v.iat
	}
	v.jtiTTL = max(v.jtiTTL, v.reuse)
	for _, o := range append([]string{v.origin}, v.also...) {
		v.htu = append(v.htu, newHTUOrigin(o))
	}
	return v, nil
}

// Origin returns the normalised configured origin.
func (v *Verifier) Origin() string { return v.origin }

// Nonce returns a fresh nonce for a key, for a response that rotates the
// nonce (DPoP-Nonce on a success) or a mint endpoint that hands one out
// first. It fails when nonces are off.
func (v *Verifier) Nonce(thumbprint string) (string, error) {
	if v.nonces == nil {
		return "", errors.New("dpop: nonces are off")
	}
	return v.nonces.Issue(thumbprint)
}

// claimsIn mirrors Claims with pointers, to tell absent from empty. It is
// filled member by member from a strictly decoded object (exact key case, no
// duplicates), never by encoding/json's case-insensitive field matching.
//
// It lives inside the request's [onceEntry], by value, and is filled in
// place there ([parseClaims]): the entry, the claims and — while it fits —
// the decoded payload the claim strings point into are one allocation. The
// pointers point into the struct itself, so it is filled once where it lives
// and then only read; a copy would still read the original's (unchanging)
// values.
type claimsIn struct {
	JTI, HTM, HTU, ATH, Nonce *string
	IAT                       *int64
	// The values the pointers point at.
	strs [5]string
	iat  int64
	// headerThumb is the proof header's own thumbprint of its jwk
	// (Request.BindingFromProof), once headerThumbDone.
	headerThumb     string
	headerThumbDone bool
	// payload holds the JWS payload [parseCompact] decoded, when it fits
	// (a larger one is decoded onto the heap, never cut). It is written by
	// that decode only, then only read: the claim strings alias it, under
	// strictObject's ownership rule. It is never pooled or reused — each
	// request allocates its own entry.
	payload [claimsPayloadBytes]byte
}

// claimsPayloadBytes is the payload a [claimsIn] holds itself: a proof's
// claims (jti, htm, htu, iat, ath, nonce) take a few hundred bytes.
const claimsPayloadBytes = 512

// privateJWKMembers are the JWK members that only a private or symmetric key
// has (RFC 7518 §6.2.2, §6.3.2, §6.4.1; RFC 8037 §2).
var privateJWKMembers = []string{"d", "p", "q", "dp", "dq", "qi", "oth", "k"}

// Verify checks one request's proof and returns the RFC 7638 thumbprint of
// the key that signed it. See the package documentation for the order of the
// checks and [ErrMissingProof] and its siblings for the refusals.
//
// With [Config.MintFull] set to [MintFullAcceptUnrecorded], Verify may accept
// an unbound proof it did not record; [Verifier.VerifyResult] says when.
func (v *Verifier) Verify(ctx context.Context, req Request) (string, error) {
	r, err := v.VerifyResult(ctx, req)
	return r.Thumbprint, err
}

// VerifyResult is [Verifier.Verify] returning the whole [Result].
func (v *Verifier) VerifyResult(ctx context.Context, req Request) (Result, error) {
	return v.verify(ctx, req)
}

func (v *Verifier) verify(ctx context.Context, req Request) (Result, error) {
	now := v.now()

	// Steps 1-5 depend only on the proof's bytes, the request's method,
	// path and token, the clock and the nonce key. When this request's
	// context already holds them for the same proof and request
	// (WithVerifyOnce), they are not run again; the clock-dependent step 3
	// is, and steps 6 and 7 always are.
	slot := onceSlotFrom(ctx)
	if e := onceMatch(slot, v, req); e != nil {
		// The entry is shared and read-only: nothing below writes to it.
		c := &e.claims
		if err := v.fresh(c, e.thumb, now); err != nil {
			return Result{}, err
		}
		headerThumb := c.headerThumb
		if req.BindingFromProof && req.Binding == "" && !c.headerThumbDone {
			// The entry was made without it: read it from the header.
			headerThumb = proofHeaderThumbprint(req.Proofs[0])
		}
		unrecorded, err := v.bindAndRecord(ctx, req, e.thumb, e.hash, JTIKey{Thumb: e.thumb, JTI: *c.JTI}, headerThumb, now, true)
		if err != nil {
			return Result{}, err
		}
		return Result{Thumbprint: e.thumb, MintUnrecorded: unrecorded, Nonce: claimNonce(c)}, nil
	}
	if fullCheckHook != nil {
		fullCheckHook()
	}
	e, cached, err := v.checkProof(req, now)
	if err != nil {
		return Result{}, err
	}
	c := &e.claims
	unrecorded, err := v.bindAndRecord(ctx, req, e.thumb, e.hash, JTIKey{Thumb: e.thumb, JTI: *c.JTI}, c.headerThumb, now, cached)
	if err != nil {
		return Result{}, err
	}
	onceStore(slot, v, req, e)
	return Result{Thumbprint: e.thumb, MintUnrecorded: unrecorded, Nonce: claimNonce(c)}, nil
}

// claimNonce is the proof's nonce claim, "" when it carried none.
func claimNonce(c *claimsIn) string {
	if c.Nonce == nil {
		return ""
	}
	return *c.Nonce
}

// checkProof runs steps 1-5: header, signature, nonce or iat, htm and htu,
// ath. It answers what they established in a new [onceEntry] — the
// thumbprint, the proof's hash and the claims, decoded into the entry
// itself — which the caller stores in the request's verify-once slot after
// steps 6 and 7 passed, or drops. verified reports that the signature
// verdict came from the reuse cache.
func (v *Verifier) checkProof(req Request, now time.Time) (e *onceEntry, verified bool, err error) {
	// 1. Header.
	switch {
	case len(req.Proofs) == 0 || (len(req.Proofs) == 1 && req.Proofs[0] == ""):
		return nil, false, ErrMissingProof
	case len(req.Proofs) > 1:
		return nil, false, fmt.Errorf("%w: %d DPoP headers", ErrMalformed, len(req.Proofs))
	}
	proof := req.Proofs[0]
	if len(proof) > MaxProofBytes {
		return nil, false, fmt.Errorf("%w: proof longer than %d bytes", ErrMalformed, MaxProofBytes)
	}
	var hb, jb [strictObjectMembers]jsonMember
	h, jwk, rawJWK, key, alg, headerThumb, err := readHeader(proof, req.BindingFromProof && req.Binding == "", &hb, &jb)
	if err != nil {
		return nil, false, err
	}
	// The request's own entry: fresh, never shared before onceStore, never
	// reused. Its payload buffer is written by parseCompact's decode only.
	e = new(onceEntry)
	c := &e.claims
	jp, payload, err := parseCompact(proof, h, jwk, key, alg, &c.payload)
	if err != nil {
		return nil, false, err
	}
	e.thumb = jp.thumbprint()
	e.hash = sumProof(proof)

	// 2. Signature: a cached verdict for these exact bytes, or the check.
	verified = v.cached(&e.hash, now)
	if !verified {
		if err := jp.verify(); err != nil {
			return nil, false, fmt.Errorf("%w: %w", ErrBadSignature, err)
		}
	}
	if jp.built {
		// A key built by this proof's parse passed every check of its jwk,
		// and the proof's signature verified with it: cache it for the
		// jwk's exact text. Only the key is cached, never a verdict.
		deviceKeys.put(rawJWK, jp.key)
	}
	if err := parseClaims(payload, c); err != nil {
		return nil, false, err
	}
	if req.BindingFromProof && req.Binding == "" {
		c.headerThumb, c.headerThumbDone = headerThumb, true
	}

	// 3. Nonce, or iat when nonces are off.
	if err := v.fresh(c, e.thumb, now); err != nil {
		return nil, false, err
	}

	// 4. htm and htu.
	if !strings.HasPrefix(req.Path, "/") {
		return nil, false, fmt.Errorf("%w: request path %q does not start with /", ErrHTUMismatch, req.Path)
	}
	if *c.HTM != req.Method {
		return nil, false, fmt.Errorf("%w: htm %q, request %q", ErrHTMMismatch, *c.HTM, req.Method)
	}
	if err := v.checkHTU(*c.HTU, req.Path); err != nil {
		return nil, false, err
	}

	// 5. ath.
	if req.AccessToken != "" {
		if c.ATH == nil || !athMatches(*c.ATH, req.AccessToken) {
			return nil, false, ErrATHMismatch
		}
	} else if c.ATH != nil {
		return nil, false, fmt.Errorf("%w: ath present without an access token", ErrATHMismatch)
	}
	return e, verified, nil
}

// fresh is step 3: the nonce, or the iat window when nonces are off.
func (v *Verifier) fresh(c *claimsIn, thumb string, now time.Time) error {
	if v.nonces != nil {
		if c.Nonce == nil || *c.Nonce == "" || !v.nonces.Valid(*c.Nonce, thumb) {
			fresh, err := v.nonces.Issue(thumb)
			if err != nil {
				return fmt.Errorf("dpop: issue nonce: %w", err)
			}
			return &NonceError{Nonce: fresh, Missing: c.Nonce == nil || *c.Nonce == ""}
		}
		return nil
	}
	iat := time.Unix(*c.IAT, 0)
	if d := now.Sub(iat); d > v.iat || d < -v.iat {
		return fmt.Errorf("%w: iat %s from now", ErrStaleProof, -d)
	}
	return nil
}

// bindAndRecord runs steps 6 and 7: the binding, then the jti, recorded
// under key (thumb and the proof's jti; typed, so nothing is joined or
// copied for it). headerThumb is the header's own thumbprint of its jwk,
// the binding of Request.BindingFromProof. verified reports that the
// signature verdict is already in the reuse cache. unrecorded is
// [Result.MintUnrecorded].
func (v *Verifier) bindAndRecord(ctx context.Context, req Request, thumb string, hash proofSum, key JTIKey, headerThumb string, now time.Time, verified bool) (unrecorded bool, err error) {
	// 6. Binding: given, taken from the proof, or looked up now that the
	// proof verified.
	binding := req.Binding
	if binding == "" && req.BindingFromProof {
		binding = headerThumb
	}
	if binding == "" && req.AccessToken != "" {
		switch {
		case req.BindingLookup != nil:
			binding, err = req.BindingLookup(ctx)
		case req.TokenBindingLookup != nil:
			binding, err = req.TokenBindingLookup(ctx, req.AccessToken)
		}
		if err != nil {
			return false, err
		}
	}
	switch {
	case binding != "":
		if subtle.ConstantTimeCompare([]byte(binding), []byte(thumb)) != 1 {
			return false, ErrBindingMismatch
		}
	case req.AccessToken != "":
		return false, fmt.Errorf("%w: access token presented with no binding to check", ErrBindingMismatch)
	}

	// 7. jti, last: only a proof that passed every other check is recorded,
	// so refused proofs never take room in the store. The insert is atomic;
	// a jti already there is a replay unless it is this very proof inside
	// its reuse window.
	store, mint := v.jtis, binding == ""
	if mint {
		store = v.mintJTIs // unbound: kept apart, see Config.MintJTIs
	}
	rec := JTIRecord{Thumbprint: thumb, ProofSum: hash, FirstSeen: now}
	got, created, err := store.Record(ctx, key, rec, v.jtiTTL)
	switch {
	case err != nil && mint && v.mintFull == MintFullAcceptUnrecorded && errors.Is(err, ErrJTIStoreFull):
		// Best-effort replay protection for minting (Config.MintFull):
		// accepted, not recorded, and reported to the caller.
		unrecorded, created = true, true
	case err != nil:
		return false, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	if !created {
		if got.ProofSum != hash || v.reuse <= 0 || now.Sub(got.FirstSeen) >= v.reuse {
			return false, ErrReplay
		}
	}

	if !verified {
		v.remember(&hash, now)
	}
	return unrecorded, nil
}

// checkHeader reads the protected header first, to tell the header
// refusals apart: alg outside the allowlist, a typ other than dpop+jwt, and
// a jwk with private members. The rest of the JWS is [parseCompact]'s.
func checkHeader(proof string) (jose.SignatureAlgorithm, error) {
	alg, _, err := checkHeaderThumb(proof, false)
	return alg, err
}

// checkHeaderThumb is checkHeader that, when thumb is true, also answers
// the header's own thumbprint of its jwk ([headerThumbprint]).
func checkHeaderThumb(proof string, thumb bool) (jose.SignatureAlgorithm, string, error) {
	var hb, jb [strictObjectMembers]jsonMember
	_, _, _, _, alg, tp, err := readHeader(proof, thumb, &hb, &jb)
	return alg, tp, err
}

// readHeader is checkHeaderThumb answering the decoded header h too, its
// members held in hb, and the header's jwk: its exact text rawJWK (the
// device key cache's key) and either the cached key built from that text,
// or — key nil — the jwk decoded (its members in jb) and free of private
// members. tp is the header's own thumbprint of its jwk
// ([headerThumbprint]) when thumb is true.
//
// The results are separate values, not a struct: escape analysis follows a
// struct as a whole, so a key or a string leaving through one would move hb
// and jb to the heap.
//
// A jwk whose exact text is in the device key cache is not decoded or
// checked again: the cached key was built from that same text, which
// passed every check below and [jwkKey]'s, and they read nothing but the
// text. Every other jwk is decoded and checked here, its key built by
// parseCompact.
func readHeader(proof string, thumb bool, hb, jb *[strictObjectMembers]jsonMember) (h, jwk jsonObject, rawJWK []byte, key *deviceKey, alg jose.SignatureAlgorithm, tp string, err error) {
	seg, _, ok := strings.Cut(proof, ".")
	if !ok {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: not a compact JWS", ErrMalformed)
	}
	// raw is this function's own decode output, written by nobody after
	// it: strictObject may alias it (its ownership rule), and so may the
	// jwk decoded from a sub-slice of it. alg, h and jwk, returned, alias it
	// too. The decode is go-jose's lenient one, so the header refusals below
	// keep their classes for a non-canonical segment; parseCompact refuses
	// that afterwards.
	raw, err := base64.RawURLEncoding.DecodeString(seg)
	if err != nil {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: header: %w", ErrMalformed, err)
	}
	h, err = strictObject(raw, hb)
	if err != nil {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: header: %w", ErrMalformed, err)
	}
	algName, err := optString(h, "alg")
	if err != nil {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: header: %w", ErrMalformed, err)
	}
	alg = jose.SignatureAlgorithm(algName)
	if alg != jose.ES256 && alg != jose.EdDSA {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: %q", ErrBadAlg, algName)
	}
	typ, err := optString(h, "typ")
	if err != nil {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: header: %w", ErrMalformed, err)
	}
	if !strings.EqualFold(typ, ProofType) {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: %q", ErrBadType, typ)
	}
	rawJWK, ok = h.memberBytes(raw, "jwk")
	if !ok {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: no jwk", ErrBadKey)
	}
	if key = deviceKeys.get(rawJWK); key != nil {
		if thumb {
			// headerThumbprint of a jwk a device key was built from is the
			// key's thumbprint, unless the header also has a member named
			// jwk in another letter case, which only the legacy computation
			// reproduces.
			tp = key.thumb
			if legacyJWKMember(h) {
				tp = legacyHeaderThumbprint(raw)
			}
		}
		return h, nil, rawJWK, key, alg, tp, nil
	}
	jwk, err = strictObject(rawJWK, jb)
	if err != nil {
		return nil, nil, nil, nil, "", "", fmt.Errorf("%w: jwk: %w", ErrBadKey, err)
	}
	for _, member := range jwk {
		for _, m := range privateJWKMembers {
			if strings.EqualFold(member.name, m) {
				return nil, nil, nil, nil, "", "", fmt.Errorf("%w: jwk carries private member %q", ErrBadKey, member.name)
			}
		}
	}
	if thumb {
		tp = headerThumbprint(h, jwk, raw)
	}
	return h, jwk, rawJWK, nil, alg, tp, nil
}

// parseClaims reads the claims from payload into c, the zero claims of a
// new entry. payload is the JWS payload [parseCompact] decoded from the proof
// into a buffer of its own — c's payload array, or a heap buffer when it
// does not fit — which nothing writes after the decode. strictObject may
// therefore alias it (its ownership rule), and the claim strings do: they
// keep the payload alive, never change. On an error c is partly filled and
// dropped with its entry.
func parseClaims(payload []byte, c *claimsIn) error {
	var mb [strictObjectMembers]jsonMember
	m, err := strictObject(payload, &mb)
	if err != nil {
		return fmt.Errorf("%w: claims: %w", ErrMalformed, err)
	}
	for i, f := range [...]struct {
		key string
		dst **string
	}{{"jti", &c.JTI}, {"htm", &c.HTM}, {"htu", &c.HTU}, {"ath", &c.ATH}, {"nonce", &c.Nonce}} {
		v, ok, err := optStringOK(m, f.key)
		if err != nil {
			return fmt.Errorf("%w: claims: %w", ErrMalformed, err)
		}
		if ok {
			c.strs[i] = v
			*f.dst = &c.strs[i]
		}
	}
	if raw, ok := m.get("iat"); ok {
		// json.Unmarshal leaves null as 0; RFC 9449 requires a number.
		iat, err := int64Member(raw)
		if err != nil || raw == "null" {
			return fmt.Errorf("%w: claims: iat is not an integer", ErrMalformed)
		}
		c.iat = iat
		c.IAT = &c.iat
	}
	switch {
	case c.JTI == nil || *c.JTI == "":
		return fmt.Errorf("%w: no jti", ErrMalformed)
	case len(*c.JTI) > MaxJTIBytes:
		return fmt.Errorf("%w: jti longer than %d bytes", ErrMalformed, MaxJTIBytes)
	case c.HTM == nil || *c.HTM == "":
		return fmt.Errorf("%w: no htm", ErrMalformed)
	case c.HTU == nil || *c.HTU == "":
		return fmt.Errorf("%w: no htu", ErrMalformed)
	case c.IAT == nil:
		return fmt.Errorf("%w: no iat", ErrMalformed)
	}
	return nil
}

// cached reports whether a proof with this hash verified inside its reuse
// window.
func (v *Verifier) cached(hash *proofSum, now time.Time) bool {
	if v.reuse <= 0 {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	until, ok := v.cache[*hash]
	if !ok {
		return false
	}
	if !now.Before(until) {
		delete(v.cache, *hash)
		return false
	}
	return true
}

// remember caches a verified signature until the end of the reuse window.
func (v *Verifier) remember(hash *proofSum, now time.Time) {
	if v.reuse <= 0 {
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	// Entries leave in expiry order; one already gone (cached dropped it,
	// or it was cached again with a later end) is skipped.
	for len(v.exp) > 0 && !now.Before(v.exp[0].expires) {
		x := v.exp.pop()
		if until, ok := v.cache[x.key]; ok && until.Equal(x.expires) {
			delete(v.cache, x.key)
		}
	}
	if _, ok := v.cache[*hash]; !ok && len(v.cache) >= v.cacheMax {
		// Full of live entries: this proof's signature is simply checked
		// again if it is presented again.
		return
	}
	until := now.Add(v.reuse)
	v.cache[*hash] = until
	v.exp.push(expiry[proofSum]{key: *hash, expires: until})
}

// checkHTU is step 4's htu: the claim against the configured origins plus
// the request path (its query dropped). The fast path ([Verifier.htuFast])
// accepts the canonical form without building anything; whatever it does
// not accept is decided by the full comparison, with its result and message.
func (v *Verifier) checkHTU(claim, reqPath string) error {
	path, _, _ := strings.Cut(reqPath, "?")
	if v.htuFast(claim, path) {
		return nil
	}
	return v.checkHTUFull(claim, reqPath, path)
}

// checkHTUFull is the full htu comparison: both sides normalised
// ([NormalizeHTU]) and compared, origin by origin.
func (v *Verifier) checkHTUFull(claim, reqPath, path string) error {
	want, err := NormalizeHTU(v.origin + path)
	if err != nil {
		return fmt.Errorf("%w: request path %q: %w", ErrHTUMismatch, reqPath, err)
	}
	if got, err := NormalizeHTU(claim); err != nil || !v.htuMatches(got, want, path) {
		return fmt.Errorf("%w: htu %q, want %q", ErrHTUMismatch, claim, want)
	}
	return nil
}

// athMatches reports whether claim is the ath of token ([AccessTokenHash]),
// comparing in constant time without building a string: the token is hashed
// through a read-only view ([stringBytes]) and encoded on the stack.
func athMatches(claim, token string) bool {
	sum := sha256.Sum256(stringBytes(token))
	var enc [thumbprintLen]byte
	base64.RawURLEncoding.Encode(enc[:], sum[:])
	return subtle.ConstantTimeCompare(stringBytes(claim), enc[:]) == 1
}

// htuMatches reports whether got is the configured origin plus path, or one
// of AlsoOrigins plus path.
func (v *Verifier) htuMatches(got, want, path string) bool {
	if got == want {
		return true
	}
	for _, o := range v.also {
		if w, err := NormalizeHTU(o + path); err == nil && got == w {
			return true
		}
	}
	return false
}
