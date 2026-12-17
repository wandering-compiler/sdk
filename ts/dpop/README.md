# @w17/dpop

The DPoP (RFC 9449) client the w17 browser clients sign their requests with.

- A device key made and kept by WebCrypto in IndexedDB; the private half never
  leaves the browser. A new key is Ed25519 (proofs signed EdDSA); a browser
  whose WebCrypto has no Ed25519 gets ECDSA P-256 (ES256). A stored key keeps
  the algorithm it was made with.
- Its RFC 7638 thumbprint, the device id the console shows.
- Proofs for a request, and a `fetch` wrapper that follows the server's nonces
  and types the `DEVICE_REVOKED` and `SESSION_EXPIRED` refusals.
- The stream-ticket helper for event streams.

It has no runtime dependencies. The Go verifier checks its proofs from a
committed fixtures (`go/lib/dpop/testdata/ts_proofs.json` for ES256,
`ts_proofs_eddsa.json` for EdDSA; `npm run fixture` regenerates both). The admin runtime carries a copy of its browser sources
(`make sync-admin-dpop`).

`npm test` runs the tests (vitest).
