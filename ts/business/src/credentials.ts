/**
 * Which metadata keys carry a request credential (eventbus.isCredentialKey):
 * stripped from an event's envelope, and scrubbed from a Sentry event.
 */

import { isGatewayOwnedKey } from "./principal.js";

// dpop: a DPoP proof (RFC 9449), sent next to `authorization: DPoP <token>` —
// a signed JWS bound to this request.
const CREDENTIAL_HEADERS = new Set(["authorization", "proxy-authorization", "cookie", "set-cookie", "x-w17-credential", "dpop"]);
const CREDENTIAL_SEGMENTS = new Set([
  "auth", "authorization", "apikey", "bearer", "cookie", "credential", "credentials",
  "jwt", "key", "otp", "pass", "passwd", "password", "pwd", "secret", "session",
  "signature", "token",
]);
const GRPC_GATEWAY_PREFIX = "grpcgateway-";
// w17-origins: the system events' chain (sysevents.ORIGINS_KEY), runtime
// plumbing, never an event's metadata.
const TX_KEYS = new Set(["w17-tx-id", "w17-conn-id", "w17-origins"]);

/** Whether a metadata key carries a request credential (eventbus.isCredentialKey). */
export function isCredentialKey(key: string): boolean {
  let k = key.trim().toLowerCase();
  if (k.startsWith(GRPC_GATEWAY_PREFIX)) k = k.slice(GRPC_GATEWAY_PREFIX.length);
  if (CREDENTIAL_HEADERS.has(k)) return true;
  if (isGatewayOwnedKey(k)) return false;
  const segs = k.split(/[-_.]/).filter(Boolean);
  for (let i = 0; i < segs.length; i++) {
    if (CREDENTIAL_SEGMENTS.has(segs[i]!)) return true;
    if (segs[i] === "api" && segs[i + 1] === "key") return true;
  }
  return false;
}

/**
 * callmeta.TransportKey: a key of the hop's transport, not of the call (an
 * HTTP/2 pseudo-header, `content-type`, `user-agent`, `te`, `host`,
 * `grpc-*`). Each gRPC library hands a server a different set of them, so an
 * envelope that kept them differed by language and topology.
 */
export function transportKey(key: string): boolean {
  const k = key.trim().toLowerCase();
  return k.startsWith(":") || k.startsWith("grpc-") || k === "content-type" || k === "user-agent" || k === "te" || k === "host";
}

/** Stripped from an envelope: the transaction keys, the system events' chain (`w17-origins`), the transport's own keys and credentials. */
export function reservedMetadataKey(key: string): boolean {
  return TX_KEYS.has(key.toLowerCase()) || transportKey(key) || isCredentialKey(key);
}
