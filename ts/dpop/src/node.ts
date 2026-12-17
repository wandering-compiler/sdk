// @w17/dpop/node — a device key in a file, for servers, CLIs and tests.
//
// Kept out of the main entry point so a browser bundle never imports a Node
// module. A browser keeps its key in IndexedDB, non-extractable; a file can
// only hold a key that WebCrypto lets out, so this store generates an
// EXTRACTABLE private key and writes it in the clear (mode 0600). That is a
// deliberate trade for a process with no keystore of its own, and the
// constructor makes the caller say so.

import { randomBytes } from "node:crypto";
import { open, readFile, rename, unlink } from "node:fs/promises";
import { basename, dirname, join } from "node:path";

import { base64urlDecode, base64urlEncode } from "./base64url";
import type { KeyStore } from "./key";

/** Options of {@link FileKeyStore}. */
export interface FileKeyStoreOptions {
  /**
   * Must be `true`: the store writes the private key to disk, so it generates
   * the key extractable. There is no default; leaving it out throws.
   */
  exportPrivateKey: true;
}

const P256: EcKeyImportParams = { name: "ECDSA", namedCurve: "P-256" };
const ED25519: Algorithm = { name: "Ed25519" };
const PEM_LABEL = "PRIVATE KEY";

function toPEM(der: Uint8Array): string {
  const b64 = base64urlEncode(der).replace(/-/g, "+").replace(/_/g, "/");
  const padded = b64 + "=".repeat((4 - (b64.length % 4)) % 4);
  const lines = padded.match(/.{1,64}/g) ?? [];
  return `-----BEGIN ${PEM_LABEL}-----\n${lines.join("\n")}\n-----END ${PEM_LABEL}-----\n`;
}

function fromPEM(pem: string): Uint8Array<ArrayBuffer> {
  const m = /-----BEGIN PRIVATE KEY-----([\s\S]+?)-----END PRIVATE KEY-----/.exec(pem);
  if (!m?.[1]) throw new Error("dpop: no PKCS #8 PRIVATE KEY PEM block");
  const b64 = m[1].replace(/\s+/g, "").replace(/=+$/, "").replace(/\+/g, "-").replace(/\//g, "_");
  return new Uint8Array(base64urlDecode(b64));
}

// The DER of the Ed25519 algorithm identifier's OID, 1.3.101.112 (RFC 8410).
const ED25519_OID = [0x06, 0x03, 0x2b, 0x65, 0x70];

/**
 * Whether a PKCS #8 key is Ed25519: its AlgorithmIdentifier, right after the
 * version, names id-Ed25519. Anything else is imported as P-256, which
 * refuses what it is not.
 */
function isEd25519PKCS8(der: Uint8Array): boolean {
  // 30 len | 02 01 ver | 30 05 | 06 03 2b 65 70 — the OID starts at offset 7
  // (RFC 8410 §10.3). A key with its public half attached (version 1) is
  // longer but still under 128 bytes, so its lengths are one byte too and the
  // OID is at the same place.
  return der[0] === 0x30 && der[1]! < 0x80 && ED25519_OID.every((b, i) => der[7 + i] === b);
}

function isMissing(err: unknown): boolean {
  return (err as { code?: unknown } | null)?.code === "ENOENT";
}

/**
 * A {@link KeyStore} in one file: the private key as a PKCS #8
 * `PRIVATE KEY` PEM block with mode 0600 — the format the Go SDK's
 * `dpop.Key.SaveFile` writes and `dpop.LoadKeyFile` reads, so a Go and a
 * TypeScript process can share one device key. Writes go to a temporary file
 * next to the target and are renamed over it.
 */
export class FileKeyStore implements KeyStore {
  readonly needsExtractableKey = true;
  readonly path: string;

  constructor(path: string, opts: FileKeyStoreOptions) {
    if (opts?.exportPrivateKey !== true) {
      throw new Error(
        "dpop: FileKeyStore writes the private key to disk; pass { exportPrivateKey: true } to accept that",
      );
    }
    if (!path) throw new Error("dpop: FileKeyStore needs a path");
    this.path = path;
  }

  async load(): Promise<CryptoKeyPair | undefined> {
    let pem: string;
    try {
      pem = await readFile(this.path, "utf8");
    } catch (err) {
      if (isMissing(err)) return undefined;
      throw err;
    }
    const der = fromPEM(pem);
    // WebCrypto cannot derive a public key from a private one directly; the
    // private JWK carries the public coordinates, and only those go into the
    // public key. The file keeps its algorithm: a token is bound to it.
    if (isEd25519PKCS8(der)) {
      const privateKey = await crypto.subtle.importKey("pkcs8", der, ED25519, true, ["sign"]);
      const jwk = await crypto.subtle.exportKey("jwk", privateKey);
      if (!jwk.x) throw new Error("dpop: key file is not an Ed25519 key");
      const publicKey = await crypto.subtle.importKey(
        "jwk",
        { kty: "OKP", crv: "Ed25519", x: jwk.x },
        ED25519,
        true,
        ["verify"],
      );
      return { privateKey, publicKey };
    }
    const privateKey = await crypto.subtle.importKey("pkcs8", der, P256, true, ["sign"]);
    const jwk = await crypto.subtle.exportKey("jwk", privateKey);
    if (!jwk.x || !jwk.y) throw new Error("dpop: key file is not an EC P-256 key");
    const publicKey = await crypto.subtle.importKey(
      "jwk",
      { kty: "EC", crv: "P-256", x: jwk.x, y: jwk.y },
      P256,
      true,
      ["verify"],
    );
    return { privateKey, publicKey };
  }

  async save(keyPair: CryptoKeyPair): Promise<void> {
    const der = new Uint8Array(await crypto.subtle.exportKey("pkcs8", keyPair.privateKey));
    const tmp = join(
      dirname(this.path),
      `.${basename(this.path)}.tmp${randomBytes(6).toString("hex")}`,
    );
    const fh = await open(tmp, "wx", 0o600);
    let renamed = false;
    try {
      await fh.writeFile(toPEM(der));
      await fh.sync();
      await fh.close();
      await rename(tmp, this.path);
      renamed = true;
    } finally {
      if (!renamed) {
        await fh.close().catch(() => undefined);
        await unlink(tmp).catch(() => undefined);
      }
    }
  }

  async clear(): Promise<void> {
    try {
      await unlink(this.path);
    } catch (err) {
      if (!isMissing(err)) throw err;
    }
  }
}
