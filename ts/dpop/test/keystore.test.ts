import { mkdtemp, readFile, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

import { IDBFactory } from "fake-indexeddb";
import { describe, expect, it } from "vitest";

import {
  defaultKeyStore,
  dpopKey,
  FallbackKeyStore,
  generateKeyPair,
  IndexedDBKeyStore,
  loadOrCreateKey,
  MemoryKeyStore,
  type KeyStore,
} from "../src/key";
import { FileKeyStore } from "../src/node";
import { createProof } from "../src/proof";
import { verifyProof } from "./helpers";

/** A key from the store still signs proofs a server accepts. */
async function signsWith(pair: CryptoKeyPair): Promise<boolean> {
  return verifyProof(
    await createProof(await dpopKey(pair), { htm: "GET", htu: "https://a.example/" }),
  );
}

describe("MemoryKeyStore and loadOrCreateKey", () => {
  it("makes the key the store pins with keyAlg (a store that persists only P-256)", async () => {
    // A project store that writes the key as a P-256 JWK and imports it back
    // as P-256: without keyAlg it was given an Ed25519 key it cannot import,
    // and its next load returned nothing (the key lost, the session with it).
    let saved: JsonWebKey | undefined;
    const p256Store: KeyStore = {
      needsExtractableKey: true,
      keyAlg: "ES256",
      async load() {
        if (!saved) return undefined;
        const alg = { name: "ECDSA", namedCurve: "P-256" };
        const privateKey = await crypto.subtle.importKey("jwk", saved, alg, true, ["sign"]);
        const pub = { ...saved };
        delete pub.d;
        delete pub.key_ops;
        const publicKey = await crypto.subtle.importKey("jwk", pub, alg, true, ["verify"]);
        return { privateKey, publicKey };
      },
      async save(pair) {
        saved = await crypto.subtle.exportKey("jwk", pair.privateKey);
      },
      clear() {
        saved = undefined;
        return Promise.resolve();
      },
    };
    const a = await loadOrCreateKey(p256Store);
    expect(a.alg).toBe("ES256");
    const b = await loadOrCreateKey(p256Store);
    expect(b.thumbprint).toBe(a.thumbprint);
    expect(await signsWith(b.keyPair)).toBe(true);

    const ed = await loadOrCreateKey(Object.assign(new MemoryKeyStore(), { keyAlg: "EdDSA" as const }));
    expect(ed.alg).toBe("EdDSA");
  });

  it("FallbackKeyStore pins the algorithm of the store in use", () => {
    const primary = Object.assign(new MemoryKeyStore(), { keyAlg: "ES256" as const });
    expect(new FallbackKeyStore(primary).keyAlg).toBe("ES256");
    expect(new FallbackKeyStore(new MemoryKeyStore()).keyAlg).toBeUndefined();
  });

  it("creates a key once, then loads the same one", async () => {
    const store = new MemoryKeyStore();
    expect(await store.load()).toBeUndefined();
    const a = await loadOrCreateKey(store);
    const b = await loadOrCreateKey(store);
    expect(b.thumbprint).toBe(a.thumbprint);
    expect(a.keyPair.privateKey.extractable).toBe(false);
    await store.clear();
    expect(await store.load()).toBeUndefined();
    expect((await loadOrCreateKey(store)).thumbprint).not.toBe(a.thumbprint);
  });

  it("generates an extractable key only for a store that asks", async () => {
    const inner = new MemoryKeyStore();
    const store: KeyStore = {
      needsExtractableKey: true,
      load: () => inner.load(),
      save: (p) => inner.save(p),
      clear: () => inner.clear(),
    };
    expect((await loadOrCreateKey(store)).keyPair.privateKey.extractable).toBe(true);
  });
});

describe("IndexedDBKeyStore", () => {
  it("persists a non-extractable key across store instances, still able to sign", async () => {
    const indexedDB = new IDBFactory();
    const first = await loadOrCreateKey(new IndexedDBKeyStore({ indexedDB }));
    expect(first.keyPair.privateKey.extractable).toBe(false);

    // A second instance stands for the next page load.
    const reloaded = new IndexedDBKeyStore({ indexedDB });
    const pair = await reloaded.load();
    expect(pair).toBeDefined();
    expect(pair!.privateKey.extractable).toBe(false);
    expect((await dpopKey(pair!)).thumbprint).toBe(first.thumbprint);
    expect(await signsWith(pair!)).toBe(true);

    await reloaded.clear();
    expect(await new IndexedDBKeyStore({ indexedDB }).load()).toBeUndefined();
  });

  it("keeps keys under different record keys apart", async () => {
    const indexedDB = new IDBFactory();
    const a = await loadOrCreateKey(new IndexedDBKeyStore({ indexedDB, key: "a" }));
    const b = await loadOrCreateKey(new IndexedDBKeyStore({ indexedDB, key: "b" }));
    expect(a.thumbprint).not.toBe(b.thumbprint);
    expect((await loadOrCreateKey(new IndexedDBKeyStore({ indexedDB, key: "a" }))).thumbprint).toBe(
      a.thumbprint,
    );
  });

  it("fails clearly where there is no IndexedDB", async () => {
    await expect(new IndexedDBKeyStore().load()).rejects.toThrow(/IndexedDB is not available/);
  });
});

describe("one key per store, whoever writes last", () => {
  it("uses the key the store holds after saving, not the one it generated", async () => {
    // Another page on the same store writes its key right after ours.
    const inner = new MemoryKeyStore();
    const other = await generateKeyPair();
    const store: KeyStore = {
      load: () => inner.load(),
      save: async (p) => {
        await inner.save(p);
        await inner.save(other);
      },
      clear: () => inner.clear(),
    };
    const key = await loadOrCreateKey(store);
    expect(key.thumbprint).toBe((await dpopKey(other)).thumbprint);
  });

  it("makes ONE key for two pages creating one at the same moment on IndexedDB", async () => {
    const indexedDB = new IDBFactory();
    const [a, b] = await Promise.all([
      loadOrCreateKey(new IndexedDBKeyStore({ indexedDB })),
      loadOrCreateKey(new IndexedDBKeyStore({ indexedDB })),
    ]);
    expect(a.thumbprint).toBe(b.thumbprint);
    const stored = await new IndexedDBKeyStore({ indexedDB }).load();
    expect((await dpopKey(stored!)).thumbprint).toBe(a.thumbprint);
  });

  it("saveIfAbsent keeps a pair that is already there", async () => {
    const indexedDB = new IDBFactory();
    const store = new IndexedDBKeyStore({ indexedDB });
    const first = await generateKeyPair();
    const second = await generateKeyPair();
    expect(await dpopKey(await store.saveIfAbsent(first))).toEqual(await dpopKey(first));
    const kept = await store.saveIfAbsent(second);
    expect((await dpopKey(kept)).thumbprint).toBe((await dpopKey(first)).thumbprint);
  });
});

describe("FallbackKeyStore and defaultKeyStore", () => {
  const broken: KeyStore = {
    load: () => Promise.reject(new Error("idb broken")),
    save: () => Promise.reject(new Error("idb broken")),
    clear: () => Promise.reject(new Error("idb broken")),
  };

  it("goes on in memory once the primary store fails, and says so once", async () => {
    const seen: unknown[] = [];
    const store = new FallbackKeyStore(broken, new MemoryKeyStore(), (e) => seen.push(e));
    const key = await loadOrCreateKey(store);
    expect(store.usingFallback).toBe(true);
    expect((await loadOrCreateKey(store)).thumbprint).toBe(key.thumbprint);
    await store.clear();
    expect(await store.load()).toBeUndefined();
    expect(seen).toHaveLength(1);
  });

  it("uses the primary store while it works", async () => {
    const primary = new MemoryKeyStore();
    const store = new FallbackKeyStore(primary);
    const key = await loadOrCreateKey(store);
    expect(store.usingFallback).toBe(false);
    expect((await dpopKey((await primary.load())!)).thumbprint).toBe(key.thumbprint);
  });

  it("defaultKeyStore: IndexedDB that fails to open still yields a working key", async () => {
    const g = globalThis as { indexedDB?: unknown };
    const saved = g.indexedDB;
    g.indexedDB = {
      open: () => {
        throw new Error("blocked");
      },
    };
    try {
      const store = defaultKeyStore();
      expect(store).toBeInstanceOf(FallbackKeyStore);
      const key = await loadOrCreateKey(store);
      expect(await signsWith(key.keyPair)).toBe(true);
    } finally {
      g.indexedDB = saved;
    }
  });

  it("defaultKeyStore: memory where there is no IndexedDB", () => {
    const g = globalThis as { indexedDB?: unknown };
    const saved = g.indexedDB;
    delete g.indexedDB;
    try {
      expect(defaultKeyStore()).toBeInstanceOf(MemoryKeyStore);
    } finally {
      if (saved !== undefined) g.indexedDB = saved;
    }
  });
});

describe("key store edges: fallback seeding, atomic discard, bad records", () => {
  const flaky = () => {
    const inner = new MemoryKeyStore();
    let broken = false;
    const fail = () => Promise.reject(new Error("idb flaked"));
    const store: KeyStore = {
      load: () => (broken ? fail() : inner.load()),
      save: (p) => (broken ? fail() : inner.save(p)),
      clear: () => (broken ? fail() : inner.clear()),
    };
    return { store, breakIt: () => (broken = true) };
  };

  it("seeds the fallback with the pair the primary last held", async () => {
    const { store, breakIt } = flaky();
    const fb = new FallbackKeyStore(store);
    const key = await loadOrCreateKey(fb);
    breakIt(); // a later reload hits a failing primary
    const again = await loadOrCreateKey(fb);
    expect(fb.usingFallback).toBe(true);
    expect(again.thumbprint).toBe(key.thumbprint);
  });

  it("reports the switch once, however many calls fail at the same time", async () => {
    const seen: unknown[] = [];
    const broken: KeyStore = {
      load: () => Promise.reject(new Error("x")),
      save: () => Promise.reject(new Error("x")),
      clear: () => Promise.reject(new Error("x")),
    };
    const fb = new FallbackKeyStore(broken, new MemoryKeyStore(), (e) => seen.push(e));
    await Promise.all([fb.load(), fb.load(), fb.load()]);
    expect(seen).toHaveLength(1);
  });

  it("clearIf deletes only the record with that thumbprint, in one transaction", async () => {
    const indexedDB = new IDBFactory();
    const store = new IndexedDBKeyStore({ indexedDB });
    const key = await loadOrCreateKey(store);
    expect(await store.clearIf("not-this-one")).toBe(false);
    expect((await dpopKey((await store.load())!)).thumbprint).toBe(key.thumbprint);
    expect(await store.clearIf(key.thumbprint)).toBe(true);
    expect(await store.load()).toBeUndefined();
    expect(await store.clearIf(key.thumbprint)).toBe(false);
  });

  it("keeps a stored P-256 pair and signs ES256 with it: the session is bound to it", async () => {
    const store = new MemoryKeyStore();
    const p256 = await generateKeyPair(false, "ES256");
    await store.save(p256);
    const key = await loadOrCreateKey(store);
    expect(key.alg).toBe("ES256");
    expect(key.keyPair.privateKey).toBe(p256.privateKey);
    expect(await signsWith(key.keyPair)).toBe(true);
  });

  it("treats a stored record that is not an Ed25519 or P-256 pair as absent and replaces it", async () => {
    const store = new MemoryKeyStore();
    const p384 = await crypto.subtle.generateKey({ name: "ECDSA", namedCurve: "P-384" }, false, [
      "sign",
      "verify",
    ]);
    await store.save(p384);
    const key = await loadOrCreateKey(store);
    expect(await signsWith(key.keyPair)).toBe(true);
    expect((await dpopKey((await store.load())!)).thumbprint).toBe(key.thumbprint);
  });
});

describe("FileKeyStore", () => {
  const dir = () => mkdtemp(join(tmpdir(), "w17-dpop-"));

  it("must be told it writes the private key out", () => {
    expect(() => new FileKeyStore("/tmp/x", {} as never)).toThrow(/exportPrivateKey/);
    expect(() => new FileKeyStore("/tmp/x", { exportPrivateKey: "yes" } as never)).toThrow(
      /exportPrivateKey/,
    );
    expect(() => new FileKeyStore("", { exportPrivateKey: true })).toThrow(/path/);
  });

  it("writes a PKCS #8 PEM with mode 0600 and loads the same key back", async () => {
    const path = join(await dir(), "device.pem");
    const store = new FileKeyStore(path, { exportPrivateKey: true });
    expect(await store.load()).toBeUndefined();
    const created = await loadOrCreateKey(store);

    const pem = await readFile(path, "utf8");
    expect(pem).toMatch(
      /^-----BEGIN PRIVATE KEY-----\n([A-Za-z0-9+/=]{1,64}\n)+-----END PRIVATE KEY-----\n$/,
    );
    expect((await stat(path)).mode & 0o777).toBe(0o600);

    const pair = await new FileKeyStore(path, { exportPrivateKey: true }).load();
    expect((await dpopKey(pair!)).thumbprint).toBe(created.thumbprint);
    expect(await signsWith(pair!)).toBe(true);

    await store.clear();
    await store.clear(); // twice: a missing file is fine
    expect(await store.load()).toBeUndefined();
  });

  it.each(["EdDSA", "ES256"] as const)(
    "loads a %s key file with its own algorithm",
    async (alg) => {
      const path = join(await dir(), "device.pem");
      const store = new FileKeyStore(path, { exportPrivateKey: true });
      const made = await dpopKey(await generateKeyPair(true, alg));
      await store.save(made.keyPair);
      const loaded = await dpopKey(
        (await new FileKeyStore(path, { exportPrivateKey: true }).load())!,
      );
      expect(loaded.alg).toBe(alg);
      expect(loaded.thumbprint).toBe(made.thumbprint);
      expect(await signsWith(loaded.keyPair)).toBe(true);
    },
  );

  // The PEM the Go SDK's dpop.Key.SaveFile writes for each key type (keys
  // made for this test only), so a key w17ctl or a Go process made loads here.
  it.each([
    ["EdDSA", "MC4CAQAwBQYDK2VwBCIEIPnAzKtuvYpncUDUk/eMwyZVYDc2xQqCZ+lUfg6atw2v"],
    [
      "ES256",
      "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg0OgTcqmKzpDBs8PG" +
        "IH4jA2NEkfuld9pkG44YW38Zp5+hRANCAASHOvFAtXv37BtYHXKeug0extrtCRof" +
        "J8iIawwkjQfoDMpeC77q+t64FUJLC/SduGr94mL4Ii49xMqg5H/CQDRR",
    ],
  ] as const)("loads a %s key file the Go SDK wrote", async (alg, b64) => {
    const path = join(await dir(), "device.pem");
    await writeFile(
      path,
      `-----BEGIN PRIVATE KEY-----\n${(b64.match(/.{1,64}/g) ?? []).join("\n")}\n-----END PRIVATE KEY-----\n`,
      { mode: 0o600 },
    );
    const loaded = await dpopKey(
      (await new FileKeyStore(path, { exportPrivateKey: true }).load())!,
    );
    expect(loaded.alg).toBe(alg);
    expect(await signsWith(loaded.keyPair)).toBe(true);
  });

  it("replaces an existing file rather than writing into it", async () => {
    const path = join(await dir(), "device.pem");
    await writeFile(path, "old", { mode: 0o644 });
    const store = new FileKeyStore(path, { exportPrivateKey: true });
    await store.save(await generateKeyPair(true));
    expect((await stat(path)).mode & 0o777).toBe(0o600);
    expect(await store.load()).toBeDefined();
  });

  it("refuses a file that holds no private key", async () => {
    const path = join(await dir(), "device.pem");
    await writeFile(path, "-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n");
    await expect(new FileKeyStore(path, { exportPrivateKey: true }).load()).rejects.toThrow(
      /PRIVATE KEY/,
    );
  });
});
