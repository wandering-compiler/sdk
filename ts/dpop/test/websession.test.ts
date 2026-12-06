import { describe, expect, it, vi } from "vitest";

import { DpopOriginError, DpopRefusedError, isDeviceRevoked, isSessionExpired } from "../src/fetch";
import { MemoryKeyStore } from "../src/key";
import { accessTokenHash } from "../src/proof";
import { CLIENT_WEB, createWebSessionFetch, HEADER_CLIENT } from "../src/websession";
import { json, scriptedFetch, useNonce, verifyProof, type Reply } from "./helpers";

const ORIGIN = "https://app.example.com";
const ok = () => new Response("ok", { status: 200 });

async function setup(reply: Reply = () => ok(), token: string | null = "cookie-token") {
  const server = scriptedFetch(reply);
  const store = new MemoryKeyStore();
  let ath: string | null = token ? await accessTokenHash(token) : null;
  const getAth = vi.fn(() => ath);
  const f = createWebSessionFetch({
    origins: [ORIGIN],
    keyStore: store,
    getAth,
    fetch: server.fetch,
  });
  return { f, server, store, getAth, setAth: (a: string | null) => (ath = a) };
}

describe("createWebSessionFetch: what a request carries", () => {
  it("sends W17-Client: web, same-origin credentials, no Authorization and a proof with the session's ath", async () => {
    const { f, server } = await setup();
    const resp = await f(`${ORIGIN}/api/v1/things?x=1`, { method: "PATCH", body: "{}" });
    expect(resp.status).toBe(200);
    const s = server.sent[0]!;
    expect(s.req.headers.get(HEADER_CLIENT)).toBe(CLIENT_WEB);
    expect(s.req.credentials).toBe("same-origin");
    expect(s.req.redirect).toBe("error");
    expect(s.req.headers.has("Authorization")).toBe(false);
    expect(s.proof!.claims).toMatchObject({
      htm: "PATCH",
      htu: `${ORIGIN}/api/v1/things`,
      ath: await accessTokenHash("cookie-token"),
    });
    expect(await verifyProof(s.proofRaw!)).toBe(true);
    expect(s.body).toBe("{}");
  });

  it("removes an Authorization header the caller set: it would win over the cookie", async () => {
    const { f, server } = await setup();
    await f(`${ORIGIN}/r`, { headers: { Authorization: "Bearer stolen", DPoP: "forged" } });
    const s = server.sent[0]!;
    expect(s.req.headers.has("Authorization")).toBe(false);
    expect(s.proofRaw).not.toBe("forged");
    expect(await verifyProof(s.proofRaw!)).toBe(true);
  });

  it("signs a mint with an UNBOUND proof even while a session is held", async () => {
    const { f, server, getAth } = await setup();
    await f(`${ORIGIN}/api/v1/auth/sign-in`, { method: "POST", mint: true });
    const s = server.sent[0]!;
    expect(s.req.headers.get(HEADER_CLIENT)).toBe(CLIENT_WEB);
    expect(s.proof!.claims).not.toHaveProperty("ath");
    expect(s.req.headers.has("Authorization")).toBe(false);
    expect(getAth).not.toHaveBeenCalled();
  });

  it("treats a mintPaths path as a mint", async () => {
    const server = scriptedFetch(() => ok());
    const f = createWebSessionFetch({
      origins: [ORIGIN],
      keyStore: new MemoryKeyStore(),
      getAth: () => "some-ath",
      mintPaths: ["/api/v1/auth/sign-in"],
      fetch: server.fetch,
    });
    await f(`${ORIGIN}/api/v1/auth/sign-in`, { method: "POST" });
    expect(server.sent[0]!.proof!.claims).not.toHaveProperty("ath");
  });

  it("sends an anonymous request with no proof when no session is held", async () => {
    const { f, server, store } = await setup(undefined, null);
    const save = vi.spyOn(store, "save");
    await f(`${ORIGIN}/api/v1/public`);
    const s = server.sent[0]!;
    expect(s.req.headers.get(HEADER_CLIENT)).toBe(CLIENT_WEB);
    expect(s.proofRaw).toBeNull();
    expect(save).not.toHaveBeenCalled();
  });

  it("reads the ath synchronously, so a session ended right after the call still signs it", async () => {
    const { f, server, setAth } = await setup();
    const p = f(`${ORIGIN}/api/v1/auth/logout`, { method: "POST" });
    setAth(null);
    await p;
    expect(server.sent[0]!.proof!.claims.ath).toBe(await accessTokenHash("cookie-token"));
  });

  it("refuses another origin before sending or reading the ath", async () => {
    const { f, server, getAth } = await setup();
    await expect(f("https://evil.example.com/x")).rejects.toBeInstanceOf(DpopOriginError);
    expect(server.sent).toHaveLength(0);
    expect(getAth).not.toHaveBeenCalled();
  });

  it("refuses no-cors and a misconfigured origin", async () => {
    const { f } = await setup();
    await expect(f(`${ORIGIN}/x`, { mode: "no-cors" })).rejects.toThrow(/no-cors/);
    expect(() =>
      createWebSessionFetch({
        origins: ["https://a.example.com/path"],
        keyStore: new MemoryKeyStore(),
      }),
    ).toThrow(/scheme:\/\/host/);
    expect(() => createWebSessionFetch({ origins: [], keyStore: new MemoryKeyStore() })).toThrow(
      /at least one origin/,
    );
  });
});

describe("createWebSessionFetch: nonces and refusals", () => {
  it("retries once with the nonce a use_dpop_nonce challenge sends, keeping the ath", async () => {
    const { f, server } = await setup((_req, n) => (n === 1 ? useNonce("n-1") : ok()));
    const resp = await f(`${ORIGIN}/api/v1/me`, { method: "POST", body: "{}" });
    expect(resp.status).toBe(200);
    expect(server.sent).toHaveLength(2);
    expect(server.sent[0]!.proof!.claims).not.toHaveProperty("nonce");
    expect(server.sent[1]!.proof!.claims).toMatchObject({
      nonce: "n-1",
      ath: await accessTokenHash("cookie-token"),
    });
    expect(server.sent[1]!.body).toBe("{}");
    await f(`${ORIGIN}/api/v1/me`);
    expect(server.sent[2]!.proof!.claims.nonce).toBe("n-1");
  });

  it("does not retry a second challenge", async () => {
    let n = 0;
    const { f, server } = await setup(() => useNonce(`n-${++n}`));
    const resp = await f(`${ORIGIN}/api/v1/me`);
    expect(resp.status).toBe(401);
    expect(server.sent).toHaveLength(2);
  });

  it("throws DpopRefusedError for SESSION_EXPIRED and DEVICE_REVOKED", async () => {
    const expired = await setup(() =>
      json(401, {
        error: { code: "UNAUTHENTICATED", message: "x", details: [{ code: "SESSION_EXPIRED" }] },
      }),
    );
    const e1 = await expired.f(`${ORIGIN}/api/v1/me`).catch((e: unknown) => e);
    expect(isSessionExpired(e1)).toBe(true);
    const revoked = await setup(() =>
      json(401, {
        error: { code: "UNAUTHENTICATED", message: "x", details: [{ code: "DEVICE_REVOKED" }] },
      }),
    );
    const e2 = await revoked.f(`${ORIGIN}/api/v1/me`).catch((e: unknown) => e);
    expect(isDeviceRevoked(e2)).toBe(true);
    expect((e2 as DpopRefusedError).thumbprint).toBe((await revoked.f.key()).thumbprint);
    await (e2 as DpopRefusedError).discardKey();
    expect(await revoked.store.load()).toBeUndefined();
  });

  it("returns other refusals as they are", async () => {
    const { f } = await setup(() =>
      json(403, { error: { code: "PERMISSION_DENIED", message: "no" } }),
    );
    expect((await f(`${ORIGIN}/api/v1/me`)).status).toBe(403);
  });
});
