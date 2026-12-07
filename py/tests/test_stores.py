"""The companion's store aliases (``companion.stores``, W17Stores): the
manifest section — accepted and refused exactly as the Go companion's
``StoreSection.check`` — and the object / KV alias clients over a real
grpclib server standing in for the companion."""

import asyncio
import copy
import json
from datetime import timedelta

import pytest
from google.rpc import error_details_pb2
from grpclib.const import Status
from grpclib.exceptions import GRPCError
from grpclib.server import Server

from w17_business import stores
from w17_business.context import Context
from w17_business.errors import StatusDetailsCodec, error_info
from w17_business.manifest import (
    KNOWN_FEATURES,
    STORES_SERVICE,
    ManifestError,
    StoreAlias,
    StorePlacement,
    from_dict,
)
from w17_business.runtime import BootError, Clients
from w17_business.server import Registry, _to_status

from conftest import MANIFEST


def _section() -> dict:
    return {
        "service": STORES_SERVICE,
        "project_stores": ["media", "cache", "replay"],
        "stores": [
            {"name": "media", "kind": "OBJECT", "legacy_env": ["NOTES_GATEWAY_UPLOAD_MEDIA_ROOT"]},
            {"name": "cache", "kind": "KV", "eviction": "ALLOWED"},
        ],
        "aliases": [
            {"key": "invoices", "store": "media", "path": "billing/invoices", "kind": "OBJECT", "writable": True},
            {"key": "avatars", "store": "media", "path": "avatars", "kind": "OBJECT"},
            {"key": "rates", "store": "cache", "path": "billing:rates", "kind": "KV", "writable": True,
             "default_ttl_ms": 900000},
            {"key": "flags", "store": "cache", "path": "flags", "kind": "KV"},
        ],
        "placements": [
            {"field": "notes.billing.Invoice.pdf", "alias": "invoices", "bucket_path": "/billing/invoices/pdf",
             "expected_objects": 1000, "max_per_bucket": 100, "max_size_bytes": 1024},
        ],
    }


def _manifest(section=None, requires=("companion", "stores")) -> dict:
    d = json.loads(MANIFEST.read_text())
    d["companion"]["stores"] = _section() if section is None else section
    d["requires"] = list(requires)
    return d


# --- manifest -----------------------------------------------------------------


def test_stores_section_is_read():
    assert "stores" in KNOWN_FEATURES
    s = from_dict(_manifest()).companion.stores
    assert s is not None and s.service == STORES_SERVICE
    assert s.project_stores == ("media", "cache", "replay")
    assert [(x.name, x.kind, x.eviction, x.legacy_env) for x in s.stores] == [
        ("media", "OBJECT", "", ("NOTES_GATEWAY_UPLOAD_MEDIA_ROOT",)), ("cache", "KV", "ALLOWED", ())]
    assert s.aliases[0] == StoreAlias("invoices", "media", "billing/invoices", "OBJECT", writable=True)
    assert s.aliases[1].writable is False and s.aliases[2].default_ttl_ms == 900000
    assert s.placements == (StorePlacement("notes.billing.Invoice.pdf", "invoices", "/billing/invoices/pdf",
                                           1000, 100, 1024),)
    # The files section is untouched beside it.
    assert from_dict(_manifest()).companion.files is not None


def test_stores_section_null_is_none():
    d = _manifest(requires=("companion",))
    d["companion"]["stores"] = None
    assert from_dict(d).companion.stores is None


def test_stores_and_requires_go_together():
    with pytest.raises(ManifestError, match='needs "stores" in requires'):
        from_dict(_manifest(requires=("companion",)))
    d = _manifest(requires=("stores",))
    d["companion"].pop("stores")
    with pytest.raises(ManifestError, match='requires "stores" but has no companion.stores section'):
        from_dict(d)
    d["companion"] = None
    with pytest.raises(ManifestError, match='requires "stores" but has no companion.stores section'):
        from_dict(d)
    assert from_dict(_manifest(requires=("stores",))).requires == ("stores",)


def _edit(path, value):
    def edit(s):
        at = s
        for step in path[:-1]:
            at = at[step]
        if value is _DEL:
            del at[path[-1]]
        else:
            at[path[-1]] = value
    return edit


_DEL = object()

# Every refusal of the Go companion's StoreSection.check (and its TestLoadStores).
_REFUSALS = [
    ("wrong service", _edit(("service",), "w17.common.files.W17Files"), "stores.service is .*the companion serves"),
    ("no service", _edit(("service",), _DEL), "stores.service is ''"),
    ("store without name", _edit(("stores", 0, "name"), ""), "stores.stores\\[\\]: name is required"),
    ("store reserved", _edit(("stores", 0, "name"), "w17-dpop"),
     "manifest: companion.stores.stores: w17-dpop is a reserved name: names starting with w17 are the platform's"),
    ("store reserved upper case", _edit(("stores", 1, "name"), "W17cache"), "W17cache is a reserved name"),
    ("store twice", lambda s: s["stores"].append({"name": "media", "kind": "OBJECT"}), "media is listed twice"),
    ("store kind", _edit(("stores", 0, "kind"), "BLOB"), 'media has kind "BLOB"; want OBJECT or KV'),
    ("store kind lowercase", _edit(("stores", 1, "kind"), "kv"), "want OBJECT or KV"),
    ("eviction value", _edit(("stores", 1, "eviction"), "LRU"), 'cache has eviction "LRU"; want NONE or ALLOWED'),
    ("eviction on object", _edit(("stores", 0, "eviction"), "ALLOWED"), "media: eviction is a KV store's setting"),
    ("empty legacy env", _edit(("stores", 0, "legacy_env"), ["A", ""]), "legacy_env must be a list of variable names"),
    ("null legacy env", _edit(("stores", 0, "legacy_env"), [None]), "legacy_env must be a list of variable names"),
    ("alias without key", _edit(("aliases", 0, "key"), ""), "key, store and path are required"),
    ("alias without store", _edit(("aliases", 0, "store"), _DEL), "key, store and path are required"),
    ("alias without path", _edit(("aliases", 1, "path"), _DEL), "key, store and path are required"),
    ("alias reserved", _edit(("aliases", 0, "key"), "W17x"),
     "manifest: companion.stores.aliases: W17x is a reserved key: keys starting with w17 are the platform's"),
    ("alias reserved lower case", _edit(("aliases", 2, "key"), "w17rates"), "w17rates is a reserved key"),
    ("alias twice", lambda s: s["aliases"].append(dict(s["aliases"][1])), "avatars is listed twice"),
    ("alias on unknown store", _edit(("aliases", 0, "store"), "nope"), "invoices is on store nope, which is not in"),
    ("alias kind", _edit(("aliases", 0, "kind"), "KV"), 'invoices has kind "KV"; its store media is OBJECT'),
    ("alias kind missing", _edit(("aliases", 2, "kind"), _DEL), 'rates has kind ""; its store cache is KV'),
    ("ttl on object", _edit(("aliases", 0, "default_ttl_ms"), 5), "invoices: default_ttl_ms is a KV alias's setting"),
    ("placement without field", _edit(("placements", 0, "field"), ""), "field and alias are required"),
    ("placement without alias", _edit(("placements", 0, "alias"), _DEL), "field and alias are required"),
    ("placement twice", lambda s: s["placements"].append(dict(s["placements"][0])),
     "notes.billing.Invoice.pdf is listed twice"),
    ("placement unknown", _edit(("placements", 0, "alias"), "nope"), "not in stores.aliases"),
    ("placement on a reader", _edit(("placements", 0, "alias"), "avatars"), "not an object alias this tier writes"),
    ("placement on KV", _edit(("placements", 0, "alias"), "rates"), "not an object alias this tier writes"),
    ("placement outside its alias", _edit(("placements", 0, "bucket_path"), " /billing/other/pdf/ "),
     "^manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path \"billing/other/pdf\", "
     "which is not under its alias invoices's path billing/invoices$"),
    ("placement outside its alias, its path normalised",
     lambda s: (s["aliases"][0].update(path="/billing/invoices/"), s["placements"][0].update(bucket_path="avatars/pdf")),
     "^manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path \"avatars/pdf\", "
     "which is not under its alias invoices's path billing/invoices$"),
    ("placement on an alias with a malformed path", _edit(("aliases", 0, "path"), "billing/../invoices"),
     "^manifest: companion.stores.aliases: invoices: object path \"billing/../invoices\": a \"..\" segment$"),
    ("placement on a sibling prefix", _edit(("placements", 0, "bucket_path"), "billing/invoicesX/pdf"),
     "has bucket_path \"billing/invoicesX/pdf\", which is not under its alias invoices's path"),
    ("placement above its alias", _edit(("placements", 0, "bucket_path"), "billing"),
     "has bucket_path \"billing\", which is not under its alias invoices's path"),
    ("placement without bucket_path", _edit(("placements", 0, "bucket_path"), _DEL),
     "^manifest: companion.stores.placements: notes.billing.Invoice.pdf has bucket_path \"\": "),
    ("placement bucket_path root", _edit(("placements", 0, "bucket_path"), " / "), "has bucket_path \" / \": "),
    ("placement dot-dot", _edit(("placements", 0, "bucket_path"), "billing/invoices/../x"),
     "has bucket_path \"billing/invoices/../x\": "),
    ("placement dot", _edit(("placements", 0, "bucket_path"), "billing/invoices/./x"), "has bucket_path .*: "),
    ("placement empty segment", _edit(("placements", 0, "bucket_path"), "billing/invoices//x"),
     "has bucket_path .*: "),
    ("placement backslash", _edit(("placements", 0, "bucket_path"), "billing/invoices/a\\b"), "has bucket_path .*: "),
    ("placement control byte", _edit(("placements", 0, "bucket_path"), "billing/invoices/a\x01b"),
     "has bucket_path .*: "),
    ("placement NUL", _edit(("placements", 0, "bucket_path"), "billing/invoices/a\x00b"), "has bucket_path .*: "),
    ("placement DEL", _edit(("placements", 0, "bucket_path"), "billing/invoices/a\x7fb"), "has bucket_path .*: "),
    # Go's TrimSpace keeps 0x1F (then refused as a control byte) and a BOM.
    ("placement 0x1f is not space", _edit(("placements", 0, "bucket_path"), "billing/invoices/x\x1f"),
     "has bucket_path .*: "),
    ("placement BOM is not space", _edit(("placements", 0, "bucket_path"), "﻿billing/invoices/x"),
     "which is not under"),
]


@pytest.mark.parametrize(("name", "edit", "match"), _REFUSALS, ids=[r[0] for r in _REFUSALS])
def test_stores_refusals_match_the_go_companion(name, edit, match):
    s = _section()
    edit(s)
    with pytest.raises(ManifestError, match=match):
        from_dict(_manifest(s))


@pytest.mark.parametrize("bp", ["billing/invoices", "/billing/invoices/", "  /billing/invoices/pdf/  ",
                                "billing/invoices/2026/pdf"])
def test_stores_placement_under_its_alias_is_accepted(bp):
    # Normalised as Go's storage.ObjectPath: whitespace, then a leading or
    # trailing "/" ignored; the alias's path itself, or under it.
    s = _section()
    s["aliases"][0]["path"] = "/billing/invoices/"
    s["placements"][0]["bucket_path"] = bp
    assert from_dict(_manifest(s)).companion.stores.placements[0].bucket_path == bp


# Every field refuses a value of another JSON type, an integer one anything
# but an integer in its Go type's range, and a key Go would fold.
_TYPES = [
    ((), "service", 5, "companion.stores.service must be a string"),
    ((), "project_stores", "media", "companion.stores.project_stores must be a list"),
    ((), "project_stores", [1], "companion.stores.project_stores\\[\\] must be a string"),
    ((), "stores", {}, "companion.stores.stores must be a list"),
    ((), "aliases", ["x"], "companion.stores.aliases\\[\\] must be an object"),
    ((), "placements", 1, "companion.stores.placements must be a list"),
    (("stores", 0), "name", True, "stores\\[\\].name must be a string"),
    (("stores", 0), "legacy_env", "X", "stores\\[\\].legacy_env must be a list"),
    (("aliases", 0), "writable", "true", "aliases\\[\\].writable must be true or false"),
    (("aliases", 2), "default_ttl_ms", -1, "default_ttl_ms must be an integer from 0 to 18446744073709551615"),
    (("aliases", 2), "default_ttl_ms", 1.5, "default_ttl_ms must be an integer"),
    (("placements", 0), "max_per_bucket", 2**32, "max_per_bucket must be an integer from 0 to 4294967295"),
    (("placements", 0), "expected_objects", "1", "expected_objects must be an integer"),
    (("placements", 0), "max_size_bytes", True, "max_size_bytes must be an integer"),
]


@pytest.mark.parametrize(("where", "key", "bad", "match"), _TYPES)
def test_stores_types_match_the_go_companion(where, key, bad, match):
    s = _section()
    at = s
    for step in where:
        at = at[step]
    at[key] = bad
    with pytest.raises(ManifestError, match=match):
        from_dict(_manifest(s))


def test_stores_keys_are_matched_exactly():
    s = _section()
    s["aliases"][0]["Writable"] = True
    with pytest.raises(ManifestError, match="key 'Writable' is not 'writable'"):
        from_dict(_manifest(s))
    d = _manifest()
    d["companion"]["Stores"] = d["companion"]["stores"]
    with pytest.raises(ManifestError, match="key 'Stores' is not 'stores'"):
        from_dict(d)
    # Any other unknown key is ignored, as the files section ignores it.
    s = _section()
    s["aliases"][0]["comment"] = "x"
    assert from_dict(_manifest(s)).companion.stores.aliases[0].key == "invoices"


def test_stores_section_must_be_an_object():
    with pytest.raises(ManifestError, match="companion.stores must be an object"):
        from_dict(_manifest([]))


# --- over the wire ----------------------------------------------------------------


def _info(reason, **meta):
    return [error_details_pb2.ErrorInfo(domain=stores.DOMAIN, reason=reason, metadata=meta)]


class FakeStores:
    """The companion's W17Stores, as far as the SDK can see it."""

    def __init__(self, pool):
        self.pool = pool
        self.calls = []  # (method, request message(s))
        self.objects: dict[str, bytes] = {}
        self.kv: dict[tuple[str, str], bytes] = {}
        self.put_chunks: list[int] = []
        self.n = 0

    def _m(self, name):
        return self.pool.message("w17.common.stores." + name)

    async def Put(self, ctx, reqs):
        sent = []
        header, body, ended = None, bytearray(), False
        async for r in reqs:
            sent.append(r)
            part = r.WhichOneof("part")
            if part == "header":
                header = r.header
            elif part == "end":
                ended = r.end.size == len(body)
            else:
                self.put_chunks.append(len(r.chunk))
                body += r.chunk
        self.calls.append(("Put", sent))
        if not ended:
            raise GRPCError(Status.INVALID_ARGUMENT, "w17.stores: no end marker", _info("BAD_REQUEST"))
        if header.WhichOneof("target") == "field":
            self.n += 1
            handle = f"billing/invoices/pdf/{self.n:08x}"
        else:
            handle = "billing/invoices/" + header.name
        self.objects[handle] = bytes(body)
        return self._m("PutResponse")(handle=handle)

    async def Open(self, ctx, req):
        self.calls.append(("Open", req))
        body = self.objects.get(req.handle)
        if body is None:
            raise GRPCError(Status.NOT_FOUND, "w17.stores: no stored object", _info("NOT_FOUND", alias=req.alias))
        for i in range(0, len(body), 64 << 10):
            yield self._m("OpenResponse")(chunk=body[i:i + (64 << 10)])

    async def Stat(self, ctx, req):
        self.calls.append(("Stat", req))
        body = self.objects.get(req.handle)
        if body is None:
            raise GRPCError(Status.NOT_FOUND, "w17.stores: no stored object", _info("NOT_FOUND", alias=req.alias))
        resp = self._m("StatResponse")(size=len(body))
        resp.mod_time.seconds, resp.mod_time.nanos = 1_700_000_000, 123_456_789
        return resp

    async def Delete(self, ctx, req):
        self.calls.append(("Delete", req))
        self.objects.pop(req.handle, None)
        return self._m("DeleteResponse")()

    async def KvGet(self, ctx, req):
        self.calls.append(("KvGet", req))
        v = self.kv.get((req.alias, req.key))
        return self._m("KvGetResponse")(found=v is not None, value=v or b"")

    async def KvSet(self, ctx, req):
        self.calls.append(("KvSet", req))
        if not req.HasField("ttl") and not req.no_expiry and req.alias != "rates":
            raise GRPCError(Status.INVALID_ARGUMENT, "w17.stores: ttl required", _info("TTL_REQUIRED"))
        self.kv[(req.alias, req.key)] = bytes(req.value)
        return self._m("KvSetResponse")()

    async def KvDelete(self, ctx, req):
        self.calls.append(("KvDelete", req))
        self.kv.pop((req.alias, req.key), None)
        return self._m("KvDeleteResponse")()


@pytest.fixture
async def fake(pool):
    f = FakeStores(pool)
    reg = Registry(pool)
    reg.register(stores.SERVICE, f)
    srv = Server(reg.served, status_details_codec=StatusDetailsCodec())
    await srv.start("127.0.0.1", 0)
    port = srv._server.sockets[0].getsockname()[1]
    clients = Clients(pool, from_dict(_manifest()), {
        "NOTES_COMPANION_ADDR": f"127.0.0.1:{port}",
        "NOTES_STORAGE_BACKEND_ADDR": "127.0.0.1:1",
    })
    f.clients = clients
    yield f
    clients.close()
    srv.close()
    await srv.wait_closed()


async def test_object_alias_round_trip(fake):
    inv = fake.clients.object_alias("invoices")
    assert (inv.key, inv.alias, inv.writable) == ("invoices", "invoices", True)
    body = bytes(i % 251 for i in range(200 << 10))
    handle = await inv.put_field(Context(), "notes.billing.Invoice.pdf", body)
    assert handle.startswith("billing/invoices/pdf/")
    method, sent = fake.calls[-1]
    assert method == "Put"
    assert sent[0].WhichOneof("part") == "header"
    assert (sent[0].header.alias, sent[0].header.WhichOneof("target"), sent[0].header.field) == (
        "invoices", "field", "notes.billing.Invoice.pdf")
    assert fake.put_chunks == [64 << 10, 64 << 10, 64 << 10, 8 << 10]
    assert sent[-1].WhichOneof("part") == "end" and sent[-1].end.size == 200 << 10

    info = await inv.stat(Context(), handle)
    assert info.size == len(body)
    assert info.mod_time.timestamp() == pytest.approx(1_700_000_000.123456, abs=1e-6)
    assert (fake.calls[-1][1].alias, fake.calls[-1][1].handle) == ("invoices", handle)
    assert await inv.read(Context(), handle) == body
    chunks = [c async for c in inv.open(Context(), handle)]
    assert len(chunks) == 4 and b"".join(chunks) == body
    assert fake.calls[-1][0] == "Open" and fake.calls[-1][1].alias == "invoices"

    await inv.delete(Context(), handle)
    assert fake.calls[-1][0] == "Delete" and (fake.calls[-1][1].alias, fake.calls[-1][1].handle) == ("invoices", handle)
    with pytest.raises(GRPCError) as ei:
        await inv.read(Context(), handle)
    assert stores.is_not_found(ei.value)
    with pytest.raises(GRPCError) as ei:
        await inv.stat(Context(), handle)
    assert stores.is_not_found(ei.value)


async def test_object_put_by_name_and_short_field(fake):
    inv = fake.clients.object_alias("invoices")

    async def parts():
        yield b"a" * 100_000
        yield bytearray(b"b" * 30_000)

    fake.put_chunks.clear()
    handle = await inv.put(Context(), "2026/12/report.pdf", parts())
    assert handle == "billing/invoices/2026/12/report.pdf"
    header = fake.calls[-1][1][0].header
    assert (header.alias, header.WhichOneof("target"), header.name) == ("invoices", "name", "2026/12/report.pdf")
    assert fake.put_chunks == [64 << 10, 130_000 - (64 << 10)]
    assert fake.calls[-1][1][-1].end.size == 130_000
    await inv.put_field(Context(), "Invoice.pdf", b"")
    assert fake.calls[-1][1][0].header.field == "notes.billing.Invoice.pdf"
    assert [r.WhichOneof("part") for r in fake.calls[-1][1]] == ["header", "end"]


async def test_object_reader_alias_reads(fake):
    av = fake.clients.object_alias("avatars")
    assert not av.writable
    fake.objects["avatars/a.png"] = b"png"
    assert await av.read(Context(), "avatars/a.png") == b"png"
    assert (await av.stat(Context(), "avatars/a.png")).size == 3


async def test_object_client_side_refusals_send_nothing(fake):
    inv = fake.clients.object_alias("invoices")
    av = fake.clients.object_alias("avatars")
    n = len(fake.calls)
    cases = [
        (lambda: av.put(Context(), "a.png", b"x"), PermissionError, "only reads"),
        (lambda: av.delete(Context(), "avatars/a.png"), PermissionError, "only reads"),
        (lambda: inv.put_field(Context(), "Nope.pdf", b"x"), KeyError, "not a field this tier writes objects for"),
        (lambda: av.put_field(Context(), "notes.billing.Invoice.pdf", b"x"), KeyError,
         "stored on alias invoices, not on avatars"),
    ]
    for call, kind, match in cases:
        with pytest.raises(kind, match=match) as ei:
            await call()
        assert isinstance(ei.value, stores.StoreRefusedError)
        st = _to_status(ei.value, "/x.Y/Z", Context())
        assert st.status == Status.FAILED_PRECONDITION
    assert len(fake.calls) == n, "refused before any call"
    with pytest.raises(TypeError, match="stores: a body"):
        await inv.put(Context(), "x", "text, not bytes")


async def test_object_failed_body_stores_nothing(fake):
    inv = fake.clients.object_alias("invoices")

    def broken():
        yield b"x"
        raise OSError("the author's file is gone")

    stored = len(fake.objects)
    with pytest.raises(OSError, match="the author's file is gone"):
        await inv.put(Context(), "x.bin", broken())
    await asyncio.sleep(0.1)
    assert len(fake.objects) == stored
    assert all(r.WhichOneof("part") != "end" for c in fake.calls if c[0] == "Put" for r in c[1])


async def test_kv_alias_round_trip(fake):
    rates = fake.clients.kv_alias("rates")
    assert (rates.key, rates.writable) == ("rates", True)
    assert await rates.get(Context(), "eur") is None
    assert fake.calls[-1][0] == "KvGet" and (fake.calls[-1][1].alias, fake.calls[-1][1].key) == ("rates", "eur")

    await rates.set(Context(), "eur", b"1.08")
    req = fake.calls[-1][1]
    assert (req.alias, req.key, req.value, req.no_expiry, req.HasField("ttl")) == ("rates", "eur", b"1.08", False, False)
    assert await rates.get(Context(), "eur") == b"1.08"

    await rates.set(Context(), "usd", b"1", ttl=1.5)
    req = fake.calls[-1][1]
    assert req.HasField("ttl") and (req.ttl.seconds, req.ttl.nanos) == (1, 500_000_000)
    await rates.set(Context(), "gbp", bytearray(b"2"), ttl=timedelta(minutes=15, microseconds=3))
    req = fake.calls[-1][1]
    assert (req.ttl.seconds, req.ttl.nanos, req.value) == (900, 3000, b"2")
    await rates.set(Context(), "chf", b"3", no_expiry=True)
    req = fake.calls[-1][1]
    assert req.no_expiry and not req.HasField("ttl")
    await rates.set(Context(), "empty", b"")
    assert await rates.get(Context(), "empty") == b"", "an empty value is found, not None"

    await rates.delete(Context(), "eur")
    assert fake.calls[-1][0] == "KvDelete" and (fake.calls[-1][1].alias, fake.calls[-1][1].key) == ("rates", "eur")
    assert await rates.get(Context(), "eur") is None


async def test_kv_server_refusal_passes_through(fake):
    # A writable alias without a default ttl: the companion answers TTL_REQUIRED.
    d = _manifest()
    d["companion"]["stores"]["aliases"][3]["writable"] = True
    clients = Clients(fake.pool, from_dict(d), {"NOTES_COMPANION_ADDR": fake.clients._companion.addr})
    try:
        with pytest.raises(GRPCError) as ei:
            await clients.kv_alias("flags").set(Context(), "k", b"v")
        assert ei.value.status == Status.INVALID_ARGUMENT
        info = error_info(ei.value)
        assert (info.domain, info.reason) == (stores.DOMAIN, "TTL_REQUIRED")
        assert not stores.is_not_found(ei.value)
    finally:
        clients.close()


async def test_kv_client_side_refusals_send_nothing(fake):
    rates = fake.clients.kv_alias("rates")
    flags = fake.clients.kv_alias("flags")
    assert not flags.writable
    n = len(fake.calls)
    cases = [
        (lambda: rates.set(Context(), "k", b"v", ttl=5, no_expiry=True), ValueError, "exclude each other"),
        (lambda: rates.set(Context(), "k", b"v", ttl=0), ValueError, "ttl must be positive"),
        (lambda: rates.set(Context(), "k", b"v", ttl=timedelta(seconds=-1)), ValueError, "ttl must be positive"),
        (lambda: rates.set(Context(), "k", b"v", ttl=float("nan")), ValueError, "not a duration"),
        (lambda: flags.set(Context(), "k", b"v"), PermissionError, "only reads"),
        (lambda: flags.delete(Context(), "k"), PermissionError, "only reads"),
    ]
    for call, kind, match in cases:
        with pytest.raises(kind, match=match) as ei:
            await call()
        assert _to_status(ei.value, "/x.Y/Z", Context()).status == Status.FAILED_PRECONDITION
    with pytest.raises(TypeError):
        await rates.set(Context(), "k", "text")
    with pytest.raises(TypeError):
        await rates.set(Context(), "k", b"v", ttl="5s")
    with pytest.raises(TypeError):
        await rates.set(Context(), "k", b"v", ttl=True)
    for bad in ("yes", 1, None):  # no_expiry is a bool, nothing else
        with pytest.raises(TypeError, match="no_expiry is a bool"):
            await rates.set(Context(), "k", b"v", no_expiry=bad)
    with pytest.raises(TypeError):
        await rates.set(Context(), "k", b"v", 5)  # ttl is keyword-only
    with pytest.raises(TypeError):
        await rates.set(Context(), "k", b"v", None, True)  # so is no_expiry
    assert len(fake.calls) == n, "refused before any call"
    assert await flags.get(Context(), "k") is None, "a reader alias reads"


async def test_unknown_and_wrong_kind_aliases_are_refused(fake):
    c = fake.clients
    with pytest.raises(KeyError, match=r"no object store alias 'nope' \(have: \['avatars', 'invoices'\]\)"):
        c.object_alias("nope")
    with pytest.raises(KeyError, match=r"'rates' is not an object alias, it is KV \(have: \['avatars', 'invoices'\]\)"):
        c.object_alias("rates")
    with pytest.raises(KeyError, match=r"no KV store alias 'nope' \(have: \['flags', 'rates'\]\)"):
        c.kv_alias("nope")
    with pytest.raises(KeyError, match=r"'invoices' is not a KV alias, it is OBJECT"):
        c.kv_alias("invoices")
    assert fake.calls == []


async def test_no_stores_section_has_no_aliases(pool):
    c = Clients(pool, from_dict(json.loads(MANIFEST.read_text())), {})
    try:
        with pytest.raises(KeyError, match=r"have: \[\]"):
            c.object_alias("invoices")
        with pytest.raises(KeyError, match=r"have: \[\]"):
            c.kv_alias("rates")
        c.store("notes-files")  # the files clients are unchanged
    finally:
        c.close()


def test_is_not_found_is_the_stores_reason_only():
    assert stores.is_not_found(GRPCError(Status.NOT_FOUND, "x", _info("NOT_FOUND")))
    assert not stores.is_not_found(GRPCError(Status.NOT_FOUND, "x", [
        error_details_pb2.ErrorInfo(domain="w17.files", reason="NOT_FOUND")]))
    assert not stores.is_not_found(GRPCError(Status.INVALID_ARGUMENT, "x", _info("TOO_LARGE")))
    assert not stores.is_not_found(GRPCError(Status.NOT_FOUND, "x"))
    assert not stores.is_not_found(KeyError("x"))


def test_resolve_field_short_form_must_be_unambiguous():
    ps = list(from_dict(_manifest()).companion.stores.placements)
    other = copy.replace(ps[0], field="other.billing.Invoice.pdf")
    assert stores.resolve_field("Invoice.pdf", ps).field == "notes.billing.Invoice.pdf"
    with pytest.raises(KeyError, match="ambiguous"):
        stores.resolve_field("Invoice.pdf", [*ps, other])
    with pytest.raises(KeyError):
        stores.resolve_field("pdf", ps)


async def test_boot_refuses_a_stores_service_missing_from_the_pool():
    from google.protobuf import descriptor_pool

    from w17_business.descriptors import Pool

    d = _manifest()
    d["storage"] = None
    d["companion"]["egress"] = d["companion"]["files"] = None
    with pytest.raises(BootError, match="stores: service 'w17.common.stores.W17Stores' is not in the descriptor set"):
        Clients(Pool(descriptor_pool.DescriptorPool()), from_dict(d), {"NOTES_COMPANION_ADDR": "127.0.0.1:1"})


_BAD_SEGMENTS = ["a\\b", "a\r\nb", "a\x01b", "a\x7fb"]


@pytest.mark.parametrize("bad", _BAD_SEGMENTS, ids=["backslash", "crlf", "x01", "del"])
async def test_object_names_and_handles_refuse_backslash_and_control(fake, bad):
    inv = fake.clients.object_alias("invoices")
    n = len(fake.calls)

    async def drain():
        return [c async for c in inv.open(Context(), bad)]

    cases = [
        ("put", "name", lambda: inv.put(Context(), bad, b"x")),
        ("open", "handle", drain),
        ("read", "handle", lambda: inv.read(Context(), bad)),
        ("stat", "handle", lambda: inv.stat(Context(), bad)),
        ("delete", "handle", lambda: inv.delete(Context(), bad)),
    ]
    for op, what, call in cases:
        msg = f"stores: {op} on invoices: {what} {bad!r} has a backslash or a control character"
        with pytest.raises(ValueError) as ei:
            await call()
        assert str(ei.value) == msg
        assert isinstance(ei.value, stores.StoreRefusedError)
        assert _to_status(ei.value, "/x.Y/Z", Context()).status == Status.FAILED_PRECONDITION
    assert len(fake.calls) == n, "refused before any call"
    # The neighbours of the refused range still pass: a space, a tilde, non-ASCII.
    handle = await inv.put(Context(), "a b~\u00e9.pdf", b"x")
    assert await inv.read(Context(), handle) == b"x"


async def test_a_reader_alias_refuses_a_write_before_its_arguments(fake):
    # The same bad call on an alias this tier only reads answers the
    # read-only refusal in every SDK: writability is checked first.
    av = fake.clients.object_alias("avatars")
    flags = fake.clients.kv_alias("flags")
    n = len(fake.calls)
    cases = [
        lambda: av.put(Context(), "a\\b", b"x"),
        lambda: av.delete(Context(), "a\x01b"),
        lambda: flags.set(Context(), "k", b"v", ttl=0),
        lambda: flags.set(Context(), "k", b"v", ttl=-1),
        lambda: flags.set(Context(), "k", b"v", ttl=float("nan")),
        lambda: flags.set(Context(), "k", b"v", ttl=5, no_expiry=True),
        lambda: flags.set(Context(), "k", b"v", ttl="5s"),
        lambda: flags.set(Context(), "k", b"v", no_expiry="yes"),
        lambda: flags.set(Context(), "k", "text"),
    ]
    for call in cases:
        with pytest.raises(PermissionError, match="this tier only reads this alias") as ei:
            await call()
        assert _to_status(ei.value, "/x.Y/Z", Context()).status == Status.FAILED_PRECONDITION
    assert len(fake.calls) == n, "refused before any call"


async def test_kv_default_ttl_is_a_timedelta_or_none(fake):
    assert fake.clients.kv_alias("rates").default_ttl == timedelta(minutes=15)
    assert fake.clients.kv_alias("flags").default_ttl is None
    d = _manifest()
    d["companion"]["stores"]["aliases"][2]["default_ttl_ms"] = 1500
    c = Clients(fake.pool, from_dict(d), {"NOTES_COMPANION_ADDR": fake.clients._companion.addr})
    try:
        assert c.kv_alias("rates").default_ttl == timedelta(seconds=1.5)
    finally:
        c.close()
