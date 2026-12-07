"""Store aliases: the domain's named stores, served by the business companion.

A Go business tier opens its store aliases through ``sdk/go/lib/storage``
in-process; this tier calls the same Go code in the companion over
``w17.common.stores.W17Stores``. Every call names an alias, never a store or
a location. ``clients.object_alias(key)`` is an object alias,
``clients.kv_alias(key)`` a KV one::

    invoices = clients.object_alias("invoices")
    handle = await invoices.put_field(ctx, "app.billing.Invoice.pdf", body)  # a table field's file
    handle = await invoices.put(ctx, "2026/12/report.pdf", body)            # a name under the alias
    data = await invoices.read(ctx, handle)                                 # whole object
    async for chunk in invoices.open(ctx, handle): ...                      # streamed
    info = await invoices.stat(ctx, handle)                                 # ObjectInfo
    await invoices.delete(ctx, handle)                                      # writable only

    rates = clients.kv_alias("rates")
    await rates.set(ctx, "eur", b"1.08", ttl=900)       # seconds, or a timedelta
    value = await rates.get(ctx, "eur")                  # None when absent
    await rates.delete(ctx, "eur")

An object handle is the object's key under the store root, byte for byte what
a Go tier's handle is; store it as it is. Writes on an alias this tier only
reads are refused before anything is sent. An object is not part of a storage
transaction: one put inside a transaction that then rolls back stays.

``is_not_found(err)`` tells the companion's "no stored object has this
handle" (domain ``w17.stores``, reason ``NOT_FOUND``).
"""

from __future__ import annotations

from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from grpclib.const import Status
from grpclib.exceptions import GRPCError

from .client import CompanionConn
from .context import Context
from .descriptors import Pool, default_pool
from .errors import error_info
from .files import CHUNK_SIZE, Body, _BodyError, _chunks
from .manifest import STORES_SERVICE, StoreAlias, StorePlacement, segment_fault

__all__ = [
    "SERVICE", "DOMAIN", "CHUNK_SIZE", "ObjectInfo", "ObjectAlias", "KvAlias", "StoreRefusedError",
    "is_not_found", "resolve_field",
]

SERVICE = STORES_SERVICE
DOMAIN = "w17.stores"  # the ErrorInfo domain of the companion's store errors

Ttl = float | int | timedelta


@dataclass(frozen=True)
class ObjectInfo:
    """A stored object's size and modification time."""

    size: int
    mod_time: datetime


class StoreRefusedError(GRPCError):
    """A store call the SDK refused before anything was sent: an unknown
    alias or one of the other kind, an unknown field or one placed on another
    alias, a write to an alias this tier only reads, a ttl it cannot send. A
    ``FAILED_PRECONDITION`` status, so a handler that lets it through answers
    as the companion does, not ``INTERNAL``. The unknown-name refusals are
    also a ``KeyError``, the read-only one a ``PermissionError``, the bad
    arguments a ``ValueError``."""

    def __init__(self, message: str) -> None:
        # Not GRPCError.__init__: its three arguments would reach the
        # builtin base's (OSError reads them as errno, strerror, filename).
        Exception.__init__(self, message)
        self.status = Status.FAILED_PRECONDITION
        self.message = message
        self.details = None

    def __str__(self) -> str:
        return self.message


class _NameRefused(StoreRefusedError, KeyError):
    pass


class _ReadOnlyRefused(StoreRefusedError, PermissionError):
    pass


class _ArgumentRefused(StoreRefusedError, ValueError):
    pass


def is_not_found(err: BaseException | None) -> bool:
    """True for the companion's "no stored object has this handle"
    (domain ``w17.stores``, reason ``NOT_FOUND``)."""
    info = error_info(err)
    return info is not None and info.domain == DOMAIN and info.reason == "NOT_FOUND"


def resolve_field(field: str, placements: Iterable[StorePlacement]) -> StorePlacement:
    """The placement of ``field``: its full proto name, or ``Message.field``
    when that names exactly one placement."""
    ps = list(placements)
    name = field.lstrip(".")
    for p in ps:
        if p.field == name:
            return p
    matches = [p for p in ps if p.field.endswith("." + name)] if "." in name else []
    if len(matches) == 1:
        return matches[0]
    known = ", ".join(sorted(p.field for p in ps)) or "none"
    if not matches:
        raise _NameRefused(f"stores: {field!r} is not a field this tier writes objects for (have: {known})")
    raise _NameRefused(f"stores: {field!r} is ambiguous ({', '.join(sorted(p.field for p in matches))})")


def unknown_alias(key: str, want: str, aliases: Iterable[StoreAlias]) -> StoreRefusedError:
    """The refusal of ``key`` asked for as a ``want`` (OBJECT or KV) alias,
    naming the aliases of that kind."""
    al = list(aliases)
    known = sorted(a.key for a in al if a.kind == want)
    what = "an object" if want == "OBJECT" else "a KV"
    other = next((a for a in al if a.key == key), None)
    if other is not None:
        return _NameRefused(f"clients: store alias {key!r} is not {what} alias, it is {other.kind} (have: {known})")
    return _NameRefused(f"clients: no {what.split(' ', 1)[1]} store alias {key!r} (have: {known})")


class _Alias:
    def __init__(self, conn: CompanionConn, alias: StoreAlias, pool: Pool | None) -> None:
        self._conn = conn
        self._alias = alias
        self._pool = pool or default_pool()
        self._methods = {m.name: m for m in self._pool.methods(SERVICE)}

    @property
    def key(self) -> str:
        """The alias's key: what every call names."""
        return self._alias.key

    alias = key

    @property
    def writable(self) -> bool:
        """True when this tier writes the alias; otherwise it only reads it."""
        return self._alias.writable

    def _require_writable(self, what: str) -> None:
        if not self.writable:
            raise _ReadOnlyRefused(f"stores: {what} on {self.key}: this tier only reads this alias")


class ObjectAlias(_Alias):
    """One object alias, as the companion serves it."""

    def __init__(self, conn: CompanionConn, alias: StoreAlias, placements: Iterable[StorePlacement],
                 pool: Pool | None = None) -> None:
        super().__init__(conn, alias, pool)
        self._placements = tuple(placements)  # every placement of the manifest
        ms = self._methods
        self._put, self._open, self._stat, self._delete = ms["Put"], ms["Open"], ms["Stat"], ms["Delete"]
        self._put_req = self._put.request
        self._header = self._pool.message("w17.common.stores.PutHeader")
        self._end = self._pool.message("w17.common.stores.PutEnd")

    async def put_field(self, ctx: Context, field: str, body: Body) -> str:
        """Store ``body`` as a new object of the table field ``field`` (full
        proto name, or ``Message.field`` when unambiguous), laid out by its
        placement, and return its handle. The field must be placed on this
        alias. Body and chunking as ``put``."""
        p = resolve_field(field, self._placements)
        if p.alias != self.key:
            raise _NameRefused(f"stores: {p.field} is stored on alias {p.alias}, not on {self.key}")
        self._require_writable(f"put {p.field}")
        return await self._send(ctx, self._header(alias=self.key, field=p.field), body)

    async def put(self, ctx: Context, name: str, body: Body) -> str:
        """Store ``body`` at ``name``, relative to the alias's path
        (``"2026/12/report.pdf"``), replacing an object already there, and
        return its handle. ``body`` is bytes-like, or an iterable / async
        iterable of bytes; it is sent in 64 KiB chunks. Nothing is stored
        unless the body is read to its end: a body that raises (its error is
        re-raised as it is), a cancelled ``ctx`` or one past its deadline
        leaves no object behind. A name with a backslash or a control
        character is refused before anything is sent."""
        self._require_writable(f"put {name}")
        _check_segment("put", self.key, "name", name)
        return await self._send(ctx, self._header(alias=self.key, name=name), body)

    async def _send(self, ctx: Context, header: Any, body: Body) -> str:
        try:
            reply = await self._conn.client_stream(ctx, self._put, self._requests(header, body))
        except _BodyError as e:
            raise e.err from None
        return reply.handle

    async def _requests(self, header: Any, body: Body) -> AsyncIterator[Any]:
        yield self._put_req(header=header)
        size = 0
        try:
            async for chunk in _chunks(body, "stores"):
                size += len(chunk)
                yield self._put_req(chunk=chunk)
        except Exception as e:  # noqa: BLE001 — the author's, re-raised by put
            raise _BodyError(e) from e
        # Only the end marker commits: a body that failed, or a call that was
        # cancelled or ran out of time, never sends it, and the companion
        # then stores nothing.
        yield self._put_req(end=self._end(size=size))

    async def open(self, ctx: Context, handle: str) -> AsyncIterator[bytes]:
        """The stored object's bytes, as chunks of at most 64 KiB."""
        _check_segment("open", self.key, "handle", handle)
        req = self._open.request(alias=self.key, handle=handle)
        async for msg in self._conn.server_stream(ctx, self._open, req):
            if msg.chunk:
                yield bytes(msg.chunk)

    async def read(self, ctx: Context, handle: str) -> bytes:
        """The whole stored object, in memory."""
        _check_segment("read", self.key, "handle", handle)
        return b"".join([c async for c in self.open(ctx, handle)])

    async def stat(self, ctx: Context, handle: str) -> ObjectInfo:
        """The stored object's size and modification time."""
        _check_segment("stat", self.key, "handle", handle)
        reply, _ = await self._conn.unary(ctx, self._stat, self._stat.request(alias=self.key, handle=handle))
        ts = reply.mod_time
        mod = datetime.fromtimestamp(ts.seconds, tz=UTC).replace(microsecond=ts.nanos // 1000)
        return ObjectInfo(size=int(reply.size), mod_time=mod)

    async def delete(self, ctx: Context, handle: str) -> None:
        """Remove a stored object; a missing one is not an error."""
        self._require_writable("delete")
        _check_segment("delete", self.key, "handle", handle)
        await self._conn.unary(ctx, self._delete, self._delete.request(alias=self.key, handle=handle))


class KvAlias(_Alias):
    """One KV alias, as the companion serves it. Keys are the caller's own;
    the companion keeps them under the alias's path."""

    def __init__(self, conn: CompanionConn, alias: StoreAlias, pool: Pool | None = None) -> None:
        super().__init__(conn, alias, pool)
        ms = self._methods
        self._get, self._set, self._del = ms["KvGet"], ms["KvSet"], ms["KvDelete"]

    @property
    def default_ttl(self) -> timedelta | None:
        """The expiry a ``set`` with neither ``ttl`` nor ``no_expiry`` gets;
        None when the alias has none (such a set needs one of them)."""
        ms = self._alias.default_ttl_ms
        return timedelta(milliseconds=ms) if ms else None

    async def get(self, ctx: Context, key: str) -> bytes | None:
        """The key's value, or None when it is not there (or expired)."""
        reply, _ = await self._conn.unary(ctx, self._get, self._get.request(alias=self.key, key=key))
        return bytes(reply.value) if reply.found else None

    async def set(self, ctx: Context, key: str, value: bytes | bytearray | memoryview, *, ttl: Ttl | None = None,
                  no_expiry: bool = False) -> None:
        """Write ``value`` under ``key``. Both options are keyword-only:
        ``ttl`` (seconds, or a ``timedelta``; positive) is when it expires,
        ``no_expiry=True`` keeps the key forever, and the two together are
        refused. With neither, the alias's default ttl applies, and the
        companion refuses the write (``TTL_REQUIRED``) when the alias has
        none. On an alias this tier only reads, the write is refused before
        its arguments are looked at. A value, ttl or ``no_expiry`` of the
        wrong type is a ``TypeError``."""
        self._require_writable(f"set {key}")
        if not isinstance(value, (bytes, bytearray, memoryview)):
            raise TypeError(f"stores: a KV value is bytes, not {type(value).__name__}")
        if not isinstance(no_expiry, bool):
            raise TypeError(f"stores: no_expiry is a bool, not {type(no_expiry).__name__}")
        if ttl is not None and no_expiry:
            raise _ArgumentRefused(f"stores: set {key} on {self.key}: ttl and no_expiry exclude each other")
        nanos = _ttl_nanos(ttl, key, self.key) if ttl is not None else None
        req = self._set.request(alias=self.key, key=key, value=bytes(value), no_expiry=no_expiry)
        if nanos is not None:
            req.ttl.seconds, req.ttl.nanos = divmod(nanos, 1_000_000_000)
        await self._conn.unary(ctx, self._set, req)

    async def delete(self, ctx: Context, key: str) -> None:
        """Remove ``key``; a missing one is not an error."""
        self._require_writable(f"delete {key}")
        await self._conn.unary(ctx, self._del, self._del.request(alias=self.key, key=key))


def _check_segment(op: str, alias: str, what: str, value: str) -> None:
    """Refuse, before sending, what the companion refuses in an object key:
    a backslash, a byte below 0x20 or DEL (0x7F) — what the manifest refuses
    in a placement's bucket path too (``segment_fault``)."""
    if isinstance(value, str) and segment_fault(value) is not None:
        raise _ArgumentRefused(f"stores: {op} on {alias}: {what} {value!r} has a backslash or a control character")


def _ttl_nanos(ttl: Ttl, key: str, alias: str) -> int:
    if isinstance(ttl, timedelta):
        nanos = (ttl.days * 86_400 + ttl.seconds) * 1_000_000_000 + ttl.microseconds * 1000
    elif isinstance(ttl, (int, float)) and not isinstance(ttl, bool):
        if ttl != ttl or ttl in (float("inf"), float("-inf")):
            raise _ArgumentRefused(f"stores: set {key} on {alias}: ttl {ttl} is not a duration")
        nanos = round(ttl * 1_000_000_000)
    else:
        raise TypeError(f"stores: a ttl is seconds or a timedelta, not {type(ttl).__name__}")
    if nanos <= 0:
        raise _ArgumentRefused(f"stores: set {key} on {alias}: ttl must be positive, not {ttl}")
    return nanos
