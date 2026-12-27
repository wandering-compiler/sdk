"""The business tier's manifest (``w17-business.json``).

Codegen writes it beside ``descriptors.binpb`` in
``w17/services/<domain>-business/``; the SDK reads it at boot. The platform's
spec ``bundles/business-manifest`` is the contract; this module is its reader:

- ``format`` is the schema MAJOR, checked first: this SDK reads 1 and 2, and
  a higher one (a newer schema) is refused naming the ones it reads. Format 2
  is format 1 plus the ``companion`` section (egress clients and file storage
  served by the business companion); a format-1 manifest carrying one is
  refused. From codegen 0.3 on the format stays 2;
- ``requires`` lists the features the manifest needs (``"companion"`` when it
  has a companion section, ``"stores"`` when it has a ``companion.stores``
  section — the two go together); a feature this SDK does not have is
  refused, so a newer manifest never boots half-understood;
- ``env_legacy`` lists the env variables the 0.3 contract renamed, each with
  its 0.2 names: ``apply_env_legacy`` fills the new name from an old one at
  boot (saying once to rename it), before anything reads the environment;
- ``contract_03`` tells a manifest codegen 0.3 wrote from an older one: a
  0.3 tier runs without OpenTelemetry (its telemetry is the system events);
- ``system_events`` (optional, any format) names the tier's service on the
  system-event stream: ``{"service": "<name>"}``; absent, null or without a
  service, it is the bundle. The broker is the ``events`` section's;
- ``redaction`` (optional, any format) carries the compiler's redaction
  plans: ``{"plans": {"<message full name>": [<field numbers left out>]}}``,
  one per message type; the system events encode a request or response
  through them (``redact``) and write nothing for a type without one. Absent,
  no type has a plan;
- a field is never repurposed, so unknown keys are ignored (kept in ``extra``);
- ``null`` (or an empty list) means "this domain has none".

Every value is what the Go business bundle of the same domain uses: the same
variables, the same methods, the same storage services, the same events.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable, Mapping, MutableMapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import redact

__all__ = [
    "SUPPORTED_FORMAT",
    "SUPPORTED_FORMATS",
    "FILES_SERVICE",
    "STORES_SERVICE",
    "ManifestError",
    "Register",
    "MethodSpec",
    "ServiceSpec",
    "ConfigKey",
    "StorageTier",
    "PayloadBinding",
    "Delivery",
    "Emit",
    "Invalidate",
    "Events",
    "PluginHook",
    "EgressClient",
    "FileConnection",
    "FilePlacement",
    "FileStorage",
    "StoreEntry",
    "StoreAlias",
    "StorePlacement",
    "StoreSection",
    "Companion",
    "SystemEvents",
    "EnvLegacy",
    "Manifest",
    "KNOWN_FEATURES",
    "load",
    "from_dict",
    "apply_env_legacy",
]

SUPPORTED_FORMATS = (1, 2)
SUPPORTED_FORMAT = SUPPORTED_FORMATS[-1]  # the highest format this SDK reads

# The features a manifest's ``requires`` may name: the ones this SDK has.
KNOWN_FEATURES = frozenset(("companion", "stores"))

# The only file service a manifest may name (bizcompanion.FilesService).
FILES_SERVICE = "w17.common.files.W17Files"

# The only store service a manifest may name (the companion's StoresService).
STORES_SERVICE = "w17.common.stores.W17Stores"


class ManifestError(Exception):
    pass


@dataclass(frozen=True)
class Register:
    """Where the author's code is: ``path`` is project-relative; the SDK puts
    its parent on the import path and imports ``module`` (``<package>.w17``)."""

    path: str
    package: str
    module: str
    function: str = "register_business"


@dataclass(frozen=True)
class MethodSpec:
    name: str
    path: str
    input: str = ""
    output: str = ""
    client_streaming: bool = False
    server_streaming: bool = False


@dataclass(frozen=True)
class ServiceSpec:
    name: str
    methods: tuple[MethodSpec, ...] = ()


@dataclass(frozen=True)
class ConfigKey:
    name: str
    env: str
    type: str = "string"  # string | bool | int
    default: str = ""  # normalised to the text a variable would hold
    required: bool = False
    secret: bool = False
    description: str = ""


@dataclass(frozen=True)
class StorageTier:
    address_env: str
    default_address: str
    services: tuple[str, ...] = ()
    # The coordinator's full service name, "" when the storage bundle
    # registers none (no mutation service).
    distributed_transactions: str = ""


@dataclass(frozen=True)
class PayloadBinding:
    """One event field and where its value comes from."""

    field: str
    source: str = "literal"  # request | response | literal
    path: tuple[str, ...] = ()
    value: str = ""  # for literal


@dataclass(frozen=True)
class Delivery:
    """An emit's delayed delivery (``delay`` / ``deliver_at`` of
    ``(w17.event_emit)``): the broker holds the event until its due time.

    - ``kind="delay"`` with no ``source``: ``delay_ms`` after the RPC returned;
    - ``kind="delay"`` with a ``source``: the ``google.protobuf.Duration`` at
      ``path`` of the request or response, after the RPC returned;
    - ``kind="at"``: the ``google.protobuf.Timestamp`` at ``path``, shifted by
      ``offset_ms``.

    An unset field, or a due time not after now, delivers at once."""

    kind: str  # delay | at
    delay_ms: int = 0
    source: str = ""  # "" (a literal delay) | request | response
    path: tuple[str, ...] = ()
    offset_ms: int = 0


@dataclass(frozen=True)
class Emit:
    """A method's ``(w17.event_emit)``."""

    method: str  # the gRPC path, "/pkg.Svc/Method"
    event: str  # the event message's full name
    envelope: str  # the envelope message's full name (events.envelope)
    envelope_field: str  # the envelope's payload case for this event
    channel: str
    topic: str
    fields: tuple[PayloadBinding, ...] = ()
    delivery: Delivery | None = None  # None: delivered at once


@dataclass(frozen=True)
class Invalidate:
    """A method's ``(w17.touches_entities)``: one ``w17.InvalidateEvent`` per
    entity, published after the method's emits."""

    method: str
    channel: str
    topic: str
    group: str
    entities: tuple[str, ...] = ()


@dataclass(frozen=True)
class Events:
    nats_dsn_env: str = ""  # "" when the project runs no NATS
    redis_dsn_env: str = ""  # "" when no channel is on Redis Streams
    redis_channels: tuple[str, ...] = ()
    durable_prefix_env: str = ""
    durable_prefix_default: str = ""
    envelope: str = ""
    emits: tuple[Emit, ...] = ()
    invalidates: tuple[Invalidate, ...] = ()


@dataclass(frozen=True)
class PluginHook:
    plugin: str
    registered_as: str
    slot: str
    methods: tuple[str, ...] = ()  # gRPC paths


@dataclass(frozen=True)
class EgressClient:
    """One egress client the companion serves (``proto/clients/<client>/``)."""

    client: str  # "quotes"
    service: str  # "clients.quotes.QuotesApi", in the descriptor set
    dsn_env: str  # "W17_CLIENT_QUOTES_DSN" (read by the companion, not here)


@dataclass(frozen=True)
class FileConnection:
    """One upload connection an ``UPLOADED_*`` field of the domain names."""

    name: str
    root_env: str  # read by the companion, not here
    default_root: str = ""
    writable: bool = False  # the business tier writes it (upload.writer: BUSINESS)


@dataclass(frozen=True)
class FilePlacement:
    """One ``writer: BUSINESS`` table field: where its files go."""

    field: str  # full proto name, "app.example.NoteExport.file"
    name: str  # "NoteExportFile", the Go identifier stem
    connection: str
    bucket_path: str = ""
    expected_objects: int = 0
    max_per_bucket: int = 0
    max_size_bytes: int = 0  # 0 = no cap


@dataclass(frozen=True)
class FileStorage:
    service: str
    connections: tuple[FileConnection, ...] = ()
    placements: tuple[FilePlacement, ...] = ()


@dataclass(frozen=True)
class StoreEntry:
    """One store the business tier's aliases are on."""

    name: str
    kind: str  # OBJECT | KV
    eviction: str = ""  # "" | NONE | ALLOWED (ALLOWED on a KV store only)
    legacy_env: tuple[str, ...] = ()  # read by the companion, not here
    crypted: bool = False  # the companion keeps its files encrypted; not read here


@dataclass(frozen=True)
class StoreAlias:
    """One store alias the business tier may open: ``key`` is what a call
    names, ``path`` where on ``store`` the alias lives."""

    key: str
    store: str
    path: str
    kind: str  # OBJECT | KV, the store's kind
    writable: bool = False  # the business tier writes the alias
    default_ttl_ms: int = 0  # a KV alias's default expiry, 0 = none


@dataclass(frozen=True)
class StorePlacement:
    """One business-written table field on an object alias."""

    field: str  # full proto name, "app.billing.Invoice.pdf"
    alias: str
    bucket_path: str = ""
    expected_objects: int = 0
    max_per_bucket: int = 0
    max_size_bytes: int = 0  # 0 = no cap


@dataclass(frozen=True)
class StoreSection:
    """The ``companion.stores`` section (0.3): the tier's store aliases."""

    service: str
    project_stores: tuple[str, ...] = ()
    stores: tuple[StoreEntry, ...] = ()
    aliases: tuple[StoreAlias, ...] = ()
    placements: tuple[StorePlacement, ...] = ()


@dataclass(frozen=True)
class Companion:
    """The business companion: the Go process that serves this tier the
    project's egress clients, the domain's file stores and its store
    aliases over gRPC."""

    address_env: str
    default_address: str
    egress: tuple[EgressClient, ...] = ()
    files: FileStorage | None = None
    stores: StoreSection | None = None


@dataclass(frozen=True)
class SystemEvents:
    """The ``system_events`` section: the tier's name on the system-event
    stream (``sysevents.<service>``); the bundle when the manifest names none."""

    service: str


@dataclass(frozen=True)
class EnvLegacy:
    """One env variable the 0.3 contract renamed: ``env`` is the name read,
    ``legacy`` the names 0.2 read it under, in the order 0.2 preferred them."""

    env: str
    legacy: tuple[str, ...] = ()


@dataclass(frozen=True)
class Manifest:
    format: int
    domain: str
    bundle: str
    language: str
    sdk_version: str
    env_prefix: str
    listen_env: str
    default_listen_addr: str
    reflection_env: str
    shutdown_timeout: float
    descriptor_set: str  # relative to the manifest
    register: Register
    services: tuple[ServiceSpec, ...] = ()
    config: tuple[ConfigKey, ...] = ()
    storage: StorageTier | None = None
    events: Events | None = None
    plugin_hooks: tuple[PluginHook, ...] = ()
    companion: Companion | None = None
    requires: tuple[str, ...] = ()
    env_legacy: tuple[EnvLegacy, ...] = ()
    system_events: SystemEvents | None = None
    #: The ``redaction`` section's plans: message full name → the field
    #: numbers left out of a system event's body (``redact``).
    redaction_plans: Mapping[str, frozenset[int]] = field(default_factory=dict, compare=False, hash=False)
    base_dir: str = "."
    extra: dict[str, Any] = field(default_factory=dict, compare=False, hash=False)

    @property
    def contract_03(self) -> bool:
        """Whether codegen 0.3 or newer wrote the manifest (its 0.3 contract).

        Codegen 0.3 always writes ``format`` 2 (the schema major) and names a
        companion in ``requires``, and lists its renamed variables in
        ``env_legacy``; 0.2 wrote format 1 without a companion and format 2
        only with one, never ``requires`` or ``env_legacy``. So: either 0.3 key
        set, or format 2 without a companion. A 0.3 tier has no OpenTelemetry:
        its telemetry is the system events (``runtime``)."""
        return bool(self.requires or self.env_legacy) or (self.format >= 2 and self.companion is None)

    @property
    def system_events_service(self) -> str:
        """The tier's service name on the system-event stream."""
        return self.system_events.service if self.system_events else self.bundle

    def path(self, rel: str) -> str:
        return rel if os.path.isabs(rel) else os.path.normpath(os.path.join(self.base_dir, rel))

    @property
    def emits(self) -> tuple[Emit, ...]:
        return self.events.emits if self.events else ()

    @property
    def invalidates(self) -> tuple[Invalidate, ...]:
        return self.events.invalidates if self.events else ()


_TOP = (
    "format", "domain", "bundle", "language", "sdk_version", "env_prefix", "listen", "reflection_env",
    "shutdown_timeout_seconds", "descriptor_set", "register", "services", "config", "storage", "events",
    "plugin_hooks", "companion", "requires", "env_legacy", "system_events", "redaction",
)


def _req(d: dict, key: str, where: str) -> Any:
    v = d.get(key)
    if v is None or v == "":
        raise ManifestError(f"manifest: {where}{key} is required")
    return v


def _obj(d: dict, key: str, where: str) -> dict | None:
    v = d.get(key)
    if v is None:
        return None
    if not isinstance(v, dict):
        raise ManifestError(f"manifest: {where}{key} must be an object or null")
    return v


def _default_text(typ: str, v: Any) -> str:
    # The manifest types a default as its key's type (25, true); config reads
    # it as the text an env variable would hold, through the same parser.
    if isinstance(v, bool):
        return "true" if v else "false"
    if v is None:
        return ""
    return str(v)


def _formats() -> str:
    return " and ".join(str(f) for f in SUPPORTED_FORMATS)


def _unique(values: Iterable[str], what: str) -> None:
    seen: set[str] = set()
    for v in values:
        if v in seen:
            raise ManifestError(f"manifest: {what} {v} is listed twice")
        seen.add(v)


# --- the companion section ------------------------------------------------------
#
# The Go companion (bizcompanion.Load) decodes this section into typed structs
# and refuses what does not fit them; these readers refuse the same, so the
# companion and the tier agree on which manifests boot: a string field takes a
# string, an integer one an integer in its Go type's range (uint32, uint64), a
# bool true or false, a list a list, an object an object; null is the field's
# zero value (a null list element an empty object). A key is matched exactly,
# and one Go's encoding/json would match case-insensitively is refused (the Go
# companion refuses it too); any other unknown key is ignored.

_U32 = (1 << 32) - 1
_U64 = (1 << 64) - 1

# Unicode simple case folding onto the ASCII lowercase field names: A-Z, and
# U+017F (long s) and U+212A (Kelvin), the two non-ASCII runes that fold to an
# ASCII letter.
_FOLD = {**{c: c + 32 for c in range(ord("A"), ord("Z") + 1)}, 0x017F: ord("s"), 0x212A: ord("k")}

_COMPANION_KEYS = frozenset(("address_env", "default_address", "egress", "files", "stores"))
_EGRESS_KEYS = frozenset(("client", "service", "dsn_env"))
_FILES_KEYS = frozenset(("service", "connections", "placements"))
_CONNECTION_KEYS = frozenset(("name", "root_env", "default_root", "writable"))
_PLACEMENT_KEYS = frozenset((
    "field", "name", "connection", "bucket_path", "expected_objects", "max_per_bucket", "max_size_bytes"))
_STORES_KEYS = frozenset(("service", "project_stores", "stores", "aliases", "placements"))
_STORE_KEYS = frozenset(("name", "kind", "eviction", "legacy_env", "crypted"))
_ALIAS_KEYS = frozenset(("key", "store", "path", "kind", "writable", "default_ttl_ms"))
_STORE_PLACEMENT_KEYS = frozenset((
    "field", "alias", "bucket_path", "expected_objects", "max_per_bucket", "max_size_bytes"))


class _MinusZero(int):
    """The JSON literal ``-0``: the integer 0 everywhere but an unsigned
    companion field, which refuses it as Go's encoding/json does."""


def _parse_int(s: str) -> int:
    return _MinusZero(0) if s == "-0" else int(s)


def _show(v: Any) -> str:
    return "-0" if type(v) is _MinusZero else json.dumps(v, default=repr)


def _keys(d: dict, names: frozenset[str], where: str) -> None:
    for k in d:
        if not isinstance(k, str) or k in names:
            continue
        folded = k.translate(_FOLD)
        if folded in names:
            raise ManifestError(f"manifest: {where}: key {k!r} is not {folded!r} — keys are matched exactly")


def _str(d: dict, key: str, where: str) -> str:
    """A JSON string; absent (or null) is ""."""
    v = d.get(key)
    if v is None:
        return ""
    if not isinstance(v, str):
        raise ManifestError(f"manifest: {where}{key} must be a string, not {_show(v)}")
    return v


def _req_str(d: dict, key: str, where: str) -> str:
    v = _str(d, key, where)
    if not v:
        raise ManifestError(f"manifest: {where}{key} is required")
    return v


def _bool(d: dict, key: str, where: str) -> bool:
    """A JSON bool; absent (or null) is false. "false" is not a bool."""
    v = d.get(key)
    if v is None:
        return False
    if not isinstance(v, bool):
        raise ManifestError(f"manifest: {where}{key} must be true or false, not {_show(v)}")
    return v


def _number(d: dict, key: str, where: str) -> float | None:
    """A JSON number; absent (or null) is None. true and "10" are not."""
    v = d.get(key)
    if v is None:
        return None
    if isinstance(v, bool) or not isinstance(v, (int, float)):
        raise ManifestError(f"manifest: {where}{key} must be a number, not {_show(v)}")
    return float(v)


def _positive_or(v: float | None, default: float) -> float:
    """v when it is above zero, else default: an absent, null, zero or
    negative timeout is the default, as in every SDK."""
    return v if v is not None and v > 0 else default


def _uint(d: dict, key: str, where: str, top: int) -> int:
    """A JSON integer from 0 to top; absent (or null) is 0. 1.0, "1" and -0 are not."""
    v = d.get(key)
    if v is None:
        return 0
    if type(v) is not int or not 0 <= v <= top:
        raise ManifestError(f"manifest: {where}{key} must be an integer from 0 to {top}, not {_show(v)}")
    return v


def _objects(d: dict, key: str, where: str) -> list[dict]:
    """A JSON list of objects; absent (or null) is empty, a null element is {}."""
    v = d.get(key)
    if v is None:
        return []
    if not isinstance(v, list):
        raise ManifestError(f"manifest: {where}{key} must be a list or null, not {_show(v)}")
    out = []
    for x in v:
        if x is None:
            x = {}
        elif not isinstance(x, dict):
            raise ManifestError(f"manifest: {where}{key}[] must be an object, not {_show(x)}")
        out.append(x)
    return out


def _strings(d: dict, key: str, where: str) -> tuple[str, ...]:
    """A JSON list of strings; absent (or null) is empty, a null element is ""."""
    v = d.get(key)
    if v is None:
        return ()
    if not isinstance(v, list):
        raise ManifestError(f"manifest: {where}{key} must be a list or null, not {_show(v)}")
    out = []
    for x in v:
        if x is None:
            x = ""
        elif not isinstance(x, str):
            raise ManifestError(f"manifest: {where}{key}[] must be a string, not {_show(x)}")
        out.append(x)
    return tuple(out)


def _stores(c: dict) -> StoreSection | None:
    """``companion.stores``: read as the Go companion decodes it, then
    refused as its ``StoreSection.check`` refuses."""
    s = _obj(c, "stores", "companion.")
    if s is None:
        return None
    w = "companion.stores."
    _keys(s, _STORES_KEYS, "companion.stores")
    service = _str(s, "service", w)
    project_stores = _strings(s, "project_stores", w)
    entries = []
    for x in _objects(s, "stores", w):
        _keys(x, _STORE_KEYS, "companion.stores.stores[]")
        ww = w + "stores[]."
        entries.append(StoreEntry(name=_str(x, "name", ww), kind=_str(x, "kind", ww),
                                  eviction=_str(x, "eviction", ww), legacy_env=_strings(x, "legacy_env", ww),
                                  crypted=_bool(x, "crypted", ww)))
    aliases = []
    for x in _objects(s, "aliases", w):
        _keys(x, _ALIAS_KEYS, "companion.stores.aliases[]")
        ww = w + "aliases[]."
        aliases.append(StoreAlias(key=_str(x, "key", ww), store=_str(x, "store", ww), path=_str(x, "path", ww),
                                  kind=_str(x, "kind", ww), writable=_bool(x, "writable", ww),
                                  default_ttl_ms=_uint(x, "default_ttl_ms", ww, _U64)))
    placements = []
    for x in _objects(s, "placements", w):
        _keys(x, _STORE_PLACEMENT_KEYS, "companion.stores.placements[]")
        ww = w + "placements[]."
        placements.append(StorePlacement(
            field=_str(x, "field", ww),
            alias=_str(x, "alias", ww),
            bucket_path=_str(x, "bucket_path", ww),
            expected_objects=_uint(x, "expected_objects", ww, _U64),
            max_per_bucket=_uint(x, "max_per_bucket", ww, _U32),
            max_size_bytes=_uint(x, "max_size_bytes", ww, _U64),
        ))
    sec = StoreSection(service=service, project_stores=project_stores, stores=tuple(entries),
                       aliases=tuple(aliases), placements=tuple(placements))
    _check_stores(sec)
    return sec


def _reserved(name: str) -> bool:
    """A store name or alias key the platform keeps: prefix ``w17``, any case."""
    return name[:3].lower() == "w17"


# What Go's strings.TrimSpace trims (unicode.IsSpace); str.strip() would also
# take 0x1C-0x1F, which Go keeps and then refuses as control bytes.
_GO_SPACE = "\t\n\v\f\r \x85\xa0 " + "".join(map(chr, range(0x2000, 0x200B))) + "    　"


def segment_fault(seg: str) -> str | None:
    """What the companion refuses in one segment of an object key (Go's
    ``storage.checkSegment`` past the empty and dot cases): NUL, a backslash,
    another byte below 0x20, or DEL (0x7F). None when it has none."""
    for c in seg:
        if c == "\x00":
            return "a NUL byte"
        if c == "\\":
            return "a backslash"
        if ord(c) < 0x20 or ord(c) == 0x7F:
            return f"the control byte {ord(c):#04x}"
    return None


def object_path(p: str) -> str:
    """An object path normalised as Go's ``storage.ObjectPath``: surrounding
    whitespace, then a leading or trailing ``/`` ignored; at least one
    segment, none empty, ``.`` or ``..``, none with a ``segment_fault``.
    A ValueError names what is wrong."""
    p = p.strip(_GO_SPACE).strip("/")
    if p == "":
        raise ValueError("an object path needs at least one segment: nothing writes a store's root")
    for seg in p.split("/"):
        fault = "an empty segment" if seg == "" else f'a "{seg}" segment' if seg in (".", "..") else segment_fault(seg)
        if fault is not None:
            raise ValueError(f"object path {json.dumps(p)}: {fault}")
    return p


def _check_stores(s: StoreSection) -> None:
    """What the Go companion's ``StoreSection.check`` refuses, in its order."""
    def refuse(msg: str) -> ManifestError:
        return ManifestError(f"manifest: companion.{msg}")

    if s.service != STORES_SERVICE:
        raise refuse(f"stores.service is {s.service!r}; the companion serves {STORES_SERVICE}")
    kinds: dict[str, str] = {}
    for st in s.stores:
        if not st.name:
            raise refuse("stores.stores[]: name is required")
        if _reserved(st.name):
            raise refuse(f"stores.stores: {st.name} is a reserved name: names starting with w17 are the platform's")
        if st.name in kinds:
            raise refuse(f"stores.stores: {st.name} is listed twice")
        if st.kind not in ("OBJECT", "KV"):
            raise refuse(f"stores.stores: {st.name} has kind {json.dumps(st.kind)}; want OBJECT or KV")
        if st.eviction == "ALLOWED":
            if st.kind != "KV":
                raise refuse(f"stores.stores: {st.name}: eviction is a KV store's setting")
        elif st.eviction not in ("", "NONE"):
            raise refuse(f"stores.stores: {st.name} has eviction {json.dumps(st.eviction)}; want NONE or ALLOWED")
        if "" in st.legacy_env:
            raise refuse(f"stores.stores: {st.name}: legacy_env must be a list of variable names")
        kinds[st.name] = st.kind
    aliases: dict[str, StoreAlias] = {}
    for a in s.aliases:
        if not a.key or not a.store or not a.path:
            raise refuse("stores.aliases[]: key, store and path are required")
        if _reserved(a.key):
            raise refuse(f"stores.aliases: {a.key} is a reserved key: keys starting with w17 are the platform's")
        if a.key in aliases:
            raise refuse(f"stores.aliases: {a.key} is listed twice")
        kind = kinds.get(a.store)
        if kind is None:
            raise refuse(f"stores.aliases: {a.key} is on store {a.store}, which is not in stores.stores")
        if a.kind != kind:
            raise refuse(f"stores.aliases: {a.key} has kind {json.dumps(a.kind)}; its store {a.store} is {kind}")
        if a.default_ttl_ms != 0 and kind != "KV":
            raise refuse(f"stores.aliases: {a.key}: default_ttl_ms is a KV alias's setting")
        aliases[a.key] = a
    fields: set[str] = set()
    for p in s.placements:
        if not p.field or not p.alias:
            raise refuse("stores.placements[]: field and alias are required")
        if p.field in fields:
            raise refuse(f"stores.placements: {p.field} is listed twice")
        fields.add(p.field)
        target = aliases.get(p.alias)
        if target is None:
            raise refuse(f"stores.placements: {p.field} is on alias {p.alias}, which is not in stores.aliases")
        if target.kind != "OBJECT" or not target.writable:
            raise refuse(f"stores.placements: {p.field} is on alias {p.alias}, "
                         "which is not an object alias this tier writes")
        try:
            bucket = object_path(p.bucket_path)
        except ValueError as e:
            raise refuse(f"stores.placements: {p.field} has bucket_path {json.dumps(p.bucket_path)}: {e}") from None
        try:
            alias_path = object_path(target.path)
        except ValueError as e:
            raise refuse(f"stores.aliases: {target.key}: {e}") from None
        if bucket != alias_path and not bucket.startswith(alias_path + "/"):
            raise refuse(f"stores.placements: {p.field} has bucket_path {json.dumps(bucket)}, "
                         f"which is not under its alias {p.alias}'s path {alias_path}")


# Then what bizcompanion.Companion.check refuses: the required fields, a name
# listed twice, a placement on an unknown connection, a file service other
# than FILES_SERVICE.
def _companion(d: dict) -> Companion | None:
    c = _obj(d, "companion", "")
    if c is None:
        return None
    _keys(c, _COMPANION_KEYS, "companion")
    address_env = _req_str(c, "address_env", "companion.")
    default_address = _str(c, "default_address", "companion.")
    egress = []
    for e in _objects(c, "egress", "companion."):
        _keys(e, _EGRESS_KEYS, "companion.egress[]")
        egress.append(EgressClient(
            client=_req_str(e, "client", "companion.egress[]."),
            service=_req_str(e, "service", "companion.egress[]."),
            dsn_env=_req_str(e, "dsn_env", "companion.egress[]."),
        ))
    _unique((e.client for e in egress), "companion.egress: client")
    _unique((e.service for e in egress), "companion.egress: service")
    stores = _stores(c)
    f = _obj(c, "files", "companion.")
    files = None
    if f is not None:
        _keys(f, _FILES_KEYS, "companion.files")
        service = _str(f, "service", "companion.files.")
        if service != FILES_SERVICE:
            raise ManifestError(
                f"manifest: companion.files.service is {service!r}; the companion serves {FILES_SERVICE}")
        conns = []
        for x in _objects(f, "connections", "companion.files."):
            _keys(x, _CONNECTION_KEYS, "companion.files.connections[]")
            conns.append(FileConnection(
                name=_req_str(x, "name", "companion.files.connections[]."),
                root_env=_req_str(x, "root_env", "companion.files.connections[]."),
                default_root=_str(x, "default_root", "companion.files.connections[]."),
                writable=_bool(x, "writable", "companion.files.connections[]."),
            ))
        names = [x.name for x in conns]
        _unique(names, "companion.files.connections:")
        placements = []
        for p in _objects(f, "placements", "companion.files."):
            _keys(p, _PLACEMENT_KEYS, "companion.files.placements[]")
            w = "companion.files.placements[]."
            placements.append(FilePlacement(
                field=_req_str(p, "field", w),
                name=_str(p, "name", w),
                connection=_req_str(p, "connection", w),
                bucket_path=_str(p, "bucket_path", w),
                expected_objects=_uint(p, "expected_objects", w, _U64),
                max_per_bucket=_uint(p, "max_per_bucket", w, _U32),
                max_size_bytes=_uint(p, "max_size_bytes", w, _U64),
            ))
        _unique((p.field for p in placements), "companion.files.placements:")
        for p in placements:
            if p.connection not in names:
                raise ManifestError(
                    f"manifest: companion.files.placements: {p.field} is on connection {p.connection!r}, "
                    "which is not in companion.files.connections")
        files = FileStorage(service=service, connections=tuple(conns), placements=tuple(placements))
    return Companion(
        address_env=address_env,
        default_address=default_address,
        egress=tuple(egress),
        files=files,
        stores=stores,
    )


def _int(d: dict, key: str, where: str) -> int:
    """A JSON integer (negative too); absent (or null) is 0. 1.5, true and "1" are not."""
    v = d.get(key)
    if v is None:
        return 0
    if type(v) not in (int, _MinusZero):
        raise ManifestError(f"manifest: {where}{key} must be an integer, not {_show(v)}")
    return int(v)


def _delivery(e: dict) -> Delivery | None:
    """``events.emits[].delivery``. A kind, source or path this SDK cannot
    honour is refused: an event held to the wrong time (or not at all) is
    worse than a tier that does not boot."""
    w = "events.emits[].delivery."
    x = _obj(e, "delivery", "events.emits[].")
    if x is None:
        return None
    kind = _str(x, "kind", w)
    if kind not in ("delay", "at"):
        raise ManifestError(f"manifest: {w}kind is {kind!r}; want \"delay\" or \"at\"")
    source = _str(x, "source", w)
    if source not in ("", "request", "response"):
        raise ManifestError(f"manifest: {w}source is {source!r}; want \"request\" or \"response\"")
    path = x.get("path") or []
    if not isinstance(path, list) or not all(isinstance(p, str) and p for p in path):
        raise ManifestError(f"manifest: {w}path must be a list of field names, not {_show(path)}")
    if bool(source) != bool(path):
        raise ManifestError(f"manifest: {w}source and path go together")
    if kind == "at" and not source:
        raise ManifestError(f"manifest: {w}kind \"at\" needs a source and path (a Timestamp field)")
    delay_ms = _int(x, "delay_ms", w)
    offset_ms = _int(x, "offset_ms", w)
    if kind == "at" and delay_ms:
        raise ManifestError(f"manifest: {w}delay_ms is for kind \"delay\"")
    if kind == "delay" and offset_ms:
        raise ManifestError(f"manifest: {w}offset_ms is for kind \"at\"")
    if source and delay_ms:
        raise ManifestError(f"manifest: {w}delay_ms is for a literal delay, not one read from {source}")
    return Delivery(kind=kind, delay_ms=delay_ms, source=source, path=tuple(path), offset_ms=offset_ms)


def _requires(d: dict) -> tuple[str, ...]:
    """``requires``: the features the manifest needs; one this SDK does not
    have is refused."""
    v = d.get("requires")
    if v is None:
        return ()
    if not isinstance(v, list) or not all(isinstance(x, str) and x for x in v):
        raise ManifestError(f"manifest: requires must be a list of feature names, not {_show(v)}")
    _unique(v, "requires: feature")
    for x in v:
        if x not in KNOWN_FEATURES:
            raise ManifestError(
                f"manifest: requires {json.dumps(x)}, which this SDK does not have — "
                "install the w17-business release of the project's sdk_version")
    return tuple(v)


def _env_legacy(d: dict) -> tuple[EnvLegacy, ...]:
    """``env_legacy``: the renamed env variables, each with its 0.2 names."""
    v = d.get("env_legacy")
    if v is None:
        return ()
    if not isinstance(v, list):
        raise ManifestError(f"manifest: env_legacy must be a list or null, not {_show(v)}")
    out = []
    for x in v:
        if not isinstance(x, dict):
            raise ManifestError(f"manifest: env_legacy[] must be an object, not {_show(x)}")
        env = x.get("env")
        if not isinstance(env, str) or not env:
            raise ManifestError(f"manifest: env_legacy[].env must be a variable name, not {_show(env)}")
        legacy = x.get("legacy")
        if not isinstance(legacy, list) or not all(isinstance(n, str) and n for n in legacy):
            raise ManifestError(
                f"manifest: env_legacy[].legacy of {env} must be a list of variable names, not {_show(legacy)}")
        out.append(EnvLegacy(env=env, legacy=tuple(legacy)))
    _unique((e.env for e in out), "env_legacy: env")
    return tuple(out)


# The messages apply_env_legacy already logged: a process that applies the
# table twice says each thing once (as envcompat in Go).
_env_warned: set[str] = set()


def _env_warn(msg: str) -> None:
    if msg not in _env_warned:
        _env_warned.add(msg)
        logging.getLogger("w17_business").warning("%s", msg)


def apply_env_legacy(manifest: Manifest, environ: MutableMapping[str, str] | None = None) -> None:
    """Fill each renamed variable of ``manifest.env_legacy`` that is unset (or
    empty) in ``environ`` (default ``os.environ``) from the first of its 0.2
    names that is set, warning once to rename it; an old name set beside a
    set new one is ignored, with a warning. Go's ``envcompat.Apply``: call it
    before anything reads the environment."""
    env = os.environ if environ is None else environ
    for r in manifest.env_legacy:
        if env.get(r.env, ""):
            for old in r.legacy:
                if old != r.env and env.get(old, ""):
                    _env_warn(f"env: {old} is ignored: it is the 0.2 name of {r.env}, which is set — remove {old}")
            continue
        for old in r.legacy:
            if old == r.env:
                continue
            v = env.get(old, "")
            if v:
                _env_warn(f"env: {old} is the 0.2 name of {r.env} — rename it to {r.env} "
                          f"(w17 0.4 reads only {r.env})")
                env[r.env] = v
                break


def from_dict(d: dict, base_dir: str = ".") -> Manifest:
    fmt = d.get("format")
    if not isinstance(fmt, int) or isinstance(fmt, bool) or fmt < 1:
        raise ManifestError(f"manifest: format {fmt!r} is not a manifest format version (this SDK reads {_formats()})")
    if fmt not in SUPPORTED_FORMATS:
        raise ManifestError(
            f"manifest: format {fmt} is a newer manifest schema than this SDK reads (it reads formats "
            f"{_formats()}) — install the w17-business release of the project's sdk_version")
    language = d.get("language", "python")
    if language != "python":
        raise ManifestError(f"manifest: language {language!r} is not python — this is the Python business SDK")
    requires = _requires(d)
    env_legacy = _env_legacy(d)
    # The keys the Go companion decodes (bizcompanion.Load) are read with its
    # rules, so the two agree on which manifests boot: a string key takes a
    # string (null is ""), domain and env_prefix are required — codegen always
    # writes env_prefix, and a value derived from the domain is a guess that
    # can differ from the one the companion reads.
    domain = _req_str(d, "domain", "")
    prefix = _req_str(d, "env_prefix", "")
    bundle = _str(d, "bundle", "") or f"{domain}-business"
    descriptor_set = _str(d, "descriptor_set", "") or "descriptors.binpb"
    listen = _obj(d, "listen", "") or {}
    reg = _obj(d, "register", "")
    if reg is None:
        raise ManifestError("manifest: register is required")
    path = _req(reg, "path", "register.")
    package = reg.get("package") or Path(path).name
    register = Register(
        path=path,
        package=package,
        module=reg.get("module") or f"{package}.w17",
        function=reg.get("function") or "register_business",
    )
    services = tuple(
        ServiceSpec(
            name=_req(s, "name", "services[]."),
            methods=tuple(
                MethodSpec(
                    name=_req(m, "name", "services[].methods[]."),
                    path=m.get("path") or f"/{s['name']}/{m['name']}",
                    input=m.get("input", ""),
                    output=m.get("output", ""),
                    client_streaming=_bool(m, "client_streaming", "services[].methods[]."),
                    server_streaming=_bool(m, "server_streaming", "services[].methods[]."),
                )
                for m in _objects(s, "methods", "services[].")
            ),
        )
        for s in _objects(d, "services", "")
    )
    config = tuple(
        ConfigKey(
            name=_req(c, "name", "config[]."),
            env=c.get("env") or f"{prefix}_{c['name'].upper()}",
            type=c.get("type") or "string",
            default=_default_text(c.get("type") or "string", c.get("default")),
            required=_bool(c, "required", "config[]."),
            secret=_bool(c, "secret", "config[]."),
            description=c.get("description", ""),
        )
        for c in _objects(d, "config", "")
    )
    st = _obj(d, "storage", "")
    storage = None
    if st is not None:
        dt = st.get("distributed_transactions")
        storage = StorageTier(
            address_env=_req(st, "address_env", "storage."),
            default_address=st.get("default_address", ""),
            services=tuple(st.get("services") or ()),
            distributed_transactions=(dt or {}).get("service", "") if isinstance(dt, dict) else "",
        )
    ev = _obj(d, "events", "")
    events = None
    if ev is not None:
        envelope = ev.get("envelope", "")
        nats = ev.get("nats") or {}
        redis = ev.get("redis_streams") or {}
        emits = tuple(
            Emit(
                method=_req(e, "method", "events.emits[]."),
                event=_req(e, "event", "events.emits[]."),
                envelope=e.get("envelope") or envelope,
                envelope_field=_req(e, "envelope_field", "events.emits[]."),
                channel=_req(e, "channel", "events.emits[]."),
                topic=_req(e, "topic", "events.emits[]."),
                fields=tuple(
                    PayloadBinding(
                        field=_req(f, "field", "events.emits[].fields[]."),
                        source=f.get("source") or "literal",
                        path=tuple(f.get("path") or ()),
                        value=f.get("value", ""),
                    )
                    for f in _objects(e, "fields", "events.emits[].")
                ),
                delivery=_delivery(e),
            )
            for e in _objects(ev, "emits", "events.")
        )
        for e in emits:
            if not e.envelope:
                raise ManifestError(f"manifest: events.envelope is required for the emit of {e.method}")
        invalidates = tuple(
            Invalidate(
                method=_req(i, "method", "events.invalidates[]."),
                channel=_req(i, "channel", "events.invalidates[]."),
                topic=i.get("topic") or "w17.invalidate",
                group=i.get("group", ""),
                entities=tuple(i.get("entities") or ()),
            )
            for i in _objects(ev, "invalidates", "events.")
        )
        events = Events(
            nats_dsn_env=nats.get("dsn_env", ""),
            redis_dsn_env=redis.get("dsn_env", ""),
            redis_channels=tuple(redis.get("channels") or ()),
            durable_prefix_env=ev.get("durable_prefix_env", ""),
            durable_prefix_default=ev.get("durable_prefix_default", ""),
            envelope=envelope,
            emits=emits,
            invalidates=invalidates,
        )
    companion = _companion(d)
    if companion is not None and fmt < 2:
        raise ManifestError(f"manifest: format {fmt} has no companion section; a manifest with one is format 2")
    if "companion" in requires and companion is None:
        raise ManifestError('manifest: requires "companion" but has no companion section')
    # The section and the feature go together: a section an SDK without the
    # feature would ignore is refused there, so it is announced here.
    has_stores = companion is not None and companion.stores is not None
    if has_stores and "stores" not in requires:
        raise ManifestError('manifest: a companion.stores section needs "stores" in requires')
    if "stores" in requires and not has_stores:
        raise ManifestError('manifest: requires "stores" but has no companion.stores section')
    hooks = tuple(
        PluginHook(
            plugin=h.get("plugin", ""),
            registered_as=h.get("registered_as", ""),
            slot=h.get("slot", ""),
            methods=tuple(h.get("methods") or ()),
        )
        for h in _objects(d, "plugin_hooks", "")
    )
    se = _obj(d, "system_events", "")
    system_events = SystemEvents(service=_str(se, "service", "system_events.") or bundle) if se is not None else None
    red = _obj(d, "redaction", "")
    try:
        redaction_plans = redact.parse_plans(red.get("plans") if red is not None else None)
    except ValueError as e:
        raise ManifestError(f"manifest: {e}") from None
    return Manifest(
        format=fmt,
        domain=domain,
        bundle=bundle,
        language=language,
        sdk_version=d.get("sdk_version", ""),
        env_prefix=prefix,
        listen_env=listen.get("env") or f"{prefix}_LISTEN_ADDR",
        default_listen_addr=listen.get("default") or ":50051",
        reflection_env=d.get("reflection_env") or f"{prefix}_GRPC_REFLECTION",
        shutdown_timeout=_positive_or(_number(d, "shutdown_timeout_seconds", ""), 10.0),
        descriptor_set=descriptor_set,
        register=register,
        services=services,
        config=config,
        storage=storage,
        events=events,
        plugin_hooks=hooks,
        companion=companion,
        requires=requires,
        env_legacy=env_legacy,
        system_events=system_events,
        redaction_plans=redaction_plans,
        base_dir=base_dir,
        extra={k: v for k, v in d.items() if k not in _TOP},
    )


def load(path: str | Path) -> Manifest:
    p = Path(path)
    try:
        d = json.loads(p.read_text(encoding="utf-8"), parse_int=_parse_int)
    except OSError as e:
        raise ManifestError(f"manifest: read {p}: {e}") from e
    except ValueError as e:  # JSONDecodeError, or an integer past int's digit limit
        raise ManifestError(f"manifest: {p} is not JSON: {e}") from e
    if not isinstance(d, dict):
        raise ManifestError(f"manifest: {p} is not a JSON object")
    return from_dict(d, base_dir=str(p.parent))
