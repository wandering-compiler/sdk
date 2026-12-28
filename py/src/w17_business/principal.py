"""The verified caller, read from a handler's context, and relayed onward.

The Python twin of ``sdk/go/lib/principal``: the same metadata keys, the same
fail-closed readers, the same relay set and replace semantics. Any change there
is a change here (and a conformance case).

The gateway stamps the principal as gRPC metadata on its first hop:

- ``x-w17-user`` — base64 of the marshalled ``AuthResp`` (always present when
  authenticated);
- ``x-w17-scope-<name>`` — one per declared data scope;
- ``w17-label-<name>`` — broadcast labels;
- ``x-w17-device``, ``x-w17-dpop-jkt``, ``x-w17-data-scope``,
  ``x-w17-audience``, ``x-w17-membership-kinds``, ``x-w17-org-from``,
  ``x-w17-host`` (since 0.3 ``x-w17-dpop-jkt`` is stamped only on a token
  mint; a bound request carries its key once, as ``x-w17-device``).

The key names are a wire detail between the gateway and the SDKs, with no
compatibility promise: read the principal through the functions below, never by
the key.

Trust boundary: the envelope is NOT signed. A tier believes it only because the
gateway strips these namespaces from client input and backend tiers are reachable
only from trusted tiers. Keep the business container off untrusted networks.

``AuthResp`` is generated per project, so this module cannot name the type: the
reader takes the message class, or uses the one the SDK resolved at boot
(``set_auth_resp_types``: every message named ``AuthResp`` the descriptor set
carries, one per realm; ``user_id`` takes the id they agree on).
"""

from __future__ import annotations

import base64
import binascii
import warnings
from collections.abc import Iterable, Mapping

from google.protobuf.message import DecodeError, Message

from .context import Context, Metadata

__all__ = [
    "NoPrincipalError",
    "USER_METADATA_KEY",
    "SCOPE_KEY_PREFIX",
    "LABEL_KEY_PREFIX",
    "DEVICE_METADATA_KEY",
    "MINT_KEY_METADATA_KEY",
    "DATA_SCOPE_METADATA_KEY",
    "AUDIENCE_KEY",
    "MEMBERSHIP_KINDS_KEY",
    "ORG_FROM_KEY",
    "HOST_KEY",
    "REST_PREFIX_KEY",
    "CLIENT_ADDR_KEY",
    "PRINCIPAL_KIND_KEY",
    "KIND_SCHEDULE",
    "ENTRY_KEY",
    "DATA_SCOPE_OWNER",
    "DATA_SCOPE_ORG",
    "DATA_SCOPE_ALL",
    "user_id",
    "envelope",
    "scope",
    "label",
    "device_id",
    "data_scope",
    "principal_kind",
    "scheduled",
    "scope_key",
    "label_key",
    "forward_to_outgoing",
    "act_as",
    "is_relayed_key",
    "is_gateway_owned_key",
    "set_auth_resp_types",
    "set_auth_resp_type",
]

USER_METADATA_KEY = "x-w17-user"
SCOPE_KEY_PREFIX = "x-w17-scope-"
LABEL_KEY_PREFIX = "w17-label-"
DEVICE_METADATA_KEY = "x-w17-device"
MINT_KEY_METADATA_KEY = "x-w17-dpop-jkt"
DATA_SCOPE_METADATA_KEY = "x-w17-data-scope"
AUDIENCE_KEY = "x-w17-audience"
MEMBERSHIP_KINDS_KEY = "x-w17-membership-kinds"
ORG_FROM_KEY = "x-w17-org-from"
HOST_KEY = "x-w17-host"
# The URL prefix of the REST surface the request came in on (a 0.3 gateway
# stamps it).
REST_PREFIX_KEY = "x-w17-rest-prefix"
# The client's address as the gateway resolved it behind its trusted proxies.
CLIENT_ADDR_KEY = "x-w17-client-addr"
# How the caller presented its credential (principal.KindKey): web, bearer,
# basic, api_key, url_token — or "schedule", a scheduled run of a CLI command.
PRINCIPAL_KIND_KEY = "x-w17-principal-kind"
# principal.KindSchedule: the deployment's scheduler started the call; no user,
# the run's organization range (or none, with schedule.once).
KIND_SCHEDULE = "schedule"
_KINDS = frozenset({"web", "bearer", "basic", "api_key", "url_token", KIND_SCHEDULE})
# The entry point the call chain entered the deployment through
# (principal.EntryKey): stamped by the gateway, the event subscriber or the
# scheduler, relayed unchanged so a transition restricted to its entry points
# (Transition.entry) sees the entry of the call that reached this method.
ENTRY_KEY = "x-w17-entry"

DATA_SCOPE_OWNER = "owner"
DATA_SCOPE_ORG = "org"
DATA_SCOPE_ALL = "all"

# The exact relayed keys beside the two prefixes — principal.isRelayedKey.
_RELAYED_EXACT = frozenset(
    {
        USER_METADATA_KEY,
        DATA_SCOPE_METADATA_KEY,
        DEVICE_METADATA_KEY,
        MINT_KEY_METADATA_KEY,
        AUDIENCE_KEY,
        MEMBERSHIP_KINDS_KEY,
        ORG_FROM_KEY,
        HOST_KEY,
        REST_PREFIX_KEY,
        PRINCIPAL_KIND_KEY,
        ENTRY_KEY,
        CLIENT_ADDR_KEY,
    }
)

# principal.gatewayOwnedPrefixes / gatewayOwnedKeys.
_GATEWAY_OWNED_PREFIXES = ("x-w17-", LABEL_KEY_PREFIX)
_GATEWAY_OWNED_KEYS = ("w17-tx-id", "w17-conn-id", "w17-origins")


class NoPrincipalError(Exception):
    """No verified caller could be read from the context.

    Every failure mode collapses to this — absent metadata, an undecodable
    envelope, an empty user id — because the distinction is never actionable
    for the caller and leaking it tells an unauthenticated prober how far it
    got. The cause stays chained (``__cause__``) for a server-side log."""

    def __init__(self, detail: str = "") -> None:
        msg = "principal: no authenticated caller in context"
        super().__init__(f"{msg}: {detail}" if detail else msg)


def __getattr__(name: str):
    # Go's sentinel name, kept until 0.4.
    if name == "ErrNoPrincipal":
        warnings.warn("principal.ErrNoPrincipal is deprecated; use NoPrincipalError (removed in 0.4)",
                      DeprecationWarning, stacklevel=2)
        return NoPrincipalError
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


_auth_resp_types: tuple[type[Message], ...] = ()


def set_auth_resp_types(classes: Iterable[type[Message]] | None) -> None:
    """Every realm's ``AuthResp`` message class (the descriptor set's messages
    of that name): the runtime sets them at boot; tests may set them. Without
    a ``dst``, ``user_id`` decodes the envelope through each and takes the
    user id they agree on — ids that disagree are refused — and ``envelope``
    decodes into the one type when only one is known. The same function in
    every SDK."""
    global _auth_resp_types
    _auth_resp_types = tuple(c for c in (classes or ()) if c is not None)


def set_auth_resp_type(cls: type[Message] | None) -> None:
    """Deprecated: ``set_auth_resp_types([cls])``. Removed in 0.4."""
    warnings.warn("principal.set_auth_resp_type is deprecated; use set_auth_resp_types (removed in 0.4)",
                  DeprecationWarning, stacklevel=2)
    set_auth_resp_types([] if cls is None else [cls])


def _resolve(dst: Message | type[Message] | None) -> Message:
    if dst is None:
        if not _auth_resp_types:
            raise NoPrincipalError("no AuthResp type is known (pass the message class)")
        if len(_auth_resp_types) > 1:
            raise NoPrincipalError("several AuthResp types are known (pass the message class)")
        return _auth_resp_types[0]()
    if isinstance(dst, type):
        return dst()
    return dst


def _user_id_of_envelope(md: Metadata) -> str:
    """The user id the envelope carries, read through every known AuthResp
    type: the one non-empty id the types that decode it agree on."""
    if not _auth_resp_types:
        raise NoPrincipalError("no AuthResp type is known (pass the message class)")
    raw = _envelope_raw(md)
    decoded = False
    uid = ""
    for cls in _auth_resp_types:
        msg = cls()
        try:
            msg.ParseFromString(raw)
        except DecodeError:
            continue
        decoded = True
        u = getattr(msg, "user_id", "")
        if u:
            if uid and u != uid:
                raise NoPrincipalError("the realms' AuthResp types read different user ids")
            uid = u
    if uid:
        return uid
    raise NoPrincipalError("" if decoded else "unmarshal envelope")


def scope_key(name: str) -> str:
    """``org_id`` → ``x-w17-scope-org_id``."""
    return SCOPE_KEY_PREFIX + name


def label_key(name: str) -> str:
    """``account_kind`` → ``w17-label-account_kind``."""
    return LABEL_KEY_PREFIX + name


def user_id(ctx: Context, dst: Message | type[Message] | None = None) -> str:
    """The authenticated caller's user id; raises NoPrincipalError.

    Reads the cheap ``x-w17-scope-user_id`` first, then decodes the envelope —
    the fallback is what makes it work in a project scoped by something other
    than user_id, where the gateway threads no user_id scope."""
    v = ctx.incoming.first(scope_key("user_id"))
    if v:
        return v
    if dst is None:
        return _user_id_of_envelope(ctx.incoming)
    msg = _envelope_from_md(ctx.incoming, _resolve(dst))
    uid = getattr(msg, "user_id", "")
    if uid:
        return uid
    raise NoPrincipalError()


def envelope(ctx: Context, dst: Message | type[Message] | None = None) -> Message:
    """Decode the full verified principal (the project's AuthResp).

    Returns the decoded message (filled in place when dst is an instance)."""
    return _envelope_from_md(ctx.incoming, _resolve(dst))


def _envelope_raw(md: Metadata) -> bytes:
    v = md.first(USER_METADATA_KEY)
    if not v:
        raise NoPrincipalError()
    try:
        return base64.b64decode(v, validate=True)
    except (binascii.Error, ValueError) as e:
        raise NoPrincipalError("undecodable envelope") from e


def _envelope_from_md(md: Metadata, dst: Message) -> Message:
    raw = _envelope_raw(md)
    try:
        dst.ParseFromString(raw)
    except DecodeError as e:
        raise NoPrincipalError("unmarshal envelope") from e
    return dst


def scope(ctx: Context, name: str) -> str | None:
    """A declared data scope's value, None when absent. Fail closed on None —
    an absent scope is never "match everything"."""
    v = ctx.incoming.first(scope_key(name))
    return v or None


def label(ctx: Context, name: str) -> str | None:
    """A broadcast label, None when absent. Absence must deny: a rule reads
    "refuse unless the label says X"."""
    v = ctx.incoming.first(label_key(name))
    return v or None


def device_id(ctx: Context) -> str | None:
    """The verified device id (DPoP key thumbprint), None when absent. Exactly
    one non-empty value counts, as in Go."""
    vals = ctx.incoming.get_all(DEVICE_METADATA_KEY)
    if len(vals) != 1 or not vals[0]:
        return None
    return vals[0]


def data_scope(ctx: Context) -> str:
    """The audience data range: "owner", "org", "all", or "" when none.

    An unknown value, or several, reads as the narrowest range ("owner")."""
    vals = ctx.incoming.get_all(DATA_SCOPE_METADATA_KEY)
    if not vals:
        return ""
    if len(vals) == 1 and vals[0] in (DATA_SCOPE_OWNER, DATA_SCOPE_ORG, DATA_SCOPE_ALL):
        return vals[0]
    return DATA_SCOPE_OWNER


def principal_kind(ctx: Context) -> str:
    """principal.KindFrom: how the caller presented its credential, "schedule"
    for a scheduled run of a CLI command, "" when none. An unknown value, or
    several, reads as "" — a caller deciding by kind fails closed on it."""
    vals = ctx.incoming.get_all(PRINCIPAL_KIND_KEY)
    if len(vals) == 1 and vals[0] in _KINDS:
        return vals[0]
    return ""


def scheduled(ctx: Context) -> bool:
    """principal.Scheduled: the call is (made on behalf of) a scheduled run of a
    CLI command — the run, a tier it reached, or a subscriber of its event."""
    return principal_kind(ctx) == KIND_SCHEDULE


def is_relayed_key(key: str) -> bool:
    """Whether a (lower-case) key is one ``forward_to_outgoing`` relays."""
    return key in _RELAYED_EXACT or key.startswith(SCOPE_KEY_PREFIX) or key.startswith(LABEL_KEY_PREFIX)


def is_gateway_owned_key(key: str) -> bool:
    """principal.IsGatewayOwnedKey: ``x-w17-*``, ``w17-label-*``, and the exact
    ``w17-tx-id`` / ``w17-conn-id`` / ``w17-origins`` (the system events'
    chain). Case-insensitive."""
    k = key.strip().lower()
    return k.startswith(_GATEWAY_OWNED_PREFIXES) or k in _GATEWAY_OWNED_KEYS


def forward_to_outgoing(ctx: Context) -> Context:
    """Relay the verified principal from INCOMING onto OUTGOING metadata.

    Moves exactly the gateway stamps (see ``is_relayed_key``) and nothing else:
    paging, tracing, locale and transaction routing have their own propagation.

    The verified principal wins: when the incoming side carries any relayed
    key, the outgoing side's whole relayed set is REPLACED — an outgoing value
    for a relayed key is overwritten, and an outgoing-only relayed key is
    dropped, because nothing distinguishes a deliberate override from a context
    reused across requests, and the second would scope the next hop to someone
    else's rows. Every other outgoing key is kept. With no incoming principal
    the context is returned unchanged. Idempotent.

    Every storage client call applies it, as Go's ``grpcx.DialOpts`` does."""
    relayed = {k: v for k, v in ctx.incoming.items() if is_relayed_key(k) and v}
    if not relayed:
        return ctx
    out = ctx.outgoing.without(is_relayed_key).merged(relayed)
    return ctx.with_outgoing(out)


def act_as(ctx: Context, user: Message, scopes: Mapping[str, str] | None = None) -> Context:
    """A context that calls a tier of THIS domain as ``user``.

    The envelope (the project's AuthResp; its user id is required) and the named
    scopes are stamped on the OUTGOING side in place of any principal ctx
    carries, and every relayed key is dropped from the INCOMING side too, so a
    later ``forward_to_outgoing`` cannot put a different principal back.

    Raises ValueError for a missing user id or a malformed scope."""
    if user is None or not getattr(user, "user_id", ""):
        raise ValueError("principal: act_as needs a user id")
    stamps: dict[str, tuple[str, ...]] = {
        USER_METADATA_KEY: (base64.b64encode(user.SerializeToString()).decode("ascii"),)
    }
    for name, v in (scopes or {}).items():
        if not name or not v or name.strip() != name:
            raise ValueError(f"principal: act_as: scope {name!r}={v!r} is not a scope")
        stamps[scope_key(name)] = (v,)
    ctx = ctx.with_incoming(ctx.incoming.without(is_relayed_key))
    return ctx.with_outgoing(ctx.outgoing.without(is_relayed_key).merged(stamps))
