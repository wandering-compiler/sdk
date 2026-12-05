"""Errors that say one thing to an operator and another to a person.

The Python twin of ``grpcerr.User`` (sdk/go/core/grpcerr): the gRPC status
carries the OPERATOR's copy, prefixed with the method (``Svc.Method: <dev>``),
and a ``w17.ErrorDetail{code, message, field}`` carries the caller's sentence,
which the gateway renders. Encoded as Go encodes it: a ``google.rpc.Status`` in
``grpc-status-details-bin`` with the detail packed as
``type.googleapis.com/w17.ErrorDetail``.

The sentence is a msgid (``i18n``): the English source text, with
``{placeholder}`` tokens ``user_error``'s ``params`` fill. The detail carries the msgid
and its params, so a client holding the catalogs can re-translate it, and its
``message`` is the sentence in the CALLER's language: the runtime translates it
when the error leaves the handler (``localize``), from the request's
``w17-language`` and the project's catalogs, as Go's ``grpcerr.User`` does with its
``ctx``. The status message, the operator's copy, is never translated.

How the runtime answers an exception a handler raises:

- a ``GRPCError`` (``user_error``'s, or one a storage call raised and the handler
  let through) goes out as it is, details included — Go returns a storage
  status unchanged too;
- an SDK error (``DistxError``, ``NoPrincipalError``, ``ConfigError``) is a Go
  *returned* error: ``UNKNOWN`` with its message;
- anything else is a Go *panic*: reported, and answered ``INTERNAL``
  ``"<method>: internal error"`` — the exception text never reaches the caller.
"""

from __future__ import annotations

import warnings
from collections.abc import Mapping
from dataclasses import dataclass, field

from grpclib.const import Status as Code
from grpclib.encoding.base import StatusDetailsCodecBase
from grpclib.exceptions import GRPCError
from google.protobuf import any_pb2

from . import i18n
from .descriptors import default_pool

__all__ = [
    "Code",
    "UserError",
    "user_error",
    "organization_required",
    "CODE_ORGANIZATION_REQUIRED",
    "MSGID_ORGANIZATION_REQUIRED",
    "for_user",
    "for_user_with",
    "localize",
    "error_detail",
    "ErrorInfo",
    "error_info",
    "error_infos",
    "ERROR_INFO_TYPE",
]

# ``Code`` is the gRPC status code enum (grpclib's ``Status``). ``Status`` is
# its old name here, kept until 0.4 (module ``__getattr__`` below warns).


def __getattr__(name: str):
    if name == "Status":
        warnings.warn("w17_business.errors.Status is deprecated; use Code (removed in 0.4)",
                      DeprecationWarning, stacklevel=2)
        return Code
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def _status(code: Code | int | str) -> Code:
    if isinstance(code, Code):
        return code
    if isinstance(code, str):
        return Code[code.upper()]
    return Code(code)


def ErrorDetail(**kw):  # noqa: N802 — a message constructor
    """``w17.ErrorDetail(code=, message=, field=, msgid=, params=)``."""
    return default_pool().message("w17.ErrorDetail")(**kw)


class UserError(GRPCError):
    """A status with a ``w17.ErrorDetail``. Build it with ``user_error``.

    ``dev`` is the operator's copy; the runtime prefixes it with the method
    being served (``Svc.Method: dev``) when the error leaves the handler, as
    Go's ``method`` argument does."""

    def __init__(self, status: Code, dev: str, detail) -> None:
        super().__init__(status, dev, [detail])
        self.dev = dev
        self.detail = detail

    def localize(self, ctx) -> list:
        """The details with the ``w17.ErrorDetail``'s message translated for
        ``ctx``'s caller (``i18n.t`` of its msgid and params). A detail with no
        msgid keeps its message."""
        return [localize(d, ctx) if d is self.detail else d for d in self.details or ()]


def user_error(
    code: Code | int | str,
    detail_code: str,
    msgid: str,
    *,
    params: Mapping[str, object] | None = None,
    field: str = "",
    dev: str | None = None,
) -> UserError:
    """The error a handler raises to refuse with a sentence for a person.

        raise user_error(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE",
                         "This subscription is not active.")
        raise user_error(Code.FAILED_PRECONDITION, "PERIOD_LOCKED",
                         "Period {period} is already locked.", params={"period": p})

    ``detail_code`` is what a client dispatches on; ``msgid`` the sentence it
    shows — the English source text, translated into the caller's language
    when the error leaves the handler, its ``{placeholder}`` tokens filled from
    ``params`` after translating (one catalog entry whatever the value).
    ``field`` is the request field it is about ("" for none). ``dev`` is the
    operator's copy for logs and Sentry; it defaults to the msgid with the
    params filled in. The runtime prefixes it with the method being served.

    The same shape in every SDK: Go ``grpcerr.User(ctx, c, code, msgid,
    WithParams, WithField, WithDev)``, TypeScript ``userError(code,
    detailCode, msgid, {params, field, dev})``, Rust ``user_error(code,
    detail_code, msgid)`` and its builder.

    Pass the msgid as a literal or a module-level constant, so the extractor
    (``python -m w17_business extract``) finds it; a value goes in a
    ``{placeholder}``."""
    st = _status(code)
    params = {str(k): str(v) for k, v in (params or {}).items()}
    filled = i18n._substitute(msgid, params)
    detail = ErrorDetail(code=detail_code, message=filled, field=field, msgid=msgid, params=params)
    return UserError(st, filled if dev is None else dev, detail)


# grpcerr.CodeOrganizationRequired / grpcerr.MsgidOrganizationRequired.
CODE_ORGANIZATION_REQUIRED = "ORGANIZATION_REQUIRED"
MSGID_ORGANIZATION_REQUIRED = (
    "Choose the organization to act in: name it in the W17-Org header (the organization's slug) and try again."
)


def organization_required(dev: str | None = None) -> UserError:
    """The refusal of a request that names no organization while what it
    needs is held inside one: ``FAILED_PRECONDITION`` with the detail code
    ``ORGANIZATION_REQUIRED`` and the sentence asking the caller to name the
    organization (the ``W17-Org`` header). ``dev``, the operator's copy, may
    name what was needed; it defaults to the sentence. Go's
    ``grpcerr.OrganizationRequired``."""
    return user_error(Code.FAILED_PRECONDITION, CODE_ORGANIZATION_REQUIRED, MSGID_ORGANIZATION_REQUIRED, dev=dev)


def for_user(
    code: Code | int | str,
    detail_code: str,
    message: str,
    field: str = "",
    *,
    dev: str | None = None,
) -> UserError:
    """Deprecated: ``user_error(code, detail_code, message, field=field,
    dev=dev)``. Removed in 0.4."""
    warnings.warn("w17_business.for_user is deprecated; use user_error (removed in 0.4)",
                  DeprecationWarning, stacklevel=2)
    return user_error(code, detail_code, message, field=field, dev=dev)


def for_user_with(
    code: Code | int | str,
    detail_code: str,
    msgid: str,
    params: Mapping[str, object] | None,
    field: str = "",
    *,
    dev: str | None = None,
) -> UserError:
    """Deprecated: ``user_error(code, detail_code, msgid, params=params,
    field=field, dev=dev)``. Removed in 0.4."""
    warnings.warn("w17_business.for_user_with is deprecated; use user_error(..., params=...) (removed in 0.4)",
                  DeprecationWarning, stacklevel=2)
    return user_error(code, detail_code, msgid, params=params, field=field, dev=dev)


def localize(detail, ctx):
    """A copy of a ``w17.ErrorDetail`` whose message is its msgid translated
    for ``ctx``'s caller; the detail itself when it carries no msgid."""
    if not getattr(detail, "msgid", ""):
        return detail
    out = type(detail)()
    out.CopyFrom(detail)
    out.message = i18n.t(ctx, detail.msgid, dict(detail.params))
    return out


def error_detail(err: GRPCError):
    """The ``w17.ErrorDetail`` an error carries, or None."""
    name = "w17.ErrorDetail"
    for d in err.details or ():
        if getattr(getattr(d, "DESCRIPTOR", None), "full_name", "") == name:
            return d
    return None


class StatusDetailsCodec(StatusDetailsCodecBase):
    """grpclib's status-details codec, resolving detail types through the SDK's
    descriptor pool.

    grpclib's own ``ProtoStatusDetailsCodec`` looks a detail's type up in the
    protobuf symbol database, which knows only classes generated by protoc;
    the w17 messages here are built at runtime from descriptor sets, so its
    lookup would answer ``Unknown('w17.ErrorDetail')`` and a storage error's
    detail would be lost on the way through this tier. The encoding is the
    same: a ``google.rpc.Status`` with the details packed as ``Any``."""

    def encode(self, status: Code, message: str | None, details) -> bytes:
        from google.rpc import status_pb2

        st = status_pb2.Status(code=status.value, message=message or "")
        for d in details or ():
            if isinstance(d, any_pb2.Any):
                st.details.add().CopyFrom(d)  # relayed as received
            else:
                st.details.add().Pack(d)
        return st.SerializeToString()

    def decode(self, status: Code, message: str | None, data: bytes):
        from google.rpc import status_pb2

        st = status_pb2.Status.FromString(data)
        out = []
        pool = default_pool()
        for any_ in st.details:
            try:
                cls = pool.message(any_.TypeName())
            except KeyError:
                out.append(any_)  # kept packed: unknown here, maybe known downstream
                continue
            d = cls()
            any_.Unpack(d)
            out.append(d)
        return out


# --- google.rpc.ErrorInfo, decoded by hand -----------------------------------
#
# The companion's errors (egress, file storage) carry a google.rpc.ErrorInfo.
# The SDK's descriptor set does not import google/rpc, so StatusDetailsCodec
# keeps such a detail packed as an Any (or, when the project's own set carries
# google/rpc/error_details.proto, decodes it): both are read here. The fields
# are reason = 1, domain = 2, metadata = 3 (map<string, string>).

ERROR_INFO_TYPE = "google.rpc.ErrorInfo"


@dataclass(frozen=True)
class ErrorInfo:
    """A ``google.rpc.ErrorInfo``: why a call failed, machine-readable."""

    domain: str
    reason: str
    metadata: dict[str, str] = field(default_factory=dict)


def error_info(err: BaseException | None) -> ErrorInfo | None:
    """The ``google.rpc.ErrorInfo`` a ``GRPCError`` carries, or None (also for
    anything that is not a ``GRPCError``)."""
    for info in error_infos(err):
        return info
    return None


def error_infos(err: BaseException | None):
    """Every ``google.rpc.ErrorInfo`` a ``GRPCError`` carries, in order (none
    for anything that is not a ``GRPCError``). A detail that does not decode
    ends the walk, as it ends ``error_info``."""
    if not isinstance(err, GRPCError):
        return
    for d in err.details or ():
        if isinstance(d, any_pb2.Any):
            if d.type_url.rsplit("/", 1)[-1] != ERROR_INFO_TYPE:
                continue
            try:
                yield _decode_error_info(d.value)
            except ValueError:
                return
            continue
        if getattr(getattr(d, "DESCRIPTOR", None), "full_name", "") == ERROR_INFO_TYPE:
            yield ErrorInfo(domain=d.domain, reason=d.reason, metadata=dict(d.metadata))


def _varint(b: bytes, i: int) -> tuple[int, int]:
    v = shift = 0
    while True:
        if i >= len(b) or shift > 63:
            raise ValueError("truncated varint")
        c = b[i]
        i += 1
        v |= (c & 0x7F) << shift
        if not c & 0x80:
            return v, i
        shift += 7


def _fields(b: bytes):
    """(number, wire type, value) of every field; a length-delimited value is
    its bytes, any other is skipped."""
    i = 0
    while i < len(b):
        key, i = _varint(b, i)
        num, wt = key >> 3, key & 7
        if wt == 0:
            _, i = _varint(b, i)
            continue
        if wt == 1:
            i += 8
        elif wt == 5:
            i += 4
        elif wt == 2:
            n, i = _varint(b, i)
            if i + n > len(b):
                raise ValueError("truncated field")
            yield num, wt, b[i : i + n]
            i += n
            continue
        else:
            raise ValueError(f"wire type {wt}")
        if i > len(b):
            raise ValueError("truncated field")


def _text(b: bytes) -> str:
    return b.decode("utf-8", "replace")


def _decode_error_info(b: bytes) -> ErrorInfo:
    reason = domain = ""
    meta: dict[str, str] = {}
    for num, _, v in _fields(b):
        if num == 1:
            reason = _text(v)
        elif num == 2:
            domain = _text(v)
        elif num == 3:
            k = val = ""
            for n2, _, v2 in _fields(v):
                if n2 == 1:
                    k = _text(v2)
                elif n2 == 2:
                    val = _text(v2)
            meta[k] = val
    return ErrorInfo(domain=domain, reason=reason, metadata=meta)
