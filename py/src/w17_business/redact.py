"""Redaction: a request or response as a system event may carry it.

The compiler decides, per message type, which fields never leave the request
(the ``(w17.field)`` sensitive labels and their automatic rules, and the
fields a credential travels in) and writes it into the manifest's
``redaction`` section as one plan per type: the field numbers left out. This
module encodes a message through those plans, exactly as sdk/go's
``redact.Set.Append`` does (the cross-language vectors in the repository's
``testdata/redact`` hold the two together): the output decodes, as the same
type, to what Go's encoding decodes to.

What is never written, whatever the plan says:

- a message of a type without a plan, at the top: nothing at all (deny by
  default);
- a field the plan leaves out, at any depth — in a nested message, a list
  of them, a map's values, a oneof;
- ``google.protobuf.Any``, ``Struct``, ``Value`` and ``ListValue`` (and a
  list or map of them): their content has no declared type, so nothing is
  known about its sensitivity;
- a nested message of a type without a plan (a list of them is left out
  whole; in a map, the entry keeps its key and an empty value — what Go's
  entry without its value decodes to); the other well-known types are plain
  and written whole;
- unknown fields and extensions.

The process has one set, ``DEFAULT``, as Go's ``redact.Default``: the
runtime registers the manifest's plans into it at boot and the system-event
recorder encodes through it.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from google.protobuf.descriptor import Descriptor, FieldDescriptor

__all__ = ["Set", "DEFAULT", "register", "parse_plans"]

_DENIED = frozenset(
    ("google.protobuf.Any", "google.protobuf.Struct", "google.protobuf.Value", "google.protobuf.ListValue")
)
_WKT_PREFIX = "google.protobuf."
_MAX_FIELD = (1 << 29) - 1


def _plain_wkt(name: str) -> bool:
    """A well-known type other than the denied ones (a timestamp, a
    duration, a wrapper, a field mask): no classifiable content. Only the
    top-level messages of ``google.protobuf``, as Go's ``Parent() ==
    "google.protobuf"``."""
    return name.startswith(_WKT_PREFIX) and "." not in name[len(_WKT_PREFIX):] and name not in _DENIED


def _is_map(fd: FieldDescriptor) -> bool:
    mt = fd.message_type
    return mt is not None and mt.GetOptions().map_entry and _repeated(fd)


def _repeated(fd: FieldDescriptor) -> bool:
    rep = getattr(fd, "is_repeated", None)
    if rep is not None:
        return bool(rep)
    return fd.label == FieldDescriptor.LABEL_REPEATED


def _value_field(fd: FieldDescriptor) -> FieldDescriptor:
    return fd.message_type.fields_by_name["value"]


def _denied(fd: FieldDescriptor) -> bool:
    """A message-typed field (or a list or map of them) whose content has no
    declared type."""
    if _is_map(fd):
        fd = _value_field(fd)
    return fd.message_type is not None and fd.message_type.full_name in _DENIED


def parse_plans(v: Any, where: str = "redaction.plans") -> dict[str, frozenset[int]]:
    """The plans of a manifest's ``redaction`` section (``plans``: message full
    name → the field numbers left out). Raises ValueError on anything else."""
    if v is None:
        return {}
    if not isinstance(v, Mapping):
        raise ValueError(f"{where} must be an object of message names to field numbers")
    out: dict[str, frozenset[int]] = {}
    for name, nums in v.items():
        if not isinstance(name, str) or not name.strip("."):
            raise ValueError(f"{where}: a plan's key must be a message's full name, not {name!r}")
        if nums is None:
            nums = []
        if not isinstance(nums, list):
            raise ValueError(f"{where}[{name}] must be a list of field numbers")
        for n in nums:
            if isinstance(n, bool) or not isinstance(n, int) or n < 1 or n > _MAX_FIELD:
                raise ValueError(f"{where}[{name}]: {n!r} is not a field number")
        out[name.lstrip(".")] = frozenset(nums)
    return out


class Set:
    """A collection of plans, by message full name."""

    __slots__ = ("_plans",)

    def __init__(self, plans: Mapping[str, Iterable[int]] | None = None) -> None:
        self._plans: dict[str, frozenset[int]] = {}
        if plans:
            self.register(plans)

    def register(self, plans: Mapping[str, Iterable[int]]) -> None:
        """Add plans, keyed by full name with or without a leading dot; a name
        already present is replaced. (The dict is swapped, not written in
        place: a concurrent ``encode`` sees the old set or the new one.)"""
        nxt = dict(self._plans)
        for name, skip in plans.items():
            nxt[name.lstrip(".")] = frozenset(skip)
        self._plans = nxt

    def has(self, name: str) -> bool:
        return name in self._plans

    def encode(self, msg: Any) -> bytes:
        """``msg``'s redacted encoding; ``b""`` for anything that is not a
        message, a message of a type without a plan, or one that does not
        encode: what is not known to be safe to keep is not written."""
        desc = getattr(msg, "DESCRIPTOR", None)
        plans = self._plans
        if not isinstance(desc, Descriptor) or desc.full_name not in plans:
            return b""
        try:
            c = type(msg)()
            c.CopyFrom(msg)
            c.DiscardUnknownFields()
            _prune(c, plans)
            return c.SerializePartialToString()
        except Exception:  # noqa: BLE001 — not encodable: nothing is written
            return b""


def _writable(desc: Descriptor, plans: Mapping[str, frozenset[int]]) -> bool:
    """A nested message is written when the set has its plan or it is a
    plain well-known type; any other type is left out."""
    return desc.full_name in plans or _plain_wkt(desc.full_name)


def _prune(m: Any, plans: Mapping[str, frozenset[int]]) -> None:
    """Clear, in place, what the plans leave out of ``m`` (whose type is
    writable) and of every message under it."""
    skip = plans.get(m.DESCRIPTOR.full_name, frozenset())
    for fd, v in m.ListFields():
        if fd.is_extension:
            m.ClearExtension(fd)
            continue
        if fd.number in skip or _denied(fd):
            m.ClearField(fd.name)
            continue
        if fd.message_type is None:
            continue
        if _is_map(fd):
            vt = _value_field(fd).message_type
            if vt is None:
                continue
            if _writable(vt, plans):
                for val in v.values():
                    _prune(val, plans)
            else:
                for val in v.values():
                    val.Clear()
        elif _repeated(fd):
            if not _writable(fd.message_type, plans):
                m.ClearField(fd.name)
                continue
            for e in v:
                _prune(e, plans)
        elif not _writable(fd.message_type, plans):
            m.ClearField(fd.name)
        else:
            _prune(v, plans)


#: The process's set: the runtime registers the manifest's plans into it.
DEFAULT = Set()


def register(plans: Mapping[str, Iterable[int]]) -> None:
    """Add plans to ``DEFAULT``."""
    DEFAULT.register(plans)
