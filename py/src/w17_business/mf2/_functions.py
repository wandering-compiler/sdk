"""The built-in :string, :number, :integer and :offset — go/lib/mf2/functions.go,
mirrored (:percent and :currency are in _money, the date/time functions in
_datetime)."""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from typing import Any

from ._decimal import add_int, int_frac, is_integer, parse_decimal, round_at, strip_trailing_zeros
from ._values import FallbackValue, MF2Error, NumberValue, StringValue, bad, option_string


@dataclass(slots=True)
class Call:
    """What a function is called with."""

    locale: str
    operand: Any = None
    fallback: bool = False
    options: dict[str, Any] = field(default_factory=dict)
    literal_option: set[str] = field(default_factory=set)


# A function: its resolved value (None: a fallback) and its errors.
Handler = Callable[[Call], tuple[Any, list[MF2Error]]]
Functions = dict[str, Handler]


def string_function(c: Call) -> tuple[Any, list[MF2Error]]:
    if c.fallback:
        fb: FallbackValue = c.operand
        return StringValue("", True, fb.source), []
    if c.operand is None:
        return None, [bad("bad-operand", ":string requires an operand")]
    op = c.operand
    if isinstance(op, StringValue):
        s = op.s
    elif getattr(op, "option_string", None) is not None:
        s = op.option_string()
        if s is None:
            s = ""
    else:
        f = op.format_string(c.locale)
        s = f if isinstance(f, str) else ""
    return StringValue(s, True), []


def numeric_operand(c: Call) -> NumberValue | MF2Error:
    if c.operand is None or c.fallback:
        return bad("bad-operand", "a numeric operand is required")
    op = c.operand
    if isinstance(op, NumberValue):
        return op.clone()
    if isinstance(op, StringValue):
        d = parse_decimal(op.s)
        return NumberValue(d) if d is not None else bad("bad-operand", op.s + " is not a number")
    s = option_string(op)
    if s is not None:
        d = parse_decimal(s)
        if d is not None:
            return NumberValue(d)
    return bad("bad-operand", "not a number")


_UINT = re.compile(r"[0-9]+")


def digit_option(v: Any) -> int | None:
    """A digit size option (0..100)."""
    if isinstance(v, NumberValue):
        if not is_integer(v.value) or v.value.neg:
            return None
        d = parse_decimal(v.option_string() or "")
        if d is None:
            return None
        s: str | None = int_frac(strip_trailing_zeros(d), 0)[0]
    else:
        s = option_string(v)
    if s is None or _UINT.fullmatch(s) is None or (len(s) > 1 and s[0] == "0"):
        return None
    n = int(s)
    return None if n > 100 else n


ENUM_OPTIONS: dict[str, list[str]] = {
    "signDisplay": ["auto", "always", "exceptZero", "negative", "never"],
    "useGrouping": ["auto", "always", "never", "min2"],
    "trailingZeroDisplay": ["auto", "stripIfInteger"],
    "roundingPriority": ["auto", "morePrecision", "lessPrecision"],
    "roundingMode": [
        "ceil", "floor", "expand", "trunc", "halfCeil", "halfFloor", "halfExpand", "halfTrunc", "halfEven",
    ],
}

_ROUNDING_INCREMENTS = frozenset([1, 2, 5, 10, 20, 25, 50, 100, 200, 250, 500, 1000, 2000, 2500, 5000])

_ALLOWED_INTEGER = frozenset(
    ["select", "signDisplay", "useGrouping", "minimumIntegerDigits", "maximumSignificantDigits"]
)
_ALLOWED_NUMBER = _ALLOWED_INTEGER | frozenset(
    [
        "minimumFractionDigits",
        "maximumFractionDigits",
        "minimumSignificantDigits",
        "trailingZeroDisplay",
        "roundingPriority",
        "roundingIncrement",
        "roundingMode",
    ]
)
_DIGIT_OPTIONS = frozenset(
    [
        "minimumIntegerDigits",
        "minimumFractionDigits",
        "maximumFractionDigits",
        "minimumSignificantDigits",
        "maximumSignificantDigits",
    ]
)


def _utf16_key(s: str) -> bytes:
    # JavaScript's default sort order (UTF-16 code units), Go's byte order
    # for the names that can matter here (ASCII).
    return s.encode("utf-16-be")


def number_function(c: Call, integer: bool) -> tuple[Any, list[MF2Error]]:
    nv = numeric_operand(c)
    if not isinstance(nv, NumberValue):
        return None, [nv]
    errs: list[MF2Error] = []
    out = NumberValue(nv.value, replace(nv.opts), integer or nv.integer, True, nv.select_set, nv.select_bad)
    if nv.select_set and "select" not in c.options:
        out.select_bad = True
        errs.append(bad("bad-option", "select is set by the operand"))
    allowed = _ALLOWED_INTEGER if integer else _ALLOWED_NUMBER
    for name in sorted(c.options, key=_utf16_key):
        v = c.options[name]
        if name not in allowed:
            continue
        if name == "select":
            s = option_string(v) or ""
            if name not in c.literal_option:
                errs.append(bad("bad-option", "select must be a literal"))
                out.select_bad = True
                continue
            if s not in ("plural", "ordinal", "exact"):
                errs.append(bad("bad-option", "select=" + s))
                continue
            out.opts.select = s
            out.select_set = True
            out.select_bad = False
        elif name in _DIGIT_OPTIONS:
            n = digit_option(v)
            if n is None or (name in ("minimumSignificantDigits", "maximumSignificantDigits") and n < 1):
                errs.append(bad("bad-option", name))
                continue
            setattr(out.opts, name, n)
        elif name == "roundingIncrement":
            n = digit_option(v)
            if n is None or n not in _ROUNDING_INCREMENTS:
                errs.append(bad("bad-option", name))
                continue
            out.opts.roundingIncrement = n
        else:
            s2 = option_string(v)
            if s2 is None or s2 not in ENUM_OPTIONS.get(name, []):
                errs.append(bad("bad-option", name + "=" + (s2 if s2 is not None else "")))
                continue
            setattr(out.opts, name, s2)
    if integer:
        out.value = strip_trailing_zeros(round_at(out.value, 0, 1, "halfExpand"))
        out.opts.minimumFractionDigits = -1
        out.opts.maximumFractionDigits = 0
        out.opts.minimumSignificantDigits = -1
    return out, errs


def offset_function(c: Call) -> tuple[Any, list[MF2Error]]:
    nv = numeric_operand(c)
    if not isinstance(nv, NumberValue):
        return None, [nv]
    add = c.options.get("add")
    sub = c.options.get("subtract")
    if (add is None) == (sub is None):
        return None, [bad("bad-option", ":offset takes exactly one of add, subtract")]
    v = add if add is not None else sub
    sign = 1 if add is not None else -1
    d = digit_option(v)
    if d is None:
        return None, [bad("bad-option", "the offset is a digit size option")]
    out = nv.clone()
    out.value = add_int(nv.value, sign * d)
    out.annotated = True
    return out, []
