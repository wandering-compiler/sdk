"""Number rounding and formatting — go/lib/mf2/numfmt.go, mirrored."""

from __future__ import annotations

from dataclasses import dataclass

from ._decimal import (
    Decimal,
    frac_count,
    int_frac,
    is_integer,
    is_zero,
    magnitude,
    round_at,
    strip_trailing_zeros,
    with_fraction,
)
from ._w17format import resolve_formats


@dataclass(slots=True)
class NumberOptions:
    """Resolved number options; a digit option of -1 is unset."""

    select: str = "plural"
    signDisplay: str = "auto"
    useGrouping: str = "auto"
    minimumIntegerDigits: int = -1
    minimumFractionDigits: int = -1
    maximumFractionDigits: int = -1
    minimumSignificantDigits: int = -1
    maximumSignificantDigits: int = -1
    trailingZeroDisplay: str = "auto"
    roundingPriority: str = "auto"
    roundingIncrement: int = 1
    roundingMode: str = "halfExpand"


def _fraction_bounds(o: NumberOptions) -> tuple[int, int]:
    min_f, max_f = o.minimumFractionDigits, o.maximumFractionDigits
    if min_f < 0:
        min_f = 0
        if 0 <= max_f < min_f:
            min_f = max_f
    if max_f < 0:
        max_f = 3
        if max_f < min_f:
            max_f = min_f
    if max_f < min_f:
        max_f = min_f
    return min_f, max_f


def _apply_trailing(r: Decimal, o: NumberOptions) -> Decimal:
    if o.trailingZeroDisplay == "stripIfInteger" and is_integer(r):
        return strip_trailing_zeros(r)
    return r


def round_number(d: Decimal, o: NumberOptions) -> Decimal:
    mode = o.roundingMode
    if o.minimumSignificantDigits >= 0 or o.maximumSignificantDigits >= 0:
        max_s = 21 if o.maximumSignificantDigits < 0 else o.maximumSignificantDigits
        min_s = 1 if o.minimumSignificantDigits < 0 else o.minimumSignificantDigits
        r = round_at(d, magnitude(d) - max_s + 1, 1, mode)
        r = strip_trailing_zeros(r)
        need = magnitude(r) - min_s + 1
        if need < 0 and -need > frac_count(r):
            r = with_fraction(r, -need)
        return _apply_trailing(r, o)
    min_f, max_f = _fraction_bounds(o)
    r = round_at(d, -max_f, o.roundingIncrement, mode)
    r = with_fraction(strip_trailing_zeros(r), min_f)
    return _apply_trailing(r, o)


def _group(ip: str, sep: str, size: int, mode: str) -> str:
    if mode == "never" or size <= 0 or sep == "":
        return ip
    min_g = 1
    if mode == "always":
        min_g = 1
    elif mode == "min2" and min_g < 2:
        min_g = 2
    if len(ip) < size + min_g:
        return ip
    parts: list[str] = []
    rest = ip
    while len(rest) > size:
        parts.insert(0, rest[len(rest) - size :])
        rest = rest[: len(rest) - size]
    parts.insert(0, rest)
    return sep.join(parts)


def format_number(locale: str, r: Decimal, o: NumberOptions, neg: bool) -> str:
    # A locale's symbols: its row of w17's format table, as the Go runtime
    # reads it (one grouping size, primary and secondary alike).
    f = resolve_formats(locale)
    ip, fp = int_frac(r, frac_count(r))
    if o.minimumIntegerDigits > 0 and len(ip) < o.minimumIntegerDigits:
        ip = "0" * (o.minimumIntegerDigits - len(ip)) + ip
    ip = _group(ip, f["thousand_separator"], f["grouping"], o.useGrouping)
    s = ip
    if fp != "":
        s += f["decimal_separator"] + fp
    zero = is_zero(r)
    sign = ""
    sd = o.signDisplay
    if sd == "always":
        sign = "-" if neg else "+"
    elif sd == "exceptZero":
        if not zero:
            sign = "-" if neg else "+"
    elif sd == "never":
        pass
    elif neg and not zero:  # auto, negative
        sign = "-"
    return sign + s
