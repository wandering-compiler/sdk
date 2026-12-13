"""An exact decimal: digits × 10^exp, digits without leading zeros ("0" for
zero). Numbers are formatted and selected on it, never on a float, so this
runtime rounds as the Go runtime does (go/lib/mf2/decimal.go, which this
mirrors with Python ints): a float enters through the spelling Go's
``strconv.FormatFloat(f, 'g', -1, 64)`` gives it (its shortest round-trip
digits, which ``repr`` also finds)."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, replace
from typing import Literal

__all__ = [
    "Decimal",
    "RoundingMode",
    "NUMBER_LITERAL",
    "is_number_literal",
    "parse_decimal",
    "parse_decimal_loose",
    "decimal_from_float",
    "decimal_from_int",
    "is_zero",
    "frac_count",
    "int_frac",
    "to_plain_string",
    "add_int",
    "round_at",
    "magnitude",
    "with_fraction",
    "strip_trailing_zeros",
    "is_integer",
]


@dataclass(frozen=True, slots=True)
class Decimal:
    neg: bool
    digits: str
    exp: int


ZERO = Decimal(False, "0", 0)

# The specification's number-literal production.
NUMBER_LITERAL = re.compile(r"-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][-+]?[0-9]+)?")
_DIGITS = re.compile(r"[0-9]+")
_INT = re.compile(r"[-+]?[0-9]+")

RoundingMode = Literal[
    "ceil", "floor", "expand", "trunc", "halfCeil", "halfFloor", "halfExpand", "halfTrunc", "halfEven"
]


def is_number_literal(s: str) -> bool:
    return NUMBER_LITERAL.fullmatch(s) is not None


def parse_decimal(s: str) -> Decimal | None:
    if not is_number_literal(s):
        return None
    return parse_decimal_loose(s)


def parse_decimal_loose(s: str) -> Decimal | None:
    neg = False
    if s.startswith("-"):
        neg = True
        s = s[1:]
    elif s.startswith("+"):
        s = s[1:]
    exp = 0
    e = min((i for i in (s.find("e"), s.find("E")) if i >= 0), default=-1)
    if e >= 0:
        tail = s[e + 1 :]
        if _INT.fullmatch(tail) is None:  # strconv.Atoi
            return None
        exp = int(tail)
        s = s[:e]
    dot = s.find(".")
    if dot >= 0:
        exp -= len(s) - dot - 1
        s = s[:dot] + s[dot + 1 :]
    if _DIGITS.fullmatch(s) is None:
        return None
    s = s.lstrip("0")
    if s == "":
        s, exp = "0", 0
    return Decimal(neg, s, exp)


def decimal_from_float(f: float) -> Decimal:
    """A float's exact shortest decimal, as Go's DecimalFromFloat reads it."""
    if not math.isfinite(f):
        return ZERO
    neg = math.copysign(1.0, f) < 0
    if f == 0:
        return Decimal(neg, "0", 0)
    # repr: the shortest digits that round-trip, as Go's 'g' -1 finds them.
    m, _, e = repr(abs(f)).partition("e")
    exp10 = int(e) if e else 0
    ip, _, fp = m.partition(".")
    raw = (ip + fp).lstrip("0")
    point = len(ip.lstrip("0")) if ip.lstrip("0") else -(len(fp) - len(fp.lstrip("0")))
    digits = raw.rstrip("0")
    nd = len(digits)
    dp = point + exp10  # value = 0.digits × 10^dp
    # FormatFloat(f, 'g', -1, 64): %e when the exponent is < -4 or >= the
    # precision (6 for shortest, or the digit count when that is smaller and
    # the number is an integer); %f otherwise.
    eprec = 6
    if eprec > nd and nd >= dp:
        eprec = nd
    x = dp - 1
    if x < -4 or x >= eprec:
        return Decimal(neg, digits, dp - nd)
    if dp >= nd:
        return Decimal(neg, digits + "0" * (dp - nd), 0)
    return Decimal(neg, digits, dp - nd)


def decimal_from_int(i: int) -> Decimal:
    return Decimal(i < 0, str(abs(i)), 0)


def is_zero(d: Decimal) -> bool:
    return d.digits == "0"


def frac_count(d: Decimal) -> int:
    return -d.exp if d.exp < 0 else 0


def int_frac(d: Decimal, frac_digits: int) -> tuple[str, str]:
    """The integer digits and the fraction digits at ``frac_digits`` digits."""
    digits, exp = d.digits, d.exp
    if -exp < frac_digits:
        digits += "0" * (frac_digits + exp)
        exp = -frac_digits
    if exp >= 0:
        return digits + "0" * exp, ""
    n = -exp
    if len(digits) <= n:
        digits = "0" * (n - len(digits) + 1) + digits
    ip = digits[: len(digits) - n].lstrip("0") or "0"
    return ip, digits[len(digits) - n :]


def to_plain_string(d: Decimal) -> str:
    ip, fp = int_frac(d, frac_count(d))
    s = ip
    if fp != "":
        s += "." + fp
    if d.neg and not is_zero(d):
        s = "-" + s
    return s


def _to_big(d: Decimal) -> int:
    b = int(d.digits)
    return -b if d.neg else b


def _from_big(b: int, exp: int) -> Decimal:
    neg = b < 0
    s = str(-b if neg else b)
    return _normalize(Decimal(neg, s, exp))


def _normalize(d: Decimal) -> Decimal:
    t = d.digits.lstrip("0")
    if t == "":
        return Decimal(d.neg, "0", 0)
    return replace(d, digits=t)


def _rescale(d: Decimal, exp: int) -> Decimal:
    if exp >= d.exp:
        return d
    return Decimal(d.neg, d.digits + "0" * (d.exp - exp), exp)


def add_int(d: Decimal, n: int) -> Decimal:
    exp = d.exp
    if exp > 0:
        d = _rescale(d, 0)
        exp = 0
    add = n * 10 ** (-exp)
    return _from_big(_to_big(d) + add, exp)


def round_at(d: Decimal, exp: int, inc: int, mode: str) -> Decimal:
    """Rounds to a multiple of inc × 10^exp."""
    if inc <= 0:
        inc = 1
    if d.exp >= exp and inc == 1:
        return d
    work = _rescale(d, min(d.exp, exp))
    v = abs(_to_big(work))
    unit = inc * 10 ** (exp - work.exp)
    q, r = divmod(v, unit)
    if r != 0:
        twice = r * 2
        half = -1 if twice < unit else 0 if twice == unit else 1
        neg = d.neg
        if mode == "ceil":
            up = not neg
        elif mode == "floor":
            up = neg
        elif mode == "expand":
            up = True
        elif mode == "trunc":
            up = False
        elif mode == "halfCeil":
            up = half > 0 or (half == 0 and not neg)
        elif mode == "halfFloor":
            up = half > 0 or (half == 0 and neg)
        elif mode == "halfTrunc":
            up = half > 0
        elif mode == "halfEven":
            up = half > 0 or (half == 0 and q & 1 == 1)
        else:
            up = half >= 0
        if up:
            q += 1
    res = replace(_from_big(q * inc, exp), neg=d.neg)
    if is_zero(res):
        res = replace(res, exp=0 if exp > 0 else exp)
    return res


def magnitude(d: Decimal) -> int:
    if is_zero(d):
        return 0
    return len(d.digits) - 1 + d.exp


def with_fraction(d: Decimal, n: int) -> Decimal:
    if frac_count(d) >= n:
        return d
    return _rescale(d, -n)


def strip_trailing_zeros(d: Decimal) -> Decimal:
    digits, exp = d.digits, d.exp
    while exp < 0 and digits.endswith("0") and len(digits) > 1:
        digits = digits[:-1]
        exp += 1
    if digits == "0":
        exp = 0
    return Decimal(d.neg, digits, exp)


def is_integer(d: Decimal) -> bool:
    return strip_trailing_zeros(d).exp >= 0
