"""w17's frozen format table (formats.json) and the pieces of its formatters
the MessageFormat 2 functions share, so a number, an amount or a date in a
message reads as it does outside one. Mirrors go/internal/i18nformat."""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from functools import cache
from typing import Any

from ._data import load

# Go's unicode.IsSpace, which strings.TrimSpace trims.
_GO_SPACE = "\t\n\v\f\r \x85\xa0            " \
    "    　"


def trim_space(s: str) -> str:
    """strings.TrimSpace."""
    return s.strip(_GO_SPACE)


def _normalize_locale(locale: str) -> str:
    return trim_space(locale).replace("_", "-").lower()


@cache
def _rows() -> dict[str, dict[str, Any]]:
    return {_normalize_locale(k): v for k, v in load("formats.json")["locales"].items()}


def resolve_formats(locale: str) -> dict[str, Any]:
    rows = _rows()
    l = _normalize_locale(locale)
    row = rows.get(l)
    if row is not None:
        return row
    i = l.find("-")
    if i >= 0:
        base = rows.get(l[:i])
        if base is not None:
            return base
    return rows["en"]


_LOWER = re.compile("[a-z]")


def normalize_currency_code(code: str) -> str:
    """Trimmed, ASCII letters uppercased (as i18n.NormalizeCurrencyCode)."""
    return _LOWER.sub(lambda m: m.group().upper(), trim_space(code))


def lookup_currency(code: str) -> dict[str, Any] | None:
    return load("formats.json")["currencies"].get(normalize_currency_code(code))


def _letter(c: str) -> bool:
    return unicodedata.category(c).startswith("L")


def space_word_symbol(shape: str, symbol: str) -> str:
    """A word symbol is never glued to the digits (i18n.SpaceWordSymbol)."""
    if symbol == "":
        return shape
    out = shape
    if _letter(symbol[-1]):
        out = out.replace("{symbol}{value}", "{symbol} {value}")
    if _letter(symbol[0]):
        out = out.replace("{value}{symbol}", "{value} {symbol}")
    return out


@dataclass(slots=True)
class CivilTime:
    year: int = 0
    month: int = 1
    day: int = 1
    hour: int = 0
    minute: int = 0
    second: int = 0


_RE_DATETIME = re.compile(
    r"([0-9]{4})-([0-9]{2})-([0-9]{2})[Tt ]([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.[0-9]+)?)?(Z|z|[+-][0-9]{2}:[0-9]{2})?"
)
_RE_DATE = re.compile(r"([0-9]{4})-([0-9]{2})-([0-9]{2})")
_RE_TIME = re.compile(r"([0-9]{2}):([0-9]{2})(?::([0-9]{2})(?:\.[0-9]+)?)?")


def parse_temporal(value: str) -> CivilTime | None:
    """i18n.ParseTemporal: the accepted forms, converted to UTC."""
    v = trim_space(value)
    if v == "":
        return None
    dt = _RE_DATETIME.fullmatch(v)
    if dt:
        c = CivilTime(int(dt[1]), int(dt[2]), int(dt[3]), int(dt[4]), int(dt[5]), int(dt[6] or "0"))
        zone = dt[7]
        if not zone or zone in ("Z", "z"):
            return c
        sign = -1 if zone.startswith("-") else 1
        offset = sign * (int(zone[1:3]) * 60 + int(zone[4:6]))
        return _shift_minutes(c, -offset)
    d = _RE_DATE.fullmatch(v)
    if d:
        return CivilTime(int(d[1]), int(d[2]), int(d[3]), 0, 0, 0)
    tm = _RE_TIME.fullmatch(v)
    if tm:
        return CivilTime(0, 1, 1, int(tm[1]), int(tm[2]), int(tm[3] or "0"))
    return None


def _shift_minutes(c: CivilTime, delta: int) -> CivilTime:
    total = c.hour * 60 + c.minute + delta
    year, month, day = c.year, c.month, c.day
    if total < 0:
        total += 1440
        year, month, day = _add_days(year, month, day, -1)
    elif total >= 1440:
        total -= 1440
        year, month, day = _add_days(year, month, day, 1)
    return CivilTime(year, month, day, total // 60, total % 60, c.second)


def _add_days(year: int, month: int, day: int, delta: int) -> tuple[int, int, int]:
    if delta == 1:
        if day < _days_in_month(year, month):
            return year, month, day + 1
        if month == 12:
            return year + 1, 1, 1
        return year, month + 1, 1
    if day > 1:
        return year, month, day - 1
    if month == 1:
        return year - 1, 12, 31
    return year, month - 1, _days_in_month(year, month - 1)


def _days_in_month(year: int, month: int) -> int:
    if month == 2:
        return 29 if (year % 4 == 0 and year % 100 != 0) or year % 400 == 0 else 28
    if month in (4, 6, 9, 11):
        return 30
    return 31


def _pad(v: int, n: int) -> str:
    s = str(v)
    return "0" * (n - len(s)) + s if v >= 0 and len(s) < n else s


def _hour12(h: int) -> int:
    if h == 0:
        return 12
    return h - 12 if h > 12 else h


def _match_token(s: str, c: CivilTime) -> tuple[int, str] | None:
    if s.startswith("YYYY"):
        return 4, _pad(c.year, 4)
    if s.startswith("MM"):
        return 2, _pad(c.month, 2)
    if s.startswith("DD"):
        return 2, _pad(c.day, 2)
    if s.startswith("HH"):
        return 2, _pad(c.hour, 2)
    if s.startswith("hh"):
        return 2, _pad(_hour12(c.hour), 2)
    if s.startswith("mm"):
        return 2, _pad(c.minute, 2)
    if s.startswith("ss"):
        return 2, _pad(c.second, 2)
    if s.startswith("M"):
        return 1, str(c.month)
    if s.startswith("D"):
        return 1, str(c.day)
    if s.startswith("H"):
        return 1, str(c.hour)
    if s.startswith("h"):
        return 1, str(_hour12(c.hour))
    if s.startswith("A"):
        return 1, "AM" if c.hour < 12 else "PM"
    return None


def render_time_pattern(pattern: str, c: CivilTime) -> str:
    """i18n.RenderTimePattern: the closed token vocabulary."""
    out: list[str] = []
    i = 0
    while i < len(pattern):
        hit = _match_token(pattern[i:], c)
        if hit is None:
            out.append(pattern[i])
            i += 1
            continue
        out.append(hit[1])
        i += hit[0]
    return "".join(out)
