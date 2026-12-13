""":date, :time and :datetime — go/lib/mf2/datetime.go, mirrored."""

from __future__ import annotations

import datetime as _dt
import re
from collections.abc import Callable
from dataclasses import dataclass, replace
from typing import Any

from ._functions import Call
from ._values import MF2Error, StringValue, bad, locale_direction, option_string
from ._w17format import CivilTime, parse_temporal, render_time_pattern, resolve_formats

_DATE_LITERAL = re.compile(
    r"([0-9]{4}-(0[1-9]|1[0-2])-(0[1-9]|[12][0-9]|3[01])(T([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,9})?)?"
    r"(Z|[+-]([01][0-9]|2[0-3]):[0-5][0-9])?)?|([01][0-9]|2[0-3]):[0-5][0-9](:[0-5][0-9](\.[0-9]{1,9})?)?)"
)


def _pad(v: int, n: int) -> str:
    s = str(v)
    return "0" * (n - len(s)) + s if len(s) < n else s


@dataclass(slots=True)
class DateTimeValue:
    at: CivilTime
    has_date: bool
    has_time: bool
    kind: str = "datetime"
    length: str = ""
    precision: str = ""
    hour12: str = ""

    def clone(self) -> DateTimeValue:
        return replace(self, at=replace(self.at))

    def format_string(self, locale: str) -> str:
        f = resolve_formats(locale)
        date = f["short_date_format"] if self.length == "short" else f["date_format"]
        tm = time_pattern(f["time_format"], self.precision, self.hour12)
        if self.kind == "date":
            return render_time_pattern(date, self.at)
        if self.kind == "time":
            return render_time_pattern(tm, self.at)
        shape = f.get("datetime_format") or "{date} {time}"
        return shape.replace("{date}", render_time_pattern(date, self.at)).replace(
            "{time}", render_time_pattern(tm, self.at)
        )

    def direction(self, locale: str) -> str:
        return locale_direction(locale)

    def option_string(self) -> str | None:
        c = self.at
        date = _pad(c.year, 4) + "-" + _pad(c.month, 2) + "-" + _pad(c.day, 2)
        tm = _pad(c.hour, 2) + ":" + _pad(c.minute, 2) + ":" + _pad(c.second, 2)
        if self.has_date and self.has_time:
            return date + "T" + tm
        if self.has_time:
            return tm
        return date


def date_arg(a: _dt.date | _dt.time) -> DateTimeValue:
    """A date/time argument. An aware datetime is an instant, rendered in UTC;
    a naive one is a civil date and time (a w17 PlainDateTime); a date is a
    date and a time a time of day."""
    if isinstance(a, _dt.datetime):
        if a.tzinfo is not None and a.utcoffset() is not None:
            a = a.astimezone(_dt.UTC)
        return DateTimeValue(CivilTime(a.year, a.month, a.day, a.hour, a.minute, a.second), True, True)
    if isinstance(a, _dt.date):
        return DateTimeValue(CivilTime(a.year, a.month, a.day), True, False, kind="date")
    return DateTimeValue(CivilTime(hour=a.hour, minute=a.minute, second=a.second), False, True, kind="time")


def _temporal_operand(op: Any) -> DateTimeValue | None:
    if isinstance(op, DateTimeValue):
        return op.clone()
    if isinstance(op, StringValue):
        if _DATE_LITERAL.fullmatch(op.s) is None:
            return None
        c = parse_temporal(op.s)
        if c is None:
            return None
        return DateTimeValue(c, "-" in op.s, ":" in op.s)
    return None


_H24 = re.compile("HH|H")
_H12 = re.compile("hh| A|h|A")
_HOUR_ONLY = re.compile(r":mm|\.mm|:ss")


def time_pattern(p: str, precision: str, hour12: str) -> str:
    if hour12 == "true":
        if "h" not in p:
            p = _H24.sub(lambda m: "hh" if m.group() == "HH" else "h", p)
            if "A" not in p:
                p += " A"
    elif hour12 == "false":
        if "h" in p:
            p = _H12.sub(lambda m: {"hh": "HH", "h": "H"}.get(m.group(), ""), p)
    if precision == "second":
        if "ss" not in p:
            p = p.replace("mm", "mm:ss", 1)
    elif precision == "hour":
        p = _HOUR_ONLY.sub("", p)
    return p


def date_time_function(kind: str) -> Callable[[Call], tuple[Any, list[MF2Error]]]:
    def handler(c: Call) -> tuple[Any, list[MF2Error]]:
        if c.operand is None or c.fallback:
            return None, [bad("bad-operand", "a date/time operand is required")]
        v = _temporal_operand(c.operand)
        if v is None:
            return None, [bad("bad-operand", "not a date/time")]
        v.kind = kind
        errs: list[MF2Error] = []

        def pick(name: str, *allowed: str) -> str:
            o = c.options.get(name)
            if o is None:
                return ""
            s = option_string(o) or ""
            if s in allowed:
                return s
            errs.append(bad("bad-option", name + "=" + s))
            return ""

        length_opt = "dateLength" if kind == "datetime" else "length"
        precision_opt = "timePrecision" if kind == "datetime" else "precision"
        if kind != "time":
            s = pick(length_opt, "long", "medium", "short")
            if s:
                v.length = s
            pick(
                "fields" if kind == "date" else "dateFields",
                "weekday",
                "day-weekday",
                "month-day",
                "month-day-weekday",
                "year-month-day",
                "year-month-day-weekday",
            )
        if kind != "date":
            s = pick(precision_opt, "hour", "minute", "second")
            if s:
                v.precision = s
            pick("timeZoneStyle", "long", "short")
        h = pick("hour12", "true", "false")
        if h:
            v.hour12 = h
        pick("timeZone", "input", "UTC")
        return v, errs

    return handler
