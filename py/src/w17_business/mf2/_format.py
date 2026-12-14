"""The formatter — go/lib/mf2/format.go, mirrored. It formats a message in its
compiled form (the specification's data model, as the w17 build writes it);
nothing is parsed here."""

from __future__ import annotations

import datetime as _dt
import decimal as _pydecimal
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from ._datetime import date_arg, date_time_function
from ._decimal import decimal_from_float, decimal_from_int, parse_decimal_loose
from ._functions import Call, Functions, number_function, offset_function, string_function
from ._money import currency_function, percent_function
from ._values import (
    FallbackValue,
    MF2Error,
    NumberValue,
    StringValue,
    bad,
    locale_direction,
    nfc,
    option_string,
)

__all__ = ["builtins", "format", "value_from_arg"]

# The bidi isolation characters (Unicode UAX #9), built from code points.
_LRI = chr(0x2066)
_RLI = chr(0x2067)
_FSI = chr(0x2068)
_PDI = chr(0x2069)
_REPLACEMENT = chr(0xFFFD)


def builtins() -> Functions:
    """The default function registry."""
    return {
        "string": string_function,
        "number": lambda c: number_function(c, False),
        "integer": lambda c: number_function(c, True),
        "offset": offset_function,
        # Draft in the specification; formatted with w17's format table.
        "percent": percent_function,
        "currency": currency_function,
        "date": date_time_function("date"),
        "time": date_time_function("time"),
        "datetime": date_time_function("datetime"),
    }


def value_from_arg(a: Any) -> Any:
    """An argument as a value: a str, an int, a float (its shortest decimal, as
    Go reads a float64), a decimal.Decimal, a bool, a date/time or an MF2 value
    (Money, …). Anything else is U+FFFD, as in Go."""
    if isinstance(a, bool):
        return StringValue("true" if a else "false")
    if isinstance(a, str):
        return StringValue(a)
    if isinstance(a, int):
        return NumberValue(decimal_from_int(a))
    if isinstance(a, float):
        return NumberValue(decimal_from_float(a))
    if isinstance(a, _pydecimal.Decimal):
        d = parse_decimal_loose(str(a)) if a.is_finite() else None
        return NumberValue(d) if d is not None else StringValue(_REPLACEMENT)
    if isinstance(a, (_dt.date, _dt.time)):
        return date_arg(a)
    if callable(getattr(a, "format_string", None)) and callable(getattr(a, "direction", None)):
        return a
    return StringValue(_REPLACEMENT)


@dataclass(slots=True)
class _Resolved:
    v: Any
    fb: bool
    dir: str
    source: str


def _escape_literal(s: str) -> str:
    return s.replace("\\", "\\\\").replace("|", "\\|")


def _expression_source(e: Mapping[str, Any]) -> str:
    arg = e.get("arg")
    if arg is not None and arg.get("type") == "variable":
        return "$" + arg.get("name", "")
    if arg is not None and arg.get("type") == "literal":
        return "|" + _escape_literal(arg.get("value") or "") + "|"
    fn = e.get("function")
    if fn:
        return ":" + fn["name"]
    return _REPLACEMENT


def _options(e: Mapping[str, Any] | None) -> list[tuple[str, Mapping[str, Any]]]:
    return list(((e or {}).get("options") or {}).items())


class _Formatter:
    def __init__(self, m: Mapping[str, Any], locale: str, args: Mapping[str, Any], functions: Functions,
                 bidi: str) -> None:
        self.m = m
        self.locale = locale
        self.functions = functions
        self.bidi = bidi
        self.errs: list[MF2Error] = []
        self.args = {nfc(k): v for k, v in args.items()}
        self.decl: dict[str, tuple[bool, Mapping[str, Any]]] = {}
        self.cache: dict[str, _Resolved] = {}
        self.visiting: set[str] = set()
        for d in m.get("declarations") or []:
            self.decl[d["name"]] = (d["type"] == "local", d["value"])

    def run(self) -> str:
        for d in self.m.get("declarations") or []:
            self.variable(d["name"])
        pattern = self.select_pattern() if self.m.get("type") == "select" else self.m.get("pattern") or []
        return self.format_pattern(pattern)

    def emit(self, e: MF2Error | None) -> None:
        if e is not None:
            self.errs.append(e)

    def variable(self, name: str) -> _Resolved:
        cached = self.cache.get(name)
        if cached is not None:
            return cached
        d = self.decl.get(name)
        if d is not None and name not in self.visiting:
            local, value = d
            self.visiting.add(name)
            r = self.expression(value, not local)
            self.visiting.discard(name)
            if r.fb:
                r = _Resolved(FallbackValue("$" + name), True, "", "$" + name)
        else:
            r = self.argument(name)
        self.cache[name] = r
        return r

    def argument(self, name: str) -> _Resolved:
        if name not in self.args:
            self.emit(bad("unresolved-variable", "$" + name))
            return _Resolved(FallbackValue("$" + name), True, "", "$" + name)
        return _Resolved(value_from_arg(self.args[name]), False, "", "$" + name)

    def expression(self, e: Mapping[str, Any], input: bool) -> _Resolved:
        source = _expression_source(e)
        operand: _Resolved | None = None
        arg = e.get("arg")
        if arg is not None:
            if arg.get("type") == "literal":
                operand = _Resolved(StringValue(arg.get("value") or ""), False, "", source)
            elif input:
                operand = self.argument(arg.get("name") or "")
            else:
                operand = self.variable(arg.get("name") or "")
        fn = e.get("function")
        if not fn:
            if operand is None:  # neither an operand nor a function: not a valid message
                return _Resolved(FallbackValue(source), True, "", source)
            return operand
        opts, literal, dir0, locale = self.options(_options(fn), False)
        handler = self.functions.get(fn["name"])
        if handler is None:
            self.emit(bad("unknown-function", ":" + fn["name"]))
            return _Resolved(FallbackValue(source), True, "", source)
        c = Call(locale=locale, options=opts, literal_option=literal)
        if operand is not None:
            c.operand = operand.v
            c.fallback = operand.fb
        v, errs = handler(c)
        for err in errs:
            self.emit(err)
        if v is None:
            return _Resolved(FallbackValue(source), True, "", source)
        dir = dir0
        if dir == "" and operand is not None and not operand.fb:
            dir = operand.dir
        return _Resolved(v, False, dir, source)

    def options(self, opts: list[tuple[str, Mapping[str, Any]]], markup: bool
                ) -> tuple[dict[str, Any], set[str], str, str]:
        out: dict[str, Any] = {}
        literal: set[str] = set()
        dir = ""
        locale = self.locale
        for name, o in opts:
            if o.get("type") == "variable":
                r = self.variable(o.get("name") or "")
                if r.fb:
                    continue
                v = r.v
            else:
                v = StringValue(o.get("value") or "")
                literal.add(name)
            if name == "u:dir":
                s = option_string(v) or ""
                if markup:
                    self.emit(bad("bad-option", "u:dir on markup"))
                    continue
                if s in ("ltr", "rtl", "auto", "inherit"):
                    dir = s
                else:
                    self.emit(bad("bad-option", "u:dir=" + s))
                continue
            if name == "u:id":
                if option_string(v) is None:
                    self.emit(bad("bad-option", "u:id"))
                continue
            if name == "u:locale":
                s2 = option_string(v)
                if s2:
                    locale = s2
                else:
                    self.emit(bad("bad-option", "u:locale"))
                continue
            out[name] = v
        return out, literal, dir, locale

    def select_pattern(self) -> list[Any]:
        m = self.m
        res: list[Any] = []
        for sel in m.get("selectors") or []:
            name = sel.get("name") or ""
            r = self.variable(name)
            if r.fb or getattr(r.v, "match", None) is None:
                self.emit(bad("bad-selector", "$" + name))
                res.append(None)
                continue
            se = getattr(r.v, "select_error", None)
            if se is not None and se() is not None:
                self.emit(bad("bad-selector", "$" + name))
                res.append(None)
                continue
            res.append(r.v)
        bad_keys: set[str] = set()

        def match(i: int, key: str) -> bool:
            v = res[i] if i < len(res) else None
            if v is None or getattr(v, "match", None) is None:
                return False
            r = v.match(self.locale, key)
            if isinstance(r, MF2Error):
                d = r.detail or ""
                if d not in bad_keys:
                    bad_keys.add(d)
                    self.emit(r)
                return False
            return r

        def key_value(k: Mapping[str, Any]) -> str:
            return nfc(k.get("value") or "")

        def selectors_match(keys: list[Mapping[str, Any]]) -> bool:
            return all(k.get("type") == "*" or match(i, key_value(k)) for i, k in enumerate(keys))

        def selectors_compare(k1: list[Mapping[str, Any]], k2: list[Mapping[str, Any]]) -> bool:
            for i in range(min(len(k1), len(k2))):
                a, b = k1[i], k2[i]
                a_star, b_star = a.get("type") == "*", b.get("type") == "*"
                if a_star and not b_star:
                    return False
                if not a_star and b_star:
                    return True
                if a_star and b_star:
                    continue
                na, nb = key_value(a), key_value(b)
                if na == nb:
                    continue
                v = res[i] if i < len(res) else None
                bt = getattr(v, "better_than", None)
                return bool(bt(self.locale, na, nb)) if bt is not None else False
            return False

        best: Mapping[str, Any] | None = None
        for variant in m.get("variants") or []:
            if not selectors_match(variant["keys"]):
                continue
            if best is None or selectors_compare(variant["keys"], best["keys"]):
                best = variant
        return best["value"] if best is not None else [_REPLACEMENT]

    def format_pattern(self, p: list[Any]) -> str:
        out: list[str] = []
        msg_dir = locale_direction(self.locale)
        for part in p:
            if isinstance(part, str):
                out.append(part)
                continue
            if part.get("type") == "markup":
                self.options(_options(part), True)
                continue
            r = self.expression(part, False)
            fb = r.fb
            if fb:
                s = "{" + r.source + "}"
            else:
                f = r.v.format_string(self.locale)
                if isinstance(f, MF2Error):
                    self.emit(f)
                    s = "{" + r.source + "}"
                    fb = True
                else:
                    s = f
            if self.bidi == "none":
                out.append(s)
                continue
            dir = "unknown"
            if r.dir == "ltr":
                dir = "ltr"
            elif r.dir == "rtl":
                dir = "rtl"
            elif r.dir != "auto" and not fb:
                dir = r.v.direction(self.locale)
            isolate = r.dir not in ("", "inherit")
            if dir == "ltr" and msg_dir == "ltr" and not isolate:
                out.append(s)
            elif dir == "ltr":
                out.append(_LRI + s + _PDI)
            elif dir == "rtl":
                out.append(_RLI + s + _PDI)
            else:
                out.append(_FSI + s + _PDI)
        return "".join(out)


def format(
    message: Mapping[str, Any],
    locale: str,
    args: Mapping[str, Any] | None = None,
    bidi: str = "default",
    functions: Functions | None = None,
) -> tuple[str, list[MF2Error]]:
    """Formats a compiled message (the MessageFormat 2 data model, as JSON
    objects). Resolution errors are returned with the text, which then
    carries fallbacks in their place. ``bidi`` is "default" (isolate each
    placeholder as the specification's default strategy does) or "none"."""
    f = _Formatter(message, locale, args or {}, functions if functions is not None else builtins(), bidi)
    text = f.run()
    return text, f.errs



_RTL_SCRIPTS = frozenset({"arab", "hebr", "nkoo", "syrc", "thaa"})


def bidi_for(locale: str) -> str:
    """The isolation a translation in ``locale`` needs: "default" (the
    specification's Default Bidi Strategy) for a right-to-left language
    (locale_direction) or script, where a placeholder's value can reorder the
    text around it; "none" for a left-to-right one, where the isolating
    controls (U+2066–U+2069) are only invisible characters in a message a
    client may compare, log or show as is."""
    if locale_direction(locale) == "rtl":
        return "default"
    parts = locale.replace("_", "-").lower().split("-")[1:]
    return "default" if any(p in _RTL_SCRIPTS for p in parts) else "none"
