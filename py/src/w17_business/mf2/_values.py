"""Resolved values — go/lib/mf2/values.go, mirrored.

A value is any object with ``format_string(locale) -> str | MF2Error`` and
``direction(locale) -> "ltr" | "rtl" | "unknown"``. It may also have
``option_string() -> str | None`` (how it reads as an option value) and, to be
selected on, ``select_error() -> MF2Error | None``,
``match(locale, key) -> bool | MF2Error`` and
``better_than(locale, k1, k2) -> bool``."""

from __future__ import annotations

import unicodedata
from dataclasses import dataclass, field, replace
from typing import Any, Literal, Protocol, runtime_checkable

from ._decimal import (
    Decimal,
    int_frac,
    is_integer,
    is_number_literal,
    strip_trailing_zeros,
    to_plain_string,
)
from ._numfmt import NumberOptions, format_number, round_number
from ._plural import plural_category

ErrorType = Literal[
    "syntax-error",
    "variant-key-mismatch",
    "missing-fallback-variant",
    "missing-selector-annotation",
    "duplicate-declaration",
    "duplicate-option-name",
    "duplicate-variant",
    "unresolved-variable",
    "unknown-function",
    "bad-operand",
    "bad-option",
    "bad-selector",
    "bad-variant-key",
]

Direction = Literal["ltr", "rtl", "unknown"]


@dataclass(frozen=True, slots=True)
class MF2Error:
    """A resolution error: its specification type and a detail."""

    type: str
    detail: str | None = None


def bad(type: str, detail: str | None = None) -> MF2Error:
    return MF2Error(type, detail)


def is_error(x: object) -> bool:
    return isinstance(x, MF2Error)


@runtime_checkable
class Value(Protocol):
    def format_string(self, locale: str) -> str | MF2Error: ...
    def direction(self, locale: str) -> str: ...


def nfc(s: str) -> str:
    return unicodedata.normalize("NFC", s)


class StringValue:
    __slots__ = ("s", "selector", "unresolved")

    def __init__(self, s: str, selector: bool = False, unresolved: str = "") -> None:
        self.s = s
        self.selector = selector
        self.unresolved = unresolved

    def format_string(self, locale: str = "") -> str:
        return "{" + self.unresolved + "}" if self.unresolved != "" else self.s

    def direction(self, locale: str = "") -> str:
        return "unknown"

    def option_string(self) -> str | None:
        return self.s if self.unresolved == "" else None

    def select_error(self) -> MF2Error | None:
        return None if self.selector else bad("bad-selector")

    def match(self, locale: str, key: str) -> bool:
        if self.unresolved != "":
            return False
        return nfc(self.s) == key

    def better_than(self, locale: str, k1: str, k2: str) -> bool:
        return False


@dataclass(slots=True)
class NumberValue:
    value: Decimal
    opts: NumberOptions = field(default_factory=NumberOptions)
    integer: bool = False
    annotated: bool = False
    select_set: bool = False
    select_bad: bool = False

    def clone(self) -> NumberValue:
        # Always a plain NumberValue, as in Go and TypeScript (a percent
        # operand is a number to the next function).
        return NumberValue(
            self.value, replace(self.opts), self.integer, self.annotated, self.select_set, self.select_bad
        )

    def rounded(self) -> Decimal:
        return round_number(self.value, self.opts)

    def format_string(self, locale: str) -> str | MF2Error:
        return format_number(locale, self.rounded(), self.opts, self.value.neg)

    def direction(self, locale: str) -> str:
        return locale_direction(locale)

    def option_string(self) -> str | None:
        return to_plain_string(self.value)

    def select_error(self) -> MF2Error | None:
        return bad("bad-selector") if not self.annotated or self.select_bad else None

    def exact_key(self) -> str:
        r = self.rounded()
        o = self.opts
        if (
            is_integer(r)
            and o.minimumFractionDigits < 0
            and o.minimumIntegerDigits < 0
            and o.minimumSignificantDigits < 0
            and o.maximumSignificantDigits < 0
        ):
            r = strip_trailing_zeros(r)
            ip = int_frac(r, 0)[0]
            return "-" + ip if r.neg and ip != "0" else ip
        return to_plain_string(r)

    def match(self, locale: str, key: str) -> bool | MF2Error:
        if is_number_literal(key):
            return key == self.exact_key()
        if key in ("zero", "one", "two", "few", "many", "other"):
            if self.opts.select == "exact":
                return False
            a = replace(self.rounded(), neg=False)
            return plural_category(locale, self.opts.select == "ordinal", a) == key
        return bad("bad-variant-key", key)

    def better_than(self, locale: str, k1: str, k2: str) -> bool:
        return is_number_literal(k1) and not is_number_literal(k2)


class FallbackValue:
    """A value that failed to resolve."""

    __slots__ = ("source",)

    def __init__(self, source: str) -> None:
        self.source = source

    def format_string(self, locale: str = "") -> str:
        return "{" + self.source + "}"

    def direction(self, locale: str = "") -> str:
        return "unknown"


_RTL_LANGUAGES = frozenset(
    ["ar", "arc", "ckb", "dv", "fa", "he", "iw", "ks", "lrc", "mzn", "nqo", "ps", "sd", "syr", "ug", "ur", "yi"]
)


def locale_direction(locale: str) -> str:
    lang = locale.replace("_", "-").split("-", 1)[0].lower()
    if lang in ("", "und"):
        return "unknown"
    return "rtl" if lang in _RTL_LANGUAGES else "ltr"


def option_string(v: Any) -> str | None:
    f = getattr(v, "option_string", None)
    return f() if f is not None else None
