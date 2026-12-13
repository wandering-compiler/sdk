""":percent, :currency and MONEY values — go/lib/mf2/money.go, mirrored."""

from __future__ import annotations

import re
from dataclasses import dataclass, field, replace
from typing import Any

from ._decimal import ZERO, Decimal, is_zero, parse_decimal_loose, round_at, with_fraction
from ._functions import ENUM_OPTIONS, Call, digit_option, number_function, numeric_operand
from ._numfmt import NumberOptions, format_number, round_number
from ._values import MF2Error, NumberValue, bad, locale_direction, option_string
from ._w17format import lookup_currency, normalize_currency_code, resolve_formats, space_word_symbol

_SHAPE = re.compile(r"\{value\}|\{symbol\}")


def _replace_shape(shape: str, value: str, symbol: str) -> str:
    return _SHAPE.sub(lambda m: value if m.group() == "{value}" else symbol, shape)


class Money:
    """A w17 MONEY value: minor units at a scale, in a currency."""

    __slots__ = ("units", "scale", "currency")

    def __init__(self, units: str | int, scale: int, currency: str) -> None:
        self.units = str(units)
        self.scale = scale
        self.currency = currency

    def __repr__(self) -> str:
        return f"Money({self.units!r}, {self.scale!r}, {self.currency!r})"

    def decimal(self) -> Decimal | None:
        d = parse_decimal_loose(self.units)
        return replace(d, exp=d.exp - self.scale) if d is not None else None

    def format_string(self, locale: str) -> str:
        """The MONEY preset (i18n.FormatMoney)."""
        d = self.decimal()
        if d is None:
            return self.units
        f = resolve_formats(locale)
        scale = max(0, self.scale)

        def plain(r: Decimal) -> str:
            return format_number(locale, r, NumberOptions(signDisplay="never"), False)

        code = normalize_currency_code(self.currency)
        if code == "":
            r = with_fraction(round_at(d, -scale, 1, "halfExpand"), scale)
            return ("-" if r.neg and not is_zero(r) else "") + plain(replace(r, neg=False))
        places = scale
        symbol = code
        cur = lookup_currency(code)
        if cur is not None:
            places = cur["decimals"]
            if cur.get("symbol"):
                symbol = cur["symbol"]
        own = (f.get("currency_symbols") or {}).get(code)
        if own:
            symbol = own
        r = with_fraction(round_at(d, -places, 1, "halfExpand"), places)
        neg = r.neg and not is_zero(r)
        out = _replace_shape(
            space_word_symbol(f.get("currency_format") or "{value} {symbol}", symbol),
            plain(replace(r, neg=False)),
            symbol,
        )
        return "-" + out if neg else out

    def direction(self, locale: str) -> str:
        return locale_direction(locale)

    def option_string(self) -> str | None:
        d = self.decimal()
        if d is None:
            return None
        return NumberValue(d).option_string()


def _sign_for(display: str, neg: bool, zero: bool) -> str:
    if display == "always":
        return "-" if neg else "+"
    if display == "exceptZero":
        return "" if zero else "-" if neg else "+"
    if display == "never":
        return ""
    return "-" if neg and not zero else ""


@dataclass(slots=True)
class CurrencyValue:
    value: Decimal
    currency: str
    opts: NumberOptions = field(default_factory=NumberOptions)
    display: str = "symbol"
    fraction: int = -1

    def format_string(self, locale: str) -> str:
        f = resolve_formats(locale)
        code = normalize_currency_code(self.currency)
        places = 2
        symbol = code
        cur = lookup_currency(code)
        if cur is not None:
            places = cur["decimals"]
            if cur.get("symbol"):
                symbol = cur["symbol"]
        own = (f.get("currency_symbols") or {}).get(code)
        if own:
            symbol = own
        if self.display in ("code", "name"):
            symbol = code
        if self.fraction >= 0:
            places = self.fraction
        o = replace(
            self.opts,
            minimumFractionDigits=places,
            maximumFractionDigits=places,
            minimumSignificantDigits=-1,
            maximumSignificantDigits=-1,
        )
        r = round_number(self.value, o)
        num = format_number(
            locale,
            replace(r, neg=False),
            NumberOptions(useGrouping=o.useGrouping, minimumIntegerDigits=o.minimumIntegerDigits, signDisplay="never"),
            False,
        )
        out = _replace_shape(space_word_symbol(f.get("currency_format") or "{value} {symbol}", symbol), num, symbol)
        return _sign_for(o.signDisplay, self.value.neg, is_zero(r)) + out

    def direction(self, locale: str) -> str:
        return locale_direction(locale)

    def option_string(self) -> str | None:
        return NumberValue(self.value).option_string()


class PercentValue(NumberValue):
    __slots__ = ()

    def format_string(self, locale: str) -> str | MF2Error:
        num = super().format_string(locale)
        shape = resolve_formats(locale).get("percent_format")
        return shape.replace("{value}", num) if shape and isinstance(num, str) else num


def currency_function(c: Call) -> tuple[Any, list[MF2Error]]:
    if c.operand is None or c.fallback:
        return None, [bad("bad-operand", "a numeric operand is required")]
    out = CurrencyValue(ZERO, "")
    op = c.operand
    if isinstance(op, Money):
        d = op.decimal()
        if d is None:
            return None, [bad("bad-operand", "money amount")]
        out.value = d
        out.currency = op.currency
    elif isinstance(op, CurrencyValue):
        out = CurrencyValue(op.value, op.currency, replace(op.opts), op.display, op.fraction)
    else:
        nv = numeric_operand(c)
        if not isinstance(nv, NumberValue):
            return None, [nv]
        out.value = nv.value
        out.opts = nv.opts
    errs: list[MF2Error] = []
    cur = c.options.get("currency")
    if cur is not None:
        s = option_string(cur) or ""
        code = normalize_currency_code(s)
        if code != "":
            out.currency = code
        else:
            errs.append(bad("bad-option", "currency=" + s))
    if out.currency == "":
        return None, [*errs, bad("bad-operand", ":currency needs a currency")]
    disp = c.options.get("currencyDisplay")
    if disp is not None:
        s = option_string(disp) or ""
        if s in ("symbol", "narrowSymbol"):
            out.display = "symbol"
        elif s in ("code", "name"):
            out.display = s
        else:
            errs.append(bad("bad-option", "currencyDisplay=" + s))
    fd = c.options.get("fractionDigits")
    if fd is not None:
        if option_string(fd) == "auto":
            out.fraction = -1
        else:
            n = digit_option(fd)
            if n is not None:
                out.fraction = n
            else:
                errs.append(bad("bad-option", "fractionDigits"))
    for name in ("signDisplay", "useGrouping", "roundingMode"):
        v = c.options.get(name)
        if v is None:
            continue
        s = option_string(v) or ""
        if s not in ENUM_OPTIONS.get(name, []):
            errs.append(bad("bad-option", name + "=" + s))
            continue
        setattr(out.opts, name, s)
    return out, errs


def percent_function(c: Call) -> tuple[Any, list[MF2Error]]:
    if isinstance(c.operand, PercentValue) and not c.fallback:
        base = c.operand.clone()
        base.value = replace(base.value, exp=base.value.exp - 2)
    else:
        nv = numeric_operand(c)
        if not isinstance(nv, NumberValue):
            return None, [nv]
        base = nv
    if base.opts.maximumFractionDigits < 0 and base.opts.maximumSignificantDigits < 0:
        base.opts.maximumFractionDigits = 0
    v, errs = number_function(replace(c, operand=base), False)
    if not isinstance(v, NumberValue):
        return None, errs
    value = _normalize_exp(replace(v.value, exp=v.value.exp + 2))
    return PercentValue(value, v.opts, v.integer, v.annotated, v.select_set, v.select_bad), errs


def _normalize_exp(d: Decimal) -> Decimal:
    t = d.digits.lstrip("0")
    if t == "":
        return Decimal(d.neg, "0", 0)
    if d.exp > 0:
        return Decimal(d.neg, t + "0" * d.exp, 0)
    return replace(d, digits=t)
