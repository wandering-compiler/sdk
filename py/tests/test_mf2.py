"""The Python MessageFormat 2 runtime against the Go runtime: testdata/mf2/
vectors.json is written by go/lib/mf2 (MF2_UPDATE_VECTORS=1 go test
./lib/mf2/) — every formatting case of the Unicode conformance suite plus
w17's own, with the text and the error types the Go runtime produced. This
runtime must produce the same bytes and the same errors (as the TypeScript one
does, ts/mf2/test/vectors.test.ts, whose suite functions this mirrors)."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import replace
from pathlib import Path

import pytest

from w17_business import mf2
from w17_business.mf2 import (
    Call,
    Decimal,
    Money,
    NumberValue,
    StringValue,
    bad,
    digit_option,
    int_frac,
    is_zero,
    option_string,
    parse_decimal,
    round_at,
    strip_trailing_zeros,
    with_fraction,
)

REPO = Path(__file__).resolve().parents[2]
VECTORS = json.loads((REPO / "testdata" / "mf2" / "vectors.json").read_text(encoding="utf-8"))


class TestValue:
    """The specification's test functions (test/README.md), as in the Go test."""

    __test__ = False  # not a pytest class

    def __init__(self, can_format: bool, can_select: bool) -> None:
        self.input = Decimal(False, "0", 0)
        self.decimal_places = 0
        self.fails_format = False
        self.fails_select = False
        self.can_format = can_format
        self.can_select = can_select

    def format_string(self, locale):
        if not self.can_format or self.fails_format:
            return bad("bad-option", "test:function fails to format")
        r = replace(self.input, neg=False)
        neg = self.input.neg and not is_zero(self.input)
        s = int_frac(round_at(r, 0, 1, "trunc"), 0)[0]
        if self.decimal_places == 1:
            one = with_fraction(round_at(r, -1, 1, "trunc"), 1)
            s += "." + int_frac(one, 1)[1]
        return "-" + s if neg else s

    def direction(self, locale):
        return "ltr"

    def option_string(self):
        ip, fp = int_frac(self.input, -self.input.exp if self.input.exp < 0 else 0)
        return ("-" if self.input.neg and not is_zero(self.input) else "") + ip + ("." + fp if fp else "")

    def select_error(self):
        return bad("bad-selector") if not self.can_select or self.fails_select else None

    def match(self, locale, key):
        one = strip_trailing_zeros(self.input)
        if one.neg or one.digits != "1" or one.exp != 0:
            return False
        return key in ("1.0", "1") if self.decimal_places == 1 else key == "1"

    def better_than(self, locale, k1, k2):
        return k1 == "1.0"


def _test_function(can_format: bool, can_select: bool):
    def handler(c: Call):
        out = TestValue(can_format, can_select)
        op = c.operand
        if isinstance(op, TestValue):
            if not c.fallback:
                out.input = op.input
                out.decimal_places = op.decimal_places
                out.fails_format = op.fails_format
                out.fails_select = op.fails_select
        elif isinstance(op, NumberValue):
            out.input = op.value
        elif isinstance(op, StringValue):
            d = parse_decimal(op.s)
            if d is None or c.fallback:
                return None, [bad("bad-operand", op.s)]
            out.input = d
        else:
            return None, [bad("bad-operand")]
        if op is None or c.fallback:
            return None, [bad("bad-operand")]
        dp = c.options.get("decimalPlaces")
        if dp is not None:
            n = digit_option(dp)
            if n is None or n > 1:
                return None, [bad("bad-option", "decimalPlaces")]
            out.decimal_places = n
        fails = c.options.get("fails")
        if fails is not None:
            f = option_string(fails)
            if f == "always":
                out.fails_format = out.fails_select = True
            elif f == "format":
                out.fails_format = True
            elif f == "select":
                out.fails_select = True
            elif f != "never":
                return out, [bad("bad-option", "fails")]
        return out, []

    return handler


def _suite_functions():
    fs = mf2.builtins()
    fs["test:function"] = _test_function(True, True)
    fs["test:select"] = _test_function(False, True)
    fs["test:format"] = _test_function(True, False)
    return fs


def _arg(value):
    if isinstance(value, dict):
        m = value["money"]
        return Money(m["units"], m["scale"], m["currency"])
    return value


def test_vectors_are_all_there():
    assert len(VECTORS) > 300  # every case below runs; this guards an empty or truncated file


@pytest.mark.parametrize("v", VECTORS, ids=[f"{i}:{v['src']!r} {v['locale']}" for i, v in enumerate(VECTORS)])
def test_go_vectors(v):
    args = {a["name"]: _arg(a["value"]) for a in v.get("args") or []}
    text, errors = mf2.format(v["message"], v["locale"], args, bidi=v["bidi"], functions=_suite_functions())
    assert text == v["exp"]
    assert sorted(e.type for e in errors) == v["errors"]


def _msg(*pattern):
    return {"type": "message", "declarations": [], "pattern": list(pattern)}


def _var(name, fn=None, **options):
    e = {"type": "expression", "arg": {"type": "variable", "name": name}}
    if fn:
        e["function"] = {"type": "function", "name": fn,
                         "options": {k: {"type": "literal", "value": o} for k, o in options.items()}}
    return e


def test_float_enters_as_go_spells_it():
    # strconv.FormatFloat(f, 'g', -1, 64), then the exact decimal.
    assert mf2.decimal_from_float(4.0) == Decimal(False, "4", 0)
    assert mf2.decimal_from_float(100000.0) == Decimal(False, "100000", 0)
    assert mf2.decimal_from_float(1e6) == Decimal(False, "1", 6)
    assert mf2.decimal_from_float(123456789.0) == Decimal(False, "123456789", 0)
    assert mf2.decimal_from_float(0.1) == Decimal(False, "1", -1)
    assert mf2.decimal_from_float(1e-7) == Decimal(False, "1", -7)
    assert mf2.decimal_from_float(-0.0) == Decimal(True, "0", 0)
    assert mf2.decimal_from_float(1234.5) == Decimal(False, "12345", -1)
    assert mf2.decimal_from_float(float("nan")) == Decimal(False, "0", 0)


def test_python_arguments():
    m = _msg(_var("x"))
    assert mf2.format(m, "cs", {"x": 1234567}, bidi="none") == ("1 234 567", [])
    assert mf2.format(m, "cs", {"x": 10**30}, bidi="none")[0] == "1 000 000 000 000 000 000 000 000 000 000"
    assert mf2.format(m, "cs", {"x": True}, bidi="none") == ("true", [])
    assert mf2.format(m, "en", {"x": object()}, bidi="none") == ("\ufffd", [])
    assert mf2.format(m, "cs", {"x": Money("123456", 2, "CZK")}, bidi="none") == ("1 234,56 Kč", [])
    d = _msg(_var("d", "date"))
    assert mf2.format(d, "cs", {"d": dt.date(2026, 2, 3)}, bidi="none") == ("03.02.2026", [])
    zoned = dt.datetime(2026, 2, 3, 0, 30, tzinfo=dt.timezone(dt.timedelta(hours=2)))
    assert mf2.format(_msg(_var("d", "datetime")), "cs", {"d": zoned}, bidi="none") == ("02.02.2026 22:30", [])


def test_bidi_isolates_are_code_points():
    text, errors = mf2.format(_msg("a ", _var("x")), "en", {"x": "b"})
    assert (text, errors) == ("a \u2068b\u2069", [])
