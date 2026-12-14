"""The Unicode MessageFormat 2 runtime of w17's Python SDK.

It formats messages the w17 build compiled (the specification's data model as
JSON objects; no parser ships here) with the CLDR plural rules w17 pins,
byte-identical to the Go runtime (go/lib/mf2) and the TypeScript one
(@w17/mf2): all are held to one set of vectors (testdata/mf2/vectors.json).

    text, errors = mf2.format(message, "cs", {"count": 3})
"""

from ._datetime import DateTimeValue
from ._decimal import (
    Decimal,
    add_int,
    decimal_from_float,
    decimal_from_int,
    frac_count,
    int_frac,
    is_integer,
    is_number_literal,
    is_zero,
    magnitude,
    parse_decimal,
    parse_decimal_loose,
    round_at,
    strip_trailing_zeros,
    to_plain_string,
    with_fraction,
)
from ._format import bidi_for, builtins, format, value_from_arg
from ._functions import Call, Functions, Handler, digit_option
from ._money import CurrencyValue, Money, PercentValue
from ._numfmt import NumberOptions
from ._plural import cldr_version, plural_category
from ._values import (
    Direction,
    ErrorType,
    FallbackValue,
    MF2Error,
    NumberValue,
    StringValue,
    Value,
    bad,
    is_error,
    option_string,
)

__all__ = [
    "Call",
    "CurrencyValue",
    "DateTimeValue",
    "Decimal",
    "Direction",
    "ErrorType",
    "FallbackValue",
    "Functions",
    "Handler",
    "MF2Error",
    "Money",
    "NumberOptions",
    "NumberValue",
    "PercentValue",
    "StringValue",
    "Value",
    "add_int",
    "bad",
    "bidi_for",
    "builtins",
    "cldr_version",
    "decimal_from_float",
    "decimal_from_int",
    "digit_option",
    "format",
    "frac_count",
    "int_frac",
    "is_error",
    "is_integer",
    "is_number_literal",
    "is_zero",
    "magnitude",
    "option_string",
    "parse_decimal",
    "parse_decimal_loose",
    "plural_category",
    "round_at",
    "strip_trailing_zeros",
    "to_plain_string",
    "value_from_arg",
    "with_fraction",
]
