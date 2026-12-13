"""CLDR plural rules (go/lib/mf2/plural.go, mirrored), from the release w17
pins."""

from __future__ import annotations

from functools import cache
from typing import Any

from ._data import load
from ._decimal import Decimal, frac_count, int_frac

__all__ = ["cldr_version", "plural_category"]


@cache
def _plurals() -> dict[str, Any]:
    raw = load("plurals.gen.json")
    # Keyed by lowercase tag: lookup lowercases (as the Go runtime does).
    return {
        "cldr": raw["cldr"],
        "cardinal": {k.lower(): v for k, v in raw["cardinal"].items()},
        "ordinal": {k.lower(): v for k, v in raw["ordinal"].items()},
    }


def cldr_version() -> str:
    return _plurals()["cldr"]


def _lookup(table: dict[str, list[Any]], locale: str) -> list[Any]:
    tag = locale.replace("_", "-").lower()
    while tag != "":
        r = table.get(tag)
        if r:
            return r
        i = tag.rfind("-")
        if i < 0:
            break
        tag = tag[:i]
    return []


def _to_int(s: str) -> int:
    t = s.lstrip("0")
    return int(t) if t else 0


def _operand(op: str, ip: str, fp: str) -> tuple[int, bool]:
    trimmed = fp.rstrip("0")
    if op == "n":
        return _to_int(ip), trimmed != ""
    if op == "i":
        return _to_int(ip), False
    if op == "v":
        return len(fp), False
    if op == "w":
        return len(trimmed), False
    if op == "f":
        return _to_int(fp), False
    if op == "t":
        return _to_int(trimmed), False
    return 0, False


def _match_relation(r: dict[str, Any], ip: str, fp: str) -> bool:
    val, frac = _operand(r["o"], ip, fp)
    if r.get("m"):
        val %= r["m"]
    inside = False
    if not frac:
        for lo, hi in r["r"]:
            if lo <= val <= hi:
                inside = True
                break
    return not inside if r.get("x") else inside


def plural_category(locale: str, ordinal: bool, d: Decimal) -> str:
    """The CLDR plural category of a number as formatted."""
    p = _plurals()
    rules = _lookup(p["ordinal"] if ordinal else p["cardinal"], locale)
    ip, fp = int_frac(d, frac_count(d))
    for rule in rules:
        for conj in rule["w"]:
            if all(_match_relation(rel, ip, fp) for rel in conj):
                return rule["c"]
    return "other"
