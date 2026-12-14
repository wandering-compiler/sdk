"""Translated sentences: the Python twin of sdk/go's ``lib/i18n``.

A handler's sentence is a **msgid** — the English source text, with
``{placeholder}`` tokens — and the language is the caller's: the request's
``w17-language`` metadata (its LAST non-empty value, the convention the gateway's
writers follow). ``t(ctx, msgid, params)`` resolves it, per message:

1. the catalog negotiated for the request's language: the exact tag, else the
   value read as an ``Accept-Language`` list in q order, each tag matched
   exactly and then by its base language (``cs-CZ`` → ``cs``);
2. the default language's catalog (``en``);
3. the msgid itself;

then substitutes ``{name}`` tokens from ``params`` in one pass (an unknown name
stays verbatim, a substituted value is never scanned again).

A catalog in the MessageFormat 2 translations mode (its header says
``X-W17-Translations: mf2``) is served from the file the w17 build compiles
next to it, ``<lang>.mf2.json`` (``register_dir`` finds it;
``register_compiled`` takes it directly): its entries are MessageFormat 2
messages, formatted (``w17_business.mf2``) in the language of the catalog that
answered, with ``params`` — or ``t_args``'s typed arguments: an int, a float, a
date/time, a ``Money`` — as their arguments. Once an MF2 catalog is
registered, a msgid no catalog translates formats as its compiled source
message, when the build compiled one.

Catalogs are gettext ``.po`` files, one per language, named after it
(``cs.po``; ``pt_BR.po`` serves ``pt-BR``). The runtime loads every ``*.po``
under ``<ENV_PREFIX>_I18N_DIR`` at boot (``register_dir``); with none, every
message renders as its msgid. Catalogs are process-global, like Go's.

Only singular ``msgid``/``msgstr`` entries are served: a ``#, fuzzy`` entry,
an obsolete ``#~`` one, an empty ``msgstr`` and the header are not; an entry
with a ``msgctxt`` is skipped and a plural entry serves its ``msgstr[0]`` (the
Go runtime has no context or plural forms either). Go additionally
canonicalises deprecated language codes (``iw`` → ``he``); this one compares
tags as written, case- and ``_``/``-``-insensitive.
"""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import warnings
from collections.abc import Mapping
from typing import Any, NamedTuple

from . import mf2

__all__ = [
    "LANGUAGE_METADATA_KEY",
    "DEFAULT_LANGUAGE",
    "t",
    "t_args",
    "locale_from_context",
    "register",
    "register_catalog",
    "register_compiled",
    "register_dir",
    "RegisterDirResult",
    "load_dir",
    "set_default_language",
    "default_language",
    "reset",
]

log = logging.getLogger("w17_business.i18n")

LANGUAGE_METADATA_KEY = "w17-language"
DEFAULT_LANGUAGE = "en"

# A language value longer than this is not tried as one tag, and only its first
# this-many bytes are read as an Accept-Language list (Go's maxLanguageValue).
_MAX_LANGUAGE_VALUE = 512

_lock = threading.RLock()
_catalogs: dict[str, dict[str, str]] = {}
# MF2 catalogs, compiled at build (<lang>.mf2.json), by normalised tag.
_compiled: dict[str, dict[str, Mapping[str, Any]]] = {}
# The msgids compiled as MF2 source messages, and whether an MF2 catalog was
# registered (a msgid no catalog translates then formats as MF2).
_sources: dict[str, Mapping[str, Any]] = {}
_mf2_mode = False
_default = DEFAULT_LANGUAGE
_default_set = False


def _normalize(tag: str) -> str:
    return tag.strip().replace("_", "-").lower()


# --- .po ----------------------------------------------------------------------

_ESCAPES = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "\\": "\\", "a": "\a", "b": "\b", "f": "\f", "v": "\v"}


def _unquote(s: str) -> str:
    """A ``"…"`` .po string with its C escapes resolved; raises ValueError."""
    s = s.strip()
    if len(s) < 2 or s[0] != '"' or s[-1] != '"':
        raise ValueError(f"not a quoted string: {s}")
    body = s[1:-1]
    out: list[str] = []
    i = 0
    while i < len(body):
        c = body[i]
        if c == "\\":
            if i + 1 >= len(body):
                raise ValueError(f"dangling escape: {s}")
            e = body[i + 1]
            if e not in _ESCAPES:
                raise ValueError(f"unknown escape \\{e}: {s}")
            out.append(_ESCAPES[e])
            i += 2
            continue
        if c == '"':
            raise ValueError(f"unescaped quote: {s}")
        out.append(c)
        i += 1
    return "".join(out)


_KEYWORD = re.compile(r'^(msgctxt|msgid_plural|msgid|msgstr(?:\[(\d+)\])?)\s+(".*)$')


def _parse_po(text: str) -> tuple[dict[str, str], list[str]]:
    """The served translations of a ``.po`` body (msgid → msgstr) and the
    problems met reading it, as ``line N: …``. What parses is kept."""
    entries: dict[str, str] = {}
    problems: list[str] = []

    cur: dict[str, Any] = {}
    field: str | None = None
    fuzzy = False

    def flush() -> None:
        nonlocal cur, field, fuzzy
        if "msgid" in cur:
            msgid = cur["msgid"]
            msgstr = cur.get("msgstr", cur.get("msgstr[0]", ""))
            if msgid != "" and not fuzzy and "msgctxt" not in cur and msgstr != "":
                entries.setdefault(msgid, msgstr)
        cur, field, fuzzy = {}, None, False

    for n, raw in enumerate(text.splitlines(), 1):
        line = raw.strip()
        if not line:
            flush()
            continue
        if line.startswith("#"):
            if field is not None and field.startswith("msgstr"):
                flush()  # a comment after a msgstr starts the next entry
            if line.startswith("#,") and any(f.strip() == "fuzzy" for f in line[2:].split(",")):
                fuzzy = True
            continue  # #~ obsolete, #: references, # translator comments
        if line.startswith('"'):
            if field is None:
                problems.append(f"line {n}: a string continues no keyword")
                continue
            try:
                cur[field] += _unquote(line)
            except ValueError as e:
                problems.append(f"line {n}: {e}")
            continue
        m = _KEYWORD.match(line)
        if not m:
            problems.append(f"line {n}: unknown line {line[:60]!r}")
            continue
        kw = m.group(1)
        if kw in ("msgctxt", "msgid") and field is not None and field.startswith("msgstr"):
            flush()
        elif kw == "msgid" and field == "msgid":
            problems.append(f"line {n}: msgid without a msgstr before it")
            cur = {}
        field = kw
        try:
            cur[kw] = _unquote(m.group(3))
        except ValueError as e:
            problems.append(f"line {n}: {e}")
            cur[kw] = ""
    flush()
    return entries, problems


# --- registration -------------------------------------------------------------


# The header of a catalog in the MF2 translations mode, whose msgstrs are
# MessageFormat 2 messages.
_MF2_HEADER = re.compile(r'^"X-W17-Translations:\s*mf2\\n"\s*$', re.MULTILINE | re.IGNORECASE)


def register_catalog(lang: str, po: str | bytes) -> list[str]:
    """Adds a ``.po`` body's translations under ``lang`` and returns the
    problems: syntax errors (what parses is still registered) and msgids
    already registered with a different translation (the first is kept).
    Registering a language twice merges the two. Empty ``lang`` is a no-op."""
    if not lang:
        return []
    if isinstance(po, bytes):
        po = po.decode("utf-8", "replace")
    if _MF2_HEADER.search(po):
        return [f"a MessageFormat 2 catalog (X-W17-Translations: mf2) is served from its compiled {lang}.mf2.json "
                "(register_compiled; register_dir finds it next to the .po)"]
    entries, problems = _parse_po(po)
    conflicts: list[str] = []
    with _lock:
        cat = _catalogs.setdefault(_normalize(lang), {})
        for msgid, s in entries.items():
            prev = cat.get(msgid)
            if prev is None:
                cat[msgid] = s
            elif prev != s:
                conflicts.append(msgid)
    if conflicts:
        problems.append(f"{len(conflicts)} message(s) already registered with a different translation; "
                        f"the first registration is kept: {sorted(conflicts)!r}")
    return problems


def register_compiled(lang: str, compiled: Mapping[str, Any]) -> list[str]:
    """Registers an MF2 catalog compiled at build (``<lang>.mf2.json``, which
    w17ctl writes next to its ``.po``: ``{"translations": {msgid: message},
    "source": {msgid: message}}``, each message the MessageFormat 2 data
    model) under ``lang`` and returns the problems. Registering a language
    twice merges the two, the first translation of a msgid winning (a
    different second one is reported). Empty ``lang`` is a no-op."""
    global _mf2_mode
    if not lang:
        return []
    conflicts: list[str] = []
    with _lock:
        _mf2_mode = True
        cat = _compiled.setdefault(_normalize(lang), {})
        for msgid, m in (compiled.get("translations") or {}).items():
            prev = cat.get(msgid)
            if prev is None:
                cat[msgid] = m
            elif prev != m:
                conflicts.append(msgid)
        for msgid, m in (compiled.get("source") or {}).items():
            _sources.setdefault(msgid, m)
    if conflicts:
        return [f"{len(conflicts)} message(s) already registered with a different translation; "
                f"the first registration is kept: {sorted(conflicts)!r}"]
    return []


def register(lang: str, po: str | bytes) -> None:
    """``register_catalog`` with the problems logged instead of returned."""
    for p in register_catalog(lang, po):
        log.warning("i18n: %s: %s", lang, p)


class RegisterDirResult(NamedTuple):
    """What ``register_dir`` registered: the languages, in walk order, and the
    problems found (each prefixed with its file). Unpacks as a tuple too."""

    languages: list[str]
    problems: list[str]


def register_dir(path: str) -> RegisterDirResult:
    """Registers every ``*.po`` under ``path`` (any depth), each under its
    base filename without ``.po`` (``i18n/pt_BR.po`` → ``pt_BR``) — an MF2
    catalog from its compiled sibling ``<lang>.mf2.json`` — and returns
    the languages registered and the problems found — a catalog that does not
    read, a problem ``register_catalog`` reports, a tree with no catalog at
    all. A problem with one file never stops the others: a boot serves what
    parses. The same function in every SDK (Go ``i18n.RegisterDir``,
    TypeScript ``registerDir``, Rust ``register_dir``)."""
    langs: list[str] = []
    problems: list[str] = []
    for root, dirs, files in os.walk(path):
        dirs.sort()
        for name in sorted(files):
            if not name.endswith(".po"):
                continue
            p = os.path.join(root, name)
            lang = name[: -len(".po")]
            try:
                with open(p, "rb") as f:
                    body = f.read()
            except OSError as e:
                problems.append(f"{p}: {e}")
                continue
            text = body.decode("utf-8", "replace")
            if _MF2_HEADER.search(text):
                cp = os.path.join(root, f"{lang}.mf2.json")
                try:
                    with open(cp, encoding="utf-8") as f:
                        compiled = json.load(f)
                    if not isinstance(compiled, dict):
                        raise ValueError("not a JSON object")
                except (OSError, ValueError) as e:
                    problems.append(f"{p}: a MessageFormat 2 catalog whose compiled {lang}.mf2.json does not read "
                                    f"({e}); regenerate — its msgids are used")
                    continue
                problems.extend(f"{cp}: {problem}" for problem in register_compiled(lang, compiled))
            else:
                problems.extend(f"{p}: {problem}" for problem in register_catalog(lang, text))
            langs.append(lang)
    if not langs:
        problems.append(f"i18n: no .po catalog under {path}; messages render untranslated")
    return RegisterDirResult(langs, problems)


def load_dir(path: str) -> list[str]:
    """Deprecated: ``register_dir(path)``, which returns the problems instead
    of logging them. Removed in 0.4."""
    warnings.warn("w17_business.i18n.load_dir is deprecated; use register_dir (removed in 0.4)",
                  DeprecationWarning, stacklevel=2)
    langs, problems = register_dir(path)
    for problem in problems:
        log.warning("i18n: %s", problem)
    return langs


def set_default_language(lang: str) -> None:
    """Overrides the default language (``en``): the one served when the
    request names none, and the second step of every lookup. Process-global;
    a second, different value wins and is logged."""
    global _default, _default_set
    if not lang:
        return
    with _lock:
        prev, was_set = _default, _default_set
        _default, _default_set = lang, True
    if was_set and _normalize(prev) != _normalize(lang):
        log.warning("i18n: default language set twice (%s, now %s); the last one wins for the whole process", prev, lang)


def default_language() -> str:
    with _lock:
        return _default


def reset() -> None:
    """Forgets every catalog and restores the default language (tests)."""
    global _catalogs, _compiled, _sources, _mf2_mode, _default, _default_set
    with _lock:
        _catalogs, _compiled, _sources, _mf2_mode = {}, {}, {}, False
        _default, _default_set = DEFAULT_LANGUAGE, False


# --- lookup -------------------------------------------------------------------


def locale_from_context(ctx: Any) -> str:
    """The request's language: the LAST non-empty ``w17-language`` value of
    the incoming metadata, else of the outgoing, else the default language."""
    for side in ("incoming", "outgoing"):
        md = getattr(ctx, side, None) if ctx is not None else None
        if md is None:
            continue
        vals = md.get_all(LANGUAGE_METADATA_KEY) if hasattr(md, "get_all") else tuple(md.get(LANGUAGE_METADATA_KEY, ()))
        for v in reversed(vals):
            if v.strip():
                return v
    return default_language()


def t(ctx: Any, msgid: str, params: Mapping[str, str] | None = None) -> str:
    """``msgid`` in the caller's language (``ctx``'s ``w17-language``), its
    ``{name}`` placeholders filled from ``params`` (an MF2 entry formatted
    with them as its arguments). An empty msgid is ``""``."""
    if not msgid:
        return ""
    r = _resolve(locale_from_context(ctx), msgid)
    if r.m is not None:
        return mf2.format(r.m, r.lang, dict(params or {}), bidi=mf2.bidi_for(r.lang))[0]
    return _substitute(r.msg, params)


def t_args(ctx: Any, msgid: str, args: Mapping[str, Any] | None = None) -> str:
    """``t`` with typed arguments (Go's ``i18n.TArgs``): in an MF2 catalog an
    int, a float, a ``decimal.Decimal``, a date/time or an MF2 value
    (``mf2.Money``, …) is formatted and selected on as what it is. In a
    gettext catalog each argument is substituted as its text."""
    if not msgid:
        return ""
    r = _resolve(locale_from_context(ctx), msgid)
    if r.m is not None:
        return mf2.format(r.m, r.lang, dict(args or {}), bidi=mf2.bidi_for(r.lang))[0]
    return _substitute(r.msg, {k: _arg_text(v) for k, v in (args or {}).items()})


def _arg_text(v: Any) -> str:
    """An argument as gettext substitutes it (Go's ``fmt.Sprint``): a value's
    own formatting, else its text."""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, float):
        return str(int(v)) if v.is_integer() and abs(v) < 1e21 else repr(v)
    if isinstance(v, (str, int)):
        return str(v)
    fmt = getattr(v, "format_string", None)
    if callable(fmt):
        s = fmt(default_language())
        return s if isinstance(s, str) else ""
    return str(v)


class _Resolved(NamedTuple):
    msg: str
    # The language the message is in: the catalog's, or the default language
    # for the msgid.
    lang: str
    # The MF2 message, when it formats as one.
    m: Mapping[str, Any] | None = None


def _resolve(lang: str, msgid: str) -> _Resolved:
    """The per-message chain: the negotiated catalog, the default language's,
    the msgid (go/lib/i18n lookup)."""
    with _lock:
        key = _negotiate(lang)
        if key is not None:
            r = _entry(key, msgid)
            if r is not None:
                return r
        r = _entry(_normalize(_default), msgid)
        if r is not None:
            return r
        src = _sources.get(msgid) if _mf2_mode else None
        return _Resolved(msgid, _default, src)


def _entry(key: str, msgid: str) -> _Resolved | None:
    m = _compiled.get(key, {}).get(msgid)
    if m is not None:
        return _Resolved(msgid, key, m)
    s = _catalogs.get(key, {}).get(msgid)
    return _Resolved(s, key) if s is not None else None


def _has_catalog(key: str) -> bool:
    return key in _catalogs or key in _compiled


def _negotiate(lang: str) -> str | None:
    """The key of the catalog a language value negotiates to."""
    if len(lang.encode()) <= _MAX_LANGUAGE_VALUE:
        k = _normalize(lang)
        if _has_catalog(k):
            return k
    for tag in _accept_language_tags(lang):
        k = _normalize(tag)
        if _has_catalog(k):
            return k
        k = _normalize(tag.replace("_", "-").split("-", 1)[0])
        if _has_catalog(k):
            return k
    return None


_TAG = re.compile(r"^[A-Za-z]{1,8}(?:[-_][A-Za-z0-9]{1,8})*$")
_Q = re.compile(r"^[qQ]\s*=\s*(\d+(?:\.\d*)?|\.\d+)$")


def _accept_language_tags(v: str) -> list[str]:
    """The tags of an Accept-Language list with q > 0, in q order (stable). A
    member that does not parse is skipped, not the whole list."""
    b = v.encode()
    if len(b) > _MAX_LANGUAGE_VALUE:
        b = b[:_MAX_LANGUAGE_VALUE]
        i = b.rfind(b",")
        if i > 0:
            b = b[:i]
        v = b.decode("utf-8", "ignore")
    members: list[tuple[str, float]] = []
    for m in v.split(","):
        m = m.strip()
        if not m:
            continue
        tag, _, rest = m.partition(";")
        tag = tag.strip()
        q = 1.0
        if rest:
            qm = _Q.match(rest.strip())
            if not qm:
                continue
            q = float(qm.group(1))
            if q > 1:
                continue
        if not _TAG.match(tag) or q <= 0:
            continue
        members.append((tag, q))
    members.sort(key=lambda x: -x[1])
    return [tag for tag, _ in members]


def _substitute(msg: str, params: Mapping[str, str] | None) -> str:
    if not params or "{" not in msg:
        return msg
    out: list[str] = []
    i, n = 0, len(msg)
    while i < n:
        if msg[i] == "{":
            end = msg.find("}", i + 1)
            if end >= 0:
                name = msg[i + 1 : end]
                if "{" not in name and name in params:
                    out.append(str(params[name]))
                    i = end + 1
                    continue
        out.append(msg[i])
        i += 1
    return "".join(out)
