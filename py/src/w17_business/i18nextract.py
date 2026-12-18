"""The sentences a project's Python handlers raise, as a translation catalog.

``python -m w17_business extract --root DIR [PATH…]`` reads the ``.py`` files
under each PATH (default: ``--root``), finds the msgid of every

- ``user_error(code, detail_code, MSGID, …)`` / ``msgid=``,
- ``for_user(code, detail_code, MSGID, …)`` / ``message=`` (deprecated),
- ``for_user_with(code, detail_code, MSGID, params, …)`` / ``msgid=`` (deprecated),
- ``t(ctx, MSGID, …)`` / ``msgid=``, ``t_args(ctx, MSGID, …)`` / ``msgid=``,

called through any import of ``w17_business`` (``from w17_business import
for_user``, ``import w17_business as w`` → ``w.user_error``, ``from w17_business
import errors as werr`` → ``werr.for_user``, ``from w17_business.errors import
for_user as fu``), and prints the ``w17-i18n-extract/1`` catalog — the shape
every language's extractor writes, byte for byte — on stdout.

A msgid is read when it is a constant: string literals, their implicit or
``+`` concatenation, parentheses, and the name of a module-level string
constant of any ``.py`` file in the same directory (``from .messages import
BUSY``). Any other msgid of ``user_error`` / ``for_user`` / ``for_user_with`` is warned about on
stderr as ``path:line: …`` (no catalog can carry it; a value belongs in a
``{placeholder}``); ``t`` is never warned about, as a helper translating what it
is handed is ordinary. What a ``user_error`` / ``for_user_with`` / ``t`` /
``t_args`` call passes (a dict literal of constant keys) is held to the
``{placeholder}`` names its msgid reads, and each mismatch is a warning at the
call's line, as Go's extractor does (a msgid written in MessageFormat 2 is not
checked here). Test files (``test_*.py``, ``*_test.py``) and files that
do not parse are skipped. Nothing but the sentences and where they are leaves
the machine: the extraction is local, stdlib ``ast`` only.
"""

from __future__ import annotations

import ast
import os
import posixpath
import unicodedata
from dataclasses import dataclass, field

__all__ = ["FORMAT", "Message", "Result", "harvest", "harvest_paths", "marshal_catalog"]

FORMAT = "w17-i18n-extract/1"

_PACKAGE = "w17_business"

# name → (positional index, keyword, warn on a non-constant)
_SPECS: dict[str, tuple[int, str, bool]] = {
    "user_error": (2, "msgid", True),
    "for_user": (2, "message", True),
    "for_user_with": (2, "msgid", True),
    "t": (1, "msgid", False),
    "t_args": (1, "msgid", False),
}

# Where a checked call passes its placeholder values: name → (positional
# index, or None when keyword-only; keyword). Go's paramsArg, and
# grpcerr.User's WithParams / WithArgs. for_user passes none and is not
# checked, as Go's ForUser is not.
_PARAMS: dict[str, tuple[int | None, str]] = {
    "user_error": (None, "params"),
    "for_user_with": (3, "params"),
    "t": (2, "params"),
    "t_args": (2, "args"),
}

# Go's unicode.IsSpace, for strings.TrimSpace: str.strip also strips
# U+001C to U+001F, which Go keeps.
_GO_SPACE = (
    "\t\n\v\f\r \x85\xa0\u1680\u2000\u2001\u2002\u2003\u2004\u2005\u2006\u2007\u2008\u2009\u200a"
    "\u2028\u2029\u202f\u205f\u3000"
)


@dataclass
class Message:
    msgid: str
    msgctxt: str = ""
    locations: list[str] = field(default_factory=list)


@dataclass
class Result:
    messages: list[Message]
    warnings: list[str]


def _is_test(path: str) -> bool:
    base = posixpath.basename(path)
    return base.startswith("test_") or base.endswith("_test.py")


def _eval(node: ast.AST, consts: dict[str, str]) -> str | None:
    if isinstance(node, ast.Constant):
        return node.value if isinstance(node.value, str) else None
    if isinstance(node, ast.BinOp) and isinstance(node.op, ast.Add):
        left = _eval(node.left, consts)
        if left is None:
            return None
        right = _eval(node.right, consts)
        return None if right is None else left + right
    if isinstance(node, ast.Name):
        return consts.get(node.id)
    return None


def _collect_consts(tree: ast.Module, into: dict[str, str]) -> None:
    for stmt in tree.body:
        if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
            name, value = stmt.targets[0].id, stmt.value
        elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
            name, value = stmt.target.id, stmt.value
        else:
            continue
        s = _eval(value, into)
        if s is not None:
            into[name] = s


def _sdk_module(mod: str | None) -> bool:
    return mod is not None and (mod == _PACKAGE or mod.startswith(_PACKAGE + "."))


class _Aliases:
    """What the file's imports bind: names that ARE a harvested function, and
    names that are the SDK package or one of its modules."""

    def __init__(self, tree: ast.Module) -> None:
        self.funcs: dict[str, str] = {}
        self.modules: set[str] = set()
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for a in node.names:
                    if not _sdk_module(a.name):
                        continue
                    if a.asname:
                        self.modules.add(a.asname)
                    elif a.name == _PACKAGE:
                        self.modules.add(_PACKAGE)
                    # `import w17_business.errors` binds `w17_business`; the
                    # dotted call is read as an attribute chain below.
                    else:
                        self.modules.add(_PACKAGE)
            elif isinstance(node, ast.ImportFrom) and node.level == 0 and _sdk_module(node.module):
                for a in node.names:
                    local = a.asname or a.name
                    if a.name in _SPECS:
                        self.funcs[local] = a.name
                    elif a.name != "*":
                        self.modules.add(local)  # a submodule (errors, i18n) or the like

    def resolve(self, fn: ast.AST) -> str | None:
        if isinstance(fn, ast.Name):
            return self.funcs.get(fn.id)
        if isinstance(fn, ast.Attribute) and fn.attr in _SPECS:
            base = fn.value
            while isinstance(base, ast.Attribute):
                base = base.value
            if isinstance(base, ast.Name) and base.id in self.modules:
                return fn.attr
        return None


def _param_names(node: ast.AST, consts: dict[str, str]) -> list[str] | None:
    """The keys of a dict literal of constant string keys; None for anything
    else (a variable, ``**spread``, a computed key), which the harvest cannot
    see into. ``None`` passes nothing. Go's paramNames."""
    if isinstance(node, ast.Constant) and node.value is None:
        return []
    if not isinstance(node, ast.Dict):
        return None
    out: list[str] = []
    for k in node.keys:
        name = None if k is None else _eval(k, consts)
        if name is None:
            return None
        out.append(name)
    return out


def _passed_params(call: ast.Call, name: str, consts: dict[str, str]) -> list[str] | None:
    """Every placeholder name a checked call passes, or None when the call
    is not checked or the harvest cannot see them all."""
    spec = _PARAMS.get(name)
    if spec is None:
        return None
    index, keyword = spec
    if any(isinstance(a, ast.Starred) for a in call.args) or any(kw.arg is None for kw in call.keywords):
        return None  # *args / **kwargs: unknown
    if index is not None and len(call.args) > index:
        return _param_names(call.args[index], consts)
    for kw in call.keywords:
        if kw.arg == keyword:
            return _param_names(kw.value, consts)
    return []  # none passed


# MessageFormat 2's name-start and name characters (go/lib/mf2's isNameStart
# / isNameChar).
def _is_name_start(c: str) -> bool:
    r = ord(c)
    if "a" <= c <= "z" or "A" <= c <= "Z" or c in "+_":
        return True
    if (0xA1 <= r <= 0x61B or 0x61D <= r <= 0x167F or 0x1681 <= r <= 0x1FFF or 0x200B <= r <= 0x200D
            or 0x2010 <= r <= 0x2027 or 0x2030 <= r <= 0x205E or 0x2060 <= r <= 0x2065 or 0x206A <= r <= 0x2FFF
            or 0x3001 <= r <= 0xD7FF or 0xE000 <= r <= 0xFDCF or 0xFDF0 <= r <= 0xFFFD):
        return True
    return r >= 0x10000 and (r & 0xFFFF) <= 0xFFFD


def _is_mf2_name(s: str) -> bool:
    return s != "" and all(
        _is_name_start(c) if i == 0 else (_is_name_start(c) or "0" <= c <= "9" or c in "-.")
        for i, c in enumerate(s))


def msgid_variables(msgid: str) -> set[str] | None:
    """The placeholder names a gettext-style msgid reads (``{name}``), as Go's
    ``mf2.FromGettext`` reads them; any other brace is text. None for a msgid
    written in MessageFormat 2 (a complex message, or a ``{$x …}``-style
    placeholder), whose variables only an MF2 parser reads: the check is
    skipped there."""
    t = msgid.lstrip(" \t\r\n\u3000")
    if t.startswith((".input", ".local", ".match", "{{")):
        return None
    out: set[str] = set()
    i = 0
    while i < len(msgid):
        if msgid[i] == "{":
            end = msgid.find("}", i + 1)
            if end >= 0:
                inner = msgid[i + 1:end]
                if _is_mf2_name(inner):
                    out.add(unicodedata.normalize("NFC", inner))
                    i = end + 1
                    continue
                if inner and inner[0] in "$|:#/":
                    return None
        i += 1
    return out


def _quote(s: str) -> str:
    return _json_string(s)


def check_params(msgid: str, passed: list[str]) -> list[str]:
    """Each mismatch between what a call passes and the placeholders its
    msgid reads: a placeholder nothing passes shows as a hole in the
    sentence, a value no placeholder reads is lost. Go's checkParams."""
    want = msgid_variables(msgid)
    if want is None:
        return []
    given = set(passed)
    out = [f"{_quote(msgid)} reads {{{v}}}, which this call does not pass"
           for v in sorted(want - given, key=_utf8)]
    out += [f"this call passes {{{p}}}, which {_quote(msgid)} does not read"
            for p in sorted(given - want, key=_utf8)]
    return out


def harvest(files: list[tuple[str, str | bytes]]) -> Result:
    """Reads the sentences out of ``(slash path relative to the root, body)``
    pairs."""
    parsed: list[tuple[str, ast.Module]] = []
    consts: dict[str, dict[str, str]] = {}
    for path, body in files:
        if not path.endswith(".py") or _is_test(path):
            continue
        try:
            tree = ast.parse(body, filename=path)
        except (SyntaxError, ValueError):
            continue  # the interpreter's to report
        parsed.append((path, tree))
    # Constants first, so a call may name one from any file of its directory.
    for path, tree in parsed:
        _collect_consts(tree, consts.setdefault(posixpath.dirname(path), {}))

    locs: dict[str, set[str]] = {}
    warnings: list[str] = []
    for path, tree in parsed:
        aliases = _Aliases(tree)
        if not aliases.funcs and not aliases.modules:
            continue
        dir_consts = consts[posixpath.dirname(path)]
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            name = aliases.resolve(node.func)
            if name is None:
                continue
            index, keyword, warn = _SPECS[name]
            arg = None
            if len(node.args) > index and not any(isinstance(a, ast.Starred) for a in node.args[: index + 1]):
                arg = node.args[index]
            else:
                for kw in node.keywords:
                    if kw.arg == keyword:
                        arg = kw.value
            if arg is None:
                continue
            msgid = _eval(arg, dir_consts)
            if msgid is None:
                if warn:
                    warnings.append(
                        f"{path}:{arg.lineno}: the sentence passed to {name} is not a constant, so no translation "
                        "catalog can carry it — pass the sentence as a string literal or a module-level constant "
                        "(a value goes in a {placeholder}, filled from params)")
                continue
            if msgid.strip(_GO_SPACE):
                locs.setdefault(msgid, set()).add(f"{path}:{arg.lineno}")
            passed = _passed_params(node, name, dir_consts)
            if passed is not None:
                warnings.extend(f"{path}:{node.lineno}: {w}" for w in check_params(msgid, passed))

    messages = [Message(msgid=m, locations=sorted(at, key=_utf8)) for m, at in locs.items()]
    messages.sort(key=lambda m: _utf8(m.msgid))
    return Result(messages=messages, warnings=sorted(warnings, key=_utf8))


def _utf8(s: str) -> bytes:
    return s.encode("utf-8", "surrogatepass")


def harvest_paths(root: str, paths: list[str] | None = None) -> Result:
    """``harvest`` over every ``.py`` file under ``paths`` (default: ``root``),
    each located relative to ``root``."""
    files: list[tuple[str, bytes]] = []
    seen: set[str] = set()
    for p in paths or [root]:
        candidates: list[str] = []
        if os.path.isdir(p):
            for d, dirs, names in os.walk(p):
                dirs[:] = sorted(x for x in dirs if not x.startswith(".") and x != "__pycache__")
                candidates.extend(os.path.join(d, n) for n in sorted(names) if n.endswith(".py"))
        else:
            candidates.append(p)
        for c in candidates:
            rel = os.path.relpath(c, root).replace(os.sep, "/")
            if rel in seen:
                continue
            seen.add(rel)
            with open(c, "rb") as f:
                files.append((rel, f.read()))
    return harvest(files)


# --- the catalog, as Go's encoding/json writes it (MarshalCatalog) -------------


def _json_string(s: str) -> str:
    out = ['"']
    for c in s:
        o = ord(c)
        if c == '"':
            out.append('\\"')
        elif c == "\\":
            out.append("\\\\")
        elif c == "\n":
            out.append("\\n")
        elif c == "\r":
            out.append("\\r")
        elif c == "\t":
            out.append("\\t")
        elif c == "\b":
            out.append("\\b")
        elif c == "\f":
            out.append("\\f")
        elif o < 0x20 or o in (0x2028, 0x2029):
            out.append(f"\\u{o:04x}")
        elif 0xD800 <= o <= 0xDFFF:
            out.append("\\ufffd")  # Go writes invalid UTF-8 as U+FFFD
        else:
            out.append(c)
    out.append('"')
    return "".join(out)


def marshal_catalog(messages: list[Message]) -> str:
    """The catalog JSON: two-space indent, keys in a fixed order, no HTML
    escaping, a trailing newline — the bytes Go's ``MarshalCatalog`` writes."""
    lines = ["{", f'  "format": {_json_string(FORMAT)},']
    if not messages:
        lines.append('  "messages": []')
    else:
        lines.append('  "messages": [')
        for i, m in enumerate(messages):
            lines.append("    {")
            lines.append(f'      "msgid": {_json_string(m.msgid)},')
            if m.msgctxt:
                lines.append(f'      "msgctxt": {_json_string(m.msgctxt)},')
            if not m.locations:
                lines.append('      "locations": []')
            else:
                lines.append('      "locations": [')
                lines.append(",\n".join(f"        {_json_string(loc)}" for loc in m.locations))
                lines.append("      ]")
            lines.append("    }" + ("," if i < len(messages) - 1 else ""))
        lines.append("  ]")
    lines.append("}")
    return "\n".join(lines) + "\n"
