"""The sentences a project's Python handlers raise, as a translation catalog.

``python -m w17_business extract --root DIR [PATH…]`` reads the ``.py`` files
under each PATH (default: ``--root``), finds the msgid of every

- ``user_error(code, detail_code, MSGID, …)`` / ``msgid=``,
- ``for_user(code, detail_code, MSGID, …)`` / ``message=`` (deprecated),
- ``for_user_with(code, detail_code, MSGID, params, …)`` / ``msgid=`` (deprecated),
- ``t(ctx, MSGID, …)`` / ``msgid=``,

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
is handed is ordinary. Test files (``test_*.py``, ``*_test.py``) and files that
do not parse are skipped. Nothing but the sentences and where they are leaves
the machine: the extraction is local, stdlib ``ast`` only.
"""

from __future__ import annotations

import ast
import os
import posixpath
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
}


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
            if not msgid.strip():
                continue
            locs.setdefault(msgid, set()).add(f"{path}:{arg.lineno}")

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
