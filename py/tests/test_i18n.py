"""Translations: the shared vectors and extractor fixtures at the root of the
SDK repository (testdata/i18n, testdata/i18nextract), which hold the Go,
Python, TypeScript and Rust SDKs to the same answers, and the ErrorDetail a
user_error refusal leaves with."""

import json
import warnings
from pathlib import Path

import pytest
from grpclib.const import Status

from w17_business import Code, Context, for_user, for_user_with, i18n, organization_required, t, user_error
from w17_business.__main__ import main
from w17_business.i18nextract import Message, harvest, harvest_paths, marshal_catalog, msgid_variables
from w17_business.server import _to_status

REPO = Path(__file__).resolve().parents[2]
VECTORS = REPO / "testdata" / "i18n"
FIXTURES = REPO / "testdata" / "i18nextract"


@pytest.fixture
def catalogs():
    i18n.reset()
    v = json.loads((VECTORS / "vectors.json").read_text(encoding="utf-8"))
    i18n.set_default_language(v["default_language"])
    langs, problems = i18n.register_dir(str(VECTORS / "catalogs"))
    assert (langs, problems) == (["cs", "en", "pt_BR"], [])
    yield v
    i18n.reset()


def _ctx(lang):
    return Context(incoming={"w17-language": lang} if lang else None)


def test_shared_vectors(catalogs):
    failures = []
    for c in catalogs["cases"]:
        got = t(_ctx(c["language"]), c["msgid"], c.get("params"))
        if got != c["want"]:
            failures.append(f"{c['name']}: t({c['language']!r}, {c['msgid']!r}) = {got!r}, want {c['want']!r}")
    assert not failures, "\n".join(failures)


def test_last_non_empty_language_wins(catalogs):
    ctx = Context(incoming=[("w17-language", "pt-BR"), ("w17-language", "cs"), ("w17-language", " ")])
    assert t(ctx, "This subscription is not active.") == "Toto předplatné není aktivní."
    # No incoming value: the outgoing side (a context about to call on).
    assert t(Context(outgoing={"w17-language": "cs"}), "This subscription is not active.") == \
        "Toto předplatné není aktivní."
    assert t(None, "Monthly plan") == "Monthly subscription"


def test_po_problems_are_reported_and_what_parses_is_kept():
    entries, problems = i18n._parse_po('msgid "a"\nmsgstr "A"\n\nbogus line\nmsgid "b"\nmsgstr "B\\q"\n'
                                      'msgctxt "menu"\nmsgid "c"\nmsgstr "C"\n')
    assert entries == {"a": "A"}
    assert len(problems) == 2


def test_register_merges_and_keeps_the_first_translation():
    i18n.reset()
    try:
        assert i18n.register_catalog("cs", 'msgid "a"\nmsgstr "A"\n') == []
        problems = i18n.register_catalog("CS", 'msgid "a"\nmsgstr "X"\n\nmsgid "b"\nmsgstr "B"\n')
        assert len(problems) == 1 and "'a'" in problems[0]
        assert t(_ctx("cs"), "a") == "A" and t(_ctx("cs"), "b") == "B"
    finally:
        i18n.reset()


# --- ErrorDetail ---------------------------------------------------------------


def test_mf2_po_is_served_from_its_compiled_file_not_its_body():
    i18n.reset()
    try:
        problems = i18n.register_catalog("cs", 'msgid ""\nmsgstr ""\n"Language: cs\\n"\n"X-W17-Translations: mf2\\n"\n\nmsgid "{n} files"\nmsgstr ".input {$n :number} {{{$n} souborů}}"\n')
        assert len(problems) == 1 and "MessageFormat 2" in problems[0] and "cs.mf2.json" in problems[0]
        assert t(_ctx("cs"), "{n} files") == "{n} files"
        compiled = json.loads((VECTORS / "mf2" / "catalogs" / "cs.mf2.json").read_text(encoding="utf-8"))
        assert i18n.register_compiled("cs", compiled) == []
        assert i18n.t_args(_ctx("cs"), "You have {count} new messages", {"count": 3}) == "Máte 3 nové zprávy"
        # t's string params are MF2 arguments too.
        assert t(_ctx("cs"), "You have {count} new messages", {"count": "5"}) == "Máte 5 nových zpráv"
        # A second, different translation of a msgid is reported; the first is kept.
        other = {"translations": {"Hello": {"type": "message", "declarations": [], "pattern": ["Nazdar"]}}}
        problems = i18n.register_compiled("CS", other)
        assert len(problems) == 1 and "'Hello'" in problems[0]
        assert t(_ctx("cs"), "Hello") == "Ahoj"
    finally:
        i18n.reset()


@pytest.fixture
def mf2_catalogs():
    i18n.reset()
    v = json.loads((VECTORS / "mf2" / "vectors.json").read_text(encoding="utf-8"))
    i18n.set_default_language(v["default_language"])
    langs, problems = i18n.register_dir(str(VECTORS / "mf2" / "catalogs"))
    assert (langs, problems) == (["cs", "de", "en"], [])
    yield v
    i18n.reset()


def test_shared_mf2_vectors(mf2_catalogs):
    failures = []
    for c in mf2_catalogs["cases"]:
        got = i18n.t_args(_ctx(c["language"]), c["msgid"], c.get("args"))
        if got != c["want"]:
            failures.append(f"t_args({c['language']!r}, {c['msgid']!r}, {c.get('args')!r}) = {got!r}, "
                            f"want {c['want']!r}")
    assert not failures, "\n".join(failures)


def test_gettext_entries_substitute_typed_arguments(mf2_catalogs):
    # de.po is a gettext catalog beside the MF2 ones: {name} substitution.
    assert i18n.t_args(_ctx("de"), "Field {field} is required", {"field": 4.0}) == "Feld 4 ist Pflicht"
    assert i18n.t_args(_ctx("de"), "Field {field} is required", {"field": True}) == "Feld true ist Pflicht"


def test_mf2_compiled_file_that_does_not_read_is_a_problem(tmp_path):
    (tmp_path / "cs.po").write_text('msgid ""\nmsgstr ""\n"X-W17-Translations: mf2\\n"\n', encoding="utf-8")
    i18n.reset()
    try:
        langs, problems = i18n.register_dir(str(tmp_path))
        assert langs == [] and len(problems) == 2
        assert "cs.mf2.json does not read" in problems[0]
    finally:
        i18n.reset()


def test_user_error_detail_carries_the_msgid():
    e = user_error(Code.FAILED_PRECONDITION, "SUBSCRIPTION_INACTIVE", "This subscription is not active.", field="plan")
    d = e.detail
    assert (d.code, d.message, d.field, d.msgid, dict(d.params)) == (
        "SUBSCRIPTION_INACTIVE", "This subscription is not active.", "plan", "This subscription is not active.", {})
    assert e.message == "This subscription is not active."


def test_user_error_detail_carries_the_params():
    e = user_error(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.",
                   params={"period": "2027-03"}, dev="period locked")
    d = e.detail
    assert d.msgid == "Period {period} is already locked."
    assert dict(d.params) == {"period": "2027-03"}
    assert d.message == "Period 2027-03 is already locked."
    assert e.message == "period locked"
    # dev defaults to the msgid with its params filled in
    assert user_error("NOT_FOUND", "X", "No {id}.", params={"id": 7}).message == "No 7."


def test_user_error_takes_options_by_keyword_only():
    with pytest.raises(TypeError):
        user_error(Code.NOT_FOUND, "X", "No.", "field")  # type: ignore[misc]


def test_for_user_and_for_user_with_are_deprecated_wrappers():
    with pytest.warns(DeprecationWarning, match="user_error"):
        e = for_user(Status.FAILED_PRECONDITION, "C", "This is {x}.", "f", dev="d")
    assert (e.status, e.detail.field, e.detail.msgid, e.message) == (Code.FAILED_PRECONDITION, "f", "This is {x}.", "d")
    with pytest.warns(DeprecationWarning, match="user_error"):
        e = for_user_with("NOT_FOUND", "X", "No {id}.", {"id": 7}, "f")
    assert (e.message, e.detail.message, e.detail.field) == ("No 7.", "No 7.", "f")


def test_status_is_a_deprecated_alias_of_code():
    import w17_business
    from w17_business import errors

    with pytest.warns(DeprecationWarning, match="Code"):
        assert w17_business.Status is Code
    with pytest.warns(DeprecationWarning, match="Code"):
        assert errors.Status is Code
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert w17_business.Code is Code


def test_organization_required():
    e = organization_required()
    d = e.detail
    assert e.status == Code.FAILED_PRECONDITION
    assert d.code == "ORGANIZATION_REQUIRED"
    assert d.msgid == ("Choose the organization to act in: name it in the W17-Org header "
                       "(the organization's slug) and try again.")
    assert e.message == d.msgid
    assert organization_required(dev="needs notes.write in an organization").message == \
        "needs notes.write in an organization"


def test_register_dir_returns_the_problems(tmp_path):
    i18n.reset()
    try:
        (tmp_path / "sub").mkdir()
        (tmp_path / "sub" / "cs.po").write_text('msgid "a"\nmsgstr "A"\n\nbogus line\n', encoding="utf-8")
        res = i18n.register_dir(str(tmp_path))
        assert res.languages == ["cs"]
        assert len(res.problems) == 1 and res.problems[0].startswith(str(tmp_path / "sub" / "cs.po") + ": ")
        empty = tmp_path / "empty"
        empty.mkdir()
        res = i18n.register_dir(str(empty))
        assert res.languages == [] and len(res.problems) == 1 and "no .po catalog" in res.problems[0]
        with pytest.warns(DeprecationWarning, match="register_dir"):
            assert i18n.load_dir(str(tmp_path)) == ["cs"]
    finally:
        i18n.reset()


def test_the_server_boundary_translates_for_the_caller(catalogs):
    e = user_error(Code.FAILED_PRECONDITION, "PERIOD_LOCKED", "Period {period} is already locked.",
                   params={"period": "2027-03"}, dev="locked")
    path = "/billing.v1.BillingService/Charge"
    st = _to_status(e, path, _ctx("cs"))
    assert st.message == "BillingService.Charge: locked"  # the operator's copy, untranslated
    (d,) = st.details
    assert d.message == "Období 2027-03 je už uzavřené."
    assert d.msgid == "Period {period} is already locked." and dict(d.params) == {"period": "2027-03"}
    assert e.detail.message == "Period 2027-03 is already locked."  # the raised error is not changed
    # No language: the default catalog, else the msgid.
    (d,) = _to_status(e, path, _ctx("")).details
    assert d.message == "Period 2027-03 is already locked."
    (d,) = _to_status(user_error(Code.UNAVAILABLE, "B", "Monthly plan"), path, _ctx("de")).details
    assert d.message == "Monthly subscription"


# --- the extractor -------------------------------------------------------------


def _cases():
    out = sorted(p.name for p in FIXTURES.iterdir() if p.is_dir())
    assert out, "no extractor fixtures"
    return out


@pytest.mark.parametrize("case", _cases())
def test_shared_extractor_fixtures(case):
    root = FIXTURES / case
    res = harvest_paths(str(root))
    want = (root / "want.json").read_bytes().replace(b".EXT:", b".py:")
    assert marshal_catalog(res.messages).encode() == want
    got_warn = sorted(":".join(w.split(":", 2)[:2]) for w in res.warnings)
    want_warn = sorted(
        line.strip().replace(".EXT:", ".py:")
        for line in (root / "warnings.txt").read_text(encoding="utf-8").splitlines() if line.strip())
    assert got_warn == want_warn


def test_extract_command(capsys):
    root = FIXTURES / "handlers"
    assert main(["extract", "--root", str(root), str(root / "src")]) == 0
    captured = capsys.readouterr()
    assert captured.out == (root / "want.json").read_text(encoding="utf-8").replace(".EXT:", ".py:")
    assert captured.err.startswith("src/handler.py:19: ")


def test_extractor_imports_and_constants():
    files = [
        ("a/h.py", "import w17_business as w\nimport w17_business.errors as e\n"
                   "from w17_business.errors import for_user as fu\nfrom w17_business import i18n\n"
                   "from .m import X\n"
                   "w.for_user(1, 'C', 'one')\ne.for_user_with(1, 'C', msgid=('tw' 'o'))\n"
                   "fu(1, 'C', message=X + '!')\ni18n.t(None, 'four')\nw.i18n.t(None, 'five')\n"
                   "fu(1, 'C', 'six' * 2)\ni18n.t(None, name)\nnot_ours.for_user(1, 'C', 'seven')\n"
                   "for_user(1, 'C', 'eight')\n"),
        ("a/m.py", "X: str = 'three'\nY = 3\n"),
        ("a/test_h.py", "from w17_business import t\nt(None, 'ten')\n"),
        ("a/broken.py", "from w17_business import t\nt(None, 'eleven'\n"),
        ("b/h.py", "from w17_business import for_user\nfor_user(1, 'C', X)\n"),
    ]
    res = harvest(files)
    assert [m.msgid for m in res.messages] == ["five", "four", "one", "three!", "two"]
    assert [w.split(": ")[0] for w in res.warnings] == ["a/h.py:11", "b/h.py:2"]


def test_extractor_harvests_user_error():
    files = [
        ("a/h.py", "from w17_business import user_error, organization_required\nimport w17_business as w\n"
                   "user_error(1, 'C', 'one {x}', params={'x': 1})\nw.user_error(1, 'C', msgid='two', field='f')\n"
                   "w.errors.user_error(1, 'C', 'three')\nuser_error(1, 'C', name)\norganization_required()\n"),
    ]
    res = harvest(files)
    assert [m.msgid for m in res.messages] == ["one {x}", "three", "two"]
    assert [w.split(": ")[0] for w in res.warnings] == ["a/h.py:6"]


def test_extractor_holds_params_to_the_msgid():
    # Go's TestHarvest_ParamsMatchTheMsgid, in Python.
    src = (
        "from w17_business import Code, t, t_args, user_error, for_user_with\n"
        "MSG_QUOTA = 'You have {count} files left.'\n"
        "user_error(Code.FAILED_PRECONDITION, 'OK', MSG_QUOTA, params={'count': 1})\n"
        "user_error(Code.FAILED_PRECONDITION, 'MISSING', 'Period {period} is locked.', field='period')\n"
        "user_error(Code.FAILED_PRECONDITION, 'EXTRA', 'Done.', params={'who': 'x'})\n"
        "user_error(Code.FAILED_PRECONDITION, 'UNKNOWN', 'Hi {name}.', params=extra)\n"
        "t(None, 'Hello {name}', {'nmae': 'x'})\n"
        "t_args(None, '.input {$n :number} {{{$n} rows}}', {'n': 1})\n"
        "t(None, 'Plain', None)\n"
        "for_user_with(1, 'C', 'Bye {name}', {})\n"
        "user_error(1, 'C', 'Hi {name}.', **kw)\n"
        "t(None, 'Mixed {a} {b} {} {1x} {c', params={'b': 'x', **more})\n"
        "t(None, 'Mixed {a} {b} {} {1x} {c', params={'b': 'x'})\n"
    )
    res = harvest([("domains/d/h.py", src)])
    assert res.warnings == [
        'domains/d/h.py:10: "Bye {name}" reads {name}, which this call does not pass',
        'domains/d/h.py:13: "Mixed {a} {b} {} {1x} {c" reads {a}, which this call does not pass',
        'domains/d/h.py:4: "Period {period} is locked." reads {period}, which this call does not pass',
        'domains/d/h.py:5: this call passes {who}, which "Done." does not read',
        'domains/d/h.py:7: "Hello {name}" reads {name}, which this call does not pass',
        'domains/d/h.py:7: this call passes {nmae}, which "Hello {name}" does not read',
    ]
    assert "You have {count} files left." in [m.msgid for m in res.messages]
    assert ".input {$n :number} {{{$n} rows}}" in [m.msgid for m in res.messages]


def test_msgid_variables_read_as_go_from_gettext():
    assert msgid_variables("Plain") == set()
    assert msgid_variables("Field {field} of {a.b-c} is {} {1x} {x y} }{z} {") == {"field", "a.b-c", "z"}
    assert msgid_variables("{{a}") is None  # starts like a quoted pattern: not checked here
    assert msgid_variables("Count {$n :number}") is None  # an MF2 placeholder: not checked here
    assert msgid_variables("  .input {$n :number} {{{$n}}}") is None
    assert msgid_variables(".NET is {state}") == {"state"}


def test_catalog_json_matches_go():
    assert marshal_catalog([]) == '{\n  "format": "w17-i18n-extract/1",\n  "messages": []\n}\n'
    got = marshal_catalog([Message("<a> &  \x01\"é\"", locations=["x.py:1"])])
    assert '"msgid": "<a> & \\u2028\\u0001\\"é\\""' in got
