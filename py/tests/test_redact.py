"""Redaction: the bodies a system event carries are what sdk/go's
``redact.Set.Append`` writes (the cross-language vectors, testdata/redact)."""

import base64
import json
from pathlib import Path

import pytest
from google.protobuf import descriptor_pool

from w17_business import redact
from w17_business.descriptors import Pool
from w17_business.manifest import ManifestError, from_dict

from conftest import MANIFEST

VECTORS = Path(__file__).resolve().parents[2] / "testdata" / "redact"


@pytest.fixture(scope="module")
def vectors():
    pool = Pool(descriptor_pool.DescriptorPool())
    pool.add_set_file(VECTORS / "descriptors.binpb")
    plans = redact.parse_plans(json.loads((VECTORS / "plans.json").read_text())["plans"])
    cases = json.loads((VECTORS / "vectors.json").read_text())["cases"]
    return pool, redact.Set(plans), cases


def test_the_bodies_are_what_go_writes(vectors):
    pool, s, cases = vectors
    assert cases
    for c in cases:
        cls = pool.message(c["type"])
        got = s.encode(cls.FromString(base64.b64decode(c["input"])))
        want = base64.b64decode(c["want"])
        for secret in c["secrets"]:
            assert secret.encode() not in got, (c["name"], secret)
        if not want:
            assert got == b"", c["name"]
            continue
        assert cls.FromString(got) == cls.FromString(want), c["name"]


def test_encoding_leaves_the_message_alone(vectors):
    pool, s, cases = vectors
    c = next(c for c in cases if c["name"] == "every shape at once")
    m = pool.message(c["type"]).FromString(base64.b64decode(c["input"]))
    before = m.SerializeToString(deterministic=True)
    assert s.encode(m)
    assert m.SerializeToString(deterministic=True) == before


def test_no_plan_no_message_nothing(vectors):
    pool, _, _ = vectors
    login = pool.message("redactfx.v1.Login")(user="u")
    assert redact.Set().encode(login) == b""
    assert redact.Set({"redactfx.v1.Login": []}).encode("not a message") == b""
    assert redact.Set({"redactfx.v1.Login": []}).encode(None) == b""
    assert redact.Set({".redactfx.v1.Login": [2]}).encode(login) == login.SerializeToString()


def test_register_replaces_a_plan(vectors):
    pool, _, _ = vectors
    login = pool.message("redactfx.v1.Login")(user="u", password="p")
    s = redact.Set({"redactfx.v1.Login": []})
    assert b"p" in s.encode(login)
    s.register({"redactfx.v1.Login": [2]})
    assert s.encode(login) == pool.message("redactfx.v1.Login")(user="u").SerializeToString()


def test_parse_plans():
    assert redact.parse_plans(None) == {}
    assert redact.parse_plans({".a.B": [1, 2], "a.C": [], "a.D": None}) == {
        "a.B": frozenset({1, 2}), "a.C": frozenset(), "a.D": frozenset()}
    for bad in ([], "x", {"": [1]}, {"a.B": 1}, {"a.B": [0]}, {"a.B": [True]}, {"a.B": ["1"]}, {"a.B": [1 << 29]}):
        with pytest.raises(ValueError):
            redact.parse_plans(bad)


def test_the_manifest_redaction_section():
    d = json.loads(MANIFEST.read_text())
    m = from_dict(d)
    assert m.redaction_plans["conformance.v1.WhoamiResponse"] == frozenset({9})
    assert m.redaction_plans["conformance.v1.Note"] == frozenset()
    assert "redaction" not in m.extra
    del d["redaction"]
    assert from_dict(d).redaction_plans == {}
    for bad in ([], {"plans": []}, {"plans": {"a.B": ["x"]}}):
        d["redaction"] = bad
        with pytest.raises(ManifestError):
            from_dict(d)
    d["redaction"] = {"plans": {"a.B": [3]}, "later": True}
    assert from_dict(d).redaction_plans == {"a.B": frozenset({3})}
