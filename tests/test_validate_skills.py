from __future__ import annotations

import base64
import importlib.util
import json
import os
from pathlib import Path

import validate_skills as vs
from hypothesis import given, settings
from hypothesis import strategies as st

os.environ.pop("AWS_PROFILE", None)
os.environ.pop("AWS_DEFAULT_PROFILE", None)
os.environ["AWS_CONFIG_FILE"] = "/dev/null"
os.environ["AWS_SHARED_CREDENTIALS_FILE"] = "/dev/null"
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("REDSHIFT_WORKGROUP", "test-wg")
os.environ.setdefault("REDSHIFT_DATABASE", "dev")

_CONSUMER_PATH = (
    vs.SKILLS / "cdc-streaming-pipeline" / "reference" / "lambda-consumer.py"
)
_SPEC = importlib.util.spec_from_file_location("lambda_consumer", _CONSUMER_PATH)
assert _SPEC and _SPEC.loader
lc = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(lc)


class _NoopRedshift:
    def __init__(self):
        self.statements = []

    def execute_statement(self, **kw):
        self.statements.append(kw)
        return {"Id": f"stmt-{len(self.statements)}"}

    def describe_statement(self, Id):
        return {"Status": "FINISHED"}


def test_repo_skills_all_pass():
    assert vs.main() == 0


def test_code_fences_ignore_pseudo_links(tmp_path: Path):
    skill = tmp_path / "demo-skill"
    skill.mkdir()
    (skill / "SKILL.md").write_text(
        "---\nname: demo-skill\ndescription: >\n  Demo description.\n---\n\n"
        "```python\n# [not a link](missing.md)\n```\n"
        "Inline `[also ignored](nope.md)`.\n",
        encoding="utf-8",
    )
    assert vs.check_skill(skill, root=tmp_path) == []


def test_broken_link_and_bad_eval_detected(tmp_path: Path):
    skill = tmp_path / "bad-skill"
    (skill / "evals").mkdir(parents=True)
    (skill / "SKILL.md").write_text(
        "---\nname: Bad_Name\ndescription: ''\n---\n\nSee [missing](missing.md).\n",
        encoding="utf-8",
    )
    (skill / "evals" / "evals.json").write_text(
        json.dumps({"skill_name": "other-skill"}), encoding="utf-8"
    )
    errs = vs.check_skill(skill, root=tmp_path)
    assert any("not kebab-case" in e for e in errs)
    assert any("empty or missing description" in e for e in errs)
    assert any("broken link -> missing.md" in e for e in errs)
    assert any("skill_name 'other-skill' != 'bad-skill'" in e for e in errs)


def test_escape_gha_prevents_workflow_command_injection():
    escaped = vs._escape_gha("bad\r\n::warning::injected%25")
    assert "\r" not in escaped and "\n" not in escaped
    assert escaped == "bad%0D%0A::warning::injected%2525"


@settings(max_examples=100, deadline=None)
@given(text=st.text(max_size=300))
def test_fuzz_frontmatter_never_raises(text: str):
    res = vs.frontmatter(text)
    assert res is None or isinstance(res, dict)


JSON_SCALAR = (
    st.none()
    | st.booleans()
    | st.integers(min_value=-(10**30), max_value=10**30)
    | st.floats(allow_nan=False, allow_infinity=False)
    | st.text(max_size=64)
)
JSON_VALUE = st.recursive(
    JSON_SCALAR,
    lambda children: (
        st.lists(children, max_size=5)
        | st.dictionaries(st.text(max_size=16), children, max_size=6)
    ),
    max_leaves=15,
)


@settings(max_examples=120, deadline=None)
@given(
    payloads=st.lists(JSON_VALUE, max_size=10),
    raw_blobs=st.lists(st.binary(max_size=64), max_size=5),
)
def test_fuzz_reference_lambda_consumer_never_crashes(payloads, raw_blobs):
    encoded = [
        base64.b64encode(json.dumps(p).encode("utf-8")).decode("ascii")
        for p in payloads
    ]
    encoded += [base64.b64encode(b).decode("ascii") for b in raw_blobs]
    encoded.append(
        base64.b64encode(b'{"op":"u","after":{"id":1,"v":NaN},"ts_ms":1}').decode(
            "ascii"
        )
    )

    fake = _NoopRedshift()
    orig = lc.redshift
    lc.redshift = fake
    try:
        res = lc.lambda_handler(
            {"Records": [{"kinesis": {"data": d}} for d in encoded]}, None
        )
    finally:
        lc.redshift = orig

    assert res["processed"] + res["skipped"] == len(encoded)
    for stmt in fake.statements:
        assert len(stmt["Parameters"]) <= lc.MAX_PARAMS_PER_STATEMENT
        for param in stmt["Parameters"]:
            assert isinstance(param["value"], str)
