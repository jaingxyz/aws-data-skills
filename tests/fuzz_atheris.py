from __future__ import annotations

import base64
import importlib.util
import os
import sys
from pathlib import Path

import atheris

os.environ.pop("AWS_PROFILE", None)
os.environ.pop("AWS_DEFAULT_PROFILE", None)
os.environ["AWS_CONFIG_FILE"] = "/dev/null"
os.environ["AWS_SHARED_CREDENTIALS_FILE"] = "/dev/null"
os.environ.setdefault("AWS_DEFAULT_REGION", "us-east-1")
os.environ.setdefault("REDSHIFT_WORKGROUP", "test-wg")
os.environ.setdefault("REDSHIFT_DATABASE", "dev")

sys.path.insert(0, str(Path(__file__).resolve().parent))

with atheris.instrument_imports():
    import validate_skills as vs

_CONSUMER_PATH = (
    vs.SKILLS / "cdc-streaming-pipeline" / "reference" / "lambda-consumer.py"
)
_SPEC = importlib.util.spec_from_file_location("lambda_consumer", _CONSUMER_PATH)
assert _SPEC and _SPEC.loader
lc = importlib.util.module_from_spec(_SPEC)
with atheris.instrument_imports():
    _SPEC.loader.exec_module(lc)


class _NoopRedshift:
    def execute_statement(self, **_kw):
        return {"Id": "stmt-fuzz"}

    def describe_statement(self, Id):
        return {"Status": "FINISHED"}


lc.redshift = _NoopRedshift()


def test_one_input(data: bytes) -> None:
    text = data.decode("utf-8", errors="replace")
    vs.frontmatter(text)
    vs._escape_gha(text)
    vs._strip_code(text)
    b64 = base64.b64encode(data).decode("ascii")
    lc.lambda_handler({"Records": [{"kinesis": {"data": b64}}]}, None)


def main() -> None:
    atheris.Setup(sys.argv, test_one_input)
    atheris.Fuzz()


if __name__ == "__main__":
    main()
