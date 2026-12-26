"""Release checks must reject a different API catalog before writing any package file."""

import json
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
GENERATOR = ROOT / "tools" / "generate.py"


def run(*args):
    return subprocess.run(
        [sys.executable, "-I", "-B", str(GENERATOR), *args, "--check"],
        capture_output=True,
        text=True,
        timeout=20,
    )


def test_bundled_definitions_generate_the_checked_in_files():
    result = run()
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    ("changes", "error"),
    [
        (None, "Billing catalog mismatch"),
        ({"method": "POST"}, "Mismatched billing route"),
        ({"path": "/v1/futures/other"}, "Mismatched billing route"),
        ({"kind": "experimental"}, "Unknown billing model"),
        ({"per": 0}, "Invalid per"),
        ({"weight": True}, "Invalid weight"),
        ({"max_limit": 199}, "Inconsistent page limits"),
        ({"per_day": 391}, "Invalid window"),
        ({"unknown": "private"}, "Unreviewed billing fields"),
    ],
)
def test_reject_mismatched_release_input(tmp_path, changes, error):
    name = "futures.trades"
    route = "/v1/futures/trades/{product}"
    operation = {
        "operationId": name,
        "summary": "Test",
        "parameters": [{"name": "product", "in": "path"}],
        "responses": {"200": {}},
    }
    spec = tmp_path / "openapi.json"
    metering = tmp_path / "metering.json"
    spec.write_text(json.dumps({"paths": {route: {"get": operation}}}), encoding="utf-8")
    rule = {
        "method": "GET",
        "path": route,
        "weight": 1,
        "kind": "rows",
        "per": 5,
        "max_limit": 200,
        "default_limit": 200,
    }
    metering.write_text(json.dumps({name: {**rule, **changes}} if changes else {}), encoding="utf-8")
    result = run(str(spec), "--metering", str(metering))
    assert result.returncode and error in result.stderr
