"""Command-line guide, account check, discovery and budgeted read-only queries."""

from __future__ import annotations

import argparse
import io
import json
import sys
from dataclasses import asdict
from importlib.resources import files
from typing import Any

from .budget import Budget, BudgetExceeded
from .catalog import Catalog, NoMatch
from .client import Client
from .errors import ApiError, ConnectionFailed, NightwatchError
from .research import prepare


def _failure(error: NightwatchError) -> dict[str, Any]:
    if isinstance(error, BudgetExceeded):
        result: dict[str, Any] = {"error": error.code, "hint": "Check the preview, scope and remaining local budget"}
        if isinstance(error.__cause__, (ApiError, ConnectionFailed)):
            result["last_error"] = _failure(error.__cause__)
        return result
    if isinstance(error, ApiError):
        return {
            "error": error.code,
            "status": error.status,
            "message": error.message,
            "hint": error.hint,
            "docs_url": error.docs_url,
            "recoverable": error.recoverable,
            "retry_after_seconds": error.retry_after,
            "request_id": error.request_id,
        }
    if isinstance(error, ConnectionFailed):
        return {"error": "connection_failed", "hint": "Check connectivity to the Nightwatch API"}
    return {"error": "no_exact_match" if isinstance(error, NoMatch) else "lookup_failed", "hint": str(error)}


def main() -> int:
    # Before Python 3.15, piped output on Windows uses a legacy code page. Escape what it cannot hold.
    for output in (sys.stdout, sys.stderr):
        if isinstance(output, io.TextIOWrapper):
            output.reconfigure(errors="backslashreplace")
    parser = argparse.ArgumentParser(prog="python -m nightwatch_data", description="Nightwatch Data API client")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("guide", help="print the offline guide for coding agents")
    check = commands.add_parser("check", help="verify the API key and show quota and access (free)")
    check.add_argument("--compact", action="store_true", help="only show SDK version and monthly quota")
    find = commands.add_parser("find", help="search public endpoints by keyword, ID or path")
    find.add_argument("words", nargs="+")
    find.add_argument("--json", action="store_true", help="print a JSON array")
    commands.add_parser("help", help="describe an operation ID or path").add_argument("path")
    inspect = commands.add_parser("inspect", help="print JSON for one exact operation ID or path")
    inspect.add_argument("path")
    inspect.add_argument("--account", action="store_true", help="include this operation's access and monthly quota")
    for name, description in (("preview", "check a read-only query offline"), ("call", "run one budgeted read")):
        tool = commands.add_parser(name, help=description)
        tool.add_argument("operation")
        tool.add_argument("--params", default="{}", help="JSON object with path and query arguments")
        tool.add_argument("--max-units", type=int, required=name == "call", default=10)
        tool.add_argument("--max-requests", type=int, default=1)
        tool.add_argument("--max-rows", type=int, default=25)
        tool.add_argument("--timeout", type=float, default=15)
    options = parser.parse_args()
    if options.command == "guide":
        print(files("nightwatch_data").joinpath("GUIDE.md").read_text(encoding="utf-8"))
        return 0
    try:
        if options.command in ("preview", "call"):
            return _query(options)
        if options.command == "check":
            result = Client().check(compact=options.compact)
            print(json.dumps(result, indent=None if options.compact else 2, ensure_ascii=False))
        elif options.command == "find":
            matches = Catalog().find(" ".join(options.words))
            if options.json:
                print(json.dumps(matches, ensure_ascii=False))
            elif not matches:
                print("No match. Check the ID or search with keywords.", file=sys.stderr)
            else:
                for item in matches:
                    print(f"{item['operationId']}  {item['method']:5} {item['path']}  {item['summary']}")
            return 0 if matches else 2
        elif options.command == "inspect":
            result = (
                Client().inspect(options.path, account=True) if options.account else Catalog().inspect(options.path)
            )
            print(json.dumps(result, ensure_ascii=False, separators=(",", ":")))
        else:
            print(Catalog().help(options.path))
    except ValueError as invalid:
        print(json.dumps({"error": "invalid_input", "hint": str(invalid)}), file=sys.stderr)
        return 2
    except NightwatchError as error:
        if options.command in ("inspect", "check", "preview", "call") or getattr(options, "json", False):
            print(json.dumps(_failure(error), ensure_ascii=False), file=sys.stderr)
        else:
            print(error, file=sys.stderr)
        return 2 if isinstance(error, NoMatch) else 1
    return 0


def _query(options: argparse.Namespace) -> int:
    params = json.loads(options.params)
    if not isinstance(params, dict):
        raise ValueError("--params must be a JSON object")
    if options.max_rows <= 0:
        raise ValueError("--max-rows must be positive")
    budget = Budget(options.max_units, options.max_requests, timeout=options.timeout)
    plan, _ = prepare(options.operation, params, budget, object())
    if options.command == "preview" or not plan.allowed:
        print(json.dumps(plan.summary(), ensure_ascii=False))
        return 0 if plan.allowed else 2
    with Client() as client:
        agent = client.agent(
            max_units=options.max_units,
            max_requests=options.max_requests,
            max_rows=options.max_rows,
            timeout=options.timeout,
        )
        reply = agent.call(options.operation, **params)
        print(json.dumps({**reply, "usage": asdict(agent.usage)}, ensure_ascii=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
