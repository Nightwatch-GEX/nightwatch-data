"""Search public OpenAPI metadata. Ordinary requests never depend on this module."""

from __future__ import annotations

import re
from collections.abc import Iterator
from copy import deepcopy
from typing import Any

from .errors import NightwatchError
from .errors import NoMatch as NoMatch
from .search import concepts, rank
from .transport import BASE_URL, Transport


def _entry(path: str, method: str, operation: dict[str, Any]) -> dict[str, str]:
    return {
        "operationId": operation.get("operationId", ""),
        "method": method,
        "path": path,
        "summary": operation.get("summary", ""),
    }


class Catalog:
    """Look up public endpoints without an API key or a market data request."""

    def __init__(self, transport: Transport | None = None, *, base_url: str = BASE_URL) -> None:
        self._transport = transport or Transport(None, base_url, timeout=30, max_wait=90, retries=3)
        self._document: dict[str, Any] | None = None

    def refresh(self) -> None:
        """Fetch the current catalog. Keep the previous copy if an update fails."""
        doc = self._transport.send("GET", "/v1/openapi.json", anonymous=True)
        self.load(doc)

    def load(self, doc: dict[str, Any]) -> None:
        if not isinstance(doc, dict) or not isinstance(doc.get("paths"), dict):
            raise NightwatchError("No paths in the OpenAPI response")
        self._document = doc

    def _operations(self) -> Iterator[tuple[str, str, dict[str, Any]]]:
        if self._document is None:
            self.refresh()
        assert self._document is not None
        for path, methods in self._document["paths"].items():
            for method, operation in methods.items():
                if method in ("get", "post", "put", "patch", "delete", "head", "options") and isinstance(
                    operation, dict
                ):
                    yield path, method.upper(), operation

    def _match(self, target: str) -> tuple[str, str, dict[str, Any]]:
        target = target.strip()
        match = None
        for template, method, operation in self._operations():
            if target == template or target == operation.get("operationId"):
                return template, method, operation
            if target.startswith("/") and "{" in template:
                pattern = re.sub(r"\\\{[^/]*?\\\}", "[^/?#]+", re.escape(template))
                if re.fullmatch(pattern, target):
                    match = template, method, operation
        if match:
            return match
        raise NoMatch("No matching path or operationId. Try find() with a few words")

    def find(self, words: str, limit: int = 8) -> list[dict[str, str]]:
        """Use exact IDs and paths as given. Search keywords for other input."""
        words = words.strip()
        if not words or limit <= 0:
            return []
        if words.startswith("/") or ("." in words and len(words.split()) == 1):
            try:
                return [_entry(*self._match(words))]
            except NoMatch:
                return []
        wanted = concepts(words)
        ranked = []
        for path, method, operation in self._operations():
            entry = _entry(path, method, operation)
            score, matched = rank(wanted, entry)
            if matched:
                ranked.append((score, matched, entry))
        ranked.sort(key=lambda item: item[:2], reverse=True)
        return [
            entry
            for score, matched, entry in ranked[:limit]
            if score >= ranked[0][0] - 6 and matched >= min(2, ranked[0][1])
        ]

    def inspect(self, path: str) -> dict[str, Any]:
        """Describe one ID, path template or concrete path, without fetching its data."""
        template, method, operation = self._match(path)
        result: dict[str, Any] = _entry(template, method, operation)
        if operation.get("description"):
            result["description"] = operation["description"]
        params = {}
        required = []
        for item in operation.get("parameters", []):
            if item["in"] not in ("path", "query"):
                continue
            name = item["name"]
            if item.get("required"):
                required.append(name)
            note = {"in": item["in"], **item.get("schema", {})}
            for key in ("description", "example"):
                if key in item:
                    note[key] = item[key]
            if name == "from" and item["in"] == "query":
                note["python_keyword"] = "from_"
            params[name] = note
        result.update(required=required, params=params)
        if "requestBody" in operation:
            result["requestBody"] = operation["requestBody"]
        success = operation.get("responses", {}).get("200", {})
        if "description" in success:
            result["response"] = success["description"]
        data = _json_schema(success).get("properties", {}).get("data", {})
        if data.get("type") in ("object", "array"):
            result["data_type"] = data["type"]
            array = data["type"] == "array"
            props = (data.get("items", {}) if array else data).get("properties")
            if props:
                result["row_fields" if array else "fields"] = list(props)
        return deepcopy(result)  # Callers can edit examples without changing later lookups.

    def help(self, path: str) -> str:
        """Render the same operation description for a human reader."""
        item = self.inspect(path)
        lines = [f"{item['method']} {item['path']}  {item['operationId']}".rstrip(), item["summary"]]
        if item.get("description") != item["summary"]:
            lines.append(item.get("description", ""))
        if item["params"]:
            lines.append("Parameters")
            for name, schema in item["params"].items():
                lines.append(_field(name, schema, name in item["required"]))
        if "requestBody" in item:
            body = item["requestBody"]
            lines.append("JSON body (" + ("required" if body.get("required") else "optional") + ")")
            lines.append(body.get("description", ""))
            schema = _json_schema(body)
            for name, field in schema.get("properties", {}).items():
                lines.append(_field(name, field, name in schema.get("required", ())))
            lines.append(f'Use client.request("{item["method"]}", path, json=body)')
        if "response" in item:
            lines.append("Response — " + item["response"])
        for key, label in (("fields", "Data fields"), ("row_fields", "Row fields")):
            if key in item:
                lines.append(label + " — " + ", ".join(item[key]))
        return "\n".join(line for line in lines if line)


def _json_schema(section: dict[str, Any]) -> dict[str, Any]:
    return section.get("content", {}).get("application/json", {}).get("schema", {})


def _field(name: str, schema: dict[str, Any], required: bool) -> str:
    kind = "|".join(map(str, schema["enum"])) if "enum" in schema else schema.get("format") or schema.get("type")
    tags = [str(kind)] if kind else []
    for key, label in (("minimum", "min"), ("maximum", "max"), ("default", "default"), ("example", "example")):
        if key in schema:
            tags.append(f"{label} {schema[key]}")
    tags.append("required" if required else "optional")
    line = f"  {name} ({', '.join(tags)}) {schema.get('description', '')}".rstrip()
    if "python_keyword" in schema:
        line += f" (Python keyword argument {schema['python_keyword']})"
    return line
