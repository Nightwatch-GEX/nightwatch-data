"""Runtime equivalent of the generated resource signatures."""

from __future__ import annotations

from functools import partial
from inspect import Parameter, Signature
from keyword import iskeyword
from typing import Any

from .operations import Bound, bind, definitions


class _Resource:
    def __init__(self, client: Named, group: str) -> None:
        self._client = client
        self._group = group

    def __dir__(self) -> list[str]:
        return [n.split(".")[1] for n in definitions() if n.startswith(self._group + ".")]

    def __getattr__(self, key: str) -> Any:
        name = f"{self._group}.{key}"
        if name not in definitions():
            raise AttributeError(name)
        spec = definitions()[name]
        method: Any = partial(self._client.call, name)
        method.__doc__ = spec["summary"]
        method.__name__ = key
        method.__signature__ = Signature(
            Parameter(
                p["name"] + ("_" if iskeyword(p["name"]) else ""),
                Parameter.KEYWORD_ONLY,
                default=Parameter.empty if p.get("required") else None,
            )
            for p in spec["parameters"]
        )
        return method


class Named:
    _extra: dict[str, Any]

    def __dir__(self) -> list[str]:
        return sorted(set(super().__dir__()) | {name.split(".")[0] for name in definitions()})

    def __getattr__(self, group: str) -> _Resource:
        if group.startswith("_") or not any(name.startswith(group + ".") for name in definitions()):
            raise AttributeError(group)
        return _Resource(self, group)

    def _execute(self, bound: Bound) -> Any:
        raise NotImplementedError

    def call(self, operation: str, **params: Any) -> Any:
        """Execute an exact ID. This never guesses an operation based on a keyword."""
        return self._execute(bind(operation, params, self._extra.get(operation)))


class AsyncNamed(Named):
    async def call(self, operation: str, **params: Any) -> Any:
        return await self._execute(bind(operation, params, self._extra.get(operation)))
