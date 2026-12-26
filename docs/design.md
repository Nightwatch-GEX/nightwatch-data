# Maintaining the Python client

One subscription per remote selector, one billable attempt per physical request, and no network traffic from local reads. The SDK preserves the public dictionaries and never silently backfills.

## Boundaries

- The reviewed public description in `src/nightwatch_data/operations.json` drives exact calls, resource methods and type hints. Refreshes can discover new operations. Only reviewed routes with a known cost may use a strict budget. Server access and validation remain authoritative.
- A client owns a credential, an environment and a request budget. Each retry and page must reserve capacity immediately before dispatch. Uncertain sends keep their reservation. No account-wide spending guarantee is possible across unrelated clients.
- The async client owns one event loop. Network I/O uses a reusable async HTTP pool and native WebSockets. The synchronous API keeps one HTTP session per thread. The optional synchronous shared feed uses one private event loop, independent of application callbacks.
- One writer per streaming address owns the subscription set. Each reader has bounded memory and a visible terminal state. Full-state consumers can coalesce. Ordered consumers stop on overflow. No replay, background storage or new service is required.
- The opt-in local endpoint publishes only the requested scope over loopback. It uses a separate local capability, never a Nightwatch API key. It cannot forward arbitrary REST calls or open new subscriptions on behalf of peers. There is no default server.

## Ownership of request and feed rules

All entry points use the bundled operation and billing definitions. Account checks can raise a fixed cost estimate. Unexpected changes in a variable rate block budgeted calls. Each actual attempt uses the current estimate, including retries. Offline previews cannot see later server changes. One set of response and retry decisions serves both transports. Only network I/O, scheduling and cancellation are transport-specific.

Both stream entry points use the same feed. A blocking stream groups subscriptions on that feed. Local distribution reads from the same scopes. Futures WebSocket selectors check symbol syntax and follow the contract confirmed by the server. The bundled REST catalog must not restrict newly listed stream products. A contract selector continues to refer to that exact contract. On withdrawal, clear the mapping and invalidate the last value. On overlapping selectors, deliver each row once per reader and preserve repeated trades.

## Runtime dependency decision

HTTPX is a default dependency for async HTTP. The synchronous requests transport cannot provide cancellable async network I/O. A hand-written HTTP client would also have to maintain TLS, proxies, pooling and HTTP framing. The SDK maintainer owns updates and tests both minimum and recent Python environments. WebSockets use the websockets package.

## Update the public catalog

1. Save a reviewed, anonymous copy of the [public OpenAPI document](https://api.yehangshe.com/v1/openapi.json) outside the checkout. Review route ownership, authentication, parameters, wire units and public descriptions before generating files.
2. Run `python tools/generate.py /path/to/openapi.json --metering /path/to/metering.json`. Check in `operations.json`, `models.py` and `resources.pyi` together. The generator keeps one entry per operation and one declaration for each sync and async call. No generator or live schema download runs during installation.
3. Review `market.py` and `events.py` against the API's documented stock, option, Flow and WebSocket fields. `MARKET` in the generator maps manually reviewed REST types. If a full schema becomes available for one of them, move that result to generated types and remove the duplicate manual declaration. The generator flags the overlap.
4. Use the public billing export paired with that description. Each ID, method and path must agree. A new cost formula requires a reviewed implementation and boundary tests before it can be bundled. Check prechecks, actual units, partial and empty pages. Refreshing the online catalog never grants agent access to new operations.
5. Verify `python tools/generate.py /path/to/openapi.json --metering /path/to/metering.json --check`. Without the path, `python tools/generate.py --check` verifies generated files from the bundled definitions offline.

## Validate a distribution

Use clean environments with the corresponding development tools. Run the loopback tests without real credentials. The full suite includes a separate reader process, an interrupted Flow filter change and actual HTTP and WebSocket connections on the test host.

```bash
python tools/generate.py --check
ruff check src tests tools
python -m mypy src/nightwatch_data
python -m pip wheel . --no-deps --wheel-dir dist
python -m pip install --force-reinstall dist/nightwatch_data-*.whl
python -m pip check
python -I -m pytest -q tests
python -m mypy --strict --warn-unused-ignores tests/typing_contract.py
python -I -m nightwatch_data guide
```

To publish, tag the commit, build one wheel and attach that same file to the release with its SHA-256 digest. Update the version in both install commands. Never replace a published file. Fix problems in a new version.

Use a fresh output directory containing one wheel. Isolated mode keeps the source tree from masking missing package files. Repeat on the minimum and a recent Python version. Check `py.typed`, the catalog, type stubs, the offline guide, license and notice in the wheel. Keep the SDK version in `version.py`. The HTTP and WebSocket user agents follow it automatically.

## Operating signals

| Question | Evidence |
| --- | --- |
| Is work blocked? | `request_status()` on the async client shows the HTTP backlog and cooldown. `budget.usage` shows pending and uncertain costs. |
| Is current content usable? | Check `feed.latest(...)` and its source timestamp. `feed.status()` separates heartbeat, receipt, mode, selector state and gaps. |
| Is one reader falling behind? | `reader.status()` gives queue depth, bytes, age, coalescing and errors. Overflow terminates that reader. |
| Can Flow rows be reconciled? | The book holds up to 1,000 observed identities. `flow_evicted` counts evictions. `flow_unkeyed` counts rows delivered to readers without a usable replacement identity. A resync clears the book. |

For load validation, combine full frames, repeated trades, quote mode changes, Flow resyncs and overlapping requests. Stop one reader, drop one connection and check that other readers still advance. Synthetic loopback timings do not establish live-market capacity.
