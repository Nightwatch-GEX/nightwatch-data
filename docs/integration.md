# Connecting an analysis tool or dashboard

[中文](integration.zh-CN.md) · [Quick start](../README.md) · [Offline agent guide](../src/nightwatch_data/GUIDE.md)

Create one `AsyncClient` for an event loop, credential and API environment. Pass it to your strategies and display code. Leaving `async with` shuts down local sharing, wakes readers, cancels background tasks and closes the HTTP pool. In a synchronous application use `with Client() as api`.

## 1. Call operations by name

```python
import asyncio
from nightwatch_data import AsyncClient, observed

async def snapshots():
    async with AsyncClient(max_units=4, max_requests=6, deadline=10) as api:
        replies = await asyncio.gather(
            api.derived.dealer_gex_snapshot(ticker="SPY"),
            api.call("derived.dealer_gex_snapshot", ticker="QQQ"),
        )
        for reply in replies:
            observation = observed(reply)
            print(reply["data"]["ticker"], observation)
```

- Both forms bind against the same packaged catalog. Write `from_` for `from` and use lists for multiple values. Keep SPX and SPXW distinct. Option quotes take bare OCC symbols. The client adds `O:` for Flow contract filters. The server enforces access, dates and coverage.
- The package knows 151 operation IDs. There are 34 typed responses, 23 from the public schema and 11 reviewed against the stock, option and Flow field contracts. Other responses remain general dictionaries. `stream.token` is callable by ID. Subscriptions handle credentials automatically. Keep tokens and signed URLs private.
- `await api.find("option chain snapshot")` searches the live public catalog. `await api.inspect("stocks.bars", account=True)` also checks account access. `await api.refresh_catalog()` makes newly published GET IDs available through `call`. Use `await api.get(path, params=query)` for new parameters. New operations require pricing review before use with unit limits or agent tools.
- `observed(reply)` reports HTTP status, request ID, validation time, available rate and quota headers, and age when known. A 304 reuses the original body, including its old `_meta`. `age_seconds` advances from the server's original age or stays `None`. Check the appropriate source timestamp within each record.
- Use `async for page in api.pages("/v1/flow/trades", tickers=["SPY"], max_pages=2)` for incremental reads. Inspect `_meta.next_cursor`, bucket results' `data.next_cursor` and both `truncated` flags. A `resume_cursor` follows new records. The default is ten pages. `all_pages` may restart after a later cursor error, incurring extra requests. Live data can change while paging.

## 2. Give each consumer its own reader

```python
async def run_views(api, record, render):
    ticks = api.feed.subscribe("stock-trades", tickers=["SPY", "QQQ"])
    panel = api.feed.subscribe("stock-trades", tickers=["SPY"], delivery="latest")
    async with ticks, panel:
        await asyncio.gather(record(ticks), render(panel))
```

Implement `record` and `render` as async functions using `async for event in reader`. SPY has one upstream subscription until its final reader leaves. Each service address has its own connection, heartbeat and recovery. Flow normally uses a different address from general market data. Move CPU-heavy work and blocking writes off the receive loop.

In sync code use `with api.feed.subscribe(...) as reader` and `for event in reader`. On the same client, `stream(...)`, `feed.subscribe(...)` and local sharing reuse the same connection per address. Use `with Client() as api` to release the private event-loop thread when finished.

`Client.stream(...)` accepts additions and removals on the same address during iteration. Several iterators can read at the same time. An explicit unsubscribe yields `unsubscribed` with `local=True` to confirm the release for this reader only. The blocking iterator reports a `gap` with pending selectors just before the first reconfirmation. Use `feed.subscribe` for a gap event as soon as the interruption is detected.

| Channel | Selector | Event and payload | Content clock |
| --- | --- | --- | --- |
| `stock-trades` | `tickers=["SPY"]` | `data`, ordered trades including identical prints | `reported_at` |
| `index-price` | `tickers=["SPX"]` | `data`, index points | `as_of` |
| `option-quotes` | `contracts=[occ]` | `data`, check `mode` and withdrawn sides | `quoted_at` |
| `heatmap` | `tickers=["SPY"], metric="gex"` or `"vex"` | `heatmap`, full matrix | `source_at` may be null |
| `pulse` | `tickers=["SPY"]` | `pulse`, full snapshot and `state` | Unknown. `snapshot_at` is publication time |
| `flow` | `filter={"tickers": ["SPXW"]}` | `flow` order updates or `resync` | `occurred_at` |
| `futures-trades`, `futures-definitions`, `futures-status`, `futures-statistics` | `products=["ES"]` follows the main contract, `contracts=["ESZ6"]` pins a contract | `data` batches of trades, definitions, status or statistics | `event_at` |

**Futures rolls.** You can pass both lists to one reader. The SDK checks symbol syntax. The server confirms availability, so new products can stream before the next SDK release. For a REST product missing from the bundled catalog, use `api.get` with the documented path. The SDK sends separate requests and routes rows using the `product` and `contract_symbol` in each `subscribed` event. An overlapping selection receives each row once. Two identical trades remain two events. Use a currently covered symbol in place of the illustrative contract below.

```python
async def follow_main(api):
    async with api.feed.subscribe("futures-trades", products=["ES"]) as reader:
        async for event in reader:
            if event["type"] == "subscribed":
                print(event["product"], event["contract_symbol"])
            elif event["type"] == "data":
                view = api.feed.latest("futures-trades", product="ES", max_age=3)
                print(view.data if view.usable else view.reason)
            elif event["type"] in ("gap", "unsubscribed", "subscribe_rejected"):
                print(event["type"], event.get("reason"))
```

A withdrawal on session close, upstream loss or a roll invalidates the affected value. The SDK retries `unavailable` selectors and waits for fresh events after reconfirmation. Read a pinned contract with `contract="ESZ6"`. It stays on that symbol across a change of main contract. Prices retain their wire precision as strings.

Read batches from `event["rows"]` and snapshots from `event["data"]`. First branch on `event["type"]` and then on `event["channel"]` to let type checkers narrow the payload.

`delivery="events"` preserves the received batch order. `delivery="latest"` coalesces updates per instrument for display. Flow requires `events`. Each reader defaults to 256 messages, 16 MiB of uncompressed message bytes and 60 seconds of queue age. On overflow that reader ends with `StreamError` and code `too_slow`. `reader.status()` shows queue depth and bytes, oldest age, coalesced messages, gaps and terminal reason.

## 3. Decide whether a local value is usable

```python
def quote_for_screen(api, occ):
    view = api.feed.latest("option-quotes", contract=occ, max_age=2, require_live=True)
    if not view.usable:
        return {"status": view.reason}
    return view.data
```

`latest` reads local subscriptions only. It cannot open a subscription, query REST or trigger a paid backfill. `max_age` is in seconds. Check `usable` before consuming `data`. Reasons include missing or pending subscriptions, waiting for a first frame, refusals, disconnections, `stale`, `source_unknown`, `clock_skew` and `snapshot`. Pulse reports unknown source time when you set an age limit. For option quotes also check for `None` on either side. A repeated snapshot, recent receipt or heartbeat cannot make old market data fresh.

- `api.feed.status()` reports connections, per-selector state and reader counts, heartbeat, content and receipt times and gaps. A quiet market may have no prints. The newest locally observed trade can differ from the official last price.
- Handle partial `subscribed`, `subscribe_rejected` and `unsubscribed` events, including mode changes. Temporary capacity and availability refusals are retried. Inspect expired, restricted or invalid selectors. A reader ends if all its selectors are permanently refused. On `4409` identify the existing account connection before trying again.
- The shared feed emits a local `gap` on detected interruption and invalidates current state. Each selector requires a new confirmation and new data. `complete` means an active local observation with no known interruption since subscription. It is always false for Flow. New data can restore current usability while the gap count remains. Heatmap and Pulse sequence jumps can be normal. Quotes may be coalesced upstream. There is no automatic replay or lossless guarantee.
- Flow has one common upstream filter. A sole reader can `await reader.replace_filter({"tickers": ["SPX"]})`. The change takes effect on confirmation and a refusal leaves the old filter in place. `api.feed.flow_rows(lambda row: row["ticker"] == "SPX")` filters up to 1,000 recently observed orders. Updates replace entire rows by `session_date` and `aggregate_id`. Disconnects, `resync` and filter changes clear the view. Check `flow_evicted` for cumulative evictions.
- For reconciliation, save processed source times or stable IDs per selector. Fetch comparable history under a separate explicit budget. Identical trade timestamps, prices and sizes can be genuine separate prints. Report a gap if reliable reconciliation is unavailable.

## 4. Share the feed with a local process or browser

```python
async def publish(api, ready, stop):
    scopes = [
        {"channel": "stock-trades", "tickers": ["SPY"], "delivery": "latest"},
        {"channel": "index-price", "tickers": ["SPX"]},
    ]
    async with api.feed.serve_local(scopes, origins=["http://localhost:3210"]) as server:
        ready.set_result((server.ws_url, server.http_url, server.token))
        await stop.wait()
```

Here `ready` is an application-owned `asyncio.Future` and `stop` an `asyncio.Event`. For a single channel use `api.feed.serve_local("pulse", tickers=["SPY"])`. Group selectors by channel and metric. The opt-in server binds an ephemeral port on `127.0.0.1`. It pins the selected upstream subscriptions until the context exits and shares existing connections.

- Privately hand the URLs and the session's `server.token` to trusted local readers. Keep the Nightwatch key in the owning process. Keep the local token out of URLs, frontend source, logs and prompts. It expires on shutdown. Do not expose this service publicly.
- Connect to `server.ws_url`, send the local token as the first plain text message within five seconds, then read JSON events. Browsers require an explicit exact local origin. An unavailable channel emits an `error` with a channel and code. Other channels continue. Readers cannot change the scope or send remote requests.
- Native clients can GET `server.http_url` with `Authorization: Bearer <local token>`. A single result has `channel`, optional `metric` and `items` keyed by symbol or contract. Multiple scopes are returned in a `channels` array. Check each item's `usable`, `reason`, `source_at`, `age_seconds`, `mode`, `gaps` and `data`. HTTP has no cross-origin access. Use WebSocket from browsers.
- Record a local gap if a downstream reader disconnects or either process restarts. Rejoining yields current state where available and future events. Keep all sharing within the account holder's authorized use.

## 5. Control concurrency and spending

`AsyncClient` defaults to five concurrent requests, 60 requests per minute and 128 waiting slots. Only one Flow request runs at a time. Adjust local ceilings with `concurrency`, `rpm` and `max_queue`. `await api.check(compact=True)` explicitly loads account limits. Server rate headers and 429 responses still apply. Inspect `api.request_status()` for active work, backlog and cooldown. Use local `latest` for frequent reads of the same state.

Concurrent identical GETs within the same async client and budget can share one request. Cancelling one waiter leaves the other readers running. `deadline` bounds the entire async call in seconds, including queuing, I/O and retry delays. `timeout` covers network operations and `max_wait` bounds retry sleeps per call. GETs and internal token requests can retry. Other POSTs are sent once. Dropped connections and server errors are retried up to three times by default. If a request still fails with 503, check whether the market is open. Some live data, such as futures snapshots, is unavailable while it is closed. Inspect `code`, `retry_after`, `recoverable` and `request_id` on `ApiError`.

`max_units` and `max_requests` apply to this client. `api.agent(...)` can impose stricter per-task limits. Each attempt reserves its estimated ceiling before dispatch. Unknown costs are refused under a unit limit. `api.budget.usage` shows local estimates, pending amounts and uncertain sends. Each page, retry and token request counts as a request. Token issuance costs zero market data units. Other clients have independent budgets. Check the account for the actual balance.

The client starts with bundled prices. Use `api.check(compact=True)` (with `await` for async) to refresh known access and weights. The higher of the bundled and discovered fixed prices applies. A weight change on a variable formula causes a strict budget to refuse with `pricing_changed`. Review the pricing and update the package. Offline previews cannot see unreported changes.

For example, `futures.trades` costs one unit per five rows, rounded up, with zero for an empty page. The default 200-row page reserves 40 units. With three units available, request `limit=15`. If six rows arrive, the local charge is two units. The agent's `max_rows` trims displayed results only. Set `limit` on the request to cap its size.

HTTP and WebSocket connections use the destination's `HTTP_PROXY` or `HTTPS_PROXY` in preference to `ALL_PROXY` and honor `NO_PROXY`. A SOCKS-only setup needs SOCKS support in the relevant transport libraries.
