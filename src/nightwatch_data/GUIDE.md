# Nightwatch Data for coding agents

This guide ships with the official Python SDK. Read it offline with `python -m nightwatch_data guide`. Use the client's native calls for US stocks, options, futures, flow and gamma exposure.

## Before spending units

Use `GEX_API_KEY` from the owning process. Keep the key, stream token, signed links and local sharing token out of prompts, source code, command arguments, output and logs. A minimal free connectivity check is `python -m nightwatch_data check --compact`. The unfiltered account check includes personal details.

```bash
python -m nightwatch_data find "美股分钟K线" --json
python -m nightwatch_data inspect stocks.bars
python -m nightwatch_data preview stocks.bars --params '{"ticker":"SPY","interval":"1m","from":"2026-12-23","to":"2026-12-23","limit":20}' --max-units 1
```

- `find`, `help` and `inspect` use the public online catalog without credentials. `inspect --account` also makes a free private discovery request and returns just that command's access and monthly quota. A missing entry means unknown access. Stop on denied access. A null monthly limit means unlimited. A null balance alone means unknown.
- `preview` works offline without a key. It checks the ID, required arguments, known parameter constraints and local cost. It cannot verify coverage, a trading session, account permission or the live balance. Use the requested dates. The dates above illustrate an inclusive single-day query.
- Search suggestions require your choice of the exact ID and filters. For large option orders use `flow.trades` with the user's premium threshold. Finding the operation does not set that threshold.
- For `futures.trades` the default page can cost 40 units. Each started group of five returned rows costs one unit. Send `limit=15` for a three-unit ceiling. Reducing the agent's displayed rows cannot lower the charge.
- A plan's `units` is the local upper bound for one successful page. `precheck` is the estimated balance the gateway might require before serving it. For the example, 20 bars cost at most 1 unit even though the full one-day precheck can require 20. Never subtract concurrent quota headers to infer an exact charge.
- With approval to spend, replace `preview` with `call` and pass `--max-units`. The CLI defaults to one request, 25 output rows per list and a 15-second task budget. Each new CLI process has its own limits. Reuse one Python task object for a multi-query budget.
- Exit 0 means success, 1 a request or configuration failure, 2 a refused plan, invalid input or no match. A refused plan is JSON on stdout. Structured request failures go to stderr. Check `reason`, `hint`, `missing` and any `last_error` before changing a request.

## Use one budget for the task

```python
from nightwatch_data import Client

with Client(max_units=10, max_requests=5) as api:
    task = api.agent(max_units=3, max_requests=3, max_pages=1, timeout=10, max_rows=25)
    choices = task.find("SPY 的 Dealer GEX 快照")
    plan = task.preview("derived.dealer_gex_snapshot", ticker="SPY")
    if plan.allowed:
        reply = task.call(plan)
        print(reply["data"]["state"], reply["client_truncated"], task.usage)
    else:
        print(plan.summary())
```

1. `task.find` searches the bundled catalog in English and Chinese, returning candidates with required fields. Match the user's instrument, asset class, time window and granularity. Ask for missing information when the choice is ambiguous. A search never runs the first match.
2. Optional `task.check()` spends one request and zero units. It returns a compact quota snapshot, records per-operation access for subsequent previews and applies known async limits. Both `task.find` and `task.preview` are local.
3. Execute the exact ID or a plan from the same task without overrides. Plans are checked again at execution. Agent tools accept reviewed read-only market operations. They exclude arbitrary paths, stream credentials, account metadata and file authorization, which can cost 4,000 units. Use the dedicated check for access.
4. Limits cover requests, units, pages across paginated calls, time and per-list output size. `timeout` starts at task creation. Async waits include queuing and network time. Blocking network timeouts apply per I/O operation. A page, retry or restart can consume another request. Unknown costs are refused. `BudgetExceeded.code` explains local refusals. An uncertain send reserves its full ceiling. Check `usage.uncertain` before deciding what remains.
5. Use `async with AsyncClient() as api` and `await` on `task.find`, `preview`, `check` and `call` in async code. Use `async for page in task.pages(...)` for bounded pagination. Local `task.latest(...)` is synchronous for both clients.

Limits cover calls through that instance. Other processes and keys can share the same account. Arbitrary Python execution with access to a key can bypass SDK limits. For enforced isolation, keep the credential in a trusted process and expose only approved tools.

## Interpret results safely

- Check `client_truncated` even if the server returned a full result. Output limits apply to each nested list, including matrix axes. A clipped result is a sample. Narrow the query or explicitly increase the output allowance before calculating totals. `max_rows` does not limit the cost of a request. Use the endpoint's `limit` where supported.
- Inspect `_meta.notice`, `_meta.truncated`, `data.truncated`, source timestamps and missing contracts. Usual pages use `_meta.next_cursor`. Buckets may use `data.next_cursor`. A `resume_cursor` follows new records. The task stops on local clipping so it cannot page past omitted rows. Source truncation may persist after the last page.
- `reply["http"]` holds current HTTP validation details when available. A 304 can have an older response body. Quotes can be stale, unavailable, withdrawn on one side or truly zero. Do not infer opening or closing positions from a print.
- For `stocks.bars` both dates are inclusive. `futures.daily` uses an exclusive `to_date`. Verify closed futures sessions before requesting trades. Stock history windows use Eastern time and exclude the end. Allow a 15-minute delay and use at most five seconds for `stocks.nbbo_history` or five minutes for `stocks.prints`. Option prints and trade Greeks use at most one hour within a single Eastern date.
- Keep SPX and SPXW distinct. Use cash indices for index endpoints and historical chains for past expirations. Preserve the `O:` prefix for Flow contract filtering and bare OCC codes for option quotes. Minute option quote history uses Eastern wall-clock `quoted_at`. Its `as_of` and live streaming quote times have UTC offsets.
- The SDK handles pacing and retries. Avoid additional retry loops. Inspect `ApiError.code`, `hint`, `retry_after`, `recoverable` and `request_id`. A 202 indicates preparation. If the server's wait exceeds the task budget, report the delay. If a request keeps failing with 503, check whether the market is open. Some live data, such as `futures.snapshot`, is unavailable while it is closed. Tell the user instead of repeating the call. Check parameters on 400. Stop on 404, quota exhaustion and definitive refusals.

## Reuse live data when it matches the request

```python
def local_trade(task):
    view = task.latest("stock-trades", ticker="SPY", max_age=5)
    return view["data"] if view["usable"] else view["reason"]
```

- `task.latest` only reads the owning client's `api.feed` subscriptions. It never opens a stream or starts an HTTP request. Check `source`, `usable`, `age_seconds`, `mode`, `complete` and `gaps`. A recent heartbeat or publication cannot establish source freshness. Require `require_live=True` for live-only option quotes.
- Use one client per account and address. Let strategies and panels share `api.feed.subscribe(...)` readers. The owner can expose fixed scopes with `api.feed.serve_local(...)`. Resolve 4409 by finding the existing connection. Never compete with it.
- Shared subscriptions emit `gap` on interruption. The blocking `Client.stream` shares the feed and reports the gap on first reconfirmation. A local unsubscribe only releases your reader. Watch for partial rejections, unsubscribe events, Flow `resync` and `StreamError` with `too_slow`. An old gap remains relevant even after fresh data arrives.
- For `futures-trades`, `futures-definitions`, `futures-status` and `futures-statistics`, read `task.latest(channel, product="ES", max_age=3)` for the confirmed main contract or use `contract=` for an exact symbol. Check `contract_symbol` after a roll. Withdrawals invalidate the cached value. Use `event_at` as the content time.
- Save checkpoints per selector. Preserve duplicate trades. Use session date and aggregate ID for Flow replacement. Report known gaps. Only request comparable history within an explicit budget. There is no automatic backfill.

[API documentation](https://docs.yehangshe.com) · [Streaming reference](https://docs.yehangshe.com/api/streaming/overview) · [Terms of Service](https://yehangshe.com/terms/)

Use data within the account holder's rights. Nothing here is investment advice.
