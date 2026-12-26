# Nightwatch Data

[中文](README.zh-CN.md) · [API reference](https://docs.yehangshe.com) · [Integration guide](docs/integration.md) · [Agent guide](src/nightwatch_data/GUIDE.md)

Use Python to query US stocks, options, futures, options flow and gamma exposure (GEX). A single client can feed a dashboard, an analysis tool and a recorder. Responses keep the API's field names, units and nulls.

## Install

You need Python 3.9 or later. One command installs both sync and async support.

```bash
python -m pip install "https://github.com/Nightwatch-GEX/nightwatch-data/releases/download/v0.1.0/nightwatch_data-0.1.0-py3-none-any.whl"
```

Official packages are available only from this repository's [Releases](https://github.com/Nightwatch-GEX/nightwatch-data/releases) and yehangshe.com. Each release lists its SHA-256 digest. This SDK is not on PyPI. Do not run `pip install nightwatch-data`, because a package under that name would not be ours.

Create a key in [your account](https://yehangshe.com/app/account/api) and set `GEX_API_KEY` in the process that owns the connection. Check access with `python -m nightwatch_data check --compact`. This makes a free account request.

## Make a query

```python
from nightwatch_data import Client

with Client(max_units=5) as api:
    reply = api.derived.dealer_gex_snapshot(ticker="SPY")
    print(reply["data"]["state"], reply["data"]["spot_usd"])
```

With synthetic input `{"data": {"state": "fresh", "spot_usd": 500.25}}`, this prints `fresh 500.25`. Only the two fields used above are shown. If `spot_usd` is `None`, display it as missing instead of zero.

Use `api.call("derived.dealer_gex_snapshot", ticker="SPY")` for a dynamic operation ID. Both forms use the bundled catalog. Your editor can complete method parameters and the result fields described in the public schema. You can also request a path with `get`, `request`, `pages` and `all_pages`, or subscribe to a channel with `stream`.

## Build a live view

```python
import asyncio
from nightwatch_data import AsyncClient

async def main():
    async with AsyncClient(deadline=10) as api:
        async with api.feed.subscribe("stock-trades", tickers=["SPY"], delivery="latest") as screen:
            async for event in screen:
                if event["type"] == "data":
                    view = api.feed.latest("stock-trades", ticker="SPY", max_age=5)
                    print(view.data if view.usable else view.reason)
                else:
                    print(event)

asyncio.run(main())
```

Use the same client for concurrent REST calls and additional readers. An ordered reader can keep each batch while a screen coalesces updates. Reading `latest` never starts a request. Streaming requires account access. Check `gap` and `resync` before assuming continuity. See [sharing across processes, recovery and limits](docs/integration.md).

For a futures panel, use `api.feed.subscribe("futures-trades", products=["ES"])` to follow the main contract. Display the symbol from the confirmation. `Client.stream(...)` and dashboard readers on the same client share one connection.

## Let an agent plan a read

```bash
python -m nightwatch_data guide
python -m nightwatch_data preview derived.dealer_gex_snapshot --params '{"ticker":"SPY"}' --max-units 1
```

Both commands work offline without a key. `preview` shows missing parameters, a cost ceiling and the account precheck. To run an authorized query, use `call` in place of `preview` with an explicit unit limit. A Python `api.agent(...)` can share one budget across a whole task. [Read the agent guide](src/nightwatch_data/GUIDE.md).

## Privacy and license

HTTP requests and WebSocket handshakes identify the installed version, for example `User-Agent: nightwatch-data/0.1.0`. There are no separate telemetry requests. The header contains no device ID, program name or prompt.

The code is licensed under [Apache 2.0](LICENSE). Data use is governed by the [Terms of Service](https://yehangshe.com/terms/). Nothing here is investment advice.

[Maintaining the SDK](docs/design.md) · [Changelog](CHANGELOG.md)
