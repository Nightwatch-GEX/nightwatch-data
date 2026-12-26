import asyncio
import threading
import time

import pytest

from nightwatch_data import ApiError, AsyncClient, BudgetExceeded, Client, NightwatchError, __version__

GEX = "/v1/derived/dealer-gex/SPY/snapshot"
OK = (200, {}, {"data": {"ticker": "SPY"}})


def run(test):
    def sync(api):
        asyncio.run(test(api))

    return sync


async def received(api, n):
    for _ in range(500):
        if len(api.seen) >= n:
            return
        await asyncio.sleep(0.005)
    raise AssertionError(f"only received {len(api.seen)} requests")


def blocked(signal, answer=OK):
    def wait():
        assert signal.wait(5)
        return answer

    return wait


@run
async def test_shared_get_survives_cancel_and_preserves_independent_results(api):
    release = threading.Event()
    api.script[GEX] = [blocked(release), OK]
    async with AsyncClient("local", base_url=api.url, max_units=2) as client:
        group = [asyncio.create_task(client.call("derived.dealer_gex_snapshot", ticker="SPY")) for _ in range(48)]
        group.append(asyncio.create_task(client.get(GEX)))
        group.append(asyncio.create_task(client.derived.dealer_gex_snapshot(ticker="SPY")))
        try:
            await received(api, 1)
            group[0].cancel()
            with pytest.raises(asyncio.CancelledError):
                await group[0]
            assert client.budget.usage.pending == 1
        finally:
            release.set()
        results = await asyncio.gather(*group[1:])
        results[0]["data"]["ticker"] = "QQQ"
        assert all(r["data"]["ticker"] == "SPY" for r in results[1:])
        assert len(api.seen) == 1
        await client.get(GEX)
        assert len(api.seen) == 2 and len(api.connections) == 1
        assert api.seen[0][2]["User-Agent"] == f"nightwatch-data/{__version__}"
        assert api.seen[0][2]["Authorization"] == "Bearer local"
    with pytest.raises(NightwatchError, match="closed"):
        await client.get(GEX)


@run
async def test_stalled_flow_does_not_hoard_other_slots(api):
    release = threading.Event()
    api.script["/v1/flow/trades"] = [blocked(release), OK]
    api.script[GEX] = [OK]
    async with AsyncClient("local", base_url=api.url, concurrency=2) as client:
        flow = [asyncio.create_task(client.flow.trades(limit=n)) for n in (1, 2, 3)]
        try:
            await received(api, 1)
            await asyncio.wait_for(client.get(GEX), 1)
            assert len(api.seen) == 2 and api.seen[-1][1] == GEX
        finally:
            release.set()
        await asyncio.gather(*flow)
        assert len(api.seen) == 4


@run
async def test_cancel_unissued_and_uncertain_request(api):
    release = threading.Event()
    api.script[GEX] = [blocked(release)]
    async with AsyncClient("local", base_url=api.url, concurrency=1, max_units=1) as client:
        sent = asyncio.create_task(client.get(GEX))
        try:
            await received(api, 1)
            waiting = asyncio.create_task(client.get(GEX, x=2))
            for _ in range(50):
                if client._transport.scheduler.queued:
                    break
                await asyncio.sleep(0.002)
            assert client._transport.scheduler.queued == 1
            waiting.cancel()
            with pytest.raises(asyncio.CancelledError):
                await waiting
            sent.cancel()
            with pytest.raises(asyncio.CancelledError):
                await sent
        finally:
            release.set()
        usage = client.budget.usage
        assert (usage.requests, usage.pending, usage.uncertain, usage.remaining_units) == (1, 0, 1, 0)
        with pytest.raises(BudgetExceeded, match="unit_limit"):
            await client.get(GEX)
    assert len(api.seen) == 1


@run
async def test_parent_budget_caps_parallel_agents_even_before_success(api):
    release = threading.Event()
    api.script[GEX] = [blocked(release)]
    async with AsyncClient("x", base_url=api.url, max_units=3) as client:
        queries = [
            asyncio.create_task(client.agent().call("derived.dealer_gex_snapshot", ticker="SPY")) for _ in range(12)
        ]
        try:
            await received(api, 3)
            assert client.budget.usage.pending == 3
        finally:
            release.set()
        results = await asyncio.gather(*queries, return_exceptions=True)
        assert sum(isinstance(r, BudgetExceeded) for r in results) == 9
        assert len(api.seen) == 3 and client.budget.usage.units == 3


@pytest.mark.parametrize("async_mode", [True, False])
def test_long_retry_and_uncertain_cost(api, async_mode):
    api.script[GEX] = [
        (503, {}, {"error": {"code": "READ_MODEL_UNAVAILABLE", "recoverable": True, "retry_after_seconds": 804}}),
        "cut",
        OK,
    ]

    async def async_case():
        async with AsyncClient("test", base_url=api.url, max_wait=900, max_units=1) as c:
            agent = c.agent(timeout=5)
            with pytest.raises(ApiError) as exc:
                await agent.call("derived.dealer_gex_snapshot", ticker="SPY")
            assert exc.value.retry_after == 804 and agent.usage.units == 0
            with pytest.raises(BudgetExceeded):
                await c.get(GEX)
            assert c.budget.usage.uncertain == 1

    if async_mode:
        asyncio.run(async_case())
    else:
        with Client("test", base_url=api.url, max_wait=900, max_units=1) as c:
            agent = c.agent(timeout=5)
            with pytest.raises(ApiError) as exc:
                agent.call("derived.dealer_gex_snapshot", ticker="SPY")
            assert exc.value.retry_after == 804 and agent.usage.units == 0
            with pytest.raises(BudgetExceeded):
                c.get(GEX)
            assert c.budget.usage.uncertain == 1
    assert len(api.seen) == 2


@run
async def test_rate_limit_and_discovery_control_admission(api):
    api.script["/v1/discover"] = [(200, {}, {"data": {"quota": {"in_flight_max": 1, "rpm_limit": 42}}})]
    api.script[GEX] = [(429, {"Retry-After": "1"}, {"error": {"code": "RATE_LIMITED"}}), OK]
    async with AsyncClient("key", base_url=api.url, max_requests=3, max_units=1) as client:
        await client.check()
        assert (client._transport.scheduler.concurrency, client._transport.scheduler.rpm) == (1, 42)
        start = time.monotonic()
        await client.get(GEX)
        assert time.monotonic() - start >= 0.95
        assert client.budget.usage.units == 1 and client.budget.usage.requests == 3


@run
async def test_post_and_anonymous_refresh_and_cursor_restart(api):
    api.script["/v1/openapi.json"] = [
        (
            200,
            {},
            {
                "paths": {
                    "/v1/n/{name}": {
                        "get": {
                            "operationId": "n.new",
                            "parameters": [
                                {"name": "name", "in": "path", "required": True, "schema": {"type": "string"}}
                            ],
                        }
                    }
                }
            },
        )
    ]
    api.script["/v1/n/Yo"] = [OK]
    api.script["/v1/flow/trades"] = [
        (200, {}, {"data": {"rows": [1], "next_cursor": "a"}}),
        (400, {}, {"error": {"code": "cursor"}}),
        (200, {}, {"data": {"rows": [2], "resume_cursor": "r"}}),
    ]
    api.script["/v1/test"] = [(503, {"Retry-After": "1"}, {"error": {}}), OK]
    async with AsyncClient("key", base_url=api.url) as ac:
        await ac.refresh_catalog()
        assert (await ac.find("n.new"))[0]["path"] == "/v1/n/{name}"
        assert await ac.call("n.new", name="Yo") == OK[2]
        assert "Authorization" not in api.seen[0][2]
        pages = await ac.all_pages("/v1/flow/trades")
        assert [item["data"]["rows"] for item in pages] == [[2]]
        with pytest.raises(ApiError):
            await ac.request("POST", "/v1/test", json={"value": True})
        assert len(api.seen) == 6


@run
async def test_page_limits_202_304_and_retry_request_budget(api):
    api.script["/v1/flow/trades"] = [
        (202, {}, {"_meta": {"retry_after_seconds": 0.01}}),
        (200, {}, {"data": {"rows": [1], "next_cursor": "c1"}}),
        (200, {}, {"data": {"rows": [2], "next_cursor": "c2"}}),
    ]
    async with AsyncClient("key", base_url=api.url) as ac:
        a = ac.agent(max_units=2, max_requests=3, max_pages=2)
        results = [r async for r in a.pages("flow.trades")]
        assert [r["data"]["rows"] for r in results] == [[1], [2]]
        assert len(api.seen) == 3 and api.seen[-1][1].endswith("?cursor=c1")
        assert (a.usage.requests, a.usage.units) == (3, 2)
        assert not (await a.preview("flow.trades")).allowed
        assert await a.find("ticker flow trades")


@run
async def test_deadline_includes_queue(api):
    release = threading.Event()
    api.script[GEX] = [blocked(release)]
    async with AsyncClient("local", base_url=api.url, concurrency=1) as client:
        sent = asyncio.create_task(client.get(GEX))
        try:
            await received(api, 1)
            a = client.agent(timeout=0.05)
            with pytest.raises(BudgetExceeded, match="deadline"):
                await a.call("derived.dealer_gex_snapshot", ticker="SPY")
            assert a.usage.requests == 0
        finally:
            release.set()
        await sent
