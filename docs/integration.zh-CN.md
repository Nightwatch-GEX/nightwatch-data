# 把行情接入自己的分析工具和看板

[English](integration.md) · [快速开始](../README.zh-CN.md) · [给 Agent 的离线指南](../src/nightwatch_data/GUIDE.md)

一个程序创建一个 `AsyncClient`，把它交给各个策略和界面。客户端绑定一个事件循环、一套凭证和一个服务地址。退出 `async with` 会关闭本机共享端口、唤醒订阅读者、停止后台任务并释放 HTTP 连接池。同步程序用 `with Client() as api` 即可。

## 1. 按操作名查数据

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

- 两种写法都按包内操作定义绑定参数。`from_` 对应 API 的 `from`，多值查询可以传列表。精确合约区分 SPX 和 SPXW。期权报价使用裸 OCC 代码，Flow 合约过滤会补上 `O:`。服务端仍会检查权限、日期和可用范围。
- 内置 151 个操作 ID，34 个响应有字段类型提示，其中 23 个从公开结构生成，另 11 个按股票、期权和 Flow 的公开字段契约核对。其余字段按原始字典访问。`stream.token` 可由程序显式 `call`，日常订阅由 SDK 自动处理。切勿打印凭证和下载链接。
- `await api.find("期权链快照")` 和 `await api.inspect("stocks.bars", account=True)` 查询在线目录，后者另查账户。`await api.refresh_catalog()` 可让 `call` 识别新 GET。新增参数也可直接用 `await api.get(path, params=query)`。新操作在计费规则确认前不能使用严格点数预算或 Agent 入口。
- `observed(reply)` 单独给出本次 HTTP 状态、请求 ID、校验时间、剩余额度头和可推算的数据年龄。304 复用原正文，正文里的 `_meta` 仍对应旧请求。`age_seconds` 从原正文的服务端年龄继续增长，缺失时为 `None`。按业务需要再核对行内源时间。
- 原始路径分页可用 `async for page in api.pages("/v1/flow/trades", tickers=["SPY"], max_pages=2)`。检查 `_meta.next_cursor`、桶数据的 `data.next_cursor` 和两处 `truncated`。`resume_cursor` 用于追踪新增数据。`pages` 默认最多十页，`all_pages` 在后续页游标失效时可能从头重读并产生额外费用。实时数据在翻页时可能变化。

## 2. 让多个读者共享一个订阅

```python
async def run_views(api, record, render):
    ticks = api.feed.subscribe("stock-trades", tickers=["SPY", "QQQ"])
    panel = api.feed.subscribe("stock-trades", tickers=["SPY"], delivery="latest")
    async with ticks, panel:
        await asyncio.gather(record(ticks), render(panel))
```

`record` 和 `render` 是你的异步函数，分别使用 `async for event in reader`。两个读者只占一个远端 SPY 订阅。退出其中一个只释放自己的标的。每个服务地址独立建连、心跳、重连并恢复仍需要的订阅。普通行情和 Flow 通常各用一个地址。请把 CPU 密集计算和阻塞写盘移出收包事件循环。

同步程序使用 `with api.feed.subscribe(...) as reader` 和 `for event in reader`。同一客户端的 `stream(...)`、`feed.subscribe(...)` 和本机分发共用连接。同步端由客户端管理一个事件循环线程，请使用 `with Client() as api`，退出时会释放所有资源。

`Client.stream(...)` 可在迭代时增减同一地址上的频道。多个迭代器可以同时读取，互不影响。主动退订的 `unsubscribed` 带 `local=True`，表示已释放本读者的选择，其他读者可能仍在使用该订阅。此迭代器在首个重连确认前报告 `gap` 和待确认列表。要在断流时立即收到 `gap`，请用 `feed.subscribe`。

| 频道 | 订阅参数 | 收到的数据 | 用于判断年龄的字段 |
| --- | --- | --- | --- |
| `stock-trades` | `tickers=["SPY"]` | `data` 批次，保留顺序和重复成交 | `reported_at` |
| `index-price` | `tickers=["SPX"]` | `data` 批次，指数点位 | `as_of` |
| `option-quotes` | `contracts=[occ]` | `data` 批次，检查 `mode` 和双边撤价 | `quoted_at` |
| `heatmap` | `tickers=["SPY"], metric="gex"` 或 `"vex"` | `heatmap` 完整矩阵 | `source_at` 可空 |
| `pulse` | `tickers=["SPY"]` | `pulse` 完整快照和 `state` | 缺失。`snapshot_at` 表示发布时刻 |
| `flow` | `filter={"tickers": ["SPXW"]}` | `flow` 订单更新或 `resync` | `occurred_at` |
| `futures-trades`、`futures-definitions`、`futures-status`、`futures-statistics` | `products=["ES"]` 跟随主力，`contracts=["ESZ6"]` 指定合约 | `data` 批次，分别为成交、合约定义、状态、统计 | `event_at` |

**期货换月**。品种和合约可以放在同一订阅中。实时订阅只校验代码格式，是否支持以服务端回执为准。新上市品种不用等 SDK 更新即可订阅。若 REST 方法的随包目录尚未列入新品种，可按在线文档用 `api.get` 请求。SDK 分开向服务器申请，每个选择器收到 `subscribed` 后按回执里的 `product` 和 `contract_symbol` 分发。两者指向同一合约时，每条成交只给同一读者一次。相同的两条成交仍是两条。示例合约只演示格式，请使用当前服务覆盖的合约。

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

收盘、断流或换月撤销订阅后，受影响的当前值失效。`unavailable` 会重试，重新确认后要等新事件。指定合约的缓存用 `contract="ESZ6"` 读取，不会跟随主力切换。价格保留原始精度和字符串类型。

批次从 `event["rows"]` 读取，完整快照从 `event["data"]` 读取。先判断 `event["type"]`，再按 `event["channel"]` 分支，类型检查器即可缩小字段范围。

`delivery="events"` 按收到的顺序交付各批次。`delivery="latest"` 允许合并同标的更新，适合画图。Flow 只允许 `events`。每个读者默认队列上限为 256 条消息、16 MiB 解压后消息字节、60 秒排队时间。触及溢出条件时该读者停止并抛出 `StreamError(code="too_slow")`。用 `reader.status()` 查看排队条数、字节数、最老等待时长、合并数、缺口和终止原因。

## 3. 看最新值之前先看状态

```python
def quote_for_screen(api, occ):
    view = api.feed.latest("option-quotes", contract=occ, max_age=2, require_live=True)
    if not view.usable:
        return {"status": view.reason}
    return view.data
```

`latest` 只读本机已订阅的数据，不会主动订阅、请求 REST 或自动付费补查。`max_age` 单位为秒。检查 `usable` 后再消费 `data`。可能的原因包括未订阅、等待确认、等待首帧、拒绝、断线、`stale`、`source_unknown`、`clock_skew` 和 `snapshot`。Pulse 在要求源时间年龄时会报告未知。期权报价还需检查买卖两侧是否为 `None`。重复快照、收包时间和心跳均不能刷新源时间。

- `api.feed.status()` 暴露连接数、每个标的的状态和读者数、最近心跳、内容时间、接收时间和缺口数。无成交时可能没有推送。最新成交只代表本地观察，不能据此推断官方最新价格。
- 逐项处理 `subscribed`、`subscribe_rejected`、`unsubscribed` 和模式变化。临时容量不足或不可用会延后重试。过期、限制或无权限时检查原因。全部被拒绝会结束该订阅。遇到 `4409` 时检查同账户已有进程，避免反复抢连。
- 共享 feed 在发现中断时发本地 `gap` 并使当前值失效。重连后逐标的等待确认和新数据。`complete` 仅表示本次订阅以来未发现中断且有当前值，Flow 恒为假。新帧可恢复当前值，旧缺口计数保留。Heatmap、Pulse 可能合法跳号。服务端可能合并报价。没有自动重放或无损保证。
- Flow 同一连接只允许一个共同过滤范围。仅有一个读者时可 `await reader.replace_filter({"tickers": ["SPX"]})`，确认后切换，被拒绝时旧范围继续有效。`api.feed.flow_rows(lambda row: row["ticker"] == "SPX")` 只筛选最近观察到的至多 1,000 条订单，按 `session_date` 和 `aggregate_id` 整行替换。中断、`resync` 或换范围会清空。通过 `flow_evicted` 查看累计淘汰数。
- 如需补查，按标的保存已处理的源时间或稳定 ID，在独立预算下显式查询可比历史。相同时间、价格和数量的两笔成交都可能真实存在。缺少可比历史或可靠身份时保留缺口说明。

## 4. 给本机其他进程或浏览器供数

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

这里的 `ready` 是应用创建的 `asyncio.Future`，`stop` 是 `asyncio.Event`。仅需一个频道时可直接用 `api.feed.serve_local("pulse", tickers=["SPY"])`。同频道同指标的标的放在一起。入口按需启动，绑定 `127.0.0.1` 的随机端口。它会持有选定订阅直到退出，共用已有上游连接。

- 通过受控的本机通道私下交给读者 URL 和一次会话有效的 `server.token`。Nightwatch Key 留在持钥进程。不要把本机令牌放到 URL、前端源码、日志或提示词中。关闭后原令牌作废。不要向公网转发。
- 连接 `server.ws_url` 之后，5 秒内将本机令牌作为第一条纯文本消息发送，随后逐条接收 JSON 事件。浏览器必须显式允许本机页面的精确 Origin。一个频道失败会发带频道和错误码的 `error`，其他频道继续。读者不能修改订阅或发起远端请求。
- 原生进程可对 `server.http_url` 发送带 `Authorization: Bearer <本机令牌>` 的 GET。单范围响应含 `channel`、可选 `metric` 和按标的或合约组织的 `items`。多个范围放在 `channels` 列表。每项包含 `usable`、`reason`、`source_at`、`age_seconds`、`mode`、`gaps` 和 `data`。HTTP 读取不启用跨域。浏览器请用 WS。
- 客户端断开、被终止或本机进程重启时，下游自行记录缺口。重新连接只能拿到当前状态或后续事件。只在账户持有人的授权范围内使用数据。

## 5. 控制并发和点数

`AsyncClient` 默认总并发 5、每分钟 60 次、排队上限 128，Flow 同时最多一次。可通过 `concurrency`、`rpm`、`max_queue` 调整本机上限。显式 `await api.check(compact=True)` 会应用账户返回的限制。服务端限流头和 429 仍然有效。用 `api.request_status()` 查看并发、排队和冷却时间。需要高频读取同一状态时优先读本机 `latest`。

同一异步客户端、同一预算内同时发出的相同 GET 可以共用一次上游请求，单个等待者取消不会影响其他等待者。`deadline` 限制一次异步调用的总秒数，含排队、请求和重试等待。`timeout` 限制网络操作，`max_wait` 限制单次调用的重试等待。GET 和内部取流凭证可重试，普通 POST 只发送一次。断线和服务端错误默认最多重试三次。如果仍反复报 503，请先确认现在是否开盘，期货快照等盘中数据在休市时不可用。处理 `ApiError` 时读取 `code`、`retry_after`、`recoverable` 和 `request_id`。

`max_units` 和 `max_requests` 约束当前客户端。`api.agent(...)` 可进一步限制单个任务。每次实际请求都先预留点数，未知上限时严格预算拒绝。`api.budget.usage` 展示本机估计的使用量、在途和因超时等原因无法确认的占用。每页、重试和取凭证分别计入请求次数，凭证不扣行情点数。本机预算只覆盖经过该实例的调用。账户真实剩余额度以服务端为准。

固定费用按随包发布的计量规则预估。可用 `api.check(compact=True)` 刷新客户端已知的权限和权重（异步时加 `await`）。固定费取包内与已知线上权重中较高的值。计量公式涉及行数等变量而权重变化时，严格预算返回 `pricing_changed`，请重新核对价格并更新 SDK。离线预览无法发现尚未同步的变更。

例如 `futures.trades` 每五行计一点，不足五行向上取整，空页零点。默认一页上限 200 行，预留 40 点。预算三点时传 `limit=15`，若实际返回六行就计两点。Agent 的 `max_rows` 仅控制展示条数，不能代替请求参数 `limit`。

HTTP 和 WebSocket 按目标地址选择代理，优先使用对应的 `HTTP_PROXY` 或 `HTTPS_PROXY`，尊重 `NO_PROXY`。仅配置 SOCKS 时，所用传输库需要额外的 SOCKS 支持。
