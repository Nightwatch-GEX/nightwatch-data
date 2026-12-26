# Nightwatch Data

[English](README.md) · [API 参考](https://docs.yehangshe.com) · [接入指南](docs/integration.zh-CN.md) · [Agent 指南](src/nightwatch_data/GUIDE.md)

用 Python 查询美股、期权、期货、大单流和 Gamma 敞口（GEX）。自己的看板、分析工具和记录程序可以共享一个客户端。返回值保留 API 原有字段、单位和空值。

## 安装

需要 Python 3.9 或更高版本。运行一次即可，同步和异步都包含在内。

```bash
python -m pip install "https://github.com/Nightwatch-GEX/nightwatch-data/releases/download/v0.1.0/nightwatch_data-0.1.0-py3-none-any.whl"
```

官方安装包只在本仓库的 [Releases](https://github.com/Nightwatch-GEX/nightwatch-data/releases) 和 yehangshe.com 提供，SHA-256 校验码写在每个版本的说明里。本 SDK 没有发布到 PyPI，请不要运行 `pip install nightwatch-data`，用这个名字装到的不会是我们的包。

在[账户页](https://yehangshe.com/app/account/api)创建 Key，在负责连接的进程中设置环境变量 `GEX_API_KEY`。运行 `python -m nightwatch_data check --compact` 可免费检查账户和额度。

## 查询行情

```python
from nightwatch_data import Client

with Client(max_units=5) as api:
    reply = api.derived.dealer_gex_snapshot(ticker="SPY")
    print(reply["data"]["state"], reply["data"]["spot_usd"])
```

用合成数据演示，响应中的 `{"data": {"state": "fresh", "spot_usd": 500.25}}` 会打印 `fresh 500.25`。这里只列出读取的两个字段。`spot_usd` 为 `None` 时请显示缺失，不能当成零。

操作名来自配置时，可以写 `api.call("derived.dealer_gex_snapshot", ticker="SPY")`。两种写法共用包内目录，编辑器可提示参数和公开契约已声明的响应字段。也可以用 `get`、`request`、`pages`、`all_pages` 按路径请求，用 `stream` 按频道订阅。

## 接自己的实时看板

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

其他策略可以在同一客户端订阅相同的 SPY，按顺序接收批次。看板只保留最新值，读 `latest` 不会发请求。实时频道需要相应权限。收到 `gap` 或 `resync` 时须检查数据是否完整。详见[跨进程共享、断线处理与限额](docs/integration.zh-CN.md)。

期货看板用 `api.feed.subscribe("futures-trades", products=["ES"])` 跟随主力，按 `subscribed` 回执显示实际合约。`Client.stream(...)` 和看板读者可以用同一个客户端，共用连接。

## 让 Agent 先核算用量

```bash
python -m nightwatch_data guide
python -m nightwatch_data preview derived.dealer_gex_snapshot --params '{"ticker":"SPY"}' --max-units 1
```

以上命令可以离线使用，无需 Key。`preview` 显示缺失参数、本次点数上限和网关预检门槛。明确允许查询后，将 `preview` 换成 `call` 并给出点数上限。多次查询可在 Python 里复用 `api.agent(...)` 统一控制任务预算。详见[包内 Agent 指南](src/nightwatch_data/GUIDE.md)。

## 隐私与许可

HTTP 请求和 WebSocket 握手使用随安装包更新的版本标识，例如 `User-Agent: nightwatch-data/0.1.0`。没有单独的遥测请求，标识中不含设备 ID、程序名或提示词。

代码采用 [Apache 2.0](LICENSE) 许可，数据使用须遵守[服务条款](https://yehangshe.com/terms/)。本项目内容不构成投资建议。

[SDK 维护说明](docs/design.md) · [更新记录](CHANGELOG.md)
