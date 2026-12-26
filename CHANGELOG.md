# Changelog

## 0.1.0

First public release.

- Query US stocks, options, futures, options flow and gamma exposure (GEX) with `Client` or `AsyncClient`. Call operations by name, with typed methods or by path. Responses keep the API's field names, units and nulls.
- Subscribe to all ten streaming channels through `api.feed` or `Client.stream()`. Readers on one client share a connection. Interruptions are reported as `gap` events. Nothing is backfilled silently.
- Read the latest value locally with `api.feed.latest()`, which checks source time and connection state. Optionally share chosen subscriptions with other processes on the same machine.
- Set limits on units and requests. Costs are estimated from billing rules bundled with the package and cover retries and pages. The server's own accounting is authoritative.
- Let coding agents search, preview and run reviewed read-only queries. An offline guide ships with the package.
- HTTP and WebSocket connections respect destination-specific proxies and local exclusions.
- Requests identify the SDK version only. No separate telemetry is sent.

See the [integration guide](docs/integration.md) or the [中文接入指南](docs/integration.zh-CN.md).
