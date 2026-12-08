# QMT market-data bridge

`QMT_SERVICE.py` runs inside the QMT Windows strategy runtime. The main AlphaForge process connects to its HTTP/WebSocket service. This directory is a Git submodule; pushing its commit updates source control only, never the Windows QMT process.

## Generic read-only data API (`generic-call-1`)

Both routes below require the existing `X-Token`. Start with `GET /api/capabilities`: `api_version`, `allow_rule`, `caps` and the sorted `allowed_functions` describe **this running ContextInfo**, not every function in the vendor manuals. A 404 here means the Windows model has not been upgraded.

`POST /api/data/call` accepts a JSON object with `fn`, optional `args` (array, default `[]`) and optional `kwargs` (object, default `{}`). Only callable methods **on ContextInfo** matching `^get_[a-z0-9_]+$` are eligible. Names containing `order`, `trade`, `account`, `deal`, `position`, `pass`, `cancel`, `money`, `credit` or `smart_algo` are denied, as are explicitly listed account/strategy readers (e.g. `get_holding`, `get_debt_contract`, `get_new_purchase_limit`, `get_result_records`; see `allow_rule.denied_names` for the exact list). No globals, dotted attribute traversal, property access, or order submission. Trading and account operations keep their dedicated endpoints.

Example: read one symbol's local tick cache **without subscribing**:

```json
{"fn":"get_market_data_ex","args":[[],["600000.SH"],"tick","20250102000000","20250102235959",-1,"none",false,false]}
```

A success is `{"fn":"get_market_data_ex","result":...}`. A legitimate native `None` is JSON `null`; a native exception is HTTP 500, not a successful empty result. Arguments must be JSON with finite numbers; the request body is limited to 64 KiB and the serialized result envelope to 16 MiB. On 413 page by time range or symbol list rather than retrying the same payload.

History bounds apply to positional **and** named arguments. Use ContextInfo's parameter names/layouts, not xtdata's. Supply explicit QMT symbols; `get_history_data` uses the actual model universe. Use named arguments for opaque native signatures if the bridge can't identify positional bounds. A period reader that cannot be bounded is refused. Generic calls cannot opt into subscriptions or downloads. `get_market_data_ex` always reads locally (`subscribe=false`). The [QMT FAQ](https://dict.thinktrader.net/innerApi/question_answer.html) notes that legacy `get_market_data` auto-subscribes **without a releasable subscription ID**. The generic route therefore omits/refuses it unless the runtime exposes an explicit `subscribe` switch that the bridge can pin to `false`; use `_ex` instead. The dedicated legacy route is unchanged.

| Call period | Max symbols | Time window (Beijing time) | Positive count limit |
|---|---:|---|---:|
| `1d` | 20 | 366 days | 366 |
| `1m`, `5m` | 5 | 7 days | 2000 |
| `tick` and everything else (including `follow` and Level 2) | 5 | Explicit start and end on the **same date** | 2000 |

`count=-1` reads the whole bounded interval and always requires both timestamps (`YYYYMMDD` or `YYYYMMDDhhmmss`). Daily and 1m/5m calls may alternatively request a bounded positive count. For `get_local_data`, use `count=-1` with a start date (a positive count reads backwards from the end, not necessarily within the supplied range); for `get_trading_dates`, a start date requires an end date. Legacy data routes remain available.

`POST /api/data/download` still takes `{client_id, symbols, period, start_time, end_time}` and returns the existing 202 job. Use 14-digit Beijing timestamps, wait for success with `GET /api/data/download?id=...`, then read the local cache. `period` must match `^[0-9a-z]+$`; native QMT support and account entitlement determine whether a job succeeds. Page `1d` downloads at 366 days; `1m`, `3m`, `5m`, `15m`, `30m`, `60m`, `1h` at 7 days. For `tick`, `l2*` and other periods, each job must fit on one Beijing calendar date (no exchange holiday assumption). These are **time**, not symbol-batch limits on downloads. The shared fair queue, client IDs, cross-client deduplication, status polling and retention have not changed. Existing callers issuing longer jobs must page them before deploying this revision.

## Deploy a bridge revision on Windows

Bridge revisions that change the QMT data protocol must be switched as a coordinated pair with all project callers. There is no transparent mixed-version window: old callers with the new bridge lose manifest/automatic backfill and `history_data download=true` now returns 400; new callers with an old bridge get 404 for the download endpoint. Stop affected writers, deploy the bridge and update/reload callers together, then verify. Roll back the caller and bridge together as well.

1. Stop the existing QMT bridge strategy and back up its current `QMT_SERVICE.py`.
2. On the main project host, check out the approved revision and copy its `QMT_SERVICE.py` to the operator-approved transfer location:
   `git -C market/qmt show <commit>:QMT_SERVICE.py > QMT_SERVICE.py`
3. Transfer that file through the existing trusted operator channel. In the QMT Windows strategy editor, replace the current bridge script with this file, restore the operator's existing `ACCOUNT_ID`/`TOKEN` (source control deliberately retains placeholders), save it, then restart the QMT model. Preserve the editor's GBK encoding convention. Do not expose the QMT HTTP port to the public internet.
4. Verify the Windows bridge log shows the service is listening, then start/reload each project's QMT integration. Confirm configure/open/close logs identify the expected stable machine/project `client_id`, and that health shows the correct per-client connections, subscriptions and download counts as well as global realtime occupancy. Update all clients using the shared endpoint; its global realtime ceiling includes disconnected clients and retiring quotes during their grace period.
5. On failure, stop the new strategy and restore the saved script in the QMT editor; main-side `market/qmt` checkout does not restore a Windows deployment.

Download request state is memory-only. Restarting the bridge loses queued and completed request IDs; GET then returns 404 and the caller should POST the request again. Native data already downloaded remains in QMT's local data store.

WebSocket configure selects account, order and deal event streams with `streams: ["account", "order", "deal"]`; the default is no account/order/deal push. An explicit `action: "account_status"` requests a one-shot status response only on that connection. Download `client_id` separates scheduling and query lists, not authorization: any holder of the shared token can query another client's ID. Tenant authorization requires a separately deployed token/service boundary and is not implemented here. Legacy WebSocket bar subscribe/unsubscribe actions now use the same global 1m/5m universe; custom tick/field/count subscriptions are not independent subscriptions (tick reads remain available over HTTP). Raw HTTP subscribe/unsubscribe endpoints return a conflict directing callers to WebSocket configure, so they cannot duplicate or cancel another client's managed quotes.

The bridge preserves account, order, factor, realtime-market and other existing HTTP APIs except the retired history-backfill protocol.

No Windows path, remote host or deployment API is configured in this repository, so transfer, QMT editor replacement and runtime verification remain operator actions.
