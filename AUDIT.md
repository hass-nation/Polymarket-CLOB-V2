# Repository audit and change summary

## Findings in the previous implementation

- The async design was partly sound: Gamma used `httpx.AsyncClient`, and synchronous V2 SDK methods already ran via `asyncio.to_thread`. No direct `requests` calls or heavy numerical workloads were present in the strategy loops.
- Both WebSocket loops already sent text `PING` frames every 10 seconds, ignored `PONG` on the market stream, and resubscribed from the current active IDs after reconnect. Pending receive tasks were cancelled but not awaited, and the user handler did not explicitly ignore PONG frames.
- Market book metadata contained a dynamic tick size but did not carry/validate the exchange minimum order size before signing. Tick changes updated the shared market, but generated order prices were not checked for exact tick alignment at the execution boundary.
- Arbitrage and sniper thresholds ignored protocol taker fees. Fill accounting did not include fees or unrealized PnL.
- The user event handler only understood legacy snake_case top-level fields. It applied a fill on any of MATCHED/MINED/CONFIRMED/RETRYING, then de-duplicated by trade ID, so later lifecycle changes—including FAILED—were ignored.
- The engine had no rotating JSONL log or periodic execution metrics. The sample external odds provider returns no data until a real provider is wired.
- `OrderType.IOC` is not part of the V2 Python client conventions in this repo. The client documents `FAK` as immediate partial fill with the remainder cancelled; this implementation retains that enum.

## Changes

- Added `engine_math.py` with a reusable L2 book, exact decimal tick checks, minimum-size/notional validation, inventory-skew math and V2 fee math.
- Added `tests/test_engine_math.py` for book snapshots/deltas, microprice, skew, tick alignment, order limits and fee calculations.
- Added bounded active market selection and asynchronous fee metadata loading. Taker strategies fail closed until fee metadata is available.
- Added pre-sign validation for limit and FOK orders. Book snapshots and tick-change events refresh tick/minimum-size metadata.
- Normalized legacy and payload-wrapped camelCase/snake_case WebSocket messages, awaited cancelled receive tasks, and deduplicated fills by trade ID. A later FAILED status now halts and cancels all orders so account state can be reconciled.
- Live startup seeds open positions from the public Data API v2 (`/v2/positions`, `token_id`, `current_size`, `avg_price`) and remains strategy-gated until authenticated user WebSocket setup succeeds. `PAPER_USER_STREAM=true` enables the same read-only stream/recovery path while `DRY_RUN=true` keeps all order intents simulated. It refuses startup when untracked orders exist in currently tracked markets.
- On user-stream loss, live strategies pause and the engine cancels all orders. After reconnect, recent authenticated trade history is replayed idempotently by trade ID and open orders are checked before strategies resume. Planned resubscriptions retain still-live quotes tracked by this process; unexpected active-market orders keep the engine paused.
- Added fee-inclusive average cost, realized/unrealized PnL, conservative best-bid marking, a daily loss breaker over realized plus unrealized PnL, and pending maker-buy exposure in inventory checks.
- Added rotating JSONL logs and periodic execution telemetry.
- Added an atomic, wallet-bound live risk-state checkpoint for realized daily PnL and safety halts. A corrupt or mismatched checkpoint fails closed; daily-loss halts clear only on a later-date restart, while failed-trade halts require manual reconciliation and state-file reset. The state directory is git-ignored.

## Remaining limits and assumptions

- The external probability connector is an interface/example only and returns no values by default.
- Fees and PnL are estimates based on public CLOB market fee metadata and user-stream events; reconcile them against confirmed account activity before live deployment.
- FOK batching does not remove leg risk. A later failed user trade halts the process but does not silently rewrite prior inventory; perform account reconciliation before restarting.
- Metrics report local book-update age, not true network transit latency. “Estimated spread capture” uses the current local microprice as a mark.
- `MAX_ACTIVE_MARKETS` defaults to 50 to bound subscriptions and metadata requests; tune only after checking venue limits and machine capacity.
- Position seeding depends on the Data API's current open-position view and is not a full ledger reconciliation. The daily PnL checkpoint only accounts for this engine's observed fills; activity outside the process is not reconstructed, and resolved/closed-position PnL is not rebuilt.
- Existing orders in active tracked markets deliberately block live startup instead of being cancelled or adopted. Orders in other markets are outside this engine's managed scope.
- A user-stream outage triggers account-wide `cancel_all()`. The trade-history replay repairs fills missed by this process, but cannot guarantee atomic two-leg FOK execution or reconcile an already FAILED trade; that still requires manual account reconciliation.
- The code has not been live-traded. Unit tests are supplied but have not been run in this turn.

## Primary references checked

- V2 Python client order types and synchronous API: https://github.com/Polymarket/py-clob-client-v2
- Polymarket user trade update schema and lifecycle: https://docs.polymarket.com/trading/realtime-order-updates
- Polymarket fee calculation and maker/taker treatment: https://docs.polymarket.com/trading/fees
- Polymarket market-book metadata and tick-size events: https://docs.polymarket.com/market-data/realtime-data
- Polymarket Data API v2 positions endpoint and response envelope: https://data-api.polymarket.com/v2/docs
