# Polymarket Quant Engine

An asynchronous Python 3.11+ research engine with Gamma market discovery, CLOB market and user WebSockets, an in-memory L2 book, and three independently scheduled strategy loops.

The engine is **paper mode by default**. It is an engineering scaffold, not a production execution guarantee or investment recommendation. Review event schemas and account configuration against current Polymarket documentation before use. The requested `py_clob_client_v2` package is currently marked deprecated by its upstream repository; this project keeps it because that was an explicit SDK constraint.

## Included

- `polymarket_quant_engine.py`: scanner, market and user streams, risk controls, strategies, inventory/PnL tracking, and shutdown.
- `requirements.txt`: V2 CLOB client, `httpx`, `websockets`, and dotenv.
- `.env.example`: safe configuration template.

## Setup

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
```

Paper mode is enabled by default and does not require wallet credentials. Keep `DRY_RUN=true` to use public market data and simulated order intents. The authenticated user stream and live order submission are disabled in this mode.

For live execution only, set `POLY_PRIVATE_KEY` and `POLY_FUNDER_ADDRESS` in `.env` using a dedicated wallet. Do not paste a private key into source code, terminal commands, issue reports, or GitHub. `POLY_FUNDER_ADDRESS` is the proxy wallet/funder associated with the account. Set `DRY_RUN=false` only after reviewing the code and risk controls.

Run:

```powershell
python polymarket_quant_engine.py
```

## Strategies and semantics

1. **Binary sum arbitrage:** observes both best asks, checks the edge, sizes to displayed top-of-book quantities and the per-order USDC cap, then submits both FOK legs in one CLOB batch request. A batch request is not a guarantee that both legs settle atomically; the engine cannot eliminate leg risk if venue matching/execution differs.
2. **External probability sniper:** the `ExternalFeedConnector` interface accepts condition-ID keyed fair YES probabilities. Signals older than `EXTERNAL_FAIR_MAX_AGE_SEC` are discarded. `ExampleOddsFeedConnector` shows vig removal from two decimal odds. Connect a real, licensed feed in `fetch_odds()`. The CLOB SDK exposes FAK (fill available quantity and cancel the remainder), which provides the requested IOC-style behavior; it does not expose an `IOC` enum.
3. **Inventory-skewed maker:** uses a fresh external probability when present, otherwise YES-book microprice; derives complementary NO fair value, rounds to the market tick, and keeps one virtual/resting bid and ask per outcome. Existing orders are replaced only after the target changes by at least one tick.

All SDK operations, including L1 credential derivation and trading/cancellation methods, run through `asyncio.to_thread` so synchronous SDK HTTP calls do not block the event loop. Public Gamma requests use `httpx.AsyncClient`. Market and user WebSockets have application-level `PING` frames every 10 seconds and exponential reconnect backoff.

## Paper-testing checklist

- [ ] Use a fresh copy of `.env.example`; verify `DRY_RUN=true` and never commit `.env`.
- [ ] Confirm the process discovers markets and receives book snapshots before evaluating strategies.
- [ ] Confirm logs show order intents with token, side, price, size, tick, order type, and post-only flag; dry-run must not call `post_order`.
- [ ] Exercise a synthetic two-sided odds feed and verify the vig-free probability, external edge threshold, and FAK intent.
- [ ] Check that maker quotes stay inside 0-1, respect the market tick and size limits, and only reprice after a tick move.
- [ ] Review inventory and simulated fills; then interrupt with Ctrl+C and confirm open quotes are cleared.
- [ ] Before live use, implement and independently verify venue-specific fill reconciliation, fee accounting, mark-to-market loss limits, subscription scale limits, stale-book fail-closed behavior, order state recovery, and alerting. DRY_RUN simulates taker fills and does not model queue position, partial fills, latency, fees, or settlement.

## Important limits

- `py_clob_client_v2` is synchronous and upstream now marks the package deprecated. The adapter isolates it from the async loop but cannot remove SDK limitations.
- The default odds connector intentionally returns no odds until wired to a provider.
- The simulated dry-run assumes taker fills at the observed quote and does not fill virtual maker orders.
- User WebSocket event interpretation and PnL accounting are best-effort scaffolding; reconcile positions and fills with the CLOB before any live deployment.
- Daily-loss tracking currently uses realized PnL. It does not include open-position mark-to-market losses or fees.

