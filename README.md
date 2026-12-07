# Polymarket CLOB V2 Quant Engine

An asynchronous research engine that discovers liquid binary markets, shares an in-memory L2 book across three strategies, tracks inventory/PnL, and emits console plus rotating JSONL telemetry.

This remains a research scaffold. It is not a production execution guarantee or investment recommendation. The CLOB SDK is synchronous, so SDK calls are sent to worker threads; Gamma and public CLOB metadata use `httpx.AsyncClient`.

## Layout

- `polymarket_quant_engine.py`: orchestration, discovery, websocket handlers, strategies, risk and metrics.
- `engine_math.py`: orderbook, microprice, fee, skew and order-validation helpers.
- `tests/test_engine_math.py`: standard-library unit tests.
- `.env.example`: safe configuration template.
- `AUDIT.md`: code audit, changes, and remaining limitations.

## Setup and paper run

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
pip install -r requirements.txt
Copy-Item .env.example .env
python -m unittest discover -s tests -v
```

Paper mode is the default and needs no wallet credentials. Keep `DRY_RUN=true`; it reads live public Gamma/CLOB metadata and market WebSockets while simulating taker intents. The authenticated user stream remains disabled unless you opt in with `PAPER_USER_STREAM=true` and provide wallet credentials. That option keeps order submission simulated while exercising authenticated stream reconnect and account recovery. Start it with:

```powershell
python .\polymarket_quant_engine.py
```

Logs go to the console and `logs/execution.jsonl` (rotated at 10 MiB, five backups by default). The JSONL metrics include book update age, spread, estimated spread capture, fills per order intent, inventory skew, PnL and fees. Book update age is local receive-time staleness, not measured network transit latency.

## Strategies

1. **Binary sum arbitrage:** checks both best asks and subtracts both protocol taker-fee estimates before comparing net edge with `ARB_MIN_EDGE`. It submits two FOK orders in one batch request. A batch submission does not guarantee the two legs settle atomically; leg risk remains.
2. **External fair-value sniper:** accepts condition-ID keyed YES probabilities from `ExternalProbabilityProvider` / `ExternalFeedConnector`, rejects expired inputs, and checks edge after estimated taker fees. The sample odds connector is intentionally empty until connected to a licensed feed. The V2 Python client uses `OrderType.FAK` (fill available quantity and cancel the rest); it does not expose an `OrderType.IOC` enum.
3. **Inventory-skewed market maker:** uses fresh external fair value or YES-book size-weighted microprice, shifts the reservation price by net YES-minus-NO inventory, and posts two-sided GTC orders with `post_only=True`. It replaces a quote only after a one-tick move.

All strategies read the same in-memory orderbooks and portfolio. Dynamic tick size and minimum order size are taken from market metadata/book snapshots; orders fail closed if minimum-size metadata is unavailable or the price is not aligned to the current tick.

## Risk and account setup

Paper mode is enabled by default. For live submission only, configure `POLY_PRIVATE_KEY` and `POLY_FUNDER_ADDRESS` in the local `.env`; never commit real credentials. Set `DRY_RUN=false` only after independent review of fees, balance/allowances, order state recovery, and account reconciliation.

Configured guardrails include per-order notional, per-outcome and net inventory, stale-book quote pulls, and a daily loss breaker using realized plus conservative best-bid marked unrealized PnL. Live realized PnL and safety halts are checkpointed per funder wallet in `RISK_STATE_FILE` (default `state/risk_state.json`) and that directory is git-ignored. A daily-loss halt clears on a later-date restart; failed-trade or corrupted-account halts require manual reconciliation and state-file reset. Tracked resting maker buys count toward pending inventory exposure. At live startup, the engine loads open positions from Polymarket's Data API and refuses to enable strategies if open CLOB orders exist in a currently tracked market. During a user-stream outage, it pauses strategies, calls `cancel_all()`, and replays recent authenticated trade history before resuming. A later failed trade lifecycle event halts strategies for manual reconciliation. SIGINT/SIGTERM also cancel all open orders.

## Paper-trade checklist

1. Run `python -m unittest discover -s tests -v`.
2. Confirm `.env` still says `DRY_RUN=true`; wallet credentials are not needed for public-stream paper mode. For authenticated user-stream recovery, also set `PAPER_USER_STREAM=true` and provide `POLY_PRIVATE_KEY` plus `POLY_FUNDER_ADDRESS`.
3. Start `python .\polymarket_quant_engine.py` and confirm market discovery, book snapshots, and periodic `execution_metrics` JSONL records.
4. Confirm order-intent records show tick-aligned prices, minimum-size acceptance, fee-adjusted strategy edges and simulated status. Paper mode never calls `post_order`.
5. Interrupt with Ctrl+C and confirm the shutdown log reports order cancellation; in paper mode it logs that cancellation would occur.

The engine is not live-validated here. Startup position data comes from the public Data API and is not a substitute for on-chain/account reconciliation; the daily PnL checkpoint does not rebuild activity performed outside this process, and the snapshot remains a current-position view rather than a full account ledger. Verify wallet balances and allowances, monitor settlement finality, and compare fee/PnL estimates against confirmed account trades before live use.
