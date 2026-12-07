"""Async Polymarket CLOB V2 research engine.

This is a conservative reference implementation, not a promise of profitability.
The CLOB SDK is synchronous, so all its calls are moved to worker threads.
"""
from __future__ import annotations

import asyncio
import json
import logging
from logging.handlers import RotatingFileHandler
import math
import os
import signal
import time
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Protocol

import httpx
import websockets
from dotenv import load_dotenv
from engine_math import OrderBook, inventory_reservation_price, taker_fee_usdc, validate_order_values
from py_clob_client_v2 import (
    ClobClient,
    OrderArgs,
    OrderType,
    PartialCreateOrderOptions,
    PostOrdersArgs,
    Side,
    TradeParams,
)

load_dotenv()

# ---------------------------------------------------------------------------
# Runtime configuration. Keep DRY_RUN enabled until paper-trading is reviewed.
# ---------------------------------------------------------------------------
CHAIN_ID = 137
CLOB_HOST = "https://clob.polymarket.com"
GAMMA_URL = "https://gamma-api.polymarket.com/markets"
MARKET_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
USER_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
DATA_API_POSITIONS_URL = "https://data-api.polymarket.com/v2/positions"
RISK_STATE_FILE = os.getenv("RISK_STATE_FILE", "state/risk_state.json")
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() in {"1", "true", "yes", "on"}
PAPER_USER_STREAM = os.getenv("PAPER_USER_STREAM", "false").strip().lower() in {"1", "true", "yes", "on"}
MIN_LIQUIDITY_USDC = float(os.getenv("MIN_LIQUIDITY_USDC", "10000"))
MIN_VOLUME_24H_USDC = float(os.getenv("MIN_VOLUME_24H_USDC", "1000"))
MAX_USDC_PER_ORDER = float(os.getenv("MAX_USDC_PER_ORDER", "25"))
MAX_NET_INVENTORY = float(os.getenv("MAX_NET_INVENTORY", "100"))
MAX_DAILY_LOSS_USDC = float(os.getenv("MAX_DAILY_LOSS_USDC", "50"))
STALE_BOOK_TIMEOUT_SEC = float(os.getenv("STALE_BOOK_TIMEOUT_SEC", "30"))
ARB_MIN_EDGE = float(os.getenv("ARB_MIN_EDGE", "0.02"))
EXTERNAL_MIN_EDGE = float(os.getenv("EXTERNAL_MIN_EDGE", "0.03"))
EXTERNAL_FAIR_MAX_AGE_SEC = float(os.getenv("EXTERNAL_FAIR_MAX_AGE_SEC", "30"))
MAX_ACTIVE_MARKETS = max(1, int(os.getenv("MAX_ACTIVE_MARKETS", "50")))
METRICS_INTERVAL_SEC = max(1.0, float(os.getenv("METRICS_INTERVAL_SEC", "10")))
JSONL_LOG_PATH = os.getenv("JSONL_LOG_PATH", "logs/execution.jsonl")
SKEW_FACTOR = float(os.getenv("SKEW_FACTOR", "0.001"))
QUOTE_SIZE = float(os.getenv("QUOTE_SIZE", "5"))
MIN_QUOTE_SPREAD = float(os.getenv("MIN_QUOTE_SPREAD", "0.02"))
DISCOVERY_INTERVAL_SEC = 300
STRATEGY_INTERVAL_SEC = 0.25
WS_PING_INTERVAL_SEC = 10
MAX_RECONNECT_DELAY_SEC = 60
LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

logging.basicConfig(
    level=getattr(logging, LOG_LEVEL, logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s | %(message)s",
)
LOG = logging.getLogger("polymarket_quant_engine")


class JsonLineFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "timestamp": self.formatTime(record, "%Y-%m-%dT%H:%M:%S"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        event = getattr(record, "event", None)
        if isinstance(event, dict):
            payload.update(event)
        return json.dumps(payload, separators=(",", ":"), default=str)


def configure_jsonl_logging() -> None:
    if any(isinstance(handler, RotatingFileHandler) for handler in LOG.handlers):
        return
    directory = os.path.dirname(JSONL_LOG_PATH)
    if directory:
        os.makedirs(directory, exist_ok=True)
    handler = RotatingFileHandler(
        JSONL_LOG_PATH,
        maxBytes=max(1024, int(os.getenv("JSONL_LOG_MAX_BYTES", "10485760"))),
        backupCount=max(1, int(os.getenv("JSONL_LOG_BACKUPS", "5"))),
        encoding="utf-8",
    )
    handler.setFormatter(JsonLineFormatter())
    LOG.addHandler(handler)


configure_jsonl_logging()


def _json_list(value: Any) -> list[Any]:
    """Gamma sometimes returns array fields as JSON-encoded strings."""
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except json.JSONDecodeError:
            return []
    return value if isinstance(value, list) else []


def _number(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
        return result if math.isfinite(result) else default
    except (TypeError, ValueError):
        return default


@dataclass(slots=True)
class Market:
    condition_id: str
    yes_token: str
    no_token: str
    tick_size: Decimal
    question: str = ""
    liquidity_usdc: float = 0.0
    volume_24h_usdc: float = 0.0
    min_order_size: Decimal | None = None
    fee_rate: float | None = None
    fee_exponent: float | None = None
    fee_info_loaded: bool = False

    @property
    def token_ids(self) -> tuple[str, str]:
        return self.yes_token, self.no_token


class GammaScanner:
    """Fetch active binary CLOB markets and retain sufficiently liquid ones."""

    def __init__(self, client: httpx.AsyncClient) -> None:
        self.client = client

    async def scan(self) -> list[Market]:
        output: list[Market] = []
        offset = 0
        while True:
            response = await self.client.get(
                GAMMA_URL,
                params={"active": "true", "closed": "false", "limit": 500,
                        "offset": offset, "order": "volume24hr", "ascending": "false"},
            )
            response.raise_for_status()
            rows = response.json()
            if not isinstance(rows, list) or not rows:
                break
            for row in rows:
                tokens = _json_list(row.get("clobTokenIds"))
                if len(tokens) != 2:
                    continue
                liquidity = _number(row.get("liquidityClob", row.get("liquidityNum", row.get("liquidity"))))
                volume = _number(row.get("volume24hr", row.get("volume24hrClob")))
                if liquidity < MIN_LIQUIDITY_USDC or volume < MIN_VOLUME_24H_USDC:
                    continue
                try:
                    tick = Decimal(str(row.get("orderPriceMinTickSize", row.get("minimum_tick_size", "0.01"))))
                    if tick <= 0 or tick >= 1:
                        continue
                    condition_id = str(row.get("conditionId") or "")
                    if not condition_id:
                        continue
                    output.append(Market(
                        condition_id=condition_id,
                        yes_token=str(tokens[0]),
                        no_token=str(tokens[1]),
                        tick_size=tick,
                        question=str(row.get("question") or ""),
                        liquidity_usdc=liquidity,
                        volume_24h_usdc=volume,
                        min_order_size=(
                            Decimal(str(row.get("orderMinSize", row.get("minimum_order_size", row.get("min_order_size")))))
                            if row.get("orderMinSize", row.get("minimum_order_size", row.get("min_order_size"))) is not None
                            and _number(row.get("orderMinSize", row.get("minimum_order_size", row.get("min_order_size")))) > 0
                            else None
                        ),
                    ))
                except Exception as exc:
                    LOG.debug("Skipping malformed Gamma market: %s", exc)
            if len(rows) < 500:
                break
            offset += len(rows)
        LOG.info("Gamma scan found %d eligible binary markets; selecting top %d", len(output), MAX_ACTIVE_MARKETS)
        return output[:MAX_ACTIVE_MARKETS]


@dataclass(slots=True)
class Position:
    quantity: float = 0.0
    average_cost: float = 0.0


class Portfolio:
    """Track token inventory, fee-inclusive average cost, and mark-to-market PnL."""

    def __init__(self) -> None:
        self.positions: dict[str, Position] = {}
        self.realized_pnl = 0.0
        self.day_realized_pnl = 0.0
        self.unrealized_pnl = 0.0
        self.fees_paid = 0.0
        self.day = date.today()
        self.seen_trade_ids: set[str] = set()
        self.token_outcomes: dict[str, str] = {}

    @property
    def yes_inventory(self) -> float:
        return sum(p.quantity for token, p in self.positions.items() if self.token_outcomes.get(token) == "YES")

    @property
    def no_inventory(self) -> float:
        return sum(p.quantity for token, p in self.positions.items() if self.token_outcomes.get(token) == "NO")

    def net_for_market(self, market: Market) -> float:
        return self.positions.get(market.yes_token, Position()).quantity - self.positions.get(market.no_token, Position()).quantity

    def apply_fill(self, token_id: str, side: str, quantity: float, price: float, fee_usdc: float = 0.0) -> float:
        if date.today() != self.day:
            self.day, self.day_realized_pnl = date.today(), 0.0
        if quantity <= 0 or not 0 < price < 1 or fee_usdc < 0:
            return 0.0
        position = self.positions.setdefault(token_id, Position())
        qty = quantity
        realized = 0.0
        if side.upper() == "BUY":
            new_qty = position.quantity + qty
            position.average_cost = (
                position.quantity * position.average_cost + qty * price + fee_usdc
            ) / new_qty if new_qty else 0.0
            position.quantity = new_qty
        else:
            sold = min(qty, position.quantity)
            if sold <= 0:
                return 0.0
            allocated_fee = fee_usdc * sold / qty
            realized = sold * (price - position.average_cost) - allocated_fee
            position.quantity -= sold
            if position.quantity <= 1e-9:
                position.quantity, position.average_cost = 0.0, 0.0
            fee_usdc = allocated_fee
        self.fees_paid += fee_usdc
        self.realized_pnl += realized
        self.day_realized_pnl += realized
        return realized

    def revalue(self, marks: dict[str, float]) -> float:
        if date.today() != self.day:
            self.day, self.day_realized_pnl = date.today(), 0.0
        self.unrealized_pnl = sum(
            position.quantity * (marks.get(token, 0.0) - position.average_cost)
            for token, position in self.positions.items()
        )
        return self.unrealized_pnl


@dataclass(slots=True)
class TrackedOrder:
    order_id: str
    token_id: str
    side: str
    price: Decimal
    size: float
    created_at: float = field(default_factory=time.monotonic)


class RiskManager:
    def __init__(self, portfolio: Portfolio) -> None:
        self.portfolio = portfolio
        self.halted = False
        self.reason = ""

    def check_daily_loss(self, unrealized_pnl: float = 0.0) -> bool:
        total_day_pnl = self.portfolio.day_realized_pnl + unrealized_pnl
        if total_day_pnl <= -abs(MAX_DAILY_LOSS_USDC):
            self.halted, self.reason = True, "daily realized and unrealized loss limit reached"
        return self.halted

    def allows_buy(
        self,
        market: Market,
        token_id: str,
        price: float,
        size: float,
        pending_token_size: float = 0.0,
        pending_net: float = 0.0,
    ) -> bool:
        if self.halted or self.check_daily_loss(self.portfolio.unrealized_pnl) or price <= 0 or size <= 0:
            return False
        if price * size > MAX_USDC_PER_ORDER + 1e-9:
            return False
        token_position = self.portfolio.positions.get(token_id, Position()).quantity
        if token_position + pending_token_size + size > MAX_NET_INVENTORY:
            return False
        signed_delta = size if token_id == market.yes_token else -size
        return abs(self.portfolio.net_for_market(market) + pending_net + signed_delta) <= MAX_NET_INVENTORY


class ExternalProbabilityProvider(Protocol):
    """Async provider that publishes fair YES probabilities keyed by condition ID."""
    async def run(self, publish: Any, stop: asyncio.Event) -> None: ...


# Retain the repository's earlier protocol name for existing connectors.
ExternalFeedConnector = ExternalProbabilityProvider


class ExampleOddsFeedConnector:
    """Minimal connector contract example; wire fetch_odds() to an odds vendor."""

    @staticmethod
    def vig_free_probability(decimal_odds_yes: float, decimal_odds_no: float) -> float:
        if decimal_odds_yes <= 1 or decimal_odds_no <= 1:
            raise ValueError("decimal odds must be greater than 1")
        p_yes, p_no = 1 / decimal_odds_yes, 1 / decimal_odds_no
        return p_yes / (p_yes + p_no)

    async def fetch_odds(self) -> dict[str, tuple[float, float]]:
        """Return condition_id -> (YES decimal odds, NO decimal odds)."""
        return {}

    async def run(self, publish: Any, stop: asyncio.Event) -> None:
        while not stop.is_set():
            try:
                for condition_id, (yes_odds, no_odds) in (await self.fetch_odds()).items():
                    await publish(condition_id, self.vig_free_probability(yes_odds, no_odds))
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("External feed poll failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=5)
            except TimeoutError:
                pass


class TradingEngine:
    def __init__(self, probability_provider: ExternalProbabilityProvider | None = None) -> None:
        self.probability_provider = probability_provider or ExampleOddsFeedConnector()
        self.markets: dict[str, Market] = {}
        self.books: dict[str, OrderBook] = {}
        self.token_market: dict[str, Market] = {}
        self.external_fair_yes: dict[str, tuple[float, float]] = {}
        self.metrics = {"orders": 0, "fills": 0, "spread_capture_sum": 0.0, "spread_capture_count": 0}
        self.portfolio = Portfolio()
        self.risk = RiskManager(self.portfolio)
        self.open_orders: dict[str, TrackedOrder] = {}
        self.stop_event = asyncio.Event()
        self.client: ClobClient | None = None
        self._http: httpx.AsyncClient | None = None
        self._market_resubscribe = asyncio.Event()
        self._user_resubscribe = asyncio.Event()
        self._user_stream_ready = asyncio.Event()
        self._user_stream_ever_connected = False
        self._last_user_trade_ts = int(time.time())
        self._risk_state_lock = asyncio.Lock()
        self._state_wallet = ""
        self._trading_started_at = time.monotonic()

    async def _sync_initial_positions(self) -> None:
        """Seed active account inventory before enabling any live strategy."""
        if self._http is None:
            raise RuntimeError("HTTP client is not initialized")
        user = os.getenv("POLY_FUNDER_ADDRESS", "").strip()
        if not user:
            raise RuntimeError("Live inventory sync requires POLY_FUNDER_ADDRESS")
        rows: list[dict[str, Any]] = []
        cursor: str | None = None
        seen_cursors: set[str] = set()
        while True:
            params: dict[str, Any] = {
                "user": user, "limit": 500, "filter_type": "TOKENS", "filter_amount": 0,
            }
            if cursor:
                params["cursor"] = cursor
            response = await self._http.get(DATA_API_POSITIONS_URL, params=params)
            response.raise_for_status()
            payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get("data"), list):
                raise RuntimeError("Polymarket v2 positions endpoint returned an invalid payload")
            page = payload["data"]
            if any(not isinstance(item, dict) for item in page):
                raise RuntimeError("Polymarket positions endpoint returned a malformed row")
            rows.extend(page)
            pagination = payload.get("pagination")
            if not isinstance(pagination, dict):
                raise RuntimeError("Polymarket positions response is missing pagination metadata")
            next_cursor = pagination.get("next_cursor")
            if not pagination.get("has_more") or not next_cursor:
                break
            cursor = str(next_cursor)
            if cursor in seen_cursors:
                raise RuntimeError("Polymarket positions pagination cursor repeated; refusing partial inventory")
            seen_cursors.add(cursor)
            if len(seen_cursors) >= 100:
                raise RuntimeError("Position pagination safety limit reached; refusing partial inventory")

        positions: dict[str, Position] = {}
        for row in rows:
            token = str(row.get("token_id", row.get("asset", row.get("asset_id", ""))))
            if not token:
                raise RuntimeError("Position row is missing its outcome token id")
            quantity = _number(row.get("current_size", row.get("size")), default=float("nan"))
            average_cost = _number(row.get("avg_price", row.get("avgPrice")), default=float("nan"))
            if (not math.isfinite(quantity) or not math.isfinite(average_cost)
                    or quantity < 0 or average_cost < 0 or average_cost > 1):
                raise RuntimeError(f"Invalid position values returned for token {token}")
            if quantity > 0:
                positions[token] = Position(quantity=quantity, average_cost=average_cost)

        if self.client is None:
            raise RuntimeError("Live inventory sync requires an authenticated CLOB client")
        open_orders = await self._sdk_call(self.client.get_open_orders)
        if not isinstance(open_orders, list) or any(not isinstance(order, dict) for order in open_orders):
            raise RuntimeError("CLOB open-orders endpoint returned an invalid payload")
        active_tokens = set(self.token_market)
        untracked = [
            order for order in open_orders
            if isinstance(order, dict)
            and str(order.get("asset_id", order.get("assetId", order.get("token_id", "")))) in active_tokens
        ]
        if untracked:
            raise RuntimeError(
                f"{len(untracked)} existing open order(s) touch active markets; cancel or reconcile them before live trading"
            )

        self.portfolio.positions = positions
        LOG.info("Initial account inventory synchronized: %d open token positions", len(positions))

    def _restore_risk_state(self, wallet: str) -> None:
        """Restore daily loss accounting and sticky halts for this funder wallet."""
        path = Path(RISK_STATE_FILE)
        self._state_wallet = wallet.lower()
        if not path.exists():
            return
        try:
            state = json.loads(path.read_text(encoding="utf-8"))
            if not isinstance(state, dict) or state.get("schema_version") != 1:
                raise ValueError("unsupported risk-state schema")
            if str(state.get("wallet", "")).lower() != self._state_wallet:
                raise ValueError("risk-state wallet does not match POLY_FUNDER_ADDRESS")
            stored_day = date.fromisoformat(str(state["day"]))
            realized = float(state.get("realized_pnl", 0.0))
            fees = float(state.get("fees_paid", 0.0))
            day_realized = float(state.get("day_realized_pnl", 0.0))
            if (not all(math.isfinite(value) for value in (realized, fees, day_realized))
                    or fees < 0):
                raise ValueError("risk-state contains non-finite or invalid accounting values")
            reason_value = state.get("risk_reason", "")
            halted_value = state.get("risk_halted", False)
            if not isinstance(reason_value, str) or not isinstance(halted_value, bool):
                raise ValueError("risk-state contains invalid halt fields")
            self.portfolio.realized_pnl = realized
            self.portfolio.fees_paid = fees
            self.portfolio.day = date.today()
            self.portfolio.day_realized_pnl = day_realized if stored_day == date.today() else 0.0
            reason = reason_value
            halted = halted_value
            if stored_day != date.today() and reason == "daily realized and unrealized loss limit reached":
                halted, reason = False, ""
            self.risk.halted, self.risk.reason = halted, reason
        except Exception as exc:
            raise RuntimeError(f"Cannot safely restore risk state from {path}: {exc}") from exc
        LOG.info(
            "Restored risk state for %s: day PnL %.4f; halted=%s",
            self._state_wallet, self.portfolio.day_realized_pnl, self.risk.halted,
        )

    def _write_risk_state(self, payload: dict[str, Any]) -> None:
        path = Path(RISK_STATE_FILE)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(path.name + ".tmp")
        with temporary.open("w", encoding="utf-8") as handle:
            json.dump(payload, handle, separators=(",", ":"), sort_keys=True)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)

    async def _persist_risk_state(self) -> None:
        if DRY_RUN:
            return
        if not self._state_wallet:
            raise RuntimeError("Risk-state wallet has not been initialized")
        async with self._risk_state_lock:
            payload = {
                "schema_version": 1,
                "wallet": self._state_wallet,
                "day": self.portfolio.day.isoformat(),
                "day_realized_pnl": self.portfolio.day_realized_pnl,
                "realized_pnl": self.portfolio.realized_pnl,
                "fees_paid": self.portfolio.fees_paid,
                "risk_halted": self.risk.halted,
                "risk_reason": self.risk.reason,
            }
            try:
                await asyncio.to_thread(self._write_risk_state, payload)
            except Exception as exc:
                self.risk.halted = True
                self.risk.reason = "persistent risk-state write failed"
                LOG.exception("Risk state could not be persisted; stopping live trading")
                await self._cancel_all()
                self.stop_event.set()
                raise RuntimeError("Risk-state persistence failed") from exc

    async def initialize_client(self) -> None:
        if DRY_RUN and not PAPER_USER_STREAM:
            LOG.info("DRY_RUN enabled; skipping authenticated CLOB client initialization")
            return
        private_key = os.getenv("POLY_PRIVATE_KEY", "").strip()
        funder = os.getenv("POLY_FUNDER_ADDRESS", "").strip()
        if not private_key or not funder:
            raise RuntimeError("Live mode requires POLY_PRIVATE_KEY and POLY_FUNDER_ADDRESS in .env")
        signature_type = int(os.getenv("POLY_SIGNATURE_TYPE", "2"))
        # SDK network methods are synchronous; derive L2 credentials off-loop.
        l1_client = ClobClient(CLOB_HOST, chain_id=CHAIN_ID, key=private_key,
                               signature_type=signature_type, funder=funder)
        creds = await asyncio.to_thread(l1_client.create_or_derive_api_key)
        self.client = ClobClient(CLOB_HOST, chain_id=CHAIN_ID, key=private_key, creds=creds,
                                 signature_type=signature_type, funder=funder)
        if not DRY_RUN:
            try:
                self._restore_risk_state(funder)
            except Exception:
                # Invalid or foreign risk state must never leave old live orders unattended.
                await self._cancel_all()
                raise
            # Check write access before any live strategy can become ready.
            await self._persist_risk_state()
        LOG.info("Derived CLOB L2 credentials for Polygon chain %d", CHAIN_ID)

    async def discover_forever(self) -> None:
        assert self._http is not None
        scanner = GammaScanner(self._http)
        while not self.stop_event.is_set():
            try:
                found = await scanner.scan()
                previous_markets = self.markets
                for market in found:
                    previous = previous_markets.get(market.condition_id)
                    if previous:
                        market.fee_rate = previous.fee_rate
                        market.fee_exponent = previous.fee_exponent
                        market.fee_info_loaded = previous.fee_info_loaded
                        if market.min_order_size is None:
                            market.min_order_size = previous.min_order_size
                await self._load_fee_metadata(found)
                old_tokens = set(self.token_market)
                self.markets = {m.condition_id: m for m in found}
                self.token_market = {token: market for market in found for token in market.token_ids}
                self.portfolio.token_outcomes = {
                    token: outcome for market in found
                    for token, outcome in ((market.yes_token, "YES"), (market.no_token, "NO"))
                }
                for token in self.token_market:
                    self.books.setdefault(token, OrderBook())
                new_tokens = set(self.token_market)
                # A market WS loop notices this and reconnects to update subscriptions.
                if old_tokens != new_tokens:
                    self._market_resubscribe.set()
                    self._user_resubscribe.set()
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Gamma discovery failed; keeping previous market set")
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=DISCOVERY_INTERVAL_SEC)
            except TimeoutError:
                pass

    async def _load_fee_metadata(self, markets: list[Market]) -> None:
        """Fetch public fee parameters asynchronously; taker strategies fail closed if unavailable."""
        assert self._http is not None
        semaphore = asyncio.Semaphore(8)

        async def fetch(market: Market) -> None:
            if market.fee_info_loaded:
                return
            async with semaphore:
                try:
                    response = await self._http.get(f"{CLOB_HOST}/clob-markets/{market.condition_id}")
                    response.raise_for_status()
                    payload = response.json()
                    fee_data = payload.get("fd") or {}
                    rate = _number(fee_data.get("r", 0.0), default=-1.0) if isinstance(fee_data, dict) else -1.0
                    exponent = _number(fee_data.get("e", 0.0), default=-1.0) if isinstance(fee_data, dict) else -1.0
                    if rate < 0 or exponent < 0:
                        raise ValueError("invalid CLOB fee metadata")
                    market.fee_rate = rate
                    market.fee_exponent = exponent
                    market.fee_info_loaded = True
                except Exception as exc:
                    LOG.warning("Fee metadata unavailable for %s: %s", market.condition_id, exc)

        await asyncio.gather(*(fetch(market) for market in markets))

    async def _heartbeat(self, ws: Any) -> None:
        while True:
            await asyncio.sleep(WS_PING_INTERVAL_SEC)
            await ws.send("PING")

    async def market_stream(self) -> None:
        delay = 1.0
        while not self.stop_event.is_set():
            try:
                tokens = list(self.token_market)
                if not tokens:
                    await asyncio.sleep(1)
                    continue
                async with websockets.connect(MARKET_WS, ping_interval=None, close_timeout=5) as ws:
                    await ws.send(json.dumps({"type": "market", "assets_ids": tokens, "custom_feature_enabled": True}))
                    delay = 1.0
                    heartbeat = asyncio.create_task(self._heartbeat(ws))
                    refresh = asyncio.create_task(self._market_resubscribe.wait())
                    receive: asyncio.Task[Any] | None = None
                    try:
                        while not self.stop_event.is_set():
                            receive = asyncio.create_task(ws.recv())
                            done, pending = await asyncio.wait({receive, refresh}, return_when=asyncio.FIRST_COMPLETED)
                            for task in pending:
                                if task is receive:
                                    task.cancel()
                            if refresh in done:
                                self._market_resubscribe.clear()
                                refresh = asyncio.create_task(self._market_resubscribe.wait())
                                break
                            message = receive.result()
                            if isinstance(message, bytes):
                                message = message.decode()
                            await self._handle_market_message(message)
                    finally:
                        pending_tasks = [task for task in (heartbeat, refresh, receive) if task is not None]
                        for task in pending_tasks:
                            if not task.done():
                                task.cancel()
                        await asyncio.gather(*pending_tasks, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("Market stream disconnected (%s); reconnecting in %.1fs", exc, delay)
                try:
                    await asyncio.wait_for(self.stop_event.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, MAX_RECONNECT_DELAY_SEC)

    async def _handle_market_message(self, raw: str) -> None:
        if raw.strip().upper() in {"PONG", "PING", ""}:
            return
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError:
            LOG.debug("Ignoring non-JSON market frame")
            return
        messages = decoded if isinstance(decoded, list) else [decoded]
        for event in messages:
            if not isinstance(event, dict):
                continue
            payload = event.get("payload") if isinstance(event.get("payload"), dict) else event
            kind = str(event.get("event_type") or event.get("type") or payload.get("event_type") or "").lower()
            if kind in {"market", "user"}:
                kind = str(payload.get("event_type") or payload.get("type") or "").lower()
            if kind == "book":
                token = str(payload.get("asset_id", payload.get("assetId", "")))
                market = self.token_market.get(token)
                if market:
                    tick = payload.get("tick_size", payload.get("tickSize"))
                    minimum = payload.get("min_order_size", payload.get("minOrderSize"))
                    self.books.setdefault(token, OrderBook()).snapshot(
                        payload.get("bids", []), payload.get("asks", []),
                        tick_size=tick, min_order_size=minimum,
                    )
                    if tick is not None:
                        market.tick_size = Decimal(str(tick))
                    if minimum is not None and _number(minimum) > 0:
                        market.min_order_size = Decimal(str(minimum))
            elif kind == "price_change":
                changes = payload.get("price_changes", payload.get("priceChanges", payload.get("changes", [])))
                for change in changes:
                    token = str(change.get("asset_id", change.get("assetId", payload.get("asset_id", payload.get("assetId", "")))))
                    if token in self.token_market:
                        self.books.setdefault(token, OrderBook()).delta(
                            change.get("side", ""), change.get("price"), change.get("size")
                        )
            elif kind == "tick_size_change":
                token = str(payload.get("asset_id", payload.get("assetId", "")))
                market = self.token_market.get(token)
                new_tick = payload.get("new_tick_size", payload.get("newTickSize"))
                if market and new_tick is not None:
                    market.tick_size = Decimal(str(new_tick))
                    self.books.setdefault(token, OrderBook()).tick_size = market.tick_size

    async def user_stream(self) -> None:
        if DRY_RUN and self.client is None:
            LOG.info("DRY_RUN enabled; authenticated user stream is disabled (set PAPER_USER_STREAM=true to opt in)")
            self._user_stream_ready.set()
            await self.stop_event.wait()
            return
        if self.client is None or self.client.creds is None:
            raise RuntimeError("Authenticated user stream requires an initialized CLOB client")
        creds = self.client.creds
        delay = 1.0
        while not self.stop_event.is_set():
            try:
                while not self.markets and not self.stop_event.is_set():
                    await asyncio.sleep(0.25)
                if self.stop_event.is_set():
                    return
                if not self._user_stream_ever_connected:
                    await self._sync_initial_positions()
                condition_ids = list(self.markets)
                async with websockets.connect(USER_WS, ping_interval=None, close_timeout=5) as ws:
                    await ws.send(json.dumps({
                        "type": "user", "markets": condition_ids,
                        "assets_ids": [], "initial_dump": True,
                        "auth": {"apiKey": creds.api_key, "secret": creds.api_secret,
                                 "passphrase": creds.api_passphrase},
                    }))
                    if self._user_stream_ever_connected:
                        await self._recover_user_stream_gap()
                    self._user_stream_ready.set()
                    self._user_stream_ever_connected = True
                    delay = 1.0
                    heartbeat = asyncio.create_task(self._heartbeat(ws))
                    refresh = asyncio.create_task(self._user_resubscribe.wait())
                    receive: asyncio.Task[Any] | None = None
                    try:
                        while not self.stop_event.is_set():
                            receive = asyncio.create_task(ws.recv())
                            done, pending = await asyncio.wait({receive, refresh}, return_when=asyncio.FIRST_COMPLETED)
                            for task in pending:
                                if task is receive:
                                    task.cancel()
                            if refresh in done:
                                self._user_resubscribe.clear()
                                self._user_stream_ready.clear()
                                refresh = asyncio.create_task(self._user_resubscribe.wait())
                                break
                            message = receive.result()
                            if isinstance(message, bytes):
                                message = message.decode()
                            await self._handle_user_message(message)
                    finally:
                        pending_tasks = [task for task in (heartbeat, refresh, receive) if task is not None]
                        for task in pending_tasks:
                            if not task.done():
                                task.cancel()
                        await asyncio.gather(*pending_tasks, return_exceptions=True)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                was_ready = self._user_stream_ready.is_set()
                self._user_stream_ready.clear()
                if was_ready and not self.stop_event.is_set():
                    LOG.error("Authenticated stream lost; pausing strategies and cancelling orders before recovery")
                    await self._cancel_all()
                LOG.warning("User stream disconnected (%s); reconnecting in %.1fs", exc, delay)
                try:
                    await asyncio.wait_for(self.stop_event.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, MAX_RECONNECT_DELAY_SEC)

    async def _recover_user_stream_gap(self) -> None:
        """Replay authenticated trade history missed while the user WS was down."""
        if self.client is None:
            raise RuntimeError("Cannot recover user stream without the authenticated client")
        after = max(0, self._last_user_trade_ts - 2)
        trades = await self._sdk_call(self.client.get_trades, TradeParams(after=after))
        if not isinstance(trades, list):
            raise RuntimeError("CLOB trade-history response was not a complete list")
        def trade_time(trade: dict[str, Any]) -> int:
            return int(_number(trade.get("timestamp", trade.get("match_time", 0))))
        for trade in sorted((item for item in trades if isinstance(item, dict)), key=trade_time):
            # REST trade rows may omit the websocket event discriminator.
            trade.setdefault("event_type", "TRADE")
            await self._handle_user_message(json.dumps(trade))
        orders = await self._sdk_call(self.client.get_open_orders)
        if not isinstance(orders, list) or any(not isinstance(order, dict) for order in orders):
            raise RuntimeError("CLOB open-orders recovery returned an invalid payload")
        active_tokens = set(self.token_market)
        def tracked_market_orders(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return [
                order for order in items
                if str(order.get("asset_id", order.get("assetId", order.get("token_id", "")))) in active_tokens
            ]
        active_ids = {
            str(order.get("id", order.get("orderID", order.get("order_id", ""))))
            for order in orders
        }
        known_ids = {tracked.order_id for tracked in self.open_orders.values()}
        unresolved = [
            order for order in tracked_market_orders(orders)
            if str(order.get("id", order.get("orderID", order.get("order_id", "")))) not in known_ids
        ]
        if unresolved:
            # Unexpected orders are unsafe; clear the account and verify before strategies resume.
            if DRY_RUN:
                raise RuntimeError(
                    f"{len(unresolved)} untracked active-market order(s) appeared during paper mode; strategies stay paused"
                )
            await self._sdk_call(self.client.cancel_all)
            orders = await self._sdk_call(self.client.get_open_orders)
            if not isinstance(orders, list) or any(not isinstance(order, dict) for order in orders):
                raise RuntimeError("CLOB open-orders recovery returned an invalid payload after cancel_all")
            remaining = tracked_market_orders(orders)
            if remaining:
                raise RuntimeError(
                    f"{len(remaining)} active-market order(s) remain after cancel_all; strategies stay paused"
                )
            self.open_orders.clear()
            active_ids = {
                str(order.get("id", order.get("orderID", order.get("order_id", ""))))
                for order in orders
            }
        self.open_orders = {key: order for key, order in self.open_orders.items() if order.order_id in active_ids}
        LOG.info("User stream recovered: replayed %d recent trades; retained %d tracked orders",
                 len(trades), len(self.open_orders))

    async def _handle_user_message(self, raw: str) -> None:
        if raw.strip().upper() in {"PONG", "PING", ""}:
            return
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError:
            return
        events = decoded if isinstance(decoded, list) else [decoded]
        for outer in events:
            if not isinstance(outer, dict):
                continue
            event = outer.get("payload") if isinstance(outer.get("payload"), dict) else outer
            raw_type = str(outer.get("event_type") or outer.get("type") or "").lower()
            if raw_type in {"user", "trade", "order"}:
                event_type = str(event.get("event_type") or event.get("type") or raw_type).upper()
            else:
                event_type = str(event.get("event_type") or raw_type).upper()
            if event_type == "ORDER":
                oid = str(event.get("id", event.get("order_id", event.get("orderId", ""))))
                status = str(event.get("status", "")).upper()
                event_kind = str(event.get("orderEventType", event.get("order_event_type", ""))).upper()
                if oid and (status in {"CANCELED", "CANCELLED", "MATCHED", "FILLED"} or event_kind == "CANCELLATION"):
                    self.open_orders = {key: value for key, value in self.open_orders.items() if value.order_id != oid}
                continue
            if event_type != "TRADE":
                continue

            trade_id = str(event.get("id", event.get("trade_id", event.get("tradeId", ""))))
            timestamp = int(_number(event.get("timestamp", event.get("match_time", 0))))
            if timestamp > 0:
                self._last_user_trade_ts = max(self._last_user_trade_ts, timestamp)
            status = str(event.get("status", "")).upper().replace("TRADE_STATUS_", "")
            if not trade_id:
                LOG.warning("Ignoring user trade event without an id")
                continue
            if status == "FAILED":
                self.risk.halted = True
                self.risk.reason = f"trade {trade_id or 'unknown'} failed after matching; reconcile account state"
                LOG.critical("User trade failed; stopping strategies and cancelling orders: %s", trade_id)
                await self._persist_risk_state()
                await self._kill_switch()
                continue
            if status not in {"MATCHED", "MATCHED_NOT_BROADCASTED", "MINED", "CONFIRMED"}:
                continue
            if trade_id and trade_id in self.portfolio.seen_trade_ids:
                continue

            trader_side = str(event.get("traderSide", event.get("trader_side", ""))).upper()
            maker_orders = event.get("makerOrders", event.get("maker_orders")) or []
            fills: list[tuple[dict[str, Any], bool]]
            if trader_side == "MAKER" and maker_orders:
                fills = [(fill, False) for fill in maker_orders if isinstance(fill, dict)]
            else:
                fills = [(event, True)]

            for fill, is_taker in fills:
                token = str(fill.get("asset_id", fill.get("assetId", fill.get("token_id", event.get("asset_id", event.get("assetId", ""))))))
                market = self.token_market.get(token)
                if market is None:
                    continue
                side = str(fill.get("side", event.get("side", "BUY"))).upper()
                quantity = _number(fill.get("matched_amount", fill.get("matchedAmount", fill.get("size", event.get("size", 0)))))
                price = _number(fill.get("price", event.get("price", 0)))
                if quantity <= 0 or not 0 < price < 1:
                    continue
                fee = 0.0
                if is_taker:
                    if market.fee_info_loaded:
                        fee = taker_fee_usdc(quantity, price, market.fee_rate or 0.0, market.fee_exponent or 0.0)
                    else:
                        fee_bps = _number(event.get("feeRateBps", event.get("fee_rate_bps", 0)))
                        fee = round(quantity * price * fee_bps / 10000, 5)
                pnl = self.portfolio.apply_fill(token, side, quantity, price, fee)
                self.metrics["fills"] += 1
                book = self.books.get(token)
                mark = book.microprice if book and book.microprice is not None else price
                capture = quantity * ((mark - price) if side == "BUY" else (price - mark))
                self.metrics["spread_capture_sum"] += capture
                self.metrics["spread_capture_count"] += 1
                LOG.info(
                    "User fill %s %.4f @ %.4f; fee %.5f; realized PnL %.4f",
                    side, quantity, price, fee, pnl,
                    extra={"event": {"event": "fill", "token_id": token, "quantity": quantity, "price": price, "fee_usdc": fee}},
                )
            if trade_id:
                self.portfolio.seen_trade_ids.add(trade_id)
            loss_limit_hit = self.risk.check_daily_loss(self.portfolio.unrealized_pnl)
            await self._persist_risk_state()
            if loss_limit_hit:
                await self._kill_switch()

    async def publish_external_fair(self, condition_id: str, probability: float) -> None:
        if 0.0 < probability < 1.0 and condition_id in self.markets:
            self.external_fair_yes[condition_id] = (probability, time.monotonic())

    def _fresh_external_fair(self, condition_id: str) -> float | None:
        value = self.external_fair_yes.get(condition_id)
        if value is None:
            return None
        probability, updated_at = value
        if time.monotonic() - updated_at > EXTERNAL_FAIR_MAX_AGE_SEC:
            self.external_fair_yes.pop(condition_id, None)
            return None
        return probability

    def _pending_buy_exposure(self, market: Market, token_id: str) -> tuple[float, float]:
        token_pending = 0.0
        net_pending = 0.0
        for order in self.open_orders.values():
            if order.side != "BUY":
                continue
            if order.token_id == token_id:
                token_pending += order.size
            if order.token_id == market.yes_token:
                net_pending += order.size
            elif order.token_id == market.no_token:
                net_pending -= order.size
        return token_pending, net_pending

    def _allows_buy(self, market: Market, token_id: str, price: float, size: float) -> bool:
        pending_token, pending_net = self._pending_buy_exposure(market, token_id)
        return self.risk.allows_buy(market, token_id, price, size, pending_token, pending_net)

    def _fresh_top(self, token_id: str) -> tuple[tuple[Decimal, Decimal] | None, tuple[Decimal, Decimal] | None] | None:
        book = self.books.get(token_id)
        if not book or not book.is_fresh(STALE_BOOK_TIMEOUT_SEC):
            return None
        return book.best_bid, book.best_ask

    @staticmethod
    def _rounded(price: float, tick: Decimal, *, upward: bool) -> Decimal:
        value, unit = Decimal(str(price)), tick
        rounding = ROUND_CEILING if upward else ROUND_FLOOR
        return (value / unit).to_integral_value(rounding=rounding) * unit

    async def _sdk_call(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
        if self.client is None:
            raise RuntimeError("CLOB client has not been initialized")
        return await asyncio.to_thread(fn, *args, **kwargs)

    def _minimum_order_size(self, market: Market, token_id: str) -> Decimal | None:
        book = self.books.get(token_id)
        return (book.min_order_size if book else None) or market.min_order_size

    def _fee_usdc(self, market: Market, size: float, price: float) -> float | None:
        if not market.fee_info_loaded:
            return None
        return taker_fee_usdc(size, price, market.fee_rate or 0.0, market.fee_exponent or 0.0)

    def _validate_order(self, market: Market, token_id: str, price: float, size: float) -> str | None:
        minimum = self._minimum_order_size(market, token_id)
        return validate_order_values(price, size, market.tick_size, minimum, MAX_USDC_PER_ORDER)

    async def _submit_limit(self, market: Market, token_id: str, side: str, price: float,
                            size: float, order_type: Any, post_only: bool = False) -> Any:
        rejection = self._validate_order(market, token_id, price, size)
        if rejection:
            LOG.warning("Rejected %s order for %s: %s", side, token_id, rejection)
            return None
        args = OrderArgs(token_id=token_id, price=price, size=size,
                         side=Side.BUY if side == "BUY" else Side.SELL)
        payload = {"token_id": token_id, "side": side, "price": price, "size": size,
                   "order_type": str(order_type), "post_only": post_only,
                   "tick_size": str(market.tick_size), "market": market.condition_id}
        LOG.info("Order intent: %s", json.dumps(payload, sort_keys=True),
                 extra={"event": {"event": "order_intent", **payload}})
        self.metrics["orders"] += 1
        if DRY_RUN:
            # The simulation applies immediate taker fills only; maker orders remain virtual.
            if not post_only:
                fee = self._fee_usdc(market, size, price) or 0.0
                self.portfolio.apply_fill(token_id, side, size, price, fee)
                self.metrics["fills"] += 1
            return {"dry_run": True, "orderID": f"dry-{time.time_ns()}", "status": "simulated"}
        assert self.client is not None
        options = PartialCreateOrderOptions(tick_size=str(market.tick_size))
        return await self._sdk_call(self.client.create_and_post_order, args, options, order_type, post_only)

    async def _submit_fok_pair(self, market: Market, yes_price: float, no_price: float, size: float) -> Any:
        """Submit both FOK legs in one batch request; settlement is not guaranteed atomic."""
        for token_id, price in ((market.yes_token, yes_price), (market.no_token, no_price)):
            rejection = self._validate_order(market, token_id, price, size)
            if rejection:
                LOG.warning("Rejected FOK pair for %s: %s", market.condition_id, rejection)
                return None
        if not market.fee_info_loaded:
            LOG.debug("Skipping fee-sensitive FOK pair until fee metadata is available")
            return None
        intents = [
            OrderArgs(token_id=market.yes_token, price=yes_price, size=size, side=Side.BUY),
            OrderArgs(token_id=market.no_token, price=no_price, size=size, side=Side.BUY),
        ]
        LOG.info("Binary sum FOK pair: %s", json.dumps({"condition_id": market.condition_id,
                 "yes": {"price": yes_price, "size": size}, "no": {"price": no_price, "size": size}}, sort_keys=True))
        self.metrics["orders"] += 2
        if DRY_RUN:
            self.portfolio.apply_fill(market.yes_token, "BUY", size, yes_price, self._fee_usdc(market, size, yes_price) or 0.0)
            self.portfolio.apply_fill(market.no_token, "BUY", size, no_price, self._fee_usdc(market, size, no_price) or 0.0)
            self.metrics["fills"] += 2
            return {"dry_run": True, "status": "simulated_pair"}
        assert self.client is not None
        opts = PartialCreateOrderOptions(tick_size=str(market.tick_size))
        def send_batch() -> Any:
            assert self.client is not None
            signed = [self.client.create_order(arg, opts) for arg in intents]
            batch = [PostOrdersArgs(order=order, orderType=OrderType.FOK) for order in signed]
            return self.client.post_orders(batch)
        return await asyncio.to_thread(send_batch)

    @staticmethod
    def _order_id(response: Any) -> str:
        if isinstance(response, dict):
            return str(response.get("orderID", response.get("order_id", response.get("id", ""))))
        return ""

    async def strategy_binary_arbitrage(self) -> None:
        while not self.stop_event.is_set():
            try:
                if not self.risk.halted and self._user_stream_ready.is_set():
                    for market in list(self.markets.values()):
                        yes, no = self._fresh_top(market.yes_token), self._fresh_top(market.no_token)
                        if not yes or not no or not yes[1] or not no[1]:
                            continue
                        ya, na = yes[1], no[1]
                        if not market.fee_info_loaded:
                            continue
                        fee_per_pair = (self._fee_usdc(market, 1.0, float(ya[0])) or 0.0) + (self._fee_usdc(market, 1.0, float(na[0])) or 0.0)
                        net_edge = 1.0 - float(ya[0] + na[0]) - fee_per_pair
                        if net_edge < ARB_MIN_EDGE:
                            continue
                        size = min(float(ya[1]), float(na[1]), MAX_USDC_PER_ORDER / float(ya[0]), MAX_USDC_PER_ORDER / float(na[0]))
                        size = min(size, MAX_NET_INVENTORY)
                        if size <= 0 or not self._allows_buy(market, market.yes_token, float(ya[0]), size):
                            continue
                        if not self._allows_buy(market, market.no_token, float(na[0]), size):
                            continue
                        await self._submit_fok_pair(market, float(ya[0]), float(na[0]), size)
                await asyncio.sleep(STRATEGY_INTERVAL_SEC)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Binary arbitrage strategy error")
                await asyncio.sleep(1)

    async def strategy_external_sniper(self) -> None:
        while not self.stop_event.is_set():
            try:
                if not self.risk.halted and self._user_stream_ready.is_set():
                    for market in list(self.markets.values()):
                        fair = self._fresh_external_fair(market.condition_id)
                        if fair is None:
                            continue
                        for token_id, probability in ((market.yes_token, fair), (market.no_token, 1.0 - fair)):
                            book = self._fresh_top(token_id)
                            if not book or not book[1]:
                                continue
                            ask = book[1]
                            if not market.fee_info_loaded:
                                continue
                            net_edge = probability - float(ask[0]) - (self._fee_usdc(market, 1.0, float(ask[0])) or 0.0)
                            if net_edge < EXTERNAL_MIN_EDGE:
                                continue
                            size = min(float(ask[1]), MAX_USDC_PER_ORDER / float(ask[0]))
                            if not self._allows_buy(market, token_id, float(ask[0]), size):
                                continue
                            # py_clob_client_v2 exposes FAK, not IOC; FAK cancels any unfilled remainder.
                            await self._submit_limit(market, token_id, "BUY", float(ask[0]), size, OrderType.FAK)
                await asyncio.sleep(STRATEGY_INTERVAL_SEC)
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("External probability strategy error")
                await asyncio.sleep(1)

    async def strategy_market_maker(self) -> None:
        while not self.stop_event.is_set():
            try:
                if not self.risk.halted and self._user_stream_ready.is_set():
                    for market in list(self.markets.values()):
                        fair = self._fresh_external_fair(market.condition_id)
                        if fair is None:
                            yes_book = self.books.get(market.yes_token)
                            if yes_book and yes_book.is_fresh(STALE_BOOK_TIMEOUT_SEC):
                                fair = yes_book.microprice
                        if fair is None:
                            continue
                        net = self.portfolio.net_for_market(market)
                        reservation = inventory_reservation_price(fair, net, SKEW_FACTOR)
                        for token_id, token_fair in ((market.yes_token, reservation), (market.no_token, 1 - reservation)):
                            book = self._fresh_top(token_id)
                            if not book or not book[0] or not book[1]:
                                continue
                            bid, ask = book[0], book[1]
                            half = max(MIN_QUOTE_SPREAD / 2, float(ask[0] - bid[0]) / 2)
                            target_bid = self._rounded(min(token_fair - half, float(ask[0]) - float(market.tick_size)), market.tick_size, upward=False)
                            target_ask = self._rounded(max(token_fair + half, float(bid[0]) + float(market.tick_size)), market.tick_size, upward=True)
                            max_price = (Decimal("0.99") / market.tick_size).to_integral_value(rounding=ROUND_FLOOR) * market.tick_size
                            target_bid, target_ask = max(market.tick_size, target_bid), min(max_price, target_ask)
                            for side, target in (("BUY", target_bid), ("SELL", target_ask)):
                                key = f"{market.condition_id}:{token_id}:{side}"
                                current = self.open_orders.get(key)
                                if current and abs(current.price - target) < market.tick_size:
                                    continue
                                if current:
                                    await self._cancel_order(current.order_id)
                                    self.open_orders.pop(key, None)
                                if side == "BUY" and not self._allows_buy(market, token_id, float(target), QUOTE_SIZE):
                                    continue
                                quote_size = QUOTE_SIZE
                                if side == "SELL":
                                    held = self.portfolio.positions.get(token_id, Position()).quantity
                                    quote_size = min(QUOTE_SIZE, held)
                                    if quote_size <= 0:
                                        continue
                                response = await self._submit_limit(market, token_id, side, float(target), quote_size,
                                                                    OrderType.GTC, post_only=True)
                                oid = self._order_id(response)
                                if oid:
                                    self.open_orders[key] = TrackedOrder(oid, token_id, side, target, quote_size)
                await asyncio.sleep(max(0.5, STRATEGY_INTERVAL_SEC * 4))
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Market maker strategy error")
                await asyncio.sleep(1)

    async def _cancel_order(self, order_id: str) -> None:
        if not order_id:
            return
        if DRY_RUN:
            LOG.info("DRY_RUN cancel order %s", order_id)
            return
        assert self.client is not None
        await self._sdk_call(self.client.cancel, order_id)

    async def _kill_switch(self) -> None:
        if not self.risk.halted:
            return
        LOG.critical("KILL SWITCH: %s", self.risk.reason)
        await self._cancel_all()
        self.stop_event.set()

    async def _cancel_all(self) -> None:
        if DRY_RUN:
            LOG.warning("DRY_RUN: would cancel all open orders")
            self.open_orders.clear()
            return
        if self.client is not None:
            try:
                await self._sdk_call(self.client.cancel_all)
            except Exception:
                LOG.exception("Failed to cancel all orders")
        self.open_orders.clear()

    async def _cancel_tracked_orders(self) -> None:
        """Cancel only this process's tracked quotes during orderly shutdown."""
        for key, order in list(self.open_orders.items()):
            try:
                await self._cancel_order(order.order_id)
            except Exception:
                LOG.exception("Failed to cancel tracked quote %s", order.order_id)
            finally:
                self.open_orders.pop(key, None)

    async def _metrics_reporter(self) -> None:
        while not self.stop_event.is_set():
            try:
                now = time.monotonic()
                latencies: list[float] = []
                spreads: list[float] = []
                skews: list[float] = []
                for market in list(self.markets.values()):
                    net = self.portfolio.net_for_market(market)
                    skews.append(net * SKEW_FACTOR)
                    for token in market.token_ids:
                        book = self.books.get(token)
                        if book and book.is_fresh(STALE_BOOK_TIMEOUT_SEC, now):
                            latency = book.latency_ms(now)
                            spread = book.spread
                            if latency is not None:
                                latencies.append(latency)
                            if spread is not None:
                                spreads.append(spread)
                order_count = max(1, int(self.metrics["orders"]))
                fill_rate = self.metrics["fills"] / order_count
                capture_count = max(1, int(self.metrics["spread_capture_count"]))
                event = {
                    "event": "execution_metrics",
                    "active_markets": len(self.markets),
                    "book_update_age_ms_mean": sum(latencies) / max(1, len(latencies)),
                    "spread_mean": sum(spreads) / max(1, len(spreads)),
                    "estimated_spread_capture_usdc_mean": self.metrics["spread_capture_sum"] / capture_count,
                    "fills_per_order_intent": fill_rate,
                    "inventory_skew_mean": sum(skews) / max(1, len(skews)),
                    "yes_inventory": self.portfolio.yes_inventory,
                    "no_inventory": self.portfolio.no_inventory,
                    "realized_pnl": self.portfolio.realized_pnl,
                    "unrealized_pnl": self.portfolio.unrealized_pnl,
                    "fees_paid": self.portfolio.fees_paid,
                }
                LOG.info("Execution metrics", extra={"event": event})
            except asyncio.CancelledError:
                raise
            except Exception:
                LOG.exception("Metrics reporter failed")
            try:
                await asyncio.wait_for(self.stop_event.wait(), timeout=METRICS_INTERVAL_SEC)
            except TimeoutError:
                pass

    async def _stale_book_watchdog(self) -> None:
        while not self.stop_event.is_set():
            now = time.monotonic()
            stale = [token for token in self.token_market if not self.books.get(token) or not self.books[token].is_fresh(STALE_BOOK_TIMEOUT_SEC, now)]
            # Do not trip during initial connection/snapshot warm-up.
            if time.monotonic() - self._trading_started_at > STALE_BOOK_TIMEOUT_SEC and stale:
                LOG.error("Stale book circuit breaker: %d subscribed token books stale", len(stale))
                for key, order in list(self.open_orders.items()):
                    try:
                        await self._cancel_order(order.order_id)
                    except Exception:
                        LOG.exception("Failed to pull stale-book quote; retaining it for retry: %s", order.order_id)
                    else:
                        self.open_orders.pop(key, None)
            marks: dict[str, float] = {}
            for token in self.token_market:
                book = self.books.get(token)
                # Best bid is a conservative liquidation mark for long outcome inventory.
                marks[token] = float(book.best_bid[0]) if book and book.is_fresh(STALE_BOOK_TIMEOUT_SEC, now) and book.best_bid else 0.0
            self.portfolio.revalue(marks)
            if self.risk.check_daily_loss(self.portfolio.unrealized_pnl):
                await self._persist_risk_state()
                await self._kill_switch()
            await asyncio.sleep(1)

    async def shutdown(self) -> None:
        LOG.info("Shutdown requested; cancelling all CLOB orders")
        self.stop_event.set()
        await self._cancel_all()

    async def run(self) -> None:
        self._http = httpx.AsyncClient(timeout=httpx.Timeout(20.0, connect=10.0), headers={"User-Agent": "polymarket-quant-engine/0.1"})
        await self.initialize_client()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass
        connector = self.probability_provider
        tasks = [
            asyncio.create_task(self.discover_forever(), name="gamma-discovery"),
            asyncio.create_task(self.market_stream(), name="market-websocket"),
            asyncio.create_task(self.user_stream(), name="user-websocket"),
            asyncio.create_task(connector.run(self.publish_external_fair, self.stop_event), name="external-feed"),
            asyncio.create_task(self.strategy_binary_arbitrage(), name="strategy-arbitrage"),
            asyncio.create_task(self.strategy_external_sniper(), name="strategy-sniper"),
            asyncio.create_task(self.strategy_market_maker(), name="strategy-market-maker"),
            asyncio.create_task(self._stale_book_watchdog(), name="risk-watchdog"),
            asyncio.create_task(self._metrics_reporter(), name="metrics-reporter"),
        ]
        try:
            await self.stop_event.wait()
        finally:
            self.stop_event.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self._cancel_all()
            if self._http:
                await self._http.aclose()


async def main() -> None:
    engine = TradingEngine()
    try:
        await engine.run()
    except asyncio.CancelledError:
        await engine.shutdown()
        raise
    except KeyboardInterrupt:
        await engine.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass

