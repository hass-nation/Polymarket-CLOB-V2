"""Async Polymarket CLOB V2 research engine.

This is a conservative reference implementation, not a promise of profitability.
The CLOB SDK is synchronous, so all its calls are moved to worker threads.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import signal
import time
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from typing import Any, Protocol

import httpx
import websockets
from dotenv import load_dotenv
from py_clob_client_v2 import (
    ClobClient,
    OrderArgs,
    OrderType,
    PartialCreateOrderOptions,
    PostOrdersArgs,
    Side,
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
DRY_RUN = os.getenv("DRY_RUN", "true").strip().lower() in {"1", "true", "yes", "on"}
MIN_LIQUIDITY_USDC = float(os.getenv("MIN_LIQUIDITY_USDC", "10000"))
MIN_VOLUME_24H_USDC = float(os.getenv("MIN_VOLUME_24H_USDC", "1000"))
MAX_USDC_PER_ORDER = float(os.getenv("MAX_USDC_PER_ORDER", "25"))
MAX_NET_INVENTORY = float(os.getenv("MAX_NET_INVENTORY", "100"))
MAX_DAILY_LOSS_USDC = float(os.getenv("MAX_DAILY_LOSS_USDC", "50"))
STALE_BOOK_TIMEOUT_SEC = float(os.getenv("STALE_BOOK_TIMEOUT_SEC", "30"))
ARB_MIN_EDGE = float(os.getenv("ARB_MIN_EDGE", "0.02"))
EXTERNAL_MIN_EDGE = float(os.getenv("EXTERNAL_MIN_EDGE", "0.03"))
EXTERNAL_FAIR_MAX_AGE_SEC = float(os.getenv("EXTERNAL_FAIR_MAX_AGE_SEC", "30"))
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
                    ))
                except Exception as exc:
                    LOG.debug("Skipping malformed Gamma market: %s", exc)
            if len(rows) < 500:
                break
            offset += len(rows)
        LOG.info("Gamma scan found %d eligible binary markets", len(output))
        return output


@dataclass(slots=True)
class OrderBook:
    """Local L2 book. Price keys are decimals to preserve tick exactness."""
    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    updated_at: float = 0.0
    has_snapshot: bool = False

    def snapshot(self, bids: list[dict[str, Any]], asks: list[dict[str, Any]]) -> None:
        self.bids = {Decimal(str(x["price"])): Decimal(str(x["size"])) for x in bids if _number(x.get("size")) > 0}
        self.asks = {Decimal(str(x["price"])): Decimal(str(x["size"])) for x in asks if _number(x.get("size")) > 0}
        self.updated_at = time.monotonic()
        self.has_snapshot = True

    def delta(self, side: str, price: Any, size: Any) -> None:
        levels = self.bids if str(side).upper() in {"BUY", "BID", "BIDS"} else self.asks
        p, q = Decimal(str(price)), Decimal(str(size))
        if q <= 0:
            levels.pop(p, None)
        else:
            levels[p] = q
        self.updated_at = time.monotonic()

    @property
    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        p = max(self.bids, default=None)
        return (p, self.bids[p]) if p is not None else None

    @property
    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        p = min(self.asks, default=None)
        return (p, self.asks[p]) if p is not None else None

    @property
    def microprice(self) -> float | None:
        bid, ask = self.best_bid, self.best_ask
        if not bid or not ask or bid[1] + ask[1] <= 0:
            return None
        return float((ask[0] * bid[1] + bid[0] * ask[1]) / (bid[1] + ask[1]))

    def is_fresh(self, now: float | None = None) -> bool:
        return self.has_snapshot and (time.monotonic() if now is None else now) - self.updated_at <= STALE_BOOK_TIMEOUT_SEC


@dataclass(slots=True)
class Position:
    quantity: float = 0.0
    average_cost: float = 0.0


class Portfolio:
    """Track per-token inventory, FIFO-like average cost, and realized PnL."""

    def __init__(self) -> None:
        self.positions: dict[str, Position] = {}
        self.realized_pnl = 0.0
        self.day_realized_pnl = 0.0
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

    def apply_fill(self, token_id: str, side: str, quantity: float, price: float) -> float:
        if date.today() != self.day:
            self.day, self.day_realized_pnl = date.today(), 0.0
        position = self.positions.setdefault(token_id, Position())
        qty = max(0.0, quantity)
        realized = 0.0
        if side.upper() == "BUY":
            new_qty = position.quantity + qty
            position.average_cost = ((position.quantity * position.average_cost) + qty * price) / new_qty if new_qty else 0.0
            position.quantity = new_qty
        else:
            sold = min(qty, position.quantity)
            realized = sold * (price - position.average_cost)
            position.quantity -= sold
            if position.quantity <= 1e-9:
                position.quantity, position.average_cost = 0.0, 0.0
        self.realized_pnl += realized
        self.day_realized_pnl += realized
        return realized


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

    def check_daily_loss(self) -> bool:
        if self.portfolio.day_realized_pnl <= -abs(MAX_DAILY_LOSS_USDC):
            self.halted, self.reason = True, "daily realized loss limit reached"
        return self.halted

    def allows_buy(self, market: Market, token_id: str, price: float, size: float) -> bool:
        if self.halted or self.check_daily_loss() or price <= 0 or size <= 0:
            return False
        if price * size > MAX_USDC_PER_ORDER + 1e-9:
            return False
        # Bound each outcome's gross position too; a perfectly hedged YES/NO pair
        # has near-zero net exposure but still consumes capital and order capacity.
        token_position = self.portfolio.positions.get(token_id, Position()).quantity
        if token_position + size > MAX_NET_INVENTORY:
            return False
        signed_delta = size if token_id == market.yes_token else -size
        return abs(self.portfolio.net_for_market(market) + signed_delta) <= MAX_NET_INVENTORY


class ExternalFeedConnector(Protocol):
    """Implementations publish fair YES probabilities keyed by condition ID."""
    async def run(self, publish: Any, stop: asyncio.Event) -> None: ...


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
    def __init__(self) -> None:
        self.markets: dict[str, Market] = {}
        self.books: dict[str, OrderBook] = {}
        self.token_market: dict[str, Market] = {}
        self.external_fair_yes: dict[str, tuple[float, float]] = {}
        self.portfolio = Portfolio()
        self.risk = RiskManager(self.portfolio)
        self.open_orders: dict[str, TrackedOrder] = {}
        self.stop_event = asyncio.Event()
        self.client: ClobClient | None = None
        self._http: httpx.AsyncClient | None = None
        self._market_resubscribe = asyncio.Event()
        self._user_resubscribe = asyncio.Event()
        self._trading_started_at = time.monotonic()

    async def initialize_client(self) -> None:
        if DRY_RUN:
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
        LOG.info("Derived CLOB L2 credentials for Polygon chain %d", CHAIN_ID)

    async def discover_forever(self) -> None:
        assert self._http is not None
        scanner = GammaScanner(self._http)
        while not self.stop_event.is_set():
            try:
                found = await scanner.scan()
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
                        heartbeat.cancel()
                        refresh.cancel()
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
        if raw in {"PONG", "PING", ""}:
            return
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError:
            LOG.debug("Ignoring non-JSON market frame")
            return
        messages = decoded if isinstance(decoded, list) else [decoded]
        for msg in messages:
            if not isinstance(msg, dict):
                continue
            kind = msg.get("event_type", msg.get("type"))
            if kind == "book":
                token = str(msg.get("asset_id", ""))
                if token in self.token_market:
                    self.books.setdefault(token, OrderBook()).snapshot(msg.get("bids", []), msg.get("asks", []))
            elif kind == "price_change":
                for change in msg.get("price_changes", msg.get("changes", [])):
                    token = str(change.get("asset_id", msg.get("asset_id", "")))
                    if token in self.token_market:
                        self.books.setdefault(token, OrderBook()).delta(change.get("side", ""), change.get("price"), change.get("size"))
            elif kind == "tick_size_change":
                token = str(msg.get("asset_id", ""))
                market = self.token_market.get(token)
                if market:
                    market.tick_size = Decimal(str(msg.get("new_tick_size", market.tick_size)))

    async def user_stream(self) -> None:
        if DRY_RUN:
            LOG.info("DRY_RUN enabled; authenticated user stream is disabled")
            await self.stop_event.wait()
            return
        if self.client is None or self.client.creds is None:
            raise RuntimeError("Authenticated user stream requires an initialized CLOB client")
        creds = self.client.creds
        delay = 1.0
        while not self.stop_event.is_set():
            try:
                condition_ids = list(self.markets)
                async with websockets.connect(USER_WS, ping_interval=None, close_timeout=5) as ws:
                    await ws.send(json.dumps({
                        "type": "user", "markets": condition_ids,
                        "assets_ids": [], "initial_dump": True,
                        "auth": {"apiKey": creds.api_key, "secret": creds.api_secret,
                                 "passphrase": creds.api_passphrase},
                    }))
                    delay = 1.0
                    heartbeat = asyncio.create_task(self._heartbeat(ws))
                    refresh = asyncio.create_task(self._user_resubscribe.wait())
                    try:
                        while not self.stop_event.is_set():
                            receive = asyncio.create_task(ws.recv())
                            done, pending = await asyncio.wait({receive, refresh}, return_when=asyncio.FIRST_COMPLETED)
                            for task in pending:
                                if task is receive:
                                    task.cancel()
                            if refresh in done:
                                self._user_resubscribe.clear()
                                refresh = asyncio.create_task(self._user_resubscribe.wait())
                                break
                            message = receive.result()
                            if isinstance(message, bytes):
                                message = message.decode()
                            await self._handle_user_message(message)
                    finally:
                        heartbeat.cancel()
                        refresh.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                LOG.warning("User stream disconnected (%s); reconnecting in %.1fs", exc, delay)
                try:
                    await asyncio.wait_for(self.stop_event.wait(), timeout=delay)
                except TimeoutError:
                    pass
                delay = min(delay * 2, MAX_RECONNECT_DELAY_SEC)

    async def _handle_user_message(self, raw: str) -> None:
        try:
            decoded = json.loads(raw)
        except json.JSONDecodeError:
            return
        messages = decoded if isinstance(decoded, list) else [decoded]
        for event in messages:
            if not isinstance(event, dict):
                continue
            event_type = str(event.get("event_type", event.get("type", ""))).upper()
            if event_type == "ORDER":
                oid = str(event.get("id", event.get("order_id", "")))
                status = str(event.get("status", "")).upper()
                if oid and status in {"CANCELED", "CANCELLED", "MATCHED", "FILLED"}:
                    self.open_orders.pop(oid, None)
            if event_type != "TRADE":
                continue
            status = str(event.get("status", "")).upper()
            if status not in {"MATCHED", "MINED", "CONFIRMED", "RETRYING"}:
                continue
            trade_id = str(event.get("id", event.get("trade_id", "")))
            if trade_id and trade_id in self.portfolio.seen_trade_ids:
                continue
            token = str(event.get("asset_id", event.get("token_id", "")))
            if token not in self.token_market:
                continue
            # User events can include maker_orders; normalize each own fill where possible.
            fills = event.get("maker_orders") or [event]
            for fill in fills:
                fill_token = str(fill.get("asset_id", token))
                if fill_token not in self.token_market:
                    continue
                side = str(fill.get("side", event.get("side", "BUY"))).upper()
                quantity = _number(fill.get("matched_amount", fill.get("size", event.get("size"))))
                price = _number(fill.get("price", event.get("price")))
                if quantity > 0 and 0 < price < 1:
                    pnl = self.portfolio.apply_fill(fill_token, side, quantity, price)
                    LOG.info("User fill %s %.4f @ %.4f; realized PnL %.4f", side, quantity, price, pnl)
            if trade_id:
                self.portfolio.seen_trade_ids.add(trade_id)
            if self.risk.check_daily_loss():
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

    def _fresh_top(self, token_id: str) -> tuple[tuple[Decimal, Decimal] | None, tuple[Decimal, Decimal] | None] | None:
        book = self.books.get(token_id)
        if not book or not book.is_fresh():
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

    async def _submit_limit(self, market: Market, token_id: str, side: str, price: float,
                            size: float, order_type: Any, post_only: bool = False) -> Any:
        if price <= 0 or price >= 1 or size <= 0 or price * size > MAX_USDC_PER_ORDER + 1e-9:
            LOG.warning("Rejected order outside price/size/notional guardrails")
            return None
        args = OrderArgs(token_id=token_id, price=price, size=size,
                         side=Side.BUY if side == "BUY" else Side.SELL)
        payload = {"token_id": token_id, "side": side, "price": price, "size": size,
                   "order_type": str(order_type), "post_only": post_only,
                   "tick_size": str(market.tick_size), "market": market.condition_id}
        LOG.info("Order intent: %s", json.dumps(payload, sort_keys=True))
        if DRY_RUN:
            # Taker intents are marked as simulated fills. Maker intents rest virtually.
            if not post_only:
                self.portfolio.apply_fill(token_id, side, size, price)
            return {"dry_run": True, "orderID": f"dry-{time.time_ns()}", "status": "simulated"}
        assert self.client is not None
        options = PartialCreateOrderOptions(tick_size=str(market.tick_size))
        return await self._sdk_call(self.client.create_and_post_order, args, options, order_type, post_only)

    async def _submit_fok_pair(self, market: Market, yes_price: float, no_price: float, size: float) -> Any:
        """Batch both FOK legs in one CLOB request; never claim atomic settlement."""
        intents = [
            OrderArgs(token_id=market.yes_token, price=yes_price, size=size, side=Side.BUY),
            OrderArgs(token_id=market.no_token, price=no_price, size=size, side=Side.BUY),
        ]
        LOG.info("Binary sum FOK pair: %s", json.dumps({"condition_id": market.condition_id,
                 "yes": {"price": yes_price, "size": size}, "no": {"price": no_price, "size": size}}, sort_keys=True))
        if DRY_RUN:
            self.portfolio.apply_fill(market.yes_token, "BUY", size, yes_price)
            self.portfolio.apply_fill(market.no_token, "BUY", size, no_price)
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
                if not self.risk.halted:
                    for market in list(self.markets.values()):
                        yes, no = self._fresh_top(market.yes_token), self._fresh_top(market.no_token)
                        if not yes or not no or not yes[1] or not no[1]:
                            continue
                        ya, na = yes[1], no[1]
                        if float(ya[0] + na[0]) > 1.0 - ARB_MIN_EDGE:
                            continue
                        size = min(float(ya[1]), float(na[1]), MAX_USDC_PER_ORDER / float(ya[0]), MAX_USDC_PER_ORDER / float(na[0]))
                        size = min(size, MAX_NET_INVENTORY)
                        if size <= 0 or not self.risk.allows_buy(market, market.yes_token, float(ya[0]), size):
                            continue
                        if not self.risk.allows_buy(market, market.no_token, float(na[0]), size):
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
                if not self.risk.halted:
                    for market in list(self.markets.values()):
                        fair = self._fresh_external_fair(market.condition_id)
                        if fair is None:
                            continue
                        for token_id, probability in ((market.yes_token, fair), (market.no_token, 1.0 - fair)):
                            book = self._fresh_top(token_id)
                            if not book or not book[1]:
                                continue
                            ask = book[1]
                            if probability - float(ask[0]) < EXTERNAL_MIN_EDGE:
                                continue
                            size = min(float(ask[1]), MAX_USDC_PER_ORDER / float(ask[0]))
                            if not self.risk.allows_buy(market, token_id, float(ask[0]), size):
                                continue
                            # FAK is the SDK's fill-and-cancel behavior corresponding to IOC.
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
                if not self.risk.halted:
                    for market in list(self.markets.values()):
                        fair = self._fresh_external_fair(market.condition_id)
                        if fair is None:
                            fair = self.books.get(market.yes_token, OrderBook()).microprice
                        if fair is None:
                            continue
                        net = self.portfolio.net_for_market(market)
                        reservation = min(0.99, max(0.01, fair - net * SKEW_FACTOR))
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
                                if side == "BUY" and not self.risk.allows_buy(market, token_id, float(target), QUOTE_SIZE):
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

    async def _stale_book_watchdog(self) -> None:
        while not self.stop_event.is_set():
            now = time.monotonic()
            stale = [t for t in self.token_market if not self.books.get(t) or not self.books[t].is_fresh(now)]
            # Do not trip during initial connection/snapshot warm-up.
            if time.monotonic() - self._trading_started_at > STALE_BOOK_TIMEOUT_SEC and stale:
                LOG.error("Stale book circuit breaker: %d subscribed token books stale", len(stale))
                for key, order in list(self.open_orders.items()):
                    await self._cancel_order(order.order_id)
                    self.open_orders.pop(key, None)
            if self.risk.check_daily_loss():
                await self._kill_switch()
            await asyncio.sleep(1)

    async def shutdown(self) -> None:
        LOG.info("Shutdown requested; cancelling resting quotes")
        self.stop_event.set()
        await self._cancel_tracked_orders()

    async def run(self) -> None:
        self._http = httpx.AsyncClient(timeout=httpx.Timeout(20.0, connect=10.0), headers={"User-Agent": "polymarket-quant-engine/0.1"})
        await self.initialize_client()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, self.stop_event.set)
            except (NotImplementedError, RuntimeError):
                pass
        connector = ExampleOddsFeedConnector()
        tasks = [
            asyncio.create_task(self.discover_forever(), name="gamma-discovery"),
            asyncio.create_task(self.market_stream(), name="market-websocket"),
            asyncio.create_task(self.user_stream(), name="user-websocket"),
            asyncio.create_task(connector.run(self.publish_external_fair, self.stop_event), name="external-feed"),
            asyncio.create_task(self.strategy_binary_arbitrage(), name="strategy-arbitrage"),
            asyncio.create_task(self.strategy_external_sniper(), name="strategy-sniper"),
            asyncio.create_task(self.strategy_market_maker(), name="strategy-market-maker"),
            asyncio.create_task(self._stale_book_watchdog(), name="risk-watchdog"),
        ]
        try:
            await self.stop_event.wait()
        finally:
            self.stop_event.set()
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            await self._cancel_tracked_orders()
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

