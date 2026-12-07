"""Pure order-book, pricing, and validation helpers for the engine."""
from __future__ import annotations

import math
import time
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any


def _decimal(value: Any) -> Decimal | None:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None
    return number if number.is_finite() else None


@dataclass(slots=True)
class OrderBook:
    """In-memory L2 book with exchange metadata and local receive time."""

    bids: dict[Decimal, Decimal] = field(default_factory=dict)
    asks: dict[Decimal, Decimal] = field(default_factory=dict)
    updated_at: float = 0.0
    has_snapshot: bool = False
    tick_size: Decimal | None = None
    min_order_size: Decimal | None = None

    @staticmethod
    def _levels(rows: list[dict[str, Any]]) -> dict[Decimal, Decimal]:
        result: dict[Decimal, Decimal] = {}
        if not isinstance(rows, list):
            return result
        for row in rows:
            if not isinstance(row, dict):
                continue
            price = _decimal(row.get("price"))
            size = _decimal(row.get("size"))
            if price is not None and size is not None and 0 < price < 1 and size > 0:
                result[price] = size
        return result

    def snapshot(
        self,
        bids: list[dict[str, Any]],
        asks: list[dict[str, Any]],
        *,
        tick_size: Any = None,
        min_order_size: Any = None,
    ) -> None:
        self.bids = self._levels(bids)
        self.asks = self._levels(asks)
        tick = _decimal(tick_size)
        minimum = _decimal(min_order_size)
        if tick is not None and 0 < tick < 1:
            self.tick_size = tick
        if minimum is not None and minimum > 0:
            self.min_order_size = minimum
        self.updated_at = time.monotonic()
        self.has_snapshot = True

    def delta(self, side: str, price: Any, size: Any) -> None:
        p, q = _decimal(price), _decimal(size)
        if p is None or q is None or not 0 < p < 1:
            return
        normalized_side = str(side).upper()
        if normalized_side in {"BUY", "BID", "BIDS"}:
            levels = self.bids
        elif normalized_side in {"SELL", "ASK", "ASKS"}:
            levels = self.asks
        else:
            return
        if q <= 0:
            levels.pop(p, None)
        else:
            levels[p] = q
        self.updated_at = time.monotonic()

    @property
    def best_bid(self) -> tuple[Decimal, Decimal] | None:
        price = max(self.bids, default=None)
        return (price, self.bids[price]) if price is not None else None

    @property
    def best_ask(self) -> tuple[Decimal, Decimal] | None:
        price = min(self.asks, default=None)
        return (price, self.asks[price]) if price is not None else None

    @property
    def microprice(self) -> float | None:
        bid, ask = self.best_bid, self.best_ask
        if not bid or not ask or bid[1] + ask[1] <= 0:
            return None
        return float((ask[0] * bid[1] + bid[0] * ask[1]) / (bid[1] + ask[1]))

    @property
    def spread(self) -> float | None:
        bid, ask = self.best_bid, self.best_ask
        return float(ask[0] - bid[0]) if bid and ask and ask[0] >= bid[0] else None

    def latency_ms(self, now: float | None = None) -> float | None:
        if not self.has_snapshot:
            return None
        return max(0.0, ((time.monotonic() if now is None else now) - self.updated_at) * 1000)

    def is_fresh(self, timeout_sec: float, now: float | None = None) -> bool:
        current = time.monotonic() if now is None else now
        return self.has_snapshot and 0 <= current - self.updated_at <= timeout_sec


def is_tick_aligned(price: Any, tick_size: Any) -> bool:
    price_d, tick_d = _decimal(price), _decimal(tick_size)
    if price_d is None or tick_d is None or tick_d <= 0:
        return False
    return price_d % tick_d == 0


def validate_order_values(
    price: Any,
    size: Any,
    tick_size: Any,
    min_order_size: Any,
    max_notional: float,
) -> str | None:
    """Return a rejection reason, or None when the order is valid."""
    price_d, size_d = _decimal(price), _decimal(size)
    tick_d, minimum_d = _decimal(tick_size), _decimal(min_order_size)
    if None in (price_d, size_d, tick_d, minimum_d):
        return "missing or invalid price, size, tick, or minimum size metadata"
    assert price_d is not None and size_d is not None
    assert tick_d is not None and minimum_d is not None
    if tick_d <= 0 or not tick_d <= price_d <= Decimal("1") - tick_d:
        return "price is outside the valid tick-bounded range"
    if not is_tick_aligned(price_d, tick_d):
        return "price is not aligned to the current market tick size"
    if size_d < minimum_d or size_d <= 0:
        return "size is below the market minimum"
    if price_d * size_d > Decimal(str(max_notional)) + Decimal("1e-9"):
        return "order notional exceeds MAX_USDC_PER_ORDER"
    return None


def inventory_reservation_price(fair_value: float, net_inventory: float, skew_factor: float) -> float:
    if not all(math.isfinite(v) for v in (fair_value, net_inventory, skew_factor)):
        raise ValueError("fair value and inventory skew inputs must be finite")
    return min(0.99, max(0.01, fair_value - net_inventory * skew_factor))


def taker_fee_usdc(size: float, price: float, fee_rate: float, fee_exponent: float) -> float:
    """Estimate protocol taker fee from CLOB market fee metadata."""
    values = (size, price, fee_rate, fee_exponent)
    if not all(math.isfinite(v) for v in values) or size < 0 or fee_rate < 0 or fee_exponent < 0 or not 0 < price < 1:
        raise ValueError("invalid fee calculation inputs")
    unrounded = size * fee_rate * (price * (1 - price)) ** fee_exponent
    return float(Decimal(str(unrounded)).quantize(Decimal("0.00001"), rounding=ROUND_HALF_UP))
