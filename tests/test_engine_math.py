import unittest
from decimal import Decimal

from engine_math import (
    OrderBook,
    inventory_reservation_price,
    is_tick_aligned,
    taker_fee_usdc,
    validate_order_values,
)


class OrderBookTests(unittest.TestCase):
    def test_snapshot_and_microprice(self):
        book = OrderBook()
        book.snapshot(
            [{"price": "0.49", "size": "10"}],
            [{"price": "0.51", "size": "30"}],
            tick_size="0.01",
            min_order_size="5",
        )
        self.assertEqual(book.best_bid, (Decimal("0.49"), Decimal("10")))
        self.assertEqual(book.best_ask, (Decimal("0.51"), Decimal("30")))
        self.assertAlmostEqual(book.microprice, 0.495)
        self.assertAlmostEqual(book.spread, 0.02)
        self.assertTrue(book.is_fresh(2))

    def test_delta_removes_and_updates_levels(self):
        book = OrderBook()
        book.snapshot([{"price": "0.49", "size": "10"}], [{"price": "0.51", "size": "10"}])
        book.delta("BUY", "0.49", "0")
        book.delta("SELL", "0.52", "8")
        self.assertIsNone(book.best_bid)
        self.assertEqual(book.best_ask, (Decimal("0.51"), Decimal("10")))
        self.assertEqual(book.asks[Decimal("0.52")], Decimal("8"))


class PricingAndValidationTests(unittest.TestCase):
    def test_inventory_skew_shifts_fair_value(self):
        self.assertAlmostEqual(inventory_reservation_price(0.60, 10, 0.005), 0.55)
        self.assertEqual(inventory_reservation_price(0.60, 1000, 0.005), 0.01)

    def test_tick_alignment_supports_dynamic_precision(self):
        self.assertTrue(is_tick_aligned("0.123", "0.001"))
        self.assertFalse(is_tick_aligned("0.125", "0.01"))

    def test_order_validation_checks_tick_minimum_and_notional(self):
        self.assertIsNone(validate_order_values("0.50", "10", "0.01", "5", 25))
        self.assertIn("aligned", validate_order_values("0.505", "10", "0.01", "5", 25) or "")
        self.assertIn("minimum", validate_order_values("0.50", "4", "0.01", "5", 25) or "")
        self.assertIn("notional", validate_order_values("0.50", "60", "0.01", "5", 25) or "")

    def test_taker_fee_matches_documented_formula(self):
        self.assertAlmostEqual(taker_fee_usdc(100, 0.5, 0.05, 1), 1.25)
        self.assertEqual(taker_fee_usdc(10, 0.5, 0, 1), 0)


if __name__ == "__main__":
    unittest.main()
