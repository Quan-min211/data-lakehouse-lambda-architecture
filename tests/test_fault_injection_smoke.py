"""Isolated smoke tests for the four pre-burn-in fault scenarios.

All storage is temporary or in-memory. These tests do not publish to the live
Kafka topic or write to the shared Iceberg/ClickHouse serving tables.
"""

from __future__ import annotations

import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from src.batch_layer.spark_batch_jobs import build_incremental_gold_candles
from src.batch_layer.silver_store import SilverTradeStore
from src.data_quality.dq_checks import clean_and_deduplicate
from src.ingestion.binance_ws import BinanceWebSocketProducer
from src.speed_layer.window_aggregator import WindowAggregator


def _trade(trade_id: int, timestamp_ms: int, price: float = 100.0) -> dict:
    return {
        "trade_id": trade_id,
        "symbol": "BTCUSDT",
        "price": price,
        "quantity": 1.0,
        "trade_time": timestamp_ms,
        "ingestion_time": timestamp_ms + 5,
        "is_buyer_maker": False,
    }


class FaultInjectionSmokeTests(unittest.TestCase):
    """Exercise fault recovery paths without touching shared live resources."""

    def test_sequence_gap_rest_backfill_publishes_missing_ids(self):
        producer = Mock()
        ws = BinanceWebSocketProducer(kafka_producer=producer)
        response = Mock(status_code=200)
        response.json.return_value = [
            {"a": trade_id, "p": "100.0", "q": "1.0", "T": 1_767_000_000_000, "m": False}
            for trade_id in (101, 102, 103)
        ]

        with patch("src.ingestion.binance_ws.requests.get", return_value=response) as get:
            ws._async_backfill_gap("BTCUSDT", from_id=101, limit=3)

        self.assertEqual(
            [call.args[0].trade_id for call in producer.send_trade.call_args_list],
            [101, 102, 103],
        )
        self.assertEqual(ws.total_events_published, 3)
        self.assertEqual(get.call_args.kwargs["params"], {"symbol": "BTCUSDT", "fromId": 101, "limit": 3})
        ws._backfill_executor.shutdown(wait=True)

    def test_late_event_is_included_when_batch_rebuilds_its_window(self):
        event_time = 1_767_000_000_000
        with tempfile.TemporaryDirectory(prefix="lambda-late-smoke-") as directory:
            store = SilverTradeStore(directory)
            first, _ = build_incremental_gold_candles([_trade(1, event_time, 100.0)], store)
            healed, _ = build_incremental_gold_candles([_trade(2, event_time + 30_000, 110.0)], store)

        self.assertEqual(first[0]["trade_count"], 1)
        self.assertEqual(healed[0]["trade_count"], 2)
        self.assertEqual(healed[0]["close_price"], 110.0)
        self.assertEqual(healed[0]["volume"], 2.0)

    def test_duplicate_flood_is_idempotent_across_batch_replays(self):
        event_time = 1_767_000_000_000
        originals = [_trade(trade_id, event_time + trade_id) for trade_id in range(1, 101)]
        flood = originals + [dict(row, ingestion_time=row["ingestion_time"] + 1) for row in originals]

        clean, rejected, report = clean_and_deduplicate(flood)
        with tempfile.TemporaryDirectory(prefix="lambda-duplicate-smoke-") as directory:
            store = SilverTradeStore(directory)
            first, _ = build_incremental_gold_candles(clean, store)
            replay, duplicates = build_incremental_gold_candles(clean, store)

        self.assertFalse(rejected)
        self.assertEqual(report.duplicates_removed, 100)
        self.assertEqual(len(clean), 100)
        self.assertEqual(first[0]["trade_count"], 100)
        self.assertEqual(replay[0]["trade_count"], 100)
        self.assertEqual(duplicates, 100)

    def test_ten_x_burst_is_processed_without_loss_or_quarantine(self):
        # 50k events represents a 10x burst over the 5k smoke baseline.
        event_time = 1_767_000_000_000
        records = [_trade(i, event_time + i) for i in range(50_000)]
        started = time.perf_counter()
        clean, rejected, report = clean_and_deduplicate(records)
        speed_clean = WindowAggregator.filter_and_deduplicate_python(records)
        elapsed = time.perf_counter() - started

        self.assertEqual(len(clean), 50_000)
        self.assertEqual(len(speed_clean), 50_000)
        self.assertEqual(len(rejected), 0)
        self.assertEqual(report.duplicates_removed, 0)
        self.assertLess(elapsed, 30.0, f"DQ-only burst smoke took {elapsed:.2f}s")


if __name__ == "__main__":
    unittest.main()
