"""Focused tests for the Spark-free Medallion orchestration contracts."""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest import TestCase
from unittest.mock import patch

from src.batch_layer.medallion import build_silver, run_medallion_batch, window_start_of


class _MemoryIcebergStore:
    """Small in-memory stand-in that preserves the real Bronze/Silver/Gold API."""

    def __init__(self):
        self.bronze = []
        self.silver = []
        self.gold = []

    def ensure_tables(self):
        pass

    def write_bronze(self, records, run_id):
        self.bronze = [dict(row, batch_run_id=run_id) for row in records]
        return {"snapshot_id": 11, "rows_written": len(records), "skipped_existing": False}

    def current_snapshot_id(self, table):
        return {"silver": 22, "gold": 33}.get(table.split(".")[1], 11)

    def read_bronze_run(self, run_id, snapshot_id):
        assert snapshot_id == 11
        return [row for row in self.bronze if row["batch_run_id"] == run_id]

    def merge_silver(self, rows):
        by_key = {(row["symbol"], row["trade_id"]): row for row in self.silver}
        for row in rows:
            key = (row["symbol"], row["trade_id"])
            existing = by_key.get(key)
            if existing is None or row["ingestion_time"] > existing["ingestion_time"]:
                by_key[key] = row
        self.silver = list(by_key.values())
        return 22

    def read_silver_trade_keys(self, snapshot_id, records):
        keys = {(row["symbol"], row["trade_id"]) for row in records}
        return [row for row in self.silver if (row["symbol"], row["trade_id"]) in keys]

    def read_silver_windows(self, snapshot_id, windows):
        assert snapshot_id == 22
        return self.silver

    def merge_gold(self, rows):
        self.gold = list(rows)
        return 33

    def read_gold_run(self, run_id, snapshot_id):
        assert snapshot_id == 33
        return [row for row in self.gold if row["batch_run_id"] == run_id]


class _MemoryClickHouseSync:
    def __init__(self):
        self.candles = []
        self.quarantine = []
        self.watermark = None

    def insert_batch_aggregates(self, candles, batch_run_id):
        self.candles = list(candles)
        return len(candles)

    def insert_quarantine_records_once(self, records, batch_run_id):
        self.quarantine = list(records)
        return len(records)

    def get_current_watermark(self):
        return None

    def update_watermark(self, candidate):
        self.watermark = candidate
        return True


class TestMedallionOrchestration(TestCase):
    def test_losing_late_duplicate_uses_persisted_silver_window(self):
        store = _MemoryIcebergStore()
        current_time = 1_767_000_000_000
        store.silver = [{
            "trade_id": 9_999_999,
            "symbol": "TESTUSDT",
            "price": 1.0,
            "quantity": 1.0,
            "trade_time": current_time,
            "ingestion_time": current_time + 30_000,
        }]
        delayed_duplicate = {
            "trade_id": 9_999_999,
            "symbol": "TESTUSDT",
            "price": 1.0,
            "quantity": 1.0,
            "trade_time": current_time - 30 * 60_000,
            "ingestion_time": current_time,
        }

        # Drive the public step with a tiny store that reads the incoming Bronze run.
        store.bronze = [dict(delayed_duplicate, batch_run_id="unit_test_late_duplicate")]
        result = build_silver(store, "unit_test_late_duplicate", 11, "kafka")

        self.assertEqual(result["windows"], {("TESTUSDT", window_start_of(current_time))})
        self.assertEqual(len(store.silver), 1)
        self.assertEqual(store.silver[0]["trade_time"], current_time)

    def test_bronze_silver_gold_projection_and_watermark_gate(self):
        store = _MemoryIcebergStore()
        sync = _MemoryClickHouseSync()
        base_ms = 1_767_000_000_000
        records = [
            {"trade_id": 1, "symbol": "BTCUSDT", "price": 100, "quantity": 1,
             "trade_time": base_ms, "ingestion_time": base_ms},
            {"trade_id": 2, "symbol": "BTCUSDT", "price": 102, "quantity": 2,
             "trade_time": base_ms + 1_000, "ingestion_time": base_ms + 1_000},
            {"trade_id": 3, "symbol": "BTCUSDT", "price": -1, "quantity": 1,
             "trade_time": base_ms + 2_000, "ingestion_time": base_ms + 2_000},
        ]

        with patch("src.batch_layer.medallion.write_run_manifest") as manifest, patch(
            "src.batch_layer.spark_batch_jobs.sync_reconciliation_audit",
            side_effect=lambda **kwargs: len(kwargs["candles"]),
        ):
            result = run_medallion_batch(
                records,
                batch_run_id="unit_test_medallion",
                store=store,
                sync=sync,
            )

        self.assertEqual(result["status"], "COMMITTED")
        self.assertTrue(result["published"])
        self.assertEqual(result["bronze_snapshot_id"], 11)
        self.assertEqual(result["silver_snapshot_id"], 22)
        self.assertEqual(result["gold_snapshot_id"], 33)
        self.assertEqual(result["accounting"]["bronze_rows"], 3)
        self.assertTrue(result["accounting"]["balanced"])
        self.assertEqual(len(store.silver), 2)
        self.assertEqual(len(store.gold), 1)
        self.assertEqual(len(sync.candles), 1)
        self.assertEqual(sync.candles[0]["trade_count"], 2)
        self.assertEqual(sync.candles[0]["open_price"], 100)
        self.assertEqual(sync.candles[0]["close_price"], 102)
        self.assertEqual(len(sync.quarantine), 1)
        self.assertIsInstance(sync.watermark, datetime)
        self.assertEqual(sync.watermark.tzinfo, timezone.utc)
        manifest.assert_called_once()

    def test_kafka_chunk_commits_after_durable_writes_without_advancing_watermark(self):
        store = _MemoryIcebergStore()
        sync = _MemoryClickHouseSync()
        timestamp_ms = 1_767_000_000_000
        record = {
            "trade_id": 10, "symbol": "BTCUSDT", "price": 100.0, "quantity": 1.0,
            "trade_time": timestamp_ms, "ingestion_time": timestamp_ms,
        }
        kafka_read = SimpleNamespace(
            records=[record],
            start_offsets={"crypto_trades_raw:0": 0},
            offsets={"crypto_trades_raw:0": 50_000},
            caught_up=False,
        )

        with patch("src.batch_layer.medallion.write_run_manifest"), patch(
            "src.batch_layer.spark_batch_jobs.sync_reconciliation_audit",
            side_effect=lambda **kwargs: len(kwargs["candles"]),
        ), patch(
            "src.batch_layer.spark_batch_jobs.commit_kafka_offsets", return_value=True
        ) as commit_offsets:
            result = run_medallion_batch(
                [record],
                batch_run_id="unit_test_kafka_chunk",
                kafka_read=kafka_read,
                incremental=True,
                source_type="kafka",
                store=store,
                sync=sync,
            )

        self.assertEqual(result["status"], "COMMITTED")
        self.assertFalse(result["published"])
        self.assertTrue(result["kafka_offsets_committed"])
        self.assertIsNone(result["watermark_candidate"])
        self.assertIn("watermark_candidate_valid", result["gate_failures"])
        commit_offsets.assert_called_once_with(kafka_read)
        self.assertIsNone(sync.watermark)
