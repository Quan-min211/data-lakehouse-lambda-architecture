"""
test_dagster_pipeline.py
========================
Unit tests cho Tầng Điều phối Lô (Batch Layer Orchestration) với Dagster:
- Kiểm tra tính hợp lệ của Repository, Assets, Jobs, Schedules
- Kiểm tra quan hệ phụ thuộc Data Lineage DAG
- Kiểm tra in-memory Materialization toàn bộ 7 Software-Defined Assets
"""

import unittest
from unittest.mock import MagicMock, patch
from dagster import materialize
from dagster_project.repository import (
    all_assets,
    all_jobs,
    all_schedules,
    lambda_lakehouse_repo,
    batch_pipeline_schedule,
    compaction_schedule,
)


class TestDagsterRepositoryDefinitions(unittest.TestCase):
    """Kiểm thử định nghĩa Dagster Repository."""

    def test_repository_asset_count(self):
        """Repository phải đăng ký 7 asset legacy, Medallion và maintenance."""
        self.assertEqual(len(all_assets), 8)
        keys = [a.key.to_user_string() for a in all_assets]
        expected_keys = [
            "bronze_crypto_trades",
            "silver_cleaned_trades",
            "clickhouse_quarantine_sync",
            "gold_market_aggregates",
            "clickhouse_batch_sync",
            "system_watermark_sync",
            "medallion_iceberg_batch_run",
            "iceberg_small_files_compaction",
        ]
        for ek in expected_keys:
            self.assertIn(ek, keys)

    def test_repository_jobs(self):
        """Repository phải đăng ký đủ 2 Asset Jobs chính."""
        self.assertEqual(len(all_jobs), 2)
        job_names = [j.name for j in all_jobs]
        self.assertIn("batch_lakehouse_pipeline_job", job_names)
        self.assertIn("iceberg_compaction_job", job_names)

    def test_repository_schedules(self):
        """Repository phải cấu hình đúng lịch trình tự động."""
        self.assertEqual(len(all_schedules), 2)
        self.assertEqual(batch_pipeline_schedule.cron_schedule, "*/15 * * * *")
        self.assertEqual(compaction_schedule.cron_schedule, "0 */2 * * *")

    def test_asset_lineage_dependencies(self):
        """Kiểm tra cây phụ thuộc dữ liệu (Data Lineage DAG)."""
        repo = lambda_lakehouse_repo
        g = repo.asset_graph

        def get_parent_keys(asset_def):
            node = g.get(asset_def.key)
            return [p.key.to_user_string() for p in g.get_parents(node)]

        assets_by_key = {asset_def.key.to_user_string(): asset_def for asset_def in all_assets}

        # silver phụ thuộc bronze
        self.assertIn("bronze_crypto_trades", get_parent_keys(assets_by_key["silver_cleaned_trades"]))

        # quarantine phụ thuộc silver
        self.assertIn("silver_cleaned_trades", get_parent_keys(assets_by_key["clickhouse_quarantine_sync"]))

        # gold phụ thuộc silver
        self.assertIn("silver_cleaned_trades", get_parent_keys(assets_by_key["gold_market_aggregates"]))

        # clickhouse sync phụ thuộc gold
        self.assertIn("gold_market_aggregates", get_parent_keys(assets_by_key["clickhouse_batch_sync"]))

        # watermark sync phụ thuộc clickhouse sync
        self.assertIn("clickhouse_batch_sync", get_parent_keys(assets_by_key["system_watermark_sync"]))
        # offset Kafka chi commit sau khi ca quarantine ghi xong
        self.assertIn("clickhouse_quarantine_sync", get_parent_keys(assets_by_key["system_watermark_sync"]))

    def test_in_memory_materialization(self):
        """Materialize legacy assets; Medallion opt-in va compaction duoc kiem thu rieng."""
        pipeline_assets = [
            asset_def
            for asset_def in all_assets
            if asset_def.key.to_user_string() not in {
                "iceberg_small_files_compaction",
                "medallion_iceberg_batch_run",
            }
        ]
        # Mock moi I/O: truoc day test nap 1.27M ban ghi that, ghi them dong vao
        # results/logs/batch_pipeline_runs.csv va chen vao ClickHouse neu dang bat.
        records = [
            {"trade_id": 1, "symbol": "BTCUSDT", "price": 100.0, "quantity": 1.0,
             "trade_time": 1700000000000, "is_buyer_maker": False},
            {"trade_id": 2, "symbol": "BTCUSDT", "price": 101.0, "quantity": 2.0,
             "trade_time": 1700000001000, "is_buyer_maker": True},
            {"trade_id": 3, "symbol": "BTCUSDT", "price": -1.0, "quantity": 1.0,
             "trade_time": 1700000002000, "is_buyer_maker": False},
        ]
        sync = MagicMock()
        sync.insert_quarantine_records.return_value = 1
        sync.insert_batch_aggregates.return_value = 1
        sync.update_watermark.return_value = True
        mod = "dagster_project.repository"
        with patch(f"{mod}.kafka_mode_enabled", return_value=False),                 patch(f"{mod}.load_default_records", return_value=records),                 patch(f"{mod}.ClickHouseBatchSync", return_value=sync),                 patch(f"{mod}.sync_reconciliation_audit", return_value=0),                 patch(f"{mod}.write_batch_run_log") as run_log:
            result = materialize(pipeline_assets)
        self.assertTrue(result.success)
        step_successes = [e.step_key for e in result.all_events if e.is_step_success]
        self.assertEqual(len(step_successes), 6)
        run_log.assert_called_once()
        self.assertEqual(sync.insert_batch_aggregates.call_args[0][0][0]["trade_count"], 2)


if __name__ == "__main__":
    unittest.main()
