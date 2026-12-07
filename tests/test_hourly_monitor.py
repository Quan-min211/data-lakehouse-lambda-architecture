"""
test_hourly_monitor.py
======================
Unit tests cho bộ giám sát & chẩn đoán định kỳ mỗi giờ (BM1 + BM2 + Chất lượng dữ liệu)
và các endpoint tự động phát hiện đường hầm Docker.
"""

from __future__ import annotations

import unittest
from datetime import datetime, timedelta, timezone

from unittest import mock

from fastapi.testclient import TestClient

from scripts.benchmarks.hourly_monitor import (
    classify_status,
    compute_dq_metrics,
    compute_reconciliation_metrics,
    is_invalid_candle,
    percentile,
)
from src.serving_layer.api_routes import app


class TestHourlyMonitorLogic(unittest.TestCase):
    """Kiểm thử các hàm tính toán thuần của hourly_monitor.py."""

    def test_percentile_interpolation(self) -> None:
        self.assertIsNone(percentile([], 50))
        self.assertEqual(percentile([42.5], 50), 42.5)
        vals = [10.0, 20.0, 30.0, 40.0, 100.0]
        self.assertEqual(percentile(vals, 50), 30.0)
        self.assertAlmostEqual(percentile(vals, 95) or 0.0, 88.0, places=2)

    def test_reconciliation_metrics_summary(self) -> None:
        report = [
            {
                "is_reconciled": True,
                "vwap_delta": 0.0,
                "volume_drift_pct": 0.0,
            },
            {
                "is_reconciled": True,
                "vwap_delta": 1.2,
                "volume_drift_pct": 0.8,
            },
            {
                "is_reconciled": False,
                "vwap_delta": None,
                "volume_drift_pct": None,
            },
        ]
        res = compute_reconciliation_metrics(report)
        self.assertEqual(res["bm2_windows_total"], 3)
        self.assertEqual(res["bm2_windows_reconciled"], 2)
        self.assertAlmostEqual(res["bm2_coverage_pct"], 66.67, places=2)
        self.assertAlmostEqual(res["bm2_mean_abs_vwap_delta"], 0.6, places=4)
        self.assertAlmostEqual(res["bm2_max_abs_vwap_delta"], 1.2, places=4)
        self.assertAlmostEqual(res["bm2_mean_volume_drift_pct"], 0.4, places=4)

    def test_candle_validity_and_missing_minutes(self) -> None:
        t0 = datetime(2026, 12, 2, 4, 0, tzinfo=timezone.utc)
        t_end = t0 + timedelta(minutes=5)
        candles = [
            {
                "window_start": (t0 + timedelta(minutes=i)).isoformat(),
                "open_price": 82000.0,
                "high_price": 82100.0,
                "low_price": 81950.0,
                "close_price": 82050.0,
                "volume": 12.5,
                "vwap": 82020.0,
            }
            for i in (0, 1, 3, 4)  # Thiếu phút thứ 2
        ]
        # Thêm 1 nến bất thường (high < low)
        bad_candle = {
            "window_start": (t0 + timedelta(minutes=2)).isoformat(),
            "open_price": 82000.0,
            "high_price": 81000.0,
            "low_price": 82500.0,
            "close_price": 82000.0,
            "volume": 5.0,
            "vwap": 82000.0,
        }
        self.assertTrue(is_invalid_candle(bad_candle))
        self.assertFalse(is_invalid_candle(candles[0]))

        dq = compute_dq_metrics(candles, t0, t_end)
        self.assertEqual(dq["dq_expected_minutes"], 5)
        self.assertEqual(dq["dq_missing_minutes"], 1)
        self.assertEqual(dq["dq_invalid_candles"], 0)

    def test_classify_status_pass_warn_fail(self) -> None:
        ok_row = {
            "dq_watermark_lag_s": 480.0,
            "dq_invalid_candles": 0,
            "dq_missing_minutes": 0,
            "bm2_coverage_pct": 95.0,
            "bm2_mean_volume_drift_pct": 0.2,
            "bm1_hybrid_p50_ms": 61.5,
        }
        status, _ = classify_status(ok_row)
        self.assertEqual(status, "PASS")

        warn_row = dict(ok_row, dq_missing_minutes=5)
        status_w, note_w = classify_status(warn_row)
        self.assertEqual(status_w, "WARN")
        self.assertIn("thiếu 5 phút", note_w)

        fail_row = dict(ok_row, dq_invalid_candles=2)
        status_f, _ = classify_status(fail_row)
        self.assertEqual(status_f, "FAIL")

    def test_serving_runtime_and_monitor_endpoints(self) -> None:
        client = TestClient(app)
        ep_resp = client.get("/api/runtime/endpoint")
        self.assertEqual(ep_resp.status_code, 200)
        self.assertIn("self_mode", ep_resp.json())

        hist_resp = client.get("/api/monitor/history?hours=24")
        self.assertEqual(hist_resp.status_code, 200)
        body = hist_resp.json()
        self.assertIn("runs", body)
        self.assertIsInstance(body["runs"], list)

        with mock.patch("scripts.benchmarks.hourly_monitor.persist") as mock_persist:
            run_resp = client.post("/api/monitor/run?runs=1")
            self.assertEqual(run_resp.status_code, 200)
            run_body = run_resp.json()
            self.assertEqual(run_body["status"], "ok")
            self.assertEqual(run_body["count"], 2)
            mock_persist.assert_called_once()


if __name__ == "__main__":
    unittest.main()
