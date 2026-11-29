"""
test_query_merger.py
=====================
Bộ Unit Test kiểm thử thuật toán Auto-Correcting Query Merger:
1. Case 1 (History): T_end <= Watermark -> 100% Batch (Reconciled)
2. Case 2 (Realtime): T_start > Watermark -> 100% Speed (Provisional)
3. Case 3 (Hybrid): T_start <= Watermark < T_end -> Cắt ghép không trùng lặp (Partially Reconciled)
4. Cam kết Zero Double-Counting
5. Tính đúng sai số đối soát (Reconciliation Delta)
6. Kiểm thử FastAPI Endpoints (TestClient)
"""

import unittest
from datetime import datetime, timezone
from fastapi.testclient import TestClient

from src.serving_layer.schemas import CandleStatus, QueryCase
from src.serving_layer.watermark_reader import WatermarkReader
from src.serving_layer.clickhouse_client import ClickHouseQueryClient
from src.serving_layer.query_merger import AutoCorrectingQueryMerger
from src.serving_layer.api_routes import app, query_merger


class _RecordedQueryResult:
    """Minimal ClickHouse result used to inspect generated SQL in a unit test."""

    result_rows = []


class _RecordedClickHouseClient:
    """Capture queries without opening a real ClickHouse connection."""

    def __init__(self):
        self.queries = []

    def query(self, statement):
        self.queries.append(statement)
        return _RecordedQueryResult()


class TestClickHouseQueryClient(unittest.TestCase):
    """Verify serving reads the newest ReplacingMergeTree revision."""

    def test_query_candles_uses_final_by_default(self):
        client = ClickHouseQueryClient()
        recorded_client = _RecordedClickHouseClient()
        client._client = recorded_client

        client.query_candles(
            table="batch_agg",
            symbol="BTCUSDT",
            start_time=datetime(2026, 9, 4, 10, 0, tzinfo=timezone.utc),
            end_time=datetime(2026, 9, 4, 11, 0, tzinfo=timezone.utc),
        )

        self.assertIn("FROM lakehouse.batch_agg FINAL", recorded_client.queries[0])

    def test_query_candles_converts_offset_times_to_utc(self):
        """17:00+07:00 phải thành 10:00 UTC trong SQL (trước đây giữ nguyên 17:00 rồi gắn nhãn UTC)."""
        from datetime import timedelta
        client = ClickHouseQueryClient()
        recorded_client = _RecordedClickHouseClient()
        client._client = recorded_client
        ict = timezone(timedelta(hours=7))

        client.query_candles(
            table="batch_agg",
            symbol="BTCUSDT",
            start_time=datetime(2026, 9, 4, 17, 0, tzinfo=ict),
            end_time=datetime(2026, 9, 4, 18, 0, tzinfo=ict),
        )

        self.assertIn("toDateTime64('2026-09-04 10:00:00.000', 3, 'UTC')", recorded_client.queries[0])
        self.assertIn("toDateTime64('2026-09-04 11:00:00.000', 3, 'UTC')", recorded_client.queries[0])

    def test_api_time_param_is_normalised_to_utc(self):
        from src.serving_layer.api_routes import parse_datetime_param
        dt = parse_datetime_param("2026-09-04T17:00:00+07:00")
        self.assertEqual(dt, datetime(2026, 9, 4, 10, 0, tzinfo=timezone.utc))
        self.assertEqual(dt.utcoffset().total_seconds(), 0)

    def test_query_candles_rejects_sql_injection_inputs(self):
        client = ClickHouseQueryClient()
        client._client = _RecordedClickHouseClient()
        t0 = datetime(2026, 9, 4, 10, 0, tzinfo=timezone.utc)
        t1 = datetime(2026, 9, 4, 11, 0, tzinfo=timezone.utc)

        with self.assertRaises(ValueError):
            client.query_candles("batch_agg; DROP TABLE", "BTCUSDT", t0, t1)

        with self.assertRaises(ValueError):
            client.query_candles("batch_agg", "BTCUSDT' OR '1'='1", t0, t1)


class TestAutoCorrectingQueryMerger(unittest.TestCase):
    """Kiểm thử thuật toán Query Merger với 3 Case kinh điển."""

    def setUp(self):
        # Mốc Watermark giả lập: 12:00:00 UTC
        self.watermark = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)
        self.wm_reader = WatermarkReader(mock_watermark=self.watermark)
        self.ch_client = ClickHouseQueryClient()

        # Dữ liệu mẫu Batch Layer (Lịch sử: 11:58 -> 12:00)
        self.batch_candles = [
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 11, 58, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 11, 59, 0, tzinfo=timezone.utc),
                "open_price": 60000.0,
                "high_price": 60200.0,
                "low_price": 59900.0,
                "close_price": 60100.0,
                "volume": 10.0,
                "trade_count": 50,
                "vwap": 60050.0,
                "is_spike": 0,
            },
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 11, 59, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc),
                "open_price": 60100.0,
                "high_price": 60300.0,
                "low_price": 60050.0,
                "close_price": 60250.0,
                "volume": 15.0,
                "trade_count": 70,
                "vwap": 60200.0,  # Batch VWAP = 60200.0
                "is_spike": 0,
            },
        ]

        # Dữ liệu mẫu Speed Layer (Thời gian thực: 11:59 -> 12:02)
        self.speed_candles = [
            # Nến 11:59 ở Speed Layer (chưa qua DQ Gate, giả sử có late trade làm vwap = 60215.0)
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 11, 59, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc),
                "open_price": 60100.0,
                "high_price": 60350.0,
                "low_price": 60050.0,
                "close_price": 60250.0,
                "volume": 15.2,
                "trade_count": 72,
                "vwap": 60215.0,  # Speed VWAP = 60215.0 (lệch +15 USDT so với Batch)
                "is_spike": 0,
            },
            # Nến sau Watermark (12:00 -> 12:01)
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 12, 1, 0, tzinfo=timezone.utc),
                "open_price": 60250.0,
                "high_price": 60400.0,
                "low_price": 60200.0,
                "close_price": 60350.0,
                "volume": 8.0,
                "trade_count": 40,
                "vwap": 60300.0,
                "is_spike": 0,
            },
            # Nến sau Watermark (12:01 -> 12:02)
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 12, 1, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 12, 2, 0, tzinfo=timezone.utc),
                "open_price": 60350.0,
                "high_price": 60500.0,
                "low_price": 60300.0,
                "close_price": 60450.0,
                "volume": 12.0,
                "trade_count": 55,
                "vwap": 60400.0,
                "is_spike": 0,
            },
        ]

        self.ch_client.set_mock_data("batch_agg", self.batch_candles)
        self.ch_client.set_mock_data("speed_agg", self.speed_candles)

        self.merger = AutoCorrectingQueryMerger(
            watermark_reader=self.wm_reader,
            ch_client=self.ch_client,
        )

    def test_offset_aware_range_routes_like_utc(self):
        """Khoảng 18:58–19:00 (+07:00) = 11:58–12:00 UTC <= W nên phải là Case 1."""
        from datetime import timedelta
        ict = timezone(timedelta(hours=7))
        resp = self.merger.merge_query(
            "BTCUSDT",
            datetime(2026, 9, 4, 18, 58, tzinfo=ict),
            datetime(2026, 9, 4, 19, 0, tzinfo=ict),
        )
        self.assertEqual(resp.query_case, QueryCase.CASE_1_HISTORY)
        self.assertEqual(resp.candles_count, 2)

    def test_spike_candle_raises_single_price_spike_alert(self):
        """Nến is_spike = 1 phát đúng một cảnh báo PRICE_SPIKE dù bị truy vấn lặp lại."""
        from unittest import mock
        from src.utils.alerting import AlertManager

        spike = dict(self.speed_candles[1], is_spike=1, high_price=62500.0, low_price=60200.0)
        self.ch_client.set_mock_data("speed_agg", [self.speed_candles[0], spike, self.speed_candles[2]])
        manager = AlertManager()
        t_start = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 9, 4, 12, 2, 0, tzinfo=timezone.utc)

        with mock.patch("src.serving_layer.query_merger.get_alert_manager", return_value=manager):
            self.merger.merge_query("BTCUSDT", t_start, t_end)
            self.merger.merge_query("BTCUSDT", t_start, t_end)

        spike_alerts = [a for a in manager.get_recent_alerts() if a["alert_type"] == "PRICE_SPIKE"]
        self.assertEqual(len(spike_alerts), 1)
        # (62500 - 60200) / 60200 = 3.82% đỉnh–đáy < 6% -> WARNING
        self.assertEqual(spike_alerts[0]["severity"], "WARNING")

    def test_case_1_history_query(self):
        """Case 1: T_end <= Watermark -> 100% dữ liệu từ Batch View (Reconciled)."""
        t_start = datetime(2026, 9, 4, 11, 58, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)

        resp = self.merger.merge_query("BTCUSDT", t_start, t_end)

        self.assertEqual(resp.query_case, QueryCase.CASE_1_HISTORY)
        self.assertEqual(resp.overall_status, CandleStatus.RECONCILED)
        self.assertEqual(resp.reconciliation_delta, 0.0)
        self.assertEqual(resp.candles_count, 2)
        self.assertEqual(resp.source_breakdown["batch"], 2)
        self.assertEqual(resp.source_breakdown["speed"], 0)
        for candle in resp.candles:
            self.assertEqual(candle.status, CandleStatus.RECONCILED)

    def test_case_2_realtime_query(self):
        """Case 2: T_start > Watermark -> 100% dữ liệu từ Speed View (Provisional)."""
        t_start = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 9, 4, 12, 2, 0, tzinfo=timezone.utc)

        resp = self.merger.merge_query("BTCUSDT", t_start, t_end)

        self.assertEqual(resp.query_case, QueryCase.CASE_2_REALTIME)
        self.assertEqual(resp.overall_status, CandleStatus.PROVISIONAL)
        self.assertIsNone(resp.reconciliation_delta)
        self.assertEqual(resp.candles_count, 2)
        self.assertEqual(resp.source_breakdown["batch"], 0)
        self.assertEqual(resp.source_breakdown["speed"], 2)
        for candle in resp.candles:
            self.assertEqual(candle.status, CandleStatus.PROVISIONAL)

    def test_case_3_hybrid_query_and_zero_double_counting(self):
        """
        Case 3: T_start <= Watermark < T_end -> Cắt ghép Batch + Speed.
        Kiểm tra:
        - Đúng 4 nến (2 nến Batch 11:58, 11:59 + 2 nến Speed 12:00, 12:01)
        - Nến 11:59 chỉ lấy từ Batch (Reconciled), không bị nhân đôi với Speed!
        - Tính đúng delta = |60215.0 - 60200.0| = 15.0
        """
        t_start = datetime(2026, 9, 4, 11, 58, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 9, 4, 12, 2, 0, tzinfo=timezone.utc)

        resp = self.merger.merge_query("BTCUSDT", t_start, t_end)

        self.assertEqual(resp.query_case, QueryCase.CASE_3_HYBRID)
        self.assertEqual(resp.overall_status, CandleStatus.PARTIALLY_RECONCILED)
        self.assertEqual(resp.candles_count, 4)

        # Kiểm tra 2 nến đầu là Reconciled từ Batch
        self.assertEqual(resp.candles[0].status, CandleStatus.RECONCILED)
        self.assertEqual(resp.candles[1].status, CandleStatus.RECONCILED)
        self.assertEqual(resp.candles[1].vwap, 60200.0)  # Chuẩn từ Batch

        # Kiểm tra 2 nến sau là Provisional từ Speed
        self.assertEqual(resp.candles[2].status, CandleStatus.PROVISIONAL)
        self.assertEqual(resp.candles[3].status, CandleStatus.PROVISIONAL)

        # Kiểm tra sai số đối soát tại biên
        self.assertEqual(resp.reconciliation_delta, 15.0)
        self.assertEqual(resp.source_breakdown["batch"], 2)
        self.assertEqual(resp.source_breakdown["speed"], 2)
        self.assertEqual(resp.source_breakdown["deduplicated"], 0)
        self.assertEqual(resp.freshness_lag_seconds, 120.0)

    def test_dedupe_prefers_reconciled_batch_at_same_window(self):
        """Nếu Batch và Speed trùng window_start, Merger ưu tiên Batch để tránh double count."""
        duplicate_speed = dict(self.speed_candles[1])
        duplicate_speed["window_start"] = self.batch_candles[1]["window_start"]
        duplicate_speed["window_end"] = self.batch_candles[1]["window_end"]
        duplicate_speed["vwap"] = 99999.0
        duplicate_speed["volume"] = 99.0

        candles = self.merger._as_candles(
            [self.batch_candles[1]],
            CandleStatus.RECONCILED,
        ) + self.merger._as_candles(
            [duplicate_speed],
            CandleStatus.PROVISIONAL,
        )

        deduped, duplicate_count = self.merger._dedupe_prefer_batch(candles)

        self.assertEqual(duplicate_count, 1)
        self.assertEqual(len(deduped), 1)
        self.assertEqual(deduped[0].status, CandleStatus.RECONCILED)
        self.assertEqual(deduped[0].vwap, 60200.0)

    def test_reconciliation_report(self):
        """Kiểm tra bảng báo cáo đối soát Benchmark 2."""
        t_start = datetime(2026, 9, 4, 11, 59, 0, tzinfo=timezone.utc)
        t_end = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)

        report = self.merger.get_reconciliation_report("BTCUSDT", t_start, t_end)
        self.assertEqual(len(report), 1)
        item = report[0]
        self.assertEqual(item.batch_vwap, 60200.0)
        self.assertEqual(item.speed_vwap, 60215.0)
        self.assertEqual(item.vwap_delta, 15.0)
        self.assertTrue(item.is_reconciled)


class TestFastAPIRoutes(unittest.TestCase):
    """Kiểm thử API Endpoints qua FastAPI TestClient."""

    def setUp(self):
        # Thiết lập mock reader & client vào global merger của app để test siêu tốc (< 0.01s)
        self.mock_wm = datetime(2026, 9, 4, 12, 0, 0, tzinfo=timezone.utc)
        query_merger.watermark_reader.set_mock_watermark(self.mock_wm)
        query_merger.ch_client.set_mock_data("batch_agg", [
            {
                "symbol": "BTCUSDT",
                "window_start": datetime(2026, 9, 4, 11, 0, 0, tzinfo=timezone.utc),
                "window_end": datetime(2026, 9, 4, 11, 1, 0, tzinfo=timezone.utc),
                "open_price": 60000.0, "high_price": 60100.0, "low_price": 59900.0,
                "close_price": 60050.0, "volume": 5.0, "trade_count": 20,
                "vwap": 60020.0, "is_spike": 0,
            }
        ])
        query_merger.ch_client.set_mock_data("speed_agg", [])
        self.client = TestClient(app)

    def tearDown(self):
        # Tra lai trang thai singleton de khong ro sang test khac
        query_merger.watermark_reader.set_mock_watermark(None)
        query_merger.ch_client._mock_data = {}

    def test_health_check(self):
        resp = self.client.get("/health")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["status"], "healthy")
        self.assertEqual(data["service"], "serving_layer")

    def test_watermark_endpoint(self):
        resp = self.client.get("/api/watermark")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["layer"], "batch_layer")
        self.assertIn("watermark_time", data)

    def test_market_endpoint(self):
        resp = self.client.get("/api/market?symbol=BTCUSDT")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["symbol"], "BTCUSDT")
        self.assertIn("query_case", data)
        self.assertIn("candles", data)
        self.assertIn("source_breakdown", data)

    def test_system_status_endpoint(self):
        resp = self.client.get("/api/system/status")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertIn(data["status"], ["ok", "degraded"])
        self.assertIn("dependencies", data)
        self.assertIn("watermark", data)

    def test_latest_speed_candle_endpoint(self):
        resp = self.client.get("/api/speed/latest?symbol=BTCUSDT")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["symbol"], "BTCUSDT")
        self.assertIn(data["cache_status"], ["hit", "miss", "unavailable"])
        self.assertIn("redis_key", data)

    def test_system_alerts_endpoint(self):
        resp = self.client.get("/api/system/alerts")
        self.assertEqual(resp.status_code, 200)
        data = resp.json()
        self.assertEqual(data["status"], "ok")
        self.assertIn("total_alerts", data)
        self.assertIn("alerts", data)


if __name__ == "__main__":
    unittest.main()

