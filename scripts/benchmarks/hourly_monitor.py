"""
hourly_monitor.py
=================
Giám sát & chẩn đoán định kỳ (mặc định mỗi 1 giờ) trên Serving API đang chạy
(ưu tiên cụm Docker Lambda đầy đủ ở máy nhà: http://localhost:8000).

Mỗi lần đo ghi 1 dòng / symbol gồm 3 nhóm chỉ số:
  - BM1 (Độ trễ truy vấn): P50/P95 của /api/market cho 3 trường hợp
      Lịch sử [W-30m, W) · Thời gian thực [W, now) · Kết hợp [now-60m, now)
  - BM2 (Độ chính xác đối soát): trên /api/reconciliation của 60 phút gần nhất —
      tỷ lệ cửa sổ đã đối soát, |ΔVWAP| trung bình / lớn nhất, ΔV% trung bình
  - Chất lượng dữ liệu: số phút bị thiếu nến, độ trễ mốc chốt sổ W,
      số nến có giá trị bất thường (high < low, giá <= 0, open/close ngoài [low, high]...),
      số bản ghi trong khu vực cách ly.

Kết quả được ghi vào:
  - results/logs/bench_hourly_monitor.csv (file mới, không đụng tới CSV benchmark cũ)
  - Bảng `cloud_benchmark_runs` trên TiDB Cloud (để Web xem lịch sử cả khi máy nhà tắt)

Cách dùng:
    python scripts/benchmarks/hourly_monitor.py                 # đo 1 lần
    python scripts/benchmarks/hourly_monitor.py --loop          # đo mỗi giờ
    python scripts/benchmarks/hourly_monitor.py --symbols BTCUSDT ETHUSDT --runs 10
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import os
import sys
import time
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
sys.path.insert(0, ROOT_DIR)

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(ROOT_DIR, ".env"))
except ImportError:
    pass

from src.utils import tidb_client  # noqa: E402
from src.utils.logger import setup_logger  # noqa: E402

logger = setup_logger("hourly_monitor")

CSV_PATH = os.path.join(ROOT_DIR, "results", "logs", "bench_hourly_monitor.csv")

# Ngưỡng chẩn đoán (đồng bộ với AlertManager: lag > 900 s WARNING, >= 1800 s CRITICAL)
WATERMARK_LAG_WARN_S = 900
WATERMARK_LAG_FAIL_S = 1800
COVERAGE_WARN_PCT = 90.0
MISSING_MINUTES_WARN = 2
VOLUME_DRIFT_WARN_PCT = 5.0


# =============================================================================
# Hàm tính toán thuần (không phụ thuộc mạng — dùng cho unit test)
# =============================================================================

def percentile(values: List[float], q: float) -> Optional[float]:
    """Tính phân vị q (0-100) theo nội suy tuyến tính.

    Args:
        values: Danh sách giá trị.
        q: Phân vị cần tính (vd 50, 95).

    Returns:
        Giá trị phân vị làm tròn 2 chữ số, hoặc None nếu danh sách rỗng.
    """
    clean = sorted(float(v) for v in values if v is not None)
    if not clean:
        return None
    if len(clean) == 1:
        return round(clean[0], 2)
    pos = (len(clean) - 1) * q / 100.0
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return round(clean[lo], 2)
    return round(clean[lo] + (clean[hi] - clean[lo]) * (pos - lo), 2)


def _parse_dt(value: Any) -> Optional[datetime]:
    """Chuyển ISO string / datetime sang datetime UTC."""
    if value is None:
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def compute_reconciliation_metrics(report: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Tính chỉ số BM2 từ báo cáo /api/reconciliation.

    Args:
        report: Danh sách ReconciliationDetail (dạng dict).

    Returns:
        Dict gồm tổng cửa sổ, số đã đối soát, coverage %, |ΔVWAP| TB/max, ΔV% TB.
    """
    total = len(report)
    reconciled = sum(1 for r in report if r.get("is_reconciled"))
    deltas = [abs(float(r["vwap_delta"])) for r in report if r.get("vwap_delta") is not None]
    drifts = [abs(float(r["volume_drift_pct"])) for r in report if r.get("volume_drift_pct") is not None]
    return {
        "bm2_windows_total": total,
        "bm2_windows_reconciled": reconciled,
        "bm2_coverage_pct": round(reconciled / total * 100.0, 2) if total else None,
        "bm2_mean_abs_vwap_delta": round(sum(deltas) / len(deltas), 6) if deltas else None,
        "bm2_max_abs_vwap_delta": round(max(deltas), 6) if deltas else None,
        "bm2_mean_volume_drift_pct": round(sum(drifts) / len(drifts), 6) if drifts else None,
    }


def is_invalid_candle(candle: Dict[str, Any]) -> bool:
    """Kiểm tra một cây nến có giá trị bất thường hay không.

    Args:
        candle: Bản ghi nến OHLCV.

    Returns:
        True nếu vi phạm ràng buộc OHLCV cơ bản.
    """
    try:
        o = float(candle["open_price"])
        h = float(candle["high_price"])
        lo = float(candle["low_price"])
        c = float(candle["close_price"])
        v = float(candle.get("volume", 0.0))
        vwap = float(candle.get("vwap", c))
    except (KeyError, TypeError, ValueError):
        return True
    values = (o, h, lo, c, v, vwap)
    if any(math.isnan(x) or math.isinf(x) for x in values):
        return True
    if min(o, h, lo, c) <= 0 or v < 0:
        return True
    if h < lo or not (lo <= o <= h) or not (lo <= c <= h):
        return True
    # VWAP phải nằm trong biên độ nến (cho phép sai số làm tròn nhỏ)
    tol = max(h * 1e-6, 1e-9)
    if v > 0 and not (lo - tol <= vwap <= h + tol):
        return True
    return False


def compute_dq_metrics(
    candles: List[Dict[str, Any]],
    window_start: datetime,
    window_end: datetime,
) -> Dict[str, Any]:
    """Tính chỉ số chất lượng dữ liệu trên chuỗi nến 1 phút.

    Args:
        candles: Danh sách nến trả về từ /api/market.
        window_start: Mốc bắt đầu cửa sổ kiểm tra (đã làm tròn phút).
        window_end: Mốc kết thúc (loại trừ) — chỉ tính các phút đã đóng hoàn toàn.

    Returns:
        Dict gồm số phút kỳ vọng, số phút thiếu, số nến bất thường.
    """
    expected = max(0, int((window_end - window_start).total_seconds() // 60))
    present = set()
    invalid = 0
    for c in candles:
        ws = _parse_dt(c.get("window_start"))
        if ws is None:
            invalid += 1
            continue
        ws = ws.replace(second=0, microsecond=0)
        if window_start <= ws < window_end:
            present.add(ws)
        if is_invalid_candle(c):
            invalid += 1
    return {
        "dq_expected_minutes": expected,
        "dq_missing_minutes": max(0, expected - len(present)),
        "dq_invalid_candles": invalid,
    }


def classify_status(row: Dict[str, Any]) -> Tuple[str, str]:
    """Chẩn đoán tổng hợp PASS / WARN / FAIL từ các chỉ số đã đo.

    Args:
        row: Dict chỉ số của một lần đo.

    Returns:
        Tuple (trạng thái, ghi chú tiếng Việt).
    """
    fails: List[str] = []
    warns: List[str] = []

    lag = row.get("dq_watermark_lag_s")
    if lag is not None:
        if lag >= WATERMARK_LAG_FAIL_S:
            fails.append(f"mốc chốt sổ trễ {lag / 60:.0f} phút")
        elif lag > WATERMARK_LAG_WARN_S:
            warns.append(f"mốc chốt sổ trễ {lag / 60:.0f} phút")

    if (row.get("dq_invalid_candles") or 0) > 0:
        fails.append(f"{row['dq_invalid_candles']} nến có giá trị bất thường")

    missing = row.get("dq_missing_minutes") or 0
    if missing > MISSING_MINUTES_WARN:
        warns.append(f"thiếu {missing} phút nến")

    coverage = row.get("bm2_coverage_pct")
    if coverage is not None and coverage < COVERAGE_WARN_PCT:
        warns.append(f"đối soát mới đạt {coverage:.1f}%")

    drift = row.get("bm2_mean_volume_drift_pct")
    if drift is not None and drift > VOLUME_DRIFT_WARN_PCT:
        warns.append(f"lệch khối lượng TB {drift:.2f}%")

    if row.get("bm1_hybrid_p50_ms") is None:
        fails.append("không đo được độ trễ truy vấn")

    if fails:
        return "FAIL", "; ".join(fails + warns)
    if warns:
        return "WARN", "; ".join(warns)
    return "PASS", "Mọi chỉ số trong ngưỡng"


# =============================================================================
# Gọi Serving API
# =============================================================================

def _get_json(url: str, timeout: float = 15.0) -> Tuple[Any, float]:
    """Gọi GET và trả về (payload JSON, thời gian phản hồi ms)."""
    t0 = time.perf_counter()
    req = urllib.request.Request(url, headers={"User-Agent": "LambdaHourlyMonitor/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        body = resp.read().decode("utf-8")
    elapsed_ms = (time.perf_counter() - t0) * 1000.0
    return json.loads(body), elapsed_ms


def _range_qs(symbol: str, start: datetime, end: datetime) -> str:
    return urllib.parse.urlencode({
        "symbol": symbol,
        "start_time": start.isoformat(),
        "end_time": end.isoformat(),
    })


def measure_latency(base: str, symbol: str, start: datetime, end: datetime, runs: int) -> Tuple[Optional[float], Optional[float]]:
    """Đo P50/P95 độ trễ /api/market cho một khoảng thời gian.

    Args:
        base: URL gốc của Serving API.
        symbol: Cặp giao dịch.
        start: Mốc bắt đầu.
        end: Mốc kết thúc.
        runs: Số lần lặp đo.

    Returns:
        Tuple (P50, P95) tính bằng ms; None nếu không đo được.
    """
    if start >= end:
        return None, None
    url = f"{base}/api/market?{_range_qs(symbol, start, end)}"
    samples: List[float] = []
    try:
        _get_json(url)  # warm-up, không tính
    except Exception:
        pass
    for _ in range(max(1, runs)):
        try:
            _, ms = _get_json(url)
            samples.append(ms)
        except Exception as exc:
            logger.warning("Lỗi đo độ trễ %s: %s", url, exc)
    return percentile(samples, 50), percentile(samples, 95)


def run_once(base: str, symbols: List[str], runs: int) -> List[Dict[str, Any]]:
    """Thực hiện một lần đo cho danh sách symbol.

    Args:
        base: URL gốc của Serving API.
        symbols: Danh sách cặp giao dịch.
        runs: Số lần lặp đo độ trễ cho mỗi trường hợp.

    Returns:
        Danh sách dòng kết quả (mỗi symbol một dòng).
    """
    base = base.rstrip("/")
    now = datetime.now(timezone.utc)
    run_id = f"hm_{now.strftime('%Y%m%d_%H%M%S')}"

    try:
        health, _ = _get_json(f"{base}/health", timeout=60)
        source_mode = str(health.get("mode", "local_lakehouse"))
    except Exception as exc:
        logger.error("Serving API %s không phản hồi: %s", base, exc)
        return []

    try:
        status, _ = _get_json(f"{base}/api/system/status")
    except Exception:
        status = {}
    wm = _parse_dt((status.get("watermark") or {}).get("watermark_time")) or now
    lag_s = (status.get("watermark") or {}).get("freshness_lag_seconds")
    if lag_s is None:
        lag_s = max((now - wm).total_seconds(), 0.0)

    try:
        dq_payload, _ = _get_json(f"{base}/api/dq/quarantine?limit=1000")
        quarantine_count = int(dq_payload.get("count", 0)) if dq_payload.get("connected", True) else None
    except Exception:
        quarantine_count = None

    rows: List[Dict[str, Any]] = []
    for sym in symbols:
        sym = sym.strip().upper()
        row: Dict[str, Any] = {
            "run_id": run_id,
            "measured_at": now.isoformat(),
            "source_mode": source_mode,
            "symbol": sym,
            "watermark_time": wm.isoformat(),
            "dq_watermark_lag_s": round(float(lag_s), 1),
            "dq_quarantine_count": quarantine_count,
        }

        # BM1 — 3 trường hợp phân luồng theo mốc W
        hist = measure_latency(base, sym, wm - timedelta(minutes=30), wm, runs)
        real = measure_latency(base, sym, wm, now, runs) if wm < now else (None, None)
        hybrid = measure_latency(base, sym, now - timedelta(minutes=60), now, runs)
        row.update({
            "bm1_history_p50_ms": hist[0],
            "bm1_history_p95_ms": hist[1],
            "bm1_realtime_p50_ms": real[0],
            "bm1_realtime_p95_ms": real[1],
            "bm1_hybrid_p50_ms": hybrid[0],
            "bm1_hybrid_p95_ms": hybrid[1],
        })

        # BM2 — đối soát 60 phút gần nhất
        try:
            report, _ = _get_json(f"{base}/api/reconciliation?{_range_qs(sym, now - timedelta(minutes=60), now)}")
            report = report if isinstance(report, list) else (report.get("report") or [])
        except Exception as exc:
            logger.warning("Không đọc được báo cáo đối soát %s: %s", sym, exc)
            report = []
        row.update(compute_reconciliation_metrics(report))

        # Chất lượng dữ liệu — chỉ xét các phút đã đóng hoàn toàn
        dq_end = now.replace(second=0, microsecond=0) - timedelta(minutes=1)
        dq_start = dq_end - timedelta(minutes=60)
        try:
            market, _ = _get_json(f"{base}/api/market?{_range_qs(sym, dq_start, dq_end)}")
            candles = market.get("candles") or market.get("data") or []
        except Exception as exc:
            logger.warning("Không đọc được nến %s: %s", sym, exc)
            candles = []
        row.update(compute_dq_metrics(candles, dq_start, dq_end))

        row["overall_status"], row["notes"] = classify_status(row)
        rows.append(row)
        logger.info("[%s] %s · %s · %s", run_id, sym, row["overall_status"], row["notes"])
    return rows


def append_csv(rows: List[Dict[str, Any]], path: str = CSV_PATH) -> None:
    """Ghi nối kết quả vào CSV (tạo header nếu file chưa có).

    Args:
        rows: Danh sách dòng kết quả.
        path: Đường dẫn file CSV.
    """
    if not rows:
        return
    os.makedirs(os.path.dirname(path), exist_ok=True)
    write_header = not os.path.exists(path)
    with open(path, "a", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=tidb_client.MONITOR_COLUMNS, extrasaction="ignore")
        if write_header:
            writer.writeheader()
        for r in rows:
            writer.writerow(r)


def persist(rows: List[Dict[str, Any]]) -> None:
    """Lưu kết quả ra CSV và TiDB Cloud (nếu đã cấu hình)."""
    append_csv(rows)
    if tidb_client.is_configured():
        synced = sum(1 for r in rows if tidb_client.insert_monitor_run(r))
        logger.info("Đã đồng bộ %d/%d dòng giám sát lên TiDB Cloud.", synced, len(rows))


def main() -> None:
    """Điểm vào CLI."""
    parser = argparse.ArgumentParser(description="Giám sát & chẩn đoán Serving API định kỳ.")
    parser.add_argument("--base-url", default=os.getenv("MONITOR_BASE_URL", "http://localhost:8000"))
    parser.add_argument("--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"])
    parser.add_argument("--runs", type=int, default=10, help="Số lần lặp đo độ trễ mỗi trường hợp")
    parser.add_argument("--loop", action="store_true", help="Chạy lặp lại theo chu kỳ")
    parser.add_argument("--interval", type=int, default=3600, help="Chu kỳ đo (giây), mặc định 3600")
    args = parser.parse_args()

    while True:
        try:
            persist(run_once(args.base_url, args.symbols, args.runs))
        except Exception as exc:
            logger.error("Lần đo thất bại: %s", exc)
        if not args.loop:
            break
        time.sleep(max(60, args.interval))


if __name__ == "__main__":
    main()
