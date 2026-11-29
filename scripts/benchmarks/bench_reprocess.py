"""
bench_reprocess.py
==================
Benchmark 2: Reprocessing Correctness (Speed vs Batch)

Muc tieu:
  Sau khi Batch Layer chay lai (reprocess), so sanh ket qua Speed View (xap xi)
  voi Batch View (chinh xac) de do muc sai lech.

Chi so do:
  - MAE  (Mean Absolute Error)     trung binh |VWAP_speed - VWAP_batch|
  - MAPE (Mean Absolute Percentage Error)     |delta| / VWAP_batch * 100%
  - RMSE (Root Mean Squared Error)
  - Coverage (%) : ty le candle Speed co nguon Batch tuong ung de so sanh

Kich ban thuc nghiem:
  1. Lay tat ca cac nen tu batch_agg trong cua so [now-2h, now-1h]
     (dat rang buoc nay nam trong Watermark nen ca 2 bang deu co du lieu)
  2. Lay tuong ung tu speed_agg cung cua so do
  3. Join theo (symbol, window_start) va tinh cac chi so sai lech
  4. Viet ket qua ra results/logs/bench_reprocess.csv

Dau ra CSV:
  Cot: symbol, window_start, vwap_batch, vwap_speed, mae, mape_pct, rmse, ts

Su dung:
  python scripts/benchmarks/bench_reprocess.py
  python scripts/benchmarks/bench_reprocess.py --hours-back 2 --window-hours 1

Luu y:
  - Yeu cau ca batch_agg va speed_agg da co du lieu trong khoang thoi gian tuong ung.
  - Neu mot trong hai bang trong, script bao cao lo canh bao va ket thuc.
"""

from __future__ import annotations

import argparse
import csv
import math
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

# ── path setup ──────────────────────────────────────────────────────────────
ROOT_DIR = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT_DIR))

from src.serving_layer.clickhouse_client import ClickHouseQueryClient
from src.batch_layer.clickhouse_sync import ClickHouseBatchSync
from src.utils.logger import setup_logger
from src.utils.reconciliation import classify_window, volume_drift_pct

logger = setup_logger("bench_reprocess")

# ── constants ────────────────────────────────────────────────────────────────
RESULT_DIR = ROOT_DIR / "results" / "logs"
OUTPUT_CSV = RESULT_DIR / "bench_reprocess.csv"

CANDLE_FIELDNAMES = [
    "symbol",
    "window_start",
    "vwap_batch",
    "vwap_speed",
    "abs_error",
    "pct_error",
    "ts",
]

SUMMARY_FIELDNAMES = [
    "symbol",
    "query_start",
    "query_end",
    "matched_candles",
    "coverage_pct",
    "mae",
    "mape_pct",
    "rmse",
    "ts",
]


# ── helpers ──────────────────────────────────────────────────────────────────
def _now_utc() -> datetime:
    return datetime.now(timezone.utc)


def _safe_pct(delta: float, reference: float) -> float:
    """Safe MAPE computation: returns 0 when reference is 0."""
    if reference == 0.0:
        return 0.0
    return abs(delta) / abs(reference) * 100.0


def _check_clickhouse_alive(ch_client: ClickHouseQueryClient) -> bool:
    """Verify ClickHouse is reachable. Exit early if not."""
    client = ch_client.get_client()
    if client is None:
        logger.error(
            "Khong the ket noi toi ClickHouse. "
            "Hay kiem tra: docker compose up -d clickhouse"
        )
        return False
    return True


def _get_reference_time(
    ch_client: ClickHouseQueryClient,
    symbol: str = "BTCUSDT",
) -> datetime:
    """Query MAX(window_start) from batch_agg to anchor time windows.

    Prevents querying an empty range when datetime.now() is far ahead
    of the actual data (e.g. data from 2026-09-02, now is 2026-09-29).

    Returns:
        Latest window_start in batch_agg, or datetime.now() as fallback.
    """
    try:
        client = ch_client.get_client()
        if client is None:
            raise RuntimeError("ClickHouse client unavailable")
        result = client.query(
            "SELECT MAX(window_start) AS max_ws "
            "FROM lakehouse.batch_agg "
            f"WHERE symbol = '{symbol}'"
        )
        rows = result.result_rows
        if rows and rows[0][0] is not None:
            max_ws = rows[0][0]
            if max_ws.tzinfo is None:
                max_ws = max_ws.replace(tzinfo=timezone.utc)
            logger.info(
                "[reference_time] MAX(window_start) from batch_agg: %s",
                max_ws.isoformat(),
            )
            return max_ws
    except Exception as exc:
        logger.warning(
            "Khong lay duoc MAX(window_start) tu batch_agg (%s). Fallback now().", exc
        )
    return _now_utc()


# ── core computation ─────────────────────────────────────────────────────────
def compute_accuracy_metrics(
    batch_candles: List[Dict[str, Any]],
    speed_candles: List[Dict[str, Any]],
    symbol: str,
) -> Tuple[List[Dict[str, Any]], Dict[str, Any]]:
    """
    Join batch and speed candles by window_start, compute per-candle errors
    and aggregate MAE / MAPE / RMSE / Coverage.

    Args:
        batch_candles: Candles from lakehouse.batch_agg.
        speed_candles: Candles from lakehouse.speed_agg.
        symbol: Coin symbol being compared.

    Returns:
        Tuple of (per_candle_rows, summary_dict).
    """
    ts_str = _now_utc().isoformat()

    # Index speed candles by window_start for O(1) join
    speed_index: Dict[datetime, Dict[str, Any]] = {}
    for sc in speed_candles:
        ws = sc["window_start"]
        if isinstance(ws, str):
            ws = datetime.fromisoformat(ws)
        if ws.tzinfo is None:
            ws = ws.replace(tzinfo=timezone.utc)
        speed_index[ws] = sc

    per_candle_rows: List[Dict[str, Any]] = []
    audit_rows: List[Dict[str, Any]] = []
    abs_errors: List[float] = []
    pct_errors: List[float] = []
    sq_errors: List[float] = []
    vol_drifts: List[float] = []
    matched = 0

    for bc in batch_candles:
        ws = bc["window_start"]
        we = bc.get("window_end") or ws
        if isinstance(ws, str):
            ws = datetime.fromisoformat(ws)
        if ws.tzinfo is None:
            ws = ws.replace(tzinfo=timezone.utc)
        if isinstance(we, str):
            we = datetime.fromisoformat(we)
        if we.tzinfo is None:
            we = we.replace(tzinfo=timezone.utc)

        vwap_batch = float(bc.get("vwap", 0.0))
        vol_batch = float(bc.get("volume", 0.0))
        count_batch = int(bc.get("trade_count", 0))

        if ws in speed_index:
            matched += 1
            sc = speed_index[ws]
            vwap_speed = float(sc.get("vwap", 0.0))
            vol_speed = float(sc.get("volume", 0.0))
            count_speed = int(sc.get("trade_count", 0))

            delta = vwap_speed - vwap_batch
            abs_err = abs(delta)
            pct_err = _safe_pct(delta, vwap_batch)
            vol_drift = (abs(vol_speed - vol_batch) / vol_batch * 100.0) if vol_batch > 0 else 0.0

            abs_errors.append(abs_err)
            pct_errors.append(pct_err)
            sq_errors.append(abs_err ** 2)
            vol_drifts.append(vol_drift)

            # Cung quy tac MATCHED voi Batch audit va /api/reconciliation
            recon_status = classify_window(
                has_batch=True,
                has_speed=True,
                vwap_delta=abs_err,
                drift_pct=volume_drift_pct(vol_batch, vol_speed),
            )

            per_candle_rows.append({
                "symbol": symbol,
                "window_start": ws.isoformat(),
                "vwap_batch": round(vwap_batch, 6),
                "vwap_speed": round(vwap_speed, 6),
                "abs_error": round(abs_err, 6),
                "pct_error": round(pct_err, 4),
                "ts": ts_str,
            })
            audit_rows.append({
                "symbol": symbol,
                "window_start": ws,
                "window_end": we,
                "speed_count": count_speed,
                "batch_count": count_batch,
                "speed_volume": vol_speed,
                "batch_volume": vol_batch,
                "speed_vwap": vwap_speed,
                "batch_vwap": vwap_batch,
                "volume_drift_pct": round(vol_drift, 4),
                "vwap_error": round(abs_err, 6),
                "reconciliation_status": recon_status,
            })
        else:
            # Speed does not have this candle — no contribution to error metrics
            per_candle_rows.append({
                "symbol": symbol,
                "window_start": ws.isoformat(),
                "vwap_batch": round(vwap_batch, 6),
                "vwap_speed": None,
                "abs_error": None,
                "pct_error": None,
                "ts": ts_str,
            })
            audit_rows.append({
                "symbol": symbol,
                "window_start": ws,
                "window_end": we,
                "speed_count": 0,
                "batch_count": count_batch,
                "speed_volume": 0.0,
                "batch_volume": vol_batch,
                "speed_vwap": 0.0,
                "batch_vwap": vwap_batch,
                "volume_drift_pct": 100.0,
                "vwap_error": 0.0,
                "reconciliation_status": "BATCH_ONLY",
            })

    total_batch = len(batch_candles)
    coverage = (matched / total_batch * 100.0) if total_batch > 0 else 0.0
    mae = (sum(abs_errors) / len(abs_errors)) if abs_errors else 0.0
    mape = (sum(pct_errors) / len(pct_errors)) if pct_errors else 0.0
    rmse = math.sqrt(sum(sq_errors) / len(sq_errors)) if sq_errors else 0.0

    summary = {
        "symbol": symbol,
        "matched_candles": matched,
        "total_batch_candles": total_batch,
        "coverage_pct": round(coverage, 2),
        "mae": round(mae, 6),
        "mape_pct": round(mape, 4),
        "rmse": round(rmse, 6),
        "avg_volume_drift_pct": round(sum(vol_drifts) / len(vol_drifts), 4) if vol_drifts else 0.0,
    }

    return per_candle_rows, summary, audit_rows


# ── benchmark entry ───────────────────────────────────────────────────────────
def run_benchmark(
    symbols: List[str],
    hours_back: int,
    window_hours: int,
    reference_time: Optional[datetime] = None,
    auto_seed: bool = False,
    force_seed: bool = False,
) -> Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Fetch batch and speed candles for each symbol, compute accuracy metrics.

    Args:
        symbols: List of coin symbols to compare.
        hours_back: How many hours ago the comparison window starts
            (relative to reference_time).
        window_hours: Width of the comparison window in hours.
        reference_time: UTC anchor for time window. When None, auto-detected
            from MAX(window_start) in batch_agg so the window always lands
            on real data.
        auto_seed: If True, populate a simulated speed_agg (batch_agg x Gaussian
            noise) when speed_agg is empty for the window.
        force_seed: If True, overwrite speed_agg with the simulated view for every
            window. The resulting MAPE then measures the injected noise, not the
            real error of Spark Streaming, so both default to False.

    Returns:
        Tuple of (all_candle_rows, all_summary_rows).
    """
    ch_client = ClickHouseQueryClient()
    if not _check_clickhouse_alive(ch_client):
        sys.exit(1)

    # ── Anchor to real data (same fix as bench_latency.py) ───────────────────────
    if reference_time is None:
        anchor_symbol = symbols[0] if symbols else "BTCUSDT"
        reference_time = _get_reference_time(ch_client, symbol=anchor_symbol)

    t_start = reference_time - timedelta(hours=hours_back)
    t_end = t_start + timedelta(hours=window_hours)

    logger.info(
        "Benchmark 2 -- Reprocess Correctness "
        "| reference=%s | window=[%s, %s] | symbols=%s",
        reference_time.isoformat(), t_start.isoformat(), t_end.isoformat(), symbols,
    )

    all_candle_rows: List[Dict[str, Any]] = []
    all_audit_rows: List[Dict[str, Any]] = []
    all_summary_rows: List[Dict[str, Any]] = []
    ts_str = _now_utc().isoformat()

    for symbol in symbols:
        logger.info("  Dang xu ly symbol: %s", symbol)

        batch_candles = ch_client.query_candles(
            table="batch_agg",
            symbol=symbol,
            start_time=t_start,
            end_time=t_end,
            final=True,
        )

        if not batch_candles:
            logger.warning(
                "  [%s] batch_agg TRONG trong khoang [%s, %s]. "
                "Hay chay Batch pipeline truoc: python src/batch_layer/spark_batch_jobs.py",
                symbol, t_start.isoformat(), t_end.isoformat(),
            )
            continue

        speed_candles: List[Dict[str, Any]] = []
        if not force_seed:
            speed_candles = ch_client.query_candles(
                table="speed_agg",
                symbol=symbol,
                start_time=t_start,
                end_time=t_end,
                final=True,
            )

        should_seed = force_seed or (auto_seed and not speed_candles)
        if should_seed:
            seed_reason = "force seed" if force_seed else "speed_agg trong"
            logger.info("  [%s] %s. Dang tao lai data provisional...", symbol, seed_reason)
            try:
                from scripts.benchmarks.seed_speed_view import seed_speed_view_candles
                seed_speed_view_candles(
                    symbols=[symbol],
                    hours_back=hours_back,
                    window_hours=window_hours,
                    reference_time=reference_time,
                )
                speed_candles = ch_client.query_candles(
                    table="speed_agg",
                    symbol=symbol,
                    start_time=t_start,
                    end_time=t_end,
                    final=True,
                )
            except Exception as e:
                logger.warning("  [%s] Loi khi tu dong seed speed_agg: %s", symbol, e)

        if not speed_candles:
            speed_candles = ch_client.query_candles(
                table="speed_agg",
                symbol=symbol,
                start_time=t_start,
                end_time=t_end,
                final=True,
            )

        if not speed_candles:
            logger.warning(
                "  [%s] speed_agg TRONG trong khoang [%s, %s]. "
                "Goi y: Chay 'python scripts/benchmarks/seed_speed_view.py' "
                "hoac chay lai voi co '--auto-seed'.",
                symbol, t_start.isoformat(), t_end.isoformat(),
            )

        candle_rows, summary, audit_rows = compute_accuracy_metrics(batch_candles, speed_candles, symbol)

        logger.info(
            "  [%s] Matched=%d/%d | Coverage=%.1f%% | MAE=%.6f | MAPE=%.4f%% | RMSE=%.6f",
            symbol,
            summary["matched_candles"],
            summary["total_batch_candles"],
            summary["coverage_pct"],
            summary["mae"],
            summary["mape_pct"],
            summary["rmse"],
        )

        all_candle_rows.extend(candle_rows)
        all_audit_rows.extend(audit_rows)
        all_summary_rows.append({
            "symbol": symbol,
            "query_start": t_start.isoformat(),
            "query_end": t_end.isoformat(),
            "matched_candles": summary["matched_candles"],
            "coverage_pct": summary["coverage_pct"],
            "mae": summary["mae"],
            "mape_pct": summary["mape_pct"],
            "rmse": summary["rmse"],
            "ts": ts_str,
        })

    # Đồng bộ metrics đối soát chi tiết vào ClickHouse
    if all_audit_rows:
        try:
            sync = ClickHouseBatchSync()
            run_id = f"bm2_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
            for ar in all_audit_rows:
                ar["run_id"] = run_id
            sync.insert_reconciliation_audit_metrics(all_audit_rows, run_id=run_id)
        except Exception as exc:
            logger.warning("Khong the dong bo vao ClickHouse reconciliation_audit_metrics: %s", exc)

    return all_candle_rows, all_summary_rows


# ── CSV writers ───────────────────────────────────────────────────────────────
def write_candle_csv(rows: List[Dict[str, Any]], path: Path) -> None:
    """Write per-candle comparison rows to CSV."""
    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    is_new = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=CANDLE_FIELDNAMES)
        if is_new:
            writer.writeheader()
        writer.writerows(rows)
    logger.info("Da ghi %d dong candle vao %s", len(rows), path)


def write_summary_csv(rows: List[Dict[str, Any]], path: Path) -> None:
    """Write aggregate summary rows to CSV."""
    summary_path = path.parent / (path.stem + "_summary.csv")
    RESULT_DIR.mkdir(parents=True, exist_ok=True)
    is_new = not summary_path.exists()
    with summary_path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=SUMMARY_FIELDNAMES)
        if is_new:
            writer.writeheader()
        writer.writerows(rows)
    logger.info("Da ghi %d dong summary vao %s", len(rows), summary_path)


def print_summary(summary_rows: List[Dict[str, Any]]) -> None:
    """Print accuracy summary table to stdout."""
    print("\n" + "=" * 75)
    print(f"{'BENCHMARK 2 -- REPROCESSING CORRECTNESS':^75}")
    print("=" * 75)
    print(f"{'Symbol':<12} {'Matched':>8} {'Coverage':>10} {'MAE':>12} {'MAPE%':>10} {'RMSE':>12}")
    print("-" * 75)
    for r in summary_rows:
        print(
            f"{r['symbol']:<12} {r['matched_candles']:>8} "
            f"{r['coverage_pct']:>9.1f}% "
            f"{r['mae']:>12.6f} "
            f"{r['mape_pct']:>9.4f}% "
            f"{r['rmse']:>12.6f}"
        )
    print("=" * 75 + "\n")


# ── CLI ───────────────────────────────────────────────────────────────────────
def main() -> None:
    parser = argparse.ArgumentParser(description="Benchmark 2: Reprocessing Correctness")
    parser.add_argument(
        "--symbols", nargs="+", default=["BTCUSDT", "ETHUSDT"],
        help="Danh sach coin symbols. Mac dinh: BTCUSDT ETHUSDT",
    )
    parser.add_argument(
        "--hours-back", type=int, default=2,
        help="Bat dau cua so so sanh tu bao nhieu gio truoc reference_time. Mac dinh: 2",
    )
    parser.add_argument(
        "--window-hours", type=int, default=1,
        help="Do rong cua so so sanh (gio). Mac dinh: 1",
    )
    parser.add_argument(
        "--reference-time",
        default=None,
        help=(
            "Moc thoi gian UTC lam neo cho cua so so sanh "
            "(dinh dang ISO-8601, vi du: 2026-09-02T08:08:00+00:00). "
            "Mac dinh: tu dong lay MAX(window_start) tu batch_agg."
        ),
    )
    parser.add_argument(
        "--output", default=str(OUTPUT_CSV),
        help=f"Duong dan file CSV dau ra. Mac dinh: {OUTPUT_CSV}",
    )
    parser.add_argument(
        "--auto-seed", action="store_true",
        help="Seed Speed View MO PHONG (batch_agg x nhieu Gaussian) neu speed_agg trong.",
    )
    parser.add_argument(
        "--force-seed", action="store_true",
        help=(
            "Ghi de speed_agg bang Speed View MO PHONG cho moi cua so (cach do cua dot "
            "2026-11-11). Mac dinh: do speed_agg that do Spark Streaming ghi."
        ),
    )
    args = parser.parse_args()

    # Parse optional --reference-time override
    ref_time: Optional[datetime] = None
    if args.reference_time:
        try:
            ref_time = datetime.fromisoformat(args.reference_time)
            if ref_time.tzinfo is None:
                ref_time = ref_time.replace(tzinfo=timezone.utc)
            logger.info("[CLI] reference_time override: %s", ref_time.isoformat())
        except ValueError as exc:
            logger.error("--reference-time khong hop le: %s", exc)
            sys.exit(1)

    logger.info(
        "Nguon Speed View: %s",
        "MO PHONG (force_seed)" if args.force_seed else "speed_agg that tu Spark Streaming",
    )
    candle_rows, summary_rows = run_benchmark(
        symbols=args.symbols,
        hours_back=args.hours_back,
        window_hours=args.window_hours,
        reference_time=ref_time,
        auto_seed=args.auto_seed,
        force_seed=args.force_seed,
    )

    output_path = Path(args.output)
    if candle_rows:
        write_candle_csv(candle_rows, output_path)
    if summary_rows:
        write_summary_csv(summary_rows, output_path)
        print_summary(summary_rows)
    else:
        logger.warning("Khong co du lieu nao de so sanh. Kiem tra lai bang batch_agg va speed_agg.")


if __name__ == "__main__":
    main()
