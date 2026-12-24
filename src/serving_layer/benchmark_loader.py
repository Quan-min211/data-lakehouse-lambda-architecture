"""Dynamic benchmark & Medallion operations loader from results/logs/.

Reads the raw CSV/JSONL experimental logs directly so both the FastAPI endpoint
(GET /api/benchmarks/summary) and the static Web fallback generator
(scripts/export_web_benchmarks.py) always serve real, up-to-date measurements
with zero hard-coded numbers.
"""

from __future__ import annotations

import csv
import json
import math
import statistics
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from src.utils.logger import setup_logger

logger = setup_logger("benchmark_loader")

REPO_ROOT = Path(__file__).resolve().parents[2]
LOGS_DIR = REPO_ROOT / "results" / "logs"

SCENARIO_META = {
    "Q1_historical": {
        "query": "Q1 – Lịch sử (24h)",
        "range": "[T_now − 48h, T_now − 24h) · Trường hợp 1 (batch_agg)",
    },
    "Q2_realtime": {
        "query": "Q2 – Tức thời (5 phút)",
        "range": "[T_now − 5p, T_now) · Trường hợp 2 (speed_agg)",
    },
    "Q3_hybrid": {
        "query": "Q3 – Giao thoa lai (30 phút)",
        "range": "[T_now − 30p, T_now) · Trường hợp 3 (cắt ngang mốc W)",
    },
}


def _safe_float(value: Any, default: float = 0.0) -> float:
    """Convert raw CSV string to float safely."""
    try:
        v = float(value)
        return v if math.isfinite(v) else default
    except (TypeError, ValueError):
        return default


def _safe_int(value: Any, default: int = 0) -> int:
    """Convert raw CSV string to int safely."""
    try:
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _percentile_linear(values: List[float], pct: float) -> float:
    """Compute linear-interpolated percentile matching numpy.percentile(..., method='linear')."""
    if not values:
        return 0.0
    xs = sorted(values)
    if len(xs) == 1:
        return xs[0]
    k = (len(xs) - 1) * (pct / 100.0)
    lo = int(math.floor(k))
    hi = min(lo + 1, len(xs) - 1)
    frac = k - lo
    return xs[lo] + frac * (xs[hi] - xs[lo])


def _load_bm1_latency(logs_dir: Path) -> Dict[str, Any]:
    """Load RQ1 query latency statistics from the latest rq1_rerun_YYYYMMDD directory."""
    rerun_dirs = sorted(
        [d for d in logs_dir.glob("rq1_rerun_*") if d.is_dir() and (
            (d / "stats_interp_linear.csv").exists() or (d / "bench_latency.csv").exists()
        )]
    )
    if not rerun_dirs:
        return {}
    latest_dir = rerun_dirs[-1]
    stats_path = latest_dir / "stats_interp_linear.csv"
    raw_path = latest_dir / "bench_latency.csv"
    source_label = f"{latest_dir.name}/stats_interp_linear.csv"
    try:
        run_day = datetime.strptime(latest_dir.name.replace("rq1_rerun_", ""), "%Y%m%d")
    except ValueError:
        run_day = None
    run_date = f"{run_day:%Y-%m-%d} UTC" if run_day else None

    by_key: Dict[tuple[str, str, str], Dict[str, Any]] = {}

    if stats_path.exists():
        try:
            with stats_path.open("r", encoding="utf-8") as handle:
                for r in csv.DictReader(handle):
                    sym = str(r.get("symbol", "")).upper()
                    qt = str(r.get("query_type", ""))
                    st = str(r.get("strategy", ""))
                    by_key[(sym, qt, st)] = {
                        "n": _safe_int(r.get("n")),
                        "rows": _safe_int(str(r.get("rows_returned", "0")).split("/")[-1]),
                        "mean": round(_safe_float(r.get("mean_ms")), 2),
                        "p50": round(_safe_float(r.get("p50_ms")), 2),
                        "p95": round(_safe_float(r.get("p95_ms")), 2),
                        "p99": round(_safe_float(r.get("p99_ms")), 2),
                        "min": round(_safe_float(r.get("min_ms")), 2),
                        "max": round(_safe_float(r.get("max_ms")), 2),
                    }
        except Exception as exc:
            logger.warning("Failed reading %s: %s", stats_path, exc)

    if not by_key and raw_path.exists():
        source_label = f"{raw_path.parent.name}/bench_latency.csv"
        grouped: Dict[tuple[str, str, str], List[float]] = {}
        rows_map: Dict[tuple[str, str, str], int] = {}
        try:
            with raw_path.open("r", encoding="utf-8") as handle:
                for r in csv.DictReader(handle):
                    sym = str(r.get("symbol", "")).upper()
                    qt = str(r.get("query_type", ""))
                    st = str(r.get("strategy", ""))
                    grouped.setdefault((sym, qt, st), []).append(_safe_float(r.get("latency_ms")))
                    grouped.setdefault(("ALL", qt, st), []).append(_safe_float(r.get("latency_ms")))
                    rows_map[(sym, qt, st)] = _safe_int(r.get("rows_returned"))
                    rows_map[("ALL", qt, st)] = _safe_int(r.get("rows_returned"))
            for key, vals in grouped.items():
                by_key[key] = {
                    "n": len(vals),
                    "rows": rows_map.get(key, 0),
                    "mean": round(statistics.mean(vals), 2),
                    "p50": round(_percentile_linear(vals, 50), 2),
                    "p95": round(_percentile_linear(vals, 95), 2),
                    "p99": round(_percentile_linear(vals, 99), 2),
                    "min": round(min(vals), 2),
                    "max": round(max(vals), 2),
                }
        except Exception as exc:
            logger.warning("Failed reading %s: %s", raw_path, exc)

    scenarios: List[Dict[str, Any]] = []
    for qt in ("Q1_historical", "Q2_realtime", "Q3_hybrid"):
        b_btc = by_key.get(("BTCUSDT", qt, "batch_only"))
        s_btc = by_key.get(("BTCUSDT", qt, "speed_only"))
        l_btc = by_key.get(("BTCUSDT", qt, "lambda"))
        if not (b_btc and s_btc and l_btc):
            continue
        meta = SCENARIO_META.get(qt, {"query": qt, "range": qt})
        b_all = by_key.get(("ALL", qt, "batch_only"), b_btc)
        l_all = by_key.get(("ALL", qt, "lambda"), l_btc)
        pooled_delta = round(l_all["p50"] - b_all["p50"], 2)
        pooled_ratio = round(l_all["p50"] / b_all["p50"], 2) if b_all["p50"] > 0 else 1.0
        scenarios.append({
            "query_type": qt,
            "query": meta["query"],
            "range": meta["range"],
            "rows": b_btc["rows"],
            "batch_only": b_btc,
            "speed_only": s_btc,
            "lambda": l_btc,
            "pooled_delta_p50_ms": pooled_delta,
            "pooled_ratio": pooled_ratio,
        })

    q1 = next((s for s in scenarios if s["query_type"] == "Q1_historical"), None)
    q2 = next((s for s in scenarios if s["query_type"] == "Q2_realtime"), None)
    q3 = next((s for s in scenarios if s["query_type"] == "Q3_hybrid"), None)

    cells = {key: cell for key, cell in by_key.items() if key[0] != "ALL"}
    total_measurements = sum(cell["n"] for cell in cells.values())
    symbols = sorted({key[0] for key in cells})
    runs_per_cell = sorted({cell["n"] for cell in cells.values()})

    insight = ""
    if q1 and q2 and q3:
        insight = (
            f"Đợt đo {total_measurements} lượt ({'–'.join(map(str, runs_per_cell))} lượt/ô, {len(symbols)} cặp {' & '.join(symbols)}"
            f"{f', {run_day:%d/%m/%Y}' if run_day else ''}): "
            f"khi truy vấn nằm trọn một phía của mốc W (Q1, Q2), chiến lược lambda có P50 tương đương đọc đơn bảng "
            f"(chênh lệch gộp {q1['pooled_delta_p50_ms']:+.2f} ms và {q2['pooled_delta_p50_ms']:+.2f} ms). "
            f"Khi cắt ngang mốc W (Q3 – Trường hợp 3), P50 đạt {q3['lambda']['p50']:.2f} ms "
            f"(P95 {q3['lambda']['p95']:.2f} ms, tăng {q3['pooled_delta_p50_ms']:+.2f} ms hay {q3['pooled_ratio']:.2f}×) "
            f"do thực hiện tuần tự 3 lượt đọc ClickHouse."
        )

    return {
        "source": source_label,
        "run_date": run_date,
        "total_measurements": total_measurements,
        "scenarios": scenarios,
        "case3_p50_ms": q3["lambda"]["p50"] if q3 else None,
        "case3_p95_ms": q3["lambda"]["p95"] if q3 else None,
        "case3_ratio": q3["pooled_ratio"] if q3 else None,
        "single_side_delta_range": (
            f"{q2['pooled_delta_p50_ms']:+.2f} đến {q1['pooled_delta_p50_ms']:+.2f} ms"
            if (q1 and q2) else ""
        ),
        "insight": insight,
    }


def _load_bm2_reprocess(logs_dir: Path) -> Dict[str, Any]:
    """Load RQ2 reprocessing results (both simulated 11/11 and real Spark 29/11)."""
    runs: List[Dict[str, Any]] = []

    # 1. Latest non-zero simulated run from bench_reprocess_summary.csv (2026-11-11)
    sim_path = logs_dir / "bench_reprocess_summary.csv"
    if sim_path.exists():
        try:
            with sim_path.open("r", encoding="utf-8") as handle:
                all_sim = [r for r in csv.DictReader(handle) if _safe_int(r.get("matched_candles")) > 0]
            if all_sim:
                latest_ts_prefix = str(all_sim[-1].get("ts", ""))[:19]
                for r in all_sim:
                    if str(r.get("ts", ""))[:19] == latest_ts_prefix:
                        qs = str(r.get("query_start", ""))[:16].replace("T", " ")
                        qe = str(r.get("query_end", ""))[11:16]
                        runs.append({
                            "symbol": str(r.get("symbol", "")).upper(),
                            "mode": "simulated",
                            "mode_label": "Mô phỏng",
                            "window": f"{qs} → {qe} UTC",
                            "matched_candles": _safe_int(r.get("matched_candles")),
                            "coverage_pct": round(_safe_float(r.get("coverage_pct")), 2),
                            "mae": round(_safe_float(r.get("mae")), 4),
                            "mape_pct": round(_safe_float(r.get("mape_pct")), 4),
                            "rmse": round(_safe_float(r.get("rmse")), 4),
                        })
        except Exception as exc:
            logger.warning("Failed reading %s: %s", sim_path, exc)

    # 2. Real Spark Streaming fault-injected run from audit_p0/bench_reprocess_real_summary.csv (2026-11-29)
    real_path = logs_dir / "audit_p0" / "bench_reprocess_real_summary.csv"
    if real_path.exists():
        try:
            with real_path.open("r", encoding="utf-8") as handle:
                for r in csv.DictReader(handle):
                    qs = str(r.get("query_start", ""))[:16].replace("T", " ")
                    qe = str(r.get("query_end", ""))[11:16]
                    runs.append({
                        "symbol": str(r.get("symbol", "")).upper(),
                        "mode": "real_spark",
                        "mode_label": "Spark thật (tiêm 5% lỗi)",
                        "window": f"{qs} → {qe} UTC",
                        "matched_candles": _safe_int(r.get("matched_candles")),
                        "coverage_pct": round(_safe_float(r.get("coverage_pct")), 2),
                        "mae": round(_safe_float(r.get("mae")), 4),
                        "mape_pct": round(_safe_float(r.get("mape_pct")), 4),
                        "rmse": round(_safe_float(r.get("rmse")), 4),
                    })
        except Exception as exc:
            logger.warning("Failed reading %s: %s", real_path, exc)

    # 3. Latest live 8-hour Spark vs Medallion audit from rq2_real_*/bench_reprocess_real_summary.csv
    rq2_dirs = sorted(
        [d for d in logs_dir.glob("rq2_real_*") if (d / "bench_reprocess_real_summary.csv").exists()]
    )
    if rq2_dirs:
        live_path = rq2_dirs[-1] / "bench_reprocess_real_summary.csv"
        try:
            with live_path.open("r", encoding="utf-8") as handle:
                for r in csv.DictReader(handle):
                    qs = str(r.get("query_start", ""))[:16].replace("T", " ")
                    qe = str(r.get("query_end", ""))[11:16]
                    runs.append({
                        "symbol": str(r.get("symbol", "")).upper(),
                        "mode": "real_spark_live",
                        "mode_label": "Spark thật (trực tuyến)",
                        "window": f"{qs} → {qe} UTC",
                        "matched_candles": _safe_int(r.get("matched_candles")),
                        "coverage_pct": round(_safe_float(r.get("coverage_pct")), 2),
                        "mae": round(_safe_float(r.get("mae")), 4),
                        "mape_pct": round(_safe_float(r.get("mape_pct")), 4),
                        "rmse": round(_safe_float(r.get("rmse")), 4),
                    })
        except Exception as exc:
            logger.warning("Failed reading %s: %s", live_path, exc)

    real_btc = next((r for r in runs if r["mode"] == "real_spark" and r["symbol"] == "BTCUSDT"), None)
    live_btc = next((r for r in runs if r["mode"] == "real_spark_live" and r["symbol"] == "BTCUSDT"), None)
    sim_runs = [r for r in runs if r["mode"] == "simulated"]
    sim_mapes = [r["mape_pct"] for r in sim_runs]
    sim_mape_range = f"{min(sim_mapes):.4f}%–{max(sim_mapes):.4f}%" if sim_mapes else None

    insight = ""
    if real_btc:
        live_note = (
            f" Đối soát mở rộng trực tuyến ({live_btc['window']}) khớp {live_btc['matched_candles']} cửa sổ BTCUSDT "
            f"(độ phủ {live_btc['coverage_pct']:.1f}%) với MAE {live_btc['mae']:.4f} USDT (MAPE {live_btc['mape_pct']:.4f}%)."
            if live_btc else ""
        )
        insight = (
            f"Gồm ba lớp đo bổ trợ: lớp Spark thật có tiêm 5% tin trễ và 5% bản trùng "
            f"đạt MAPE {real_btc['mape_pct']:.4f}% trên BTCUSDT ({real_btc['matched_candles']} cửa sổ khớp, MAE {real_btc['mae']:.2f} USDT), "
            # 0.0971% la ky vong ly thuyet E|X| cua nhieu N(0.0002, 0.0012^2) trong seed_speed_view.py, khong phai so do
            f"lớp mô phỏng kiểm chứng công thức trên {sum(r['matched_candles'] for r in sim_runs)} cửa sổ "
            f"(MAPE {sim_mape_range or '--'}, kỳ vọng lý thuyết của nhiễu 0.0971%).{live_note}"
        )

    return {
        "runs": runs,
        "real_btc_mape_pct": real_btc["mape_pct"] if real_btc else None,
        "real_btc_mae": real_btc["mae"] if real_btc else None,
        "real_btc_candles": real_btc["matched_candles"] if real_btc else None,
        "sim_mape_range": sim_mape_range,
        "insight": insight,
    }


def _load_bm3_compaction(logs_dir: Path) -> Dict[str, Any]:
    """Load RQ3 Iceberg compaction metrics from bench_compaction.csv (latest real run)."""
    comp_path = logs_dir / "bench_compaction.csv"
    if not comp_path.exists():
        return {}

    groups: Dict[str, Dict[str, List[Dict[str, Any]]]] = {}
    try:
        with comp_path.open("r", encoding="utf-8") as handle:
            for r in csv.DictReader(handle):
                if str(r.get("mode", "")).lower() != "real":
                    continue
                key = str(r.get("ts", ""))[:19]
                phase = str(r.get("phase", "")).lower()
                if phase in ("before", "after"):
                    groups.setdefault(key, {"before": [], "after": []})[phase].append(r)
    except Exception as exc:
        logger.warning("Failed reading %s: %s", comp_path, exc)
        return {}

    # Pick latest real group with complete before & after series (prefer >= 20 runs & small-file prep >= 50 files)
    candidates = [
        (k, g) for k, g in sorted(groups.items())
        if len(g["before"]) >= 2 and len(g["after"]) >= 2
    ]
    if not candidates:
        return {}
    best_key, grp = max(
        candidates,
        key=lambda kv: (
            1 if len(kv[1]["before"]) >= 20 else 0,
            1 if _safe_int(kv[1]["before"][0].get("file_count")) >= 50 else 0,
            kv[0],
        ),
    )

    before_rows = grp["before"]
    after_rows = grp["after"]
    series_before = [round(_safe_float(r.get("read_latency_ms")), 2) for r in before_rows]
    series_after = [round(_safe_float(r.get("read_latency_ms")), 2) for r in after_rows]

    files_before = _safe_int(before_rows[0].get("file_count"))
    files_after = _safe_int(after_rows[0].get("file_count"))
    file_red_pct = round((1.0 - files_after / files_before) * 100.0, 1) if files_before > 0 else 0.0
    comp_dur = round(_safe_float(after_rows[0].get("compaction_duration_s")), 2)

    warm_b = series_before[1:] if len(series_before) > 1 else series_before
    warm_a = series_after[1:] if len(series_after) > 1 else series_after

    warm_med_b = round(statistics.median(warm_b), 2)
    warm_med_a = round(statistics.median(warm_a), 2)
    warm_speedup = round(warm_med_b / warm_med_a, 2) if warm_med_a > 0 else 1.0

    mean_b = round(statistics.mean(series_before), 2)
    mean_a = round(statistics.mean(series_after), 2)
    mean_speedup = round(mean_b / mean_a, 2) if mean_a > 0 else 1.0

    warm_std_b = round(statistics.stdev(warm_b), 1) if len(warm_b) > 1 else 0.0
    warm_std_a = round(statistics.stdev(warm_a), 1) if len(warm_a) > 1 else 0.0
    warm_std_ratio = round(warm_std_b / warm_std_a, 1) if warm_std_a > 0 else 1.0

    std_b = round(statistics.stdev(series_before), 1) if len(series_before) > 1 else 0.0
    std_a = round(statistics.stdev(series_after), 1) if len(series_after) > 1 else 0.0
    std_ratio = round(std_b / std_a, 1) if std_a > 0 else 1.0

    saved_ms = max(warm_med_b - warm_med_a, 0.0)
    breakeven_reads = int(round((comp_dur * 1000.0) / saved_ms)) if saved_ms > 0 else 0

    # Dot do truoc khi CSV co cot total_size_mb thi de None, khong suy doan
    total_mb_before = _safe_float(before_rows[0].get("total_size_mb")) or None
    total_mb_after = _safe_float(after_rows[0].get("total_size_mb")) or None
    avg_mb_before = round(total_mb_before / files_before, 2) if total_mb_before and files_before > 0 else None
    avg_mb_after = round(total_mb_after / files_after, 2) if total_mb_after and files_after > 0 else None

    insight = (
        f"Gộp tệp bin-packing giảm {files_before} xuống {files_after} tệp Parquet (−{file_red_pct}%) trong {comp_dur:.2f} giây. "
        f"Trên {len(warm_b)} lượt đọc ấm (bỏ lượt lạnh đầu {series_before[0]:.1f} ms), thời gian đọc trung vị cải thiện "
        f"{warm_speedup:.2f}× ({warm_med_b:.1f} → {warm_med_a:.1f} ms) và độ lệch chuẩn giảm {warm_std_ratio:.1f}× "
        f"({warm_std_b:.1f} → {warm_std_a:.1f} ms; tính cả lượt lạnh giảm {std_ratio:.1f}×). Hòa vốn sau khoảng {breakeven_reads} lượt đọc."
    )

    return {
        "run_key": best_key,
        "files_before": files_before,
        "files_after": files_after,
        "file_reduction_pct": file_red_pct,
        "avg_mb_before": avg_mb_before,
        "avg_mb_after": avg_mb_after,
        "total_mb_before": total_mb_before,
        "total_mb_after": total_mb_after,
        "cold_before_ms": series_before[0],
        "cold_after_ms": series_after[0],
        "warm_median_before_ms": warm_med_b,
        "warm_median_after_ms": warm_med_a,
        "warm_speedup": warm_speedup,
        "mean_before_ms": mean_b,
        "mean_after_ms": mean_a,
        "mean_speedup": mean_speedup,
        "warm_stddev_before_ms": warm_std_b,
        "warm_stddev_after_ms": warm_std_a,
        "warm_stddev_ratio": warm_std_ratio,
        "stddev_before_ms": std_b,
        "stddev_after_ms": std_a,
        "stddev_ratio": std_ratio,
        "compaction_duration_s": comp_dur,
        "breakeven_reads": breakeven_reads,
        "series_before": series_before,
        "series_after": series_after,
        "insight": insight,
    }


def _load_bm4_dq_gate(logs_dir: Path) -> Dict[str, Any]:
    """Load BM4 Data Quality Gate metrics from bench_fault_results.csv (latest run_id)."""
    fault_path = logs_dir / "bench_fault_results.csv"
    if not fault_path.exists():
        return {}
    try:
        with fault_path.open("r", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
    except Exception as exc:
        logger.warning("Failed reading %s: %s", fault_path, exc)
        return {}
    if not rows:
        return {}
    latest_id = rows[-1].get("run_id")
    grp = [r for r in rows if r.get("run_id") == latest_id]
    tp = sum(_safe_int(r.get("tp")) for r in grp)
    fp = sum(_safe_int(r.get("fp")) for r in grp)
    fn = sum(_safe_int(r.get("fn")) for r in grp)
    tn = sum(_safe_int(r.get("tn")) for r in grp)
    dups = sum(_safe_int(r.get("duplicates_removed")) for r in grp)
    total = sum(_safe_int(r.get("total_records")) for r in grp)
    durs = [_safe_float(r.get("duration_ms")) for r in grp]
    rpss = [_safe_float(r.get("throughput_rps")) for r in grp]
    precision = tp / (tp + fp) if (tp + fp) > 0 else 1.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 1.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) > 0 else 1.0
    return {
        "run_id": latest_id,
        "iterations": len(grp),
        "total_records": total,
        "tp": tp,
        "fp": fp,
        "fn": fn,
        "tn": tn,
        "duplicates_removed": dups,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1_score": round(f1, 4),
        "median_duration_ms": round(statistics.median(durs), 2) if durs else 0.0,
        "median_throughput_rps": int(round(statistics.median(rpss))) if rpss else 0,
        "peak_throughput_rps": int(round(max(rpss))) if rpss else 0,
    }


def _load_chaos_tests(logs_dir: Path) -> List[Dict[str, Any]]:
    """Load latest 4 Chaos Smoke Test scenarios from chaos_smoke_tests.csv."""
    chaos_path = logs_dir / "chaos_smoke_tests.csv"
    if not chaos_path.exists():
        return []
    try:
        with chaos_path.open("r", encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
    except Exception as exc:
        logger.warning("Failed reading %s: %s", chaos_path, exc)
        return []
    if not rows:
        return []
    latest_ts = str(rows[-1].get("ts", ""))[:19]
    grp = [r for r in rows if str(r.get("ts", ""))[:19] == latest_ts]
    out: List[Dict[str, Any]] = []
    for idx, r in enumerate(grp, 1):
        conv_raw = str(r.get("convergence_s", "0")).rstrip("s")
        tc_name = str(r.get("test_case", f"TC{idx}"))
        code = tc_name.split(":")[0].strip() if ":" in tc_name else f"TC{idx}"
        name = tc_name.split(":", 1)[1].strip() if ":" in tc_name else tc_name
        out.append({
            "code": code,
            "name": name,
            "fault": str(r.get("injected_anomaly", "")),
            "pre_drift": str(r.get("pre_drift", "")),
            "post_drift": str(r.get("post_drift", "")),
            "t_conv_s": round(_safe_float(conv_raw), 4),
            "status": "ĐẠT" if str(r.get("status", "")).upper() == "PASS" else str(r.get("status", "")),
        })
    return out


def _load_medallion_ops(logs_dir: Path) -> Dict[str, Any]:
    """Load real Medallion Iceberg run history from medallion_run_manifest.jsonl."""
    man_path = logs_dir / "medallion_run_manifest.jsonl"
    if not man_path.exists():
        return {"total_runs": 0, "committed_runs": 0, "failed_runs": 0, "by_day": []}
    entries: List[Dict[str, Any]] = []
    try:
        for line in man_path.read_text(encoding="utf-8").splitlines():
            if line.strip():
                entries.append(json.loads(line))
    except Exception as exc:
        logger.warning("Failed reading %s: %s", man_path, exc)
        return {"total_runs": 0, "committed_runs": 0, "failed_runs": 0, "by_day": []}

    by_day_map: Dict[str, List[Dict[str, Any]]] = {}
    for e in entries:
        day = str(e.get("started_at", ""))[:10] or "unknown"
        by_day_map.setdefault(day, []).append(e)

    def _agg_subset(items: List[Dict[str, Any]]) -> Dict[str, Any]:
        com = [e for e in items if e.get("status") == "COMMITTED"]
        fail = [e for e in items if e.get("status") != "COMMITTED"]
        durs: List[float] = []
        for e in com:
            try:
                t0 = datetime.fromisoformat(str(e["started_at"]))
                t1 = datetime.fromisoformat(str(e["completed_at"]))
                durs.append((t1 - t0).total_seconds())
            except Exception:
                pass
        return {
            "total_runs": len(items),
            "committed_runs": len(com),
            "failed_runs": len(fail),
            "watermark_published_runs": sum(1 for e in com if e.get("watermark_published")),
            "bronze_rows": sum(_safe_int((e.get("accounting") or {}).get("bronze_rows")) for e in com),
            "valid_unique": sum(_safe_int((e.get("accounting") or {}).get("valid_unique")) for e in com),
            "rejected": sum(_safe_int((e.get("accounting") or {}).get("rejected")) for e in com),
            "duplicates_removed": sum(_safe_int((e.get("accounting") or {}).get("duplicates_removed")) for e in com),
            "clickhouse_rows": sum(_safe_int(e.get("clickhouse_rows")) for e in com),
            "min_duration_s": round(min(durs), 1) if durs else 0.0,
            "median_duration_s": round(statistics.median(durs), 1) if durs else 0.0,
            "max_duration_s": round(max(durs), 1) if durs else 0.0,
        }

    overall = _agg_subset(entries)
    by_day = [{"date": day, **_agg_subset(items)} for day, items in sorted(by_day_map.items())]
    latest_ts = entries[-1].get("completed_at") or entries[-1].get("started_at") if entries else None

    return {
        **overall,
        "latest_run_at": latest_ts,
        "by_day": by_day,
    }


def _load_iceberg_maintenance(logs_dir: Path) -> Dict[str, Any]:
    """Lần gom tệp vận hành gần nhất và lần thành công gần nhất (khác BM3 là số thực nghiệm)."""
    path = logs_dir / "iceberg_maintenance.jsonl"
    runs: List[Dict[str, Any]] = []
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            try:
                run = json.loads(line)
            except ValueError:  # dòng đang ghi dở
                continue
            # "reason" chứa thông báo lỗi nội bộ, không đưa ra API công khai
            runs.append({k: v for k, v in run.items() if k != "reason"})
    ok = [r for r in runs if r.get("status") == "COMPLETED"]
    return {
        "latest_run": runs[-1] if runs else None,
        "latest_success": ok[-1] if ok else None,
    }


def load_benchmarks_summary(logs_dir: Optional[Path] = None) -> Dict[str, Any]:
    """Assemble full dynamic benchmark & Medallion summary directly from results/logs/.

    Args:
        logs_dir: Optional override directory containing benchmark CSV/JSONL files.

    Returns:
        Dictionary structured for GET /api/benchmarks/summary and web/data/benchmarks.js.
    """
    target_dir = Path(logs_dir) if logs_dir else LOGS_DIR
    bm1 = _load_bm1_latency(target_dir)
    bm2 = _load_bm2_reprocess(target_dir)
    bm3 = _load_bm3_compaction(target_dir)
    bm4 = _load_bm4_dq_gate(target_dir)
    chaos = _load_chaos_tests(target_dir)
    medallion = _load_medallion_ops(target_dir)

    chaos_date = None
    chaos_csv = target_dir / "chaos_smoke_tests.csv"
    if chaos_csv.exists():
        try:
            with chaos_csv.open("r", encoding="utf-8") as fh:
                crows = list(csv.DictReader(fh))
            if crows and crows[-1].get("ts"):
                chaos_date = f"{str(crows[-1]['ts'])[:10]} UTC"
        except Exception:
            pass

    return {
        "source": "live_logs",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "meta": {
            "rq1RunDate": bm1.get("run_date"),
            "chaosRunDate": chaos_date,
            "medallionLatestAt": medallion.get("latest_run_at"),
        },
        "bm1_latency": bm1,
        "bm2_reprocess": bm2,
        "bm3_compaction": bm3,
        "bm4_dq_gate": bm4,
        "chaos_tests": chaos,
        "medallion_ops": medallion,
        "iceberg_maintenance": _load_iceberg_maintenance(target_dir),
    }
