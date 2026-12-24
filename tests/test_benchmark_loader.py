"""Unit tests for dynamic benchmark_loader and GET /api/benchmarks/summary."""

from __future__ import annotations

from fastapi.testclient import TestClient

from src.serving_layer.api_routes import app
from src.serving_layer.benchmark_loader import _load_bm3_compaction, load_benchmarks_summary


def test_load_benchmarks_summary_reads_real_logs():
    summary = load_benchmarks_summary()
    assert summary["source"] == "live_logs"
    assert len(summary["bm1_latency"]["scenarios"]) == 3
    assert summary["bm1_latency"]["case3_p50_ms"] > 100.0
    assert any(r["mode"] == "real_spark" for r in summary["bm2_reprocess"]["runs"])
    assert summary["bm3_compaction"]["files_before"] >= 50
    assert summary["bm3_compaction"]["files_after"] < summary["bm3_compaction"]["files_before"]
    assert summary["bm3_compaction"]["warm_speedup"] > 1.0
    assert summary["bm4_dq_gate"]["fp"] == 0
    assert summary["bm4_dq_gate"]["fn"] == 0
    assert len(summary["chaos_tests"]) == 4
    assert summary["medallion_ops"]["committed_runs"] >= 64
    assert summary["medallion_ops"]["bronze_rows"] >= 1_483_253


def test_api_benchmarks_summary_endpoint():
    client = TestClient(app)
    resp = client.get("/api/benchmarks/summary")
    assert resp.status_code == 200
    data = resp.json()
    assert data["source"] == "live_logs"
    assert "medallion_ops" in data
    assert data["medallion_ops"]["total_runs"] >= 74


def test_bm3_sizes_come_from_csv_or_stay_empty(tmp_path):
    header = "mode,phase,read_latency_ms,file_count,compaction_duration_s,ts,total_size_mb\n"
    path = tmp_path / "bench_compaction.csv"
    for before_mb, after_mb, expected in [("30", "28", (0.5, 7.0)), ("", "", (None, None))]:
        rows = [f"real,before,200,60,0,2027-01-01T00:00:00,{before_mb}\n"] * 2
        rows += [f"real,after,100,4,5,2027-01-01T00:00:00,{after_mb}\n"] * 2
        path.write_text(header + "".join(rows), encoding="utf-8")
        bm3 = _load_bm3_compaction(tmp_path)
        assert (bm3["avg_mb_before"], bm3["avg_mb_after"]) == expected
