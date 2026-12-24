"""Unit tests for dynamic benchmark_loader and GET /api/benchmarks/summary."""

from __future__ import annotations

from fastapi.testclient import TestClient

from src.serving_layer.api_routes import app
from src.serving_layer.benchmark_loader import (
    _load_bm3_compaction,
    _load_iceberg_maintenance,
    load_benchmarks_summary,
)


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


def test_bm1_bm2_text_follows_the_logs(tmp_path):
    rq1 = tmp_path / "rq1_rerun_20270102"
    rq1.mkdir()
    rows = [
        f"{sym},{qt},{st},7,5,10,10,12,13,9,14\n"
        for sym in ("ALL", "BTCUSDT")
        for qt in ("Q1_historical", "Q2_realtime", "Q3_hybrid")
        for st in ("batch_only", "speed_only", "lambda")
    ]
    (rq1 / "stats_interp_linear.csv").write_text(
        "symbol,query_type,strategy,n,rows_returned,mean_ms,p50_ms,p95_ms,p99_ms,min_ms,max_ms\n" + "".join(rows),
        encoding="utf-8",
    )
    (tmp_path / "bench_reprocess_summary.csv").write_text(
        "symbol,query_start,query_end,matched_candles,coverage_pct,mae,mape_pct,rmse,ts\n"
        "BTCUSDT,2027-01-01T00:00,2027-01-01T01:00,60,100,1,0.5,1,2027-01-02T00:00:00\n"
        "ETHUSDT,2027-01-01T00:00,2027-01-01T01:00,60,100,1,0.25,1,2027-01-02T00:00:00\n",
        encoding="utf-8",
    )
    summary = load_benchmarks_summary(tmp_path)
    assert summary["bm1_latency"]["total_measurements"] == 63
    assert "63 lượt (7 lượt/ô, 1 cặp BTCUSDT, 02/01/2027)" in summary["bm1_latency"]["insight"]
    assert summary["bm2_reprocess"]["sim_mape_range"] == "0.2500%–0.5000%"
    assert load_benchmarks_summary(tmp_path / "missing")["bm1_latency"] == {}


def test_maintenance_log_round_trip_keeps_last_success_after_a_failure(tmp_path, monkeypatch):
    from src.batch_layer import maintenance

    log = tmp_path / "iceberg_maintenance.jsonl"
    monkeypatch.setattr(maintenance, "MAINTENANCE_LOG_PATH", log)
    assert _load_iceberg_maintenance(tmp_path) == {"latest_run": None, "latest_success": None}

    class FakeJob:
        fail = False

        def __init__(self, spark):
            pass

        def run_bin_packing_compaction(self, **_):
            if FakeJob.fail:
                raise RuntimeError("s3://internal-host down")
            return {"files_before": 9, "files_after": 2, "total_mb_before": 5.0, "total_mb_after": 4.5}

        def __getattr__(self, _name):
            return lambda **_: {}

    monkeypatch.setattr(maintenance, "CompactionJob", FakeJob)
    maintenance.run_table_maintenance(spark=object())
    FakeJob.fail = True
    maintenance.run_table_maintenance(spark=object())
    with log.open("a", encoding="utf-8") as fh:
        fh.write('{"half')

    result = _load_iceberg_maintenance(tmp_path)
    assert result["latest_run"]["status"] == "FAILED"
    assert "reason" not in result["latest_run"]
    assert (result["latest_success"]["files_before"], result["latest_success"]["files_after"]) == (9, 2)
