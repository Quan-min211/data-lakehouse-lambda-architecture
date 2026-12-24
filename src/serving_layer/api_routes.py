"""
api_routes.py
=============
FastAPI REST API cho Tầng Phục Vụ (Serving Layer).
Cung cấp các endpoint:
- GET /health
- GET /api/watermark
- GET /api/market: Hợp nhất nến thời gian thực & lịch sử (Query Merger)
- GET /api/reconciliation: Báo cáo đối soát chi tiết phục vụ Benchmark 2
"""

import json
import os
import socket
import threading
import time
import urllib.request
import urllib.error
from datetime import datetime, timezone, timedelta
from typing import Optional, List, Dict, Any

from fastapi import FastAPI, Query, HTTPException
from fastapi.middleware.cors import CORSMiddleware

from src.serving_layer.schemas import (
    MarketDataResponse,
    WatermarkResponse,
    ReconciliationDetail,
)
from src.serving_layer.query_merger import AutoCorrectingQueryMerger
from src.serving_layer.watermark_reader import WatermarkReader
from src.serving_layer.clickhouse_client import ClickHouseQueryClient
from src.utils.config import get_kafka_config, get_redis_config, get_clickhouse_config

app = FastAPI(
    title="Lambda Lakehouse Serving API",
    description=(
        "Hệ thống API Phục Vụ dữ liệu thị trường Crypto theo kiến trúc Lambda "
        "tích hợp bộ ghép nối tự động sửa sai (Auto-Correcting Query Merger)."
    ),
    version="1.0.0",
)

# Kích hoạt CORS cho phép Streamlit Dashboard và Vercel Web Frontend kết nối
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    # API khong dung cookie/auth; "*" kem credentials khien Starlette phan chieu moi Origin
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Tự động phát hiện chế độ chạy Cloud trên Render (CLOUD_SERVING_MODE=tidb hoặc biến RENDER=true)
_IS_CLOUD_MODE = (
    os.getenv("CLOUD_SERVING_MODE", "").strip().lower() == "tidb"
    or os.getenv("RENDER", "").strip().lower() == "true"
)

if _IS_CLOUD_MODE:
    from src.serving_layer.tidb_cloud_backend import TiDBCloudServingBackend
    _cloud_backend: Optional[Any] = TiDBCloudServingBackend()
    _watermark_reader: Any = _cloud_backend
    _ch_client: Any = _cloud_backend
else:
    _cloud_backend = None
    _watermark_reader = WatermarkReader()
    _ch_client = ClickHouseQueryClient()

query_merger = AutoCorrectingQueryMerger(
    watermark_reader=_watermark_reader,
    ch_client=_ch_client,
)


def parse_datetime_param(dt_str: Optional[str], default_offset_minutes: int = 0) -> datetime:
    """Helper phân tích chuỗi thời gian (ISO hoặc epoch ms) sang datetime UTC."""
    if not dt_str:
        return datetime.now(timezone.utc) + timedelta(minutes=default_offset_minutes)

    try:
        # Thử parse epoch milliseconds
        if dt_str.isdigit():
            epoch_ms = int(dt_str)
            return datetime.fromtimestamp(epoch_ms / 1000.0, timezone.utc)
        # Parse ISO format
        dt = datetime.fromisoformat(dt_str.replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        # Quy doi moi offset (vd +07:00) ve UTC truoc khi so voi Watermark va dua vao SQL
        return dt.astimezone(timezone.utc)
    except Exception as e:
        raise HTTPException(
            status_code=400,
            detail=f"Định dạng thời gian không hợp lệ: '{dt_str}'. Vui lòng dùng ISO format (ví dụ: '2026-09-04T12:00:00Z') hoặc epoch ms.",
        )


def _tcp_status(name: str, host: str, port: int, timeout: float = 0.3) -> Dict[str, Any]:
    """Check TCP connectivity for a dependency."""
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return {"name": name, "status": "ok", "host": host, "port": port}
    except Exception as exc:
        return {
            "name": name,
            "status": "unavailable",
            "host": host,
            "port": port,
            "error": str(exc),
        }


def _clickhouse_status() -> Dict[str, Any]:
    """Check ClickHouse TCP availability without blocking on a query client."""
    cfg = get_clickhouse_config()
    status = _tcp_status("clickhouse", cfg.host, cfg.port)
    status["database"] = cfg.database
    return status


def _redis_status() -> Dict[str, Any]:
    """Check Redis TCP availability without making it required for API health."""
    cfg = get_redis_config()
    return _tcp_status("redis", cfg.host, cfg.port)


def _kafka_status() -> Dict[str, Any]:
    """Check Kafka bootstrap TCP availability."""
    cfg = get_kafka_config()
    bootstrap = cfg.bootstrap_servers.split(",")[0].strip()
    host, _, port_s = bootstrap.partition(":")
    try:
        port = int(port_s or "9092")
    except ValueError:
        port = 9092
    return _tcp_status("kafka", host, port)


@app.get("/health", tags=["System"])
async def health_check():
    """Kiểm tra trạng thái sẵn sàng của Serving Layer."""
    return {
        "status": "healthy",
        "service": "serving_layer",
        "mode": "tidb_cloud" if _cloud_backend is not None else "local_lakehouse",
        "version": "1.0.0",
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }


# Endpoint co I/O dong bo (clickhouse_connect, redis, pymysql, socket, urllib) khai bao `def`
# de FastAPI chay trong threadpool; `async def` se chan event loop cua Uvicorn.

@app.get("/api/system/status", tags=["System"])
def get_system_status():
    """Return dependency and freshness status for dashboard/demo readiness."""
    now = datetime.now(timezone.utc)
    watermark = _watermark_reader.get_watermark(layer="batch_layer")
    if watermark.tzinfo is None:
        watermark = watermark.replace(tzinfo=timezone.utc)

    if _cloud_backend is not None:
        dependencies = _cloud_backend.get_dependencies_status()
        required_ok = any(item["status"] == "ok" for item in dependencies)
    else:
        dependencies = [
            _clickhouse_status(),
            _redis_status(),
            _kafka_status(),
        ]
        required_ok = all(
            item["status"] == "ok"
            for item in dependencies
            if item["name"] in {"clickhouse", "kafka"}
        )

    overall = "ok" if required_ok else "degraded"

    return {
        "status": overall,
        "service": "serving_layer",
        "mode": "tidb_cloud" if _cloud_backend is not None else "local_lakehouse",
        "timestamp": now.isoformat(),
        "watermark": {
            "layer": "batch_layer",
            "watermark_time": watermark.isoformat(),
            "freshness_lag_seconds": max((now - watermark).total_seconds(), 0.0),
        },
        "dependencies": dependencies,
    }


_redis_client: Optional[Any] = None


def _get_redis_client():
    """Client Redis dung chung (redis.Redis tu giu ConnectionPool an toan da luong)."""
    global _redis_client
    if _redis_client is None:
        import redis
        cfg = get_redis_config()
        _redis_client = redis.Redis(
            host=cfg.host,
            port=cfg.port,
            password=cfg.password or None,
            decode_responses=True,
            socket_connect_timeout=0.3,
            socket_timeout=0.3,
        )
    return _redis_client


@app.get("/api/speed/latest", tags=["Market Data"])
def get_latest_speed_candle(
    symbol: str = Query("BTCUSDT", description="Cặp coin cần đọc từ Redis hot cache"),
):
    """Read the latest provisional Speed candle from Redis hot cache (or Cloud speed memory)."""
    if _cloud_backend is not None:
        return _cloud_backend.get_latest_speed_candle(symbol)

    cfg = get_redis_config()
    key = f"{cfg.key_prefix}:{symbol.upper()}:latest"
    try:
        raw = _get_redis_client().get(key)
        if raw is None:
            return {
                "symbol": symbol.upper(),
                "cache_status": "miss",
                "redis_key": key,
                "candle": None,
            }
        return {
            "symbol": symbol.upper(),
            "cache_status": "hit",
            "redis_key": key,
            "candle": json.loads(raw),
        }
    except Exception as exc:
        return {
            "symbol": symbol.upper(),
            "cache_status": "unavailable",
            "redis_key": key,
            "error": str(exc),
            "candle": None,
        }


@app.get("/", tags=["System"])
async def root():
    return {
        "message": "Lambda Lakehouse Serving Layer API — Auto-Correcting Query Merger",
        "docs_url": "/docs",
        "version": "1.0.0",
    }


@app.get("/api/watermark", response_model=WatermarkResponse, tags=["Metadata"])
def get_watermark(layer: str = Query("batch_layer", description="Tên layer")):
    """Lấy mốc System Watermark hiện tại từ ClickHouse / TiDB Cloud."""
    wm = _watermark_reader.get_watermark(layer=layer)
    return WatermarkResponse(
        layer=layer,
        watermark_time=wm,
        updated_at=datetime.now(timezone.utc),
        status="ACTIVE",
    )


@app.get("/api/market", response_model=MarketDataResponse, tags=["Market Data"])
def get_market_data(
    symbol: str = Query("BTCUSDT", description="Cặp coin cần truy vấn (ví dụ: BTCUSDT)"),
    start_time: Optional[str] = Query(None, description="Thời gian bắt đầu (ISO hoặc epoch ms)"),
    end_time: Optional[str] = Query(None, description="Thời gian kết thúc (ISO hoặc epoch ms)"),
):
    """
    Truy vấn dữ liệu nến OHLCV qua bộ Auto-Correcting Query Merger:
    - Case 1: 100% Lịch sử (Reconciled)
    - Case 2: 100% Tức thời (Provisional)
    - Case 3: Giao thoa Lai (Partially Reconciled) — Zero Double-Counting
    """
    # Mặc định lấy 60 phút gần nhất nếu không truyền start/end
    end_dt = parse_datetime_param(end_time, default_offset_minutes=0)
    start_dt = parse_datetime_param(start_time, default_offset_minutes=-60)

    if start_dt >= end_dt:
        raise HTTPException(
            status_code=400,
            detail=f"start_time ({start_dt.isoformat()}) phải nhỏ hơn end_time ({end_dt.isoformat()})",
        )

    response = query_merger.merge_query(
        symbol=symbol,
        start_time=start_dt,
        end_time=end_dt,
    )
    return response


@app.get("/api/market/symbols", tags=["Market Data"])
def get_market_symbols():
    """Return symbols with a recent candle in the active serving backend."""
    if _cloud_backend is not None:
        symbols = _cloud_backend.get_available_symbols()
        return {"symbols": symbols}

    client = _ch_client.get_client()
    if client is None:
        return {"symbols": []}
    try:
        result = client.query(
            f"SELECT symbol FROM {get_clickhouse_config().database}.speed_agg "
            "WHERE window_start >= now() - INTERVAL 30 MINUTE "
            "GROUP BY symbol ORDER BY symbol"
        )
        return {"symbols": [str(row[0]).upper() for row in result.result_rows]}
    except Exception as exc:
        return {"symbols": [], "error": str(exc)}


@app.get("/api/reconciliation", response_model=List[ReconciliationDetail], tags=["Audit & Benchmark"])
def get_reconciliation(
    symbol: str = Query("BTCUSDT", description="Cặp coin cần đối soát"),
    start_time: Optional[str] = Query(None, description="Thời gian bắt đầu"),
    end_time: Optional[str] = Query(None, description="Thời gian kết thúc"),
):
    """
    Báo cáo đối soát chi tiết so sánh song song giữa Batch View và Speed View
    phục vụ Benchmark 2 (Reconciliation Accuracy) và kiểm toán chất lượng dữ liệu.
    """
    end_dt = parse_datetime_param(end_time, default_offset_minutes=0)
    start_dt = parse_datetime_param(start_time, default_offset_minutes=-60)

    report = query_merger.get_reconciliation_report(
        symbol=symbol,
        start_time=start_dt,
        end_time=end_dt,
    )
    return report


@app.get("/api/system/alerts", tags=["System"])
def get_system_alerts(limit: int = Query(50, ge=1, le=200, description="Số lượng cảnh báo gần nhất")):
    """
    Truy vấn danh sách cảnh báo bất thường chủ động (Proactive Anomaly Alerts):
    - Volume Drift Anomaly (> 5%)
    - Quarantine Spike Anomaly (lo Batch moi nhat >= ALERT_QUARANTINE_THRESHOLD ban ghi)
    - Watermark Lag Anomaly (> 900 s WARNING, >= 1800 s CRITICAL)
    - Price Spike (is_spike = 1)
    - Sequence Gap (sequence_gap_count > 0 trong lo kiem toan moi nhat)
    """
    from src.utils.alerting import get_alert_manager
    manager = get_alert_manager()
    # Kiem tra so ban ghi cach ly cua lo Batch moi nhat (moi lo chi canh bao mot lan)
    stats = _ch_client.get_latest_quarantine_stats()
    if stats:
        manager.check_quarantine_spike(
            quarantined_count=stats["quarantined_count"],
            total_count=stats["total_count"],
            batch_run_id=stats["batch_run_id"],
        )
    # Kiem tra khoang ho chuoi trade_id cua lo kiem toan moi nhat (moi (run_id, symbol) mot lan)
    for gap in _ch_client.get_latest_sequence_gap_stats():
        manager.check_sequence_gap(
            symbol=gap["symbol"],
            sequence_gap_count=gap["sequence_gap_count"],
            sequence_gap_rate=gap["sequence_gap_rate"],
            run_id=gap["run_id"],
        )
    alerts = manager.get_recent_alerts(limit=limit)
    return {
        "status": "ok",
        "total_alerts": len(alerts),
        "alerts": alerts,
        "queried_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/dq/quarantine", tags=["Audit & Benchmark"])
def get_dq_quarantine(
    limit: int = Query(200, ge=1, le=1000, description="Số bản ghi cách ly tối đa"),
    symbol: Optional[str] = Query(None, description="Lọc theo mã giao dịch (tùy chọn)"),
):
    """Truy vấn danh sách bản ghi vi phạm Data Contract bị cách ly trong ClickHouse / TiDB Cloud."""
    result = _ch_client.get_quarantine_records(limit=limit, symbol=symbol)
    return {
        "status": "ok" if result["connected"] else "unavailable",
        "connected": result["connected"],
        "count": result["count"],
        "records": result["records"],
        "queried_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/runtime/endpoint", tags=["System"])
def get_runtime_endpoint():
    """
    Trả về link Serving API của cụm Docker ở máy nhà (nếu đang bật Tunnel và heartbeat còn hạn),
    để Web tự chuyển sang chế độ Lambda đầy đủ. Hàm đồng bộ để FastAPI chạy trong threadpool.
    """
    from src.utils import tidb_client

    docker = tidb_client.get_active_endpoint() if tidb_client.is_configured() else None
    if docker:
        # Kiểm tra tunnel từ Render để client mobile không cần gọi thẳng Cloudflare
        # (nơi preflight/CORS có thể bị chặn bởi trang cảnh báo của quick tunnel).
        try:
            req = urllib.request.Request(
                f"{docker['url'].rstrip('/')}/health",
                headers={"User-Agent": "LambdaLakehouse-EndpointCheck/1.0"},
            )
            with urllib.request.urlopen(req, timeout=5) as response:
                health = json.loads(response.read().decode("utf-8"))
            if health.get("status") != "healthy" or health.get("mode") == "tidb_cloud":
                docker = None
            else:
                docker["reachable"] = True
                docker["mode"] = health.get("mode", docker.get("mode"))
        except Exception as exc:
            docker = {**docker, "reachable": False, "check_error": str(exc)}
    return {
        "self_mode": "tidb_cloud" if _cloud_backend is not None else "local_lakehouse",
        "docker": docker,
        "queried_at": datetime.now(timezone.utc).isoformat(),
    }


def _read_monitor_csv(hours: int, symbol: Optional[str]) -> List[Dict[str, Any]]:
    """Đọc lịch sử giám sát từ CSV cục bộ (fallback khi không có TiDB)."""
    import csv
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "results" / "logs" / "bench_hourly_monitor.csv"
    if not path.exists():
        return []
    since = datetime.now(timezone.utc) - timedelta(hours=max(1, hours))
    rows: List[Dict[str, Any]] = []
    with path.open("r", encoding="utf-8") as handle:
        for raw in csv.DictReader(handle):
            try:
                measured = datetime.fromisoformat(str(raw.get("measured_at", "")).replace("Z", "+00:00"))
            except ValueError:
                continue
            if measured.tzinfo is None:
                measured = measured.replace(tzinfo=timezone.utc)
            if measured < since:
                continue
            if symbol and str(raw.get("symbol", "")).upper() != symbol.upper():
                continue
            item: Dict[str, Any] = {}
            for key, val in raw.items():
                if val in (None, ""):
                    item[key] = None
                    continue
                try:
                    item[key] = float(val) if key.startswith(("bm1_", "bm2_", "dq_")) else val
                except ValueError:
                    item[key] = val
            rows.append(item)
    rows.sort(key=lambda r: r.get("measured_at") or "", reverse=True)
    return rows[:500]


_MONITOR_LOCK = threading.Lock()
_LAST_AUTO_MONITOR_MONO: float = 0.0


def _execute_in_process_monitor(runs: int = 5) -> List[Dict[str, Any]]:
    """
    Đo trực tiếp trên bộ AutoCorrectingQueryMerger trong tiến trình hiện tại
    (BM1 độ trễ 3 trường hợp, BM2 đối soát, Chất lượng chuỗi nến 1 phút) và lưu vào CSV + TiDB.
    """
    from scripts.benchmarks.hourly_monitor import (
        classify_status,
        compute_dq_metrics,
        compute_reconciliation_metrics,
        percentile,
        persist,
    )

    with _MONITOR_LOCK:
        now = datetime.now(timezone.utc)
        run_id = f"hm_{now.strftime('%Y%m%d_%H%M%S')}"
        source_mode = "tidb_cloud" if _cloud_backend is not None else "local_lakehouse"

        wm = _watermark_reader.get_watermark(layer="batch_layer")
        if wm.tzinfo is None:
            wm = wm.replace(tzinfo=timezone.utc)
        lag_s = max((now - wm).total_seconds(), 0.0)

        q_res = _ch_client.get_quarantine_records(limit=1000)
        quarantine_count = int(q_res.get("count", 0)) if q_res.get("connected") else None

        def _measure_case(sym: str, s_dt: datetime, e_dt: datetime) -> tuple[Optional[float], Optional[float]]:
            if s_dt >= e_dt:
                return None, None
            samples: List[float] = []
            for _ in range(max(1, runs)):
                t0 = time.perf_counter()
                query_merger.merge_query(symbol=sym, start_time=s_dt, end_time=e_dt)
                samples.append((time.perf_counter() - t0) * 1000.0)
            return percentile(samples, 50), percentile(samples, 95)

        measured_rows: List[Dict[str, Any]] = []
        for sym in ("BTCUSDT", "ETHUSDT"):
            try:
                # Làm nóng dữ liệu trước khi bấm giờ
                query_merger.merge_query(symbol=sym, start_time=now - timedelta(minutes=60), end_time=now)
            except Exception:
                pass

            hist = _measure_case(sym, wm - timedelta(minutes=30), wm)
            real = _measure_case(sym, wm, now) if wm < now else (None, None)
            hybrid = _measure_case(sym, now - timedelta(minutes=60), now)

            try:
                rep_objs = query_merger.get_reconciliation_report(
                    symbol=sym,
                    start_time=now - timedelta(minutes=60),
                    end_time=now,
                )
                rep_dicts = [r.model_dump() if hasattr(r, "model_dump") else dict(r) for r in rep_objs]
            except Exception:
                rep_dicts = []

            dq_end = now.replace(second=0, microsecond=0) - timedelta(minutes=1)
            dq_start = dq_end - timedelta(minutes=60)
            try:
                dq_mkt = query_merger.merge_query(symbol=sym, start_time=dq_start, end_time=dq_end)
                candle_dicts = [c.model_dump() if hasattr(c, "model_dump") else dict(c) for c in dq_mkt.candles]
            except Exception:
                candle_dicts = []

            row: Dict[str, Any] = {
                "run_id": run_id,
                "measured_at": now.isoformat(),
                "source_mode": source_mode,
                "symbol": sym,
                "watermark_time": wm.isoformat(),
                "bm1_history_p50_ms": hist[0],
                "bm1_history_p95_ms": hist[1],
                "bm1_realtime_p50_ms": real[0],
                "bm1_realtime_p95_ms": real[1],
                "bm1_hybrid_p50_ms": hybrid[0],
                "bm1_hybrid_p95_ms": hybrid[1],
                "dq_watermark_lag_s": round(float(lag_s), 1),
                "dq_quarantine_count": quarantine_count,
            }
            row.update(compute_reconciliation_metrics(rep_dicts))
            row.update(compute_dq_metrics(candle_dicts, dq_start, dq_end))
            row["overall_status"], row["notes"] = classify_status(row)
            measured_rows.append(row)

        persist(measured_rows)
        return measured_rows


def _is_monitor_stale(runs: List[Dict[str, Any]], max_age_seconds: float = 3600.0) -> bool:
    """Kiểm tra đã quá 1 giờ kể từ lần đo gần nhất chưa (hoặc chưa từng đo)."""
    if not runs:
        return True
    latest_str = runs[0].get("measured_at")
    if not latest_str:
        return True
    try:
        dt = datetime.fromisoformat(str(latest_str).replace("Z", "+00:00"))
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return (datetime.now(timezone.utc) - dt.astimezone(timezone.utc)).total_seconds() >= max_age_seconds
    except ValueError:
        return True


@app.get("/api/monitor/history", tags=["Audit & Benchmark"])
def get_monitor_history(
    hours: int = Query(48, ge=1, le=720, description="Số giờ lịch sử"),
    symbol: Optional[str] = Query(None, description="Lọc theo cặp giao dịch"),
    auto: bool = Query(False, description="Tự động chạy phép đo mới nếu chưa có hoặc đã quá 1 giờ"),
):
    """Lịch sử giám sát & chẩn đoán định kỳ (BM1 độ trễ, BM2 đối soát, chất lượng dữ liệu)."""
    global _LAST_AUTO_MONITOR_MONO
    from src.utils import tidb_client

    runs = tidb_client.fetch_monitor_runs(hours=hours, symbol=symbol) if tidb_client.is_configured() else None
    source = "tidb"
    if runs is None:
        runs = _read_monitor_csv(hours, symbol)
        source = "csv" if runs else "none"

    # Nếu chưa có lần đo nào hoặc lần đo gần nhất đã cách đây >= 1 giờ, tự động đo ngay!
    now_mono = time.monotonic()
    if auto and _is_monitor_stale(runs, max_age_seconds=3600.0) and (now_mono - _LAST_AUTO_MONITOR_MONO) >= 120.0:
        _LAST_AUTO_MONITOR_MONO = now_mono
        fresh_rows = _execute_in_process_monitor(runs=5)
        if fresh_rows:
            runs = tidb_client.fetch_monitor_runs(hours=hours, symbol=symbol) if tidb_client.is_configured() else None
            if runs is None:
                runs = _read_monitor_csv(hours, symbol) or fresh_rows
                source = "csv"
            else:
                source = "tidb"

    return {
        "source": source,
        "count": len(runs),
        "runs": runs,
        "queried_at": datetime.now(timezone.utc).isoformat(),
    }


@app.post("/api/monitor/run", tags=["Audit & Benchmark"])
def trigger_monitor_run(
    runs: int = Query(5, ge=1, le=20, description="Số lần lặp đo độ trễ mỗi kịch bản"),
):
    """
    Kích hoạt ngay một chu kỳ đo & chẩn đoán (BM1 + BM2 + Chất lượng dữ liệu)
    trên chính máy chủ hiện tại và lưu vào lịch sử (CSV + TiDB Cloud).
    """
    measured_rows = _execute_in_process_monitor(runs=runs)
    return {
        "status": "ok" if measured_rows else "empty",
        "count": len(measured_rows),
        "rows": measured_rows,
        "measured_at": datetime.now(timezone.utc).isoformat(),
    }


@app.get("/api/benchmarks/summary", tags=["Audit & Benchmark"])
def get_benchmarks_summary():
    """
    Tổng hợp động toàn bộ kết quả thực nghiệm (BM1–BM4, kiểm thử hỗn loạn và
    nhật ký vận hành Medallion Iceberg) trực tiếp từ results/logs/.
    """
    from src.serving_layer.benchmark_loader import load_benchmarks_summary

    return load_benchmarks_summary()
