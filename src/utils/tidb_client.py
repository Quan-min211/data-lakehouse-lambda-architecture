"""
tidb_client.py
==============
Helper dùng chung để làm việc với TiDB Cloud Serverless (MySQL compatible):
  - Kết nối TLS (certifi) từ biến môi trường TIDB_*.
  - Sổ đăng ký endpoint Docker (`cloud_runtime_endpoints`): máy nhà ghi link Cloudflare
    Tunnel kèm heartbeat, Render trả link này cho Web để tự chuyển sang chế độ Lambda đầy đủ.
  - Lịch sử giám sát định kỳ (`cloud_benchmark_runs`): kết quả đo mỗi giờ của
    scripts/benchmarks/hourly_monitor.py.

Mọi hàm đều bắt lỗi kết nối và trả về giá trị an toàn (False / None / []) để không làm
gián đoạn pipeline hoặc API khi TiDB không khả dụng.
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional

from src.utils.logger import setup_logger

logger = setup_logger("tidb_client")

ENDPOINT_TABLE = "cloud_runtime_endpoints"
MONITOR_TABLE = "cloud_benchmark_runs"

# Các cột số của một lần đo (thứ tự cố định để INSERT/SELECT nhất quán)
MONITOR_COLUMNS: List[str] = [
    "run_id",
    "measured_at",
    "source_mode",
    "symbol",
    "watermark_time",
    "bm1_history_p50_ms",
    "bm1_history_p95_ms",
    "bm1_realtime_p50_ms",
    "bm1_realtime_p95_ms",
    "bm1_hybrid_p50_ms",
    "bm1_hybrid_p95_ms",
    "bm2_windows_total",
    "bm2_windows_reconciled",
    "bm2_coverage_pct",
    "bm2_mean_abs_vwap_delta",
    "bm2_max_abs_vwap_delta",
    "bm2_mean_volume_drift_pct",
    "dq_expected_minutes",
    "dq_missing_minutes",
    "dq_watermark_lag_s",
    "dq_invalid_candles",
    "dq_quarantine_count",
    "overall_status",
    "notes",
]


def is_configured() -> bool:
    """Kiểm tra đã khai báo đủ biến môi trường TiDB chưa.

    Returns:
        True nếu có TIDB_HOST, TIDB_USER và TIDB_PASSWORD.
    """
    return bool(
        os.getenv("TIDB_HOST", "").strip()
        and os.getenv("TIDB_USER", "").strip()
        and os.getenv("TIDB_PASSWORD", "").strip()
    )


def _resolve_ssl_ca() -> str:
    """Tìm chứng chỉ CA cho kết nối TLS (ưu tiên TIDB_SSL_CA, sau đó certifi)."""
    explicit_ca = os.getenv("TIDB_SSL_CA", "").strip()
    if explicit_ca and os.path.exists(explicit_ca):
        return explicit_ca
    try:
        import certifi
        return certifi.where()
    except ImportError:
        return ""


def connect():
    """Mở kết nối ngắn hạn tới TiDB Cloud.

    Returns:
        Đối tượng kết nối pymysql, hoặc None nếu thiếu cấu hình / thư viện / mạng lỗi.
    """
    if not is_configured():
        return None
    try:
        import pymysql
    except ImportError:
        logger.warning("Thiếu thư viện pymysql — bỏ qua kết nối TiDB.")
        return None

    ca_path = _resolve_ssl_ca()
    ssl_cfg: Dict[str, Any] = {"ca": ca_path} if ca_path else {"ssl": True}
    try:
        return pymysql.connect(
            host=os.getenv("TIDB_HOST", "").strip(),
            port=int(os.getenv("TIDB_PORT", "4000")),
            user=os.getenv("TIDB_USER", "").strip(),
            password=os.getenv("TIDB_PASSWORD", "").strip(),
            database=os.getenv("TIDB_DATABASE", "lakehouse_dbt").strip(),
            ssl=ssl_cfg,
            connect_timeout=10,
            read_timeout=20,
            write_timeout=20,
            autocommit=True,
        )
    except Exception as exc:
        logger.warning("Không kết nối được TiDB Cloud: %s", exc)
        return None


def _ensure_tables(cur: Any) -> None:
    """Tạo bảng sổ đăng ký endpoint và bảng lịch sử giám sát nếu chưa có."""
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {ENDPOINT_TABLE} (
            name VARCHAR(64) NOT NULL PRIMARY KEY,
            url VARCHAR(512) NOT NULL,
            mode VARCHAR(64) NOT NULL,
            heartbeat_at DATETIME NOT NULL
        );
        """
    )
    cur.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {MONITOR_TABLE} (
            run_id VARCHAR(64) NOT NULL,
            measured_at DATETIME NOT NULL,
            source_mode VARCHAR(32) NOT NULL,
            symbol VARCHAR(32) NOT NULL,
            watermark_time DATETIME NULL,
            bm1_history_p50_ms DOUBLE NULL,
            bm1_history_p95_ms DOUBLE NULL,
            bm1_realtime_p50_ms DOUBLE NULL,
            bm1_realtime_p95_ms DOUBLE NULL,
            bm1_hybrid_p50_ms DOUBLE NULL,
            bm1_hybrid_p95_ms DOUBLE NULL,
            bm2_windows_total INT NULL,
            bm2_windows_reconciled INT NULL,
            bm2_coverage_pct DOUBLE NULL,
            bm2_mean_abs_vwap_delta DOUBLE NULL,
            bm2_max_abs_vwap_delta DOUBLE NULL,
            bm2_mean_volume_drift_pct DOUBLE NULL,
            dq_expected_minutes INT NULL,
            dq_missing_minutes INT NULL,
            dq_watermark_lag_s DOUBLE NULL,
            dq_invalid_candles INT NULL,
            dq_quarantine_count INT NULL,
            overall_status VARCHAR(16) NOT NULL,
            notes VARCHAR(512) NULL,
            PRIMARY KEY (run_id, symbol),
            KEY idx_measured_at (measured_at)
        );
        """
    )


# =============================================================================
# Sổ đăng ký endpoint Docker (Cloudflare Tunnel)
# =============================================================================

def register_endpoint(url: str, mode: str = "local_lakehouse", name: str = "docker") -> bool:
    """Ghi (hoặc làm mới heartbeat) link Serving API của cụm Docker ở máy nhà.

    Args:
        url: Link HTTPS public của đường hầm (vd https://xxxx.trycloudflare.com).
        mode: Chế độ vận hành của backend được đăng ký.
        name: Khóa định danh endpoint.

    Returns:
        True nếu ghi thành công.
    """
    conn = connect()
    if conn is None:
        return False
    try:
        with conn.cursor() as cur:
            _ensure_tables(cur)
            cur.execute(
                f"REPLACE INTO {ENDPOINT_TABLE} (name, url, mode, heartbeat_at) VALUES (%s, %s, %s, %s)",
                (name, url.strip().rstrip("/"), mode, datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")),
            )
        return True
    except Exception as exc:
        logger.warning("Không ghi được endpoint Docker lên TiDB: %s", exc)
        return False
    finally:
        conn.close()


def clear_endpoint(name: str = "docker") -> bool:
    """Xóa endpoint khi tắt đường hầm để Web chuyển về Render ngay lập tức.

    Args:
        name: Khóa định danh endpoint.

    Returns:
        True nếu xóa thành công.
    """
    conn = connect()
    if conn is None:
        return False
    try:
        with conn.cursor() as cur:
            _ensure_tables(cur)
            cur.execute(f"DELETE FROM {ENDPOINT_TABLE} WHERE name = %s", (name,))
        return True
    except Exception as exc:
        logger.warning("Không xóa được endpoint Docker trên TiDB: %s", exc)
        return False
    finally:
        conn.close()


def get_active_endpoint(name: str = "docker", max_age_seconds: int = 300) -> Optional[Dict[str, Any]]:
    """Đọc endpoint Docker còn sống (heartbeat chưa quá hạn).

    Args:
        name: Khóa định danh endpoint.
        max_age_seconds: Heartbeat cũ hơn ngưỡng này được coi là đã tắt.

    Returns:
        Dict gồm url, mode, heartbeat_at, age_seconds; hoặc None nếu không có.
    """
    conn = connect()
    if conn is None:
        return None
    try:
        with conn.cursor() as cur:
            _ensure_tables(cur)
            cur.execute(
                f"SELECT url, mode, heartbeat_at FROM {ENDPOINT_TABLE} WHERE name = %s",
                (name,),
            )
            row = cur.fetchone()
        if not row:
            return None
        heartbeat = row[2]
        if isinstance(heartbeat, datetime) and heartbeat.tzinfo is None:
            heartbeat = heartbeat.replace(tzinfo=timezone.utc)
        age = (datetime.now(timezone.utc) - heartbeat).total_seconds()
        if age > max_age_seconds:
            return None
        return {
            "url": row[0],
            "mode": row[1],
            "heartbeat_at": heartbeat.isoformat(),
            "age_seconds": round(age, 1),
        }
    except Exception as exc:
        logger.warning("Không đọc được endpoint Docker từ TiDB: %s", exc)
        return None
    finally:
        conn.close()


# =============================================================================
# Lịch sử giám sát định kỳ
# =============================================================================

def _to_sql_dt(value: Any) -> Optional[str]:
    """Chuẩn hóa datetime/ISO string sang chuỗi DATETIME của MySQL (UTC)."""
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        try:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        except ValueError:
            return None
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S")


def insert_monitor_run(row: Dict[str, Any]) -> bool:
    """Lưu kết quả một lần đo giám sát định kỳ lên TiDB.

    Args:
        row: Dict chứa các khóa trong MONITOR_COLUMNS.

    Returns:
        True nếu ghi thành công.
    """
    conn = connect()
    if conn is None:
        return False
    try:
        values = []
        for col in MONITOR_COLUMNS:
            val = row.get(col)
            if col in ("measured_at", "watermark_time"):
                val = _to_sql_dt(val)
            values.append(val)
        placeholders = ", ".join(["%s"] * len(MONITOR_COLUMNS))
        with conn.cursor() as cur:
            _ensure_tables(cur)
            cur.execute(
                f"REPLACE INTO {MONITOR_TABLE} ({', '.join(MONITOR_COLUMNS)}) VALUES ({placeholders})",
                tuple(values),
            )
        return True
    except Exception as exc:
        logger.warning("Không ghi được kết quả giám sát lên TiDB: %s", exc)
        return False
    finally:
        conn.close()


def fetch_monitor_runs(hours: int = 48, symbol: Optional[str] = None) -> Optional[List[Dict[str, Any]]]:
    """Đọc lịch sử giám sát trong N giờ gần nhất (mới nhất trước).

    Args:
        hours: Số giờ lịch sử cần đọc.
        symbol: Lọc theo cặp giao dịch (tùy chọn).

    Returns:
        Danh sách bản ghi, hoặc None nếu không kết nối được TiDB.
    """
    conn = connect()
    if conn is None:
        return None
    try:
        since = (datetime.now(timezone.utc) - timedelta(hours=max(1, hours))).strftime("%Y-%m-%d %H:%M:%S")
        sql = f"SELECT {', '.join(MONITOR_COLUMNS)} FROM {MONITOR_TABLE} WHERE measured_at >= %s"
        params: List[Any] = [since]
        if symbol:
            sql += " AND symbol = %s"
            params.append(symbol.strip().upper())
        sql += " ORDER BY measured_at DESC LIMIT 500"
        with conn.cursor() as cur:
            _ensure_tables(cur)
            cur.execute(sql, tuple(params))
            rows = cur.fetchall()
        result = []
        for r in rows:
            item = dict(zip(MONITOR_COLUMNS, r))
            for key in ("measured_at", "watermark_time"):
                if isinstance(item.get(key), datetime):
                    item[key] = item[key].replace(tzinfo=timezone.utc).isoformat()
            result.append(item)
        return result
    except Exception as exc:
        logger.warning("Không đọc được lịch sử giám sát từ TiDB: %s", exc)
        return None
    finally:
        conn.close()
