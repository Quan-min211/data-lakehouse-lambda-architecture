"""
clickhouse_client.py
====================
Client truy vấn dữ liệu nến từ ClickHouse:
- lakehouse.batch_agg (Ground Truth - Reconciled)
- lakehouse.speed_agg (Near-realtime - Provisional)
"""

import re
import threading
from datetime import datetime, timezone
from typing import List, Dict, Any, Optional

try:
    import clickhouse_connect
except ImportError:
    clickhouse_connect = None

from src.utils.logger import setup_logger
from src.utils.config import get_clickhouse_config

logger = setup_logger("serving_ch_client")


class ClickHouseQueryClient:
    """Truy vấn các bảng tổng hợp trong ClickHouse."""

    ALLOWED_TABLES = {
        "batch_agg",
        "speed_agg",
        "system_watermark",
        "dq_quarantine",
        "reconciliation_audit_metrics",
    }
    _IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
    _SYMBOL_RE = re.compile(r"^[A-Z0-9_-]{1,32}$")

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
        mock_data: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    ):
        ch_config = get_clickhouse_config()
        self.host = host or ch_config.host
        self.port = port or ch_config.port
        self.user = user or ch_config.user
        self.password = password or ch_config.password
        self.database = database or ch_config.database
        self._mock_data = mock_data or {}
        self._client = None
        self._query_lock = threading.Lock()
        self._init_lock = threading.Lock()  # tranh 2 request cung khoi tao client lazy

    @classmethod
    def _sanitize_symbol(cls, symbol: str) -> str:
        """Chuẩn hóa và kiểm tra symbol chống SQL Injection."""
        clean = str(symbol or "").strip().upper()
        if not cls._SYMBOL_RE.match(clean):
            raise ValueError(f"Symbol không hợp lệ: {symbol!r}")
        return clean

    def _validate_table(self, table: str) -> str:
        """Kiểm tra tên bảng hợp lệ nằm trong danh sách cho phép."""
        clean_table = str(table or "").strip()
        if clean_table not in self.ALLOWED_TABLES or not self._IDENT_RE.match(clean_table):
            raise ValueError(f"Bảng truy vấn không hợp lệ: {table!r}")
        if not self._IDENT_RE.match(self.database):
            raise ValueError(f"Database không hợp lệ: {self.database!r}")
        return clean_table

    def set_mock_data(self, table: str, records: List[Dict[str, Any]]):
        """Thiết lập dữ liệu mock cho unit test."""
        self._mock_data[table] = records

    def get_client(self):
        """Khởi tạo kết nối ClickHouse."""
        with self._init_lock:
            return self._get_client_unlocked()

    def _get_client_unlocked(self):
        if self._client is None:
            if clickhouse_connect is None:
                logger.error(
                    "Thu vien clickhouse-connect CHUA duoc cai dat. "
                    "Chay: pip install clickhouse-connect"
                )
                return None
            try:
                self._client = clickhouse_connect.get_client(
                    host=self.host,
                    port=self.port,
                    username=self.user,
                    password=self.password,
                    database=self.database,
                )
            except Exception as e:
                logger.warning(
                    "Khong the ket noi ClickHouse tai %s:%s (user=%s db=%s) — %s: %s",
                    self.host, self.port, self.user, self.database,
                    type(e).__name__, e,
                )
                return None
        return self._client


    def query_candles(
        self,
        table: str,
        symbol: str,
        start_time: datetime,
        end_time: datetime,
        final: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Truy vấn nến từ table (batch_agg hoặc speed_agg) trong khoảng [start_time, end_time].

        Args:
            table: Bang aggregate ClickHouse can doc.
            symbol: Ma giao dich can truy van.
            start_time: Moc bat dau cua so UTC.
            end_time: Moc ket thuc cua so UTC.
            final: Doc phien ban moi nhat cua moi khoa ReplacingMergeTree. Nen
                bat cho Serving va benchmark de tranh tra ve cac revision cu.
        """
        # Nếu có mock data cho table này (trong unit test)
        if table in self._mock_data:
            results = []
            for r in self._mock_data[table]:
                if r["symbol"].upper() != symbol.upper():
                    continue
                w_start = r["window_start"]
                w_end = r["window_end"]
                if isinstance(w_start, str):
                    w_start = datetime.fromisoformat(w_start)
                if isinstance(w_end, str):
                    w_end = datetime.fromisoformat(w_end)
                if w_start.tzinfo is None:
                    w_start = w_start.replace(tzinfo=timezone.utc)
                if w_end.tzinfo is None:
                    w_end = w_end.replace(tzinfo=timezone.utc)

                # Điều kiện lọc cửa sổ: window_start >= start_time và window_start < end_time
                if w_start >= start_time and w_start < end_time:
                    candle = dict(r)
                    candle["window_start"] = w_start
                    candle["window_end"] = w_end
                    results.append(candle)
            return sorted(results, key=lambda x: x["window_start"])

        # Chuẩn hóa và kiểm tra an toàn SQL cho table & symbol
        safe_table = self._validate_table(table)
        safe_symbol = self._sanitize_symbol(symbol)

        # Truy vấn trực tiếp từ ClickHouse
        client = self.get_client()
        if client is None:
            return []

        # Format ISO UTC string cho ClickHouse. Phai quy doi ve UTC truoc: strftime
        # chi in gio dia phuong cua datetime, con SQL ben duoi gan nhan 'UTC'.
        def _utc_str(dt: datetime) -> str:
            dt = dt.replace(tzinfo=timezone.utc) if dt.tzinfo is None else dt.astimezone(timezone.utc)
            return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]

        start_str = _utc_str(start_time)
        end_str = _utc_str(end_time)

        final_clause = " FINAL" if final else ""
        query = f"""
        SELECT
            symbol,
            window_start,
            window_end,
            open_price,
            high_price,
            low_price,
            close_price,
            volume,
            trade_count,
            vwap,
            is_spike
        FROM {self.database}.{safe_table}{final_clause}
        WHERE symbol = '{safe_symbol}'
          AND window_start >= toDateTime64('{start_str}', 3, 'UTC')
          AND window_start < toDateTime64('{end_str}', 3, 'UTC')
        ORDER BY window_start ASC
        """
        try:
            with self._query_lock:
                res = client.query(query)
            candles = []
            for row in res.result_rows:
                w_s = row[1]
                w_e = row[2]
                if isinstance(w_s, datetime) and w_s.tzinfo is None:
                    w_s = w_s.replace(tzinfo=timezone.utc)
                if isinstance(w_e, datetime) and w_e.tzinfo is None:
                    w_e = w_e.replace(tzinfo=timezone.utc)

                candles.append({
                    "symbol": row[0],
                    "window_start": w_s,
                    "window_end": w_e,
                    "open_price": float(row[3]),
                    "high_price": float(row[4]),
                    "low_price": float(row[5]),
                    "close_price": float(row[6]),
                    "volume": float(row[7]),
                    "trade_count": int(row[8]),
                    "vwap": float(row[9]),
                    "is_spike": int(row[10]),
                })
            return candles
        except Exception as e:
            logger.error(f"Lỗi khi query bảng {table}: {e}")
            return []

    def get_latest_quarantine_stats(self) -> Optional[Dict[str, Any]]:
        """Thong ke cach ly cua lo Batch moi nhat, phuc vu canh bao QUARANTINE_SPIKE.

        Returns:
            dict gom batch_run_id, quarantined_count va total_count
            (= so ban ghi cach ly + tong batch_count cua lo trong
            reconciliation_audit_metrics), hoac None neu khong co du lieu / loi.
        """
        if not self._IDENT_RE.match(self.database):
            return None
        client = self.get_client()
        if client is None:
            return None
        try:
            with self._query_lock:
                res = client.query(
                    f"SELECT batch_run_id, count() FROM {self.database}.dq_quarantine "
                    "GROUP BY batch_run_id ORDER BY max(quarantined_at) DESC LIMIT 1"
                )
                if not res.result_rows:
                    return None
                batch_run_id, quarantined = res.result_rows[0][0], int(res.result_rows[0][1])
                valid_res = client.query(
                    f"SELECT sum(batch_count) FROM {self.database}.reconciliation_audit_metrics FINAL "
                    "WHERE run_id = {run_id:String}",
                    parameters={"run_id": batch_run_id},
                )
            valid = int(valid_res.result_rows[0][0] or 0) if valid_res.result_rows else 0
            return {
                "batch_run_id": str(batch_run_id),
                "quarantined_count": quarantined,
                "total_count": quarantined + valid,
            }
        except Exception as e:
            logger.warning(f"Khong doc duoc thong ke dq_quarantine: {e}")
            return None

    def get_latest_sequence_gap_stats(self) -> List[Dict[str, Any]]:
        """Khoang ho chuoi trade_id theo symbol cua lo kiem toan moi nhat.

        Returns:
            Danh sach {run_id, symbol, sequence_gap_count, sequence_gap_rate} cho cac
            symbol co sequence_gap_count > 0; danh sach rong neu khong co hoac loi.
        """
        if not self._IDENT_RE.match(self.database):
            return []
        client = self.get_client()
        if client is None:
            return []
        table = f"{self.database}.reconciliation_audit_metrics"
        try:
            with self._query_lock:
                res = client.query(
                    f"SELECT symbol, sum(sequence_gap_count), max(sequence_gap_rate), any(run_id) "
                    f"FROM {table} FINAL "
                    f"WHERE run_id = (SELECT argMax(run_id, created_at) FROM {table}) "
                    "GROUP BY symbol HAVING sum(sequence_gap_count) > 0"
                )
            return [
                {
                    "symbol": str(row[0]),
                    "sequence_gap_count": int(row[1]),
                    "sequence_gap_rate": float(row[2]),
                    "run_id": str(row[3]),
                }
                for row in res.result_rows
            ]
        except Exception as e:
            logger.warning(f"Khong doc duoc sequence_gap tu reconciliation_audit_metrics: {e}")
            return []

    def get_quarantine_records(
        self,
        limit: int = 200,
        symbol: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Truy vấn danh sách bản ghi bị cách ly từ bảng lakehouse.dq_quarantine.

        Args:
            limit: Số bản ghi tối đa trả về (1..1000).
            symbol: Lọc theo cặp giao dịch (tùy chọn).

        Returns:
            dict gồm connected (bool), count (int) và records (List[Dict]).
        """
        if "dq_quarantine" in self._mock_data:
            rows = list(self._mock_data["dq_quarantine"])
            if symbol:
                clean_sym = self._sanitize_symbol(symbol)
                rows = [r for r in rows if str(r.get("symbol", "")).upper() == clean_sym]
            return {"connected": True, "count": len(rows[:limit]), "records": rows[:limit]}

        if not self._IDENT_RE.match(self.database):
            return {"connected": False, "count": 0, "records": []}

        client = self.get_client()
        if client is None:
            return {"connected": False, "count": 0, "records": []}

        safe_limit = max(1, min(int(limit), 1000))
        where_clause = ""
        params: Dict[str, Any] = {}
        if symbol:
            params["sym"] = self._sanitize_symbol(symbol)
            where_clause = "WHERE symbol = {sym:String}"

        query = f"""
        SELECT
            batch_run_id,
            toString(trade_id) AS trade_id,
            symbol,
            toString(price) AS price,
            toString(quantity) AS quantity,
            toString(trade_time) AS trade_time,
            dq_error,
            raw_record,
            toString(quarantined_at) AS quarantined_at
        FROM {self.database}.dq_quarantine
        {where_clause}
        ORDER BY quarantined_at DESC
        LIMIT {safe_limit}
        """
        try:
            with self._query_lock:
                res = client.query(query, parameters=params if params else None)
            cols = res.column_names
            records = [dict(zip(cols, row)) for row in res.result_rows]
            return {"connected": True, "count": len(records), "records": records}
        except Exception as e:
            logger.warning(f"Khong doc duoc bang dq_quarantine: {e}")
            return {"connected": False, "count": 0, "records": []}

