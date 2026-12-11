"""
clickhouse_sync.py
==================
ClickHouse synchronization helpers for the Batch Layer.

The sync writes reconciled Gold candles into ``lakehouse.batch_agg`` and updates
``lakehouse.system_watermark`` for the Serving Layer query merger.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional

try:
    import clickhouse_connect
except ImportError:
    clickhouse_connect = None

from src.utils.config import get_clickhouse_config
from src.utils.logger import setup_logger

logger = setup_logger("clickhouse_batch_sync")


class ClickHouseBatchSync:
    """Write reconciled batch aggregates and watermarks to ClickHouse."""

    DDL_INIT_DATABASE = "CREATE DATABASE IF NOT EXISTS {db};"

    DDL_INIT_BATCH_AGG = """
    CREATE TABLE IF NOT EXISTS {db}.batch_agg
    (
        symbol          LowCardinality(String),
        window_start    DateTime64(3, 'UTC'),
        window_end      DateTime64(3, 'UTC'),
        open_price      Float64,
        high_price      Float64,
        low_price       Float64,
        close_price     Float64,
        volume          Float64,
        trade_count     UInt64,
        vwap            Float64,
        is_spike        UInt8 DEFAULT 0,
        batch_run_id    String,
        created_at      DateTime64(3, 'UTC') DEFAULT now64(3)
    )
    ENGINE = ReplacingMergeTree(created_at)
    PARTITION BY toYYYYMMDD(window_start)
    ORDER BY (symbol, window_start);
    """

    DDL_INIT_WATERMARK = """
    CREATE TABLE IF NOT EXISTS {db}.system_watermark
    (
        layer           String,
        watermark_time  DateTime64(3, 'UTC'),
        updated_at      DateTime64(3, 'UTC') DEFAULT now64(3)
    )
    ENGINE = ReplacingMergeTree(updated_at)
    ORDER BY (layer);
    """

    DDL_INIT_QUARANTINE = """
    CREATE TABLE IF NOT EXISTS {db}.dq_quarantine
    (
        batch_run_id    String,
        trade_id        String,
        symbol          String,
        price           String,
        quantity        String,
        trade_time      String,
        dq_error        String,
        raw_record      String,
        quarantined_at  DateTime64(3, 'UTC') DEFAULT now64(3)
    )
    ENGINE = MergeTree()
    PARTITION BY toYYYYMM(quarantined_at)
    ORDER BY (batch_run_id, quarantined_at);
    """

    DDL_INIT_RECONCILIATION_METRICS = """
    CREATE TABLE IF NOT EXISTS {db}.reconciliation_audit_metrics
    (
        run_id                      String,
        symbol                      LowCardinality(String),
        window_start                DateTime64(3, 'UTC'),
        window_end                  DateTime64(3, 'UTC'),
        speed_count                 UInt64,
        batch_count                 UInt64,
        speed_volume                Float64,
        batch_volume                Float64,
        speed_vwap                  Float64,
        batch_vwap                  Float64,
        volume_drift_pct            Float64,
        vwap_error                  Float64,
        sequence_gap_count          UInt64 DEFAULT 0,
        sequence_gap_rate           Float64 DEFAULT 0.0,
        duplicate_count             UInt64 DEFAULT 0,
        duplication_ratio           Float64 DEFAULT 0.0,
        convergence_latency_seconds Float64 DEFAULT 0.0,
        reconciliation_status       LowCardinality(String) DEFAULT 'RECONCILED_AND_HEALED',
        created_at                  DateTime64(3, 'UTC') DEFAULT now64(3)
    )
    ENGINE = ReplacingMergeTree(created_at)
    PARTITION BY toYYYYMMDD(window_start)
    ORDER BY (symbol, window_start);
    """

    def __init__(
        self,
        host: Optional[str] = None,
        port: Optional[int] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        database: Optional[str] = None,
    ):
        cfg = get_clickhouse_config()
        self.host = host or cfg.host
        self.port = port or cfg.port
        self.user = user or cfg.user
        self.password = password or cfg.password
        self.database = database or cfg.database
        self._client = None

    def get_client(self):
        """Return a ClickHouse client or None when unavailable."""
        if clickhouse_connect is None:
            logger.warning("clickhouse-connect is not installed; skipping ClickHouse sync")
            return None
        if self._client is None:
            try:
                self._client = clickhouse_connect.get_client(
                    host=self.host,
                    port=self.port,
                    username=self.user,
                    password=self.password,
                )
            except Exception as exc:
                logger.warning("Cannot connect to ClickHouse at %s:%s: %s", self.host, self.port, exc)
                return None
        return self._client

    def initialize_tables(self) -> bool:
        """Create required ClickHouse tables when the database is reachable."""
        client = self.get_client()
        if client is None:
            return False
        client.command(self.DDL_INIT_DATABASE.format(db=self.database))
        client.command(self.DDL_INIT_BATCH_AGG.format(db=self.database))
        client.command(self.DDL_INIT_WATERMARK.format(db=self.database))
        client.command(self.DDL_INIT_QUARANTINE.format(db=self.database))
        client.command(self.DDL_INIT_RECONCILIATION_METRICS.format(db=self.database))
        return True

    def insert_batch_aggregates(self, candles: Iterable[Dict[str, Any]], batch_run_id: str) -> int:
        """Insert Gold candles into ``lakehouse.batch_agg``.

        Args:
            candles: Reconciled OHLCV records.
            batch_run_id: Identifier of the batch execution.

        Returns:
            Number of inserted rows. Returns 0 if ClickHouse is unavailable.
        """
        rows = list(candles)
        if not rows:
            return 0

        client = self.get_client()
        if client is None:
            return 0

        now_utc = datetime.now(timezone.utc)
        data: List[List[Any]] = []
        for row in rows:
            data.append([
                row["symbol"],
                row["window_start"],
                row["window_end"],
                float(row["open_price"]),
                float(row["high_price"]),
                float(row["low_price"]),
                float(row["close_price"]),
                float(row["volume"]),
                int(row["trade_count"]),
                float(row["vwap"]),
                int(row.get("is_spike", 0)),
                batch_run_id,
                now_utc,
            ])

        try:
            self.initialize_tables()
            client.insert(
                f"{self.database}.batch_agg",
                data,
                column_names=[
                    "symbol",
                    "window_start",
                    "window_end",
                    "open_price",
                    "high_price",
                    "low_price",
                    "close_price",
                    "volume",
                    "trade_count",
                    "vwap",
                    "is_spike",
                    "batch_run_id",
                    "created_at",
                ],
            )
        except Exception as exc:
            # Mat ket noi giua chung: tra 0 de nguoi goi khong commit offset Kafka
            logger.warning("Ghi batch_agg that bai: %s", exc)
            return 0
        logger.info("Inserted %s batch candles into lakehouse.batch_agg", len(data))
        return len(data)

    def insert_quarantine_records(
        self,
        rejected: Iterable[Dict[str, Any]],
        batch_run_id: str,
    ) -> int:
        """Persist rejected / quarantined records to ``lakehouse.dq_quarantine``.

        Each row stores the raw field values as strings so nothing is lost even
        when a record has malformed numeric fields.  A ``raw_record`` column
        keeps the full JSON dump for forensic inspection.

        Args:
            rejected: Records that failed DQ checks (have a ``dq_error`` field).
            batch_run_id: Identifier of the batch run that produced these rejects.

        Returns:
            Number of rows inserted. Returns 0 if ClickHouse is unavailable.
        """
        import json

        rows = list(rejected)
        if not rows:
            logger.info("No quarantine records to insert.")
            return 0

        client = self.get_client()
        if client is None:
            return 0

        now_utc = datetime.now(timezone.utc)
        data: List[List[Any]] = []
        for rec in rows:
            data.append([
                batch_run_id,
                str(rec.get("trade_id", "")),
                str(rec.get("symbol", "")),
                str(rec.get("price", "")),
                str(rec.get("quantity", "")),
                str(rec.get("trade_time", "")),
                str(rec.get("dq_error", "unknown")),
                json.dumps(rec, default=str),
                now_utc,
            ])

        try:
            self.initialize_tables()
            client.insert(
                f"{self.database}.dq_quarantine",
                data,
                column_names=[
                    "batch_run_id",
                    "trade_id",
                    "symbol",
                    "price",
                    "quantity",
                    "trade_time",
                    "dq_error",
                    "raw_record",
                    "quarantined_at",
                ],
            )
        except Exception as exc:
            logger.warning("Ghi dq_quarantine that bai: %s", exc)
            return 0
        logger.info(
            "Quarantined %s rejected records into lakehouse.dq_quarantine (run=%s)",
            len(data),
            batch_run_id,
        )
        return len(data)

    def count_quarantine_records(self, batch_run_id: str) -> Optional[int]:
        """Dem so dong quarantine da ghi cho mot batch_run_id (None neu khong doc duoc)."""
        client = self.get_client()
        if client is None:
            return None
        try:
            res = client.query(
                f"SELECT count() FROM {self.database}.dq_quarantine WHERE batch_run_id = {{rid:String}}",
                parameters={"rid": batch_run_id},
            )
            return int(res.result_rows[0][0])
        except Exception as exc:
            logger.warning("Khong dem duoc quarantine cua run %s: %s", batch_run_id, exc)
            return None

    def insert_quarantine_records_once(
        self,
        rejected: Iterable[Dict[str, Any]],
        batch_run_id: str,
    ) -> int:
        """Ghi quarantine idempotent theo ``batch_run_id`` (retry khong nhan doi dong).

        Neu run da co du so dong thi bo qua; neu co mot phan thi xoa roi ghi lai.

        Returns:
            So dong quarantine hien co cho run (bang ``len(rejected)`` khi thanh cong), 0 khi loi.
        """
        rows = list(rejected)
        if not rows:
            return 0
        client = self.get_client()
        if client is None:
            return 0
        try:
            self.initialize_tables()
        except Exception as exc:
            logger.warning("Khong khoi tao duoc bang quarantine: %s", exc)
            return 0
        existing = self.count_quarantine_records(batch_run_id)
        if existing is None:
            return 0
        if existing == len(rows):
            logger.info("Quarantine run %s da ghi du %d dong -> bo qua (idempotent)", batch_run_id, existing)
            return existing
        if existing > 0:
            try:
                client.command(
                    f"ALTER TABLE {self.database}.dq_quarantine DELETE WHERE batch_run_id = {{rid:String}} "
                    "SETTINGS mutations_sync = 1",
                    parameters={"rid": batch_run_id},
                )
            except Exception as exc:
                logger.warning("Khong xoa duoc quarantine cu cua run %s: %s", batch_run_id, exc)
                return 0
        return self.insert_quarantine_records(rows, batch_run_id=batch_run_id)

    def get_current_watermark(self, layer: str = "batch_layer") -> Optional[datetime]:
        """Doc moc watermark lon nhat da cong bo (None neu chua co hoac khong ket noi duoc)."""
        client = self.get_client()
        if client is None:
            return None
        try:
            res = client.query(
                f"SELECT max(watermark_time), count() FROM {self.database}.system_watermark WHERE layer = {{layer:String}}",
                parameters={"layer": layer},
            )
        except Exception as exc:
            logger.warning("Khong doc duoc watermark hien tai: %s", exc)
            return None
        if not res.result_rows or int(res.result_rows[0][1]) == 0:
            return None
        current = res.result_rows[0][0]
        if isinstance(current, datetime) and current.tzinfo is None:
            current = current.replace(tzinfo=timezone.utc)
        return current

    def update_watermark(self, watermark_time: datetime, layer: str = "batch_layer") -> bool:
        """Cong bo watermark moi theo quy tac don dieu tang (khong bao gio lui).

        Mot lan chay chi chua su kien tre (hoac du lieu cu) se tao ung vien W nho
        hon moc hien tai; truoc day ung vien nay van duoc ghi va keo W lui ve qua
        khu. Gio ung vien chi duoc ghi khi lon hon moc dang co.

        Returns:
            True neu da ghi moc moi, False neu khong ket noi duoc hoac moc khong tien.
        """
        client = self.get_client()
        if client is None:
            return False

        self.initialize_tables()
        if watermark_time.tzinfo is None:
            watermark_time = watermark_time.replace(tzinfo=timezone.utc)
        current = self.get_current_watermark(layer)
        if current is not None and watermark_time <= current:
            logger.info(
                "Giu nguyen %s watermark %s (ung vien %s khong lon hon)",
                layer, current.isoformat(), watermark_time.isoformat(),
            )
            return False
        client.insert(
            f"{self.database}.system_watermark",
            [[layer, watermark_time, datetime.now(timezone.utc)]],
            column_names=["layer", "watermark_time", "updated_at"],
        )
        logger.info("Updated %s watermark to %s", layer, watermark_time.isoformat())
        return True

    def insert_reconciliation_audit_metrics(
        self, records: Iterable[Dict[str, Any]], run_id: str = "recon_audit"
    ) -> int:
        """Insert structured reconciliation audit metric records into ClickHouse."""
        rows = list(records)
        if not rows:
            return 0

        client = self.get_client()
        if client is None:
            return 0

        self.initialize_tables()
        columns = [
            "run_id", "symbol", "window_start", "window_end",
            "speed_count", "batch_count", "speed_volume", "batch_volume",
            "speed_vwap", "batch_vwap", "volume_drift_pct", "vwap_error",
            "sequence_gap_count", "sequence_gap_rate",
            "duplicate_count", "duplication_ratio",
            "convergence_latency_seconds", "reconciliation_status", "created_at",
        ]
        now_utc = datetime.now(timezone.utc)
        data = []
        for r in rows:
            ws = r["window_start"]
            if isinstance(ws, str):
                ws = datetime.fromisoformat(ws)
            if ws.tzinfo is None:
                ws = ws.replace(tzinfo=timezone.utc)

            we = r.get("window_end")
            if we is None:
                we = ws
            elif isinstance(we, str):
                we = datetime.fromisoformat(we)
            if we.tzinfo is None:
                we = we.replace(tzinfo=timezone.utc)

            data.append([
                str(r.get("run_id", run_id)),
                str(r["symbol"]).upper(),
                ws,
                we,
                int(r.get("speed_count", 0)),
                int(r.get("batch_count", 0)),
                float(r.get("speed_volume") or 0.0),
                float(r.get("batch_volume") or 0.0),
                float(r.get("speed_vwap") or 0.0),
                float(r.get("batch_vwap") or 0.0),
                float(r.get("volume_drift_pct") or 0.0),
                float(r.get("vwap_error") or 0.0),
                int(r.get("sequence_gap_count", 0)),
                float(r.get("sequence_gap_rate", 0.0)),
                int(r.get("duplicate_count", 0)),
                float(r.get("duplication_ratio", 0.0)),
                float(r.get("convergence_latency_seconds", 0.0)),
                str(r.get("reconciliation_status", "RECONCILED_AND_HEALED")),
                now_utc,
            ])

        client.insert(f"{self.database}.reconciliation_audit_metrics", data, column_names=columns)
        logger.info(
            "Inserted %d metric rows into lakehouse.reconciliation_audit_metrics (run=%s)",
            len(data), run_id
        )
        return len(data)
