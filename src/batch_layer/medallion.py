"""
medallion.py
============
Batch Medallion khep kin tren Apache Iceberg (Bronze -> Silver -> Gold).

Thiet ke theo docs/md/ke_hoach_khep_kin_medallion_iceberg.md. Che do nay la OPT-IN
(``BATCH_MEDALLION_ICEBERG=true``); mac dinh duong chay cu (SilverTradeStore JSONL)
giu nguyen de khong anh huong demo.

Chuoi lineage cua mot batch:
    Kafka/tep -> Bronze Iceberg (append, batch_run_id) -> snapshot Bronze
              -> DQ + dedup (doc TU snapshot Bronze) -> Silver Iceberg (MERGE)
              -> snapshot Silver -> aggregate (doc TU snapshot Silver) -> Gold Iceberg (MERGE)
              -> snapshot Gold -> ClickHouse batch_agg (projection) -> audit
              -> publish watermark + commit Kafka offsets (chi khi moi dieu kien dung).

Cac ham thuan (khong I/O) tach rieng de kiem thu khong can Spark/Docker.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence, Set, Tuple

from src.data_quality.dq_checks import QualityReport, clean_and_deduplicate, normalize_trade_record
from src.utils.logger import setup_logger

logger = setup_logger("medallion")

ROOT_DIR = Path(__file__).resolve().parents[2]
MANIFEST_PATH = ROOT_DIR / "results" / "logs" / "medallion_run_manifest.jsonl"

CATALOG_NAME = "iceberg_catalog"
BRONZE_TABLE = f"{CATALOG_NAME}.bronze.crypto_trades"
SILVER_TABLE = os.getenv("MEDALLION_SILVER_TABLE", f"{CATALOG_NAME}.silver.cleaned_trades")
GOLD_TABLE = os.getenv("MEDALLION_GOLD_TABLE", f"{CATALOG_NAME}.gold.market_aggregates")
CALCULATION_VERSION = os.getenv("GOLD_CALCULATION_VERSION", "ohlcv_vwap_v1")

_SYMBOL_RE = re.compile(r"^[A-Z0-9_-]{1,32}$")
_TS_FMT = "%Y-%m-%d %H:%M:%S"
# Bien do an toan khi prune partition trong MERGE Silver (cung (symbol, trade_id) => cung trade_time)
SILVER_MERGE_MARGIN = timedelta(days=1)

WindowKey = Tuple[str, datetime]


def medallion_enabled() -> bool:
    """Tra ve True khi che do Medallion Iceberg khep kin duoc bat qua bien moi truong."""
    return os.getenv("BATCH_MEDALLION_ICEBERG", "false").strip().lower() in {"true", "1", "yes"}


# =============================================================================
# Ham thuan (khong I/O)
# =============================================================================

def derive_run_id(start_offsets: Dict[str, int], end_offsets: Dict[str, int]) -> str:
    """Sinh batch_run_id on dinh tu khoang offset Kafka.

    Retry cung mot khoang offset => cung run id => Bronze/quarantine khong ghi lai.

    Args:
        start_offsets: Offset bat dau da doc (theo ``topic:partition``).
        end_offsets: Offset ket thuc (exclusive) sau lan doc.

    Returns:
        Chuoi dang ``batch_k_<hash12>``.
    """
    payload = json.dumps({"s": start_offsets, "e": end_offsets}, sort_keys=True)
    return "batch_k_" + hashlib.md5(payload.encode("utf-8")).hexdigest()[:12]


def window_start_of(trade_time_ms: int) -> datetime:
    """Lam tron event time (epoch ms) xuong dau phut UTC."""
    dt = datetime.fromtimestamp(int(trade_time_ms) / 1000.0, timezone.utc)
    return dt.replace(second=0, microsecond=0)


def collect_affected_windows(clean_records: Iterable[Dict[str, Any]]) -> Set[WindowKey]:
    """Tap (symbol, window_start) co it nhat mot ban ghi sach trong lo hien tai."""
    return {(r["symbol"], window_start_of(r["trade_time"])) for r in clean_records}


def windows_by_symbol_range(windows: Iterable[WindowKey]) -> Dict[str, Tuple[datetime, datetime]]:
    """Gom cua so theo symbol thanh khoang [min_start, max_start + 1 phut)."""
    ranges: Dict[str, Tuple[datetime, datetime]] = {}
    for symbol, ws in windows:
        lo, hi = ranges.get(symbol, (ws, ws))
        ranges[symbol] = (min(lo, ws), max(hi, ws))
    return {s: (lo, hi + timedelta(minutes=1)) for s, (lo, hi) in ranges.items()}


def filter_records_to_windows(
    records: Iterable[Dict[str, Any]], windows: Set[WindowKey]
) -> List[Dict[str, Any]]:
    """Chi giu ban ghi thuoc dung cac cua so bi anh huong (khoang range co the chua phut khac)."""
    return [r for r in records if (r["symbol"], window_start_of(r["trade_time"])) in windows]


def sort_bronze_rows(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Sap xep xac dinh de tie-break khu trung on dinh (khong phu thuoc thu tu Spark collect)."""
    return sorted(
        rows,
        key=lambda r: (
            str(r.get("symbol")), int(r.get("trade_id") or 0), int(r.get("ingestion_time") or 0),
            float(r.get("price") or 0.0), float(r.get("quantity") or 0.0), int(r.get("trade_time") or 0),
        ),
    )


def silver_rows(
    clean_records: Iterable[Dict[str, Any]],
    run_id: str,
    bronze_snapshot_id: int,
    written_at: datetime,
    source_type: str,
) -> List[Dict[str, Any]]:
    """Chuyen ban ghi sach thanh dong Silver kem cot lineage."""
    rows: List[Dict[str, Any]] = []
    for r in clean_records:
        rows.append({
            "trade_id": int(r["trade_id"]),
            "symbol": str(r["symbol"]),
            "price": float(r["price"]),
            "quantity": float(r["quantity"]),
            "trade_time": int(r["trade_time"]),
            "trade_time_ts": datetime.fromtimestamp(int(r["trade_time"]) / 1000.0, timezone.utc),
            "is_buyer_maker": bool(r.get("is_buyer_maker", False)),
            "ingestion_time": int(r.get("ingestion_time") or r["trade_time"]),
            "is_injected": bool(r.get("is_injected", False)),
            "fault_type": r.get("fault_type") or None,
            "batch_run_id": run_id,
            "source_bronze_snapshot_id": int(bronze_snapshot_id),
            "silver_written_at": written_at,
            "source_type": source_type,
        })
    return rows


def gold_rows(
    candles: Iterable[Dict[str, Any]],
    run_id: str,
    silver_snapshot_id: int,
    written_at: datetime,
    calculation_version: str = CALCULATION_VERSION,
) -> List[Dict[str, Any]]:
    """Chuyen nen Gold thanh dong Gold Iceberg kem cot lineage/version."""
    rows: List[Dict[str, Any]] = []
    for c in candles:
        rows.append({
            "symbol": str(c["symbol"]),
            "window_start": c["window_start"],
            "window_end": c["window_end"],
            "open_price": float(c["open_price"]),
            "high_price": float(c["high_price"]),
            "low_price": float(c["low_price"]),
            "close_price": float(c["close_price"]),
            "volume": float(c["volume"]),
            "trade_count": int(c["trade_count"]),
            "vwap": float(c["vwap"]),
            "is_spike": bool(c.get("is_spike", 0)),
            "batch_run_id": run_id,
            "source_silver_snapshot_id": int(silver_snapshot_id),
            "gold_written_at": written_at,
            "calculation_version": calculation_version,
        })
    return rows


def gold_rows_to_candles(rows: Iterable[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """Dong Gold Iceberg -> nen cho ClickHouse (is_spike dang int 0/1, thoi gian aware UTC)."""
    candles: List[Dict[str, Any]] = []
    for r in rows:
        ws, we = r["window_start"], r["window_end"]
        if ws.tzinfo is None:
            ws = ws.replace(tzinfo=timezone.utc)
        if we.tzinfo is None:
            we = we.replace(tzinfo=timezone.utc)
        candles.append({
            "symbol": r["symbol"], "window_start": ws, "window_end": we,
            "open_price": float(r["open_price"]), "high_price": float(r["high_price"]),
            "low_price": float(r["low_price"]), "close_price": float(r["close_price"]),
            "volume": float(r["volume"]), "trade_count": int(r["trade_count"]),
            "vwap": float(r["vwap"]), "is_spike": 1 if r.get("is_spike") else 0,
        })
    return sorted(candles, key=lambda c: (c["symbol"], c["window_start"]))


def check_accounting(quality: QualityReport) -> Dict[str, Any]:
    """Doi chieu: so dong Bronze cua run = hop le duy nhat + bi loai + trung lap bi bo.

    Returns:
        Dict gom cac bo dem va co ``balanced``.
    """
    expected = quality.valid_records + quality.rejected_records + quality.duplicates_removed
    return {
        "bronze_rows": quality.total_records,
        "valid_unique": quality.valid_records,
        "rejected": quality.rejected_records,
        "duplicates_removed": quality.duplicates_removed,
        "balanced": quality.total_records == expected,
    }


def evaluate_publish_gate(conditions: Dict[str, bool]) -> Tuple[bool, List[str]]:
    """Kiem tra tat ca dieu kien bat buoc truoc khi cong bo watermark / commit offset.

    Returns:
        (ok, danh sach ten dieu kien that bai).
    """
    failed = [name for name, ok in conditions.items() if not ok]
    return (not failed, failed)


def build_publish_conditions(
    *,
    bronze_snapshot_id: Optional[int],
    silver_snapshot_id: Optional[int],
    gold_snapshot_id: Optional[int],
    accounting_balanced: bool,
    quarantine_persisted: bool,
    projection_persisted: bool,
    audit_persisted: bool,
    watermark_candidate: Optional[datetime],
    current_watermark: Optional[datetime],
) -> Dict[str, bool]:
    """Dieu kien publish theo muc 9 cua ke hoach (watermark don dieu, khong lui)."""
    wm_ok = watermark_candidate is not None and (
        current_watermark is None or watermark_candidate > current_watermark
    )
    return {
        "bronze_committed": bronze_snapshot_id is not None,
        "silver_committed": silver_snapshot_id is not None,
        "gold_committed": gold_snapshot_id is not None,
        "accounting_balanced": accounting_balanced,
        "quarantine_persisted": quarantine_persisted,
        "clickhouse_projection_persisted": projection_persisted,
        "audit_persisted": audit_persisted,
        "watermark_candidate_valid": wm_ok,
    }


def write_run_manifest(entry: Dict[str, Any], path: Path = MANIFEST_PATH) -> None:
    """Ghi them mot dong manifest JSONL (COMMITTED / FAILED) cho moi lan chay."""
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, default=str, ensure_ascii=False) + "\n")
    except OSError as exc:  # khong lam hong pipeline vi loi ghi log
        logger.warning("Khong ghi duoc manifest %s: %s", path, exc)


# =============================================================================
# Iceberg store (Spark I/O)
# =============================================================================

def _ts_literal(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime(_TS_FMT)


class MedallionIcebergStore:
    """Doc/ghi Bronze, Silver, Gold tren Iceberg va truy van snapshot cu the."""

    def __init__(self, spark: Any):
        """Args: spark: SparkSession da cau hinh Iceberg REST + MinIO (UTC)."""
        self.spark = spark

    # ----------------------------------------------------------- DDL / metadata
    def ensure_tables(self) -> None:
        """Tao namespace va bang Silver/Gold neu chua ton tai (khong sua bang da co)."""
        from src.batch_layer.iceberg_utils import IcebergTableManager

        IcebergTableManager(self.spark).create_all_namespaces()
        props = (
            "TBLPROPERTIES ('format-version'='2', 'write.format.default'='parquet', "
            "'write.parquet.compression-codec'='snappy', 'write.target-file-size-bytes'='134217728')"
        )
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
                trade_id BIGINT NOT NULL, symbol STRING NOT NULL,
                price DOUBLE NOT NULL, quantity DOUBLE NOT NULL,
                trade_time BIGINT NOT NULL, trade_time_ts TIMESTAMP NOT NULL,
                is_buyer_maker BOOLEAN NOT NULL, ingestion_time BIGINT NOT NULL,
                is_injected BOOLEAN NOT NULL, fault_type STRING,
                batch_run_id STRING NOT NULL, source_bronze_snapshot_id BIGINT NOT NULL,
                silver_written_at TIMESTAMP NOT NULL, source_type STRING
            ) USING iceberg PARTITIONED BY (days(trade_time_ts)) {props}
        """)
        self.spark.sql(f"""
            CREATE TABLE IF NOT EXISTS {GOLD_TABLE} (
                symbol STRING NOT NULL, window_start TIMESTAMP NOT NULL, window_end TIMESTAMP NOT NULL,
                open_price DOUBLE NOT NULL, high_price DOUBLE NOT NULL, low_price DOUBLE NOT NULL,
                close_price DOUBLE NOT NULL, volume DOUBLE NOT NULL, trade_count BIGINT NOT NULL,
                vwap DOUBLE NOT NULL, is_spike BOOLEAN NOT NULL,
                batch_run_id STRING NOT NULL, source_silver_snapshot_id BIGINT NOT NULL,
                gold_written_at TIMESTAMP NOT NULL, calculation_version STRING NOT NULL
            ) USING iceberg PARTITIONED BY (days(window_start)) {props}
        """)

    def current_snapshot_id(self, table: str) -> Optional[int]:
        """Snapshot hien hanh (nhanh main) cua bang; None neu bang chua co snapshot.

        Loi ket noi KHONG bi nuot de Dagster khong coi la thanh cong rong.
        """
        rows = self.spark.sql(f"SELECT snapshot_id FROM {table}.refs WHERE name = 'main'").collect()
        return int(rows[0]["snapshot_id"]) if rows else None

    def _read_at(self, table: str, snapshot_id: int):
        return (
            self.spark.read.format("iceberg")
            .option("snapshot-id", str(int(snapshot_id)))
            .load(table)
        )

    # ------------------------------------------------------------------ Bronze
    def bronze_run_rows(self, run_id: str) -> int:
        """So dong Bronze da co cua batch_run_id (dung de ghi idempotent)."""
        row = self.spark.sql(
            f"SELECT COUNT(*) AS c FROM {BRONZE_TABLE} WHERE batch_run_id = '{_safe_id(run_id)}'"
        ).collect()[0]
        return int(row["c"])

    def write_bronze(self, typed_records: List[Dict[str, Any]], run_id: str) -> Dict[str, Any]:
        """Append Bronze neu run chua co; tra ve snapshot id da commit.

        Returns:
            Dict gom ``snapshot_id``, ``rows_written``, ``skipped_existing``.
        """
        from pyspark.sql.types import (
            BooleanType, DoubleType, LongType, StringType, StructField, StructType,
        )
        from src.batch_layer.iceberg_utils import IcebergTableManager

        mgr = IcebergTableManager(self.spark)
        if not mgr.bronze_table_exists():
            mgr.create_bronze_table()

        if self.bronze_run_rows(run_id) > 0:
            logger.info("Bronze da co run %s -> bo qua append (idempotent)", run_id)
            return {"snapshot_id": self.current_snapshot_id(BRONZE_TABLE), "rows_written": 0,
                    "skipped_existing": True}

        schema = StructType([
            StructField("trade_id", LongType(), False), StructField("symbol", StringType(), False),
            StructField("price", DoubleType(), False), StructField("quantity", DoubleType(), False),
            StructField("trade_time", LongType(), False), StructField("is_buyer_maker", BooleanType(), True),
            StructField("ingestion_time", LongType(), True), StructField("is_injected", BooleanType(), True),
            StructField("fault_type", StringType(), True),
        ])
        df = self.spark.createDataFrame(typed_records, schema=schema)
        mgr.write_to_bronze(df, batch_run_id=run_id)
        return {"snapshot_id": self.current_snapshot_id(BRONZE_TABLE),
                "rows_written": len(typed_records), "skipped_existing": False}

    def read_bronze_run(self, run_id: str, snapshot_id: int) -> List[Dict[str, Any]]:
        """Doc ban ghi Bronze cua run tai dung snapshot da commit."""
        from pyspark.sql import functions as F

        df = self._read_at(BRONZE_TABLE, snapshot_id).where(F.col("batch_run_id") == run_id)
        keep = ["trade_id", "symbol", "price", "quantity", "trade_time", "is_buyer_maker",
                "ingestion_time", "is_injected", "fault_type"]
        return [{k: row[k] for k in keep} for row in df.collect()]

    # ------------------------------------------------------------------ Silver
    def merge_silver(self, rows: List[Dict[str, Any]]) -> Optional[int]:
        """MERGE Silver theo (symbol, trade_id); ban ingestion_time moi hon thang. Tra snapshot moi."""
        if not rows:
            return self.current_snapshot_id(SILVER_TABLE)
        from pyspark.sql.types import (
            BooleanType, DoubleType, LongType, StringType, StructField, StructType, TimestampType,
        )

        schema = StructType([
            StructField("trade_id", LongType(), False), StructField("symbol", StringType(), False),
            StructField("price", DoubleType(), False), StructField("quantity", DoubleType(), False),
            StructField("trade_time", LongType(), False), StructField("trade_time_ts", TimestampType(), False),
            StructField("is_buyer_maker", BooleanType(), False), StructField("ingestion_time", LongType(), False),
            StructField("is_injected", BooleanType(), False), StructField("fault_type", StringType(), True),
            StructField("batch_run_id", StringType(), False),
            StructField("source_bronze_snapshot_id", LongType(), False),
            StructField("silver_written_at", TimestampType(), False), StructField("source_type", StringType(), True),
        ])
        self.spark.createDataFrame(rows, schema=schema).createOrReplaceTempView("medallion_silver_src")
        lo = min(r["trade_time_ts"] for r in rows) - SILVER_MERGE_MARGIN
        hi = max(r["trade_time_ts"] for r in rows) + SILVER_MERGE_MARGIN
        self.spark.sql(f"""
            MERGE INTO {SILVER_TABLE} t USING medallion_silver_src s
            ON t.symbol = s.symbol AND t.trade_id = s.trade_id
               AND t.trade_time_ts >= TIMESTAMP '{_ts_literal(lo)}'
               AND t.trade_time_ts <= TIMESTAMP '{_ts_literal(hi)}'
            WHEN MATCHED AND s.ingestion_time > t.ingestion_time THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        return self.current_snapshot_id(SILVER_TABLE)

    def read_silver_windows(self, snapshot_id: Optional[int], windows: Set[WindowKey]) -> List[Dict[str, Any]]:
        """Doc Silver tai snapshot xac dinh cho cac cua so bi anh huong (toan bo ban ghi, ca lan chay truoc)."""
        if snapshot_id is None or not windows:
            return []
        clauses = []
        for symbol, (lo, hi) in windows_by_symbol_range(windows).items():
            if not _SYMBOL_RE.match(symbol):
                raise ValueError(f"Symbol khong hop le: {symbol!r}")
            clauses.append(
                f"(symbol = '{symbol}' AND trade_time_ts >= TIMESTAMP '{_ts_literal(lo)}' "
                f"AND trade_time_ts < TIMESTAMP '{_ts_literal(hi)}')"
            )
        df = self._read_at(SILVER_TABLE, snapshot_id).where(" OR ".join(clauses))
        keep = ["trade_id", "symbol", "price", "quantity", "trade_time", "ingestion_time"]
        return [{k: row[k] for k in keep} for row in df.collect()]

    def read_silver_trade_keys(
        self, snapshot_id: Optional[int], records: Iterable[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """Resolve the persisted Silver winner for incoming (symbol, trade_id) keys."""
        keys = sorted({(str(row["symbol"]), int(row["trade_id"])) for row in records})
        if snapshot_id is None or not keys:
            return []
        from pyspark.sql.types import LongType, StringType, StructField, StructType

        key_schema = StructType([
            StructField("symbol", StringType(), False),
            StructField("trade_id", LongType(), False),
        ])
        key_df = self.spark.createDataFrame(keys, schema=key_schema)
        rows = (
            self._read_at(SILVER_TABLE, snapshot_id)
            .join(key_df, on=["symbol", "trade_id"], how="inner")
            .select("trade_id", "symbol", "trade_time", "ingestion_time")
            .collect()
        )
        return [row.asDict(recursive=True) for row in rows]

    # -------------------------------------------------------------------- Gold
    def merge_gold(self, rows: List[Dict[str, Any]]) -> Optional[int]:
        """MERGE Gold theo (symbol, window_start): revision moi thay the. Tra snapshot moi."""
        if not rows:
            return self.current_snapshot_id(GOLD_TABLE)
        from pyspark.sql.types import (
            BooleanType, DoubleType, LongType, StringType, StructField, StructType, TimestampType,
        )

        schema = StructType([
            StructField("symbol", StringType(), False), StructField("window_start", TimestampType(), False),
            StructField("window_end", TimestampType(), False), StructField("open_price", DoubleType(), False),
            StructField("high_price", DoubleType(), False), StructField("low_price", DoubleType(), False),
            StructField("close_price", DoubleType(), False), StructField("volume", DoubleType(), False),
            StructField("trade_count", LongType(), False), StructField("vwap", DoubleType(), False),
            StructField("is_spike", BooleanType(), False), StructField("batch_run_id", StringType(), False),
            StructField("source_silver_snapshot_id", LongType(), False),
            StructField("gold_written_at", TimestampType(), False), StructField("calculation_version", StringType(), False),
        ])
        self.spark.createDataFrame(rows, schema=schema).createOrReplaceTempView("medallion_gold_src")
        lo = min(r["window_start"] for r in rows)
        hi = max(r["window_start"] for r in rows)
        self.spark.sql(f"""
            MERGE INTO {GOLD_TABLE} t USING medallion_gold_src s
            ON t.symbol = s.symbol AND t.window_start = s.window_start
               AND t.window_start >= TIMESTAMP '{_ts_literal(lo)}'
               AND t.window_start <= TIMESTAMP '{_ts_literal(hi)}'
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        return self.current_snapshot_id(GOLD_TABLE)

    def read_gold_run(self, run_id: str, snapshot_id: Optional[int]) -> List[Dict[str, Any]]:
        """Doc cac nen Gold do run nay tao tai dung snapshot Gold (nguon cho ClickHouse projection)."""
        if snapshot_id is None:
            return []
        from pyspark.sql import functions as F

        df = self._read_at(GOLD_TABLE, snapshot_id).where(F.col("batch_run_id") == run_id)
        return [row.asDict() for row in df.collect()]


def _safe_id(value: str) -> str:
    """Chi cho phep ky tu an toan trong run id khi noi vao SQL."""
    if not re.match(r"^[A-Za-z0-9_.:-]{1,128}$", value):
        raise ValueError(f"batch_run_id khong hop le: {value!r}")
    return value


# =============================================================================
# Cac buoc dieu phoi (dung chung CLI va Dagster)
# =============================================================================

def ingest_to_bronze(
    store: Any, raw_records: Sequence[Dict[str, Any]], run_id: str, source_type: str
) -> Dict[str, Any]:
    """Buoc 1: ep kieu va commit Bronze; ban ghi khong ep kieu duoc di thang vao quarantine.

    Returns:
        Manifest nho: run id, snapshot Bronze, so dong, ``pre_rejected``.
    """
    typed: List[Dict[str, Any]] = []
    pre_rejected: List[Dict[str, Any]] = []
    for rec in raw_records:
        try:
            typed.append(normalize_trade_record(rec))
        except Exception as exc:  # noqa: BLE001 - moi loi ep kieu deu phai duoc kiem toan
            bad = dict(rec) if isinstance(rec, dict) else {"raw_value": str(rec)}
            bad["dq_error"] = f"bronze_uncoercible: {exc}"
            pre_rejected.append(bad)

    if typed:
        result = store.write_bronze(typed, run_id)
        snapshot_id = result["snapshot_id"]
    else:
        result = {"rows_written": 0, "skipped_existing": False}
        snapshot_id = store.current_snapshot_id(BRONZE_TABLE)
    if typed and snapshot_id is None:
        raise RuntimeError(f"Bronze run {run_id}: khong lay duoc snapshot id sau khi commit")
    return {
        "batch_run_id": run_id,
        "source_type": source_type,
        "bronze_snapshot_id": snapshot_id,
        "bronze_rows_written": result["rows_written"],
        "bronze_skipped_existing": bool(result.get("skipped_existing", False)),
        "pre_rejected": pre_rejected,
        "raw_count": len(raw_records),
    }


def build_silver(
    store: Any, run_id: str, bronze_snapshot_id: Optional[int], source_type: str,
    pre_rejected: Sequence[Dict[str, Any]] = (),
) -> Dict[str, Any]:
    """Buoc 2: doc Bronze theo snapshot, DQ + dedup, quarantine list, MERGE Silver.

    Returns:
        Dict gom ``silver_snapshot_id``, ``rejected_records``, ``quality``, ``windows``,
        ``max_trade_time_ms``, ``accounting``.
    """
    if bronze_snapshot_id is None:
        rows: List[Dict[str, Any]] = []
    else:
        rows = sort_bronze_rows(store.read_bronze_run(run_id, bronze_snapshot_id))
    clean, rejected, quality = clean_and_deduplicate(rows)
    accounting = check_accounting(quality)
    accounting["bronze_rows"] += len(pre_rejected)
    accounting["rejected"] += len(pre_rejected)
    accounting["balanced"] = accounting["bronze_rows"] == (
        accounting["valid_unique"] + accounting["rejected"] + accounting["duplicates_removed"]
    )
    if not accounting["balanced"]:
        raise RuntimeError(f"Doi chieu Bronze->Silver khong can bang: {accounting}")

    prior_silver_rows = store.read_silver_trade_keys(
        store.current_snapshot_id(SILVER_TABLE), clean
    )
    silver = silver_rows(
        clean, run_id, bronze_snapshot_id or 0, datetime.now(timezone.utc), source_type
    )
    silver_snapshot_id = store.merge_silver(silver)
    if silver and silver_snapshot_id is None:
        raise RuntimeError(f"Silver run {run_id}: khong lay duoc snapshot id sau MERGE")
    # A late duplicate may lose the cross-run MERGE to a newer ingestion_time.
    # Aggregate the persisted winner's window instead of the losing input row.
    persisted_rows = store.read_silver_trade_keys(silver_snapshot_id, clean)
    return {
        "batch_run_id": run_id,
        "bronze_snapshot_id": bronze_snapshot_id,
        "silver_snapshot_id": silver_snapshot_id,
        "rejected_records": list(rejected) + list(pre_rejected),
        "quality": quality,
        "accounting": accounting,
        "windows": collect_affected_windows(prior_silver_rows + persisted_rows),
        "max_trade_time_ms": max((int(r["trade_time"]) for r in clean), default=None),
    }


def build_gold(
    store: Any, run_id: str, silver_snapshot_id: Optional[int], windows: Set[WindowKey]
) -> Dict[str, Any]:
    """Buoc 3: doc Silver theo snapshot cho cac cua so bi anh huong, tinh nen, MERGE Gold.

    Returns:
        Dict gom ``gold_snapshot_id``, ``candles_count``.
    """
    from src.batch_layer import spark_batch_jobs as sbj

    if not windows:
        return {"batch_run_id": run_id, "silver_snapshot_id": silver_snapshot_id,
                "gold_snapshot_id": store.current_snapshot_id(GOLD_TABLE), "candles_count": 0}
    records = filter_records_to_windows(store.read_silver_windows(silver_snapshot_id, windows), windows)
    candles = sbj.aggregate_gold_candles(records)
    if len(candles) != len(windows):
        raise RuntimeError(
            f"Gold run {run_id}: {len(candles)} nen != {len(windows)} cua so bi anh huong "
            "(lineage Silver khong day du)"
        )
    rows = gold_rows(candles, run_id, silver_snapshot_id or 0, datetime.now(timezone.utc))
    gold_snapshot_id = store.merge_gold(rows)
    if gold_snapshot_id is None:
        raise RuntimeError(f"Gold run {run_id}: khong lay duoc snapshot id sau MERGE")
    return {"batch_run_id": run_id, "silver_snapshot_id": silver_snapshot_id,
            "gold_snapshot_id": gold_snapshot_id, "candles_count": len(candles)}


def project_gold_to_clickhouse(
    store: Any, sync: Any, run_id: str, gold_snapshot_id: Optional[int],
    expected_candles: int,
) -> Dict[str, Any]:
    """Buoc 4: ClickHouse batch_agg la projection doc tu Gold Iceberg (khong tu danh sach trong RAM)."""
    candles = gold_rows_to_candles(store.read_gold_run(run_id, gold_snapshot_id))
    inserted = sync.insert_batch_aggregates(candles, batch_run_id=run_id)
    persisted = len(candles) == expected_candles and inserted == len(candles)
    return {"candles": candles, "rows_inserted": inserted, "persisted": persisted}


def publish_quarantine(sync: Any, rejected: Sequence[Dict[str, Any]], run_id: str) -> Dict[str, Any]:
    """Ghi quarantine ClickHouse idempotent theo run id va xac nhan du so dong."""
    inserted = sync.insert_quarantine_records_once(rejected, batch_run_id=run_id)
    return {"rows_inserted": inserted, "persisted": inserted == len(rejected)}


def compute_watermark(
    max_trade_time_ms: Optional[int], candles: Sequence[Dict[str, Any]],
    incremental: bool, caught_up: bool,
) -> Optional[datetime]:
    """Ung vien watermark: tai su dung quy tac lateness/caught-up cua spark_batch_jobs."""
    from src.batch_layer import spark_batch_jobs as sbj

    if max_trade_time_ms is None or not candles:
        return None
    return sbj.compute_watermark_candidate(
        [{"trade_time": max_trade_time_ms}], list(candles), incremental=incremental, caught_up=caught_up,
    )


# =============================================================================
# Chay tron ven mot batch (CLI)
# =============================================================================

def run_medallion_batch(
    raw_records: Sequence[Dict[str, Any]],
    *,
    batch_run_id: Optional[str] = None,
    kafka_read: Any = None,
    incremental: bool = False,
    source_type: str = "file",
    store: Any = None,
    sync: Any = None,
) -> Dict[str, Any]:
    """Chay Bronze -> Silver -> Gold -> ClickHouse -> audit -> publish cho mot batch.

    Moi loi Iceberg/Spark duoc nem ra (watermark giu nguyen, offset chua commit).
    Thieu dieu kien publish -> ``published=False`` va liet ke ``gate_failures``.

    Args:
        raw_records: Ban ghi tho vua doc.
        batch_run_id: Tuy chon; mac dinh on dinh theo khoang offset Kafka.
        kafka_read: ``KafkaReadResult`` neu doc Kafka (de commit offset khi publish).
        incremental: True khi doc Kafka theo dot.
        source_type: ``kafka`` | ``file`` | ``replay``.
        store: ``MedallionIcebergStore`` (tiem phu thuoc cho test).
        sync: ``ClickHouseBatchSync`` (tiem phu thuoc cho test).
    """
    from src.batch_layer import spark_batch_jobs as sbj
    from src.batch_layer.clickhouse_sync import ClickHouseBatchSync

    t0 = time.perf_counter()
    if kafka_read is not None and not batch_run_id:
        batch_run_id = derive_run_id(
            getattr(kafka_read, "start_offsets", {}) or {}, getattr(kafka_read, "offsets", {}) or {}
        )
    run_id = batch_run_id or f"batch_{datetime.now(timezone.utc).strftime('%Y%m%d_%H%M%S')}"
    started_at = datetime.now(timezone.utc).isoformat()

    if not raw_records:
        logger.info("Run %s: khong co ban ghi moi -> khong tao snapshot, khong nang watermark", run_id)
        return {"batch_run_id": run_id, "status": "EMPTY", "published": False,
                "gate_failures": [], "watermark": None}

    manifest: Dict[str, Any] = {"batch_run_id": run_id, "started_at": started_at,
                                "source_type": source_type, "status": "RUNNING"}
    try:
        if store is None:
            from src.batch_layer.iceberg_utils import get_spark_session
            store = MedallionIcebergStore(get_spark_session("LambdaLakehouse-Medallion"))
        store.ensure_tables()
        sync = sync or ClickHouseBatchSync()

        bronze = ingest_to_bronze(store, raw_records, run_id, source_type)
        silver = build_silver(store, run_id, bronze["bronze_snapshot_id"], source_type, bronze["pre_rejected"])
        quarantine = publish_quarantine(sync, silver["rejected_records"], run_id)
        gold = build_gold(store, run_id, silver["silver_snapshot_id"], silver["windows"])
        projection = project_gold_to_clickhouse(
            store, sync, run_id, gold["gold_snapshot_id"], gold["candles_count"]
        )
        candles = projection["candles"]
        audit_rows = sbj.sync_reconciliation_audit(
            sync=sync, candles=candles, quality=silver["quality"], batch_run_id=run_id,
            duration_s=time.perf_counter() - t0,
        ) if candles else 0
        caught_up = kafka_read.caught_up if kafka_read is not None else True
        candidate = compute_watermark(silver["max_trade_time_ms"], candles, incremental, caught_up)
        conditions = build_publish_conditions(
            bronze_snapshot_id=bronze["bronze_snapshot_id"],
            silver_snapshot_id=silver["silver_snapshot_id"],
            gold_snapshot_id=gold["gold_snapshot_id"],
            accounting_balanced=silver["accounting"]["balanced"],
            quarantine_persisted=quarantine["persisted"],
            projection_persisted=projection["persisted"],
            audit_persisted=(audit_rows == len(candles)),
            watermark_candidate=candidate,
            current_watermark=sync.get_current_watermark(),
        )
        ok, failed = evaluate_publish_gate(conditions)
        # Watermark la moc cong bo rieng, khong phai dieu kien de tien offset sau khi
        # moi lop da ghi ben vung. Dieu nay cho phep Kafka drain backlog theo tung
        # chunk va xu ly trade den muon ma khong doc lap lai cung mot doan offset.
        persistence_ok = (
            conditions["bronze_committed"]
            and conditions["accounting_balanced"]
            and conditions["quarantine_persisted"]
            and conditions["clickhouse_projection_persisted"]
            and conditions["audit_persisted"]
            and (not silver["quality"].valid_records or conditions["silver_committed"])
            and (not silver["windows"] or conditions["gold_committed"])
        )
        published = False
        offsets_committed = False
        if ok:
            published = sync.update_watermark(candidate)
        # Chi commit sau khi moi phan du lieu da duoc ghi/doi soat. Watermark co the
        # dung yen khi chunk chua bat kip Kafka hoac chua du dieu kien chot so.
        if persistence_ok and kafka_read is not None:
            offsets_committed = sbj.commit_kafka_offsets(kafka_read)
        status = "COMMITTED" if persistence_ok and (
            kafka_read is None or offsets_committed
        ) else "DEGRADED"
        manifest.update({
            "status": status,
            "bronze_snapshot_id": bronze["bronze_snapshot_id"],
            "silver_snapshot_id": silver["silver_snapshot_id"],
            "gold_snapshot_id": gold["gold_snapshot_id"],
            "accounting": silver["accounting"],
            "quarantine_rows": quarantine["rows_inserted"],
            "clickhouse_rows": projection["rows_inserted"],
            "audit_rows": audit_rows,
            "watermark_candidate": candidate,
            "watermark_published": published,
            "kafka_offsets_committed": offsets_committed,
            "gate_failures": failed,
            "completed_at": datetime.now(timezone.utc).isoformat(),
        })
        write_run_manifest(manifest)
        logger.info("Medallion run %s: %s", run_id, status)
        return {**manifest, "published": published}
    except Exception as exc:
        manifest.update({"status": "FAILED", "error": str(exc),
                         "completed_at": datetime.now(timezone.utc).isoformat()})
        write_run_manifest(manifest)
        raise


def strip_kafka_records(kafka_read: Any) -> Any:
    """Ban sao ``KafkaReadResult`` khong mang ban ghi (chi offset) de truyen qua asset Dagster."""
    return replace(kafka_read, records=[]) if kafka_read is not None else None
