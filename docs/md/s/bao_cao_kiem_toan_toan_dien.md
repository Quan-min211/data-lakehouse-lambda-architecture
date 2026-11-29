# Báo Cáo Kiểm Toán Kỹ Thuật Toàn Diện — Dự Án Data Lakehouse Lambda Architecture

> **Ngày kiểm toán:** 2026-11-29  
> **Phạm vi rà soát:** Toàn bộ mã nguồn (`96` tệp Python trong `src/`, `dagster_project/`, `dashboard/`, `scripts/`, `tests/`), hạ tầng (`docker-compose.yml`, `Dockerfile.*`, `configs/`, `render.yaml`, `requirements*.txt`), giao diện Web (`web/`), dự án `dbt_project/`, nhật ký thực nghiệm (`results/logs/*.csv`), bản tiểu luận toàn văn rút gọn (`thesis_workspace/Tieu_luan_hoan_chinh_rut_gon.docx`), và các tài liệu/slide vệ tinh (`README.md`, `SHORT_REPORT.md`, `docs/`, `proposal/slides.html`).  
> **Nguyên tắc đánh giá:** Đối chiếu trực tiếp mã nguồn thực thi, nhật ký thô và kết quả chạy kiểm nghiệm thực tế. Không làm đẹp số liệu, chỉ rõ mọi lỗ hổng kiến trúc, lỗi logic, mã chết và sai lệch tài liệu.

---

## TỔNG QUAN KIỂM TOÁN & KẾT QUẢ KIỂM NGHIỆM THỰC TẾ

### 1. Tóm tắt kết quả chạy kiểm nghiệm (`pytest`)
* **Lệnh kiểm thử:** `python -m pytest -v` (tại `c:\StudyZone\PODE\data-lakehouse-lambda-architecture`, trong trạng thái Docker Desktop tắt).
* **Kết quả tổng:** **`90 passed, 18 skipped`** trên tổng số `108` ca thu thập được, thời gian chạy **`309.91s` (`5m 09s`)** (`2` warnings về `StarletteDeprecationWarning` và SQLAlchemy 2.0 trên Dagster). Khi loại trừ `tests/test_dagster_pipeline.py`, `103` ca chạy trong `105.49s` (`85 passed, 18 skipped` — do `18` ca trong `tests/test_integration.py` chờ TCP timeout cổng `8123` rồi mới skip).
* **Tác dụng phụ & khoảng trống nghiêm trọng của bộ kiểm thử:**
  * **Unit test tự ghi vào log sản xuất và tốn ~3.4 phút:** `TestDagsterRepositoryDefinitions.test_in_memory_materialization` (`tests/test_dagster_pipeline.py:80-90`) không mock `load_default_records`, `ClickHouseBatchSync` và `write_batch_run_log`. Mỗi lần chạy `pytest`, ca kiểm thử này nạp toàn bộ `1,275,230` bản ghi vào RAM và **ghi nối trực tiếp thêm một dòng vào `results/logs/batch_pipeline_runs.csv`** (tăng từ 20 lên 21 dòng với `batch_20261129_055544` trong phiên kiểm toán này). Nếu ClickHouse đang bật, unit test sẽ chèn dữ liệu thẳng vào bảng thật.
  * **Khoảng trống kiểm thử (`0%` độ phủ thực thi phân tán):**
    * `tests/test_speed_layer.py` và `tests/test_batch_layer.py` chỉ kiểm thử các hàm Python thuần trên list/dict trong RAM; **0 ca** khởi tạo `SparkSession` hay chạy `WindowAggregator` Spark DataFrame, `ClickHouseSpeedWriter`, `RedisSpeedWriter`.
    * **0 ca kiểm thử** cho `src/batch_layer/iceberg_utils.py`, `src/batch_layer/compaction.py`, `src/batch_layer/maintenance.py` (dù `tests/test_dagster_pipeline.py:85` bỏ qua `iceberg_small_files_compaction` với chú thích có integration test kiểm tra riêng — thực tế không có).
    * **0 ca kiểm thử** cho `src/ingestion/binance_ws.py`, `src/ingestion/historical_backfill.py`, `src/serving_layer/tidb_cloud_backend.py`, `scripts/sync_tidb_cloud.py`, `scripts/benchmarks/*`, và `web/app.js`.
  * **Cơ chế `conftest.py` không khớp mô tả:** `conftest.py:6-7, 22-31` chú thích tự động skip test cần Docker/Spark, nhưng chỉ khai báo marker `requires_docker`/`requires_spark` mà không cài hook `pytest_collection_modifyitems`; `tests/test_integration.py` thực tế dùng `@pytest.mark.integration` và chỉ skip khi kết nối TCP thất bại.
  * **Rò rỉ trạng thái singleton:** `TestFastAPIRoutes.setUp()` (`tests/test_query_merger.py:325-340`) ghi đè `api_routes.query_merger` mà không có `tearDown()`.

---

## PHẦN 1: RÀ SOÁT CODEBASE — LỖ HỔNG, THIẾT KẾ DƯ THỪA & MÃ CHẾT

### 1.1. Các "ảo ảnh kiến trúc" & thiết kế dư thừa nghiêm trọng

#### A. Batch Layer "Spark + Iceberg + Medallion" thực chất là Python đơn tiến trình + file `.jsonl` cục bộ
* **Vị trí:** `src/batch_layer/spark_batch_jobs.py:155-345, 629-748`, `src/batch_layer/silver_store.py:67-150`, `dagster_project/repository.py:69-299`.
* **Thực trạng:**
  * Đọc Kafka (`read_kafka_records`, `spark_batch_jobs.py:155-256`) dùng `KafkaConsumer` đơn luồng của `kafka-python` (tối đa `50,000` bản ghi/lần), lưu offset ra file cục bộ `results/logs/batch_kafka_offsets.json` (`L168`).
  * Tầng Silver (`clean_and_deduplicate`, `src/data_quality/dq_checks.py:113-162`) xử lý trong `dict` Python trên RAM.
  * Lưu trữ Silver (`SilverTradeStore`, `silver_store.py:41, 67-150`) **không phải bảng Apache Iceberg** (`iceberg_catalog.silver.*` không tồn tại) mà ghi file text `.jsonl` theo giờ tại `datasets/processed/silver_store/{symbol}/{YYYY-MM-DD}/{HH}.jsonl`. Ở chế độ incremental, `upsert()` đọc-parse toàn bộ file `.jsonl` giờ đó vào RAM để gộp, sau đó `load_windows()` (gọi ngay tại `spark_batch_jobs.py:343`) **đọc và parse JSON lại đúng các file `.jsonl` đó lần thứ hai**.
  * Tầng Gold (`aggregate_gold_candles`, `spark_batch_jobs.py:291-322`) tính nến OHLCV + VWAP bằng `defaultdict(list)` trong RAM — không dùng Spark SQL, không có bảng Iceberg Gold.
  * Dagster (`repository.py:376`) dùng `in_process_executor`, tuần tự hóa `list[dict]` qua đĩa giữa 6 Python asset.

#### B. Bảng Apache Iceberg Bronze là "đường cụt chỉ ghi, không ai đọc" (100% Write-Only Sink)
* **Vị trí:** `src/batch_layer/spark_batch_jobs.py:440-525, 633, 667-670`, `src/batch_layer/iceberg_utils.py:44-47, 188-198, 365-414`.
* **Thực trạng:**
  * `write_iceberg` mặc định là `False` trong `run_batch_pipeline()` (`spark_batch_jobs.py:633`).
  * Ngay cả khi bật `--write-iceberg` / `BATCH_WRITE_ICEBERG=true`, Silver và Gold vẫn đọc trực tiếp từ `raw_records` trong RAM (`spark_batch_jobs.py:668-678`).
  * `IcebergTableManager.read_bronze()` (`iceberg_utils.py:365`) có **0 nơi gọi trên toàn bộ kho mã** (kể cả test và benchmark). `SILVER_NAMESPACE = "silver"` và `GOLD_NAMESPACE = "gold"` (`iceberg_utils.py:44-45`) không bao giờ được tạo hoặc sử dụng.
  * `iceberg_utils.py:188-198` tắt `spark.sql.codegen.wholeStage=false`, `NO_CODEGEN`, `spark.sql.parquet.enableVectorizedReader=false`, và giới hạn `-XX:TieredStopAtLevel=1` (tắt C2 JIT compiler), làm suy giảm nghiêm trọng tốc độ quét Iceberg.

#### C. Cloud Serving Backend (`tidb_cloud_backend.py`) giả lập toàn bộ kiến trúc Lambda bằng MD5
* **Vị trí:** `src/serving_layer/tidb_cloud_backend.py:48-51, 143-281, 404-431, 516-536`, `src/serving_layer/api_routes.py:50-59`.
* **Thực trạng khi deploy Render (`CLOUD_SERVING_MODE=tidb` hoặc `RENDER=true`):**
  1. **Không có Kafka, Spark, Iceberg, ClickHouse, Redis, Batch hay Speed Layer**, và **cũng không đọc dữ liệu từ các bảng `dbt` (`gold_market_aggregates`) trên TiDB Cloud**.
  2. **Một nguồn dữ liệu duy nhất:** `_sync_symbol()` (`L204`) kéo nến 1 phút có sẵn từ Binance REST (`/api/v3/klines`).
  3. **Watermark giả theo đồng hồ:** `compute_current_watermark()` (`L143-146`) tính `W = _floor_5min(now - 8 phút)`. Bảng `cloud_system_watermark` được ghi ở `L341` nhưng `get_watermark()` (`L404-406`) **không bao giờ đọc bảng này**.
  4. **Tiêm nhiễu giả bằng MD5 để tạo bảng Đối soát đẹp:** Với mọi nến `w_end <= watermark`, `_simulate_provisional_speed_row()` (`L173-190`) băm `md5(symbol:window_start)` và cố tình làm lệch `vwap` ($\pm 0.018\%\text{–}0.042\%$) và `volume` ($-0.6\%\text{ đến }-1.56\%$) ở đúng **18%** cửa sổ (`digest % 100 < 18`) để tạo ảo giác *"~82% MATCHED / ~18% RECONCILED_AND_HEALED"*.
  5. **Hạ ngưỡng cảnh báo đột biến 4.5 lần:** Dòng `238` đặt `body_pct >= 0.0045 or range_pct >= 0.0065` (`0.45% / 0.65%`) thay vì `2.0% / 3.0%` của `SpikeDetector`.
  6. **Giả danh trạng thái hạ tầng:** `get_dependencies_status()` (`L531-536`) trả về `"clickhouse": "ok"`, `"redis": "ok"`, `"kafka": "ok"` dựa trên kết nối TiDB và Binance HTTP.
  7. **Ba nhóm bảng cô lập trên TiDB Cloud:** cụm `dbt` (`raw_crypto_trades` → `gold_market_aggregates`), cụm sync từ ClickHouse (`ch_batch_agg`, `ch_speed_agg` trong `scripts/sync_tidb_cloud.py:293`), và cụm Render (`cloud_batch_agg`, `cloud_speed_agg`) **không đọc chéo lẫn nhau**.

#### D. `dbt_project/` tách rời hoàn toàn khỏi runtime & Cụm Spark 10.75 GiB RAM chạy không tải
* **Vị trí:** `docker-compose.yml:4, 132-227, 245, 316, 476-510`, `dbt_project/`.
* **Thực trạng:**
  * `dbt_project` không được `dagster_project`, `spark_batch_jobs.py` hay bất kỳ container nào gọi; trên target `dev` nó ghi vào Hive `default`, không ghi vào Iceberg hay ClickHouse.
  * `docker-compose.yml:4` ghi ngân sách RAM `~7.5-8.5 GB`, nhưng tổng `mem_limit` của 13 dịch vụ có giới hạn lên tới **`22,220 MB` (`~21.7 GiB` / `22,364 MiB` nếu tính `1g=1024m`)**.
  * `spark-master` (`768m`), `spark-worker` (`4g`) và `spark-thrift` (`6g`) chiếm **10.75 GiB**, nhưng `speed-layer` (`L245`), `batch-pipeline` (`L316`) và `spark-thrift` (`L193`) đều chạy `--master local[2]` / `local[*]`, không dùng cụm Spark.
  * **Thiếu container Ingestion:** Không có dịch vụ nào trong `docker-compose.yml` chạy `BinanceWebSocketProducer`. Khi chạy `docker compose up -d`, Kafka trống dữ liệu trong khi `dagster` (không được truyền `BATCH_FROM_KAFKA=true` ở `L488-495`) cứ mỗi 15 phút lại nạp lại tập tĩnh `datasets/mock/aggtrades` vào Bronze Iceberg.

#### E. Nghẽn cổ chai `collect()`, Redis Cache ghi thừa 99% & Nhân bản DDL 4 nơi
* `ClickHouseSpeedWriter.write_batch_from_spark()` (`src/speed_layer/clickhouse_writer.py:172`) gọi `batch_df.collect()` kéo toàn bộ kết quả về driver Python đơn luồng.
* `RedisSpeedWriter` (`src/speed_layer/redis_writer.py:97-100, 139-153`) ghi các khóa từng phút `speed:candle:{SYMBOL}:{epoch_ms}` nhưng toàn bộ Serving Layer không bao giờ đọc chúng (`QueryMerger` chỉ đọc ClickHouse; chỉ `GET /api/speed/latest` đọc `{prefix}:{SYMBOL}:latest`).
* DDL ClickHouse bị lặp ở 4 nơi: `configs/clickhouse/init.sql`, `src/speed_layer/clickhouse_writer.py:34-55`, `src/batch_layer/clickhouse_sync.py:29-108`, và `src/data_quality/quarantine.py:50-66` (trong khi `QuarantineManager` bị bỏ qua hoàn toàn ở runtime).

---

### 1.2. Lỗ hổng logic, Race condition, Dữ liệu & Bảo mật (kèm file & dòng code)

#### Nhóm 1 — Ingestion & Fault Injection (`src/ingestion/`)
1. **Vòng lặp reconnect 0 giây vô hiệu hóa Exponential Backoff (`src/ingestion/binance_ws.py:218-243`):** `WebSocketApp.run_forever()` (`L229`) bắt lỗi kết nối nội bộ và trả về `bool` thay vì ném exception. Do đó `retry_count = 0` (`L230`) luôn chạy ngay sau khi ngắt mạng và khối `except Exception` (`L239-243`) chứa `time.sleep(min(2 ** retry_count, 60))` **không bao giờ được thực thi**, khiến client spam kết nối lại Binance liên tục không nghỉ.
2. **Xung đột đa luồng & bỏ sót executor khi tắt (`src/ingestion/binance_ws.py:44, 117-118, 194, 231-246`, `kafka_producer.py:41-44`):**
   * `_backfill_executor` (`max_workers=2`) gọi `self.producer.send_trade()` song song với luồng chính, bỏ qua `fault_injector`, không tăng `total_events_published`, và không gọi `_backfill_executor.shutdown()` khi `KeyboardInterrupt` (có thể gửi sau `flush()`).
   * `ResilientKafkaProducer._on_send_error` (`kafka_producer.py:42`) tăng `self.async_send_failures` từ background thread không có lock.
   * Giới hạn `0 < gap_len <= 500` (`binance_ws.py:117`) khiến mọi lần đứt mạng quá vài giây trên cặp thanh khoản cao (> 500 aggTrades) bị bỏ qua hoàn toàn bởi auto-backfill.
3. **Kiểm tra tiền phân tích thiếu trường & lỗi `None` (`binance_ws.py:90-99`, `models.py:84-87`):**
   * `binance_ws.py:90` chỉ kiểm tra thiếu `"s"` hoặc `"p"`, nhưng log ghi `"Missing required trade fields (s, p, q, T)"`. Bản tin thiếu `"q"`, `"T"`, `"a"` lọt thẳng vào `crypto_trades_raw` dưới dạng giá trị canh gác.
   * `TradeEvent.from_binance_raw()` (`models.py:84-87`) gọi `float(tick.get("p", 0.0))` sẽ văng `TypeError` nếu khóa `"p"` có mặt nhưng giá trị là `None`, trái với docstring không bao giờ raise khi thiếu dữ liệu.
4. **Rò rỉ bộ nhớ & đảo ngược bản ghi thắng khi trùng lặp (`src/ingestion/fault_injector.py:52-154`):**
   * `pending_out_of_order` (`L52, 126`) chỉ xả `pop(0)` với xác suất `0.3` ở nhánh bình thường; khi `out_of_order_rate >= 0.25` (hoặc `1.0`), hàng đợi tăng vô hạn trong RAM. Không có kiểm tra tổng tỷ lệ lỗi `<= 1.0`, và nhánh `schema_invalid` (`L79-93`) xóa thay thế bản ghi sạch thay vì phát song song.
   * `dup_event` (`L142`) được gán `ingestion_time = now + randint(10, 500)` lớn hơn bản gốc, khiến `clean_and_deduplicate()` (`dq_checks.py:151`) giữ lại bản tiêm lỗi (`is_injected=True`) và vứt bỏ bản sạch gốc.

#### Nhóm 2 — Speed Layer & Data Quality (`src/speed_layer/`, `src/data_quality/`)
1. **`NaN` và `+Infinity` vượt qua bộ lọc Spark Streaming (`src/speed_layer/window_aggregator.py:135-146`):** Bộ lọc chỉ viết `F.col("price").isNotNull() & (F.col("price") > 0)`. Theo chuẩn IEEE-754 của Spark SQL, `Double.NaN > 0.0` và `+Infinity > 0.0` đều trả về **`true`**. Một bản ghi `NaN`/`Infinity` làm hỏng toàn bộ nến 1 phút trong `speed_agg` và làm sập JSON serializer của FastAPI.
2. **Thiếu `spark.sql.session.timeZone=UTC` (`spark_streaming.py:224`, `iceberg_utils.py:128`, `redis_writer.py:89`):** Khi chạy trên host khác UTC (như Windows `UTC+7`), `batch_df.collect()` trả `datetime` naive theo giờ địa phương, rồi `RedisSpeedWriter._to_datetime()` gọi `.replace(tzinfo=timezone.utc)`, làm sai lệch toàn bộ timestamp và key Redis đi `+7 giờ`.
3. **Làm tròn cứng `round(..., 4)` xóa sổ các đồng coin giá thấp & gây lệch `is_spike` (`window_aggregator.py:169-188`, `spark_batch_jobs.py:311-319`, `tidb_cloud_backend.py:244-250`):** `fetch_top_symbols()` thường chọn các đồng Top-10 theo volume như `PEPEUSDT`, `SHIBUSDT`, `BONKUSDT` (giá ~`\$0.00001`). Làm tròn 4 chữ số thập phân biến giá OHLC và VWAP thành **`0.0`**. Ngoài ra Speed tính `is_spike` **trước** khi làm tròn còn Batch tính **sau** khi làm tròn.
4. **Lệch quy tắc khử trùng Speed vs Batch (`window_aggregator.py:153` vs `dq_checks.py:151`):** Speed (`dropDuplicatesWithinWatermark`) giữ bản ghi **đến trước**; Batch (`clean_and_deduplicate` và `SilverTradeStore`) giữ bản ghi có **`ingestion_time` lớn nhất**.
5. **Tính sai FN/Recall trong `DQMetricsCollector.evaluate_fault_injection()` (`src/data_quality/dq_metrics.py:137-172`):** Đếm mọi `is_injected=True` nằm trong `clean_records` là False Negative (`L141`) dù đó là `late_data`/`out_of_order` hợp lệ về giá trị hoặc `duplicate` thắng tie-break, và gán cứng `duplicates_removed=0` (`L161`).
6. **Hardcode database `lakehouse` bỏ qua `CLICKHOUSE_DATABASE`:** Xảy ra trên cả `ClickHouseSpeedWriter` (`clickhouse_writer.py:34, 37, 72, 156`), `ClickHouseBatchSync` (`clickhouse_sync.py:29-108, 123, 195, 262, 290, 328, 395`), `WatermarkReader` (`watermark_reader.py:77`), `ClickHouseQueryClient.__init__` (`clickhouse_client.py:45, 53`), và `QuarantineManager` (`quarantine.py:51`).
7. **Thư mục giả `%TEMP%\hadoop_fake` trên Windows (`spark_streaming.py:82-84`):** Vẫn crash tại `Shell.getWinUtilsPath()` khi Spark Streaming ghi checkpoint trên Windows host.

#### Nhóm 3 — Batch Layer, Dagster, dbt, Cloud Sync & Docker (`src/batch_layer/`, `dagster_project/`, `dbt_project/`, `scripts/sync_tidb_cloud.py`, `docker-compose.yml`)
1. **Crash `write_bronze_to_iceberg()` trên dữ liệu thô lỗi hoặc CSV (`spark_batch_jobs.py:493-506, 668`):** Truyền thẳng `raw_records` (trước DQ) vào `spark.createDataFrame(records, schema=schema)` có `LongType(nullable=False)`, `DoubleType(nullable=False)`. Dữ liệu lỗi kiểu chuỗi, `None`, hoặc đọc từ `csv.DictReader` (`str`) làm sập bước ghi Bronze trước khi DQ kịp chạy.
2. **Poison-pill làm treo vĩnh viễn Batch Kafka Consumer (`spark_batch_jobs.py:196, 253-255`):** `json.loads` nằm trong `value_deserializer` của `KafkaConsumer`; một tin nhắn không hợp lệ khiến `poll()` văng lỗi và không bao giờ nhích được offset.
3. **Nguy cơ mất dữ liệu âm thầm khi commit offset Kafka (`spark_batch_jobs.py:688-711`, `dagster_project/repository.py:188-206, 250, 282-283`):**
   * `insert_batch_aggregates` trả về `0` nếu mất kết nối ClickHouse lúc bắt đầu, nhưng nếu ClickHouse hồi lại đúng lúc dòng `698` kiểm tra `persisted = sync.get_client() is not None`, offset Kafka vẫn bị commit dù `batch_agg` chưa ghi được dòng nào.
   * Trong Dagster, `clickhouse_quarantine_sync` nằm nhánh song song với `system_watermark_sync`, nên watermark và offset vẫn commit kể cả khi ghi `dq_quarantine` thất bại.
4. **Xung đột ghi file đồng thời:** `SilverTradeStore` (`silver_store.py:126-128`) và `batch_kafka_offsets.json` (`spark_batch_jobs.py:118-123`) không có file lock giữa các tiến trình (`dagster`, `batch-pipeline`, `auto_pipeline_daemon`).
5. **4 lỗi nặng trong `scripts/sync_tidb_cloud.py`:**
   * `L349` truy vấn `SELECT * FROM lakehouse.quarantine_trades` — **bảng này không tồn tại** (bảng thật là `lakehouse.dq_quarantine` với cột `dq_error` kiểu `String`), rồi `L383` nuốt sạch exception bằng `except Exception: pass`.
   * `L203-236` quét đồng thời `datasets/raw`, `processed/silver_store`, `mock` (bao gồm cả file nến 1m `*_klines_1m.csv` có cột `trade_id, price, quantity`), `sample` và `minio_iceberg`, đổ chung vào bảng `raw_crypto_trades` không có `PRIMARY KEY`/`UNIQUE` — làm nhân bội khối lượng giao dịch trước khi chạy `dbt`.
   * `L295` truy vấn `batch_agg`/`speed_agg` thiếu `FINAL`; `L262-269` bỏ qua auth ClickHouse; `L330-331` cắt bỏ mili-giây `[:19]` khi chèn vào `DATETIME(3)`; không hề đồng bộ `system_watermark` như docstring `L11` cam kết.
6. **Lỗi SQL trong `dbt_project/models/silver/silver_cleaned_trades.sql:58-64`:** Đặt bộ lọc `is_incremental()` sau CTE chứa `row_number() over (partition by symbol, trade_id)` nên Spark vẫn quét toàn bộ lịch sử bảng Bronze mỗi lần chạy và làm mất giao dịch trễ qua ranh giới 00:00 UTC.
7. **Lỗi cấu hình & phụ thuộc trong `docker-compose.yml` và `Dockerfile.*`:**
   * `dagster` (`L476-510`): Khai báo `SPARK_MASTER_URL=spark://spark-master:7077` nhưng `depends_on` thiếu `spark-master`, `spark-worker`, `minio-setup`, `iceberg-rest`; chạy cả webserver + daemon + gRPC + Spark Driver JVM trong `mem_limit: 1g` rất dễ OOM (`exit 137`); định nghĩa song song `@repository` và `defs = Definitions(...)` trong `repository.py:423-437`.
   * `batch-pipeline` (`L343-350`): Thiếu `minio-setup: condition: service_completed_successfully`, có thể đua điều kiện `NoSuchBucket` với `s3://warehouse`.
   * `spark-thrift` (`L192-220`): Thiếu `--conf spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions`, không có healthcheck và dùng `tail -f /dev/null` che giấu trạng thái chết của ThriftServer; `Dockerfile.spark-thrift:17` gọi `apt-get install` không có `apt-get update`.
   * Lệch phiên bản & cache: Spark base `3.5.9`, `spark_streaming.py:236` tải gói Kafka `3.5.1` lúc runtime nhưng `speed-layer` không mount volume `spark-ivy-cache` nên tải lại JAR mỗi lần tạo lại container; `Dockerfile.serving` thiếu `pymysql` và `certifi` (và chạy `uvicorn --reload` với `USER root` ở các container Spark).

#### Nhóm 4 — Serving Layer, Config, Alerting & Giao diện (`src/serving_layer/`, `src/utils/`, `web/`, `dashboard/`)
1. **Block Event Loop & Rò rỉ kết nối trong `api_routes.py`:**
   * Toàn bộ các endpoint (`L148-352`) dùng `async def` nhưng thực thi I/O đồng bộ (`clickhouse_connect`, `redis`, `pymysql`, `socket`, `urllib.request` timeout tới `18s` ở `tidb_cloud_backend.py:154-162`), làm nghẽn toàn bộ request đồng thời trên event loop đơn của Uvicorn.
   * `/api/speed/latest` (`L198-219`) khởi tạo `redis.Redis()` mới cho mỗi request mà không dùng pool dùng chung hay gọi `.close()`.
2. **Race Condition đa luồng trong các client Serving:**
   * `WatermarkReader` (`watermark_reader.py:40-88`) dùng chung `self._client` không có `threading.Lock`; `ClickHouseQueryClient.get_client()` (`clickhouse_client.py:80-103`) khởi tạo lazy ngoài `_query_lock`.
   * `TiDBCloudServingBackend` (`tidb_cloud_backend.py`): `query_candles()` (`L425-429`) và `get_latest_speed_candle()` (`L437-446`) duyệt `self._batch_mem`/`self._speed_mem` **ngoài `self._lock`** trong khi `_sync_symbol` xóa phần tử cũ (`del m[ts]`), gây `RuntimeError: dictionary changed size during iteration`; `_load_fallback_from_tidb()` ghi vào dict ngoài lock; `_sync_symbol()` kiểm tra TTL và gọi HTTP ngoài lock gây thundering herd; `AlertManager.check_volume_drift()` đọc/ghi `self._drift_streak` không có lock.
3. **Lỗi logic `reconciliation_delta` Case 3, bão cảnh báo & cảnh báo chết:**
   * `query_merger.py:206-211`: Khi Case 3 không có phút chung ở biên (`common_windows` rỗng), nhánh `else` lấy `abs(boundary_speed[-1]["vwap"] - raw_batch[-1]["vwap"])` của **hai phút khác nhau**, biến dao động giá thị trường thành sai số đối soát.
   * `query_merger.py:217, 277`: Mọi lượt gọi `GET /api/reconciliation` chạy lại `check_volume_drift()` trên cả 60 nến cũ không khử trùng lặp `(symbol, window_start)` (F5 vài lần đẩy `streak=3` thành `CRITICAL` giả và đẩy trôi ring buffer 200 phần tử của `AlertManager`); `alert_id` theo mili-giây (`alerting.py:97`) trùng ID khi nhiều nến spike trong `< 1ms`.
   * Cảnh báo `SEQUENCE_GAP` trong `api_routes.py:323-329` không bao giờ kích hoạt vì `spark_batch_jobs.py:614-615` gán cứng `sequence_gap_count: 0, sequence_gap_rate: 0.0` (chỉ số từ `binance_ws.py` không được truyền xuống bảng audit).
4. **Cấu hình đóng băng lúc import (`src/utils/config.py:70-159`):** Toàn bộ `@dataclass` đánh giá `os.getenv()` ngay tại thời điểm định nghĩa class thay vì dùng `field(default_factory=...)`, nên `get_*_config()` bỏ qua mọi thay đổi biến môi trường sau khi import.
5. **Lỗ hổng bảo mật & lỗi hiển thị trên Web Vercel (`web/`) + API (`api_routes.py`):**
   * `api_routes.py:41-47` cấu hình `allow_origins=["*"]` đi kèm `allow_credentials=True`.
   * **Persistent DOM XSS:** `web/app.js:28-32` đọc query param `?api=...` và lưu vĩnh viễn vào `localStorage` (`lh_serving_api_url`), sau đó `L884-895`, `L1140-1149`, `L1288-1295` chèn thẳng `r.symbol`, `r.trade_id`, `r.reason`, `a.message` vào `.innerHTML` không escape.
   * **Lệch trường Data Quality:** ClickHouse trả về `dq_error` (`price_non_positive`, ...), nhưng `web/app.js:1129, 1140, 1158` chỉ đọc `r.reason || r.error_reason` và `web/index.html:486-490` lọc theo `INVALID_PRICE`, làm hỏng hiển thị và bộ lọc khi nối backend thật; còn `tidb_cloud_backend.py:498-506` lại dùng key `reason` thay vì `dq_error`.
   * `web/app.js:1241-1244` giả định TiDB Serverless `"ok"` dựa theo `STATE.isLive` khi đang nối local.
6. **Lỗi lọc dữ liệu & path cá nhân trên Streamlit (`dashboard/components/benchmark_charts.py`, `dq_panel.py`):**
   * `_latest_latency_run()` (`benchmark_charts.py:92-101`) lấy `latest_run = df["run_id"].iloc[-1]` (`= 30`) rồi lọc `df[df["run_id"] == 30]`. Vì `run_id` trong `bench_latency.csv` là số thứ tự lặp `1..30`, code này **vứt bỏ 29/30 mẫu của đợt mới nhất và trộn lẫn vòng lặp thứ 30 của mọi đợt từ tháng 9 đến tháng 11**.
   * `L178, 397` dùng `.groupby("symbol").last()` trộn `BNBUSDT/SOLUSDT/XRPUSDT` (tháng 9) với `BTCUSDT/ETHUSDT` (11/11) thành một đợt 5 coin giả tạo; `L33` hardcode đường dẫn `"c:/StudyZone/PODE/data-lakehouse-lambda-architecture/results"`.
   * `dq_panel.py:92-128` truy vấn thẳng ClickHouse `localhost:8123` thay vì gọi `{api_base_url}/api/dq/quarantine`.

---

### 1.3. Tổng hợp mã chết, module thừa, biến/tham số/config không dùng tới

| Nhóm thành phần | Vị trí cụ thể | Tình trạng thực tế |
| :--- | :--- | :--- |
| **Thư mục mồ côi ở gốc** | `ingestion/producer_batch.py`, `ingestion/producer_stream.py`, `ingestion/connect/binance-rest-source.json`, `ingestion/.venv/` (2,109 file) | Code cũ, phát key Binance thô (`s,t,p,q`) sai schema `TradeEvent`, dùng cổng `9092` và `@trade`, không có Kafka Connect trong Compose. |
| **Module chết trong `src/`** | `src/ingestion/historical_backfill.py` | **0 nơi gọi** trên toàn repo (chỉ re-export trong `__init__.py`). |
| | `src/data_quality/quarantine.py` (`QuarantineManager`, `save_to_clickhouse`, `save_to_json`) | Không nằm trên đường chạy chính (`ClickHouseBatchSync` tự viết lại logic). |
| | `src/data_quality/dq_metrics.py` (`DQMetricsCollector`) | Không nằm trên runtime (chỉ dùng trong unit test và `bench_fault.py`). |
| **Hàm, hằng số & cờ CLI chết** | `src/batch_layer/iceberg_utils.py` (`SILVER_NAMESPACE`, `GOLD_NAMESPACE`, `create_all_namespaces`, `read_bronze`, `get_snapshot_history`, `get_partition_stats`, `get_table_row_count`, `load_csv_to_dataframe`) | **0 nơi gọi** trên toàn repo (kể cả test và benchmark). |
| | `src/batch_layer/compaction.py:52` (`SNAPSHOT_RETENTION_MS`) | **0 tham chiếu**. |
| | `src/batch_layer/spark_batch_jobs.py:772` (`--mode [full\|sample]`) | `args.mode` không bao giờ được đọc. |
| | `src/utils/config.py` (`MinIOConfig`, `get_minio_config()`, `get_binance_config()`, `KafkaConfig.external_servers`) | **0 nơi gọi** trên toàn repo. |
| | `src/ingestion/models.py:52` (`TradeEvent.from_dict`), `DLQEvent.to_json` | **0 nơi gọi** (kể cả trong tests). |
| | `src/speed_layer/clickhouse_writer.py:184-187` (`if "window" in r_dict:`) | Nhánh chết (cột `window` đã bị drop trước đó). |
| | `src/speed_layer/redis_writer.py:140` (`latest_key` trong loop) & các key per-window `make_key()` | Biến trong vòng lặp bị ghi đè ở dòng 152; key theo từng phút không ai đọc. |
| | `src/utils/alerting.py:44` (`DEFAULT_LAG_THRESHOLD_SECONDS`) | Alias không nơi nào import. |
| **Biến cục bộ & import thừa** | `benchmark_charts.py:195` (`warn`, `ok`), `system_status.py:159` (`dep_map`), `run_chaos_smoke_tests.py:148,219,223` (`late_trades`, `pre_vol_drift`, `rejected_records`, `report`), `dq_metrics.py:142` (`tn`), `alerting.py:134` (`resp`), `e2e_stream_test.py:319,348,435` + ~30 import thừa tại 24 tệp `.py` | Gán giá trị hoặc import nhưng không sử dụng. |
| **File cấu hình, bucket & env chết** | `configs/iceberg/tables.yaml`, `configs/spark/spark-defaults.conf`, `configs/dagster/workspace.yaml` | Không một service hay script nào nạp. |
| | MinIO buckets `s3://bronze`, `s3://silver`, `s3://gold` & `.env.example` (`MINIO_BUCKET_*`, `ICEBERG_CATALOG_URI`, `ICEBERG_WAREHOUSE`, `SERVING_API_HOST/PORT`) | Tạo/khai báo nhưng không dùng (Iceberg chỉ dùng `s3://warehouse/`). |
| | `docker-compose.yml:463` (`REDIS_HOST` truyền cho `streamlit`) | `dashboard/` không import hay dùng `redis`. |
| **Thư viện cài thừa** | `requirements.txt`: `confluent-kafka`, `pyiceberg`; `requirements-render.txt`: `requests`; `Dockerfile.dashboard`: `redis` | **0 nơi import** tương ứng. |
| **Script chồng chéo / script mồi** | 7 script stream, 5 script seed, 4 script check, 4 script E2E; nổi bật: `scripts/start_speed_layer_stream.py` | `start_speed_layer_stream.py` chạy `format("rate")` giá `sin()` giả in ra console để giữ `:4040` sáng (không đụng Kafka/ClickHouse/Redis). `reset_demo_state.py:115-135` xóa nhầm folder local thay vì Docker volume `speed-checkpoints`. `verify_services.ps1:41-43` quên kiểm tra `$svc.expected`. `generate_mock_data.py:18` quảng cáo cờ `--no-faults` không tồn tại. |

---

## PHẦN 2: ĐỐI CHIẾU TIỂU LUẬN (`Tieu_luan_hoan_chinh_rut_gon.docx`) & TÀI LIỆU VỚI CODEBASE MỚI

Bản tiểu luận [Tieu_luan_hoan_chinh_rut_gon.docx](file:///c:/StudyZone/PODE/data-lakehouse-lambda-architecture/thesis_workspace/Tieu_luan_hoan_chinh_rut_gon.docx) có ưu điểm lớn ở Chương 4 & 5: đã phản ánh thẳng thắn các giới hạn thực nghiệm tại mốc `16/11/2026` (Q3 chưa đo Case 3, BM2 & Chaos mô phỏng Speed Layer, BM3 hiệu chỉnh về `1.51x`, lõi Batch viết bằng Python thuần). Tuy nhiên, khi đối chiếu với **codebase mới hiện tại**, **chi tiết thực thi** và **quy chuẩn trình bày**, vẫn tồn tại nhiều điểm lệch sau:

### 2.1. Nội dung trong `Tieu_luan_hoan_chinh_rut_gon.docx` đã lỗi thời so với codebase mới

1. **Mục 3.5.1, Bảng 3.3 (trang 58) & Bảng 5.1 (trang 84) — Số endpoint FastAPI & chế độ Cloud:**
   * Tiểu luận ghi FastAPI có **8 điểm cuối** và chỉ có Streamlit đọc `lakehouse.dq_quarantine` trực tiếp.
   * Codebase hiện tại (`src/serving_layer/api_routes.py:50-63, 339-352`) đã có **9 điểm cuối** (bổ sung `GET /api/dq/quarantine`), bổ sung trường `"mode": "tidb_cloud" | "local_lakehouse"` trong `/health` & `/api/system/status`, và rẽ nhánh sang `TiDBCloudServingBackend` khi `CLOUD_SERVING_MODE=tidb` hoặc `RENDER=true`.
2. **Mục 3.5.4 (trang 65) — Số quy tắc cảnh báo của `AlertManager`:**
   * Tiểu luận mô tả **4 quy tắc** (`STREAMING_LAG`, `PRICE_SPIKE`, `VOLUME_DRIFT`, `QUARANTINE_SPIKE`).
   * Code hiện tại (`api_routes.py:310-329`, `clickhouse_client.py:255-287`) đã thêm quy tắc thứ **5** là `SEQUENCE_GAP` (`check_sequence_gap`), dù thực tế bị chết vì `spark_batch_jobs.py:614` gán cứng `sequence_gap_count = 0`.
3. **Mục 3.4.5.c (trang 56) & Phụ lục Bảng PL.1 (trang 92) — Phạm vi `dbt_project/`:**
   * Tiểu luận ghi `dbt_project/` chỉ chạy trên Spark Thrift Server qua `scripts/verify_dbt.py`.
   * Code hiện tại (`dbt_project/profiles.yml:15-23`, 3 file SQL model, `scripts/sync_tidb_cloud.py`) đã rẽ nhánh Jinja hỗ trợ thêm **TiDB Cloud Serverless (`target: tidb`)**.
4. **Phụ lục Bảng PL.1 (trang 92) — Chưa cập nhật nhóm tệp Web/Cloud mới:**
   * Các thành phần mới (`web/`, `render.yaml`, `requirements-render.txt`, `src/serving_layer/tidb_cloud_backend.py`, `scripts/sync_tidb_cloud.py`) chưa có trong Phụ lục. *(Lưu ý thẳng: không nên mô tả `tidb_cloud_backend.py` như một triển khai Lambda thật trong nội dung học thuật vì module này mô phỏng Speed/Batch từ 1 nguồn REST kline bằng nhiễu MD5).*
5. **Mục 5.1.1 (trang 84) — Số lượng unit test:**
   * Tiểu luận ghi `python scripts/run_tests.py` có **89** ca kiểm thử đơn vị trong 7 nhóm; thực tế hiện tại trong `tests/` là **90** ca đơn vị (`+ 18` ca tích hợp = `108`).

### 2.2. Những điểm chính `Tieu_luan_hoan_chinh_rut_gon.docx` mô tả chưa đúng với hành vi code hoặc sai quy chuẩn

1. **Danh mục Tài liệu tham khảo (trang 90–91) sai quy chuẩn HCMUTE:** Theo `SKILL.md` (Quy chuẩn Khoa CNTT - HCMUTE), Tài liệu tham khảo bắt buộc **sắp xếp theo thứ tự bảng chữ cái A–Z** rồi mới đánh số `[1]..[23]`. Trong `.docx` (`P0709`–`P0731`), 23 tài liệu đang sắp theo **thứ tự xuất hiện** (`[1] Binance`, `[2] T. Akidau`, `[3] N. Marz`, ..., `[18] D. J. Abadi`, `[23] A. Basiri`).
2. **Mục 3.2.1.a (trang 42):** Khẳng định `BinanceWebSocketProducer` chờ theo hàm mũ $2^n$ giây khi mất kết nối WebSocket — thực tế `run_forever()` không ném exception nên hàm mũ không bao giờ chạy (`binance_ws.py:229-243`).
3. **Bảng 2.1 (trang 23) & Mục 3.4.1 (trang 50):** Khẳng định bảng Bronze Iceberg ghi nhận toàn bộ bản ghi thô kể cả bản ghi lỗi — thực tế `write_bronze_to_iceberg()` (`spark_batch_jobs.py:493-506`) áp schema `nullable=False` (`LongType`, `DoubleType`), sẽ văng lỗi ngay nếu gặp bản ghi thô sai kiểu, thiếu trường hoặc đọc từ CSV.
4. **Mục 3.4.5.b (trang 56):** Ghi `insert_quarantine_records()` trả về `0` thay vì ném lỗi khi mất kết nối — thực tế `clickhouse_sync.py:261` gọi `client.insert(...)` không bọc `try...except` nếu kết nối ngắt giữa chừng.
5. **Mục 3.3.1.b (trang 47):** Chưa phát hiện việc bộ lọc Spark Streaming cho lọt `NaN` và `+Infinity` qua điều kiện `price > 0` (`window_aggregator.py:140-143`).

### 2.3. Mâu thuẫn nghiêm trọng ở tài liệu vệ tinh, Slide & Web Demo

| Hạng mục / Số liệu | Thực tế mã nguồn & CSV logs | `web/data/benchmarks.js` | Streamlit `benchmark_charts.py` | Tài liệu & Slide (`README.md`, `SHORT_REPORT.md`, `slides.html`, `report.html`) |
| :--- | :--- | :--- | :--- | :--- |
| **Số lượng Unit Test** | **90 unit** (7 file) + 18 integration = **108** | `89/89 đạt (7 nhóm)` (`L14`) | N/A | `SHORT_REPORT.md`: `38/38` & `51`; `huong_dan_bao_ve_va_tai_lap.md`: `67/67`; `report.html`: **`81` (cộng dồn trùng 4 lần `test_ingestion.py` + bịa tên test không tồn tại)** |
| **Số lượng Benchmark** | 4 kịch bản + 1 chaos script | 4 benchmark + 4 chaos | 3 tab + mục Fault | `README.md`, `AGENTS.md`: **3 benchmark**; `run_all_benchmarks.py`: tiêu đề ghi **4**, help CLI ghi **3**; `bench_fault.py:4`: tự gọi là **Benchmark 3** |
| **BM1 Hybrid Latency** | Q3 thực chất chạy **Case 2** (`speed_agg`); CSV `Q3_hybrid` P50: `63.595ms` (BTC) / `58.937ms` (ETH) | Vẫn ghi Q3 *"cắt qua mốc chốt sổ"* & *"hợp nhất hai luồng"* (`L38, L50`); số liệu lấy từ bảng tổng hợp đợt 11/11 | Lọc `run_id == 30` trộn dữ liệu nhiều tháng (`L92-101`) | `summary.md` & `huong_dan_bao_ve_va_tai_lap.md`: **`49.3–50.7 ms`**; `smallfile.md`: `62.84 ms` |
| **BM2 Reconciliation** | **Không seed giả:** MAPE = `4.89%–7.71%`, Coverage `54.76%`. **Có `force_seed`:** nhiễu Gaussian `0.0937% / 0.1020%` | `post_batch_error: 0.0` (so sánh vòng tròn Batch với Batch) | Trộn 3 coin tháng 9 + 2 coin tháng 11 (`L178`) | `summary.md` & `huong_dan_bao_ve_va_tai_lap.md`: **`60/60 candles, MAE=77.58`**; `SHORT_REPORT.md` & slides không nói đây là nhiễu nhân tạo |
| **BM3 Compaction** | `118 -> 10` file; `8740.5 ms` cold-start; warm median `1.51x`; **CSV không có cột MB**; 260/312 dòng là `simulation` | **Sửa tay làm mượt** mảng 20 điểm `series_before`/`series_after` (xóa đỉnh `2725ms` lần 13); tự ghi `114.37 -> 105.97 MB`; **`sla_met: true`** | Chấm `1.51x < 2.0x` → **`"Không đạt"`** (`L198, 232`) | `summary.md` & `huong_dan_bao_ve_va_tai_lap.md`: **`20 -> 11 file, median 2.10x`**; `plot_benchmarks.py:281` còn giữ fallback `93 -> 8 file, 3.90x` |
| **BM4 Fault Gate** | Pure in-memory Python; **lỗi công thức `Accuracy=0.9365` khi `FP=0, FN=0`** | `Accuracy 0.9365`, `F1 1.0`, `374,895 rps` | N/A | `SHORT_REPORT.md:150-162` trích mã đợt **`bm_fault_20261027_072049` không tồn tại** (`9,000 rows`) |
| **Công nghệ & File ma** | Không có Debezium, Metabase, `5m/1h` candle, hay `TTL purge` trên `speed_agg` | Hiển thị giao diện như một hệ thống Cloud Lakehouse live | Đọc ClickHouse + CSV local | `README.md`/`AGENTS.md` nhắc `Debezium CDC`, `Metabase`, `batch_loader.py`, `config_loader.py`, `logging_utils.py`, `setup_infra.py`, `test_serving_layer.py`; `proposal/slides.html` & `docs/presentation/slides.html` ghi sai topic `crypto.trades`, bịa `TTL purge`, cửa sổ `5m`, gãy ảnh logo bìa `assets/logo_hcmute.png`, xung đột niên khóa `2025-2026` vs `2026-2027` |

---

## PHẦN 3: PHÂN TÍCH THỰC NGHIỆM, MỨC ĐỘ HOÀN THÀNH (%) & ĐỀ XUẤT CẢI THIỆN

### 3.1. Giải phẫu giá trị khoa học thực tế của 4 Benchmark & Chaos Tests
1. **Benchmark 1 (`bench_latency.py`):** Tham số `--watermark-offset-hours` kiểu `int` (`default=24`) khiến `Q3_hybrid` (`[now-30m, now]`) luôn nằm trọn sau `W` và **100% chạy vào Case 2 (`speed_only`)** — chưa từng đo chi phí thật của Case 3 Hybrid (vốn cần 4 lượt truy vấn ClickHouse tuần tự). Ngoài ra benchmark bỏ qua FastAPI, bỏ qua truy vấn `system_watermark`, chạy không có warm-up, và dùng công thức percentile lệch chỉ số (`idx = int(30 * 0.99) - 1 = 28`, bỏ sót giá trị max thứ 30).
2. **Benchmark 2 (`bench_reprocess.py`):** Mặc định bật `--force-seed=True`, dùng `seed_speed_view.py` lấy `batch_agg` nhân nhiễu chuẩn $\mathcal{N}(0.0002, 0.0012^2)$ ghi đè lên `speed_agg` rồi đo lại chính nhiễu đó (`MAPE = 0.0937%`, khớp lý thuyết `0.0971%`). Trong các lần chạy thật không seed trước đó (`results/logs/bench_reprocess_summary.csv:11-16`), sai số thật giữa `speed_agg` và `batch_agg` lên tới **`4.89% – 7.71%`** và độ bao phủ chỉ đạt **`54.76%`**.
3. **Benchmark 3 (`bench_compaction.py`):** Thực thi trên bảng Iceberg thật (`mode=real`), nhưng lần đọc 1 chưa warm-up (`8,740.5 ms`) thổi phồng speedup trung bình (`1.81x`) và độ ổn định (`28x`), trong khi tốc độ ấm thực tế là **`1.51x`** (dưới ngưỡng SLA `2.0x` mà chính dashboard Streamlit đặt ra), dữ liệu quá nhỏ (~1,664 dòng thêm vào từ `prepare_small_files.py`), và Spark bị tắt codegen/vectorized reader.
4. **Benchmark 4 (`bench_fault.py`) & Chaos Tests (`run_chaos_smoke_tests.py`):** Chạy 100% trên list/dict Python trong RAM (không qua Kafka, Spark hay ClickHouse thật). `bench_fault.py` chia `(tp + tn)` cho `total_records` (gồm cả `duplicates_removed`) tạo nghịch lý `Precision=Recall=F1=1.0` nhưng `Accuracy=0.9365`. Các kịch bản `TC1`–`TC4` mô phỏng bằng cắt ghép list (`TC2` tạo `late_trades` rồi không hề dùng), đo CPU Python vài mili-giây làm `T_conv`, rồi ghi đè dữ liệu giả vào bảng `reconciliation_audit_metrics`.

### 3.2. Đánh giá thẳng thắn: Đề tài đã giải quyết được bao nhiêu phần trăm?

Tính trên **giá trị kỹ thuật và khoa học thực chất** (loại bỏ các phần mô phỏng/vỏ bọc UI), đề tài hiện giải quyết được khoảng **55% – 60%** mục tiêu đặt ra:

| Trụ cột của đề tài | Tỷ lệ giải quyết thực chất | Đánh giá thẳng thắn |
| :--- | :---: | :--- |
| **1. Serving Layer & Auto-Correcting Query Merger** | **85%** | Điểm sáng nhất dự án: định tuyến 3 trường hợp nửa mở chống đếm trùng, watermark đơn điệu tăng, truy vấn `FINAL`. Trừ điểm vì I/O đồng bộ trong `async def`, lỗi công thức `reconciliation_delta` khác phút khi thiếu giao, và chưa đo Case 3. |
| **2. Data Quality Gate & Quarantine** | **75%** | 7 luật Python sạch sẽ, tất định, có bảng cách ly `dq_quarantine`. Trừ điểm vì Spark Speed lọt `NaN`/`+Inf`, Iceberg Bronze sập với dữ liệu thô sai kiểu, thiếu luật phát hiện giá outlier, và công thức `Accuracy` BM4 sai. |
| **3. Speed Layer (Ingestion → Kafka → Spark Streaming)** | **65%** | Chạy được Spark Streaming 5s trên Linux container ghi ClickHouse + Redis. Trừ điểm vì vòng reconnect WS 0s, thiếu container Ingestion trong Compose, `collect()` về driver, lệch TZ ở Redis trên host, và key Redis per-window bị bỏ không. |
| **4. Kiến trúc Lakehouse & Batch Layer (Bronze → Silver → Gold)** | **40%** | **Lỗ hổng kiến trúc lớn nhất:** Iceberg chỉ ghi tượng trưng ở Bronze (0 nơi đọc), Silver dùng file `.jsonl` cục bộ đọc đi đọc lại 2 lần, Gold chạy Python list trong RAM, cụm Spark 10.75 GB bỏ không, `dbt` đứng ngoài pipeline. |
| **5. Bằng chứng thực nghiệm (RQ1, RQ2, RQ3)** | **45%** | **RQ1:** chưa đo Case 3 và chưa đo độ tươi dữ liệu; **RQ2:** cả BM2 và Chaos đều giả lập tầng Speed, chưa chứng minh được 2 đường thật hội tụ; **RQ3:** có đo thật nhưng quy mô nhỏ, bị nhiễu cold-start và tắt codegen. |
| **6. Cloud Live Demo (Vercel + Render + TiDB)** | **25%** *(về kỹ thuật)* | Giao diện trực quan cho buổi demo, nhưng backend trên Render là bản mô phỏng REST + nhiễu MD5 và giả danh trạng thái Kafka/ClickHouse/Redis `"ok"`. |

---

### 3.3. Lộ trình cải thiện thực chất (Xếp theo thứ tự ưu tiên)

#### P0 — Khắc phục tính trung thực khoa học của Thực nghiệm (tác động cao nhất)
1. **Đo được Case 3 Hybrid & Data Freshness cho RQ1 (`bench_latency.py`):** Đổi `--watermark-offset-hours` sang kiểu `float` (hoặc thêm `--watermark-offset-minutes`), chạy thêm chế độ đo qua FastAPI HTTP thật và đo với `WatermarkReader` thật (không mock); bổ sung phép đo **Freshness Lag** giữa `speed_agg` (5s) và `batch_agg` (15m).
2. **Đo sai số thật giữa Spark Streaming và Batch cho RQ2 (bỏ `force_seed=True`):** Chạy `speed-layer` trên một luồng Kafka có tiêm sẵn `late_data` (> 60s) và `duplicate`, để Spark xử lý xong, rồi chạy `spark_batch_jobs.py --from-kafka` và đọc sai số thật từ `lakehouse.reconciliation_audit_metrics`.
3. **Chuẩn hóa warm-up cho BM3 (`bench_compaction.py`):** Thêm 3–5 lượt đọc warm-up trước khi bấm giờ pha `before` và bật lại Spark codegen/vectorized reader (hoặc ghi nhận rõ sự cố JVM nếu vẫn phải tắt).

#### P1 — Vá các lỗi chí mạng trên đường chạy thực tế
1. **Ingestion (`binance_ws.py`, `fault_injector.py`, `models.py`):** Thêm ngủ exponential backoff bên ngoài `run_forever()` bất kể hàm này trả `True`/`False` hay ném lỗi; khóa đa luồng cho `_backfill_executor` và gọi `shutdown()` khi thoát; kiểm tra đủ 4 khóa `(s, p, q, T)` trước khi đẩy Kafka và xử lý giá trị `None` trong `from_binance_raw()`; giới hạn kích thước `pending_out_of_order` và giữ `ingestion_time` của bản gốc lớn hơn hoặc bằng bản duplicate tiêm vào.
2. **Speed & Batch (`window_aggregator.py`, `spark_streaming.py`, `spark_batch_jobs.py`):**
   * Thêm `~F.isnan("price") & (F.abs(F.col("price")) != float("inf"))` (tương tự cho `quantity`) vào bộ lọc Spark Streaming.
   * Đặt `.config("spark.sql.session.timeZone", "UTC")` ở mọi `SparkSession`; nâng độ chính xác giá lên `8` chữ số thập phân (`round(..., 8)`) để không làm biến mất các cặp như `PEPEUSDT`/`SHIBUSDT`; thống nhất tính `is_spike` sau làm tròn ở cả hai tầng.
   * Dùng schema toàn bộ trường nullable/string hoặc chuẩn hóa an toàn khi ghi Bronze Iceberg để không crash trên dữ liệu thô sai định dạng; tách `json.loads` ra khỏi `KafkaConsumer(value_deserializer=...)` để tránh kẹt poison-pill; chỉ commit offset Kafka khi `clickhouse_rows` thực sự được ghi (kết hợp phụ thuộc tuần tự cho `clickhouse_quarantine_sync` trong Dagster).
3. **Serving & Config (`api_routes.py`, `query_merger.py`, `watermark_reader.py`, `tidb_cloud_backend.py`, `config.py`):**
   * Đổi các endpoint I/O đồng bộ trong `api_routes.py` từ `async def` sang `def` để FastAPI tự đẩy vào threadpool; dùng `ConnectionPool` dùng chung cho Redis; bổ sung `threading.Lock` cho `WatermarkReader` và bao trọn mọi truy cập `_batch_mem`/`_speed_mem` trong `TiDBCloudServingBackend`.
   * Sửa lỗi Case 3 `reconciliation_delta` khi `common_windows` rỗng (trả `None` thay vì trừ hai phút khác nhau); khử trùng lặp cảnh báo `VOLUME_DRIFT`/`STREAMING_LAG`; đổi `config.py` sang `default_factory` và bỏ hardcode tên DB `lakehouse`.
4. **Cloud Sync & UI (`sync_tidb_cloud.py`, `web/app.js`, `dashboard/components/benchmark_charts.py`):**
   * Sửa `sync_tidb_cloud.py:349` đọc đúng `lakehouse.dq_quarantine` (cột `dq_error`), loại bỏ `*_klines_1m.csv` khỏi luồng nạp trade thô và chống nạp trùng lặp vào `raw_crypto_trades`.
   * Xóa cơ chế ghi `?api=` bừa bãi vào `localStorage` và escape HTML trước khi gán `.innerHTML` trong `web/app.js`; hỗ trợ đọc cả `dq_error` và `reason`; sửa `_latest_latency_run()` ở Streamlit lọc theo timestamp/session thay vì `run_id == 30`.

#### P2 — Thu gọn kiến trúc & khép kín Lakehouse thật
1. **Khép kín Medallion:** Cho Batch Silver đọc trực tiếp từ `iceberg_catalog.bronze.crypto_trades` (hoặc thay `SilverTradeStore` JSONL bằng bảng Iceberg Silver thực thụ).
2. **Dọn hạ tầng Docker Compose:** Gỡ hoặc đưa `spark-master`/`spark-worker`/`spark-thrift` vào `profiles: ["spark-cluster"]` để không lãng phí 10.75 GiB RAM và sửa OOM/dependency cho `dagster`; bổ sung service `ingestion-producer` (theo profile) và cấu hình `BATCH_FROM_KAFKA=true` cho Dagster; gắn volume `spark-ivy-cache` cho `speed-layer`.
3. **Dọn sạch mã chết:** Xóa thư mục thừa `ingestion/`, xóa các file/hàm không dùng (`historical_backfill.py`, `quarantine.py` nếu giữ `ClickHouseBatchSync`, `start_speed_layer_stream.py`, các config chết trong `configs/`), gom các script trùng lặp.
4. **Sửa bộ test:** Mock toàn bộ I/O đĩa và ClickHouse trong `tests/test_dagster_pipeline.py` để test chạy trong < 2 giây và không làm bẩn `results/logs/batch_pipeline_runs.csv`.

#### P3 — Đồng bộ trung thực Tiểu luận, Slide & Web Demo trước bảo vệ
1. **Hiệu đính `Tieu_luan_hoan_chinh_rut_gon.docx`:** Sắp xếp lại toàn bộ 23 Tài liệu tham khảo theo thứ tự **A–Z** và đánh số lại trích dẫn `[n]` toàn văn; cập nhật Bảng 3.3 lên 9 endpoint, `AlertManager` 5 quy tắc, `dbt` 2 target, số unit test (`90`), và sửa các mô tả chưa khớp hành vi `binance_ws.py` / Bronze schema / `insert_quarantine_records()`.
2. **Làm sạch Web & Tài liệu vệ tinh:** Thay chuỗi số bị làm mượt thủ công trong `web/data/benchmarks.js` bằng đúng 20 số đo thật từ `bench_compaction.csv`; sửa mô tả Q3 trên `web/` khớp Chương 4; hiển thị nhãn trung thực *"Cloud Demo Simulation"* cho chế độ Render+TiDB thay vì giả danh ClickHouse/Kafka/Redis `"ok"`; cập nhật `README.md`, `SHORT_REPORT.md` và `slides.html` loại bỏ công nghệ ma (`Debezium`, `Metabase`, `TTL purge`, `5m` window, `crypto.trades`).
