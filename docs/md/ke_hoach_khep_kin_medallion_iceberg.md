# Kế hoạch khép kín pipeline Medallion trên Iceberg

## 1. Mục tiêu và phạm vi

Tài liệu này đề xuất thay đổi kiến trúc Batch Layer để dữ liệu có thể truy vết và tái tạo xuyên suốt Bronze, Silver, Gold. Mục tiêu là khi một batch được công bố là đã đối soát, các điều kiện sau đều đúng:

1. Dữ liệu nguồn của batch đã được ghi bền vững thành snapshot Bronze Iceberg.
2. Silver được đọc từ Bronze Iceberg, không được tính từ một bản dữ liệu Kafka/JSONL độc lập.
3. Bản ghi hợp lệ và bị loại đều được kiểm toán, có liên kết tới batch và snapshot nguồn.
4. Gold được tính từ snapshot Silver Iceberg xác định.
5. Bản Gold phục vụ trong ClickHouse phản ánh cùng batch/snapshot Gold Iceberg.
6. Audit và các lần ghi bắt buộc thành công trước khi nâng watermark.
7. Chạy lại hoặc khôi phục sau lỗi không làm nhân đôi dữ liệu hoặc công bố watermark sai.

Phạm vi là **Batch/Medallion và bản serving Gold**. Kafka vẫn là nguồn sự kiện, Spark là engine xử lý, Iceberg là lưu trữ bảng bền vững cho Bronze/Silver/Gold, ClickHouse là serving store, Dagster điều phối. Speed Layer vẫn là nhánh streaming riêng; tài liệu này không tuyên bố toàn bộ Lambda Architecture dùng Iceberg làm kho duy nhất.

> Đây là kế hoạch thiết kế, chưa áp dụng schema, DDL, Compose hay pipeline. Các schema/partition bên dưới cần được duyệt trước khi triển khai vì tạo bảng Iceberg mới và có thể ảnh hưởng dữ liệu hiện tại.

## 2. Hiện trạng và khoảng trống

Theo implementation hiện tại:

- `src/batch_layer/iceberg_utils.py` tạo/ghi Bronze Iceberg, có `batch_run_id` và `trade_time_ts`; ghi Bronze có thể được bật/tắt theo cấu hình.
- Batch CLI/Dagster còn truyền record qua bộ nhớ; DQ/dedup chạy trên các record đó, không đọc Bronze snapshot làm đầu vào Silver.
- Silver Kafka incremental có thể tích lũy trong `SilverTradeStore` JSONL; Silver chưa là bảng Iceberg bền vững.
- Hàm Gold hiện tổng hợp từ danh sách record và ClickHouse `lakehouse.batch_agg` là bảng phục vụ. Chưa có Gold Iceberg làm bản chuẩn có thể tái tạo.
- Watermark được cập nhật sau các sync ClickHouse/quarantine theo DAG hiện tại, nhưng DAG chưa có điều kiện commit Silver/Gold Iceberg.

Vì vậy, chỉ thêm DDL cho Silver/Gold mà không đổi nguồn đọc của bước kế tiếp sẽ không khép kín lineage. Bắt buộc phải nối các bước bằng snapshot Iceberg đã commit.

## 3. Kiến trúc đích

```text
Kafka / tệp batch
      |
      v
Bronze Iceberg (raw, append-only, batch_run_id)
      | đọc snapshot Bronze xác định
      v
Spark DQ + dedup
      |-----------------------------> Quarantine + DQ audit
      v
Silver Iceberg (clean trades, batch_run_id, Bronze snapshot)
      | đọc snapshot Silver xác định
      v
Spark OHLCV/VWAP aggregation
      v
Gold Iceberg (chuẩn Medallion, Silver snapshot)
      |
      +----> ClickHouse lakehouse.batch_agg (serving projection)
      |
      v
kiểm tra counts + reconciliation audit + quarantine persistence
      |
      v
publish watermark và commit Kafka offsets
```

Gold Iceberg là nguồn chuẩn có thể tái tạo. ClickHouse là projection tối ưu truy vấn, có thể dựng lại từ Gold. Watermark là điểm công bố cho Serving Layer, không phải dấu hiệu đơn thuần cho biết Spark đã đọc Kafka.

## 4. Quy ước catalog và tên bảng

Giữ catalog Iceberg REST hiện có là `iceberg_catalog`, MinIO warehouse hiện có và namespace theo tầng:

| Tầng | Tên bảng đầy đủ | Vai trò |
|---|---|---|
| Bronze | `iceberg_catalog.bronze.crypto_trades` | Sự kiện raw bất biến |
| Silver | `iceberg_catalog.silver.cleaned_trades` | Trade đã qua DQ và dedup |
| Gold | `iceberg_catalog.gold.market_aggregates` | Nến OHLCV/VWAP chuẩn từ Silver |
| Serving | `lakehouse.batch_agg` trong ClickHouse | Projection phục vụ Query Merger |

Tạo namespace `silver` và `gold` bằng Iceberg catalog. Tên bảng là đề xuất; cần giữ thống nhất trong cấu hình, code, Dagster metadata và tài liệu.

## 5. Schema Silver đề xuất

### 5.1 Cột nghiệp vụ

| Cột | Iceberg/Spark type | Null | Ý nghĩa |
|---|---|---:|---|
| `trade_id` | BIGINT / LongType | Không | Binance aggregate trade ID |
| `symbol` | STRING / StringType | Không | Cặp giao dịch viết hoa |
| `price` | DECIMAL(24, 10) hoặc DOUBLE | Không | Giá đã validate |
| `quantity` | DECIMAL(24, 10) hoặc DOUBLE | Không | Khối lượng đã validate |
| `trade_time` | BIGINT / LongType | Không | Event time epoch milliseconds, giữ đúng data contract |
| `trade_time_ts` | TIMESTAMP | Không | Event time UTC dùng cho filter/partition |
| `is_buyer_maker` | BOOLEAN / BooleanType | Không | Side flag từ Binance |
| `ingestion_time` | BIGINT / LongType | Không | Processing/ingestion timestamp epoch ms |
| `is_injected` | BOOLEAN / BooleanType | Không | Cờ dữ liệu fault-injection |
| `fault_type` | STRING / StringType | Có | Loại fault nếu có; bản ghi sai chất lượng bị loại khỏi Silver |

### 5.2 Cột lineage và vận hành

| Cột | Type | Null | Ý nghĩa |
|---|---|---:|---|
| `batch_run_id` | STRING | Không | ID duy nhất, ổn định khi retry cùng logical batch |
| `source_bronze_snapshot_id` | BIGINT | Không | Snapshot Bronze mà Silver được tính từ |
| `silver_written_at` | TIMESTAMP | Không | Thời điểm UTC ghi Silver |
| `source_topic` | STRING | Có | Topic/nguồn đầu vào, nếu có |
| `source_partition` | INT | Có | Kafka partition, nếu batch được đọc từ Kafka |
| `source_offset` | BIGINT | Có | Offset nguồn để trace/recovery |

Không thêm Kafka metadata nếu batch là CSV/mock không có các giá trị này; để nullable và ghi `source_type` với tập giá trị giới hạn như `kafka`, `file`, `replay`. Nếu khả năng truy vết offset đã có trong record/envelope khác, dùng envelope đó thay vì tạo cột trùng nghĩa.

### 5.3 Kiểu số

Data contract hiện dùng Python float/Double. Để giảm thay đổi ban đầu và giữ tương thích với Spark/ClickHouse, có thể dùng DOUBLE cho `price`/`quantity` trong đợt đầu. Nếu cần độ chính xác số thập phân tài chính, chốt DECIMAL(24,10) trước khi tạo bảng và chuyển đổi đồng bộ cả DQ, aggregation, ClickHouse. **Không trộn DOUBLE và DECIMAL tùy tầng.**

### 5.4 Khóa logic và khử trùng

- Khóa logic giao dịch: `(symbol, trade_id)`.
- Với nhiều bản cùng khóa: giữ bản hợp lệ có `ingestion_time` lớn nhất; quy tắc tie-break phải ổn định (ví dụ hash/payload hoặc offset cao hơn).
- Iceberg không tự thực thi unique constraint. Spark phải khử trùng trước ghi; cập nhật/retry phải dùng MERGE/upsert có điều kiện hoặc staging theo run rồi publish, không append lặp tùy tiện.
- Không đưa bản DQ-invalid vào Silver. Ghi chúng vào quarantine, giữ nguyên raw Bronze để tái kiểm tra.

### 5.5 Partition Silver

Đề xuất partition ẩn Iceberg: `days(trade_time_ts)`.

- Không partition theo symbol: số symbol tăng sẽ tạo nhiều partition nhỏ.
- Không partition theo `batch_run_id`: mỗi lần chạy tạo partition riêng, dễ gây small files.
- Truy vấn batch nên lọc theo khoảng event time; Iceberg dùng hidden partition pruning.
- Dùng sort order tùy chọn theo `symbol, trade_time_ts, trade_id` nếu benchmark xác nhận có lợi; không bắt buộc cho lần đầu.
- Chọn target file size theo khả năng thực tế (ví dụ 128 MiB), nhưng ghi nhận rằng batch nhỏ hơn nhiều vẫn tạo file nhỏ và cần compaction định kỳ.

## 6. Schema Gold đề xuất

### 6.1 Cột nghiệp vụ OHLCV/VWAP

| Cột | Iceberg/Spark type | Null | Ý nghĩa |
|---|---|---:|---|
| `symbol` | STRING | Không | Cặp giao dịch |
| `window_start` | TIMESTAMP | Không | Mở đầu nến UTC, inclusive |
| `window_end` | TIMESTAMP | Không | Kết thúc nến UTC, exclusive |
| `open_price` | DOUBLE hoặc DECIMAL thống nhất | Không | Giá đầu tiên theo event-time |
| `high_price` | DOUBLE hoặc DECIMAL thống nhất | Không | Giá cao nhất |
| `low_price` | DOUBLE hoặc DECIMAL thống nhất | Không | Giá thấp nhất |
| `close_price` | DOUBLE hoặc DECIMAL thống nhất | Không | Giá cuối cùng theo event-time |
| `volume` | DOUBLE hoặc DECIMAL thống nhất | Không | Tổng quantity |
| `trade_count` | BIGINT | Không | Số trade sau dedup |
| `vwap` | DOUBLE hoặc DECIMAL thống nhất | Không | sum(price × quantity) / sum(quantity) |
| `is_spike` | BOOLEAN | Không | Kết quả SpikeDetector dùng chung quy tắc |

### 6.2 Cột lineage/version

| Cột | Type | Ý nghĩa |
|---|---|---|
| `batch_run_id` | STRING | Batch run tạo revision Gold |
| `source_silver_snapshot_id` | BIGINT | Snapshot Silver làm đầu vào |
| `gold_written_at` | TIMESTAMP | Thời điểm UTC ghi Gold |
| `calculation_version` | STRING | Phiên bản logic aggregation/SpikeDetector |

### 6.3 Khóa logic, cập nhật và partition

- Khóa logic nến: `(symbol, window_start)`; `window_end = window_start + 1 minute`.
- Partition ẩn: `days(window_start)`.
- Không partition theo symbol hoặc batch run.
- Chạy lại/reprocess phải thay revision cho cùng khóa logic, không để hai nến cạnh tranh lâu dài. Dùng `MERGE INTO` theo khóa logic hoặc ghi bảng staging theo run rồi publish bằng thao tác Iceberg có kiểm soát.
- ClickHouse sync phải mang đúng khóa và version/run ID; nếu dùng ReplacingMergeTree thì xác nhận version column và truy vấn FINAL/argMax đảm bảo revision mới nhất.

## 7. Quy tắc timestamp

- Spark session timezone phải là UTC.
- `trade_time` vẫn giữ epoch milliseconds để tương thích TradeEvent; `trade_time_ts` là timestamp UTC dẫn xuất.
- `window_start` làm tròn xuống phút UTC. Cửa sổ là nửa mở `[window_start, window_end)`.
- Tránh chuyển timestamp naive theo timezone host Windows; chuẩn hóa aware UTC ở ranh giới serialize/ClickHouse.

## 8. Thiết kế batch và idempotency

### 8.1 Batch run identity

Mỗi lần đọc Kafka cần ghi manifest/run record gồm:

- `batch_run_id`, `source_type`, `started_at`, `completed_at`, status.
- Kafka topic/partition và khoảng start/end offset; hoặc input file path + checksum.
- Bronze snapshot trước/sau và snapshot nguồn đã chọn cho Silver.
- Silver/Gold snapshot ID, số đọc/ghi/valid/rejected/duplicate, ClickHouse inserted/affected rows.
- Trạng thái audit, watermark candidate/commit, lỗi nếu có.

Retry kỹ thuật cho cùng một tập input phải giữ cùng logical run identity hoặc có `retry_attempt` tách biệt nhưng cùng source range để không nhân đôi.

### 8.2 Bronze commit

1. Đọc nguồn và xác định input range ổn định.
2. Ghi Bronze append-only kèm `batch_run_id` và nguồn.
3. Chờ commit thành công, lấy snapshot ID cụ thể và xác nhận count/range.
4. Chỉ chuyển snapshot ID đã commit sang asset Bronze output.
5. Không dùng “latest snapshot” không ràng buộc nếu có writer đồng thời; truyền snapshot ID của chính run.

Retry trước commit: ghi lại an toàn theo run/input identity; retry sau commit: phát hiện run đã commit hoặc dùng staging/manifest để tránh append trùng.

### 8.3 Silver build

1. Đọc Bronze theo `source_bronze_snapshot_id` và `batch_run_id`/offset range đã chọn.
2. Chạy schema coercion, required-field checks, positive price/quantity, positive event time, dedup.
3. Ghi invalid records sang quarantine trước khi coi asset DQ hoàn tất.
4. Ghi Silver idempotent; lấy snapshot ID và kiểm tra số lượng.
5. Lưu source snapshot ID vào từng record/manifest để tái tạo chính xác.

Nếu tập Silver rỗng nhưng Bronze có record, coi đó là kết quả hợp lệ chỉ khi DQ report ghi rõ 0 valid và mọi invalid đã quarantine. Không để “ghi rỗng” bị hiểu nhầm là lỗi kết nối.

### 8.4 Gold build và ClickHouse projection

1. Đọc đúng Silver snapshot ID từ asset output.
2. Tính Gold bằng cùng quy tắc một phút, OHLCV, VWAP và spike detector; cố định tie-break event-time + trade ID.
3. Ghi/upsert Gold Iceberg, lấy snapshot ID và kiểm tra uniqueness theo khóa logic.
4. Đồng bộ đúng tập Gold run/window sang ClickHouse idempotent.
5. Xác nhận số khóa/row kỳ vọng đã được publish; số hàng chèn bằng 0 không tự động có nghĩa lỗi (có thể không có nến) nhưng phải phân biệt với lỗi kết nối và ghi nhận rõ.
6. Ghi reconciliation audit từ Gold đã commit so với Speed View, không tính audit từ candidate chưa commit.

## 9. Điều kiện publish Watermark và Kafka offsets

Watermark candidate được tính từ dữ liệu Silver/Gold và giới hạn lateness/caught-up hiện có. Chỉ publish khi tất cả điều kiện bắt buộc sau đúng:

- Bronze snapshot của run đã commit.
- Silver snapshot đã commit và DQ report hoàn tất.
- Mọi rejected record cần kiểm toán đã được ghi bền vững vào quarantine.
- Gold snapshot đã commit từ đúng Silver snapshot.
- ClickHouse projection đã đồng bộ và kiểm tra được.
- Reconciliation/batch audit đã ghi thành công.
- Candidate watermark hợp lệ và không lùi so với watermark hiện tại.

Nếu bất kỳ điều kiện nào thất bại: job fail/degraded, watermark giữ nguyên, Kafka offset chưa commit để có thể xử lý lại. Khi retry, idempotency ở Bronze/Silver/Gold/ClickHouse phải ngăn nhân đôi. Không commit offset chỉ vì Dagster asset downstream được gọi; kiểm tra rõ persisted/status và source offsets.

## 10. Dagster asset graph đích

Tách asset theo trách nhiệm và truyền reference/snapshot metadata thay vì truyền toàn bộ record lớn qua process memory:

1. `bronze_crypto_trades`: ingest input, commit Bronze, output run manifest + Bronze snapshot ID + source range.
2. `silver_cleaned_trades`: đọc Bronze snapshot, DQ/dedup, quarantine, commit Silver; output Silver snapshot ID + metrics.
3. `gold_market_aggregates`: đọc Silver snapshot, aggregate, commit Gold; output Gold snapshot ID + candle range/count + watermark candidate.
4. `clickhouse_quarantine_sync`: nếu quarantine chưa được publish ở bước Silver, đồng bộ và xác minh persistence.
5. `clickhouse_gold_sync`: đồng bộ Gold snapshot/range sang `lakehouse.batch_agg`.
6. `reconciliation_audit`: ghi và xác nhận audit đầy đủ.
7. `system_watermark_sync`: publish watermark đơn điệu; chỉ sau các dependency bắt buộc thành công.
8. Asset run manifest/audit (nếu chọn): ghi trạng thái cuối cùng `COMMITTED` hoặc `FAILED`.

Dagster IO manager hay asset value nên giữ reference nhỏ (ID, count, range), không chuyển toàn bộ giao dịch giữa asset bằng object Python. Nếu chạy Spark trong cùng process, quản lý SparkSession lifecycle và lỗi/cleanup rõ ràng.

## 11. Quarantine và Data Quality

- Bronze giữ raw đủ để tái xử lý; Silver chỉ chứa bản hợp lệ.
- Quarantine giữ payload có thể đọc/kiểm toán, rule/error reason, `batch_run_id`, Bronze snapshot, symbol/trade ID nếu parse được, thời điểm nhận.
- Không im lặng bỏ bản ghi không parse được; nếu không thể vào schema Bronze thì phải có DLQ/quarantine raw riêng và metrics.
- Quy định rõ quarantine lưu ClickHouse hay Iceberg. Để ít thay đổi serving hiện tại, có thể giữ ClickHouse quarantine, nhưng Bronze raw và manifest phải cho phép khôi phục/đối chiếu.
- Audit cần đối chiếu: Bronze input = valid unique + rejected + duplicate accounting (theo quy ước đếm, duplicate bị loại tách riêng, không tính đúp vào rejected).
- Watermark không tiến nếu quarantine bắt buộc thất bại.

## 12. Di trú và tương thích dữ liệu hiện có

1. Không sửa/xóa Bronze hiện tại hay đổi schema tại chỗ mà không có kế hoạch migration.
2. Tạo namespace/table Silver và Gold mới theo version đầu tiên, ví dụ `silver.cleaned_trades_v1`, `gold.market_aggregates_v1` nếu schema chưa có.
3. Backfill một khoảng dữ liệu xác định từ Bronze. Nếu Bronze hiện chỉ ghi tùy chọn, phần dữ liệu lịch sử chưa có Bronze cần nạp lại từ Kafka retention hoặc source files; không thể tự dựng lineage bị thiếu.
4. So sánh Gold mới với `lakehouse.batch_agg` theo khóa, OHLCV/VWAP, counts, timezone, dedup. Giải thích khác biệt do sửa logic trước khi chuyển serving.
5. Chạy shadow mode: ghi Iceberg Gold mới và đối chiếu nhưng chưa thay Query Merger/watermark.
6. Sau khi pass, chuyển ClickHouse sync/serving sang Gold mới; ghi nhận thời điểm cutover.
7. Giữ đường rollback: dừng publish watermark mới, quay lại bản ClickHouse/logic trước; không xóa snapshots cũ trong thời gian đối chiếu.
8. Thiết lập retention/compaction sau khi xác nhận khôi phục snapshot và orphan cleanup không xóa file còn tham chiếu.

Không chạy `docker compose down -v` để di trú; volume MinIO chứa Iceberg data cần được bảo toàn.

## 13. Kế hoạch kiểm chứng và tiêu chí hoàn tất

### 13.1 Fixture nhỏ có thể kiểm toán

Tạo fixture xác định gồm:

- Trade hợp lệ trong cùng phút, với thứ tự event-time khác ingestion order.
- Duplicate cùng `(symbol, trade_id)`, ingestion time khác nhau.
- Trade sai giá hoặc quantity.
- Trade late trong cửa sổ đã có.
- Dữ liệu qua ranh giới UTC ngày.
- Tập input rỗng.

### 13.2 Kiểm tra từng chặng

- Bronze: snapshot mới, run ID/range/count đúng, raw còn nguyên kể cả invalid.
- Silver: đọc đúng Bronze snapshot ID; valid, dedup, tie-break và lineage đúng; không còn invalid.
- Quarantine: mỗi rejected được ghi một lần, lý do và lineage đúng.
- Gold: tính từ Silver snapshot ID; OHLC theo event time; VWAP/volume/count đúng; duy nhất theo key.
- ClickHouse: projection bằng Gold cho key/range; retry không nhân đôi; đọc serving lấy revision mới.
- Audit: count reconciliation đầy đủ và persisted.
- Watermark: chỉ tăng khi tất cả bước thành công; failure injection trước mỗi điểm commit giữ watermark cũ.
- Recovery: retry cùng input/range, restart Dagster/Spark, đọc lại snapshot, không double count.
- Replay: reprocess một Bronze snapshot cũ tạo Gold tái lập hoặc ghi nhận khác biệt calculation version.
- Time travel: tái tạo Gold từ Silver snapshot cũ và xác định chính xác metadata nguồn.

### 13.3 Điều kiện tuyên bố “khép kín”

Chỉ tuyên bố **Batch Medallion khép kín và có thể tái tạo** khi:

- Gold thực sự được đọc/tính từ Silver Iceberg; Silver thực sự từ Bronze Iceberg.
- Lineage snapshot/run ID đầy đủ qua cả ba tầng.
- Có xử lý invalid/quarantine và reconciliation accounting.
- Retry, failure recovery, idempotency và watermark gating đã kiểm chứng.
- ClickHouse có thể dựng lại từ Gold Iceberg.
- Dagster graph và tài liệu phản ánh đúng đường chạy thực tế.
- Có log/metadata minh chứng một run end-to-end thành công và một run lỗi không publish watermark.

Không gọi đây là “khép kín toàn hệ thống” nếu Speed Layer, serving projection, Kafka retention, DLQ hoặc nguồn batch còn nằm ngoài lineage được mô tả. Dùng thuật ngữ cụ thể: **Batch Medallion Bronze–Silver–Gold trên Iceberg, ClickHouse là projection phục vụ có thể dựng lại**.

## 14. Thứ tự triển khai code đề xuất

### Giai đoạn A — hợp đồng và metadata
- Chốt type số (DOUBLE hay DECIMAL), timezone, partition transforms, key logic, retry semantics, batch manifest.
- Cập nhật `configs/iceberg/` nếu cấu hình hiện có được dùng; tránh hard-code table names.
- Chưa chuyển serving.

### Giai đoạn B — Iceberg utilities
- Mở rộng `IcebergTableManager` tạo namespace/table Silver và Gold.
- Thêm append/merge, đọc theo snapshot ID, lọc run/range, lấy snapshot metadata.
- Thêm kiểm tra schema tương thích và count; lỗi kết nối phải raise để Dagster không đi tiếp.

### Giai đoạn C — batch jobs
- Bronze write phải trả reference snapshot cụ thể.
- Viết `read_bronze_snapshot`, `clean_bronze_to_silver`, `read_silver_snapshot`, `aggregate_silver_to_gold`.
- Tách pure transformation khỏi I/O để kiểm thử DQ/aggregation.
- Thêm idempotency và output manifest.

### Giai đoạn D — Dagster
- Chuyển assets sang truyền snapshot/run references.
- Điều chỉnh dependencies để ClickHouse sync và watermark phụ thuộc các persistence/audit checks.
- Bảo đảm khi lỗi exception được raise/asset failure, không coi lỗi kết nối là thành công rỗng.

### Giai đoạn E — backfill, shadow và cutover
- Backfill dữ liệu có nguồn Bronze đủ tin cậy.
- So sánh shadow Gold; đo sai khác.
- Cutover ClickHouse projection và watermark sau tiêu chí pass.
- Giữ rollback và snapshots cũ trong thời hạn được chốt.

### Giai đoạn F — vận hành
- Lịch compaction/expire snapshots với retention phù hợp audit.
- Theo dõi file count/size, lag, DQ, run failures, watermark age, ClickHouse projection drift.
- Viết runbook recovery riêng; không tự xóa checkpoint Kafka hoặc Iceberg snapshot để chữa lỗi.

## 15. Phạm vi cập nhật báo cáo

Sau khi implementation và kiểm chứng thật, cập nhật báo cáo tại:

- Sơ đồ kiến trúc và sequence flow: Bronze → Silver → Gold Iceberg → ClickHouse projection.
- Mô tả schema, partition, snapshot lineage và transaction.
- Bảng hiện trạng/Medallion: thay Silver process/JSONL, Gold chỉ ClickHouse bằng kiến trúc mới.
- Dagster asset graph, dependency, watermark publication conditions.
- Quy trình quarantine/DQ và source-of-truth.
- Thực nghiệm: đối chiếu Gold Iceberg với ClickHouse, retry/idempotency, failure injection, snapshot time travel.
- Kết quả và giới hạn: chỉ khẳng định những kịch bản đã chạy; nêu kích thước dữ liệu, số lần chạy, môi trường và sai số.
- Kết luận: phân biệt thiết kế dự kiến với implementation đã xác minh.

Không sửa báo cáo để tuyên bố pipeline đã khép kín trước khi có log/benchmark minh chứng.

## 16. So sánh bản cũ và phương án đích

| Hạng mục | Bản cũ/hiện trạng | Phương án đích |
|---|---|---|
| Bronze | Iceberg, có thể bật/tắt; Bronze không nhất thiết là đầu vào thật của Silver | Bronze snapshot là đầu vào được định danh cho Silver |
| Silver | Bộ nhớ hoặc JSONL; DQ chạy trên record được truyền trong process | Bảng Iceberg bền vững; đọc từ Bronze snapshot, có lineage |
| Gold | Tính trong Python từ records; ClickHouse là nơi lưu Gold phục vụ | Tính từ Silver snapshot; Gold Iceberg là chuẩn, ClickHouse là projection |
| Quarantine | Được ghi ClickHouse ở asset riêng | Giữ audit/persistence bắt buộc, liên kết Bronze snapshot/run |
| Dagster | Truyền dictionaries/records qua asset; Bronze write chưa điều khiển đầu vào downstream | Truyền run/snapshot references; dependencies phản ánh commit thực |
| Watermark | Sau ClickHouse/quarantine sync theo trạng thái hiện tại | Chỉ publish sau Silver, Gold, projection và audit đều được xác nhận |
| Retry | Có at-least-once Kafka nhưng retry có thể phát sinh ghi trùng giữa tầng | Idempotent theo input range/run/key ở mọi sink |
| Tái xử lý | Có thể dùng JSONL/source phụ; lineage snapshot chưa xuyên suốt | Rebuild Gold từ Silver snapshot, Silver từ Bronze snapshot |
| Phục vụ truy vấn | ClickHouse batch_agg | Vẫn ClickHouse; có thể dựng lại từ Gold Iceberg |
| Tuyên bố kiến trúc | Medallion chưa khép kín, Bronze chưa là nguồn Silver | Batch Medallion khép kín trên Iceberg, với giới hạn/điều kiện được kiểm chứng rõ |

## 17. Các quyết định cần được duyệt trước khi code

1. Kiểu `price`/`quantity` và Gold numeric: DOUBLE tương thích hiện trạng hay DECIMAL thống nhất.
2. Tên chính thức và có version suffix hay không cho Silver/Gold.
3. Cách ghi Silver/Gold idempotent: Iceberg MERGE INTO hay staging table + publish.
4. Quarantine tiếp tục ClickHouse hay thêm bảng Iceberg.
5. Batch input identity: Kafka offset range, file checksum, hoặc cả hai.
6. Retention snapshot/compaction và thời gian giữ khả năng rollback.
7. Tiêu chí chính xác để publish watermark khi batch rỗng, rejected toàn bộ hoặc không tạo candle.
8. Khoảng thời gian/dataset backfill và tiêu chí sai khác khi shadow compare.

Sau khi chốt các mục này, mới triển khai schema/DDL và pipeline. Thay đổi schema Iceberg cần được review riêng trước khi áp dụng vào catalog có dữ liệu thật.
