# Báo cáo kiểm thử và trạng thái pipeline Medallion

**Ngày kiểm tra:** 11/12/2026, cập nhật đến **11:32 UTC**
**Phạm vi:** bật Medallion Iceberg trong Docker, backfill Kafka, kiểm thử lỗi, xác minh Dagster và ghi nhận việc còn cần làm.

## 1. Tóm tắt

Pipeline Batch Medallion đã chạy thật qua các tầng:

Kafka → Bronze Iceberg → Silver Iceberg → Gold Iceberg → ClickHouse batch_agg → reconciliation audit → watermark → commit Kafka offsets.

Backfill cũ đã được đọc hết tại lần chạy cuối lúc **11:09 UTC**; Dagster chạy theo lịch lúc **11:15 UTC** tiếp tục đọc 9.020 sự kiện, ghi Bronze/Silver/Gold, ghi 40 nến vào ClickHouse và nâng watermark đến **11:14 UTC**. Đối soát và commit offsets thành công.

Tại lần kiểm tra **11:29 UTC**, luồng Kafka có khoảng **32.817 sự kiện** mới hơn checkpoint. Lịch Dagster lúc 11:30 đã đọc 33.255 sự kiện và hoàn tất thành công. Tại 11:32 UTC, sau khi luồng tiếp tục nhận dữ liệu live, khoảng **3.748 sự kiện** mới hơn checkpoint; mức tối đa mỗi batch là 50.000. Lịch Dagster chạy mỗi 15 phút và đang RUNNING.

## 2. Các thay đổi liên quan pipeline

### 2.1 Bật Medallion trong Docker

- Docker batch runner và Dagster bật BATCH_MEDALLION_ICEBERG=true mặc định.
- Tên bảng Silver/Gold và phiên bản tính Gold được cấu hình trong .env.example.
- Dagster và batch runner dùng chung volume Ivy để dùng các JAR Spark/Iceberg đã tải.
- Đã đồng bộ PySpark lên 3.5.9, cùng phiên bản với cụm Spark.
- Dagster nhận giới hạn RAM mặc định **2 GiB**, đặt qua DAGSTER_MEM_LIMIT. Cấu hình 1 GiB đã gây Java/Py4J mất kết nối khi hai batch chạy đồng thời.

Các file cấu hình chính: .env.example, docker-compose.yml, configs/README.md, requirements.txt.

### 2.2 Sửa lineage Silver → Gold khi gặp bản trùng đến muộn

Trong backfill, một trade thử nghiệm TESTUSDT có cùng (symbol, trade_id) với bản đã lưu nhưng ingestion_time cũ hơn. Silver giữ bản mới hơn theo MERGE. Gold trước đó vẫn tính cửa sổ từ bản thua MERGE, tạo lệch số cửa sổ và dừng batch trước khi commit Kafka offset.

Pipeline hiện đọc winner theo khóa trade từ snapshot Silver trước và sau MERGE, rồi xác định cửa sổ Gold từ dữ liệu Silver đã lưu. Trường hợp thử nghiệm này không còn làm pipeline kẹt. Test hồi quy nằm trong tests/test_medallion.py.

### 2.3 Kafka offset và kiểm thử tích hợp

- Batch chỉ commit offsets sau khi các lần ghi Bronze/Silver/Gold, quarantine, ClickHouse projection và audit cần thiết đã bền vững.
- Offset vẫn được commit trong các chunk chưa bắt kịp Kafka sau khi các tầng dữ liệu đã ghi thành công; watermark vẫn được giữ nguyên đến khi đạt điều kiện bắt kịp.
- Kafka integration test gửi thông điệp vào topic integration_smoke_test, không gửi dữ liệu thử nghiệm vào crypto_trades_raw.
- Cập nhật các hàm ClickHouse quarantine và batch pipeline để phục vụ Medallion, đối soát và chạy lại an toàn.

## 3. Kết quả backfill thực tế

| Bước | Kết quả quan sát |
|---|---|
| Các chunk backfill | Nhiều chunk 50.000 sự kiện được ghi qua Bronze/Silver/Gold; accounting cân bằng ở các lần chạy thành công. |
| Lần bắt kịp backlog cũ | Chunk cuối có 18.473 sự kiện; watermark_published=true, kafka_offsets_committed=true, không có gate failure. |
| Lịch Dagster 11:15 UTC | Đọc 9.020 sự kiện, ghi 40 nến và 40 audit rows; commit offset thành công, watermark lên 2026-12-11 11:14:00 UTC. |
| Lịch Dagster 11:30 UTC | Đọc 33.255 sự kiện; ghi 80 nến và 80 audit rows; accounting cân bằng; commit offset thành công; watermark lên 2026-12-11 11:29:00 UTC. |
| Kafka live | Tại 11:32 UTC, end offset mới hơn checkpoint khoảng 3.748 sự kiện, phát sinh sau batch 11:30. Mức này nằm trong sức chứa 50.000 records/run; cần xác nhận xu hướng ở các lịch sau. |
| Trạng thái hiện tại | batch_lakehouse_pipeline_job_schedule và iceberg_compaction_job_schedule đều RUNNING. Dagster có giới hạn 2 GiB, OOMKilled=false. Kafka, ClickHouse, Redis, MinIO báo healthy; các service còn lại đang chạy. |

Trong lúc backfill có hai lần chạy thất bại trước khi xử lý hết: một lần bị lineage mismatch do bản trùng đến muộn; một lần Java gateway mất kết nối khi schedule và chạy thủ công chồng nhau ở giới hạn 1 GiB. Các lần này không commit offset. Sau khi sửa lineage, tăng RAM và chạy tuần tự, pipeline commit thành công. Các lỗi lịch sử vẫn được giữ trong results/logs/medallion_run_manifest.jsonl để kiểm toán.

## 4. Kiểm thử đã chạy

### 4.1 Fault injection smoke tests

| Tình huống | Cách kiểm tra | Kết quả |
|---|---|---|
| Sequence gap và REST backfill | Mock Binance REST trả về ba aggTrade ID bị thiếu; xác nhận producer phát đúng các ID. | PASS |
| Sự kiện đến muộn | Ghi trade vào Silver store tạm, sau đó thêm trade muộn cùng cửa sổ; batch tính lại nến từ dữ liệu Silver tích lũy. | PASS |
| Replay trùng | Replay 100 trade hai lần qua DQ và Silver store tạm; trade_count không tăng sau lần replay. | PASS |
| Burst 10× | Xử lý 50.000 sự kiện (10 lần baseline 5.000) qua DQ và bộ lọc/dedup Python của Speed; không mất bản ghi hợp lệ hay quarantine nhầm. | PASS |

Các test này dùng REST mock, bộ nhớ hoặc thư mục tạm; không bơm lỗi vào topic live và không ghi vào bảng serving dùng thật. Burst test chưa chạy Spark Structured Streaming.

### 4.2 Test suite và Docker integration

- python -m pytest -q: **107 passed, 18 skipped**, một cảnh báo deprecation từ Starlette/httpx.
- Chạy riêng python -m pytest -q tests/test_integration.py -m integration -rs: **18 passed** trên ClickHouse, Kafka, Redis và Query Merger Docker.
- Chạy lại các test hồi quy Medallion và fault smoke: **7 passed**.
- git diff --check, py_compile cho các file Python đã sửa và docker compose config --quiet: hoàn tất không lỗi.
- Test tích hợp tạo dữ liệu có prefix integ_test_/integ_e2e_ trong ClickHouse quarantine; các hàng này đã được dọn. Topic test riêng integration_smoke_test không được dùng làm nguồn Batch.

## 5. Công việc tiếp theo

1. **Theo dõi lịch 11:45 UTC và các lần kế tiếp:** kiểm tra run manifest có COMMITTED, watermark_published=true, kafka_offsets_committed=true; so sánh checkpoint với end offsets Kafka sau run. Nếu backlog vượt 50.000 hoặc tăng qua nhiều lịch, cần điều chỉnh throughput/cadence có kiểm soát.
2. **Kiểm thử Spark Streaming trong môi trường staging riêng:** dùng topic, checkpoint và bảng staging; thực hiện disconnect/sequence gap, late event, duplicate replay và burst 10× trong 3 phút. Đo processing latency, backlog, RAM, checkpoint và độ lệch Speed/Batch trước/sau đối soát.
3. **Burn-in trước khi kết luận sẵn sàng 24/7:** theo dõi liên tục tối thiểu 24 giờ, kiểm tra RAM có ổn định, Kafka lag có được drain, watermark tiến đều, checkpoint bền vững và compaction không làm giảm chất lượng truy vấn.
4. **Rà soát các thay đổi Git trước khi commit:** đọc git status --short và quyết định rõ các file tài liệu bị xóa bên dưới là chủ ý hay cần phục hồi. Chạy lại test sau khi quyết định.

Chưa có bằng chứng burn-in 24 giờ hoặc thử ngắt/burst trên Spark Streaming staging, vì vậy không dùng kết quả smoke test hiện tại để tuyên bố hệ thống đã được kiểm chứng vận hành liên tục 24/7.

## 6. File đang thay đổi và lưu ý trước khi đưa lên GitHub

Các file mã nguồn/cấu hình liên quan pipeline trong working tree:

- dagster_project/repository.py
- src/batch_layer/medallion.py
- src/batch_layer/spark_batch_jobs.py
- src/batch_layer/clickhouse_sync.py
- docker-compose.yml, .env.example, configs/README.md, requirements.txt
- tests/test_dagster_pipeline.py, tests/test_integration.py, tests/test_medallion.py, tests/test_fault_injection_smoke.py
- docs/md/ke_hoach_khep_kin_medallion_iceberg.md và report này

Tại thời điểm lập report, Git còn đánh dấu xóa các tài liệu sau; report không suy đoán đây là xóa có chủ ý. Đồng sự cần mở git status --short và xác nhận trước khi stage:

- docs/md/caitan_lambda_architecture.md
- docs/md/de_cuong_chi_tiet_tieu_luan.md
- docs/md/kich_ban_demo_cho_thay.md
- docs/md/plan.md
- docs/md/proposal_tlcn_lambda.md
- docs/md/smallfile.md
- docs/md/summary.md
- docs/md/tong_quan_bao_cao_du_an.md

Working tree cũng có log runtime chưa được track (binance_live.log, cloudflared*.log, hourly_monitor*.log, medallion_run_manifest.jsonl). Chỉ đưa log lên GitHub nếu nhóm chủ động muốn lưu bằng chứng chạy; cần kiểm tra nội dung và kích thước trước. Không commit .env, secret, dữ liệu raw hoặc file lớn.

**Commit/push:** report này chỉ ghi nhận trạng thái và hướng dẫn bàn giao; chưa tạo commit hoặc push. Sau khi rà soát các file xóa/log, đồng sự có thể stage những file được nhóm duyệt, commit, push branch rồi gửi branch cho bạn clone.
