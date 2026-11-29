# Hướng Dẫn Demo, Tái Lập Và Bảo Vệ Đồ Án

Ngày cập nhật: 2026-10-23

## Kiến trúc chốt để trình bày

```text
Binance REST -> mock có kiểm soát -> Kafka
                                  |-> Spark Streaming -> ClickHouse speed_agg -> Redis latest cache
                                  |-> Spark/Python Batch -> Iceberg Bronze -> ClickHouse batch_agg -> watermark

FastAPI Query Merger: watermark + batch_agg + speed_agg
Streamlit: market view, DQ quarantine, system readiness
```

- Iceberg Bronze là immutable master dataset.
- `batch_agg` là Ground Truth đã DQ/deduplicate/reprocess.
- `speed_agg` là provisional range view.
- Redis chỉ là hot cache cho candle mới nhất, không phải source cho range query.
- Nếu hai view có cùng `(symbol, window_start)`, Batch được ưu tiên.
- `spark_batch_jobs.py` là transform runtime chính; dbt chỉ là artefact SQL tham khảo.

## Kịch bản demo 8 phút

1. Khởi động hạ tầng và kiểm tra container.

```powershell
docker compose up -d --build
docker compose ps
```

2. Chạy một luồng cô lập hoàn chỉnh. Lệnh này lấy mẫu mới từ Binance, sinh mock theo mẫu vừa lấy, replay Kafka, chạy batch Iceberg/ClickHouse và smoke-check Serving.

```powershell
python scripts/run_lambda_pipeline.py --top-n 1 --klines-limit 100 --aggtrades-limit 50 --mock-days 1 --ticks-per-min 1 --fault-mode light --replay-limit 300 --smoke-symbol BTCUSDT
```

3. Trình bày ba trạng thái query qua API/Dashboard:

```powershell
Invoke-RestMethod http://localhost:8000/api/system/status
Invoke-RestMethod "http://localhost:8000/api/speed/latest?symbol=BTCUSDT"
Start-Process http://localhost:8501
```

Giải thích `Reconciled`, `Provisional`, `Partially Reconciled`, watermark và DQ quarantine. Dashboard phải cho thấy Redis cache/latest candle và System Readiness.

4. Chạy full E2E độc lập. Script fail với exit code khác 0 nếu batch/speed/watermark/Redis/API không tiến triển.

```powershell
python scripts/e2e_full_pipeline.py --top-n 1 --klines-limit 100 --aggtrades-limit 50 --mock-days 1 --ticks-per-min 1 --replay-limit 300 --symbol BTCUSDT
```

5. Mở `results/plots/benchmark_summary_dashboard.png`; chỉ dùng CSV/plot mới nhất khi trả lời ba Research Question.

## Số liệu minh chứng đã có

| Mục | Kết quả thực tế |
|---|---|
| E2E mới nhất | PASS trong 31,03 s; Batch +1.440, Speed +20, Redis hit, watermark tăng 07:20 -> 07:38 UTC |
| RQ1 latency | Đợt chính thức 2026-11-11, 30 lần/ô, BTCUSDT: P50 tổng thể batch_only 60,12 ms, speed_only 58,94 ms, lambda 62,84 ms; Query Merger chậm hơn batch 2,72 ms, trong phạm vi nhiễu. Q3 rơi vào Trường hợp 2 (W = hiện tại − 24 giờ), chưa đo Trường hợp 3 |
| RQ2 correctness | Đợt 2026-11-11: BTCUSDT 57 cửa sổ, MAPE 0,0937%; ETHUSDT 55 cửa sổ, MAPE 0,1020%. Khung nhìn tốc độ được mô phỏng bằng nhiễu Gaussian (`force_seed`), nên MAPE chính là tham số nhiễu (kỳ vọng 0,0971%), chưa phải sai số thật của Spark Streaming |
| RQ3 compaction | Đợt real 2026-11-11: 118 -> 10 tệp (-91,5%) trong 17,54 s; median nóng 1.821,8 -> 1.206,4 ms, tức 1,51x (dưới mục tiêu 2,0x); tỷ số trung bình 1,81x bị lần đọc lạnh 8,74 s thổi phồng |
| Unit + integration tests | 2026-11-29: 95/95 unit test (7 nhóm, `python scripts/run_tests.py`) và 18/18 integration test trên Docker |

**Đo bổ sung ngày 2026-11-29 (một lượt, chưa lặp lại; số liệu thô ở `results/logs/audit_p0/`).** Các số này không thay Chương 4 mà lấp hai khoảng trống Chương 5 đã nêu:

| Phép đo | Cách chạy | Kết quả |
|:---|:---|:---|
| RQ1 Trường hợp 3 | `bench_latency.py --symbols BTCUSDT --runs 30 --watermark-offset-hours 0.25` (W = mốc tham chiếu − 15 phút, Q3 trả 30 nến) | Query Merger P50 181,9 ms; chỉ batch_agg 60,9 ms; chỉ speed_agg 61,5 ms. Watermark vẫn giả lập |
| RQ2 với tầng tốc độ thật | `stream_binance_live.py --top 2 --late-rate 0.05 --duplicate-rate 0.05` trong 40 phút, Spark Streaming ghi speed_agg, rồi `spark_batch_jobs.py --from-kafka` và `bench_reprocess.py --hours-back 1 --window-hours 1 --reference-time 2026-11-29T09:57:00+00:00` (mặc định không seed) | MAPE VWAP 0,0075% (BTCUSDT) và 0,0000% (USDCUSDT); độ bao phủ 40/43 và 39/43 cửa sổ; tầng tốc độ thiếu 4,85% và 5,33% số giao dịch, xấp xỉ tỷ lệ late_data đã tiêm; tầng lô bù đủ |

Các số cũ trong lịch sử dự án (P50 49,3-50,7 ms; 60/60 candle; median 2,10x với 20 -> 11 tệp; 67/67 test) thuộc các đợt đo trước 2026-11-11 và đã được thay bằng số liệu ở bảng trên, khớp Chương 4 của tiểu luận.

Raw data nằm tại `results/logs/`; biểu đồ nằm tại `results/plots/`. Benchmark 3 chỉ công bố các row `mode=real`, không dùng simulation để rút kết luận.

## Câu trả lời phản biện ngắn

**Vì sao Lambda thay vì chỉ stream?** Batch tạo ground truth có thể reprocess; stream cung cấp số liệu provisional mới. Watermark biến khác biệt đó thành trạng thái query rõ ràng, không che giấu tính gần đúng.

**Vì sao Iceberg và ClickHouse cùng tồn tại?** Iceberg/MinIO giữ Bronze immutable, snapshot và maintenance; ClickHouse là serving OLAP cho candle range. Chúng có trách nhiệm khác nhau.

**Small files xử lý thế nào?** Tạo controlled small appends, đo metadata/file count và read latency trước/sau, sau đó dùng Iceberg bin-packing compaction. Workaround Docker hiện tại là Spark `local[2]`, partition thấp, tắt codegen/vectorized Parquet để tránh JVM `SIGSEGV` trên Docker Desktop.

**Làm sao tránh double count?** Cả ClickHouse query và Query Merger đọc revision mới nhất từ `ReplacingMergeTree`; merger deduplicate theo `(symbol, window_start)` và ưu tiên Batch ở boundary.

**dbt có đang chạy không?** Không nằm trên runtime path. Transform chính là Spark/Python đã được E2E kiểm chứng; dbt được giữ làm artefact nghiên cứu/tham khảo. Đây là quyết định minh bạch để chỉ có một source of truth.

## Giới hạn cần nêu trung thực

- Số liệu là local Docker Desktop, workload nhỏ; không suy rộng thành benchmark cluster production.
- `FINAL` đảm bảo revision nhất quán nhưng có overhead; với dữ liệu lớn cần materialized view/merge schedule hoặc bảng serving đã compact.
- RQ3 tạo small file từ controlled batch append; Speed Layer hiện không ghi thẳng Iceberg micro-batch.
- Redis hiện tối ưu latest candle, chưa được đưa vào range-query path vì ClickHouse là nguồn range query thống nhất.

## Kiểm tra cuối trước bảo vệ

```powershell
python -m pytest tests/test_dagster_pipeline.py tests/test_dashboard_components.py -q
python -m pytest tests/test_data_quality.py tests/test_ingestion.py -q
python -m pytest tests/test_query_merger.py tests/test_speed_layer.py -q
python -m pytest tests/test_integration.py -q
python scripts/benchmarks/plot_benchmarks.py
```

Khi thay đổi data volume, image version hoặc cấu hình Spark, phải chạy lại benchmark thay vì tái sử dụng số liệu ở trên.
