# Handoff Đồ Án — Data Lakehouse Kiến Trúc Lambda (Bàn Giao Phiên Mới)

> **Cập nhật lần cuối:** `2026-12-05`  
> **Đề tài:** Thiết kế và triển khai hệ thống Data Lakehouse theo kiến trúc Lambda hỗ trợ đối soát dữ liệu thời gian thực cho thị trường tiền mã hóa  
> **Sinh viên thực hiện:** Nguyễn Đặng Quốc Anh (`23133004`), Phạm Minh Quân (`23133060`)  
> **Repository GitHub:** https://github.com/Quan-min211/data-lakehouse-lambda-architecture

---

## 1. Trạng thái hiện tại đồ án

Đồ án hiện đã hoàn thiện **End-to-End ở cả 2 môi trường (Cụm Docker Máy bàn & Cụm Cloud Trực tuyến 24/7)** và phân tách minh bạch thành **3 trang giao diện Web hiện đại (Theme Sáng mô phỏng sàn Binance)** trên Vercel:

### 1.1. Các đường dẫn triển khai trực tuyến (Đang hoạt động 24/7, chi phí `$0`)
| Thành phần | Đường dẫn / Định danh | Trạng thái & Vai trò |
|:---|:---|:---|
| **Trang 1 · Cloud 24/7** | https://data-lakehouse-lambda-architecture.vercel.app/ (`web/index.html`) | Chạy độc lập 24/24 nối máy chủ Render + TiDB Cloud, kéo bù 6 giờ nến 1 phút từ `data-api.binance.vision` và nhảy giá trực tiếp mỗi 10s (ghi rõ độ lệch trước mốc `W` là mô phỏng minh họa). |
| **Trang 2 · Hệ thống Lambda (Máy bàn)** | https://data-lakehouse-lambda-architecture.vercel.app/lambda (`web/lambda.html`) | Giao diện giống hệt Trang 1 nhưng **chỉ nối vào cụm Docker trên máy bàn** (`localhost:8000` hoặc đường hầm Cloudflare). Khi máy bàn tắt: báo *"Hệ thống chưa bật"* và **để trống hoàn toàn dữ liệu (`--`)** để đối chiếu trung thực với Trang 1. |
| **Trang 3 · Tra cứu & So sánh** | https://data-lakehouse-lambda-architecture.vercel.app/explore (`web/explore.html`) | Cho phép chọn 1–5 đồng coin, chọn ngày giờ cụ thể (`Từ lúc → Đến lúc`, hỗ trợ `GMT+7` & `UTC`), xem `% tăng/giảm`, đỉnh/đáy, top nến biến động mạnh và xuất CSV. |
| **Serving API (Render Free)** | https://lambda-lakehouse-api.onrender.com/docs | FastAPI `Auto-Correcting Query Merger` chạy Region Singapore (`~65 MB / 512 MB RAM`), tự ngủ khi vắng người > 15 phút và tự thức dậy kéo bù lịch sử khi có truy cập. |
| **Kho Cloud & `dbt` Medallion** | **TiDB Cloud Starter (`lakehouse_dbt`)** — Region `ap-southeast-1` | Đang dùng `~114.5 MiB / 5,120 MiB` (`2.2%` hạn mức Free). Đã chạy thành công `3/3` model `dbt` (`bronze` → `silver` → `gold`) trên `200,000` giao dịch thật và `10/10` bài `dbt test` PASS; đồng thời lưu bảng phục vụ Cloud (`cloud_batch_agg`, `cloud_speed_agg`, `cloud_system_watermark`), sổ đăng ký đường hầm (`cloud_runtime_endpoints`) và lịch sử giám sát mỗi giờ (`cloud_benchmark_runs`). |

### 1.2. Cụm Docker gốc trên máy bàn & Kiểm thử tự động
- **Cụm Docker cục bộ (`docker-compose.yml`):** Đầy đủ Kafka, Spark Master/Worker/Thrift, Speed Layer (`Spark Structured Streaming`), Batch Pipeline (`Iceberg + SilverStore + ClickHouse sync`), MinIO, Iceberg REST, ClickHouse, Redis, FastAPI, Streamlit và Dagster.
- **Số liệu thực nghiệm Chương 4 (`results/logs/*.csv`):** Đã được làm sạch đồng bộ ngày chạy chính thức `2026-11-11` (và Chaos Audit `2026-11-08`), khớp với nội dung báo cáo.
- **Unit Tests (`scripts/run_tests.py`):** Đã mở rộng lên **8 test suites** (7 suites gốc `89/89 PASS` + suite mới `tests/test_hourly_monitor.py` kiểm thử bộ đo định kỳ mỗi giờ và API đăng ký đường hầm).

---

## 2. Việc đã làm xong kèm theo file bằng chứng

### 2.1. Giao diện Web 3 trang trên Vercel (Light Theme chuẩn Binance, không chứa code/SQL rác)
- `c:\HCMUTE\nam4ki1\tlcn\web\index.html` — Trang **Cloud 24/7 (`data-page-mode="cloud"`)**: cố định nối Render Cloud 24/24.
- `c:\HCMUTE\nam4ki1\tlcn\web\lambda.html` — Trang **Hệ thống Lambda Máy bàn (`data-page-mode="docker"`)**: chỉ nối cụm Docker trên máy bàn; từ chối dữ liệu `tidb_cloud` của Render; khi máy bàn tắt sẽ hiện banner *"Hệ thống Lambda trên máy bàn hiện chưa bật"* và để trống toàn bộ số liệu/biểu đồ (`--`).
- `c:\HCMUTE\nam4ki1\tlcn\web\explore.html` & `c:\HCMUTE\nam4ki1\tlcn\web\explore.js` — Trang **Tra cứu & So sánh biến động** đa đồng coin theo khoảng ngày giờ tùy chọn, hỗ trợ `GMT+7`/`UTC` và tải CSV.
- `c:\HCMUTE\nam4ki1\tlcn\web\app.js` — Logic điều khiển chung cho cả `index.html` và `lambda.html`, chuẩn hóa schema `MarketDataResponse` của FastAPI, chống XSS bằng `escHtml()`, xử lý đánh thức Render cold-start (`45s`), phân tách lịch sử giám sát theo `source_mode`, và sửa lỗi cắt chữ trục giá bên phải biểu đồ Plotly (`margin.r = 64`).
- `c:\HCMUTE\nam4ki1\tlcn\web\styles.css` — Hệ thống CSS thiết kế tài chính nền sáng (`#FFFFFF` / `#F5F7FA`, xanh `#0ECB81`, đỏ `#F6465D`, vàng `#F0B90B`).
- `c:\HCMUTE\nam4ki1\tlcn\web\data\benchmarks.js` — Dữ liệu thực nghiệm tĩnh nhúng trên CDN Vercel (BM1, BM2, BM3, BM4 DQ Gate, 4 kịch bản Chaos).
- `c:\HCMUTE\nam4ki1\tlcn\web\vercel.json` — Cấu hình triển khai tĩnh kèm security headers cho Vercel.

### 2.2. Backend Cloud Render + Tự động nối đường hầm Docker + Giám sát Benchmark mỗi giờ
- `c:\HCMUTE\nam4ki1\tlcn\src\serving_layer\tidb_cloud_backend.py` — Backend nhẹ cho Render Free: kéo bù 360 nến 1m từ `https://data-api.binance.vision`, tính đúng `VWAP = quote_vol / vol`, ghi gộp xuống TiDB tối đa mỗi 60s để tiết kiệm Request Units (RU), đọc bảng cách ly `ch_quarantine_trades`.
- `c:\HCMUTE\nam4ki1\tlcn\src\serving_layer\api_routes.py` — Bổ sung:
  - Tự nhận diện chế độ Cloud (`CLOUD_SERVING_MODE=tidb` / `RENDER=true`) hoặc Local Docker (`local_lakehouse`).
  - `GET /api/dq/quarantine` (cùng hàm `get_quarantine_records` trong `c:\HCMUTE\nam4ki1\tlcn\src\serving_layer\clickhouse_client.py`).
  - `GET /api/runtime/endpoint` (trả về URL Cloudflare Tunnel đang sống của máy bàn).
  - `GET /api/monitor/history` (tự động kích hoạt đo mới trong tiến trình nếu trống hoặc đã quá `≥ 1 giờ` khi truyền `auto=true`) và `POST /api/monitor/run`.
- `c:\HCMUTE\nam4ki1\tlcn\src\utils\tidb_client.py` — Quản lý kết nối TLS TiDB và 2 bảng `cloud_runtime_endpoints`, `cloud_benchmark_runs`.
- `c:\HCMUTE\nam4ki1\tlcn\scripts\benchmarks\hourly_monitor.py` — Đo định kỳ mỗi giờ 3 nhóm chỉ số: **BM1** (P50/P95 cho Lịch sử / Tức thời / Kết hợp), **BM2** (độ bao phủ đối soát, `|ΔVWAP|`, `ΔV%`), **Chất lượng dữ liệu** (phút thiếu, trễ mốc `W`, nến OHLCV bất thường, số bản ghi cách ly), lưu ra `results/logs/bench_hourly_monitor.csv` và TiDB Cloud.
- `c:\HCMUTE\nam4ki1\tlcn\scripts\register_docker_endpoint.py` & `c:\HCMUTE\nam4ki1\tlcn\scripts\start_hybrid_backend.ps1` — Script bật cụm Docker ở nhà + chạy ngầm `hourly_monitor.py` + mở Cloudflare Tunnel + tự động gửi heartbeat URL lên TiDB (và tự xóa khi bấm `Ctrl + C`).
- `c:\HCMUTE\nam4ki1\tlcn\.github\workflows\hourly_monitor.yml` — Workflow GitHub Actions chạy tự động phút thứ 5 mỗi giờ (`5 * * * *`), có vòng lặp 15 lần × 6s đợi Render thức dậy rồi kích hoạt đo định kỳ.
- `c:\HCMUTE\nam4ki1\tlcn\render.yaml`, `c:\HCMUTE\nam4ki1\tlcn\requirements-render.txt`, `c:\HCMUTE\nam4ki1\tlcn\Dockerfile.serving` — Cấu hình đóng gói cho Render và Docker Serving.

### 2.3. Tích hợp `dbt` Đa Mục Tiêu (Spark Thrift cục bộ + TiDB Cloud Serverless) & Kiểm thử
- `c:\HCMUTE\nam4ki1\tlcn\dbt_project\profiles.yml`, `c:\HCMUTE\nam4ki1\tlcn\dbt_project\dbt_project.yml`
- `c:\HCMUTE\nam4ki1\tlcn\dbt_project\models\bronze\bronze_crypto_trades.sql`
- `c:\HCMUTE\nam4ki1\tlcn\dbt_project\models\silver\silver_cleaned_trades.sql`
- `c:\HCMUTE\nam4ki1\tlcn\dbt_project\models\gold\gold_market_aggregates.sql`
- `c:\HCMUTE\nam4ki1\tlcn\dbt_project\models\schema.yml`
- `c:\HCMUTE\nam4ki1\tlcn\scripts\sync_tidb_cloud.py` — Đồng bộ dữ liệu theo lô `3,000` dòng lên TiDB Cloud, đồng bộ bảng ClickHouse (`ch_batch_agg`, `ch_speed_agg`, `ch_quarantine_trades`), tự tạo môi trường ảo cô lập `.venv-tidb` để chạy `dbt run` (`PASS=3/3`) & `dbt test` (`PASS=10/10`).
- `c:\HCMUTE\nam4ki1\tlcn\tests\test_hourly_monitor.py` & `c:\HCMUTE\nam4ki1\tlcn\scripts\run_tests.py` — Unit tests cho logic giám sát định kỳ và các endpoint mới.
- `c:\HCMUTE\nam4ki1\tlcn\README.md`, `c:\HCMUTE\nam4ki1\tlcn\.env.example`, `c:\HCMUTE\nam4ki1\tlcn\.gitignore` — Cập nhật tài liệu, link Live Demo và quy tắc ignore `.venv-tidb/`.

---

## 3. Các bước tiếp theo

1. **Đẩy commit tách 2 trang (`lambda.html`) mới nhất lên GitHub (nếu bạn chưa kịp push ở lệnh cuối):**
   ```powershell
   git add web/ docs/md/handoff/handoff.md
   git commit -m "feat: split Cloud 24/7 and Desktop Docker Lambda pages and add session handoff"
   git push origin main
   ```
2. **Diễn tập kịch bản Demo song song 2 tab (Cloud 24/7 vs Máy bàn Docker):**
   - Mở song song `/index.html` (đang chạy) và `/lambda.html` (đang trống dữ liệu vì chưa bật Docker).
   - Chạy lệnh khởi động trên máy bàn:
     ```powershell
     powershell -ExecutionPolicy Bypass -File scripts/start_hybrid_backend.ps1
     ```
   - Bơm luồng dữ liệu thật (`python scripts/stream_binance_live.py --top 5` hoặc `python scripts/seed_data.py --kafka --count 2000 --inject-faults`) và chạy 1 chu kỳ Batch (`docker compose run --rm batch-pipeline`) để kiểm tra sự thay đổi trực quan trên `/lambda.html` (mốc `W` nhảy, bảng cách ly lỗi nhảy số, độ lệch đối soát thật).
3. **Chạy kiểm tra lại toàn bộ 8 bộ Unit Test trên máy:**
   ```powershell
   python scripts/run_tests.py
   ```
4. **Cập nhật hình chụp màn hình giao diện mới (3 trang Web) vào báo cáo khóa luận / slide bảo vệ** (nếu cần bổ sung phần triển khai thực tế).

---

## 4. Chỗ chờ tôi quyết định

1. **Múi giờ hiển thị trên 2 trang Giám sát (`index.html` và `lambda.html`):**
   - Hiện tại Trang 3 (`explore.html`) đã có bộ chọn `Giờ Việt Nam (GMT+7)` / `UTC`, còn Trang 1 & Trang 2 đang giữ chuẩn `UTC` của sàn Binance (giống Streamlit gốc). Bạn có muốn thêm nút gạt nhanh `UTC ⇄ Giờ VN (GMT+7)` lên góc phải của Trang 1 & Trang 2 không?
2. **GitHub Actions Cron (`hourly_monitor.yml`):**
   - Hiện tại workflow hoạt động tốt mà không cần cấu hình thêm nhờ gọi `POST /api/monitor/run` trên Render. Bạn có muốn vào tab **Actions** trên GitHub bật kích hoạt lịch chạy tự động mỗi giờ, hoặc thêm `TIDB_*` vào *GitHub Repository Secrets* để runner đo độc lập từ bên ngoài không?
3. **Xuất / cập nhật tài liệu báo cáo `.docx`:**
   - Có cần viết script Python (`python-docx`) xuất phần mô tả kiến trúc triển khai Hybrid Cloud + bộ ảnh giao diện 3 trang mới vào file Word báo cáo khóa luận không?

---

## 5. Các bẫy và lỗi đã gặp (Cần lưu ý ở phiên mới)

1. **Lỗi công cụ `run_command` của môi trường Agent trên máy Windows này:**
   - Gọi `run_command` bị lỗi môi trường host: `exec: "c:\\HCMUTE\\nam4ki1\\tlcn\\powershell": executable file not found in %PATH%`.
   - **Cách xử lý:** Agent chỉ dùng các công cụ file gốc (`read_file`, `write_file`, `edit_file`) và đưa câu lệnh PowerShell ngắn gọn để người dùng chạy trực tiếp trong terminal của IDE.
2. **Xung đột thư viện khi cài `dbt-tidb` vào Python hệ thống:**
   - Gói `dbt-tidb 1.6.4` ép hạ `dbt-core` xuống `1.6.19` và hạ `pydantic` xuống `1.10.27`, gây ra 2 lỗi: (a) đụng file macro `materialized_view.sql` / enum `'javascript'` với `dbt-adapters 1.24` cài sẵn trên máy, và (b) làm hỏng các thư viện cần `pydantic >= 2.6` (như `fastapi`, `dagster`).
   - **Cách xử lý đã áp dụng:** Tuyệt đối **không** cài `dbt-tidb` vào Python gốc. Script `scripts/sync_tidb_cloud.py` đã tự động tạo môi trường ảo riêng `.venv-tidb` chỉ dành cho `dbt-tidb`, giữ môi trường Python gốc dùng `pydantic >= 2.9`.
3. **Cú pháp `profiles.yml` của `dbt`:**
   - `dbt` phân tích cú pháp YAML trước khi dịch Jinja, nên viết `{% if ... %}` trần ngoài dấu nháy kép trong `profiles.yml` sẽ báo `Syntax error: found character that cannot start any token`. Phải đặt biểu thức Jinja nằm gọn bên trong chuỗi `"{{ env_var(...) }}"`, và mỗi model `.sql` chỉ đặt **1 khối `{{ config(...) }}` duy nhất** ở đầu file.
4. **Trần dung lượng `5 GB` và RAM `1 GB/query` của TiDB Cloud Starter (Free `$0`):**
   - Chạy `sync_tidb_cloud.py --all` trên máy bàn sẽ quét toàn bộ lịch sử tích lũy lên tới **>18.6 triệu dòng** (~3.5–4 GB), dễ chạm trần 5 GB miễn phí khi `dbt` tạo bảng `Silver`.
   - **Cách xử lý:** Luôn giới hạn `--max-rows 200000` kèm `--truncate` khi đồng bộ bảng `raw_crypto_trades` mẫu lên TiDB Cloud (chỉ tốn ~114 MiB / 5,120 MiB).
5. **Render Free ngủ đông (Cold-start ~30–50s trả tạm mã `502/503`) & Chặn vùng IP Mỹ của Binance:**
   - Sàn `api.binance.com` chặn IP Mỹ (HTTP `451`), nên trên Render phải chọn Region **Singapore** và ưu tiên endpoint quốc tế **`https://data-api.binance.vision`**.
   - Khi gọi đánh thức Render từ GitHub Actions hoặc trình duyệt, phải có timeout dài (`45s`) hoặc vòng lặp retry chờ `/health == 200` trước khi gửi lệnh `POST`.
6. **Không để lọt file `.py` vào thư mục `web/` & Luôn bọc `escHtml()`:**
   - Thư mục `web/` là Root Directory của Vercel; không đặt nhầm script `.py` vào `web/`.
   - Mọi chuỗi nhận từ API trước khi đưa vào `innerHTML` trong `web/*.js` phải bọc qua `escHtml()` và không tự động lưu tham số URL `?api=` vào `localStorage` để tránh lỗ hổng XSS / ghim API giả mạo.
7. **Nhánh `origin/main` có nhiều người cùng làm việc:**
   - Trước khi `git push origin main`, luôn chạy `git pull --rebase --autostash origin main` nếu có commit mới từ cộng sự trên GitHub.
