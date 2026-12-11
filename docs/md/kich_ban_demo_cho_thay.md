# Kịch Bản Demo Trực Tiếp Toàn Bộ Đồ Án Trước Giảng Viên (10 – 15 Phút)

> **Mục tiêu:** Trình diễn mượt mà từ hạ tầng **Data Lakehouse cục bộ (13 container Docker)** đến **Serving Layer & Giao diện 3 trang trên Vercel**, chứng minh trực quan **cơ chế tự động đối soát theo `Watermark (W)`**, **bắt lỗi vào bảng cách ly** và **tự sửa sai khi chạy Batch**.

---

## Bước 0 — Chuẩn Bị Sẵn Trước Khi Vào Gặp Thầy (5 Phút Trước Giờ Báo Cáo)

> **Nguyên tắc vàng khi Demo:** Khởi động sẵn Docker trước ở ngoài để không bắt thầy ngồi chờ container boot, nhưng **chưa chạy `start_hybrid_backend.ps1` vội** (hoặc tạm dừng `fastapi`) nếu muốn mở màn bằng cảnh trang `/lambda` trung thực báo *"Chưa bật hệ thống (`--`)"* rồi bật lên kết nối tự động trong vài giây!

1. **Bật sẵn hạ tầng nền + nạp dữ liệu mồi 1 lần** (để MinIO Iceberg, ClickHouse và bảng cách ly đã có sẵn dữ liệu nền đẹp):
   ```powershell
   docker compose up -d
   python scripts/run_lambda_pipeline.py --top-n 5 --mock-days 1 --replay-limit 5000
   ```
2. **Nếu muốn biểu diễn cảnh "Trước khi bật máy bàn (`--`) → Sau khi bật tự nhận dữ liệu":**
   - Tạm dừng cổng API 1 câu lệnh: `docker compose stop fastapi`
   - Mở sẵn 2 tab trình duyệt cạnh nhau:
     - **Tab 1 (`Cloud 24/7`):** https://data-lakehouse-lambda-architecture.vercel.app/
     - **Tab 2 (`Hệ thống Lambda`):** https://data-lakehouse-lambda-architecture.vercel.app/lambda *(lúc này đang hiện rõ banner "Hệ thống Lambda hiện chưa bật" và mọi số là `--`)*
   - Mở thêm các tab hậu trường ở cuối trình duyệt (chỉ bấm sang khi thầy muốn xem sâu bên trong):
     - **Tab 3 (`Tra cứu & So sánh`):** https://data-lakehouse-lambda-architecture.vercel.app/explore
     - **Tab 4 (`MinIO Lakehouse Storage`):** `http://localhost:9001` *(đăng nhập sẵn `minioadmin` / `minioadmin` → mở sẵn bucket `warehouse`)*
     - **Tab 5 (`Dagster Orchestration`):** `http://localhost:3000`
     - **Tab 6 (`FastAPI Swagger`):** `http://localhost:8000/docs`

---

## Kịch Bản Trình Diễn 7 Bước (Thao Tác + Lời Giải Thích Với Thầy)

### Bước 1 — Mở màn: Sự minh bạch giữa Cloud 24/7 và Cụm Lambda Máy Bàn (~1.5 phút)

- **Thao tác:**
  1. Chiếu **Tab 1 (`Cloud 24/7`)** đang chạy nến xanh đỏ, sau đó bấm sang **Tab 2 (`Hệ thống Lambda` — `/lambda`)** đang trống trơn (`--`) và hiện thông báo *"Hệ thống Lambda hiện chưa bật"*.
  2. Chuyển sang cửa sổ **PowerShell 1**, gõ lệnh bật cổng kết nối Hybrid:
     ```powershell
     powershell -ExecutionPolicy Bypass -File scripts/start_hybrid_backend.ps1
     ```
  3. Mở **PowerShell 2**, bật luồng giao dịch thật từ sàn Binance chảy vào Kafka:
     ```powershell
     python scripts/stream_binance_live.py --top 5
     ```
  4. Quay lại **Tab 2 (`/lambda`)**, bật gạt **`Tự động làm mới`** (hoặc bấm **`↻ Kiểm tra & Làm mới ngay`**) → toàn bộ nến, VWAP, mốc `W` từ cụm Docker bật lên ngay lập tức.

- **Lời giải thích nói với thầy:**
  > *"Thưa thầy, để hệ thống vừa có link trực tuyến 24/7 cho hội đồng xem bất cứ lúc nào, vừa đảm bảo tính trung thực khoa học, tụi em tách giao diện trên Vercel thành 2 môi trường độc lập:*  
  > *- Trang **Cloud 24/7** nối với Render và kho TiDB Cloud Serverless (nơi tụi em cũng đã triển khai thành công 3 tầng `dbt` Bronze → Silver → Gold trên 200.000 giao dịch).*  
  > *- Còn trang **Hệ thống Lambda** này chỉ chấp nhận dữ liệu thật từ cụm 13 dịch vụ Docker trên máy. Khi máy chưa bật API thì trang để trống `--`, không trộn dữ liệu giả lập. Ngay khi em bật script khởi động, hệ thống mở đường hầm Cloudflare, tự đăng ký địa chỉ lên TiDB và giao diện trên Vercel tự động nhận diện nối thẳng về cụm Kafka – Spark – Iceberg – ClickHouse dưới máy này mà không cần dán link thủ công."*

---

### Bước 2 — Giải thích Hạ tầng Lakehouse & Luồng Tốc Độ Thời Gian Thực (~2 phút)

- **Thao tác:**
  1. Chỉ nhanh cửa sổ **PowerShell 2** đang cuộn liên tục các giao dịch khớp lệnh thật từ WebSocket Binance (`BTCUSDT`, `ETHUSDT`...) đổ vào Kafka.
  2. (Tùy chọn 15 giây) Lướt nhanh qua `docker compose ps` hoặc **Tab 4 (`MinIO Console` — bucket `warehouse`)** cho thầy thấy các file `.parquet` và thư mục `metadata/` thật của bảng **Apache Iceberg `bronze.crypto_trades`**.

- **Lời giải thích nói với thầy:**
  > *"Về luồng dữ liệu đầu vào: module WebSocket thu thập trực tiếp các khớp lệnh `aggTrade` thời gian thực từ sàn Binance đẩy vào **Apache Kafka**. Tại đây tụi em đã cài cơ chế **Sequence Gap Detection**: nếu mạng chập chờn làm ID giao dịch nhảy cóc, một luồng nền sẽ tự động gọi REST API của Binance kéo bù ngầm các giao dịch bị hụt vào lại Kafka; còn gói tin lỗi định dạng sẽ bị đẩy sang **Dead-Letter Queue** chứ không làm đứt luồng.*  
  > *Từ Kafka, dữ liệu rẽ làm hai nhánh song song đúng chuẩn Lambda:*  
  > *- **Speed Layer** dùng **Spark Structured Streaming** gom cửa sổ 1 phút theo giờ khớp lệnh thật (`event_time`), khử trùng trong biên Watermark và ghi nến tạm tính ra ClickHouse `speed_agg` cùng Redis hot cache với chu kỳ 5 giây.*  
  > *- **Batch Layer** lưu trữ bất biến xuống **MinIO theo định dạng bảng Apache Iceberg (ACID)** và kho tích lũy `SilverTradeStore` để định kỳ tái kiểm tra, làm sạch và chốt sổ chính xác."*

---

### Bước 3 — Trình diễn "Trái tim đồ án": `Auto-Correcting Query Merger` & Mốc `W` (~2.5 phút)

- **Thao tác:**
  1. Quay lại **Tab 2 (`/lambda`)**, chỉ vào **4 ô trạng thái dưới thanh giá** (`Luồng phục vụ truy vấn`, `Mốc chốt sổ Watermark W`, `Độ trễ chốt sổ`, `Sai số đối soát`) và **đường thẳng đứng `W`** chia biểu đồ nến thành 2 vùng (bên trái và vùng nền vàng nhạt `Vùng tạm tính (sau W)` bên phải).
  2. Ở thanh bên trái mục **`Chế độ truy vấn cửa sổ`**, lần lượt đổi thử 3 chế độ cho thầy nhìn thanh tỷ lệ xanh/vàng thay đổi trực tiếp:
     - `Lịch sử đã chốt sổ (Trước mốc W)` → 100% nến chuẩn màu xanh (`Case 1`).
     - `Thời gian thực mới nhất (Sau mốc W)` → 100% nến tạm tính màu vàng (`Case 2`).
     - Đổi lại về `Mặc định · Kết hợp (Hybrid)` → ghép cả hai (`Case 3`).

- **Lời giải thích nói với thầy:**
  > *"Đây là thuật toán trọng tâm nhất ở Serving Layer của tụi em — **Auto-Correcting Query Merger** tại FastAPI. Thay vì để người dùng phải tự truy vấn 2 bảng Batch và Speed riêng lẻ, mọi truy vấn `[T_start, T_end)` đều được đối chiếu tự động với mốc chốt sổ **`System Watermark (W)`**:*  
  > *- Nếu khoảng thời gian nằm hoàn toàn trước `W` (**Case 1**), hệ thống đọc 100% từ `batch_agg` đã đối soát chuẩn xác.*  
  > *- Nếu nằm hoàn toàn sau `W` (**Case 2**), hệ thống đọc 100% từ `speed_agg` tức thời.*  
  > *- Quan trọng nhất là **Case 3 (Hybrid)** khi truy vấn cắt ngang qua mốc `W` như trên biểu đồ: thuật toán cắt thành **hai khoảng nửa mở rời nhau** `[T_start, W)` lấy từ Batch ghép với `[W, T_end)` lấy từ Speed. Nhờ quy tắc nửa mở tại đúng biên `W` kết hợp khóa ưu tiên bản ghi đã chốt sổ, hệ thống cam kết **Zero Double-Counting** — tuyệt đối không đếm trùng khối lượng và không bị hở phút nào ở vùng giáp ranh."*

---

### Bước 4 — Trình diễn Tiêm Lỗi, Bảng Cách Ly & Cú Bấm "Tự Động Sửa Sai" (~3 phút — Điểm ăn điểm cao nhất!)

- **Thao tác:**
  1. Trên **Tab 2 (`/lambda`)**, bấm xuống tab **`Chất lượng dữ liệu`** bên dưới biểu đồ để chỉ bảng các bản ghi vi phạm đã bị chặn lại kèm lý do (`dq_error`).
  2. Bấm sang tab **`Đối soát dữ liệu`** cho thầy xem bảng đối chiếu từng phút giữa `speed_agg` và `batch_agg`, chú ý độ trễ mốc `W` hiện tại trên ô **`Mốc chốt sổ (Watermark W)`**.
  3. Mở một tab PowerShell phụ (hoặc tạm mở tab mới cạnh PowerShell 2), bơm thử một đợt dữ liệu có **tiêm lỗi chủ đích (10% bản ghi trùng lặp + 10% giao dịch đến trễ)** thẳng vào Kafka:
     ```powershell
     python scripts/seed_data.py --kafka --count 1500 --symbol BTCUSDT --inject-faults
     ```
  4. Ngay lập tức chạy lệnh **chốt sổ Batch Layer** đọc trực tiếp từ Kafka (thay vì đợi lịch 15 phút của Dagster):
     ```powershell
     docker compose run --rm -e BATCH_FROM_KAFKA=true -e KAFKA_BOOTSTRAP_SERVERS=kafka:9092 batch-pipeline
     ```
  5. Khi lệnh chạy xong (~15–25 giây), bấm **`↻ Kiểm tra & Làm mới ngay`** trên giao diện `/lambda` → chỉ cho thầy thấy **mốc `W` vừa nhảy tiến lên mốc giờ mới**, vùng nến tạm tính màu vàng vừa được chuyển thành nến chốt sổ chuẩn xác, và tab **`Đối soát dữ liệu`** ghi nhận các cửa sổ được chữa lành (`RECONCILED_AND_HEALED`)!

- **Lời giải thích nói với thầy:**
  > *"Bây giờ em xin demo trực tiếp khả năng chịu lỗi và tự sửa sai của hệ thống:*  
  > *1. Đầu tiên ở tab **Chất lượng dữ liệu**, tụi em xây dựng cổng Data Quality chặn các giao dịch giá âm, khối lượng bằng 0 và đặc biệt là chặn riêng bẫy số học `NaN` / `Infinity` (vì trong Spark SQL phép `NaN > 0` vẫn trả về `True`, nếu lọt qua sẽ làm hỏng phép tính VWAP của cả cây nến). Các bản ghi bẩn không bị xóa mất dấu mà bị đưa vào bảng cách ly `dq_quarantine` như thầy thấy trên màn hình.*  
  > *2. Tiếp theo, em vừa bơm vào Kafka một luồng giao dịch bị tiêm lỗi trễ mạng và nhân đôi bản ghi, sau đó kích hoạt chu kỳ **Batch Layer**. Ở đây tụi em giải quyết một bài toán thực tế rất dễ sai là khi một cây nến 1 phút bị cắt ngang qua 2 đợt đọc Kafka hoặc nhận thêm tin đến trễ: nhờ kho tích lũy **`SilverTradeStore`**, Batch xác định đúng các phút bị ảnh hưởng, nạp lại đầy đủ giao dịch của phút đó, khử trùng theo `(symbol, trade_id)` rồi ghi đè phiên bản mới vào bảng `ReplacingMergeTree` của ClickHouse.*  
  > *3. Như thầy vừa thấy trên biểu đồ, ngay sau khi Batch chạy xong và commit offset nguyên tử, **mốc `Watermark W` đã dịch chuyển lên phía trước**: những cây nến trước đó ở Speed Layer có sai lệch tạm thời nay đã tự động được thay thế bằng kết quả chuẩn xác tuyệt đối của Batch Layer (`RECONCILED_AND_HEALED`)."*

---

### Bước 5 — Trình diễn Biến Động Giá, Cảnh Báo Chủ Động & Trang Tra Cứu Đa Coin (~1.5 phút)

- **Thao tác:**
  1. Bấm nhanh qua tab **`Biến động giá`** và **`Trạng thái hệ thống`** dưới biểu đồ để chỉ danh sách nến đột biến (`is_spike`) và hệ thống cảnh báo `AlertManager`, cùng lịch chạy tự động trên **Tab 5 (`Dagster` — `http://localhost:3000`)**.
  2. Chuyển sang **Tab 3 (`Tra cứu & So sánh` — `/explore`)**: chọn thử 3 đồng (`BTC`, `ETH`, `SOL`), chọn múi giờ **`Giờ Việt Nam (GMT+7)`**, bấm **`🔎 Truy vấn dữ liệu`**, chỉ biểu đồ so sánh `%` tăng giảm quy về gốc `0%`, bảng **`Những cây nến biến động mạnh nhất`** và nút **`⬇ Tải bảng (CSV)`**.

- **Lời giải thích nói với thầy:**
  > *"Ngoài việc đối soát, hệ thống tích hợp sẵn bộ phát hiện đột biến giá `SpikeDetector` ngay trên luồng (khi nến nhảy trên 2% hoặc biên độ High-Low vượt 3%) cùng `AlertManager` giám sát 5 quy tắc bất thường như lệch khối lượng quá 5% hay trễ Watermark quá chu kỳ 15 phút của Dagster.*  
  > *Ở trang thứ 3 **Tra cứu & So sánh**, người dùng cuối có thể chọn tối đa 5 đồng coin cùng lúc theo đúng khung ngày giờ Việt Nam `GMT+7`, hệ thống tự động ưu tiên lấy dữ liệu đã lưu trong Lambda Lakehouse để vẽ tương quan `%` tăng trưởng, xếp hạng top nến biến động mạnh và xuất thẳng ra file CSV phục vụ phân tích."*

---

### Bước 6 — Chốt bằng Bảng Kết Quả Thực Nghiệm & Kiểm Thử Tự Động (~1.5 phút)

- **Thao tác:**
  1. Quay lại **Tab 2 (`/lambda`)**, bấm vào tab **`Kết quả thực nghiệm`** bên dưới biểu đồ.
  2. Chỉ cho thầy xem tiểu mục **Giám sát định kỳ mỗi giờ** (do `hourly_monitor.py` tự đo và lưu lịch sử) cùng các tab kết quả chính thức **BM1, BM2, BM3, BM4 & 4 kịch bản Chaos**.

- **Lời giải thích nói với thầy:**
  > *"Cuối cùng là phần đánh giá thực nghiệm định lượng mà nhóm đã đo trên hơn 1,27 triệu giao dịch và kiểm chứng bằng 95 bài Unit Test cùng 18 bài Integration Test:*  
  > *- **Về độ trễ (BM1):** Bộ ghép nối `Query Merger` đạt trung vị `P50 = 62,84 ms`, chỉ chênh khoảng `2,7 ms` so với truy vấn bảng đơn lẻ, chứng tỏ thuật toán tách ghép theo Watermark không gây nghẽn ở tầng phục vụ.*  
  > *- **Về khả năng tự phục hồi (BM2 & 4 kịch bản Chaos):** Trước cả 4 sự cố gồm đứt mạng mất 25% gói tin, tin đến trễ 120 giây vượt Watermark, nhân đôi 1.000 giao dịch trùng và tải đột biến gấp 10 lần, sau khi Batch đối soát thì sai lệch khối lượng đều hồi phục **100% về `0,0%`**.*  
  > *- **Về tối ưu hồ dữ liệu (BM3 — Apache Iceberg Compaction):** Thuật toán `bin-packing` gom `118` tệp Parquet nhỏ xuống còn `10` tệp (giảm `91,5%`), giúp tốc độ đọc trung vị tăng **`1,51 lần`** và giảm mạnh độ dao động độ trễ đọc.*  
  > *- **Về cổng chất lượng dữ liệu (BM4):** Đạt chỉ số **`F1 = 1,0`** tuyệt đối với thông lượng xử lý trung vị hơn **`374.000 bản ghi/giây`**.*  
  > *Phần trình bày và demo trực tiếp của nhóm em đến đây là hoàn tất, em rất mong nhận được câu hỏi và góp ý của thầy ạ!"*

---

## Phụ Lục — 3 Tình Huống Dự Phòng Khi Đang Demo (Để Không Bao Giờ Bị Bối Rối)

1. **Nếu mạng Wifi ở phòng bảo vệ chặn WebSocket sàn Binance (`stream_binance_live.py` báo lỗi kết nối):**
   - Bình tĩnh nói: *"Mạng phòng học đang chặn cổng WebSocket 9443 của sàn quốc tế, em chuyển sang bộ phát luồng giao dịch vào Kafka cục bộ"* rồi chạy ngay:
     ```powershell
     python scripts/seed_data.py --kafka --count 3000 --symbol BTCUSDT --inject-faults
     ```
   - Kafka, Spark Streaming, ClickHouse và giao diện vẫn nhảy số thật 100%!
2. **Nếu thầy hỏi *"Cho thầy xem code chỗ cắt Watermark / chỗ chặn lỗi NaN / chỗ gộp file Iceberg"*:**
   - Mở ngay đúng 3 file trong VS Code:
     - Cắt cửa sổ nửa mở tại `W`: `src/serving_layer/query_merger.py` (dòng `120–212`)
     - Chặn `NaN/Infinity` & khử trùng: `src/data_quality/dq_checks.py` (dòng `85–162`) và `src/speed_layer/window_aggregator.py` (dòng `134–160`)
     - Gộp file nhỏ Iceberg: `src/batch_layer/compaction.py` (dòng `162–205`)
3. **Nếu thầy muốn thấy bộ Unit Test chạy xanh ngay tại chỗ:**
   ```powershell
   python scripts/run_tests.py
   ```
