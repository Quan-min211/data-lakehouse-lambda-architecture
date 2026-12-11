# Tổng Quan Nội Dung Trình Bày Báo Cáo Đồ Án (Trọng Tâm Bảo Vệ)

> **Đề tài:** Thiết kế và triển khai hệ thống Data Lakehouse theo kiến trúc Lambda hỗ trợ đối soát dữ liệu thời gian thực cho thị trường tiền mã hóa  
> **Sinh viên thực hiện:** Nguyễn Đặng Quốc Anh (`23133004`) · Phạm Minh Quân (`23133060`) — **GVHD:** ThS. Đoàn Minh Trí

---

## 1. Bài Toán Cốt Lõi & Điểm Khác Biệt Của Đề Tài

Dữ liệu giao dịch tiền mã hóa (Binance) chảy liên tục với tốc độ cao nhưng luôn gặp sự cố thực tế: **rớt gói tin WebSocket, nghẽn mạng làm tin đến trễ, phát lặp bản ghi khi kết nối lại, và sinh hàng nghìn file nhỏ trên hồ dữ liệu**.

- **Nếu chỉ dùng Streaming (Speed):** Phản hồi tức thì nhưng số liệu dễ bị lệch (thiếu/trùng khối lượng) và bỏ sót giao dịch đến trễ quá ngưỡng chờ.
- **Nếu chỉ dùng Batch Lakehouse:** Chuẩn xác tuyệt đối và có giao dịch ACID, nhưng trễ theo chu kỳ lập lịch (15 phút/lần).
- **Giải pháp của nhóm — *Auto-Correcting Lambda Lakehouse*:** Kết hợp cả hai luồng và xây dựng **cơ chế tự động đối soát & tự sửa sai theo mốc chốt sổ `System Watermark (W)`**, đảm bảo người dùng vừa xem được nến tức thời, vừa tự động nhận dữ liệu đã chốt sổ chuẩn xác mà **không bao giờ bị đếm trùng (Zero Double-Counting)**.

---

## 2. Cách Nhóm Xây Dựng Hệ Thống (Kiến Trúc Thực Thi)

Hệ thống được đóng gói hoàn chỉnh thành **13 dịch vụ Docker Compose** trên máy cục bộ và mở rộng thêm **nhánh Hybrid Cloud 24/7 (`$0`)** để trình diễn trực tiếp:

```
Binance WebSocket / REST ──► Kafka (Event Bus + DLQ)
                                │
        ┌───────────────────────┴───────────────────────┐
        ▼ (Nhánh Tốc Độ - Speed Layer)                  ▼ (Nhánh Lô - Batch Layer / 15 phút)
Spark Structured Streaming                     MinIO + Apache Iceberg (Bronze ACID)
  ├─► Redis (:latest hot cache)                + SilverTradeStore (tích lũy phân vùng)
  └─► ClickHouse `speed_agg` (Tạm thời)          └─► DQ Gate + Khử trùng + Tính lại OHLCV/VWAP
        │                                              ├─► ClickHouse `batch_agg` (Chuẩn xác)
        │                                              ├─► ClickHouse `dq_quarantine` (Cách ly lỗi)
        │                                              └─► Nâng mốc `system_watermark (W)`
        └───────────────────────┬───────────────────────┘
                                ▼ (Tầng Phục Vụ - Serving Layer)
             FastAPI `Auto-Correcting Query Merger` + AlertManager
                                │
        ┌───────────────────────┴───────────────────────┐
        ▼                                               ▼
Streamlit cục bộ & Trang `/lambda`             Trang `/` (Cloud 24/7: Render + TiDB Cloud + dbt)
(Chỉ nối cụm Docker thật qua Tunnel)           & Trang `/explore` (Tra cứu, so sánh đa coin, xuất CSV)
```

- **Phân tách minh bạch khi Demo:** Trang Web trên Vercel tách rõ **Cloud 24/7** (`index.html` — chạy liên tục với Render + TiDB Cloud, vận hành `3/3` mô hình `dbt` Medallion `Bronze → Silver → Gold`) và **Hệ thống Lambda Máy bàn** (`lambda.html` — chỉ đọc dữ liệu từ cụm Docker thật; khi tắt máy bàn sẽ báo chưa bật và để trống `--`, tuyệt đối không trộn số liệu mô phỏng).

---

## 3. Bốn Thuật Toán & Cơ Chế Kỹ Thuật Nổi Bật Nhất

### 3.1. Thuật toán `Auto-Correcting Query Merger` phân luồng theo `Watermark (W)`
Mọi truy vấn khoảng thời gian `[T_start, T_end)` tại FastAPI tự động đọc mốc chốt sổ `W` mới nhất của Batch Layer và cắt theo **khoảng nửa mở** (`window_start >= start AND window_start < end`):
1. **Case 1 — Lịch sử (`T_end <= W`):** Đọc 100% từ `batch_agg` (trạng thái `RECONCILED`).
2. **Case 2 — Thời gian thực (`T_start >= W`):** Đọc 100% từ `speed_agg` (trạng thái `PROVISIONAL`).
3. **Case 3 — Giao thoa lai (`T_start < W < T_end`):** Tự động tách đôi tại `W`:
   - Đoạn `[T_start, W)` lấy từ `batch_agg` + đoạn `[W, T_end)` lấy từ `speed_agg`.
   - Hai khoảng nửa mở rời nhau hoàn toàn → **Zero Double-Counting**, không hở biên; lớp bảo vệ phụ `_dedupe_prefer_batch` luôn ưu tiên bản ghi `RECONCILED` nếu trùng khóa `(symbol, window_start)`.
   - Đồng thời đo tức thời **sai số đối soát vùng biên** `|VWAP_speed - VWAP_batch|` trên đúng phút chung muộn nhất trước `W`.

### 3.2. Tái tính toán cửa sổ bị ảnh hưởng (`SilverTradeStore` + `ReplacingMergeTree`)
- **Vấn đề thực tế:** Khi Batch đọc tiếp phần offset mới từ Kafka, một cây nến 1 phút có thể bị cắt đôi qua 2 lần chạy hoặc nhận thêm giao dịch đến trễ. Nếu chỉ gộp dữ liệu mới rồi ghi đè vào ClickHouse, cây nến thiếu sẽ đè mất cây nến đủ cũ.
- **Cách giải quyết:** Lưu tích lũy bản ghi sạch vào kho phân vùng `symbol/YYYY-MM-DD/HH.jsonl`. Mỗi chu kỳ Batch chỉ xác định **tập cửa sổ 1 phút bị ảnh hưởng (`affected_windows`)**, nạp lại **toàn bộ** giao dịch của các phút đó, khử trùng theo `(symbol, trade_id)` (giữ `ingestion_time` mới hơn), tính lại nến đầy đủ rồi đồng bộ sang ClickHouse `ReplacingMergeTree(created_at)` → đảm bảo **tính lũy đẳng (Idempotent)**.

### 3.3. Xử lý luồng Event-Time, Khử trùng có biên nhớ & Phát hiện biến động (`WindowAggregator`)
- Tính cửa sổ Tumbling 1 phút theo **giờ khớp lệnh thật (`trade_time`)** thay vì giờ máy chủ nhận tin.
- Kết hợp `withWatermark("event_time", "1 minute")` và `dropDuplicatesWithinWatermark(["symbol", "trade_id"])`: vừa chặn nhân đôi khối lượng khi mạng phát lặp, vừa tự động giải phóng bộ nhớ trạng thái (state) của Spark Streaming để chạy dài hạn không tràn RAM.
- Tính `VWAP = Σ(price × quantity) / Σ(quantity)` và gắn cờ đột biến giá **`is_spike = 1`** ngay trên luồng khi `|Close - Open| / Open ≥ 2%` hoặc `(High - Low) / Low ≥ 3%`.

### 3.4. Đối soát tự lành (`Reconciliation`) & Gộp tệp nhỏ Iceberg (`Bin-Packing Compaction`)
- **Chuẩn hóa phân loại đối soát dùng chung** giữa Batch và API: một cửa sổ được coi là khớp (`MATCHED`) khi đồng thời `|ΔVWAP| < 10⁻⁴` và độ lệch khối lượng tương đối `ΔV% < 10⁻⁴%`; nếu Speed từng lệch nhưng Batch đã sửa lại chuẩn xác, hệ thống gắn nhãn **`RECONCILED_AND_HEALED`**.
- **Giải bài toán Small File Problem trên Iceberg:** Thực thi `CALL iceberg_catalog.system.rewrite_data_files(..., strategy => 'binpack')` gom các tệp Parquet nhỏ (`< 64 MB`) về tệp chuẩn `128 MB`, kết hợp viết lại manifest và dọn snapshot cũ trên MinIO.

---

## 4. Hệ Thống Phòng Thủ & Xử Lý Lỗi Đa Tầng (Điểm Nhấn Khi Vấn Đáp)

Nhóm thiết kế cơ chế chịu lỗi **5 lớp từ đầu nguồn đến giao diện**, không để dữ liệu bẩn làm sập pipeline hoặc làm sai lệch nến:

1. **Tự phát hiện đứt chuỗi & Bù dữ liệu ngầm ở đầu nguồn (`binance_ws.py`):**
   - Theo dõi liên tục `expected_trade_id = last_trade_id + 1` cho từng cặp coin.
   - Ngay khi phát hiện hụt chuỗi (`tid > expected_tid`), một luồng nền (`ThreadPoolExecutor`) tự động gọi Binance REST `/api/v3/aggTrades` chia trang bù lại tối đa `10,000` giao dịch vào Kafka (có cơ chế đợi `Retry-After` khi gặp giới hạn tốc độ `HTTP 429/418`). Nếu đứt mạng quá lâu vượt trần, phần còn lại được chuyển giao cho Batch Layer xử lý.
   - Gói tin hỏng JSON hoặc thiếu trường bắt buộc được đẩy sang **Kafka Dead-Letter Queue (DLQ)**, giữ kết nối WebSocket chạy liên tục.
2. **Cổng kiểm soát chất lượng dữ liệu & Bảng cách ly (`dq_checks.py` + `dq_quarantine`):**
   - Xử lý triệt để **bẫy số học `NaN` / `±Infinity`**: trong Python phép `NaN <= 0` trả về `False`, và trong Spark SQL phép `NaN > 0` trả về `True` (dễ làm lọt `NaN` vào phép tính VWAP gây hỏng toàn bộ cây nến). Nhóm chặn tường minh bằng `math.isfinite()` và `~F.isnan()` trước khi kiểm tra dấu `price > 0`, `quantity > 0`.
   - Bản ghi vi phạm **không bị xóa mất dấu** mà được gắn mã lỗi `dq_error` và lưu vào bảng cách ly `dq_quarantine` (hiển thị trực tiếp trên giao diện để kiểm toán).
3. **Commit Offset nguyên tử (Chống mất dữ liệu khi sập giữa chừng):**
   - Batch Layer chỉ lưu tiến độ đọc Kafka **sau khi** đã ghi dữ liệu bền vững, sử dụng kỹ thuật ghi ra file tạm `.tmp` rồi gọi `os.replace()` nguyên tử để file checkpoint không bao giờ bị hỏng nếu tiến trình bị ngắt đột ngột.
4. **Cảnh báo bất thường chủ động (`AlertManager` — 5 quy tắc):**
   - Tự động phát cảnh báo `WARNING` / `CRITICAL` cho 5 nhóm sự cố: lệch khối lượng `VOLUME_DRIFT > 5%`, tăng vọt bản ghi cách ly `QUARANTINE_SPIKE`, trễ mốc chốt sổ `STREAMING_LAG` (`> 15 phút` / `≥ 30 phút`, có cơ chế *cooldown* chống báo lặp khi tải lại trang), đứt chuỗi `SEQUENCE_GAP`, và biến động giá `PRICE_SPIKE`.
5. **Thích ứng giới hạn môi trường Cloud thực tế:**
   - Dùng endpoint `data-api.binance.vision` + máy chủ Singapore để tránh lỗi sàn Binance chặn IP Mỹ (`HTTP 451`), có vòng lặp đánh thức Render cold-start (`45s`) kèm kéo bù 6 giờ nến 1 phút, và gom lô ghi TiDB mỗi `60s` để không vượt hạn mức miễn phí.

---

## 5. Kết Quả Thực Nghiệm & Kiểm Chứng Nổi Bật (Số Liệu Cầm Tay Khi Bảo Vệ)

| Hạng mục kiểm chứng | Kết quả đo thực tế | Ý nghĩa cốt lõi khi trình bày |
|:---|:---|:---|
| **BM1 — Độ trễ truy vấn** | `Query Merger P50 = 62.84 ms` (so với `batch_agg` đơn lẻ `60.12 ms`) | Tầng ghép nối tự động chỉ chênh `~2.72 ms` (trong ngưỡng nhiễu đo), không gây nghẽn cổ chai ở Serving Layer. |
| **BM2 & 4 kịch bản Chaos** | **4/4 ĐẠT** — Độ lệch sau đối soát về **`0.0%`** (`t_conv` từ `3.5 ms` đến `61.8 ms`) | Tự phục hồi 100% trước 4 lỗi nặng: mất 25% chuỗi tin, tin trễ 120s vượt watermark, lặp gấp đôi 1,000 giao dịch, và tải đột biến ×10 (`5,000` giao dịch). |
| **BM3 — Iceberg Compaction** | Giảm **`118 → 10` tệp (`-91.5%`)** trong `17.54s`; đọc nhanh hơn **`1.51×`** (warm median `1821.8 ms → 1206.4 ms`) | Giải quyết hiệu quả *Small File Problem* và giảm mạnh độ dao động độ trễ đọc (`stddev` giảm từ `1553 ms` xuống `55.5 ms`). |
| **BM4 — Cổng chất lượng (DQ)** | **`Precision = 1.0`, `Recall = 1.0`, `F1 = 1.0`** trên `16,018` bản ghi | Bắt chính xác 100% (`874` lỗi tiêm + `1,018` bản trùng), thông lượng trung vị đạt **`~374,895 bản ghi/giây`**. |
| **Kiểm thử tự động & `dbt`** | **`95/95` Unit Tests + `18/18` Integration Tests + `10/10` `dbt test` PASS** | Đảm bảo tính đúng đắn toàn cục cả trên cụm Docker máy bàn lẫn kho TiDB Cloud (`200,000` giao dịch thật). |

---

## 6. Gợi Ý Luồng Thuyết Trình Ngắn Gọn (10 – 12 Phút / ~10 Slide)

1. **Đặt vấn đề (1 phút):** Xung đột giữa *Tốc độ* và *Độ chính xác* trong dữ liệu giao dịch Crypto thời gian thực.
2. **Kiến trúc tổng thể (1.5 phút):** Sơ đồ 3 tầng Lambda Lakehouse (Docker 13 services) + mô hình triển khai Hybrid Cloud 24/7 minh bạch.
3. **Điểm nhấn thuật toán 1 (2 phút):** `Auto-Correcting Query Merger` cắt cửa sổ nửa mở tại `Watermark (W)` → Zero Double-Counting.
4. **Điểm nhấn thuật toán 2 (1.5 phút):** `SilverTradeStore` tái tổng hợp cửa sổ bị ảnh hưởng + `WindowAggregator` xử lý Event-Time & khử trùng có biên nhớ.
5. **Cơ chế phòng thủ & xử lý lỗi 5 lớp (2 phút):** Tự bù gap qua REST + DLQ, chặn bẫy `NaN/Inf` + bảng cách ly `dq_quarantine`, commit offset nguyên tử, và 5 quy tắc cảnh báo `AlertManager`.
6. **Live Demo trực quan (2 phút):** Mở song song trang Cloud 24/7, trang Lambda Docker (xem nến, đường cắt `W`, bảng cách ly lỗi) và trang Tra cứu đa coin.
7. **Kết quả thực nghiệm & Kết luận (1.5 phút):** Bảng tóm tắt BM1–BM4, 4 kịch bản Chaos hồi phục 100%, nhận xét khách quan về giới hạn thực nghiệm và hướng mở rộng.
