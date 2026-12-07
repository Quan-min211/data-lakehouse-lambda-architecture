# Đợt đo lại Thực nghiệm 1 (RQ1) – 2026-12-07

## Thiết lập

- Lệnh: `py -3.10 scripts/benchmarks/bench_latency.py --runs 100 --symbols BTCUSDT ETHUSDT --watermark-offset-hours 0.25 --reference-time 2026-10-17T09:59:00+00:00`
- Code: commit `d8a1787`, không sửa dòng code nào. Script đã nhận offset kiểu số thực và có `--warmup 3` (3 lần gọi khởi động, không tính giờ).
- T_now = 2026-10-17 09:59 UTC (cùng mốc với đợt chính thức 2026-11-11). W giả lập = T_now − 15 phút = **09:44 UTC**.
- 100 lần đo × 3 truy vấn × 3 chiến lược × 2 cặp = **1 800 dòng**, chạy lúc 2026-12-07 05:40 UTC.
- Tiêu chí chọn đợt, chốt trước khi chạy: chỉ chạy một lần và dùng đúng đợt đó. Lần gọi trước đó lỗi ImportError (nhầm Python 3.12), không ghi dòng đo nào (xem `environment.txt`).
- Môi trường: Docker 27.3.1, WSL 2.4.11, kernel 5.15.167.4, Docker VM thấy 16 CPU và 7,57 GiB RAM (không có `.wslconfig`, tức dùng mặc định của WSL2). Trước khi đo, đã đợi job `batch-pipeline` chạy xong (exit 0) và tạm dừng `dagster` trong lúc đo; các dịch vụ khác vẫn chạy.
- Phân vị tính bằng nội suy tuyến tính (`numpy.percentile`), giống Chương 4. Có `bench_latency_summary.csv` do script sinh ra, nhưng file đó dùng phương pháp hạng dưới.

## Định tuyến thực tế

| Truy vấn | Khoảng | Số nến | Trường hợp |
|---|---|---|---|
| Q1 | [T−48h, T−24h) | 105 | Case 1 (chỉ batch) |
| Q2 | [T−5', T) | 5 | Case 2 (chỉ speed) |
| Q3 | [09:29, 09:59), W = 09:44 | 30 | **Case 3 (hybrid)** |

Log ghi nhận đúng CASE_1_HISTORY, CASE_2_REALTIME và CASE_3_HYBRID cho mỗi cặp.

## BTCUSDT (100 lần đo mỗi ô, đơn vị ms)

| Truy vấn | Chiến lược | TB | P50 | P95 | P99 | Min – Max |
|---|---|---|---|---|---|---|
| Q1 | batch_only | 68,69 | 67,48 | 85,40 | 97,41 | 49,87 – 97,77 |
| Q1 | speed_only | 66,08 | 65,87 | 77,55 | 83,08 | 49,24 – 86,18 |
| Q1 | lambda | 68,51 | 69,07 | 83,60 | 86,51 | 51,02 – 91,99 |
| Q2 | batch_only | 62,60 | 62,30 | 75,12 | 79,80 | 49,81 – 83,52 |
| Q2 | speed_only | 62,85 | 63,72 | 77,09 | 80,83 | 49,51 – 83,41 |
| Q2 | lambda | 64,07 | 64,22 | 77,74 | 79,68 | 52,53 – 79,91 |
| Q3 | batch_only | 63,90 | 64,89 | 77,68 | 78,16 | 49,56 – 79,00 |
| Q3 | speed_only | 63,09 | 63,91 | 75,70 | 78,47 | 48,45 – 79,44 |
| Q3 | **lambda** | **192,32** | **190,11** | **222,04** | **225,26** | 163,16 – 228,94 |

## ETHUSDT (100 lần đo mỗi ô, đơn vị ms)

| Truy vấn | Chiến lược | TB | P50 | P95 | P99 | Min – Max |
|---|---|---|---|---|---|---|
| Q1 | batch_only | 63,79 | 63,72 | 76,30 | 77,78 | 48,61 – 77,86 |
| Q1 | speed_only | 61,09 | 61,02 | 72,93 | 76,43 | 47,54 – 76,63 |
| Q1 | lambda | 68,54 | 68,60 | 82,49 | 83,81 | 51,48 – 89,77 |
| Q2 | batch_only | 63,47 | 64,64 | 76,87 | 79,91 | 10,18 – 102,86 |
| Q2 | speed_only | 63,58 | 63,58 | 76,66 | 78,30 | 49,66 – 113,01 |
| Q2 | lambda | 64,44 | 64,36 | 78,18 | 99,91 | 21,78 – 131,51 |
| Q3 | batch_only | 64,73 | 65,22 | 77,80 | 79,56 | 49,94 – 80,37 |
| Q3 | speed_only | 65,04 | 64,82 | 78,71 | 80,56 | 48,58 – 101,43 |
| Q3 | **lambda** | **194,14** | **195,68** | **217,79** | **220,54** | 160,11 – 226,87 |

`speed_agg` không có dữ liệu ETHUSDT trong khoảng Q1, nên ô Q1/speed_only/ETHUSDT trả về 0 nến. Ô này không ảnh hưởng tới phép so sánh lambda với batch_only.

## Chi phí thêm của lambda so với batch_only (P50)

| | Case 1 (Q1) | Case 2 (Q2) | Case 3 (Q3) |
|---|---|---|---|
| BTCUSDT | +1,59 ms (1,02×) | +1,92 ms (1,03×) | +125,22 ms (2,93×) |
| ETHUSDT | +4,88 ms (1,08×) | −0,28 ms (1,00×) | +130,46 ms (3,00×) |
| Gộp hai cặp (200 lần) | +3,50 ms (1,05×) | +0,55 ms (1,01×) | +128,03 ms (**2,97×**) |

Diễn giải: Case 1 và Case 2 chỉ gửi một truy vấn ClickHouse nên chi phí thêm chỉ vài ms, nằm trong biên nhiễu. Case 3 gửi ba truy vấn (batch [start, W), speed [W, end), và speed [start, W) để tính độ lệch tại biên), nên tốn khoảng 3 lần một truy vấn đơn: 193 ≈ 3 × 64 ms. Watermark được đưa vào dạng giả lập nên không tốn lượt khứ hồi; khi đọc `system_watermark` thật sẽ có thêm một truy vấn nữa.

## Đối chiếu với các đợt trước

| Đợt | Q3 lambda P50 | Q3 batch_only P50 | Ghi chú |
|---|---|---|---|
| 2026-11-11 (chính thức cũ) | 64,51 | 60,28 | W = T−24h, Q3 rơi vào Case 2 |
| 2026-11-29 (audit_p0) | 181,93 | 60,85 | Case 3; 30 lần; chỉ BTCUSDT; Q1 = 0 nến |
| **2026-12-07 (đợt này)** | **193,00** | **64,97** | Case 3; 100 lần × 2 cặp; Q1 = 105 nến |

## Hạn chế còn lại

- W vẫn là giả lập (do code cố định `mock_watermark`).
- Chỉ đo thời gian phản hồi, chưa đo độ tươi dữ liệu.
- Dữ liệu nhỏ (5–105 nến mỗi truy vấn), một máy, không giới hạn CPU cho các container.

## Kiểm thử

`pytest tests/test_query_merger.py`: 17 passed, gồm test Case 3 và test dedupe. Toàn bộ test `-m "not integration"`: 95 passed.

## Các chỗ trong bản thảo cần sửa (cho Claude chat)

- Ch1 dòng 121: RQ1 mới. Bảng 1.4 dòng 131.
- Ch4 dòng 62–76: Bảng 4.3, thêm đợt 2026-12-07 và lý do chọn.
- Ch4 dòng 74: bỏ câu "Script hiện chỉ nhận giá trị nguyên" (sai so với code). Bảng 4.4: Q3 giờ là Case 3.
- Ch4 Bảng 4.5, 4.6 và các nhận xét 4.2.2; Mục 4.2.3; Bảng 4.11 dòng RQ1.
- Ch4 Mục 4.1.1 dòng 48: nay đã ghi được phiên bản Docker và bộ nhớ WSL2 (xem phần Thiết lập ở trên).
- Ch5 dòng 19, 34, 74, 88: Case 3 đã được đo; bỏ đề xuất "cho phép nhận số thập phân".
- Ch3 dòng 945 (Case 3 cần bốn lượt khứ hồi) khớp với kết quả mới.
