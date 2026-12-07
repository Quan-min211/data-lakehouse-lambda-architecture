# YÊU CẦU GỬI CLAUDE CHAT

Hãy soạn **Đề cương chi tiết tiểu luận chuyên ngành** thành file Word (.docx, khổ A4), trình bày giống mẫu của Khoa:

- Font Times New Roman 13, giãn dòng 1.3, lề trái 3 cm, lề phải 2 cm, trên/dưới 2 cm. Toàn văn tối đa 3 trang.
- Góc trên bên trái có hai dòng in đậm: tên Trường và tên Khoa. Tiêu đề "ĐỀ CƯƠNG CHI TIẾT TIỂU LUẬN CHUYÊN NGÀNH" in hoa, đậm, căn giữa.
- Phần thông tin là các dòng "Nhãn: nội dung" không in đậm. Các nhãn "Nhiệm vụ của tiểu luận:", "Đề cương viết tiểu luận:", "Kế hoạch thực hiện:" in đậm và thụt đầu dòng.
- Nhiệm vụ và các chương trình bày bằng gạch đầu dòng "–". Tên chương in đậm, nội dung chương viết liền một đoạn, các ý cách nhau bằng dấu chấm phẩy.
- "Phần MỞ ĐẦU", "Phần NỘI DUNG", "Phần KẾT LUẬN" in đậm.
- Kế hoạch thực hiện là bảng 4 cột: STT | Thời gian | Công việc | Ghi chú. Hàng tiêu đề in đậm, kẻ viền đủ.
- Cuối trang là khối chữ ký hai cột. Cột trái: "Ý kiến của giáo viên hướng dẫn" và dòng "(Ký và ghi rõ họ tên)". Cột phải: "TP. Hồ Chí Minh, ngày … tháng … năm 20…", "Người viết đề cương", rồi họ tên hai sinh viên.
- Giữ nguyên văn và giữ nguyên các số trích dẫn [n] trong nội dung bên dưới. Không thêm, bớt hay suy diễn số liệu.

---

# NỘI DUNG ĐỀ CƯƠNG

**Trường Đại học Công nghệ Kỹ thuật TP.HCM**
**Khoa: Công nghệ Thông tin**

## ĐỀ CƯƠNG CHI TIẾT TIỂU LUẬN CHUYÊN NGÀNH

Họ và tên sinh viên thực hiện: Nguyễn Đặng Quốc Anh  Mã số sinh viên: 23133004
Họ và tên sinh viên thực hiện: Phạm Minh Quân  Mã số sinh viên: 23133060
Thời gian làm tiểu luận: từ 19/08/2026 đến [ngày nộp báo cáo]
Chuyên ngành: Kỹ thuật Dữ liệu
Tên tiểu luận: Thiết kế và triển khai hệ thống Data Lakehouse theo kiến trúc Lambda hỗ trợ đối soát dữ liệu thời gian thực cho thị trường tiền mã hóa
Giáo viên hướng dẫn: ThS. Đoàn Minh Trí

**Nhiệm vụ của tiểu luận:**

– Thu thập luồng khớp lệnh Binance (aggTrade) của BTCUSDT và các cặp USDT có khối lượng lớn qua Kafka. Xây dựng hợp đồng dữ liệu JSON Schema và bộ tiêm lỗi có kiểm soát (trùng lặp, trễ, sai thứ tự, sai lược đồ).

– Hiện thực tầng tốc độ bằng Spark Structured Streaming (cửa sổ 1 phút, watermark), và tầng lô theo mô hình Medallion Bronze → Silver → Gold. Tầng Bronze lưu trên Apache Iceberg/MinIO, có cổng kiểm soát chất lượng và bảng cách ly dữ liệu lỗi. Điều phối tầng lô bằng Dagster.

– Xây dựng tầng phục vụ FastAPI với thuật toán hợp nhất truy vấn AutoCorrectingQueryMerger. Thuật toán chia ba trường hợp theo mốc watermark, ưu tiên dữ liệu batch khi khử trùng lặp và báo cáo độ lệch đối soát. Kèm theo là dashboard Streamlit giám sát nến OHLCV/VWAP, chất lượng dữ liệu và cảnh báo đột biến giá.

– Đóng gói 14 dịch vụ bằng Docker Compose trên máy 16 GB RAM. Thực nghiệm định lượng ba câu hỏi nghiên cứu: độ trễ truy vấn (RQ1), độ chính xác tái xử lý và đối soát (RQ2), hiệu quả gộp tệp nhỏ trên Iceberg (RQ3). Đánh giá cổng chất lượng dữ liệu, kiểm thử hỗn loạn và viết báo cáo.

**Đề cương viết tiểu luận:**

**Phần MỞ ĐẦU:** bối cảnh giao dịch tiền mã hóa liên tục 24/7; mục tiêu của đề tài; phương pháp nghiên cứu khoa học thiết kế (Design Science Research) kết hợp thực nghiệm định lượng có kiểm soát; bố cục báo cáo.

**Phần NỘI DUNG:**

– **Chương 1. Tổng quan và đặt vấn đề:** đặc thù giao dịch của thị trường tiền mã hóa và nhu cầu của người dùng; phân tích các giải pháp liên quan; vấn đề tệp nhỏ và lệch pha dữ liệu giữa luồng nhanh và luồng lô; ba câu hỏi nghiên cứu RQ1–RQ3; mục tiêu, đối tượng, phạm vi; phương pháp nghiên cứu và đóng góp của đề tài.

– **Chương 2. Cơ sở lý thuyết và nền tảng công nghệ cốt lõi:** từ kho dữ liệu, hồ dữ liệu đến Lakehouse và kiến trúc Medallion; kiến trúc Lambda, đối sánh với Kappa và mô hình toán học đánh giá độ lệch đối soát; định dạng bảng mở Apache Iceberg và bài toán tệp nhỏ; thời gian sự kiện, watermark, Spark Structured Streaming và năm bài toán biên của luồng dữ liệu; ClickHouse (lưu trữ theo cột, ReplacingMergeTree) và Redis; hợp đồng dữ liệu, cách ly dữ liệu lỗi, kiểm thử hỗn loạn.

– **Chương 3. Thiết kế kiến trúc hệ thống và hiện thực hóa pipeline:** hợp đồng dữ liệu, chỉ số nghiệp vụ OHLCV/VWAP và kiến trúc tổng thể năm phân hệ; phân hệ thu thập (WebSocket, Kafka producer, bộ tiêm lỗi, bù dữ liệu thiếu); tầng tốc độ (cửa sổ, watermark, phát hiện đột biến giá, ghi ClickHouse và Redis); tầng lô (Bronze/Silver/Gold, gộp tệp nhỏ và dọn snapshot Iceberg, điều phối Dagster, mô hình dbt); tầng phục vụ (FastAPI, AutoCorrectingQueryMerger, bộ đọc watermark, dashboard); đóng gói container và ngân sách bộ nhớ.

– **Chương 4. Triển khai thực nghiệm, đánh giá hiệu năng và kiểm toán đối soát:** môi trường và kịch bản đo; thực nghiệm 1 – độ trễ truy vấn P50/P95/P99 của Batch-only, Speed-only và Lambda Merge; thực nghiệm 2 – độ chính xác tái xử lý; thực nghiệm 3 – hiệu quả gộp tệp nhỏ trên Iceberg; thực nghiệm 4 – cổng kiểm soát chất lượng và cách ly lỗi; kiểm thử hỗn loạn; thảo luận các đánh đổi kỹ thuật.

**Phần KẾT LUẬN (Chương 5):** mức độ hoàn thành so với mục tiêu; trả lời ba câu hỏi nghiên cứu; hạn chế và thách thức còn tồn tại; định hướng phát triển cho khóa luận tốt nghiệp.

**Tài liệu tham khảo chính:** Lambda Architecture [3] và Kappa [8], Lakehouse [5], mô hình Dataflow và watermark [2], Spark Structured Streaming [6], [7], Apache Kafka [10], Apache Iceberg [11], [13], ClickHouse [19], [20], phương pháp khoa học thiết kế [14], kiểm thử hỗn loạn [23], Binance Spot API [1] (danh mục đầy đủ ở cuối báo cáo).

**Kế hoạch thực hiện:**

| STT | Thời gian | Công việc | Ghi chú |
|:---:|:---|:---|:---|
| 1 | 19/08–28/08/2026 | Chốt đề tài, khảo sát bài toán, slide đề xuất; dựng Docker Compose; thu thập Binance WebSocket, hợp đồng dữ liệu, bộ tiêm lỗi, Kafka producer | Kế hoạch 13 tuần |
| 2 | 01/09–06/09/2026 | Lấy dữ liệu Binance REST, sinh dữ liệu mô phỏng; nền tảng Iceberg; tầng tốc độ Spark Streaming; Query Merger; dashboard Streamlit ban đầu | Chương 3 |
| 3 | 07/09–15/09/2026 | Điều phối tầng lô bằng Dagster, đồng bộ ClickHouse; báo cáo tiến độ | Báo cáo tiến độ |
| 4 | 16/09–30/09/2026 | Viết script ba benchmark; sửa lỗi Spark trên Docker; mô hình dbt; bảng cách ly lỗi; 18 bài kiểm thử tích hợp | Kiểm thử |
| 5 | 01/10–17/10/2026 | Sinh dữ liệu chuẩn cho BM2; tích hợp đầu-cuối; số liệu kiểm toán đối soát; kiểm thử hỗn loạn | RQ2 |
| 6 | 18/10–30/10/2026 | Fail closed khi mất dữ liệu Kafka; RocksDB state store; tự bù dữ liệu thiếu; bảo trì bảng Iceberg; viết Chương 2 | RQ3 |
| 7 | 08/11–12/11/2026 | Hoàn thiện pipeline; chạy lại và cập nhật bốn bộ benchmark | Chương 4 |
| 8 | 13/11–22/11/2026 | Viết bản thảo Chương 1–5; vẽ hình, bảng số liệu | Bản thảo |
| 9 | 27/11–30/11/2026 | Web demo trên đám mây; kiểm toán mã nguồn ba phần; đồng bộ báo cáo với mã nguồn; bản rút gọn | Validation |
| 10 | 01/12/2026–[ngày nộp] | Hoàn chỉnh báo cáo, slide, video demo; chuẩn bị bảo vệ | Báo cáo |

---

*Ghi chú cho Claude chat:* hai chỗ "[ngày nộp báo cáo]" và "[ngày nộp]" để nguyên dạng chỗ trống, người dùng sẽ tự điền.
