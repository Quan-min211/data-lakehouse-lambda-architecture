# RQ3 - Đo lại hiệu quả gộp tệp Iceberg (2026-12-24)

Đợt đo thật (`mode=real`), chạy bằng image `batch-pipeline` và `bench_compaction.py --runs 20`.

| Chỉ số | Trước | Sau | Thay đổi |
| :--- | ---: | ---: | :--- |
| Số tệp Parquet | 76 | 9 | giảm 88,2% |
| Tổng dung lượng (MB) | 6,43 | 6,14 | giảm 4,5% |
| Trung bình mỗi tệp (MB) | 0,08 | 0,68 | |
| Trung vị đọc, 19 lượt ấm (ms) | 988,2 | 464,0 | nhanh hơn 2,13 lần |
| Độ lệch chuẩn, 19 lượt ấm (ms) | 88,0 | 39,9 | giảm 2,2 lần |

Thời gian gộp tệp: 3,12 giây.

## Điều kiện đo

- MinIO và Iceberg REST tạm, tách khỏi cụm chính; bảng Bronze của cụm chính không bị ghi.
- Dữ liệu nền: 299.952 giao dịch BTCUSDT lấy mẫu từ Silver store (3 ngày: 29/11, 07/12, 10/12).
- Tệp nhỏ: 68 lô, tối đa 25 bản ghi mỗi lô, từ `btcusdt_mock_aggtrades.json`, bằng `prepare_small_files.py`.
- Có 3 lượt đọc khởi động không tính giờ trước mỗi pha.

## Lưu ý khi sử dụng

- Bảng nhỏ hơn đợt 2026-12-22 (6,43 MB so với 43,70 MB), nên không so trực tiếp số ms giữa hai đợt.
- Hai lần chạy trước bị hủy giữa chừng vì đồng hồ máy ảo Docker nhảy khoảng 69 giây, Iceberg từ chối commit. Lần này chạy trọn vẹn; độ trễ đo bằng `time.perf_counter()` nên không phụ thuộc đồng hồ hệ thống.
- Số MB của đợt 2026-12-22 04:06 (43,70 / 43,57) không còn đối chiếu được với kho lưu trữ: catalog và dữ liệu MinIO hiện tại chỉ bắt đầu từ 05:46 cùng ngày.
