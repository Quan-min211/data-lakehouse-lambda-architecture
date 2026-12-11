# Configs
Thư mục chứa cấu hình cho từng dịch vụ trong hệ thống.

| Thư mục | Dịch vụ | Mô tả |
|:---|:---|:---|
| `kafka/` | Apache Kafka | `topics.yaml`: đặc tả topic, tầng tốc độ tạo topic còn thiếu |
| `clickhouse/` | ClickHouse | `init.sql`: DDL chạy khi container khởi tạo |
| `redis/` | Redis | `redis.yaml`: key_prefix, TTL cho khóa `:latest` |

Cấu hình Spark/Iceberg nằm trong `src/batch_layer/iceberg_utils.py` và `docker-compose.yml`; Dagster nạp `dagster_project/repository.py` trực tiếp. Cờ `BATCH_MEDALLION_ICEBERG` bật pipeline Iceberg Bronze → Silver → Gold cho cả batch runner và Dagster; schema Silver/Gold được cấu hình bằng `MEDALLION_SILVER_TABLE`, `MEDALLION_GOLD_TABLE` trong `.env` (xem `.env.example`). Dagster và batch runner dùng chung volume `spark-ivy-cache` để Spark driver tìm thấy JAR Iceberg/Hadoop đã tải.

Giới hạn RAM của container Dagster được đặt qua `DAGSTER_MEM_LIMIT` trong `.env` (mặc định `2g`). Medallion chạy Spark driver và giữ dữ liệu của mỗi chunk Kafka trong cùng container; giới hạn `1g` có thể làm JVM mất kết nối Py4J khi Spark đang ghi Iceberg. Tăng giới hạn này cần chừa đủ RAM trong Docker Desktop cho Kafka, Spark và các dịch vụ còn lại.
