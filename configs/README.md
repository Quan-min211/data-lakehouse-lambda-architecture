# Configs
Thư mục chứa cấu hình cho từng dịch vụ trong hệ thống.

| Thư mục | Dịch vụ | Mô tả |
|:---|:---|:---|
| `kafka/` | Apache Kafka | `topics.yaml`: đặc tả topic, tầng tốc độ tạo topic còn thiếu |
| `clickhouse/` | ClickHouse | `init.sql`: DDL chạy khi container khởi tạo |
| `redis/` | Redis | `redis.yaml`: key_prefix, TTL cho khóa `:latest` |

Cấu hình Spark/Iceberg nằm trong `src/batch_layer/iceberg_utils.py` và `docker-compose.yml`; Dagster nạp `dagster_project/repository.py` trực tiếp.
