# Đợt đo lại Thực nghiệm 1 (RQ1) – 2026-12-22

## Thiết lập

- Lệnh: `py -3.10 scripts/benchmarks/bench_latency.py --runs 100 --symbols BTCUSDT ETHUSDT --watermark-offset-hours 0.25 --reference-time 2026-10-17T09:59:00+00:00 --warmup 3 --output results/logs/rq1_rerun_20261222/bench_latency.csv --summary-output results/logs/rq1_rerun_20261222/bench_latency_summary.csv`
- T_now = 2026-10-17 09:59 UTC. W giả lập = T_now − 15 phút = **09:44 UTC**.
- 100 lần đo × 3 truy vấn × 3 chiến lược × 2 cặp = **1 800 dòng**, chạy lúc `2026-12-22 03:55 UTC`.
- Phân vị tính bằng nội suy tuyến tính (`numpy.percentile`, `stats_interp_linear.csv`).

## BTCUSDT (100 lần đo mỗi ô, đơn vị ms)

| Truy vấn | Chiến lược | TB | P50 | P95 | P99 | Min – Max |
|---|---|---|---|---|---|---|
| Q1 | batch_only | 69,26 | 69,17 | 88,26 | 92,89 | 25,30 – 101,09 |
| Q1 | speed_only | 66,02 | 65,57 | 77,20 | 97,53 | 54,93 – 101,94 |
| Q1 | lambda | 69,81 | 67,43 | 82,40 | 99,45 | 56,45 – 139,31 |
| Q2 | batch_only | 63,22 | 61,97 | 71,85 | 88,71 | 15,57 – 88,81 |
| Q2 | speed_only | 63,25 | 60,47 | 72,24 | 80,82 | 50,22 – 157,64 |
| Q2 | lambda | 64,38 | 62,96 | 73,74 | 78,39 | 21,53 – 93,54 |
| Q3 | batch_only | 65,58 | 63,43 | 76,34 | 84,17 | 53,01 – 88,84 |
| Q3 | speed_only | 63,95 | 62,12 | 74,03 | 80,54 | 19,98 – 109,03 |
| Q3 | **lambda** | **192,10** | **190,40** | **211,96** | **215,60** | 153,92 – 215,69 |

## Chi phí thêm của lambda so với batch_only (P50)

| | Case 1 (Q1) | Case 2 (Q2) | Case 3 (Q3) |
|---|---|---|---|
| BTCUSDT | −1,74 ms (0,97×) | +0,99 ms (1,02×) | +126,97 ms (3,00×) |
| ETHUSDT | −0,28 ms (1,00×) | −3,37 ms (0,95×) | +125,15 ms (2,89×) |
| Gộp hai cặp (200 lần) | −1,05 ms (0,98×) | −0,73 ms (0,99×) | +126,05 ms (**2,93×**) |
