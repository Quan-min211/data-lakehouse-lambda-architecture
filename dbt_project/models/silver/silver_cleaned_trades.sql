{{ config(
    materialized=('incremental' if target.type == 'spark' else 'table'),
    file_format=('parquet' if target.type == 'spark' else none),
    incremental_strategy=('insert_overwrite' if target.type == 'spark' else none),
    partition_by=(['trade_date'] if target.type == 'spark' else none)
) }}

{% if target.type == 'spark' and is_incremental() %}
-- Ngày bị ảnh hưởng = ngày giao dịch của các bản ghi Bronze mới (kể cả giao dịch trễ
-- rơi vào ngày cũ). insert_overwrite ghi đè cả partition nên phải tính lại trọn ngày đó.
with affected_dates as (
    select distinct to_date(trade_time_ts) as trade_date
    from {{ ref('bronze_crypto_trades') }}
    where bronze_written_at > (
        select coalesce(max(bronze_written_at), cast('1970-01-01' as timestamp))
        from {{ this }}
    )
),

valid_records as (
{% else %}
with valid_records as (
{% endif %}
    select
        *,
        -- Deduplicate giống clean_and_deduplicate() của Python: bản ingestion_time
        -- mới nhất thắng (thiếu thì lấy trade_time); hòa thì giữ bản đến trước
        row_number() over (
            partition by symbol, trade_id
            order by coalesce(ingestion_time, trade_time) desc, bronze_written_at asc
        ) as dedupe_rank
    from {{ ref('bronze_crypto_trades') }}
    where trade_id is not null
      and trade_id >= 0
      and symbol is not null
      and trim(symbol) != ''
{% if target.type == 'spark' %}
      and not isnan(price)
      and not isnan(quantity)
      -- Spark SQL không có hàm isinf(); so trị tuyệt đối với vô cực để chặn cả +inf
      -- và -inf, đồng bộ với math.isfinite() của dq_checks.py
      and abs(price) != cast('Infinity' as double)
      and abs(quantity) != cast('Infinity' as double)
{% endif %}
      and price > 0
      and quantity > 0
      and trade_time > 0
{% if target.type == 'spark' and is_incremental() %}
      -- Lọc TRƯỚC row_number() để Spark không quét toàn bộ lịch sử Bronze
      and to_date(trade_time_ts) in (select trade_date from affected_dates)
{% endif %}
)

select
    trade_id,
    symbol,
    price,
    quantity,
    trade_time,
    trade_time_ts,
    is_buyer_maker,
    ingestion_time,
    is_injected,
    fault_type,
    batch_run_id,
    bronze_written_at,
{% if target.type == 'spark' %}
    to_date(trade_time_ts) as trade_date,
    current_timestamp() as silver_written_at
{% else %}
    date(trade_time_ts) as trade_date,
    current_timestamp(3) as silver_written_at
{% endif %}
from valid_records
where dedupe_rank = 1
