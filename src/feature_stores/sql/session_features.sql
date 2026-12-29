-- Định nghĩa DUY NHẤT của feature: training, materialize và ghi online đều đọc view này nên không lệch nhau.
-- Mỗi dòng là một sự kiện kèm hành vi của phiên TÍNH ĐẾN sự kiện đó (không nhìn về tương lai).
-- Mọi cửa sổ đều PARTITION BY user_session để điều kiện lọc theo phiên được đẩy xuống index.
SELECT
    event_timestamp,
    user_id,
    product_id,
    user_session,
    event_type,
    price,
    brand,
    category_code_level1,
    category_code_level2,
    event_weekday,
    activity_count,
    is_purchased,
    count(*) OVER session_so_far AS session_events,
    sum(first_of_product) OVER session_so_far AS session_products,
    sum((event_type = 'cart')::int) OVER session_so_far AS session_carts,
    extract(epoch FROM event_timestamp - min(event_timestamp) OVER session_so_far)::bigint AS session_seconds,
    product_events,
    (product_carts > product_purchases)::int AS product_in_cart,
    kafka_timestamp_ms,
    kafka_offset,
    to_timestamp(kafka_timestamp_ms / 1000.0) AT TIME ZONE 'UTC' AS source_timestamp
FROM (
    SELECT
        e.*,
        (row_number() OVER product_so_far = 1)::int AS first_of_product,
        count(*) OVER product_so_far AS product_events,
        sum((event_type = 'cart')::int) OVER product_so_far AS product_carts,
        sum((event_type = 'purchase')::int) OVER product_so_far AS product_purchases
    FROM (
        -- Producer gửi lại từ đầu file mẫu mỗi lần chạy: cùng sự kiện nhưng khác offset
        SELECT DISTINCT ON (user_session, user_id, product_id, event_timestamp, event_type) *
        FROM {schema}.streaming_features
        WHERE event_type IS NOT NULL -- dòng cũ không ghi loại sự kiện
        ORDER BY user_session, user_id, product_id, event_timestamp, event_type, kafka_timestamp_ms, kafka_offset
    ) e
    WINDOW product_so_far AS (
        PARTITION BY user_session, product_id
        ORDER BY event_timestamp, kafka_timestamp_ms, kafka_offset ROWS UNBOUNDED PRECEDING
    )
) p
WINDOW session_so_far AS (
    PARTITION BY user_session
    ORDER BY event_timestamp, kafka_timestamp_ms, kafka_offset ROWS UNBOUNDED PRECEDING
)
