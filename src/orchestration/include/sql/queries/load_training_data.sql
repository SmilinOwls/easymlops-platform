-- Mỗi dòng: hành vi TÍNH ĐẾN một sự kiện, và nhãn cho biết user có mua sản phẩm đó trong
-- {{ label_minutes | int }} phút SAU sự kiện không.
SELECT
    event_timestamp,
    {{ feature_columns | join(', ') }},
    {{ label_column }}
FROM (
    SELECT
        *,
        coalesce(max(is_purchased) OVER upcoming, 0) AS {{ label_column }},
        max(event_timestamp) OVER () AS last_event
    FROM feature_store.session_features
    WINDOW upcoming AS (
        PARTITION BY user_id, product_id
        ORDER BY event_timestamp
        RANGE BETWEEN INTERVAL '1 second' FOLLOWING AND INTERVAL '{{ label_minutes | int }} minutes' FOLLOWING
    )
) labelled
-- Sự kiện quá gần cuối dữ liệu: chưa biết kết quả
WHERE event_timestamp <= last_event - INTERVAL '{{ label_minutes | int }} minutes'
{% if row_limit %}-- Lấy mẫu theo phiên, trải đều theo thời gian và cho kết quả lặp lại được
ORDER BY md5(user_session)
LIMIT {{ row_limit | int }}{% endif %}
