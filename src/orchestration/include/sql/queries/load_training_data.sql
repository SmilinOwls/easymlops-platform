SELECT
    {{ feature_columns | join(', ') }}
FROM feature_store.streaming_features
{% if row_limit %}LIMIT {{ row_limit | int }}{% endif %}
