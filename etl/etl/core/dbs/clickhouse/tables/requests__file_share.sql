CREATE TABLE IF NOT EXISTS clickhouse.requests__file_share
(
    user_uid      String,
    entity_id     String,
    first_name    String,
    last_name     String,
    message       String,
    email         String,
    date          Date,
) ENGINE = MergeTree()
PARTITION BY(
    user_uid,
    entity_id,
    date,
)
ORDER BY
    (
    user_uid,
    entity_id,
    date
) SETTINGS index_granularity=8192