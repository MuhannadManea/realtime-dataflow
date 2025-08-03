-- Create the source table from PostgreSQL CDC
CREATE TABLE engagement_events (
    id BIGINT,
    content_id STRING,
    user_id STRING,
    event_type STRING,
    event_ts TIMESTAMP(3),
    duration_ms INT,
    device STRING,
    raw_payload STRING,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'db',
    'schema-name' = 'public',
    'table-name' = 'engagement_events',
    'slot.name' = 'flink_engagement_slot',
    'decoding.plugin.name' = 'pgoutput',
    'scan.startup.mode' = 'initial',
    'scan.incremental.snapshot.chunk.key-column' = 'id'
);

CREATE TABLE content (
    id STRING PRIMARY KEY NOT ENFORCED,
    slug STRING,
    title STRING,
    content_type STRING,
    length_seconds INT,
    publish_ts TIMESTAMP(3)
) WITH (
    'connector' = 'postgres-cdc',
    'hostname' = 'postgres',
    'port' = '5432',
    'username' = 'postgres',
    'password' = 'postgres',
    'database-name' = 'db',
    'schema-name' = 'public',
    'table-name' = 'content',
    'slot.name' = 'flink_content_slot',
    'decoding.plugin.name' = 'pgoutput',
    'scan.startup.mode' = 'initial',
    'scan.incremental.snapshot.chunk.key-column' = 'id'
);

-- -- Create the sink table to Kafka
CREATE TABLE enriched_engagement (
    id BIGINT,
    content_id STRING,
    user_id STRING,
    event_type STRING,
    event_ts TIMESTAMP(3),
    duration_ms INT,
    device STRING,
    content_type STRING,
    length_seconds INT,
    engagement_seconds DOUBLE,
    engagement_pct DOUBLE,
    PRIMARY KEY (id) NOT ENFORCED
) WITH (
    'connector' = 'upsert-kafka',
    'topic' = 'enriched-engagement',
    'properties.bootstrap.servers' = 'kafka:9092',
    'key.format' = 'json',
    'value.format' = 'json'
);


INSERT INTO enriched_engagement
SELECT
    e.id,
    e.content_id,
    e.user_id,
    e.event_type,
    e.event_ts,
    e.duration_ms,
    e.device,
    c.content_type,
    c.length_seconds,
    ROUND(e.duration_ms / 1000.0, 2) AS engagement_seconds,
    CASE
        WHEN e.duration_ms IS NOT NULL AND c.length_seconds IS NOT NULL AND c.length_seconds <> 0
        THEN ROUND((e.duration_ms / 1000.0) / c.length_seconds, 2)
        ELSE NULL
    END AS engagement_pct
FROM engagement_events e
JOIN content c ON e.content_id = c.id;
