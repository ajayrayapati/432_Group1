-- Bronze Zone (Raw, immutable)
CREATE DATABASE IF NOT EXISTS bronze_db;
CREATE TABLE IF NOT EXISTS bronze_db.purchase_events_raw (
    event_id String,
    timestamp_ms Int64,
    product_id String,
    category String,
    price_usd Float64,
    quantity Int32,
    user_id String,
    session_id String,
    region String,
    currency_original String,
    price_original Float64,
    kafka_partition UInt32,
    kafka_offset UInt64,
    ingested_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp_ms, event_id)
PARTITION BY toYYYYMM(toDateTime(timestamp_ms / 1000));

-- Silver Zone (Cleaned, deduplicated, enriched)
CREATE DATABASE IF NOT EXISTS silver_db;
CREATE TABLE IF NOT EXISTS silver_db.purchases_clean (
    event_id String,
    timestamp_ms Int64,
    product_id String,
    category String,
    price_usd Float64,
    quantity Int32,
    user_id String,
    session_id String,
    region String,
    is_duplicate UInt8 DEFAULT 0,
    data_quality_score Float32 DEFAULT 1.0,
    enriched_at DateTime DEFAULT now()
) ENGINE = ReplacingMergeTree(enriched_at)
ORDER BY (timestamp_ms, event_id)
PARTITION BY toYYYYMM(toDateTime(timestamp_ms / 1000));

-- Gold Zone (Aggregated KPIs)
CREATE DATABASE IF NOT EXISTS gold_db;

-- 1-minute trending products
CREATE TABLE IF NOT EXISTS gold_db.trending_products_1min (
    time_window DateTime,
    product_id String,
    category String,
    event_count UInt32,
    total_revenue Float64,
    total_quantity Int32,
    unique_users_approx UInt32,
    avg_price Float64,
    velocity_score Float64
) ENGINE = MergeTree()
ORDER BY (time_window DESC, velocity_score DESC, product_id);

-- Hourly revenue by product
CREATE TABLE IF NOT EXISTS gold_db.hourly_revenue_by_product (
    time_window DateTime,
    product_id String,
    category String,
    total_revenue Float64,
    order_count UInt32,
    units_sold Int32,
    avg_order_value Float64,
    unique_buyers_approx UInt32,
    peak_events_per_sec Float32
) ENGINE = MergeTree()
ORDER BY (time_window DESC, total_revenue DESC);

-- Real-time product metrics (for dashboards)
CREATE TABLE IF NOT EXISTS gold_db.product_metrics_realtime (
    product_id String,
    last_updated DateTime,
    last_1min_events UInt32,
    last_5min_revenue Float64,
    last_5min_units Int32,
    inventory_level Int32,
    velocity_trend Float32
) ENGINE = ReplacingMergeTree(last_updated)
ORDER BY product_id;

-- Category summary
CREATE TABLE IF NOT EXISTS gold_db.category_summary_hourly (
    time_window DateTime,
    category String,
    total_revenue Float64,
    order_count UInt32,
    unique_customers UInt32,
    top_products String
) ENGINE = MergeTree()
ORDER BY (time_window DESC, total_revenue DESC);
