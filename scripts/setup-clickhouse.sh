#!/bin/bash

# Setup ClickHouse tables for all event types

echo "Creating ClickHouse tables..."

# Cart Events Table
curl -s "http://localhost:8123" --data-binary @- <<EOF
CREATE TABLE IF NOT EXISTS bronze_db.cart_events_raw (
    event_id String,
    timestamp_ms Int64,
    user_id String,
    session_id String,
    action String,
    product_id String,
    quantity Int32,
    price_usd Float64,
    cart_value_usd Float64,
    cart_items Int32,
    region String,
    device_type String,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp_ms, user_id)
PARTITION BY toYYYYMM(created_at)
EOF

echo "Cart events table created"

# Stock Events Table
curl -s "http://localhost:8123" --data-binary @- <<EOF
CREATE TABLE IF NOT EXISTS bronze_db.stock_events_raw (
    event_id String,
    timestamp_ms Int64,
    product_id String,
    category String,
    warehouse_id String,
    event_type String,
    previous_quantity Int32,
    current_quantity Int32,
    quantity_change Int32,
    reorder_point Int32,
    max_capacity Int32,
    reason String,
    price_usd Float64,
    region String,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp_ms, product_id)
PARTITION BY toYYYYMM(created_at)
EOF

echo "Stock events table created"

# Unified Analytics Views
curl -s "http://localhost:8123" --data-binary @- <<EOF
CREATE TABLE IF NOT EXISTS bronze_db.all_events (
    event_type String,
    event_id String,
    timestamp_ms Int64,
    product_id String,
    region String
) ENGINE = MergeTree()
ORDER BY (timestamp_ms)
PARTITION BY toYYYYMM(toDateTime(timestamp_ms/1000))
EOF

echo "All events table created"
echo "ClickHouse setup complete!"
