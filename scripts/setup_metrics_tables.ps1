param(
    [string]$ClickhouseUrl = "http://localhost:8123"
)

Write-Host "Setting up ClickHouse metrics tables..." -ForegroundColor Green

# Create hourly_metrics table
Write-Host "Creating hourly_metrics table..."
$sql = @"
CREATE TABLE IF NOT EXISTS bronze_db.hourly_metrics (
    hour String,
    total_revenue Float64,
    total_units Int32,
    target_revenue Float64,
    target_units Int32,
    revenue_achievement_pct Float32,
    units_achievement_pct Float32,
    conversion_rate Float32,
    timestamp DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (hour, timestamp)
"@
Invoke-WebRequest -Uri $ClickhouseUrl -Method POST -Body $sql | Out-Null

# Create inventory_snapshots table
Write-Host "Creating inventory_snapshots table..."
$sql = @"
CREATE TABLE IF NOT EXISTS bronze_db.inventory_snapshots (
    timestamp DateTime,
    product_id String,
    warehouse_id String,
    current_quantity Int32,
    reorder_point Int32,
    status String
) ENGINE = MergeTree()
ORDER BY (timestamp, product_id, warehouse_id)
"@
Invoke-WebRequest -Uri $ClickhouseUrl -Method POST -Body $sql | Out-Null

# Create conversion_metrics table
Write-Host "Creating conversion_metrics table..."
$sql = @"
CREATE TABLE IF NOT EXISTS bronze_db.conversion_metrics (
    hour String,
    total_sessions Int32,
    completed_purchases Int32,
    conversion_rate Float32,
    device_type String,
    region String,
    revenue Float64,
    timestamp DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (hour, device_type, region)
"@
Invoke-WebRequest -Uri $ClickhouseUrl -Method POST -Body $sql | Out-Null

# Create fraud_alerts table
Write-Host "Creating fraud_alerts table..."
$sql = @"
CREATE TABLE IF NOT EXISTS bronze_db.fraud_alerts (
    event_id String,
    timestamp_ms Int64,
    user_id String,
    price Float64,
    quantity Int32,
    risk_score Int32,
    region String,
    category String,
    unusual_price Boolean DEFAULT false,
    rapid_purchases Boolean DEFAULT false,
    high_quantity Boolean DEFAULT false,
    new_user Boolean DEFAULT false,
    regional_anomaly Boolean DEFAULT false,
    created_at DateTime DEFAULT now()
) ENGINE = MergeTree()
ORDER BY (timestamp_ms DESC, risk_score DESC)
"@
Invoke-WebRequest -Uri $ClickhouseUrl -Method POST -Body $sql | Out-Null

Write-Host "All metrics tables created successfully!" -ForegroundColor Green
