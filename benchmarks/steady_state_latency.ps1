# Steady-state latency measurement.
# Runs simulator at 200 msg/s for 30 seconds alongside the consumer.
# Then queries percentile latency from ingested_at - kafka_ts.

$ErrorActionPreference = "Stop"
$root = "d:\unified_campus_intelligence_dashboard"
$python = "$root\.venv\Scripts\python.exe"

# Clean slate
docker compose exec -T postgres psql -U campus -d campus -q -c "TRUNCATE raw.events;"
docker compose exec -T redpanda rpk group delete raw-loader 2>$null

Write-Host "Starting consumer in background..."
$consumer = Start-Process -FilePath $python `
    -ArgumentList "-m campus_pipeline.consumer --exit-when-idle 8" `
    -WorkingDirectory "$root\ingestion" `
    -PassThru -NoNewWindow

Start-Sleep 2  # let consumer connect and subscribe

Write-Host "Producing at 200 msg/s for ~30s (6000 messages)..."
& $python -m campus_pipeline.simulator --count 6000 --rate 200 --seed 99

Write-Host "Waiting for consumer to drain and exit..."
$consumer.WaitForExit(60) | Out-Null

Start-Sleep 2

# Query latency percentiles
Write-Host "`n=== Steady-state latency ==="
docker compose exec -T postgres psql -U campus -d campus -c "SELECT count(*) AS rows, round((percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - kafka_ts)))::numeric * 1000) AS p50_ms, round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - kafka_ts)))::numeric * 1000) AS p95_ms, round((percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - kafka_ts)))::numeric * 1000) AS p99_ms, round(min(extract(epoch FROM ingested_at - kafka_ts))::numeric * 1000) AS min_ms, round(max(extract(epoch FROM ingested_at - kafka_ts))::numeric * 1000) AS max_ms FROM raw.events;"
