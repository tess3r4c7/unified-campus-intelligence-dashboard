# Consumer batch-size sweep. Run from the repo root with the stack up and
# campus.events already holding data (e.g. simulator --count 100000 --rate 0 --seed 42).
# Each run: empty raw.events, fresh consumer group (so it reads from offset 0).
# Note: every run re-dead-letters the malformed records, so the DLQ topic grows.
param([int[]]$Sizes = @(100, 500, 2000))

foreach ($size in $Sizes) {
    docker compose exec -T postgres psql -U campus -d campus -q -c "TRUNCATE raw.events;"
    $env:CONSUMER_GROUP = "bench-$size-$(Get-Date -Format HHmmss)"
    Push-Location ingestion
    ..\.venv\Scripts\python -m campus_pipeline.consumer --batch-size $size --exit-when-idle 5 |
        Select-Object -Last 9
    Pop-Location
    docker compose exec -T postgres psql -U campus -d campus -t -c "SELECT 'rows=' || count(*) FROM raw.events;"
}
Remove-Item Env:CONSUMER_GROUP
