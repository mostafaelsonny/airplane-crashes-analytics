# ==============================================================================
# Real-Time Airplane Crashes Analytics — Kafka Topics Creation (PowerShell)
# Author : Rovan (Infrastructure Engineer)
# Task   : S1-09 — Kafka Topics & Networking Configuration
# Description : Runs create_topics.sh inside the running Kafka container.
# ==============================================================================

param(
    [string]$BootstrapServer = "localhost:9092"
)

Write-Host "==========================================================" -ForegroundColor Cyan
Write-Host "  Initializing Kafka Topics via Docker Container..." -ForegroundColor Cyan
Write-Host "==========================================================" -ForegroundColor Cyan

$scriptContent = Get-Content -Path "$PSScriptRoot/create_topics.sh" -Raw
# Ensure LF line endings inside container
$scriptContent = $scriptContent -replace "`r`n", "`n"

$scriptContent | docker exec -i kafka bash -c "tr -d '\r' | bash -s -- $BootstrapServer"
if ($LASTEXITCODE -ne 0) {
    Write-Error "[ERROR] Kafka topics initialization failed with exit code $LASTEXITCODE."
    exit $LASTEXITCODE
}

Write-Host "`n[DONE] Kafka topics initialization completed." -ForegroundColor Green
