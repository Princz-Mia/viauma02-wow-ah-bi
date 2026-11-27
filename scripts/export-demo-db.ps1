# Exports the reporting layers (marts, analytics, ops, item snapshot) to a compressed pg_dump file,
# so the Power BI demo can run even if live collection fails. Usage: .\scripts\export-demo-db.ps1
# Native commands are checked through their exit codes (docker writes progress to stderr).
$root = Split-Path -Parent $PSScriptRoot
Set-Location $root
$exportDir = Join-Path $root "data\exports"
New-Item -ItemType Directory -Force $exportDir | Out-Null
$stamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmm")
$file = "wow_ah_bi_reporting_$stamp.dump"

docker compose exec -T postgres pg_dump -U postgres -d wow_ah_bi -Fc `
    -n marts -n analytics -n ops -n snapshots -f "/tmp/$file"
if ($LASTEXITCODE -ne 0) { throw "pg_dump failed" }
docker compose cp "postgres:/tmp/$file" (Join-Path $exportDir $file)
if ($LASTEXITCODE -ne 0) { throw "copying the dump out of the container failed" }
docker compose exec -T postgres rm "/tmp/$file"
Write-Host "Exported to data\exports\$file"
