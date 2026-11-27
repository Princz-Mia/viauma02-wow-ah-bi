# Restores the reporting layers from the newest export in data\exports (or the given file), replacing the
# current marts, analytics, ops, snapshots and staging schemas. Raw data and Dagster history are untouched.
# Usage: .\scripts\demo-reset.ps1 [-File data\exports\wow_ah_bi_reporting_<stamp>.dump]
param([string]$File)
$ErrorActionPreference = "Stop"
$root = Split-Path -Parent $PSScriptRoot
if (-not $File) {
    $latest = Get-ChildItem (Join-Path $root "data\exports") -Filter "wow_ah_bi_reporting_*.dump" |
        Sort-Object Name -Descending | Select-Object -First 1
    if (-not $latest) { throw "No export found in data\exports. Run .\scripts\export-demo-db.ps1 first." }
    $File = $latest.FullName
}
$name = Split-Path -Leaf $File
docker compose cp $File "postgres:/tmp/$name"
docker compose exec -T postgres pg_restore -U postgres -d wow_ah_bi --clean --if-exists "/tmp/$name"
if ($LASTEXITCODE -ne 0) { Write-Warning "pg_restore reported errors (often harmless 'does not exist' notices)" }
docker compose exec -T postgres rm "/tmp/$name"
docker compose exec -T postgres psql -U postgres -d wow_ah_bi -c `
    "GRANT USAGE ON SCHEMA marts, analytics, ops TO reporter; GRANT SELECT ON ALL TABLES IN SCHEMA marts, analytics, ops TO reporter;"
Write-Host "Restored reporting layers from $name"
