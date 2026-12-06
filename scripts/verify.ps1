[CmdletBinding()]
param()

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location $Root

function Get-DotEnvValue([string]$Name) {
    $line = Get-Content '.env' | Where-Object { $_ -match ('^' + [regex]::Escape($Name) + '=') } | Select-Object -First 1
    if (-not $line) { return '' }
    return ($line -split '=', 2)[1].Trim()
}

if (-not (Test-Path '.env')) { throw '.env is missing. Run fresh-install.ps1 -InitializeOnly first.' }
$port = Get-DotEnvValue 'HOST_PORT'
if ([string]::IsNullOrWhiteSpace($port)) { $port = '8050' }
$url = "http://127.0.0.1:$port/healthz"

Write-Host '==> Container state'
docker compose ps
if ($LASTEXITCODE -ne 0) { throw 'docker compose ps failed.' }

Write-Host '==> HTTP health and release identity'
$response = Invoke-WebRequest -UseBasicParsing -Uri $url -Method Get -TimeoutSec 10
$version = [string]$response.Headers['X-Swing-Cockpit-Version']
if ($response.StatusCode -ne 200) { throw "Health returned HTTP $($response.StatusCode)." }
if ($version -ne '3.3.4.1') { throw "Expected version 3.3.4.1; got '$version'." }
Write-Host "HTTP 200; X-Swing-Cockpit-Version: $version"

Write-Host '==> V3.3 test suite'
docker compose run --rm --no-deps tools python -m pytest -c /app/pytest.ini /app/tests -q
if ($LASTEXITCODE -ne 0) { throw 'Tests failed.' }

Write-Host '==> SQLite integrity, logical state and schema'
docker compose run --rm --no-deps tools python /app/cockpit_ops.py verify --db /data/cockpit.db
if ($LASTEXITCODE -ne 0) { throw 'SQLite verification failed.' }

Write-Host 'VERIFICATION PASSED' -ForegroundColor Green
