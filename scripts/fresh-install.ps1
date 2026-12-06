[CmdletBinding()]
param(
    [switch]$InitializeOnly
)

Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'
$Root = (Resolve-Path (Join-Path $PSScriptRoot '..')).Path
Set-Location $Root

function Get-DotEnvValue([string]$Name) {
    $line = Get-Content (Join-Path $Root '.env') | Where-Object {
        $_ -match ('^' + [regex]::Escape($Name) + '=')
    } | Select-Object -First 1
    if (-not $line) { return '' }
    return ($line -split '=', 2)[1].Trim()
}

Write-Host '==> Swing Cockpit V3.3.4.1 fresh installation'

if (-not (Get-Command docker -ErrorAction SilentlyContinue)) {
    throw 'Docker was not found. Install/start Docker Desktop, then rerun.'
}
docker compose version | Out-Host
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose v2 is unavailable.' }

$createdEnv = $false
if (-not (Test-Path '.env')) {
    Copy-Item '.env.example' '.env'
    $createdEnv = $true
    Write-Host 'Created .env from .env.example.' -ForegroundColor Yellow
}

New-Item -ItemType Directory -Force 'data', 'data\backups', 'data\reports', 'cache' | Out-Null
if (-not (Test-Path 'data\universe.csv')) { throw 'data\universe.csv is missing from the package.' }

if ($InitializeOnly -or $createdEnv) {
    Write-Host 'Edit .env now: set DASH_PASS (12+ characters) and LEEWAY_TOKEN, then rerun without -InitializeOnly.' -ForegroundColor Yellow
    exit 0
}

$pass = Get-DotEnvValue 'DASH_PASS'
$token = Get-DotEnvValue 'LEEWAY_TOKEN'
$port = Get-DotEnvValue 'HOST_PORT'
if ([string]::IsNullOrWhiteSpace($port)) { $port = '8050' }
if ([string]::IsNullOrWhiteSpace($pass) -or $pass -match '^CHANGE_ME' -or $pass.Length -lt 12) {
    throw 'DASH_PASS is missing, still a placeholder, or shorter than 12 characters.'
}
if ([string]::IsNullOrWhiteSpace($token)) { throw 'LEEWAY_TOKEN is empty.' }

Write-Host '==> Validating Compose configuration'
docker compose config --quiet
if ($LASTEXITCODE -ne 0) { throw 'docker compose config failed.' }

Write-Host '==> Building application image'
docker compose build cockpit tools
if ($LASTEXITCODE -ne 0) { throw 'Docker image build failed.' }

Write-Host '==> Running the 50-test V3.3 suite'
docker compose run --rm --no-deps tools python -m pytest -c /app/pytest.ini /app/tests -q
if ($LASTEXITCODE -ne 0) { throw 'Tests failed; cockpit was not started.' }

Write-Host '==> Starting cockpit'
docker compose up -d cockpit
if ($LASTEXITCODE -ne 0) { throw 'Cockpit startup failed.' }

$url = "http://127.0.0.1:$port/healthz"
Write-Host "==> Waiting for $url"
$healthy = $false
for ($attempt = 1; $attempt -le 60; $attempt++) {
    try {
        $response = Invoke-WebRequest -UseBasicParsing -Uri $url -Method Get -TimeoutSec 5
        $version = [string]$response.Headers['X-Swing-Cockpit-Version']
        if ($response.StatusCode -eq 200 -and $version -eq '3.3.4.1') {
            $healthy = $true
            break
        }
    } catch {
        # The first online data load can take several minutes.
    }
    Start-Sleep -Seconds 5
}
if (-not $healthy) {
    docker compose logs --tail 200 cockpit | Out-Host
    throw 'Health check did not return HTTP 200 with X-Swing-Cockpit-Version: 3.3.4.1.'
}

Write-Host 'FRESH INSTALL PASSED' -ForegroundColor Green
Write-Host "Open http://127.0.0.1:$port/live"
Write-Host 'Run .\scripts\verify.ps1 for the repeatable acceptance checks.'
