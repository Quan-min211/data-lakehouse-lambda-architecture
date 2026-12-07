# =============================================================================
# start_hybrid_backend.ps1
# Khoi dong cum Lambda day du o may nha + mo Cloudflare Tunnel + tu dang ky
# link len TiDB Cloud de Web tren Vercel TU DONG chuyen sang che do
# "Lambda day du" (khong can dan link thu cong). Dong thoi chay giam sat
# benchmark dinh ky moi gio.
#
# Cach dung:
#   powershell -ExecutionPolicy Bypass -File scripts/start_hybrid_backend.ps1
#   (Nhan Ctrl + C de tat: tu go link khoi TiDB -> Web quay ve Render)
# =============================================================================

param(
    [int]$ApiPort = 8000,
    [int]$MonitorIntervalSec = 3600,
    [int]$HeartbeatSec = 120,
    [switch]$NoMonitor
)

$ErrorActionPreference = "Continue"
$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

Write-Host "=================================================================" -ForegroundColor Cyan
Write-Host "  LAMBDA LAKEHOUSE - HYBRID HOME BACKEND LAUNCHER" -ForegroundColor Cyan
Write-Host "=================================================================" -ForegroundColor Cyan

if (!(Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "[INFO] Da tao file .env tu .env.example" -ForegroundColor Yellow
}

Write-Host "`n[1/4] Khoi dong cum Docker..." -ForegroundColor Green
docker compose up -d

Write-Host "`n[2/4] Cho FastAPI Serving Layer (http://localhost:$ApiPort/health)..." -ForegroundColor Green
$ready = $false
for ($i = 0; $i -lt 30; $i++) {
    try {
        $resp = Invoke-RestMethod -Uri "http://localhost:$ApiPort/health" -TimeoutSec 2
        if ($resp.status -eq "healthy") { $ready = $true; break }
    } catch {}
    Start-Sleep -Seconds 2
}
if ($ready) { Write-Host "  -> FastAPI san sang." -ForegroundColor Green }
else { Write-Host "  -> FastAPI chua phan hoi, van tiep tuc..." -ForegroundColor Yellow }

$logDir = Join-Path $RootDir "results\logs"
New-Item -ItemType Directory -Force -Path $logDir | Out-Null

$monitorProc = $null
if (-not $NoMonitor) {
    Write-Host "`n[3/4] Bat giam sat benchmark dinh ky (moi $MonitorIntervalSec giay)..." -ForegroundColor Green
    $monitorProc = Start-Process -FilePath "python" `
        -ArgumentList @("scripts/benchmarks/hourly_monitor.py", "--loop", "--interval", "$MonitorIntervalSec", "--base-url", "http://localhost:$ApiPort") `
        -RedirectStandardOutput (Join-Path $logDir "hourly_monitor.out.log") `
        -RedirectStandardError (Join-Path $logDir "hourly_monitor.err.log") `
        -WindowStyle Hidden -PassThru
    Write-Host "  -> PID $($monitorProc.Id) · ket qua: results/logs/bench_hourly_monitor.csv + TiDB" -ForegroundColor Green
} else {
    Write-Host "`n[3/4] Bo qua giam sat dinh ky (-NoMonitor)." -ForegroundColor Yellow
}

Write-Host "`n[4/4] Mo Cloudflare Tunnel..." -ForegroundColor Green
if (-not (Get-Command "cloudflared" -ErrorAction SilentlyContinue)) {
    Write-Host "[CHUA CAI CLOUDFLARED] Chay: winget install --id Cloudflare.cloudflared" -ForegroundColor Yellow
    Write-Host "Docker va giam sat van chay; xem tai http://localhost:3001 voi API http://localhost:$ApiPort" -ForegroundColor White
    exit 0
}

$tunnelLog = Join-Path $logDir "cloudflared.log"
if (Test-Path $tunnelLog) { Remove-Item $tunnelLog -Force }
$tunnelProc = Start-Process -FilePath "cloudflared" `
    -ArgumentList @("tunnel", "--url", "http://localhost:$ApiPort", "--no-autoupdate") `
    -RedirectStandardError $tunnelLog `
    -RedirectStandardOutput (Join-Path $logDir "cloudflared.out.log") `
    -WindowStyle Hidden -PassThru

$tunnelUrl = $null
for ($i = 0; $i -lt 60 -and -not $tunnelUrl; $i++) {
    Start-Sleep -Seconds 1
    if (Test-Path $tunnelLog) {
        $m = Select-String -Path $tunnelLog -Pattern "https://[a-z0-9-]+\.trycloudflare\.com" -AllMatches -ErrorAction SilentlyContinue | Select-Object -First 1
        if ($m) { $tunnelUrl = $m.Matches[0].Value }
    }
}

if (-not $tunnelUrl) {
    Write-Host "[LOI] Khong lay duoc link Tunnel. Xem $tunnelLog" -ForegroundColor Red
    if ($tunnelProc -and -not $tunnelProc.HasExited) { Stop-Process -Id $tunnelProc.Id -Force }
    exit 1
}

Write-Host "`n  Link Tunnel: $tunnelUrl" -ForegroundColor Cyan
Write-Host "  Web Vercel se TU DONG chuyen sang 'Lambda day du' trong vong ~1 phut." -ForegroundColor Cyan
Write-Host "  Nhan Ctrl + C de tat (tu go link, Web quay ve Render).`n" -ForegroundColor Cyan

try {
    while (-not $tunnelProc.HasExited) {
        python scripts/register_docker_endpoint.py --url $tunnelUrl
        $waited = 0
        while ($waited -lt $HeartbeatSec -and -not $tunnelProc.HasExited) {
            Start-Sleep -Seconds 5
            $waited += 5
        }
    }
    Write-Host "[CANH BAO] Tunnel da dung." -ForegroundColor Yellow
}
finally {
    Write-Host "`nDang tat che do hybrid..." -ForegroundColor Yellow
    python scripts/register_docker_endpoint.py --clear
    if ($tunnelProc -and -not $tunnelProc.HasExited) { Stop-Process -Id $tunnelProc.Id -Force }
    if ($monitorProc -and -not $monitorProc.HasExited) { Stop-Process -Id $monitorProc.Id -Force }
    Write-Host "Da tat Tunnel va giam sat. Cum Docker van chay (tat bang: docker compose down)." -ForegroundColor Yellow
}
