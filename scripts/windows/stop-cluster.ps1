$ErrorActionPreference = 'Continue'

$RootDir = Split-Path -Parent $PSScriptRoot
$PidsDir = Join-Path $RootDir 'data\pids'

function Stop-ServiceByPid([string]$Name) {
    $pidFile = Join-Path $PidsDir "$Name.pid"
    if (-not (Test-Path $pidFile)) {
        Write-Host "[stop] ${Name}: no pid file"
        return
    }
    $raw = (Get-Content $pidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
    if (-not ($raw -match '^\d+$')) {
        Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
        return
    }
    $targetPid = [int]$raw
    $proc = Get-Process -Id $targetPid -ErrorAction SilentlyContinue
    if (-not $proc) {
        Write-Host "[stop] ${Name}: not running (stale PID $targetPid)"
        Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
        return
    }
    Write-Host "[stop] Stopping $Name (PID $targetPid)..."
    Stop-Process -Id $targetPid -ErrorAction SilentlyContinue
    for ($i = 0; $i -lt 40; $i++) {
        if (-not (Get-Process -Id $targetPid -ErrorAction SilentlyContinue)) { break }
        Start-Sleep -Milliseconds 250
    }
    if (Get-Process -Id $targetPid -ErrorAction SilentlyContinue) {
        Stop-Process -Id $targetPid -Force -ErrorAction SilentlyContinue
    }
    Remove-Item $pidFile -Force -ErrorAction SilentlyContinue
    Write-Host "[stop] ${Name}: stopped"
}

Stop-ServiceByPid 'agent-node-a'
Stop-ServiceByPid 'agent-node-b'
Stop-ServiceByPid 'control'
