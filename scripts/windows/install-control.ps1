param(
    [string]$InstallDir = 'C:\taskflow-control',
    [string]$BinaryPath = '',
    [int]$ListenPort = 8080,
    [switch]$AsService,
    [string]$ServiceName = 'TaskFlowControl',
    [switch]$AutoStart
)

$ErrorActionPreference = 'Stop'

foreach ($name in @('http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'all_proxy')) {
    Remove-Item "Env:$name" -ErrorAction SilentlyContinue
}

function Escape-TomlStr([string]$Value) {
    if ($null -eq $Value) { return '' }
    return $Value.Replace('\', '\\').Replace('"', '\"')
}

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
if ([string]::IsNullOrWhiteSpace($BinaryPath)) {
    $candidates = @(
        (Join-Path $scriptDir 'taskflow-control.exe'),
        (Join-Path $scriptDir '..\taskflow-control.exe'),
        (Join-Path $scriptDir '..\..\target\release\taskflow-control.exe'),
        '.\taskflow-control.exe'
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) {
            $BinaryPath = (Resolve-Path $c).Path
            break
        }
    }
}

if ([string]::IsNullOrWhiteSpace($BinaryPath) -or -not (Test-Path $BinaryPath)) {
    throw 'Could not locate taskflow-control.exe. Pass -BinaryPath <path>.'
}

$resolvedInstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$binDir = Join-Path $resolvedInstallDir 'bin'
$cfgDir = Join-Path $resolvedInstallDir 'config'
$dataDir = Join-Path $resolvedInstallDir 'data'
$logDir = Join-Path $dataDir 'logs'
$updateCacheDir = Join-Path $dataDir 'updates\cache'
$updateBackupDir = Join-Path $dataDir 'updates\backup'
$updateStateDir = Join-Path $dataDir 'updates\state'

New-Item -ItemType Directory -Force -Path $binDir, $cfgDir, $dataDir, $logDir, $updateCacheDir, $updateBackupDir, $updateStateDir | Out-Null

$targetExe = Join-Path $binDir 'taskflow-control.exe'
if ([System.IO.Path]::GetFullPath($BinaryPath) -ne $targetExe) {
    Copy-Item -Path $BinaryPath -Destination $targetExe -Force
}

$dbPath = Join-Path $dataDir 'taskflow.db'
$dbUrlToml = Escape-TomlStr("sqlite://$($dbPath.Replace('\', '/'))")
$cacheToml = Escape-TomlStr($updateCacheDir)
$backupToml = Escape-TomlStr($updateBackupDir)
$stateToml = Escape-TomlStr($updateStateDir)

$tomlContent = @"
[application]
name = "taskflow-control"

[initiators.storage]
enabled = true

[initiators.storage.config]
database_url = "$dbUrlToml"
max_connections = 8

[modules.node-registry]
enabled = true

[modules.node-registry.config]
suspect_after_secs = 20
unreachable_after_secs = 60

[modules.state-ledger]
enabled = true

[modules.migration-orchestrator]
enabled = true

[modules.auto-scheduler]
enabled = true

[modules.auto-scheduler.config]
scan_interval_secs = 5
auto_rebalance_on_unreachable = true

[modules.control-http]
enabled = true

[modules.control-http.config]
listen_addr = "0.0.0.0:$ListenPort"
enable_ui = true

[modules.control-http.config.update]
enabled = true
cache_dir = "$cacheToml"
backup_dir = "$backupToml"
state_dir = "$stateToml"

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
"@

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$tomlPath = Join-Path $cfgDir 'control.toml'
[System.IO.File]::WriteAllText($tomlPath, $tomlContent, $utf8NoBom)

$cmdPath = Join-Path $resolvedInstallDir 'start-control.cmd'
$cmdBody = "@echo off`r`ncd /d `"$resolvedInstallDir`"`r`n`"$targetExe`" --config `"$tomlPath`"`r`n"
[System.IO.File]::WriteAllText($cmdPath, $cmdBody, $utf8NoBom)

Write-Host "[install] Configured taskflow-control on 0.0.0.0:$ListenPort"
Write-Host "[install] Start helper created at: $cmdPath"

if ($AsService) {
    $isAdmin = ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole([Security.Principal.WindowsBuiltInRole]::Administrator)
    if (-not $isAdmin) {
        throw "Installing Windows Service requires an elevated Administrator PowerShell prompt. Please re-run as Administrator."
    }

    $existingSvc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($existingSvc) {
        Write-Host "[install] Stopping and replacing existing Windows Service '$ServiceName'..."
        if ($existingSvc.Status -ne 'Stopped') {
            Stop-Service -Name $ServiceName -Force -ErrorAction SilentlyContinue
            $existingSvc.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(15))
        }
        & sc.exe delete $ServiceName | Out-Null
        Start-Sleep -Seconds 1
    }

    $binPath = "`"$targetExe`" --config `"$tomlPath`" --service --service-name `"$ServiceName`" --hosting-mode win-service"
    & sc.exe create $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Control Plane" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create Windows Service '$ServiceName' (exit $LASTEXITCODE)."
    }
    & sc.exe failure $ServiceName reset= 86400 actions= restart/5000/restart/5000/restart/5000 | Out-Null
    Start-Service -Name $ServiceName
    Write-Host "[install] Windows Service '$ServiceName' created and started."
} elseif ($AutoStart) {
    Start-Process -FilePath $targetExe -ArgumentList @('--config', $tomlPath) `
        -WorkingDirectory $resolvedInstallDir `
        -RedirectStandardOutput (Join-Path $logDir 'control.out.log') `
        -RedirectStandardError (Join-Path $logDir 'control.err.log') `
        -WindowStyle Hidden | Out-Null
}

if ($AsService -or $AutoStart) {
    $healthy = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-RestMethod -Uri "http://127.0.0.1:$ListenPort/healthz" -TimeoutSec 2
            if ($resp.status -eq 'ok') {
                $healthy = $true
                break
            }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    if ($healthy) {
        Write-Host "[install] taskflow-control confirmed healthy at http://127.0.0.1:$ListenPort/healthz."
    } else {
        Write-Warning "taskflow-control did not answer /healthz yet; check logs in $logDir."
    }
}
