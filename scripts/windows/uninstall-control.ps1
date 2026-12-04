param(
    [string]$InstallDir = '',
    [string]$DataDir = '',
    [string]$ServiceName = 'TaskFlowControl',
    [switch]$PurgeConfig,
    [switch]$Purge
)

$ErrorActionPreference = 'Stop'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

if ($Purge) { $PurgeConfig = $true }

function Test-IsAdmin {
    return ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
}

function Unescape-TomlStr([string]$Value) {
    if ($null -eq $Value) { return '' }
    return $Value.Replace('\"', '"').Replace('\\', '\')
}

function Get-TomlStr([string]$FilePath, [string]$Key) {
    if (-not (Test-Path $FilePath)) { return '' }
    $pat = "^\s*" + [regex]::Escape($Key) + "\s*=\s*""([^""]*)"""
    $m = Get-Content -Path $FilePath -ErrorAction SilentlyContinue | Select-String -Pattern $pat | Select-Object -First 1
    if ($m -and $m.Matches.Count -gt 0) {
        return (Unescape-TomlStr $m.Matches[0].Groups[1].Value).Trim()
    }
    return ''
}

function Test-SafePurgePath([string]$TargetPath) {
    if ([string]::IsNullOrWhiteSpace($TargetPath)) { return $false }
    try {
        $full = [System.IO.Path]::GetFullPath($TargetPath).TrimEnd('\', '/')
    } catch {
        return $false
    }
    if ($full.Length -lt 4) { return $false }
    if ($full -match '^[A-Za-z]:$') { return $false }
    $root = [System.IO.Path]::GetPathRoot($full).TrimEnd('\', '/')
    if ([StringComparer]::OrdinalIgnoreCase.Compare($full, $root) -eq 0) { return $false }

    $protected = @(
        $env:USERPROFILE,
        $env:LOCALAPPDATA,
        $env:APPDATA,
        $env:ProgramFiles,
        ${env:ProgramFiles(x86)},
        $env:SystemRoot,
        'C:\Windows',
        'C:\Users',
        (Join-Path $env:USERPROFILE '.taskflow')
    )
    foreach ($p in $protected) {
        if (-not [string]::IsNullOrWhiteSpace($p)) {
            $pFull = [System.IO.Path]::GetFullPath($p).TrimEnd('\', '/')
            if ([StringComparer]::OrdinalIgnoreCase.Compare($full, $pFull) -eq 0) {
                return $false
            }
        }
    }
    return $true
}

function Stop-TrackedProcess([string]$PidFile, [string[]]$ExePaths) {
    if (Test-Path $PidFile) {
        $rawPid = (Get-Content -Path $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        $parsedPid = 0
        if ($rawPid -and [int]::TryParse($rawPid.Trim(), [ref]$parsedPid) -and $parsedPid -gt 0) {
            $proc = Get-Process -Id $parsedPid -ErrorAction SilentlyContinue
            if ($proc) {
                Write-Host "[uninstall] Stopping tracked process (PID $parsedPid)..."
                Stop-Process -Id $parsedPid -Force -ErrorAction SilentlyContinue
                try { $proc.WaitForExit(10000) | Out-Null } catch {}
            }
        }
        Remove-Item -Path $PidFile -Force -ErrorAction SilentlyContinue
    }
    $resolvedTargets = @()
    foreach ($ep in @($ExePaths)) {
        if (-not [string]::IsNullOrWhiteSpace($ep)) {
            $resolvedTargets += [System.IO.Path]::GetFullPath($ep)
        }
    }
    if ($resolvedTargets.Count -gt 0) {
        foreach ($p in @(Get-Process -ErrorAction SilentlyContinue)) {
            try {
                if ($p.Path) {
                    $pFull = [System.IO.Path]::GetFullPath($p.Path)
                    foreach ($t in $resolvedTargets) {
                        if ([StringComparer]::OrdinalIgnoreCase.Compare($pFull, $t) -eq 0) {
                            Write-Host "[uninstall] Stopping running binary process '$($p.ProcessName)' (PID $($p.Id))..."
                            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
                            try { $p.WaitForExit(10000) | Out-Null } catch {}
                            break
                        }
                    }
                }
            } catch {}
        }
    }
}

$isAdmin = Test-IsAdmin
if ([string]::IsNullOrWhiteSpace($InstallDir)) {
    $candidates = @('C:\taskflow-control')
    $baseLocal = if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) { $env:LOCALAPPDATA } else { $env:USERPROFILE }
    if (-not [string]::IsNullOrWhiteSpace($baseLocal)) {
        $candidates += (Join-Path $baseLocal 'taskflow-control')
    }
    foreach ($c in $candidates) {
        if ((Test-Path (Join-Path $c 'bin\taskflow-control.exe')) -or (Test-Path (Join-Path $c 'config\control.toml')) -or (Test-Path (Join-Path $c 'start-control.cmd'))) {
            $InstallDir = $c
            break
        }
    }
    if ([string]::IsNullOrWhiteSpace($InstallDir)) {
        $InstallDir = if ($isAdmin) { 'C:\taskflow-control' } else { Join-Path $baseLocal 'taskflow-control' }
    }
}

$resolvedInstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$binDir = Join-Path $resolvedInstallDir 'bin'
$cfgDir = Join-Path $resolvedInstallDir 'config'
$tomlPath = Join-Path $cfgDir 'control.toml'
$targetExe = Join-Path $binDir 'taskflow-control.exe'
$legacyExe = Join-Path $resolvedInstallDir 'taskflow-control.exe'
$cmdPath = Join-Path $resolvedInstallDir 'start-control.cmd'

if ([string]::IsNullOrWhiteSpace($DataDir) -and (Test-Path $tomlPath)) {
    $dbUrl = Get-TomlStr $tomlPath 'database_url'
    if ($dbUrl.StartsWith('sqlite://', [StringComparison]::OrdinalIgnoreCase)) {
        $dbFile = $dbUrl.Substring(9).Replace('/', '\')
        if ($dbFile -ne ':memory:' -and [System.IO.Path]::IsPathRooted($dbFile)) {
            $DataDir = Split-Path -Parent $dbFile
        }
    }
    if ([string]::IsNullOrWhiteSpace($DataDir)) {
        $stateDir = Get-TomlStr $tomlPath 'state_dir'
        if (-not [string]::IsNullOrWhiteSpace($stateDir) -and [System.IO.Path]::IsPathRooted($stateDir.Replace('/', '\'))) {
            $DataDir = Split-Path -Parent (Split-Path -Parent ($stateDir.Replace('/', '\')))
        }
    }
}
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $env:USERPROFILE '.taskflow\control'
}
$resolvedDataDir = [System.IO.Path]::GetFullPath($DataDir)
$pidFile = Join-Path $resolvedDataDir 'control.pid'

$existingSvc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
if ($existingSvc) {
    if (-not $isAdmin) {
        throw "Removing Windows Service '$ServiceName' requires an elevated Administrator PowerShell prompt."
    }
    Write-Host "[uninstall] Stopping and removing Windows Service '$ServiceName'..."
    if ($existingSvc.Status -ne 'Stopped') {
        Stop-Service -Name $ServiceName -Force -ErrorAction SilentlyContinue
        try { $existingSvc.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(15)) } catch {}
    }
    & sc.exe delete $ServiceName | Out-Null
}

Stop-TrackedProcess $pidFile @($targetExe, $legacyExe)

if (Test-Path $cmdPath) { Remove-Item -Path $cmdPath -Force -ErrorAction SilentlyContinue }
if (Test-Path $targetExe) { Remove-Item -Path $targetExe -Force -ErrorAction SilentlyContinue }
if (Test-Path $legacyExe) { Remove-Item -Path $legacyExe -Force -ErrorAction SilentlyContinue }
if ((Test-Path $binDir) -and @(Get-ChildItem -Path $binDir -Force -ErrorAction SilentlyContinue).Count -eq 0) {
    Remove-Item -Path $binDir -Force -ErrorAction SilentlyContinue
}

if ($PurgeConfig) {
    if (Test-Path $tomlPath) { Remove-Item -Path $tomlPath -Force -ErrorAction SilentlyContinue }
    if ((Test-Path $cfgDir) -and @(Get-ChildItem -Path $cfgDir -Force -ErrorAction SilentlyContinue).Count -eq 0) {
        Remove-Item -Path $cfgDir -Force -ErrorAction SilentlyContinue
    }
    if ($Purge) {
        if ((Test-Path $resolvedInstallDir) -and (Test-SafePurgePath $resolvedInstallDir)) {
            Remove-Item -Path $resolvedInstallDir -Recurse -Force -ErrorAction SilentlyContinue
        } elseif (Test-Path $resolvedInstallDir) {
            Write-Warning "Refusing unsafe -Purge removal of install dir '$resolvedInstallDir'."
        }
    } elseif ((Test-Path $resolvedInstallDir) -and @(Get-ChildItem -Path $resolvedInstallDir -Force -ErrorAction SilentlyContinue).Count -eq 0) {
        Remove-Item -Path $resolvedInstallDir -Force -ErrorAction SilentlyContinue
    }
}

Write-Host "[uninstall] Uninstalled taskflow-control from $resolvedInstallDir."
if ($Purge) {
    if (Test-Path $resolvedDataDir) {
        if (Test-SafePurgePath $resolvedDataDir) {
            Remove-Item -Path $resolvedDataDir -Recurse -Force -ErrorAction SilentlyContinue
            Write-Host "[uninstall] Purged data directory: $resolvedDataDir"
        } else {
            throw "Refusing unsafe -Purge removal of data directory '$resolvedDataDir'."
        }
    }
} else {
    Write-Host "[uninstall] Preserved data directory: $resolvedDataDir (pass -Purge to delete data as well)"
}
