param(
    [string]$InstallDir = '',
    [string]$DataDir = '',
    [string]$ServiceName = 'TaskFlowAgent',
    [string]$NodeId = '',
    [string]$ControlUrl = '',
    [switch]$Deregister,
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

function Normalize-NodeId([string]$Raw) {
    $id = ($Raw.ToLowerInvariant() -replace '[^a-z0-9]+', '-').Trim('-')
    if ([string]::IsNullOrWhiteSpace($id)) { return 'node-01' }
    return $id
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

function Invoke-ControlDeleteNode([string]$BaseUrl, [string]$TargetNodeId, [int]$TimeoutMs = 5000) {
    $uri = "$($BaseUrl.TrimEnd('/'))/api/v1/nodes/$TargetNodeId"
    $req = [System.Net.HttpWebRequest]::Create($uri)
    $req.Method = 'DELETE'
    $req.Timeout = $TimeoutMs
    $req.Proxy = $null
    try {
        $resp = $req.GetResponse()
        try {
            $code = [int]$resp.StatusCode
            Write-Host "[uninstall] Deregistered node '$TargetNodeId' from Control ($BaseUrl, HTTP $code)."
        } finally {
            $resp.Dispose()
        }
    } catch [System.Net.WebException] {
        $webResp = $_.Exception.Response
        if ($webResp -and ([int]$webResp.StatusCode -eq 404)) {
            Write-Host "[uninstall] Node '$TargetNodeId' is already absent on Control ($BaseUrl)."
        } else {
            Write-Warning "Could not deregister node '$TargetNodeId' from ${BaseUrl}: $($_.Exception.Message)"
        }
    } catch {
        Write-Warning "Could not deregister node '$TargetNodeId' from ${BaseUrl}: $($_.Exception.Message)"
    }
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
    $candidates = @('C:\taskflow-agent')
    $baseLocal = if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) { $env:LOCALAPPDATA } else { $env:USERPROFILE }
    if (-not [string]::IsNullOrWhiteSpace($baseLocal)) {
        $candidates += (Join-Path $baseLocal 'taskflow-agent')
    }
    foreach ($c in $candidates) {
        if ((Test-Path (Join-Path $c 'bin\taskflow-agent.exe')) -or (Test-Path (Join-Path $c 'config\agent.toml')) -or (Test-Path (Join-Path $c 'start-agent.cmd'))) {
            $InstallDir = $c
            break
        }
    }
    if ([string]::IsNullOrWhiteSpace($InstallDir)) {
        $InstallDir = if ($isAdmin) { 'C:\taskflow-agent' } else { Join-Path $baseLocal 'taskflow-agent' }
    }
}

$resolvedInstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$binDir = Join-Path $resolvedInstallDir 'bin'
$cfgDir = Join-Path $resolvedInstallDir 'config'
$tomlPath = Join-Path $cfgDir 'agent.toml'
$targetExe = Join-Path $binDir 'taskflow-agent.exe'
$legacyExe = Join-Path $resolvedInstallDir 'taskflow-agent.exe'
$cmdPath = Join-Path $resolvedInstallDir 'start-agent.cmd'

if ([string]::IsNullOrWhiteSpace($NodeId)) {
    $NodeId = Get-TomlStr $tomlPath 'node_id'
}
if ([string]::IsNullOrWhiteSpace($ControlUrl)) {
    $ControlUrl = Get-TomlStr $tomlPath 'control_url'
}
$ControlUrl = $ControlUrl.TrimEnd('/')

if ([string]::IsNullOrWhiteSpace($DataDir) -and (Test-Path $tomlPath)) {
    $updDir = Get-TomlStr $tomlPath 'update_state_dir'
    if (-not [string]::IsNullOrWhiteSpace($updDir) -and [System.IO.Path]::IsPathRooted($updDir.Replace('/', '\'))) {
        $DataDir = Split-Path -Parent (Split-Path -Parent ($updDir.Replace('/', '\')))
    }
    if ([string]::IsNullOrWhiteSpace($DataDir)) {
        $wsRoot = Get-TomlStr $tomlPath 'workspace_root'
        if (-not [string]::IsNullOrWhiteSpace($wsRoot) -and [System.IO.Path]::IsPathRooted($wsRoot.Replace('/', '\'))) {
            $DataDir = Split-Path -Parent (Split-Path -Parent ($wsRoot.Replace('/', '\')))
        }
    }
}
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $env:USERPROFILE '.taskflow\agent'
}
$resolvedDataDir = [System.IO.Path]::GetFullPath($DataDir)
$pidFile = Join-Path $resolvedDataDir 'agent.pid'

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

if (-not [string]::IsNullOrWhiteSpace($NodeId)) {
    $taskName = "TaskFlowAgent-$(Normalize-NodeId $NodeId)"
    try { & schtasks.exe /Delete /F /TN $taskName 2>$null | Out-Null } catch {}
}

if ($Deregister) {
    if (-not [string]::IsNullOrWhiteSpace($ControlUrl) -and -not [string]::IsNullOrWhiteSpace($NodeId)) {
        Invoke-ControlDeleteNode $ControlUrl $NodeId
    } else {
        Write-Warning '-Deregister skipped: ControlUrl or NodeId could not be resolved.'
    }
}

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

Write-Host "[uninstall] Uninstalled taskflow-agent from $resolvedInstallDir."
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
