param(
    [Parameter(Mandatory = $true)][string]$ControlUrl,
    [string]$InstallDir = 'C:\taskflow-agent',
    [string]$BinaryPath = '',
    [string]$NodeId = '',
    [string]$NodeName = '',
    [int]$ListenPort = 8081,
    [string]$AdvertiseEndpoint = '',
    [string]$Zone = 'default',
    [int]$MaxSlots = 0,
    [switch]$AsService,
    [string]$ServiceName = 'TaskFlowAgent',
    [switch]$AutoStart
)

$ErrorActionPreference = 'Stop'

foreach ($name in @('http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'all_proxy')) {
    Remove-Item "Env:$name" -ErrorAction SilentlyContinue
}

$ControlUrl = $ControlUrl.TrimEnd('/')

function Normalize-NodeId([string]$Raw) {
    $id = ($Raw.ToLowerInvariant() -replace '[^a-z0-9]+', '-').Trim('-')
    if ([string]::IsNullOrWhiteSpace($id)) { return 'node-01' }
    return $id
}

function Escape-TomlStr([string]$Value) {
    if ($null -eq $Value) { return '' }
    return $Value.Replace('\', '\\').Replace('"', '\"')
}

$gitCmd = Get-Command git -ErrorAction SilentlyContinue
if (-not $gitCmd) {
    throw 'Git for Windows is required on PATH before installing taskflow-agent.'
}
Write-Host "[install] Git detected: $(& git --version)"

$scriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
if ([string]::IsNullOrWhiteSpace($BinaryPath)) {
    $candidates = @(
        (Join-Path $scriptDir 'taskflow-agent.exe'),
        (Join-Path $scriptDir '..\taskflow-agent.exe'),
        (Join-Path $scriptDir '..\..\target\release\taskflow-agent.exe'),
        '.\taskflow-agent.exe'
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) {
            $BinaryPath = (Resolve-Path $c).Path
            break
        }
    }
}
if ([string]::IsNullOrWhiteSpace($BinaryPath) -or -not (Test-Path $BinaryPath)) {
    throw 'Cannot locate taskflow-agent.exe; pass -BinaryPath <PATH>.'
}
$BinaryPath = (Resolve-Path $BinaryPath).Path

$rawHost = $env:COMPUTERNAME
if ([string]::IsNullOrWhiteSpace($rawHost)) { $rawHost = [System.Net.Dns]::GetHostName() }
if ([string]::IsNullOrWhiteSpace($NodeName)) { $NodeName = $rawHost }
if ([string]::IsNullOrWhiteSpace($NodeId)) {
    $NodeId = Normalize-NodeId $rawHost
} else {
    $NodeId = Normalize-NodeId $NodeId
}

if ($MaxSlots -le 0) {
    $MaxSlots = [Math]::Min(64, [Math]::Max(1, [Environment]::ProcessorCount))
}

if ([string]::IsNullOrWhiteSpace($AdvertiseEndpoint)) {
    $outboundIp = '127.0.0.1'
    try {
        $uri = [Uri]$ControlUrl
        $ctrlHost = $uri.Host
        $ctrlPort = if ($uri.Port -gt 0) { $uri.Port } elseif ($uri.Scheme -eq 'https') { 443 } else { 80 }
        if ($ctrlHost -notin @('localhost', '127.0.0.1', '::1')) {
            $udp = [System.Net.Sockets.UdpClient]::new()
            $udp.Connect($ctrlHost, $ctrlPort)
            $ep = [System.Net.IPEndPoint]$udp.Client.LocalEndPoint
            $udp.Close()
            if ($ep -and $ep.Address) {
                $outboundIp = $ep.Address.IPAddressToString
            }
        }
    } catch {
        $outboundIp = '127.0.0.1'
    }
    $AdvertiseEndpoint = "http://${outboundIp}:${ListenPort}"
} else {
    $AdvertiseEndpoint = $AdvertiseEndpoint.TrimEnd('/')
}

$cfgDir = Join-Path $InstallDir 'config'
$wsDir = Join-Path $InstallDir "data\workspaces\$NodeId"
$logDir = Join-Path $InstallDir 'data\logs'
New-Item -ItemType Directory -Path $cfgDir -Force | Out-Null
New-Item -ItemType Directory -Path $wsDir -Force | Out-Null
New-Item -ItemType Directory -Path $logDir -Force | Out-Null

$resolvedInstallDir = (Resolve-Path $InstallDir).Path
$targetExe = Join-Path $resolvedInstallDir 'taskflow-agent.exe'
if ([StringComparer]::OrdinalIgnoreCase.Compare($BinaryPath, $targetExe) -ne 0) {
    Copy-Item -Path $BinaryPath -Destination $targetExe -Force
}

$wsDirToml = Escape-TomlStr ($wsDir.Replace('\', '/'))
$nodeIdToml = Escape-TomlStr $NodeId
$nodeNameToml = Escape-TomlStr $NodeName
$ctrlToml = Escape-TomlStr $ControlUrl
$advToml = Escape-TomlStr $AdvertiseEndpoint
$zoneToml = Escape-TomlStr $Zone

$tomlContent = @"
[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true

[initiators.git-workspace.config]
workspace_root = "$wsDirToml"
git_user_name = "TaskFlow $nodeNameToml"
git_user_email = "$nodeIdToml@localhost"

[modules.session-supervisor]
enabled = true

[modules.session-supervisor.config]
node_id = "$nodeIdToml"
control_url = "$ctrlToml"
safepoint_interval_secs = 10

[modules.heartbeat-reporter]
enabled = true

[modules.heartbeat-reporter.config]
node_id = "$nodeIdToml"
node_name = "$nodeNameToml"
advertise_endpoint = "$advToml"
zone = "$zoneToml"
capability_tags = ["Process", "Git-Sync", "windows"]
max_slots = $MaxSlots
control_url = "$ctrlToml"
interval_secs = 5
auto_register = true
workspace_root = "$wsDirToml"

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "0.0.0.0:$ListenPort"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
"@

$utf8NoBom = New-Object System.Text.UTF8Encoding($false)
$tomlPath = Join-Path $cfgDir 'agent.toml'
[System.IO.File]::WriteAllText($tomlPath, $tomlContent, $utf8NoBom)

$cmdPath = Join-Path $resolvedInstallDir 'start-agent.cmd'
$cmdBody = "@echo off`r`ncd /d `"$resolvedInstallDir`"`r`n`"$targetExe`" --config `"$tomlPath`"`r`n"
[System.IO.File]::WriteAllText($cmdPath, $cmdBody, $utf8NoBom)

Write-Host "[install] Configured node '$NodeId' -> control=$ControlUrl, advertise=$AdvertiseEndpoint"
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
    & sc.exe create $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Worker Agent ($NodeId)" | Out-Null
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to create Windows Service '$ServiceName' (exit $LASTEXITCODE)."
    }
    & sc.exe failure $ServiceName reset= 86400 actions= restart/5000/restart/5000/restart/5000 | Out-Null
    Start-Service -Name $ServiceName
    Write-Host "[install] Windows Service '$ServiceName' created and started."
} elseif ($AutoStart) {
    $taskName = "TaskFlowAgent-$NodeId"
    try {
        & schtasks /Create /F /SC ONLOGON /TN $taskName /TR "`"$cmdPath`"" | Out-Null
        if ($LASTEXITCODE -eq 0) {
            Write-Host "[install] Registered scheduled logon task '$taskName'."
        }
    } catch {
        Write-Warning "Could not register scheduled task ($($_.Exception.Message)); continuing with background process start."
    }

    Start-Process -FilePath $targetExe -ArgumentList @('--config', $tomlPath) `
        -WorkingDirectory $resolvedInstallDir `
        -RedirectStandardOutput (Join-Path $logDir 'agent.out.log') `
        -RedirectStandardError (Join-Path $logDir 'agent.err.log') `
        -WindowStyle Hidden | Out-Null
}

if ($AsService -or $AutoStart) {
    $confirmed = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $nodes = Invoke-RestMethod -Uri "$ControlUrl/api/v1/nodes" -TimeoutSec 2
            foreach ($n in $nodes) {
                if ($n.node_id -eq $NodeId -and $n.admin_status -eq 'ONLINE' -and $n.health_status -eq 'HEALTHY') {
                    $confirmed = $true
                    break
                }
            }
            if ($confirmed) { break }
        } catch {}
        Start-Sleep -Milliseconds 500
    }
    if ($confirmed) {
        Write-Host "[install] Node '$NodeId' confirmed ONLINE/HEALTHY on $ControlUrl."
    } else {
        Write-Warning "Node '$NodeId' did not yet confirm on $ControlUrl/api/v1/nodes; check logs in $logDir."
    }
}
