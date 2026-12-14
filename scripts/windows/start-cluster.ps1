$ErrorActionPreference = 'Stop'

foreach ($name in @('http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'all_proxy')) {
    Remove-Item "Env:$name" -ErrorAction SilentlyContinue
}

$RootDir = Split-Path -Parent $PSScriptRoot
Set-Location $RootDir

$ControlExe = Join-Path $RootDir 'taskflow-control.exe'
$AgentExe = Join-Path $RootDir 'taskflow-agent.exe'
if (-not (Test-Path $ControlExe)) { throw "Missing $ControlExe" }
if (-not (Test-Path $AgentExe)) { throw "Missing $AgentExe" }

$DataDir = Join-Path $RootDir 'data'
$LogsDir = Join-Path $DataDir 'logs'
$PidsDir = Join-Path $DataDir 'pids'
New-Item -ItemType Directory -Path $LogsDir -Force | Out-Null
New-Item -ItemType Directory -Path $PidsDir -Force | Out-Null
New-Item -ItemType Directory -Path (Join-Path $DataDir 'workspaces\node-a') -Force | Out-Null
New-Item -ItemType Directory -Path (Join-Path $DataDir 'workspaces\node-b') -Force | Out-Null

foreach ($svc in @('control', 'agent-node-a', 'agent-node-b')) {
    $pidFile = Join-Path $PidsDir "$svc.pid"
    if (Test-Path $pidFile) {
        $existingPid = (Get-Content $pidFile -ErrorAction SilentlyContinue | Select-Object -First 1).Trim()
        if ($existingPid -match '^\d+$') {
            $proc = Get-Process -Id ([int]$existingPid) -ErrorAction SilentlyContinue
            if ($proc) {
                throw "Service '$svc' is already running (PID $existingPid). Run .\scripts\stop-cluster.ps1 first."
            }
        }
    }
}

$DemoRepo = Join-Path $DataDir 'demo-repo.git'
if (-not (Test-Path (Join-Path $DemoRepo 'objects'))) {
    Write-Host "Initializing bare demo Git repository at $DemoRepo..."
    $TmpSeed = Join-Path ([IO.Path]::GetTempPath()) ('taskflow-seed-' + [guid]::NewGuid().ToString('N'))
    try {
        & git init --bare $DemoRepo | Out-Null
        if ($LASTEXITCODE -ne 0) { throw 'git init --bare failed' }
        & git -C $DemoRepo symbolic-ref HEAD refs/heads/main
        & git init $TmpSeed | Out-Null
        & git -C $TmpSeed checkout -B main | Out-Null
        Set-Content -Path (Join-Path $TmpSeed 'README.md') -Value "# TaskFlow Demo Workspace`nInitialized for Windows deployment bundle." -Encoding UTF8
        & git -C $TmpSeed add README.md
        & git -C $TmpSeed -c user.name='TaskFlow Verify' -c user.email='verify@taskflow.local' commit -m 'init main' | Out-Null
        & git -C $TmpSeed remote add origin $DemoRepo
        & git -C $TmpSeed push -u origin main | Out-Null
    } finally {
        if (Test-Path $TmpSeed) { Remove-Item -Recurse -Force $TmpSeed -ErrorAction SilentlyContinue }
    }
}

function Start-ServiceProc([string]$Name, [string]$Exe, [string]$ConfigRel) {
    $stdout = Join-Path $LogsDir "$Name.log"
    $stderr = Join-Path $LogsDir "$Name.err.log"
    $proc = Start-Process -FilePath $Exe -ArgumentList @('--config', $ConfigRel) `
        -WorkingDirectory $RootDir -RedirectStandardOutput $stdout -RedirectStandardError $stderr `
        -WindowStyle Hidden -PassThru
    Set-Content -Path (Join-Path $PidsDir "$Name.pid") -Value $proc.Id -Encoding ASCII
    return $proc
}

Write-Host 'Starting taskflow-control on http://127.0.0.1:19080 ...'
$ctrlProc = Start-ServiceProc -Name 'control' -Exe $ControlExe -ConfigRel 'config\control.toml'

$ctrlReady = $false
for ($i = 0; $i -lt 80; $i++) {
    if ($ctrlProc.HasExited) { break }
    try {
        $resp = Invoke-RestMethod -Uri 'http://127.0.0.1:19080/healthz' -TimeoutSec 2
        if ($resp.status -eq 'ok') {
            $ctrlReady = $true
            break
        }
    } catch {}
    Start-Sleep -Milliseconds 250
}
if (-not $ctrlReady) {
    Write-Host 'ERROR: taskflow-control failed to become ready.' -ForegroundColor Red
    Get-Content (Join-Path $LogsDir 'control.err.log') -Tail 40 -ErrorAction SilentlyContinue
    & (Join-Path $PSScriptRoot 'stop-cluster.ps1')
    exit 1
}

Write-Host 'Starting taskflow-agent node-a and node-b (tunnel-only)...'
$agentA = Start-ServiceProc -Name 'agent-node-a' -Exe $AgentExe -ConfigRel 'config\agent-node-a.toml'
$agentB = Start-ServiceProc -Name 'agent-node-b' -Exe $AgentExe -ConfigRel 'config\agent-node-b.toml'

$nodesReady = $false
for ($i = 0; $i -lt 80; $i++) {
    if ($agentA.HasExited -or $agentB.HasExited) { break }
    try {
        $nodes = Invoke-RestMethod -Uri 'http://127.0.0.1:19080/api/v1/nodes' -TimeoutSec 2
        $byId = @{}
        foreach ($n in $nodes) { $byId[$n.node_id] = $n }
        if ($byId.ContainsKey('node-a') -and $byId.ContainsKey('node-b') -and
            $byId['node-a'].admin_status -eq 'ONLINE' -and $byId['node-a'].health_status -eq 'HEALTHY' -and $byId['node-a'].tunnel_connected -eq $true -and
            $byId['node-b'].admin_status -eq 'ONLINE' -and $byId['node-b'].health_status -eq 'HEALTHY' -and $byId['node-b'].tunnel_connected -eq $true) {
            $nodesReady = $true
            break
        }
    } catch {}
    Start-Sleep -Milliseconds 250
}
if (-not $nodesReady) {
    Write-Host 'ERROR: node-a and node-b did not reach ONLINE/HEALTHY with tunnel connected within 20s.' -ForegroundColor Red
    & (Join-Path $PSScriptRoot 'stop-cluster.ps1')
    exit 1
}

Write-Host ''
Write-Host '================================================================='
Write-Host ' TaskFlow Windows Cluster Started'
Write-Host '================================================================='
Write-Host ' Web Console   : http://127.0.0.1:19080/'
Write-Host ' Control API   : http://127.0.0.1:19080/api/v1/overview'
Write-Host ' Nodes         : node-a (tunnel://node-a), node-b (tunnel://node-b) [ONLINE/HEALTHY/TUNNEL]'
Write-Host " Demo Git Repo : $DemoRepo"
Write-Host " Demo Worker   : powershell -NoProfile -ExecutionPolicy Bypass -File `"$(Join-Path $PSScriptRoot 'demo-worker.ps1')`""
Write-Host ' Stop Command  : powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\stop-cluster.ps1'
Write-Host '================================================================='
