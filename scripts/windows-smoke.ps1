param(
    [Parameter(Mandatory = $true)][string]$BinaryDir
)

$ErrorActionPreference = 'Stop'

foreach ($name in @('http_proxy', 'https_proxy', 'HTTP_PROXY', 'HTTPS_PROXY', 'ALL_PROXY', 'all_proxy')) {
    Remove-Item "Env:$name" -ErrorAction SilentlyContinue
}

$BinaryDir = (Resolve-Path $BinaryDir).Path
$ControlExe = Join-Path $BinaryDir 'taskflow-control.exe'
$AgentExe = Join-Path $BinaryDir 'taskflow-agent.exe'
if (-not (Test-Path $ControlExe)) { throw "Missing control binary: $ControlExe" }
if (-not (Test-Path $AgentExe)) { throw "Missing agent binary: $AgentExe" }

$work = Join-Path ([IO.Path]::GetTempPath()) ('taskflow-win-smoke-' + [guid]::NewGuid().ToString('N'))
New-Item -ItemType Directory -Path $work -Force | Out-Null

$procs = @()
function Get-FreePort {
    $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Loopback, 0)
    $listener.Start()
    $port = $listener.LocalEndpoint.Port
    $listener.Stop()
    return $port
}

try {
    $ctrlPort = Get-FreePort
    $ctrlUrl = "http://127.0.0.1:$ctrlPort"

    $gitReposDir = Join-Path $work 'git-repos'
    New-Item -ItemType Directory -Path $gitReposDir -Force | Out-Null

    $workFwd = $work.Replace('\', '/')
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)

    $ctrlCfg = @"
[application]
name = "taskflow-control"

[initiators.storage]
enabled = true
[initiators.storage.config]
database_url = "sqlite://$workFwd/control.db"

[initiators.builtin-git]
enabled = true
[initiators.builtin-git.config]
repos_dir = "$workFwd/git-repos"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

[modules.node-registry]
enabled = true
[modules.node-registry.config]
health_sweep_interval_secs = 2
suspect_after_secs = 15
unreachable_after_secs = 45

[modules.state-ledger]
enabled = true

[modules.hosting-proxy]
enabled = true

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
quiesce_timeout_secs = 15
activation_timeout_secs = 30
gc_retain_secs = 0
wait_for_heartbeat = true

[modules.auto-scheduler]
enabled = false

[modules.control-http]
enabled = true
[modules.control-http.config]
listen_addr = "127.0.0.1:$ctrlPort"
enable_ui = true

[messaging]
default_queue_capacity = 256
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"@
    $ctrlCfgPath = Join-Path $work 'control.toml'
    [System.IO.File]::WriteAllText($ctrlCfgPath, $ctrlCfg, $utf8NoBom)

    function Write-AgentCfg([string]$NodeId) {
        $cfg = @"
[application]
name = "taskflow-agent"

[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "$workFwd/ws-$NodeId"
git_user_name = "TaskFlow $NodeId"
git_user_email = "$NodeId@localhost"

[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "$NodeId"
control_url = "$ctrlUrl"
safepoint_interval_secs = 2

[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "$NodeId"
node_name = "Smoke $NodeId"
advertise_endpoint = "tunnel://$NodeId"
zone = "AZ-Win"
capability_tags = ["Process", "Git-Sync"]
max_slots = 8
control_url = "$ctrlUrl"
interval_secs = 2
auto_register = true
workspace_root = "$workFwd/ws-$NodeId"

[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "127.0.0.1:0"
update_state_dir = "$workFwd/updates-$NodeId"
control_url = "$ctrlUrl"
node_id = "$NodeId"

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 15
"@
        $path = Join-Path $work "agent-$NodeId.toml"
        [System.IO.File]::WriteAllText($path, $cfg, $utf8NoBom)
        return $path
    }

    $agentACfgPath = Write-AgentCfg -NodeId 'node-a'
    $agentBCfgPath = Write-AgentCfg -NodeId 'node-b'

    $ctrlOut = Join-Path $work 'control.out.log'
    $ctrlErr = Join-Path $work 'control.err.log'
    $ctrlProc = Start-Process -FilePath $ControlExe -ArgumentList @('--config', $ctrlCfgPath) `
        -WorkingDirectory $work -RedirectStandardOutput $ctrlOut -RedirectStandardError $ctrlErr `
        -WindowStyle Hidden -PassThru
    $procs += $ctrlProc

    $healthy = $false
    for ($i = 0; $i -lt 60; $i++) {
        if ($ctrlProc.HasExited) { break }
        try {
            $h = Invoke-RestMethod -Uri "$ctrlUrl/healthz" -TimeoutSec 2
            if ($h.status -eq 'ok') { $healthy = $true; break }
        } catch {}
        Start-Sleep -Milliseconds 250
    }
    if (-not $healthy) {
        Get-Content $ctrlErr -ErrorAction SilentlyContinue
        throw 'taskflow-control failed to become healthy'
    }

    $agentA = Start-Process -FilePath $AgentExe -ArgumentList @('--config', $agentACfgPath) `
        -WorkingDirectory $work -RedirectStandardOutput (Join-Path $work 'a.out.log') `
        -RedirectStandardError (Join-Path $work 'a.err.log') -WindowStyle Hidden -PassThru
    $agentB = Start-Process -FilePath $AgentExe -ArgumentList @('--config', $agentBCfgPath) `
        -WorkingDirectory $work -RedirectStandardOutput (Join-Path $work 'b.out.log') `
        -RedirectStandardError (Join-Path $work 'b.err.log') -WindowStyle Hidden -PassThru
    $procs += $agentA, $agentB

    # 1. Verify embedded Web UI assets + clean non-project content
    $html = (Invoke-WebRequest -Uri "$ctrlUrl/" -UseBasicParsing -TimeoutSec 5).Content
    if ($html -notmatch 'TaskFlow') { throw 'Embedded HTML missing TaskFlow title' }
    if ($html -notmatch './vendor/tailwindcss.js') { throw 'Embedded HTML missing vendored tailwind' }
    if ($html -match 'cdn\.tailwindcss\.com|modorch|AuthoritativeTaskState|api-url-input') {
        throw 'Embedded HTML contains unexpected CDN or non-project strings'
    }
    foreach ($asset in @('/src/api.js', '/src/app.js', '/src/styles.css', '/vendor/tailwindcss.js', '/vendor/chart.umd.min.js')) {
        $resp = Invoke-WebRequest -Uri "$ctrlUrl$asset" -UseBasicParsing -TimeoutSec 5
        if ($resp.StatusCode -ne 200) { throw "Asset $asset returned $($resp.StatusCode)" }
    }
    Write-Host '[PASS] Windows Control /healthz & 6/6 embedded offline Web UI assets'

    # 2. Wait for both nodes ONLINE + HEALTHY
    $nodesOk = $false
    for ($i = 0; $i -lt 60; $i++) {
        $nodes = Invoke-RestMethod -Uri "$ctrlUrl/api/v1/nodes" -TimeoutSec 2
        $byId = @{}
        foreach ($n in $nodes) { $byId[$n.node_id] = $n }
        if ($byId.ContainsKey('node-a') -and $byId.ContainsKey('node-b') -and
            $byId['node-a'].admin_status -eq 'ONLINE' -and $byId['node-a'].health_status -eq 'HEALTHY' -and $byId['node-a'].tunnel_connected -eq $true -and
            $byId['node-b'].admin_status -eq 'ONLINE' -and $byId['node-b'].health_status -eq 'HEALTHY' -and $byId['node-b'].tunnel_connected -eq $true -and
            $byId['node-a'].host_info.os_family -eq 'windows' -and $byId['node-a'].host_info.cpu_cores -ge 1 -and
            -not [string]::IsNullOrWhiteSpace($byId['node-a'].host_info.agent_version)) {
            $nodesOk = $true
            break
        }
        Start-Sleep -Milliseconds 250
    }
    if (-not $nodesOk) { throw 'Nodes did not register ONLINE/HEALTHY with tunnel connected on Windows' }
    Write-Host '[PASS] Windows node-a & node-b registered ONLINE/HEALTHY'

    # 3. Create v2.0 Workspace -> WorkTask -> TaskItem -> dispatch to node-a, verify completion & Builtin Git epoch-1
    $wsBody = @{
        workspace_id     = 'WS-WIN-SMOKE-001'
        name             = 'Windows Batch Smoke'
        owner_group      = 'win-smoke'
        common_goal      = 'Verify Windows v2.0 workspace execution and builtin git'
        retention_policy = @{
            mode        = 'GOAL_DECLARED_FILES'
            allow_globs = @('artifacts/**')
        }
        git_source       = @{
            source   = 'BUILTIN_MANAGED'
            base_ref = 'main'
        }
        priority         = 'P1'
        required_slots   = 1
        disk_quota_mb    = 256
        affinity_tags    = @('Process')
    } | ConvertTo-Json -Depth 6

    $createdWs = Invoke-RestMethod -Method Post -Uri "$ctrlUrl/api/v1/workspaces" `
        -ContentType 'application/json; charset=utf-8' -Headers @{ 'X-Request-Id' = 'win-smoke-001' } `
        -Body ([System.Text.Encoding]::UTF8.GetBytes($wsBody)) -TimeoutSec 10
    if ($createdWs.workspace_id -ne 'WS-WIN-SMOKE-001') { throw 'Unexpected workspace_id' }

    $taskBody = @{
        name             = 'Windows Smoke Stage'
        goal_description = 'Run Windows batch command'
        priority         = 'P1'
    } | ConvertTo-Json -Depth 4
    $createdTask = Invoke-RestMethod -Method Post -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001/tasks" `
        -ContentType 'application/json; charset=utf-8' `
        -Body ([System.Text.Encoding]::UTF8.GetBytes($taskBody)) -TimeoutSec 10

    $itemBody = @{
        name           = 'Windows Batch Item'
        driver_mode    = 'PTY_CONSOLE'
        exec_command   = 'mkdir artifacts 2>nul & echo win_smoke_ok>artifacts\win.txt & exit /b 0'
        resumable      = $false
        cross_platform = $true
    } | ConvertTo-Json -Depth 4
    Invoke-RestMethod -Method Post -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001/tasks/$($createdTask.task_id)/items" `
        -ContentType 'application/json; charset=utf-8' `
        -Body ([System.Text.Encoding]::UTF8.GetBytes($itemBody)) -TimeoutSec 10 | Out-Null

    $migBody = @{
        target_node_id = 'node-a'
        mode           = 'LIVE_CHECKPOINT'
        operator       = 'win-smoke'
        reason         = 'initial dispatch'
        force_takeover = $false
    } | ConvertTo-Json -Depth 4
    Invoke-RestMethod -Method Post -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001/migrate" `
        -ContentType 'application/json; charset=utf-8' `
        -Body ([System.Text.Encoding]::UTF8.GetBytes($migBody)) -TimeoutSec 10 | Out-Null

    $doneOk = $false
    $lastDetail = $null
    for ($i = 0; $i -lt 80; $i++) {
        $d = Invoke-RestMethod -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001" -TimeoutSec 2
        $lastDetail = $d
        if ($d.workspace.status -eq 'COMPLETED' -and $d.tasks[0].progress_pct -eq 100) {
            $doneOk = $true
            break
        }
        Start-Sleep -Milliseconds 250
    }
    if (-not $doneOk) {
        if ($lastDetail) {
            $firstItem = if ($lastDetail.items -and $lastDetail.items.Count -gt 0) { $lastDetail.items[0] } else { $null }
            Write-Host ("=== Smoke Failure Summary: ws_status={0} ws_err={1} item_status={2} item_err={3} ===" -f `
                $lastDetail.workspace.status, $lastDetail.workspace.last_error, `
                $firstItem.status, $firstItem.last_error)
            try {
                $rtSnap = Invoke-RestMethod -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001/runtime" -TimeoutSec 2
                Write-Host '=== Last Workspace Runtime ==='
                Write-Host ($rtSnap | ConvertTo-Json -Depth 6)
            } catch {
                Write-Host "=== Workspace Runtime Unavailable: $($_.Exception.Message) ==="
            }
            Write-Host '=== Last Workspace Detail ==='
            Write-Host ($lastDetail | ConvertTo-Json -Depth 6)
        }
        foreach ($logName in @('control.out.log', 'control.err.log', 'a.out.log', 'a.err.log')) {
            $logPath = Join-Path $work $logName
            if (Test-Path $logPath) {
                Write-Host "=== Tail of $logName ==="
                Get-Content $logPath -Tail 50 -ErrorAction SilentlyContinue
            }
        }
        throw 'Windows smoke workspace did not reach COMPLETED 100%'
    }

    $ctx = Invoke-RestMethod -Uri "$ctrlUrl/api/v1/workspaces/WS-WIN-SMOKE-001/context?file=artifacts/win.txt" -TimeoutSec 5
    if ($ctx.selected_file_content -notmatch 'win_smoke_ok') {
        throw "Unexpected context file content: $($ctx.selected_file_content)"
    }

    $wsBareRepo = Join-Path $gitReposDir 'WS-WIN-SMOKE-001.git'
    $refs = (& git --git-dir=$wsBareRepo show-ref) | Out-String
    if ($refs -notmatch 'refs/heads/ws/WS-WIN-SMOKE-001/epoch-1') {
        throw 'Missing Builtin Git epoch-1 branch after Windows workspace completion'
    }
    Write-Host '[PASS] Windows v2.0 workspace dispatch, Builtin Git epoch-1 commit & COMPLETED 100%'
    Write-Host 'ALL WINDOWS SMOKE CHECKS PASSED!'
} finally {
    foreach ($p in $procs) {
        if ($p -and (-not $p.HasExited)) {
            Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
        }
    }
    if (Test-Path $work) {
        Remove-Item -Recurse -Force $work -ErrorAction SilentlyContinue
    }
}
