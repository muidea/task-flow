$ErrorActionPreference = 'Stop'

New-Item -ItemType Directory -Path 'artifacts' -Force | Out-Null
New-Item -ItemType Directory -Path '.taskflow' -Force | Out-Null

$epoch = if ($env:TASKFLOW_EPOCH) { $env:TASKFLOW_EPOCH } else { '1' }
$taskId = if ($env:TASKFLOW_TASK_ID) { $env:TASKFLOW_TASK_ID } else { 'unknown' }
$progress = if ($env:DEMO_PROGRESS) { [int]$env:DEMO_PROGRESS } else { 40 }
$now = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')

Add-Content -Path 'artifacts\lineage.txt' -Value "epoch=$epoch at=$now" -Encoding UTF8

function Write-StateFile {
    $ts = (Get-Date).ToUniversalTime().ToString('yyyy-MM-ddTHH:mm:ssZ')
    $obj = [ordered]@{
        schema_version    = '1.0'
        task_id           = $taskId
        epoch             = [int]$epoch
        state_seq         = 1
        stage_name        = "working_epoch_$epoch"
        progress_pct      = $progress
        session_cursor    = [ordered]@{
            epoch_seen = [int]$epoch
            flushed_at = $ts
        }
        context_variables = [ordered]@{
            mode     = 'windows-verify'
            platform = 'windows'
        }
        saved_at          = $ts
    }
    $json = $obj | ConvertTo-Json -Depth 5
    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText((Join-Path (Get-Location) '.taskflow\state.json.tmp'), $json, $utf8NoBom)
    Move-Item -LiteralPath '.taskflow\state.json.tmp' -Destination '.taskflow\state.json' -Force
}

Write-StateFile

while ($true) {
    Start-Sleep -Seconds 1
    Write-StateFile
}
