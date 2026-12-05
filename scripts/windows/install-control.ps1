param(
    [string]$InstallDir = '',
    [string]$DataDir = '',
    [string]$BinaryPath = '',
    [int]$ListenPort = 8080,
    [string]$ControlAdvertiseUrl = '',
    [string]$Version = '',
    [switch]$Prerelease,
    [string]$GitHubRepo = 'muidea/task-flow',
    [string]$Proxy = '',
    [switch]$AsService,
    [string]$ServiceName = 'TaskFlowControl',
    [switch]$AutoStart,
    [switch]$Uninstall
)

$ErrorActionPreference = 'Stop'
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

function Test-IsAdmin {
    return ([Security.Principal.WindowsPrincipal][Security.Principal.WindowsIdentity]::GetCurrent()).IsInRole(
        [Security.Principal.WindowsBuiltInRole]::Administrator
    )
}

function Escape-TomlStr([string]$Value) {
    if ($null -eq $Value) { return '' }
    return $Value.Replace('\', '\\').Replace('"', '\"')
}

function Stop-TrackedProcess([string]$PidFile, [string]$ExePath) {
    if (Test-Path $PidFile) {
        $rawPid = (Get-Content -Path $PidFile -ErrorAction SilentlyContinue | Select-Object -First 1)
        $parsedPid = 0
        if ($rawPid -and [int]::TryParse($rawPid.Trim(), [ref]$parsedPid) -and $parsedPid -gt 0) {
            $proc = Get-Process -Id $parsedPid -ErrorAction SilentlyContinue
            if ($proc) {
                Write-Host "[install] Stopping tracked process (PID $parsedPid)..."
                Stop-Process -Id $parsedPid -Force -ErrorAction SilentlyContinue
                try { $proc.WaitForExit(10000) | Out-Null } catch {}
            }
        }
        Remove-Item -Path $PidFile -Force -ErrorAction SilentlyContinue
    }
    if (-not [string]::IsNullOrWhiteSpace($ExePath)) {
        $fullExe = [System.IO.Path]::GetFullPath($ExePath)
        foreach ($p in @(Get-Process -ErrorAction SilentlyContinue)) {
            try {
                if ($p.Path -and [StringComparer]::OrdinalIgnoreCase.Compare([System.IO.Path]::GetFullPath($p.Path), $fullExe) -eq 0) {
                    Write-Host "[install] Stopping running binary process '$($p.ProcessName)' (PID $($p.Id))..."
                    Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue
                    try { $p.WaitForExit(10000) | Out-Null } catch {}
                }
            } catch {}
        }
    }
}

function Invoke-DirectGetText([string]$Uri, [int]$TimeoutMs = 3000) {
    $req = [System.Net.HttpWebRequest]::Create($Uri)
    $req.Method = 'GET'
    $req.Timeout = $TimeoutMs
    $req.Proxy = $null
    $resp = $req.GetResponse()
    try {
        $reader = New-Object System.IO.StreamReader($resp.GetResponseStream(), [System.Text.Encoding]::UTF8)
        try {
            return $reader.ReadToEnd()
        } finally {
            $reader.Dispose()
        }
    } finally {
        $resp.Dispose()
    }
}

function Normalize-HttpProxy([string]$Raw) {
    if ([string]::IsNullOrWhiteSpace($Raw)) { return '' }
    $s = $Raw.Trim().Trim('"', "'").Trim()
    if ([string]::IsNullOrWhiteSpace($s)) { return '' }
    if ($s -match '^(?i)(https?)://') {
        return $s.TrimEnd('/')
    }
    if ($s -match '://') {
        return ''
    }
    return ('http://' + $s.TrimEnd('/'))
}

function Parse-WindowsProxyServer([string]$Raw) {
    if ([string]::IsNullOrWhiteSpace($Raw)) { return '' }
    $t = $Raw.Trim()
    if (-not $t.Contains('=')) {
        return (Normalize-HttpProxy $t)
    }
    $httpVal = ''
    $httpsVal = ''
    foreach ($part in ($t -split '[;,]')) {
        $kv = $part.Trim().Split('=', 2)
        if ($kv.Count -ne 2) { continue }
        $k = $kv[0].Trim().ToLowerInvariant()
        if ($k -eq 'https' -and [string]::IsNullOrWhiteSpace($httpsVal)) {
            $httpsVal = Normalize-HttpProxy $kv[1]
        } elseif ($k -eq 'http' -and [string]::IsNullOrWhiteSpace($httpVal)) {
            $httpVal = Normalize-HttpProxy $kv[1]
        }
    }
    if (-not [string]::IsNullOrWhiteSpace($httpsVal)) { return $httpsVal }
    return $httpVal
}

function Test-ProxyBypassHost([string]$TargetHost, [string]$BypassList) {
    if ([string]::IsNullOrWhiteSpace($TargetHost) -or [string]::IsNullOrWhiteSpace($BypassList)) { return $false }
    $h = $TargetHost.Trim().Trim('[', ']').ToLowerInvariant()
    foreach ($rawEntry in ($BypassList -split '[,;]')) {
        $entry = $rawEntry.Trim().ToLowerInvariant()
        if ([string]::IsNullOrWhiteSpace($entry)) { continue }
        if ($entry -eq '*') { return $true }
        if ($entry -eq '<local>') {
            if (-not $h.Contains('.') -or $h -eq 'localhost') { return $true }
            $ip = $null
            if ([System.Net.IPAddress]::TryParse($h, [ref]$ip)) {
                if ([System.Net.IPAddress]::IsLoopback($ip)) { return $true }
                $bytes = $ip.GetAddressBytes()
                if ($bytes.Length -eq 4 -and ($bytes[0] -eq 10 -or $bytes[0] -eq 127 -or ($bytes[0] -eq 192 -and $bytes[1] -eq 168) -or ($bytes[0] -eq 169 -and $bytes[1] -eq 254) -or ($bytes[0] -eq 172 -and $bytes[1] -ge 16 -and $bytes[1] -le 31))) {
                    return $true
                }
            }
            continue
        }
        $eh = if ($entry -match '^(.*):(\d+)$') { $Matches[1] } else { $entry }
        if ($eh.EndsWith('.*')) {
            $pfx = $eh.Substring(0, $eh.Length - 2)
            if ($h.StartsWith($pfx + '.')) { return $true }
            continue
        }
        if ($eh.EndsWith('*')) {
            $pfx = $eh.Substring(0, $eh.Length - 1)
            if (-not [string]::IsNullOrWhiteSpace($pfx) -and $h.StartsWith($pfx)) { return $true }
            continue
        }
        if ($eh.StartsWith('*.')) {
            $sfx = $eh.Substring(2)
            if ($h -eq $sfx -or $h.EndsWith('.' + $sfx)) { return $true }
            continue
        }
        if ($eh.StartsWith('.')) {
            $sfx = $eh.Substring(1)
            if ($h -eq $sfx -or $h.EndsWith('.' + $sfx)) { return $true }
            continue
        }
        if ($h -eq $eh) { return $true }
    }
    return $false
}

function Get-HostSystemProxy([string]$TargetUrl = 'https://api.github.com') {
    $targetHost = ''
    $targetUri = $null
    try {
        $targetUri = [Uri]$TargetUrl
        $targetHost = $targetUri.Host.Trim('[', ']').ToLowerInvariant()
    } catch {}
    foreach ($npKey in @('NO_PROXY', 'no_proxy')) {
        $bp = [Environment]::GetEnvironmentVariable($npKey)
        if (-not [string]::IsNullOrWhiteSpace($bp) -and (Test-ProxyBypassHost $targetHost $bp)) {
            return ''
        }
    }
    foreach ($k in @('HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'ALL_PROXY', 'all_proxy')) {
        $v = [Environment]::GetEnvironmentVariable($k)
        $norm = Normalize-HttpProxy $v
        if (-not [string]::IsNullOrWhiteSpace($norm)) {
            return $norm
        }
    }
    $usedSysWebProxy = $false
    try {
        if ($targetUri) {
            $sysProxy = [System.Net.WebRequest]::GetSystemWebProxy()
            if ($sysProxy) {
                $usedSysWebProxy = $true
                if ($sysProxy.IsBypassed($targetUri)) {
                    return ''
                }
                $proxyUri = $sysProxy.GetProxy($targetUri)
                if ($proxyUri -and ($proxyUri.AbsoluteUri -ne $targetUri.AbsoluteUri) -and ($proxyUri.Scheme -in @('http', 'https'))) {
                    return $proxyUri.AbsoluteUri.TrimEnd('/')
                }
            }
        }
    } catch {}
    if (-not $usedSysWebProxy) {
        try {
            $inet = Get-ItemProperty -Path 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Internet Settings' -ErrorAction SilentlyContinue
            if ($inet -and $inet.ProxyEnable -eq 1 -and $inet.ProxyServer) {
                if ($inet.ProxyOverride -and (Test-ProxyBypassHost $targetHost ([string]$inet.ProxyOverride))) {
                    return ''
                }
                $parsed = Parse-WindowsProxyServer ([string]$inet.ProxyServer)
                if (-not [string]::IsNullOrWhiteSpace($parsed)) {
                    return $parsed
                }
            }
        } catch {}
    }
    return ''
}

$script:EffectiveProxy = ''
$script:AutoDetectedProxy = $false
$script:GitHubProxyResolved = $false

function Initialize-GitHubProxy {
    if ($script:GitHubProxyResolved) { return }
    $script:GitHubProxyResolved = $true
    if (-not [string]::IsNullOrWhiteSpace($Proxy)) {
        $script:EffectiveProxy = Normalize-HttpProxy $Proxy
    } else {
        $script:EffectiveProxy = Get-HostSystemProxy
        if (-not [string]::IsNullOrWhiteSpace($script:EffectiveProxy)) {
            $script:AutoDetectedProxy = $true
        }
    }
}

function Invoke-GitHubJson([string]$Uri) {
    Initialize-GitHubProxy
    $params = @{
        Uri     = $Uri
        Headers = @{ 'Accept' = 'application/vnd.github+json'; 'User-Agent' = 'taskflow-installer' }
    }
    if (-not [string]::IsNullOrWhiteSpace($script:EffectiveProxy)) {
        $params['Proxy'] = $script:EffectiveProxy
    }
    return Invoke-RestMethod @params
}

function Invoke-GitHubDownload([string]$Uri, [string]$OutFile) {
    Initialize-GitHubProxy
    $params = @{
        Uri             = $Uri
        OutFile         = $OutFile
        Headers         = @{ 'User-Agent' = 'taskflow-installer' }
        UseBasicParsing = $true
    }
    if (-not [string]::IsNullOrWhiteSpace($script:EffectiveProxy)) {
        $params['Proxy'] = $script:EffectiveProxy
    }
    Invoke-WebRequest @params | Out-Null
}

function Get-ManifestAssetUrl($ReleaseObj) {
    if (-not $ReleaseObj -or $ReleaseObj.draft) { return '' }
    foreach ($asset in @($ReleaseObj.assets)) {
        if ($asset.name -eq 'release-manifest.json' -and -not [string]::IsNullOrWhiteSpace($asset.browser_download_url)) {
            return [string]$asset.browser_download_url
        }
    }
    return ''
}

function ConvertTo-SemVerInfo([string]$Tag) {
    $invalid = @{ Valid = $false; Major = [int64]0; Minor = [int64]0; Patch = [int64]0; Pre = '' }
    if ([string]::IsNullOrWhiteSpace($Tag)) { return $invalid }
    $clean = $Tag.Trim().TrimStart('v', 'V')
    $plusIdx = $clean.IndexOf('+')
    if ($plusIdx -ge 0) {
        $clean = $clean.Substring(0, $plusIdx)
    }
    $dashIdx = $clean.IndexOf('-')
    if ($dashIdx -ge 0) {
        $core = $clean.Substring(0, $dashIdx)
        $pre = $clean.Substring($dashIdx + 1)
    } else {
        $core = $clean
        $pre = ''
    }
    $parts = $core.Split('.')
    if ($parts.Length -lt 1 -or $parts.Length -gt 3) { return $invalid }
    $nums = @([int64]0, [int64]0, [int64]0)
    for ($i = 0; $i -lt $parts.Length; $i++) {
        $p = $parts[$i]
        if ($p -notmatch '^[0-9]+$') { return $invalid }
        $parsed = [int64]0
        $ok = [int64]::TryParse($p, [ref]$parsed)
        if (-not $ok) { return $invalid }
        $nums[$i] = $parsed
    }
    return @{ Valid = $true; Major = $nums[0]; Minor = $nums[1]; Patch = $nums[2]; Pre = $pre }
}

function Compare-SemVerTag([string]$A, [string]$B) {
    $va = ConvertTo-SemVerInfo $A
    $vb = ConvertTo-SemVerInfo $B
    if ($va.Valid -and -not $vb.Valid) { return 1 }
    if (-not $va.Valid -and $vb.Valid) { return -1 }
    if (-not $va.Valid -and -not $vb.Valid) {
        return [string]::CompareOrdinal($A, $B)
    }
    if ($va.Major -ne $vb.Major) {
        if ($va.Major -gt $vb.Major) { return 1 } else { return -1 }
    }
    if ($va.Minor -ne $vb.Minor) {
        if ($va.Minor -gt $vb.Minor) { return 1 } else { return -1 }
    }
    if ($va.Patch -ne $vb.Patch) {
        if ($va.Patch -gt $vb.Patch) { return 1 } else { return -1 }
    }
    if ([string]::IsNullOrEmpty($va.Pre) -and [string]::IsNullOrEmpty($vb.Pre)) { return 0 }
    if ([string]::IsNullOrEmpty($va.Pre)) { return 1 }
    if ([string]::IsNullOrEmpty($vb.Pre)) { return -1 }

    $pa = $va.Pre.Split('.')
    $pb = $vb.Pre.Split('.')
    $minLen = [Math]::Min($pa.Length, $pb.Length)
    for ($i = 0; $i -lt $minLen; $i++) {
        $sa = $pa[$i]
        $sb = $pb[$i]
        $na = [uint64]0
        $nb = [uint64]0
        $isNumA = ($sa -match '^[0-9]+$') -and [uint64]::TryParse($sa, [ref]$na)
        $isNumB = ($sb -match '^[0-9]+$') -and [uint64]::TryParse($sb, [ref]$nb)
        if ($isNumA -and $isNumB) {
            if ($na -ne $nb) {
                if ($na -gt $nb) { return 1 } else { return -1 }
            }
        } elseif ($isNumA -and -not $isNumB) {
            return -1
        } elseif (-not $isNumA -and $isNumB) {
            return 1
        } else {
            $cmp = [string]::CompareOrdinal($sa, $sb)
            if ($cmp -ne 0) {
                if ($cmp -gt 0) { return 1 } else { return -1 }
            }
        }
    }
    if ($pa.Length -ne $pb.Length) {
        if ($pa.Length -gt $pb.Length) { return 1 } else { return -1 }
    }
    return 0
}

function Select-LatestManifestUrl($Releases) {
    $bestRel = $null
    $bestUrl = ''
    foreach ($rel in @($Releases)) {
        $u = Get-ManifestAssetUrl $rel
        if ([string]::IsNullOrWhiteSpace($u)) { continue }
        if ($null -eq $bestRel) {
            $bestRel = $rel
            $bestUrl = $u
            continue
        }
        $cmp = Compare-SemVerTag ([string]$rel.tag_name) ([string]$bestRel.tag_name)
        if ($cmp -eq 0) {
            $cmp = [string]::CompareOrdinal([string]$rel.published_at, [string]$bestRel.published_at)
        }
        if ($cmp -gt 0) {
            $bestRel = $rel
            $bestUrl = $u
        }
    }
    return $bestUrl
}

$isAdmin = Test-IsAdmin
if ([string]::IsNullOrWhiteSpace($InstallDir)) {
    if ($isAdmin -or $AsService) {
        $InstallDir = 'C:\taskflow-control'
    } else {
        $baseLocal = if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) { $env:LOCALAPPDATA } else { $env:USERPROFILE }
        $InstallDir = Join-Path $baseLocal 'taskflow-control'
    }
}
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $env:USERPROFILE '.taskflow\control'
}

$resolvedInstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$resolvedDataDir = [System.IO.Path]::GetFullPath($DataDir)
$binDir = Join-Path $resolvedInstallDir 'bin'
$cfgDir = Join-Path $resolvedInstallDir 'config'
$targetExe = Join-Path $binDir 'taskflow-control.exe'
$cmdPath = Join-Path $resolvedInstallDir 'start-control.cmd'
$pidFile = Join-Path $resolvedDataDir 'control.pid'

if ($Uninstall) {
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
    Stop-TrackedProcess $pidFile $targetExe
    if (Test-Path $cmdPath) { Remove-Item -Path $cmdPath -Force -ErrorAction SilentlyContinue }
    if (Test-Path $targetExe) { Remove-Item -Path $targetExe -Force -ErrorAction SilentlyContinue }
    Write-Host "[uninstall] Uninstalled taskflow-control from $resolvedInstallDir."
    Write-Host "[uninstall] Preserved data directory: $resolvedDataDir"
    exit 0
}

$scriptPath = $MyInvocation.MyCommand.Path
if ([string]::IsNullOrWhiteSpace($BinaryPath) -and [string]::IsNullOrWhiteSpace($Version) -and -not [string]::IsNullOrWhiteSpace($scriptPath)) {
    $scriptDir = Split-Path -Parent $scriptPath
    $candidates = @(
        (Join-Path $scriptDir 'taskflow-control.exe'),
        (Join-Path $scriptDir '..\taskflow-control.exe'),
        (Join-Path $scriptDir '..\bin\taskflow-control.exe'),
        (Join-Path $scriptDir '..\..\target\release\taskflow-control.exe'),
        '.\taskflow-control.exe',
        '.\bin\taskflow-control.exe'
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) {
            $BinaryPath = (Resolve-Path $c).Path
            break
        }
    }
}

$tempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("tf-ctrl-install-" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Force -Path $tempDir | Out-Null
try {
    if ([string]::IsNullOrWhiteSpace($BinaryPath)) {
        Initialize-GitHubProxy
        if ($script:AutoDetectedProxy -and -not [string]::IsNullOrWhiteSpace($script:EffectiveProxy)) {
            Write-Host "[install] Auto-detected host system proxy for GitHub downloads: $($script:EffectiveProxy)"
        }
        $manifestUrl = ''
        if (-not [string]::IsNullOrWhiteSpace($Version)) {
            $cleanVer = $Version.TrimStart('v', 'V')
            foreach ($tag in @("v$cleanVer", $cleanVer, $Version)) {
                try {
                    $rel = Invoke-GitHubJson "https://api.github.com/repos/$GitHubRepo/releases/tags/$tag"
                    $manifestUrl = Get-ManifestAssetUrl $rel
                    if (-not [string]::IsNullOrWhiteSpace($manifestUrl)) { break }
                } catch {}
            }
            if ([string]::IsNullOrWhiteSpace($manifestUrl)) {
                throw "Release '$Version' with release-manifest.json not found in $GitHubRepo."
            }
        } else {
            if (-not $Prerelease) {
                try {
                    $rel = Invoke-GitHubJson "https://api.github.com/repos/$GitHubRepo/releases/latest"
                    $manifestUrl = Get-ManifestAssetUrl $rel
                } catch {}
                if ([string]::IsNullOrWhiteSpace($manifestUrl)) {
                    Write-Host '[install] No stable release found; checking latest non-draft prerelease...'
                }
            }
            if ([string]::IsNullOrWhiteSpace($manifestUrl)) {
                $rels = Invoke-GitHubJson "https://api.github.com/repos/$GitHubRepo/releases?per_page=30"
                $manifestUrl = Select-LatestManifestUrl $rels
            }
            if ([string]::IsNullOrWhiteSpace($manifestUrl)) {
                throw "No release with release-manifest.json found in $GitHubRepo."
            }
        }

        Write-Host "[install] Downloading release manifest: $manifestUrl"
        $manifestPath = Join-Path $tempDir 'release-manifest.json'
        Invoke-GitHubDownload $manifestUrl $manifestPath
        $manifest = (Get-Content -Path $manifestPath -Raw -Encoding UTF8) | ConvertFrom-Json

        $platNode = $manifest.artifacts.'windows-x86_64'
        if (-not $platNode -or -not $platNode.control) {
            throw 'Missing windows-x86_64 control artifact in release-manifest.json.'
        }
        $dlUrl = [string]$platNode.control.url
        $expectedSha = ([string]$platNode.control.sha256).Trim().ToLowerInvariant()
        if ([string]::IsNullOrWhiteSpace($dlUrl) -or [string]::IsNullOrWhiteSpace($expectedSha)) {
            throw 'Invalid windows-x86_64 control entry in release-manifest.json.'
        }

        Write-Host "[install] Downloading taskflow-control v$($manifest.version) from GitHub Releases..."
        $dlExe = Join-Path $tempDir 'taskflow-control.exe'
        Invoke-GitHubDownload $dlUrl $dlExe
        $actualSha = (Get-FileHash -Path $dlExe -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actualSha -ne $expectedSha) {
            throw "SHA256 mismatch for taskflow-control.exe (expected $expectedSha, got $actualSha)."
        }
        Write-Host "[install] Verified SHA256: $expectedSha"
        $BinaryPath = $dlExe
    } elseif (-not (Test-Path $BinaryPath)) {
        throw "Could not locate taskflow-control.exe at '$BinaryPath'."
    } else {
        $BinaryPath = (Resolve-Path $BinaryPath).Path
        Write-Host "[install] Using local binary: $BinaryPath"
    }

    if ($AsService -and -not $isAdmin) {
        throw 'Installing Windows Service requires an elevated Administrator PowerShell prompt. Please re-run as Administrator.'
    }

    $existingSvc = Get-Service -Name $ServiceName -ErrorAction SilentlyContinue
    if ($existingSvc -and $existingSvc.Status -ne 'Stopped') {
        if (-not $isAdmin) {
            throw "Existing Windows Service '$ServiceName' is running; stopping it requires an elevated Administrator PowerShell prompt."
        }
        Write-Host "[install] Stopping existing Windows Service '$ServiceName' before updating binary..."
        Stop-Service -Name $ServiceName -Force -ErrorAction SilentlyContinue
        try { $existingSvc.WaitForStatus('Stopped', [TimeSpan]::FromSeconds(15)) } catch {}
    }
    Stop-TrackedProcess $pidFile $targetExe

    $logDir = Join-Path $resolvedDataDir 'logs'
    $updateCacheDir = Join-Path $resolvedDataDir 'updates\cache'
    $updateBackupDir = Join-Path $resolvedDataDir 'updates\backup'
    $updateStateDir = Join-Path $resolvedDataDir 'updates\state'
    $gitReposDir = Join-Path $resolvedDataDir 'git-repos'
    New-Item -ItemType Directory -Force -Path $binDir, $cfgDir, $resolvedDataDir, $logDir, $gitReposDir, $updateCacheDir, $updateBackupDir, $updateStateDir | Out-Null

    if ($isAdmin -or $AsService) {
        try {
            $userSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
            & icacls.exe $resolvedDataDir /grant "*S-1-5-18:(OI)(CI)F" "*${userSid}:(OI)(CI)F" /T /C 2>$null | Out-Null
        } catch {}
    }

    if ([StringComparer]::OrdinalIgnoreCase.Compare([System.IO.Path]::GetFullPath($BinaryPath), $targetExe) -ne 0) {
        Copy-Item -Path $BinaryPath -Destination $targetExe -Force
    }

    $dbPath = Join-Path $resolvedDataDir 'taskflow.db'
    $dbUrlToml = Escape-TomlStr ("sqlite://$($dbPath.Replace('\', '/'))")
    $gitReposToml = Escape-TomlStr ($gitReposDir.Replace('\', '/'))
    $repoToml = Escape-TomlStr $GitHubRepo
    $cacheToml = Escape-TomlStr ($updateCacheDir.Replace('\', '/'))
    $backupToml = Escape-TomlStr ($updateBackupDir.Replace('\', '/'))
    $stateToml = Escape-TomlStr ($updateStateDir.Replace('\', '/'))

    $extraUpdateLines = ''
    if (-not [string]::IsNullOrWhiteSpace($ControlAdvertiseUrl)) {
        $advToml = Escape-TomlStr ($ControlAdvertiseUrl.TrimEnd('/'))
        $extraUpdateLines += "`r`ncontrol_advertise_url = `"$advToml`""
    }
    if (-not [string]::IsNullOrWhiteSpace($Proxy)) {
        $proxyToml = Escape-TomlStr $Proxy
        $extraUpdateLines += "`r`nupdate_http_proxy = `"$proxyToml`""
    }

    $tomlContent = @"
[application]
name = "taskflow-control"

[initiators.storage]
enabled = true

[initiators.storage.config]
database_url = "$dbUrlToml"
max_connections = 8

[initiators.builtin-git]
enabled = true

[initiators.builtin-git.config]
repos_dir = "$gitReposToml"
keep_recent_epochs = 2
default_token_ttl_secs = 3600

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

[modules.hosting-proxy]
enabled = true

[modules.control-http]
enabled = true

[modules.control-http.config]
listen_addr = "0.0.0.0:$ListenPort"
enable_ui = true

[modules.control-http.config.update]
enabled = true
github_repo = "$repoToml"
cache_dir = "$cacheToml"
backup_dir = "$backupToml"
state_dir = "$stateToml"$extraUpdateLines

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

    $cmdBody = "@echo off`r`ncd /d `"$resolvedInstallDir`"`r`n`"$targetExe`" --config `"$tomlPath`"`r`n"
    [System.IO.File]::WriteAllText($cmdPath, $cmdBody, $utf8NoBom)

    Write-Host "[install] Configured taskflow-control:"
    Write-Host "  Binary   : $targetExe"
    Write-Host "  Config   : $tomlPath"
    Write-Host "  Data dir : $resolvedDataDir"
    Write-Host "  Listen   : 0.0.0.0:$ListenPort"

    if ($AsService) {
        $binPath = "`"$targetExe`" --config `"$tomlPath`" --service --service-name `"$ServiceName`" --hosting-mode win-service"
        if ($existingSvc) {
            Write-Host "[install] Updating existing Windows Service '$ServiceName'..."
            & sc.exe config $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Control Plane" | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to update Windows Service '$ServiceName' (exit $LASTEXITCODE)."
            }
        } else {
            & sc.exe create $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Control Plane" | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to create Windows Service '$ServiceName' (exit $LASTEXITCODE)."
            }
        }
        & sc.exe failure $ServiceName reset= 86400 actions= restart/5000/restart/5000/restart/5000 | Out-Null
        Start-Service -Name $ServiceName
        Write-Host "[install] Windows Service '$ServiceName' configured and started."
    } elseif ($AutoStart) {
        $proc = Start-Process -FilePath $targetExe -ArgumentList @('--config', "`"$tomlPath`"") `
            -WorkingDirectory $resolvedInstallDir `
            -RedirectStandardOutput (Join-Path $logDir 'control.out.log') `
            -RedirectStandardError (Join-Path $logDir 'control.err.log') `
            -WindowStyle Hidden -PassThru
        if ($proc) {
            [System.IO.File]::WriteAllText($pidFile, [string]$proc.Id, $utf8NoBom)
        }
        Write-Host "[install] Started background process (PID $($proc.Id), logs: $logDir)."
    } else {
        Write-Host "[install] Run `"$cmdPath`" to start taskflow-control."
    }

    if ($AsService -or $AutoStart) {
        $healthy = $false
        for ($i = 0; $i -lt 30; $i++) {
            try {
                $body = Invoke-DirectGetText "http://127.0.0.1:$ListenPort/healthz" 2000
                $resp = $body | ConvertFrom-Json
                if ($resp.status -eq 'ok') {
                    $healthy = $true
                    break
                }
            } catch {}
            Start-Sleep -Milliseconds 500
        }
        if ($healthy) {
            Write-Host "[install] Control confirmed healthy at http://127.0.0.1:$ListenPort/healthz"
            Write-Host "[install] Web Console: http://127.0.0.1:$ListenPort/"
        } else {
            Write-Warning "taskflow-control did not answer /healthz yet; check logs in $logDir."
        }
    }
} finally {
    Remove-Item -Path $tempDir -Recurse -Force -ErrorAction SilentlyContinue
}
