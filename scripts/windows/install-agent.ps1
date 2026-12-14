param(
    [string]$ControlUrl = '',
    [string]$InstallDir = '',
    [string]$DataDir = '',
    [string]$BinaryPath = '',
    [string]$Version = '',
    [switch]$Prerelease,
    [string]$GitHubRepo = 'muidea/task-flow',
    [switch]$FromControl,
    [string]$Proxy = '',
    [string]$NodeId = '',
    [string]$NodeName = '',
    [int]$ListenPort = 8081,
    [string]$AdvertiseEndpoint = '',
    [string]$ConnectMode = '',
    [string]$ClusterToken = '',
    [string]$Zone = 'default',
    [int]$MaxSlots = 0,
    [switch]$AsService,
    [string]$ServiceName = 'TaskFlowAgent',
    [switch]$AutoStart,
    [switch]$Uninstall
)

$ErrorActionPreference = 'Stop'
$listenPortExplicit = $PSBoundParameters.ContainsKey('ListenPort')
$clusterTokenExplicit = $PSBoundParameters.ContainsKey('ClusterToken')
$nodeNameExplicit = $PSBoundParameters.ContainsKey('NodeName')
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

function Test-PortFree([int]$Port, [string]$ProbeHost) {
    $hosts = @('127.0.0.1')
    if (-not [string]::IsNullOrWhiteSpace($ProbeHost) -and $ProbeHost -notin @('127.0.0.1', 'localhost', '::1')) {
        $hosts += $ProbeHost
    }
    foreach ($h in $hosts) {
        $client = [System.Net.Sockets.TcpClient]::new()
        try {
            $ar = $client.BeginConnect($h, $Port, $null, $null)
            if ($ar.AsyncWaitHandle.WaitOne(200, $false)) {
                $client.EndConnect($ar)
                return $false
            }
        } catch {
        } finally {
            try { $client.Close() } catch {}
        }
    }
    $listener = $null
    try {
        $listener = [System.Net.Sockets.TcpListener]::new([System.Net.IPAddress]::Any, $Port)
        $listener.Start()
        $listener.Stop()
        return $true
    } catch {
        return $false
    } finally {
        if ($listener) {
            try { $listener.Stop() } catch {}
        }
    }
}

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

function Get-UniqueNodeId([string]$RawHost, [string]$AdvertiseEp) {
    $baseId = Normalize-NodeId $RawHost
    if ($baseId.Length -gt 18) {
        $baseId = $baseId.Substring(0, 18).TrimEnd('-')
    }
    if ([string]::IsNullOrWhiteSpace($baseId)) { $baseId = 'node-01' }

    $machineGuid = ''
    try {
        $reg = Get-ItemProperty -Path 'HKLM:\SOFTWARE\Microsoft\Cryptography' -Name 'MachineGuid' -ErrorAction SilentlyContinue
        if ($reg -and $reg.MachineGuid) {
            $machineGuid = [string]$reg.MachineGuid
        }
    } catch {}

    $fp = "windows|$machineGuid|$AdvertiseEp"
    $bytes = [System.Text.Encoding]::UTF8.GetBytes($fp)
    $sha = [System.Security.Cryptography.SHA256]::Create()
    try {
        $hashBytes = $sha.ComputeHash($bytes)
        $hex = ([BitConverter]::ToString($hashBytes) -replace '-', '').ToLowerInvariant()
        return "$baseId-$($hex.Substring(0, 6))"
    } finally {
        $sha.Dispose()
    }
}

function Escape-TomlStr([string]$Value) {
    if ($null -eq $Value) { return '' }
    return $Value.Replace('\', '\\').Replace('"', '\"')
}

function Read-TomlStringValue([string]$Path, [string]$Key) {
    if (-not (Test-Path $Path)) { return '' }
    $pattern = '^\s*' + [Regex]::Escape($Key) + '\s*=\s*(?:"((?:\\.|[^"\\])*)"|''([^'']*)'')'
    foreach ($line in @(Get-Content -Path $Path -ErrorAction SilentlyContinue)) {
        $trimLeft = $line.TrimStart()
        if ([string]::IsNullOrWhiteSpace($trimLeft) -or $trimLeft.StartsWith('#')) { continue }
        $m = [Regex]::Match($line, $pattern)
        if ($m.Success) {
            if ($m.Groups[1].Success) {
                return [Regex]::Replace($m.Groups[1].Value, '\\(.)', '$1')
            }
            if ($m.Groups[2].Success) {
                return $m.Groups[2].Value
            }
        }
    }
    return ''
}

function Stop-TrackedProcess([string]$PidFile, [string[]]$ExePaths) {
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
                            Write-Host "[install] Stopping running binary process '$($p.ProcessName)' (PID $($p.Id))..."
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

function Test-LocalOrPrivateUrl([string]$Url) {
    if ([string]::IsNullOrWhiteSpace($Url)) { return $true }
    try {
        $u = [Uri]$Url
        $h = $u.Host.Trim('[', ']').ToLowerInvariant()
        if ([string]::IsNullOrWhiteSpace($h)) { return $true }
        if ($h -eq 'localhost' -or $h -eq '::1' -or $h.EndsWith('.local') -or $h.EndsWith('.localhost')) {
            return $true
        }
        $ip = $null
        if ([System.Net.IPAddress]::TryParse($h, [ref]$ip)) {
            if ([System.Net.IPAddress]::IsLoopback($ip)) { return $true }
            $bytes = $ip.GetAddressBytes()
            if ($bytes.Length -eq 4) {
                if ($bytes[0] -eq 10) { return $true }
                if ($bytes[0] -eq 127) { return $true }
                if ($bytes[0] -eq 169 -and $bytes[1] -eq 254) { return $true }
                if ($bytes[0] -eq 192 -and $bytes[1] -eq 168) { return $true }
                if ($bytes[0] -eq 172 -and $bytes[1] -ge 16 -and $bytes[1] -le 31) { return $true }
            } elseif ($bytes.Length -eq 16) {
                if (($bytes[0] -band 0xFE) -eq 0xFC) { return $true }
                if ($bytes[0] -eq 0xFE -and ($bytes[1] -band 0xC0) -eq 0x80) { return $true }
            }
        }
    } catch {}
    return $false
}

function Resolve-EffectiveProxyForUrl([string]$TargetUrl) {
    if (Test-LocalOrPrivateUrl $TargetUrl) { return '' }
    if (-not [string]::IsNullOrWhiteSpace($Proxy)) {
        return (Normalize-HttpProxy $Proxy)
    }
    return (Get-HostSystemProxy $TargetUrl)
}

function Get-ControlRequestProxy([string]$TargetUrl) {
    $resolved = Resolve-EffectiveProxyForUrl $TargetUrl
    if ([string]::IsNullOrWhiteSpace($resolved)) { return $null }
    return (New-Object System.Net.WebProxy($resolved))
}

function Invoke-DirectGetText([string]$Uri, [int]$TimeoutMs = 3000) {
    $req = [System.Net.HttpWebRequest]::Create($Uri)
    $req.Method = 'GET'
    $req.Timeout = $TimeoutMs
    $req.Proxy = (Get-ControlRequestProxy $Uri)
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

function Invoke-DirectDownloadWithSha([string]$Uri, [string]$OutFile, [int]$TimeoutMs = 60000) {
    $req = [System.Net.HttpWebRequest]::Create($Uri)
    $req.Method = 'GET'
    $req.Timeout = $TimeoutMs
    $req.ReadWriteTimeout = $TimeoutMs
    $req.Proxy = (Get-ControlRequestProxy $Uri)
    $resp = $req.GetResponse()
    try {
        $sha = ''
        foreach ($key in $resp.Headers.AllKeys) {
            if ($key -and $key.Equals('X-TaskFlow-Sha256', [StringComparison]::OrdinalIgnoreCase)) {
                $sha = [string]$resp.Headers[$key]
                break
            }
        }
        $inStream = $resp.GetResponseStream()
        try {
            $outStream = [System.IO.File]::Open($OutFile, [System.IO.FileMode]::Create, [System.IO.FileAccess]::Write)
            try {
                $inStream.CopyTo($outStream)
            } finally {
                $outStream.Dispose()
            }
        } finally {
            $inStream.Dispose()
        }
        return $sha.Trim().ToLowerInvariant()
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
            if (-not $h.Contains('.') -or (Test-LocalOrPrivateUrl ("http://$h/"))) { return $true }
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
        $InstallDir = 'C:\taskflow-agent'
    } else {
        $baseLocal = if (-not [string]::IsNullOrWhiteSpace($env:LOCALAPPDATA)) { $env:LOCALAPPDATA } else { $env:USERPROFILE }
        $InstallDir = Join-Path $baseLocal 'taskflow-agent'
    }
}
if ([string]::IsNullOrWhiteSpace($DataDir)) {
    $DataDir = Join-Path $env:USERPROFILE '.taskflow\agent'
}

$rawHost = $env:COMPUTERNAME
if ([string]::IsNullOrWhiteSpace($rawHost)) { $rawHost = [System.Net.Dns]::GetHostName() }

$resolvedInstallDir = [System.IO.Path]::GetFullPath($InstallDir)
$resolvedDataDir = [System.IO.Path]::GetFullPath($DataDir)
$binDir = Join-Path $resolvedInstallDir 'bin'
$cfgDir = Join-Path $resolvedInstallDir 'config'
$tomlPath = Join-Path $cfgDir 'agent.toml'
$targetExe = Join-Path $binDir 'taskflow-agent.exe'
$legacyExe = Join-Path $resolvedInstallDir 'taskflow-agent.exe'
$cmdPath = Join-Path $resolvedInstallDir 'start-agent.cmd'
$pidFile = Join-Path $resolvedDataDir 'agent.pid'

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
    Stop-TrackedProcess $pidFile @($targetExe, $legacyExe)
    if ([string]::IsNullOrWhiteSpace($NodeId) -and (Test-Path $tomlPath)) {
        $NodeId = Read-TomlStringValue $tomlPath 'node_id'
    }
    if (-not [string]::IsNullOrWhiteSpace($NodeId)) {
        $taskName = "TaskFlowAgent-$(Normalize-NodeId $NodeId)"
        try { & schtasks.exe /Delete /F /TN $taskName 2>$null | Out-Null } catch {}
    }
    if (Test-Path $cmdPath) { Remove-Item -Path $cmdPath -Force -ErrorAction SilentlyContinue }
    if (Test-Path $targetExe) { Remove-Item -Path $targetExe -Force -ErrorAction SilentlyContinue }
    if (Test-Path $legacyExe) { Remove-Item -Path $legacyExe -Force -ErrorAction SilentlyContinue }
    Write-Host "[uninstall] Uninstalled taskflow-agent from $resolvedInstallDir."
    Write-Host "[uninstall] Preserved data directory: $resolvedDataDir"
    exit 0
}

if ([string]::IsNullOrWhiteSpace($ControlUrl)) {
    throw 'Parameter -ControlUrl is required (e.g. -ControlUrl "http://192.168.10.10:8080").'
}
$ControlUrl = $ControlUrl.TrimEnd('/')

$resolvedConnectMode = $ConnectMode.Trim().ToLowerInvariant()
if (-not [string]::IsNullOrWhiteSpace($resolvedConnectMode)) {
    if ($resolvedConnectMode -notin @('tunnel-only', 'auto', 'direct')) {
        throw "Invalid -ConnectMode '$resolvedConnectMode' (expected tunnel-only, auto, or direct)."
    }
} elseif (Test-Path $tomlPath) {
    $existingMode = (Read-TomlStringValue $tomlPath 'connect_mode').Trim().ToLowerInvariant()
    if (-not [string]::IsNullOrWhiteSpace($existingMode)) {
        if ($existingMode -notin @('tunnel-only', 'auto', 'direct')) {
            throw "Invalid existing connect_mode '$existingMode' in '$tomlPath' (expected tunnel-only, auto, or direct)."
        }
        $resolvedConnectMode = $existingMode
    } else {
        $resolvedConnectMode = 'auto'
    }
} else {
    $resolvedConnectMode = 'tunnel-only'
}

$gitCmd = Get-Command git -ErrorAction SilentlyContinue
if (-not $gitCmd) {
    throw 'Git for Windows is required on PATH before installing taskflow-agent.'
}
Write-Host "[install] Git detected: $(& git --version)"

$scriptPath = $MyInvocation.MyCommand.Path
if ([string]::IsNullOrWhiteSpace($BinaryPath) -and [string]::IsNullOrWhiteSpace($Version) -and -not $FromControl -and -not [string]::IsNullOrWhiteSpace($scriptPath)) {
    $scriptDir = Split-Path -Parent $scriptPath
    $candidates = @(
        (Join-Path $scriptDir 'taskflow-agent.exe'),
        (Join-Path $scriptDir '..\taskflow-agent.exe'),
        (Join-Path $scriptDir '..\bin\taskflow-agent.exe'),
        (Join-Path $scriptDir '..\..\target\release\taskflow-agent.exe'),
        '.\taskflow-agent.exe',
        '.\bin\taskflow-agent.exe'
    )
    foreach ($c in $candidates) {
        if (Test-Path $c) {
            $BinaryPath = (Resolve-Path $c).Path
            break
        }
    }
}

$tempDir = Join-Path ([System.IO.Path]::GetTempPath()) ("tf-agent-install-" + [Guid]::NewGuid().ToString('N').Substring(0, 8))
New-Item -ItemType Directory -Force -Path $tempDir | Out-Null
try {
    if ([string]::IsNullOrWhiteSpace($BinaryPath)) {
        $verSeg = if ([string]::IsNullOrWhiteSpace($Version)) { 'current' } else { $Version.TrimStart('v', 'V') }
        $ctrlPkgUrl = "$ControlUrl/internal/v1/updates/packages/$verSeg/windows-x86_64/agent"
        $ctrlExe = Join-Path $tempDir 'taskflow-agent-ctrl.exe'
        $ctrlOk = $false
        try {
            if ([string]::IsNullOrWhiteSpace($Proxy) -and -not (Test-LocalOrPrivateUrl $ctrlPkgUrl)) {
                $ctrlAutoProxy = Resolve-EffectiveProxyForUrl $ctrlPkgUrl
                if (-not [string]::IsNullOrWhiteSpace($ctrlAutoProxy)) {
                    Write-Host "[install] Auto-detected host system proxy for external Control: $ctrlAutoProxy"
                }
            }
            Write-Host "[install] Fetching taskflow-agent from Control: $ctrlPkgUrl"
            $hdrSha = Invoke-DirectDownloadWithSha $ctrlPkgUrl $ctrlExe 300000
            if ([string]::IsNullOrWhiteSpace($hdrSha)) {
                throw 'Control package response missing X-TaskFlow-Sha256 header.'
            }
            $actualSha = (Get-FileHash -Path $ctrlExe -Algorithm SHA256).Hash.ToLowerInvariant()
            if ($actualSha -ne $hdrSha) {
                throw "SHA256 mismatch for Control package (expected $hdrSha, got $actualSha)."
            }
            Write-Host "[install] Verified Control package SHA256: $hdrSha"
            $BinaryPath = $ctrlExe
            $ctrlOk = $true
        } catch {
            if ($FromControl) {
                throw "Failed to fetch taskflow-agent from Control ($ctrlPkgUrl): $($_.Exception.Message)"
            }
            Write-Host "[install] Control package unavailable ($($_.Exception.Message)); falling back to GitHub Releases..."
        }

        if (-not $ctrlOk) {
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
            if (-not $platNode -or -not $platNode.agent) {
                throw 'Missing windows-x86_64 agent artifact in release-manifest.json.'
            }
            $dlUrl = [string]$platNode.agent.url
            $expectedSha = ([string]$platNode.agent.sha256).Trim().ToLowerInvariant()
            if ([string]::IsNullOrWhiteSpace($dlUrl) -or [string]::IsNullOrWhiteSpace($expectedSha)) {
                throw 'Invalid windows-x86_64 agent entry in release-manifest.json.'
            }

            Write-Host "[install] Downloading taskflow-agent v$($manifest.version) from GitHub Releases..."
            $dlExe = Join-Path $tempDir 'taskflow-agent.exe'
            Invoke-GitHubDownload $dlUrl $dlExe
            $actualSha = (Get-FileHash -Path $dlExe -Algorithm SHA256).Hash.ToLowerInvariant()
            if ($actualSha -ne $expectedSha) {
                throw "SHA256 mismatch for taskflow-agent.exe (expected $expectedSha, got $actualSha)."
            }
            Write-Host "[install] Verified SHA256: $expectedSha"
            $BinaryPath = $dlExe
        }
    } elseif (-not (Test-Path $BinaryPath)) {
        throw "Cannot locate taskflow-agent.exe at '$BinaryPath'."
    } else {
        $BinaryPath = (Resolve-Path $BinaryPath).Path
        Write-Host "[install] Using local binary: $BinaryPath"
    }

    if ($MaxSlots -le 0) {
        $MaxSlots = [Math]::Min(64, [Math]::Max(1, [Environment]::ProcessorCount))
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
    Stop-TrackedProcess $pidFile @($targetExe, $legacyExe)

    if (-not $clusterTokenExplicit -and [string]::IsNullOrWhiteSpace($ClusterToken) -and (Test-Path $tomlPath)) {
        $existingToken = (Read-TomlStringValue $tomlPath 'cluster_token').Trim()
        if (-not [string]::IsNullOrWhiteSpace($existingToken)) {
            $ClusterToken = $existingToken
        }
    }

    if (-not $nodeNameExplicit -and [string]::IsNullOrWhiteSpace($NodeName) -and (Test-Path $tomlPath)) {
        $existingNodeName = (Read-TomlStringValue $tomlPath 'node_name').Trim()
        if (-not [string]::IsNullOrWhiteSpace($existingNodeName)) {
            $NodeName = $existingNodeName
        }
    }
    if ([string]::IsNullOrWhiteSpace($NodeName)) { $NodeName = $rawHost }

    $existingNodes = @()
    if ($resolvedConnectMode -ne 'tunnel-only' -or ([string]::IsNullOrWhiteSpace($NodeId) -and (Test-Path $tomlPath))) {
        try {
            $nodesRaw = Invoke-DirectGetText "$ControlUrl/api/v1/nodes" 3000
            if (-not [string]::IsNullOrWhiteSpace($nodesRaw)) {
                $parsed = $nodesRaw | ConvertFrom-Json
                if ($parsed) { $existingNodes = @($parsed) }
            }
        } catch {}
    }

    $existingNodeId = ''
    if ([string]::IsNullOrWhiteSpace($NodeId) -and (Test-Path $tomlPath)) {
        $existingNodeId = (Read-TomlStringValue $tomlPath 'node_id').Trim()
        if (-not [string]::IsNullOrWhiteSpace($existingNodeId)) {
            foreach ($n in $existingNodes) {
                if ($n.node_id -eq $existingNodeId -and $n.host_info -and $n.host_info.os_family) {
                    $osFam = ([string]$n.host_info.os_family).Trim().ToLowerInvariant()
                    if (-not [string]::IsNullOrWhiteSpace($osFam) -and $osFam -ne 'windows') {
                        Write-Host "[install] Existing node_id '$existingNodeId' is registered by a '$osFam' node on Control; generating a distinct Windows node_id."
                        $existingNodeId = ''
                        break
                    }
                }
            }
        }
    }

    $selfNodeId = if (-not [string]::IsNullOrWhiteSpace($NodeId)) { Normalize-NodeId $NodeId } else { $existingNodeId }

    $listenAddr = '127.0.0.1:0'
    if ($resolvedConnectMode -eq 'tunnel-only') {
        if ([string]::IsNullOrWhiteSpace($NodeId)) {
            if (-not [string]::IsNullOrWhiteSpace($existingNodeId)) {
                $NodeId = $existingNodeId
            } else {
                $NodeId = Get-UniqueNodeId $rawHost 'tunnel'
            }
        } else {
            $NodeId = Normalize-NodeId $NodeId
        }
        if ([string]::IsNullOrWhiteSpace($AdvertiseEndpoint)) {
            $AdvertiseEndpoint = "tunnel://$NodeId"
        } else {
            $AdvertiseEndpoint = $AdvertiseEndpoint.TrimEnd('/')
        }
    } else {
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

        if (-not $listenPortExplicit -and (Test-Path $tomlPath)) {
            $pm = Get-Content -Path $tomlPath -ErrorAction SilentlyContinue | Select-String -Pattern '^\s*listen_addr\s*=\s*"[^"]*:([0-9]+)"' | Select-Object -First 1
            if ($pm -and $pm.Matches.Count -gt 0) {
                $parsedPort = 0
                if ([int]::TryParse($pm.Matches[0].Groups[1].Value, [ref]$parsedPort) -and $parsedPort -gt 0) {
                    $ListenPort = $parsedPort
                }
            }
        }

        $testPortConflicts = {
            param([int]$CandPort)
            if (-not (Test-PortFree $CandPort $outboundIp)) { return $true }
            if ([string]::IsNullOrWhiteSpace($AdvertiseEndpoint)) {
                $candEp = "http://${outboundIp}:${CandPort}"
                foreach ($n in $existingNodes) {
                    $nEp = ([string]$n.endpoint).TrimEnd('/')
                    if ($nEp -eq $candEp -and ([string]::IsNullOrWhiteSpace($selfNodeId) -or $n.node_id -ne $selfNodeId)) {
                        return $true
                    }
                }
            }
            return $false
        }

        if (& $testPortConflicts $ListenPort) {
            if (-not $listenPortExplicit -or $ListenPort -eq 8081) {
                if ($listenPortExplicit -and $ListenPort -eq 8081) {
                    Write-Host "[install] WARNING: Explicit port 8081 conflicts with another service/node; auto-selecting an available port."
                }
                $foundPort = $false
                foreach ($candPort in 8081..8099) {
                    if (-not (& $testPortConflicts $candPort)) {
                        Write-Host "[install] Port $ListenPort conflicts locally or on Control; selected available port $candPort."
                        $ListenPort = $candPort
                        $foundPort = $true
                        break
                    }
                }
                if (-not $foundPort) {
                    Write-Host "[install] WARNING: No free non-conflicting port found in 8081..8099; continuing with port $ListenPort."
                }
            }
        }

        $listenAddr = "0.0.0.0:$ListenPort"
        if ([string]::IsNullOrWhiteSpace($AdvertiseEndpoint)) {
            $AdvertiseEndpoint = "http://${outboundIp}:${ListenPort}"
        } else {
            $AdvertiseEndpoint = $AdvertiseEndpoint.TrimEnd('/')
        }

        if ([string]::IsNullOrWhiteSpace($NodeId)) {
            if (-not [string]::IsNullOrWhiteSpace($existingNodeId)) {
                $NodeId = $existingNodeId
            } else {
                $NodeId = Get-UniqueNodeId $rawHost $AdvertiseEndpoint
            }
        } else {
            $NodeId = Normalize-NodeId $NodeId
        }
    }

    $wsDir = Join-Path $resolvedDataDir "workspaces\$NodeId"
    $logDir = Join-Path $resolvedDataDir 'logs'
    $updateStateDir = Join-Path $resolvedDataDir 'updates\state'
    New-Item -ItemType Directory -Force -Path $binDir, $cfgDir, $resolvedDataDir, $wsDir, $logDir, $updateStateDir | Out-Null

    if ($isAdmin -or $AsService) {
        try {
            $userSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
            & icacls.exe $resolvedDataDir /grant "*S-1-5-18:(OI)(CI)F" "*${userSid}:(OI)(CI)F" /T /C 2>$null | Out-Null
        } catch {}
    }

    if ([StringComparer]::OrdinalIgnoreCase.Compare([System.IO.Path]::GetFullPath($BinaryPath), $targetExe) -ne 0) {
        Copy-Item -Path $BinaryPath -Destination $targetExe -Force
    }

    $wsDirToml = Escape-TomlStr ($wsDir.Replace('\', '/'))
    $updateStateToml = Escape-TomlStr ($updateStateDir.Replace('\', '/'))
    $nodeIdToml = Escape-TomlStr $NodeId
    $nodeNameToml = Escape-TomlStr $NodeName
    $ctrlToml = Escape-TomlStr $ControlUrl
    $advToml = Escape-TomlStr $AdvertiseEndpoint
    $zoneToml = Escape-TomlStr $Zone
    $listenAddrToml = Escape-TomlStr $listenAddr
    $connectModeToml = Escape-TomlStr $resolvedConnectMode
    $clusterTokenLine = ''
    if (-not [string]::IsNullOrWhiteSpace($ClusterToken)) {
        $clusterTokenToml = Escape-TomlStr $ClusterToken
        $clusterTokenLine = "`ncluster_token = `"$clusterTokenToml`""
    }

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
safepoint_interval_secs = 10$clusterTokenLine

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
workspace_root = "$wsDirToml"$clusterTokenLine

[modules.agent-rpc]
enabled = true

[modules.agent-rpc.config]
listen_addr = "$listenAddrToml"
connect_mode = "$connectModeToml"
control_url = "$ctrlToml"
node_id = "$nodeIdToml"
update_state_dir = "$updateStateToml"$clusterTokenLine

[messaging]
default_queue_capacity = 128
per_shard_capacity = 64
publish_when_full = "reject"

[shutdown]
grace_period_secs = 30
"@

    $utf8NoBom = New-Object System.Text.UTF8Encoding($false)
    [System.IO.File]::WriteAllText($tomlPath, $tomlContent, $utf8NoBom)
    try {
        $userSid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
        if ($isAdmin -or $AsService) {
            & icacls.exe $tomlPath /inheritance:r /grant "*S-1-5-18:F" "*S-1-5-32-544:F" "*${userSid}:F" /C 2>$null | Out-Null
        } else {
            & icacls.exe $tomlPath /inheritance:r /grant "*${userSid}:F" /C 2>$null | Out-Null
        }
    } catch {}

    $cmdBody = "@echo off`r`ncd /d `"$resolvedInstallDir`"`r`n`"$targetExe`" --config `"$tomlPath`"`r`n"
    [System.IO.File]::WriteAllText($cmdPath, $cmdBody, $utf8NoBom)

    Write-Host "[install] Configured node '$NodeId':"
    Write-Host "  Binary     : $targetExe"
    Write-Host "  Config     : $tomlPath"
    Write-Host "  Data dir   : $resolvedDataDir"
    Write-Host "  Workspaces : $wsDir"
    Write-Host "  Control    : $ControlUrl"
    Write-Host "  Advertise  : $AdvertiseEndpoint"

    if ($AsService) {
        $binPath = "`"$targetExe`" --config `"$tomlPath`" --service --service-name `"$ServiceName`" --hosting-mode win-service"
        if ($existingSvc) {
            Write-Host "[install] Updating existing Windows Service '$ServiceName'..."
            & sc.exe config $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Worker Agent ($NodeId)" | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to update Windows Service '$ServiceName' (exit $LASTEXITCODE)."
            }
        } else {
            & sc.exe create $ServiceName binPath= $binPath start= auto DisplayName= "TaskFlow Worker Agent ($NodeId)" | Out-Null
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to create Windows Service '$ServiceName' (exit $LASTEXITCODE)."
            }
        }
        & sc.exe failure $ServiceName reset= 86400 actions= restart/5000/restart/5000/restart/5000 | Out-Null
        Start-Service -Name $ServiceName
        Write-Host "[install] Windows Service '$ServiceName' configured and started."
    } elseif ($AutoStart) {
        $taskName = "TaskFlowAgent-$NodeId"
        try {
            & schtasks.exe /Create /F /SC ONLOGON /TN $taskName /TR "`"$cmdPath`"" | Out-Null
            if ($LASTEXITCODE -eq 0) {
                Write-Host "[install] Registered scheduled logon task '$taskName'."
            }
        } catch {
            Write-Warning "Could not register scheduled task ($($_.Exception.Message)); continuing with background process start."
        }

        $proc = Start-Process -FilePath $targetExe -ArgumentList @('--config', "`"$tomlPath`"") `
            -WorkingDirectory $resolvedInstallDir `
            -RedirectStandardOutput (Join-Path $logDir 'agent.out.log') `
            -RedirectStandardError (Join-Path $logDir 'agent.err.log') `
            -WindowStyle Hidden -PassThru
        if ($proc) {
            [System.IO.File]::WriteAllText($pidFile, [string]$proc.Id, $utf8NoBom)
        }
        Write-Host "[install] Started background process (PID $($proc.Id), logs: $logDir)."
    } else {
        Write-Host "[install] Run `"$cmdPath`" to start and auto-register."
    }

    if ($AsService -or $AutoStart) {
        $confirmed = $false
        $heartbeatSeen = $false
        for ($i = 0; $i -lt 30; $i++) {
            try {
                $body = Invoke-DirectGetText "$ControlUrl/api/v1/nodes" 2000
                $nodes = $body | ConvertFrom-Json
                foreach ($n in @($nodes)) {
                    if ($n.node_id -eq $NodeId -and $n.admin_status -eq 'ONLINE' -and $n.health_status -eq 'HEALTHY') {
                        $heartbeatSeen = $true
                        if ($resolvedConnectMode -ne 'tunnel-only') {
                            $confirmed = $true
                            break
                        }
                        $connModeStr = ([string]$n.connection_mode).ToUpperInvariant()
                        if ($n.tunnel_connected -eq $true -or $connModeStr -eq 'TUNNEL') {
                            $confirmed = $true
                            break
                        }
                    }
                }
                if ($confirmed) { break }
            } catch {}
            Start-Sleep -Milliseconds 500
        }
        if ($confirmed) {
            if ($resolvedConnectMode -eq 'tunnel-only') {
                Write-Host "[install] Node '$NodeId' confirmed ONLINE/HEALTHY with reverse tunnel connected on $ControlUrl."
            } else {
                Write-Host "[install] Node '$NodeId' confirmed ONLINE/HEALTHY on $ControlUrl."
            }
        } elseif ($heartbeatSeen -and $resolvedConnectMode -eq 'tunnel-only') {
            Write-Warning "Node '$NodeId' registered ONLINE/HEALTHY via heartbeat, but reverse tunnel is not yet connected to $ControlUrl (check WebSocket path, proxy, or ClusterToken in $logDir)."
        } else {
            Write-Warning "Node '$NodeId' did not yet confirm on $ControlUrl/api/v1/nodes; check logs in $logDir."
        }
    }
} finally {
    Remove-Item -Path $tempDir -Recurse -Force -ErrorAction SilentlyContinue
}
