use std::{
    path::Path,
    time::{Duration, Instant},
};
use taskflow_proto::{DiskPartitionInfo, HostInfo};
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct HostMetrics {
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
    pub disks: Vec<DiskPartitionInfo>,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct CpuSample {
    pub total: u64,
    pub idle: u64,
}

/// Collects and caches static host configuration while deriving uptime cheaply on cache hits.
#[derive(Debug, Default)]
pub struct HostInfoCollector {
    cached: Option<(HostInfo, u64, Instant)>,
}

impl HostInfoCollector {
    const STATIC_TTL: Duration = Duration::from_secs(60);

    pub fn new() -> Self {
        Self { cached: None }
    }

    pub async fn collect(&mut self) -> HostInfo {
        let should_refresh = match &self.cached {
            None => true,
            Some((_, _, fetched_at)) => fetched_at.elapsed() >= Self::STATIC_TTL,
        };

        if should_refresh {
            let info = collect_host_info_once().await;
            let base_uptime = info.boot_uptime_secs;
            self.cached = Some((info.clone(), base_uptime, Instant::now()));
            return info;
        }

        if let Some((ref mut info, base_uptime, fetched_at)) = self.cached {
            info.boot_uptime_secs = base_uptime.saturating_add(fetched_at.elapsed().as_secs());
            return info.clone();
        }

        collect_host_info_once().await
    }
}

pub async fn collect_host_info_once() -> HostInfo {
    let mut info = HostInfo {
        hostname: read_hostname().await,
        os_family: std::env::consts::OS.to_string(),
        arch: std::env::consts::ARCH.to_string(),
        cpu_cores: std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(1),
        git_version: read_git_version().await.unwrap_or_default(),
        agent_version: env!("CARGO_PKG_VERSION").to_string(),
        hosting_mode: taskflow_updater::detect_hosting_mode(None, false)
            .as_str()
            .to_string(),
        supports_idle_inplace_upgrade: true,
        supports_upgrade_prestage: true,
        ..Default::default()
    };

    populate_platform_host_info(&mut info).await;

    if info.os_name.trim().is_empty() {
        info.os_name = info.os_family.clone();
    }
    if info.cpu_cores == 0 {
        info.cpu_cores = 1;
    }
    info
}

async fn read_hostname() -> String {
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    #[cfg(target_os = "linux")]
    if let Ok(content) = tokio::fs::read_to_string("/etc/hostname").await {
        let trimmed = content.trim();
        if !trimmed.is_empty() {
            return trimmed.to_string();
        }
    }
    if let Ok(out) = Command::new("hostname").output().await {
        if out.status.success() {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !s.is_empty() {
                return s;
            }
        }
    }
    "unknown-host".to_string()
}

async fn read_git_version() -> Option<String> {
    let mut cmd = if let Some(snap) = crate::host_env::global_host_env().cached_snapshot_sync() {
        let git_bin = snap
            .resolve_executable("git", None)
            .map(|p| p.to_string_lossy().to_string())
            .unwrap_or_else(|| "git".to_string());
        let mut c = Command::new(git_bin);
        if !snap.path.trim().is_empty() {
            c.env("PATH", &snap.path);
        }
        c
    } else {
        Command::new("git")
    };
    let out = cmd.arg("--version").output().await.ok()?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout).trim().to_string();
    let stripped = raw
        .strip_prefix("git version ")
        .unwrap_or(&raw)
        .trim()
        .to_string();
    if stripped.is_empty() {
        None
    } else {
        Some(stripped)
    }
}

#[cfg(target_os = "linux")]
async fn populate_platform_host_info(info: &mut HostInfo) {
    if let Ok(os_release) = tokio::fs::read_to_string("/etc/os-release").await {
        let mut pretty_name = None;
        let mut name = None;
        let mut version_id = None;
        for line in os_release.lines() {
            let line = line.trim();
            if let Some(v) = line.strip_prefix("PRETTY_NAME=") {
                pretty_name = Some(v.trim_matches('"').to_string());
            } else if let Some(v) = line.strip_prefix("NAME=") {
                name = Some(v.trim_matches('"').to_string());
            } else if let Some(v) = line.strip_prefix("VERSION_ID=") {
                version_id = Some(v.trim_matches('"').to_string());
            }
        }
        info.os_name = pretty_name.or(name).unwrap_or_else(|| "Linux".to_string());
        if let Some(distro) = crate::bootstrap::detect_wsl_distro()
            && !info.os_name.to_ascii_lowercase().contains("wsl")
        {
            if !distro.eq_ignore_ascii_case("wsl") {
                info.os_name = format!("{} (WSL {distro})", info.os_name);
            } else {
                info.os_name = format!("{} (WSL)", info.os_name);
            }
        }
        if let Some(vid) = version_id {
            info.os_version = vid;
        }
    }

    if let Ok(kernel) = tokio::fs::read_to_string("/proc/sys/kernel/osrelease").await {
        let k = kernel.trim();
        if !k.is_empty() {
            if info.os_version.is_empty() {
                info.os_version = k.to_string();
            } else {
                info.os_version = format!("{} ({})", info.os_version, k);
            }
        }
    }

    if let Ok(cpuinfo) = tokio::fs::read_to_string("/proc/cpuinfo").await {
        for line in cpuinfo.lines() {
            if let Some((k, v)) = line.split_once(':') {
                let key = k.trim();
                if matches!(key, "model name" | "Model" | "Hardware") {
                    let val = v.trim();
                    if !val.is_empty() {
                        info.cpu_model = val.to_string();
                        break;
                    }
                }
            }
        }
    }

    if let Ok(meminfo) = tokio::fs::read_to_string("/proc/meminfo").await {
        for line in meminfo.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                if let Some(kb) = rest
                    .split_whitespace()
                    .next()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    info.mem_total_mb = kb / 1024;
                    break;
                }
            }
        }
    }

    if let Ok(out) = Command::new("hostname").arg("-I").output().await {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            for tok in text.split_whitespace() {
                if let Ok(ip) = tok.parse::<std::net::Ipv4Addr>() {
                    if !ip.is_loopback() && !ip.is_link_local() {
                        let s = ip.to_string();
                        if !info.ip_addresses.contains(&s) {
                            info.ip_addresses.push(s);
                        }
                    }
                }
            }
        }
    }

    if let Some(uptime) = read_boot_uptime_secs().await {
        info.boot_uptime_secs = uptime;
    }
}

#[cfg(target_os = "windows")]
async fn populate_platform_host_info(info: &mut HostInfo) {
    let ps = concat!(
        "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false);",
        "$os = Get-CimInstance Win32_OperatingSystem;",
        "$cpus = @(Get-CimInstance Win32_Processor);",
        "$cpuFirst = $cpus | Select-Object -First 1;",
        "$totalCores = ($cpus | Where-Object { $_.NumberOfLogicalProcessors -ne $null } | Measure-Object -Property NumberOfLogicalProcessors -Sum).Sum;",
        "$ips = @(Get-NetIPAddress -AddressFamily IPv4 -ErrorAction SilentlyContinue | ",
        "Where-Object { $_.IPAddress -notlike '127.*' -and $_.IPAddress -notlike '169.254.*' } | ",
        "Select-Object -ExpandProperty IPAddress -Unique);",
        "$uptime = if ($os -and $os.LastBootUpTime) { [uint64]([DateTime]::UtcNow - $os.LastBootUpTime.ToUniversalTime()).TotalSeconds } else { 0 };",
        "[pscustomobject]@{",
        "os_name = if ($os) { $os.Caption.Trim() } else { '' };",
        "os_version = if ($os) { \"$($os.Version) (Build $($os.BuildNumber))\" } else { '' };",
        "cpu_model = if ($cpuFirst -and $cpuFirst.Name) { $cpuFirst.Name.Trim() } else { '' };",
        "cpu_cores = if ($totalCores) { [uint32]$totalCores } else { 0 };",
        "mem_total_mb = if ($os -and $os.TotalVisibleMemorySize) { [int64]($os.TotalVisibleMemorySize / 1024) } else { 0 };",
        "ip_addresses = $ips;",
        "boot_uptime_secs = $uptime",
        "} | ConvertTo-Json -Compress"
    );

    if let Ok(out) = Command::new("powershell")
        .args(["-NoProfile", "-Command", ps])
        .output()
        .await
        && out.status.success()
    {
        let text = String::from_utf8_lossy(&out.stdout);
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text.trim()) {
            if let Some(s) = v
                .get("os_name")
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
            {
                info.os_name = s.to_string();
            }
            if let Some(s) = v
                .get("os_version")
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
            {
                info.os_version = s.to_string();
            }
            if let Some(s) = v
                .get("cpu_model")
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
            {
                info.cpu_model = s.to_string();
            }
            if let Some(c) = v
                .get("cpu_cores")
                .and_then(|x| x.as_u64())
                .filter(|&c| c > 0)
            {
                info.cpu_cores = c as u32;
            }
            if let Some(m) = v
                .get("mem_total_mb")
                .and_then(|x| x.as_i64())
                .filter(|&m| m > 0)
            {
                info.mem_total_mb = m;
            }
            if let Some(arr) = v.get("ip_addresses").and_then(|x| x.as_array()) {
                info.ip_addresses = arr
                    .iter()
                    .filter_map(|item| item.as_str().map(str::to_string))
                    .filter(|ip| !ip.is_empty())
                    .collect();
            } else if let Some(single) = v
                .get("ip_addresses")
                .and_then(|x| x.as_str())
                .filter(|s| !s.is_empty())
            {
                info.ip_addresses = vec![single.to_string()];
            }
            if let Some(up) = v.get("boot_uptime_secs").and_then(|x| x.as_u64()) {
                info.boot_uptime_secs = up;
            }
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
async fn populate_platform_host_info(_info: &mut HostInfo) {}

#[cfg(target_os = "linux")]
async fn read_boot_uptime_secs() -> Option<u64> {
    let content = tokio::fs::read_to_string("/proc/uptime").await.ok()?;
    let first = content.split_whitespace().next()?;
    let secs = first.parse::<f64>().ok()?;
    Some(secs.max(0.0) as u64)
}

#[cfg(target_os = "linux")]
pub async fn sample_cpu() -> Option<CpuSample> {
    let content = tokio::fs::read_to_string("/proc/stat").await.ok()?;
    let line = content.lines().next()?;
    let mut parts = line.split_whitespace();
    if parts.next()? != "cpu" {
        return None;
    }
    let vals: Vec<u64> = parts.filter_map(|p| p.parse::<u64>().ok()).collect();
    if vals.len() < 4 {
        return None;
    }
    let total: u64 = vals.iter().sum();
    let idle = vals[3] + vals.get(4).copied().unwrap_or(0);
    Some(CpuSample { total, idle })
}

#[cfg(not(target_os = "linux"))]
pub async fn sample_cpu() -> Option<CpuSample> {
    None
}

#[cfg(any(target_os = "windows", test))]
fn parse_disk_partition_entry(item: &serde_json::Value) -> Option<DiskPartitionInfo> {
    let total_mb = item.get("total_mb").and_then(|x| x.as_i64()).unwrap_or(0);
    if total_mb <= 0 {
        return None;
    }
    let name = item
        .get("name")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let mount_point = item
        .get("mount_point")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let fs_type = item
        .get("fs_type")
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .trim()
        .to_string();
    let used_mb = item
        .get("used_mb")
        .and_then(|x| x.as_i64())
        .unwrap_or(0)
        .max(0);
    let is_workspace = item
        .get("is_workspace")
        .and_then(|x| x.as_bool())
        .unwrap_or(false);
    Some(DiskPartitionInfo {
        name,
        mount_point,
        fs_type,
        total_mb,
        used_mb,
        is_workspace,
    })
}

#[cfg(any(target_os = "windows", test))]
fn parse_windows_metrics_json(text: &str) -> Option<HostMetrics> {
    let v: serde_json::Value = serde_json::from_str(text.trim()).ok()?;
    let round1 = |val: f64| ((val.clamp(0.0, 100.0)) * 10.0).round() / 10.0;
    let cpu = round1(v.get("cpu").and_then(|x| x.as_f64()).unwrap_or(0.0));
    let mem = round1(v.get("mem").and_then(|x| x.as_f64()).unwrap_or(0.0));

    let mut disks: Vec<DiskPartitionInfo> = match v.get("disks") {
        Some(serde_json::Value::Array(arr)) => {
            arr.iter().filter_map(parse_disk_partition_entry).collect()
        }
        Some(obj @ serde_json::Value::Object(_)) => {
            parse_disk_partition_entry(obj).into_iter().collect()
        }
        _ => Vec::new(),
    };
    disks.sort_by(|a, b| a.name.cmp(&b.name));

    let fallback_total = v
        .get("disk_total_mb")
        .and_then(|x| x.as_i64())
        .unwrap_or(102400);
    let fallback_used = v
        .get("disk_used_mb")
        .and_then(|x| x.as_i64())
        .unwrap_or(1024);

    let ws_disk = disks
        .iter()
        .find(|d| d.is_workspace)
        .or_else(|| disks.first());
    let (disk_total_mb, disk_used_mb) = match ws_disk {
        Some(d) => (d.total_mb, d.used_mb),
        None => (fallback_total, fallback_used),
    };

    Some(HostMetrics {
        cpu_usage_pct: cpu,
        mem_usage_pct: mem,
        disk_total_mb,
        disk_used_mb,
        disks,
    })
}

#[cfg(target_os = "windows")]
async fn collect_windows_metrics(workspace_root: &Path) -> HostMetrics {
    let _ = tokio::fs::create_dir_all(workspace_root).await;
    let path_str = workspace_root.to_string_lossy().replace('\'', "''");
    let ps = format!(
        concat!(
            "[Console]::OutputEncoding = [System.Text.UTF8Encoding]::new($false);",
            "$loads = @(Get-CimInstance Win32_Processor | Where-Object {{ $_.LoadPercentage -ne $null }} | Select-Object -ExpandProperty LoadPercentage);",
            "$cpu = if ($loads.Count -gt 0) {{ ($loads | Measure-Object -Average).Average }} else {{ 0.0 }};",
            "$os = Get-CimInstance Win32_OperatingSystem;",
            "$mem = if ($os -and $os.TotalVisibleMemorySize -gt 0) {{ (($os.TotalVisibleMemorySize - $os.FreePhysicalMemory) / [double]$os.TotalVisibleMemorySize) * 100.0 }} else {{ 0.0 }};",
            "$wsDrive = '';",
            "try {{ $wsDrive = ([System.IO.Path]::GetPathRoot([System.IO.Path]::GetFullPath('{path_str}'))).TrimEnd('\\').ToUpperInvariant() }} catch {{}};",
            "$disks = @(",
            "  Get-CimInstance Win32_LogicalDisk -Filter 'DriveType=3' -ErrorAction SilentlyContinue | ",
            "  Where-Object {{ $_.Size -gt 0 }} | Sort-Object DeviceID | ForEach-Object {{",
            "    $did = if ($_.DeviceID) {{ $_.DeviceID.Trim().ToUpperInvariant() }} else {{ '' }};",
            "    $totalMb = [int64]($_.Size / 1MB);",
            "    $freeMb = if ($_.FreeSpace -ne $null) {{ [int64]($_.FreeSpace / 1MB) }} else {{ 0 }};",
            "    $usedMb = [int64][Math]::Max(0, $totalMb - $freeMb);",
            "    [pscustomobject]@{{",
            "      name = $did;",
            "      mount_point = if ($did) {{ \"$did\\\" }} else {{ '' }};",
            "      fs_type = if ($_.FileSystem) {{ $_.FileSystem }} else {{ '' }};",
            "      total_mb = $totalMb;",
            "      used_mb = $usedMb;",
            "      is_workspace = ($wsDrive -ne '' -and $did -eq $wsDrive)",
            "    }}",
            "  }}",
            ");",
            "$d = (Get-Item -LiteralPath '{path_str}' -ErrorAction SilentlyContinue).PSDrive;",
            "$diskTotal = if ($d -and ($d.Free -ne $null) -and ($d.Used -ne $null)) {{ [int64](($d.Used + $d.Free) / 1MB) }} else {{ 102400 }};",
            "$diskUsed = if ($d -and ($d.Used -ne $null)) {{ [int64]($d.Used / 1MB) }} else {{ 1024 }};",
            "[pscustomobject]@{{ cpu = [double]$cpu; mem = [double]$mem; disk_total_mb = $diskTotal; disk_used_mb = $diskUsed; disks = $disks }} | ConvertTo-Json -Depth 4 -Compress"
        ),
        path_str = path_str
    );

    if let Ok(out) = Command::new("powershell")
        .args(["-NoProfile", "-Command", &ps])
        .output()
        .await
        && out.status.success()
    {
        let text = String::from_utf8_lossy(&out.stdout);
        if let Some(metrics) = parse_windows_metrics_json(&text) {
            return metrics;
        }
    }

    HostMetrics {
        cpu_usage_pct: 0.0,
        mem_usage_pct: 0.0,
        disk_total_mb: 102400,
        disk_used_mb: 1024,
        disks: Vec::new(),
    }
}

pub async fn collect_host_metrics(
    workspace_root: &Path,
    prev_cpu: &mut Option<CpuSample>,
) -> HostMetrics {
    #[cfg(target_os = "windows")]
    {
        let _ = prev_cpu;
        collect_windows_metrics(workspace_root).await
    }

    #[cfg(not(target_os = "windows"))]
    {
        let cpu_usage_pct = if let Some(curr) = sample_cpu().await {
            let pct = if let Some(prev) = *prev_cpu {
                let dt = curr.total.saturating_sub(prev.total);
                let di = curr.idle.saturating_sub(prev.idle);
                if dt > 0 {
                    ((dt.saturating_sub(di)) as f64 / dt as f64) * 100.0
                } else {
                    0.0
                }
            } else {
                5.0
            };
            *prev_cpu = Some(curr);
            (pct * 10.0).round() / 10.0
        } else {
            0.0
        };
        let mem_usage_pct = read_mem_usage_pct().await.unwrap_or(0.0);
        let (ws_pair, disks) = read_disk_info(workspace_root).await;
        let (disk_total_mb, disk_used_mb) = ws_pair.unwrap_or((102400, 1024));

        HostMetrics {
            cpu_usage_pct,
            mem_usage_pct,
            disk_total_mb,
            disk_used_mb,
            disks,
        }
    }
}

#[cfg(target_os = "linux")]
async fn read_mem_usage_pct() -> Option<f64> {
    let content = tokio::fs::read_to_string("/proc/meminfo").await.ok()?;
    let mut total_kb: Option<u64> = None;
    let mut avail_kb: Option<u64> = None;
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("MemTotal:") {
            total_kb = rest.split_whitespace().next()?.parse().ok();
        } else if let Some(rest) = line.strip_prefix("MemAvailable:") {
            avail_kb = rest.split_whitespace().next()?.parse().ok();
        }
    }
    let total = total_kb?;
    let avail = avail_kb?;
    if total == 0 {
        return Some(0.0);
    }
    let used = total.saturating_sub(avail);
    let pct = (used as f64 / total as f64) * 100.0;
    Some((pct * 10.0).round() / 10.0)
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
async fn read_mem_usage_pct() -> Option<f64> {
    None
}

#[cfg(any(target_os = "linux", test))]
fn is_virtual_fs(fs_type: &str) -> bool {
    matches!(
        fs_type,
        "tmpfs"
            | "devtmpfs"
            | "overlay"
            | "squashfs"
            | "proc"
            | "sysfs"
            | "cgroup"
            | "cgroup2"
            | "udev"
            | "efivarfs"
            | "fuse.lxcfs"
            | "nsfs"
            | "autofs"
            | "mqueue"
            | "hugetlbfs"
            | "ramfs"
            | "tracefs"
            | "debugfs"
            | "pstore"
            | "bpf"
            | "securityfs"
            | "configfs"
            | "fusectl"
            | "devpts"
            | "iso9660"
            | "rootfs"
            | "9p"
    )
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_df_partitions(
    df_output: &str,
    workspace_mount: Option<&str>,
) -> Vec<DiskPartitionInfo> {
    use std::collections::BTreeMap;

    let mut by_source: BTreeMap<String, DiskPartitionInfo> = BTreeMap::new();
    for line in df_output.lines().skip(1) {
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 7 {
            continue;
        }
        let source = cols[0];
        let fs_type = cols[1];
        if is_virtual_fs(fs_type) {
            continue;
        }
        let Ok(total_mb) = cols[2].parse::<i64>() else {
            continue;
        };
        let Ok(used_mb) = cols[3].parse::<i64>() else {
            continue;
        };
        if total_mb <= 0 {
            continue;
        }
        let mount_point = cols[6..].join(" ");
        if mount_point.starts_with("/usr/lib/wsl/")
            || mount_point.starts_with("/usr/src/linux-headers")
        {
            continue;
        }
        let is_workspace = workspace_mount.is_some_and(|w| w == mount_point);
        let entry = DiskPartitionInfo {
            name: mount_point.clone(),
            mount_point: mount_point.clone(),
            fs_type: fs_type.to_string(),
            total_mb,
            used_mb: used_mb.max(0),
            is_workspace,
        };

        let replace = match by_source.get(source) {
            None => true,
            Some(existing) => {
                !existing.is_workspace
                    && (entry.is_workspace
                        || (entry.mount_point.len(), &entry.mount_point)
                            < (existing.mount_point.len(), &existing.mount_point))
            }
        };
        if replace {
            by_source.insert(source.to_string(), entry);
        }
    }

    let mut partitions: Vec<DiskPartitionInfo> = by_source.into_values().collect();
    partitions.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
    partitions
}

#[cfg(not(windows))]
async fn read_disk_info(workspace_root: &Path) -> (Option<(i64, i64)>, Vec<DiskPartitionInfo>) {
    let _ = tokio::fs::create_dir_all(workspace_root).await;
    #[cfg(unix)]
    {
        let mut ws_pair: Option<(i64, i64)> = None;
        let mut ws_mount: Option<String> = None;
        if let Ok(out) = Command::new("df")
            .arg("-Pm")
            .arg(workspace_root)
            .output()
            .await
            && out.status.success()
        {
            let text = String::from_utf8_lossy(&out.stdout);
            if let Some(line) = text.lines().nth(1) {
                let cols: Vec<&str> = line.split_whitespace().collect();
                if cols.len() >= 6
                    && let (Ok(total_mb), Ok(used_mb)) =
                        (cols[1].parse::<i64>(), cols[2].parse::<i64>())
                {
                    ws_pair = Some((total_mb, used_mb));
                    ws_mount = Some(cols[5..].join(" "));
                }
            }
        }

        #[cfg(target_os = "linux")]
        let partitions = if let Ok(df_all) = Command::new("df").arg("-lPmT").output().await
            && df_all.status.success()
        {
            let text = String::from_utf8_lossy(&df_all.stdout);
            parse_linux_df_partitions(&text, ws_mount.as_deref())
        } else {
            Vec::new()
        };
        #[cfg(not(target_os = "linux"))]
        let partitions = {
            let _ = ws_mount;
            Vec::new()
        };

        (ws_pair, partitions)
    }
    #[cfg(not(unix))]
    {
        (None, Vec::new())
    }
}

/// Probe `(total_mb, available_mb, mount_point)` for `path` (creating or walking up to an existing ancestor).
pub async fn probe_path_disk_mb(path: &Path) -> Option<(i64, i64, String)> {
    let probe_target = if tokio::fs::try_exists(path).await.unwrap_or(false)
        || tokio::fs::create_dir_all(path).await.is_ok()
    {
        path.to_path_buf()
    } else {
        let mut cur = path.to_path_buf();
        while !tokio::fs::try_exists(&cur).await.unwrap_or(false) {
            if !cur.pop() {
                return None;
            }
        }
        cur
    };

    #[cfg(unix)]
    {
        let out = Command::new("df")
            .arg("-Pm")
            .arg("--")
            .arg(&probe_target)
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().nth(1)?;
        let cols: Vec<&str> = line.split_whitespace().collect();
        if let Some(cap_idx) = cols.iter().position(|c| {
            c.ends_with('%') && c.len() >= 2 && c[..c.len() - 1].parse::<u64>().is_ok()
        }) && cap_idx >= 3
            && cap_idx + 1 < cols.len()
        {
            let total_mb = cols[cap_idx - 3].parse::<i64>().ok()?;
            let available_mb = cols[cap_idx - 1].parse::<i64>().ok()?;
            let mount_point = cols[cap_idx + 1..].join(" ");
            return Some((total_mb.max(0), available_mb.max(0), mount_point));
        }
        None
    }

    #[cfg(target_os = "windows")]
    {
        use std::os::windows::ffi::OsStrExt;

        #[link(name = "kernel32")]
        unsafe extern "system" {
            fn GetDiskFreeSpaceExW(
                lp_directory_name: *const u16,
                lp_free_bytes_available_to_caller: *mut u64,
                lp_total_number_of_bytes: *mut u64,
                lp_total_number_of_free_bytes: *mut u64,
            ) -> i32;
        }

        let wide: Vec<u16> = probe_target
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut free_avail: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free: u64 = 0;
        let ok = unsafe {
            GetDiskFreeSpaceExW(
                wide.as_ptr(),
                &mut free_avail,
                &mut total_bytes,
                &mut total_free,
            )
        };
        if ok == 0 {
            return None;
        }
        let total_mb = (total_bytes / (1024 * 1024)).min(i64::MAX as u64) as i64;
        let available_mb = (free_avail / (1024 * 1024)).min(i64::MAX as u64) as i64;

        let raw_str = probe_target.to_string_lossy().to_string();
        let norm_str = raw_str
            .strip_prefix(r"\\?\")
            .unwrap_or(&raw_str)
            .to_string();
        let abs_probe = if Path::new(&norm_str).is_absolute() {
            norm_str
        } else {
            std::fs::canonicalize(&probe_target)
                .map(|p| {
                    let s = p.to_string_lossy().to_string();
                    s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
                })
                .unwrap_or(norm_str)
        };
        let bytes = abs_probe.as_bytes();
        let mount_point = if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':'
        {
            format!("{}:\\", (bytes[0] as char).to_ascii_uppercase())
        } else {
            abs_probe
        };
        Some((total_mb, available_mb, mount_point))
    }

    #[cfg(not(any(unix, target_os = "windows")))]
    {
        let _ = probe_target;
        None
    }
}

/// Checks whether `path` can be created and written to by performing a brief temp-file probe.
pub async fn is_path_writable(path: &Path) -> bool {
    if tokio::fs::create_dir_all(path).await.is_err() {
        return false;
    }
    let probe_name = format!(
        ".taskflow_probe_{}_{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    );
    let probe_file = path.join(probe_name);
    match tokio::fs::write(&probe_file, b"ok").await {
        Ok(()) => {
            let _ = tokio::fs::remove_file(&probe_file).await;
            true
        }
        Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn collects_host_info_basic_fields() {
        let info = collect_host_info_once().await;
        assert!(!info.os_family.is_empty());
        assert!(!info.arch.is_empty());
        assert!(!info.agent_version.is_empty());
        assert!(info.supports_idle_inplace_upgrade);
        assert!(info.cpu_cores >= 1);
    }

    #[test]
    fn parse_windows_metrics_handles_multi_and_single_partition_json() {
        let multi = r#"{"cpu":12.5,"mem":44.2,"disk_total_mb":1000,"disk_used_mb":500,"disks":[{"name":"E:","mount_point":"E:\\","fs_type":"NTFS","total_mb":2048000,"used_mb":1024000,"is_workspace":false},{"name":"C:","mount_point":"C:\\","fs_type":"NTFS","total_mb":512000,"used_mb":128000,"is_workspace":true}]}"#;
        let parsed = parse_windows_metrics_json(multi).expect("parse multi");
        assert_eq!(parsed.disks.len(), 2);
        assert_eq!(parsed.disks[0].name, "C:");
        assert!(parsed.disks[0].is_workspace);
        assert_eq!(parsed.disks[1].name, "E:");
        assert!(!parsed.disks[1].is_workspace);
        assert_eq!(parsed.disk_total_mb, 512000);
        assert_eq!(parsed.disk_used_mb, 128000);

        let single_obj = r#"{"cpu":5.0,"mem":20.0,"disk_total_mb":0,"disk_used_mb":0,"disks":{"name":"D:","mount_point":"D:\\","fs_type":"NTFS","total_mb":102400,"used_mb":20480,"is_workspace":true}}"#;
        let parsed_single = parse_windows_metrics_json(single_obj).expect("parse single");
        assert_eq!(parsed_single.disks.len(), 1);
        assert_eq!(parsed_single.disk_total_mb, 102400);
        assert_eq!(parsed_single.disk_used_mb, 20480);
    }

    #[test]
    fn parse_linux_df_filters_virtual_fs_and_marks_workspace() {
        let sample = "\
Filesystem     Type     1048576-blocks   Used Available Capacity Mounted on
udev           devtmpfs          15900      0     15900       0% /dev
tmpfs          tmpfs              3200      4      3196       1% /run
/dev/nvme0n1p2 ext4             200000  80000    110000      43% /
/dev/nvme1n1   ext4             950000 120000    830000      13% /data
/dev/nvme0n1p2 ext4             200000  80000    110000      43% /var/lib/docker
overlay        overlay          200000  80000    110000      43% /var/lib/docker/overlay2/abc
drivers        9p               373700  82711    290990      23% /usr/lib/wsl/drivers
/dev/sdb       ext4                 97     97         0     100% /usr/src/linux-headers-6.18.58.1
C:\\            9p               373700  82711    290990      23% /mnt/c
";
        let parts = parse_linux_df_partitions(sample, Some("/data"));
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0].mount_point, "/");
        assert!(!parts[0].is_workspace);
        assert_eq!(parts[1].mount_point, "/data");
        assert!(parts[1].is_workspace);
        assert_eq!(parts[1].total_mb, 950000);
    }
}
