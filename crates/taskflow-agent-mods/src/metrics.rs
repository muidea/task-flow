use std::{
    path::Path,
    time::{Duration, Instant},
};
use taskflow_proto::HostInfo;
use tokio::process::Command;

#[derive(Debug, Clone)]
pub struct HostMetrics {
    pub cpu_usage_pct: f64,
    pub mem_usage_pct: f64,
    pub disk_total_mb: i64,
    pub disk_used_mb: i64,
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
    let out = Command::new("git").arg("--version").output().await.ok()?;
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
            "$d = (Get-Item -LiteralPath '{path_str}' -ErrorAction SilentlyContinue).PSDrive;",
            "$diskTotal = if ($d -and ($d.Free -ne $null) -and ($d.Used -ne $null)) {{ [int64](($d.Used + $d.Free) / 1MB) }} else {{ 102400 }};",
            "$diskUsed = if ($d -and ($d.Used -ne $null)) {{ [int64]($d.Used / 1MB) }} else {{ 1024 }};",
            "[pscustomobject]@{{ cpu = [double]$cpu; mem = [double]$mem; disk_total_mb = $diskTotal; disk_used_mb = $diskUsed }} | ConvertTo-Json -Compress"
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
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(text.trim()) {
            let round1 = |val: f64| ((val.clamp(0.0, 100.0)) * 10.0).round() / 10.0;
            let cpu = round1(v.get("cpu").and_then(|x| x.as_f64()).unwrap_or(0.0));
            let mem = round1(v.get("mem").and_then(|x| x.as_f64()).unwrap_or(0.0));
            let disk_total_mb = v
                .get("disk_total_mb")
                .and_then(|x| x.as_i64())
                .unwrap_or(102400);
            let disk_used_mb = v
                .get("disk_used_mb")
                .and_then(|x| x.as_i64())
                .unwrap_or(1024);
            return HostMetrics {
                cpu_usage_pct: cpu,
                mem_usage_pct: mem,
                disk_total_mb,
                disk_used_mb,
            };
        }
    }

    HostMetrics {
        cpu_usage_pct: 0.0,
        mem_usage_pct: 0.0,
        disk_total_mb: 102400,
        disk_used_mb: 1024,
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
        let (disk_total_mb, disk_used_mb) =
            read_disk_mb(workspace_root).await.unwrap_or((102400, 1024));

        HostMetrics {
            cpu_usage_pct,
            mem_usage_pct,
            disk_total_mb,
            disk_used_mb,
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

#[cfg(not(windows))]
async fn read_disk_mb(workspace_root: &Path) -> Option<(i64, i64)> {
    let _ = tokio::fs::create_dir_all(workspace_root).await;
    #[cfg(unix)]
    {
        let out = Command::new("df")
            .arg("-Pm")
            .arg(workspace_root)
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let line = text.lines().nth(1)?;
        let cols: Vec<&str> = line.split_whitespace().collect();
        if cols.len() < 4 {
            return None;
        }
        let total_mb = cols[1].parse::<i64>().ok()?;
        let used_mb = cols[2].parse::<i64>().ok()?;
        Some((total_mb, used_mb))
    }
    #[cfg(not(unix))]
    {
        None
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
        assert!(info.cpu_cores >= 1);
    }
}
