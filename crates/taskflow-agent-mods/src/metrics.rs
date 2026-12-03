use std::path::Path;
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

pub async fn collect_host_metrics(
    workspace_root: &Path,
    prev_cpu: &mut Option<CpuSample>,
) -> HostMetrics {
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

#[cfg(not(target_os = "linux"))]
async fn read_mem_usage_pct() -> Option<f64> {
    None
}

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
    #[cfg(windows)]
    {
        let path_str = workspace_root.to_string_lossy().replace('\'', "''");
        let ps = format!(
            "$d = (Get-Item -LiteralPath '{path_str}').PSDrive; if ($d -and ($d.Free -ne $null) -and ($d.Used -ne $null)) {{ $u=[int64]($d.Used/1MB); $t=[int64](($d.Used+$d.Free)/1MB); Write-Output \"$t $u\" }}"
        );
        let out = Command::new("powershell")
            .args(["-NoProfile", "-Command", &ps])
            .output()
            .await
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let text = String::from_utf8_lossy(&out.stdout);
        let mut cols = text.split_whitespace();
        let total_mb = cols.next()?.parse::<i64>().ok()?;
        let used_mb = cols.next()?.parse::<i64>().ok()?;
        Some((total_mb, used_mb))
    }
    #[cfg(not(any(unix, windows)))]
    {
        None
    }
}
