use std::{
    path::{Path, PathBuf},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant, SystemTime},
};
use taskflow_proto::{DiskPartitionInfo, HostInfo};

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

#[derive(Debug, Clone)]
struct CachedGitVersion {
    path: PathBuf,
    len: u64,
    modified: Option<SystemTime>,
    version: String,
}

static GIT_VERSION_CACHE: OnceLock<Mutex<Option<CachedGitVersion>>> = OnceLock::new();

/// Computes CPU utilization percentage (rounded to 1 decimal place) from two cumulative samples.
pub(crate) fn compute_cpu_usage_pct(prev: Option<CpuSample>, curr: CpuSample) -> f64 {
    let Some(prev) = prev else {
        return 0.0;
    };
    let dt = curr.total.saturating_sub(prev.total);
    if dt == 0 {
        return 0.0;
    }
    let di = curr.idle.saturating_sub(prev.idle);
    let busy = dt.saturating_sub(di);
    let pct = ((busy as f64 / dt as f64) * 100.0).clamp(0.0, 100.0);
    (pct * 10.0).round() / 10.0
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

/// Resolves the host name using environment variables and native OS APIs without spawning subprocesses.
pub(crate) fn read_hostname_native_sync() -> Option<String> {
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    #[cfg(target_os = "linux")]
    {
        for path in ["/proc/sys/kernel/hostname", "/etc/hostname"] {
            if let Ok(content) = std::fs::read_to_string(path) {
                let trimmed = content.trim();
                if !trimmed.is_empty() {
                    return Some(trimmed.to_string());
                }
            }
        }
        unix_gethostname()
    }
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        unix_gethostname()
    }
    #[cfg(target_os = "windows")]
    {
        windows_get_computer_name()
    }
    #[cfg(not(any(unix, target_os = "windows")))]
    {
        None
    }
}

async fn read_hostname() -> String {
    tokio::task::spawn_blocking(read_hostname_native_sync)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| "unknown-host".to_string())
}

fn find_executable_in_path(name: &str, path_var: Option<&std::ffi::OsStr>) -> Option<PathBuf> {
    let raw_path = path_var
        .map(std::ffi::OsStr::to_os_string)
        .or_else(|| std::env::var_os("PATH"))?;
    #[cfg(windows)]
    let candidates: Vec<String> = if Path::new(name).extension().is_some() {
        vec![name.to_string()]
    } else {
        vec![format!("{name}.exe"), name.to_string()]
    };
    #[cfg(not(windows))]
    let candidates = vec![name.to_string()];

    for dir in std::env::split_paths(&raw_path) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        for cand in &candidates {
            let full = dir.join(cand);
            if full.is_file() {
                return Some(full);
            }
        }
    }
    None
}

async fn read_git_version() -> Option<String> {
    let env_snap = crate::host_env::global_host_env().cached_snapshot_sync();
    let resolved_git = env_snap
        .as_ref()
        .and_then(|snap| snap.resolve_executable("git", None))
        .or_else(|| find_executable_in_path("git", None));

    let meta_key = match resolved_git.as_ref() {
        Some(path) => tokio::fs::metadata(path)
            .await
            .ok()
            .map(|m| (path.clone(), m.len(), m.modified().ok())),
        None => None,
    };

    if let Some((ref path, len, modified)) = meta_key {
        let cache = GIT_VERSION_CACHE.get_or_init(|| Mutex::new(None));
        if let Ok(guard) = cache.lock()
            && let Some(ref cached) = *guard
            && cached.path == *path
            && cached.len == len
            && cached.modified == modified
        {
            return Some(cached.version.clone());
        }
    }

    let mut cmd = match (env_snap.as_ref(), resolved_git.as_ref()) {
        (Some(snap), Some(bin)) => {
            let mut c = tokio::process::Command::new(bin);
            if !snap.path.trim().is_empty() {
                c.env("PATH", &snap.path);
            }
            c
        }
        (Some(snap), None) => {
            let mut c = tokio::process::Command::new("git");
            if !snap.path.trim().is_empty() {
                c.env("PATH", &snap.path);
            }
            c
        }
        (None, Some(bin)) => tokio::process::Command::new(bin),
        (None, None) => tokio::process::Command::new("git"),
    };
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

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
        return None;
    }
    if let Some((path, len, modified)) = meta_key {
        let cache = GIT_VERSION_CACHE.get_or_init(|| Mutex::new(None));
        if let Ok(mut guard) = cache.lock() {
            *guard = Some(CachedGitVersion {
                path,
                len,
                modified,
                version: stripped.clone(),
            });
        }
    }
    Some(stripped)
}

#[cfg(unix)]
fn unix_gethostname() -> Option<String> {
    let mut buf = [0u8; 256];
    let rc = unsafe { libc::gethostname(buf.as_mut_ptr().cast::<libc::c_char>(), buf.len()) };
    if rc != 0 {
        return None;
    }
    let end = buf.iter().position(|&b| b == 0).unwrap_or(buf.len());
    let s = String::from_utf8_lossy(&buf[..end]).trim().to_string();
    (!s.is_empty()).then_some(s)
}

#[cfg(unix)]
fn collect_unix_ipv4_addresses() -> Vec<String> {
    struct IfAddrsGuard(*mut libc::ifaddrs);
    impl Drop for IfAddrsGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { libc::freeifaddrs(self.0) };
            }
        }
    }

    let mut addrs: *mut libc::ifaddrs = std::ptr::null_mut();
    if unsafe { libc::getifaddrs(&mut addrs) } != 0 || addrs.is_null() {
        return Vec::new();
    }
    let _guard = IfAddrsGuard(addrs);
    let mut out = Vec::new();
    let mut ptr = addrs;
    while !ptr.is_null() {
        let ifa = unsafe { &*ptr };
        let flags = ifa.ifa_flags;
        let is_up = (flags & (libc::IFF_UP as u32)) != 0;
        let is_loopback = (flags & (libc::IFF_LOOPBACK as u32)) != 0;
        if is_up && !is_loopback && !ifa.ifa_addr.is_null() {
            let family = unsafe { (*ifa.ifa_addr).sa_family } as i32;
            if family == libc::AF_INET {
                let sin: libc::sockaddr_in =
                    unsafe { std::ptr::read_unaligned(ifa.ifa_addr.cast::<libc::sockaddr_in>()) };
                let ip = std::net::Ipv4Addr::from(sin.sin_addr.s_addr.to_ne_bytes());
                if !ip.is_loopback() && !ip.is_link_local() && !ip.is_unspecified() {
                    let s = ip.to_string();
                    if !out.contains(&s) {
                        out.push(s);
                    }
                }
            }
        }
        ptr = ifa.ifa_next;
    }
    out
}

#[cfg(unix)]
fn statvfs_path_mb(path: &Path) -> Option<(i64, i64, i64)> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;

    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut st: libc::statvfs = unsafe { std::mem::zeroed() };
    if unsafe { libc::statvfs(c_path.as_ptr(), &mut st) } != 0 {
        return None;
    }
    let bsize = if st.f_frsize > 0 {
        u128::from(st.f_frsize)
    } else {
        u128::from(st.f_bsize)
    };
    if bsize == 0 || st.f_blocks == 0 {
        return None;
    }
    const MIB: u128 = 1024 * 1024;
    let total_bytes = u128::from(st.f_blocks).saturating_mul(bsize);
    let free_bytes = u128::from(st.f_bfree).saturating_mul(bsize);
    let avail_bytes = u128::from(st.f_bavail).saturating_mul(bsize);
    let used_bytes = total_bytes.saturating_sub(free_bytes);

    let to_mb = |bytes: u128| (bytes / MIB).min(i64::MAX as u128) as i64;
    Some((to_mb(total_bytes), to_mb(used_bytes), to_mb(avail_bytes)))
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

    info.ip_addresses = tokio::task::spawn_blocking(collect_unix_ipv4_addresses)
        .await
        .unwrap_or_default();

    if let Some(uptime) = read_boot_uptime_secs().await {
        info.boot_uptime_secs = uptime;
    }
}

#[cfg(any(target_os = "windows", test))]
fn decode_utf16_nul_terminated(units: &[u16]) -> String {
    let end = units.iter().position(|&u| u == 0).unwrap_or(units.len());
    String::from_utf16_lossy(&units[..end]).trim().to_string()
}

#[cfg(any(target_os = "windows", test))]
fn parse_utf16_reg_string(bytes: &[u8]) -> String {
    let mut units = Vec::with_capacity(bytes.len() / 2);
    for chunk in bytes.chunks_exact(2) {
        let u = u16::from_le_bytes([chunk[0], chunk[1]]);
        if u == 0 {
            break;
        }
        units.push(u);
    }
    String::from_utf16_lossy(&units).to_string()
}

#[cfg(any(target_os = "windows", test))]
fn format_windows_os_name_and_version(
    product_name: Option<&str>,
    _display_version: Option<&str>,
    major: Option<u32>,
    minor: Option<u32>,
    current_version: Option<&str>,
    build: Option<&str>,
) -> (String, String) {
    let build_trimmed = build.map(str::trim).filter(|s| !s.is_empty());
    let build_num = build_trimmed.and_then(|s| s.parse::<u32>().ok());
    let mut os_name = product_name
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Windows")
        .to_string();
    if build_num.is_some_and(|b| b >= 22_000) && os_name.contains("Windows 10") {
        os_name = os_name.replace("Windows 10", "Windows 11");
    }
    if !os_name.starts_with("Microsoft ") && os_name.starts_with("Windows ") {
        os_name = format!("Microsoft {os_name}");
    }

    let os_version = match (major, minor, current_version, build_trimmed) {
        (Some(maj), Some(min), _, Some(b)) => format!("{maj}.{min}.{b} (Build {b})"),
        (Some(maj), Some(min), _, None) => format!("{maj}.{min}"),
        (_, _, Some(cv), Some(b)) if !cv.trim().is_empty() => {
            format!("{}.{b} (Build {b})", cv.trim())
        }
        (_, _, Some(cv), None) if !cv.trim().is_empty() => cv.trim().to_string(),
        (_, _, _, Some(b)) => format!("Build {b}"),
        _ => String::new(),
    };

    (os_name, os_version)
}

#[cfg(any(target_os = "windows", test))]
fn normalize_windows_drive_root(path: &Path) -> Option<String> {
    let raw = path.to_string_lossy();
    let norm = raw.strip_prefix(r"\\?\").unwrap_or(&raw);
    let bytes = norm.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        Some(format!("{}:", (bytes[0] as char).to_ascii_uppercase()))
    } else {
        None
    }
}

#[cfg(any(target_os = "windows", test))]
fn build_windows_disk_partition(
    drive_letter: char,
    fs_type: &str,
    total_bytes: u64,
    free_bytes: u64,
    ws_drive: Option<&str>,
) -> Option<DiskPartitionInfo> {
    if total_bytes == 0 {
        return None;
    }
    const MIB: u64 = 1024 * 1024;
    let total_mb = (total_bytes / MIB).min(i64::MAX as u64) as i64;
    if total_mb <= 0 {
        return None;
    }
    let free_mb = (free_bytes / MIB).min(i64::MAX as u64) as i64;
    let used_mb = total_mb.saturating_sub(free_mb).max(0);
    let letter = drive_letter.to_ascii_uppercase();
    let name = format!("{letter}:");
    let mount_point = format!("{letter}:\\");
    let is_workspace = ws_drive.is_some_and(|w| w.eq_ignore_ascii_case(&name));
    Some(DiskPartitionInfo {
        name,
        mount_point,
        fs_type: fs_type.trim().to_string(),
        total_mb,
        used_mb,
        is_workspace,
    })
}

#[cfg(target_os = "windows")]
pub(crate) mod win_reg {
    use super::{decode_utf16_nul_terminated, parse_utf16_reg_string};
    use std::collections::BTreeMap;
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Foundation::{ERROR_MORE_DATA, ERROR_NO_MORE_ITEMS, ERROR_SUCCESS};
    use windows_sys::Win32::System::Registry::{
        HKEY, KEY_READ, REG_DWORD, REG_EXPAND_SZ, REG_SZ, REG_VALUE_TYPE, RegCloseKey,
        RegEnumKeyExW, RegEnumValueW, RegOpenKeyExW, RegQueryValueExW,
    };

    const MAX_REG_NAME_UNITS: usize = 32_768;
    const MAX_REG_DATA_BYTES: usize = 1024 * 1024;

    pub(crate) struct RegKeyGuard(HKEY);

    impl RegKeyGuard {
        pub(crate) fn raw(&self) -> HKEY {
            self.0
        }
    }

    impl Drop for RegKeyGuard {
        fn drop(&mut self) {
            if !self.0.is_null() {
                unsafe { RegCloseKey(self.0) };
            }
        }
    }

    fn to_wide_nul(s: &str) -> Vec<u16> {
        std::ffi::OsStr::new(s)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect()
    }

    pub(crate) fn open_read(root: HKEY, subkey: &str) -> Option<RegKeyGuard> {
        let subkey_w = to_wide_nul(subkey);
        let mut hkey: HKEY = std::ptr::null_mut();
        let rc = unsafe { RegOpenKeyExW(root, subkey_w.as_ptr(), 0, KEY_READ, &mut hkey) };
        if rc == ERROR_SUCCESS && !hkey.is_null() {
            Some(RegKeyGuard(hkey))
        } else {
            None
        }
    }

    pub(crate) fn query_string(hkey: HKEY, value_name: &str) -> Option<String> {
        let name_w = to_wide_nul(value_name);
        let mut val_type: REG_VALUE_TYPE = 0;
        let mut data_len: u32 = 0;
        let rc = unsafe {
            RegQueryValueExW(
                hkey,
                name_w.as_ptr(),
                std::ptr::null(),
                &mut val_type,
                std::ptr::null_mut(),
                &mut data_len,
            )
        };
        if rc != ERROR_SUCCESS
            || (val_type != REG_SZ && val_type != REG_EXPAND_SZ)
            || data_len as usize > MAX_REG_DATA_BYTES
        {
            return None;
        }
        if data_len == 0 {
            return Some(String::new());
        }
        let mut buf = vec![0u8; data_len as usize];
        let rc2 = unsafe {
            RegQueryValueExW(
                hkey,
                name_w.as_ptr(),
                std::ptr::null(),
                &mut val_type,
                buf.as_mut_ptr(),
                &mut data_len,
            )
        };
        if rc2 != ERROR_SUCCESS {
            return None;
        }
        let len = (data_len as usize).min(buf.len());
        Some(parse_utf16_reg_string(&buf[..len]))
    }

    pub(crate) fn query_u32(hkey: HKEY, value_name: &str) -> Option<u32> {
        let name_w = to_wide_nul(value_name);
        let mut val_type: REG_VALUE_TYPE = 0;
        let mut buf = [0u8; 4];
        let mut data_len: u32 = buf.len() as u32;
        let rc = unsafe {
            RegQueryValueExW(
                hkey,
                name_w.as_ptr(),
                std::ptr::null(),
                &mut val_type,
                buf.as_mut_ptr(),
                &mut data_len,
            )
        };
        if rc != ERROR_SUCCESS || val_type != REG_DWORD || data_len < 4 {
            return None;
        }
        Some(u32::from_le_bytes(buf))
    }

    pub(crate) fn enum_subkeys(hkey: HKEY) -> Vec<String> {
        let mut out = Vec::new();
        let mut name_buf = vec![0u16; 256];
        let mut idx: u32 = 0;
        loop {
            let mut name_len: u32 = name_buf.len() as u32;
            let rc = unsafe {
                RegEnumKeyExW(
                    hkey,
                    idx,
                    name_buf.as_mut_ptr(),
                    &mut name_len,
                    std::ptr::null(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                    std::ptr::null_mut(),
                )
            };
            if rc == ERROR_NO_MORE_ITEMS {
                break;
            }
            if rc == ERROR_MORE_DATA {
                if name_buf.len() >= MAX_REG_NAME_UNITS {
                    idx = idx.saturating_add(1);
                    continue;
                }
                let next_len = (name_buf.len() * 2).min(MAX_REG_NAME_UNITS);
                name_buf.resize(next_len, 0);
                continue;
            }
            if rc != ERROR_SUCCESS {
                break;
            }
            let used = (name_len as usize).min(name_buf.len());
            let name = decode_utf16_nul_terminated(&name_buf[..used]);
            if !name.is_empty() {
                out.push(name);
            }
            idx = idx.saturating_add(1);
        }
        out
    }

    pub(crate) fn enum_string_values(hkey: HKEY) -> BTreeMap<String, String> {
        let mut out = BTreeMap::new();
        let mut name_buf = vec![0u16; 256];
        let mut data_buf = vec![0u8; 1024];
        let mut idx: u32 = 0;
        loop {
            let mut name_len: u32 = name_buf.len() as u32;
            let mut data_len: u32 = data_buf.len() as u32;
            let mut val_type: u32 = 0;
            let rc = unsafe {
                RegEnumValueW(
                    hkey,
                    idx,
                    name_buf.as_mut_ptr(),
                    &mut name_len,
                    std::ptr::null(),
                    &mut val_type,
                    data_buf.as_mut_ptr(),
                    &mut data_len,
                )
            };
            if rc == ERROR_NO_MORE_ITEMS {
                break;
            }
            if rc == ERROR_MORE_DATA {
                let mut grew = false;
                if (data_len as usize) > data_buf.len() && data_buf.len() < MAX_REG_DATA_BYTES {
                    let next_len = (data_len as usize).min(MAX_REG_DATA_BYTES);
                    data_buf.resize(next_len, 0);
                    grew = true;
                } else if (name_len as usize).saturating_add(1) >= name_buf.len()
                    && name_buf.len() < MAX_REG_NAME_UNITS
                {
                    let next_len = (name_buf.len() * 2).min(MAX_REG_NAME_UNITS);
                    name_buf.resize(next_len, 0);
                    grew = true;
                } else if data_buf.len() < MAX_REG_DATA_BYTES {
                    let next_len = (data_buf.len() * 2).min(MAX_REG_DATA_BYTES);
                    data_buf.resize(next_len, 0);
                    grew = true;
                }
                if grew {
                    continue;
                }
                idx = idx.saturating_add(1);
                continue;
            }
            if rc != ERROR_SUCCESS {
                break;
            }
            let name_used = (name_len as usize).min(name_buf.len());
            let data_used = (data_len as usize).min(data_buf.len());
            let name = decode_utf16_nul_terminated(&name_buf[..name_used]);
            if !name.trim().is_empty() {
                let value = match val_type {
                    REG_SZ | REG_EXPAND_SZ => parse_utf16_reg_string(&data_buf[..data_used]),
                    REG_DWORD if data_used >= 4 => {
                        u32::from_le_bytes([data_buf[0], data_buf[1], data_buf[2], data_buf[3]])
                            .to_string()
                    }
                    _ => String::new(),
                };
                if !value.trim().is_empty() {
                    out.insert(name, value);
                }
            }
            idx = idx.saturating_add(1);
        }
        out
    }
}

#[cfg(target_os = "windows")]
fn windows_get_computer_name() -> Option<String> {
    use windows_sys::Win32::Foundation::ERROR_MORE_DATA;
    use windows_sys::Win32::System::SystemInformation::{
        ComputerNameDnsHostname, GetComputerNameExW,
    };

    let mut buf = vec![0u16; 256];
    let mut len: u32 = buf.len() as u32;
    let mut ok = unsafe { GetComputerNameExW(ComputerNameDnsHostname, buf.as_mut_ptr(), &mut len) };
    if ok == 0 && len as usize > buf.len() && len <= 4096 {
        let _ = ERROR_MORE_DATA;
        buf.resize(len as usize + 1, 0);
        ok = unsafe { GetComputerNameExW(ComputerNameDnsHostname, buf.as_mut_ptr(), &mut len) };
    }
    if ok == 0 {
        return None;
    }
    let used = (len as usize).min(buf.len());
    let name = decode_utf16_nul_terminated(&buf[..used]);
    (!name.is_empty()).then_some(name)
}

#[cfg(target_os = "windows")]
fn filetime_to_u64(ft: windows_sys::Win32::Foundation::FILETIME) -> u64 {
    ((ft.dwHighDateTime as u64) << 32) | (ft.dwLowDateTime as u64)
}

#[cfg(target_os = "windows")]
fn read_windows_memory_stats() -> Option<(f64, i64)> {
    use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

    let mut ms: MEMORYSTATUSEX = unsafe { std::mem::zeroed() };
    ms.dwLength = std::mem::size_of::<MEMORYSTATUSEX>() as u32;
    if unsafe { GlobalMemoryStatusEx(&mut ms) } == 0 {
        return None;
    }
    let total = ms.ullTotalPhys;
    if total == 0 {
        return Some((0.0, 0));
    }
    let used = total.saturating_sub(ms.ullAvailPhys);
    let pct = ((used as f64 / total as f64) * 100.0).clamp(0.0, 100.0);
    let mem_pct = (pct * 10.0).round() / 10.0;
    let total_mb = (total / (1024 * 1024)).min(i64::MAX as u64) as i64;
    Some((mem_pct, total_mb))
}

#[cfg(target_os = "windows")]
fn collect_windows_ipv4_addresses() -> Vec<String> {
    use windows_sys::Win32::Foundation::{ERROR_BUFFER_OVERFLOW, ERROR_SUCCESS};
    use windows_sys::Win32::NetworkManagement::IpHelper::{
        GAA_FLAG_SKIP_ANYCAST, GAA_FLAG_SKIP_DNS_SERVER, GAA_FLAG_SKIP_MULTICAST,
        GetAdaptersAddresses, IP_ADAPTER_ADDRESSES_LH,
    };
    use windows_sys::Win32::NetworkManagement::Ndis::IfOperStatusUp;
    use windows_sys::Win32::Networking::WinSock::{AF_INET, SOCKADDR_IN};

    const MAX_BUF_BYTES: usize = 4 * 1024 * 1024;
    let flags = GAA_FLAG_SKIP_ANYCAST | GAA_FLAG_SKIP_MULTICAST | GAA_FLAG_SKIP_DNS_SERVER;
    let mut buf_len: u32 = 16 * 1024;
    let mut buf: Vec<u64> = vec![0u64; (buf_len as usize).div_ceil(8)];

    let mut rc = ERROR_BUFFER_OVERFLOW;
    for _ in 0..4 {
        rc = unsafe {
            GetAdaptersAddresses(
                u32::from(AF_INET),
                flags,
                std::ptr::null(),
                buf.as_mut_ptr().cast::<IP_ADAPTER_ADDRESSES_LH>(),
                &mut buf_len,
            )
        };
        if rc != ERROR_BUFFER_OVERFLOW {
            break;
        }
        let needed = (buf_len as usize).min(MAX_BUF_BYTES);
        if needed <= buf.len() * 8 {
            break;
        }
        buf.resize(needed.div_ceil(8), 0);
        buf_len = needed as u32;
    }
    if rc != ERROR_SUCCESS {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut ptr = buf.as_ptr().cast::<IP_ADAPTER_ADDRESSES_LH>();
    while !ptr.is_null() {
        let adapter = unsafe { &*ptr };
        if adapter.OperStatus == IfOperStatusUp {
            let mut uc_ptr = adapter.FirstUnicastAddress;
            while !uc_ptr.is_null() {
                let uc = unsafe { &*uc_ptr };
                let sa_ptr = uc.Address.lpSockaddr;
                if !sa_ptr.is_null()
                    && (uc.Address.iSockaddrLength as usize) >= std::mem::size_of::<SOCKADDR_IN>()
                {
                    let sin: SOCKADDR_IN =
                        unsafe { std::ptr::read_unaligned(sa_ptr.cast::<SOCKADDR_IN>()) };
                    if sin.sin_family == AF_INET {
                        let raw_ip = unsafe { sin.sin_addr.S_un.S_addr };
                        let ip = std::net::Ipv4Addr::from(raw_ip.to_ne_bytes());
                        if !ip.is_loopback() && !ip.is_link_local() && !ip.is_unspecified() {
                            let s = ip.to_string();
                            if !out.contains(&s) {
                                out.push(s);
                            }
                        }
                    }
                }
                uc_ptr = uc.Next;
            }
        }
        ptr = adapter.Next;
    }
    out
}

#[cfg(target_os = "windows")]
async fn populate_platform_host_info(info: &mut HostInfo) {
    let probed = tokio::task::spawn_blocking(|| {
        use windows_sys::Win32::System::Registry::HKEY_LOCAL_MACHINE;
        use windows_sys::Win32::System::SystemInformation::GetTickCount64;
        use windows_sys::Win32::System::Threading::{
            ALL_PROCESSOR_GROUPS, GetActiveProcessorCount,
        };

        let uptime = unsafe { GetTickCount64() } / 1000;
        let cpu_cores = unsafe { GetActiveProcessorCount(ALL_PROCESSOR_GROUPS) };
        let mem_total_mb = read_windows_memory_stats().map(|(_, total_mb)| total_mb);

        let (os_name, os_version) = match win_reg::open_read(
            HKEY_LOCAL_MACHINE,
            r"SOFTWARE\Microsoft\Windows NT\CurrentVersion",
        ) {
            Some(key) => {
                let raw = key.raw();
                let product_name = win_reg::query_string(raw, "ProductName");
                let display_version = win_reg::query_string(raw, "DisplayVersion")
                    .or_else(|| win_reg::query_string(raw, "ReleaseId"));
                let major = win_reg::query_u32(raw, "CurrentMajorVersionNumber");
                let minor = win_reg::query_u32(raw, "CurrentMinorVersionNumber");
                let current_version = win_reg::query_string(raw, "CurrentVersion");
                let build = win_reg::query_string(raw, "CurrentBuildNumber")
                    .or_else(|| win_reg::query_string(raw, "CurrentBuild"));
                format_windows_os_name_and_version(
                    product_name.as_deref(),
                    display_version.as_deref(),
                    major,
                    minor,
                    current_version.as_deref(),
                    build.as_deref(),
                )
            }
            None => (String::new(), String::new()),
        };

        let cpu_model = win_reg::open_read(
            HKEY_LOCAL_MACHINE,
            r"HARDWARE\DESCRIPTION\System\CentralProcessor\0",
        )
        .and_then(|key| win_reg::query_string(key.raw(), "ProcessorNameString"))
        .map(|s| s.trim().to_string())
        .unwrap_or_default();

        let ip_addresses = collect_windows_ipv4_addresses();
        (
            uptime,
            cpu_cores,
            mem_total_mb,
            os_name,
            os_version,
            cpu_model,
            ip_addresses,
        )
    })
    .await;

    if let Ok((uptime, cpu_cores, mem_total_mb, os_name, os_version, cpu_model, ip_addresses)) =
        probed
    {
        info.boot_uptime_secs = uptime;
        if cpu_cores > 0 {
            info.cpu_cores = cpu_cores;
        }
        if let Some(m) = mem_total_mb
            && m > 0
        {
            info.mem_total_mb = m;
        }
        if !os_name.is_empty() {
            info.os_name = os_name;
        }
        if !os_version.is_empty() {
            info.os_version = os_version;
        }
        if !cpu_model.is_empty() {
            info.cpu_model = cpu_model;
        }
        info.ip_addresses = ip_addresses;
    }
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
async fn populate_platform_host_info(info: &mut HostInfo) {
    #[cfg(unix)]
    {
        info.ip_addresses = tokio::task::spawn_blocking(collect_unix_ipv4_addresses)
            .await
            .unwrap_or_default();
    }
    #[cfg(not(unix))]
    {
        let _ = info;
    }
}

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

#[cfg(target_os = "windows")]
pub async fn sample_cpu() -> Option<CpuSample> {
    use windows_sys::Win32::Foundation::FILETIME;
    use windows_sys::Win32::System::Threading::GetSystemTimes;

    let mut idle_ft = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let mut kernel_ft = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    let mut user_ft = FILETIME {
        dwLowDateTime: 0,
        dwHighDateTime: 0,
    };
    if unsafe { GetSystemTimes(&mut idle_ft, &mut kernel_ft, &mut user_ft) } == 0 {
        return None;
    }
    // On Win32, `kernel_time` already includes `idle_time`.
    let idle = filetime_to_u64(idle_ft);
    let total = filetime_to_u64(kernel_ft).saturating_add(filetime_to_u64(user_ft));
    Some(CpuSample { total, idle })
}

#[cfg(not(any(target_os = "linux", target_os = "windows")))]
pub async fn sample_cpu() -> Option<CpuSample> {
    None
}

#[cfg(target_os = "windows")]
fn collect_windows_disks_sync(workspace_root: &Path) -> ((i64, i64), Vec<DiskPartitionInfo>) {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::Storage::FileSystem::{
        GetDiskFreeSpaceExW, GetDriveTypeW, GetLogicalDrives, GetVolumeInformationW,
    };
    use windows_sys::Win32::System::WindowsProgramming::DRIVE_FIXED;

    let ws_drive = normalize_windows_drive_root(workspace_root).or_else(|| {
        std::fs::canonicalize(workspace_root)
            .ok()
            .and_then(|p| normalize_windows_drive_root(&p))
    });

    let mask = unsafe { GetLogicalDrives() };
    let mut disks = Vec::new();
    for bit in 0u8..26u8 {
        if (mask & (1u32 << bit)) == 0 {
            continue;
        }
        let letter = (b'A' + bit) as char;
        let root_str = format!("{letter}:\\");
        let root_w: Vec<u16> = std::ffi::OsStr::new(&root_str)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        if unsafe { GetDriveTypeW(root_w.as_ptr()) } != DRIVE_FIXED {
            continue;
        }
        let mut free_avail: u64 = 0;
        let mut total_bytes: u64 = 0;
        let mut total_free: u64 = 0;
        if unsafe {
            GetDiskFreeSpaceExW(
                root_w.as_ptr(),
                &mut free_avail,
                &mut total_bytes,
                &mut total_free,
            )
        } == 0
            || total_bytes == 0
        {
            continue;
        }
        let mut fs_buf = [0u16; 64];
        let fs_type = if unsafe {
            GetVolumeInformationW(
                root_w.as_ptr(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                fs_buf.as_mut_ptr(),
                fs_buf.len() as u32,
            )
        } != 0
        {
            decode_utf16_nul_terminated(&fs_buf)
        } else {
            String::new()
        };
        if let Some(entry) = build_windows_disk_partition(
            letter,
            &fs_type,
            total_bytes,
            total_free,
            ws_drive.as_deref(),
        ) {
            disks.push(entry);
        }
    }
    disks.sort_by(|a, b| a.name.cmp(&b.name));

    let ws_pair = disks
        .iter()
        .find(|d| d.is_workspace)
        .or_else(|| disks.first())
        .map(|d| (d.total_mb, d.used_mb))
        .or_else(|| {
            let wide: Vec<u16> = workspace_root
                .as_os_str()
                .encode_wide()
                .chain(std::iter::once(0))
                .collect();
            let mut free_avail: u64 = 0;
            let mut total_bytes: u64 = 0;
            let mut total_free: u64 = 0;
            if unsafe {
                GetDiskFreeSpaceExW(
                    wide.as_ptr(),
                    &mut free_avail,
                    &mut total_bytes,
                    &mut total_free,
                )
            } != 0
                && total_bytes > 0
            {
                const MIB: u64 = 1024 * 1024;
                let total_mb = (total_bytes / MIB).min(i64::MAX as u64) as i64;
                let free_mb = (total_free / MIB).min(i64::MAX as u64) as i64;
                Some((total_mb, total_mb.saturating_sub(free_mb).max(0)))
            } else {
                None
            }
        })
        .unwrap_or((102400, 1024));

    (ws_pair, disks)
}

const DISK_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

async fn await_disk_probe_with_timeout<T, Fut>(
    timeout: Duration,
    label: &'static str,
    fut: Fut,
    fallback: T,
) -> T
where
    Fut: std::future::Future<Output = Result<T, tokio::task::JoinError>>,
{
    match tokio::time::timeout(timeout, fut).await {
        Ok(Ok(val)) => val,
        Ok(Err(join_err)) => {
            tracing::warn!(
                probe = label,
                error = %join_err,
                "disk probe blocking task failed; degrading to fallback"
            );
            fallback
        }
        Err(_) => {
            tracing::warn!(
                probe = label,
                timeout_ms = timeout.as_millis() as u64,
                "disk probe timed out; degrading to fallback"
            );
            fallback
        }
    }
}

async fn collect_mem_and_disks(workspace_root: &Path) -> (f64, i64, i64, Vec<DiskPartitionInfo>) {
    #[cfg(target_os = "windows")]
    {
        let _ = tokio::fs::create_dir_all(workspace_root).await;
        let ws_root = workspace_root.to_path_buf();
        let (mem_usage_pct, (disk_total_mb, disk_used_mb), disks) = await_disk_probe_with_timeout(
            DISK_PROBE_TIMEOUT,
            "windows_metrics_and_disks",
            tokio::task::spawn_blocking(move || {
                let mem_pct = read_windows_memory_stats()
                    .map(|(pct, _)| pct)
                    .unwrap_or(0.0);
                let (ws_pair, disks) = collect_windows_disks_sync(&ws_root);
                (mem_pct, ws_pair, disks)
            }),
            (0.0, (102400, 1024), Vec::new()),
        )
        .await;
        (mem_usage_pct, disk_total_mb, disk_used_mb, disks)
    }

    #[cfg(not(target_os = "windows"))]
    {
        let mem_usage_pct = read_mem_usage_pct().await.unwrap_or(0.0);
        let (ws_pair, disks) = read_disk_info(workspace_root).await;
        let (disk_total_mb, disk_used_mb) = ws_pair.unwrap_or((102400, 1024));
        (mem_usage_pct, disk_total_mb, disk_used_mb, disks)
    }
}

pub async fn sample_cpu_usage_pct_shared(prev_cpu: &tokio::sync::Mutex<Option<CpuSample>>) -> f64 {
    let Some(curr) = sample_cpu().await else {
        return 0.0;
    };
    let mut guard = prev_cpu.lock().await;
    let pct = compute_cpu_usage_pct(*guard, curr);
    *guard = Some(curr);
    pct
}

pub async fn collect_host_metrics_with_shared_cpu(
    workspace_root: &Path,
    prev_cpu: &tokio::sync::Mutex<Option<CpuSample>>,
) -> HostMetrics {
    let cpu_usage_pct = sample_cpu_usage_pct_shared(prev_cpu).await;
    let (mem_usage_pct, disk_total_mb, disk_used_mb, disks) =
        collect_mem_and_disks(workspace_root).await;
    HostMetrics {
        cpu_usage_pct,
        mem_usage_pct,
        disk_total_mb,
        disk_used_mb,
        disks,
    }
}

pub async fn collect_host_metrics(
    workspace_root: &Path,
    prev_cpu: &mut Option<CpuSample>,
) -> HostMetrics {
    let cpu_usage_pct = if let Some(curr) = sample_cpu().await {
        let pct = compute_cpu_usage_pct(*prev_cpu, curr);
        *prev_cpu = Some(curr);
        pct
    } else {
        0.0
    };
    let (mem_usage_pct, disk_total_mb, disk_used_mb, disks) =
        collect_mem_and_disks(workspace_root).await;
    HostMetrics {
        cpu_usage_pct,
        mem_usage_pct,
        disk_total_mb,
        disk_used_mb,
        disks,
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
#[derive(Debug, Clone, PartialEq, Eq)]
struct LinuxMountEntry {
    major: u32,
    minor: u32,
    mount_point: String,
    fs_type: String,
    source: String,
}

#[cfg(any(target_os = "linux", test))]
fn is_virtual_or_remote_fs(fs_type: &str) -> bool {
    if fs_type == "fuse" || fs_type.starts_with("fuse.") {
        return true;
    }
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
            | "selinuxfs"
            | "configfs"
            | "fusectl"
            | "devpts"
            | "iso9660"
            | "erofs"
            | "resctrl"
            | "rootfs"
            | "9p"
            | "drvfs"
            | "virtiofs"
            | "vboxsf"
            | "vmhgfs"
            | "prl_fs"
            | "gpfs"
            | "ocfs2"
            | "beegfs"
            | "panfs"
            | "nfs"
            | "nfs3"
            | "nfs4"
            | "nfsd"
            | "cifs"
            | "smb3"
            | "smbfs"
            | "sshfs"
            | "glusterfs"
            | "ceph"
            | "afs"
            | "ncpfs"
            | "lustre"
            | "davfs"
            | "binfmt_misc"
            | "rpc_pipefs"
    )
}

#[cfg(any(target_os = "linux", test))]
fn is_remote_mount_source(source: &str) -> bool {
    let s = source.trim();
    s.starts_with("//") || (!s.starts_with('/') && s.contains(':'))
}

#[cfg(any(target_os = "linux", test))]
fn unescape_proc_mount_path(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'\\'
            && i + 3 < bytes.len()
            && (b'0'..=b'7').contains(&bytes[i + 1])
            && (b'0'..=b'7').contains(&bytes[i + 2])
            && (b'0'..=b'7').contains(&bytes[i + 3])
        {
            let val =
                ((bytes[i + 1] - b'0') << 6) | ((bytes[i + 2] - b'0') << 3) | (bytes[i + 3] - b'0');
            out.push(val);
            i += 4;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&out).to_string()
}

#[cfg(any(target_os = "linux", test))]
fn linux_dev_major_minor(dev: u64) -> (u32, u32) {
    let major = (((dev >> 8) & 0x0000_0fff) | ((dev >> 32) & !0x0000_0fff)) as u32;
    let minor = ((dev & 0x0000_00ff) | ((dev >> 12) & !0x0000_00ff)) as u32;
    (major, minor)
}

#[cfg(any(target_os = "linux", test))]
fn parse_proc_mountinfo_entries(content: &str) -> Vec<LinuxMountEntry> {
    let mut out = Vec::new();
    for line in content.lines() {
        let Some((left, right)) = line.split_once(" - ") else {
            continue;
        };
        let left_cols: Vec<&str> = left.split_whitespace().collect();
        let right_cols: Vec<&str> = right.split_whitespace().collect();
        if left_cols.len() < 5 || right_cols.len() < 2 {
            continue;
        }
        let Some((maj_s, min_s)) = left_cols[2].split_once(':') else {
            continue;
        };
        let (Ok(major), Ok(minor)) = (maj_s.parse::<u32>(), min_s.parse::<u32>()) else {
            continue;
        };
        let mount_point = unescape_proc_mount_path(left_cols[4]);
        let fs_type = right_cols[0].to_string();
        let source = unescape_proc_mount_path(right_cols[1]);
        out.push(LinuxMountEntry {
            major,
            minor,
            mount_point,
            fs_type,
            source,
        });
    }
    out
}

#[cfg(any(target_os = "linux", test))]
fn resolve_mount_point_for_path(
    path: &Path,
    dev_mm: Option<(u32, u32)>,
    mounts: &[LinuxMountEntry],
) -> Option<String> {
    let path_str = path.to_string_lossy();
    let matches_prefix = |mp: &str| {
        if mp == "/" {
            path_str.starts_with('/')
        } else {
            path_str == mp
                || path_str
                    .strip_prefix(mp)
                    .is_some_and(|rest| rest.starts_with('/'))
        }
    };

    if let Some((major, minor)) = dev_mm
        && let Some(found) = mounts
            .iter()
            .filter(|m| m.major == major && m.minor == minor && matches_prefix(&m.mount_point))
            .max_by_key(|m| m.mount_point.len())
    {
        return Some(found.mount_point.clone());
    }

    mounts
        .iter()
        .filter(|m| matches_prefix(&m.mount_point))
        .max_by_key(|m| m.mount_point.len())
        .map(|m| m.mount_point.clone())
}

#[cfg(any(target_os = "linux", test))]
fn select_linux_local_mounts(
    mounts: &[LinuxMountEntry],
    ws_mount: Option<&str>,
) -> Vec<LinuxMountEntry> {
    use std::collections::BTreeMap;

    let mut by_source: BTreeMap<String, (bool, LinuxMountEntry)> = BTreeMap::new();
    for entry in mounts {
        if is_virtual_or_remote_fs(&entry.fs_type) || is_remote_mount_source(&entry.source) {
            continue;
        }
        if entry.mount_point.starts_with("/usr/lib/wsl/")
            || entry.mount_point.starts_with("/usr/src/linux-headers")
        {
            continue;
        }
        let is_workspace = ws_mount.is_some_and(|w| w == entry.mount_point);
        let replace = match by_source.get(&entry.source) {
            None => true,
            Some((existing_is_ws, existing)) => {
                !existing_is_ws
                    && (is_workspace
                        || (entry.mount_point.len(), &entry.mount_point)
                            < (existing.mount_point.len(), &existing.mount_point))
            }
        };
        if replace {
            by_source.insert(entry.source.clone(), (is_workspace, entry.clone()));
        }
    }

    let mut selected: Vec<LinuxMountEntry> = by_source.into_values().map(|(_, e)| e).collect();
    selected.sort_by(|a, b| a.mount_point.cmp(&b.mount_point));
    selected
}

#[cfg(not(windows))]
async fn read_disk_info(workspace_root: &Path) -> (Option<(i64, i64)>, Vec<DiskPartitionInfo>) {
    let _ = tokio::fs::create_dir_all(workspace_root).await;
    #[cfg(unix)]
    {
        let ws_root = workspace_root.to_path_buf();
        await_disk_probe_with_timeout(
            DISK_PROBE_TIMEOUT,
            "linux_read_disk_info",
            tokio::task::spawn_blocking(move || {
                let ws_pair = statvfs_path_mb(&ws_root).map(|(t, u, _)| (t, u));
                #[cfg(target_os = "linux")]
                let partitions = {
                    use std::os::unix::fs::MetadataExt;
                    let dev_mm = std::fs::metadata(&ws_root)
                        .ok()
                        .map(|m| linux_dev_major_minor(m.dev()));
                    let canonical_ws =
                        std::fs::canonicalize(&ws_root).unwrap_or_else(|_| ws_root.clone());
                    let mountinfo =
                        std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
                    let mounts = parse_proc_mountinfo_entries(&mountinfo);
                    let ws_mount = resolve_mount_point_for_path(&canonical_ws, dev_mm, &mounts);
                    let selected = select_linux_local_mounts(&mounts, ws_mount.as_deref());
                    let mut parts = Vec::with_capacity(selected.len());
                    for m in selected {
                        if let Some((total_mb, used_mb, _)) =
                            statvfs_path_mb(Path::new(&m.mount_point))
                            && total_mb > 0
                        {
                            let is_workspace = ws_mount.as_deref() == Some(m.mount_point.as_str());
                            parts.push(DiskPartitionInfo {
                                name: m.mount_point.clone(),
                                mount_point: m.mount_point,
                                fs_type: m.fs_type,
                                total_mb,
                                used_mb: used_mb.max(0),
                                is_workspace,
                            });
                        }
                    }
                    parts
                };
                #[cfg(not(target_os = "linux"))]
                let partitions = Vec::new();
                (ws_pair, partitions)
            }),
            (None, Vec::new()),
        )
        .await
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
        await_disk_probe_with_timeout(
            DISK_PROBE_TIMEOUT,
            "unix_probe_path_disk_mb",
            tokio::task::spawn_blocking(move || {
                let (total_mb, _used_mb, available_mb) = statvfs_path_mb(&probe_target)?;
                #[cfg(target_os = "linux")]
                let mount_point = {
                    use std::os::unix::fs::MetadataExt;
                    let dev_mm = std::fs::metadata(&probe_target)
                        .ok()
                        .map(|m| linux_dev_major_minor(m.dev()));
                    let canonical = std::fs::canonicalize(&probe_target)
                        .unwrap_or_else(|_| probe_target.clone());
                    let mountinfo =
                        std::fs::read_to_string("/proc/self/mountinfo").unwrap_or_default();
                    let mounts = parse_proc_mountinfo_entries(&mountinfo);
                    resolve_mount_point_for_path(&canonical, dev_mm, &mounts)
                        .unwrap_or_else(|| canonical.to_string_lossy().to_string())
                };
                #[cfg(not(target_os = "linux"))]
                let mount_point = probe_target.to_string_lossy().to_string();
                Some((total_mb.max(0), available_mb.max(0), mount_point))
            }),
            None,
        )
        .await
    }

    #[cfg(target_os = "windows")]
    {
        await_disk_probe_with_timeout(
            DISK_PROBE_TIMEOUT,
            "windows_probe_path_disk_mb",
            tokio::task::spawn_blocking(move || {
                use std::os::windows::ffi::OsStrExt;
                use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;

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
                const MIB: u64 = 1024 * 1024;
                let total_mb = (total_bytes / MIB).min(i64::MAX as u64) as i64;
                let available_mb = (free_avail / MIB).min(i64::MAX as u64) as i64;
                let mount_point = normalize_windows_drive_root(&probe_target)
                    .or_else(|| {
                        std::fs::canonicalize(&probe_target)
                            .ok()
                            .and_then(|p| normalize_windows_drive_root(&p))
                    })
                    .map(|d| format!(r"{d}\"))
                    .unwrap_or_else(|| {
                        let s = probe_target.to_string_lossy();
                        s.strip_prefix(r"\\?\").unwrap_or(&s).to_string()
                    });
                Some((total_mb, available_mb, mount_point))
            }),
            None,
        )
        .await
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

    #[test]
    fn compute_cpu_usage_pct_handles_baseline_delta_and_saturation() {
        assert_eq!(
            compute_cpu_usage_pct(
                None,
                CpuSample {
                    total: 1000,
                    idle: 700
                }
            ),
            0.0
        );
        assert_eq!(
            compute_cpu_usage_pct(
                Some(CpuSample {
                    total: 1000,
                    idle: 700
                }),
                CpuSample {
                    total: 2000,
                    idle: 1450
                }
            ),
            25.0
        );
        assert_eq!(
            compute_cpu_usage_pct(
                Some(CpuSample {
                    total: 100,
                    idle: 50
                }),
                CpuSample {
                    total: 200,
                    idle: 150
                }
            ),
            0.0
        );
        assert_eq!(
            compute_cpu_usage_pct(
                Some(CpuSample {
                    total: 100,
                    idle: 50
                }),
                CpuSample {
                    total: 200,
                    idle: 50
                }
            ),
            100.0
        );
        assert_eq!(
            compute_cpu_usage_pct(
                Some(CpuSample {
                    total: 500,
                    idle: 200
                }),
                CpuSample {
                    total: 400,
                    idle: 100
                }
            ),
            0.0
        );
    }

    #[test]
    fn windows_utf16_and_os_format_helpers_work_on_all_platforms() {
        let units = [
            b'N' as u16,
            b'T' as u16,
            b'F' as u16,
            b'S' as u16,
            0,
            b'X' as u16,
        ];
        assert_eq!(decode_utf16_nul_terminated(&units), "NTFS");

        let mut raw = Vec::new();
        for ch in "Hello\0Ignored".encode_utf16() {
            raw.extend_from_slice(&ch.to_le_bytes());
        }
        raw.push(0xAA);
        assert_eq!(parse_utf16_reg_string(&raw), "Hello");

        let (w10_name, w10_ver) = format_windows_os_name_and_version(
            Some("Windows 10 Pro"),
            Some("22H2"),
            Some(10),
            Some(0),
            Some("6.3"),
            Some("19045"),
        );
        assert_eq!(w10_name, "Microsoft Windows 10 Pro");
        assert_eq!(w10_ver, "10.0.19045 (Build 19045)");

        let (w11_name, w11_ver) = format_windows_os_name_and_version(
            Some("Windows 10 Pro"),
            Some("24H2"),
            Some(10),
            Some(0),
            Some("6.3"),
            Some("26100"),
        );
        assert_eq!(w11_name, "Microsoft Windows 11 Pro");
        assert_eq!(w11_ver, "10.0.26100 (Build 26100)");

        let (fallback_name, fallback_ver) =
            format_windows_os_name_and_version(None, None, None, None, None, Some("22631"));
        assert_eq!(fallback_name, "Windows");
        assert_eq!(fallback_ver, "Build 22631");
    }

    #[test]
    fn windows_drive_and_partition_helpers_normalize_and_mark_workspace() {
        assert_eq!(
            normalize_windows_drive_root(Path::new(r"\\?\c:\work\ws")).as_deref(),
            Some("C:")
        );
        assert_eq!(
            normalize_windows_drive_root(Path::new(r"d:\data")).as_deref(),
            Some("D:")
        );
        assert_eq!(normalize_windows_drive_root(Path::new("/mnt/c")), None);

        let part = build_windows_disk_partition(
            'c',
            "NTFS",
            512 * 1024 * 1024 * 1024,
            384 * 1024 * 1024 * 1024,
            Some("C:"),
        )
        .expect("partition");
        assert_eq!(part.name, "C:");
        assert_eq!(part.mount_point, "C:\\");
        assert_eq!(part.fs_type, "NTFS");
        assert_eq!(part.total_mb, 524_288);
        assert_eq!(part.used_mb, 131_072);
        assert!(part.is_workspace);
        assert!(build_windows_disk_partition('e', "NTFS", 0, 0, None).is_none());
    }

    #[test]
    fn linux_mountinfo_helpers_unescape_resolve_and_filter_local_mounts() {
        assert_eq!(
            unescape_proc_mount_path(r"/mnt/my\040disk\011a\134b"),
            "/mnt/my disk\ta\\b"
        );
        assert_eq!(linux_dev_major_minor(0x830), (8, 48));
        assert_eq!(linux_dev_major_minor(0x10_0100), (1, 256));

        let sample = "\
81 85 0:34 / /mnt/wsl rw,relatime - tmpfs none rw
82 85 0:36 / /usr/lib/wsl/drivers ro,relatime - 9p drivers ro
80 85 8:16 /linux-headers /usr/src/linux-headers-6.18.58.1 ro,relatime - ext4 /dev/sdb ro
85 69 8:48 / / rw,relatime - ext4 /dev/sdd rw
87 86 8:48 / /mnt/wslg/distro ro,relatime - ext4 /dev/sdd rw
90 85 8:64 / /data\\040store rw,relatime - ext4 /dev/sde rw
91 85 0:45 / /mnt/nfs rw,relatime - nfs4 server:/export rw
92 85 0:46 / /mnt/smb rw,relatime - cifs //srv/share rw
93 85 0:47 / /var/lib/docker/overlay2/abc rw - overlay overlay rw
94 85 0:48 / /mnt/unc rw - ext4 //filesrv/share rw
95 85 0:49 / /mnt/colons rw - ext4 10.0.0.5:/vol rw
96 85 0:50 / /mnt/win rw - ext4 C:\\ rw
97 85 0:51 / /mnt/fuse_plain rw - fuse custom rw
98 85 0:52 / /mnt/ossfs rw - fuse.ossfs oss://bucket rw
99 85 0:53 / /mnt/juicefs rw - fuse.juicefs JuiceFS:vol rw
100 85 0:54 / /mnt/gcs rw - fuse.gcsfuse bucket rw
101 85 0:55 / /mnt/cephf rw - fuse.ceph-fuse ceph rw
102 85 0:56 / /mnt/appimg rw - fuse.AppImage App.AppImage rw
103 85 8:80 / /mnt/ntfs rw - fuseblk /dev/sdb1 rw
104 85 8:96 / /mnt/bypath rw - ext4 /dev/disk/by-path/pci-0000:00:1f.2-ata-1-part1 rw
105 85 0:57 / /mnt/drvfs rw - drvfs D:\\ rw
106 85 0:58 / /mnt/virtiofs rw - virtiofs share rw
107 85 0:59 / /mnt/vboxsf rw - vboxsf share rw
108 85 0:60 / /mnt/vmhgfs rw - vmhgfs .host:/ rw
109 85 0:61 / /mnt/prlfs rw - prl_fs Home rw
110 85 0:62 / /mnt/gpfs rw - gpfs /dev/gpfs0 rw
111 85 0:63 / /mnt/ocfs2 rw - ocfs2 /dev/ocfs0 rw
112 85 0:64 / /mnt/beegfs rw - beegfs beegfs_nodev rw
113 85 0:65 / /mnt/panfs rw - panfs panfs://cluster rw
114 85 0:66 / /mnt/nfs3 rw - nfs3 /dev/null rw
115 85 0:67 / /proc/fs/nfsd rw - nfsd nfsd rw
116 85 0:68 / /sys/fs/selinux rw - selinuxfs selinuxfs rw
117 85 0:69 / /mnt/erofs rw - erofs /dev/loop0 rw
118 85 0:70 / /sys/fs/resctrl rw - resctrl resctrl rw
";
        let mounts = parse_proc_mountinfo_entries(sample);
        assert_eq!(
            resolve_mount_point_for_path(Path::new("/data store/ws"), Some((8, 64)), &mounts)
                .as_deref(),
            Some("/data store")
        );
        assert_eq!(
            resolve_mount_point_for_path(Path::new("/var/tmp"), Some((8, 48)), &mounts).as_deref(),
            Some("/")
        );

        let selected = select_linux_local_mounts(&mounts, Some("/mnt/wslg/distro"));
        let selected_mps: Vec<&str> = selected.iter().map(|m| m.mount_point.as_str()).collect();
        assert_eq!(
            selected_mps,
            vec![
                "/data store",
                "/mnt/bypath",
                "/mnt/ntfs",
                "/mnt/wslg/distro"
            ]
        );

        let selected_root = select_linux_local_mounts(&mounts, Some("/"));
        let selected_root_mps: Vec<&str> = selected_root
            .iter()
            .map(|m| m.mount_point.as_str())
            .collect();
        assert_eq!(
            selected_root_mps,
            vec!["/", "/data store", "/mnt/bypath", "/mnt/ntfs"]
        );
    }

    #[tokio::test]
    async fn await_disk_probe_with_timeout_degrades_on_timeout_and_join_error() {
        let timed_out = await_disk_probe_with_timeout(
            Duration::from_millis(30),
            "test_timeout",
            tokio::spawn(async {
                tokio::time::sleep(Duration::from_millis(250)).await;
                42u32
            }),
            7u32,
        )
        .await;
        assert_eq!(timed_out, 7u32);

        let joined_err = await_disk_probe_with_timeout(
            Duration::from_millis(500),
            "test_join_err",
            tokio::spawn(async {
                panic!("boom");
                #[allow(unreachable_code)]
                0u32
            }),
            9u32,
        )
        .await;
        assert_eq!(joined_err, 9u32);
    }

    #[tokio::test]
    async fn collect_host_metrics_with_shared_cpu_updates_sample_without_holding_lock() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let prev_cpu = tokio::sync::Mutex::new(None);
        let _m1 = collect_host_metrics_with_shared_cpu(tmp.path(), &prev_cpu).await;
        assert!(prev_cpu.try_lock().is_ok());
        #[cfg(target_os = "linux")]
        assert!(prev_cpu.lock().await.is_some());
    }

    #[tokio::test]
    async fn collects_host_info_basic_fields() {
        let info = collect_host_info_once().await;
        assert!(!info.os_family.is_empty());
        assert!(!info.arch.is_empty());
        assert!(!info.agent_version.is_empty());
        assert!(info.supports_idle_inplace_upgrade);
        assert!(info.cpu_cores >= 1);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn linux_native_metrics_host_info_and_git_version_cache_work() {
        let tmp = tempfile::tempdir().expect("tempdir");
        let mut prev_cpu = None;
        let metrics = collect_host_metrics(tmp.path(), &mut prev_cpu).await;
        assert!(prev_cpu.is_some());
        assert!(metrics.disk_total_mb > 0);
        assert!(!metrics.disks.is_empty());

        let (total_mb, avail_mb, mount_point) = probe_path_disk_mb(Path::new("/"))
            .await
            .expect("probe root disk");
        assert!(total_mb > 0);
        assert!(avail_mb <= total_mb);
        assert_eq!(mount_point, "/");

        let info = collect_host_info_once().await;
        assert!(!info.hostname.is_empty() && info.hostname != "unknown-host");
        assert!(!info.os_name.is_empty());
        assert!(info.mem_total_mb > 0);
        assert!(info.boot_uptime_secs > 0);
        for raw_ip in &info.ip_addresses {
            let ip: std::net::Ipv4Addr = raw_ip.parse().expect("valid ipv4");
            assert!(!ip.is_loopback() && !ip.is_link_local() && !ip.is_unspecified());
        }

        let gv1 = read_git_version().await;
        let gv2 = read_git_version().await;
        assert_eq!(gv1, gv2);
    }
}
