#[cfg(target_os = "linux")]
use std::path::Path;
use std::{
    collections::HashMap,
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};
#[cfg(any(target_os = "windows", target_os = "linux"))]
use std::{
    net::{SocketAddr, TcpStream},
    process::Command,
};

pub fn normalize_http_proxy_url(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_matches(|c| c == '"' || c == '\'').trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some((scheme, _rest)) = trimmed.split_once("://") {
        let low = scheme.trim().to_ascii_lowercase();
        if low == "http" || low == "https" {
            return Some(trimmed.trim_end_matches('/').to_string());
        }
        // Reqwest in this workspace enables rustls HTTP(S) without socks feature.
        return None;
    }
    Some(format!("http://{}", trimmed.trim_end_matches('/')))
}

pub fn extract_scheme_and_host(url: &str) -> (&'static str, String) {
    let trimmed = url.trim();
    let lower = trimmed.to_ascii_lowercase();
    let scheme = if lower.starts_with("https://") {
        "https"
    } else {
        "http"
    };
    let without_scheme = trimmed
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or(trimmed);
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim();
    let authority = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if let Some(bracketed) = authority.strip_prefix('[') {
        if let Some((host, _)) = bracketed.split_once(']') {
            return (scheme, host.trim().to_ascii_lowercase());
        }
    }
    if let Some((h, port_str)) = authority.rsplit_once(':') {
        if port_str.parse::<u16>().is_ok() {
            return (scheme, h.trim().to_ascii_lowercase());
        }
    }
    (scheme, authority.trim().to_ascii_lowercase())
}

pub fn is_loopback_host(host: &str) -> bool {
    let clean = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    if clean == "localhost" {
        return true;
    }
    if let Ok(ip) = clean.parse::<IpAddr>() {
        return ip.is_loopback();
    }
    false
}

pub fn is_local_or_private_host(host: &str) -> bool {
    let clean = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if clean.is_empty() {
        return false;
    }
    if clean == "localhost" || clean.ends_with(".local") || clean.ends_with(".localhost") {
        return true;
    }
    if let Ok(ip) = clean.parse::<IpAddr>() {
        return match ip {
            IpAddr::V4(v4) => is_private_or_local_v4(v4),
            IpAddr::V6(v6) => is_private_or_local_v6(v6),
        };
    }
    false
}

fn is_private_or_local_v4(v4: Ipv4Addr) -> bool {
    v4.is_loopback() || v4.is_private() || v4.is_link_local() || v4.is_unspecified()
}

fn is_private_or_local_v6(v6: Ipv6Addr) -> bool {
    let seg0 = v6.segments()[0];
    let is_unique_local = (seg0 & 0xfe00) == 0xfc00;
    let is_link_local = (seg0 & 0xffc0) == 0xfe80;
    v6.is_loopback() || v6.is_unspecified() || is_unique_local || is_link_local
}

fn ip_matches_cidr(ip: IpAddr, cidr: &str) -> bool {
    let Some((net_raw, prefix_raw)) = cidr.split_once('/') else {
        return false;
    };
    let Ok(prefix) = prefix_raw.trim().parse::<u32>() else {
        return false;
    };
    let net_clean = net_raw.trim().trim_start_matches('[').trim_end_matches(']');
    let Ok(net_ip) = net_clean.parse::<IpAddr>() else {
        return false;
    };
    match (ip, net_ip) {
        (IpAddr::V4(ip4), IpAddr::V4(net4)) if prefix <= 32 => {
            let mask = if prefix == 0 {
                0u32
            } else {
                !0u32 << (32 - prefix)
            };
            (u32::from(ip4) & mask) == (u32::from(net4) & mask)
        }
        (IpAddr::V6(ip6), IpAddr::V6(net6)) if prefix <= 128 => {
            let mask = if prefix == 0 {
                0u128
            } else {
                !0u128 << (128 - prefix)
            };
            (u128::from(ip6) & mask) == (u128::from(net6) & mask)
        }
        _ => false,
    }
}

pub fn host_matches_bypass_list(host: &str, bypass_raw: &str) -> bool {
    let host_clean = host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .to_ascii_lowercase();
    if host_clean.is_empty() {
        return false;
    }
    for raw_entry in bypass_raw.split([',', ';']) {
        let entry = raw_entry.trim().to_ascii_lowercase();
        if entry.is_empty() {
            continue;
        }
        if entry == "*" {
            return true;
        }
        if entry == "<local>" {
            if !host_clean.contains('.') || is_local_or_private_host(&host_clean) {
                return true;
            }
            continue;
        }
        if entry.contains('/') {
            if let Ok(ip) = host_clean.parse::<IpAddr>() {
                if ip_matches_cidr(ip, &entry) {
                    return true;
                }
            }
            continue;
        }
        let entry_host = entry
            .rsplit_once(':')
            .and_then(|(h, p)| p.parse::<u16>().ok().map(|_| h))
            .unwrap_or(&entry);
        if let Some(prefix) = entry_host.strip_suffix(".*") {
            if host_clean.starts_with(prefix) && host_clean[prefix.len()..].starts_with('.') {
                return true;
            }
            continue;
        }
        if let Some(prefix) = entry_host.strip_suffix('*') {
            if !prefix.is_empty() && host_clean.starts_with(prefix) {
                return true;
            }
            continue;
        }
        if let Some(suffix) = entry_host.strip_prefix("*.") {
            if host_clean == suffix || host_clean.ends_with(&format!(".{suffix}")) {
                return true;
            }
            continue;
        }
        if let Some(suffix) = entry_host.strip_prefix('.') {
            if host_clean == suffix || host_clean.ends_with(&format!(".{suffix}")) {
                return true;
            }
            continue;
        }
        if host_clean == entry_host {
            return true;
        }
    }
    false
}

pub fn parse_windows_proxy_server(raw: &str, target_scheme: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if !trimmed.contains('=') {
        return normalize_http_proxy_url(trimmed);
    }
    let mut http_entry = None;
    let mut https_entry = None;
    for part in trimmed.split([';', ',']) {
        let part = part.trim();
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        if key == "https" && https_entry.is_none() {
            https_entry = normalize_http_proxy_url(v);
        } else if key == "http" && http_entry.is_none() {
            http_entry = normalize_http_proxy_url(v);
        }
    }
    if target_scheme.eq_ignore_ascii_case("https") {
        https_entry.or(http_entry)
    } else {
        http_entry.or(https_entry)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EnvProxyDecision {
    Use(String),
    Bypass,
    Unset,
}

fn extract_etc_environment_vars(
    content: &str,
    target_scheme: &str,
) -> (Option<String>, Option<String>) {
    let mut http_proxy = None;
    let mut https_proxy = None;
    let mut all_proxy = None;
    let mut no_proxy = None;

    for raw_line in content.lines() {
        let mut line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(rest) = line.strip_prefix("export ") {
            line = rest.trim();
        }
        let Some((key, val_raw)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        let val = val_raw
            .trim()
            .trim_matches(|c| c == '"' || c == '\'')
            .trim();
        if val.is_empty() {
            continue;
        }
        match key {
            "HTTPS_PROXY" | "https_proxy" if https_proxy.is_none() => {
                https_proxy = normalize_http_proxy_url(val);
            }
            "HTTP_PROXY" | "http_proxy" if http_proxy.is_none() => {
                http_proxy = normalize_http_proxy_url(val);
            }
            "ALL_PROXY" | "all_proxy" if all_proxy.is_none() => {
                all_proxy = normalize_http_proxy_url(val);
            }
            "NO_PROXY" | "no_proxy" if no_proxy.is_none() => {
                no_proxy = Some(val.to_string());
            }
            _ => {}
        }
    }

    let picked = if target_scheme.eq_ignore_ascii_case("https") {
        https_proxy.or(http_proxy).or(all_proxy)
    } else {
        http_proxy.or(all_proxy).or(https_proxy)
    };
    (picked, no_proxy)
}

pub fn parse_etc_environment_proxy(
    content: &str,
    target_scheme: &str,
) -> Option<(String, Option<String>)> {
    let (picked, no_proxy) = extract_etc_environment_vars(content, target_scheme);
    picked.map(|p| (p, no_proxy))
}

#[cfg(target_os = "linux")]
fn parse_etc_environment_decision(
    content: &str,
    target_scheme: &str,
    target_host: &str,
) -> EnvProxyDecision {
    let (picked, no_proxy) = extract_etc_environment_vars(content, target_scheme);
    if let Some(ref bypass) = no_proxy {
        if host_matches_bypass_list(target_host, bypass) {
            return EnvProxyDecision::Bypass;
        }
    }
    match picked {
        Some(p) => EnvProxyDecision::Use(p),
        None => EnvProxyDecision::Unset,
    }
}

fn detect_env_proxy_from<F>(get_var: F, target_scheme: &str, target_host: &str) -> EnvProxyDecision
where
    F: Fn(&str) -> Option<String>,
{
    for np_key in ["NO_PROXY", "no_proxy"] {
        if let Some(bypass) = get_var(np_key) {
            if host_matches_bypass_list(target_host, &bypass) {
                return EnvProxyDecision::Bypass;
            }
        }
    }
    let keys: &[&str] = if target_scheme.eq_ignore_ascii_case("https") {
        &[
            "HTTPS_PROXY",
            "https_proxy",
            "HTTP_PROXY",
            "http_proxy",
            "ALL_PROXY",
            "all_proxy",
        ]
    } else {
        &[
            "HTTP_PROXY",
            "http_proxy",
            "HTTPS_PROXY",
            "https_proxy",
            "ALL_PROXY",
            "all_proxy",
        ]
    };
    for k in keys {
        if let Some(val) = get_var(k) {
            if let Some(normalized) = normalize_http_proxy_url(&val) {
                return EnvProxyDecision::Use(normalized);
            }
        }
    }
    EnvProxyDecision::Unset
}

fn detect_env_proxy(target_scheme: &str, target_host: &str) -> EnvProxyDecision {
    detect_env_proxy_from(|k| std::env::var(k).ok(), target_scheme, target_host)
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
fn tcp_reachable(host: &str, port: u16) -> bool {
    let Ok(ip) = host.parse::<IpAddr>() else {
        return false;
    };
    TcpStream::connect_timeout(&SocketAddr::new(ip, port), Duration::from_millis(250)).is_ok()
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
fn parse_port_from_proxy_url(proxy_url: &str) -> (String, String, u16) {
    let (scheme, _host) = extract_scheme_and_host(proxy_url);
    let without_scheme = proxy_url
        .split_once("://")
        .map(|(_, r)| r)
        .unwrap_or(proxy_url);
    let authority = without_scheme.split('/').next().unwrap_or("");
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if let Some(bracketed) = host_port.strip_prefix('[') {
        if let Some((h, rest)) = bracketed.split_once(']') {
            let port = rest
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(8080);
            return (scheme.to_string(), h.trim().to_string(), port);
        }
    }
    if let Some((h, p)) = host_port.rsplit_once(':') {
        if let Ok(port) = p.parse::<u16>() {
            return (scheme.to_string(), h.to_string(), port);
        }
    }
    (scheme.to_string(), host_port.to_string(), 8080)
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
fn is_proxy_reachable_if_loopback(proxy_url: &str) -> bool {
    let (_scheme, host, port) = parse_port_from_proxy_url(proxy_url);
    if !is_loopback_host(&host) {
        return true;
    }
    tcp_reachable("127.0.0.1", port) || tcp_reachable("::1", port) || tcp_reachable(&host, port)
}

pub fn parse_winhttp_proxy_output(
    text: &str,
    target_scheme: &str,
    target_host: &str,
) -> Option<String> {
    let mut server_val: Option<String> = None;
    let mut bypass_val: Option<String> = None;

    for line in text.lines() {
        let trimmed = line.trim();
        let Some((lhs, rhs)) = trimmed.split_once([':', '：']) else {
            continue;
        };
        let key = lhs.trim().to_ascii_lowercase();
        let val = rhs.trim();
        if val.is_empty() {
            continue;
        }
        if (key.contains("proxy server") || key.contains("代理服务器")) && server_val.is_none()
        {
            server_val = Some(val.to_string());
        } else if (key.contains("bypass") || key.contains("绕过")) && bypass_val.is_none() {
            bypass_val = Some(val.to_string());
        }
    }

    let server = server_val?;
    let server_low = server.to_ascii_lowercase();
    if server.contains('(')
        || server_low.contains("direct access")
        || server.contains("直接访问")
        || server.contains("没有代理")
    {
        return None;
    }

    if let Some(ref bypass) = bypass_val {
        let b_low = bypass.to_ascii_lowercase();
        if b_low != "(none)"
            && !bypass.contains("无")
            && host_matches_bypass_list(target_host, bypass)
        {
            return None;
        }
    }

    parse_windows_proxy_server(&server, target_scheme)
}

#[cfg(target_os = "windows")]
struct RegInternetSettings {
    proxy_url: Option<String>,
    has_auto_config: bool,
}

#[cfg(target_os = "windows")]
fn read_reg_internet_settings(
    reg_path: &str,
    target_scheme: &str,
    target_host: &str,
) -> Option<RegInternetSettings> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let out = Command::new("reg")
        .args(["query", reg_path])
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let proxy_url = parse_reg_internet_settings_output(&text, target_scheme, target_host);
    let has_auto_config = text.lines().any(|line| {
        let parts: Vec<&str> = line.split_whitespace().collect();
        parts.len() >= 3 && parts[0].eq_ignore_ascii_case("AutoConfigURL")
    });
    Some(RegInternetSettings {
        proxy_url,
        has_auto_config,
    })
}

#[cfg(any(target_os = "windows", target_os = "linux"))]
fn parse_reg_internet_settings_output(
    text: &str,
    target_scheme: &str,
    target_host: &str,
) -> Option<String> {
    let mut enabled = false;
    let mut server: Option<String> = None;
    let mut override_list: Option<String> = None;

    for line in text.lines() {
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 3 {
            continue;
        }
        let name = parts[0];
        let val = parts[2..].join(" ");
        if name.eq_ignore_ascii_case("ProxyEnable") {
            let v = val.trim().to_ascii_lowercase();
            enabled = v == "0x1" || v == "1";
        } else if name.eq_ignore_ascii_case("ProxyServer") {
            server = Some(val);
        } else if name.eq_ignore_ascii_case("ProxyOverride") {
            override_list = Some(val);
        }
    }

    if !enabled {
        return None;
    }
    if let Some(ref ov) = override_list {
        if host_matches_bypass_list(target_host, ov) {
            return None;
        }
    }
    server.and_then(|s| parse_windows_proxy_server(&s, target_scheme))
}

#[cfg(target_os = "windows")]
fn detect_pac_proxy_via_dotnet(target_url: &str) -> Option<String> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let script = "try { $u=[Uri]$env:TF_TARGET_URL; $p=[System.Net.WebRequest]::GetSystemWebProxy(); if ($p -and -not $p.IsBypassed($u)) { $pu=$p.GetProxy($u); if ($pu -and $pu.AbsoluteUri -ne $u.AbsoluteUri) { Write-Output $pu.AbsoluteUri } } } catch {}";
    let out = Command::new("powershell.exe")
        .args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("TF_TARGET_URL", target_url)
        .creation_flags(CREATE_NO_WINDOW)
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    normalize_http_proxy_url(raw.lines().next().unwrap_or(""))
}

#[cfg(target_os = "windows")]
fn detect_platform_system_proxy(target_scheme: &str, target_host: &str) -> Option<String> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let mut has_pac = false;

    if let Some(settings) = read_reg_internet_settings(
        r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings",
        target_scheme,
        target_host,
    ) {
        if let Some(proxy) = settings.proxy_url {
            if is_proxy_reachable_if_loopback(&proxy) {
                return Some(proxy);
            }
        }
        has_pac |= settings.has_auto_config;
    }

    // Services running under LocalSystem do not see the logged-in user's HKCU directly.
    if let Ok(out) = Command::new("reg")
        .args(["query", "HKU"])
        .creation_flags(CREATE_NO_WINDOW)
        .output()
    {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                let sid_key = line.trim();
                if sid_key.starts_with(r"HKEY_USERS\S-1-5-21-") && !sid_key.ends_with("_Classes") {
                    let hkcu_sub = sid_key.replacen(r"HKEY_USERS\", r"HKU\", 1)
                        + r"\Software\Microsoft\Windows\CurrentVersion\Internet Settings";
                    if let Some(settings) =
                        read_reg_internet_settings(&hkcu_sub, target_scheme, target_host)
                    {
                        if let Some(proxy) = settings.proxy_url {
                            if is_proxy_reachable_if_loopback(&proxy) {
                                return Some(proxy);
                            }
                        }
                        has_pac |= settings.has_auto_config;
                    }
                }
            }
        }
    }

    if let Ok(out) = Command::new("netsh")
        .args(["winhttp", "show", "proxy"])
        .creation_flags(CREATE_NO_WINDOW)
        .output()
    {
        if out.status.success() {
            let text = String::from_utf8_lossy(&out.stdout);
            if let Some(proxy) = parse_winhttp_proxy_output(&text, target_scheme, target_host) {
                if is_proxy_reachable_if_loopback(&proxy) {
                    return Some(proxy);
                }
            }
        }
    }

    if has_pac {
        let probe_url = format!("{target_scheme}://{target_host}/");
        if let Some(proxy) = detect_pac_proxy_via_dotnet(&probe_url) {
            if is_proxy_reachable_if_loopback(&proxy) {
                return Some(proxy);
            }
        }
    }

    None
}

#[cfg(target_os = "linux")]
fn is_wsl_env() -> bool {
    if std::env::var_os("WSL_DISTRO_NAME").is_some() {
        return true;
    }
    std::fs::read_to_string("/proc/sys/kernel/osrelease")
        .map(|s| {
            let low = s.to_ascii_lowercase();
            low.contains("microsoft") || low.contains("wsl")
        })
        .unwrap_or(false)
}

#[cfg(target_os = "linux")]
fn wsl_default_gateway_ipv4() -> Option<String> {
    let out = Command::new("ip")
        .args(["route", "show", "default"])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let tokens: Vec<&str> = text.split_whitespace().collect();
    for pair in tokens.windows(2) {
        if pair[0] == "via" && pair[1].parse::<Ipv4Addr>().is_ok() {
            return Some(pair[1].to_string());
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn detect_wsl_windows_host_proxy(target_scheme: &str, target_host: &str) -> Option<String> {
    if !is_wsl_env() {
        return None;
    }
    let reg_exe = Path::new("/mnt/c/Windows/System32/reg.exe");
    if !reg_exe.is_file() {
        return None;
    }
    let out = Command::new(reg_exe)
        .args([
            "query",
            r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings",
        ])
        .output()
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let raw_proxy = parse_reg_internet_settings_output(
        &String::from_utf8_lossy(&out.stdout),
        target_scheme,
        target_host,
    )?;

    let (p_scheme, p_host, p_port) = parse_port_from_proxy_url(&raw_proxy);
    if is_loopback_host(&p_host) {
        if tcp_reachable("127.0.0.1", p_port) {
            return Some(format!("{p_scheme}://127.0.0.1:{p_port}"));
        }
        if let Some(gw) = wsl_default_gateway_ipv4() {
            if tcp_reachable(&gw, p_port) {
                return Some(format!("{p_scheme}://{gw}:{p_port}"));
            }
        }
        return None;
    }
    Some(raw_proxy)
}

#[cfg(target_os = "linux")]
fn detect_gnome_proxy(target_scheme: &str, target_host: &str) -> Option<String> {
    let mode_out = Command::new("gsettings")
        .args(["get", "org.gnome.system.proxy", "mode"])
        .output()
        .ok()?;
    if !mode_out.status.success() {
        return None;
    }
    let mode = String::from_utf8_lossy(&mode_out.stdout)
        .trim()
        .trim_matches('\'')
        .to_string();
    if mode != "manual" {
        return None;
    }

    if let Ok(ig_out) = Command::new("gsettings")
        .args(["get", "org.gnome.system.proxy", "ignore-hosts"])
        .output()
    {
        if ig_out.status.success() {
            let raw_ig = String::from_utf8_lossy(&ig_out.stdout).replace(['[', ']', '\'', ' '], "");
            if host_matches_bypass_list(target_host, &raw_ig) {
                return None;
            }
        }
    }

    let section = if target_scheme.eq_ignore_ascii_case("https") {
        "org.gnome.system.proxy.https"
    } else {
        "org.gnome.system.proxy.http"
    };
    let read_pair = |sec: &str| -> Option<String> {
        let host_out = Command::new("gsettings")
            .args(["get", sec, "host"])
            .output()
            .ok()?;
        let port_out = Command::new("gsettings")
            .args(["get", sec, "port"])
            .output()
            .ok()?;
        let h = String::from_utf8_lossy(&host_out.stdout)
            .trim()
            .trim_matches('\'')
            .trim()
            .to_string();
        let p: u16 = String::from_utf8_lossy(&port_out.stdout)
            .trim()
            .parse()
            .ok()?;
        if h.is_empty() || p == 0 {
            None
        } else {
            Some(format!("http://{h}:{p}"))
        }
    };

    read_pair(section)
        .or_else(|| read_pair("org.gnome.system.proxy.http"))
        .filter(|p| is_proxy_reachable_if_loopback(p))
}

#[cfg(target_os = "linux")]
fn detect_kde_proxy(target_scheme: &str, target_host: &str) -> Option<String> {
    let home = std::env::var_os("HOME")?;
    let kio_path = Path::new(&home).join(".config/kioslaverc");
    let content = std::fs::read_to_string(kio_path).ok()?;
    let mut proxy_type = None;
    let mut http_p = None;
    let mut https_p = None;
    let mut no_proxy = None;

    for line in content.lines() {
        let trimmed = line.trim();
        let Some((k, v)) = trimmed.split_once('=') else {
            continue;
        };
        let key = k.trim();
        let val = v.trim();
        match key {
            "ProxyType" => proxy_type = val.parse::<i32>().ok(),
            "httpProxy" => http_p = normalize_http_proxy_url(val),
            "httpsProxy" => https_p = normalize_http_proxy_url(val),
            "NoProxyFor" => no_proxy = Some(val.to_string()),
            _ => {}
        }
    }
    if proxy_type != Some(1) {
        return None;
    }
    if let Some(ref np) = no_proxy {
        if host_matches_bypass_list(target_host, np) {
            return None;
        }
    }
    let picked = if target_scheme.eq_ignore_ascii_case("https") {
        https_p.or(http_p)
    } else {
        http_p.or(https_p)
    };
    picked.filter(|p| is_proxy_reachable_if_loopback(p))
}

#[cfg(target_os = "linux")]
fn detect_platform_system_proxy(target_scheme: &str, target_host: &str) -> Option<String> {
    if let Ok(env_text) = std::fs::read_to_string("/etc/environment") {
        match parse_etc_environment_decision(&env_text, target_scheme, target_host) {
            EnvProxyDecision::Use(proxy_url) => return Some(proxy_url),
            EnvProxyDecision::Bypass => return None,
            EnvProxyDecision::Unset => {}
        }
    }

    if let Some(p) = detect_kde_proxy(target_scheme, target_host) {
        return Some(p);
    }
    if let Some(p) = detect_gnome_proxy(target_scheme, target_host) {
        return Some(p);
    }
    if let Some(p) = detect_wsl_windows_host_proxy(target_scheme, target_host) {
        return Some(p);
    }
    None
}

#[cfg(not(any(target_os = "windows", target_os = "linux")))]
fn detect_platform_system_proxy(_target_scheme: &str, _target_host: &str) -> Option<String> {
    None
}

const PLATFORM_PROXY_CACHE_TTL: Duration = Duration::from_secs(20);
const PLATFORM_PROXY_CACHE_MAX_ENTRIES: usize = 64;

type ProxyCacheEntry = (Instant, Option<String>);
static PLATFORM_PROXY_CACHE: OnceLock<Mutex<HashMap<(String, String), ProxyCacheEntry>>> =
    OnceLock::new();

fn detect_platform_system_proxy_cached(target_scheme: &str, target_host: &str) -> Option<String> {
    let cache = PLATFORM_PROXY_CACHE.get_or_init(|| Mutex::new(HashMap::new()));
    let key = (target_scheme.to_string(), target_host.to_string());
    let now = Instant::now();
    if let Ok(guard) = cache.lock() {
        if let Some((ts, cached)) = guard.get(&key) {
            if now.duration_since(*ts) < PLATFORM_PROXY_CACHE_TTL {
                return cached.clone();
            }
        }
    }
    let resolved = detect_platform_system_proxy(target_scheme, target_host);
    if let Ok(mut guard) = cache.lock() {
        if guard.len() >= PLATFORM_PROXY_CACHE_MAX_ENTRIES {
            guard.clear();
        }
        guard.insert(key, (now, resolved.clone()));
    }
    resolved
}

fn resolve_outbound_proxy_with_source(
    explicit_proxy: Option<&str>,
    target_url: &str,
) -> Option<(String, &'static str)> {
    let (scheme, host) = extract_scheme_and_host(target_url);
    if is_loopback_host(&host) {
        return None;
    }
    if let Some(exp) = explicit_proxy.and_then(normalize_http_proxy_url) {
        return Some((exp, "explicit"));
    }
    if is_local_or_private_host(&host) {
        return None;
    }
    match detect_env_proxy(scheme, &host) {
        EnvProxyDecision::Use(p) => Some((p, "host-system")),
        EnvProxyDecision::Bypass => None,
        EnvProxyDecision::Unset => {
            detect_platform_system_proxy_cached(scheme, &host).map(|p| (p, "host-system"))
        }
    }
}

pub fn resolve_outbound_proxy(explicit_proxy: Option<&str>, target_url: &str) -> Option<String> {
    resolve_outbound_proxy_with_source(explicit_proxy, target_url).map(|(p, _)| p)
}

fn build_client_with_resolved_proxy(
    resolved: Option<(String, &'static str)>,
    target_url: &str,
    user_agent: &str,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .user_agent(user_agent)
        .timeout(timeout)
        .no_proxy();
    if let Some((proxy_url, source)) = resolved {
        tracing::info!(
            proxy = %proxy_url,
            source,
            target = %target_url,
            "using outbound proxy for external request"
        );
        let proxy = reqwest::Proxy::all(&proxy_url)
            .map_err(|e| format!("invalid proxy {proxy_url}: {e}"))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| format!("build external HTTP client failed: {e}"))
}

pub fn build_external_http_client(
    explicit_proxy: Option<&str>,
    target_url: &str,
    user_agent: &str,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    let resolved = resolve_outbound_proxy_with_source(explicit_proxy, target_url);
    build_client_with_resolved_proxy(resolved, target_url, user_agent, timeout)
}

pub async fn build_external_http_client_async(
    explicit_proxy: Option<String>,
    target_url: String,
    user_agent: &'static str,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    let target_for_probe = target_url.clone();
    let resolved = tokio::task::spawn_blocking(move || {
        resolve_outbound_proxy_with_source(explicit_proxy.as_deref(), &target_for_probe)
    })
    .await
    .map_err(|e| format!("resolve outbound proxy task failed: {e}"))?;
    build_client_with_resolved_proxy(resolved, &target_url, user_agent, timeout)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_http_proxy_accepts_bare_host_and_skips_socks() {
        assert_eq!(
            normalize_http_proxy_url("127.0.0.1:7890"),
            Some("http://127.0.0.1:7890".to_string())
        );
        assert_eq!(
            normalize_http_proxy_url("https://proxy.corp:8443/"),
            Some("https://proxy.corp:8443".to_string())
        );
        assert_eq!(normalize_http_proxy_url("socks5://127.0.0.1:7891"), None);
        assert_eq!(normalize_http_proxy_url("   "), None);
    }

    #[test]
    fn parse_windows_proxy_server_handles_plain_and_per_scheme() {
        assert_eq!(
            parse_windows_proxy_server("127.0.0.1:7897", "https"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_windows_proxy_server(
                "http=127.0.0.1:8080;https=127.0.0.1:8443;socks=127.0.0.1:1080",
                "https"
            ),
            Some("http://127.0.0.1:8443".to_string())
        );
        assert_eq!(
            parse_windows_proxy_server("socks=127.0.0.1:1080", "https"),
            None
        );
    }

    #[test]
    fn bypass_and_private_host_detection_keep_intranet_direct() {
        assert!(is_local_or_private_host("127.0.0.1"));
        assert!(is_local_or_private_host("192.168.11.186"));
        assert!(is_local_or_private_host("10.0.0.8"));
        assert!(!is_local_or_private_host("api.github.com"));

        assert!(host_matches_bypass_list(
            "192.168.11.186",
            "localhost;127.*;192.168.*;<local>"
        ));
        assert!(host_matches_bypass_list("intranet", "<local>"));
        assert!(host_matches_bypass_list("git.corp.local", "*.corp.local"));
        assert!(!host_matches_bypass_list(
            "api.github.com",
            "localhost;*.corp.local;<local>"
        ));
    }

    #[test]
    fn parse_etc_environment_extracts_proxy_and_no_proxy() {
        let sample = r#"
PATH="/usr/local/sbin:/usr/local/bin"
https_proxy="127.0.0.1:7890"
no_proxy="localhost,127.0.0.1,192.168.0.0/16"
"#;
        let parsed = parse_etc_environment_proxy(sample, "https").expect("proxy parsed");
        assert_eq!(parsed.0, "http://127.0.0.1:7890");
        assert_eq!(
            parsed.1.as_deref(),
            Some("localhost,127.0.0.1,192.168.0.0/16")
        );
    }

    #[test]
    fn resolve_outbound_proxy_bypasses_loopback_and_private_ips() {
        assert_eq!(
            resolve_outbound_proxy(Some("127.0.0.1:7890"), "http://127.0.0.1:19080/healthz"),
            None
        );
        assert_eq!(
            resolve_outbound_proxy(Some("127.0.0.1:7890"), "https://api.github.com/repos/a/b"),
            Some("http://127.0.0.1:7890".to_string())
        );
        assert_eq!(
            resolve_outbound_proxy(None, "http://192.168.11.186:8080/pkg"),
            None
        );
    }

    #[test]
    fn parse_winhttp_proxy_output_handles_english_chinese_and_bypass() {
        let eng_direct_with_bypass = "\
Current WinHTTP proxy settings:\n\
\n\
    Direct access (no proxy server).\n\
    Proxy Server(s) :  (none)\n\
    Bypass List     :  localhost;127.0.0.1\n";
        assert_eq!(
            parse_winhttp_proxy_output(eng_direct_with_bypass, "https", "api.github.com"),
            None
        );

        let eng_proxy = "\
Current WinHTTP proxy settings:\n\
\n\
    Proxy Server(s) :  127.0.0.1:7897\n\
    Bypass List     :  localhost;*.corp.local\n";
        assert_eq!(
            parse_winhttp_proxy_output(eng_proxy, "https", "api.github.com"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_winhttp_proxy_output(eng_proxy, "https", "git.corp.local"),
            None
        );

        let zh_proxy = "\
当前的 WinHTTP 代理服务器设置:\n\
\n\
    代理服务器:  127.0.0.1:7897\n\
    绕过列表  :  localhost;*.internal\n";
        assert_eq!(
            parse_winhttp_proxy_output(zh_proxy, "https", "github.com"),
            Some("http://127.0.0.1:7897".to_string())
        );
        assert_eq!(
            parse_winhttp_proxy_output(zh_proxy, "https", "a.internal"),
            None
        );

        let zh_direct = "\
当前的 WinHTTP 代理服务器设置:\n\
\n\
    直接访问(没有代理服务器)。\n";
        assert_eq!(
            parse_winhttp_proxy_output(zh_direct, "https", "github.com"),
            None
        );
    }

    #[tokio::test]
    async fn build_external_http_client_routes_request_through_proxy() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 2048];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let req_text = String::from_utf8_lossy(&buf);
            let first_line = req_text.lines().next().unwrap_or("");
            assert!(
                first_line.contains("http://example.invalid/taskflow-agent"),
                "expected proxy request line, got: {first_line}"
            );
            let resp =
                b"HTTP/1.1 200 OK\r\nContent-Length: 9\r\nConnection: close\r\n\r\nproxy-ok!";
            sock.write_all(resp).await.unwrap();
        });

        let client = build_external_http_client(
            Some(&format!("http://{addr}")),
            "http://example.invalid/taskflow-agent",
            "test-agent",
            Duration::from_secs(5),
        )
        .unwrap();
        let body = client
            .get("http://example.invalid/taskflow-agent")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, "proxy-ok!");
        srv.await.unwrap();
    }

    #[test]
    fn bypass_list_supports_cidr_and_ipv6_and_stops_fallthrough() {
        assert!(host_matches_bypass_list("192.168.11.5", "192.168.0.0/16"));
        assert!(host_matches_bypass_list("100.64.1.2", "100.64.0.0/10"));
        assert!(!host_matches_bypass_list("100.128.0.1", "100.64.0.0/10"));
        assert!(host_matches_bypass_list("[fd00::42]", "fd00::/8"));
        assert!(!host_matches_bypass_list("[2001:db8::1]", "fd00::/8"));

        assert_eq!(
            parse_port_from_proxy_url("http://[::1]:7897"),
            ("http".to_string(), "::1".to_string(), 7897)
        );

        let dec_bypass = detect_env_proxy_from(
            |k| match k {
                "NO_PROXY" => Some("github.com,100.64.0.0/10".into()),
                "HTTPS_PROXY" => Some("http://127.0.0.1:7897".into()),
                _ => None,
            },
            "https",
            "api.github.com",
        );
        // "github.com" exact match doesn't match "api.github.com", whereas ".github.com" does
        assert_eq!(
            dec_bypass,
            EnvProxyDecision::Use("http://127.0.0.1:7897".into())
        );

        let dec_suffix_bypass = detect_env_proxy_from(
            |k| match k {
                "NO_PROXY" => Some(".github.com,100.64.0.0/10".into()),
                "HTTPS_PROXY" => Some("http://127.0.0.1:7897".into()),
                _ => None,
            },
            "https",
            "api.github.com",
        );
        assert_eq!(dec_suffix_bypass, EnvProxyDecision::Bypass);

        let dec_cidr_bypass = detect_env_proxy_from(
            |k| match k {
                "NO_PROXY" => Some("100.64.0.0/10".into()),
                _ => None,
            },
            "http",
            "100.64.2.9",
        );
        assert_eq!(dec_cidr_bypass, EnvProxyDecision::Bypass);

        #[cfg(target_os = "linux")]
        assert_eq!(
            parse_etc_environment_decision(
                "no_proxy=\"*.corp.local\"\n",
                "https",
                "git.corp.local"
            ),
            EnvProxyDecision::Bypass
        );
    }

    #[tokio::test]
    async fn build_external_http_client_async_routes_through_proxy() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 2048];
            loop {
                let n = sock.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let req_text = String::from_utf8_lossy(&buf);
            let first_line = req_text.lines().next().unwrap_or("");
            assert!(first_line.contains("http://example.invalid/async-agent"));
            let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\nConnection: close\r\n\r\nasync-ok";
            sock.write_all(resp).await.unwrap();
        });

        let client = build_external_http_client_async(
            Some(format!("http://{addr}")),
            "http://example.invalid/async-agent".to_string(),
            "test-agent",
            Duration::from_secs(5),
        )
        .await
        .unwrap();
        let body = client
            .get("http://example.invalid/async-agent")
            .send()
            .await
            .unwrap()
            .text()
            .await
            .unwrap();
        assert_eq!(body, "async-ok");
        srv.await.unwrap();
    }
}
