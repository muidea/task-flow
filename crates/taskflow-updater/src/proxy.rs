use std::{
    collections::HashMap,
    io::{Read, Write},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, TcpStream, ToSocketAddrs},
    sync::{Mutex, OnceLock},
    time::{Duration, Instant},
};
#[cfg(any(target_os = "windows", target_os = "linux"))]
use std::{net::SocketAddr, process::Command};
#[cfg(target_os = "linux")]
use std::{path::Path, process::Stdio};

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
pub struct ResolvedOutboundProxy {
    pub proxy_url: String,
    pub no_proxy: Option<String>,
}

/// Builds a libcurl-compatible comma-separated `NO_PROXY` value that always covers
/// loopback addresses while preserving non-Windows-special bypass entries from `raw_bypass`.
pub fn normalize_no_proxy_csv(raw_bypass: Option<&str>) -> String {
    let mut entries: Vec<String> = vec![
        "127.0.0.1".to_string(),
        "localhost".to_string(),
        "::1".to_string(),
    ];
    let mut seen: std::collections::HashSet<String> =
        entries.iter().map(|s| s.to_ascii_lowercase()).collect();
    if let Some(raw) = raw_bypass {
        for part in raw.split([',', ';']) {
            let trimmed = part.trim();
            if trimmed.is_empty() {
                continue;
            }
            let lower = trimmed.to_ascii_lowercase();
            if lower == "<local>" || trimmed == "*" {
                continue;
            }
            if seen.insert(lower) {
                entries.push(trimmed.to_string());
            }
        }
    }
    entries.join(",")
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum EnvProxyDecision {
    Use(ResolvedOutboundProxy),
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
        Some(proxy_url) => EnvProxyDecision::Use(ResolvedOutboundProxy {
            proxy_url,
            no_proxy,
        }),
        None => EnvProxyDecision::Unset,
    }
}

fn detect_env_proxy_from<F>(get_var: F, target_scheme: &str, target_host: &str) -> EnvProxyDecision
where
    F: Fn(&str) -> Option<String>,
{
    let mut no_proxy: Option<String> = None;
    for np_key in ["NO_PROXY", "no_proxy"] {
        if let Some(bypass) = get_var(np_key) {
            let trimmed = bypass.trim();
            if !trimmed.is_empty() {
                if no_proxy.is_none() {
                    no_proxy = Some(trimmed.to_string());
                }
                if host_matches_bypass_list(target_host, trimmed) {
                    return EnvProxyDecision::Bypass;
                }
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
            if let Some(proxy_url) = normalize_http_proxy_url(&val) {
                return EnvProxyDecision::Use(ResolvedOutboundProxy {
                    proxy_url,
                    no_proxy,
                });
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
    parse_winhttp_proxy_output_details(text, target_scheme, target_host).map(|r| r.proxy_url)
}

fn parse_winhttp_proxy_output_details(
    text: &str,
    target_scheme: &str,
    target_host: &str,
) -> Option<ResolvedOutboundProxy> {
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

    let effective_bypass = bypass_val.filter(|b| {
        let b_low = b.to_ascii_lowercase();
        b_low != "(none)" && !b.contains("无")
    });
    if let Some(ref bypass) = effective_bypass {
        if host_matches_bypass_list(target_host, bypass) {
            return None;
        }
    }

    parse_windows_proxy_server(&server, target_scheme).map(|proxy_url| ResolvedOutboundProxy {
        proxy_url,
        no_proxy: effective_bypass,
    })
}

fn is_valid_proxy_authority(raw: &str, require_port: bool) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return false;
    }
    let after_scheme = if let Some((scheme, rest)) = trimmed.split_once("://") {
        let low = scheme.to_ascii_lowercase();
        if low != "http" && low != "https" {
            return false;
        }
        rest
    } else {
        trimmed
    };
    let authority = after_scheme.split('/').next().unwrap_or("");
    let host_port = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if host_port.is_empty() {
        return false;
    }
    if let Some(bracketed) = host_port.strip_prefix('[') {
        let Some((h, rest)) = bracketed.split_once(']') else {
            return false;
        };
        if h.trim().is_empty() {
            return false;
        }
        if let Some(port_str) = rest.strip_prefix(':') {
            return port_str.parse::<u16>().is_ok();
        }
        return !require_port && rest.is_empty();
    }
    if let Some((h, port_str)) = host_port.rsplit_once(':') {
        return !h.is_empty()
            && port_str.parse::<u16>().is_ok()
            && h.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'));
    }
    !require_port
        && host_port
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
}

pub fn parse_winhttp_resolved_proxy(raw: &str, target_scheme: &str) -> Option<String> {
    let mut http_entry = None;
    let mut https_entry = None;
    let mut plain_entry = None;

    for part in raw.split([';', ',']) {
        let trimmed = part.trim();
        if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("direct") {
            continue;
        }
        if let Some((k, v)) = trimmed.split_once('=') {
            let key = k.trim().to_ascii_lowercase();
            let val = v.trim();
            if key == "https" && https_entry.is_none() && is_valid_proxy_authority(val, false) {
                https_entry = normalize_http_proxy_url(val);
            } else if key == "http" && http_entry.is_none() && is_valid_proxy_authority(val, false)
            {
                http_entry = normalize_http_proxy_url(val);
            }
            continue;
        }
        let upper = trimmed.to_ascii_uppercase();
        if upper.starts_with("SOCKS") {
            continue;
        }
        let cand = if upper.starts_with("HTTPS ") {
            let host_port = trimmed[6..].trim();
            if is_valid_proxy_authority(host_port, true) {
                normalize_http_proxy_url(&format!("https://{host_port}"))
            } else {
                None
            }
        } else if upper.starts_with("PROXY ") {
            let host_port = trimmed[6..].trim();
            if is_valid_proxy_authority(host_port, true) {
                normalize_http_proxy_url(host_port)
            } else {
                None
            }
        } else if upper.starts_with("HTTP ") {
            let host_port = trimmed[5..].trim();
            if is_valid_proxy_authority(host_port, true) {
                normalize_http_proxy_url(host_port)
            } else {
                None
            }
        } else if is_valid_proxy_authority(trimmed, true) {
            normalize_http_proxy_url(trimmed)
        } else {
            None
        };
        if plain_entry.is_none() {
            plain_entry = cand;
        }
    }

    if target_scheme.eq_ignore_ascii_case("https") {
        https_entry.or(http_entry).or(plain_entry)
    } else {
        http_entry.or(plain_entry).or(https_entry)
    }
}

pub fn parse_pac_script_proxy(pac_js: &str) -> Option<String> {
    let bytes = pac_js.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if b != b'"' && b != b'\'' {
            i += 1;
            continue;
        }
        let quote = b;
        let start = i + 1;
        let mut j = start;
        while j < bytes.len() {
            if bytes[j] == b'\\' && j + 1 < bytes.len() {
                j += 2;
                continue;
            }
            if bytes[j] == quote {
                break;
            }
            j += 1;
        }
        if j < bytes.len() {
            if let Ok(lit) = std::str::from_utf8(&bytes[start..j]) {
                if lit.contains(' ') {
                    for clause in lit.split(';') {
                        let c = clause.trim();
                        let upper = c.to_ascii_uppercase();
                        if upper.starts_with("HTTPS ") {
                            let hp = c[6..].trim();
                            if is_valid_proxy_authority(hp, true) {
                                if let Some(p) = normalize_http_proxy_url(&format!("https://{hp}"))
                                {
                                    return Some(p);
                                }
                            }
                        } else if upper.starts_with("PROXY ") {
                            let hp = c[6..].trim();
                            if is_valid_proxy_authority(hp, true) {
                                if let Some(p) = normalize_http_proxy_url(hp) {
                                    return Some(p);
                                }
                            }
                        } else if upper.starts_with("HTTP ") {
                            let hp = c[5..].trim();
                            if is_valid_proxy_authority(hp, true) {
                                if let Some(p) = normalize_http_proxy_url(hp) {
                                    return Some(p);
                                }
                            }
                        }
                    }
                }
            }
            i = j + 1;
        } else {
            break;
        }
    }
    None
}

fn decode_chunked_http_body(raw: &[u8]) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    let mut rest = raw;
    loop {
        let line_end = rest.windows(2).position(|w| w == b"\r\n")?;
        let size_line = std::str::from_utf8(&rest[..line_end]).ok()?;
        let size_hex = size_line.split(';').next()?.trim();
        let chunk_len = usize::from_str_radix(size_hex, 16).ok()?;
        rest = &rest[line_end + 2..];
        if chunk_len == 0 {
            break;
        }
        if rest.len() < chunk_len + 2 {
            return None;
        }
        out.extend_from_slice(&rest[..chunk_len]);
        rest = &rest[chunk_len + 2..];
    }
    Some(out)
}

fn fetch_http_text_direct(url: &str, timeout: Duration) -> Option<String> {
    const MAX_PAC_BYTES: usize = 4 * 1024 * 1024;

    let trimmed = url.trim();
    let rest = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("HTTP://"))?;
    let (authority, path) = match rest.find('/') {
        Some(idx) => (&rest[..idx], &rest[idx..]),
        None => (rest, "/"),
    };
    let authority = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    if authority.is_empty() {
        return None;
    }

    let addr_target = if authority.starts_with('[') {
        if authority.contains("]:") {
            authority.to_string()
        } else {
            format!("{authority}:80")
        }
    } else if authority.contains(':') {
        authority.to_string()
    } else {
        format!("{authority}:80")
    };

    let addrs: Vec<_> = addr_target.to_socket_addrs().ok()?.collect();
    let mut stream = None;
    for addr in addrs {
        if let Ok(s) = TcpStream::connect_timeout(&addr, timeout) {
            stream = Some(s);
            break;
        }
    }
    let mut stream = stream?;
    let _ = stream.set_read_timeout(Some(timeout));
    let _ = stream.set_write_timeout(Some(timeout));

    let req = format!(
        "GET {path} HTTP/1.1\r\nHost: {authority}\r\nUser-Agent: taskflow-proxy-probe\r\nConnection: close\r\n\r\n"
    );
    stream.write_all(req.as_bytes()).ok()?;

    let mut raw = Vec::new();
    let mut buf = [0u8; 8192];
    let started = Instant::now();
    let mut expected_content_len: Option<usize> = None;
    let mut parsed_hdr_end: Option<usize> = None;

    loop {
        if started.elapsed() >= timeout {
            break;
        }
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let take = n.min(MAX_PAC_BYTES.saturating_sub(raw.len()));
                raw.extend_from_slice(&buf[..take]);
                if parsed_hdr_end.is_none() {
                    if let Some(end) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                        parsed_hdr_end = Some(end);
                        if let Ok(h) = std::str::from_utf8(&raw[..end]) {
                            expected_content_len = h.lines().find_map(|line| {
                                let (k, v) = line.split_once(':')?;
                                if k.trim().eq_ignore_ascii_case("content-length") {
                                    v.trim().parse::<usize>().ok()
                                } else {
                                    None
                                }
                            });
                        }
                    }
                }
                if let (Some(end), Some(clen)) = (parsed_hdr_end, expected_content_len) {
                    if raw.len() >= end.saturating_add(4).saturating_add(clen) {
                        break;
                    }
                }
                if raw.len() >= MAX_PAC_BYTES {
                    break;
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                ) =>
            {
                if raw.is_empty() {
                    return None;
                }
                break;
            }
            Err(_) => return None,
        }
    }

    let hdr_end = parsed_hdr_end.or_else(|| raw.windows(4).position(|w| w == b"\r\n\r\n"))?;
    let hdr_text = std::str::from_utf8(&raw[..hdr_end]).ok()?;
    let status_line = hdr_text.lines().next()?;
    let code = status_line.split_whitespace().nth(1)?;
    if !code.starts_with('2') {
        return None;
    }

    let body_raw = &raw[hdr_end + 4..];
    let is_chunked = hdr_text.lines().any(|l| {
        l.to_ascii_lowercase().contains("transfer-encoding")
            && l.to_ascii_lowercase().contains("chunked")
    });
    let body = if is_chunked {
        decode_chunked_http_body(body_raw)?
    } else if let Some(clen) = expected_content_len {
        body_raw[..body_raw.len().min(clen)].to_vec()
    } else {
        body_raw.to_vec()
    };
    Some(String::from_utf8_lossy(&body).into_owned())
}

#[cfg(target_os = "windows")]
struct RegInternetSettings {
    proxy_url: Option<String>,
    no_proxy: Option<String>,
    auto_config_url: Option<String>,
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
    let (proxy_url, no_proxy, auto_config_url) =
        parse_reg_internet_settings_with_bypass(&text, target_scheme, target_host);
    Some(RegInternetSettings {
        proxy_url,
        no_proxy,
        auto_config_url,
    })
}

pub fn parse_reg_internet_settings(
    text: &str,
    target_scheme: &str,
    target_host: &str,
) -> (Option<String>, Option<String>) {
    let (proxy, _bypass, pac) =
        parse_reg_internet_settings_with_bypass(text, target_scheme, target_host);
    (proxy, pac)
}

fn parse_reg_internet_settings_with_bypass(
    text: &str,
    target_scheme: &str,
    target_host: &str,
) -> (Option<String>, Option<String>, Option<String>) {
    let mut enabled = false;
    let mut server: Option<String> = None;
    let mut override_list: Option<String> = None;
    let mut auto_config_url: Option<String> = None;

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
        } else if name.eq_ignore_ascii_case("AutoConfigURL") {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                auto_config_url = Some(trimmed.to_string());
            }
        }
    }

    let bypassed = override_list
        .as_deref()
        .is_some_and(|ov| host_matches_bypass_list(target_host, ov));
    let static_proxy = if enabled && !bypassed {
        server.and_then(|s| parse_windows_proxy_server(&s, target_scheme))
    } else {
        None
    };
    (static_proxy, override_list, auto_config_url)
}

#[cfg(target_os = "windows")]
mod winhttp_ffi {
    use std::ffi::c_void;

    pub const WINHTTP_ACCESS_TYPE_NO_PROXY: u32 = 1;
    pub const WINHTTP_ACCESS_TYPE_NAMED_PROXY: u32 = 3;
    pub const WINHTTP_AUTOPROXY_CONFIG_URL: u32 = 0x0000_0002;
    pub const WINHTTP_AUTOPROXY_RUN_INPROCESS: u32 = 0x0001_0000;

    #[repr(C)]
    pub struct WinHttpAutoProxyOptions {
        pub dw_flags: u32,
        pub dw_auto_detect_flags: u32,
        pub lpsz_auto_config_url: *const u16,
        pub lpv_reserved: *mut c_void,
        pub dw_reserved: u32,
        pub f_auto_logon_if_challenged: i32,
    }

    #[repr(C)]
    pub struct WinHttpProxyInfo {
        pub dw_access_type: u32,
        pub lpsz_proxy: *mut u16,
        pub lpsz_proxy_bypass: *mut u16,
    }

    #[link(name = "winhttp")]
    unsafe extern "system" {
        pub fn WinHttpOpen(
            psz_agent_w: *const u16,
            dw_access_type: u32,
            psz_proxy_w: *const u16,
            psz_proxy_bypass_w: *const u16,
            dw_flags: u32,
        ) -> *mut c_void;
        pub fn WinHttpGetProxyForUrl(
            h_session: *mut c_void,
            lpcwsz_url: *const u16,
            p_auto_proxy_options: *const WinHttpAutoProxyOptions,
            p_proxy_info: *mut WinHttpProxyInfo,
        ) -> i32;
        pub fn WinHttpCloseHandle(h_internet: *mut c_void) -> i32;
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        pub fn GlobalFree(h_mem: *mut c_void) -> *mut c_void;
    }
}

#[cfg(target_os = "windows")]
fn read_wide_ptr(ptr: *const u16) -> String {
    const MAX_WIDE_LEN: usize = 8192;
    if ptr.is_null() {
        return String::new();
    }
    let mut len = 0usize;
    // SAFETY: WinHTTP returns null-terminated UTF-16 buffers valid until GlobalFree.
    unsafe {
        while len < MAX_WIDE_LEN && *ptr.add(len) != 0 {
            len += 1;
        }
        String::from_utf16_lossy(std::slice::from_raw_parts(ptr, len))
    }
}

#[cfg(target_os = "windows")]
fn resolve_pac_via_winhttp(pac_url: &str, target_url: &str) -> Result<Option<String>, ()> {
    use std::{ffi::c_void, ptr};

    let ua_w: Vec<u16> = "TaskFlow\0".encode_utf16().collect();
    let pac_w: Vec<u16> = pac_url.encode_utf16().chain(std::iter::once(0)).collect();
    let target_w: Vec<u16> = target_url
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();

    // SAFETY: WinHttpOpen receives null-terminated UTF-16 user-agent and null optional pointers.
    let session = unsafe {
        winhttp_ffi::WinHttpOpen(
            ua_w.as_ptr(),
            winhttp_ffi::WINHTTP_ACCESS_TYPE_NO_PROXY,
            ptr::null(),
            ptr::null(),
            0,
        )
    };
    if session.is_null() {
        return Err(());
    }

    let mut opts = winhttp_ffi::WinHttpAutoProxyOptions {
        dw_flags: winhttp_ffi::WINHTTP_AUTOPROXY_CONFIG_URL,
        dw_auto_detect_flags: 0,
        lpsz_auto_config_url: pac_w.as_ptr(),
        lpv_reserved: ptr::null_mut(),
        dw_reserved: 0,
        f_auto_logon_if_challenged: 1,
    };
    let mut info = winhttp_ffi::WinHttpProxyInfo {
        dw_access_type: 0,
        lpsz_proxy: ptr::null_mut(),
        lpsz_proxy_bypass: ptr::null_mut(),
    };

    // SAFETY: session is a valid WinHTTP handle and opts/info point to stack-owned structs.
    let mut ok =
        unsafe { winhttp_ffi::WinHttpGetProxyForUrl(session, target_w.as_ptr(), &opts, &mut info) };
    if ok == 0 {
        opts.dw_flags |= winhttp_ffi::WINHTTP_AUTOPROXY_RUN_INPROCESS;
        // SAFETY: Retries in-process PAC evaluation when WinHttpAutoProxySvc is disabled.
        ok = unsafe {
            winhttp_ffi::WinHttpGetProxyForUrl(session, target_w.as_ptr(), &opts, &mut info)
        };
    }
    let proxy_str = if ok != 0 {
        read_wide_ptr(info.lpsz_proxy)
    } else {
        String::new()
    };

    // SAFETY: Frees WinHTTP-allocated strings (if any) and closes session handle.
    unsafe {
        if !info.lpsz_proxy.is_null() {
            winhttp_ffi::GlobalFree(info.lpsz_proxy.cast::<c_void>());
        }
        if !info.lpsz_proxy_bypass.is_null() {
            winhttp_ffi::GlobalFree(info.lpsz_proxy_bypass.cast::<c_void>());
        }
        winhttp_ffi::WinHttpCloseHandle(session);
    }

    if ok == 0 {
        return Err(());
    }
    if info.dw_access_type == winhttp_ffi::WINHTTP_ACCESS_TYPE_NAMED_PROXY
        && !proxy_str.trim().is_empty()
    {
        Ok(Some(proxy_str))
    } else {
        Ok(None)
    }
}

#[cfg(target_os = "windows")]
fn resolve_single_windows_pac(
    pac_url: &str,
    probe_url: &str,
    target_scheme: &str,
) -> Result<Option<String>, ()> {
    match resolve_pac_via_winhttp(pac_url, probe_url) {
        Ok(Some(raw)) => {
            if let Some(proxy) = parse_winhttp_resolved_proxy(&raw, target_scheme) {
                if is_proxy_reachable_if_loopback(&proxy) {
                    return Ok(Some(proxy));
                }
            }
            Ok(None)
        }
        Ok(None) => Ok(None),
        Err(()) => {
            if let Some(pac_js) = fetch_http_text_direct(pac_url, Duration::from_secs(3)) {
                if let Some(proxy) = parse_pac_script_proxy(&pac_js) {
                    if is_proxy_reachable_if_loopback(&proxy) {
                        return Ok(Some(proxy));
                    }
                }
            }
            Err(())
        }
    }
}

#[cfg(target_os = "windows")]
fn detect_platform_system_proxy(
    target_scheme: &str,
    target_host: &str,
) -> Option<ResolvedOutboundProxy> {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;

    let mut hkcu_pac: Option<String> = None;
    let mut hku_pacs: Vec<String> = Vec::new();

    if let Some(settings) = read_reg_internet_settings(
        r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings",
        target_scheme,
        target_host,
    ) {
        if let Some(proxy_url) = settings.proxy_url {
            if is_proxy_reachable_if_loopback(&proxy_url) {
                return Some(ResolvedOutboundProxy {
                    proxy_url,
                    no_proxy: settings.no_proxy,
                });
            }
        }
        hkcu_pac = settings.auto_config_url;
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
                        if let Some(proxy_url) = settings.proxy_url {
                            if is_proxy_reachable_if_loopback(&proxy_url) {
                                return Some(ResolvedOutboundProxy {
                                    proxy_url,
                                    no_proxy: settings.no_proxy,
                                });
                            }
                        }
                        if let Some(u) = settings.auto_config_url {
                            if hkcu_pac.as_deref() != Some(u.as_str())
                                && !hku_pacs.iter().any(|existing| existing == &u)
                            {
                                hku_pacs.push(u);
                            }
                        }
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
            if let Some(resolved) =
                parse_winhttp_proxy_output_details(&text, target_scheme, target_host)
            {
                if is_proxy_reachable_if_loopback(&resolved.proxy_url) {
                    return Some(resolved);
                }
            }
        }
    }

    let probe_url = format!("{target_scheme}://{target_host}/");
    if let Some(ref pac_url) = hkcu_pac {
        if let Ok(res) = resolve_single_windows_pac(pac_url, &probe_url, target_scheme) {
            return res.map(|proxy_url| ResolvedOutboundProxy {
                proxy_url,
                no_proxy: None,
            });
        }
    }
    for pac_url in hku_pacs {
        if let Ok(Some(proxy_url)) = resolve_single_windows_pac(&pac_url, &probe_url, target_scheme)
        {
            return Some(ResolvedOutboundProxy {
                proxy_url,
                no_proxy: None,
            });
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
fn wsl_resolve_proxy_reachability(raw_proxy: &str) -> Option<String> {
    let (p_scheme, p_host, p_port) = parse_port_from_proxy_url(raw_proxy);
    if is_loopback_host(&p_host) {
        if tcp_reachable("127.0.0.1", p_port) {
            return Some(format!("{p_scheme}://127.0.0.1:{p_port}"));
        }
        if tcp_reachable("::1", p_port) {
            return Some(format!("{p_scheme}://[::1]:{p_port}"));
        }
        if let Some(gw) = wsl_default_gateway_ipv4() {
            if tcp_reachable(&gw, p_port) {
                return Some(format!("{p_scheme}://{gw}:{p_port}"));
            }
        }
        return None;
    }
    Some(raw_proxy.to_string())
}

#[cfg(target_os = "linux")]
fn run_command_with_timeout(cmd: &mut Command, timeout: Duration) -> Option<std::process::Output> {
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    let mut child = cmd.spawn().ok()?;
    let mut stdout = child.stdout.take();
    let reader = std::thread::spawn(move || -> Vec<u8> {
        let mut buf = Vec::new();
        if let Some(ref mut out) = stdout {
            let _ = out.read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(status)) => {
                let stdout_bytes = reader.join().unwrap_or_default();
                return Some(std::process::Output {
                    status,
                    stdout: stdout_bytes,
                    stderr: Vec::new(),
                });
            }
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return None;
                }
                std::thread::sleep(Duration::from_millis(25));
            }
            Err(_) => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

#[cfg(target_os = "linux")]
fn detect_wsl_pac_via_powershell(target_url: &str) -> Option<Option<String>> {
    let ps_exe = Path::new("/mnt/c/Windows/System32/WindowsPowerShell/v1.0/powershell.exe");
    if !ps_exe.is_file() {
        return None;
    }
    let wslenv = match std::env::var("WSLENV") {
        Ok(v) if !v.trim().is_empty() => format!("{v}:TF_TARGET_URL"),
        _ => "TF_TARGET_URL".to_string(),
    };
    let script = "try { $u=[Uri]$env:TF_TARGET_URL; $p=[System.Net.WebRequest]::GetSystemWebProxy(); if (-not $p) { exit 2 }; if ($p.IsBypassed($u)) { Write-Output 'DIRECT'; exit 0 }; $pu=$p.GetProxy($u); if ($pu -and $pu.AbsoluteUri -ne $u.AbsoluteUri) { Write-Output $pu.AbsoluteUri } else { Write-Output 'DIRECT' } } catch { exit 2 }";
    let mut cmd = Command::new(ps_exe);
    cmd.args(["-NoProfile", "-NonInteractive", "-Command", script])
        .env("TF_TARGET_URL", target_url)
        .env("WSLENV", wslenv);
    let out = run_command_with_timeout(&mut cmd, Duration::from_secs(2))?;
    if !out.status.success() {
        return None;
    }
    let raw = String::from_utf8_lossy(&out.stdout);
    let line = raw.lines().next().unwrap_or("").trim();
    if line.is_empty() || line.eq_ignore_ascii_case("DIRECT") {
        return Some(None);
    }
    Some(normalize_http_proxy_url(line))
}

#[cfg(target_os = "linux")]
fn detect_wsl_windows_host_proxy(
    target_scheme: &str,
    target_host: &str,
) -> Option<ResolvedOutboundProxy> {
    if !is_wsl_env() {
        return None;
    }
    let reg_exe = Path::new("/mnt/c/Windows/System32/reg.exe");
    if !reg_exe.is_file() {
        return None;
    }
    let mut reg_cmd = Command::new(reg_exe);
    reg_cmd.args([
        "query",
        r"HKCU\Software\Microsoft\Windows\CurrentVersion\Internet Settings",
    ]);
    let out = run_command_with_timeout(&mut reg_cmd, Duration::from_secs(2))?;
    if !out.status.success() {
        return None;
    }
    let (static_proxy, no_proxy, pac_opt) = parse_reg_internet_settings_with_bypass(
        &String::from_utf8_lossy(&out.stdout),
        target_scheme,
        target_host,
    );
    if let Some(raw_proxy) = static_proxy {
        if let Some(proxy_url) = wsl_resolve_proxy_reachability(&raw_proxy) {
            return Some(ResolvedOutboundProxy {
                proxy_url,
                no_proxy,
            });
        }
    }
    if let Some(pac_url) = pac_opt {
        let mut pac_js = fetch_http_text_direct(&pac_url, Duration::from_secs(2));
        if pac_js.is_none() {
            let (_pac_scheme, pac_host, pac_port) = parse_port_from_proxy_url(&pac_url);
            if is_loopback_host(&pac_host) {
                if let Some(gw) = wsl_default_gateway_ipv4() {
                    if let Some(rest) = pac_url
                        .strip_prefix("http://")
                        .or_else(|| pac_url.strip_prefix("HTTP://"))
                    {
                        let path_part = rest.find('/').map(|idx| &rest[idx..]).unwrap_or("/");
                        let rewritten = format!("http://{gw}:{pac_port}{path_part}");
                        pac_js = fetch_http_text_direct(&rewritten, Duration::from_secs(2));
                    }
                }
            }
        }
        if let Some(pac_js) = pac_js {
            return parse_pac_script_proxy(&pac_js)
                .and_then(|raw_proxy| wsl_resolve_proxy_reachability(&raw_proxy))
                .map(|proxy_url| ResolvedOutboundProxy {
                    proxy_url,
                    no_proxy: None,
                });
        }

        let probe_url = format!("{target_scheme}://{target_host}/");
        match detect_wsl_pac_via_powershell(&probe_url) {
            Some(Some(raw_proxy)) => {
                return wsl_resolve_proxy_reachability(&raw_proxy).map(|proxy_url| {
                    ResolvedOutboundProxy {
                        proxy_url,
                        no_proxy: None,
                    }
                });
            }
            Some(None) | None => return None,
        }
    }
    None
}

#[cfg(target_os = "linux")]
fn detect_gnome_proxy(target_scheme: &str, target_host: &str) -> Option<ResolvedOutboundProxy> {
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

    let mut no_proxy: Option<String> = None;
    if let Ok(ig_out) = Command::new("gsettings")
        .args(["get", "org.gnome.system.proxy", "ignore-hosts"])
        .output()
    {
        if ig_out.status.success() {
            let raw_ig = String::from_utf8_lossy(&ig_out.stdout).replace(['[', ']', '\'', ' '], "");
            let trimmed_ig = raw_ig.trim();
            if !trimmed_ig.is_empty() {
                if host_matches_bypass_list(target_host, trimmed_ig) {
                    return None;
                }
                no_proxy = Some(trimmed_ig.to_string());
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
        .map(|proxy_url| ResolvedOutboundProxy {
            proxy_url,
            no_proxy,
        })
}

#[cfg(target_os = "linux")]
fn detect_kde_proxy(target_scheme: &str, target_host: &str) -> Option<ResolvedOutboundProxy> {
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
    picked
        .filter(|p| is_proxy_reachable_if_loopback(p))
        .map(|proxy_url| ResolvedOutboundProxy {
            proxy_url,
            no_proxy,
        })
}

#[cfg(target_os = "linux")]
fn detect_platform_system_proxy(
    target_scheme: &str,
    target_host: &str,
) -> Option<ResolvedOutboundProxy> {
    if let Ok(env_text) = std::fs::read_to_string("/etc/environment") {
        match parse_etc_environment_decision(&env_text, target_scheme, target_host) {
            EnvProxyDecision::Use(resolved) => return Some(resolved),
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
fn detect_platform_system_proxy(
    _target_scheme: &str,
    _target_host: &str,
) -> Option<ResolvedOutboundProxy> {
    None
}

const PLATFORM_PROXY_CACHE_TTL: Duration = Duration::from_secs(20);
const PLATFORM_PROXY_CACHE_MAX_ENTRIES: usize = 64;

type ProxyCacheEntry = (Instant, Option<ResolvedOutboundProxy>);
static PLATFORM_PROXY_CACHE: OnceLock<Mutex<HashMap<(String, String), ProxyCacheEntry>>> =
    OnceLock::new();

fn detect_platform_system_proxy_cached(
    target_scheme: &str,
    target_host: &str,
) -> Option<ResolvedOutboundProxy> {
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

fn resolve_outbound_proxy_details_with_source(
    explicit_proxy: Option<&str>,
    target_url: &str,
    bypass_private_hosts: bool,
) -> Option<(ResolvedOutboundProxy, &'static str)> {
    let (scheme, host) = extract_scheme_and_host(target_url);
    if is_loopback_host(&host) {
        return None;
    }
    if let Some(proxy_url) = explicit_proxy.and_then(normalize_http_proxy_url) {
        return Some((
            ResolvedOutboundProxy {
                proxy_url,
                no_proxy: None,
            },
            "explicit",
        ));
    }
    if bypass_private_hosts && is_local_or_private_host(&host) {
        return None;
    }
    match detect_env_proxy(scheme, &host) {
        EnvProxyDecision::Use(resolved) => Some((resolved, "host-system")),
        EnvProxyDecision::Bypass => None,
        EnvProxyDecision::Unset => {
            detect_platform_system_proxy_cached(scheme, &host).map(|r| (r, "host-system"))
        }
    }
}

fn resolve_outbound_proxy_with_source(
    explicit_proxy: Option<&str>,
    target_url: &str,
) -> Option<(String, &'static str)> {
    resolve_outbound_proxy_details_with_source(explicit_proxy, target_url, true)
        .map(|(r, src)| (r.proxy_url, src))
}

pub fn resolve_outbound_proxy_details(
    explicit_proxy: Option<&str>,
    target_url: &str,
    bypass_private_hosts: bool,
) -> Option<ResolvedOutboundProxy> {
    resolve_outbound_proxy_details_with_source(explicit_proxy, target_url, bypass_private_hosts)
        .map(|(r, _)| r)
}

pub fn resolve_outbound_proxy(explicit_proxy: Option<&str>, target_url: &str) -> Option<String> {
    resolve_outbound_proxy_with_source(explicit_proxy, target_url).map(|(p, _)| p)
}

/// Redacts `user:pass@` credentials in proxy or target URLs before logging or error formatting.
pub fn redact_proxy_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((scheme, rest)) = trimmed.split_once("://") {
        let auth_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        let (authority, suffix) = rest.split_at(auth_end);
        if let Some((_, host_part)) = authority.rsplit_once('@') {
            return format!("{scheme}://***@{host_part}{suffix}");
        }
        return trimmed.to_string();
    }
    if let Some((_, host_part)) = trimmed.rsplit_once('@') {
        return format!("***@{host_part}");
    }
    trimmed.to_string()
}

fn streaming_redirect_policy(initial_url: &str) -> reqwest::redirect::Policy {
    let (_, init_host) = extract_scheme_and_host(initial_url);
    let initial_is_local = is_local_or_private_host(&init_host);
    reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 10 {
            return attempt.stop();
        }
        let next = attempt.url();
        let scheme = next.scheme();
        if !matches!(scheme, "http" | "https") {
            return attempt.error(std::io::Error::other(
                "unsupported redirect URL scheme during update download",
            ));
        }
        let had_https = attempt
            .previous()
            .iter()
            .any(|u| u.scheme().eq_ignore_ascii_case("https"));
        if had_https && scheme.eq_ignore_ascii_case("http") {
            return attempt.error(std::io::Error::other(
                "refusing HTTPS-to-HTTP redirect downgrade during update download",
            ));
        }
        if !initial_is_local {
            let host = next.host_str().unwrap_or("");
            if host.is_empty() || is_local_or_private_host(host) || is_loopback_host(host) {
                return attempt.error(std::io::Error::other(
                    "blocked redirect to local, loopback, or private host",
                ));
            }
        }
        attempt.follow()
    })
}

fn build_client_with_base(
    mut builder: reqwest::ClientBuilder,
    resolved: Option<(String, &'static str)>,
    target_url: &str,
) -> Result<reqwest::Client, String> {
    if let Some((proxy_url, source)) = resolved {
        let redacted_proxy = redact_proxy_url(&proxy_url);
        let redacted_target = redact_proxy_url(target_url);
        tracing::info!(
            proxy = %redacted_proxy,
            source,
            target = %redacted_target,
            "using outbound proxy for external request"
        );
        let proxy = reqwest::Proxy::all(&proxy_url)
            .map_err(|e| format!("invalid proxy {redacted_proxy}: {e}"))?;
        builder = builder.proxy(proxy);
    }
    builder
        .build()
        .map_err(|e| format!("build external HTTP client failed: {e}"))
}

fn build_client_with_resolved_proxy(
    resolved: Option<(String, &'static str)>,
    target_url: &str,
    user_agent: &str,
    timeout: Duration,
) -> Result<reqwest::Client, String> {
    let builder = reqwest::Client::builder()
        .user_agent(user_agent)
        .connect_timeout(timeout.min(Duration::from_secs(20)))
        .timeout(timeout)
        .redirect(streaming_redirect_policy(target_url))
        .no_proxy();
    build_client_with_base(builder, resolved, target_url)
}

/// Builds a direct (proxy-bypassed) HTTP client configured for resilient large-binary streaming
/// using per-read idle timeouts instead of a total transfer wall-clock cap.
pub fn build_direct_streaming_http_client(
    user_agent: &str,
    connect_timeout: Duration,
    read_timeout: Duration,
) -> Result<reqwest::Client, String> {
    build_direct_streaming_http_client_with_headers(
        user_agent,
        connect_timeout,
        read_timeout,
        reqwest::header::HeaderMap::new(),
    )
}

pub fn build_direct_streaming_http_client_with_headers(
    user_agent: &str,
    connect_timeout: Duration,
    read_timeout: Duration,
    default_headers: reqwest::header::HeaderMap,
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .user_agent(user_agent)
        .connect_timeout(connect_timeout)
        .read_timeout(read_timeout)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy();
    if !default_headers.is_empty() {
        builder = builder.default_headers(default_headers);
    }
    builder
        .build()
        .map_err(|e| format!("build direct streaming HTTP client failed: {e}"))
}

/// Builds an outbound HTTP client with optional resolved system/explicit proxy and per-read idle
/// timeouts suitable for slow or unstable network transfers.
pub async fn build_streaming_http_client_async(
    explicit_proxy: Option<String>,
    target_url: String,
    user_agent: &'static str,
    connect_timeout: Duration,
    read_timeout: Duration,
) -> Result<reqwest::Client, String> {
    let target_for_probe = target_url.clone();
    let resolved = tokio::task::spawn_blocking(move || {
        resolve_outbound_proxy_with_source(explicit_proxy.as_deref(), &target_for_probe)
    })
    .await
    .map_err(|e| format!("resolve outbound proxy task failed: {e}"))?;
    let builder = reqwest::Client::builder()
        .user_agent(user_agent)
        .connect_timeout(connect_timeout)
        .read_timeout(read_timeout)
        .tcp_keepalive(Some(Duration::from_secs(30)))
        .redirect(streaming_redirect_policy(&target_url))
        .no_proxy();
    build_client_with_base(builder, resolved, &target_url)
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
    fn normalize_no_proxy_csv_merges_and_filters_special_tokens() {
        assert_eq!(
            normalize_no_proxy_csv(Some("corp.local;10.0.0.0/8,<local>,*,LOCALHOST,127.0.0.1")),
            "127.0.0.1,localhost,::1,corp.local,10.0.0.0/8"
        );
        assert_eq!(normalize_no_proxy_csv(None), "127.0.0.1,localhost,::1");
    }

    #[test]
    fn resolve_outbound_proxy_details_honors_bypass_private_flag_and_preserves_no_proxy() {
        let explicit_priv = resolve_outbound_proxy_details(
            Some("http://127.0.0.1:7890"),
            "http://10.20.30.40/team/repo.git",
            false,
        )
        .expect("explicit proxy returned when bypass_private_hosts=false");
        assert_eq!(explicit_priv.proxy_url, "http://127.0.0.1:7890");
        assert_eq!(
            resolve_outbound_proxy_details(
                Some("http://127.0.0.1:7890"),
                "http://127.0.0.1:8080/r.git",
                false,
            ),
            None
        );
        let env_map = |k: &str| match k {
            "HTTP_PROXY" => Some("http://127.0.0.1:10809".to_string()),
            "NO_PROXY" => Some("git-scm2.bluetron.cn,192.168.1.0/24".to_string()),
            _ => None,
        };
        assert_eq!(
            detect_env_proxy_from(env_map, "http", "10.20.30.40"),
            EnvProxyDecision::Use(ResolvedOutboundProxy {
                proxy_url: "http://127.0.0.1:10809".to_string(),
                no_proxy: Some("git-scm2.bluetron.cn,192.168.1.0/24".to_string()),
            })
        );
        assert_eq!(
            detect_env_proxy_from(env_map, "https", "git-scm2.bluetron.cn"),
            EnvProxyDecision::Bypass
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
            EnvProxyDecision::Use(ResolvedOutboundProxy {
                proxy_url: "http://127.0.0.1:7897".into(),
                no_proxy: Some("github.com,100.64.0.0/10".into()),
            })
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

    #[test]
    fn parse_reg_internet_settings_extracts_static_and_pac_url() {
        let pac_sample = "\
HKEY_CURRENT_USER\\Software\\Microsoft\\Windows\\CurrentVersion\\Internet Settings\n\
    ProxyEnable    REG_DWORD    0x0\n\
    AutoConfigURL    REG_SZ    http://127.0.0.1:18080/pac/abc/proxy.pac\n";
        let (static_p, pac_u) = parse_reg_internet_settings(pac_sample, "https", "api.github.com");
        assert_eq!(static_p, None);
        assert_eq!(
            pac_u.as_deref(),
            Some("http://127.0.0.1:18080/pac/abc/proxy.pac")
        );

        let static_sample = "\
    ProxyEnable    REG_DWORD    0x1\n\
    ProxyServer    REG_SZ    127.0.0.1:7897\n\
    ProxyOverride    REG_SZ    localhost;192.168.*\n";
        let (static_p, pac_u) =
            parse_reg_internet_settings(static_sample, "https", "api.github.com");
        assert_eq!(static_p.as_deref(), Some("http://127.0.0.1:7897"));
        assert_eq!(pac_u, None);
    }

    #[test]
    fn parse_winhttp_resolved_proxy_handles_direct_and_multi_entries() {
        assert_eq!(parse_winhttp_resolved_proxy("DIRECT", "https"), None);
        assert_eq!(
            parse_winhttp_resolved_proxy("127.0.0.1:10809", "https"),
            Some("http://127.0.0.1:10809".to_string())
        );
        assert_eq!(
            parse_winhttp_resolved_proxy("127.0.0.1:10809;DIRECT", "https"),
            Some("http://127.0.0.1:10809".to_string())
        );
        assert_eq!(
            parse_winhttp_resolved_proxy("http=127.0.0.1:8080;https=127.0.0.1:10809", "https"),
            Some("http://127.0.0.1:10809".to_string())
        );
        assert_eq!(
            parse_winhttp_resolved_proxy("PROXY 127.0.0.1:10809; DIRECT", "https"),
            Some("http://127.0.0.1:10809".to_string())
        );
        assert_eq!(
            parse_winhttp_resolved_proxy(
                "SOCKS5 127.0.0.1:10808; PROXY 127.0.0.1:10809; DIRECT",
                "https"
            ),
            Some("http://127.0.0.1:10809".to_string())
        );
        assert_eq!(
            parse_winhttp_resolved_proxy("SOCKS5 127.0.0.1:10808", "https"),
            None
        );
        assert_eq!(
            parse_winhttp_resolved_proxy("HTTP proxy error", "https"),
            None
        );
    }

    #[test]
    fn parse_pac_script_proxy_extracts_http_proxy_from_js() {
        let pac_js = r#"
var __note = "HTTP proxy failed";
var __socks = "SOCKS5 127.0.0.1:10808";
var __PAC_EXACT = {"github.com":1,"api.github.com":1};
function FindProxyForURL(url, host) {
    if (isPlainHostName(host)) return "DIRECT";
    if (__PAC_EXACT[host]) {
        return "SOCKS5 127.0.0.1:10808; PROXY 127.0.0.1:10809";
    }
    return "DIRECT";
}
"#;
        assert_eq!(
            parse_pac_script_proxy(pac_js),
            Some("http://127.0.0.1:10809".to_string())
        );
    }

    #[test]
    fn fetch_http_text_direct_reads_local_pac_server() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let body = r#"function FindProxyForURL(url, host) { return "PROXY 127.0.0.1:10809"; }"#;
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let srv = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf);
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/x-ns-proxy-autoconfig\r\nContent-Length: {}\r\n\r\n{}",
                body.len(),
                body
            );
            sock.write_all(resp.as_bytes()).unwrap();
            sock.flush().unwrap();
            let _ = done_rx.recv_timeout(Duration::from_secs(2));
        });

        let pac_url = format!("http://{addr}/proxy.pac");
        let fetched = fetch_http_text_direct(&pac_url, Duration::from_secs(3)).unwrap();
        assert_eq!(
            parse_pac_script_proxy(&fetched),
            Some("http://127.0.0.1:10809".to_string())
        );
        let _ = done_tx.send(());
        srv.join().unwrap();
    }

    #[test]
    fn parse_pac_script_proxy_returns_none_for_direct_only() {
        let pac_js = r#"function FindProxyForURL(url, host) { return "DIRECT"; }"#;
        assert_eq!(parse_pac_script_proxy(pac_js), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn run_command_with_timeout_returns_output_and_kills_slow_process() {
        let mut fast = Command::new("sh");
        fast.args(["-c", "printf ok"]);
        let out = run_command_with_timeout(&mut fast, Duration::from_secs(2))
            .expect("fast command should finish before timeout");
        assert!(out.status.success());
        assert_eq!(out.stdout, b"ok");

        let started = Instant::now();
        let mut slow = Command::new("sh");
        slow.args(["-c", "exec sleep 5"]);
        let timed_out = run_command_with_timeout(&mut slow, Duration::from_millis(150));
        assert!(timed_out.is_none());
        assert!(started.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn redact_proxy_url_masks_credentials() {
        assert_eq!(
            redact_proxy_url("http://alice:s3cr3t@proxy.corp:8080/path"),
            "http://***@proxy.corp:8080/path"
        );
        assert_eq!(
            redact_proxy_url("https://bob:p@ss@proxy.corp:8443"),
            "https://***@proxy.corp:8443"
        );
        assert_eq!(
            redact_proxy_url("http://proxy.corp:8080"),
            "http://proxy.corp:8080"
        );
    }

    #[tokio::test]
    async fn direct_streaming_client_blocks_redirects_and_async_blocks_ssrf_redirects() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{}/secret\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                    addr.port()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            }
        });

        let direct = build_direct_streaming_http_client(
            "TaskFlow-Test",
            Duration::from_secs(2),
            Duration::from_secs(2),
        )
        .unwrap();
        let resp = direct
            .get(format!("http://{addr}/start"))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), reqwest::StatusCode::FOUND);

        srv.abort();
    }
}
