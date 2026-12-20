//! Cross-platform SSH `ProxyCommand` helper supporting HTTP CONNECT and SOCKS5 proxies
//! with automatic fallback to direct TCP connections.

use base64::Engine;
use std::{
    io::{Read, Write},
    net::{IpAddr, Shutdown, TcpStream, ToSocketAddrs},
    thread,
    time::{Duration, Instant},
};

const MAX_HTTP_HEADER_BYTES: usize = 8192;
const RELAY_BUF_BYTES: usize = 16 * 1024;
const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 8;
const MIN_CONNECT_TIMEOUT_SECS: u64 = 2;
const MAX_CONNECT_TIMEOUT_SECS: u64 = 30;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SshProxyScheme {
    Http,
    Socks5,
    Socks5h,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedSshProxy {
    pub scheme: SshProxyScheme,
    pub host: String,
    pub port: u16,
    pub username: Option<String>,
    pub password: Option<String>,
}

fn percent_decode(raw: &str) -> Result<String, String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err("invalid percent-encoding in proxy credentials".to_string());
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .map_err(|_| "invalid percent-encoding in proxy credentials".to_string())?;
            let val = u8::from_str_radix(hex, 16)
                .map_err(|_| "invalid percent-encoding in proxy credentials".to_string())?;
            out.push(val);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded = String::from_utf8(out)
        .map_err(|_| "proxy credentials are not valid UTF-8 after decoding".to_string())?;
    if decoded.chars().any(|c| matches!(c, '\0' | '\r' | '\n')) {
        return Err("proxy credentials contain forbidden control characters".to_string());
    }
    Ok(decoded)
}

fn parse_host_and_port(host_port: &str, default_port: u16) -> Result<(String, u16), String> {
    let trimmed = host_port.trim();
    if trimmed.is_empty() {
        return Err("proxy host is empty".to_string());
    }
    if trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("proxy host contains whitespace or control characters".to_string());
    }
    let (host, port) = if let Some(rest) = trimmed.strip_prefix('[') {
        let Some((h, after)) = rest.split_once(']') else {
            return Err("unclosed IPv6 bracket in proxy URL".to_string());
        };
        let port = if after.is_empty() {
            default_port
        } else if let Some(port_str) = after.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| "invalid port in proxy URL".to_string())?
        } else {
            return Err("invalid trailing characters after IPv6 proxy host".to_string());
        };
        (h.trim().to_string(), port)
    } else if let Some((h, port_str)) = trimmed.rsplit_once(':') {
        if h.contains(':') {
            return Err("IPv6 proxy host must be enclosed in brackets".to_string());
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| "invalid port in proxy URL".to_string())?;
        (h.trim().to_string(), port)
    } else {
        (trimmed.to_string(), default_port)
    };
    if host.is_empty() {
        return Err("proxy host is empty".to_string());
    }
    if host.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err("proxy host contains whitespace or control characters".to_string());
    }
    if port == 0 {
        return Err("proxy port must be non-zero".to_string());
    }
    Ok((host, port))
}

pub fn parse_ssh_proxy_url(raw: &str) -> Result<ParsedSshProxy, String> {
    if raw.chars().any(char::is_control) {
        return Err("proxy URL contains control characters".to_string());
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("proxy URL is empty".to_string());
    }
    let Some((scheme_raw, rest)) = trimmed.split_once("://") else {
        return Err(
            "proxy URL must include scheme (http://, socks5://, or socks5h://)".to_string(),
        );
    };
    let (scheme, default_port) = match scheme_raw.trim().to_ascii_lowercase().as_str() {
        "http" => (SshProxyScheme::Http, 80u16),
        "socks5" => (SshProxyScheme::Socks5, 1080u16),
        "socks5h" => (SshProxyScheme::Socks5h, 1080u16),
        other => {
            return Err(format!(
                "unsupported SSH proxy scheme '{other}' (expected http, socks5, or socks5h)"
            ));
        }
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    let (username, password, host_port) = if let Some((auth, hp)) = authority.rsplit_once('@') {
        let (u, p) = if let Some((u_raw, p_raw)) = auth.split_once(':') {
            (Some(percent_decode(u_raw)?), Some(percent_decode(p_raw)?))
        } else {
            (Some(percent_decode(auth)?), Some(String::new()))
        };
        (u, p, hp)
    } else {
        (None, None, authority)
    };
    let (host, port) = parse_host_and_port(host_port, default_port)?;
    Ok(ParsedSshProxy {
        scheme,
        host,
        port,
        username,
        password,
    })
}

fn validate_target(target_host: &str, target_port: u16) -> Result<String, String> {
    let host = target_host
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']');
    if host.is_empty() || host.len() > 255 {
        return Err("invalid SSH target host length".to_string());
    }
    if host
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '/' || c == '\\')
    {
        return Err("invalid characters in SSH target host".to_string());
    }
    if target_port == 0 {
        return Err("SSH target port must be non-zero".to_string());
    }
    Ok(host.to_string())
}

fn remaining_timeout(deadline: Instant) -> Result<Duration, String> {
    let now = Instant::now();
    if now >= deadline {
        Err("connection timed out".to_string())
    } else {
        Ok(deadline - now)
    }
}

fn connect_tcp_with_deadline(
    host: &str,
    port: u16,
    deadline: Instant,
) -> Result<TcpStream, String> {
    let clean_host = host.trim().trim_start_matches('[').trim_end_matches(']');
    let addrs: Vec<_> = (clean_host, port)
        .to_socket_addrs()
        .map_err(|e| format!("resolve {clean_host}:{port} failed: {e}"))?
        .collect();
    if addrs.is_empty() {
        return Err(format!("resolve {clean_host}:{port} returned no addresses"));
    }
    let mut last_err = None;
    for addr in addrs {
        let timeout = remaining_timeout(deadline)?;
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => return Ok(stream),
            Err(e) => last_err = Some(e),
        }
    }
    Err(format!(
        "connect {clean_host}:{port} failed: {}",
        last_err
            .map(|e| e.to_string())
            .unwrap_or_else(|| "unknown error".to_string())
    ))
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|idx| idx + 4)
}

fn connect_via_http_proxy(
    proxy: &ParsedSshProxy,
    target_host: &str,
    target_port: u16,
    deadline: Instant,
) -> Result<(TcpStream, Vec<u8>), String> {
    let mut stream = connect_tcp_with_deadline(&proxy.host, proxy.port, deadline)?;
    let io_timeout = remaining_timeout(deadline)?;
    stream
        .set_read_timeout(Some(io_timeout))
        .map_err(|e| format!("set proxy read timeout failed: {e}"))?;
    stream
        .set_write_timeout(Some(io_timeout))
        .map_err(|e| format!("set proxy write timeout failed: {e}"))?;

    let authority = if target_host.contains(':') && !target_host.starts_with('[') {
        format!("[{target_host}]:{target_port}")
    } else {
        format!("{target_host}:{target_port}")
    };
    let mut req = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n");
    if let Some(ref user) = proxy.username {
        let pass = proxy.password.as_deref().unwrap_or("");
        let encoded = base64::engine::general_purpose::STANDARD.encode(format!("{user}:{pass}"));
        req.push_str(&format!("Proxy-Authorization: Basic {encoded}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write HTTP CONNECT request failed: {e}"))?;
    stream
        .flush()
        .map_err(|e| format!("flush HTTP CONNECT request failed: {e}"))?;

    let mut buf = Vec::with_capacity(512);
    let mut chunk = [0u8; 1024];
    let header_end = loop {
        let timeout = remaining_timeout(deadline)?;
        let _ = stream.set_read_timeout(Some(timeout));
        let n = stream
            .read(&mut chunk)
            .map_err(|e| format!("read HTTP CONNECT response failed: {e}"))?;
        if n == 0 {
            return Err("HTTP proxy closed connection before completing headers".to_string());
        }
        buf.extend_from_slice(&chunk[..n]);
        if let Some(end) = find_header_end(&buf) {
            break end;
        }
        if buf.len() >= MAX_HTTP_HEADER_BYTES {
            return Err("HTTP CONNECT response headers exceeded 8192 bytes".to_string());
        }
    };

    let header_bytes = &buf[..header_end];
    let header_text = String::from_utf8_lossy(header_bytes);
    let status_line = header_text.lines().next().unwrap_or("").trim();
    let mut parts = status_line.split_whitespace();
    let version = parts.next().unwrap_or("");
    let code_str = parts.next().unwrap_or("");
    if !version.to_ascii_uppercase().starts_with("HTTP/1.") {
        return Err(format!("invalid HTTP CONNECT status line: {status_line}"));
    }
    let status_code = code_str
        .parse::<u16>()
        .map_err(|_| format!("invalid HTTP CONNECT status code: {status_line}"))?;
    if !(200..=299).contains(&status_code) {
        return Err(format!("HTTP proxy rejected CONNECT with {status_code}"));
    }

    let leftover = buf[header_end..].to_vec();
    Ok((stream, leftover))
}

fn connect_via_socks5_proxy(
    proxy: &ParsedSshProxy,
    target_host: &str,
    target_port: u16,
    deadline: Instant,
) -> Result<TcpStream, String> {
    let mut stream = connect_tcp_with_deadline(&proxy.host, proxy.port, deadline)?;
    let io_timeout = remaining_timeout(deadline)?;
    stream
        .set_read_timeout(Some(io_timeout))
        .map_err(|e| format!("set SOCKS5 read timeout failed: {e}"))?;
    stream
        .set_write_timeout(Some(io_timeout))
        .map_err(|e| format!("set SOCKS5 write timeout failed: {e}"))?;

    let has_creds = proxy.username.is_some();
    if has_creds {
        let user = proxy.username.as_deref().unwrap_or("");
        let pass = proxy.password.as_deref().unwrap_or("");
        if user.len() > 255 || pass.len() > 255 {
            return Err("SOCKS5 credentials exceed 255 bytes".to_string());
        }
        stream
            .write_all(&[0x05, 0x02, 0x00, 0x02])
            .map_err(|e| format!("write SOCKS5 greeting failed: {e}"))?;
    } else {
        stream
            .write_all(&[0x05, 0x01, 0x00])
            .map_err(|e| format!("write SOCKS5 greeting failed: {e}"))?;
    }
    stream
        .flush()
        .map_err(|e| format!("flush SOCKS5 greeting failed: {e}"))?;

    let mut method_resp = [0u8; 2];
    stream
        .read_exact(&mut method_resp)
        .map_err(|e| format!("read SOCKS5 method response failed: {e}"))?;
    if method_resp[0] != 0x05 {
        return Err("invalid SOCKS5 version in method response".to_string());
    }
    match method_resp[1] {
        0x00 => {}
        0x02 if has_creds => {
            let user = proxy.username.as_deref().unwrap_or("").as_bytes();
            let pass = proxy.password.as_deref().unwrap_or("").as_bytes();
            let mut auth_req = Vec::with_capacity(3 + user.len() + pass.len());
            auth_req.push(0x01);
            auth_req.push(user.len() as u8);
            auth_req.extend_from_slice(user);
            auth_req.push(pass.len() as u8);
            auth_req.extend_from_slice(pass);
            stream
                .write_all(&auth_req)
                .map_err(|e| format!("write SOCKS5 auth request failed: {e}"))?;
            stream
                .flush()
                .map_err(|e| format!("flush SOCKS5 auth request failed: {e}"))?;
            let mut auth_resp = [0u8; 2];
            stream
                .read_exact(&mut auth_resp)
                .map_err(|e| format!("read SOCKS5 auth response failed: {e}"))?;
            if auth_resp[0] != 0x01 || auth_resp[1] != 0x00 {
                return Err("SOCKS5 username/password authentication failed".to_string());
            }
        }
        0xff => return Err("SOCKS5 proxy rejected authentication methods".to_string()),
        other => {
            return Err(format!(
                "SOCKS5 proxy selected unsupported auth method 0x{other:02x}"
            ));
        }
    }

    let mut req = Vec::with_capacity(6 + target_host.len());
    req.extend_from_slice(&[0x05, 0x01, 0x00]);
    if let Ok(ip) = target_host.parse::<IpAddr>() {
        match ip {
            IpAddr::V4(v4) => {
                req.push(0x01);
                req.extend_from_slice(&v4.octets());
            }
            IpAddr::V6(v6) => {
                req.push(0x04);
                req.extend_from_slice(&v6.octets());
            }
        }
    } else {
        let host_bytes = target_host.as_bytes();
        if host_bytes.len() > 255 {
            return Err("SOCKS5 target hostname exceeds 255 bytes".to_string());
        }
        req.push(0x03);
        req.push(host_bytes.len() as u8);
        req.extend_from_slice(host_bytes);
    }
    req.extend_from_slice(&target_port.to_be_bytes());

    let io_timeout = remaining_timeout(deadline)?;
    let _ = stream.set_write_timeout(Some(io_timeout));
    let _ = stream.set_read_timeout(Some(io_timeout));
    stream
        .write_all(&req)
        .map_err(|e| format!("write SOCKS5 CONNECT request failed: {e}"))?;
    stream
        .flush()
        .map_err(|e| format!("flush SOCKS5 CONNECT request failed: {e}"))?;

    let mut reply = [0u8; 4];
    stream
        .read_exact(&mut reply)
        .map_err(|e| format!("read SOCKS5 CONNECT reply failed: {e}"))?;
    if reply[0] != 0x05 {
        return Err("invalid SOCKS5 version in CONNECT reply".to_string());
    }
    if reply[1] != 0x00 {
        return Err(format!(
            "SOCKS5 CONNECT failed with code 0x{:02x}",
            reply[1]
        ));
    }
    let drain_len = match reply[3] {
        0x01 => 4usize + 2,
        0x03 => {
            let mut len_buf = [0u8; 1];
            stream
                .read_exact(&mut len_buf)
                .map_err(|e| format!("read SOCKS5 bound domain length failed: {e}"))?;
            len_buf[0] as usize + 2
        }
        0x04 => 16usize + 2,
        other => {
            return Err(format!(
                "invalid SOCKS5 address type 0x{other:02x} in CONNECT reply"
            ));
        }
    };
    let mut drain_buf = vec![0u8; drain_len];
    stream
        .read_exact(&mut drain_buf)
        .map_err(|e| format!("read SOCKS5 bound address failed: {e}"))?;

    Ok(stream)
}

pub fn connect_target_with_proxy_fallback(
    proxy_url: Option<&str>,
    target_host: &str,
    target_port: u16,
    connect_timeout: Duration,
) -> Result<(TcpStream, Vec<u8>), String> {
    let clean_target = validate_target(target_host, target_port)?;
    let proxy_raw = proxy_url.map(str::trim).filter(|s| !s.is_empty());
    let mut proxy_err_msg = None;

    if let Some(raw) = proxy_raw {
        let redacted = taskflow_updater::redact_proxy_url(raw);
        let deadline = Instant::now() + connect_timeout;
        let proxy_res = parse_ssh_proxy_url(raw).and_then(|parsed| match parsed.scheme {
            SshProxyScheme::Http => {
                connect_via_http_proxy(&parsed, &clean_target, target_port, deadline)
            }
            SshProxyScheme::Socks5 | SshProxyScheme::Socks5h => {
                connect_via_socks5_proxy(&parsed, &clean_target, target_port, deadline)
                    .map(|s| (s, Vec::new()))
            }
        });
        match proxy_res {
            Ok((stream, leftover)) => {
                let _ = stream.set_read_timeout(None);
                let _ = stream.set_write_timeout(None);
                let _ = stream.set_nodelay(true);
                return Ok((stream, leftover));
            }
            Err(err) => {
                proxy_err_msg = Some(format!("proxy {redacted} failed: {err}"));
            }
        }
    }

    let direct_timeout = if proxy_err_msg.is_some() {
        connect_timeout.max(Duration::from_secs(5))
    } else {
        connect_timeout
    };
    match connect_tcp_with_deadline(&clean_target, target_port, Instant::now() + direct_timeout) {
        Ok(stream) => {
            let _ = stream.set_read_timeout(None);
            let _ = stream.set_write_timeout(None);
            let _ = stream.set_nodelay(true);
            Ok((stream, Vec::new()))
        }
        Err(direct_err) => {
            if let Some(p_err) = proxy_err_msg {
                Err(format!(
                    "{p_err}; direct connect to {clean_target}:{target_port} failed: {direct_err}"
                ))
            } else {
                Err(direct_err)
            }
        }
    }
}

pub fn relay_tcp_with_io<R, W>(
    mut stream: TcpStream,
    leftover: &[u8],
    mut stdin_reader: R,
    mut stdout_writer: W,
) -> std::io::Result<()>
where
    R: Read + Send + 'static,
    W: Write,
{
    if !leftover.is_empty() {
        stdout_writer.write_all(leftover)?;
        stdout_writer.flush()?;
    }

    let mut tcp_write = stream.try_clone()?;
    thread::spawn(move || {
        let mut buf = [0u8; RELAY_BUF_BYTES];
        loop {
            match stdin_reader.read(&mut buf) {
                Ok(0) => {
                    let _ = tcp_write.shutdown(Shutdown::Write);
                    break;
                }
                Ok(n) => {
                    if tcp_write.write_all(&buf[..n]).is_err() {
                        let _ = tcp_write.shutdown(Shutdown::Both);
                        break;
                    }
                    let _ = tcp_write.flush();
                }
                Err(_) => {
                    let _ = tcp_write.shutdown(Shutdown::Both);
                    break;
                }
            }
        }
    });

    let mut buf = [0u8; RELAY_BUF_BYTES];
    loop {
        match stream.read(&mut buf) {
            Ok(0) => {
                let _ = stdout_writer.flush();
                let _ = stream.shutdown(Shutdown::Both);
                return Ok(());
            }
            Ok(n) => {
                if let Err(err) = stdout_writer.write_all(&buf[..n]) {
                    let _ = stream.shutdown(Shutdown::Both);
                    return Err(err);
                }
                if let Err(err) = stdout_writer.flush() {
                    let _ = stream.shutdown(Shutdown::Both);
                    return Err(err);
                }
            }
            Err(_) => {
                let _ = stdout_writer.flush();
                let _ = stream.shutdown(Shutdown::Both);
                return Ok(());
            }
        }
    }
}

pub fn run_ssh_proxy_connect_cli(args: &[String]) -> Result<(), String> {
    if args.len() != 2 {
        return Err("usage: taskflow-agent --ssh-proxy-connect <host> <port>".to_string());
    }
    let target_host = args[0].as_str();
    let target_port: u16 = args[1]
        .parse()
        .map_err(|_| "invalid target port".to_string())?;
    let proxy_url = std::env::var("TASKFLOW_SSH_PROXY_URL").ok();
    let timeout_secs = std::env::var("TASKFLOW_SSH_PROXY_CONNECT_TIMEOUT_SECS")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_CONNECT_TIMEOUT_SECS)
        .clamp(MIN_CONNECT_TIMEOUT_SECS, MAX_CONNECT_TIMEOUT_SECS);

    let (stream, leftover) = connect_target_with_proxy_fallback(
        proxy_url.as_deref(),
        target_host,
        target_port,
        Duration::from_secs(timeout_secs),
    )?;
    relay_tcp_with_io(stream, &leftover, std::io::stdin(), std::io::stdout())
        .map_err(|e| format!("SSH proxy relay error: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::{Arc, Mutex, mpsc};

    #[test]
    fn parse_ssh_proxy_url_handles_http_socks5_auth_ipv6_and_rejects_invalid() {
        let http = parse_ssh_proxy_url("http://user%40org:p%3Ass@127.0.0.1:10809").unwrap();
        assert_eq!(http.scheme, SshProxyScheme::Http);
        assert_eq!(http.host, "127.0.0.1");
        assert_eq!(http.port, 10809);
        assert_eq!(http.username.as_deref(), Some("user@org"));
        assert_eq!(http.password.as_deref(), Some("p:ss"));

        let http_def = parse_ssh_proxy_url("http://proxy.local/").unwrap();
        assert_eq!(http_def.port, 80);
        assert_eq!(http_def.username, None);

        let socks = parse_ssh_proxy_url("socks5://[::1]:1080").unwrap();
        assert_eq!(socks.scheme, SshProxyScheme::Socks5);
        assert_eq!(socks.host, "::1");
        assert_eq!(socks.port, 1080);

        let socks5h = parse_ssh_proxy_url("socks5h://proxy.example.com").unwrap();
        assert_eq!(socks5h.scheme, SshProxyScheme::Socks5h);
        assert_eq!(socks5h.host, "proxy.example.com");
        assert_eq!(socks5h.port, 1080);

        assert!(parse_ssh_proxy_url("").is_err());
        assert!(parse_ssh_proxy_url("https://proxy:8443").is_err());
        assert!(parse_ssh_proxy_url("ftp://proxy:21").is_err());
        assert!(parse_ssh_proxy_url("http://127.0.0.1:0").is_err());
        assert!(parse_ssh_proxy_url("http://127.0.0.1:8080\r\nEvil: 1").is_err());
        assert!(parse_ssh_proxy_url("http://user%0d%0a:pass@127.0.0.1:8080").is_err());
        assert!(parse_ssh_proxy_url("http://[::1").is_err());
    }

    #[test]
    fn http_connect_proxy_tunnels_with_basic_auth_and_preserves_leftover_bytes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let captured_req = Arc::new(Mutex::new(String::new()));
        let captured_clone = captured_req.clone();

        let server = thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = Vec::new();
            let mut tmp = [0u8; 512];
            loop {
                let n = sock.read(&mut tmp).unwrap();
                if n == 0 {
                    break;
                }
                buf.extend_from_slice(&tmp[..n]);
                if find_header_end(&buf).is_some() {
                    break;
                }
            }
            *captured_clone.lock().unwrap() = String::from_utf8_lossy(&buf).to_string();
            // Send 200 response AND early SSH banner in the very same write.
            sock.write_all(b"HTTP/1.1 200 Connection Established\r\n\r\nSSH-2.0-Mock\r\n")
                .unwrap();
            sock.flush().unwrap();
            let mut echo = [0u8; 4];
            sock.read_exact(&mut echo).unwrap();
            sock.write_all(&echo).unwrap();
            sock.flush().unwrap();
        });

        let proxy_url = format!("http://alice:s3cr3t@127.0.0.1:{}", addr.port());
        let (mut stream, leftover) = connect_target_with_proxy_fallback(
            Some(&proxy_url),
            "ssh.github.com",
            443,
            Duration::from_secs(3),
        )
        .unwrap();

        assert_eq!(leftover, b"SSH-2.0-Mock\r\n");
        stream.write_all(b"PING").unwrap();
        stream.flush().unwrap();
        let mut resp = [0u8; 4];
        stream.read_exact(&mut resp).unwrap();
        assert_eq!(&resp, b"PING");

        server.join().unwrap();
        let req_text = captured_req.lock().unwrap().clone();
        assert!(req_text.starts_with("CONNECT ssh.github.com:443 HTTP/1.1\r\n"));
        let expected_auth = base64::engine::general_purpose::STANDARD.encode("alice:s3cr3t");
        assert!(req_text.contains(&format!("Proxy-Authorization: Basic {expected_auth}\r\n")));
    }

    #[test]
    fn http_connect_proxy_403_and_unreachable_fall_back_to_direct_tcp() {
        let direct_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let direct_port = direct_listener.local_addr().unwrap().port();
        let direct_srv = thread::spawn(move || {
            for _ in 0..2 {
                let (mut s, _) = direct_listener.accept().unwrap();
                s.write_all(b"DIRECT-OK").unwrap();
                s.flush().unwrap();
            }
        });

        let proxy_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_port = proxy_listener.local_addr().unwrap().port();
        let proxy_srv = thread::spawn(move || {
            let (mut s, _) = proxy_listener.accept().unwrap();
            let mut tmp = [0u8; 512];
            let _ = s.read(&mut tmp);
            s.write_all(b"HTTP/1.1 403 Forbidden\r\n\r\n").unwrap();
            s.flush().unwrap();
        });

        let (mut s1, leftover1) = connect_target_with_proxy_fallback(
            Some(&format!("http://127.0.0.1:{proxy_port}")),
            "127.0.0.1",
            direct_port,
            Duration::from_secs(3),
        )
        .unwrap();
        assert!(leftover1.is_empty());
        let mut out1 = [0u8; 9];
        s1.read_exact(&mut out1).unwrap();
        assert_eq!(&out1, b"DIRECT-OK");
        proxy_srv.join().unwrap();

        // Now connect with an unreachable proxy port (dropped listener).
        let dead_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let dead_port = dead_listener.local_addr().unwrap().port();
        drop(dead_listener);

        let (mut s2, leftover2) = connect_target_with_proxy_fallback(
            Some(&format!("http://127.0.0.1:{dead_port}")),
            "127.0.0.1",
            direct_port,
            Duration::from_secs(3),
        )
        .unwrap();
        assert!(leftover2.is_empty());
        let mut out2 = [0u8; 9];
        s2.read_exact(&mut out2).unwrap();
        assert_eq!(&out2, b"DIRECT-OK");
        direct_srv.join().unwrap();
    }

    #[test]
    fn socks5_proxy_tunnels_no_auth_and_user_pass_auth() {
        // Case 1: no-auth SOCKS5
        let l1 = TcpListener::bind("127.0.0.1:0").unwrap();
        let p1 = l1.local_addr().unwrap().port();
        let t1 = thread::spawn(move || {
            let (mut s, _) = l1.accept().unwrap();
            let mut greet = [0u8; 3];
            s.read_exact(&mut greet).unwrap();
            assert_eq!(greet, [0x05, 0x01, 0x00]);
            s.write_all(&[0x05, 0x00]).unwrap();
            let mut hdr = [0u8; 4];
            s.read_exact(&mut hdr).unwrap();
            assert_eq!(&hdr[..3], &[0x05, 0x01, 0x00]);
            assert_eq!(hdr[3], 0x03);
            let mut len = [0u8; 1];
            s.read_exact(&mut len).unwrap();
            let mut host_port = vec![0u8; len[0] as usize + 2];
            s.read_exact(&mut host_port).unwrap();
            assert_eq!(&host_port[..len[0] as usize], b"ssh.github.com");
            assert_eq!(
                u16::from_be_bytes([host_port[len[0] as usize], host_port[len[0] as usize + 1]]),
                443
            );
            s.write_all(&[0x05, 0x00, 0x00, 0x01, 127, 0, 0, 1, 0x00, 0x50])
                .unwrap();
            s.write_all(b"OK1").unwrap();
            s.flush().unwrap();
        });
        let (mut s1, _) = connect_target_with_proxy_fallback(
            Some(&format!("socks5://127.0.0.1:{p1}")),
            "ssh.github.com",
            443,
            Duration::from_secs(3),
        )
        .unwrap();
        let mut b1 = [0u8; 3];
        s1.read_exact(&mut b1).unwrap();
        assert_eq!(&b1, b"OK1");
        t1.join().unwrap();

        // Case 2: RFC 1929 username/password SOCKS5h
        let l2 = TcpListener::bind("127.0.0.1:0").unwrap();
        let p2 = l2.local_addr().unwrap().port();
        let t2 = thread::spawn(move || {
            let (mut s, _) = l2.accept().unwrap();
            let mut greet = [0u8; 4];
            s.read_exact(&mut greet).unwrap();
            assert_eq!(greet, [0x05, 0x02, 0x00, 0x02]);
            s.write_all(&[0x05, 0x02]).unwrap();
            let mut auth_hdr = [0u8; 2];
            s.read_exact(&mut auth_hdr).unwrap();
            assert_eq!(auth_hdr[0], 0x01);
            let mut user = vec![0u8; auth_hdr[1] as usize];
            s.read_exact(&mut user).unwrap();
            let mut plen = [0u8; 1];
            s.read_exact(&mut plen).unwrap();
            let mut pass = vec![0u8; plen[0] as usize];
            s.read_exact(&mut pass).unwrap();
            assert_eq!(user, b"bob");
            assert_eq!(pass, b"pw99");
            s.write_all(&[0x01, 0x00]).unwrap();
            let mut hdr = [0u8; 4];
            s.read_exact(&mut hdr).unwrap();
            assert_eq!(hdr[3], 0x01);
            let mut rest = [0u8; 6];
            s.read_exact(&mut rest).unwrap();
            assert_eq!(&rest[..4], &[127, 0, 0, 1]);
            assert_eq!(u16::from_be_bytes([rest[4], rest[5]]), 2222);
            s.write_all(&[0x05, 0x00, 0x00, 0x04]).unwrap();
            s.write_all(&[0u8; 18]).unwrap();
            s.write_all(b"OK2").unwrap();
            s.flush().unwrap();
        });
        let (mut s2, _) = connect_target_with_proxy_fallback(
            Some(&format!("socks5h://bob:pw99@127.0.0.1:{p2}")),
            "127.0.0.1",
            2222,
            Duration::from_secs(3),
        )
        .unwrap();
        let mut b2 = [0u8; 3];
        s2.read_exact(&mut b2).unwrap();
        assert_eq!(&b2, b"OK2");
        t2.join().unwrap();
    }

    #[test]
    fn proxy_and_direct_failure_redacts_credentials() {
        let dead_proxy = TcpListener::bind("127.0.0.1:0").unwrap();
        let proxy_port = dead_proxy.local_addr().unwrap().port();
        drop(dead_proxy);

        let dead_target = TcpListener::bind("127.0.0.1:0").unwrap();
        let target_port = dead_target.local_addr().unwrap().port();
        drop(dead_target);

        let err = connect_target_with_proxy_fallback(
            Some(&format!(
                "http://secret_user:top_secret_pw@127.0.0.1:{proxy_port}"
            )),
            "127.0.0.1",
            target_port,
            Duration::from_secs(2),
        )
        .unwrap_err();
        assert!(err.contains("***@127.0.0.1"), "err was: {err}");
        assert!(
            !err.contains("secret_user"),
            "leaked username in err: {err}"
        );
        assert!(
            !err.contains("top_secret_pw"),
            "leaked password in err: {err}"
        );
    }

    #[test]
    fn relay_tcp_with_io_handles_half_close_without_deadlock() {
        struct BlockingReader {
            rx: mpsc::Receiver<Vec<u8>>,
        }
        impl Read for BlockingReader {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                match self.rx.recv() {
                    Ok(data) => {
                        let n = data.len().min(buf.len());
                        buf[..n].copy_from_slice(&data[..n]);
                        Ok(n)
                    }
                    Err(_) => Ok(0),
                }
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut got = [0u8; 5];
            s.read_exact(&mut got).unwrap();
            assert_eq!(&got, b"HELLO");
            s.write_all(b"WORLD").unwrap();
            s.flush().unwrap();
            let _ = s.shutdown(Shutdown::Both);
        });

        let stream = TcpStream::connect(addr).unwrap();
        let (tx, rx) = mpsc::channel();
        tx.send(b"HELLO".to_vec()).unwrap();
        // Deliberately keep `tx` open so stdin reader stays blocked after remote closes!
        let mut stdout_buf = Vec::new();
        relay_tcp_with_io(stream, b"BANNER:", BlockingReader { rx }, &mut stdout_buf).unwrap();
        srv.join().unwrap();
        drop(tx);
        assert_eq!(stdout_buf, b"BANNER:WORLD");
    }
}
