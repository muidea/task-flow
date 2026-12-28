use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicUsize, Ordering};

pub const TUNNEL_PROTOCOL_VERSION: u8 = 1;
pub const TUNNEL_DATA_CHUNK_SIZE: usize = 64 * 1024;
pub const TUNNEL_INITIAL_STREAM_WINDOW: u32 = 512 * 1024;
pub const TUNNEL_MAX_STREAM_WINDOW: usize = 64 * 1024 * 1024;
pub const TUNNEL_MAX_FRAME_PAYLOAD: usize = 256 * 1024;
pub const TUNNEL_MAX_CONCURRENT_STREAMS: u32 = 128;
pub const TUNNEL_ENDPOINT_PREFIX: &str = "tunnel://";

const FLAG_END_STREAM: u8 = 0x01;

const TAG_HELLO: u8 = 1;
const TAG_HELLO_ACK: u8 = 2;
const TAG_OPEN_STREAM: u8 = 3;
const TAG_RESP_HEAD: u8 = 4;
const TAG_DATA: u8 = 5;
const TAG_WINDOW_UPDATE: u8 = 6;
const TAG_END_STREAM: u8 = 7;
const TAG_RESET_STREAM: u8 = 8;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TunnelFrame {
    Hello {
        node_id: String,
        protocol_version: u8,
        agent_version: String,
        control_base_url: Option<String>,
        max_concurrent_streams: u32,
        initial_window_bytes: u32,
    },
    HelloAck {
        session_id: u64,
        accepted: bool,
        error: Option<String>,
        initial_window_bytes: u32,
        supports_builtin_git_tunnel: bool,
    },
    OpenStream {
        stream_id: u32,
        method: String,
        path_and_query: String,
        headers: Vec<(String, String)>,
        end_stream: bool,
    },
    RespHead {
        stream_id: u32,
        status: u16,
        headers: Vec<(String, String)>,
        end_stream: bool,
    },
    Data {
        stream_id: u32,
        end_stream: bool,
        payload: Vec<u8>,
    },
    WindowUpdate {
        stream_id: u32,
        credit: u32,
    },
    EndStream {
        stream_id: u32,
    },
    ResetStream {
        stream_id: u32,
        reason: String,
    },
}

#[derive(Serialize, Deserialize)]
struct HelloBody {
    node_id: String,
    protocol_version: u8,
    agent_version: String,
    #[serde(default)]
    control_base_url: Option<String>,
    max_concurrent_streams: u32,
    initial_window_bytes: u32,
}

#[derive(Serialize, Deserialize)]
struct HelloAckBody {
    session_id: u64,
    accepted: bool,
    #[serde(default)]
    error: Option<String>,
    initial_window_bytes: u32,
    #[serde(default)]
    supports_builtin_git_tunnel: bool,
}

#[derive(Serialize, Deserialize)]
struct OpenStreamBody {
    stream_id: u32,
    method: String,
    path_and_query: String,
    #[serde(default)]
    headers: Vec<(String, String)>,
    #[serde(default)]
    end_stream: bool,
}

#[derive(Serialize, Deserialize)]
struct RespHeadBody {
    stream_id: u32,
    status: u16,
    #[serde(default)]
    headers: Vec<(String, String)>,
    #[serde(default)]
    end_stream: bool,
}

fn encode_json_frame<T: Serialize>(tag: u8, value: &T) -> Result<Vec<u8>, String> {
    let json = serde_json::to_vec(value).map_err(|e| format!("encode tunnel JSON failed: {e}"))?;
    if json.len() > TUNNEL_MAX_FRAME_PAYLOAD {
        return Err(format!(
            "tunnel JSON payload {} exceeds max {}",
            json.len(),
            TUNNEL_MAX_FRAME_PAYLOAD
        ));
    }
    let mut out = Vec::with_capacity(2 + json.len());
    out.push(TUNNEL_PROTOCOL_VERSION);
    out.push(tag);
    out.extend_from_slice(&json);
    Ok(out)
}

pub fn encode_tunnel_frame(frame: &TunnelFrame) -> Result<Vec<u8>, String> {
    match frame {
        TunnelFrame::Hello {
            node_id,
            protocol_version,
            agent_version,
            control_base_url,
            max_concurrent_streams,
            initial_window_bytes,
        } => encode_json_frame(
            TAG_HELLO,
            &HelloBody {
                node_id: node_id.clone(),
                protocol_version: *protocol_version,
                agent_version: agent_version.clone(),
                control_base_url: control_base_url.clone(),
                max_concurrent_streams: *max_concurrent_streams,
                initial_window_bytes: *initial_window_bytes,
            },
        ),
        TunnelFrame::HelloAck {
            session_id,
            accepted,
            error,
            initial_window_bytes,
            supports_builtin_git_tunnel,
        } => encode_json_frame(
            TAG_HELLO_ACK,
            &HelloAckBody {
                session_id: *session_id,
                accepted: *accepted,
                error: error.clone(),
                initial_window_bytes: *initial_window_bytes,
                supports_builtin_git_tunnel: *supports_builtin_git_tunnel,
            },
        ),
        TunnelFrame::OpenStream {
            stream_id,
            method,
            path_and_query,
            headers,
            end_stream,
        } => encode_json_frame(
            TAG_OPEN_STREAM,
            &OpenStreamBody {
                stream_id: *stream_id,
                method: method.clone(),
                path_and_query: path_and_query.clone(),
                headers: headers.clone(),
                end_stream: *end_stream,
            },
        ),
        TunnelFrame::RespHead {
            stream_id,
            status,
            headers,
            end_stream,
        } => encode_json_frame(
            TAG_RESP_HEAD,
            &RespHeadBody {
                stream_id: *stream_id,
                status: *status,
                headers: headers.clone(),
                end_stream: *end_stream,
            },
        ),
        TunnelFrame::Data {
            stream_id,
            end_stream,
            payload,
        } => {
            if payload.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err(format!(
                    "tunnel data payload {} exceeds max {}",
                    payload.len(),
                    TUNNEL_MAX_FRAME_PAYLOAD
                ));
            }
            let mut out = Vec::with_capacity(7 + payload.len());
            out.push(TUNNEL_PROTOCOL_VERSION);
            out.push(TAG_DATA);
            out.extend_from_slice(&stream_id.to_be_bytes());
            out.push(if *end_stream { FLAG_END_STREAM } else { 0 });
            out.extend_from_slice(payload);
            Ok(out)
        }
        TunnelFrame::WindowUpdate { stream_id, credit } => {
            let mut out = Vec::with_capacity(10);
            out.push(TUNNEL_PROTOCOL_VERSION);
            out.push(TAG_WINDOW_UPDATE);
            out.extend_from_slice(&stream_id.to_be_bytes());
            out.extend_from_slice(&credit.to_be_bytes());
            Ok(out)
        }
        TunnelFrame::EndStream { stream_id } => {
            let mut out = Vec::with_capacity(6);
            out.push(TUNNEL_PROTOCOL_VERSION);
            out.push(TAG_END_STREAM);
            out.extend_from_slice(&stream_id.to_be_bytes());
            Ok(out)
        }
        TunnelFrame::ResetStream { stream_id, reason } => {
            let reason_bytes = reason.as_bytes();
            if reason_bytes.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err(format!(
                    "tunnel reset reason {} exceeds max {}",
                    reason_bytes.len(),
                    TUNNEL_MAX_FRAME_PAYLOAD
                ));
            }
            let mut out = Vec::with_capacity(6 + reason_bytes.len());
            out.push(TUNNEL_PROTOCOL_VERSION);
            out.push(TAG_RESET_STREAM);
            out.extend_from_slice(&stream_id.to_be_bytes());
            out.extend_from_slice(reason_bytes);
            Ok(out)
        }
    }
}

pub fn decode_tunnel_frame(bytes: &[u8]) -> Result<TunnelFrame, String> {
    if bytes.len() < 2 {
        return Err("tunnel frame too short".into());
    }
    let version = bytes[0];
    if version != TUNNEL_PROTOCOL_VERSION {
        return Err(format!("unsupported tunnel protocol version {version}"));
    }
    let tag = bytes[1];
    let rest = &bytes[2..];
    match tag {
        TAG_HELLO => {
            if rest.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel Hello frame exceeds max payload".into());
            }
            let b: HelloBody = serde_json::from_slice(rest)
                .map_err(|e| format!("decode Hello frame failed: {e}"))?;
            Ok(TunnelFrame::Hello {
                node_id: b.node_id,
                protocol_version: b.protocol_version,
                agent_version: b.agent_version,
                control_base_url: b.control_base_url,
                max_concurrent_streams: b.max_concurrent_streams,
                initial_window_bytes: b.initial_window_bytes,
            })
        }
        TAG_HELLO_ACK => {
            if rest.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel HelloAck frame exceeds max payload".into());
            }
            let b: HelloAckBody = serde_json::from_slice(rest)
                .map_err(|e| format!("decode HelloAck frame failed: {e}"))?;
            Ok(TunnelFrame::HelloAck {
                session_id: b.session_id,
                accepted: b.accepted,
                error: b.error,
                initial_window_bytes: b.initial_window_bytes,
                supports_builtin_git_tunnel: b.supports_builtin_git_tunnel,
            })
        }
        TAG_OPEN_STREAM => {
            if rest.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel OpenStream frame exceeds max payload".into());
            }
            let b: OpenStreamBody = serde_json::from_slice(rest)
                .map_err(|e| format!("decode OpenStream frame failed: {e}"))?;
            Ok(TunnelFrame::OpenStream {
                stream_id: b.stream_id,
                method: b.method,
                path_and_query: b.path_and_query,
                headers: b.headers,
                end_stream: b.end_stream,
            })
        }
        TAG_RESP_HEAD => {
            if rest.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel RespHead frame exceeds max payload".into());
            }
            let b: RespHeadBody = serde_json::from_slice(rest)
                .map_err(|e| format!("decode RespHead frame failed: {e}"))?;
            Ok(TunnelFrame::RespHead {
                stream_id: b.stream_id,
                status: b.status,
                headers: b.headers,
                end_stream: b.end_stream,
            })
        }
        TAG_DATA => {
            if rest.len() < 5 {
                return Err("tunnel Data frame too short".into());
            }
            let stream_id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            let flags = rest[4];
            let payload = &rest[5..];
            if payload.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel Data payload exceeds max".into());
            }
            Ok(TunnelFrame::Data {
                stream_id,
                end_stream: (flags & FLAG_END_STREAM) != 0,
                payload: payload.to_vec(),
            })
        }
        TAG_WINDOW_UPDATE => {
            if rest.len() != 8 {
                return Err(format!("invalid WindowUpdate frame length {}", rest.len()));
            }
            let stream_id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            let credit = u32::from_be_bytes([rest[4], rest[5], rest[6], rest[7]]);
            Ok(TunnelFrame::WindowUpdate { stream_id, credit })
        }
        TAG_END_STREAM => {
            if rest.len() != 4 {
                return Err(format!("invalid EndStream frame length {}", rest.len()));
            }
            let stream_id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            Ok(TunnelFrame::EndStream { stream_id })
        }
        TAG_RESET_STREAM => {
            if rest.len() < 4 {
                return Err("tunnel ResetStream frame too short".into());
            }
            let stream_id = u32::from_be_bytes([rest[0], rest[1], rest[2], rest[3]]);
            let reason_bytes = &rest[4..];
            if reason_bytes.len() > TUNNEL_MAX_FRAME_PAYLOAD {
                return Err("tunnel ResetStream reason exceeds max".into());
            }
            let reason = std::str::from_utf8(reason_bytes)
                .map_err(|e| format!("invalid UTF-8 in ResetStream reason: {e}"))?
                .to_string();
            Ok(TunnelFrame::ResetStream { stream_id, reason })
        }
        _ => Err(format!("unknown tunnel frame tag {tag}")),
    }
}

pub fn is_tunnel_endpoint(endpoint: &str) -> bool {
    let trimmed = endpoint.trim();
    if trimmed.len() <= TUNNEL_ENDPOINT_PREFIX.len() {
        return false;
    }
    trimmed[..TUNNEL_ENDPOINT_PREFIX.len()].eq_ignore_ascii_case(TUNNEL_ENDPOINT_PREFIX)
        && !trimmed[TUNNEL_ENDPOINT_PREFIX.len()..].trim().is_empty()
}

pub fn is_sim_endpoint(endpoint: &str) -> bool {
    endpoint.trim().starts_with("sim://")
}

pub fn parse_builtin_git_repo_segment(path: &str) -> Option<&str> {
    if path.is_empty()
        || path.chars().any(|c| c.is_control() || c.is_whitespace())
        || path.contains('\\')
        || path.contains("//")
        || path.contains("..")
    {
        return None;
    }
    let lower = path.to_ascii_lowercase();
    if lower.contains("%2f") || lower.contains("%5c") {
        return None;
    }
    let rest = path.strip_prefix("/git/")?;
    let ws_repo = match rest.find('/') {
        Some(idx) => &rest[..idx],
        None => rest,
    };
    if ws_repo.is_empty() {
        return None;
    }
    let ws_id = ws_repo.strip_suffix(".git").unwrap_or(ws_repo);
    crate::api::validate_workspace_id_segment(ws_id).ok()?;
    Some(ws_repo)
}

pub fn is_valid_builtin_git_tunnel_path(method: &str, path_and_query: &str) -> bool {
    if path_and_query.is_empty()
        || path_and_query
            .chars()
            .any(|c| c.is_control() || c.is_whitespace())
        || path_and_query.contains('\\')
        || path_and_query.contains('#')
    {
        return false;
    }
    let (path, _query_opt) = match path_and_query.split_once('?') {
        Some((p, q)) => (p, Some(q)),
        None => (path_and_query, None),
    };
    let Some(ws_repo) = parse_builtin_git_repo_segment(path) else {
        return false;
    };
    let Some(after_git) = path.strip_prefix("/git/") else {
        return false;
    };
    let Some(rest) = after_git.strip_prefix(ws_repo) else {
        return false;
    };
    let Some(tail) = rest.strip_prefix('/') else {
        return false;
    };
    matches!(
        (method.to_ascii_uppercase().as_str(), tail),
        ("GET", "info/refs") | ("POST", "git-upload-pack") | ("POST", "git-receive-pack")
    )
}

pub fn tunnel_endpoint_for(node_id: &str) -> String {
    format!("{TUNNEL_ENDPOINT_PREFIX}{}", node_id.trim())
}

pub fn saturating_add_tunnel_window(send_window: &AtomicUsize, credit: u32) {
    let add = credit as usize;
    loop {
        let cur = send_window.load(Ordering::Acquire);
        let next = cur.saturating_add(add).min(TUNNEL_MAX_STREAM_WINDOW);
        if send_window
            .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            break;
        }
    }
}

fn is_valid_nonzero_port(port_part: &str) -> bool {
    !port_part.is_empty()
        && port_part.bytes().all(|b| b.is_ascii_digit())
        && port_part.parse::<u16>().ok().is_some_and(|p| p > 0)
}

pub fn normalize_tunnel_control_base_url(raw: &str) -> Option<String> {
    if raw.chars().any(|c| c.is_control()) || raw.contains('\\') {
        return None;
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace()) {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    let (scheme, rest) = if let Some(after) = lower
        .strip_prefix("http://")
        .map(|_| &trimmed["http://".len()..])
    {
        ("http://", after)
    } else {
        let after = lower
            .strip_prefix("https://")
            .map(|_| &trimmed["https://".len()..])?;
        ("https://", after)
    };

    let without_qf = rest.split(['?', '#']).next().unwrap_or("");
    let (authority, path_raw) = match without_qf.find('/') {
        Some(idx) => (&without_qf[..idx], &without_qf[idx..]),
        None => (without_qf, ""),
    };
    if authority.is_empty() || authority.contains('@') {
        return None;
    }
    // Validate host portion exists even when port or IPv6 brackets are specified.
    if let Some(bracketed) = authority.strip_prefix('[') {
        let (host, tail) = bracketed.split_once(']')?;
        if host.is_empty() || host.contains('[') {
            return None;
        }
        if let Some(port_part) = tail.strip_prefix(':') {
            if !is_valid_nonzero_port(port_part) {
                return None;
            }
        } else if !tail.is_empty() {
            return None;
        }
    } else {
        if authority.contains('[') || authority.contains(']') {
            return None;
        }
        if let Some((host, port_part)) = authority.rsplit_once(':')
            && (host.is_empty() || host.contains(':') || !is_valid_nonzero_port(port_part))
        {
            return None;
        }
    }
    let clean_path = path_raw.trim_end_matches('/');
    Some(format!("{scheme}{authority}{clean_path}"))
}

pub fn filter_tunnel_headers<I>(headers: I) -> Vec<(String, String)>
where
    I: IntoIterator<Item = (String, String)>,
{
    headers
        .into_iter()
        .filter(|(k, v)| {
            if k.is_empty() || k.chars().any(|c| c.is_control() || c.is_whitespace()) {
                return false;
            }
            let name = k.trim();
            if name.is_empty() || v.chars().any(|c| c == '\r' || c == '\n' || c == '\0') {
                return false;
            }
            !matches!(
                name.to_ascii_lowercase().as_str(),
                "connection"
                    | "keep-alive"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "te"
                    | "trailers"
                    | "transfer-encoding"
                    | "upgrade"
                    | "host"
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tunnel_frames_round_trip_all_variants() {
        let frames = vec![
            TunnelFrame::Hello {
                node_id: "node-1".into(),
                protocol_version: TUNNEL_PROTOCOL_VERSION,
                agent_version: "0.2.0-rc.65".into(),
                control_base_url: Some("https://ctl.example.com:8443".into()),
                max_concurrent_streams: TUNNEL_MAX_CONCURRENT_STREAMS,
                initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
            },
            TunnelFrame::HelloAck {
                session_id: 42,
                accepted: true,
                error: None,
                initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
                supports_builtin_git_tunnel: true,
            },
            TunnelFrame::OpenStream {
                stream_id: 1,
                method: "POST".into(),
                path_and_query: "/agent/v1/workspaces/ws-1/input?tail=10".into(),
                headers: vec![
                    ("content-type".into(), "application/json".into()),
                    ("x-taskflow-cluster-token".into(), "tok".into()),
                ],
                end_stream: false,
            },
            TunnelFrame::RespHead {
                stream_id: 1,
                status: 200,
                headers: vec![
                    (
                        "content-type".into(),
                        "text/event-stream; charset=utf-8".into(),
                    ),
                    ("x-taskflow-tail-truncated".into(), "true".into()),
                ],
                end_stream: false,
            },
            TunnelFrame::Data {
                stream_id: 1,
                end_stream: false,
                payload: vec![0, 1, 2, 255, 128],
            },
            TunnelFrame::WindowUpdate {
                stream_id: 1,
                credit: 131072,
            },
            TunnelFrame::EndStream { stream_id: 1 },
            TunnelFrame::ResetStream {
                stream_id: 3,
                reason: "consumer dropped".into(),
            },
        ];

        for f in frames {
            let encoded = encode_tunnel_frame(&f).expect("encode");
            let decoded = decode_tunnel_frame(&encoded).expect("decode");
            assert_eq!(decoded, f);
        }
    }

    #[test]
    fn tunnel_frame_validation_rejects_bad_version_oversized_and_truncated() {
        assert!(decode_tunnel_frame(&[]).is_err());
        assert!(decode_tunnel_frame(&[1]).is_err());
        assert!(decode_tunnel_frame(&[99, TAG_END_STREAM, 0, 0, 0, 1]).is_err());
        assert!(decode_tunnel_frame(&[1, TAG_WINDOW_UPDATE, 0, 0, 0, 1]).is_err());
        assert!(decode_tunnel_frame(&[1, TAG_END_STREAM, 0, 0]).is_err());
        assert!(decode_tunnel_frame(&[1, 250, 0, 0, 0, 1]).is_err());

        let oversized = TunnelFrame::Data {
            stream_id: 1,
            end_stream: true,
            payload: vec![b'x'; TUNNEL_MAX_FRAME_PAYLOAD + 1],
        };
        assert!(encode_tunnel_frame(&oversized).is_err());
    }

    #[test]
    fn normalize_control_base_url_enforces_scheme_and_rejects_userinfo() {
        assert_eq!(
            normalize_tunnel_control_base_url("http://192.168.11.186:8080/"),
            Some("http://192.168.11.186:8080".into())
        );
        assert_eq!(
            normalize_tunnel_control_base_url("HTTPS://ctl.example.com:8443/prefix/?a=1#frag"),
            Some("https://ctl.example.com:8443/prefix".into())
        );
        assert_eq!(
            normalize_tunnel_control_base_url("http://[::1]:19080/"),
            Some("http://[::1]:19080".into())
        );
        assert_eq!(normalize_tunnel_control_base_url("ftp://host:21"), None);
        assert_eq!(
            normalize_tunnel_control_base_url("http://user:pw@host:80"),
            None
        );
        assert_eq!(
            normalize_tunnel_control_base_url("http://host:80\r\n"),
            None
        );
        assert_eq!(
            normalize_tunnel_control_base_url("http://host name:80"),
            None
        );
        assert_eq!(normalize_tunnel_control_base_url("http://"), None);
        assert_eq!(
            normalize_tunnel_control_base_url("http://evil.com\\@good.com:8080"),
            None
        );
        assert_eq!(normalize_tunnel_control_base_url("http://host:0"), None);
        assert_eq!(normalize_tunnel_control_base_url("http://host:+8080"), None);
        assert_eq!(normalize_tunnel_control_base_url("http://[::1]:0"), None);
        assert_eq!(normalize_tunnel_control_base_url("http://ho]st:8080"), None);
    }

    #[test]
    fn filter_tunnel_headers_strips_hop_by_hop_and_keeps_custom() {
        let filtered = filter_tunnel_headers(vec![
            ("Host".into(), "127.0.0.1:8081".into()),
            ("Connection".into(), "keep-alive".into()),
            ("Transfer-Encoding".into(), "chunked".into()),
            ("Upgrade".into(), "websocket".into()),
            ("Content-Type".into(), "application/json".into()),
            ("X-TaskFlow-Tail-Truncated".into(), "1".into()),
            ("Last-Event-ID".into(), "42".into()),
            ("X-Bad-Header\r\n".into(), "evil".into()),
        ]);
        assert_eq!(
            filtered,
            vec![
                ("Content-Type".into(), "application/json".into()),
                ("X-TaskFlow-Tail-Truncated".into(), "1".into()),
                ("Last-Event-ID".into(), "42".into()),
            ]
        );
    }

    #[test]
    fn tunnel_endpoint_helpers_work() {
        assert!(is_tunnel_endpoint("tunnel://node-a"));
        assert!(is_tunnel_endpoint("TUNNEL://node-a"));
        assert!(!is_tunnel_endpoint("tunnel://"));
        assert!(!is_tunnel_endpoint("tunnel://   "));
        assert!(!is_tunnel_endpoint("http://127.0.0.1:8081"));
        assert_eq!(tunnel_endpoint_for(" node-a "), "tunnel://node-a");
        assert!(is_sim_endpoint("sim://n1"));
        assert!(is_sim_endpoint("  sim://n1  "));
        assert!(!is_sim_endpoint("tunnel://n1"));
    }

    #[test]
    fn legacy_hello_ack_without_builtin_git_cap_decodes_false_and_true_round_trips() {
        let mut legacy = vec![TUNNEL_PROTOCOL_VERSION, TAG_HELLO_ACK];
        legacy.extend_from_slice(
            br#"{"session_id":7,"accepted":true,"error":null,"initial_window_bytes":524288}"#,
        );
        match decode_tunnel_frame(&legacy).expect("decode legacy HelloAck") {
            TunnelFrame::HelloAck {
                session_id,
                accepted,
                supports_builtin_git_tunnel,
                ..
            } => {
                assert_eq!(session_id, 7);
                assert!(accepted);
                assert!(!supports_builtin_git_tunnel);
            }
            other => panic!("unexpected frame: {other:?}"),
        }

        let modern = TunnelFrame::HelloAck {
            session_id: 9,
            accepted: true,
            error: None,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
            supports_builtin_git_tunnel: true,
        };
        let encoded = encode_tunnel_frame(&modern).expect("encode modern HelloAck");
        assert_eq!(
            decode_tunnel_frame(&encoded).expect("decode modern HelloAck"),
            modern
        );
    }

    #[test]
    fn builtin_git_tunnel_path_allowlist_accepts_only_three_git_routes() {
        assert_eq!(
            parse_builtin_git_repo_segment("/git/WS-20261228-6CB04C.git/info/refs"),
            Some("WS-20261228-6CB04C.git")
        );
        assert_eq!(parse_builtin_git_repo_segment("/git/WS-1"), Some("WS-1"));
        assert_eq!(parse_builtin_git_repo_segment("/git/../api/v1/nodes"), None);
        assert_eq!(
            parse_builtin_git_repo_segment("/git/WS-1%2fother/info/refs"),
            None
        );
        assert_eq!(parse_builtin_git_repo_segment("/api/v1/workspaces"), None);

        assert!(is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/WS-20261228-6CB04C.git/info/refs?service=git-upload-pack"
        ));
        assert!(is_valid_builtin_git_tunnel_path(
            "get",
            "/git/WS-1/info/refs?service=git-receive-pack"
        ));
        assert!(is_valid_builtin_git_tunnel_path(
            "POST",
            "/git/WS-20261228-6CB04C.git/git-upload-pack"
        ));
        assert!(is_valid_builtin_git_tunnel_path(
            "POST",
            "/git/WS-20261228-6CB04C/git-receive-pack"
        ));

        // Disallowed methods, paths, traversal, encoding, fragments.
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/api/v1/workspaces"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/internal/v1/nodes"
        ));
        assert!(!is_valid_builtin_git_tunnel_path("GET", "/healthz"));
        assert!(!is_valid_builtin_git_tunnel_path(
            "DELETE",
            "/git/WS-1.git/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/WS-1.git/git-upload-pack"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "POST",
            "/git/WS-1.git/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/../api/v1/nodes/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/WS-1%2fWS-2.git/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/WS-1%5cWS-2.git/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "//git/WS-1.git/info/refs"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "GET",
            "/git/WS-1.git/info/refs#frag"
        ));
        assert!(!is_valid_builtin_git_tunnel_path(
            "POST",
            "/git/WS-1.git/git-upload-pack/extra"
        ));
    }
}
