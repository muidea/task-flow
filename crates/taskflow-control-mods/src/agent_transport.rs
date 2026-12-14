use crate::agent_tunnel::AgentTunnelHub;
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
};
use futures_util::{Stream, StreamExt, stream};
use modorch::ServiceHandle;
use serde::{Serialize, de::DeserializeOwned};
use std::{fmt, pin::Pin, time::Duration};
use taskflow_proto::{
    NodeAdminStatus, NodeConnectionMode, NodeHealthStatus, TaskFlowError, WorkerNode,
    WorkerNodeView, is_tunnel_endpoint,
};

const MAX_BUFFERED_RPC_BODY_BYTES: usize = 64 * 1024 * 1024;

#[derive(Debug, Clone)]
pub enum AgentTransportError {
    TunnelOffline(String),
    Transport(String),
}

impl AgentTransportError {
    pub fn is_offline(&self) -> bool {
        matches!(self, Self::TunnelOffline(_))
    }

    pub fn into_taskflow_error(self, context: &str) -> TaskFlowError {
        match self {
            Self::TunnelOffline(msg) => {
                TaskFlowError::NodeNotSchedulable(format!("{context}: {msg}"))
            }
            Self::Transport(msg) => TaskFlowError::Internal(format!("{context}: {msg}")),
        }
    }
}

impl fmt::Display for AgentTransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TunnelOffline(msg) | Self::Transport(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for AgentTransportError {}

pub type AgentByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, std::io::Error>> + Send>>;

pub enum AgentResponseBody {
    Empty,
    Buffered(Bytes),
    Reqwest(reqwest::Response),
    Tunnel(crate::agent_tunnel::TunnelResponseStream),
}

pub struct AgentHttpResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: AgentResponseBody,
    body_deadline: Option<tokio::time::Instant>,
}

async fn read_tunnel_stream_bounded<S>(
    mut s: S,
    deadline: Option<tokio::time::Instant>,
    max_bytes: usize,
) -> Result<Bytes, String>
where
    S: Stream<Item = Result<Bytes, std::io::Error>> + Unpin,
{
    let mut buf = Vec::new();
    loop {
        let next_res = match deadline {
            Some(dl) => tokio::time::timeout_at(dl, s.next())
                .await
                .map_err(|_| "read tunnel response body timed out".to_string())?,
            None => s.next().await,
        };
        let Some(chunk_res) = next_res else {
            break;
        };
        let chunk = chunk_res.map_err(|e| format!("read tunnel body failed: {e}"))?;
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return Err(format!(
                "tunnel buffered response body exceeds {max_bytes} bytes limit"
            ));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

impl AgentHttpResponse {
    pub fn status(&self) -> StatusCode {
        self.status
    }

    pub fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub async fn bytes(self) -> Result<Bytes, String> {
        match self.body {
            AgentResponseBody::Empty => Ok(Bytes::new()),
            AgentResponseBody::Buffered(b) => Ok(b),
            AgentResponseBody::Reqwest(resp) => resp
                .bytes()
                .await
                .map_err(|e| format!("read response bytes failed: {}", format_reqwest_error(&e))),
            AgentResponseBody::Tunnel(s) => {
                read_tunnel_stream_bounded(s, self.body_deadline, MAX_BUFFERED_RPC_BODY_BYTES).await
            }
        }
    }

    pub async fn text(self) -> Result<String, String> {
        let bytes = self.bytes().await?;
        Ok(String::from_utf8_lossy(&bytes).to_string())
    }

    pub async fn json<T: DeserializeOwned>(self) -> Result<T, String> {
        let bytes = self.bytes().await?;
        serde_json::from_slice(&bytes).map_err(|e| format!("decode response JSON failed: {e}"))
    }

    pub fn into_bytes_stream(self) -> AgentByteStream {
        match self.body {
            AgentResponseBody::Empty => Box::pin(stream::empty()),
            AgentResponseBody::Buffered(b) => {
                if b.is_empty() {
                    Box::pin(stream::empty())
                } else {
                    Box::pin(stream::once(async move { Ok(b) }))
                }
            }
            AgentResponseBody::Reqwest(resp) => {
                let mapped = resp
                    .bytes_stream()
                    .map(|res| res.map_err(|e| std::io::Error::other(format_reqwest_error(&e))));
                Box::pin(mapped)
            }
            AgentResponseBody::Tunnel(s) => Box::pin(s),
        }
    }
}

pub fn format_reqwest_error(err: &reqwest::Error) -> String {
    let mut out = err.to_string();
    let mut cur: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(err);
    let mut depth = 0usize;
    while let Some(src) = cur {
        if depth >= 6 {
            break;
        }
        let s = src.to_string();
        if !s.is_empty() && !out.contains(&s) {
            out.push_str(" -> ");
            out.push_str(&s);
        }
        cur = src.source();
        depth += 1;
    }
    out
}

#[derive(Clone)]
pub struct AgentTransport {
    hub: Option<ServiceHandle<AgentTunnelHub>>,
    http: reqwest::Client,
    stream_http: reqwest::Client,
    cluster_token: String,
}

impl AgentTransport {
    pub fn new(
        hub: Option<ServiceHandle<AgentTunnelHub>>,
        http: reqwest::Client,
        stream_http: reqwest::Client,
        cluster_token: String,
    ) -> Self {
        Self {
            hub,
            http,
            stream_http,
            cluster_token: cluster_token.trim().to_string(),
        }
    }

    pub fn direct_only(http: reqwest::Client, cluster_token: String) -> Self {
        Self {
            hub: None,
            http: http.clone(),
            stream_http: http,
            cluster_token: cluster_token.trim().to_string(),
        }
    }

    pub fn cluster_token(&self) -> &str {
        &self.cluster_token
    }

    pub fn hub_handle(&self) -> Option<&ServiceHandle<AgentTunnelHub>> {
        self.hub.as_ref()
    }

    pub async fn is_tunnel_connected(&self, node_id: &str) -> bool {
        let Some(ref handle) = self.hub else {
            return false;
        };
        let Ok(hub) = handle.acquire() else {
            return false;
        };
        hub.is_connected(node_id).await
    }

    pub async fn resolve_control_base_for_node(
        &self,
        configured_advertise_url: Option<&str>,
        node_id: &str,
    ) -> Option<String> {
        if let Some(cfg) = configured_advertise_url
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Some(cfg.trim_end_matches('/').to_string());
        }
        let handle = self.hub.as_ref()?;
        let hub = handle.acquire().ok()?;
        hub.control_base_url_for(node_id).await
    }

    pub async fn enrich_node_view(&self, view: &mut WorkerNodeView) {
        if view.node.endpoint.trim().starts_with("sim://") {
            view.connection_mode = NodeConnectionMode::Sim;
            view.tunnel_connected = false;
            view.tunnel_connected_at = None;
            return;
        }
        let tunnel_info = if let Some(ref handle) = self.hub {
            if let Ok(hub) = handle.acquire() {
                hub.tunnel_info(&view.node.node_id).await
            } else {
                None
            }
        } else {
            None
        };
        if let Some(info) = tunnel_info {
            view.connection_mode = NodeConnectionMode::Tunnel;
            view.tunnel_connected = true;
            view.tunnel_connected_at = Some(info.connected_at);
        } else if is_tunnel_endpoint(&view.node.endpoint) {
            view.connection_mode = NodeConnectionMode::TunnelOffline;
            view.tunnel_connected = false;
            view.tunnel_connected_at = None;
        } else {
            view.connection_mode = NodeConnectionMode::Direct;
            view.tunnel_connected = false;
            view.tunnel_connected_at = None;
        }
    }

    pub async fn enrich_node_views(&self, views: &mut [WorkerNodeView]) {
        let infos = if let Some(ref handle) = self.hub {
            if let Ok(hub) = handle.acquire() {
                hub.snapshot_infos().await
            } else {
                Default::default()
            }
        } else {
            Default::default()
        };
        for view in views {
            if view.node.endpoint.trim().starts_with("sim://") {
                view.connection_mode = NodeConnectionMode::Sim;
                view.tunnel_connected = false;
                view.tunnel_connected_at = None;
            } else if let Some(info) = infos.get(&view.node.node_id) {
                view.connection_mode = NodeConnectionMode::Tunnel;
                view.tunnel_connected = true;
                view.tunnel_connected_at = Some(info.connected_at.clone());
            } else if is_tunnel_endpoint(&view.node.endpoint) {
                view.connection_mode = NodeConnectionMode::TunnelOffline;
                view.tunnel_connected = false;
                view.tunnel_connected_at = None;
            } else {
                view.connection_mode = NodeConnectionMode::Direct;
                view.tunnel_connected = false;
                view.tunnel_connected_at = None;
            }
        }
    }

    pub async fn is_node_schedulable_transport(&self, node: &WorkerNode) -> bool {
        if is_tunnel_endpoint(&node.endpoint) {
            self.is_tunnel_connected(&node.node_id).await
        } else {
            true
        }
    }

    pub async fn is_node_live_reachable(&self, node: &WorkerNode) -> bool {
        if node.admin_status != NodeAdminStatus::Online
            || node.health_status != NodeHealthStatus::Healthy
            || node.endpoint.trim().is_empty()
            || node.endpoint.trim().starts_with("sim://")
        {
            return false;
        }
        if is_tunnel_endpoint(&node.endpoint) {
            return self.is_tunnel_connected(&node.node_id).await;
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_request(
        &self,
        node_id: &str,
        endpoint: &str,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: Bytes,
        timeout: Option<Duration>,
        streaming: bool,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        let ep = endpoint.trim().trim_end_matches('/');
        if !node_id.trim().is_empty() {
            let tunnel_session = if let Some(ref handle) = self.hub {
                if let Ok(hub) = handle.acquire() {
                    hub.get_session(node_id.trim()).await
                } else {
                    None
                }
            } else {
                None
            };
            if let Some(session) = tunnel_session {
                let path_and_query = build_path_and_query(path, query);
                let mut hdrs: Vec<(String, String)> = extra_headers
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                let has_cluster_hdr = hdrs
                    .iter()
                    .any(|(k, _)| k.eq_ignore_ascii_case("X-TaskFlow-Cluster-Token"));
                if !self.cluster_token.is_empty() && !has_cluster_hdr {
                    hdrs.push((
                        "X-TaskFlow-Cluster-Token".to_string(),
                        self.cluster_token.clone(),
                    ));
                }
                let tunnel_timeout = if streaming {
                    timeout.or(Some(Duration::from_secs(15)))
                } else {
                    timeout.or(Some(Duration::from_secs(60)))
                };
                let body_deadline = if streaming {
                    None
                } else {
                    tunnel_timeout.map(|d| tokio::time::Instant::now() + d)
                };
                let resp = session
                    .send_request(method.as_str(), &path_and_query, hdrs, body, tunnel_timeout)
                    .await
                    .map_err(AgentTransportError::Transport)?;
                let body = match resp.body {
                    Some(s) => AgentResponseBody::Tunnel(s),
                    None => AgentResponseBody::Empty,
                };
                return Ok(AgentHttpResponse {
                    status: resp.status,
                    headers: resp.headers,
                    body,
                    body_deadline,
                });
            }
        }

        if ep.is_empty() || is_tunnel_endpoint(ep) {
            return Err(AgentTransportError::TunnelOffline(format!(
                "agent node '{}' reverse tunnel is offline",
                node_id.trim()
            )));
        }

        let client = if streaming {
            &self.stream_http
        } else {
            &self.http
        };
        let url = format!("{ep}{path}");
        let mut req = client.request(method, &url);
        if !query.is_empty() {
            req = req.query(query);
        }
        let mut has_cluster_hdr = false;
        for (k, v) in extra_headers {
            if k.eq_ignore_ascii_case("X-TaskFlow-Cluster-Token") {
                has_cluster_hdr = true;
            }
            req = req.header(*k, *v);
        }
        if !self.cluster_token.is_empty() && !has_cluster_hdr {
            req = req.header("X-TaskFlow-Cluster-Token", &self.cluster_token);
        }
        if !body.is_empty() {
            req = req.body(body);
        }
        if !streaming {
            if let Some(dur) = timeout {
                req = req.timeout(dur);
            }
        }

        let resp = req.send().await.map_err(|e| {
            AgentTransportError::Transport(format!(
                "error sending request for url ({url}): {}",
                format_reqwest_error(&e)
            ))
        })?;
        let status = StatusCode::from_u16(resp.status().as_u16())
            .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        let mut headers = HeaderMap::new();
        for (k, v) in resp.headers() {
            if let (Ok(name), Ok(val)) = (
                axum::http::HeaderName::from_bytes(k.as_str().as_bytes()),
                axum::http::HeaderValue::from_bytes(v.as_bytes()),
            ) {
                headers.append(name, val);
            }
        }
        Ok(AgentHttpResponse {
            status,
            headers,
            body: AgentResponseBody::Reqwest(resp),
            body_deadline: None,
        })
    }

    pub async fn get(
        &self,
        node_id: &str,
        endpoint: &str,
        path: &str,
        query: &[(&str, &str)],
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
            endpoint,
            reqwest::Method::GET,
            path,
            query,
            &[],
            Bytes::new(),
            timeout,
            false,
        )
        .await
    }

    pub async fn get_stream(
        &self,
        node_id: &str,
        endpoint: &str,
        path: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
            endpoint,
            reqwest::Method::GET,
            path,
            query,
            extra_headers,
            Bytes::new(),
            Some(Duration::from_secs(15)),
            true,
        )
        .await
    }

    pub async fn post_json<B: Serialize + ?Sized>(
        &self,
        node_id: &str,
        endpoint: &str,
        path: &str,
        body: &B,
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        let json_bytes = serde_json::to_vec(body).map_err(|e| {
            AgentTransportError::Transport(format!("serialize agent request JSON failed: {e}"))
        })?;
        self.send_request(
            node_id,
            endpoint,
            reqwest::Method::POST,
            path,
            &[],
            &[("Content-Type", "application/json")],
            Bytes::from(json_bytes),
            timeout,
            false,
        )
        .await
    }

    pub async fn post_empty(
        &self,
        node_id: &str,
        endpoint: &str,
        path: &str,
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
            endpoint,
            reqwest::Method::POST,
            path,
            &[],
            &[],
            Bytes::new(),
            timeout,
            false,
        )
        .await
    }
}

fn build_path_and_query(path: &str, query: &[(&str, &str)]) -> String {
    if query.is_empty() {
        return path.to_string();
    }
    let ser = reqwest::Url::parse_with_params("http://tunnel.local", query)
        .map(|u| u.query().unwrap_or("").to_string())
        .unwrap_or_default();
    if ser.is_empty() {
        path.to_string()
    } else if path.contains('?') {
        format!("{path}&{ser}")
    } else {
        format!("{path}?{ser}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn read_tunnel_stream_bounded_enforces_deadline_and_size_cap() {
        let pending = stream::pending::<Result<Bytes, std::io::Error>>();
        let dl = tokio::time::Instant::now() + Duration::from_millis(40);
        let timeout_err = read_tunnel_stream_bounded(pending, Some(dl), 1024)
            .await
            .unwrap_err();
        assert!(timeout_err.contains("timed out"));

        let huge = stream::iter(vec![
            Ok(Bytes::from(vec![b'a'; 64])),
            Ok(Bytes::from(vec![b'b'; 64])),
        ]);
        let cap_err = read_tunnel_stream_bounded(huge, None, 100)
            .await
            .unwrap_err();
        assert!(cap_err.contains("exceeds"));

        let offline =
            AgentTransportError::TunnelOffline("down".into()).into_taskflow_error("dispatch");
        assert!(matches!(offline, TaskFlowError::NodeNotSchedulable(_)));
        assert_eq!(offline.http_status(), 400);
    }
}
