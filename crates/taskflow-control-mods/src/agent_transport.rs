use crate::agent_tunnel::AgentTunnelHub;
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
};
use futures_util::{Stream, StreamExt, stream};
use modorch::ServiceHandle;
use serde::{Serialize, de::DeserializeOwned};
#[cfg(test)]
use std::sync::Arc;
use std::{fmt, pin::Pin, time::Duration};
use taskflow_proto::{
    NodeAdminStatus, NodeConnectionMode, NodeHealthStatus, TaskFlowError, WorkerNode,
    WorkerNodeView,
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
    Tunnel(crate::agent_tunnel::TunnelResponseStream),
}

fn classify_tunnel_endpoint_class(path_and_query: &str) -> &'static str {
    let path = path_and_query.split('?').next().unwrap_or(path_and_query);
    if path.contains("/self-inspection/") {
        "self-inspection"
    } else if path.contains("/files") || path.contains("/resources") {
        "files"
    } else if path.contains("/preflight") {
        "preflight"
    } else if path.starts_with("/git/") || path.contains("/git-") {
        "git"
    } else if path.contains("/workspaces/") {
        "workspaces"
    } else {
        "other"
    }
}

pub struct AgentHttpResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: AgentResponseBody,
    body_deadline: Option<tokio::time::Instant>,
    timeout_notify: Option<(AgentTunnelHub, &'static str)>,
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
            AgentResponseBody::Tunnel(s) => {
                let res =
                    read_tunnel_stream_bounded(s, self.body_deadline, MAX_BUFFERED_RPC_BODY_BYTES)
                        .await;
                if let Err(ref e) = res
                    && e.contains("timed out")
                    && let Some((ref hub, cls)) = self.timeout_notify
                {
                    hub.notify_tunnel_timeout(cls);
                }
                res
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
            AgentResponseBody::Tunnel(s) => Box::pin(s),
        }
    }
}

#[derive(Clone)]
enum TunnelHubBackend {
    Handle(ServiceHandle<AgentTunnelHub>),
    Disconnected,
    #[cfg(test)]
    Direct(Arc<AgentTunnelHub>),
}

#[derive(Clone)]
pub struct AgentTransport {
    backend: TunnelHubBackend,
    cluster_token: String,
}

fn apply_node_connection_state(
    view: &mut WorkerNodeView,
    info: Option<&crate::agent_tunnel::TunnelInfo>,
) {
    if taskflow_proto::is_sim_endpoint(&view.node.endpoint) {
        view.connection_mode = NodeConnectionMode::Sim;
        view.tunnel_connected = false;
        view.tunnel_connected_at = None;
    } else if let Some(info) = info {
        view.connection_mode = NodeConnectionMode::Tunnel;
        view.tunnel_connected = true;
        view.tunnel_connected_at = Some(info.connected_at.clone());
    } else {
        view.connection_mode = NodeConnectionMode::TunnelOffline;
        view.tunnel_connected = false;
        view.tunnel_connected_at = None;
    }
}

pub(crate) fn classify_business_dispatch_path(
    method: &reqwest::Method,
    path: &str,
) -> Option<&'static str> {
    if matches!(
        *method,
        reqwest::Method::GET | reqwest::Method::HEAD | reqwest::Method::OPTIONS
    ) {
        return None;
    }
    let clean = path.split('?').next().unwrap_or(path).trim_end_matches('/');
    if !clean.starts_with("/agent/v1/") {
        return None;
    }
    match clean {
        "/agent/v1/workspaces/activate" => return Some("workspaces/activate"),
        "/agent/v1/workspaces/prefetch" => return Some("workspaces/prefetch"),
        "/agent/v1/triage/run" => return Some("triage/run"),
        "/agent/v1/upgrade" => return Some("upgrade"),
        _ => {}
    }
    if clean.starts_with("/agent/v1/workspaces/") {
        if clean.ends_with("/items/execute") {
            return Some("items/execute");
        }
        if clean.ends_with("/input") {
            return Some("input");
        }
        if clean.ends_with("/action") {
            return Some("action");
        }
        if clean.ends_with("/guards/run") {
            return Some("guards/run");
        }
        if clean.ends_with("/data-repo/push") {
            return Some("data-repo/push");
        }
        if clean.ends_with("/data-repo/refresh") {
            return Some("data-repo/refresh");
        }
        if clean.ends_with("/quiesce") {
            return Some("quiesce");
        }
    }
    None
}

#[cfg(test)]
pub(crate) fn is_business_dispatch_path(method: &reqwest::Method, path: &str) -> bool {
    classify_business_dispatch_path(method, path).is_some()
}

impl AgentTransport {
    pub fn new(hub: ServiceHandle<AgentTunnelHub>, cluster_token: String) -> Self {
        Self {
            backend: TunnelHubBackend::Handle(hub),
            cluster_token: cluster_token.trim().to_string(),
        }
    }

    pub(crate) fn disconnected(cluster_token: String) -> Self {
        Self {
            backend: TunnelHubBackend::Disconnected,
            cluster_token: cluster_token.trim().to_string(),
        }
    }

    #[cfg(test)]
    pub fn for_test_hub(hub: Arc<AgentTunnelHub>, cluster_token: String) -> Self {
        Self {
            backend: TunnelHubBackend::Direct(hub),
            cluster_token: cluster_token.trim().to_string(),
        }
    }

    pub fn cluster_token(&self) -> &str {
        &self.cluster_token
    }

    pub fn hub_handle(&self) -> Option<&ServiceHandle<AgentTunnelHub>> {
        match &self.backend {
            TunnelHubBackend::Handle(handle) => Some(handle),
            TunnelHubBackend::Disconnected => None,
            #[cfg(test)]
            TunnelHubBackend::Direct(_) => None,
        }
    }

    async fn acquire_hub_cloned(&self) -> Option<AgentTunnelHub> {
        match &self.backend {
            TunnelHubBackend::Handle(handle) => handle.acquire().ok().map(|lease| lease.clone()),
            TunnelHubBackend::Disconnected => None,
            #[cfg(test)]
            TunnelHubBackend::Direct(hub) => Some(hub.as_ref().clone()),
        }
    }

    pub async fn is_tunnel_connected(&self, node_id: &str) -> bool {
        let Some(hub) = self.acquire_hub_cloned().await else {
            return false;
        };
        hub.is_connected(node_id).await
    }

    pub(crate) async fn notify_draft_triage_enqueue(
        &self,
        draft_id: &str,
        workspace_hint: Option<&str>,
    ) {
        if let Some(hub) = self.acquire_hub_cloned().await {
            hub.notify_draft_triage_enqueue(draft_id, workspace_hint);
        }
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
        let hub = self.acquire_hub_cloned().await?;
        hub.control_base_url_for(node_id).await
    }

    pub async fn enrich_node_view(&self, view: &mut WorkerNodeView) {
        let tunnel_info = if taskflow_proto::is_sim_endpoint(&view.node.endpoint) {
            None
        } else if let Some(hub) = self.acquire_hub_cloned().await {
            hub.tunnel_info(&view.node.node_id).await
        } else {
            None
        };
        apply_node_connection_state(view, tunnel_info.as_ref());
    }

    pub async fn enrich_node_views(&self, views: &mut [WorkerNodeView]) {
        let infos = if let Some(hub) = self.acquire_hub_cloned().await {
            hub.snapshot_infos().await
        } else {
            Default::default()
        };
        for view in views {
            let info = infos.get(&view.node.node_id);
            apply_node_connection_state(view, info);
        }
    }

    pub async fn is_node_schedulable_transport(&self, node: &WorkerNode) -> bool {
        if taskflow_proto::is_sim_endpoint(&node.endpoint) {
            true
        } else {
            self.is_tunnel_connected(&node.node_id).await
        }
    }

    pub async fn is_node_live_reachable(&self, node: &WorkerNode) -> bool {
        let ep = node.endpoint.trim();
        if node.admin_status != NodeAdminStatus::Online
            || node.health_status != NodeHealthStatus::Healthy
            || ep.is_empty()
            || taskflow_proto::is_sim_endpoint(ep)
        {
            return false;
        }
        self.is_tunnel_connected(&node.node_id).await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn send_request(
        &self,
        node_id: &str,
        method: reqwest::Method,
        path: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
        body: Bytes,
        timeout: Option<Duration>,
        streaming: bool,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        let clean_node_id = node_id.trim();
        if !clean_node_id.is_empty()
            && let Some(hub) = self.acquire_hub_cloned().await
            && let Some(session) = hub.get_session(clean_node_id).await
        {
            if let Some(source) = classify_business_dispatch_path(&method, path) {
                hub.notify_business_dispatch_with_source(clean_node_id, source);
            }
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
                .map_err(|err| {
                    if err.contains("timed out") {
                        hub.notify_tunnel_timeout(classify_tunnel_endpoint_class(&path_and_query));
                    }
                    AgentTransportError::Transport(err)
                })?;
            let body = match resp.body {
                Some(s) => AgentResponseBody::Tunnel(s),
                None => AgentResponseBody::Empty,
            };
            return Ok(AgentHttpResponse {
                status: resp.status,
                headers: resp.headers,
                body,
                body_deadline,
                timeout_notify: Some((hub, classify_tunnel_endpoint_class(&path_and_query))),
            });
        }

        Err(AgentTransportError::TunnelOffline(format!(
            "agent node '{clean_node_id}' reverse tunnel is offline"
        )))
    }

    fn acquire_hub_sync(&self) -> Option<AgentTunnelHub> {
        match &self.backend {
            TunnelHubBackend::Handle(handle) => handle.acquire().ok().map(|lease| lease.clone()),
            TunnelHubBackend::Disconnected => None,
            #[cfg(test)]
            TunnelHubBackend::Direct(hub) => Some((**hub).clone()),
        }
    }

    pub fn notify_tunnel_timeout(&self, endpoint_class: &str) {
        if let Some(hub) = self.acquire_hub_sync() {
            hub.notify_tunnel_timeout(endpoint_class);
        }
    }

    pub fn notify_review_stall(&self, reason_class: &str) {
        if let Some(hub) = self.acquire_hub_sync() {
            hub.notify_review_stall(reason_class);
        }
    }

    pub async fn get(
        &self,
        node_id: &str,
        path: &str,
        query: &[(&str, &str)],
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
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
        path: &str,
        query: &[(&str, &str)],
        extra_headers: &[(&str, &str)],
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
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
        path: &str,
        body: &B,
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        let json_bytes = serde_json::to_vec(body).map_err(|e| {
            AgentTransportError::Transport(format!("serialize agent request JSON failed: {e}"))
        })?;
        self.send_request(
            node_id,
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
        path: &str,
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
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

    pub async fn delete(
        &self,
        node_id: &str,
        path: &str,
        timeout: Option<Duration>,
    ) -> Result<AgentHttpResponse, AgentTransportError> {
        self.send_request(
            node_id,
            reqwest::Method::DELETE,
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
