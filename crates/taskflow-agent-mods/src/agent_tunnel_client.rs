use axum::{
    Router,
    body::{Body, Bytes},
    http::{HeaderName, HeaderValue, Method, Request, StatusCode},
};
use futures_util::{
    SinkExt, Stream, StreamExt,
    stream::{SplitSink, SplitStream},
};
use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use taskflow_proto::{
    TUNNEL_DATA_CHUNK_SIZE, TUNNEL_INITIAL_STREAM_WINDOW, TUNNEL_MAX_CONCURRENT_STREAMS,
    TUNNEL_PROTOCOL_VERSION, TunnelFrame, decode_tunnel_frame, encode_tunnel_frame,
    filter_tunnel_headers, normalize_tunnel_control_base_url, saturating_add_tunnel_window,
};
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{Message as WsMsg, client::IntoClientRequest, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;
use tower::ServiceExt;

const TUNNEL_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TUNNEL_PING_INTERVAL: Duration = Duration::from_secs(15);
const TUNNEL_LIVENESS_TIMEOUT: Duration = Duration::from_secs(45);
const TUNNEL_WINDOW_ACK_THRESHOLD: usize = 128 * 1024;
const TUNNEL_DATA_QUEUE_CAP: usize = 64;

fn ensure_rustls_ring_provider() {
    static INIT: OnceLock<()> = OnceLock::new();
    INIT.get_or_init(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

fn build_tls_connector() -> tokio_tungstenite::Connector {
    ensure_rustls_ring_provider();
    let root_store =
        rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let tls_cfg = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    tokio_tungstenite::Connector::Rustls(Arc::new(tls_cfg))
}

pub fn build_tunnel_ws_url(control_url: &str, node_id: &str) -> Result<String, String> {
    let base = normalize_tunnel_control_base_url(control_url).ok_or_else(|| {
        format!("invalid control_url '{control_url}': expected http:// or https:// base URL")
    })?;
    let ws_base = if let Some(rest) = base.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = base.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        return Err(format!("unsupported control_url scheme: {base}"));
    };
    let clean_node = node_id.trim();
    if clean_node.is_empty()
        || clean_node.chars().any(|c| {
            c.is_control() || c.is_whitespace() || matches!(c, '/' | '\\' | '?' | '#' | '%')
        })
    {
        return Err(format!(
            "invalid node_id '{node_id}' for reverse tunnel URL"
        ));
    }
    Ok(format!("{ws_base}/internal/v1/nodes/{clean_node}/tunnel"))
}

#[derive(Debug, Clone)]
pub struct AgentTunnelClientConfig {
    pub control_url: String,
    pub node_id: String,
    pub cluster_token: String,
    pub agent_version: String,
}

enum CtrlOutMsg {
    Frame(TunnelFrame),
    Pong(Bytes),
    Ping(Bytes),
    Close,
}

struct InboundStreamEntry {
    req_tx: Option<mpsc::UnboundedSender<Result<Bytes, std::io::Error>>>,
    req_buffered: Arc<AtomicUsize>,
    max_req_buffered: usize,
    send_window: Arc<AtomicUsize>,
    window_notify: Arc<Notify>,
    aborted: Arc<AtomicBool>,
    task_abort: Option<tokio::task::AbortHandle>,
}

struct TunnelReqBodyStream {
    stream_id: u32,
    rx: mpsc::UnboundedReceiver<Result<Bytes, std::io::Error>>,
    buffered_bytes: Arc<AtomicUsize>,
    consumed_unacked: usize,
    ctrl_tx: mpsc::UnboundedSender<CtrlOutMsg>,
    finished: bool,
}

impl TunnelReqBodyStream {
    fn maybe_send_window_update(&mut self) {
        if !self.finished && self.consumed_unacked >= TUNNEL_WINDOW_ACK_THRESHOLD {
            let credit = self.consumed_unacked.min(u32::MAX as usize) as u32;
            self.consumed_unacked = 0;
            let _ = self
                .ctrl_tx
                .send(CtrlOutMsg::Frame(TunnelFrame::WindowUpdate {
                    stream_id: self.stream_id,
                    credit,
                }));
        }
    }
}

impl Stream for TunnelReqBodyStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                let len = bytes.len();
                self.buffered_bytes.fetch_sub(len, Ordering::AcqRel);
                self.consumed_unacked = self.consumed_unacked.saturating_add(len);
                self.maybe_send_window_update();
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

fn compute_reconnect_jitter_ms(node_id: &str, attempt: u64) -> u64 {
    let mut hash: u64 = 0xcbf29ce484222325;
    for b in node_id.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x100000001b3);
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let mix = hash ^ nanos ^ attempt.wrapping_mul(0x9e3779b97f4a7c15);
    mix % 500
}

type OutboundRespHeadResult = Result<(StatusCode, Vec<(String, String)>, bool), String>;

struct OutboundStreamEntry {
    head_tx: Option<oneshot::Sender<OutboundRespHeadResult>>,
    body_tx: Option<mpsc::UnboundedSender<Result<Bytes, std::io::Error>>>,
    buffered_bytes: Arc<AtomicUsize>,
    max_buffered_bytes: usize,
    send_window: Arc<AtomicUsize>,
    window_notify: Arc<Notify>,
    aborted: Arc<AtomicBool>,
}

pub struct AgentTunnelResponseStream {
    session: Arc<AgentActiveTunnel>,
    stream_id: u32,
    rx: mpsc::UnboundedReceiver<Result<Bytes, std::io::Error>>,
    buffered_bytes: Arc<AtomicUsize>,
    consumed_unacked: usize,
    finished: bool,
}

impl AgentTunnelResponseStream {
    fn maybe_send_window_update(&mut self) {
        if !self.finished && self.consumed_unacked >= TUNNEL_WINDOW_ACK_THRESHOLD {
            let credit = self.consumed_unacked.min(u32::MAX as usize) as u32;
            self.consumed_unacked = 0;
            let _ = self
                .session
                .ctrl_tx
                .send(CtrlOutMsg::Frame(TunnelFrame::WindowUpdate {
                    stream_id: self.stream_id,
                    credit,
                }));
        }
    }
}

impl Stream for AgentTunnelResponseStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        if self.finished {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(Ok(bytes))) => {
                let len = bytes.len();
                self.buffered_bytes.fetch_sub(len, Ordering::AcqRel);
                self.consumed_unacked = self.consumed_unacked.saturating_add(len);
                self.maybe_send_window_update();
                Poll::Ready(Some(Ok(bytes)))
            }
            Poll::Ready(Some(Err(err))) => {
                self.finished = true;
                Poll::Ready(Some(Err(err)))
            }
            Poll::Ready(None) => {
                self.finished = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for AgentTunnelResponseStream {
    fn drop(&mut self) {
        self.session.remove_stream(self.stream_id);
        if !self.finished && !self.session.is_closed() {
            let _ = self
                .session
                .ctrl_tx
                .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                    stream_id: self.stream_id,
                    reason: "local git consumer dropped".into(),
                }));
        }
    }
}

pub struct AgentTunnelHttpResponse {
    pub status: StatusCode,
    pub headers: Vec<(String, String)>,
    pub body: Option<AgentTunnelResponseStream>,
}

struct PendingAgentStreamGuard<'a> {
    session: &'a AgentActiveTunnel,
    stream_id: u32,
    active: bool,
}

impl Drop for PendingAgentStreamGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.session.remove_stream(self.stream_id);
            if !self.session.is_closed() {
                let _ = self
                    .session
                    .ctrl_tx
                    .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id: self.stream_id,
                        reason: "local git request cancelled".into(),
                    }));
            }
        }
    }
}

pub struct AgentActiveTunnel {
    supports_builtin_git_tunnel: bool,
    peer_initial_window: usize,
    local_initial_window: usize,
    closed: AtomicBool,
    next_stream_id: AtomicU32,
    ctrl_tx: mpsc::UnboundedSender<CtrlOutMsg>,
    data_tx: mpsc::Sender<TunnelFrame>,
    outbound_streams: std::sync::Mutex<HashMap<u32, OutboundStreamEntry>>,
}

impl AgentActiveTunnel {
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub fn supports_builtin_git_tunnel(&self) -> bool {
        self.supports_builtin_git_tunnel && !self.is_closed()
    }

    fn lock_outbound(&self) -> std::sync::MutexGuard<'_, HashMap<u32, OutboundStreamEntry>> {
        self.outbound_streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn remove_stream(&self, stream_id: u32) {
        let mut map = self.lock_outbound();
        if let Some(mut entry) = map.remove(&stream_id) {
            entry.aborted.store(true, Ordering::Release);
            entry.window_notify.notify_waiters();
            if let Some(tx) = entry.head_tx.take() {
                let _ = tx.send(Err("builtin-git tunnel stream aborted".into()));
            }
            drop(entry.body_tx.take());
        }
    }

    fn remove_stream_with_error(&self, stream_id: u32, reason: &str) {
        let mut map = self.lock_outbound();
        if let Some(mut entry) = map.remove(&stream_id) {
            entry.aborted.store(true, Ordering::Release);
            entry.window_notify.notify_waiters();
            if let Some(tx) = entry.head_tx.take() {
                let _ = tx.send(Err(reason.to_string()));
            }
            if let Some(tx) = entry.body_tx.take() {
                let _ = tx.send(Err(std::io::Error::other(reason.to_string())));
            }
        }
    }

    fn close_all(&self, reason: &str) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        let mut map = self.lock_outbound();
        for (_, mut entry) in map.drain() {
            entry.aborted.store(true, Ordering::Release);
            entry.window_notify.notify_waiters();
            if let Some(tx) = entry.head_tx.take() {
                let _ = tx.send(Err(reason.to_string()));
            }
            if let Some(tx) = entry.body_tx.take() {
                let _ = tx.send(Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionAborted,
                    reason.to_string(),
                )));
            }
        }
    }

    fn handle_outbound_frame(&self, frame: TunnelFrame) {
        match frame {
            TunnelFrame::RespHead {
                stream_id,
                status,
                headers,
                end_stream,
            } => {
                let status_code =
                    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                let head_send_failed = {
                    let mut map = self.lock_outbound();
                    if let Some(entry) = map.get_mut(&stream_id) {
                        if let Some(head_tx) = entry.head_tx.take() {
                            if head_tx
                                .send(Ok((status_code, headers, end_stream)))
                                .is_err()
                            {
                                true
                            } else {
                                if end_stream {
                                    entry.aborted.store(true, Ordering::Release);
                                    entry.window_notify.notify_waiters();
                                    entry.body_tx.take();
                                    map.remove(&stream_id);
                                }
                                false
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    }
                };
                if head_send_failed {
                    self.remove_stream(stream_id);
                    let _ = self
                        .ctrl_tx
                        .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                            stream_id,
                            reason: "local git caller cancelled".into(),
                        }));
                }
            }
            TunnelFrame::Data {
                stream_id,
                end_stream,
                payload,
            } => {
                let mut reset_reason: Option<&'static str> = None;
                {
                    let mut map = self.lock_outbound();
                    if let Some(entry) = map.get_mut(&stream_id) {
                        if entry.head_tx.is_some() {
                            reset_reason = Some("received Data frame before RespHead");
                        } else if !payload.is_empty() {
                            let new_total = entry
                                .buffered_bytes
                                .fetch_add(payload.len(), Ordering::AcqRel)
                                + payload.len();
                            if new_total > entry.max_buffered_bytes {
                                reset_reason = Some("builtin-git receive window overflow");
                            } else if let Some(ref body_tx) = entry.body_tx
                                && body_tx.send(Ok(Bytes::from(payload))).is_err()
                            {
                                reset_reason = Some("consumer dropped");
                            }
                        }
                        if end_stream && reset_reason.is_none() {
                            entry.aborted.store(true, Ordering::Release);
                            entry.window_notify.notify_waiters();
                            entry.body_tx.take();
                            map.remove(&stream_id);
                        }
                    }
                }
                if let Some(reason) = reset_reason {
                    if reason == "consumer dropped" {
                        self.remove_stream(stream_id);
                    } else {
                        self.remove_stream_with_error(stream_id, reason);
                    }
                    let _ = self
                        .ctrl_tx
                        .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                            stream_id,
                            reason: reason.into(),
                        }));
                }
            }
            TunnelFrame::EndStream { stream_id } => {
                let mut map = self.lock_outbound();
                if let Some(mut entry) = map.remove(&stream_id) {
                    entry.aborted.store(true, Ordering::Release);
                    entry.window_notify.notify_waiters();
                    if let Some(tx) = entry.head_tx.take() {
                        let _ = tx.send(Err("control ended stream before response headers".into()));
                    }
                    entry.body_tx.take();
                }
            }
            TunnelFrame::WindowUpdate { stream_id, credit } => {
                if credit == 0 {
                    return;
                }
                let map = self.lock_outbound();
                if let Some(entry) = map.get(&stream_id) {
                    saturating_add_tunnel_window(&entry.send_window, credit);
                    entry.window_notify.notify_waiters();
                }
            }
            TunnelFrame::ResetStream { stream_id, reason } => {
                let mut map = self.lock_outbound();
                if let Some(mut entry) = map.remove(&stream_id) {
                    entry.aborted.store(true, Ordering::Release);
                    entry.window_notify.notify_waiters();
                    let msg = if reason.trim().is_empty() {
                        "control reset builtin-git stream".to_string()
                    } else {
                        format!("control reset builtin-git stream: {reason}")
                    };
                    if let Some(tx) = entry.head_tx.take() {
                        let _ = tx.send(Err(msg.clone()));
                    }
                    if let Some(tx) = entry.body_tx.take() {
                        let _ = tx.send(Err(std::io::Error::other(msg)));
                    }
                }
            }
            TunnelFrame::Hello { .. }
            | TunnelFrame::HelloAck { .. }
            | TunnelFrame::OpenStream { .. } => {}
        }
    }

    pub async fn send_streaming_request(
        self: &Arc<Self>,
        method: &str,
        path_and_query: &str,
        headers: Vec<(String, String)>,
        req_body: Body,
        head_timeout: Duration,
    ) -> Result<AgentTunnelHttpResponse, String> {
        if self.is_closed() {
            return Err("reverse tunnel session is closed".into());
        }
        let stream_id = loop {
            let candidate = self.next_stream_id.fetch_add(2, Ordering::SeqCst);
            if candidate != 0 && candidate % 2 == 0 {
                break candidate;
            }
        };
        let is_bodyless = method.eq_ignore_ascii_case("GET") || method.eq_ignore_ascii_case("HEAD");
        let open_frame = TunnelFrame::OpenStream {
            stream_id,
            method: method.to_string(),
            path_and_query: path_and_query.to_string(),
            headers: filter_tunnel_headers(headers),
            end_stream: is_bodyless,
        };
        encode_tunnel_frame(&open_frame)?;

        let (head_tx, head_rx) = oneshot::channel();
        let (body_tx, body_rx) = mpsc::unbounded_channel();
        let buffered_bytes = Arc::new(AtomicUsize::new(0));
        let send_window = Arc::new(AtomicUsize::new(self.peer_initial_window));
        let window_notify = Arc::new(Notify::new());
        let aborted = Arc::new(AtomicBool::new(false));
        let max_buffered_bytes = self.local_initial_window.saturating_mul(2);

        {
            let mut map = self.lock_outbound();
            if self.is_closed() {
                return Err("reverse tunnel session is closed".into());
            }
            if map.len() >= TUNNEL_MAX_CONCURRENT_STREAMS as usize {
                return Err("exceeded max concurrent outbound builtin-git streams".into());
            }
            map.insert(
                stream_id,
                OutboundStreamEntry {
                    head_tx: Some(head_tx),
                    body_tx: Some(body_tx),
                    buffered_bytes: buffered_bytes.clone(),
                    max_buffered_bytes,
                    send_window: send_window.clone(),
                    window_notify: window_notify.clone(),
                    aborted: aborted.clone(),
                },
            );
        }

        let mut pending_guard = PendingAgentStreamGuard {
            session: self.as_ref(),
            stream_id,
            active: true,
        };

        if self.ctrl_tx.send(CtrlOutMsg::Frame(open_frame)).is_err() {
            pending_guard.active = false;
            self.remove_stream(stream_id);
            return Err("reverse tunnel closed before sending builtin-git request".into());
        }

        if !is_bodyless {
            let session = self.clone();
            let send_win = send_window.clone();
            let win_notify = window_notify.clone();
            let abort_flag = aborted.clone();
            tokio::spawn(async move {
                let mut stream = req_body.into_data_stream();
                while let Some(chunk_res) = stream.next().await {
                    if abort_flag.load(Ordering::Acquire) || session.is_closed() {
                        return;
                    }
                    let chunk = match chunk_res {
                        Ok(b) => b,
                        Err(err) => {
                            session.remove_stream_with_error(
                                stream_id,
                                &format!("local git request body read error: {err}"),
                            );
                            let _ =
                                session
                                    .ctrl_tx
                                    .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                                        stream_id,
                                        reason: format!("local git request body read error: {err}"),
                                    }));
                            return;
                        }
                    };
                    if chunk.is_empty() {
                        continue;
                    }
                    let mut offset = 0usize;
                    while offset < chunk.len() {
                        let remaining = chunk.len() - offset;
                        let take = loop {
                            let notified = win_notify.notified();
                            tokio::pin!(notified);
                            notified.as_mut().enable();
                            if abort_flag.load(Ordering::Acquire) || session.is_closed() {
                                return;
                            }
                            let avail = send_win.load(Ordering::Acquire);
                            let want = remaining.min(TUNNEL_DATA_CHUNK_SIZE);
                            if avail > 0 {
                                let claim = avail.min(want);
                                if send_win
                                    .compare_exchange(
                                        avail,
                                        avail - claim,
                                        Ordering::AcqRel,
                                        Ordering::Acquire,
                                    )
                                    .is_ok()
                                {
                                    break claim;
                                }
                                continue;
                            }
                            notified.await;
                        };
                        let end = offset + take;
                        let frame = TunnelFrame::Data {
                            stream_id,
                            end_stream: false,
                            payload: chunk[offset..end].to_vec(),
                        };
                        if session.data_tx.send(frame).await.is_err() {
                            return;
                        }
                        offset = end;
                    }
                }
                if !abort_flag.load(Ordering::Acquire) && !session.is_closed() {
                    let _ = session
                        .data_tx
                        .send(TunnelFrame::Data {
                            stream_id,
                            end_stream: true,
                            payload: Vec::new(),
                        })
                        .await;
                }
            });
        }

        let head_outcome = match tokio::time::timeout(head_timeout, head_rx).await {
            Ok(res) => res,
            Err(_) => {
                pending_guard.active = false;
                let _ = self
                    .ctrl_tx
                    .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id,
                        reason: format!(
                            "builtin-git request timed out after {}ms",
                            head_timeout.as_millis()
                        ),
                    }));
                self.remove_stream(stream_id);
                return Err(format!(
                    "builtin-git tunnel request timed out after {}ms",
                    head_timeout.as_millis()
                ));
            }
        };

        let (status, headers, end_stream) = match head_outcome {
            Ok(Ok(tuple)) => tuple,
            Ok(Err(msg)) => {
                pending_guard.active = false;
                self.remove_stream(stream_id);
                return Err(msg);
            }
            Err(_) => {
                pending_guard.active = false;
                self.remove_stream(stream_id);
                return Err("builtin-git tunnel response channel closed".into());
            }
        };

        if end_stream {
            pending_guard.active = false;
            self.remove_stream(stream_id);
            return Ok(AgentTunnelHttpResponse {
                status,
                headers,
                body: None,
            });
        }

        pending_guard.active = false;
        Ok(AgentTunnelHttpResponse {
            status,
            headers,
            body: Some(AgentTunnelResponseStream {
                session: self.clone(),
                stream_id,
                rx: body_rx,
                buffered_bytes,
                consumed_unacked: 0,
                finished: false,
            }),
        })
    }
}

#[derive(Clone, Default)]
pub struct AgentTunnelClientHandle {
    active: Arc<std::sync::RwLock<Option<Arc<AgentActiveTunnel>>>>,
}

impl AgentTunnelClientHandle {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn active_builtin_git_session(&self) -> Option<Arc<AgentActiveTunnel>> {
        let guard = self.active.read().unwrap_or_else(|e| e.into_inner());
        guard
            .as_ref()
            .filter(|s| s.supports_builtin_git_tunnel())
            .cloned()
    }

    pub fn supports_builtin_git_tunnel(&self) -> bool {
        self.active_builtin_git_session().is_some()
    }

    fn set_active(&self, session: Arc<AgentActiveTunnel>) {
        let mut guard = self.active.write().unwrap_or_else(|e| e.into_inner());
        *guard = Some(session);
    }

    fn clear_if_same(&self, session: &Arc<AgentActiveTunnel>) {
        let mut guard = self.active.write().unwrap_or_else(|e| e.into_inner());
        if guard.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, session)) {
            *guard = None;
        }
    }

    #[cfg(test)]
    pub fn set_active_for_test(&self, supports_builtin_git_tunnel: bool) {
        let (ctrl_tx, _ctrl_rx) = mpsc::unbounded_channel();
        let (data_tx, _data_rx) = mpsc::channel(8);
        self.set_active(Arc::new(AgentActiveTunnel {
            supports_builtin_git_tunnel,
            peer_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            local_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            closed: AtomicBool::new(false),
            next_stream_id: AtomicU32::new(2),
            ctrl_tx,
            data_tx,
            outbound_streams: std::sync::Mutex::new(HashMap::new()),
        }));
    }
}

pub async fn run_tunnel_client_loop(
    cfg: AgentTunnelClientConfig,
    router: Router,
    cancel: CancellationToken,
) {
    let handle = AgentTunnelClientHandle::new();
    run_tunnel_client_loop_with_handle(cfg, router, handle, cancel).await;
}

pub async fn run_tunnel_client_loop_with_handle(
    cfg: AgentTunnelClientConfig,
    router: Router,
    handle: AgentTunnelClientHandle,
    cancel: CancellationToken,
) {
    let mut backoff_secs: u64 = 1;
    let mut attempt: u64 = 0;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let mut established_at: Option<Instant> = None;
        let outcome =
            run_single_tunnel_session(&cfg, &router, &handle, &cancel, &mut established_at).await;
        if cancel.is_cancelled() {
            break;
        }
        let stable = established_at.is_some_and(|t| t.elapsed() >= Duration::from_secs(10));
        if stable {
            backoff_secs = 1;
        }
        let delay_secs = backoff_secs;
        match outcome {
            Ok(()) => {
                tracing::info!(
                    node_id = %cfg.node_id,
                    control_url = %cfg.control_url,
                    retry_in_secs = delay_secs,
                    "agent reverse tunnel disconnected cleanly; reconnecting"
                );
            }
            Err(err) => {
                tracing::warn!(
                    node_id = %cfg.node_id,
                    control_url = %cfg.control_url,
                    error = %err,
                    retry_in_secs = delay_secs,
                    "agent reverse tunnel session error; scheduling reconnect"
                );
            }
        }
        attempt = attempt.wrapping_add(1);
        let jitter_ms = compute_reconnect_jitter_ms(&cfg.node_id, attempt);
        let wait_dur = Duration::from_secs(delay_secs) + Duration::from_millis(jitter_ms);
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(wait_dur) => {}
        }
        backoff_secs = (backoff_secs * 2).min(30);
    }
}

fn frame_stream_id(frame: &TunnelFrame) -> Option<u32> {
    match frame {
        TunnelFrame::OpenStream { stream_id, .. }
        | TunnelFrame::RespHead { stream_id, .. }
        | TunnelFrame::Data { stream_id, .. }
        | TunnelFrame::EndStream { stream_id }
        | TunnelFrame::WindowUpdate { stream_id, .. }
        | TunnelFrame::ResetStream { stream_id, .. } => Some(*stream_id),
        TunnelFrame::Hello { .. } | TunnelFrame::HelloAck { .. } => None,
    }
}

async fn send_encoded_tunnel_frame<S>(ws_tx: &mut SplitSink<S, WsMsg>, frame: &TunnelFrame) -> bool
where
    S: futures_util::Sink<WsMsg, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    match encode_tunnel_frame(frame) {
        Ok(bytes) => ws_tx.send(WsMsg::Binary(bytes.into())).await.is_ok(),
        Err(err) => {
            tracing::warn!(error = %err, stream_id = ?frame_stream_id(frame), "agent failed encoding outbound tunnel frame");
            if let Some(stream_id) = frame_stream_id(frame)
                && !matches!(frame, TunnelFrame::ResetStream { .. })
                && let Ok(reset_bytes) = encode_tunnel_frame(&TunnelFrame::ResetStream {
                    stream_id,
                    reason: "agent frame encode failed".into(),
                })
            {
                return ws_tx.send(WsMsg::Binary(reset_bytes.into())).await.is_ok();
            }
            true
        }
    }
}

async fn run_single_tunnel_session(
    cfg: &AgentTunnelClientConfig,
    router: &Router,
    handle: &AgentTunnelClientHandle,
    cancel: &CancellationToken,
    established_at: &mut Option<Instant>,
) -> Result<(), String> {
    let ws_url = build_tunnel_ws_url(&cfg.control_url, &cfg.node_id)?;
    let mut ws_req = ws_url
        .as_str()
        .into_client_request()
        .map_err(|e| format!("build tunnel websocket request failed: {e}"))?;
    if !cfg.cluster_token.trim().is_empty() {
        let hv = HeaderValue::from_str(cfg.cluster_token.trim())
            .map_err(|e| format!("invalid cluster token header: {e}"))?;
        ws_req.headers_mut().insert("X-TaskFlow-Cluster-Token", hv);
    }

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(512 * 1024);
    ws_cfg.max_frame_size = Some(512 * 1024);

    let connector = build_tls_connector();
    let (ws_stream, _) = tokio::select! {
        _ = cancel.cancelled() => return Ok(()),
        res = tokio::time::timeout(
            TUNNEL_HANDSHAKE_TIMEOUT,
            connect_async_tls_with_config(ws_req, Some(ws_cfg), true, Some(connector)),
        ) => {
            res.map_err(|_| format!("connect tunnel {ws_url} timed out"))?
                .map_err(|e| format!("connect tunnel {ws_url} failed: {e}"))?
        }
    };

    let (mut ws_tx, mut ws_rx) = ws_stream.split();
    let hello = encode_tunnel_frame(&TunnelFrame::Hello {
        node_id: cfg.node_id.clone(),
        protocol_version: TUNNEL_PROTOCOL_VERSION,
        agent_version: cfg.agent_version.clone(),
        control_base_url: normalize_tunnel_control_base_url(&cfg.control_url),
        max_concurrent_streams: TUNNEL_MAX_CONCURRENT_STREAMS,
        initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
    })?;
    ws_tx
        .send(WsMsg::Binary(hello.into()))
        .await
        .map_err(|e| format!("send tunnel Hello failed: {e}"))?;

    let (peer_initial_window, supports_builtin_git_tunnel) =
        read_hello_ack(&mut ws_rx, &mut ws_tx, cancel).await?;
    *established_at = Some(Instant::now());
    tracing::info!(
        node_id = %cfg.node_id,
        control_url = %cfg.control_url,
        supports_builtin_git_tunnel,
        "agent outbound reverse tunnel connected"
    );

    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<CtrlOutMsg>();
    let (data_tx, data_rx) = mpsc::channel::<TunnelFrame>(TUNNEL_DATA_QUEUE_CAP);
    let active_tunnel = Arc::new(AgentActiveTunnel {
        supports_builtin_git_tunnel,
        peer_initial_window,
        local_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
        closed: AtomicBool::new(false),
        next_stream_id: AtomicU32::new(2),
        ctrl_tx: ctrl_tx.clone(),
        data_tx: data_tx.clone(),
        outbound_streams: std::sync::Mutex::new(HashMap::new()),
    });
    // Publish BEFORE entering the WS read loop so the very first Control RPC (e.g. activate)
    // immediately sees `supports_builtin_git_tunnel == true`.
    handle.set_active(active_tunnel.clone());
    let writer_failed = Arc::new(AtomicBool::new(false));
    let writer_notify = Arc::new(Notify::new());
    let writer_failed_flag = writer_failed.clone();
    let writer_notify_tx = writer_notify.clone();

    let mut writer_task = tokio::spawn(async move {
        let mut data_rx = data_rx;
        let mut write_err = false;
        loop {
            tokio::select! {
                biased;
                msg_opt = ctrl_rx.recv() => {
                    let Some(msg) = msg_opt else { break; };
                    match msg {
                        CtrlOutMsg::Frame(frame) => {
                            if !send_encoded_tunnel_frame(&mut ws_tx, &frame).await {
                                write_err = true;
                                break;
                            }
                        }
                        CtrlOutMsg::Ping(bytes) => {
                            if ws_tx.send(WsMsg::Ping(bytes)).await.is_err() {
                                write_err = true;
                                break;
                            }
                        }
                        CtrlOutMsg::Pong(bytes) => {
                            if ws_tx.send(WsMsg::Pong(bytes)).await.is_err() {
                                write_err = true;
                                break;
                            }
                        }
                        CtrlOutMsg::Close => {
                            let _ = ws_tx.close().await;
                            break;
                        }
                    }
                }
                frame_opt = data_rx.recv() => {
                    let Some(frame) = frame_opt else { break; };
                    if !send_encoded_tunnel_frame(&mut ws_tx, &frame).await {
                        write_err = true;
                        break;
                    }
                }
            }
        }
        if write_err {
            writer_failed_flag.store(true, Ordering::Release);
            writer_notify_tx.notify_waiters();
        }
    });

    let streams: Arc<Mutex<HashMap<u32, InboundStreamEntry>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let mut last_seen = Instant::now();
    let mut ping_interval = tokio::time::interval(TUNNEL_PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;

    let session_res: Result<(), String> = loop {
        let writer_notified = writer_notify.notified();
        tokio::pin!(writer_notified);
        writer_notified.as_mut().enable();
        if writer_failed.load(Ordering::Acquire) {
            break Err("reverse tunnel websocket write failed".to_string());
        }
        tokio::select! {
            _ = cancel.cancelled() => {
                break Ok(());
            }
            _ = &mut writer_notified => {
                if writer_failed.load(Ordering::Acquire) {
                    break Err("reverse tunnel websocket write failed".to_string());
                }
            }
            _ = ping_interval.tick() => {
                if last_seen.elapsed() > TUNNEL_LIVENESS_TIMEOUT {
                    break Err("reverse tunnel keepalive timed out".to_string());
                }
                if ctrl_tx.send(CtrlOutMsg::Ping(Bytes::from_static(b"tf"))).is_err() {
                    break Err("reverse tunnel writer channel closed".to_string());
                }
            }
            incoming = ws_rx.next() => {
                match incoming {
                    Some(Ok(WsMsg::Binary(bytes))) => {
                        last_seen = Instant::now();
                        match decode_tunnel_frame(&bytes) {
                            Ok(frame) => {
                                let is_agent_stream = match &frame {
                                    TunnelFrame::RespHead { .. } => true,
                                    TunnelFrame::Data { stream_id, .. }
                                    | TunnelFrame::EndStream { stream_id }
                                    | TunnelFrame::WindowUpdate { stream_id, .. }
                                    | TunnelFrame::ResetStream { stream_id, .. } => {
                                        stream_id % 2 == 0
                                    }
                                    TunnelFrame::OpenStream { .. }
                                    | TunnelFrame::Hello { .. }
                                    | TunnelFrame::HelloAck { .. } => false,
                                };
                                if is_agent_stream {
                                    active_tunnel.handle_outbound_frame(frame);
                                } else {
                                    handle_control_frame(
                                        frame,
                                        router,
                                        &streams,
                                        &ctrl_tx,
                                        &data_tx,
                                        peer_initial_window,
                                    )
                                    .await;
                                }
                            }
                            Err(err) => {
                                break Err(format!("invalid inbound tunnel frame: {err}"));
                            }
                        }
                    }
                    Some(Ok(WsMsg::Ping(payload))) => {
                        last_seen = Instant::now();
                        let _ = ctrl_tx.send(CtrlOutMsg::Pong(payload));
                    }
                    Some(Ok(WsMsg::Pong(_))) | Some(Ok(WsMsg::Text(_))) => {
                        last_seen = Instant::now();
                    }
                    Some(Ok(WsMsg::Close(_))) => {
                        break Ok(());
                    }
                    Some(Err(err)) => {
                        break Err(format!("tunnel websocket read error: {err}"));
                    }
                    None => {
                        break Err("tunnel websocket stream ended".to_string());
                    }
                    Some(Ok(WsMsg::Frame(_))) => {}
                }
            }
        }
    };

    handle.clear_if_same(&active_tunnel);
    active_tunnel.close_all("reverse tunnel disconnected");
    {
        let mut map = streams.lock().await;
        for (_, mut entry) in map.drain() {
            entry.aborted.store(true, Ordering::Release);
            entry.window_notify.notify_waiters();
            entry.req_tx.take();
            if let Some(abort) = entry.task_abort.take() {
                abort.abort();
            }
        }
    }
    let _ = ctrl_tx.send(CtrlOutMsg::Close);
    drop(ws_rx);
    if tokio::time::timeout(Duration::from_secs(2), &mut writer_task)
        .await
        .is_err()
    {
        writer_task.abort();
    }
    session_res
}

async fn read_hello_ack<S, K>(
    ws_rx: &mut SplitStream<S>,
    ws_tx: &mut SplitSink<K, WsMsg>,
    cancel: &CancellationToken,
) -> Result<(usize, bool), String>
where
    S: Stream<Item = Result<WsMsg, tokio_tungstenite::tungstenite::Error>> + Unpin,
    K: futures_util::Sink<WsMsg, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    let deadline = tokio::time::Instant::now() + TUNNEL_HANDSHAKE_TIMEOUT;
    loop {
        let remain = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remain.is_zero() {
            return Err("timed out waiting for tunnel HelloAck".into());
        }
        let next_msg = tokio::select! {
            _ = cancel.cancelled() => return Err("tunnel client cancelled during handshake".into()),
            res = tokio::time::timeout(remain, ws_rx.next()) => {
                res.map_err(|_| "timed out waiting for tunnel HelloAck".to_string())?
                    .ok_or_else(|| "tunnel websocket closed before HelloAck".to_string())?
                    .map_err(|e| format!("tunnel read error before HelloAck: {e}"))?
            }
        };
        match next_msg {
            WsMsg::Binary(bytes) => match decode_tunnel_frame(&bytes)? {
                TunnelFrame::HelloAck {
                    accepted,
                    error,
                    initial_window_bytes,
                    supports_builtin_git_tunnel,
                    ..
                } => {
                    if !accepted {
                        return Err(format!(
                            "control rejected tunnel Hello: {}",
                            error.unwrap_or_else(|| "unknown error".into())
                        ));
                    }
                    return Ok((
                        (initial_window_bytes as usize)
                            .clamp(2 * TUNNEL_WINDOW_ACK_THRESHOLD, 4 * 1024 * 1024),
                        supports_builtin_git_tunnel,
                    ));
                }
                other => {
                    return Err(format!("expected HelloAck first, got {other:?}"));
                }
            },
            WsMsg::Ping(payload) => {
                let _ = ws_tx.send(WsMsg::Pong(payload)).await;
            }
            WsMsg::Pong(_) | WsMsg::Frame(_) => {}
            WsMsg::Close(_) => return Err("tunnel closed before HelloAck".into()),
            WsMsg::Text(_) => return Err("unexpected text frame during tunnel handshake".into()),
        }
    }
}

async fn abort_and_remove_stream(
    streams: &Arc<Mutex<HashMap<u32, InboundStreamEntry>>>,
    stream_id: u32,
) {
    let mut map = streams.lock().await;
    if let Some(mut entry) = map.remove(&stream_id) {
        entry.aborted.store(true, Ordering::Release);
        entry.window_notify.notify_waiters();
        entry.req_tx.take();
        if let Some(abort) = entry.task_abort.take() {
            abort.abort();
        }
    }
}

async fn handle_control_frame(
    frame: TunnelFrame,
    router: &Router,
    streams: &Arc<Mutex<HashMap<u32, InboundStreamEntry>>>,
    ctrl_tx: &mpsc::UnboundedSender<CtrlOutMsg>,
    data_tx: &mpsc::Sender<TunnelFrame>,
    peer_initial_window: usize,
) {
    match frame {
        TunnelFrame::OpenStream {
            stream_id,
            method,
            path_and_query,
            headers,
            end_stream,
        } => {
            if stream_id == 0 {
                let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                    stream_id,
                    reason: "invalid stream_id 0".into(),
                }));
                return;
            }
            let parsed_method = match Method::from_bytes(method.as_bytes()) {
                Ok(m) => m,
                Err(e) => {
                    let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id,
                        reason: format!("invalid HTTP method: {e}"),
                    }));
                    return;
                }
            };
            let uri = if path_and_query.starts_with('/') {
                path_and_query
            } else {
                format!("/{path_and_query}")
            };

            let mut req_builder = Request::builder().method(parsed_method).uri(&uri);
            for (k, v) in headers {
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(&v),
                ) {
                    req_builder = req_builder.header(name, val);
                }
            }

            let req_buffered = Arc::new(AtomicUsize::new(0));
            let send_window = Arc::new(AtomicUsize::new(peer_initial_window));
            let window_notify = Arc::new(Notify::new());
            let aborted = Arc::new(AtomicBool::new(false));

            let (body, req_tx_opt) = if end_stream {
                (Body::empty(), None)
            } else {
                let (req_tx, req_rx) = mpsc::unbounded_channel();
                let req_stream = TunnelReqBodyStream {
                    stream_id,
                    rx: req_rx,
                    buffered_bytes: req_buffered.clone(),
                    consumed_unacked: 0,
                    ctrl_tx: ctrl_tx.clone(),
                    finished: false,
                };
                (Body::from_stream(req_stream), Some(req_tx))
            };

            let http_req = match req_builder.body(body) {
                Ok(r) => r,
                Err(e) => {
                    let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id,
                        reason: format!("build local HTTP request failed: {e}"),
                    }));
                    return;
                }
            };

            {
                let mut map = streams.lock().await;
                if map.contains_key(&stream_id) {
                    let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id,
                        reason: format!("duplicate active stream_id {stream_id}"),
                    }));
                    return;
                }
                if map.len() >= TUNNEL_MAX_CONCURRENT_STREAMS as usize {
                    let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id,
                        reason: "exceeded max concurrent tunnel streams".into(),
                    }));
                    return;
                }
                map.insert(
                    stream_id,
                    InboundStreamEntry {
                        req_tx: req_tx_opt,
                        req_buffered,
                        max_req_buffered: (TUNNEL_INITIAL_STREAM_WINDOW as usize).saturating_mul(2),
                        send_window: send_window.clone(),
                        window_notify: window_notify.clone(),
                        aborted: aborted.clone(),
                        task_abort: None,
                    },
                );
            }

            let router_clone = router.clone();
            let streams_clone = streams.clone();
            let ctrl_tx_clone = ctrl_tx.clone();
            let data_tx_clone = data_tx.clone();
            let join_handle = tokio::spawn(async move {
                execute_local_stream(
                    stream_id,
                    http_req,
                    router_clone,
                    &ctrl_tx_clone,
                    &data_tx_clone,
                    send_window,
                    window_notify,
                    aborted,
                )
                .await;
                streams_clone.lock().await.remove(&stream_id);
            });

            let mut map = streams.lock().await;
            if let Some(entry) = map.get_mut(&stream_id) {
                if !join_handle.is_finished() {
                    entry.task_abort = Some(join_handle.abort_handle());
                }
            } else {
                join_handle.abort();
            }
        }
        TunnelFrame::Data {
            stream_id,
            end_stream,
            payload,
        } => {
            let mut overflow = false;
            {
                let mut map = streams.lock().await;
                if let Some(entry) = map.get_mut(&stream_id) {
                    if !payload.is_empty() {
                        let new_total = entry
                            .req_buffered
                            .fetch_add(payload.len(), Ordering::AcqRel)
                            + payload.len();
                        if new_total > entry.max_req_buffered {
                            overflow = true;
                        } else if let Some(ref req_tx) = entry.req_tx {
                            if req_tx.send(Ok(Bytes::from(payload))).is_err() {
                                entry.req_tx.take();
                            }
                        }
                    }
                    if end_stream && !overflow {
                        entry.req_tx.take();
                    }
                }
            }
            if overflow {
                abort_and_remove_stream(streams, stream_id).await;
                let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                    stream_id,
                    reason: "request body receive window overflow".into(),
                }));
            }
        }
        TunnelFrame::EndStream { stream_id } => {
            let mut map = streams.lock().await;
            if let Some(entry) = map.get_mut(&stream_id) {
                entry.req_tx.take();
            }
        }
        TunnelFrame::WindowUpdate { stream_id, credit } => {
            if credit == 0 {
                return;
            }
            let map = streams.lock().await;
            if let Some(entry) = map.get(&stream_id) {
                saturating_add_tunnel_window(&entry.send_window, credit);
                entry.window_notify.notify_waiters();
            }
        }
        TunnelFrame::ResetStream { stream_id, .. } => {
            abort_and_remove_stream(streams, stream_id).await;
        }
        TunnelFrame::Hello { .. } | TunnelFrame::HelloAck { .. } | TunnelFrame::RespHead { .. } => {
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn execute_local_stream(
    stream_id: u32,
    req: Request<Body>,
    router: Router,
    ctrl_tx: &mpsc::UnboundedSender<CtrlOutMsg>,
    data_tx: &mpsc::Sender<TunnelFrame>,
    send_window: Arc<AtomicUsize>,
    window_notify: Arc<Notify>,
    aborted: Arc<AtomicBool>,
) {
    let resp = match router.oneshot(req).await {
        Ok(r) => r,
        Err(err) => {
            let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                stream_id,
                reason: format!("local router error: {err}"),
            }));
            return;
        }
    };

    if aborted.load(Ordering::Acquire) {
        return;
    }

    let status = resp.status().as_u16();
    let raw_headers: Vec<(String, String)> = resp
        .headers()
        .iter()
        .filter_map(|(k, v)| {
            v.to_str()
                .ok()
                .map(|val| (k.as_str().to_string(), val.to_string()))
        })
        .collect();
    let headers = filter_tunnel_headers(raw_headers);

    if ctrl_tx
        .send(CtrlOutMsg::Frame(TunnelFrame::RespHead {
            stream_id,
            status,
            headers,
            end_stream: false,
        }))
        .is_err()
    {
        return;
    }

    let mut body_stream = resp.into_body().into_data_stream();
    while let Some(chunk_res) = body_stream.next().await {
        if aborted.load(Ordering::Acquire) {
            return;
        }
        let chunk = match chunk_res {
            Ok(b) => b,
            Err(err) => {
                let _ = ctrl_tx.send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                    stream_id,
                    reason: format!("agent response body read error: {err}"),
                }));
                return;
            }
        };
        if chunk.is_empty() {
            continue;
        }

        let mut offset = 0usize;
        while offset < chunk.len() {
            let remaining = chunk.len() - offset;
            let take = loop {
                let notified = window_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if aborted.load(Ordering::Acquire) {
                    return;
                }
                let avail = send_window.load(Ordering::Acquire);
                let want = remaining.min(TUNNEL_DATA_CHUNK_SIZE);
                if avail > 0 {
                    let claim = avail.min(want);
                    if send_window
                        .compare_exchange(avail, avail - claim, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        break claim;
                    }
                    continue;
                }
                notified.await;
            };
            let end = offset + take;
            let frame = TunnelFrame::Data {
                stream_id,
                end_stream: false,
                payload: chunk[offset..end].to_vec(),
            };
            if data_tx.send(frame).await.is_err() {
                return;
            }
            offset = end;
        }
    }

    if !aborted.load(Ordering::Acquire) {
        let _ = data_tx
            .send(TunnelFrame::Data {
                stream_id,
                end_stream: true,
                payload: Vec::new(),
            })
            .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_tunnel_ws_url_handles_http_and_https() {
        assert_eq!(
            build_tunnel_ws_url("http://192.168.11.186:8080/", "node-1").unwrap(),
            "ws://192.168.11.186:8080/internal/v1/nodes/node-1/tunnel"
        );
        assert_eq!(
            build_tunnel_ws_url("https://ctrl.example.com", "node-2").unwrap(),
            "wss://ctrl.example.com/internal/v1/nodes/node-2/tunnel"
        );
        assert!(build_tunnel_ws_url("ftp://bad", "node-1").is_err());
        assert!(build_tunnel_ws_url("http://127.0.0.1:8080", "  ").is_err());
        assert!(build_tunnel_ws_url("http://127.0.0.1:8080", "node/1").is_err());
        assert!(build_tunnel_ws_url("http://127.0.0.1:8080", "node?x=1").is_err());
        assert!(build_tunnel_ws_url("http://127.0.0.1:8080", "node#frag").is_err());
        assert!(build_tunnel_ws_url("http://127.0.0.1:8080", "node%2f1").is_err());
    }

    #[tokio::test]
    async fn handle_control_frame_rejects_zero_and_duplicate_stream_id_and_caps_window() {
        let router = Router::new();
        let streams = Arc::new(Mutex::new(HashMap::new()));
        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
        let (data_tx, _data_rx) = mpsc::channel(8);

        handle_control_frame(
            TunnelFrame::OpenStream {
                stream_id: 0,
                method: "GET".into(),
                path_and_query: "/healthz".into(),
                headers: vec![],
                end_stream: true,
            },
            &router,
            &streams,
            &ctrl_tx,
            &data_tx,
            256 * 1024,
        )
        .await;
        match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::ResetStream { stream_id, reason }) => {
                assert_eq!(stream_id, 0);
                assert!(reason.contains("invalid stream_id 0"));
            }
            _ => panic!("expected ResetStream for stream_id=0"),
        }

        let dup_win = Arc::new(AtomicUsize::new(1024));
        {
            let mut map = streams.lock().await;
            map.insert(
                7,
                InboundStreamEntry {
                    req_tx: None,
                    req_buffered: Arc::new(AtomicUsize::new(0)),
                    max_req_buffered: 64 * 1024,
                    send_window: dup_win.clone(),
                    window_notify: Arc::new(Notify::new()),
                    aborted: Arc::new(AtomicBool::new(false)),
                    task_abort: None,
                },
            );
        }

        handle_control_frame(
            TunnelFrame::OpenStream {
                stream_id: 7,
                method: "GET".into(),
                path_and_query: "/healthz".into(),
                headers: vec![],
                end_stream: true,
            },
            &router,
            &streams,
            &ctrl_tx,
            &data_tx,
            256 * 1024,
        )
        .await;
        match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::ResetStream { stream_id, reason }) => {
                assert_eq!(stream_id, 7);
                assert!(reason.contains("duplicate"));
            }
            _ => panic!("expected ResetStream for duplicate stream_id=7"),
        }

        handle_control_frame(
            TunnelFrame::WindowUpdate {
                stream_id: 7,
                credit: u32::MAX,
            },
            &router,
            &streams,
            &ctrl_tx,
            &data_tx,
            256 * 1024,
        )
        .await;
        assert_eq!(dup_win.load(Ordering::Acquire), 64 * 1024 * 1024);
    }
}
