use axum::{
    body::Bytes,
    extract::ws::{Message, WebSocket},
    http::{HeaderMap, HeaderName, HeaderValue, StatusCode},
};
use chrono::Utc;
use futures_util::{
    SinkExt, Stream, StreamExt,
    stream::{SplitSink, SplitStream},
};
use modorch::{prelude::*, *};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use taskflow_proto::{
    TUNNEL_DATA_CHUNK_SIZE, TUNNEL_INITIAL_STREAM_WINDOW, TUNNEL_MAX_CONCURRENT_STREAMS,
    TUNNEL_PROTOCOL_VERSION, TunnelFrame, decode_tunnel_frame, encode_tunnel_frame,
    filter_tunnel_headers, normalize_tunnel_control_base_url, saturating_add_tunnel_window,
};
use tokio::sync::{Notify, RwLock, mpsc, oneshot};

const TUNNEL_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const TUNNEL_PING_INTERVAL: Duration = Duration::from_secs(15);
const TUNNEL_LIVENESS_TIMEOUT: Duration = Duration::from_secs(45);
const TUNNEL_WINDOW_ACK_THRESHOLD: usize = 128 * 1024;
const TUNNEL_DATA_QUEUE_CAP: usize = 64;

pub fn agent_tunnel_descriptor() -> ComponentDescriptor {
    let mut desc = ComponentDescriptor::new(ComponentRef::initiator("agent-tunnel"));
    desc.execution = ExecutionPolicy::Concurrent {
        max_in_flight: NonZeroUsize::new(64).expect("non-zero"),
    };
    desc.failure = FailurePolicy::FailFast;
    desc
}

pub struct AgentTunnelFactory;

impl InitiatorFactory for AgentTunnelFactory {
    fn descriptor(&self) -> ComponentDescriptor {
        agent_tunnel_descriptor()
    }

    fn validate_config(&self, _config: &ComponentConfig) -> FrameworkResult<()> {
        Ok(())
    }

    fn create(&self, _config: &ComponentConfig) -> FrameworkResult<Box<dyn Initiator>> {
        Ok(Box::new(AgentTunnelInitiator { hub: None }))
    }
}

pub struct AgentTunnelInitiator {
    hub: Option<Arc<AgentTunnelHub>>,
}

#[async_trait]
impl Lifecycle for AgentTunnelInitiator {
    async fn setup(&mut self, _ctx: &SetupContext) -> FrameworkResult<()> {
        self.hub = Some(Arc::new(AgentTunnelHub::new()));
        Ok(())
    }

    async fn begin_shutdown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(ref hub) = self.hub {
            hub.shutdown_all().await;
        }
        Ok(())
    }

    async fn teardown(&mut self, _ctx: &ShutdownContext) -> FrameworkResult<()> {
        if let Some(hub) = self.hub.take() {
            hub.shutdown_all().await;
        }
        Ok(())
    }
}

impl Initiator for AgentTunnelInitiator {
    fn descriptor(&self) -> ComponentDescriptor {
        agent_tunnel_descriptor()
    }

    fn export_services(&self, publisher: &mut ServicePublisher) -> FrameworkResult<()> {
        let hub = self.hub.as_ref().ok_or_else(|| {
            FrameworkError::ServiceUnavailable("agent-tunnel service not initialized".into())
        })?;
        publisher.publish("agent-tunnel", hub.clone())
    }
}

#[derive(Debug, Clone)]
pub struct TunnelInfo {
    pub session_id: u64,
    pub node_id: String,
    pub agent_version: String,
    pub control_base_url: Option<String>,
    pub connected_at: String,
}

enum CtrlOutMsg {
    Frame(TunnelFrame),
    Ping(Bytes),
    Pong(Bytes),
    Close(String),
}

type RespHeadResult = Result<(StatusCode, HeaderMap, bool), String>;

struct StreamEntry {
    head_tx: Option<oneshot::Sender<RespHeadResult>>,
    body_tx: Option<mpsc::UnboundedSender<Result<Bytes, std::io::Error>>>,
    buffered_bytes: Arc<AtomicUsize>,
    max_buffered_bytes: usize,
    send_window: Arc<AtomicUsize>,
    window_notify: Arc<Notify>,
    aborted: Arc<AtomicBool>,
}

pub struct TunnelSessionHandle {
    pub info: TunnelInfo,
    max_concurrent_streams: usize,
    peer_initial_window: usize,
    local_initial_window: usize,
    closed: AtomicBool,
    close_notify: Notify,
    next_stream_id: AtomicU32,
    ctrl_tx: mpsc::UnboundedSender<CtrlOutMsg>,
    data_tx: mpsc::Sender<TunnelFrame>,
    streams: Mutex<HashMap<u32, StreamEntry>>,
}

pub struct TunnelResponseStream {
    session: Arc<TunnelSessionHandle>,
    stream_id: u32,
    rx: mpsc::UnboundedReceiver<Result<Bytes, std::io::Error>>,
    buffered_bytes: Arc<AtomicUsize>,
    consumed_unacked: usize,
    finished: bool,
}

impl TunnelResponseStream {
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

impl Stream for TunnelResponseStream {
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

impl Drop for TunnelResponseStream {
    fn drop(&mut self) {
        self.session.remove_stream(self.stream_id);
        if !self.finished && !self.session.is_closed() {
            let _ = self
                .session
                .ctrl_tx
                .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                    stream_id: self.stream_id,
                    reason: "consumer dropped".into(),
                }));
        }
    }
}

pub struct TunnelHttpResponse {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Option<TunnelResponseStream>,
}

struct PendingStreamGuard<'a> {
    session: &'a TunnelSessionHandle,
    stream_id: u32,
    active: bool,
}

impl Drop for PendingStreamGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            self.session.remove_stream(self.stream_id);
            if !self.session.is_closed() {
                let _ = self
                    .session
                    .ctrl_tx
                    .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                        stream_id: self.stream_id,
                        reason: "request cancelled".into(),
                    }));
            }
        }
    }
}

impl TunnelSessionHandle {
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn lock_streams(&self) -> std::sync::MutexGuard<'_, HashMap<u32, StreamEntry>> {
        self.streams.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn has_stream(&self, stream_id: u32) -> bool {
        self.lock_streams().contains_key(&stream_id)
    }

    fn close_all(&self, reason: &str) {
        if self.closed.swap(true, Ordering::AcqRel) {
            return;
        }
        self.close_notify.notify_waiters();
        let _ = self.ctrl_tx.send(CtrlOutMsg::Close(reason.to_string()));
        let mut map = self.lock_streams();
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

    fn remove_stream(&self, stream_id: u32) {
        let mut map = self.lock_streams();
        if let Some(mut entry) = map.remove(&stream_id) {
            entry.aborted.store(true, Ordering::Release);
            entry.window_notify.notify_waiters();
            if let Some(tx) = entry.head_tx.take() {
                let _ = tx.send(Err("tunnel stream aborted".into()));
            }
            drop(entry.body_tx.take());
        }
    }

    fn remove_stream_with_error(&self, stream_id: u32, reason: &str) {
        let mut map = self.lock_streams();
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

    fn handle_inbound_frame(&self, frame: TunnelFrame) {
        match frame {
            TunnelFrame::RespHead {
                stream_id,
                status,
                headers,
                end_stream,
            } => {
                let mut hdrs = HeaderMap::new();
                for (k, v) in headers {
                    if let (Ok(name), Ok(val)) = (
                        HeaderName::from_bytes(k.as_bytes()),
                        HeaderValue::from_str(&v),
                    ) {
                        hdrs.append(name, val);
                    }
                }
                let status_code =
                    StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
                let head_send_failed = {
                    let mut map = self.lock_streams();
                    if let Some(entry) = map.get_mut(&stream_id) {
                        if let Some(head_tx) = entry.head_tx.take() {
                            if head_tx.send(Ok((status_code, hdrs, end_stream))).is_err() {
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
                            reason: "caller cancelled".into(),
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
                    let mut map = self.lock_streams();
                    if let Some(entry) = map.get_mut(&stream_id) {
                        if entry.head_tx.is_some() {
                            reset_reason = Some("received Data frame before RespHead");
                        } else if !payload.is_empty() {
                            let new_total = entry
                                .buffered_bytes
                                .fetch_add(payload.len(), Ordering::AcqRel)
                                + payload.len();
                            if new_total > entry.max_buffered_bytes {
                                reset_reason = Some("stream receive window overflow");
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
                let mut map = self.lock_streams();
                if let Some(mut entry) = map.remove(&stream_id) {
                    entry.aborted.store(true, Ordering::Release);
                    entry.window_notify.notify_waiters();
                    if let Some(tx) = entry.head_tx.take() {
                        let _ = tx.send(Err("agent ended stream before response headers".into()));
                    }
                    entry.body_tx.take();
                }
            }
            TunnelFrame::WindowUpdate { stream_id, credit } => {
                if credit == 0 {
                    return;
                }
                let map = self.lock_streams();
                if let Some(entry) = map.get(&stream_id) {
                    saturating_add_tunnel_window(&entry.send_window, credit);
                    entry.window_notify.notify_waiters();
                }
            }
            TunnelFrame::ResetStream { stream_id, reason } => {
                let mut map = self.lock_streams();
                if let Some(mut entry) = map.remove(&stream_id) {
                    entry.aborted.store(true, Ordering::Release);
                    entry.window_notify.notify_waiters();
                    let msg = if reason.trim().is_empty() {
                        "agent reset stream".to_string()
                    } else {
                        format!("agent reset stream: {reason}")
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

    pub async fn send_request(
        self: &Arc<Self>,
        method: &str,
        path_and_query: &str,
        headers: Vec<(String, String)>,
        body: Bytes,
        request_timeout: Option<Duration>,
    ) -> Result<TunnelHttpResponse, String> {
        if self.is_closed() {
            return Err("reverse tunnel session is closed".into());
        }

        let stream_id = loop {
            let candidate = self.next_stream_id.fetch_add(2, Ordering::SeqCst);
            if candidate != 0 {
                break candidate;
            }
        };

        let has_body = !body.is_empty();
        let open_frame = TunnelFrame::OpenStream {
            stream_id,
            method: method.to_string(),
            path_and_query: path_and_query.to_string(),
            headers: filter_tunnel_headers(headers),
            end_stream: !has_body,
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
            let mut map = self.lock_streams();
            if self.is_closed() {
                return Err("reverse tunnel session is closed".into());
            }
            if map.len() >= self.max_concurrent_streams {
                return Err(format!(
                    "reverse tunnel exceeded max concurrent streams ({})",
                    self.max_concurrent_streams
                ));
            }
            map.insert(
                stream_id,
                StreamEntry {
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

        let mut pending_guard = PendingStreamGuard {
            session: self.as_ref(),
            stream_id,
            active: true,
        };

        if self.ctrl_tx.send(CtrlOutMsg::Frame(open_frame)).is_err() {
            pending_guard.active = false;
            self.remove_stream(stream_id);
            return Err("reverse tunnel session closed before sending request".into());
        }

        if has_body {
            let session = self.clone();
            let send_win = send_window.clone();
            let win_notify = window_notify.clone();
            let abort_flag = aborted.clone();
            tokio::spawn(async move {
                let total = body.len();
                let mut offset = 0usize;
                while offset < total {
                    let remaining = total - offset;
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
                    let is_last = end == total;
                    let frame = TunnelFrame::Data {
                        stream_id,
                        end_stream: is_last,
                        payload: body[offset..end].to_vec(),
                    };
                    if session.data_tx.send(frame).await.is_err() {
                        return;
                    }
                    offset = end;
                }
            });
        }

        let head_outcome = match request_timeout {
            Some(dur) => match tokio::time::timeout(dur, head_rx).await {
                Ok(res) => res,
                Err(_) => {
                    pending_guard.active = false;
                    let _ = self
                        .ctrl_tx
                        .send(CtrlOutMsg::Frame(TunnelFrame::ResetStream {
                            stream_id,
                            reason: format!("request timed out after {}ms", dur.as_millis()),
                        }));
                    self.remove_stream(stream_id);
                    return Err(format!(
                        "reverse tunnel request timed out after {}ms",
                        dur.as_millis()
                    ));
                }
            },
            None => head_rx.await,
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
                return Err("reverse tunnel response channel closed".into());
            }
        };

        if end_stream {
            pending_guard.active = false;
            self.remove_stream(stream_id);
            return Ok(TunnelHttpResponse {
                status,
                headers,
                body: None,
            });
        }

        pending_guard.active = false;
        Ok(TunnelHttpResponse {
            status,
            headers,
            body: Some(TunnelResponseStream {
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

type BusinessDispatchHook = Arc<dyn Fn(&str) + Send + Sync>;

struct AgentTunnelHubInner {
    sessions: RwLock<HashMap<String, Arc<TunnelSessionHandle>>>,
    next_session_id: AtomicU64,
    shutdown: AtomicBool,
    business_dispatch_hook: std::sync::RwLock<Option<BusinessDispatchHook>>,
}

#[derive(Clone)]
pub struct AgentTunnelHub {
    inner: Arc<AgentTunnelHubInner>,
}

impl Default for AgentTunnelHub {
    fn default() -> Self {
        Self::new()
    }
}

impl AgentTunnelHub {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(AgentTunnelHubInner {
                sessions: RwLock::new(HashMap::new()),
                next_session_id: AtomicU64::new(0),
                shutdown: AtomicBool::new(false),
                business_dispatch_hook: std::sync::RwLock::new(None),
            }),
        }
    }

    pub fn set_business_dispatch_hook(&self, hook: Arc<dyn Fn(&str) + Send + Sync>) {
        let mut g = self
            .inner
            .business_dispatch_hook
            .write()
            .unwrap_or_else(|e| e.into_inner());
        *g = Some(hook);
    }

    pub fn notify_business_dispatch(&self, node_id: &str) {
        let hook = {
            let g = self
                .inner
                .business_dispatch_hook
                .read()
                .unwrap_or_else(|e| e.into_inner());
            g.clone()
        };
        if let Some(cb) = hook {
            cb(node_id);
        }
    }

    #[cfg(test)]
    pub async fn register_dummy_connected_for_test(&self, node_id: &str) {
        let clean_node_id = node_id.trim().to_string();
        if clean_node_id.is_empty() {
            return;
        }
        let session_id = self.inner.next_session_id.fetch_add(1, Ordering::SeqCst) + 1;
        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
        let (data_tx, mut data_rx) = mpsc::channel(TUNNEL_DATA_QUEUE_CAP);
        let session = Arc::new(TunnelSessionHandle {
            info: TunnelInfo {
                session_id,
                node_id: clean_node_id.clone(),
                agent_version: env!("CARGO_PKG_VERSION").to_string(),
                control_base_url: None,
                connected_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
            max_concurrent_streams: TUNNEL_MAX_CONCURRENT_STREAMS as usize,
            peer_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            local_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
            next_stream_id: AtomicU32::new(1),
            ctrl_tx,
            data_tx,
            streams: Mutex::new(HashMap::new()),
        });
        let session_hold = session.clone();
        tokio::spawn(async move {
            let notified = session_hold.close_notify.notified();
            tokio::pin!(notified);
            loop {
                notified.as_mut().enable();
                if session_hold.is_closed() {
                    break;
                }
                tokio::select! {
                    _ = &mut notified => break,
                    msg = ctrl_rx.recv() => {
                        if msg.is_none() {
                            break;
                        }
                    }
                    msg = data_rx.recv() => {
                        if msg.is_none() {
                            break;
                        }
                    }
                }
            }
        });
        let old_session = {
            let mut map = self.inner.sessions.write().await;
            map.insert(clean_node_id, session)
        };
        if let Some(old) = old_session {
            old.close_all("replaced by dummy test session");
        }
    }

    pub async fn get_session(&self, node_id: &str) -> Option<Arc<TunnelSessionHandle>> {
        let map = self.inner.sessions.read().await;
        map.get(node_id).filter(|s| !s.is_closed()).cloned()
    }

    pub async fn is_connected(&self, node_id: &str) -> bool {
        self.get_session(node_id).await.is_some()
    }

    pub async fn tunnel_info(&self, node_id: &str) -> Option<TunnelInfo> {
        self.get_session(node_id).await.map(|s| s.info.clone())
    }

    pub async fn snapshot_infos(&self) -> HashMap<String, TunnelInfo> {
        let map = self.inner.sessions.read().await;
        map.iter()
            .filter(|(_, s)| !s.is_closed())
            .map(|(k, s)| (k.clone(), s.info.clone()))
            .collect()
    }

    pub async fn control_base_url_for(&self, node_id: &str) -> Option<String> {
        self.get_session(node_id)
            .await
            .and_then(|s| s.info.control_base_url.clone())
    }

    pub async fn disconnect_node(&self, node_id: &str) {
        let clean = node_id.trim();
        if clean.is_empty() {
            return;
        }
        let existing = {
            let mut map = self.inner.sessions.write().await;
            map.remove(clean)
        };
        if let Some(old) = existing {
            old.close_all("node deleted");
        }
    }

    pub async fn shutdown_all(&self) {
        self.inner.shutdown.store(true, Ordering::SeqCst);
        let sessions: Vec<Arc<TunnelSessionHandle>> = {
            let mut map = self.inner.sessions.write().await;
            map.drain().map(|(_, v)| v).collect()
        };
        for s in sessions {
            s.close_all("control plane shutting down");
        }
    }

    pub async fn accept_websocket(self, ws: WebSocket, node_id: String, host_hint: Option<String>) {
        if self.inner.shutdown.load(Ordering::Acquire) {
            return;
        }

        let clean_node_id = node_id.trim().to_string();
        let (mut ws_tx, mut ws_rx): (SplitSink<WebSocket, Message>, SplitStream<WebSocket>) =
            ws.split();

        let hello = match read_hello_frame(&mut ws_rx, &mut ws_tx).await {
            Ok(h) => h,
            Err(err) => {
                tracing::warn!(node_id = %clean_node_id, error = %err, "agent reverse tunnel handshake failed");
                let ack = TunnelFrame::HelloAck {
                    session_id: 0,
                    accepted: false,
                    error: Some(err),
                    initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
                };
                if let Ok(encoded) = encode_tunnel_frame(&ack) {
                    let _ = ws_tx.send(Message::Binary(encoded.into())).await;
                }
                let _ = ws_tx.close().await;
                return;
            }
        };

        if clean_node_id.is_empty()
            || hello.protocol_version != TUNNEL_PROTOCOL_VERSION
            || hello.node_id.trim() != clean_node_id
        {
            let err = format!(
                "tunnel hello mismatch: expected node_id '{}' proto={}, got '{}' proto={}",
                clean_node_id, TUNNEL_PROTOCOL_VERSION, hello.node_id, hello.protocol_version
            );
            tracing::warn!(node_id = %clean_node_id, error = %err, "rejecting agent tunnel hello");
            let ack = TunnelFrame::HelloAck {
                session_id: 0,
                accepted: false,
                error: Some(err),
                initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
            };
            if let Ok(encoded) = encode_tunnel_frame(&ack) {
                let _ = ws_tx.send(Message::Binary(encoded.into())).await;
            }
            let _ = ws_tx.close().await;
            return;
        }

        let session_id = self.inner.next_session_id.fetch_add(1, Ordering::SeqCst) + 1;
        let ack = TunnelFrame::HelloAck {
            session_id,
            accepted: true,
            error: None,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        };
        match encode_tunnel_frame(&ack) {
            Ok(encoded) => {
                if ws_tx.send(Message::Binary(encoded.into())).await.is_err() {
                    return;
                }
            }
            Err(_) => return,
        }

        let resolved_ctrl_base = hello
            .control_base_url
            .as_deref()
            .and_then(normalize_tunnel_control_base_url)
            .or_else(|| {
                host_hint
                    .as_deref()
                    .and_then(normalize_tunnel_control_base_url)
            });

        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
        let (data_tx, mut data_rx) = mpsc::channel(TUNNEL_DATA_QUEUE_CAP);

        let session = Arc::new(TunnelSessionHandle {
            info: TunnelInfo {
                session_id,
                node_id: clean_node_id.clone(),
                agent_version: hello.agent_version,
                control_base_url: resolved_ctrl_base.clone(),
                connected_at: Utc::now().format("%Y-%m-%dT%H:%M:%SZ").to_string(),
            },
            max_concurrent_streams: (hello.max_concurrent_streams as usize)
                .clamp(1, TUNNEL_MAX_CONCURRENT_STREAMS as usize),
            peer_initial_window: (hello.initial_window_bytes as usize)
                .clamp(2 * TUNNEL_WINDOW_ACK_THRESHOLD, 4 * 1024 * 1024),
            local_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
            next_stream_id: AtomicU32::new(1),
            ctrl_tx,
            data_tx,
            streams: Mutex::new(HashMap::new()),
        });

        let old_session = {
            let mut map = self.inner.sessions.write().await;
            if self.inner.shutdown.load(Ordering::Acquire) {
                return;
            }
            map.insert(clean_node_id.clone(), session.clone())
        };
        if let Some(old) = old_session {
            tracing::info!(
                node_id = %clean_node_id,
                old_session_id = old.info.session_id,
                new_session_id = session_id,
                "replacing previous agent reverse tunnel session"
            );
            old.close_all("replaced by newer tunnel session");
        }

        tracing::info!(
            node_id = %clean_node_id,
            session_id = session_id,
            agent_version = %session.info.agent_version,
            control_base_url = ?resolved_ctrl_base,
            "agent reverse tunnel established"
        );

        let session_writer = session.clone();
        let mut writer_task = tokio::spawn(async move {
            let mut write_failed = false;
            loop {
                tokio::select! {
                    biased;
                    msg_opt = ctrl_rx.recv() => {
                        let Some(msg) = msg_opt else { break; };
                        match msg {
                            CtrlOutMsg::Frame(frame) => {
                                match encode_tunnel_frame(&frame) {
                                    Ok(bytes) => {
                                        if ws_tx.send(Message::Binary(bytes.into())).await.is_err() {
                                            write_failed = true;
                                            break;
                                        }
                                    }
                                    Err(err) => {
                                        tracing::warn!(error = %err, "control failed encoding outbound tunnel frame");
                                    }
                                }
                            }
                            CtrlOutMsg::Ping(bytes) => {
                                if ws_tx.send(Message::Ping(bytes)).await.is_err() {
                                    write_failed = true;
                                    break;
                                }
                            }
                            CtrlOutMsg::Pong(bytes) => {
                                if ws_tx.send(Message::Pong(bytes)).await.is_err() {
                                    write_failed = true;
                                    break;
                                }
                            }
                            CtrlOutMsg::Close(_reason) => {
                                let _ = ws_tx.close().await;
                                break;
                            }
                        }
                    }
                    frame_opt = data_rx.recv() => {
                        let Some(frame) = frame_opt else { break; };
                        if let TunnelFrame::Data { stream_id, .. } = &frame
                            && !session_writer.has_stream(*stream_id)
                        {
                            continue;
                        }
                        match encode_tunnel_frame(&frame) {
                            Ok(bytes) => {
                                if ws_tx.send(Message::Binary(bytes.into())).await.is_err() {
                                    write_failed = true;
                                    break;
                                }
                            }
                            Err(err) => {
                                tracing::warn!(error = %err, "control failed encoding outbound data tunnel frame");
                            }
                        }
                    }
                }
            }
            if write_failed {
                session_writer.close_all("websocket write failed");
            }
        });

        let mut last_seen = Instant::now();
        let mut ping_interval = tokio::time::interval(TUNNEL_PING_INTERVAL);
        ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ping_interval.tick().await;

        let disconnect_reason: String = loop {
            let close_notified = session.close_notify.notified();
            tokio::pin!(close_notified);
            close_notified.as_mut().enable();
            if session.is_closed() || self.inner.shutdown.load(Ordering::Acquire) {
                break "tunnel closed".to_string();
            }
            tokio::select! {
                _ = &mut close_notified => {
                    break "tunnel closed".to_string();
                }
                _ = ping_interval.tick() => {
                    if last_seen.elapsed() > TUNNEL_LIVENESS_TIMEOUT {
                        break "tunnel keepalive timeout".to_string();
                    }
                    if session.ctrl_tx.send(CtrlOutMsg::Ping(Bytes::from_static(b"tf"))).is_err() {
                        break "tunnel outbound channel closed".to_string();
                    }
                }
                incoming = ws_rx.next() => {
                    match incoming {
                        Some(Ok(Message::Binary(bytes))) => {
                            last_seen = Instant::now();
                            match decode_tunnel_frame(&bytes) {
                                Ok(frame) => session.handle_inbound_frame(frame),
                                Err(err) => {
                                    tracing::warn!(node_id = %clean_node_id, error = %err, "invalid inbound tunnel frame");
                                    break format!("invalid tunnel frame: {err}");
                                }
                            }
                        }
                        Some(Ok(Message::Pong(_))) => {
                            last_seen = Instant::now();
                        }
                        Some(Ok(Message::Ping(payload))) => {
                            last_seen = Instant::now();
                            let _ = session.ctrl_tx.send(CtrlOutMsg::Pong(payload));
                        }
                        Some(Ok(Message::Close(_))) => {
                            break "agent closed reverse tunnel".to_string();
                        }
                        Some(Ok(Message::Text(_))) => {
                            last_seen = Instant::now();
                        }
                        Some(Err(err)) => {
                            break format!("websocket error: {err}");
                        }
                        None => {
                            break "websocket stream ended".to_string();
                        }
                    }
                }
            }
        };

        session.close_all(&disconnect_reason);
        drop(ws_rx);
        if tokio::time::timeout(Duration::from_secs(2), &mut writer_task)
            .await
            .is_err()
        {
            writer_task.abort();
        }

        {
            let mut map = self.inner.sessions.write().await;
            if map
                .get(&clean_node_id)
                .is_some_and(|cur| cur.info.session_id == session_id)
            {
                map.remove(&clean_node_id);
            }
        }

        tracing::info!(
            node_id = %clean_node_id,
            session_id = session_id,
            reason = %disconnect_reason,
            "agent reverse tunnel disconnected"
        );
    }
}

struct ParsedHello {
    node_id: String,
    protocol_version: u8,
    agent_version: String,
    control_base_url: Option<String>,
    max_concurrent_streams: u32,
    initial_window_bytes: u32,
}

async fn read_hello_frame(
    ws_rx: &mut SplitStream<WebSocket>,
    ws_tx: &mut SplitSink<WebSocket, Message>,
) -> Result<ParsedHello, String> {
    let deadline = tokio::time::Instant::now() + TUNNEL_HANDSHAKE_TIMEOUT;
    loop {
        let remain = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remain.is_zero() {
            return Err("timed out waiting for tunnel Hello frame".into());
        }
        let msg = tokio::time::timeout(remain, ws_rx.next())
            .await
            .map_err(|_| "timed out waiting for tunnel Hello frame".to_string())?
            .ok_or_else(|| "websocket closed before Hello frame".to_string())?
            .map_err(|e| format!("websocket read error before Hello: {e}"))?;

        match msg {
            Message::Binary(bytes) => match decode_tunnel_frame(&bytes)? {
                TunnelFrame::Hello {
                    node_id,
                    protocol_version,
                    agent_version,
                    control_base_url,
                    max_concurrent_streams,
                    initial_window_bytes,
                } => {
                    return Ok(ParsedHello {
                        node_id,
                        protocol_version,
                        agent_version,
                        control_base_url,
                        max_concurrent_streams,
                        initial_window_bytes,
                    });
                }
                other => {
                    return Err(format!("expected Hello frame first, got {other:?}"));
                }
            },
            Message::Ping(p) => {
                let _ = ws_tx.send(Message::Pong(p)).await;
            }
            Message::Pong(_) => {}
            Message::Close(_) => return Err("websocket closed before Hello".into()),
            Message::Text(_) => return Err("unexpected text frame during tunnel handshake".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::get};
    use tokio::net::TcpListener;
    use tokio_tungstenite::{connect_async, tungstenite::Message as WsMsg};

    #[tokio::test]
    async fn hub_dispatches_rpc_and_replaces_stale_session_cleanly() {
        let hub = AgentTunnelHub::new();
        let hub_srv = hub.clone();
        let app = Router::new().route(
            "/tunnel/{node_id}",
            get(
                move |ws: axum::extract::ws::WebSocketUpgrade,
                      axum::extract::Path(node_id): axum::extract::Path<String>| {
                    let hub = hub_srv.clone();
                    async move {
                        let hub_ws = hub.clone();
                        ws.on_upgrade(move |sock| hub_ws.accept_websocket(sock, node_id, None))
                    }
                },
            ),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let url = format!("ws://{addr}/tunnel/node-1");
        let (mut ws1, _) = connect_async(&url).await.unwrap();
        let hello1 = encode_tunnel_frame(&TunnelFrame::Hello {
            node_id: "node-1".into(),
            protocol_version: TUNNEL_PROTOCOL_VERSION,
            agent_version: "0.2.0-rc.65".into(),
            control_base_url: Some("http://192.168.1.10:8080".into()),
            max_concurrent_streams: 16,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        })
        .unwrap();
        ws1.send(WsMsg::Binary(hello1.into())).await.unwrap();
        let ack1_msg = ws1.next().await.unwrap().unwrap();
        let WsMsg::Binary(ack1_bytes) = ack1_msg else {
            panic!("expected binary HelloAck");
        };
        let TunnelFrame::HelloAck {
            session_id: sid1,
            accepted: true,
            ..
        } = decode_tunnel_frame(&ack1_bytes).unwrap()
        else {
            panic!("expected accepted HelloAck");
        };
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(hub.is_connected("node-1").await);
        assert_eq!(
            hub.control_base_url_for("node-1").await.as_deref(),
            Some("http://192.168.1.10:8080")
        );

        // Connect second session; it must replace first, and closing ws1 must NOT evict ws2.
        let (mut ws2, _) = connect_async(&url).await.unwrap();
        let hello2 = encode_tunnel_frame(&TunnelFrame::Hello {
            node_id: "node-1".into(),
            protocol_version: TUNNEL_PROTOCOL_VERSION,
            agent_version: "0.2.0-rc.66".into(),
            control_base_url: None,
            max_concurrent_streams: 16,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        })
        .unwrap();
        ws2.send(WsMsg::Binary(hello2.into())).await.unwrap();
        let ack2_msg = ws2.next().await.unwrap().unwrap();
        let WsMsg::Binary(ack2_bytes) = ack2_msg else {
            panic!("expected binary HelloAck");
        };
        let TunnelFrame::HelloAck {
            session_id: sid2,
            accepted: true,
            ..
        } = decode_tunnel_frame(&ack2_bytes).unwrap()
        else {
            panic!("expected accepted HelloAck 2");
        };
        assert!(sid2 > sid1);

        let _ = ws1.close(None).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let info = hub
            .tunnel_info("node-1")
            .await
            .expect("ws2 must stay registered");
        assert_eq!(info.session_id, sid2);

        // Echo a streaming response on ws2
        let echo_task = tokio::spawn(async move {
            while let Some(Ok(msg)) = ws2.next().await {
                if let WsMsg::Binary(b) = msg {
                    if let Ok(TunnelFrame::OpenStream { stream_id, .. }) = decode_tunnel_frame(&b) {
                        let head = encode_tunnel_frame(&TunnelFrame::RespHead {
                            stream_id,
                            status: 200,
                            headers: vec![("x-taskflow-tail-truncated".into(), "true".into())],
                            end_stream: false,
                        })
                        .unwrap();
                        ws2.send(WsMsg::Binary(head.into())).await.unwrap();
                        let data = encode_tunnel_frame(&TunnelFrame::Data {
                            stream_id,
                            end_stream: true,
                            payload: b"hello-tunnel".to_vec(),
                        })
                        .unwrap();
                        ws2.send(WsMsg::Binary(data.into())).await.unwrap();
                        break;
                    }
                }
            }
            ws2
        });

        let sess = hub.get_session("node-1").await.unwrap();
        let resp = sess
            .send_request(
                "GET",
                "/agent/v1/workspaces/ws-1/runtime",
                vec![],
                Bytes::new(),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(
            resp.headers
                .get("x-taskflow-tail-truncated")
                .and_then(|v| v.to_str().ok()),
            Some("true")
        );
        let mut body_stream = resp.body.unwrap();
        let chunk = body_stream.next().await.unwrap().unwrap();
        assert_eq!(chunk.as_ref(), b"hello-tunnel");
        assert!(body_stream.next().await.is_none());

        let _ = echo_task.await;
        hub.shutdown_all().await;
        srv.abort();
    }

    fn test_session_with_ctrl() -> (
        Arc<TunnelSessionHandle>,
        mpsc::UnboundedReceiver<CtrlOutMsg>,
        mpsc::Receiver<TunnelFrame>,
    ) {
        let (ctrl_tx, ctrl_rx) = mpsc::unbounded_channel();
        let (data_tx, data_rx) = mpsc::channel(8);
        let session = Arc::new(TunnelSessionHandle {
            info: TunnelInfo {
                session_id: 1,
                node_id: "test-node".into(),
                agent_version: "0.2.0-rc.65".into(),
                control_base_url: None,
                connected_at: "2026-12-14T00:00:00Z".into(),
            },
            max_concurrent_streams: 8,
            peer_initial_window: 256 * 1024,
            local_initial_window: TUNNEL_INITIAL_STREAM_WINDOW as usize,
            closed: AtomicBool::new(false),
            close_notify: Notify::new(),
            next_stream_id: AtomicU32::new(1),
            ctrl_tx,
            data_tx,
            streams: Mutex::new(HashMap::new()),
        });
        (session, ctrl_rx, data_rx)
    }

    #[tokio::test]
    async fn receive_window_overflow_yields_stream_error_and_out_of_order_data_cleans_up() {
        let (session, mut ctrl_rx, _data_rx) = test_session_with_ctrl();

        // 1. Out-of-order Data arriving before RespHead fails fast and cleans up stream slot.
        let sess1 = session.clone();
        let req_fut = tokio::spawn(async move {
            sess1
                .send_request("GET", "/healthz", vec![], Bytes::new(), None)
                .await
        });
        let sid_ooo = match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::OpenStream { stream_id, .. }) => stream_id,
            _ => panic!("expected OpenStream"),
        };
        assert!(session.has_stream(sid_ooo));
        session.handle_inbound_frame(TunnelFrame::Data {
            stream_id: sid_ooo,
            end_stream: true,
            payload: b"early".to_vec(),
        });
        let err = req_fut.await.unwrap().err().expect("expected error");
        assert!(err.contains("before RespHead"));
        assert!(!session.has_stream(sid_ooo));
        match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::ResetStream { stream_id, .. }) => {
                assert_eq!(stream_id, sid_ooo);
            }
            _ => panic!("expected ResetStream for out-of-order Data"),
        }

        // 2. Receive-window overflow must yield Err on TunnelResponseStream rather than silent EOF.
        let sess2 = session.clone();
        let req_fut2 = tokio::spawn(async move {
            sess2
                .send_request("GET", "/stream", vec![], Bytes::new(), None)
                .await
        });
        let sid_ovf = match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::OpenStream { stream_id, .. }) => stream_id,
            _ => panic!("expected OpenStream 2"),
        };
        session.handle_inbound_frame(TunnelFrame::RespHead {
            stream_id: sid_ovf,
            status: 200,
            headers: vec![],
            end_stream: false,
        });
        let mut resp_stream = req_fut2.await.unwrap().unwrap().body.unwrap();
        let max_buf = (TUNNEL_INITIAL_STREAM_WINDOW as usize) * 2;
        session.handle_inbound_frame(TunnelFrame::Data {
            stream_id: sid_ovf,
            end_stream: false,
            payload: vec![b'a'; max_buf + 1],
        });
        let item_err = resp_stream
            .next()
            .await
            .expect("expected error item")
            .unwrap_err();
        assert!(item_err.to_string().contains("overflow"));
        assert!(!session.has_stream(sid_ovf));
    }

    #[tokio::test]
    async fn cancelling_send_request_future_cleans_up_stream_and_emits_reset() {
        let (session, mut ctrl_rx, _data_rx) = test_session_with_ctrl();
        {
            let fut = session.send_request("GET", "/slow", vec![], Bytes::new(), None);
            tokio::pin!(fut);
            assert!(futures_util::poll!(&mut fut).is_pending());
            let sid = match ctrl_rx.recv().await.unwrap() {
                CtrlOutMsg::Frame(TunnelFrame::OpenStream { stream_id, .. }) => stream_id,
                _ => panic!("expected OpenStream"),
            };
            assert!(session.has_stream(sid));
        }
        // PendingStreamGuard::drop synchronously removed the stream and sent ResetStream.
        assert!(!session.has_stream(1));
        match ctrl_rx.recv().await.unwrap() {
            CtrlOutMsg::Frame(TunnelFrame::ResetStream { stream_id, reason }) => {
                assert_eq!(stream_id, 1);
                assert!(reason.contains("cancelled"));
            }
            _ => panic!("expected ResetStream on cancelled future"),
        }
    }

    #[tokio::test]
    async fn hello_whitespace_mismatch_rejected_and_disconnect_node_closes_active_tunnel() {
        let hub = AgentTunnelHub::new();
        let hub_srv = hub.clone();
        let app = Router::new().route(
            "/tunnel/{node_id}",
            get(
                move |ws: axum::extract::ws::WebSocketUpgrade,
                      axum::extract::Path(node_id): axum::extract::Path<String>| {
                    let hub = hub_srv.clone();
                    async move {
                        let hub_ws = hub.clone();
                        ws.on_upgrade(move |sock| hub_ws.accept_websocket(sock, node_id, None))
                    }
                },
            ),
        );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });

        let bad_url = format!("ws://{addr}/tunnel/node-a");
        let (mut bad_ws, _) = connect_async(&bad_url).await.unwrap();
        let bad_hello = encode_tunnel_frame(&TunnelFrame::Hello {
            node_id: "node-b".into(),
            protocol_version: TUNNEL_PROTOCOL_VERSION,
            agent_version: "0.2.0-rc.65".into(),
            control_base_url: None,
            max_concurrent_streams: 8,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        })
        .unwrap();
        bad_ws.send(WsMsg::Binary(bad_hello.into())).await.unwrap();
        let ack_msg = bad_ws.next().await.unwrap().unwrap();
        let WsMsg::Binary(ack_bytes) = ack_msg else {
            panic!("expected HelloAck");
        };
        match decode_tunnel_frame(&ack_bytes).unwrap() {
            TunnelFrame::HelloAck { accepted, .. } => assert!(!accepted),
            other => panic!("unexpected frame {other:?}"),
        }

        // Connect valid session with whitespace in node_id path/hello and then disconnect_node().
        let ok_url = format!("ws://{addr}/tunnel/%20node-del%20");
        let (mut ok_ws, _) = connect_async(&ok_url).await.unwrap();
        let ok_hello = encode_tunnel_frame(&TunnelFrame::Hello {
            node_id: "node-del".into(),
            protocol_version: TUNNEL_PROTOCOL_VERSION,
            agent_version: "0.2.0-rc.65".into(),
            control_base_url: None,
            max_concurrent_streams: 8,
            initial_window_bytes: TUNNEL_INITIAL_STREAM_WINDOW,
        })
        .unwrap();
        ok_ws.send(WsMsg::Binary(ok_hello.into())).await.unwrap();
        let ok_ack = ok_ws.next().await.unwrap().unwrap();
        let WsMsg::Binary(ok_ack_bytes) = ok_ack else {
            panic!("expected HelloAck");
        };
        assert!(matches!(
            decode_tunnel_frame(&ok_ack_bytes).unwrap(),
            TunnelFrame::HelloAck { accepted: true, .. }
        ));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(hub.is_connected("node-del").await);

        hub.disconnect_node("node-del").await;
        assert!(!hub.is_connected("node-del").await);
        srv.abort();
    }
}
