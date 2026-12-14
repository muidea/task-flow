use axum::{
    Router,
    body::{Body, Bytes},
    http::{HeaderName, HeaderValue, Method, Request},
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
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use taskflow_proto::{
    TUNNEL_DATA_CHUNK_SIZE, TUNNEL_INITIAL_STREAM_WINDOW, TUNNEL_MAX_CONCURRENT_STREAMS,
    TUNNEL_PROTOCOL_VERSION, TunnelFrame, decode_tunnel_frame, encode_tunnel_frame,
    filter_tunnel_headers, normalize_tunnel_control_base_url,
};
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_tungstenite::{
    connect_async_tls_with_config,
    tungstenite::{Message as WsMsg, client::IntoClientRequest},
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
    if clean_node.is_empty() {
        return Err("node_id cannot be empty for reverse tunnel".into());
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

pub async fn run_tunnel_client_loop(
    cfg: AgentTunnelClientConfig,
    router: Router,
    cancel: CancellationToken,
) {
    let mut backoff_secs: u64 = 1;
    let mut attempt: u64 = 0;
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let connected_at = Instant::now();
        match run_single_tunnel_session(&cfg, &router, &cancel).await {
            Ok(()) => {
                if cancel.is_cancelled() {
                    break;
                }
                tracing::info!(
                    node_id = %cfg.node_id,
                    control_url = %cfg.control_url,
                    "agent reverse tunnel disconnected cleanly; reconnecting"
                );
            }
            Err(err) => {
                if cancel.is_cancelled() {
                    break;
                }
                tracing::warn!(
                    node_id = %cfg.node_id,
                    control_url = %cfg.control_url,
                    error = %err,
                    retry_in_secs = backoff_secs,
                    "agent reverse tunnel session error; scheduling reconnect"
                );
            }
        }
        if connected_at.elapsed() >= Duration::from_secs(10) {
            backoff_secs = 1;
        } else {
            backoff_secs = (backoff_secs * 2).min(30);
        }
        attempt = attempt.wrapping_add(1);
        let jitter_ms = (attempt.wrapping_mul(137)) % 300;
        let wait_dur = Duration::from_secs(backoff_secs) + Duration::from_millis(jitter_ms);
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(wait_dur) => {}
        }
    }
}

async fn run_single_tunnel_session(
    cfg: &AgentTunnelClientConfig,
    router: &Router,
    cancel: &CancellationToken,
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

    let connector = build_tls_connector();
    let (ws_stream, _) = tokio::select! {
        _ = cancel.cancelled() => return Ok(()),
        res = connect_async_tls_with_config(ws_req, None, false, Some(connector)) => {
            res.map_err(|e| format!("connect tunnel {ws_url} failed: {e}"))?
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

    let peer_initial_window = read_hello_ack(&mut ws_rx, &mut ws_tx, cancel).await?;
    tracing::info!(
        node_id = %cfg.node_id,
        control_url = %cfg.control_url,
        "agent outbound reverse tunnel connected"
    );

    let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel::<CtrlOutMsg>();
    let (data_tx, data_rx) = mpsc::channel::<TunnelFrame>(TUNNEL_DATA_QUEUE_CAP);

    let writer_task = tokio::spawn(async move {
        let mut data_rx = data_rx;
        loop {
            tokio::select! {
                biased;
                msg_opt = ctrl_rx.recv() => {
                    let Some(msg) = msg_opt else { break; };
                    match msg {
                        CtrlOutMsg::Frame(frame) => {
                            if let Ok(bytes) = encode_tunnel_frame(&frame)
                                && ws_tx.send(WsMsg::Binary(bytes.into())).await.is_err()
                            {
                                break;
                            }
                        }
                        CtrlOutMsg::Ping(bytes) => {
                            if ws_tx.send(WsMsg::Ping(bytes)).await.is_err() {
                                break;
                            }
                        }
                        CtrlOutMsg::Pong(bytes) => {
                            if ws_tx.send(WsMsg::Pong(bytes)).await.is_err() {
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
                    if let Ok(bytes) = encode_tunnel_frame(&frame)
                        && ws_tx.send(WsMsg::Binary(bytes.into())).await.is_err()
                    {
                        break;
                    }
                }
            }
        }
    });

    let streams: Arc<Mutex<HashMap<u32, InboundStreamEntry>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let mut last_seen = Instant::now();
    let mut ping_interval = tokio::time::interval(TUNNEL_PING_INTERVAL);
    ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ping_interval.tick().await;

    let session_res: Result<(), String> = loop {
        tokio::select! {
            _ = cancel.cancelled() => {
                break Ok(());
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
    let _ = writer_task.await;
    session_res
}

async fn read_hello_ack<S, K>(
    ws_rx: &mut SplitStream<S>,
    ws_tx: &mut SplitSink<K, WsMsg>,
    cancel: &CancellationToken,
) -> Result<usize, String>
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
                    ..
                } => {
                    if !accepted {
                        return Err(format!(
                            "control rejected tunnel Hello: {}",
                            error.unwrap_or_else(|| "unknown error".into())
                        ));
                    }
                    return Ok((initial_window_bytes as usize).clamp(64 * 1024, 4 * 1024 * 1024));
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
                entry
                    .send_window
                    .fetch_add(credit as usize, Ordering::AcqRel);
                entry.window_notify.notify_waiters();
            }
        }
        TunnelFrame::ResetStream { stream_id, .. } => {
            abort_and_remove_stream(streams, stream_id).await;
        }
        TunnelFrame::Hello { .. }
        | TunnelFrame::HelloAck { .. }
        | TunnelFrame::RespHead { .. } => {}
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
    }
}
