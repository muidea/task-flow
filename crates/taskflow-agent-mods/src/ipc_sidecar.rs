use std::sync::Arc;
use taskflow_proto::{IpcInboundMessage, IpcOutboundMessage, TaskFlowError, TaskFlowResult};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{Mutex, mpsc, watch},
};
use uuid::Uuid;

pub struct IpcSidecarServer {
    pub addr: String,
    pub token: String,
    writers: Arc<Mutex<Vec<mpsc::UnboundedSender<String>>>>,
    stop_accept_tx: watch::Sender<bool>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl Drop for IpcSidecarServer {
    fn drop(&mut self) {
        let _ = self.stop_accept_tx.send(true);
        self.accept_task.abort();
    }
}

impl IpcSidecarServer {
    pub async fn bind() -> TaskFlowResult<(Self, mpsc::UnboundedReceiver<IpcInboundMessage>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|e| {
            TaskFlowError::Internal(format!("bind loopback ipc sidecar failed: {e}"))
        })?;
        let addr = listener
            .local_addr()
            .map_err(|e| TaskFlowError::Internal(e.to_string()))?
            .to_string();
        let token = format!("ipc_{}", Uuid::new_v4().simple());
        let writers: Arc<Mutex<Vec<mpsc::UnboundedSender<String>>>> =
            Arc::new(Mutex::new(Vec::new()));
        let (inbound_tx, inbound_rx) = mpsc::unbounded_channel();
        let (stop_accept_tx, mut stop_accept_rx) = watch::channel(false);

        let accept_token = token.clone();
        let accept_writers = writers.clone();
        let accept_task = tokio::spawn(async move {
            let mut accepted_any = false;
            loop {
                if *stop_accept_rx.borrow() {
                    break;
                }
                tokio::select! {
                    changed = stop_accept_rx.changed() => {
                        if changed.is_err() || *stop_accept_rx.borrow() {
                            break;
                        }
                    }
                    accepted = listener.accept() => {
                        match accepted {
                            Ok((stream, _)) => {
                                accepted_any = true;
                                let tok = accept_token.clone();
                                let wr = accept_writers.clone();
                                let tx = inbound_tx.clone();
                                tokio::spawn(handle_ipc_client(stream, tok, wr, tx));
                            }
                            Err(_) => break,
                        }
                    }
                }
            }
            // Brief bounded grace window so a short-lived client that connected and exited
            // before epoll/loopback softirq surfaced the accept event is still accepted and drained.
            let mut grace = if accepted_any {
                std::time::Duration::from_millis(5)
            } else {
                std::time::Duration::from_millis(50)
            };
            while let Ok(Ok((stream, _))) = tokio::time::timeout(grace, listener.accept()).await {
                let tok = accept_token.clone();
                let wr = accept_writers.clone();
                let tx = inbound_tx.clone();
                tokio::spawn(handle_ipc_client(stream, tok, wr, tx));
                grace = std::time::Duration::from_millis(5);
            }
        });

        Ok((
            Self {
                addr,
                token,
                writers,
                stop_accept_tx,
                accept_task,
            },
            inbound_rx,
        ))
    }

    /// Stops accepting new connections and drains any already-queued connections so `inbound_rx`
    /// closes once active client streams reach EOF.
    pub fn stop_accepting(&self) {
        let _ = self.stop_accept_tx.send(true);
    }

    pub async fn send(&self, msg: &IpcOutboundMessage) -> TaskFlowResult<()> {
        let line = serde_json::to_string(msg)
            .map_err(|e| TaskFlowError::Internal(format!("serialize ipc outbound: {e}")))?;
        let mut guard = self.writers.lock().await;
        guard.retain(|tx| tx.send(line.clone()).is_ok());
        Ok(())
    }
}

async fn handle_ipc_client(
    stream: TcpStream,
    expected_token: String,
    writers: Arc<Mutex<Vec<mpsc::UnboundedSender<String>>>>,
    inbound_tx: mpsc::UnboundedSender<IpcInboundMessage>,
) {
    let (read_half, mut write_half) = stream.into_split();
    let mut lines = BufReader::new(read_half).lines();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<String>();

    let write_task = tokio::spawn(async move {
        while let Some(line) = out_rx.recv().await {
            if write_half.write_all(line.as_bytes()).await.is_err() {
                break;
            }
            if write_half.write_all(b"\n").await.is_err() {
                break;
            }
            let _ = write_half.flush().await;
        }
    });

    let mut authenticated = false;
    while let Ok(Some(line)) = lines.next_line().await {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(msg) = serde_json::from_str::<IpcInboundMessage>(trimmed) else {
            continue;
        };
        if !authenticated {
            if let IpcInboundMessage::Auth { ref token } = msg {
                if token == &expected_token {
                    authenticated = true;
                    writers.lock().await.push(out_tx.clone());
                    continue;
                }
            }
            tracing::warn!("rejected unauthenticated loopback IPC frame");
            break;
        }
        if matches!(msg, IpcInboundMessage::Auth { .. }) {
            continue;
        }
        let _ = inbound_tx.send(msg);
    }

    write_task.abort();
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn stop_accepting_drains_buffered_outcome_patch_before_channel_close() {
        let (srv, mut rx) = IpcSidecarServer::bind().await.unwrap();
        let mut client = TcpStream::connect(&srv.addr).await.unwrap();
        let payload = format!(
            "{}\n{}\n{}\n",
            serde_json::to_string(&IpcInboundMessage::Auth {
                token: srv.token.clone(),
            })
            .unwrap(),
            serde_json::to_string(&IpcInboundMessage::OutcomePatch {
                shared_facts: json!({"k": "v"}),
                outcome: json!({"code": 200}),
            })
            .unwrap(),
            serde_json::to_string(&IpcInboundMessage::Progress {
                pct: 100,
                stage: Some("DONE".into()),
                cursor: json!({"step": 2}),
            })
            .unwrap(),
        );
        client.write_all(payload.as_bytes()).await.unwrap();
        client.flush().await.unwrap();
        drop(client);

        srv.stop_accepting();

        let mut received = Vec::new();
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(msg) = rx.recv().await {
                received.push(msg);
            }
        })
        .await
        .expect("inbound channel should close after EOF");

        assert!(
            received
                .iter()
                .any(|m| matches!(m, IpcInboundMessage::OutcomePatch { outcome, .. } if outcome["code"] == 200)),
            "expected OutcomePatch before channel close, got {received:?}"
        );
        assert!(
            received
                .iter()
                .any(|m| matches!(m, IpcInboundMessage::Progress { pct: 100, .. })),
            "expected Progress before channel close, got {received:?}"
        );
    }
}
