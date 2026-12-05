use std::sync::Arc;
use taskflow_proto::{IpcInboundMessage, IpcOutboundMessage, TaskFlowError, TaskFlowResult};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{Mutex, mpsc},
};
use uuid::Uuid;

pub struct IpcSidecarServer {
    pub addr: String,
    pub token: String,
    writers: Arc<Mutex<Vec<mpsc::UnboundedSender<String>>>>,
    accept_task: tokio::task::JoinHandle<()>,
}

impl Drop for IpcSidecarServer {
    fn drop(&mut self) {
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

        let accept_token = token.clone();
        let accept_writers = writers.clone();
        let accept_task = tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let tok = accept_token.clone();
                let wr = accept_writers.clone();
                let tx = inbound_tx.clone();
                tokio::spawn(handle_ipc_client(stream, tok, wr, tx));
            }
        });

        Ok((
            Self {
                addr,
                token,
                writers,
                accept_task,
            },
            inbound_rx,
        ))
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
