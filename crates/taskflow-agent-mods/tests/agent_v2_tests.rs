use std::fs;
use taskflow_agent_mods::{
    git_workspace::{
        GitWorkspaceConfig, GitWorkspaceService, WorkspaceSanitizer, compute_context_digest,
    },
    session_supervisor::OutputRingBuffer,
};
use taskflow_proto::{
    ConsoleStreamEvent, OutputStreamChannel, WorkspaceFileSource, WorkspaceFileZone,
    WorkspaceRetentionPolicy,
};

#[test]
fn sanitizer_purges_ephemeral_and_symlinks_and_computes_deterministic_digest() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::create_dir_all(dir.join(".taskflow/outcomes")).unwrap();
    fs::create_dir_all(dir.join("deliverables")).unwrap();
    fs::create_dir_all(dir.join("tmp_drafts")).unwrap();

    fs::write(dir.join(".gitignore"), ".taskflow/runtime_state.json\n").unwrap();
    fs::write(dir.join(".taskflow/context.json"), r#"{"epoch":1}"#).unwrap();
    fs::write(dir.join(".taskflow/runtime_state.json"), r#"{"pid":123}"#).unwrap();
    fs::write(dir.join("deliverables/report.json"), r#"{"ok":true}"#).unwrap();
    fs::write(dir.join("deliverables/report.draft.json"), "draft").unwrap();
    fs::write(dir.join("tmp_drafts/scratch.log"), "ephemeral notes").unwrap();

    // Symlink must be purged regardless of allow_globs!
    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc/passwd", dir.join("deliverables/leak.json")).unwrap();

    let policy = WorkspaceRetentionPolicy::GoalDeclaredFiles {
        allow_globs: vec!["deliverables/*.json".into()],
        deny_globs: vec!["**/*.draft.*".into()],
        max_file_size_bytes: Some(1024 * 1024),
        total_max_bytes: Some(10 * 1024 * 1024),
        max_file_count: Some(10),
    };

    let stats = WorkspaceSanitizer::enforce(dir, &policy).unwrap();
    assert!(dir.join("deliverables/report.json").exists());
    assert!(!dir.join("deliverables/report.draft.json").exists());
    assert!(!dir.join("tmp_drafts/scratch.log").exists());
    assert!(!dir.join("tmp_drafts").exists());
    assert!(dir.join(".taskflow/context.json").exists());
    assert!(dir.join(".taskflow/runtime_state.json").exists());

    #[cfg(unix)]
    {
        assert!(!dir.join("deliverables/leak.json").exists());
        assert_eq!(stats.purged_ephemeral_count, 3);
    }
    #[cfg(not(unix))]
    assert_eq!(stats.purged_ephemeral_count, 2);

    assert_eq!(stats.retained_files_hashes.len(), 1);
    assert!(
        stats
            .retained_files_hashes
            .contains_key("deliverables/report.json")
    );

    let d1 = compute_context_digest(dir).unwrap();
    // Modifying gitignored runtime_state.json must NOT alter context_digest_sha256!
    fs::write(dir.join(".taskflow/runtime_state.json"), r#"{"pid":999}"#).unwrap();
    let d2 = compute_context_digest(dir).unwrap();
    assert_eq!(d1, d2);
    assert_eq!(d1.len(), 64);
}

#[test]
fn output_ring_buffer_handles_split_utf8_and_truncation_notice() {
    let mut ring = OutputRingBuffer::new("WS-1", 4096);
    let full = "你好TaskFlow 🚀";
    let bytes = full.as_bytes();
    // Split mid-character across two writes!
    assert!(
        ring.push_raw_bytes(OutputStreamChannel::Stdout, "T1", "I1", &bytes[..2])
            .is_none()
    );
    let c1 = ring
        .push_raw_bytes(OutputStreamChannel::Stdout, "T1", "I1", &bytes[2..])
        .unwrap();
    assert_eq!(c1.text, full);
    assert_eq!(c1.seq, 1);

    // Fill past 4096 bytes to verify wrap & truncation warning.
    let big = vec![b'x'; 1200];
    for _ in 0..8 {
        ring.push_raw_bytes(OutputStreamChannel::Stdout, "T1", "I1", &big);
    }

    let sub = ring.subscribe_with_backfill(1);
    assert!(matches!(
        sub.truncation_notice,
        Some(ConsoleStreamEvent::SystemEvent { .. })
    ));
    assert!(!sub.backfill.is_empty());
}

#[tokio::test]
async fn gc_workspace_skips_when_local_epoch_is_newer() {
    let tmp = tempfile::tempdir().unwrap();
    let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
        workspace_root: tmp.path().to_string_lossy().to_string(),
        scratch_root: None,
        data_roots: Vec::new(),
        git_user_name: "TF".into(),
        git_user_email: "tf@local".into(),
    });
    let active = svc.active_dir("WS-BOUNCE");
    GitWorkspaceService::ensure_workspace_layout(&active)
        .await
        .unwrap();
    GitWorkspaceService::write_local_epoch_marker(&active, 3)
        .await
        .unwrap();

    // Old epoch-1 GC arrives after A->B->A bounce-back to epoch 3 -> must NOT delete!
    let res_old = svc.gc_workspace("WS-BOUNCE", None, 1).await.unwrap();
    assert!(res_old.skipped_newer_epoch);
    assert!(!res_old.scheduled);
    assert!(active.exists());

    // Matching epoch-3 GC cleanly deletes directory.
    let res_match = svc.gc_workspace("WS-BOUNCE", None, 3).await.unwrap();
    assert!(!res_match.skipped_newer_epoch);
    assert!(res_match.scheduled);
    assert!(!active.exists());
}

#[tokio::test]
async fn ipc_sidecar_drop_closes_listener_and_aborts_accept_loop() {
    let (srv, _rx) = taskflow_agent_mods::ipc_sidecar::IpcSidecarServer::bind()
        .await
        .unwrap();
    let addr = srv.addr.clone();
    // Initial loopback connection succeeds while server is alive.
    let conn = tokio::net::TcpStream::connect(&addr).await.unwrap();
    drop(conn);

    // Dropping the sidecar aborts its accept loop and closes the bound TcpListener.
    drop(srv);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(
        tokio::net::TcpStream::connect(&addr).await.is_err(),
        "expected TCP connection to dropped IPC sidecar at {addr} to fail"
    );
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pty_driver_echo_suppression_window_expires_without_starving_output() {
    use std::collections::BTreeMap;
    use std::time::{Duration, Instant};
    use taskflow_agent_mods::pty_driver::{
        ProcessHandle, RawProcessOutput, SpawnProcessSpec, build_tokio_shell_command,
    };
    use taskflow_proto::ExecutionDriverMode;

    let tmp = tempfile::tempdir().unwrap();

    // Verify exported cross-platform shell command helper works directly.
    let out = build_tokio_shell_command("echo SHELL_OK", tmp.path(), &BTreeMap::new())
        .output()
        .await
        .unwrap();
    assert!(out.status.success());
    assert!(String::from_utf8_lossy(&out.stdout).contains("SHELL_OK"));

    let (handle, mut rx) = ProcessHandle::spawn(SpawnProcessSpec {
        command_line: "sleep 0.25; echo WINDOW_EXPIRED_OK".into(),
        cwd: tmp.path().to_path_buf(),
        env: BTreeMap::new(),
        driver_mode: ExecutionDriverMode::PtyConsole,
        cols: 80,
        rows: 24,
    })
    .await
    .unwrap();

    // Simulate an active echo suppression deadline that never sees a trailing newline.
    *handle.suppress_echo_until.lock().unwrap() = Some(Instant::now() + Duration::from_millis(60));

    let collected = tokio::time::timeout(Duration::from_secs(5), async {
        let mut buf = String::new();
        while let Some(ev) = rx.recv().await {
            match ev {
                RawProcessOutput::Chunk(_, bytes) => {
                    buf.push_str(&String::from_utf8_lossy(&bytes));
                }
                RawProcessOutput::Exited(_) => break,
                RawProcessOutput::SystemNote(_) => {}
            }
        }
        buf
    })
    .await
    .expect("timed out waiting for PTY output");

    assert!(
        collected.contains("WINDOW_EXPIRED_OK"),
        "expected PTY stdout after echo window expiry, got: {collected:?}"
    );
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pty_driver_windows_batch_command_completes_and_exits_cleanly() {
    use std::collections::BTreeMap;
    use std::time::Duration;
    use taskflow_agent_mods::pty_driver::{ProcessHandle, RawProcessOutput, SpawnProcessSpec};
    use taskflow_proto::ExecutionDriverMode;

    let tmp = tempfile::tempdir().unwrap();
    let (handle, mut rx) = ProcessHandle::spawn(SpawnProcessSpec {
        command_line: r"mkdir artifacts 2>nul & echo win_smoke_ok>artifacts\win.txt & exit /b 0"
            .into(),
        cwd: tmp.path().to_path_buf(),
        env: BTreeMap::new(),
        driver_mode: ExecutionDriverMode::PtyConsole,
        cols: 120,
        rows: 36,
    })
    .await
    .unwrap();

    assert!(handle.used_pty, "expected Windows ConPTY backend");

    let exit_code = tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(ev) = rx.recv().await {
            if let RawProcessOutput::Exited(code) = ev {
                return code;
            }
        }
        None
    })
    .await
    .expect("timed out waiting for Windows ConPTY process exit");

    assert_eq!(exit_code, Some(0));
    let out_file = std::fs::read_to_string(tmp.path().join("artifacts/win.txt")).unwrap();
    assert!(
        out_file.contains("win_smoke_ok"),
        "unexpected artifacts/win.txt content: {out_file:?}"
    );
}

#[test]
fn sanitizer_preserves_local_tmp_and_default_artifacts_under_context_only() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::create_dir_all(dir.join(".taskflow/outcomes")).unwrap();
    fs::create_dir_all(dir.join("tmp/sub")).unwrap();
    fs::create_dir_all(dir.join("artifacts")).unwrap();

    fs::write(
        dir.join(".gitignore"),
        ".taskflow/runtime_state.json\n.taskflow/runtime_epoch\ntmp/\n",
    )
    .unwrap();
    fs::write(dir.join(".taskflow/context.json"), r#"{"epoch":1}"#).unwrap();
    fs::write(dir.join("tmp/work.cache"), b"local-tmp-v1").unwrap();
    fs::write(dir.join("tmp/sub/state.bin"), b"sub-bin").unwrap();
    fs::write(dir.join("artifacts/result.txt"), b"deliverable-v1").unwrap();
    fs::write(dir.join("junk.tmp"), b"should-purge").unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc/hosts", dir.join("tmp/bad_link")).unwrap();

    let stats = WorkspaceSanitizer::enforce(dir, &WorkspaceRetentionPolicy::ContextOnly).unwrap();

    // Agent-local tmp/ regular files survive without being hashed; stray root files are purged.
    assert!(dir.join("tmp/work.cache").exists());
    assert!(dir.join("tmp/sub/state.bin").exists());
    assert!(!dir.join("junk.tmp").exists());
    #[cfg(unix)]
    assert!(!dir.join("tmp/bad_link").exists());

    assert!(!stats.retained_files_hashes.contains_key("tmp/work.cache"));
    assert!(
        !stats
            .retained_files_hashes
            .contains_key("tmp/sub/state.bin")
    );
    assert_eq!(stats.retained_files_hashes.len(), 1);
    assert!(
        stats
            .retained_files_hashes
            .contains_key("artifacts/result.txt")
    );

    // Updating tmp/ must NOT change compute_context_digest, whereas updating artifacts/ DOES!
    let d1 = compute_context_digest(dir).unwrap();
    fs::write(dir.join("tmp/work.cache"), b"local-tmp-v2-changed").unwrap();
    let d2 = compute_context_digest(dir).unwrap();
    assert_eq!(d1, d2);

    fs::write(dir.join("artifacts/result.txt"), b"deliverable-v2").unwrap();
    let d3 = compute_context_digest(dir).unwrap();
    assert_ne!(d1, d3);
}

#[test]
fn live_workspace_file_browser_tree_preview_tail_and_symlink_guard() {
    let tmp = tempfile::tempdir().unwrap();
    let ws_root = tmp.path();
    let outside_secret = ws_root.join("outside-secret.txt");
    fs::write(&outside_secret, b"TOP_SECRET_OUTSIDE").unwrap();

    let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
        workspace_root: ws_root.to_string_lossy().to_string(),
        scratch_root: None,
        data_roots: Vec::new(),
        git_user_name: "Test".to_string(),
        git_user_email: "test@localhost".to_string(),
    });
    let ws_id = "WS-FE-UNIT";
    let work_dir = "team-a/proj-1";
    let ws_dir = svc.workspace_dir(ws_id, Some(work_dir));
    fs::create_dir_all(ws_dir.join(".git/objects")).unwrap();
    fs::create_dir_all(ws_dir.join(".taskflow/outcomes")).unwrap();
    fs::create_dir_all(ws_dir.join("artifacts")).unwrap();
    fs::create_dir_all(ws_dir.join("tmp")).unwrap();

    fs::write(ws_dir.join(".git/HEAD"), b"ref: refs/heads/main\n").unwrap();
    fs::write(ws_dir.join(".gitignore"), b"tmp/\n").unwrap();
    fs::write(ws_dir.join(".taskflow/context.json"), br#"{"epoch":1}"#).unwrap();
    fs::write(
        ws_dir.join("artifacts/report.md"),
        "# Report\nline1\n".as_bytes(),
    )
    .unwrap();

    let big_body = format!("HEAD-START\n{}\nTAIL-END-MARKER\n", "A".repeat(4000));
    fs::write(ws_dir.join("tmp/big.log"), big_body.as_bytes()).unwrap();
    let bin_bytes: Vec<u8> = vec![0x00, 0x01, 0xfe, 0xff, 0x10, 0x20];
    fs::write(ws_dir.join("artifacts/data.bin"), &bin_bytes).unwrap();

    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_secret, ws_dir.join("artifacts/leak.txt")).unwrap();

    // 1) Hidden off: `.git` and `.taskflow` and `.gitignore` excluded; `leak.txt` symlink skipped.
    let (_root, visible, truncated) = svc
        .list_workspace_files_live(ws_id, Some(work_dir), false)
        .unwrap();
    assert!(!truncated);
    let paths: Vec<&str> = visible.iter().map(|e| e.path.as_str()).collect();
    assert!(paths.contains(&"artifacts/report.md"), "{paths:?}");
    assert!(paths.contains(&"tmp/big.log"), "{paths:?}");
    assert!(!paths.iter().any(|p| p.starts_with(".git")), "{paths:?}");
    assert!(
        !paths.iter().any(|p| p.starts_with(".taskflow")),
        "{paths:?}"
    );
    assert!(!paths.contains(&".gitignore"), "{paths:?}");
    assert!(!paths.contains(&"artifacts/leak.txt"), "{paths:?}");

    // 2) Hidden on: `.taskflow/context.json` & `.gitignore` included, `.git` STILL excluded!
    let (_root2, with_hidden, _) = svc
        .list_workspace_files_live(ws_id, Some(work_dir), true)
        .unwrap();
    let hidden_paths: Vec<&str> = with_hidden.iter().map(|e| e.path.as_str()).collect();
    assert!(hidden_paths.contains(&".taskflow/context.json"));
    assert!(hidden_paths.contains(&".gitignore"));
    assert!(
        !hidden_paths
            .iter()
            .any(|p| p.starts_with(".git/") || *p == ".git")
    );

    // 3) Head & Tail bounded preview (max_bytes clamped min 1024).
    let head = svc
        .read_workspace_file_preview_live(
            ws_id,
            Some(work_dir),
            "tmp/big.log",
            Some("head"),
            Some(1024),
        )
        .unwrap();
    assert_eq!(head.source, WorkspaceFileSource::AgentLive);
    assert_eq!(head.zone, WorkspaceFileZone::Tmp);
    assert!(head.truncated);
    assert_eq!(head.preview_bytes, 1024);
    assert!(head.content.as_deref().unwrap().starts_with("HEAD-START"));

    let tail = svc
        .read_workspace_file_preview_live(
            ws_id,
            Some(work_dir),
            "tmp/big.log",
            Some("tail"),
            Some(1024),
        )
        .unwrap();
    assert!(tail.truncated);
    assert_eq!(tail.mode, "tail");
    assert!(tail.content.as_deref().unwrap().contains("TAIL-END-MARKER"));

    // 4) Binary detection + SHA-256.
    let bin = svc
        .read_workspace_file_preview_live(ws_id, Some(work_dir), "artifacts/data.bin", None, None)
        .unwrap();
    assert!(bin.is_binary);
    assert!(bin.content.is_none());
    assert!(bin.sha256.as_deref().is_some_and(|h| h.len() == 64));

    // 5) Guard `.git`, traversal, and symlinks on direct file reads & downloads.
    assert!(
        svc.read_workspace_file_preview_live(ws_id, Some(work_dir), ".git/HEAD", None, None)
            .is_err()
    );
    assert!(
        svc.read_workspace_file_preview_live(
            ws_id,
            Some(work_dir),
            "../outside-secret.txt",
            None,
            None
        )
        .is_err()
    );
    #[cfg(unix)]
    assert!(
        svc.open_workspace_file_for_download_live(ws_id, Some(work_dir), "artifacts/leak.txt")
            .is_err()
    );
}

#[tokio::test]
async fn remove_runtime_state_file_cleans_primary_and_tmp_markers() {
    let dir = tempfile::TempDir::new().unwrap();
    let tf = dir.path().join(".taskflow");
    std::fs::create_dir_all(&tf).unwrap();
    let primary = tf.join("runtime_state.json");
    let tmp = tf.join("runtime_state.json.tmp");
    let keep = tf.join("context.json");
    std::fs::write(&primary, b"{}").unwrap();
    std::fs::write(&tmp, b"{}").unwrap();
    std::fs::write(&keep, b"{}").unwrap();

    taskflow_agent_mods::session_supervisor::remove_runtime_state_file(dir.path()).await;

    assert!(!primary.exists());
    assert!(!tmp.exists());
    assert!(keep.exists());
}

#[tokio::test]
async fn acp_driver_sandbox_permissions_streaming_and_sanitizer_session_retention() {
    use std::collections::{BTreeMap, HashSet};
    use std::sync::Arc;
    use std::time::Duration;
    use taskflow_agent_mods::acp_driver::{AcpProcessClient, ActiveTurnBridge};
    use taskflow_proto::{AcpPermissionMode, SessionUpdateKind};
    use tokio::sync::Mutex;

    let tmp = tempfile::tempdir().unwrap();
    let ws_dir = tmp.path().join("workspace");
    let outside_path = tmp.path().join("outside-secret.txt");
    fs::create_dir_all(ws_dir.join(".git")).unwrap();
    fs::write(ws_dir.join(".git/config"), "[core]\n").unwrap();
    fs::write(&outside_path, "SECRET_DO_NOT_READ").unwrap();

    let script_path = tmp.path().join("mock_acp_agent.py");
    let script_body = r#"import json, queue, sys, threading

inbox = queue.Queue()

def _stdin_reader():
    for line in iter(sys.stdin.readline, ""):
        inbox.put(line)
    inbox.put(None)

threading.Thread(target=_stdin_reader, daemon=True).start()

def send(obj):
    sys.stdout.write(json.dumps(obj) + "\n")
    sys.stdout.flush()

def read_msg():
    while True:
        line = inbox.get()
        if line is None:
            return None
        line = line.strip()
        if not line:
            continue
        return json.loads(line)

next_cid = 100
def rpc_client(method, params):
    global next_cid
    cid = next_cid
    next_cid += 1
    send({"jsonrpc": "2.0", "id": cid, "method": method, "params": params})
    while True:
        msg = read_msg()
        if msg is None:
            raise RuntimeError("EOF waiting client reply")
        if msg.get("id") == cid:
            return msg

cancelled = False

while True:
    req = read_msg()
    if req is None:
        break
    method = req.get("method")
    rid = req.get("id")
    params = req.get("params", {})

    if method == "initialize":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "protocolVersion": 1,
                "agentInfo": {"name": "mock-acp", "version": "0.1.0"},
                "agentCapabilities": {
                    "loadSession": True,
                    "sessionCapabilities": {"resume": {}},
                    "promptCapabilities": {"embeddedContext": True}
                }
            }
        })
    elif method == "session/new":
        send({
            "jsonrpc": "2.0",
            "id": rid,
            "result": {
                "sessionId": "acp-sess-1",
                "modes": {
                    "currentModeId": "default",
                    "availableModes": [{"id": "default"}, {"id": "accept-edits"}]
                }
            }
        })
    elif method == "session/set_mode":
        send({"jsonrpc": "2.0", "id": rid, "result": {"modeId": params.get("modeId")}})
    elif method == "session/cancel":
        cancelled = True
    elif method == "session/prompt":
        cancelled = False
        prompt_items = params.get("prompt", [])
        text = prompt_items[0].get("text", "") if prompt_items else ""

        if text == "write_and_escape":
            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "acp-sess-1", "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "thinking"}}}
            })
            w_res = rpc_client("fs/write_text_file", {"sessionId": "acp-sess-1", "path": "artifacts/hello.txt", "content": "hello_acp"})
            assert "result" in w_res, w_res
            r_res = rpc_client("fs/read_text_file", {"sessionId": "acp-sess-1", "path": "artifacts/hello.txt"})
            assert r_res["result"]["content"] == "hello_acp", r_res

            # Blocked traversal, .git access & .taskflow control metadata writes
            esc_res = rpc_client("fs/read_text_file", {"sessionId": "acp-sess-1", "path": "../outside-secret.txt"})
            assert "error" in esc_res, esc_res
            git_res = rpc_client("fs/write_text_file", {"sessionId": "acp-sess-1", "path": ".git/config", "content": "bad"})
            assert "error" in git_res, git_res
            tf_res = rpc_client("fs/write_text_file", {"sessionId": "acp-sess-1", "path": ".taskflow/runtime_state.json", "content": "bad"})
            assert "error" in tf_res, tf_res

            # In-workspace edit permission auto-approved under AUTO_IN_WORKSPACE
            p_in = rpc_client("session/request_permission", {
                "sessionId": "acp-sess-1",
                "toolCall": {"toolCallId": "tc-1", "title": "Write artifact", "kind": "edit", "locations": [{"path": "artifacts/hello.txt"}]},
                "options": [{"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"}, {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"}]
            })
            assert p_in["result"]["outcome"]["optionId"] == "allow_once", p_in

            # Out-of-workspace location forced rejected even under AUTO_IN_WORKSPACE
            p_out = rpc_client("session/request_permission", {
                "sessionId": "acp-sess-1",
                "toolCall": {"toolCallId": "tc-2", "title": "Escape write", "kind": "edit", "locations": [{"path": "../outside-secret.txt"}]},
                "options": [{"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"}, {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"}]
            })
            assert p_out["result"]["outcome"]["optionId"] == "reject_once", p_out

            send({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": "acp-sess-1", "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "done_write"}}}
            })
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "end_turn"}})
        elif text == "ask_write_perm":
            p_res = rpc_client("session/request_permission", {
                "sessionId": "acp-sess-1",
                "toolCall": {"toolCallId": "tc-3", "title": "Edit config", "kind": "edit", "locations": [{"path": "artifacts/edited.txt"}]},
                "options": [{"optionId": "allow_once", "name": "Allow once", "kind": "allow_once"}, {"optionId": "reject_once", "name": "Reject", "kind": "reject_once"}]
            })
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": p_res["result"]["outcome"].get("optionId", "cancelled")}})
        elif text == "direct_write_perm_check":
            w_rej = rpc_client("fs/write_text_file", {"sessionId": "acp-sess-1", "path": "artifacts/blocked_direct.txt", "content": "nope"})
            w_ok = rpc_client("fs/write_text_file", {"sessionId": "acp-sess-1", "path": "artifacts/allowed_direct.txt", "content": "yep"})
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": f"rej={'error' in w_rej}_ok={'result' in w_ok}"}})
        elif text == "slow_turn":
            for _ in range(30):
                try:
                    line2 = inbox.get(timeout=0.05)
                except queue.Empty:
                    continue
                if line2 is None:
                    break
                line2 = line2.strip()
                if line2:
                    m2 = json.loads(line2)
                    if m2.get("method") == "session/cancel":
                        cancelled = True
                        break
            send({"jsonrpc": "2.0", "id": rid, "result": {"stopReason": "cancelled" if cancelled else "end_turn"}})
"#;
    fs::write(&script_path, script_body).unwrap();

    #[cfg(windows)]
    let py_bin = "python";
    #[cfg(not(windows))]
    let py_bin = "python3";

    let client = AcpProcessClient::spawn(
        py_bin,
        &["-u".into(), script_path.to_string_lossy().to_string()],
        &ws_dir,
        &BTreeMap::new(),
    )
    .await
    .unwrap();

    let init = client.initialize().await.unwrap();
    assert_eq!(init.protocol_version, 1);
    assert!(init.load_session);
    assert!(init.resume_session);
    assert!(init.embedded_context);

    let (sid, modes) = client.session_new_with_modes().await.unwrap();
    assert_eq!(sid, "acp-sess-1");
    assert_eq!(
        modes,
        vec!["default".to_string(), "accept-edits".to_string()]
    );
    client.session_set_mode(&sid, "accept-edits").await.unwrap();

    // 1) AutoInWorkspace + fs sandbox + streaming updates
    let (event_tx, mut event_rx) = tokio::sync::mpsc::unbounded_channel();
    let (stderr_tx, _stderr_rx) = tokio::sync::mpsc::unbounded_channel();
    let (perm_tx, mut perm_rx) = tokio::sync::mpsc::unbounded_channel();
    let bridge = Arc::new(ActiveTurnBridge {
        permission_mode: AcpPermissionMode::AutoInWorkspace,
        allow_always_keys: Arc::new(Mutex::new(HashSet::new())),
        event_tx,
        stderr_tx,
        permission_tx: perm_tx,
    });
    client.set_turn_bridge(Some(bridge)).await;
    let stop_reason = client
        .session_prompt(&sid, "write_and_escape")
        .await
        .unwrap();
    assert_eq!(stop_reason, "end_turn");
    assert_eq!(
        fs::read_to_string(ws_dir.join("artifacts/hello.txt")).unwrap(),
        "hello_acp"
    );
    assert!(
        perm_rx.try_recv().is_err(),
        "AutoInWorkspace should not prompt"
    );

    let mut kinds = Vec::new();
    while let Ok(ev) = event_rx.try_recv() {
        kinds.push(ev.kind);
    }
    assert!(kinds.contains(&SessionUpdateKind::AgentThoughtChunk));
    assert!(kinds.contains(&SessionUpdateKind::AgentMessageChunk));

    // 2) ApproveWrites prompts over ActiveTurnBridge
    let (event_tx2, _event_rx2) = tokio::sync::mpsc::unbounded_channel();
    let (stderr_tx2, _stderr_rx2) = tokio::sync::mpsc::unbounded_channel();
    let (perm_tx2, mut perm_rx2) = tokio::sync::mpsc::unbounded_channel();
    client
        .set_turn_bridge(Some(Arc::new(ActiveTurnBridge {
            permission_mode: AcpPermissionMode::ApproveWrites,
            allow_always_keys: Arc::new(Mutex::new(HashSet::new())),
            event_tx: event_tx2,
            stderr_tx: stderr_tx2,
            permission_tx: perm_tx2,
        })))
        .await;
    let client = Arc::new(client);
    let c_clone = client.clone();
    let sid_clone = sid.clone();
    let prompt_fut =
        tokio::spawn(async move { c_clone.session_prompt(&sid_clone, "ask_write_perm").await });
    let (prompt_msg, _opts, reply_tx) =
        tokio::time::timeout(Duration::from_secs(5), perm_rx2.recv())
            .await
            .unwrap()
            .unwrap();
    assert!(prompt_msg.option_labels.contains(&"Allow once".to_string()));
    let _ = reply_tx.send(Some("Allow once".to_string()));
    assert_eq!(prompt_fut.await.unwrap().unwrap(), "allow_once");

    // 2b) Direct fs/write_text_file under ApproveWrites enforces permission bridge even without session/request_permission
    let c_direct = client.clone();
    let sid_direct = sid.clone();
    let direct_fut = tokio::spawn(async move {
        c_direct
            .session_prompt(&sid_direct, "direct_write_perm_check")
            .await
    });
    let (p_rej, _opts_r, r_tx) = tokio::time::timeout(Duration::from_secs(5), perm_rx2.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(p_rej.message.contains("artifacts/blocked_direct.txt"));
    let _ = r_tx.send(Some("Reject once".to_string()));

    let (p_allow, _opts_a, a_tx) = tokio::time::timeout(Duration::from_secs(5), perm_rx2.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(p_allow.message.contains("artifacts/allowed_direct.txt"));
    let _ = a_tx.send(Some("Allow once".to_string()));

    assert_eq!(direct_fut.await.unwrap().unwrap(), "rej=True_ok=True");
    assert!(!ws_dir.join("artifacts/blocked_direct.txt").exists());
    assert_eq!(
        fs::read_to_string(ws_dir.join("artifacts/allowed_direct.txt")).unwrap(),
        "yep"
    );

    // 3) session/cancel stops slow_turn cleanly
    let c_clone2 = client.clone();
    let sid_clone2 = sid.clone();
    let slow_fut =
        tokio::spawn(async move { c_clone2.session_prompt(&sid_clone2, "slow_turn").await });
    tokio::time::sleep(Duration::from_millis(80)).await;
    client.session_cancel(&sid).unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(5), slow_fut)
            .await
            .unwrap()
            .unwrap()
            .unwrap(),
        "cancelled"
    );
    client.terminate().await;

    // 4) WorkspaceSanitizer retains .taskflow/sessions/*.{json,jsonl} under ContextOnly
    fs::create_dir_all(ws_dir.join(".taskflow/sessions")).unwrap();
    fs::write(ws_dir.join(".taskflow/context.json"), r#"{"epoch":1}"#).unwrap();
    fs::write(
        ws_dir.join(".taskflow/sessions/main.meta.json"),
        r#"{"turn_count":2}"#,
    )
    .unwrap();
    fs::write(
        ws_dir.join(".taskflow/sessions/main.jsonl"),
        "{\"seq\":1}\n",
    )
    .unwrap();
    let stats =
        WorkspaceSanitizer::enforce(&ws_dir, &WorkspaceRetentionPolicy::ContextOnly).unwrap();
    assert!(ws_dir.join(".taskflow/sessions/main.meta.json").exists());
    assert!(ws_dir.join(".taskflow/sessions/main.jsonl").exists());
    assert!(
        stats
            .retained_files_hashes
            .contains_key("artifacts/hello.txt")
    );
    let digest_before = compute_context_digest(&ws_dir).unwrap();
    fs::write(
        ws_dir.join(".taskflow/sessions/main.jsonl"),
        "{\"seq\":1}\n{\"seq\":2}\n",
    )
    .unwrap();
    let digest_after = compute_context_digest(&ws_dir).unwrap();
    assert_ne!(digest_before, digest_after);
}

#[tokio::test]
async fn probe_local_agy_acp_if_installed() {
    use std::collections::BTreeMap;
    use taskflow_agent_mods::{acp_driver::probe_acp_server, acp_profiles::detect_executable_path};

    let Some(agy_path) = detect_executable_path("agy") else {
        // Optional binary on CI hosts without agy CLI installed.
        return;
    };
    let tmp = tempfile::tempdir().unwrap();
    let info = probe_acp_server(
        &agy_path.to_string_lossy(),
        &["acp".to_string()],
        tmp.path(),
        &BTreeMap::new(),
    )
    .await
    .expect("agy acp initialize handshake should succeed");
    assert!(info.protocol_version >= 1);
    assert!(info.load_session);
    assert!(info.resume_session);
}

#[test]
fn workspace_path_contained_sandbox_rules() {
    use taskflow_agent_mods::git_workspace::resolve_workspace_path_contained;

    let tmp = tempfile::tempdir().unwrap();
    let ws = tmp.path().join("ws");
    let outside = tmp.path().join("outside");
    fs::create_dir_all(&ws).unwrap();
    fs::create_dir_all(&outside).unwrap();

    // Non-existent nested file via absolute path inside ws must succeed.
    let new_abs = ws.join("nested").join("dir").join("new_file.txt");
    let (clean, resolved) =
        resolve_workspace_path_contained(&ws, &new_abs.to_string_lossy()).unwrap();
    assert_eq!(clean, "nested/dir/new_file.txt");
    assert!(
        resolved.ends_with(
            std::path::Path::new("nested")
                .join("dir")
                .join("new_file.txt")
        )
    );

    // Traversal and .git are blocked.
    assert!(resolve_workspace_path_contained(&ws, "../outside/secret.txt").is_err());
    assert!(resolve_workspace_path_contained(&ws, ".git/config").is_err());

    // Symlink escaping outside workspace is blocked.
    #[cfg(unix)]
    {
        let link = ws.join("escape_link");
        std::os::unix::fs::symlink(&outside, &link).unwrap();
        assert!(resolve_workspace_path_contained(&ws, "escape_link/new.txt").is_err());
        assert!(
            resolve_workspace_path_contained(&ws, &link.join("new.txt").to_string_lossy()).is_err()
        );
    }
}

#[tokio::test]
async fn activate_workspace_accepts_legacy_two_line_gitignore_without_digest_mismatch() {
    use std::collections::BTreeMap;
    use std::process::Command as StdCommand;
    use taskflow_proto::{
        ActivateWorkspaceRequest, MigrationMode, WorkspaceContextFile, WorkspaceRuntimeSpec,
    };

    let tmp = tempfile::tempdir().unwrap();
    let bare_repo = tmp.path().join("remote.git");
    let seed_repo = tmp.path().join("seed");
    let agent_root = tmp.path().join("agent_root");

    assert!(
        StdCommand::new("git")
            .args(["init", "--bare"])
            .arg(&bare_repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .args(["clone"])
            .arg(&bare_repo)
            .arg(&seed_repo)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["config", "user.name", "Test"])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["config", "user.email", "test@localhost"])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["checkout", "-b", "ws/WS-LEGACY-01/epoch-3"])
            .status()
            .unwrap()
            .success()
    );

    // Legacy 2-line .gitignore without `tmp/`.
    fs::write(
        seed_repo.join(".gitignore"),
        ".taskflow/runtime_state.json\n.taskflow/runtime_epoch\n",
    )
    .unwrap();
    fs::create_dir_all(seed_repo.join(".taskflow")).unwrap();
    let ctx = WorkspaceContextFile {
        schema_version: "2.0".into(),
        workspace_id: "WS-LEGACY-01".into(),
        epoch: 3,
        context_revision: 2,
        common_goal: "Verify legacy digest compatibility".into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        shared_facts: serde_json::json!({}),
        completed_task_refs: BTreeMap::new(),
        active_execution: None,
        retained_files_hashes: BTreeMap::new(),
        process_data_anchor: None,
        process_data_anchors: Vec::new(),
        updated_at: "2026-12-05T12:40:36Z".into(),
    };
    fs::write(
        seed_repo.join(".taskflow/context.json"),
        serde_json::to_vec_pretty(&ctx).unwrap(),
    )
    .unwrap();
    let expected_digest = compute_context_digest(&seed_repo).unwrap();

    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["add", "-A"])
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["commit", "-m", "legacy checkpoint"])
            .status()
            .unwrap()
            .success()
    );
    let head_sha = String::from_utf8(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    assert!(
        StdCommand::new("git")
            .current_dir(&seed_repo)
            .args(["push", "origin", "HEAD:refs/heads/ws/WS-LEGACY-01/epoch-3"])
            .status()
            .unwrap()
            .success()
    );

    let git_svc = GitWorkspaceService::new(&GitWorkspaceConfig {
        workspace_root: agent_root.to_string_lossy().to_string(),
        scratch_root: None,
        data_roots: Vec::new(),
        git_user_name: "Test".into(),
        git_user_email: "test@localhost".into(),
    });
    let req = ActivateWorkspaceRequest {
        workspace_id: "WS-LEGACY-01".into(),
        new_epoch: 3,
        instance_token: "tok-legacy".into(),
        checkout_sha: Some(head_sha.clone()),
        expected_context_revision: Some(2),
        expected_context_digest: Some(expected_digest.clone()),
        source_branch: Some("ws/WS-LEGACY-01/epoch-3".into()),
        mode: MigrationMode::LiveCheckpoint,
        runtime_spec: WorkspaceRuntimeSpec {
            name: "Legacy WS".into(),
            work_dir: Some("WS-LEGACY-01".into()),
            common_goal: "Verify legacy digest compatibility".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_repo_url: bare_repo.to_string_lossy().to_string(),
            git_base_ref: "main".into(),
            disk_quota_mb: 1024,
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            active_task: None,
            active_item: None,
            completed_task_refs: BTreeMap::new(),
            process_data_store: None,
            expected_data_branch: None,
            expected_data_sha: None,
            expected_data_repos: Vec::new(),
            default_acp_profile: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            orchestrator_api_url: None,
            orchestrator_token: None,
            context_manifest: None,
            metadata_version: 1,
            governance_policy_revision: 0,
            effective_governance_policy: None,
            data_repo_exports: Vec::new(),
        },
        scoped_git_token: None,
        resolved_resources: None,
        resolved_shared_context: None,
        initial_runtime_seq: 0,
    };

    let out = git_svc.activate_workspace(&req).await.unwrap();
    assert_eq!(out.checked_out_sha, head_sha);
    assert_eq!(out.context_digest_sha256, expected_digest);
    assert!(
        !out.workspace_dir.join("tmp").exists(),
        "workspace root must no longer materialize tmp/ directory physically"
    );
    let gi = fs::read_to_string(out.workspace_dir.join(".gitignore")).unwrap();
    assert!(gi.lines().any(|l| l.trim() == "tmp/"));
}

#[tokio::test]
async fn data_roots_selection_lazy_dir_listing_search_and_file_sync_conflicts() {
    use std::collections::BTreeMap;
    use std::process::Command as StdCommand;
    use taskflow_proto::{
        ActivateWorkspaceRequest, DataRootConfig, MigrationMode, ProcessDataStoreConfig,
        SyncWorkspaceFilesRequest, WorkspaceContextFile, WorkspaceFileScope, WorkspaceRuntimeSpec,
    };

    let tmp = tempfile::tempdir().unwrap();
    let agent_root = tmp.path().join("agent");
    let data_slow = tmp.path().join("data-slow");
    let data_fast = tmp.path().join("data-fast");
    fs::create_dir_all(&agent_root).unwrap();
    fs::create_dir_all(&data_slow).unwrap();
    fs::create_dir_all(&data_fast).unwrap();

    let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
        workspace_root: agent_root.to_string_lossy().to_string(),
        scratch_root: None,
        data_roots: vec![
            DataRootConfig {
                path: data_slow.to_string_lossy().to_string(),
                priority: 200,
                tags: vec!["hdd".into()],
                min_free_mb: 1,
            },
            DataRootConfig {
                path: data_fast.to_string_lossy().to_string(),
                priority: 50,
                tags: vec!["nvme".into()],
                min_free_mb: 1,
            },
        ],
        git_user_name: "Test".into(),
        git_user_email: "test@localhost".into(),
    });

    let pds_cfg = ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: "file:///unused".into(),
        storage_tags: vec!["nvme".into()],
        required_disk_mb: 1,
        ..Default::default()
    };

    let (selected_dir, selected_root) = svc
        .resolve_or_select_data_dir("WS-DATA-1", Some("proj-data"), &pds_cfg, &[])
        .await
        .unwrap();
    assert!(selected_dir.starts_with(&data_fast), "{selected_dir:?}");
    assert_eq!(selected_root, data_fast.to_string_lossy().to_string());

    let roots_info = svc
        .collect_data_roots_info(&[selected_dir.to_string_lossy().to_string()])
        .await;
    assert_eq!(roots_info.len(), 2);
    assert_eq!(roots_info[0].priority, 50);
    assert_eq!(roots_info[0].active_workspace_count, 1);

    // Populate process data dir with .git + .gitignore + nested tree to test lazy pagination & search.
    assert!(
        StdCommand::new("git")
            .current_dir(&selected_dir)
            .args(["init"])
            .status()
            .unwrap()
            .success()
    );
    fs::write(selected_dir.join(".gitignore"), b"build_out/\n*.tmp\n").unwrap();
    fs::create_dir_all(selected_dir.join("src")).unwrap();
    fs::create_dir_all(selected_dir.join("docs")).unwrap();
    fs::create_dir_all(selected_dir.join("build_out")).unwrap();
    fs::write(selected_dir.join("src/lib.rs"), b"pub fn hi() {}\n").unwrap();
    fs::write(selected_dir.join("docs/arch.md"), b"# Arch\n").unwrap();
    fs::write(selected_dir.join("build_out/artifact.o"), b"\x00OBJ").unwrap();

    let page1 = svc
        .list_scoped_dir_live(
            "WS-DATA-1",
            Some("proj-data"),
            WorkspaceFileScope::Data,
            None,
            false,
            true,
            1,
            0,
        )
        .unwrap();
    assert_eq!(page1.total_in_dir, 2); // `docs` and `src` (`build_out` ignored!)
    assert!(page1.has_more);
    assert_eq!(page1.entries.len(), 1);
    assert!(page1.entries[0].is_dir);
    assert_eq!(page1.entries[0].has_children, Some(true));

    let with_ignored = svc
        .list_scoped_dir_live(
            "WS-DATA-1",
            Some("proj-data"),
            WorkspaceFileScope::Data,
            None,
            false,
            false,
            50,
            0,
        )
        .unwrap();
    assert_eq!(with_ignored.total_in_dir, 3);
    assert!(
        with_ignored
            .entries
            .iter()
            .any(|e| e.name == "build_out" && e.ignored)
    );

    let search = svc
        .search_scoped_files_live(
            "WS-DATA-1",
            Some("proj-data"),
            WorkspaceFileScope::Data,
            "arch",
            false,
            true,
            50,
        )
        .unwrap();
    assert_eq!(search.entries.len(), 1);
    assert_eq!(search.entries[0].path, "docs/arch.md");

    // Set up workspace bare repo to test clean sync -> conflict -> force overwrite.
    let ws_bare = tmp.path().join("ws-remote.git");
    assert!(
        StdCommand::new("git")
            .args(["init", "--bare"])
            .arg(&ws_bare)
            .status()
            .unwrap()
            .success()
    );
    let seed = tmp.path().join("ws-seed");
    assert!(
        StdCommand::new("git")
            .args(["clone"])
            .arg(&ws_bare)
            .arg(&seed)
            .status()
            .unwrap()
            .success()
    );
    assert!(
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["checkout", "-B", "ws/WS-DATA-1/epoch-1"])
            .status()
            .unwrap()
            .success()
    );
    GitWorkspaceService::ensure_workspace_layout(&seed)
        .await
        .unwrap();
    fs::create_dir_all(seed.join("docs")).unwrap();
    fs::write(seed.join("docs/plan.md"), b"v1\n").unwrap();
    let ctx = WorkspaceContextFile {
        schema_version: "2.0".into(),
        workspace_id: "WS-DATA-1".into(),
        epoch: 1,
        context_revision: 1,
        common_goal: "sync test".into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        shared_facts: serde_json::json!({}),
        completed_task_refs: BTreeMap::new(),
        active_execution: None,
        retained_files_hashes: BTreeMap::new(),
        process_data_anchor: None,
        process_data_anchors: Vec::new(),
        updated_at: "2026-12-07T00:00:00Z".into(),
    };
    GitWorkspaceService::write_context_file_atomic(&seed, &ctx)
        .await
        .unwrap();
    let digest1 = compute_context_digest(&seed).unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["config", "user.name", "Test"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["config", "user.email", "t@local"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["add", "-A"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["commit", "-m", "v1"])
        .status()
        .unwrap();
    let sha1 = String::from_utf8(
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["push", "origin", "HEAD:refs/heads/ws/WS-DATA-1/epoch-1"])
        .status()
        .unwrap();

    let act = ActivateWorkspaceRequest {
        workspace_id: "WS-DATA-1".into(),
        new_epoch: 1,
        instance_token: "tok-1".into(),
        checkout_sha: Some(sha1),
        expected_context_revision: Some(1),
        expected_context_digest: Some(digest1),
        source_branch: Some("ws/WS-DATA-1/epoch-1".into()),
        mode: MigrationMode::LiveCheckpoint,
        runtime_spec: WorkspaceRuntimeSpec {
            name: "Sync".into(),
            work_dir: Some("proj-sync".into()),
            common_goal: "sync test".into(),
            retention_policy: WorkspaceRetentionPolicy::ContextOnly,
            git_repo_url: ws_bare.to_string_lossy().to_string(),
            git_base_ref: "main".into(),
            disk_quota_mb: 512,
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            active_task: None,
            active_item: None,
            completed_task_refs: BTreeMap::new(),
            process_data_store: None,
            expected_data_branch: None,
            expected_data_sha: None,
            expected_data_repos: Vec::new(),
            default_acp_profile: None,
            default_acp_model: None,
            default_acp_thought_level: None,
            orchestrator_api_url: None,
            orchestrator_token: None,
            context_manifest: None,
            metadata_version: 1,
            governance_policy_revision: 0,
            effective_governance_policy: None,
            data_repo_exports: Vec::new(),
        },
        scoped_git_token: None,
        resolved_resources: None,
        resolved_shared_context: None,
        initial_runtime_seq: 0,
    };
    let act_out = svc.activate_workspace(&act).await.unwrap();
    let ws_tmp_dir = svc.workspace_tmp_dir("WS-DATA-1");
    fs::create_dir_all(&ws_tmp_dir).unwrap();
    fs::write(ws_tmp_dir.join("keep.txt"), b"ephemeral").unwrap();

    // Commit v2 on seed and push to bare repo.
    fs::write(seed.join("docs/plan.md"), b"v2-from-control\n").unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["add", "-A"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["commit", "-m", "v2"])
        .status()
        .unwrap();
    let sha2 = String::from_utf8(
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["push", "origin", "HEAD:refs/heads/ws/WS-DATA-1/epoch-1"])
        .status()
        .unwrap();

    // Dirty local edit on node + unrelated untracked file:
    // force_overwrite=false reports conflict without symlinks leaking;
    // force_overwrite=true overwrites tracked conflict while keeping tmp/ and unrelated untracked file intact.
    fs::write(
        act_out.workspace_dir.join("docs/plan.md"),
        b"dirty-node-edit\n",
    )
    .unwrap();
    fs::write(
        act_out.workspace_dir.join("notes.local.txt"),
        b"untracked-local-note\n",
    )
    .unwrap();
    let c_resp = svc
        .sync_workspace_files_live(&SyncWorkspaceFilesRequest {
            workspace_id: "WS-DATA-1".into(),
            work_dir: Some("proj-sync".into()),
            epoch: 1,
            instance_token: "tok-1".into(),
            git_repo_url: ws_bare.to_string_lossy().to_string(),
            scoped_git_token: None,
            target_commit_sha: sha2.clone(),
            target_context_revision: 2,
            changed_paths: vec!["docs/plan.md".into()],
            force_overwrite: false,
        })
        .await
        .unwrap();
    assert_eq!(c_resp.conflict_paths, vec!["docs/plan.md"]);
    assert_eq!(
        c_resp.conflicts[0].control_content.as_deref(),
        Some("v2-from-control\n")
    );
    assert_eq!(
        c_resp.conflicts[0].node_content.as_deref(),
        Some("dirty-node-edit\n")
    );

    // force_overwrite=true overwrites tracked file while keeping tmp/keep.txt and untracked notes.local.txt intact.
    let f_resp = svc
        .sync_workspace_files_live(&SyncWorkspaceFilesRequest {
            workspace_id: "WS-DATA-1".into(),
            work_dir: Some("proj-sync".into()),
            epoch: 1,
            instance_token: "tok-1".into(),
            git_repo_url: ws_bare.to_string_lossy().to_string(),
            scoped_git_token: None,
            target_commit_sha: sha2.clone(),
            target_context_revision: 2,
            changed_paths: vec!["docs/plan.md".into()],
            force_overwrite: true,
        })
        .await
        .unwrap();
    assert!(f_resp.conflict_paths.is_empty());
    assert_eq!(f_resp.synced_commit_sha, sha2);
    assert_eq!(
        fs::read_to_string(act_out.workspace_dir.join("docs/plan.md")).unwrap(),
        "v2-from-control\n"
    );
    assert_eq!(
        fs::read_to_string(ws_tmp_dir.join("keep.txt")).unwrap(),
        "ephemeral"
    );
    assert_eq!(
        fs::read_to_string(act_out.workspace_dir.join("notes.local.txt")).unwrap(),
        "untracked-local-note\n"
    );
}

#[tokio::test]
async fn p0_traversal_symlink_large_gitignore_and_empty_remote_branch() {
    use std::collections::BTreeMap;
    use std::process::Command as StdCommand;
    use taskflow_proto::{
        ActivateWorkspaceRequest, DataRepoSyncPolicy, DataRootConfig, MigrationMode,
        ProcessDataStoreConfig, WorkspaceContextFile, WorkspaceFileScope, WorkspaceRuntimeSpec,
    };

    let tmp = tempfile::tempdir().unwrap();
    let root_fast = tmp.path().join("data-fast");
    fs::create_dir_all(&root_fast).unwrap();
    let svc = GitWorkspaceService::new(&GitWorkspaceConfig {
        workspace_root: tmp.path().join("ws-root").to_string_lossy().to_string(),
        scratch_root: Some(tmp.path().join("scratch").to_string_lossy().to_string()),
        data_roots: vec![DataRootConfig {
            path: root_fast.to_string_lossy().to_string(),
            priority: 1,
            min_free_mb: 1,
            tags: vec![],
        }],
        git_user_name: "Test".into(),
        git_user_email: "test@localhost".into(),
    });

    // 1) workspace_id traversal must be rejected.
    assert!(
        svc.resolve_scoped_root_dir("../evil", None, WorkspaceFileScope::Workspace)
            .is_err()
    );
    assert!(
        svc.resolve_scoped_root_dir("../evil", None, WorkspaceFileScope::Data)
            .is_err()
    );

    // 2) Empty bare remote for process_data_store checks out unborn `work_branch` instead of `master`.
    let empty_data_bare = tmp.path().join("empty-data-remote.git");
    assert!(
        StdCommand::new("git")
            .args(["init", "--bare"])
            .arg(&empty_data_bare)
            .status()
            .unwrap()
            .success()
    );
    let pds_cfg = ProcessDataStoreConfig {
        enabled: true,
        git_repo_url: empty_data_bare.to_string_lossy().to_string(),
        base_ref: "main".into(),
        work_branch: Some("feat/dev".into()),
        credential_ref: None,
        sync_policy: DataRepoSyncPolicy::AutoCommitPush,
        required_disk_mb: 1,
        clone_depth: None,
        storage_tags: vec![],
        ..Default::default()
    };
    let data_out = svc
        .checkout_data_repo("WS-EMPTY-PDS", Some("empty-pds"), &pds_cfg, None, None, &[])
        .await
        .unwrap();
    assert_eq!(data_out.data_repo_branch, "feat/dev");
    let data_dir = data_out.active_data_dir;

    let ws_bare = tmp.path().join("ws-empty-remote.git");
    assert!(
        StdCommand::new("git")
            .args(["init", "--bare"])
            .arg(&ws_bare)
            .status()
            .unwrap()
            .success()
    );
    let seed = tmp.path().join("ws-seed");
    assert!(
        StdCommand::new("git")
            .args(["clone"])
            .arg(&ws_bare)
            .arg(&seed)
            .status()
            .unwrap()
            .success()
    );
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["checkout", "-B", "ws/WS-EMPTY-PDS/epoch-1"])
        .status()
        .unwrap();
    GitWorkspaceService::ensure_workspace_layout(&seed)
        .await
        .unwrap();
    fs::create_dir_all(seed.join("docs")).unwrap();
    fs::write(seed.join("docs/spec.md"), b"v1\n").unwrap();
    let ctx = WorkspaceContextFile {
        schema_version: "2.0".into(),
        workspace_id: "WS-EMPTY-PDS".into(),
        epoch: 1,
        context_revision: 1,
        common_goal: "p0 test".into(),
        retention_policy: WorkspaceRetentionPolicy::ContextOnly,
        shared_facts: serde_json::json!({}),
        completed_task_refs: BTreeMap::new(),
        active_execution: None,
        retained_files_hashes: BTreeMap::new(),
        process_data_anchor: None,
        process_data_anchors: Vec::new(),
        updated_at: "2026-12-07T00:00:00Z".into(),
    };
    GitWorkspaceService::write_context_file_atomic(&seed, &ctx)
        .await
        .unwrap();
    let digest1 = compute_context_digest(&seed).unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["config", "user.name", "Test"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["config", "user.email", "t@local"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["add", "-A"])
        .status()
        .unwrap();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["commit", "-m", "v1"])
        .status()
        .unwrap();
    let sha1 = String::from_utf8(
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["rev-parse", "HEAD"])
            .output()
            .unwrap()
            .stdout,
    )
    .unwrap()
    .trim()
    .to_string();
    StdCommand::new("git")
        .current_dir(&seed)
        .args(["push", "origin", "HEAD:refs/heads/ws/WS-EMPTY-PDS/epoch-1"])
        .status()
        .unwrap();

    let act_out = svc
        .activate_workspace(&ActivateWorkspaceRequest {
            workspace_id: "WS-EMPTY-PDS".into(),
            new_epoch: 1,
            instance_token: "tok-1".into(),
            checkout_sha: Some(sha1),
            expected_context_revision: Some(1),
            expected_context_digest: Some(digest1),
            source_branch: Some("ws/WS-EMPTY-PDS/epoch-1".into()),
            mode: MigrationMode::LiveCheckpoint,
            runtime_spec: WorkspaceRuntimeSpec {
                name: "EmptyPds".into(),
                work_dir: Some("empty-pds".into()),
                common_goal: "p0 test".into(),
                retention_policy: WorkspaceRetentionPolicy::ContextOnly,
                git_repo_url: ws_bare.to_string_lossy().to_string(),
                git_base_ref: "main".into(),
                disk_quota_mb: 512,
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                active_task: None,
                active_item: None,
                completed_task_refs: BTreeMap::new(),
                process_data_store: Some(pds_cfg),
                expected_data_branch: None,
                expected_data_sha: None,
                expected_data_repos: Vec::new(),
                default_acp_profile: None,
                default_acp_model: None,
                default_acp_thought_level: None,
                orchestrator_api_url: None,
                orchestrator_token: None,
                context_manifest: None,
                metadata_version: 1,
                governance_policy_revision: 0,
                effective_governance_policy: None,
                data_repo_exports: Vec::new(),
            },
            scoped_git_token: None,
            resolved_resources: None,
            resolved_shared_context: None,
            initial_runtime_seq: 0,
        })
        .await
        .unwrap();
    assert!(act_out.workspace_dir.join("docs/spec.md").exists());

    // 3) Large .gitignore check (>2500 ignored files) avoids pipe deadlock & hides ignored files.
    fs::write(data_dir.join(".gitignore"), b"*.gen\n").unwrap();
    let many_dir = data_dir.join("many");
    fs::create_dir_all(&many_dir).unwrap();
    for i in 0..2500 {
        fs::write(many_dir.join(format!("item_{i:04}.gen")), b"x").unwrap();
    }
    fs::write(many_dir.join("kept.txt"), b"keep").unwrap();
    let listing = svc
        .list_scoped_dir_live(
            "WS-EMPTY-PDS",
            Some("empty-pds"),
            WorkspaceFileScope::Data,
            Some("many"),
            false,
            true,
            1000,
            0,
        )
        .unwrap();
    assert_eq!(listing.entries.len(), 1);
    assert_eq!(listing.entries[0].path, "many/kept.txt");

    // 4) Symlink escape inside workspace is not read during sync conflict inspection.
    #[cfg(unix)]
    {
        use taskflow_proto::SyncWorkspaceFilesRequest;
        let secret_host = tmp.path().join("host-secret.txt");
        fs::write(&secret_host, b"HOST_SECRET_CONTENT").unwrap();
        let target_in_ws = act_out.workspace_dir.join("docs/spec.md");
        fs::remove_file(&target_in_ws).unwrap();
        std::os::unix::fs::symlink(&secret_host, &target_in_ws).unwrap();

        fs::write(seed.join("docs/spec.md"), b"v2\n").unwrap();
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["add", "-A"])
            .status()
            .unwrap();
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["commit", "-m", "v2"])
            .status()
            .unwrap();
        let sha2 = String::from_utf8(
            StdCommand::new("git")
                .current_dir(&seed)
                .args(["rev-parse", "HEAD"])
                .output()
                .unwrap()
                .stdout,
        )
        .unwrap()
        .trim()
        .to_string();
        StdCommand::new("git")
            .current_dir(&seed)
            .args(["push", "origin", "HEAD:refs/heads/ws/WS-EMPTY-PDS/epoch-1"])
            .status()
            .unwrap();

        let resp = svc
            .sync_workspace_files_live(&SyncWorkspaceFilesRequest {
                workspace_id: "WS-EMPTY-PDS".into(),
                work_dir: Some("empty-pds".into()),
                epoch: 1,
                instance_token: "tok-1".into(),
                git_repo_url: ws_bare.to_string_lossy().to_string(),
                scoped_git_token: None,
                target_commit_sha: sha2,
                target_context_revision: 2,
                changed_paths: vec!["docs/spec.md".into()],
                force_overwrite: false,
            })
            .await
            .unwrap();
        assert_eq!(resp.conflict_paths, vec!["docs/spec.md"]);
        assert!(
            resp.conflicts[0]
                .node_content
                .as_deref()
                .is_none_or(|s| !s.contains("HOST_SECRET_CONTENT"))
        );
    }
}
