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
    fs::write(dir.join("tmp_drafts/notes.md"), "ephemeral notes").unwrap();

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
    assert!(!dir.join("tmp_drafts/notes.md").exists());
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
