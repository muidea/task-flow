use clap::Parser;
use modorch::{ApplicationBuilder, DependencyResolution, ShutdownOptions};
use std::{path::PathBuf, sync::Arc};
use taskflow_agent_mods::{
    AgentBootstrapOptions, AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory,
    SessionSupervisorFactory, build_agent_runtime_spec,
};
use taskflow_proto::HostingMode;
use taskflow_updater::{
    PendingRestartPlan, RestartTrigger, StartupVerifyOutcome, detect_hosting_mode,
    execute_post_shutdown_restart, reconcile_startup_verify, rollback_on_startup_failure,
    win_service::{ServiceReadyCallback, run_as_windows_service},
};
use tokio::sync::Notify;

#[derive(Debug, Parser)]
#[command(name = "taskflow-agent", about = "TaskFlow Worker Agent Daemon")]
struct Cli {
    /// Optional composition config path. If omitted, runs in zero-config mode using --control-url or config/agent.toml if present.
    #[arg(long)]
    config: Option<PathBuf>,

    /// Control plane base URL, e.g. http://192.168.1.10:8080 (env: TASKFLOW_CONTROL_URL)
    #[arg(long)]
    control_url: Option<String>,

    /// Node ID override (default: sanitized hostname, env: TASKFLOW_NODE_ID)
    #[arg(long)]
    node_id: Option<String>,

    /// Node display name override (default: hostname, env: TASKFLOW_NODE_NAME)
    #[arg(long)]
    node_name: Option<String>,

    /// Local HTTP RPC bind address (default: 0.0.0.0:8081, env: TASKFLOW_AGENT_LISTEN_ADDR)
    #[arg(long)]
    listen_addr: Option<String>,

    /// Reachable URL advertised to Control plane (default: tunnel://<node_id> in tunnel-only mode, or auto-detected outbound IP + listen port, env: TASKFLOW_ADVERTISE_ENDPOINT)
    #[arg(long)]
    advertise_endpoint: Option<String>,

    /// Connection mode: tunnel-only (default in zero-config), auto, or direct (env: TASKFLOW_CONNECT_MODE)
    #[arg(long)]
    connect_mode: Option<String>,

    /// Scheduling zone label (default: default, env: TASKFLOW_ZONE)
    #[arg(long)]
    zone: Option<String>,

    /// Maximum concurrent task slots (default: CPU count, env: TASKFLOW_MAX_SLOTS)
    #[arg(long)]
    max_slots: Option<i32>,

    /// Git workspace storage directory (default: ./data/workspaces/<node-id>, env: TASKFLOW_WORKSPACE_ROOT)
    #[arg(long)]
    workspace_root: Option<String>,

    /// Comma-separated capability tags (default: Process,Git-Sync,<os>, env: TASKFLOW_CAPABILITY_TAGS)
    #[arg(long, value_delimiter = ',')]
    tags: Option<Vec<String>>,

    /// Heartbeat interval seconds (default: 5, env: TASKFLOW_HEARTBEAT_INTERVAL_SECS)
    #[arg(long)]
    interval_secs: Option<u64>,

    /// Cluster shared token (env: TASKFLOW_CLUSTER_TOKEN)
    #[arg(long)]
    cluster_token: Option<String>,

    /// Scratch directory root (env: TASKFLOW_SCRATCH_ROOT)
    #[arg(long)]
    scratch_root: Option<String>,
    /// Process data storage roots pool (JSON array or comma-separated paths, env: TASKFLOW_DATA_ROOTS)
    #[arg(long)]
    data_roots: Option<String>,

    /// Hosting mode: auto | systemd | win-service | manual
    #[arg(long, default_value = "auto")]
    hosting_mode: String,

    /// Run as native Windows Service (SCM)
    #[arg(long)]
    service: bool,

    /// Windows Service name when running with --service
    #[arg(long, default_value = "TaskFlowAgent")]
    service_name: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.iter().any(|a| a == "--complete-update") {
        if let Err(err) = taskflow_updater::run_complete_update_watchdog(&raw_args[1..]) {
            eprintln!("taskflow-agent --complete-update error: {err}");
            std::process::exit(1);
        }
        return Ok(());
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,taskflow_agent=info,modorch=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let hosting_mode = detect_hosting_mode(Some(&cli.hosting_mode), cli.service);
    let service_name = if hosting_mode == HostingMode::WinService {
        Some(cli.service_name.clone())
    } else {
        None
    };

    let opts = AgentBootstrapOptions {
        config_path: cli.config,
        control_url: cli.control_url,
        node_id: cli.node_id,
        node_name: cli.node_name,
        listen_addr: cli.listen_addr,
        advertise_endpoint: cli.advertise_endpoint,
        connect_mode: cli.connect_mode,
        zone: cli.zone,
        max_slots: cli.max_slots,
        workspace_root: cli.workspace_root,
        scratch_root: cli.scratch_root,
        data_roots: cli.data_roots,
        capability_tags: cli.tags,
        interval_secs: cli.interval_secs,
        auto_register: None,
        hosting_mode: Some(hosting_mode.as_str().to_string()),
        cluster_token: cli.cluster_token,
    }
    .with_env_fallback();

    if cli.service {
        let svc_name = cli.service_name.clone();
        run_as_windows_service(&svc_name, move |stop_notify, mark_running| async move {
            let plan_opt = run_agent(
                opts,
                hosting_mode,
                service_name,
                Some(stop_notify),
                Some(mark_running),
            )
            .await
            .map_err(|e| e.to_string())?;
            if let Some(plan) = plan_opt {
                execute_post_shutdown_restart(plan)?;
            }
            Ok(())
        })?;
        return Ok(());
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let plan_opt = rt.block_on(run_agent(opts, hosting_mode, service_name, None, None))?;
    drop(rt);

    if let Some(plan) = plan_opt {
        execute_post_shutdown_restart(plan)?;
    }
    Ok(())
}

async fn run_agent(
    opts: AgentBootstrapOptions,
    hosting_mode: HostingMode,
    service_name: Option<String>,
    svc_stop_notify: Option<Arc<Notify>>,
    svc_mark_running: Option<ServiceReadyCallback>,
) -> Result<Option<PendingRestartPlan>, Box<dyn std::error::Error>> {
    let spec = build_agent_runtime_spec(opts)?;
    let restart_trigger = Arc::new(RestartTrigger::new());
    let state_dir = spec.update_state_dir.clone();

    let mut builder = ApplicationBuilder::new(&spec.app_name);
    builder
        .register_initiator(GitWorkspaceFactory)?
        .register_module(SessionSupervisorFactory)?
        .register_module(HeartbeatReporterFactory)?
        .register_module(AgentRpcFactory::default().with_update_runtime(
            hosting_mode,
            service_name,
            restart_trigger.clone(),
        ))?;

    let app = builder
        .selection(spec.selection)
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 256)
        .queue_capacities(spec.default_queue_capacity, spec.per_shard_capacity)
        .build()?;

    tracing::info!(
        node_id = %spec.resolved_node_id,
        control_url = %spec.resolved_control_url,
        listen_addr = %spec.resolved_listen_addr,
        advertise_endpoint = %spec.resolved_advertise_endpoint,
        connect_mode = %spec.resolved_connect_mode.as_str(),
        hosting_mode = %hosting_mode.as_str(),
        version = env!("CARGO_PKG_VERSION"),
        plan = ?app.startup_plan(),
        "starting taskflow-agent"
    );

    let handle = match app.start().await {
        Ok(h) => h,
        Err(err) => {
            tracing::error!(error = %err, "taskflow-agent startup failed");
            if let Ok(Some(rolled)) =
                rollback_on_startup_failure(&state_dir, env!("CARGO_PKG_VERSION"))
            {
                tracing::error!(
                    from_version = %rolled.from_version,
                    to_version = %rolled.to_version,
                    "rolled back agent binary after failed startup"
                );
            }
            return Err(err.into());
        }
    };

    if let Some(mark_running) = svc_mark_running {
        mark_running();
    }

    match reconcile_startup_verify(&state_dir, env!("CARGO_PKG_VERSION"))? {
        StartupVerifyOutcome::Verified(_) => {
            tracing::info!(
                version = env!("CARGO_PKG_VERSION"),
                "agent online update startup self-check verified"
            );
        }
        StartupVerifyOutcome::RolledBack(st) => {
            tracing::warn!(
                from_version = %st.from_version,
                to_version = %st.to_version,
                "agent started on previous version after update rollback"
            );
        }
        StartupVerifyOutcome::None => {}
    }

    tokio::select! {
        _ = wait_for_shutdown_signal(svc_stop_notify) => {
            tracing::info!("shutdown signal received; starting inspected shutdown");
        }
        _ = restart_trigger.notified() => {
            tracing::info!("online update restart requested; starting inspected shutdown");
        }
    }

    let receipt = handle
        .shutdown_checked(ShutdownOptions {
            timeout: spec.grace_period,
        })
        .await?;
    let drain = handle.metrics().drain;
    tracing::info!(?receipt, ?drain, "taskflow-agent stopped");
    Ok(restart_trigger.take_plan())
}

async fn wait_for_shutdown_signal(svc_stop: Option<Arc<Notify>>) {
    if let Some(notify) = svc_stop {
        notify.notified().await;
        return;
    }
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed installing SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
