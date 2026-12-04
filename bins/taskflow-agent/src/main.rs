use clap::Parser;
use modorch::{ApplicationBuilder, DependencyResolution, ShutdownOptions};
use std::path::PathBuf;
use taskflow_agent_mods::{
    AgentBootstrapOptions, AgentRpcFactory, GitWorkspaceFactory, HeartbeatReporterFactory,
    SessionSupervisorFactory, build_agent_runtime_spec,
};

#[derive(Debug, Parser)]
#[command(name = "taskflow-agent", about = "TaskFlow Compute/Service Node Agent")]
struct Cli {
    /// Path to TOML configuration file (optional when --control-url / TASKFLOW_CONTROL_URL is given)
    #[arg(long)]
    config: Option<PathBuf>,

    /// Control plane base URL, e.g. http://192.168.10.10:8080 (env: TASKFLOW_CONTROL_URL)
    #[arg(long)]
    control_url: Option<String>,

    /// Explicit worker node ID (env: TASKFLOW_NODE_ID; defaults to sanitized hostname)
    #[arg(long)]
    node_id: Option<String>,

    /// Display name for this node (env: TASKFLOW_NODE_NAME; defaults to hostname)
    #[arg(long)]
    node_name: Option<String>,

    /// Agent RPC listen address (env: TASKFLOW_AGENT_LISTEN_ADDR; default: 0.0.0.0:8081)
    #[arg(long)]
    listen_addr: Option<String>,

    /// Reachable URL advertised to Control (env: TASKFLOW_ADVERTISE_ENDPOINT; auto-probed if omitted)
    #[arg(long)]
    advertise_endpoint: Option<String>,

    /// Scheduling zone / region label (env: TASKFLOW_ZONE; default: default)
    #[arg(long)]
    zone: Option<String>,

    /// Maximum concurrent task slots (env: TASKFLOW_MAX_SLOTS; default: CPU cores clamped 1..=64)
    #[arg(long)]
    max_slots: Option<i32>,

    /// Task Git workspace root directory (env: TASKFLOW_WORKSPACE_ROOT)
    #[arg(long)]
    workspace_root: Option<String>,

    /// Comma-separated capability tags (env: TASKFLOW_CAPABILITY_TAGS)
    #[arg(long, value_delimiter = ',')]
    tags: Option<Vec<String>>,

    /// Heartbeat interval seconds (env: TASKFLOW_HEARTBEAT_INTERVAL_SECS)
    #[arg(long)]
    interval_secs: Option<u64>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,taskflow_agent=info,modorch=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let opts = AgentBootstrapOptions {
        config_path: cli.config,
        control_url: cli.control_url,
        node_id: cli.node_id,
        node_name: cli.node_name,
        listen_addr: cli.listen_addr,
        advertise_endpoint: cli.advertise_endpoint,
        zone: cli.zone,
        max_slots: cli.max_slots,
        workspace_root: cli.workspace_root,
        capability_tags: cli.tags,
        interval_secs: cli.interval_secs,
        auto_register: None,
    }
    .with_env_fallback();

    let spec = build_agent_runtime_spec(opts).map_err(|e| {
        tracing::error!(error = %e, "failed resolving taskflow-agent configuration");
        std::io::Error::new(std::io::ErrorKind::InvalidInput, e)
    })?;

    let mut builder = ApplicationBuilder::new(&spec.app_name);
    builder
        .register_initiator(GitWorkspaceFactory)?
        .register_module(SessionSupervisorFactory)?
        .register_module(HeartbeatReporterFactory)?
        .register_module(AgentRpcFactory::default())?;

    let app = builder
        .selection(spec.selection)
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(512, 128)
        .queue_capacities(spec.default_queue_capacity, spec.per_shard_capacity)
        .build()?;

    tracing::info!(
        node_id = %spec.resolved_node_id,
        control_url = %spec.resolved_control_url,
        listen_addr = %spec.resolved_listen_addr,
        advertise_endpoint = %spec.resolved_advertise_endpoint,
        plan = ?app.startup_plan(),
        "starting taskflow-agent"
    );
    let handle = app.start().await.map_err(|err| {
        tracing::error!(error = %err, "taskflow-agent startup failed");
        err
    })?;

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received; quiescing running sessions");

    let receipt = handle
        .shutdown_checked(ShutdownOptions {
            timeout: spec.grace_period,
        })
        .await?;
    let drain = handle.metrics().drain;
    tracing::info!(?receipt, ?drain, "taskflow-agent stopped");
    Ok(())
}

async fn wait_for_shutdown_signal() {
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
