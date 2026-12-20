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

    /// Deprecated compatibility flag ignored in strict tunnel-only mode (retained for seamless in-place self-upgrade).
    #[arg(long, hide = true)]
    listen_addr: Option<String>,

    /// Deprecated compatibility flag ignored in strict tunnel-only mode (retained for seamless in-place self-upgrade).
    #[arg(long, hide = true)]
    advertise_endpoint: Option<String>,

    /// Deprecated compatibility flag ignored in strict tunnel-only mode (retained for seamless in-place self-upgrade).
    #[arg(long, hide = true)]
    connect_mode: Option<String>,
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
    if raw_args.get(1).map(String::as_str) == Some("--ssh-proxy-connect") {
        if let Err(err) = taskflow_agent_mods::ssh_proxy::run_ssh_proxy_connect_cli(&raw_args[2..])
        {
            eprintln!("taskflow-agent --ssh-proxy-connect error: {err}");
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
    if let Some(ref legacy) = cli.listen_addr {
        tracing::warn!(
            legacy_flag = "--listen-addr",
            value = %legacy,
            "deprecated CLI flag is ignored in tunnel-only mode; binding 127.0.0.1:0"
        );
    }
    if let Some(ref legacy) = cli.advertise_endpoint {
        tracing::warn!(
            legacy_flag = "--advertise-endpoint",
            value = %legacy,
            "deprecated CLI flag is ignored in tunnel-only mode; using tunnel://<node_id>"
        );
    }
    if let Some(ref legacy) = cli.connect_mode {
        tracing::warn!(
            legacy_flag = "--connect-mode",
            value = %legacy,
            "deprecated CLI flag is ignored in tunnel-only mode"
        );
    }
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
        legacy_listen_addr: cli.listen_addr,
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

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn cli_help_hides_deprecated_flags_while_accepting_upgrade_reexec_flags() {
        let help = Cli::command().render_help().to_string();
        assert!(!help.contains("--connect-mode"));
        assert!(!help.contains("--listen-addr"));
        assert!(!help.contains("--advertise-endpoint"));

        let clean =
            Cli::try_parse_from(["taskflow-agent", "--control-url", "http://127.0.0.1:8080"])
                .expect("clean CLI flags must parse");
        assert_eq!(clean.control_url.as_deref(), Some("http://127.0.0.1:8080"));
        assert_eq!(clean.listen_addr, None);

        let compat = Cli::try_parse_from([
            "taskflow-agent",
            "--control-url",
            "http://127.0.0.1:8080",
            "--listen-addr",
            "0.0.0.0:8081",
            "--connect-mode",
            "auto",
            "--advertise-endpoint",
            "http://10.0.0.1:8081",
        ])
        .expect("hidden legacy flags must parse for seamless in-place upgrades");
        assert_eq!(compat.listen_addr.as_deref(), Some("0.0.0.0:8081"));
        assert_eq!(compat.connect_mode.as_deref(), Some("auto"));
        assert_eq!(
            compat.advertise_endpoint.as_deref(),
            Some("http://10.0.0.1:8081")
        );
    }
}
