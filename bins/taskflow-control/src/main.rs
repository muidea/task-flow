use clap::Parser;
use modorch::{
    ApplicationBuilder, DependencyResolution, ShutdownOptions, config::CompositionConfig,
};
use std::{path::PathBuf, sync::Arc};
use taskflow_control_mods::{
    AgentTunnelFactory, AutoSchedulerFactory, BuiltinGitFactory, ControlHttpFactory,
    HostingProxyFactory, MigrationOrchestratorFactory, NodeRegistryFactory, RuntimeHealthSlot,
    StateLedgerFactory, update_coordinator,
};
use taskflow_storage::{StorageFactory, TaskFlowRepo};
use taskflow_updater::{
    RestartTrigger, StartupVerifyOutcome, detect_hosting_mode, execute_post_shutdown_restart,
    reconcile_startup_verify, rollback_on_startup_failure,
    win_service::{ServiceReadyCallback, run_as_windows_service},
};
use tokio::sync::Notify;

#[derive(Debug, Parser)]
#[command(name = "taskflow-control", about = "TaskFlow Control Plane Daemon")]
struct Cli {
    #[arg(long, default_value = "config/control.toml")]
    config: PathBuf,

    /// Hosting mode: auto | systemd | win-service | manual
    #[arg(long, default_value = "auto")]
    hosting_mode: String,

    /// Run as native Windows Service (SCM)
    #[arg(long)]
    service: bool,

    /// Windows Service name when running with --service
    #[arg(long, default_value = "TaskFlowControl")]
    service_name: String,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let raw_args: Vec<String> = std::env::args().collect();
    if raw_args.iter().any(|a| a == "--complete-update") {
        if let Err(err) = taskflow_updater::run_complete_update_watchdog(&raw_args[1..]) {
            eprintln!("taskflow-control --complete-update error: {err}");
            std::process::exit(1);
        }
        return Ok(());
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,taskflow_control=info,modorch=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let hosting_mode = detect_hosting_mode(Some(&cli.hosting_mode), cli.service);
    let service_name = if hosting_mode == taskflow_proto::HostingMode::WinService {
        Some(cli.service_name.clone())
    } else {
        None
    };

    if cli.service {
        let svc_name = cli.service_name.clone();
        let cfg_path = cli.config.clone();
        run_as_windows_service(&svc_name, move |stop_notify, mark_running| async move {
            let plan_opt = run_control(
                cfg_path,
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
    let plan_opt = rt.block_on(run_control(
        cli.config,
        hosting_mode,
        service_name,
        None,
        None,
    ))?;
    drop(rt);

    if let Some(plan) = plan_opt {
        execute_post_shutdown_restart(plan)?;
    }
    Ok(())
}

async fn run_control(
    config_path: PathBuf,
    hosting_mode: taskflow_proto::HostingMode,
    service_name: Option<String>,
    svc_stop_notify: Option<Arc<Notify>>,
    svc_mark_running: Option<ServiceReadyCallback>,
) -> Result<Option<taskflow_updater::PendingRestartPlan>, Box<dyn std::error::Error>> {
    let toml_text = std::fs::read_to_string(&config_path)?;
    let mut comp_cfg = CompositionConfig::parse(&toml_text)?;
    taskflow_control_mods::propagate_shared_control_config(&mut comp_cfg);
    let mut selection = comp_cfg.selection()?;
    // Ensure legacy control.toml files automatically enable the v2.8 reverse tunnel initiator on upgrade.
    let tunnel_enabled = comp_cfg
        .initiators
        .get("agent-tunnel")
        .is_some_and(|c| c.enabled);
    if !tunnel_enabled {
        if comp_cfg.initiators.contains_key("agent-tunnel") {
            tracing::warn!(
                "legacy [initiators.agent-tunnel] enabled = false is ignored in tunnel-only mode; force-enabling agent-tunnel"
            );
        }
        selection.configure(
            modorch::ComponentRef::initiator("agent-tunnel"),
            Default::default(),
        );
    }
    let runtime_health = RuntimeHealthSlot::new(&comp_cfg.application.name);
    let restart_trigger = Arc::new(RestartTrigger::new());

    let state_dir = update_coordinator::extract_update_state_dir(&comp_cfg);
    let db_url = update_coordinator::extract_database_url(&comp_cfg);

    let mut builder = ApplicationBuilder::new(&comp_cfg.application.name);
    builder
        .register_initiator(StorageFactory)?
        .register_initiator(BuiltinGitFactory)?
        .register_initiator(AgentTunnelFactory)?
        .register_module(NodeRegistryFactory)?
        .register_module(StateLedgerFactory)?
        .register_module(HostingProxyFactory)?
        .register_module(MigrationOrchestratorFactory)?
        .register_module(AutoSchedulerFactory)?
        .register_module(
            ControlHttpFactory::new(runtime_health.clone()).with_update_runtime(
                hosting_mode,
                service_name,
                restart_trigger.clone(),
            ),
        )?;

    let app = builder
        .selection(selection)
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(1024, 256)
        .queue_capacities(
            comp_cfg.messaging.default_queue_capacity,
            comp_cfg.messaging.per_shard_capacity,
        )
        .build()?;

    tracing::info!(
        hosting_mode = %hosting_mode.as_str(),
        version = env!("CARGO_PKG_VERSION"),
        plan = ?app.startup_plan(),
        "starting taskflow-control"
    );

    let handle = match app.start().await {
        Ok(h) => h,
        Err(err) => {
            tracing::error!(error = %err, "taskflow-control startup failed");
            if let Ok(Some(rolled)) =
                rollback_on_startup_failure(&state_dir, env!("CARGO_PKG_VERSION"))
            {
                tracing::error!(
                    from_version = %rolled.from_version,
                    to_version = %rolled.to_version,
                    "rolled back control binary after failed startup"
                );
                if let Ok(repo) = TaskFlowRepo::connect(&db_url).await {
                    let _ = repo
                        .reconcile_restarted_control_jobs(
                            &rolled.from_version,
                            Some(&rolled.to_version),
                        )
                        .await;
                    repo.close().await;
                }
            }
            return Err(err.into());
        }
    };

    runtime_health.attach(handle.clone());
    if let Some(mark_running) = svc_mark_running {
        mark_running();
    }

    let verify_outcome = reconcile_startup_verify(&state_dir, env!("CARGO_PKG_VERSION"))?;
    let rolled_back_from = match &verify_outcome {
        StartupVerifyOutcome::Verified(_) => {
            tracing::info!(
                version = env!("CARGO_PKG_VERSION"),
                "control online update startup self-check verified"
            );
            None
        }
        StartupVerifyOutcome::RolledBack(st) => {
            tracing::warn!(
                from_version = %st.from_version,
                to_version = %st.to_version,
                "control started on previous version after update rollback"
            );
            Some(st.to_version.clone())
        }
        StartupVerifyOutcome::None => None,
    };
    if let Ok(repo) = TaskFlowRepo::connect(&db_url).await {
        let _ = repo
            .reconcile_restarted_control_jobs(
                env!("CARGO_PKG_VERSION"),
                rolled_back_from.as_deref(),
            )
            .await;
        repo.close().await;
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
            timeout: comp_cfg.grace_period(),
        })
        .await?;
    let drain = handle.metrics().drain;
    tracing::info!(?receipt, ?drain, "taskflow-control stopped");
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
