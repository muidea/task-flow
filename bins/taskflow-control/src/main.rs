use clap::Parser;
use modorch::{
    ApplicationBuilder, DependencyResolution, ShutdownOptions, config::CompositionConfig,
};
use std::path::PathBuf;
use taskflow_control_mods::{
    AutoSchedulerFactory, ControlHttpFactory, MigrationOrchestratorFactory, NodeRegistryFactory,
    RuntimeHealthSlot, StateLedgerFactory,
};
use taskflow_storage::StorageFactory;

#[derive(Debug, Parser)]
#[command(name = "taskflow-control", about = "TaskFlow Control Plane Daemon")]
struct Cli {
    #[arg(long, default_value = "config/control.toml")]
    config: PathBuf,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,taskflow_control=info,modorch=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let toml_text = std::fs::read_to_string(&cli.config)?;
    let comp_cfg = CompositionConfig::parse(&toml_text)?;
    let selection = comp_cfg.selection()?;
    let runtime_health = RuntimeHealthSlot::new(&comp_cfg.application.name);

    let mut builder = ApplicationBuilder::new(&comp_cfg.application.name);
    builder
        .register_initiator(StorageFactory)?
        .register_module(NodeRegistryFactory)?
        .register_module(StateLedgerFactory)?
        .register_module(MigrationOrchestratorFactory)?
        .register_module(AutoSchedulerFactory)?
        .register_module(ControlHttpFactory::new(runtime_health.clone()))?;

    let app = builder
        .selection(selection)
        .resolve_dependencies(DependencyResolution::RequireSelected)
        .task_limits(1024, 256)
        .queue_capacities(
            comp_cfg.messaging.default_queue_capacity,
            comp_cfg.messaging.per_shard_capacity,
        )
        .build()?;

    tracing::info!(plan = ?app.startup_plan(), "starting taskflow-control");
    let handle = app.start().await.map_err(|err| {
        tracing::error!(error = %err, "taskflow-control startup failed");
        err
    })?;
    runtime_health.attach(handle.clone());

    wait_for_shutdown_signal().await;
    tracing::info!("shutdown signal received; starting inspected shutdown");

    let receipt = handle
        .shutdown_checked(ShutdownOptions {
            timeout: comp_cfg.grace_period(),
        })
        .await?;
    let drain = handle.metrics().drain;
    tracing::info!(?receipt, ?drain, "taskflow-control stopped");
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
