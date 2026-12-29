//! Control-plane `modorch` modules, builtin-git, hosting-proxy, and HTTP ingress for TaskFlow (`taskflow-control`).

pub mod agent_transport;
pub mod agent_tunnel;
pub mod auto_attach;
pub mod auto_scheduler;
pub mod builtin_git;
pub mod context_refresh;
pub mod control_http;
pub mod draft_http;
pub mod draft_triage;
pub mod embedded_ui;
pub mod federation;
pub mod hosting_proxy;
pub mod messages;
pub mod migration_orchestrator;
pub mod node_registry;
pub mod portability;
pub mod portability_archive;
pub mod proposals;
pub mod resource_sync;
pub mod review_orchestrator;
pub mod self_inspection;
pub mod shared_context_http;
pub mod shared_context_sync;
pub mod state_ledger;
pub mod subsession_lifecycle;
pub mod todos_http;
pub mod update_coordinator;
pub mod workspace_cleanup;

pub use agent_transport::{AgentHttpResponse, AgentTransport, AgentTransportError};
pub use agent_tunnel::{AgentTunnelFactory, AgentTunnelHub, TunnelInfo};
pub use auto_scheduler::AutoSchedulerFactory;
pub use builtin_git::{BuiltinGitConfig, BuiltinGitFactory, BuiltinGitService};
pub use control_http::ControlHttpFactory;
pub use hosting_proxy::{HostingProxyConfig, HostingProxyFactory, HostingProxyService};
pub use messages::RuntimeHealthSlot;
pub use migration_orchestrator::MigrationOrchestratorFactory;
pub use node_registry::NodeRegistryFactory;
pub use state_ledger::StateLedgerFactory;
pub use update_coordinator::{UpdateCoordinator, UpdateCoordinatorConfig};

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    let max_len = a.len().max(b.len());
    let mut diff: u8 = (a.len() != b.len()) as u8;
    for i in 0..max_len {
        let ba = *a.get(i).unwrap_or(&0);
        let bb = *b.get(i).unwrap_or(&0);
        diff |= ba ^ bb;
    }
    diff == 0
}

/// Propagates `admin_api_token`, `cluster_token`, and `control_advertise_url` from env or
/// `[modules.control-http.config]` into all sibling Control modules that need them.
pub fn propagate_shared_control_config(comp_cfg: &mut modorch::config::CompositionConfig) {
    let env_non_empty = |k: &str| {
        std::env::var(k)
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    };
    let read_str = |mod_name: &str, field: &str| -> Option<String> {
        comp_cfg
            .modules
            .get(mod_name)
            .and_then(|m| m.config.get(field))
            .and_then(|v| serde_json::to_value(v).ok())
            .and_then(|v| v.as_str().map(str::trim).map(str::to_string))
            .filter(|s| !s.is_empty())
    };

    let shared_admin_token = env_non_empty("TASKFLOW_ADMIN_API_TOKEN")
        .or_else(|| read_str("control-http", "admin_api_token"));
    let shared_cluster_token = env_non_empty("TASKFLOW_CLUSTER_TOKEN")
        .or_else(|| read_str("control-http", "cluster_token"))
        .or_else(|| read_str("hosting-proxy", "cluster_token"));
    let shared_adv_url = env_non_empty("TASKFLOW_CONTROL_ADVERTISE_URL")
        .or_else(|| read_str("control-http", "control_advertise_url"))
        .or_else(|| {
            comp_cfg
                .modules
                .get("control-http")
                .and_then(|m| m.config.get("update"))
                .and_then(|u| serde_json::to_value(u).ok())
                .and_then(|u| {
                    u.get("control_advertise_url")
                        .and_then(|v| v.as_str())
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                })
        });

    let set_if_missing = |mods: &mut std::collections::BTreeMap<
        String,
        modorch::config::ComponentSettings,
    >,
                          mod_name: &str,
                          field: &str,
                          val: &str| {
        let Some(settings) = mods.get_mut(mod_name) else {
            return;
        };
        let is_empty = settings
            .config
            .get(field)
            .and_then(|v| serde_json::to_value(v).ok())
            .and_then(|v| v.as_str().map(|s| s.trim().is_empty()))
            .unwrap_or(true);
        if is_empty {
            if let Ok(parsed) = serde_json::from_value(serde_json::Value::String(val.to_string())) {
                settings.config.insert(field.to_string(), parsed);
            }
        }
    };

    if let Some(ref tok) = shared_admin_token {
        set_if_missing(
            &mut comp_cfg.modules,
            "control-http",
            "admin_api_token",
            tok,
        );
    }
    if let Some(ref tok) = shared_cluster_token {
        for name in [
            "control-http",
            "hosting-proxy",
            "migration-orchestrator",
            "state-ledger",
            "node-registry",
        ] {
            set_if_missing(&mut comp_cfg.modules, name, "cluster_token", tok);
        }
    }
    if let Some(ref adv) = shared_adv_url {
        for name in [
            "control-http",
            "migration-orchestrator",
            "state-ledger",
            "node-registry",
        ] {
            set_if_missing(&mut comp_cfg.modules, name, "control_advertise_url", adv);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::propagate_shared_control_config;
    use modorch::config::CompositionConfig;

    #[test]
    fn propagate_shared_control_config_fills_siblings_without_overwriting_overrides() {
        let toml = r#"
[application]
name = "taskflow-control"

[modules.control-http]
enabled = true
[modules.control-http.config]
admin_api_token = "adm-1"
cluster_token = "cls-shared"
control_advertise_url = "http://control.internal:19080"

[modules.hosting-proxy]
enabled = true

[modules.migration-orchestrator]
enabled = true
[modules.migration-orchestrator.config]
cluster_token = "explicit-override"

[modules.state-ledger]
enabled = true

[modules.node-registry]
enabled = true
"#;
        let mut cfg = CompositionConfig::parse(toml).unwrap();
        propagate_shared_control_config(&mut cfg);

        let get_str = |m: &str, k: &str| -> Option<String> {
            cfg.modules
                .get(m)
                .and_then(|c| c.config.get(k))
                .and_then(|v| serde_json::to_value(v).ok())
                .and_then(|v| v.as_str().map(str::to_string))
        };

        assert_eq!(
            get_str("hosting-proxy", "cluster_token").as_deref(),
            Some("cls-shared")
        );
        assert_eq!(
            get_str("migration-orchestrator", "cluster_token").as_deref(),
            Some("explicit-override")
        );
        assert_eq!(
            get_str("migration-orchestrator", "control_advertise_url").as_deref(),
            Some("http://control.internal:19080")
        );
        assert_eq!(
            get_str("state-ledger", "cluster_token").as_deref(),
            Some("cls-shared")
        );
        assert_eq!(
            get_str("state-ledger", "control_advertise_url").as_deref(),
            Some("http://control.internal:19080")
        );
        assert_eq!(
            get_str("node-registry", "cluster_token").as_deref(),
            Some("cls-shared")
        );
        assert_eq!(
            get_str("node-registry", "control_advertise_url").as_deref(),
            Some("http://control.internal:19080")
        );
    }
}
