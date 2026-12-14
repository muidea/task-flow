use modorch::{ComponentKind, ComponentRef, ComponentSelection, config::CompositionConfig};
use serde_json::{Map, Value};
use std::{net::UdpSocket, path::PathBuf, time::Duration};

#[derive(Debug, Clone, Default)]
pub struct AgentBootstrapOptions {
    pub config_path: Option<PathBuf>,
    pub control_url: Option<String>,
    pub node_id: Option<String>,
    pub node_name: Option<String>,
    pub listen_addr: Option<String>,
    pub advertise_endpoint: Option<String>,
    pub connect_mode: Option<String>,
    pub zone: Option<String>,
    pub max_slots: Option<i32>,
    pub workspace_root: Option<String>,
    pub capability_tags: Option<Vec<String>>,
    pub interval_secs: Option<u64>,
    pub auto_register: Option<bool>,
    pub hosting_mode: Option<String>,
    pub cluster_token: Option<String>,
    pub scratch_root: Option<String>,
    pub data_roots: Option<String>,
}

impl AgentBootstrapOptions {
    pub fn with_env_fallback(mut self) -> Self {
        let env_opt = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        };

        if self.control_url.is_none() {
            self.control_url = env_opt("TASKFLOW_CONTROL_URL");
        }
        if self.node_id.is_none() {
            self.node_id = env_opt("TASKFLOW_NODE_ID");
        }
        if self.node_name.is_none() {
            self.node_name = env_opt("TASKFLOW_NODE_NAME");
        }
        if self.listen_addr.is_none() {
            self.listen_addr = env_opt("TASKFLOW_AGENT_LISTEN_ADDR");
        }
        if self.advertise_endpoint.is_none() {
            self.advertise_endpoint = env_opt("TASKFLOW_ADVERTISE_ENDPOINT");
        }
        if self.connect_mode.is_none() {
            self.connect_mode = env_opt("TASKFLOW_CONNECT_MODE");
        }
        if self.zone.is_none() {
            self.zone = env_opt("TASKFLOW_ZONE");
        }
        if self.max_slots.is_none() {
            if let Some(raw) = env_opt("TASKFLOW_MAX_SLOTS") {
                if let Ok(parsed) = raw.parse::<i32>() {
                    self.max_slots = Some(parsed);
                }
            }
        }
        if self.workspace_root.is_none() {
            self.workspace_root = env_opt("TASKFLOW_WORKSPACE_ROOT");
        }
        if self.capability_tags.is_none() {
            if let Some(raw) = env_opt("TASKFLOW_CAPABILITY_TAGS") {
                let tags: Vec<String> = raw
                    .split(',')
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if !tags.is_empty() {
                    self.capability_tags = Some(tags);
                }
            }
        }
        if self.interval_secs.is_none() {
            if let Some(raw) = env_opt("TASKFLOW_HEARTBEAT_INTERVAL_SECS") {
                if let Ok(parsed) = raw.parse::<u64>() {
                    self.interval_secs = Some(parsed);
                }
            }
        }
        if self.hosting_mode.is_none() {
            self.hosting_mode = env_opt("TASKFLOW_HOSTING_MODE");
        }
        if self.cluster_token.is_none() {
            self.cluster_token = env_opt("TASKFLOW_CLUSTER_TOKEN");
        }
        if self.scratch_root.is_none() {
            self.scratch_root = env_opt("TASKFLOW_SCRATCH_ROOT");
        }
        if self.data_roots.is_none() {
            self.data_roots = env_opt("TASKFLOW_DATA_ROOTS");
        }
        self
    }
}

#[derive(Debug, Clone)]
pub struct AgentRuntimeSpec {
    pub app_name: String,
    pub selection: ComponentSelection,
    pub default_queue_capacity: usize,
    pub per_shard_capacity: usize,
    pub grace_period: Duration,
    pub resolved_node_id: String,
    pub resolved_control_url: String,
    pub resolved_listen_addr: String,
    pub resolved_advertise_endpoint: String,
    pub resolved_connect_mode: taskflow_proto::AgentConnectMode,
    pub update_state_dir: PathBuf,
}

pub fn sanitize_node_id(raw: &str) -> String {
    let mut out = String::new();
    let mut last_dash = false;
    for ch in raw.trim().to_ascii_lowercase().chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            last_dash = false;
        } else if !last_dash && !out.is_empty() {
            out.push('-');
            last_dash = true;
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    if out.is_empty() {
        "node-01".to_string()
    } else {
        out
    }
}

pub fn detect_hostname() -> String {
    for key in ["HOSTNAME", "COMPUTERNAME"] {
        if let Ok(val) = std::env::var(key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return trimmed.to_string();
            }
        }
    }
    if let Ok(out) = std::process::Command::new("hostname").output() {
        if out.status.success() {
            let s = String::from_utf8_lossy(&out.stdout).trim().to_string();
            if !s.is_empty() {
                return s;
            }
        }
    }
    "node-01".to_string()
}

pub fn detect_wsl_distro() -> Option<String> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(distro) = std::env::var("WSL_DISTRO_NAME") {
            let trimmed = distro.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
        for path in ["/proc/sys/kernel/osrelease", "/proc/version"] {
            if let Ok(content) = std::fs::read_to_string(path) {
                let lower = content.to_ascii_lowercase();
                if lower.contains("microsoft") || lower.contains("wsl") {
                    return Some("wsl".to_string());
                }
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        None
    }
}

fn read_machine_fingerprint() -> String {
    #[cfg(target_os = "linux")]
    {
        for path in ["/etc/machine-id", "/var/lib/dbus/machine-id"] {
            if let Ok(content) = std::fs::read_to_string(path) {
                let trimmed = content.trim();
                if !trimmed.is_empty() {
                    return trimmed.to_string();
                }
            }
        }
        String::new()
    }
    #[cfg(target_os = "windows")]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        if let Ok(out) = std::process::Command::new("reg")
            .args([
                "query",
                r"HKLM\SOFTWARE\Microsoft\Cryptography",
                "/v",
                "MachineGuid",
            ])
            .creation_flags(CREATE_NO_WINDOW)
            .output()
            && out.status.success()
        {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                if line.contains("MachineGuid")
                    && let Some(guid) = line.split_whitespace().last()
                {
                    let trimmed = guid.trim();
                    if !trimmed.is_empty() {
                        return trimmed.to_string();
                    }
                }
            }
        }
        String::new()
    }
    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        String::new()
    }
}

pub fn derive_unique_node_id(hostname: &str, env_tag: Option<&str>, discriminator: &str) -> String {
    let sanitized = sanitize_node_id(hostname);
    let mut base: String = sanitized.chars().take(18).collect();
    while base.ends_with('-') {
        base.pop();
    }
    if base.is_empty() {
        base = "node-01".to_string();
    }
    let tag_clean = env_tag.map(str::trim).filter(|s| !s.is_empty());
    let payload = format!("{base}|{}|{discriminator}", tag_clean.unwrap_or(""));
    let digest = taskflow_updater::sha256_bytes(payload.as_bytes());
    let suffix = &digest[..6];
    match tag_clean {
        Some(tag) => format!("{base}-{tag}-{suffix}"),
        None => format!("{base}-{suffix}"),
    }
}

fn default_unique_node_id(hostname: &str, advertise_endpoint: &str) -> String {
    let wsl_distro = detect_wsl_distro();
    let env_tag = wsl_distro.as_ref().map(|_| "wsl");
    let discriminator = format!(
        "{}|{}|{}|{}",
        std::env::consts::OS,
        wsl_distro.as_deref().unwrap_or(""),
        read_machine_fingerprint(),
        advertise_endpoint
    );
    derive_unique_node_id(hostname, env_tag, &discriminator)
}

fn format_default_node_name(hostname: &str, wsl_distro: Option<&str>) -> String {
    match wsl_distro {
        Some(d) if !d.is_empty() && !d.eq_ignore_ascii_case("wsl") => {
            format!("{hostname} (WSL {d})")
        }
        Some(_) => format!("{hostname} (WSL)"),
        None => hostname.to_string(),
    }
}

fn default_listen_addr_for_env(is_wsl: bool) -> &'static str {
    if is_wsl {
        "0.0.0.0:8082"
    } else {
        "0.0.0.0:8081"
    }
}

pub fn probe_outbound_ipv4(control_url: &str) -> String {
    let (host, port) = parse_host_port(control_url);
    if host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "::1" {
        return "127.0.0.1".to_string();
    }
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect((host.as_str(), port)).is_ok() {
            if let Ok(local) = sock.local_addr() {
                let ip = local.ip();
                if ip.is_ipv4() && !ip.is_unspecified() {
                    return ip.to_string();
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

fn parse_host_port(url: &str) -> (String, u16) {
    let is_https = url
        .trim_start()
        .to_ascii_lowercase()
        .starts_with("https://");
    let without_scheme = url
        .trim()
        .split_once("://")
        .map(|(_, rest)| rest)
        .unwrap_or_else(|| url.trim());
    let authority = without_scheme
        .split(['/', '?', '#'])
        .next()
        .unwrap_or("")
        .trim();
    let authority = authority
        .rsplit_once('@')
        .map(|(_, h)| h)
        .unwrap_or(authority);
    let default_port = if is_https { 443 } else { 80 };

    if let Some(bracketed) = authority.strip_prefix('[') {
        if let Some((host, rest)) = bracketed.split_once(']') {
            let port = rest
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .unwrap_or(default_port);
            return (host.to_string(), port);
        }
    }
    if let Some((host, port_str)) = authority.rsplit_once(':') {
        if let Ok(port) = port_str.parse::<u16>() {
            return (host.to_string(), port);
        }
    }
    (
        if authority.is_empty() {
            "127.0.0.1".to_string()
        } else {
            authority.to_string()
        },
        default_port,
    )
}

fn extract_port_from_addr(addr: &str) -> u16 {
    addr.rsplit_once(':')
        .and_then(|(_, p)| p.parse::<u16>().ok())
        .unwrap_or(8081)
}

fn default_max_slots() -> i32 {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get() as i32)
        .unwrap_or(4);
    cores.clamp(1, 64)
}

fn str_from_map(map: &Map<String, Value>, key: &str) -> Option<String> {
    map.get(key).and_then(|v| v.as_str()).map(str::to_string)
}

fn is_loopback_socket_addr(raw: &str) -> bool {
    let trimmed = raw.trim();
    if let Ok(sock) = trimmed.parse::<std::net::SocketAddr>() {
        return sock.ip().is_loopback();
    }
    let lower = trimmed.to_ascii_lowercase();
    lower.starts_with("localhost:")
        || lower.starts_with("127.0.0.1:")
        || lower.starts_with("[::1]:")
}

struct ResolvedConfigMaps {
    resolved_node_id: String,
    resolved_control_url: String,
    resolved_listen_addr: String,
    resolved_advertise_endpoint: String,
    resolved_connect_mode: taskflow_proto::AgentConnectMode,
    update_state_dir: PathBuf,
    git_cfg: Map<String, Value>,
    sup_cfg: Map<String, Value>,
    hb_cfg: Map<String, Value>,
    rpc_cfg: Map<String, Value>,
}

fn resolve_config_file_maps(
    comp_cfg: &CompositionConfig,
    opts: &AgentBootstrapOptions,
) -> Result<ResolvedConfigMaps, String> {
    let mut git_cfg = component_map_from_toml(&comp_cfg.initiators, "git-workspace")?;
    let mut sup_cfg = component_map_from_toml(&comp_cfg.modules, "session-supervisor")?;
    let mut hb_cfg = component_map_from_toml(&comp_cfg.modules, "heartbeat-reporter")?;
    let mut rpc_cfg = component_map_from_toml(&comp_cfg.modules, "agent-rpc")?;

    let resolved_connect_mode = match opts.connect_mode.as_deref() {
        Some(raw) => taskflow_proto::AgentConnectMode::parse(raw).ok_or_else(|| {
            format!("invalid --connect-mode '{raw}' (expected tunnel-only, auto, or direct)")
        })?,
        None => match str_from_map(&rpc_cfg, "connect_mode") {
            Some(raw) => taskflow_proto::AgentConnectMode::parse(&raw)
                .ok_or_else(|| format!("invalid [modules.agent-rpc] connect_mode '{raw}'"))?,
            None => taskflow_proto::AgentConnectMode::Auto,
        },
    };
    let is_tunnel_only = resolved_connect_mode == taskflow_proto::AgentConnectMode::TunnelOnly;

    let resolved_control_url = opts
        .control_url
        .as_deref()
        .map(|u| u.trim_end_matches('/').to_string())
        .or_else(|| {
            str_from_map(&hb_cfg, "control_url").map(|u| u.trim_end_matches('/').to_string())
        })
        .or_else(|| {
            str_from_map(&sup_cfg, "control_url").map(|u| u.trim_end_matches('/').to_string())
        })
        .unwrap_or_else(|| "http://127.0.0.1:8080".to_string());
    let cfg_listen_addr = str_from_map(&rpc_cfg, "listen_addr");
    let mut force_tunnel_loopback_listen = false;
    let resolved_listen_addr = if let Some(ref addr) = opts.listen_addr {
        addr.clone()
    } else if is_tunnel_only {
        match cfg_listen_addr.as_deref() {
            Some(existing) if is_loopback_socket_addr(existing) => existing.to_string(),
            Some(existing) => {
                tracing::warn!(
                    old_listen_addr = %existing,
                    "connect_mode=tunnel-only overriding non-loopback [modules.agent-rpc].listen_addr to 127.0.0.1:0"
                );
                force_tunnel_loopback_listen = true;
                "127.0.0.1:0".to_string()
            }
            None => {
                force_tunnel_loopback_listen = true;
                "127.0.0.1:0".to_string()
            }
        }
    } else {
        cfg_listen_addr
            .clone()
            .unwrap_or_else(|| "0.0.0.0:8081".to_string())
    };
    let recompute_advertise = opts.advertise_endpoint.is_none()
        && (opts.listen_addr.is_some() || opts.control_url.is_some());
    let cfg_adv_raw = str_from_map(&hb_cfg, "advertise_endpoint");
    let cfg_has_advertise = cfg_adv_raw.is_some();
    let use_tunnel_endpoint = if is_tunnel_only && opts.advertise_endpoint.is_none() {
        match cfg_adv_raw.as_deref() {
            Some(existing) if taskflow_proto::is_tunnel_endpoint(existing) => true,
            Some(existing) => {
                tracing::warn!(
                    old_advertise_endpoint = %existing,
                    "connect_mode=tunnel-only overriding non-tunnel [modules.heartbeat-reporter].advertise_endpoint to tunnel://<node_id>"
                );
                true
            }
            None => true,
        }
    } else {
        false
    };
    let resolved_node_id = opts
        .node_id
        .as_deref()
        .map(sanitize_node_id)
        .or_else(|| str_from_map(&hb_cfg, "node_id"))
        .or_else(|| str_from_map(&sup_cfg, "node_id"))
        .unwrap_or_else(|| {
            let discriminator = if let Some(ref ep) = opts.advertise_endpoint {
                ep.trim_end_matches('/').to_string()
            } else if use_tunnel_endpoint {
                "tunnel".to_string()
            } else if !recompute_advertise && cfg_has_advertise {
                str_from_map(&hb_cfg, "advertise_endpoint").unwrap_or_else(|| "direct".into())
            } else {
                let ip = probe_outbound_ipv4(&resolved_control_url);
                let port = extract_port_from_addr(&resolved_listen_addr);
                format!("http://{ip}:{port}")
            };
            default_unique_node_id(&detect_hostname(), &discriminator)
        });
    let resolved_advertise_endpoint = if let Some(ref ep) = opts.advertise_endpoint {
        ep.trim_end_matches('/').to_string()
    } else if use_tunnel_endpoint {
        taskflow_proto::tunnel_endpoint_for(&resolved_node_id)
    } else if recompute_advertise || !cfg_has_advertise {
        let ip = probe_outbound_ipv4(&resolved_control_url);
        let port = extract_port_from_addr(&resolved_listen_addr);
        format!("http://{ip}:{port}")
    } else {
        str_from_map(&hb_cfg, "advertise_endpoint")
            .unwrap_or_else(|| "http://127.0.0.1:8081".to_string())
    };
    let update_state_dir = str_from_map(&rpc_cfg, "update_state_dir")
        .filter(|s| !s.trim().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("./data/update-state"));

    if opts.node_id.is_some() || str_from_map(&hb_cfg, "node_id").is_none() {
        hb_cfg.insert("node_id".into(), Value::String(resolved_node_id.clone()));
    }
    if opts.node_id.is_some() || str_from_map(&sup_cfg, "node_id").is_none() {
        sup_cfg.insert("node_id".into(), Value::String(resolved_node_id.clone()));
    }
    if let Some(ref name) = opts.node_name {
        hb_cfg.insert("node_name".into(), Value::String(name.clone()));
    }
    if opts.control_url.is_some() {
        hb_cfg.insert(
            "control_url".into(),
            Value::String(resolved_control_url.clone()),
        );
        sup_cfg.insert(
            "control_url".into(),
            Value::String(resolved_control_url.clone()),
        );
    }
    if opts.listen_addr.is_some() || force_tunnel_loopback_listen || cfg_listen_addr.is_none() {
        rpc_cfg.insert(
            "listen_addr".into(),
            Value::String(resolved_listen_addr.clone()),
        );
    }
    if opts.advertise_endpoint.is_some()
        || recompute_advertise
        || use_tunnel_endpoint
        || !cfg_has_advertise
    {
        hb_cfg.insert(
            "advertise_endpoint".into(),
            Value::String(resolved_advertise_endpoint.clone()),
        );
    }
    rpc_cfg.insert(
        "control_url".into(),
        Value::String(resolved_control_url.clone()),
    );
    rpc_cfg.insert("node_id".into(), Value::String(resolved_node_id.clone()));
    rpc_cfg.insert(
        "connect_mode".into(),
        Value::String(resolved_connect_mode.as_str().to_string()),
    );
    if let Some(ref zone) = opts.zone {
        hb_cfg.insert("zone".into(), Value::String(zone.clone()));
    }
    if let Some(slots) = opts.max_slots {
        hb_cfg.insert("max_slots".into(), Value::Number(slots.into()));
    }
    if let Some(ref ws) = opts.workspace_root {
        git_cfg.insert("workspace_root".into(), Value::String(ws.clone()));
        hb_cfg.insert("workspace_root".into(), Value::String(ws.clone()));
    }
    if let Some(ref tags) = opts.capability_tags {
        hb_cfg.insert(
            "capability_tags".into(),
            Value::Array(tags.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(iv) = opts.interval_secs {
        hb_cfg.insert("interval_secs".into(), Value::Number(iv.into()));
    }
    if let Some(auto_reg) = opts.auto_register {
        hb_cfg.insert("auto_register".into(), Value::Bool(auto_reg));
    }
    if let Some(ref mode) = opts.hosting_mode {
        hb_cfg.insert("hosting_mode".into(), Value::String(mode.clone()));
    }
    if let Some(ref sr) = opts.scratch_root {
        git_cfg.insert("scratch_root".into(), Value::String(sr.clone()));
    }
    if let Some(ref dr) = opts.data_roots {
        let parsed = parse_data_roots_spec(dr);
        if !parsed.is_empty()
            && let Ok(val) = serde_json::to_value(parsed)
        {
            git_cfg.insert("data_roots".into(), val);
        }
    }
    if let Some(ref tok) = opts.cluster_token {
        sup_cfg.insert("cluster_token".into(), Value::String(tok.clone()));
        hb_cfg.insert("cluster_token".into(), Value::String(tok.clone()));
        rpc_cfg.insert("cluster_token".into(), Value::String(tok.clone()));
    } else {
        let non_empty_str = |map: &Map<String, Value>, key: &str| {
            str_from_map(map, key).filter(|s| !s.trim().is_empty())
        };
        if let Some(shared_tok) = non_empty_str(&rpc_cfg, "cluster_token")
            .or_else(|| non_empty_str(&hb_cfg, "cluster_token"))
            .or_else(|| non_empty_str(&sup_cfg, "cluster_token"))
        {
            for map in [&mut sup_cfg, &mut hb_cfg, &mut rpc_cfg] {
                if non_empty_str(map, "cluster_token").is_none() {
                    map.insert("cluster_token".into(), Value::String(shared_tok.clone()));
                }
            }
        }
    }

    Ok(ResolvedConfigMaps {
        resolved_node_id,
        resolved_control_url,
        resolved_listen_addr,
        resolved_advertise_endpoint,
        resolved_connect_mode,
        update_state_dir,
        git_cfg,
        sup_cfg,
        hb_cfg,
        rpc_cfg,
    })
}

pub fn build_agent_runtime_spec(opts: AgentBootstrapOptions) -> Result<AgentRuntimeSpec, String> {
    let fallback_cfg = PathBuf::from("config/agent.toml");
    let config_to_load = if let Some(ref p) = opts.config_path {
        Some(p.clone())
    } else if opts.control_url.is_none() && fallback_cfg.is_file() {
        Some(fallback_cfg)
    } else {
        None
    };

    if let Some(cfg_path) = config_to_load {
        let toml_text = std::fs::read_to_string(&cfg_path).map_err(|e| {
            format!(
                "failed reading agent config {}: {e}",
                cfg_path.to_string_lossy()
            )
        })?;
        let comp_cfg = CompositionConfig::parse(&toml_text)
            .map_err(|e| format!("failed parsing agent config: {e}"))?;
        let resolved = resolve_config_file_maps(&comp_cfg, &opts)?;

        let mut selection = ComponentSelection::new();
        for (id, settings) in &comp_cfg.initiators {
            if settings.enabled {
                let val = if id == "git-workspace" {
                    Value::Object(resolved.git_cfg.clone())
                } else {
                    serde_json::to_value(&settings.config)
                        .map_err(|e| format!("failed serializing initiator {id} config: {e}"))?
                };
                selection.configure(
                    ComponentRef {
                        kind: ComponentKind::Initiator,
                        id: id.clone(),
                    },
                    val,
                );
            }
        }
        for (id, settings) in &comp_cfg.modules {
            if settings.enabled {
                let val = match id.as_str() {
                    "session-supervisor" => Value::Object(resolved.sup_cfg.clone()),
                    "heartbeat-reporter" => Value::Object(resolved.hb_cfg.clone()),
                    "agent-rpc" => Value::Object(resolved.rpc_cfg.clone()),
                    _ => serde_json::to_value(&settings.config)
                        .map_err(|e| format!("failed serializing module {id} config: {e}"))?,
                };
                selection.configure(
                    ComponentRef {
                        kind: ComponentKind::Module,
                        id: id.clone(),
                    },
                    val,
                );
            }
        }

        return Ok(AgentRuntimeSpec {
            app_name: comp_cfg.application.name.clone(),
            selection,
            default_queue_capacity: comp_cfg.messaging.default_queue_capacity,
            per_shard_capacity: comp_cfg.messaging.per_shard_capacity,
            grace_period: comp_cfg.grace_period(),
            resolved_node_id: resolved.resolved_node_id,
            resolved_control_url: resolved.resolved_control_url,
            resolved_listen_addr: resolved.resolved_listen_addr,
            resolved_advertise_endpoint: resolved.resolved_advertise_endpoint,
            resolved_connect_mode: resolved.resolved_connect_mode,
            update_state_dir: resolved.update_state_dir,
        });
    }

    // Zero-config mode: requires `--control-url` or `TASKFLOW_CONTROL_URL`.
    let control_url = opts.control_url.ok_or_else(|| {
        "neither --config nor --control-url (or TASKFLOW_CONTROL_URL) was provided, and default config/agent.toml was not found. Pass --control-url http://<CONTROL_IP>:8080 or --config <PATH>".to_string()
    })?;
    let control_url = control_url.trim_end_matches('/').to_string();

    let connect_mode = match opts.connect_mode.as_deref() {
        Some(raw) => taskflow_proto::AgentConnectMode::parse(raw).ok_or_else(|| {
            format!("invalid --connect-mode '{raw}' (expected tunnel-only, auto, or direct)")
        })?,
        None => taskflow_proto::AgentConnectMode::TunnelOnly,
    };

    let hostname = detect_hostname();
    let wsl_distro = detect_wsl_distro();
    let listen_addr = opts.listen_addr.unwrap_or_else(|| {
        if connect_mode == taskflow_proto::AgentConnectMode::TunnelOnly {
            "127.0.0.1:0".to_string()
        } else {
            default_listen_addr_for_env(wsl_distro.is_some()).to_string()
        }
    });
    let listen_port = extract_port_from_addr(&listen_addr);
    let id_discriminator = if let Some(ref ep) = opts.advertise_endpoint {
        ep.trim_end_matches('/').to_string()
    } else if connect_mode == taskflow_proto::AgentConnectMode::TunnelOnly {
        "tunnel".to_string()
    } else {
        let ip = probe_outbound_ipv4(&control_url);
        format!("http://{ip}:{listen_port}")
    };
    let node_id = opts
        .node_id
        .map(|s| sanitize_node_id(&s))
        .unwrap_or_else(|| default_unique_node_id(&hostname, &id_discriminator));
    let advertise_endpoint = opts
        .advertise_endpoint
        .map(|ep| ep.trim_end_matches('/').to_string())
        .unwrap_or_else(|| {
            if connect_mode == taskflow_proto::AgentConnectMode::TunnelOnly {
                taskflow_proto::tunnel_endpoint_for(&node_id)
            } else {
                let ip = probe_outbound_ipv4(&control_url);
                format!("http://{ip}:{listen_port}")
            }
        });
    let node_name = opts
        .node_name
        .unwrap_or_else(|| format_default_node_name(&hostname, wsl_distro.as_deref()));
    let zone = opts.zone.unwrap_or_else(|| "default".to_string());
    let max_slots = opts.max_slots.unwrap_or_else(default_max_slots).max(1);
    let workspace_root = opts
        .workspace_root
        .unwrap_or_else(|| format!("./data/workspaces/{node_id}"));
    let capability_tags = opts.capability_tags.unwrap_or_else(|| {
        let mut tags = vec![
            "Process".to_string(),
            "Git-Sync".to_string(),
            std::env::consts::OS.to_string(),
        ];
        if wsl_distro.is_some() {
            tags.push("wsl".to_string());
        }
        tags
    });
    let interval_secs = opts.interval_secs.unwrap_or(5).max(1);
    let auto_register = opts.auto_register.unwrap_or(true);

    let data_roots_val = opts
        .data_roots
        .as_deref()
        .map(parse_data_roots_spec)
        .unwrap_or_default();
    let git_val = serde_json::json!({
        "workspace_root": workspace_root,
        "scratch_root": opts.scratch_root,
        "data_roots": data_roots_val,
        "git_user_name": format!("TaskFlow {node_name}"),
        "git_user_email": format!("{node_id}@localhost"),
    });
    let cluster_tok = opts.cluster_token.unwrap_or_default();
    let sup_val = serde_json::json!({
        "node_id": node_id,
        "control_url": control_url,
        "safepoint_interval_secs": 10,
        "cluster_token": cluster_tok,
    });
    let hb_val = serde_json::json!({
        "node_id": node_id,
        "node_name": node_name,
        "advertise_endpoint": advertise_endpoint,
        "zone": zone,
        "capability_tags": capability_tags,
        "max_slots": max_slots,
        "control_url": control_url,
        "interval_secs": interval_secs,
        "auto_register": auto_register,
        "workspace_root": workspace_root,
        "hosting_mode": opts.hosting_mode,
        "cluster_token": cluster_tok,
    });
    let rpc_val = serde_json::json!({
        "listen_addr": listen_addr,
        "cluster_token": cluster_tok,
        "control_url": control_url,
        "node_id": node_id,
        "connect_mode": connect_mode.as_str(),
    });

    let mut selection = ComponentSelection::new();
    selection.configure(ComponentRef::initiator("git-workspace"), git_val);
    selection.configure(ComponentRef::module("session-supervisor"), sup_val);
    selection.configure(ComponentRef::module("heartbeat-reporter"), hb_val);
    selection.configure(ComponentRef::module("agent-rpc"), rpc_val);

    Ok(AgentRuntimeSpec {
        app_name: "taskflow-agent".to_string(),
        selection,
        default_queue_capacity: 128,
        per_shard_capacity: 64,
        grace_period: Duration::from_secs(30),
        resolved_node_id: node_id,
        resolved_control_url: control_url,
        resolved_listen_addr: listen_addr,
        resolved_advertise_endpoint: advertise_endpoint,
        resolved_connect_mode: connect_mode,
        update_state_dir: PathBuf::from("./data/update-state"),
    })
}

fn component_map_from_toml(
    entries: &std::collections::BTreeMap<String, modorch::config::ComponentSettings>,
    key: &str,
) -> Result<Map<String, Value>, String> {
    let Some(settings) = entries.get(key) else {
        return Ok(Map::new());
    };
    let val = serde_json::to_value(&settings.config)
        .map_err(|e| format!("failed serializing {key} config: {e}"))?;
    match val {
        Value::Object(map) => Ok(map),
        _ => Ok(Map::new()),
    }
}

/// Parses `TASKFLOW_DATA_ROOTS` / `--data-roots` as JSON array or comma-separated directory paths.
pub fn parse_data_roots_spec(raw: &str) -> Vec<taskflow_proto::DataRootConfig> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    if trimmed.starts_with('[') {
        match serde_json::from_str::<Vec<taskflow_proto::DataRootConfig>>(trimmed) {
            Ok(list) => {
                return list
                    .into_iter()
                    .filter(|r| !r.path.trim().is_empty())
                    .collect();
            }
            Err(err) => {
                tracing::warn!(
                    error = %err,
                    "failed parsing JSON data_roots spec; ignoring malformed JSON value"
                );
                return Vec::new();
            }
        }
    }
    trimmed
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .enumerate()
        .map(|(idx, path)| taskflow_proto::DataRootConfig {
            path: path.to_string(),
            priority: 100 + (idx as u32) * 10,
            tags: Vec::new(),
            min_free_mb: 2048,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sanitize_node_id_normalizes_hostnames() {
        assert_eq!(sanitize_node_id("WIN_DEV-01.local"), "win-dev-01-local");
        assert_eq!(sanitize_node_id("   "), "node-01");
        assert_eq!(sanitize_node_id("My Host!!"), "my-host");
    }

    #[test]
    fn probe_outbound_ipv4_returns_loopback_for_localhost() {
        assert_eq!(probe_outbound_ipv4("http://127.0.0.1:8080"), "127.0.0.1");
        assert_eq!(probe_outbound_ipv4("http://localhost:19080"), "127.0.0.1");
    }

    #[test]
    fn derive_unique_node_id_disambiguates_duplicate_hostnames_and_wsl() {
        let id_win = derive_unique_node_id(
            "MY-WORKSTATION",
            None,
            "windows|guid-a|http://10.0.0.2:8081",
        );
        let id_vm2 = derive_unique_node_id(
            "MY-WORKSTATION",
            None,
            "windows|guid-b|http://10.0.0.3:8081",
        );
        let id_wsl = derive_unique_node_id(
            "MY-WORKSTATION",
            Some("wsl"),
            "linux|Ubuntu-24.04|mid-1|http://10.0.0.2:8082",
        );
        assert_ne!(id_win, id_vm2);
        assert_ne!(id_win, id_wsl);
        assert!(id_win.starts_with("my-workstation-"));
        assert!(id_wsl.starts_with("my-workstation-wsl-"));
        assert!(id_win.len() <= 32 && id_wsl.len() <= 32);

        let long_host = derive_unique_node_id(
            "very-long-workstation-hostname-with-suffix",
            Some("wsl"),
            "linux|Ubuntu|mid|http://10.0.0.2:8082",
        );
        assert!(long_host.len() <= 32, "got {long_host}");
        assert!(!long_host.contains("--"));
    }

    #[test]
    fn zero_config_bootstrap_derives_expected_fields() {
        let default_spec = build_agent_runtime_spec(AgentBootstrapOptions {
            config_path: None,
            control_url: Some("http://127.0.0.1:19080/".into()),
            node_id: Some("Dev Node 09".into()),
            node_name: Some("Dev Workstation".into()),
            zone: Some("lab-a".into()),
            max_slots: Some(6),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(default_spec.resolved_node_id, "dev-node-09");
        assert_eq!(default_spec.resolved_control_url, "http://127.0.0.1:19080");
        assert_eq!(default_spec.resolved_listen_addr, "127.0.0.1:0");
        assert_eq!(
            default_spec.resolved_advertise_endpoint,
            "tunnel://dev-node-09"
        );
        assert_eq!(
            default_spec.resolved_connect_mode,
            taskflow_proto::AgentConnectMode::TunnelOnly
        );

        let direct_spec = build_agent_runtime_spec(AgentBootstrapOptions {
            config_path: None,
            control_url: Some("http://127.0.0.1:19080".into()),
            node_id: Some("Dev Node 09".into()),
            node_name: Some("Dev Workstation".into()),
            listen_addr: Some("0.0.0.0:19099".into()),
            connect_mode: Some("direct".into()),
            zone: Some("lab-a".into()),
            max_slots: Some(6),
            ..Default::default()
        })
        .unwrap();

        assert_eq!(direct_spec.resolved_node_id, "dev-node-09");
        assert_eq!(direct_spec.resolved_control_url, "http://127.0.0.1:19080");
        assert_eq!(direct_spec.resolved_listen_addr, "0.0.0.0:19099");
        assert_eq!(
            direct_spec.resolved_advertise_endpoint,
            "http://127.0.0.1:19099"
        );
        assert_eq!(
            direct_spec.resolved_connect_mode,
            taskflow_proto::AgentConnectMode::Direct
        );
    }

    #[test]
    fn config_file_without_connect_mode_defaults_to_auto_and_keeps_identity() {
        let toml_text = r#"
[application]
name = "taskflow-agent"
[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "./ws"
[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "legacy-node"
control_url = "http://127.0.0.1:19080"
[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "legacy-node"
control_url = "http://127.0.0.1:19080"
advertise_endpoint = "http://192.168.1.50:8081"
[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "0.0.0.0:8081"
"#;
        let comp_cfg = CompositionConfig::parse(toml_text).unwrap();
        let resolved = resolve_config_file_maps(&comp_cfg, &AgentBootstrapOptions::default())
            .expect("resolve legacy config");
        assert_eq!(
            resolved.resolved_connect_mode,
            taskflow_proto::AgentConnectMode::Auto
        );
        assert_eq!(resolved.resolved_node_id, "legacy-node");
        assert_eq!(resolved.resolved_listen_addr, "0.0.0.0:8081");
        assert_eq!(
            resolved.resolved_advertise_endpoint,
            "http://192.168.1.50:8081"
        );
        assert_eq!(
            str_from_map(&resolved.rpc_cfg, "connect_mode").as_deref(),
            Some("auto")
        );
        assert_eq!(
            str_from_map(&resolved.rpc_cfg, "node_id").as_deref(),
            Some("legacy-node")
        );
        assert_eq!(
            str_from_map(&resolved.rpc_cfg, "control_url").as_deref(),
            Some("http://127.0.0.1:19080")
        );

        let tuned = resolve_config_file_maps(
            &comp_cfg,
            &AgentBootstrapOptions {
                connect_mode: Some("tunnel-only".into()),
                ..Default::default()
            },
        )
        .expect("resolve tunnel-only override");
        assert_eq!(
            tuned.resolved_connect_mode,
            taskflow_proto::AgentConnectMode::TunnelOnly
        );
        assert_eq!(tuned.resolved_node_id, "legacy-node");
        assert_eq!(tuned.resolved_listen_addr, "127.0.0.1:0");
        assert_eq!(tuned.resolved_advertise_endpoint, "tunnel://legacy-node");
    }

    #[test]
    fn config_file_with_cli_overrides_applies_cli_precedence() {
        let dir =
            std::env::temp_dir().join(format!("taskflow-bootstrap-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("agent.toml");
        std::fs::write(
            &cfg_path,
            r#"
[application]
name = "custom-agent"
[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "./old-ws"
[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "old-node"
control_url = "http://127.0.0.1:8080"
[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "old-node"
control_url = "http://127.0.0.1:8080"
advertise_endpoint = "http://127.0.0.1:8081"
[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "0.0.0.0:8081"
"#,
        )
        .unwrap();

        let spec = build_agent_runtime_spec(AgentBootstrapOptions {
            config_path: Some(cfg_path),
            control_url: Some("http://127.0.0.1:19999/".into()),
            node_id: Some("Override Node!".into()),
            listen_addr: Some("0.0.0.0:19991".into()),
            ..Default::default()
        })
        .unwrap();

        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(spec.app_name, "custom-agent");
        assert_eq!(spec.resolved_node_id, "override-node");
        assert_eq!(spec.resolved_control_url, "http://127.0.0.1:19999");
        assert_eq!(spec.resolved_listen_addr, "0.0.0.0:19991");
        assert_eq!(spec.resolved_advertise_endpoint, "http://127.0.0.1:19991");
    }

    #[test]
    fn config_file_without_node_id_propagates_unique_id_to_modules() {
        let toml_text = r#"
[application]
name = "taskflow-agent"
[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "./ws"
[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
control_url = "http://127.0.0.1:19080"
[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
control_url = "http://127.0.0.1:19080"
advertise_endpoint = "http://127.0.0.1:19081"
[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "0.0.0.0:19081"
"#;
        let comp_cfg = CompositionConfig::parse(toml_text).unwrap();
        let resolved = resolve_config_file_maps(&comp_cfg, &AgentBootstrapOptions::default())
            .expect("resolve config maps");

        assert!(!resolved.resolved_node_id.is_empty());
        assert_ne!(resolved.resolved_node_id, "node-01");
        assert_eq!(
            str_from_map(&resolved.hb_cfg, "node_id").as_deref(),
            Some(resolved.resolved_node_id.as_str())
        );
        assert_eq!(
            str_from_map(&resolved.sup_cfg, "node_id").as_deref(),
            Some(resolved.resolved_node_id.as_str())
        );

        let dir = std::env::temp_dir().join(format!(
            "taskflow-bootstrap-no-node-id-{}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("agent.toml");
        std::fs::write(&cfg_path, toml_text).unwrap();

        let spec = build_agent_runtime_spec(AgentBootstrapOptions {
            config_path: Some(cfg_path),
            ..Default::default()
        })
        .unwrap();
        let _ = std::fs::remove_dir_all(&dir);
        assert_eq!(spec.resolved_node_id, resolved.resolved_node_id);
    }

    #[test]
    fn default_listen_addr_prefers_8082_on_wsl() {
        assert_eq!(default_listen_addr_for_env(false), "0.0.0.0:8081");
        assert_eq!(default_listen_addr_for_env(true), "0.0.0.0:8082");
    }

    #[test]
    fn toml_tunnel_only_overrides_non_loopback_and_propagates_cluster_token() {
        let toml_text = r#"
[application]
name = "taskflow-agent"
[initiators.git-workspace]
enabled = true
[initiators.git-workspace.config]
workspace_root = "./ws"
[modules.session-supervisor]
enabled = true
[modules.session-supervisor.config]
node_id = "tun-node"
control_url = "http://127.0.0.1:19080"
[modules.heartbeat-reporter]
enabled = true
[modules.heartbeat-reporter.config]
node_id = "tun-node"
control_url = "http://127.0.0.1:19080"
advertise_endpoint = "http://10.0.0.5:8081"
cluster_token = "tok-shared-from-hb"
[modules.agent-rpc]
enabled = true
[modules.agent-rpc.config]
listen_addr = "0.0.0.0:8081"
connect_mode = "tunnel-only"
"#;
        let comp_cfg = CompositionConfig::parse(toml_text).unwrap();
        let resolved = resolve_config_file_maps(&comp_cfg, &AgentBootstrapOptions::default())
            .expect("resolve config");
        assert_eq!(
            resolved.resolved_connect_mode,
            taskflow_proto::AgentConnectMode::TunnelOnly
        );
        assert_eq!(resolved.resolved_listen_addr, "127.0.0.1:0");
        assert_eq!(resolved.resolved_advertise_endpoint, "tunnel://tun-node");
        assert_eq!(
            str_from_map(&resolved.rpc_cfg, "listen_addr").as_deref(),
            Some("127.0.0.1:0")
        );
        assert_eq!(
            str_from_map(&resolved.hb_cfg, "advertise_endpoint").as_deref(),
            Some("tunnel://tun-node")
        );
        assert_eq!(
            str_from_map(&resolved.rpc_cfg, "cluster_token").as_deref(),
            Some("tok-shared-from-hb")
        );
        assert_eq!(
            str_from_map(&resolved.sup_cfg, "cluster_token").as_deref(),
            Some("tok-shared-from-hb")
        );
    }
}
