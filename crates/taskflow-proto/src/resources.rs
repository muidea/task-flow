use crate::error::{TaskFlowError, TaskFlowResult};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CredentialKind {
    Password,
    ApiToken,
    SshKey,
    KvSecret,
}

impl CredentialKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Password => "PASSWORD",
            Self::ApiToken => "API_TOKEN",
            Self::SshKey => "SSH_KEY",
            Self::KvSecret => "KV_SECRET",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "PASSWORD" => Some(Self::Password),
            "API_TOKEN" => Some(Self::ApiToken),
            "SSH_KEY" => Some(Self::SshKey),
            "KV_SECRET" => Some(Self::KvSecret),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialSummary {
    pub credential_id: String,
    pub name: String,
    pub kind: CredentialKind,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub masked_preview: String,
    #[serde(default)]
    pub header_name: Option<String>,
    #[serde(default)]
    pub scheme: Option<String>,
    pub revision: i64,
    #[serde(default)]
    pub reference_count: u64,
    pub created_at: String,
    pub updated_at: String,
    #[serde(default)]
    pub rotated_at: Option<String>,
}

fn default_token_scheme() -> String {
    "Bearer".to_string()
}

fn default_auth_header() -> String {
    "Authorization".to_string()
}

/// Write-only secret payload accepted on creation/rotation; NEVER returned in GET responses.
#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CredentialSecretPayload {
    Password {
        username: String,
        password: String,
    },
    ApiToken {
        token: String,
        #[serde(default = "default_token_scheme")]
        scheme: String,
        #[serde(default = "default_auth_header")]
        header_name: String,
        #[serde(default)]
        endpoint_hint: Option<String>,
    },
    SshKey {
        username: String,
        private_key: String,
        #[serde(default)]
        passphrase: Option<String>,
    },
    KvSecret {
        entries: BTreeMap<String, String>,
    },
}

impl std::fmt::Debug for CredentialSecretPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Password { username, .. } => f
                .debug_struct("Password")
                .field("username", username)
                .field("password", &"[REDACTED]")
                .finish(),
            Self::ApiToken {
                scheme,
                header_name,
                endpoint_hint,
                ..
            } => f
                .debug_struct("ApiToken")
                .field("token", &"[REDACTED]")
                .field("scheme", scheme)
                .field("header_name", header_name)
                .field("endpoint_hint", endpoint_hint)
                .finish(),
            Self::SshKey {
                username,
                passphrase,
                ..
            } => f
                .debug_struct("SshKey")
                .field("username", username)
                .field("private_key", &"[REDACTED]")
                .field("passphrase", &passphrase.as_ref().map(|_| "[REDACTED]"))
                .finish(),
            Self::KvSecret { entries } => f
                .debug_struct("KvSecret")
                .field("keys", &entries.keys().collect::<Vec<_>>())
                .finish(),
        }
    }
}

fn mask_tail(raw: &str) -> String {
    let trimmed = raw.trim();
    let chars: Vec<char> = trimmed.chars().collect();
    if chars.len() < 8 {
        "****".to_string()
    } else {
        let tail: String = chars[chars.len() - 4..].iter().collect();
        format!("****{tail}")
    }
}

impl CredentialSecretPayload {
    pub fn kind(&self) -> CredentialKind {
        match self {
            Self::Password { .. } => CredentialKind::Password,
            Self::ApiToken { .. } => CredentialKind::ApiToken,
            Self::SshKey { .. } => CredentialKind::SshKey,
            Self::KvSecret { .. } => CredentialKind::KvSecret,
        }
    }

    pub fn header_name(&self) -> Option<String> {
        match self {
            Self::ApiToken { header_name, .. } => {
                let h = header_name.trim();
                (!h.is_empty()).then(|| h.to_string())
            }
            _ => None,
        }
    }

    pub fn scheme(&self) -> Option<String> {
        match self {
            Self::ApiToken { scheme, .. } => {
                let s = scheme.trim();
                (!s.is_empty()).then(|| s.to_string())
            }
            _ => None,
        }
    }

    pub fn masked_preview(&self) -> String {
        match self {
            Self::Password { username, password } => {
                format!("user: {} | {}", username.trim(), mask_tail(password))
            }
            Self::ApiToken { token, scheme, .. } => {
                let sch = if scheme.trim().is_empty() {
                    "Bearer"
                } else {
                    scheme.trim()
                };
                format!("{sch} · {}", mask_tail(token))
            }
            Self::SshKey {
                username,
                private_key,
                ..
            } => {
                format!(
                    "user: {} | SSH key ({} bytes)",
                    username.trim(),
                    private_key.len()
                )
            }
            Self::KvSecret { entries } => {
                let keys: Vec<&str> = entries.keys().map(String::as_str).take(3).collect();
                let suffix = if entries.len() > 3 { ", ..." } else { "" };
                format!("{} keys: {}{}", entries.len(), keys.join(", "), suffix)
            }
        }
    }

    pub fn validate(&self) -> TaskFlowResult<()> {
        match self {
            Self::Password { username, password } => {
                validate_credential_username(username)?;
                if password.is_empty() || contains_control_chars(password) {
                    return Err(TaskFlowError::InvalidRequest(
                        "password credential password cannot be empty or contain illegal control characters".into(),
                    ));
                }
                if password.len() > MAX_CREDENTIAL_SECRET_BYTES {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "password credential password exceeds max length ({MAX_CREDENTIAL_SECRET_BYTES} bytes)"
                    )));
                }
            }
            Self::ApiToken {
                token,
                scheme,
                header_name,
                endpoint_hint,
            } => {
                if token.trim().is_empty() || contains_control_chars(token) {
                    return Err(TaskFlowError::InvalidRequest(
                        "api_token token cannot be empty or contain illegal control characters"
                            .into(),
                    ));
                }
                if token.len() > MAX_CREDENTIAL_SECRET_BYTES {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "api_token token exceeds max length ({MAX_CREDENTIAL_SECRET_BYTES} bytes)"
                    )));
                }
                if contains_control_chars(scheme) || contains_control_chars(header_name) {
                    return Err(TaskFlowError::InvalidRequest(
                        "api_token scheme/header_name cannot contain illegal control characters"
                            .into(),
                    ));
                }
                let sch = scheme.trim();
                let hdr = header_name.trim();
                if sch.is_empty()
                    || sch.chars().count() > 64
                    || sch.chars().any(char::is_whitespace)
                    || contains_control_chars(sch)
                {
                    return Err(TaskFlowError::InvalidRequest(
                        "api_token scheme is invalid".into(),
                    ));
                }
                if hdr.is_empty()
                    || hdr.chars().count() > 128
                    || hdr.contains(':')
                    || hdr.chars().any(char::is_whitespace)
                    || contains_control_chars(hdr)
                {
                    return Err(TaskFlowError::InvalidRequest(
                        "api_token header_name is invalid".into(),
                    ));
                }
                if let Some(ep) = endpoint_hint {
                    if contains_control_chars(ep) {
                        return Err(TaskFlowError::InvalidRequest(
                            "api_token endpoint_hint cannot contain illegal control characters"
                                .into(),
                        ));
                    }
                    if ep.trim().chars().count() > 1024 {
                        return Err(TaskFlowError::InvalidRequest(
                            "api_token endpoint_hint must be at most 1024 characters".into(),
                        ));
                    }
                }
            }
            Self::SshKey {
                username,
                private_key,
                passphrase,
            } => {
                validate_ssh_username(username)?;
                if private_key.trim().is_empty()
                    || contains_illegal_multiline_control_chars(private_key)
                {
                    return Err(TaskFlowError::InvalidRequest(
                        "ssh_key private_key cannot be empty or contain illegal control characters"
                            .into(),
                    ));
                }
                if private_key.len() > MAX_CREDENTIAL_SECRET_BYTES {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "ssh_key private_key exceeds max length ({MAX_CREDENTIAL_SECRET_BYTES} bytes)"
                    )));
                }
                if let Some(pp) = passphrase {
                    if contains_control_chars(pp) {
                        return Err(TaskFlowError::InvalidRequest(
                            "ssh_key passphrase cannot contain illegal control characters".into(),
                        ));
                    }
                    if pp.len() > MAX_CREDENTIAL_SECRET_BYTES {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "ssh_key passphrase exceeds max length ({MAX_CREDENTIAL_SECRET_BYTES} bytes)"
                        )));
                    }
                }
            }
            Self::KvSecret { entries } => {
                if entries.is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "kv_secret entries cannot be empty".into(),
                    ));
                }
                if entries.len() > MAX_CREDENTIAL_KV_ENTRIES {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "kv_secret entries exceed max count ({MAX_CREDENTIAL_KV_ENTRIES})"
                    )));
                }
                let mut normalized_seen = std::collections::HashSet::new();
                for (k, v) in entries {
                    validate_kv_key(k, "kv_secret key")?;
                    let norm = derive_kv_env_segment(k);
                    if !normalized_seen.insert(norm.clone()) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "kv_secret keys collide after env normalization at '{norm}'"
                        )));
                    }
                    if v.is_empty() || contains_illegal_multiline_control_chars(v) {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "kv_secret value for key '{k}' cannot be empty or contain illegal control characters"
                        )));
                    }
                    if v.len() > MAX_CREDENTIAL_SECRET_BYTES {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "kv_secret value for key '{k}' exceeds max length ({MAX_CREDENTIAL_SECRET_BYTES} bytes)"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedResourceKind {
    Server,
    Endpoint,
    KvConfig,
}

impl SharedResourceKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Server => "SERVER",
            Self::Endpoint => "ENDPOINT",
            Self::KvConfig => "KV_CONFIG",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "SERVER" => Some(Self::Server),
            "ENDPOINT" => Some(Self::Endpoint),
            "KV_CONFIG" => Some(Self::KvConfig),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ResourceCredentialSlot {
    pub role: String,
    pub credential_id: String,
    #[serde(default)]
    pub note: String,
}

fn default_ssh_port() -> u16 {
    22
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SharedResourceSpec {
    Server {
        host: String,
        #[serde(default = "default_ssh_port")]
        port: u16,
        #[serde(default)]
        os_family: Option<String>,
        #[serde(default)]
        arch: Option<String>,
        #[serde(default)]
        environment: Option<String>,
        #[serde(default)]
        bastion_resource_id: Option<String>,
        #[serde(default)]
        credential_slots: Vec<ResourceCredentialSlot>,
        #[serde(default)]
        extra_meta: BTreeMap<String, String>,
    },
    Endpoint {
        protocol: String,
        endpoint_url: String,
        #[serde(default)]
        environment: Option<String>,
        #[serde(default)]
        credential_slots: Vec<ResourceCredentialSlot>,
        #[serde(default)]
        extra_meta: BTreeMap<String, String>,
    },
    KvConfig {
        #[serde(default)]
        entries: BTreeMap<String, String>,
    },
}

impl SharedResourceSpec {
    pub fn kind(&self) -> SharedResourceKind {
        match self {
            Self::Server { .. } => SharedResourceKind::Server,
            Self::Endpoint { .. } => SharedResourceKind::Endpoint,
            Self::KvConfig { .. } => SharedResourceKind::KvConfig,
        }
    }

    pub fn credential_slots(&self) -> &[ResourceCredentialSlot] {
        match self {
            Self::Server {
                credential_slots, ..
            }
            | Self::Endpoint {
                credential_slots, ..
            } => credential_slots,
            Self::KvConfig { .. } => &[],
        }
    }

    pub fn bastion_resource_id(&self) -> Option<&str> {
        match self {
            Self::Server {
                bastion_resource_id,
                ..
            } => bastion_resource_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty()),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedResource {
    pub resource_id: String,
    pub name: String,
    pub default_alias: String,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub spec: SharedResourceSpec,
    pub revision: i64,
    #[serde(default)]
    pub bound_workspace_count: u64,
    #[serde(default)]
    pub system_reference_count: u64,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ResourceBindingTarget {
    DirectResource {
        resource_id: String,
        #[serde(default)]
        alias_override: Option<String>,
        #[serde(default)]
        env_aliases: BTreeMap<String, String>,
    },
    DirectCredential {
        credential_id: String,
        alias: String,
        #[serde(default)]
        env_aliases: BTreeMap<String, String>,
    },
    ResourceSelector {
        #[serde(default)]
        owner_group: Option<String>,
        #[serde(default)]
        required_tags: Vec<String>,
        #[serde(default)]
        kinds: Vec<SharedResourceKind>,
        #[serde(default)]
        alias_prefix: Option<String>,
    },
}

impl ResourceBindingTarget {
    pub fn mode_str(&self) -> &'static str {
        match self {
            Self::DirectResource { .. } => "DIRECT_RESOURCE",
            Self::DirectCredential { .. } => "DIRECT_CREDENTIAL",
            Self::ResourceSelector { .. } => "RESOURCE_SELECTOR",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceResourceBinding {
    pub binding_id: String,
    pub workspace_id: String,
    pub target: ResourceBindingTarget,
    #[serde(default)]
    pub read_only_notice: Option<String>,
    pub created_at: String,
    pub updated_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceResourceBindingInput {
    #[serde(default)]
    pub binding_id: Option<String>,
    pub target: ResourceBindingTarget,
    #[serde(default)]
    pub read_only_notice: Option<String>,
}

// ============================================================
// Control HTTP Requests / Responses
// ============================================================

fn default_group() -> String {
    "default".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateCredentialRequest {
    #[serde(default)]
    pub credential_id: Option<String>,
    pub name: String,
    #[serde(default = "default_group")]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub payload: CredentialSecretPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchCredentialRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RotateCredentialRequest {
    pub payload: CredentialSecretPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct CredentialListQuery {
    pub kind: Option<String>,
    pub group: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialReferenceItem {
    pub target_kind: String, // "SHARED_RESOURCE" | "WORKSPACE_BINDING" | "WORKSPACE_GIT" | "WORKSPACE_PDS"
    pub target_id: String,
    pub target_name: String,
    #[serde(default)]
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CredentialReferencesResponse {
    pub credential_id: String,
    pub reference_count: u64,
    pub references: Vec<CredentialReferenceItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RotateCredentialResponse {
    pub credential: CredentialSummary,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    pub dispatched_count: usize,
    pub pending_sync_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CreateSharedResourceRequest {
    #[serde(default)]
    pub resource_id: Option<String>,
    pub name: String,
    pub default_alias: String,
    #[serde(default = "default_group")]
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub description: String,
    pub spec: SharedResourceSpec,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PatchSharedResourceRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub default_alias: Option<String>,
    #[serde(default)]
    pub owner_group: Option<String>,
    #[serde(default)]
    pub tags: Option<Vec<String>>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub spec: Option<SharedResourceSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SharedResourceListQuery {
    pub kind: Option<String>,
    pub group: Option<String>,
    pub tag: Option<String>,
    pub q: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedResourceReferenceItem {
    pub target_kind: String, // "WORKSPACE_DIRECT" | "WORKSPACE_SELECTOR" | "SERVER_BASTION"
    pub target_id: String,
    pub target_name: String,
    #[serde(default)]
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedResourceReferencesResponse {
    pub resource_id: String,
    pub direct_reference_count: u64,
    pub selector_match_count: u64,
    pub references: Vec<SharedResourceReferenceItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedResourceMutationResponse {
    pub resource: SharedResource,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    pub dispatched_count: usize,
    pub pending_sync_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DeleteSharedResourceResponse {
    pub deleted: bool,
    pub resource_id: String,
    #[serde(default)]
    pub affected_workspace_ids: Vec<String>,
    pub dispatched_count: usize,
    pub pending_sync_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PutWorkspaceResourcesRequest {
    #[serde(default)]
    pub bindings: Vec<WorkspaceResourceBindingInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PreviewWorkspaceResourcesRequest {
    #[serde(default)]
    pub bindings: Vec<WorkspaceResourceBindingInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct SyncWorkspaceResourcesApiRequest {
    #[serde(default)]
    pub force: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedSlotRefView {
    pub role: String,
    pub credential_id: String,
    pub credential_name: String,
    pub kind: CredentialKind,
    pub masked_preview: String,
    #[serde(default)]
    pub env_vars: Vec<String>,
    #[serde(default)]
    pub note: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedServerView {
    pub resource_id: String,
    pub name: String,
    pub alias: String,
    pub host: String,
    pub port: u16,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub environment: Option<String>,
    #[serde(default)]
    pub os_family: Option<String>,
    #[serde(default)]
    pub bastion_alias: Option<String>,
    pub source_mode: String, // "DIRECT_RESOURCE" | "RESOURCE_SELECTOR" | "BASTION_AUTO"
    #[serde(default)]
    pub slots: Vec<ResolvedSlotRefView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedEndpointView {
    pub resource_id: String,
    pub name: String,
    pub alias: String,
    pub protocol: String,
    pub endpoint_url: String,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    #[serde(default)]
    pub environment: Option<String>,
    pub source_mode: String,
    #[serde(default)]
    pub slots: Vec<ResolvedSlotRefView>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedDirectCredentialView {
    pub credential_id: String,
    pub name: String,
    pub alias: String,
    pub kind: CredentialKind,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub masked_preview: String,
    #[serde(default)]
    pub header_name: Option<String>,
    #[serde(default)]
    pub scheme: Option<String>,
    #[serde(default)]
    pub env_vars: Vec<String>,
    #[serde(default)]
    pub env_aliases: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedKvConfigView {
    pub resource_id: String,
    pub name: String,
    pub alias: String,
    pub owner_group: String,
    #[serde(default)]
    pub tags: Vec<String>,
    pub source_mode: String,
    #[serde(default)]
    pub entries: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResolvedEnvVarView {
    pub name: String,
    pub source_kind: String, // "SERVER" | "ENDPOINT" | "CREDENTIAL" | "KV_CONFIG" | "INDEX"
    pub source_alias: String,
    pub sensitive: bool,
    pub is_custom_alias: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResourceConflictDetail {
    pub kind: String, // "ALIAS_COLLISION" | "ENV_ALIAS_COLLISION" | "RESERVED_ENV_NAME" | "MISSING_TARGET" | "INVALID_ALIAS"
    pub key: String,
    #[serde(default)]
    pub sources: Vec<String>,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkspaceResourcesView {
    pub workspace_id: String,
    #[serde(default)]
    pub bindings: Vec<WorkspaceResourceBinding>,
    #[serde(default)]
    pub servers: Vec<ResolvedServerView>,
    #[serde(default)]
    pub endpoints: Vec<ResolvedEndpointView>,
    #[serde(default)]
    pub credentials: Vec<ResolvedDirectCredentialView>,
    #[serde(default)]
    pub kv_configs: Vec<ResolvedKvConfigView>,
    #[serde(default)]
    pub env_vars: Vec<ResolvedEnvVarView>,
    #[serde(default)]
    pub conflicts: Vec<ResourceConflictDetail>,
    #[serde(default)]
    pub notes: Vec<String>,
    pub resources_json_preview: Value,
    pub ssh_config_preview: String,
    #[serde(default)]
    pub resource_bundle_digest: Option<String>,
    #[serde(default)]
    pub node_synced_resource_digest: Option<String>,
    #[serde(default)]
    pub pending_sync: bool,
    #[serde(default)]
    pub dispatched: bool,
}

// ============================================================
// Agent Internal RPC Payload
// ============================================================

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResolvedSecretEntry {
    pub alias: String,
    pub value: String,
}

impl std::fmt::Debug for ResolvedSecretEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedSecretEntry")
            .field("alias", &self.alias)
            .field("value", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ResolvedSshKeyMaterial {
    pub file_name: String,
    pub private_key: String,
    #[serde(default)]
    pub passphrase: Option<String>,
}

impl std::fmt::Debug for ResolvedSshKeyMaterial {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolvedSshKeyMaterial")
            .field("file_name", &self.file_name)
            .field("private_key", &"[REDACTED]")
            .field(
                "passphrase",
                &self.passphrase.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct ResolvedWorkspaceResourcesPayload {
    pub workspace_id: String,
    #[serde(default)]
    pub bundle_digest: Option<String>,
    pub resources_manifest: Value,
    #[serde(default)]
    pub ssh_config: String,
    #[serde(default)]
    pub ssh_keys: Vec<ResolvedSshKeyMaterial>,
    #[serde(default)]
    pub env_vars: BTreeMap<String, String>,
    #[serde(default)]
    pub managed_env_keys: Vec<String>,
    #[serde(default)]
    pub redaction_secrets: Vec<ResolvedSecretEntry>,
    #[serde(default)]
    pub acp_llm_env_vars: BTreeMap<String, String>,
    #[serde(default)]
    pub review_acp_llm_env_vars: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub acp_llm_provider_injection: Option<WorkOrchProviderInjectionBundle>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub review_acp_llm_provider_injection: Option<WorkOrchProviderInjectionBundle>,
}

impl std::fmt::Debug for ResolvedWorkspaceResourcesPayload {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let inject_names: Vec<&str> = self
            .acp_llm_provider_injection
            .as_ref()
            .map(|b| b.providers.iter().map(|p| p.name.as_str()).collect())
            .unwrap_or_default();
        let review_inject_names: Vec<&str> = self
            .review_acp_llm_provider_injection
            .as_ref()
            .map(|b| b.providers.iter().map(|p| p.name.as_str()).collect())
            .unwrap_or_default();
        f.debug_struct("ResolvedWorkspaceResourcesPayload")
            .field("workspace_id", &self.workspace_id)
            .field("bundle_digest", &self.bundle_digest)
            .field("ssh_key_count", &self.ssh_keys.len())
            .field("env_var_count", &self.env_vars.len())
            .field("redaction_secret_count", &self.redaction_secrets.len())
            .field(
                "acp_llm_env_var_keys",
                &self.acp_llm_env_vars.keys().collect::<Vec<_>>(),
            )
            .field(
                "review_acp_llm_env_var_keys",
                &self.review_acp_llm_env_vars.keys().collect::<Vec<_>>(),
            )
            .field("acp_llm_provider_injection_names", &inject_names)
            .field(
                "review_acp_llm_provider_injection_names",
                &review_inject_names,
            )
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceResourcesRequest {
    pub workspace_id: String,
    #[serde(default)]
    pub work_dir: Option<String>,
    pub epoch: i64,
    pub instance_token: String,
    pub payload: ResolvedWorkspaceResourcesPayload,
}

impl std::fmt::Debug for SyncWorkspaceResourcesRequest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncWorkspaceResourcesRequest")
            .field("workspace_id", &self.workspace_id)
            .field("work_dir", &self.work_dir)
            .field("epoch", &self.epoch)
            .field("payload", &self.payload)
            .finish()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncWorkspaceResourcesResponse {
    pub workspace_id: String,
    pub epoch: i64,
    #[serde(default)]
    pub synced_resource_digest: Option<String>,
    #[serde(default)]
    pub materialized_files: Vec<String>,
    #[serde(default)]
    pub redactor_rule_count: usize,
}

// ============================================================
// Validators & Helpers
// ============================================================

pub fn normalize_env_segment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut prev_underscore = false;
    for ch in raw.chars() {
        let up = ch.to_ascii_uppercase();
        if up.is_ascii_alphanumeric() {
            out.push(up);
            prev_underscore = false;
        } else if !prev_underscore && !out.is_empty() {
            out.push('_');
            prev_underscore = true;
        }
    }
    while out.ends_with('_') {
        out.pop();
    }
    out
}

/// Derives a deterministic POSIX/Windows-safe uppercase env segment for `KV_SECRET` / `KV_CONFIG` keys.
/// Pure ASCII keys with at least one ASCII alphanumeric char preserve `normalize_env_segment` verbatim.
/// Non-ASCII (e.g. Chinese) or symbol-only keys use/append an 8-hex SHA-256 prefix over the
/// ASCII-uppercased trimmed key so distinct keys (e.g. `数据库_1` vs `缓存_1`) never collide.
pub fn derive_kv_env_segment(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let ascii_norm = normalize_env_segment(trimmed);
    if trimmed.is_ascii() && !ascii_norm.is_empty() {
        return ascii_norm;
    }
    let digest = Sha256::digest(trimmed.to_ascii_uppercase().as_bytes());
    let hash8 = format!(
        "{:02X}{:02X}{:02X}{:02X}",
        digest[0], digest[1], digest[2], digest[3]
    );
    if ascii_norm.is_empty() {
        format!("K_{hash8}")
    } else {
        format!("{ascii_norm}_U{hash8}")
    }
}

pub const MAX_CREDENTIAL_NAME_CHARS: usize = 160;
pub const MAX_CREDENTIAL_GROUP_CHARS: usize = 128;
pub const MAX_CREDENTIAL_TAG_CHARS: usize = 64;
pub const MAX_CREDENTIAL_DESCRIPTION_CHARS: usize = 1024;
pub const MAX_CREDENTIAL_USERNAME_CHARS: usize = 256;
pub const MAX_CREDENTIAL_SECRET_BYTES: usize = 64 * 1024;
pub const MAX_CREDENTIAL_KV_ENTRIES: usize = 128;
pub const MAX_CREDENTIAL_KV_KEY_CHARS: usize = 64;

/// Validates `KV_SECRET` / `KV_CONFIG` key names: allows printable Unicode (including Chinese)
/// and symbols, forbids illegal control characters, and caps length by Unicode scalar count.
pub fn validate_kv_key(raw: &str, label: &str) -> TaskFlowResult<()> {
    if contains_control_chars(raw) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} cannot contain illegal control characters"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CREDENTIAL_KV_KEY_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must be 1..={MAX_CREDENTIAL_KV_KEY_CHARS} chars"
        )));
    }
    Ok(())
}

fn contains_control_chars(raw: &str) -> bool {
    raw.chars().any(char::is_control)
}

fn contains_illegal_multiline_control_chars(raw: &str) -> bool {
    raw.chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
}

/// Validates credential metadata fields (allows printable special characters and Unicode;
/// blocks illegal control characters and enforces length caps).
pub fn validate_credential_metadata(
    name: &str,
    owner_group: &str,
    tags: &[String],
    description: &str,
) -> TaskFlowResult<()> {
    if contains_control_chars(name) {
        return Err(TaskFlowError::InvalidRequest(
            "credential name cannot contain illegal control characters".into(),
        ));
    }
    let clean_name = name.trim();
    if clean_name.is_empty() || clean_name.chars().count() > MAX_CREDENTIAL_NAME_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential name must be 1..={MAX_CREDENTIAL_NAME_CHARS} characters"
        )));
    }
    if contains_control_chars(owner_group) {
        return Err(TaskFlowError::InvalidRequest(
            "credential owner_group cannot contain illegal control characters".into(),
        ));
    }
    if owner_group.trim().chars().count() > MAX_CREDENTIAL_GROUP_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential owner_group must be at most {MAX_CREDENTIAL_GROUP_CHARS} characters"
        )));
    }
    for tag in tags {
        if contains_control_chars(tag) {
            return Err(TaskFlowError::InvalidRequest(
                "credential tag cannot contain illegal control characters".into(),
            ));
        }
        if tag.trim().chars().count() > MAX_CREDENTIAL_TAG_CHARS {
            return Err(TaskFlowError::InvalidRequest(format!(
                "credential tag must be at most {MAX_CREDENTIAL_TAG_CHARS} characters"
            )));
        }
    }
    if contains_illegal_multiline_control_chars(description) {
        return Err(TaskFlowError::InvalidRequest(
            "credential description cannot contain illegal control characters".into(),
        ));
    }
    if description.trim().chars().count() > MAX_CREDENTIAL_DESCRIPTION_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential description must be at most {MAX_CREDENTIAL_DESCRIPTION_CHARS} characters"
        )));
    }
    Ok(())
}

/// Validates user-supplied entity IDs (`credential_id` / `resource_id`) for URL path safety.
pub fn validate_entity_id(id: &str, label: &str) -> TaskFlowResult<()> {
    let trimmed = id.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must be 1..=64 characters"
        )));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} cannot be empty"
        )));
    };
    if !first.is_ascii_alphanumeric() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must start with an ASCII letter or digit"
        )));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' may only contain ASCII letters, digits, '.', '_', '-'"
        )));
    }
    Ok(())
}

/// Validates `Server.host` against OpenSSH config directive injection, whitespace, and control chars.
pub fn validate_server_host(host: &str) -> TaskFlowResult<()> {
    let trimmed = host.trim();
    if trimmed.is_empty() || trimmed.len() > 253 {
        return Err(TaskFlowError::InvalidRequest(
            "server host must be 1..=253 characters".into(),
        ));
    }
    if trimmed.starts_with('-')
        || trimmed.chars().any(|c| {
            c.is_control() || c.is_whitespace() || matches!(c, '"' | '\'' | '#' | '%' | ';' | '\\')
        })
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "server host '{}' contains forbidden characters",
            trimmed
        )));
    }
    let inner = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if inner.is_empty()
        || !inner
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | ':'))
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "server host '{}' is not a valid hostname or IP address",
            trimmed
        )));
    }
    Ok(())
}

/// Validates general vault credential usernames (e.g. `PASSWORD` credentials).
/// Allows all printable special characters, spaces, quotes, backslashes, `$`, and Unicode;
/// only rejects illegal control characters, empty values, and excessive lengths.
pub fn validate_credential_username(username: &str) -> TaskFlowResult<()> {
    if contains_control_chars(username) {
        return Err(TaskFlowError::InvalidRequest(
            "credential username cannot contain illegal control characters".into(),
        ));
    }
    let trimmed = username.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CREDENTIAL_USERNAME_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential username must be 1..={MAX_CREDENTIAL_USERNAME_CHARS} characters"
        )));
    }
    Ok(())
}

/// Validates usernames used in OpenSSH `ssh/config` `User` directives (`SSH_KEY` and `SERVER` `ssh` slot).
/// Allows domain backslashes (`CORP\ops`), standalone `$` (`ops$1`), `@`, `+`, `:`, `.`, `_`, non-leading `-`,
/// and Unicode, while blocking control chars, whitespace, leading `-`, command substitution `$(`, and OpenSSH delimiters.
pub fn validate_ssh_username(username: &str) -> TaskFlowResult<()> {
    if contains_control_chars(username) {
        return Err(TaskFlowError::InvalidRequest(
            "ssh username cannot contain illegal control characters".into(),
        ));
    }
    let trimmed = username.trim();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_CREDENTIAL_USERNAME_CHARS {
        return Err(TaskFlowError::InvalidRequest(format!(
            "ssh username must be 1..={MAX_CREDENTIAL_USERNAME_CHARS} characters"
        )));
    }
    if trimmed.starts_with('-')
        || trimmed.contains("$(")
        || trimmed
            .chars()
            .any(|c| c.is_whitespace() || matches!(c, '"' | '\'' | '#' | '%' | '|' | ';' | '`'))
    {
        return Err(TaskFlowError::InvalidRequest(
            "ssh username contains characters unsafe for OpenSSH config".into(),
        ));
    }
    Ok(())
}

/// Resource / credential binding alias: `^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$` (forbids `..` and trailing `.`).
pub fn validate_resource_alias(alias: &str) -> TaskFlowResult<()> {
    validate_resource_alias_inner(alias, "resource alias", false)
}

/// Resource selector alias prefix: same as [`validate_resource_alias`], except trailing `.` is allowed (e.g. `prod.`).
pub fn validate_resource_alias_prefix(prefix: &str) -> TaskFlowResult<()> {
    validate_resource_alias_inner(prefix, "resource alias prefix", true)
}

fn validate_resource_alias_inner(
    raw: &str,
    label: &str,
    allow_trailing_dot: bool,
) -> TaskFlowResult<()> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 64 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must be 1..=64 characters"
        )));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} cannot be empty"
        )));
    };
    if !first.is_ascii_alphanumeric() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' must start with an ASCII letter or digit"
        )));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' may only contain ASCII letters, digits, '.', '_', and '-'"
        )));
    }
    if trimmed.contains("..") {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' cannot contain consecutive dots ('..')"
        )));
    }
    if !allow_trailing_dot && trimmed.ends_with('.') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "{label} '{trimmed}' cannot end with '.'"
        )));
    }
    Ok(())
}

/// Slot role identifier: `^[a-z][a-z0-9_]{0,31}$`.
pub fn validate_slot_role(role: &str) -> TaskFlowResult<()> {
    let trimmed = role.trim();
    if trimmed.is_empty() || trimmed.len() > 32 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential slot role '{trimmed}' must be 1..=32 characters"
        )));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err(TaskFlowError::InvalidRequest(
            "credential slot role cannot be empty".into(),
        ));
    };
    if !first.is_ascii_lowercase() {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential slot role '{trimmed}' must start with a lowercase ASCII letter"
        )));
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "credential slot role '{trimmed}' may only contain lowercase letters, digits, and '_'"
        )));
    }
    Ok(())
}

const RESERVED_ENV_PREFIXES: &[&str] = &[
    "TASKFLOW_",
    "TF_SRV_",
    "TF_EP_",
    "TF_CFG_",
    "TF_CRED_",
    "LD_",
    "DYLD_",
    "GIT_",
];

const RESERVED_ENV_NAMES: &[&str] = &[
    "PATH",
    "HOME",
    "USERPROFILE",
    "SHELL",
    "PWD",
    "TMP",
    "TEMP",
    "TMPDIR",
    "CARGO_HOME",
    "RUSTUP_HOME",
    "GOMODCACHE",
    "GOPATH",
    "GOROOT",
    "HTTP_PROXY",
    "HTTPS_PROXY",
    "NO_PROXY",
    "ALL_PROXY",
    "BASH_ENV",
    "ENV",
    "ZDOTDIR",
    "SSH_ASKPASS",
    "SSH_AUTH_SOCK",
    "NODE_OPTIONS",
    "PYTHONSTARTUP",
    "PYTHONPATH",
    "JAVA_TOOL_OPTIONS",
    "COMSPEC",
    "PATHEXT",
    "SYSTEMROOT",
    "PSMODULEPATH",
];

/// Validates user-specified `env_aliases` target names against syntax and system reserved variables.
pub fn validate_env_alias_name(name: &str) -> TaskFlowResult<()> {
    let trimmed = name.trim();
    if trimmed.is_empty() || trimmed.len() > 128 {
        return Err(TaskFlowError::InvalidRequest(format!(
            "env variable alias '{trimmed}' must be 1..=128 characters"
        )));
    }
    let mut chars = trimmed.chars();
    let Some(first) = chars.next() else {
        return Err(TaskFlowError::InvalidRequest(
            "env variable alias cannot be empty".into(),
        ));
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "env variable alias '{trimmed}' must start with ASCII letter or '_'"
        )));
    }
    if !chars.all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(TaskFlowError::InvalidRequest(format!(
            "env variable alias '{trimmed}' may only contain ASCII letters, digits, and '_'"
        )));
    }
    let upper = trimmed.to_ascii_uppercase();
    for prefix in RESERVED_ENV_PREFIXES {
        if upper.starts_with(prefix) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "env variable '{trimmed}' uses reserved prefix '{prefix}'"
            )));
        }
    }
    if RESERVED_ENV_NAMES.contains(&upper.as_str()) {
        return Err(TaskFlowError::InvalidRequest(format!(
            "env variable '{trimmed}' is a system-reserved name"
        )));
    }
    Ok(())
}

/// Parses `cred:<credential_id>` references used by `GitRepoSource::External` and `ProcessDataStoreConfig`.
pub fn parse_credential_ref_id(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    trimmed
        .strip_prefix("cred:")
        .map(str::trim)
        .filter(|id| !id.is_empty())
}

fn split_endpoint_url_parts(endpoint_url: &str) -> (&str, &str) {
    let trimmed = endpoint_url.trim();
    let base_no_qf = trimmed
        .split(['?', '#'])
        .next()
        .unwrap_or(trimmed)
        .trim_end_matches('/');
    let Some(scheme_end) = base_no_qf.find("://") else {
        return (base_no_qf, "");
    };
    let after_scheme = &base_no_qf[scheme_end + 3..];
    match after_scheme.find('/') {
        Some(idx) => (
            &base_no_qf[..scheme_end + 3 + idx],
            after_scheme[idx..].trim_end_matches('/'),
        ),
        None => (base_no_qf, ""),
    }
}

/// Returns `false` for protocols whose WorkOrch v0.3+ implementation rejects `effort`.
pub fn workorch_provider_supports_reasoning_effort(provider_type: &str) -> bool {
    !matches!(
        provider_type.trim().to_ascii_lowercase().as_str(),
        "anthropic" | "gemini"
    )
}

fn meta_lookup_ci<'a>(extra_meta: &'a BTreeMap<String, String>, keys: &[&str]) -> Option<&'a str> {
    for key in keys {
        if let Some((_, val)) = extra_meta
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(key))
            .filter(|(_, v)| !v.trim().is_empty())
        {
            return Some(val.trim());
        }
    }
    None
}

fn parse_meta_pos_u32(raw: Option<&str>) -> Option<u32> {
    raw.and_then(|s| s.parse::<u32>().ok()).filter(|&n| n > 0)
}

fn parse_meta_f64(raw: Option<&str>) -> Option<f64> {
    raw.and_then(|s| s.parse::<f64>().ok())
        .filter(|v| v.is_finite())
}

fn parse_meta_bool(raw: Option<&str>) -> Option<bool> {
    let clean = raw?.trim().to_ascii_lowercase();
    match clean.as_str() {
        "true" | "1" | "yes" | "on" => Some(true),
        "false" | "0" | "no" | "off" => Some(false),
        _ => None,
    }
}

fn normalize_safety_check(raw: Option<&str>) -> Option<String> {
    match raw?.trim().to_ascii_lowercase().as_str() {
        "low" => Some("low".to_string()),
        "high" => Some("high".to_string()),
        _ => None,
    }
}

/// Derives non-secret provider capabilities mirroring WorkOrch v0.3+ `ProviderConfig.Capabilities()`.
pub fn derive_workorch_endpoint_capabilities(
    provider_type: &str,
    configured: bool,
    extra_meta: &BTreeMap<String, String>,
) -> crate::model::AcpProviderCapabilities {
    let proto = provider_type.trim().to_ascii_lowercase();
    let default_efforts = || {
        vec![
            "none".to_string(),
            "low".to_string(),
            "medium".to_string(),
            "high".to_string(),
            "max".to_string(),
        ]
    };
    let mut caps = crate::model::AcpProviderCapabilities {
        protocol: proto.clone(),
        configured,
        streaming: true,
        tools: true,
        image_input: true,
        thinking_stream: true,
        ..Default::default()
    };
    match proto.as_str() {
        "deepseek" => {
            caps.reasoning_effort = default_efforts();
            caps.prompt_cache = true;
            caps.strict_tools =
                parse_meta_bool(meta_lookup_ci(extra_meta, &["strict_tools", "strictTools"]))
                    .unwrap_or(false);
            caps.web_search =
                parse_meta_bool(meta_lookup_ci(extra_meta, &["web_search", "webSearch"]))
                    .unwrap_or(false);
            caps.read_url = parse_meta_bool(meta_lookup_ci(extra_meta, &["read_url", "readURL"]))
                .unwrap_or(false);
            caps.auto_title =
                parse_meta_bool(meta_lookup_ci(extra_meta, &["auto_title", "autoTitle"]))
                    .unwrap_or(false);
            caps.safety_check = normalize_safety_check(meta_lookup_ci(
                extra_meta,
                &["safety_check", "safetyCheck"],
            ));
        }
        "openai-responses" => {
            caps.reasoning_effort = default_efforts();
            caps.prompt_cache = true;
        }
        "anthropic" => {
            caps.prompt_cache = true;
        }
        "gemini" => {
            caps.prompt_cache = false;
        }
        _ => {
            caps.reasoning_effort = default_efforts();
            caps.prompt_cache = true;
            caps.strict_tools =
                parse_meta_bool(meta_lookup_ci(extra_meta, &["strict_tools", "strictTools"]))
                    .unwrap_or(false);
        }
    }
    caps
}

/// Maps TaskFlow `SharedResourceSpec::Endpoint` `extra_meta["api_style"]` (or URL/model hints)
/// to WorkOrch's `WORKORCH_PROVIDER` value per design v2.17 §2.5.
pub fn resolve_workorch_provider_from_endpoint(
    raw_api_style: Option<&str>,
    endpoint_url: &str,
    model: &str,
) -> String {
    let normalized = raw_api_style
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty());
    let (authority, path_trimmed) = split_endpoint_url_parts(endpoint_url);
    let authority_lower = authority.to_ascii_lowercase();
    let path_lower = path_trimmed.to_ascii_lowercase();
    let model_lower = model.trim().to_ascii_lowercase();

    match normalized.as_deref() {
        Some("anthropic") => "anthropic".to_string(),
        Some("responses" | "openai_responses" | "openai-responses") => {
            "openai-responses".to_string()
        }
        Some("gemini" | "google") => "gemini".to_string(),
        Some("deepseek") => "deepseek".to_string(),
        Some("ai-proxy" | "ai_proxy") => "ai-proxy".to_string(),
        Some("openai" | "chat_completions" | "chat-completions") => {
            if path_lower.ends_with("/responses") {
                "openai-responses".to_string()
            } else if authority_lower.contains("deepseek.com") {
                "deepseek".to_string()
            } else {
                "openai".to_string()
            }
        }
        None => {
            if path_lower.ends_with("/responses") {
                "openai-responses".to_string()
            } else if authority_lower.contains("deepseek.com")
                || model_lower.starts_with("deepseek-")
            {
                "deepseek".to_string()
            } else if authority_lower.contains("anthropic.com") || path_lower.ends_with("/messages")
            {
                "anthropic".to_string()
            } else if authority_lower.contains("generativelanguage.googleapis.com") {
                "gemini".to_string()
            } else {
                "openai".to_string()
            }
        }
        Some(_) => "openai".to_string(),
    }
}

/// Strips completion/messages suffixes while preserving base prefixes such as `/v1`.
pub fn normalize_workorch_base_url(endpoint_url: &str) -> String {
    let (authority, path_trimmed) = split_endpoint_url_parts(endpoint_url);
    let mut path = path_trimmed;
    let path_lower = path.to_ascii_lowercase();
    for suffix in [
        "/chat/completions",
        "/completions",
        "/responses",
        "/v1/messages",
        "/messages",
    ] {
        if path_lower.ends_with(suffix) {
            path = &path[..path.len() - suffix.len()];
            break;
        }
    }
    let clean_path = path.trim_end_matches('/');
    format!("{authority}{clean_path}")
}

/// Structured model entry for WorkOrch v0.3+ ACP `_meta.providers[].models`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkOrchModelInjectSpec {
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
}

impl WorkOrchModelInjectSpec {
    pub fn to_acp_meta_value(&self) -> Value {
        if self.context_window.is_none()
            && self.max_tokens.is_none()
            && self.reasoning_effort.is_none()
        {
            return Value::String(self.id.clone());
        }
        let mut obj = serde_json::Map::new();
        obj.insert("id".to_string(), Value::String(self.id.clone()));
        if let Some(cw) = self.context_window {
            obj.insert("contextWindow".to_string(), json!(cw));
        }
        if let Some(mt) = self.max_tokens {
            obj.insert("maxTokens".to_string(), json!(mt));
        }
        if let Some(ref re) = self.reasoning_effort {
            obj.insert("reasoningEffort".to_string(), Value::String(re.clone()));
        }
        Value::Object(obj)
    }

    pub fn to_descriptor(&self) -> crate::model::AcpModelDescriptor {
        crate::model::AcpModelDescriptor {
            id: self.id.clone(),
            context_window: self.context_window,
            max_tokens: self.max_tokens,
            reasoning_effort: self.reasoning_effort.clone(),
        }
    }
}

/// Parses structured or plain candidate model specs from a JSON array (strings or objects)
/// or comma/newline-separated text. Deduplicates by `id` preserving first occurrence.
pub fn parse_endpoint_model_specs(raw: &str) -> Vec<WorkOrchModelInjectSpec> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    if trimmed.starts_with('[')
        && let Ok(Value::Array(arr)) = serde_json::from_str::<Value>(trimmed)
    {
        for item in arr {
            match item {
                Value::String(s) => {
                    let id = s.trim();
                    if !id.is_empty() && seen.insert(id.to_string()) {
                        out.push(WorkOrchModelInjectSpec {
                            id: id.to_string(),
                            ..Default::default()
                        });
                    }
                }
                Value::Object(map) => {
                    let Some(id) = map
                        .get("id")
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    else {
                        continue;
                    };
                    if !seen.insert(id.to_string()) {
                        continue;
                    }
                    let cw = map
                        .get("contextWindow")
                        .or_else(|| map.get("context_window"))
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok())
                        .filter(|&v| v > 0);
                    let mt = map
                        .get("maxTokens")
                        .or_else(|| map.get("max_tokens"))
                        .and_then(Value::as_u64)
                        .and_then(|v| u32::try_from(v).ok())
                        .filter(|&v| v > 0);
                    let re = map
                        .get("reasoningEffort")
                        .or_else(|| map.get("reasoning_effort"))
                        .and_then(Value::as_str)
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(str::to_string);
                    out.push(WorkOrchModelInjectSpec {
                        id: id.to_string(),
                        context_window: cw,
                        max_tokens: mt,
                        reasoning_effort: re,
                    });
                }
                _ => {}
            }
        }
        return out;
    }
    for piece in trimmed.split([',', '\n', '\r']) {
        let id = piece.trim();
        if !id.is_empty() && seen.insert(id.to_string()) {
            out.push(WorkOrchModelInjectSpec {
                id: id.to_string(),
                ..Default::default()
            });
        }
    }
    out
}

/// Parses candidate model IDs from either a JSON string/object array or comma/newline-separated text.
pub fn parse_endpoint_candidate_models(raw: &str) -> Vec<String> {
    parse_endpoint_model_specs(raw)
        .into_iter()
        .map(|m| m.id)
        .collect()
}

/// Runtime-only provider spec injected into WorkOrch v0.3+ via ACP `_meta.providers`.
/// Custom `Debug` omits `api_key` so secrets are never printed in logs or errors.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkOrchProviderInjectSpec {
    pub name: String,
    pub provider_type: String,
    pub base_url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub api_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub models: Vec<WorkOrchModelInjectSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strict_tools: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub web_search: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_url: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_title: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub safety_check: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
}

impl std::fmt::Debug for WorkOrchProviderInjectSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkOrchProviderInjectSpec")
            .field("name", &self.name)
            .field("provider_type", &self.provider_type)
            .field("base_url", &self.base_url)
            .field(
                "has_api_key",
                &self
                    .api_key
                    .as_deref()
                    .is_some_and(|s| !s.trim().is_empty()),
            )
            .field("default_model", &self.default_model)
            .field("model_count", &self.models.len())
            .field("context_window", &self.context_window)
            .field("max_tokens", &self.max_tokens)
            .field("reasoning_effort", &self.reasoning_effort)
            .finish()
    }
}

impl WorkOrchProviderInjectSpec {
    /// Serializes this spec using exact WorkOrch v0.3+ camelCase JSON keys.
    pub fn to_acp_meta_object(&self) -> Value {
        let mut obj = serde_json::Map::new();
        obj.insert("name".to_string(), Value::String(self.name.clone()));
        obj.insert(
            "type".to_string(),
            Value::String(self.provider_type.clone()),
        );
        obj.insert("baseURL".to_string(), Value::String(self.base_url.clone()));
        if let Some(ref k) = self.api_key
            && !k.trim().is_empty()
        {
            obj.insert("apiKey".to_string(), Value::String(k.clone()));
        }
        if let Some(ref m) = self.default_model
            && !m.trim().is_empty()
        {
            obj.insert("defaultModel".to_string(), Value::String(m.clone()));
        }
        if !self.models.is_empty() {
            obj.insert(
                "models".to_string(),
                Value::Array(self.models.iter().map(|m| m.to_acp_meta_value()).collect()),
            );
        }
        if let Some(v) = self.context_window {
            obj.insert("contextWindow".to_string(), json!(v));
        }
        if let Some(v) = self.max_tokens {
            obj.insert("maxTokens".to_string(), json!(v));
        }
        if let Some(v) = self.timeout_seconds {
            obj.insert("timeoutSeconds".to_string(), json!(v));
        }
        if let Some(ref v) = self.reasoning_effort
            && !v.trim().is_empty()
        {
            obj.insert("reasoningEffort".to_string(), Value::String(v.clone()));
        }
        if let Some(v) = self.temperature {
            obj.insert("temperature".to_string(), json!(v));
        }
        if let Some(v) = self.top_p {
            obj.insert("topP".to_string(), json!(v));
        }
        if let Some(v) = self.strict_tools {
            obj.insert("strictTools".to_string(), Value::Bool(v));
        }
        if let Some(v) = self.web_search {
            obj.insert("webSearch".to_string(), Value::Bool(v));
        }
        if let Some(v) = self.read_url {
            obj.insert("readURL".to_string(), Value::Bool(v));
        }
        if let Some(v) = self.auto_title {
            obj.insert("autoTitle".to_string(), Value::Bool(v));
        }
        if let Some(ref v) = self.safety_check
            && !v.trim().is_empty()
        {
            obj.insert("safetyCheck".to_string(), Value::String(v.clone()));
        }
        if let Some(ref v) = self.user_id
            && !v.trim().is_empty()
        {
            obj.insert("userID".to_string(), Value::String(v.clone()));
        }
        Value::Object(obj)
    }
}

fn default_true() -> bool {
    true
}

/// Multi-provider runtime-only injection bundle sent via ACP `_meta` to WorkOrch v0.3+.
#[derive(Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct WorkOrchProviderInjectionBundle {
    pub default_provider: String,
    #[serde(default = "default_true")]
    pub has_primary_default: bool,
    #[serde(default)]
    pub providers: Vec<WorkOrchProviderInjectSpec>,
}

impl std::fmt::Debug for WorkOrchProviderInjectionBundle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkOrchProviderInjectionBundle")
            .field("default_provider", &self.default_provider)
            .field("has_primary_default", &self.has_primary_default)
            .field("providers", &self.providers)
            .finish()
    }
}

impl WorkOrchProviderInjectionBundle {
    pub fn is_empty(&self) -> bool {
        self.providers.is_empty()
    }

    pub fn secret_entries(&self, label_prefix: &str) -> Vec<ResolvedSecretEntry> {
        let mut out = Vec::new();
        for p in &self.providers {
            if let Some(tok) = p.api_key.as_deref().map(str::trim)
                && tok.len() >= 4
            {
                out.push(ResolvedSecretEntry {
                    alias: format!("{label_prefix}:{}", p.name),
                    value: tok.to_string(),
                });
            }
        }
        out
    }

    /// Returns a single-provider bundle containing only the explicitly bound primary provider
    /// for isolated review fallback. Returns `None` when only extra hot-switch endpoints exist.
    pub fn single_default_only(&self) -> Option<Self> {
        if !self.has_primary_default || self.default_provider.trim().is_empty() {
            return None;
        }
        let found = self
            .providers
            .iter()
            .find(|p| p.name == self.default_provider)?;
        Some(Self {
            default_provider: found.name.clone(),
            has_primary_default: true,
            providers: vec![found.clone()],
        })
    }

    /// Builds `_meta` JSON `{ providers: [...], defaultProvider?: "..." }`.
    /// Omits `defaultProvider` when `has_primary_default` is false and no override matches,
    /// so extra hot-switch endpoints never hijack the node's local default provider.
    pub fn to_acp_meta_json(&self, active_provider_override: Option<&str>) -> Option<Value> {
        if self.providers.is_empty() {
            return None;
        }
        let eff_default = active_provider_override
            .map(str::trim)
            .filter(|cand| !cand.is_empty() && self.providers.iter().any(|p| p.name == *cand))
            .or_else(|| {
                if !self.has_primary_default {
                    return None;
                }
                if self
                    .providers
                    .iter()
                    .any(|p| p.name == self.default_provider)
                {
                    Some(self.default_provider.as_str())
                } else {
                    Some(self.providers[0].name.as_str())
                }
            });
        let mut obj = serde_json::Map::new();
        obj.insert(
            "providers".to_string(),
            Value::Array(
                self.providers
                    .iter()
                    .map(|p| p.to_acp_meta_object())
                    .collect(),
            ),
        );
        if let Some(d) = eff_default {
            obj.insert("defaultProvider".to_string(), Value::String(d.to_string()));
        }
        Some(Value::Object(obj))
    }
}

/// Converts a `SharedResourceSpec::Endpoint` and optional decrypted `API_TOKEN` into
/// a structured `WorkOrchProviderInjectSpec` for WorkOrch v0.3+ ACP `_meta` injection.
pub fn build_workorch_provider_spec_from_endpoint(
    alias: &str,
    spec: &SharedResourceSpec,
    api_token: Option<&str>,
) -> Option<WorkOrchProviderInjectSpec> {
    let SharedResourceSpec::Endpoint {
        endpoint_url,
        extra_meta,
        ..
    } = spec
    else {
        return None;
    };
    let base_url = normalize_workorch_base_url(endpoint_url);
    if base_url.is_empty() {
        return None;
    }
    let default_model = meta_lookup_ci(extra_meta, &["model"]).map(str::to_string);
    let provider_type = resolve_workorch_provider_from_endpoint(
        meta_lookup_ci(extra_meta, &["api_style", "apiStyle"]),
        endpoint_url,
        default_model.as_deref().unwrap_or(""),
    );
    let name = {
        let a = alias.trim();
        if a.is_empty() {
            provider_type.clone()
        } else {
            a.to_string()
        }
    };
    let mut models = meta_lookup_ci(extra_meta, &["models"])
        .map(parse_endpoint_model_specs)
        .unwrap_or_default();
    if let Some(ref dm) = default_model
        && !models.iter().any(|m| m.id == *dm)
    {
        models.push(WorkOrchModelInjectSpec {
            id: dm.clone(),
            ..Default::default()
        });
    }
    let supports_effort = workorch_provider_supports_reasoning_effort(&provider_type);
    let reasoning_effort = if supports_effort {
        meta_lookup_ci(extra_meta, &["reasoning_effort", "reasoningEffort"]).map(str::to_string)
    } else {
        None
    };
    Some(WorkOrchProviderInjectSpec {
        name,
        provider_type,
        base_url,
        api_key: api_token
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string),
        default_model,
        models,
        context_window: parse_meta_pos_u32(meta_lookup_ci(
            extra_meta,
            &["context_window", "contextWindow"],
        )),
        max_tokens: parse_meta_pos_u32(meta_lookup_ci(extra_meta, &["max_tokens", "maxTokens"])),
        timeout_seconds: parse_meta_pos_u32(meta_lookup_ci(
            extra_meta,
            &["timeout_seconds", "timeoutSeconds"],
        )),
        reasoning_effort,
        temperature: parse_meta_f64(meta_lookup_ci(extra_meta, &["temperature"])),
        top_p: parse_meta_f64(meta_lookup_ci(extra_meta, &["top_p", "topP"])),
        strict_tools: parse_meta_bool(meta_lookup_ci(extra_meta, &["strict_tools", "strictTools"])),
        web_search: parse_meta_bool(meta_lookup_ci(extra_meta, &["web_search", "webSearch"])),
        read_url: parse_meta_bool(meta_lookup_ci(extra_meta, &["read_url", "readURL"])),
        auto_title: parse_meta_bool(meta_lookup_ci(extra_meta, &["auto_title", "autoTitle"])),
        safety_check: normalize_safety_check(meta_lookup_ci(
            extra_meta,
            &["safety_check", "safetyCheck"],
        )),
        user_id: meta_lookup_ci(extra_meta, &["user_id", "userID", "userId"]).map(str::to_string),
    })
}

/// Converts a `SharedResourceSpec::Endpoint` and optional decrypted `API_TOKEN` into
/// WorkOrch `WORKORCH_*` environment variables (never meant for `resources.json` or shells).
pub fn build_workorch_llm_env_from_endpoint(
    spec: &SharedResourceSpec,
    api_token: Option<&str>,
) -> Option<BTreeMap<String, String>> {
    let SharedResourceSpec::Endpoint {
        endpoint_url,
        extra_meta,
        ..
    } = spec
    else {
        return None;
    };
    let base_url = normalize_workorch_base_url(endpoint_url);
    if base_url.is_empty() {
        return None;
    }
    let model = meta_lookup_ci(extra_meta, &["model"]).unwrap_or("");
    let provider = resolve_workorch_provider_from_endpoint(
        meta_lookup_ci(extra_meta, &["api_style", "apiStyle"]),
        endpoint_url,
        model,
    );
    let mut env = BTreeMap::new();
    env.insert("WORKORCH_PROVIDER".to_string(), provider.clone());
    env.insert("WORKORCH_BASE_URL".to_string(), base_url);
    if let Some(tok) = api_token.map(str::trim).filter(|s| !s.is_empty()) {
        env.insert("WORKORCH_API_KEY".to_string(), tok.to_string());
    }
    if !model.is_empty() {
        env.insert("WORKORCH_MODEL".to_string(), model.to_string());
    }
    if let Some(models_raw) = meta_lookup_ci(extra_meta, &["models"]) {
        let models = parse_endpoint_candidate_models(models_raw);
        if !models.is_empty() {
            env.insert("WORKORCH_MODELS".to_string(), models.join(","));
        }
    }
    if workorch_provider_supports_reasoning_effort(&provider)
        && let Some(effort) = meta_lookup_ci(extra_meta, &["reasoning_effort", "reasoningEffort"])
    {
        env.insert("WORKORCH_REASONING_EFFORT".to_string(), effort.to_string());
    }
    if let Some(cw) = parse_meta_pos_u32(meta_lookup_ci(
        extra_meta,
        &["context_window", "contextWindow"],
    )) {
        env.insert("WORKORCH_CONTEXT_WINDOW".to_string(), cw.to_string());
    }
    if let Some(mt) = parse_meta_pos_u32(meta_lookup_ci(extra_meta, &["max_tokens", "maxTokens"])) {
        env.insert("WORKORCH_MAX_TOKENS".to_string(), mt.to_string());
    }
    Some(env)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alias_role_and_reserved_env_validators_work() {
        for ok_alias in [
            "prod_web_01",
            "A1",
            "www.muidea.com",
            "task-flow.muidea.com",
            "prod-web-01",
            "10.0.1.11",
            "01_web",
        ] {
            assert!(
                validate_resource_alias(ok_alias).is_ok(),
                "expected alias {ok_alias:?} to be valid"
            );
        }
        for bad_alias in [
            "",
            "   ",
            "-leading-dash",
            ".leading-dot",
            "_leading_under",
            "trailing.",
            "a..b",
            "bad space",
            "bad/slash",
            "中文别名",
            &"a".repeat(65),
        ] {
            assert!(
                validate_resource_alias(bad_alias).is_err(),
                "expected alias {bad_alias:?} to be invalid"
            );
        }
        for ok_prefix in ["prod_", "prod-", "prod.", "www.muidea.com."] {
            assert!(
                validate_resource_alias_prefix(ok_prefix).is_ok(),
                "expected alias prefix {ok_prefix:?} to be valid"
            );
        }
        for bad_prefix in ["-bad", ".bad", "prod..", "bad/slash"] {
            assert!(
                validate_resource_alias_prefix(bad_prefix).is_err(),
                "expected alias prefix {bad_prefix:?} to be invalid"
            );
        }

        assert!(validate_slot_role("ssh").is_ok());
        assert!(validate_slot_role("service_api_2").is_ok());
        assert!(validate_slot_role("SSH").is_err());
        assert!(validate_slot_role("1role").is_err());

        assert!(validate_env_alias_name("CLOUDFLARE_API_TOKEN").is_ok());
        assert!(validate_env_alias_name("TASKFLOW_SSH_CONFIG").is_err());
        assert!(validate_env_alias_name("TF_CRED_X").is_err());
        assert!(validate_env_alias_name("PATH").is_err());
        assert!(validate_env_alias_name("LD_PRELOAD").is_err());
        assert!(validate_env_alias_name("git_askpass").is_err());
        assert!(validate_env_alias_name("https_proxy").is_err());
        assert!(validate_env_alias_name("BASH_ENV").is_err());
        assert!(validate_env_alias_name("NODE_OPTIONS").is_err());
        assert!(validate_env_alias_name("SSH_ASKPASS").is_err());
        assert!(validate_env_alias_name("CARGO_HOME").is_err());
        assert!(validate_env_alias_name("cargo_home").is_err());
        assert!(validate_env_alias_name("RUSTUP_HOME").is_err());
        assert!(validate_env_alias_name("GOMODCACHE").is_err());
        assert!(validate_env_alias_name("GOPATH").is_err());
        assert!(validate_env_alias_name("GOROOT").is_err());

        assert!(validate_entity_id("CRED-01_prod.v1", "credential_id").is_ok());
        assert!(validate_entity_id("../bad", "credential_id").is_err());
        assert!(validate_entity_id("bad/id", "credential_id").is_err());

        assert!(validate_server_host("10.0.1.11").is_ok());
        assert!(validate_server_host("[::1]").is_ok());
        assert!(validate_server_host("10.0.1.11\nProxyCommand sh -c id").is_err());
        assert!(validate_server_host("-oProxyCommand=id").is_err());

        assert!(
            CredentialSecretPayload::SshKey {
                username: "ops\nLocalCommand id".into(),
                private_key: "key".into(),
                passphrase: None,
            }
            .validate()
            .is_err()
        );
        assert!(
            CredentialSecretPayload::ApiToken {
                token: "tok\r\nX-Evil: 1".into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            }
            .validate()
            .is_err()
        );

        let dbg = format!(
            "{:?}",
            CredentialSecretPayload::Password {
                username: "ops".into(),
                password: "very-secret-pw".into(),
            }
        );
        assert!(!dbg.contains("very-secret-pw"));
        assert!(dbg.contains("[REDACTED]"));

        assert_eq!(normalize_env_segment("prod-web.01"), "PROD_WEB_01");
        assert_eq!(parse_credential_ref_id(" cred:CRED-123 "), Some("CRED-123"));
        assert_eq!(parse_credential_ref_id("cred:   "), None);
        assert_eq!(parse_credential_ref_id("raw-token-abc"), None);
    }

    #[test]
    fn masked_preview_never_exposes_full_secret() {
        let pw = CredentialSecretPayload::Password {
            username: "ops".into(),
            password: "super-secret-password-9f2a".into(),
        };
        let preview = pw.masked_preview();
        assert!(preview.contains("ops"));
        assert!(preview.contains("****9f2a"));
        assert!(!preview.contains("super-secret"));

        let short_tok = CredentialSecretPayload::ApiToken {
            token: "abcd".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: None,
        };
        assert_eq!(short_tok.masked_preview(), "Bearer · ****");

        for secret in ["a1234", "123456", "1234567"] {
            let tok = CredentialSecretPayload::ApiToken {
                token: secret.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            };
            assert_eq!(
                tok.masked_preview(),
                "Bearer · ****",
                "short secret len={} must be fully masked",
                secret.len()
            );
        }
        let eight_tok = CredentialSecretPayload::ApiToken {
            token: "12345678".into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: None,
        };
        assert_eq!(eight_tok.masked_preview(), "Bearer · ****5678");
    }

    #[test]
    fn serde_roundtrips_spec_and_binding_targets() {
        let spec = SharedResourceSpec::Server {
            host: "10.0.1.11".into(),
            port: 2222,
            os_family: Some("linux".into()),
            arch: Some("x86_64".into()),
            environment: Some("prod".into()),
            bastion_resource_id: Some("SRV-JUMP".into()),
            credential_slots: vec![ResourceCredentialSlot {
                role: "ssh".into(),
                credential_id: "CRED-1".into(),
                note: "primary".into(),
            }],
            extra_meta: BTreeMap::new(),
        };
        let s_json = serde_json::to_string(&spec).unwrap();
        let s_back: SharedResourceSpec = serde_json::from_str(&s_json).unwrap();
        assert_eq!(spec, s_back);

        let target = ResourceBindingTarget::ResourceSelector {
            owner_group: Some("cloud-prod".into()),
            required_tags: vec!["env:prod".into()],
            kinds: vec![SharedResourceKind::Server],
            alias_prefix: Some("prod_".into()),
        };
        let t_json = serde_json::to_string(&target).unwrap();
        let t_back: ResourceBindingTarget = serde_json::from_str(&t_json).unwrap();
        assert_eq!(target, t_back);
    }

    #[test]
    fn credential_vault_allows_special_characters_and_blocks_illegal_controls_and_overflow() {
        // Metadata with quotes, backslashes, spaces, $, symbols, and Unicode.
        assert!(
            validate_credential_metadata(
                r#"Prod "DB" \ $1 <main> & 中文🔐"#,
                r#"team\ops $prod 中文"#,
                &[r#"env:prod"1"#.into(), "中文:标签".into()],
                "line1 \"quoted\" \\ $var\nline2\t中文🔐",
            )
            .is_ok()
        );
        assert!(validate_credential_metadata("bad\nname", "grp", &[], "").is_err());
        assert!(validate_credential_metadata("ok", "bad\x1bgrp", &[], "").is_err());
        assert!(validate_credential_metadata("ok", "grp", &["bad\0tag".into()], "").is_err());
        assert!(validate_credential_metadata("ok", "grp", &[], "bad\x07desc").is_err());
        assert!(
            validate_credential_metadata(
                &"a".repeat(MAX_CREDENTIAL_NAME_CHARS + 1),
                "grp",
                &[],
                ""
            )
            .is_err()
        );

        // Password accepts all printable special chars, quotes, backslashes, spaces, $, and Unicode.
        let special_pw = CredentialSecretPayload::Password {
            username: r#"-CORP\admin "ops" | ;:`$#% <tag> & 中文🔐"#.into(),
            password: r#"  p@$$w0rd "'`\ ~!#%^*()|;:,<script> & 中文🔐  "#.into(),
        };
        assert!(special_pw.validate().is_ok());
        assert!(!format!("{special_pw:?}").contains("p@$$w0rd"));

        // ApiToken accepts special chars and leading/trailing spaces; rejects control chars & overflow.
        let special_tok = CredentialSecretPayload::ApiToken {
            token: r#"  tok "$'`\ #%&|;:<> 中文🔐  "#.into(),
            scheme: "Bearer".into(),
            header_name: "Authorization".into(),
            endpoint_hint: Some("https://api.example.com/v1?a=1&b=中文".into()),
        };
        assert!(special_tok.validate().is_ok());
        assert!(
            CredentialSecretPayload::ApiToken {
                token: "x".repeat(MAX_CREDENTIAL_SECRET_BYTES + 1),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: None,
            }
            .validate()
            .is_err()
        );

        // SshKey allows domain backslash and standalone $ while blocking OpenSSH injection.
        for ok_user in [r"CORP\ops", "ops$1", "deploy+prod@example.com", "运维_01"] {
            assert!(
                CredentialSecretPayload::SshKey {
                    username: ok_user.into(),
                    private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----".into(),
                    passphrase: Some(r#" pass "'`\ $ 中文🔐 "#.into()),
                }
                .validate()
                .is_ok(),
                "expected ssh username {ok_user:?} to pass"
            );
        }
        for bad_user in [
            "-oProxyCommand=id",
            "ops\nLocalCommand id",
            "ops;id",
            "ops$(id)",
            "ops`id`",
            "ops \"quoted\"",
            "ops user",
        ] {
            assert!(
                validate_ssh_username(bad_user).is_err(),
                "expected ssh username {bad_user:?} to fail"
            );
        }

        // Control chars rejected across Password, ApiToken, SshKey, KvSecret.
        for bad in ["bad\0val", "bad\nval", "bad\rval", "bad\x1bval"] {
            assert!(
                CredentialSecretPayload::Password {
                    username: "ops".into(),
                    password: bad.into(),
                }
                .validate()
                .is_err()
            );
            assert!(
                CredentialSecretPayload::Password {
                    username: bad.into(),
                    password: "ok".into(),
                }
                .validate()
                .is_err()
            );
            assert!(
                CredentialSecretPayload::ApiToken {
                    token: bad.into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: None,
                }
                .validate()
                .is_err()
            );
            assert!(
                CredentialSecretPayload::SshKey {
                    username: "ops".into(),
                    private_key: "key".into(),
                    passphrase: Some(bad.into()),
                }
                .validate()
                .is_err()
            );
        }

        // KvSecret allows multiline values with special chars & Unicode; rejects NUL/ESC & over-limit entries.
        let special_kv = CredentialSecretPayload::KvSecret {
            entries: BTreeMap::from([(
                "API.SECRET_1".into(),
                " line1 \"'\\$`\nline2\t<tag> & 中文🔐 ".into(),
            )]),
        };
        assert!(special_kv.validate().is_ok());
        assert!(
            CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("GOOD".into(), "bad\x1bval".into())]),
            }
            .validate()
            .is_err()
        );
        assert!(
            CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("BAD\nKEY".into(), "val".into())]),
            }
            .validate()
            .is_err()
        );
        let too_many: BTreeMap<String, String> = (0..=MAX_CREDENTIAL_KV_ENTRIES)
            .map(|i| (format!("K_{i}"), "v".into()))
            .collect();
        assert!(
            CredentialSecretPayload::KvSecret { entries: too_many }
                .validate()
                .is_err()
        );
    }

    #[test]
    fn kv_secret_unicode_and_symbol_keys_derive_stable_distinct_env_segments() {
        assert_eq!(derive_kv_env_segment("API.SECRET_1"), "API_SECRET_1");
        assert_eq!(derive_kv_env_segment("TOKEN"), "TOKEN");
        assert_eq!(derive_kv_env_segment("   "), "");

        let seg_pw = derive_kv_env_segment("密码");
        let seg_acct = derive_kv_env_segment("账号");
        assert!(seg_pw.starts_with("K_") && seg_pw.len() == 10, "{seg_pw}");
        assert!(
            seg_acct.starts_with("K_") && seg_acct.len() == 10,
            "{seg_acct}"
        );
        assert_ne!(seg_pw, seg_acct);
        assert_eq!(seg_pw, derive_kv_env_segment(" 密码 "));

        let seg_db1 = derive_kv_env_segment("数据库_1");
        let seg_cache1 = derive_kv_env_segment("缓存_1");
        assert!(
            seg_db1.starts_with("1_U") && seg_db1.len() == 11,
            "{seg_db1}"
        );
        assert!(
            seg_cache1.starts_with("1_U") && seg_cache1.len() == 11,
            "{seg_cache1}"
        );
        assert_ne!(seg_db1, seg_cache1);

        assert_eq!(
            derive_kv_env_segment("db_密码"),
            derive_kv_env_segment("DB_密码")
        );
        let seg_sym = derive_kv_env_segment("***");
        assert!(
            seg_sym.starts_with("K_") && seg_sym.len() == 10,
            "{seg_sym}"
        );

        let ok_unicode = CredentialSecretPayload::KvSecret {
            entries: BTreeMap::from([
                ("密码".into(), "pw-1".into()),
                ("账号".into(), "acct-1".into()),
                ("数据库_1".into(), "db-1".into()),
                ("缓存_1".into(), "cache-1".into()),
                ("***".into(), "sym-1".into()),
            ]),
        };
        assert!(ok_unicode.validate().is_ok());

        for bad_key in [
            "",
            "   ",
            "密码\0",
            "密码\n",
            "\t密码",
            "密码\x1b",
            &"密".repeat(MAX_CREDENTIAL_KV_KEY_CHARS + 1),
        ] {
            assert!(
                CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([(bad_key.into(), "val".into())]),
                }
                .validate()
                .is_err(),
                "expected invalid kv_secret key {bad_key:?}"
            );
        }

        for (k1, k2) in [
            (" 密码 ", "密码"),
            ("db_密码", "DB_密码"),
            ("api-key", "API_KEY"),
        ] {
            assert!(
                CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([(k1.into(), "v1".into()), (k2.into(), "v2".into())]),
                }
                .validate()
                .is_err(),
                "expected collision between {k1:?} and {k2:?}"
            );
        }
    }

    #[test]
    fn workorch_endpoint_helpers_normalize_provider_base_url_models_and_env() {
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("anthropic"),
                "https://api.example.com/v1/messages",
                "claude-sonnet-4"
            ),
            "anthropic"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("openai_responses"),
                "https://api.openai.com/v1",
                "gpt-4.1"
            ),
            "openai-responses"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("responses"),
                "https://api.openai.com/v1/responses",
                "o3"
            ),
            "openai-responses"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("google"),
                "https://generativelanguage.googleapis.com/v1beta",
                "gemini-2.5-pro"
            ),
            "gemini"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("deepseek"),
                "https://api.deepseek.com/v1",
                "deepseek-chat"
            ),
            "deepseek"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("ai-proxy"),
                "https://proxy.example.com/v1",
                "gpt-4.1"
            ),
            "ai-proxy"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://api.openai.com/v1/responses",
                "gpt-4.1"
            ),
            "openai-responses"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("chat_completions"),
                "https://api.openai.com/v1/chat/completions",
                "gpt-4.1"
            ),
            "openai"
        );

        assert_eq!(
            normalize_workorch_base_url("  https://api.openai.com/v1/chat/completions?foo=1#bar  "),
            "https://api.openai.com/v1"
        );
        assert_eq!(
            normalize_workorch_base_url("https://api.openai.com/v1/completions/"),
            "https://api.openai.com/v1"
        );
        assert_eq!(
            normalize_workorch_base_url("https://api.openai.com/v1/responses"),
            "https://api.openai.com/v1"
        );
        assert_eq!(
            normalize_workorch_base_url("https://api.anthropic.com/v1/messages"),
            "https://api.anthropic.com"
        );
        assert_eq!(
            normalize_workorch_base_url("https://api.anthropic.com/messages"),
            "https://api.anthropic.com"
        );
        assert_eq!(
            normalize_workorch_base_url("https://custom.local/v1/"),
            "https://custom.local/v1"
        );

        assert_eq!(
            parse_endpoint_candidate_models(r#"["gpt-4.1", "o3", "gpt-4.1", ""]"#),
            vec!["gpt-4.1".to_string(), "o3".to_string()]
        );
        assert_eq!(
            parse_endpoint_candidate_models("gpt-4.1, o3\nclaude-sonnet-4, o3"),
            vec![
                "gpt-4.1".to_string(),
                "o3".to_string(),
                "claude-sonnet-4".to_string()
            ]
        );

        let spec = SharedResourceSpec::Endpoint {
            protocol: "HTTPS".into(),
            endpoint_url: "https://llm.internal/v1/chat/completions".into(),
            environment: Some("PROD".into()),
            credential_slots: vec![],
            extra_meta: BTreeMap::from([
                ("api_style".into(), "openai".into()),
                ("model".into(), "gpt-4.1".into()),
                ("models".into(), r#"["gpt-4.1","o3"]"#.into()),
                ("reasoning_effort".into(), "high".into()),
            ]),
        };
        let env = build_workorch_llm_env_from_endpoint(&spec, Some("sk-secret-1234")).unwrap();
        assert_eq!(
            env.get("WORKORCH_PROVIDER").map(String::as_str),
            Some("openai")
        );
        assert_eq!(
            env.get("WORKORCH_BASE_URL").map(String::as_str),
            Some("https://llm.internal/v1")
        );
        assert_eq!(
            env.get("WORKORCH_API_KEY").map(String::as_str),
            Some("sk-secret-1234")
        );
        assert_eq!(
            env.get("WORKORCH_MODEL").map(String::as_str),
            Some("gpt-4.1")
        );
        assert_eq!(
            env.get("WORKORCH_MODELS").map(String::as_str),
            Some("gpt-4.1,o3")
        );
        assert_eq!(
            env.get("WORKORCH_REASONING_EFFORT").map(String::as_str),
            Some("high")
        );

        let no_key_env = build_workorch_llm_env_from_endpoint(&spec, None).unwrap();
        assert!(!no_key_env.contains_key("WORKORCH_API_KEY"));

        let srv_spec = SharedResourceSpec::Server {
            host: "10.0.0.1".into(),
            port: 22,
            os_family: Some("LINUX".into()),
            arch: None,
            environment: Some("DEV".into()),
            bastion_resource_id: None,
            credential_slots: vec![],
            extra_meta: BTreeMap::new(),
        };
        assert!(build_workorch_llm_env_from_endpoint(&srv_spec, Some("x")).is_none());
    }

    #[test]
    fn workorch_v030_routing_models_caps_env_and_redacted_injection() {
        // DeepSeek routing fixes
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://api.deepseek.com/v1",
                "deepseek-flash"
            ),
            "deepseek"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                Some("openai"),
                "https://api.deepseek.com/v1/chat/completions",
                "deepseek-chat"
            ),
            "deepseek"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://gateway.example.com/v1",
                "deepseek-v4"
            ),
            "deepseek"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://api.deepseek.com/v1/responses",
                "deepseek-v4"
            ),
            "openai-responses"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://api.anthropic.com/v1/messages",
                "claude-sonnet-4"
            ),
            "anthropic"
        );
        assert_eq!(
            resolve_workorch_provider_from_endpoint(
                None,
                "https://generativelanguage.googleapis.com/v1beta",
                "gemini-2.5-pro"
            ),
            "gemini"
        );

        // Structured model specs (string + camelCase + snake_case + CSV)
        let model_specs = parse_endpoint_model_specs(
            r#"["m-plain", {"id":"m-rich","contextWindow":128000,"max_tokens":8192,"reasoningEffort":"high"}, {"id":"m-rich","contextWindow":64000}]"#,
        );
        assert_eq!(model_specs.len(), 2);
        assert_eq!(model_specs[0].id, "m-plain");
        assert_eq!(model_specs[0].to_acp_meta_value(), json!("m-plain"));
        assert_eq!(model_specs[1].context_window, Some(128_000));
        assert_eq!(model_specs[1].max_tokens, Some(8_192));
        assert_eq!(model_specs[1].reasoning_effort.as_deref(), Some("high"));

        // Env vars: WORKORCH_CONTEXT_WINDOW + WORKORCH_MAX_TOKENS + anthropic omits reasoning effort
        let anth_spec = SharedResourceSpec::Endpoint {
            protocol: "https".into(),
            endpoint_url: "https://api.anthropic.com/v1/messages".into(),
            environment: Some("prod".into()),
            credential_slots: vec![],
            extra_meta: BTreeMap::from([
                ("api_style".into(), "anthropic".into()),
                ("model".into(), "claude-sonnet-4".into()),
                ("reasoning_effort".into(), "high".into()),
                ("context_window".into(), "200000".into()),
                ("max_tokens".into(), "8192".into()),
            ]),
        };
        let anth_env =
            build_workorch_llm_env_from_endpoint(&anth_spec, Some("sk-anth-123")).unwrap();
        assert_eq!(
            anth_env.get("WORKORCH_CONTEXT_WINDOW").map(String::as_str),
            Some("200000")
        );
        assert_eq!(
            anth_env.get("WORKORCH_MAX_TOKENS").map(String::as_str),
            Some("8192")
        );
        assert!(!anth_env.contains_key("WORKORCH_REASONING_EFFORT"));
        assert!(!workorch_provider_supports_reasoning_effort("anthropic"));
        assert!(!workorch_provider_supports_reasoning_effort("gemini"));
        assert!(workorch_provider_supports_reasoning_effort("deepseek"));

        // Capabilities match workorch v0.3.0
        let ds_caps = derive_workorch_endpoint_capabilities(
            "deepseek",
            true,
            &BTreeMap::from([
                ("strict_tools".into(), "true".into()),
                ("web_search".into(), "1".into()),
                ("readURL".into(), "yes".into()),
                ("auto_title".into(), "true".into()),
                ("safety_check".into(), "HIGH".into()),
            ]),
        );
        assert!(ds_caps.configured && ds_caps.prompt_cache && ds_caps.strict_tools);
        assert!(ds_caps.web_search && ds_caps.read_url && ds_caps.auto_title);
        assert_eq!(ds_caps.safety_check.as_deref(), Some("high"));
        assert_eq!(ds_caps.reasoning_effort.len(), 5);
        let gm_caps = derive_workorch_endpoint_capabilities("gemini", false, &BTreeMap::new());
        assert!(!gm_caps.prompt_cache);
        assert!(gm_caps.reasoning_effort.is_empty());

        // Injection spec camelCase JSON & redacted Debug
        let ds_spec = SharedResourceSpec::Endpoint {
            protocol: "https".into(),
            endpoint_url: "https://api.deepseek.com/v1/chat/completions".into(),
            environment: Some("prod".into()),
            credential_slots: vec![],
            extra_meta: BTreeMap::from([
                ("model".into(), "deepseek-flash".into()),
                (
                    "models".into(),
                    r#"[{"id":"deepseek-flash","contextWindow":128000,"maxTokens":8192}]"#.into(),
                ),
                ("context_window".into(), "128000".into()),
                ("max_tokens".into(), "8192".into()),
                ("reasoning_effort".into(), "high".into()),
                ("strict_tools".into(), "true".into()),
                ("web_search".into(), "true".into()),
                ("read_url".into(), "true".into()),
                ("auto_title".into(), "true".into()),
                ("safety_check".into(), "low".into()),
                ("user_id".into(), "u-42".into()),
            ]),
        };
        let ds_inj = build_workorch_provider_spec_from_endpoint(
            "corp-ds",
            &ds_spec,
            Some("sk-never-debug-99"),
        )
        .unwrap();
        let anth_inj = build_workorch_provider_spec_from_endpoint(
            "corp-anth",
            &anth_spec,
            Some("sk-anth-123"),
        )
        .unwrap();
        let bundle = WorkOrchProviderInjectionBundle {
            default_provider: "corp-ds".into(),
            has_primary_default: true,
            providers: vec![ds_inj, anth_inj],
        };
        let dbg_str = format!("{bundle:?}");
        assert!(
            !dbg_str.contains("sk-never-debug-99"),
            "secret leaked in Debug: {dbg_str}"
        );
        assert!(
            !dbg_str.contains("sk-anth-123"),
            "secret leaked in Debug: {dbg_str}"
        );
        assert!(dbg_str.contains("has_api_key: true"));

        let meta_json = bundle.to_acp_meta_json(None).unwrap();
        assert_eq!(meta_json["defaultProvider"], "corp-ds");
        let p0 = &meta_json["providers"][0];
        assert_eq!(p0["name"], "corp-ds");
        assert_eq!(p0["type"], "deepseek");
        assert_eq!(p0["baseURL"], "https://api.deepseek.com/v1");
        assert_eq!(p0["apiKey"], "sk-never-debug-99");
        assert_eq!(p0["defaultModel"], "deepseek-flash");
        assert_eq!(p0["contextWindow"], 128000);
        assert_eq!(p0["maxTokens"], 8192);
        assert_eq!(p0["reasoningEffort"], "high");
        assert_eq!(p0["strictTools"], true);
        assert_eq!(p0["webSearch"], true);
        assert_eq!(p0["readURL"], true);
        assert_eq!(p0["autoTitle"], true);
        assert_eq!(p0["safetyCheck"], "low");
        assert_eq!(p0["userID"], "u-42");

        let single = bundle.single_default_only().unwrap();
        assert_eq!(single.providers.len(), 1);
        assert_eq!(single.providers[0].name, "corp-ds");
        assert_eq!(
            bundle.to_acp_meta_json(Some("corp-anth")).unwrap()["defaultProvider"],
            "corp-anth"
        );

        let extra_only = WorkOrchProviderInjectionBundle {
            default_provider: String::new(),
            has_primary_default: false,
            providers: bundle.providers.clone(),
        };
        assert!(extra_only.single_default_only().is_none());
        let extra_meta = extra_only.to_acp_meta_json(None).unwrap();
        assert!(
            extra_meta.get("defaultProvider").is_none(),
            "extra-only bundle must omit defaultProvider: {extra_meta}"
        );
        assert_eq!(
            extra_only.to_acp_meta_json(Some("corp-anth")).unwrap()["defaultProvider"],
            "corp-anth"
        );
    }
}
