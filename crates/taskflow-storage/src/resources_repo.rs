use crate::crypto::MASTER_KEY_ID;
use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use base64::{Engine as _, engine::general_purpose};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use taskflow_proto::{
    CreateCredentialRequest, CreateSharedResourceRequest, CredentialKind, CredentialListQuery,
    CredentialReferenceItem, CredentialReferencesResponse, CredentialSecretPayload,
    CredentialSummary, GitRepoSource, MAX_CREDENTIAL_KV_ENTRIES, PatchCredentialRequest,
    PatchSharedResourceRequest, ProcessDataStoreConfig, ResolvedDirectCredentialView,
    ResolvedEndpointView, ResolvedEnvVarView, ResolvedKvConfigView, ResolvedSecretEntry,
    ResolvedServerView, ResolvedSlotRefView, ResolvedSshKeyMaterial,
    ResolvedWorkspaceResourcesPayload, ResourceBindingTarget, ResourceConflictDetail,
    ResourceCredentialSlot, SharedResource, SharedResourceKind, SharedResourceListQuery,
    SharedResourceReferenceItem, SharedResourceReferencesResponse, SharedResourceSpec,
    TaskFlowError, TaskFlowResult, Workspace, WorkspaceAutoReviewOverride,
    WorkspaceResourceBinding, WorkspaceResourceBindingInput, WorkspaceResourcesView,
    build_workorch_llm_env_from_endpoint, build_workorch_provider_spec_from_endpoint,
    derive_kv_env_segment, normalize_env_segment, parse_credential_ref_id,
    validate_credential_metadata, validate_entity_id, validate_env_alias_name, validate_kv_key,
    validate_resource_alias, validate_resource_alias_prefix, validate_server_host,
    validate_slot_role, validate_ssh_username,
};
use uuid::Uuid;

pub const RUNTIME_SSH_DIR_PLACEHOLDER: &str = "__TASKFLOW_RUNTIME_SSH_DIR__";

#[derive(FromRow)]
struct CredentialRow {
    credential_id: String,
    name: String,
    kind: String,
    owner_group: String,
    tags_json: String,
    description: String,
    masked_preview: String,
    header_name: Option<String>,
    scheme: Option<String>,
    secret_nonce: Vec<u8>,
    secret_cipher: Vec<u8>,
    #[allow(dead_code)]
    master_key_id: String,
    revision: i64,
    created_at: String,
    updated_at: String,
    rotated_at: Option<String>,
}

impl CredentialRow {
    fn into_summary(self, reference_count: u64) -> TaskFlowResult<CredentialSummary> {
        let kind = CredentialKind::parse(&self.kind).ok_or_else(|| {
            TaskFlowError::Internal(format!("invalid credential kind '{}'", self.kind))
        })?;
        let tags: Vec<String> = serde_json::from_str(&self.tags_json).unwrap_or_default();
        Ok(CredentialSummary {
            credential_id: self.credential_id,
            name: self.name,
            kind,
            owner_group: self.owner_group,
            tags,
            description: self.description,
            masked_preview: self.masked_preview,
            header_name: self.header_name,
            scheme: self.scheme,
            revision: self.revision,
            reference_count,
            created_at: self.created_at,
            updated_at: self.updated_at,
            rotated_at: self.rotated_at,
        })
    }
}

#[derive(FromRow)]
struct SharedResourceRow {
    resource_id: String,
    name: String,
    #[allow(dead_code)]
    kind: String,
    default_alias: String,
    owner_group: String,
    tags_json: String,
    description: String,
    spec_json: String,
    revision: i64,
    created_at: String,
    updated_at: String,
}

impl SharedResourceRow {
    fn into_model(self, bound_workspace_count: u64) -> TaskFlowResult<SharedResource> {
        let tags: Vec<String> = serde_json::from_str(&self.tags_json).unwrap_or_default();
        let spec: SharedResourceSpec = serde_json::from_str(&self.spec_json).map_err(|e| {
            TaskFlowError::Internal(format!(
                "corrupt shared_resource spec for '{}': {e}",
                self.resource_id
            ))
        })?;
        Ok(SharedResource {
            resource_id: self.resource_id,
            name: self.name,
            default_alias: self.default_alias,
            owner_group: self.owner_group,
            tags,
            description: self.description,
            spec,
            revision: self.revision,
            bound_workspace_count,
            system_reference_count: 0,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct BindingRow {
    binding_id: String,
    workspace_id: String,
    #[allow(dead_code)]
    mode: String,
    target_json: String,
    read_only_note: Option<String>,
    created_at: String,
    updated_at: String,
}

impl BindingRow {
    fn into_model(self) -> TaskFlowResult<WorkspaceResourceBinding> {
        let target: ResourceBindingTarget =
            serde_json::from_str(&self.target_json).map_err(|e| {
                TaskFlowError::Internal(format!(
                    "corrupt workspace binding '{}' target_json: {e}",
                    self.binding_id
                ))
            })?;
        Ok(WorkspaceResourceBinding {
            binding_id: self.binding_id,
            workspace_id: self.workspace_id,
            target,
            read_only_notice: self.read_only_note,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct WorkspaceBriefRow {
    workspace_id: String,
    name: String,
    git_source_json: String,
    process_data_store_json: Option<String>,
    acp_llm_endpoint_resource_id: Option<String>,
    acp_llm_extra_endpoint_resource_ids_json: Option<String>,
    auto_review_override_json: Option<String>,
}

#[derive(FromRow)]
struct GovernanceProfileBriefRow {
    profile_id: String,
    name: String,
    spec_json: String,
}

#[derive(FromRow)]
struct PinnedGovernanceReviewBriefRow {
    workspace_id: String,
    profile_id: String,
    profile_name: String,
    pinned_revision: i64,
    spec_json: String,
}

fn is_system_resource_ref(target_kind: &str) -> bool {
    matches!(
        target_kind,
        "DRAFT_TRIAGE_LLM"
            | "WORKSPACE_ACP_LLM"
            | "WORKSPACE_ACP_LLM_EXTRA"
            | "WORKSPACE_REVIEW_LLM"
            | "GOVERNANCE_REVIEW_LLM"
    )
}

fn extract_review_llm_endpoint_id_from_override(raw: Option<&str>) -> Option<String> {
    let ov: WorkspaceAutoReviewOverride = serde_json::from_str(raw?).ok()?;
    ov.review_llm_endpoint_resource_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn extract_review_llm_endpoint_id_from_profile_spec(raw: &str) -> Option<String> {
    let spec: taskflow_proto::GovernanceProfileSpec = serde_json::from_str(raw).ok()?;
    spec.review_policy
        .review_llm_endpoint_resource_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn select_endpoint_api_token_slot<'a>(
    spec: &'a SharedResourceSpec,
    cred_row_map: &HashMap<&str, &CredentialRow>,
) -> Option<&'a ResourceCredentialSlot> {
    let slots = spec.credential_slots();
    for preferred in ["api_token", "token", "api_key", "default"] {
        if let Some(slot) = slots.iter().find(|s| {
            s.role.trim().eq_ignore_ascii_case(preferred)
                && cred_row_map
                    .get(s.credential_id.as_str())
                    .and_then(|c| CredentialKind::parse(&c.kind))
                    == Some(CredentialKind::ApiToken)
        }) {
            return Some(slot);
        }
    }
    slots.iter().find(|s| {
        cred_row_map
            .get(s.credential_id.as_str())
            .and_then(|c| CredentialKind::parse(&c.kind))
            == Some(CredentialKind::ApiToken)
    })
}

pub(crate) fn clean_tags(tags: Vec<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in tags {
        let t = raw.trim();
        if !t.is_empty() && seen.insert(t.to_string()) {
            out.push(t.to_string());
        }
    }
    out
}

fn selector_matches_resource(
    owner_group: Option<&str>,
    required_tags: &[String],
    kinds: &[SharedResourceKind],
    res: &SharedResource,
) -> bool {
    if let Some(grp) = owner_group
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"))
        && res.owner_group != grp
    {
        return false;
    }
    if !kinds.is_empty() && !kinds.contains(&res.spec.kind()) {
        return false;
    }
    for req_tag in required_tags {
        let rt = req_tag.trim();
        if !rt.is_empty() && !res.tags.iter().any(|t| t == rt) {
            return false;
        }
    }
    true
}

impl TaskFlowRepo {
    async fn load_all_credentials_rows_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<CredentialRow>> {
        sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials ORDER BY created_at DESC",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)
    }

    pub(crate) async fn load_all_resources_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<SharedResource>> {
        let rows: Vec<SharedResourceRow> = sqlx::query_as(
            "SELECT resource_id, name, kind, default_alias, owner_group, tags_json, description, spec_json, revision, created_at, updated_at FROM shared_resources ORDER BY created_at DESC",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(|r| r.into_model(0)).collect()
    }

    pub(crate) async fn load_all_bindings_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<WorkspaceResourceBinding>> {
        let rows: Vec<BindingRow> = sqlx::query_as(
            "SELECT binding_id, workspace_id, mode, target_json, read_only_note, created_at, updated_at FROM workspace_resource_bindings ORDER BY created_at ASC, rowid ASC",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(BindingRow::into_model).collect()
    }

    async fn load_workspace_bindings_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<WorkspaceResourceBinding>> {
        let rows: Vec<BindingRow> = sqlx::query_as(
            "SELECT binding_id, workspace_id, mode, target_json, read_only_note, created_at, updated_at FROM workspace_resource_bindings WHERE workspace_id = ? ORDER BY created_at ASC, rowid ASC",
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        rows.into_iter().map(BindingRow::into_model).collect()
    }

    async fn load_workspace_briefs_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<WorkspaceBriefRow>> {
        sqlx::query_as(
            "SELECT workspace_id, name, git_source_json, process_data_store_json, acp_llm_endpoint_resource_id, acp_llm_extra_endpoint_resource_ids_json, auto_review_override_json FROM workspaces",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)
    }

    async fn load_governance_profile_briefs_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<GovernanceProfileBriefRow>> {
        sqlx::query_as("SELECT profile_id, name, spec_json FROM governance_profiles")
            .fetch_all(&mut **tx)
            .await
            .map_err(db_err)
    }

    async fn load_pinned_governance_review_briefs_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Vec<PinnedGovernanceReviewBriefRow>> {
        sqlx::query_as(
            r#"
            SELECT b.workspace_id, b.profile_id, p.name AS profile_name, b.pinned_revision, r.spec_json
            FROM workspace_governance_bindings b
            JOIN governance_profiles p ON p.profile_id = b.profile_id
            JOIN governance_profile_revisions r
              ON r.profile_id = b.profile_id
             AND r.revision = b.pinned_revision
            WHERE b.version_mode = 'PINNED_REVISION'
            "#,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)
    }

    pub(crate) async fn validate_endpoint_resource_exists_tx(
        tx: &mut Transaction<'_, Sqlite>,
        resource_id: &str,
        field_name: &str,
    ) -> TaskFlowResult<()> {
        let row: Option<(String,)> =
            sqlx::query_as("SELECT kind FROM shared_resources WHERE resource_id = ? LIMIT 1")
                .bind(resource_id)
                .fetch_optional(&mut **tx)
                .await
                .map_err(db_err)?;
        match row {
            Some((kind,)) if kind.eq_ignore_ascii_case("ENDPOINT") => Ok(()),
            Some((kind,)) => Err(TaskFlowError::InvalidRequest(format!(
                "{field_name} '{resource_id}' must be an ENDPOINT shared resource (got {kind})"
            ))),
            None => Err(TaskFlowError::InvalidRequest(format!(
                "{field_name} '{resource_id}' does not exist"
            ))),
        }
    }

    fn compute_credential_references(
        credential_id: &str,
        resources: &[SharedResource],
        bindings: &[WorkspaceResourceBinding],
        workspaces: &[WorkspaceBriefRow],
    ) -> Vec<CredentialReferenceItem> {
        let mut refs = Vec::new();
        let ws_names: HashMap<&str, &str> = workspaces
            .iter()
            .map(|w| (w.workspace_id.as_str(), w.name.as_str()))
            .collect();

        for res in resources {
            for slot in res.spec.credential_slots() {
                if slot.credential_id == credential_id {
                    refs.push(CredentialReferenceItem {
                        target_kind: "SHARED_RESOURCE".to_string(),
                        target_id: res.resource_id.clone(),
                        target_name: res.name.clone(),
                        detail: format!("slot '{}' ({})", slot.role, res.default_alias),
                    });
                }
            }
        }
        for b in bindings {
            if let ResourceBindingTarget::DirectCredential {
                credential_id: cid,
                alias,
                ..
            } = &b.target
                && cid == credential_id
            {
                let ws_name = ws_names
                    .get(b.workspace_id.as_str())
                    .copied()
                    .unwrap_or(&b.workspace_id);
                refs.push(CredentialReferenceItem {
                    target_kind: "WORKSPACE_BINDING".to_string(),
                    target_id: b.workspace_id.clone(),
                    target_name: ws_name.to_string(),
                    detail: format!("direct alias '{alias}'"),
                });
            }
        }
        for ws in workspaces {
            if let Ok(GitRepoSource::External {
                credential_ref: Some(ref cref),
                ..
            }) = serde_json::from_str::<GitRepoSource>(&ws.git_source_json)
                && parse_credential_ref_id(cref) == Some(credential_id)
            {
                refs.push(CredentialReferenceItem {
                    target_kind: "WORKSPACE_GIT".to_string(),
                    target_id: ws.workspace_id.clone(),
                    target_name: ws.name.clone(),
                    detail: "git_source.credential_ref".to_string(),
                });
            }
            if let Some(ref pds_json) = ws.process_data_store_json
                && let Ok(pds) = serde_json::from_str::<ProcessDataStoreConfig>(pds_json)
            {
                if pds
                    .credential_ref
                    .as_deref()
                    .and_then(parse_credential_ref_id)
                    == Some(credential_id)
                {
                    refs.push(CredentialReferenceItem {
                        target_kind: "WORKSPACE_PDS".to_string(),
                        target_id: ws.workspace_id.clone(),
                        target_name: ws.name.clone(),
                        detail: "process_data_store.credential_ref".to_string(),
                    });
                }
                for repo in &pds.repos {
                    if repo
                        .credential_ref
                        .as_deref()
                        .and_then(parse_credential_ref_id)
                        == Some(credential_id)
                    {
                        refs.push(CredentialReferenceItem {
                            target_kind: "WORKSPACE_PDS".to_string(),
                            target_id: ws.workspace_id.clone(),
                            target_name: ws.name.clone(),
                            detail: format!(
                                "process_data_store.repos.{}.credential_ref",
                                repo.repo_id
                            ),
                        });
                    }
                }
            }
        }
        refs
    }

    async fn load_draft_triage_llm_endpoint_tx(
        tx: &mut Transaction<'_, Sqlite>,
    ) -> TaskFlowResult<Option<(String, String)>> {
        let row: Option<(String, Option<String>)> = sqlx::query_as(
            "SELECT mode, llm_endpoint_resource_id FROM draft_triage_settings WHERE singleton_id = 1",
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        Ok(row.and_then(|(mode, res_id)| {
            let trimmed = res_id?.trim().to_string();
            if trimmed.is_empty() {
                None
            } else {
                Some((mode, trimmed))
            }
        }))
    }

    fn compute_resource_references(
        resource: &SharedResource,
        all_resources: &[SharedResource],
        bindings: &[WorkspaceResourceBinding],
        workspaces: &[WorkspaceBriefRow],
        governance_profiles: &[GovernanceProfileBriefRow],
        pinned_governance_reviews: &[PinnedGovernanceReviewBriefRow],
        draft_triage_llm: Option<&(String, String)>,
    ) -> SharedResourceReferencesResponse {
        let ws_names: HashMap<&str, &str> = workspaces
            .iter()
            .map(|w| (w.workspace_id.as_str(), w.name.as_str()))
            .collect();
        let mut refs = Vec::new();
        let mut direct_count = 0u64;
        let mut selector_workspaces = BTreeSet::new();

        for b in bindings {
            match &b.target {
                ResourceBindingTarget::DirectResource {
                    resource_id: rid,
                    alias_override,
                    ..
                } if rid == &resource.resource_id => {
                    direct_count += 1;
                    let ws_name = ws_names
                        .get(b.workspace_id.as_str())
                        .copied()
                        .unwrap_or(&b.workspace_id);
                    let effective = alias_override.as_deref().unwrap_or(&resource.default_alias);
                    refs.push(SharedResourceReferenceItem {
                        target_kind: "WORKSPACE_DIRECT".to_string(),
                        target_id: b.workspace_id.clone(),
                        target_name: ws_name.to_string(),
                        detail: format!("direct mount as '{effective}'"),
                    });
                }
                ResourceBindingTarget::ResourceSelector {
                    owner_group,
                    required_tags,
                    kinds,
                    alias_prefix,
                } if selector_matches_resource(
                    owner_group.as_deref(),
                    required_tags,
                    kinds,
                    resource,
                ) && selector_workspaces.insert(b.workspace_id.clone()) =>
                {
                    let ws_name = ws_names
                        .get(b.workspace_id.as_str())
                        .copied()
                        .unwrap_or(&b.workspace_id);
                    let pfx = alias_prefix.as_deref().unwrap_or("");
                    refs.push(SharedResourceReferenceItem {
                        target_kind: "WORKSPACE_SELECTOR".to_string(),
                        target_id: b.workspace_id.clone(),
                        target_name: ws_name.to_string(),
                        detail: format!("selector match (prefix '{pfx}')"),
                    });
                }
                _ => {}
            }
        }

        for other in all_resources {
            if other.resource_id != resource.resource_id
                && other.spec.bastion_resource_id() == Some(resource.resource_id.as_str())
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "SERVER_BASTION".to_string(),
                    target_id: other.resource_id.clone(),
                    target_name: other.name.clone(),
                    detail: format!("bastion jump host for '{}'", other.default_alias),
                });
            }
        }

        if let Some((mode, llm_res_id)) = draft_triage_llm
            && llm_res_id == &resource.resource_id
        {
            direct_count += 1;
            refs.push(SharedResourceReferenceItem {
                target_kind: "DRAFT_TRIAGE_LLM".to_string(),
                target_id: "draft_triage_settings".to_string(),
                target_name: "草案整理引擎 (LLM)".to_string(),
                detail: format!("draft_triage_settings.llm_endpoint_resource_id (mode: {mode})"),
            });
        }

        for ws in workspaces {
            if ws.acp_llm_endpoint_resource_id.as_deref().map(str::trim)
                == Some(resource.resource_id.as_str())
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "WORKSPACE_ACP_LLM".to_string(),
                    target_id: ws.workspace_id.clone(),
                    target_name: ws.name.clone(),
                    detail: "workspaces.acp_llm_endpoint_resource_id".to_string(),
                });
            }
            if ws
                .acp_llm_extra_endpoint_resource_ids_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
                .is_some_and(|ids| ids.iter().any(|id| id.trim() == resource.resource_id))
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "WORKSPACE_ACP_LLM_EXTRA".to_string(),
                    target_id: ws.workspace_id.clone(),
                    target_name: ws.name.clone(),
                    detail: "workspaces.acp_llm_extra_endpoint_resource_ids".to_string(),
                });
            }
            if extract_review_llm_endpoint_id_from_override(ws.auto_review_override_json.as_deref())
                .as_deref()
                == Some(resource.resource_id.as_str())
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "WORKSPACE_REVIEW_LLM".to_string(),
                    target_id: ws.workspace_id.clone(),
                    target_name: ws.name.clone(),
                    detail: "auto_review_override.review_llm_endpoint_resource_id".to_string(),
                });
            }
        }

        for gp in governance_profiles {
            if extract_review_llm_endpoint_id_from_profile_spec(&gp.spec_json).as_deref()
                == Some(resource.resource_id.as_str())
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "GOVERNANCE_REVIEW_LLM".to_string(),
                    target_id: gp.profile_id.clone(),
                    target_name: gp.name.clone(),
                    detail: "review_policy.review_llm_endpoint_resource_id".to_string(),
                });
            }
        }

        for pg in pinned_governance_reviews {
            if extract_review_llm_endpoint_id_from_profile_spec(&pg.spec_json).as_deref()
                == Some(resource.resource_id.as_str())
            {
                direct_count += 1;
                refs.push(SharedResourceReferenceItem {
                    target_kind: "GOVERNANCE_REVIEW_LLM".to_string(),
                    target_id: pg.profile_id.clone(),
                    target_name: pg.profile_name.clone(),
                    detail: format!(
                        "workspace {} pinned rev.{} review_policy.review_llm_endpoint_resource_id",
                        pg.workspace_id, pg.pinned_revision
                    ),
                });
            }
        }

        SharedResourceReferencesResponse {
            resource_id: resource.resource_id.clone(),
            direct_reference_count: direct_count,
            selector_match_count: selector_workspaces.len() as u64,
            references: refs,
        }
    }

    pub async fn list_credentials(
        &self,
        q: &CredentialListQuery,
    ) -> TaskFlowResult<Vec<CredentialSummary>> {
        let mut tx = self.begin_read().await?;
        let cred_rows = Self::load_all_credentials_rows_tx(&mut tx).await?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;

        let kind_filter = q
            .kind
            .as_deref()
            .filter(|s| !s.trim().is_empty() && !s.eq_ignore_ascii_case("all"))
            .and_then(CredentialKind::parse);
        if q.kind
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && !s.eq_ignore_ascii_case("all"))
            && kind_filter.is_none()
        {
            return Ok(Vec::new());
        }
        let group_filter = q
            .group
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let text_q =
            q.q.as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty());

        let mut out = Vec::new();
        for row in cred_rows {
            let ref_count = Self::compute_credential_references(
                &row.credential_id,
                &resources,
                &bindings,
                &workspaces,
            )
            .len() as u64;
            let summary = row.into_summary(ref_count)?;
            if let Some(k) = kind_filter
                && summary.kind != k
            {
                continue;
            }
            if let Some(grp) = group_filter
                && summary.owner_group != grp
            {
                continue;
            }
            if let Some(ref needle) = text_q {
                let hay = format!(
                    "{} {} {} {} {}",
                    summary.credential_id,
                    summary.name,
                    summary.owner_group,
                    summary.description,
                    summary.tags.join(" ")
                )
                .to_ascii_lowercase();
                if !hay.contains(needle) {
                    continue;
                }
            }
            out.push(summary);
        }
        Ok(out)
    }

    pub async fn get_credential_summary(&self, id: &str) -> TaskFlowResult<CredentialSummary> {
        let mut tx = self.begin_read().await?;
        let row: Option<CredentialRow> = sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row =
            row.ok_or_else(|| TaskFlowError::NotFound(format!("credential '{id}' not found")))?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;
        let ref_count = Self::compute_credential_references(id, &resources, &bindings, &workspaces)
            .len() as u64;
        row.into_summary(ref_count)
    }

    pub async fn decrypt_credential_secret(
        &self,
        id: &str,
    ) -> TaskFlowResult<(CredentialSummary, CredentialSecretPayload)> {
        let row: Option<CredentialRow> = sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
        )
        .bind(id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        let row =
            row.ok_or_else(|| TaskFlowError::NotFound(format!("credential '{id}' not found")))?;
        let kind = CredentialKind::parse(&row.kind).ok_or_else(|| {
            TaskFlowError::Internal(format!("invalid credential kind '{}'", row.kind))
        })?;
        let payload = self.master_key.decrypt_secret(
            &row.credential_id,
            kind,
            row.revision,
            &row.secret_nonce,
            &row.secret_cipher,
        )?;
        let summary = row.into_summary(0)?;
        Ok((summary, payload))
    }

    pub async fn create_credential(
        &self,
        req: CreateCredentialRequest,
    ) -> TaskFlowResult<CredentialSummary> {
        validate_credential_metadata(&req.name, &req.owner_group, &req.tags, &req.description)?;
        let name = req.name.trim().to_string();
        req.payload.validate()?;
        let normalized_payload = normalize_credential_payload(req.payload);

        let credential_id = match req
            .credential_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                validate_entity_id(raw, "credential_id")?;
                raw.to_string()
            }
            None => format!(
                "CRED-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            ),
        };
        let kind = normalized_payload.kind();
        let owner_group = {
            let g = req.owner_group.trim();
            if g.is_empty() { "default" } else { g }.to_string()
        };
        let tags = clean_tags(req.tags);
        let tags_json = serde_json::to_string(&tags).unwrap_or_else(|_| "[]".to_string());
        let masked_preview = normalized_payload.masked_preview();
        let header_name = normalized_payload.header_name();
        let scheme = normalized_payload.scheme();
        let revision = 1i64;
        let (nonce, cipher) =
            self.master_key
                .encrypt_secret(&credential_id, kind, revision, &normalized_payload)?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT credential_id FROM credentials WHERE credential_id = ?")
                .bind(&credential_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "credential '{credential_id}' already exists"
            )));
        }
        sqlx::query(
            r#"
            INSERT INTO credentials (
                credential_id, name, kind, owner_group, tags_json, description,
                masked_preview, header_name, scheme, secret_nonce, secret_cipher,
                master_key_id, revision, created_at, updated_at, rotated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL)
            "#,
        )
        .bind(&credential_id)
        .bind(&name)
        .bind(kind.as_str())
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(req.description.trim())
        .bind(&masked_preview)
        .bind(&header_name)
        .bind(&scheme)
        .bind(&nonce)
        .bind(&cipher)
        .bind(MASTER_KEY_ID)
        .bind(revision)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;

        Ok(CredentialSummary {
            credential_id,
            name,
            kind,
            owner_group,
            tags,
            description: req.description.trim().to_string(),
            masked_preview,
            header_name,
            scheme,
            revision,
            reference_count: 0,
            created_at: now.clone(),
            updated_at: now,
            rotated_at: None,
        })
    }

    pub async fn patch_credential(
        &self,
        id: &str,
        req: PatchCredentialRequest,
    ) -> TaskFlowResult<CredentialSummary> {
        let mut tx = self.begin_write().await?;
        let row: Option<CredentialRow> = sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row =
            row.ok_or_else(|| TaskFlowError::NotFound(format!("credential '{id}' not found")))?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
        )
        .await?;

        let raw_name = req.name.as_deref().unwrap_or(&row.name);
        let raw_group = req.owner_group.as_deref().unwrap_or(&row.owner_group);
        let raw_tags = match req.tags {
            Some(t) => t,
            None => serde_json::from_str(&row.tags_json).unwrap_or_default(),
        };
        let raw_desc = req.description.as_deref().unwrap_or(&row.description);
        validate_credential_metadata(raw_name, raw_group, &raw_tags, raw_desc)?;

        let name = raw_name.trim().to_string();
        let owner_group = {
            let t = raw_group.trim();
            if t.is_empty() { "default" } else { t }.to_string()
        };
        let tags_json =
            serde_json::to_string(&clean_tags(raw_tags)).unwrap_or_else(|_| "[]".into());
        let description = raw_desc.trim().to_string();
        let now = now_utc_str();

        sqlx::query(
            "UPDATE credentials SET name = ?, owner_group = ?, tags_json = ?, description = ?, updated_at = ? WHERE credential_id = ?",
        )
        .bind(&name)
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(&description)
        .bind(&now)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
            &now,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;

        self.get_credential_summary(id).await
    }

    pub async fn rotate_credential(
        &self,
        id: &str,
        req: taskflow_proto::RotateCredentialRequest,
    ) -> TaskFlowResult<(CredentialSummary, Vec<String>)> {
        req.payload.validate()?;
        let normalized_payload = normalize_credential_payload(req.payload);

        let mut tx = self.begin_write().await?;
        let row: Option<CredentialRow> = sqlx::query_as(
            "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
        )
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        let row =
            row.ok_or_else(|| TaskFlowError::NotFound(format!("credential '{id}' not found")))?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
        )
        .await?;
        let existing_kind = CredentialKind::parse(&row.kind).ok_or_else(|| {
            TaskFlowError::Internal(format!("invalid credential kind '{}'", row.kind))
        })?;
        if normalized_payload.kind() != existing_kind {
            return Err(TaskFlowError::InvalidRequest(format!(
                "rotate payload kind {} does not match existing credential kind {}",
                normalized_payload.kind().as_str(),
                existing_kind.as_str()
            )));
        }

        if let CredentialSecretPayload::Password { ref username, .. } = normalized_payload {
            let resources = Self::load_all_resources_tx(&mut tx).await?;
            for res in &resources {
                if let SharedResourceSpec::Server {
                    credential_slots, ..
                } = &res.spec
                    && credential_slots
                        .iter()
                        .any(|s| s.role.trim() == "ssh" && s.credential_id.trim() == id)
                    && let Err(err) = validate_ssh_username(username)
                {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "cannot rotate credential '{id}' to an unsafe SSH username while bound to SERVER '{}' ssh slot: {err}",
                        res.resource_id
                    )));
                }
            }
        }

        let new_revision = row.revision + 1;
        let masked_preview = normalized_payload.masked_preview();
        let header_name = normalized_payload.header_name();
        let scheme = normalized_payload.scheme();
        let (nonce, cipher) =
            self.master_key
                .encrypt_secret(id, existing_kind, new_revision, &normalized_payload)?;
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE credentials
            SET masked_preview = ?, header_name = ?, scheme = ?,
                secret_nonce = ?, secret_cipher = ?, revision = ?,
                updated_at = ?, rotated_at = ?
            WHERE credential_id = ?
            "#,
        )
        .bind(&masked_preview)
        .bind(&header_name)
        .bind(&scheme)
        .bind(&nonce)
        .bind(&cipher)
        .bind(new_revision)
        .bind(&now)
        .bind(&now)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let affected_ws_ids = self
            .find_and_recompute_credential_affected_tx(&mut tx, id)
            .await?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
            &now,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;

        let summary = self.get_credential_summary(id).await?;
        Ok((summary, affected_ws_ids))
    }

    pub async fn get_credential_references(
        &self,
        id: &str,
    ) -> TaskFlowResult<CredentialReferencesResponse> {
        let mut tx = self.begin_read().await?;
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT credential_id FROM credentials WHERE credential_id = ?")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "credential '{id}' not found"
            )));
        }
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;

        let references =
            Self::compute_credential_references(id, &resources, &bindings, &workspaces);
        Ok(CredentialReferencesResponse {
            credential_id: id.to_string(),
            reference_count: references.len() as u64,
            references,
        })
    }

    pub async fn delete_credential(&self, id: &str) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let exists: Option<(String,)> =
            sqlx::query_as("SELECT credential_id FROM credentials WHERE credential_id = ?")
                .bind(id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if exists.is_none() {
            return Err(TaskFlowError::NotFound(format!(
                "credential '{id}' not found"
            )));
        }
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
        )
        .await?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        let references =
            Self::compute_credential_references(id, &resources, &bindings, &workspaces);
        if !references.is_empty() {
            let names: Vec<String> = references
                .iter()
                .map(|r| format!("{}:{} ({})", r.target_kind, r.target_id, r.detail))
                .collect();
            return Err(TaskFlowError::Conflict(format!(
                "credential '{id}' is still referenced by {} object(s): {}",
                references.len(),
                names.join("; ")
            )));
        }

        sqlx::query("DELETE FROM credentials WHERE credential_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        Self::cleanup_federation_asset_links_on_delete_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::Credential,
            id,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    // ============================================================
    // Shared Resources CRUD
    // ============================================================

    async fn validate_shared_resource_spec_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        resource_id: &str,
        spec: &SharedResourceSpec,
    ) -> TaskFlowResult<()> {
        match spec {
            SharedResourceSpec::Server {
                host,
                port,
                bastion_resource_id,
                credential_slots,
                ..
            } => {
                validate_server_host(host)?;
                if *port == 0 {
                    return Err(TaskFlowError::InvalidRequest(
                        "server port must be 1..=65535".into(),
                    ));
                }
                Self::validate_credential_slots_tx(tx, credential_slots).await?;
                for slot in credential_slots {
                    if slot.role.trim() != "ssh" {
                        continue;
                    }
                    let cid = slot.credential_id.trim();
                    let row: Option<CredentialRow> = sqlx::query_as(
                        "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
                    )
                    .bind(cid)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    if let Some(row) = row
                        && let Some(kind) = CredentialKind::parse(&row.kind)
                        && matches!(kind, CredentialKind::Password | CredentialKind::SshKey)
                    {
                        let dec = self.master_key.decrypt_secret(
                            &row.credential_id,
                            kind,
                            row.revision,
                            &row.secret_nonce,
                            &row.secret_cipher,
                        )?;
                        let uname = match dec {
                            CredentialSecretPayload::Password { username, .. }
                            | CredentialSecretPayload::SshKey { username, .. } => username,
                            _ => continue,
                        };
                        if let Err(err) = validate_ssh_username(&uname) {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "credential '{cid}' bound to SERVER ssh slot has unsafe SSH username: {err}"
                            )));
                        }
                    }
                }
                if let Some(bastion_id) = bastion_resource_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                {
                    if bastion_id == resource_id {
                        return Err(TaskFlowError::InvalidRequest(
                            "server cannot use itself as bastion_resource_id".into(),
                        ));
                    }
                    let all = Self::load_all_resources_tx(tx).await?;
                    let by_id: HashMap<&str, &SharedResource> =
                        all.iter().map(|r| (r.resource_id.as_str(), r)).collect();
                    let Some(bastion) = by_id.get(bastion_id) else {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "bastion_resource_id '{bastion_id}' not found"
                        )));
                    };
                    if bastion.spec.kind() != SharedResourceKind::Server {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "bastion_resource_id '{bastion_id}' must be a SERVER resource"
                        )));
                    }
                    let mut visited = HashSet::new();
                    visited.insert(resource_id.to_string());
                    let mut cursor = Some(bastion_id.to_string());
                    while let Some(cur) = cursor {
                        if !visited.insert(cur.clone()) {
                            return Err(TaskFlowError::InvalidRequest(format!(
                                "bastion chain cycle detected involving '{cur}'"
                            )));
                        }
                        cursor = by_id
                            .get(cur.as_str())
                            .and_then(|r| r.spec.bastion_resource_id().map(str::to_string));
                    }
                }
            }
            SharedResourceSpec::Endpoint {
                protocol,
                endpoint_url,
                credential_slots,
                ..
            } => {
                if protocol.trim().is_empty() || endpoint_url.trim().is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "endpoint protocol and endpoint_url cannot be empty".into(),
                    ));
                }
                Self::validate_credential_slots_tx(tx, credential_slots).await?;
            }
            SharedResourceSpec::KvConfig { entries } => {
                validate_kv_config_entries(entries)?;
            }
        }
        Ok(())
    }

    async fn validate_credential_slots_tx(
        tx: &mut Transaction<'_, Sqlite>,
        slots: &[ResourceCredentialSlot],
    ) -> TaskFlowResult<()> {
        let mut roles = HashSet::new();
        for slot in slots {
            validate_slot_role(&slot.role)?;
            if !roles.insert(slot.role.trim().to_string()) {
                return Err(TaskFlowError::Conflict(format!(
                    "duplicate credential slot role '{}'",
                    slot.role
                )));
            }
            let exists: Option<(String,)> =
                sqlx::query_as("SELECT credential_id FROM credentials WHERE credential_id = ?")
                    .bind(slot.credential_id.trim())
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db_err)?;
            if exists.is_none() {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "credential '{}' in slot '{}' not found",
                    slot.credential_id, slot.role
                )));
            }
        }
        Ok(())
    }

    pub async fn list_shared_resources(
        &self,
        q: &SharedResourceListQuery,
    ) -> TaskFlowResult<Vec<SharedResource>> {
        let mut tx = self.begin_read().await?;
        let mut resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        let governance_profiles = Self::load_governance_profile_briefs_tx(&mut tx).await?;
        let pinned_governance_reviews =
            Self::load_pinned_governance_review_briefs_tx(&mut tx).await?;
        let draft_triage_llm = Self::load_draft_triage_llm_endpoint_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;

        let all_snapshot = resources.clone();
        for res in &mut resources {
            let refs = Self::compute_resource_references(
                res,
                &all_snapshot,
                &bindings,
                &workspaces,
                &governance_profiles,
                &pinned_governance_reviews,
                draft_triage_llm.as_ref(),
            );
            let ws_count: BTreeSet<&str> = refs
                .references
                .iter()
                .filter(|r| {
                    r.target_kind == "WORKSPACE_DIRECT" || r.target_kind == "WORKSPACE_SELECTOR"
                })
                .map(|r| r.target_id.as_str())
                .collect();
            res.bound_workspace_count = ws_count.len() as u64;
            res.system_reference_count = refs
                .references
                .iter()
                .filter(|r| is_system_resource_ref(&r.target_kind))
                .count() as u64;
        }

        let kind_filter = q
            .kind
            .as_deref()
            .filter(|s| !s.trim().is_empty() && !s.eq_ignore_ascii_case("all"))
            .and_then(SharedResourceKind::parse);
        if q.kind
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty() && !s.eq_ignore_ascii_case("all"))
            && kind_filter.is_none()
        {
            return Ok(Vec::new());
        }
        let group_filter = q
            .group
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let tag_filter = q
            .tag
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all"));
        let text_q =
            q.q.as_deref()
                .map(|s| s.trim().to_ascii_lowercase())
                .filter(|s| !s.is_empty());

        Ok(resources
            .into_iter()
            .filter(|r| {
                if let Some(k) = kind_filter
                    && r.spec.kind() != k
                {
                    return false;
                }
                if let Some(grp) = group_filter
                    && r.owner_group != grp
                {
                    return false;
                }
                if let Some(tag) = tag_filter
                    && !r.tags.iter().any(|t| t == tag)
                {
                    return false;
                }
                if let Some(ref needle) = text_q {
                    let hay = format!(
                        "{} {} {} {} {} {}",
                        r.resource_id,
                        r.name,
                        r.default_alias,
                        r.owner_group,
                        r.description,
                        r.tags.join(" ")
                    )
                    .to_ascii_lowercase();
                    if !hay.contains(needle) {
                        return false;
                    }
                }
                true
            })
            .collect())
    }

    pub async fn resolve_workorch_single_endpoint_injection(
        &self,
        resource_id: &str,
    ) -> TaskFlowResult<
        Option<(
            taskflow_proto::WorkOrchProviderInjectionBundle,
            BTreeMap<String, String>,
            Vec<String>,
        )>,
    > {
        let clean_id = resource_id.trim();
        if clean_id.is_empty() {
            return Ok(None);
        }
        let res = match self.get_shared_resource(clean_id).await {
            Ok(r) => r,
            Err(TaskFlowError::NotFound(_)) => return Ok(None),
            Err(err) => return Err(err),
        };
        if res.spec.kind() != SharedResourceKind::Endpoint {
            return Ok(None);
        }
        let mut cred_rows = Vec::new();
        let mut tx = self.begin_read().await?;
        for slot in res.spec.credential_slots() {
            let row_opt: Option<CredentialRow> = sqlx::query_as(
                "SELECT credential_id, name, kind, owner_group, tags_json, description, masked_preview, header_name, scheme, secret_nonce, secret_cipher, master_key_id, revision, created_at, updated_at, rotated_at FROM credentials WHERE credential_id = ?",
            )
            .bind(&slot.credential_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some(row) = row_opt {
                cred_rows.push(row);
            }
        }
        tx.commit().await.map_err(db_err)?;

        let cred_row_map: HashMap<&str, &CredentialRow> = cred_rows
            .iter()
            .map(|r| (r.credential_id.as_str(), r))
            .collect();
        let mut api_token_val: Option<String> = None;
        let mut secrets = Vec::new();
        if let Some(slot) = select_endpoint_api_token_slot(&res.spec, &cred_row_map)
            && let Some(crow) = cred_row_map.get(slot.credential_id.as_str())
            && let Some(ckind) = CredentialKind::parse(&crow.kind)
        {
            let dec = self.master_key.decrypt_secret(
                &crow.credential_id,
                ckind,
                crow.revision,
                &crow.secret_nonce,
                &crow.secret_cipher,
            )?;
            if let CredentialSecretPayload::ApiToken { token, .. } = dec {
                let trimmed = token.trim();
                if !trimmed.is_empty() {
                    api_token_val = Some(trimmed.to_string());
                    if trimmed.len() >= 4 {
                        secrets.push(trimmed.to_string());
                    }
                }
            }
        }
        let alias = {
            let a = res.default_alias.trim();
            if a.is_empty() {
                res.resource_id.as_str()
            } else {
                a
            }
        };
        let env = build_workorch_llm_env_from_endpoint(&res.spec, api_token_val.as_deref())
            .unwrap_or_default();
        let Some(spec) =
            build_workorch_provider_spec_from_endpoint(alias, &res.spec, api_token_val.as_deref())
        else {
            return Ok(None);
        };
        let bundle = taskflow_proto::WorkOrchProviderInjectionBundle {
            default_provider: spec.name.clone(),
            has_primary_default: true,
            providers: vec![spec],
        };
        Ok(Some((bundle, env, secrets)))
    }

    pub async fn get_shared_resource(&self, id: &str) -> TaskFlowResult<SharedResource> {
        let mut tx = self.begin_read().await?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        let governance_profiles = Self::load_governance_profile_briefs_tx(&mut tx).await?;
        let pinned_governance_reviews =
            Self::load_pinned_governance_review_briefs_tx(&mut tx).await?;
        let draft_triage_llm = Self::load_draft_triage_llm_endpoint_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;

        let mut res = resources
            .iter()
            .find(|r| r.resource_id == id)
            .cloned()
            .ok_or_else(|| TaskFlowError::NotFound(format!("shared resource '{id}' not found")))?;
        let refs = Self::compute_resource_references(
            &res,
            &resources,
            &bindings,
            &workspaces,
            &governance_profiles,
            &pinned_governance_reviews,
            draft_triage_llm.as_ref(),
        );
        let ws_count: BTreeSet<&str> = refs
            .references
            .iter()
            .filter(|r| {
                r.target_kind == "WORKSPACE_DIRECT" || r.target_kind == "WORKSPACE_SELECTOR"
            })
            .map(|r| r.target_id.as_str())
            .collect();
        res.bound_workspace_count = ws_count.len() as u64;
        res.system_reference_count = refs
            .references
            .iter()
            .filter(|r| is_system_resource_ref(&r.target_kind))
            .count() as u64;
        Ok(res)
    }

    pub async fn create_shared_resource(
        &self,
        req: CreateSharedResourceRequest,
    ) -> TaskFlowResult<(SharedResource, Vec<String>)> {
        let name = req.name.trim().to_string();
        if name.is_empty() {
            return Err(TaskFlowError::InvalidRequest(
                "resource name cannot be empty".into(),
            ));
        }
        let default_alias = req.default_alias.trim().to_string();
        validate_resource_alias(&default_alias)?;

        validate_raw_kv_config_keys(&req.spec)?;
        let spec = normalize_shared_resource_spec(req.spec);
        let prefix = match spec.kind() {
            SharedResourceKind::Server => "SRV",
            SharedResourceKind::Endpoint => "EP",
            SharedResourceKind::KvConfig => "CFG",
        };
        let resource_id = match req
            .resource_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            Some(raw) => {
                validate_entity_id(raw, "resource_id")?;
                raw.to_string()
            }
            None => format!(
                "{prefix}-{}",
                Uuid::new_v4().simple().to_string()[..8].to_uppercase()
            ),
        };

        let mut tx = self.begin_write().await?;
        let id_exists: Option<(String,)> =
            sqlx::query_as("SELECT resource_id FROM shared_resources WHERE resource_id = ?")
                .bind(&resource_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(db_err)?;
        if id_exists.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "shared resource '{resource_id}' already exists"
            )));
        }
        let alias_exists: Option<(String,)> = sqlx::query_as(
            "SELECT resource_id FROM shared_resources WHERE LOWER(default_alias) = LOWER(?)",
        )
        .bind(&default_alias)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if alias_exists.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "default_alias '{default_alias}' is already in use"
            )));
        }

        self.validate_shared_resource_spec_tx(&mut tx, &resource_id, &spec)
            .await?;

        let owner_group = {
            let g = req.owner_group.trim();
            if g.is_empty() { "default" } else { g }.to_string()
        };
        let tags = clean_tags(req.tags);
        let tags_json = serde_json::to_string(&tags).unwrap_or_else(|_| "[]".to_string());
        let spec_json = serde_json::to_string(&spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec failed: {e}")))?;
        let now = now_utc_str();

        sqlx::query(
            r#"
            INSERT INTO shared_resources (
                resource_id, name, kind, default_alias, owner_group, tags_json,
                description, spec_json, revision, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?)
            "#,
        )
        .bind(&resource_id)
        .bind(&name)
        .bind(spec.kind().as_str())
        .bind(&default_alias)
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(req.description.trim())
        .bind(&spec_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let candidate = SharedResource {
            resource_id: resource_id.clone(),
            name,
            default_alias,
            owner_group,
            tags,
            description: req.description.trim().to_string(),
            spec,
            revision: 1,
            bound_workspace_count: 0,
            system_reference_count: 0,
            created_at: now.clone(),
            updated_at: now,
        };
        let affected_ws_ids = self
            .recompute_resource_affected_workspaces_tx(&mut tx, &candidate, &BTreeSet::new())
            .await?;
        tx.commit().await.map_err(db_err)?;

        let out = self.get_shared_resource(&resource_id).await?;
        Ok((out, affected_ws_ids))
    }

    pub async fn patch_shared_resource(
        &self,
        id: &str,
        req: PatchSharedResourceRequest,
    ) -> TaskFlowResult<(SharedResource, Vec<String>)> {
        let mut tx = self.begin_write().await?;
        let all_before = Self::load_all_resources_tx(&mut tx).await?;
        let old = all_before
            .iter()
            .find(|r| r.resource_id == id)
            .cloned()
            .ok_or_else(|| TaskFlowError::NotFound(format!("shared resource '{id}' not found")))?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedResource,
            id,
        )
        .await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let before_affected =
            Self::collect_affected_workspaces_for_resource(&old, &bindings, &all_before);

        let name = match req.name {
            Some(n) => {
                let t = n.trim().to_string();
                if t.is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "resource name cannot be empty".into(),
                    ));
                }
                t
            }
            None => old.name.clone(),
        };
        let default_alias = match req.default_alias {
            Some(a) => {
                let t = a.trim().to_string();
                validate_resource_alias(&t)?;
                if !t.eq_ignore_ascii_case(&old.default_alias) {
                    let conflict: Option<(String,)> = sqlx::query_as(
                        "SELECT resource_id FROM shared_resources WHERE LOWER(default_alias) = LOWER(?) AND resource_id != ?",
                    )
                    .bind(&t)
                    .bind(id)
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    if conflict.is_some() {
                        return Err(TaskFlowError::Conflict(format!(
                            "default_alias '{t}' is already in use"
                        )));
                    }
                }
                t
            }
            None => old.default_alias.clone(),
        };
        let owner_group = match req.owner_group {
            Some(g) => {
                let t = g.trim();
                if t.is_empty() { "default" } else { t }.to_string()
            }
            None => old.owner_group.clone(),
        };
        let tags = req.tags.map(clean_tags).unwrap_or_else(|| old.tags.clone());
        let description = req
            .description
            .map(|d| d.trim().to_string())
            .unwrap_or_else(|| old.description.clone());
        let spec = match req.spec {
            Some(raw_s) => {
                validate_raw_kv_config_keys(&raw_s)?;
                let s = normalize_shared_resource_spec(raw_s);
                if s.kind() != SharedResourceKind::Server {
                    let has_dependents = all_before.iter().any(|other| {
                        other.resource_id != id && other.spec.bastion_resource_id() == Some(id)
                    });
                    if has_dependents {
                        return Err(TaskFlowError::Conflict(format!(
                            "resource '{id}' is used as bastion jump host and must remain SERVER"
                        )));
                    }
                }
                if s.kind() != SharedResourceKind::Endpoint {
                    let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
                    let governance_profiles =
                        Self::load_governance_profile_briefs_tx(&mut tx).await?;
                    let pinned_governance_reviews =
                        Self::load_pinned_governance_review_briefs_tx(&mut tx).await?;
                    let draft_triage_llm = Self::load_draft_triage_llm_endpoint_tx(&mut tx).await?;
                    let refs = Self::compute_resource_references(
                        &old,
                        &all_before,
                        &bindings,
                        &workspaces,
                        &governance_profiles,
                        &pinned_governance_reviews,
                        draft_triage_llm.as_ref(),
                    );
                    if refs
                        .references
                        .iter()
                        .any(|r| is_system_resource_ref(&r.target_kind))
                    {
                        return Err(TaskFlowError::Conflict(format!(
                            "resource '{id}' is referenced as an LLM endpoint and must remain ENDPOINT"
                        )));
                    }
                }
                self.validate_shared_resource_spec_tx(&mut tx, id, &s)
                    .await?;
                s
            }
            None => old.spec.clone(),
        };

        let tags_json = serde_json::to_string(&tags).unwrap_or_else(|_| "[]".to_string());
        let spec_json = serde_json::to_string(&spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec failed: {e}")))?;
        let new_rev = old.revision + 1;
        let now = now_utc_str();

        sqlx::query(
            r#"
            UPDATE shared_resources
            SET name = ?, kind = ?, default_alias = ?, owner_group = ?,
                tags_json = ?, description = ?, spec_json = ?, revision = ?, updated_at = ?
            WHERE resource_id = ?
            "#,
        )
        .bind(&name)
        .bind(spec.kind().as_str())
        .bind(&default_alias)
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(&description)
        .bind(&spec_json)
        .bind(new_rev)
        .bind(&now)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let updated = SharedResource {
            resource_id: id.to_string(),
            name,
            default_alias,
            owner_group,
            tags,
            description,
            spec,
            revision: new_rev,
            bound_workspace_count: 0,
            system_reference_count: 0,
            created_at: old.created_at,
            updated_at: now,
        };
        let affected_ws_ids = self
            .recompute_resource_affected_workspaces_tx(&mut tx, &updated, &before_affected)
            .await?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedResource,
            id,
            &updated.updated_at,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;

        let out = self.get_shared_resource(id).await?;
        Ok((out, affected_ws_ids))
    }

    pub async fn get_shared_resource_references(
        &self,
        id: &str,
    ) -> TaskFlowResult<SharedResourceReferencesResponse> {
        let mut tx = self.begin_read().await?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let res = resources
            .iter()
            .find(|r| r.resource_id == id)
            .cloned()
            .ok_or_else(|| TaskFlowError::NotFound(format!("shared resource '{id}' not found")))?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        let governance_profiles = Self::load_governance_profile_briefs_tx(&mut tx).await?;
        let pinned_governance_reviews =
            Self::load_pinned_governance_review_briefs_tx(&mut tx).await?;
        let draft_triage_llm = Self::load_draft_triage_llm_endpoint_tx(&mut tx).await?;
        tx.commit().await.map_err(db_err)?;

        Ok(Self::compute_resource_references(
            &res,
            &resources,
            &bindings,
            &workspaces,
            &governance_profiles,
            &pinned_governance_reviews,
            draft_triage_llm.as_ref(),
        ))
    }

    pub async fn delete_shared_resource(&self, id: &str) -> TaskFlowResult<Vec<String>> {
        let mut tx = self.begin_write().await?;
        let resources = Self::load_all_resources_tx(&mut tx).await?;
        let res = resources
            .iter()
            .find(|r| r.resource_id == id)
            .cloned()
            .ok_or_else(|| TaskFlowError::NotFound(format!("shared resource '{id}' not found")))?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedResource,
            id,
        )
        .await?;
        let bindings = Self::load_all_bindings_tx(&mut tx).await?;
        let workspaces = Self::load_workspace_briefs_tx(&mut tx).await?;
        let governance_profiles = Self::load_governance_profile_briefs_tx(&mut tx).await?;
        let pinned_governance_reviews =
            Self::load_pinned_governance_review_briefs_tx(&mut tx).await?;
        let draft_triage_llm = Self::load_draft_triage_llm_endpoint_tx(&mut tx).await?;
        let refs = Self::compute_resource_references(
            &res,
            &resources,
            &bindings,
            &workspaces,
            &governance_profiles,
            &pinned_governance_reviews,
            draft_triage_llm.as_ref(),
        );
        if refs.direct_reference_count > 0 {
            let direct: Vec<String> = refs
                .references
                .iter()
                .filter(|r| r.target_kind != "WORKSPACE_SELECTOR")
                .map(|r| format!("{}:{} ({})", r.target_kind, r.target_id, r.detail))
                .collect();
            return Err(TaskFlowError::Conflict(format!(
                "shared resource '{id}' has direct references: {}",
                direct.join("; ")
            )));
        }

        let affected: Vec<String> =
            Self::collect_affected_workspaces_for_resource(&res, &bindings, &resources)
                .into_iter()
                .collect();

        sqlx::query("DELETE FROM shared_resources WHERE resource_id = ?")
            .bind(id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        Self::cleanup_federation_asset_links_on_delete_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::SharedResource,
            id,
        )
        .await?;

        for ws_id in &affected {
            self.recompute_workspace_digest_tx(&mut tx, ws_id).await?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(affected)
    }

    // ============================================================
    // Affected Workspace Discovery & Digest Recomputation
    // ============================================================

    pub(crate) fn collect_affected_workspaces_for_resource(
        res: &SharedResource,
        bindings: &[WorkspaceResourceBinding],
        all_resources: &[SharedResource],
    ) -> BTreeSet<String> {
        let mut target_res_ids = HashSet::new();
        target_res_ids.insert(res.resource_id.clone());
        // Include servers whose bastion chain passes through `res`.
        let mut changed = true;
        while changed {
            changed = false;
            for other in all_resources {
                if let Some(bastion) = other.spec.bastion_resource_id()
                    && target_res_ids.contains(bastion)
                    && target_res_ids.insert(other.resource_id.clone())
                {
                    changed = true;
                }
            }
        }

        let mut ws_ids = BTreeSet::new();
        for b in bindings {
            match &b.target {
                ResourceBindingTarget::DirectResource { resource_id, .. }
                    if target_res_ids.contains(resource_id) =>
                {
                    ws_ids.insert(b.workspace_id.clone());
                }
                ResourceBindingTarget::ResourceSelector {
                    owner_group,
                    required_tags,
                    kinds,
                    ..
                } if all_resources.iter().any(|r| {
                    target_res_ids.contains(&r.resource_id)
                        && selector_matches_resource(
                            owner_group.as_deref(),
                            required_tags,
                            kinds,
                            r,
                        )
                }) =>
                {
                    ws_ids.insert(b.workspace_id.clone());
                }
                _ => {}
            }
        }
        ws_ids
    }

    async fn collect_affected_workspaces_for_acp_llm_tx(
        tx: &mut Transaction<'_, Sqlite>,
        resource_id: &str,
    ) -> TaskFlowResult<BTreeSet<String>> {
        let mut ws_ids = BTreeSet::new();
        #[derive(FromRow)]
        struct WsAcpEndpointRow {
            workspace_id: String,
            acp_llm_endpoint_resource_id: Option<String>,
            acp_llm_extra_endpoint_resource_ids_json: Option<String>,
            auto_review_override_json: Option<String>,
        }
        let ws_rows: Vec<WsAcpEndpointRow> = sqlx::query_as(
            "SELECT workspace_id, acp_llm_endpoint_resource_id, acp_llm_extra_endpoint_resource_ids_json, auto_review_override_json FROM workspaces",
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        for row in ws_rows {
            let matches_extra = row
                .acp_llm_extra_endpoint_resource_ids_json
                .as_deref()
                .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
                .is_some_and(|ids| ids.iter().any(|id| id.trim() == resource_id));
            if row.acp_llm_endpoint_resource_id.as_deref().map(str::trim) == Some(resource_id)
                || matches_extra
                || extract_review_llm_endpoint_id_from_override(
                    row.auto_review_override_json.as_deref(),
                )
                .as_deref()
                    == Some(resource_id)
            {
                ws_ids.insert(row.workspace_id);
            }
        }
        let bound_rows: Vec<(String, String, String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT b.workspace_id, b.version_mode, p.spec_json, r.spec_json
            FROM workspace_governance_bindings b
            JOIN governance_profiles p ON p.profile_id = b.profile_id
            LEFT JOIN governance_profile_revisions r
              ON r.profile_id = b.profile_id
             AND b.version_mode = 'PINNED_REVISION'
             AND r.revision = b.pinned_revision
            WHERE b.enabled != 0 AND p.enabled != 0
            "#,
        )
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;
        for (ws_id, ver_mode, latest_spec, rev_spec) in bound_rows {
            let eff_spec = if ver_mode == "PINNED_REVISION" {
                rev_spec.as_deref().unwrap_or(latest_spec.as_str())
            } else {
                latest_spec.as_str()
            };
            if extract_review_llm_endpoint_id_from_profile_spec(eff_spec).as_deref()
                == Some(resource_id)
            {
                ws_ids.insert(ws_id);
            }
        }
        Ok(ws_ids)
    }

    pub(crate) async fn recompute_resource_affected_workspaces_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        res: &SharedResource,
        extra_before: &BTreeSet<String>,
    ) -> TaskFlowResult<Vec<String>> {
        let all_resources = Self::load_all_resources_tx(tx).await?;
        let bindings = Self::load_all_bindings_tx(tx).await?;
        let mut affected =
            Self::collect_affected_workspaces_for_resource(res, &bindings, &all_resources);
        if res.spec.kind() == SharedResourceKind::Endpoint {
            affected.extend(
                Self::collect_affected_workspaces_for_acp_llm_tx(tx, &res.resource_id).await?,
            );
        }
        for ws_id in extra_before {
            affected.insert(ws_id.clone());
        }
        let out: Vec<String> = affected.into_iter().collect();
        for ws_id in &out {
            self.recompute_workspace_digest_tx(tx, ws_id).await?;
        }
        Ok(out)
    }

    pub(crate) async fn find_and_recompute_credential_affected_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        credential_id: &str,
    ) -> TaskFlowResult<Vec<String>> {
        let resources = Self::load_all_resources_tx(tx).await?;
        let bindings = Self::load_all_bindings_tx(tx).await?;
        let mut ws_ids = BTreeSet::new();

        for b in &bindings {
            if let ResourceBindingTarget::DirectCredential {
                credential_id: cid, ..
            } = &b.target
                && cid == credential_id
            {
                ws_ids.insert(b.workspace_id.clone());
            }
        }
        for res in &resources {
            if res
                .spec
                .credential_slots()
                .iter()
                .any(|s| s.credential_id == credential_id)
            {
                let res_ws =
                    Self::collect_affected_workspaces_for_resource(res, &bindings, &resources);
                ws_ids.extend(res_ws);
                if res.spec.kind() == SharedResourceKind::Endpoint {
                    ws_ids.extend(
                        Self::collect_affected_workspaces_for_acp_llm_tx(tx, &res.resource_id)
                            .await?,
                    );
                }
            }
        }
        let out: Vec<String> = ws_ids.into_iter().collect();
        for ws_id in &out {
            self.recompute_workspace_digest_tx(tx, ws_id).await?;
        }
        Ok(out)
    }

    pub(crate) async fn recompute_workspace_digest_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let bindings = Self::load_workspace_bindings_tx(tx, workspace_id).await?;
        let resolved = self
            .resolve_bindings_inner_tx(tx, workspace_id, &bindings, false)
            .await?;
        sqlx::query("UPDATE workspaces SET resource_bundle_digest = ? WHERE workspace_id = ?")
            .bind(&resolved.view.resource_bundle_digest)
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        Ok(resolved.view.resource_bundle_digest)
    }

    // ============================================================
    // Workspace Resource Bindings & Resolution Engine
    // ============================================================

    pub async fn get_workspace_resources_view(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<WorkspaceResourcesView> {
        let ws = self.get_workspace(workspace_id).await?;
        let mut tx = self.begin_read().await?;
        let bindings = Self::load_workspace_bindings_tx(&mut tx, workspace_id).await?;
        let mut resolved = self
            .resolve_bindings_inner_tx(&mut tx, workspace_id, &bindings, false)
            .await?;
        tx.commit().await.map_err(db_err)?;

        resolved.view.node_synced_resource_digest = ws.node_synced_resource_digest.clone();
        resolved.view.pending_sync = ws.assigned_node_id.is_some()
            && resolved.view.resource_bundle_digest != ws.node_synced_resource_digest;
        Ok(resolved.view)
    }

    pub async fn preview_workspace_resources(
        &self,
        workspace_id: &str,
        inputs: Vec<WorkspaceResourceBindingInput>,
    ) -> TaskFlowResult<WorkspaceResourcesView> {
        let ws = self.get_workspace(workspace_id).await.ok();
        let synthetic = Self::synthesize_bindings(workspace_id, inputs);
        let mut tx = self.begin_read().await?;
        let mut resolved = self
            .resolve_bindings_inner_tx(&mut tx, workspace_id, &synthetic, false)
            .await?;
        tx.commit().await.map_err(db_err)?;

        if let Some(ws) = ws {
            resolved.view.node_synced_resource_digest = ws.node_synced_resource_digest.clone();
            resolved.view.pending_sync = ws.assigned_node_id.is_some()
                && resolved.view.resource_bundle_digest != ws.node_synced_resource_digest;
        } else {
            resolved.view.node_synced_resource_digest = None;
            resolved.view.pending_sync = false;
        }
        Ok(resolved.view)
    }

    pub(crate) async fn put_workspace_resources_in_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        inputs: Vec<WorkspaceResourceBindingInput>,
    ) -> TaskFlowResult<WorkspaceResourcesView> {
        let bindings = Self::synthesize_bindings(workspace_id, inputs);
        let mut seen_binding_ids = HashSet::new();
        for b in &bindings {
            if !seen_binding_ids.insert(b.binding_id.clone()) {
                return Err(TaskFlowError::Conflict(format!(
                    "duplicate binding_id '{}' in request",
                    b.binding_id
                )));
            }
            let other_ws: Option<(String,)> = sqlx::query_as(
                "SELECT workspace_id FROM workspace_resource_bindings WHERE binding_id = ? AND workspace_id != ?",
            )
            .bind(&b.binding_id)
            .bind(workspace_id)
            .fetch_optional(&mut **tx)
            .await
            .map_err(db_err)?;
            if let Some((owner_ws,)) = other_ws {
                return Err(TaskFlowError::Conflict(format!(
                    "binding_id '{}' already belongs to workspace '{}'",
                    b.binding_id, owner_ws
                )));
            }
        }

        let resolved = self
            .resolve_bindings_inner_tx(tx, workspace_id, &bindings, true)
            .await?;

        if let Some(first_conflict) = resolved.view.conflicts.first() {
            let err_msg = format!("{} ({})", first_conflict.message, first_conflict.key);
            return Err(match first_conflict.kind.as_str() {
                "RESERVED_ENV_NAME" | "INVALID_ALIAS" | "INVALID_SELECTOR"
                | "INVALID_ENV_ALIAS" => TaskFlowError::InvalidRequest(err_msg),
                _ => TaskFlowError::Conflict(err_msg),
            });
        }

        sqlx::query("DELETE FROM workspace_resource_bindings WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;

        for b in &bindings {
            let target_json = serde_json::to_string(&b.target)
                .map_err(|e| TaskFlowError::Internal(format!("serialize binding failed: {e}")))?;
            sqlx::query(
                r#"
                INSERT INTO workspace_resource_bindings (
                    binding_id, workspace_id, mode, target_json, read_only_note, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(&b.binding_id)
            .bind(workspace_id)
            .bind(b.target.mode_str())
            .bind(&target_json)
            .bind(&b.read_only_notice)
            .bind(&b.created_at)
            .bind(&b.updated_at)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        }

        let now = now_utc_str();
        sqlx::query(
            "UPDATE workspaces SET resource_bundle_digest = ?, updated_at = ?, version = version + 1 WHERE workspace_id = ?",
        )
        .bind(&resolved.view.resource_bundle_digest)
        .bind(&now)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        Ok(resolved.view)
    }

    pub async fn put_workspace_resources(
        &self,
        workspace_id: &str,
        inputs: Vec<WorkspaceResourceBindingInput>,
    ) -> TaskFlowResult<WorkspaceResourcesView> {
        let ws = self.get_workspace(workspace_id).await?;
        let mut tx = self.begin_write().await?;
        let mut view = self
            .put_workspace_resources_in_tx(&mut tx, workspace_id, inputs)
            .await?;
        tx.commit().await.map_err(db_err)?;

        view.node_synced_resource_digest = ws.node_synced_resource_digest.clone();
        view.pending_sync = ws.assigned_node_id.is_some()
            && view.resource_bundle_digest != ws.node_synced_resource_digest;
        Ok(view)
    }

    pub async fn build_workspace_resources_payload(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<ResolvedWorkspaceResourcesPayload> {
        let mut tx = self.begin_read().await?;
        let bindings = Self::load_workspace_bindings_tx(&mut tx, workspace_id).await?;
        let resolved = self
            .resolve_bindings_inner_tx(&mut tx, workspace_id, &bindings, true)
            .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(resolved.payload)
    }

    pub async fn mark_workspace_resource_synced(
        &self,
        workspace_id: &str,
        expected_epoch: i64,
        digest: Option<&str>,
    ) -> TaskFlowResult<Workspace> {
        let now = now_utc_str();
        let res = sqlx::query(
            "UPDATE workspaces SET node_synced_resource_digest = ?, updated_at = ?, version = version + 1 WHERE workspace_id = ? AND current_epoch = ?",
        )
        .bind(digest)
        .bind(&now)
        .bind(workspace_id)
        .bind(expected_epoch)
        .execute(&self.pool)
        .await
        .map_err(db_err)?;
        if res.rows_affected() == 0 {
            let _ = self.get_workspace(workspace_id).await?;
            return Err(TaskFlowError::EpochFenced(format!(
                "workspace {workspace_id} epoch fenced (expected_epoch={expected_epoch})"
            )));
        }
        self.get_workspace(workspace_id).await
    }

    /// Resolves `cred:<credential_id>` for Git / ProcessDataStore HTTPS Bearer or Basic/Token auth.
    /// Non-`cred:` values are returned unchanged for backward compatibility.
    pub async fn resolve_credential_ref_for_git(
        &self,
        raw_ref: Option<&str>,
    ) -> TaskFlowResult<Option<String>> {
        let Some(raw) = raw_ref.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(None);
        };
        let Some(cred_id) = parse_credential_ref_id(raw) else {
            return Ok(Some(raw.to_string()));
        };
        let (_summary, payload) = self.decrypt_credential_secret(cred_id).await?;
        let tok = match payload {
            CredentialSecretPayload::ApiToken {
                token,
                scheme,
                header_name,
                ..
            } => {
                let tok_clean = token.trim();
                let hdr = header_name.trim();
                let sch = scheme.trim();
                if contains_git_header_unsafe_chars(tok_clean)
                    || contains_git_header_unsafe_chars(hdr)
                    || contains_git_header_unsafe_chars(sch)
                {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "api_token credential '{cred_id}' contains forbidden control characters for Git auth"
                    )));
                }
                if hdr.eq_ignore_ascii_case("Authorization") && sch.eq_ignore_ascii_case("Bearer") {
                    format!("__HDR__:Authorization: Bearer {tok_clean}")
                } else if sch.eq_ignore_ascii_case("Raw") {
                    format!("__HDR__:{hdr}: {tok_clean}")
                } else {
                    format!("__HDR__:{hdr}: {sch} {tok_clean}")
                }
            }
            CredentialSecretPayload::Password { username, password } => {
                let u = username.trim();
                if u.contains(':')
                    || contains_git_header_unsafe_chars(u)
                    || contains_git_header_unsafe_chars(&password)
                {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "password credential '{cred_id}' contains forbidden characters for HTTP Basic auth"
                    )));
                }
                let encoded = general_purpose::STANDARD.encode(format!("{u}:{password}"));
                format!("__HDR__:Authorization: Basic {encoded}")
            }
            CredentialSecretPayload::KvSecret { entries } => {
                let raw_val = entries
                    .iter()
                    .find(|(k, _)| {
                        matches!(derive_kv_env_segment(k).as_str(), "TOKEN" | "GIT_TOKEN")
                    })
                    .or_else(|| {
                        entries
                            .iter()
                            .find(|(k, _)| derive_kv_env_segment(k) == "PASSWORD")
                    })
                    .map(|(_, v)| v.clone())
                    .ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!(
                            "kv_secret credential '{cred_id}' has no TOKEN/PASSWORD/GIT_TOKEN key for Git auth"
                        ))
                    })?;
                if contains_git_header_unsafe_chars(&raw_val) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "kv_secret credential '{cred_id}' value contains CR/LF/NUL forbidden for Git HTTP auth"
                    )));
                }
                format!("__HDR__:Authorization: Bearer {raw_val}")
            }
            CredentialSecretPayload::SshKey { .. } => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "ssh_key credential '{cred_id}' cannot be used as HTTP git credential_ref; mount the credential/server in workspace resources and use $TASKFLOW_SSH_CONFIG"
                )));
            }
        };
        Ok(Some(tok))
    }

    fn synthesize_bindings(
        workspace_id: &str,
        inputs: Vec<WorkspaceResourceBindingInput>,
    ) -> Vec<WorkspaceResourceBinding> {
        let now = now_utc_str();
        inputs
            .into_iter()
            .map(|inp| WorkspaceResourceBinding {
                binding_id: inp
                    .binding_id
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        format!(
                            "BIND-{}",
                            Uuid::new_v4().simple().to_string()[..8].to_uppercase()
                        )
                    }),
                workspace_id: workspace_id.to_string(),
                target: normalize_binding_target(inp.target),
                read_only_notice: inp
                    .read_only_notice
                    .map(|n| n.trim().to_string())
                    .filter(|n| !n.is_empty()),
                created_at: now.clone(),
                updated_at: now.clone(),
            })
            .collect()
    }

    async fn resolve_bindings_inner_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        bindings: &[WorkspaceResourceBinding],
        include_secrets: bool,
    ) -> TaskFlowResult<InternalResolvedBundle> {
        let all_resources = Self::load_all_resources_tx(tx).await?;
        let all_cred_rows = Self::load_all_credentials_rows_tx(tx).await?;
        let res_map: HashMap<&str, &SharedResource> = all_resources
            .iter()
            .map(|r| (r.resource_id.as_str(), r))
            .collect();
        let cred_row_map: HashMap<&str, &CredentialRow> = all_cred_rows
            .iter()
            .map(|c| (c.credential_id.as_str(), c))
            .collect();

        let mut conflicts: Vec<ResourceConflictDetail> = Vec::new();
        let mut notes: Vec<String> = Vec::new();

        #[derive(Clone)]
        struct SelectedResource<'a> {
            resource: &'a SharedResource,
            alias: String,
            source_mode: &'static str,
            env_aliases: BTreeMap<String, String>,
        }
        struct SelectedCred<'a> {
            row: &'a CredentialRow,
            kind: CredentialKind,
            alias: String,
            env_aliases: BTreeMap<String, String>,
        }

        let mut selected_resources: Vec<SelectedResource<'_>> = Vec::new();
        let mut selected_res_ids: HashSet<String> = HashSet::new();
        let mut used_resource_aliases: HashMap<String, String> = HashMap::new();
        let mut used_resource_env_norms: HashSet<(SharedResourceKind, String)> = HashSet::new();
        let mut selected_creds: Vec<SelectedCred<'_>> = Vec::new();
        let mut used_cred_aliases: HashMap<String, String> = HashMap::new();

        // Pass 1: DirectResource & DirectCredential take top precedence.
        for b in bindings {
            if let Some(note) = b
                .read_only_notice
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                notes.push(note.to_string());
            }
            match &b.target {
                ResourceBindingTarget::DirectResource {
                    resource_id,
                    alias_override,
                    env_aliases,
                } => {
                    let Some(res) = res_map.get(resource_id.as_str()) else {
                        conflicts.push(ResourceConflictDetail {
                            kind: "MISSING_TARGET".into(),
                            key: resource_id.clone(),
                            sources: vec![b.binding_id.clone()],
                            message: format!("引用的共享资产 '{resource_id}' 不存在"),
                        });
                        continue;
                    };
                    let alias = alias_override
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .unwrap_or(&res.default_alias)
                        .to_string();
                    if let Err(err) = validate_resource_alias(&alias) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "INVALID_ALIAS".into(),
                            key: alias.clone(),
                            sources: vec![res.name.clone()],
                            message: err.to_string(),
                        });
                        continue;
                    }
                    if let Some(prev) = used_resource_aliases.get(&alias.to_ascii_lowercase()) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "ALIAS_COLLISION".into(),
                            key: alias.clone(),
                            sources: vec![prev.clone(), res.name.clone()],
                            message: format!("工作区内资产别名 '{alias}' 重复"),
                        });
                        continue;
                    }
                    if !selected_res_ids.insert(res.resource_id.clone()) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "ALIAS_COLLISION".into(),
                            key: res.resource_id.clone(),
                            sources: vec![res.name.clone()],
                            message: format!("共享资产 '{}' 被重复直接绑定", res.name),
                        });
                        continue;
                    }
                    used_resource_aliases.insert(alias.to_ascii_lowercase(), res.name.clone());
                    used_resource_env_norms
                        .insert((res.spec.kind(), normalize_env_segment(&alias)));
                    selected_resources.push(SelectedResource {
                        resource: res,
                        alias,
                        source_mode: "DIRECT_RESOURCE",
                        env_aliases: env_aliases.clone(),
                    });
                }
                ResourceBindingTarget::DirectCredential {
                    credential_id,
                    alias,
                    env_aliases,
                } => {
                    let Some(row) = cred_row_map.get(credential_id.as_str()) else {
                        conflicts.push(ResourceConflictDetail {
                            kind: "MISSING_TARGET".into(),
                            key: credential_id.clone(),
                            sources: vec![b.binding_id.clone()],
                            message: format!("引用的凭据 '{credential_id}' 不存在"),
                        });
                        continue;
                    };
                    let Some(kind) = CredentialKind::parse(&row.kind) else {
                        continue;
                    };
                    let trimmed = alias.trim().to_string();
                    if let Err(err) = validate_resource_alias(&trimmed) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "INVALID_ALIAS".into(),
                            key: trimmed,
                            sources: vec![row.name.clone()],
                            message: err.to_string(),
                        });
                        continue;
                    }
                    if let Some(prev) = used_cred_aliases.get(&trimmed.to_ascii_lowercase()) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "ALIAS_COLLISION".into(),
                            key: trimmed,
                            sources: vec![prev.clone(), row.name.clone()],
                            message: format!("独立凭据别名 '{}' 重复", alias.trim()),
                        });
                        continue;
                    }
                    used_cred_aliases.insert(trimmed.to_ascii_lowercase(), row.name.clone());
                    selected_creds.push(SelectedCred {
                        row,
                        kind,
                        alias: trimmed,
                        env_aliases: env_aliases.clone(),
                    });
                }
                ResourceBindingTarget::ResourceSelector { .. } => {}
            }
        }

        // Pass 2: Dynamic ResourceSelector expansion in deterministic resource_id order.
        let mut sorted_resources = all_resources.clone();
        sorted_resources.sort_by(|a, b| a.resource_id.cmp(&b.resource_id));
        for b in bindings {
            if let ResourceBindingTarget::ResourceSelector {
                owner_group,
                required_tags,
                kinds,
                alias_prefix,
            } = &b.target
            {
                let has_group = owner_group
                    .as_deref()
                    .map(str::trim)
                    .is_some_and(|g| !g.is_empty() && !g.eq_ignore_ascii_case("all"));
                if !has_group && required_tags.is_empty() && kinds.is_empty() {
                    conflicts.push(ResourceConflictDetail {
                        kind: "INVALID_SELECTOR".into(),
                        key: b.binding_id.clone(),
                        sources: vec![b.binding_id.clone()],
                        message: "动态选择规则必须至少指定分组、标签或资产类型之一".into(),
                    });
                    continue;
                }
                let prefix = alias_prefix.as_deref().map(str::trim).unwrap_or("");
                if !prefix.is_empty()
                    && let Err(err) = validate_resource_alias_prefix(prefix)
                {
                    conflicts.push(ResourceConflictDetail {
                        kind: "INVALID_ALIAS".into(),
                        key: prefix.to_string(),
                        sources: vec![b.binding_id.clone()],
                        message: format!("选择器别名前缀 '{prefix}' 无效: {err}"),
                    });
                    continue;
                }
                for res in &sorted_resources {
                    if !selector_matches_resource(owner_group.as_deref(), required_tags, kinds, res)
                    {
                        continue;
                    }
                    if !selected_res_ids.insert(res.resource_id.clone()) {
                        continue;
                    }
                    let base_alias = if prefix.is_empty() {
                        res.default_alias.clone()
                    } else {
                        let candidate = format!("{prefix}{}", res.default_alias);
                        if candidate.len() <= 64 {
                            candidate
                        } else {
                            let truncated: String = candidate.chars().take(64).collect();
                            truncated.trim_end_matches('.').to_string()
                        }
                    };
                    let mut final_alias = base_alias.clone();
                    if used_resource_aliases.contains_key(&final_alias.to_ascii_lowercase())
                        || used_resource_env_norms
                            .contains(&(res.spec.kind(), normalize_env_segment(&final_alias)))
                    {
                        let mut suffix = 2usize;
                        loop {
                            let try_alias = clamped_suffixed_alias(&base_alias, suffix);
                            if !used_resource_aliases.contains_key(&try_alias.to_ascii_lowercase())
                                && !used_resource_env_norms
                                    .contains(&(res.spec.kind(), normalize_env_segment(&try_alias)))
                            {
                                notes.push(format!(
                                    "选择器命中的资产 '{}' 别名与已有别名冲突，自动重命名为 '{try_alias}'",
                                    res.name
                                ));
                                final_alias = try_alias;
                                break;
                            }
                            suffix += 1;
                        }
                    }
                    used_resource_aliases
                        .insert(final_alias.to_ascii_lowercase(), res.name.clone());
                    used_resource_env_norms
                        .insert((res.spec.kind(), normalize_env_segment(&final_alias)));
                    if let Some(orig) = res_map.get(res.resource_id.as_str()) {
                        selected_resources.push(SelectedResource {
                            resource: orig,
                            alias: final_alias,
                            source_mode: "RESOURCE_SELECTOR",
                            env_aliases: BTreeMap::new(),
                        });
                    }
                }
            }
        }

        // Pass 3: Pull transitive bastion jump servers if any selected Server references one.
        let mut idx = 0usize;
        while idx < selected_resources.len() {
            let bastion_id = selected_resources[idx]
                .resource
                .spec
                .bastion_resource_id()
                .map(str::to_string);
            idx += 1;
            if let Some(bid) = bastion_id
                && selected_res_ids.insert(bid.clone())
                && let Some(bastion_res) = res_map.get(bid.as_str())
            {
                let base_alias = bastion_res.default_alias.clone();
                let mut final_alias = base_alias.clone();
                if used_resource_aliases.contains_key(&final_alias.to_ascii_lowercase())
                    || used_resource_env_norms
                        .contains(&(bastion_res.spec.kind(), normalize_env_segment(&final_alias)))
                {
                    let mut suffix = 2usize;
                    loop {
                        let candidate = clamped_suffixed_alias(&base_alias, suffix);
                        if !used_resource_aliases.contains_key(&candidate.to_ascii_lowercase())
                            && !used_resource_env_norms.contains(&(
                                bastion_res.spec.kind(),
                                normalize_env_segment(&candidate),
                            ))
                        {
                            final_alias = candidate;
                            break;
                        }
                        suffix += 1;
                    }
                }
                used_resource_aliases
                    .insert(final_alias.to_ascii_lowercase(), bastion_res.name.clone());
                used_resource_env_norms
                    .insert((bastion_res.spec.kind(), normalize_env_segment(&final_alias)));
                selected_resources.push(SelectedResource {
                    resource: bastion_res,
                    alias: final_alias,
                    source_mode: "BASTION_AUTO",
                    env_aliases: BTreeMap::new(),
                });
            }
        }

        let res_alias_by_id: HashMap<&str, String> = selected_resources
            .iter()
            .map(|sr| (sr.resource.resource_id.as_str(), sr.alias.clone()))
            .collect();

        // Lazy decrypted cache (secrets only when `include_secrets == true`;
        // non-secret structural metadata for KvSecret/SshKey even on preview/view).
        let mut decrypted_cache: HashMap<String, CredentialSecretPayload> = HashMap::new();
        let mut schema_cache: HashMap<String, CredSchemaMeta> = HashMap::new();
        let mut needed_cred_ids: BTreeSet<&str> = BTreeSet::new();
        let mut ssh_slot_cred_ids: BTreeSet<&str> = BTreeSet::new();
        for sr in &selected_resources {
            let is_server = matches!(sr.resource.spec, SharedResourceSpec::Server { .. });
            for slot in sr.resource.spec.credential_slots() {
                needed_cred_ids.insert(slot.credential_id.as_str());
                if is_server && slot.role.trim() == "ssh" {
                    ssh_slot_cred_ids.insert(slot.credential_id.as_str());
                }
            }
        }
        for sc in &selected_creds {
            needed_cred_ids.insert(sc.row.credential_id.as_str());
        }
        for cid in needed_cred_ids {
            if let Some(row) = cred_row_map.get(cid)
                && let Some(kind) = CredentialKind::parse(&row.kind)
                && (include_secrets
                    || matches!(kind, CredentialKind::KvSecret | CredentialKind::SshKey)
                    || (kind == CredentialKind::Password && ssh_slot_cred_ids.contains(cid)))
            {
                let dec = self.master_key.decrypt_secret(
                    &row.credential_id,
                    kind,
                    row.revision,
                    &row.secret_nonce,
                    &row.secret_cipher,
                )?;
                if include_secrets {
                    decrypted_cache.insert(cid.to_string(), dec);
                } else {
                    let meta = match dec {
                        CredentialSecretPayload::KvSecret { ref entries } => CredSchemaMeta {
                            kv_keys: entries.keys().cloned().collect(),
                            has_passphrase: false,
                            username: None,
                        },
                        CredentialSecretPayload::SshKey {
                            ref username,
                            ref passphrase,
                            ..
                        } => CredSchemaMeta {
                            kv_keys: Vec::new(),
                            has_passphrase: passphrase.as_ref().is_some_and(|s| !s.is_empty()),
                            username: Some(username.trim().to_string()),
                        },
                        CredentialSecretPayload::Password { ref username, .. } => CredSchemaMeta {
                            kv_keys: Vec::new(),
                            has_passphrase: false,
                            username: Some(username.trim().to_string()),
                        },
                        _ => CredSchemaMeta::default(),
                    };
                    schema_cache.insert(cid.to_string(), meta);
                }
            }
        }

        // Build env vars, manifest, SSH config, keys, and redaction entries.
        let mut env_registry: BTreeMap<String, (String, String, bool, bool)> = BTreeMap::new(); // var -> (source_kind, source_alias, sensitive, is_custom)
        let mut env_values: BTreeMap<String, String> = BTreeMap::new();
        let mut ssh_keys: Vec<ResolvedSshKeyMaterial> = Vec::new();
        let mut used_ssh_key_files: HashSet<String> = HashSet::new();
        let mut redaction_secrets: Vec<ResolvedSecretEntry> = Vec::new();

        let register_env = |env_reg: &mut BTreeMap<String, (String, String, bool, bool)>,
                            env_vals: &mut BTreeMap<String, String>,
                            conflicts_out: &mut Vec<ResourceConflictDetail>,
                            name: String,
                            val: Option<String>,
                            src_kind: &str,
                            src_alias: &str,
                            sensitive: bool,
                            is_custom: bool| {
            let name_upper = name.to_ascii_uppercase();
            if let Some((prev_kind, prev_alias, _, _)) = env_reg
                .iter()
                .find(|(existing, _)| existing.to_ascii_uppercase() == name_upper)
                .map(|(_, v)| v)
            {
                conflicts_out.push(ResourceConflictDetail {
                    kind: "ENV_ALIAS_COLLISION".into(),
                    key: name.clone(),
                    sources: vec![
                        format!("{prev_kind}:{prev_alias}"),
                        format!("{src_kind}:{src_alias}"),
                    ],
                    message: format!(
                        "环境变量 '{name}' 被 '{prev_alias}' 与 '{src_alias}' 重复映射"
                    ),
                });
                return;
            }
            env_reg.insert(
                name.clone(),
                (
                    src_kind.to_string(),
                    src_alias.to_string(),
                    sensitive,
                    is_custom,
                ),
            );
            if let Some(v) = val {
                env_vals.insert(name, v);
            }
        };

        let mut server_views: Vec<ResolvedServerView> = Vec::new();
        let mut endpoint_views: Vec<ResolvedEndpointView> = Vec::new();
        let mut cred_views: Vec<ResolvedDirectCredentialView> = Vec::new();
        let mut kv_views: Vec<ResolvedKvConfigView> = Vec::new();

        let mut manifest_servers: Vec<Value> = Vec::new();
        let mut manifest_endpoints: Vec<Value> = Vec::new();
        let mut manifest_credentials: Vec<Value> = Vec::new();
        let mut manifest_kv_configs: Vec<Value> = Vec::new();
        let mut ssh_config_blocks: Vec<String> = Vec::new();

        for sr in &selected_resources {
            let norm_alias = normalize_env_segment(&sr.alias);
            match &sr.resource.spec {
                SharedResourceSpec::Server {
                    host,
                    port,
                    os_family,
                    environment,
                    bastion_resource_id: _,
                    credential_slots,
                    ..
                } => {
                    let host_var = format!("TF_SRV_{norm_alias}_HOST");
                    let port_var = format!("TF_SRV_{norm_alias}_PORT");
                    register_env(
                        &mut env_registry,
                        &mut env_values,
                        &mut conflicts,
                        host_var,
                        Some(host.clone()),
                        "SERVER",
                        &sr.alias,
                        false,
                        false,
                    );
                    register_env(
                        &mut env_registry,
                        &mut env_values,
                        &mut conflicts,
                        port_var,
                        Some(port.to_string()),
                        "SERVER",
                        &sr.alias,
                        false,
                        false,
                    );

                    let bastion_alias = sr
                        .resource
                        .spec
                        .bastion_resource_id()
                        .and_then(|bid| res_alias_by_id.get(bid).cloned());
                    let mut slot_views = Vec::new();
                    let mut manifest_creds = serde_json::Map::new();
                    let mut slot_field_vars: HashMap<String, (String, Option<String>, bool)> =
                        HashMap::new();

                    // SSH config parameters from "ssh" slot if present
                    let mut ssh_user: Option<String> = None;
                    let mut ssh_key_file: Option<String> = None;
                    let mut ssh_is_password = false;

                    for slot in credential_slots {
                        let Some(crow) = cred_row_map.get(slot.credential_id.as_str()) else {
                            conflicts.push(ResourceConflictDetail {
                                kind: "MISSING_TARGET".into(),
                                key: slot.credential_id.clone(),
                                sources: vec![sr.resource.name.clone()],
                                message: format!(
                                    "资产 '{}' 的槽位 '{}' 引用的凭据 '{}' 不存在",
                                    sr.resource.name, slot.role, slot.credential_id
                                ),
                            });
                            continue;
                        };
                        let Some(ckind) = CredentialKind::parse(&crow.kind) else {
                            continue;
                        };
                        let role_clean = slot.role.trim();
                        let norm_role = normalize_env_segment(role_clean);
                        let env_prefix = format!("TF_SRV_{norm_alias}_{norm_role}");
                        let dec = decrypted_cache.get(&crow.credential_id);
                        let schema_meta = schema_cache.get(&crow.credential_id);
                        let key_stem = format!("srv_{}_{}", sr.alias, role_clean);

                        let (vars_created, manifest_slot_obj) =
                            Self::populate_slot_env_and_manifest(
                                &env_prefix,
                                &key_stem,
                                ckind,
                                crow,
                                dec,
                                schema_meta,
                                include_secrets,
                                "SERVER",
                                &sr.alias,
                                role_clean,
                                &mut env_registry,
                                &mut env_values,
                                &mut conflicts,
                                &mut ssh_keys,
                                &mut used_ssh_key_files,
                                &mut redaction_secrets,
                                &mut slot_field_vars,
                            );

                        if role_clean == "ssh" {
                            match ckind {
                                CredentialKind::SshKey => {
                                    ssh_key_file = Some(format!(
                                        "{RUNTIME_SSH_DIR_PLACEHOLDER}/{key_stem}.key"
                                    ));
                                    if let Some(CredentialSecretPayload::SshKey {
                                        username, ..
                                    }) = dec
                                    {
                                        ssh_user = Some(username.trim().to_string());
                                    } else {
                                        ssh_user =
                                            schema_meta.and_then(|m| m.username.clone()).or_else(
                                                || extract_user_from_preview(&crow.masked_preview),
                                            );
                                    }
                                }
                                CredentialKind::Password => {
                                    ssh_is_password = true;
                                    if let Some(CredentialSecretPayload::Password {
                                        username,
                                        ..
                                    }) = dec
                                    {
                                        ssh_user = Some(username.trim().to_string());
                                    } else {
                                        ssh_user =
                                            schema_meta.and_then(|m| m.username.clone()).or_else(
                                                || extract_user_from_preview(&crow.masked_preview),
                                            );
                                    }
                                }
                                _ => {}
                            }
                        }

                        manifest_creds.insert(role_clean.to_string(), manifest_slot_obj);
                        slot_views.push(ResolvedSlotRefView {
                            role: role_clean.to_string(),
                            credential_id: crow.credential_id.clone(),
                            credential_name: crow.name.clone(),
                            kind: ckind,
                            masked_preview: crow.masked_preview.clone(),
                            env_vars: vars_created,
                            note: slot.note.clone(),
                        });
                    }

                    // Custom env_aliases on DirectResource SERVER
                    for (field_spec, target_var) in &sr.env_aliases {
                        Self::apply_custom_env_alias(
                            field_spec,
                            target_var,
                            "SERVER",
                            &sr.alias,
                            &slot_field_vars,
                            &mut env_registry,
                            &mut env_values,
                            &mut conflicts,
                        );
                    }

                    if let Err(err) = validate_server_host(host) {
                        conflicts.push(ResourceConflictDetail {
                            kind: "INVALID_ALIAS".into(),
                            key: sr.alias.clone(),
                            sources: vec![sr.resource.name.clone()],
                            message: err.to_string(),
                        });
                    }
                    let mut ssh_user_valid = true;
                    if let Some(ref u) = ssh_user
                        && let Err(err) = validate_ssh_username(u)
                    {
                        ssh_user_valid = false;
                        conflicts.push(ResourceConflictDetail {
                            kind: "INVALID_ALIAS".into(),
                            key: sr.alias.clone(),
                            sources: vec![sr.resource.name.clone()],
                            message: err.to_string(),
                        });
                    }

                    // Build OpenSSH Host block
                    let host_trimmed = host.trim();
                    let host_for_ssh = host_trimmed
                        .strip_prefix('[')
                        .and_then(|s| s.strip_suffix(']'))
                        .unwrap_or(host_trimmed);
                    let mut lines = vec![
                        format!("Host {}", sr.alias),
                        format!("  HostName {host_for_ssh}"),
                        format!("  Port {port}"),
                    ];
                    if ssh_user_valid && let Some(ref u) = ssh_user {
                        lines.push(format!("  User {}", u.trim()));
                    }
                    if let Some(ref b_alias) = bastion_alias {
                        lines.push(format!("  ProxyJump {b_alias}"));
                    }
                    if let Some(ref kf) = ssh_key_file {
                        lines.push(format!("  IdentityFile \"{kf}\""));
                        lines.push("  IdentitiesOnly yes".to_string());
                    } else if ssh_is_password {
                        lines.push(
                            "  PreferredAuthentications password,keyboard-interactive".to_string(),
                        );
                    }
                    lines.push("  StrictHostKeyChecking accept-new".to_string());
                    lines.push(format!(
                        "  UserKnownHostsFile \"{RUNTIME_SSH_DIR_PLACEHOLDER}/known_hosts\""
                    ));
                    ssh_config_blocks.push(lines.join("\n"));

                    manifest_servers.push(json!({
                        "alias": sr.alias,
                        "resource_id": sr.resource.resource_id,
                        "host": host,
                        "port": port,
                        "owner_group": sr.resource.owner_group,
                        "tags": sr.resource.tags,
                        "environment": environment,
                        "ssh_host_alias": sr.alias,
                        "bastion_alias": bastion_alias,
                        "credentials": Value::Object(manifest_creds),
                    }));

                    server_views.push(ResolvedServerView {
                        resource_id: sr.resource.resource_id.clone(),
                        name: sr.resource.name.clone(),
                        alias: sr.alias.clone(),
                        host: host.clone(),
                        port: *port,
                        owner_group: sr.resource.owner_group.clone(),
                        tags: sr.resource.tags.clone(),
                        environment: environment.clone(),
                        os_family: os_family.clone(),
                        bastion_alias,
                        source_mode: sr.source_mode.to_string(),
                        slots: slot_views,
                    });
                }
                SharedResourceSpec::Endpoint {
                    protocol,
                    endpoint_url,
                    environment,
                    credential_slots,
                    ..
                } => {
                    let url_var = format!("TF_EP_{norm_alias}_URL");
                    register_env(
                        &mut env_registry,
                        &mut env_values,
                        &mut conflicts,
                        url_var,
                        Some(endpoint_url.clone()),
                        "ENDPOINT",
                        &sr.alias,
                        false,
                        false,
                    );

                    let mut slot_views = Vec::new();
                    let mut manifest_creds = serde_json::Map::new();
                    let mut slot_field_vars: HashMap<String, (String, Option<String>, bool)> =
                        HashMap::new();

                    for slot in credential_slots {
                        let Some(crow) = cred_row_map.get(slot.credential_id.as_str()) else {
                            conflicts.push(ResourceConflictDetail {
                                kind: "MISSING_TARGET".into(),
                                key: slot.credential_id.clone(),
                                sources: vec![sr.resource.name.clone()],
                                message: format!(
                                    "端点 '{}' 的槽位 '{}' 引用的凭据 '{}' 不存在",
                                    sr.resource.name, slot.role, slot.credential_id
                                ),
                            });
                            continue;
                        };
                        let Some(ckind) = CredentialKind::parse(&crow.kind) else {
                            continue;
                        };
                        let role_clean = slot.role.trim();
                        let norm_role = normalize_env_segment(role_clean);
                        let env_prefix = format!("TF_EP_{norm_alias}_{norm_role}");
                        let dec = decrypted_cache.get(&crow.credential_id);
                        let schema_meta = schema_cache.get(&crow.credential_id);

                        let (vars_created, manifest_slot_obj) =
                            Self::populate_slot_env_and_manifest(
                                &env_prefix,
                                &format!("ep_{}_{}", sr.alias, role_clean),
                                ckind,
                                crow,
                                dec,
                                schema_meta,
                                include_secrets,
                                "ENDPOINT",
                                &sr.alias,
                                role_clean,
                                &mut env_registry,
                                &mut env_values,
                                &mut conflicts,
                                &mut ssh_keys,
                                &mut used_ssh_key_files,
                                &mut redaction_secrets,
                                &mut slot_field_vars,
                            );
                        manifest_creds.insert(role_clean.to_string(), manifest_slot_obj);
                        slot_views.push(ResolvedSlotRefView {
                            role: role_clean.to_string(),
                            credential_id: crow.credential_id.clone(),
                            credential_name: crow.name.clone(),
                            kind: ckind,
                            masked_preview: crow.masked_preview.clone(),
                            env_vars: vars_created,
                            note: slot.note.clone(),
                        });
                    }

                    for (field_spec, target_var) in &sr.env_aliases {
                        Self::apply_custom_env_alias(
                            field_spec,
                            target_var,
                            "ENDPOINT",
                            &sr.alias,
                            &slot_field_vars,
                            &mut env_registry,
                            &mut env_values,
                            &mut conflicts,
                        );
                    }

                    manifest_endpoints.push(json!({
                        "alias": sr.alias,
                        "resource_id": sr.resource.resource_id,
                        "protocol": protocol,
                        "endpoint_url": endpoint_url,
                        "owner_group": sr.resource.owner_group,
                        "tags": sr.resource.tags,
                        "environment": environment,
                        "credentials": Value::Object(manifest_creds),
                    }));

                    endpoint_views.push(ResolvedEndpointView {
                        resource_id: sr.resource.resource_id.clone(),
                        name: sr.resource.name.clone(),
                        alias: sr.alias.clone(),
                        protocol: protocol.clone(),
                        endpoint_url: endpoint_url.clone(),
                        owner_group: sr.resource.owner_group.clone(),
                        tags: sr.resource.tags.clone(),
                        environment: environment.clone(),
                        source_mode: sr.source_mode.to_string(),
                        slots: slot_views,
                    });
                }
                SharedResourceSpec::KvConfig { entries } => {
                    let mut slot_field_vars: HashMap<String, (String, Option<String>, bool)> =
                        HashMap::new();
                    let mut key_envs: BTreeMap<String, String> = BTreeMap::new();
                    for (k, v) in entries {
                        let norm_k = derive_kv_env_segment(k);
                        let var_name = format!("TF_CFG_{norm_alias}_{norm_k}");
                        key_envs.insert(k.clone(), var_name.clone());
                        register_env(
                            &mut env_registry,
                            &mut env_values,
                            &mut conflicts,
                            var_name,
                            Some(v.clone()),
                            "KV_CONFIG",
                            &sr.alias,
                            false,
                            false,
                        );
                        slot_field_vars.insert(
                            k.trim().to_ascii_lowercase(),
                            (k.clone(), Some(v.clone()), false),
                        );
                        slot_field_vars.insert(
                            norm_k.to_ascii_lowercase(),
                            (norm_k, Some(v.clone()), false),
                        );
                    }
                    for (field_spec, target_var) in &sr.env_aliases {
                        Self::apply_custom_env_alias(
                            field_spec,
                            target_var,
                            "KV_CONFIG",
                            &sr.alias,
                            &slot_field_vars,
                            &mut env_registry,
                            &mut env_values,
                            &mut conflicts,
                        );
                    }
                    manifest_kv_configs.push(json!({
                        "alias": sr.alias,
                        "resource_id": sr.resource.resource_id,
                        "entries": entries,
                        "key_envs": key_envs,
                    }));
                    kv_views.push(ResolvedKvConfigView {
                        resource_id: sr.resource.resource_id.clone(),
                        name: sr.resource.name.clone(),
                        alias: sr.alias.clone(),
                        owner_group: sr.resource.owner_group.clone(),
                        tags: sr.resource.tags.clone(),
                        source_mode: sr.source_mode.to_string(),
                        entries: entries.clone(),
                    });
                }
            }
        }

        // Process DirectCredential bindings
        for sc in &selected_creds {
            let norm_alias = normalize_env_segment(&sc.alias);
            let env_prefix = format!("TF_CRED_{norm_alias}");
            let dec = decrypted_cache.get(&sc.row.credential_id);
            let schema_meta = schema_cache.get(&sc.row.credential_id);
            let mut slot_field_vars: HashMap<String, (String, Option<String>, bool)> =
                HashMap::new();

            let (vars_created, mut manifest_cred_obj) = Self::populate_slot_env_and_manifest(
                &env_prefix,
                &format!("cred_{}", sc.alias),
                sc.kind,
                sc.row,
                dec,
                schema_meta,
                include_secrets,
                "CREDENTIAL",
                &sc.alias,
                "",
                &mut env_registry,
                &mut env_values,
                &mut conflicts,
                &mut ssh_keys,
                &mut used_ssh_key_files,
                &mut redaction_secrets,
                &mut slot_field_vars,
            );

            for (field_spec, target_var) in &sc.env_aliases {
                Self::apply_custom_env_alias(
                    field_spec,
                    target_var,
                    "CREDENTIAL",
                    &sc.alias,
                    &slot_field_vars,
                    &mut env_registry,
                    &mut env_values,
                    &mut conflicts,
                );
            }

            if let Value::Object(ref mut map) = manifest_cred_obj {
                map.insert("alias".into(), Value::String(sc.alias.clone()));
                if !sc.env_aliases.is_empty() {
                    let alias_names: Vec<Value> = sc
                        .env_aliases
                        .values()
                        .map(|v| Value::String(v.clone()))
                        .collect();
                    map.insert("env_aliases".into(), Value::Array(alias_names));
                }
            }
            manifest_credentials.push(manifest_cred_obj);

            let tags: Vec<String> = serde_json::from_str(&sc.row.tags_json).unwrap_or_default();
            cred_views.push(ResolvedDirectCredentialView {
                credential_id: sc.row.credential_id.clone(),
                name: sc.row.name.clone(),
                alias: sc.alias.clone(),
                kind: sc.kind,
                owner_group: sc.row.owner_group.clone(),
                tags,
                masked_preview: sc.row.masked_preview.clone(),
                header_name: sc.row.header_name.clone(),
                scheme: sc.row.scheme.clone(),
                env_vars: vars_created,
                env_aliases: sc.env_aliases.clone(),
            });
        }

        let has_any = !server_views.is_empty()
            || !endpoint_views.is_empty()
            || !cred_views.is_empty()
            || !kv_views.is_empty();

        // Resolve workspace-bound ACP LLM endpoints & review ACP LLM endpoint separately
        // so WORKORCH_API_KEY / injected provider keys never enter business env_vars or resources.json.
        let ws_acp_row: Option<(Option<String>, Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT acp_llm_endpoint_resource_id, acp_llm_extra_endpoint_resource_ids_json, auto_review_override_json FROM workspaces WHERE workspace_id = ? LIMIT 1",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let acp_llm_res_id = ws_acp_row
            .as_ref()
            .and_then(|(ep, _, _)| ep.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let acp_llm_extra_res_ids: Vec<String> = ws_acp_row
            .as_ref()
            .and_then(|(_, extras_json, _)| extras_json.as_deref())
            .and_then(|s| serde_json::from_str::<Vec<String>>(s).ok())
            .map(|ids| {
                let mut seen = BTreeSet::new();
                let mut out = Vec::new();
                for raw in ids {
                    let clean = raw.trim();
                    if clean.is_empty() || acp_llm_res_id.as_deref() == Some(clean) {
                        continue;
                    }
                    if seen.insert(clean.to_string()) {
                        out.push(clean.to_string());
                    }
                }
                out
            })
            .unwrap_or_default();
        let review_llm_res_id = if ws_acp_row.is_some() {
            Self::load_effective_review_llm_endpoint_id_tx(tx, workspace_id).await?
        } else {
            None
        };
        let acp_llm_res = acp_llm_res_id
            .as_deref()
            .and_then(|id| res_map.get(id).copied())
            .filter(|r| r.spec.kind() == SharedResourceKind::Endpoint);
        let acp_llm_extra_res: Vec<&SharedResource> = acp_llm_extra_res_ids
            .iter()
            .filter_map(|id| res_map.get(id.as_str()).copied())
            .filter(|r| r.spec.kind() == SharedResourceKind::Endpoint)
            .collect();
        let review_llm_res = review_llm_res_id
            .as_deref()
            .and_then(|id| res_map.get(id).copied())
            .filter(|r| r.spec.kind() == SharedResourceKind::Endpoint);

        let resolve_endpoint_api_token_and_redact =
            |res: &SharedResource,
             label_prefix: &str,
             alias_override: Option<&str>,
             dec_cache: &mut HashMap<String, CredentialSecretPayload>,
             redactions: &mut Vec<ResolvedSecretEntry>|
             -> TaskFlowResult<Option<String>> {
                let token_slot = select_endpoint_api_token_slot(&res.spec, &cred_row_map);
                let mut api_token_val: Option<String> = None;
                if include_secrets
                    && let Some(slot) = token_slot
                    && let Some(crow) = cred_row_map.get(slot.credential_id.as_str())
                    && let Some(ckind) = CredentialKind::parse(&crow.kind)
                {
                    if !dec_cache.contains_key(&crow.credential_id) {
                        let dec = self.master_key.decrypt_secret(
                            &crow.credential_id,
                            ckind,
                            crow.revision,
                            &crow.secret_nonce,
                            &crow.secret_cipher,
                        )?;
                        dec_cache.insert(crow.credential_id.clone(), dec);
                    }
                    if let Some(CredentialSecretPayload::ApiToken { token, .. }) =
                        dec_cache.get(&crow.credential_id)
                    {
                        let trimmed = token.trim();
                        if !trimmed.is_empty() {
                            api_token_val = Some(trimmed.to_string());
                            if trimmed.len() >= 4 {
                                let label_alias = alias_override.unwrap_or(&res.default_alias);
                                redactions.push(ResolvedSecretEntry {
                                    alias: format!("{label_prefix}:{label_alias}"),
                                    value: trimmed.to_string(),
                                });
                            }
                        }
                    }
                }
                Ok(api_token_val)
            };

        let mut acp_llm_env_vars = BTreeMap::new();
        let mut main_inject_providers: Vec<taskflow_proto::WorkOrchProviderInjectSpec> = Vec::new();
        let mut primary_inject_name: Option<String> = None;
        let mut used_inject_names: HashSet<String> = HashSet::new();
        let mut ordered_main_res: Vec<(&SharedResource, &'static str)> = Vec::new();
        if let Some(res) = acp_llm_res {
            ordered_main_res.push((res, "acp_llm"));
        }
        for res in &acp_llm_extra_res {
            ordered_main_res.push((res, "acp_llm_extra"));
        }
        for (res, label_prefix) in ordered_main_res {
            let base_alias = {
                let a = res.default_alias.trim();
                if a.is_empty() {
                    res.resource_id.as_str()
                } else {
                    a
                }
            };
            let mut unique_alias = base_alias.to_string();
            let mut suffix = 2u32;
            while !used_inject_names.insert(unique_alias.to_ascii_lowercase()) {
                unique_alias = format!("{base_alias}-{suffix}");
                suffix += 1;
            }
            let api_token_val = resolve_endpoint_api_token_and_redact(
                res,
                label_prefix,
                Some(&unique_alias),
                &mut decrypted_cache,
                &mut redaction_secrets,
            )?;
            if label_prefix == "acp_llm" {
                acp_llm_env_vars =
                    build_workorch_llm_env_from_endpoint(&res.spec, api_token_val.as_deref())
                        .unwrap_or_default();
            }
            if let Some(spec) = build_workorch_provider_spec_from_endpoint(
                &unique_alias,
                &res.spec,
                api_token_val.as_deref(),
            ) {
                if label_prefix == "acp_llm" {
                    primary_inject_name = Some(spec.name.clone());
                }
                main_inject_providers.push(spec);
            }
        }
        let acp_llm_provider_injection = (!main_inject_providers.is_empty()).then(|| {
            let has_primary_default = primary_inject_name.is_some();
            let default_provider = primary_inject_name.unwrap_or_default();
            taskflow_proto::WorkOrchProviderInjectionBundle {
                default_provider,
                has_primary_default,
                providers: main_inject_providers,
            }
        });

        let (review_acp_llm_env_vars, review_acp_llm_provider_injection) =
            if let Some(res) = review_llm_res {
                let api_token_val = resolve_endpoint_api_token_and_redact(
                    res,
                    "review_acp_llm",
                    None,
                    &mut decrypted_cache,
                    &mut redaction_secrets,
                )?;
                let env = build_workorch_llm_env_from_endpoint(&res.spec, api_token_val.as_deref())
                    .unwrap_or_default();
                let bundle = build_workorch_provider_spec_from_endpoint(
                    &res.default_alias,
                    &res.spec,
                    api_token_val.as_deref(),
                )
                .map(|spec| taskflow_proto::WorkOrchProviderInjectionBundle {
                    default_provider: spec.name.clone(),
                    has_primary_default: true,
                    providers: vec![spec],
                });
                (env, bundle)
            } else {
                (BTreeMap::new(), None)
            };
        let has_any_acp_llm =
            acp_llm_res.is_some() || !acp_llm_extra_res.is_empty() || review_llm_res.is_some();

        if has_any {
            register_env(
                &mut env_registry,
                &mut env_values,
                &mut conflicts,
                "TASKFLOW_RESOURCES_FILE".to_string(),
                None, // Set dynamically by Agent on materialization
                "INDEX",
                "resources.json",
                false,
                false,
            );
        }
        if !server_views.is_empty() {
            register_env(
                &mut env_registry,
                &mut env_values,
                &mut conflicts,
                "TASKFLOW_SSH_CONFIG".to_string(),
                None,
                "INDEX",
                "ssh/config",
                false,
                false,
            );
        }

        let bundle_digest = if has_any || has_any_acp_llm {
            let mut digest_items: Vec<Value> = Vec::new();
            for (tag, opt_res) in [("ACP_LLM", acp_llm_res), ("REVIEW_ACP_LLM", review_llm_res)] {
                if let Some(res) = opt_res {
                    let slot_revs: Vec<Value> = res
                        .spec
                        .credential_slots()
                        .iter()
                        .map(|s| {
                            let crev = cred_row_map
                                .get(s.credential_id.as_str())
                                .map(|c| c.revision)
                                .unwrap_or(0);
                            json!({ "role": s.role, "cid": s.credential_id, "crev": crev })
                        })
                        .collect();
                    digest_items.push(json!({
                        "kind": tag,
                        "id": res.resource_id,
                        "rev": res.revision,
                        "alias": res.default_alias,
                        "slots": slot_revs,
                    }));
                }
            }
            for res in &acp_llm_extra_res {
                let slot_revs: Vec<Value> = res
                    .spec
                    .credential_slots()
                    .iter()
                    .map(|s| {
                        let crev = cred_row_map
                            .get(s.credential_id.as_str())
                            .map(|c| c.revision)
                            .unwrap_or(0);
                        json!({ "role": s.role, "cid": s.credential_id, "crev": crev })
                    })
                    .collect();
                digest_items.push(json!({
                    "kind": "ACP_LLM_EXTRA",
                    "id": res.resource_id,
                    "rev": res.revision,
                    "alias": res.default_alias,
                    "slots": slot_revs,
                }));
            }
            for sr in &selected_resources {
                let slot_revs: Vec<Value> = sr
                    .resource
                    .spec
                    .credential_slots()
                    .iter()
                    .map(|s| {
                        let crev = cred_row_map
                            .get(s.credential_id.as_str())
                            .map(|c| c.revision)
                            .unwrap_or(0);
                        json!({ "role": s.role, "cid": s.credential_id, "crev": crev })
                    })
                    .collect();
                digest_items.push(json!({
                    "kind": "RES",
                    "id": sr.resource.resource_id,
                    "rev": sr.resource.revision,
                    "alias": sr.alias,
                    "mode": sr.source_mode,
                    "env_aliases": sr.env_aliases,
                    "slots": slot_revs,
                }));
            }
            for sc in &selected_creds {
                digest_items.push(json!({
                    "kind": "CRED",
                    "id": sc.row.credential_id,
                    "rev": sc.row.revision,
                    "alias": sc.alias,
                    "env_aliases": sc.env_aliases,
                }));
            }
            digest_items.sort_by_key(|item| {
                (
                    item.get("kind")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    item.get("id")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                    item.get("alias")
                        .and_then(|v| v.as_str())
                        .unwrap_or("")
                        .to_string(),
                )
            });
            let mut sorted_notes = notes.clone();
            sorted_notes.sort();
            let canonical = serde_json::to_vec(&json!({
                "items": digest_items,
                "notes": sorted_notes,
            }))
            .unwrap_or_default();
            let mut hasher = Sha256::new();
            hasher.update(&canonical);
            Some(format!("{:x}", hasher.finalize()))
        } else {
            None
        };

        let raw_manifest = json!({
            "schema_version": "2.2",
            "workspace_id": workspace_id,
            "bundle_digest": bundle_digest,
            "servers": manifest_servers,
            "endpoints": manifest_endpoints,
            "credentials": manifest_credentials,
            "kv_configs": manifest_kv_configs,
        });
        let raw_ssh_config = ssh_config_blocks.join("\n\n");

        let preview_manifest_str = serde_json::to_string(&raw_manifest)
            .unwrap_or_else(|_| "{}".to_string())
            .replace(
                RUNTIME_SSH_DIR_PLACEHOLDER,
                "$TASKFLOW_WORKSPACE_DIR/.taskflow/runtime/ssh",
            );
        let preview_manifest: Value =
            serde_json::from_str(&preview_manifest_str).unwrap_or_else(|_| raw_manifest.clone());
        let preview_ssh = raw_ssh_config.replace(
            RUNTIME_SSH_DIR_PLACEHOLDER,
            "$TASKFLOW_WORKSPACE_DIR/.taskflow/runtime/ssh",
        );

        let managed_env_keys: Vec<String> = env_registry.keys().cloned().collect();
        let env_vars: Vec<ResolvedEnvVarView> = env_registry
            .into_iter()
            .map(
                |(name, (source_kind, source_alias, sensitive, is_custom_alias))| {
                    ResolvedEnvVarView {
                        name,
                        source_kind,
                        source_alias,
                        sensitive,
                        is_custom_alias,
                    }
                },
            )
            .collect();

        Ok(InternalResolvedBundle {
            view: WorkspaceResourcesView {
                workspace_id: workspace_id.to_string(),
                bindings: bindings.to_vec(),
                servers: server_views,
                endpoints: endpoint_views,
                credentials: cred_views,
                kv_configs: kv_views,
                env_vars,
                conflicts,
                notes,
                resources_json_preview: preview_manifest,
                ssh_config_preview: preview_ssh,
                resource_bundle_digest: bundle_digest.clone(),
                node_synced_resource_digest: None,
                pending_sync: false,
                dispatched: false,
            },
            payload: ResolvedWorkspaceResourcesPayload {
                workspace_id: workspace_id.to_string(),
                bundle_digest,
                resources_manifest: raw_manifest,
                ssh_config: raw_ssh_config,
                ssh_keys,
                env_vars: env_values,
                managed_env_keys,
                redaction_secrets,
                acp_llm_env_vars,
                review_acp_llm_env_vars,
                acp_llm_provider_injection,
                review_acp_llm_provider_injection,
            },
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn populate_slot_env_and_manifest(
        env_prefix: &str,
        key_file_stem: &str,
        kind: CredentialKind,
        crow: &CredentialRow,
        dec: Option<&CredentialSecretPayload>,
        schema_meta: Option<&CredSchemaMeta>,
        include_secrets: bool,
        src_kind: &str,
        src_alias: &str,
        slot_role: &str,
        env_registry: &mut BTreeMap<String, (String, String, bool, bool)>,
        env_values: &mut BTreeMap<String, String>,
        conflicts: &mut Vec<ResourceConflictDetail>,
        ssh_keys: &mut Vec<ResolvedSshKeyMaterial>,
        used_ssh_key_files: &mut HashSet<String>,
        redaction_secrets: &mut Vec<ResolvedSecretEntry>,
        slot_field_vars: &mut HashMap<String, (String, Option<String>, bool)>,
    ) -> (Vec<String>, Value) {
        let mut created = Vec::new();
        let mut add_var =
            |field_key: &str, var_name: String, val: Option<String>, sensitive: bool| {
                created.push(var_name.clone());
                let upper_name = var_name.to_ascii_uppercase();
                if let Some((prev_k, prev_a, _, _)) = env_registry
                    .iter()
                    .find(|(existing, _)| existing.to_ascii_uppercase() == upper_name)
                    .map(|(_, v)| v)
                {
                    conflicts.push(ResourceConflictDetail {
                        kind: "ENV_ALIAS_COLLISION".into(),
                        key: var_name.clone(),
                        sources: vec![
                            format!("{prev_k}:{prev_a}"),
                            format!("{src_kind}:{src_alias}"),
                        ],
                        message: format!("环境变量 '{var_name}' 存在命名冲突"),
                    });
                    return;
                }
                env_registry.insert(
                    var_name.clone(),
                    (
                        src_kind.to_string(),
                        src_alias.to_string(),
                        sensitive,
                        false,
                    ),
                );
                if let Some(ref v) = val {
                    env_values.insert(var_name, v.clone());
                    if sensitive && v.len() >= 4 {
                        redaction_secrets.push(ResolvedSecretEntry {
                            alias: format!("{src_alias}_{field_key}").to_ascii_lowercase(),
                            value: v.clone(),
                        });
                    }
                }
                let lookup_key = if slot_role.is_empty() {
                    field_key.to_ascii_uppercase()
                } else {
                    format!(
                        "{}.{}",
                        slot_role.to_ascii_lowercase(),
                        field_key.to_ascii_lowercase()
                    )
                };
                slot_field_vars.insert(lookup_key, (field_key.to_string(), val, sensitive));
            };

        let mut manifest_obj = json!({
            "credential_id": crow.credential_id,
            "kind": kind.as_str(),
        });
        let mut kv_alias_lookups: Vec<(String, String)> = Vec::new();

        match kind {
            CredentialKind::Password => {
                let u_var = format!("{env_prefix}_USER");
                let p_var = format!("{env_prefix}_PASS");
                let (u_val, p_val) = match dec {
                    Some(CredentialSecretPayload::Password { username, password }) => {
                        (Some(username.clone()), Some(password.clone()))
                    }
                    _ => (None, None),
                };
                add_var("username", u_var.clone(), u_val, false);
                add_var("password", p_var.clone(), p_val, true);
                // Also support shorthand "user"/"pass" alias keys.
                if let Some(v) = slot_field_vars
                    .get(&if slot_role.is_empty() {
                        "USERNAME".into()
                    } else {
                        format!("{slot_role}.username")
                    })
                    .cloned()
                {
                    let alt_k = if slot_role.is_empty() {
                        "USER".into()
                    } else {
                        format!("{slot_role}.user")
                    };
                    slot_field_vars.insert(alt_k, v);
                }
                if let Some(v) = slot_field_vars
                    .get(&if slot_role.is_empty() {
                        "PASSWORD".into()
                    } else {
                        format!("{slot_role}.password")
                    })
                    .cloned()
                {
                    let alt_k = if slot_role.is_empty() {
                        "PASS".into()
                    } else {
                        format!("{slot_role}.pass")
                    };
                    slot_field_vars.insert(alt_k, v);
                }
                if let Value::Object(ref mut m) = manifest_obj {
                    m.insert("username_env".into(), Value::String(u_var));
                    m.insert("password_env".into(), Value::String(p_var));
                }
            }
            CredentialKind::ApiToken => {
                let t_var = format!("{env_prefix}_TOKEN");
                let h_var = format!("{env_prefix}_HEADER");
                let s_var = format!("{env_prefix}_SCHEME");
                let (t_val, h_val, s_val) = match dec {
                    Some(CredentialSecretPayload::ApiToken {
                        token,
                        scheme,
                        header_name,
                        ..
                    }) => (
                        Some(token.clone()),
                        Some(header_name.clone()),
                        Some(scheme.clone()),
                    ),
                    _ => (None, crow.header_name.clone(), crow.scheme.clone()),
                };
                add_var("token", t_var.clone(), t_val, true);
                add_var("header", h_var.clone(), h_val, false);
                add_var("scheme", s_var.clone(), s_val, false);
                if let Value::Object(ref mut m) = manifest_obj {
                    m.insert("token_env".into(), Value::String(t_var));
                    m.insert("header_env".into(), Value::String(h_var));
                    m.insert("scheme_env".into(), Value::String(s_var));
                    if let Some(ref hn) = crow.header_name {
                        m.insert("header_name".into(), Value::String(hn.clone()));
                    }
                    if let Some(ref sc) = crow.scheme {
                        m.insert("scheme".into(), Value::String(sc.clone()));
                    }
                }
            }
            CredentialKind::SshKey => {
                let u_var = format!("{env_prefix}_USER");
                let kf_var = format!("{env_prefix}_KEY_FILE");
                let file_name = format!("{key_file_stem}.key");
                let key_path_placeholder = format!("{RUNTIME_SSH_DIR_PLACEHOLDER}/{file_name}");
                let (u_val, pkey_opt, pass_opt) = match dec {
                    Some(CredentialSecretPayload::SshKey {
                        username,
                        private_key,
                        passphrase,
                    }) => (
                        Some(username.clone()),
                        Some(private_key.clone()),
                        passphrase.clone().filter(|s| !s.is_empty()),
                    ),
                    _ => (None, None, None),
                };
                add_var("username", u_var.clone(), u_val, false);
                add_var(
                    "key_file",
                    kf_var.clone(),
                    include_secrets.then(|| key_path_placeholder.clone()),
                    false,
                );
                let has_passphrase =
                    pass_opt.is_some() || schema_meta.is_some_and(|m| m.has_passphrase);
                if has_passphrase {
                    let pp_var = format!("{env_prefix}_PASSPHRASE");
                    add_var("passphrase", pp_var, pass_opt.clone(), true);
                }
                let file_lower = file_name.to_ascii_lowercase();
                if !used_ssh_key_files.insert(file_lower) {
                    conflicts.push(ResourceConflictDetail {
                        kind: "ALIAS_COLLISION".into(),
                        key: file_name.clone(),
                        sources: vec![format!("{src_kind}:{src_alias}")],
                        message: format!("SSH 密钥文件名 '{file_name}' 存在碰撞"),
                    });
                } else if let Some(pkey) = pkey_opt {
                    if pkey.len() >= 4 {
                        for line in pkey.lines() {
                            let tr = line.trim();
                            if tr.len() >= 8 && !tr.starts_with("-----") {
                                redaction_secrets.push(ResolvedSecretEntry {
                                    alias: format!("{src_alias}_ssh_key").to_ascii_lowercase(),
                                    value: tr.to_string(),
                                });
                            }
                        }
                    }
                    ssh_keys.push(ResolvedSshKeyMaterial {
                        file_name,
                        private_key: pkey,
                        passphrase: pass_opt,
                    });
                }
                if let Value::Object(ref mut m) = manifest_obj {
                    m.insert("username_env".into(), Value::String(u_var));
                    m.insert("key_file".into(), Value::String(key_path_placeholder));
                    m.insert("key_file_env".into(), Value::String(kf_var));
                }
            }
            CredentialKind::KvSecret => {
                if let Some(CredentialSecretPayload::KvSecret { entries }) = dec {
                    let keys: Vec<String> = entries.keys().cloned().collect();
                    let mut key_envs: BTreeMap<String, String> = BTreeMap::new();
                    for (k, v) in entries {
                        let norm_k = derive_kv_env_segment(k);
                        let var_name = format!("{env_prefix}_{norm_k}");
                        add_var(&norm_k, var_name.clone(), Some(v.clone()), true);
                        key_envs.insert(k.clone(), var_name);
                        let (norm_lookup, raw_lookup) = if slot_role.is_empty() {
                            (norm_k.to_ascii_uppercase(), k.trim().to_ascii_uppercase())
                        } else {
                            let role_low = slot_role.to_ascii_lowercase();
                            (
                                format!("{role_low}.{}", norm_k.to_ascii_lowercase()),
                                format!("{role_low}.{}", k.trim().to_ascii_lowercase()),
                            )
                        };
                        if raw_lookup != norm_lookup {
                            kv_alias_lookups.push((norm_lookup, raw_lookup));
                        }
                    }
                    if let Value::Object(ref mut m) = manifest_obj {
                        m.insert("keys".into(), json!(keys));
                        m.insert("env_prefix".into(), Value::String(format!("{env_prefix}_")));
                        m.insert("key_envs".into(), json!(key_envs));
                    }
                } else if let Some(meta) = schema_meta {
                    let mut key_envs: BTreeMap<String, String> = BTreeMap::new();
                    for k in &meta.kv_keys {
                        let norm_k = derive_kv_env_segment(k);
                        let var_name = format!("{env_prefix}_{norm_k}");
                        add_var(&norm_k, var_name.clone(), None, true);
                        key_envs.insert(k.clone(), var_name);
                        let (norm_lookup, raw_lookup) = if slot_role.is_empty() {
                            (norm_k.to_ascii_uppercase(), k.trim().to_ascii_uppercase())
                        } else {
                            let role_low = slot_role.to_ascii_lowercase();
                            (
                                format!("{role_low}.{}", norm_k.to_ascii_lowercase()),
                                format!("{role_low}.{}", k.trim().to_ascii_lowercase()),
                            )
                        };
                        if raw_lookup != norm_lookup {
                            kv_alias_lookups.push((norm_lookup, raw_lookup));
                        }
                    }
                    if let Value::Object(ref mut m) = manifest_obj {
                        m.insert("keys".into(), json!(meta.kv_keys));
                        m.insert("env_prefix".into(), Value::String(format!("{env_prefix}_")));
                        m.insert("key_envs".into(), json!(key_envs));
                    }
                } else if let Value::Object(ref mut m) = manifest_obj {
                    m.insert("env_prefix".into(), Value::String(format!("{env_prefix}_")));
                }
            }
        }
        for (norm_lookup, raw_lookup) in kv_alias_lookups {
            if let Some(entry_meta) = slot_field_vars.get(&norm_lookup).cloned() {
                slot_field_vars.entry(raw_lookup).or_insert(entry_meta);
            }
        }

        (created, manifest_obj)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_custom_env_alias(
        field_spec: &str,
        target_var: &str,
        src_kind: &str,
        src_alias: &str,
        slot_field_vars: &HashMap<String, (String, Option<String>, bool)>,
        env_registry: &mut BTreeMap<String, (String, String, bool, bool)>,
        env_values: &mut BTreeMap<String, String>,
        conflicts: &mut Vec<ResourceConflictDetail>,
    ) {
        let trimmed_target = target_var.trim();
        if let Err(err) = validate_env_alias_name(trimmed_target) {
            conflicts.push(ResourceConflictDetail {
                kind: "RESERVED_ENV_NAME".into(),
                key: trimmed_target.to_string(),
                sources: vec![format!("{src_kind}:{src_alias}")],
                message: err.to_string(),
            });
            return;
        }
        let target_upper = trimmed_target.to_ascii_uppercase();
        if let Some((prev_k, prev_a, _, _)) = env_registry
            .iter()
            .find(|(existing, _)| existing.to_ascii_uppercase() == target_upper)
            .map(|(_, v)| v)
        {
            conflicts.push(ResourceConflictDetail {
                kind: "ENV_ALIAS_COLLISION".into(),
                key: trimmed_target.to_string(),
                sources: vec![
                    format!("{prev_k}:{prev_a}"),
                    format!("{src_kind}:{src_alias}"),
                ],
                message: format!(
                    "自定义环境变量 '{trimmed_target}' 已被 '{prev_a}' 与 '{src_alias}' 重复映射"
                ),
            });
            return;
        }

        let lookup = if src_kind == "CREDENTIAL" {
            field_spec.trim().to_ascii_uppercase()
        } else {
            field_spec.trim().to_ascii_lowercase()
        };
        let Some((_, val_opt, sensitive)) = slot_field_vars.get(&lookup) else {
            conflicts.push(ResourceConflictDetail {
                kind: "INVALID_ENV_ALIAS".into(),
                key: trimmed_target.to_string(),
                sources: vec![format!("{src_kind}:{src_alias}")],
                message: format!(
                    "自定义环境变量 '{trimmed_target}' 映射的源字段 '{}' 不存在",
                    field_spec.trim()
                ),
            });
            return;
        };

        env_registry.insert(
            trimmed_target.to_string(),
            (
                src_kind.to_string(),
                src_alias.to_string(),
                *sensitive,
                true,
            ),
        );
        if let Some(v) = val_opt {
            env_values.insert(trimmed_target.to_string(), v.clone());
        }
    }
}

#[derive(Default)]
struct CredSchemaMeta {
    kv_keys: Vec<String>,
    has_passphrase: bool,
    username: Option<String>,
}

fn contains_git_header_unsafe_chars(s: &str) -> bool {
    s.chars().any(|c| matches!(c, '\r' | '\n' | '\0'))
}

fn normalize_credential_payload(payload: CredentialSecretPayload) -> CredentialSecretPayload {
    match payload {
        CredentialSecretPayload::Password { username, password } => {
            CredentialSecretPayload::Password {
                username: username.trim().to_string(),
                password,
            }
        }
        CredentialSecretPayload::ApiToken {
            token,
            scheme,
            header_name,
            endpoint_hint,
        } => CredentialSecretPayload::ApiToken {
            token,
            scheme: scheme.trim().to_string(),
            header_name: header_name.trim().to_string(),
            endpoint_hint: trim_opt(endpoint_hint),
        },
        CredentialSecretPayload::SshKey {
            username,
            private_key,
            passphrase,
        } => CredentialSecretPayload::SshKey {
            username: username.trim().to_string(),
            private_key,
            passphrase,
        },
        CredentialSecretPayload::KvSecret { entries } => CredentialSecretPayload::KvSecret {
            entries: entries
                .into_iter()
                .map(|(k, v)| (k.trim().to_string(), v))
                .collect(),
        },
    }
}

fn clamped_suffixed_alias(base: &str, suffix: usize) -> String {
    let sfx = format!("_{suffix}");
    let max_prefix = 64usize.saturating_sub(sfx.len());
    let head: String = base.chars().take(max_prefix).collect();
    format!("{head}{sfx}")
}

fn trim_opt(opt: Option<String>) -> Option<String> {
    opt.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

fn normalize_slots(slots: Vec<ResourceCredentialSlot>) -> Vec<ResourceCredentialSlot> {
    slots
        .into_iter()
        .map(|s| ResourceCredentialSlot {
            role: s.role.trim().to_string(),
            credential_id: s.credential_id.trim().to_string(),
            note: s.note.trim().to_string(),
        })
        .collect()
}

fn validate_kv_config_entries(entries: &BTreeMap<String, String>) -> TaskFlowResult<()> {
    if entries.len() > MAX_CREDENTIAL_KV_ENTRIES {
        return Err(TaskFlowError::InvalidRequest(format!(
            "kv_config entries exceed max count ({MAX_CREDENTIAL_KV_ENTRIES})"
        )));
    }
    let mut seen_norm = HashSet::new();
    for key in entries.keys() {
        validate_kv_key(key, "kv_config key")?;
        let norm = derive_kv_env_segment(key);
        if !seen_norm.insert(norm.clone()) {
            return Err(TaskFlowError::InvalidRequest(format!(
                "kv_config keys collide after env normalization at '{norm}'"
            )));
        }
    }
    Ok(())
}

fn validate_raw_kv_config_keys(spec: &SharedResourceSpec) -> TaskFlowResult<()> {
    if let SharedResourceSpec::KvConfig { entries } = spec {
        validate_kv_config_entries(entries)?;
    }
    Ok(())
}

fn normalize_shared_resource_spec(spec: SharedResourceSpec) -> SharedResourceSpec {
    match spec {
        SharedResourceSpec::Server {
            host,
            port,
            os_family,
            arch,
            environment,
            bastion_resource_id,
            credential_slots,
            extra_meta,
        } => SharedResourceSpec::Server {
            host: host.trim().to_string(),
            port,
            os_family: trim_opt(os_family),
            arch: trim_opt(arch),
            environment: trim_opt(environment),
            bastion_resource_id: trim_opt(bastion_resource_id),
            credential_slots: normalize_slots(credential_slots),
            extra_meta: extra_meta
                .into_iter()
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .filter(|(k, _)| !k.is_empty())
                .collect(),
        },
        SharedResourceSpec::Endpoint {
            protocol,
            endpoint_url,
            environment,
            credential_slots,
            extra_meta,
        } => SharedResourceSpec::Endpoint {
            protocol: protocol.trim().to_string(),
            endpoint_url: endpoint_url.trim().to_string(),
            environment: trim_opt(environment),
            credential_slots: normalize_slots(credential_slots),
            extra_meta: extra_meta
                .into_iter()
                .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                .filter(|(k, _)| !k.is_empty())
                .collect(),
        },
        SharedResourceSpec::KvConfig { entries } => SharedResourceSpec::KvConfig {
            entries: entries
                .into_iter()
                .map(|(k, v)| (k.trim().to_string(), v))
                .filter(|(k, _)| !k.is_empty())
                .collect(),
        },
    }
}

fn normalize_env_aliases_map(map: BTreeMap<String, String>) -> BTreeMap<String, String> {
    map.into_iter()
        .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
        .collect()
}

fn normalize_binding_target(target: ResourceBindingTarget) -> ResourceBindingTarget {
    match target {
        ResourceBindingTarget::DirectResource {
            resource_id,
            alias_override,
            env_aliases,
        } => ResourceBindingTarget::DirectResource {
            resource_id: resource_id.trim().to_string(),
            alias_override: trim_opt(alias_override),
            env_aliases: normalize_env_aliases_map(env_aliases),
        },
        ResourceBindingTarget::DirectCredential {
            credential_id,
            alias,
            env_aliases,
        } => ResourceBindingTarget::DirectCredential {
            credential_id: credential_id.trim().to_string(),
            alias: alias.trim().to_string(),
            env_aliases: normalize_env_aliases_map(env_aliases),
        },
        ResourceBindingTarget::ResourceSelector {
            owner_group,
            required_tags,
            kinds,
            alias_prefix,
        } => ResourceBindingTarget::ResourceSelector {
            owner_group: trim_opt(owner_group),
            required_tags: clean_tags(required_tags),
            kinds,
            alias_prefix: trim_opt(alias_prefix),
        },
    }
}

struct InternalResolvedBundle {
    view: WorkspaceResourcesView,
    payload: ResolvedWorkspaceResourcesPayload,
}

fn extract_user_from_preview(preview: &str) -> Option<String> {
    let rest = preview.strip_prefix("user: ")?;
    let user = rest
        .rsplit_once(" | ****")
        .or_else(|| rest.rsplit_once(" | SSH key ("))
        .or_else(|| rest.rsplit_once(" | "))
        .map(|(u, _)| u)?;
    let trimmed = user.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repo::TaskFlowRepo;
    use taskflow_proto::{
        CreateWorkspaceRequest, GitRepoSource, InteractionTimeoutPolicy, ResourceCredentialSlot,
        RotateCredentialRequest, TaskPriority, WorkspaceRetentionPolicy,
    };

    async fn test_repo() -> TaskFlowRepo {
        TaskFlowRepo::connect_with_master_key("sqlite::memory:", [0x5a; 32])
            .await
            .unwrap()
    }

    async fn create_dummy_workspace(repo: &TaskFlowRepo, id: &str, name: &str) -> Workspace {
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some(id.to_string()),
                    name: name.to_string(),
                    owner_group: "default".into(),
                    common_goal: "test shared resources".into(),
                    retention_policy: WorkspaceRetentionPolicy::default(),
                    git_source: GitRepoSource::default(),
                    default_input_timeout: InteractionTimeoutPolicy::default(),
                    allow_auto_plan_mutation: false,
                    priority: TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 1024,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    work_dir: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap();
        ws
    }

    #[tokio::test]
    async fn multi_slot_server_bastion_and_multi_credential_resolution() {
        let repo = test_repo().await;
        create_dummy_workspace(&repo, "WS-RES-1", "Workspace One").await;

        let c_jump = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-JUMP".into()),
                name: "Jump SSH Key".into(),
                owner_group: "cloud-prod".into(),
                tags: vec!["env:prod".into()],
                description: "".into(),
                payload: CredentialSecretPayload::SshKey {
                    username: "bastion".into(),
                    private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nabcdef123456\n-----END OPENSSH PRIVATE KEY-----".into(),
                    passphrase: None,
                },
            })
            .await
            .unwrap();
        let c_ssh = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SSH".into()),
                name: "Prod SSH".into(),
                owner_group: "cloud-prod".into(),
                tags: vec![],
                description: "".into(),
                payload: CredentialSecretPayload::SshKey {
                    username: "ops".into(),
                    private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nprodkey999999\n-----END OPENSSH PRIVATE KEY-----".into(),
                    passphrase: None,
                },
            })
            .await
            .unwrap();
        let c_sudo = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SUDO".into()),
                name: "Prod Sudo".into(),
                owner_group: "cloud-prod".into(),
                tags: vec![],
                description: "".into(),
                payload: CredentialSecretPayload::Password {
                    username: "ops".into(),
                    password: "sudo-password-secret".into(),
                },
            })
            .await
            .unwrap();
        let c_tok1 = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-CF".into()),
                name: "Cloudflare".into(),
                owner_group: "api".into(),
                tags: vec![],
                description: "".into(),
                payload: CredentialSecretPayload::ApiToken {
                    token: "cf-tok-secret-value-111".into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: None,
                },
            })
            .await
            .unwrap();
        let c_tok2 = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-GH".into()),
                name: "GitHub".into(),
                owner_group: "api".into(),
                tags: vec![],
                description: "".into(),
                payload: CredentialSecretPayload::ApiToken {
                    token: "ghp_secret_value_222".into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: None,
                },
            })
            .await
            .unwrap();

        let (jump_srv, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-JUMP".into()),
                name: "Jump Bastion".into(),
                default_alias: "jump_hz".into(),
                owner_group: "cloud-prod".into(),
                tags: vec!["role:bastion".into()],
                description: "".into(),
                spec: SharedResourceSpec::Server {
                    host: "47.98.10.2".into(),
                    port: 2222,
                    os_family: Some("linux".into()),
                    arch: Some("x86_64".into()),
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: c_jump.credential_id.clone(),
                        note: "".into(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        let (prod_srv, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-WEB-01".into()),
                name: "Prod Web 01".into(),
                default_alias: "prod_web_01".into(),
                owner_group: "cloud-prod".into(),
                tags: vec!["env:prod".into(), "role:web".into()],
                description: "".into(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.1.11".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: Some("x86_64".into()),
                    environment: Some("prod".into()),
                    bastion_resource_id: Some(jump_srv.resource_id.clone()),
                    credential_slots: vec![
                        ResourceCredentialSlot {
                            role: "ssh".into(),
                            credential_id: c_ssh.credential_id.clone(),
                            note: "".into(),
                        },
                        ResourceCredentialSlot {
                            role: "sudo".into(),
                            credential_id: c_sudo.credential_id.clone(),
                            note: "".into(),
                        },
                    ],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        // Duplicate env_aliases must fail with Conflict
        let dup_err = repo
            .put_workspace_resources(
                "WS-RES-1",
                vec![
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_tok1.credential_id.clone(),
                            alias: "cloudflare".into(),
                            env_aliases: BTreeMap::from([("TOKEN".into(), "API_TOKEN".into())]),
                        },
                        read_only_notice: None,
                    },
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_tok2.credential_id.clone(),
                            alias: "github".into(),
                            env_aliases: BTreeMap::from([("TOKEN".into(), "API_TOKEN".into())]),
                        },
                        read_only_notice: None,
                    },
                ],
            )
            .await
            .unwrap_err();
        assert!(matches!(dup_err, TaskFlowError::Conflict(_)));

        // Bind via selector (tags=["env:prod"]) + 2 direct credentials with distinct env_aliases
        let view = repo
            .put_workspace_resources(
                "WS-RES-1",
                vec![
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::ResourceSelector {
                            owner_group: Some("cloud-prod".into()),
                            required_tags: vec!["env:prod".into()],
                            kinds: vec![SharedResourceKind::Server],
                            alias_prefix: None,
                        },
                        read_only_notice: Some("Prod read carefully".into()),
                    },
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_tok1.credential_id.clone(),
                            alias: "cloudflare".into(),
                            env_aliases: BTreeMap::from([(
                                "TOKEN".into(),
                                "CLOUDFLARE_API_TOKEN".into(),
                            )]),
                        },
                        read_only_notice: None,
                    },
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_tok2.credential_id.clone(),
                            alias: "github".into(),
                            env_aliases: BTreeMap::from([("TOKEN".into(), "GH_TOKEN".into())]),
                        },
                        read_only_notice: None,
                    },
                ],
            )
            .await
            .unwrap();

        // Bastion jump_hz was auto-pulled for ProxyJump!
        assert_eq!(view.servers.len(), 2);
        assert!(view.ssh_config_preview.contains("ProxyJump jump_hz"));
        assert!(view.resource_bundle_digest.is_some());

        let payload = repo
            .build_workspace_resources_payload("WS-RES-1")
            .await
            .unwrap();
        assert_eq!(
            payload
                .env_vars
                .get("TF_SRV_PROD_WEB_01_SUDO_PASS")
                .map(String::as_str),
            Some("sudo-password-secret")
        );
        assert_eq!(
            payload
                .env_vars
                .get("CLOUDFLARE_API_TOKEN")
                .map(String::as_str),
            Some("cf-tok-secret-value-111")
        );
        assert_eq!(
            payload.env_vars.get("GH_TOKEN").map(String::as_str),
            Some("ghp_secret_value_222")
        );
        assert_eq!(payload.ssh_keys.len(), 2);

        // Delete protection: referenced credential and bastion server must 409
        assert!(matches!(
            repo.delete_credential(&c_tok1.credential_id)
                .await
                .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));
        assert!(matches!(
            repo.delete_shared_resource(&jump_srv.resource_id)
                .await
                .unwrap_err(),
            TaskFlowError::Conflict(_)
        ));

        // Rotating token updates bundle digest
        let old_digest = payload.bundle_digest.clone().unwrap();
        let (_rot_cred, affected) = repo
            .rotate_credential(
                &c_tok1.credential_id,
                RotateCredentialRequest {
                    payload: CredentialSecretPayload::ApiToken {
                        token: "cf-tok-rotated-999".into(),
                        scheme: "Bearer".into(),
                        header_name: "Authorization".into(),
                        endpoint_hint: None,
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(affected, vec!["WS-RES-1".to_string()]);
        let ws_after = repo.get_workspace("WS-RES-1").await.unwrap();
        assert_ne!(
            ws_after.resource_bundle_digest.as_deref(),
            Some(old_digest.as_str())
        );
        let _ = prod_srv;
    }

    #[tokio::test]
    async fn atomic_create_workspace_rolls_back_on_missing_resource_and_sync_epoch_fences() {
        let repo = test_repo().await;
        let err = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-ROLLBACK-1".into()),
                    name: "Rollback WS".into(),
                    work_dir: None,
                    owner_group: "default".into(),
                    common_goal: "atomic rollback check".into(),
                    retention_policy: Default::default(),
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "main".into(),
                    },
                    default_input_timeout: Default::default(),
                    allow_auto_plan_mutation: false,
                    priority: Default::default(),
                    required_slots: 1,
                    disk_quota_mb: 256,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    seed_files: vec![],
                    assigned_node_id: None,
                    process_data_store: None,
                    resource_bindings: vec![WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: taskflow_proto::ResourceBindingTarget::DirectResource {
                            resource_id: "RES-DOES-NOT-EXIST".into(),
                            alias_override: None,
                            env_aliases: BTreeMap::new(),
                        },
                        read_only_notice: None,
                    }],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: None,
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, TaskFlowError::Conflict(_)));
        assert!(matches!(
            repo.get_workspace("WS-ROLLBACK-1").await.unwrap_err(),
            TaskFlowError::NotFound(_)
        ));

        create_dummy_workspace(&repo, "WS-SYNC-EPOCH", "Sync Epoch Check").await;
        let stale_err = repo
            .mark_workspace_resource_synced("WS-SYNC-EPOCH", 99, Some("digest-x"))
            .await
            .unwrap_err();
        assert!(matches!(stale_err, TaskFlowError::EpochFenced(_)));
        let ws_ok = repo
            .mark_workspace_resource_synced("WS-SYNC-EPOCH", 0, Some("digest-ok"))
            .await
            .unwrap();
        assert_eq!(
            ws_ok.node_synced_resource_digest.as_deref(),
            Some("digest-ok")
        );

        // Round-2: PAUSE action resets node_synced_resource_digest so recovery resyncs cleanly.
        repo.set_workspace_status(
            "WS-SYNC-EPOCH",
            taskflow_proto::WorkspaceStatus::Active,
            None,
        )
        .await
        .unwrap();
        let paused_ws = repo
            .apply_workspace_action(
                "WS-SYNC-EPOCH",
                taskflow_proto::WorkspaceAction::Pause,
                None,
                None,
            )
            .await
            .unwrap();
        assert_eq!(paused_ws.node_synced_resource_digest, None);

        // Round-2: KvSecret keys & SshKey passphrase metadata survive include_secrets=false in preview/view.
        create_dummy_workspace(&repo, "WS-KV-ALIAS", "KV Alias Check").await;
        let c_kv = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-KV-ALIAS".into()),
                name: "KV Secret".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([
                        ("TOKEN".into(), "super-secret-kv-1".into()),
                        ("APP_ID".into(), "app-01".into()),
                    ]),
                },
            })
            .await
            .unwrap();
        let c_ssh_pass = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SSH-PASS".into()),
                name: "SSH Pass".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::SshKey {
                    username: "deploy".into(),
                    private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\npasskeybody\n-----END OPENSSH PRIVATE KEY-----".into(),
                    passphrase: Some("ssh-pass-secret-99".into()),
                },
            })
            .await
            .unwrap();
        let (srv_pass, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-SSH-PASS".into()),
                name: "Passphrase Server".into(),
                default_alias: "srv_pass".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.2.2".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: c_ssh_pass.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();
        let alias_bindings = vec![
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectCredential {
                    credential_id: c_kv.credential_id.clone(),
                    alias: "kv_bundle".into(),
                    env_aliases: BTreeMap::from([("TOKEN".into(), "KV_API_TOKEN".into())]),
                },
                read_only_notice: None,
            },
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: srv_pass.resource_id.clone(),
                    alias_override: None,
                    env_aliases: BTreeMap::from([(
                        "ssh.passphrase".into(),
                        "PROD_SSH_PASS".into(),
                    )]),
                },
                read_only_notice: None,
            },
        ];
        let preview = repo
            .preview_workspace_resources("WS-KV-ALIAS", alias_bindings.clone())
            .await
            .unwrap();
        assert!(
            preview.conflicts.is_empty(),
            "unexpected conflicts in preview: {:?}",
            preview.conflicts
        );
        assert!(preview.env_vars.iter().any(|v| v.name == "KV_API_TOKEN"));
        assert!(preview.env_vars.iter().any(|v| v.name == "PROD_SSH_PASS"));

        let saved_view = repo
            .put_workspace_resources("WS-KV-ALIAS", alias_bindings)
            .await
            .unwrap();
        assert!(
            saved_view.conflicts.is_empty(),
            "unexpected conflicts in view: {:?}",
            saved_view.conflicts
        );
        let view_json = serde_json::to_string(&saved_view).unwrap();
        assert!(!view_json.contains("super-secret-kv-1"));
        assert!(!view_json.contains("ssh-pass-secret-99"));

        // Round-2: resolve_credential_ref_for_git blocks CRLF values and always prefixes __HDR__:.
        let c_kv_crlf = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-KV-CRLF".into()),
                name: "KV CRLF".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([("TOKEN".into(), "bad\nline".into())]),
                },
            })
            .await
            .unwrap();
        let crlf_err = repo
            .resolve_credential_ref_for_git(Some(&format!("cred:{}", c_kv_crlf.credential_id)))
            .await
            .unwrap_err();
        assert!(matches!(crlf_err, TaskFlowError::InvalidRequest(_)));

        let c_hdr_smuggle = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-HDR-SMUGGLE".into()),
                name: "Header Smuggle".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::ApiToken {
                    token: "__HDR__:x-extra".into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: None,
                },
            })
            .await
            .unwrap();
        let resolved_tok = repo
            .resolve_credential_ref_for_git(Some(&format!("cred:{}", c_hdr_smuggle.credential_id)))
            .await
            .unwrap();
        assert_eq!(
            resolved_tok.as_deref(),
            Some("__HDR__:Authorization: Bearer __HDR__:x-extra")
        );
    }

    #[tokio::test]
    async fn credential_special_characters_roundtrip_preview_ssh_and_git_auth() {
        let repo = test_repo().await;
        let _ws = create_dummy_workspace(&repo, "WS-SPEC", "Special Chars").await;

        assert_eq!(
            extract_user_from_preview("user: svc|prod | ****1234").as_deref(),
            Some("svc|prod")
        );

        let special_user = r#"CORP\admin "ops" | $1 中文"#;
        let special_pw = r#"  p@$$w0rd "'`\ ~!#%^*() <tag> & 中文🔐  "#;
        let special_tok = r#"  tok "$'`\ #%&|;:<> 中文🔐  "#;
        let special_kv = " line1 \"'\\$`\nline2\t<tag> & 中文🔐 ";
        let special_pp = r#"  pass "'`\ $ 中文🔐  "#;

        let c_pw = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SPEC-PW".into()),
                name: r#"DB "Prod" \ $1 中文🔐"#.into(),
                owner_group: r#"team\ops"#.into(),
                tags: vec![r#"env:prod"1"#.into()],
                description: "line1 \"q\"\nline2 中文".into(),
                payload: CredentialSecretPayload::Password {
                    username: special_user.into(),
                    password: special_pw.into(),
                },
            })
            .await
            .unwrap();
        assert_eq!(c_pw.name, r#"DB "Prod" \ $1 中文🔐"#);
        let (_, dec_pw) = repo
            .decrypt_credential_secret(&c_pw.credential_id)
            .await
            .unwrap();
        assert_eq!(
            dec_pw,
            CredentialSecretPayload::Password {
                username: special_user.into(),
                password: special_pw.into(),
            }
        );

        let c_tok = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SPEC-TOK".into()),
                name: "Spec Token".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::ApiToken {
                    token: special_tok.into(),
                    scheme: "Bearer".into(),
                    header_name: "Authorization".into(),
                    endpoint_hint: Some("https://api.example.com/v1?x=中文".into()),
                },
            })
            .await
            .unwrap();
        let (_, dec_tok) = repo
            .decrypt_credential_secret(&c_tok.credential_id)
            .await
            .unwrap();
        assert_eq!(
            dec_tok,
            CredentialSecretPayload::ApiToken {
                token: special_tok.into(),
                scheme: "Bearer".into(),
                header_name: "Authorization".into(),
                endpoint_hint: Some("https://api.example.com/v1?x=中文".into()),
            }
        );

        let c_ssh = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SPEC-SSH".into()),
                name: "Spec SSH".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::SshKey {
                    username: r"CORP\ops$1".into(),
                    private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nkeybody\n-----END OPENSSH PRIVATE KEY-----".into(),
                    passphrase: Some(special_pp.into()),
                },
            })
            .await
            .unwrap();
        let (_, dec_ssh) = repo
            .decrypt_credential_secret(&c_ssh.credential_id)
            .await
            .unwrap();
        assert_eq!(
            dec_ssh,
            CredentialSecretPayload::SshKey {
                username: r"CORP\ops$1".into(),
                private_key: "-----BEGIN OPENSSH PRIVATE KEY-----\nkeybody\n-----END OPENSSH PRIVATE KEY-----".into(),
                passphrase: Some(special_pp.into()),
            }
        );

        let c_kv = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SPEC-KV".into()),
                name: "Spec KV".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([("API.SECRET_1".into(), special_kv.into())]),
                },
            })
            .await
            .unwrap();
        let (_, dec_kv) = repo
            .decrypt_credential_secret(&c_kv.credential_id)
            .await
            .unwrap();
        assert_eq!(
            dec_kv,
            CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([("API.SECRET_1".into(), special_kv.into())]),
            }
        );

        // DirectCredential password with quotes/spaces/pipe succeeds and preserves exact values.
        let _ = repo
            .put_workspace_resources(
                "WS-SPEC",
                vec![
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_pw.credential_id.clone(),
                            alias: "spec_pw".into(),
                            env_aliases: BTreeMap::new(),
                        },
                        read_only_notice: None,
                    },
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_tok.credential_id.clone(),
                            alias: "spec_tok".into(),
                            env_aliases: BTreeMap::new(),
                        },
                        read_only_notice: None,
                    },
                    WorkspaceResourceBindingInput {
                        binding_id: None,
                        target: ResourceBindingTarget::DirectCredential {
                            credential_id: c_kv.credential_id.clone(),
                            alias: "spec_kv".into(),
                            env_aliases: BTreeMap::new(),
                        },
                        read_only_notice: None,
                    },
                ],
            )
            .await
            .unwrap();
        let payload = repo
            .build_workspace_resources_payload("WS-SPEC")
            .await
            .unwrap();
        assert_eq!(
            payload
                .env_vars
                .get("TF_CRED_SPEC_PW_USER")
                .map(String::as_str),
            Some(special_user)
        );
        assert_eq!(
            payload
                .env_vars
                .get("TF_CRED_SPEC_PW_PASS")
                .map(String::as_str),
            Some(special_pw)
        );
        assert_eq!(
            payload
                .env_vars
                .get("TF_CRED_SPEC_TOK_TOKEN")
                .map(String::as_str),
            Some(special_tok)
        );
        assert_eq!(
            payload
                .env_vars
                .get("TF_CRED_SPEC_KV_API_SECRET_1")
                .map(String::as_str),
            Some(special_kv)
        );
        assert!(
            payload
                .redaction_secrets
                .iter()
                .any(|e| e.value == special_pw)
        );
        assert!(
            payload
                .redaction_secrets
                .iter()
                .any(|e| e.value == special_tok)
        );

        // SERVER ssh slot accepts CORP\ops$1, while unsafe Password username surfaces INVALID_ALIAS.
        let (srv_ok, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-SPEC-OK".into()),
                name: "SSH OK".into(),
                default_alias: "srv_ok".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.9.1".into(),
                    port: 22,
                    os_family: Some("windows".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: c_ssh.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();
        let preview_ok = repo
            .preview_workspace_resources(
                "WS-SPEC",
                vec![WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectResource {
                        resource_id: srv_ok.resource_id.clone(),
                        alias_override: None,
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap();
        assert!(preview_ok.conflicts.is_empty());
        assert!(preview_ok.ssh_config_preview.contains(r"User CORP\ops$1"));

        // Direct creation & patch of SERVER ssh slot with unsafe Password username are rejected.
        let bad_srv_req = CreateSharedResourceRequest {
            resource_id: Some("SRV-SPEC-BAD".into()),
            name: "SSH Bad User".into(),
            default_alias: "srv_bad".into(),
            owner_group: "ops".into(),
            tags: vec![],
            description: String::new(),
            spec: SharedResourceSpec::Server {
                host: "10.0.9.2".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: c_pw.credential_id.clone(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            },
        };
        assert!(matches!(
            repo.create_shared_resource(bad_srv_req).await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        let patch_bad_ssh = repo
            .patch_shared_resource(
                &srv_ok.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::Server {
                        host: "10.0.9.1".into(),
                        port: 22,
                        os_family: Some("windows".into()),
                        arch: None,
                        environment: Some("prod".into()),
                        bastion_resource_id: None,
                        credential_slots: vec![ResourceCredentialSlot {
                            role: "ssh".into(),
                            credential_id: c_pw.credential_id.clone(),
                            note: String::new(),
                        }],
                        extra_meta: BTreeMap::new(),
                    }),
                    ..Default::default()
                },
            )
            .await;
        assert!(matches!(
            patch_bad_ssh,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        // Rotating a PASSWORD credential bound to a SERVER ssh slot to an unsafe SSH username is rejected.
        let c_ssh_pw_safe = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-SSH-PW-SAFE".into()),
                name: "SSH PW Safe".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::Password {
                    username: "ops".into(),
                    password: "secret | 1".into(),
                },
            })
            .await
            .unwrap();
        assert_eq!(
            extract_user_from_preview("user: ops | **** | 1").as_deref(),
            Some("ops")
        );
        assert_eq!(
            extract_user_from_preview("user: svc|prod | **** | 1").as_deref(),
            Some("svc|prod")
        );
        let (srv_pw_pipe, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-PW-PIPE".into()),
                name: "SSH PW Pipe".into(),
                default_alias: "srv_pw_pipe".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.9.3".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: c_ssh_pw_safe.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();
        let pipe_bindings = vec![WorkspaceResourceBindingInput {
            binding_id: None,
            target: ResourceBindingTarget::DirectResource {
                resource_id: srv_pw_pipe.resource_id.clone(),
                alias_override: None,
                env_aliases: BTreeMap::new(),
            },
            read_only_notice: None,
        }];
        let preview_pipe = repo
            .preview_workspace_resources("WS-SPEC", pipe_bindings.clone())
            .await
            .unwrap();
        assert!(
            preview_pipe.conflicts.is_empty(),
            "password ending in ' | 1' must not break ssh username extraction: {:?}",
            preview_pipe.conflicts
        );
        assert!(preview_pipe.ssh_config_preview.contains("  User ops\n"));
        assert!(!preview_pipe.ssh_config_preview.contains("****"));
        assert!(
            !serde_json::to_string(&preview_pipe)
                .unwrap()
                .contains("secret | 1")
        );
        let saved_pipe = repo
            .put_workspace_resources("WS-SPEC", pipe_bindings)
            .await
            .unwrap();
        assert!(saved_pipe.conflicts.is_empty());
        let fetched_pipe = repo.get_workspace_resources_view("WS-SPEC").await.unwrap();
        assert!(fetched_pipe.conflicts.is_empty());
        assert!(fetched_pipe.ssh_config_preview.contains("  User ops\n"));

        let bad_rot = repo
            .rotate_credential(
                &c_ssh_pw_safe.credential_id,
                RotateCredentialRequest {
                    payload: CredentialSecretPayload::Password {
                        username: "bad \"user\"; id".into(),
                        password: "newpw".into(),
                    },
                },
            )
            .await;
        assert!(matches!(bad_rot, Err(TaskFlowError::InvalidRequest(_))));
        let (_, still_orig) = repo
            .decrypt_credential_secret(&c_ssh_pw_safe.credential_id)
            .await
            .unwrap();
        assert_eq!(
            still_orig,
            CredentialSecretPayload::Password {
                username: "ops".into(),
                password: "secret | 1".into(),
            }
        );

        // Defense-in-depth: if a legacy/corrupted DB row binds an unsafe username to SERVER ssh slot,
        // resolve_bindings_inner_tx reports INVALID_ALIAS and omits the unsafe User line from ssh_config.
        sqlx::query("INSERT INTO shared_resources (resource_id, name, kind, default_alias, owner_group, tags_json, description, spec_json, revision, created_at, updated_at) VALUES (?, ?, 'SERVER', 'srv_legacy_bad', 'ops', '[]', '', ?, 1, '2026-12-23T00:00:00Z', '2026-12-23T00:00:00Z')")
            .bind("SRV-LEGACY-BAD")
            .bind("Legacy Bad")
            .bind(serde_json::to_string(&SharedResourceSpec::Server {
                host: "10.0.9.4".into(),
                port: 22,
                os_family: Some("linux".into()),
                arch: None,
                environment: Some("prod".into()),
                bastion_resource_id: None,
                credential_slots: vec![ResourceCredentialSlot {
                    role: "ssh".into(),
                    credential_id: c_pw.credential_id.clone(),
                    note: String::new(),
                }],
                extra_meta: BTreeMap::new(),
            }).unwrap())
            .execute(&repo.pool)
            .await
            .unwrap();
        let preview_bad = repo
            .preview_workspace_resources(
                "WS-SPEC",
                vec![WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::DirectResource {
                        resource_id: "SRV-LEGACY-BAD".into(),
                        alias_override: None,
                        env_aliases: BTreeMap::new(),
                    },
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap();
        assert!(
            preview_bad
                .conflicts
                .iter()
                .any(|c| c.kind == "INVALID_ALIAS"),
            "expected INVALID_ALIAS conflict for unsafe ssh slot username"
        );
        assert!(
            !preview_bad.ssh_config_preview.contains("  User "),
            "unsafe ssh User line must be omitted from ssh_config: {}",
            preview_bad.ssh_config_preview
        );

        // Git HTTP Basic auth accepts CORP\deploy + special-char password, rejects ':' in username.
        let c_git_ok = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-GIT-OK".into()),
                name: "Git Basic OK".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::Password {
                    username: r"CORP\deploy".into(),
                    password: special_pw.into(),
                },
            })
            .await
            .unwrap();
        let git_hdr = repo
            .resolve_credential_ref_for_git(Some(&format!("cred:{}", c_git_ok.credential_id)))
            .await
            .unwrap()
            .unwrap();
        let b64 = git_hdr
            .strip_prefix("__HDR__:Authorization: Basic ")
            .unwrap();
        let decoded = String::from_utf8(general_purpose::STANDARD.decode(b64).unwrap()).unwrap();
        assert_eq!(decoded, format!(r"CORP\deploy:{special_pw}"));

        let c_git_colon = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-GIT-COLON".into()),
                name: "Git Colon".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::Password {
                    username: "bad:user".into(),
                    password: "secret".into(),
                },
            })
            .await
            .unwrap();
        assert!(matches!(
            repo.resolve_credential_ref_for_git(Some(&format!(
                "cred:{}",
                c_git_colon.credential_id
            )))
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
    }

    #[tokio::test]
    async fn kv_secret_and_kv_config_support_unicode_keys_aliases_and_redaction() {
        let repo = test_repo().await;
        let _ws = create_dummy_workspace(&repo, "WS-CN-KV", "Unicode KV").await;

        let created = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-CN-KV".into()),
                name: "中文凭据".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::KvSecret {
                    entries: BTreeMap::from([
                        ("密码".into(), "cn-super-secret-1".into()),
                        ("账号".into(), "cn-user-1".into()),
                        ("数据库_1".into(), "cn-db-1".into()),
                        ("缓存_1".into(), "cn-cache-1".into()),
                    ]),
                },
            })
            .await
            .unwrap();
        assert!(created.masked_preview.contains("密码"));
        let (_, dec) = repo
            .decrypt_credential_secret(&created.credential_id)
            .await
            .unwrap();
        assert_eq!(
            dec,
            CredentialSecretPayload::KvSecret {
                entries: BTreeMap::from([
                    ("密码".into(), "cn-super-secret-1".into()),
                    ("账号".into(), "cn-user-1".into()),
                    ("数据库_1".into(), "cn-db-1".into()),
                    ("缓存_1".into(), "cn-cache-1".into()),
                ]),
            }
        );

        let (rotated, _) = repo
            .rotate_credential(
                &created.credential_id,
                taskflow_proto::RotateCredentialRequest {
                    payload: CredentialSecretPayload::KvSecret {
                        entries: BTreeMap::from([
                            ("密码".into(), "cn-rotated-secret-2".into()),
                            ("账号".into(), "cn-user-2".into()),
                            ("数据库_1".into(), "cn-db-2".into()),
                            ("缓存_1".into(), "cn-cache-2".into()),
                        ]),
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(rotated.revision, 2);

        let (srv, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-CN-APP".into()),
                name: "中文槽位主机".into(),
                default_alias: "cn_srv".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.12.8".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "app".into(),
                        credential_id: created.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        let (cfg, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("CFG-CN".into()),
                name: "中文配置".into(),
                default_alias: "cn_cfg".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::KvConfig {
                    entries: BTreeMap::from([
                        ("区域".into(), "cn-hangzhou".into()),
                        ("节点_1".into(), "node-a".into()),
                        ("缓存_1".into(), "redis-a".into()),
                    ]),
                },
            })
            .await
            .unwrap();

        // Update KvConfig rejects control chars, trim-colliding keys, and >128 entries before normalization.
        let too_many_cfg: BTreeMap<String, String> = (0..=MAX_CREDENTIAL_KV_ENTRIES)
            .map(|i| (format!("配置_{i}"), "v".into()))
            .collect();
        assert!(matches!(
            repo.create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("CFG-CN-OVER".into()),
                name: "超限配置".into(),
                default_alias: "cn_cfg_over".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::KvConfig {
                    entries: too_many_cfg.clone(),
                },
            })
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.patch_shared_resource(
                &cfg.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: too_many_cfg,
                    }),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.patch_shared_resource(
                &cfg.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: BTreeMap::from([("\t区域".into(), "bad".into())]),
                    }),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.patch_shared_resource(
                &cfg.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: BTreeMap::from([
                            (" 区域 ".into(), "v1".into()),
                            ("区域".into(), "v2".into()),
                        ]),
                    }),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        let (cfg_upd, _) = repo
            .patch_shared_resource(
                &cfg.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: BTreeMap::from([
                            ("区域".into(), "cn-shanghai".into()),
                            ("节点_1".into(), "node-b".into()),
                            ("缓存_1".into(), "redis-b".into()),
                        ]),
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(cfg_upd.revision, 2);

        let bindings = vec![
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectCredential {
                    credential_id: created.credential_id.clone(),
                    alias: "cn_kv".into(),
                    env_aliases: BTreeMap::from([("密码".into(), "PORTAL_PASS".into())]),
                },
                read_only_notice: None,
            },
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: srv.resource_id.clone(),
                    alias_override: None,
                    env_aliases: BTreeMap::from([("app.密码".into(), "SRV_APP_PASS".into())]),
                },
                read_only_notice: None,
            },
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: cfg.resource_id.clone(),
                    alias_override: None,
                    env_aliases: BTreeMap::from([("区域".into(), "CUSTOM_REGION".into())]),
                },
                read_only_notice: None,
            },
        ];

        let preview = repo
            .preview_workspace_resources("WS-CN-KV", bindings.clone())
            .await
            .unwrap();
        assert!(
            preview.conflicts.is_empty(),
            "conflicts: {:?}",
            preview.conflicts
        );

        let _ = repo
            .put_workspace_resources("WS-CN-KV", bindings)
            .await
            .unwrap();
        let payload = repo
            .build_workspace_resources_payload("WS-CN-KV")
            .await
            .unwrap();

        let seg_pw = derive_kv_env_segment("密码");
        let seg_acct = derive_kv_env_segment("账号");
        let seg_db1 = derive_kv_env_segment("数据库_1");
        let seg_cache1 = derive_kv_env_segment("缓存_1");
        let seg_region = derive_kv_env_segment("区域");
        let seg_node1 = derive_kv_env_segment("节点_1");

        let expected_cred_pw = format!("TF_CRED_CN_KV_{seg_pw}");
        let expected_cred_acct = format!("TF_CRED_CN_KV_{seg_acct}");
        let expected_cred_db1 = format!("TF_CRED_CN_KV_{seg_db1}");
        let expected_cred_cache1 = format!("TF_CRED_CN_KV_{seg_cache1}");
        let expected_srv_pw = format!("TF_SRV_CN_SRV_APP_{seg_pw}");
        let expected_cfg_region = format!("TF_CFG_CN_CFG_{seg_region}");
        let expected_cfg_node1 = format!("TF_CFG_CN_CFG_{seg_node1}");
        let expected_cfg_cache1 = format!("TF_CFG_CN_CFG_{seg_cache1}");

        // Preview and build must emit identical env var names.
        for var in [
            &expected_cred_pw,
            &expected_cred_acct,
            &expected_cred_db1,
            &expected_cred_cache1,
            &expected_srv_pw,
            &expected_cfg_region,
            &expected_cfg_node1,
            &expected_cfg_cache1,
        ] {
            assert!(
                preview.env_vars.iter().any(|v| &v.name == var),
                "preview missing {var}"
            );
            assert!(payload.env_vars.contains_key(var), "payload missing {var}");
        }
        assert_eq!(
            payload.env_vars.get(&expected_cred_pw).map(String::as_str),
            Some("cn-rotated-secret-2")
        );
        assert_eq!(
            payload.env_vars.get("PORTAL_PASS").map(String::as_str),
            Some("cn-rotated-secret-2")
        );
        assert_eq!(
            payload.env_vars.get("SRV_APP_PASS").map(String::as_str),
            Some("cn-rotated-secret-2")
        );
        assert_eq!(
            payload
                .env_vars
                .get(&expected_cfg_region)
                .map(String::as_str),
            Some("cn-shanghai")
        );
        assert_eq!(
            payload.env_vars.get("CUSTOM_REGION").map(String::as_str),
            Some("cn-shanghai")
        );

        // Verify resources.json key_envs in both preview and materialized payload.
        for manifest in [&preview.resources_json_preview, &payload.resources_manifest] {
            let cred_key_envs = manifest["credentials"][0]["key_envs"].as_object().unwrap();
            assert_eq!(
                cred_key_envs["密码"].as_str(),
                Some(expected_cred_pw.as_str())
            );
            assert_eq!(
                cred_key_envs["数据库_1"].as_str(),
                Some(expected_cred_db1.as_str())
            );
            let srv_slot_key_envs = manifest["servers"][0]["credentials"]["app"]["key_envs"]
                .as_object()
                .unwrap();
            assert_eq!(
                srv_slot_key_envs["密码"].as_str(),
                Some(expected_srv_pw.as_str())
            );
            let cfg_key_envs = manifest["kv_configs"][0]["key_envs"].as_object().unwrap();
            assert_eq!(
                cfg_key_envs["区域"].as_str(),
                Some(expected_cfg_region.as_str())
            );
            assert_eq!(
                cfg_key_envs["节点_1"].as_str(),
                Some(expected_cfg_node1.as_str())
            );
        }
        let preview_json_str = serde_json::to_string(&preview).unwrap();
        assert!(!preview_json_str.contains("cn-rotated-secret-2"));

        // Redaction entry registered with ASCII-safe alias and full secret value.
        let redact_entry = payload
            .redaction_secrets
            .iter()
            .find(|e| e.value == "cn-rotated-secret-2")
            .expect("missing redaction entry for Chinese KV_SECRET value");
        assert!(
            redact_entry.alias.is_ascii(),
            "redaction alias must be ASCII: {}",
            redact_entry.alias
        );
    }

    #[tokio::test]
    async fn domain_and_hyphen_aliases_roundtrip_and_selector_env_norm_dedup() {
        let repo = test_repo().await;
        let _ws = create_dummy_workspace(&repo, "WS-DOM-ALIAS", "Domain Alias").await;

        let ssh_cred = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-DOM-SSH".into()),
                name: "Domain SSH".into(),
                owner_group: "web".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::SshKey {
                    username: "ops".into(),
                    private_key:
                        "-----BEGIN OPENSSH PRIVATE KEY-----\nabc\n-----END OPENSSH PRIVATE KEY-----"
                            .into(),
                    passphrase: None,
                },
            })
            .await
            .unwrap();

        let (jump, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-JUMP-DOM".into()),
                name: "Jump Host".into(),
                default_alias: "jump-hz.muidea.com".into(),
                owner_group: "web".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "jump-hz.muidea.com".into(),
                    port: 2222,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: ssh_cred.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        let (srv, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-WWW-DOM".into()),
                name: "WWW".into(),
                default_alias: "www.muidea.com".into(),
                owner_group: "web".into(),
                tags: vec!["sel:dom".into()],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "www.muidea.com".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: Some(jump.resource_id.clone()),
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "ssh".into(),
                        credential_id: ssh_cred.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        // Patching domain alias remains valid; unsafe aliases are rejected.
        let (srv_patched, _) = repo
            .patch_shared_resource(
                &srv.resource_id,
                PatchSharedResourceRequest {
                    default_alias: Some("www.muidea.com".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(srv_patched.default_alias, "www.muidea.com");
        for bad_alias in ["-bad", "foo.", "a..b"] {
            assert!(matches!(
                repo.patch_shared_resource(
                    &srv.resource_id,
                    PatchSharedResourceRequest {
                        default_alias: Some(bad_alias.into()),
                        ..Default::default()
                    },
                )
                .await,
                Err(TaskFlowError::InvalidRequest(_))
            ));
        }

        let (ep, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("EP-DOM".into()),
                name: "API Endpoint".into(),
                default_alias: "api-v2.muidea.com".into(),
                owner_group: "web".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Endpoint {
                    protocol: "https".into(),
                    endpoint_url: "https://api-v2.muidea.com/v1".into(),
                    environment: Some("prod".into()),
                    credential_slots: vec![],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        let bindings = vec![
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: srv.resource_id.clone(),
                    alias_override: None,
                    env_aliases: BTreeMap::new(),
                },
                read_only_notice: None,
            },
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectResource {
                    resource_id: ep.resource_id.clone(),
                    alias_override: None,
                    env_aliases: BTreeMap::new(),
                },
                read_only_notice: None,
            },
            WorkspaceResourceBindingInput {
                binding_id: None,
                target: ResourceBindingTarget::DirectCredential {
                    credential_id: ssh_cred.credential_id.clone(),
                    alias: "auth.muidea.com".into(),
                    env_aliases: BTreeMap::new(),
                },
                read_only_notice: None,
            },
        ];

        let preview = repo
            .preview_workspace_resources("WS-DOM-ALIAS", bindings.clone())
            .await
            .unwrap();
        assert!(
            preview.conflicts.is_empty(),
            "conflicts: {:?}",
            preview.conflicts
        );

        let _ = repo
            .put_workspace_resources("WS-DOM-ALIAS", bindings)
            .await
            .unwrap();
        let payload = repo
            .build_workspace_resources_payload("WS-DOM-ALIAS")
            .await
            .unwrap();
        assert_eq!(
            payload
                .env_vars
                .get("TF_SRV_WWW_MUIDEA_COM_HOST")
                .map(String::as_str),
            Some("www.muidea.com")
        );
        assert_eq!(
            payload
                .env_vars
                .get("TF_EP_API_V2_MUIDEA_COM_URL")
                .map(String::as_str),
            Some("https://api-v2.muidea.com/v1")
        );
        assert!(
            payload
                .env_vars
                .contains_key("TF_CRED_AUTH_MUIDEA_COM_KEY_FILE")
        );
        assert!(payload.ssh_config.contains("Host www.muidea.com"));
        assert!(payload.ssh_config.contains("ProxyJump jump-hz.muidea.com"));
        let key_names: Vec<&str> = payload
            .ssh_keys
            .iter()
            .map(|k| k.file_name.as_str())
            .collect();
        assert!(
            key_names.contains(&"srv_www.muidea.com_ssh.key"),
            "{key_names:?}"
        );
        assert!(
            key_names.contains(&"cred_auth.muidea.com.key"),
            "{key_names:?}"
        );
        assert!(key_names.iter().all(|n| !n.contains("..")));

        // Selector with trailing dot prefix and env-norm collision dedup (www.muidea.com vs www_muidea_com).
        let _ = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("SRV-WWW-UND".into()),
                name: "WWW Underscore".into(),
                default_alias: "www_muidea_com".into(),
                owner_group: "web".into(),
                tags: vec!["sel:dom".into()],
                description: String::new(),
                spec: SharedResourceSpec::Server {
                    host: "10.0.10.10".into(),
                    port: 22,
                    os_family: Some("linux".into()),
                    arch: None,
                    environment: Some("prod".into()),
                    bastion_resource_id: None,
                    credential_slots: vec![],
                    extra_meta: BTreeMap::new(),
                },
            })
            .await
            .unwrap();

        let sel_preview = repo
            .preview_workspace_resources(
                "WS-DOM-ALIAS",
                vec![WorkspaceResourceBindingInput {
                    binding_id: None,
                    target: ResourceBindingTarget::ResourceSelector {
                        owner_group: None,
                        required_tags: vec!["sel:dom".into()],
                        kinds: vec![SharedResourceKind::Server],
                        alias_prefix: Some("prod.".into()),
                    },
                    read_only_notice: None,
                }],
            )
            .await
            .unwrap();
        assert!(
            sel_preview.conflicts.is_empty(),
            "selector conflicts: {:?}",
            sel_preview.conflicts
        );
        let sel_aliases: Vec<&str> = sel_preview
            .servers
            .iter()
            .map(|s| s.alias.as_str())
            .collect();
        assert!(
            sel_aliases.contains(&"prod.www.muidea.com"),
            "{sel_aliases:?}"
        );
        assert!(
            sel_aliases.contains(&"prod.www_muidea_com_2"),
            "{sel_aliases:?}"
        );
    }

    #[tokio::test]
    async fn v217_workorch_acp_llm_endpoint_isolation_protection_and_rotation() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

        let api_tok = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-LLM-1".into()),
                name: "LLM Key".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::ApiToken {
                    token: "sk-workorch-super-secret-9999".into(),
                    header_name: "Authorization".into(),
                    scheme: "Bearer".into(),
                    endpoint_hint: None,
                },
            })
            .await
            .unwrap();

        let ep = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-LLM-EP".into()),
                name: "Primary LLM".into(),
                default_alias: "primary_llm".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Endpoint {
                    protocol: "https".into(),
                    endpoint_url: "https://llm.example.com/v1/chat/completions".into(),
                    environment: Some("prod".into()),
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "api_token".into(),
                        credential_id: api_tok.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::from([
                        ("api_style".into(), "openai".into()),
                        ("model".into(), "gpt-4.1".into()),
                        ("models".into(), r#"["gpt-4.1","o3"]"#.into()),
                    ]),
                },
            })
            .await
            .unwrap()
            .0;

        let rev_ep = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-REV-LLM".into()),
                name: "Review LLM".into(),
                default_alias: "review_llm".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Endpoint {
                    protocol: "https".into(),
                    endpoint_url: "https://api.anthropic.com/v1/messages".into(),
                    environment: Some("prod".into()),
                    credential_slots: vec![],
                    extra_meta: BTreeMap::from([
                        ("api_style".into(), "anthropic".into()),
                        ("model".into(), "claude-sonnet-4".into()),
                    ]),
                },
            })
            .await
            .unwrap()
            .0;

        let kv = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-NOT-EP".into()),
                name: "Not Endpoint".into(),
                default_alias: "not_ep".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::KvConfig {
                    entries: BTreeMap::from([("A".into(), "B".into())]),
                },
            })
            .await
            .unwrap()
            .0;

        // Non-ENDPOINT resource rejected for acp_llm_endpoint_resource_id.
        let bad_ws = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-BAD-EP".into()),
                    name: "Bad EP".into(),
                    work_dir: None,
                    owner_group: "ai".into(),
                    common_goal: "test".into(),
                    retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "master".into(),
                    },
                    default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: taskflow_proto::TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 512,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: None,
                    acp_llm_endpoint_resource_id: Some(kv.resource_id.clone()),
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: None,
                },
                None,
            )
            .await;
        assert!(bad_ws.is_err(), "non-ENDPOINT resource must be rejected");

        // Workspace with NO regular resource_bindings, only ACP LLM endpoint + review override endpoint.
        let (ws, _) = repo
            .create_workspace(
                CreateWorkspaceRequest {
                    workspace_id: Some("WS-WO-LLM".into()),
                    name: "WorkOrch LLM".into(),
                    work_dir: None,
                    owner_group: "ai".into(),
                    common_goal: "test".into(),
                    retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                    git_source: GitRepoSource::BuiltinManaged {
                        base_ref: "master".into(),
                    },
                    default_input_timeout: taskflow_proto::InteractionTimeoutPolicy::KeepWaiting,
                    allow_auto_plan_mutation: false,
                    priority: taskflow_proto::TaskPriority::P2,
                    required_slots: 1,
                    disk_quota_mb: 512,
                    affinity_tags: vec![],
                    routing_keywords: vec![],
                    assigned_node_id: None,
                    seed_files: vec![],
                    process_data_store: None,
                    resource_bindings: vec![],
                    governance_bindings: vec![],
                    default_acp_profile: Some("workorch".into()),
                    acp_llm_endpoint_resource_id: Some(ep.resource_id.clone()),
                    acp_llm_extra_endpoint_resource_ids: vec![],
                    default_acp_model: None,
                    default_acp_thought_level: None,
                    context_manifest: None,
                    auto_review_override: Some(WorkspaceAutoReviewOverride {
                        review_agent_profile: Some("workorch".into()),
                        review_llm_endpoint_resource_id: Some(rev_ep.resource_id.clone()),
                        ..Default::default()
                    }),
                },
                None,
            )
            .await
            .unwrap();
        assert_eq!(ws.default_acp_profile.as_deref(), Some("workorch"));
        assert_eq!(
            ws.acp_llm_endpoint_resource_id.as_deref(),
            Some(ep.resource_id.as_str())
        );
        assert!(
            ws.resource_bundle_digest.is_some(),
            "ACP LLM endpoint alone must produce deterministic bundle_digest"
        );

        let payload = repo
            .build_workspace_resources_payload("WS-WO-LLM")
            .await
            .unwrap();
        assert!(
            !payload.env_vars.contains_key("WORKORCH_API_KEY"),
            "business env_vars must never contain WORKORCH_API_KEY"
        );
        assert!(
            !payload
                .resources_manifest
                .to_string()
                .contains("sk-workorch-super-secret-9999"),
            "resources_manifest must never leak WORKORCH_API_KEY"
        );
        assert_eq!(
            payload
                .acp_llm_env_vars
                .get("WORKORCH_PROVIDER")
                .map(String::as_str),
            Some("openai")
        );
        assert_eq!(
            payload
                .acp_llm_env_vars
                .get("WORKORCH_BASE_URL")
                .map(String::as_str),
            Some("https://llm.example.com/v1")
        );
        assert_eq!(
            payload
                .acp_llm_env_vars
                .get("WORKORCH_API_KEY")
                .map(String::as_str),
            Some("sk-workorch-super-secret-9999")
        );
        assert_eq!(
            payload
                .review_acp_llm_env_vars
                .get("WORKORCH_PROVIDER")
                .map(String::as_str),
            Some("anthropic")
        );
        assert!(
            payload
                .redaction_secrets
                .iter()
                .any(|s| s.value == "sk-workorch-super-secret-9999"),
            "API_TOKEN must be registered in redaction_secrets"
        );

        // Delete & kind-change protection (409 Conflict) + system_reference_count.
        let ep_detail = repo.get_shared_resource(&ep.resource_id).await.unwrap();
        assert_eq!(ep_detail.system_reference_count, 1);
        assert!(matches!(
            repo.delete_shared_resource(&ep.resource_id).await,
            Err(TaskFlowError::Conflict(_))
        ));
        assert!(matches!(
            repo.delete_shared_resource(&rev_ep.resource_id).await,
            Err(TaskFlowError::Conflict(_))
        ));
        assert!(matches!(
            repo.patch_shared_resource(
                &ep.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: BTreeMap::from([("X".into(), "Y".into())]),
                    }),
                    ..Default::default()
                },
            )
            .await,
            Err(TaskFlowError::Conflict(_))
        ));

        // Credential rotation includes WS-WO-LLM in affected_ws_ids and changes bundle_digest.
        let digest_before = payload.bundle_digest.clone();
        let (_, affected) = repo
            .rotate_credential(
                &api_tok.credential_id,
                taskflow_proto::RotateCredentialRequest {
                    payload: CredentialSecretPayload::ApiToken {
                        token: "sk-workorch-rotated-8888".into(),
                        header_name: "Authorization".into(),
                        scheme: "Bearer".into(),
                        endpoint_hint: None,
                    },
                },
            )
            .await
            .unwrap();
        assert!(affected.contains(&"WS-WO-LLM".to_string()), "{affected:?}");
        let payload_after = repo
            .build_workspace_resources_payload("WS-WO-LLM")
            .await
            .unwrap();
        assert_ne!(payload_after.bundle_digest, digest_before);
        assert_eq!(
            payload_after
                .acp_llm_env_vars
                .get("WORKORCH_API_KEY")
                .map(String::as_str),
            Some("sk-workorch-rotated-8888")
        );

        // Governance profile review_llm_endpoint_resource_id reference protection.
        let gp = repo
            .create_governance_profile(taskflow_proto::CreateGovernanceProfileRequest {
                slug: "wo-rev-ep-guard".into(),
                name: "WorkOrch Rev Guard".into(),
                category: taskflow_proto::GovernanceProfileCategory::Custom,
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: taskflow_proto::GovernanceProfileSpec {
                    review_policy: taskflow_proto::GovernanceReviewPolicy {
                        review_llm_endpoint_resource_id: Some(ep.resource_id.clone()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        let refs = repo
            .get_shared_resource_references(&ep.resource_id)
            .await
            .unwrap();
        assert!(
            refs.references
                .iter()
                .any(|r| r.target_kind == "WORKSPACE_ACP_LLM" && r.target_id == "WS-WO-LLM")
        );
        assert!(
            refs.references
                .iter()
                .any(|r| r.target_kind == "GOVERNANCE_REVIEW_LLM" && r.target_id == gp.profile_id)
        );
        assert_eq!(refs.direct_reference_count, 2);

        let rev_refs = repo
            .get_shared_resource_references(&rev_ep.resource_id)
            .await
            .unwrap();
        assert!(
            rev_refs
                .references
                .iter()
                .any(|r| r.target_kind == "WORKSPACE_REVIEW_LLM" && r.target_id == "WS-WO-LLM")
        );
    }

    #[tokio::test]
    async fn v217_pinned_governance_revision_review_endpoint_409_and_toggle_digest() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

        let cred = repo
            .create_credential(CreateCredentialRequest {
                credential_id: Some("CRED-PIN-EP".into()),
                name: "Pinned EP Cred".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                payload: CredentialSecretPayload::ApiToken {
                    token: "sk-pinned-rev-secret-777".into(),
                    header_name: "Authorization".into(),
                    scheme: "Bearer".into(),
                    endpoint_hint: None,
                },
            })
            .await
            .unwrap();
        let (ep, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-EP-PIN".into()),
                name: "Pinned Rev LLM".into(),
                default_alias: "pinned_llm".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::Endpoint {
                    protocol: "https".into(),
                    endpoint_url: "https://api.example.com/v1".into(),
                    environment: Some("prod".into()),
                    credential_slots: vec![ResourceCredentialSlot {
                        role: "api_token".into(),
                        credential_id: cred.credential_id.clone(),
                        note: String::new(),
                    }],
                    extra_meta: BTreeMap::from([("api_style".into(), "openai".into())]),
                },
            })
            .await
            .unwrap();

        let gp = repo
            .create_governance_profile(taskflow_proto::CreateGovernanceProfileRequest {
                slug: "wo-pinned-ep-guard".into(),
                name: "Pinned EP Guard".into(),
                category: taskflow_proto::GovernanceProfileCategory::Custom,
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                enabled: true,
                spec: taskflow_proto::GovernanceProfileSpec {
                    review_policy: taskflow_proto::GovernanceReviewPolicy {
                        review_llm_endpoint_resource_id: Some(ep.resource_id.clone()),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        repo.create_workspace(
            taskflow_proto::CreateWorkspaceRequest {
                workspace_id: Some("WS-PIN".into()),
                name: "WS Pinned".into(),
                owner_group: "ai".into(),
                common_goal: "test pinned rev".into(),
                retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
                git_source: taskflow_proto::GitRepoSource::BuiltinManaged {
                    base_ref: "master".into(),
                },
                default_input_timeout: Default::default(),
                allow_auto_plan_mutation: false,
                priority: taskflow_proto::TaskPriority::P2,
                required_slots: 1,
                disk_quota_mb: 512,
                affinity_tags: vec![],
                routing_keywords: vec![],
                assigned_node_id: None,
                work_dir: Some("ws-pin".into()),
                seed_files: vec![],
                process_data_store: None,
                resource_bindings: vec![],
                governance_bindings: vec![taskflow_proto::WorkspaceGovernanceBindingInput {
                    profile_id: gp.profile_id.clone(),
                    enabled: true,
                    version_mode: taskflow_proto::GovernanceVersionMode::PinnedRevision,
                    pinned_revision: Some(gp.revision),
                    sort_order: 0,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                }],
                default_acp_profile: None,
                acp_llm_endpoint_resource_id: None,
                acp_llm_extra_endpoint_resource_ids: vec![],
                default_acp_model: None,
                default_acp_thought_level: None,
                context_manifest: None,
                auto_review_override: None,
            },
            None,
        )
        .await
        .unwrap();

        // Update profile to rev.2 removing review_llm_endpoint_resource_id.
        repo.update_governance_profile(
            &gp.profile_id,
            taskflow_proto::UpdateGovernanceProfileRequest {
                name: gp.name.clone(),
                category: gp.category,
                owner_group: gp.owner_group.clone(),
                tags: gp.tags.clone(),
                description: gp.description.clone(),
                enabled: true,
                change_note: "remove ep from latest".into(),
                spec: taskflow_proto::GovernanceProfileSpec::default(),
                auto_sync: true,
                auto_attach_rules: None,
                clear_auto_attach_rules: false,
            },
        )
        .await
        .unwrap();

        // Delete AND kind-change MUST fail with Conflict because WS-PIN still pins rev.1.
        let del_err = repo
            .delete_shared_resource(&ep.resource_id)
            .await
            .expect_err("pinned rev.1 must block delete");
        assert!(matches!(del_err, TaskFlowError::Conflict(_)), "{del_err:?}");
        let kind_err = repo
            .patch_shared_resource(
                &ep.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: BTreeMap::from([("A".into(), "1".into())]),
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("pinned rev.1 must block kind change");
        assert!(
            matches!(kind_err, TaskFlowError::Conflict(_)),
            "{kind_err:?}"
        );

        let refs = repo
            .get_shared_resource_references(&ep.resource_id)
            .await
            .unwrap();
        assert!(
            refs.references
                .iter()
                .any(|r| r.target_kind == "GOVERNANCE_REVIEW_LLM"
                    && r.target_id == gp.profile_id
                    && r.detail.contains("WS-PIN"))
        );

        let before = repo
            .build_workspace_resources_payload("WS-PIN")
            .await
            .unwrap();
        assert_eq!(
            before
                .review_acp_llm_env_vars
                .get("WORKORCH_API_KEY")
                .map(String::as_str),
            Some("sk-pinned-rev-secret-777")
        );

        // Disabling profile must recompute WS-PIN digest and drop review_acp_llm_env_vars even though latest rev has no endpoint.
        repo.toggle_governance_profile(
            &gp.profile_id,
            taskflow_proto::ToggleGovernanceProfileRequest {
                enabled: false,
                change_note: "disable".into(),
                auto_sync: true,
            },
        )
        .await
        .unwrap();
        let disabled = repo
            .build_workspace_resources_payload("WS-PIN")
            .await
            .unwrap();
        assert_ne!(disabled.bundle_digest, before.bundle_digest);
        assert!(disabled.review_acp_llm_env_vars.is_empty());

        // Re-enabling profile restores digest and review_acp_llm_env_vars.
        repo.toggle_governance_profile(
            &gp.profile_id,
            taskflow_proto::ToggleGovernanceProfileRequest {
                enabled: true,
                change_note: "enable".into(),
                auto_sync: true,
            },
        )
        .await
        .unwrap();
        let reenabled = repo
            .build_workspace_resources_payload("WS-PIN")
            .await
            .unwrap();
        assert_eq!(reenabled.bundle_digest, before.bundle_digest);
        assert_eq!(
            reenabled
                .review_acp_llm_env_vars
                .get("WORKORCH_API_KEY")
                .map(String::as_str),
            Some("sk-pinned-rev-secret-777")
        );
    }

    #[tokio::test]
    async fn v030_extra_llm_endpoints_validation_refs_rotation_injection_and_review_isolation() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let make_tok = |id: &str, tok: &str| {
            let id = id.to_string();
            let tok = tok.to_string();
            let repo = &repo;
            async move {
                repo.create_credential(CreateCredentialRequest {
                    credential_id: Some(id),
                    name: "Tok".into(),
                    owner_group: "ai".into(),
                    tags: vec![],
                    description: String::new(),
                    payload: CredentialSecretPayload::ApiToken {
                        token: tok,
                        header_name: "Authorization".into(),
                        scheme: "Bearer".into(),
                        endpoint_hint: None,
                    },
                })
                .await
                .unwrap()
            }
        };
        let c1 = make_tok("CRED-EX-1", "sk-primary-ep-secret-111").await;
        let c2 = make_tok("CRED-EX-2", "sk-extra-ep-secret-222").await;
        let c3 = make_tok("CRED-EX-3", "sk-review-ep-secret-333").await;
        let kv = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-EX-KV".into()),
                name: "KV".into(),
                default_alias: "kv_bad".into(),
                owner_group: "ai".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::KvConfig {
                    entries: BTreeMap::from([("A".into(), "1".into())]),
                },
            })
            .await
            .unwrap()
            .0;
        let make_ep = |id: &str, alias: &str, url: &str, cid: &str, model: &str| {
            let id = id.to_string();
            let alias = alias.to_string();
            let url = url.to_string();
            let cid = cid.to_string();
            let model = model.to_string();
            let repo = &repo;
            async move {
                repo.create_shared_resource(CreateSharedResourceRequest {
                    resource_id: Some(id),
                    name: alias.clone(),
                    default_alias: alias,
                    owner_group: "ai".into(),
                    tags: vec![],
                    description: String::new(),
                    spec: SharedResourceSpec::Endpoint {
                        protocol: "https".into(),
                        endpoint_url: url,
                        environment: Some("prod".into()),
                        credential_slots: vec![ResourceCredentialSlot {
                            role: "api_token".into(),
                            credential_id: cid,
                            note: String::new(),
                        }],
                        extra_meta: BTreeMap::from([("model".into(), model)]),
                    },
                })
                .await
                .unwrap()
                .0
            }
        };
        let ep1 = make_ep(
            "RES-EX-1",
            "primary_ds",
            "https://api.deepseek.com/v1",
            &c1.credential_id,
            "deepseek-flash",
        )
        .await;
        let ep2 = make_ep(
            "RES-EX-2",
            "extra_anth",
            "https://api.anthropic.com/v1/messages",
            &c2.credential_id,
            "claude-sonnet-4",
        )
        .await;
        let ep_rev = make_ep(
            "RES-EX-REV",
            "rev_ep",
            "https://api.openai.com/v1",
            &c3.credential_id,
            "gpt-4.1",
        )
        .await;

        let base_req = |extras: Vec<String>| CreateWorkspaceRequest {
            workspace_id: Some("WS-EX-BAD".into()),
            name: "Bad".into(),
            owner_group: "ai".into(),
            common_goal: "test".into(),
            retention_policy: taskflow_proto::WorkspaceRetentionPolicy::ContextOnly,
            git_source: GitRepoSource::BuiltinManaged {
                base_ref: "master".into(),
            },
            default_input_timeout: Default::default(),
            allow_auto_plan_mutation: false,
            priority: taskflow_proto::TaskPriority::P2,
            required_slots: 1,
            disk_quota_mb: 512,
            affinity_tags: vec![],
            routing_keywords: vec![],
            assigned_node_id: None,
            work_dir: None,
            seed_files: vec![],
            process_data_store: None,
            resource_bindings: vec![],
            governance_bindings: vec![],
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: Some(ep1.resource_id.clone()),
            acp_llm_extra_endpoint_resource_ids: extras,
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: Some(WorkspaceAutoReviewOverride {
                review_llm_endpoint_resource_id: Some(ep_rev.resource_id.clone()),
                ..Default::default()
            }),
        };

        assert!(
            repo.create_workspace(base_req(vec![kv.resource_id.clone()]), None)
                .await
                .is_err()
        );
        assert!(
            repo.create_workspace(
                base_req((0..17).map(|i| format!("RES-{i}")).collect()),
                None
            )
            .await
            .is_err()
        );

        let mut ok_req = base_req(vec![
            ep1.resource_id.clone(),
            ep2.resource_id.clone(),
            ep2.resource_id.clone(),
        ]);
        ok_req.workspace_id = Some("WS-EX-OK".into());
        let (ws, _) = repo.create_workspace(ok_req, None).await.unwrap();
        assert_eq!(
            ws.acp_llm_extra_endpoint_resource_ids,
            vec![ep2.resource_id.clone()]
        );

        // Delete protection includes WORKSPACE_ACP_LLM_EXTRA
        let refs = repo
            .get_shared_resource_references(&ep2.resource_id)
            .await
            .unwrap();
        assert!(
            refs.references
                .iter()
                .any(|r| r.target_kind == "WORKSPACE_ACP_LLM_EXTRA" && r.target_id == "WS-EX-OK")
        );
        assert!(repo.delete_shared_resource(&ep2.resource_id).await.is_err());

        // Rotation / edit fan-out includes WS-EX-OK
        let (_, affected) = repo
            .patch_shared_resource(
                &ep2.resource_id,
                PatchSharedResourceRequest {
                    description: Some("updated".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert!(affected.contains(&"WS-EX-OK".to_string()), "{affected:?}");

        let payload = repo
            .build_workspace_resources_payload("WS-EX-OK")
            .await
            .unwrap();
        let manifest_str = payload.resources_manifest.to_string();
        assert!(!manifest_str.contains("sk-primary-ep-secret-111"));
        assert!(!manifest_str.contains("sk-extra-ep-secret-222"));
        assert!(!manifest_str.contains("sk-review-ep-secret-333"));
        assert!(payload.env_vars.is_empty());

        let inj = payload.acp_llm_provider_injection.as_ref().unwrap();
        assert_eq!(inj.default_provider, "primary_ds");
        assert_eq!(inj.providers.len(), 2);
        assert_eq!(inj.providers[0].name, "primary_ds");
        assert_eq!(inj.providers[0].provider_type, "deepseek");
        assert_eq!(inj.providers[1].name, "extra_anth");
        assert_eq!(inj.providers[1].provider_type, "anthropic");

        let rev_inj = payload.review_acp_llm_provider_injection.as_ref().unwrap();
        assert_eq!(rev_inj.providers.len(), 1);
        assert_eq!(rev_inj.providers[0].name, "rev_ep");
        assert_eq!(
            rev_inj.providers[0].api_key.as_deref(),
            Some("sk-review-ep-secret-333")
        );

        // Removing extra endpoint changes bundle_digest
        let before_digest = payload.bundle_digest.clone();
        repo.patch_workspace(
            "WS-EX-OK",
            taskflow_proto::PatchWorkspaceRequest {
                acp_llm_extra_endpoint_resource_ids: Some(vec![]),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let after = repo
            .build_workspace_resources_payload("WS-EX-OK")
            .await
            .unwrap();
        assert_ne!(after.bundle_digest, before_digest);
        assert_eq!(
            after
                .acp_llm_provider_injection
                .as_ref()
                .unwrap()
                .providers
                .len(),
            1
        );

        // [F-01] Primary=None + extra=[ep2]: acp_llm_env_vars stays empty,
        // has_primary_default is false, single_default_only() is None, review gets nothing.
        repo.patch_workspace(
            "WS-EX-OK",
            taskflow_proto::PatchWorkspaceRequest {
                acp_llm_endpoint_resource_id: Some(String::new()),
                acp_llm_extra_endpoint_resource_ids: Some(vec![ep2.resource_id.clone()]),
                auto_review_override: Some(WorkspaceAutoReviewOverride::default()),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let extra_only = repo
            .build_workspace_resources_payload("WS-EX-OK")
            .await
            .unwrap();
        assert!(
            extra_only.acp_llm_env_vars.is_empty(),
            "extra-only workspace must not populate acp_llm_env_vars: {:?}",
            extra_only.acp_llm_env_vars
        );
        assert!(extra_only.review_acp_llm_env_vars.is_empty());
        assert!(extra_only.review_acp_llm_provider_injection.is_none());
        let extra_inj = extra_only.acp_llm_provider_injection.as_ref().unwrap();
        assert!(!extra_inj.has_primary_default);
        assert!(extra_inj.default_provider.is_empty());
        assert_eq!(extra_inj.providers.len(), 1);
        assert_eq!(extra_inj.providers[0].name, "extra_anth");
        assert!(extra_inj.single_default_only().is_none());
        let extra_meta = extra_inj.to_acp_meta_json(None).unwrap();
        assert!(extra_meta.get("defaultProvider").is_none());

        // [G-01] Extra-only endpoint is counted in system_reference_count and protected against kind changes (409).
        let ep2_get = repo.get_shared_resource(&ep2.resource_id).await.unwrap();
        assert_eq!(ep2_get.system_reference_count, 1);
        let ep2_listed = repo
            .list_shared_resources(&SharedResourceListQuery::default())
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.resource_id == ep2.resource_id)
            .unwrap();
        assert_eq!(ep2_listed.system_reference_count, 1);
        let mut kv_entries = BTreeMap::new();
        kv_entries.insert("k".into(), "v".into());
        let patch_err = repo
            .patch_shared_resource(
                &ep2.resource_id,
                PatchSharedResourceRequest {
                    spec: Some(SharedResourceSpec::KvConfig {
                        entries: kv_entries,
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(patch_err, TaskFlowError::Conflict(_)),
            "extra-only endpoint kind change must return 409 Conflict, got: {patch_err:?}"
        );

        // [G-03] Single-endpoint injection helper returns decrypted bundle, legacy env, and redaction secret.
        let (inj, legacy_env, secrets) = repo
            .resolve_workorch_single_endpoint_injection(&ep2.resource_id)
            .await
            .unwrap()
            .expect("endpoint injection must resolve");
        assert!(inj.has_primary_default);
        assert_eq!(inj.default_provider, "extra_anth");
        assert_eq!(inj.providers.len(), 1);
        assert_eq!(
            inj.providers[0].api_key.as_deref(),
            Some("sk-extra-ep-secret-222")
        );
        assert_eq!(
            legacy_env.get("WORKORCH_API_KEY").map(String::as_str),
            Some("sk-extra-ep-secret-222")
        );
        assert_eq!(secrets, vec!["sk-extra-ep-secret-222".to_string()]);
        assert!(
            repo.resolve_workorch_single_endpoint_injection("RES-MISSING")
                .await
                .unwrap()
                .is_none()
        );
        let (kv_res, _) = repo
            .create_shared_resource(CreateSharedResourceRequest {
                resource_id: Some("RES-KV-G03".into()),
                name: "KV G03".into(),
                default_alias: "kv_g03".into(),
                owner_group: "ops".into(),
                tags: vec![],
                description: String::new(),
                spec: SharedResourceSpec::KvConfig {
                    entries: BTreeMap::from([("A".into(), "B".into())]),
                },
            })
            .await
            .unwrap();
        assert!(
            repo.resolve_workorch_single_endpoint_injection(&kv_res.resource_id)
                .await
                .unwrap()
                .is_none()
        );
    }
}
