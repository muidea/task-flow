use crate::repo::{TaskFlowRepo, db_err, now_utc_str};
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::{HashMap, HashSet};
use taskflow_proto::{
    CreateGovernanceProfileRequest, EffectiveGovernancePolicy, GOVERNANCE_DEFAULT_ANCHOR_BUDGET,
    GOVERNANCE_EXPANDED_ANCHOR_BUDGET, GOVERNANCE_T0_ANCHOR_MAX_CHARS,
    GovernanceAffectedWorkspacePreview, GovernanceBoundWorkspaceSummary, GovernanceGuardRule,
    GovernanceGuardRuleSummary, GovernanceProfile, GovernanceProfileCategory,
    GovernanceProfileDetailResponse, GovernanceProfileRevision, GovernanceProfileSpec,
    GovernanceReviewPolicy, GovernanceVersionMode, GuardCwdScope, GuardEnforcementMode,
    GuardRunEvidence, PreviewEffectiveGovernanceRequest, PreviewEffectiveGovernanceResponse,
    PromoteGovernanceLessonRequest, PromoteGovernanceLessonResponse,
    PromoteGovernanceLessonSection, ResolvedGovernanceBinding, TaskFlowError, TaskFlowResult,
    ToggleGovernanceProfileRequest, UpdateGovernanceProfileRequest,
    WorkspaceGovernanceBindingInput, WorkspaceGovernanceBindingView, WorkspaceGovernanceResponse,
    compile_effective_governance_policy_pure, validate_extra_charter_rules,
    validate_governance_profile_spec, validate_governance_slug,
};
use uuid::Uuid;

#[derive(FromRow)]
struct GovernanceProfileRow {
    profile_id: String,
    slug: String,
    name: String,
    category: String,
    owner_group: String,
    tags_json: String,
    description: String,
    is_builtin: i64,
    enabled: i64,
    revision: i64,
    spec_json: String,
    bound_workspace_count: i64,
    created_at: String,
    updated_at: String,
}

impl GovernanceProfileRow {
    fn into_model(self) -> TaskFlowResult<GovernanceProfile> {
        let category = GovernanceProfileCategory::parse(&self.category).ok_or_else(|| {
            TaskFlowError::Internal(format!(
                "corrupt governance profile category '{}' for {}",
                self.category, self.profile_id
            ))
        })?;
        let tags: Vec<String> = serde_json::from_str(&self.tags_json).unwrap_or_default();
        let spec: GovernanceProfileSpec = serde_json::from_str(&self.spec_json).map_err(|e| {
            TaskFlowError::Internal(format!(
                "corrupt governance spec_json for '{}': {e}",
                self.profile_id
            ))
        })?;
        Ok(GovernanceProfile {
            profile_id: self.profile_id,
            slug: self.slug,
            name: self.name,
            category,
            owner_group: self.owner_group,
            tags,
            description: self.description,
            is_builtin: self.is_builtin != 0,
            enabled: self.enabled != 0,
            revision: self.revision,
            spec,
            bound_workspace_count: self.bound_workspace_count.max(0) as u64,
            created_at: self.created_at,
            updated_at: self.updated_at,
        })
    }
}

#[derive(FromRow)]
struct GovernanceRevisionRow {
    profile_id: String,
    revision: i64,
    spec_json: String,
    change_note: String,
    source_ws_id: Option<String>,
    created_at: String,
}

impl GovernanceRevisionRow {
    fn into_model(self) -> TaskFlowResult<GovernanceProfileRevision> {
        let spec: GovernanceProfileSpec = serde_json::from_str(&self.spec_json).map_err(|e| {
            TaskFlowError::Internal(format!(
                "corrupt governance revision spec_json for '{}' rev {}: {e}",
                self.profile_id, self.revision
            ))
        })?;
        Ok(GovernanceProfileRevision {
            profile_id: self.profile_id,
            revision: self.revision,
            spec,
            change_note: self.change_note,
            source_ws_id: self.source_ws_id,
            created_at: self.created_at,
        })
    }
}

#[derive(FromRow)]
struct BoundWorkspaceRow {
    workspace_id: String,
    workspace_name: String,
    workspace_status: String,
    version_mode: String,
    pinned_revision: Option<i64>,
    binding_enabled: i64,
    governance_policy_revision: i64,
    assigned_node_id: Option<String>,
    latest_revision: i64,
}

#[derive(FromRow)]
struct WorkspaceBindingJoinRow {
    binding_id: String,
    workspace_id: String,
    profile_id: String,
    version_mode: String,
    pinned_revision: Option<i64>,
    binding_enabled: i64,
    disabled_guard_rule_ids_json: String,
    extra_charter_rules_json: String,
    sort_order: i32,
    created_at: String,
    updated_at: String,
    profile_slug: String,
    profile_name: String,
    profile_category: String,
    profile_owner_group: String,
    profile_tags_json: String,
    profile_description: String,
    profile_is_builtin: i64,
    profile_enabled: i64,
    profile_latest_revision: i64,
    profile_spec_json: String,
    profile_created_at: String,
    profile_updated_at: String,
    resolved_revision_spec_json: Option<String>,
}

pub enum DeleteGovernanceProfileOutcome {
    Deleted,
    NotFound,
    InUse(Vec<GovernanceBoundWorkspaceSummary>),
}

pub enum PromoteGovernanceLessonOutcome {
    Preview(PromoteGovernanceLessonResponse),
    Applied(PromoteGovernanceLessonResponse, Vec<String>),
}

struct BuiltinSeed {
    profile_id: &'static str,
    slug: &'static str,
    name: &'static str,
    category: GovernanceProfileCategory,
    tags: &'static [&'static str],
    description: &'static str,
    spec: GovernanceProfileSpec,
}

fn builtin_governance_seeds() -> Vec<BuiltinSeed> {
    let csp_scan_cmd = concat!(
        "node -e \"const fs=require('fs');",
        "const re=new RegExp('\\\\bon[a-z]+\\\\s*=','i');",
        "for(const p of ['frontend/index.html','frontend/src/app.js','frontend/src/drafts.js','frontend/src/api.js']){",
        "if(fs.existsSync(p)&&re.test(fs.readFileSync(p,'utf8'))){",
        "console.error('INLINE_HANDLER',p);process.exit(1);}}\""
    );

    vec![
        BuiltinSeed {
            profile_id: "gov-core-engineering",
            slug: "core-engineering",
            name: "通用研发底座",
            category: GovernanceProfileCategory::Core,
            tags: &["core", "t0-anchor", "stop-policy"],
            description: "跨工作区通用的研发交付自检、停止标准（P2 降级 INFO / LGTM 收口 / 轮次熔断）与防隐式降级底座。",
            spec: GovernanceProfileSpec {
                charter_rules: vec![
                    "交付前必须完成生命周期(开/关/重置)、边界联动(断点/同构)、空/只读态与行为锁死自检".to_string(),
                    "未实跑命中 Guard 命令严禁声称通过".to_string(),
                ],
                preflight_checklist: vec![
                    "核对模态/抽屉打开与关闭复位（scrollTop、临时草稿、聚焦与快捷键）".to_string(),
                    "成对检查响应式断点与状态枚举映射同构性".to_string(),
                    "显式校验空列表、只读权限、离线降级及错误分支".to_string(),
                    "新修或改动核心逻辑时补齐可回归的自动断言".to_string(),
                ],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![],
                playbook_markdown: [
                    "### 通用研发底座执行指引",
                    "",
                    "1. 先定位事实源与全量调用链再动手修改；禁止基于记忆猜测符号名或接口字段。",
                    "2. P0（安全红线/数据损坏/崩溃）与 P1（功能缺陷/契约破坏/回归阻断）必须关闭。",
                    "3. P2 优化建议按 `INFO` 提示处理，不阻塞 `LGTM` 客观收口；追修最多 1 轮避免震荡。",
                ]
                .join("\n"),
            },
        },
        BuiltinSeed {
            profile_id: "gov-frontend-web",
            slug: "frontend-web",
            name: "Web 前端质量守卫",
            category: GovernanceProfileCategory::Stack,
            tags: &["frontend", "csp", "modal", "ui"],
            description: "面向 TaskFlow Console / 原生 Web 前端的 CSP 零内联脚本守卫、语法单测门禁与交互自检。",
            spec: GovernanceProfileSpec {
                charter_rules: vec![
                    "严格维持 zero-inline CSP（禁止 HTML/JS 模板出现内联事件处理器）".to_string(),
                    "固定宽高模态弹窗开启须复位 scrollTop 并禁止宽窄/高度跳变".to_string(),
                ],
                preflight_checklist: vec![
                    "上下文抽屉必须保持严格只读（禁止出现编辑/提交/刷新控制元素）".to_string(),
                    "新增弹窗/页签切换必须同时覆盖桌面端 >=1120px 与窄屏断点".to_string(),
                ],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![
                    GovernanceGuardRule {
                        rule_id: "fe-syntax-and-tests".to_string(),
                        name: "前端语法与单元测试".to_string(),
                        file_globs: vec!["frontend/**".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        command: "node --check frontend/src/api.js && node --check frontend/src/drafts.js && node --check frontend/src/app.js && node frontend/tests/run.mjs".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 120,
                        platforms: vec![],
                    },
                    GovernanceGuardRule {
                        rule_id: "fe-csp-inline-scan".to_string(),
                        name: "CSP 零内联事件静态扫描".to_string(),
                        file_globs: vec![
                            "frontend/**/*.html".to_string(),
                            "frontend/src/**/*.js".to_string(),
                        ],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        command: csp_scan_cmd.to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                    },
                ],
                playbook_markdown: [
                    "### Web 前端规范",
                    "",
                    "- 所有事件绑定统一通过 `addEventListener` 或容器事件委托完成。",
                    "- 命中 `frontend/**` 文件改动后，平台将自动串行执行 `fe-syntax-and-tests` 与 `fe-csp-inline-scan`。",
                ]
                .join("\n"),
            },
        },
        BuiltinSeed {
            profile_id: "gov-rust-workspace",
            slug: "rust-workspace",
            name: "Rust 工作区门禁",
            category: GovernanceProfileCategory::Stack,
            tags: &["rust", "cargo", "clippy", "fmt"],
            description: "面向 Rust 多 crate 工作区的格式化、Clippy 严格检查及核心单测护栏。",
            spec: GovernanceProfileSpec {
                charter_rules: vec![
                    "修改 Cargo.toml / Rust 源码前核对 Cargo.lock 差分仅影响目标包".to_string(),
                    "生产路径严禁静默吞掉存储或同步错误".to_string(),
                ],
                preflight_checklist: vec![
                    "检查新增 serde 字段均带 #[serde(default)] 保持滚动升级兼容".to_string(),
                    "异步任务持锁期间严禁跨越 await 执行外部命令".to_string(),
                ],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![
                    GovernanceGuardRule {
                        rule_id: "rust-fmt".to_string(),
                        name: "Rust 代码格式检查".to_string(),
                        file_globs: vec!["**/*.rs".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        command: "cargo fmt --all -- --check".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 120,
                        platforms: vec![],
                    },
                    GovernanceGuardRule {
                        rule_id: "rust-clippy".to_string(),
                        name: "Rust Clippy 严格零告警检查".to_string(),
                        file_globs: vec!["**/*.rs".to_string(), "**/Cargo.toml".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        command: "cargo clippy --workspace --all-targets --locked -- -D warnings".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 300,
                        platforms: vec![],
                    },
                    GovernanceGuardRule {
                        rule_id: "rust-lib-unit".to_string(),
                        name: "Rust 核心库单元测试".to_string(),
                        file_globs: vec!["**/*.rs".to_string(), "**/Cargo.toml".to_string()],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        command: "cargo test --workspace --lib --locked".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 240,
                        platforms: vec![],
                    },
                ],
                playbook_markdown: [
                    "### Rust 工作区质量守卫",
                    "",
                    "- `rust-fmt` 与 `rust-clippy` 为 REQUIRED 硬门禁；`rust-lib-unit` 默认为 ADVISORY，可根据发布窗口需要切换为 REQUIRED。",
                ]
                .join("\n"),
            },
        },
    ]
}

impl TaskFlowRepo {
    pub(crate) async fn seed_builtin_governance_profiles(&self) -> TaskFlowResult<()> {
        let seeds = builtin_governance_seeds();
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        for seed in seeds {
            validate_governance_slug(seed.slug).map_err(TaskFlowError::Internal)?;
            validate_governance_profile_spec(&seed.spec).map_err(TaskFlowError::Internal)?;

            let exists: Option<(i64,)> = sqlx::query_as(
                "SELECT 1 FROM governance_profiles WHERE profile_id = ? OR slug = ? LIMIT 1",
            )
            .bind(seed.profile_id)
            .bind(seed.slug)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if exists.is_some() {
                continue;
            }

            let tags_json = serde_json::to_string(&seed.tags)
                .map_err(|e| TaskFlowError::Internal(format!("serialize tags: {e}")))?;
            let spec_json = serde_json::to_string(&seed.spec)
                .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;

            sqlx::query(
                r#"
                INSERT INTO governance_profiles (
                    profile_id, slug, name, category, owner_group, tags_json,
                    description, is_builtin, enabled, revision, spec_json, created_at, updated_at
                ) VALUES (?, ?, ?, ?, 'default', ?, ?, 1, 1, 1, ?, ?, ?)
                "#,
            )
            .bind(seed.profile_id)
            .bind(seed.slug)
            .bind(seed.name)
            .bind(seed.category.as_str())
            .bind(&tags_json)
            .bind(seed.description)
            .bind(&spec_json)
            .bind(&now)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;

            sqlx::query(
                r#"
                INSERT OR IGNORE INTO governance_profile_revisions (
                    profile_id, revision, spec_json, change_note, source_ws_id, created_at
                ) VALUES (?, 1, ?, 'Built-in initial seed', NULL, ?)
                "#,
            )
            .bind(seed.profile_id)
            .bind(&spec_json)
            .bind(&now)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        }
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn list_governance_profiles(
        &self,
        category: Option<&str>,
        enabled: Option<bool>,
        q: Option<&str>,
    ) -> TaskFlowResult<Vec<GovernanceProfile>> {
        let mut conn = self.begin_read().await?;
        let rows: Vec<GovernanceProfileRow> = sqlx::query_as(
            r#"
            SELECT p.profile_id, p.slug, p.name, p.category, p.owner_group, p.tags_json,
                   p.description, p.is_builtin, p.enabled, p.revision, p.spec_json,
                   COALESCE(COUNT(b.binding_id), 0) AS bound_workspace_count,
                   p.created_at, p.updated_at
            FROM governance_profiles p
            LEFT JOIN workspace_governance_bindings b ON b.profile_id = p.profile_id
            GROUP BY p.profile_id
            ORDER BY p.is_builtin DESC, p.category ASC, p.slug ASC
            "#,
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let cat_filter = category
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|raw| {
                GovernanceProfileCategory::parse(raw).ok_or_else(|| {
                    TaskFlowError::InvalidRequest(format!(
                        "invalid governance category filter '{}'",
                        raw
                    ))
                })
            })
            .transpose()?;
        let q_filter = q
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_ascii_lowercase);

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let model = row.into_model()?;
            if let Some(cat) = cat_filter
                && model.category != cat
            {
                continue;
            }
            if let Some(en) = enabled
                && model.enabled != en
            {
                continue;
            }
            if let Some(ref needle) = q_filter {
                let hay = format!(
                    "{} {} {} {}",
                    model.slug.to_ascii_lowercase(),
                    model.name.to_ascii_lowercase(),
                    model.description.to_ascii_lowercase(),
                    model.tags.join(" ").to_ascii_lowercase()
                );
                if !hay.contains(needle) {
                    continue;
                }
            }
            out.push(model);
        }
        Ok(out)
    }

    async fn fetch_profile_by_id_tx(
        tx: &mut Transaction<'_, Sqlite>,
        profile_id: &str,
    ) -> TaskFlowResult<Option<GovernanceProfile>> {
        let row: Option<GovernanceProfileRow> = sqlx::query_as(
            r#"
            SELECT p.profile_id, p.slug, p.name, p.category, p.owner_group, p.tags_json,
                   p.description, p.is_builtin, p.enabled, p.revision, p.spec_json,
                   COALESCE(COUNT(b.binding_id), 0) AS bound_workspace_count,
                   p.created_at, p.updated_at
            FROM governance_profiles p
            LEFT JOIN workspace_governance_bindings b ON b.profile_id = p.profile_id
            WHERE p.profile_id = ?
            GROUP BY p.profile_id
            "#,
        )
        .bind(profile_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        row.map(GovernanceProfileRow::into_model).transpose()
    }

    async fn fetch_bound_workspaces_tx(
        tx: &mut Transaction<'_, Sqlite>,
        profile_id: &str,
    ) -> TaskFlowResult<Vec<GovernanceBoundWorkspaceSummary>> {
        let rows: Vec<BoundWorkspaceRow> = sqlx::query_as(
            r#"
            SELECT w.workspace_id, w.name AS workspace_name, w.status AS workspace_status,
                   b.version_mode, b.pinned_revision, b.enabled AS binding_enabled,
                   w.governance_policy_revision, w.assigned_node_id,
                   p.revision AS latest_revision
            FROM workspace_governance_bindings b
            JOIN workspaces w ON w.workspace_id = b.workspace_id
            JOIN governance_profiles p ON p.profile_id = b.profile_id
            WHERE b.profile_id = ?
            ORDER BY w.updated_at DESC, w.workspace_id ASC
            "#,
        )
        .bind(profile_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let mode = GovernanceVersionMode::parse(&row.version_mode)
                .unwrap_or(GovernanceVersionMode::FollowLatest);
            let effective_revision = match mode {
                GovernanceVersionMode::FollowLatest => row.latest_revision,
                GovernanceVersionMode::PinnedRevision => {
                    row.pinned_revision.unwrap_or(row.latest_revision)
                }
            };
            out.push(GovernanceBoundWorkspaceSummary {
                workspace_id: row.workspace_id,
                workspace_name: row.workspace_name,
                workspace_status: row.workspace_status,
                version_mode: mode,
                pinned_revision: row.pinned_revision,
                effective_revision,
                binding_enabled: row.binding_enabled != 0,
                governance_policy_revision: row.governance_policy_revision,
                assigned_node_id: row.assigned_node_id,
            });
        }
        Ok(out)
    }

    pub async fn get_governance_profile_detail(
        &self,
        profile_id: &str,
    ) -> TaskFlowResult<Option<GovernanceProfileDetailResponse>> {
        let mut conn = self.begin_read().await?;
        let Some(profile) = Self::fetch_profile_by_id_tx(&mut conn, profile_id).await? else {
            return Ok(None);
        };
        let rev_rows: Vec<GovernanceRevisionRow> = sqlx::query_as(
            r#"
            SELECT profile_id, revision, spec_json, change_note, source_ws_id, created_at
            FROM governance_profile_revisions
            WHERE profile_id = ?
            ORDER BY revision DESC
            LIMIT 50
            "#,
        )
        .bind(profile_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut revisions = Vec::with_capacity(rev_rows.len());
        for rr in rev_rows {
            revisions.push(rr.into_model()?);
        }
        let bound_workspaces = Self::fetch_bound_workspaces_tx(&mut conn, profile_id).await?;
        Ok(Some(GovernanceProfileDetailResponse {
            profile,
            revisions,
            bound_workspaces,
        }))
    }

    pub async fn create_governance_profile(
        &self,
        req: CreateGovernanceProfileRequest,
    ) -> TaskFlowResult<GovernanceProfile> {
        let slug = req.slug.trim().to_string();
        validate_governance_slug(&slug).map_err(TaskFlowError::InvalidRequest)?;
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 80 {
            return Err(TaskFlowError::InvalidRequest(
                "governance profile name must be 1..=80 characters".to_string(),
            ));
        }
        validate_governance_profile_spec(&req.spec).map_err(TaskFlowError::InvalidRequest)?;

        let profile_id = format!("gov-{slug}");
        let owner_group = if req.owner_group.trim().is_empty() {
            "default".to_string()
        } else {
            req.owner_group.trim().to_string()
        };
        let tags: Vec<String> = req
            .tags
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
        let tags_json = serde_json::to_string(&tags)
            .map_err(|e| TaskFlowError::Internal(format!("serialize tags: {e}")))?;
        let spec_json = serde_json::to_string(&req.spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let existing: Option<(String,)> = sqlx::query_as(
            "SELECT profile_id FROM governance_profiles WHERE profile_id = ? OR slug = ? LIMIT 1",
        )
        .bind(&profile_id)
        .bind(&slug)
        .fetch_optional(&mut *tx)
        .await
        .map_err(db_err)?;
        if existing.is_some() {
            return Err(TaskFlowError::Conflict(format!(
                "governance profile slug '{}' already exists",
                slug
            )));
        }

        sqlx::query(
            r#"
            INSERT INTO governance_profiles (
                profile_id, slug, name, category, owner_group, tags_json,
                description, is_builtin, enabled, revision, spec_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 1, ?, ?, ?)
            "#,
        )
        .bind(&profile_id)
        .bind(&slug)
        .bind(&name)
        .bind(req.category.as_str())
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(req.description.trim())
        .bind(if req.enabled { 1 } else { 0 })
        .bind(&spec_json)
        .bind(&now)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        sqlx::query(
            r#"
            INSERT INTO governance_profile_revisions (
                profile_id, revision, spec_json, change_note, source_ws_id, created_at
            ) VALUES (?, 1, ?, 'Initial profile creation', NULL, ?)
            "#,
        )
        .bind(&profile_id)
        .bind(&spec_json)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let created = Self::fetch_profile_by_id_tx(&mut tx, &profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("created governance profile missing".into()))?;
        tx.commit().await.map_err(db_err)?;
        Ok(created)
    }

    pub async fn update_governance_profile(
        &self,
        profile_id: &str,
        req: UpdateGovernanceProfileRequest,
    ) -> TaskFlowResult<(GovernanceProfile, Vec<String>, usize)> {
        let name = req.name.trim().to_string();
        if name.is_empty() || name.chars().count() > 80 {
            return Err(TaskFlowError::InvalidRequest(
                "governance profile name must be 1..=80 characters".to_string(),
            ));
        }
        validate_governance_profile_spec(&req.spec).map_err(TaskFlowError::InvalidRequest)?;

        let owner_group = if req.owner_group.trim().is_empty() {
            "default".to_string()
        } else {
            req.owner_group.trim().to_string()
        };
        let tags: Vec<String> = req
            .tags
            .into_iter()
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .collect();
        let tags_json = serde_json::to_string(&tags)
            .map_err(|e| TaskFlowError::Internal(format!("serialize tags: {e}")))?;
        let spec_json = serde_json::to_string(&req.spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        let current = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("governance profile '{}' not found", profile_id))
            })?;
        let next_rev = current.revision + 1;

        sqlx::query(
            r#"
            UPDATE governance_profiles
            SET name = ?, category = ?, owner_group = ?, tags_json = ?,
                description = ?, enabled = ?, revision = ?, spec_json = ?, updated_at = ?
            WHERE profile_id = ?
            "#,
        )
        .bind(&name)
        .bind(req.category.as_str())
        .bind(&owner_group)
        .bind(&tags_json)
        .bind(req.description.trim())
        .bind(if req.enabled { 1 } else { 0 })
        .bind(next_rev)
        .bind(&spec_json)
        .bind(&now)
        .bind(profile_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let note = if req.change_note.trim().is_empty() {
            format!("Updated to rev.{}", next_rev)
        } else {
            req.change_note.trim().to_string()
        };
        sqlx::query(
            r#"
            INSERT INTO governance_profile_revisions (
                profile_id, revision, spec_json, change_note, source_ws_id, created_at
            ) VALUES (?, ?, ?, ?, NULL, ?)
            "#,
        )
        .bind(profile_id)
        .bind(next_rev)
        .bind(&spec_json)
        .bind(&note)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let (follow_ws_ids, pinned_count) =
            Self::bump_follow_latest_workspaces_tx(&mut tx, profile_id, &now).await?;
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("updated governance profile missing".into()))?;
        tx.commit().await.map_err(db_err)?;
        Ok((updated, follow_ws_ids, pinned_count))
    }

    pub async fn toggle_governance_profile(
        &self,
        profile_id: &str,
        req: ToggleGovernanceProfileRequest,
    ) -> TaskFlowResult<(GovernanceProfile, Vec<String>, usize)> {
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let current = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("governance profile '{}' not found", profile_id))
            })?;
        let next_rev = current.revision + 1;
        let spec_json = serde_json::to_string(&current.spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;

        sqlx::query(
            "UPDATE governance_profiles SET enabled = ?, revision = ?, updated_at = ? WHERE profile_id = ?",
        )
        .bind(if req.enabled { 1 } else { 0 })
        .bind(next_rev)
        .bind(&now)
        .bind(profile_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let note = if req.change_note.trim().is_empty() {
            if req.enabled {
                "Enabled governance profile".to_string()
            } else {
                "Disabled governance profile".to_string()
            }
        } else {
            req.change_note.trim().to_string()
        };
        sqlx::query(
            r#"
            INSERT INTO governance_profile_revisions (
                profile_id, revision, spec_json, change_note, source_ws_id, created_at
            ) VALUES (?, ?, ?, ?, NULL, ?)
            "#,
        )
        .bind(profile_id)
        .bind(next_rev)
        .bind(&spec_json)
        .bind(&note)
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let (affected_ws_ids, pinned_count) =
            Self::bump_all_enabled_bound_workspaces_tx(&mut tx, profile_id, &now).await?;
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("toggled governance profile missing".into()))?;
        tx.commit().await.map_err(db_err)?;
        Ok((updated, affected_ws_ids, pinned_count))
    }

    pub async fn delete_governance_profile(
        &self,
        profile_id: &str,
    ) -> TaskFlowResult<DeleteGovernanceProfileOutcome> {
        let mut tx = self.begin_write().await?;
        let Some(_existing) = Self::fetch_profile_by_id_tx(&mut tx, profile_id).await? else {
            return Ok(DeleteGovernanceProfileOutcome::NotFound);
        };
        let bound = Self::fetch_bound_workspaces_tx(&mut tx, profile_id).await?;
        if !bound.is_empty() {
            return Ok(DeleteGovernanceProfileOutcome::InUse(bound));
        }
        sqlx::query("DELETE FROM governance_profiles WHERE profile_id = ?")
            .bind(profile_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(DeleteGovernanceProfileOutcome::Deleted)
    }

    pub async fn promote_governance_lesson(
        &self,
        profile_id: &str,
        req: PromoteGovernanceLessonRequest,
    ) -> TaskFlowResult<PromoteGovernanceLessonOutcome> {
        let mut tx = self.begin_write().await?;
        let profile = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("governance profile '{}' not found", profile_id))
            })?;

        let mut next_spec = profile.spec.clone();
        let mut duplicate = false;

        match req.section {
            PromoteGovernanceLessonSection::CharterRules => {
                let text = req
                    .text_rule
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        TaskFlowError::InvalidRequest(
                            "text_rule is required for charter_rules promotion".to_string(),
                        )
                    })?
                    .to_string();
                let key = text.to_ascii_lowercase();
                if next_spec
                    .charter_rules
                    .iter()
                    .any(|r| r.trim().to_ascii_lowercase() == key)
                {
                    duplicate = true;
                } else {
                    next_spec.charter_rules.push(text);
                }
            }
            PromoteGovernanceLessonSection::PreflightChecklist => {
                let text = req
                    .text_rule
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        TaskFlowError::InvalidRequest(
                            "text_rule is required for preflight_checklist promotion".to_string(),
                        )
                    })?
                    .to_string();
                let key = text.to_ascii_lowercase();
                if next_spec
                    .preflight_checklist
                    .iter()
                    .any(|r| r.trim().to_ascii_lowercase() == key)
                {
                    duplicate = true;
                } else {
                    next_spec.preflight_checklist.push(text);
                }
            }
            PromoteGovernanceLessonSection::GuardRules => {
                let rule = req.guard_rule.clone().ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "guard_rule is required for guard_rules promotion".to_string(),
                    )
                })?;
                if let Some(pos) = next_spec
                    .guard_rules
                    .iter()
                    .position(|r| r.rule_id.eq_ignore_ascii_case(rule.rule_id.trim()))
                {
                    if next_spec.guard_rules[pos] == rule {
                        duplicate = true;
                    } else {
                        next_spec.guard_rules[pos] = rule;
                    }
                } else {
                    next_spec.guard_rules.push(rule);
                }
            }
        }

        validate_governance_profile_spec(&next_spec).map_err(TaskFlowError::InvalidRequest)?;

        let bound = Self::fetch_bound_workspaces_tx(&mut tx, profile_id).await?;
        let affected_workspaces: Vec<GovernanceAffectedWorkspacePreview> = bound
            .iter()
            .filter(|b| b.binding_enabled)
            .map(|b| GovernanceAffectedWorkspacePreview {
                workspace_id: b.workspace_id.clone(),
                workspace_name: b.workspace_name.clone(),
                version_mode: b.version_mode,
                will_auto_sync: b.version_mode == GovernanceVersionMode::FollowLatest,
            })
            .collect();

        let next_revision = if duplicate {
            profile.revision
        } else {
            profile.revision + 1
        };

        if req.dry_run {
            return Ok(PromoteGovernanceLessonOutcome::Preview(
                PromoteGovernanceLessonResponse {
                    dry_run: true,
                    duplicate,
                    next_revision,
                    preview_spec: next_spec,
                    affected_workspaces,
                    profile: Some(profile),
                    synced_workspaces: vec![],
                },
            ));
        }

        if duplicate {
            return Ok(PromoteGovernanceLessonOutcome::Applied(
                PromoteGovernanceLessonResponse {
                    dry_run: false,
                    duplicate: true,
                    next_revision: profile.revision,
                    preview_spec: next_spec,
                    affected_workspaces,
                    profile: Some(profile),
                    synced_workspaces: vec![],
                },
                vec![],
            ));
        }

        let spec_json = serde_json::to_string(&next_spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;
        let now = now_utc_str();

        sqlx::query(
            "UPDATE governance_profiles SET revision = ?, spec_json = ?, updated_at = ? WHERE profile_id = ?",
        )
        .bind(next_revision)
        .bind(&spec_json)
        .bind(&now)
        .bind(profile_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let mut note = req.change_note.trim().to_string();
        if note.is_empty() {
            note = match req.source_task_id.as_deref() {
                Some(tid) if !tid.trim().is_empty() => format!(
                    "Promoted lesson from {} ({})",
                    req.source_workspace_id.trim(),
                    tid.trim()
                ),
                _ => format!("Promoted lesson from {}", req.source_workspace_id.trim()),
            };
        }
        sqlx::query(
            r#"
            INSERT INTO governance_profile_revisions (
                profile_id, revision, spec_json, change_note, source_ws_id, created_at
            ) VALUES (?, ?, ?, ?, ?, ?)
            "#,
        )
        .bind(profile_id)
        .bind(next_revision)
        .bind(&spec_json)
        .bind(&note)
        .bind(req.source_workspace_id.trim())
        .bind(&now)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;

        let (follow_ws_ids, _) =
            Self::bump_follow_latest_workspaces_tx(&mut tx, profile_id, &now).await?;
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("promoted governance profile missing".into()))?;
        tx.commit().await.map_err(db_err)?;

        Ok(PromoteGovernanceLessonOutcome::Applied(
            PromoteGovernanceLessonResponse {
                dry_run: false,
                duplicate: false,
                next_revision,
                preview_spec: next_spec,
                affected_workspaces,
                profile: Some(updated),
                synced_workspaces: vec![],
            },
            follow_ws_ids,
        ))
    }

    async fn bump_follow_latest_workspaces_tx(
        tx: &mut Transaction<'_, Sqlite>,
        profile_id: &str,
        now: &str,
    ) -> TaskFlowResult<(Vec<String>, usize)> {
        Self::bump_bound_workspaces_tx(tx, profile_id, now, false).await
    }

    async fn bump_all_enabled_bound_workspaces_tx(
        tx: &mut Transaction<'_, Sqlite>,
        profile_id: &str,
        now: &str,
    ) -> TaskFlowResult<(Vec<String>, usize)> {
        Self::bump_bound_workspaces_tx(tx, profile_id, now, true).await
    }

    async fn bump_bound_workspaces_tx(
        tx: &mut Transaction<'_, Sqlite>,
        profile_id: &str,
        now: &str,
        include_pinned: bool,
    ) -> TaskFlowResult<(Vec<String>, usize)> {
        let rows: Vec<(String, String)> = sqlx::query_as(
            r#"
            SELECT workspace_id, version_mode
            FROM workspace_governance_bindings
            WHERE profile_id = ? AND enabled = 1
            "#,
        )
        .bind(profile_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let mut affected_ids = Vec::new();
        let mut pinned_count = 0usize;
        for (ws_id, mode_raw) in rows {
            let is_pinned = mode_raw.eq_ignore_ascii_case("PINNED_REVISION");
            if is_pinned {
                pinned_count += 1;
            }
            if include_pinned || !is_pinned {
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET governance_policy_revision = governance_policy_revision + 1,
                        last_harvest_audit_json = NULL,
                        last_harvest_audited_at = NULL,
                        updated_at = ?
                    WHERE workspace_id = ?
                    "#,
                )
                .bind(now)
                .bind(&ws_id)
                .execute(&mut **tx)
                .await
                .map_err(db_err)?;
                affected_ids.push(ws_id);
            }
        }
        Ok((affected_ids, pinned_count))
    }

    pub(crate) async fn put_workspace_governance_bindings_in_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        inputs: &[WorkspaceGovernanceBindingInput],
        now: &str,
    ) -> TaskFlowResult<()> {
        let mut seen_profiles = HashSet::new();
        for inp in inputs {
            let pid = inp.profile_id.trim();
            if pid.is_empty() {
                return Err(TaskFlowError::InvalidRequest(
                    "governance binding profile_id cannot be empty".to_string(),
                ));
            }
            if !seen_profiles.insert(pid.to_string()) {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "duplicate governance binding for profile '{}'",
                    pid
                )));
            }
            validate_extra_charter_rules(&inp.extra_charter_rules)
                .map_err(TaskFlowError::InvalidRequest)?;
        }

        sqlx::query("DELETE FROM workspace_governance_bindings WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;

        for (idx, inp) in inputs.iter().enumerate() {
            let pid = inp.profile_id.trim();
            let profile = Self::fetch_profile_by_id_tx(tx, pid)
                .await?
                .ok_or_else(|| {
                    TaskFlowError::InvalidRequest(format!(
                        "referenced governance profile '{}' does not exist",
                        pid
                    ))
                })?;

            let pinned_rev = match inp.version_mode {
                GovernanceVersionMode::FollowLatest => None,
                GovernanceVersionMode::PinnedRevision => {
                    let rev = inp.pinned_revision.unwrap_or(profile.revision);
                    let exists: Option<(i64,)> = sqlx::query_as(
                        "SELECT 1 FROM governance_profile_revisions WHERE profile_id = ? AND revision = ? LIMIT 1",
                    )
                    .bind(pid)
                    .bind(rev)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    if exists.is_none() {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "governance profile '{}' revision {} not found",
                            pid, rev
                        )));
                    }
                    Some(rev)
                }
            };

            let valid_rule_ids: HashSet<String> = profile
                .spec
                .guard_rules
                .iter()
                .map(|r| r.rule_id.trim().to_ascii_lowercase())
                .collect();
            let mut clean_disabled = Vec::new();
            let mut disabled_seen = HashSet::new();
            for raw_rid in &inp.disabled_guard_rule_ids {
                let clean = raw_rid.trim().to_string();
                if clean.is_empty() {
                    continue;
                }
                let lower = clean.to_ascii_lowercase();
                if !valid_rule_ids.contains(&lower)
                    && inp.version_mode == GovernanceVersionMode::FollowLatest
                {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "disabled_guard_rule_id '{}' does not exist in profile '{}'",
                        clean, pid
                    )));
                }
                if disabled_seen.insert(lower) {
                    clean_disabled.push(clean);
                }
            }
            let clean_extras: Vec<String> = inp
                .extra_charter_rules
                .iter()
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .collect();

            let disabled_json = serde_json::to_string(&clean_disabled)
                .map_err(|e| TaskFlowError::Internal(format!("serialize disabled rules: {e}")))?;
            let extras_json = serde_json::to_string(&clean_extras)
                .map_err(|e| TaskFlowError::Internal(format!("serialize extra charter: {e}")))?;
            let binding_id = format!(
                "GBND-{}",
                Uuid::new_v4().simple().to_string()[..10].to_uppercase()
            );
            let sort_order = if inp.sort_order == 0 {
                (idx as i32) + 1
            } else {
                inp.sort_order
            };

            sqlx::query(
                r#"
                INSERT INTO workspace_governance_bindings (
                    binding_id, workspace_id, profile_id, version_mode, pinned_revision,
                    enabled, disabled_guard_rule_ids_json, extra_charter_rules_json,
                    sort_order, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(&binding_id)
            .bind(workspace_id)
            .bind(pid)
            .bind(inp.version_mode.as_str())
            .bind(pinned_rev)
            .bind(if inp.enabled { 1 } else { 0 })
            .bind(&disabled_json)
            .bind(&extras_json)
            .bind(sort_order)
            .bind(now)
            .bind(now)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        }

        sqlx::query(
            r#"
            UPDATE workspaces
            SET governance_policy_revision = governance_policy_revision + 1,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL,
                updated_at = ?
            WHERE workspace_id = ?
            "#,
        )
        .bind(now)
        .bind(workspace_id)
        .execute(&mut **tx)
        .await
        .map_err(db_err)?;

        Ok(())
    }

    pub async fn put_workspace_governance_bindings(
        &self,
        workspace_id: &str,
        inputs: &[WorkspaceGovernanceBindingInput],
    ) -> TaskFlowResult<WorkspaceGovernanceResponse> {
        let mut tx = self.begin_write().await?;
        let _ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        let now = now_utc_str();
        self.put_workspace_governance_bindings_in_tx(&mut tx, workspace_id, inputs, &now)
            .await?;
        tx.commit().await.map_err(db_err)?;
        self.get_workspace_governance(workspace_id).await
    }

    async fn load_workspace_governance_rows_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<(i64, Vec<WorkspaceBindingJoinRow>)> {
        let ws_rev: Option<(i64,)> = sqlx::query_as(
            "SELECT governance_policy_revision FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((policy_rev,)) = ws_rev else {
            return Err(TaskFlowError::NotFound(format!(
                "workspace {} not found",
                workspace_id
            )));
        };

        let rows: Vec<WorkspaceBindingJoinRow> = sqlx::query_as(
            r#"
            SELECT b.binding_id, b.workspace_id, b.profile_id, b.version_mode,
                   b.pinned_revision, b.enabled AS binding_enabled,
                   b.disabled_guard_rule_ids_json, b.extra_charter_rules_json,
                   b.sort_order, b.created_at, b.updated_at,
                   p.slug AS profile_slug, p.name AS profile_name,
                   p.category AS profile_category, p.owner_group AS profile_owner_group,
                   p.tags_json AS profile_tags_json, p.description AS profile_description,
                   p.is_builtin AS profile_is_builtin, p.enabled AS profile_enabled,
                   p.revision AS profile_latest_revision, p.spec_json AS profile_spec_json,
                   p.created_at AS profile_created_at, p.updated_at AS profile_updated_at,
                   r.spec_json AS resolved_revision_spec_json
            FROM workspace_governance_bindings b
            JOIN governance_profiles p ON p.profile_id = b.profile_id
            LEFT JOIN governance_profile_revisions r
              ON r.profile_id = b.profile_id
             AND b.version_mode = 'PINNED_REVISION'
             AND r.revision = b.pinned_revision
            WHERE b.workspace_id = ?
            ORDER BY b.sort_order ASC, b.created_at ASC, p.slug ASC
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        Ok((policy_rev, rows))
    }

    pub async fn compile_effective_governance_policy(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<EffectiveGovernancePolicy>> {
        let mut conn = self.begin_read().await?;
        let (policy_rev, rows) =
            Self::load_workspace_governance_rows_tx(&mut conn, workspace_id).await?;
        compile_from_join_rows(workspace_id, policy_rev, rows)
    }

    pub async fn get_workspace_governance(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<WorkspaceGovernanceResponse> {
        let mut conn = self.begin_read().await?;
        let (policy_rev, rows) =
            Self::load_workspace_governance_rows_tx(&mut conn, workspace_id).await?;
        let mut binding_views = Vec::with_capacity(rows.len());
        let mut resolved_inputs = Vec::with_capacity(rows.len());

        for row in rows {
            let category = GovernanceProfileCategory::parse(&row.profile_category)
                .unwrap_or(GovernanceProfileCategory::Custom);
            let mode = GovernanceVersionMode::parse(&row.version_mode)
                .unwrap_or(GovernanceVersionMode::FollowLatest);
            let latest_spec: GovernanceProfileSpec =
                serde_json::from_str(&row.profile_spec_json).unwrap_or_default();
            let resolved_spec: GovernanceProfileSpec =
                match (mode, &row.resolved_revision_spec_json) {
                    (GovernanceVersionMode::PinnedRevision, Some(rev_json)) => {
                        serde_json::from_str(rev_json).unwrap_or_else(|_| latest_spec.clone())
                    }
                    _ => latest_spec.clone(),
                };
            let effective_revision = match mode {
                GovernanceVersionMode::FollowLatest => row.profile_latest_revision,
                GovernanceVersionMode::PinnedRevision => {
                    row.pinned_revision.unwrap_or(row.profile_latest_revision)
                }
            };
            let update_available = mode == GovernanceVersionMode::PinnedRevision
                && effective_revision < row.profile_latest_revision;
            let disabled_guard_rule_ids: Vec<String> =
                serde_json::from_str(&row.disabled_guard_rule_ids_json).unwrap_or_default();
            let extra_charter_rules: Vec<String> =
                serde_json::from_str(&row.extra_charter_rules_json).unwrap_or_default();
            let available_guard_rules = resolved_spec
                .guard_rules
                .iter()
                .map(|r| GovernanceGuardRuleSummary {
                    rule_id: r.rule_id.clone(),
                    name: r.name.clone(),
                    enforcement: r.enforcement,
                    auto_run: r.auto_run,
                    file_globs: r.file_globs.clone(),
                    cwd_scope: r.cwd_scope,
                })
                .collect();

            binding_views.push(WorkspaceGovernanceBindingView {
                binding_id: row.binding_id,
                workspace_id: row.workspace_id,
                profile_id: row.profile_id.clone(),
                profile_slug: row.profile_slug.clone(),
                profile_name: row.profile_name.clone(),
                profile_category: category,
                profile_enabled: row.profile_enabled != 0,
                version_mode: mode,
                pinned_revision: row.pinned_revision,
                latest_revision: row.profile_latest_revision,
                effective_revision,
                update_available,
                enabled: row.binding_enabled != 0,
                disabled_guard_rule_ids: disabled_guard_rule_ids.clone(),
                extra_charter_rules: extra_charter_rules.clone(),
                available_guard_rules,
                sort_order: row.sort_order,
                created_at: row.created_at,
                updated_at: row.updated_at,
            });

            if row.binding_enabled != 0 && row.profile_enabled != 0 {
                let tags: Vec<String> =
                    serde_json::from_str(&row.profile_tags_json).unwrap_or_default();
                resolved_inputs.push(ResolvedGovernanceBinding {
                    profile: GovernanceProfile {
                        profile_id: row.profile_id,
                        slug: row.profile_slug,
                        name: row.profile_name,
                        category,
                        owner_group: row.profile_owner_group,
                        tags,
                        description: row.profile_description,
                        is_builtin: row.profile_is_builtin != 0,
                        enabled: true,
                        revision: row.profile_latest_revision,
                        spec: latest_spec,
                        bound_workspace_count: 1,
                        created_at: row.profile_created_at,
                        updated_at: row.profile_updated_at,
                    },
                    resolved_revision: effective_revision,
                    resolved_spec,
                    version_mode: mode,
                    pinned_revision: row.pinned_revision,
                    sort_order: row.sort_order,
                    disabled_guard_rule_ids,
                    extra_charter_rules,
                });
            }
        }

        let effective_policy =
            compile_effective_governance_policy_pure(workspace_id, policy_rev, &resolved_inputs);
        drop(conn);
        let latest_guard_runs = self.list_latest_workspace_guard_runs(workspace_id).await?;

        Ok(WorkspaceGovernanceResponse {
            workspace_id: workspace_id.to_string(),
            governance_policy_revision: policy_rev,
            bindings: binding_views,
            effective_policy,
            latest_guard_runs,
        })
    }

    pub async fn preview_effective_governance_policy(
        &self,
        req: PreviewEffectiveGovernanceRequest,
    ) -> TaskFlowResult<PreviewEffectiveGovernanceResponse> {
        let mut conn = self.begin_read().await?;
        let profiles: Vec<GovernanceProfileRow> = sqlx::query_as(
            r#"
            SELECT p.profile_id, p.slug, p.name, p.category, p.owner_group, p.tags_json,
                   p.description, p.is_builtin, p.enabled, p.revision, p.spec_json,
                   0 AS bound_workspace_count, p.created_at, p.updated_at
            FROM governance_profiles p
            "#,
        )
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        let mut profile_map: HashMap<String, GovernanceProfile> = HashMap::new();
        for row in profiles {
            if let Ok(model) = row.into_model() {
                profile_map.insert(model.profile_id.clone(), model);
            }
        }

        let mut resolved_inputs = Vec::new();
        for (idx, inp) in req.bindings.iter().enumerate() {
            if !inp.enabled {
                continue;
            }
            validate_extra_charter_rules(&inp.extra_charter_rules)
                .map_err(TaskFlowError::InvalidRequest)?;
            let Some(profile) = profile_map.get(inp.profile_id.trim()) else {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "governance profile '{}' not found",
                    inp.profile_id
                )));
            };
            if !profile.enabled {
                continue;
            }
            let (resolved_rev, resolved_spec) = match inp.version_mode {
                GovernanceVersionMode::PinnedRevision => {
                    let rev = inp.pinned_revision.unwrap_or(profile.revision);
                    let rev_spec_row: Option<(String,)> = sqlx::query_as(
                        "SELECT spec_json FROM governance_profile_revisions WHERE profile_id = ? AND revision = ? LIMIT 1",
                    )
                    .bind(&profile.profile_id)
                    .bind(rev)
                    .fetch_optional(&mut *conn)
                    .await
                    .map_err(db_err)?;
                    let spec = rev_spec_row
                        .and_then(|(s,)| serde_json::from_str(&s).ok())
                        .unwrap_or_else(|| profile.spec.clone());
                    (rev, spec)
                }
                GovernanceVersionMode::FollowLatest => (profile.revision, profile.spec.clone()),
            };
            resolved_inputs.push(ResolvedGovernanceBinding {
                profile: profile.clone(),
                resolved_revision: resolved_rev,
                resolved_spec,
                version_mode: inp.version_mode,
                pinned_revision: inp.pinned_revision,
                sort_order: if inp.sort_order == 0 {
                    (idx as i32) + 1
                } else {
                    inp.sort_order
                },
                disabled_guard_rule_ids: inp.disabled_guard_rule_ids.clone(),
                extra_charter_rules: inp.extra_charter_rules.clone(),
            });
        }

        let ws_id = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("WS-PREVIEW");
        let policy_rev = if let Some(existing_ws_id) = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            sqlx::query_as::<_, (i64,)>(
                "SELECT governance_policy_revision FROM workspaces WHERE workspace_id = ?",
            )
            .bind(existing_ws_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            .map(|(r,)| r.max(1))
            .unwrap_or(1)
        } else {
            1
        };

        let effective_policy =
            compile_effective_governance_policy_pure(ws_id, policy_rev, &resolved_inputs);
        let t0_char_count = effective_policy
            .as_ref()
            .map(|p| p.t0_compiled_anchor.chars().count())
            .unwrap_or(0);
        let total_anchor_budget = if effective_policy.is_some() {
            GOVERNANCE_EXPANDED_ANCHOR_BUDGET
        } else {
            GOVERNANCE_DEFAULT_ANCHOR_BUDGET
        };

        Ok(PreviewEffectiveGovernanceResponse {
            effective_policy,
            t0_char_count,
            t0_budget_max: GOVERNANCE_T0_ANCHOR_MAX_CHARS,
            total_anchor_budget,
        })
    }

    pub async fn list_latest_workspace_guard_runs(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<GuardRunEvidence>> {
        let mut conn = self.begin_read().await?;
        let rows: Vec<(String,)> = sqlx::query_as(
            r#"
            SELECT guard_runs_json
            FROM task_items
            WHERE workspace_id = ?
              AND guard_runs_json IS NOT NULL
              AND TRIM(guard_runs_json) NOT IN ('', '[]', 'null')
            ORDER BY COALESCE(completed_at, updated_at) DESC, rowid DESC
            LIMIT 1
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut *conn)
        .await
        .map_err(db_err)?;

        for (raw,) in rows {
            if let Ok(runs) = serde_json::from_str::<Vec<GuardRunEvidence>>(&raw)
                && !runs.is_empty()
            {
                return Ok(runs);
            }
        }
        Ok(vec![])
    }
}

fn compile_from_join_rows(
    workspace_id: &str,
    policy_rev: i64,
    rows: Vec<WorkspaceBindingJoinRow>,
) -> TaskFlowResult<Option<EffectiveGovernancePolicy>> {
    let mut resolved_inputs = Vec::new();
    for row in rows {
        if row.binding_enabled == 0 || row.profile_enabled == 0 {
            continue;
        }
        let category = GovernanceProfileCategory::parse(&row.profile_category)
            .unwrap_or(GovernanceProfileCategory::Custom);
        let mode = GovernanceVersionMode::parse(&row.version_mode)
            .unwrap_or(GovernanceVersionMode::FollowLatest);
        let latest_spec: GovernanceProfileSpec =
            serde_json::from_str(&row.profile_spec_json).unwrap_or_default();
        let resolved_spec: GovernanceProfileSpec = match (mode, &row.resolved_revision_spec_json) {
            (GovernanceVersionMode::PinnedRevision, Some(rev_json)) => {
                serde_json::from_str(rev_json).unwrap_or_else(|_| latest_spec.clone())
            }
            _ => latest_spec.clone(),
        };
        let effective_revision = match mode {
            GovernanceVersionMode::FollowLatest => row.profile_latest_revision,
            GovernanceVersionMode::PinnedRevision => {
                row.pinned_revision.unwrap_or(row.profile_latest_revision)
            }
        };
        let tags: Vec<String> = serde_json::from_str(&row.profile_tags_json).unwrap_or_default();
        let disabled_guard_rule_ids: Vec<String> =
            serde_json::from_str(&row.disabled_guard_rule_ids_json).unwrap_or_default();
        let extra_charter_rules: Vec<String> =
            serde_json::from_str(&row.extra_charter_rules_json).unwrap_or_default();

        resolved_inputs.push(ResolvedGovernanceBinding {
            profile: GovernanceProfile {
                profile_id: row.profile_id,
                slug: row.profile_slug,
                name: row.profile_name,
                category,
                owner_group: row.profile_owner_group,
                tags,
                description: row.profile_description,
                is_builtin: row.profile_is_builtin != 0,
                enabled: true,
                revision: row.profile_latest_revision,
                spec: latest_spec,
                bound_workspace_count: 1,
                created_at: row.profile_created_at,
                updated_at: row.profile_updated_at,
            },
            resolved_revision: effective_revision,
            resolved_spec,
            version_mode: mode,
            pinned_revision: row.pinned_revision,
            sort_order: row.sort_order,
            disabled_guard_rule_ids,
            extra_charter_rules,
        });
    }

    Ok(compile_effective_governance_policy_pure(
        workspace_id,
        policy_rev,
        &resolved_inputs,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use taskflow_proto::{
        GitRepoSource, InteractionTimeoutPolicy, TaskPriority, WorkspaceRetentionPolicy,
    };

    fn dummy_ws_req(
        id: &str,
        bindings: Vec<WorkspaceGovernanceBindingInput>,
    ) -> taskflow_proto::CreateWorkspaceRequest {
        taskflow_proto::CreateWorkspaceRequest {
            workspace_id: Some(id.to_string()),
            name: format!("Workspace {id}"),
            owner_group: "default".to_string(),
            common_goal: "test governance".to_string(),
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
            governance_bindings: bindings,
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
        }
    }

    #[tokio::test]
    async fn builtin_seed_preserves_edits_and_supports_pinned_vs_follow_latest() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let profiles = repo
            .list_governance_profiles(None, None, None)
            .await
            .unwrap();
        assert_eq!(profiles.len(), 3);
        assert!(
            profiles
                .iter()
                .any(|p| p.profile_id == "gov-core-engineering")
        );
        assert!(profiles.iter().any(|p| p.profile_id == "gov-frontend-web"));
        assert!(
            profiles
                .iter()
                .any(|p| p.profile_id == "gov-rust-workspace")
        );

        // Edit built-in profile -> rev 2, then re-seed idempotently -> keeps rev 2.
        let mut core = profiles
            .into_iter()
            .find(|p| p.profile_id == "gov-core-engineering")
            .unwrap();
        core.spec.charter_rules.push("新增底座规则".to_string());
        let (updated_core, _, _) = repo
            .update_governance_profile(
                "gov-core-engineering",
                UpdateGovernanceProfileRequest {
                    name: core.name.clone(),
                    category: core.category,
                    owner_group: core.owner_group.clone(),
                    tags: core.tags.clone(),
                    description: core.description.clone(),
                    enabled: true,
                    spec: core.spec.clone(),
                    change_note: "bump to rev 2".to_string(),
                    auto_sync: true,
                },
            )
            .await
            .unwrap();
        assert_eq!(updated_core.revision, 2);

        repo.seed_builtin_governance_profiles().await.unwrap();
        let detail = repo
            .get_governance_profile_detail("gov-core-engineering")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.profile.revision, 2);
        assert_eq!(detail.revisions.len(), 2);

        // Create two workspaces: one FOLLOW_LATEST, one PINNED_REVISION at rev 1.
        let (ws_follow, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-GOV-FOLLOW",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-core-engineering".to_string(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        let (ws_pinned, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-GOV-PINNED",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-core-engineering".to_string(),
                        version_mode: GovernanceVersionMode::PinnedRevision,
                        pinned_revision: Some(1),
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        assert_eq!(ws_follow.governance_policy_revision, 1);
        assert_eq!(ws_pinned.governance_policy_revision, 1);

        // Bound delete must return InUse (409).
        let del = repo
            .delete_governance_profile("gov-core-engineering")
            .await
            .unwrap();
        assert!(matches!(del, DeleteGovernanceProfileOutcome::InUse(ref v) if v.len() == 2));

        // Promote lesson dry_run + commit.
        let dry = repo
            .promote_governance_lesson(
                "gov-core-engineering",
                PromoteGovernanceLessonRequest {
                    source_workspace_id: "WS-GOV-FOLLOW".to_string(),
                    source_task_id: Some("TSK-1".to_string()),
                    section: PromoteGovernanceLessonSection::CharterRules,
                    text_rule: Some("晋升经验规则".to_string()),
                    guard_rule: None,
                    change_note: "lesson test".to_string(),
                    dry_run: true,
                    auto_sync: true,
                },
            )
            .await
            .unwrap();
        let PromoteGovernanceLessonOutcome::Preview(prev) = dry else {
            panic!("expected dry_run preview");
        };
        assert!(!prev.duplicate);
        assert_eq!(prev.next_revision, 3);
        assert_eq!(prev.affected_workspaces.len(), 2);

        let applied = repo
            .promote_governance_lesson(
                "gov-core-engineering",
                PromoteGovernanceLessonRequest {
                    source_workspace_id: "WS-GOV-FOLLOW".to_string(),
                    source_task_id: Some("TSK-1".to_string()),
                    section: PromoteGovernanceLessonSection::CharterRules,
                    text_rule: Some("晋升经验规则".to_string()),
                    guard_rule: None,
                    change_note: "lesson test".to_string(),
                    dry_run: false,
                    auto_sync: true,
                },
            )
            .await
            .unwrap();
        let PromoteGovernanceLessonOutcome::Applied(app_resp, follow_ids) = applied else {
            panic!("expected applied");
        };
        assert_eq!(app_resp.next_revision, 3);
        assert_eq!(follow_ids, vec!["WS-GOV-FOLLOW".to_string()]);

        // Verify FOLLOW workspace policy updated while PINNED stays rev 1 with update_available=true.
        let follow_gov = repo
            .get_workspace_governance("WS-GOV-FOLLOW")
            .await
            .unwrap();
        assert_eq!(follow_gov.governance_policy_revision, 2);
        assert!(
            follow_gov
                .effective_policy
                .as_ref()
                .unwrap()
                .charter_rules
                .iter()
                .any(|r| r == "晋升经验规则")
        );

        let pinned_gov = repo
            .get_workspace_governance("WS-GOV-PINNED")
            .await
            .unwrap();
        assert_eq!(pinned_gov.governance_policy_revision, 1);
        assert!(pinned_gov.bindings[0].update_available);
        assert_eq!(pinned_gov.bindings[0].effective_revision, 1);
        assert!(
            !pinned_gov
                .effective_policy
                .as_ref()
                .unwrap()
                .charter_rules
                .iter()
                .any(|r| r == "晋升经验规则")
        );
    }
}
