use crate::repo::{TaskFlowRepo, db_err, now_utc_str, parse_utc};
use serde_json::Value;
use sqlx::{FromRow, Sqlite, Transaction};
use std::collections::{HashMap, HashSet};
use taskflow_proto::{
    ApplyWorkspaceGovernanceActionRequest, AutoRemediateMode, AutoReviewMode,
    CreateGovernanceProfileRequest, EffectiveGovernancePolicy, GOVERNANCE_DEFAULT_ANCHOR_BUDGET,
    GOVERNANCE_EXPANDED_ANCHOR_BUDGET, GOVERNANCE_T0_ANCHOR_MAX_CHARS,
    GovernanceAffectedWorkspacePreview, GovernanceBoundWorkspaceSummary, GovernanceGuardRule,
    GovernanceGuardRuleSummary, GovernanceProfile, GovernanceProfileCategory,
    GovernanceProfileDetailResponse, GovernanceProfileRevision, GovernanceProfileSpec,
    GovernanceReviewPolicy, GovernanceVersionMode, GuardCwdScope, GuardEnforcementMode,
    GuardRunEvidence, PreviewEffectiveGovernanceRequest, PreviewEffectiveGovernanceResponse,
    ProcessDataStoreConfig, PromoteGovernanceLessonRequest, PromoteGovernanceLessonResponse,
    PromoteGovernanceLessonSection, ResolvedGovernanceBinding, TaskFlowError, TaskFlowResult,
    ToggleGovernanceProfileRequest, UpdateGovernanceProfileRequest, Workspace,
    WorkspaceAutoReviewOverride, WorkspaceGovernanceBindingInput, WorkspaceGovernanceBindingView,
    WorkspaceGovernanceResponse, WorkspaceGuardRuleOverride,
    compile_effective_governance_policy_with_workspace_context, normalize_governance_profile_spec,
    normalize_guard_rule, validate_extra_charter_rules, validate_governance_profile_name,
    validate_governance_profile_spec, validate_governance_slug, validate_guard_rule,
    validate_workspace_binding_guards,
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
    auto_attach_rules_json: Option<String>,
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
        let auto_attach_rules = self
            .auto_attach_rules_json
            .as_deref()
            .and_then(|raw| serde_json::from_str::<taskflow_proto::AutoAttachRules>(raw).ok());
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
            auto_attach_rules,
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
    guard_overrides_json: String,
    extra_guard_rules_json: String,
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
    BuiltinProtected,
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
        "const ws='[ '+String.fromCharCode(9,10,13)+']';",
        "const re=new RegExp('<[a-z][^>]*'+ws+'+on[a-z]+'+ws+'*=','i');",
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
                    "未实跑命中非托管 Guard 严禁声称通过；AgentManagedGuards 由轮后 Guard Runner 自动核验，开发期优先定向自测".to_string(),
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
                p0_invariants: Vec::new(),
            },
        },
        BuiltinSeed {
            profile_id: "gov-frontend-web",
            slug: "frontend-web",
            name: "TaskFlow 零构建前端质量守卫",
            category: GovernanceProfileCategory::Stack,
            tags: &["frontend", "zero-build", "taskflow-layout", "csp", "modal", "ui"],
            description: "面向 TaskFlow 风格零构建 frontend/ 原生 Web 布局的 CSP 零内联脚本守卫、语法单测门禁与交互自检（不适用于 Astro/Vite/Umi 等 package.json 工程）。",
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
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["frontend/tests/run.mjs".to_string()],
                        command: "node --check frontend/src/api.js && node --check frontend/src/drafts.js && node --check frontend/src/app.js && node frontend/tests/run.mjs".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 120,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "fe-csp-inline-scan".to_string(),
                        name: "CSP 零内联事件静态扫描".to_string(),
                        file_globs: vec![
                            "frontend/**/*.html".to_string(),
                            "frontend/src/**/*.js".to_string(),
                        ],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["frontend/index.html".to_string()],
                        command: csp_scan_cmd.to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                ],
                playbook_markdown: [
                    "### Web 前端规范",
                    "",
                    "- 所有事件绑定统一通过 `addEventListener` 或容器事件委托完成。",
                    "- 命中 `frontend/**` 文件改动后，平台将自动串行执行 `fe-syntax-and-tests` 与 `fe-csp-inline-scan`。",
                ]
                .join("\n"),
                p0_invariants: Vec::new(),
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
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["Cargo.toml".to_string()],
                        command: "cargo fmt --all -- --check".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 120,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "rust-clippy".to_string(),
                        name: "Rust Clippy 严格零告警检查".to_string(),
                        file_globs: vec!["**/*.rs".to_string(), "**/Cargo.toml".to_string()],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["Cargo.toml".to_string()],
                        command: "cargo clippy --workspace --all-targets --locked -- -D warnings".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 300,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "rust-lib-unit".to_string(),
                        name: "Rust 核心库单元测试".to_string(),
                        file_globs: vec!["**/*.rs".to_string(), "**/Cargo.toml".to_string()],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["Cargo.toml".to_string()],
                        command: "cargo test --workspace --lib --locked -- --test-threads=4".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 240,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    },
                ],
                playbook_markdown: [
                    "### Rust 工作区质量守卫",
                    "",
                    "- `rust-fmt` 与 `rust-clippy` 为 REQUIRED 硬门禁；`rust-lib-unit` 默认为 ADVISORY，可根据发布窗口需要切换为 REQUIRED。",
                ]
                .join("\n"),
                p0_invariants: Vec::new(),
            },
        },
        BuiltinSeed {
            profile_id: "gov-node-web-project",
            slug: "node-web-project",
            name: "Node / Web 工程规程（package.json）",
            category: GovernanceProfileCategory::Stack,
            tags: &["node", "web", "frontend", "package-json", "vite", "astro"],
            description: "面向根目录含 package.json 的通用 Node / Vite / Next / Astro / Vue / React Web 工程门禁（自动识别 pnpm/yarn/npm）。",
            spec: GovernanceProfileSpec {
                charter_rules: vec![
                    "变更前端/Node 代码后优先执行项目 package.json 中声明的 lint/typecheck/test/build 脚本".to_string(),
                ],
                preflight_checklist: vec![
                    "核对锁文件与 package.json scripts 一致，避免提交无依赖说明的临时构建产物".to_string(),
                    "严禁在客户端代码或构建配置中硬编码私钥/口令".to_string(),
                ],
                review_policy: GovernanceReviewPolicy::default(),
                guard_rules: vec![
                    GovernanceGuardRule {
                        rule_id: "node-pkg-check".to_string(),
                        name: "Node / Web 静态检查（lint/typecheck/syntax）".to_string(),
                        file_globs: vec![
                            "**/*.js".to_string(),
                            "**/*.mjs".to_string(),
                            "**/*.cjs".to_string(),
                            "**/*.ts".to_string(),
                            "**/*.tsx".to_string(),
                            "**/*.jsx".to_string(),
                            "**/*.vue".to_string(),
                            "**/*.svelte".to_string(),
                            "**/*.astro".to_string(),
                            "**/*.html".to_string(),
                            "**/*.css".to_string(),
                            "package.json".to_string(),
                        ],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["package.json".to_string()],
                        command: "node -e \"const e=require('fs').existsSync,q=require('child_process').spawnSync,x=process.exit,f='./package.json',s=e(f)&&require(f).scripts||{},a=['lint','typecheck'].filter(k=>s[k]?.trim?.()),p=e('pnpm-lock.yaml')?'pnpm':e('yarn.lock')?'yarn':'npm',w=process.platform=='win32';if(a.length){if(p!='npm'&&q(p,['--version'],{shell:w}).status!==0){console.error('[MISSING_TOOL: '+p+']');x(1)}for(let k of a){let r=q(p,p=='npm'?['run',k]:[k],{stdio:'inherit',shell:w});if(r.status!==0)x(r.status||1)}}\"".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 180,
                        platforms: vec![],
                        required_tools: vec!["node".to_string()],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "node-pkg-test".to_string(),
                        name: "Node / Web 单元测试门禁".to_string(),
                        file_globs: vec![
                            "**/*.js".to_string(),
                            "**/*.mjs".to_string(),
                            "**/*.cjs".to_string(),
                            "**/*.ts".to_string(),
                            "**/*.tsx".to_string(),
                            "**/*.jsx".to_string(),
                            "**/*.vue".to_string(),
                            "**/*.svelte".to_string(),
                            "**/*.astro".to_string(),
                            "**/*.html".to_string(),
                            "**/*.css".to_string(),
                            "package.json".to_string(),
                        ],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["package.json".to_string()],
                        command: "node -e \"const e=require('fs').existsSync,q=require('child_process').spawnSync,x=process.exit,f='./package.json',s=e(f)&&require(f).scripts||{},t=s.test&&!/no test specified/i.test(s.test),p=e('pnpm-lock.yaml')?'pnpm':e('yarn.lock')?'yarn':'npm',w=process.platform=='win32';if(t){if(p!='npm'&&q(p,['--version'],{shell:w}).status!==0){console.error('[MISSING_TOOL: '+p+']');x(1)}if(!e('node_modules'))throw'no node_modules';let r=q(p,['test'],{stdio:'inherit',shell:w});if(r.status!==0)x(r.status||1)}\"".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 180,
                        platforms: vec![],
                        required_tools: vec!["node".to_string()],
                        covers_rule_tags: Vec::new(),
                    },
                    GovernanceGuardRule {
                        rule_id: "node-pkg-build".to_string(),
                        name: "Node / Web 构建验证（ADVISORY）".to_string(),
                        file_globs: vec![
                            "**/*.js".to_string(),
                            "**/*.mjs".to_string(),
                            "**/*.cjs".to_string(),
                            "**/*.ts".to_string(),
                            "**/*.tsx".to_string(),
                            "**/*.jsx".to_string(),
                            "**/*.vue".to_string(),
                            "**/*.svelte".to_string(),
                            "**/*.astro".to_string(),
                            "**/*.html".to_string(),
                            "**/*.css".to_string(),
                            "package.json".to_string(),
                        ],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec!["package.json".to_string()],
                        command: "node -e \"const e=require('fs').existsSync,q=require('child_process').spawnSync,x=process.exit,f='./package.json',s=e(f)&&require(f).scripts||{},b=s.build?.trim?.(),p=e('pnpm-lock.yaml')?'pnpm':e('yarn.lock')?'yarn':'npm',w=process.platform=='win32';if(b){if(p!='npm'&&q(p,['--version'],{shell:w}).status!==0){console.error('[MISSING_TOOL: '+p+']');x(1)}if(!e('node_modules'))throw'no node_modules';let r=q(p,p=='npm'?['run','build']:['build'],{stdio:'inherit',shell:w});if(r.status!==0)x(r.status||1)}\"".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 300,
                        platforms: vec![],
                        required_tools: vec!["node".to_string()],
                        covers_rule_tags: Vec::new(),
                    },
                ],
                playbook_markdown: [
                    "### Node / Web 工程规程（package.json）",
                    "",
                    "- 适用于根目录包含 `package.json` 的 Web 前端或全栈 Node 仓库（自动识别 `pnpm` / `yarn` / `npm`，缺失锁文件对应工具时报 `[MISSING_TOOL: <pm>]` 不静默降级 `npm`）。",
                    "- `node-pkg-check`（ADVISORY, 180s）执行 `lint`/`typecheck`；`node-pkg-test`（REQUIRED, 180s）执行真实 `test`（自动跳过 `no test specified` 占位）；`node-pkg-build`（ADVISORY, 300s）执行 `build`，避免重型构建超时阻塞主链路。",
                ]
                .join("\n"),
                p0_invariants: Vec::new(),
            },
        },
    ]
}

const BUILTIN_DATA_REPO_RULE_IDS: [&str; 8] = [
    "fe-syntax-and-tests",
    "fe-csp-inline-scan",
    "rust-fmt",
    "rust-clippy",
    "rust-lib-unit",
    "node-pkg-check",
    "node-pkg-test",
    "node-pkg-build",
];

fn repair_builtin_profile_spec(
    profile_id: &str,
    seed_spec: &GovernanceProfileSpec,
    raw_spec_json: &str,
) -> Option<String> {
    let mut spec = serde_json::from_str::<GovernanceProfileSpec>(raw_spec_json).ok()?;
    let clean_csp_cmd = seed_spec
        .guard_rules
        .iter()
        .find(|r| r.rule_id == "fe-csp-inline-scan")
        .map(|r| r.command.as_str());
    let mut changed = false;
    for rule in &mut spec.guard_rules {
        if profile_id == "gov-frontend-web"
            && rule.rule_id == "fe-syntax-and-tests"
            && rule.repo_marker_files == ["frontend/src/app.js"]
            && rule.command.contains("node frontend/tests/run.mjs")
        {
            rule.repo_marker_files = vec!["frontend/tests/run.mjs".to_string()];
            changed = true;
        }
        if profile_id == "gov-frontend-web"
            && rule.rule_id == "fe-csp-inline-scan"
            && rule.command.contains("\\\\bon[a-z]+\\\\s*=")
            && let Some(clean_cmd) = clean_csp_cmd
        {
            rule.command = clean_cmd.to_string();
            changed = true;
        }
        if profile_id == "gov-node-web-project"
            && rule.rule_id == "node-pkg-check"
            && !rule.command.contains("[MISSING_TOOL:")
            && let Some(seed_rule) = seed_spec
                .guard_rules
                .iter()
                .find(|sr| sr.rule_id == "node-pkg-check")
        {
            rule.command = seed_rule.command.clone();
            changed = true;
        }
        if BUILTIN_DATA_REPO_RULE_IDS.contains(&rule.rule_id.as_str())
            && rule.cwd_scope == GuardCwdScope::DataRoot
            && rule.repo_selector.is_none()
            && let Some(seed_rule) = seed_spec
                .guard_rules
                .iter()
                .find(|sr| sr.rule_id == rule.rule_id)
            && seed_rule.cwd_scope == GuardCwdScope::DataRepo
            && rule.file_globs == seed_rule.file_globs
        {
            rule.cwd_scope = GuardCwdScope::DataRepo;
            changed = true;
        }
        if BUILTIN_DATA_REPO_RULE_IDS.contains(&rule.rule_id.as_str())
            && rule.repo_marker_files.is_empty()
            && let Some(seed_rule) = seed_spec
                .guard_rules
                .iter()
                .find(|sr| sr.rule_id == rule.rule_id)
            && !seed_rule.repo_marker_files.is_empty()
            && rule.file_globs == seed_rule.file_globs
        {
            rule.repo_marker_files = seed_rule.repo_marker_files.clone();
            changed = true;
        }
    }
    if profile_id == "gov-node-web-project" {
        let has_legacy_combo = spec
            .guard_rules
            .iter()
            .any(|r| r.rule_id == "node-pkg-build-or-test");
        let has_new_test = spec
            .guard_rules
            .iter()
            .any(|r| r.rule_id == "node-pkg-test");
        let has_new_build = spec
            .guard_rules
            .iter()
            .any(|r| r.rule_id == "node-pkg-build");
        if has_legacy_combo {
            spec.guard_rules
                .retain(|r| r.rule_id != "node-pkg-build-or-test");
            if !has_new_test
                && let Some(test_seed) = seed_spec
                    .guard_rules
                    .iter()
                    .find(|sr| sr.rule_id == "node-pkg-test")
            {
                spec.guard_rules.push(test_seed.clone());
            }
            if !has_new_build
                && let Some(build_seed) = seed_spec
                    .guard_rules
                    .iter()
                    .find(|sr| sr.rule_id == "node-pkg-build")
            {
                spec.guard_rules.push(build_seed.clone());
            }
            changed = true;
        }
    }
    if matches!(
        profile_id,
        "gov-core-engineering" | "gov-frontend-web" | "gov-rust-workspace" | "gov-node-web-project"
    ) {
        if spec.review_policy.max_review_fix_rounds == 1
            && spec.review_policy.max_total_auto_rounds == 3
        {
            spec.review_policy.max_review_fix_rounds = 0;
            spec.review_policy.max_total_auto_rounds = 0;
            changed = true;
        }
        if spec
            .review_policy
            .sensitive_path_globs
            .iter()
            .any(|g| g == "crates/taskflow-storage/migrations/**")
        {
            let mut next_globs = Vec::with_capacity(spec.review_policy.sensitive_path_globs.len());
            let mut seen = HashSet::new();
            for g in &spec.review_policy.sensitive_path_globs {
                let mapped = if g == "crates/taskflow-storage/migrations/**" {
                    "**/migrations/**"
                } else {
                    g.as_str()
                };
                if seen.insert(mapped.to_ascii_lowercase()) {
                    next_globs.push(mapped.to_string());
                }
            }
            spec.review_policy.sensitive_path_globs = next_globs;
            changed = true;
        }
        const LEGACY_CORE_SENSITIVE_GLOBS: &[&str] = &[
            "**/migrations/**",
            "Cargo.toml",
            "Cargo.lock",
            "scripts/**",
            "**/auth*",
            "**/crypto*",
            "**/secret*",
            "**/redact*",
        ];
        const LEGACY_CORE_SENSITIVE_GLOBS_V2: &[&str] = &[
            "**/migrations/**",
            "Cargo.toml",
            "Cargo.lock",
            "go.mod",
            "go.sum",
            "package.json",
            ".github/workflows/**",
            "scripts/**",
            "**/auth*",
            "**/crypto*",
            "**/secret*",
            "**/redact*",
        ];
        let matches_exact = |expected: &[&str]| -> bool {
            spec.review_policy.sensitive_path_globs.len() == expected.len()
                && spec
                    .review_policy
                    .sensitive_path_globs
                    .iter()
                    .zip(expected.iter())
                    .all(|(a, b)| a == b)
        };
        if matches_exact(LEGACY_CORE_SENSITIVE_GLOBS)
            || matches_exact(LEGACY_CORE_SENSITIVE_GLOBS_V2)
        {
            spec.review_policy.sensitive_path_globs =
                taskflow_proto::default_sensitive_path_globs();
            changed = true;
        }
    }
    if changed {
        serde_json::to_string(&spec).ok()
    } else {
        None
    }
}

impl TaskFlowRepo {
    pub(crate) async fn seed_builtin_governance_profiles(&self) -> TaskFlowResult<()> {
        let seeds = builtin_governance_seeds();
        let now = now_utc_str();
        let mut tx = self.begin_write().await?;
        let mut workspaces_to_bump: HashSet<String> = HashSet::new();
        for seed in seeds {
            validate_governance_slug(seed.slug).map_err(TaskFlowError::Internal)?;
            validate_governance_profile_spec(&seed.spec).map_err(TaskFlowError::Internal)?;

            let exists: Option<(i64, String, String, String, String)> = sqlx::query_as(
                "SELECT revision, name, tags_json, description, spec_json FROM governance_profiles WHERE profile_id = ? OR slug = ? LIMIT 1",
            )
            .bind(seed.profile_id)
            .bind(seed.slug)
            .fetch_optional(&mut *tx)
            .await
            .map_err(db_err)?;
            if let Some((
                _existing_rev,
                existing_name,
                existing_tags_json,
                existing_description,
                existing_spec_json,
            )) = exists
            {
                if seed.profile_id == "gov-frontend-web" {
                    const LEGACY_FE_TAGS: &[&str] = &["frontend", "csp", "modal", "ui"];
                    const LEGACY_FE_DESC: &str = "面向 TaskFlow Console / 原生 Web 前端的 CSP 零内联脚本守卫、语法单测门禁与交互自检。";
                    let next_name = if existing_name == "Web 前端质量守卫" {
                        seed.name
                    } else {
                        existing_name.as_str()
                    };
                    let existing_tags: Vec<String> =
                        serde_json::from_str(&existing_tags_json).unwrap_or_default();
                    let next_tags_json = if existing_tags.len() == LEGACY_FE_TAGS.len()
                        && existing_tags
                            .iter()
                            .zip(LEGACY_FE_TAGS.iter())
                            .all(|(a, b)| a == b)
                    {
                        serde_json::to_string(&seed.tags).unwrap_or_else(|_| "[]".into())
                    } else {
                        existing_tags_json.clone()
                    };
                    let next_desc = if existing_description.trim() == LEGACY_FE_DESC {
                        seed.description
                    } else {
                        existing_description.as_str()
                    };
                    if next_name != existing_name
                        || next_tags_json != existing_tags_json
                        || next_desc != existing_description
                    {
                        sqlx::query(
                            "UPDATE governance_profiles SET name = ?, tags_json = ?, description = ?, updated_at = ? WHERE profile_id = ?",
                        )
                        .bind(next_name)
                        .bind(&next_tags_json)
                        .bind(next_desc)
                        .bind(&now)
                        .bind(seed.profile_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                    }
                }
                if matches!(
                    seed.profile_id,
                    "gov-core-engineering"
                        | "gov-frontend-web"
                        | "gov-rust-workspace"
                        | "gov-node-web-project"
                ) {
                    let mut profile_repaired = false;
                    if let Some(next_json) = repair_builtin_profile_spec(
                        seed.profile_id,
                        &seed.spec,
                        &existing_spec_json,
                    ) {
                        sqlx::query(
                            "UPDATE governance_profiles SET spec_json = ?, updated_at = ? WHERE profile_id = ?",
                        )
                        .bind(&next_json)
                        .bind(&now)
                        .bind(seed.profile_id)
                        .execute(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        profile_repaired = true;
                    }
                    let rev_rows: Vec<(i64, String)> = sqlx::query_as(
                        "SELECT revision, spec_json FROM governance_profile_revisions WHERE profile_id = ?",
                    )
                    .bind(seed.profile_id)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(db_err)?;
                    let mut repaired_revs = HashSet::new();
                    for (rev_num, rev_raw) in rev_rows {
                        if let Some(rev_next) =
                            repair_builtin_profile_spec(seed.profile_id, &seed.spec, &rev_raw)
                        {
                            sqlx::query(
                                "UPDATE governance_profile_revisions SET spec_json = ? WHERE profile_id = ? AND revision = ?",
                            )
                            .bind(&rev_next)
                            .bind(seed.profile_id)
                            .bind(rev_num)
                            .execute(&mut *tx)
                            .await
                            .map_err(db_err)?;
                            repaired_revs.insert(rev_num);
                        }
                    }
                    if profile_repaired || !repaired_revs.is_empty() {
                        let bound_rows: Vec<(String, String, Option<i64>)> = sqlx::query_as(
                            r#"
                            SELECT workspace_id, version_mode, pinned_revision
                            FROM workspace_governance_bindings
                            WHERE profile_id = ? AND enabled = 1
                            "#,
                        )
                        .bind(seed.profile_id)
                        .fetch_all(&mut *tx)
                        .await
                        .map_err(db_err)?;
                        for (ws_id, mode_raw, pinned_rev) in bound_rows {
                            let is_pinned = mode_raw.eq_ignore_ascii_case("PINNED_REVISION");
                            let affected = if is_pinned {
                                pinned_rev.is_some_and(|r| repaired_revs.contains(&r))
                            } else {
                                profile_repaired
                            };
                            if affected {
                                workspaces_to_bump.insert(ws_id);
                            }
                        }
                    }
                }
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
        for ws_id in workspaces_to_bump {
            Self::bump_workspace_governance_rev_tx(&mut tx, &ws_id, &now).await?;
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
                   p.auto_attach_rules_json, p.created_at, p.updated_at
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
                   p.auto_attach_rules_json, p.created_at, p.updated_at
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

    async fn fetch_profile_by_id_or_slug_tx(
        tx: &mut Transaction<'_, Sqlite>,
        raw_target: &str,
    ) -> TaskFlowResult<Option<GovernanceProfile>> {
        let target = strip_workspace_profile_prefix(raw_target);
        if target.is_empty() {
            return Ok(None);
        }
        if let Some(p) = Self::fetch_profile_by_id_tx(tx, target).await? {
            return Ok(Some(p));
        }
        let row: Option<GovernanceProfileRow> = sqlx::query_as(
            r#"
            SELECT p.profile_id, p.slug, p.name, p.category, p.owner_group, p.tags_json,
                   p.description, p.is_builtin, p.enabled, p.revision, p.spec_json,
                   COALESCE(COUNT(b.binding_id), 0) AS bound_workspace_count,
                   p.auto_attach_rules_json, p.created_at, p.updated_at
            FROM governance_profiles p
            LEFT JOIN workspace_governance_bindings b ON b.profile_id = p.profile_id
            WHERE LOWER(p.slug) = LOWER(?)
            GROUP BY p.profile_id
            LIMIT 1
            "#,
        )
        .bind(target)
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
        validate_governance_slug(&req.slug).map_err(TaskFlowError::InvalidRequest)?;
        let slug = req.slug.trim().to_string();
        validate_governance_profile_name(&req.name).map_err(TaskFlowError::InvalidRequest)?;
        let name = req.name.trim().to_string();
        let mut spec = req.spec;
        validate_governance_profile_spec(&spec).map_err(TaskFlowError::InvalidRequest)?;
        normalize_governance_profile_spec(&mut spec);
        if let Some(ref aa) = req.auto_attach_rules {
            taskflow_proto::validate_auto_attach_rules(aa)
                .map_err(TaskFlowError::InvalidRequest)?;
        }
        let auto_attach_rules_json = req
            .auto_attach_rules
            .as_ref()
            .map(serde_json::to_string)
            .transpose()
            .map_err(|e| TaskFlowError::Internal(format!("serialize auto_attach_rules: {e}")))?;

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
        let spec_json = serde_json::to_string(&spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        if let Some(ref ep_id) = spec.review_policy.review_llm_endpoint_resource_id {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                ep_id,
                "review_policy.review_llm_endpoint_resource_id",
            )
            .await?;
        }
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
                description, is_builtin, enabled, revision, spec_json,
                auto_attach_rules_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, 1, ?, ?, ?, ?)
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
        .bind(&auto_attach_rules_json)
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
        validate_governance_profile_name(&req.name).map_err(TaskFlowError::InvalidRequest)?;
        let name = req.name.trim().to_string();
        let mut spec = req.spec;
        validate_governance_profile_spec(&spec).map_err(TaskFlowError::InvalidRequest)?;
        normalize_governance_profile_spec(&mut spec);
        if let Some(ref aa) = req.auto_attach_rules {
            taskflow_proto::validate_auto_attach_rules(aa)
                .map_err(TaskFlowError::InvalidRequest)?;
        }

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
        let spec_json = serde_json::to_string(&spec)
            .map_err(|e| TaskFlowError::Internal(format!("serialize spec: {e}")))?;
        let now = now_utc_str();

        let mut tx = self.begin_write().await?;
        if let Some(ref ep_id) = spec.review_policy.review_llm_endpoint_resource_id {
            Self::validate_endpoint_resource_exists_tx(
                &mut tx,
                ep_id,
                "review_policy.review_llm_endpoint_resource_id",
            )
            .await?;
        }
        let current = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("governance profile '{}' not found", profile_id))
            })?;
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
        )
        .await?;
        let review_llm_changed = current.spec.review_policy.review_llm_endpoint_resource_id
            != spec.review_policy.review_llm_endpoint_resource_id
            || current.enabled != req.enabled;
        let next_rev = current.revision + 1;
        let include_pinned = current.enabled != req.enabled;

        let next_auto_attach_json = match req.auto_attach_rules.as_ref() {
            Some(aa) => Some(serde_json::to_string(aa).map_err(|e| {
                TaskFlowError::Internal(format!("serialize auto_attach_rules: {e}"))
            })?),
            None if req.clear_auto_attach_rules => None,
            None => current
                .auto_attach_rules
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(|e| {
                    TaskFlowError::Internal(format!("serialize auto_attach_rules: {e}"))
                })?,
        };

        sqlx::query(
            r#"
            UPDATE governance_profiles
            SET name = ?, category = ?, owner_group = ?, tags_json = ?,
                description = ?, enabled = ?, revision = ?, spec_json = ?,
                auto_attach_rules_json = ?, updated_at = ?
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
        .bind(&next_auto_attach_json)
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

        let (follow_ws_ids, pinned_count) = if current.enabled || req.enabled {
            Self::bump_bound_workspaces_tx(&mut tx, profile_id, &now, include_pinned).await?
        } else {
            (Vec::new(), 0)
        };
        if review_llm_changed || current.enabled != req.enabled {
            for ws_id in &follow_ws_ids {
                self.recompute_workspace_digest_tx(&mut tx, ws_id).await?;
            }
        }
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("updated governance profile missing".into()))?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
            &now,
        )
        .await?;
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
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
        )
        .await?;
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

        let (affected_ws_ids, pinned_count) = if current.enabled != req.enabled {
            Self::bump_all_enabled_bound_workspaces_tx(&mut tx, profile_id, &now).await?
        } else {
            (Vec::new(), 0)
        };
        if current.enabled != req.enabled {
            for ws_id in &affected_ws_ids {
                self.recompute_workspace_digest_tx(&mut tx, ws_id).await?;
            }
        }
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("toggled governance profile missing".into()))?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
            &now,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok((updated, affected_ws_ids, pinned_count))
    }

    pub async fn delete_governance_profile(
        &self,
        profile_id: &str,
    ) -> TaskFlowResult<DeleteGovernanceProfileOutcome> {
        let mut tx = self.begin_write().await?;
        let Some(existing) = Self::fetch_profile_by_id_tx(&mut tx, profile_id).await? else {
            return Ok(DeleteGovernanceProfileOutcome::NotFound);
        };
        Self::ensure_not_hub_managed_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
        )
        .await?;
        let bound = Self::fetch_bound_workspaces_tx(&mut tx, profile_id).await?;
        if !bound.is_empty() {
            return Ok(DeleteGovernanceProfileOutcome::InUse(bound));
        }
        if existing.is_builtin {
            return Ok(DeleteGovernanceProfileOutcome::BuiltinProtected);
        }
        sqlx::query("DELETE FROM governance_profiles WHERE profile_id = ?")
            .bind(profile_id)
            .execute(&mut *tx)
            .await
            .map_err(db_err)?;
        Self::cleanup_federation_asset_links_on_delete_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
        )
        .await?;
        tx.commit().await.map_err(db_err)?;
        Ok(DeleteGovernanceProfileOutcome::Deleted)
    }

    pub async fn promote_governance_lesson(
        &self,
        profile_id: &str,
        req: PromoteGovernanceLessonRequest,
    ) -> TaskFlowResult<PromoteGovernanceLessonOutcome> {
        let source_ws = req.source_workspace_id.trim();
        if source_ws.is_empty() || source_ws.chars().any(char::is_control) {
            return Err(TaskFlowError::InvalidRequest(
                "source_workspace_id is required".to_string(),
            ));
        }

        let mut tx = if req.dry_run {
            self.begin_read().await?
        } else {
            self.begin_write().await?
        };
        let profile = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| {
                TaskFlowError::NotFound(format!("governance profile '{}' not found", profile_id))
            })?;
        if !req.dry_run {
            Self::ensure_not_hub_managed_tx(
                &mut tx,
                taskflow_proto::FederationAssetKind::GovernanceProfile,
                profile_id,
            )
            .await?;
        }

        let mut next_spec = profile.spec.clone();
        normalize_governance_profile_spec(&mut next_spec);
        let mut duplicate = false;

        match req.section {
            PromoteGovernanceLessonSection::CharterRules => {
                let raw_text = req.text_rule.as_deref().ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "text_rule is required for charter_rules promotion".to_string(),
                    )
                })?;
                if raw_text.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "text_rule cannot contain newlines or control characters".to_string(),
                    ));
                }
                let text = raw_text.trim().to_string();
                if text.is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "text_rule is required for charter_rules promotion".to_string(),
                    ));
                }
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
                let raw_text = req.text_rule.as_deref().ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "text_rule is required for preflight_checklist promotion".to_string(),
                    )
                })?;
                if raw_text.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "text_rule cannot contain newlines or control characters".to_string(),
                    ));
                }
                let text = raw_text.trim().to_string();
                if text.is_empty() {
                    return Err(TaskFlowError::InvalidRequest(
                        "text_rule is required for preflight_checklist promotion".to_string(),
                    ));
                }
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
                let raw_rule = req.guard_rule.clone().ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "guard_rule is required for guard_rules promotion".to_string(),
                    )
                })?;
                let mut single = GovernanceProfileSpec {
                    guard_rules: vec![raw_rule],
                    ..Default::default()
                };
                validate_governance_profile_spec(&single).map_err(TaskFlowError::InvalidRequest)?;
                normalize_governance_profile_spec(&mut single);
                let rule = single.guard_rules.remove(0);
                if let Some(pos) = next_spec
                    .guard_rules
                    .iter()
                    .position(|r| r.rule_id.eq_ignore_ascii_case(&rule.rule_id))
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
        normalize_governance_profile_spec(&mut next_spec);

        let bound = Self::fetch_bound_workspaces_tx(&mut tx, profile_id).await?;
        let affected_workspaces: Vec<GovernanceAffectedWorkspacePreview> = bound
            .iter()
            .filter(|b| b.binding_enabled)
            .map(|b| GovernanceAffectedWorkspacePreview {
                workspace_id: b.workspace_id.clone(),
                workspace_name: b.workspace_name.clone(),
                version_mode: b.version_mode,
                will_auto_sync: profile.enabled
                    && req.auto_sync
                    && b.version_mode == GovernanceVersionMode::FollowLatest,
            })
            .collect();

        let next_revision = if duplicate {
            profile.revision
        } else {
            profile.revision + 1
        };

        let pinned_preview_count = if profile.enabled {
            affected_workspaces
                .iter()
                .filter(|w| w.version_mode == GovernanceVersionMode::PinnedRevision)
                .count()
        } else {
            0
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
                    pinned_workspace_count: pinned_preview_count,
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
                    pinned_workspace_count: pinned_preview_count,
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

        let (follow_ws_ids, pinned_workspace_count) = if profile.enabled {
            Self::bump_follow_latest_workspaces_tx(&mut tx, profile_id, &now).await?
        } else {
            (Vec::new(), 0)
        };
        let updated = Self::fetch_profile_by_id_tx(&mut tx, profile_id)
            .await?
            .ok_or_else(|| TaskFlowError::Internal("promoted governance profile missing".into()))?;
        Self::mark_hub_asset_links_pending_push_tx(
            &mut tx,
            taskflow_proto::FederationAssetKind::GovernanceProfile,
            profile_id,
            &now,
        )
        .await?;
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
                pinned_workspace_count,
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

    async fn bump_workspace_governance_rev_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        now: &str,
    ) -> TaskFlowResult<()> {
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
        Self::clear_workspace_governance_diagnostics_tx(tx, workspace_id).await?;
        Ok(())
    }

    pub(crate) async fn bump_bound_workspaces_tx(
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
            if is_pinned && !include_pinned {
                pinned_count += 1;
            }
            if include_pinned || !is_pinned {
                Self::bump_workspace_governance_rev_tx(tx, &ws_id, now).await?;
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
            validate_workspace_binding_guards(&inp.guard_overrides, &inp.extra_guard_rules)
                .map_err(TaskFlowError::InvalidRequest)?;
        }

        let mut resolved_entries = Vec::with_capacity(inputs.len());
        let mut all_profile_rule_ids: HashSet<String> = HashSet::new();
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

            let (pinned_rev, effective_spec) = match inp.version_mode {
                GovernanceVersionMode::FollowLatest => (None, profile.spec.clone()),
                GovernanceVersionMode::PinnedRevision => {
                    let rev = inp.pinned_revision.unwrap_or(profile.revision);
                    let rev_row: Option<(String,)> = sqlx::query_as(
                        "SELECT spec_json FROM governance_profile_revisions WHERE profile_id = ? AND revision = ? LIMIT 1",
                    )
                    .bind(pid)
                    .bind(rev)
                    .fetch_optional(&mut **tx)
                    .await
                    .map_err(db_err)?;
                    let Some((rev_spec_raw,)) = rev_row else {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "governance profile '{}' revision {} not found",
                            pid, rev
                        )));
                    };
                    let rev_spec: GovernanceProfileSpec = serde_json::from_str(&rev_spec_raw)
                        .map_err(|e| {
                            TaskFlowError::Internal(format!(
                                "corrupt governance revision spec_json: {e}"
                            ))
                        })?;
                    (Some(rev), rev_spec)
                }
            };
            for r in &effective_spec.guard_rules {
                all_profile_rule_ids.insert(r.rule_id.trim().to_ascii_lowercase());
            }
            resolved_entries.push((idx, inp, profile, pinned_rev, effective_spec));
        }

        let mut seen_extra_rule_ids: HashSet<String> = HashSet::new();
        let mut prepared_rows = Vec::with_capacity(resolved_entries.len());
        for (idx, inp, profile, pinned_rev, effective_spec) in resolved_entries {
            let pid = inp.profile_id.trim();
            let eff_rev = pinned_rev.unwrap_or(profile.revision);
            let mut valid_rule_ids: HashSet<String> = HashSet::new();
            let mut base_rule_scopes: HashMap<String, GuardCwdScope> = HashMap::new();
            for r in &effective_spec.guard_rules {
                let key = r.rule_id.trim().to_ascii_lowercase();
                valid_rule_ids.insert(key.clone());
                base_rule_scopes.insert(key, r.cwd_scope);
            }
            let mut clean_disabled = Vec::new();
            let mut disabled_seen = HashSet::new();
            for raw_rid in &inp.disabled_guard_rule_ids {
                if raw_rid.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "disabled_guard_rule_id cannot contain control characters".to_string(),
                    ));
                }
                let clean = raw_rid.trim().to_string();
                if clean.is_empty() {
                    continue;
                }
                let lower = clean.to_ascii_lowercase();
                if !valid_rule_ids.contains(&lower) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "disabled_guard_rule_id '{}' does not exist in profile '{}' (rev.{})",
                        clean, pid, eff_rev
                    )));
                }
                if disabled_seen.insert(lower) {
                    clean_disabled.push(clean);
                }
            }
            let mut clean_guard_overrides = Vec::with_capacity(inp.guard_overrides.len());
            for ov in &inp.guard_overrides {
                let clean = ov.rule_id.trim();
                let key = clean.to_ascii_lowercase();
                if !valid_rule_ids.contains(&key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "guard_override rule_id '{}' does not exist in profile '{}' (rev.{})",
                        clean, pid, eff_rev
                    )));
                }
                let mut ov_norm = ov.clone();
                taskflow_proto::normalize_workspace_guard_override(
                    &mut ov_norm,
                    base_rule_scopes.get(&key).copied(),
                );
                clean_guard_overrides.push(ov_norm);
            }
            let mut clean_extra_guard_rules = Vec::with_capacity(inp.extra_guard_rules.len());
            for eg in &inp.extra_guard_rules {
                let clean = eg.rule_id.trim();
                let key = clean.to_ascii_lowercase();
                if all_profile_rule_ids.contains(&key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "extra_guard_rules rule_id '{}' collides with existing rule in bound profiles",
                        clean
                    )));
                }
                if !seen_extra_rule_ids.insert(key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "duplicate extra_guard_rules rule_id '{}' across workspace governance bindings",
                        clean
                    )));
                }
                let mut eg_norm = eg.clone();
                taskflow_proto::normalize_guard_rule(&mut eg_norm);
                clean_extra_guard_rules.push(eg_norm);
            }
            let clean_extras: Vec<String> = inp
                .extra_charter_rules
                .iter()
                .map(|r| r.trim().to_string())
                .filter(|r| !r.is_empty())
                .collect();
            prepared_rows.push((
                idx,
                inp,
                pid.to_string(),
                pinned_rev,
                clean_disabled,
                clean_extras,
                clean_guard_overrides,
                clean_extra_guard_rules,
            ));
        }

        sqlx::query("DELETE FROM workspace_governance_bindings WHERE workspace_id = ?")
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;

        for (
            idx,
            inp,
            pid,
            pinned_rev,
            clean_disabled,
            clean_extras,
            clean_guard_overrides,
            clean_extra_guard_rules,
        ) in prepared_rows
        {
            let disabled_json = serde_json::to_string(&clean_disabled)
                .map_err(|e| TaskFlowError::Internal(format!("serialize disabled rules: {e}")))?;
            let extras_json = serde_json::to_string(&clean_extras)
                .map_err(|e| TaskFlowError::Internal(format!("serialize extra charter: {e}")))?;
            let guard_overrides_json = serde_json::to_string(&clean_guard_overrides)
                .map_err(|e| TaskFlowError::Internal(format!("serialize guard overrides: {e}")))?;
            let extra_guards_json =
                serde_json::to_string(&clean_extra_guard_rules).map_err(|e| {
                    TaskFlowError::Internal(format!("serialize extra guard rules: {e}"))
                })?;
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
                    guard_overrides_json, extra_guard_rules_json,
                    sort_order, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                "#,
            )
            .bind(&binding_id)
            .bind(workspace_id)
            .bind(&pid)
            .bind(inp.version_mode.as_str())
            .bind(pinned_rev)
            .bind(if inp.enabled { 1 } else { 0 })
            .bind(&disabled_json)
            .bind(&extras_json)
            .bind(&guard_overrides_json)
            .bind(&extra_guards_json)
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
        Self::clear_workspace_governance_diagnostics_tx(tx, workspace_id).await?;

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
        self.recompute_workspace_digest_tx(&mut tx, workspace_id)
            .await?;
        tx.commit().await.map_err(db_err)?;
        self.get_workspace_governance(workspace_id).await
    }

    pub(crate) async fn load_effective_review_llm_endpoint_id_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<String>> {
        let (policy_rev, rows) = Self::load_workspace_governance_rows_tx(tx, workspace_id).await?;
        let (auto_review_override, pds_enabled) =
            Self::load_workspace_layer3_policy_context_tx(tx, workspace_id).await?;
        if let Some(ov_ep) = auto_review_override
            .as_ref()
            .and_then(|ov| ov.review_llm_endpoint_resource_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            return Ok(Some(ov_ep.to_string()));
        }
        let compiled = compile_from_join_rows(
            workspace_id,
            policy_rev,
            rows,
            auto_review_override.as_ref(),
            pds_enabled,
        )?;
        Ok(compiled.and_then(|p| {
            p.review_policy
                .review_llm_endpoint_resource_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
        }))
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
                   b.guard_overrides_json, b.extra_guard_rules_json,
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

    async fn load_workspace_layer3_policy_context_tx(
        conn: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<(Option<WorkspaceAutoReviewOverride>, bool)> {
        let row: Option<(Option<String>, Option<String>)> = sqlx::query_as(
            "SELECT auto_review_override_json, process_data_store_json FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut **conn)
        .await
        .map_err(db_err)?;
        let Some((ov_raw, pds_raw)) = row else {
            return Ok((None, true));
        };
        let auto_review_override = ov_raw
            .and_then(|raw| serde_json::from_str::<WorkspaceAutoReviewOverride>(&raw).ok())
            .and_then(|ov| {
                let norm = ov.normalized();
                (!norm.is_empty()).then_some(norm)
            });
        let pds_enabled = pds_raw
            .and_then(|raw| serde_json::from_str::<ProcessDataStoreConfig>(&raw).ok())
            .is_some_and(|pds| pds.enabled);
        Ok((auto_review_override, pds_enabled))
    }

    pub async fn compile_effective_governance_policy(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Option<EffectiveGovernancePolicy>> {
        let mut conn = self.begin_read().await?;
        let (policy_rev, rows) =
            Self::load_workspace_governance_rows_tx(&mut conn, workspace_id).await?;
        let (auto_review_override, pds_enabled) =
            Self::load_workspace_layer3_policy_context_tx(&mut conn, workspace_id).await?;
        compile_from_join_rows(
            workspace_id,
            policy_rev,
            rows,
            auto_review_override.as_ref(),
            pds_enabled,
        )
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
            let guard_overrides: Vec<WorkspaceGuardRuleOverride> =
                serde_json::from_str(&row.guard_overrides_json).unwrap_or_default();
            let extra_guard_rules: Vec<GovernanceGuardRule> =
                serde_json::from_str(&row.extra_guard_rules_json).unwrap_or_default();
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
                    repo_selector: r.repo_selector.clone(),
                    repo_marker_files: r.repo_marker_files.clone(),
                    required_tools: r.required_tools.clone(),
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
                guard_overrides: guard_overrides.clone(),
                extra_guard_rules: extra_guard_rules.clone(),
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
                        auto_attach_rules: None,
                    },
                    resolved_revision: effective_revision,
                    resolved_spec,
                    version_mode: mode,
                    pinned_revision: row.pinned_revision,
                    sort_order: row.sort_order,
                    disabled_guard_rule_ids,
                    extra_charter_rules,
                    guard_overrides,
                    extra_guard_rules,
                });
            }
        }

        let (auto_review_override, pds_enabled) =
            Self::load_workspace_layer3_policy_context_tx(&mut conn, workspace_id).await?;
        let effective_policy = compile_effective_governance_policy_with_workspace_context(
            workspace_id,
            policy_rev,
            &resolved_inputs,
            auto_review_override.as_ref(),
            pds_enabled,
        );
        let synced_rev: i64 = sqlx::query_scalar(
            "SELECT node_synced_governance_revision FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&mut *conn)
        .await
        .map_err(db_err)?
        .unwrap_or(0);
        let pending_sync = policy_rev > 0 && synced_rev < policy_rev;
        drop(conn);
        let latest_guard_runs = self.list_latest_workspace_guard_runs(workspace_id).await?;

        Ok(WorkspaceGovernanceResponse {
            workspace_id: workspace_id.to_string(),
            governance_policy_revision: policy_rev,
            node_synced_governance_revision: synced_rev,
            pending_sync,
            bindings: binding_views,
            effective_policy,
            latest_guard_runs,
        })
    }

    /// Lightweight lookup of `(governance_policy_revision, node_synced_governance_revision)`
    /// for Pre-Turn Freshness Barrier drift checks.
    pub async fn get_workspace_governance_sync_revisions(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<(i64, i64)> {
        let row: Option<(i64, i64)> = sqlx::query_as(
            "SELECT governance_policy_revision, node_synced_governance_revision FROM workspaces WHERE workspace_id = ?",
        )
        .bind(workspace_id)
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row.unwrap_or((0, 0)))
    }

    /// Reads the singleton `automation_policy_settings.auto_bind_autonomy_level` setting.
    pub async fn get_automation_policy_auto_bind_level(&self) -> TaskFlowResult<String> {
        let row: Option<(String,)> = sqlx::query_as(
            "SELECT auto_bind_autonomy_level FROM automation_policy_settings WHERE singleton_id = 1",
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(db_err)?;
        Ok(row
            .map(|(v,)| v)
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "L2_HUMAN_APPROVAL_REQUIRED".to_string()))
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
                   0 AS bound_workspace_count, p.auto_attach_rules_json, p.created_at, p.updated_at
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

        let mut seen_profiles = HashSet::new();
        let mut preview_entries = Vec::new();
        let mut all_profile_rule_ids: HashSet<String> = HashSet::new();
        for (idx, inp) in req.bindings.iter().enumerate() {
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
            if !inp.enabled {
                continue;
            }
            validate_extra_charter_rules(&inp.extra_charter_rules)
                .map_err(TaskFlowError::InvalidRequest)?;
            validate_workspace_binding_guards(&inp.guard_overrides, &inp.extra_guard_rules)
                .map_err(TaskFlowError::InvalidRequest)?;
            let Some(profile) = profile_map.get(pid) else {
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
                    let Some((spec_raw,)) = rev_spec_row else {
                        return Err(TaskFlowError::InvalidRequest(format!(
                            "governance profile '{}' revision {} not found",
                            profile.profile_id, rev
                        )));
                    };
                    let spec: GovernanceProfileSpec =
                        serde_json::from_str(&spec_raw).map_err(|e| {
                            TaskFlowError::Internal(format!(
                                "corrupt governance revision spec_json: {e}"
                            ))
                        })?;
                    (rev, spec)
                }
                GovernanceVersionMode::FollowLatest => (profile.revision, profile.spec.clone()),
            };
            for r in &resolved_spec.guard_rules {
                all_profile_rule_ids.insert(r.rule_id.trim().to_ascii_lowercase());
            }
            preview_entries.push((idx, inp, profile, resolved_rev, resolved_spec));
        }

        let mut seen_extra_rule_ids: HashSet<String> = HashSet::new();
        let mut resolved_inputs = Vec::with_capacity(preview_entries.len());
        for (idx, inp, profile, resolved_rev, resolved_spec) in preview_entries {
            let mut valid_rule_ids: HashSet<String> = HashSet::new();
            let mut base_rule_scopes: HashMap<String, GuardCwdScope> = HashMap::new();
            for r in &resolved_spec.guard_rules {
                let key = r.rule_id.trim().to_ascii_lowercase();
                valid_rule_ids.insert(key.clone());
                base_rule_scopes.insert(key, r.cwd_scope);
            }
            for raw_rid in &inp.disabled_guard_rule_ids {
                if raw_rid.chars().any(char::is_control) {
                    return Err(TaskFlowError::InvalidRequest(
                        "disabled_guard_rule_id cannot contain control characters".to_string(),
                    ));
                }
                let clean = raw_rid.trim();
                if !clean.is_empty() && !valid_rule_ids.contains(&clean.to_ascii_lowercase()) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "disabled_guard_rule_id '{}' does not exist in profile '{}' (rev.{})",
                        clean, profile.profile_id, resolved_rev
                    )));
                }
            }
            let mut clean_guard_overrides = Vec::with_capacity(inp.guard_overrides.len());
            for ov in &inp.guard_overrides {
                let clean = ov.rule_id.trim();
                let key = clean.to_ascii_lowercase();
                if !valid_rule_ids.contains(&key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "guard_override rule_id '{}' does not exist in profile '{}' (rev.{})",
                        clean, profile.profile_id, resolved_rev
                    )));
                }
                let mut ov_norm = ov.clone();
                taskflow_proto::normalize_workspace_guard_override(
                    &mut ov_norm,
                    base_rule_scopes.get(&key).copied(),
                );
                clean_guard_overrides.push(ov_norm);
            }
            let mut clean_extra_guard_rules = Vec::with_capacity(inp.extra_guard_rules.len());
            for eg in &inp.extra_guard_rules {
                let clean = eg.rule_id.trim();
                let key = clean.to_ascii_lowercase();
                if all_profile_rule_ids.contains(&key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "extra_guard_rules rule_id '{}' collides with existing rule in bound profiles",
                        clean
                    )));
                }
                if !seen_extra_rule_ids.insert(key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "duplicate extra_guard_rules rule_id '{}' across workspace governance bindings",
                        clean
                    )));
                }
                let mut eg_norm = eg.clone();
                taskflow_proto::normalize_guard_rule(&mut eg_norm);
                clean_extra_guard_rules.push(eg_norm);
            }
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
                guard_overrides: clean_guard_overrides,
                extra_guard_rules: clean_extra_guard_rules,
            });
        }

        let ws_id = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("WS-PREVIEW");
        let (policy_rev, auto_review_override, pds_enabled) = if let Some(existing_ws_id) = req
            .workspace_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let rev = sqlx::query_as::<_, (i64,)>(
                "SELECT governance_policy_revision FROM workspaces WHERE workspace_id = ?",
            )
            .bind(existing_ws_id)
            .fetch_optional(&mut *conn)
            .await
            .map_err(db_err)?
            .map(|(r,)| r.max(1))
            .unwrap_or(1);
            let (ov, pds) =
                Self::load_workspace_layer3_policy_context_tx(&mut conn, existing_ws_id).await?;
            (rev, ov, pds)
        } else {
            (1, None, true)
        };

        let effective_policy = compile_effective_governance_policy_with_workspace_context(
            ws_id,
            policy_rev,
            &resolved_inputs,
            auto_review_override.as_ref(),
            pds_enabled,
        );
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

    pub async fn mark_workspace_governance_synced(
        &self,
        workspace_id: &str,
        synced_rev: i64,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let target_rev = synced_rev.max(0);
        sqlx::query(
            r#"
            UPDATE workspaces
            SET node_synced_governance_revision = CASE
                    WHEN ? = 0 THEN 0
                    WHEN ? > node_synced_governance_revision THEN ?
                    ELSE node_synced_governance_revision END,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL
            WHERE workspace_id = ?
            "#,
        )
        .bind(target_rev)
        .bind(target_rev)
        .bind(target_rev)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    pub async fn record_manual_workspace_guard_runs(
        &self,
        workspace_id: &str,
        runs: &[GuardRunEvidence],
        targeted_rule_ids: &[String],
        executed_at: &str,
    ) -> TaskFlowResult<()> {
        let mut tx = self.begin_write().await?;
        let merged = if targeted_rule_ids.is_empty() {
            runs.to_vec()
        } else {
            let mut prev = Self::list_latest_workspace_guard_runs_tx(&mut tx, workspace_id).await?;
            prev.retain(|r| {
                !targeted_rule_ids
                    .iter()
                    .any(|tid| tid.trim().eq_ignore_ascii_case(r.rule_id.trim()))
                    && !runs
                        .iter()
                        .any(|nr| nr.rule_id.trim().eq_ignore_ascii_case(r.rule_id.trim()))
            });
            prev.extend(runs.iter().cloned());
            prev
        };
        let runs_json = serde_json::to_string(&merged)
            .map_err(|e| TaskFlowError::Internal(format!("serialize manual guard_runs: {e}")))?;
        let arg_ts = Some(executed_at.trim()).filter(|s| !s.is_empty());
        let runs_max_ts = max_guard_executed_at(&merged);
        let clean_ts = max_opt_guard_ts(arg_ts, runs_max_ts.as_deref()).unwrap_or_else(now_utc_str);
        sqlx::query(
            r#"
            UPDATE workspaces
            SET latest_manual_guard_runs_json = ?,
                latest_manual_guard_runs_at = ?,
                last_harvest_audit_json = NULL,
                last_harvest_audited_at = NULL
            WHERE workspace_id = ?
            "#,
        )
        .bind(&runs_json)
        .bind(&clean_ts)
        .bind(workspace_id)
        .execute(&mut *tx)
        .await
        .map_err(db_err)?;
        tx.commit().await.map_err(db_err)?;
        Ok(())
    }

    async fn list_latest_workspace_guard_runs_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<GuardRunEvidence>> {
        let manual_row: Option<(String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT latest_manual_guard_runs_json, latest_manual_guard_runs_at
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;

        let item_rows: Vec<(String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT guard_runs_json, COALESCE(completed_at, updated_at) AS ts
            FROM task_items
            WHERE workspace_id = ?
              AND guard_runs_json IS NOT NULL
              AND TRIM(guard_runs_json) NOT IN ('', '[]', 'null')
            ORDER BY COALESCE(completed_at, updated_at) DESC, rowid DESC
            LIMIT 8
            "#,
        )
        .bind(workspace_id)
        .fetch_all(&mut **tx)
        .await
        .map_err(db_err)?;

        let manual_runs = manual_row.and_then(|(raw, ts)| {
            serde_json::from_str::<Vec<GuardRunEvidence>>(&raw)
                .ok()
                .filter(|v| !v.is_empty())
                .map(|v| {
                    let eff_ts =
                        max_opt_guard_ts(ts.as_deref(), max_guard_executed_at(&v).as_deref());
                    (v, eff_ts)
                })
        });
        let mut best_item_runs: Option<(Vec<GuardRunEvidence>, Option<String>)> = None;
        for (raw, row_ts) in item_rows {
            let Ok(v) = serde_json::from_str::<Vec<GuardRunEvidence>>(&raw) else {
                continue;
            };
            if v.is_empty() {
                continue;
            }
            // Prefer intrinsic guard execution timestamps so metadata-only patches (`updated_at`)
            // never inflate stale item guard runs past newer manual runs.
            let eff_ts = max_guard_executed_at(&v).or_else(|| {
                row_ts
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            });
            let replaces = match best_item_runs.as_ref() {
                None => true,
                Some((_, cur_ts)) => {
                    matches!(
                        compare_opt_guard_ts(eff_ts.as_deref(), cur_ts.as_deref()),
                        Some(std::cmp::Ordering::Greater)
                    ) || (eff_ts.is_some() && cur_ts.is_none())
                }
            };
            if replaces {
                best_item_runs = Some((v, eff_ts));
            }
        }

        match (manual_runs, best_item_runs) {
            (Some((m_vec, m_ts)), Some((i_vec, i_ts))) => {
                let m_wins = match compare_opt_guard_ts(m_ts.as_deref(), i_ts.as_deref()) {
                    Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal) => true,
                    Some(std::cmp::Ordering::Less) => false,
                    None => m_ts.is_some() || i_ts.is_none(),
                };
                if m_wins { Ok(m_vec) } else { Ok(i_vec) }
            }
            (Some((m_vec, _)), None) => Ok(m_vec),
            (None, Some((i_vec, _))) => Ok(i_vec),
            (None, None) => Ok(vec![]),
        }
    }

    /// Preserves the most recent non-empty item guard evidence onto `workspaces.latest_manual_guard_runs_json`
    /// so subsequent `SESSION_IDLE -> RUNNING` (or `FAILED` item reuse) transitions do not cause
    /// `list_latest_workspace_guard_runs` to silently fall back to an older completed item.
    pub(crate) async fn preserve_workspace_latest_guard_runs_if_newer_tx(
        tx: &mut Transaction<'_, Sqlite>,
        workspace_id: &str,
        guard_runs_json: Option<&str>,
        observed_at: Option<&str>,
        allow_equal: bool,
    ) -> TaskFlowResult<()> {
        let Some(raw) = guard_runs_json.map(str::trim).filter(|s| !s.is_empty()) else {
            return Ok(());
        };
        let Ok(runs) = serde_json::from_str::<Vec<GuardRunEvidence>>(raw) else {
            return Ok(());
        };
        if runs.is_empty() {
            return Ok(());
        }
        let obs_ts = max_guard_executed_at(&runs)
            .or_else(|| {
                observed_at
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
            })
            .unwrap_or_else(now_utc_str);
        let cur_row: Option<(String, Option<String>)> = sqlx::query_as(
            r#"
            SELECT latest_manual_guard_runs_json, latest_manual_guard_runs_at
            FROM workspaces
            WHERE workspace_id = ?
            "#,
        )
        .bind(workspace_id)
        .fetch_optional(&mut **tx)
        .await
        .map_err(db_err)?;
        let Some((cur_raw, cur_ts)) = cur_row else {
            return Ok(());
        };
        let cur_runs = serde_json::from_str::<Vec<GuardRunEvidence>>(&cur_raw)
            .ok()
            .filter(|v| !v.is_empty());
        let has_existing = cur_runs.is_some();
        let cur_eff_ts = max_opt_guard_ts(
            cur_ts.as_deref(),
            cur_runs
                .as_deref()
                .and_then(max_guard_executed_at)
                .as_deref(),
        );
        let should_write = if !has_existing {
            true
        } else {
            match cur_eff_ts.as_deref() {
                None => true,
                Some(cur_s) => match compare_guard_ts(&obs_ts, cur_s) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Equal => allow_equal,
                    std::cmp::Ordering::Less => false,
                },
            }
        };
        if should_write {
            let normalized_json = serde_json::to_string(&runs).map_err(|e| {
                TaskFlowError::Internal(format!("serialize preserved guard_runs: {e}"))
            })?;
            sqlx::query(
                r#"
                UPDATE workspaces
                SET latest_manual_guard_runs_json = ?,
                    latest_manual_guard_runs_at = ?
                WHERE workspace_id = ?
                "#,
            )
            .bind(&normalized_json)
            .bind(&obs_ts)
            .bind(workspace_id)
            .execute(&mut **tx)
            .await
            .map_err(db_err)?;
        }
        Ok(())
    }

    pub async fn list_latest_workspace_guard_runs(
        &self,
        workspace_id: &str,
    ) -> TaskFlowResult<Vec<GuardRunEvidence>> {
        let mut conn = self.begin_read().await?;
        Self::list_latest_workspace_guard_runs_tx(&mut conn, workspace_id).await
    }
}

fn compare_guard_ts(cand: &str, cur: &str) -> std::cmp::Ordering {
    let cand_t = cand.trim();
    let cur_t = cur.trim();
    match (parse_utc(cand_t), parse_utc(cur_t)) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => std::cmp::Ordering::Greater,
        (None, Some(_)) => std::cmp::Ordering::Less,
        (None, None) => cand_t.cmp(cur_t),
    }
}

fn max_opt_guard_ts(a: Option<&str>, b: Option<&str>) -> Option<String> {
    let a_clean = a.map(str::trim).filter(|s| !s.is_empty());
    let b_clean = b.map(str::trim).filter(|s| !s.is_empty());
    match (a_clean, b_clean) {
        (Some(sa), Some(sb)) => match compare_guard_ts(sa, sb) {
            std::cmp::Ordering::Less => Some(sb.to_string()),
            _ => Some(sa.to_string()),
        },
        (Some(sa), None) => Some(sa.to_string()),
        (None, Some(sb)) => Some(sb.to_string()),
        (None, None) => None,
    }
}

fn compare_opt_guard_ts(a: Option<&str>, b: Option<&str>) -> Option<std::cmp::Ordering> {
    let a_clean = a.map(str::trim).filter(|s| !s.is_empty());
    let b_clean = b.map(str::trim).filter(|s| !s.is_empty());
    match (a_clean, b_clean) {
        (Some(sa), Some(sb)) => Some(compare_guard_ts(sa, sb)),
        _ => None,
    }
}

fn max_guard_executed_at(runs: &[GuardRunEvidence]) -> Option<String> {
    let mut best: Option<String> = None;
    for r in runs {
        let ts = r.executed_at.trim();
        if ts.is_empty() {
            continue;
        }
        best = max_opt_guard_ts(best.as_deref(), Some(ts));
    }
    best
}

fn compile_from_join_rows(
    workspace_id: &str,
    policy_rev: i64,
    rows: Vec<WorkspaceBindingJoinRow>,
    auto_review_override: Option<&WorkspaceAutoReviewOverride>,
    pds_enabled: bool,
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
        let guard_overrides: Vec<WorkspaceGuardRuleOverride> =
            serde_json::from_str(&row.guard_overrides_json).unwrap_or_default();
        let extra_guard_rules: Vec<GovernanceGuardRule> =
            serde_json::from_str(&row.extra_guard_rules_json).unwrap_or_default();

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
                auto_attach_rules: None,
            },
            resolved_revision: effective_revision,
            resolved_spec,
            version_mode: mode,
            pinned_revision: row.pinned_revision,
            sort_order: row.sort_order,
            disabled_guard_rule_ids,
            extra_charter_rules,
            guard_overrides,
            extra_guard_rules,
        });
    }

    Ok(compile_effective_governance_policy_with_workspace_context(
        workspace_id,
        policy_rev,
        &resolved_inputs,
        auto_review_override,
        pds_enabled,
    ))
}

#[derive(Debug, Clone)]
pub struct AtomicGovernanceActionOutcome {
    pub applied_kind: String,
    pub summary: String,
    pub changed: bool,
    pub governance: WorkspaceGovernanceResponse,
    pub workspace: Workspace,
    pub warnings: Vec<String>,
}

fn strip_workspace_profile_prefix(raw: &str) -> &str {
    let trimmed = raw.trim();
    let without_prefix = if trimmed
        .as_bytes()
        .get(..10)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"workspace:"))
    {
        trimmed[10..].trim()
    } else {
        trimmed
    };
    if let Some((base, suffix)) = without_prefix.rsplit_once('@')
        && suffix.len() > 3
        && suffix
            .as_bytes()
            .get(..3)
            .is_some_and(|p| p.eq_ignore_ascii_case(b"rev"))
        && suffix.as_bytes()[3..].iter().all(u8::is_ascii_digit)
    {
        let clean_base = base.trim();
        if !clean_base.is_empty() {
            return clean_base;
        }
    }
    without_prefix
}

fn binding_view_to_input(v: &WorkspaceGovernanceBindingView) -> WorkspaceGovernanceBindingInput {
    WorkspaceGovernanceBindingInput {
        profile_id: v.profile_id.clone(),
        version_mode: v.version_mode,
        pinned_revision: v.pinned_revision,
        enabled: v.enabled,
        disabled_guard_rule_ids: v.disabled_guard_rule_ids.clone(),
        extra_charter_rules: v.extra_charter_rules.clone(),
        guard_overrides: v.guard_overrides.clone(),
        extra_guard_rules: v.extra_guard_rules.clone(),
        sort_order: v.sort_order,
    }
}

fn binding_matches_target(b: &WorkspaceGovernanceBindingView, target_raw: &str) -> bool {
    let t = strip_workspace_profile_prefix(target_raw);
    !t.is_empty() && (b.profile_id == t || b.profile_slug.eq_ignore_ascii_case(t))
}

fn binding_owns_rule(b: &WorkspaceGovernanceBindingView, rid_low: &str) -> bool {
    b.available_guard_rules
        .iter()
        .any(|r| r.rule_id.eq_ignore_ascii_case(rid_low))
        || b.extra_guard_rules
            .iter()
            .any(|r| r.rule_id.eq_ignore_ascii_case(rid_low))
        || b.guard_overrides
            .iter()
            .any(|ov| ov.rule_id.eq_ignore_ascii_case(rid_low))
}

fn find_binding_index(
    bindings: &[WorkspaceGovernanceBindingView],
    target_profile_id: Option<&str>,
    rule_id_low: Option<&str>,
) -> Option<usize> {
    let target = target_profile_id
        .map(strip_workspace_profile_prefix)
        .filter(|s| !s.is_empty());
    if let Some(rid_low) = rule_id_low.filter(|s| !s.is_empty()) {
        if let Some(t) = target
            && let Some(idx) = bindings
                .iter()
                .position(|b| binding_matches_target(b, t) && binding_owns_rule(b, rid_low))
        {
            return Some(idx);
        }
        return bindings.iter().position(|b| binding_owns_rule(b, rid_low));
    }
    target.and_then(|t| bindings.iter().position(|b| binding_matches_target(b, t)))
}

fn parse_guard_enforcement_mode(raw: &str) -> TaskFlowResult<GuardEnforcementMode> {
    GuardEnforcementMode::parse(raw).ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!(
            "invalid guard enforcement '{}' (expected REQUIRED or ADVISORY)",
            raw.trim()
        ))
    })
}

fn parse_guard_cwd_scope(raw: &str) -> TaskFlowResult<GuardCwdScope> {
    GuardCwdScope::parse(raw).ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!(
            "invalid guard cwd_scope '{}' (expected DATA_REPO, DATA_ROOT, or WORKSPACE)",
            raw.trim()
        ))
    })
}

fn parse_string_list_value(val: &Value, field: &str) -> TaskFlowResult<Vec<String>> {
    let arr = val.as_array().ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!(
            "suggested_patch.{field} must be an array of strings"
        ))
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let s = item.as_str().ok_or_else(|| {
            TaskFlowError::InvalidRequest(format!(
                "suggested_patch.{field} must contain only strings"
            ))
        })?;
        let trimmed = s.trim();
        if !trimmed.is_empty() {
            out.push(trimmed.to_string());
        }
    }
    Ok(out)
}

fn parse_opt_trimmed_str(
    obj: &serde_json::Map<String, Value>,
    key: &str,
) -> Option<Option<String>> {
    let val = obj.get(key)?;
    if val.is_null() {
        return Some(None);
    }
    val.as_str().map(|s| {
        let t = s.trim();
        if t.is_empty() {
            None
        } else {
            Some(t.to_string())
        }
    })
}

fn normalize_guard_action_rule_id(raw: &str) -> Option<String> {
    let norm = raw.trim().replace('_', "-").to_ascii_lowercase();
    (!norm.is_empty()).then_some(norm)
}

fn unwrap_guard_patch_object(
    patch: &serde_json::Map<String, Value>,
) -> &serde_json::Map<String, Value> {
    const GUARD_KEYS: &[&str] = &[
        "command",
        "enforcement",
        "auto_run",
        "repo_selector",
        "file_globs",
        "globs",
        "repo_marker_files",
        "markers",
        "cwd_scope",
        "timeout_secs",
        "platforms",
        "required_tools",
    ];
    if GUARD_KEYS.iter().any(|k| patch.contains_key(*k)) {
        return patch;
    }
    for nested_key in ["rule", "guard_rule"] {
        if let Some(sub) = patch.get(nested_key).and_then(Value::as_object)
            && GUARD_KEYS.iter().any(|k| sub.contains_key(*k))
        {
            return sub;
        }
    }
    patch
}

fn canonicalize_guard_patch_map(
    raw: &serde_json::Map<String, Value>,
) -> serde_json::Map<String, Value> {
    let mut out = raw.clone();
    for (alias, canonical) in [("globs", "file_globs"), ("markers", "repo_marker_files")] {
        if let Some(alias_val) = out.remove(alias)
            && !out.contains_key(canonical)
        {
            out.insert(canonical.to_string(), alias_val);
        }
    }
    out
}

fn collect_unsupported_patch_keys(
    patch: &serde_json::Map<String, Value>,
    allowed: &[&str],
) -> Vec<String> {
    let mut unknown: Vec<String> = patch
        .keys()
        .filter(|k| !allowed.contains(&k.as_str()))
        .cloned()
        .collect();
    unknown.sort();
    unknown
}

fn parse_guard_timeout_secs_field(
    patch: &serde_json::Map<String, Value>,
) -> TaskFlowResult<Option<Option<u64>>> {
    let parsed = parse_u64_field(patch, "timeout_secs")?;
    if let Some(Some(ts)) = parsed
        && !(taskflow_proto::GOVERNANCE_MIN_TIMEOUT_SECS
            ..=taskflow_proto::GOVERNANCE_MAX_TIMEOUT_SECS)
            .contains(&ts)
    {
        return Err(TaskFlowError::InvalidRequest(format!(
            "suggested_patch.timeout_secs value {ts} out of range ({}..={})",
            taskflow_proto::GOVERNANCE_MIN_TIMEOUT_SECS,
            taskflow_proto::GOVERNANCE_MAX_TIMEOUT_SECS
        )));
    }
    Ok(parsed)
}

fn merge_guard_rule_override(
    ov: &mut WorkspaceGuardRuleOverride,
    raw_patch: &serde_json::Map<String, Value>,
    warnings: &mut Vec<String>,
) -> TaskFlowResult<bool> {
    const ALLOWED_KEYS: &[&str] = &[
        "rule_id",
        "profile_id",
        "slug",
        "enforcement",
        "auto_run",
        "repo_selector",
        "command",
        "file_globs",
        "repo_marker_files",
        "timeout_secs",
    ];
    let patch = canonicalize_guard_patch_map(raw_patch);
    let unknown = collect_unsupported_patch_keys(&patch, ALLOWED_KEYS);
    if !unknown.is_empty() {
        let mut msg = format!(
            "OVERRIDE_GUARD 已忽略共享规则覆盖不支持的字段: {}",
            unknown.join(", ")
        );
        if unknown.iter().any(|k| k.eq_ignore_ascii_case("cwd_scope")) {
            msg.push_str("（cwd_scope 仅工作区私有门禁支持原地修改）");
        }
        warnings.push(msg);
    }
    let mut touched = false;
    if let Some(val) = patch.get("enforcement") {
        if val.is_null() {
            ov.enforcement = None;
        } else {
            let raw = val.as_str().ok_or_else(|| {
                TaskFlowError::InvalidRequest(
                    "suggested_patch.enforcement must be a string or null".into(),
                )
            })?;
            ov.enforcement = Some(parse_guard_enforcement_mode(raw)?);
        }
        touched = true;
    }
    if let Some(val) = patch.get("auto_run") {
        if val.is_null() {
            ov.auto_run = None;
        } else {
            let flag = val.as_bool().ok_or_else(|| {
                TaskFlowError::InvalidRequest(
                    "suggested_patch.auto_run must be a boolean or null".into(),
                )
            })?;
            ov.auto_run = Some(flag);
        }
        touched = true;
    }
    if let Some(val) = patch.get("repo_selector") {
        ov.repo_selector = taskflow_proto::normalize_repo_selector_json_value(val)
            .map_err(TaskFlowError::InvalidRequest)?;
        touched = true;
    }
    if let Some(opt_cmd) = parse_opt_trimmed_str(&patch, "command") {
        ov.command = opt_cmd;
        touched = true;
    } else if patch.contains_key("command") {
        return Err(TaskFlowError::InvalidRequest(
            "suggested_patch.command must be a string or null".into(),
        ));
    }
    if let Some(val) = patch.get("file_globs") {
        ov.file_globs = if val.is_null() {
            None
        } else {
            Some(parse_string_list_value(val, "file_globs")?)
        };
        touched = true;
    }
    if let Some(val) = patch.get("repo_marker_files") {
        ov.repo_marker_files = if val.is_null() {
            None
        } else {
            Some(parse_string_list_value(val, "repo_marker_files")?)
        };
        touched = true;
    }
    if let Some(ts_opt) = parse_guard_timeout_secs_field(&patch)? {
        ov.timeout_secs = ts_opt;
        touched = true;
    }
    Ok(touched)
}

fn merge_extra_guard_rule_in_place(
    rule: &mut GovernanceGuardRule,
    raw_patch: &serde_json::Map<String, Value>,
    warnings: &mut Vec<String>,
) -> TaskFlowResult<bool> {
    const ALLOWED_KEYS: &[&str] = &[
        "rule_id",
        "profile_id",
        "slug",
        "enforcement",
        "auto_run",
        "cwd_scope",
        "repo_selector",
        "command",
        "file_globs",
        "repo_marker_files",
        "timeout_secs",
    ];
    let patch = canonicalize_guard_patch_map(raw_patch);
    let unknown = collect_unsupported_patch_keys(&patch, ALLOWED_KEYS);
    if !unknown.is_empty() {
        warnings.push(format!(
            "OVERRIDE_GUARD 已忽略私有门禁不支持的字段: {}",
            unknown.join(", ")
        ));
    }
    let mut touched = false;
    if let Some(val) = patch.get("enforcement")
        && !val.is_null()
    {
        let raw = val.as_str().ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.enforcement must be a string".into())
        })?;
        rule.enforcement = parse_guard_enforcement_mode(raw)?;
        touched = true;
    }
    if let Some(val) = patch.get("auto_run")
        && !val.is_null()
    {
        let flag = val.as_bool().ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.auto_run must be a boolean".into())
        })?;
        rule.auto_run = flag;
        touched = true;
    }
    if let Some(val) = patch.get("repo_selector") {
        rule.repo_selector = taskflow_proto::normalize_repo_selector_json_value(val)
            .map_err(TaskFlowError::InvalidRequest)?;
        touched = true;
    }
    if let Some(opt_cmd) = parse_opt_trimmed_str(&patch, "command") {
        let cmd = opt_cmd.ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.command cannot be empty".into())
        })?;
        rule.command = cmd;
        touched = true;
    } else if patch.contains_key("command") {
        return Err(TaskFlowError::InvalidRequest(
            "suggested_patch.command must be a non-empty string".into(),
        ));
    }
    if let Some(val) = patch.get("file_globs") {
        rule.file_globs = if val.is_null() {
            Vec::new()
        } else {
            parse_string_list_value(val, "file_globs")?
        };
        touched = true;
    }
    if let Some(val) = patch.get("cwd_scope")
        && !val.is_null()
    {
        let raw = val.as_str().ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.cwd_scope must be a string".into())
        })?;
        rule.cwd_scope = parse_guard_cwd_scope(raw)?;
        touched = true;
    }
    if let Some(val) = patch.get("repo_marker_files") {
        rule.repo_marker_files = if val.is_null() {
            Vec::new()
        } else {
            parse_string_list_value(val, "repo_marker_files")?
        };
        touched = true;
    }
    if let Some(Some(ts)) = parse_guard_timeout_secs_field(&patch)? {
        rule.timeout_secs = ts;
        touched = true;
    }
    Ok(touched)
}

fn apply_default_stack_filters_for_data_repo_guard(rule: &mut GovernanceGuardRule) {
    if rule.cwd_scope != GuardCwdScope::DataRepo {
        return;
    }
    if rule.repo_marker_files.is_empty() {
        let markers = taskflow_proto::infer_implicit_stack_markers_for_command(&rule.command);
        if !markers.is_empty() {
            rule.repo_marker_files = markers.iter().map(|s| (*s).to_string()).collect();
        }
    }
    let has_selector = rule
        .repo_selector
        .as_deref()
        .map(str::trim)
        .is_some_and(|s| !s.is_empty() && s != "*");
    if rule.file_globs.is_empty() && !has_selector {
        let globs = taskflow_proto::infer_default_stack_globs_for_command(&rule.command);
        if !globs.is_empty() {
            rule.file_globs = globs.iter().map(|s| (*s).to_string()).collect();
        }
    }
}

fn parse_guard_rule_from_patch(
    rule_id_fallback: Option<&str>,
    patch: Option<&Value>,
    warnings: &mut Vec<String>,
) -> TaskFlowResult<GovernanceGuardRule> {
    const ALLOWED_KEYS: &[&str] = &[
        "rule_id",
        "name",
        "file_globs",
        "cwd_scope",
        "repo_selector",
        "repo_marker_files",
        "command",
        "enforcement",
        "auto_run",
        "timeout_secs",
        "platforms",
        "required_tools",
        "profile_id",
        "slug",
    ];
    let raw_obj = patch.and_then(Value::as_object).cloned().ok_or_else(|| {
        TaskFlowError::InvalidRequest("ADD_GUARD_RULE requires suggested_patch JSON object".into())
    })?;
    let outer_rule_id = raw_obj
        .get("rule_id")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);
    let unwrapped = if !raw_obj.contains_key("command") {
        raw_obj
            .get("rule")
            .or_else(|| raw_obj.get("guard_rule"))
            .and_then(Value::as_object)
            .filter(|sub| sub.contains_key("command"))
            .cloned()
            .unwrap_or(raw_obj)
    } else {
        raw_obj
    };
    let mut obj = canonicalize_guard_patch_map(&unwrapped);
    let unknown = collect_unsupported_patch_keys(&obj, ALLOWED_KEYS);
    if !unknown.is_empty() {
        warnings.push(format!(
            "ADD_GUARD_RULE 已忽略不支持的字段: {}",
            unknown.join(", ")
        ));
    }
    let rule_id_missing_or_blank = match obj.get("rule_id") {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.trim().is_empty(),
        Some(_) => {
            return Err(TaskFlowError::InvalidRequest(
                "ADD_GUARD_RULE rule_id must be a string".into(),
            ));
        }
    };
    if rule_id_missing_or_blank
        && let Some(rid) = outer_rule_id
            .as_deref()
            .or(rule_id_fallback)
            .map(str::trim)
            .filter(|s| !s.is_empty())
    {
        obj.insert("rule_id".into(), Value::String(rid.to_string()));
    }
    let rid_str = obj
        .get("rule_id")
        .and_then(Value::as_str)
        .and_then(normalize_guard_action_rule_id)
        .ok_or_else(|| {
            TaskFlowError::InvalidRequest("ADD_GUARD_RULE requires non-empty rule_id".into())
        })?;
    obj.insert("rule_id".into(), Value::String(rid_str.clone()));
    let name_missing_or_blank = match obj.get("name") {
        None | Some(Value::Null) => true,
        Some(Value::String(s)) => s.trim().is_empty(),
        Some(_) => false,
    };
    if name_missing_or_blank {
        obj.insert("name".into(), Value::String(rid_str));
    }
    // Strip nulls on non-Option #[serde(default)] fields so defaults apply cleanly.
    for key in [
        "file_globs",
        "cwd_scope",
        "repo_marker_files",
        "enforcement",
        "auto_run",
        "timeout_secs",
        "platforms",
        "required_tools",
    ] {
        if obj.get(key).is_some_and(Value::is_null) {
            obj.remove(key);
        }
    }
    // Omit forced cwd_scope insertion so GovernanceGuardRule inherits default_guard_cwd() == DATA_REPO.
    if let Some(val) = obj.get("enforcement").cloned() {
        let raw = val.as_str().ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.enforcement must be a string".into())
        })?;
        if raw.trim().is_empty() {
            obj.remove("enforcement");
        } else {
            let norm = parse_guard_enforcement_mode(raw)?;
            obj.insert("enforcement".into(), Value::String(norm.as_str().into()));
        }
    }
    if let Some(val) = obj.get("cwd_scope").cloned() {
        let raw = val.as_str().ok_or_else(|| {
            TaskFlowError::InvalidRequest("suggested_patch.cwd_scope must be a string".into())
        })?;
        if raw.trim().is_empty() {
            obj.remove("cwd_scope");
        } else {
            let norm = parse_guard_cwd_scope(raw)?;
            obj.insert("cwd_scope".into(), Value::String(norm.as_str().into()));
        }
    }
    if let Some(val) = obj.get("repo_selector").cloned() {
        match taskflow_proto::normalize_repo_selector_json_value(&val)
            .map_err(TaskFlowError::InvalidRequest)?
        {
            Some(sel) => {
                obj.insert("repo_selector".into(), Value::String(sel));
            }
            None => {
                obj.remove("repo_selector");
            }
        }
    }
    let mut rule: GovernanceGuardRule =
        serde_json::from_value(Value::Object(obj)).map_err(|err| {
            TaskFlowError::InvalidRequest(format!("invalid ADD_GUARD_RULE suggested_patch: {err}"))
        })?;
    apply_default_stack_filters_for_data_repo_guard(&mut rule);
    normalize_guard_rule(&mut rule);
    validate_guard_rule(&rule).map_err(TaskFlowError::InvalidRequest)?;
    Ok(rule)
}

fn parse_u8_field(
    patch: &serde_json::Map<String, Value>,
    key: &str,
) -> TaskFlowResult<Option<Option<u8>>> {
    let Some(val) = patch.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(Some(None));
    }
    let num = val.as_u64().ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!("suggested_patch.{key} must be an integer or null"))
    })?;
    let cast = u8::try_from(num).map_err(|_| {
        TaskFlowError::InvalidRequest(format!("suggested_patch.{key} value {num} out of u8 range"))
    })?;
    Ok(Some(Some(cast)))
}

fn parse_u32_field(
    patch: &serde_json::Map<String, Value>,
    key: &str,
) -> TaskFlowResult<Option<Option<u32>>> {
    let Some(val) = patch.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(Some(None));
    }
    let num = val.as_u64().ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!("suggested_patch.{key} must be an integer or null"))
    })?;
    let cast = u32::try_from(num).map_err(|_| {
        TaskFlowError::InvalidRequest(format!(
            "suggested_patch.{key} value {num} out of u32 range"
        ))
    })?;
    Ok(Some(Some(cast)))
}

fn parse_u64_field(
    patch: &serde_json::Map<String, Value>,
    key: &str,
) -> TaskFlowResult<Option<Option<u64>>> {
    let Some(val) = patch.get(key) else {
        return Ok(None);
    };
    if val.is_null() {
        return Ok(Some(None));
    }
    let num = val.as_u64().ok_or_else(|| {
        TaskFlowError::InvalidRequest(format!("suggested_patch.{key} must be an integer or null"))
    })?;
    Ok(Some(Some(num)))
}

fn build_binding_views_from_rows(
    rows: &[WorkspaceBindingJoinRow],
) -> Vec<WorkspaceGovernanceBindingView> {
    let mut binding_views = Vec::with_capacity(rows.len());
    for row in rows {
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
        let update_available = mode == GovernanceVersionMode::PinnedRevision
            && effective_revision < row.profile_latest_revision;
        let disabled_guard_rule_ids: Vec<String> =
            serde_json::from_str(&row.disabled_guard_rule_ids_json).unwrap_or_default();
        let extra_charter_rules: Vec<String> =
            serde_json::from_str(&row.extra_charter_rules_json).unwrap_or_default();
        let guard_overrides: Vec<WorkspaceGuardRuleOverride> =
            serde_json::from_str(&row.guard_overrides_json).unwrap_or_default();
        let extra_guard_rules: Vec<GovernanceGuardRule> =
            serde_json::from_str(&row.extra_guard_rules_json).unwrap_or_default();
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
                repo_selector: r.repo_selector.clone(),
                repo_marker_files: r.repo_marker_files.clone(),
                required_tools: r.required_tools.clone(),
            })
            .collect();
        binding_views.push(WorkspaceGovernanceBindingView {
            binding_id: row.binding_id.clone(),
            workspace_id: row.workspace_id.clone(),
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
            disabled_guard_rule_ids,
            extra_charter_rules,
            guard_overrides,
            extra_guard_rules,
            available_guard_rules,
            sort_order: row.sort_order,
            created_at: row.created_at.clone(),
            updated_at: row.updated_at.clone(),
        });
    }
    binding_views
}

impl TaskFlowRepo {
    pub async fn apply_workspace_governance_action_atomic(
        &self,
        workspace_id: &str,
        req: &ApplyWorkspaceGovernanceActionRequest,
    ) -> TaskFlowResult<AtomicGovernanceActionOutcome> {
        let kind = req.kind.trim().to_ascii_uppercase();
        let patch_obj = req.suggested_patch.as_ref().and_then(Value::as_object);
        let target_from_req_or_patch = req
            .target_profile_id
            .as_deref()
            .map(strip_workspace_profile_prefix)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                patch_obj.and_then(|o| {
                    o.get("profile_id")
                        .or_else(|| o.get("slug"))
                        .and_then(Value::as_str)
                        .map(strip_workspace_profile_prefix)
                        .filter(|s| !s.is_empty())
                })
            })
            .map(str::to_string);
        let rule_id_low = req
            .rule_id
            .as_deref()
            .and_then(normalize_guard_action_rule_id)
            .or_else(|| {
                patch_obj.and_then(|o| {
                    o.get("rule_id")
                        .and_then(Value::as_str)
                        .and_then(normalize_guard_action_rule_id)
                        .or_else(|| {
                            unwrap_guard_patch_object(o)
                                .get("rule_id")
                                .and_then(Value::as_str)
                                .and_then(normalize_guard_action_rule_id)
                        })
                })
            });

        let mut tx = self.begin_write().await?;
        let now = now_utc_str();
        let mut warnings = Vec::new();

        if kind == "REVIEW_POLICY_TUNE" {
            const ALLOWED_REVIEW_TUNE_KEYS: &[&str] = &[
                "auto_review_mode",
                "auto_remediate_mode",
                "review_agent_profile",
                "review_llm_endpoint_resource_id",
                "review_model",
                "review_thought_level",
                "max_review_fix_rounds",
                "max_total_auto_rounds",
                "diff_lines_threshold",
                "diff_files_threshold",
                "review_cycle_soft_timeout_secs",
                "profile_id",
                "slug",
            ];
            let patch = patch_obj.ok_or_else(|| {
                TaskFlowError::InvalidRequest(
                    "REVIEW_POLICY_TUNE requires suggested_patch JSON object".into(),
                )
            })?;
            let unknown = collect_unsupported_patch_keys(patch, ALLOWED_REVIEW_TUNE_KEYS);
            if !unknown.is_empty() {
                warnings.push(format!(
                    "REVIEW_POLICY_TUNE 已忽略不支持的字段: {}",
                    unknown.join(", ")
                ));
            }
            let ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
            let prev_ep = ws
                .auto_review_override
                .as_ref()
                .and_then(|o| o.review_llm_endpoint_resource_id.clone());
            let prev_json = ws.auto_review_override.as_ref().and_then(|ov| {
                let norm = ov.normalized();
                (!norm.is_empty())
                    .then(|| serde_json::to_string(&norm).ok())
                    .flatten()
            });
            let mut ov = ws.auto_review_override.unwrap_or_default();
            let mut touched = false;
            if let Some(val) = patch.get("auto_review_mode") {
                if val.is_null() {
                    ov.auto_review_mode = None;
                } else {
                    let raw = val.as_str().ok_or_else(|| {
                        TaskFlowError::InvalidRequest(
                            "suggested_patch.auto_review_mode must be a string or null".into(),
                        )
                    })?;
                    ov.auto_review_mode = Some(AutoReviewMode::parse(raw).ok_or_else(|| {
                        TaskFlowError::InvalidRequest(format!("invalid auto_review_mode '{raw}'"))
                    })?);
                }
                touched = true;
            }
            if let Some(val) = patch.get("auto_remediate_mode") {
                if val.is_null() {
                    ov.auto_remediate_mode = None;
                } else {
                    let raw = val.as_str().ok_or_else(|| {
                        TaskFlowError::InvalidRequest(
                            "suggested_patch.auto_remediate_mode must be a string or null".into(),
                        )
                    })?;
                    ov.auto_remediate_mode =
                        Some(AutoRemediateMode::parse(raw).ok_or_else(|| {
                            TaskFlowError::InvalidRequest(format!(
                                "invalid auto_remediate_mode '{raw}'"
                            ))
                        })?);
                }
                touched = true;
            }
            for (key, slot) in [
                ("review_agent_profile", &mut ov.review_agent_profile),
                (
                    "review_llm_endpoint_resource_id",
                    &mut ov.review_llm_endpoint_resource_id,
                ),
                ("review_model", &mut ov.review_model),
                ("review_thought_level", &mut ov.review_thought_level),
            ] {
                if let Some(opt_val) = parse_opt_trimmed_str(patch, key) {
                    *slot = opt_val;
                    touched = true;
                } else if patch.contains_key(key) {
                    return Err(TaskFlowError::InvalidRequest(format!(
                        "suggested_patch.{key} must be a string or null"
                    )));
                }
            }
            if let Some(v) = parse_u8_field(patch, "max_review_fix_rounds")? {
                ov.max_review_fix_rounds = v;
                touched = true;
            }
            if let Some(v) = parse_u8_field(patch, "max_total_auto_rounds")? {
                ov.max_total_auto_rounds = v;
                touched = true;
            }
            if let Some(v) = parse_u32_field(patch, "diff_lines_threshold")? {
                ov.diff_lines_threshold = v;
                touched = true;
            }
            if let Some(v) = parse_u32_field(patch, "diff_files_threshold")? {
                ov.diff_files_threshold = v;
                touched = true;
            }
            if let Some(v) = parse_u64_field(patch, "review_cycle_soft_timeout_secs")? {
                ov.review_cycle_soft_timeout_secs = v;
                touched = true;
            }
            if !touched {
                return Err(TaskFlowError::InvalidRequest(
                    "REVIEW_POLICY_TUNE suggested_patch must specify at least one supported review override field".into(),
                ));
            }
            ov.validate().map_err(TaskFlowError::InvalidRequest)?;
            let norm = ov.normalized();
            if let Some(ref rev_ep_id) = norm.review_llm_endpoint_resource_id {
                Self::validate_endpoint_resource_exists_tx(
                    &mut tx,
                    rev_ep_id,
                    "auto_review_override.review_llm_endpoint_resource_id",
                )
                .await?;
            }
            let next_json = (!norm.is_empty())
                .then(|| serde_json::to_string(&norm).ok())
                .flatten();
            let changed = next_json != prev_json;
            if changed {
                let (active_gov_count,): (i64,) = sqlx::query_as(
                    r#"
                    SELECT COUNT(1)
                    FROM workspace_governance_bindings b
                    JOIN governance_profiles p ON p.profile_id = b.profile_id
                    WHERE b.workspace_id = ? AND b.enabled != 0 AND p.enabled != 0
                    "#,
                )
                .bind(workspace_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(db_err)?;
                let next_rev = if active_gov_count > 0 {
                    ws.governance_policy_revision.max(0).saturating_add(1)
                } else {
                    ws.governance_policy_revision
                };
                sqlx::query(
                    r#"
                    UPDATE workspaces
                    SET auto_review_override_json = ?,
                        governance_policy_revision = ?,
                        last_harvest_audit_json = NULL,
                        last_harvest_audited_at = NULL,
                        updated_at = ?,
                        version = version + 1
                    WHERE workspace_id = ?
                    "#,
                )
                .bind(&next_json)
                .bind(next_rev)
                .bind(&now)
                .bind(workspace_id)
                .execute(&mut *tx)
                .await
                .map_err(db_err)?;
                if norm.review_llm_endpoint_resource_id != prev_ep {
                    self.recompute_workspace_digest_tx(&mut tx, workspace_id)
                        .await?;
                }
            }
            tx.commit().await.map_err(db_err)?;
            let governance = self.get_workspace_governance(workspace_id).await?;
            let workspace = self.get_workspace(workspace_id).await?;
            return Ok(AtomicGovernanceActionOutcome {
                applied_kind: kind,
                summary: if changed {
                    "已更新工作区自动评审覆盖策略".into()
                } else {
                    "工作区自动评审覆盖策略未变更".into()
                },
                changed,
                governance,
                workspace,
                warnings,
            });
        }

        let _ws = Self::get_workspace_tx(&mut tx, workspace_id).await?;
        let (_policy_rev, rows) =
            Self::load_workspace_governance_rows_tx(&mut tx, workspace_id).await?;
        let views = build_binding_views_from_rows(&rows);
        let mut inputs: Vec<WorkspaceGovernanceBindingInput> =
            views.iter().map(binding_view_to_input).collect();
        let mut changed = false;

        let summary = match kind.as_str() {
            "BIND_PROFILE" => {
                let target = target_from_req_or_patch.ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "BIND_PROFILE requires target_profile_id or slug".into(),
                    )
                })?;
                let profile = Self::fetch_profile_by_id_or_slug_tx(&mut tx, &target)
                    .await?
                    .ok_or_else(|| {
                        TaskFlowError::NotFound(format!("governance profile '{target}' not found"))
                    })?;
                if let Some(pos) = inputs
                    .iter()
                    .position(|b| b.profile_id == profile.profile_id)
                {
                    if !inputs[pos].enabled {
                        inputs[pos].enabled = true;
                        changed = true;
                        format!("已重新启用规程 {}", profile.slug)
                    } else {
                        format!("规程 {} 已绑定（无需重复操作）", profile.slug)
                    }
                } else {
                    inputs.push(WorkspaceGovernanceBindingInput {
                        profile_id: profile.profile_id.clone(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: Vec::new(),
                        extra_charter_rules: Vec::new(),
                        guard_overrides: Vec::new(),
                        extra_guard_rules: Vec::new(),
                        sort_order: inputs.len() as i32,
                    });
                    changed = true;
                    format!("已绑定规程 {}", profile.slug)
                }
            }
            "UNBIND_PROFILE" => {
                let target = target_from_req_or_patch.ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "UNBIND_PROFILE requires target_profile_id or slug".into(),
                    )
                })?;
                let resolved_id = Self::fetch_profile_by_id_or_slug_tx(&mut tx, &target)
                    .await?
                    .map(|p| p.profile_id);
                let before = inputs.len();
                inputs.retain(|b| {
                    let is_match = b.profile_id == target
                        || resolved_id
                            .as_deref()
                            .is_some_and(|pid| b.profile_id == pid)
                        || views.iter().any(|v| {
                            v.profile_id == b.profile_id && binding_matches_target(v, &target)
                        });
                    !is_match
                });
                if inputs.len() < before {
                    changed = true;
                    format!("已解绑规程 {target}")
                } else {
                    format!("规程 {target} 未绑定（无需解绑）")
                }
            }
            "OVERRIDE_GUARD" => {
                let rid_low = rule_id_low.ok_or_else(|| {
                    TaskFlowError::InvalidRequest("OVERRIDE_GUARD requires rule_id".into())
                })?;
                let idx =
                    find_binding_index(&views, target_from_req_or_patch.as_deref(), Some(&rid_low))
                        .ok_or_else(|| {
                            TaskFlowError::NotFound(format!(
                                "no workspace governance binding owns guard rule '{rid_low}'"
                            ))
                        })?;
                let patch = patch_obj.map(unwrap_guard_patch_object).ok_or_else(|| {
                    TaskFlowError::InvalidRequest(
                        "OVERRIDE_GUARD requires suggested_patch JSON object".into(),
                    )
                })?;
                let is_profile_rule = views[idx]
                    .available_guard_rules
                    .iter()
                    .any(|r| r.rule_id.eq_ignore_ascii_case(&rid_low));
                if is_profile_rule {
                    let overrides = &mut inputs[idx].guard_overrides;
                    let ov_pos = overrides
                        .iter()
                        .position(|o| o.rule_id.eq_ignore_ascii_case(&rid_low));
                    let mut next_ov = ov_pos.map(|p| overrides[p].clone()).unwrap_or_else(|| {
                        WorkspaceGuardRuleOverride {
                            rule_id: rid_low.clone(),
                            ..Default::default()
                        }
                    });
                    next_ov.rule_id = rid_low.clone();
                    let before_ov = next_ov.clone();
                    if !merge_guard_rule_override(&mut next_ov, patch, &mut warnings)? {
                        return Err(TaskFlowError::InvalidRequest(
                            "OVERRIDE_GUARD suggested_patch must specify at least one supported field (enforcement, auto_run, repo_selector, command, file_globs, repo_marker_files, timeout_secs)".into(),
                        ));
                    }
                    if next_ov != before_ov || ov_pos.is_none() {
                        if let Some(p) = ov_pos {
                            overrides[p] = next_ov;
                        } else {
                            overrides.push(next_ov);
                        }
                        changed = true;
                    }
                    format!("已应用门禁 `{rid_low}` 的工作区覆盖设置")
                } else if let Some(epos) = inputs[idx]
                    .extra_guard_rules
                    .iter()
                    .position(|r| r.rule_id.eq_ignore_ascii_case(&rid_low))
                {
                    let before_rule = inputs[idx].extra_guard_rules[epos].clone();
                    let mut next_rule = before_rule.clone();
                    if !merge_extra_guard_rule_in_place(&mut next_rule, patch, &mut warnings)? {
                        return Err(TaskFlowError::InvalidRequest(
                            "OVERRIDE_GUARD suggested_patch must specify at least one supported field (enforcement, auto_run, cwd_scope, repo_selector, command, file_globs, repo_marker_files, timeout_secs)".into(),
                        ));
                    }
                    normalize_guard_rule(&mut next_rule);
                    validate_guard_rule(&next_rule).map_err(TaskFlowError::InvalidRequest)?;
                    if next_rule != before_rule {
                        inputs[idx].extra_guard_rules[epos] = next_rule;
                        changed = true;
                    }
                    format!("已原地更新工作区补充门禁 `{rid_low}`")
                } else {
                    return Err(TaskFlowError::NotFound(format!(
                        "guard rule '{rid_low}' not found in binding '{}'",
                        views[idx].profile_slug
                    )));
                }
            }
            "DISABLE_GUARD_RULE" => {
                let rid_low = rule_id_low.ok_or_else(|| {
                    TaskFlowError::InvalidRequest("DISABLE_GUARD_RULE requires rule_id".into())
                })?;
                let idx =
                    find_binding_index(&views, target_from_req_or_patch.as_deref(), Some(&rid_low))
                        .ok_or_else(|| {
                            TaskFlowError::NotFound(format!(
                                "no workspace governance binding owns guard rule '{rid_low}'"
                            ))
                        })?;
                let is_profile_rule = views[idx]
                    .available_guard_rules
                    .iter()
                    .any(|r| r.rule_id.eq_ignore_ascii_case(&rid_low));
                if is_profile_rule {
                    if !inputs[idx]
                        .disabled_guard_rule_ids
                        .iter()
                        .any(|x| x.eq_ignore_ascii_case(&rid_low))
                    {
                        inputs[idx].disabled_guard_rule_ids.push(rid_low.clone());
                        changed = true;
                        format!("已在当前工作区停用门禁 `{rid_low}`")
                    } else {
                        format!("门禁 `{rid_low}` 已处于停用状态")
                    }
                } else if let Some(epos) = inputs[idx]
                    .extra_guard_rules
                    .iter()
                    .position(|r| r.rule_id.eq_ignore_ascii_case(&rid_low))
                {
                    inputs[idx].extra_guard_rules.remove(epos);
                    changed = true;
                    format!("已从工作区补充门禁中移除 `{rid_low}`")
                } else {
                    return Err(TaskFlowError::NotFound(format!(
                        "guard rule '{rid_low}' not found in binding '{}'",
                        views[idx].profile_slug
                    )));
                }
            }
            "ADD_GUARD_RULE" => {
                let rule = parse_guard_rule_from_patch(
                    rule_id_low.as_deref(),
                    req.suggested_patch.as_ref(),
                    &mut warnings,
                )?;
                let is_multi_repo_ws = _ws
                    .process_data_store
                    .as_ref()
                    .is_some_and(|p| p.enabled && p.is_multi_repo());
                let selector_blank = rule
                    .repo_selector
                    .as_deref()
                    .map(str::trim)
                    .is_none_or(|s| s.is_empty() || s == "*");
                if is_multi_repo_ws
                    && rule.cwd_scope == GuardCwdScope::DataRepo
                    && selector_blank
                    && rule.file_globs.is_empty()
                    && rule.repo_marker_files.is_empty()
                {
                    warnings.push(format!(
                        "门禁 `{}` 在多仓工作区未配置 repo_selector / file_globs / repo_marker_files，可能会向全部可写子仓扇出执行",
                        rule.rule_id
                    ));
                }
                let idx = if let Some(ref target) = target_from_req_or_patch {
                    find_binding_index(&views, Some(target), None).ok_or_else(|| {
                        TaskFlowError::NotFound(format!(
                            "workspace governance binding for profile '{target}' not found"
                        ))
                    })?
                } else {
                    inputs
                        .iter()
                        .position(|b| b.enabled)
                        .or_else(|| (!inputs.is_empty()).then_some(0))
                        .ok_or_else(|| {
                            TaskFlowError::InvalidRequest(
                                "ADD_GUARD_RULE requires at least one bound governance profile or target_profile_id".into(),
                            )
                        })?
                };
                let rid = rule.rule_id.clone();
                if let Some(pos) = inputs[idx]
                    .extra_guard_rules
                    .iter()
                    .position(|r| r.rule_id.eq_ignore_ascii_case(&rid))
                {
                    if inputs[idx].extra_guard_rules[pos] != rule {
                        inputs[idx].extra_guard_rules[pos] = rule;
                        changed = true;
                    }
                } else {
                    inputs[idx].extra_guard_rules.push(rule);
                    changed = true;
                }
                format!("已追加工作区补充门禁 `{rid}`")
            }
            other => {
                return Err(TaskFlowError::InvalidRequest(format!(
                    "unsupported governance action kind '{other}'"
                )));
            }
        };

        if changed {
            self.put_workspace_governance_bindings_in_tx(&mut tx, workspace_id, &inputs, &now)
                .await?;
            self.recompute_workspace_digest_tx(&mut tx, workspace_id)
                .await?;
        }
        tx.commit().await.map_err(db_err)?;
        let governance = self.get_workspace_governance(workspace_id).await?;
        let workspace = self.get_workspace(workspace_id).await?;
        Ok(AtomicGovernanceActionOutcome {
            applied_kind: kind,
            summary,
            changed,
            governance,
            workspace,
            warnings,
        })
    }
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
            default_acp_profile: None,
            acp_llm_endpoint_resource_id: None,
            acp_llm_extra_endpoint_resource_ids: vec![],
            default_acp_model: None,
            default_acp_thought_level: None,
            context_manifest: None,
            auto_review_override: None,
        }
    }

    #[tokio::test]
    async fn builtin_seed_preserves_edits_and_supports_pinned_vs_follow_latest() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let profiles = repo
            .list_governance_profiles(None, None, None)
            .await
            .unwrap();
        assert_eq!(profiles.len(), 4);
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
        assert!(
            profiles
                .iter()
                .any(|p| p.profile_id == "gov-node-web-project")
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
                    auto_attach_rules: None,
                    clear_auto_attach_rules: false,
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
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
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
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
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

    #[tokio::test]
    async fn hardening_covers_csp_seed_pinned_toggle_manual_guards_and_validation() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();

        // P0-1: Verify fe-csp-inline-scan uses backslash-free HTML-attribute scan & repairs legacy seed.
        let fe_prof = repo
            .get_governance_profile_detail("gov-frontend-web")
            .await
            .unwrap()
            .unwrap()
            .profile;
        let csp_rule = fe_prof
            .spec
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "fe-csp-inline-scan")
            .unwrap();
        assert!(!csp_rule.command.contains("\\\\bon"));
        assert!(csp_rule.command.contains("String.fromCharCode(9,10,13)"));
        assert!(
            fe_prof
                .spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );
        let rust_prof = repo
            .get_governance_profile_detail("gov-rust-workspace")
            .await
            .unwrap()
            .unwrap()
            .profile;
        assert!(
            rust_prof
                .spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );

        // Inject legacy broken regex & DataRoot cwd_scope into DB rows & verify seed_builtin_governance_profiles repairs both.
        let mut legacy_spec = fe_prof.spec.clone();
        for r in &mut legacy_spec.guard_rules {
            r.cwd_scope = GuardCwdScope::DataRoot;
        }
        legacy_spec.guard_rules[1].command =
            "node -e \"const re=new RegExp('\\\\bon[a-z]+\\\\s*=','i');\"".to_string();
        let legacy_json = serde_json::to_string(&legacy_spec).unwrap();
        sqlx::query(
            "UPDATE governance_profiles SET spec_json = ? WHERE profile_id = 'gov-frontend-web'",
        )
        .bind(&legacy_json)
        .execute(&repo.pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE governance_profile_revisions SET spec_json = ? WHERE profile_id = 'gov-frontend-web' AND revision = 1",
        )
        .bind(&legacy_json)
        .execute(&repo.pool)
        .await
        .unwrap();

        let mut legacy_rust_spec = rust_prof.spec.clone();
        for r in &mut legacy_rust_spec.guard_rules {
            r.cwd_scope = GuardCwdScope::DataRoot;
        }
        let legacy_rust_json = serde_json::to_string(&legacy_rust_spec).unwrap();
        sqlx::query(
            "UPDATE governance_profiles SET spec_json = ? WHERE profile_id = 'gov-rust-workspace'",
        )
        .bind(&legacy_rust_json)
        .execute(&repo.pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE governance_profile_revisions SET spec_json = ? WHERE profile_id = 'gov-rust-workspace' AND revision = 1",
        )
        .bind(&legacy_rust_json)
        .execute(&repo.pool)
        .await
        .unwrap();

        repo.seed_builtin_governance_profiles().await.unwrap();
        let repaired = repo
            .get_governance_profile_detail("gov-frontend-web")
            .await
            .unwrap()
            .unwrap()
            .profile;
        assert!(
            repaired.spec.guard_rules[1]
                .command
                .contains("String.fromCharCode(9,10,13)")
        );
        assert!(
            repaired
                .spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );
        let repaired_rust = repo
            .get_governance_profile_detail("gov-rust-workspace")
            .await
            .unwrap()
            .unwrap()
            .profile;
        assert!(
            repaired_rust
                .spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );
        let rev1_rust: (String,) = sqlx::query_as(
            "SELECT spec_json FROM governance_profile_revisions WHERE profile_id = 'gov-rust-workspace' AND revision = 1",
        )
        .fetch_one(&repo.pool)
        .await
        .unwrap();
        let rev1_rust_spec: GovernanceProfileSpec = serde_json::from_str(&rev1_rust.0).unwrap();
        assert!(
            rev1_rust_spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );

        // P2-2: Built-in profiles cannot be deleted even when unbound.
        assert!(matches!(
            repo.delete_governance_profile("gov-frontend-web")
                .await
                .unwrap(),
            DeleteGovernanceProfileOutcome::BuiltinProtected
        ));

        // Create a custom multi-revision profile with guard-a (rev 1) -> remove guard-a & add guard-b (rev 2).
        let custom = repo
            .create_governance_profile(CreateGovernanceProfileRequest {
                slug: "custom-stack".to_string(),
                name: "Custom Stack".to_string(),
                category: GovernanceProfileCategory::Stack,
                owner_group: "default".to_string(),
                tags: vec![],
                description: "custom".to_string(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    guard_rules: vec![GovernanceGuardRule {
                        rule_id: "guard-a".to_string(),
                        name: "Guard A".to_string(),
                        file_globs: vec![],
                        cwd_scope: GuardCwdScope::DataRoot,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "echo a".to_string(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec!["go".to_string()],
                        covers_rule_tags: Vec::new(),
                    }],
                    ..Default::default()
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();
        let (custom_v2, _, _) = repo
            .update_governance_profile(
                &custom.profile_id,
                UpdateGovernanceProfileRequest {
                    name: custom.name.clone(),
                    category: custom.category,
                    owner_group: custom.owner_group.clone(),
                    tags: vec![],
                    description: custom.description.clone(),
                    enabled: true,
                    spec: GovernanceProfileSpec {
                        guard_rules: vec![GovernanceGuardRule {
                            rule_id: "guard-b".to_string(),
                            name: "Guard B".to_string(),
                            file_globs: vec![],
                            cwd_scope: GuardCwdScope::DataRoot,
                            repo_selector: None,
                            repo_marker_files: vec![],
                            command: "echo b".to_string(),
                            enforcement: GuardEnforcementMode::Required,
                            auto_run: true,
                            timeout_secs: 60,
                            platforms: vec![],
                            required_tools: vec![],
                            covers_rule_tags: Vec::new(),
                        }],
                        ..Default::default()
                    },
                    change_note: "replace guard-a with guard-b".to_string(),
                    auto_sync: false,
                    auto_attach_rules: None,
                    clear_auto_attach_rules: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(custom_v2.revision, 2);

        // P2-1: PINNED_REVISION validates disabled_guard_rule_ids against pinned rev.1 (`guard-a`, not `guard-b`),
        // and preview rejects non-existent pinned revision & duplicate profiles.
        assert!(
            repo.preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
                workspace_id: None,
                bindings: vec![WorkspaceGovernanceBindingInput {
                    profile_id: custom.profile_id.clone(),
                    version_mode: GovernanceVersionMode::PinnedRevision,
                    pinned_revision: Some(999),
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                }],
            })
            .await
            .is_err()
        );
        assert!(
            repo.preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
                workspace_id: None,
                bindings: vec![
                    WorkspaceGovernanceBindingInput {
                        profile_id: custom.profile_id.clone(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    },
                    WorkspaceGovernanceBindingInput {
                        profile_id: custom.profile_id.clone(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 2,
                    },
                ],
            })
            .await
            .is_err()
        );

        let (ws, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-PIN-HARD",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: custom.profile_id.clone(),
                        version_mode: GovernanceVersionMode::PinnedRevision,
                        pinned_revision: Some(1),
                        enabled: true,
                        disabled_guard_rule_ids: vec!["guard-a".to_string()],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        // Reject disabling guard-b when pinned to rev.1.
        assert!(
            repo.put_workspace_governance_bindings(
                &ws.workspace_id,
                &[WorkspaceGovernanceBindingInput {
                    profile_id: custom.profile_id.clone(),
                    version_mode: GovernanceVersionMode::PinnedRevision,
                    pinned_revision: Some(1),
                    enabled: true,
                    disabled_guard_rule_ids: vec!["guard-b".to_string()],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                }],
            )
            .await
            .is_err()
        );

        let rev1_gov = repo
            .preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
                workspace_id: None,
                bindings: vec![WorkspaceGovernanceBindingInput {
                    profile_id: custom.profile_id.clone(),
                    version_mode: GovernanceVersionMode::PinnedRevision,
                    pinned_revision: Some(1),
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                }],
            })
            .await
            .unwrap()
            .effective_policy
            .unwrap();
        assert_eq!(
            rev1_gov.guard_rules[0].required_tools,
            vec!["go".to_string()]
        );
        let ws_gov_active = repo
            .get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(
            ws_gov_active.bindings[0].available_guard_rules[0].required_tools,
            vec!["go".to_string()]
        );

        // P1-2: PUT update changing `enabled: false` must bump PINNED workspace revision too.
        let (_, bumped_ids, _) = repo
            .update_governance_profile(
                &custom.profile_id,
                UpdateGovernanceProfileRequest {
                    name: custom.name.clone(),
                    category: custom.category,
                    owner_group: custom.owner_group.clone(),
                    tags: vec![],
                    description: custom.description.clone(),
                    enabled: false,
                    spec: custom_v2.spec.clone(),
                    change_note: "disable profile".to_string(),
                    auto_sync: true,
                    auto_attach_rules: None,
                    clear_auto_attach_rules: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(bumped_ids, vec![ws.workspace_id.clone()]);

        // P1-4: pending_sync tracking + mark_workspace_governance_synced + manual guard run persistence.
        let gov_before = repo
            .get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap();
        assert!(gov_before.pending_sync);
        repo.mark_workspace_governance_synced(
            &ws.workspace_id,
            gov_before.governance_policy_revision,
        )
        .await
        .unwrap();
        let gov_synced = repo
            .get_workspace_governance(&ws.workspace_id)
            .await
            .unwrap();
        assert!(!gov_synced.pending_sync);
        assert_eq!(
            gov_synced.node_synced_governance_revision,
            gov_synced.governance_policy_revision
        );

        let manual_ev = GuardRunEvidence {
            rule_id: "guard-a".to_string(),
            rule_name: "Guard A".to_string(),
            source_profile_slug: "custom-stack".to_string(),
            enforcement: GuardEnforcementMode::Required,
            status: taskflow_proto::GuardRunStatus::Passed,
            exit_code: Some(0),
            duration_ms: 15,
            matched_files: vec![],
            repo_id: None,
            output_tail_redacted: "ok".to_string(),
            executed_at: "2099-01-01T00:00:00Z".to_string(),
            rule_fingerprint: None,
            skip_reason: None,
        };
        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            std::slice::from_ref(&manual_ev),
            &[],
            "2099-01-01T00:00:00Z",
        )
        .await
        .unwrap();
        let latest_runs = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_runs.len(), 1);
        assert_eq!(
            latest_runs[0].status,
            taskflow_proto::GuardRunStatus::Passed
        );
    }

    #[tokio::test]
    async fn record_manual_workspace_guard_runs_preserves_multi_repo_entries_for_same_rule() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(dummy_ws_req("WS-GOV-MULTI-RUN", vec![]), None)
            .await
            .unwrap();

        let mk_ev = |rule_id: &str,
                     repo_id: Option<&str>,
                     status: taskflow_proto::GuardRunStatus,
                     out: &str| GuardRunEvidence {
            rule_id: rule_id.to_string(),
            rule_name: rule_id.to_string(),
            source_profile_slug: "rust-workspace".to_string(),
            enforcement: GuardEnforcementMode::Required,
            status,
            exit_code: Some(0),
            duration_ms: 10,
            matched_files: vec![],
            repo_id: repo_id.map(str::to_string),
            output_tail_redacted: out.to_string(),
            executed_at: "2099-01-01T00:00:00Z".to_string(),
            rule_fingerprint: None,
            skip_reason: None,
        };

        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            &[
                mk_ev(
                    "rust-fmt",
                    Some("repo-a"),
                    taskflow_proto::GuardRunStatus::Failed,
                    "old-a",
                ),
                mk_ev(
                    "rust-fmt",
                    Some("repo-b"),
                    taskflow_proto::GuardRunStatus::Failed,
                    "old-b",
                ),
                mk_ev(
                    "fe-syntax-and-tests",
                    Some("repo-fe"),
                    taskflow_proto::GuardRunStatus::Passed,
                    "fe-ok",
                ),
            ],
            &[],
            "2099-01-01T00:00:00Z",
        )
        .await
        .unwrap();

        // Targeted re-run for `rust-fmt` producing 2 sub-repo runs must keep both repo-a and repo-b.
        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            &[
                mk_ev(
                    "rust-fmt",
                    Some("repo-a"),
                    taskflow_proto::GuardRunStatus::Passed,
                    "new-a",
                ),
                mk_ev(
                    "rust-fmt",
                    Some("repo-b"),
                    taskflow_proto::GuardRunStatus::Passed,
                    "new-b",
                ),
            ],
            &["rust-fmt".to_string()],
            "2099-01-01T00:01:00Z",
        )
        .await
        .unwrap();

        let runs = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(runs.len(), 3);
        assert!(
            runs.iter()
                .any(|r| r.rule_id == "fe-syntax-and-tests" && r.output_tail_redacted == "fe-ok")
        );
        assert!(runs.iter().any(|r| r.rule_id == "rust-fmt"
            && r.repo_id.as_deref() == Some("repo-a")
            && r.output_tail_redacted == "new-a"));
        assert!(runs.iter().any(|r| r.rule_id == "rust-fmt"
            && r.repo_id.as_deref() == Some("repo-b")
            && r.output_tail_redacted == "new-b"));

        // Subsequent targeted re-run with 1 entry purges old stale repo-b entry while preserving fe-syntax-and-tests.
        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            &[mk_ev(
                "rust-fmt",
                Some("repo-a"),
                taskflow_proto::GuardRunStatus::Passed,
                "final-a",
            )],
            &["rust-fmt".to_string()],
            "2099-01-01T00:02:00Z",
        )
        .await
        .unwrap();

        let runs_after = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(runs_after.len(), 2);
        assert!(
            runs_after
                .iter()
                .any(|r| r.rule_id == "fe-syntax-and-tests")
        );
        assert!(runs_after.iter().any(|r| r.rule_id == "rust-fmt"
            && r.repo_id.as_deref() == Some("repo-a")
            && r.output_tail_redacted == "final-a"));
    }

    #[tokio::test]
    async fn seed_builtin_governance_profiles_repairs_intermediate_revs_bumps_bound_ws_and_preserves_custom_globs()
     {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let rust_prof = repo
            .get_governance_profile_detail("gov-rust-workspace")
            .await
            .unwrap()
            .unwrap()
            .profile;

        // Create rev 2 (stock globs, later corrupted to DataRoot) and rev 3 (custom globs on rust-fmt + DataRoot).
        let (v2_prof, _, _) = repo
            .update_governance_profile(
                "gov-rust-workspace",
                UpdateGovernanceProfileRequest {
                    name: rust_prof.name.clone(),
                    category: rust_prof.category,
                    owner_group: rust_prof.owner_group.clone(),
                    tags: rust_prof.tags.clone(),
                    description: rust_prof.description.clone(),
                    enabled: true,
                    spec: rust_prof.spec.clone(),
                    change_note: "rev 2".to_string(),
                    auto_sync: false,
                    auto_attach_rules: None,
                    clear_auto_attach_rules: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(v2_prof.revision, 2);

        let mut custom_spec = rust_prof.spec.clone();
        if let Some(fmt_rule) = custom_spec
            .guard_rules
            .iter_mut()
            .find(|r| r.rule_id == "rust-fmt")
        {
            fmt_rule.cwd_scope = GuardCwdScope::DataRoot;
            fmt_rule.file_globs = vec!["custom/**/*.rs".to_string()];
        }
        let (v3_prof, _, _) = repo
            .update_governance_profile(
                "gov-rust-workspace",
                UpdateGovernanceProfileRequest {
                    name: rust_prof.name.clone(),
                    category: rust_prof.category,
                    owner_group: rust_prof.owner_group.clone(),
                    tags: rust_prof.tags.clone(),
                    description: rust_prof.description.clone(),
                    enabled: true,
                    spec: custom_spec.clone(),
                    change_note: "rev 3 custom globs".to_string(),
                    auto_sync: false,
                    auto_attach_rules: None,
                    clear_auto_attach_rules: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(v3_prof.revision, 3);

        // Corrupt rev 2 (intermediate!) with DataRoot on stock rules.
        let mut legacy_v2_spec = rust_prof.spec.clone();
        for r in &mut legacy_v2_spec.guard_rules {
            r.cwd_scope = GuardCwdScope::DataRoot;
        }
        let legacy_v2_json = serde_json::to_string(&legacy_v2_spec).unwrap();
        sqlx::query(
            "UPDATE governance_profile_revisions SET spec_json = ? WHERE profile_id = 'gov-rust-workspace' AND revision = 2",
        )
        .bind(&legacy_v2_json)
        .execute(&repo.pool)
        .await
        .unwrap();

        // Corrupt rust-clippy (stock globs) on rev 3 + profile row, while rust-fmt keeps custom globs + DataRoot.
        let mut mixed_v3_spec = custom_spec.clone();
        if let Some(clippy_rule) = mixed_v3_spec
            .guard_rules
            .iter_mut()
            .find(|r| r.rule_id == "rust-clippy")
        {
            clippy_rule.cwd_scope = GuardCwdScope::DataRoot;
        }
        let mixed_v3_json = serde_json::to_string(&mixed_v3_spec).unwrap();
        sqlx::query(
            "UPDATE governance_profiles SET spec_json = ? WHERE profile_id = 'gov-rust-workspace'",
        )
        .bind(&mixed_v3_json)
        .execute(&repo.pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE governance_profile_revisions SET spec_json = ? WHERE profile_id = 'gov-rust-workspace' AND revision = 3",
        )
        .bind(&mixed_v3_json)
        .execute(&repo.pool)
        .await
        .unwrap();

        // Rev 4 (custom globs on every rule) -> must NOT be repaired or trigger pinned workspace bump.
        let mut v4_spec = custom_spec.clone();
        for r in &mut v4_spec.guard_rules {
            r.cwd_scope = GuardCwdScope::DataRoot;
            r.file_globs = vec!["custom-only/**".to_string()];
        }
        let v4_json = serde_json::to_string(&v4_spec).unwrap();
        sqlx::query(
            "INSERT INTO governance_profile_revisions (profile_id, revision, spec_json, change_note, source_ws_id, created_at) VALUES ('gov-rust-workspace', 4, ?, 'rev 4 all custom', NULL, '2026-01-01T00:00:00Z')",
        )
        .bind(&v4_json)
        .execute(&repo.pool)
        .await
        .unwrap();

        let (ws_follow, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-REPAIR-FOLLOW",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".to_string(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        let (ws_pin_v2, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-REPAIR-PIN-V2",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".to_string(),
                        version_mode: GovernanceVersionMode::PinnedRevision,
                        pinned_revision: Some(2),
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        let (ws_pin_v4_unmodified, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-REPAIR-PIN-V4",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".to_string(),
                        version_mode: GovernanceVersionMode::PinnedRevision,
                        pinned_revision: Some(4),
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();
        let (ws_disabled, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-REPAIR-DISABLED",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".to_string(),
                        version_mode: GovernanceVersionMode::PinnedRevision,
                        pinned_revision: Some(2),
                        enabled: false,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();

        for ws_id in [
            &ws_follow.workspace_id,
            &ws_pin_v2.workspace_id,
            &ws_pin_v4_unmodified.workspace_id,
            &ws_disabled.workspace_id,
        ] {
            sqlx::query(
                "UPDATE workspaces SET last_harvest_audit_json = '{\"cached\":true}', last_harvest_audited_at = '2026-01-01T00:00:00Z' WHERE workspace_id = ?",
            )
            .bind(ws_id)
            .execute(&repo.pool)
            .await
            .unwrap();
        }

        repo.seed_builtin_governance_profiles().await.unwrap();

        // Intermediate rev 2 was repaired.
        let (rev2_json,): (String,) = sqlx::query_as(
            "SELECT spec_json FROM governance_profile_revisions WHERE profile_id = 'gov-rust-workspace' AND revision = 2",
        )
        .fetch_one(&repo.pool)
        .await
        .unwrap();
        let rev2_spec: GovernanceProfileSpec = serde_json::from_str(&rev2_json).unwrap();
        assert!(
            rev2_spec
                .guard_rules
                .iter()
                .all(|r| r.cwd_scope == GuardCwdScope::DataRepo)
        );

        // Rev 3 repaired stock-glob rust-clippy -> DataRepo, preserved custom-glob rust-fmt -> DataRoot.
        let detail_after = repo
            .get_governance_profile_detail("gov-rust-workspace")
            .await
            .unwrap()
            .unwrap()
            .profile;
        let fmt_after = detail_after
            .spec
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "rust-fmt")
            .unwrap();
        let clippy_after = detail_after
            .spec
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "rust-clippy")
            .unwrap();
        assert_eq!(fmt_after.cwd_scope, GuardCwdScope::DataRoot);
        assert_eq!(clippy_after.cwd_scope, GuardCwdScope::DataRepo);

        // Bound workspaces affected by repair had rev bumped and harvest cache cleared; others stayed untouched.
        let fetch_rev_and_cache = |ws_id: String| async {
            sqlx::query_as::<_, (i64, Option<String>, Option<String>)>(
                "SELECT governance_policy_revision, last_harvest_audit_json, last_harvest_audited_at FROM workspaces WHERE workspace_id = ?",
            )
            .bind(ws_id)
            .fetch_one(&repo.pool)
            .await
            .unwrap()
        };
        let (rev_f, audit_f, at_f) = fetch_rev_and_cache(ws_follow.workspace_id.clone()).await;
        assert_eq!(rev_f, ws_follow.governance_policy_revision + 1);
        assert!(audit_f.is_none() && at_f.is_none());

        let (rev_p2, audit_p2, at_p2) = fetch_rev_and_cache(ws_pin_v2.workspace_id.clone()).await;
        assert_eq!(rev_p2, ws_pin_v2.governance_policy_revision + 1);
        assert!(audit_p2.is_none() && at_p2.is_none());

        let (rev_p4, audit_p4, at_p4) =
            fetch_rev_and_cache(ws_pin_v4_unmodified.workspace_id.clone()).await;
        assert_eq!(rev_p4, ws_pin_v4_unmodified.governance_policy_revision);
        assert!(audit_p4.is_some() && at_p4.is_some());

        let (rev_dis, audit_dis, at_dis) =
            fetch_rev_and_cache(ws_disabled.workspace_id.clone()).await;
        assert_eq!(rev_dis, ws_disabled.governance_policy_revision);
        assert!(audit_dis.is_some() && at_dis.is_some());
    }

    #[tokio::test]
    async fn compile_effective_governance_policy_downgrades_glob_rules_when_pds_disabled() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let custom = repo
            .create_governance_profile(CreateGovernanceProfileRequest {
                slug: "repo-no-globs".to_string(),
                name: "Repo Without Globs".to_string(),
                category: GovernanceProfileCategory::Stack,
                owner_group: "default".to_string(),
                tags: vec![],
                description: "empty globs data_repo rule".to_string(),
                enabled: true,
                spec: GovernanceProfileSpec {
                    guard_rules: vec![GovernanceGuardRule {
                        rule_id: "empty-repo-rule".to_string(),
                        name: "Empty Repo Rule".to_string(),
                        file_globs: vec![],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: None,
                        repo_marker_files: vec![],
                        command: "echo ok".to_string(),
                        enforcement: GuardEnforcementMode::Advisory,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    }],
                    ..Default::default()
                },
                auto_attach_rules: None,
            })
            .await
            .unwrap();

        let (ws, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-PDS-DOWNGRADE",
                    vec![
                        WorkspaceGovernanceBindingInput {
                            profile_id: "gov-frontend-web".to_string(),
                            version_mode: GovernanceVersionMode::FollowLatest,
                            pinned_revision: None,
                            enabled: true,
                            disabled_guard_rule_ids: vec![],
                            extra_charter_rules: vec![],
                            guard_overrides: vec![],
                            extra_guard_rules: vec![],
                            sort_order: 1,
                        },
                        WorkspaceGovernanceBindingInput {
                            profile_id: custom.profile_id.clone(),
                            version_mode: GovernanceVersionMode::FollowLatest,
                            pinned_revision: None,
                            enabled: true,
                            disabled_guard_rule_ids: vec![],
                            extra_charter_rules: vec![],
                            guard_overrides: vec![],
                            extra_guard_rules: vec![],
                            sort_order: 2,
                        },
                    ],
                ),
                None,
            )
            .await
            .unwrap();

        // With PDS absent/disabled: rules with non-empty file_globs downgrade to DataRoot; empty-globs rule keeps DataRepo.
        let compiled_disabled = repo
            .compile_effective_governance_policy(&ws.workspace_id)
            .await
            .unwrap()
            .unwrap();
        let fe_rule = compiled_disabled
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "fe-syntax-and-tests")
            .unwrap();
        let empty_rule = compiled_disabled
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "empty-repo-rule")
            .unwrap();
        assert_eq!(fe_rule.cwd_scope, GuardCwdScope::DataRoot);
        assert_eq!(empty_rule.cwd_scope, GuardCwdScope::DataRepo);

        // Enable PDS -> DataRepo rules with globs stay DataRepo.
        let enabled_pds = ProcessDataStoreConfig {
            enabled: true,
            ..Default::default()
        };
        let pds_json = serde_json::to_string(&enabled_pds).unwrap();
        sqlx::query("UPDATE workspaces SET process_data_store_json = ? WHERE workspace_id = ?")
            .bind(&pds_json)
            .bind(&ws.workspace_id)
            .execute(&repo.pool)
            .await
            .unwrap();

        let compiled_enabled = repo
            .compile_effective_governance_policy(&ws.workspace_id)
            .await
            .unwrap()
            .unwrap();
        let fe_rule_enabled = compiled_enabled
            .guard_rules
            .iter()
            .find(|r| r.rule_id == "fe-syntax-and-tests")
            .unwrap();
        assert_eq!(fe_rule_enabled.cwd_scope, GuardCwdScope::DataRepo);
    }

    #[tokio::test]
    async fn preserve_latest_guard_runs_across_multiturn_session_idle_to_running_and_autofix() {
        use std::collections::BTreeMap;
        use taskflow_proto::{
            AcpDriverConfig, CreateTaskItemRequest, CreateWorkTaskRequest, ExecutionDriverMode,
            GuardRunStatus, SessionMode, TaskPriority,
        };

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(dummy_ws_req("WS-GUARD-PRESERVE", vec![]), None)
            .await
            .unwrap();
        let task = repo
            .create_work_task(
                &ws.workspace_id,
                CreateWorkTaskRequest {
                    task_id: None,
                    seq_order: Some(1),
                    name: "Guard preserve task".to_string(),
                    goal_description: String::new(),
                    priority: TaskPriority::default(),
                    task_params: serde_json::json!({}),
                },
            )
            .await
            .unwrap();
        let old_item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(0),
                    depends_on: vec![],
                    name: "Old completed item".to_string(),
                    exec_type: "PROCESS".to_string(),
                    driver_mode: ExecutionDriverMode::default(),
                    driver_config: None,
                    exec_command: "echo old".to_string(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: false,
                    cross_platform: false,
                },
            )
            .await
            .unwrap();
        let multi_cfg = AcpDriverConfig {
            session_key: Some("main".to_string()),
            session_mode: SessionMode::MultiTurn,
            prompt: "initial".to_string(),
            ..Default::default()
        };
        let multi_item = repo
            .create_task_item(
                &ws.workspace_id,
                &task.task_id,
                CreateTaskItemRequest {
                    item_id: None,
                    step_index: Some(1),
                    depends_on: vec![],
                    name: "Persistent multi-turn ACP".to_string(),
                    exec_type: "PROCESS".to_string(),
                    driver_mode: ExecutionDriverMode::AcpAgent,
                    driver_config: Some(serde_json::to_value(&multi_cfg).unwrap()),
                    exec_command: "acp".to_string(),
                    quiesce_hook_cmd: None,
                    env_overrides: BTreeMap::new(),
                    resumable: true,
                    cross_platform: false,
                },
            )
            .await
            .unwrap();

        let mk_run = |rule_id: &str, status: GuardRunStatus, executed_at: &str| GuardRunEvidence {
            rule_id: rule_id.to_string(),
            rule_name: rule_id.to_string(),
            source_profile_slug: "rust-workspace".to_string(),
            enforcement: GuardEnforcementMode::Required,
            status,
            exit_code: Some(if status == GuardRunStatus::Passed {
                0
            } else {
                1
            }),
            duration_ms: 120,
            matched_files: vec!["src/lib.rs".to_string()],
            repo_id: None,
            output_tail_redacted: format!("{rule_id} {}", status.as_str()),
            executed_at: executed_at.to_string(),
            rule_fingerprint: None,
            skip_reason: None,
        };

        let old_runs_json = serde_json::to_string(&vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Passed,
            "2026-12-17T01:00:00Z",
        )])
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'COMPLETED', guard_runs_json = ?, completed_at = '2026-12-17T01:00:00Z', updated_at = '2026-12-17T01:00:00Z' WHERE item_id = ?",
        )
        .bind(&old_runs_json)
        .bind(&old_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();

        let multi_failed_json = serde_json::to_string(&vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Failed,
            "2026-12-17T10:00:00Z",
        )])
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'SESSION_IDLE', guard_runs_json = ?, updated_at = '2026-12-17T10:00:00Z' WHERE item_id = ?",
        )
        .bind(&multi_failed_json)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        sqlx::query(
            "UPDATE workspaces SET status = 'IDLE', current_epoch = 1 WHERE workspace_id = ?",
        )
        .bind(&ws.workspace_id)
        .execute(&repo.pool)
        .await
        .unwrap();

        // Transition SESSION_IDLE -> RUNNING: item's guard_runs_json is cleared to '[]',
        // but list_latest_workspace_guard_runs must STILL return multi_item's FAILED run (not old_item's PASSED run).
        let seq = repo
            .mark_session_idle_item_running_seq(&ws.workspace_id, &multi_item.item_id)
            .await
            .unwrap();
        assert!(seq.is_some());
        let (cleared_json,): (String,) =
            sqlx::query_as("SELECT guard_runs_json FROM task_items WHERE item_id = ?")
                .bind(&multi_item.item_id)
                .fetch_one(&repo.pool)
                .await
                .unwrap();
        assert_eq!(cleared_json, "[]");
        let latest_after_run = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_run.len(), 1);
        assert_eq!(latest_after_run[0].status, GuardRunStatus::Failed);
        assert_eq!(latest_after_run[0].executed_at, "2026-12-17T10:00:00Z");

        // Record a newer manual guard run at T3 > T2, then give multi_item an older T2 run
        // and transition via autofix: the newer T3 manual run must NOT be overwritten by T2.
        let manual_passed = vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Passed,
            "2026-12-17T12:00:00Z",
        )];
        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            &manual_passed,
            &[],
            "2026-12-17T12:00:00Z",
        )
        .await
        .unwrap();

        sqlx::query(
            "UPDATE task_items SET status = 'SESSION_IDLE', guard_runs_json = ?, updated_at = '2026-12-17T10:05:00Z' WHERE item_id = ?",
        )
        .bind(&multi_failed_json)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let ws_snap = repo.get_workspace(&ws.workspace_id).await.unwrap();
        let next_cfg_json = serde_json::to_string(&AcpDriverConfig {
            session_key: Some("main".to_string()),
            session_mode: SessionMode::MultiTurn,
            prompt: "autofix".to_string(),
            ..Default::default()
        })
        .unwrap();
        let autofix_snap = repo
            .prepare_session_idle_item_for_guard_autofix(
                &ws.workspace_id,
                &multi_item.item_id,
                ws_snap.current_epoch,
                ws_snap.context_revision,
                ws_snap.runtime_seq,
                &next_cfg_json,
                "acp",
            )
            .await
            .unwrap();
        assert!(autofix_snap.is_some());

        let latest_after_manual = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_manual.len(), 1);
        assert_eq!(latest_after_manual[0].status, GuardRunStatus::Passed);
        assert_eq!(latest_after_manual[0].executed_at, "2026-12-17T12:00:00Z");

        // Now suppose a fresh turn at T5 > T3 finishes with FAILED guard_runs and transitions again: must overwrite T3.
        let t5_failed_json = serde_json::to_string(&vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Failed,
            "2026-12-17T15:00:00Z",
        )])
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'SESSION_IDLE', guard_runs_json = ?, updated_at = '2026-12-17T15:00:00Z' WHERE item_id = ?",
        )
        .bind(&t5_failed_json)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let _ = repo
            .mark_session_idle_item_running_seq(&ws.workspace_id, &multi_item.item_id)
            .await
            .unwrap();
        let latest_after_t5 = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_t5.len(), 1);
        assert_eq!(latest_after_t5[0].status, GuardRunStatus::Failed);
        assert_eq!(latest_after_t5[0].executed_at, "2026-12-17T15:00:00Z");

        // P0-1 regression: manual PASSED at T6 > T5 followed by patch_task_item (bumping updated_at to now)
        // must STILL return T6 PASSED both before and after mark_session_idle_item_running_seq.
        let t6_passed = vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Passed,
            "2026-12-17T16:00:00Z",
        )];
        repo.record_manual_workspace_guard_runs(
            &ws.workspace_id,
            &t6_passed,
            &[],
            "2026-12-17T16:00:00Z",
        )
        .await
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'SESSION_IDLE', guard_runs_json = ? WHERE item_id = ?",
        )
        .bind(&t5_failed_json)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let _ = repo
            .patch_task_item(
                &multi_item.item_id,
                taskflow_proto::PatchTaskItemRequest {
                    exec_command: Some("next turn prompt".to_string()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let latest_after_patch = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_patch[0].status, GuardRunStatus::Passed);
        let _ = repo
            .mark_session_idle_item_running_seq(&ws.workspace_id, &multi_item.item_id)
            .await
            .unwrap();
        let latest_after_patched_run = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_patched_run[0].status, GuardRunStatus::Passed);
        assert_eq!(
            latest_after_patched_run[0].executed_at,
            "2026-12-17T16:00:00Z"
        );

        // P1-8 tie regression: same-second item FAILED (16:00:00Z) must NOT clobber manual PASSED (16:00:00Z).
        let t6_tie_failed = serde_json::to_string(&vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Failed,
            "2026-12-17T16:00:00Z",
        )])
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'SESSION_IDLE', guard_runs_json = ? WHERE item_id = ?",
        )
        .bind(&t6_tie_failed)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let _ = repo
            .mark_session_idle_item_running_seq(&ws.workspace_id, &multi_item.item_id)
            .await
            .unwrap();
        let latest_after_tie = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_tie[0].status, GuardRunStatus::Passed);

        // P2-2 regression: clearing workspaces snapshot and reusing a FAILED item preserves its guard runs.
        sqlx::query(
            "UPDATE workspaces SET latest_manual_guard_runs_json = '[]', latest_manual_guard_runs_at = NULL WHERE workspace_id = ?",
        )
        .bind(&ws.workspace_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let t7_failed = serde_json::to_string(&vec![mk_run(
            "rust-clippy",
            GuardRunStatus::Failed,
            "2026-12-17T17:00:00Z",
        )])
        .unwrap();
        sqlx::query(
            "UPDATE task_items SET status = 'FAILED', guard_runs_json = ?, updated_at = '2026-12-17T17:00:00Z' WHERE item_id = ?",
        )
        .bind(&t7_failed)
        .bind(&multi_item.item_id)
        .execute(&repo.pool)
        .await
        .unwrap();
        let _ = repo
            .ensure_session_turn_item(
                &ws.workspace_id,
                "main",
                "mock",
                taskflow_proto::AcpPermissionMode::ApproveAll,
                "retry failed item",
            )
            .await
            .unwrap();
        let latest_after_failed_reuse = repo
            .list_latest_workspace_guard_runs(&ws.workspace_id)
            .await
            .unwrap();
        assert_eq!(latest_after_failed_reuse.len(), 1);
        assert_eq!(latest_after_failed_reuse[0].status, GuardRunStatus::Failed);
        assert_eq!(
            latest_after_failed_reuse[0].executed_at,
            "2026-12-17T17:00:00Z"
        );
    }

    #[test]
    fn repair_builtin_profile_spec_migrates_legacy_round_cap_pair_only() {
        let seeds = builtin_governance_seeds();
        let core_seed = seeds
            .iter()
            .find(|s| s.profile_id == "gov-core-engineering")
            .unwrap();
        let mut legacy = core_seed.spec.clone();
        legacy.review_policy.max_review_fix_rounds = 1;
        legacy.review_policy.max_total_auto_rounds = 3;
        let legacy_json = serde_json::to_string(&legacy).unwrap();
        let repaired_json =
            repair_builtin_profile_spec("gov-core-engineering", &core_seed.spec, &legacy_json)
                .expect("legacy (1, 3) should repair to (0, 0)");
        let repaired: GovernanceProfileSpec = serde_json::from_str(&repaired_json).unwrap();
        assert_eq!(repaired.review_policy.max_review_fix_rounds, 0);
        assert_eq!(repaired.review_policy.max_total_auto_rounds, 0);

        let mut custom = core_seed.spec.clone();
        custom.review_policy.max_review_fix_rounds = 2;
        custom.review_policy.max_total_auto_rounds = 4;
        let custom_json = serde_json::to_string(&custom).unwrap();
        assert!(
            repair_builtin_profile_spec("gov-core-engineering", &core_seed.spec, &custom_json)
                .is_none(),
            "custom (2, 4) cap must be preserved"
        );

        let rust_seed = seeds
            .iter()
            .find(|s| s.profile_id == "gov-rust-workspace")
            .unwrap();
        let mut legacy_rust = rust_seed.spec.clone();
        legacy_rust.guard_rules.iter_mut().for_each(|r| {
            r.repo_marker_files.clear();
        });
        legacy_rust.review_policy.sensitive_path_globs = vec![
            "crates/taskflow-storage/migrations/**".to_string(),
            "Cargo.toml".to_string(),
        ];
        let legacy_rust_json = serde_json::to_string(&legacy_rust).unwrap();
        let repaired_rust: GovernanceProfileSpec = serde_json::from_str(
            &repair_builtin_profile_spec("gov-rust-workspace", &rust_seed.spec, &legacy_rust_json)
                .expect("legacy rust markers and migration glob should repair"),
        )
        .unwrap();
        assert!(
            repaired_rust
                .guard_rules
                .iter()
                .all(|r| r.repo_marker_files == vec!["Cargo.toml"])
        );
        assert_eq!(
            repaired_rust.review_policy.sensitive_path_globs,
            vec!["**/migrations/**", "Cargo.toml"]
        );
    }

    #[tokio::test]
    async fn workspace_binding_persists_guard_overrides_and_extra_guards() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(dummy_ws_req("WS-GOV-OV", vec![]), None)
            .await
            .unwrap();
        let bad_ov = repo
            .put_workspace_governance_bindings(
                &ws.workspace_id,
                &[WorkspaceGovernanceBindingInput {
                    profile_id: "gov-rust-workspace".into(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![WorkspaceGuardRuleOverride {
                        rule_id: "non-existent-rule".into(),
                        enforcement: Some(GuardEnforcementMode::Advisory),
                        ..Default::default()
                    }],
                    extra_guard_rules: vec![],
                    sort_order: 1,
                }],
            )
            .await;
        assert!(matches!(bad_ov, Err(TaskFlowError::InvalidRequest(_))));
        let updated = repo
            .put_workspace_governance_bindings(
                &ws.workspace_id,
                &[WorkspaceGovernanceBindingInput {
                    profile_id: "gov-rust-workspace".into(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec!["Only edit target crate".into()],
                    guard_overrides: vec![WorkspaceGuardRuleOverride {
                        rule_id: "rust-fmt".into(),
                        repo_selector: Some("!legacy-crate".into()),
                        repo_marker_files: Some(vec!["Cargo.toml".into()]),
                        enforcement: Some(GuardEnforcementMode::Advisory),
                        ..Default::default()
                    }],
                    extra_guard_rules: vec![GovernanceGuardRule {
                        rule_id: "ws-smoke".into(),
                        name: "Smoke test".into(),
                        file_globs: vec!["scripts/**".into()],
                        cwd_scope: GuardCwdScope::DataRepo,
                        repo_selector: Some("magic*".into()),
                        repo_marker_files: vec!["Makefile".into()],
                        command: "echo ok".into(),
                        enforcement: GuardEnforcementMode::Required,
                        auto_run: true,
                        timeout_secs: 60,
                        platforms: vec![],
                        required_tools: vec![],
                        covers_rule_tags: Vec::new(),
                    }],
                    sort_order: 1,
                }],
            )
            .await
            .unwrap();
        assert_eq!(updated.bindings[0].guard_overrides.len(), 1);
        assert_eq!(updated.bindings[0].extra_guard_rules.len(), 1);
        let eff = updated.effective_policy.unwrap();
        let rf = eff
            .guard_rules
            .iter()
            .find(|g| g.rule_id == "rust-fmt")
            .unwrap();
        assert_eq!(rf.repo_selector.as_deref(), Some("!legacy-crate"));
        assert_eq!(rf.enforcement, GuardEnforcementMode::Advisory);
        let ws_smoke = eff
            .guard_rules
            .iter()
            .find(|g| g.rule_id == "ws-smoke")
            .unwrap();
        assert_eq!(ws_smoke.repo_marker_files, vec!["Makefile"]);

        // F-05: cross-binding duplicate extra_guard_rules and collision with another binding's base rule fail cleanly.
        let mk_extra = |id: &str, scope: GuardCwdScope, sel: Option<&str>, markers: Vec<&str>| {
            GovernanceGuardRule {
                rule_id: id.into(),
                name: id.into(),
                file_globs: vec![],
                cwd_scope: scope,
                repo_selector: sel.map(str::to_string),
                repo_marker_files: markers.into_iter().map(str::to_string).collect(),
                command: "echo ok".into(),
                enforcement: GuardEnforcementMode::Advisory,
                auto_run: true,
                timeout_secs: 60,
                platforms: vec![],
                required_tools: vec![],
                covers_rule_tags: Vec::new(),
            }
        };
        let dup_cross = vec![
            WorkspaceGovernanceBindingInput {
                profile_id: "gov-rust-workspace".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![mk_extra(
                    "ws-guard-1",
                    GuardCwdScope::Workspace,
                    None,
                    vec![],
                )],
                sort_order: 1,
            },
            WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![mk_extra(
                    "WS-GUARD-1",
                    GuardCwdScope::Workspace,
                    None,
                    vec![],
                )],
                sort_order: 2,
            },
        ];
        assert!(matches!(
            repo.put_workspace_governance_bindings(&ws.workspace_id, &dup_cross)
                .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
                workspace_id: Some(ws.workspace_id.clone()),
                bindings: dup_cross,
            })
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        let cross_collide = vec![
            WorkspaceGovernanceBindingInput {
                profile_id: "gov-rust-workspace".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![mk_extra(
                    "fe-syntax-and-tests",
                    GuardCwdScope::Workspace,
                    None,
                    vec![],
                )],
                sort_order: 1,
            },
            WorkspaceGovernanceBindingInput {
                profile_id: "gov-frontend-web".into(),
                version_mode: GovernanceVersionMode::FollowLatest,
                pinned_revision: None,
                enabled: true,
                disabled_guard_rule_ids: vec![],
                extra_charter_rules: vec![],
                guard_overrides: vec![],
                extra_guard_rules: vec![],
                sort_order: 2,
            },
        ];
        assert!(matches!(
            repo.put_workspace_governance_bindings(&ws.workspace_id, &cross_collide)
                .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));
        assert!(matches!(
            repo.preview_effective_governance_policy(PreviewEffectiveGovernanceRequest {
                workspace_id: Some(ws.workspace_id.clone()),
                bindings: cross_collide,
            })
            .await,
            Err(TaskFlowError::InvalidRequest(_))
        ));

        // F-05: WORKSPACE-scoped extra guard strips disallowed repo_selector & repo_marker_files.
        let ws_scoped = repo
            .put_workspace_governance_bindings(
                &ws.workspace_id,
                &[WorkspaceGovernanceBindingInput {
                    profile_id: "gov-rust-workspace".into(),
                    version_mode: GovernanceVersionMode::FollowLatest,
                    pinned_revision: None,
                    enabled: true,
                    disabled_guard_rule_ids: vec![],
                    extra_charter_rules: vec![],
                    guard_overrides: vec![],
                    extra_guard_rules: vec![mk_extra(
                        "ws-doc-guard",
                        GuardCwdScope::Workspace,
                        Some("magic*"),
                        vec!["Cargo.toml"],
                    )],
                    sort_order: 1,
                }],
            )
            .await
            .unwrap();
        let saved_eg = &ws_scoped.bindings[0].extra_guard_rules[0];
        assert!(saved_eg.repo_selector.is_none());
        assert!(saved_eg.repo_marker_files.is_empty());
        let comp_eg = ws_scoped
            .effective_policy
            .unwrap()
            .guard_rules
            .into_iter()
            .find(|g| g.rule_id == "ws-doc-guard")
            .unwrap();
        assert!(comp_eg.repo_selector.is_none());
        assert!(comp_eg.repo_marker_files.is_empty());
    }

    #[test]
    fn rcy_9fa211_f08_node_web_project_commands_validate_repair_and_fail_on_enoent() {
        let seeds = builtin_governance_seeds();
        let node_seed = seeds
            .iter()
            .find(|s| s.profile_id == "gov-node-web-project")
            .unwrap();
        assert!(
            validate_governance_profile_spec(&node_seed.spec).is_ok(),
            "gov-node-web-project seed must validate (incl. <= 512 char commands)"
        );

        let mut legacy = node_seed.spec.clone();
        legacy.guard_rules.retain(|r| r.rule_id == "node-pkg-check");
        legacy.guard_rules[0].command = "node -e \"const f=require('fs'),c=require('child_process');const r=c.spawnSync('pnpm',['lint']);if(r.status)process.exit(r.status||1);\"".into();
        legacy.guard_rules.push(GovernanceGuardRule {
            rule_id: "node-pkg-build-or-test".into(),
            name: "Legacy".into(),
            file_globs: vec!["package.json".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["package.json".into()],
            command: "node -e \"const q=require('child_process').spawnSync;if(q(p,p=='npm'?['run',x]:[x]).status!==0)process.exit(1)\"".into(),
            enforcement: GuardEnforcementMode::Required,
            auto_run: true,
            timeout_secs: 300,
            platforms: vec![],
            required_tools: vec!["node".into()],
            covers_rule_tags: Vec::new(),
        });
        legacy.guard_rules.push(GovernanceGuardRule {
            rule_id: "custom-user-check".into(),
            name: "Custom".into(),
            file_globs: vec!["**/*.css".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec!["package.json".into()],
            command: "echo ok".into(),
            enforcement: GuardEnforcementMode::Advisory,
            auto_run: false,
            timeout_secs: 30,
            platforms: vec![],
            required_tools: vec![],
            covers_rule_tags: Vec::new(),
        });
        let legacy_json = serde_json::to_string(&legacy).unwrap();
        let repaired_json =
            repair_builtin_profile_spec("gov-node-web-project", &node_seed.spec, &legacy_json)
                .expect("legacy node-pkg-build-or-test must migrate to split rules");
        let repaired: GovernanceProfileSpec = serde_json::from_str(&repaired_json).unwrap();
        assert!(
            repaired
                .guard_rules
                .iter()
                .all(|r| r.rule_id != "node-pkg-build-or-test")
        );
        assert!(repaired.guard_rules.iter().any(
            |r| r.rule_id == "node-pkg-test" && r.enforcement == GuardEnforcementMode::Required
        ));
        assert!(
            repaired
                .guard_rules
                .iter()
                .any(|r| r.rule_id == "node-pkg-build"
                    && r.enforcement == GuardEnforcementMode::Advisory)
        );
        assert!(
            repaired
                .guard_rules
                .iter()
                .any(|r| r.rule_id == "custom-user-check"),
            "custom user rules must be preserved during builtin migration"
        );
        assert!(
            repair_builtin_profile_spec("gov-node-web-project", &node_seed.spec, &repaired_json)
                .is_none(),
            "repair must be idempotent once upgraded"
        );

        // Execute node-pkg-check when pnpm is missing (ENOENT): must exit non-zero, never 0!
        if std::process::Command::new("node")
            .arg("--version")
            .output()
            .is_ok_and(|o| o.status.success())
        {
            let tmp_path =
                std::env::temp_dir().join(format!("v216-f08-{}", uuid::Uuid::new_v4().simple()));
            std::fs::create_dir_all(&tmp_path).unwrap();
            std::fs::write(
                tmp_path.join("package.json"),
                r#"{"name":"demo","scripts":{"lint":"echo lint"}}"#,
            )
            .unwrap();
            std::fs::write(tmp_path.join("pnpm-lock.yaml"), "lockfileVersion: '9.0'\n").unwrap();
            let raw_cmd = &node_seed.spec.guard_rules[0].command;
            let script = raw_cmd
                .trim()
                .strip_prefix("node -e \"")
                .unwrap()
                .strip_suffix('"')
                .unwrap();
            let node_bin = String::from_utf8(
                std::process::Command::new("node")
                    .args(["-e", "console.log(process.execPath)"])
                    .output()
                    .unwrap()
                    .stdout,
            )
            .unwrap()
            .trim()
            .to_string();
            let empty_bin = tmp_path.join("empty-bin");
            std::fs::create_dir_all(&empty_bin).unwrap();
            let out = std::process::Command::new(&node_bin)
                .current_dir(&tmp_path)
                .env("PATH", &empty_bin)
                .args(["-e", script])
                .output()
                .unwrap();
            let _ = std::fs::remove_dir_all(&tmp_path);
            let stderr_s = String::from_utf8_lossy(&out.stderr);
            assert!(
                !out.status.success(),
                "node-pkg-check must fail on ENOENT when pnpm is missing (stdout={}, stderr={})",
                String::from_utf8_lossy(&out.stdout),
                stderr_s
            );
            assert!(
                stderr_s.contains("[MISSING_TOOL: pnpm]"),
                "node-pkg-check stderr must report [MISSING_TOOL: pnpm] (stderr={stderr_s})"
            );
        }
    }

    #[test]
    fn strip_workspace_profile_prefix_handles_utf8_and_ascii_prefixes() {
        assert_eq!(
            strip_workspace_profile_prefix("通用研发底座"),
            "通用研发底座"
        );
        assert_eq!(
            strip_workspace_profile_prefix("  Workspace:rust-workspace  "),
            "rust-workspace"
        );
        assert_eq!(
            strip_workspace_profile_prefix("WORKSPACE: 通用研发底座"),
            "通用研发底座"
        );
        assert_eq!(
            strip_workspace_profile_prefix("core-engineering@rev1"),
            "core-engineering"
        );
        assert_eq!(
            strip_workspace_profile_prefix("workspace:rust-workspace@REV3"),
            "rust-workspace"
        );
        assert_eq!(
            strip_workspace_profile_prefix("通用研发底座@rev2"),
            "通用研发底座"
        );
        assert_eq!(
            strip_workspace_profile_prefix("profile@custom"),
            "profile@custom"
        );
        assert_eq!(strip_workspace_profile_prefix("rust"), "rust");
    }

    #[test]
    fn parse_guard_rule_from_patch_normalizes_enum_variants_nulls_nested_and_rule_id() {
        for (raw, expected) in [
            ("DataRoot", GuardCwdScope::DataRoot),
            ("DATAROOT", GuardCwdScope::DataRoot),
            ("data-root", GuardCwdScope::DataRoot),
            ("DataRepo", GuardCwdScope::DataRepo),
            ("Workspace", GuardCwdScope::Workspace),
        ] {
            let patch = serde_json::json!({
                "rule_id": "scripts_bash_syntax",
                "cwd_scope": raw,
                "enforcement": "Advisory",
                "command": "bash -n scripts/*.sh",
                "file_globs": ["scripts/**/*.sh"],
                "platforms": ["linux"],
                "required_tools": ["bash"],
                "repo_selector": null,
                "repo_marker_files": null,
                "timeout_secs": null,
                "auto_run": null,
            });
            let rule = parse_guard_rule_from_patch(None, Some(&patch), &mut Vec::new()).unwrap();
            assert_eq!(rule.rule_id, "scripts-bash-syntax");
            assert_eq!(rule.name, "scripts-bash-syntax");
            assert_eq!(rule.cwd_scope, expected);
            assert_eq!(rule.enforcement, GuardEnforcementMode::Advisory);
            assert_eq!(rule.timeout_secs, 120);
            assert!(rule.auto_run);
        }

        let nested = serde_json::json!({
            "rule_id": "nested_sh_check",
            "rule": {
                "command": "bash -n scripts/*.sh",
                "cwd_scope": "DataRoot",
                "enforcement": "Advisory",
                "name": null,
                "file_globs": null,
            }
        });
        let parsed_nested =
            parse_guard_rule_from_patch(None, Some(&nested), &mut Vec::new()).unwrap();
        assert_eq!(parsed_nested.rule_id, "nested-sh-check");
        assert_eq!(parsed_nested.name, "nested-sh-check");
        assert_eq!(parsed_nested.cwd_scope, GuardCwdScope::DataRoot);
        assert_eq!(parsed_nested.enforcement, GuardEnforcementMode::Advisory);

        let bad_scope = serde_json::json!({
            "rule_id": "bad-scope",
            "command": "echo ok",
            "cwd_scope": "CONTAINER"
        });
        let err = parse_guard_rule_from_patch(None, Some(&bad_scope), &mut Vec::new()).unwrap_err();
        assert!(err.to_string().contains("invalid guard cwd_scope"));
    }

    #[test]
    fn override_guard_helpers_normalize_rule_id_unwrap_nested_and_handle_nulls() {
        assert_eq!(
            normalize_guard_action_rule_id("  Scripts_Bash_Syntax "),
            Some("scripts-bash-syntax".into())
        );
        assert_eq!(normalize_guard_action_rule_id("   "), None);

        let wrapped = serde_json::json!({
            "rule_id": "rust_lib_unit",
            "rule": {
                "enforcement": "Advisory",
                "auto_run": null
            }
        });
        let unwrapped = unwrap_guard_patch_object(wrapped.as_object().unwrap());
        assert_eq!(unwrapped.get("enforcement").unwrap(), "Advisory");
        let mut ov = WorkspaceGuardRuleOverride {
            rule_id: "rust-lib-unit".into(),
            enforcement: Some(GuardEnforcementMode::Required),
            auto_run: Some(true),
            ..Default::default()
        };
        let mut ov_warnings = Vec::new();
        assert!(merge_guard_rule_override(&mut ov, unwrapped, &mut ov_warnings).unwrap());
        assert!(ov_warnings.is_empty());
        assert_eq!(ov.enforcement, Some(GuardEnforcementMode::Advisory));
        assert_eq!(ov.auto_run, None);

        let wrapped_extra = serde_json::json!({
            "guard_rule": {
                "cwd_scope": "DataRoot",
                "enforcement": null,
                "auto_run": null
            }
        });
        let unwrapped_extra = unwrap_guard_patch_object(wrapped_extra.as_object().unwrap());
        let mut rule = GovernanceGuardRule {
            rule_id: "scripts-bash-syntax".into(),
            name: "scripts-bash-syntax".into(),
            file_globs: vec!["scripts/**/*.sh".into()],
            cwd_scope: GuardCwdScope::DataRepo,
            repo_selector: None,
            repo_marker_files: vec![],
            command: "bash -n scripts/*.sh".into(),
            enforcement: GuardEnforcementMode::Advisory,
            auto_run: false,
            timeout_secs: 60,
            platforms: vec!["linux".into()],
            required_tools: vec!["bash".into()],
            covers_rule_tags: Vec::new(),
        };
        let mut extra_warnings = Vec::new();
        assert!(
            merge_extra_guard_rule_in_place(&mut rule, unwrapped_extra, &mut extra_warnings)
                .unwrap()
        );
        assert!(extra_warnings.is_empty());
        assert_eq!(rule.cwd_scope, GuardCwdScope::DataRoot);
        assert_eq!(rule.enforcement, GuardEnforcementMode::Advisory);
        assert!(!rule.auto_run);

        // Aliases (globs/markers), timeout_secs, and unknown key warnings
        let alias_patch = serde_json::json!({
            "globs": ["**/*.go"],
            "markers": ["go.mod"],
            "timeout_secs": 240,
            "cwd_scope": "DATA_ROOT",
            "bogus_key": 123
        });
        let mut alias_warnings = Vec::new();
        let mut ov_alias = WorkspaceGuardRuleOverride {
            rule_id: "go-unit-tests".into(),
            ..Default::default()
        };
        assert!(
            merge_guard_rule_override(
                &mut ov_alias,
                alias_patch.as_object().unwrap(),
                &mut alias_warnings
            )
            .unwrap()
        );
        assert_eq!(ov_alias.file_globs, Some(vec!["**/*.go".to_string()]));
        assert_eq!(ov_alias.repo_marker_files, Some(vec!["go.mod".to_string()]));
        assert_eq!(ov_alias.timeout_secs, Some(240));
        assert!(
            alias_warnings
                .iter()
                .any(|w| w.contains("cwd_scope") && w.contains("bogus_key")),
            "expected warnings for cwd_scope & bogus_key: {alias_warnings:?}"
        );
        assert!(
            alias_warnings
                .iter()
                .all(|w| !w.contains("globs") && !w.contains("markers")),
            "canonicalized aliases must not be flagged as unsupported: {alias_warnings:?}"
        );
    }

    #[test]
    fn parse_guard_rule_from_patch_infers_default_stack_filters_without_overriding_explicit() {
        let mut w = Vec::new();
        let cargo_patch = serde_json::json!({
            "rule_id": "rust-cargo-check-test",
            "command": "cargo test --workspace --lib",
            "enforcement": "ADVISORY"
        });
        let cargo_rule = parse_guard_rule_from_patch(None, Some(&cargo_patch), &mut w)
            .expect("cargo rule valid");
        assert!(w.is_empty());
        assert_eq!(cargo_rule.repo_marker_files, vec!["Cargo.toml"]);
        assert_eq!(
            cargo_rule.file_globs,
            vec!["**/*.rs", "**/Cargo.toml", "**/Cargo.lock"]
        );

        let make_patch = serde_json::json!({
            "rule_id": "platform-governance-check",
            "command": "make test",
            "enforcement": "ADVISORY"
        });
        let make_rule =
            parse_guard_rule_from_patch(None, Some(&make_patch), &mut w).expect("make rule valid");
        assert_eq!(
            make_rule.repo_marker_files,
            vec!["Makefile", "GNUmakefile", "makefile"]
        );
        assert!(make_rule.file_globs.is_empty());

        let go_patch = serde_json::json!({
            "rule_id": "go-subdir-test",
            "command": "go test ./...",
            "enforcement": "ADVISORY"
        });
        let go_rule =
            parse_guard_rule_from_patch(None, Some(&go_patch), &mut w).expect("go rule valid");
        assert_eq!(go_rule.repo_marker_files, vec!["go.mod"]);
        assert_eq!(
            go_rule.file_globs,
            vec!["**/*.go", "**/go.mod", "**/go.sum"]
        );

        for override_cmd in [
            "make -C sub test",
            "make -f build/ci.mk test",
            "cargo test --manifest-path rust/Cargo.toml",
            "go -C api test ./...",
            "npm --prefix frontend test",
            "pnpm --dir web test",
            "yarn --cwd web test",
        ] {
            let sub_patch = serde_json::json!({
                "rule_id": "subdir-override-check",
                "command": override_cmd,
                "enforcement": "ADVISORY"
            });
            let sub_rule = parse_guard_rule_from_patch(None, Some(&sub_patch), &mut w)
                .expect("subdir rule valid");
            assert!(
                sub_rule.repo_marker_files.is_empty(),
                "must not inject root marker for {override_cmd}: {:?}",
                sub_rule.repo_marker_files
            );
        }

        let custom_patch = serde_json::json!({
            "rule_id": "custom-cargo-rule",
            "command": "cargo test -p core",
            "file_globs": ["crates/core/**"],
            "repo_marker_files": ["crates/core/Cargo.toml"],
            "enforcement": "ADVISORY"
        });
        let custom_rule = parse_guard_rule_from_patch(None, Some(&custom_patch), &mut w)
            .expect("custom rule valid");
        assert_eq!(
            custom_rule.repo_marker_files,
            vec!["crates/core/Cargo.toml"]
        );
        assert_eq!(custom_rule.file_globs, vec!["crates/core/**"]);

        let alias_add_patch = serde_json::json!({
            "rule_id": "alias-add-rule",
            "command": "scripts/check.sh",
            "globs": ["scripts/**"],
            "markers": ["Makefile"],
            "timeout_secs": 180,
            "unknown_extra": true
        });
        let mut add_w = Vec::new();
        let alias_rule = parse_guard_rule_from_patch(None, Some(&alias_add_patch), &mut add_w)
            .expect("alias rule valid");
        assert_eq!(alias_rule.file_globs, vec!["scripts/**"]);
        assert_eq!(alias_rule.repo_marker_files, vec!["Makefile"]);
        assert_eq!(alias_rule.timeout_secs, 180);
        assert!(add_w.iter().any(|x| x.contains("unknown_extra")));
    }

    #[test]
    fn repair_builtin_profile_spec_updates_frontend_marker_and_legacy_core_sensitive_globs() {
        let seeds = builtin_governance_seeds();
        let fe_seed = seeds
            .iter()
            .find(|s| s.profile_id == "gov-frontend-web")
            .unwrap();
        let mut legacy_fe = fe_seed.spec.clone();
        legacy_fe.guard_rules[0].repo_marker_files = vec!["frontend/src/app.js".to_string()];
        let repaired_fe_json = repair_builtin_profile_spec(
            "gov-frontend-web",
            &fe_seed.spec,
            &serde_json::to_string(&legacy_fe).unwrap(),
        )
        .expect("legacy fe-syntax-and-tests marker must repair");
        let repaired_fe: GovernanceProfileSpec = serde_json::from_str(&repaired_fe_json).unwrap();
        assert_eq!(
            repaired_fe.guard_rules[0].repo_marker_files,
            vec!["frontend/tests/run.mjs"]
        );

        let legacy_v1_globs = vec![
            "**/migrations/**".to_string(),
            "Cargo.toml".to_string(),
            "Cargo.lock".to_string(),
            "scripts/**".to_string(),
            "**/auth*".to_string(),
            "**/crypto*".to_string(),
            "**/secret*".to_string(),
            "**/redact*".to_string(),
        ];
        let legacy_v2_globs = vec![
            "**/migrations/**".to_string(),
            "Cargo.toml".to_string(),
            "Cargo.lock".to_string(),
            "go.mod".to_string(),
            "go.sum".to_string(),
            "package.json".to_string(),
            ".github/workflows/**".to_string(),
            "scripts/**".to_string(),
            "**/auth*".to_string(),
            "**/crypto*".to_string(),
            "**/secret*".to_string(),
            "**/redact*".to_string(),
        ];
        for pid in [
            "gov-core-engineering",
            "gov-frontend-web",
            "gov-rust-workspace",
            "gov-node-web-project",
        ] {
            let seed = seeds.iter().find(|s| s.profile_id == pid).unwrap();

            let mut legacy_v1 = seed.spec.clone();
            legacy_v1.review_policy.sensitive_path_globs = legacy_v1_globs.clone();
            let repaired_v1_json = repair_builtin_profile_spec(
                pid,
                &seed.spec,
                &serde_json::to_string(&legacy_v1).unwrap(),
            )
            .unwrap_or_else(|| panic!("{pid}: legacy 8-glob v1 sensitive set must upgrade"));
            let repaired_v1: GovernanceProfileSpec =
                serde_json::from_str(&repaired_v1_json).unwrap();
            assert_eq!(
                repaired_v1.review_policy.sensitive_path_globs,
                taskflow_proto::default_sensitive_path_globs(),
                "{pid}: v1 upgraded globs mismatch"
            );
            assert!(
                repair_builtin_profile_spec(pid, &seed.spec, &repaired_v1_json).is_none(),
                "{pid}: v1 repair must be idempotent"
            );

            let mut legacy_v2 = seed.spec.clone();
            legacy_v2.review_policy.sensitive_path_globs = legacy_v2_globs.clone();
            let repaired_v2_json = repair_builtin_profile_spec(
                pid,
                &seed.spec,
                &serde_json::to_string(&legacy_v2).unwrap(),
            )
            .unwrap_or_else(|| {
                panic!("{pid}: legacy 12-glob root-anchored v2 sensitive set must upgrade")
            });
            let repaired_v2: GovernanceProfileSpec =
                serde_json::from_str(&repaired_v2_json).unwrap();
            assert_eq!(
                repaired_v2.review_policy.sensitive_path_globs,
                taskflow_proto::default_sensitive_path_globs(),
                "{pid}: v2 upgraded globs mismatch"
            );
            assert!(
                repair_builtin_profile_spec(pid, &seed.spec, &repaired_v2_json).is_none(),
                "{pid}: v2 repair must be idempotent"
            );

            let mut custom_spec = seed.spec.clone();
            custom_spec.review_policy.sensitive_path_globs = vec!["custom/**".to_string()];
            assert!(
                repair_builtin_profile_spec(
                    pid,
                    &seed.spec,
                    &serde_json::to_string(&custom_spec).unwrap(),
                )
                .is_none(),
                "{pid}: user-customized sensitive_path_globs must not be overwritten"
            );
        }

        let core_seed = seeds
            .iter()
            .find(|s| s.profile_id == "gov-core-engineering")
            .unwrap();
        let mut non_builtin_v2 = core_seed.spec.clone();
        non_builtin_v2.review_policy.sensitive_path_globs = legacy_v2_globs;
        assert!(
            repair_builtin_profile_spec(
                "gov-custom-user",
                &core_seed.spec,
                &serde_json::to_string(&non_builtin_v2).unwrap(),
            )
            .is_none(),
            "non-builtin profile must not be upgraded by repair_builtin_profile_spec"
        );
    }

    #[tokio::test]
    async fn override_guard_unwraps_nested_globs_and_markers_aliases() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-NESTED-ALIAS",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".into(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();

        let nested_rule = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-lib-unit".into()),
            suggested_patch: Some(serde_json::json!({
                "rule": {
                    "globs": ["**/*.go"],
                    "markers": ["go.mod"]
                }
            })),
            sync_if_online: false,
        };
        let out1 = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &nested_rule)
            .await
            .expect("nested rule with globs/markers must unwrap and apply");
        assert!(out1.changed);
        assert!(
            out1.warnings.is_empty(),
            "unexpected warnings: {:?}",
            out1.warnings
        );
        let ov1 = out1.governance.bindings[0]
            .guard_overrides
            .iter()
            .find(|o| o.rule_id == "rust-lib-unit")
            .unwrap();
        assert_eq!(ov1.file_globs, Some(vec!["**/*.go".to_string()]));
        assert_eq!(ov1.repo_marker_files, Some(vec!["go.mod".to_string()]));

        let nested_guard_rule = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-fmt".into()),
            suggested_patch: Some(serde_json::json!({
                "guard_rule": {
                    "globs": ["src/**"],
                    "markers": ["Cargo.toml"]
                }
            })),
            sync_if_online: false,
        };
        let out2 = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &nested_guard_rule)
            .await
            .expect("nested guard_rule with globs/markers must unwrap and apply");
        assert!(out2.changed);
        assert!(
            out2.warnings.is_empty(),
            "unexpected warnings: {:?}",
            out2.warnings
        );
        let ov2 = out2.governance.bindings[0]
            .guard_overrides
            .iter()
            .find(|o| o.rule_id == "rust-fmt")
            .unwrap();
        assert_eq!(ov2.file_globs, Some(vec!["src/**".to_string()]));
        assert_eq!(ov2.repo_marker_files, Some(vec!["Cargo.toml".to_string()]));
    }

    #[tokio::test]
    async fn governance_actions_normalize_repo_selector_and_reject_invalid_values() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-REPO-SEL",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".into(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![GovernanceGuardRule {
                            rule_id: "rust-cargo-check-test".into(),
                            name: "Rust cargo check".into(),
                            file_globs: vec![],
                            cwd_scope: GuardCwdScope::DataRepo,
                            repo_selector: None,
                            repo_marker_files: vec![],
                            command: "cargo test".into(),
                            enforcement: GuardEnforcementMode::Advisory,
                            auto_run: true,
                            timeout_secs: 120,
                            platforms: vec![],
                            required_tools: vec![],
                            covers_rule_tags: Vec::new(),
                        }],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();

        // 1) Shared profile rule override: array -> cleared via [] -> include/exclude object.
        let ov_arr = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-lib-unit".into()),
            suggested_patch: Some(serde_json::json!({
                "repo_selector": ["magicrust", "magiccore"]
            })),
            sync_if_online: false,
        };
        let out_arr = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &ov_arr)
            .await
            .unwrap();
        assert!(out_arr.changed);
        assert_eq!(
            out_arr.governance.bindings[0]
                .guard_overrides
                .iter()
                .find(|o| o.rule_id == "rust-lib-unit")
                .unwrap()
                .repo_selector
                .as_deref(),
            Some("magicrust,magiccore")
        );

        let ov_clear = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-lib-unit".into()),
            suggested_patch: Some(serde_json::json!({
                "repo_selector": []
            })),
            sync_if_online: false,
        };
        let out_clear = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &ov_clear)
            .await
            .unwrap();
        assert!(out_clear.changed);
        assert_eq!(
            out_clear.governance.bindings[0]
                .guard_overrides
                .iter()
                .find(|o| o.rule_id == "rust-lib-unit")
                .unwrap()
                .repo_selector,
            None
        );

        let ov_obj = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-lib-unit".into()),
            suggested_patch: Some(serde_json::json!({
                "repo_selector": { "include": ["magic*"], "exclude": ["magicwebportal"] }
            })),
            sync_if_online: false,
        };
        let out_obj = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &ov_obj)
            .await
            .unwrap();
        assert!(out_obj.changed);
        assert_eq!(
            out_obj.governance.bindings[0]
                .guard_overrides
                .iter()
                .find(|o| o.rule_id == "rust-lib-unit")
                .unwrap()
                .repo_selector
                .as_deref(),
            Some("magic*,!magicwebportal")
        );

        // 2) Extra guard rule in-place override (screenshot scenario): array then object.
        let extra_arr = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-cargo-check-test".into()),
            suggested_patch: Some(serde_json::json!({
                "repo_selector": ["magicrust", "magiccore"]
            })),
            sync_if_online: false,
        };
        let out_extra_arr = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &extra_arr)
            .await
            .unwrap();
        assert!(out_extra_arr.changed);
        assert_eq!(
            out_extra_arr.governance.bindings[0]
                .extra_guard_rules
                .iter()
                .find(|r| r.rule_id == "rust-cargo-check-test")
                .unwrap()
                .repo_selector
                .as_deref(),
            Some("magicrust,magiccore")
        );

        let extra_obj = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-cargo-check-test".into()),
            suggested_patch: Some(serde_json::json!({
                "repo_selector": { "include": ["magic*"], "exclude": ["magicwebportal"] }
            })),
            sync_if_online: false,
        };
        let out_extra_obj = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &extra_obj)
            .await
            .unwrap();
        assert!(out_extra_obj.changed);
        assert_eq!(
            out_extra_obj.governance.bindings[0]
                .extra_guard_rules
                .iter()
                .find(|r| r.rule_id == "rust-cargo-check-test")
                .unwrap()
                .repo_selector
                .as_deref(),
            Some("magic*,!magicwebportal")
        );

        // 3) ADD_GUARD_RULE with array repo_selector.
        let add_arr = ApplyWorkspaceGovernanceActionRequest {
            kind: "ADD_GUARD_RULE".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("custom-rust-check".into()),
            suggested_patch: Some(serde_json::json!({
                "command": "cargo check",
                "repo_selector": ["magicrust", "magiccore"]
            })),
            sync_if_online: false,
        };
        let out_add = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &add_arr)
            .await
            .unwrap();
        assert!(out_add.changed);
        assert_eq!(
            out_add.governance.bindings[0]
                .extra_guard_rules
                .iter()
                .find(|r| r.rule_id == "custom-rust-check")
                .unwrap()
                .repo_selector
                .as_deref(),
            Some("magicrust,magiccore")
        );

        // 4) Invalid values fail closed with InvalidRequest across override and add paths.
        for bad in [
            serde_json::json!(123),
            serde_json::json!({ "unknown": ["a"] }),
            serde_json::json!(["*[invalid-glob"]),
        ] {
            let bad_ov = ApplyWorkspaceGovernanceActionRequest {
                kind: "OVERRIDE_GUARD".into(),
                target_profile_id: Some("rust-workspace".into()),
                rule_id: Some("rust-lib-unit".into()),
                suggested_patch: Some(serde_json::json!({ "repo_selector": bad.clone() })),
                sync_if_online: false,
            };
            assert!(
                matches!(
                    repo.apply_workspace_governance_action_atomic(&ws.workspace_id, &bad_ov)
                        .await,
                    Err(TaskFlowError::InvalidRequest(_))
                ),
                "expected InvalidRequest for OVERRIDE_GUARD {bad}"
            );

            let bad_add = ApplyWorkspaceGovernanceActionRequest {
                kind: "ADD_GUARD_RULE".into(),
                target_profile_id: Some("rust-workspace".into()),
                rule_id: Some("bad-rule".into()),
                suggested_patch: Some(serde_json::json!({
                    "command": "cargo check",
                    "repo_selector": bad.clone()
                })),
                sync_if_online: false,
            };
            assert!(
                matches!(
                    repo.apply_workspace_governance_action_atomic(&ws.workspace_id, &bad_add)
                        .await,
                    Err(TaskFlowError::InvalidRequest(_))
                ),
                "expected InvalidRequest for ADD_GUARD_RULE {bad}"
            );
        }
    }

    #[tokio::test]
    async fn collect_unsupported_patch_keys_uses_exact_case_matching() {
        let mut map = serde_json::Map::new();
        map.insert("enforcement".into(), serde_json::json!("ADVISORY"));
        map.insert("Timeout_Secs".into(), serde_json::json!(300));
        map.insert("Cwd_Scope".into(), serde_json::json!("WORKSPACE"));
        let unknown =
            collect_unsupported_patch_keys(&map, &["enforcement", "timeout_secs", "cwd_scope"]);
        assert_eq!(unknown, vec!["Cwd_Scope", "Timeout_Secs"]);

        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let (ws, _) = repo
            .create_workspace(
                dummy_ws_req(
                    "WS-EXACT-CASE",
                    vec![WorkspaceGovernanceBindingInput {
                        profile_id: "gov-rust-workspace".into(),
                        version_mode: GovernanceVersionMode::FollowLatest,
                        pinned_revision: None,
                        enabled: true,
                        disabled_guard_rule_ids: vec![],
                        extra_charter_rules: vec![],
                        guard_overrides: vec![],
                        extra_guard_rules: vec![],
                        sort_order: 1,
                    }],
                ),
                None,
            )
            .await
            .unwrap();

        let ov_req = ApplyWorkspaceGovernanceActionRequest {
            kind: "OVERRIDE_GUARD".into(),
            target_profile_id: Some("rust-workspace".into()),
            rule_id: Some("rust-lib-unit".into()),
            suggested_patch: Some(serde_json::json!({
                "Timeout_Secs": 300,
                "Cwd_Scope": "WORKSPACE",
                "enforcement": "ADVISORY"
            })),
            sync_if_online: false,
        };
        let ov_out = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &ov_req)
            .await
            .unwrap();
        assert!(ov_out.changed);
        let ov = ov_out.governance.bindings[0]
            .guard_overrides
            .iter()
            .find(|o| o.rule_id == "rust-lib-unit")
            .unwrap();
        assert_eq!(ov.enforcement, Some(GuardEnforcementMode::Advisory));
        assert_eq!(ov.timeout_secs, None);
        assert!(
            ov_out.warnings.iter().any(|w| w.contains("Timeout_Secs")
                && w.contains("Cwd_Scope")
                && w.contains("cwd_scope")),
            "expected warnings for mixed-case keys, got: {:?}",
            ov_out.warnings
        );

        let tune_req = ApplyWorkspaceGovernanceActionRequest {
            kind: "REVIEW_POLICY_TUNE".into(),
            target_profile_id: None,
            rule_id: None,
            suggested_patch: Some(serde_json::json!({
                "Auto_Review_Mode": "ALWAYS",
                "diff_lines_threshold": 80
            })),
            sync_if_online: false,
        };
        let tune_out = repo
            .apply_workspace_governance_action_atomic(&ws.workspace_id, &tune_req)
            .await
            .unwrap();
        assert!(tune_out.changed);
        assert!(
            tune_out
                .warnings
                .iter()
                .any(|w| w.contains("Auto_Review_Mode")),
            "expected warning for mixed-case Auto_Review_Mode, got: {:?}",
            tune_out.warnings
        );
    }

    #[tokio::test]
    async fn gov_frontend_web_display_name_clarified_and_respects_custom_rename() {
        let repo = TaskFlowRepo::connect("sqlite::memory:").await.unwrap();
        let detail = repo
            .get_governance_profile_detail("gov-frontend-web")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(detail.profile.slug, "frontend-web");
        assert_eq!(detail.profile.name, "TaskFlow 零构建前端质量守卫");
        assert_eq!(
            detail.profile.tags,
            vec![
                "frontend",
                "zero-build",
                "taskflow-layout",
                "csp",
                "modal",
                "ui",
            ]
        );
        assert!(detail.profile.description.contains("零构建"));
        assert!(detail.profile.description.contains("package.json"));

        // Legacy default metadata (name, tags, description) upgrades automatically on re-seed.
        sqlx::query(
            "UPDATE governance_profiles SET name = 'Web 前端质量守卫', tags_json = '[\"frontend\",\"csp\",\"modal\",\"ui\"]', description = '面向 TaskFlow Console / 原生 Web 前端的 CSP 零内联脚本守卫、语法单测门禁与交互自检。' WHERE profile_id = 'gov-frontend-web'",
        )
        .execute(&repo.pool)
        .await
        .unwrap();
        repo.seed_builtin_governance_profiles().await.unwrap();
        let upgraded = repo
            .get_governance_profile_detail("gov-frontend-web")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(upgraded.profile.name, "TaskFlow 零构建前端质量守卫");
        assert_eq!(
            upgraded.profile.tags,
            vec![
                "frontend",
                "zero-build",
                "taskflow-layout",
                "csp",
                "modal",
                "ui",
            ]
        );
        assert!(
            upgraded
                .profile
                .description
                .contains("不适用于 Astro/Vite/Umi")
        );

        // Custom admin-edited name, tags, and description must NOT be overwritten on re-seed.
        sqlx::query(
            "UPDATE governance_profiles SET name = '团队自定义前端守卫', tags_json = '[\"team\",\"custom-fe\"]', description = '团队自定义描述' WHERE profile_id = 'gov-frontend-web'",
        )
        .execute(&repo.pool)
        .await
        .unwrap();
        repo.seed_builtin_governance_profiles().await.unwrap();
        let custom = repo
            .get_governance_profile_detail("gov-frontend-web")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(custom.profile.name, "团队自定义前端守卫");
        assert_eq!(custom.profile.tags, vec!["team", "custom-fe"]);
        assert_eq!(custom.profile.description, "团队自定义描述");
    }
}
