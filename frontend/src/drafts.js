/**
 * TaskFlow v2.4 — Draft Inbox, Lifecycle Sync, Interactive Checklist, Dispatch Handover,
 * Terminal Draft Cleanup (Dry-Run + Policy) & Webhook UI Module.
 */

function stripDraftPreviewMarkdown(raw) {
  const codeSpans = [];
  let s = String(raw || '')
    .replace(/```[\s\S]*?```/g, ' ')
    .replace(/`([^`\n]*)`/g, (_, code) => {
      const idx = codeSpans.push(code) - 1;
      return `\u0000CODE${idx}\u0000`;
    });
  s = s
    .replace(/!\[([^\]]*)\]\([^)]*\)/g, '$1')
    .replace(/\[([^\]]+)\]\([^)]*\)/g, '$1')
    .replace(/^\s{0,3}(?:#{1,6}\s+|>\s*|[-*+]\s+|\d+\.\s+)/gm, '')
    .replace(/\*\*\*([^*\n]+)\*\*\*/g, '$1')
    .replace(/\*\*([^*\n]+)\*\*/g, '$1')
    .replace(/(^|[^\w])__([^_\n]+)__(?=[^\w]|$)/g, '$1$2')
    .replace(/~~([^~\n]+)~~/g, '$1')
    .replace(/(^|[^\w*])\*([^*\n]+)\*(?=[^\w*]|$)/g, '$1$2')
    .replace(/(^|[^\w])_([^_\n]+)_(?=[^\w]|$)/g, '$1$2')
    .replace(/\u0000CODE(\d+)\u0000/g, (_, idx) => codeSpans[Number(idx)] ?? '')
    .replace(/\s+/g, ' ')
    .trim();
  return s;
}

function isSyntheticL1DispatchHint(item) {
  const s = String(item || '').trim();
  return (
    (s.startsWith('已绑定目标工作区') && s.endsWith('，可直接确认分派执行')) ||
    (s.startsWith('核对推荐工作区「') && s.endsWith('后确认分派')) ||
    s === '确认保留备忘或手动选择归属工作区' ||
    s.startsWith('正式分派时同步交接附件至目标工作区 drafts/')
  );
}

function getVisibleDraftActionEntries(d) {
  const items = Array.isArray(d?.action_items) ? d.action_items : [];
  const doneArr = Array.isArray(d?.action_items_done) ? d.action_items_done : [];
  const entries = [];
  for (let idx = 0; idx < items.length; idx += 1) {
    const text = String(items[idx] || '').trim();
    if (!text || isSyntheticL1DispatchHint(text)) continue;
    entries.push({ text, idx, done: Boolean(doneArr[idx]) });
  }
  return entries;
}

const DOMAIN_META = {
  WORK: { label: '工作', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  LIFE: { label: '生活', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  PERSONAL: { label: '个人', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  OTHER: { label: '其他', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const KIND_META = {
  IDEA: { label: '想法', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  ISSUE: { label: '问题', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
  TODO: { label: '待办', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  NOTE: { label: '备忘', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const STATUS_META = {
  CAPTURED: { label: '待整理', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  TRIAGED: { label: '已整理待确认', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  DISPATCHED: { label: '已分派', cls: 'bg-teal-50 text-teal-700 border-teal-200' },
  COMPLETED: { label: '已完成', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  KEPT: { label: '备忘保留', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  MERGED: { label: '已合并溯源', cls: 'bg-slate-100 text-slate-600 border-slate-200' },
  ARCHIVED: { label: '已归档', cls: 'bg-slate-100 text-slate-500 border-slate-200' },
};

function resolveDraftCardStatusMeta(d) {
  if (d?.status === 'DISPATCHED') {
    const st = d.execution?.summary_state || 'QUEUED';
    switch (st) {
      case 'AWAITING_REVIEW':
        return { label: '待验收', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' };
      case 'RUNNING':
        return { label: '运行中', cls: 'bg-teal-50 text-teal-700 border-teal-200' };
      case 'QUEUED':
        return { label: '排队中', cls: 'bg-sky-50 text-sky-700 border-sky-200' };
      case 'PAUSED':
        return { label: '已暂停', cls: 'bg-slate-100 text-slate-700 border-slate-300' };
      case 'AWAITING_INPUT':
        return { label: '待审批', cls: 'bg-violet-50 text-violet-700 border-violet-200' };
      case 'FAILED':
        return { label: '执行失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' };
      case 'TARGET_DELETED':
        return { label: '目标已删', cls: 'bg-amber-50 text-amber-800 border-amber-300' };
      default:
        return STATUS_META.DISPATCHED;
    }
  }
  return STATUS_META[d?.status] || STATUS_META.CAPTURED;
}

function isDraftSelectableForBatch(d) {
  return Boolean(d) && (d.status !== 'DISPATCHED' || d.execution?.summary_state === 'AWAITING_REVIEW');
}

const EXEC_STATE_META = {
  RUNNING: { label: '运行中', cls: 'bg-teal-50 text-teal-700 border-teal-200', dot: 'bg-teal-500 animate-pulse' },
  AWAITING_INPUT: { label: '待人工审批', cls: 'bg-violet-50 text-violet-700 border-violet-300', dot: 'bg-violet-600 animate-pulse' },
  AWAITING_REVIEW: { label: '已执行 · 待验收', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200', dot: 'bg-indigo-500' },
  FAILED: { label: '执行失败', cls: 'bg-rose-50 text-rose-700 border-rose-200', dot: 'bg-rose-500' },
  PAUSED: { label: '已暂停', cls: 'bg-amber-50 text-amber-700 border-amber-200', dot: 'bg-amber-500' },
  QUEUED: { label: '排队等待', cls: 'bg-slate-100 text-slate-700 border-slate-200', dot: 'bg-slate-400' },
  COMPLETED: { label: '目标已完成', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200', dot: 'bg-emerald-500' },
  TARGET_DELETED: { label: '关联目标已删除', cls: 'bg-amber-50 text-amber-800 border-amber-300', dot: 'bg-amber-500' },
};

const COMPLETED_BY_LABELS = {
  AUTO_ITEM_COMPLETED: '自动完成 · 任务项完成',
  AUTO_ITEM_SKIPPED: '自动完成 · 任务项跳过',
  AUTO_TASK_COMPLETED: '自动完成 · 工作任务完成',
  AUTO_WORKSPACE_COMPLETED: '自动完成 · 工作区完成',
  MANUAL_REVIEW: '人工验收完成',
  MANUAL: '手动标为完成',
};

const REVIEW_STATUS_META = {
  PASSED: { label: '自动核验通过', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  MAIN_REVIEWED: { label: 'main 已验收整理', cls: 'bg-teal-50 text-teal-800 border-teal-200' },
  GAPS_FOUND: { label: '核验发现遗漏', cls: 'bg-amber-50 text-amber-800 border-amber-300' },
  AWAITING_HUMAN_ACTION: { label: '等待人工补充 · 可手动续轮', cls: 'bg-violet-50 text-violet-800 border-violet-300' },
  AUTO_FOLLOWUP_TRIGGERED: { label: '已自动补充执行', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  MANUAL_FOLLOWUP: { label: '已发起补充执行', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
};

const SUBSESSION_RECLAIM_META = {
  ACTIVE: { label: '临时子会话运行中', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  PENDING_MAIN_RECLAIM: { label: '待 main 验收回收', cls: 'bg-amber-50 text-amber-800 border-amber-200' },
  MAIN_RECLAIMING: { label: 'main 验收回收中', cls: 'bg-indigo-50 text-indigo-800 border-indigo-200' },
  RECLAIMED: { label: 'main 已回收·待销毁', cls: 'bg-teal-50 text-teal-800 border-teal-200' },
  DESTROYED: { label: '临时子会话已自动销毁', cls: 'bg-slate-100 text-slate-600 border-slate-200' },
  RECLAIM_FAILED: { label: 'main 验收回收失败', cls: 'bg-rose-50 text-rose-800 border-rose-200' },
};

const SOURCE_LABELS = {
  WEB_QUICK: '随手记',
  WEB_INBOX: '收件箱',
  WEBHOOK: 'Webhook',
  SHORTCUT: '快捷指令',
  MERGE: '多条合并',
  SELF_INSPECTION: '平台自检',
  WORKSPACE_HANDOFF: '工作区交接',
};

function escapeDraftOriginHtml(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;');
}

function renderDraftOriginBannerHtml(d, wsList, opts = {}) {
  const origin = d?.origin;
  if (!origin || !origin.origin_workspace_id) return '';
  const escFn = typeof opts.esc === 'function' ? opts.esc : escapeDraftOriginHtml;
  const wsMatch = Array.isArray(wsList)
    ? wsList.find(w => w.workspace_id === origin.origin_workspace_id)
    : null;
  const originLabel = origin.origin_workspace_name || wsMatch?.name || origin.origin_workspace_id;
  const refs = [];
  if (origin.origin_task_id) refs.push(`任务 ${origin.origin_task_id}`);
  if (origin.origin_item_id) refs.push(`执行项 ${origin.origin_item_id}`);
  if (origin.origin_turn_index != null) refs.push(`轮次 #${origin.origin_turn_index}`);
  if (Number(origin.handoff_depth) > 0) refs.push(`链深 ${origin.handoff_depth}`);
  const targetHint = origin.target_workspace_hint
    ? `<span class="text-cyan-800"> · 建议目标：<b>${escFn(origin.target_workspace_hint)}</b></span>`
    : '';
  const compact = Boolean(opts.compact);
  return `
    <div class="px-3 py-2 rounded-lg border border-cyan-200 bg-cyan-50/75 text-cyan-950 ${compact ? 'text-[11px]' : 'text-xs'} space-y-1">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="min-w-0">
          <span class="font-semibold text-cyan-900">↗ 跨工作区交接来源：</span>
          <button type="button" data-draft-act="open-origin-ws" data-ws-id="${escFn(origin.origin_workspace_id)}" data-session-key="${escFn(origin.origin_session_key || '')}" class="font-semibold text-indigo-700 hover:underline">${escFn(originLabel)}</button>
          <span class="badge-mono text-[10px] text-cyan-800">(${escFn(origin.origin_workspace_id)})</span>
          ${refs.length ? `<span class="text-[10.5px] text-cyan-800"> · ${escFn(refs.join(' / '))}</span>` : ''}
          ${targetHint}
        </div>
      </div>
      ${origin.reason_outside_workspace ? `<div class="text-cyan-900/90 leading-relaxed"><span class="font-semibold">需跨区收口原因：</span>${escFn(origin.reason_outside_workspace)}</div>` : ''}
    </div>
  `;
}

const DISPATCH_PREF_KEY = 'taskflow.draft.dispatch.prefs.v2';

function readDispatchPrefs() {
  try {
    const raw = localStorage.getItem(DISPATCH_PREF_KEY);
    if (!raw) return {};
    const obj = JSON.parse(raw);
    return obj && typeof obj === 'object' ? obj : {};
  } catch (_) {
    return {};
  }
}

function writeDispatchPrefs(patch) {
  try {
    const cur = readDispatchPrefs();
    localStorage.setItem(DISPATCH_PREF_KEY, JSON.stringify({ ...cur, ...patch }));
  } catch (_) {}
}

function fmtBytes(bytes) {
  const n = Number(bytes || 0);
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function fmtShortTime(ts) {
  return String(ts || '').replace('T', ' ').slice(0, 16);
}

export function initDraftsModule(ctx) {
  const {
    api,
    state,
    esc,
    toast,
    openModal,
    closeModal,
    openConfirm,
    copyTextWithFallback,
    refreshData,
    openWorkspaceFiles,
    openLiveConsole,
    openCreateWorkspacePrefill,
    stripPreviewMarkdown,
    renderMarkdownSafe,
    hydrateMarkdownDiagrams,
    applySandboxedHtmlIframe: applySandboxedHtmlIframeFn,
    getActiveWorkspaceId,
    onDraftsMutated,
  } = ctx;
  const notifyDraftsMutated = wsId => {
    if (typeof onDraftsMutated === 'function') onDraftsMutated(wsId || null);
  };
  const cleanPreviewMd =
    typeof stripPreviewMarkdown === 'function' ? stripPreviewMarkdown : stripDraftPreviewMarkdown;
  const safeMdRenderer =
    typeof renderMarkdownSafe === 'function'
      ? renderMarkdownSafe
      : (typeof window !== 'undefined' && typeof window.feRenderMarkdownSafe === 'function'
          ? window.feRenderMarkdownSafe
          : null);
  const safeDiagramHydrator =
    typeof hydrateMarkdownDiagrams === 'function'
      ? hydrateMarkdownDiagrams
      : (typeof window !== 'undefined' && typeof window.hydrateMarkdownDiagrams === 'function'
          ? window.hydrateMarkdownDiagrams
          : null);

  const ds = {
    subTab: 'PENDING',
    execState: 'ALL',
    domain: 'ALL',
    kind: 'ALL',
    workspace: 'ALL',
    sortBy: 'updated_desc',
    hasAttachments: false,
    search: '',
    pageLimit: 50,
    qcContextWorkspaceId: '',
    exhausted: false,
    entries: [],
    counts: {
      pending: 0,
      dispatched: 0,
      dispatched_attention: 0,
      dispatched_awaiting_review: 0,
      completed: 0,
      kept: 0,
      merged: 0,
      archived: 0,
      cleanable_terminal: 0,
      all: 0,
      with_attachments: 0,
      life_personal: 0,
    },
    selectedIds: new Set(),
    mergeTargetIds: [],
    activeDraft: null,
    detailTab: 'organized',
    dispatchDraft: null,
    dispatchTasks: [],
    dispatchTasksCache: {},
    completeDraft: null,
    followupDraft: null,
    cleanupTab: 'manual',
    cleanupForm: {
      statuses: ['COMPLETED', 'MERGED', 'ARCHIVED'],
      olderThanDays: 30,
      domain: 'ALL',
      preserveRetained: true,
    },
    cleanupPreview: null,
    cleanupPreviewLoading: false,
    cleanupArmed: false,
    cleanupSamplesExpanded: false,
    cleanupPreviewTimer: null,
    cleanupSettings: null,
    triageSettings: null,
    ingestTokens: [],
    latestPlaintextToken: null,
    webhookExampleTab: 'curl-json',
    qcFiles: [],
    qcSubmitting: false,
    qcDispatchTouched: false,
    qcMentionState: null,
    previewUrls: [],
    wsFilterSig: '',
    _lastInboxSig: '',
    searchTimer: null,
    triagePollTimer: null,
    staleMatchCount: 0,
    workspaceCatalogRev: 1,
    rerouteDraft: null,
    rerouteSubmitting: false,
    detailDirty: false,
    detailPendingUpdate: null,
    listReqSeq: 0,
    attPreviewSeq: 0,
    dispatchRenderSeq: 0,
    attHtmlAllowScripts: false,
  };

  const QC_DRAFT_STORAGE_KEY = 'taskflow_qc_draft_text_v1';

  function saveQcDraftText(val) {
    try {
      if (val && val.trim()) localStorage.setItem(QC_DRAFT_STORAGE_KEY, val);
      else localStorage.removeItem(QC_DRAFT_STORAGE_KEY);
    } catch (_) {}
  }

  function loadQcDraftText() {
    try {
      return localStorage.getItem(QC_DRAFT_STORAGE_KEY) || '';
    } catch (_) {
      return '';
    }
  }

  function setQcError(msg) {
    const bar = document.getElementById('qc-error-bar');
    const txt = document.getElementById('qc-error-text');
    if (!bar || !txt) return;
    if (msg) {
      txt.textContent = msg;
      bar.classList.remove('hidden');
    } else {
      txt.textContent = '';
      bar.classList.add('hidden');
    }
  }

  function isDetailDrawerOpen() {
    const el = document.getElementById('draft-detail-drawer');
    return Boolean(el && !el.classList.contains('hidden'));
  }

  function hasPendingOrRunningTriage() {
    const inList = (ds.entries || []).some(
      d => d.triage_status === 'PENDING' || d.triage_status === 'RUNNING'
    );
    const inActive =
      isDetailDrawerOpen() &&
      ds.activeDraft &&
      (ds.activeDraft.triage_status === 'PENDING' || ds.activeDraft.triage_status === 'RUNNING');
    return inList || Boolean(inActive);
  }

  function stopTriagePolling() {
    if (ds.triagePollTimer) {
      clearInterval(ds.triagePollTimer);
      ds.triagePollTimer = null;
    }
  }

  function syncTriagePolling() {
    if (state.activeTab === 'drafts' && hasPendingOrRunningTriage()) {
      if (!ds.triagePollTimer) {
        ds.triagePollTimer = setInterval(() => {
          if (state.activeTab !== 'drafts' || !hasPendingOrRunningTriage()) {
            stopTriagePolling();
            return;
          }
          refreshDraftsBadge();
        }, 2500);
      }
    } else {
      stopTriagePolling();
    }
  }

  function renderDetailStaleNotice() {
    const slot = document.getElementById('dd-stale-notice-slot');
    if (!slot) return;
    if (!ds.detailPendingUpdate) {
      slot.innerHTML = '';
      return;
    }
    slot.innerHTML = `
      <div class="px-3 py-2 rounded-xl border border-indigo-200 bg-indigo-50 text-indigo-900 text-[11px] flex flex-wrap items-center justify-between gap-2">
        <span>✨ 后台整理已更新此草案（为保护您未保存的编辑内容，暂未自动覆盖）</span>
        <button id="dd-apply-stale-update-btn" type="button" class="px-2.5 py-1 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">刷新查看最新结果</button>
      </div>
    `;
  }

  function revokePreviewUrl() {
    for (const u of ds.previewUrls) {
      URL.revokeObjectURL(u);
    }
    ds.previewUrls = [];
  }

  function cleanupModal(id) {
    if (id === 'draft-att-preview-modal') {
      ds.attPreviewSeq++;
      revokePreviewUrl();
      const bodyEl = document.getElementById('draft-att-prev-body');
      if (bodyEl) bodyEl.innerHTML = '';
    } else if (id === 'draft-detail-drawer') {
      ds.activeDraft = null;
      ds.detailDirty = false;
      ds.detailPendingUpdate = null;
      syncTriagePolling();
    } else if (id === 'draft-reroute-modal') {
      ds.rerouteDraft = null;
    } else if (id === 'draft-webhook-drawer') {
      ds.latestPlaintextToken = null;
    } else if (id === 'draft-merge-modal') {
      ds.mergeTargetIds = [];
    } else if (id === 'draft-complete-modal') {
      ds.completeDraft = null;
    } else if (id === 'draft-followup-modal') {
      ds.followupDraft = null;
    } else if (id === 'draft-cleanup-modal') {
      clearTimeout(ds.cleanupPreviewTimer);
      ds.cleanupArmed = false;
    }
  }

  function pruneSelectedIds() {
    const eligible = new Set(
      (ds.entries || [])
        .filter(isDraftSelectableForBatch)
        .map(d => d.draft_id)
    );
    for (const id of Array.from(ds.selectedIds)) {
      if (!eligible.has(id)) ds.selectedIds.delete(id);
    }
  }

  function allWorkspaces() {
    return state.allWorkspaces?.length ? state.allWorkspaces : state.workspaces || [];
  }

  function buildListQuery() {
    return {
      status: ds.subTab,
      exec_state: ds.subTab === 'DISPATCHED' && ds.execState !== 'ALL' ? ds.execState : undefined,
      domain: ds.domain !== 'ALL' ? ds.domain : undefined,
      kind: ds.kind !== 'ALL' ? ds.kind : undefined,
      matched_workspace_id: ds.workspace !== 'ALL' ? ds.workspace : undefined,
      has_attachments: ds.hasAttachments ? 'true' : undefined,
      sort_by: ds.sortBy || 'updated_desc',
      q: ds.search.trim() || undefined,
      limit: ds.pageLimit,
    };
  }

  function updateBadges() {
    const pending = Number(ds.counts?.pending || 0);
    const awaitingReview = Number(ds.counts?.dispatched_awaiting_review || 0);
    const attention = Number(ds.counts?.dispatched_attention || 0);
    const navBadge = document.getElementById('nav-drafts-badge');
    if (navBadge) {
      const totalBadge = pending + awaitingReview + attention;
      navBadge.textContent = String(totalBadge);
      navBadge.classList.toggle('hidden', totalBadge === 0);
      const parts = [];
      if (pending > 0) parts.push(`待处理 ${pending}`);
      if (awaitingReview > 0) parts.push(`待验收 ${awaitingReview}`);
      if (attention > 0) parts.push(`已分派需关注 ${attention}`);
      navBadge.title = parts.length ? parts.join('，') : '待处理 0';
    }
    const cleanable = Number(ds.counts?.cleanable_terminal || 0);
    const cleanBadge = document.getElementById('draft-cleanup-badge');
    const cleanBtn = document.getElementById('open-draft-cleanup-btn');
    if (cleanBadge) {
      cleanBadge.textContent = String(cleanable);
      cleanBadge.className = `badge-mono px-1.5 py-0 rounded-full text-[10px] ${
        cleanable > 0 ? 'bg-rose-600 text-white' : 'bg-slate-200 text-slate-600'
      }`;
    }
    if (cleanBtn) {
      cleanBtn.className = `inline-flex items-center gap-1.5 px-3 py-1.5 rounded-lg border font-semibold ${
        cleanable > 0
          ? 'border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100'
          : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-50'
      }`;
    }

    const mode = ds.triageSettings?.mode || 'RULES_ONLY';
    const modeLabelMap = {
      RULES_ONLY: '规则保底 (RULES_ONLY)',
      LLM_API: 'LLM API (共享资源)',
      ACP_AGENT: 'ACP Agent (只读沙箱)',
      SELF_INSPECTION: '平台自检 (SELF_INSPECTION)',
      WORKSPACE_HANDOFF: '工作区交接 (WORKSPACE_HANDOFF)',
    };
    const pill = document.getElementById('draft-triage-mode-pill');
    if (pill) pill.textContent = `整理引擎：${modeLabelMap[mode] || mode}`;
    const qcLbl = document.getElementById('qc-engine-label');
    if (qcLbl) qcLbl.textContent = mode;
  }

  async function refreshDraftsBadge() {
    try {
      const seq = ++ds.listReqSeq;
      const onDraftsTab = state.activeTab === 'drafts';
      const query = onDraftsTab ? buildListQuery() : { limit: 1 };
      const [resp, cfg] = await Promise.all([
        api.listDrafts(query),
        ds.triageSettings
          ? Promise.resolve(ds.triageSettings)
          : api.getDraftTriageSettings().catch(() => ds.triageSettings),
      ]);
      if (seq !== ds.listReqSeq) return;
      ds.counts = resp.counts || ds.counts;
      ds.staleMatchCount = Number(resp.stale_match_count || 0);
      ds.workspaceCatalogRev = Number(resp.workspace_catalog_rev || ds.workspaceCatalogRev || 1);
      if (cfg) ds.triageSettings = cfg;
      updateBadges();
      if (onDraftsTab) {
        ds.entries = resp.entries || [];
        pruneSelectedIds();
        renderInbox();
      }
      // Keep open detail drawer synchronized if open (never wipe unsaved or focused user edits)
      const detailDrawer = document.getElementById('draft-detail-drawer');
      if (ds.activeDraft && detailDrawer && !detailDrawer.classList.contains('hidden')) {
        const activeEl = document.activeElement;
        const userEditing =
          ds.detailDirty ||
          Boolean(
            activeEl &&
              detailDrawer.contains(activeEl) &&
              ['INPUT', 'TEXTAREA', 'SELECT'].includes(activeEl.tagName)
          );
        let fresh = ds.entries.find(x => x.draft_id === ds.activeDraft.draft_id);
        if (
          !fresh &&
          (ds.activeDraft.triage_status === 'PENDING' || ds.activeDraft.triage_status === 'RUNNING')
        ) {
          fresh = await api.getDraft(ds.activeDraft.draft_id).catch(() => null);
        }
        if (fresh && fresh.updated_at !== ds.activeDraft.updated_at) {
          if (userEditing) {
            ds.detailPendingUpdate = fresh;
            renderDetailStaleNotice();
          } else {
            ds.activeDraft = fresh;
            ds.detailPendingUpdate = null;
            renderDraftDetail();
          }
        }
      }
      syncTriagePolling();
    } catch (_) {}
  }

  async function loadDraftsView() {
    try {
      const seq = ++ds.listReqSeq;
      const [resp, cfg] = await Promise.all([
        api.listDrafts(buildListQuery()),
        api.getDraftTriageSettings().catch(() => ds.triageSettings),
      ]);
      if (seq !== ds.listReqSeq) return;
      ds.entries = resp.entries || [];
      ds.counts = resp.counts || ds.counts;
      ds.staleMatchCount = Number(resp.stale_match_count || 0);
      ds.workspaceCatalogRev = Number(resp.workspace_catalog_rev || ds.workspaceCatalogRev || 1);
      pruneSelectedIds();
      if (cfg) ds.triageSettings = cfg;
      updateBadges();
      renderInbox();
      if (ds._pendingHighlightDraftId) {
        const targetDraftId = ds._pendingHighlightDraftId;
        const card = document
          .getElementById('draft-list')
          ?.querySelector?.(`[data-draft-card="${targetDraftId}"]`);
        if (card) {
          ds._pendingHighlightDraftId = '';
          card.classList?.remove?.('todo-jump-highlight');
          card.classList?.add?.('todo-jump-highlight');
          card.scrollIntoView?.({ behavior: 'smooth', block: 'center' });
          setTimeout(() => card.classList?.remove?.('todo-jump-highlight'), 2400);
        }
      }
      syncTriagePolling();
    } catch (err) {
      toast(`加载草案失败: ${err.message}`, true);
    }
  }

  function resolveExecStateLabel(ex, summaryState) {
    if (summaryState === 'AWAITING_REVIEW') {
      return ex?.item_status === 'SESSION_IDLE' ? 'ACP 已回复 · 待验收' : '任务已执行 · 待验收';
    }
    return (EXEC_STATE_META[summaryState] || EXEC_STATE_META.QUEUED).label;
  }

  function renderDispatchedFooter(d, wsList) {
    const ex = d.execution || {};
    const wsName =
      ex.workspace_name ||
      wsList.find(w => w.workspace_id === d.dispatched_workspace_id)?.name ||
      d.dispatched_workspace_id ||
      '--';
    const summaryState = ex.summary_state || 'QUEUED';
    const em = EXEC_STATE_META[summaryState] || EXEC_STATE_META.QUEUED;
    const pct =
      ex.item_progress_pct != null
        ? ex.item_progress_pct
        : ex.task_progress_pct != null
          ? ex.task_progress_pct
          : null;
    const wsId = d.dispatched_workspace_id || '';
    const rawSessionKey = ex.session_key || d.dispatched_session_key || '';
    const subDestroyed =
      Boolean(rawSessionKey.trim().toLowerCase().startsWith('draft-')) &&
      (d.subsession_reclaim_status === 'DESTROYED' || ex.subsession_reclaim_status === 'DESTROYED');
    const sessionKey = subDestroyed ? 'main' : rawSessionKey;
    const reclaimMeta = d.subsession_reclaim_status
      ? SUBSESSION_RECLAIM_META[d.subsession_reclaim_status]
      : null;
    const filePath = d.dispatched_commit_sha ? `drafts/${d.draft_id}/DRAFT.md` : '';

    let bgCls = 'bg-teal-50/70 border-teal-200';
    if (summaryState === 'AWAITING_INPUT') bgCls = 'bg-violet-50/80 border-violet-300';
    else if (summaryState === 'FAILED') bgCls = 'bg-rose-50/80 border-rose-200';
    else if (summaryState === 'TARGET_DELETED') bgCls = 'bg-amber-50/80 border-amber-300';
    else if (summaryState === 'AWAITING_REVIEW') bgCls = 'bg-indigo-50/70 border-indigo-200';

    let detailLine = '';
    if (summaryState === 'RUNNING' && pct != null) {
      detailLine = `
        <div class="w-full flex items-center gap-2 mt-1">
          <div class="flex-1 h-1.5 rounded-full bg-teal-200/70 overflow-hidden">
            <div class="h-full rounded-full bg-teal-600 transition-all" style="width:${Math.max(4, Math.min(100, pct))}%"></div>
          </div>
          <span class="badge-mono text-[10.5px] font-bold text-teal-800">${pct}%</span>
        </div>
      `;
    } else if (summaryState === 'AWAITING_REVIEW' && ex.outcome_preview) {
      const previewPrefix = ex.item_status === 'SESSION_IDLE' ? '最新回复：' : '执行摘要：';
      const cleanPreview = cleanPreviewMd(ex.outcome_preview);
      detailLine = `<div class="w-full mt-1 px-2.5 py-1.5 rounded-lg bg-white/90 border border-indigo-200 text-slate-700 text-[11px] line-clamp-2"><span class="font-semibold text-indigo-700">${previewPrefix}</span>${esc(cleanPreview)}</div>`;
    } else if (summaryState === 'FAILED' && ex.last_error) {
      detailLine = `<div class="w-full mt-1 px-2.5 py-1.5 rounded-lg bg-white/90 border border-rose-200 text-rose-800 text-[11px] line-clamp-2"><span class="font-semibold">失败原因：</span>${esc(ex.last_error)}</div>`;
    } else if (summaryState === 'TARGET_DELETED') {
      detailLine = `<div class="w-full mt-1 text-[11px] text-amber-800">原关联的工作区或任务已被删除，可退回待处理重新分派，或直接归档清理。</div>`;
    }
    const reviewNoteLine =
      d.last_review_note && (summaryState === 'AWAITING_REVIEW' || d.last_review_status === 'GAPS_FOUND' || d.last_review_status === 'AWAITING_HUMAN_ACTION' || d.last_review_status === 'AUTO_FOLLOWUP_TRIGGERED')
        ? `<div class="w-full mt-1 px-2.5 py-1 rounded-lg ${d.last_review_status === 'GAPS_FOUND' ? 'bg-amber-50 border border-amber-200 text-amber-900' : d.last_review_status === 'AWAITING_HUMAN_ACTION' ? 'bg-violet-50 border border-violet-200 text-violet-900' : 'bg-white/80 border border-slate-200 text-slate-600'} text-[11px] line-clamp-2"><span class="font-semibold">核验说明：</span>${esc(cleanPreviewMd(d.last_review_note))}</div>`
        : '';
    const mainSummaryText = d.main_review_summary || ex.main_review_summary || '';
    const mainSummaryLine = mainSummaryText
      ? `<div class="w-full mt-1 px-2.5 py-1 rounded-lg bg-teal-50/70 border border-teal-200 text-teal-900 text-[11px] line-clamp-2"><span class="font-semibold">main 验收回收结论：</span>${esc(cleanPreviewMd(mainSummaryText))}</div>`
      : '';

    let actionBtns = '';
    if (summaryState === 'AWAITING_INPUT') {
      actionBtns = `
        <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-violet-200 bg-white hover:bg-violet-100 text-violet-800 font-medium">查看详情</button>
        ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-3 py-1 rounded-lg bg-violet-600 hover:bg-violet-700 text-white font-semibold shadow-sm">立即去响应 ↗</button>` : ''}
      `;
    } else if (summaryState === 'AWAITING_REVIEW') {
      const consoleLabel = subDestroyed
        ? '在 main 查看 ↗'
        : ex.item_status === 'SESSION_IDLE'
          ? '继续对话 ↗'
          : '查看结果 ↗';
      const canFollowup = Boolean(wsId) && ex.item_status !== 'SESSION_IDLE';
      actionBtns = `
        <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-white hover:bg-indigo-100 text-indigo-800 font-medium">详情</button>
        ${wsId && filePath ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(wsId)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(filePath)}" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-white hover:bg-indigo-50 text-indigo-800 font-medium">查看文件</button>` : ''}
        ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-2.5 py-1 rounded-lg border border-indigo-300 bg-white hover:bg-indigo-50 text-indigo-700 font-semibold">${consoleLabel}</button>` : ''}
        ${canFollowup ? `<button type="button" data-draft-act="open-followup" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-sky-300 bg-sky-50 hover:bg-sky-100 text-sky-800 font-semibold">补充执行 ▶</button>` : ''}
        <button type="button" data-draft-act="open-reroute" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-amber-50 hover:bg-amber-100 text-amber-900 font-semibold">⇄ 改派</button>
        <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 text-slate-700 font-medium">退回重派 ↺</button>
        <button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">验收完成 ✓</button>
      `;
    } else if (summaryState === 'FAILED') {
      actionBtns = `
        <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-white hover:bg-rose-100 text-rose-800 font-medium">详情</button>
        ${d.dispatched_item_id ? `<button type="button" data-draft-act="trigger-draft" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-sky-600 hover:bg-sky-700 text-white font-semibold shadow-sm">重试执行 ▶</button>` : ''}
        ${wsId ? `<button type="button" data-draft-act="open-followup" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-sky-300 bg-white hover:bg-sky-50 text-sky-800 font-semibold">补充执行 ▶</button>` : ''}
        ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-white hover:bg-rose-100 text-rose-800 font-semibold">查看控制台 ↗</button>` : ''}
        <button type="button" data-draft-act="open-reroute" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-amber-50 hover:bg-amber-100 text-amber-900 font-semibold">⇄ 改派</button>
        <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1 rounded-lg bg-rose-600 hover:bg-rose-700 text-white font-semibold">退回重派 ↺</button>
      `;
    } else if (summaryState === 'TARGET_DELETED') {
      actionBtns = `
        <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-100 text-amber-900 font-medium">详情</button>
        <button type="button" data-draft-act="archive" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-100 text-amber-900 font-medium">归档</button>
        <button type="button" data-draft-act="open-reroute" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-100 text-amber-900 font-semibold">⇄ 改派新工作区</button>
        <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1 rounded-lg bg-amber-600 hover:bg-amber-700 text-white font-semibold">退回重派 ↺</button>
      `;
    } else {
      const canTrigger = (summaryState === 'QUEUED' || summaryState === 'PAUSED') && Boolean(d.dispatched_item_id);
      const triggerLabel = summaryState === 'PAUSED' ? '恢复执行 ▶' : '立即执行 ▶';
      actionBtns = `
        <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-teal-200 bg-white hover:bg-teal-100 text-teal-800 font-medium">详情</button>
        ${wsId && filePath ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(wsId)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(filePath)}" class="px-2.5 py-1 rounded-lg border border-teal-200 bg-white hover:bg-teal-50 text-teal-800 font-medium">查看文件</button>` : ''}
        ${canTrigger ? `<button type="button" data-draft-act="trigger-draft" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-sky-600 hover:bg-sky-700 text-white font-semibold shadow-sm">${triggerLabel}</button>` : ''}
        ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-2.5 py-1 rounded-lg bg-teal-600 hover:bg-teal-700 text-white font-semibold">进入控制台 ↗</button>` : ''}
        <button type="button" data-draft-act="open-reroute" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-amber-50 hover:bg-amber-100 text-amber-900 font-semibold">⇄ 改派</button>
        ${summaryState !== 'RUNNING' ? `<button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-emerald-300 bg-emerald-50 hover:bg-emerald-100 text-emerald-800 font-semibold">验收完成 ✓</button>` : ''}
      `;
    }

    const reviewMeta = d.last_review_status ? REVIEW_STATUS_META[d.last_review_status] : null;
    return `
      <div class="p-2.5 rounded-xl border ${bgCls} space-y-1">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5 min-w-0">
            <span class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full border text-[10.5px] font-bold ${em.cls}">
              <span class="w-1.5 h-1.5 rounded-full ${em.dot}"></span>
              ${esc(resolveExecStateLabel(ex, summaryState))}${pct != null && summaryState === 'RUNNING' ? ` · ${pct}%` : ''}
            </span>
            ${d.followup_count > 0 ? `<span class="px-1.5 py-0.5 rounded-full bg-sky-100 text-sky-800 border border-sky-200 text-[10px] font-semibold">补充第 ${d.followup_count} 轮</span>` : ''}
            ${reviewMeta ? `<span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${reviewMeta.cls}">${esc(reviewMeta.label)}</span>` : ''}
            ${reclaimMeta ? `<span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${reclaimMeta.cls}">${esc(reclaimMeta.label)}</span>` : ''}
            <span class="px-2 py-0.5 rounded-full bg-white border border-slate-200 text-slate-700 font-semibold">→ ${esc(wsName)}</span>
            ${d.dispatched_task_id ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px]">${esc(d.dispatched_task_id)}</code>` : ''}
            ${rawSessionKey && !subDestroyed ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-indigo-200 text-indigo-700 text-[10px]">session:${esc(rawSessionKey)}</code>` : ''}
            ${d.dispatched_mode === 'NEW_WORKSPACE_PREFILL' ? `<span class="px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px] text-slate-600">新建工作区联动</span>` : ''}
          </div>
          <div class="flex flex-wrap items-center gap-1.5">${actionBtns}</div>
        </div>
        ${detailLine}
        ${mainSummaryLine}
        ${reviewNoteLine}
      </div>
    `;
  }

  function computeInboxSig(wsList, c) {
    const wsSig = wsList.map(w => `${w.workspace_id}:${w.name}:${w.status}`).join('|');
    const cSig = [
      c.pending || 0,
      c.dispatched || 0,
      c.dispatched_attention || 0,
      c.dispatched_awaiting_review || 0,
      c.completed || 0,
      c.kept || 0,
      c.merged || 0,
      c.archived || 0,
      c.all || 0,
      c.with_attachments || 0,
    ].join(',');
    const selSig = Array.from(ds.selectedIds).sort().join(',');
    const entriesSig = ds.entries
      .map(d => {
        const ex = d.execution || {};
        const attSig = (d.attachments || [])
          .map(a => `${a.attachment_id}:${a.handover_status || ''}`)
          .join(',');
        return [
          d.draft_id,
          d.status,
          d.updated_at || '',
          d.triage_status || '',
          d.triage_error || '',
          d.title || '',
          (d.organized_summary || '').length,
          (d.raw_content || '').length,
          (d.tags || []).join(','),
          d.domain || '',
          d.kind || '',
          d.priority || '',
          d.source || '',
          d.matched_workspace_id || '',
          d.match_confidence ?? '',
          d.match_reason || '',
          d.match_stale ? 1 : 0,
          (d.user_locked_fields || []).join(','),
          d.reopen_count || 0,
          d.followup_count || 0,
          (d.action_items || []).length,
          (d.action_items_done || []).map(b => (b ? '1' : '0')).join(''),
          attSig,
          d.dispatched_workspace_id || '',
          d.dispatched_task_id || '',
          d.dispatched_item_id || '',
          d.dispatched_session_key || '',
          d.dispatched_commit_sha || '',
          d.dispatched_mode || '',
          d.subsession_reclaim_status || '',
          d.last_review_status || '',
          d.last_review_note || '',
          d.main_review_summary || '',
          d.resolution_summary || '',
          d.completed_by || '',
          d.completed_at || '',
          d.merged_into_draft_id || '',
          ex.workspace_name || '',
          ex.summary_state || '',
          ex.item_status || '',
          ex.item_progress_pct ?? '',
          ex.task_progress_pct ?? '',
          ex.session_key || '',
          ex.subsession_reclaim_status || '',
          ex.outcome_preview || '',
          ex.last_error || '',
          ex.main_review_summary || '',
          ex.item_waiting_reason || '',
          ex.pending_interaction?.interaction_id || '',
        ].join(':');
      })
      .join('|');
    return [
      ds.subTab,
      ds.domain,
      ds.kind,
      ds.workspace,
      ds.execState,
      ds.hasAttachments ? 1 : 0,
      ds.search,
      ds.staleMatchCount,
      ds.exhausted ? 1 : 0,
      ds.pageLimit,
      cSig,
      wsSig,
      selSig,
      entriesSig,
    ].join('\x1f');
  }

  function syncWorkspaceFilterSelect(wsFilter, wsList, cur) {
    if (!wsFilter) return;
    const extraCur =
      cur && cur !== 'ALL' && cur !== 'NONE' && !wsList.some(w => w.workspace_id === cur) ? cur : '';
    const sig = `${wsList.map(w => `${w.workspace_id}:${w.name}`).join('|')}||${extraCur}`;
    if (ds.wsFilterSig !== sig) {
      ds.wsFilterSig = sig;
      let optsHtml =
        `<option value="ALL">全部关联工作区</option>` +
        wsList.map(w => `<option value="${esc(w.workspace_id)}">${esc(w.name)}</option>`).join('') +
        `<option value="NONE">无匹配（备忘/生活）</option>`;
      if (extraCur) {
        optsHtml += `<option value="${esc(extraCur)}">${esc(extraCur)}</option>`;
      }
      wsFilter.innerHTML = optsHtml;
    }
    wsFilter.value = cur;
  }

  function renderInbox() {
    const wsList = allWorkspaces();
    syncWorkspaceFilterSelect(
      document.getElementById('draft-filter-workspace'),
      wsList,
      ds.workspace || 'ALL'
    );

    const c = ds.counts || {};
    const listElCheck = document.getElementById('draft-list');
    if (listElCheck) {
      const inboxSig = computeInboxSig(wsList, c);
      if (ds._lastInboxSig === inboxSig) {
        return;
      }
      ds._lastInboxSig = inboxSig;
    }

    const attBtn = document.getElementById('draft-filter-att-btn');
    if (attBtn) {
      attBtn.setAttribute('aria-pressed', ds.hasAttachments ? 'true' : 'false');
      attBtn.className = ds.hasAttachments
        ? 'px-2.5 py-1.5 rounded-lg border border-blue-400 bg-blue-50 text-blue-700 font-semibold'
        : 'px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-medium';
    }

    const kpi = document.getElementById('draft-kpi-grid');
    if (kpi) {
      const attn = Number(c.dispatched_attention || 0);
      const revCnt = Number(c.dispatched_awaiting_review || 0);
      kpi.innerHTML = `
        <button type="button" data-draft-kpi="PENDING" class="bg-white p-4 rounded-2xl border ${ds.subTab === 'PENDING' && !ds.hasAttachments ? 'border-indigo-400 ring-1 ring-indigo-100' : 'border-slate-200'} shadow-sm text-left hover:border-indigo-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>待整理 / 待确认</span><span>↗</span></div>
          <div class="text-2xl font-bold text-indigo-600 mt-1">${c.pending || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">等待核对并按需分派</div>
        </button>
        <button type="button" data-draft-kpi="DISPATCHED" class="bg-white p-4 rounded-2xl border ${ds.subTab === 'DISPATCHED' ? 'border-teal-400 ring-1 ring-teal-100' : 'border-slate-200'} shadow-sm text-left hover:border-teal-300 transition">
          <div class="text-xs text-slate-500 flex items-center justify-between gap-1">
            <span>已分派任务</span>
            <span class="flex items-center gap-1">
              ${revCnt > 0 ? `<span class="px-1.5 py-0.5 rounded-full bg-indigo-100 text-indigo-700 text-[10px] font-bold">${revCnt} 待验收</span>` : ''}
              ${attn > 0 ? `<span class="px-1.5 py-0.5 rounded-full bg-rose-100 text-rose-700 text-[10px] font-bold">${attn} 需关注</span>` : ''}
              ${revCnt === 0 && attn === 0 ? '<span>↗</span>' : ''}
            </span>
          </div>
          <div class="text-2xl font-bold text-teal-600 mt-1">${c.dispatched || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">实时联动工作区任务执行态</div>
        </button>
        <button type="button" data-draft-kpi="COMPLETED" class="bg-white p-4 rounded-2xl border ${ds.subTab === 'COMPLETED' ? 'border-emerald-400 ring-1 ring-emerald-100' : 'border-slate-200'} shadow-sm text-left hover:border-emerald-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>已完成（终态可清理）</span><span>✓</span></div>
          <div class="text-2xl font-bold text-emerald-600 mt-1">${c.completed || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">人工验收结单与工作区终态归档</div>
        </button>
        <button type="button" data-draft-kpi="WITH_ATT" class="bg-white p-4 rounded-2xl border ${ds.hasAttachments ? 'border-blue-400 ring-1 ring-blue-100' : 'border-slate-200'} shadow-sm text-left hover:border-blue-300 transition">
          <div class="text-xs text-slate-500 flex justify-between"><span>含附件草案</span><span>📎</span></div>
          <div class="text-2xl font-bold text-blue-600 mt-1">${c.with_attachments || 0}</div>
          <div class="text-[11px] text-slate-500 mt-1">${ds.hasAttachments ? '已开启含附件筛选（再次点击取消）' : '点击仅看带截图或日志的草案'}</div>
        </button>
      `;
    }

    const tabsEl = document.getElementById('draft-status-tabs');
    if (tabsEl) {
      const revCnt = Number(c.dispatched_awaiting_review || 0);
      const attn = Number(c.dispatched_attention || 0);
      const tabs = [
        ['PENDING', `待处理 (${c.pending || 0})`, 0, 0],
        ['DISPATCHED', `已分派 (${c.dispatched || 0})`, revCnt, attn],
        ['COMPLETED', `已完成 (${c.completed || 0})`, 0, 0],
        ['KEPT', `备忘 (${c.kept || 0})`, 0, 0],
        ['MERGED', `已合并 (${c.merged || 0})`, 0, 0],
        ['ARCHIVED', `已归档 (${c.archived || 0})`, 0, 0],
        ['ALL', `全部 (${c.all || 0})`, 0, 0],
      ];
      tabsEl.innerHTML = tabs
        .map(
          ([k, label, revBadge, attnBadge]) =>
            `<button type="button" data-draft-subtab="${k}" class="seg-pill ${ds.subTab === k ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-lg font-semibold inline-flex items-center gap-1">${esc(label)}${revBadge > 0 ? `<span class="px-1.5 py-0 rounded-full bg-indigo-600 text-white text-[10px] leading-4">${revBadge}</span>` : ''}${attnBadge > 0 ? `<span class="px-1.5 py-0 rounded-full bg-rose-600 text-white text-[10px] leading-4">${attnBadge}</span>` : ''}</button>`
        )
        .join('');
    }

    const execBar = document.getElementById('draft-exec-subbar');
    if (execBar) {
      if (ds.subTab === 'DISPATCHED') {
        execBar.classList.remove('hidden');
        const revCnt = Number(c.dispatched_awaiting_review || 0);
        const attnCnt = Number(c.dispatched_attention || 0);
        const items = [
          ['ALL', '全部已分派'],
          ['ATTENTION', attnCnt > 0 ? `需关注 (${attnCnt})` : '需关注（审批/失败/已删）'],
          ['AWAITING_REVIEW', revCnt > 0 ? `待验收 (${revCnt})` : '待验收'],
          ['RUNNING', '运行中'],
          ['AWAITING_INPUT', '待人工审批'],
          ['FAILED', '执行失败'],
          ['QUEUED', '排队中'],
          ['PAUSED', '已暂停'],
          ['TARGET_DELETED', '目标已删'],
        ];
        execBar.innerHTML =
          `<span class="text-[11px] font-semibold text-slate-500 mr-1">执行态筛选：</span>` +
          items
            .map(
              ([val, lbl]) => `<button type="button" data-draft-exec="${val}" class="px-2.5 py-1 rounded-full border text-[11px] font-medium ${
                ds.execState === val
                  ? 'border-indigo-500 bg-indigo-50 text-indigo-700 font-semibold'
                  : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-50'
              }">${esc(lbl)}</button>`
            )
            .join('');
      } else {
        execBar.classList.add('hidden');
      }
    }

    const selEntries = Array.from(ds.selectedIds)
      .map(id => ds.entries.find(x => x.draft_id === id))
      .filter(Boolean);
    const selCount = selEntries.length;
    const hasDispatchedSel = selEntries.some(x => x.status === 'DISPATCHED');
    const mergeableCount = selEntries.filter(
      x => x.status !== 'DISPATCHED' && x.status !== 'MERGED' && x.status !== 'COMPLETED'
    ).length;
    const completableCount = selEntries.filter(
      x =>
        x.status !== 'MERGED' &&
        x.status !== 'COMPLETED' &&
        (x.status !== 'DISPATCHED' || x.execution?.summary_state === 'AWAITING_REVIEW')
    ).length;
    const retriageableCount = selEntries.filter(
      x => x.status !== 'DISPATCHED' && x.status !== 'MERGED' && x.status !== 'COMPLETED'
    ).length;
    const keepableCount = selEntries.filter(
      x => x.status !== 'DISPATCHED' && x.status !== 'MERGED' && x.status !== 'COMPLETED' && x.status !== 'KEPT'
    ).length;
    const archivableCount = selEntries.filter(
      x => x.status !== 'ARCHIVED' && x.status !== 'DISPATCHED'
    ).length;
    const deletableCount = selEntries.filter(x => x.status !== 'DISPATCHED').length;
    const batchBar = document.getElementById('draft-batch-bar');
    if (batchBar) {
      batchBar.classList.toggle('hidden', selCount === 0);
      const cntEl = document.getElementById('draft-batch-count');
      if (cntEl) cntEl.textContent = `已选 ${selCount} 条草案`;
      const hintEl = document.getElementById('draft-batch-hint');
      if (hintEl) {
        hintEl.textContent = hasDispatchedSel
          ? '已选含待验收草案：仅支持「批量完成」，合并/重整理/备忘/归档/删除仅对未分派草案生效'
          : '支持批量合并、整理、结单、归档或删除';
      }
      const setDis = (id, dis) => {
        const el = document.getElementById(id);
        if (el) {
          el.disabled = dis;
          el.classList.toggle('opacity-40', dis);
        }
      };
      setDis('draft-batch-merge-btn', mergeableCount < 2);
      setDis('draft-batch-complete-btn', completableCount === 0);
      setDis('draft-batch-retriage-btn', retriageableCount === 0);
      setDis('draft-batch-keep-btn', keepableCount === 0);
      setDis('draft-batch-archive-btn', archivableCount === 0);
      setDis('draft-batch-delete-btn', deletableCount === 0);
    }

    const listEl = document.getElementById('draft-list');
    if (!listEl) return;
    const staleBannerHtml =
      ds.staleMatchCount > 0 && ['ALL', 'PENDING', 'KEPT'].includes(ds.subTab)
        ? `<div class="px-3.5 py-2.5 rounded-xl border border-indigo-200 bg-indigo-50/80 text-indigo-950 text-xs flex flex-wrap items-center justify-between gap-2">
            <div><span class="font-bold">✨ 检测到工作区变更</span> · 有 <b>${ds.staleMatchCount}</b> 条待处理草案可按最新工作区目录重新匹配</div>
            <div class="flex items-center gap-1.5">
              <button type="button" data-draft-act="rematch-l1" class="px-2.5 py-1 rounded-lg border border-indigo-300 bg-white hover:bg-indigo-50 text-indigo-800 font-semibold">仅重算匹配 (L1)</button>
              <button type="button" data-draft-act="rematch-full" class="px-2.5 py-1 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">全部重新整理 (LLM)</button>
            </div>
          </div>`
        : '';

    if (!ds.entries.length) {
      listEl.innerHTML =
        staleBannerHtml +
        `
        <div class="bg-white rounded-2xl border border-slate-200 shadow-sm p-10 text-center text-xs text-slate-500 space-y-2">
          <div class="text-sm font-bold text-slate-700">当前筛选下暂无草案</div>
          <p>点击顶栏「+ 随手记 (Alt+N)」随时记录想法或报错截图，或调整上方筛选条件查看历史记录。</p>
        </div>
      `;
      document.getElementById('draft-pagination')?.classList.add('hidden');
      return;
    }

    listEl.innerHTML =
      staleBannerHtml +
      ds.entries
      .map(d => {
        const isSel = ds.selectedIds.has(d.draft_id);
        const dm = DOMAIN_META[d.domain] || DOMAIN_META.OTHER;
        const km = KIND_META[d.kind] || KIND_META.NOTE;
        const sm = resolveDraftCardStatusMeta(d);
        const matchedWs = d.matched_workspace_id
          ? wsList.find(w => w.workspace_id === d.matched_workspace_id)
          : null;

        const visibleItems = getVisibleDraftActionEntries(d);
        const totalItems = visibleItems.length;
        const doneItems = visibleItems.filter(it => it.done).length;
        const checklistBadge =
          totalItems > 0
            ? `<span class="px-2 py-0.5 rounded-full border ${doneItems === totalItems ? 'border-emerald-200 bg-emerald-50 text-emerald-700' : 'border-slate-200 bg-slate-50 text-slate-600'} text-[10px] font-semibold">清单 ${doneItems}/${totalItems}</span>`
            : '';

        const attHtml = (d.attachments || []).length
          ? `<div class="flex flex-wrap gap-1.5 items-center">${d.attachments
              .map(
                a => `<button type="button" data-draft-act="preview-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="inline-flex items-center gap-1.5 px-2 py-1 rounded-lg border border-slate-200 bg-white hover:border-indigo-400 text-[11px]">
                  <span>${String(a.mime_type || '').startsWith('image/') ? '🖼' : '📄'}</span>
                  <span class="badge-mono">${esc(a.original_filename)}</span>
                  ${a.handover_status === 'HANDED_OVER' ? '<span class="px-1.5 py-0 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">已交接</span>' : ''}
                  ${a.handover_status === 'RETAINED_FALLBACK' ? '<span class="px-1.5 py-0 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">唯一副本</span>' : ''}
                </button>`
              )
              .join('')}</div>`
          : '';

        let footerHtml = '';
        if (d.status === 'DISPATCHED') {
          footerHtml = renderDispatchedFooter(d, wsList);
        } else if (d.status === 'COMPLETED') {
          const byLabel = COMPLETED_BY_LABELS[d.completed_by] || '已完成';
          const wsId = d.dispatched_workspace_id || '';
          const filePath = d.dispatched_commit_sha ? `drafts/${d.draft_id}/DRAFT.md` : '';
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-emerald-50/70 border border-emerald-200 space-y-1.5">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="px-2 py-0.5 rounded-full bg-white border border-emerald-200 text-emerald-700 font-semibold">✓ ${esc(byLabel)}</span>
                  ${d.completed_at ? `<span class="text-[11px] text-emerald-800">${esc(fmtShortTime(d.completed_at))}</span>` : ''}
                  ${d.execution?.workspace_name ? `<span class="px-2 py-0.5 rounded-full bg-white border border-slate-200 text-slate-600 text-[10.5px]">${esc(d.execution.workspace_name)}</span>` : ''}
                </div>
                <div class="flex flex-wrap items-center gap-1.5">
                  <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-emerald-200 bg-white hover:bg-emerald-100 text-emerald-800 font-medium">查看详情</button>
                  ${wsId && filePath ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(wsId)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(filePath)}" class="px-2.5 py-1 rounded-lg border border-emerald-300 bg-white hover:bg-emerald-50 text-emerald-700 font-medium">工作区文件 ↗</button>` : ''}
                  <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 text-slate-700 font-medium">重新打开 ↺</button>
                  <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-rose-50 hover:bg-rose-100 text-rose-700 font-medium">删除</button>
                </div>
              </div>
              ${d.resolution_summary ? `<div class="px-2.5 py-1.5 rounded-lg bg-white/90 border border-emerald-200 text-slate-700 text-[11px] line-clamp-2"><span class="font-semibold text-emerald-700">结论摘要：</span>${esc(cleanPreviewMd(d.resolution_summary))}</div>` : ''}
            </div>
          `;
        } else if (d.status === 'MERGED') {
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
              <span class="text-slate-600">${d.merged_into_draft_id ? `已合并入 <code class="badge-mono font-semibold text-slate-800">${esc(d.merged_into_draft_id)}</code>` : '已合并源草案（原主草案已清理）'}</span>
              <div class="flex items-center gap-1.5">
                ${d.merged_into_draft_id ? `<button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.merged_into_draft_id)}" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold">查看合并后草案 →</button>` : ''}
                <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-rose-50 hover:bg-rose-100 text-rose-700 font-medium">删除</button>
              </div>
            </div>
          `;
        } else if (d.status === 'ARCHIVED') {
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
              <span class="text-slate-500">已归档终态记录 · 可撤回归档或永久清理</span>
              <div class="flex items-center gap-1.5">
                <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">查看详情</button>
                <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">撤回归档 ↺</button>
                <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-rose-50 hover:bg-rose-100 text-rose-700 font-medium">删除</button>
              </div>
            </div>
          `;
        } else if (d.status === 'KEPT') {
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-cyan-50/50 border border-cyan-200 flex flex-wrap items-center justify-between gap-2">
              <div class="flex flex-wrap items-center gap-1.5">
                <span class="px-2 py-0.5 rounded-full bg-white border border-cyan-200 text-cyan-800 font-semibold">独立备忘 · 长期留存不受终态清理影响</span>
                ${checklistBadge}
              </div>
              <div class="flex flex-wrap items-center gap-1.5">
                <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">查看 / 编辑</button>
                <button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">标为完成 ✓</button>
                <button type="button" data-draft-act="open-dispatch" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">正式分派 →</button>
                <button type="button" data-draft-act="archive" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">归档</button>
              </div>
            </div>
          `;
        } else {
          const conf = d.match_confidence != null ? `${Math.round(d.match_confidence * 100)}%` : '';
          const wsLocked = (d.user_locked_fields || []).includes('matched_workspace_id');
          footerHtml = `
            <div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
              <div class="flex flex-wrap items-center gap-1.5 min-w-0 flex-1">
                ${
                  matchedWs
                    ? `<span class="px-2 py-0.5 rounded-full bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold">${wsLocked ? '📌 已锁定' : '推荐'}：${esc(matchedWs.name)} ${conf ? `(${conf})` : ''}</span>
                       <span class="px-1.5 py-0.5 rounded border border-slate-200 bg-white text-[10px] font-mono">${esc(matchedWs.status)}</span>
                       <span class="text-slate-600 truncate">${esc(d.match_reason || '')}</span>`
                    : `<span class="px-2 py-0.5 rounded-full bg-white border border-slate-200 text-slate-600">无匹配工作区</span>
                       <span class="text-slate-500 truncate">${esc(d.match_reason || '可保留备忘或手动选择工作区')}</span>`
                }
              </div>
              <div class="flex flex-wrap items-center gap-1.5">
                <button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">查看 / 编辑</button>
                <button type="button" data-draft-act="retriage" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">↻ 重整理</button>
                <button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-emerald-200 bg-emerald-50 hover:bg-emerald-100 text-emerald-700 font-semibold">完成 ✓</button>
                <button type="button" data-draft-act="keep" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">保留备忘</button>
                <button type="button" data-draft-act="open-dispatch" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">正式分派 →</button>
              </div>
            </div>
          `;
        }

        const triageBadgeHtml =
          d.triage_status === 'PENDING'
            ? `<span class="px-2 py-0.5 rounded-full border border-sky-200 bg-sky-50 text-sky-700 text-[10px] font-semibold animate-pulse">⏳ 等待后台整理…</span>`
            : d.triage_status === 'RUNNING'
              ? `<span class="px-2 py-0.5 rounded-full border border-indigo-200 bg-indigo-50 text-indigo-700 text-[10px] font-semibold animate-pulse">⚡ 后台整理中…</span>`
              : d.triage_status === 'FAILED'
                ? `<span class="px-2 py-0.5 rounded-full border border-rose-200 bg-rose-50 text-rose-700 text-[10px] font-semibold" title="${esc(d.triage_error || '')}">⚠ 整理失败</span>`
                : d.triage_error
                  ? `<span class="px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[10px]" title="${esc(d.triage_error)}">已降级 L1 规则</span>`
                  : '';

        const triageErrBanner =
          (d.triage_status === 'FAILED' || d.triage_error) &&
          (d.status === 'CAPTURED' || d.status === 'TRIAGED' || d.status === 'KEPT')
            ? `<div class="px-3 py-2 rounded-lg border border-rose-200 bg-rose-50/80 text-rose-800 flex flex-wrap items-center justify-between gap-2 text-[11px]">
                <div class="min-w-0 flex-1 break-all"><span class="font-bold">自动整理异常：</span>${esc(d.triage_error || '后台整理失败')}</div>
                <div class="flex items-center gap-1.5 shrink-0">
                  <button type="button" data-draft-act="retriage" data-draft-id="${esc(d.draft_id)}" class="px-2 py-0.5 rounded bg-rose-600 hover:bg-rose-700 text-white font-semibold">↻ 重试整理</button>
                  <button type="button" data-draft-act="edit-raw" data-draft-id="${esc(d.draft_id)}" class="px-2 py-0.5 rounded border border-rose-300 bg-white hover:bg-rose-100 text-rose-800 font-semibold">✎ 编辑原文</button>
                </div>
              </div>`
            : '';

        const selectDisabled = !isDraftSelectableForBatch(d);
        return `
          <div data-draft-card="${esc(d.draft_id)}" class="bg-white rounded-2xl border ${isSel ? 'border-indigo-500 ring-1 ring-indigo-200' : 'border-slate-200'} shadow-sm p-4 space-y-2.5 text-xs">
            <div class="flex items-start justify-between gap-3">
              <div class="flex items-start gap-2.5 min-w-0 flex-1">
                <input type="checkbox" data-draft-select="${esc(d.draft_id)}" ${isSel ? 'checked' : ''} ${selectDisabled ? 'disabled title="仅「待验收」状态的已分派草案支持批量验收"' : ''} class="mt-1 rounded border-slate-300 cursor-pointer disabled:opacity-35" />
                <div class="min-w-0 flex-1 space-y-1">
                  <div class="flex flex-wrap items-center gap-1.5">
                    <code class="badge-mono text-[11px] text-slate-500">${esc(d.draft_id)}</code>
                    <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${sm.cls}">${sm.label}</span>
                    ${d.domain ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${dm.cls}">${dm.label}</span>` : ''}
                    ${d.kind ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${km.cls}">${km.label}</span>` : ''}
                    ${d.priority ? `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${d.priority === 'P0' || d.priority === 'P1' ? 'bg-rose-50 text-rose-700 border-rose-200' : 'bg-slate-100 text-slate-700 border-slate-200'}">${esc(d.priority)}</span>` : ''}
                    <span class="px-2 py-0.5 rounded-full border border-slate-200 bg-slate-50 text-slate-600 text-[10px]">${esc(SOURCE_LABELS[d.source] || d.source)}</span>
                    ${d.status !== 'KEPT' ? checklistBadge : ''}
                    ${d.reopen_count > 0 ? `<span class="px-1.5 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[10px]">重开 ×${d.reopen_count}</span>` : ''}
                    ${d.match_stale ? `<span class="px-2 py-0.5 rounded-full border border-indigo-200 bg-indigo-50 text-indigo-700 text-[10px] font-semibold">✨ 工作区已变更</span>` : ''}
                    ${triageBadgeHtml}
                  </div>
                  <h4 class="text-sm font-bold text-slate-900">${esc(d.title || (d.triage_status === 'PENDING' || d.triage_status === 'RUNNING' ? '（正在后台整理…）' : '（待整理草案）'))}</h4>
                </div>
              </div>
              <span class="text-[11px] text-slate-400 shrink-0" title="创建时间 ${esc(d.created_at || '')}">${esc(fmtShortTime(d.updated_at || d.created_at))}</span>
            </div>
            ${triageErrBanner}
            ${renderDraftOriginBannerHtml(d, wsList, { compact: true })}
            ${d.organized_summary ? `<div class="px-3 py-2 rounded-lg bg-slate-50 border-l-2 border-indigo-500 text-slate-700">${esc(d.organized_summary)}</div>` : ''}
            <div class="px-3 py-2 rounded-lg bg-slate-50/70 border border-slate-100 text-slate-600 line-clamp-2 whitespace-pre-wrap"><span class="font-semibold text-slate-400">原文：</span>${esc(d.raw_content)}</div>
            ${(d.tags || []).length ? `<div class="flex flex-wrap gap-1">${d.tags.map(t => `<span class="px-2 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px]">#${esc(t)}</span>`).join('')}</div>` : ''}
            ${attHtml}
            ${footerHtml}
          </div>
        `;
      })
      .join('');

    const pagEl = document.getElementById('draft-pagination');
    if (pagEl) {
      const noExtraFilters =
        ds.domain === 'ALL' &&
        ds.kind === 'ALL' &&
        ds.workspace === 'ALL' &&
        !ds.hasAttachments &&
        !ds.search.trim() &&
        (ds.subTab !== 'DISPATCHED' || ds.execState === 'ALL');
      const tabTotalMap = {
        PENDING: Number(c.pending || 0),
        DISPATCHED: Number(c.dispatched || 0),
        COMPLETED: Number(c.completed || 0),
        KEPT: Number(c.kept || 0),
        MERGED: Number(c.merged || 0),
        ARCHIVED: Number(c.archived || 0),
        ALL: Number(c.all || 0),
      };
      const knownTotal = noExtraFilters ? tabTotalMap[ds.subTab] : null;
      const mayHaveMore =
        !ds.exhausted &&
        ds.entries.length >= ds.pageLimit &&
        ds.pageLimit < 500 &&
        (knownTotal == null || ds.entries.length < knownTotal);
      if (mayHaveMore) {
        pagEl.classList.remove('hidden');
        pagEl.innerHTML = `<button id="draft-load-more-btn" type="button" class="px-4 py-1.5 rounded-xl border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-semibold text-xs shadow-sm">加载更多草案（当前展示 ${ds.entries.length} 条）</button>`;
      } else {
        pagEl.classList.add('hidden');
        pagEl.innerHTML = '';
      }
    }
  }

  // ---------- Quick Capture Modal ----------
  function renderQcAttachments() {
    const box = document.getElementById('qc-att-preview');
    if (!box) return;
    box.innerHTML = ds.qcFiles
      .map(
        (f, i) => `
        <span class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg border border-slate-200 bg-white text-[11px]">
          <span>${String(f.type || '').startsWith('image/') ? '🖼' : '📄'}</span>
          <span class="badge-mono">${esc(f.name)}</span>
          <span class="text-slate-400">(${Math.max(1, Math.round(f.size / 1024))}KB)</span>
          <button type="button" data-qc-rm="${i}" class="text-rose-600 font-bold px-1">×</button>
        </span>
      `
      )
      .join('');
  }

  function resolveQcWorkspaceMeta(wsId, wsList = allWorkspaces()) {
    const id = String(wsId || '').trim();
    if (!id) return null;
    const found = (wsList || []).find(w => w.workspace_id === id);
    if (found) return found;
    const liveWs = state?.liveConsole?.detail?.workspace;
    if (liveWs && liveWs.workspace_id === id) return liveWs;
    const detailWs = state?.wsDetail?.workspace;
    if (detailWs && detailWs.workspace_id === id) return detailWs;
    return { workspace_id: id, name: id, status: '' };
  }

  function syncQcWorkspaceContextBadge() {
    const badge = document.getElementById('qc-workspace-context-badge');
    if (!badge) return;
    const selVal = String(document.getElementById('qc-workspace-sel')?.value || '').trim();
    const show = Boolean(ds.qcContextWorkspaceId && selVal && selVal === ds.qcContextWorkspaceId);
    badge.classList.toggle('hidden', !show);
  }

  function renderQcWorkspaceSelector(preserveVal) {
    const sel = document.getElementById('qc-workspace-sel');
    if (!sel) return;
    const prev = String(preserveVal !== undefined ? preserveVal : sel.value || '').trim();
    const wsList = allWorkspaces();
    const fallbackOpt =
      prev && !wsList.some(w => w.workspace_id === prev)
        ? (() => {
            const w = resolveQcWorkspaceMeta(prev, wsList);
            const statusSuffix = w.status ? ` [${esc(w.status)}]` : '';
            return `<option value="${esc(w.workspace_id)}">${esc(w.name)} (${esc(w.workspace_id)})${statusSuffix}</option>`;
          })()
        : '';
    sel.innerHTML =
      `<option value="">自动匹配（后台整理推荐）</option>` +
      fallbackOpt +
      wsList
        .map(w => `<option value="${esc(w.workspace_id)}">${esc(w.name)} (${esc(w.workspace_id)}) [${esc(w.status)}]</option>`)
        .join('');
    sel.value = prev || '';
    syncQcWorkspaceContextBadge();
  }

  function resolveQcWorkspaceQuery(query, explicitSyntax, wsList) {
    const q = String(query || '').trim();
    if (!q) return { kind: 'ignored' };
    const ql = q.toLowerCase();

    const evalMatches = (list, conf, tier) => {
      if (list.length === 1) {
        return { kind: 'unique', workspace: list[0], confidence: conf, tier };
      }
      if (list.length >= 2) {
        return {
          kind: 'ambiguous',
          candidates: [...list].sort((a, b) => a.workspace_id.localeCompare(b.workspace_id)),
        };
      }
      return null;
    };

    const t1 = wsList.filter(w => String(w.workspace_id || '').toLowerCase() === ql);
    let r = evalMatches(t1, 1.0, 'ID 精确匹配');
    if (r) return r;

    const t2 = wsList.filter(
      w =>
        String(w.name || '').trim().toLowerCase() === ql ||
        String(w.work_dir || '').trim().toLowerCase() === ql
    );
    r = evalMatches(t2, 0.99, '名称精确匹配');
    if (r) return r;

    const t3 = wsList.filter(w =>
      (w.routing_keywords || []).some(kw => String(kw || '').trim().toLowerCase() === ql)
    );
    r = evalMatches(t3, 0.97, '路由关键词精确匹配');
    if (r) return r;

    if (q.length >= 6) {
      const t4a = wsList.filter(w => {
        const wsIdL = String(w.workspace_id || '').toLowerCase();
        const parts = wsIdL.split('-');
        const suffix = parts[parts.length - 1] || '';
        return wsIdL.startsWith(ql) || suffix === ql;
      });
      r = evalMatches(t4a, 0.96, 'ID 前缀/短后缀匹配');
      if (r) return r;
    }

    if (q.length >= 2) {
      const t4b = wsList.filter(w => {
        const wsIdL = String(w.workspace_id || '').toLowerCase();
        const nameL = String(w.name || '').trim().toLowerCase();
        const wdL = String(w.work_dir || '').trim().toLowerCase();
        return (
          nameL.includes(ql) ||
          (wdL && wdL !== wsIdL && wdL.includes(ql)) ||
          (w.routing_keywords || []).some(kw => String(kw || '').trim().toLowerCase().includes(ql))
        );
      });
      r = evalMatches(t4b, 0.95, '名称/关键词匹配');
      if (r) return r;
    }

    if (explicitSyntax || (ql.startsWith('ws-') && ql.length > 3)) {
      return { kind: 'unmatched' };
    }
    return { kind: 'ignored' };
  }

  function parseQcDirectives(rawText, wsList) {
    const raw = String(rawText || '');
    const refs = [];
    let cmdDirect = false;
    let cmdMode = null;
    let explicitDomain = null;
    let explicitPriority = null;
    const encMap = { '"': '"', '“': '”', '[': ']', '【': '】' };

    let i = 0;
    let prev = '';
    while (i < raw.length) {
      if (raw.startsWith('```', i)) {
        const endFence = raw.indexOf('```', i + 3);
        if (endFence === -1) break;
        i = endFence + 3;
        prev = '`';
        continue;
      }
      const ch = raw[i];
      if (ch === '`') {
        const endInline = raw.indexOf('`', i + 1);
        if (endInline !== -1 && !raw.slice(i + 1, endInline).includes('\n')) {
          i = endInline + 1;
          prev = '`';
          continue;
        }
        i += 1;
        prev = '`';
        continue;
      }
      const atBoundary = i === 0 || /[\s(\[（【]/.test(prev);
      if (!atBoundary || (ch !== '@' && ch !== '#' && ch !== '!' && ch !== '+')) {
        prev = ch;
        i += 1;
        continue;
      }
      const after = i + 1;
      if (after >= raw.length) break;
      if (ch === '#' && (/\s/.test(raw[after]) || raw[after] === '#')) {
        prev = '#';
        i = after;
        continue;
      }

      if ((ch === '@' || ch === '#') && encMap[raw[after]]) {
        const closer = encMap[raw[after]];
        let scan = after + 1;
        let closePos = -1;
        while (scan < raw.length) {
          const c = raw[scan];
          if (c === '\n' || c === '\r') break;
          if (c === closer) {
            closePos = scan;
            break;
          }
          scan += 1;
        }
        if (closePos !== -1) {
          const afterClose = closePos + 1;
          const hasBang = raw[afterClose] === '!' || raw[afterClose] === '！';
          const tokenEnd = hasBang ? afterClose + 1 : afterClose;
          const nextCh = raw[tokenEnd] || '';
          if (!nextCh || /[\s,，;；.。:：)\]）】?!！？]/.test(nextCh)) {
            const q = raw.slice(after + 1, closePos).trim();
            if (q) {
              const res = resolveQcWorkspaceQuery(q, true, wsList);
              refs.push({
                rawToken: raw.slice(i, tokenEnd),
                prefix: ch,
                query: q,
                trailingBang: hasBang,
                resolution: res,
              });
              prev = raw[tokenEnd - 1] || '';
              i = tokenEnd;
              continue;
            }
          }
        }
      }

      let end = after;
      while (end < raw.length && !/[\s,，;；。:：)\]）】]/.test(raw[end])) {
        end += 1;
      }
      while (end > after && /[.?？]/.test(raw[end - 1])) {
        end -= 1;
      }
      if (end <= after) {
        prev = ch;
        i = after;
        continue;
      }
      const body = raw.slice(after, end);
      if (ch === '!') {
        const lower = body.toLowerCase();
        if (/^p[0-3]$/.test(lower)) {
          explicitPriority = lower.toUpperCase();
        } else if (['run', 'exec', 'dispatch', '执行', '立即执行'].includes(lower)) {
          cmdDirect = true;
        } else if (lower === 'acp') {
          cmdDirect = true;
          cmdMode = 'ACP_TURN';
        }
        prev = raw[end - 1] || '';
        i = end;
        continue;
      }
      if (ch === '+') {
        prev = raw[end - 1] || '';
        i = end;
        continue;
      }
      const trailingBang = body.endsWith('!') || body.endsWith('！');
      const queryRaw = trailingBang ? body.slice(0, -1) : body;
      if (!queryRaw) {
        prev = raw[end - 1] || '';
        i = end;
        continue;
      }
      const qLow = queryRaw.toLowerCase();
      if (ch === '@' && ['工作', 'work', '生活', 'life', '个人', 'personal'].includes(qLow)) {
        explicitDomain = qLow === '工作' || qLow === 'work' ? '工作' : qLow === '生活' || qLow === 'life' ? '生活' : '个人';
        if (trailingBang) cmdDirect = true;
        prev = raw[end - 1] || '';
        i = end;
        continue;
      }
      const res = resolveQcWorkspaceQuery(
        queryRaw,
        trailingBang || (qLow.startsWith('ws-') && qLow.length > 3),
        wsList
      );
      refs.push({
        rawToken: raw.slice(i, end),
        prefix: ch,
        query: queryRaw,
        trailingBang,
        resolution: res,
      });
      prev = raw[end - 1] || '';
      i = end;
    }

    const uniqueMap = new Map();
    const conflictCandMap = new Map();
    let hasAtUnique = false;
    let hasHashBangUnique = false;
    let hasAmbiguity = false;
    let hasExplicitUnmatched = false;
    const unmatchedTokens = [];
    const notices = [];

    for (const ref of refs) {
      if (ref.resolution.kind === 'unique') {
        const ws = ref.resolution.workspace;
        uniqueMap.set(ws.workspace_id, ws);
        conflictCandMap.set(ws.workspace_id, ws);
        if (ref.prefix === '@') hasAtUnique = true;
        if (ref.prefix === '#' && ref.trailingBang) hasHashBangUnique = true;
      } else if (ref.resolution.kind === 'ambiguous') {
        hasAmbiguity = true;
        for (const c of ref.resolution.candidates) conflictCandMap.set(c.workspace_id, c);
        notices.push(
          `「${ref.rawToken}」同时匹配多个工作区：${ref.resolution.candidates.map(c => `${c.name} (${c.workspace_id})`).join('、')}`
        );
      } else if (ref.resolution.kind === 'unmatched') {
        hasExplicitUnmatched = true;
        unmatchedTokens.push(ref.rawToken);
      }
    }

    const hasConflict = uniqueMap.size > 1;
    if (hasConflict) {
      notices.unshift(
        `正文中包含多个不同工作区前导符：${Array.from(uniqueMap.values()).map(w => `${w.name} (${w.workspace_id})`).join('、')}`
      );
    }
    if (hasExplicitUnmatched) {
      notices.push(`未匹配到工作区前导符：${unmatchedTokens.join('、')}`);
    }

    const resolvedWorkspace =
      !hasConflict && !hasAmbiguity && uniqueMap.size === 1
        ? Array.from(uniqueMap.values())[0]
        : null;
    const prefixDirectExecute =
      Boolean(resolvedWorkspace && !hasExplicitUnmatched && (hasAtUnique || hasHashBangUnique || cmdDirect));

    return {
      resolvedWorkspace,
      prefixDirectExecute,
      cmdDirect,
      cmdMode: cmdMode || 'WORK_TASK',
      explicitDomain,
      explicitPriority,
      hasConflict,
      hasAmbiguity,
      hasExplicitUnmatched,
      conflictCandidates: Array.from(conflictCandMap.values()),
      notices,
    };
  }

  function formatQcMentionToken(prefix, ws, wsList) {
    const cleanName = String(ws.name || '').trim();
    const dup =
      wsList.filter(x => String(x.name || '').trim().toLowerCase() === cleanName.toLowerCase()).length > 1;
    const isReservedDomain =
      prefix === '@' && ['工作', 'work', '生活', 'life', '个人', 'personal'].includes(cleanName.toLowerCase());
    if (dup || !cleanName || /["\r\n]/.test(cleanName) || isReservedDomain) {
      return `${prefix}${ws.workspace_id} `;
    }
    if (/[\s,，;；.。:：(\[（【)\]）】?!！？“”]/.test(cleanName)) {
      return `${prefix}"${cleanName}" `;
    }
    return `${prefix}${cleanName} `;
  }

  function closeQcMentionPopup() {
    ds.qcMentionState = null;
    const pop = document.getElementById('qc-mention-popup');
    if (pop) {
      pop.classList.add('hidden');
      pop.innerHTML = '';
    }
  }

  function renderQcMentionPopup() {
    const pop = document.getElementById('qc-mention-popup');
    const st = ds.qcMentionState;
    if (!pop || !st || !st.items.length) {
      closeQcMentionPopup();
      return;
    }
    pop.innerHTML = st.items
      .map((item, idx) => {
        const active = idx === st.activeIdx;
        return `
          <button type="button" data-qc-mention-idx="${idx}" class="w-full px-3 py-2 text-left flex items-center justify-between gap-2 ${active ? 'bg-indigo-50 text-indigo-900' : 'hover:bg-slate-50 text-slate-800'}">
            <div class="min-w-0">
              <div class="font-semibold truncate">${esc(item.label)}</div>
              ${item.sub ? `<div class="text-[10px] text-slate-500 truncate">${esc(item.sub)}</div>` : ''}
            </div>
            <span class="px-1.5 py-0.5 rounded border text-[10px] font-semibold shrink-0 ${item.badgeCls || 'border-slate-200 bg-slate-100 text-slate-600'}">${esc(item.badge)}</span>
          </button>
        `;
      })
      .join('');
    pop.classList.remove('hidden');
  }

  function updateQcMentionPopup() {
    const inp = document.getElementById('qc-content');
    if (!inp) return;
    const caret = typeof inp.selectionStart === 'number' ? inp.selectionStart : inp.value.length;
    const before = inp.value.slice(0, caret);
    const m = before.match(/(?:^|[\s(\[（【])([@#])([^\s@"#()\[\]（）【】,:;，；。：]*)$/);
    if (!m) {
      closeQcMentionPopup();
      return;
    }
    const prefix = m[1];
    const query = (m[2] || '').toLowerCase();
    const sigilPos = before.length - m[2].length - 1;
    if (prefix === '#' && sigilPos > 0 && before[sigilPos - 1] === '#') {
      closeQcMentionPopup();
      return;
    }

    const wsList = allWorkspaces();
    const matchedWs = wsList
      .filter(w => {
        if (!query) return true;
        return (
          String(w.workspace_id || '').toLowerCase().includes(query) ||
          String(w.name || '').toLowerCase().includes(query) ||
          String(w.work_dir || '').toLowerCase().includes(query) ||
          (w.routing_keywords || []).some(kw => String(kw || '').toLowerCase().includes(query))
        );
      })
      .slice(0, 7)
      .map(w => ({
        kind: 'ws',
        insertText: formatQcMentionToken(prefix, w, wsList),
        label: w.name,
        sub: `${w.workspace_id}${w.routing_keywords?.length ? ` · 关键词: ${w.routing_keywords.slice(0, 3).join(', ')}` : ''}`,
        badge: prefix === '@' ? `@ 直接执行 [${w.status}]` : `# 仅锁定 [${w.status}]`,
        badgeCls:
          prefix === '@'
            ? 'border-indigo-200 bg-indigo-50 text-indigo-700'
            : 'border-slate-200 bg-slate-100 text-slate-700',
      }));

    const items = [...matchedWs];
    if (prefix === '@') {
      const domains = [
        { token: '@工作 ', label: '@工作', sub: '分类为 WORK 领域（不指定工作区）' },
        { token: '@生活 ', label: '@生活', sub: '分类为 LIFE 领域（生活备忘）' },
        { token: '@个人 ', label: '@个人', sub: '分类为 PERSONAL 领域' },
      ];
      for (const dom of domains) {
        if (!query || dom.label.slice(1).includes(query)) {
          items.push({
            kind: 'domain',
            insertText: dom.token,
            label: dom.label,
            sub: dom.sub,
            badge: '领域标签',
            badgeCls: 'border-emerald-200 bg-emerald-50 text-emerald-700',
          });
        }
      }
    }

    if (!items.length) {
      closeQcMentionPopup();
      return;
    }
    ds.qcMentionState = {
      prefix,
      startIdx: sigilPos,
      endIdx: caret,
      items: items.slice(0, 8),
      activeIdx: 0,
    };
    renderQcMentionPopup();
  }

  function applyQcMentionItem(idx) {
    const inp = document.getElementById('qc-content');
    const st = ds.qcMentionState;
    if (!inp || !st || !st.items[idx]) return;
    const tok = st.items[idx].insertText;
    const before = inp.value.slice(0, st.startIdx);
    const after = inp.value.slice(st.endIdx);
    const needTrimLeadingSpace = after.startsWith(' ');
    const nextVal = before + tok + (needTrimLeadingSpace ? after.slice(1) : after);
    inp.value = nextVal;
    const nextCaret = before.length + tok.length;
    inp.focus();
    inp.setSelectionRange(nextCaret, nextCaret);
    closeQcMentionPopup();
    saveQcDraftText(nextVal);
    setQcError('');
    updateQcDirectivePreview();
  }

  function insertQcTokenAtCursor(tok, triggerMention) {
    const inp = document.getElementById('qc-content');
    if (!inp) return;
    const start = typeof inp.selectionStart === 'number' ? inp.selectionStart : inp.value.length;
    const end = typeof inp.selectionEnd === 'number' ? inp.selectionEnd : inp.value.length;
    const before = inp.value.slice(0, start);
    const after = inp.value.slice(end);
    const prev = before.slice(-1);
    const prefixSpace = before.length > 0 && !/[\s(\[（【]/.test(prev) ? ' ' : '';
    const inserted = prefixSpace + tok;
    inp.value = before + inserted + after;
    const nextCaret = before.length + inserted.length;
    inp.focus();
    inp.setSelectionRange(nextCaret, nextCaret);
    saveQcDraftText(inp.value);
    setQcError('');
    updateQcDirectivePreview();
    if (triggerMention) updateQcMentionPopup();
  }

  function updateQcDirectivePreview() {
    const inp = document.getElementById('qc-content');
    const wsSel = document.getElementById('qc-workspace-sel');
    const chk = document.getElementById('qc-dispatch-now');
    const prevBox = document.getElementById('qc-directive-preview');
    const submitBtn = document.getElementById('qc-submit-btn');
    if (!inp || !prevBox) return;

    const wsList = allWorkspaces();
    const parsed = parseQcDirectives(inp.value || '', wsList);
    const selWsId = String(wsSel?.value || '').trim();
    const selWs = selWsId ? resolveQcWorkspaceMeta(selWsId, wsList) : null;
    syncQcWorkspaceContextBadge();

    const prefixConflictsWithSel = Boolean(
      selWs &&
        ((parsed.resolvedWorkspace && parsed.resolvedWorkspace.workspace_id !== selWs.workspace_id) ||
          parsed.hasConflict ||
          parsed.hasAmbiguity ||
          parsed.hasExplicitUnmatched)
    );
    const nativeDirect = selWs
      ? !prefixConflictsWithSel && (parsed.prefixDirectExecute || parsed.cmdDirect)
      : parsed.prefixDirectExecute;

    if (chk && !ds.qcDispatchTouched) {
      chk.checked = nativeDirect;
    }

    const effectiveDirect = chk
      ? ds.qcDispatchTouched
        ? Boolean(chk.checked)
        : nativeDirect
      : nativeDirect;
    const targetWs = selWs || parsed.resolvedWorkspace || null;

    const chips = [];
    let boxCls = 'px-3 py-2 rounded-xl border text-[11px] flex flex-wrap items-center gap-2 ';

    if (selWs && prefixConflictsWithSel) {
      boxCls += 'border-amber-200 bg-amber-50 text-amber-900';
      if (effectiveDirect) {
        const modeTxt = parsed.cmdMode === 'ACP_TURN' ? 'ACP 主会话执行' : 'WorkTask 立即执行';
        chips.push(
          `<span class="px-1.5 py-0.5 rounded bg-indigo-600 text-white font-semibold">⚡ 直接执行 (${modeTxt})</span>`
        );
      }
      chips.push(`<b>已按下拉选定「${esc(selWs.name)}」</b>`);
      if (parsed.resolvedWorkspace && parsed.resolvedWorkspace.workspace_id !== selWs.workspace_id) {
        chips.push(`<span>将忽略正文前导符指向的「${esc(parsed.resolvedWorkspace.name)}」</span>`);
      } else if (parsed.notices.length) {
        chips.push(`<span>${esc(parsed.notices[0])}</span>`);
      }
    } else if (!selWs && (parsed.hasConflict || parsed.hasAmbiguity || parsed.hasExplicitUnmatched)) {
      boxCls += 'border-amber-200 bg-amber-50 text-amber-900';
      chips.push(`<span>⚠ ${esc(parsed.notices.join('；'))}（提交将安全回退收件箱待确认）</span>`);
    } else if (!selWs && parsed.cmdDirect && !parsed.resolvedWorkspace) {
      boxCls += 'border-amber-200 bg-amber-50 text-amber-900';
      chips.push('<span>⚠ 检测到 !执行 指令但未指定目标工作区，请从上方下拉选择或输入 @工作区 / #工作区</span>');
    } else if (targetWs && effectiveDirect) {
      boxCls += 'border-indigo-200 bg-indigo-50 text-indigo-900';
      const modeTxt = parsed.cmdMode === 'ACP_TURN' ? 'ACP 主会话执行' : 'WorkTask 立即执行';
      chips.push(
        `<span class="px-1.5 py-0.5 rounded bg-indigo-600 text-white font-semibold">⚡ 直接执行 (${modeTxt})</span>`
      );
      chips.push(`<span>目标工作区：<b>${esc(targetWs.name)}</b> (<code class="badge-mono">${esc(targetWs.workspace_id)}</code>)</span>`);
    } else if (targetWs) {
      const isCtxAutoBound = Boolean(
        selWs && ds.qcContextWorkspaceId && selWs.workspace_id === ds.qcContextWorkspaceId
      );
      if (isCtxAutoBound) {
        boxCls += 'border-emerald-200 bg-emerald-50 text-emerald-900';
        chips.push(
          `<span class="px-1.5 py-0.5 rounded bg-emerald-600 text-white font-semibold">📌 已关联当前工作区</span>`
        );
        chips.push(
          `<span>默认登记为「<b>${esc(targetWs.name)}</b>」(<code class="badge-mono">${esc(targetWs.workspace_id)}</code>) 项目草案 · 提交后入收件箱待确认</span>`
        );
      } else {
        boxCls += 'border-slate-200 bg-slate-50 text-slate-700';
        chips.push(`<span class="px-1.5 py-0.5 rounded bg-slate-800 text-white font-semibold">📌 锁定归属</span>`);
        chips.push(`<span>目标工作区：<b>${esc(targetWs.name)}</b> (<code class="badge-mono">${esc(targetWs.workspace_id)}</code>) · 提交后入收件箱待确认</span>`);
      }
      if (ds.qcDispatchTouched && nativeDirect && !chk?.checked) {
        chips.push('<span class="text-amber-700">（已手动取消直接执行）</span>');
      }
    }

    if (parsed.explicitDomain) {
      chips.push(`<span class="px-1.5 py-0.5 rounded bg-white border border-slate-200">领域：${esc(parsed.explicitDomain)}</span>`);
    }
    if (parsed.explicitPriority) {
      chips.push(`<span class="px-1.5 py-0.5 rounded bg-white border border-slate-200">优先级：${esc(parsed.explicitPriority)}</span>`);
    }

    if (chips.length) {
      prevBox.className = boxCls;
      prevBox.innerHTML = chips.join('');
    } else {
      prevBox.className = 'hidden';
      prevBox.innerHTML = '';
    }

    if (submitBtn && !ds.qcSubmitting) {
      if (targetWs && effectiveDirect) {
        submitBtn.textContent = '提交并直接分派执行 (Ctrl+Enter)';
        submitBtn.className = 'px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold';
      } else {
        submitBtn.textContent = '保存并后台整理 (Ctrl+Enter)';
        submitBtn.className = 'px-4 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold';
      }
    }
  }

  function openQuickCapture(opts = null) {
    const explicitWsId =
      opts && typeof opts === 'object' && typeof opts.workspaceId === 'string'
        ? opts.workspaceId.trim()
        : '';
    const activeCtxWsId =
      typeof getActiveWorkspaceId === 'function'
        ? String(getActiveWorkspaceId() || '').trim()
        : '';
    const contextWsId = explicitWsId || activeCtxWsId;
    ds.qcContextWorkspaceId = contextWsId;
    updateBadges();
    setQcError('');
    ds.qcDispatchTouched = false;
    closeQcMentionPopup();
    renderQcWorkspaceSelector(contextWsId);
    const chk = document.getElementById('qc-dispatch-now');
    if (chk) chk.checked = false;
    const inp = document.getElementById('qc-content');
    if (inp) {
      if (!inp.value.trim()) {
        const saved = loadQcDraftText();
        if (saved) inp.value = saved;
      }
      inp.scrollTop = 0;
    }
    updateQcDirectivePreview();
    openModal('quick-capture-modal');
    setTimeout(() => document.getElementById('qc-content')?.focus(), 40);
  }

  function onQuickCaptureClosed() {
    ds.qcContextWorkspaceId = '';
    closeQcMentionPopup();
    syncQcWorkspaceContextBadge();
  }

  async function submitQuickCapture() {
    if (ds.qcSubmitting) return;
    closeQcMentionPopup();
    const txt = (document.getElementById('qc-content')?.value || '').trim();
    if (!txt && ds.qcFiles.length === 0) {
      setQcError('请先填写草案正文或添加至少一个附件');
      return;
    }
    const wsId = String(document.getElementById('qc-workspace-sel')?.value || '').trim();
    const chk = document.getElementById('qc-dispatch-now');
    const dispatchOverride = ds.qcDispatchTouched ? Boolean(chk?.checked) : undefined;
    const parsed = parseQcDirectives(txt, allWorkspaces());
    const isWorkspaceContextAutoBound = Boolean(
      ds.qcContextWorkspaceId && wsId && wsId === ds.qcContextWorkspaceId
    );
    const defaultProjectDomain =
      isWorkspaceContextAutoBound && !parsed.explicitDomain ? 'WORK' : null;
    if (dispatchOverride === true && !wsId && !parsed.resolvedWorkspace) {
      setQcError(
        parsed.notices[0] ||
          '已勾选「提交后立即分派执行」，请先选择归属工作区或输入无歧义的 @工作区 / #工作区 标记'
      );
      return;
    }

    setQcError('');
    ds.qcSubmitting = true;
    const prefixConflictsWithSel = Boolean(
      wsId &&
        ((parsed.resolvedWorkspace && parsed.resolvedWorkspace.workspace_id !== wsId) ||
          parsed.hasConflict ||
          parsed.hasAmbiguity ||
          parsed.hasExplicitUnmatched)
    );
    const nativeDirect = wsId
      ? !prefixConflictsWithSel && (parsed.prefixDirectExecute || parsed.cmdDirect)
      : parsed.prefixDirectExecute;
    const willDirect = dispatchOverride === true || (!ds.qcDispatchTouched && nativeDirect);
    const btn = document.getElementById('qc-submit-btn');
    if (btn) {
      btn.disabled = true;
      const useLlmDirect =
        willDirect && ds.triageSettings?.mode && ds.triageSettings.mode !== 'RULES_ONLY';
      btn.textContent = useLlmDirect
        ? 'LLM 整理并分派中...'
        : willDirect
          ? '提交并分派中...'
          : '提交保存中...';
    }
    try {
      let created = null;
      if (ds.qcFiles.length > 0) {
        const fd = new FormData();
        fd.append('raw_content', txt || '（附件记录）');
        fd.append('source', 'WEB_QUICK');
        fd.append('auto_triage', 'true');
        fd.append('async_triage', 'true');
        if (wsId) fd.append('workspace_id', wsId);
        if (defaultProjectDomain) fd.append('domain', defaultProjectDomain);
        if (typeof dispatchOverride === 'boolean') {
          fd.append('dispatch_immediately', dispatchOverride ? 'true' : 'false');
        }
        ds.qcFiles.forEach(file => fd.append('files', file, file.name));
        created = await api.createDraftMultipart(fd);
      } else {
        const payload = {
          raw_content: txt,
          source: 'WEB_QUICK',
          auto_triage: true,
          async_triage: true,
        };
        if (wsId) payload.workspace_id = wsId;
        if (defaultProjectDomain) payload.domain = defaultProjectDomain;
        if (typeof dispatchOverride === 'boolean') {
          payload.dispatch_immediately = dispatchOverride;
        }
        created = await api.createDraftJson(payload);
      }
      const wasContextAutoBound = isWorkspaceContextAutoBound;
      ds.qcFiles = [];
      ds.qcDispatchTouched = false;
      ds.qcContextWorkspaceId = '';
      renderQcAttachments();
      const inp = document.getElementById('qc-content');
      if (inp) inp.value = '';
      const wsSel = document.getElementById('qc-workspace-sel');
      if (wsSel) wsSel.value = '';
      if (chk) chk.checked = false;
      saveQcDraftText('');
      setQcError('');
      syncQcWorkspaceContextBadge();
      updateQcDirectivePreview();
      closeModal('quick-capture-modal');
      if (created.status === 'DISPATCHED') {
        toast(
          `已直接分派 ${created.draft_id} 到工作区 ${created.dispatched_workspace_id || ''}${created.submit_notice ? `（${created.submit_notice}）` : ''}`,
          Boolean(created.submit_notice)
        );
      } else if (created.submit_notice) {
        toast(`已保存 ${created.draft_id}：${created.submit_notice}`, true);
      } else if (created.matched_workspace_id && (created.user_locked_fields || []).includes('matched_workspace_id')) {
        if (wasContextAutoBound) {
          toast(`已登记为工作区 ${created.matched_workspace_id} 的项目草案 ${created.draft_id}，正在后台整理…`);
        } else {
          toast(`已保存 ${created.draft_id} 并锁定工作区 ${created.matched_workspace_id}，正在后台整理…`);
        }
      } else {
        toast(`已保存 ${created.draft_id}，正在后台自动整理…`);
      }
      notifyDraftsMutated(created.dispatched_workspace_id || created.matched_workspace_id || wsId || null);
      if (created.status === 'DISPATCHED' && typeof refreshData === 'function') {
        await Promise.all([loadDraftsView(), refreshData()]);
      } else {
        await loadDraftsView();
      }
    } catch (err) {
      setQcError(`保存失败：${err.message}（正文与附件已保留，可直接修改或点击重试）`);
      toast(`保存草案失败: ${err.message}`, true);
    } finally {
      ds.qcSubmitting = false;
      if (btn) btn.disabled = false;
      updateQcDirectivePreview();
    }
  }

  // ---------- Attachment Authenticated Preview ----------
  const MAX_DRAFT_HTML_PREVIEW_BYTES = 5 * 1024 * 1024;
  const MAX_DRAFT_MD_PREVIEW_BYTES = 512 * 1024;

  function renderSandboxedDraftHtml(iframeEl, htmlText, allowScripts, assetCtx = null) {
    if (!iframeEl) return;
    if (typeof applySandboxedHtmlIframeFn === 'function') {
      applySandboxedHtmlIframeFn(iframeEl, htmlText, Boolean(allowScripts), assetCtx);
      return;
    }
    const sandboxVal = allowScripts ? 'allow-scripts' : '';
    const cspMeta = `<meta http-equiv="Content-Security-Policy" content="default-src 'none'; connect-src 'none'; form-action 'none'; base-uri 'none'; frame-src 'none'; object-src 'none'; img-src data: blob: https: http:; style-src 'unsafe-inline' data: https: http:; font-src data: https: http:; media-src data: blob:;${allowScripts ? " script-src 'unsafe-inline';" : ''}">`;
    iframeEl.setAttribute('sandbox', sandboxVal);
    iframeEl.setAttribute('referrerpolicy', 'no-referrer');
    iframeEl.srcdoc = `${cspMeta}${String(htmlText ?? '')}`;
  }

  async function openAttachmentPreview(draftId, attId) {
    const reqSeq = ++ds.attPreviewSeq;
    try {
      const draft = ds.entries.find(x => x.draft_id === draftId) || (await api.getDraft(draftId));
      if (reqSeq !== ds.attPreviewSeq) return;
      const att = (draft.attachments || []).find(a => a.attachment_id === attId);
      if (!att) {
        toast('未找到该附件记录', true);
        return;
      }
      revokePreviewUrl();
      const { blob, contentType } = await api.fetchDraftAttachmentBlob(draftId, attId, { inline: true });
      if (reqSeq !== ds.attPreviewSeq) return;
      const dlBlob = new Blob([blob], { type: 'application/octet-stream' });
      const dlUrl = URL.createObjectURL(dlBlob);
      ds.previewUrls.push(dlUrl);

      const titleEl = document.getElementById('draft-att-prev-title');
      if (titleEl) titleEl.textContent = `${att.original_filename} (${att.mime_type})`;
      const bodyEl = document.getElementById('draft-att-prev-body');
      if (!bodyEl) return;

      const fnameLower = String(att.original_filename || '').toLowerCase();
      const isSvg = /^image\/svg\+xml/i.test(contentType) || fnameLower.endsWith('.svg');
      const isSafeImg =
        /^image\/(png|jpeg|webp|gif|bmp|avif|x-icon|vnd\.microsoft\.icon|svg\+xml)/i.test(contentType) ||
        /\.(png|jpe?g|webp|gif|bmp|avif|ico|svg)$/.test(fnameLower);
      const isHtml = !isSafeImg && (/^text\/html/i.test(contentType) || /\.html?$/.test(fnameLower));
      const isMd = !isSafeImg && !isHtml && (/^text\/markdown/i.test(contentType) || /\.(md|markdown)$/.test(fnameLower));
      const isText = /^text\/|application\/json|application\/xml/i.test(contentType) || isHtml || isMd;
      let inner = '';
      let htmlSourceText = null;
      let htmlRenderReady = false;
      let mdRenderReady = false;
      ds.attHtmlAllowScripts = false;
      if (isSvg || isSafeImg) {
        const imgBlob = isSvg && blob.type !== 'image/svg+xml'
          ? new Blob([blob], { type: 'image/svg+xml' })
          : blob;
        const imgUrl = URL.createObjectURL(imgBlob);
        if (reqSeq !== ds.attPreviewSeq) {
          URL.revokeObjectURL(imgUrl);
          return;
        }
        ds.previewUrls.push(imgUrl);
        inner = `<div class="fe-media-canvas p-4 rounded-xl border border-slate-200 flex items-center justify-center"><img src="${imgUrl}" id="draft-att-media-img" data-is-svg="${isSvg ? '1' : '0'}" alt="${esc(att.original_filename)}" class="max-w-full max-h-[55vh] rounded-lg object-contain mx-auto" /></div>`;
      } else if (isHtml) {
        if (blob.size > MAX_DRAFT_HTML_PREVIEW_BYTES) {
          inner = `<div class="p-6 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 space-y-1"><div class="font-bold">HTML 附件体积较大 (${(blob.size / (1024 * 1024)).toFixed(2)} MB)，超过在线预览上限 (5 MB)</div><div class="text-[11px]">请点击上方「下载文件」后在本地打开查看。</div></div>`;
        } else {
          htmlSourceText = await blob.text();
          if (reqSeq !== ds.attPreviewSeq) return;
          htmlRenderReady = true;
          inner = `
            <div class="space-y-2">
              <div class="flex flex-wrap items-center justify-between gap-2">
                <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5 text-[11px]">
                  <button type="button" id="draft-att-mode-rendered" class="seg-pill active px-2.5 py-1 rounded-md font-semibold">渲染预览</button>
                  <button type="button" id="draft-att-mode-raw" class="seg-pill px-2.5 py-1 rounded-md font-semibold text-slate-600">HTML 源码</button>
                </div>
                <div id="draft-att-html-scripts-wrap" class="flex items-center gap-2 text-[10px] text-slate-500">
                  <label class="inline-flex items-center gap-1 cursor-pointer select-none text-slate-600"><input type="checkbox" id="draft-att-html-scripts-chk" /> <span>沙箱脚本</span></label>
                  <span id="draft-att-html-sandbox-badge">纯静态无脚本 · 禁用网络/同源</span>
                </div>
              </div>
              <div id="draft-att-render-box" class="fe-html-frame-wrap">
                <iframe id="draft-att-html-iframe" class="w-full h-[55vh] border border-slate-200 rounded-lg bg-white" sandbox="" referrerpolicy="no-referrer" title="HTML 附件沙箱预览"></iframe>
              </div>
              <pre id="draft-att-raw-box" class="hidden bg-slate-900 text-slate-100 p-4 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words max-h-[55vh] overflow-y-auto">${esc(htmlSourceText.slice(0, 128000))}</pre>
            </div>
          `;
        }
      } else if (isMd && safeMdRenderer) {
        if (blob.size > MAX_DRAFT_MD_PREVIEW_BYTES) {
          inner = `<div class="p-6 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 space-y-1"><div class="font-bold">Markdown 附件超过在线渲染上限 (512 KB)</div><div class="text-[11px]">请点击上方「下载文件」后查看完整文档。</div></div>`;
        } else {
          const mdText = await blob.text();
          if (reqSeq !== ds.attPreviewSeq) return;
          mdRenderReady = true;
          inner = `
            <div class="space-y-2">
              <div class="flex items-center justify-between gap-2">
                <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5 text-[11px]">
                  <button type="button" id="draft-att-mode-rendered" class="seg-pill active px-2.5 py-1 rounded-md font-semibold">渲染预览</button>
                  <button type="button" id="draft-att-mode-raw" class="seg-pill px-2.5 py-1 rounded-md font-semibold text-slate-600">Markdown 源码</button>
                </div>
              </div>
              <div id="draft-att-render-box" class="fe-md-view p-4 rounded-xl border border-slate-200 bg-white max-h-[55vh] overflow-y-auto">${safeMdRenderer(mdText)}</div>
              <pre id="draft-att-raw-box" class="hidden bg-slate-900 text-slate-100 p-4 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words max-h-[55vh] overflow-y-auto">${esc(mdText.slice(0, 128000))}</pre>
            </div>
          `;
        }
      } else if (isText) {
        const text = await blob.slice(0, 64 * 1024).text();
        if (reqSeq !== ds.attPreviewSeq) return;
        inner = `<pre class="bg-slate-900 text-slate-100 p-4 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words max-h-[55vh] overflow-y-auto">${esc(text)}</pre>`;
      } else {
        inner = `<div class="p-4 rounded-xl bg-slate-50 border border-slate-200 text-slate-600">该文件类型不支持内联预览，请点击下方下载按钮查看。</div>`;
      }

      if (reqSeq !== ds.attPreviewSeq) return;
      bodyEl.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5">
            <code class="badge-mono px-2 py-0.5 rounded bg-slate-100 text-[10px]">SHA256: ${esc(String(att.sha256 || '').slice(0, 16))}...</code>
            <span class="px-2 py-0.5 rounded-full border ${att.handover_status === 'HANDED_OVER' ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-slate-100 text-slate-600 border-slate-200'} text-[10px] font-semibold">${esc(att.handover_status)}</span>
            ${att.handover_rel_path ? `<code class="badge-mono px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 text-[10px]">${esc(att.handover_rel_path)}</code>` : ''}
          </div>
          <a href="${dlUrl}" download="${esc(att.original_filename)}" class="px-3 py-1 rounded-lg bg-slate-900 text-white font-semibold">下载文件</a>
        </div>
        ${inner}
      `;
      const draftImgEl = document.getElementById('draft-att-media-img');
      if (draftImgEl) {
        const syncDraftSvg = () => {
          if (draftImgEl.getAttribute('data-is-svg') === '1' && draftImgEl.naturalWidth === 0) {
            draftImgEl.classList.add('svg-no-intrinsic-size');
          }
        };
        draftImgEl.addEventListener('load', syncDraftSvg);
        draftImgEl.addEventListener('error', () => {
          const canvas = draftImgEl.parentElement;
          if (canvas) {
            canvas.innerHTML = '<div class="text-rose-600 font-medium text-center m-auto">⚠ 图像解码或加载失败</div>';
          }
        });
        if (draftImgEl.complete && (draftImgEl.naturalWidth > 0 || draftImgEl.getAttribute('data-is-svg') === '1')) {
          syncDraftSvg();
        }
      }
      if (htmlRenderReady && htmlSourceText != null) {
        const iframeEl = document.getElementById('draft-att-html-iframe');
        const attHtmlAssetCtx =
          att.handover_status === 'HANDED_OVER' && att.handover_workspace_id && att.handover_rel_path
            ? {
                wsId: att.handover_workspace_id,
                scope: 'workspace',
                filePath: att.handover_rel_path,
                source: 'auto',
              }
            : null;
        renderSandboxedDraftHtml(iframeEl, htmlSourceText, ds.attHtmlAllowScripts, attHtmlAssetCtx);
        const chk = document.getElementById('draft-att-html-scripts-chk');
        const badgeEl = document.getElementById('draft-att-html-sandbox-badge');
        chk?.addEventListener('change', () => {
          ds.attHtmlAllowScripts = Boolean(chk.checked);
          renderSandboxedDraftHtml(
            document.getElementById('draft-att-html-iframe'),
            htmlSourceText,
            ds.attHtmlAllowScripts,
            attHtmlAssetCtx
          );
          if (badgeEl) {
            badgeEl.textContent = ds.attHtmlAllowScripts
              ? 'allow-scripts · 禁用网络/同源访问'
              : '纯静态无脚本 · 禁用网络/同源';
          }
        });
      }
      if (htmlRenderReady || mdRenderReady) {
        const rBtn = document.getElementById('draft-att-mode-rendered');
        const wBtn = document.getElementById('draft-att-mode-raw');
        const rBox = document.getElementById('draft-att-render-box');
        const wBox = document.getElementById('draft-att-raw-box');
        const scriptsWrap = document.getElementById('draft-att-html-scripts-wrap');
        const setMode = mode => {
          const isRendered = mode !== 'raw';
          rBtn?.classList.toggle('active', isRendered);
          rBtn?.classList.toggle('text-slate-600', !isRendered);
          wBtn?.classList.toggle('active', !isRendered);
          wBtn?.classList.toggle('text-slate-600', isRendered);
          rBox?.classList.toggle('hidden', !isRendered);
          wBox?.classList.toggle('hidden', isRendered);
          scriptsWrap?.classList.toggle('hidden', !isRendered);
        };
        rBtn?.addEventListener('click', () => {
          setMode('rendered');
          if (mdRenderReady && safeDiagramHydrator) {
            safeDiagramHydrator(document.getElementById('draft-att-render-box'));
          }
        });
        wBtn?.addEventListener('click', () => setMode('raw'));
      }
      openModal('draft-att-preview-modal');
      if (mdRenderReady && safeDiagramHydrator) {
        safeDiagramHydrator(document.getElementById('draft-att-render-box'));
      }
    } catch (err) {
      toast(`加载附件失败: ${err.message}`, true);
    }
  }

  // ---------- Detail Drawer ----------
  async function openDraftDetail(draftId, opts = {}) {
    try {
      const d = await api.getDraft(draftId);
      ds.activeDraft = d;
      renderDraftDetail();
      openModal('draft-detail-drawer');
      const bodyEl = document.getElementById('draft-detail-body');
      if (bodyEl) bodyEl.scrollTop = 0;
      if (opts?.syncInbox && d?.draft_id) {
        const statusToSubTab = {
          CAPTURED: 'PENDING',
          TRIAGED: 'PENDING',
          DISPATCHED: 'DISPATCHED',
          COMPLETED: 'COMPLETED',
          KEPT: 'KEPT',
          MERGED: 'MERGED',
          ARCHIVED: 'ARCHIVED',
        };
        const targetSubTab = statusToSubTab[d.status] || 'ALL';
        const hasBlockingFilter =
          ds.execState !== 'ALL' ||
          ds.domain !== 'ALL' ||
          ds.kind !== 'ALL' ||
          ds.workspace !== 'ALL' ||
          ds.hasAttachments ||
          Boolean(String(ds.search || '').trim());
        if (ds.subTab !== targetSubTab || hasBlockingFilter) {
          ds.subTab = targetSubTab;
          ds.execState = 'ALL';
          ds.domain = 'ALL';
          ds.kind = 'ALL';
          ds.workspace = 'ALL';
          ds.hasAttachments = false;
          ds.search = '';
          ds.pageLimit = 50;
          ds.exhausted = false;
          ds._lastInboxSig = '';
          clearTimeout(ds.searchTimer);
          const domainEl = document.getElementById('draft-filter-domain');
          if (domainEl) domainEl.value = 'ALL';
          const kindEl = document.getElementById('draft-filter-kind');
          if (kindEl) kindEl.value = 'ALL';
          syncWorkspaceFilterSelect(
            document.getElementById('draft-filter-workspace'),
            allWorkspaces(),
            'ALL'
          );
          const searchEl = document.getElementById('draft-filter-search');
          if (searchEl) searchEl.value = '';
          const attBtn = document.getElementById('draft-filter-att-btn');
          if (attBtn) {
            attBtn.setAttribute('aria-pressed', 'false');
            attBtn.className =
              'px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-medium';
          }
        }
        ds._pendingHighlightDraftId = d.draft_id;
        loadDraftsView();
      }
    } catch (err) {
      toast(`读取草案失败: ${err.message}`, true);
    }
  }

  function renderDetailExecutionCard(d, wsList) {
    if (!d.execution && d.status !== 'COMPLETED') return '';
    const ex = d.execution;
    const wsId = d.dispatched_workspace_id || '';
    const wsName =
      ex?.workspace_name ||
      wsList.find(w => w.workspace_id === wsId)?.name ||
      wsId ||
      '--';
    const rawSessionKey = ex?.session_key || d.dispatched_session_key || '';
    const subDestroyed =
      Boolean(rawSessionKey.trim().toLowerCase().startsWith('draft-')) &&
      (d.subsession_reclaim_status === 'DESTROYED' || ex?.subsession_reclaim_status === 'DESTROYED');
    const sessionKey = subDestroyed ? 'main' : rawSessionKey;
    const reclaimMeta = d.subsession_reclaim_status
      ? SUBSESSION_RECLAIM_META[d.subsession_reclaim_status]
      : null;
    const filePath = d.dispatched_commit_sha ? `drafts/${d.draft_id}/DRAFT.md` : '';

    if (d.status === 'COMPLETED') {
      const byLabel = COMPLETED_BY_LABELS[d.completed_by] || '已完成';
      return `
        <div class="p-3.5 rounded-xl bg-emerald-50 border border-emerald-200 space-y-2">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex flex-wrap items-center gap-1.5">
              <span class="px-2 py-0.5 rounded-full bg-emerald-600 text-white text-[10.5px] font-bold">✓ 已完成</span>
              <span class="font-semibold text-emerald-900">${esc(byLabel)}</span>
              ${d.completed_at ? `<span class="text-[11px] text-emerald-700">${esc(fmtShortTime(d.completed_at))}</span>` : ''}
            </div>
            ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-2.5 py-1 rounded-lg bg-white border border-emerald-300 text-emerald-800 font-semibold hover:bg-emerald-100">打开工作区控制台 ↗</button>` : ''}
          </div>
          ${d.resolution_summary ? `<div class="p-2.5 rounded-lg bg-white border border-emerald-200 text-slate-700 whitespace-pre-wrap">${esc(cleanPreviewMd(d.resolution_summary))}</div>` : ''}
        </div>
      `;
    }

    const em = EXEC_STATE_META[ex?.summary_state] || EXEC_STATE_META.QUEUED;
    const execLabel = resolveExecStateLabel(ex, ex?.summary_state || 'QUEUED');
    const reviewMeta = d.last_review_status ? REVIEW_STATUS_META[d.last_review_status] : null;
    const pct = ex?.item_progress_pct ?? ex?.task_progress_pct ?? null;
    return `
      <div class="p-3.5 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5">
            <span class="inline-flex items-center gap-1.5 px-2 py-0.5 rounded-full border text-[10.5px] font-bold ${em.cls}">
              <span class="w-1.5 h-1.5 rounded-full ${em.dot}"></span>${esc(execLabel)}
            </span>
            ${d.followup_count > 0 ? `<span class="px-1.5 py-0.5 rounded-full bg-sky-100 text-sky-800 border border-sky-200 text-[10px] font-semibold">补充第 ${d.followup_count} 轮</span>` : ''}
            ${reviewMeta ? `<span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${reviewMeta.cls}">${esc(reviewMeta.label)}</span>` : ''}
            ${reclaimMeta ? `<span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${reclaimMeta.cls}">${esc(reclaimMeta.label)}</span>` : ''}
            <span class="font-bold text-slate-800">→ ${esc(wsName)}</span>
            ${d.dispatched_task_id ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px]">${esc(d.dispatched_task_id)}</code>` : ''}
            ${d.dispatched_item_id ? `<code class="badge-mono px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px]">${esc(d.dispatched_item_id)}</code>` : ''}
          </div>
          <div class="flex flex-wrap gap-1.5">
            ${['QUEUED', 'PAUSED', 'FAILED'].includes(ex?.summary_state) && d.dispatched_item_id ? `<button type="button" data-draft-act="trigger-draft" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-sky-600 hover:bg-sky-700 text-white font-semibold">${ex?.summary_state === 'FAILED' ? '重试执行 ▶' : ex?.summary_state === 'PAUSED' ? '恢复执行 ▶' : '立即执行 ▶'}</button>` : ''}
            ${wsId && filePath ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(wsId)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(filePath)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 text-slate-700 font-medium">查看文件</button>` : ''}
          </div>
        </div>
        ${pct != null ? `<div class="flex items-center gap-2"><div class="flex-1 h-1.5 rounded-full bg-slate-200 overflow-hidden"><div class="h-full rounded-full bg-teal-600" style="width:${Math.min(100, Math.max(0, pct))}%"></div></div><span class="badge-mono text-[10.5px] text-slate-600">${pct}%</span></div>` : ''}
        ${ex?.last_error ? `<div class="p-2 rounded-lg bg-rose-50 border border-rose-200 text-rose-800">${esc(ex.last_error)}</div>` : ''}
        ${ex?.outcome_preview ? `<div class="p-2 rounded-lg bg-white border border-indigo-200 text-slate-700"><span class="font-semibold text-indigo-700">${ex?.item_status === 'SESSION_IDLE' ? '最新回复摘要：' : '执行结果摘要：'}</span>${esc(cleanPreviewMd(ex.outcome_preview))}</div>` : ''}
        ${d.last_review_note ? `<div class="p-2 rounded-lg ${d.last_review_status === 'GAPS_FOUND' ? 'bg-amber-50 border border-amber-200 text-amber-900' : 'bg-white border border-slate-200 text-slate-600'}"><span class="font-semibold">核验说明：</span>${esc(cleanPreviewMd(d.last_review_note))}</div>` : ''}
        ${d.main_review_summary || ex?.main_review_summary ? `<div class="p-2 rounded-lg bg-teal-50/70 border border-teal-200 text-teal-900"><span class="font-semibold">main 验收回收结论：</span>${esc(cleanPreviewMd(d.main_review_summary || ex?.main_review_summary))}${d.subsession_destroyed_at ? ` <span class="text-[10.5px] text-teal-700">（临时子会话已于 ${esc(fmtShortTime(d.subsession_destroyed_at))} 自动销毁）</span>` : ''}</div>` : ''}
      </div>
    `;
  }

  function renderDraftDetail() {
    const d = ds.activeDraft;
    if (!d) return;
    const locked = new Set(d.user_locked_fields || []);
    const wsList = allWorkspaces();
    const matchedWs = d.matched_workspace_id
      ? wsList.find(w => w.workspace_id === d.matched_workspace_id)
      : null;
    const isMetaReadOnly =
      d.status === 'DISPATCHED' ||
      d.status === 'MERGED' ||
      d.status === 'COMPLETED' ||
      d.status === 'ARCHIVED';
    const isChecklistEditable = d.status !== 'MERGED';
    ds.detailDirty = false;
    ds.detailPendingUpdate = null;

    const idEl = document.getElementById('dd-id');
    const hdEl = document.getElementById('dd-heading');
    const triageHint =
      d.triage_status === 'PENDING'
        ? ' · ⏳ 等待后台整理…'
        : d.triage_status === 'RUNNING'
          ? ' · ⚡ 后台整理中…'
          : d.triage_status === 'FAILED'
            ? ' · ⚠ 整理失败'
            : '';
    if (idEl) idEl.textContent = `${d.draft_id} · ${SOURCE_LABELS[d.source] || d.source} · ${fmtShortTime(d.created_at)}${triageHint}`;
    if (hdEl) hdEl.textContent = d.title || '草案详情';

    const bodyEl = document.getElementById('draft-detail-body');
    if (!bodyEl) return;

    const visibleActions = getVisibleDraftActionEntries(d);
    const doneCnt = visibleActions.filter(it => it.done).length;

    const checklistBlock = `
      <div class="p-3 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
        <div class="flex items-center justify-between gap-2">
          <span class="font-bold text-slate-800">行动项清单</span>
          <span class="text-[11px] font-semibold ${visibleActions.length && doneCnt === visibleActions.length ? 'text-emerald-700' : 'text-slate-500'}">已完成 ${doneCnt}/${visibleActions.length}</span>
        </div>
        ${
          visibleActions.length
            ? `<div class="space-y-1.5">${visibleActions
                .map(entry => {
                  const checked = entry.done;
                  return `
                    <div class="flex items-center gap-2 p-1.5 rounded-lg bg-white border border-slate-200">
                      <input type="checkbox" data-dd-check-item="${entry.idx}" ${checked ? 'checked' : ''} ${!isChecklistEditable ? 'disabled' : ''} class="rounded border-slate-300 cursor-pointer" />
                      <span class="flex-1 ${checked ? 'line-through text-slate-400' : 'text-slate-800'}">${esc(entry.text)}</span>
                      ${!isMetaReadOnly ? `<button type="button" data-dd-rm-item="${entry.idx}" class="px-1.5 py-0.5 rounded text-slate-400 hover:text-rose-600 hover:bg-rose-50" title="删除此行动项">×</button>` : ''}
                    </div>
                  `;
                })
                .join('')}</div>`
            : '<div class="text-slate-400 text-[11px]">暂无行动项，可在下方手动添加</div>'
        }
        ${
          !isMetaReadOnly
            ? `<div class="flex gap-1.5 pt-1">
                <input id="dd-new-action-item" type="text" placeholder="添加新的行动项，回车确认..." class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
                <button id="dd-add-action-item-btn" type="button" class="px-3 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">+ 添加</button>
              </div>`
            : ''
        }
      </div>
    `;

    const contentBlock =
      ds.detailTab === 'organized'
        ? `
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
            <div class="sm:col-span-2">
              <label class="block font-semibold text-slate-700 mb-1">标题 ${locked.has('title') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <input id="dd-title-inp" value="${esc(d.title || '')}" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100" />
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">领域 ${locked.has('domain') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <select id="dd-domain-sel" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">
                <option value="" ${!d.domain ? 'selected' : ''}>未设定</option>
                ${['WORK', 'LIFE', 'PERSONAL', 'OTHER'].map(v => `<option value="${v}" ${d.domain === v ? 'selected' : ''}>${esc(DOMAIN_META[v]?.label || v)} (${v})</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">类型 ${locked.has('kind') ? '<span class="px-1.5 py-0 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">已锁定</span>' : ''}</label>
              <select id="dd-kind-sel" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">
                <option value="" ${!d.kind ? 'selected' : ''}>未设定</option>
                ${['IDEA', 'ISSUE', 'TODO', 'NOTE'].map(v => `<option value="${v}" ${d.kind === v ? 'selected' : ''}>${esc(KIND_META[v]?.label || v)} (${v})</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">优先级</label>
              <select id="dd-prio-sel" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">
                <option value="" ${!d.priority ? 'selected' : ''}>未设定</option>
                ${['P0', 'P1', 'P2', 'P3'].map(v => `<option value="${v}" ${d.priority === v ? 'selected' : ''}>${v}</option>`).join('')}
              </select>
            </div>
            <div>
              <label class="block font-semibold text-slate-700 mb-1">标签（逗号分隔）</label>
              <input id="dd-tags-inp" value="${esc((d.tags || []).join(', '))}" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100" />
            </div>
            <div class="sm:col-span-2">
              <label class="block font-semibold text-slate-700 mb-1">整理摘要</label>
              <textarea id="dd-summary-inp" rows="3" ${isMetaReadOnly ? 'disabled' : ''} class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">${esc(d.organized_summary || '')}</textarea>
            </div>
          </div>
          ${checklistBlock}
          ${
            !isMetaReadOnly
              ? `<div class="flex flex-wrap items-center justify-between gap-2">
                  <label class="flex items-center gap-1.5 text-[11px] text-slate-600 cursor-pointer">
                    <input id="dd-force-retriage" type="checkbox" class="rounded border-slate-300" />
                    重整理时覆盖人工锁定字段
                  </label>
                  <div class="flex gap-2">
                    <button id="dd-save-btn" type="button" class="px-3 py-1.5 rounded-lg bg-slate-900 hover:bg-slate-800 text-white font-semibold">保存修改</button>
                    <button id="dd-retriage-btn" type="button" class="px-3 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">↻ 重新整理</button>
                  </div>
                </div>`
              : d.status === 'COMPLETED'
                ? `<div class="p-3 rounded-xl bg-emerald-50/50 border border-emerald-200 space-y-2">
                    <label class="block font-semibold text-emerald-900">结单备注 / 结论摘要（可补充修订）</label>
                    <textarea id="dd-resolution-inp" rows="2" placeholder="补充结论摘要或验收说明..." class="w-full px-3 py-1.5 border border-emerald-200 rounded-lg bg-white">${esc(d.resolution_summary || '')}</textarea>
                    <div class="flex justify-end">
                      <button id="dd-save-resolution-btn" type="button" class="px-3 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">保存结单备注</button>
                    </div>
                  </div>`
                : ''
          }
        `
        : !isMetaReadOnly
          ? `
            <div class="p-3.5 rounded-xl bg-slate-50 border border-slate-200 space-y-2.5">
              <div class="flex items-center justify-between gap-2">
                <div class="text-[11px] font-semibold text-indigo-700">原始输入正文（未分派前可重新编辑并触发后台重整理）</div>
              </div>
              <textarea id="dd-raw-inp" rows="8" class="w-full px-3 py-2 border border-slate-300 rounded-xl bg-white text-slate-800 font-sans leading-relaxed focus:outline-none focus:border-indigo-500">${esc(d.raw_content)}</textarea>
              <div class="flex flex-wrap justify-end gap-2">
                <button id="dd-save-raw-btn" type="button" class="px-3 py-1.5 rounded-lg border border-slate-300 bg-white hover:bg-slate-100 text-slate-700 font-semibold">仅保存原文</button>
                <button id="dd-save-raw-retriage-btn" type="button" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">保存原文并后台重整理</button>
              </div>
            </div>
          `
          : `
            <div class="p-3.5 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
              <div class="text-[11px] font-semibold text-indigo-700">原始输入正文（已分派/终态只读留存）</div>
              <pre class="whitespace-pre-wrap break-words text-slate-800 font-sans leading-relaxed">${esc(d.raw_content)}</pre>
            </div>
          `;

    const attBlock = `
      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="flex items-center justify-between">
          <span class="font-bold text-slate-800">附件清单 (${(d.attachments || []).length})</span>
          ${
            !isMetaReadOnly && d.status !== 'COMPLETED'
              ? `<label class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold cursor-pointer hover:bg-indigo-100">+ 上传附件<input id="dd-add-att-input" type="file" multiple class="hidden" /></label>`
              : '<span class="px-2 py-0.5 rounded-full bg-slate-100 text-slate-600 border border-slate-200 text-[10px] font-semibold">只读附件列表</span>'
          }
        </div>
        ${
          (d.attachments || []).length
            ? d.attachments
                .map(
                  a => `
              <div class="p-2 rounded-lg bg-slate-50 border border-slate-200 flex flex-wrap items-center justify-between gap-2">
                <div class="min-w-0">
                  <div class="badge-mono font-semibold text-slate-800 truncate">${esc(a.original_filename)}</div>
                  <div class="text-[10.5px] text-slate-500">
                    ${fmtBytes(a.size_bytes)} ·
                    ${a.handover_status === 'HANDED_OVER' ? `已交接: <code class="badge-mono">${esc(a.handover_rel_path || '')}</code>` : esc(a.handover_status)}
                  </div>
                </div>
                <div class="flex gap-1.5">
                  <button type="button" data-draft-act="preview-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-100">预览</button>
                  ${
                    a.handover_status !== 'HANDED_OVER' && !isMetaReadOnly
                      ? `<button type="button" data-draft-act="del-att" data-draft-id="${esc(d.draft_id)}" data-att-id="${esc(a.attachment_id)}" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700">移除</button>`
                      : a.handover_status === 'HANDED_OVER'
                        ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(a.handover_workspace_id || d.dispatched_workspace_id || '')}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(a.handover_rel_path || '')}" class="px-2 py-1 rounded bg-emerald-600 text-white">工作区查看</button>`
                        : ''
                  }
                </div>
              </div>
            `
                )
                .join('')
            : '<div class="text-slate-400">暂无附件</div>'
        }
      </div>
    `;

    const matchBlock = `
      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="font-bold text-slate-800">Workspace 推荐匹配</div>
        <div class="text-slate-600 flex flex-wrap items-center gap-1.5">
          ${
            matchedWs
              ? `${locked.has('matched_workspace_id') ? '<span class="px-1.5 py-0.5 rounded bg-indigo-50 border border-indigo-200 text-indigo-700 text-[10px] font-semibold">📌 已锁定</span>' : ''}<span>当前选定：<b class="text-indigo-700">${esc(matchedWs.name)}</b> — ${esc(d.match_reason || '')}</span>`
              : '当前未匹配工作区'
          }
        </div>
        ${
          (d.match_candidates || []).length && !isMetaReadOnly
            ? `<div class="flex flex-wrap gap-1.5">${d.match_candidates
                .map(
                  cand => `<button type="button" data-draft-act="pick-cand" data-draft-id="${esc(d.draft_id)}" data-ws-id="${esc(cand.workspace_id)}" class="px-2.5 py-1 rounded-lg border ${d.matched_workspace_id === cand.workspace_id ? 'border-indigo-500 bg-indigo-50 text-indigo-700 font-semibold' : 'border-slate-200 bg-white text-slate-700'}">${esc(cand.workspace_name)} (${Math.round(cand.confidence * 100)}%)</button>`
                )
                .join('')}</div>`
            : ''
        }
      </div>
    `;

    const historyBlock =
      (d.dispatch_history || []).length
        ? `<div class="p-3 rounded-xl border border-amber-200 bg-amber-50/50 space-y-1.5">
            <div class="font-bold text-amber-900">改派审计历史 (${d.dispatch_history.length})</div>
            ${d.dispatch_history
              .map(
                h => `<div class="text-[11px] text-amber-900/90 flex flex-wrap items-center gap-1.5">
                  <span class="badge-mono text-slate-500">${esc(fmtShortTime(h.rerouted_at))}</span>
                  <span class="badge-mono">${esc(h.from_workspace_id || '--')}</span>
                  <span>→</span>
                  <span class="badge-mono font-semibold">${esc(h.to_workspace_id)}</span>
                  ${h.reason ? `<span class="text-slate-600">（${esc(h.reason)}）</span>` : ''}
                </div>`
              )
              .join('')}
          </div>`
        : '';

    const detailTriageNotice =
      d.triage_status === 'PENDING' || d.triage_status === 'RUNNING'
        ? `<div class="px-3 py-2 rounded-xl border border-indigo-200 bg-indigo-50/80 text-indigo-800 text-[11px] font-semibold animate-pulse">${d.triage_status === 'RUNNING' ? '⚡ 后台正在整理本草案，完成后将自动同步结果…' : '⏳ 已排队等待后台整理…'}</div>`
        : (d.triage_status === 'FAILED' || d.triage_error) && !isMetaReadOnly
          ? `<div class="px-3 py-2 rounded-xl border border-rose-200 bg-rose-50/80 text-rose-800 text-[11px] flex flex-wrap items-center justify-between gap-2">
              <div class="min-w-0 flex-1 break-all"><span class="font-bold">自动整理异常：</span>${esc(d.triage_error || '后台整理失败')}</div>
              <button type="button" data-draft-act="retriage" data-draft-id="${esc(d.draft_id)}" class="px-2.5 py-1 rounded-lg bg-rose-600 hover:bg-rose-700 text-white font-semibold shrink-0">↻ 重试整理</button>
            </div>`
          : '';

    bodyEl.innerHTML = `
      <div id="dd-stale-notice-slot"></div>
      ${detailTriageNotice}
      ${renderDraftOriginBannerHtml(d, wsList)}
      ${renderDetailExecutionCard(d, wsList)}
      <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">
        <button type="button" data-dd-tab="organized" class="seg-pill ${ds.detailTab === 'organized' ? 'active' : 'text-slate-600'} px-3 py-1 rounded-md font-semibold">整理结果</button>
        <button type="button" data-dd-tab="raw" class="seg-pill ${ds.detailTab === 'raw' ? 'active' : 'text-slate-600'} px-3 py-1 rounded-md font-semibold">原始正文</button>
      </div>
      ${contentBlock}
      ${attBlock}
      ${matchBlock}
      ${historyBlock}
    `;

    const footEl = document.getElementById('draft-detail-foot');
    if (footEl) {
      const wsId = d.dispatched_workspace_id || '';
      const rawSessionKey = d.execution?.session_key || d.dispatched_session_key || '';
      const subDestroyed =
        Boolean(rawSessionKey.trim().toLowerCase().startsWith('draft-')) &&
        (d.subsession_reclaim_status === 'DESTROYED' ||
          d.execution?.subsession_reclaim_status === 'DESTROYED');
      const sessionKey = subDestroyed ? 'main' : rawSessionKey;
      const filePath = d.dispatched_commit_sha ? `drafts/${d.draft_id}/DRAFT.md` : '';

      if (d.status === 'DISPATCHED') {
        const summarySt = d.execution?.summary_state || 'QUEUED';
        const consoleLabel = subDestroyed
          ? '在 main 查看 ↗'
          : summarySt === 'AWAITING_REVIEW' && d.execution?.item_status !== 'SESSION_IDLE'
            ? '查看结果 ↗'
            : '进入控制台 ↗';
        const canFollowup =
          Boolean(wsId) &&
          ((summarySt === 'AWAITING_REVIEW' && d.execution?.item_status !== 'SESSION_IDLE') ||
            summarySt === 'FAILED');
        const canArchiveDispatched = summarySt === 'FAILED' || summarySt === 'TARGET_DELETED';
        const canCompleteDispatched = summarySt !== 'RUNNING' && summarySt !== 'AWAITING_INPUT';
        footEl.innerHTML = `
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="open-reroute" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-amber-300 bg-amber-50 hover:bg-amber-100 text-amber-900 font-semibold">⇄ 改派</button>
            <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100 font-semibold">退回重派 ↺</button>
            ${canArchiveDispatched ? `<button type="button" data-draft-act="archive" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100">归档</button>` : ''}
          </div>
          <div class="flex flex-wrap gap-2">
            ${wsId ? `<button type="button" data-draft-act="jump-console" data-ws-id="${esc(wsId)}" data-session-key="${esc(sessionKey)}" class="px-3.5 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">${consoleLabel}</button>` : ''}
            ${canFollowup ? `<button type="button" data-draft-act="open-followup" data-draft-id="${esc(d.draft_id)}" class="px-3.5 py-1.5 rounded-lg border border-sky-300 bg-sky-50 hover:bg-sky-100 text-sky-800 font-semibold">补充执行 ▶</button>` : ''}
            ${canCompleteDispatched ? `<button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-4 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">验收完成 ✓</button>` : ''}
          </div>
        `;
      } else if (d.status === 'COMPLETED') {
        footEl.innerHTML = `
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium">重新打开 ↺</button>
            <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>
          </div>
          <div class="flex flex-wrap gap-2">
            ${wsId && filePath ? `<button type="button" data-draft-act="jump-ws-files" data-ws-id="${esc(wsId)}" data-draft-id="${esc(d.draft_id)}" data-file-path="${esc(filePath)}" class="px-4 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">打开目标工作区文件 ↗</button>` : ''}
          </div>
        `;
      } else if (d.status === 'MERGED') {
        footEl.innerHTML = `
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>
          </div>
          <div class="flex flex-wrap gap-2">
            ${d.merged_into_draft_id ? `<button type="button" data-draft-act="open-detail" data-draft-id="${esc(d.merged_into_draft_id)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">查看合并后主草案 →</button>` : ''}
          </div>
        `;
      } else if (d.status === 'ARCHIVED') {
        footEl.innerHTML = `
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>
          </div>
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="reopen" data-draft-id="${esc(d.draft_id)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">撤回归档 ↺</button>
          </div>
        `;
      } else {
        footEl.innerHTML = `
          <div class="flex flex-wrap gap-2">
            ${d.status !== 'KEPT' ? `<button type="button" data-draft-act="keep" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100">保留备忘</button>` : ''}
            <button type="button" data-draft-act="archive" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-100">归档</button>
            <button type="button" data-draft-act="delete" data-draft-id="${esc(d.draft_id)}" class="px-3 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>
          </div>
          <div class="flex flex-wrap gap-2">
            <button type="button" data-draft-act="open-complete" data-draft-id="${esc(d.draft_id)}" class="px-3.5 py-1.5 rounded-lg bg-emerald-600 hover:bg-emerald-700 text-white font-semibold">标为完成 ✓</button>
            <button type="button" data-draft-act="open-dispatch" data-draft-id="${esc(d.draft_id)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">正式分派并交接 →</button>
          </div>
        `;
      }
    }
  }

  // ---------- Complete / Acceptance Modal ----------
  async function openCompleteModal(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.completeDraft = d;
      const isSessionIdle = d.execution?.item_status === 'SESSION_IDLE';
      const sessionKey = d.execution?.session_key || d.dispatched_session_key || '';
      const defaultCloseAcp = isSessionIdle && sessionKey.startsWith('draft-');
      const prefillSummary = d.resolution_summary || d.execution?.outcome_preview || '';

      const subEl = document.getElementById('dc-subtitle');
      if (subEl) {
        subEl.textContent = `${d.draft_id} · ${d.title || '未命名草案'}`;
      }
      const body = document.getElementById('draft-complete-body');
      if (!body) return;
      body.innerHTML = `
        <div>
          <label class="block font-semibold text-slate-700 mb-1">结单备注 / 结论摘要（可选）</label>
          <textarea id="dc-summary-inp" rows="4" placeholder="记录执行结论、决策要点或验收说明..." class="w-full px-3 py-2 border border-slate-200 rounded-xl bg-white focus:outline-none focus:border-emerald-500">${esc(prefillSummary)}</textarea>
        </div>
        ${
          isSessionIdle
            ? `<label class="flex items-start gap-2.5 p-3 rounded-xl bg-indigo-50 border border-indigo-200 text-indigo-900 cursor-pointer">
                <input id="dc-close-acp-chk" type="checkbox" ${defaultCloseAcp ? 'checked' : ''} class="mt-0.5 rounded border-indigo-300" />
                <span>
                  <b>同时结束关联 ACP 会话（session: ${esc(sessionKey || 'main')}）</b><br/>
                  <span class="text-[11px] text-indigo-700">${
                    defaultCloseAcp
                      ? '当前为独立草案会话，建议随结单一起关闭并标记任务项 COMPLETED。'
                      : '当前为共享会话，默认保留会话继续使用；如确认本轮任务结束可勾选关闭。'
                  }</span>
                </span>
              </label>`
            : ''
        }
      `;
      openModal('draft-complete-modal');
    } catch (err) {
      toast(`加载草案失败: ${err.message}`, true);
    }
  }

  async function confirmCompleteDraft() {
    const d = ds.completeDraft;
    if (!d) return;
    const btn = document.getElementById('draft-complete-confirm-btn');
    if (btn) btn.disabled = true;
    try {
      const resolution_summary = document.getElementById('dc-summary-inp')?.value?.trim() || null;
      const closeAcpEl = document.getElementById('dc-close-acp-chk');
      const complete_acp_session = closeAcpEl ? Boolean(closeAcpEl.checked) : false;
      const updated = await api.completeDraft(d.draft_id, {
        resolution_summary,
        complete_acp_session,
      });
      ds.selectedIds.delete(d.draft_id);
      if (ds.activeDraft?.draft_id === d.draft_id) {
        ds.activeDraft = updated;
        renderDraftDetail();
      }
      closeModal('draft-complete-modal');
      toast(`草案 ${d.draft_id} 已标记为完成`);
      await Promise.all([loadDraftsView(), refreshData()]);
      notifyDraftsMutated(d.dispatched_workspace_id || null);
    } catch (err) {
      toast(`标为完成失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Follow-up Execution Modal ----------
  async function openFollowupModal(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.followupDraft = d;
      const unchecked = getVisibleDraftActionEntries(d)
        .filter(it => !it.done)
        .map(it => it.text);
      const nextRound = Number(d.followup_count || 0) + 1;
      const subEl = document.getElementById('df-subtitle');
      if (subEl) {
        subEl.textContent = `${d.draft_id} · ${d.title || '未命名草案'} · 将追加第 ${nextRound} 轮补充执行`;
      }
      const body = document.getElementById('draft-followup-body');
      if (!body) return;
      body.innerHTML = `
        ${
          d.execution?.outcome_preview
            ? `<div class="p-2.5 rounded-xl bg-slate-50 border border-slate-200 text-slate-700">
                 <div class="text-[11px] font-semibold text-slate-600 mb-0.5">上一轮执行摘要</div>
                 <div class="line-clamp-3">${esc(cleanPreviewMd(d.execution.outcome_preview))}</div>
               </div>`
            : ''
        }
        ${
          unchecked.length
            ? `<label class="flex items-start gap-2.5 p-3 rounded-xl bg-sky-50 border border-sky-200 text-sky-900 cursor-pointer">
                 <input id="df-include-unchecked-chk" type="checkbox" checked class="mt-0.5 rounded border-sky-300" />
                 <span>
                   <b>自动带入 ${unchecked.length} 条未勾选行动项</b>
                   <ul class="mt-1 list-disc list-inside text-[11px] text-sky-800 space-y-0.5">
                     ${unchecked.slice(0, 6).map(it => `<li>${esc(it)}</li>`).join('')}
                     ${unchecked.length > 6 ? `<li>...其余 ${unchecked.length - 6} 项</li>` : ''}
                   </ul>
                 </span>
               </label>`
            : ''
        }
        <div>
          <label class="block font-semibold text-slate-700 mb-1">补充执行要求 / 遗漏修复说明${unchecked.length ? '（可选）' : '（必填）'}</label>
          <textarea id="df-instruction-inp" rows="4" placeholder="描述遗漏的功能点、未完成的代码改动、需要补充的测试或验证标准..." class="w-full px-3 py-2 border border-slate-200 rounded-xl bg-white focus:outline-none focus:border-indigo-500">${esc(d.last_review_status === 'GAPS_FOUND' && d.last_review_note ? d.last_review_note : '')}</textarea>
        </div>
      `;
      openModal('draft-followup-modal');
    } catch (err) {
      toast(`加载草案失败: ${err.message}`, true);
    }
  }

  async function confirmFollowupDraft() {
    const d = ds.followupDraft;
    if (!d) return;
    const instruction = document.getElementById('df-instruction-inp')?.value?.trim() || '';
    const incEl = document.getElementById('df-include-unchecked-chk');
    const includeUnchecked = incEl ? Boolean(incEl.checked) : false;
    if (!instruction && !includeUnchecked) {
      toast('请填写补充执行说明，或勾选未完成行动项', true);
      return;
    }
    const btn = document.getElementById('draft-followup-confirm-btn');
    if (btn?.disabled) return;
    if (btn) btn.disabled = true;
    try {
      const resp = await api.followupDraft(d.draft_id, {
        instruction: instruction || null,
        include_unchecked_action_items: includeUnchecked,
        trigger_immediately: true,
      });
      if (ds.activeDraft?.draft_id === d.draft_id && resp?.draft) {
        ds.activeDraft = resp.draft;
        renderDraftDetail();
      }
      closeModal('draft-followup-modal');
      const stateHint =
        resp?.dispatch_state === 'QUEUED_FOR_NEXT_IDLE'
          ? '（当前工作区执行中，已排入队尾待空闲自动执行）'
          : resp?.dispatch_state === 'DISPATCHED'
            ? '（已立即触发执行）'
            : '';
      toast(`已发起第 ${resp?.followup_round || 1} 轮补充执行${stateHint}`);
      await Promise.all([loadDraftsView(), refreshData()]);
      notifyDraftsMutated(d.dispatched_workspace_id || null);
    } catch (err) {
      toast(`发起补充执行失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Terminal Draft Cleanup Modal ----------
  function buildCleanupRequestPayload() {
    return {
      statuses: ds.cleanupForm.statuses,
      older_than_days:
        ds.cleanupForm.olderThanDays != null && Number(ds.cleanupForm.olderThanDays) > 0
          ? Number(ds.cleanupForm.olderThanDays)
          : null,
      domain: ds.cleanupForm.domain !== 'ALL' ? ds.cleanupForm.domain : null,
      preserve_retained_fallback_attachments: Boolean(ds.cleanupForm.preserveRetained),
    };
  }

  async function refreshCleanupPreview() {
    ds.cleanupArmed = false;
    if (!ds.cleanupForm.statuses.length) {
      ds.cleanupPreview = {
        matched_count: 0,
        by_status: { completed: 0, merged: 0, archived: 0 },
        skipped_non_terminal_count: 0,
        skipped_protected_attachment_count: 0,
        local_attachments_count: 0,
        estimated_freed_bytes: 0,
        sample_entries: [],
      };
      renderCleanupModal();
      return;
    }
    ds.cleanupPreviewLoading = true;
    renderCleanupModal();
    try {
      ds.cleanupPreview = await api.previewDraftCleanup(buildCleanupRequestPayload());
    } catch (err) {
      toast(`清理试算失败: ${err.message}`, true);
    } finally {
      ds.cleanupPreviewLoading = false;
      renderCleanupModal();
    }
  }

  function scheduleCleanupPreview() {
    clearTimeout(ds.cleanupPreviewTimer);
    ds.cleanupPreviewTimer = setTimeout(() => refreshCleanupPreview(), 160);
  }

  async function openCleanupModal() {
    ds.cleanupTab = 'manual';
    ds.cleanupArmed = false;
    ds.cleanupSamplesExpanded = false;
    openModal('draft-cleanup-modal');
    try {
      const [settings, preview] = await Promise.all([
        api.getDraftCleanupSettings(),
        api.previewDraftCleanup(buildCleanupRequestPayload()),
      ]);
      ds.cleanupSettings = settings;
      ds.cleanupPreview = preview;
    } catch (err) {
      toast(`加载终态清理信息失败: ${err.message}`, true);
    }
    renderCleanupModal();
  }

  function renderCleanupModal() {
    document.querySelectorAll('#draft-cleanup-tabs [data-cleanup-tab]').forEach(btn => {
      const active = btn.dataset.cleanupTab === ds.cleanupTab;
      btn.classList.toggle('active', active);
      btn.classList.toggle('text-slate-600', !active);
    });

    const body = document.getElementById('draft-cleanup-body');
    const foot = document.getElementById('draft-cleanup-foot');
    if (!body || !foot) return;

    if (ds.cleanupTab === 'manual') {
      const f = ds.cleanupForm;
      const p = ds.cleanupPreview;
      const matched = Number(p?.matched_count || 0);
      const statusDefs = [
        ['COMPLETED', '已完成 (COMPLETED)', ds.counts?.completed || 0],
        ['MERGED', '已合并 (MERGED)', ds.counts?.merged || 0],
        ['ARCHIVED', '已归档 (ARCHIVED)', ds.counts?.archived || 0],
      ];
      const dayPresets = [
        [0, '全部终态'],
        [7, '早于 7 天'],
        [30, '早于 30 天（推荐）'],
        [90, '早于 90 天'],
      ];

      body.innerHTML = `
        <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50/70 space-y-3">
          <div>
            <div class="font-bold text-slate-800 mb-1.5">1. 选择终态清理范围</div>
            <div class="flex flex-wrap gap-2">
              ${statusDefs
                .map(([st, lbl, cnt]) => {
                  const chk = f.statuses.includes(st);
                  return `<label class="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg border ${chk ? 'border-rose-300 bg-rose-50 text-rose-800 font-semibold' : 'border-slate-200 bg-white text-slate-600'} cursor-pointer">
                    <input type="checkbox" data-cl-status="${st}" ${chk ? 'checked' : ''} class="rounded border-slate-300" />
                    <span>${esc(lbl)}</span>
                    <span class="badge-mono text-[10px] opacity-75">(${cnt})</span>
                  </label>`;
                })
                .join('')}
            </div>
          </div>

          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div>
              <div class="font-bold text-slate-800 mb-1.5">2. 终态保留时长</div>
              <div class="flex flex-wrap gap-1.5 mb-2">
                ${dayPresets
                  .map(
                    ([days, lbl]) => `<button type="button" data-cl-days-preset="${days}" class="px-2 py-1 rounded-lg border text-[11px] ${
                      Number(f.olderThanDays || 0) === days
                        ? 'border-indigo-500 bg-indigo-50 text-indigo-700 font-semibold'
                        : 'border-slate-200 bg-white text-slate-600 hover:bg-slate-100'
                    }">${esc(lbl)}</button>`
                  )
                  .join('')}
              </div>
              <div class="flex items-center gap-1.5">
                <span class="text-slate-500">自定义：早于</span>
                <input id="cl-days-input" type="number" min="0" max="3650" value="${Number(f.olderThanDays || 0)}" class="w-20 px-2 py-1 border border-slate-200 rounded-lg bg-white text-center badge-mono" />
                <span class="text-slate-500">天（0 = 不限）</span>
              </div>
            </div>
            <div>
              <div class="font-bold text-slate-800 mb-1.5">3. 领域过滤</div>
              <select id="cl-domain-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                <option value="ALL" ${f.domain === 'ALL' ? 'selected' : ''}>全部领域</option>
                <option value="WORK" ${f.domain === 'WORK' ? 'selected' : ''}>工作 (WORK)</option>
                <option value="LIFE" ${f.domain === 'LIFE' ? 'selected' : ''}>生活 (LIFE)</option>
                <option value="PERSONAL" ${f.domain === 'PERSONAL' ? 'selected' : ''}>个人 (PERSONAL)</option>
                <option value="OTHER" ${f.domain === 'OTHER' ? 'selected' : ''}>其他 (OTHER)</option>
              </select>
            </div>
          </div>

          <label class="flex items-start gap-2 p-2.5 rounded-lg border ${f.preserveRetained ? 'border-slate-200 bg-white' : 'border-amber-300 bg-amber-50'} cursor-pointer">
            <input id="cl-preserve-chk" type="checkbox" ${f.preserveRetained ? 'checked' : ''} class="mt-0.5 rounded border-slate-300" />
            <span>
              <b class="text-slate-800">保护含外部仓唯一附件 (RETAINED_FALLBACK) 的草案</b><br/>
              <span class="text-[11px] ${f.preserveRetained ? 'text-slate-500' : 'text-amber-800 font-semibold'}">${
                f.preserveRetained
                  ? '默认开启：跳过那些因目标为外部 Git 仓而仅保存在 Control 本地的附件草案。'
                  : '警告：关闭后将永久删除外部仓工作区在 Control 控制台留存的唯一附件副本！'
              }</span>
            </span>
          </label>
        </div>

        <div class="p-3.5 rounded-xl border ${matched > 0 ? 'border-rose-200 bg-rose-50/40' : 'border-slate-200 bg-white'} space-y-3">
          <div class="flex items-center justify-between">
            <span class="font-bold text-slate-800">Dry-Run 试算预览</span>
            ${ds.cleanupPreviewLoading ? '<span class="text-[11px] text-indigo-600 font-semibold">试算中...</span>' : ''}
          </div>
          <div class="grid grid-cols-3 gap-2.5">
            <div class="p-2.5 rounded-lg bg-white border border-slate-200">
              <div class="text-[11px] text-slate-500">预计清理草案</div>
              <div class="text-xl font-bold ${matched > 0 ? 'text-rose-600' : 'text-slate-700'} mt-0.5">${matched} 条</div>
              <div class="text-[10px] text-slate-500 mt-0.5">完成 ${p?.by_status?.completed || 0} · 合并 ${p?.by_status?.merged || 0} · 归档 ${p?.by_status?.archived || 0}</div>
            </div>
            <div class="p-2.5 rounded-lg bg-white border border-slate-200">
              <div class="text-[11px] text-slate-500">回收本地附件</div>
              <div class="text-xl font-bold text-slate-800 mt-0.5">${p?.local_attachments_count || 0} 份</div>
              <div class="text-[10px] text-slate-500 mt-0.5">${p?.skipped_protected_attachment_count ? `已保护跳过 ${p.skipped_protected_attachment_count} 条` : '仅清理未交接本地文件'}</div>
            </div>
            <div class="p-2.5 rounded-lg bg-white border border-slate-200">
              <div class="text-[11px] text-slate-500">预计释放磁盘</div>
              <div class="text-xl font-bold text-emerald-700 mt-0.5">${esc(fmtBytes(p?.estimated_freed_bytes || 0))}</div>
              <div class="text-[10px] text-slate-500 mt-0.5">不影响工作区 Git 仓库</div>
            </div>
          </div>

          <div class="p-2.5 rounded-lg bg-emerald-50 border border-emerald-200 text-emerald-900 text-[11px]">
            安全保证：<b>待整理 / 已整理 / 推进中 / 备忘</b> 草案均受保护不会被清理；已交接至工作区 Git 仓库的 <code class="badge-mono">drafts/&lt;id&gt;/</code> 文件绝对不受影响。
          </div>

          ${
            (p?.sample_entries || []).length
              ? `<div class="space-y-1.5">
                  <button id="cl-toggle-samples-btn" type="button" class="text-indigo-700 hover:underline font-semibold text-[11px]">
                    ${ds.cleanupSamplesExpanded ? '▾ 收起' : '▸ 展开'}命中样本清单（前 ${p.sample_entries.length} 条${matched > p.sample_entries.length ? ` / 共 ${matched} 条` : ''}）
                  </button>
                  ${
                    ds.cleanupSamplesExpanded
                      ? `<div class="max-h-48 overflow-y-auto rounded-lg border border-slate-200 bg-white divide-y divide-slate-100">
                          ${p.sample_entries
                            .map(
                              s => `<div class="px-2.5 py-1.5 flex items-center justify-between gap-2 text-[11px]">
                                <div class="min-w-0 flex items-center gap-1.5">
                                  <code class="badge-mono text-slate-500">${esc(s.draft_id)}</code>
                                  <span class="px-1.5 py-0 rounded border text-[10px] ${(STATUS_META[s.status] || STATUS_META.ARCHIVED).cls}">${esc((STATUS_META[s.status] || {}).label || s.status)}</span>
                                  <span class="truncate text-slate-800">${esc(s.title || '（无标题）')}</span>
                                </div>
                                <span class="text-slate-400 shrink-0 badge-mono">${esc(fmtShortTime(s.terminal_at))}${s.local_attachments_count ? ` · ${fmtBytes(s.local_attachments_bytes)}` : ''}</span>
                              </div>`
                            )
                            .join('')}
                        </div>`
                      : ''
                  }
                </div>`
              : ''
          }
        </div>
      `;

      foot.innerHTML = `
        <span class="text-[11px] text-slate-500">${ds.cleanupArmed ? '⚠️ 永久删除不可恢复，请再次点击右侧红色按钮确认执行' : '条件变更自动实时试算，不产生写操作'}</span>
        <div class="flex gap-2">
          <button type="button" data-close-modal="draft-cleanup-modal" class="px-3.5 py-1.5 rounded-lg border border-slate-200 bg-white">关闭</button>
          <button id="cl-exec-btn" type="button" ${matched === 0 || ds.cleanupPreviewLoading ? 'disabled' : ''} class="px-4 py-1.5 rounded-lg ${
            ds.cleanupArmed ? 'bg-rose-700 hover:bg-rose-800 ring-2 ring-rose-300' : 'bg-rose-600 hover:bg-rose-700'
          } text-white font-semibold disabled:opacity-40">
            ${ds.cleanupArmed ? `再次确认：永久清理 ${matched} 条终态草案` : `确认永久清理 ${matched} 条终态草案`}
          </button>
        </div>
      `;
    } else {
      const cfg = ds.cleanupSettings || {
        enabled: false,
        statuses: ['COMPLETED', 'MERGED', 'ARCHIVED'],
        retention_days: 30,
        preserve_retained_fallback_attachments: true,
        last_run_at: null,
        last_deleted_count: 0,
        last_freed_bytes: 0,
      };
      const statusDefs = [
        ['COMPLETED', '已完成 (COMPLETED)'],
        ['MERGED', '已合并 (MERGED)'],
        ['ARCHIVED', '已归档 (ARCHIVED)'],
      ];

      body.innerHTML = `
        <div class="p-3.5 rounded-xl border border-slate-200 space-y-3">
          <label class="flex items-center justify-between p-2.5 rounded-lg bg-slate-50 border border-slate-200 cursor-pointer">
            <div>
              <div class="font-bold text-slate-900">启用定时自动清理终态草案</div>
              <div class="text-[11px] text-slate-500">Control 后台受管任务每 6 小时检查一次并自动回收超期终态草案</div>
            </div>
            <input id="clp-enabled-chk" type="checkbox" ${cfg.enabled ? 'checked' : ''} class="w-4 h-4 rounded border-slate-300" />
          </label>

          <div>
            <div class="font-bold text-slate-800 mb-1.5">自动清理纳入的终态范围</div>
            <div class="flex flex-wrap gap-2">
              ${statusDefs
                .map(([st, lbl]) => {
                  const chk = (cfg.statuses || []).includes(st);
                  return `<label class="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white cursor-pointer">
                    <input type="checkbox" data-clp-status="${st}" ${chk ? 'checked' : ''} class="rounded border-slate-300" />
                    <span>${esc(lbl)}</span>
                  </label>`;
                })
                .join('')}
            </div>
          </div>

          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <div>
              <label class="block font-bold text-slate-800 mb-1">终态保留天数</label>
              <input id="clp-days-inp" type="number" min="1" max="3650" value="${Number(cfg.retention_days ?? 30)}" class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white badge-mono" />
              <div class="text-[10.5px] text-slate-500 mt-1">仅清理终态时间早于该天数的历史草案（推荐 30 天）</div>
            </div>
            <div class="p-2.5 rounded-lg bg-slate-50 border border-slate-200 space-y-1">
              <div class="font-bold text-slate-700">上次自动清理记录</div>
              <div class="text-[11px] text-slate-600">运行时间：${cfg.last_run_at ? esc(fmtShortTime(cfg.last_run_at)) : '尚未运行'}</div>
              <div class="text-[11px] text-slate-600">清理数量：<b>${cfg.last_deleted_count || 0}</b> 条 · 释放空间：<b>${esc(fmtBytes(cfg.last_freed_bytes || 0))}</b></div>
            </div>
          </div>

          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-white cursor-pointer">
            <input id="clp-preserve-chk" type="checkbox" ${cfg.preserve_retained_fallback_attachments !== false ? 'checked' : ''} class="mt-0.5 rounded border-slate-300" />
            <span>
              <b class="text-slate-800">保留含外部仓唯一附件 (RETAINED_FALLBACK) 的草案</b><br/>
              <span class="text-[11px] text-slate-500">默认开启，避免定时任务误删外部 Git 工作区未落库的本地附件副本。</span>
            </span>
          </label>
        </div>
      `;

      foot.innerHTML = `
        <button id="clp-preview-now-btn" type="button" class="px-3 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-semibold">立即按当前策略试算 →</button>
        <div class="flex gap-2">
          <button type="button" data-close-modal="draft-cleanup-modal" class="px-3.5 py-1.5 rounded-lg border border-slate-200 bg-white">取消</button>
          <button id="clp-save-btn" type="button" class="px-4 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">保存自动策略</button>
        </div>
      `;
    }
  }

  function collectCleanupPolicyForm() {
    const statuses = Array.from(document.querySelectorAll('[data-clp-status]:checked')).map(
      el => el.dataset.clpStatus
    );
    const daysRaw = Number(document.getElementById('clp-days-inp')?.value ?? 30);
    return {
      enabled: Boolean(document.getElementById('clp-enabled-chk')?.checked),
      statuses,
      retention_days: Math.max(0, Math.min(3650, Number.isFinite(daysRaw) ? Math.round(daysRaw) : 30)),
      preserve_retained_fallback_attachments: Boolean(document.getElementById('clp-preserve-chk')?.checked),
    };
  }

  // ---------- Merge Modal ----------
  function openMergeModal() {
    const ids = Array.from(ds.selectedIds);
    const items = ids
      .map(id => ds.entries.find(x => x.draft_id === id))
      .filter(x => x && x.status !== 'DISPATCHED' && x.status !== 'MERGED' && x.status !== 'COMPLETED');
    if (items.length < 2) {
      toast('请至少勾选 2 条待处理或备忘状态的草案进行合并', true);
      return;
    }
    ds.mergeTargetIds = items.map(x => x.draft_id);
    const body = document.getElementById('draft-merge-body');
    if (!body) return;
    const totalAtts = items.reduce((acc, x) => acc + (x.attachments?.length || 0), 0);
    const baseMergeTitle = String(items[0]?.title || '')
      .replace(/(?:\s*等\s*\d+\s*项合并)+$/g, '')
      .trim();
    const defaultMergeTitle = baseMergeTitle
      ? `${baseMergeTitle} 等 ${items.length} 项合并`
      : `合并 ${items.length} 条草案`;
    body.innerHTML = `
      <div class="flex flex-wrap gap-1.5">
        ${items.map(x => `<span class="px-2 py-0.5 rounded-full bg-indigo-50 text-indigo-700 border border-indigo-200 badge-mono">${esc(x.draft_id)}: ${esc(x.title || '未命名')}</span>`).join('')}
      </div>
      <div>
        <label class="block font-semibold text-slate-700 mb-1">合并后标题（留空则自动整理生成）</label>
        <input id="draft-merge-title" value="${esc(defaultMergeTitle)}" class="w-full px-3 py-1.5 border border-slate-200 rounded-lg bg-white" />
      </div>
      <div class="text-slate-600">将保留所有源草案原文分段与共 <b>${totalAtts}</b> 份去重附件，并在合并后自动运行一次整理引擎。</div>
    `;
    openModal('draft-merge-modal');
  }

  async function confirmMerge() {
    const ids =
      Array.isArray(ds.mergeTargetIds) && ds.mergeTargetIds.length >= 2
        ? ds.mergeTargetIds
        : Array.from(ds.selectedIds);
    if (ids.length < 2) return;
    const btn = document.getElementById('draft-merge-confirm-btn');
    if (btn) btn.disabled = true;
    try {
      const title = document.getElementById('draft-merge-title')?.value.trim() || undefined;
      const merged = await api.mergeDrafts({
        draft_ids: ids,
        title,
        auto_triage: true,
      });
      ds.selectedIds.clear();
      ds.mergeTargetIds = [];
      closeModal('draft-merge-modal');
      toast(`已合并生成 ${merged.draft_id}`);
      await loadDraftsView();
    } catch (err) {
      toast(`合并失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Formal Dispatch Modal ----------
  async function openDispatchModal(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.dispatchDraft = d;
      ds.dispatchTasksCache = {};
      const wsList = allWorkspaces();
      const prefs = readDispatchPrefs();
      const originWsId = d.origin?.origin_workspace_id || '';
      const nonOriginWorkspaces = originWsId
        ? wsList.filter(w => w.workspace_id !== originWsId)
        : wsList;
      const initialWsId =
        d.matched_workspace_id &&
        d.matched_workspace_id !== originWsId &&
        wsList.some(w => w.workspace_id === d.matched_workspace_id)
          ? d.matched_workspace_id
          : nonOriginWorkspaces[0]?.workspace_id || wsList[0]?.workspace_id || '';
      const preferredMode =
        prefs.mode && ['WORK_TASK', 'ACP_TURN', 'NEW_WORKSPACE_PREFILL'].includes(prefs.mode)
          ? prefs.mode
          : 'WORK_TASK';
      const initialMode = wsList.length ? preferredMode : 'NEW_WORKSPACE_PREFILL';
      await renderDispatchModal(initialWsId, initialMode, true);
      openModal('draft-dispatch-modal');
    } catch (err) {
      toast(`准备分派失败: ${err.message}`, true);
    }
  }

  async function renderDispatchModal(selectedWsId, selectedMode, handoverChecked) {
    const reqSeq = ++ds.dispatchRenderSeq;
    const d = ds.dispatchDraft;
    if (!d) return;
    const wsList = allWorkspaces();
    const prefs = readDispatchPrefs();
    const ws = wsList.find(w => w.workspace_id === selectedWsId) || wsList[0] || null;
    const effectiveMode = !wsList.length ? 'NEW_WORKSPACE_PREFILL' : selectedMode;
    let tasks = [];
    if (ws && effectiveMode === 'WORK_TASK') {
      if (Array.isArray(ds.dispatchTasksCache[ws.workspace_id])) {
        tasks = ds.dispatchTasksCache[ws.workspace_id];
      } else {
        try {
          const det = await api.getWorkspaceDetail(ws.workspace_id, { compact: true });
          if (reqSeq !== ds.dispatchRenderSeq || ds.dispatchDraft?.draft_id !== d.draft_id) return;
          tasks = det.tasks || [];
          ds.dispatchTasksCache[ws.workspace_id] = tasks;
        } catch (_) {}
      }
    }
    if (reqSeq !== ds.dispatchRenderSeq || ds.dispatchDraft?.draft_id !== d.draft_id) return;
    ds.dispatchTasks = tasks;

    const isPrefill = effectiveMode === 'NEW_WORKSPACE_PREFILL';
    const isMigrating = !isPrefill && ws?.status === 'MIGRATING';
    const isExt = ws?.git_source?.source === 'EXTERNAL';
    const triggerChecked = prefs.triggerImmediately !== false;
    const relRoot = `drafts/${d.draft_id}/`;

    let syncHint = '';
    if (!ws) {
      syncHint = `<div class="p-2.5 rounded-lg bg-indigo-50 border border-indigo-200 text-indigo-800">当前集群暂无可用工作区，可直接使用草案内容预填新建 Workspace。</div>`;
    } else if (isMigrating) {
      syncHint = `<div class="p-2.5 rounded-lg bg-rose-50 border border-rose-200 text-rose-800 font-semibold">目标工作区处于 MIGRATING 迁移窗口，禁止分派。</div>`;
    } else if (isExt) {
      syncHint = `<div class="p-2.5 rounded-lg bg-amber-50 border border-amber-200 text-amber-800">外部 Git 工作区：不改动外部仓历史，附件将以 RETAINED_FALLBACK 保留在 Control 控制台。</div>`;
    } else if (ws?.status === 'ACTIVE' || ws?.status === 'AWAITING_INPUT') {
      syncHint = `<div class="p-2.5 rounded-lg bg-amber-50 border border-amber-200 text-amber-800">工作区任务执行中：将原子提交至 Control BuiltinGit 并标记 PENDING_SYNC，避免打断运行。</div>`;
    } else {
      syncHint = `<div class="p-2.5 rounded-lg bg-emerald-50 border border-emerald-200 text-emerald-800">将原子提交 DRAFT.md 与附件至 BuiltinGit，并在节点空闲时立即 sync-files 同步且清理 Control 临时区。</div>`;
    }

    const fileList = isExt
      ? (d.attachments || []).map(a => a.original_filename)
      : ['DRAFT.md', ...(d.attachments || []).map(a => a.original_filename)];
    const body = document.getElementById('draft-dispatch-body');
    if (!body) return;
    const originWsId = d.origin?.origin_workspace_id || '';
    const isDispatchBackToOrigin = Boolean(originWsId && ws?.workspace_id === originWsId);
    const originBackWarnHtml = isDispatchBackToOrigin
      ? `<div class="px-3 py-2 rounded-lg border border-amber-300 bg-amber-50 text-amber-900 text-[11px]">⚠ 当前选中目标为该交接草案的<b>来源工作区</b>，请确认是否确实需要回派原工作区（跨区交接通常应分派给其他目标工作区）。</div>`
      : '';
    body.innerHTML = `
      ${originBackWarnHtml}
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div class="${isPrefill ? 'opacity-55' : ''}">
          <label class="block font-semibold text-slate-700 mb-1">目标 Workspace</label>
          <select id="disp-ws-sel" ${isPrefill || !wsList.length ? 'disabled' : ''} class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white disabled:bg-slate-100">
            ${wsList.length ? wsList.map(w => `<option value="${esc(w.workspace_id)}" ${w.workspace_id === ws?.workspace_id ? 'selected' : ''}>${esc(w.name)} [${esc(w.status)}]${originWsId && w.workspace_id === originWsId ? '（来源工作区·不建议回派）' : ''}</option>`).join('') : '<option value="">（集群暂无工作区）</option>'}
          </select>
        </div>
        <div>
          <label class="block font-semibold text-slate-700 mb-1">落地推进方式</label>
          <select id="disp-mode-sel" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            ${wsList.length ? `<option value="WORK_TASK" ${effectiveMode === 'WORK_TASK' ? 'selected' : ''}>创建 WorkTask + TaskItem（执行后转待验收，人工验收结单）</option><option value="ACP_TURN" ${effectiveMode === 'ACP_TURN' ? 'selected' : ''}>直接投递至 ACP 独立会话 (draft-*)</option>` : ''}
            <option value="NEW_WORKSPACE_PREFILL" ${effectiveMode === 'NEW_WORKSPACE_PREFILL' ? 'selected' : ''}>据此预填新建 Workspace</option>
          </select>
        </div>
      </div>
      <div class="${effectiveMode === 'WORK_TASK' ? '' : 'hidden'} grid grid-cols-1 sm:grid-cols-2 gap-3">
        <div>
          <label class="block font-semibold text-slate-700 mb-1">WorkTask / TaskItem 名称</label>
          <input id="disp-task-name" value="${esc(d.title || '')}" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
        </div>
        <div>
          <label class="block font-semibold text-slate-700 mb-1">归入目标任务</label>
          <select id="disp-existing-task" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">新建 WorkTask（含 READY TaskItem）</option>
            ${tasks.map(t => `<option value="${esc(t.task_id)}">追加至 ${esc(t.task_id)}: ${esc(t.name)}</option>`).join('')}
          </select>
        </div>
      </div>
      ${
        effectiveMode === 'WORK_TASK'
          ? `<label class="flex items-center gap-2 text-slate-700 cursor-pointer"><input id="disp-trigger-now" type="checkbox" ${triggerChecked ? 'checked' : ''} class="rounded border-slate-300" /> 分派后立即触发调度执行（空闲立即开始，运行中则排队待当前轮次结束后自动开始）</label>`
          : ''
      }
      ${
        effectiveMode === 'ACP_TURN'
          ? `<div class="px-3 py-2 rounded-lg bg-slate-50 border border-slate-200 text-[11px] text-slate-700">目标会话通道：<b class="text-slate-900">主会话 (main)</b> · 串行执行，不派生独立草案子会话</div>`
          : ''
      }
      ${
        !isPrefill
          ? `<label class="flex items-center gap-2 text-slate-700 cursor-pointer"><input id="disp-jump-console" type="checkbox" ${prefs.jumpConsole ? 'checked' : ''} class="rounded border-slate-300" /> 分派成功后自动进入目标工作区交互控制台</label>`
          : ''
      }
      ${
        isPrefill
          ? `<div class="p-3 rounded-xl bg-indigo-50 border border-indigo-200 text-indigo-800">将打开「新建工作区」弹窗并预填标题、目标与路由关键词；<b>创建成功后将自动交接 DRAFT.md 与全部附件至新工作区，并将本草案置为推进中，后续随工作区完成自动结单。</b></div>`
          : `<div class="p-3 rounded-xl bg-slate-50 border border-slate-200 space-y-2">
               <label class="flex items-center gap-2 font-bold text-slate-800 cursor-pointer">
                 <input id="disp-handover-chk" type="checkbox" ${handoverChecked ? 'checked' : ''} class="rounded border-slate-300" />
                 ${isExt ? '将附件标记为 RETAINED_FALLBACK 并写入任务提示词' : '正式分派同步交接 DRAFT.md 与全部附件至目标工作目录'}
               </label>
               ${
                 handoverChecked
                   ? `<div class="flex flex-wrap gap-1.5">${fileList.map(fn => `<code class="badge-mono px-2 py-0.5 rounded bg-white border border-indigo-200 text-indigo-700">${esc(isExt ? fn : relRoot + fn)}</code>`).join('')}</div>`
                   : `<div class="text-amber-700">已关闭附件交接，仅写入任务提示词。</div>`
               }
               ${syncHint}
             </div>`
      }
    `;

    const confirmBtn = document.getElementById('draft-dispatch-confirm-btn');
    if (confirmBtn) confirmBtn.disabled = !isPrefill && (!ws || Boolean(isMigrating));

    document.getElementById('disp-ws-sel')?.addEventListener('change', e => {
      renderDispatchModal(
        e.target.value,
        document.getElementById('disp-mode-sel')?.value || 'WORK_TASK',
        Boolean(document.getElementById('disp-handover-chk')?.checked ?? handoverChecked)
      );
    });
    document.getElementById('disp-mode-sel')?.addEventListener('change', e => {
      renderDispatchModal(
        document.getElementById('disp-ws-sel')?.value || selectedWsId,
        e.target.value,
        Boolean(document.getElementById('disp-handover-chk')?.checked ?? handoverChecked)
      );
    });
    document.getElementById('disp-handover-chk')?.addEventListener('change', e => {
      renderDispatchModal(
        document.getElementById('disp-ws-sel')?.value || selectedWsId,
        document.getElementById('disp-mode-sel')?.value || 'WORK_TASK',
        Boolean(e.target.checked)
      );
    });
  }

  async function confirmDispatch() {
    const d = ds.dispatchDraft;
    if (!d) return;
    const wsId = document.getElementById('disp-ws-sel')?.value || '';
    const mode = document.getElementById('disp-mode-sel')?.value || 'WORK_TASK';
    const triggerEl = document.getElementById('disp-trigger-now');
    const jumpEl = document.getElementById('disp-jump-console');
    const triggerNow = triggerEl ? Boolean(triggerEl.checked) : true;
    const jumpConsole = jumpEl ? Boolean(jumpEl.checked) : false;
    const prefPatch = { mode };
    if (triggerEl) prefPatch.triggerImmediately = triggerNow;
    if (jumpEl) prefPatch.jumpConsole = jumpConsole;
    writeDispatchPrefs(prefPatch);

    if (mode === 'NEW_WORKSPACE_PREFILL') {
      closeModal('draft-dispatch-modal');
      closeModal('draft-detail-drawer');
      if (typeof openCreateWorkspacePrefill === 'function') {
        openCreateWorkspacePrefill(d);
      }
      return;
    }

    const btn = document.getElementById('draft-dispatch-confirm-btn');
    if (btn?.disabled) return;
    const prevBtnLabel = btn ? btn.textContent : '';
    if (btn) {
      btn.disabled = true;
      btn.textContent = '分派中...';
    }
    try {
      const resp = await api.dispatchDraft(d.draft_id, {
        workspace_id: wsId,
        mode,
        existing_task_id: document.getElementById('disp-existing-task')?.value || null,
        task_name: document.getElementById('disp-task-name')?.value?.trim() || null,
        session_target: 'main',
        trigger_immediately: triggerNow,
        handover_attachments: Boolean(document.getElementById('disp-handover-chk')?.checked),
      });
      closeModal('draft-dispatch-modal');
      closeModal('draft-detail-drawer');
      ds.selectedIds.delete(d.draft_id);
      if (resp.dispatch_warning) {
        toast(
          `已分派进入推进中（${resp.node_sync_state}），但即时执行提示：${resp.dispatch_warning}`,
          true
        );
      } else {
        toast(`分派成功（${resp.node_sync_state}）${resp.handover_dir ? ` · 已交接至 ${resp.handover_dir}` : ''}`);
      }
      if (jumpConsole && wsId && typeof openLiveConsole === 'function') {
        const sk = resp.draft?.dispatched_session_key || undefined;
        await openLiveConsole(wsId, sk ? { channel: 'acp', sessionKey: sk } : {});
        loadDraftsView().catch(() => {});
        if (typeof refreshData === 'function') refreshData().catch(() => {});
      } else {
        await Promise.all([loadDraftsView(), refreshData()]);
      }
    } catch (err) {
      const fresh = await api.getDraft(d.draft_id).catch(() => null);
      await Promise.all([loadDraftsView(), refreshData()]).catch(() => {});
      if (fresh && fresh.status === 'DISPATCHED') {
        closeModal('draft-dispatch-modal');
        closeModal('draft-detail-drawer');
        ds.selectedIds.delete(d.draft_id);
        toast(`请求响应异常（${err.message}），但服务端已完成分派并进入推进中`, true);
      } else {
        toast(`正式分派失败: ${err.message}`, true);
      }
    } finally {
      if (btn) {
        btn.disabled = false;
        btn.textContent = prevBtnLabel;
      }
    }
  }

  // ---------- Reroute Dispatched Draft Modal ----------
  function syncRerouteConfirmState() {
    const btn = document.getElementById('draft-reroute-confirm-btn');
    if (!btn) return;
    if (ds.rerouteSubmitting) {
      btn.disabled = true;
      return;
    }
    const wsSel = document.getElementById('rr-ws-sel');
    const targetWsId = wsSel?.value || '';
    const targetWs = allWorkspaces().find(w => w.workspace_id === targetWsId);
    const interruptChk = document.getElementById('rr-interrupt-chk');
    const needsInterruptAck = Boolean(interruptChk && !interruptChk.checked);
    const invalidTarget = !targetWsId || targetWs?.status === 'MIGRATING';
    btn.disabled = invalidTarget || needsInterruptAck;
    const sameWarn = document.getElementById('rr-same-ws-warn');
    if (sameWarn) {
      const isSame = Boolean(targetWsId && targetWsId === (ds.rerouteDraft?.dispatched_workspace_id || ''));
      sameWarn.classList.toggle('hidden', !isSame);
    }
  }

  async function openRerouteModal(draftId) {
    try {
      const d = await api.getDraft(draftId);
      ds.rerouteDraft = d;
      const wsList = allWorkspaces();
      const oldWsId = d.dispatched_workspace_id || '';
      const isRunning = d.execution && (d.execution.summary_state === 'RUNNING' || d.execution.summary_state === 'AWAITING_INPUT');
      const eligible = wsList.filter(w => w.status !== 'MIGRATING');
      const suggestedTarget =
        (d.match_candidates || []).find(
          c => c.workspace_id !== oldWsId && eligible.some(w => w.workspace_id === c.workspace_id)
        )?.workspace_id ||
        eligible.find(w => w.workspace_id !== oldWsId)?.workspace_id ||
        eligible[0]?.workspace_id ||
        '';
      const body = document.getElementById('draft-reroute-body');
      if (!body) return;
      body.innerHTML = `
        <div class="p-3 rounded-xl bg-slate-50 border border-slate-200 space-y-1">
          <div class="font-bold text-slate-900">${esc(d.title || d.draft_id)}</div>
          <div class="text-[11px] text-slate-500">当前工作区：<code class="badge-mono text-slate-700">${esc(oldWsId || '--')}</code> · 执行态：<span class="font-semibold">${esc(d.execution?.summary_state || 'DISPATCHED')}</span></div>
        </div>
        <div id="rr-interrupt-slot">
          ${
            isRunning
              ? `<div class="p-3 rounded-xl bg-rose-50 border border-rose-200 text-rose-800 space-y-1.5">
                  <div class="font-bold">⚠ 旧工作区任务正在运行 / 待人工审批</div>
                  <label class="flex items-center gap-2 cursor-pointer">
                    <input id="rr-interrupt-chk" type="checkbox" class="rounded border-rose-300" />
                    <span>确认先暂停并跳过旧工作区正在执行的任务，再改派至新工作区</span>
                  </label>
                </div>`
              : ''
          }
        </div>
        <div class="space-y-1">
          <label class="block font-semibold text-slate-700">目标新工作区</label>
          <select id="rr-ws-sel" class="w-full px-3 py-2 rounded-lg border border-slate-300 bg-white">
            ${
              wsList.length
                ? wsList
                    .map(w => {
                      const mig = w.status === 'MIGRATING';
                      return `<option value="${esc(w.workspace_id)}" ${w.workspace_id === suggestedTarget ? 'selected' : ''} ${mig ? 'disabled' : ''}>${esc(w.name)} (${esc(w.workspace_id)}${w.workspace_id === oldWsId ? ' · 当前' : ''}${mig ? ' · 迁移中不可选' : ''})</option>`;
                    })
                    .join('')
                : '<option value="">（集群暂无可用工作区）</option>'
            }
          </select>
          <div id="rr-same-ws-warn" class="hidden text-[11px] text-amber-700">提示：所选目标与当前所在工作区相同，将在同一工作区重新发起分派。</div>
        </div>
        <div class="space-y-1">
          <label class="block font-semibold text-slate-700">新工作区分派模式</label>
          <select id="rr-mode-sel" class="w-full px-3 py-2 rounded-lg border border-slate-300 bg-white">
            <option value="WORK_TASK" ${d.dispatched_mode !== 'ACP_TURN' ? 'selected' : ''}>创建 L2 WorkTask + L3 TaskItem 并交接 DRAFT.md</option>
            <option value="ACP_TURN" ${d.dispatched_mode === 'ACP_TURN' ? 'selected' : ''}>直接发送到目标工作区 ACP 对话</option>
          </select>
        </div>
        <div class="space-y-1">
          <label class="block font-semibold text-slate-700">改派原因（可选，将记入审计历史）</label>
          <input id="rr-reason-inp" type="text" placeholder="例如：新建了更专职的工作区 / 原工作区职责不匹配" class="w-full px-3 py-1.5 rounded-lg border border-slate-300 bg-white" />
        </div>
        <label class="flex items-center gap-2 text-slate-700 cursor-pointer">
          <input id="rr-mark-old-chk" type="checkbox" checked class="rounded border-slate-300" />
          <span>在旧工作区 <code class="badge-mono">drafts/${esc(d.draft_id)}/DRAFT.md</code> 顶部追加已改派标记（防止旧 Agent 误读）</span>
        </label>
      `;
      document.getElementById('rr-ws-sel')?.addEventListener('change', syncRerouteConfirmState);
      document.getElementById('rr-interrupt-chk')?.addEventListener('change', syncRerouteConfirmState);
      syncRerouteConfirmState();
      openModal('draft-reroute-modal');
    } catch (err) {
      toast(`加载改派信息失败: ${err.message}`, true);
    }
  }

  async function confirmRerouteDraft() {
    if (ds.rerouteSubmitting || !ds.rerouteDraft) return;
    const d = ds.rerouteDraft;
    const targetWsId = document.getElementById('rr-ws-sel')?.value || '';
    if (!targetWsId) {
      toast('请选择目标工作区', true);
      return;
    }
    const interruptEl = document.getElementById('rr-interrupt-chk');
    if (interruptEl && !interruptEl.checked) {
      toast('请先勾选确认暂停并跳过旧工作区运行中任务', true);
      return;
    }
    const mode = document.getElementById('rr-mode-sel')?.value || 'WORK_TASK';
    const reason = document.getElementById('rr-reason-inp')?.value?.trim() || null;
    const interruptRunning = Boolean(interruptEl?.checked);
    const markOldHandover = Boolean(document.getElementById('rr-mark-old-chk')?.checked);

    ds.rerouteSubmitting = true;
    syncRerouteConfirmState();
    try {
      const resp = await api.rerouteDraft(d.draft_id, {
        target_workspace_id: targetWsId,
        mode,
        trigger_immediately: true,
        handover_attachments: true,
        interrupt_running: interruptRunning,
        mark_old_handover: markOldHandover,
        reason,
      });
      closeModal('draft-reroute-modal');
      closeModal('draft-detail-drawer');
      if (resp.dispatch_warning) {
        toast(`已改派至工作区 ${targetWsId}，但即时执行提示：${resp.dispatch_warning}`, true);
      } else {
        toast(`已成功改派至工作区 ${targetWsId}`);
      }
      await Promise.all([loadDraftsView(), refreshData()]);
      if (ds.activeDraft?.draft_id === d.draft_id) {
        ds.activeDraft = resp.draft;
      }
    } catch (err) {
      const msg = String(err?.message || '');
      if (/interrupt_running/i.test(msg)) {
        const slot = document.getElementById('rr-interrupt-slot');
        if (slot && !document.getElementById('rr-interrupt-chk')) {
          slot.innerHTML = `
            <div class="p-3 rounded-xl bg-rose-50 border border-rose-200 text-rose-800 space-y-1.5">
              <div class="font-bold">⚠ 旧工作区任务正在运行 / 待人工审批</div>
              <label class="flex items-center gap-2 cursor-pointer">
                <input id="rr-interrupt-chk" type="checkbox" class="rounded border-rose-300" />
                <span>确认先暂停并跳过旧工作区正在执行的任务，再改派至新工作区</span>
              </label>
            </div>
          `;
          document.getElementById('rr-interrupt-chk')?.addEventListener('change', syncRerouteConfirmState);
        }
        toast('旧工作区任务正在运行，请先勾选中断确认后再点击改派', true);
      } else {
        toast(`改派失败: ${msg}`, true);
        await Promise.all([loadDraftsView(), refreshData()]).catch(() => {});
      }
    } finally {
      ds.rerouteSubmitting = false;
      syncRerouteConfirmState();
    }
  }

  // ---------- Triage Settings Drawer ----------
  async function openTriageSettings() {
    try {
      const cfg = await api.getDraftTriageSettings();
      ds.triageSettings = cfg;
      const endpoints = (state.resources || []).filter(r => r.spec?.kind === 'ENDPOINT');
      const profiles = (state.clusterProfiles || [])
        .map(v => v?.profile)
        .filter(p => p?.id && p.available);
      const nodes = state.nodes || [];
      const body = document.getElementById('draft-triage-settings-body');
      if (!body) return;

      body.innerHTML = `
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">整理引擎 Provider 选择</div>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="RULES_ONLY" ${cfg.mode === 'RULES_ONLY' ? 'checked' : ''} class="mt-0.5" />
            <span><b>仅内置规则引擎 (RULES_ONLY)</b><br/><span class="text-slate-500">毫秒级零依赖，基于快捷语法与路由关键词打分匹配</span></span>
          </label>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="LLM_API" ${cfg.mode === 'LLM_API' ? 'checked' : ''} class="mt-0.5" />
            <span><b>轻量 LLM API (LLM_API)</b><br/><span class="text-slate-500">复用「资产与凭据」中已托管的 ENDPOINT 与 API_TOKEN 凭据，异常自动降级 L1 规则</span></span>
          </label>
          <label class="flex items-start gap-2 p-2.5 rounded-lg border border-slate-200 bg-slate-50 cursor-pointer">
            <input type="radio" name="ts-mode" value="ACP_AGENT" ${cfg.mode === 'ACP_AGENT' ? 'checked' : ''} class="mt-0.5" />
            <span><b>集群 ACP Agent (ACP_AGENT)</b><br/><span class="text-slate-500">在健康节点以只读无工具沙箱运行整理推理，无需额外 API Key</span></span>
          </label>
        </div>
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">LLM_API 参数</div>
          <select id="ts-endpoint" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">请选择 ENDPOINT 共享资源...</option>
            ${endpoints.map(r => `<option value="${esc(r.resource_id)}" ${cfg.llm_endpoint_resource_id === r.resource_id ? 'selected' : ''}>${esc(r.name)} (${esc(r.spec?.endpoint_url || '')})</option>`).join('')}
          </select>
          <div class="grid grid-cols-2 gap-2">
            <input id="ts-model" value="${esc(cfg.llm_model_override || '')}" placeholder="模型覆盖（可选）" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
            <input id="ts-timeout" type="number" min="5" max="180" value="${cfg.llm_timeout_secs || 25}" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          </div>
          <label class="flex items-start gap-2 cursor-pointer pt-0.5">
            <input id="ts-enable-vision" type="checkbox" ${cfg.enable_vision_for_images ? 'checked' : ''} class="mt-0.5 rounded border-slate-300" />
            <span class="text-[11px] text-slate-600"><b>启用图片附件视觉整理（多模态）</b>：仅在 LLM_API 模式下将最多 2 张 PNG/JPEG/GIF/WEBP 小图（单张 ≤ 2 MiB，总计 ≤ 3 MiB）随请求发送；不支持视觉的模型会自动降级为纯文本。</span>
          </label>
          <p class="text-[11px] text-slate-500">推理模型建议在对应 ENDPOINT 的附加元信息中按需配置 <code>max_tokens=4096</code>（或 <code>8192</code>）与 <code>reasoning_effort=low</code>（支持 <code>none</code> / <code>off</code>）。</p>
        </div>
        <div class="p-3 rounded-xl border border-slate-200 space-y-2">
          <div class="font-bold text-slate-800">ACP_AGENT 只读沙箱参数</div>
          <div class="grid grid-cols-2 gap-2">
            <select id="ts-profile" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
              <option value="">自动选择可用 Profile</option>
              ${profiles.map(p => `<option value="${esc(p.id)}" ${cfg.acp_agent_profile === p.id ? 'selected' : ''}>${esc(p.name || p.id)}</option>`).join('')}
            </select>
            <select id="ts-node" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
              <option value="">自动选择健康节点</option>
              ${nodes.map(n => `<option value="${esc(n.node_id)}" ${cfg.acp_preferred_node_id === n.node_id ? 'selected' : ''}>${esc(n.name || n.node_id)}</option>`).join('')}
            </select>
          </div>
          <div class="p-2 rounded-lg bg-cyan-50 border border-cyan-200 text-cyan-900 text-[11px]">沙箱隔离保证：ACP 整理接口硬性拒绝一切 fs/*、terminal/* 与权限审批请求，阻断 Prompt 注入。使用 WorkOrch 时，若在上方选择了 <code>ENDPOINT</code> 共享资源，凭据将自动通过内存安全注入沙箱。</div>
        </div>
        <div class="p-3 rounded-xl border border-indigo-200 bg-indigo-50/40 space-y-2">
          <div class="font-bold text-slate-800">执行后自动遗漏核验与补充执行</div>
          <label class="flex items-start gap-2 cursor-pointer">
            <input id="ts-auto-review" type="checkbox" ${cfg.auto_review_enabled ? 'checked' : ''} class="mt-0.5 rounded border-indigo-300" />
            <span>
              <b>启用任务完成后自动核验（发现遗漏自动补充执行）</b><br/>
              <span class="text-slate-500 text-[11px]">当派发的 WORK_TASK 执行完毕进入待验收时，自动核对是否遗漏需求或未完项（LLM_API 模式走已配置大模型语义核验，其余模式走内置完整性规则），发现遗漏则在上限内自动追加补充执行；最终仍停在「待验收」由人工确认。</span>
            </span>
          </label>
          <div class="flex items-center justify-between gap-2 pt-1">
            <span class="text-slate-700 font-medium">单条草案最多自动补充轮次（防循环上限）</span>
            <select id="ts-auto-review-max" class="px-2.5 py-1 border border-slate-200 rounded-lg bg-white">
              ${[1, 2, 3].map(n => `<option value="${n}" ${(cfg.auto_review_max_followups || 1) === n ? 'selected' : ''}>最多 ${n} 轮</option>`).join('')}
            </select>
          </div>
        </div>
        <div class="p-3 rounded-xl border border-cyan-200 bg-cyan-50/40 space-y-2">
          <div class="font-bold text-slate-800">跨工作区遗留项自动转草案（v2.22）</div>
          <label class="flex items-start gap-2 cursor-pointer">
            <input id="ts-auto-handoff-drafts" type="checkbox" ${cfg.auto_handoff_drafts_enabled !== false ? 'checked' : ''} class="mt-0.5 rounded border-cyan-300" />
            <span>
              <b>启用遗留项跨工作区按需自动转草案</b><br/>
              <span class="text-slate-500 text-[11px]">仅当任务显式声明「无法在当前工作区收口且需其他工作区处理」（必填原因）时按需生成草案，并自动排除来源工作区后进入收件箱分拣，绝不自动分派执行（护栏：单轮 ≤3、24h ≤10、链深 ≤2）。</span>
            </span>
          </label>
        </div>
      `;
      body.scrollTop = 0;
      openModal('draft-triage-settings-drawer');
    } catch (err) {
      toast(`加载整理设置失败: ${err.message}`, true);
    }
  }

  function collectTriageSettingsPayload() {
    const mode = document.querySelector('input[name="ts-mode"]:checked')?.value || 'RULES_ONLY';
    const rawTimeout = Number(document.getElementById('ts-timeout')?.value || 25);
    const llmTimeoutSecs = Math.min(
      180,
      Math.max(5, Math.round(Number.isFinite(rawTimeout) ? rawTimeout : 25))
    );
    return {
      mode,
      llm_endpoint_resource_id: document.getElementById('ts-endpoint')?.value || null,
      llm_model_override: document.getElementById('ts-model')?.value?.trim() || null,
      llm_timeout_secs: llmTimeoutSecs,
      enable_vision_for_images: Boolean(document.getElementById('ts-enable-vision')?.checked),
      acp_agent_profile: document.getElementById('ts-profile')?.value || null,
      acp_preferred_node_id: document.getElementById('ts-node')?.value || null,
      auto_review_enabled: Boolean(document.getElementById('ts-auto-review')?.checked),
      auto_review_max_followups: Math.min(
        3,
        Math.max(1, Number(document.getElementById('ts-auto-review-max')?.value || 1))
      ),
      auto_handoff_drafts_enabled: Boolean(
        document.getElementById('ts-auto-handoff-drafts')?.checked
      ),
    };
  }

  async function saveTriageSettings() {
    try {
      const cfg = await api.updateDraftTriageSettings(collectTriageSettingsPayload());
      ds.triageSettings = cfg;
      updateBadges();
      closeModal('draft-triage-settings-drawer');
      toast(`已保存整理引擎设置：${cfg.mode}`);
    } catch (err) {
      toast(`保存失败: ${err.message}`, true);
    }
  }

  async function testTriageSettings() {
    const btn = document.getElementById('draft-triage-test-btn');
    if (btn) btn.disabled = true;
    try {
      const res = await api.testDraftTriageSettings(collectTriageSettingsPayload());
      toast(
        res.ok ? `连通成功 (${res.latency_ms}ms): ${res.detail}` : `连通失败: ${res.detail}`,
        !res.ok
      );
    } catch (err) {
      toast(`测试失败: ${err.message}`, true);
    } finally {
      if (btn) btn.disabled = false;
    }
  }

  // ---------- Webhook / Shortcuts Drawer ----------
  async function openWebhookDrawer() {
    try {
      ds.ingestTokens = await api.listDraftIngestTokens();
      renderWebhookDrawer();
      openModal('draft-webhook-drawer');
    } catch (err) {
      toast(`加载外部接入配置失败: ${err.message}`, true);
    }
  }

  function renderWebhookDrawer() {
    const body = document.getElementById('draft-webhook-body');
    if (!body) return;
    const baseUrl = window?.location?.origin || 'http://127.0.0.1:8080';
    const sampleTok = ds.latestPlaintextToken || '<INGEST_TOKEN>';
    const snippets = {
      'curl-json': `curl -X POST ${baseUrl}/api/v1/ingest/drafts \\\n  -H "Authorization: Bearer ${sampleTok}" \\\n  -H "Idempotency-Key: shortcut-$(date +%s)" \\\n  -H "Content-Type: application/json" \\\n  -d '{"content":"@WS-20261208-30A0A3 !P1 随手上报待排查问题","workspace_id":null,"attachments":[]}'`,
      'curl-multi': `curl -X POST ${baseUrl}/api/v1/ingest/drafts \\\n  -H "Authorization: Bearer ${sampleTok}" \\\n  -F "content=#WS-20261208-30A0A3 线上报错截图见附件" \\\n  -F "files=@/tmp/error.png"`,
      ios: `iOS 快捷指令步骤：\n1. 请求输入文本或接收分享菜单截图\n2. 如含图片 -> Base64 编码\n3. 获取 URL 内容：POST ${baseUrl}/api/v1/ingest/drafts\n4. Header：Authorization: Bearer ${sampleTok} 与 Idempotency-Key: <UUID>\n5. JSON 体：{"content": 文本（可用 @工作区 / #工作区）, "workspace_id": 可选固定ID, "attachments": [...] }`,
    };

    body.innerHTML = `
      ${
        ds.latestPlaintextToken
          ? `<div class="p-3 rounded-xl bg-emerald-50 border border-emerald-200 space-y-1.5">
              <div class="font-bold text-emerald-900">新接入令牌明文（仅此一次完整显示，请立即妥善保存）</div>
              <div class="flex items-center gap-2">
                <code class="badge-mono px-2 py-1 rounded bg-white border border-emerald-300 text-emerald-900 flex-1 overflow-x-auto">${esc(ds.latestPlaintextToken)}</code>
                <button type="button" data-wh-copy="${esc(ds.latestPlaintextToken)}" class="px-2.5 py-1 rounded bg-emerald-600 text-white font-semibold">复制</button>
              </div>
            </div>`
          : ''
      }
      <form id="wh-create-form" class="p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
        <div class="font-bold text-slate-800">签发最小权限接入令牌</div>
        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
          <input id="wh-tok-name" placeholder="名称，如 iPhone 快捷指令" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          <select id="wh-tok-source" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="SHORTCUT">SHORTCUT (快捷指令)</option>
            <option value="WEBHOOK">WEBHOOK (外部推送)</option>
          </select>
          <select id="wh-tok-domain" class="px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="">默认领域（自动）</option>
            <option value="WORK">WORK (工作)</option>
            <option value="LIFE">LIFE (生活)</option>
            <option value="PERSONAL">PERSONAL (个人)</option>
          </select>
        </div>
        <div class="flex flex-wrap items-center gap-2">
          <input id="wh-tok-hint" placeholder="默认工作区线索（可选，如 计费）" class="flex-1 min-w-[160px] px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
          <label class="inline-flex items-center gap-1.5 text-[11px] text-slate-700 cursor-pointer shrink-0">
            <input id="wh-tok-direct-dispatch" type="checkbox" class="rounded border-slate-300" />
            <span>允许 @ / ! 直接执行</span>
          </label>
          <button type="submit" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">+ 创建令牌</button>
        </div>
      </form>

      <div class="space-y-2">
        <div class="font-bold text-slate-800">已签发令牌 (${ds.ingestTokens.length})</div>
        ${
          ds.ingestTokens.length
            ? ds.ingestTokens
                .map(
                  tk => `<div class="p-2.5 rounded-xl border border-slate-200 bg-white flex flex-wrap items-center justify-between gap-2">
                    <div>
                      <div class="font-semibold text-slate-800 flex flex-wrap items-center gap-1.5">
                        <span>${esc(tk.name)}</span>
                        <code class="badge-mono px-1.5 py-0.5 rounded bg-slate-100 text-[10px]">${esc(tk.masked_prefix)}</code>
                        ${
                          tk.allow_direct_dispatch
                            ? '<span class="px-1.5 py-0.5 rounded bg-indigo-50 border border-indigo-200 text-indigo-700 text-[10px] font-semibold">允许直接执行</span>'
                            : '<span class="px-1.5 py-0.5 rounded bg-slate-100 border border-slate-200 text-slate-500 text-[10px]">仅入收件箱</span>'
                        }
                      </div>
                      <div class="text-[10.5px] text-slate-500">来源: ${esc(tk.default_source)} · 默认领域: ${esc(tk.default_domain || '自动')}${tk.default_workspace_hint ? ` · 线索: ${esc(tk.default_workspace_hint)}` : ''}</div>
                    </div>
                    <div class="flex gap-1.5 items-center">
                      <button type="button" data-wh-act="toggle-direct" data-tok-id="${esc(tk.token_id)}" data-allow="${Boolean(tk.allow_direct_dispatch)}" class="px-2 py-1 rounded border ${tk.allow_direct_dispatch ? 'border-indigo-200 bg-indigo-50 text-indigo-700' : 'border-slate-200 bg-white text-slate-600'}">${tk.allow_direct_dispatch ? '直接执行:开' : '直接执行:关'}</button>
                      <button type="button" data-wh-act="toggle" data-tok-id="${esc(tk.token_id)}" data-enabled="${tk.enabled}" class="px-2 py-1 rounded border ${tk.enabled ? 'border-emerald-200 bg-emerald-50 text-emerald-700' : 'border-slate-200 bg-slate-100 text-slate-500'}">${tk.enabled ? '已启用' : '已停用'}</button>
                      <button type="button" data-wh-act="rotate" data-tok-id="${esc(tk.token_id)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50">轮换</button>
                      <button type="button" data-wh-act="delete" data-tok-id="${esc(tk.token_id)}" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700">吊销</button>
                    </div>
                  </div>`
                )
                .join('')
            : '<div class="text-slate-400">暂无外部接入令牌</div>'
        }
      </div>

      <div class="p-3 rounded-xl border border-slate-200 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">
            <button type="button" data-wh-tab="curl-json" class="seg-pill ${ds.webhookExampleTab === 'curl-json' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">curl (JSON)</button>
            <button type="button" data-wh-tab="curl-multi" class="seg-pill ${ds.webhookExampleTab === 'curl-multi' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">curl (Multipart)</button>
            <button type="button" data-wh-tab="ios" class="seg-pill ${ds.webhookExampleTab === 'ios' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">iOS 快捷指令</button>
          </div>
          <button type="button" data-wh-copy="${esc(snippets[ds.webhookExampleTab])}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-semibold">复制示例</button>
        </div>
        <pre class="bg-slate-900 text-slate-100 p-3 rounded-xl badge-mono text-[11px] whitespace-pre-wrap break-words">${esc(snippets[ds.webhookExampleTab])}</pre>
      </div>
    `;
  }

  async function executeBatch(ids, action, label) {
    try {
      const resp = await api.batchDraftAction({ draft_ids: ids, action });
      for (const sid of resp.succeeded_ids || []) {
        ds.selectedIds.delete(sid);
      }
      await loadDraftsView();
      if (typeof refreshData === 'function') await refreshData();
      notifyDraftsMutated(null);
      const okCnt = (resp.succeeded_ids || []).length;
      const skipCnt = (resp.skipped || []).length;
      const extra =
        action === 'DELETE' && resp.freed_bytes > 0
          ? `，释放空间 ${fmtBytes(resp.freed_bytes)}`
          : '';
      if (skipCnt > 0) {
        toast(`${label}完成：成功 ${okCnt} 条，跳过 ${skipCnt} 条${extra}`, okCnt === 0);
      } else {
        toast(`已${label} ${okCnt} 条草案${extra}`);
      }
    } catch (err) {
      toast(`${label}失败: ${err.message}`, true);
    }
  }

  async function runBatch(action, label) {
    const selectedEntries = Array.from(ds.selectedIds)
      .map(id => ds.entries.find(x => x.draft_id === id))
      .filter(Boolean);
    const isEligible = x => {
      if (action === 'COMPLETE') {
        return (
          x.status !== 'MERGED' &&
          x.status !== 'COMPLETED' &&
          (x.status !== 'DISPATCHED' || x.execution?.summary_state === 'AWAITING_REVIEW')
        );
      }
      if (action === 'RETRIAGE') {
        return x.status !== 'DISPATCHED' && x.status !== 'MERGED' && x.status !== 'COMPLETED';
      }
      if (action === 'KEEP') {
        return (
          x.status !== 'DISPATCHED' &&
          x.status !== 'MERGED' &&
          x.status !== 'COMPLETED' &&
          x.status !== 'KEPT'
        );
      }
      if (action === 'ARCHIVE') {
        return x.status !== 'ARCHIVED' && x.status !== 'DISPATCHED';
      }
      if (action === 'DELETE') {
        return x.status !== 'DISPATCHED';
      }
      return true;
    };
    const ids = selectedEntries.filter(isEligible).map(x => x.draft_id);
    if (!ids.length) {
      toast(`当前已选草案中没有支持「${label}」的条目`, true);
      return;
    }
    if (action === 'DELETE') {
      if (typeof openConfirm === 'function') {
        openConfirm({
          title: '批量永久删除草案',
          sub: '删除后不可恢复，但已交接至工作区 Git 的文件绝对不受影响',
          message: `确定永久删除符合条件的 ${ids.length} 条草案吗？已分派（DISPATCHED）的草案已自动排除。`,
          target: `选中 ${ids.length} 条草案`,
          confirmText: `确认删除 ${ids.length} 条`,
          danger: true,
          onConfirm: () => executeBatch(ids, action, label),
        });
        return;
      }
      if (!window.confirm(`确定永久删除符合条件的 ${ids.length} 条草案吗？已交接至工作区 Git 的文件不会受影响。`)) {
        return;
      }
    }
    await executeBatch(ids, action, label);
  }

  async function addDetailActionItem() {
    if (!ds.activeDraft) return;
    const inp = document.getElementById('dd-new-action-item');
    const txt = (inp?.value || '').trim();
    if (!txt) return;
    const items = [...(ds.activeDraft.action_items || []), txt];
    const done = [...(ds.activeDraft.action_items_done || []), false];
    try {
      ds.activeDraft = await api.patchDraft(ds.activeDraft.draft_id, {
        action_items: items,
        action_items_done: done,
        lock_edited_fields: true,
      });
      renderDraftDetail();
      await loadDraftsView();
    } catch (err) {
      toast(`添加行动项失败: ${err.message}`, true);
    }
  }

  // ---------- Bind Static Events ----------
  document.getElementById('open-quick-capture-btn')?.addEventListener('click', () => openQuickCapture());
  document.getElementById('open-draft-cleanup-btn')?.addEventListener('click', openCleanupModal);
  document.getElementById('open-draft-triage-settings-btn')?.addEventListener('click', openTriageSettings);
  document.getElementById('open-draft-webhook-btn')?.addEventListener('click', openWebhookDrawer);
  document.getElementById('qc-submit-btn')?.addEventListener('click', submitQuickCapture);
  document.getElementById('qc-retry-btn')?.addEventListener('click', submitQuickCapture);
  document.getElementById('qc-content')?.addEventListener('input', e => {
    saveQcDraftText(e.target.value);
    setQcError('');
    updateQcDirectivePreview();
    updateQcMentionPopup();
  });
  document.getElementById('qc-content')?.addEventListener('click', () => {
    updateQcMentionPopup();
  });
  document.getElementById('qc-content')?.addEventListener('blur', () => {
    setTimeout(closeQcMentionPopup, 120);
  });
  document.getElementById('qc-workspace-sel')?.addEventListener('change', () => {
    setQcError('');
    updateQcDirectivePreview();
  });
  document.getElementById('qc-dispatch-now')?.addEventListener('change', () => {
    ds.qcDispatchTouched = true;
    setQcError('');
    updateQcDirectivePreview();
  });
  document.getElementById('qc-mention-popup')?.addEventListener('mousedown', e => {
    const item = e.target.closest('[data-qc-mention-idx]');
    if (!item) return;
    e.preventDefault();
    applyQcMentionItem(Number(item.dataset.qcMentionIdx));
  });
  document.getElementById('draft-reroute-confirm-btn')?.addEventListener('click', confirmRerouteDraft);
  document.getElementById('draft-batch-merge-btn')?.addEventListener('click', openMergeModal);
  document.getElementById('draft-merge-confirm-btn')?.addEventListener('click', confirmMerge);
  document.getElementById('draft-dispatch-confirm-btn')?.addEventListener('click', confirmDispatch);
  document.getElementById('draft-complete-confirm-btn')?.addEventListener('click', confirmCompleteDraft);
  document.getElementById('draft-followup-confirm-btn')?.addEventListener('click', confirmFollowupDraft);
  document.getElementById('draft-triage-save-btn')?.addEventListener('click', saveTriageSettings);
  document.getElementById('draft-triage-test-btn')?.addEventListener('click', testTriageSettings);

  document.getElementById('draft-batch-clear-btn')?.addEventListener('click', () => {
    ds.selectedIds.clear();
    renderInbox();
  });
  document.getElementById('draft-batch-complete-btn')?.addEventListener('click', () => runBatch('COMPLETE', '批量标为完成'));
  document.getElementById('draft-batch-retriage-btn')?.addEventListener('click', () => runBatch('RETRIAGE', '批量重整理'));
  document.getElementById('draft-batch-keep-btn')?.addEventListener('click', () => runBatch('KEEP', '保留备忘'));
  document.getElementById('draft-batch-archive-btn')?.addEventListener('click', () => runBatch('ARCHIVE', '归档'));
  document.getElementById('draft-batch-delete-btn')?.addEventListener('click', () => runBatch('DELETE', '永久删除'));

  document.getElementById('draft-filter-domain')?.addEventListener('change', e => {
    ds.domain = e.target.value;
    ds.pageLimit = 50;
    ds.exhausted = false;
    loadDraftsView();
  });
  document.getElementById('draft-filter-kind')?.addEventListener('change', e => {
    ds.kind = e.target.value;
    ds.pageLimit = 50;
    ds.exhausted = false;
    loadDraftsView();
  });
  document.getElementById('draft-filter-workspace')?.addEventListener('change', e => {
    ds.workspace = e.target.value;
    ds.pageLimit = 50;
    ds.exhausted = false;
    loadDraftsView();
  });
  document.getElementById('draft-filter-sort')?.addEventListener('change', e => {
    ds.sortBy = e.target.value;
    loadDraftsView();
  });
  document.getElementById('draft-filter-att-btn')?.addEventListener('click', () => {
    ds.hasAttachments = !ds.hasAttachments;
    ds.pageLimit = 50;
    ds.exhausted = false;
    loadDraftsView();
  });
  document.getElementById('draft-filter-search')?.addEventListener('input', e => {
    ds.search = e.target.value;
    ds.pageLimit = 50;
    ds.exhausted = false;
    clearTimeout(ds.searchTimer);
    ds.searchTimer = setTimeout(() => loadDraftsView(), 220);
  });

  document.querySelectorAll('.qc-chip').forEach(btn => {
    btn.addEventListener('click', () => {
      insertQcTokenAtCursor(btn.dataset.token || '', false);
    });
  });
  document.querySelectorAll('[data-mention-trigger]').forEach(btn => {
    btn.addEventListener('click', () => {
      insertQcTokenAtCursor(btn.dataset.mentionTrigger || '@', true);
    });
  });

  document.getElementById('qc-file-input')?.addEventListener('change', e => {
    ds.qcFiles.push(...Array.from(e.target.files || []));
    setQcError('');
    renderQcAttachments();
    e.target.value = '';
  });

  const qcDrop = document.getElementById('qc-dropzone');
  qcDrop?.addEventListener('dragover', e => {
    e.preventDefault();
    qcDrop.classList.add('dragover');
  });
  qcDrop?.addEventListener('dragleave', () => qcDrop.classList.remove('dragover'));
  qcDrop?.addEventListener('drop', e => {
    e.preventDefault();
    qcDrop.classList.remove('dragover');
    if (e.dataTransfer?.files?.length) {
      ds.qcFiles.push(...Array.from(e.dataTransfer.files));
      setQcError('');
      renderQcAttachments();
    }
  });

  document.getElementById('qc-content')?.addEventListener('paste', e => {
    const items = e.clipboardData?.items || [];
    const added = [];
    for (const item of items) {
      if (item.type && item.type.startsWith('image/')) {
        const f = item.getAsFile();
        if (f) {
          const named = new File([f], `pasted-${Date.now()}.png`, { type: f.type });
          added.push(named);
        }
      }
    }
    if (added.length) {
      ds.qcFiles.push(...added);
      setQcError('');
      renderQcAttachments();
      toast(`已从剪贴板粘贴 ${added.length} 张截图`);
    }
  });

  document.getElementById('qc-content')?.addEventListener('keydown', e => {
    if (e.isComposing || e.keyCode === 229) return;
    if ((e.ctrlKey || e.metaKey) && e.key === 'Enter') {
      e.preventDefault();
      closeQcMentionPopup();
      submitQuickCapture();
      return;
    }
    const st = ds.qcMentionState;
    if (st && st.items.length > 0) {
      if (e.key === 'ArrowDown') {
        e.preventDefault();
        st.activeIdx = (st.activeIdx + 1) % st.items.length;
        renderQcMentionPopup();
        return;
      }
      if (e.key === 'ArrowUp') {
        e.preventDefault();
        st.activeIdx = (st.activeIdx - 1 + st.items.length) % st.items.length;
        renderQcMentionPopup();
        return;
      }
      if (e.key === 'Enter' || e.key === 'Tab') {
        e.preventDefault();
        applyQcMentionItem(st.activeIdx);
        return;
      }
      if (e.key === 'Escape') {
        e.preventDefault();
        e.stopPropagation();
        closeQcMentionPopup();
        return;
      }
    }
  });

  document.addEventListener('keydown', e => {
    if (e.target?.id === 'dd-new-action-item' && e.key === 'Enter') {
      e.preventDefault();
      addDetailActionItem();
      return;
    }
    if (!e.altKey || e.isComposing || e.ctrlKey || e.metaKey || e.shiftKey) return;
    if (e.key !== 'n' && e.key !== 'N') return;
    const tgt = e.target;
    if (
      tgt &&
      (tgt.tagName === 'INPUT' ||
        tgt.tagName === 'TEXTAREA' ||
        tgt.tagName === 'SELECT' ||
        tgt.isContentEditable ||
        tgt.closest?.('#wc-pty-terminal'))
    ) {
      return;
    }
    e.preventDefault();
    const qcModal = document.getElementById('quick-capture-modal');
    if (qcModal && !qcModal.classList.contains('hidden')) {
      document.getElementById('qc-content')?.focus();
      return;
    }
    openQuickCapture();
  });

  // Delegated click listeners
  document.addEventListener('click', async e => {
    const rmQc = e.target.closest('[data-qc-rm]');
    if (rmQc) {
      ds.qcFiles.splice(Number(rmQc.dataset.qcRm), 1);
      renderQcAttachments();
      return;
    }

    const sub = e.target.closest('[data-draft-subtab]');
    if (sub) {
      ds.subTab = sub.dataset.draftSubtab;
      if (ds.subTab !== 'DISPATCHED') ds.execState = 'ALL';
      ds.pageLimit = 50;
      ds.exhausted = false;
      await loadDraftsView();
      return;
    }

    const execBtn = e.target.closest('[data-draft-exec]');
    if (execBtn) {
      ds.execState = execBtn.dataset.draftExec;
      ds.pageLimit = 50;
      ds.exhausted = false;
      await loadDraftsView();
      return;
    }

    const kpi = e.target.closest('[data-draft-kpi]');
    if (kpi) {
      const target = kpi.dataset.draftKpi;
      ds.pageLimit = 50;
      ds.exhausted = false;
      if (target === 'WITH_ATT') {
        ds.hasAttachments = !ds.hasAttachments;
        if (ds.hasAttachments) ds.subTab = 'ALL';
      } else {
        ds.hasAttachments = false;
        ds.subTab = target;
        if (target !== 'DISPATCHED') ds.execState = 'ALL';
      }
      await loadDraftsView();
      return;
    }

    if (e.target.id === 'draft-load-more-btn') {
      const prevLen = ds.entries.length;
      ds.pageLimit = Math.min(500, ds.pageLimit + 50);
      await loadDraftsView();
      if (ds.entries.length <= prevLen) {
        ds.exhausted = true;
        renderInbox();
      }
      return;
    }

    // Cleanup modal controls
    const clTab = e.target.closest('[data-cleanup-tab]');
    if (clTab) {
      ds.cleanupTab = clTab.dataset.cleanupTab;
      ds.cleanupArmed = false;
      renderCleanupModal();
      return;
    }

    const clPreset = e.target.closest('[data-cl-days-preset]');
    if (clPreset) {
      ds.cleanupForm.olderThanDays = Number(clPreset.dataset.clDaysPreset || 0);
      ds.cleanupArmed = false;
      await refreshCleanupPreview();
      return;
    }

    if (e.target.id === 'cl-toggle-samples-btn') {
      ds.cleanupSamplesExpanded = !ds.cleanupSamplesExpanded;
      renderCleanupModal();
      return;
    }

    if (e.target.id === 'cl-exec-btn') {
      const matched = Number(ds.cleanupPreview?.matched_count || 0);
      if (matched <= 0) return;
      if (!ds.cleanupArmed) {
        ds.cleanupArmed = true;
        renderCleanupModal();
        return;
      }
      const btn = e.target;
      btn.disabled = true;
      try {
        const res = await api.executeDraftCleanup(buildCleanupRequestPayload());
        ds.cleanupArmed = false;
        closeModal('draft-cleanup-modal');
        toast(
          `已清理 ${res.deleted_count} 条终态草案，回收 ${res.freed_attachments} 份本地附件（释放 ${fmtBytes(res.freed_bytes)}）`
        );
        await loadDraftsView();
      } catch (err) {
        toast(`执行终态清理失败: ${err.message}`, true);
        ds.cleanupArmed = false;
        renderCleanupModal();
      }
      return;
    }

    if (e.target.id === 'clp-save-btn') {
      const payload = collectCleanupPolicyForm();
      if (!payload.statuses.length) {
        toast('请至少勾选一种终态类型（已完成 / 已合并 / 已归档）', true);
        return;
      }
      const btn = e.target;
      btn.disabled = true;
      try {
        ds.cleanupSettings = await api.updateDraftCleanupSettings(payload);
        toast(ds.cleanupSettings.enabled ? '已开启并保存自动清理策略' : '已保存自动清理策略（当前关闭）');
        renderCleanupModal();
      } catch (err) {
        toast(`保存策略失败: ${err.message}`, true);
      } finally {
        btn.disabled = false;
      }
      return;
    }

    if (e.target.id === 'clp-preview-now-btn') {
      const p = collectCleanupPolicyForm();
      if (!p.statuses.length) {
        toast('请至少勾选一种终态类型再试算', true);
        return;
      }
      ds.cleanupForm.statuses = p.statuses;
      ds.cleanupForm.olderThanDays = p.retention_days;
      ds.cleanupForm.domain = 'ALL';
      ds.cleanupForm.preserveRetained = p.preserve_retained_fallback_attachments;
      ds.cleanupTab = 'manual';
      await refreshCleanupPreview();
      return;
    }

    const ddTab = e.target.closest('[data-dd-tab]');
    if (ddTab) {
      ds.detailTab = ddTab.dataset.ddTab;
      renderDraftDetail();
      return;
    }

    if (e.target.id === 'dd-add-action-item-btn') {
      await addDetailActionItem();
      return;
    }

    const rmItem = e.target.closest('[data-dd-rm-item]');
    if (rmItem && ds.activeDraft) {
      const idx = Number(rmItem.dataset.ddRmItem);
      const items = [...(ds.activeDraft.action_items || [])];
      const done = [...(ds.activeDraft.action_items_done || [])];
      items.splice(idx, 1);
      done.splice(idx, 1);
      try {
        ds.activeDraft = await api.patchDraft(ds.activeDraft.draft_id, {
          action_items: items,
          action_items_done: done,
          lock_edited_fields: true,
        });
        renderDraftDetail();
        await loadDraftsView();
      } catch (err) {
        toast(`删除行动项失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target.id === 'dd-save-resolution-btn' && ds.activeDraft) {
      try {
        const nextRes = (document.getElementById('dd-resolution-inp')?.value ?? '').trim();
        ds.activeDraft = await api.patchDraft(ds.activeDraft.draft_id, {
          resolution_summary: nextRes,
        });
        renderDraftDetail();
        await loadDraftsView();
        toast('已保存结单备注');
      } catch (err) {
        toast(`保存结单备注失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target.id === 'dd-save-btn' && ds.activeDraft) {
      try {
        const d = ds.activeDraft;
        const payload = {};
        const nextTitle = (document.getElementById('dd-title-inp')?.value ?? '').trim();
        if (nextTitle !== (d.title || '').trim()) payload.title = nextTitle;

        const nextDomain = document.getElementById('dd-domain-sel')?.value || '';
        if (nextDomain && nextDomain !== (d.domain || '')) payload.domain = nextDomain;

        const nextKind = document.getElementById('dd-kind-sel')?.value || '';
        if (nextKind && nextKind !== (d.kind || '')) payload.kind = nextKind;

        const nextPrio = document.getElementById('dd-prio-sel')?.value || '';
        if (nextPrio && nextPrio !== (d.priority || '')) payload.priority = nextPrio;

        const nextTags = (document.getElementById('dd-tags-inp')?.value || '')
          .split(/[,，]/)
          .map(s => s.trim())
          .filter(Boolean);
        const prevTags = d.tags || [];
        if (JSON.stringify(nextTags) !== JSON.stringify(prevTags)) payload.tags = nextTags;

        const nextSummary = (document.getElementById('dd-summary-inp')?.value ?? '').trim();
        if (nextSummary !== (d.organized_summary || '').trim()) payload.organized_summary = nextSummary;

        if (!Object.keys(payload).length) {
          toast('未检测到字段修改');
          return;
        }
        payload.lock_edited_fields = true;
        const updated = await api.patchDraft(d.draft_id, payload);
        ds.activeDraft = updated;
        renderDraftDetail();
        await loadDraftsView();
        toast('已保存草案编辑');
      } catch (err) {
        toast(`保存失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target.id === 'dd-retriage-btn' && ds.activeDraft) {
      try {
        const force = Boolean(document.getElementById('dd-force-retriage')?.checked);
        ds.activeDraft = await api.retriageDraft(ds.activeDraft.draft_id, { force_overwrite: force, async_triage: true });
        renderDraftDetail();
        await loadDraftsView();
        toast('已加入后台重整理队列');
      } catch (err) {
        toast(`重整理失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target.id === 'dd-apply-stale-update-btn' && ds.detailPendingUpdate) {
      ds.activeDraft = ds.detailPendingUpdate;
      ds.detailPendingUpdate = null;
      ds.detailDirty = false;
      renderDraftDetail();
      return;
    }

    if ((e.target.id === 'dd-save-raw-btn' || e.target.id === 'dd-save-raw-retriage-btn') && ds.activeDraft) {
      const saveBtn = document.getElementById('dd-save-raw-btn');
      const retriageBtn = document.getElementById('dd-save-raw-retriage-btn');
      const nextRaw = (document.getElementById('dd-raw-inp')?.value ?? '').trim();
      if (!nextRaw) {
        toast('原始正文不能为空', true);
        return;
      }
      if (saveBtn) saveBtn.disabled = true;
      if (retriageBtn) retriageBtn.disabled = true;
      try {
        const doRetriage = e.target.id === 'dd-save-raw-retriage-btn';
        const updated = await api.patchDraft(ds.activeDraft.draft_id, {
          raw_content: nextRaw,
          retriage: doRetriage,
          async_triage: true,
        });
        ds.activeDraft = updated;
        renderDraftDetail();
        await loadDraftsView();
        toast(doRetriage ? '已保存原文并加入后台重整理队列' : '已保存原始正文');
      } catch (err) {
        toast(`保存原文失败: ${err.message}`, true);
      } finally {
        const sb = document.getElementById('dd-save-raw-btn');
        const rb = document.getElementById('dd-save-raw-retriage-btn');
        if (sb) sb.disabled = false;
        if (rb) rb.disabled = false;
      }
      return;
    }

    const whTab = e.target.closest('[data-wh-tab]');
    if (whTab) {
      ds.webhookExampleTab = whTab.dataset.whTab;
      renderWebhookDrawer();
      return;
    }
    const whCopy = e.target.closest('[data-wh-copy]');
    if (whCopy) {
      const txt = whCopy.dataset.whCopy || '';
      try {
        if (typeof copyTextWithFallback === 'function') {
          await copyTextWithFallback(txt);
        } else if (navigator.clipboard?.writeText) {
          await navigator.clipboard.writeText(txt);
        } else {
          throw new Error('当前上下文不支持剪贴板写入');
        }
        toast('已复制到剪贴板');
      } catch (err) {
        toast(`复制失败，请手动选中复制: ${err.message}`, true);
      }
      return;
    }
    const whAct = e.target.closest('[data-wh-act]');
    if (whAct) {
      const act = whAct.dataset.whAct;
      const tid = whAct.dataset.tokId;
      try {
        if (act === 'toggle') {
          await api.patchDraftIngestToken(tid, { enabled: whAct.dataset.enabled !== 'true' });
        } else if (act === 'toggle-direct') {
          await api.patchDraftIngestToken(tid, {
            allow_direct_dispatch: whAct.dataset.allow !== 'true',
          });
        } else if (act === 'rotate') {
          const resp = await api.rotateDraftIngestToken(tid);
          ds.latestPlaintextToken = resp.plaintext_token;
          toast('令牌已轮换，请复制新明文');
        } else if (act === 'delete') {
          await api.deleteDraftIngestToken(tid);
          ds.latestPlaintextToken = null;
          toast('已吊销令牌');
        }
        await openWebhookDrawer();
      } catch (err) {
        toast(`操作失败: ${err.message}`, true);
      }
      return;
    }

    const actBtn = e.target.closest('[data-draft-act]');
    if (!actBtn) return;
    const act = actBtn.dataset.draftAct;
    const did = actBtn.dataset.draftId;
    try {
      if (act === 'open-detail') {
        await openDraftDetail(did);
      } else if (act === 'edit-raw') {
        ds.detailTab = 'raw';
        await openDraftDetail(did);
        setTimeout(() => document.getElementById('dd-raw-inp')?.focus(), 50);
      } else if (act === 'open-reroute') {
        await openRerouteModal(did);
      } else if (act === 'rematch-l1' || act === 'rematch-full') {
        const prevText = actBtn.textContent;
        actBtn.disabled = true;
        actBtn.textContent = act === 'rematch-l1' ? '重算中...' : '入队中...';
        try {
          const mode = act === 'rematch-l1' ? 'L1_ONLY' : 'FULL_RETRIAGE';
          const res = await api.rematchDrafts({ mode, only_stale: false });
          await loadDraftsView();
          toast(
            mode === 'L1_ONLY'
              ? `已重算 ${res.affected_count} 条草案工作区匹配（更新 ${res.l1_updated_ids?.length || 0} 条）`
              : `已将 ${res.enqueued_ids?.length || 0} 条草案加入后台重新整理队列`
          );
        } finally {
          actBtn.disabled = false;
          actBtn.textContent = prevText;
        }
      } else if (act === 'open-dispatch') {
        await openDispatchModal(did);
      } else if (act === 'open-complete') {
        await openCompleteModal(did);
      } else if (act === 'open-followup') {
        await openFollowupModal(did);
      } else if (act === 'reopen') {
        const targetDraft = ds.entries.find(x => x.draft_id === did) || ds.activeDraft;
        const doReopen = async () => {
          try {
            const updated = await api.reopenDraft(did, {});
            if (ds.activeDraft?.draft_id === did) {
              ds.activeDraft = updated;
              renderDraftDetail();
            }
            await loadDraftsView();
            notifyDraftsMutated(targetDraft?.dispatched_workspace_id || null);
            toast(`草案 ${did} 已退回待处理`);
          } catch (err) {
            toast(`退回失败: ${err.message}`, true);
          }
        };
        if (targetDraft?.status === 'DISPATCHED' && typeof openConfirm === 'function') {
          openConfirm({
            title: '退回待处理以重新分派',
            sub: '原目标工作区中的任务记录与已交接文件不会被删除',
            message: '确定将该已派发草案退回「待处理」吗？如仅需在原工作区补齐遗漏内容，建议直接使用「补充执行 ▶」。',
            target: `${did}${targetDraft?.title ? ` · ${targetDraft.title}` : ''}`,
            confirmText: '确认退回重派',
            danger: false,
            onConfirm: doReopen,
          });
        } else {
          await doReopen();
        }
      } else if (act === 'retriage') {
        await api.retriageDraft(did, { async_triage: true });
        await loadDraftsView();
        toast('已加入后台重整理队列');
      } else if (act === 'keep') {
        await api.patchDraft(did, { status: 'KEPT' });
        ds.selectedIds.delete(did);
        closeModal('draft-detail-drawer');
        await loadDraftsView();
        toast('已保留为备忘');
      } else if (act === 'archive') {
        const archTarget = ds.entries.find(x => x.draft_id === did) || ds.activeDraft;
        await api.patchDraft(did, { status: 'ARCHIVED' });
        ds.selectedIds.delete(did);
        closeModal('draft-detail-drawer');
        await loadDraftsView();
        notifyDraftsMutated(archTarget?.dispatched_workspace_id || null);
        toast('已归档草案');
      } else if (act === 'delete') {
        const targetDraft = ds.entries.find(x => x.draft_id === did) || ds.activeDraft;
        const doDelete = async () => {
          try {
            await api.deleteDraft(did);
            ds.selectedIds.delete(did);
            if (ds.activeDraft?.draft_id === did) closeModal('draft-detail-drawer');
            await loadDraftsView();
            notifyDraftsMutated(targetDraft?.dispatched_workspace_id || null);
            toast('已永久删除草案');
          } catch (err) {
            toast(`删除失败: ${err.message}`, true);
          }
        };
        if (typeof openConfirm === 'function') {
          openConfirm({
            title: '永久删除草案',
            sub: '删除后不可恢复，已交接至工作区 Git 的文件不会受影响',
            message: '确定永久删除该草案及其未交接的本地临时附件吗？',
            target: `${did}${targetDraft?.title ? ` · ${targetDraft.title}` : ''}`,
            confirmText: '确认永久删除',
            danger: true,
            onConfirm: doDelete,
          });
        } else {
          await doDelete();
        }
      } else if (act === 'pick-cand' && ds.activeDraft) {
        ds.activeDraft = await api.patchDraft(did, {
          matched_workspace_id: actBtn.dataset.wsId,
          lock_edited_fields: true,
        });
        renderDraftDetail();
        await loadDraftsView();
      } else if (act === 'preview-att') {
        await openAttachmentPreview(did, actBtn.dataset.attId);
      } else if (act === 'del-att') {
        await api.deleteDraftAttachment(did, actBtn.dataset.attId);
        ds.activeDraft = await api.getDraft(did);
        renderDraftDetail();
        await loadDraftsView();
        toast('已移除附件');
      } else if (act === 'trigger-draft') {
        const prevText = actBtn.textContent;
        actBtn.disabled = true;
        actBtn.textContent = '触发中...';
        try {
          const resp = await api.triggerDraft(did);
          const migNote =
            resp?.migrated_session_key && resp?.session_key
              ? `（已自动隔离至会话 ${resp.session_key}）`
              : '';
          if (resp?.dispatch_state === 'QUEUED_FOR_NEXT_IDLE') {
            toast(`当前工作区执行中，已排入队尾待本轮结束后自动开始${migNote}`);
          } else if (resp?.dispatch_state === 'SCHEDULING') {
            toast(`已触发工作区调度并准备执行${migNote}`);
          } else {
            toast(`已触发立即执行${migNote}`);
          }
          if (ds.activeDraft?.draft_id === did && resp?.draft) {
            ds.activeDraft = resp.draft;
            renderDraftDetail();
          }
          await loadDraftsView();
          if (typeof refreshData === 'function') await refreshData();
          if (resp?.dispatch_state === 'DISPATCHED') {
            setTimeout(async () => {
              try {
                if (ds.activeDraft?.draft_id === did) {
                  ds.activeDraft = await api.getDraft(did);
                  renderDraftDetail();
                }
                await loadDraftsView();
              } catch (_) {}
            }, 1000);
          }
        } finally {
          actBtn.disabled = false;
          actBtn.textContent = prevText;
        }
      } else if (act === 'jump-ws-files') {
        closeModal('draft-detail-drawer');
        const filePath = actBtn.dataset.filePath || undefined;
        await openWorkspaceFiles(actBtn.dataset.wsId, filePath);
      } else if (act === 'jump-console' || act === 'open-origin-ws') {
        closeModal('draft-detail-drawer');
        const wsId = actBtn.dataset.wsId;
        const sk = actBtn.dataset.sessionKey || '';
        if (wsId && typeof openLiveConsole === 'function') {
          await openLiveConsole(wsId, sk ? { channel: 'acp', sessionKey: sk } : {});
        }
      }
    } catch (err) {
      toast(`操作失败: ${err.message}`, true);
    }
  });

  document.addEventListener('submit', async e => {
    if (e.target?.id === 'wh-create-form') {
      e.preventDefault();
      const name = document.getElementById('wh-tok-name')?.value?.trim() || '';
      if (!name) {
        toast('请填写令牌名称', true);
        return;
      }
      try {
        const resp = await api.createDraftIngestToken({
          name,
          default_source: document.getElementById('wh-tok-source')?.value || 'WEBHOOK',
          default_domain: document.getElementById('wh-tok-domain')?.value || null,
          default_workspace_hint: document.getElementById('wh-tok-hint')?.value?.trim() || null,
          allow_direct_dispatch: Boolean(document.getElementById('wh-tok-direct-dispatch')?.checked),
        });
        ds.latestPlaintextToken = resp.plaintext_token;
        await openWebhookDrawer();
        toast('已签发接入令牌');
      } catch (err) {
        toast(`签发失败: ${err.message}`, true);
      }
    }
  });

  document.addEventListener('change', async e => {
    const sel = e.target.closest?.('[data-draft-select]');
    if (sel) {
      const id = sel.dataset.draftSelect;
      if (sel.checked) ds.selectedIds.add(id);
      else ds.selectedIds.delete(id);
      renderInbox();
      return;
    }

    const chkItem = e.target.closest?.('[data-dd-check-item]');
    if (chkItem && ds.activeDraft) {
      const idx = Number(chkItem.dataset.ddCheckItem);
      const len = (ds.activeDraft.action_items || []).length;
      const done = Array.from({ length: len }, (_, i) => Boolean(ds.activeDraft.action_items_done?.[i]));
      done[idx] = Boolean(chkItem.checked);
      try {
        ds.activeDraft = await api.patchDraft(ds.activeDraft.draft_id, {
          action_items_done: done,
        });
        renderDraftDetail();
        await loadDraftsView();
      } catch (err) {
        toast(`更新行动项状态失败: ${err.message}`, true);
      }
      return;
    }

    if (e.target?.dataset?.clStatus) {
      ds.cleanupForm.statuses = Array.from(document.querySelectorAll('[data-cl-status]:checked')).map(
        el => el.dataset.clStatus
      );
      ds.cleanupArmed = false;
      scheduleCleanupPreview();
      return;
    }
    if (e.target?.id === 'cl-domain-sel') {
      ds.cleanupForm.domain = e.target.value;
      ds.cleanupArmed = false;
      scheduleCleanupPreview();
      return;
    }
    if (e.target?.id === 'cl-preserve-chk') {
      ds.cleanupForm.preserveRetained = Boolean(e.target.checked);
      ds.cleanupArmed = false;
      scheduleCleanupPreview();
      return;
    }

    if (
      e.target?.closest?.('#draft-detail-drawer') &&
      ['dd-title-inp', 'dd-domain-sel', 'dd-kind-sel', 'dd-prio-sel', 'dd-tags-inp', 'dd-summary-inp', 'dd-raw-inp', 'dd-resolution-inp'].includes(e.target.id)
    ) {
      ds.detailDirty = true;
    }

    if (e.target?.id === 'dd-add-att-input' && e.target.files?.length && ds.activeDraft) {
      const fd = new FormData();
      Array.from(e.target.files).forEach(f => fd.append('files', f, f.name));
      e.target.value = '';
      try {
        await api.uploadDraftAttachmentsMultipart(ds.activeDraft.draft_id, fd);
        ds.activeDraft = await api.getDraft(ds.activeDraft.draft_id);
        renderDraftDetail();
        await loadDraftsView();
        toast('附件已上传');
      } catch (err) {
        toast(`上传附件失败: ${err.message}`, true);
      }
    }
  });

  document.addEventListener('input', e => {
    if (
      e.target?.closest?.('#draft-detail-drawer') &&
      ['dd-title-inp', 'dd-tags-inp', 'dd-summary-inp', 'dd-raw-inp', 'dd-resolution-inp'].includes(e.target.id)
    ) {
      ds.detailDirty = true;
    }
    if (e.target?.id === 'cl-days-input') {
      const val = Number(e.target.value || 0);
      ds.cleanupForm.olderThanDays = Number.isFinite(val) ? Math.max(0, Math.min(3650, Math.round(val))) : 0;
      ds.cleanupArmed = false;
      scheduleCleanupPreview();
    }
  });

  function openDispatchedForWorkspace(wsId, opts = {}) {
    ds.subTab = 'DISPATCHED';
    ds.workspace = wsId || 'ALL';
    ds.execState = opts?.execState || 'ALL';
    ds.domain = 'ALL';
    ds.kind = 'ALL';
    ds.search = '';
    ds.hasAttachments = false;
    ds.pageLimit = 50;
    ds.exhausted = false;
    ds.selectedIds.clear();
    ds._lastInboxSig = '';
    ds.wsFilterSig = '';
    clearTimeout(ds.searchTimer);
    const domainEl = document.getElementById('draft-filter-domain');
    if (domainEl) domainEl.value = 'ALL';
    const kindEl = document.getElementById('draft-filter-kind');
    if (kindEl) kindEl.value = 'ALL';
    syncWorkspaceFilterSelect(
      document.getElementById('draft-filter-workspace'),
      allWorkspaces(),
      ds.workspace
    );
    const attBtn = document.getElementById('draft-filter-att-btn');
    if (attBtn) {
      attBtn.setAttribute('aria-pressed', 'false');
      attBtn.className =
        'px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-medium';
    }
    const batchBar = document.getElementById('draft-batch-bar');
    if (batchBar) batchBar.classList.add('hidden');
    const batchCnt = document.getElementById('draft-batch-count');
    if (batchCnt) batchCnt.textContent = '已选 0 条草案';
    const searchEl = document.getElementById('draft-filter-search');
    if (searchEl) searchEl.value = '';
    ds._pendingHighlightDraftId = opts?.highlightDraftId || '';
    if (!opts?.skipLoad) {
      loadDraftsView();
    }
  }

  return {
    loadDraftsView,
    openDraftDetail,
    openDispatchedForWorkspace,
    openTriageSettings,
    refreshDraftsBadge,
    openQuickCapture,
    onQuickCaptureClosed,
    cleanupModal,
    stopTriagePolling,
  };
}
