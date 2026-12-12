import { TaskFlowApiClient } from './api.js';
import { initDraftsModule } from './drafts.js';

const api = new TaskFlowApiClient();
let draftsMod = null;

const WORKSPACE_STATES = [
  'UNBOUND',
  'ACTIVE',
  'AWAITING_INPUT',
  'IDLE',
  'MIGRATING',
  'PAUSED',
  'COMPLETED',
  'BLOCKED',
];

const WS_STATUS_META = {
  UNBOUND: { label: '待调度', badge: 'bg-amber-50 text-amber-700 border-amber-200' },
  ACTIVE: { label: '运行中', badge: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  AWAITING_INPUT: { label: '待响应', badge: 'bg-violet-50 text-violet-700 border-violet-200' },
  IDLE: { label: '空闲中', badge: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  MIGRATING: { label: '迁移中', badge: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  PAUSED: { label: '已暂停', badge: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', badge: 'bg-teal-50 text-teal-700 border-teal-200' },
  BLOCKED: { label: '已阻塞', badge: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const TASK_STATUS_META = {
  PENDING: { label: '待执行', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  IN_PROGRESS: { label: '执行中', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  AWAITING_INPUT: { label: '待响应', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  PAUSED: { label: '已暂停', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', cls: 'bg-teal-50 text-teal-700 border-teal-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const ITEM_STATUS_META = {
  PENDING: { label: '排队中', cls: 'bg-slate-100 text-slate-600 border-slate-200' },
  READY: { label: '就绪', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  RUNNING: { label: '运行中', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  AWAITING_INPUT: { label: '待响应', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  SESSION_IDLE: { label: '空闲中', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  PAUSED: { label: '已暂停', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', cls: 'bg-teal-50 text-teal-700 border-teal-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
  SKIPPED: { label: '已跳过', cls: 'bg-slate-100 text-slate-500 border-slate-200' },
};

const DRIVER_MODE_META = {
  PTY_CONSOLE: 'PTY 终端',
  STRUCTURED_IPC: '结构化会话',
  ACP_AGENT: 'ACP 智能体',
};

const ADMIN_META = {
  ONLINE: { label: '在线', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  DRAINING: { label: '排空中', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  OFFLINE: { label: '已下线', cls: 'bg-slate-200 text-slate-700 border-slate-300' },
};

const HEALTH_META = {
  HEALTHY: { label: '健康', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  SUSPECT: { label: '异常告警', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  UNREACHABLE: { label: '失联', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const PHASE_META = {
  PRE_FETCHING: { label: '预拉取', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  QUIESCING_SOURCE: { label: '冻结源端', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  ACTIVATING_TARGET: { label: '激活目标', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  SUCCEEDED: { label: '已完成', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  ROLLED_BACK: { label: '已回滚', cls: 'bg-orange-50 text-orange-700 border-orange-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const ACTION_META = {
  DISPATCH: '节点派发',
  MIGRATE: '节点迁移',
  UNBIND: '解除绑定',
};

const MODE_META = {
  LIVE_CHECKPOINT: '检查点迁移',
  COLD_TAKEOVER: '冷接管',
};

const REASON_META = {
  INIT: '初始化',
  PERIODIC_SAFEPOINT: '定期检查点',
  IDLE_SUSPEND: '空闲挂起',
  INTERACTION_TIMEOUT: '交互超时',
  NODE_QUIESCE: '节点冻结',
  PRE_MIGRATE_FINAL: '迁移前同步',
  TASK_OUTCOME: '执行项完成',
  FINAL_COMPLETE: '工作区完成',
};

const HOSTING_META = {
  SYSTEMD: { label: 'systemd', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  WIN_SERVICE: { label: 'Windows 服务', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  MANUAL: { label: '手动启动', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const UPDATE_JOB_META = {
  PENDING: { label: '排队中', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  DOWNLOADING: { label: '下载校验中', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  VERIFYING: { label: '启动自检中', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  DRAINING: { label: '排空准备中', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  APPLYING: { label: '替换二进制中', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  RESTARTING: { label: '重启上线中', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  SUCCEEDED: { label: '升级成功', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  ROLLED_BACK: { label: '已自动回滚', cls: 'bg-orange-50 text-orange-700 border-orange-200' },
  FAILED: { label: '升级失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const TAB_HEADERS = {
  overview: {
    title: '运行总览',
    subtitle: '集群工作区、节点负载与运行状态总览',
  },
  drafts: {
    title: '草案收件箱',
    subtitle: '随手记录日常工作与生活事项，自动整理分类并按需分派到目标工作区',
  },
  workspaces: {
    title: '任务工作区',
    subtitle: '工作区编排、任务进度、控制台与文件管理',
  },
  topology: {
    title: '计算节点与调度',
    subtitle: '计算节点状态监控、在线升级、工作区调度与迁移记录',
  },
  resources: {
    title: '共享资产与凭据',
    subtitle: '共享服务器、服务接口、通用配置与多凭据加密托管',
  },
  'workspace-console': {
    title: '工作区控制台',
    subtitle: '交互对话、终端接管与实时执行状态',
  },
};

const state = {
  activeTab: 'overview',
  topoSubView: 'nodes',
  workspaceViewMode: 'table',
  kanbanHideEmpty: false,
  sidebarCollapsed: false,
  adminAuthRequired: false,
  authModalShownOnce: false,
  onboardTab: 'auto',
  osCmdMode: 'windows',
  unOsMode: 'windows',
  hostUninstallPurge: false,
  openHostNodeId: null,
  hostEditing: false,
  openWsId: null,
  wsDetail: null,
  wsDetailCtx: null,
  wdDocsOpen: false,
  wdAdvOpen: false,
  wdDagOpen: false,
  wdResOpen: true,
  wdItemFilter: 'all',
  wdCollapsedStages: {},
  wdEditingItemId: null,
  openCtxWsId: null,
  ctxData: null,
  ctxViewMode: 'rendered',
  ctxHtmlAllowScripts: false,
  ctxMediaUrl: null,
  ctxMediaPath: null,
  ctxMediaLoading: false,
  ctxMediaError: null,
  ctxMediaSeq: 0,
  _mdPreviewRaw: '',
  _mdPreviewMode: 'rendered',
  cwGitSource: 'BUILTIN_MANAGED',
  cwAdvOpen: false,
  cwDryRunOpen: false,
  cwSeedFiles: [],
  cwSuggestedSteps: [],
  cwLastExtract: '',
  cwSubmitting: false,
  patchWsId: null,
  patchCtxFeatures: [],
  patchInitialContextManifestJson: '',
  patchInitialReanchorDeltaBytes: 131072,
  patchInitialReanchorKbText: '128',
  patchInitialTier0Text: '',
  patchInitialTier0List: [],
  patchInitialTier2Text: '',
  patchInitialTier2List: [],
  openRowMenuWsId: null,
  confirmCallback: null,
  _applyingRoute: false,
  clusterProfiles: [],
  auditFilters: {
    q: '',
    action: 'all',
    phase: 'all',
    node: 'all',
    page: 1,
    pageSize: 20,
  },
  updateRoleFilter: 'all',
  updateStatusFilter: 'all',
  updateBannerDismissed: false,
  liveConsole: {
    open: false,
    wsId: null,
    wsStatus: '',
    interactive: false,
    epoch: 1,
    activeItemId: null,
    driverMode: 'PTY_CONSOLE',
    channel: 'idle', // 'acp' | 'pty' | 'idle'
    sessionKey: 'main',
    agentProfile: 'agy',
    permissionMode: 'AUTO_IN_WORKSPACE',
    sessionKeys: ['main'],
    turnsBySession: {}, // { [sessionKey]: { turns: [], seenSeqs: Set, events: [] } }
    executions: [],
    toolsPaneOpen: false,
    toolsFilter: 'all',
    selectedExecId: null,
    fullscreen: false,
    turnStreaming: false,
    _sendingTurn: false,
    _uploadingAttachments: false,
    _jumpingBottomUntil: 0,
    _jumpBottomFallbackTimer: null,
    _turnSubmittedAt: null,
    _localTurnEndedAt: null,
    _localTurnEndedItemId: null,
    _lastSyncedWsSig: '',
    _lastDetailFetchedAt: 0,
    _idleResyncTimer: null,
    _urgentInterrupting: false,
    _urgentSeq: 0,
    _statusRefreshing: false,
    _lastStatusSig: '',
    sseLabel: '',
    sseTone: 'slate',
    ssePhase: 'offline',
    activeTurnStartedAt: null,
    lastEventAt: null,
    lastEventKind: '',
    statusTickTimer: null,
    queuedPrompts: [],
    selectedQueueIdx: 0,
    pendingAttachments: [],
    hasUnreadBelow: false,
    inputHistoryIdx: -1,
    inputHistoryDraft: '',
    pendingInteraction: null,
    chunks: [],
    rawEvents: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    _subSessionsCollapsed: false,
    detail: null,
    snapshot: null,
    sse: null,
    reconnectTimer: null,
    reconnectAttempts: 0,
  },
  updateStatus: null,
  updateDrawerOpen: false,
  checkingUpdates: false,
  includePrereleases: null,
  overview: null,
  nodes: [],
  nodesLoaded: false,
  workspaces: [],
  allWorkspaces: [],
  migrations: [],
  resources: [],
  credentials: [],
  resourcesSubTab: 'assets',
  resFilters: { kind: 'all', group: 'all', tag: '', q: '' },
  credFilters: { kind: 'all', group: 'all', q: '' },
  wsResourcesById: {},
  wsGitStatusById: {},
  wsGitStatusLoading: {},
  wsGitStatusSeq: {},
  wsGitStatusInflight: {},
  wsGitDirtyExpanded: {},
  wsHarvestAuditById: {},
  wsHarvestAuditLoading: {},
  wsHarvestAuditSeq: {},
  wsHarvestAuditInflight: {},
  wsHarvestAuditModalWsId: null,
  wsHarvestAuditSyncingByWs: {},
  wsHarvestAuditCleaningByWs: {},
  wsHarvestAuditDraftInputs: {},
  wsHarvestAuditErrorToast: {},
  wsResPreviewTab: 'cheat',
  cwResourceBindings: [],
  bindModalCtx: {
    mode: 'workspace',
    wsId: null,
    bindings: [],
    preview: null,
    error: null,
    tab: 'selector',
  },
  draggedWorkspaceId: null,
  charts: { nodes: null, status: null },
};

function hostingBadgeHtml(mode) {
  const key = String(mode || 'manual')
    .trim()
    .toUpperCase()
    .replace(/-/g, '_');
  const hm = HOSTING_META[key] || {
    label: mode || '手动启动',
    cls: 'bg-slate-100 text-slate-700 border-slate-200',
  };
  return `<span class="px-2 py-0.5 rounded border text-[10px] font-medium ${hm.cls}">${esc(hm.label)}</span>`;
}

function esc(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
}

function makeKey(prefix = 'id') {
  return `${prefix}-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
}

function toast(msg, isError = false) {
  const box = document.getElementById('toast-box');
  if (!box) return;
  const el = document.createElement('div');
  el.className = `px-4 py-2.5 rounded-xl shadow-lg text-xs font-medium text-white max-w-md ${
    isError ? 'bg-rose-700' : 'bg-slate-900'
  }`;
  el.textContent = msg;
  box.appendChild(el);
  setTimeout(() => el.remove(), 3800);
}

function openModal(id) {
  const el = document.getElementById(id);
  if (!el) return;
  el.classList.remove('hidden');
  el.classList.add('flex');
}

function closeModal(id) {
  const el = document.getElementById(id);
  if (!el) return;
  el.classList.add('hidden');
  el.classList.remove('flex');
  if (id === 'confirm-modal') {
    state.confirmCallback = null;
  } else if (id === 'credential-editor-modal') {
    resetSecretInputs('ce');
  } else if (id === 'credential-rotate-modal') {
    resetSecretInputs('cr');
  } else if (id === 'ws-resource-bind-modal') {
    clearTimeout(_wrbPreviewTimer);
    _wrbPreviewTimer = null;
    _wrbPreviewSeq++;
  } else if (id === 'create-workspace-modal') {
    state.cwSourceDraftId = null;
    renderCwSourceDraftBanner();
    ['cw-ext-cred', 'cw-pds-cred'].forEach(cid => {
      const inp = document.getElementById(cid);
      if (inp) {
        inp.value = '';
        syncCredInputType(inp);
      }
    });
  } else if (id === 'ws-file-preview-modal') {
    closeQuickFilePreview();
  } else if (id === 'patch-workspace-modal') {
    state.patchCtxFeatures = [];
    state.patchInitialContextManifestJson = '';
    state.patchInitialReanchorDeltaBytes = 131072;
    state.patchInitialReanchorKbText = '';
    state.patchInitialTier0Text = '';
    state.patchInitialTier0List = [];
    state.patchInitialTier2Text = '';
    state.patchInitialTier2List = [];
    const listEl = document.getElementById('pm-ctx-features-list');
    if (listEl) listEl.innerHTML = '';
    const detailsEl = document.getElementById('pm-ctx-manifest-details');
    if (detailsEl) detailsEl.open = false;
    const inp = document.getElementById('pm-pds-cred');
    if (inp) {
      inp.value = '';
      syncCredInputType(inp);
    }
  } else if (id === 'harvest-audit-modal') {
    const prevWsId = state.wsHarvestAuditModalWsId;
    state.wsHarvestAuditModalWsId = null;
    if (prevWsId) delete state.wsHarvestAuditErrorToast[prevWsId];
    const bodyEl = document.getElementById('harvest-audit-modal-body');
    if (bodyEl?.dataset) {
      bodyEl.dataset.wsId = '';
      delete bodyEl.dataset.defaultCommit;
    }
  }
  draftsMod?.cleanupModal?.(id);
}

function openConfirm({
  title = '确认操作',
  sub = '请确认以下操作',
  message = '',
  target = '',
  confirmText = '确认',
  danger = true,
  onConfirm,
}) {
  const titleEl = document.getElementById('confirm-modal-title');
  const subEl = document.getElementById('confirm-modal-sub');
  const msgEl = document.getElementById('confirm-modal-msg');
  const targetEl = document.getElementById('confirm-modal-target');
  const okBtn = document.getElementById('confirm-modal-ok');
  if (titleEl) titleEl.textContent = title;
  if (subEl) subEl.textContent = sub;
  if (msgEl) msgEl.textContent = message;
  if (targetEl) {
    targetEl.textContent = target;
    targetEl.classList.toggle('hidden', !target);
  }
  if (okBtn) {
    okBtn.textContent = confirmText;
    okBtn.className = danger
      ? 'px-4 py-2 rounded-lg bg-rose-600 text-white font-semibold hover:bg-rose-700'
      : 'px-4 py-2 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700';
  }
  state.confirmCallback = typeof onConfirm === 'function' ? onConfirm : null;
  openModal('confirm-modal');
}

function getWorkspaceBlockedDetail(ws) {
  if (!ws) return '';
  return String(
    ws.blocked_reason ||
      ws.failure_reason ||
      ws.error_summary ||
      ws.last_error ||
      ''
  ).trim();
}

const SAMPLE_DRY_FILES = [
  { path: '.taskflow/context.json' },
  { path: 'artifacts/output.txt' },
  { path: 'tmp/cache.dat' },
  { path: 'docs/design.md' },
  { path: 'src/lib.rs' },
  { path: 'outcomes/report.json' },
  { path: 'target/debug/tmp.bin' },
  { path: 'build/scratch.tmp' },
];

function splitCsv(str) {
  return String(str || '')
    .split(/[,，]/)
    .map(s => s.trim())
    .filter(Boolean);
}

function globToRx(glob) {
  let rx = '^';
  for (let i = 0; i < glob.length; i += 1) {
    const ch = glob[i];
    if (ch === '*') {
      if (glob[i + 1] === '*') {
        rx += glob[i + 2] === '/' ? '(?:.*/)?' : '.*';
        if (glob[i + 2] === '/') i += 2;
        else i += 1;
      } else {
        rx += '[^/]*';
      }
    } else if (ch === '?') {
      rx += '[^/]';
    } else if ('\\^$.|+()[]{}'.includes(ch)) {
      rx += `\\${ch}`;
    } else {
      rx += ch;
    }
  }
  return new RegExp(`${rx}$`);
}

function evalNodeCompat(node, req) {
  const errs = [];
  if (node.admin_status !== 'ONLINE' || node.health_status !== 'HEALTHY') {
    errs.push(`节点不可调度 (${node.admin_status}/${node.health_status})`);
  }
  if ((node.available_slots ?? 0) < (req.required_slots || 1)) {
    errs.push(`空闲槽位不足 (${node.available_slots}/${req.required_slots})`);
  }
  if (typeof node.disk_free_mb === 'number' && node.disk_free_mb < (req.disk_quota_mb || 0)) {
    errs.push(`剩余磁盘不足 (${node.disk_free_mb}MB)`);
  }
  const caps = (node.capability_tags || []).map(x => String(x).toLowerCase());
  const miss = (req.affinity_tags || []).filter(t => !caps.includes(String(t).toLowerCase()));
  if (miss.length) errs.push(`缺少标签 ${miss.join(', ')}`);
  return errs;
}

function parseWorkspaceMarkdown(filename, raw) {
  const text = String(raw || '').replace(/\r\n/g, '\n');
  const fm = {};
  let body = text;
  const fmM = text.match(/^---\n([\s\S]*?)\n---\n?([\s\S]*)$/);
  if (fmM) {
    body = fmM[2] || '';
    let arrKey = null;
    for (const ln of fmM[1].split('\n')) {
      const im = ln.match(/^\s*-\s+(.+?)\s*$/);
      if (im && arrKey) {
        fm[arrKey].push(im[1].replace(/^['"]|['"]$/g, '').trim());
        continue;
      }
      arrKey = null;
      const kv = ln.match(/^([A-Za-z0-9_]+)\s*:\s*(.*)$/);
      if (!kv) continue;
      const k = kv[1].trim();
      const v = kv[2].trim();
      if (!v) {
        fm[k] = [];
        arrKey = k;
      } else if (v.startsWith('[') && v.endsWith(']')) {
        fm[k] = v
          .slice(1, -1)
          .split(',')
          .map(s => s.trim().replace(/^['"]|['"]$/g, ''))
          .filter(Boolean);
      } else {
        fm[k] = v.replace(/^['"]|['"]$/g, '');
      }
    }
  }
  const lines = body.split('\n');
  const h1 = lines
    .find(l => /^#\s+/.test(l))
    ?.replace(/^#\s+/, '')
    .trim();
  const baseName = filename.replace(/\.(md|markdown)$/i, '').replace(/[_-]+/g, ' ').trim();
  let goalTxt = '';
  const allowHints = [];
  let cmd = '';
  const steps = [];
  let sec = '';
  let inCode = false;
  let lang = '';
  let codeBuf = [];
  const para = [];
  for (const ln of lines) {
    const fs = ln.match(/^```(\w*)/);
    if (fs) {
      if (!inCode) {
        inCode = true;
        lang = (fs[1] || '').toLowerCase();
        codeBuf = [];
      } else {
        inCode = false;
        if (!cmd && ['bash', 'sh', 'shell'].includes(lang)) {
          cmd = codeBuf
            .map(x => x.trim())
            .filter(x => x && !x.startsWith('#'))
            .join(' && ');
        }
      }
      continue;
    }
    if (inCode) {
      codeBuf.push(ln);
      continue;
    }
    const h2 = ln.match(/^##+\s+(.+)/);
    if (h2) {
      sec = h2[1].trim().toLowerCase();
      continue;
    }
    if (/^#\s+/.test(ln)) continue;
    const tr = ln.trim();
    if (!tr) continue;
    if (/目标|goal|objective|背景|概述/.test(sec) && goalTxt.length < 220) {
      goalTxt += (goalTxt ? ' ' : '') + tr.replace(/^[-*]\s+/, '');
    } else if (/产物|保留|deliverable|artifact/.test(sec)) {
      allowHints.push(...[...tr.matchAll(/`([^`]+)`/g)].map(m => m[1].trim()));
    } else if (/任务|步骤|执行|task|step/.test(sec)) {
      const sm = tr.match(/^(?:- \[[ xX]?\]|[-*]|\d+\.)\s+(.+)$/);
      if (sm) steps.push(sm[1].replace(/`/g, '').trim());
    } else if (!sec && para.length < 3 && !tr.startsWith('>')) {
      para.push(tr);
    }
  }
  const toList = v => (Array.isArray(v) ? v : splitCsv(v));
  return {
    name: fm.name || fm.title || h1 || baseName,
    workspace_id: fm.workspace_id || '',
    owner_group: fm.owner_group || '',
    priority: /^(P0|P1|P2|P3)$/i.test(fm.priority || '') ? fm.priority.toUpperCase() : '',
    common_goal: fm.common_goal || fm.goal || goalTxt || para.join(' ').slice(0, 220),
    git_repo_url: fm.git_repo_url || fm.repo_url || '',
    base_ref: fm.base_ref || '',
    allow_globs: fm.allow_globs ? toList(fm.allow_globs) : allowHints,
    deny_globs: fm.deny_globs ? toList(fm.deny_globs) : [],
    affinity_tags: fm.affinity_tags ? toList(fm.affinity_tags) : [],
    required_slots: fm.required_slots ? Number(fm.required_slots) : null,
    disk_quota_mb: fm.disk_quota_mb ? Number(fm.disk_quota_mb) : null,
    timeout_policy: fm.timeout_policy || fm.default_input_timeout || '',
    allow_auto_plan_mutation:
      fm.allow_auto_plan_mutation !== undefined
        ? String(fm.allow_auto_plan_mutation).toLowerCase() === 'true'
        : null,
    initial_command: fm.initial_command || fm.exec_command || cmd,
    suggested_steps: steps,
  };
}

function ensureCwDocsAllowed() {
  const inp = document.getElementById('cw-allow-globs');
  if (!inp) return;
  const cur = splitCsv(inp.value);
  if (!cur.includes('docs/**')) inp.value = ['docs/**', ...cur].join(',');
}

function setCwGitSource(mode) {
  state.cwGitSource = mode === 'EXTERNAL' ? 'EXTERNAL' : 'BUILTIN_MANAGED';
  const isExt = state.cwGitSource === 'EXTERNAL';
  document.querySelectorAll('[data-cw-git]').forEach(btn => {
    const active = btn.dataset.cwGit === state.cwGitSource;
    btn.classList.toggle('active', active);
    btn.classList.toggle('text-slate-600', !active);
  });
  document.getElementById('ws-ext-git-fields')?.classList.toggle('hidden', !isExt);
  document.getElementById('cw-md-ext-note')?.classList.toggle('hidden', !isExt);
  const extInput = document.getElementById('cw-ext-url');
  if (extInput) extInput.required = isExt;
  const hint = document.getElementById('cw-git-hint');
  if (hint) {
    hint.textContent = isExt
      ? '节点将从外部 Git 克隆并推送分支'
      : '由内置仓库托管上下文与代码（main）';
  }
  updateCreateDefaultsUI();
}

function attachSupplementalMd(filename, text) {
  const parsed = parseWorkspaceMarkdown(filename, text);
  const rec = { filename, targetPath: `docs/${filename}`, content: text, parsed };
  const idx = state.cwSeedFiles.findIndex(x => x.filename === filename);
  if (idx >= 0) state.cwSeedFiles[idx] = rec;
  else state.cwSeedFiles.push(rec);
  ensureCwDocsAllowed();

  // Non-destructive: only pre-fill Name / Goal when currently blank.
  const filled = [];
  const nameEl = document.getElementById('cw-name');
  const goalEl = document.getElementById('cw-goal');
  if (nameEl && !nameEl.value.trim() && parsed.name) {
    nameEl.value = parsed.name;
    filled.push('名称');
  }
  if (goalEl && !goalEl.value.trim() && parsed.common_goal) {
    goalEl.value = parsed.common_goal;
    filled.push('目标');
  }

  const msg = filled.length
    ? `已附加补充文档 ${filename}，并补全空白的 ${filled.join('、')}（未改动其他配置）`
    : `已附加补充文档 ${filename}（未覆盖已有输入；可点击「应用到表单」提取文档信息）`;
  state.cwLastExtract = msg;
  updateCreateDefaultsUI();
  renderCwMdList();
  toast(msg);
}

function applyMdRecordToForm(idx) {
  const rec = state.cwSeedFiles[idx];
  if (!rec) return;
  const p = rec.parsed || parseWorkspaceMarkdown(rec.filename, rec.content);
  const got = [];
  if (p.name) {
    document.getElementById('cw-name').value = p.name;
    got.push('名称');
  }
  if (p.common_goal) {
    document.getElementById('cw-goal').value = p.common_goal;
    got.push('目标');
  }
  if (p.workspace_id) {
    document.getElementById('cw-id').value = p.workspace_id;
    got.push('ID');
  }
  if (p.owner_group) document.getElementById('cw-group').value = p.owner_group;
  if (p.priority) {
    document.getElementById('cw-prio').value = p.priority;
    got.push(p.priority);
  }
  if (p.git_repo_url) {
    setCwGitSource('EXTERNAL');
    document.getElementById('cw-ext-url').value = p.git_repo_url;
    if (p.base_ref) document.getElementById('cw-ext-branch').value = p.base_ref;
    got.push('Git 源');
  }
  const mergedAllow = [
    ...new Set([
      'docs/**',
      ...(p.allow_globs.length ? p.allow_globs : splitCsv(document.getElementById('cw-allow-globs').value)),
    ]),
  ];
  document.getElementById('cw-allow-globs').value = mergedAllow.join(',');
  if (p.allow_globs.length) {
    document.getElementById('cw-ret-mode').value = 'GOAL_DECLARED_FILES';
    got.push(`${p.allow_globs.length} 条产物规则`);
  }
  if (p.deny_globs.length) document.getElementById('cw-deny-globs').value = p.deny_globs.join(',');
  if (p.affinity_tags.length) document.getElementById('cw-tags').value = p.affinity_tags.join(',');
  if (p.required_slots) document.getElementById('cw-slots').value = String(p.required_slots);
  if (p.disk_quota_mb) document.getElementById('cw-disk').value = String(p.disk_quota_mb);
  if (/^(KEEP_WAITING|AUTO_SELECT_DEFAULT|PAUSE_AND_UNBIND)$/i.test(p.timeout_policy)) {
    const tp = p.timeout_policy.toUpperCase();
    document.getElementById('cw-timeout-policy').value = tp;
    document.getElementById('cw-timeout-secs-wrap')?.classList.toggle('hidden', tp === 'KEEP_WAITING');
  }
  if (p.allow_auto_plan_mutation !== null) {
    document.getElementById('cw-auto-plan').checked = p.allow_auto_plan_mutation;
  }
  if (p.initial_command) {
    document.getElementById('cw-cmd').value = p.initial_command;
    got.push('初始命令');
  }
  state.cwSuggestedSteps = p.suggested_steps || [];
  state.cwLastExtract = `已从 ${rec.filename} 应用到表单：${got.join('、') || '补充说明'}`;
  updateCreateDefaultsUI();
  renderCwMdList();
  toast(state.cwLastExtract);
}

const MAX_MD_FILES_PER_BATCH = 32;
const MAX_MD_FILE_BYTES = 512 * 1024;
const MAX_MD_TOTAL_BYTES = 2 * 1024 * 1024;

function validateMdUploadFiles(files) {
  const valid = [...(files || [])].filter(
    f => /\.(md|markdown)$/i.test(f.name) || (f.type || '').includes('markdown')
  );
  if (!valid.length) {
    toast('请选择 .md 或 .markdown 文件', true);
    return null;
  }
  if (valid.length > MAX_MD_FILES_PER_BATCH) {
    toast(`单次最多上传 ${MAX_MD_FILES_PER_BATCH} 份 .md 文档`, true);
    return null;
  }
  let total = 0;
  for (const f of valid) {
    if (f.size > MAX_MD_FILE_BYTES) {
      toast(`文件 ${f.name} 超过单文件 512 KiB 上限`, true);
      return null;
    }
    total += f.size;
  }
  if (total > MAX_MD_TOTAL_BYTES) {
    toast('单次上传的 .md 文件总大小超过 2 MiB 上限', true);
    return null;
  }
  return valid;
}

function getCwMdRetentionWarning() {
  if (!state.cwSeedFiles.length || state.cwGitSource !== 'BUILTIN_MANAGED') return '';
  const retMode = document.getElementById('cw-ret-mode')?.value || 'GOAL_DECLARED_FILES';
  if (retMode === 'CONTEXT_ONLY') {
    return '注意：当前保留策略为仅保留上下文，首次检查点清理会清除补充文档；建议改为白名单保留。';
  }
  const allow = splitCsv(document.getElementById('cw-allow-globs')?.value).map(globToRx);
  const deny = splitCsv(document.getElementById('cw-deny-globs')?.value).map(globToRx);
  const dropped = state.cwSeedFiles
    .map(f => f.targetPath)
    .filter(p => deny.some(r => r.test(p)) || !allow.some(r => r.test(p)));
  if (dropped.length) {
    return `注意：${dropped.join(', ')} 未命中保留白名单，将在首次检查点净化时被清除。`;
  }
  return '';
}

function renderCwMdList() {
  const wrap = document.getElementById('cw-md-loaded-wrap');
  const clearBtn = document.getElementById('cw-md-clear-btn');
  if (!wrap) return;
  if (!state.cwSeedFiles.length) {
    wrap.classList.add('hidden');
    clearBtn?.classList.add('hidden');
    return;
  }
  wrap.classList.remove('hidden');
  clearBtn?.classList.remove('hidden');
  const warnText = getCwMdRetentionWarning();
  const sumEl = document.getElementById('cw-md-summary');
  if (sumEl) {
    sumEl.innerHTML = `
      <span class="px-2 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-semibold">
        已附加 ${state.cwSeedFiles.length} 份补充 .md${state.cwGitSource === 'BUILTIN_MANAGED' ? '（创建时写入 seed_files）' : ''}
      </span>
      ${
        state.cwSuggestedSteps.length
          ? `<button type="button" id="cw-apply-step-btn" class="px-2 py-0.5 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 text-[11px] font-medium hover:bg-indigo-100">识别到 ${state.cwSuggestedSteps.length} 个步骤 · 填入初始任务</button>`
          : ''
      }
      ${
        warnText
          ? `<div id="cw-md-ret-warn" class="w-full text-[11px] text-amber-800 bg-amber-50 border border-amber-200 rounded-lg px-2.5 py-1">${esc(warnText)}</div>`
          : '<div id="cw-md-ret-warn" class="hidden"></div>'
      }
    `;
    document.getElementById('cw-apply-step-btn')?.addEventListener('click', () => {
      document.getElementById('cw-item-name').value = state.cwSuggestedSteps[0].slice(0, 40);
      if (!document.getElementById('cw-cmd').value.trim()) {
        document.getElementById('cw-cmd').value = `echo "step: ${state.cwSuggestedSteps[0].replace(/"/g, '')}"`;
      }
      updateCreateDefaultsUI();
    });
  }
  const listEl = document.getElementById('cw-md-list');
  if (!listEl) return;
  listEl.innerHTML = state.cwSeedFiles
    .map(
      (f, i) => `
    <div class="flex flex-wrap items-center gap-1.5 px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white text-[11px]">
      <span class="px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold">MD</span>
      <span class="font-semibold text-slate-800">${esc(f.filename)}</span>
      <span class="text-slate-400">→</span>
      <input type="text" data-md-path="${i}" value="${esc(f.targetPath)}" class="flex-1 min-w-[140px] px-2 py-0.5 border border-slate-200 rounded font-mono text-[11px]" />
      <button type="button" data-md-apply="${i}" class="px-2 py-0.5 rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 font-medium" title="从该文档提取名称、目标及可选配置填入当前表单">应用到表单</button>
      <button type="button" data-md-prev="${i}" class="px-2 py-0.5 rounded border border-slate-200 hover:bg-slate-50">预览</button>
      <button type="button" data-md-del="${i}" class="px-2 py-0.5 rounded border border-rose-200 text-rose-600 hover:bg-rose-50">移除</button>
    </div>
  `
    )
    .join('');
  listEl.querySelectorAll('[data-md-path]').forEach(inp =>
    inp.addEventListener('input', () => {
      const idx = Number(inp.dataset.mdPath);
      if (state.cwSeedFiles[idx]) {
        state.cwSeedFiles[idx].targetPath = inp.value.trim() || `docs/${state.cwSeedFiles[idx].filename}`;
        updateCwMdRetentionWarnOnly();
      }
    })
  );
  listEl.querySelectorAll('[data-md-apply]').forEach(b =>
    b.addEventListener('click', () => applyMdRecordToForm(Number(b.dataset.mdApply)))
  );
  listEl.querySelectorAll('[data-md-prev]').forEach(b =>
    b.addEventListener('click', () => {
      const f = state.cwSeedFiles[Number(b.dataset.mdPrev)];
      if (f) openMdPreview(f.targetPath, f.content);
    })
  );
  listEl.querySelectorAll('[data-md-del]').forEach(b =>
    b.addEventListener('click', () => {
      state.cwSeedFiles.splice(Number(b.dataset.mdDel), 1);
      updateCreateDefaultsUI();
      renderCwMdList();
    })
  );
}

function updateCwMdRetentionWarnOnly() {
  const warnEl = document.getElementById('cw-md-ret-warn');
  if (!warnEl) return;
  const txt = getCwMdRetentionWarning();
  if (txt) {
    warnEl.className =
      'w-full text-[11px] text-amber-800 bg-amber-50 border border-amber-200 rounded-lg px-2.5 py-1';
    warnEl.textContent = txt;
  } else {
    warnEl.className = 'hidden';
    warnEl.textContent = '';
  }
}

async function handleCreateMdFiles(files) {
  const valid = validateMdUploadFiles(files);
  if (!valid) return;
  for (const file of valid) {
    const text = await file.text();
    attachSupplementalMd(file.name, text);
  }
}

function updateCreateDefaultsUI() {
  const sel = document.getElementById('new-ws-node-select');
  const prioEl = document.getElementById('cw-prio');
  const slotsEl = document.getElementById('cw-slots');
  const diskEl = document.getElementById('cw-disk');
  const tagsEl = document.getElementById('cw-tags');
  const retModeEl = document.getElementById('cw-ret-mode');
  const allowEl = document.getElementById('cw-allow-globs');
  const timeoutEl = document.getElementById('cw-timeout-policy');
  const cmdEl = document.getElementById('cw-cmd');
  const stripEl = document.getElementById('cw-defaults-strip');
  if (!stripEl || !sel) return;

  const prio = prioEl?.value || 'P1';
  const slots = Number(slotsEl?.value || 1);
  const disk = Number(diskEl?.value || 2048);
  const tags = splitCsv(tagsEl?.value);
  const retMode = retModeEl?.value || 'GOAL_DECLARED_FILES';
  const globs = allowEl?.value.trim() || '';
  const timeoutPol = timeoutEl?.value || 'KEEP_WAITING';

  const msgEl = document.getElementById('cw-node-compat');
  if (msgEl) {
    if (sel.value) {
      const n = state.nodes.find(x => x.node_id === sel.value);
      const errs = n ? evalNodeCompat(n, { required_slots: slots, disk_quota_mb: disk, affinity_tags: tags }) : [];
      msgEl.innerHTML = errs.length
        ? `<span class="text-rose-600 font-semibold">不匹配：${esc(errs.join('；'))}</span>`
        : `<span class="text-emerald-700 font-semibold">节点 ${esc(sel.value)} 资源与标签兼容</span>`;
    } else {
      msgEl.textContent = '';
    }
  }

  const nodeLbl = sel.value ? `初始派发 ${sel.value}` : '自动调度';
  const retLbl = retMode === 'CONTEXT_ONLY' ? '仅保留上下文' : `保留 ${globs || '白名单产物'}`;
  const toLbl = timeoutPol === 'KEEP_WAITING' ? '持续等待人工输入' : timeoutPol;
  const mdSuffix = state.cwSeedFiles.length ? ` · 含 ${state.cwSeedFiles.length} 份补充 .md` : '';
  stripEl.textContent = `默认策略：${nodeLbl} · ${prio} · ${retLbl} · ${toLbl} · ${slots} 槽位 / ${(
    disk / 1024
  ).toFixed(disk >= 1024 ? 0 : 1)}GB${mdSuffix}`;

  const isDecl = retMode === 'GOAL_DECLARED_FILES';
  document.getElementById('cw-allow-wrap')?.classList.toggle('hidden', !isDecl);
  document.getElementById('cw-ret-extra')?.classList.toggle('hidden', !isDecl);
  if (state.cwDryRunOpen) renderCwDryRun();

  const hasCmd = Boolean(cmdEl?.value.trim());
  const cwDriver = document.getElementById('cw-driver-mode')?.value || 'PTY_CONSOLE';
  const isAcpCw = cwDriver === 'ACP_AGENT';
  document.getElementById('cw-acp-fields')?.classList.toggle('hidden', !isAcpCw);
  if (cmdEl) {
    cmdEl.placeholder = isAcpCw
      ? '首轮提示词（可选；留空创建后直接进入交互）'
      : '例如：python3 agent_runner.py --workspace  或留空先建立空工作区';
  }
  const acpProfSel = document.getElementById('cw-acp-profile');
  if (acpProfSel && state.clusterProfiles.length) {
    const prevProf = acpProfSel.value || 'agy';
    const opts = state.clusterProfiles
      .filter(v => v?.profile?.id)
      .map(v => {
        const p = v.profile;
        const ver = p.version ? ` v${p.version}` : '';
        const avail = p.available ? '' : ' [不可用]';
        return `<option value="${esc(p.id)}" ${p.available ? '' : 'disabled'}>${esc(p.id)}${esc(ver)}${avail}</option>`;
      });
    if (opts.length) {
      acpProfSel.innerHTML = opts.join('');
      if ([...acpProfSel.options].some(o => o.value === prevProf && !o.disabled)) {
        acpProfSel.value = prevProf;
      }
    }
  }
  document.getElementById('cw-cmd-extra')?.classList.toggle('hidden', !hasCmd);
  const submitBtn = document.getElementById('cw-submit-btn');
  if (submitBtn && !state.cwSubmitting) {
    submitBtn.textContent = hasCmd ? '创建工作区并添加初始任务' : '创建工作区';
  }
  updateCwMdRetentionWarnOnly();
}

function renderCwDryRun() {
  const tbody = document.getElementById('cw-dryrun-tbody');
  if (!tbody) return;
  const retMode = document.getElementById('cw-ret-mode')?.value || 'GOAL_DECLARED_FILES';
  const allow = splitCsv(document.getElementById('cw-allow-globs')?.value);
  const deny = splitCsv(document.getElementById('cw-deny-globs')?.value);
  tbody.innerHTML = SAMPLE_DRY_FILES.map(f => {
    let keep = false;
    let rule = '';
    if (f.path.startsWith('.taskflow/')) {
      keep = true;
      rule = '.taskflow 系统保留';
    } else if (f.path === 'tmp' || f.path.startsWith('tmp/')) {
      keep = true;
      rule = '节点本地 tmp/ 持久化（不同步 Git）';
    } else {
      const hd = deny.find(d => globToRx(d).test(f.path));
      if (hd) {
        keep = false;
        rule = `排除规则：${hd}`;
      } else if (f.path.startsWith('artifacts/')) {
        keep = true;
        rule = '默认成果目录';
      } else if (retMode === 'CONTEXT_ONLY') {
        keep = false;
        rule = '仅上下文清理';
      } else {
        const ha = allow.find(a => globToRx(a).test(f.path));
        if (ha) {
          keep = true;
          rule = `命中白名单：${ha}`;
        } else {
          keep = false;
          rule = '未命中白名单';
        }
      }
    }
    return `
      <tr class="border-t border-slate-100">
        <td class="py-1.5 px-2.5 font-mono">${esc(f.path)}</td>
        <td class="py-1.5 px-2.5"><span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${keep ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-rose-50 text-rose-700 border-rose-200'}">${keep ? '保留' : '清除'}</span></td>
        <td class="py-1.5 px-2.5 text-slate-500">${esc(rule)}</td>
      </tr>
    `;
  }).join('');
}

function renderMdPreviewModal() {
  const rBtn = document.getElementById('md-preview-mode-rendered');
  const wBtn = document.getElementById('md-preview-mode-raw');
  const rEl = document.getElementById('md-preview-rendered');
  const bEl = document.getElementById('md-preview-body');
  const isRendered = state._mdPreviewMode !== 'raw';
  if (rBtn) {
    rBtn.classList.toggle('active', isRendered);
    rBtn.classList.toggle('text-slate-600', !isRendered);
  }
  if (wBtn) {
    wBtn.classList.toggle('active', !isRendered);
    wBtn.classList.toggle('text-slate-600', isRendered);
  }
  if (rEl) {
    rEl.classList.toggle('hidden', !isRendered);
    if (isRendered) {
      rEl.innerHTML = feRenderMarkdownSafe(state._mdPreviewRaw || '', state._mdPreviewOpts || undefined);
      if (state._mdPreviewOpts?.wsId) {
        hydrateWorkspaceInlineImages(rEl);
      }
    }
  }
  if (bEl) {
    bEl.classList.toggle('hidden', isRendered);
    bEl.textContent = state._mdPreviewRaw || '(文件内容为空或非 UTF-8)';
  }
}

function openMdPreview(title, content, mdOpts = null) {
  const tEl = document.getElementById('md-preview-title');
  if (tEl) tEl.textContent = title;
  state._mdPreviewRaw = content ?? '';
  state._mdPreviewOpts = mdOpts || null;
  state._mdPreviewMode = 'rendered';
  renderMdPreviewModal();
  openModal('md-preview-modal');
}

function renderDagSvgInto(boxEl, allItems) {
  if (!boxEl || !allItems || !allItems.length) return;
  const cols = [];
  const placed = new Map();
  const rem = [...allItems];
  while (rem.length) {
    const nxt = rem.filter(it => (it.depends_on || []).every(d => placed.has(d)));
    const batch = nxt.length ? nxt : [rem[0]];
    const col = cols.length;
    batch.forEach((it, row) => placed.set(it.item_id, { col, row, item: it }));
    cols.push(batch);
    for (const b of batch) {
      const ix = rem.indexOf(b);
      if (ix >= 0) rem.splice(ix, 1);
    }
  }
  const maxR = Math.max(1, ...cols.map(c => c.length));
  const bw = 152;
  const bh = 44;
  const gx = 38;
  const gy = 14;
  const W = Math.max(460, cols.length * (bw + gx) + 28);
  const H = maxR * (bh + gy) + 28;
  const edges = [];
  const nodes = [];
  const colorsByStatus = {
    COMPLETED: ['#ecfdf5', '#10b981'],
    RUNNING: ['#eef2ff', '#4f46e5'],
    AWAITING_INPUT: ['#f5f3ff', '#7c3aed'],
    FAILED: ['#fff1f2', '#e11d48'],
    PAUSED: ['#f1f5f9', '#64748b'],
    SESSION_IDLE: ['#ecfeff', '#0891b2'],
    READY: ['#f0f9ff', '#0284c7'],
    SKIPPED: ['#f8fafc', '#94a3b8'],
    PENDING: ['#f8fafc', '#cbd5e1'],
  };
  placed.forEach(({ col, row, item }) => {
    const x = 14 + col * (bw + gx);
    const y = 14 + row * (bh + gy);
    for (const dep of item.depends_on || []) {
      const p = placed.get(dep);
      if (!p) continue;
      const sx = 14 + p.col * (bw + gx) + bw;
      const sy = 14 + p.row * (bh + gy) + bh / 2;
      const tx = x;
      const ty = y + bh / 2;
      const mx = (sx + tx) / 2;
      edges.push(
        `<path d="M ${sx} ${sy} C ${mx} ${sy}, ${mx} ${ty}, ${tx} ${ty}" fill="none" stroke="#94a3b8" stroke-width="1.5" marker-end="url(#dag-arr)" />`
      );
    }
    const [fill, stroke] = colorsByStatus[item.status] || ['#f8fafc', '#cbd5e1'];
    nodes.push(
      `<g class="cursor-pointer" data-dag-scroll="${esc(item.item_id)}" transform="translate(${x},${y})"><rect width="${bw}" height="${bh}" rx="8" fill="${fill}" stroke="${stroke}" stroke-width="1.5" /><text x="8" y="17" font-size="10" font-weight="700" font-family="ui-monospace, monospace" fill="#334155">${esc(item.item_id)}</text><text x="8" y="33" font-size="11" font-weight="600" fill="#0f172a">${esc(String(item.name || '').slice(0, 14))}</text></g>`
    );
  });
  boxEl.innerHTML = `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}"><defs><marker id="dag-arr" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#94a3b8" /></marker></defs>${edges.join('')}${nodes.join('')}</svg>`;
}

function renderPatchDryRun() {
  const tbody = document.getElementById('pm-dryrun-tbody');
  if (!tbody) return;
  const retMode = document.getElementById('pm-ret-mode')?.value || 'CONTEXT_ONLY';
  const allow = splitCsv(document.getElementById('pm-allow')?.value);
  const deny = splitCsv(document.getElementById('pm-deny')?.value);
  const custom = document.getElementById('pm-test-path')?.value.trim();
  const list = custom ? [{ path: custom }, ...SAMPLE_DRY_FILES] : SAMPLE_DRY_FILES;
  tbody.innerHTML = list.map(f => {
    let keep = false;
    let rule = '';
    if (f.path.startsWith('.taskflow/') || f.path === '.taskflow') {
      keep = true;
      rule = '系统核心保留';
    } else if (f.path === 'tmp' || f.path.startsWith('tmp/')) {
      keep = true;
      rule = '节点本地持久化';
    } else {
      const hd = deny.find(d => globToRx(d).test(f.path));
      if (hd) {
        keep = false;
        rule = `排除规则：${hd}`;
      } else if (f.path.startsWith('artifacts/')) {
        keep = true;
        rule = '默认成果目录';
      } else if (retMode === 'CONTEXT_ONLY') {
        keep = false;
        rule = '仅上下文清理';
      } else {
        const ha = allow.find(a => globToRx(a).test(f.path));
        if (ha) {
          keep = true;
          rule = `命中白名单：${ha}`;
        } else {
          keep = false;
          rule = '未命中白名单';
        }
      }
    }
    return `
      <tr class="border-t border-slate-100">
        <td class="py-1.5 px-2.5 font-mono">${esc(f.path)}</td>
        <td class="py-1.5 px-2.5"><span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${keep ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-rose-50 text-rose-700 border-rose-200'}">${keep ? '保留' : '清除'}</span></td>
        <td class="py-1.5 px-2.5 text-slate-500">${esc(rule)}</td>
      </tr>
    `;
  }).join('');
}

function readProcessDataStoreForm(prefix, existingConfig = null) {
  const enabled = Boolean(document.getElementById(`${prefix}-pds-enabled`)?.checked);
  if (!enabled) {
    return { enabled: false };
  }
  const url = (document.getElementById(`${prefix}-pds-url`)?.value || '').trim();
  const baseEl = document.getElementById(`${prefix}-pds-base-ref`);
  const preserveBranch = Boolean(baseEl?.disabled && existingConfig?.enabled);
  const baseRef = preserveBranch
    ? (existingConfig?.base_ref || 'main').trim() || 'main'
    : (baseEl?.value || 'main').trim() || 'main';
  const preservedWorkBranch = preserveBranch
    ? (existingConfig?.work_branch || '').trim() || undefined
    : undefined;
  const credInput = (document.getElementById(`${prefix}-pds-cred`)?.value || '').trim();
  const credRef = credInput || existingConfig?.credential_ref || undefined;
  const syncPolicy = document.getElementById(`${prefix}-pds-policy`)?.value || 'AUTO_COMMIT_PUSH';
  const diskMb = Math.max(0, Number(document.getElementById(`${prefix}-pds-disk`)?.value || 0) || 0);
  const cloneDepthVal = Math.max(0, Number(document.getElementById(`${prefix}-pds-clone-depth`)?.value || 0) || 0);
  const cloneDepth = cloneDepthVal > 0 ? cloneDepthVal : undefined;
  const tags = splitCsv(document.getElementById(`${prefix}-pds-tags`)?.value);
  return {
    enabled: true,
    git_repo_url: url,
    base_ref: baseRef,
    ...(preservedWorkBranch ? { work_branch: preservedWorkBranch } : {}),
    ...(credRef ? { credential_ref: credRef } : {}),
    sync_policy: syncPolicy,
    required_disk_mb: diskMb,
    ...(cloneDepth ? { clone_depth: cloneDepth } : {}),
    storage_tags: tags,
  };
}

function populateProcessDataStoreForm(prefix, pds, liveBranch = '', opts = {}) {
  const { branchLocked = false } = opts;
  const enabled = Boolean(pds && pds.enabled);
  const chk = document.getElementById(`${prefix}-pds-enabled`);
  if (chk) chk.checked = enabled;
  document.getElementById(`${prefix}-pds-fields`)?.classList.toggle('hidden', !enabled);
  const urlEl = document.getElementById(`${prefix}-pds-url`);
  if (urlEl) urlEl.value = pds?.git_repo_url || '';
  const legacyWorkBranch = (pds?.work_branch || '').trim();
  const cleanLive = (liveBranch || '').trim();
  const cleanBase = (pds?.base_ref || '').trim();
  let effectiveBranch = cleanBase || cleanLive || 'main';
  if (legacyWorkBranch && !legacyWorkBranch.startsWith('taskflow/')) {
    effectiveBranch = legacyWorkBranch;
  } else if (legacyWorkBranch.startsWith('taskflow/')) {
    effectiveBranch = (cleanLive && !cleanLive.startsWith('taskflow/') ? cleanLive : '') || cleanBase || 'main';
  }
  const baseEl = document.getElementById(`${prefix}-pds-base-ref`);
  if (baseEl) {
    baseEl.value = effectiveBranch;
    baseEl.disabled = Boolean(branchLocked);
  }
  const noteEl = document.getElementById(`${prefix}-pds-legacy-branch-note`);
  if (noteEl) {
    if (enabled && branchLocked) {
      noteEl.textContent = '工作区运行中或迁移中，暂不可修改 Git 分支（空闲或暂停后可调整）';
      noteEl.classList.remove('hidden');
    } else if (enabled && legacyWorkBranch) {
      noteEl.textContent = `检测到旧工作分支 ${legacyWorkBranch}，保存后将统一收口至此处填写的分支`;
      noteEl.classList.remove('hidden');
    } else {
      noteEl.textContent = '';
      noteEl.classList.add('hidden');
    }
  }
  if (prefix === 'pm') {
    const normBtn = document.getElementById('pm-pds-normalize-branch-btn');
    if (normBtn) {
      const showNorm = Boolean(enabled && !branchLocked && legacyWorkBranch.startsWith('taskflow/'));
      normBtn.classList.toggle('hidden', !showNorm);
      normBtn.disabled = false;
    }
  }
  const polEl = document.getElementById(`${prefix}-pds-policy`);
  if (polEl) polEl.value = pds?.sync_policy || 'AUTO_COMMIT_PUSH';
  const credEl = document.getElementById(`${prefix}-pds-cred`);
  if (credEl) {
    credEl.value = '';
    syncCredInputType(credEl);
  }
  const diskEl = document.getElementById(`${prefix}-pds-disk`);
  if (diskEl) diskEl.value = String(pds?.required_disk_mb ?? 0);
  const cloneEl = document.getElementById(`${prefix}-pds-clone-depth`);
  if (cloneEl) cloneEl.value = pds?.clone_depth ? String(pds.clone_depth) : '';
  const tagsEl = document.getElementById(`${prefix}-pds-tags`);
  if (tagsEl) tagsEl.value = (pds?.storage_tags || []).join(',');
}

const DEFAULT_TIER0_CHARTER_FILES = ['artifacts/product_spec_and_ui_invariants.md'];
const DEFAULT_TIER2_INDEX_FILES = [
  'README.md',
  'artifacts/delivery_status_and_release_checklist.md',
];
const MAX_MANIFEST_FILES_PER_TIER = 32;
const MAX_MANIFEST_FEATURE_ENTRIES = 64;
const MAX_MANIFEST_FEATURE_ITEMS = 16;
const MAX_MANIFEST_REANCHOR_TURNS = 4294967295;
const MAX_MANIFEST_REANCHOR_KB = 9007199254740;
const MANIFEST_CTRL_RE = /[\x00-\x1f\x7f-\x9f]/;

function unicodeCharLen(raw) {
  return Array.from(String(raw ?? '')).length;
}

function isSafeManifestString(raw) {
  const s = String(raw ?? '');
  if (MANIFEST_CTRL_RE.test(s)) return false;
  const trimmed = s.trim();
  return Boolean(trimmed) && unicodeCharLen(trimmed) <= 256;
}

function isSafeManifestRelPath(raw) {
  const s = String(raw ?? '');
  if (MANIFEST_CTRL_RE.test(s)) return false;
  const trimmed = s.trim();
  if (!trimmed || unicodeCharLen(trimmed) > 256) return false;
  const norm = trimmed.replace(/\\/g, '/');
  if (norm.startsWith('/') || Array.from(norm)[1] === ':') return false;
  if (norm.split('/').some(seg => seg === '..')) return false;
  return true;
}

function formatReanchorBytesAsKb(bytes) {
  const n = Number(bytes);
  if (!Number.isFinite(n) || n <= 0) return '0';
  if (n % 1024 === 0) return String(n / 1024);
  return String(Number((n / 1024).toFixed(3)));
}

function splitManifestLines(str) {
  return String(str || '')
    .split(/\r?\n/)
    .map(s => s.trim())
    .filter(Boolean);
}

function normalizeContextManifest(raw) {
  const src = raw && typeof raw === 'object' ? raw : null;
  const tier0 = Array.isArray(src?.tier0_charter_files)
    ? src.tier0_charter_files.map(s => String(s || '').trim()).filter(Boolean)
    : [...DEFAULT_TIER0_CHARTER_FILES];
  const tier2 = Array.isArray(src?.tier2_index_files)
    ? src.tier2_index_files.map(s => String(s || '').trim()).filter(Boolean)
    : [...DEFAULT_TIER2_INDEX_FILES];
  const rawTurns = Number(src?.reanchor_turn_interval);
  const reanchorTurns =
    src && src.reanchor_turn_interval != null && Number.isFinite(rawTurns) && rawTurns >= 0
      ? Math.floor(rawTurns)
      : 10;
  const rawBytes = Number(src?.reanchor_delta_bytes);
  const reanchorBytes =
    src && src.reanchor_delta_bytes != null && Number.isFinite(rawBytes) && rawBytes >= 0
      ? Math.floor(rawBytes)
      : 131072;
  const features = Array.isArray(src?.feature_context_map)
    ? src.feature_context_map.map(e => ({
        feature_key: String(e?.feature_key || '').trim(),
        match_keywords: Array.isArray(e?.match_keywords)
          ? e.match_keywords.map(s => String(s || '').trim()).filter(Boolean)
          : [],
        spec_files: Array.isArray(e?.spec_files)
          ? e.spec_files.map(s => String(s || '').trim()).filter(Boolean)
          : [],
        test_commands: Array.isArray(e?.test_commands)
          ? e.test_commands.map(s => String(s || '').trim()).filter(Boolean)
          : [],
      }))
    : [];
  return {
    tier0_charter_files: tier0,
    tier2_index_files: tier2,
    feature_context_map: features,
    reanchor_turn_interval: reanchorTurns,
    reanchor_delta_bytes: reanchorBytes,
  };
}

function contextManifestFeatureDraftRowsFromDom() {
  const listEl = document.getElementById('pm-ctx-features-list');
  const domRows = Array.from(listEl?.querySelectorAll?.('[data-ctx-feature-row]') || []);
  if (domRows.length > 0) {
    return domRows.map((row, idx) => {
      const prev = Array.isArray(state.patchCtxFeatures) ? state.patchCtxFeatures[idx] : null;
      const rawKw = String(row.querySelector('[data-ctx-field="match_keywords"]')?.value ?? '');
      const rawSp = String(row.querySelector('[data-ctx-field="spec_files"]')?.value ?? '');
      const kwPreserved =
        prev && typeof prev._origKwText === 'string' && rawKw === prev._origKwText;
      const spPreserved =
        prev && typeof prev._origSpecsText === 'string' && rawSp === prev._origSpecsText;
      return {
        feature_key: String(row.querySelector('[data-ctx-field="feature_key"]')?.value || ''),
        match_keywords: kwPreserved ? [...(prev._origKwList || [])] : splitCsv(rawKw),
        spec_files: spPreserved ? [...(prev._origSpecsList || [])] : splitCsv(rawSp),
        test_commands: splitManifestLines(
          row.querySelector('[data-ctx-field="test_commands"]')?.value
        ),
        ...(prev && typeof prev._origKwText === 'string'
          ? { _origKwText: prev._origKwText, _origKwList: [...(prev._origKwList || [])] }
          : {}),
        ...(prev && typeof prev._origSpecsText === 'string'
          ? { _origSpecsText: prev._origSpecsText, _origSpecsList: [...(prev._origSpecsList || [])] }
          : {}),
      };
    });
  }
  return (Array.isArray(state.patchCtxFeatures) ? state.patchCtxFeatures : []).map(r => ({
    feature_key: String(r?.feature_key || ''),
    match_keywords: Array.isArray(r?.match_keywords) ? [...r.match_keywords] : splitCsv(r?.match_keywords),
    spec_files: Array.isArray(r?.spec_files) ? [...r.spec_files] : splitCsv(r?.spec_files),
    test_commands: Array.isArray(r?.test_commands)
      ? [...r.test_commands]
      : splitManifestLines(r?.test_commands),
    ...(typeof r?._origKwText === 'string'
      ? { _origKwText: r._origKwText, _origKwList: [...(r._origKwList || [])] }
      : {}),
    ...(typeof r?._origSpecsText === 'string'
      ? { _origSpecsText: r._origSpecsText, _origSpecsList: [...(r._origSpecsList || [])] }
      : {}),
  }));
}

function renderContextManifestFeatureRows() {
  const listEl = document.getElementById('pm-ctx-features-list');
  if (!listEl) return;
  const rows = Array.isArray(state.patchCtxFeatures) ? state.patchCtxFeatures : [];
  if (!rows.length) {
    listEl.innerHTML =
      '<div class="text-[11px] text-slate-400 py-1.5">暂未配置特性上下文映射，点击右上角「+ 新增特性映射」添加。</div>';
    return;
  }
  listEl.innerHTML = rows
    .map(
      (entry, idx) => `
      <div data-ctx-feature-row="${idx}" class="p-2.5 rounded-lg border border-slate-200 bg-white space-y-2">
        <div class="flex items-center justify-between gap-2">
          <input data-ctx-idx="${idx}" data-ctx-field="feature_key" value="${esc(entry.feature_key)}" placeholder="feature_key（如 console-ui）" class="flex-1 min-w-0 px-2 py-1 border border-slate-200 rounded bg-slate-50/40 font-mono text-[11px]" />
          <button type="button" data-ctx-remove-feature="${idx}" class="px-2 py-1 rounded border border-rose-200 text-rose-700 hover:bg-rose-50 text-[11px] shrink-0">移除</button>
        </div>
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
          <div>
            <label class="block text-[10px] text-slate-500 mb-0.5">匹配关键词（逗号分隔）</label>
            <input data-ctx-idx="${idx}" data-ctx-field="match_keywords" value="${esc((entry.match_keywords || []).join(', '))}" placeholder="console, queue, sse" class="w-full px-2 py-1 border border-slate-200 rounded font-mono text-[11px]" />
          </div>
          <div>
            <label class="block text-[10px] text-slate-500 mb-0.5">参考文档相对路径（逗号分隔）</label>
            <input data-ctx-idx="${idx}" data-ctx-field="spec_files" value="${esc((entry.spec_files || []).join(', '))}" placeholder="artifacts/design_xxx.md" class="w-full px-2 py-1 border border-slate-200 rounded font-mono text-[11px]" />
          </div>
        </div>
        <div>
          <label class="block text-[10px] text-slate-500 mb-0.5">守卫测试命令（每行一条）</label>
          <textarea data-ctx-idx="${idx}" data-ctx-field="test_commands" rows="2" placeholder="node frontend/tests/run.mjs" class="w-full px-2 py-1 border border-slate-200 rounded font-mono text-[11px]">${esc((entry.test_commands || []).join('\n'))}</textarea>
        </div>
      </div>`
    )
    .join('');
}

function populateContextManifestForm(ws) {
  const norm = normalizeContextManifest(ws?.context_manifest);
  const tier0Text = norm.tier0_charter_files.join(', ');
  const tier0El = document.getElementById('pm-ctx-tier0');
  if (tier0El) tier0El.value = tier0Text;
  state.patchInitialTier0Text = tier0Text;
  state.patchInitialTier0List = [...norm.tier0_charter_files];

  const tier2Text = norm.tier2_index_files.join(', ');
  const tier2El = document.getElementById('pm-ctx-tier2');
  if (tier2El) tier2El.value = tier2Text;
  state.patchInitialTier2Text = tier2Text;
  state.patchInitialTier2List = [...norm.tier2_index_files];

  const turnsEl = document.getElementById('pm-ctx-reanchor-turns');
  if (turnsEl) turnsEl.value = String(norm.reanchor_turn_interval);
  const kbText = formatReanchorBytesAsKb(norm.reanchor_delta_bytes);
  const kbEl = document.getElementById('pm-ctx-reanchor-kb');
  if (kbEl) kbEl.value = kbText;
  state.patchInitialReanchorDeltaBytes = norm.reanchor_delta_bytes;
  state.patchInitialReanchorKbText = kbText;

  const verEl = document.getElementById('pm-ctx-meta-ver-badge');
  if (verEl) verEl.textContent = `v${Number(ws?.metadata_version || 1)}`;
  const detailsEl = document.getElementById('pm-ctx-manifest-details');
  if (detailsEl) detailsEl.open = false;
  state.patchCtxFeatures = norm.feature_context_map.map(e => ({
    feature_key: e.feature_key,
    match_keywords: [...e.match_keywords],
    spec_files: [...e.spec_files],
    test_commands: [...e.test_commands],
    _origKwText: e.match_keywords.join(', '),
    _origKwList: [...e.match_keywords],
    _origSpecsText: e.spec_files.join(', '),
    _origSpecsList: [...e.spec_files],
  }));
  renderContextManifestFeatureRows();
  return JSON.stringify(norm);
}

function readContextManifestForm() {
  const rawTier0Val = String(document.getElementById('pm-ctx-tier0')?.value ?? '');
  const tier0 =
    rawTier0Val === state.patchInitialTier0Text
      ? [...state.patchInitialTier0List]
      : splitCsv(rawTier0Val);
  const rawTier2Val = String(document.getElementById('pm-ctx-tier2')?.value ?? '');
  const tier2 =
    rawTier2Val === state.patchInitialTier2Text
      ? [...state.patchInitialTier2List]
      : splitCsv(rawTier2Val);
  if (tier0.length > MAX_MANIFEST_FILES_PER_TIER) {
    return {
      ok: false,
      error: `T0 核心宪法文档不能超过 ${MAX_MANIFEST_FILES_PER_TIER} 项`,
      focusId: 'pm-ctx-tier0',
    };
  }
  if (tier2.length > MAX_MANIFEST_FILES_PER_TIER) {
    return {
      ok: false,
      error: `T2 活跃记忆索引文档不能超过 ${MAX_MANIFEST_FILES_PER_TIER} 项`,
      focusId: 'pm-ctx-tier2',
    };
  }
  for (const p of tier0) {
    if (!isSafeManifestRelPath(p)) {
      return {
        ok: false,
        error: `T0 文档路径不合法或存在越界风险：${p}`,
        focusId: 'pm-ctx-tier0',
      };
    }
  }
  for (const p of tier2) {
    if (!isSafeManifestRelPath(p)) {
      return {
        ok: false,
        error: `T2 文档路径不合法或存在越界风险：${p}`,
        focusId: 'pm-ctx-tier2',
      };
    }
  }

  const rawTurnsStr = String(document.getElementById('pm-ctx-reanchor-turns')?.value ?? '').trim();
  const turns = rawTurnsStr ? Number(rawTurnsStr) : NaN;
  if (!rawTurnsStr || !Number.isInteger(turns) || turns < 0 || turns > MAX_MANIFEST_REANCHOR_TURNS) {
    return {
      ok: false,
      error: `重锚轮次间隔必须为 0 至 ${MAX_MANIFEST_REANCHOR_TURNS} 的整数`,
      focusId: 'pm-ctx-reanchor-turns',
    };
  }

  const rawKbStr = String(document.getElementById('pm-ctx-reanchor-kb')?.value ?? '').trim();
  if (!rawKbStr) {
    return {
      ok: false,
      error: '重锚日志增量阈值（KiB）不能为空，请填写 0 或正整数',
      focusId: 'pm-ctx-reanchor-kb',
    };
  }
  let reanchorDeltaBytes;
  if (rawKbStr === state.patchInitialReanchorKbText) {
    reanchorDeltaBytes = state.patchInitialReanchorDeltaBytes;
  } else {
    const kb = Number(rawKbStr);
    if (!Number.isInteger(kb) || kb < 0 || kb > MAX_MANIFEST_REANCHOR_KB) {
      return {
        ok: false,
        error: `重锚日志增量阈值（KiB）必须为 0 至 ${MAX_MANIFEST_REANCHOR_KB} 的整数`,
        focusId: 'pm-ctx-reanchor-kb',
      };
    }
    reanchorDeltaBytes = kb * 1024;
  }

  const rawRows = contextManifestFeatureDraftRowsFromDom();
  const featureContextMap = [];
  const seenKeys = new Set();
  for (const row of rawRows) {
    const key = String(row.feature_key || '').trim();
    const kws = (row.match_keywords || []).map(s => String(s || '').trim()).filter(Boolean);
    const specs = (row.spec_files || []).map(s => String(s || '').trim()).filter(Boolean);
    const cmds = (row.test_commands || []).map(s => String(s || '').trim()).filter(Boolean);
    if (!key && kws.length === 0 && specs.length === 0 && cmds.length === 0) {
      continue;
    }
    if (!key) {
      return { ok: false, error: '特性映射行中 feature_key 不能为空' };
    }
    if (!isSafeManifestString(key)) {
      return { ok: false, error: `特性标识格式非法或过长：${key}` };
    }
    const normKey = key.toLowerCase();
    if (seenKeys.has(normKey)) {
      return { ok: false, error: `特性映射存在重复 feature_key：${key}` };
    }
    seenKeys.add(normKey);
    if (
      kws.length > MAX_MANIFEST_FEATURE_ITEMS ||
      specs.length > MAX_MANIFEST_FEATURE_ITEMS ||
      cmds.length > MAX_MANIFEST_FEATURE_ITEMS
    ) {
      return {
        ok: false,
        error: `特性 ${key} 的关键词/文档/测试命令均不能超过 ${MAX_MANIFEST_FEATURE_ITEMS} 项`,
      };
    }
    for (const kw of kws) {
      if (!isSafeManifestString(kw)) {
        return { ok: false, error: `特性 ${key} 关键词格式非法或过长` };
      }
    }
    for (const sp of specs) {
      if (!isSafeManifestRelPath(sp)) {
        return { ok: false, error: `特性 ${key} 参考文档路径不合法或越界：${sp}` };
      }
    }
    for (const cmd of cmds) {
      if (!isSafeManifestString(cmd)) {
        return { ok: false, error: `特性 ${key} 测试命令格式非法或过长` };
      }
    }
    featureContextMap.push({
      feature_key: key,
      match_keywords: kws,
      spec_files: specs,
      test_commands: cmds,
    });
  }
  if (featureContextMap.length > MAX_MANIFEST_FEATURE_ENTRIES) {
    return {
      ok: false,
      error: `特性映射条目数不能超过 ${MAX_MANIFEST_FEATURE_ENTRIES} 项`,
    };
  }

  return {
    ok: true,
    manifest: {
      tier0_charter_files: tier0,
      tier2_index_files: tier2,
      feature_context_map: featureContextMap,
      reanchor_turn_interval: turns,
      reanchor_delta_bytes: reanchorDeltaBytes,
    },
  };
}

function openPatchWorkspaceModal(wsId) {
  const ws =
    state.wsDetail?.workspace?.workspace_id === wsId
      ? state.wsDetail.workspace
      : state.workspaces.find(w => w.workspace_id === wsId) ||
        state.allWorkspaces.find(w => w.workspace_id === wsId);
  if (!ws) return;
  state.patchWsId = wsId;
  document.getElementById('pm-title').textContent = `工作区设置 · ${ws.workspace_id}`;
  document.getElementById('pm-name').value = ws.name || '';
  const pmWorkDir = document.getElementById('pm-work-dir');
  if (pmWorkDir) {
    pmWorkDir.value = ws.work_dir || ws.workspace_id || '';
    const locked = Boolean(ws.assigned_node_id || ws.status === 'MIGRATING');
    pmWorkDir.disabled = locked;
    const hintEl = document.getElementById('pm-work-dir-hint');
    if (hintEl) {
      hintEl.textContent = locked
        ? `工作区已绑定或迁移中，目录已锁定：workspaces/${ws.work_dir || ws.workspace_id}`
        : `未绑定前可修改目录名；实际路径 <workspace_root>/workspaces/${ws.work_dir || ws.workspace_id}。`;
    }
  }
  document.getElementById('pm-prio').value = ws.priority || 'P1';
  document.getElementById('pm-goal').value = ws.common_goal || '';
  document.getElementById('pm-tags').value = (ws.affinity_tags || []).join(',');
  const pmKwEl = document.getElementById('pm-routing-keywords');
  if (pmKwEl) pmKwEl.value = (ws.routing_keywords || []).join(',');
  const rp = ws.retention_policy || { mode: 'CONTEXT_ONLY' };
  document.getElementById('pm-ret-mode').value = rp.mode || 'CONTEXT_ONLY';
  document.getElementById('pm-allow').value = (rp.allow_globs || []).join(',');
  document.getElementById('pm-deny').value = (rp.deny_globs || []).join(',');
  const maxMbEl = document.getElementById('pm-max-mb');
  if (maxMbEl) {
    maxMbEl.value = rp.max_file_size_bytes != null
      ? String(Math.max(1, Math.round(rp.max_file_size_bytes / (1024 * 1024))))
      : '';
  }
  const decl = (rp.mode || 'CONTEXT_ONLY') === 'GOAL_DECLARED_FILES';
  document.getElementById('pm-allow-wrap')?.classList.toggle('hidden', !decl);
  document.getElementById('pm-deny-wrap')?.classList.toggle('hidden', !decl);
  document.getElementById('pm-max-mb-wrap')?.classList.toggle('hidden', !decl);
  const tp = ws.default_input_timeout || { policy: 'KEEP_WAITING' };
  document.getElementById('pm-timeout').value = tp.policy || 'KEEP_WAITING';
  document.getElementById('pm-timeout-secs-wrap')?.classList.toggle('hidden', tp.policy === 'KEEP_WAITING');
  document.getElementById('pm-timeout-secs').value = String(tp.after_secs || 1800);
  document.getElementById('pm-auto-plan').checked = Boolean(ws.allow_auto_plan_mutation);
  const pdsBranchLocked = ['ACTIVE', 'AWAITING_INPUT', 'MIGRATING'].includes(ws.status);
  populateProcessDataStoreForm('pm', ws.process_data_store, ws.data_repo_branch, {
    branchLocked: pdsBranchLocked,
  });
  state.patchPdsBranchLocked = pdsBranchLocked;
  state.patchHasLegacyPdsBranch = Boolean(
    ws.process_data_store?.enabled && (ws.process_data_store?.work_branch || '').trim()
  );
  state.patchInitialPdsJson = JSON.stringify(
    readProcessDataStoreForm('pm', ws.process_data_store)
  );
  syncAcpDefaultSelectPair(
    'pm-acp-model',
    'pm-acp-thought-level',
    ws.default_acp_model || '',
    ws.default_acp_thought_level || ''
  );
  state.patchInitialContextManifestJson = populateContextManifestForm(ws);
  renderPatchDryRun();
  renderPatchResSummary(wsId);
  openModal('patch-workspace-modal');
}

function formatMemoryMb(mb) {
  if (!mb || mb <= 0) return '--';
  if (mb >= 1024) return `${(mb / 1024).toFixed(1)} GB`;
  return `${mb} MB`;
}

function formatDiskMb(mb) {
  if (mb === null || mb === undefined || mb < 0) return '--';
  if (mb >= 1024 * 1024) return `${(mb / (1024 * 1024)).toFixed(2)} TB`;
  if (mb >= 1024) return `${(mb / 1024).toFixed(1)} GB`;
  return `${mb} MB`;
}

function formatBytes(bytes) {
  if (bytes === null || bytes === undefined) return '--';
  if (bytes >= 1024 * 1024) return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
  if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${bytes} B`;
}

function diskBarColor(pct) {
  if (pct >= 90) return 'bg-rose-500';
  if (pct >= 80) return 'bg-amber-500';
  return 'bg-cyan-600';
}

function formatUptime(secs) {
  if (!secs || secs <= 0) return '--';
  const d = Math.floor(secs / 86400);
  const h = Math.floor((secs % 86400) / 3600);
  const m = Math.floor((secs % 3600) / 60);
  if (d > 0) return `${d} 天 ${h} 小时`;
  if (h > 0) return `${h} 小时 ${m} 分`;
  return `${m} 分`;
}

function setWorkspaceViewMode(mode, { updateHash = true } = {}) {
  const next = mode === 'kanban' ? 'kanban' : 'table';
  state.workspaceViewMode = next;
  document.getElementById('workspaces-table-wrap')?.classList.toggle('hidden', next !== 'table');
  document.getElementById('workspaces-kanban-wrap')?.classList.toggle('hidden', next !== 'kanban');
  document.getElementById('kanban-hide-empty-wrap')?.classList.toggle('hidden', next !== 'kanban');
  const tblBtn = document.getElementById('view-table-btn');
  const kbnBtn = document.getElementById('view-kanban-btn');
  if (tblBtn) {
    tblBtn.className =
      next === 'table'
        ? 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium'
        : 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
  }
  if (kbnBtn) {
    kbnBtn.className =
      next === 'kanban'
        ? 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium'
        : 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
  }
  if (updateHash && !state._applyingRoute) {
    syncHash();
  }
}

function formatDuration(startedAt, finishedAt) {
  if (!startedAt || !finishedAt) return '进行中';
  const ms = Date.parse(finishedAt) - Date.parse(startedAt);
  if (!Number.isFinite(ms) || ms < 0) return '--';
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function formatTime(iso) {
  if (!iso) return '--';
  const ts = Date.parse(iso);
  if (!Number.isFinite(ts)) return String(iso);
  const diff = Date.now() - ts;
  if (diff >= 0 && diff < 60_000) return '刚刚';
  if (diff >= 60_000 && diff < 3_600_000) return `${Math.floor(diff / 60_000)} 分钟前`;
  if (diff >= 3_600_000 && diff < 86_400_000) return `${Math.floor(diff / 3_600_000)} 小时前`;
  const d = new Date(ts);
  const pad = n => String(n).padStart(2, '0');
  return `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}`;
}

function formatTimeHtml(iso) {
  if (!iso) return '--';
  return `<span title="${esc(iso)}">${esc(formatTime(iso))}</span>`;
}

function syncFullscreenBodyLock() {
  const anyFs = Boolean(
    state.liveConsole?.fullscreen ||
      (typeof feState !== 'undefined' && feState.fullscreen) ||
      (typeof qfpState !== 'undefined' && qfpState.fullscreen)
  );
  document.body.classList.toggle('overflow-hidden', anyFs);
}

function closeMobileSidebar() {
  document.getElementById('sidebar')?.classList.add('-translate-x-full');
  document.getElementById('sidebar-backdrop')?.classList.add('hidden');
}

function setTopoSubView(subView, { updateHash = true } = {}) {
  const next = subView === 'migrations' ? 'migrations' : 'nodes';
  state.topoSubView = next;
  document.getElementById('topology-nodes-view')?.classList.toggle('hidden', next !== 'nodes');
  document.getElementById('topology-migrations-view')?.classList.toggle('hidden', next !== 'migrations');
  const nodesBtn = document.getElementById('topo-view-nodes-btn');
  const migBtn = document.getElementById('topo-view-migrations-btn');
  if (nodesBtn) {
    nodesBtn.classList.toggle('active', next === 'nodes');
    nodesBtn.classList.toggle('text-slate-600', next !== 'nodes');
  }
  if (migBtn) {
    migBtn.classList.toggle('active', next === 'migrations');
    migBtn.classList.toggle('text-slate-600', next !== 'migrations');
  }
  const hint = document.getElementById('topo-subview-hint');
  if (hint) {
    hint.textContent =
      next === 'migrations'
        ? '支持多维筛选及导出跨节点调度与迁移记录'
        : '拖拽工作区卡片跨节点迁移或拖回释放解绑';
  }
  if (updateHash && !state._applyingRoute) {
    syncHash();
  }
}

function syncHash() {
  if (typeof window === 'undefined' || state._applyingRoute) return;
  let nextHash = `#/${state.activeTab || 'overview'}`;
  if (state.activeTab === 'workspace-console' && state.liveConsole?.wsId) {
    nextHash = `#/workspaces/${encodeURIComponent(state.liveConsole.wsId)}/console`;
  } else if (state.activeTab === 'workspace-files' && typeof feState !== 'undefined' && feState.wsId) {
    const params = new URLSearchParams();
    if (feState.scope === 'data' || feState.scope === 'tmp') params.set('scope', feState.scope);
    if (feState.selectedPath) params.set('path', feState.selectedPath);
    const qs = params.toString();
    nextHash = `#/workspaces/${encodeURIComponent(feState.wsId)}/files${qs ? `?${qs}` : ''}`;
  } else if (state.activeTab === 'workspaces') {
    const params = new URLSearchParams();
    const q = document.getElementById('filter-q')?.value?.trim() || '';
    const status = document.getElementById('filter-status')?.value || 'all';
    const priority = document.getElementById('filter-priority')?.value || 'all';
    const node = document.getElementById('filter-node')?.value || 'all';
    const group = document.getElementById('filter-group')?.value || 'all';
    if (q) params.set('q', q);
    if (status !== 'all') params.set('status', status);
    if (priority !== 'all') params.set('priority', priority);
    if (node !== 'all') params.set('node', node);
    if (group !== 'all') params.set('group', group);
    if (state.workspaceViewMode === 'kanban') params.set('view', 'kanban');
    const qs = params.toString();
    nextHash = qs ? `#/workspaces?${qs}` : '#/workspaces';
  } else if (state.activeTab === 'topology') {
    nextHash = state.topoSubView === 'migrations' ? '#/topology/migrations' : '#/topology';
  } else if (state.activeTab === 'resources') {
    nextHash = state.resourcesSubTab === 'credentials' ? '#/resources/credentials' : '#/resources';
  }
  if (window.location.hash !== nextHash) {
    try {
      window.history.replaceState(null, '', nextHash);
    } catch (_) {
      window.location.hash = nextHash;
    }
  }
}

async function applyHashRoute() {
  if (typeof window === 'undefined') return;
  const raw = (window.location.hash || '').replace(/^#\/?/, '');
  if (!raw) return;
  const [pathPart, queryPart] = raw.split('?');
  const segs = pathPart.split('/').filter(Boolean).map(s => decodeURIComponent(s));
  if (!segs.length) return;

  state._applyingRoute = true;
  try {
    if (segs[0] === 'audit') {
      switchTab('topology', { updateHash: false });
      setTopoSubView('migrations', { updateHash: false });
      return;
    }
    if (segs[0] === 'topology') {
      switchTab('topology', { updateHash: false });
      setTopoSubView(segs[1] === 'migrations' ? 'migrations' : 'nodes', { updateHash: false });
      return;
    }
    if (segs[0] === 'resources') {
      switchTab('resources', { updateHash: false });
      setResourcesSubTab(segs[1] === 'credentials' ? 'credentials' : 'assets', { updateHash: false });
      return;
    }
    if (segs[0] === 'overview') {
      switchTab('overview', { updateHash: false });
      return;
    }
    if (segs[0] === 'drafts') {
      switchTab('drafts', { updateHash: false });
      return;
    }
    if (segs[0] === 'workspaces') {
      if (segs[1] && segs[2] === 'console') {
        await openLiveConsole(segs[1], { updateHash: false });
        return;
      }
      if (segs[1] && segs[2] === 'files') {
        const params = queryPart ? new URLSearchParams(queryPart) : null;
        await openWorkspaceFilesView(segs[1], {
          updateHash: false,
          scope: params?.get('scope') || undefined,
          path: params?.get('path') || undefined,
        });
        return;
      }
      if (queryPart) {
        const params = new URLSearchParams(queryPart);
        const qEl = document.getElementById('filter-q');
        const stEl = document.getElementById('filter-status');
        const prEl = document.getElementById('filter-priority');
        const ndEl = document.getElementById('filter-node');
        const gpEl = document.getElementById('filter-group');
        if (qEl && params.has('q')) qEl.value = params.get('q') || '';
        if (stEl && params.has('status')) stEl.value = params.get('status') || 'all';
        if (prEl && params.has('priority')) prEl.value = params.get('priority') || 'all';
        if (ndEl && params.has('node')) ndEl.value = params.get('node') || 'all';
        if (gpEl && params.has('group')) gpEl.value = params.get('group') || 'all';
        setWorkspaceViewMode(params.get('view') === 'kanban' ? 'kanban' : 'table', { updateHash: false });
      } else {
        setWorkspaceViewMode('table', { updateHash: false });
      }
      switchTab('workspaces', { updateHash: false });
      renderWorkspaces();
    }
  } finally {
    state._applyingRoute = false;
  }
}

function setConsoleMenuOpen(menuId, btnId, open, opts = {}) {
  const menu = document.getElementById(menuId);
  const btn = document.getElementById(btnId);
  const wasOpen = Boolean(menu && !menu.classList.contains('hidden'));
  if (menu) menu.classList.toggle('hidden', !open);
  if (btn) {
    btn.setAttribute('aria-expanded', open ? 'true' : 'false');
    if (!open && wasOpen && opts.restoreFocus && typeof btn.focus === 'function') {
      btn.focus();
    }
  }
}

function teardownWorkspaceFilesView() {
  if (typeof feState === 'undefined') return;
  clearTimeout(feState.searchTimer);
  feState.searchTimer = null;
  clearTimeout(feState._editHtmlDebounceTimer);
  feState._editHtmlDebounceTimer = null;
  clearTimeout(feState._editMdDebounceTimer);
  feState._editMdDebounceTimer = null;
  feState.treeSeq = (feState.treeSeq || 0) + 1;
  feState.contentSeq = (feState.contentSeq || 0) + 1;
  feState.searchSeq = (feState.searchSeq || 0) + 1;
  feState.selectSeq = (feState.selectSeq || 0) + 1;
  feState.searchLoading = false;
  feState.treeLoading = false;
  feState.treeError = null;
  feState.contentLoading = false;
  feState.contentError = null;
  feState.open = false;
  feState.fullscreen = false;
  feState.editing = false;
  feState.editPath = '';
  feState.editDraft = '';
  feState.editOriginal = '';
  feState.editBaseSha256 = null;
  feState.editSaving = false;
  feState.conflictData = null;
  feState.fileOpMode = null;
  feState.fileOpTargetPath = '';
  feState.htmlAllowScripts = false;
  feState.contentData = null;
  if (typeof feRevokeSvgUrl === 'function') {
    feRevokeSvgUrl();
  }
  const card = document.getElementById('fe-main-card');
  if (card) {
    card.className = 'bg-white rounded-2xl border border-slate-200 shadow-sm flex flex-col overflow-hidden h-[calc(100vh-275px)] min-h-[540px]';
  }
  if (typeof closeModal === 'function') {
    closeModal('fe-file-op-modal');
    closeModal('fe-conflict-modal');
  }
  const feScrollEl = document.getElementById('fe-content-scroll');
  if (feScrollEl) {
    feScrollEl.innerHTML = '';
    feScrollEl._feContentSig = '';
  }
  if (typeof feSyncAutoRefreshTimer === 'function') {
    feSyncAutoRefreshTimer();
  }
  if (typeof syncFullscreenBodyLock === 'function') {
    syncFullscreenBodyLock();
  }
}

function syncConsoleImmersiveChrome(tabName) {
  const isConsole = tabName === 'workspace-console';
  document.getElementById('app-global-header')?.classList.toggle('hidden', isConsole);
  document.getElementById('app-main-content')?.classList.toggle('console-immersive-main', isConsole);
  if (!isConsole) {
    setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
    setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
    document.getElementById('wc-new-session-box')?.classList.add('hidden');
  }
}

function switchTab(tab, opts = {}) {
  const { updateHash = true, _confirmedDiscard = false } = opts;
  const normalized = tab === 'audit' ? 'topology' : tab;
  if (
    normalized !== 'workspace-files' &&
    !_confirmedDiscard &&
    state.activeTab === 'workspace-files' &&
    typeof feConfirmDiscardIfDirty === 'function'
  ) {
    let proceeded = false;
    feConfirmDiscardIfDirty(() => {
      proceeded = true;
      switchTab(tab, { ...opts, _confirmedDiscard: true });
    });
    if (!proceeded) return;
  }
  state.activeTab = normalized;
  syncConsoleImmersiveChrome(normalized);
  if (tab === 'audit') {
    state.topoSubView = 'migrations';
  }
  if (normalized !== 'workspace-files') {
    teardownWorkspaceFilesView();
  }
  if (normalized !== 'drafts') {
    draftsMod?.stopTriagePolling?.();
  }
  if (normalized !== 'workspace-console' && state.liveConsole?.open) {
    clearConsolePendingAttachments();
    clearConsoleDetailDelayTimer();
    if (_consoleRenderTimerId) {
      clearTimeout(_consoleRenderTimerId);
      _consoleRenderTimerId = 0;
    }
    if (_consoleRenderRafId) {
      cancelAnimationFrame(_consoleRenderRafId);
      _consoleRenderRafId = 0;
    }
    if (state.liveConsole._jumpBottomFallbackTimer) {
      clearTimeout(state.liveConsole._jumpBottomFallbackTimer);
      state.liveConsole._jumpBottomFallbackTimer = null;
    }
    state.liveConsole._jumpingBottomUntil = 0;
    state.liveConsole.open = false;
    state.liveConsole.fullscreen = false;
    disconnectConsoleSse();
  }
  if (normalized !== 'workspace-console') {
    document.getElementById('wc-main-card')?.classList.remove('wc-fullscreen');
    document.getElementById('wc-exit-fullscreen-btn')?.classList.add('hidden');
    document.getElementById('wc-fs-title')?.classList.add('hidden');
  }
  syncFullscreenBodyLock();
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    const match =
      b.dataset.tab === normalized ||
      ((normalized === 'workspace-console' || normalized === 'workspace-files') && b.dataset.tab === 'workspaces');
    b.classList.toggle('active', match);
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== `tab-${normalized}`);
  });
  if (normalized === 'topology') {
    setTopoSubView(state.topoSubView || 'nodes', { updateHash: false });
  }
  if (normalized === 'resources') {
    setResourcesSubTab(state.resourcesSubTab || 'assets', { updateHash: false });
  }
  const meta = TAB_HEADERS[normalized] || TAB_HEADERS.overview;
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = meta.title;
  if (subEl) subEl.textContent = meta.subtitle;
  closeMobileSidebar();
  render();
  if (normalized === 'overview') {
    setTimeout(() => {
      state.charts.nodes?.resize();
      state.charts.status?.resize();
    }, 30);
  }
  if ((normalized === 'topology' || normalized === 'resources') && Date.now() - _lastSlowMetaRefreshAt > 5000) {
    refreshData({ full: true });
  }
  if (normalized === 'drafts') {
    draftsMod?.loadDraftsView();
  }
  if (updateHash && !state._applyingRoute) {
    syncHash();
  }
}

function updateAdminAuthBadge() {
  const btn = document.getElementById('admin-auth-btn');
  const sbBtn = document.getElementById('sidebar-auth-btn');
  const hasToken = Boolean(api.getAdminToken());
  if (btn) {
    if (!state.adminAuthRequired) {
      btn.textContent = hasToken ? '免密模式 (已存令牌)' : '免密模式';
      btn.className = 'px-2 py-0.5 text-[11px] font-medium rounded border border-slate-200 bg-slate-50 text-slate-600 hover:bg-slate-100';
    } else if (hasToken) {
      btn.textContent = '访问鉴权已配置';
      btn.className = 'px-2 py-0.5 text-[11px] font-semibold rounded border border-emerald-200 bg-emerald-50 text-emerald-700 hover:bg-emerald-100';
    } else {
      btn.textContent = '需配置访问令牌';
      btn.className = 'px-2 py-0.5 text-[11px] font-semibold rounded border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100';
    }
  }
  if (sbBtn) {
    if (!state.adminAuthRequired) {
      sbBtn.textContent = hasToken ? '免密·已存' : '免密模式';
      sbBtn.className = 'sb-label px-1.5 py-0.5 rounded border border-slate-700 bg-slate-800/80 hover:bg-slate-800 text-[10px] text-slate-300 shrink-0';
    } else if (hasToken) {
      sbBtn.textContent = '鉴权就绪';
      sbBtn.className = 'sb-label px-1.5 py-0.5 rounded border border-emerald-500/40 bg-emerald-950/60 hover:bg-emerald-900/60 text-[10px] text-emerald-300 font-semibold shrink-0';
    } else {
      sbBtn.textContent = '需配置令牌';
      sbBtn.className = 'sb-label px-1.5 py-0.5 rounded border border-rose-500/50 bg-rose-950/70 hover:bg-rose-900/70 text-[10px] text-rose-300 font-semibold shrink-0';
    }
  }
}

api.onAuthRequired = () => {
  draftsMod?.stopTriagePolling?.();
  state.adminAuthRequired = true;
  updateAdminAuthBadge();
  if (!state.authModalShownOnce) {
    state.authModalShownOnce = true;
    openModal('admin-auth-modal');
  }
};

// ---------------------------------------------------------------------------
// Preserved Node Onboarding & One-Click Uninstall Command Builders
// ---------------------------------------------------------------------------

function defaultControlOrigin() {
  return typeof window !== 'undefined' && window.location && window.location.origin.startsWith('http')
    ? window.location.origin
    : 'http://127.0.0.1:8080';
}

function initOnboardControlUrlIfEmpty() {
  const ctrlInput = document.getElementById('ob-control-url');
  if (ctrlInput && !ctrlInput.value.trim()) {
    ctrlInput.value = defaultControlOrigin();
  }
  const unCtrlInput = document.getElementById('un-control-url');
  if (unCtrlInput && !unCtrlInput.value.trim()) {
    unCtrlInput.value = defaultControlOrigin();
  }
}

function copyTextWithFallback(text) {
  if (navigator.clipboard && navigator.clipboard.writeText && window.isSecureContext) {
    return navigator.clipboard.writeText(text);
  }
  return new Promise((resolve, reject) => {
    try {
      const ta = document.createElement('textarea');
      ta.value = text;
      ta.setAttribute('readonly', '');
      ta.style.position = 'fixed';
      ta.style.left = '-9999px';
      ta.style.top = '0';
      document.body.appendChild(ta);
      ta.focus();
      ta.select();
      const ok = document.execCommand('copy');
      document.body.removeChild(ta);
      if (ok) resolve();
      else reject(new Error('execCommand returned false'));
    } catch (err) {
      reject(err);
    }
  });
}

function sanitizeCliValue(val) {
  return String(val || '').replace(/"/g, '\\"');
}

function normalizeUserPath(val) {
  let s = String(val || '').trim();
  if (s.length > 1 && !/^[A-Za-z]:[\\/]?$/.test(s)) {
    s = s.replace(/[\\/]+$/, '');
  }
  return sanitizeCliValue(s);
}

function isPrivateOrLoopbackUrl(rawUrl) {
  try {
    const parsed = new URL(String(rawUrl || '').trim());
    const host = (parsed.hostname || '').replace(/^\[|\]$/g, '').toLowerCase();
    if (!host || host === 'localhost' || host === '::1' || host.endsWith('.local') || host.endsWith('.localhost')) {
      return true;
    }
    const m = host.match(/^(\d+)\.(\d+)\.(\d+)\.(\d+)$/);
    if (m) {
      const a = Number(m[1]);
      const b = Number(m[2]);
      if (a === 10 || a === 127) return true;
      if (a === 169 && b === 254) return true;
      if (a === 192 && b === 168) return true;
      if (a === 172 && b >= 16 && b <= 31) return true;
    }
    return false;
  } catch {
    return /^https?:\/\/(127\.|localhost|\[::1\]|10\.|192\.168\.|172\.(?:1[6-9]|2\d|3[01])\.)/i.test(String(rawUrl || '').trim());
  }
}

function updateOnboardCommandPreview() {
  const ctrlInput = document.getElementById('ob-control-url');
  const rawControlUrl = (ctrlInput?.value || '').trim().replace(/\/+$/, '');
  const controlUrl = sanitizeCliValue(rawControlUrl || defaultControlOrigin());
  const port = document.getElementById('ob-port')?.value.trim() || '8081';
  const nodeId = sanitizeCliValue(document.getElementById('ob-node-id')?.value.trim() || '');
  const nodeName = sanitizeCliValue(document.getElementById('ob-node-name')?.value.trim() || '');
  const zone = sanitizeCliValue(document.getElementById('ob-zone')?.value.trim() || 'default');
  const slots = document.getElementById('ob-slots')?.value.trim() || '';
  const dataDir = normalizeUserPath(document.getElementById('ob-data-dir')?.value || '');
  const deploySource = document.getElementById('ob-deploy-source')?.value || 'intranet';
  const runModeEl = document.getElementById('ob-run-mode');
  const runMode = runModeEl?.value || 'service';
  const isCli = deploySource === 'cli';
  if (runModeEl) runModeEl.disabled = isCli;
  const dataDirEl = document.getElementById('ob-data-dir');
  if (dataDirEl) dataDirEl.disabled = isCli;

  const hintEl = document.getElementById('ob-localhost-hint');
  if (hintEl) {
    const isLoopback = /^https?:\/\/(127\.0\.0\.1|localhost|\[::1\])(?::\d+)?$/i.test(controlUrl);
    hintEl.classList.toggle('hidden', !isLoopback);
  }
  const wslHintEl = document.getElementById('ob-wsl-hint');
  if (wslHintEl) {
    wslHintEl.classList.toggle('hidden', state.osCmdMode !== 'wsl');
  }

  let cmd = '';
  if (isCli) {
    const exe = state.osCmdMode === 'windows' ? '.\\taskflow-agent.exe' : './taskflow-agent';
    const cont = state.osCmdMode === 'windows' ? " `\n" : " \\\n";
    const parts = [
      exe,
      `  --control-url "${controlUrl}"`,
      `  --listen-addr "0.0.0.0:${port}"`,
      nodeId ? `  --node-id "${nodeId}"` : null,
      nodeName ? `  --node-name "${nodeName}"` : null,
      zone ? `  --zone "${zone}"` : null,
      slots ? `  --max-slots ${slots}` : null,
    ].filter(Boolean);
    cmd = parts.join(cont);
  } else if (state.osCmdMode === 'windows') {
    let head = 'powershell -NoProfile -ExecutionPolicy Bypass -File .\\scripts\\install-agent.ps1';
    if (deploySource === 'intranet') {
      head = `& ([scriptblock]::Create((irm "${controlUrl}/install/agent.ps1")))`;
    } else if (deploySource === 'online') {
      head = '& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/install-agent.ps1)))';
    }
    const modeFlag = runMode === 'service' ? '  -AsService' : (runMode === 'background' ? '  -AutoStart' : null);
    const parts = [
      head,
      `  -ControlUrl "${controlUrl}"`,
      deploySource === 'intranet' ? '  -FromControl' : null,
      dataDir ? `  -DataDir "${dataDir}"` : null,
      port === '8081' ? null : `  -ListenPort ${port}`,
      nodeId ? `  -NodeId "${nodeId}"` : null,
      nodeName ? `  -NodeName "${nodeName}"` : null,
      zone ? `  -Zone "${zone}"` : null,
      slots ? `  -MaxSlots ${slots}` : null,
      modeFlag,
    ].filter(Boolean);
    cmd = parts.join(" `\n");
  } else {
    const sudoPrefix = runMode === 'service' ? 'sudo ' : '';
    let head = `${sudoPrefix}bash ./scripts/install-agent.sh`;
    if (deploySource === 'intranet') {
      const noproxyFlag = isPrivateOrLoopbackUrl(controlUrl) ? "--noproxy '*' " : '';
      head = `curl ${noproxyFlag}-fsSL "${controlUrl}/install/agent.sh" | ${sudoPrefix}bash -s --`;
    } else if (deploySource === 'online') {
      head = `curl -fsSL https://raw.githubusercontent.com/muidea/task-flow/master/scripts/install-agent.sh | ${sudoPrefix}bash -s --`;
    }
    const modeFlag = runMode === 'service' ? '  --systemd' : (runMode === 'background' ? '  --start' : null);
    const omitDefaultPort = (state.osCmdMode === 'linux' && port === '8081') || (state.osCmdMode === 'wsl' && port === '8082');
    const parts = [
      head,
      `  --control-url "${controlUrl}"`,
      deploySource === 'intranet' ? '  --from-control' : null,
      dataDir ? `  --data-dir "${dataDir}"` : null,
      omitDefaultPort ? null : `  --listen-port ${port}`,
      nodeId ? `  --node-id "${nodeId}"` : null,
      nodeName ? `  --node-name "${nodeName}"` : null,
      zone ? `  --zone "${zone}"` : null,
      slots ? `  --max-slots ${slots}` : null,
      modeFlag,
    ].filter(Boolean);
    cmd = parts.join(" \\\n");
  }

  const pre = document.getElementById('ob-cmd-preview');
  if (pre) pre.textContent = cmd;
}

function buildNodeUninstallCommand({
  role = 'agent',
  source = 'intranet',
  osMode = 'windows',
  controlUrl = '',
  nodeId = '',
  deregister = true,
  purge = false,
  useSudo = true,
}) {
  const cleanCtrl = sanitizeCliValue(String(controlUrl || '').trim().replace(/\/+$/, '') || defaultControlOrigin());
  const cleanNodeId = sanitizeCliValue(String(nodeId || '').trim());
  const isAgent = role === 'agent';

  if (osMode === 'windows') {
    let head = `powershell -NoProfile -ExecutionPolicy Bypass -File .\\scripts\\uninstall-${role}.ps1`;
    if (source === 'intranet') {
      head = `& ([scriptblock]::Create((irm "${cleanCtrl}/uninstall/${role}.ps1")))`;
    } else if (source === 'online') {
      head = `& ([scriptblock]::Create((irm https://raw.githubusercontent.com/muidea/task-flow/master/scripts/windows/uninstall-${role}.ps1)))`;
    }
    const parts = [
      head,
      isAgent && deregister ? `  -ControlUrl "${cleanCtrl}"` : null,
      isAgent && cleanNodeId ? `  -NodeId "${cleanNodeId}"` : null,
      isAgent && deregister ? '  -Deregister' : null,
      purge ? '  -Purge' : null,
    ].filter(Boolean);
    return parts.join(" `\n");
  }

  const sudoPrefix = useSudo ? 'sudo ' : '';
  const args = [
    isAgent && deregister ? `  --control-url "${cleanCtrl}"` : null,
    isAgent && cleanNodeId ? `  --node-id "${cleanNodeId}"` : null,
    isAgent && deregister ? '  --deregister' : null,
    purge ? '  --purge' : null,
  ].filter(Boolean);

  if (source === 'local') {
    const head = `${sudoPrefix}bash ./scripts/uninstall-${role}.sh`;
    return [head, ...args].join(" \\\n");
  }
  const url =
    source === 'intranet'
      ? `"${cleanCtrl}/uninstall/${role}.sh"`
      : `https://raw.githubusercontent.com/muidea/task-flow/master/scripts/uninstall-${role}.sh`;
  const bashPart = args.length > 0 ? `${sudoPrefix}bash -s --` : `${sudoPrefix}bash`;
  const noproxyFlag = source === 'intranet' && isPrivateOrLoopbackUrl(cleanCtrl) ? "--noproxy '*' " : '';
  return [`curl ${noproxyFlag}-fsSL ${url} | ${bashPart}`, ...args].join(" \\\n");
}

function updateUninstallCommandPreview() {
  const role = document.getElementById('un-role')?.value || 'agent';
  const source = document.getElementById('un-source')?.value || 'intranet';
  const ctrlEl = document.getElementById('un-control-url');
  const nodeIdEl = document.getElementById('un-node-id');
  const deregEl = document.getElementById('un-deregister');
  const purgeEl = document.getElementById('un-purge');

  const isAgent = role === 'agent';
  if (nodeIdEl) nodeIdEl.disabled = !isAgent;
  if (deregEl) deregEl.disabled = !isAgent;
  if (ctrlEl) {
    ctrlEl.disabled = source !== 'intranet' && (!isAgent || !deregEl?.checked);
  }

  const cmd = buildNodeUninstallCommand({
    role,
    source,
    osMode: state.unOsMode,
    controlUrl: ctrlEl?.value || defaultControlOrigin(),
    nodeId: nodeIdEl?.value || '',
    deregister: Boolean(deregEl?.checked),
    purge: Boolean(purgeEl?.checked),
    useSudo: true,
  });
  const pre = document.getElementById('un-cmd-preview');
  if (pre) pre.textContent = cmd;
}

// ---------------------------------------------------------------------------
// Data Refresh & Root Render
// ---------------------------------------------------------------------------

async function refreshAuthStatus() {
  try {
    const st = await api.getAuthStatus();
    state.adminAuthRequired = Boolean(st?.admin_auth_required);
    updateAdminAuthBadge();
  } catch (_) {}
}

let _refreshDataInFlight = null;
let _refreshDataPending = false;
let _refreshDataPendingFull = false;
let _refreshDataTimer = null;
let _lastSlowMetaRefreshAt = 0;
const SLOW_META_REFRESH_INTERVAL_MS = 24000;

function scheduleRefreshData(delayMs = 150) {
  if (_refreshDataTimer) clearTimeout(_refreshDataTimer);
  _refreshDataTimer = setTimeout(() => {
    _refreshDataTimer = null;
    refreshData();
  }, delayMs);
}

async function refreshData(opts = {}) {
  if (_refreshDataInFlight) {
    _refreshDataPending = true;
    if (opts?.full) _refreshDataPendingFull = true;
    return _refreshDataInFlight;
  }
  let nextRunFull = Boolean(opts?.full);
  _refreshDataInFlight = (async () => {
    do {
      const runFull = nextRunFull || _refreshDataPendingFull;
      nextRunFull = false;
      _refreshDataPending = false;
      _refreshDataPendingFull = false;
      try {
        const status = document.getElementById('filter-status')?.value || 'all';
        const priority = document.getElementById('filter-priority')?.value || 'all';
        const nodeId = document.getElementById('filter-node')?.value || 'all';
        const q = document.getElementById('filter-q')?.value || '';
        const isDefaultWsFilter =
          status === 'all' && priority === 'all' && nodeId === 'all' && !q.trim();
        const nowMs = Date.now();
        const slowDue =
          runFull ||
          _lastSlowMetaRefreshAt === 0 ||
          nowMs - _lastSlowMetaRefreshAt >= SLOW_META_REFRESH_INTERVAL_MS;

        const [
          overview,
          nodes,
          workspacesFiltered,
          allWorkspaces,
          migrations,
          updateStatus,
          profilesResp,
          resources,
          credentials,
        ] = await Promise.all([
          api.getOverview(),
          api.getNodes(),
          isDefaultWsFilter
            ? Promise.resolve(null)
            : api.getWorkspaces({ status, priority, node_id: nodeId, q }),
          api.getWorkspaces(),
          slowDue || state.activeTab === 'topology'
            ? api.getMigrations()
            : Promise.resolve(state.migrations),
          slowDue || state.activeTab === 'topology' || state.updateDrawerOpen
            ? api.getUpdateStatus().catch(() => null)
            : Promise.resolve(state.updateStatus),
          slowDue || !state.clusterProfiles.length
            ? api.getClusterAgentProfiles().catch(() => null)
            : Promise.resolve(null),
          slowDue || state.activeTab === 'resources'
            ? api.getResources().catch(() => state.resources)
            : Promise.resolve(state.resources),
          slowDue || state.activeTab === 'resources'
            ? api.getCredentials().catch(() => state.credentials)
            : Promise.resolve(state.credentials),
        ]);
        const workspaces = isDefaultWsFilter ? allWorkspaces : workspacesFiltered;
        if (slowDue) {
          _lastSlowMetaRefreshAt = Date.now();
        }

        state.overview = overview;
        state.nodes = Array.isArray(nodes) ? nodes : [];
        state.nodesLoaded = true;
        state.workspaces = workspaces;
        state.allWorkspaces = allWorkspaces;
        state.migrations = migrations;
        state.resources = Array.isArray(resources) ? resources : [];
        state.credentials = Array.isArray(credentials) ? credentials : [];
        if (updateStatus) {
          state.updateStatus = updateStatus;
        }
        if (profilesResp && Array.isArray(profilesResp.profiles)) {
          state.clusterProfiles = profilesResp.profiles;
        }
        draftsMod?.refreshDraftsBadge();

        if (state.openWsId && !state.wdEditingItemId) {
          const targetWsId = state.openWsId;
          Promise.all([
            api.getWorkspaceDetail(targetWsId),
            api.getWorkspaceContext(targetWsId).catch(() => null),
            api.getWorkspaceResources(targetWsId).catch(() => state.wsResourcesById[targetWsId] || null),
          ])
            .then(([detail, ctx, wsRes]) => {
              if (state.openWsId !== targetWsId || state.wdEditingItemId) return;
              state.wsDetail = detail;
              state.wsDetailCtx = ctx;
              if (wsRes) state.wsResourcesById[targetWsId] = wsRes;
              renderWsDetail({ preserveForm: true });
            })
            .catch(() => {});
        }

        const conn = document.getElementById('conn-badge');
        if (conn) {
          conn.textContent = '服务已连接';
          conn.className = 'sb-label px-2.5 py-1 rounded-full text-[11px] font-medium bg-emerald-950/80 text-emerald-300 border border-emerald-700/60 truncate';
        }

        render();
      } catch (err) {
        const conn = document.getElementById('conn-badge');
        if (conn) {
          conn.textContent = `连接异常 (${err.message})`;
          conn.className = 'sb-label px-2.5 py-1 rounded-full text-[11px] font-medium bg-rose-950/80 text-rose-300 border border-rose-700/60 truncate';
        }
      }
    } while (_refreshDataPending);
  })();
  try {
    return await _refreshDataInFlight;
  } finally {
    _refreshDataInFlight = null;
  }
}

function render() {
  const wsCount = document.getElementById('nav-workspaces-count');
  const nodesCount = document.getElementById('nav-nodes-count');
  const migCount = document.getElementById('topo-migrations-count');
  if (wsCount) wsCount.textContent = String(state.allWorkspaces.length);
  if (nodesCount) nodesCount.textContent = String(state.nodes.length);
  if (migCount) migCount.textContent = String(state.migrations.length);
  const resCount = document.getElementById('nav-resources-count');
  if (resCount) resCount.textContent = String(state.resources.length + state.credentials.length);

  const blockedCount = state.allWorkspaces.filter(w => w.status === 'BLOCKED').length;
  const awaitingCount = state.allWorkspaces.filter(w => w.status === 'AWAITING_INPUT').length;
  const unhealthyNodes = state.nodes.filter(n => n.health_status !== 'HEALTHY').length;
  const drainingNodes = state.nodes.filter(n => n.admin_status === 'DRAINING').length;
  const drainingWsCount = (state.overview?.draining_node_workspaces || []).length;

  const ovBadge = document.getElementById('nav-overview-badge');
  if (ovBadge) {
    const alertTotal = blockedCount + unhealthyNodes + drainingWsCount;
    ovBadge.textContent = alertTotal > 0 ? String(alertTotal) : '';
    ovBadge.classList.toggle('hidden', alertTotal === 0);
  }
  const wsAlert = document.getElementById('nav-workspaces-alert');
  if (wsAlert) {
    const wsAlertCount = blockedCount + awaitingCount;
    wsAlert.textContent = wsAlertCount > 0 ? `${wsAlertCount}` : '';
    wsAlert.classList.toggle('hidden', wsAlertCount === 0);
  }
  const nodeWarn = document.getElementById('nav-nodes-warn');
  if (nodeWarn) {
    const nodeWarnCount = unhealthyNodes + drainingNodes;
    nodeWarn.textContent = nodeWarnCount > 0 ? String(nodeWarnCount) : '';
    nodeWarn.classList.toggle('hidden', nodeWarnCount === 0);
  }

  const curVer = state.updateStatus?.control_version || '';
  const latest = state.updateStatus?.latest_release?.version || '';
  const hasUpdate = Boolean(latest && curVer && latest !== curVer);
  const verText = curVer ? `v${curVer.replace(/^v/i, '')}${hasUpdate ? ' · 有更新' : ''}` : 'v--';
  const verBadge = document.getElementById('header-version-badge');
  if (verBadge) {
    verBadge.textContent = verText;
    verBadge.className = hasUpdate
      ? 'lg:hidden px-2 py-0.5 text-[11px] font-mono font-semibold rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 cursor-pointer'
      : 'lg:hidden px-2 py-0.5 text-[11px] font-mono rounded border border-slate-200 bg-slate-50 text-slate-600 hover:bg-slate-100 cursor-pointer';
  }
  const sbVer = document.getElementById('sidebar-console-version');
  if (sbVer) {
    sbVer.textContent = curVer ? `${verText} ⓘ` : '控制台';
    sbVer.className = hasUpdate
      ? 'mt-0.5 inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-indigo-500/35 hover:bg-indigo-500/50 border border-indigo-300/60 text-[10px] font-mono font-semibold text-white leading-tight transition'
      : 'mt-0.5 inline-flex items-center gap-1 px-1.5 py-0.5 rounded bg-indigo-500/20 hover:bg-indigo-500/35 border border-indigo-400/30 text-[10px] font-mono font-semibold text-indigo-200 leading-tight transition';
  }

  const tab = state.activeTab || 'overview';
  if (tab === 'overview') {
    renderOverview();
  }
  renderNodeSelectors();
  if (tab === 'workspaces') {
    renderWorkspaces();
  }
  if (tab === 'topology') {
    renderUpdateStrip();
    renderTopology();
    renderMigrations();
  }
  populateCredentialPickers();
  if (tab === 'resources') {
    renderResourcesPage();
  }
  if (state.openHostNodeId && !state.hostEditing) {
    renderHostDrawer(state.openHostNodeId);
  }
  if (state.updateDrawerOpen) {
    renderUpdateDrawer();
  }
  if (typeof feState !== 'undefined' && feState.open) {
    syncWorkspaceFilesHeaderMeta();
  }
  if (state.liveConsole?.open && state.liveConsole.wsId) {
    const curWs = state.allWorkspaces.find(w => w.workspace_id === state.liveConsole.wsId);
    const hasFreshEpoch =
      curWs &&
      !(
        typeof curWs.current_epoch === 'number' &&
        typeof state.liveConsole.epoch === 'number' &&
        curWs.current_epoch < state.liveConsole.epoch
      );
    if (curWs && hasFreshEpoch) {
      if (
        curWs.status === 'ACTIVE' &&
        curWs.active_item_id &&
        state.liveConsole._localTurnEndedItemId &&
        curWs.active_item_id !== state.liveConsole._localTurnEndedItemId
      ) {
        state.liveConsole._localTurnEndedAt = null;
        state.liveConsole._localTurnEndedItemId = null;
      }
      const rawWsSig = computeConsoleWorkspaceSyncSig(curWs);
      const inLocalEndGuard = Boolean(
        state.liveConsole._localTurnEndedAt &&
        Date.now() - state.liveConsole._localTurnEndedAt < 15000 &&
        !state.liveConsole._sendingTurn &&
        !state.liveConsole._turnSubmittedAt
      );
      const inSubmitGrace = Boolean(
        state.liveConsole._sendingTurn ||
        (state.liveConsole._turnSubmittedAt && Date.now() - state.liveConsole._turnSubmittedAt < 6000)
      );
      let effectiveStatus = curWs.status;
      if (inLocalEndGuard && curWs.status === 'ACTIVE' && state.liveConsole.wsStatus && state.liveConsole.wsStatus !== 'ACTIVE') {
        effectiveStatus = state.liveConsole.wsStatus;
      } else if (inSubmitGrace && curWs.status === 'IDLE' && state.liveConsole.wsStatus === 'ACTIVE') {
        effectiveStatus = 'ACTIVE';
      } else {
        state.liveConsole.wsStatus = curWs.status;
      }
      const wsSnap = effectiveStatus === curWs.status ? curWs : { ...curWs, status: effectiveStatus };
      state.liveConsole.epoch = curWs.current_epoch;
      state.liveConsole.activeItemId = curWs.active_item_id || state.liveConsole.activeItemId;
      const prevBusy = deriveAcpExecutionStatus().isBusy;
      const turnClosed = reconcileConsoleWorkspaceState(wsSnap);
      syncLiveConsoleInteractiveState();
      if (!state.liveConsole.interactive) {
        disconnectConsoleSse();
      } else if (!state.liveConsole.sse && !state.liveConsole.reconnectTimer) {
        connectConsoleSse();
      }
      if (
        (state.liveConsole._lastSyncedWsSig && rawWsSig !== state.liveConsole._lastSyncedWsSig) ||
        Date.now() - (state.liveConsole._lastDetailFetchedAt || 0) >= 12000
      ) {
        refreshConsoleDetailAsync(state.liveConsole.wsId);
      }
      const nextBusy = deriveAcpExecutionStatus().isBusy;
      if (turnClosed || prevBusy !== nextBusy) {
        scheduleConsoleRender();
      } else {
        syncWorkspaceConsoleHeaderMeta();
        renderWorkspaceConsoleControls();
        renderConsoleBanner();
      }
      if (prevBusy && !nextBusy) {
        drainQueuedAcpPromptIfReady();
      }
    }
  }
  if (tab === 'topology') {
    bindDynamicDragAndDrop();
  }
}

function renderOverview() {
  const ov = state.overview;
  if (!ov) return;
  const sb = ov.status_breakdown || {};
  const setText = (id, v) => {
    const el = document.getElementById(id);
    if (el) el.textContent = String(v);
  };
  const activeCount = (sb.ACTIVE || 0) + (sb.AWAITING_INPUT || 0);
  const blockedCount = sb.BLOCKED || 0;
  const unboundCount = sb.UNBOUND || 0;
  const migCount = sb.MIGRATING || 0;
  const usedSlots = ov.used_slots ?? 0;
  const totalSlots = ov.total_slots ?? 0;
  const slotPct = totalSlots > 0 ? Math.round((usedSlots / totalSlots) * 100) : 0;

  setText('kpi-total', ov.total_workspaces ?? 0);
  setText('kpi-running', activeCount);
  setText('kpi-running-sub', `运行 ${sb.ACTIVE || 0} · 待响应 ${sb.AWAITING_INPUT || 0}`);
  setText('kpi-blocked', blockedCount);
  setText('kpi-pending', unboundCount);
  setText('kpi-migrating-sub', migCount > 0 ? `迁移中 ${migCount} 个` : '等待派发节点');
  setText('kpi-nodes', `${ov.schedulable_nodes ?? ov.online_nodes ?? 0} / ${ov.total_nodes ?? 0}`);
  setText('kpi-slots', `${usedSlots} / ${totalSlots}`);
  setText('kpi-slots-sub', `当前负载 ${slotPct}%`);

  const bannerEl = document.getElementById('overview-update-banner');
  if (bannerEl) {
    const us = state.updateStatus;
    const latest = us?.latest_release?.version || '';
    const curVer = us?.control_version || '';
    const hasCtrlUpdate = Boolean(us?.control_update_available || (latest && curVer && latest !== curVer));
    const outdatedNodes = (us?.nodes || []).filter(n => n.update_available);
    if (!state.updateBannerDismissed && (hasCtrlUpdate || outdatedNodes.length > 0)) {
      bannerEl.classList.remove('hidden');
      bannerEl.innerHTML = `
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-2 text-indigo-900">
            <span class="px-2 py-0.5 rounded-full bg-indigo-600 text-white font-semibold">版本更新</span>
            <span>
              发现新版本 <strong class="font-mono">${esc(latest || '--')}</strong>
              ${hasCtrlUpdate ? `· 控制面当前 ${esc(curVer)}` : ''}
              ${outdatedNodes.length ? `· ${outdatedNodes.length} 个节点可升级` : ''}
            </span>
          </div>
          <div class="flex items-center gap-2">
            <button type="button" id="overview-update-open-btn" class="px-3 py-1 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">查看版本与升级</button>
            <button type="button" id="overview-update-dismiss-btn" class="px-2 py-1 rounded-lg border border-indigo-200 bg-white text-indigo-700 hover:bg-indigo-50">忽略</button>
          </div>
        </div>
      `;
    } else {
      bannerEl.classList.add('hidden');
    }
  }

  const alertsEl = document.getElementById('overview-alerts');
  const drainingList = ov.draining_node_workspaces || [];
  const awaitingList = ov.awaiting_input_workspaces || [];
  const blockedList = state.allWorkspaces.filter(w => w.status === 'BLOCKED');
  const maintenanceNodes = state.nodes.filter(n => n.admin_status === 'DRAINING' || n.health_status !== 'HEALTHY');
  if (alertsEl) {
    alertsEl.innerHTML = `
      <div class="p-4 rounded-2xl border shadow-sm ${blockedList.length ? 'bg-rose-50/70 border-rose-200' : 'bg-white border-slate-200'}">
        <div class="flex items-center justify-between gap-2">
          <span class="text-xs font-semibold ${blockedList.length ? 'text-rose-800' : 'text-slate-600'}">阻塞工作区 (${blockedList.length})</span>
          <button type="button" data-kpi-tab="workspaces" data-kpi-filter="BLOCKED" class="px-2 py-0.5 rounded border border-rose-200 bg-white text-rose-700 hover:bg-rose-50 text-[11px]">查看全部</button>
        </div>
        <div class="mt-2 space-y-1.5 text-xs">
          ${blockedList.slice(0, 5).map(w => {
            const detail = getWorkspaceBlockedDetail(w);
            return `
            <div class="bg-white/90 px-2.5 py-1.5 rounded-lg border border-rose-200 space-y-1">
              <div class="flex items-center justify-between gap-2">
                <span class="truncate"><strong class="badge-mono text-rose-800">${esc(w.workspace_id)}</strong> ${esc(w.name)}</span>
                <div class="flex items-center gap-1 shrink-0">
                  <button type="button" data-action="open-detail" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-rose-600 text-white">排查</button>
                  <button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-slate-900 text-white">控制台</button>
                </div>
              </div>
              ${detail ? `<div class="text-[11px] text-rose-700 truncate">${esc(detail)}</div>` : ''}
            </div>`;
          }).join('') || '<div class="text-slate-400">暂无阻塞工作区</div>'}
        </div>
      </div>
      <div class="p-4 rounded-2xl border shadow-sm ${awaitingList.length ? 'bg-violet-50/70 border-violet-200' : 'bg-white border-slate-200'}">
        <div class="flex items-center justify-between gap-2">
          <span class="text-xs font-semibold ${awaitingList.length ? 'text-violet-800' : 'text-slate-600'}">待响应工作区 (${awaitingList.length})</span>
          <button type="button" data-kpi-tab="workspaces" data-kpi-filter="AWAITING_INPUT" class="px-2 py-0.5 rounded border border-violet-200 bg-white text-violet-700 hover:bg-violet-50 text-[11px]">查看全部</button>
        </div>
        <div class="mt-2 space-y-1.5 text-xs">
          ${awaitingList.slice(0, 5).map(w => `
            <div class="flex items-center justify-between bg-white/90 px-2.5 py-1.5 rounded-lg border border-violet-200 gap-2">
              <span class="truncate"><strong class="badge-mono text-violet-800">${esc(w.workspace_id)}</strong> ${esc(w.name)} (Epoch ${w.current_epoch})</span>
              <button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-violet-700 text-white shrink-0">响应</button>
            </div>
          `).join('') || '<div class="text-slate-400">暂无待响应工作区</div>'}
        </div>
      </div>
      <div class="p-4 rounded-2xl border shadow-sm ${maintenanceNodes.length || drainingList.length ? 'bg-amber-50/70 border-amber-200' : 'bg-white border-slate-200'}">
        <div class="flex items-center justify-between gap-2">
          <span class="text-xs font-semibold ${maintenanceNodes.length || drainingList.length ? 'text-amber-800' : 'text-slate-600'}">待维护节点 (${maintenanceNodes.length})</span>
          <button type="button" data-kpi-tab="topology" class="px-2 py-0.5 rounded border border-amber-200 bg-white text-amber-800 hover:bg-amber-50 text-[11px]">查看全部</button>
        </div>
        <div class="mt-2 space-y-1.5 text-xs">
          ${maintenanceNodes.slice(0, 4).map(n => {
            const adm = ADMIN_META[n.admin_status]?.label || n.admin_status;
            const hlth = HEALTH_META[n.health_status]?.label || n.health_status;
            const hostedCnt = state.allWorkspaces.filter(w => w.assigned_node_id === n.node_id).length;
            return `
              <div class="flex items-center justify-between bg-white/90 px-2.5 py-1.5 rounded-lg border border-amber-200 gap-2">
                <span class="truncate"><strong class="text-amber-900">${esc(n.name)}</strong> · ${esc(adm)}/${esc(hlth)} · 托管 ${hostedCnt}</span>
                <button type="button" data-action="view-host" data-id="${esc(n.node_id)}" class="px-2 py-0.5 rounded border border-amber-300 bg-amber-50 text-amber-800 shrink-0">详情</button>
              </div>`;
          }).join('') || ''}
          ${drainingList.slice(0, 3).map(w => `
            <div class="flex items-center justify-between bg-white/90 px-2.5 py-1.5 rounded-lg border border-amber-200 gap-2">
              <span class="truncate">待迁出 <strong class="badge-mono">${esc(w.workspace_id)}</strong> (${esc(w.assigned_node_id || '-')})</span>
              <button type="button" data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-amber-600 text-white shrink-0">迁出</button>
            </div>
          `).join('')}
          ${!maintenanceNodes.length && !drainingList.length ? '<div class="text-slate-400">全部节点运行正常</div>' : ''}
        </div>
      </div>
    `;
  }

  const runtimeEl = document.getElementById('overview-runtime-strip');
  if (runtimeEl) {
    const rt = ov.runtime || {};
    const ctrlOk = rt.ready !== false && rt.live !== false;
    const activeMigs = ov.active_migrations ?? state.migrations.filter(m => !['SUCCEEDED', 'FAILED', 'ROLLED_BACK'].includes(m.phase)).length;
    const curVer = state.updateStatus?.control_version || '--';
    const profilesMap = new Map();
    state.nodes.forEach(n => {
      (n.host_info?.agent_profiles || []).forEach(p => {
        if (!p?.id) return;
        if (!profilesMap.has(p.id)) {
          profilesMap.set(p.id, { id: p.id, version: p.version || '', availableNodes: [], totalNodes: 0 });
        }
        const entry = profilesMap.get(p.id);
        entry.totalNodes += 1;
        if (p.available) entry.availableNodes.push(n.name || n.node_id);
        if (!entry.version && p.version) entry.version = p.version;
      });
    });
    if (!profilesMap.size && Array.isArray(state.clusterProfiles)) {
      state.clusterProfiles.forEach(item => {
        const p = item?.profile;
        if (!p?.id) return;
        profilesMap.set(p.id, {
          id: p.id,
          version: p.version || '',
          availableNodes: p.available ? [item.node_name || item.node_id || '可用节点'] : [],
          totalNodes: 1,
        });
      });
    }
    const profileChips = [...profilesMap.values()];

    runtimeEl.innerHTML = `
      <div class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm flex flex-wrap items-center justify-between gap-3 text-xs">
        <div class="space-y-1 min-w-0">
          <div class="flex flex-wrap items-center gap-2">
            <span class="font-semibold text-slate-800">控制面状态</span>
            <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${ctrlOk ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-amber-50 text-amber-700 border-amber-200'}">${ctrlOk ? '运行正常' : '降级中'}</span>
            ${state.updateStatus?.control_hosting_mode ? hostingBadgeHtml(state.updateStatus.control_hosting_mode) : ''}
            <span class="badge-mono text-[11px] text-slate-500">v${esc(curVer)}</span>
          </div>
          <div class="text-slate-500">活跃任务 ${rt.active_tasks ?? 0} · 待处理 ${rt.pending_operations ?? 0} · 进行中迁移 ${activeMigs} · 事件队列 ${rt.hub_queued ?? 0}</div>
        </div>
        <div class="flex flex-wrap items-center gap-2">
          <button type="button" data-action="open-topo-migrations" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-medium">迁移记录 (${state.migrations.length})</button>
          <button type="button" data-action="open-update-drawer" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-700 font-medium">版本与升级</button>
        </div>
      </div>
      <div class="bg-white p-4 rounded-2xl border border-slate-200 shadow-sm space-y-2 text-xs">
        <div class="flex items-center justify-between gap-2">
          <span class="font-semibold text-slate-800">集群智能体能力分布</span>
          <span class="text-[11px] text-slate-500">${profileChips.length ? `已探测 ${profileChips.length} 类配置` : '等待节点上报'}</span>
        </div>
        <div class="flex flex-wrap gap-1.5">
          ${profileChips.map(p => `
            <span class="px-2 py-1 rounded-lg border ${p.availableNodes.length ? 'border-indigo-200 bg-indigo-50/70 text-indigo-800' : 'border-slate-200 bg-slate-50 text-slate-500'} text-[11px]" title="${esc(p.availableNodes.join(', '))}">
              <strong class="badge-mono">${esc(p.id)}</strong>${p.version ? ` v${esc(p.version)}` : ''} · ${p.availableNodes.length}/${p.totalNodes} 节点可用
            </span>
          `).join('') || '<span class="text-slate-400">暂无已上报的智能体能力</span>'}
        </div>
      </div>
    `;
  }

  renderCharts(ov);
}

function renderCharts(ov) {
  if (typeof Chart === 'undefined') return;
  const nodeCtx = document.getElementById('chart-nodes');
  const statusCtx = document.getElementById('chart-status');
  if (!nodeCtx || !statusCtx) return;

  const nodeIds = state.nodes.map(n => n.node_id);
  const labels = state.nodes.map(n => n.name || n.node_id);
  const usedSlotPct = state.nodes.map(n => Math.round((n.used_slots / Math.max(1, n.max_slots)) * 100));
  const reservedSlotPct = state.nodes.map(n => Math.round(((n.reserved_slots || 0) / Math.max(1, n.max_slots)) * 100));
  const diskPct = state.nodes.map(n => Math.round((n.disk_used_mb / Math.max(1, n.disk_total_mb)) * 100));

  if (state.charts.nodes) {
    state.charts.nodes.data.labels = labels;
    state.charts.nodes._nodeIds = nodeIds;
    state.charts.nodes.data.datasets[0].data = usedSlotPct;
    state.charts.nodes.data.datasets[1].data = reservedSlotPct;
    state.charts.nodes.data.datasets[2].data = diskPct;
    state.charts.nodes.update('none');
  } else {
    const nodeChart = new Chart(nodeCtx, {
      type: 'bar',
      data: {
        labels,
        datasets: [
          { label: '已用槽位 (%)', data: usedSlotPct, backgroundColor: '#4f46e5', borderRadius: 4, stack: 'slots' },
          { label: '预留槽位 (%)', data: reservedSlotPct, backgroundColor: '#a5b4fc', borderRadius: 4, stack: 'slots' },
          { label: '磁盘使用率 (%)', data: diskPct, backgroundColor: '#06b6d4', borderRadius: 4, stack: 'disk' },
        ],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        onClick: (_, elements) => {
          if (!elements?.length) return;
          const idx = elements[0].index;
          const targetId = state.charts.nodes?._nodeIds?.[idx];
          if (!targetId) return;
          const fn = document.getElementById('filter-node');
          if (fn) fn.value = targetId;
          switchTab('workspaces');
          refreshData();
        },
        scales: { x: { stacked: true }, y: { stacked: true, beginAtZero: true, max: 100 } },
      },
    });
    nodeChart._nodeIds = nodeIds;
    state.charts.nodes = nodeChart;
  }

  const sb = ov.status_breakdown || {};
  const counts = WORKSPACE_STATES.map(s => sb[s] || 0);
  const statusLabels = WORKSPACE_STATES.map(s => (WS_STATUS_META[s] ? WS_STATUS_META[s].label : s));
  const colors = ['#f59e0b', '#10b981', '#8b5cf6', '#06b6d4', '#4f46e5', '#64748b', '#14b8a6', '#e11d48'];
  if (state.charts.status) {
    state.charts.status.data.labels = statusLabels;
    state.charts.status.data.datasets[0].data = counts;
    state.charts.status.update('none');
  } else {
    state.charts.status = new Chart(statusCtx, {
      type: 'doughnut',
      data: {
        labels: statusLabels,
        datasets: [{ data: counts, backgroundColor: colors }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        onClick: (_, elements) => {
          if (!elements?.length) return;
          const stKey = WORKSPACE_STATES[elements[0].index];
          if (!stKey) return;
          const fs = document.getElementById('filter-status');
          if (fs) fs.value = stKey;
          switchTab('workspaces');
          refreshData();
        },
        plugins: { legend: { position: 'bottom', labels: { boxWidth: 10, font: { size: 11 } } } },
      },
    });
  }
}

function renderNodeSelectors() {
  const nodeBasicSig = state.nodes.map(n => `${n.node_id}:${n.name}`).join('|');
  const filterNode = document.getElementById('filter-node');
  if (filterNode && filterNode.dataset.sig !== nodeBasicSig) {
    filterNode.dataset.sig = nodeBasicSig;
    const prev = filterNode.value || 'all';
    filterNode.innerHTML = '<option value="all">全部节点</option>' +
      state.nodes.map(n => `<option value="${esc(n.node_id)}">${esc(n.name)} (${esc(n.node_id)})</option>`).join('');
    filterNode.value = prev;
  }

  const filterGroup = document.getElementById('filter-group');
  if (filterGroup) {
    const groups = [...new Set(state.allWorkspaces.map(w => String(w.owner_group || '').trim()).filter(Boolean))].sort();
    const groupSig = groups.join('|');
    if (filterGroup.dataset.sig !== groupSig) {
      filterGroup.dataset.sig = groupSig;
      const prev = filterGroup.value || 'all';
      filterGroup.innerHTML = '<option value="all">全部分组</option>' +
        groups.map(g => `<option value="${esc(g)}">${esc(g)}</option>`).join('');
      if ([...filterGroup.options].some(o => o.value === prev)) {
        filterGroup.value = prev;
      } else {
        filterGroup.value = 'all';
      }
    }
  }

  const auditNode = document.getElementById('audit-filter-node');
  if (auditNode && auditNode.dataset.sig !== nodeBasicSig) {
    auditNode.dataset.sig = nodeBasicSig;
    const prev = auditNode.value || 'all';
    auditNode.innerHTML = '<option value="all">全部节点</option>' +
      state.nodes.map(n => `<option value="${esc(n.node_id)}">${esc(n.name)} (${esc(n.node_id)})</option>`).join('');
    if ([...auditNode.options].some(o => o.value === prev)) {
      auditNode.value = prev;
    }
  }

  const newWsNode = document.getElementById('new-ws-node-select');
  if (newWsNode) {
    const createNodeSig = state.nodes
      .map(n => `${n.node_id}:${n.name}:${n.admin_status}:${n.health_status}:${n.available_slots}/${n.max_slots}`)
      .join('|');
    if (newWsNode.dataset.sig !== createNodeSig) {
      newWsNode.dataset.sig = createNodeSig;
      const prev = newWsNode.value || '';
      newWsNode.innerHTML = '<option value="">留空，进入待调度池</option>' +
        state.nodes.map(n => {
          const disabled = n.admin_status !== 'ONLINE' || n.health_status !== 'HEALTHY' ? 'disabled' : '';
          return `<option value="${esc(n.node_id)}" ${disabled}>${esc(n.name)} (${esc(n.node_id)}) · 空闲 ${n.available_slots}/${n.max_slots}</option>`;
        }).join('');
      newWsNode.value = prev;
      updateCreateDefaultsUI();
    }
  }
}

function resolvePrimaryWsAction(w) {
  const ver = w.version ?? 0;
  if (w.status === 'AWAITING_INPUT' && w.assigned_node_id) {
    return {
      kind: 'console',
      html: `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-violet-600 text-white hover:bg-violet-700 font-semibold">响应</button>`,
    };
  }
  if (w.status === 'PAUSED') {
    return {
      kind: 'resume',
      html: `<button type="button" data-action="ws-action" data-act="RESUME" data-ver="${ver}" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-emerald-600 text-white hover:bg-emerald-700 font-semibold">恢复</button>`,
    };
  }
  if (w.status === 'BLOCKED') {
    return {
      kind: 'detail',
      html: `<button type="button" data-action="open-detail" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-rose-600 text-white hover:bg-rose-700 font-semibold">排查</button>`,
    };
  }
  if (w.status === 'ACTIVE' || w.status === 'IDLE' || w.status === 'UNBOUND') {
    return {
      kind: 'console',
      html: `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-slate-900 text-white hover:bg-slate-800 font-semibold">控制台</button>`,
    };
  }
  return {
    kind: 'files',
    html: `<button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-emerald-600 text-white hover:bg-emerald-700 font-semibold">文件</button>`,
  };
}

function workspaceActionsHtml(w) {
  const idAttr = esc(w.workspace_id);
  const primary = resolvePrimaryWsAction(w);
  const isMenuOpen = state.openRowMenuWsId === w.workspace_id;
  const secondary2xl = primary.kind !== 'files'
    ? `<button type="button" data-action="open-files" data-id="${idAttr}" class="ws-act-btn hidden 2xl:inline-flex border border-emerald-200 bg-emerald-50 text-emerald-700 hover:bg-emerald-100">文件</button>`
    : `<button type="button" data-action="open-migrate" data-id="${idAttr}" class="ws-act-btn hidden 2xl:inline-flex border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100">迁移</button>`;
  const detailBtn = primary.kind !== 'detail'
    ? `<button type="button" data-action="open-detail" data-id="${idAttr}" class="ws-act-btn hidden xl:inline-flex border border-slate-200 bg-white text-slate-700 hover:bg-slate-50">编排</button>`
    : '';
  const btns = [
    primary.html,
    detailBtn,
    secondary2xl,
    `<button type="button" data-action="toggle-ws-menu" data-id="${idAttr}" aria-haspopup="menu" aria-expanded="${isMenuOpen ? 'true' : 'false'}" class="ws-act-more-btn" title="更多操作">···</button>`,
  ].filter(Boolean);
  return `<div class="ws-act-bar">${btns.join('')}</div>`;
}

function closeWsRowMenu() {
  state.openRowMenuWsId = null;
  const menu = document.getElementById('ws-row-menu');
  if (menu) {
    menu.classList.add('hidden');
    menu.setAttribute('aria-hidden', 'true');
    menu.innerHTML = '';
  }
  document.querySelectorAll('[data-action="toggle-ws-menu"][aria-expanded="true"]').forEach(el => {
    el.setAttribute('aria-expanded', 'false');
  });
}

function positionWsRowMenu(anchorBtn) {
  const menu = document.getElementById('ws-row-menu');
  if (!menu || !anchorBtn) return;
  const rect = anchorBtn.getBoundingClientRect();
  const mw = menu.offsetWidth || 192;
  const mh = Math.min(menu.offsetHeight || 240, window.innerHeight - 16);
  const left = Math.max(8, Math.min(window.innerWidth - mw - 8, rect.right - mw));
  const openUp = rect.bottom + mh + 10 > window.innerHeight && rect.top - mh - 6 > 8;
  const rawTop = openUp ? rect.top - mh - 6 : rect.bottom + 6;
  const top = Math.max(8, Math.min(window.innerHeight - mh - 8, rawTop));
  menu.style.left = `${Math.round(left)}px`;
  menu.style.top = `${Math.round(top)}px`;
}

function buildWsRowMenuHtml(w) {
  const idAttr = esc(w.workspace_id);
  const ver = w.version ?? 0;
  const items = [
    '<div class="ws-menu-header">工作区视图</div>',
    `<button type="button" role="menuitem" data-action="open-files" data-id="${idAttr}" class="ws-menu-item"><span>文件浏览</span></button>`,
    `<button type="button" role="menuitem" data-action="open-detail" data-id="${idAttr}" class="ws-menu-item"><span>任务编排</span></button>`,
    `<button type="button" role="menuitem" data-action="open-context" data-id="${idAttr}" class="ws-menu-item"><span>上下文与产物</span></button>`,
    `<button type="button" role="menuitem" data-action="view-states" data-id="${idAttr}" class="ws-menu-item"><span>检查点历史</span></button>`,
    `<button type="button" role="menuitem" data-action="open-patch" data-id="${idAttr}" class="ws-menu-item"><span>工作区设置</span></button>`,
  ];
  const consoleLabel = w.assigned_node_id
    ? (['ACTIVE', 'AWAITING_INPUT', 'IDLE'].includes(w.status) ? '交互控制台' : '控制台历史快照')
    : '按需交互控制台';
  items.push(`<button type="button" role="menuitem" data-action="open-console" data-id="${idAttr}" class="ws-menu-item"><span>${consoleLabel}</span></button>`);
  items.push('<div class="ws-menu-divider"></div>');
  items.push('<div class="ws-menu-header">生命周期与调度</div>');
  if (w.status === 'IDLE' || w.status === 'BLOCKED') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="START" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>启动运行</span></button>`);
  } else if (w.status === 'ACTIVE' || w.status === 'AWAITING_INPUT') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="PAUSE" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>暂停工作区</span></button>`);
  } else if (w.status === 'PAUSED') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="RESUME" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>恢复工作区</span></button>`);
  }
  const migrateText = w.status === 'UNBOUND' ? '派发到节点' : '迁移与解绑';
  items.push(`<button type="button" role="menuitem" data-action="open-migrate" data-id="${idAttr}" class="ws-menu-item"><span>${migrateText}</span></button>`);
  items.push('<div class="ws-menu-divider"></div>');
  items.push(`<button type="button" role="menuitem" data-action="del-workspace" data-id="${idAttr}" class="ws-menu-item ws-menu-item-danger"><span>删除工作区</span></button>`);
  return items.join('');
}

function openWsRowMenu(wsId, anchorBtn) {
  const w = state.workspaces.find(item => item.workspace_id === wsId)
    || state.allWorkspaces.find(item => item.workspace_id === wsId);
  const menu = document.getElementById('ws-row-menu');
  if (!w || !menu) return;

  state.openRowMenuWsId = wsId;
  document.querySelectorAll('[data-action="toggle-ws-menu"]').forEach(el => {
    el.setAttribute('aria-expanded', el.dataset.id === wsId ? 'true' : 'false');
  });

  menu.innerHTML = buildWsRowMenuHtml(w);
  menu.classList.remove('hidden');
  menu.setAttribute('aria-hidden', 'false');
  positionWsRowMenu(anchorBtn);
}

function renderWorkspaces() {
  const filterGroup = document.getElementById('filter-group')?.value || 'all';
  const filterQ = document.getElementById('filter-q')?.value?.trim() || '';
  const filterStatus = document.getElementById('filter-status')?.value || 'all';
  const filterPrio = document.getElementById('filter-priority')?.value || 'all';
  const filterNode = document.getElementById('filter-node')?.value || 'all';
  const anyFilter = Boolean(
    filterQ || filterStatus !== 'all' || filterPrio !== 'all' || filterNode !== 'all' || filterGroup !== 'all'
  );
  document.getElementById('filter-reset-btn')?.classList.toggle('hidden', !anyFilter);

  const visibleWorkspaces = filterGroup === 'all'
    ? state.workspaces
    : state.workspaces.filter(w => String(w.owner_group || '').trim() === filterGroup);

  if (state.openRowMenuWsId) {
    const openWs = visibleWorkspaces.find(w => w.workspace_id === state.openRowMenuWsId);
    const menu = document.getElementById('ws-row-menu');
    if (!openWs) {
      closeWsRowMenu();
    } else if (menu && !menu.classList.contains('hidden')) {
      menu.innerHTML = buildWsRowMenuHtml(openWs);
    }
  }
  const tbody = document.getElementById('workspaces-tbody');
  if (tbody) {
    tbody.innerHTML = visibleWorkspaces.map(w => {
      const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100 text-slate-700' };
      const gitLabel = w.git_source?.source === 'EXTERNAL'
        ? `外部仓库: ${w.git_source.repo_url || '-'}`
        : `内置仓库 (${w.git_source?.base_ref || 'main'})`;
      const policyLabel = w.retention_policy?.mode === 'GOAL_DECLARED_FILES'
        ? `白名单保留 (${(w.retention_policy.allow_globs || []).length} 条)`
        : '仅保留上下文';
      const headShort = w.head_commit_sha ? w.head_commit_sha.slice(0, 8) : '--';
      const digestShort = w.context_digest_sha256 ? w.context_digest_sha256.slice(0, 8) : '--';
      const blockedDetail = w.status === 'BLOCKED' ? getWorkspaceBlockedDetail(w) : '';
      return `
        <tr class="border-b border-slate-100 text-xs hover:bg-slate-50/70">
          <td class="py-3 px-3 max-w-[340px] xl:max-w-md min-w-[190px]">
            <button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="group inline-flex flex-wrap items-center gap-1.5 text-left max-w-full" title="点击打开文件浏览">
              <span class="badge-mono font-bold text-indigo-700 group-hover:underline shrink-0">${esc(w.workspace_id)}</span>
              <span class="font-semibold text-slate-900 group-hover:text-indigo-700 group-hover:underline truncate">${esc(w.name)}</span>
            </button>
            <div class="text-[11px] text-slate-600 truncate mt-0.5" title="${esc(w.common_goal)}">${esc(w.common_goal)}</div>
            <div class="badge-mono text-[10px] text-slate-400 truncate mt-0.5">${esc(gitLabel)} · workspaces/${esc(w.work_dir || w.workspace_id)} · ${esc(policyLabel)}</div>
          </td>
          <td class="py-3 px-3 whitespace-nowrap">
            <div class="flex items-center gap-1">
              <span class="px-2 py-0.5 rounded bg-slate-100 font-semibold">${esc(w.priority)}</span>
              ${w.owner_group ? `<span class="px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 text-[10px]">${esc(w.owner_group)}</span>` : ''}
            </div>
            <div class="text-[11px] text-slate-500 mt-1">Epoch ${w.current_epoch} · v${w.context_revision}</div>
          </td>
          <td class="py-3 px-3 whitespace-nowrap">
            <span class="px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}">${esc(sm.label)}</span>
            ${w.pending_interaction ? '<div class="text-[10px] text-violet-700 font-semibold mt-1">等待人工响应</div>' : ''}
            ${blockedDetail ? `<div class="text-[10px] text-rose-600 mt-1 max-w-[190px] truncate" title="${esc(blockedDetail)}">${esc(blockedDetail)}</div>` : ''}
            ${w.active_item_id ? `<div class="badge-mono text-[10px] text-slate-500 mt-0.5 max-w-[160px] truncate" title="${esc(w.active_item_id)}">当前项: ${esc(w.active_item_id)}</div>` : ''}
          </td>
          <td class="py-3 px-3 badge-mono whitespace-nowrap">
            ${w.assigned_node_id ? `<button type="button" data-action="inspect-node" data-id="${esc(w.assigned_node_id)}" class="inline-block max-w-[150px] xl:max-w-[200px] truncate align-bottom text-indigo-700 hover:underline font-semibold" title="${esc(w.assigned_node_id)}">${esc(w.assigned_node_id)}</button>` : '<span class="text-amber-600">待调度池</span>'}
          </td>
          <td class="hidden 2xl:table-cell py-3 px-3 badge-mono text-[11px] text-slate-600 whitespace-nowrap">
            <div>SHA: ${esc(headShort)}</div>
            <div>Digest: ${esc(digestShort)}</div>
          </td>
          <td class="py-3 px-3 text-right whitespace-nowrap w-[1%]">
            ${workspaceActionsHtml(w)}
          </td>
        </tr>
      `;
    }).join('') || `<tr><td colspan="6" class="py-8 text-center text-xs text-slate-400">${anyFilter ? '无符合筛选条件的工作区，可点击重置' : '暂无工作区'}</td></tr>`;
  }

  const kanban = document.getElementById('workspaces-kanban-wrap');
  if (kanban) {
    const colsToShow = state.kanbanHideEmpty
      ? WORKSPACE_STATES.filter(st => visibleWorkspaces.some(w => w.status === st))
      : WORKSPACE_STATES;
    kanban.innerHTML = colsToShow.map(st => {
      const sm = WS_STATUS_META[st];
      const list = visibleWorkspaces.filter(w => w.status === st);
      return `
        <div class="kanban-col bg-slate-100/70 border border-slate-200 rounded-2xl p-2.5 flex flex-col gap-2">
          <div class="flex items-center justify-between px-1 py-1">
            <span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}">${esc(sm.label)}</span>
            <span class="text-xs font-bold text-slate-500">${list.length}</span>
          </div>
          <div class="space-y-2 flex-1">
            ${list.map(w => `
              <div class="bg-white p-2.5 rounded-xl border border-slate-200 shadow-sm space-y-1.5 text-xs">
                <div class="flex items-center justify-between">
                  <span class="badge-mono font-bold text-indigo-700">${esc(w.workspace_id)}</span>
                  <span class="text-[10px] px-1.5 py-0.5 rounded bg-slate-100 font-semibold">${esc(w.priority)}</span>
                </div>
                <button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="font-semibold text-slate-900 hover:text-indigo-700 hover:underline truncate block w-full text-left" title="点击打开文件浏览">${esc(w.name)}</button>
                <div class="text-[11px] text-slate-500 truncate">${esc(w.common_goal)}</div>
                <div class="text-[11px] text-slate-500 flex justify-between gap-1">
                  <span>Epoch ${w.current_epoch} · v${w.context_revision}</span>
                  ${w.assigned_node_id ? `<button type="button" data-action="inspect-node" data-id="${esc(w.assigned_node_id)}" class="badge-mono text-indigo-700 hover:underline truncate max-w-[110px]">${esc(w.assigned_node_id)}</button>` : '<span class="badge-mono text-amber-600">待调度</span>'}
                </div>
                <div class="flex gap-1 pt-1">
                  <button data-action="open-files" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-medium">文件</button>
                  <button data-action="open-detail" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded border border-slate-200 text-[11px]">编排</button>
                  <button data-action="open-console" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded bg-slate-900 text-white text-[11px]">${w.status === 'AWAITING_INPUT' ? '响应' : '控制台'}</button>
                </div>
              </div>
            `).join('') || '<div class="text-[11px] text-slate-400 text-center py-4">空</div>'}
          </div>
        </div>
      `;
    }).join('') || '<div class="p-8 text-center text-xs text-slate-400 w-full">暂无匹配的工作区</div>';
  }
}

// ---------------------------------------------------------------------------
// 3-Tier Workspace Detail Slide-Over (WorkTask & TaskItem Orchestrator)
// ---------------------------------------------------------------------------

async function openWsDetail(wsId) {
  state.openWsId = wsId;
  const el = document.getElementById('ws-detail-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
  const body = document.getElementById('ws-detail-body');
  if (body && (!state.wsDetail || state.wsDetail.workspace?.workspace_id !== wsId)) {
    body.innerHTML = '<div class="text-slate-400 text-center py-8">正在加载工作区编排详情...</div>';
  }
  loadWorkspaceGitStatus(wsId, { refreshRemote: false, scope: 'all', silent: true });
  try {
    const [detail, ctx, wsRes] = await Promise.all([
      api.getWorkspaceDetail(wsId),
      api.getWorkspaceContext(wsId).catch(() => null),
      api.getWorkspaceResources(wsId).catch(() => null),
    ]);
    state.wsDetail = detail;
    state.wsDetailCtx = ctx;
    if (wsRes) state.wsResourcesById[wsId] = wsRes;
    renderWsDetail();
  } catch (err) {
    toast(err.message, true);
  }
}

async function loadWorkspaceGitStatus(
  wsId,
  { refreshRemote = false, scope = 'all', force = false, silent = true } = {}
) {
  if (!wsId) return null;
  const reqSeq = (state.wsGitStatusSeq[wsId] || 0) + 1;
  state.wsGitStatusSeq[wsId] = reqSeq;
  state.wsGitStatusInflight[wsId] = (state.wsGitStatusInflight[wsId] || 0) + 1;
  state.wsGitStatusLoading[wsId] = true;
  if (feState.open && feState.wsId === wsId) {
    feRenderStatusBanners(feCurrentWorkspace(), feState.treeData);
  }
  if (state.openWsId === wsId && state.wsDetail?.workspace?.workspace_id === wsId) {
    renderWsDetail({ preserveForm: true });
  }
  try {
    const resp = await api.getWorkspaceGitStatus(wsId, { refreshRemote, scope, force });
    if (state.wsGitStatusSeq[wsId] !== reqSeq) {
      return resp;
    }
    const prev = state.wsGitStatusById[wsId];
    if (prev && scope === 'workspace' && resp.data_repo?.source === 'CONTROL_CACHE' && prev.data_repo?.source === 'AGENT_LIVE') {
      resp.data_repo = prev.data_repo;
    }
    if (prev && scope === 'data' && resp.workspace_repo?.source === 'CONTROL_CACHE' && prev.workspace_repo?.source === 'AGENT_LIVE') {
      resp.workspace_repo = prev.workspace_repo;
    }
    state.wsGitStatusById[wsId] = resp;
    if (!silent) {
      const checkedRepos = [];
      if (scope === 'all' || scope === 'workspace') checkedRepos.push(resp.workspace_repo);
      if ((scope === 'all' || scope === 'data') && resp.data_repo?.enabled) checkedRepos.push(resp.data_repo);
      const unreachable = checkedRepos.find(r => r?.sync_state === 'REMOTE_UNREACHABLE');
      const fallbackCache = checkedRepos.find(r => r?.source === 'CONTROL_CACHE');
      if (unreachable) {
        toast(`远端 Git 核对失败：${unreachable.error || '远端不可达'}`, true);
      } else if (fallbackCache) {
        toast(fallbackCache.error || '节点暂不可用，已回退为控制面缓存', true);
      } else {
        toast(refreshRemote ? '已完成远端 Git 状态核对' : '已刷新 Git 状态');
      }
    }
    return resp;
  } catch (err) {
    if (!silent && state.wsGitStatusSeq[wsId] === reqSeq) {
      toast(`获取 Git 状态失败：${err.message}`, true);
    }
    return null;
  } finally {
    const remaining = Math.max(0, (state.wsGitStatusInflight[wsId] || 1) - 1);
    state.wsGitStatusInflight[wsId] = remaining;
    state.wsGitStatusLoading[wsId] = remaining > 0;
    if (feState.open && feState.wsId === wsId) {
      feRenderStatusBanners(feCurrentWorkspace(), feState.treeData);
    }
    if (state.openWsId === wsId && state.wsDetail?.workspace?.workspace_id === wsId) {
      renderWsDetail({ preserveForm: true });
    }
    if (state.liveConsole?.open && state.liveConsole.wsId === wsId) {
      renderWorkspaceConsoleGitPill();
    }
  }
}

function renderGitLocalBadge(repo) {
  if (!repo) {
    return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-500 border border-slate-200 font-medium">检测中...</span>';
  }
  if (!repo.enabled || repo.source === 'DISABLED') {
    return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-500 border border-slate-200">未启用</span>';
  }
  if (repo.source === 'CONTROL_CACHE') {
    if (repo.scope === 'DATA' && (repo.dirty_count || 0) > 0) {
      return `<span class="px-1.5 py-0.5 rounded bg-amber-50 text-amber-800 border border-amber-200 font-medium" title="来自控制面离线缓存，节点上线后可实时核对分类明细">离线缓存 · ${repo.dirty_count} 项未提交</span>`;
    }
    return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200" title="节点未在线，当前为控制面缓存，无法实时扫描本地工作树">离线缓存</span>';
  }
  if (!repo.is_git_repo) {
    return `<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200" title="${esc(repo.error || '当前目录不是独立 Git 仓库')}">非 Git 仓库</span>`;
  }
  if ((repo.conflicted_count || 0) > 0) {
    const tip = `存在 ${repo.conflicted_count} 项合并冲突（共 ${repo.dirty_count} 项未提交）`;
    return `<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-800 border border-rose-300 font-semibold" title="${esc(tip)}">存在 ${repo.conflicted_count} 项合并冲突</span>`;
  }
  if ((repo.dirty_count || 0) > 0) {
    const tip = `暂存 ${repo.staged_count || 0} · 未暂存 ${repo.unstaged_count || 0} · 未跟踪 ${repo.untracked_count || 0} · 冲突 ${repo.conflicted_count || 0}`;
    return `<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-900 border border-amber-300 font-semibold" title="${esc(tip)}">本地 ${repo.dirty_count} 项未提交</span>`;
  }
  const rtHint =
    (repo.filtered_runtime_count || 0) > 0
      ? `本地无未提交改动（已自动过滤 ${repo.filtered_runtime_count} 项 TaskFlow 运行态文件）`
      : '本地工作树无未提交改动';
  return `<span class="px-1.5 py-0.5 rounded bg-emerald-100 text-emerald-800 border border-emerald-200 font-semibold" title="${esc(rtHint)}">本地干净</span>`;
}

function renderGitRemoteBadge(repo) {
  if (!repo) {
    return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-500 border border-slate-200">远端检测中...</span>';
  }
  if (!repo.enabled || repo.source === 'DISABLED') {
    return '';
  }
  if (!repo.is_git_repo && repo.source === 'AGENT_LIVE') {
    return '';
  }
  const st = repo.sync_state || 'UNKNOWN';
  const refLabel = repo.remote_ref ? ` (${repo.remote_ref})` : '';
  const liveTip = repo.remote_checked_live
    ? `已直连远端核对${repo.remote_checked_at ? ` · ${repo.remote_checked_at}` : ''}`
    : '基于本地跟踪引用，点击「检查远端」直连核对';

  switch (st) {
    case 'IN_SYNC':
      return `<span class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 font-semibold" title="${esc(`与远端${refLabel}一致 · ${liveTip}`)}">与远端一致${repo.remote_checked_live ? ' ✓' : ''}</span>`;
    case 'AHEAD':
      return `<span class="px-1.5 py-0.5 rounded bg-sky-100 text-sky-800 border border-sky-300 font-semibold" title="${esc(`领先远端${refLabel} ${repo.ahead_count ?? '?'} 个提交 · ${liveTip}`)}">领先远端 ${repo.ahead_count ?? '?'} 个提交（待推送）</span>`;
    case 'BEHIND':
      return `<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-900 border border-amber-300 font-semibold" title="${esc(`落后远端${refLabel} ${repo.behind_count ?? '?'} 个提交 · ${liveTip}`)}">落后远端 ${repo.behind_count ?? '?'} 个提交</span>`;
    case 'DIVERGED':
      return `<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-800 border border-rose-300 font-semibold" title="${esc(`与远端${refLabel}分叉 · ${liveTip}`)}">与远端分叉（↑${repo.ahead_count ?? '?'} / ↓${repo.behind_count ?? '?'}）</span>`;
    case 'NO_REMOTE':
      return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200 font-medium">仅本地仓库（无远端）</span>';
    case 'NO_TRACKING_REF': {
      const aheadTxt = repo.ahead_count ? `（本地 ${repo.ahead_count} 提交）` : '';
      return `<span class="px-1.5 py-0.5 rounded bg-cyan-100 text-cyan-800 border border-cyan-300 font-semibold" title="${esc(`远端尚无对应跟踪分支${refLabel} · ${liveTip}`)}">分支尚未推送远端${aheadTxt}</span>`;
    }
    case 'DETACHED_HEAD':
      return '<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-900 border border-amber-300 font-semibold">游离 HEAD</span>';
    case 'UNBORN_BRANCH':
      return '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200 font-medium">空仓库（无提交）</span>';
    case 'REMOTE_UNREACHABLE':
      return `<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-800 border border-rose-300 font-semibold" title="${esc(repo.error || '远端探测失败')}">远端校验失败</span>`;
    default: {
      const suffix = repo.source === 'CONTROL_CACHE' ? '（离线缓存）' : '';
      return `<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 border border-slate-200" title="${esc(repo.error || '暂无法实时判断远端一致性')}">远端状态未知${suffix}</span>`;
    }
  }
}

function renderGitDirtySamplePanel(repo) {
  if (!repo || !repo.dirty_count) return '';
  const sample = Array.isArray(repo.dirty_sample) ? repo.dirty_sample : [];
  const breakdown = `暂存 ${repo.staged_count || 0} · 未暂存 ${repo.unstaged_count || 0} · 未跟踪 ${repo.untracked_count || 0} · 冲突 ${repo.conflicted_count || 0}`;
  const moreHint =
    repo.dirty_count > sample.length
      ? `<div class="text-[10px] text-slate-500 mt-1">共 ${repo.dirty_count} 项未提交修改（展示前 ${sample.length} 项）</div>`
      : '';
  const rows = sample
    .map(
      entry =>
        `<div class="flex items-center gap-2 py-0.5 font-mono text-[11px]"><span class="px-1 rounded bg-slate-200/80 text-slate-800 font-bold shrink-0">${esc(entry.code)}</span><span class="truncate text-slate-800" title="${esc(entry.path)}">${esc(entry.path)}</span></div>`
    )
    .join('');
  return `
    <div class="w-full mt-1.5 p-2 rounded-lg bg-white/90 border border-slate-200 text-[11px] text-slate-700">
      <div class="text-[10px] text-slate-500 mb-1">${esc(breakdown)}</div>
      ${rows || '<div class="text-slate-400">（来自离线缓存，暂无文件样本）</div>'}
      ${moreHint}
    </div>
  `;
}

function renderDataSyncGuidanceBanner(w, dataRepo, dsSummary = null) {
  const pds = w?.process_data_store;
  const pdsEnabled = Boolean(pds?.enabled || dataRepo?.enabled || dsSummary?.enabled);
  if (!pdsEnabled) return '';
  const policy = dsSummary?.sync_policy || pds?.sync_policy || 'AUTO_COMMIT_PUSH';
  const dirty = Number(dataRepo?.dirty_count ?? dsSummary?.dirty_count ?? w?.data_repo_dirty_count ?? 0) || 0;
  const syncState = dataRepo?.sync_state || dsSummary?.sync_state || 'UNKNOWN';
  const hints = [];
  if (policy === 'MANUAL_PUSH') {
    hints.push('当前策略为仅手动推送（MANUAL_PUSH），过程数据变更不会在后台自动推送，请确认后点击「立即推送远端」。');
  }
  if (dirty > 0) {
    hints.push(`存在 ${dirty} 个未提交变更；工作区迁移或重置前请先提交或推送中间数据目录。`);
  }
  if (syncState === 'AHEAD') {
    hints.push(`本地领先远端 ${dataRepo?.ahead_count ?? dsSummary?.ahead_count ?? '?'} 个提交，建议及时推送以免跨节点不同步。`);
  } else if (syncState === 'BEHIND') {
    hints.push(`本地落后远端 ${dataRepo?.behind_count ?? dsSummary?.behind_count ?? '?'} 个提交，可执行「拉取刷新」同步远端最新数据。`);
  } else if (syncState === 'DIVERGED') {
    hints.push('本地与远端提交分叉，请先检查提交历史并手工协调后再推送。');
  } else if (syncState === 'NO_TRACKING_REF') {
    hints.push('远端分支尚未建立追踪关联，请确认远端分支或首次推送建立追踪。');
  } else if (syncState === 'REMOTE_UNREACHABLE') {
    hints.push('远端过程数据仓库不可达，请核对凭证、分支或网络连通性。');
  }
  if (!hints.length) return '';
  const urgent = syncState === 'DIVERGED' || syncState === 'REMOTE_UNREACHABLE';
  const cls = urgent
    ? 'border-rose-200 bg-rose-50/90 text-rose-800'
    : 'border-amber-200 bg-amber-50/90 text-amber-900';
  return `<div class="w-full px-2.5 py-1.5 rounded-lg border ${cls} text-[11px] leading-relaxed"><span class="font-bold">数据同步提示：</span>${esc(hints.join(' '))}</div>`;
}

function renderWsDetailGitStatusSection(w) {
  const wsId = w.workspace_id;
  const gs = state.wsGitStatusById[wsId] || null;
  const loading = Boolean(state.wsGitStatusLoading[wsId]);
  const wsRepo = gs?.workspace_repo || null;
  const dataRepo = gs?.data_repo || null;
  const pdsEnabled = Boolean(w.process_data_store?.enabled || dataRepo?.enabled);
  const canRefreshRemote = Boolean(w.assigned_node_id && w.status !== 'MIGRATING');
  const sourceLabel = !gs
    ? '检测中...'
    : wsRepo?.source === 'AGENT_LIVE'
      ? `节点实时 (${gs.node_id || w.assigned_node_id || ''})`
      : '控制面缓存';

  const renderRow = (label, scopeKey, repo, fallbackBranch, fallbackSha, enabledFlag) => {
    if (!enabledFlag) {
      return `
        <div class="px-2.5 py-2 rounded-lg bg-white border border-slate-200 flex items-center justify-between gap-2 text-[11px]">
          <span class="font-semibold text-slate-700">${esc(label)}</span>
          <span class="text-slate-400">未启用</span>
        </div>
      `;
    }
    const branchTxt = repo?.detached_head
      ? '游离 HEAD'
      : repo?.branch || fallbackBranch || '--';
    const shaShort = (repo?.head_sha || fallbackSha || '--').slice(0, 8);
    const expKey = `${wsId}:${scopeKey}`;
    const expanded = Boolean(state.wsGitDirtyExpanded[expKey]);
    const showDirtyBtn = Boolean(repo && repo.dirty_count > 0);
    return `
      <div class="px-2.5 py-2 rounded-lg bg-white border border-slate-200 space-y-1 text-[11px]">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5 min-w-0">
            <span class="font-semibold text-slate-800">${esc(label)}</span>
            <span class="badge-mono text-slate-600">${esc(branchTxt)} @ ${esc(shaShort)}</span>
            ${renderGitLocalBadge(repo)}
            ${renderGitRemoteBadge(repo)}
          </div>
          <div class="flex items-center gap-1.5 shrink-0">
            ${
              showDirtyBtn
                ? `<button type="button" data-git-toggle-dirty="${esc(expKey)}" class="px-2 py-0.5 rounded border border-amber-300 bg-amber-50 hover:bg-amber-100 text-amber-900 font-medium">${expanded ? '收起未提交' : `查看未提交 (${repo.dirty_count})`}</button>`
                : ''
            }
            <button type="button" data-git-open-files="${esc(wsId)}" data-git-scope="${esc(scopeKey)}" class="px-2 py-0.5 rounded border border-slate-200 bg-slate-50 hover:bg-slate-100 text-slate-700 font-medium">浏览目录</button>
          </div>
        </div>
        ${repo?.error ? `<div class="text-[10px] ${repo.sync_state === 'REMOTE_UNREACHABLE' ? 'text-rose-700' : 'text-slate-500'} break-all">${esc(repo.error)}</div>` : ''}
        ${expanded ? renderGitDirtySamplePanel(repo) : ''}
      </div>
    `;
  };

  const wsFallbackBranch =
    (w.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED' && w.current_epoch > 0
      ? `ws/${w.workspace_id}/epoch-${w.current_epoch}`
      : w.git_source?.base_ref || 'main';
  const dataFallbackBranch =
    w.data_repo_branch || w.process_data_store?.work_branch || w.process_data_store?.base_ref || 'main';

  return `
    <div class="p-3 rounded-xl border border-slate-200 bg-slate-50/80 space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex items-center gap-2">
          <span class="font-bold text-slate-800">Git 状态（工作目录 / 中间数据目录）</span>
          <span class="px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px] text-slate-600">${esc(sourceLabel)}</span>
        </div>
        <button type="button" data-git-refresh-ws="${esc(wsId)}" data-git-scope="all" ${!canRefreshRemote || loading ? 'disabled' : ''} class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-white hover:bg-indigo-50 text-indigo-700 font-semibold text-[11px] disabled:opacity-40">${loading ? '核对中...' : '检查远端'}</button>
      </div>
      <div class="space-y-1.5">
        ${renderRow('工作目录', 'workspace', wsRepo, wsFallbackBranch, w.head_commit_sha, true)}
        ${renderRow('中间数据目录', 'data', dataRepo, dataFallbackBranch, w.data_repo_head_sha, pdsEnabled)}
        ${renderDataSyncGuidanceBanner(w, dataRepo)}
      </div>
    </div>
  `;
}

function renderWorkspaceConsoleGitPill() {
  const pill = document.getElementById('wc-git-pill');
  if (!pill) return;
  const wsId = state.liveConsole?.wsId;
  if (!wsId) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }
  const gs = state.wsGitStatusById[wsId];
  if (!gs) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }
  const alertStates = new Set(['AHEAD', 'BEHIND', 'DIVERGED', 'NO_TRACKING_REF', 'REMOTE_UNREACHABLE', 'DETACHED_HEAD']);
  const chips = [];
  const collect = (repo, label, scopeKey) => {
    if (!repo || !repo.enabled || repo.source !== 'AGENT_LIVE' || !repo.is_git_repo) return;
    const parts = [];
    if (repo.conflicted_count > 0) parts.push(`${repo.conflicted_count} 冲突`);
    else if (repo.dirty_count > 0) parts.push(`${repo.dirty_count} 未提交`);
    if (alertStates.has(repo.sync_state)) {
      if (repo.sync_state === 'AHEAD') parts.push(`↑${repo.ahead_count ?? '?'}`);
      else if (repo.sync_state === 'BEHIND') parts.push(`↓${repo.behind_count ?? '?'}`);
      else if (repo.sync_state === 'DIVERGED') parts.push(`分叉 ↑${repo.ahead_count ?? '?'}/↓${repo.behind_count ?? '?'}`);
      else if (repo.sync_state === 'NO_TRACKING_REF') parts.push('无远端追踪');
      else if (repo.sync_state === 'REMOTE_UNREACHABLE') parts.push('远端失败');
      else if (repo.sync_state === 'DETACHED_HEAD') parts.push('游离HEAD');
    }
    if (parts.length) {
      const urgent = repo.conflicted_count > 0 || repo.sync_state === 'DIVERGED' || repo.sync_state === 'REMOTE_UNREACHABLE';
      const cls = urgent
        ? 'border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100'
        : 'border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100';
      chips.push(
        `<button type="button" data-git-open-files="${esc(wsId)}" data-git-scope="${esc(scopeKey)}" class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${cls}" title="点击前往文件浏览器查看 Git 状态">${esc(label)}: ${esc(parts.join(' · '))}</button>`
      );
    }
  };
  collect(gs.workspace_repo, '工作目录', 'workspace');
  collect(gs.data_repo, '数据目录', 'data');
  if (!chips.length) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
  } else {
    pill.classList.remove('hidden');
    setInnerHtmlIfChanged(pill, chips.join(''));
  }
}

function formatHarvestAuditLevelMeta(level) {
  const key = String(level || '').toUpperCase();
  if (key === 'DRIFT') {
    return {
      label: '存在偏移',
      pillCls: 'border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100',
      badgeCls: 'border border-rose-200 bg-rose-50 text-rose-700',
    };
  }
  if (key === 'ATTENTION') {
    return {
      label: '待收口',
      pillCls: 'border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100',
      badgeCls: 'border border-amber-200 bg-amber-50 text-amber-800',
    };
  }
  return {
    label: '对齐健康',
    pillCls: 'border-emerald-200 bg-emerald-50 text-emerald-700 hover:bg-emerald-100',
    badgeCls: 'border border-emerald-200 bg-emerald-50 text-emerald-700',
  };
}

function formatHarvestBytes(bytes) {
  const n = Number(bytes || 0);
  if (!Number.isFinite(n) || n <= 0) return '0 B';
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KiB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MiB`;
}

async function loadWorkspaceHarvestAudit(wsId, opts = {}) {
  if (!wsId) return null;
  const refresh = Boolean(opts.refresh);
  const silent = opts.silent !== false;
  if (!refresh && state.wsHarvestAuditInflight[wsId]) {
    return state.wsHarvestAuditInflight[wsId];
  }
  const seq = (state.wsHarvestAuditSeq[wsId] || 0) + 1;
  state.wsHarvestAuditSeq[wsId] = seq;
  state.wsHarvestAuditLoading[wsId] = true;
  if (state.wsHarvestAuditModalWsId === wsId) {
    renderHarvestAuditModal(wsId);
  }
  const p = (async () => {
    try {
      const report = await api.getWorkspaceHarvestAudit(wsId, { refresh });
      if (state.wsHarvestAuditSeq[wsId] === seq && report && report.workspace_id) {
        state.wsHarvestAuditById[wsId] = report;
        delete state.wsHarvestAuditErrorToast[wsId];
      }
      return report;
    } catch (err) {
      if (state.wsHarvestAuditSeq[wsId] === seq && !silent) {
        state.wsHarvestAuditErrorToast[wsId] = err.message || '加载失败';
        toast(`加载回收审计失败: ${err.message}`, true);
      }
      return null;
    } finally {
      if (state.wsHarvestAuditSeq[wsId] === seq) {
        state.wsHarvestAuditLoading[wsId] = false;
        delete state.wsHarvestAuditInflight[wsId];
        if (state.liveConsole.wsId === wsId) {
          renderWorkspaceConsoleHarvestAuditPill();
        }
        if (state.wsHarvestAuditModalWsId === wsId) {
          renderHarvestAuditModal(wsId);
        }
      }
    }
  })();
  state.wsHarvestAuditInflight[wsId] = p;
  return p;
}

function renderWorkspaceConsoleHarvestAuditPill() {
  const pill = document.getElementById('wc-harvest-audit-pill');
  if (!pill) return;
  const wsId = state.liveConsole?.wsId;
  if (!wsId) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }
  const report = state.wsHarvestAuditById[wsId];
  if (!report) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }
  const meta = formatHarvestAuditLevelMeta(report.level);
  const totalDispatched = Number(report.pending_dispatched_drafts || 0);
  const hasExplicitAwaiting =
    report.awaiting_review_drafts !== undefined && report.awaiting_review_drafts !== null;
  const awaitingReview = hasExplicitAwaiting
    ? Number(report.awaiting_review_drafts || 0)
    : totalDispatched;
  const inFlight = hasExplicitAwaiting ? Math.max(0, totalDispatched - awaitingReview) : 0;
  const isHealthyQuiet =
    String(report.level || '').toUpperCase() === 'HEALTHY' &&
    awaitingReview === 0 &&
    inFlight === 0;
  const suffixParts = [];
  if (awaitingReview > 0) suffixParts.push(`${awaitingReview} 待验收`);
  if (inFlight > 0) suffixParts.push(`${inFlight} 推进中`);
  const suffix = suffixParts.length ? ` · ${suffixParts.join(' · ')}` : '';
  const pillCls = isHealthyQuiet
    ? 'border-slate-200 bg-slate-50 text-slate-600 hover:bg-slate-100'
    : meta.pillCls;
  const labelText = isHealthyQuiet ? `✓ ${meta.label}` : `回收: ${meta.label}${suffix}`;
  const html = `<button type="button" data-open-harvest-audit="${esc(wsId)}" class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${pillCls}" title="查看工作区轮次收割、交付同步与清理审计">${esc(labelText)}</button>`;
  pill.classList.remove('hidden');
  setInnerHtmlIfChanged(pill, html);
}

function renderHarvestAuditModal(wsId, opts = {}) {
  const preserveInputs = opts?.preserveInputs !== false;
  const targetWsId = wsId || state.wsHarvestAuditModalWsId;
  const titleEl = document.getElementById('harvest-audit-modal-title');
  const badgeEl = document.getElementById('harvest-audit-modal-badge');
  const bodyEl = document.getElementById('harvest-audit-modal-body');
  if (!bodyEl) return;

  const report = targetWsId ? state.wsHarvestAuditById[targetWsId] : null;
  const loading = Boolean(targetWsId && state.wsHarvestAuditLoading[targetWsId]);
  const syncing = Boolean(targetWsId && state.wsHarvestAuditSyncingByWs[targetWsId]);
  const cleaning = Boolean(targetWsId && state.wsHarvestAuditCleaningByWs[targetWsId]);
  const busy = loading || syncing || cleaning;
  const refreshBtn = document
    .getElementById('harvest-audit-modal')
    ?.querySelector?.('[data-harvest-action="refresh"]');
  if (refreshBtn) {
    refreshBtn.disabled = busy;
    refreshBtn.classList?.toggle?.('opacity-50', busy);
  }

  const ws = (state.allWorkspaces || []).find(w => w.workspace_id === targetWsId);
  if (titleEl) {
    titleEl.textContent = ws ? `${ws.name} · 回收健康核对` : `回收与目标对齐健康核对 (${targetWsId || '-'})`;
  }
  if (badgeEl) {
    if (report) {
      const meta = formatHarvestAuditLevelMeta(report.level);
      badgeEl.className = `px-2 py-0.5 rounded-full text-[11px] font-semibold ${meta.badgeCls}`;
      badgeEl.textContent = `${meta.label} (${report.level})`;
    } else {
      badgeEl.className = 'hidden';
      badgeEl.textContent = '';
    }
  }

  if (!report) {
    if (bodyEl.dataset) {
      bodyEl.dataset.wsId = '';
      delete bodyEl.dataset.defaultCommit;
    }
    const errToast = targetWsId ? state.wsHarvestAuditErrorToast?.[targetWsId] : null;
    bodyEl.innerHTML = `${errToast ? `<div id="ha-sync-error-banner" class="mb-2 px-3 py-2 rounded-xl border border-rose-200 bg-rose-50 text-rose-700 text-xs">${esc(errToast)}</div>` : ''}<div class="py-8 text-center text-slate-500">${loading ? '正在采集回收健康审计数据…' : '暂无审计数据，点击右上角「实时刷新」获取最新状态。'}</div>`;
    return;
  }

  const sameWs = Boolean(targetWsId && bodyEl.dataset?.wsId === targetWsId);
  const prevActive = sameWs ? document.activeElement : null;
  const prevId =
    prevActive && (prevActive.id === 'ha-sync-commit-inp' || prevActive.id === 'ha-sync-tag-inp')
      ? prevActive.id
      : null;
  const prevSelStart = sameWs && typeof prevActive?.selectionStart === 'number' ? prevActive.selectionStart : null;
  const prevSelEnd = sameWs && typeof prevActive?.selectionEnd === 'number' ? prevActive.selectionEnd : null;

  if (sameWs && preserveInputs) {
    const curCommitEl = document.getElementById('ha-sync-commit-inp');
    const curTagEl = document.getElementById('ha-sync-tag-inp');
    const prevDefaultCommit = String(bodyEl.dataset?.defaultCommit ?? '');
    const prevSaved = state.wsHarvestAuditDraftInputs[targetWsId];
    const curCommitVal = curCommitEl ? String(curCommitEl.value || '') : '';
    const curTagVal = curTagEl ? String(curTagEl.value || '') : '';
    const commitModified = Boolean(
      prevSaved?.commit !== undefined || (curCommitEl && curCommitVal !== prevDefaultCommit)
    );
    const tagModified = Boolean(prevSaved?.tag !== undefined || (curTagEl && curTagVal !== ''));
    if (commitModified || tagModified) {
      state.wsHarvestAuditDraftInputs[targetWsId] = {
        commit: commitModified ? (curCommitEl ? curCommitVal : prevSaved?.commit) : prevSaved?.commit,
        tag: tagModified ? (curTagEl ? curTagVal : prevSaved?.tag) : prevSaved?.tag,
      };
    }
  }

  const statusMeta = st => {
    const k = String(st || '').toUpperCase();
    if (k === 'OK') return { label: 'OK', cls: 'border-emerald-200 bg-emerald-50 text-emerald-700' };
    if (k === 'INFO') return { label: 'INFO', cls: 'border-indigo-200 bg-indigo-50 text-indigo-700' };
    if (k === 'WARN') return { label: 'WARN', cls: 'border-amber-200 bg-amber-50 text-amber-800' };
    return { label: 'SKIPPED', cls: 'border-slate-200 bg-slate-100 text-slate-600' };
  };

  const checksHtml = (report.checks || [])
    .map(chk => {
      const sm = statusMeta(chk.status);
      const detailsHtml =
        Array.isArray(chk.details) && chk.details.length
          ? `<ul class="mt-1.5 space-y-0.5 text-[11px] text-slate-600 list-disc list-inside">${chk.details
              .map(d => `<li class="break-words whitespace-pre-wrap">${esc(String(d))}</li>`)
              .join('')}</ul>`
          : '';
      return `
        <div class="p-3 rounded-xl border border-slate-200 bg-slate-50/70 space-y-1">
          <div class="flex items-center justify-between gap-2">
            <div class="font-semibold text-slate-800">${esc(chk.title || chk.key)} <span class="badge-mono text-[10px] text-slate-400 font-normal">${esc(chk.key)}</span></div>
            <span class="px-2 py-0.5 rounded-full border text-[10px] font-bold ${sm.cls}">${esc(sm.label)}</span>
          </div>
          <div class="text-slate-700">${esc(chk.summary || '')}</div>
          ${detailsHtml}
        </div>
      `;
    })
    .join('');

  const liveDataSha = targetWsId ? state.wsGitStatusById?.[targetWsId]?.data_repo?.head_sha || '' : '';
  const defaultSha = liveDataSha || ws?.data_repo_head_sha || '';
  const savedInputs = targetWsId ? state.wsHarvestAuditDraftInputs[targetWsId] : null;
  const commitVal = esc(savedInputs?.commit !== undefined ? savedInputs.commit : defaultSha);
  const tagVal = esc(savedInputs?.tag !== undefined ? savedInputs.tag : '');
  const errToast = targetWsId ? state.wsHarvestAuditErrorToast?.[targetWsId] : null;
  const totalDispatched = Number(report.pending_dispatched_drafts || 0);
  const hasExplicitAwaiting =
    report.awaiting_review_drafts !== undefined && report.awaiting_review_drafts !== null;
  const awaitingReview = hasExplicitAwaiting
    ? Number(report.awaiting_review_drafts || 0)
    : totalDispatched;
  const inFlight = hasExplicitAwaiting ? Math.max(0, totalDispatched - awaitingReview) : 0;
  if (bodyEl.dataset) {
    bodyEl.dataset.wsId = targetWsId || '';
    bodyEl.dataset.defaultCommit = defaultSha;
  }
  bodyEl.innerHTML = `
    <div class="grid grid-cols-2 sm:grid-cols-4 gap-2">
      <div class="p-2.5 rounded-xl border border-slate-200 bg-white">
        <div class="text-[10px] text-slate-400">审计来源</div>
        <div class="font-semibold text-slate-800 mt-0.5">${report.cached ? '30s 缓存命中' : '实时核验'}${loading ? ' · 刷新中…' : ''}</div>
      </div>
      <div class="p-2.5 rounded-xl border border-slate-200 bg-white">
        <div class="text-[10px] text-slate-400">承载节点在线</div>
        <div class="font-semibold ${report.node_online ? 'text-emerald-700' : 'text-slate-500'} mt-0.5">${report.node_online ? '在线健康' : '离线 / 未绑定'}</div>
      </div>
      <div class="p-2.5 rounded-xl border border-slate-200 bg-white">
        <div class="text-[10px] text-slate-400">待验收 / 推进中草案</div>
        <div class="font-semibold text-slate-800 mt-0.5">${awaitingReview} 待验收${inFlight > 0 ? ` · ${inFlight} 推进中` : ''}</div>
      </div>
      <div class="p-2.5 rounded-xl border border-slate-200 bg-white">
        <div class="text-[10px] text-slate-400">TMP 可回收空间</div>
        <div class="font-semibold text-slate-800 mt-0.5">${esc(formatHarvestBytes(report.tmp_reclaimable_bytes))}</div>
      </div>
    </div>
    <div class="text-[11px] text-slate-400">最近审计时间：${esc(report.audited_at || '-')}</div>
    <div class="space-y-2">${checksHtml}</div>
    <div class="p-3 rounded-xl border border-slate-200 bg-white space-y-2.5">
      <div class="font-semibold text-slate-800">两阶段交付状态同步（同步 Commit / 发布 Tag 至工作区 DRAFT.md）</div>
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
        <input id="ha-sync-commit-inp" type="text" value="${commitVal}" ${syncing ? 'disabled' : ''} placeholder="7-40 位数据仓 Commit SHA（可选）" class="w-full px-2.5 py-1.5 rounded-lg border border-slate-200 badge-mono text-xs disabled:bg-slate-100 disabled:text-slate-400" />
        <input id="ha-sync-tag-inp" type="text" value="${tagVal}" ${syncing ? 'disabled' : ''} placeholder="发布 Release Tag，如 v0.2.0-rc.50（可选）" class="w-full px-2.5 py-1.5 rounded-lg border border-slate-200 badge-mono text-xs disabled:bg-slate-100 disabled:text-slate-400" />
      </div>
      ${errToast ? `<div id="ha-sync-error-banner" class="px-2.5 py-1.5 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 text-xs">${esc(errToast)}</div>` : ''}
      <div class="flex flex-wrap items-center justify-between gap-2 pt-1">
        <div class="flex flex-wrap items-center gap-1.5">
          <button type="button" data-harvest-action="clean-tmp" ${cleaning || syncing ? 'disabled' : ''} class="px-2.5 py-1.5 rounded-lg border border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100 font-semibold disabled:opacity-50">${cleaning ? '清理中…' : '清理 tmp'}</button>
          <button type="button" data-harvest-action="open-drafts" class="px-2.5 py-1.5 rounded-lg border border-slate-200 bg-slate-50 text-slate-700 hover:bg-slate-100 font-semibold">${awaitingReview > 0 ? '查看待验收草案' : '查看已分派草案'}</button>
        </div>
        <button type="button" data-harvest-action="sync-delivery" ${syncing || cleaning ? 'disabled' : ''} class="px-3 py-1.5 rounded-lg bg-slate-900 text-white hover:bg-slate-800 font-semibold disabled:opacity-50">${syncing ? '同步中…' : '同步交付状态'}</button>
      </div>
    </div>
  `;

  if (prevId) {
    const nextEl = document.getElementById(prevId);
    if (nextEl && typeof nextEl.focus === 'function') {
      nextEl.focus();
      if (prevSelStart !== null && typeof nextEl.setSelectionRange === 'function') {
        try {
          nextEl.setSelectionRange(prevSelStart, prevSelEnd ?? prevSelStart);
        } catch {}
      }
    }
  }
}

function openHarvestAuditModal(wsId) {
  if (!wsId) return;
  state.wsHarvestAuditModalWsId = wsId;
  renderHarvestAuditModal(wsId);
  openModal('harvest-audit-modal');
  loadWorkspaceHarvestAudit(wsId, { refresh: false, silent: false });
}

function closeWsDetail() {
  state.openWsId = null;
  state.wsDetail = null;
  state.wsDetailCtx = null;
  state.wdEditingItemId = null;
  const el = document.getElementById('ws-detail-backdrop');
  if (el) {
    el.classList.add('hidden');
    el.classList.remove('flex');
  }
}

function itemActionsHtml(it) {
  const btns = [];
  if (it.status === 'PENDING' || it.status === 'READY') {
    btns.push(`<button type="button" data-action="item-act" data-act="START" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">启动</button>`);
  }
  if (it.status === 'RUNNING' || it.status === 'AWAITING_INPUT') {
    btns.push(`<button type="button" data-action="item-act" data-act="PAUSE" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 border border-slate-200">暂停</button>`);
  }
  if (it.status === 'PAUSED' || it.status === 'SESSION_IDLE') {
    btns.push(`<button type="button" data-action="item-act" data-act="RESUME" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">恢复</button>`);
  }
  if (it.status === 'FAILED' || it.status === 'COMPLETED' || it.status === 'SKIPPED') {
    btns.push(`<button type="button" data-action="item-act" data-act="RETRY" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-sky-50 text-sky-700 border border-sky-200">重试</button>`);
  }
  if (!['COMPLETED', 'SKIPPED'].includes(it.status)) {
    btns.push(`<button type="button" data-action="item-act" data-act="SKIP" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded border border-slate-200 text-slate-600">跳过</button>`);
  }
  btns.push(`<button type="button" data-action="edit-item" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded border border-slate-200 text-slate-700 hover:bg-slate-50">编辑</button>`);
  btns.push(`<button type="button" data-action="del-item" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded border border-rose-200 text-rose-600">删除</button>`);
  return btns.join(' ');
}

function renderWsDetail(opts = {}) {
  const detail = state.wsDetail;
  if (!detail || !detail.workspace) return;
  const w = detail.workspace;
  const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100' };

  document.getElementById('ws-detail-title').textContent = `${w.name} (${w.workspace_id})`;
  const stBadge = document.getElementById('ws-detail-status');
  stBadge.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
  stBadge.textContent = sm.label;
  document.getElementById('ws-detail-sub').textContent = `节点 ${w.assigned_node_id || '待调度池'} · 目录 workspaces/${w.work_dir || w.workspace_id} · Epoch ${w.current_epoch} · 修订 v${w.context_revision} · 目标：${w.common_goal}`;
  const detailConBtn = document.getElementById('ws-detail-console-btn');
  if (detailConBtn) {
    detailConBtn.classList.remove('hidden');
    detailConBtn.textContent = w.status === 'AWAITING_INPUT' ? '响应' : '控制台';
  }

  const body = document.getElementById('ws-detail-body');
  if (!body) return;

  let savedForm = null;
  if (opts.preserveForm && body.querySelector('#wd-quick-add-form')) {
    const activeEl = document.activeElement;
    const focusInfo =
      activeEl && body.contains(activeEl) && activeEl.id
        ? {
            id: activeEl.id,
            selStart: typeof activeEl.selectionStart === 'number' ? activeEl.selectionStart : null,
            selEnd: typeof activeEl.selectionEnd === 'number' ? activeEl.selectionEnd : null,
          }
        : null;
    savedForm = {
      qtName: body.querySelector('#qt-name')?.value ?? '',
      qtCmd: body.querySelector('#qt-cmd')?.value ?? '',
      qtTaskSelect: body.querySelector('#qt-task-select')?.value ?? '',
      qtDriver: body.querySelector('#qt-driver')?.value ?? 'PTY_CONSOLE',
      qtAcpProfile: body.querySelector('#qt-acp-profile')?.value ?? 'agy',
      qtAcpMode: body.querySelector('#qt-acp-mode')?.value ?? 'MULTI_TURN',
      qtAcpKey: body.querySelector('#qt-acp-key')?.value ?? 'main',
      qtAcpPerm: body.querySelector('#qt-acp-perm')?.value ?? 'AUTO_IN_WORKSPACE',
      qtHook: body.querySelector('#qt-hook')?.value ?? '',
      qtResumable: body.querySelector('#qt-resumable')?.checked ?? true,
      qtCross: body.querySelector('#qt-cross')?.checked ?? false,
      deps: [...body.querySelectorAll('.qt-dep-cb:checked')].map(c => c.value),
      newStageOpen: !body.querySelector('#qt-new-stage-box')?.classList.contains('hidden'),
      nsName: body.querySelector('#qt-ns-name')?.value ?? '',
      nsPrio: body.querySelector('#qt-ns-prio')?.value ?? 'P1',
      focusInfo,
    };
  }

  const tasks = detail.tasks || [];
  const items = detail.items || [];
  const isBuiltinGit = (w.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED';
  const canEditCtx = isBuiltinGit && !w.assigned_node_id && w.status !== 'MIGRATING';
  const isContextOnly = (w.retention_policy?.mode || 'CONTEXT_ONLY') === 'CONTEXT_ONLY';
  const ctxFiles = (state.wsDetailCtx?.files || []).filter(
    f => f.path !== '.gitignore' && !f.path.startsWith('.taskflow/')
  );
  const defaultTask =
    [...tasks].reverse().find(t => t.status !== 'COMPLETED') || tasks[tasks.length - 1];
  const existingSessionKeys = [...new Set(
    items
      .filter(it => it.driver_mode === 'ACP_AGENT')
      .map(it => it.driver_config?.session_key || 'main')
      .concat(['main'])
  )];

  const filterFn = it => {
    if (state.wdItemFilter === 'RUNNING') return it.status === 'RUNNING' || it.status === 'READY';
    if (state.wdItemFilter === 'AWAITING_INPUT') return it.status === 'AWAITING_INPUT';
    if (state.wdItemFilter === 'FAILED') return it.status === 'FAILED';
    if (state.wdItemFilter === 'COMPLETED') return it.status === 'COMPLETED' || it.status === 'SKIPPED';
    return true;
  };

  const tasksHtml = tasks.map(t => {
    const tm = TASK_STATUS_META[t.status] || { label: t.status, cls: 'bg-slate-100' };
    const allStageItems = items.filter(it => it.task_id === t.task_id);
    const tItems = allStageItems.filter(filterFn);
    const collapsed = Boolean(state.wdCollapsedStages[t.task_id]);
    const itemsHtml = tItems.map(it => {
      const im = ITEM_STATUS_META[it.status] || { label: it.status, cls: 'bg-slate-100' };
      const driver = DRIVER_MODE_META[it.driver_mode] || it.driver_mode;
      const acpCfg = it.driver_mode === 'ACP_AGENT' ? (it.driver_config || {}) : null;
      const outcomePretty = it.structured_outcome ? JSON.stringify(it.structured_outcome, null, 2) : '';
      const isEditing = state.wdEditingItemId === it.item_id;
      return `
        <div id="wd-item-${esc(it.item_id)}" class="p-2.5 rounded-xl border border-slate-200 bg-white space-y-1.5">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex flex-wrap items-center gap-1.5 min-w-0">
              <span class="badge-mono text-[11px] font-bold text-indigo-700">#${it.step_index} ${esc(it.item_id)}</span>
              <span class="font-semibold text-slate-900">${esc(it.name)}</span>
              <span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${im.cls}">${esc(im.label)} (${it.progress_pct}%)</span>
              <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px]">${esc(driver)}</span>
              ${acpCfg ? `<span class="badge-mono px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 text-[10px]">${esc(acpCfg.agent_profile || 'agy')} · ${esc(acpCfg.session_key || 'main')} · ${esc(acpCfg.permission_mode || 'AUTO_IN_WORKSPACE')}</span>` : ''}
              ${it.cross_platform ? '<span class="px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-700 border border-cyan-200 text-[10px]">跨平台</span>' : ''}
              ${it.resumable ? '<span class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">可续跑</span>' : ''}
            </div>
            <div class="flex flex-wrap gap-1 text-[11px]">
              ${acpCfg ? `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" data-session="${esc(acpCfg.session_key || 'main')}" class="px-1.5 py-0.5 rounded bg-slate-900 text-white font-medium">进入会话</button>` : ''}
              ${itemActionsHtml(it)}
            </div>
          </div>
          ${isEditing ? `
            <form class="wd-edit-item-form p-2.5 rounded-lg border border-indigo-200 bg-indigo-50/40 space-y-2" data-item-id="${esc(it.item_id)}">
              <div class="grid grid-cols-1 sm:grid-cols-2 gap-2">
                <input name="name" value="${esc(it.name)}" required placeholder="执行项名称" class="px-2 py-1 border border-slate-200 rounded bg-white text-xs" />
                <input name="depends_on" value="${esc((it.depends_on || []).join(','))}" placeholder="前置依赖（逗号分隔）" class="px-2 py-1 border border-slate-200 rounded bg-white font-mono text-xs" />
              </div>
              <input name="exec_command" value="${esc(it.exec_command)}" required placeholder="执行命令或提示词" class="w-full px-2 py-1 border border-slate-200 rounded bg-white font-mono text-xs" />
              <div class="flex justify-end gap-1.5">
                <button type="button" data-action="cancel-edit-item" class="px-2.5 py-1 rounded border border-slate-200 bg-white text-slate-600">取消</button>
                <button type="submit" class="px-2.5 py-1 rounded bg-indigo-600 text-white font-semibold">保存修改</button>
              </div>
            </form>
          ` : `
            <div class="flex items-start justify-between gap-2 bg-slate-50 px-2 py-1 rounded border border-slate-100">
              <span class="badge-mono text-[11px] text-slate-600 break-all">$ ${esc(it.exec_command)}</span>
              <button type="button" data-action="copy-text" data-copy="${esc(it.exec_command)}" class="shrink-0 px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100 text-[10px] text-slate-600">复制</button>
            </div>
          `}
          ${it.depends_on?.length ? `<div class="text-[10px] text-slate-500">前置依赖：<span class="badge-mono">${esc(it.depends_on.join(', '))}</span></div>` : ''}
          ${outcomePretty ? `
            <details class="rounded border border-emerald-200 bg-emerald-50/50 text-[10px]">
              <summary class="px-2 py-1 cursor-pointer flex items-center justify-between text-emerald-800 font-semibold select-none">
                <span>执行结果摘要</span>
                <button type="button" data-action="copy-text" data-copy="${esc(outcomePretty)}" class="px-1.5 py-0.5 rounded border border-emerald-200 bg-white hover:bg-emerald-50 text-emerald-700 font-normal">复制 JSON</button>
              </summary>
              <pre class="px-2 pb-2 pt-1 font-mono text-emerald-900 overflow-x-auto whitespace-pre-wrap break-all">${esc(outcomePretty)}</pre>
            </details>
          ` : ''}
          ${it.last_error ? `<div class="text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded px-2 py-1">${esc(it.last_error)}</div>` : ''}
        </div>
      `;
    }).join('') || `<div class="text-slate-400 text-center py-3 border border-dashed rounded-xl">${allStageItems.length ? '当前筛选下无匹配执行项' : '该阶段暂无执行项'}</div>`;

    return `
      <div class="p-3.5 rounded-2xl border border-slate-200 bg-slate-50 space-y-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <button type="button" data-action="toggle-wd-stage" data-task-id="${esc(t.task_id)}" class="flex flex-wrap items-center gap-2 text-left">
            <span class="text-slate-500 text-xs">${collapsed ? '▸' : '▾'}</span>
            <span class="badge-mono font-bold text-slate-900">阶段 ${t.seq_order} · ${esc(t.task_id)}</span>
            <span class="font-bold text-slate-800">${esc(t.name)}</span>
            <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${tm.cls}">${esc(tm.label)} · ${t.progress_pct}%</span>
            <span class="text-[11px] text-slate-500">(${allStageItems.length} 项)</span>
          </button>
          <div class="flex items-center gap-1.5">
            <button type="button" data-action="del-work-task" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded border border-rose-200 bg-white text-rose-600 text-[11px]">删除阶段</button>
          </div>
        </div>
        ${t.goal_description ? `<div class="text-[11px] text-slate-600">${esc(t.goal_description)}</div>` : ''}
        <div class="space-y-2 ${collapsed ? 'hidden' : ''}">${itemsHtml}</div>
      </div>
    `;
  }).join('') || '<div class="text-slate-400 text-center py-6 border border-dashed border-slate-300 rounded-xl">暂无任务阶段，在上方添加执行项即可自动创建阶段</div>';

  const filterPill = (val, label) => {
    const active = state.wdItemFilter === val;
    return `<button type="button" data-wd-filter="${esc(val)}" class="px-2.5 py-1 rounded-full border text-[11px] font-medium ${active ? 'bg-slate-900 text-white border-slate-900' : 'bg-white text-slate-600 border-slate-200 hover:bg-slate-50'}">${label}</button>`;
  };

  const pdsCfg = w.process_data_store;
  const pdsSummary = pdsCfg?.enabled
    ? `分支 ${w.data_repo_branch || pdsCfg.work_branch || pdsCfg.base_ref || 'main'}${w.active_data_dir ? ` · ${w.active_data_dir}` : ' · 调度后选盘恢复'}`
    : '未启用';
  const wsResView = state.wsResourcesById[w.workspace_id] || null;
  const wsResPending = wsResView
    ? Boolean(wsResView.pending_sync)
    : Boolean(
        w.assigned_node_id &&
          (w.resource_bundle_digest || null) !== (w.node_synced_resource_digest || null)
      );
  const wsResSectionHtml = renderWsDetailResourcesSection(w, wsResView, wsResPending);

  body.innerHTML = `
    ${
      wsResPending
        ? `<div class="p-3 rounded-xl border border-amber-300 bg-amber-50 text-amber-900 flex flex-wrap items-center justify-between gap-2 text-xs">
             <div><strong>共享资产待同步</strong>：共享资产或凭据已更新，将在下一个执行项前自动同步至节点；如需立刻更新可执行同步。</div>
             <div class="flex items-center gap-1.5">
               <button type="button" data-action="ws-res-bind" data-ws-id="${esc(w.workspace_id)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-100 font-semibold">挂载配置</button>
               <button type="button" data-action="ws-res-sync" data-ws-id="${esc(w.workspace_id)}" class="px-2.5 py-1 rounded-lg bg-amber-600 text-white hover:bg-amber-700 font-semibold">立即同步到节点</button>
             </div>
           </div>`
        : ''
    }
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 grid grid-cols-2 sm:grid-cols-4 gap-3">
      <div><div class="text-[11px] text-slate-500">当前提交</div><div class="badge-mono font-semibold truncate">${esc(w.head_commit_sha || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">上下文摘要</div><div class="badge-mono font-semibold truncate">${esc(w.context_digest_sha256 || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">资源配额</div><div class="font-semibold">${w.required_slots} 槽位 · ${w.disk_quota_mb} MB</div></div>
      <div><div class="text-[11px] text-slate-500">活跃执行项</div><div class="badge-mono font-semibold">${esc(w.active_item_id || '--')}</div></div>
      <div class="col-span-full pt-2 border-t border-slate-200/80 grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-2 text-[11px]">
        <div class="px-2.5 py-1.5 rounded-lg bg-white border border-slate-200"><div class="text-slate-500">工作目录 (work_dir)</div><div class="badge-mono font-semibold text-slate-800 truncate">workspaces/${esc(w.work_dir || w.workspace_id)}</div></div>
        <div class="px-2.5 py-1.5 rounded-lg bg-white border border-slate-200"><div class="text-slate-500">临时目录 (tmp/)</div><div class="badge-mono text-slate-700 truncate">tmp/ (仅本机，不迁移)</div></div>
        <div class="px-2.5 py-1.5 rounded-lg bg-white border border-slate-200"><div class="text-slate-500">中间数据目录 (data_dir)</div><div class="badge-mono text-cyan-900 truncate" title="${esc(pdsSummary)}">${esc(pdsSummary)}</div></div>
        <div class="px-2.5 py-1.5 rounded-lg bg-white border border-slate-200"><div class="text-slate-500">默认 ACP 模型</div>${(() => {
          if (!w.default_acp_model) {
            return '<div class="badge-mono font-semibold text-slate-500 truncate" title="跟随全局默认">跟随全局默认</div>';
          }
          const modelDisplay = resolveAcpModelDisplayName(w.default_acp_model);
          const effMeta = resolveEffortDisplayMeta({
            modelId: w.default_acp_model,
            modelName: modelDisplay,
            thoughtLevel: w.default_acp_thought_level || '',
          });
          const summary = `${modelDisplay} · Effort: ${effMeta.label}`;
          const fullTitle = `${modelDisplay} (${w.default_acp_model}) · Effort: ${effMeta.label}`;
          return `<div class="badge-mono font-semibold text-indigo-800 truncate" title="${esc(fullTitle)}">${esc(summary)}</div>`;
        })()}</div>
      </div>
      ${w.last_error ? `<div class="col-span-full text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded-lg px-2.5 py-1.5">${esc(w.last_error)}</div>` : ''}
    </div>

    ${renderWsDetailGitStatusSection(w)}

    <!-- Supplemental Context Docs Accordion -->
    <div class="rounded-xl border border-slate-200 overflow-hidden">
      <button type="button" id="wd-docs-toggle" class="w-full px-3.5 py-2 bg-slate-50 hover:bg-slate-100 flex items-center justify-between text-left font-semibold text-slate-700">
        <span>${state.wdDocsOpen ? '▾' : '▸'} 补充上下文文档（${ctxFiles.length} 份）</span>
        <span class="text-[11px] text-slate-500 font-normal">${canEditCtx ? '待调度状态可上传或移除' : isBuiltinGit ? '已绑定节点，只读查看' : '外部仓库由仓库内维护'}</span>
      </button>
      <div class="${state.wdDocsOpen ? '' : 'hidden'} p-3 border-t border-slate-200 bg-white space-y-2">
        <div class="flex flex-wrap items-center gap-1.5">
          ${
            canEditCtx
              ? `<input id="wd-add-md-input" type="file" accept=".md,.markdown,text/markdown" multiple class="hidden" />
                 <button type="button" id="wd-add-md-btn" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-semibold text-slate-700">+ 上传补充文档</button>`
              : `<span class="text-[11px] text-slate-400">${isBuiltinGit ? '解绑至待调度池后可修改补充文档' : '外部仓库请在仓库内维护文档'}</span>`
          }
          ${ctxFiles
            .map(
              f => `
            <span class="inline-flex items-center rounded-lg border border-indigo-200 bg-indigo-50 overflow-hidden">
              <button type="button" data-action="preview-ws-md" data-ws-id="${esc(w.workspace_id)}" data-file="${esc(f.path)}" class="px-2.5 py-1 text-indigo-700 font-medium hover:bg-indigo-100">${esc(f.path)}</button>
              ${
                canEditCtx
                  ? `<button type="button" data-action="del-ws-md" data-ws-id="${esc(w.workspace_id)}" data-file="${esc(f.path)}" class="px-1.5 py-1 border-l border-indigo-200 text-rose-600 hover:bg-rose-50 font-bold" title="移除文档">×</button>`
                  : ''
              }
            </span>
          `
            )
            .join('')}
          ${!ctxFiles.length && canEditCtx ? '<span class="text-[11px] text-slate-400">暂无补充文档</span>' : ''}
        </div>
        ${
          isContextOnly && (ctxFiles.length > 0 || canEditCtx)
            ? '<div class="text-[11px] text-amber-800 bg-amber-50 border border-amber-200 rounded-lg px-2.5 py-1">当前保留策略为仅保留上下文；如需长期保留文档请在工作区设置中切换为白名单保留。</div>'
            : ''
        }
      </div>
    </div>

    ${wsResSectionHtml}

    <!-- Quick-Add TaskItem Card (Minimal Default + Collapsed Advanced) -->
    <form id="wd-quick-add-form" data-ws-id="${esc(w.workspace_id)}" class="p-3.5 rounded-2xl border border-slate-200 bg-slate-50/70 space-y-2.5">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="font-bold text-slate-800">快速添加执行项</span>
        <div class="flex items-center gap-3 text-[11px]">
          ${items.length >= 2 ? `<button type="button" id="wd-dag-toggle" class="font-semibold text-indigo-600 hover:underline">${state.wdDagOpen ? '隐藏依赖关系图' : '查看依赖关系图'}</button>` : ''}
          <button type="button" id="wd-adv-toggle" class="font-semibold text-indigo-600 hover:underline">${state.wdAdvOpen ? '▾ 收起高级选项' : '▸ 高级选项'}</button>
        </div>
      </div>
      <div class="grid grid-cols-1 sm:grid-cols-12 gap-2 items-center">
        <input id="qt-name" name="name" required placeholder="执行项名称 *" class="sm:col-span-4 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
        <input id="qt-cmd" name="exec_command" required placeholder="执行命令 *，如 pytest -q" class="sm:col-span-6 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
        <button type="submit" class="sm:col-span-2 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">+ 添加</button>
      </div>

      <div id="wd-adv-body" class="${state.wdAdvOpen ? '' : 'hidden'} pt-2.5 border-t border-dashed border-slate-300 space-y-2.5">
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
          <div>
            <label class="block font-medium text-slate-600 mb-1">归属阶段</label>
            <div class="flex gap-1.5">
              <select id="qt-task-select" class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                ${tasks.length ? tasks.map(t => `<option value="${esc(t.task_id)}" ${defaultTask && t.task_id === defaultTask.task_id ? 'selected' : ''}>阶段 ${t.seq_order} · ${esc(t.name)}</option>`).join('') : '<option value="__auto__">主执行序列 (自动创建)</option>'}
              </select>
              <button type="button" id="qt-new-stage-btn" class="px-2.5 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium shrink-0">+ 新建阶段</button>
            </div>
            <div id="qt-new-stage-box" class="hidden flex gap-1.5 mt-1.5">
              <input id="qt-ns-name" placeholder="新阶段名称 *" class="flex-1 px-2.5 py-1 border border-slate-200 rounded-lg bg-white" />
              <select id="qt-ns-prio" class="px-2 py-1 border border-slate-200 rounded-lg bg-white">
                <option value="P0">P0</option>
                <option value="P1" selected>P1</option>
                <option value="P2">P2</option>
              </select>
              <button type="button" id="qt-ns-save" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white font-semibold">创建</button>
            </div>
          </div>
          <div>
            <label class="block font-medium text-slate-600 mb-1">交互驱动模式</label>
            <select id="qt-driver" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
              <option value="PTY_CONSOLE" selected>PTY 实时终端</option>
              <option value="STRUCTURED_IPC">结构化会话通道</option>
              <option value="ACP_AGENT">ACP 智能体会话</option>
            </select>
          </div>
        </div>
        <div id="qt-acp-box" class="hidden grid grid-cols-2 sm:grid-cols-4 gap-2 p-2.5 rounded-xl border border-indigo-200 bg-indigo-50/40">
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">智能体配置</label>
            <select id="qt-acp-profile" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono">
              ${(state.clusterProfiles.length ? state.clusterProfiles.map(v => v.profile).filter(Boolean) : [{ id: 'agy', available: true }]).map(p => `<option value="${esc(p.id)}" ${p.available ? '' : 'disabled'}>${esc(p.id)}${p.version ? ` v${esc(p.version)}` : ''}</option>`).join('')}
            </select>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">会话模式</label>
            <select id="qt-acp-mode" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white">
              <option value="MULTI_TURN" selected>多轮复用</option>
              <option value="SINGLE_TURN">单轮执行</option>
            </select>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">会话通道</label>
            <input id="qt-acp-key" list="qt-session-list" value="main" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono" />
            <datalist id="qt-session-list">${existingSessionKeys.map(k => `<option value="${esc(k)}"></option>`).join('')}</datalist>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">权限策略</label>
            <select id="qt-acp-perm" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono">
              <option value="AUTO_IN_WORKSPACE" selected>工作区内自动放行</option>
              <option value="APPROVE_WRITES">写入前审批</option>
              <option value="APPROVE_ALL">全量审批</option>
            </select>
          </div>
        </div>
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
          <div>
            <label class="block font-medium text-slate-600 mb-1">前置依赖项</label>
            <div id="qt-deps-box" class="flex flex-wrap gap-1.5">
              ${
                items.length
                  ? items
                      .map(
                        it => `
                    <label class="inline-flex items-center gap-1 px-2 py-0.5 rounded border border-slate-200 bg-white cursor-pointer text-[11px]">
                      <input type="checkbox" class="qt-dep-cb" value="${esc(it.item_id)}" />
                      <span class="font-mono">${esc(it.item_id)}</span>
                    </label>
                  `
                      )
                      .join('')
                  : '<span class="text-slate-400">暂无前序执行项</span>'
              }
            </div>
          </div>
          <div>
            <label class="block font-medium text-slate-600 mb-1">优雅冻结钩子（可选）</label>
            <input id="qt-hook" placeholder="例如：./scripts/flush_checkpoint.sh" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
          </div>
        </div>
        <div class="flex flex-wrap items-center gap-4 text-slate-700">
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="qt-resumable" type="checkbox" checked class="rounded border-slate-300" />
            <span>支持断点续跑</span>
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="qt-cross" type="checkbox" class="rounded border-slate-300" />
            <span>支持跨平台迁移</span>
          </label>
        </div>
      </div>
    </form>

    <div id="wd-dag-box" class="${state.wdDagOpen && items.length >= 2 ? '' : 'hidden'} p-3 rounded-xl border border-slate-200 bg-white overflow-x-auto"></div>

    <div class="space-y-3">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-wrap items-center gap-2">
          <h4 class="font-bold text-slate-800">阶段与执行项</h4>
          <div class="flex flex-wrap items-center gap-1">
            ${filterPill('all', '全部')}
            ${filterPill('RUNNING', '运行中')}
            ${filterPill('AWAITING_INPUT', '待响应')}
            ${filterPill('FAILED', '失败')}
            ${filterPill('COMPLETED', '已完成')}
          </div>
        </div>
        <div class="flex flex-wrap gap-1.5">${workspaceActionsHtml(w)}</div>
      </div>
      ${tasksHtml}
    </div>
  `;

  if (state.wdDagOpen && items.length >= 2) {
    const dagBox = document.getElementById('wd-dag-box');
    renderDagSvgInto(dagBox, items);
    dagBox?.querySelectorAll('[data-dag-scroll]').forEach(g => {
      g.addEventListener('click', () => {
        const target = document.getElementById(`wd-item-${g.dataset.dagScroll}`);
        if (target) {
          target.scrollIntoView({ behavior: 'smooth', block: 'center' });
          target.classList.remove('highlight-pulse');
          void target.offsetWidth;
          target.classList.add('highlight-pulse');
        }
      });
    });
  }

  if (savedForm) {
    const qn = body.querySelector('#qt-name');
    const qc = body.querySelector('#qt-cmd');
    const qts = body.querySelector('#qt-task-select');
    const qd = body.querySelector('#qt-driver');
    const qh = body.querySelector('#qt-hook');
    const qr = body.querySelector('#qt-resumable');
    const qcr = body.querySelector('#qt-cross');
    if (qn) qn.value = savedForm.qtName;
    if (qc) qc.value = savedForm.qtCmd;
    if (qts && [...qts.options].some(o => o.value === savedForm.qtTaskSelect)) {
      qts.value = savedForm.qtTaskSelect;
    }
    if (qd) qd.value = savedForm.qtDriver;
    if (body.querySelector('#qt-acp-profile')) body.querySelector('#qt-acp-profile').value = savedForm.qtAcpProfile;
    if (body.querySelector('#qt-acp-mode')) body.querySelector('#qt-acp-mode').value = savedForm.qtAcpMode;
    if (body.querySelector('#qt-acp-key')) body.querySelector('#qt-acp-key').value = savedForm.qtAcpKey;
    if (body.querySelector('#qt-acp-perm')) body.querySelector('#qt-acp-perm').value = savedForm.qtAcpPerm;
    if (qh) qh.value = savedForm.qtHook;
    if (qr) qr.checked = savedForm.qtResumable;
    if (qcr) qcr.checked = savedForm.qtCross;
    if (savedForm.deps.length) {
      body.querySelectorAll('.qt-dep-cb').forEach(cb => {
        cb.checked = savedForm.deps.includes(cb.value);
      });
    }
    if (savedForm.newStageOpen) {
      body.querySelector('#qt-new-stage-box')?.classList.remove('hidden');
    }
    const nsn = body.querySelector('#qt-ns-name');
    const nsp = body.querySelector('#qt-ns-prio');
    if (nsn) nsn.value = savedForm.nsName;
    if (nsp) nsp.value = savedForm.nsPrio;
    if (savedForm.focusInfo?.id) {
      const targetEl = body.querySelector(`#${CSS.escape(savedForm.focusInfo.id)}`);
      if (targetEl) {
        targetEl.focus({ preventScroll: true });
        if (
          savedForm.focusInfo.selStart !== null &&
          typeof targetEl.setSelectionRange === 'function'
        ) {
          try {
            targetEl.setSelectionRange(savedForm.focusInfo.selStart, savedForm.focusInfo.selEnd);
          } catch (_) {}
        }
      }
    }
  }

  body.querySelectorAll('[data-wd-filter]').forEach(btn => {
    btn.addEventListener('click', () => {
      state.wdItemFilter = btn.dataset.wdFilter || 'all';
      renderWsDetail({ preserveForm: true });
    });
  });
  body.querySelectorAll('[data-action="toggle-wd-stage"]').forEach(btn => {
    btn.addEventListener('click', () => {
      const tid = btn.dataset.taskId;
      state.wdCollapsedStages[tid] = !state.wdCollapsedStages[tid];
      renderWsDetail({ preserveForm: true });
    });
  });
  body.querySelectorAll('.wd-edit-item-form').forEach(form => {
    form.addEventListener('submit', async ev => {
      ev.preventDefault();
      const itemId = form.dataset.itemId;
      const fd = new FormData(form);
      const name = String(fd.get('name') || '').trim();
      const exec_command = String(fd.get('exec_command') || '').trim();
      const depends_on = splitCsv(fd.get('depends_on'));
      if (!name || !exec_command) {
        toast('名称和命令不能为空', true);
        return;
      }
      try {
        await api.patchTaskItem(itemId, { name, exec_command, depends_on });
        state.wdEditingItemId = null;
        toast(`已更新 ${itemId}`);
        await openWsDetail(w.workspace_id);
        await refreshData();
      } catch (err) {
        toast(err.message, true);
      }
    });
  });

  body.querySelector('#wd-docs-toggle')?.addEventListener('click', () => {
    state.wdDocsOpen = !state.wdDocsOpen;
    renderWsDetail({ preserveForm: true });
  });
  body.querySelector('#wd-res-toggle')?.addEventListener('click', () => {
    state.wdResOpen = !state.wdResOpen;
    renderWsDetail({ preserveForm: true });
  });
  body.querySelectorAll('[data-ws-res-tab]').forEach(btn => {
    btn.addEventListener('click', () => {
      state.wsResPreviewTab = btn.dataset.wsResTab || 'cheat';
      renderWsDetail({ preserveForm: true });
    });
  });
  body.querySelector('#wd-adv-toggle')?.addEventListener('click', () => {
    state.wdAdvOpen = !state.wdAdvOpen;
    renderWsDetail();
  });
  body.querySelector('#wd-dag-toggle')?.addEventListener('click', () => {
    state.wdDagOpen = !state.wdDagOpen;
    renderWsDetail();
  });
  const syncQtDriverUi = () => {
    const isAcp = body.querySelector('#qt-driver')?.value === 'ACP_AGENT';
    body.querySelector('#qt-acp-box')?.classList.toggle('hidden', !isAcp);
    const cmdInp = body.querySelector('#qt-cmd');
    if (cmdInp) {
      cmdInp.placeholder = isAcp
        ? '首轮提示词 *，如 请排查鉴权问题'
        : '执行命令 *，如 pytest -q';
    }
  };
  body.querySelector('#qt-driver')?.addEventListener('change', syncQtDriverUi);
  syncQtDriverUi();
  body.querySelector('#qt-new-stage-btn')?.addEventListener('click', () => {
    body.querySelector('#qt-new-stage-box')?.classList.toggle('hidden');
  });
  body.querySelector('#qt-ns-save')?.addEventListener('click', async () => {
    const sn = body.querySelector('#qt-ns-name')?.value.trim();
    if (!sn) {
      toast('请填写新阶段名称', true);
      return;
    }
    const sp = body.querySelector('#qt-ns-prio')?.value || 'P1';
    try {
      await api.createWorkTask(w.workspace_id, { name: sn, goal_description: '', priority: sp });
      toast(`已创建阶段 ${sn}`);
      await openWsDetail(w.workspace_id);
      await refreshData();
    } catch (err) {
      toast(err.message, true);
    }
  });
  body.querySelector('#wd-add-md-btn')?.addEventListener('click', () => {
    body.querySelector('#wd-add-md-input')?.click();
  });
  body.querySelector('#wd-add-md-input')?.addEventListener('change', async e => {
    const valid = validateMdUploadFiles(e.target.files);
    e.target.value = '';
    if (!valid) return;
    try {
      const files = [];
      for (const f of valid) {
        files.push({ path: `docs/${f.name}`, content: await f.text() });
      }
      state.wdDocsOpen = true;
      await api.upsertWorkspaceContextFiles(w.workspace_id, files);
      toast(`已为 ${w.workspace_id} 补充 ${files.length} 份文档`);
      await openWsDetail(w.workspace_id);
      await refreshData();
    } catch (err) {
      toast(err.message, true);
    }
  });
}

// ---------------------------------------------------------------------------
// Pure-JS ANSI SGR Renderer (XSS-safe) & Live Attach Console
// ---------------------------------------------------------------------------

function sgrClassList(ansiState) {
  const cls = [];
  if (ansiState.bold) cls.push('ansi-bold');
  if (ansiState.dim) cls.push('ansi-dim');
  if (ansiState.fg) cls.push(`ansi-fg-${ansiState.fg}`);
  if (ansiState.bg) cls.push(`ansi-bg-${ansiState.bg}`);
  return cls;
}

function renderAnsiHtml(rawText) {
  const normalized = String(rawText ?? '').replace(/\r\n/g, '\n').replace(/\r/g, '\n');
  const sgrRe = /\x1b\[([0-9;]*)m|\x1b\[[0-9;?]*[A-Za-z]/g;
  const ansiState = { bold: false, dim: false, fg: null, bg: null };
  let out = '';
  let lastIdx = 0;
  let m;

  while ((m = sgrRe.exec(normalized)) !== null) {
    if (m.index > lastIdx) {
      const seg = normalized.slice(lastIdx, m.index);
      const cls = sgrClassList(ansiState);
      out += cls.length ? `<span class="${cls.join(' ')}">${esc(seg)}</span>` : esc(seg);
    }
    if (m[1] !== undefined) {
      const codes = m[1] === '' ? [0] : m[1].split(';').map(n => Number(n || 0));
      for (const code of codes) {
        if (code === 0) {
          ansiState.bold = false;
          ansiState.dim = false;
          ansiState.fg = null;
          ansiState.bg = null;
        } else if (code === 1) {
          ansiState.bold = true;
        } else if (code === 2) {
          ansiState.dim = true;
        } else if (code === 22) {
          ansiState.bold = false;
          ansiState.dim = false;
        } else if ((code >= 30 && code <= 37) || (code >= 90 && code <= 97)) {
          ansiState.fg = code;
        } else if (code === 39) {
          ansiState.fg = null;
        } else if ((code >= 40 && code <= 47)) {
          ansiState.bg = code;
        } else if (code === 49) {
          ansiState.bg = null;
        }
      }
    }
    lastIdx = sgrRe.lastIndex;
  }

  if (lastIdx < normalized.length) {
    const seg = normalized.slice(lastIdx);
    const cls = sgrClassList(ansiState);
    out += cls.length ? `<span class="${cls.join(' ')}">${esc(seg)}</span>` : esc(seg);
  }
  return out;
}

function resetAcpTurnTimingState() {
  const lc = state.liveConsole;
  if (!lc) return;
  lc.activeTurnStartedAt = null;
  lc.lastEventAt = null;
  lc.lastEventKind = '';
  lc._turnSubmittedAt = null;
}

function normalizeQueuedPromptItem(item) {
  if (item && typeof item === 'object') {
    return {
      text: String(item.text || ''),
      attachments: Array.isArray(item.attachments) ? item.attachments : [],
    };
  }
  return { text: String(item || ''), attachments: [] };
}

function formatQueuedPromptSummary(item) {
  const norm = normalizeQueuedPromptItem(item);
  const attLabel = norm.attachments.length ? `[📎 ${norm.attachments.length} 个附件] ` : '';
  const txt = norm.text.replace(/\s+/g, ' ').trim();
  return `${attLabel}${txt || '(仅附件)'}`;
}

function clearConsolePendingAttachments() {
  const lc = state.liveConsole;
  if (Array.isArray(lc.pendingAttachments)) {
    for (const a of lc.pendingAttachments) {
      if (a.previewUrl) {
        try { URL.revokeObjectURL(a.previewUrl); } catch (_) {}
      }
    }
  }
  lc.pendingAttachments = [];
  renderConsoleComposerAttachments();
}

function evaluateNodeOnlineForAttach(node, assignedNodeId, nodesLoaded = true) {
  if (!node) {
    if (!nodesLoaded) {
      return { ok: true, reason: '' };
    }
    return {
      ok: false,
      reason: `托管节点 ${assignedNodeId} 未在节点列表中找到或已下线，无法上传附件至节点临时目录`,
    };
  }
  const adminStatus = node.admin_status;
  const healthStatus = node.health_status;
  if (adminStatus === 'ONLINE' && healthStatus === 'HEALTHY') {
    return { ok: true, reason: '' };
  }
  const admLabel = ADMIN_META[adminStatus]?.label || adminStatus || '未知';
  const hlthLabel = HEALTH_META[healthStatus]?.label || healthStatus || '未知';
  const statusPair = `${adminStatus || 'UNKNOWN'}/${healthStatus || 'UNKNOWN'}`;
  const detail =
    adminStatus !== 'ONLINE'
      ? `当前${admLabel} (${statusPair})`
      : `当前状态${hlthLabel} (${statusPair})`;
  return {
    ok: false,
    reason: `托管节点 ${assignedNodeId} ${detail}，无法上传附件至节点临时目录`,
  };
}

function getConsoleAttachCapability() {
  const lc = state.liveConsole;
  if (!lc?.open || lc.channel === 'pty') {
    return { ok: false, reason: '当前终端模式不支持附件，请切回 ACP 对话模式' };
  }
  const w = getConsoleWorkspace();
  if (lc.wsStatus === 'MIGRATING' || w?.status === 'MIGRATING') {
    return { ok: false, reason: '工作区正在迁移中，暂不可上传附件' };
  }
  if (!w?.assigned_node_id || w.status === 'UNBOUND') {
    return {
      ok: false,
      reason: '工作区当前尚未绑定运行节点，请先发送首条文本消息或启动节点后再附带图片/文件',
    };
  }
  const node = (state.nodes || []).find(n => n.node_id === w.assigned_node_id);
  return evaluateNodeOnlineForAttach(node, w.assigned_node_id, state.nodesLoaded);
}

function addConsolePendingFiles(fileList) {
  const lc = state.liveConsole;
  if (lc._uploadingAttachments) {
    toast('附件正在上传中，请稍候再添加新文件', true);
    return;
  }
  const cap = getConsoleAttachCapability();
  if (!cap.ok) {
    toast(cap.reason, true);
    return;
  }
  const files = Array.from(fileList || []).filter(Boolean);
  if (!files.length) return;
  lc.pendingAttachments = lc.pendingAttachments || [];
  let totalBytes = lc.pendingAttachments.reduce(
    (s, a) => s + (a.file?.size ?? a.uploadedRef?.size_bytes ?? 0),
    0
  );
  for (const f of files) {
    if (lc.pendingAttachments.length >= 5) {
      toast('单次最多附带 5 个文件', true);
      break;
    }
    if (f.size > 10 * 1024 * 1024) {
      toast(`文件 ${f.name} 超过 10MB 限制`, true);
      continue;
    }
    if (totalBytes + f.size > 20 * 1024 * 1024) {
      toast('单次附件总大小不能超过 20MB', true);
      break;
    }
    totalBytes += f.size;
    const isImg = String(f.type || '').startsWith('image/');
    const previewUrl = isImg ? URL.createObjectURL(f) : null;
    lc.pendingAttachments.push({
      id: makeKey('att'),
      file: f,
      uploadedRef: null,
      isImg,
      previewUrl,
    });
  }
  renderConsoleComposerAttachments();
}

function renderConsoleComposerAttachments() {
  const bar = document.getElementById('wc-composer-attachments');
  if (!bar) return;
  const lc = state.liveConsole;
  const list = Array.isArray(lc.pendingAttachments) ? lc.pendingAttachments : [];
  if (!lc.open || lc.channel === 'pty' || list.length === 0) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }
  bar.classList.remove('hidden');
  const html =
    `<span class="text-slate-500 font-semibold shrink-0">待发送附件 (${list.length}/5):</span>` +
    list
      .map((a, idx) => {
        const name = a.file?.name || a.uploadedRef?.filename || 'attachment';
        const sizeBytes = a.file?.size ?? a.uploadedRef?.size_bytes ?? 0;
        const alreadyBadge = a.uploadedRef && !a.file
          ? `<span class="text-[9.5px] px-1 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 shrink-0">已传</span>`
          : '';
        return `
      <span class="inline-flex items-center gap-1.5 px-2 py-1 rounded-lg border border-slate-200 bg-slate-50 max-w-[240px]">
        ${
          a.previewUrl
            ? `<img src="${esc(a.previewUrl)}" alt="${esc(name)}" class="w-6 h-6 rounded object-cover border border-slate-200 shrink-0" />`
            : `<span class="shrink-0">${a.isImg ? '🖼' : '📄'}</span>`
        }
        <span class="truncate badge-mono text-slate-700" title="${esc(name)}">${esc(name)}</span>
        ${alreadyBadge}
        <span class="text-[10px] text-slate-400 shrink-0">${Math.max(1, Math.round(sizeBytes / 1024))}KB</span>
        <button type="button" data-action="wc-remove-pending-att" data-idx="${idx}" class="text-rose-600 hover:text-rose-800 font-bold px-0.5 shrink-0" title="移除附件">×</button>
      </span>
    `;
      })
      .join('');
  setInnerHtmlIfChanged(bar, html);
}

function drainQueuedAcpPromptIfReady() {
  const lc = state.liveConsole;
  if (!lc?.open || lc.channel !== 'acp' || lc._sendingTurn) return;
  if (!lc.queuedPrompts || lc.queuedPrompts.length === 0) return;
  if (deriveAcpExecutionStatus().isBusy) return;
  const wasUrgent = Boolean(lc._urgentInterrupting);
  const nextPrompt = lc.queuedPrompts.shift();
  lc.selectedQueueIdx = Math.max(0, (lc.selectedQueueIdx || 0) - 1);
  lc._urgentInterrupting = false;
  renderConsolePromptQueueBar();
  if (nextPrompt) {
    const norm = normalizeQueuedPromptItem(nextPrompt);
    setTimeout(
      () => submitAcpWorkspaceTurn(norm.text, { fromQueue: true, urgent: wasUrgent, attachments: norm.attachments }),
      wasUrgent ? 80 : 120
    );
  }
}

async function sendUrgentAcpWorkspaceTurn(promptItem, opts = {}) {
  const lc = state.liveConsole;
  const wsId = lc.wsId;
  const norm = normalizeQueuedPromptItem(promptItem);
  const txt = norm.text.trim();
  const atts = norm.attachments || [];
  if (!wsId) return;
  if (!txt && atts.length === 0) {
    document.getElementById('wc-composer-input')?.focus();
    toast('请先输入要立即发送的紧急指令', true);
    return;
  }

  const st = deriveAcpExecutionStatus();
  if (st.code === 'migrating') {
    toast('工作区正在迁移中，请稍候', true);
    return;
  }
  if (st.code === 'busy_other_item') {
    toast('当前工作区正在运行非 ACP 任务项，暂不支持从对话栏直接中断', true);
    return;
  }
  if (!ensureLiveConsoleInteractive()) return;

  const spliceFromQueue = () => {
    if (
      typeof opts.fromQueueIdx === 'number' &&
      opts.fromQueueIdx >= 0 &&
      Array.isArray(lc.queuedPrompts) &&
      opts.fromQueueIdx < lc.queuedPrompts.length
    ) {
      lc.queuedPrompts.splice(opts.fromQueueIdx, 1);
    }
  };

  if (!st.isBusy) {
    spliceFromQueue();
    await submitAcpWorkspaceTurn(txt, { attachments: atts });
    return;
  }

  lc.channel = 'acp';
  lc.queuedPrompts = lc.queuedPrompts || [];
  spliceFromQueue();
  lc.queuedPrompts.unshift(atts.length ? { text: txt, attachments: atts } : txt);
  lc.selectedQueueIdx = 0;
  lc._urgentInterrupting = true;
  const seq = (lc._urgentSeq = (lc._urgentSeq || 0) + 1);
  lc.autoFollow = true;
  renderConsoleOutput();

  try {
    await sendConsoleCommand({ action: 'INTERRUPT', item_id: st.itemId || lc.activeItemId });
  } catch (err) {
    if (state.liveConsole.wsId === wsId && state.liveConsole._urgentSeq === seq) {
      state.liveConsole._urgentInterrupting = false;
      renderConsoleOutput();
    }
    toast(`中断当前轮失败（指令已保留在队首）: ${err.message}`, true);
    return;
  }

  toast('已发送中断信号，当前轮停止后将立即发送紧急指令');
  for (const delayMs of [700, 1800, 3500, 6000, 8500, 11000]) {
    setTimeout(() => {
      const cur = state.liveConsole;
      if (
        cur.open &&
        cur.wsId === wsId &&
        cur._urgentSeq === seq &&
        cur._urgentInterrupting
      ) {
        refreshConsoleRuntimeSnapshotAsync(wsId, {
          reloadHistory: false,
          reconnectSse: false,
        });
      }
    }, delayMs);
  }
}

const ACP_STALLED_SILENCE_SEC = 180;

function isCurrentSessionStalled(st) {
  return Boolean(
    st?.isBusy &&
      !['busy_other_session', 'busy_other_item', 'migrating', 'awaiting_approval'].includes(
        st.code
      ) &&
      st.silentSec != null &&
      st.silentSec >= ACP_STALLED_SILENCE_SEC
  );
}

function isSseDegradedState(lc) {
  if (!lc?.interactive || !lc.sseLabel) return false;
  if (lc.ssePhase === 'degraded') return true;
  if (!lc.ssePhase && lc.sseTone && lc.sseTone !== 'emerald') return true;
  return false;
}

function shouldShowConditionalAcpBar(lc, st, isStalled, sseWarn) {
  if (!lc?.open || lc.channel !== 'acp') return false;
  return Boolean(
    st.code === 'busy_other_session' ||
      st.code === 'busy_other_item' ||
      st.code === 'migrating' ||
      st.code === 'blocked' ||
      st.code === 'awaiting_approval' ||
      isStalled ||
      sseWarn
  );
}

function renderWorkspaceConsoleHostAndSsePill() {
  const hostEl = document.getElementById('wc-hosting-badge');
  if (!hostEl) return;
  const lc = state.liveConsole;
  if (!lc?.open || !lc.wsId) return;
  const w = getConsoleWorkspace();
  const nodeId = w?.assigned_node_id || lc.snapshot?.node_id || null;
  const epoch = w?.current_epoch ?? lc.epoch ?? 1;
  const isConnecting = Boolean(nodeId && lc.interactive && lc.ssePhase === 'connecting');
  const degraded = Boolean(
    nodeId &&
      lc.interactive &&
      !isConnecting &&
      (lc.ssePhase === 'degraded' || (!lc.ssePhase && lc.sseTone && lc.sseTone !== 'emerald'))
  );
  if (!nodeId) {
    hostEl.disabled = true;
    hostEl.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-slate-100 text-slate-700 border-slate-200 cursor-default';
    if (hostEl.dataset) hostEl.dataset.sseReconnect = '';
    hostEl.title = '未托管，发送指令时按需调度';
    setInnerHtmlIfChanged(hostEl, '<span>未托管</span>');
    return;
  }
  if (isConnecting) {
    hostEl.disabled = true;
    hostEl.className = 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-amber-50 text-amber-800 border-amber-200 cursor-default';
    if (hostEl.dataset) hostEl.dataset.sseReconnect = '';
    hostEl.title = `正在建立实时流连接 (Epoch ${epoch}) · ${lc.sseLabel || '连接中'}`;
    setInnerHtmlIfChanged(
      hostEl,
      `<span class="w-1.5 h-1.5 rounded-full bg-amber-500 acp-pulse-dot"></span><span>${esc(nodeId)} · 连接中...</span>`
    );
    return;
  }
  if (degraded) {
    const isError = lc.sseTone === 'rose';
    hostEl.disabled = false;
    hostEl.className = isError
      ? 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100 cursor-pointer'
      : 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100 cursor-pointer';
    if (hostEl.dataset) hostEl.dataset.sseReconnect = '1';
    hostEl.title = `实时数据流状态异常，点击立即重连 (Epoch ${epoch})`;
    setInnerHtmlIfChanged(
      hostEl,
      `<span>⚠ ${esc(nodeId)} · ${esc(lc.sseLabel || '连接中断')}（重连）</span>`
    );
    return;
  }
  const dotCls = lc.interactive
    ? 'w-1.5 h-1.5 rounded-full bg-emerald-500'
    : 'w-1.5 h-1.5 rounded-full bg-slate-400';
  hostEl.disabled = true;
  hostEl.className = lc.interactive
    ? 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-emerald-50 text-emerald-700 border-emerald-200 cursor-default'
    : 'inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-slate-100 text-slate-700 border-slate-200 cursor-default';
  if (hostEl.dataset) hostEl.dataset.sseReconnect = '';
  hostEl.title = `已托管 @ ${nodeId} · Epoch ${epoch} · ${lc.sseLabel || (lc.interactive ? 'SSE 实时连接中' : '离线快照')}`;
  setInnerHtmlIfChanged(hostEl, `<span class="${dotCls}"></span><span>${esc(nodeId)}</span>`);
}

function setSseBadge(label, cls, opts = {}) {
  const lc = state.liveConsole;
  const prevPhase = lc?.ssePhase || '';
  const prevTone = lc?.sseTone || 'slate';
  const prevLabel = lc?.sseLabel || '';
  if (lc) {
    lc.sseLabel = label || '';
    if (String(cls || '').includes('emerald')) lc.sseTone = 'emerald';
    else if (String(cls || '').includes('amber')) lc.sseTone = 'amber';
    else if (String(cls || '').includes('rose')) lc.sseTone = 'rose';
    else lc.sseTone = 'slate';
    lc.ssePhase =
      opts.phase ||
      (opts.transient
        ? 'connecting'
        : lc.sseTone === 'emerald'
          ? 'connected'
          : lc.sseTone === 'amber' || lc.sseTone === 'rose'
            ? 'degraded'
            : 'offline');
  }
  const el = document.getElementById('wc-sse-badge');
  if (el) {
    el.textContent = label;
  }
  renderWorkspaceConsoleHostAndSsePill();
  if (
    lc?.open &&
    lc.channel === 'acp' &&
    (prevPhase !== lc.ssePhase ||
      prevTone !== lc.sseTone ||
      (lc.ssePhase === 'degraded' && prevLabel !== lc.sseLabel))
  ) {
    renderAcpStatusIndicators();
  }
}

function parseTimestampMs(ts) {
  if (typeof ts === 'number' && Number.isFinite(ts)) return ts;
  if (!ts) return null;
  const ms = Date.parse(String(ts));
  return Number.isFinite(ms) ? ms : null;
}

function formatElapsedClock(sec) {
  const s = Math.max(0, Math.floor(sec || 0));
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const r = s % 60;
  if (h > 0) return `${h}:${String(m).padStart(2, '0')}:${String(r).padStart(2, '0')}`;
  return `${String(m).padStart(2, '0')}:${String(r).padStart(2, '0')}`;
}

function formatSilentAgo(sec) {
  const s = Math.max(0, Math.floor(sec || 0));
  if (s < 60) return `${s}s 前`;
  const m = Math.floor(s / 60);
  const r = s % 60;
  return `${m}m${String(r).padStart(2, '0')}s 前`;
}

function stopAcpStatusTicker() {
  const lc = state.liveConsole;
  if (lc?.statusTickTimer) {
    clearInterval(lc.statusTickTimer);
    lc.statusTickTimer = null;
  }
}

function formatAcpSilentStatusText(st) {
  if (st?.silentSec == null) return '';
  return st.isLongSilence
    ? `最近事件 ${formatSilentAgo(st.silentSec)}（等待模型/子任务）`
    : `最近事件 ${formatSilentAgo(st.silentSec)}`;
}

function updateAcpClockDomOnly() {
  const lc = state.liveConsole;
  if (!lc?.open) {
    stopAcpStatusTicker();
    return;
  }
  const st = deriveAcpExecutionStatus();
  const isStalled = isCurrentSessionStalled(st);
  const stalledMins = isStalled ? Math.floor((st.silentSec || 180) / 60) : 0;
  const sig = `${st.code}:${st.isLongSilence}:${isStalled}:${stalledMins}:${st.tone}`;
  if (lc._lastStatusSig && sig !== lc._lastStatusSig) {
    renderAcpStatusIndicators();
  }
  document.querySelectorAll('[data-acp-elapsed]').forEach(el => {
    const clock = formatElapsedClock(st.elapsedSec);
    el.textContent =
      st.elapsedSec != null
        ? el.dataset?.acpElapsed === 'compact'
          ? clock
          : `已运行 ${clock}`
        : '';
  });
  if (isStalled) {
    document.querySelectorAll('[data-acp-stalled-headline]').forEach(el => {
      el.textContent = `已等待超过 ${stalledMins} 分钟无新事件`;
    });
  }
  const silentText = formatAcpSilentStatusText(st);
  document.querySelectorAll('[data-acp-silent]').forEach(el => {
    el.textContent = silentText;
  });
  if (!st.isBusy) {
    stopAcpStatusTicker();
  }
}

function syncAcpStatusTicker(isBusy) {
  const lc = state.liveConsole;
  if (!lc?.open || !isBusy || lc.channel !== 'acp') {
    stopAcpStatusTicker();
    return;
  }
  if (!lc.statusTickTimer) {
    lc.statusTickTimer = setInterval(updateAcpClockDomOnly, 1000);
  }
}

function getConsoleWorkspace() {
  const lc = state.liveConsole;
  if (!lc.wsId) return null;
  return (
    state.allWorkspaces.find(w => w.workspace_id === lc.wsId) ||
    state.workspaces.find(w => w.workspace_id === lc.wsId) ||
    lc.detail?.workspace ||
    null
  );
}

function ensureSessionBucket(sessionKey) {
  const lc = state.liveConsole;
  const key = String(sessionKey || lc.sessionKey || 'main').trim() || 'main';
  if (!lc.turnsBySession[key]) {
    lc.turnsBySession[key] = {
      turns: {},
      turnOrder: [],
      seenSeqs: new Set(),
      seenContentKeys: new Set(),
      events: [],
      currentModel: null,
      currentModelName: null,
      currentThoughtLevel: null,
      currentThoughtLevelName: null,
    };
  }
  if (!lc.sessionKeys.includes(key)) {
    lc.sessionKeys.push(key);
  }
  return lc.turnsBySession[key];
}

function selectBestNodeForPty(ws) {
  const reqSlots = Number(ws?.required_slots || 1);
  const reqDisk = Number(ws?.disk_quota_mb || 0);
  const candidates = (state.nodes || []).filter(n => {
    if (n.admin_status !== 'ONLINE' || n.health_status !== 'HEALTHY') return false;
    if (n.available_slots != null && n.available_slots < reqSlots) return false;
    if (n.disk_free_mb != null && reqDisk > 0 && n.disk_free_mb < reqDisk) return false;
    return true;
  });
  candidates.sort((a, b) => (b.available_slots ?? 0) - (a.available_slots ?? 0));
  return candidates[0] || null;
}

function resolveDefaultPtyCommand(ws) {
  const assignedId = ws?.assigned_node_id || state.liveConsole?.snapshot?.node_id || null;
  const targetNode = assignedId
    ? (state.nodes || []).find(n => n.node_id === assignedId)
    : selectBestNodeForPty(ws);
  const osFamily = String(targetNode?.host_info?.os_family || '').toLowerCase();
  return osFamily === 'windows' ? 'powershell' : 'bash -l';
}

function splitAcpUserPrompt(rawText, injectedContext) {
  if (typeof injectedContext === 'string' && injectedContext.trim()) {
    return {
      userText: String(rawText || '').trim(),
      systemContext: injectedContext.trim(),
    };
  }
  const raw = String(rawText || '');
  const trimmedStart = raw.trimStart();
  const hasPreamble =
    trimmedStart.startsWith('[TaskFlow Directory Layout]') ||
    trimmedStart.startsWith('[TaskFlow Goal & Contract Anchor]') ||
    trimmedStart.startsWith('[TaskFlow Controlled Subsession Orchestration]') ||
    trimmedStart.startsWith('[TaskFlow 派生子会话') ||
    trimmedStart.startsWith('[Shared Resources & Credentials]') ||
    trimmedStart.startsWith('[TaskFlow Migrated Session Resume Context]');
  if (hasPreamble) {
    const m =
      /\r?\n\r?\n\[Current Instruction\](?:\r?\n|$)/.exec(raw) ||
      /\r?\n\[Current Instruction\](?:\r?\n|$)/.exec(raw);
    if (m) {
      return {
        userText: raw.slice(m.index + m[0].length).trim(),
        systemContext: raw.slice(0, m.index).trim(),
      };
    }
  }
  return { userText: raw, systemContext: '' };
}

function summarizeInjectedContextTags(sysCtx) {
  const txt = String(sysCtx || '');
  const tags = [];
  if (txt.includes('[TaskFlow Directory Layout]')) tags.push('目录布局');
  if (txt.includes('[TaskFlow Goal & Contract Anchor]')) tags.push('目标契约锚点');
  if (txt.includes('[TaskFlow Controlled Subsession Orchestration]')) tags.push('受控子会话编排');
  if (txt.includes('[TaskFlow 派生子会话')) tags.push('派生子会话感知');
  if (txt.includes('[Shared Resources & Credentials]')) tags.push('共享资源与凭据');
  if (txt.includes('[TaskFlow Migrated Session Resume Context]')) tags.push('迁移续接上下文');
  return tags.length ? tags : ['运行上下文'];
}

const HARVEST_KNOWN_KEYS_FE = ['scope', 'goal_alignment', 'summary', 'deliverables', 'verification', 'open_items'];

function parseJsonObjectSafeFe(raw) {
  const trimmed = String(raw || '').trim();
  if (!trimmed || !trimmed.startsWith('{')) return null;
  try {
    const val = JSON.parse(trimmed);
    return val && typeof val === 'object' && !Array.isArray(val) ? val : null;
  } catch (_) {
    return null;
  }
}

function hasNegationWordFe(words) {
  return words.some(w => w === 'FALSE' || w === 'NO' || w === 'NOT' || w === 'NONE');
}

function hasCaveatOrNegativeWordFe(words) {
  return words.some(
    w =>
      w === 'FALSE' ||
      w === 'NO' ||
      w === 'NOT' ||
      w === 'NONE' ||
      w === 'FAIL' ||
      w === 'FAILED' ||
      w === 'DRIFT' ||
      w === 'MISALIGNED' ||
      w === 'UNALIGNED' ||
      w === 'PARTIAL' ||
      w === 'PARTIALLY' ||
      w === 'BLOCKED' ||
      w === 'EXCEPT' ||
      w === 'EXCEPTION' ||
      w === 'EXCEPTIONS' ||
      w === 'GAP' ||
      w === 'GAPS' ||
      w === 'CAVEAT' ||
      w === 'CAVEATS' ||
      w === 'WARN' ||
      w === 'WARNING' ||
      w === 'INCOMPLETE' ||
      w === 'DEVIATION' ||
      w === 'DEVIATED' ||
      w === 'PENDING' ||
      w === 'UNVERIFIED' ||
      w === 'CONDITIONAL' ||
      w === 'INTENTIONAL' ||
      w === 'VIOLATION' ||
      w === 'VIOLATED' ||
      w === 'BROKEN'
  );
}

function normalizeGoalAlignmentFe(raw) {
  const clean = String(raw || '').trim();
  if (!clean || clean.includes('|')) return '';
  const upper = clean.toUpperCase();
  if (upper === 'PASS' || upper === 'INTENTIONAL_CHANGE' || upper === 'PARTIAL' || upper === 'BLOCKED') {
    return upper;
  }
  const words = upper.split(/[^A-Z0-9]+/).filter(Boolean);
  if (!words.length) return '';
  if (words.length >= 2 && words[0] === 'INTENTIONAL' && words[1] === 'CHANGE') {
    return hasNegationWordFe(words) ? '' : 'INTENTIONAL_CHANGE';
  }
  if (words[0] === 'BLOCKED') {
    return hasNegationWordFe(words) ? '' : 'BLOCKED';
  }
  if (words[0] === 'PARTIAL' || words[0] === 'PARTIALLY') {
    if (hasNegationWordFe(words)) return '';
    return words.includes('BLOCKED') ? 'BLOCKED' : 'PARTIAL';
  }
  const isPositiveLead =
    words[0] === 'PASS' ||
    words[0] === 'PASSED' ||
    words[0] === 'ALIGNED' ||
    (words.length >= 2 && words[0] === 'FULLY' && words[1] === 'ALIGNED');
  if (isPositiveLead) {
    if (words.includes('BLOCKED')) return 'BLOCKED';
    if (words.some(w => w === 'PARTIAL' || w === 'PARTIALLY')) return 'PARTIAL';
    if (!hasCaveatOrNegativeWordFe(words)) return 'PASS';
  }
  return '';
}

function isEmptyOpenItemPlaceholderFe(raw) {
  const low = String(raw || '').trim().toLowerCase();
  return !low || low === 'none' || low === 'n/a' || low === 'na' || low === 'null' || low === 'nil' || low === '-' || low === '无' || low === '暂无' || low === '[]';
}

function hasTaskflowScopeTokenFe(val) {
  if (typeof val === 'string') {
    return val
      .split(/[^A-Za-z0-9_-]+/)
      .filter(Boolean)
      .some(tok => {
        const low = tok.toLowerCase();
        return (
          low === 'main' ||
          low.startsWith('tsk-') ||
          low.startsWith('itm-') ||
          low.startsWith('drf-') ||
          low.startsWith('sub-') ||
          low.startsWith('draft-')
        );
      });
  }
  if (Array.isArray(val)) return val.some(hasTaskflowScopeTokenFe);
  if (val && typeof val === 'object') return Object.values(val).some(hasTaskflowScopeTokenFe);
  return false;
}

function looksLikeHarvestJsonBodyFe(bodyText) {
  const obj = parseJsonObjectSafeFe(bodyText);
  if (!obj) return false;
  const keys = Object.keys(obj);
  if (keys.length === 1) {
    const inner = obj['taskflow-harvest'] || obj.taskflow_harvest;
    if (!inner || typeof inner !== 'object' || Array.isArray(inner)) return false;
    return HARVEST_KNOWN_KEYS_FE.filter(k => Object.prototype.hasOwnProperty.call(inner, k)).length >= 2;
  }
  if (keys.length > 10) return false;
  if (typeof obj.summary !== 'string' || !obj.summary.trim()) return false;
  let alignStr = '';
  if (typeof obj.goal_alignment === 'string') {
    alignStr = obj.goal_alignment;
  } else if (obj.goal_alignment && typeof obj.goal_alignment === 'object' && !Array.isArray(obj.goal_alignment)) {
    const cand = obj.goal_alignment.status ?? obj.goal_alignment.level ?? obj.goal_alignment.result;
    if (typeof cand === 'string') alignStr = cand;
  }
  if (!alignStr || (!normalizeGoalAlignmentFe(alignStr) && !alignStr.includes('|'))) {
    return false;
  }
  const optCount = ['scope', 'deliverables', 'verification', 'open_items'].filter(k => {
    if (!Object.prototype.hasOwnProperty.call(obj, k)) return false;
    const v = obj[k];
    if (k === 'scope') return v != null;
    return v != null && typeof v !== 'boolean' && typeof v !== 'number';
  }).length;
  if (optCount >= 2) return true;
  return hasTaskflowScopeTokenFe(obj.scope);
}

function collectNonPlaceholderScopeScalarsFe(val, parts) {
  if (typeof val === 'string') {
    const clean = val.trim();
    if (!isEmptyOpenItemPlaceholderFe(clean) && !parts.includes(clean)) parts.push(clean);
  } else if (typeof val === 'number' && Number.isFinite(val)) {
    const clean = String(val);
    if (!parts.includes(clean)) parts.push(clean);
  } else if (Array.isArray(val)) {
    for (const item of val) collectNonPlaceholderScopeScalarsFe(item, parts);
  }
}

function normalizeHarvestDisplayObjFe(rawText) {
  const rootObj = parseJsonObjectSafeFe(rawText);
  if (!rootObj) return null;
  const rootKeys = Object.keys(rootObj);
  const obj =
    rootKeys.length === 1 &&
    (rootObj['taskflow-harvest'] || rootObj.taskflow_harvest) &&
    typeof (rootObj['taskflow-harvest'] || rootObj.taskflow_harvest) === 'object' &&
    !Array.isArray(rootObj['taskflow-harvest'] || rootObj.taskflow_harvest)
      ? rootObj['taskflow-harvest'] || rootObj.taskflow_harvest
      : rootObj;

  let scope = '';
  if (typeof obj.scope === 'string') {
    scope = obj.scope.trim();
  } else if (obj.scope && typeof obj.scope === 'object' && !Array.isArray(obj.scope)) {
    const priorityKeys = [
      'draft_id',
      'draft',
      'item_id',
      'item',
      'task_id',
      'task',
      'session_key',
      'session',
      'workspace_id',
      'scope',
      'id',
    ];
    const parts = [];
    for (const k of priorityKeys) {
      if (Object.prototype.hasOwnProperty.call(obj.scope, k)) {
        collectNonPlaceholderScopeScalarsFe(obj.scope[k], parts);
      }
    }
    for (const [k, v] of Object.entries(obj.scope)) {
      if (!priorityKeys.includes(k)) collectNonPlaceholderScopeScalarsFe(v, parts);
    }
    scope = parts.join(' ');
  } else if (Array.isArray(obj.scope)) {
    const parts = [];
    collectNonPlaceholderScopeScalarsFe(obj.scope, parts);
    scope = parts.join(' ');
  }

  let goalAlignment = '';
  if (typeof obj.goal_alignment === 'string') {
    goalAlignment = normalizeGoalAlignmentFe(obj.goal_alignment);
  } else if (obj.goal_alignment && typeof obj.goal_alignment === 'object' && !Array.isArray(obj.goal_alignment)) {
    const rawVal = obj.goal_alignment.status || obj.goal_alignment.level || obj.goal_alignment.result;
    if (typeof rawVal === 'string') goalAlignment = normalizeGoalAlignmentFe(rawVal);
  }

  const summary = typeof obj.summary === 'string' ? obj.summary.trim() : '';

  const deliverables = [];
  const deliv = obj.deliverables;
  const pushDocItem = item => {
    if (typeof item === 'string' && item.trim()) deliverables.push(item.trim());
    else if (item && typeof item === 'object' && !Array.isArray(item)) {
      const p = item.path || item.file;
      if (typeof p === 'string' && p.trim()) deliverables.push(p.trim());
    }
  };
  if (Array.isArray(deliv)) {
    deliv.forEach(pushDocItem);
  } else if (deliv && typeof deliv === 'object') {
    const docs = deliv.workspace_docs ?? deliv.docs ?? deliv.files;
    if (Array.isArray(docs)) docs.forEach(pushDocItem);
    else if (typeof docs === 'string' && docs.trim()) deliverables.push(docs.trim());
    const commit = deliv.data_repo_commit ?? deliv.commit;
    if (typeof commit === 'string' && commit.trim()) deliverables.push(`commit: ${commit.trim()}`);
    const tag = deliv.release_tag ?? deliv.tag;
    if (typeof tag === 'string' && tag.trim()) deliverables.push(`release: ${tag.trim()}`);
  } else if (typeof deliv === 'string' && deliv.trim()) {
    deliverables.push(deliv.trim());
  }

  const verification = [];
  const ver = obj.verification;
  if (Array.isArray(ver)) {
    for (const item of ver) {
      if (typeof item === 'string') {
        const clean = item.trim();
        if (clean) verification.push(clean);
      } else if (item && typeof item === 'object' && !Array.isArray(item)) {
        const cmd = typeof (item.command || item.cmd) === 'string' ? (item.command || item.cmd).trim() : '';
        const res = typeof (item.result || item.status) === 'string' ? (item.result || item.status).trim() : '';
        if (cmd && res) {
          verification.push(`${cmd}: ${res}`);
        } else {
          const compact = JSON.stringify(item);
          if (compact && compact !== '{}') verification.push(compact);
        }
      } else if (item != null) {
        const compact = JSON.stringify(item);
        if (compact && compact !== '[]') verification.push(compact);
      }
    }
  } else if (ver && typeof ver === 'object') {
    for (const [k, v] of Object.entries(ver)) {
      if (v == null) continue;
      const valStr = typeof v === 'string' ? v.trim() : JSON.stringify(v);
      if (valStr) verification.push(`${String(k).trim()}: ${valStr}`);
    }
  } else if (typeof ver === 'string' && ver.trim()) {
    verification.push(ver.trim());
  }

  const openItems = [];
  const oi = obj.open_items;
  if (Array.isArray(oi)) {
    for (const item of oi) {
      let s = '';
      if (typeof item === 'string') {
        s = item.trim();
      } else if (item && typeof item === 'object' && !Array.isArray(item)) {
        for (const k of ['title', 'summary', 'description', 'text', 'item']) {
          if (typeof item[k] === 'string' && item[k].trim()) {
            s = item[k].trim();
            break;
          }
        }
        if (!s) s = JSON.stringify(item);
      } else if (item != null) {
        s = JSON.stringify(item);
      }
      if (!isEmptyOpenItemPlaceholderFe(s)) openItems.push(s);
    }
  } else if (oi && typeof oi === 'object') {
    for (const [k, v] of Object.entries(oi)) {
      if (v == null) continue;
      const valStr = typeof v === 'string' ? v.trim() : JSON.stringify(v);
      if (!isEmptyOpenItemPlaceholderFe(valStr)) {
        const keyClean = String(k).trim();
        openItems.push(keyClean ? `${keyClean}: ${valStr}` : valStr);
      }
    }
  } else if (typeof oi === 'string' && !isEmptyOpenItemPlaceholderFe(oi)) {
    openItems.push(oi.trim());
  }

  return { scope, goalAlignment, summary, deliverables, verification, openItems };
}

function splitAcpAssistantHarvest(rawText, isCompleted = true) {
  const raw = String(rawText || '');
  if (!raw || (!raw.includes('```') && !raw.includes('~~~'))) {
    return { bodyText: raw, harvestBlocks: [] };
  }
  const harvestBlocks = [];
  const len = raw.length;
  let pos = 0;

  while (pos < len) {
    const nlIdx = raw.indexOf('\n', pos);
    const lineEnd = nlIdx === -1 ? len : nlIdx;
    const nextPos = nlIdx === -1 ? len : nlIdx + 1;
    const lineNoCr = raw.slice(pos, lineEnd).replace(/\r$/, '');
    const mOpen = /^ {0,3}(`{3,}|~{3,})(.*)$/.exec(lineNoCr);
    if (mOpen && !(mOpen[1][0] === '`' && mOpen[2].includes('`'))) {
      const fenceChar = mOpen[1][0];
      const fenceLen = mOpen[1].length;
      const lang = (mOpen[2].trim().split(/\s+/)[0] || '').toLowerCase();
      const openPos = pos;
      const bodyStart = nextPos;
      let innerPos = bodyStart;
      let closed = null;

      while (innerPos < len) {
        const innerNl = raw.indexOf('\n', innerPos);
        const innerLineEnd = innerNl === -1 ? len : innerNl;
        const innerNextPos = innerNl === -1 ? len : innerNl + 1;
        const innerNoCr = raw.slice(innerPos, innerLineEnd).replace(/\r$/, '');
        const closeRe = fenceChar === '`' ? /^ {0,3}(`{3,})[ \t]*$/ : /^ {0,3}(~{3,})[ \t]*$/;
        const mClose = closeRe.exec(innerNoCr);
        if (mClose && mClose[1].length >= fenceLen) {
          let bodyEnd = innerPos;
          if (bodyEnd > bodyStart && raw.charCodeAt(bodyEnd - 1) === 10) {
            bodyEnd -= 1;
            if (bodyEnd > bodyStart && raw.charCodeAt(bodyEnd - 1) === 13) bodyEnd -= 1;
          }
          closed = { bodyEnd, closeEnd: innerNextPos, innerNextPos };
          break;
        }
        if (innerNextPos <= innerPos) break;
        innerPos = innerNextPos;
      }

      if (closed) {
        const blockRaw = raw.slice(bodyStart, closed.bodyEnd).trim();
        const isHarvestLang = lang === 'taskflow-harvest' || lang === 'taskflow_harvest';
        const isJsonHarvest = (lang === '' || lang === 'json') && looksLikeHarvestJsonBodyFe(blockRaw);
        if (isHarvestLang || isJsonHarvest) {
          harvestBlocks.push({
            openPos,
            closeEnd: closed.closeEnd,
            lang,
            raw: blockRaw,
            parsed: normalizeHarvestDisplayObjFe(blockRaw),
            unclosed: false,
          });
        }
        if (closed.innerNextPos <= pos) break;
        pos = closed.innerNextPos;
        continue;
      } else {
        const blockRaw = raw.slice(bodyStart).trim();
        const isUnclosedTaskflow = lang === 'taskflow-harvest' || lang === 'taskflow_harvest';
        const isUnclosedWrappedOrDirectJson =
          !isCompleted &&
          (lang === '' || lang === 'json') &&
          blockRaw.startsWith('{') &&
          (/^\{\s*"taskflow[-_]harvest"\s*:/.test(blockRaw) ||
            (/"goal_alignment"\s*:/.test(blockRaw) && /"summary"\s*:/.test(blockRaw)));
        if (isUnclosedTaskflow || isUnclosedWrappedOrDirectJson) {
          harvestBlocks.push({
            openPos,
            closeEnd: len,
            lang,
            raw: blockRaw,
            parsed: normalizeHarvestDisplayObjFe(blockRaw),
            unclosed: true,
          });
        }
        break;
      }
    }
    if (nextPos <= pos) break;
    pos = nextPos;
  }

  if (!harvestBlocks.length) {
    return { bodyText: raw, harvestBlocks: [] };
  }
  let bodyOut = '';
  let cursor = 0;
  for (const b of harvestBlocks) {
    let chunkBefore = raw.slice(cursor, b.openPos);
    chunkBefore = chunkBefore.replace(/(?:^|\r?\n)[ \t]*-{3,}[ \t]*(?:\r?\n)*$/, m =>
      m.startsWith('\r\n') ? '\r\n' : m.startsWith('\n') ? '\n' : ''
    );
    bodyOut += chunkBefore;
    cursor = b.closeEnd;
  }
  bodyOut += raw.slice(cursor);
  bodyOut = bodyOut.replace(/(?:\r?\n){3,}/g, '\n\n').trim();
  return { bodyText: bodyOut, harvestBlocks };
}

function renderAcpTurnHarvestBlockRowsFe(block, index, total) {
  const parsed = block?.parsed;
  const headerBadge =
    total > 1
      ? `<div class="text-[10px] font-semibold text-slate-500">#${index + 1}${block.unclosed ? ' · 未闭合' : ''}</div>`
      : '';
  const rowsHtml = parsed
    ? [
        parsed.scope
          ? `<div><span class="font-semibold text-slate-700">Scope：</span><span class="badge-mono">${esc(parsed.scope)}</span></div>`
          : '',
        parsed.summary
          ? `<div><span class="font-semibold text-slate-700">摘要：</span><span>${esc(parsed.summary)}</span></div>`
          : '',
        parsed.deliverables?.length
          ? `<div><span class="font-semibold text-slate-700">交付物：</span><span class="badge-mono">${parsed.deliverables.map(d => esc(d)).join(' · ')}</span></div>`
          : '',
        parsed.verification?.length
          ? `<div><span class="font-semibold text-slate-700">验证：</span><ul class="list-disc pl-4 mt-0.5 space-y-0.5">${parsed.verification.map(v => `<li class="badge-mono">${esc(v)}</li>`).join('')}</ul></div>`
          : '',
        parsed.openItems?.length
          ? `<div><span class="font-semibold text-amber-800">待闭环：</span><ul class="list-disc pl-4 mt-0.5 space-y-0.5 text-amber-900">${parsed.openItems.map(o => `<li>${esc(o)}</li>`).join('')}</ul></div>`
          : '',
      ]
        .filter(Boolean)
        .join('')
    : '';
  return `
    <div class="${index > 0 ? 'pt-2 border-t border-slate-200/80' : ''} space-y-1.5">
      ${headerBadge}
      ${rowsHtml}
      <pre class="mt-1 p-2 rounded-lg bg-slate-900 text-slate-100 badge-mono text-[10px] overflow-x-auto whitespace-pre-wrap break-words">${esc(block?.raw || '')}</pre>
    </div>
  `;
}

function isQuietPassHarvestBlocks(harvestBlocks, isCompleted = true) {
  if (!isCompleted || !Array.isArray(harvestBlocks) || !harvestBlocks.length) {
    return false;
  }
  if (!harvestBlocks.every(b => b && !b.unclosed && b.parsed)) {
    return false;
  }
  const last = harvestBlocks[harvestBlocks.length - 1];
  const align = String(last.parsed?.goalAlignment || '').trim().toUpperCase();
  if (align !== 'PASS') return false;
  const totalOpen = harvestBlocks.reduce(
    (acc, b) => acc + (Array.isArray(b.parsed?.openItems) ? b.parsed.openItems.length : 0),
    0
  );
  return totalOpen === 0;
}

function renderAcpTurnHarvestDetails(harvestBlocks, turnIndex, isOpen, isCompleted = true, opts = {}) {
  if (!Array.isArray(harvestBlocks) || !harvestBlocks.length) return '';
  const last = harvestBlocks[harvestBlocks.length - 1];
  const parsed = last.parsed;
  const align = String(parsed?.goalAlignment || '');
  const alignCls =
    align === 'PASS'
      ? 'bg-emerald-50 border-emerald-200 text-emerald-700'
      : align === 'INTENTIONAL_CHANGE'
        ? 'bg-indigo-50 border-indigo-200 text-indigo-700'
        : align === 'PARTIAL'
          ? 'bg-amber-50 border-amber-200 text-amber-800'
          : align === 'BLOCKED'
            ? 'bg-rose-50 border-rose-200 text-rose-700'
            : 'bg-slate-100 border-slate-200 text-slate-700';

  const statusChip = last.unclosed
    ? `<span class="px-1.5 py-0.5 rounded border font-medium ${!isCompleted ? 'bg-sky-50 border-sky-200 text-sky-700' : 'bg-amber-50 border-amber-200 text-amber-800'}">${!isCompleted ? '生成中…' : '未闭合'}</span>`
    : align
      ? `<span class="px-1.5 py-0.5 rounded border font-semibold max-w-[160px] truncate ${alignCls}" title="${esc(align)}">${esc(align)}</span>`
      : '';
  const totalOpenCount = harvestBlocks.reduce(
    (acc, b) => acc + (Array.isArray(b?.parsed?.openItems) ? b.parsed.openItems.length : 0),
    0
  );
  const openCountChip =
    totalOpenCount > 0
      ? `<span class="px-1.5 py-0.5 rounded border bg-amber-50 border-amber-200 text-amber-800 font-medium">待闭环 ${totalOpenCount}</span>`
      : '';
  const multiChip =
    harvestBlocks.length > 1
      ? `<span class="px-1.5 py-0.5 rounded border bg-white border-slate-200 text-slate-600 font-medium">共 ${harvestBlocks.length} 条</span>`
      : '';

  const blocksHtml = harvestBlocks
    .map((b, i) => renderAcpTurnHarvestBlockRowsFe(b, i, harvestBlocks.length))
    .join('');

  const quiet = opts?.quiet ?? isQuietPassHarvestBlocks(harvestBlocks, isCompleted);
  if (quiet) {
    return `
    <details data-turn-harvest="${esc(String(turnIndex))}"${isOpen ? ' open' : ''} data-harvest-quiet="1" class="${isOpen ? '' : 'hidden '}text-left">
      <summary class="sr-only">结构化收割 ${statusChip}${multiChip}</summary>
      <div class="mt-1 rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-[11px] text-slate-600 space-y-2">
        ${blocksHtml}
      </div>
    </details>
  `;
  }

  return `
    <details data-turn-harvest="${esc(String(turnIndex))}"${isOpen ? ' open' : ''} class="group text-left">
      <summary class="list-none inline-flex items-center gap-1.5 cursor-pointer select-none text-[10px] text-slate-600 hover:text-slate-800 px-2 py-0.5 rounded-full bg-slate-100/90 border border-slate-200">
        <span class="text-[9px] text-slate-400 group-open:hidden">▸</span>
        <span class="text-[9px] text-slate-400 hidden group-open:inline">▾</span>
        <span class="font-medium">结构化收割</span>
        ${statusChip}
        ${openCountChip}
        ${multiChip}
      </summary>
      <div class="mt-1 rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-[11px] text-slate-600 space-y-2">
        ${blocksHtml}
      </div>
    </details>
  `;
}

function isRestrictedWorkspaceRelPath(relPath, scope = 'workspace') {
  const clean = String(relPath || '').replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  if (!clean) return false;
  const segs = clean.split('/');
  if (segs.some(seg => seg === '..' || seg.toLowerCase() === '.git')) {
    return true;
  }
  // Backend control_http::reject_blocked_workspace_runtime_path skips runtime checks for Data scope.
  if (scope === 'data') {
    return false;
  }
  const cleanLower = clean.toLowerCase();
  if (cleanLower === '.taskflow/runtime_state.json' || cleanLower === '.taskflow/runtime_epoch') {
    return true;
  }
  const bases =
    scope === 'tmp'
      ? ['runtime', '.taskflow/runtime', 'tmp/.taskflow-runtime', '.taskflow-runtime']
      : ['.taskflow/runtime', 'tmp/.taskflow-runtime'];
  for (const base of bases) {
    if (
      cleanLower === base ||
      cleanLower === `${base}.staging` ||
      cleanLower.startsWith(`${base}.staging/`) ||
      cleanLower === `${base}.old` ||
      cleanLower.startsWith(`${base}.old/`)
    ) {
      return true;
    }
    if (cleanLower.startsWith(`${base}/`)) {
      const sub = cleanLower.slice(base.length + 1);
      if (sub === 'resources.json' || sub === 'ssh/config') {
        return false;
      }
      return true;
    }
  }
  return false;
}

function effectiveScopeSource(scope, source = 'auto') {
  return scope === 'data' || scope === 'tmp' ? 'live' : source || 'auto';
}

function resolveScopedSegments(rawTail, scope = 'workspace') {
  const stack = [];
  for (const seg of String(rawTail || '').replace(/\\/g, '/').split('/')) {
    if (!seg || seg === '.') continue;
    if (seg === '..') {
      if (!stack.length) return { valid: false, rel: '' };
      stack.pop();
      continue;
    }
    stack.push(seg);
  }
  const rel = stack.join('/');
  if (rel && isRestrictedWorkspaceRelPath(rel, scope)) {
    return { valid: false, rel: '' };
  }
  return { valid: true, rel };
}

function normalizeScopedTailPath(rawTail, scope = 'workspace') {
  const res = resolveScopedSegments(rawTail, scope);
  return res.valid && res.rel ? res.rel : null;
}

function findScopedMarkerTail(cleanFull, markerBody) {
  const needle = `/${markerBody}/`;
  const pos = cleanFull.lastIndexOf(needle);
  if (pos >= 0) {
    return { matched: true, tail: cleanFull.slice(pos + needle.length).replace(/^\/+/, '') };
  }
  if (cleanFull.startsWith(`${markerBody}/`)) {
    return { matched: true, tail: cleanFull.slice(markerBody.length + 1).replace(/^\/+/, '') };
  }
  if (cleanFull === markerBody || cleanFull.endsWith(`/${markerBody}`)) {
    return { matched: true, tail: '' };
  }
  return { matched: false, tail: '' };
}

function normalizeRelativeWorkspacePath(rawRel, baseDir = '', scope = 'workspace') {
  const str = String(rawRel || '').trim();
  if (!str) return null;
  const hashIdx = str.indexOf('#');
  const qIdx = str.indexOf('?');
  const cut = [hashIdx, qIdx].filter(i => i >= 0).sort((a, b) => a - b)[0];
  const pathOnly = cut != null ? str.slice(0, cut) : str;
  const isNonRelative = p =>
    !p ||
    /^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(p) ||
    p.startsWith('//') ||
    p.startsWith('/') ||
    /^\$\{?TASKFLOW_[A-Z_]+_DIR\}?(?:\/|$)/.test(p);
  const rawNorm = pathOnly.replace(/\\/g, '/');
  if (isNonRelative(rawNorm)) {
    return null;
  }
  let decoded = pathOnly;
  try {
    decoded = decodeURIComponent(pathOnly);
  } catch {
    decoded = pathOnly;
  }
  const decodedNorm = decoded.replace(/\\/g, '/');
  if (isNonRelative(decodedNorm)) {
    return null;
  }
  const cleanBase = String(baseDir || '').replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  const combined = cleanBase ? `${cleanBase}/${decodedNorm}` : decodedNorm;
  return normalizeScopedTailPath(combined, scope || 'workspace');
}

function feParentDir(relPath) {
  const norm = String(relPath || '').replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  const idx = norm.lastIndexOf('/');
  return idx >= 0 ? norm.slice(0, idx) : '';
}

function matchWorkspaceLinkScopeAndTail(cleanFull, wsCtx) {
  const envData = /^\$\{?TASKFLOW_DATA_DIR\}?(?:\/(.*))?$/.exec(cleanFull);
  if (envData) return { scope: 'data', tail: envData[1] || '' };
  const envTmp = /^\$\{?TASKFLOW_TMP_DIR\}?(?:\/(.*))?$/.exec(cleanFull);
  if (envTmp) return { scope: 'tmp', tail: envTmp[1] || '' };
  const envWs = /^\$\{?TASKFLOW_WORKSPACE_DIR\}?(?:\/(.*))?$/.exec(cleanFull);
  if (envWs) return { scope: 'workspace', tail: envWs[1] || '' };
  const envArt = /^\$\{?TASKFLOW_ARTIFACTS_DIR\}?(?:\/(.*))?$/.exec(cleanFull);
  if (envArt) {
    return {
      scope: 'workspace',
      tail: envArt[1] ? `artifacts/${envArt[1]}` : 'artifacts',
      forceDir: !envArt[1],
      fromArtifactsEnv: true,
    };
  }

  const candidates = [];
  if (wsCtx?.workDir) candidates.push(String(wsCtx.workDir).trim());
  if (wsCtx?.wsId && wsCtx.wsId !== wsCtx?.workDir) candidates.push(String(wsCtx.wsId).trim());

  // Check .scratch/workspaces/<id>/ (tmp scope) before /workspaces/<id>/ since tmp path also contains /workspaces/<id>/
  for (const cand of candidates) {
    if (!cand) continue;
    const normCand = cand.replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
    if (!normCand) continue;
    const m = findScopedMarkerTail(cleanFull, `.scratch/workspaces/${normCand}`);
    if (m.matched) return { scope: 'tmp', tail: m.tail };
  }

  // Check .workdata/<id>/ (default $TASKFLOW_DATA_DIR location, including ../../.workdata/<id>/ and pre-migration paths)
  for (const cand of candidates) {
    if (!cand) continue;
    const normCand = cand.replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
    if (!normCand) continue;
    const m = findScopedMarkerTail(cleanFull, `.workdata/${normCand}`);
    if (m.matched) return { scope: 'data', tail: m.tail };
  }

  if (wsCtx?.activeDataDir) {
    const dataNorm = String(wsCtx.activeDataDir).replace(/\\/g, '/').replace(/\/+$/, '');
    if (dataNorm) {
      const dataPrefix = `${dataNorm}/`;
      if (cleanFull.startsWith(dataPrefix)) {
        return { scope: 'data', tail: cleanFull.slice(dataPrefix.length).replace(/^\/+/, '') };
      }
      if (
        cleanFull.toLowerCase().startsWith(dataPrefix.toLowerCase()) &&
        /^[A-Za-z]:\//.test(dataNorm)
      ) {
        return { scope: 'data', tail: cleanFull.slice(dataPrefix.length).replace(/^\/+/, '') };
      }
      if (cleanFull === dataNorm || (cleanFull.toLowerCase() === dataNorm.toLowerCase() && /^[A-Za-z]:\//.test(dataNorm))) {
        return { scope: 'data', tail: '' };
      }
    }
  }

  for (const cand of candidates) {
    if (!cand) continue;
    const normCand = cand.replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
    if (!normCand) continue;
    const m = findScopedMarkerTail(cleanFull, `workspaces/${normCand}`);
    if (m.matched) {
      // Safeguard for custom TASKFLOW_SCRATCH_ROOT whose parent path omits /.scratch/:
      // chat-attachments/ only exists under node-local $TASKFLOW_TMP_DIR.
      if (m.tail === 'chat-attachments' || m.tail.startsWith('chat-attachments/')) {
        return { scope: 'tmp', tail: m.tail };
      }
      if (m.tail === 'tmp/chat-attachments' || m.tail.startsWith('tmp/chat-attachments/')) {
        return { scope: 'tmp', tail: m.tail.slice('tmp/'.length) };
      }
      return { scope: 'workspace', tail: m.tail };
    }
  }

  return { scope: null, tail: '' };
}

function resolveWorkspaceFileLink(fileUrl, wsCtx) {
  const str = String(fileUrl || '').trim();
  const hashIdx = str.indexOf('#');
  const lineAnchor = hashIdx >= 0 ? str.slice(hashIdx) : '';
  const rawWithoutHash = hashIdx >= 0 ? str.slice(0, hashIdx) : str;
  const qIdx = rawWithoutHash.indexOf('?');
  const rawPathPre = qIdx >= 0 ? rawWithoutHash.slice(0, qIdx) : rawWithoutHash;
  const rejectRemote = rawVal => ({
    scope: null,
    relPath: '',
    isDir: false,
    rejected: true,
    lineAnchor,
    fullPath: rawVal,
  });

  if (/^\/\/|^\\\\/.test(rawPathPre)) {
    return rejectRemote(rawPathPre);
  }
  let rawPathPart = rawPathPre;
  if (/^file:\/\//i.test(rawPathPre)) {
    const afterScheme = rawPathPre.slice('file://'.length);
    if (afterScheme.startsWith('/') || afterScheme.startsWith('\\')) {
      rawPathPart = afterScheme;
    } else if (/^localhost(?:[\\/]|$)/i.test(afterScheme)) {
      rawPathPart = afterScheme.slice('localhost'.length) || '/';
    } else if (/^[A-Za-z]:[\\/]/.test(afterScheme)) {
      rawPathPart = afterScheme;
    } else {
      return rejectRemote(rawPathPre);
    }
  }
  let decoded = rawPathPart;
  try {
    decoded = decodeURIComponent(rawPathPart);
  } catch {
    decoded = rawPathPart;
  }
  decoded = decoded.replace(/\\/g, '/').replace(/^\/([A-Za-z]:\/)/, '$1');
  if (decoded.startsWith('//')) {
    return rejectRemote(decoded);
  }
  const cleanFull = decoded.replace(/\/+$/, '');

  const matched = matchWorkspaceLinkScopeAndTail(cleanFull, wsCtx);
  let scope = matched.scope;
  let relPath = '';
  let rejected = false;
  if (scope && matched.tail) {
    const segRes = resolveScopedSegments(matched.tail, scope);
    if (!segRes.valid) {
      scope = null;
      relPath = '';
      rejected = true;
    } else {
      relPath = segRes.rel;
    }
  }
  const isDir =
    !rejected &&
    Boolean(scope) &&
    (decoded.endsWith('/') ||
      Boolean(matched.forceDir) ||
      (Boolean(matched.fromArtifactsEnv) && relPath === 'artifacts') ||
      !relPath);

  return { scope, relPath, isDir, rejected, lineAnchor, fullPath: cleanFull };
}

function resolveTurnAttachmentTarget(rawPath, opts = {}) {
  const alreadyDecoded = Boolean(opts?.alreadyDecoded);
  const raw = String(rawPath || '').trim().replace(/\\/g, '/');
  if (!raw || raw.endsWith('/')) return null;
  let decoded = raw;
  if (!alreadyDecoded) {
    try {
      decoded = decodeURIComponent(raw);
    } catch {
      decoded = raw;
    }
  }
  const clean = decoded.replace(/\\/g, '/');
  if (
    !clean ||
    clean.endsWith('/') ||
    clean.startsWith('//') ||
    /^[A-Za-z]:(?:\/|$)/.test(clean) ||
    /^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(clean)
  ) {
    return null;
  }
  const norm = clean.replace(/^\/+/, '');
  if (!norm || /^[A-Za-z]:(?:\/|$)/.test(norm) || norm.split('/').some(seg => seg === '..')) return null;
  const attScope =
    norm.startsWith('chat-attachments/') || norm.startsWith('tmp/chat-attachments/')
      ? 'tmp'
      : 'workspace';
  const segNorm = normalizeScopedTailPath(norm, attScope);
  if (!segNorm) return null;
  if (
    segNorm === 'chat-attachments' ||
    segNorm === 'tmp' ||
    segNorm === 'tmp/chat-attachments' ||
    segNorm === 'artifacts' ||
    segNorm === 'drafts' ||
    segNorm === '.taskflow'
  ) {
    return null;
  }
  if (segNorm.startsWith('chat-attachments/')) {
    if (isRestrictedWorkspaceRelPath(segNorm, 'tmp')) return null;
    return { scope: 'tmp', path: segNorm, source: 'live' };
  }
  if (segNorm.startsWith('tmp/chat-attachments/')) {
    const stripped = segNorm.slice('tmp/'.length);
    if (!stripped || isRestrictedWorkspaceRelPath(stripped, 'tmp')) return null;
    return { scope: 'tmp', path: stripped, source: 'live' };
  }
  if (isRestrictedWorkspaceRelPath(segNorm, 'workspace')) return null;
  return { scope: 'workspace', path: segNorm, source: 'auto' };
}

function resolveRelativeScopedPath(rawPath, opts = {}) {
  const str = String(rawPath || '').trim();
  if (!str) return null;
  const hashIdx = str.indexOf('#');
  const lineAnchor = hashIdx >= 0 ? str.slice(hashIdx) : '';
  const beforeHash = hashIdx >= 0 ? str.slice(0, hashIdx) : str;
  const qIdx = beforeHash.indexOf('?');
  const pathOnly = (qIdx >= 0 ? beforeHash.slice(0, qIdx) : beforeHash).trim();
  if (!pathOnly) return null;
  const normalizedPathOnly = pathOnly.replace(/\\/g, '/');
  if (/^(https?|javascript|vbscript|data):/i.test(normalizedPathOnly) || normalizedPathOnly.startsWith('//')) {
    return null;
  }
  let decodedPathOnly = pathOnly;
  try {
    decodedPathOnly = decodeURIComponent(pathOnly);
  } catch {
    decodedPathOnly = pathOnly;
  }
  const normalizedDecoded = decodedPathOnly.replace(/\\/g, '/');
  if (/^(https?|javascript|vbscript|data):/i.test(normalizedDecoded) || normalizedDecoded.startsWith('//')) {
    return null;
  }

  const isWinDrivePath = /^\/?[A-Za-z]:(?:\/|$)/.test(normalizedPathOnly) || /^\/?[A-Za-z]:(?:\/|$)/.test(normalizedDecoded);
  const hasExplicitScopeToken =
    /^\$\{?TASKFLOW_/.test(pathOnly) ||
    /^\$\{?TASKFLOW_/.test(normalizedDecoded) ||
    /^file:\/\//i.test(pathOnly) ||
    /^file:\/\//i.test(normalizedDecoded) ||
    isWinDrivePath ||
    normalizedPathOnly.startsWith('/') ||
    normalizedDecoded.startsWith('/') ||
    /(?:^|\/)(?:\.workdata|\.scratch\/workspaces)(?:\/|$)/.test(normalizedPathOnly) ||
    /(?:^|\/)(?:\.workdata|\.scratch\/workspaces)(?:\/|$)/.test(normalizedDecoded);
  const hasWorkspaceSegMarker =
    /(?:^|\/)workspaces(?:\/|$)/.test(normalizedPathOnly) ||
    /(?:^|\/)workspaces(?:\/|$)/.test(normalizedDecoded);

  const looksExplicit =
    hasExplicitScopeToken ||
    hasWorkspaceSegMarker ||
    /^(?:\.\.?[\\/])/.test(pathOnly) ||
    /^(?:\.\.?\/)/.test(normalizedDecoded);

  if (looksExplicit) {
    const resolved = resolveWorkspaceFileLink(str, opts);
    if (resolved.scope && resolved.relPath && !resolved.isDir) {
      return {
        scope: resolved.scope,
        relPath: resolved.relPath,
        source: effectiveScopeSource(resolved.scope, opts.source),
        lineAnchor: resolved.lineAnchor,
        explicit: true,
      };
    }
    if (resolved.isDir || resolved.rejected || hasExplicitScopeToken) {
      return null;
    }
  }

  const normForAtt = normalizedDecoded.replace(/^\.\//, '');
  if (
    normForAtt === 'chat-attachments' ||
    normForAtt === 'chat-attachments/' ||
    normForAtt === 'tmp/chat-attachments' ||
    normForAtt === 'tmp/chat-attachments/'
  ) {
    return null;
  }
  if (normForAtt.startsWith('chat-attachments/') || normForAtt.startsWith('tmp/chat-attachments/')) {
    const attTarget = resolveTurnAttachmentTarget(normForAtt, { alreadyDecoded: true });
    if (attTarget && attTarget.scope === 'tmp' && attTarget.path) {
      return {
        scope: 'tmp',
        relPath: attTarget.path,
        source: 'live',
        lineAnchor,
        explicit: true,
      };
    }
    return null;
  }

  const effScope = opts.scope || 'workspace';
  const normRel = normalizeRelativeWorkspacePath(str, opts.baseDir || '', effScope);
  if (!normRel) return null;
  if (isRestrictedWorkspaceRelPath(normRel, effScope)) return null;
  return {
    scope: effScope,
    relPath: normRel,
    source: effectiveScopeSource(effScope, opts.source),
    lineAnchor,
    explicit: false,
  };
}

function formatAcpExecTarget(target, wsCtx) {
  const rawStr = String(target ?? '');
  const raw = rawStr.trim();
  if (!raw || /^\s/.test(rawStr)) return raw;
  const startsAnchoredPath =
    /^(?:\/|[A-Za-z]:[\\/]|~\/|\.\.?[\\/]|\$\{?TASKFLOW_[A-Z_]+_DIR\}?(?:[\\/]|$)|file:\/\/\/?|(?:\.workdata|\.scratch[\\/]workspaces|workspaces)[\\/])/.test(raw);
  if (
    !startsAnchoredPath ||
    /[;\n\r|&`]|\$\(/.test(raw) ||
    /\s+(?:--?[A-Za-z0-9]|\/|[A-Za-z]:[\\/]|~\/|\.\.?[\\/]|\$\{?TASKFLOW_|file:\/\/|workspaces[\\/]|\.workdata[\\/]|\.scratch[\\/])/.test(raw)
  ) {
    return raw;
  }
  const resolved = resolveWorkspaceFileLink(raw, wsCtx);
  if (!resolved.scope || resolved.rejected) return raw;
  const cleanTail = resolved.relPath;
  if (resolved.scope === 'tmp') {
    return cleanTail ? `[tmp] ${cleanTail}` : '[tmp]';
  }
  if (resolved.scope === 'data') {
    return cleanTail ? `[data] ${cleanTail}` : '[data]';
  }
  if (resolved.scope === 'workspace') {
    return cleanTail || '.';
  }
  return raw;
}

function resolveWorkspaceFailedItemError(items, preferredItemId) {
  const list = Array.isArray(items) ? items : [];
  if (preferredItemId) {
    const pref = list.find(
      it => it.item_id === preferredItemId && it.status === 'FAILED' && it.last_error
    );
    if (pref) return String(pref.last_error || '').trim();
  }
  for (let i = list.length - 1; i >= 0; i--) {
    if (list[i].status === 'FAILED' && list[i].last_error) {
      return String(list[i].last_error || '').trim();
    }
  }
  return '';
}

function extractAcpText(payload) {
  if (!payload || typeof payload !== 'object') return '';
  if (typeof payload.prompt === 'string') return payload.prompt;
  if (typeof payload.text === 'string') return payload.text;
  if (typeof payload.delta === 'string') return payload.delta;
  if (typeof payload.thought === 'string') return payload.thought;
  if (payload.content && typeof payload.content === 'object') {
    if (typeof payload.content.text === 'string') return payload.content.text;
  }
  if (Array.isArray(payload.content)) {
    return payload.content
      .map(c => (c && typeof c.text === 'string' ? c.text : ''))
      .filter(Boolean)
      .join('');
  }
  return '';
}

function normalizeExecStatus(raw) {
  const s = String(raw || '').toLowerCase();
  if (!s || s === 'pending' || s === 'in_progress' || s === 'running' || s === 'started') {
    return 'running';
  }
  if (s.includes('await') || s.includes('approval')) return 'awaiting_approval';
  if (s.includes('sandbox') || s.includes('block') || s.includes('denied')) return 'blocked';
  if (s === 'cancelled' || s === 'canceled' || s === 'stopped') return 'stopped';
  if (s === 'failed' || s === 'error') return 'failed';
  return 'completed';
}

function formatToolOutputText(payload) {
  if (!payload || typeof payload !== 'object') return '';
  const parts = [];
  const seen = new Set();
  const pushUnique = chunk => {
    const rawStr = String(chunk ?? '').replace(/\r\n?/g, '\n');
    const key = rawStr.trim();
    if (!key || seen.has(key)) return;
    seen.add(key);
    parts.push(rawStr);
  };
  if (typeof payload.rawOutput === 'string' && payload.rawOutput) {
    pushUnique(payload.rawOutput);
  } else if (typeof payload.rawOutput === 'number' || typeof payload.rawOutput === 'boolean') {
    pushUnique(String(payload.rawOutput));
  } else if (payload.rawOutput && typeof payload.rawOutput === 'object') {
    pushUnique(JSON.stringify(payload.rawOutput, null, 2));
  }
  if (Array.isArray(payload.content)) {
    payload.content.forEach(item => {
      if (item?.content?.text) pushUnique(item.content.text);
      else if (typeof item?.text === 'string') pushUnique(item.text);
    });
  }
  const hasExplicitOutput =
    payload.rawOutput != null || (Array.isArray(payload.content) && payload.content.length > 0);
  const toolInput = payload.rawInput ?? payload.args;
  if (!parts.length && !hasExplicitOutput && toolInput) {
    pushUnique(typeof toolInput === 'string' ? toolInput : JSON.stringify(toolInput, null, 2));
  }
  return parts.join('\n');
}

function ingestSessionUpdate(rec, opts = {}) {
  if (!rec || typeof rec !== 'object') return;
  const fromHistory = Boolean(opts.fromHistory);
  const lc = state.liveConsole;
  const skey = rec.session_key || lc.sessionKey || 'main';
  const bucket = ensureSessionBucket(skey);
  const contentKey = `${rec.turn_index ?? 0}:${rec.kind || ''}:${rec.seq ?? 0}:${rec.timestamp || ''}`;
  if (bucket.seenContentKeys.has(contentKey)) return;
  bucket.seenContentKeys.add(contentKey);

  if (!fromHistory && typeof rec.seq === 'number' && rec.seq > 0) {
    const liveSeqKey = `live:${lc.epoch || 0}:${rec.seq}`;
    if (bucket.seenSeqs.has(liveSeqKey)) return;
    bucket.seenSeqs.add(liveSeqKey);
    if (rec.seq > lc.lastSeq) lc.lastSeq = rec.seq;
  }
  bucket.events.push(rec);
  lc.rawEvents.push(
    `[SESSION_UPDATE seq=${rec.seq ?? '-'} session=${skey} turn=${rec.turn_index ?? 0} kind=${rec.kind}] ${JSON.stringify(rec.payload || {})}`
  );
  if (lc.rawEvents.length > 600) lc.rawEvents.splice(0, lc.rawEvents.length - 600);

  const kind = String(rec.kind || '');
  const payload = rec.payload || {};
  if (kind === 'CONFIG_OPTION_UPDATE') {
    const turnIdx = Number(rec.turn_index || 0);
    const existingTurn = turnIdx > 0 ? bucket.turns[turnIdx] || null : null;
    const isFullSnapshot =
      Array.isArray(payload.configOptions) ||
      Array.isArray(payload.config_options) ||
      Boolean(String(payload.current_model || '').trim());
    applyAcpModelEffortPayload(
      bucket,
      existingTurn,
      payload,
      isFullSnapshot,
      fromHistory ? null : skey
    );
    if (!fromHistory && skey === lc.sessionKey) {
      renderAcpModelEffortPill();
    }
    return;
  }
  if (kind === 'SESSION_CLOSED') {
    bucket.closed = true;
    if (payload?.destroyed === true) {
      bucket.destroyed = true;
    }
    const turnIdx = Number(rec.turn_index || 0);
    const existingTurn = turnIdx > 0 ? bucket.turns[turnIdx] || null : null;
    if (existingTurn) {
      existingTurn.completed = true;
      existingTurn.hasCompletionEvent = true;
    }
    if (!fromHistory && Array.isArray(lc.snapshot?.sessions)) {
      lc.snapshot.sessions = lc.snapshot.sessions.filter(s => s.session_key !== skey);
    }
    if (!fromHistory && skey === lc.sessionKey) {
      lc.turnStreaming = false;
      lc._localTurnEndedAt = Date.now();
      lc._localTurnEndedItemId = rec.item_id || lc.activeItemId || null;
      resetAcpTurnTimingState();
      closeOpenTurnsInSessionBucket(lc, skey, { failed: false });
      markAcpRuntimeIdleInMemory(lc, {
        sessionKey: skey,
        workspaceStatus: 'IDLE',
        itemStatus: 'COMPLETED',
      });
    }
    if (!fromHistory) {
      renderConsoleSubSessionsBar();
      if (skey !== 'main' && lc.wsId) {
        scheduleSubSessionDetailRefresh(lc.wsId);
      }
    }
    return;
  }

  const turnIdx = Number(rec.turn_index || 1);
  if (!bucket.turns[turnIdx]) {
    bucket.turns[turnIdx] = {
      turnIndex: turnIdx,
      userText: '',
      thoughtText: '',
      assistantText: '',
      planEntries: [],
      execIds: [],
      timestamp: rec.timestamp || '',
      startedAt: rec.timestamp || '',
      lastEventAt: rec.timestamp || '',
      lastEventKind: '',
      completed: false,
      hasCompletionEvent: false,
      stopReason: '',
      modelId: '',
      modelName: '',
      thoughtLevel: '',
      thoughtLevelName: '',
    };
    bucket.turnOrder.push(turnIdx);
    bucket.turnOrder.sort((a, b) => a - b);
  }
  const turn = bucket.turns[turnIdx];
  if (rec.timestamp) {
    if (!turn.startedAt) turn.startedAt = rec.timestamp;
    turn.lastEventAt = rec.timestamp;
  }
  turn.lastEventKind = kind;
  if (skey === lc.sessionKey) {
    lc.lastEventAt = rec.timestamp || new Date().toISOString();
    lc.lastEventKind = kind;
    if (!fromHistory) lc._turnSubmittedAt = null;
    if (turn.startedAt && (!lc.activeTurnStartedAt || !turn.completed)) {
      lc.activeTurnStartedAt = turn.startedAt;
    }
  }

  if (kind === 'USER_PROMPT') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
    }
    turn.completed = false;
    turn.hasCompletionEvent = false;
    if (!fromHistory && skey === lc.sessionKey) {
      lc._localTurnEndedAt = null;
      lc._localTurnEndedItemId = null;
    }
    if (rec.timestamp) turn.startedAt = rec.timestamp;
    const parsedPrompt = splitAcpUserPrompt(extractAcpText(payload), payload?.injected_context);
    turn.userText = parsedPrompt.userText || turn.userText;
    if (Array.isArray(payload?.attachments) && payload.attachments.length > 0) {
      turn.attachments = payload.attachments;
    }
    if (parsedPrompt.systemContext) {
      turn.systemContext = parsedPrompt.systemContext;
    }
    turn.timestamp = rec.timestamp || turn.timestamp;
    const hasModelMeta = Boolean(String(payload.current_model || '').trim());
    applyAcpModelEffortPayload(
      fromHistory ? null : bucket,
      turn,
      payload,
      hasModelMeta,
      fromHistory ? null : skey
    );
    if (!fromHistory && rec.item_id) {
      if (skey === lc.sessionKey || !lc.activeItemId) {
        lc.activeItemId = rec.item_id;
      }
      const patchedQueued = patchConsoleItemStatusInMemory(lc, rec.item_id, 'RUNNING');
      if (patchedQueued) {
        renderConsoleQueuedItemsBar();
        renderConsoleSubSessionsBar();
      }
      if (lc.wsId && skey === 'main') {
        scheduleConsoleDetailRefresh(lc.wsId, 300);
      }
    }
    if (!fromHistory && skey === lc.sessionKey && rec.seq > 0) {
      lc.turnStreaming = true;
      lc.activeTurnStartedAt = turn.startedAt || new Date().toISOString();
    }
    if (!fromHistory && skey !== 'main') {
      renderConsoleSubSessionsBar();
      if (lc.wsId) scheduleSubSessionDetailRefresh(lc.wsId);
    }
  } else if (kind === 'AGENT_THOUGHT_CHUNK') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
    }
    if (!fromHistory) {
      turn.completed = false;
      if (skey === lc.sessionKey) {
        lc.turnStreaming = true;
        lc._localTurnEndedAt = null;
        lc._localTurnEndedItemId = null;
      }
    }
    turn.thoughtText += extractAcpText(payload);
  } else if (kind === 'AGENT_MESSAGE_CHUNK') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
    }
    if (!fromHistory) {
      turn.completed = false;
      if (skey === lc.sessionKey) {
        lc.turnStreaming = true;
        lc._localTurnEndedAt = null;
        lc._localTurnEndedItemId = null;
      }
    }
    const chunkTxt = extractAcpText(payload);
    if (
      turn._hadToolSinceLastText &&
      turn.assistantText &&
      !turn.assistantText.endsWith('\n') &&
      chunkTxt &&
      !chunkTxt.startsWith('\n')
    ) {
      turn.assistantText += '\n\n';
    }
    if (chunkTxt) turn._hadToolSinceLastText = false;
    turn.assistantText += chunkTxt;
  } else if (kind === 'PLAN') {
    if (Array.isArray(payload.entries)) {
      turn.planEntries = payload.entries;
    }
    if (!fromHistory && skey === lc.sessionKey) {
      turn.completed = false;
      lc.turnStreaming = true;
      lc._localTurnEndedAt = null;
      lc._localTurnEndedItemId = null;
    }
  } else if (kind === 'TOOL_CALL' || kind === 'TOOL_CALL_UPDATE') {
    if (!fromHistory && skey === lc.sessionKey) {
      turn.completed = false;
      lc.turnStreaming = true;
      lc._localTurnEndedAt = null;
      lc._localTurnEndedItemId = null;
    }
    const execId = String(payload.toolCallId || payload.id || `exec-${rec.seq || makeKey('t')}`);
    const toolInput = payload.rawInput ?? payload.args;
    const resolvedTargetLoc =
      Array.isArray(payload.locations) && payload.locations[0]?.path
        ? payload.locations[0].path
        : (toolInput?.path || toolInput?.file_path || toolInput?.command || toolInput?.cmd || '');
    let ex = lc.executions.find(x => x.exec_id === execId);
    if (kind === 'TOOL_CALL' || !ex) {
      turn._hadToolSinceLastText = true;
    }
    if (!ex) {
      ex = {
        exec_id: execId,
        session_key: skey,
        kind: String(payload.kind || '').toLowerCase() === 'execute' ? 'command' : 'tool',
        name: payload.title || payload.name || payload.toolName || 'tool_call',
        target: resolvedTargetLoc,
        status: normalizeExecStatus(payload.status),
        timestamp: rec.timestamp || '',
        turn: turnIdx,
        output: formatToolOutputText(payload),
        detail: payload.kind ? `type=${payload.kind}` : '',
      };
      lc.executions.unshift(ex);
    } else {
      if (payload.title) ex.name = payload.title;
      if (payload.status) ex.status = normalizeExecStatus(payload.status);
      if (!ex.target && resolvedTargetLoc) ex.target = resolvedTargetLoc;
      const nextOut = formatToolOutputText(payload);
      if (nextOut) ex.output = nextOut;
    }
    if (!turn.execIds.includes(execId)) {
      turn.execIds.push(execId);
    }
    if (!lc.selectedExecId) lc.selectedExecId = execId;
  } else if (kind === 'PERMISSION_REQUEST') {
    const reqId = String(payload.toolCall?.toolCallId || payload.requestId || `perm-${rec.seq || makeKey('p')}`);
    let ex = lc.executions.find(x => x.exec_id === reqId);
    if (!ex) {
      ex = {
        exec_id: reqId,
        session_key: skey,
        kind: 'tool',
        name: payload.toolCall?.title || payload.tool || 'permission_request',
        target: payload.toolCall?.rawInput?.path || '',
        status: 'awaiting_approval',
        timestamp: rec.timestamp || '',
        turn: turnIdx,
        output: JSON.stringify(payload, null, 2),
        detail: '等待权限审批',
      };
      lc.executions.unshift(ex);
    } else {
      ex.status = 'awaiting_approval';
    }
    if (!turn.execIds.includes(reqId)) turn.execIds.push(reqId);
    if (!fromHistory && skey === lc.sessionKey) {
      turn.completed = false;
      lc.turnStreaming = true;
    }
  } else if (kind === 'TURN_COMPLETED') {
    turn.completed = true;
    turn.hasCompletionEvent = true;
    turn.stopReason = payload.stop_reason || 'end_turn';
    if (payload.error && !turn.assistantText) {
      turn.assistantText = `**执行失败**：\`${payload.error}\``;
    }
    if (!fromHistory && skey === lc.sessionKey) {
      lc.turnStreaming = false;
      lc._localTurnEndedAt = Date.now();
      lc._localTurnEndedItemId = rec.item_id || lc.activeItemId || null;
      resetAcpTurnTimingState();
      // Guard against orphaned optimistic turns when local/backend turn_index diverge.
      closeOpenTurnsInSessionBucket(lc, skey, { failed: Boolean(payload.error) });
      markAcpRuntimeIdleInMemory(lc, {
        sessionKey: skey,
        workspaceStatus: payload.error ? 'BLOCKED' : 'IDLE',
        itemStatus: payload.error ? 'FAILED' : 'SESSION_IDLE',
      });
    }
    if (!fromHistory && skey !== 'main') {
      renderConsoleSubSessionsBar();
      if (lc.wsId) scheduleSubSessionDetailRefresh(lc.wsId);
    }
  }
}

function setInnerHtmlIfChanged(el, html) {
  if (!el) return false;
  if (el._lastRenderedHtml === html) return false;
  el._lastRenderedHtml = html;
  el.innerHTML = html;
  return true;
}

let _consoleRenderRafId = 0;
let _consoleRenderTimerId = 0;
let _lastConsoleRenderAt = 0;
const CONSOLE_RENDER_MIN_INTERVAL_MS = 80;
function scheduleConsoleRender() {
  if (!state.liveConsole?.open) return;
  if (_consoleRenderRafId || _consoleRenderTimerId) return;
  const now =
    typeof performance !== 'undefined' && performance.now ? performance.now() : Date.now();
  const elapsed = now - _lastConsoleRenderAt;
  const scheduleRaf = () => {
    _consoleRenderTimerId = 0;
    if (!state.liveConsole?.open || _consoleRenderRafId) return;
    _consoleRenderRafId = requestAnimationFrame(() => {
      _consoleRenderRafId = 0;
      if (state.liveConsole?.open) {
        renderConsoleOutput();
      }
    });
  };
  if (elapsed >= CONSOLE_RENDER_MIN_INTERVAL_MS) {
    scheduleRaf();
  } else {
    _consoleRenderTimerId = setTimeout(
      scheduleRaf,
      Math.max(0, CONSOLE_RENDER_MIN_INTERVAL_MS - elapsed)
    );
  }
}

function syncWorkspaceConsoleHeaderMeta() {
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId) return;
  const w = getConsoleWorkspace();
  const switcher = document.getElementById('wc-ws-switcher');
  if (switcher && state.allWorkspaces.length) {
    const sig = state.allWorkspaces.map(x => `${x.workspace_id}:${x.status}:${x.name || ''}`).join('|');
    if (switcher.dataset.sig !== sig) {
      switcher.dataset.sig = sig;
      switcher.innerHTML = state.allWorkspaces
        .map(x => `<option value="${esc(x.workspace_id)}">${esc(x.name || x.workspace_id)} · ${esc(x.workspace_id)}</option>`)
        .join('');
    }
    switcher.value = lc.wsId;
  }

  const wsName = w?.name || lc.wsId;
  const st = w?.status || lc.wsStatus || '';
  const sm = WS_STATUS_META[st] || { label: st || '--', badge: 'bg-slate-100 text-slate-700 border-slate-200' };
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = `工作区控制台 · ${wsName}`;
  if (subEl) subEl.textContent = `${lc.wsId} · 交互对话、终端接管与实时执行状态`;

  const stEl = document.getElementById('wc-ws-status');
  if (stEl) {
    stEl.className = `px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
    stEl.textContent = sm.label;
  }

  const epoch = w?.current_epoch ?? lc.epoch ?? 1;
  renderWorkspaceConsoleHostAndSsePill();

  const lifeEl = document.getElementById('wc-lifecycle-actions');
  const pauseSlotEl = document.getElementById('wc-manage-pause-slot');
  if (w) {
    const ver = w.version ?? 0;
    const idAttr = esc(w.workspace_id);
    let lifeHtml = '';
    let pauseMenuHtml = '';
    if (st === 'PAUSED') {
      lifeHtml = `<button type="button" data-action="ws-action" data-act="RESUME" data-ver="${ver}" data-id="${idAttr}" class="px-2.5 py-1.5 rounded-lg bg-emerald-600 text-white hover:bg-emerald-700 font-semibold">▶ 恢复运行</button>`;
    } else if (st === 'BLOCKED' || st === 'IDLE') {
      lifeHtml = `<button type="button" data-action="ws-action" data-act="START" data-ver="${ver}" data-id="${idAttr}" class="px-2.5 py-1.5 rounded-lg bg-emerald-600 text-white hover:bg-emerald-700 font-semibold">${st === 'BLOCKED' ? '▶ 重试启动' : '▶ 启动'}</button>`;
    } else if (st === 'ACTIVE' || st === 'AWAITING_INPUT') {
      pauseMenuHtml = `<button type="button" role="menuitem" data-action="ws-action" data-act="PAUSE" data-ver="${ver}" data-id="${idAttr}" class="w-full text-left px-2.5 py-1.5 rounded-lg hover:bg-slate-50 text-slate-700 font-medium">暂停工作区</button>`;
    }
    if (lifeEl) setInnerHtmlIfChanged(lifeEl, lifeHtml);
    if (pauseSlotEl) setInnerHtmlIfChanged(pauseSlotEl, pauseMenuHtml);
  } else {
    if (lifeEl) setInnerHtmlIfChanged(lifeEl, '');
    if (pauseSlotEl) setInnerHtmlIfChanged(pauseSlotEl, '');
  }

  const migBtn = document.getElementById('wc-act-migrate');
  if (migBtn) migBtn.textContent = st === 'UNBOUND' ? '派发节点' : '跨节点迁移';

  const goalEl = document.getElementById('wc-ws-goal');
  if (goalEl) goalEl.textContent = `目标：${w?.common_goal || '--'}`;
  const metaEl = document.getElementById('wc-ws-meta');
  if (metaEl) {
    const rev = w?.context_revision ?? 0;
    const shaFull = w?.head_commit_sha || '--';
    const sha = shaFull.slice(0, 8);
    metaEl.textContent = `rev ${rev} · ${sha}`;
    metaEl.title = `工作目录: workspaces/${w?.work_dir || lc.wsId} · Epoch ${epoch} · 上下文版本 v${rev} · Commit ${shaFull}`;
  }

  const card = document.getElementById('wc-main-card');
  const fsBtn = document.getElementById('wc-fullscreen-btn');
  const exitFsBtn = document.getElementById('wc-exit-fullscreen-btn');
  const fsTitle = document.getElementById('wc-fs-title');
  const isFs = Boolean(lc.fullscreen);
  if (card) card.classList.toggle('wc-fullscreen', isFs);
  if (fsBtn) fsBtn.textContent = isFs ? '退出全屏' : '全屏';
  if (exitFsBtn) exitFsBtn.classList.toggle('hidden', !isFs);
  if (fsTitle) {
    fsTitle.classList.toggle('hidden', !isFs);
    fsTitle.textContent = isFs ? `${wsName} · ${sm.label}` : '';
  }
  renderWorkspaceConsolePendingBanner();
  renderWorkspaceConsoleGitPill();
  renderWorkspaceConsoleHarvestAuditPill();
  syncFullscreenBodyLock();
}

function deriveAcpExecutionStatus() {
  const lc = state.liveConsole;
  const w = getConsoleWorkspace();
  const wsStatus = w?.status || lc.wsStatus || '';
  const items = lc.detail?.items || [];
  const sessions = lc.snapshot?.sessions || [];
  const acpItems = items.filter(it => it.driver_mode === 'ACP_AGENT');

  const runningSess = sessions.find(s => String(s.status || '').toUpperCase() === 'RUNNING') || null;
  const curSessSummary = sessions.find(s => s.session_key === lc.sessionKey) || null;
  const activeAcpItems = acpItems.filter(it => ['RUNNING', 'AWAITING_INPUT'].includes(it.status));
  const curAcpItem =
    activeAcpItems.find(it => (it.driver_config?.session_key || 'main') === lc.sessionKey) ||
    acpItems.find(it => it.item_id === lc.activeItemId) ||
    acpItems.find(it => it.status === 'SESSION_IDLE' && (it.driver_config?.session_key || 'main') === lc.sessionKey) ||
    null;

  const otherActiveItem =
    activeAcpItems.find(it => (it.driver_config?.session_key || 'main') !== lc.sessionKey) || null;
  const runningElsewhere =
    (runningSess && runningSess.session_key !== lc.sessionKey) ||
    (!activeAcpItems.some(it => (it.driver_config?.session_key || 'main') === lc.sessionKey) &&
      Boolean(otherActiveItem));
  const runningSessionKey = runningSess?.session_key || otherActiveItem?.driver_config?.session_key || lc.sessionKey;

  const bucket = ensureSessionBucket(lc.sessionKey);
  const lastIdx = bucket.turnOrder.at(-1);
  const lastTurn = lastIdx ? bucket.turns[lastIdx] : null;
  const activeTurnOpen = Boolean(lastTurn && !lastTurn.completed);

  const curExecs = (lc.executions || []).filter(
    ex => ex.session_key === lc.sessionKey && (!lastIdx || ex.turn === lastIdx)
  );
  const runningToolsCount = curExecs.filter(ex => ex.status === 'running').length;
  const approvalToolsCount = curExecs.filter(ex => ex.status === 'awaiting_approval').length;
  const completedToolsCount = curExecs.filter(ex => ex.status === 'completed').length;

  const isCurItemActive =
    (curSessSummary && String(curSessSummary.status || '').toUpperCase() === 'RUNNING') ||
    activeAcpItems.some(it => (it.driver_config?.session_key || 'main') === lc.sessionKey);

  const startedMs = parseTimestampMs(
    (activeTurnOpen && lastTurn?.startedAt) ||
      lc.activeTurnStartedAt ||
      curAcpItem?.started_at ||
      curAcpItem?.updated_at
  );
  const lastEvMs = parseTimestampMs(
    (activeTurnOpen && lastTurn?.lastEventAt) ||
      lc.lastEventAt ||
      curSessSummary?.last_activity_at ||
      startedMs
  );
  const nowMs = Date.now();
  const elapsedSec = startedMs ? Math.max(0, Math.floor((nowMs - startedMs) / 1000)) : null;
  const silentSec = lastEvMs ? Math.max(0, Math.floor((nowMs - lastEvMs) / 1000)) : null;
  const isLongSilence = silentSec != null && silentSec >= 45;

  const activeItemId =
    curAcpItem?.item_id ||
    runningSess?.active_item_id ||
    otherActiveItem?.item_id ||
    lc.activeItemId ||
    w?.active_item_id ||
    '';

  if (wsStatus === 'MIGRATING') {
    return {
      code: 'migrating',
      isBusy: true,
      label: '工作区迁移中',
      shortLabel: '迁移中',
      detail: '节点间状态迁移进行中，完成后自动恢复对话',
      tone: 'amber',
      pulsing: true,
      itemId: activeItemId,
      runningSessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount,
      completedToolsCount,
      elapsedSec,
      silentSec,
      isLongSilence: false,
    };
  }

  if (wsStatus === 'AWAITING_INPUT' || lc.pendingInteraction || approvalToolsCount > 0) {
    return {
      code: 'awaiting_approval',
      isBusy: true,
      label: '等待人工输入 / 审批',
      shortLabel: '等待确认',
      detail: lc.pendingInteraction?.prompt_message || '请在上方交互确认栏选择或响应后继续执行',
      tone: 'violet',
      pulsing: true,
      itemId: activeItemId,
      runningSessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount,
      completedToolsCount,
      elapsedSec,
      silentSec,
      isLongSilence: false,
    };
  }

  if (runningElsewhere) {
    return {
      code: 'busy_other_session',
      isBusy: true,
      label: `其他会话 (${runningSessionKey}) 执行中`,
      shortLabel: `${runningSessionKey} 运行中`,
      detail: `工作区当前活跃项 ${activeItemId || '--'} 正运行于会话 ${runningSessionKey}`,
      tone: 'amber',
      pulsing: true,
      itemId: activeItemId,
      runningSessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount,
      completedToolsCount,
      elapsedSec,
      silentSec,
      isLongSilence: false,
    };
  }

  const activeOtherItem = items.find(
    it => it.driver_mode !== 'ACP_AGENT' && ['RUNNING', 'AWAITING_INPUT'].includes(it.status)
  );
  if (activeOtherItem) {
    return {
      code: 'busy_other_item',
      isBusy: true,
      label: `任务项 ${activeOtherItem.item_id} 运行中`,
      shortLabel: '其他任务运行中',
      detail: `${activeOtherItem.name || activeOtherItem.item_id} (${activeOtherItem.driver_mode}) 正在占用工作区`,
      tone: 'amber',
      pulsing: true,
      itemId: activeOtherItem.item_id,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount: 0,
      completedToolsCount,
      elapsedSec: null,
      silentSec: null,
      isLongSilence: false,
    };
  }

  const isRunningHere = Boolean(lc._sendingTurn || lc.turnStreaming || isCurItemActive || activeTurnOpen);
  if (isRunningHere) {
    const lk = String(lastTurn?.lastEventKind || lc.lastEventKind || '');
    if (runningToolsCount > 0) {
      return {
        code: 'running_tools',
        isBusy: true,
        label: `正在调用工具/命令 (${runningToolsCount} 项进行中)`,
        shortLabel: `工具执行中 (${runningToolsCount})`,
        detail: `${runningToolsCount} 项工具运行中 · 已完成 ${completedToolsCount} 项`,
        tone: 'emerald',
        pulsing: true,
        itemId: activeItemId,
        runningSessionKey: lc.sessionKey,
        turnIndex: lastIdx || 1,
        runningToolsCount,
        completedToolsCount,
        elapsedSec,
        silentSec,
        isLongSilence,
      };
    }
    if (lk === 'AGENT_THOUGHT_CHUNK' && !isLongSilence) {
      return {
        code: 'thinking',
        isBusy: true,
        label: '智能体思考中',
        shortLabel: '思考中',
        detail: completedToolsCount ? `已完成 ${completedToolsCount} 项工具，正在深度推理...` : '正在分析上下文与制定执行计划...',
        tone: 'emerald',
        pulsing: true,
        itemId: activeItemId,
        runningSessionKey: lc.sessionKey,
        turnIndex: lastIdx || 1,
        runningToolsCount,
        completedToolsCount,
        elapsedSec,
        silentSec,
        isLongSilence: false,
      };
    }
    if (lk === 'AGENT_MESSAGE_CHUNK' && !isLongSilence) {
      return {
        code: 'streaming_reply',
        isBusy: true,
        label: '正在输出回复',
        shortLabel: '输出中',
        detail: completedToolsCount ? `已完成 ${completedToolsCount} 项工具，正在生成结论...` : '流式生成文本回复...',
        tone: 'emerald',
        pulsing: true,
        itemId: activeItemId,
        runningSessionKey: lc.sessionKey,
        turnIndex: lastIdx || 1,
        runningToolsCount,
        completedToolsCount,
        elapsedSec,
        silentSec,
        isLongSilence: false,
      };
    }
    const detail = lc._sendingTurn
      ? '正在提交指令至控制面...'
      : completedToolsCount > 0
        ? `已完成 ${completedToolsCount} 项工具，正在等待智能体汇总结果或后台子任务返回`
        : '已接收指令，正在等待智能体首包响应...';
    return {
      code: 'waiting_agent',
      isBusy: true,
      label: isLongSilence ? '等待智能体 / 子任务返回' : 'ACP 回合执行中',
      shortLabel: isLongSilence ? '等待后台返回' : '执行中',
      detail,
      tone: isLongSilence ? 'amber' : 'emerald',
      pulsing: true,
      itemId: activeItemId,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 1,
      runningToolsCount,
      completedToolsCount,
      elapsedSec,
      silentSec,
      isLongSilence,
    };
  }

  if (wsStatus === 'BLOCKED') {
    const failedItemErr =
      String(curAcpItem?.last_error || '').trim() ||
      resolveWorkspaceFailedItemError(items, w?.active_item_id || lc.activeItemId);
    return {
      code: 'blocked',
      isBusy: false,
      label: '执行受阻',
      shortLabel: '已阻塞',
      detail: String(w?.last_error || '').trim() || failedItemErr || '任务或工作区处于阻塞状态，请检查错误详情后重试',
      tone: 'rose',
      pulsing: false,
      itemId: activeItemId,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount: 0,
      completedToolsCount,
      elapsedSec: null,
      silentSec: null,
      isLongSilence: false,
    };
  }
  if (wsStatus === 'PAUSED') {
    return {
      code: 'paused',
      isBusy: false,
      label: '工作区已暂停',
      shortLabel: '已暂停',
      detail: '发送新指令可自动唤醒恢复工作区会话',
      tone: 'amber',
      pulsing: false,
      itemId: activeItemId,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount: 0,
      completedToolsCount,
      elapsedSec: null,
      silentSec: null,
      isLongSilence: false,
    };
  }
  if (wsStatus === 'COMPLETED') {
    return {
      code: 'completed',
      isBusy: false,
      label: '会话已结束',
      shortLabel: '已完成',
      detail: '历史回合已归档，如需继续可直接发送新指令唤醒',
      tone: 'slate',
      pulsing: false,
      itemId: activeItemId,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount: 0,
      completedToolsCount,
      elapsedSec: null,
      silentSec: null,
      isLongSilence: false,
    };
  }
  if (curAcpItem?.status === 'SESSION_IDLE' || (curSessSummary && String(curSessSummary.status || '').toUpperCase() === 'IDLE')) {
    return {
      code: 'session_idle',
      isBusy: false,
      label: '会话就绪 (等待新指令)',
      shortLabel: '就绪',
      detail: `会话 ${lc.sessionKey} 保持就绪，可随时继续对话`,
      tone: 'slate',
      pulsing: false,
      itemId: activeItemId,
      runningSessionKey: lc.sessionKey,
      turnIndex: lastIdx || 0,
      runningToolsCount: 0,
      completedToolsCount,
      elapsedSec: null,
      silentSec: null,
      isLongSilence: false,
    };
  }
  return {
    code: 'idle',
    isBusy: false,
    label: '待命中',
    shortLabel: '待命',
    detail: '输入指令按 Enter 开启或继续 ACP 会话',
    tone: 'slate',
    pulsing: false,
    itemId: activeItemId,
    runningSessionKey: lc.sessionKey,
    turnIndex: lastIdx || 0,
    runningToolsCount: 0,
    completedToolsCount,
    elapsedSec: null,
    silentSec: null,
    isLongSilence: false,
  };
}

function closeOpenTurnsInSessionBucket(lc, sessionKey, opts = {}) {
  if (!lc) return false;
  const skey = sessionKey || lc.sessionKey || 'main';
  const bucket = ensureSessionBucket(skey);
  let changed = false;
  const targetExecStatus = opts.failed ? 'failed' : 'completed';
  bucket.turnOrder.forEach(idx => {
    const t = bucket.turns[idx];
    if (t && !t.completed) {
      t.completed = true;
      t.hasCompletionEvent = true;
      changed = true;
    }
  });
  (lc.executions || []).forEach(ex => {
    if (ex.session_key === skey && ex.status === 'running') {
      ex.status = targetExecStatus;
      changed = true;
    }
  });
  return changed;
}

function scheduleIdleDetailResync(wsId, delayMs = 1500) {
  const lc = state.liveConsole;
  if (!lc || lc.wsId !== wsId || !lc.open) return;
  if (lc._idleResyncTimer) {
    clearTimeout(lc._idleResyncTimer);
  }
  lc._idleResyncTimer = setTimeout(() => {
    if (state.liveConsole._idleResyncTimer) {
      state.liveConsole._idleResyncTimer = null;
    }
    if (state.liveConsole.open && state.liveConsole.wsId === wsId) {
      refreshConsoleRuntimeSnapshotAsync(wsId, { reloadHistory: false, reconnectSse: false });
    }
  }, delayMs);
}

function workspaceStatusToIdleItemStatus(wsStatus) {
  if (wsStatus === 'BLOCKED') return 'FAILED';
  if (wsStatus === 'PAUSED' || wsStatus === 'COMPLETED') return wsStatus;
  return 'SESSION_IDLE';
}

function computeConsoleWorkspaceSyncSig(ws) {
  if (!ws) return '';
  return [
    ws.status || '',
    ws.current_epoch ?? '',
    ws.active_task_id || '',
    ws.active_item_id || '',
    ws.context_revision ?? '',
    ws.head_commit_sha || '',
    ws.version ?? '',
    ws.updated_at || '',
  ].join('|');
}

function patchConsoleItemStatusInMemory(lc, itemId, nextStatus) {
  if (!lc || !itemId || !nextStatus || !Array.isArray(lc.detail?.items)) return false;
  const upper = String(nextStatus).toUpperCase();
  const target = lc.detail.items.find(it => it.item_id === itemId);
  if (!target || target.status === upper) return false;
  target.status = upper;
  return true;
}

function reconcileConsoleDetailItemsWithSnapshot(lc, detail, snap) {
  if (!lc || !snap || !Array.isArray(detail?.items)) return false;
  const summary = snap.items_runtime_summary;
  const snapWsStatus = String(snap.workspace_status || '').toUpperCase();
  const snapSaysIdle =
    ['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(snapWsStatus) &&
    !(
      Array.isArray(snap.sessions) &&
      snap.sessions.some(s => String(s.status || '').toUpperCase() === 'RUNNING')
    );
  let patched = false;
  detail.items.forEach(it => {
    const rtTuple = summary?.[it.item_id];
    const rtStatus = Array.isArray(rtTuple) ? String(rtTuple[0] || '').toUpperCase() : '';
    if (
      ['READY', 'PENDING', 'PAUSED'].includes(it.status) &&
      ['RUNNING', 'AWAITING_INPUT', 'COMPLETED', 'FAILED', 'SKIPPED', 'SESSION_IDLE'].includes(
        rtStatus
      )
    ) {
      it.status = rtStatus;
      patched = true;
    } else if (
      ['READY', 'PENDING', 'PAUSED'].includes(it.status) &&
      snapWsStatus === 'ACTIVE' &&
      !snapSaysIdle &&
      snap.active_item_id === it.item_id
    ) {
      it.status = 'RUNNING';
      patched = true;
    }
  });
  return patched;
}

function applyFetchedConsoleState(wsId, detail, snap) {
  const lc = state.liveConsole;
  if (!lc || lc.wsId !== wsId || !lc.open) return;

  if (detail) {
    lc.detail = detail;
    lc._lastDetailFetchedAt = Date.now();
    if (detail.workspace) {
      lc._lastSyncedWsSig = computeConsoleWorkspaceSyncSig(detail.workspace);
    }
  }
  if (snap) {
    lc.snapshot = snap;
    if (Array.isArray(snap.sessions)) {
      snap.sessions.forEach(s => {
        const sk = String(s?.session_key || '').trim();
        if (!sk) return;
        const bucket = ensureSessionBucket(sk);
        const hasFullModelMeta = Boolean(
          String(s?.current_model || '').trim() ||
            Array.isArray(s?.configOptions) ||
            Array.isArray(s?.config_options)
        );
        applyAcpModelEffortPayload(bucket, null, s, hasFullModelMeta, sk);
      });
    }
  }
  pruneDestroyedEphemeralSubSessions(lc);

  const detailActiveItemId =
    (Array.isArray(detail?.items) &&
      detail.items.find(it => ['RUNNING', 'AWAITING_INPUT'].includes(it.status))?.item_id) ||
    (detail?.workspace?.status === 'ACTIVE' ? detail.workspace.active_item_id : null) ||
    null;
  const snapActiveItemId =
    (Array.isArray(snap?.sessions) &&
      snap.sessions.find(s => String(s.status || '').toUpperCase() === 'RUNNING')?.active_item_id) ||
    (snap?.workspace_status === 'ACTIVE' ? snap.active_item_id : null) ||
    null;
  if (
    lc._localTurnEndedItemId &&
    ((detailActiveItemId && detailActiveItemId !== lc._localTurnEndedItemId) ||
      (snapActiveItemId && snapActiveItemId !== lc._localTurnEndedItemId))
  ) {
    lc._localTurnEndedAt = null;
    lc._localTurnEndedItemId = null;
  }

  const snapWsStatus = snap?.workspace_status || '';
  const snapHasRunningSession = Boolean(
    Array.isArray(snap?.sessions) &&
    snap.sessions.some(s => String(s.status || '').toUpperCase() === 'RUNNING')
  );
  const snapSaysIdle = Boolean(
    snap &&
    ['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(snapWsStatus) &&
    !snapHasRunningSession
  );
  const inLocalEndGuard = Boolean(
    lc._localTurnEndedAt &&
    Date.now() - lc._localTurnEndedAt < 15000 &&
    !lc._sendingTurn &&
    !lc._turnSubmittedAt
  );
  const inSubmitGrace = Boolean(
    lc._sendingTurn || (lc._turnSubmittedAt && Date.now() - lc._turnSubmittedAt < 6000)
  );

  const detailWsStatus = detail?.workspace?.status || '';
  const detailHasRunningAcp = Boolean(
    Array.isArray(detail?.items) &&
    detail.items.some(
      it => it.driver_mode === 'ACP_AGENT' && ['RUNNING', 'AWAITING_INPUT'].includes(it.status)
    )
  );
  const detailStaleRunning =
    (detailWsStatus === 'ACTIVE' || detailHasRunningAcp) &&
    (snapSaysIdle || (inLocalEndGuard && !snapHasRunningSession));

  if (detail?.workspace) {
    if (!detailStaleRunning && !(inSubmitGrace && detail.workspace.status === 'IDLE' && lc.wsStatus === 'ACTIVE')) {
      lc.wsStatus = detail.workspace.status;
    }
    lc.epoch = detail.workspace.current_epoch;
    lc.activeItemId = detail.workspace.active_item_id || lc.activeItemId;
  }
  if (snap) {
    const ignoreStaleSnapIdle = inSubmitGrace && snap.workspace_status === 'IDLE' && lc.wsStatus === 'ACTIVE';
    if (!ignoreStaleSnapIdle && !(inLocalEndGuard && !snapSaysIdle && snapWsStatus === 'ACTIVE' && !snapHasRunningSession)) {
      lc.wsStatus = snap.workspace_status || lc.wsStatus;
    }
    lc.epoch = snap.epoch || lc.epoch;
    lc.activeItemId = snap.active_item_id || lc.activeItemId;
    lc.pendingInteraction = snap.pending_interaction || null;
  }

  if (detailStaleRunning) {
    const resolvedWsStatus =
      (snapSaysIdle ? snapWsStatus : '') ||
      (['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(lc.wsStatus) ? lc.wsStatus : 'IDLE');
    const resolvedItemStatus = workspaceStatusToIdleItemStatus(resolvedWsStatus);
    lc.wsStatus = resolvedWsStatus;
    markAcpRuntimeIdleInMemory(lc, {
      workspaceStatus: resolvedWsStatus,
      itemStatus: resolvedItemStatus,
    });
    scheduleIdleDetailResync(wsId, 1500);
  } else {
    if (reconcileConsoleDetailItemsWithSnapshot(lc, lc.detail, snap)) {
      scheduleConsoleDetailRefresh(wsId, 500);
    }
    if (
      ['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(lc.wsStatus) &&
      !detailHasRunningAcp &&
      !snapHasRunningSession
    ) {
      lc._localTurnEndedAt = null;
      lc._localTurnEndedItemId = null;
      if (lc._idleResyncTimer) {
        clearTimeout(lc._idleResyncTimer);
        lc._idleResyncTimer = null;
      }
    }
  }
}

function markAcpRuntimeIdleInMemory(lc, opts = {}) {
  if (!lc) return;
  const terminalWs = ['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(opts.workspaceStatus);
  const nextItemStatus =
    opts.itemStatus || workspaceStatusToIdleItemStatus(opts.workspaceStatus);
  const targetSessionKey = opts.sessionKey || null;
  const targetItemId = opts.itemId || null;

  const w = getConsoleWorkspace();
  if (w && opts.workspaceStatus) {
    w.status = opts.workspaceStatus;
  }
  if (Array.isArray(lc.detail?.items)) {
    lc.detail.items.forEach(it => {
      const itSession = it.driver_config?.session_key || 'main';
      const matchBySession = targetSessionKey && it.driver_mode === 'ACP_AGENT' && itSession === targetSessionKey;
      const matchByItem = targetItemId && it.item_id === targetItemId;
      const matchAllActive = !targetSessionKey && (terminalWs || !targetItemId);
      if ((matchBySession || matchByItem || matchAllActive) && ['RUNNING', 'AWAITING_INPUT'].includes(it.status)) {
        it.status = nextItemStatus;
      }
    });
  }
  if (Array.isArray(lc.snapshot?.sessions)) {
    lc.snapshot.sessions.forEach(s => {
      const matchBySession = targetSessionKey && s.session_key === targetSessionKey;
      const matchByItem = targetItemId && s.active_item_id === targetItemId;
      const matchFallback =
        !targetSessionKey &&
        (terminalWs || !targetItemId || (targetItemId === lc.activeItemId && s.session_key === lc.sessionKey));
      if ((matchBySession || matchByItem || matchFallback) && String(s.status || '').toUpperCase() === 'RUNNING') {
        s.status = nextItemStatus;
      }
    });
  }
}

function reconcileActiveAcpRuntimeState() {
  const lc = state.liveConsole;
  if (!lc?.open) return;
  const w = getConsoleWorkspace();
  const wsStatus = w?.status || lc.wsStatus || '';
  const items = lc.detail?.items || [];
  const sessions = lc.snapshot?.sessions || [];
  const acpItems = items.filter(it => it.driver_mode === 'ACP_AGENT');

  const bucket = ensureSessionBucket(lc.sessionKey);
  const lastIdx = bucket.turnOrder.at(-1);
  // Any historical turn strictly older than the latest turn is always completed.
  bucket.turnOrder.forEach(idx => {
    if (idx !== lastIdx && bucket.turns[idx]) {
      bucket.turns[idx].completed = true;
    }
  });

  const curSessSummary = sessions.find(s => s.session_key === lc.sessionKey) || null;
  const curActiveItem =
    acpItems.find(
      it => (it.driver_config?.session_key || 'main') === lc.sessionKey && ['RUNNING', 'AWAITING_INPUT'].includes(it.status)
    ) || null;
  const isSessRunning =
    Boolean(curActiveItem) || String(curSessSummary?.status || '').toUpperCase() === 'RUNNING';

  const lastTurn = lastIdx ? bucket.turns[lastIdx] : null;
  if (isSessRunning) {
    lc._turnSubmittedAt = null;
    if (curActiveItem?.item_id) lc.activeItemId = curActiveItem.item_id;
    if (curSessSummary?.active_item_id) lc.activeItemId = curSessSummary.active_item_id;
    if (lastTurn && !lastTurn.hasCompletionEvent) {
      lastTurn.completed = false;
      lc.turnStreaming = true;
      lc.activeTurnStartedAt =
        lastTurn.startedAt || curActiveItem?.started_at || curActiveItem?.updated_at || curSessSummary?.last_activity_at || lc.activeTurnStartedAt || null;
      lc.lastEventAt =
        lastTurn.lastEventAt || curSessSummary?.last_activity_at || lc.lastEventAt || lc.activeTurnStartedAt;
    } else if (!lastTurn) {
      lc.turnStreaming = true;
      lc.activeTurnStartedAt =
        curActiveItem?.started_at || curSessSummary?.last_activity_at || lc.activeTurnStartedAt || null;
    }
  } else if (!lc._sendingTurn) {
    const inSubmitGrace = Boolean(
      lc._turnSubmittedAt &&
        Date.now() - lc._turnSubmittedAt < 8000 &&
        (wsStatus === 'ACTIVE' || wsStatus === 'IDLE')
    );
    const hasAuthoritativeState =
      Boolean(lc.detail) ||
      Boolean(lc.snapshot) ||
      ['IDLE', 'PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(wsStatus);
    if (hasAuthoritativeState && !inSubmitGrace) {
      const anyActive = acpItems.some(it => ['RUNNING', 'AWAITING_INPUT'].includes(it.status)) ||
        sessions.some(s => String(s.status || '').toUpperCase() === 'RUNNING');
      if (!anyActive || curSessSummary) {
        lc.turnStreaming = false;
        resetAcpTurnTimingState();
        if (lastTurn && !lastTurn.completed) {
          lastTurn.completed = true;
          lc.executions.forEach(ex => {
            if (ex.session_key === lc.sessionKey && ex.turn === lastIdx && ex.status === 'running') {
              ex.status = wsStatus === 'BLOCKED' ? 'failed' : 'completed';
            }
          });
        }
      }
    }
  }
}

const AGY_FALLBACK_MODEL_OPTIONS = [
  { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
  { value: 'gemini-pro-orchestrator', name: 'Orchestrator (Carbon)' },
  { value: 'gemini-pro-orchestrator-argon', name: 'Orchestrator (Argon)' },
  { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
  { value: 'gemini-4-carbon', name: 'Gemini 4 Carbon' },
  { value: 'gemini-4-hydrogen', name: 'Gemini 4 Hydrogen' },
  { value: 'claude-opus-5-5', name: 'Claude Opus 5.5' },
  { value: 'claude-sonnet-5-5', name: 'Claude Sonnet 5.5' },
];

const AGY_FALLBACK_THOUGHT_LEVELS = [
  { value: 'low', name: 'Low' },
  { value: 'medium', name: 'Medium' },
  { value: 'high', name: 'High' },
];

function isOrchestratorModel(modelId, modelName) {
  const id = String(modelId || '').toLowerCase();
  const name = String(modelName || '').toLowerCase();
  return id.includes('orchestrator') || name.includes('orchestrator');
}

function resolveAcpModelDisplayName(modelId, explicitName = '') {
  const cleanName = String(explicitName || '').trim();
  if (cleanName) return cleanName;
  const cleanId = String(modelId || '').trim();
  if (!cleanId) return '';
  const lc = cleanId.toLowerCase();
  const found = AGY_FALLBACK_MODEL_OPTIONS.find(m => m.value.toLowerCase() === lc);
  return found?.name || cleanId;
}

function normalizeEffortLevelKey(raw) {
  const val = String(raw || '').trim().toLowerCase();
  if (!val) return '';
  if (val === 'extra' || val === 'extra_high' || val === 'x-high') return 'xhigh';
  return val;
}

function getEffortBadgeClasses(levelKey, isAdaptive = false) {
  if (isAdaptive) {
    return 'border-violet-200 bg-violet-50 text-violet-700';
  }
  switch (normalizeEffortLevelKey(levelKey)) {
    case 'none':
    case 'minimal':
    case 'low':
      return 'border-sky-200 bg-sky-50 text-sky-700';
    case 'medium':
      return 'border-indigo-200 bg-indigo-50 text-indigo-700';
    case 'high':
      return 'border-purple-200 bg-purple-50 text-purple-800';
    case 'xhigh':
    case 'max':
      return 'border-fuchsia-200 bg-fuchsia-50 text-fuchsia-800';
    default:
      return 'border-slate-200 bg-slate-50 text-slate-600';
  }
}

function formatEffortDisplayLabel(rawLevel, explicitName = '') {
  const cleanName = String(explicitName || '').trim();
  if (cleanName) return cleanName;
  const key = normalizeEffortLevelKey(rawLevel);
  if (!key) return '默认';
  const map = {
    none: 'None',
    low: 'Low',
    medium: 'Medium',
    high: 'High',
    xhigh: 'XHigh',
    max: 'Max',
  };
  return map[key] || String(rawLevel || '').trim();
}

function resolveEffortDisplayMeta({
  modelId = '',
  modelName = '',
  thoughtLevel = '',
  thoughtLevelName = '',
  availableThoughtLevels = [],
} = {}) {
  const isOrch = isOrchestratorModel(modelId, modelName);
  const hasExplicit = Boolean(String(thoughtLevel || '').trim() || String(thoughtLevelName || '').trim());
  const hasServerChoices = Array.isArray(availableThoughtLevels) && availableThoughtLevels.length > 0;
  if (hasExplicit) {
    const levelKey = normalizeEffortLevelKey(thoughtLevel || thoughtLevelName);
    const label = formatEffortDisplayLabel(thoughtLevel, thoughtLevelName);
    return {
      isOrch,
      isAdaptive: false,
      hasExplicit: true,
      levelKey,
      label,
      tooltip: `当前思考等级 (Effort): ${thoughtLevel || label}`,
      badgeCls: getEffortBadgeClasses(levelKey, false),
    };
  }
  if (isOrch && !hasServerChoices) {
    return {
      isOrch: true,
      isAdaptive: true,
      hasExplicit: false,
      levelKey: 'adaptive',
      label: '自适应',
      tooltip: 'Orchestrator 由规划/执行双阶段自动调度推理强度，无需手动指定',
      badgeCls: getEffortBadgeClasses('adaptive', true),
    };
  }
  return {
    isOrch,
    isAdaptive: false,
    hasExplicit: false,
    levelKey: '',
    label: '默认',
    tooltip: '当前模型使用默认思考等级 (Effort)',
    badgeCls: getEffortBadgeClasses('', false),
  };
}

function stripConsolePreviewMarkdown(raw) {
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

function resolveSessionDisplayTurnCount(sessionKey) {
  const lc = state.liveConsole;
  const sk = String(sessionKey || 'main').trim() || 'main';
  const bucketCount = Number(lc.turnsBySession?.[sk]?.turnOrder?.length || 0) || 0;
  const snapSess = Array.isArray(lc.snapshot?.sessions)
    ? lc.snapshot.sessions.find(s => s.session_key === sk)
    : null;
  const snapCount = Number(snapSess?.turn_count || 0) || 0;
  return Math.max(bucketCount, snapCount);
}

function syncAcpDefaultSelectPair(modelInputId, thoughtSelectId, initialModel = '', initialThought = '') {
  const modelEl = document.getElementById(modelInputId);
  const thoughtSel = document.getElementById(thoughtSelectId);
  if (!modelEl || !thoughtSel) return;

  const datalistEl = document.getElementById('acp-model-presets-list');
  if (datalistEl && !datalistEl.dataset.populated) {
    datalistEl.dataset.populated = '1';
    datalistEl.innerHTML = AGY_FALLBACK_MODEL_OPTIONS.map(
      m => `<option value="${esc(m.value)}">${esc(m.name)}</option>`
    ).join('');
  }

  const cleanModel = String(initialModel || '').trim();
  modelEl.value = cleanModel;

  const cleanThought = String(initialThought || '').trim();
  const hasKnownThought = Boolean(
    cleanThought && AGY_FALLBACK_THOUGHT_LEVELS.some(t => t.value === cleanThought)
  );
  thoughtSel.innerHTML = [
    '<option value="">默认 / 不指定</option>',
    cleanThought && !hasKnownThought
      ? `<option value="${esc(cleanThought)}">${esc(cleanThought)}</option>`
      : '',
    ...AGY_FALLBACK_THOUGHT_LEVELS.map(
      t => `<option value="${esc(t.value)}">${esc(t.name)}</option>`
    ),
  ].join('');

  const syncThoughtDisable = () => {
    const isOrch = isOrchestratorModel(modelEl.value, '');
    const defaultOpt = thoughtSel.querySelector?.('option[value=""]') || thoughtSel.options?.[0] || null;
    if (isOrch) {
      if (defaultOpt) {
        defaultOpt.textContent = '自适应（自动调度）';
      } else if (typeof thoughtSel.innerHTML === 'string') {
        thoughtSel.innerHTML = thoughtSel.innerHTML.replace(
          /<option value="">[^<]*<\/option>/,
          '<option value="">自适应（自动调度）</option>'
        );
      }
      thoughtSel.value = '';
      thoughtSel.disabled = true;
      thoughtSel.title = 'Orchestrator 由规划/执行双阶段自动调度推理强度，无需单独配置';
    } else {
      if (defaultOpt) {
        defaultOpt.textContent = '默认 / 不指定';
      } else if (typeof thoughtSel.innerHTML === 'string') {
        thoughtSel.innerHTML = thoughtSel.innerHTML.replace(
          /<option value="">[^<]*<\/option>/,
          '<option value="">默认 / 不指定</option>'
        );
      }
      thoughtSel.disabled = false;
      thoughtSel.title = '未选择 Orchestrator 时可指定默认思考等级 / Effort';
    }
  };
  thoughtSel.value = isOrchestratorModel(cleanModel, '') ? '' : cleanThought;
  syncThoughtDisable();
  if (!modelEl.dataset.acpPairBound) {
    modelEl.dataset.acpPairBound = '1';
    modelEl.addEventListener('input', syncThoughtDisable);
    modelEl.addEventListener('change', syncThoughtDisable);
  }
}

function collectAcpOptionChoices(arr, out = []) {
  if (!Array.isArray(arr)) return out;
  for (const item of arr) {
    if (!item || typeof item !== 'object') continue;
    const val = String(item.value || item.modelId || item.model_id || item.id || '').trim();
    if (val && !out.some(c => c.value === val)) {
      const name = String(item.name || item.label || val).trim() || val;
      out.push({ value: val, name });
    }
    if (Array.isArray(item.options)) {
      collectAcpOptionChoices(item.options, out);
    }
  }
  return out;
}

function extractAcpModelEffortFromPayload(payload) {
  if (!payload || typeof payload !== 'object') return null;
  let modelId = String(payload.current_model || '').trim() || null;
  let modelName = String(payload.current_model_name || '').trim() || null;
  let thoughtLevel = String(payload.current_thought_level || '').trim() || null;
  let thoughtLevelName = String(payload.current_thought_level_name || '').trim() || null;
  let availableModels = Array.isArray(payload.available_models)
    ? collectAcpOptionChoices(payload.available_models)
    : null;
  let availableThoughtLevels = Array.isArray(payload.available_thought_levels)
    ? collectAcpOptionChoices(payload.available_thought_levels)
    : null;
  const opts = Array.isArray(payload.configOptions)
    ? payload.configOptions
    : Array.isArray(payload.config_options)
      ? payload.config_options
      : null;
  if (opts) {
    const findLabel = (arr, val) => {
      if (!Array.isArray(arr) || !val) return null;
      for (const o of arr) {
        if (o && o.value === val) return String(o.name || o.label || '').trim() || null;
        if (o && Array.isArray(o.options)) {
          const found = findLabel(o.options, val);
          if (found) return found;
        }
      }
      return null;
    };
    const pickOpt = (cat, ids) =>
      opts.find(o => String(o?.category || '').toLowerCase() === cat) ||
      opts.find(o => ids.includes(String(o?.id || '').toLowerCase()));
    const mOpt = pickOpt('model', ['model']);
    if (mOpt) {
      const choices = collectAcpOptionChoices(mOpt.options);
      if (choices.length > 0) availableModels = choices;
      if (!modelId) {
        const mv = String(mOpt.currentValue || mOpt.current_value || '').trim();
        if (mv) {
          modelId = mv;
          modelName = modelName || findLabel(mOpt.options, mv);
        }
      } else if (!modelName) {
        modelName = findLabel(mOpt.options, modelId);
      }
    }
    const tOpt = pickOpt('thought_level', ['thought_level', 'reasoning_effort', 'effort']);
    if (tOpt) {
      const choices = collectAcpOptionChoices(tOpt.options);
      availableThoughtLevels = choices;
      if (!thoughtLevel) {
        const tv = String(tOpt.currentValue || tOpt.current_value || '').trim();
        if (tv) {
          thoughtLevel = tv;
          thoughtLevelName = thoughtLevelName || findLabel(tOpt.options, tv);
        }
      } else if (!thoughtLevelName) {
        thoughtLevelName = findLabel(tOpt.options, thoughtLevel);
      }
    } else if (!availableThoughtLevels) {
      availableThoughtLevels = [];
    }
  }
  return {
    modelId,
    modelName,
    thoughtLevel,
    thoughtLevelName,
    availableModels,
    availableThoughtLevels,
  };
}

function applyAcpModelEffortPayload(bucket, turn, payload, isFullSnapshot, sessionKey = null) {
  const parsed = extractAcpModelEffortFromPayload(payload);
  if (!parsed) return;
  const lc = state.liveConsole;
  const snapSess =
    sessionKey && Array.isArray(lc?.snapshot?.sessions)
      ? lc.snapshot.sessions.find(s => s.session_key === sessionKey)
      : null;

  if (parsed.modelId) {
    if (bucket) {
      bucket.currentModel = parsed.modelId;
      bucket.currentModelName = parsed.modelName || null;
      bucket._modelCleared = false;
      if (bucket.pendingModel === parsed.modelId) bucket.pendingModel = '';
    }
    if (turn) {
      turn.modelId = parsed.modelId;
      turn.modelName = parsed.modelName || '';
    }
    if (snapSess) {
      snapSess.current_model = parsed.modelId;
      snapSess.current_model_name = parsed.modelName || null;
    }
  }
  if (Array.isArray(parsed.availableModels) && parsed.availableModels.length > 0) {
    if (bucket) bucket.availableModels = parsed.availableModels;
    if (snapSess) snapSess.available_models = parsed.availableModels;
  }
  if (parsed.thoughtLevel) {
    if (bucket) {
      bucket.currentThoughtLevel = parsed.thoughtLevel;
      bucket.currentThoughtLevelName = parsed.thoughtLevelName || null;
      bucket._thoughtLevelCleared = false;
      if (bucket.pendingThoughtLevel === parsed.thoughtLevel) bucket.pendingThoughtLevel = '';
    }
    if (turn) {
      turn.thoughtLevel = parsed.thoughtLevel;
      turn.thoughtLevelName = parsed.thoughtLevelName || '';
    }
    if (snapSess) {
      snapSess.current_thought_level = parsed.thoughtLevel;
      snapSess.current_thought_level_name = parsed.thoughtLevelName || null;
    }
  } else if (isFullSnapshot) {
    clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: false });
    if (turn) {
      turn.thoughtLevel = '';
      turn.thoughtLevelName = '';
    }
  }
  if (Array.isArray(parsed.availableThoughtLevels)) {
    if (parsed.availableThoughtLevels.length > 0 || isFullSnapshot) {
      if (bucket) {
        bucket.availableThoughtLevels = parsed.availableThoughtLevels;
        bucket._thoughtLevelsCleared = parsed.availableThoughtLevels.length === 0;
      }
      if (snapSess) snapSess.available_thought_levels = parsed.availableThoughtLevels;
    }
  } else if (
    isFullSnapshot ||
    (parsed.modelId && isOrchestratorModel(parsed.modelId, parsed.modelName || ''))
  ) {
    const switchingToOrch = Boolean(
      parsed.modelId && isOrchestratorModel(parsed.modelId, parsed.modelName || '')
    );
    clearAcpSessionThoughtState(bucket, snapSess, {
      clearCurrent: switchingToOrch,
      clearAvailable: true,
    });
  }
}

function clearAcpSessionThoughtState(
  bucket,
  snapSess,
  { clearCurrent = true, clearAvailable = true } = {}
) {
  if (bucket) {
    if (clearCurrent) {
      bucket.pendingThoughtLevel = '';
      bucket.currentThoughtLevel = null;
      bucket.currentThoughtLevelName = null;
      bucket._thoughtLevelCleared = true;
    }
    if (clearAvailable) {
      bucket.availableThoughtLevels = [];
      bucket._thoughtLevelsCleared = true;
    }
  }
  if (snapSess) {
    if (clearCurrent) {
      snapSess.current_thought_level = null;
      snapSess.current_thought_level_name = null;
    }
    if (clearAvailable) {
      snapSess.available_thought_levels = [];
    }
  }
}

function resolveActiveSessionModelEffort(sessionKey = null) {
  const lc = state.liveConsole;
  const sk = String(sessionKey || lc.sessionKey || 'main').trim() || 'main';
  const bucket = lc.turnsBySession?.[sk];
  const snapSess = Array.isArray(lc.snapshot?.sessions)
    ? lc.snapshot.sessions.find(s => s.session_key === sk)
    : null;

  const availableModels =
    Array.isArray(bucket?.availableModels) && bucket.availableModels.length > 0
      ? bucket.availableModels
      : Array.isArray(snapSess?.available_models) && snapSess.available_models.length > 0
        ? snapSess.available_models
        : [];
  const modelCleared = Boolean(bucket?._modelCleared);
  const thoughtCleared = Boolean(bucket?._thoughtLevelCleared);
  const thoughtLevelsCleared = Boolean(bucket?._thoughtLevelsCleared);
  const isPendingSwitchToOrch = Boolean(
    bucket?.pendingModel &&
      bucket.pendingModel !== (bucket?.currentModel || snapSess?.current_model || '') &&
      isOrchestratorModel(bucket.pendingModel, '')
  );
  const availableThoughtLevels =
    isPendingSwitchToOrch || thoughtLevelsCleared
      ? []
      : Array.isArray(bucket?.availableThoughtLevels) && bucket.availableThoughtLevels.length > 0
        ? bucket.availableThoughtLevels
        : Array.isArray(snapSess?.available_thought_levels) && snapSess.available_thought_levels.length > 0
          ? snapSess.available_thought_levels
          : [];

  let modelId = modelCleared
    ? bucket?.pendingModel || ''
    : bucket?.pendingModel || bucket?.currentModel || snapSess?.current_model || '';
  let modelName =
    modelCleared || bucket?.pendingModel
      ? ''
      : (bucket?.currentModel ? bucket.currentModelName : snapSess?.current_model_name) || '';
  let thoughtLevel = thoughtCleared
    ? ''
    : bucket?.pendingThoughtLevel || bucket?.currentThoughtLevel || snapSess?.current_thought_level || '';
  let thoughtLevelName = thoughtCleared
    ? ''
    : bucket?.pendingThoughtLevel
      ? ''
      : (bucket?.currentThoughtLevel
          ? bucket.currentThoughtLevelName
          : snapSess?.current_thought_level_name) || '';

  if ((!modelId && !modelCleared || (!thoughtLevel && !thoughtCleared)) && bucket?.turnOrder?.length) {
    for (let i = bucket.turnOrder.length - 1; i >= 0; i--) {
      const t = bucket.turns[bucket.turnOrder[i]];
      if (!modelId && !modelCleared && t?.modelId) {
        modelId = t.modelId;
        modelName = t.modelName || '';
        if (!thoughtLevel && !thoughtCleared && t?.thoughtLevel) {
          thoughtLevel = t.thoughtLevel;
          thoughtLevelName = t.thoughtLevelName || '';
        }
        // Do not borrow an older turn's thoughtLevel across model switches (e.g. Orchestrator).
        break;
      }
      if (!thoughtLevel && !thoughtCleared && t?.thoughtLevel) {
        thoughtLevel = t.thoughtLevel;
        thoughtLevelName = t.thoughtLevelName || '';
      }
      if ((modelId || modelCleared) && (thoughtLevel || thoughtCleared)) break;
    }
  }

  if (!modelId && !modelCleared && Array.isArray(lc.detail?.items)) {
    const matchedItem = [...lc.detail.items]
      .reverse()
      .find(
        it =>
          it.driver_mode === 'ACP_AGENT' &&
          (it.driver_config?.session_key || 'main') === sk &&
          it.driver_config?.model
      );
    if (matchedItem?.driver_config?.model) {
      modelId = String(matchedItem.driver_config.model).trim();
    }
    if (!thoughtLevel && !thoughtCleared && matchedItem?.driver_config?.thought_level) {
      thoughtLevel = String(matchedItem.driver_config.thought_level).trim();
    }
  }

  const wsObj =
    lc.detail?.workspace ||
    state.workspaces?.find(w => w.workspace_id === lc.wsId) ||
    state.allWorkspaces?.find(w => w.workspace_id === lc.wsId) ||
    null;
  if (!modelId && !modelCleared && wsObj?.default_acp_model) {
    modelId = String(wsObj.default_acp_model).trim();
    if (!thoughtLevel && !thoughtCleared && !isOrchestratorModel(modelId, '') && wsObj.default_acp_thought_level) {
      thoughtLevel = String(wsObj.default_acp_thought_level).trim();
    }
  } else if (!thoughtLevel && !thoughtCleared && modelId && !isOrchestratorModel(modelId, '') && wsObj?.default_acp_thought_level) {
    thoughtLevel = String(wsObj.default_acp_thought_level).trim();
  }

  const cleanModelId = String(modelId || '').trim();
  const cleanThoughtLevel = String(thoughtLevel || '').trim();
  if (cleanModelId && !modelName) {
    const foundModel =
      availableModels.find(m => m.value === cleanModelId) ||
      AGY_FALLBACK_MODEL_OPTIONS.find(m => m.value === cleanModelId);
    if (foundModel?.name) modelName = foundModel.name;
  }
  if (cleanThoughtLevel && !thoughtLevelName) {
    const foundTl = availableThoughtLevels.find(t => t.value === cleanThoughtLevel);
    if (foundTl?.name) thoughtLevelName = foundTl.name;
  }

  return {
    modelId: cleanModelId,
    modelName: String(modelName || '').trim(),
    thoughtLevel: cleanThoughtLevel,
    thoughtLevelName: String(thoughtLevelName || '').trim(),
    availableModels,
    availableThoughtLevels,
    isPendingModel: Boolean(bucket?.pendingModel && bucket.pendingModel !== (bucket?.currentModel || snapSess?.current_model || '')),
  };
}

function renderAcpModelEffortPill() {
  const pill = document.getElementById('wc-acp-model-effort-pill');
  if (!pill) return;
  const lc = state.liveConsole;
  if (!lc.open || lc.channel === 'pty') {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }
  const meta = resolveActiveSessionModelEffort(lc.sessionKey);
  const st = deriveAcpExecutionStatus();
  const profile = String(lc.agentProfile || 'agy').trim();
  const modelChoices =
    meta.availableModels.length > 0
      ? meta.availableModels
      : profile === 'agy'
        ? AGY_FALLBACK_MODEL_OPTIONS
        : [];
  const hasAnyInfo =
    Boolean(meta.modelId) || Boolean(meta.thoughtLevel) || modelChoices.length > 0;
  if (!hasAnyInfo) {
    pill.classList.add('hidden');
    setInnerHtmlIfChanged(pill, '');
    return;
  }

  const isOrch = isOrchestratorModel(meta.modelId, meta.modelName);
  const hasLiveSession = Boolean(
    lc.interactive &&
      Array.isArray(lc.snapshot?.sessions) &&
      lc.snapshot.sessions.some(s => s.session_key === lc.sessionKey)
  );
  const switching = Boolean(lc._switchingAcpConfig);
  const disabledAttr = st.isBusy || switching ? 'disabled' : '';
  const modelTitle = st.isBusy
    ? `当前轮次执行中，完成后可切换模型（当前: ${meta.modelId || '服务端默认'}）`
    : `当前 ACP 模型: ${meta.modelId || '服务端默认'}（点击切换）`;
  const parts = [];

  if (modelChoices.length > 0) {
    const hasCur = Boolean(meta.modelId && modelChoices.some(m => m.value === meta.modelId));
    const clearModelLabel = hasLiveSession ? '清除默认覆盖（下个会话生效）' : '跟随默认';
    const optsHtml = [
      `<option value="" ${!meta.modelId ? 'selected' : ''}>${clearModelLabel}</option>`,
      meta.modelId && !hasCur
        ? `<option value="${esc(meta.modelId)}" selected>${esc(meta.modelName || meta.modelId)}</option>`
        : '',
      ...modelChoices.map(
        m =>
          `<option value="${esc(m.value)}" ${meta.modelId === m.value ? 'selected' : ''}>${esc(m.name)}</option>`
      ),
    ].join('');
    parts.push(
      `<label class="inline-flex items-center gap-1 text-[11px]" title="${esc(modelTitle)}">` +
        `<span class="text-slate-600 font-semibold">模型</span>` +
        `<select data-acp-config-select="model" ${disabledAttr} class="px-1.5 py-0.5 rounded border ${isOrch ? 'border-violet-300 bg-white text-violet-900' : 'border-indigo-200 bg-white text-indigo-900'} font-mono text-[11px] font-semibold max-w-[180px] disabled:opacity-60">${optsHtml}</select>` +
        `</label>`
    );
  } else if (meta.modelId) {
    const modelLabel = meta.modelName || meta.modelId;
    parts.push(
      `<span class="badge-mono font-semibold ${isOrch ? 'text-violet-900' : 'text-indigo-900'}" title="${esc(modelTitle)}">模型 ${esc(modelLabel)}</span>`
    );
  }

  if (meta.isPendingModel) {
    parts.push(
      '<span class="px-1 py-0.5 rounded bg-amber-50 border border-amber-200 text-amber-800 text-[10px]" title="尚未建立活跃进程，将在发送下一轮指令时生效">下轮生效</span>'
    );
  }

  const thoughtChoices =
    meta.availableThoughtLevels.length > 0
      ? meta.availableThoughtLevels
      : !isOrch && profile === 'agy' && (meta.modelId || meta.thoughtLevel)
        ? AGY_FALLBACK_THOUGHT_LEVELS
        : [];
  const effortMeta = resolveEffortDisplayMeta({
    modelId: meta.modelId,
    modelName: meta.modelName,
    thoughtLevel: meta.thoughtLevel,
    thoughtLevelName: meta.thoughtLevelName,
    availableThoughtLevels: thoughtChoices,
  });

  if (parts.length > 0) {
    parts.push('<span class="w-px h-3.5 bg-slate-300/80 shrink-0" aria-hidden="true"></span>');
  }

  if (thoughtChoices.length > 0) {
    const hasCurTl = Boolean(
      meta.thoughtLevel && thoughtChoices.some(t => t.value === meta.thoughtLevel)
    );
    const clearTlLabel = hasLiveSession ? '清除默认（下个会话生效）' : '默认';
    const tlOptsHtml = [
      `<option value="" ${!meta.thoughtLevel ? 'selected' : ''}>${clearTlLabel}</option>`,
      meta.thoughtLevel && !hasCurTl
        ? `<option value="${esc(meta.thoughtLevel)}" selected>${esc(meta.thoughtLevelName || meta.thoughtLevel)}</option>`
        : '',
      ...thoughtChoices.map(
        t =>
          `<option value="${esc(t.value)}" ${meta.thoughtLevel === t.value ? 'selected' : ''}>${esc(t.name)}</option>`
      ),
    ].join('');
    const effTitle = st.isBusy
      ? `当前轮次执行中，完成后可调整思考等级（当前: ${meta.thoughtLevel || '默认'}）`
      : effortMeta.tooltip;
    parts.push(
      `<label class="inline-flex items-center gap-1 text-[10px]" title="${esc(effTitle)}">` +
        `<span class="text-slate-600 font-semibold">Effort</span>` +
        `<select data-acp-config-select="thought_level" ${disabledAttr} class="px-1.5 py-0.5 rounded border font-mono text-[10px] font-semibold disabled:opacity-60 ${effortMeta.badgeCls}">${tlOptsHtml}</select>` +
        `</label>`
    );
  } else {
    parts.push(
      `<span class="inline-flex items-center gap-1 text-[10px]" title="${esc(effortMeta.tooltip)}">` +
        `<span class="text-slate-600 font-semibold">Effort</span>` +
        `<span class="px-1.5 py-0.5 rounded border badge-mono text-[10px] font-semibold ${effortMeta.badgeCls}">${esc(effortMeta.label)}</span>` +
        `</span>`
    );
  }

  const pillCls = isOrch
    ? 'inline-flex items-center gap-1.5 px-2 py-0.5 rounded-lg border border-violet-300 bg-violet-50/80 text-violet-900 text-[11px] font-medium'
    : 'inline-flex items-center gap-1.5 px-2 py-0.5 rounded-lg border border-indigo-200/80 bg-indigo-50/70 text-indigo-800 text-[11px] font-medium';
  if (pill.className !== pillCls) pill.className = pillCls;
  const pillHtml = parts.join('');
  setInnerHtmlIfChanged(pill, pillHtml);
  pill.classList.remove('hidden');
}

function syncComposerStopButton(st = deriveAcpExecutionStatus()) {
  const lc = state.liveConsole;
  const stopBtn = document.getElementById('wc-stop-turn-btn');
  if (!stopBtn) return;
  const isStalled = isCurrentSessionStalled(st);
  const sseWarn = isSseDegradedState(lc);
  const barVisible = shouldShowConditionalAcpBar(lc, st, isStalled, sseWarn);
  const canStop = Boolean(
    lc?.open &&
      lc.channel === 'acp' &&
      st?.isBusy &&
      !['busy_other_session', 'busy_other_item', 'migrating'].includes(st.code) &&
      lc.interactive &&
      !barVisible
  );
  stopBtn.classList.toggle('hidden', !canStop);
  if (canStop) {
    stopBtn.disabled = Boolean(lc._urgentInterrupting);
    stopBtn.textContent = lc._urgentInterrupting ? '中断中...' : '停止';
  }
}

function renderAcpStatusIndicators() {
  const lc = state.liveConsole;
  const pill = document.getElementById('wc-acp-status-pill');
  const bar = document.getElementById('wc-acp-status-bar');
  if (!lc?.open || lc.channel === 'pty') {
    if (pill) {
      pill.classList.add('hidden');
      setInnerHtmlIfChanged(pill, '');
    }
    if (bar) {
      bar.classList.add('hidden');
      setInnerHtmlIfChanged(bar, '');
    }
    document.getElementById('wc-stop-turn-btn')?.classList.add('hidden');
    stopAcpStatusTicker();
    return;
  }

  const st = deriveAcpExecutionStatus();
  const isStalled = isCurrentSessionStalled(st);
  const stalledMins = isStalled ? Math.floor((st.silentSec || 180) / 60) : 0;
  lc._lastStatusSig = `${st.code}:${st.isLongSilence}:${isStalled}:${stalledMins}:${st.tone}`;
  const pillToneCls =
    st.tone === 'emerald'
      ? 'border-emerald-200 bg-emerald-50 text-emerald-700 hover:bg-emerald-100'
      : st.tone === 'amber'
        ? 'border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100'
        : st.tone === 'violet'
          ? 'border-violet-200 bg-violet-50 text-violet-700 hover:bg-violet-100'
          : st.tone === 'rose'
            ? 'border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100'
            : 'border-slate-200 bg-white text-slate-600';

  if (pill) {
    if (!st.isBusy) {
      pill.classList.add('hidden');
      setInnerHtmlIfChanged(pill, '');
    } else {
      pill.classList.remove('hidden');
      const pillCls = `inline-flex items-center gap-1.5 px-2.5 py-0.5 rounded-full border text-[11px] font-semibold cursor-pointer ${pillToneCls}`;
      if (pill.className !== pillCls) pill.className = pillCls;
      const dotCls = st.pulsing
        ? 'w-2 h-2 rounded-full bg-current acp-pulse-dot'
        : 'w-1.5 h-1.5 rounded-full bg-current opacity-70';
      const clockHtml =
        st.elapsedSec != null
          ? `<span data-acp-elapsed="compact" class="badge-mono text-[10px] opacity-85">${formatElapsedClock(st.elapsedSec)}</span>`
          : '';
      setInnerHtmlIfChanged(pill, `<span class="${dotCls}"></span><span>${esc(st.shortLabel)}</span>${clockHtml}`);
      const tip = st.code === 'busy_other_session' ? `点击切换到运行中会话 ${st.runningSessionKey}` : `${st.detail}（点击定位到最新内容）`;
      if (pill.title !== tip) pill.title = tip;
    }
  }

  syncComposerStopButton(st);

  const sseWarn = isSseDegradedState(lc);
  const showBar = shouldShowConditionalAcpBar(lc, st, isStalled, sseWarn);

  if (bar) {
    bar.classList.toggle('hidden', !showBar);
    if (!showBar) {
      setInnerHtmlIfChanged(bar, '');
    } else {
      const barToneCls =
        st.code === 'blocked' || lc.sseTone === 'rose'
          ? 'acp-status-bar-error'
          : st.code === 'busy_other_session'
            ? 'acp-status-bar-other-session'
            : st.code === 'awaiting_approval'
              ? 'acp-status-bar-waiting'
              : 'acp-status-bar-silent';
      const barCls = `px-4 py-2 border-t flex flex-wrap items-center justify-between gap-2 text-[11px] shrink-0 ${barToneCls}`;
      if (bar.className !== barCls) bar.className = barCls;

      const reconnectBtn = sseWarn
        ? `<button type="button" data-action="wc-reconnect-sse" class="px-2 py-0.5 rounded-md border border-rose-200 bg-white hover:bg-rose-50 text-rose-700 font-semibold">重连数据流</button>`
        : '';
      const switchSessBtn =
        st.code === 'busy_other_session' && st.runningSessionKey
          ? `<button type="button" data-action="wc-switch-running-session" data-session="${esc(st.runningSessionKey)}" class="px-2 py-0.5 rounded-md border border-sky-300 bg-white hover:bg-sky-100 text-sky-900 font-semibold">切到 ${esc(st.runningSessionKey)}</button>`
          : '';
      const stopBarBtn =
        st.isBusy && st.code !== 'migrating' && lc.interactive
          ? lc._urgentInterrupting
            ? `<button type="button" disabled class="px-2 py-0.5 rounded-md border border-rose-200 bg-rose-50 text-rose-400 font-semibold cursor-not-allowed">中断中...</button>`
            : `<button type="button" data-action="wc-interrupt-turn" class="px-2 py-0.5 rounded-md border border-rose-200 bg-white hover:bg-rose-50 text-rose-700 font-semibold">停止当前轮</button>`
          : '';
      const refreshBtn = `<button type="button" data-action="wc-refresh-status" ${lc._statusRefreshing ? 'disabled' : ''} class="px-2 py-0.5 rounded-md border border-slate-200 bg-white hover:bg-slate-100 text-slate-700 font-medium">${lc._statusRefreshing ? '刷新中...' : '刷新状态'}</button>`;

      const headline =
        sseWarn && !st.isBusy && st.code !== 'blocked' && st.code !== 'paused'
          ? `⚠ ${lc.sseLabel || '实时流已断开'}`
          : isStalled
            ? `已等待超过 ${stalledMins} 分钟无新事件`
            : st.label;
      const summaryDetail = sseWarn && !st.isBusy && st.code !== 'blocked' && st.code !== 'paused'
        ? '当前展示控制面快照，建议重连实时流或手动刷新'
        : st.detail;

      setInnerHtmlIfChanged(
        bar,
        `
        <div class="flex flex-wrap items-center gap-2 min-w-0">
          ${st.pulsing ? '<span class="w-2 h-2 rounded-full bg-current acp-pulse-dot shrink-0"></span>' : ''}
          <span class="font-bold"${isStalled ? ' data-acp-stalled-headline' : ''}>${esc(headline)}</span>
          ${st.code === 'busy_other_session' && st.elapsedSec != null ? `<span data-acp-elapsed class="badge-mono text-[10px] opacity-90">已运行 ${formatElapsedClock(st.elapsedSec)}</span>` : ''}
          ${isStalled && st.silentSec != null ? `<span data-acp-silent class="badge-mono text-[10px] opacity-85">${esc(formatAcpSilentStatusText(st))}</span>` : ''}
          ${sseWarn && st.isBusy ? `<span class="px-1.5 py-0.5 rounded bg-white/85 border border-rose-200 text-rose-700 font-semibold text-[10px]">${esc(lc.sseLabel)}</span>` : ''}
          <span class="truncate opacity-85">${esc(summaryDetail)}</span>
        </div>
        <div class="flex flex-wrap items-center gap-1.5 shrink-0">
          ${switchSessBtn}
          ${reconnectBtn}
          ${refreshBtn}
          ${stopBarBtn}
        </div>
      `
      );
    }
  }

  renderAcpModelEffortPill();
  syncAcpStatusTicker(st.isBusy);
}

async function refreshConsoleRuntimeSnapshotAsync(wsId, opts = {}) {
  const lc = state.liveConsole;
  if (!wsId || lc.wsId !== wsId || !lc.open || lc._statusRefreshing) return;
  lc._statusRefreshing = true;
  renderAcpStatusIndicators();
  try {
    const [detailRes, snapRes] = await Promise.allSettled([
      api.getWorkspaceDetail(wsId),
      api.getWorkspaceRuntime(wsId, 200),
    ]);
    if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;
    const detail = detailRes.status === 'fulfilled' ? detailRes.value : null;
    const snap = snapRes.status === 'fulfilled' ? snapRes.value : null;
    applyFetchedConsoleState(wsId, detail, snap);
    if (opts.reloadHistory) {
      await loadSessionHistoryIntoConsole(wsId, lc.sessionKey);
    }
    if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;
    reconcileActiveAcpRuntimeState();
    syncLiveConsoleInteractiveState();
    if (opts.reconnectSse && lc.interactive && !lc.sse) {
      await connectConsoleSse();
    }
    renderConsoleOutput();
    renderConsoleInteraction();
    if (!deriveAcpExecutionStatus().isBusy) {
      drainQueuedAcpPromptIfReady();
    }
  } finally {
    if (state.liveConsole.wsId === wsId) {
      state.liveConsole._statusRefreshing = false;
      renderAcpStatusIndicators();
    }
  }
}

function renderWorkspaceConsoleControls() {
  const lc = state.liveConsole;
  if (!lc.open) return;
  const w = getConsoleWorkspace();
  const items = lc.detail?.items || [];
  if (!lc.activeItemId && items.length) {
    const fallbackItem =
      items.find(it => ['RUNNING', 'AWAITING_INPUT', 'SESSION_IDLE'].includes(it.status)) ||
      [...items].reverse().find(it => ['FAILED', 'PAUSED'].includes(it.status)) ||
      items.at(-1);
    if (fallbackItem) lc.activeItemId = fallbackItem.item_id;
  }

  const chPill = document.getElementById('wc-channel-pill');
  const acpCtrl = document.getElementById('wc-acp-controls');
  const ptyCtrl = document.getElementById('wc-pty-controls');

  if (chPill) {
    if (lc.channel === 'pty') {
      chPill.className = 'px-2 py-0.5 rounded-md border border-slate-800 bg-slate-900 text-white text-[11px] font-semibold';
      chPill.textContent = 'PTY';
      chPill.title = `当前通道：${DRIVER_MODE_META[lc.driverMode] || '托管终端'}`;
    } else if (lc.channel === 'acp') {
      chPill.className = 'px-2 py-0.5 rounded-md border border-indigo-200 bg-indigo-50 text-indigo-800 text-[11px] font-semibold';
      chPill.textContent = 'ACP';
      chPill.title = '当前交互通道：ACP 对话（可在「更多 ▾」切换 PTY 终端）';
    } else {
      chPill.className = 'px-2 py-0.5 rounded-md border border-slate-200 bg-white text-slate-700 text-[11px] font-semibold';
      chPill.textContent = '待选';
      chPill.title = '通道待选';
    }
  }
  acpCtrl?.classList.toggle('hidden', lc.channel === 'pty');
  ptyCtrl?.classList.toggle('hidden', lc.channel !== 'pty');

  const quickLaunchBtn = document.getElementById('wc-pty-quick-launch-btn');
  if (quickLaunchBtn) {
    quickLaunchBtn.classList.toggle('hidden', !(lc.channel === 'pty' && !lc.interactive));
  }

  const sessSel = document.getElementById('wc-session-select');
  if (sessSel) {
    const liveSessKeys = new Set(
      (Array.isArray(lc.snapshot?.sessions) ? lc.snapshot.sessions : [])
        .map(s => String(s?.session_key || '').trim())
        .filter(Boolean)
    );
    const acpItemsByKey = new Map();
    items
      .filter(it => it.driver_mode === 'ACP_AGENT')
      .forEach(it => {
        const sk = String(it.driver_config?.session_key || 'main').trim() || 'main';
        if (!acpItemsByKey.has(sk)) acpItemsByKey.set(sk, []);
        acpItemsByKey.get(sk).push(it);
      });
    const draftBySessionKey = new Map();
    const draftByItemObj = new Map();
    (Array.isArray(lc.detail?.linked_drafts) ? lc.detail.linked_drafts : []).forEach(d => {
      if (d.dispatched_item_id) draftByItemObj.set(d.dispatched_item_id, d);
      const sk = String(d.dispatched_session_key || '').trim();
      if (sk && !draftBySessionKey.has(sk)) draftBySessionKey.set(sk, d);
    });
    const isClosedSession = k => {
      if (liveSessKeys.has(k)) return false;
      const bucket = lc.turnsBySession[k];
      const list = acpItemsByKey.get(k) || [];
      const linkedDraft =
        list.map(it => draftByItemObj.get(it.item_id)).find(Boolean) ||
        draftBySessionKey.get(k) ||
        null;
      if (isDestroyedEphemeralSubSession(k, linkedDraft, null, list, bucket)) {
        return true;
      }
      const hasNonTerminalItem = list.some(it =>
        !['COMPLETED', 'FAILED', 'SKIPPED'].includes(it.status)
      );
      if (hasNonTerminalItem) return false;
      if (bucket?.closed) return true;
      return list.length > 0;
    };
    const activeKeys = [];
    const closedKeys = [];
    lc.sessionKeys.forEach(k => {
      const list = acpItemsByKey.get(k) || [];
      const linkedDraft =
        list.map(it => draftByItemObj.get(it.item_id)).find(Boolean) ||
        draftBySessionKey.get(k) ||
        null;
      const liveSess = liveSessKeys.has(k) ? { session_key: k } : null;
      if (isDestroyedEphemeralSubSession(k, linkedDraft, liveSess, list, lc.turnsBySession[k])) {
        return;
      }
      if (isClosedSession(k)) closedKeys.push(k);
      else activeKeys.push(k);
    });
    const fmtOpt = (k, closed) => {
      const cnt = resolveSessionDisplayTurnCount(k);
      const suffixParts = [];
      if (cnt) suffixParts.push(`${cnt} 轮`);
      if (closed) suffixParts.push('已结束');
      const suffix = suffixParts.length ? ` (${suffixParts.join(' · ')})` : '';
      return `<option value="${esc(k)}">${esc(k)}${suffix}</option>`;
    };
    if (closedKeys.length > 0) {
      const activeGroup = activeKeys.length
        ? `<optgroup label="活跃会话">${activeKeys.map(k => fmtOpt(k, false)).join('')}</optgroup>`
        : '';
      const closedGroup = `<optgroup label="已结束会话（历史记录）">${closedKeys.map(k => fmtOpt(k, true)).join('')}</optgroup>`;
      setInnerHtmlIfChanged(sessSel, `${activeGroup}${closedGroup}<option value="__new__">+ 新建会话...</option>`);
    } else {
      setInnerHtmlIfChanged(
        sessSel,
        activeKeys.map(k => fmtOpt(k, false)).join('') +
          '<option value="__new__">+ 新建会话...</option>'
      );
    }
    if (sessSel.value !== lc.sessionKey) sessSel.value = lc.sessionKey;
  }

  const profSel = document.getElementById('wc-profile-select');
  if (profSel) {
    const profiles = state.clusterProfiles.length
      ? state.clusterProfiles.map(v => v.profile).filter(Boolean)
      : [{ id: 'agy', available: true }];
    setInnerHtmlIfChanged(
      profSel,
      profiles
        .map(p => `<option value="${esc(p.id)}" ${p.available ? '' : 'disabled'}>${esc(p.id)}${p.version ? ` v${esc(p.version)}` : ''}</option>`)
        .join('')
    );
    if ([...profSel.options].some(o => o.value === lc.agentProfile && !o.disabled)) {
      if (profSel.value !== lc.agentProfile) profSel.value = lc.agentProfile;
    }
  }

  const compatWarn = document.getElementById('wc-profile-compat-warn');
  if (compatWarn) {
    let incompatible = false;
    if (w?.assigned_node_id && lc.channel !== 'pty') {
      const hostNode = state.nodes.find(n => n.node_id === w.assigned_node_id);
      const nodeProfs = hostNode?.host_info?.agent_profiles;
      if (Array.isArray(nodeProfs) && nodeProfs.length > 0) {
        const match = nodeProfs.find(p => p.id === lc.agentProfile);
        incompatible = !match || !match.available;
      }
    }
    compatWarn.classList.toggle('hidden', !incompatible);
    if (incompatible) {
      compatWarn.textContent = `节点 ${w.assigned_node_id} 不支持 ${lc.agentProfile}`;
    }
  }

  const permSel = document.getElementById('wc-perm-select');
  if (permSel) permSel.value = lc.permissionMode || 'AUTO_IN_WORKSPACE';
  renderAcpModelEffortPill();

  const activeIdleItem = items.find(
    it =>
      it.driver_mode === 'ACP_AGENT' &&
      it.status === 'SESSION_IDLE' &&
      (it.driver_config?.session_key || 'main') === lc.sessionKey
  );
  const canCompleteSession = Boolean(lc.channel === 'acp' && activeIdleItem && lc.interactive);
  const isTempSession = lc.sessionKey !== 'main';
  document.getElementById('wc-complete-session-btn')?.classList.toggle(
    'hidden',
    !(canCompleteSession && isTempSession)
  );
  document.getElementById('wc-more-switch-pty')?.classList.toggle('hidden', lc.channel === 'pty');
  document.getElementById('wc-more-switch-acp')?.classList.toggle('hidden', lc.channel === 'acp');
  document.getElementById('wc-more-session-sep')?.classList.toggle('hidden', !canCompleteSession);
  document.getElementById('wc-more-complete-session')?.classList.toggle('hidden', !canCompleteSession);

  // Tools button & count badge
  const runCnt = lc.executions.filter(e => e.status === 'running').length;
  const appCnt = lc.executions.filter(e => e.status === 'awaiting_approval').length;
  document.getElementById('wc-tools-dot')?.classList.toggle('hidden', runCnt === 0);
  const badgeEl = document.getElementById('wc-tools-badge');
  if (badgeEl) {
    if (appCnt > 0) {
      badgeEl.className = 'px-1.5 py-0.5 rounded-full text-[10px] bg-violet-600 text-white font-semibold';
      badgeEl.textContent = `待审批 ${appCnt}`;
    } else if (runCnt > 0) {
      badgeEl.className = 'px-1.5 py-0.5 rounded-full text-[10px] bg-emerald-600 text-white font-semibold';
      badgeEl.textContent = `运行中 ${runCnt}`;
    } else {
      badgeEl.className = 'px-1.5 py-0.5 rounded-full text-[10px] bg-slate-100 text-slate-600';
      badgeEl.textContent = String(lc.executions.length);
    }
  }
  const toggleBtn = document.getElementById('wc-tools-toggle-btn');
  if (toggleBtn) {
    toggleBtn.classList.toggle('ring-2', lc.toolsPaneOpen);
    toggleBtn.classList.toggle('ring-indigo-500', lc.toolsPaneOpen);
  }

  // Composer state (never locked during concurrent tools/commands or streaming in ACP mode)
  const prefixEl = document.getElementById('wc-composer-prefix');
  const inpEl = document.getElementById('wc-composer-input');
  const submitBtn = document.getElementById('wc-composer-submit');
  const stopBtn = document.getElementById('wc-stop-turn-btn');
  if (lc.channel === 'pty') {
    if (prefixEl) {
      prefixEl.textContent = 'PTY >';
      prefixEl.className = 'badge-mono text-slate-600 font-bold shrink-0';
    }
    if (inpEl) {
      inpEl.disabled = !lc.interactive;
      inpEl.placeholder = lc.interactive
        ? '输入文本按 Enter 发送至终端标准输入（Shift+Enter 换行，↑/↓ 复用历史输入）...'
        : '当前无运行中的 PTY 终端，可点击上方「启动终端」或在「更多」中按需开启';
    }
    const attachBtn = document.getElementById('wc-composer-attach-btn');
    if (attachBtn) {
      attachBtn.classList.add('hidden');
    }
    if (submitBtn) {
      submitBtn.disabled = !lc.interactive;
      submitBtn.textContent = '发送';
    }
    stopBtn?.classList.add('hidden');
  } else {
    if (prefixEl) {
      prefixEl.textContent = 'ACP >';
      prefixEl.className = 'badge-mono text-indigo-600 font-bold shrink-0';
    }
    const st = deriveAcpExecutionStatus();
    const isMigrating = lc.wsStatus === 'MIGRATING';
    const attachCap = getConsoleAttachCapability();
    const attachBtn = document.getElementById('wc-composer-attach-btn');
    if (attachBtn) {
      const uploading = Boolean(lc._uploadingAttachments);
      const interactiveAttach = attachCap.ok && !uploading;
      attachBtn.classList.remove('hidden');
      attachBtn.disabled = uploading;
      attachBtn.setAttribute('aria-disabled', String(!interactiveAttach));
      attachBtn.classList.toggle('opacity-45', !interactiveAttach);
      attachBtn.classList.toggle('cursor-not-allowed', !interactiveAttach);
      attachBtn.classList.toggle('hover:bg-indigo-50', interactiveAttach);
      attachBtn.classList.toggle('hover:border-indigo-300', interactiveAttach);
      attachBtn.classList.toggle('hover:text-indigo-700', interactiveAttach);
      attachBtn.title = uploading
        ? '正在上传附件...'
        : attachCap.ok
          ? '附加图片或文件（也可直接粘贴截图或拖拽文件到输入框）'
          : attachCap.reason;
    }
    if (inpEl) {
      inpEl.disabled = isMigrating;
      inpEl.placeholder = isMigrating
        ? '工作区正在迁移中，请稍候...'
        : st.code === 'busy_other_session'
          ? `工作区正在会话 ${st.runningSessionKey} 执行中，Enter 加入提交队列（↑/↓ 复用历史输入）...`
          : st.isBusy
            ? `${st.label}，Enter 加入提交队列，可在队列中选定项立即提交（↑/↓ 复用历史输入）...`
            : `输入指令与 ${lc.agentProfile} 对话（会话 ${lc.sessionKey} · Enter 发送，Shift+Enter 换行，↑/↓ 复用历史输入）...`;
    }
    if (submitBtn) {
      submitBtn.disabled = isMigrating || Boolean(lc._uploadingAttachments);
      submitBtn.textContent = lc._uploadingAttachments
        ? '上传附件中...'
        : st.isBusy
          ? '加入队列'
          : '发送';
    }
    syncComposerStopButton(st);
  }
  renderAcpStatusIndicators();
  renderConsolePromptQueueBar();
  renderConsoleComposerAttachments();
}

function renderToolsPane() {
  const lc = state.liveConsole;
  const pane = document.getElementById('wc-tools-pane');
  if (!pane) return;
  pane.classList.toggle('hidden', !lc.toolsPaneOpen);
  if (!lc.toolsPaneOpen) return;

  const listAll = lc.executions || [];
  const filtered = listAll.filter(ex => {
    if (lc.toolsFilter === 'running') return ex.status === 'running';
    if (lc.toolsFilter === 'approval') return ex.status === 'awaiting_approval';
    return true;
  });

  document.querySelectorAll('.wc-tf-btn').forEach(b => {
    const act = b.dataset.toolsFilter === lc.toolsFilter;
    b.className = act
      ? 'wc-tf-btn px-2 py-1 rounded-md font-semibold bg-slate-900 text-white'
      : 'wc-tf-btn px-2 py-1 rounded-md font-medium text-slate-600 hover:bg-slate-100';
  });

  const runCnt = listAll.filter(e => e.status === 'running').length;
  const cntEl = document.getElementById('wc-tools-pane-count');
  if (cntEl) cntEl.textContent = `(${runCnt} 运行 / 共 ${listAll.length})`;

  if (!filtered.some(e => e.exec_id === lc.selectedExecId)) {
    lc.selectedExecId = filtered[0]?.exec_id || null;
  }

  const listEl = document.getElementById('wc-tools-list');
  if (listEl) {
    const listSig =
      `${lc.toolsFilter}|${lc.selectedExecId || ''}|` +
      filtered
        .map(
          ex =>
            `${ex.exec_id}:${ex.status}:${ex.kind}:${ex.name}:${ex.target || ''}:${ex.detail || ''}:${ex.timestamp || ''}`
        )
        .join('|');
    if (listEl._toolsListSig !== listSig) {
      listEl._toolsListSig = listSig;
      listEl.innerHTML = filtered.length
        ? filtered.map(ex => {
            const sel = ex.exec_id === lc.selectedExecId;
            const badge = ex.status === 'running'
              ? '<span class="px-1.5 py-0.5 rounded bg-emerald-100 text-emerald-700 font-semibold text-[10px]">运行中</span>'
              : ex.status === 'awaiting_approval'
                ? '<span class="px-1.5 py-0.5 rounded bg-violet-100 text-violet-700 font-semibold text-[10px]">待审批</span>'
                : ex.status === 'blocked'
                  ? '<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-700 font-semibold text-[10px]">已拦截</span>'
                  : ex.status === 'failed'
                    ? '<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-800 font-semibold text-[10px]">失败</span>'
                    : ex.status === 'stopped'
                      ? '<span class="px-1.5 py-0.5 rounded bg-slate-200 text-slate-700 font-semibold text-[10px]">已中止</span>'
                      : '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 font-semibold text-[10px]">完成</span>';
            return `
              <div data-select-exec="${esc(ex.exec_id)}" class="p-2.5 cursor-pointer hover:bg-slate-50 flex items-center justify-between gap-2 ${sel ? 'bg-indigo-50/70 border-l-2 border-indigo-600' : ''}">
                <div class="min-w-0">
                  <div class="flex items-center gap-1.5">
                    <span class="badge-mono text-[10px] px-1 py-0.5 rounded bg-slate-100 text-slate-600">${ex.kind === 'command' ? 'CMD' : 'TOOL'}</span>
                    <span class="badge-mono font-semibold text-slate-800 truncate">${esc(ex.name)}</span>
                  </div>
                  <div class="text-[10px] text-slate-500 truncate mt-0.5">${esc(ex.target || ex.detail || ex.timestamp || '')}</div>
                </div>
                <div class="shrink-0">${badge}</div>
              </div>
            `;
          }).join('')
        : '<div class="p-4 text-center text-slate-400">当前无命令或工具记录</div>';
    }
  }

  const detailEl = document.getElementById('wc-tool-detail');
  if (!detailEl) return;
  const selEx = listAll.find(e => e.exec_id === lc.selectedExecId);
  if (!selEx) {
    if (detailEl._toolDetailSig !== 'NONE') {
      detailEl._toolDetailSig = 'NONE';
      detailEl.innerHTML = '<div class="flex-1 flex items-center justify-center text-slate-400 p-4">选择上方命令或工具查看实时输出与详情</div>';
    }
    return;
  }
  const w = getConsoleWorkspace();
  const wsCtx = {
    wsId: lc.wsId,
    workDir: w?.work_dir || lc.wsId,
    activeDataDir: w?.active_data_dir || '',
  };
  let previewTarget = null;
  if (selEx.target && selEx.kind !== 'command') {
    const resolvedTarget = resolveRelativeScopedPath(selEx.target, wsCtx);
    if (resolvedTarget && resolvedTarget.relPath) {
      previewTarget = {
        scope: resolvedTarget.scope,
        path: resolvedTarget.relPath,
        source: resolvedTarget.source,
      };
    }
  }
  const canQuickPreviewTarget = Boolean(
    lc.wsId && previewTarget && isRichPreviewableKind(feDetectKind(previewTarget.path))
  );
  const outputText = selEx.output || (lc.channel === 'pty' && selEx.kind === 'command'
    ? lc.chunks.map(c => c.text).join('')
    : '(暂无输出内容)');
  const detailSig = `${selEx.exec_id}:${selEx.status}:${selEx.turn || 0}:${lc.interactive ? 1 : 0}:${canQuickPreviewTarget ? `${previewTarget.scope}:${previewTarget.path}` : ''}:${outputText.length}:${fnv1a32Hex(outputText)}`;
  if (detailEl._toolDetailSig === detailSig) return;
  detailEl._toolDetailSig = detailSig;
  detailEl.innerHTML = `
    <div class="px-3.5 py-2 border-b border-slate-200 bg-white flex flex-wrap items-center justify-between gap-2 text-[11px] shrink-0">
      <div class="min-w-0">
        <div class="badge-mono font-bold text-slate-900 truncate">${esc(selEx.name)}</div>
        <div class="text-slate-500 truncate">${esc(selEx.target || selEx.detail || '')} · Turn #${selEx.turn || 0}</div>
      </div>
      <div class="flex items-center gap-1.5 shrink-0">
        ${canQuickPreviewTarget ? `<button type="button" data-action="wc-open-ws-file" data-ws-id="${esc(lc.wsId)}" data-scope="${esc(previewTarget.scope)}" data-path="${esc(previewTarget.path)}" data-source="${esc(previewTarget.source)}" class="px-2 py-1 rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 font-semibold">实时预览</button>` : ''}
        ${selEx.status === 'running' && lc.interactive ? '<button type="button" data-action="wc-interrupt-turn" class="px-2 py-1 rounded bg-rose-600 text-white font-semibold">中断执行</button>' : ''}
      </div>
    </div>
    <pre class="console-screen flex-1 overflow-y-auto p-3 text-[11px] whitespace-pre-wrap break-words">${esc(outputText)}</pre>
  `;
}

function computeAcpTurnRenderSig(turn, lc, w, execById) {
  if (!turn || !turn.completed) return null;
  const attSig = (turn.attachments || [])
    .map(a => `${a.rel_path || ''}:${a.filename || ''}:${a.size_bytes || 0}`)
    .join(',');
  const planSig = (turn.planEntries || [])
    .map(p => `${p.status || ''}:${p.content || p.title || ''}`)
    .join(',');
  const execSig = (turn.execIds || [])
    .map(id => {
      const ex = execById.get(id);
      return ex ? `${id}:${ex.status}:${ex.kind}:${ex.name}:${ex.target || ''}` : id;
    })
    .join(',');
  const ans = String(turn.assistantText || '');
  return [
    lc.wsId || '',
    lc.sessionKey || '',
    lc.agentProfile || '',
    w?.work_dir || '',
    w?.active_data_dir || '',
    turn.turnIndex,
    turn.optimisticFailed ? 1 : 0,
    turn.timestamp || '',
    turn.modelId || '',
    turn.modelName || '',
    turn.thoughtLevel || '',
    turn.thoughtLevelName || '',
    lc._openThoughts?.[turn.turnIndex] ? 1 : 0,
    lc._openSysCtx?.[turn.turnIndex] ? 1 : 0,
    lc._openHarvest?.[turn.turnIndex] ? 1 : 0,
    lc._expandedExecTurns?.[turn.turnIndex] ? 1 : 0,
    (turn.userText || '').length,
    (turn.systemContext || '').length,
    attSig,
    (turn.thoughtText || '').length,
    planSig,
    execSig,
    ans.length,
    ans.slice(-64),
  ].join('\x1f');
}

function renderAcpTurnCard(turn) {
  const lc = state.liveConsole;
  const w = getConsoleWorkspace();
  const wsCtx = {
    wsId: lc.wsId,
    workDir: w?.work_dir || lc.wsId,
    activeDataDir: w?.active_data_dir || '',
    source: 'auto',
  };
  const { userText: cleanUserText, systemContext } = splitAcpUserPrompt(
    turn.userText,
    turn.systemContext
  );
  const sysCtxHtml = systemContext ? (() => {
    const isSysOpen = Boolean(lc._openSysCtx?.[turn.turnIndex]);
    const tags = summarizeInjectedContextTags(systemContext);
    return `
      <details data-turn-sysctx="${turn.turnIndex}" ${isSysOpen ? 'open' : ''} class="group text-right">
        <summary class="list-none inline-flex items-center gap-1 cursor-pointer select-none text-[10px] text-slate-400 hover:text-slate-600 px-2 py-0.5 rounded-full bg-slate-100/80 border border-slate-200/80">
          <span class="text-[9px] text-slate-400 group-open:hidden">▸</span>
          <span class="text-[9px] text-slate-400 hidden group-open:inline">▾</span>
          <span>已自动注入：${esc(tags.join(' · '))}</span>
        </summary>
        <div class="mt-1 text-left rounded-xl border border-slate-200 bg-slate-50 px-3 py-2 text-[11px] text-slate-600 badge-mono whitespace-pre-wrap break-words leading-relaxed">${esc(systemContext)}</div>
      </details>
    `;
  })() : '';
  const turnAtts = Array.isArray(turn.attachments) ? turn.attachments : [];
  const userAttsHtml = turnAtts.length
    ? `<div class="flex flex-wrap justify-end gap-1.5 mt-1">${turnAtts
        .map(
          a => `<button type="button" data-action="wc-open-turn-att" data-path="${esc(a.rel_path || '')}" class="inline-flex items-center gap-1 px-2 py-1 rounded-lg border border-indigo-200 bg-indigo-50 hover:bg-indigo-100 text-indigo-800 text-[11px] max-w-[240px]" title="${esc(a.rel_path || a.filename || '')}">
            <span>${String(a.mime_type || '').startsWith('image/') ? '🖼' : '📄'}</span>
            <span class="truncate badge-mono">${esc(a.filename || '附件')}</span>
            <span class="text-[10px] text-indigo-500 shrink-0">${Math.max(1, Math.round((a.size_bytes || 0) / 1024))}KB</span>
          </button>`
        )
        .join('')}</div>`
    : '';
  const userHtml = cleanUserText || turnAtts.length ? `
    <div class="flex justify-end">
      <div class="max-w-[82%] space-y-1">
        <div class="text-right text-[10px] text-slate-400 badge-mono">我 · Turn #${turn.turnIndex} · ${esc(lc.sessionKey)} ${turn.timestamp ? `· ${formatTimeHtml(turn.timestamp)}` : ''}</div>
        ${cleanUserText ? `<div class="px-3.5 py-2.5 rounded-2xl rounded-tr-sm bg-indigo-600 text-white shadow-sm leading-relaxed whitespace-pre-wrap break-words">${esc(cleanUserText)}</div>` : ''}
        ${userAttsHtml}
        ${sysCtxHtml}
      </div>
    </div>
  ` : '';

  const isThoughtOpen = Boolean(lc._openThoughts?.[turn.turnIndex]);
  const thoughtHtml = turn.thoughtText ? `
    <details data-turn-thought="${turn.turnIndex}" ${isThoughtOpen ? 'open' : ''} class="rounded-xl border border-slate-200 bg-slate-50 px-3 py-1.5 text-[11px] text-slate-600">
      <summary class="cursor-pointer font-medium select-none text-slate-700">思考过程</summary>
      <div class="mt-1.5 pt-1.5 border-t border-slate-200 leading-relaxed whitespace-pre-wrap">${esc(turn.thoughtText)}</div>
    </details>
  ` : '';

  const planHtml = (turn.planEntries && turn.planEntries.length) ? `
    <div class="rounded-xl border border-slate-200 bg-slate-50/70 px-3 py-2 text-[11px] space-y-1">
      <div class="font-semibold text-slate-700">执行计划</div>
      ${turn.planEntries.map(p => {
        const st = String(p.status || '').toLowerCase();
        const mark = st === 'completed' ? '<span class="text-emerald-600">✓</span>' : st === 'in_progress' ? '<span class="text-indigo-600">●</span>' : '<span class="text-amber-600">○</span>';
        return `<div class="flex items-center gap-1.5">${mark}<span>${esc(p.content || p.title || '')}</span></div>`;
      }).join('')}
    </div>
  ` : '';

  const execRefs = (turn.execIds || []).map(id => lc.executions.find(e => e.exec_id === id)).filter(Boolean);
  const execRunningCount = execRefs.filter(e => e.status === 'running').length;
  const execDoneCount = execRefs.filter(e => e.status === 'completed').length;
  const activeStatus = !turn.completed ? deriveAcpExecutionStatus() : null;
  const activeBadge = !turn.completed
    ? `<span class="px-1.5 py-0.5 rounded-full ${activeStatus.tone === 'amber' ? 'bg-amber-50 text-amber-800 border border-amber-200' : 'bg-emerald-50 text-emerald-700 border border-emerald-200'} font-semibold inline-flex items-center gap-1"><span class="w-1.5 h-1.5 rounded-full bg-current acp-pulse-dot"></span>${esc(activeStatus.shortLabel)}</span>`
    : '';
  const activeFooterHtml = !turn.completed
    ? `<div class="pt-2 border-t border-slate-100 flex flex-wrap items-center justify-between gap-2 text-[11px] ${activeStatus.isLongSilence ? 'text-amber-700' : 'text-emerald-700'}">
         <div class="inline-flex items-center gap-2 min-w-0">
           <span class="acp-typing-dots"><i></i><i></i><i></i></span>
           <span class="font-medium">${esc(
             execRunningCount > 0
               ? `正在执行 ${execRunningCount} 项工具/命令（已完成 ${execDoneCount} 项）...`
               : activeStatus.detail
           )}</span>
         </div>
         <div class="badge-mono text-[10px] opacity-85 shrink-0 flex items-center gap-2">
           ${activeStatus.elapsedSec != null ? `<span data-acp-elapsed>已运行 ${formatElapsedClock(activeStatus.elapsedSec)}</span>` : ''}
           ${activeStatus.silentSec != null ? `<span data-acp-silent>${esc(formatAcpSilentStatusText(activeStatus))}</span>` : ''}
         </div>
       </div>`
    : '';
  const execHtml = execRefs.length ? (() => {
    const isExpanded = Boolean(lc._expandedExecTurns?.[turn.turnIndex]);
    const MAX_COLLAPSED = 4;
    let visibleExecs = execRefs;
    let hiddenCount = 0;
    const totalFailedCount = execRefs.filter(e => e.status === 'failed').length;
    const totalStoppedCount = execRefs.filter(e => e.status === 'stopped').length;
    if (execRefs.length > MAX_COLLAPSED && !isExpanded) {
      const isActiveStatus = s => s === 'running' || s === 'awaiting_approval' || s === 'blocked';
      const activeExecs = execRefs.filter(e => isActiveStatus(e.status));
      const failedOnly = execRefs.filter(e => e.status === 'failed');
      const stoppedOnly = execRefs.filter(e => e.status === 'stopped');
      const completedExecs = execRefs.filter(
        e => !isActiveStatus(e.status) && e.status !== 'failed' && e.status !== 'stopped'
      );
      const keepIds = new Set(activeExecs.map(e => e.exec_id));
      const remaining = Math.max(0, MAX_COLLAPSED - keepIds.size);
      const nonOkCount = failedOnly.length + stoppedOnly.length;
      const reserveComp =
        nonOkCount > 0
          ? Math.min(completedExecs.length, Math.min(2, Math.floor(remaining / 2)))
          : Math.min(completedExecs.length, remaining);
      const failBudget = Math.min(nonOkCount, Math.max(0, remaining - reserveComp));
      if (failBudget > 0) {
        const takeFailed = Math.min(failBudget, failedOnly.length);
        if (takeFailed > 0) {
          failedOnly.slice(-takeFailed).forEach(e => keepIds.add(e.exec_id));
        }
        const takeStopped = Math.min(failBudget - takeFailed, stoppedOnly.length);
        if (takeStopped > 0) {
          stoppedOnly.slice(-takeStopped).forEach(e => keepIds.add(e.exec_id));
        }
      }
      const compBudget = Math.max(0, MAX_COLLAPSED - keepIds.size);
      if (compBudget > 0) {
        completedExecs.slice(-compBudget).forEach(e => keepIds.add(e.exec_id));
      }
      visibleExecs = execRefs.filter(e => keepIds.has(e.exec_id));
      hiddenCount = execRefs.length - visibleExecs.length;
    }
    const collapsedDetailParts = [`共 ${execRefs.length} 项`];
    if (totalFailedCount > 0) collapsedDetailParts.push(`含 ${totalFailedCount} 项失败`);
    if (totalStoppedCount > 0) collapsedDetailParts.push(`含 ${totalStoppedCount} 项已中止`);
    return `
      <div class="flex flex-wrap gap-1.5 items-center">
        ${visibleExecs.map(ex => {
          const stBadge = ex.status === 'running'
            ? '<span class="text-emerald-700 font-semibold">● 运行中</span>'
            : ex.status === 'awaiting_approval'
              ? '<span class="text-violet-700 font-semibold">待审批</span>'
              : ex.status === 'blocked'
                ? '<span class="text-rose-700 font-semibold">已拦截</span>'
                : ex.status === 'failed'
                  ? '<span class="text-amber-700 font-semibold">失败</span>'
                  : ex.status === 'stopped'
                    ? '<span class="text-slate-500 font-semibold">已中止</span>'
                    : '<span class="text-emerald-700 font-semibold">已完成</span>';
          const shortTarget =
            ex.kind === 'command'
              ? String(ex.target || '').trim()
              : formatAcpExecTarget(ex.target, wsCtx);
          return `
            <button type="button" data-open-exec="${esc(ex.exec_id)}" class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg border border-slate-200 bg-slate-50 hover:bg-indigo-50 hover:border-indigo-200 text-[11px] text-left transition">
              <span class="badge-mono text-[10px] text-slate-500">${ex.kind === 'command' ? 'CMD' : 'TOOL'}</span>
              <span class="badge-mono font-semibold text-slate-800 max-w-[240px] truncate">${esc(ex.name)}</span>
              ${shortTarget ? `<code class="badge-mono text-slate-500 max-w-[160px] truncate" title="${esc(ex.target)}">${esc(shortTarget)}</code>` : ''}
              ${stBadge}
            </button>
          `;
        }).join('')}
        ${hiddenCount > 0
          ? `<button type="button" data-action="wc-toggle-turn-execs" data-turn="${turn.turnIndex}" class="inline-flex items-center gap-1 px-2.5 py-1 rounded-lg border border-dashed border-slate-300 bg-white hover:bg-slate-50 text-[11px] text-slate-600 font-medium">展开其余 ${hiddenCount} 项（${collapsedDetailParts.join(' · ')}）</button>`
          : (execRefs.length > MAX_COLLAPSED && isExpanded
              ? `<button type="button" data-action="wc-toggle-turn-execs" data-turn="${turn.turnIndex}" class="inline-flex items-center gap-1 px-2.5 py-1 rounded-lg border border-dashed border-slate-300 bg-white hover:bg-slate-50 text-[11px] text-slate-600 font-medium">收起工具列表</button>`
              : '')}
      </div>
    `;
  })() : '';

  const hasModelOrEffort = Boolean(turn.modelName || turn.modelId || turn.thoughtLevelName || turn.thoughtLevel);
  const turnModelLabel = resolveAcpModelDisplayName(turn.modelId, turn.modelName);
  const turnIsOrch = isOrchestratorModel(turn.modelId, turn.modelName);
  const turnEffortMeta = hasModelOrEffort
    ? resolveEffortDisplayMeta({
        modelId: turn.modelId,
        modelName: turn.modelName,
        thoughtLevel: turn.thoughtLevel,
        thoughtLevelName: turn.thoughtLevelName,
      })
    : null;
  const { bodyText: cleanAssistantText, harvestBlocks } = splitAcpAssistantHarvest(
    turn.assistantText,
    Boolean(turn.completed)
  );
  const trimmedAssistantBody = cleanAssistantText.trim();
  const lastHarvest = harvestBlocks.length ? harvestBlocks[harvestBlocks.length - 1] : null;
  const copyAssistantText =
    trimmedAssistantBody || lastHarvest?.parsed?.summary || (lastHarvest?.raw || '');
  const isHarvestOpen = Boolean(lc._openHarvest?.[turn.turnIndex]);
  const isQuietHarvest = isQuietPassHarvestBlocks(harvestBlocks, Boolean(turn.completed));
  const harvestHtml = renderAcpTurnHarvestDetails(
    harvestBlocks,
    turn.turnIndex,
    isHarvestOpen,
    Boolean(turn.completed),
    { quiet: isQuietHarvest }
  );
  const proseHtml = trimmedAssistantBody
    ? feRenderMarkdownSafe(trimmedAssistantBody, wsCtx)
    : lastHarvest
      ? lastHarvest.parsed?.summary
        ? feRenderMarkdownSafe(lastHarvest.parsed.summary, wsCtx)
        : lastHarvest.unclosed
          ? (!turn.completed
              ? '<span class="text-slate-400">正在生成结构化收割摘要...</span>'
              : '<span class="text-slate-500">结构化收割块未闭合，展开下方记录查看原始内容。</span>')
          : (!turn.completed
              ? '<span class="text-slate-400">已生成结构化收割记录，正在等待本轮结束...</span>'
              : '<span class="text-slate-500">本轮已完成，展开下方结构化收割记录查看详情。</span>')
      : '<span class="text-slate-400">正在等待智能体响应...</span>';
  const hasAssistantBody = Boolean(
    turn.thoughtText ||
      turn.planEntries?.length ||
      execRefs.length ||
      trimmedAssistantBody ||
      lastHarvest ||
      !turn.completed
  );
  const assistantHtml = hasAssistantBody ? `
    <div class="flex justify-start">
      <div class="max-w-[92%] w-full sm:w-auto sm:min-w-[380px] space-y-1">
        <div class="flex items-center justify-between gap-2 text-[10px] text-slate-500 badge-mono">
          <div class="flex flex-wrap items-center gap-1.5">
            <span class="px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 font-semibold">${esc(lc.agentProfile)}</span>
            <span>Turn #${turn.turnIndex}</span>
            ${turnModelLabel ? `<span class="px-1.5 py-0.5 rounded border font-medium ${turnIsOrch ? 'bg-violet-50 border-violet-200 text-violet-800' : 'bg-slate-100 border-slate-200 text-slate-700'}" title="模型: ${esc(turn.modelId || turn.modelName)}">${esc(turnModelLabel)}</span>` : ''}
            ${turnEffortMeta ? `<span class="px-1.5 py-0.5 rounded border font-medium ${turnEffortMeta.badgeCls}" title="${esc(turnEffortMeta.tooltip)}">Effort: ${esc(turnEffortMeta.label)}</span>` : ''}
            ${activeBadge}
          </div>
          <div class="flex items-center gap-1.5">
            ${isQuietHarvest ? `<button type="button" data-action="wc-toggle-turn-harvest" data-turn="${turn.turnIndex}" aria-expanded="${isHarvestOpen ? 'true' : 'false'}" class="inline-flex items-center gap-1 px-1.5 py-0.5 rounded border ${isHarvestOpen ? 'border-emerald-300 bg-emerald-50 text-emerald-700' : 'border-slate-200 bg-white hover:bg-slate-50 text-slate-500 hover:text-slate-700'}" title="结构化收割已通过 (PASS)，点击${isHarvestOpen ? '收起' : '展开'}收割明细"><span class="text-emerald-600 font-bold">✓</span><span>收割</span><span class="text-[9px] text-slate-400">${isHarvestOpen ? '▾' : '▸'}</span></button>` : ''}
            ${copyAssistantText ? `<button type="button" data-action="copy-text" data-copy="${esc(copyAssistantText)}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-50 text-slate-600">复制回复</button>` : ''}
            ${turn.optimisticFailed && cleanUserText ? `<button type="button" data-action="wc-retry-turn" data-prompt="${esc(cleanUserText)}" class="px-1.5 py-0.5 rounded border border-rose-200 bg-rose-50 hover:bg-rose-100 text-rose-700 font-semibold">重试发送</button>` : ''}
          </div>
        </div>
        <div class="p-3.5 rounded-2xl rounded-tl-sm bg-white border ${turn.optimisticFailed ? 'border-rose-200' : !turn.completed ? 'border-emerald-200' : 'border-slate-200'} shadow-sm space-y-2.5">
          ${thoughtHtml}
          ${planHtml}
          ${execHtml}
          <div class="acp-msg-prose text-slate-800 leading-relaxed">${proseHtml}</div>
          ${activeFooterHtml}
        </div>
        ${harvestHtml}
      </div>
    </div>
  ` : '';

  return userHtml + assistantHtml;
}

const CONSOLE_INPUT_HISTORY_STORAGE_KEY = 'taskflow_console_input_history_v1';
const CONSOLE_INPUT_HISTORY_MAX = 100;

function loadConsoleInputHistoryMap() {
  try {
    const raw = localStorage.getItem(CONSOLE_INPUT_HISTORY_STORAGE_KEY);
    if (!raw) return {};
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === 'object' ? parsed : {};
  } catch (_) {
    return {};
  }
}

function getConsoleInputHistoryList(wsId) {
  const map = loadConsoleInputHistoryMap();
  const stored = Array.isArray(map[wsId || '_global']) ? map[wsId || '_global'].filter(s => typeof s === 'string' && s.trim()) : [];
  if (stored.length > 0) return stored;
  // Seed from current session's recorded user turns when local history is empty
  const lc = state.liveConsole;
  if (lc?.open && lc.wsId === wsId && lc.channel === 'acp') {
    const bucket = lc.turnsBySession?.[lc.sessionKey];
    if (bucket && Array.isArray(bucket.turnOrder)) {
      const seeded = [];
      for (const idx of bucket.turnOrder) {
        const txt = String(bucket.turns?.[idx]?.userText || '').trim();
        if (txt && seeded[seeded.length - 1] !== txt) {
          seeded.push(txt);
        }
      }
      if (seeded.length > 0) return seeded.slice(-CONSOLE_INPUT_HISTORY_MAX);
    }
  }
  return [];
}

function recordConsoleInputHistory(wsId, text) {
  const clean = String(text || '').trim();
  if (!clean) return;
  try {
    const map = loadConsoleInputHistoryMap();
    const key = wsId || '_global';
    const list = Array.isArray(map[key]) ? map[key].filter(s => typeof s === 'string' && s.trim()) : [];
    if (list[list.length - 1] !== clean) {
      list.push(clean);
    }
    map[key] = list.slice(-CONSOLE_INPUT_HISTORY_MAX);
    localStorage.setItem(CONSOLE_INPUT_HISTORY_STORAGE_KEY, JSON.stringify(map));
  } catch (_) {}
}

function scrollConsoleViewportToBottom(opts = {}) {
  const lc = state.liveConsole;
  const vp = document.getElementById('wc-primary-viewport');
  if (!lc) return;
  lc.autoFollow = true;
  lc.hasUnreadBelow = false;
  clearTimeout(lc._jumpBottomFallbackTimer);
  lc._jumpBottomFallbackTimer = null;
  if (vp) {
    if (opts.smooth && typeof vp.scrollTo === 'function') {
      lc._jumpingBottomUntil = Date.now() + 700;
      vp.scrollTo({ top: vp.scrollHeight, behavior: 'smooth' });
      lc._jumpBottomFallbackTimer = setTimeout(() => {
        if (state.liveConsole === lc) {
          lc._jumpingBottomUntil = 0;
          lc._jumpBottomFallbackTimer = null;
          syncConsoleJumpBottomBtn();
        }
      }, 720);
    } else {
      lc._jumpingBottomUntil = 0;
      vp.scrollTop = vp.scrollHeight;
    }
  } else {
    lc._jumpingBottomUntil = 0;
  }
  syncConsoleJumpBottomBtn();
}

function syncConsoleJumpBottomBtn() {
  const lc = state.liveConsole;
  const vp = document.getElementById('wc-primary-viewport');
  const jumpBtn = document.getElementById('wc-jump-bottom-btn');
  if (!vp || !jumpBtn) return;
  if (!lc.open || lc.channel === 'idle') {
    jumpBtn.classList.add('hidden');
    lc.hasUnreadBelow = false;
    return;
  }
  const dist = vp.scrollHeight - vp.scrollTop - vp.clientHeight;
  const farFromBottom = dist > 64;
  if (!farFromBottom) {
    lc.hasUnreadBelow = false;
    lc._jumpingBottomUntil = 0;
    clearTimeout(lc._jumpBottomFallbackTimer);
    lc._jumpBottomFallbackTimer = null;
  } else if (Date.now() < (lc._jumpingBottomUntil || 0)) {
    lc.hasUnreadBelow = false;
    jumpBtn.classList.add('hidden');
    return;
  }
  jumpBtn.classList.toggle('hidden', !farFromBottom);
  jumpBtn.classList.toggle('has-unread', Boolean(farFromBottom && lc.hasUnreadBelow));
  jumpBtn.textContent = lc.hasUnreadBelow ? '↓ 有新内容 · 跳转到最新' : '↓ 跳转到最新';
}

function renderConsolePromptQueueBar() {
  const lc = state.liveConsole;
  const bar = document.getElementById('wc-prompt-queue-bar');
  if (!bar) return;
  const q = Array.isArray(lc.queuedPrompts) ? lc.queuedPrompts : [];
  if (!lc.open || lc.channel !== 'acp' || q.length === 0) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }
  if (typeof lc.selectedQueueIdx !== 'number' || lc.selectedQueueIdx < 0 || lc.selectedQueueIdx >= q.length) {
    lc.selectedQueueIdx = 0;
  }
  const acpSt = deriveAcpExecutionStatus();
  const canPromoteBase = Boolean(
    lc.interactive && acpSt?.code !== 'migrating' && acpSt?.code !== 'busy_other_item'
  );
  const selIsUrgentHead = lc.selectedQueueIdx === 0 && Boolean(lc._urgentInterrupting);
  const canPromoteSelected = canPromoteBase && !selIsUrgentHead && !lc._sendingTurn;

  const rowsHtml = q.map((itemRaw, idx) => {
    const isUrgentHead = idx === 0 && Boolean(lc._urgentInterrupting);
    const isSelected = idx === lc.selectedQueueIdx;
    const canPromoteRow = canPromoteBase && !isUrgentHead && !lc._sendingTurn;
    const preview = formatQueuedPromptSummary(itemRaw);
    const titleRaw = normalizeQueuedPromptItem(itemRaw).text || preview;
    return `
      <div data-action="wc-select-queue" data-idx="${idx}" class="flex items-center gap-2 px-2.5 py-1.5 rounded-lg border cursor-pointer transition ${
        isUrgentHead
          ? 'border-rose-200 bg-rose-50 text-rose-900'
          : isSelected
            ? 'border-indigo-400 bg-white ring-1 ring-indigo-200 text-slate-900'
            : 'border-indigo-100 bg-white/75 hover:bg-white text-slate-700'
      }">
        <input type="radio" name="wc-queue-sel" ${isSelected ? 'checked' : ''} tabindex="-1" class="accent-indigo-600 shrink-0 pointer-events-none" />
        <span class="badge-mono text-[10px] font-bold shrink-0 ${isUrgentHead ? 'text-rose-700' : 'text-indigo-700'}">#${idx + 1}</span>
        <span class="flex-1 min-w-0 truncate" title="${esc(titleRaw)}">${isUrgentHead ? '⚡ 正在中断当前轮并立即提交：' : ''}${esc(preview)}</span>
        <div class="flex items-center gap-1.5 shrink-0">
          ${canPromoteRow ? `<button type="button" data-action="wc-send-queued-now" data-idx="${idx}" class="px-2 py-0.5 rounded bg-rose-600 hover:bg-rose-700 text-white font-semibold text-[10px]">立即提交</button>` : ''}
          <button type="button" data-action="wc-edit-queue" data-idx="${idx}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100 text-indigo-700 text-[10px]">编辑</button>
          <button type="button" data-action="wc-cancel-queue" data-idx="${idx}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-rose-50 text-rose-600 text-[10px]">取消</button>
        </div>
      </div>
    `;
  }).join('');

  bar.classList.remove('hidden');
  setInnerHtmlIfChanged(
    bar,
    `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex items-center gap-2 font-semibold text-indigo-950">
        <span>⏳ 提交队列 (${q.length})</span>
        <span class="text-[10px] font-normal text-indigo-700">当前轮完成后将按序自动提交，也可选中任意项立即提交</span>
      </div>
      <div class="flex items-center gap-1.5 shrink-0">
        <button type="button" data-action="wc-send-selected-queue-now" ${canPromoteSelected ? '' : 'disabled'} class="px-2.5 py-1 rounded-lg bg-rose-600 hover:bg-rose-700 disabled:opacity-45 disabled:cursor-not-allowed text-white font-semibold text-[11px]">
          ${selIsUrgentHead ? '中断并提交中...' : `⚡ 立即提交所选 (#${lc.selectedQueueIdx + 1})`}
        </button>
      </div>
    </div>
    <div class="max-h-32 overflow-y-auto space-y-1">${rowsHtml}</div>
  `
  );
}

function renderConsoleOutput() {
  if (_consoleRenderTimerId) {
    clearTimeout(_consoleRenderTimerId);
    _consoleRenderTimerId = 0;
  }
  if (_consoleRenderRafId) {
    cancelAnimationFrame(_consoleRenderRafId);
    _consoleRenderRafId = 0;
  }
  _lastConsoleRenderAt =
    typeof performance !== 'undefined' && performance.now ? performance.now() : Date.now();
  const lc = state.liveConsole;
  if (!lc.open) return;
  syncWorkspaceConsoleHeaderMeta();
  renderWorkspaceConsoleControls();
  renderConsoleBanner();
  renderConsoleQueuedItemsBar();
  renderConsoleSubSessionsBar();

  const vp = document.getElementById('wc-primary-viewport');
  if (vp) {
    if (
      lc.channel === 'acp' &&
      vp.dataset.renderMode === 'acp' &&
      vp.dataset.emptyState !== '1' &&
      vp.dataset.sessionKey === lc.sessionKey &&
      vp.dataset.wsId === String(lc.wsId || '')
    ) {
      lc._openThoughts = lc._openThoughts || {};
      vp.querySelectorAll('details[data-turn-thought]').forEach(d => {
        lc._openThoughts[d.getAttribute('data-turn-thought')] = d.open;
      });
      lc._openSysCtx = lc._openSysCtx || {};
      vp.querySelectorAll('details[data-turn-sysctx]').forEach(d => {
        lc._openSysCtx[d.getAttribute('data-turn-sysctx')] = d.open;
      });
      lc._openHarvest = lc._openHarvest || {};
      vp.querySelectorAll('details[data-turn-harvest]').forEach(d => {
        lc._openHarvest[d.getAttribute('data-turn-harvest')] = d.open;
      });
    }
    const prevScrollHeight = vp.scrollHeight;
    const prevScrollTop = vp.scrollTop;
    const wasNearBottom = prevScrollHeight - prevScrollTop - vp.clientHeight < 64;
    if (lc.channel === 'pty') {
      const ptyCls = 'console-screen flex-1 overflow-y-auto min-h-0 p-4 whitespace-pre-wrap break-words text-[12px]';
      if (vp.className !== ptyCls) vp.className = ptyCls;
      if (vp.dataset.renderMode !== 'pty') {
        vp.dataset.renderMode = 'pty';
        vp.dataset.wsId = '';
        vp.dataset.sessionKey = '';
        vp.dataset.emptyState = '0';
        vp._lastRenderedHtml = '';
      }
      const html = lc.chunks.map(c => {
        if (c.channel === 'SYSTEM_EVENT') return `<div class="text-amber-300 text-[11px] my-1">[系统] ${esc(c.text)}</div>`;
        if (c.channel === 'STDERR') return `<span class="text-rose-300">${renderAnsiHtml(c.text)}</span>`;
        return `<span>${renderAnsiHtml(c.text)}</span>`;
      }).join('');
      setInnerHtmlIfChanged(vp, html || '<span class="text-slate-500">等待托管终端输出...</span>');
      if (document.getElementById('wc-autoscroll')?.checked !== false && (lc.autoFollow !== false || wasNearBottom)) {
        vp.scrollTop = vp.scrollHeight;
      } else {
        vp.scrollTop = prevScrollTop;
        if (vp.scrollHeight > prevScrollHeight + 4) lc.hasUnreadBelow = true;
      }
    } else if (lc.channel === 'acp') {
      const acpCls = 'flex-1 overflow-y-auto min-h-0 bg-slate-50/70 p-4 space-y-3 text-[12px]';
      if (vp.className !== acpCls) vp.className = acpCls;
      const bucket = ensureSessionBucket(lc.sessionKey);
      const queuedList = lc.queuedPrompts || [];
      const hasContent = bucket.turnOrder.length > 0 || queuedList.length > 0;
      if (!hasContent) {
        vp.dataset.renderMode = 'acp';
        vp.dataset.wsId = String(lc.wsId || '');
        vp.dataset.sessionKey = lc.sessionKey;
        vp.dataset.emptyState = '1';
        setInnerHtmlIfChanged(
          vp,
          `
        <div class="h-full flex items-center justify-center text-slate-400 text-xs">
          当前会话 (${esc(lc.sessionKey)}) 暂无历史记录，请在下方输入指令开始对话
        </div>
      `
        );
      } else {
        if (
          vp.dataset.renderMode !== 'acp' ||
          vp.dataset.wsId !== String(lc.wsId || '') ||
          vp.dataset.sessionKey !== lc.sessionKey ||
          vp.dataset.emptyState === '1'
        ) {
          vp.innerHTML = '';
          vp._lastRenderedHtml = '';
          vp.dataset.renderMode = 'acp';
          vp.dataset.wsId = String(lc.wsId || '');
          vp.dataset.sessionKey = lc.sessionKey;
          vp.dataset.emptyState = '0';
        }
        let qHost = vp.querySelector(':scope > [data-queued-prompts-host="1"]');
        if (!qHost) {
          qHost = document.createElement('div');
          qHost.setAttribute('data-queued-prompts-host', '1');
          qHost.className = 'space-y-3';
          vp.appendChild(qHost);
        }
        const existingMap = new Map();
        vp.querySelectorAll(':scope > [data-turn-card]').forEach(node => {
          existingMap.set(node.getAttribute('data-turn-card'), node);
        });
        const activeKeys = new Set(bucket.turnOrder.map(idx => String(idx)));
        existingMap.forEach((node, key) => {
          if (!activeKeys.has(key)) node.remove();
        });
        const w = getConsoleWorkspace();
        const execById = new Map((lc.executions || []).map(e => [e.exec_id, e]));
        let prevNode = null;
        for (const idx of bucket.turnOrder) {
          const key = String(idx);
          let node = existingMap.get(key);
          if (!node) {
            node = document.createElement('div');
            node.setAttribute('data-turn-card', key);
            node.className = 'space-y-3';
          }
          const expectedCursor = prevNode ? prevNode.nextElementSibling : vp.firstElementChild;
          if (node !== expectedCursor) {
            vp.insertBefore(node, expectedCursor);
          }
          prevNode = node;
          const sig = computeAcpTurnRenderSig(bucket.turns[idx], lc, w, execById);
          if (sig === null || node._turnSig !== sig) {
            const cardHtml = renderAcpTurnCard(bucket.turns[idx]);
            setInnerHtmlIfChanged(node, cardHtml);
            node._turnSig = sig;
            hydrateWorkspaceInlineImages(node);
          } else if (node.querySelector('figure[data-ws-inline-img="1"] [data-inline-img-slot="1"]')) {
            hydrateWorkspaceInlineImages(node);
          }
        }
        const expectedQueuePos = prevNode ? prevNode.nextElementSibling : vp.firstElementChild;
        if (qHost !== expectedQueuePos) {
          vp.appendChild(qHost);
        }
        const acpSt = queuedList.length > 0 ? deriveAcpExecutionStatus() : null;
        const queuedHtml = queuedList.map((q, idx) => {
          const isUrgentHead = idx === 0 && Boolean(lc._urgentInterrupting);
          const canPromoteNow =
            !isUrgentHead &&
            !lc._sendingTurn &&
            lc.interactive &&
            acpSt?.code !== 'migrating' &&
            acpSt?.code !== 'busy_other_item';
          return `
          <div class="flex justify-end">
            <div class="max-w-[80%] space-y-1">
              <div class="flex items-center justify-end gap-2 text-[10px] ${isUrgentHead ? 'text-rose-700 font-semibold' : 'text-amber-700'} badge-mono">
                <span>${isUrgentHead ? '⚡ 紧急插队 · 正在中断当前轮并立即提交...' : `已进入提交队列 (#${idx + 1})`}</span>
                ${canPromoteNow ? `<button type="button" data-action="wc-send-queued-now" data-idx="${idx}" class="text-rose-600 font-semibold hover:underline">立即提交</button>` : ''}
                <button type="button" data-action="wc-edit-queue" data-idx="${idx}" class="text-indigo-700 hover:underline">编辑</button>
                <button type="button" data-action="wc-cancel-queue" data-idx="${idx}" class="text-rose-600 hover:underline">取消</button>
              </div>
              <div class="px-3.5 py-2 rounded-2xl rounded-tr-sm ${isUrgentHead ? 'bg-rose-50 border border-rose-200 text-rose-950' : 'bg-indigo-50 border border-indigo-200 text-indigo-950'} whitespace-pre-wrap break-words">${esc(formatQueuedPromptSummary(q))}</div>
            </div>
          </div>
        `;
        }).join('');
        qHost.classList.toggle('hidden', !queuedHtml);
        setInnerHtmlIfChanged(qHost, queuedHtml);
      }
      if (lc.autoFollow !== false || wasNearBottom) {
        vp.scrollTop = vp.scrollHeight;
      } else {
        vp.scrollTop = prevScrollTop;
        if (vp.scrollHeight > prevScrollHeight + 4) lc.hasUnreadBelow = true;
      }
    } else {
      const w = getConsoleWorkspace();
      const nodeId = w?.assigned_node_id || null;
      const idleCls = 'flex-1 overflow-y-auto min-h-0 bg-slate-50/60 p-6 flex items-center justify-center';
      if (vp.className !== idleCls) vp.className = idleCls;
      if (vp.dataset.renderMode !== 'idle') {
        vp.dataset.renderMode = 'idle';
        vp.dataset.sessionKey = '';
        vp.dataset.emptyState = '0';
        vp._lastRenderedHtml = '';
      }
      setInnerHtmlIfChanged(
        vp,
        `
        <div class="max-w-xl w-full bg-white rounded-2xl border border-slate-200 shadow-sm p-6 space-y-4 text-xs">
          <div>
            <div class="font-bold text-sm text-slate-900">${nodeId ? `工作区当前空闲（已托管于 ${esc(nodeId)}）` : '工作区当前未托管（按需调度）'}</div>
            <p class="text-slate-500 mt-1 leading-relaxed">
              ${nodeId
                ? '可选择开启 ACP 智能体多轮对话，或启动托管终端直接交互。'
                : '当前未占用节点槽位；发送首条消息或启动终端时，系统将自动调度兼容节点。'}
            </p>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <button type="button" data-action="wc-start-acp" class="p-4 rounded-xl border-2 border-indigo-200 bg-indigo-50/50 hover:bg-indigo-50 text-left space-y-1 transition">
              <div class="font-bold text-indigo-900 text-xs">开启智能体对话 (${esc(lc.agentProfile)})</div>
              <div class="text-[11px] text-indigo-700">多轮会话流，工具与命令执行状态实时可见</div>
            </button>
            <button type="button" data-action="wc-start-pty-prompt" class="p-4 rounded-xl border border-slate-200 bg-slate-50 hover:bg-slate-100 text-left space-y-1 transition">
              <div class="font-bold text-slate-900 text-xs">启动托管终端 (PTY Shell)</div>
              <div class="text-[11px] text-slate-600">按需拉起交互终端，查看实时输出与写入标准输入</div>
            </button>
          </div>
          <div id="wc-pty-launch-box" class="hidden p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
            <label class="block font-semibold text-slate-700">终端启动命令</label>
            <div class="flex gap-2">
              <input id="wc-pty-launch-cmd" type="text" value="${esc(resolveDefaultPtyCommand(w))}" class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
              <button type="button" data-action="wc-confirm-start-pty" class="px-3 py-1.5 rounded-lg bg-slate-900 text-white font-semibold">启动并进入</button>
            </div>
          </div>
          <div class="text-[11px] text-slate-400 text-center">提示：在下方输入框输入内容按 Enter 即可自动调度并开启对话</div>
        </div>
      `
      );
    }
    syncConsoleJumpBottomBtn();
  }

  renderToolsPane();
}

function reconcileConsoleWorkspaceState(curWs) {
  const lc = state.liveConsole;
  const st = curWs?.status || lc.wsStatus || '';
  const prevStreaming = Boolean(lc.turnStreaming);
  const inSubmitGrace = Boolean(
    lc._sendingTurn || (lc._turnSubmittedAt && Date.now() - lc._turnSubmittedAt < 8000)
  );
  const isTerminalNonIdle = ['PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(st);
  const isNonRunningWs = st === 'IDLE' || isTerminalNonIdle;

  let changed = false;
  // Handle terminal workspace states BEFORE reconcileActiveAcpRuntimeState() so optimistic
  // unstarted turns still receive the failure message & retry affordance.
  if (isTerminalNonIdle) {
    const b = ensureSessionBucket(lc.sessionKey);
    const lastIdx = b.turnOrder.at(-1);
    if (lastIdx && b.turns[lastIdx] && !b.turns[lastIdx].completed) {
      const t = b.turns[lastIdx];
      const hadNoAgentOutput =
        !t.assistantText &&
        !t.thoughtText &&
        !(t.planEntries && t.planEntries.length) &&
        !(t.execIds && t.execIds.length);
      t.completed = true;
      if (hadNoAgentOutput) {
        const errTxt = String(curWs?.last_error || '').trim();
        t.assistantText = errTxt
          ? `**执行未启动或已中断**：\`${errTxt.replace(/`/g, "'")}\``
          : '**工作区已暂停或中断，未能继续输出，请检查状态后重新发送指令。**';
        t.optimisticFailed = true;
      }
      changed = true;
    }
    if (lc.turnStreaming) {
      lc.turnStreaming = false;
      resetAcpTurnTimingState();
      changed = true;
    }
  }

  if (isNonRunningWs && (isTerminalNonIdle || !inSubmitGrace)) {
    const staleRunningItem = Array.isArray(lc.detail?.items) && lc.detail.items.some(
      it => it.driver_mode === 'ACP_AGENT' && ['RUNNING', 'AWAITING_INPUT'].includes(it.status)
    );
    const staleRunningSess = Array.isArray(lc.snapshot?.sessions) && lc.snapshot.sessions.some(
      s => String(s.status || '').toUpperCase() === 'RUNNING'
    );
    const b = ensureSessionBucket(lc.sessionKey);
    const lastIdx = b.turnOrder.at(-1);
    const hadOpenTurn = Boolean(lastIdx && b.turns[lastIdx] && !b.turns[lastIdx].completed);

    if (staleRunningItem || staleRunningSess) {
      markAcpRuntimeIdleInMemory(lc, {
        workspaceStatus: st,
        itemStatus: workspaceStatusToIdleItemStatus(st),
      });
      changed = true;
    }
    if (lc.turnStreaming) {
      lc.turnStreaming = false;
      resetAcpTurnTimingState();
      changed = true;
    }
    if (st === 'IDLE') {
      if (hadOpenTurn) {
        closeOpenTurnsInSessionBucket(lc, lc.sessionKey, { failed: false });
        changed = true;
      }
      if ((staleRunningItem || staleRunningSess || hadOpenTurn) && lc.wsId && !lc._statusRefreshing) {
        refreshConsoleRuntimeSnapshotAsync(lc.wsId, {
          reloadHistory: hadOpenTurn,
          reconnectSse: false,
        });
      }
    }
  }

  reconcileActiveAcpRuntimeState();
  if (prevStreaming !== Boolean(lc.turnStreaming)) {
    changed = true;
  }
  return changed;
}

function renderConsoleBanner() {
  const lc = state.liveConsole;
  const truncBanner = document.getElementById('wc-truncation-banner');
  if (!truncBanner) return;
  const w = getConsoleWorkspace();
  const st = w?.status || lc.wsStatus || '';
  const failedItemErr = resolveWorkspaceFailedItemError(
    lc.detail?.items,
    w?.active_item_id || lc.activeItemId
  );
  const wsErr = String(w?.last_error || '').trim() || failedItemErr;
  const baseCls = 'px-4 py-2 border-b text-[11px] shrink-0';

  if (wsErr && ['PAUSED', 'BLOCKED'].includes(st)) {
    const stLabel = WS_STATUS_META[st]?.label || st;
    truncBanner.className = `${baseCls} bg-rose-50 border-rose-200 text-rose-800`;
    truncBanner.textContent = `当前工作区状态为「${stLabel}」· 最近错误：${wsErr}`;
    truncBanner.classList.remove('hidden');
  } else if (!lc.interactive && lc.wsStatus && lc.wsStatus !== 'IDLE' && lc.wsStatus !== 'UNBOUND') {
    const stLabel = WS_STATUS_META[lc.wsStatus]?.label || lc.wsStatus;
    truncBanner.className = `${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
    truncBanner.textContent = `当前工作区状态为「${stLabel}」，暂无实时输出流；仍可直接在下方输入框发送指令重新激活。`;
    truncBanner.classList.remove('hidden');
  } else {
    truncBanner.className = `hidden ${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
    truncBanner.textContent = '';
  }
}

function ensureLiveConsoleInteractive() {
  if (state.liveConsole.interactive) return true;
  toast('当前工作区无活跃实时连接，请先发起对话或启动终端', true);
  return false;
}

function syncLiveConsoleInteractiveState() {
  const lc = state.liveConsole;
  const nonHostedStates = ['PAUSED', 'COMPLETED', 'UNBOUND', 'MIGRATING'];
  const st = lc.wsStatus || '';
  const isHosted = Boolean(lc.wsId) && !nonHostedStates.includes(st) && Boolean(getConsoleWorkspace()?.assigned_node_id || lc.snapshot?.node_id);
  lc.interactive = isHosted;
  const stLabel = WS_STATUS_META[st]?.label || st || '未托管';
  if (!isHosted) {
    setSseBadge(st === 'UNBOUND' ? '未托管 · 按需连接' : `离线快照 (${stLabel})`, 'border-slate-200 bg-slate-100 text-slate-600');
  }
  renderWorkspaceConsoleControls();
  renderConsoleBanner();
  renderConsoleQueuedItemsBar();
  renderConsoleSubSessionsBar();
}

let _subSessionDetailRefreshTimer = null;
function scheduleSubSessionDetailRefresh(wsId) {
  if (!wsId) return;
  if (_subSessionDetailRefreshTimer) clearTimeout(_subSessionDetailRefreshTimer);
  _subSessionDetailRefreshTimer = setTimeout(async () => {
    _subSessionDetailRefreshTimer = null;
    if (!state.liveConsole.open || state.liveConsole.wsId !== wsId) return;
    const reqSeq = (state.liveConsole._detailReqSeq = (state.liveConsole._detailReqSeq || 0) + 1);
    try {
      const [detail, snap] = await Promise.all([
        api.getWorkspaceDetail(wsId),
        api.getWorkspaceRuntime(wsId, 50).catch(() => null),
      ]);
      if (
        !state.liveConsole.open ||
        state.liveConsole.wsId !== wsId ||
        state.liveConsole._detailReqSeq !== reqSeq
      ) {
        return;
      }
      if (detail) {
        state.liveConsole.detail = detail;
        state.liveConsole._lastDetailFetchedAt = Date.now();
        if (detail.workspace) {
          state.liveConsole._lastSyncedWsSig = computeConsoleWorkspaceSyncSig(detail.workspace);
        }
      }
      if (snap) state.liveConsole.snapshot = snap;
      reconcileConsoleDetailItemsWithSnapshot(
        state.liveConsole,
        state.liveConsole.detail,
        state.liveConsole.snapshot
      );
      renderWorkspaceConsoleControls();
      renderConsoleQueuedItemsBar();
      renderConsoleSubSessionsBar();
    } catch (_) {}
  }, 350);
}

async function switchConsoleSession(sessionKey) {
  const key = String(sessionKey || 'main').trim() || 'main';
  const targetWsId = state.liveConsole.wsId;
  const seq = (state.liveConsole._sessionSwitchSeq = (state.liveConsole._sessionSwitchSeq || 0) + 1);
  document.getElementById('wc-new-session-box')?.classList.add('hidden');
  resetAcpTurnTimingState();
  state.liveConsole._openThoughts = {};
  state.liveConsole._openSysCtx = {};
  state.liveConsole._openHarvest = {};
  state.liveConsole._expandedExecTurns = {};
  state.liveConsole._urgentInterrupting = false;
  state.liveConsole._urgentSeq = (state.liveConsole._urgentSeq || 0) + 1;
  state.liveConsole.sessionKey = key;
  ensureSessionBucket(key);
  if (targetWsId) {
    await loadSessionHistoryIntoConsole(targetWsId, key);
  }
  if (
    !state.liveConsole.open ||
    state.liveConsole.wsId !== targetWsId ||
    state.liveConsole._sessionSwitchSeq !== seq ||
    state.liveConsole.sessionKey !== key
  ) {
    return;
  }
  reconcileActiveAcpRuntimeState();
  renderConsoleOutput();
  renderConsoleSubSessionsBar();
}

function isEphemeralDraftSessionKey(sk) {
  const lower = String(sk || '').trim().toLowerCase();
  return lower.startsWith('draft-') || lower.startsWith('sub-');
}

function isDestroyedEphemeralSubSession(sk, linkedDraft, liveSess, itemsForKey, bucket) {
  if (!sk || sk === 'main' || !isEphemeralDraftSessionKey(sk)) return false;
  if (linkedDraft?.subsession_reclaim_status === 'DESTROYED' || bucket?.destroyed) return true;
  if (liveSess) return false;
  const list = Array.isArray(itemsForKey) ? itemsForKey : [];
  const hasLiveOrQueued = list.some(it =>
    ['RUNNING', 'AWAITING_INPUT', 'SESSION_IDLE', 'READY', 'PENDING', 'PAUSED'].includes(it.status)
  );
  if (hasLiveOrQueued) return false;
  if (!linkedDraft) return true;
  if (['COMPLETED', 'ARCHIVED', 'MERGED'].includes(linkedDraft.status)) return true;
  return false;
}

function pruneDestroyedEphemeralSubSessions(lc) {
  if (!lc?.open || !lc.wsId) return;
  const items = Array.isArray(lc.detail?.items) ? lc.detail.items : [];
  const linkedDrafts = Array.isArray(lc.detail?.linked_drafts) ? lc.detail.linked_drafts : [];
  const liveSessions = Array.isArray(lc.snapshot?.sessions) ? lc.snapshot.sessions : [];
  const liveByKey = new Map();
  liveSessions.forEach(s => {
    const sk = String(s?.session_key || '').trim();
    if (sk) liveByKey.set(sk, s);
  });
  const draftByItemObj = new Map();
  const draftBySessionKey = new Map();
  linkedDrafts.forEach(d => {
    if (d.dispatched_item_id) draftByItemObj.set(d.dispatched_item_id, d);
    const sk = String(d.dispatched_session_key || '').trim();
    if (sk && !draftBySessionKey.has(sk)) draftBySessionKey.set(sk, d);
  });
  const itemsByKey = new Map();
  items
    .filter(it => it.driver_mode === 'ACP_AGENT')
    .forEach(it => {
      const sk = String(it.driver_config?.session_key || 'main').trim() || 'main';
      if (!itemsByKey.has(sk)) itemsByKey.set(sk, []);
      itemsByKey.get(sk).push(it);
    });

  const nextKeys = [];
  let activeWasDestroyed = false;
  const currentKeys = Array.isArray(lc.sessionKeys) ? lc.sessionKeys : ['main'];
  currentKeys.forEach(sk => {
    if (!sk) return;
    if (sk === 'main') {
      if (!nextKeys.includes('main')) nextKeys.push('main');
      return;
    }
    const list = itemsByKey.get(sk) || [];
    const linkedDraft =
      list.map(it => draftByItemObj.get(it.item_id)).find(Boolean) ||
      draftBySessionKey.get(sk) ||
      null;
    const liveSess = liveByKey.get(sk) || null;
    const bucket = lc.turnsBySession?.[sk] || null;
    if (isDestroyedEphemeralSubSession(sk, linkedDraft, liveSess, list, bucket)) {
      if (lc.turnsBySession && lc.turnsBySession[sk]) {
        delete lc.turnsBySession[sk];
      }
      if (lc.sessionKey === sk) {
        activeWasDestroyed = true;
      }
      return;
    }
    if (!nextKeys.includes(sk)) nextKeys.push(sk);
  });
  if (!nextKeys.includes('main')) nextKeys.unshift('main');
  lc.sessionKeys = nextKeys;
  if (activeWasDestroyed) {
    toast('临时子会话已完成验收回收并自动销毁，已切换回 main 主会话');
    void switchConsoleSession('main');
  }
}

function collectWorkspaceSubSessions() {
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId) return [];
  const items = Array.isArray(lc.detail?.items) ? lc.detail.items : [];
  const linkedDrafts = Array.isArray(lc.detail?.linked_drafts) ? lc.detail.linked_drafts : [];
  const draftByItem = lc.detail?.dispatched_drafts_by_item || {};
  const liveSessions = Array.isArray(lc.snapshot?.sessions) ? lc.snapshot.sessions : [];

  const liveByKey = new Map();
  liveSessions.forEach(s => {
    const sk = String(s?.session_key || '').trim();
    if (sk) liveByKey.set(sk, s);
  });

  const draftByItemObj = new Map();
  const draftBySessionKey = new Map();
  linkedDrafts.forEach(d => {
    if (d.dispatched_item_id) draftByItemObj.set(d.dispatched_item_id, d);
    const sk = String(d.dispatched_session_key || '').trim();
    if (sk && !draftBySessionKey.has(sk)) draftBySessionKey.set(sk, d);
  });

  const itemsByKey = new Map();
  items
    .filter(it => it.driver_mode === 'ACP_AGENT')
    .forEach(it => {
      const sk = String(it.driver_config?.session_key || 'main').trim() || 'main';
      if (sk === 'main') return;
      if (!itemsByKey.has(sk)) itemsByKey.set(sk, []);
      itemsByKey.get(sk).push(it);
    });

  const allKeys = new Set();
  itemsByKey.forEach((_, sk) => allKeys.add(sk));
  liveByKey.forEach((_, sk) => {
    if (sk !== 'main') allKeys.add(sk);
  });
  draftBySessionKey.forEach((_, sk) => {
    if (sk !== 'main') allKeys.add(sk);
  });
  (Array.isArray(lc.sessionKeys) ? lc.sessionKeys : []).forEach(sk => {
    if (sk && sk !== 'main') allKeys.add(sk);
  });

  const rows = [];
  allKeys.forEach(sk => {
    const list = itemsByKey.get(sk) || [];
    const latestItem = list.length ? list[list.length - 1] : null;
    const liveSess = liveByKey.get(sk) || null;
    const bucket = lc.turnsBySession?.[sk] || null;
    const linkedDraft =
      (latestItem && draftByItemObj.get(latestItem.item_id)) ||
      draftBySessionKey.get(sk) ||
      null;
    if (isDestroyedEphemeralSubSession(sk, linkedDraft, liveSess, list, bucket)) {
      return;
    }
    const draftId =
      linkedDraft?.draft_id ||
      (latestItem ? String(draftByItem[latestItem.item_id] || '').trim() : '') ||
      '';
    const isDraft = isEphemeralDraftSessionKey(sk) || Boolean(draftId);
    const itemSt = latestItem?.status || '';
    const liveSt = String(liveSess?.status || '').toUpperCase();
    const isRunning = itemSt === 'RUNNING' || liveSt === 'RUNNING';
    const isAwaitingInput = itemSt === 'AWAITING_INPUT';
    const isQueued = ['READY', 'PENDING', 'PAUSED'].includes(itemSt);
    const isFailed = itemSt === 'FAILED';
    const isAwaitingReview =
      !isRunning &&
      !isAwaitingInput &&
      !isQueued &&
      !isFailed &&
      Boolean(draftId) &&
      linkedDraft?.status === 'DISPATCHED' &&
      (itemSt === 'COMPLETED' || itemSt === 'SESSION_IDLE' || !liveSess);
    const hasLiveSession = Boolean(liveSess && !isRunning);
    const isIdleLive = !isAwaitingReview && (hasLiveSession || itemSt === 'SESSION_IDLE');

    let stateCode = 'closed';
    let sortRank = 60;
    if (isAwaitingInput) {
      stateCode = 'awaiting_input';
      sortRank = 10;
    } else if (isRunning) {
      stateCode = 'running';
      sortRank = 20;
    } else if (isAwaitingReview) {
      stateCode = 'awaiting_review';
      sortRank = 25;
    } else if (isIdleLive) {
      stateCode = 'idle_live';
      sortRank = 30;
    } else if (isFailed) {
      stateCode = 'failed';
      sortRank = 35;
    } else if (isQueued) {
      stateCode = 'queued';
      sortRank = 40;
    }

    const turnCount =
      bucket?.turnOrder?.length ||
      liveSess?.turn_count ||
      (itemSt === 'COMPLETED' ? 1 : 0);
    const modelName =
      bucket?.currentModelName ||
      liveSess?.current_model_name ||
      bucket?.currentModel ||
      liveSess?.current_model ||
      latestItem?.driver_config?.model ||
      '';
    const title =
      linkedDraft?.title ||
      latestItem?.name ||
      sk;
    const outcomePreview = String(
      linkedDraft?.outcome_preview ||
        latestItem?.structured_outcome?.response_preview ||
        ''
    ).trim();

    rows.push({
      sessionKey: sk,
      isDraft,
      draftId,
      draftStatus: linkedDraft?.status || '',
      reclaimStatus: linkedDraft?.subsession_reclaim_status || '',
      mainReviewSummary: linkedDraft?.main_review_summary || '',
      title,
      latestItem,
      itemStatus: itemSt,
      liveSess,
      hasLiveSession,
      turnCount,
      modelName,
      outcomePreview,
      stateCode,
      sortRank,
    });
  });

  rows.sort((a, b) => a.sortRank - b.sortRank || a.sessionKey.localeCompare(b.sessionKey));
  return rows;
}

function renderConsoleSubSessionsBar() {
  const bar = document.getElementById('wc-subsessions-bar');
  if (!bar) return;
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId || lc.channel === 'pty') {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }
  const rows = collectWorkspaceSubSessions();
  if (!rows.length) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }

  const ws = getConsoleWorkspace();
  const wsStatus = ws?.status || lc.wsStatus || '';
  const wsBlockedOrPaused = ['PAUSED', 'BLOCKED', 'MIGRATING', 'COMPLETED'].includes(wsStatus);
  const runningCnt = rows.filter(r => r.stateCode === 'running' || r.stateCode === 'awaiting_input').length;
  const idleLiveRows = rows.filter(r => r.stateCode === 'idle_live');
  const queuedCnt = rows.filter(r => r.stateCode === 'queued').length;
  const reviewCnt = rows.filter(r => r.stateCode === 'awaiting_review').length;
  const failedCnt = rows.filter(r => r.stateCode === 'failed').length;
  const closedRows = rows.filter(r => r.stateCode === 'closed');
  const activeRows = rows.filter(r => r.stateCode !== 'closed');
  const showClosed = Boolean(lc._showClosedSubSessions);
  const visibleRows = showClosed ? rows : activeRows;

  const summaryChips = [];
  if (runningCnt) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-emerald-100 text-emerald-800 border border-emerald-300 font-semibold">${runningCnt} 运行中</span>`);
  if (idleLiveRows.length) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-cyan-100 text-cyan-900 border border-cyan-300 font-semibold">${idleLiveRows.length} 驻留空闲</span>`);
  if (queuedCnt) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-sky-100 text-sky-800 border border-sky-200 font-semibold">${queuedCnt} 待执行</span>`);
  if (reviewCnt) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-indigo-100 text-indigo-800 border border-indigo-200 font-semibold">${reviewCnt} 待验收</span>`);
  if (failedCnt) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-rose-100 text-rose-800 border border-rose-200 font-semibold">${failedCnt} 失败</span>`);
  if (closedRows.length) summaryChips.push(`<span class="px-1.5 py-0.5 rounded-full bg-slate-100 text-slate-600 border border-slate-200">${closedRows.length} 已回收</span>`);

  const badgeForState = r => {
    switch (r.stateCode) {
      case 'awaiting_input':
        return '<span class="px-1.5 py-0.5 rounded-full bg-violet-100 text-violet-800 border border-violet-300 font-semibold">等待审批</span>';
      case 'running':
        return '<span class="px-1.5 py-0.5 rounded-full bg-emerald-100 text-emerald-800 border border-emerald-300 font-semibold">运行中</span>';
      case 'idle_live':
        return '<span class="px-1.5 py-0.5 rounded-full bg-cyan-100 text-cyan-900 border border-cyan-300 font-semibold" title="子会话进程驻留中，可继续对话或立即回收">驻留空闲</span>';
      case 'queued':
        return `<span class="px-1.5 py-0.5 rounded-full bg-sky-100 text-sky-800 border border-sky-200 font-semibold">${r.itemStatus === 'PAUSED' ? '已暂停' : '待执行'}</span>`;
      case 'failed':
        return '<span class="px-1.5 py-0.5 rounded-full bg-rose-100 text-rose-800 border border-rose-300 font-semibold">执行失败</span>';
      case 'awaiting_review':
        return '<span class="px-1.5 py-0.5 rounded-full bg-indigo-100 text-indigo-800 border border-indigo-200 font-semibold" title="子会话进程已回收，来源草案等待人工验收">已回收 · 待验收</span>';
      default:
        return '<span class="px-1.5 py-0.5 rounded-full bg-slate-100 text-slate-500 border border-slate-200">已回收</span>';
    }
  };
  const RECLAIM_BADGE_MAP = {
    PENDING_MAIN_RECLAIM:
      '<span class="px-1.5 py-0.5 rounded-full bg-amber-50 text-amber-800 border border-amber-200 text-[10px] font-semibold">待 main 验收回收</span>',
    MAIN_RECLAIMING:
      '<span class="px-1.5 py-0.5 rounded-full bg-indigo-50 text-indigo-800 border border-indigo-200 text-[10px] font-semibold">main 验收回收中</span>',
    RECLAIMED:
      '<span class="px-1.5 py-0.5 rounded-full bg-teal-50 text-teal-800 border border-teal-200 text-[10px] font-semibold">已回收待销毁</span>',
    RECLAIM_FAILED:
      '<span class="px-1.5 py-0.5 rounded-full bg-rose-50 text-rose-800 border border-rose-200 text-[10px] font-semibold">回收失败</span>',
  };

  const statusById = new Map(
    (Array.isArray(lc.detail?.items) ? lc.detail.items : []).map(it => [it.item_id, it.status])
  );
  const cardsHtml = visibleRows
    .map(r => {
      const isCurrent = lc.sessionKey === r.sessionKey;
      const itemId = r.latestItem?.item_id || '';
      const unmetDeps = (Array.isArray(r.latestItem?.depends_on) ? r.latestItem.depends_on : []).filter(
        dep => !['COMPLETED', 'SKIPPED'].includes(statusById.get(dep))
      );
      const canStart = r.stateCode === 'queued' && !wsBlockedOrPaused && unmetDeps.length === 0 && itemId;
      const canInterrupt = (r.stateCode === 'running' || r.stateCode === 'awaiting_input') && lc.interactive;
      const canReclaim = (r.stateCode === 'idle_live' || (r.stateCode === 'awaiting_review' && r.hasLiveSession)) && lc.interactive;
      const canReviewDraft =
        Boolean(r.draftId) &&
        r.draftStatus === 'DISPATCHED' &&
        ['awaiting_review', 'idle_live', 'failed'].includes(r.stateCode);
      const canFollowup =
        Boolean(r.draftId) &&
        r.draftStatus === 'DISPATCHED' &&
        ['awaiting_review', 'failed'].includes(r.stateCode) &&
        r.itemStatus !== 'SESSION_IDLE';
      const previewTxt = r.outcomePreview
        ? stripConsolePreviewMarkdown(r.outcomePreview).slice(0, 90)
        : '';

      return `
        <div class="inline-flex flex-wrap items-center gap-1.5 px-2.5 py-1 rounded-lg border ${isCurrent ? 'border-indigo-400 bg-indigo-50/90 ring-1 ring-indigo-300' : 'border-indigo-200/80 bg-white'} shadow-xs max-w-full">
          ${r.isDraft ? `<span class="px-1.5 py-0.5 rounded bg-indigo-100 text-indigo-800 font-semibold text-[10px]" title="${esc(r.draftId || r.sessionKey)}">草案</span>` : '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 font-medium text-[10px]">子会话</span>'}
          <span class="font-semibold text-slate-800 truncate max-w-[180px]" title="${esc(r.title)}">${esc(r.title)}</span>
          <code class="badge-mono text-[10px] text-slate-500">${esc(r.sessionKey)}</code>
          ${badgeForState(r)}
          ${RECLAIM_BADGE_MAP[r.reclaimStatus] || ''}
          ${r.modelName ? `<span class="badge-mono text-[10px] text-indigo-700 bg-indigo-50 px-1 rounded">${esc(r.modelName)}</span>` : ''}
          ${r.turnCount ? `<span class="text-[10px] text-slate-500">${r.turnCount} 轮</span>` : ''}
          ${previewTxt ? `<span class="text-[10px] text-slate-500 truncate max-w-[180px]" title="${esc(previewTxt)}">· ${esc(previewTxt)}</span>` : ''}
          <div class="inline-flex items-center gap-1 ml-0.5">
            ${
              isCurrent
                ? '<span class="px-1.5 py-0.5 rounded bg-indigo-600 text-white text-[10px] font-semibold">当前</span>'
                : `<button type="button" data-subsess-act="switch" data-session-key="${esc(r.sessionKey)}" class="px-2 py-0.5 rounded border border-indigo-200 bg-white hover:bg-indigo-50 text-indigo-700 font-semibold text-[10px]">查看</button>`
            }
            ${
              canStart
                ? `<button type="button" data-subsess-act="start" data-item-id="${esc(itemId)}" data-draft-id="${esc(r.draftId)}" data-item-status="${esc(r.itemStatus)}" class="px-2 py-0.5 rounded bg-sky-600 hover:bg-sky-700 text-white font-semibold text-[10px]">发起执行 ▶</button>`
                : ''
            }
            ${
              canInterrupt
                ? `<button type="button" data-subsess-act="interrupt" data-session-key="${esc(r.sessionKey)}" class="px-2 py-0.5 rounded border border-rose-200 bg-rose-50 hover:bg-rose-100 text-rose-700 font-semibold text-[10px]">中止</button>`
                : ''
            }
            ${
              canReclaim
                ? `<button type="button" data-subsess-act="reclaim" data-session-key="${esc(r.sessionKey)}" class="px-2 py-0.5 rounded border border-cyan-300 bg-cyan-50 hover:bg-cyan-100 text-cyan-900 font-semibold text-[10px]" title="关闭并回收该子会话 ACP 进程">回收进程</button>`
                : ''
            }
            ${
              canFollowup
                ? `<button type="button" data-subsess-act="followup" data-draft-id="${esc(r.draftId)}" class="px-2 py-0.5 rounded border border-sky-300 bg-sky-50 hover:bg-sky-100 text-sky-800 font-semibold text-[10px]">补充执行</button>`
                : ''
            }
            ${
              canReviewDraft
                ? `<button type="button" data-subsess-act="complete-draft" data-draft-id="${esc(r.draftId)}" data-session-key="${esc(r.sessionKey)}" class="px-2 py-0.5 rounded bg-emerald-600 hover:bg-emerald-700 text-white font-semibold text-[10px]" title="验收通过并自动回收隔离的子会话">验收 ✓</button>`
                : ''
            }
          </div>
        </div>
      `;
    })
    .join('');

  const barCollapsed = Boolean(lc._subSessionsCollapsed);
  bar.classList.remove('hidden');
  setInnerHtmlIfChanged(
    bar,
    `
    <div class="space-y-1.5">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="flex flex-wrap items-center gap-1.5 min-w-0">
          <span class="font-bold text-indigo-950">🧩 派生子会话管理 (${rows.length})</span>
          ${summaryChips.join('')}
        </div>
        <div class="flex flex-wrap items-center gap-1.5 shrink-0">
          ${
            lc.sessionKey !== 'main'
              ? '<button type="button" data-subsess-act="switch" data-session-key="main" class="px-2 py-0.5 rounded-md border border-indigo-300 bg-white hover:bg-indigo-100 text-indigo-800 font-semibold text-[10px]">← 返回 main 会话</button>'
              : ''
          }
          ${
            idleLiveRows.length > 0 && lc.interactive
              ? `<button type="button" data-subsess-act="reclaim-all" class="px-2 py-0.5 rounded-md border border-cyan-300 bg-white hover:bg-cyan-50 text-cyan-900 font-semibold text-[10px]">回收全部空闲 (${idleLiveRows.length})</button>`
              : ''
          }
          ${
            lc.interactive
              ? '<button type="button" data-subsess-act="trigger-main-reclaim" class="px-2 py-0.5 rounded-md border border-indigo-300 bg-white hover:bg-indigo-100 text-indigo-800 font-semibold text-[10px]" title="触发 main 主会话验收并清理已完成或失效的临时子会话">触发 main 验收回收</button>'
              : ''
          }
          ${
            closedRows.length > 0 && !barCollapsed
              ? `<button type="button" data-subsess-act="toggle-closed" class="px-2 py-0.5 rounded-md border border-slate-200 bg-white hover:bg-slate-50 text-slate-600 font-medium text-[10px]">${showClosed ? '收起已回收' : `展开已回收 (${closedRows.length})`}</button>`
              : ''
          }
          <button type="button" data-subsess-act="toggle-bar" class="px-2 py-0.5 rounded-md border border-indigo-200 bg-white hover:bg-indigo-50 text-indigo-800 font-medium text-[10px]">${barCollapsed ? '展开' : '收起'}</button>
        </div>
      </div>
      ${
        barCollapsed
          ? ''
          : visibleRows.length > 0
            ? `<div class="flex flex-wrap items-center gap-1.5">${cardsHtml}</div>`
            : '<div class="text-[10px] text-slate-500">当前无活跃派生子会话（全部历史子会话均已回收，可点击「展开已回收」查看历史记录）。</div>'
      }
    </div>
  `
  );
}

function renderConsoleQueuedItemsBar() {
  const bar = document.getElementById('wc-queued-items-bar');
  if (!bar) return;
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId || !lc.detail) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }
  const ws = getConsoleWorkspace();
  const wsStatus = ws?.status || lc.wsStatus || '';
  if (['MIGRATING', 'COMPLETED'].includes(wsStatus)) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }

  const items = Array.isArray(lc.detail.items) ? lc.detail.items : [];
  const queuedItems = items.filter(it => {
    if (!['READY', 'PENDING', 'PAUSED'].includes(it.status)) return false;
    // 非 PTY 视图下，非 main 的 ACP 子会话（含草案派生 draft-*）由 #wc-subsessions-bar 统一托管，避免重复展示
    if (lc.channel !== 'pty' && it.driver_mode === 'ACP_AGENT') {
      const sk = String(it.driver_config?.session_key || 'main').trim() || 'main';
      if (sk !== 'main') return false;
    }
    return true;
  });
  if (!queuedItems.length) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }

  const draftByItem = lc.detail.dispatched_drafts_by_item || {};
  const statusById = new Map(items.map(it => [it.item_id, it.status]));
  const wsPaused = wsStatus === 'PAUSED';
  const wsBlocked = wsStatus === 'BLOCKED';

  const chipsHtml = queuedItems
    .map(it => {
      const draftId = String(draftByItem[it.item_id] || '').trim();
      const unmetDeps = (Array.isArray(it.depends_on) ? it.depends_on : []).filter(
        dep => !['COMPLETED', 'SKIPPED'].includes(statusById.get(dep))
      );
      const statusText =
        unmetDeps.length > 0
          ? '等待前置依赖'
          : it.status === 'PAUSED'
            ? '已暂停'
            : it.status === 'PENDING'
              ? '待就绪'
              : '就绪';
      const statusCls =
        unmetDeps.length > 0
          ? 'bg-slate-100 text-slate-600 border-slate-200'
          : it.status === 'PAUSED'
            ? 'bg-amber-50 text-amber-800 border-amber-200'
            : 'bg-sky-100/80 text-sky-800 border-sky-200';
      const canStart = !wsPaused && !wsBlocked && unmetDeps.length === 0;
      const btnLabel = it.status === 'PAUSED' ? '恢复执行 ▶' : '启动执行 ▶';
      return `
        <div class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg bg-white border border-sky-200 shadow-xs max-w-full">
          ${draftId ? `<span class="px-1.5 py-0.5 rounded bg-indigo-50 border border-indigo-200 text-indigo-700 font-semibold text-[10px] shrink-0" title="来源草案 ${esc(draftId)}">草案</span>` : ''}
          <span class="font-semibold text-slate-800 truncate max-w-[200px]" title="${esc(it.name || it.item_id)}">${esc(it.name || it.item_id)}</span>
          <code class="badge-mono text-[10px] text-slate-500 shrink-0">${esc(it.item_id)}</code>
          <span class="px-1.5 py-0.5 rounded-full border text-[10px] font-medium shrink-0 ${statusCls}">${statusText}</span>
          ${
            canStart
              ? `<button type="button" data-action="wc-start-queued-item" data-item-id="${esc(it.item_id)}" data-draft-id="${esc(draftId)}" data-item-status="${esc(it.status)}" class="px-2 py-0.5 rounded-md bg-sky-600 hover:bg-sky-700 text-white font-semibold shrink-0">${btnLabel}</button>`
              : ''
          }
        </div>
      `;
    })
    .join('');

  bar.classList.remove('hidden');
  setInnerHtmlIfChanged(
    bar,
    `
    <div class="flex flex-wrap items-center gap-2">
      <div class="inline-flex items-center gap-1.5 font-bold text-sky-900 shrink-0">
        <span>📋 待执行队列 (${queuedItems.length})</span>
        ${wsPaused ? '<span class="font-normal text-amber-800">（工作区已暂停，请先恢复工作区）</span>' : ''}
        ${wsBlocked ? '<span class="font-normal text-rose-700">（工作区已阻塞，请先处理失败项或恢复工作区）</span>' : ''}
      </div>
      <div class="flex flex-wrap items-center gap-1.5 min-w-0">${chipsHtml}</div>
    </div>
  `
  );
}

function renderConsoleInteraction() {
  const bar = document.getElementById('wc-interaction-bar');
  if (!bar) return;
  const inter = state.liveConsole.pendingInteraction;
  if (!inter) {
    bar.classList.add('hidden');
    setInnerHtmlIfChanged(bar, '');
    return;
  }

  bar.classList.remove('hidden');
  const pk = inter.prompt_kind || {};
  const kind = pk.kind || '';
  let controlsHtml = '';

  if (kind === 'CONFIRM_CHOICE') {
    const opts = pk.options || [];
    controlsHtml = `
      <div class="flex flex-wrap gap-2">
        ${opts.map(opt => `
          <button type="button" data-action="lc-answer-choice" data-choice="${esc(opt)}" class="px-3 py-1.5 rounded-lg bg-violet-700 text-white hover:bg-violet-800 font-medium">
            ${esc(opt)}${pk.default_option === opt ? ' (默认)' : ''}
          </button>
        `).join('')}
      </div>
    `;
  } else if (kind === 'FREE_TEXT') {
    const isSecret = Boolean(pk.secret);
    controlsHtml = `
      <form id="lc-free-text-form" class="flex flex-wrap items-center gap-2">
        <input id="lc-free-text-val" type="${isSecret ? 'password' : 'text'}" placeholder="${esc(pk.placeholder || (isSecret ? '请输入敏感凭据 (不会回显于终端日志)...' : '请输入文本响应...'))}" required class="flex-1 min-w-[220px] px-3 py-1.5 border border-violet-300 rounded-lg bg-white font-mono" />
        <button type="submit" class="px-3 py-1.5 rounded-lg bg-violet-700 text-white font-semibold hover:bg-violet-800">提交响应</button>
      </form>
      ${isSecret ? '<div class="text-[11px] text-violet-700">已启用隐私输入模式：输入内容遮罩显示且不会写入终端日志或检查点。</div>' : ''}
    `;
  } else if (kind === 'STRUCTURED_PARAMS') {
    controlsHtml = `
      <form id="lc-struct-params-form" class="space-y-2">
        <textarea id="lc-struct-params-val" rows="3" placeholder='{"key":"value"}' class="w-full px-3 py-1.5 border border-violet-300 rounded-lg bg-white font-mono"></textarea>
        <button type="submit" class="px-3 py-1.5 rounded-lg bg-violet-700 text-white font-semibold">提交 JSON 参数</button>
      </form>
    `;
  } else if (kind === 'APPROVE_PROPOSED_ITEMS') {
    const proposed = pk.proposed_items || [];
    controlsHtml = `
      <div class="space-y-2">
        <div class="space-y-1.5 max-h-40 overflow-y-auto">
          ${proposed.map(p => `
            <label class="flex items-start gap-2 p-2 rounded-lg bg-white border border-violet-200 cursor-pointer">
              <input type="checkbox" name="lc-proposal-key" value="${esc(p.proposal_key)}" checked class="mt-0.5 rounded border-violet-300" />
              <div class="min-w-0 flex-1">
                <div class="font-semibold text-slate-900">${esc(p.name)} <span class="badge-mono text-[10px] text-slate-500">(${esc(p.proposal_key)} · ${esc(p.driver_mode || 'PTY_CONSOLE')})</span></div>
                <div class="badge-mono text-[11px] text-slate-600 truncate">$ ${esc(p.exec_command)}</div>
                ${p.reason ? `<div class="text-[10px] text-slate-500">${esc(p.reason)}</div>` : ''}
              </div>
            </label>
          `).join('')}
        </div>
        <div class="flex gap-2">
          <button type="button" data-action="lc-approve-proposals" data-approve="1" class="px-3 py-1.5 rounded-lg bg-violet-700 text-white font-semibold hover:bg-violet-800">批准选定项并继续</button>
          <button type="button" data-action="lc-approve-proposals" data-approve="0" class="px-3 py-1.5 rounded-lg border border-rose-300 bg-white text-rose-700 font-semibold">全部驳回</button>
        </div>
      </div>
    `;
  }

  setInnerHtmlIfChanged(
    bar,
    `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="font-bold text-violet-900">待响应 / 权限审批 (${esc(inter.item_id)})</div>
      <span class="badge-mono text-[10px] text-violet-600">interaction: ${esc(inter.interaction_id)}</span>
    </div>
    <div class="text-slate-800 font-medium">${esc(inter.prompt_message)}</div>
    ${controlsHtml}
  `
  );
}

function appendConsoleChunk(chunk) {
  const lc = state.liveConsole;
  if (!chunk || typeof chunk.seq !== 'number') return;
  if (lc.chunks.some(c => c.seq === chunk.seq)) return;
  lc.chunks.push(chunk);
  if (lc.chunks.length > 1500) {
    lc.chunks.splice(0, lc.chunks.length - 1500);
  }
  lc.rawEvents.push(`[${chunk.channel || 'STDOUT'} seq=${chunk.seq}] ${String(chunk.text || '').trimEnd()}`);
  if (lc.rawEvents.length > 600) lc.rawEvents.splice(0, lc.rawEvents.length - 600);
  if (chunk.seq > lc.lastSeq) lc.lastSeq = chunk.seq;
  if (lc.open) scheduleConsoleRender();
}

function disconnectConsoleSse() {
  stopAcpStatusTicker();
  if (state.liveConsole.reconnectTimer) {
    clearTimeout(state.liveConsole.reconnectTimer);
    state.liveConsole.reconnectTimer = null;
  }
  if (state.liveConsole._idleResyncTimer) {
    clearTimeout(state.liveConsole._idleResyncTimer);
    state.liveConsole._idleResyncTimer = null;
  }
  if (state.liveConsole.sse) {
    try {
      state.liveConsole.sse.close();
    } catch (_) {}
    state.liveConsole.sse = null;
  }
}

function scheduleConsoleReconnect(wsId, baseReason) {
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;
  const st = getConsoleWorkspace()?.status || state.liveConsole.wsStatus || '';
  if (['PAUSED', 'COMPLETED', 'UNBOUND', 'MIGRATING'].includes(st)) {
    disconnectConsoleSse();
    syncLiveConsoleInteractiveState();
    return;
  }
  if (state.liveConsole.reconnectAttempts >= 5) {
    setSseBadge(`${baseReason} · 自动重连失败`, 'border-rose-200 bg-rose-50 text-rose-700');
    return;
  }
  state.liveConsole.reconnectAttempts += 1;
  const attempt = state.liveConsole.reconnectAttempts;
  const delayMs = 1500 * attempt;
  setSseBadge(`${baseReason}，${(delayMs / 1000).toFixed(1)}s 后重连 (${attempt}/5)...`, 'border-amber-200 bg-amber-50 text-amber-700');
  state.liveConsole.reconnectTimer = setTimeout(() => {
    state.liveConsole.reconnectTimer = null;
    if (state.liveConsole.wsId === wsId && state.liveConsole.open) {
      connectConsoleSse(true);
    }
  }, delayMs);
}

async function connectConsoleSse(isRetry = false) {
  const lc = state.liveConsole;
  const wsId = lc.wsId;
  if (!wsId || !lc.open) return;
  if (!lc.interactive) {
    disconnectConsoleSse();
    syncLiveConsoleInteractiveState();
    return;
  }
  disconnectConsoleSse();
  if (!isRetry) lc.reconnectAttempts = 0;
  setSseBadge('签发 Ticket...', 'border-amber-200 bg-amber-50 text-amber-700', { phase: 'connecting' });

  try {
    const { ticket } = await api.issueStreamTicket(wsId);
    if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;

    const url = api.buildStreamUrl(wsId, ticket, state.liveConsole.lastSeq);
    const es = new EventSource(url);
    state.liveConsole.sse = es;
    setSseBadge('SSE 实时连接中', 'border-emerald-200 bg-emerald-50 text-emerald-700');

    es.onopen = () => {
      state.liveConsole.reconnectAttempts = 0;
      setSseBadge('SSE 实时连接中', 'border-emerald-200 bg-emerald-50 text-emerald-700');
    };

    es.addEventListener('output', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (data?.chunk) appendConsoleChunk(data.chunk);
      } catch (_) {}
    });

    es.addEventListener('session_update', ev => {
      try {
        const data = JSON.parse(ev.data);
        const upd = data?.update || data;
        if (!upd) return;
        const wasStreaming = state.liveConsole.turnStreaming;
        ingestSessionUpdate(upd);
        if (upd.session_key && state.liveConsole.channel === 'idle') {
          state.liveConsole.channel = 'acp';
        }
        scheduleConsoleRender();
        if (upd.kind === 'TURN_COMPLETED') {
          refreshConsoleDetailAsync(wsId);
        }
        if ((wasStreaming || upd.kind === 'TURN_COMPLETED') && !deriveAcpExecutionStatus().isBusy) {
          drainQueuedAcpPromptIfReady();
        }
      } catch (_) {}
    });

    es.addEventListener('state_changed', ev => {
      try {
        const data = JSON.parse(ev.data);
        const prevActiveItemId = state.liveConsole.activeItemId;
        if (typeof data.epoch === 'number') state.liveConsole.epoch = data.epoch;
        if (data.active_item_id) state.liveConsole.activeItemId = data.active_item_id;
        if (data.workspace_status) state.liveConsole.wsStatus = data.workspace_status;
        if (data.workspace_status !== 'AWAITING_INPUT') {
          state.liveConsole.pendingInteraction = null;
          renderConsoleInteraction();
        }
        const patchedItem = patchConsoleItemStatusInMemory(
          state.liveConsole,
          data.active_item_id,
          data.item_status
        );
        if (data.workspace_status === 'ACTIVE' && data.item_status === 'RUNNING') {
          state.liveConsole._turnSubmittedAt = null;
          state.liveConsole._localTurnEndedAt = null;
          state.liveConsole._localTurnEndedItemId = null;
          if (state.liveConsole._idleResyncTimer) {
            clearTimeout(state.liveConsole._idleResyncTimer);
            state.liveConsole._idleResyncTimer = null;
          }
        }
        const isIdleOrTerminalTransition =
          data.item_status === 'SESSION_IDLE' ||
          data.workspace_status === 'IDLE' ||
          ['BLOCKED', 'PAUSED', 'COMPLETED'].includes(data.workspace_status) ||
          ['FAILED', 'PAUSED', 'COMPLETED', 'SKIPPED'].includes(data.item_status);
        if (isIdleOrTerminalTransition) {
          const isFailureState =
            data.workspace_status === 'BLOCKED' || data.item_status === 'FAILED';
          state.liveConsole.turnStreaming = false;
          state.liveConsole._localTurnEndedAt = Date.now();
          state.liveConsole._localTurnEndedItemId =
            data.active_item_id || state.liveConsole.activeItemId || null;
          resetAcpTurnTimingState();
          markAcpRuntimeIdleInMemory(state.liveConsole, {
            itemId: data.active_item_id,
            workspaceStatus: data.workspace_status,
            itemStatus: data.item_status || 'SESSION_IDLE',
          });
          const b = ensureSessionBucket(state.liveConsole.sessionKey);
          const lastIdx = b.turnOrder.at(-1);
          const lastTurn = lastIdx ? b.turns[lastIdx] : null;
          if (lastTurn && !lastTurn.completed && !lastTurn.assistantText && isFailureState) {
            lastTurn.assistantText = '**当前轮执行失败或已阻断，请查看右侧工具输出或重新发送指令。**';
          }
          closeOpenTurnsInSessionBucket(state.liveConsole, state.liveConsole.sessionKey, {
            failed: isFailureState,
          });
          refreshConsoleDetailAsync(wsId);
          if (
            Array.isArray(state.liveConsole.detail?.items) &&
            state.liveConsole.detail.items.some(it => ['READY', 'PENDING'].includes(it.status))
          ) {
            scheduleConsoleDetailRefresh(wsId, 600);
          }
        } else if (
          patchedItem ||
          (data.active_item_id && data.active_item_id !== prevActiveItemId) ||
          (data.workspace_status === 'ACTIVE' && data.item_status === 'RUNNING') ||
          data.item_status === 'AWAITING_INPUT'
        ) {
          scheduleConsoleDetailRefresh(wsId, 250);
        }
        reconcileActiveAcpRuntimeState();
        syncLiveConsoleInteractiveState();
        if (!state.liveConsole.interactive) {
          disconnectConsoleSse();
        }
        scheduleConsoleRender();
        if (!deriveAcpExecutionStatus().isBusy) {
          drainQueuedAcpPromptIfReady();
        }
        scheduleRefreshData(150);
      } catch (_) {}
    });

    es.addEventListener('awaiting_input', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (data?.interaction) {
          state.liveConsole.pendingInteraction = data.interaction;
          renderConsoleInteraction();
          renderWorkspaceConsoleControls();
        }
      } catch (_) {}
    });

    es.addEventListener('proposed_items', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (data?.interaction) {
          state.liveConsole.pendingInteraction = data.interaction;
          renderConsoleInteraction();
        }
      } catch (_) {}
    });

    es.addEventListener('system_event', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (data?.message) {
          appendConsoleChunk({
            seq: data.seq || (state.liveConsole.lastSeq + 1),
            workspace_id: wsId,
            task_id: '',
            item_id: '',
            channel: 'SYSTEM_EVENT',
            timestamp: data.timestamp || '',
            text: data.message,
          });
        }
      } catch (_) {}
    });

    es.onerror = () => {
      try {
        es.close();
      } catch (_) {}
      if (state.liveConsole.sse === es) {
        state.liveConsole.sse = null;
      }
      scheduleConsoleReconnect(wsId, '流连接中断');
    };
  } catch (err) {
    scheduleConsoleReconnect(wsId, `连接失败: ${err.message}`);
  }
}

async function loadSessionHistoryIntoConsole(wsId, sessionKey) {
  try {
    const hist = await api.getWorkspaceSessionHistory(wsId, sessionKey);
    if (state.liveConsole.wsId !== wsId) return null;
    if (Array.isArray(hist?.events)) {
      hist.events.forEach(ev => ingestSessionUpdate(ev, { fromHistory: true }));
    }
    return hist;
  } catch (_) {
    return null;
  }
}

async function openLiveConsole(wsId, opts = {}) {
  if (
    !opts._confirmedDiscard &&
    state.activeTab === 'workspace-files' &&
    typeof feConfirmDiscardIfDirty === 'function'
  ) {
    let nestedPromise = null;
    feConfirmDiscardIfDirty(() => {
      nestedPromise = openLiveConsole(wsId, { ...opts, _confirmedDiscard: true });
    });
    return nestedPromise;
  }
  if (state.liveConsole?._jumpBottomFallbackTimer) {
    clearTimeout(state.liveConsole._jumpBottomFallbackTimer);
    state.liveConsole._jumpBottomFallbackTimer = null;
  }
  document.getElementById('wc-new-session-box')?.classList.add('hidden');
  teardownWorkspaceFilesView();
  clearConsolePendingAttachments();
  clearConsoleDetailDelayTimer();
  closeWsDetail();
  closeContextDrawer();
  closeHostDrawer();
  disconnectConsoleSse();

  const ws = state.allWorkspaces.find(w => w.workspace_id === wsId) || state.workspaces.find(w => w.workspace_id === wsId);
  const prevOpenSameWs = state.liveConsole.wsId === wsId;
  const defaultProf = state.clusterProfiles.find(v => v?.profile?.available)?.profile?.id || 'agy';

  state.liveConsole = {
    open: true,
    wsId,
    wsStatus: ws?.status || '',
    interactive: false,
    epoch: ws?.current_epoch || 1,
    activeItemId: ws?.active_item_id || null,
    driverMode: 'PTY_CONSOLE',
    channel: opts.channel || (prevOpenSameWs ? state.liveConsole.channel : 'idle'),
    sessionKey: opts.sessionKey || 'main',
    agentProfile: opts.agentProfile || defaultProf,
    permissionMode: opts.permissionMode || 'AUTO_IN_WORKSPACE',
    sessionKeys: ['main'],
    turnsBySession: {},
    executions: [],
    toolsPaneOpen: opts.toolsPaneOpen !== undefined ? opts.toolsPaneOpen : false,
    toolsFilter: 'all',
    selectedExecId: null,
    fullscreen: false,
    autoFollow: true,
    _openThoughts: {},
    _openSysCtx: {},
    _openHarvest: {},
    _expandedExecTurns: {},
    turnStreaming: false,
    _sendingTurn: false,
    _uploadingAttachments: false,
    _jumpingBottomUntil: 0,
    _jumpBottomFallbackTimer: null,
    _turnSubmittedAt: null,
    _localTurnEndedAt: null,
    _localTurnEndedItemId: null,
    _lastSyncedWsSig: '',
    _lastDetailFetchedAt: 0,
    _idleResyncTimer: null,
    _urgentInterrupting: false,
    _urgentSeq: 0,
    _statusRefreshing: false,
    _lastStatusSig: '',
    sseLabel: '',
    sseTone: 'slate',
    ssePhase: 'offline',
    activeTurnStartedAt: null,
    lastEventAt: null,
    lastEventKind: '',
    statusTickTimer: null,
    queuedPrompts: [],
    selectedQueueIdx: 0,
    pendingAttachments: [],
    hasUnreadBelow: false,
    inputHistoryIdx: -1,
    inputHistoryDraft: '',
    pendingInteraction: ws?.pending_interaction || null,
    chunks: [],
    rawEvents: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    _subSessionsCollapsed: false,
    detail: null,
    snapshot: null,
    sse: null,
    reconnectTimer: null,
    reconnectAttempts: 0,
  };

  state.activeTab = 'workspace-console';
  syncConsoleImmersiveChrome('workspace-console');
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    b.classList.toggle('active', b.dataset.tab === 'workspaces');
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== 'tab-workspace-console');
  });
  closeMobileSidebar();
  if (opts.updateHash !== false && !state._applyingRoute) {
    syncHash();
  }

  setSseBadge('加载工作区状态...', 'border-amber-200 bg-amber-50 text-amber-700', { phase: 'connecting' });
  const vpInit = document.getElementById('wc-primary-viewport');
  if (vpInit) {
    vpInit.innerHTML = '';
    vpInit.dataset.renderMode = '';
    vpInit.dataset.wsId = '';
    vpInit.dataset.sessionKey = '';
    vpInit.dataset.emptyState = '';
    vpInit._lastRenderedHtml = '';
  }
  renderConsoleOutput();
  renderConsoleInteraction();
  renderConsoleQueuedItemsBar();
  window.scrollTo({ top: 0, behavior: 'smooth' });
  setTimeout(() => {
    if (state.liveConsole.open && state.liveConsole.wsId === wsId) {
      loadWorkspaceGitStatus(wsId, { refreshRemote: false, scope: 'all', silent: true });
      loadWorkspaceHarvestAudit(wsId, { refresh: false, silent: true });
    }
  }, 400);

  const prefetchSessionKey = opts.sessionKey || 'main';
  const needsNodes = !state.nodesLoaded;
  const [detailRes, snapRes, wsResRes, prefetchedHistRes, nodesRes] = await Promise.allSettled([
    api.getWorkspaceDetail(wsId),
    api.getWorkspaceRuntime(wsId, 200),
    api.getWorkspaceResources(wsId),
    api.getWorkspaceSessionHistory(wsId, prefetchSessionKey),
    ...(needsNodes ? [api.getNodes()] : []),
  ]);
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;

  if (needsNodes && nodesRes?.status === 'fulfilled' && Array.isArray(nodesRes.value)) {
    state.nodes = nodesRes.value;
    state.nodesLoaded = true;
  }

  const detail = detailRes.status === 'fulfilled' ? detailRes.value : null;
  const snap = snapRes.status === 'fulfilled' ? snapRes.value : null;
  if (wsResRes.status === 'fulfilled' && wsResRes.value) {
    state.wsResourcesById[wsId] = wsResRes.value;
  }
  state.liveConsole.detail = detail;
  state.liveConsole.snapshot = snap;
  state.liveConsole._lastDetailFetchedAt = detail ? Date.now() : 0;
  state.liveConsole._lastSyncedWsSig = detail?.workspace
    ? computeConsoleWorkspaceSyncSig(detail.workspace)
    : '';
  reconcileConsoleDetailItemsWithSnapshot(state.liveConsole, detail, snap);

  if (detail?.workspace) {
    state.liveConsole.wsStatus = detail.workspace.status;
    state.liveConsole.epoch = detail.workspace.current_epoch;
    state.liveConsole.activeItemId = detail.workspace.active_item_id || state.liveConsole.activeItemId;
  }

  const items = detail?.items || [];
  const acpItems = items.filter(it => it.driver_mode === 'ACP_AGENT');
  acpItems.forEach(it => {
    const sk = it.driver_config?.session_key || 'main';
    ensureSessionBucket(sk);
  });
  if (Array.isArray(snap?.sessions)) {
    snap.sessions.forEach(s => {
      if (s.session_key) ensureSessionBucket(s.session_key);
    });
  }

  if (!opts.sessionKey) {
    const liveSnapMain = Array.isArray(snap?.sessions)
      ? snap.sessions.find(s => s.session_key === 'main') || snap.sessions[0]
      : null;
    const activeAcp =
      acpItems.find(
        it =>
          it.item_id === state.liveConsole.activeItemId &&
          !['COMPLETED', 'FAILED', 'SKIPPED'].includes(it.status)
      ) ||
      acpItems.find(it => ['RUNNING', 'AWAITING_INPUT', 'SESSION_IDLE'].includes(it.status)) ||
      (liveSnapMain
        ? acpItems.find(it => (it.driver_config?.session_key || 'main') === liveSnapMain.session_key)
        : null) ||
      acpItems.at(-1);
    if (activeAcp) {
      state.liveConsole.sessionKey = activeAcp.driver_config?.session_key || 'main';
      state.liveConsole.agentProfile = activeAcp.driver_config?.agent_profile || state.liveConsole.agentProfile;
      state.liveConsole.permissionMode = activeAcp.driver_config?.permission_mode || state.liveConsole.permissionMode;
    } else if (liveSnapMain?.session_key) {
      state.liveConsole.sessionKey = liveSnapMain.session_key;
      state.liveConsole.agentProfile = liveSnapMain.agent_profile || state.liveConsole.agentProfile;
    }
  }

  if (snap) {
    state.liveConsole.wsStatus = snap.workspace_status || state.liveConsole.wsStatus;
    state.liveConsole.epoch = snap.epoch || state.liveConsole.epoch;
    state.liveConsole.activeItemId = snap.active_item_id || state.liveConsole.activeItemId;
    state.liveConsole.driverMode = snap.driver_mode || state.liveConsole.driverMode;
    state.liveConsole.oldestBufferedSeq = snap.oldest_buffered_seq || 0;
    state.liveConsole.chunks = Array.isArray(snap.recent_output_tail) ? [...snap.recent_output_tail] : [];
    state.liveConsole.lastSeq = snap.latest_output_seq || (state.liveConsole.chunks.at(-1)?.seq || 0);
    state.liveConsole.pendingInteraction = snap.pending_interaction || state.liveConsole.pendingInteraction;
    state.liveConsole.chunks.forEach(c => {
      state.liveConsole.rawEvents.push(`[${c.channel || 'STDOUT'} seq=${c.seq}] ${String(c.text || '').trimEnd()}`);
    });
  }

  let hist = null;
  if (
    state.liveConsole.sessionKey === prefetchSessionKey &&
    prefetchedHistRes.status === 'fulfilled' &&
    prefetchedHistRes.value
  ) {
    hist = prefetchedHistRes.value;
    if (Array.isArray(hist?.events)) {
      hist.events.forEach(ev => ingestSessionUpdate(ev, { fromHistory: true }));
    }
  } else {
    hist = await loadSessionHistoryIntoConsole(wsId, state.liveConsole.sessionKey);
  }
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;

  reconcileActiveAcpRuntimeState();

  if (!opts.channel) {
    const activeItemObj = items.find(it => it.item_id === state.liveConsole.activeItemId);
    const hasHistory = Boolean(hist?.events?.length);
    if (
      (snap?.driver_mode === 'PTY_CONSOLE' || snap?.driver_mode === 'STRUCTURED_IPC') &&
      ['ACTIVE', 'AWAITING_INPUT'].includes(state.liveConsole.wsStatus)
    ) {
      state.liveConsole.channel = 'pty';
    } else if (
      snap?.driver_mode === 'ACP_AGENT' ||
      activeItemObj?.driver_mode === 'ACP_AGENT' ||
      acpItems.some(it => ['RUNNING', 'AWAITING_INPUT', 'SESSION_IDLE'].includes(it.status)) ||
      hasHistory
    ) {
      state.liveConsole.channel = 'acp';
    } else if (state.liveConsole.wsStatus === 'ACTIVE' && snap) {
      state.liveConsole.channel = 'pty';
    } else {
      state.liveConsole.channel = 'idle';
    }
  }

  syncLiveConsoleInteractiveState();
  renderConsoleOutput();
  renderConsoleInteraction();
  if (state.liveConsole.interactive) {
    await connectConsoleSse();
  }
}

function closeLiveConsole() {
  clearConsolePendingAttachments();
  clearConsoleDetailDelayTimer();
  if (_consoleRenderTimerId) {
    clearTimeout(_consoleRenderTimerId);
    _consoleRenderTimerId = 0;
  }
  if (_consoleRenderRafId) {
    cancelAnimationFrame(_consoleRenderRafId);
    _consoleRenderRafId = 0;
  }
  disconnectConsoleSse();
  stopAcpStatusTicker();
  state.liveConsole.open = false;
  state.liveConsole.fullscreen = false;
  state.liveConsole._urgentInterrupting = false;
  state.liveConsole._urgentSeq = (state.liveConsole._urgentSeq || 0) + 1;
  state.liveConsole.wsId = null;
  switchTab('workspaces');
}

async function sendConsoleCommand(payload) {
  const lc = state.liveConsole;
  if (!lc.wsId) return;
  await api.sendWorkspaceInput(lc.wsId, {
    expected_epoch: lc.epoch,
    idempotency_key: makeKey('inp'),
    payload,
  });
}

const _consoleDetailInFlightWsIds = new Set();
const _consoleDetailPendingWsIds = new Set();
let _consoleDetailDelayTimer = null;
let _consoleDetailDelayWsId = null;
let _consoleDetailDelayAt = 0;

function clearConsoleDetailDelayTimer() {
  if (_consoleDetailDelayTimer) {
    clearTimeout(_consoleDetailDelayTimer);
    _consoleDetailDelayTimer = null;
  }
  _consoleDetailDelayWsId = null;
  _consoleDetailDelayAt = 0;
  if (_subSessionDetailRefreshTimer) {
    clearTimeout(_subSessionDetailRefreshTimer);
    _subSessionDetailRefreshTimer = null;
  }
}

function scheduleConsoleDetailRefresh(wsId, delayMs = 250) {
  if (!wsId) return;
  const targetAt = Date.now() + Math.max(0, Number(delayMs) || 0);
  if (_consoleDetailDelayTimer && _consoleDetailDelayWsId === wsId && _consoleDetailDelayAt >= targetAt) {
    return;
  }
  if (_consoleDetailDelayTimer) {
    clearTimeout(_consoleDetailDelayTimer);
    _consoleDetailDelayTimer = null;
  }
  _consoleDetailDelayWsId = wsId;
  _consoleDetailDelayAt = targetAt;
  const waitMs = Math.max(0, targetAt - Date.now());
  _consoleDetailDelayTimer = setTimeout(() => {
    const target = _consoleDetailDelayWsId;
    _consoleDetailDelayTimer = null;
    _consoleDetailDelayWsId = null;
    _consoleDetailDelayAt = 0;
    if (target && state.liveConsole.open && state.liveConsole.wsId === target) {
      refreshConsoleDetailAsync(target);
    }
  }, waitMs);
}

function refreshConsoleDetailAsync(wsId) {
  if (!wsId) return;
  if (_consoleDetailInFlightWsIds.has(wsId)) {
    _consoleDetailPendingWsIds.add(wsId);
    return;
  }
  _consoleDetailInFlightWsIds.add(wsId);
  const reqSeq = (state.liveConsole._detailReqSeq = (state.liveConsole._detailReqSeq || 0) + 1);
  Promise.allSettled([
    api.getWorkspaceDetail(wsId),
    api.getWorkspaceRuntime(wsId, 200),
  ])
    .then(([detailRes, snapRes]) => {
      if (
        state.liveConsole.wsId !== wsId ||
        !state.liveConsole.open ||
        state.liveConsole._detailReqSeq !== reqSeq
      ) {
        return;
      }
      const prevBusy = deriveAcpExecutionStatus().isBusy;
      const detail = detailRes.status === 'fulfilled' ? detailRes.value : null;
      const snap = snapRes.status === 'fulfilled' ? snapRes.value : null;
      if (detail || snap) {
        applyFetchedConsoleState(wsId, detail, snap);
      }
      reconcileActiveAcpRuntimeState();
      syncLiveConsoleInteractiveState();
      const nextBusy = deriveAcpExecutionStatus().isBusy;
      if (prevBusy !== nextBusy) {
        renderConsoleOutput();
      } else {
        renderWorkspaceConsoleControls();
        syncWorkspaceConsoleHeaderMeta();
      }
      if (!nextBusy) {
        drainQueuedAcpPromptIfReady();
        if (prevBusy) {
          loadWorkspaceHarvestAudit(wsId, { refresh: false, silent: true });
        }
      }
    })
    .catch(() => {})
    .finally(() => {
      _consoleDetailInFlightWsIds.delete(wsId);
      if (_consoleDetailPendingWsIds.delete(wsId)) {
        if (state.liveConsole.open && state.liveConsole.wsId === wsId) {
          refreshConsoleDetailAsync(wsId);
        }
      } else if (_consoleDetailPendingWsIds.size > 0) {
        const nextWsId = _consoleDetailPendingWsIds.values().next().value;
        _consoleDetailPendingWsIds.delete(nextWsId);
        if (state.liveConsole.open && state.liveConsole.wsId === nextWsId) {
          refreshConsoleDetailAsync(nextWsId);
        }
      }
    });
}

async function submitAcpWorkspaceTurn(promptText, opts = {}) {
  const lc = state.liveConsole;
  const txt = String(promptText || '').trim();
  const attachments = Array.isArray(opts.attachments) ? opts.attachments : [];
  if (!lc.wsId || (!txt && attachments.length === 0)) return;

  const queueEntry = attachments.length ? { text: txt, attachments } : txt;
  const preStatus = deriveAcpExecutionStatus();
  if (preStatus.isBusy) {
    lc.queuedPrompts = lc.queuedPrompts || [];
    if (opts.urgent || opts.fromQueue) {
      lc.queuedPrompts.unshift(queueEntry);
      if (opts.urgent) lc._urgentInterrupting = true;
    } else {
      lc.queuedPrompts.push(queueEntry);
    }
    renderConsoleOutput();
    if (!opts.fromQueue) {
      toast(
        preStatus.code === 'busy_other_session'
          ? `当前工作区会话 ${preStatus.runningSessionKey} 正在运行，已自动加入排队队列`
          : '当前轮仍在执行中，已自动加入对话队列'
      );
    }
    return;
  }

  const wsId = lc.wsId;
  const nowIso = new Date().toISOString();
  lc.channel = 'acp';
  lc.turnStreaming = true;
  lc._sendingTurn = true;
  lc._turnSubmittedAt = Date.now();
  lc._localTurnEndedAt = null;
  lc._localTurnEndedItemId = null;
  if (lc._idleResyncTimer) {
    clearTimeout(lc._idleResyncTimer);
    lc._idleResyncTimer = null;
  }
  lc.activeTurnStartedAt = nowIso;
  lc.lastEventAt = nowIso;
  lc.lastEventKind = 'USER_PROMPT';
  const bucket = ensureSessionBucket(lc.sessionKey);
  const lastIdx = bucket.turnOrder.at(-1);
  const lastTurn = lastIdx ? bucket.turns[lastIdx] : null;
  let nextLocalTurn;
  if (lastTurn && lastTurn.optimisticFailed) {
    nextLocalTurn = lastIdx;
    lastTurn.userText = txt;
    lastTurn.attachments = attachments;
    lastTurn.thoughtText = '';
    lastTurn.assistantText = '';
    lastTurn.planEntries = [];
    lastTurn.execIds = [];
    lastTurn.timestamp = nowIso;
    lastTurn.startedAt = nowIso;
    lastTurn.lastEventAt = nowIso;
    lastTurn.lastEventKind = 'USER_PROMPT';
    lastTurn.completed = false;
    lastTurn.hasCompletionEvent = false;
    lastTurn.stopReason = '';
    lastTurn.optimisticFailed = false;
  } else {
    nextLocalTurn = (lastIdx || 0) + 1;
    if (!bucket.turns[nextLocalTurn]) {
      bucket.turns[nextLocalTurn] = {
        turnIndex: nextLocalTurn,
        userText: txt,
        attachments,
        thoughtText: '',
        assistantText: '',
        planEntries: [],
        execIds: [],
        timestamp: nowIso,
        startedAt: nowIso,
        lastEventAt: nowIso,
        lastEventKind: 'USER_PROMPT',
        completed: false,
        hasCompletionEvent: false,
        stopReason: '',
        optimisticFailed: false,
      };
      bucket.turnOrder.push(nextLocalTurn);
    }
  }
  renderConsoleOutput();

  try {
    const selectedModel = String(bucket.pendingModel || '').trim() || undefined;
    const selectedThoughtLevel = String(bucket.pendingThoughtLevel || '').trim() || undefined;
    const resp = await api.submitWorkspaceTurn(wsId, {
      prompt: txt,
      session_key: lc.sessionKey,
      agent_profile: lc.agentProfile,
      permission_mode: lc.permissionMode,
      model: selectedModel,
      thought_level: selectedThoughtLevel,
      idempotency_key: makeKey('turn'),
      attachments,
    });
    lc._sendingTurn = false;
    lc._turnSubmittedAt = Date.now();
    if (state.liveConsole.wsId !== wsId) return;
    if (resp?.epoch) lc.epoch = resp.epoch;
    if (resp?.item_id) lc.activeItemId = resp.item_id;
    lc.driverMode = 'ACP_AGENT';
    lc.wsStatus = 'ACTIVE';
    lc.interactive = true;
    await api.getWorkspaceDetail(wsId).then(d => {
      if (state.liveConsole.wsId === wsId) {
        applyFetchedConsoleState(wsId, d, null);
      }
    }).catch(() => {});
    scheduleRefreshData(200);
    if (state.liveConsole.wsId !== wsId) return;
    const curWs = getConsoleWorkspace();
    if (curWs && ['PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(curWs.status)) {
      lc.wsStatus = curWs.status;
      reconcileConsoleWorkspaceState(curWs);
      syncLiveConsoleInteractiveState();
      disconnectConsoleSse();
      renderConsoleOutput();
      return;
    }
    if (!lc.sse) {
      await connectConsoleSse();
    } else {
      syncLiveConsoleInteractiveState();
      scheduleConsoleRender();
    }
  } catch (err) {
    lc._sendingTurn = false;
    const msg = String(err?.message || err || '');
    const isActiveConflict =
      err?.status === 409 && /already has active item|Running|AwaitingInput/i.test(msg);
    if (isActiveConflict) {
      lc._turnSubmittedAt = null;
      delete bucket.turns[nextLocalTurn];
      bucket.turnOrder = bucket.turnOrder.filter(n => n !== nextLocalTurn);
      lc.turnStreaming = true;
      lc.queuedPrompts = lc.queuedPrompts || [];
      if (opts.urgent || opts.fromQueue) {
        lc.queuedPrompts.unshift(queueEntry);
        if (opts.urgent) lc._urgentInterrupting = true;
      } else {
        lc.queuedPrompts.push(queueEntry);
        toast('当前工作区已有执行中的 ACP 任务，已自动加入排队队列');
      }
      renderConsoleOutput();
      await refreshConsoleRuntimeSnapshotAsync(wsId, {
        reloadHistory: !(opts.urgent || opts.fromQueue),
        reconnectSse: true,
      });
      if ((lc.queuedPrompts || []).length > 0 && !lc._sendingTurn) {
        setTimeout(() => {
          const cur = state.liveConsole;
          if (cur.open && cur.wsId === wsId && (cur.queuedPrompts || []).length > 0 && !cur._sendingTurn) {
            refreshConsoleRuntimeSnapshotAsync(wsId, { reloadHistory: false, reconnectSse: false });
          }
        }, 650);
      }
      return;
    }
    lc._turnSubmittedAt = null;
    lc.turnStreaming = false;
    const failedTurn = bucket.turns[nextLocalTurn];
    if (failedTurn) {
      failedTurn.completed = true;
      failedTurn.optimisticFailed = true;
      if (!failedTurn.assistantText) {
        failedTurn.assistantText = `**发送失败**：\`${msg.replace(/`/g, "'")}\``;
      }
    }
    toast(`发送 ACP 对话失败: ${msg}`, true);
    await refreshData().catch(() => {});
    if (state.liveConsole.wsId === wsId) {
      const curWs = getConsoleWorkspace();
      if (curWs?.status) lc.wsStatus = curWs.status;
      syncLiveConsoleInteractiveState();
      renderConsoleOutput();
    }
  }
}

async function launchOnDemandPtyShell(commandText) {
  const lc = state.liveConsole;
  const wsId = lc.wsId;
  const ws = getConsoleWorkspace();
  const cmd = String(commandText || '').trim() || resolveDefaultPtyCommand(ws);
  if (!wsId) return;

  try {
    if (ws && !ws.assigned_node_id) {
      const targetNode = selectBestNodeForPty(ws);
      if (!targetNode) {
        toast('没有满足槽位与磁盘配额的在线健康节点可按需调度', true);
        return;
      }
      await api.migrateWorkspace(wsId, {
        target_node_id: targetNode.node_id,
        mode: 'LIVE_CHECKPOINT',
        operator: 'workbench-user',
        reason: '按需启动托管终端自动调度',
        force_takeover: false,
      });
    }

    const detail = await api.getWorkspaceDetail(wsId);
    let taskId = detail.tasks?.at(-1)?.task_id;
    if (!taskId) {
      const createdTask = await api.createWorkTask(wsId, {
        name: '按需交互终端序列',
        goal_description: detail.workspace?.common_goal || '',
        priority: detail.workspace?.priority || 'P1',
      });
      taskId = createdTask.task_id;
    }

    const item = await api.createTaskItem(wsId, taskId, {
      name: `按需终端: ${cmd.slice(0, 32)}`,
      driver_mode: 'PTY_CONSOLE',
      exec_command: cmd,
      resumable: true,
    });

    const latestDetail = await api.getWorkspaceDetail(wsId);
    const curWs = latestDetail.workspace;
    if (curWs.status === 'IDLE' || curWs.status === 'BLOCKED') {
      await api.postWorkspaceAction(wsId, { action: 'START', expected_version: curWs.version, reason: '按需启动托管终端' });
    } else if (curWs.status === 'PAUSED') {
      await api.postWorkspaceAction(wsId, { action: 'RESUME', expected_version: curWs.version, reason: '按需恢复托管终端' });
    }

    await refreshData();
    await openLiveConsole(wsId, { channel: 'pty' });
    if (item?.item_id) state.liveConsole.activeItemId = item.item_id;
    toast(`已启动托管终端 (${cmd})`);
  } catch (err) {
    toast(`启动托管终端失败: ${err.message}`, true);
  }
}

async function releaseWorkspaceHost() {
  const lc = state.liveConsole;
  if (!lc.wsId) return;
  try {
    await api.migrateWorkspace(lc.wsId, {
      target_node_id: null,
      mode: 'LIVE_CHECKPOINT',
      operator: 'workbench-user',
      reason: '工作台按需释放节点托管',
      force_takeover: false,
    });
    lc.channel = 'idle';
    lc.turnStreaming = false;
    disconnectConsoleSse();
    await refreshData();
    await openLiveConsole(lc.wsId, { channel: 'idle' });
    toast(`已释放 ${lc.wsId} 节点托管，回到未托管按需态`);
  } catch (err) {
    toast(`释放托管失败: ${err.message}`, true);
  }
}

// ---------------------------------------------------------------------------
// Context & Artifacts Inspector Drawer
// ---------------------------------------------------------------------------

async function openContextDrawer(wsId, selectedFile = null) {
  const sameCtxTarget =
    state.openCtxWsId === wsId &&
    (selectedFile || null) === (state.ctxData?.selected_file || null);
  if (!sameCtxTarget) {
    state.ctxHtmlAllowScripts = false;
  }
  state.openCtxWsId = wsId;
  state.ctxMediaSeq++;
  const mediaSeq = state.ctxMediaSeq;
  revokeObjectUrlSafely(state.ctxMediaUrl);
  state.ctxMediaUrl = null;
  state.ctxMediaPath = selectedFile || null;
  state.ctxMediaLoading = false;
  state.ctxMediaError = null;
  const el = document.getElementById('context-drawer-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
  document.getElementById('ctx-drawer-title').textContent = `上下文与产物 · ${wsId}`;
  document.getElementById('ctx-drawer-sub').textContent = '正在加载工作区上下文与文件树...';
  const body = document.getElementById('ctx-drawer-body');
  if (body) body.innerHTML = '<div class="text-slate-400 text-center py-8">加载中...</div>';

  try {
    const [data, states] = await Promise.all([
      api.getWorkspaceContext(wsId, selectedFile),
      api.getWorkspaceStates(wsId).catch(() => []),
    ]);
    if (state.openCtxWsId !== wsId || state.ctxMediaSeq !== mediaSeq) return;
    state.ctxData = data;
    state.ctxStates = Array.isArray(states) ? states : [];
    const selPath = data?.selected_file || null;
    const selKind = selPath ? feDetectKind(selPath) : null;
    if (selPath && selKind === 'svg' && typeof data.selected_file_content === 'string') {
      const svgBlob = new Blob([data.selected_file_content], { type: 'image/svg+xml' });
      state.ctxMediaUrl = URL.createObjectURL(svgBlob);
      state.ctxMediaPath = selPath;
    } else if (selPath && (selKind === 'image' || (selKind === 'svg' && data.selected_file_content == null))) {
      state.ctxMediaLoading = true;
      state.ctxMediaPath = selPath;
      renderContextDrawer();
      api
        .fetchWorkspaceFileBlob(wsId, selPath, { scope: 'workspace', source: 'git' })
        .then(({ blob, contentType }) => {
          if (state.openCtxWsId !== wsId || state.ctxMediaSeq !== mediaSeq) return;
          const isSvg = selKind === 'svg' || /^image\/svg\+xml/i.test(contentType || '');
          const safeBlob = isSvg && blob.type !== 'image/svg+xml'
            ? new Blob([blob], { type: 'image/svg+xml' })
            : blob;
          revokeObjectUrlSafely(state.ctxMediaUrl);
          state.ctxMediaUrl = URL.createObjectURL(safeBlob);
          state.ctxMediaLoading = false;
          state.ctxMediaError = null;
          renderContextDrawer();
        })
        .catch(err => {
          if (state.openCtxWsId !== wsId || state.ctxMediaSeq !== mediaSeq) return;
          state.ctxMediaLoading = false;
          state.ctxMediaError = err?.message || '读取图像失败';
          renderContextDrawer();
        });
      return;
    }
    renderContextDrawer();
  } catch (err) {
    if (state.openCtxWsId !== wsId || state.ctxMediaSeq !== mediaSeq) return;
    if (body) body.innerHTML = `<div class="p-4 rounded-xl bg-rose-50 border border-rose-200 text-rose-700">${esc(err.message)}</div>`;
  }
}

function closeContextDrawer() {
  state.ctxMediaSeq++;
  revokeObjectUrlSafely(state.ctxMediaUrl);
  state.ctxMediaUrl = null;
  state.ctxMediaPath = null;
  state.ctxMediaLoading = false;
  state.ctxMediaError = null;
  state.ctxHtmlAllowScripts = false;
  state.openCtxWsId = null;
  state.ctxData = null;
  state.ctxStates = null;
  const body = document.getElementById('ctx-drawer-body');
  if (body) body.innerHTML = '';
  const el = document.getElementById('context-drawer-backdrop');
  if (el) {
    el.classList.add('hidden');
    el.classList.remove('flex');
  }
}

function renderContextDrawer() {
  const data = state.ctxData;
  const body = document.getElementById('ctx-drawer-body');
  if (!data || !body) return;
  document.getElementById('ctx-drawer-sub').textContent = `提交 ${data.commit_sha ? data.commit_sha.slice(0, 10) : '--'} · 修订 v${data.context_revision}`;

  const outcomesEntries = Object.entries(data.outcomes || {});
  const files = data.files || [];
  const ws =
    state.workspaces.find(w => w.workspace_id === data.workspace_id) ||
    state.allWorkspaces.find(w => w.workspace_id === data.workspace_id);
  const isBuiltinGit = !ws || (ws.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED';
  const canEditCtx = Boolean(
    isBuiltinGit && (!ws || (!ws.assigned_node_id && ws.status !== 'MIGRATING'))
  );
  const selectedIsSystem =
    data.selected_file === '.gitignore' || (data.selected_file || '').startsWith('.taskflow/');

  const rp = ws?.retention_policy || { mode: 'CONTEXT_ONLY' };
  const retLabel = rp.mode === 'GOAL_DECLARED_FILES' ? '白名单保留' : '仅保留上下文';
  const latestState = Array.isArray(state.ctxStates) && state.ctxStates.length ? state.ctxStates[0] : null;
  const ctxJsonText = data.context_json ? JSON.stringify(data.context_json, null, 2) : '';

  body.innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="font-bold text-slate-800">保留策略与清理概况</span>
        <span class="px-2 py-0.5 rounded-full border border-slate-200 bg-white text-[11px] font-semibold text-slate-700">${esc(retLabel)}</span>
      </div>
      <div class="grid grid-cols-2 sm:grid-cols-3 gap-2.5 text-[11px]">
        <div><div class="text-slate-500">磁盘配额</div><div class="font-semibold text-slate-900">${ws?.disk_quota_mb ?? '--'} MB</div></div>
        <div><div class="text-slate-500">已清理临时文件</div><div class="font-semibold text-slate-900">${latestState?.purged_ephemeral_count ?? 0} 个</div></div>
        <div><div class="text-slate-500">检查点提交</div><div class="flex items-center gap-1 font-mono font-semibold text-slate-900"><span class="truncate">${esc((data.commit_sha || '--').slice(0, 12))}</span>${data.commit_sha ? `<button type="button" data-action="copy-text" data-copy="${esc(data.commit_sha)}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-white text-[10px]">复制</button>` : ''}</div></div>
      </div>
      ${rp.mode === 'GOAL_DECLARED_FILES' ? `
        <div class="text-[11px] space-y-1 pt-1 border-t border-slate-200/80">
          <div><span class="text-slate-500">白名单规则：</span><span class="font-mono text-slate-800">${esc((rp.allow_globs || []).join(', ') || '无')}</span></div>
          <div><span class="text-slate-500">排除规则：</span><span class="font-mono text-slate-800">${esc((rp.deny_globs || []).join(', ') || '无')}</span></div>
        </div>
      ` : ''}
    </div>

    ${ws ? `
      <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
        <div class="font-bold text-slate-800">三目录架构分配详情</div>
        <div class="grid grid-cols-1 gap-2 text-[11px]">
          <div class="p-2 rounded-lg bg-white border border-slate-200">
            <div class="font-semibold text-slate-900">1. 工作目录 (TASKFLOW_WORKSPACE_DIR · 可在线编辑)</div>
            <div class="badge-mono text-slate-600 mt-0.5 break-all">workspaces/${esc(ws.work_dir || ws.workspace_id)} · 交付目录 artifacts/ · 跨节点检查点迁移</div>
          </div>
          <div class="p-2 rounded-lg bg-white border border-slate-200">
            <div class="font-semibold text-slate-900">2. 临时目录 (TASKFLOW_TMP_DIR · 不迁移)</div>
            <div class="badge-mono text-slate-600 mt-0.5 break-all">workspaces/${esc(ws.work_dir || ws.workspace_id)}/tmp · 节点本地隔离</div>
          </div>
          <div class="p-2 rounded-lg bg-white border border-slate-200">
            <div class="font-semibold text-slate-900">3. 中间数据目录 (TASKFLOW_DATA_DIR · 独立 Git · 只读)</div>
            ${ws.process_data_store?.enabled ? `
              <div class="badge-mono text-slate-600 mt-0.5 break-all">节点路径：${esc(ws.active_data_dir || '调度后分配 (data_roots)')}</div>
              <div class="badge-mono text-slate-500 mt-0.5 break-all">远端仓库：${esc(ws.process_data_store.git_repo_url)} · 分支 ${esc(ws.data_repo_branch || ws.process_data_store.work_branch || ws.process_data_store.base_ref)} · 提交 ${esc((ws.data_repo_head_sha || '--').slice(0, 10))}</div>
            ` : '<div class="text-slate-400 mt-0.5">未启用独立中间数据目录</div>'}
          </div>
        </div>
      </div>
    ` : ''}

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="flex items-center justify-between gap-2">
        <span class="font-bold text-slate-800">工作区权威上下文 (.taskflow/context.json)</span>
        ${ctxJsonText ? `<button type="button" data-action="copy-text" data-copy="${esc(ctxJsonText)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100 text-[11px]">复制</button>` : ''}
      </div>
      <pre class="bg-slate-900 text-slate-100 p-3 rounded-lg font-mono text-[11px] overflow-x-auto max-h-60">${esc(ctxJsonText || '尚无提交的 context.json')}</pre>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="font-bold text-slate-800">结构化产物摘要 (.taskflow/outcomes/*.json · ${outcomesEntries.length} 份)</div>
      ${outcomesEntries.map(([name, val]) => {
        const pretty = JSON.stringify(val, null, 2);
        return `
          <div class="p-2.5 rounded-lg bg-white border border-slate-200 space-y-1">
            <div class="flex items-center justify-between gap-2">
              <span class="badge-mono font-semibold text-indigo-700">${esc(name)}</span>
              <button type="button" data-action="copy-text" data-copy="${esc(pretty)}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-slate-50 hover:bg-slate-100 text-[10px]">复制</button>
            </div>
            <pre class="text-[11px] font-mono text-slate-700 overflow-x-auto">${esc(pretty)}</pre>
          </div>
        `;
      }).join('') || '<div class="text-slate-400">暂无结构化产物记录</div>'}
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="font-bold text-slate-800">提交树留存文件清单 (${files.length} 个文件 · 点击预览)</div>
        ${
          canEditCtx
            ? `<div>
                 <input id="ctx-add-md-input" type="file" accept=".md,.markdown,text/markdown" multiple class="hidden" />
                 <button type="button" id="ctx-add-md-btn" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold hover:bg-indigo-100">+ 补充文档</button>
               </div>`
            : `<span class="text-[11px] text-slate-400">${isBuiltinGit ? '已绑定节点，解绑后可补充文档' : '外部仓库模式'}</span>`
        }
      </div>
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-1.5 max-h-52 overflow-y-auto">
        ${files.map(f => `
          <button type="button" data-action="preview-ctx-file" data-ws-id="${esc(data.workspace_id)}" data-file="${esc(f.path)}" class="px-2.5 py-1.5 rounded-lg border text-left flex items-center justify-between gap-2 ${data.selected_file === f.path ? 'border-indigo-400 bg-indigo-50 text-indigo-800' : 'border-slate-200 bg-white hover:bg-slate-50'}">
            <span class="inline-flex items-center gap-1.5 min-w-0">${feFileIcon({ isDir: false, path: f.path })}<span class="badge-mono truncate">${esc(f.path)}</span></span>
            <span class="text-[10px] text-slate-400 shrink-0">${esc(formatBytes(f.size_bytes))}</span>
          </button>
        `).join('') || '<div class="text-slate-400 col-span-full">该提交树为空</div>'}
      </div>
      ${data.selected_file ? (() => {
        const selPath = data.selected_file;
        const selKind = feDetectKind(selPath);
        const selHasText = typeof data.selected_file_content === 'string';
        const allowCopyText = selHasText && selKind !== 'image' && selKind !== 'binary';
        const showRenderSwitch =
          (selKind === 'markdown' || selKind === 'html' || selKind === 'svg') &&
          (selHasText || (selKind === 'svg' && state.ctxMediaUrl));
        const isRendered = state.ctxViewMode !== 'raw';
        const ctxHtmlBytes =
          selKind === 'html' && selHasText ? measureUtf8Bytes(data.selected_file_content) : 0;
        const ctxHtmlTooLarge = ctxHtmlBytes > MAX_RICH_PREVIEW_BLOB_BYTES;
        let previewBlock = `<pre class="bg-slate-900 text-slate-100 p-3 rounded-lg font-mono text-[11px] overflow-x-auto max-h-72">${esc(data.selected_file_content ?? '(无法以 UTF-8 预览或文件为空)')}</pre>`;

        if (selKind === 'image' || (selKind === 'svg' && isRendered && (state.ctxMediaLoading || state.ctxMediaError || (state.ctxMediaUrl && state.ctxMediaPath === selPath)))) {
          if (state.ctxMediaLoading) {
            previewBlock = '<div class="p-6 rounded-lg border border-slate-200 bg-white text-center text-slate-400">正在加载图片预览...</div>';
          } else if (state.ctxMediaError) {
            previewBlock = `<div class="p-4 rounded-lg border border-rose-200 bg-rose-50 text-rose-700">图片加载失败：${esc(state.ctxMediaError)}</div>`;
          } else if (state.ctxMediaUrl && state.ctxMediaPath === selPath) {
            previewBlock = `<div class="fe-media-canvas p-4 rounded-lg border border-slate-200 flex items-center justify-center max-h-80 overflow-auto"><img src="${state.ctxMediaUrl}" alt="${esc(selPath)}" data-is-svg="${selKind === 'svg' ? '1' : '0'}" class="max-w-full max-h-72 object-contain" /></div>`;
          }
        } else if (selKind === 'markdown' && selHasText && isRendered) {
          previewBlock = `<div id="ctx-md-rendered" class="fe-md-view p-4 rounded-lg border border-slate-200 bg-white max-h-80 overflow-y-auto">${feRenderMarkdownSafe(data.selected_file_content, {
            wsId: data.workspace_id,
            scope: 'workspace',
            baseDir: feParentDir(selPath),
            workDir: ws?.work_dir || data.workspace_id,
            activeDataDir: ws?.active_data_dir || '',
            source: 'git',
            allowRelativeLinks: true,
          })}</div>`;
        } else if (selKind === 'html' && selHasText && isRendered) {
          if (ctxHtmlTooLarge) {
            previewBlock = `<div class="p-4 rounded-lg border border-amber-200 bg-amber-50 text-amber-900 space-y-1"><div class="font-bold">HTML 体积过大 (${esc(formatBytes(ctxHtmlBytes))})，超过在线完整渲染上限 (5 MB)</div><div class="text-[11px]">请切换「源码」或点击「大窗预览 / 文件浏览」查看。</div></div>`;
          } else {
            const ctxLocalInfo = inspectHtmlLocalReferences(data.selected_file_content, feParentDir(selPath));
            let ctxAssetHint = '';
            if (!state.ctxHtmlAllowScripts && ctxLocalInfo.localScripts.length > 0) {
              ctxAssetHint = `<div class="px-2.5 py-1 rounded border border-amber-200 bg-amber-50 text-amber-900 text-[10px]">检测到本地脚本（${esc(formatHtmlLocalRefSummary(ctxLocalInfo.localScripts))}），勾选「沙箱允许脚本」可内联执行本地脚本。</div>`;
            } else if (state.ctxHtmlAllowScripts && ctxLocalInfo.localModules.length > 0) {
              ctxAssetHint = `<div class="px-2.5 py-1 rounded border border-slate-200 bg-slate-50 text-slate-600 text-[10px]">已跳过 ES 模块脚本（${esc(formatHtmlLocalRefSummary(ctxLocalInfo.localModules))}），仅展示静态布局与样式。</div>`;
            }
            previewBlock = `<div class="space-y-1.5"><div class="flex items-center justify-between text-[10px] text-slate-500"><label class="inline-flex items-center gap-1 cursor-pointer"><input id="ctx-html-scripts-chk" type="checkbox" ${state.ctxHtmlAllowScripts ? 'checked' : ''} /> 沙箱允许脚本</label><span>sandbox=&quot;${state.ctxHtmlAllowScripts ? 'allow-scripts' : ''}&quot; · 隔离同源</span></div>${ctxAssetHint}<div class="fe-html-frame-wrap"><iframe id="ctx-html-iframe" class="w-full h-72 border border-slate-200 rounded bg-white" sandbox="${state.ctxHtmlAllowScripts ? 'allow-scripts' : ''}" referrerpolicy="no-referrer" title="上下文 HTML 沙箱预览"></iframe></div></div>`;
          }
        }

        return `
          <div class="pt-2 space-y-1.5">
            <div class="flex flex-wrap items-center justify-between gap-2">
              <div class="flex items-center gap-2 min-w-0">
                <div class="badge-mono font-semibold text-slate-800 truncate">文件预览：${esc(selPath)}</div>
                ${showRenderSwitch ? `
                  <div class="inline-flex p-0.5 rounded-lg bg-slate-200/80 border border-slate-200 gap-0.5 text-[10px]">
                    <button type="button" data-ctx-view="rendered" class="seg-pill${isRendered ? ' active' : ''} px-2 py-0.5 rounded font-semibold">渲染预览</button>
                    <button type="button" data-ctx-view="raw" class="seg-pill${!isRendered ? ' active' : ''} px-2 py-0.5 rounded font-semibold text-slate-600">源码</button>
                  </div>
                ` : ''}
              </div>
              <div class="flex items-center gap-1.5">
                <button type="button" data-action="ctx-open-quick-preview" data-ws-id="${esc(data.workspace_id)}" data-file="${esc(selPath)}" class="px-2 py-0.5 rounded border border-indigo-200 bg-white text-indigo-700 hover:bg-indigo-50 text-[11px] font-medium">大窗预览</button>
                ${allowCopyText ? `<button type="button" data-action="copy-text" data-copy="${esc(data.selected_file_content)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100 text-[11px]">复制</button>` : ''}
                ${
                  canEditCtx && !selectedIsSystem
                    ? `<button type="button" data-action="del-ctx-file" data-ws-id="${esc(data.workspace_id)}" data-file="${esc(selPath)}" class="px-2 py-0.5 rounded border border-rose-200 text-rose-600 text-[11px] hover:bg-rose-50">移除此文档</button>`
                    : ''
                }
              </div>
            </div>
            ${previewBlock}
          </div>
        `;
      })() : ''}
    </div>
  `;

  if (
    data.selected_file &&
    feDetectKind(data.selected_file) === 'html' &&
    state.ctxViewMode !== 'raw' &&
    typeof data.selected_file_content === 'string' &&
    measureUtf8Bytes(data.selected_file_content) <= MAX_RICH_PREVIEW_BLOB_BYTES
  ) {
    applySandboxedHtmlIframe(
      document.getElementById('ctx-html-iframe'),
      data.selected_file_content,
      state.ctxHtmlAllowScripts,
      {
        wsId: data.workspace_id,
        scope: 'workspace',
        filePath: data.selected_file,
        source: 'git',
        cacheVariant: data.commit_sha || '',
      }
    );
  }
  const ctxImg = body.querySelector('.fe-media-canvas img');
  if (ctxImg) {
    const syncCtxSvg = () => {
      if (ctxImg.getAttribute('data-is-svg') === '1' && ctxImg.naturalWidth === 0) {
        ctxImg.classList.add('svg-no-intrinsic-size');
      }
    };
    ctxImg.addEventListener('load', syncCtxSvg);
    ctxImg.addEventListener('error', () => {
      const wrap = ctxImg.parentElement;
      if (wrap) wrap.innerHTML = '<div class="text-rose-600 font-medium text-center m-auto">⚠ 图像解码或加载失败</div>';
    });
    if (ctxImg.complete && (ctxImg.naturalWidth > 0 || ctxImg.getAttribute('data-is-svg') === '1')) {
      syncCtxSvg();
    }
  }
  if (data.selected_file && feDetectKind(data.selected_file) === 'markdown' && state.ctxViewMode !== 'raw') {
    hydrateWorkspaceInlineImages(document.getElementById('ctx-md-rendered'));
  }
  body.querySelectorAll('[data-ctx-view]').forEach(btn => {
    btn.addEventListener('click', () => {
      state.ctxViewMode = btn.getAttribute('data-ctx-view') || 'rendered';
      renderContextDrawer();
    });
  });
  body.querySelector('#ctx-html-scripts-chk')?.addEventListener('change', e => {
    state.ctxHtmlAllowScripts = Boolean(e.target.checked);
    renderContextDrawer();
  });

  body.querySelector('#ctx-add-md-btn')?.addEventListener('click', () => {
    body.querySelector('#ctx-add-md-input')?.click();
  });
  body.querySelector('#ctx-add-md-input')?.addEventListener('change', async e => {
    const valid = validateMdUploadFiles(e.target.files);
    e.target.value = '';
    if (!valid) return;
    try {
      const entries = [];
      for (const f of valid) {
        entries.push({ path: `docs/${f.name}`, content: await f.text() });
      }
      state.ctxData = await api.upsertWorkspaceContextFiles(data.workspace_id, entries);
      renderContextDrawer();
      toast(`已补充 ${entries.length} 份文档`);
      if (state.openWsId === data.workspace_id) openWsDetail(data.workspace_id);
      refreshData();
    } catch (err) {
      toast(err.message, true);
    }
  });
}

// ---------------------------------------------------------------------------
// Preserved Cluster Update Strip, Node Topology, Host Drawer, Update Drawer
// ---------------------------------------------------------------------------

function resolveIncludePrereleases() {
  if (typeof state.includePrereleases === 'boolean') {
    return state.includePrereleases;
  }
  return Boolean(state.updateStatus?.control_version?.includes('-'));
}

function renderUpdateStrip() {
  const el = document.getElementById('cluster-update-strip');
  if (!el) return;
  const us = state.updateStatus;
  if (us?.control_version) {
    const sbVer = document.getElementById('sidebar-console-version');
    const latest = us?.latest_release?.version || '';
    const hasUpdate = Boolean(latest && latest !== us.control_version);
    if (sbVer) {
      sbVer.textContent = `v${String(us.control_version).replace(/^v/i, '')}${hasUpdate ? ' · 有更新' : ''} ⓘ`;
    }
  }
  if (!us) {
    el.innerHTML = `
      <div class="flex flex-wrap items-center justify-between gap-3 text-xs">
        <div class="flex items-center gap-2 text-slate-600">
          <span class="font-semibold text-slate-900">版本与升级</span>
          <span class="text-slate-400">正在同步版本信息...</span>
        </div>
        <button data-action="check-updates" type="button" class="px-3 py-1.5 rounded-lg border border-slate-200 hover:bg-slate-50 font-medium">检查更新</button>
      </div>
    `;
    return;
  }

  const includePre = resolveIncludePrereleases();
  const latest = us.latest_release;
  const latestLabel = latest
    ? `<span class="badge-mono font-semibold text-indigo-700">v${esc(latest.version)}</span>${latest.prerelease ? ' <span class="px-1.5 py-0.5 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">预发布</span>' : ''}`
    : '<span class="text-slate-400">暂未获取最新版本</span>';
  const idleUpgradeable = (us.nodes || []).filter(n => n.update_available && n.can_upgrade && !n.active_job);
  const outdatedTotal = (us.nodes || []).filter(n => n.update_available).length;
  const legacyNodes = (us.nodes || []).filter(n => !n.current_version);
  const ctrlActive = us.control_active_job;
  const ctrlJobMeta = ctrlActive
    ? (UPDATE_JOB_META[ctrlActive.status] || { label: ctrlActive.status, cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' })
    : null;
  const canUpgradeCtrl = Boolean(us.control_update_available && us.control_active_migrations === 0 && !ctrlActive);
  const ctrlBtnTitle = !us.control_update_available
    ? '控制面已是最新版本'
    : us.control_active_migrations > 0
      ? `仍有 ${us.control_active_migrations} 个进行中的迁移工单，请稍后升级`
      : ctrlActive
        ? `升级任务 ${ctrlActive.job_id} 进行中`
        : '备份数据并升级控制面';

  let clusterNodeSummaryBadge = '';
  if (outdatedTotal > 0) {
    clusterNodeSummaryBadge = `<span class="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">待升级节点 ${outdatedTotal} 台（可原地升级 ${idleUpgradeable.length} 台）</span>`;
  } else if (legacyNodes.length > 0) {
    clusterNodeSummaryBadge = `<span class="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">含 ${legacyNodes.length} 台旧版节点需手动升级</span>`;
  } else if (latest) {
    clusterNodeSummaryBadge = '<span class="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[11px]">全部节点已是最新</span>';
  }

  el.innerHTML = `
    <div class="flex flex-wrap items-center justify-between gap-3">
      <div class="flex flex-wrap items-center gap-2.5 text-xs">
        <span class="font-bold text-slate-900">版本与升级</span>
        <span class="px-2 py-0.5 rounded-lg bg-slate-100 text-slate-700 border border-slate-200 badge-mono">
          控制面 v${esc(us.control_version)} (${esc(us.control_platform)})
        </span>
        ${hostingBadgeHtml(us.control_hosting_mode)}
        ${ctrlJobMeta ? `<span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${ctrlJobMeta.cls}">控制面：${esc(ctrlJobMeta.label)}</span>` : ''}
        <span class="text-slate-300">|</span>
        <span class="text-slate-600">最新版本：${latestLabel}</span>
        ${clusterNodeSummaryBadge}
        ${us.last_checked_at ? `<span class="text-[11px] text-slate-400">检查于 ${formatTimeHtml(us.last_checked_at)}</span>` : ''}
      </div>
      <div class="flex flex-wrap items-center gap-2 text-xs">
        <label class="inline-flex items-center gap-1.5 px-2.5 py-1.5 rounded-lg border border-slate-200 bg-slate-50 text-slate-700 cursor-pointer select-none">
          <input id="update-prerelease-toggle" data-action="toggle-prerelease" type="checkbox" ${includePre ? 'checked' : ''} class="rounded border-slate-300 text-indigo-600 focus:ring-indigo-500" />
          <span>含预发布</span>
        </label>
        <button data-action="check-updates" type="button" ${state.checkingUpdates ? 'disabled' : ''} class="px-3 py-1.5 rounded-lg border border-slate-200 hover:bg-slate-50 font-medium disabled:opacity-50">
          ${state.checkingUpdates ? '检查中...' : '检查更新'}
        </button>
        <button data-action="upgrade-control" type="button" ${canUpgradeCtrl ? '' : 'disabled'} title="${esc(ctrlBtnTitle)}" class="px-3 py-1.5 rounded-lg font-medium ${canUpgradeCtrl ? 'bg-indigo-600 text-white hover:bg-indigo-700' : 'bg-slate-100 text-slate-400 border border-slate-200 cursor-not-allowed'}">
          ${us.control_update_available && latest ? `升级控制面 -> v${esc(latest.version)}` : '控制面已最新'}
        </button>
        <button data-action="upgrade-idle-nodes" type="button" ${idleUpgradeable.length > 0 ? '' : 'disabled'} class="px-3 py-1.5 rounded-lg font-medium ${idleUpgradeable.length > 0 ? 'bg-emerald-600 text-white hover:bg-emerald-700' : 'bg-slate-100 text-slate-400 border border-slate-200 cursor-not-allowed'}">
          批量升级节点 (${idleUpgradeable.length})
        </button>
        <button data-action="open-update-drawer" type="button" class="px-3 py-1.5 rounded-lg border border-slate-200 hover:bg-slate-50 font-medium">
          升级记录 (${(us.recent_jobs || []).length})
        </button>
      </div>
    </div>
  `;
}

function renderTopology() {
  const poolWorkspaces = state.allWorkspaces.filter(w => !w.assigned_node_id && w.status !== 'COMPLETED');
  document.getElementById('pool-count').textContent = `${poolWorkspaces.length} 个工作区`;
  document.getElementById('pending-pool-grid').innerHTML = poolWorkspaces.map(w => `
    <div draggable="true" data-drag-workspace="${esc(w.workspace_id)}" class="p-3 rounded-xl border border-amber-200 bg-amber-50/50 cursor-grab space-y-1 text-xs">
      <div class="flex items-center justify-between">
        <span class="badge-mono font-bold text-amber-800">${esc(w.workspace_id)}</span>
        <span class="px-1.5 py-0.5 rounded bg-white border border-amber-200">${esc(w.priority)} · ${w.required_slots} 槽位</span>
      </div>
      <div class="font-semibold text-slate-900 truncate">${esc(w.name)}</div>
      <div class="flex items-center justify-between pt-1">
        <span class="text-[11px] text-slate-500 truncate">${esc((w.affinity_tags || []).join(', ') || '通用标签')}</span>
        <button type="button" data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-indigo-600 text-white shrink-0">派发</button>
      </div>
    </div>
  `).join('') || '<div class="col-span-full text-xs text-slate-400 py-3 text-center border border-dashed rounded-xl">暂无待调度工作区</div>';

  const updateNodeMap = new Map((state.updateStatus?.nodes || []).map(u => [u.node_id, u]));
  const latestVersion = state.updateStatus?.latest_release?.version || null;

  document.getElementById('nodes-grid').innerHTML = state.nodes.map(n => {
    const hosted = state.allWorkspaces.filter(w => w.assigned_node_id === n.node_id);
    const slotPct = Math.min(100, Math.round((n.used_slots / Math.max(1, n.max_slots)) * 100));
    const diskPct = Math.min(100, Math.round((n.disk_used_mb / Math.max(1, n.disk_total_mb)) * 100));
    const adm = ADMIN_META[n.admin_status] || { label: n.admin_status, cls: 'bg-slate-100' };
    const hlth = HEALTH_META[n.health_status] || { label: n.health_status, cls: 'bg-slate-100' };
    const hi = n.host_info || {};
    const disks = Array.isArray(hi.disks) ? hi.disks : [];
    const wsDisk = disks.find(d => d.is_workspace) || disks[0] || null;
    const diskLabel = wsDisk?.name ? `磁盘 (${wsDisk.name})` : '磁盘';
    const diskTitle = disks.length
      ? disks.map(d => `${d.name || d.mount_point}${d.is_workspace ? ' [工作区]' : ''}: ${formatDiskMb(d.used_mb)} / ${formatDiskMb(d.total_mb)}`).join('\n')
      : `${formatDiskMb(n.disk_used_mb)} / ${formatDiskMb(n.disk_total_mb)}`;
    const osLabel = hi.os_name || hi.os_family || '系统待上报';
    const cpuArch = hi.cpu_cores ? `${hi.cpu_cores} 核 · ${hi.arch || '--'}` : (hi.arch || '架构待上报');
    const memTotal = formatMemoryMb(hi.mem_total_mb);
    const primaryIp = Array.isArray(hi.ip_addresses) && hi.ip_addresses.length ? hi.ip_addresses[0] : '';
    const upd = updateNodeMap.get(n.node_id);
    const hostingMode = upd?.hosting_mode || hi.hosting_mode || 'MANUAL';
    const currentVer = upd?.current_version || hi.agent_version || '';
    const updJob = upd?.active_job || null;
    const updJobMeta = updJob
      ? (UPDATE_JOB_META[updJob.status] || { label: updJob.status, cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' })
      : null;
    const hostedCnt = upd ? (upd.hosted_workspace_count ?? upd.hosted_task_count ?? hosted.length) : hosted.length;
    const busyCnt = upd ? (upd.busy_task_count ?? n.busy_workspace_count ?? 0) : (n.busy_workspace_count ?? 0);
    const idleCnt = Math.max(0, hostedCnt - busyCnt);
    const supportsInplace = Boolean(hi.supports_idle_inplace_upgrade);
    const needsLegacyDrain = !supportsInplace && hostedCnt > 0;

    let upgradeControlHtml = '';
    if (updJobMeta) {
      upgradeControlHtml = `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${updJobMeta.cls}">${esc(updJobMeta.label)} (${esc(updJob.job_id)})</span>`;
    } else if (upd?.update_available && latestVersion) {
      if (upd.can_upgrade) {
        const upgradeTitle = idleCnt > 0
          ? `当前无执行中任务（含 ${idleCnt} 个空闲工作区），升级将静默重启并自动恢复`
          : '节点当前空闲，可直接升级';
        upgradeControlHtml = `<button data-action="upgrade-node" data-id="${esc(n.node_id)}" type="button" title="${esc(upgradeTitle)}" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 text-[11px] font-medium">升级 -> v${esc(latestVersion)}${idleCnt > 0 ? ` (含 ${idleCnt} 空闲)` : ''}</button>`;
      } else {
        const reason = upd.block_reason || (busyCnt > 0
          ? `仍有 ${busyCnt} 个运行中工作区，请等待完成或先排空`
          : needsLegacyDrain
            ? `旧版客户端托管了 ${hostedCnt} 个工作区，首次升级需先排空`
            : '当前不可升级');
        const disabledLabel = busyCnt > 0
          ? `运行中暂不可升 (${busyCnt})`
          : needsLegacyDrain
            ? `需先排空 (${hostedCnt})`
            : '暂不可升级';
        upgradeControlHtml = `
          <button disabled type="button" title="${esc(reason)}" class="px-2.5 py-1 rounded-lg bg-slate-100 text-slate-400 border border-slate-200 text-[11px] cursor-not-allowed">
            ${disabledLabel}
          </button>
          ${n.admin_status !== 'DRAINING' && (busyCnt > 0 || needsLegacyDrain) ? `<button data-action="drain-node" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg border border-amber-300 bg-amber-50 text-amber-700 hover:bg-amber-100 text-[11px] font-medium">置为排空</button>` : ''}
        `;
      }
    } else if (latestVersion && currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">已是最新</span>';
    } else if (!currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">未上报版本</span>';
    }

    return `
      <div data-drop-node="${esc(n.node_id)}" class="node-dropzone bg-white rounded-2xl p-4 border-2 border-slate-200 shadow-sm space-y-3 flex flex-col">
        <div class="flex flex-wrap items-start justify-between gap-2">
          <div class="min-w-0">
            <div class="flex flex-wrap items-center gap-1.5">
              <span class="font-bold text-slate-900 text-sm">${esc(n.name)}</span>
              <span class="badge-mono text-xs text-slate-500">(${esc(n.node_id)})</span>
              <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${adm.cls}">${adm.label}</span>
              <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${hlth.cls}">${hlth.label}</span>
              <span class="px-1.5 py-0.5 rounded border text-[10px] ${supportsInplace ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-slate-100 text-slate-600 border-slate-200'}">${supportsInplace ? '支持原地升级' : '需排空升级'}</span>
            </div>
            <div class="badge-mono text-[11px] text-slate-500 mt-0.5 truncate">${esc(n.endpoint)} · ${esc(n.zone)} · 心跳 ${formatTimeHtml(n.last_heartbeat_at)}</div>
            <div class="flex flex-wrap gap-1 mt-1.5">
              ${(n.capability_tags || []).map(tag => {
                const isAcp = String(tag).startsWith('acp:');
                return `<span class="px-1.5 py-0.5 rounded text-[10px] ${isAcp ? 'badge-mono bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold' : 'bg-slate-100 text-slate-600'}">${esc(tag)}</span>`;
              }).join('')}
            </div>
          </div>
          <div class="flex flex-wrap items-center gap-1.5 shrink-0">
            <button data-action="view-host" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg bg-blue-50 text-blue-700 border border-blue-200 hover:bg-blue-100 text-xs font-medium">节点详情</button>
            <select data-action="node-admin" data-id="${esc(n.node_id)}" class="text-xs border border-slate-200 rounded-lg px-2 py-1 bg-white">
              <option value="ONLINE" ${n.admin_status === 'ONLINE' ? 'selected' : ''}>在线</option>
              <option value="DRAINING" ${n.admin_status === 'DRAINING' ? 'selected' : ''}>排空中</option>
              <option value="OFFLINE" ${n.admin_status === 'OFFLINE' ? 'selected' : ''}>已下线</option>
            </select>
            <button data-action="del-node" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg border border-rose-200 text-rose-600 text-xs">注销</button>
          </div>
        </div>

        <!-- Hardware Summary Chips -->
        <div class="flex flex-wrap items-center gap-1.5 text-[11px] bg-slate-50 border border-slate-100 rounded-xl px-2.5 py-2">
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">${esc(osLabel)}</span>
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">${esc(cpuArch)}</span>
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">内存 ${esc(memTotal)}</span>
          ${primaryIp ? `<span class="badge-mono px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">${esc(primaryIp)}</span>` : ''}
          ${currentVer ? `<span class="badge-mono px-2 py-0.5 rounded bg-white border ${upd?.update_available ? 'border-amber-300 text-amber-700 bg-amber-50' : 'border-slate-200 text-slate-500'}">v${esc(currentVer)}${upd?.update_available && latestVersion ? ` -> v${esc(latestVersion)}` : ''}</span>` : ''}
          ${hostingBadgeHtml(hostingMode)}
          ${Array.isArray(hi.data_roots) && hi.data_roots.length ? `<span class="px-2 py-0.5 rounded bg-cyan-50 border border-cyan-200 text-cyan-800">${hi.data_roots.length} 个数据盘根</span>` : ''}
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-600">托管：运行 ${busyCnt} · 空闲 ${idleCnt}</span>
        </div>

        ${upgradeControlHtml ? `<div class="flex flex-wrap items-center justify-between gap-2 px-2.5 py-1.5 rounded-xl bg-slate-50 border border-slate-100 text-[11px]"><span class="text-slate-500">版本维护</span><div class="flex flex-wrap items-center gap-1.5">${upgradeControlHtml}</div></div>` : ''}

        <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-[11px]">
          <div class="p-2 rounded-lg bg-slate-50">
            <div class="flex justify-between"><span>槽位</span><span>${n.used_slots}/${n.max_slots}</span></div>
            <div class="w-full h-1.5 bg-slate-200 rounded-full mt-1"><div class="h-full bg-indigo-600 rounded-full" style="width:${slotPct}%"></div></div>
          </div>
          <div class="p-2 rounded-lg bg-slate-50">
            <div class="flex justify-between"><span>CPU</span><span>${n.cpu_usage_pct.toFixed(1)}%</span></div>
            <div class="w-full h-1.5 bg-slate-200 rounded-full mt-1"><div class="h-full bg-emerald-500 rounded-full" style="width:${Math.min(100, n.cpu_usage_pct)}%"></div></div>
          </div>
          <div class="p-2 rounded-lg bg-slate-50">
            <div class="flex justify-between"><span>内存</span><span>${n.mem_usage_pct.toFixed(1)}%</span></div>
            <div class="w-full h-1.5 bg-slate-200 rounded-full mt-1"><div class="h-full bg-amber-500 rounded-full" style="width:${Math.min(100, n.mem_usage_pct)}%"></div></div>
          </div>
          <div class="p-2 rounded-lg bg-slate-50" title="${esc(diskTitle)}">
            <div class="flex justify-between gap-1"><span class="truncate">${esc(diskLabel)}</span><span>${diskPct}%</span></div>
            <div class="w-full h-1.5 bg-slate-200 rounded-full mt-1"><div class="h-full ${diskBarColor(diskPct)} rounded-full" style="width:${diskPct}%"></div></div>
          </div>
        </div>

        ${disks.length > 1 ? `
          <div class="grid grid-cols-2 sm:grid-cols-3 gap-1.5 text-[10px]">
            ${disks.map(d => {
              const pct = Math.min(100, Math.round((d.used_mb / Math.max(1, d.total_mb)) * 100));
              const label = d.name || d.mount_point || '--';
              return `
                <div class="px-2 py-1.5 rounded-lg border ${d.is_workspace ? 'border-cyan-200 bg-cyan-50/50' : 'border-slate-200 bg-slate-50'}" title="${esc(d.mount_point || label)} (${esc(d.fs_type || '--')})">
                  <div class="flex items-center justify-between gap-1">
                    <span class="badge-mono font-semibold text-slate-800 truncate">${esc(label)}${d.is_workspace ? ' <span class="text-cyan-700 font-normal">[工作区]</span>' : ''}</span>
                    <span class="text-slate-500 shrink-0">${pct}%</span>
                  </div>
                  <div class="w-full h-1 bg-slate-200 rounded-full mt-1"><div class="h-full ${diskBarColor(pct)} rounded-full" style="width:${pct}%"></div></div>
                  <div class="text-slate-400 mt-0.5 truncate">${esc(formatDiskMb(d.used_mb))} / ${esc(formatDiskMb(d.total_mb))}</div>
                </div>
              `;
            }).join('')}
          </div>
        ` : ''}

        <div class="space-y-1.5 flex-1">
          ${hosted.map(w => `
            <div draggable="true" data-drag-workspace="${esc(w.workspace_id)}" class="p-2.5 rounded-xl border border-slate-200 bg-slate-50 flex items-center justify-between text-xs cursor-grab">
              <div class="truncate pr-2">
                <span class="badge-mono font-semibold text-indigo-700">${esc(w.workspace_id)}</span>
                <span class="font-medium ml-1">${esc(w.name)}</span>
                <span class="text-slate-400 ml-1">(Epoch ${w.current_epoch} · v${w.context_revision})</span>
              </div>
              <div class="flex gap-1 shrink-0">
                <button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded border border-emerald-200 bg-emerald-50 text-emerald-700">文件</button>
                <button type="button" data-action="open-detail" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white">编排</button>
                <button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-slate-900 text-white">控制台</button>
                <button type="button" data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 font-medium">迁移</button>
              </div>
            </div>
          `).join('') || '<div class="text-xs text-slate-400 py-4 text-center border border-dashed rounded-xl">拖拽工作区至此节点运行</div>'}
        </div>
      </div>
    `;
  }).join('') || '<div class="col-span-full bg-white p-8 rounded-2xl border text-center text-xs text-slate-400">暂无计算节点，请点击右上角「+ 接入节点」</div>';
}

function renderHostDrawer(nodeId) {
  const node = state.nodes.find(n => n.node_id === nodeId);
  if (!node) return;
  const hi = node.host_info || {};
  const adm = ADMIN_META[node.admin_status] || { label: node.admin_status, cls: 'bg-slate-100' };
  const hlth = HEALTH_META[node.health_status] || { label: node.health_status, cls: 'bg-slate-100' };

  document.getElementById('host-drawer-title').textContent = `${node.name} (${node.node_id})`;
  const stBadge = document.getElementById('host-drawer-status');
  stBadge.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${adm.cls}`;
  stBadge.textContent = `${adm.label} · ${hlth.label}`;
  document.getElementById('host-drawer-sub').textContent = `${hi.hostname || '主机名待上报'} · ${node.endpoint} · 区域 ${node.zone}`;

  const ips = Array.isArray(hi.ip_addresses) && hi.ip_addresses.length
    ? hi.ip_addresses.map(ip => `<span class="badge-mono px-2 py-0.5 rounded bg-white border border-slate-200">${esc(ip)}</span>`).join(' ')
    : '<span class="text-slate-400">暂未采集到非回环 IPv4 地址</span>';

  const isWinNode = String(hi.os_family || '').trim().toLowerCase() === 'windows';
  const isSystemdNode = String(hi.hosting_mode || '').trim().toUpperCase() === 'SYSTEMD';
  const uninstallCmd = buildNodeUninstallCommand({
    role: 'agent',
    source: 'intranet',
    osMode: isWinNode ? 'windows' : 'linux',
    controlUrl: defaultControlOrigin(),
    nodeId: node.node_id,
    deregister: true,
    purge: state.hostUninstallPurge,
    useSudo: isSystemdNode,
  });

  const supportsInplace = Boolean(hi.supports_idle_inplace_upgrade);
  const bodyEl = document.getElementById('host-drawer-body');
  if (!bodyEl) return;

  bodyEl.innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800 flex items-center justify-between gap-2">
        <span>基础标识与配置</span>
        <div class="flex items-center gap-2">
          <span class="badge-mono text-[11px] text-slate-500 font-normal">心跳 ${formatTimeHtml(node.last_heartbeat_at)}</span>
          ${!state.hostEditing ? `<button type="button" id="host-edit-btn" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 text-[11px] font-semibold">编辑节点</button>` : ''}
        </div>
      </div>
      ${state.hostEditing ? `
        <form id="host-edit-form" data-node-id="${esc(node.node_id)}" class="p-3 rounded-xl border border-indigo-200 bg-white space-y-2.5">
          <div class="grid grid-cols-1 sm:grid-cols-3 gap-2">
            <div>
              <label class="block text-[11px] font-medium text-slate-600 mb-1">节点名称</label>
              <input id="host-edit-name" value="${esc(node.name)}" required class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg text-xs" />
            </div>
            <div>
              <label class="block text-[11px] font-medium text-slate-600 mb-1">所属区域</label>
              <input id="host-edit-zone" value="${esc(node.zone || '')}" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg text-xs" />
            </div>
            <div>
              <label class="block text-[11px] font-medium text-slate-600 mb-1">最大并发槽位</label>
              <input id="host-edit-slots" type="number" min="1" max="256" value="${node.max_slots}" required class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg text-xs" />
            </div>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">能力标签（逗号分隔）</label>
            <input id="host-edit-tags" value="${esc((node.capability_tags || []).join(','))}" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg font-mono text-xs" />
          </div>
          <div class="flex justify-end gap-2">
            <button type="button" id="host-edit-cancel-btn" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white text-slate-600">取消</button>
            <button type="submit" class="px-3 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">保存设置</button>
          </div>
        </form>
      ` : `
        <div class="grid grid-cols-2 gap-3">
          <div><div class="text-[11px] text-slate-500">节点编号</div><div class="badge-mono font-semibold text-slate-900">${esc(node.node_id)}</div></div>
          <div><div class="text-[11px] text-slate-500">主机名称</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.hostname || '--')}</div></div>
          <div><div class="text-[11px] text-slate-500">通信地址</div><div class="badge-mono font-semibold text-slate-900 break-all">${esc(node.endpoint)}</div></div>
          <div><div class="text-[11px] text-slate-500">运行时长</div><div class="font-semibold text-slate-900">${esc(formatUptime(hi.boot_uptime_secs))}</div></div>
        </div>
      `}
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800 flex items-center justify-between">
        <span>操作系统与环境</span>
        <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-[11px]">${esc(hi.os_family || '--')}</span>
      </div>
      <div class="grid grid-cols-2 gap-3">
        <div><div class="text-[11px] text-slate-500">系统名称</div><div class="font-semibold text-slate-900">${esc(hi.os_name || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">系统版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.os_version || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">处理器架构</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.arch || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">Git 版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.git_version || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">客户端版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.agent_version ? `v${hi.agent_version}` : '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">升级能力</div><div class="mt-0.5"><span class="px-2 py-0.5 rounded border text-[10px] font-semibold ${supportsInplace ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-slate-100 text-slate-600 border-slate-200'}">${supportsInplace ? '支持原地升级' : '需排空升级'}</span></div></div>
        <div><div class="text-[11px] text-slate-500">托管方式</div><div class="mt-0.5">${hostingBadgeHtml(hi.hosting_mode)}</div></div>
        <div><div class="text-[11px] text-slate-500">上报序号</div><div class="badge-mono font-semibold text-slate-900">#${node.last_report_seq}</div></div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800">计算与存储资源</div>
      <div class="grid grid-cols-2 gap-3">
        <div class="col-span-2"><div class="text-[11px] text-slate-500">处理器型号</div><div class="font-semibold text-slate-900">${esc(hi.cpu_model || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">核数与负载</div><div class="font-semibold text-slate-900">${hi.cpu_cores || '--'} 核 (${node.cpu_usage_pct.toFixed(1)}%)</div></div>
        <div><div class="text-[11px] text-slate-500">内存与使用率</div><div class="font-semibold text-slate-900">${esc(formatMemoryMb(hi.mem_total_mb))} (${node.mem_usage_pct.toFixed(1)}%)</div></div>
        <div><div class="text-[11px] text-slate-500">工作区磁盘</div><div class="font-semibold text-slate-900">${esc(formatDiskMb(node.disk_used_mb))} / ${esc(formatDiskMb(node.disk_total_mb))}</div></div>
        <div><div class="text-[11px] text-slate-500">槽位分配（已用/预留/最大）</div><div class="font-semibold text-slate-900">${node.used_slots} / ${node.reserved_slots || 0} / ${node.max_slots}</div></div>
      </div>
      ${Array.isArray(hi.disks) && hi.disks.length > 0 ? `
        <div class="pt-2 border-t border-slate-200/80 space-y-1.5">
          <div class="text-[11px] text-slate-500 font-medium">磁盘分区明细 (${hi.disks.length} 个分区)</div>
          <div class="space-y-1.5">
            ${hi.disks.map(d => {
              const pct = Math.min(100, Math.round((d.used_mb / Math.max(1, d.total_mb)) * 100));
              const title = d.name && d.mount_point && d.name !== d.mount_point ? `${d.name} (${d.mount_point})` : (d.name || d.mount_point || '--');
              return `
                <div class="p-2 rounded-lg bg-white border border-slate-200 space-y-1">
                  <div class="flex items-center justify-between gap-2 text-[11px]">
                    <div class="flex items-center gap-1.5 min-w-0">
                      <span class="badge-mono font-semibold text-slate-800 truncate">${esc(title)}</span>
                      ${d.fs_type ? `<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-500 text-[10px]">${esc(d.fs_type)}</span>` : ''}
                      ${d.is_workspace ? '<span class="px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-700 border border-cyan-200 text-[10px]">工作区</span>' : ''}
                    </div>
                    <span class="badge-mono text-slate-700 shrink-0">${esc(formatDiskMb(d.used_mb))} / ${esc(formatDiskMb(d.total_mb))} (${pct}%)</span>
                  </div>
                  <div class="w-full h-1.5 bg-slate-200 rounded-full"><div class="h-full ${diskBarColor(pct)} rounded-full" style="width:${pct}%"></div></div>
                </div>
              `;
            }).join('')}
          </div>
        </div>
      ` : ''}
      ${Array.isArray(hi.data_roots) && hi.data_roots.length > 0 ? `
        <div class="pt-2 border-t border-slate-200/80 space-y-1.5">
          <div class="text-[11px] text-slate-500 font-medium">数据存储根目录池 data_roots (${hi.data_roots.length} 个根目录)</div>
          <div class="space-y-1.5">
            ${hi.data_roots.map(r => {
              const usedMb = Math.max(0, (r.total_mb || 0) - (r.available_mb || 0));
              const pct = r.total_mb > 0 ? Math.min(100, Math.round((usedMb / r.total_mb) * 100)) : 0;
              return `
                <div class="p-2 rounded-lg bg-white border border-slate-200 space-y-1">
                  <div class="flex items-center justify-between gap-2 text-[11px]">
                    <div class="flex items-center gap-1.5 min-w-0">
                      <span class="badge-mono font-semibold text-slate-900 truncate">${esc(r.path)}</span>
                      ${r.mount_point ? `<span class="badge-mono text-[10px] text-slate-500 shrink-0">(${esc(r.mount_point)})</span>` : ''}
                      <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-600 text-[10px] font-mono">优先级 ${r.priority}</span>
                      <span class="px-1.5 py-0.5 rounded border text-[10px] font-semibold ${r.writable ? 'bg-emerald-50 text-emerald-700 border-emerald-200' : 'bg-rose-50 text-rose-700 border-rose-200'}">${r.writable ? '可写' : '不可写'}</span>
                    </div>
                    <span class="badge-mono text-slate-700 shrink-0">可用 ${esc(formatDiskMb(r.available_mb))} / ${esc(formatDiskMb(r.total_mb))} · 托管 ${r.active_workspace_count || 0}</span>
                  </div>
                  <div class="w-full h-1.5 bg-slate-200 rounded-full"><div class="h-full ${diskBarColor(pct)} rounded-full" style="width:${pct}%"></div></div>
                  ${Array.isArray(r.tags) && r.tags.length ? `<div class="flex flex-wrap gap-1">${r.tags.map(t => `<span class="px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-800 border border-cyan-200 text-[10px] font-mono">${esc(t)}</span>`).join('')}</div>` : ''}
                </div>
              `;
            }).join('')}
          </div>
        </div>
      ` : `
        <div class="pt-2 border-t border-slate-200/80 text-[11px] text-slate-500">
          未配置专用 <code class="font-mono">data_roots</code> 存储池：若托管启用中间数据目录的工作区，将自动回落至节点默认数据根目录 <code class="font-mono">&lt;workspace_root&gt;/.workdata</code>。
        </div>
      `}
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="font-bold text-slate-800">网络地址与能力标签</div>
      <div>
        <div class="text-[11px] text-slate-500 mb-1">IPv4 地址列表</div>
        <div class="flex flex-wrap gap-1.5">${ips}</div>
      </div>
      <div>
        <div class="text-[11px] text-slate-500 mb-1">能力标签</div>
        <div class="flex flex-wrap gap-1.5">
          ${(node.capability_tags || []).map(t => `<span class="px-2 py-0.5 rounded bg-white border ${String(t).startsWith('acp:') ? 'border-indigo-200 bg-indigo-50 text-indigo-700 badge-mono font-semibold' : 'border-slate-200 text-slate-700'}">${esc(t)}</span>`).join('') || '<span class="text-slate-400">无标签</span>'}
        </div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="flex items-center justify-between">
        <span class="font-bold text-slate-800">已探测智能体配置</span>
        <span class="text-[11px] text-slate-500">来自节点探测</span>
      </div>
      ${Array.isArray(hi.agent_profiles) && hi.agent_profiles.length ? `
        <div class="border border-slate-200 rounded-lg overflow-hidden bg-white">
          <table class="w-full text-left text-[11px]">
            <thead class="bg-slate-100 text-slate-600 border-b border-slate-200">
              <tr><th class="py-1.5 px-2.5">配置名称</th><th class="py-1.5 px-2.5">版本与来源</th><th class="py-1.5 px-2.5">状态</th></tr>
            </thead>
            <tbody>
              ${hi.agent_profiles.map(p => `
                <tr class="border-b border-slate-100 last:border-b-0">
                  <td class="py-1.5 px-2.5">
                    <div class="badge-mono font-bold text-indigo-700">${esc(p.id)}</div>
                    <div class="text-[10px] text-slate-500">${esc(p.name || DRIVER_MODE_META[p.driver] || p.driver || 'ACP 智能体')}</div>
                  </td>
                  <td class="py-1.5 px-2.5 badge-mono text-slate-700">
                    <div>${esc(p.version ? `v${p.version}` : '--')}</div>
                    <div class="text-[10px] text-slate-400">${esc(p.source || '--')} · ${esc(p.default_permission_mode || 'AUTO_IN_WORKSPACE')}</div>
                  </td>
                  <td class="py-1.5 px-2.5">
                    ${p.available
                      ? '<span class="px-1.5 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 font-semibold text-[10px]">可用</span>'
                      : '<span class="px-1.5 py-0.5 rounded-full bg-rose-50 text-rose-700 border border-rose-200 font-semibold text-[10px]">不可用</span>'}
                  </td>
                </tr>
              `).join('')}
            </tbody>
          </table>
        </div>
      ` : '<div class="text-[11px] text-slate-400">当前节点尚未上报智能体配置</div>'}
    </div>

    <div class="p-3.5 rounded-xl border border-rose-200 bg-rose-50/40 space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="font-bold text-slate-800">节点卸载命令</span>
        <div class="flex items-center gap-3">
          <label class="flex items-center gap-1.5 text-[11px] text-rose-700 cursor-pointer">
            <input data-action="toggle-host-uninstall-purge" type="checkbox" ${state.hostUninstallPurge ? 'checked' : ''} class="rounded border-rose-300" />
            <span>清理配置与数据目录</span>
          </label>
          <button data-action="copy-host-uninstall" type="button" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-white text-rose-700 hover:bg-rose-50 text-[11px] font-semibold">复制卸载命令</button>
        </div>
      </div>
      <pre id="host-uninstall-cmd" class="bg-slate-900 text-slate-100 p-2.5 rounded-lg font-mono text-[11px] leading-relaxed overflow-x-auto whitespace-pre-wrap break-all">${esc(uninstallCmd)}</pre>
    </div>
  `;

  bodyEl.querySelector('#host-edit-btn')?.addEventListener('click', () => {
    state.hostEditing = true;
    renderHostDrawer(node.node_id);
  });
  bodyEl.querySelector('#host-edit-cancel-btn')?.addEventListener('click', () => {
    state.hostEditing = false;
    renderHostDrawer(node.node_id);
  });
  bodyEl.querySelector('#host-edit-form')?.addEventListener('submit', async ev => {
    ev.preventDefault();
    const name = bodyEl.querySelector('#host-edit-name')?.value.trim();
    const zone = bodyEl.querySelector('#host-edit-zone')?.value.trim();
    const maxSlots = Number(bodyEl.querySelector('#host-edit-slots')?.value || node.max_slots);
    const capabilityTags = splitCsv(bodyEl.querySelector('#host-edit-tags')?.value);
    if (!name || !Number.isFinite(maxSlots) || maxSlots < 1) {
      toast('请填写有效的节点名称与槽位数', true);
      return;
    }
    try {
      await api.patchNode(node.node_id, {
        name,
        ...(zone ? { zone } : {}),
        max_slots: maxSlots,
        capability_tags: capabilityTags,
      });
      state.hostEditing = false;
      toast(`已更新节点 ${node.node_id}`);
      await refreshData();
      renderHostDrawer(node.node_id);
    } catch (err) {
      toast(err.message, true);
    }
  });
}

function openHostDrawer(nodeId) {
  state.openHostNodeId = nodeId;
  state.hostEditing = false;
  renderHostDrawer(nodeId);
  const el = document.getElementById('host-drawer-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
}

function closeHostDrawer() {
  state.openHostNodeId = null;
  state.hostEditing = false;
  const el = document.getElementById('host-drawer-backdrop');
  if (el) {
    el.classList.add('hidden');
    el.classList.remove('flex');
  }
}

function openUpdateDrawer() {
  state.updateDrawerOpen = true;
  renderUpdateDrawer();
  const el = document.getElementById('update-jobs-drawer-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
}

function closeUpdateDrawer() {
  state.updateDrawerOpen = false;
  const el = document.getElementById('update-jobs-drawer-backdrop');
  if (el) {
    el.classList.add('hidden');
    el.classList.remove('flex');
  }
}

function renderUpdateDrawer() {
  const body = document.getElementById('update-drawer-body');
  if (!body) return;
  const us = state.updateStatus;
  if (!us) {
    body.innerHTML = '<div class="text-slate-400 text-center py-8">暂无版本状态数据</div>';
    return;
  }
  const latest = us.latest_release;
  const safeNotesUrl = latest?.notes_url && /^https?:\/\//i.test(latest.notes_url) ? latest.notes_url : '';
  const notesBody = latest?.notes_summary
    ? (typeof feRenderMarkdownSafe === 'function'
        ? `<div class="fe-md-view text-xs text-slate-700">${feRenderMarkdownSafe(latest.notes_summary)}</div>`
        : `<div class="text-slate-600 whitespace-pre-wrap">${esc(latest.notes_summary)}</div>`)
    : '<div class="text-slate-600">发布包校验就绪</div>';
  const releaseSha = latest?.package_sha256 || latest?.sha256 || '';
  const releaseCard = latest
    ? `
      <div class="p-3.5 rounded-xl border border-indigo-200 bg-indigo-50/50 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="font-bold text-slate-900">最新版本：${esc(latest.tag)} (v${esc(latest.version)})</div>
          <span class="text-[11px] text-slate-500">${formatTimeHtml(latest.published_at || us.last_checked_at)}</span>
        </div>
        ${notesBody}
        ${releaseSha ? `
          <div class="flex items-center justify-between gap-2 bg-white/80 border border-indigo-200 rounded-lg px-2.5 py-1 text-[11px]">
            <span class="truncate font-mono text-slate-600">SHA256: ${esc(releaseSha)}</span>
            <button type="button" data-action="copy-text" data-copy="${esc(releaseSha)}" class="shrink-0 px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-50 text-slate-700">复制校验值</button>
          </div>
        ` : ''}
        <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-500">
          <span>仓库：<span class="badge-mono">${esc(us.github_repo)}</span> · 最低控制面：<span class="badge-mono">v${esc(latest.min_compatible_control_version || '0.1.0')}</span></span>
          ${safeNotesUrl ? `<a href="${esc(safeNotesUrl)}" target="_blank" rel="noopener noreferrer" class="text-indigo-700 font-medium hover:underline">查看发布说明 ↗</a>` : ''}
        </div>
      </div>
    `
    : '<div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 text-slate-500">暂未获取到版本信息，请点击「检查更新」。</div>';

  const allJobs = us.recent_jobs || [];
  const filteredJobs = allJobs.filter(j => {
    if (state.updateRoleFilter !== 'all' && String(j.role || '').toLowerCase() !== state.updateRoleFilter) {
      return false;
    }
    if (state.updateStatusFilter === 'RUNNING') {
      return !['SUCCEEDED', 'FAILED', 'ROLLED_BACK'].includes(j.status);
    }
    if (state.updateStatusFilter !== 'all' && j.status !== state.updateStatusFilter) {
      return false;
    }
    return true;
  });

  const jobsHtml = filteredJobs.map(j => {
    const jm = UPDATE_JOB_META[j.status] || { label: j.status, cls: 'bg-slate-100 text-slate-700 border-slate-200' };
    const roleLabel = String(j.role || '').toLowerCase() === 'control' ? '控制面' : '节点';
    return `
      <div class="p-3 rounded-xl border border-slate-200 bg-white space-y-1.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5">
            <span class="badge-mono font-bold text-slate-800">${esc(j.job_id)}</span>
            <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px] font-semibold">${esc(roleLabel)}</span>
            <span class="badge-mono text-slate-700">${esc(j.target_id)}</span>
            ${hostingBadgeHtml(j.hosting_mode)}
          </div>
          <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${jm.cls}">${esc(jm.label)}</span>
        </div>
        <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-600">
          <span>版本：<span class="badge-mono">v${esc(j.from_version)} -> v${esc(j.to_version)}</span> (${esc(j.platform)})</span>
          <span class="badge-mono text-slate-400">${formatTimeHtml(j.started_at)}${j.finished_at ? ` -> ${formatTimeHtml(j.finished_at)}` : ''}</span>
        </div>
        ${j.package_sha256 ? `
          <div class="flex items-center justify-between gap-2 text-[11px] text-slate-500">
            <span class="truncate font-mono">SHA256: ${esc(j.package_sha256)}</span>
            <button type="button" data-action="copy-text" data-copy="${esc(j.package_sha256)}" class="shrink-0 px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[10px]">复制</button>
          </div>
        ` : ''}
        ${j.backup_path ? `<div class="text-[11px] text-slate-500 truncate">备份：<span class="badge-mono">${esc(j.backup_path)}</span></div>` : ''}
        ${j.error_detail ? `<div class="text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded-lg px-2 py-1">${esc(j.error_detail)}</div>` : ''}
      </div>
    `;
  }).join('') || '<div class="text-slate-400 text-center py-6 border border-dashed rounded-xl">暂无匹配的升级记录</div>';

  body.innerHTML = `
    ${releaseCard}
    <div class="space-y-2.5">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="font-bold text-slate-800">升级记录 (${filteredJobs.length}/${allJobs.length})</div>
        <div class="flex items-center gap-2 text-xs">
          <select id="upd-role-filter" class="px-2 py-1 border border-slate-200 rounded-lg bg-white">
            <option value="all" ${state.updateRoleFilter === 'all' ? 'selected' : ''}>全部角色</option>
            <option value="control" ${state.updateRoleFilter === 'control' ? 'selected' : ''}>控制面</option>
            <option value="node" ${state.updateRoleFilter === 'node' ? 'selected' : ''}>节点</option>
          </select>
          <select id="upd-status-filter" class="px-2 py-1 border border-slate-200 rounded-lg bg-white">
            <option value="all" ${state.updateStatusFilter === 'all' ? 'selected' : ''}>全部状态</option>
            <option value="SUCCEEDED" ${state.updateStatusFilter === 'SUCCEEDED' ? 'selected' : ''}>升级成功</option>
            <option value="RUNNING" ${state.updateStatusFilter === 'RUNNING' ? 'selected' : ''}>进行中</option>
            <option value="FAILED" ${state.updateStatusFilter === 'FAILED' ? 'selected' : ''}>失败</option>
          </select>
        </div>
      </div>
      ${jobsHtml}
    </div>
  `;

  body.querySelector('#upd-role-filter')?.addEventListener('change', e => {
    state.updateRoleFilter = e.target.value || 'all';
    renderUpdateDrawer();
  });
  body.querySelector('#upd-status-filter')?.addEventListener('change', e => {
    state.updateStatusFilter = e.target.value || 'all';
    renderUpdateDrawer();
  });
}

function getFilteredMigrations() {
  const f = state.auditFilters || {};
  const q = String(f.q || '').trim().toLowerCase();
  const act = f.action || 'all';
  const ph = f.phase || 'all';
  const nd = f.node || 'all';
  return state.migrations.filter(m => {
    if (act !== 'all' && m.action_type !== act) return false;
    if (ph === 'IN_PROGRESS') {
      if (['SUCCEEDED', 'FAILED', 'ROLLED_BACK'].includes(m.phase)) return false;
    } else if (ph !== 'all' && m.phase !== ph) {
      return false;
    }
    if (nd !== 'all' && m.source_node_id !== nd && m.target_node_id !== nd) return false;
    if (q) {
      const hay = [m.order_id, m.workspace_id, m.reason, m.operator, m.source_node_id, m.target_node_id]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });
}

function renderMigrations() {
  const statsEl = document.getElementById('audit-stats-strip');
  const tbody = document.getElementById('migrations-tbody');
  const pagEl = document.getElementById('audit-pagination');
  if (!tbody) return;

  const totalCount = state.migrations.length;
  const succeededCount = state.migrations.filter(m => m.phase === 'SUCCEEDED').length;
  const activeCount = state.migrations.filter(m => !['SUCCEEDED', 'FAILED', 'ROLLED_BACK'].includes(m.phase)).length;
  const failedCount = state.migrations.filter(m => m.phase === 'FAILED' || m.phase === 'ROLLED_BACK').length;
  if (statsEl) {
    statsEl.innerHTML = `
      <div class="bg-white p-3.5 rounded-2xl border border-slate-200 shadow-sm">
        <div class="text-xs text-slate-500">总工单数</div>
        <div class="text-xl font-bold mt-1">${totalCount}</div>
      </div>
      <div class="bg-white p-3.5 rounded-2xl border border-slate-200 shadow-sm">
        <div class="text-xs text-slate-500">已完成</div>
        <div class="text-xl font-bold text-emerald-600 mt-1">${succeededCount}</div>
      </div>
      <div class="bg-white p-3.5 rounded-2xl border border-slate-200 shadow-sm">
        <div class="text-xs text-slate-500">进行中</div>
        <div class="text-xl font-bold text-indigo-600 mt-1">${activeCount}</div>
      </div>
      <div class="bg-white p-3.5 rounded-2xl border border-slate-200 shadow-sm">
        <div class="text-xs text-slate-500">失败或回滚</div>
        <div class="text-xl font-bold text-rose-600 mt-1">${failedCount}</div>
      </div>
    `;
  }

  const filtered = getFilteredMigrations();
  const pageSize = state.auditFilters?.pageSize || 20;
  const totalPages = Math.max(1, Math.ceil(filtered.length / pageSize));
  const curPage = Math.min(Math.max(1, state.auditFilters?.page || 1), totalPages);
  state.auditFilters.page = curPage;
  const slice = filtered.slice((curPage - 1) * pageSize, curPage * pageSize);

  tbody.innerHTML = slice.map(m => {
    const pm = PHASE_META[m.phase] || { label: m.phase, cls: 'bg-slate-100' };
    const actionLabel = ACTION_META[m.action_type] || m.action_type;
    const modeLabel = MODE_META[m.migration_mode] || m.migration_mode;
    const shaShort = m.sealed_commit_sha ? m.sealed_commit_sha.slice(0, 8) : '--';
    const digestShort = m.sealed_context_digest ? m.sealed_context_digest.slice(0, 8) : '--';
    const dur = formatDuration(m.started_at, m.finished_at);
    const srcHtml = m.source_node_id
      ? `<button type="button" data-action="inspect-node" data-id="${esc(m.source_node_id)}" class="text-indigo-700 hover:underline">${esc(m.source_node_id)}</button>`
      : '待调度池';
    const dstHtml = m.target_node_id
      ? `<button type="button" data-action="inspect-node" data-id="${esc(m.target_node_id)}" class="font-bold text-indigo-700 hover:underline">${esc(m.target_node_id)}</button>`
      : '<strong>待调度池</strong>';
    return `
      <tr class="border-b border-slate-100 text-xs hover:bg-slate-50">
        <td class="py-2.5 px-4">
          <div class="badge-mono font-semibold text-slate-800">${esc(m.order_id)}</div>
          <div class="badge-mono text-[11px] text-slate-400">${formatTimeHtml(m.started_at)}</div>
        </td>
        <td class="py-2.5 px-3">
          <div class="font-semibold text-indigo-700">${esc(actionLabel)}</div>
          <div class="text-[11px] text-slate-500">${esc(modeLabel)} · ${esc(m.operator || '系统')}</div>
        </td>
        <td class="py-2.5 px-3">
          <button type="button" data-action="open-detail" data-id="${esc(m.workspace_id)}" class="badge-mono font-semibold text-indigo-700 hover:underline">${esc(m.workspace_id)}</button>
          <div class="text-[11px] text-slate-500">Epoch ${m.from_epoch} -> ${m.to_epoch} (v${m.base_context_revision} -> ${m.sealed_context_revision ?? '-'})</div>
        </td>
        <td class="py-2.5 px-3 badge-mono">${srcHtml} -> ${dstHtml}</td>
        <td class="py-2.5 px-3"><span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${pm.cls}">${esc(pm.label)}</span></td>
        <td class="py-2.5 px-3 badge-mono text-[11px] text-slate-500">
          <div class="text-slate-700 font-semibold">${esc(dur)}</div>
          <div class="flex items-center gap-1">
            ${m.sealed_commit_sha ? `<button type="button" data-action="copy-text" data-copy="${esc(m.sealed_commit_sha)}" class="hover:text-indigo-700 hover:underline" title="复制完整 Commit SHA">${esc(shaShort)}</button>` : '<span>--</span>'}
            <span>· ${esc(digestShort)}</span>
          </div>
          ${m.sealed_data_commit_sha ? `<div class="text-[10px] text-cyan-700 mt-0.5" title="过程数据封存提交">数据:${esc(m.sealed_data_branch || '')}@${esc(m.sealed_data_commit_sha.slice(0, 8))}</div>` : ''}
        </td>
        <td class="py-2.5 px-4 text-slate-600">
          <div>${esc(m.reason || '-')}</div>
          ${m.error_detail ? `<div class="text-rose-600 text-[11px] mt-0.5">${esc(m.error_detail)}</div>` : ''}
        </td>
      </tr>
    `;
  }).join('') || `<tr><td colspan="7" class="py-8 text-center text-xs text-slate-400">${state.migrations.length ? '当前筛选下无匹配工单' : '暂无迁移记录'}</td></tr>`;

  if (pagEl) {
    pagEl.innerHTML = `
      <span>共 ${filtered.length} 条工单（第 ${curPage}/${totalPages} 页）</span>
      <div class="flex items-center gap-1.5">
        <button type="button" data-audit-page="${curPage - 1}" ${curPage <= 1 ? 'disabled' : ''} class="px-2.5 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 disabled:opacity-40">上一页</button>
        <button type="button" data-audit-page="${curPage + 1}" ${curPage >= totalPages ? 'disabled' : ''} class="px-2.5 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 disabled:opacity-40">下一页</button>
      </div>
    `;
    pagEl.querySelectorAll('[data-audit-page]').forEach(btn => {
      btn.addEventListener('click', () => {
        const next = Number(btn.dataset.auditPage);
        if (next >= 1 && next <= totalPages) {
          state.auditFilters.page = next;
          renderMigrations();
        }
      });
    });
  }
}

function clearTopologyDropClasses() {
  document.querySelectorAll('.node-dropzone').forEach(z => {
    z.classList.remove('drop-zone-active', 'drop-eligible', 'drop-ineligible');
    delete z.dataset.dropEligible;
    delete z.dataset.dropReason;
  });
  const poolZone = document.getElementById('pending-pool-dropzone');
  if (poolZone) {
    poolZone.classList.remove('drop-zone-active', 'drop-eligible', 'drop-ineligible');
  }
}

function bindDynamicDragAndDrop() {
  document.querySelectorAll('[data-drag-workspace]').forEach(el => {
    el.addEventListener('dragstart', e => {
      const wsId = el.dataset.dragWorkspace;
      state.draggedWorkspaceId = wsId;
      e.dataTransfer.setData('text/plain', wsId);
      const ws = state.allWorkspaces.find(w => w.workspace_id === wsId);
      if (ws) {
        document.querySelectorAll('.node-dropzone').forEach(zone => {
          const nid = zone.dataset.dropNode;
          const node = state.nodes.find(n => n.node_id === nid);
          if (!node) return;
          if (ws.assigned_node_id === nid) {
            zone.classList.add('drop-ineligible');
            zone.dataset.dropEligible = '0';
            zone.dataset.dropReason = '工作区已在此节点上';
            return;
          }
          const errs = evalNodeCompat(node, ws);
          if (errs.length) {
            zone.classList.add('drop-ineligible');
            zone.dataset.dropEligible = '0';
            zone.dataset.dropReason = errs.join('；');
          } else {
            zone.classList.add('drop-eligible');
            zone.dataset.dropEligible = '1';
          }
        });
        const poolZone = document.getElementById('pending-pool-dropzone');
        if (poolZone && ws.assigned_node_id) {
          poolZone.classList.add('drop-eligible');
        }
      }
    });
    el.addEventListener('dragend', () => {
      state.draggedWorkspaceId = null;
      clearTopologyDropClasses();
    });
  });

  document.querySelectorAll('.node-dropzone').forEach(zone => {
    zone.addEventListener('dragover', e => {
      e.preventDefault();
      if (zone.dataset.dropEligible !== '0') {
        zone.classList.add('drop-zone-active');
      }
    });
    zone.addEventListener('dragleave', () => zone.classList.remove('drop-zone-active'));
    zone.addEventListener('drop', async e => {
      e.preventDefault();
      const wsId = state.draggedWorkspaceId || e.dataTransfer.getData('text/plain');
      const targetNodeId = zone.dataset.dropNode;
      const eligible = zone.dataset.dropEligible;
      const reason = zone.dataset.dropReason;
      clearTopologyDropClasses();
      if (!wsId || !targetNodeId) return;
      if (eligible === '0') {
        toast(reason || '目标节点不兼容', true);
        return;
      }
      try {
        await api.migrateWorkspace(wsId, {
          target_node_id: targetNodeId,
          mode: 'LIVE_CHECKPOINT',
          operator: 'workbench-user',
          reason: '节点拓扑拖拽迁移',
          force_takeover: false,
        });
        toast(`已发起迁移：${wsId} -> ${targetNodeId}`);
        refreshData();
      } catch (err) {
        toast(err.message, true);
      }
    });
  });

  const poolZone = document.getElementById('pending-pool-dropzone');
  if (poolZone && !poolZone.dataset.dropBound) {
    poolZone.dataset.dropBound = '1';
    poolZone.addEventListener('dragover', e => {
      const wsId = state.draggedWorkspaceId;
      const ws = wsId ? state.allWorkspaces.find(w => w.workspace_id === wsId) : null;
      if (!ws?.assigned_node_id) return;
      e.preventDefault();
      poolZone.classList.add('drop-zone-active');
    });
    poolZone.addEventListener('dragleave', () => poolZone.classList.remove('drop-zone-active'));
    poolZone.addEventListener('drop', async e => {
      e.preventDefault();
      const wsId = state.draggedWorkspaceId || e.dataTransfer.getData('text/plain');
      clearTopologyDropClasses();
      if (!wsId) return;
      const ws = state.allWorkspaces.find(w => w.workspace_id === wsId);
      if (!ws?.assigned_node_id) return;
      openConfirm({
        title: '确认解除绑定',
        sub: '将工作区释放回待调度池',
        message: `确认将工作区从节点 ${ws.assigned_node_id} 解除绑定并返回待调度池？`,
        target: `${ws.workspace_id} · ${ws.name}`,
        confirmText: '确认解绑',
        danger: true,
        onConfirm: async () => {
          try {
            await api.migrateWorkspace(wsId, {
              target_node_id: null,
              mode: 'LIVE_CHECKPOINT',
              operator: 'workbench-user',
              reason: '拖回待调度池解绑',
              force_takeover: false,
            });
            toast(`已解除绑定：${wsId}`);
            refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
    });
  }
}

function openMigrateDialog(wsId) {
  const ws = state.allWorkspaces.find(w => w.workspace_id === wsId) || state.workspaces.find(w => w.workspace_id === wsId);
  document.getElementById('mig-ws-id').value = wsId;
  document.getElementById('mig-ws-badge').textContent = ws ? `${ws.workspace_id} (Epoch ${ws.current_epoch})` : wsId;
  const sel = document.getElementById('mig-target-node');
  const affinity = new Set((ws && ws.affinity_tags) || []);
  const reqSlots = ws ? ws.required_slots : 1;
  const reqDisk = ws ? ws.disk_quota_mb : 128;

  const nodeOptions = state.nodes.map(n => {
    const ok = n.admin_status === 'ONLINE' && n.health_status === 'HEALTHY' && n.available_slots >= reqSlots && n.disk_free_mb >= reqDisk;
    const hits = (n.capability_tags || []).filter(t => affinity.has(t)).length;
    const matchInfo = affinity.size > 0 ? ` · 标签匹配 ${hits}/${affinity.size}` : '';
    const adm = (ADMIN_META[n.admin_status] || { label: n.admin_status }).label;
    const hlth = (HEALTH_META[n.health_status] || { label: n.health_status }).label;
    const disabled = !ok || (ws && ws.assigned_node_id === n.node_id);
    return `<option value="${esc(n.node_id)}" ${disabled ? 'disabled' : ''}>${esc(n.name)} (${esc(n.node_id)}) · 空闲槽位 ${n.available_slots}/${n.max_slots} · 磁盘 ${n.disk_free_mb}MB${matchInfo} [${adm}/${hlth}]</option>`;
  }).join('');

  sel.innerHTML = `<option value="">退回待调度池（解绑）</option>${nodeOptions}`;
  openModal('migrate-modal');
}

async function openStatesModal(wsId) {
  try {
    const states = await api.getWorkspaceStates(wsId);
    document.getElementById('states-modal-sub').textContent = `工作区 ${wsId} 共 ${states.length} 条权威检查点快照`;
    document.getElementById('states-list').innerHTML = states.map(s => {
      const reasonLabel = REASON_META[s.commit_reason] || s.commit_reason;
      return `
        <div class="p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-1.5">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex items-center gap-2">
              <span class="badge-mono font-bold text-indigo-700">Epoch ${s.epoch} · Rev ${s.context_revision}</span>
              <span class="px-2 py-0.5 rounded bg-white border text-[11px]">${esc(reasonLabel)}</span>
              <span class="text-[11px] text-slate-600">清理临时文件: ${s.purged_ephemeral_count ?? 0}</span>
            </div>
            <span class="badge-mono text-[11px] text-slate-400">${esc(s.committed_at)}</span>
          </div>
          <div class="badge-mono text-[11px] text-slate-600 break-all">
            分支: ${esc(s.git_branch)} · Commit: <span class="text-slate-900 font-semibold">${esc(s.git_commit_sha)}</span> · 节点: ${esc(s.committed_by_node || '-')}
          </div>
          <div class="badge-mono text-[11px] text-slate-500 break-all">Digest: ${esc(s.context_digest_sha256)}</div>
          <div class="badge-mono text-[11px] text-slate-500 break-all">游标: ${esc(JSON.stringify(s.active_item_cursor))}</div>
        </div>
      `;
    }).join('') || '<div class="py-6 text-center text-slate-400">暂无权威检查点记录</div>';
    openModal('states-modal');
  } catch (err) {
    toast(err.message, true);
  }
}

function downloadFile(filename, content, mime) {
  const blob = new Blob([content], { type: mime });
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url;
  a.download = filename;
  a.click();
  URL.revokeObjectURL(url);
}

// ---------------------------------------------------------------------------
// Event Bindings
// ---------------------------------------------------------------------------

document.querySelectorAll('.nav-btn[data-tab]').forEach(btn => {
  btn.addEventListener('click', () => switchTab(btn.dataset.tab));
});

document.getElementById('open-mobile-sidebar')?.addEventListener('click', () => {
  document.getElementById('sidebar')?.classList.remove('-translate-x-full');
  document.getElementById('sidebar-backdrop')?.classList.remove('hidden');
});

document.getElementById('close-mobile-sidebar')?.addEventListener('click', closeMobileSidebar);
document.getElementById('sidebar-backdrop')?.addEventListener('click', closeMobileSidebar);

document.getElementById('collapse-sidebar-btn')?.addEventListener('click', () => {
  state.sidebarCollapsed = !state.sidebarCollapsed;
  document.getElementById('sidebar')?.classList.toggle('sidebar-collapsed', state.sidebarCollapsed);
  setTimeout(() => {
    state.charts.nodes?.resize();
    state.charts.status?.resize();
  }, 220);
});

const mainWorkspaceEl = document.getElementById('main-workspace');
if (typeof ResizeObserver !== 'undefined' && mainWorkspaceEl) {
  new ResizeObserver(() => {
    state.charts.nodes?.resize();
    state.charts.status?.resize();
  }).observe(mainWorkspaceEl);
}

document.getElementById('view-table-btn')?.addEventListener('click', () => {
  setWorkspaceViewMode('table');
});

document.getElementById('view-kanban-btn')?.addEventListener('click', () => {
  setWorkspaceViewMode('kanban');
  renderWorkspaces();
});

document.getElementById('kanban-hide-empty-chk')?.addEventListener('change', e => {
  state.kanbanHideEmpty = Boolean(e.target.checked);
  renderWorkspaces();
});

document.getElementById('header-version-badge')?.addEventListener('click', () => {
  openUpdateDrawer();
});
document.getElementById('sidebar-console-version')?.addEventListener('click', () => {
  openUpdateDrawer();
});
document.getElementById('sidebar-auth-btn')?.addEventListener('click', () => {
  document.getElementById('admin-auth-btn')?.click();
});
document.getElementById('wc-open-mobile-sidebar')?.addEventListener('click', () => {
  document.getElementById('sidebar')?.classList.remove('-translate-x-full');
  document.getElementById('sidebar-backdrop')?.classList.remove('hidden');
});

document.getElementById('confirm-modal-ok')?.addEventListener('click', async () => {
  const cb = state.confirmCallback;
  closeModal('confirm-modal');
  if (typeof cb === 'function') {
    await cb();
  }
});

document.getElementById('raw-log-copy-btn')?.addEventListener('click', () => {
  const text = document.getElementById('raw-log-body')?.textContent || '';
  copyTextWithFallback(text).then(
    () => toast('已复制原始事件日志'),
    () => toast('复制失败', true)
  );
});

document.getElementById('topo-view-nodes-btn')?.addEventListener('click', () => {
  setTopoSubView('nodes');
});
document.getElementById('topo-view-migrations-btn')?.addEventListener('click', () => {
  setTopoSubView('migrations');
});

(() => {
  let auditTimer = null;
  document.getElementById('audit-filter-q')?.addEventListener('input', e => {
    clearTimeout(auditTimer);
    const val = e.target.value;
    auditTimer = setTimeout(() => {
      state.auditFilters.q = val;
      state.auditFilters.page = 1;
      renderMigrations();
    }, 220);
  });
})();
document.getElementById('audit-filter-action')?.addEventListener('change', e => {
  state.auditFilters.action = e.target.value || 'all';
  state.auditFilters.page = 1;
  renderMigrations();
});
document.getElementById('audit-filter-phase')?.addEventListener('change', e => {
  state.auditFilters.phase = e.target.value || 'all';
  state.auditFilters.page = 1;
  renderMigrations();
});
document.getElementById('audit-filter-node')?.addEventListener('change', e => {
  state.auditFilters.node = e.target.value || 'all';
  state.auditFilters.page = 1;
  renderMigrations();
});

document.getElementById('open-create-workspace-btn')?.addEventListener('click', () => {
  state.cwSourceDraftId = null;
  renderCwSourceDraftBanner();
  state.cwResourceBindings = [];
  const kwEl = document.getElementById('cw-routing-keywords');
  if (kwEl) kwEl.value = '';
  ['cw-ext-cred', 'cw-pds-cred'].forEach(cid => {
    const inp = document.getElementById(cid);
    if (inp) {
      inp.value = '';
      syncCredInputType(inp);
    }
  });
  renderCwResSummary();
  populateCredentialPickers();
  updateCreateDefaultsUI();
  syncAcpDefaultSelectPair('cw-acp-model', 'cw-acp-thought-level', '', '');
  renderCwMdList();
  openModal('create-workspace-modal');
});
document.getElementById('open-create-node-btn')?.addEventListener('click', () => {
  initOnboardControlUrlIfEmpty();
  updateOnboardCommandPreview();
  updateUninstallCommandPreview();
  openModal('create-node-modal');
});

document.getElementById('admin-auth-btn')?.addEventListener('click', () => {
  const inp = document.getElementById('admin-token-input');
  if (inp) inp.value = api.getAdminToken();
  openModal('admin-auth-modal');
});

document.getElementById('admin-auth-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const tok = document.getElementById('admin-token-input')?.value || '';
  api.setAdminToken(tok);
  updateAdminAuthBadge();
  closeModal('admin-auth-modal');
  toast(tok.trim() ? '已保存 Admin Bearer Token' : '已清除本地 Token');
  await refreshData();
});

document.querySelectorAll('[data-cw-git]').forEach(btn => {
  btn.addEventListener('click', () => setCwGitSource(btn.dataset.cwGit));
});

const cwMdDropzone = document.getElementById('cw-md-dropzone');
const cwMdInput = document.getElementById('cw-md-input');
document.getElementById('cw-md-pick-btn')?.addEventListener('click', () => cwMdInput?.click());
cwMdInput?.addEventListener('change', e => {
  if (e.target.files?.length) handleCreateMdFiles(e.target.files);
  e.target.value = '';
});
cwMdDropzone?.addEventListener('dragover', e => {
  e.preventDefault();
  cwMdDropzone.classList.add('dragover');
});
cwMdDropzone?.addEventListener('dragleave', () => cwMdDropzone.classList.remove('dragover'));
cwMdDropzone?.addEventListener('drop', e => {
  e.preventDefault();
  cwMdDropzone.classList.remove('dragover');
  if (e.dataTransfer?.files?.length) handleCreateMdFiles(e.dataTransfer.files);
});
document.getElementById('cw-md-clear-btn')?.addEventListener('click', () => {
  state.cwSeedFiles = [];
  state.cwSuggestedSteps = [];
  state.cwLastExtract = '';
  updateCreateDefaultsUI();
  renderCwMdList();
});

function setCwAdvOpen(open) {
  state.cwAdvOpen = Boolean(open);
  document.getElementById('cw-adv-body')?.classList.toggle('hidden', !state.cwAdvOpen);
  const lbl = document.getElementById('cw-adv-label');
  if (lbl) {
    lbl.textContent = `${state.cwAdvOpen ? '▾' : '▸'} 高级选项（调度节点、中间数据目录、产物保留与试算、交互超时与资源配额）`;
  }
  const tag = document.getElementById('cw-adv-tag');
  if (tag) tag.textContent = state.cwAdvOpen ? '已展开' : '已折叠';
}

document.getElementById('cw-adv-btn')?.addEventListener('click', () => {
  setCwAdvOpen(!state.cwAdvOpen);
});

document.getElementById('cw-dryrun-btn')?.addEventListener('click', () => {
  state.cwDryRunOpen = !state.cwDryRunOpen;
  document.getElementById('cw-dryrun-box')?.classList.toggle('hidden', !state.cwDryRunOpen);
  if (state.cwDryRunOpen) renderCwDryRun();
});

document.getElementById('cw-test-path-btn')?.addEventListener('click', () => {
  const inp = document.getElementById('cw-test-path');
  const v = (inp?.value || '').trim().replace(/^\/+/, '');
  if (v && !SAMPLE_DRY_FILES.some(f => f.path === v)) {
    SAMPLE_DRY_FILES.unshift({ path: v });
  }
  if (inp) inp.value = '';
  renderCwDryRun();
});

document.getElementById('cw-timeout-policy')?.addEventListener('change', e => {
  document.getElementById('cw-timeout-secs-wrap')?.classList.toggle('hidden', e.target.value === 'KEEP_WAITING');
  updateCreateDefaultsUI();
});

[
  'new-ws-node-select',
  'cw-prio',
  'cw-slots',
  'cw-disk',
  'cw-tags',
  'cw-ret-mode',
  'cw-allow-globs',
  'cw-deny-globs',
  'cw-cmd',
  'cw-driver-mode',
].forEach(id => {
  const el = document.getElementById(id);
  el?.addEventListener('input', updateCreateDefaultsUI);
  el?.addEventListener('change', updateCreateDefaultsUI);
});

document.getElementById('close-ws-detail')?.addEventListener('click', closeWsDetail);
document.getElementById('ws-detail-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('ws-detail-backdrop')) closeWsDetail();
});
document.getElementById('ws-detail-console-btn')?.addEventListener('click', () => {
  if (state.openWsId) openLiveConsole(state.openWsId);
});
document.getElementById('ws-detail-files-btn')?.addEventListener('click', async () => {
  const id = state.openWsId;
  if (!id) return;
  closeWsDetail();
  await openWorkspaceFilesView(id);
});
document.getElementById('ctx-open-files-btn')?.addEventListener('click', async () => {
  const id = state.openCtxWsId;
  if (!id) return;
  closeContextDrawer();
  await openWorkspaceFilesView(id);
});
document.getElementById('ws-detail-context-btn')?.addEventListener('click', () => {
  if (state.openWsId) openContextDrawer(state.openWsId);
});
document.getElementById('ws-detail-patch-btn')?.addEventListener('click', () => {
  if (state.openWsId) openPatchWorkspaceModal(state.openWsId);
});
document.getElementById('ws-detail-states-btn')?.addEventListener('click', () => {
  if (state.openWsId) openStatesModal(state.openWsId);
});

document.getElementById('pm-ret-mode')?.addEventListener('change', e => {
  const decl = e.target.value === 'GOAL_DECLARED_FILES';
  document.getElementById('pm-allow-wrap')?.classList.toggle('hidden', !decl);
  document.getElementById('pm-deny-wrap')?.classList.toggle('hidden', !decl);
  document.getElementById('pm-max-mb-wrap')?.classList.toggle('hidden', !decl);
  renderPatchDryRun();
});
document.getElementById('pm-allow')?.addEventListener('input', renderPatchDryRun);
document.getElementById('pm-deny')?.addEventListener('input', renderPatchDryRun);
document.getElementById('pm-test-path')?.addEventListener('input', renderPatchDryRun);
document.getElementById('pm-test-btn')?.addEventListener('click', renderPatchDryRun);
document.getElementById('pm-timeout')?.addEventListener('change', e => {
  document.getElementById('pm-timeout-secs-wrap')?.classList.toggle('hidden', e.target.value === 'KEEP_WAITING');
});
document.getElementById('pm-ctx-add-feature-btn')?.addEventListener('click', () => {
  state.patchCtxFeatures = contextManifestFeatureDraftRowsFromDom();
  if (state.patchCtxFeatures.length >= MAX_MANIFEST_FEATURE_ENTRIES) {
    toast(`特性映射最多配置 ${MAX_MANIFEST_FEATURE_ENTRIES} 项`, true);
    return;
  }
  state.patchCtxFeatures.push({
    feature_key: '',
    match_keywords: [],
    spec_files: [],
    test_commands: [],
  });
  renderContextManifestFeatureRows();
});
document.getElementById('pm-ctx-features-list')?.addEventListener('input', e => {
  const target = e.target;
  const rawIdx = target?.getAttribute?.('data-ctx-idx');
  if (rawIdx === null || rawIdx === undefined || String(rawIdx).trim() === '') return;
  const idx = Number(rawIdx);
  const field = target?.getAttribute?.('data-ctx-field');
  const entry = Number.isInteger(idx) && idx >= 0 ? state.patchCtxFeatures[idx] : null;
  if (!entry || !field) return;
  if (field === 'feature_key') {
    entry.feature_key = String(target.value || '');
  } else if (field === 'match_keywords') {
    const val = String(target.value || '');
    entry.match_keywords =
      typeof entry._origKwText === 'string' && val === entry._origKwText
        ? [...(entry._origKwList || [])]
        : splitCsv(val);
  } else if (field === 'spec_files') {
    const val = String(target.value || '');
    entry.spec_files =
      typeof entry._origSpecsText === 'string' && val === entry._origSpecsText
        ? [...(entry._origSpecsList || [])]
        : splitCsv(val);
  } else if (field === 'test_commands') {
    entry.test_commands = splitManifestLines(target.value);
  }
});
document.getElementById('pm-ctx-features-list')?.addEventListener('click', e => {
  const btn = e.target?.closest?.('[data-ctx-remove-feature]');
  if (!btn) return;
  const rawIdx = btn.getAttribute('data-ctx-remove-feature');
  if (rawIdx === null || rawIdx === undefined || String(rawIdx).trim() === '') return;
  const idx = Number(rawIdx);
  const rows = contextManifestFeatureDraftRowsFromDom();
  if (Number.isInteger(idx) && idx >= 0 && idx < rows.length) {
    rows.splice(idx, 1);
    state.patchCtxFeatures = rows;
    renderContextManifestFeatureRows();
  }
});
document.getElementById('patch-workspace-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const wsId = state.patchWsId;
  if (!wsId) return;
  const pmName = document.getElementById('pm-name')?.value.trim() || '';
  if (!pmName) {
    toast('请填写工作区名称', true);
    document.getElementById('pm-name')?.focus();
    return;
  }
  const pmGoal = document.getElementById('pm-goal')?.value.trim() || '';
  if (!pmGoal) {
    toast('请填写工作区目标', true);
    document.getElementById('pm-goal')?.focus();
    return;
  }
  const existingWs =
    state.wsDetail?.workspace?.workspace_id === wsId
      ? state.wsDetail.workspace
      : state.workspaces.find(w => w.workspace_id === wsId) ||
        state.allWorkspaces.find(w => w.workspace_id === wsId);
  const prevRp = existingWs?.retention_policy || {};
  const retMode = document.getElementById('pm-ret-mode')?.value || 'CONTEXT_ONLY';
  const maxMbRaw = document.getElementById('pm-max-mb')?.value?.trim() || '';
  const maxMbNum = maxMbRaw ? Number(maxMbRaw) : null;
  const maxBytes = maxMbNum && Number.isFinite(maxMbNum) && maxMbNum > 0
    ? Math.round(maxMbNum * 1024 * 1024)
    : undefined;
  const retentionPolicy =
    retMode === 'CONTEXT_ONLY'
      ? { mode: 'CONTEXT_ONLY' }
      : {
          mode: 'GOAL_DECLARED_FILES',
          allow_globs: splitCsv(document.getElementById('pm-allow')?.value),
          deny_globs: splitCsv(document.getElementById('pm-deny')?.value),
          ...(maxBytes !== undefined ? { max_file_size_bytes: maxBytes } : {}),
          ...(prevRp.total_max_bytes != null ? { total_max_bytes: prevRp.total_max_bytes } : {}),
          ...(prevRp.max_file_count != null ? { max_file_count: prevRp.max_file_count } : {}),
        };
  const tp = document.getElementById('pm-timeout')?.value || 'KEEP_WAITING';
  const pmTimeoutSecs = Number(document.getElementById('pm-timeout-secs')?.value || 1800);
  if (tp !== 'KEEP_WAITING' && (!Number.isFinite(pmTimeoutSecs) || pmTimeoutSecs < 10)) {
    toast('超时时间不能小于 10 秒', true);
    document.getElementById('pm-timeout-secs')?.focus();
    return;
  }
  const timeoutPolicy =
    tp === 'KEEP_WAITING'
      ? { policy: 'KEEP_WAITING' }
      : { policy: tp, after_secs: Math.floor(pmTimeoutSecs) };

  const pmWorkDirVal = document.getElementById('pm-work-dir')?.disabled
    ? undefined
    : (document.getElementById('pm-work-dir')?.value.trim() || undefined);
  const prevWs =
    state.allWorkspaces.find(x => x.workspace_id === wsId) ||
    state.workspaces.find(x => x.workspace_id === wsId);
  const pdsPayload = readProcessDataStoreForm('pm', prevWs?.process_data_store);
  const pdsChanged = JSON.stringify(pdsPayload) !== state.patchInitialPdsJson;
  const includePds = pdsChanged || (!state.patchPdsBranchLocked && state.patchHasLegacyPdsBranch);
  if (includePds && pdsPayload.enabled && !pdsPayload.git_repo_url) {
    toast('启用中间数据目录时请填写远端 Git 仓库地址', true);
    return;
  }
  const pmAcpModel = document.getElementById('pm-acp-model')?.value.trim() ?? '';
  const pmAcpThought = isOrchestratorModel(pmAcpModel, '')
    ? ''
    : (document.getElementById('pm-acp-thought-level')?.value.trim() ?? '');
  const ctxFormRes = readContextManifestForm();
  if (!ctxFormRes.ok) {
    const detailsEl = document.getElementById('pm-ctx-manifest-details');
    if (detailsEl) detailsEl.open = true;
    toast(ctxFormRes.error, true);
    if (ctxFormRes.focusId) {
      document.getElementById(ctxFormRes.focusId)?.focus?.();
    }
    return;
  }
  const ctxChanged =
    JSON.stringify(ctxFormRes.manifest) !== state.patchInitialContextManifestJson;
  try {
    await api.patchWorkspace(wsId, {
      name: pmName,
      ...(pmWorkDirVal ? { work_dir: pmWorkDirVal } : {}),
      priority: document.getElementById('pm-prio')?.value,
      common_goal: pmGoal,
      affinity_tags: splitCsv(document.getElementById('pm-tags')?.value),
      routing_keywords: splitCsv(document.getElementById('pm-routing-keywords')?.value),
      retention_policy: retentionPolicy,
      default_input_timeout: timeoutPolicy,
      allow_auto_plan_mutation: Boolean(document.getElementById('pm-auto-plan')?.checked),
      ...(includePds ? { process_data_store: pdsPayload } : {}),
      ...(ctxChanged ? { context_manifest: ctxFormRes.manifest } : {}),
      default_acp_model: pmAcpModel,
      default_acp_thought_level: pmAcpThought,
    });
    closeModal('patch-workspace-modal');
    toast(`已更新 ${wsId} 配置`);
    if (state.openWsId === wsId) await openWsDetail(wsId);
    await refreshData();
    if (feState.open && feState.wsId === wsId) {
      await loadWorkspaceFilesTree({ preservePath: true });
    }
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById('close-context-drawer')?.addEventListener('click', closeContextDrawer);
document.getElementById('context-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('context-drawer-backdrop')) closeContextDrawer();
});

// Workspace Console Sub-View Listeners
document.getElementById('wc-back-btn')?.addEventListener('click', closeLiveConsole);
document.getElementById('wc-ws-switcher')?.addEventListener('change', e => {
  if (e.target.value) openLiveConsole(e.target.value);
});
document.getElementById('wc-act-detail')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openWsDetail(state.liveConsole.wsId);
});
document.getElementById('wc-act-quick-capture')?.addEventListener('click', () => {
  document.getElementById('open-quick-capture-btn')?.click();
});
document.getElementById('wc-act-files')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openWorkspaceFilesView(state.liveConsole.wsId);
});
document.getElementById('wc-act-context')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openContextDrawer(state.liveConsole.wsId);
});
document.getElementById('wc-ws-manage-btn')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  const isOpen = document.getElementById('wc-ws-manage-menu')?.classList.contains('hidden');
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', Boolean(isOpen));
});
document.getElementById('wc-act-states')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  if (state.liveConsole.wsId) openStatesModal(state.liveConsole.wsId);
});
document.getElementById('wc-act-patch')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  if (state.liveConsole.wsId) openPatchWorkspaceModal(state.liveConsole.wsId);
});
document.getElementById('wc-act-migrate')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  if (state.liveConsole.wsId) openMigrateDialog(state.liveConsole.wsId);
});
document.getElementById('wc-hosting-badge')?.addEventListener('click', async () => {
  const hostEl = document.getElementById('wc-hosting-badge');
  if (!hostEl || hostEl.dataset?.sseReconnect !== '1') return;
  const lc = state.liveConsole;
  if (!lc?.wsId) return;
  if (!lc.interactive) {
    await openLiveConsole(lc.wsId);
    return;
  }
  await connectConsoleSse();
});
document.getElementById('wc-acp-status-pill')?.addEventListener('click', async () => {
  const lc = state.liveConsole;
  if (!lc?.open) return;
  const st = deriveAcpExecutionStatus();
  if (st.code === 'busy_other_session' && st.runningSessionKey) {
    await switchConsoleSession(st.runningSessionKey);
    toast(`已切到运行中会话 ${st.runningSessionKey}`);
    return;
  }
  scrollConsoleViewportToBottom({ smooth: true });
});
document.getElementById('wc-fullscreen-btn')?.addEventListener('click', () => {
  state.liveConsole.fullscreen = !state.liveConsole.fullscreen;
  syncWorkspaceConsoleHeaderMeta();
});
document.getElementById('wc-exit-fullscreen-btn')?.addEventListener('click', () => {
  state.liveConsole.fullscreen = false;
  syncWorkspaceConsoleHeaderMeta();
});
document.getElementById('wc-tools-toggle-btn')?.addEventListener('click', () => {
  state.liveConsole.toolsPaneOpen = !state.liveConsole.toolsPaneOpen;
  renderWorkspaceConsoleControls();
  renderToolsPane();
});
document.getElementById('wc-tools-close-btn')?.addEventListener('click', () => {
  state.liveConsole.toolsPaneOpen = false;
  renderWorkspaceConsoleControls();
  renderToolsPane();
});
document.getElementById('wc-more-btn')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  const isOpen = document.getElementById('wc-more-menu')?.classList.contains('hidden');
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', Boolean(isOpen));
});
document.getElementById('wc-session-select')?.addEventListener('change', async e => {
  const val = e.target.value;
  const box = document.getElementById('wc-new-session-box');
  if (val === '__new__') {
    box?.classList.remove('hidden');
    document.getElementById('wc-new-session-input')?.focus();
    return;
  }
  await switchConsoleSession(val);
});
document.getElementById('wc-subsessions-bar')?.addEventListener('click', async e => {
  const btn = e.target.closest('[data-subsess-act]');
  if (!btn) return;
  const act = btn.getAttribute('data-subsess-act');
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId) return;

  if (act === 'switch') {
    const sk = btn.getAttribute('data-session-key') || 'main';
    await switchConsoleSession(sk);
    return;
  }
  if (act === 'toggle-closed') {
    lc._showClosedSubSessions = !lc._showClosedSubSessions;
    renderConsoleSubSessionsBar();
    return;
  }
  if (act === 'toggle-bar') {
    lc._subSessionsCollapsed = !lc._subSessionsCollapsed;
    renderConsoleSubSessionsBar();
    return;
  }
  if (act === 'start') {
    const itemId = btn.getAttribute('data-item-id') || '';
    const draftId = btn.getAttribute('data-draft-id') || '';
    const itemStatus = btn.getAttribute('data-item-status') || '';
    btn.disabled = true;
    try {
      if (draftId) {
        const resp = await api.triggerDraft(draftId);
        if (resp?.session_key) ensureSessionBucket(resp.session_key);
        toast(
          resp?.dispatch_state === 'QUEUED_FOR_NEXT_IDLE'
            ? '当前工作区执行中，已排入队列等待执行'
            : '已从主控制台发起派生子会话执行'
        );
      } else if (itemId) {
        await api.postTaskItemAction(itemId, { action: itemStatus === 'PAUSED' ? 'RESUME' : 'START' });
        toast(`已发起 ${itemId} 执行`);
      }
      scheduleSubSessionDetailRefresh(lc.wsId);
    } catch (err) {
      toast(`发起执行失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
    return;
  }
  if (act === 'interrupt') {
    if (!ensureLiveConsoleInteractive()) return;
    btn.disabled = true;
    try {
      await sendConsoleCommand({ action: 'INTERRUPT', item_id: lc.activeItemId || null });
      toast('已发送中止指令');
      scheduleSubSessionDetailRefresh(lc.wsId);
    } catch (err) {
      toast(`中止失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
    return;
  }
  if (act === 'trigger-main-reclaim') {
    if (!lc.wsId || !ensureLiveConsoleInteractive()) return;
    btn.disabled = true;
    try {
      const resp = await api.reclaimWorkspaceSubsessions(lc.wsId, {
        include_idle_acp_sessions: true,
        sweep_legacy_closed: true,
      });
      const triggered = Array.isArray(resp?.triggered_main_reclaim_draft_ids)
        ? resp.triggered_main_reclaim_draft_ids.length
        : 0;
      const swept = Array.isArray(resp?.swept_destroyed_session_keys)
        ? resp.swept_destroyed_session_keys.length
        : 0;
      toast(
        triggered > 0 || swept > 0
          ? `已触发 main 验收 ${triggered} 项，清理临时子会话 ${swept} 个`
          : `子会话回收检查完成（${resp?.status || 'NOOP'}）`
      );
      refreshConsoleDetailAsync(lc.wsId);
      renderConsoleSubSessionsBar();
    } catch (err) {
      toast(`触发 main 验收回收失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
    return;
  }
  if (act === 'reclaim') {
    const sk = btn.getAttribute('data-session-key') || '';
    if (!sk || !ensureLiveConsoleInteractive()) return;
    const isEphemeral = isEphemeralDraftSessionKey(sk);
    btn.disabled = true;
    try {
      await sendConsoleCommand({ action: 'CLOSE_SESSION', session_key: sk, purge: isEphemeral });
      const b = lc.turnsBySession?.[sk];
      if (b) b.closed = true;
      if (isEphemeral) {
        if (lc.turnsBySession && lc.turnsBySession[sk]) delete lc.turnsBySession[sk];
        if (Array.isArray(lc.sessionKeys)) lc.sessionKeys = lc.sessionKeys.filter(k => k !== sk);
        if (lc.sessionKey === sk) await switchConsoleSession('main');
      }
      if (Array.isArray(lc.snapshot?.sessions)) {
        lc.snapshot.sessions = lc.snapshot.sessions.filter(s => s.session_key !== sk);
      }
      toast(isEphemeral ? `已销毁临时子会话 ${sk}` : `已回收子会话 ${sk} 的运行进程`);
      renderWorkspaceConsoleControls();
      renderConsoleSubSessionsBar();
      scheduleSubSessionDetailRefresh(lc.wsId);
      draftsMod?.refreshDraftsBadge?.();
      loadWorkspaceHarvestAudit(lc.wsId, { refresh: true, silent: true });
    } catch (err) {
      toast(`回收子会话失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
    return;
  }
  if (act === 'reclaim-all') {
    if (!ensureLiveConsoleInteractive()) return;
    const idleRows = collectWorkspaceSubSessions().filter(r => r.stateCode === 'idle_live');
    if (!idleRows.length) return;
    btn.disabled = true;
    let okCount = 0;
    let activeRemoved = false;
    for (const r of idleRows) {
      const isEphemeral = isEphemeralDraftSessionKey(r.sessionKey);
      try {
        await sendConsoleCommand({ action: 'CLOSE_SESSION', session_key: r.sessionKey, purge: isEphemeral });
        const b = lc.turnsBySession?.[r.sessionKey];
        if (b) b.closed = true;
        if (isEphemeral) {
          if (lc.turnsBySession && lc.turnsBySession[r.sessionKey]) delete lc.turnsBySession[r.sessionKey];
          if (Array.isArray(lc.sessionKeys)) lc.sessionKeys = lc.sessionKeys.filter(k => k !== r.sessionKey);
          if (lc.sessionKey === r.sessionKey) activeRemoved = true;
        }
        if (Array.isArray(lc.snapshot?.sessions)) {
          lc.snapshot.sessions = lc.snapshot.sessions.filter(s => s.session_key !== r.sessionKey);
        }
        okCount++;
      } catch (_) {}
    }
    if (activeRemoved) await switchConsoleSession('main');
    toast(okCount > 0 ? `已回收 ${okCount} 个空闲子会话进程` : '无可回收的空闲子会话', okCount === 0);
    renderWorkspaceConsoleControls();
    renderConsoleSubSessionsBar();
    scheduleSubSessionDetailRefresh(lc.wsId);
    btn.disabled = false;
    return;
  }
  if (act === 'followup') {
    const draftId = btn.getAttribute('data-draft-id') || '';
    if (!draftId) return;
    const instruction = window.prompt('输入对该派生草案的补充执行要求：', '');
    if (instruction === null) return;
    btn.disabled = true;
    try {
      const resp = await api.followupDraft(draftId, {
        instruction: instruction.trim() || undefined,
        include_unchecked_action_items: true,
        trigger_immediately: true,
      });
      if (resp?.session_key) ensureSessionBucket(resp.session_key);
      toast(`已发起补充执行${resp?.session_key ? `（子会话 ${resp.session_key}）` : ''}`);
      scheduleSubSessionDetailRefresh(lc.wsId);
      draftsMod?.refreshDraftsBadge?.();
      loadWorkspaceHarvestAudit(lc.wsId, { refresh: true, silent: true });
    } catch (err) {
      toast(`发起补充执行失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
    return;
  }
  if (act === 'complete-draft') {
    const draftId = btn.getAttribute('data-draft-id') || '';
    const sk = btn.getAttribute('data-session-key') || '';
    if (!draftId) return;
    btn.disabled = true;
    try {
      await api.completeDraft(draftId, {
        resolution_summary: '在工作区控制台验收通过',
        complete_acp_session: true,
      });
      if (sk) {
        const b = lc.turnsBySession?.[sk];
        if (b) b.closed = true;
        if (isEphemeralDraftSessionKey(sk)) {
          if (lc.turnsBySession && lc.turnsBySession[sk]) delete lc.turnsBySession[sk];
          if (Array.isArray(lc.sessionKeys)) lc.sessionKeys = lc.sessionKeys.filter(k => k !== sk);
          if (lc.sessionKey === sk) await switchConsoleSession('main');
        }
        if (Array.isArray(lc.snapshot?.sessions)) {
          lc.snapshot.sessions = lc.snapshot.sessions.filter(s => s.session_key !== sk);
        }
      }
      toast(`草案 ${draftId} 已验收完成并回收关联子会话`);
      renderWorkspaceConsoleControls();
      renderConsoleSubSessionsBar();
      scheduleSubSessionDetailRefresh(lc.wsId);
      draftsMod?.refreshDraftsBadge?.();
      loadWorkspaceHarvestAudit(lc.wsId, { refresh: true, silent: true });
    } catch (err) {
      toast(`验收失败：${err.message}`, true);
    } finally {
      btn.disabled = false;
    }
  }
});
document.getElementById('wc-new-session-ok')?.addEventListener('click', async () => {
  const inp = document.getElementById('wc-new-session-input');
  const k = (inp?.value || '').trim().replace(/[^a-zA-Z0-9_-]/g, '-');
  if (!k) return;
  if (inp) inp.value = '';
  if (state.liveConsole.channel === 'idle') state.liveConsole.channel = 'acp';
  await switchConsoleSession(k);
  toast(`已切换到会话 ${k}`);
});
document.getElementById('wc-new-session-cancel')?.addEventListener('click', () => {
  document.getElementById('wc-new-session-box')?.classList.add('hidden');
  renderWorkspaceConsoleControls();
});
document.getElementById('wc-profile-select')?.addEventListener('change', e => {
  state.liveConsole.agentProfile = e.target.value;
  renderAcpModelEffortPill();
});
document.getElementById('wc-acp-model-effort-pill')?.addEventListener('change', async e => {
  const sel = e.target.closest('[data-acp-config-select]');
  if (!sel) return;
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId) return;
  const configId = sel.getAttribute('data-acp-config-select');
  const value = String(sel.value || '').trim();
  const bucket = ensureSessionBucket(lc.sessionKey);

  const syncWorkspaceAcpCache = updatedWs => {
    if (!updatedWs) return;
    if (lc.detail?.workspace) {
      lc.detail.workspace.default_acp_model = updatedWs.default_acp_model ?? null;
      lc.detail.workspace.default_acp_thought_level = updatedWs.default_acp_thought_level ?? null;
    }
    const patchArr = arr => {
      if (!Array.isArray(arr)) return;
      const item = arr.find(w => w.workspace_id === lc.wsId);
      if (item) {
        item.default_acp_model = updatedWs.default_acp_model ?? null;
        item.default_acp_thought_level = updatedWs.default_acp_thought_level ?? null;
      }
    };
    patchArr(state.workspaces);
    patchArr(state.allWorkspaces);
  };

  const persistMainWorkspaceDefault = async patch => {
    if (lc.sessionKey !== 'main') return;
    try {
      const updatedWs = await api.patchWorkspace(lc.wsId, patch);
      syncWorkspaceAcpCache(updatedWs);
    } catch (patchErr) {
      toast(`保存工作区默认配置失败：${patchErr?.message || patchErr}`, true);
    }
  };

  const snapSess = Array.isArray(lc.snapshot?.sessions)
    ? lc.snapshot.sessions.find(s => s.session_key === lc.sessionKey) || null
    : null;
  const hasLiveSession = Boolean(lc.interactive && snapSess);

  if (!value) {
    if (configId === 'model') {
      await persistMainWorkspaceDefault({ default_acp_model: '', default_acp_thought_level: '' });
      if (hasLiveSession) {
        bucket.pendingModel = '';
        bucket._modelCleared = false;
        renderAcpModelEffortPill();
        toast('已清除工作区默认模型覆盖；当前活跃进程仍沿用当前模型，新建或重启会话后将跟随全局默认');
      } else {
        bucket.pendingModel = '';
        bucket.currentModel = null;
        bucket.currentModelName = null;
        bucket._modelCleared = true;
        clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: true });
        renderAcpModelEffortPill();
        toast('已恢复跟随全局默认模型');
      }
    } else if (configId === 'thought_level') {
      await persistMainWorkspaceDefault({ default_acp_thought_level: '' });
      if (hasLiveSession) {
        bucket.pendingThoughtLevel = '';
        renderAcpModelEffortPill();
        toast('已清除工作区默认思考等级覆盖；新建或重启会话后生效');
      } else {
        clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: false });
        renderAcpModelEffortPill();
        toast('已恢复默认思考等级');
      }
    } else {
      renderAcpModelEffortPill();
    }
    return;
  }
  const label = sel.options[sel.selectedIndex]?.textContent || value;

  const prevPendingModel = bucket.pendingModel;
  const prevPendingThoughtLevel = bucket.pendingThoughtLevel;
  const prevModelCleared = bucket._modelCleared;
  const prevCleared = bucket._thoughtLevelCleared;
  const prevLevelsCleared = bucket._thoughtLevelsCleared;

  if (configId === 'model') {
    bucket.pendingModel = value;
    bucket._modelCleared = false;
    if (isOrchestratorModel(value, label)) {
      bucket.pendingThoughtLevel = '';
      bucket._thoughtLevelCleared = true;
      bucket._thoughtLevelsCleared = true;
    } else {
      bucket._thoughtLevelCleared = false;
      bucket._thoughtLevelsCleared = false;
    }
  } else if (configId === 'thought_level') {
    bucket.pendingThoughtLevel = value;
    bucket._thoughtLevelCleared = false;
  }

  const defaultPatch =
    configId === 'model'
      ? {
          default_acp_model: value,
          ...(isOrchestratorModel(value, label) ? { default_acp_thought_level: '' } : {}),
        }
      : { default_acp_thought_level: value };

  if (!hasLiveSession) {
    if (configId === 'model' && isOrchestratorModel(value, label)) {
      clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: true });
    }
    await persistMainWorkspaceDefault(defaultPatch);
    renderAcpModelEffortPill();
    toast(`已保存${lc.sessionKey === 'main' ? '工作区默认' : '预选'}${configId === 'model' ? '模型' : '思考等级'}「${label}」，将在发送下一轮指令时生效`);
    return;
  }

  lc._switchingAcpConfig = true;
  renderAcpModelEffortPill();
  try {
    await sendConsoleCommand({
      action: 'SET_SESSION_CONFIG_OPTION',
      session_key: lc.sessionKey,
      config_id: configId,
      value,
    });
    if (configId === 'model') {
      const prevEffectiveModel = bucket.currentModel || snapSess?.current_model || '';
      bucket.currentModel = value;
      bucket.currentModelName = label;
      bucket.pendingModel = '';
      if (snapSess) {
        snapSess.current_model = value;
        snapSess.current_model_name = label;
      }
      if (isOrchestratorModel(value, label)) {
        clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: true });
      } else if (prevEffectiveModel && prevEffectiveModel !== value) {
        clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: false, clearAvailable: true });
      }
    } else if (configId === 'thought_level') {
      bucket.currentThoughtLevel = value;
      bucket.currentThoughtLevelName = label;
      bucket.pendingThoughtLevel = '';
      bucket._thoughtLevelCleared = false;
      if (snapSess) {
        snapSess.current_thought_level = value;
        snapSess.current_thought_level_name = label;
      }
    }
    if (lc.sessionKey === 'main') {
      syncWorkspaceAcpCache({
        default_acp_model:
          configId === 'model'
            ? value
            : lc.detail?.workspace?.default_acp_model ?? bucket.currentModel ?? null,
        default_acp_thought_level:
          configId === 'model' && isOrchestratorModel(value, label)
            ? null
            : configId === 'thought_level'
              ? value
              : lc.detail?.workspace?.default_acp_thought_level ?? null,
      });
    }
    const snap = await api.getWorkspaceRuntime(lc.wsId, 50).catch(() => null);
    if (snap && state.liveConsole.wsId === lc.wsId) {
      state.liveConsole.snapshot = snap;
      const curSess = Array.isArray(snap.sessions)
        ? snap.sessions.find(s => s.session_key === lc.sessionKey)
        : null;
      if (curSess) {
        applyAcpModelEffortPayload(bucket, null, curSess, true, lc.sessionKey);
      }
    }
    toast(`已切换${configId === 'model' ? '模型' : '思考等级'}为「${label}」`);
  } catch (err) {
    const msg = String(err?.message || '');
    if (msg.includes('not active on node') || msg.includes('not alive')) {
      if (configId === 'model' && isOrchestratorModel(value, label)) {
        clearAcpSessionThoughtState(bucket, snapSess, { clearCurrent: true, clearAvailable: true });
      }
      await persistMainWorkspaceDefault(defaultPatch);
      toast(`已保存${lc.sessionKey === 'main' ? '工作区默认' : '预选'}${configId === 'model' ? '模型' : '思考等级'}「${label}」，将在发送下一轮指令时生效`);
    } else {
      bucket.pendingModel = prevPendingModel;
      bucket.pendingThoughtLevel = prevPendingThoughtLevel;
      bucket._modelCleared = prevModelCleared;
      bucket._thoughtLevelCleared = prevCleared;
      bucket._thoughtLevelsCleared = prevLevelsCleared;
      toast(`切换${configId === 'model' ? '模型' : '思考等级'}失败：${msg}`, true);
    }
  } finally {
    lc._switchingAcpConfig = false;
    renderAcpModelEffortPill();
  }
});
document.getElementById('wc-perm-select')?.addEventListener('change', e => {
  state.liveConsole.permissionMode = e.target.value;
  toast(`ACP 权限策略已设为 ${e.target.value}`);
});
async function completeActiveAcpSession() {
  const lc = state.liveConsole;
  if (!ensureLiveConsoleInteractive()) return;
  const items = lc.detail?.items || [];
  const idleItem = items.find(
    it =>
      it.driver_mode === 'ACP_AGENT' &&
      it.status === 'SESSION_IDLE' &&
      (it.driver_config?.session_key || 'main') === lc.sessionKey
  );
  if (!idleItem) {
    toast('未找到当前会话挂起的 ACP 执行项', true);
    return;
  }
  const doComplete = async () => {
    try {
      await sendConsoleCommand({
        action: 'COMPLETE_SESSION_TURN',
        session_key: lc.sessionKey,
        item_id: idleItem.item_id,
      });
      toast(`已结束会话 ${lc.sessionKey}`);
      await refreshData();
      await openLiveConsole(lc.wsId, { sessionKey: lc.sessionKey, channel: 'acp' });
    } catch (err) {
      toast(err.message, true);
    }
  };
  if (lc.sessionKey === 'main') {
    openConfirm({
      title: '确认结束主会话 main',
      sub: '将释放当前常驻 ACP 会话进程',
      message: '结束后下次发送消息将重新启动新的 main 会话（历史记录会保留）。确认结束？',
      target: lc.wsId || 'main',
      confirmText: '确认结束',
      danger: true,
      onConfirm: doComplete,
    });
    return;
  }
  await doComplete();
}

document.getElementById('wc-complete-session-btn')?.addEventListener('click', completeActiveAcpSession);
document.getElementById('wc-more-complete-session')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  completeActiveAcpSession();
});
document.getElementById('wc-more-refresh-status')?.addEventListener('click', async () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  if (state.liveConsole.wsId) {
    await refreshConsoleRuntimeSnapshotAsync(state.liveConsole.wsId, {
      reloadHistory: true,
      reconnectSse: true,
    });
    toast('已同步最新执行状态');
  }
});
document.getElementById('wc-more-switch-pty')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  state.liveConsole.channel = 'pty';
  renderConsoleOutput();
});
document.getElementById('wc-more-switch-acp')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  state.liveConsole.channel = 'acp';
  renderConsoleOutput();
});
document.getElementById('wc-more-reconnect')?.addEventListener('click', async () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  if (!state.liveConsole.interactive) {
    if (state.liveConsole.wsId) await openLiveConsole(state.liveConsole.wsId);
    return;
  }
  connectConsoleSse();
});
document.getElementById('wc-more-raw-logs')?.addEventListener('click', () => {
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  const lc = state.liveConsole;
  const subEl = document.getElementById('raw-log-sub');
  const bodyEl = document.getElementById('raw-log-body');
  if (subEl) subEl.textContent = `${lc.wsId || '--'} · session=${lc.sessionKey}`;
  if (bodyEl) bodyEl.textContent = (lc.rawEvents || []).join('\n') || '(暂无原始事件日志)';
  openModal('raw-log-modal');
});
document.getElementById('wc-more-release-host')?.addEventListener('click', async () => {
  setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  const lc = state.liveConsole;
  if (!lc.wsId) return;
  openConfirm({
    title: '确认释放节点托管',
    sub: '将工作区解绑并退回待调度池',
    message: '释放托管后当前运行中终端将终止，工作区退回待调度池等待下次按需调度。',
    target: lc.wsId,
    confirmText: '确认释放',
    danger: true,
    onConfirm: releaseWorkspaceHost,
  });
});
document.getElementById('wc-pty-ctrlc-btn')?.addEventListener('click', async () => {
  if (!ensureLiveConsoleInteractive()) return;
  try {
    await sendConsoleCommand({ action: 'INTERRUPT', item_id: state.liveConsole.activeItemId });
    toast('已发送 Ctrl+C 中断信号');
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('wc-pty-ctrld-btn')?.addEventListener('click', async () => {
  if (!ensureLiveConsoleInteractive()) return;
  if (!state.liveConsole.activeItemId) {
    toast('当前没有运行中的 PTY 执行项', true);
    return;
  }
  try {
    await sendConsoleCommand({
      action: 'RAW_STDIN',
      item_id: state.liveConsole.activeItemId,
      input_text: '\u0004',
      append_newline: false,
      close_stdin_eof: true,
    });
    toast('已发送 EOF (Ctrl+D)');
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('wc-pty-clear-btn')?.addEventListener('click', () => {
  state.liveConsole.chunks = [];
  renderConsoleOutput();
  toast('已清屏本地输出显示');
});
document.getElementById('wc-pty-download-btn')?.addEventListener('click', () => {
  const lc = state.liveConsole;
  const txt = (lc.chunks || []).map(c => c.text || '').join('');
  downloadFile(`${lc.wsId || 'workspace'}-pty.log`, txt, 'text/plain');
});
document.getElementById('wc-pty-quick-launch-btn')?.addEventListener('click', async () => {
  const w = getConsoleWorkspace();
  await launchOnDemandPtyShell(resolveDefaultPtyCommand(w));
});
document.getElementById('wc-stop-turn-btn')?.addEventListener('click', async () => {
  if (!ensureLiveConsoleInteractive()) return;
  const st = deriveAcpExecutionStatus();
  const targetItemId = st.itemId || state.liveConsole.activeItemId;
  try {
    await sendConsoleCommand({ action: 'INTERRUPT', item_id: targetItemId });
    if (!state.liveConsole.sse) {
      state.liveConsole.turnStreaming = false;
      renderWorkspaceConsoleControls();
    }
    toast('已发送中断信号，等待当前轮收尾');
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('wc-pty-size')?.addEventListener('change', async e => {
  if (!ensureLiveConsoleInteractive()) return;
  const [cols, rows] = String(e.target.value || '120x36').split('x').map(Number);
  try {
    await sendConsoleCommand({ action: 'RESIZE_PTY', cols: cols || 120, rows: rows || 36 });
  } catch (err) {
    toast(err.message, true);
  }
});
(() => {
  const inp = document.getElementById('wc-composer-input');
  const form = document.getElementById('wc-composer-form');
  const resizeTa = () => {
    if (!inp) return;
    inp.style.height = 'auto';
    inp.style.height = `${Math.min(140, Math.max(38, inp.scrollHeight))}px`;
  };
  inp?.addEventListener('input', () => {
    state.liveConsole.inputHistoryIdx = -1;
    resizeTa();
  });
  inp?.addEventListener('keydown', e => {
    if (e.isComposing || e.keyCode === 229) return;
    if (e.key === 'ArrowUp' && !e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey) {
      const val = String(inp.value || '');
      const selStart = inp.selectionStart ?? 0;
      const selEnd = inp.selectionEnd ?? 0;
      const onFirstLine = selStart === selEnd && !val.slice(0, selStart).includes('\n');
      if (onFirstLine) {
        const hist = getConsoleInputHistoryList(state.liveConsole.wsId);
        if (hist.length > 0) {
          e.preventDefault();
          const lc = state.liveConsole;
          if (lc.inputHistoryIdx < 0) {
            lc.inputHistoryDraft = val;
            lc.inputHistoryIdx = hist.length - 1;
          } else if (lc.inputHistoryIdx > 0) {
            lc.inputHistoryIdx -= 1;
          }
          inp.value = hist[lc.inputHistoryIdx] || '';
          resizeTa();
          inp.setSelectionRange(0, 0);
          return;
        }
      }
    }
    if (e.key === 'ArrowDown' && !e.shiftKey && !e.ctrlKey && !e.metaKey && !e.altKey) {
      const lc = state.liveConsole;
      if (lc.inputHistoryIdx >= 0) {
        const val = String(inp.value || '');
        const selStart = inp.selectionStart ?? 0;
        const selEnd = inp.selectionEnd ?? 0;
        const onLastLine = selStart === selEnd && !val.slice(selEnd).includes('\n');
        if (onLastLine) {
          const hist = getConsoleInputHistoryList(lc.wsId);
          e.preventDefault();
          if (lc.inputHistoryIdx + 1 < hist.length) {
            lc.inputHistoryIdx += 1;
            inp.value = hist[lc.inputHistoryIdx] || '';
          } else {
            lc.inputHistoryIdx = -1;
            inp.value = lc.inputHistoryDraft || '';
            lc.inputHistoryDraft = '';
          }
          resizeTa();
          const endPos = inp.value.length;
          inp.setSelectionRange(endPos, endPos);
          return;
        }
      }
    }
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault();
      form?.requestSubmit();
    }
  });
  const attachBtn = document.getElementById('wc-composer-attach-btn');
  const fileInp = document.getElementById('wc-composer-file-input');
  attachBtn?.addEventListener('click', () => {
    const cap = getConsoleAttachCapability();
    if (!cap.ok) {
      toast(cap.reason, true);
      return;
    }
    fileInp?.click();
  });
  fileInp?.addEventListener('change', e => {
    addConsolePendingFiles(e.target.files);
    e.target.value = '';
  });
  inp?.addEventListener('paste', e => {
    if (state.liveConsole.channel === 'pty') return;
    const items = Array.from(e.clipboardData?.items || []);
    const pastedFiles = [];
    for (const it of items) {
      if (it.kind === 'file') {
        const f = it.getAsFile();
        if (f) pastedFiles.push(f);
      }
    }
    if (pastedFiles.length > 0) {
      e.preventDefault();
      addConsolePendingFiles(pastedFiles);
    }
  });
  form?.addEventListener('dragover', e => {
    if (state.liveConsole.channel === 'pty') return;
    if (Array.from(e.dataTransfer?.types || []).includes('Files')) {
      e.preventDefault();
      form.classList.add('ring-2', 'ring-indigo-400', 'bg-indigo-50/40');
    }
  });
  form?.addEventListener('dragleave', () => {
    form.classList.remove('ring-2', 'ring-indigo-400', 'bg-indigo-50/40');
  });
  form?.addEventListener('drop', e => {
    form.classList.remove('ring-2', 'ring-indigo-400', 'bg-indigo-50/40');
    if (state.liveConsole.channel === 'pty') return;
    const files = Array.from(e.dataTransfer?.files || []);
    if (files.length > 0) {
      e.preventDefault();
      addConsolePendingFiles(files);
    }
  });
  form?.addEventListener('submit', async e => {
    e.preventDefault();
    if (state.liveConsole._uploadingAttachments) return;
    const submitWsId = state.liveConsole.wsId;
    if (!submitWsId) return;
    const txt = inp?.value ?? '';
    const pendingAtts = Array.isArray(state.liveConsole.pendingAttachments)
      ? [...state.liveConsole.pendingAttachments]
      : [];
    if (!txt.trim() && pendingAtts.length === 0 && state.liveConsole.channel !== 'pty') return;
    if (state.liveConsole.channel === 'pty') {
      if (!ensureLiveConsoleInteractive()) return;
      if (!state.liveConsole.activeItemId) {
        toast('当前没有运行中的 PTY 执行项', true);
        return;
      }
      try {
        await sendConsoleCommand({
          action: 'RAW_STDIN',
          item_id: state.liveConsole.activeItemId,
          input_text: txt,
          append_newline: true,
          close_stdin_eof: false,
        });
        if (txt.trim()) {
          recordConsoleInputHistory(submitWsId, txt);
        }
        state.liveConsole.inputHistoryIdx = -1;
        state.liveConsole.inputHistoryDraft = '';
        if (inp) {
          inp.value = '';
          resizeTa();
        }
      } catch (err) {
        toast(err.message, true);
      }
      return;
    }
    let uploadedRefs = pendingAtts.filter(a => a.uploadedRef && !a.file).map(a => a.uploadedRef);
    const toUpload = pendingAtts.filter(a => a.file);
    if (toUpload.length > 0) {
      state.liveConsole._uploadingAttachments = true;
      renderWorkspaceConsoleControls();
      try {
        const fd = new FormData();
        toUpload.forEach(a => fd.append('files', a.file, a.file.name || 'attachment'));
        const up = await api.uploadWorkspaceChatAttachments(submitWsId, fd);
        const freshRefs = Array.isArray(up?.attachments) ? up.attachments : [];
        uploadedRefs = [...uploadedRefs, ...freshRefs];
      } catch (err) {
        const msg = String(err?.message || '');
        if (/not bound to a running node|workspace .* is unbound/i.test(msg)) {
          toast('工作区尚未绑定在线节点，请先发送首条文本指令拉起节点后再附带图片/文件', true);
        } else {
          toast(`上传对话附件失败: ${msg}`, true);
        }
        return;
      } finally {
        state.liveConsole._uploadingAttachments = false;
        if (state.liveConsole.open && state.liveConsole.wsId === submitWsId) {
          renderWorkspaceConsoleControls();
        }
      }
      if (!state.liveConsole.open || state.liveConsole.wsId !== submitWsId) {
        return;
      }
    }
    if (pendingAtts.length > 0) {
      clearConsolePendingAttachments();
    }
    if (txt.trim()) {
      recordConsoleInputHistory(submitWsId, txt);
    }
    state.liveConsole.inputHistoryIdx = -1;
    state.liveConsole.inputHistoryDraft = '';
    if (inp) {
      inp.value = '';
      resizeTa();
    }
    state.liveConsole.autoFollow = true;
    state.liveConsole.hasUnreadBelow = false;
    await submitAcpWorkspaceTurn(txt, { attachments: uploadedRefs });
  });

  const vp = document.getElementById('wc-primary-viewport');
  const jumpBtn = document.getElementById('wc-jump-bottom-btn');
  const cancelSmoothJump = () => {
    if (state.liveConsole?._jumpingBottomUntil) {
      state.liveConsole._jumpingBottomUntil = 0;
      clearTimeout(state.liveConsole._jumpBottomFallbackTimer);
      state.liveConsole._jumpBottomFallbackTimer = null;
      state.liveConsole.autoFollow = false;
      syncConsoleJumpBottomBtn();
    }
  };
  vp?.addEventListener(
    'toggle',
    e => {
      const det = e.target;
      if (!det || det.tagName !== 'DETAILS') return;
      const lc = state.liveConsole;
      if (!lc || lc.channel !== 'acp') return;
      let turnKey = null;
      if (det.hasAttribute('data-turn-harvest')) {
        turnKey = det.getAttribute('data-turn-harvest');
        lc._openHarvest = lc._openHarvest || {};
        lc._openHarvest[turnKey] = Boolean(det.open);
        if (det.getAttribute('data-harvest-quiet') === '1') {
          det.classList.toggle('hidden', !det.open);
        }
      } else if (det.hasAttribute('data-turn-sysctx')) {
        turnKey = det.getAttribute('data-turn-sysctx');
        lc._openSysCtx = lc._openSysCtx || {};
        lc._openSysCtx[turnKey] = Boolean(det.open);
      } else if (det.hasAttribute('data-turn-thought')) {
        turnKey = det.getAttribute('data-turn-thought');
        lc._openThoughts = lc._openThoughts || {};
        lc._openThoughts[turnKey] = Boolean(det.open);
      }
      if (turnKey != null) {
        const cardNode = det.closest?.('[data-turn-card]');
        const bucket = lc.turnsBySession?.[lc.sessionKey];
        const t = bucket?.turns?.[turnKey] || bucket?.turns?.[Number(turnKey)];
        if (cardNode && t) {
          const execById = new Map((lc.executions || []).map(ex => [ex.exec_id, ex]));
          const nextSig = computeAcpTurnRenderSig(t, lc, getConsoleWorkspace(), execById);
          if (nextSig !== null) cardNode._turnSig = nextSig;
        }
      }
    },
    true
  );
  vp?.addEventListener('wheel', cancelSmoothJump, { passive: true });
  vp?.addEventListener('touchstart', cancelSmoothJump, { passive: true });
  vp?.addEventListener('pointerdown', cancelSmoothJump, { passive: true });
  vp?.addEventListener('scroll', () => {
    if (!state.liveConsole.open || state.liveConsole.channel === 'idle') return;
    const dist = vp.scrollHeight - vp.scrollTop - vp.clientHeight;
    if (dist < 48) {
      state.liveConsole.autoFollow = true;
      state.liveConsole._jumpingBottomUntil = 0;
      clearTimeout(state.liveConsole._jumpBottomFallbackTimer);
      state.liveConsole._jumpBottomFallbackTimer = null;
    } else if (Date.now() >= (state.liveConsole._jumpingBottomUntil || 0)) {
      state.liveConsole.autoFollow = false;
    }
    syncConsoleJumpBottomBtn();
  }, { passive: true });
  if (vp && typeof ResizeObserver !== 'undefined') {
    const ro = new ResizeObserver(() => {
      if (state.liveConsole.open && state.liveConsole.channel !== 'idle') {
        if (state.liveConsole.autoFollow) {
          vp.scrollTop = vp.scrollHeight;
        }
        syncConsoleJumpBottomBtn();
      }
    });
    ro.observe(vp);
  }
  jumpBtn?.addEventListener('click', () => {
    scrollConsoleViewportToBottom({ smooth: true });
  });
})();

document.getElementById('close-host-drawer')?.addEventListener('click', closeHostDrawer);
document.getElementById('host-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('host-drawer-backdrop')) closeHostDrawer();
});

document.getElementById('close-update-drawer')?.addEventListener('click', closeUpdateDrawer);
document.getElementById('update-jobs-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('update-jobs-drawer-backdrop')) closeUpdateDrawer();
});

// Onboard Modal Tabs & Live Command Preview
document.querySelectorAll('.onboard-tab-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    state.onboardTab = btn.dataset.onboardTab;
    document.querySelectorAll('.onboard-tab-btn').forEach(b => {
      const active = b === btn;
      b.className = active
        ? 'onboard-tab-btn px-3 py-1.5 rounded-md font-semibold bg-white text-slate-900 shadow-sm'
        : 'onboard-tab-btn px-3 py-1.5 rounded-md font-semibold text-slate-600';
    });
    document.getElementById('onboard-auto-panel')?.classList.toggle('hidden', state.onboardTab !== 'auto');
    document.getElementById('new-node-form')?.classList.toggle('hidden', state.onboardTab !== 'manual');
    document.getElementById('onboard-uninstall-panel')?.classList.toggle('hidden', state.onboardTab !== 'uninstall');
    if (state.onboardTab === 'uninstall') {
      updateUninstallCommandPreview();
    }
  });
});

document.querySelectorAll('.un-os-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    state.unOsMode = btn.dataset.unOs;
    document.querySelectorAll('.un-os-btn').forEach(b => {
      const active = b === btn;
      b.className = active
        ? 'un-os-btn px-2.5 py-1 rounded-md font-semibold bg-white text-slate-900 shadow-sm'
        : 'un-os-btn px-2.5 py-1 rounded-md font-semibold text-slate-600';
    });
    updateUninstallCommandPreview();
  });
});

['un-role', 'un-source', 'un-control-url', 'un-node-id', 'un-deregister', 'un-purge'].forEach(id => {
  const el = document.getElementById(id);
  el?.addEventListener('input', updateUninstallCommandPreview);
  el?.addEventListener('change', updateUninstallCommandPreview);
});

document.getElementById('un-copy-btn')?.addEventListener('click', () => {
  const text = document.getElementById('un-cmd-preview')?.textContent || '';
  copyTextWithFallback(text).then(
    () => toast('已复制卸载命令到剪贴板'),
    () => toast('复制失败，请手动选中命令复制', true)
  );
});

document.querySelectorAll('.os-mode-btn').forEach(btn => {
  btn.addEventListener('click', () => {
    state.osCmdMode = btn.dataset.osMode;
    const portEl = document.getElementById('ob-port');
    if (portEl) {
      if (state.osCmdMode === 'wsl' && portEl.value.trim() === '8081') {
        portEl.value = '8082';
      } else if (state.osCmdMode !== 'wsl' && portEl.value.trim() === '8082') {
        portEl.value = '8081';
      }
    }
    document.querySelectorAll('.os-mode-btn').forEach(b => {
      const active = b === btn;
      b.className = active
        ? 'os-mode-btn px-2.5 py-1 rounded-md font-semibold bg-white text-slate-900 shadow-sm'
        : 'os-mode-btn px-2.5 py-1 rounded-md font-semibold text-slate-600';
    });
    updateOnboardCommandPreview();
  });
});

['ob-control-url', 'ob-port', 'ob-node-id', 'ob-node-name', 'ob-zone', 'ob-slots', 'ob-data-dir', 'ob-deploy-source', 'ob-run-mode'].forEach(id => {
  const el = document.getElementById(id);
  el?.addEventListener('input', updateOnboardCommandPreview);
  el?.addEventListener('change', updateOnboardCommandPreview);
});

document.getElementById('ob-copy-btn')?.addEventListener('click', () => {
  const text = document.getElementById('ob-cmd-preview')?.textContent || '';
  copyTextWithFallback(text).then(
    () => toast('已复制安装/启动命令到剪贴板'),
    () => toast('复制失败，请手动选中命令复制', true)
  );
});

// Delegated Submit Handlers for Dynamic Console & Workspace Detail Forms
document.addEventListener('submit', async e => {
  const ftForm = e.target.closest('#lc-free-text-form');
  if (ftForm) {
    e.preventDefault();
    if (!ensureLiveConsoleInteractive()) return;
    const val = document.getElementById('lc-free-text-val')?.value ?? '';
    const inter = state.liveConsole.pendingInteraction;
    if (!inter) return;
    try {
      await sendConsoleCommand({
        action: 'ANSWER_INTERACTION',
        item_id: inter.item_id,
        interaction_id: inter.interaction_id,
        response: { text: val },
      });
      state.liveConsole.pendingInteraction = null;
      renderConsoleInteraction();
      toast('已提交交互输入');
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }

  const spForm = e.target.closest('#lc-struct-params-form');
  if (spForm) {
    e.preventDefault();
    if (!ensureLiveConsoleInteractive()) return;
    const raw = document.getElementById('lc-struct-params-val')?.value || '{}';
    const inter = state.liveConsole.pendingInteraction;
    if (!inter) return;
    try {
      const parsed = JSON.parse(raw);
      await sendConsoleCommand({
        action: 'ANSWER_INTERACTION',
        item_id: inter.item_id,
        interaction_id: inter.interaction_id,
        response: parsed,
      });
      state.liveConsole.pendingInteraction = null;
      renderConsoleInteraction();
      toast('已提交结构化参数');
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }

  const quickAddForm = e.target.closest('#wd-quick-add-form');
  if (quickAddForm) {
    e.preventDefault();
    const wsId = quickAddForm.dataset.wsId;
    const name = document.getElementById('qt-name')?.value.trim();
    const cmd = document.getElementById('qt-cmd')?.value.trim();
    if (!name || !cmd) {
      toast('请填写执行项名称和执行命令', true);
      return;
    }
    const selVal = document.getElementById('qt-task-select')?.value || '__auto__';
    const driverMode = document.getElementById('qt-driver')?.value || 'PTY_CONSOLE';
    const hook = document.getElementById('qt-hook')?.value.trim() || null;
    const resumable = Boolean(document.getElementById('qt-resumable')?.checked);
    const crossPlatform = Boolean(document.getElementById('qt-cross')?.checked);
    const deps = [...document.querySelectorAll('.qt-dep-cb:checked')].map(c => c.value);

    try {
      let taskId = selVal;
      if (taskId === '__auto__') {
        const w = state.wsDetail?.workspace;
        const createdTask = await api.createWorkTask(wsId, {
          name: '主执行序列',
          goal_description: w?.common_goal || '',
          priority: w?.priority || 'P1',
        });
        taskId = createdTask.task_id;
      }
      let driverConfig = null;
      if (driverMode === 'ACP_AGENT') {
        driverConfig = {
          agent_profile: document.getElementById('qt-acp-profile')?.value || 'agy',
          session_mode: document.getElementById('qt-acp-mode')?.value || 'MULTI_TURN',
          session_key: (document.getElementById('qt-acp-key')?.value || 'main').trim() || 'main',
          permission_mode: document.getElementById('qt-acp-perm')?.value || 'AUTO_IN_WORKSPACE',
          prompt: cmd,
        };
      }
      await api.createTaskItem(wsId, taskId, {
        name,
        exec_command: cmd,
        driver_mode: driverMode,
        ...(driverConfig ? { driver_config: driverConfig } : {}),
        depends_on: deps,
        quiesce_hook_cmd: hook,
        resumable,
        cross_platform: crossPlatform,
      });
      toast('已添加执行项');
      await openWsDetail(wsId);
      await refreshData();
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }
});

// Delegated Click Actions
document.addEventListener('click', async e => {
  const closeBtn = e.target.closest('[data-close-modal]');
  if (closeBtn) {
    closeWsRowMenu();
    closeModal(closeBtn.dataset.closeModal);
    return;
  }
  if (!e.target.closest('#wc-more-menu') && !e.target.closest('#wc-more-btn')) {
    setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  }
  if (!e.target.closest('#wc-ws-manage-menu') && !e.target.closest('#wc-ws-manage-btn')) {
    setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
  }
  const openExecEl = e.target.closest('[data-open-exec]');
  if (openExecEl) {
    state.liveConsole.selectedExecId = openExecEl.dataset.openExec;
    state.liveConsole.toolsPaneOpen = true;
    renderWorkspaceConsoleControls();
    renderToolsPane();
    return;
  }
  const selExecEl = e.target.closest('[data-select-exec]');
  if (selExecEl) {
    state.liveConsole.selectedExecId = selExecEl.dataset.selectExec;
    renderToolsPane();
    return;
  }
  const tfBtn = e.target.closest('[data-tools-filter]');
  if (tfBtn) {
    state.liveConsole.toolsFilter = tfBtn.dataset.toolsFilter;
    renderToolsPane();
    return;
  }
  const kpiBtn = e.target.closest('[data-kpi-tab]');
  if (kpiBtn) {
    const tab = kpiBtn.dataset.kpiTab;
    const statusFilter = kpiBtn.dataset.kpiFilter;
    if (tab === 'workspaces' && statusFilter) {
      const qEl = document.getElementById('filter-q');
      const stEl = document.getElementById('filter-status');
      const prEl = document.getElementById('filter-priority');
      const ndEl = document.getElementById('filter-node');
      const gpEl = document.getElementById('filter-group');
      if (qEl) qEl.value = '';
      if (prEl) prEl.value = 'all';
      if (ndEl) ndEl.value = 'all';
      if (gpEl) gpEl.value = 'all';
      if (stEl) stEl.value = statusFilter;
      switchTab('workspaces');
      refreshData();
      return;
    }
    if (tab) {
      switchTab(tab);
      return;
    }
  }
  const btn = e.target.closest('[data-action]');
  if (btn?.dataset.action === 'toggle-ws-menu') {
    const id = btn.dataset.id;
    if (state.openRowMenuWsId === id) {
      closeWsRowMenu();
    } else {
      openWsRowMenu(id, btn);
    }
    return;
  }
  if (!e.target.closest('#ws-row-menu')) {
    closeWsRowMenu();
  }
  if (e.target.id === 'overview-update-open-btn') {
    openUpdateDrawer();
    return;
  }
  if (e.target.id === 'overview-update-dismiss-btn') {
    state.updateBannerDismissed = true;
    renderOverview();
    return;
  }
  if (!btn) return;
  if (btn.closest('#ws-row-menu')) {
    closeWsRowMenu();
  }
  const action = btn.dataset.action;
  try {
    if (action === 'open-detail') {
      await openWsDetail(btn.dataset.id);
    } else if (action === 'open-patch') {
      openPatchWorkspaceModal(btn.dataset.id);
    } else if (action === 'open-topo-migrations') {
      switchTab('topology');
      setTopoSubView('migrations');
    } else if (action === 'copy-text') {
      const txt = btn.dataset.copy ?? '';
      await copyTextWithFallback(txt);
      toast('已复制到剪贴板');
    } else if (action === 'copy-md-code') {
      const pre = btn.closest('.md-code-wrap')?.querySelector('pre code');
      if (pre) {
        await copyTextWithFallback(pre.textContent || '');
        toast('已复制代码块');
      }
    } else if (action === 'edit-item') {
      state.wdEditingItemId = btn.dataset.id;
      renderWsDetail({ preserveForm: true });
    } else if (action === 'cancel-edit-item') {
      state.wdEditingItemId = null;
      renderWsDetail({ preserveForm: true });
    } else if (action === 'wc-retry-turn') {
      const prompt = btn.dataset.prompt || '';
      if (prompt) await submitAcpWorkspaceTurn(prompt);
    } else if (action === 'wc-open-ws-file') {
      const wsId = btn.dataset.wsId || state.liveConsole.wsId || (feState.open ? feState.wsId : '') || '';
      const filePath = btn.dataset.path || '';
      const scope = btn.dataset.scope || 'workspace';
      const source = btn.dataset.source || 'auto';
      if (wsId && filePath) {
        const forceExplorer = Boolean(e.ctrlKey || e.metaKey || e.shiftKey);
        if (!forceExplorer && isRichPreviewableKind(feDetectKind(filePath))) {
          await openQuickFilePreview(wsId, { path: filePath, scope, source });
        } else {
          const modalEl = document.getElementById('ws-file-preview-modal');
          if (modalEl && !modalEl.classList.contains('hidden')) {
            closeModal('ws-file-preview-modal');
          }
          if (state.liveConsole.fullscreen) {
            state.liveConsole.fullscreen = false;
            syncWorkspaceConsoleHeaderMeta();
          }
          await openWorkspaceFilesView(wsId, { path: filePath, scope });
        }
      }
    } else if (action === 'wc-toggle-turn-execs') {
      const turnNum = Number(btn.dataset.turn);
      state.liveConsole._expandedExecTurns = state.liveConsole._expandedExecTurns || {};
      state.liveConsole._expandedExecTurns[turnNum] = !state.liveConsole._expandedExecTurns[turnNum];
      renderConsoleOutput();
    } else if (action === 'wc-toggle-turn-harvest') {
      const turnNum = btn.dataset.turn;
      const lc = state.liveConsole;
      lc._openHarvest = lc._openHarvest || {};
      const nextOpen = !Boolean(lc._openHarvest[turnNum]);
      lc._openHarvest[turnNum] = nextOpen;
      const cardNode = btn.closest?.('[data-turn-card]');
      const det = Array.from(cardNode?.querySelectorAll?.('details[data-turn-harvest]') || []).find(
        el => el.getAttribute('data-turn-harvest') === String(turnNum)
      );
      if (det) {
        det.open = nextOpen;
        if (det.getAttribute('data-harvest-quiet') === '1') {
          det.classList.toggle('hidden', !nextOpen);
        }
        btn.setAttribute('aria-expanded', nextOpen ? 'true' : 'false');
        btn.className = `inline-flex items-center gap-1 px-1.5 py-0.5 rounded border ${
          nextOpen
            ? 'border-emerald-300 bg-emerald-50 text-emerald-700'
            : 'border-slate-200 bg-white hover:bg-slate-50 text-slate-500 hover:text-slate-700'
        }`;
        btn.title = `结构化收割已通过 (PASS)，点击${nextOpen ? '收起' : '展开'}收割明细`;
        const arrowEl = btn.lastElementChild;
        if (arrowEl) arrowEl.textContent = nextOpen ? '▾' : '▸';
        const bucket = lc.turnsBySession?.[lc.sessionKey];
        const t = bucket?.turns?.[turnNum] || bucket?.turns?.[Number(turnNum)];
        if (cardNode && t) {
          const execById = new Map((lc.executions || []).map(ex => [ex.exec_id, ex]));
          const nextSig = computeAcpTurnRenderSig(t, lc, getConsoleWorkspace(), execById);
          if (nextSig !== null) cardNode._turnSig = nextSig;
        }
      } else {
        renderConsoleOutput();
      }
    } else if (action === 'wc-select-queue') {
      const idx = Number(btn.dataset.idx);
      const q = state.liveConsole.queuedPrompts || [];
      if (idx >= 0 && idx < q.length) {
        state.liveConsole.selectedQueueIdx = idx;
        renderConsolePromptQueueBar();
      }
    } else if (action === 'wc-send-selected-queue-now') {
      const q = state.liveConsole.queuedPrompts || [];
      const idx = Math.min(Math.max(0, Number(state.liveConsole.selectedQueueIdx || 0)), q.length - 1);
      if (idx >= 0 && idx < q.length) {
        await sendUrgentAcpWorkspaceTurn(q[idx], { fromQueueIdx: idx });
      }
    } else if (action === 'wc-send-queued-now') {
      const idx = Number(btn.dataset.idx);
      const q = state.liveConsole.queuedPrompts || [];
      if (idx >= 0 && idx < q.length) {
        await sendUrgentAcpWorkspaceTurn(q[idx], { fromQueueIdx: idx });
      }
    } else if (action === 'wc-edit-queue') {
      const idx = Number(btn.dataset.idx);
      const q = state.liveConsole.queuedPrompts || [];
      if (idx >= 0 && idx < q.length) {
        const [item] = q.splice(idx, 1);
        if (idx === 0 && state.liveConsole._urgentInterrupting) {
          state.liveConsole._urgentInterrupting = false;
          state.liveConsole._urgentSeq = (state.liveConsole._urgentSeq || 0) + 1;
        }
        state.liveConsole.selectedQueueIdx = Math.min(state.liveConsole.selectedQueueIdx || 0, Math.max(0, q.length - 1));
        const inp = document.getElementById('wc-composer-input');
        const normItem = normalizeQueuedPromptItem(item);
        clearConsolePendingAttachments();
        if (Array.isArray(normItem.attachments) && normItem.attachments.length > 0) {
          state.liveConsole.pendingAttachments = normItem.attachments.map(ref => ({
            id: makeKey('att'),
            file: null,
            uploadedRef: ref,
            isImg: String(ref.mime_type || '').startsWith('image/'),
            previewUrl: null,
          }));
        }
        if (inp) {
          inp.value = normItem.text;
          inp.dispatchEvent(new Event('input'));
          inp.focus();
        }
        renderConsoleOutput();
      }
    } else if (action === 'wc-remove-pending-att') {
      const idx = Number(btn.dataset.idx);
      const list = state.liveConsole.pendingAttachments || [];
      if (idx >= 0 && idx < list.length) {
        const [rm] = list.splice(idx, 1);
        if (rm?.previewUrl) {
          try { URL.revokeObjectURL(rm.previewUrl); } catch (_) {}
        }
        renderConsoleComposerAttachments();
      }
    } else if (action === 'wc-open-turn-att') {
      const target = resolveTurnAttachmentTarget(btn.dataset.path);
      const wsId = state.liveConsole.wsId;
      if (target && wsId) {
        const forceExplorer = Boolean(e.ctrlKey || e.metaKey || e.shiftKey);
        if (!forceExplorer && isRichPreviewableKind(feDetectKind(target.path))) {
          await openQuickFilePreview(wsId, {
            scope: target.scope,
            path: target.path,
            source: target.source,
          });
        } else {
          if (state.liveConsole.fullscreen) {
            state.liveConsole.fullscreen = false;
            syncWorkspaceConsoleHeaderMeta();
          }
          await openWorkspaceFilesView(wsId, { scope: target.scope, path: target.path });
        }
      }
    } else if (action === 'wc-cancel-queue') {
      const idx = Number(btn.dataset.idx);
      const q = state.liveConsole.queuedPrompts || [];
      if (idx >= 0 && idx < q.length) {
        q.splice(idx, 1);
        if (idx === 0 && state.liveConsole._urgentInterrupting) {
          state.liveConsole._urgentInterrupting = false;
          state.liveConsole._urgentSeq = (state.liveConsole._urgentSeq || 0) + 1;
        }
        state.liveConsole.selectedQueueIdx = Math.min(state.liveConsole.selectedQueueIdx || 0, Math.max(0, q.length - 1));
        renderConsoleOutput();
      }
    } else if (action === 'open-files') {
      await openWorkspaceFilesView(btn.dataset.id);
    } else if (action === 'open-console') {
      await openLiveConsole(btn.dataset.id, btn.dataset.session ? { sessionKey: btn.dataset.session, channel: 'acp' } : {});
    } else if (action === 'wc-start-acp') {
      state.liveConsole.channel = 'acp';
      renderConsoleOutput();
      document.getElementById('wc-composer-input')?.focus();
    } else if (action === 'wc-start-pty-prompt') {
      document.getElementById('wc-pty-launch-box')?.classList.remove('hidden');
      document.getElementById('wc-pty-launch-cmd')?.focus();
    } else if (action === 'wc-confirm-start-pty') {
      const cmd = document.getElementById('wc-pty-launch-cmd')?.value || resolveDefaultPtyCommand(getConsoleWorkspace());
      await launchOnDemandPtyShell(cmd);
    } else if (action === 'wc-interrupt-turn') {
      if (!ensureLiveConsoleInteractive()) return;
      const st = deriveAcpExecutionStatus();
      await sendConsoleCommand({ action: 'INTERRUPT', item_id: st.itemId || state.liveConsole.activeItemId });
      toast('已发送中断信号');
    } else if (action === 'wc-reconnect-sse') {
      if (!state.liveConsole.wsId) return;
      if (!state.liveConsole.interactive) {
        await openLiveConsole(state.liveConsole.wsId);
        return;
      }
      await connectConsoleSse();
    } else if (action === 'wc-refresh-status') {
      if (state.liveConsole.wsId) {
        await refreshConsoleRuntimeSnapshotAsync(state.liveConsole.wsId, {
          reloadHistory: true,
          reconnectSse: true,
        });
        toast('已同步最新 ACP 执行状态');
      }
    } else if (action === 'wc-switch-running-session') {
      const targetSess = btn.dataset.session || 'main';
      resetAcpTurnTimingState();
      state.liveConsole._openThoughts = {};
      state.liveConsole._openSysCtx = {};
      state.liveConsole._openHarvest = {};
      state.liveConsole._expandedExecTurns = {};
      state.liveConsole._urgentInterrupting = false;
      state.liveConsole._urgentSeq = (state.liveConsole._urgentSeq || 0) + 1;
      state.liveConsole.sessionKey = targetSess;
      ensureSessionBucket(targetSess);
      if (state.liveConsole.wsId) {
        await loadSessionHistoryIntoConsole(state.liveConsole.wsId, targetSess);
      }
      reconcileActiveAcpRuntimeState();
      renderConsoleOutput();
      toast(`已切换至运行中会话 ${targetSess}`);
    } else if (action === 'open-context') {
      await openContextDrawer(btn.dataset.id);
    } else if (action === 'preview-ctx-file') {
      await openContextDrawer(btn.dataset.wsId, btn.dataset.file);
    } else if (action === 'ctx-open-quick-preview') {
      await openQuickFilePreview(btn.dataset.wsId, {
        scope: 'workspace',
        path: btn.dataset.file,
        source: 'git',
      });
    } else if (action === 'del-ctx-file') {
      state.ctxData = await api.deleteWorkspaceContextFile(btn.dataset.wsId, btn.dataset.file);
      renderContextDrawer();
      toast(`已移除补充文档 ${btn.dataset.file}`);
      if (state.openWsId === btn.dataset.wsId) openWsDetail(btn.dataset.wsId);
      refreshData();
    } else if (action === 'preview-ws-md') {
      const ws =
        state.allWorkspaces.find(w => w.workspace_id === btn.dataset.wsId) ||
        state.workspaces.find(w => w.workspace_id === btn.dataset.wsId);
      const ctx = await api.getWorkspaceContext(btn.dataset.wsId, btn.dataset.file);
      openMdPreview(btn.dataset.file, ctx?.selected_file_content || '', {
        wsId: btn.dataset.wsId,
        scope: 'workspace',
        baseDir: feParentDir(btn.dataset.file),
        workDir: ws?.work_dir || btn.dataset.wsId,
        activeDataDir: ws?.active_data_dir || '',
        source: 'git',
        allowRelativeLinks: true,
      });
    } else if (action === 'del-ws-md') {
      await api.deleteWorkspaceContextFile(btn.dataset.wsId, btn.dataset.file);
      toast(`已移除补充文档 ${btn.dataset.file}`);
      await openWsDetail(btn.dataset.wsId);
      if (state.openCtxWsId === btn.dataset.wsId) openContextDrawer(btn.dataset.wsId);
      await refreshData();
    } else if (action === 'view-host' || action === 'inspect-node') {
      openHostDrawer(btn.dataset.id);
    } else if (action === 'open-migrate') {
      openMigrateDialog(btn.dataset.id);
    } else if (action === 'view-states') {
      await openStatesModal(btn.dataset.id);
    } else if (action === 'ws-action') {
      setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);
      await api.postWorkspaceAction(btn.dataset.id, {
        action: btn.dataset.act,
        expected_version: Number(btn.dataset.ver),
      });
      toast('工作区操作已提交');
      await refreshData();
    } else if (action === 'del-workspace') {
      const wsId = btn.dataset.id;
      openConfirm({
        title: '确认删除工作区',
        sub: '此操作不可恢复，将清除工作区元数据与任务记录',
        message: '确认删除该工作区？若当前仍在运行请先暂停或释放。',
        target: wsId,
        confirmText: '确认删除',
        danger: true,
        onConfirm: async () => {
          try {
            await api.deleteWorkspace(wsId);
            if (state.openWsId === wsId) closeWsDetail();
            if (state.openCtxWsId === wsId) closeContextDrawer();
            toast(`已删除工作区 ${wsId}`);
            await refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
    } else if (action === 'del-work-task') {
      const taskId = btn.dataset.id;
      openConfirm({
        title: '确认删除阶段',
        sub: '删除阶段将同步移除阶段内全部执行项',
        message: '确认删除该任务阶段及其子执行项？',
        target: taskId,
        confirmText: '确认删除',
        danger: true,
        onConfirm: async () => {
          try {
            await api.deleteWorkTask(taskId);
            toast(`已删除阶段 ${taskId}`);
            if (state.openWsId) await openWsDetail(state.openWsId);
            await refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
    } else if (action === 'wc-start-queued-item') {
      const itemId = btn.dataset.itemId;
      const draftId = btn.dataset.draftId || '';
      const itemStatus = btn.dataset.itemStatus || '';
      const wsId = state.liveConsole.wsId;
      const prevText = btn.textContent;
      btn.disabled = true;
      btn.textContent = '触发中...';
      try {
        if (draftId) {
          const resp = await api.triggerDraft(draftId);
          const migNote =
            resp?.migrated_session_key && resp?.session_key
              ? `（已自动隔离至会话 ${resp.session_key}）`
              : '';
          if (resp?.dispatch_state === 'QUEUED_FOR_NEXT_IDLE') {
            toast(`当前工作区执行中，已排入队尾待本轮结束后自动开始${migNote}`);
          } else if (resp?.dispatch_state === 'SCHEDULING') {
            toast(`已触发工作区调度并准备执行${migNote}`);
          } else {
            state.liveConsole._turnSubmittedAt = Date.now();
            state.liveConsole.wsStatus = 'ACTIVE';
            toast(`已触发立即执行${migNote}`);
            if (resp?.session_key && wsId) {
              ensureSessionBucket(resp.session_key);
            }
          }
        } else {
          const actName = itemStatus === 'PAUSED' ? 'RESUME' : 'START';
          await api.postTaskItemAction(itemId, { action: actName });
          const busy =
            deriveAcpExecutionStatus().isBusy ||
            ['ACTIVE', 'AWAITING_INPUT'].includes(state.liveConsole.wsStatus);
          if (!busy) {
            state.liveConsole._turnSubmittedAt = Date.now();
            state.liveConsole.wsStatus = 'ACTIVE';
          }
          toast(
            busy
              ? `当前工作区执行中，已将 ${itemId} 排入队尾待本轮结束后自动开始`
              : `已触发 ${itemId} 开始执行`
          );
        }
        if (wsId) {
          await refreshConsoleRuntimeSnapshotAsync(wsId, { reconnectSse: true });
        }
        scheduleRefreshData(200);
      } finally {
        btn.disabled = false;
        btn.textContent = prevText;
      }
    } else if (action === 'item-act') {
      const actName = btn.dataset.act;
      await api.postTaskItemAction(btn.dataset.id, { action: actName });
      const wsStatus = state.wsDetail?.workspace?.status || '';
      if (
        ['START', 'RESUME', 'RETRY'].includes(actName) &&
        ['ACTIVE', 'AWAITING_INPUT'].includes(wsStatus)
      ) {
        toast('工作区执行中，已排入待执行队列，将在当前回合结束后自动开始');
      } else {
        toast('执行项操作已提交');
      }
      if (state.openWsId) await openWsDetail(state.openWsId);
      if (state.liveConsole.open && state.liveConsole.wsId) {
        await refreshConsoleRuntimeSnapshotAsync(state.liveConsole.wsId, { reconnectSse: true });
      }
      await refreshData();
    } else if (action === 'del-item') {
      const itemId = btn.dataset.id;
      openConfirm({
        title: '确认删除执行项',
        sub: '移除后该执行项记录将不可恢复',
        message: '确认删除此执行项？',
        target: itemId,
        confirmText: '确认删除',
        danger: true,
        onConfirm: async () => {
          try {
            await api.deleteTaskItem(itemId);
            toast(`已删除执行项 ${itemId}`);
            if (state.openWsId) await openWsDetail(state.openWsId);
            await refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
    } else if (action === 'lc-answer-choice') {
      if (!ensureLiveConsoleInteractive()) return;
      const inter = state.liveConsole.pendingInteraction;
      if (!inter) return;
      await sendConsoleCommand({
        action: 'ANSWER_INTERACTION',
        item_id: inter.item_id,
        interaction_id: inter.interaction_id,
        response: { choice: btn.dataset.choice },
      });
      state.liveConsole.pendingInteraction = null;
      const decisionLower = String(btn.dataset.choice || '').toLowerCase();
      state.liveConsole.executions.forEach(ex => {
        if (ex.status === 'awaiting_approval') {
          ex.status = decisionLower.includes('reject') || decisionLower.includes('拒绝') ? 'stopped' : 'completed';
        }
      });
      renderConsoleInteraction();
      renderWorkspaceConsoleControls();
      renderToolsPane();
      toast(`已选择: ${btn.dataset.choice}`);
    } else if (action === 'lc-approve-proposals') {
      if (!ensureLiveConsoleInteractive()) return;
      const inter = state.liveConsole.pendingInteraction;
      if (!inter) return;
      const approved = btn.dataset.approve === '1'
        ? Array.from(document.querySelectorAll('input[name="lc-proposal-key"]:checked')).map(el => el.value)
        : [];
      await sendConsoleCommand({
        action: 'APPROVE_PROPOSAL',
        interaction_id: inter.interaction_id,
        approved_proposal_keys: approved,
      });
      state.liveConsole.pendingInteraction = null;
      renderConsoleInteraction();
      toast(approved.length ? `已批准 ${approved.length} 项后续步骤` : '已驳回建议步骤');
      await refreshData();
    } else if (action === 'del-node') {
      const nodeId = btn.dataset.id;
      openConfirm({
        title: '确认注销节点',
        sub: '仅允许注销未托管活跃工作区的节点',
        message: '确认从集群注册表注销该节点？宿主机进程本身不会被卸载。',
        target: nodeId,
        confirmText: '确认注销',
        danger: true,
        onConfirm: async () => {
          try {
            await api.deleteNode(nodeId);
            if (state.openHostNodeId === nodeId) closeHostDrawer();
            toast(`已注销节点 ${nodeId}`);
            await refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
      } else if (action === 'ws-res-bind') {
        const wsId = btn.dataset.wsId || btn.dataset.id;
        if (wsId) await openWsResourceBindModal({ mode: 'workspace', wsId });
      } else if (action === 'ws-res-sync') {
        const wsId = btn.dataset.wsId || btn.dataset.id;
        if (wsId) await triggerWorkspaceResourcesSync(wsId);
      } else if (action === 'check-updates') {
      state.checkingUpdates = true;
      renderUpdateStrip();
      try {
        const rel = await api.checkUpdates({ prerelease: resolveIncludePrereleases() });
        toast(`已检查最新版本：v${rel.version}`);
      } finally {
        state.checkingUpdates = false;
      }
      await refreshData();
    } else if (action === 'upgrade-control') {
      openConfirm({
        title: '确认升级控制面',
        sub: '升级前会自动备份数据库并短暂停顿重启服务',
        message: '确认执行控制面在线升级？',
        target: state.updateStatus?.latest_release?.version ? `v${state.updateStatus.latest_release.version}` : '',
        confirmText: '开始升级',
        danger: false,
        onConfirm: async () => {
          try {
            const job = await api.triggerControlUpdate({ allow_prerelease: resolveIncludePrereleases() });
            toast(`控制面升级已启动 (${job.job_id})`);
            await refreshData();
          } catch (err) {
            toast(err.message, true);
          }
        },
      });
    } else if (action === 'upgrade-node') {
      const job = await api.triggerNodeUpdate(btn.dataset.id, {});
      toast(`节点 ${btn.dataset.id} 升级已触发 (${job.job_id})`);
      await refreshData();
    } else if (action === 'upgrade-idle-nodes') {
      const res = await api.triggerBatchNodeUpdate({});
      toast(`已触发 ${res.triggered.length} 台可升级节点升级，跳过 ${res.skipped.length} 台`);
      await refreshData();
    } else if (action === 'drain-node') {
      await api.patchNode(btn.dataset.id, { admin_status: 'DRAINING' });
      toast(`已将节点 ${btn.dataset.id} 置为排空中，请迁移存量工作区后升级`);
      await refreshData();
    } else if (action === 'open-update-drawer') {
      openUpdateDrawer();
    } else if (action === 'copy-host-uninstall') {
      const text = document.getElementById('host-uninstall-cmd')?.textContent || '';
      copyTextWithFallback(text).then(
        () => toast('已复制节点卸载命令到剪贴板'),
        () => toast('复制失败，请手动选中命令复制', true)
      );
    }
  } catch (err) {
    toast(err.message, true);
  }
});

document.addEventListener('change', async e => {
  const preToggle = e.target.closest('[data-action="toggle-prerelease"]');
  if (preToggle) {
    state.includePrereleases = Boolean(preToggle.checked);
    return;
  }
  const purgeToggle = e.target.closest('[data-action="toggle-host-uninstall-purge"]');
  if (purgeToggle) {
    state.hostUninstallPurge = Boolean(purgeToggle.checked);
    if (state.openHostNodeId) {
      renderHostDrawer(state.openHostNodeId);
    }
    return;
  }
  const sel = e.target.closest('[data-action="node-admin"]');
  if (!sel) return;
  try {
    await api.patchNode(sel.dataset.id, { admin_status: sel.value });
    const admLabel = (ADMIN_META[sel.value] || { label: sel.value }).label;
    toast(`节点 ${sel.dataset.id} 状态已更新为 ${admLabel}`);
    refreshData();
  } catch (err) {
    toast(err.message, true);
    refreshData();
  }
});

document.getElementById('mig-submit-btn')?.addEventListener('click', async () => {
  const wsId = document.getElementById('mig-ws-id').value;
  const targetVal = document.getElementById('mig-target-node').value;
  const mode = document.getElementById('mig-mode').value;
  const forceTakeover = document.getElementById('mig-force-takeover').checked;
  const reason = document.getElementById('mig-reason').value || '人工定向跨节点迁移';
  try {
    const order = await api.migrateWorkspace(wsId, {
      target_node_id: targetVal || null,
      mode,
      operator: 'workbench-user',
      reason,
      force_takeover: forceTakeover,
    });
    closeModal('migrate-modal');
    toast(`已发起迁移 ${order.order_id}`);
    refreshData();
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById('new-workspace-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  if (state.cwSubmitting) return;
  const submitBtn = document.getElementById('cw-submit-btn');
  const reqId = makeKey('req');
  const name = document.getElementById('cw-name')?.value.trim() || '';
  if (!name) {
    toast('请填写工作区名称', true);
    document.getElementById('cw-name')?.focus();
    return;
  }
  const goal = document.getElementById('cw-goal')?.value.trim() || '';
  if (!goal) {
    toast('请填写工作区目标', true);
    document.getElementById('cw-goal')?.focus();
    return;
  }
  const isExt = state.cwGitSource === 'EXTERNAL';
  const baseRef = (document.getElementById('cw-ext-branch')?.value || 'main').trim() || 'main';
  const extUrl = (document.getElementById('cw-ext-url')?.value || '').trim();
  const extCred = (document.getElementById('cw-ext-cred')?.value || '').trim();
  if (isExt && !extUrl) {
    toast('请填写外部 Git 仓库 URL', true);
    document.getElementById('cw-ext-url')?.focus();
    return;
  }
  const gitSource = isExt
    ? {
        source: 'EXTERNAL',
        repo_url: extUrl,
        base_ref: baseRef,
        ...(extCred ? { credential_ref: extCred } : {}),
      }
    : { source: 'BUILTIN_MANAGED', base_ref: 'main' };

  const retMode = document.getElementById('cw-ret-mode')?.value || 'GOAL_DECLARED_FILES';
  const allowGlobs = splitCsv(document.getElementById('cw-allow-globs')?.value);
  const denyGlobs = splitCsv(document.getElementById('cw-deny-globs')?.value);
  const maxMbVal = document.getElementById('cw-max-mb')?.value.trim();
  const maxMbNum = maxMbVal ? Math.floor(Number(maxMbVal)) : 0;
  const maxFileBytes = Number.isFinite(maxMbNum) && maxMbNum > 0 ? maxMbNum * 1024 * 1024 : null;
  const retentionPolicy =
    retMode === 'CONTEXT_ONLY'
      ? { mode: 'CONTEXT_ONLY' }
      : {
          mode: 'GOAL_DECLARED_FILES',
          allow_globs: allowGlobs,
          deny_globs: denyGlobs,
          ...(maxFileBytes ? { max_file_size_bytes: maxFileBytes } : {}),
        };

  const tp = document.getElementById('cw-timeout-policy')?.value || 'KEEP_WAITING';
  const cwTimeoutSecs = Number(document.getElementById('cw-timeout-secs')?.value || 1800);
  if (tp !== 'KEEP_WAITING' && (!Number.isFinite(cwTimeoutSecs) || cwTimeoutSecs < 10)) {
    setCwAdvOpen(true);
    toast('超时时间不能小于 10 秒', true);
    document.getElementById('cw-timeout-secs')?.focus();
    return;
  }
  const timeoutPolicy =
    tp === 'KEEP_WAITING'
      ? { policy: 'KEEP_WAITING' }
      : {
          policy: tp,
          after_secs: Math.floor(cwTimeoutSecs),
        };

  const customWsId = (document.getElementById('cw-id')?.value || '').trim();
  const customWorkDir = (document.getElementById('cw-work-dir')?.value || '').trim();
  const ownerGroup = (document.getElementById('cw-group')?.value || 'default').trim() || 'default';
  const priority = document.getElementById('cw-prio')?.value || 'P1';
  const requiredSlots = Number(document.getElementById('cw-slots')?.value || 1);
  if (!Number.isFinite(requiredSlots) || requiredSlots < 1 || requiredSlots > 32) {
    setCwAdvOpen(true);
    toast('并发槽位需在 1 ~ 32 之间', true);
    document.getElementById('cw-slots')?.focus();
    return;
  }
  const diskQuotaMb = Number(document.getElementById('cw-disk')?.value || 2048);
  if (!Number.isFinite(diskQuotaMb) || diskQuotaMb < 128) {
    setCwAdvOpen(true);
    toast('磁盘配额不能小于 128 MB', true);
    document.getElementById('cw-disk')?.focus();
    return;
  }
  const affinityTags = splitCsv(document.getElementById('cw-tags')?.value);
  const allowAutoPlan = Boolean(document.getElementById('cw-auto-plan')?.checked);
  const initialNode = (document.getElementById('new-ws-node-select')?.value || '').trim() || null;

  const cmd = (document.getElementById('cw-cmd')?.value || '').trim();
  const itemName = (document.getElementById('cw-item-name')?.value || '初始执行步骤').trim() || '初始执行步骤';
  const taskTitle = (document.getElementById('cw-task-title')?.value || '主执行序列').trim() || '主执行序列';
  const driverMode = document.getElementById('cw-driver-mode')?.value || 'PTY_CONSOLE';
  const resumable = Boolean(document.getElementById('cw-resumable')?.checked);
  const crossPlatform = Boolean(document.getElementById('cw-cross-platform')?.checked);

  const cwOpenConsoleAfter = Boolean(document.getElementById('cw-open-console-after')?.checked);
  const cwAcpProfile = document.getElementById('cw-acp-profile')?.value || 'agy';
  const cwAcpSessionMode = document.getElementById('cw-acp-session-mode')?.value || 'MULTI_TURN';
  const cwAcpSessionKey = (document.getElementById('cw-acp-session-key')?.value || 'main').trim() || 'main';
  const cwAcpPerm = document.getElementById('cw-acp-perm')?.value || 'AUTO_IN_WORKSPACE';

  const seedFiles = !isExt
    ? state.cwSeedFiles.map(f => ({ path: f.targetPath, content: f.content }))
    : [];
  const pdsCreate = readProcessDataStoreForm('cw');
  if (pdsCreate.enabled && !pdsCreate.git_repo_url) {
    setCwAdvOpen(true);
    toast('启用中间数据目录时请填写远端 Git 仓库地址', true);
    document.getElementById('cw-pds-url')?.focus();
    return;
  }

  state.cwSubmitting = true;
  if (submitBtn) {
    submitBtn.disabled = true;
    submitBtn.textContent = '提交中...';
  }

  const cwAcpModel = document.getElementById('cw-acp-model')?.value.trim() || '';
  const cwAcpThought =
    cwAcpModel && isOrchestratorModel(cwAcpModel, '')
      ? ''
      : (document.getElementById('cw-acp-thought-level')?.value.trim() || '');

  let createdWs = null;
  let followUpErr = null;
  try {
    createdWs = await api.createWorkspace(
      {
        ...(customWsId ? { workspace_id: customWsId } : {}),
        ...(customWorkDir ? { work_dir: customWorkDir } : {}),
        name,
        owner_group: ownerGroup,
        common_goal: goal,
        retention_policy: retentionPolicy,
        git_source: gitSource,
        default_input_timeout: timeoutPolicy,
        allow_auto_plan_mutation: allowAutoPlan,
        priority,
        required_slots: requiredSlots,
        disk_quota_mb: diskQuotaMb,
        affinity_tags: affinityTags,
        routing_keywords: splitCsv(document.getElementById('cw-routing-keywords')?.value),
        ...(cwAcpModel ? { default_acp_model: cwAcpModel } : {}),
        ...(cwAcpThought ? { default_acp_thought_level: cwAcpThought } : {}),
        ...(seedFiles.length ? { seed_files: seedFiles } : {}),
        ...(pdsCreate.enabled ? { process_data_store: pdsCreate } : {}),
        ...(state.cwResourceBindings.length ? { resource_bindings: state.cwResourceBindings } : {}),
        assigned_node_id: null,
      },
      reqId
    );

    const sourceDraftId = state.cwSourceDraftId;
    state.cwSourceDraftId = null;
    try {
      if (sourceDraftId) {
        await api.dispatchDraft(sourceDraftId, {
          workspace_id: createdWs.workspace_id,
          mode: 'NEW_WORKSPACE_PREFILL',
          handover_attachments: true,
        });
      }
      if (cmd) {
        const task = await api.createWorkTask(createdWs.workspace_id, {
          name: taskTitle,
          goal_description: goal,
          priority,
        });
        const driverConfig = driverMode === 'ACP_AGENT'
          ? {
              agent_profile: cwAcpProfile,
              session_mode: cwAcpSessionMode,
              session_key: cwAcpSessionKey,
              permission_mode: cwAcpPerm,
              ...(cwAcpModel ? { model: cwAcpModel } : {}),
              ...(cwAcpThought ? { thought_level: cwAcpThought } : {}),
              prompt: cmd,
            }
          : null;
        await api.createTaskItem(createdWs.workspace_id, task.task_id, {
          name: itemName,
          driver_mode: driverMode,
          ...(driverConfig ? { driver_config: driverConfig } : {}),
          exec_command: cmd,
          resumable,
          cross_platform: crossPlatform,
        });
      }

      if (initialNode) {
        await api.migrateWorkspace(createdWs.workspace_id, {
          target_node_id: initialNode,
          mode: 'LIVE_CHECKPOINT',
          operator: 'workbench-user',
          reason: '创建时初始派发',
          force_takeover: false,
        });
      }
    } catch (subErr) {
      followUpErr = subErr;
    }

    e.target.reset();
    ['cw-ext-cred', 'cw-pds-cred'].forEach(cid => syncCredInputType(document.getElementById(cid)));
    state.cwSeedFiles = [];
    state.cwSuggestedSteps = [];
    state.cwLastExtract = '';
    state.cwResourceBindings = [];
    renderCwResSummary();
    setCwGitSource('BUILTIN_MANAGED');
    document.getElementById('cw-timeout-secs-wrap')?.classList.add('hidden');
    document.getElementById('cw-pds-fields')?.classList.add('hidden');
    renderCwMdList();
    closeModal('create-workspace-modal');
    if (followUpErr) {
      toast(`工作区 ${createdWs.workspace_id} 已创建，但后续步骤失败：${followUpErr.message}`, true);
    } else if (sourceDraftId) {
      toast(`已创建工作区 ${createdWs.workspace_id}，并完成草案 ${sourceDraftId} 交接与联动`);
    } else {
      toast(`已创建工作区 ${createdWs.workspace_id}`);
    }
    await Promise.all([refreshData(), draftsMod?.refreshDraftsBadge?.()]);
    if (cwOpenConsoleAfter) {
      await openLiveConsole(createdWs.workspace_id, {
        channel: driverMode === 'ACP_AGENT' ? 'acp' : driverMode === 'PTY_CONSOLE' ? 'pty' : undefined,
        sessionKey: cwAcpSessionKey,
        agentProfile: cwAcpProfile,
        permissionMode: cwAcpPerm,
      });
    } else {
      await openWsDetail(createdWs.workspace_id);
    }
  } catch (err) {
    toast(err.message, true);
  } finally {
    state.cwSubmitting = false;
    if (submitBtn) submitBtn.disabled = false;
    updateCreateDefaultsUI();
  }
});

document.getElementById('new-node-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const fd = new FormData(e.target);
  const nid = String(fd.get('node_id') || '').trim();
  try {
    await api.createNode({
      node_id: nid || null,
      name: fd.get('name'),
      endpoint: fd.get('endpoint'),
      zone: fd.get('zone') || 'AZ-Compute-A',
      max_slots: Number(fd.get('max_slots') || 8),
      capability_tags: String(fd.get('capability_tags') || '').split(/[,，]/).map(s => s.trim()).filter(Boolean),
    });
    e.target.reset();
    closeModal('create-node-modal');
    toast('已注册计算节点');
    refreshData();
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById('export-json-btn')?.addEventListener('click', () => {
  const list = getFilteredMigrations();
  downloadFile('taskflow-migrations.json', JSON.stringify(list, null, 2), 'application/json');
});

document.getElementById('export-csv-btn')?.addEventListener('click', () => {
  const list = getFilteredMigrations();
  const header = ['order_id', 'workspace_id', 'action_type', 'migration_mode', 'operator', 'source_node_id', 'target_node_id', 'from_epoch', 'to_epoch', 'phase', 'started_at', 'finished_at', 'reason'];
  const rows = list.map(m =>
    header.map(k => `"${String(m[k] ?? '').replace(/"/g, '""')}"`).join(',')
  );
  downloadFile('taskflow-migrations.csv', [header.join(','), ...rows].join('\n'), 'text/csv');
});

['filter-status', 'filter-priority', 'filter-node'].forEach(id => {
  document.getElementById(id)?.addEventListener('change', () => {
    refreshData();
    syncHash();
  });
});
document.getElementById('filter-group')?.addEventListener('change', () => {
  renderWorkspaces();
  syncHash();
});
document.getElementById('filter-reset-btn')?.addEventListener('click', () => {
  const qEl = document.getElementById('filter-q');
  const stEl = document.getElementById('filter-status');
  const prEl = document.getElementById('filter-priority');
  const ndEl = document.getElementById('filter-node');
  const gpEl = document.getElementById('filter-group');
  if (qEl) qEl.value = '';
  if (stEl) stEl.value = 'all';
  if (prEl) prEl.value = 'all';
  if (ndEl) ndEl.value = 'all';
  if (gpEl) gpEl.value = 'all';
  refreshData();
  syncHash();
});
(() => {
  let qTimer = null;
  document.getElementById('filter-q')?.addEventListener('input', () => {
    clearTimeout(qTimer);
    qTimer = setTimeout(() => {
      refreshData();
      syncHash();
    }, 220);
  });
})();

window.addEventListener('hashchange', () => {
  applyHashRoute();
});

window.addEventListener('DOMContentLoaded', async () => {
  initOnboardControlUrlIfEmpty();
  updateOnboardCommandPreview();
  updateUninstallCommandPreview();
  updateAdminAuthBadge();
  refreshAuthStatus();
  await refreshData();
  await applyHashRoute();
  setInterval(() => {
    if (!document.hidden) refreshData();
  }, 4000);
});

// ---------------------------------------------------------------------------
// Workspace Dual-Scope File Explorer Main View
// ---------------------------------------------------------------------------

const DATA_POLICY_LABELS = {
  AUTO_COMMIT_PUSH: '自动提交并推送',
  REQUIRE_CLEAN_AND_PUSH: '需干净工作树并推送',
  MANUAL_PUSH_ONLY: '仅手动推送',
};

const feState = {
  open: false,
  wsId: null,
  scope: 'workspace', // 'workspace' | 'data'
  requestedSource: 'auto', // 'auto' | 'live' | 'git'
  showHidden: false,
  hideIgnored: false,
  autoRefresh: false,
  autoRefreshTimer: null,
  search: '',
  searchResults: null,
  searchTruncated: false,
  searchLoading: false,
  searchSeq: 0,
  selectSeq: 0,
  searchTimer: null,
  expanded: new Set(['']),
  dirCache: {}, // dirPath -> { entries, total, hasMore, nextOffset, loading, error }
  entryMeta: {}, // relPath -> WorkspaceFileEntry
  selectedPath: '',
  mdViewMode: 'rendered',
  htmlViewMode: 'rendered',
  htmlViewport: 'auto', // 'auto' | 'desktop' | 'mobile'
  htmlAllowScripts: false,
  htmlFullText: null,
  htmlFullTooLarge: false,
  svgViewMode: 'rendered',
  jsonViewMode: 'pretty',
  codeWrap: false,
  largeMode: 'head',
  mediaDarkBg: false,
  mediaZoom: 100,
  mediaFitMode: true,
  mediaNaturalSize: null,
  _lastMediaSig: '',
  _manualRefreshGen: 0,
  _editHtmlDebounceTimer: null,
  _editMdDebounceTimer: null,
  fullscreen: false,
  treeWidth: 300,
  treeLoading: false,
  treeError: null,
  treeData: null,
  treeSeq: 0,
  contentLoading: false,
  contentError: null,
  contentData: null,
  contentSeq: 0,
  editing: false,
  editPath: '',
  editDraft: '',
  editOriginal: '',
  editBaseSha256: null,
  editMdSplit: true,
  editSaving: false,
  conflictData: null,
  fileOpMode: null,
  fileOpTargetPath: '',
  svgObjectUrl: null,
  imgObjectUrl: null,
  lastSwitcherSig: '',
  flatRows: [],
};

function feEffectiveRequestSource() {
  if (feState.scope === 'data' || feState.scope === 'tmp') return 'live';
  if (feState.treeData?.source === 'AGENT_LIVE') return 'live';
  if (feState.treeData?.source === 'CONTROL_GIT_SNAPSHOT') return 'git';
  return feState.requestedSource || 'auto';
}

function feCurrentWorkspace() {
  return (
    state.allWorkspaces.find(x => x.workspace_id === feState.wsId) ||
    state.workspaces.find(x => x.workspace_id === feState.wsId) ||
    null
  );
}

function feIsProtectedPath(relPath) {
  const clean = String(relPath || '').replace(/^\/+/, '').replace(/\/+$/, '');
  if (!clean) return true;
  const firstLower = clean.split('/')[0].toLowerCase();
  return clean.toLowerCase() === '.gitignore' || firstLower === '.git' || firstLower === '.taskflow' || firstLower === 'tmp';
}

function feConfirmDiscardIfDirty(onProceed) {
  if (!(feState.editing && feState.editDraft !== feState.editOriginal)) {
    onProceed();
    return;
  }
  openConfirm({
    title: '放弃未保存的编辑？',
    sub: '当前文件仍有未保存内容',
    message: `文件「${feState.editPath}」有未保存的修改。继续操作将丢失这些更改。`,
    target: feState.editPath,
    confirmText: '放弃更改并继续',
    danger: true,
    onConfirm: () => {
      feState.editing = false;
      feState.editDraft = feState.editOriginal;
      onProceed();
    },
  });
}

function feCanEditWorkspaceFiles(ws) {
  if (feState.scope !== 'workspace') return false;
  if (!ws) return false;
  const isBuiltin = (ws.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED';
  return isBuiltin && ws.status !== 'MIGRATING';
}

function revokeObjectUrlSafely(url) {
  if (!url) return;
  try {
    URL.revokeObjectURL(url);
  } catch (_) {}
}

function feRevokeSvgUrl() {
  revokeObjectUrlSafely(feState.svgObjectUrl);
  feState.svgObjectUrl = null;
  revokeObjectUrlSafely(feState.imgObjectUrl);
  feState.imgObjectUrl = null;
  feState.htmlFullText = null;
  feState.htmlFullTooLarge = false;
  feState.mediaNaturalSize = null;
  feState._lastMediaSig = '';
}

function feIsVirtualQuickJumpDir(relPath, scope = feState.scope) {
  const p = String(relPath || '').replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
  if (!p) return false;
  if (scope === 'tmp') return p === 'chat-attachments';
  if (scope === 'workspace') return p === 'artifacts' || p === 'drafts' || p === 'tmp' || p === '.taskflow';
  return false;
}

function feIsNotFoundError(err) {
  if (!err) return false;
  if (err.status === 404 || err.code === 'ERR_NOT_FOUND' || err.code === 'NOT_FOUND') return true;
  const msg = String(err.message || err || '');
  return /\[?ERR_NOT_FOUND\]?|not found|\b404\b|ENOENT/i.test(msg);
}

function feResetScopeBrowseState(nextScope) {
  clearTimeout(feState._editHtmlDebounceTimer);
  feState._editHtmlDebounceTimer = null;
  clearTimeout(feState._editMdDebounceTimer);
  feState._editMdDebounceTimer = null;
  feRevokeSvgUrl();
  feState.scope = nextScope === 'data' ? 'data' : nextScope === 'tmp' ? 'tmp' : 'workspace';
  feState.requestedSource = feState.scope === 'data' || feState.scope === 'tmp' ? 'live' : 'auto';
  feState.hideIgnored = feState.scope === 'data';
  clearTimeout(feState.searchTimer);
  feState.searchTimer = null;
  feState.search = '';
  feState.searchResults = null;
  feState.searchTruncated = false;
  feState.searchLoading = false;
  feState.searchSeq++;
  feState.treeSeq = (feState.treeSeq || 0) + 1;
  feState.contentSeq = (feState.contentSeq || 0) + 1;
  feState.selectSeq = (feState.selectSeq || 0) + 1;
  feState.selectedPath = '';
  feState.largeMode = 'head';
  feState.htmlAllowScripts = false;
  feState.htmlFullText = null;
  feState.htmlFullTooLarge = false;
  feState.treeLoading = false;
  feState.treeData = null;
  feState.treeError = null;
  feState.dirCache = {};
  feState.entryMeta = {};
  feState.contentLoading = false;
  feState.contentData = null;
  feState.contentError = null;
  feState.editing = false;
  feState.editPath = '';
  feState.editDraft = '';
  feState.editOriginal = '';
  feState.editBaseSha256 = null;
  feState.editSaving = false;
  feState.conflictData = null;
  feState.fileOpMode = null;
  feState.fileOpTargetPath = '';
  feState.expanded = new Set(['']);
  const searchEl = document.getElementById('fe-tree-search');
  if (searchEl) searchEl.value = '';
}

function feSyncAutoRefreshTimer() {
  if (feState.autoRefreshTimer) {
    clearInterval(feState.autoRefreshTimer);
    feState.autoRefreshTimer = null;
  }
  if (feState.open && feState.autoRefresh) {
    feState.autoRefreshTimer = setInterval(() => {
      if (feState.open && feState.autoRefresh && !document.hidden && !feState.editing && !feState.editSaving) {
        loadWorkspaceFilesTree({ preservePath: true, isAutoRefresh: true });
      }
    }, 5000);
  }
}

const MAX_RICH_PREVIEW_BLOB_BYTES = 5 * 1024 * 1024;
const WS_INLINE_IMG_CACHE_MAX = 40;
const WS_INLINE_IMG_KEY_SEP = '\x1f';
let wsInlineImgCacheEpoch = 0;
const wsInlineImgCache = new Map();
const wsInlineImgInflight = new Map();

function fnv1a32Hex(raw) {
  const s = String(raw ?? '');
  let h = 0x811c9dc5;
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 0x01000193) >>> 0;
  }
  return `${s.length}:${h.toString(16)}`;
}

function injectSandboxedHtmlCsp(htmlText, allowScripts = false) {
  const src = String(htmlText ?? '');
  const cspDirective = [
    "default-src 'none'",
    "connect-src 'none'",
    "form-action 'none'",
    "base-uri 'none'",
    "frame-src 'none'",
    "object-src 'none'",
    'img-src data: blob: https: http:',
    "style-src 'unsafe-inline' data: https: http:",
    'font-src data: https: http:',
    'media-src data: blob:',
  ];
  if (allowScripts) {
    cspDirective.push("script-src 'unsafe-inline'");
  }
  const metaTag = `<meta http-equiv="Content-Security-Policy" content="${cspDirective.join('; ')};">`;
  // HTML5 initial insertion mode skips at most one leading BOM, HTML5 ASCII whitespace
  // [ \t\n\f\r], and closed comments before <!doctype>. Any other character (e.g. \u00A0, \v,
  // double BOM) implicitly closes <head> and opens <body>, where <meta> CSP would be ignored.
  const n = src.length;
  const hasBom = n > 0 && src[0] === '\uFEFF';
  let pos = hasBom ? 1 : 0;
  while (pos < n) {
    const ch = src[pos];
    if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '\f' || ch === '\r') {
      pos++;
      continue;
    }
    if (src.startsWith('<!--', pos)) {
      const cEnd = src.indexOf('-->', pos + 4);
      if (cEnd >= 0) {
        pos = cEnd + 3;
        continue;
      }
    }
    break;
  }
  const dtMatch = /^<!doctype\b[^>]*>/i.exec(src.slice(pos));
  if (dtMatch) {
    const insertAt = pos + dtMatch[0].length;
    return `${src.slice(0, insertAt)}${metaTag}${src.slice(insertAt)}`;
  }
  return hasBom ? `\uFEFF${metaTag}${src.slice(1)}` : `${metaTag}${src}`;
}

const HTML_ASSET_CSS_EXTS = new Set(['css']);
const HTML_ASSET_SCRIPT_EXTS = new Set(['js']);
const HTML_ASSET_IMG_EXTS = new Set(['png', 'jpg', 'jpeg', 'gif', 'webp', 'svg', 'ico', 'avif', 'bmp']);
const MAX_HTML_ASSET_COUNT = 24;
const MAX_HTML_CSS_BYTES = 512 * 1024;
const MAX_HTML_SCRIPT_BYTES = 1024 * 1024;
const MAX_HTML_IMG_BYTES = 512 * 1024;
const MAX_HTML_TOTAL_INLINED_BYTES = 2.5 * 1024 * 1024;
const WS_HTML_ASSET_CACHE_MAX = 32;
const WS_HTML_ASSET_CACHE_MAX_BYTES = 8 * 1024 * 1024;
const WS_HTML_HYDRATED_CACHE_MAX = 8;
const TRANSPARENT_GIF_DATA_URL = 'data:image/gif;base64,R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==';
let wsHtmlAssetCacheEpoch = 0;
let wsHtmlAssetCacheBytes = 0;
const wsHtmlAssetCache = new Map();
const wsHtmlHydratedCache = new Map();

function invalidateWsHtmlAssetCache(wsId = null, scope = null) {
  wsHtmlAssetCacheEpoch++;
  for (const [key, entry] of wsHtmlAssetCache.entries()) {
    const matchWs = !wsId || entry.wsId === wsId;
    const matchScope = !scope || entry.scope === scope;
    if (matchWs && matchScope) {
      wsHtmlAssetCacheBytes = Math.max(0, wsHtmlAssetCacheBytes - (entry.sizeBytes || 0));
      wsHtmlAssetCache.delete(key);
    }
  }
  for (const [key, entry] of wsHtmlHydratedCache.entries()) {
    const matchWs = !wsId || entry.wsId === wsId;
    const matchScope = !scope || entry.scope === scope;
    if (matchWs && matchScope) {
      wsHtmlHydratedCache.delete(key);
    }
  }
}

const HTML_NAMED_ENTITIES = {
  amp: '&',
  quot: '"',
  apos: "'",
  lt: '<',
  gt: '>',
  colon: ':',
  sol: '/',
  comma: ',',
  lpar: '(',
  rpar: ')',
  tab: '\t',
  newline: '\n',
  nbsp: '\u00a0',
};

function safeHtmlCodePoint(code) {
  if (!Number.isFinite(code) || code <= 0 || code > 0x10ffff || (code >= 0xd800 && code <= 0xdfff)) {
    return '\uFFFD';
  }
  try {
    return String.fromCodePoint(code);
  } catch {
    return '\uFFFD';
  }
}

function decodeBasicHtmlEntities(s) {
  return String(s ?? '').replace(
    /&(?:#x([0-9a-fA-F]+)|#(\d+)|(amp|quot|apos|lt|gt|colon|sol|comma|lpar|rpar|tab|newline|nbsp));?/gi,
    (m, hex, dec, named) => {
      if (hex) return safeHtmlCodePoint(parseInt(hex, 16));
      if (dec) return safeHtmlCodePoint(parseInt(dec, 10));
      if (named) return HTML_NAMED_ENTITIES[named.toLowerCase()] ?? m;
      return m;
    }
  );
}

function isHtmlAsciiWs(ch) {
  return ch === ' ' || ch === '\t' || ch === '\n' || ch === '\f' || ch === '\r';
}

function isRelativeHtmlRef(rawRef) {
  const s = String(rawRef || '').trim();
  if (!s) return false;
  if (s.startsWith('#') || s.startsWith('/') || s.startsWith('//')) return false;
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(s)) return false;
  return true;
}

function isParentOriginLeakableRef(rawRef) {
  const s = String(rawRef || '').trim();
  if (!s || s.startsWith('#') || s.startsWith('//')) return false;
  // Same-scheme relative URLs (e.g. http:/api/v1/... or https:foo) resolve against parent origin in WHATWG URL parsing.
  if (/^https?:(?!\/\/)/i.test(s)) return true;
  if (/^[a-zA-Z][a-zA-Z0-9+.-]*:/.test(s)) return false;
  return true;
}

function splitSrcsetCandidates(srcsetRaw) {
  const s = String(srcsetRaw || '');
  const cands = [];
  let i = 0;
  const n = s.length;
  while (i < n) {
    while (i < n && (isHtmlAsciiWs(s[i]) || s[i] === ',')) i++;
    if (i >= n) break;
    const urlStart = i;
    while (i < n && !isHtmlAsciiWs(s[i])) i++;
    let urlPart = s.slice(urlStart, i);
    if (urlPart.endsWith(',')) {
      while (urlPart.endsWith(',')) urlPart = urlPart.slice(0, -1);
      if (urlPart) cands.push({ url: urlPart, descriptor: '' });
      continue;
    }
    const descStart = i;
    let parenDepth = 0;
    while (i < n) {
      const ch = s[i];
      if (ch === '(') parenDepth++;
      else if (ch === ')' && parenDepth > 0) parenDepth--;
      else if (ch === ',' && parenDepth === 0) break;
      i++;
    }
    const descPart = s.slice(descStart, i).trim();
    if (i < n && s[i] === ',') i++;
    if (urlPart) cands.push({ url: urlPart, descriptor: descPart });
  }
  return cands;
}

function hasLeakableSrcset(srcsetRaw) {
  return splitSrcsetCandidates(srcsetRaw).some(c => isParentOriginLeakableRef(c.url));
}

function resolveHtmlRelativeAssetPath(rawRef, baseDir, allowedExts) {
  if (!isRelativeHtmlRef(rawRef)) return null;
  const rel = normalizeRelativeWorkspacePath(rawRef, baseDir);
  if (!rel) return null;
  const relLower = rel.toLowerCase();
  if (relLower === '.taskflow' || relLower.startsWith('.taskflow/')) return null;
  const segs = rel.split('/');
  for (const seg of segs) {
    const segLower = seg.toLowerCase();
    if (
      segLower === '.taskflow' ||
      segLower === '.git' ||
      segLower === '.env' ||
      segLower.startsWith('.env.') ||
      segLower === 'id_rsa' ||
      segLower.startsWith('id_rsa.') ||
      segLower === 'id_ed25519' ||
      segLower.startsWith('id_ed25519.') ||
      segLower === 'id_ecdsa' ||
      segLower.startsWith('id_ecdsa.') ||
      segLower.endsWith('.pem') ||
      segLower.endsWith('.key') ||
      segLower.endsWith('.p12') ||
      segLower.endsWith('.pfx')
    ) {
      return null;
    }
  }
  const lastSeg = segs[segs.length - 1] || '';
  const dotIdx = lastSeg.lastIndexOf('.');
  if (dotIdx <= 0 || dotIdx === lastSeg.length - 1) return null;
  const ext = lastSeg.slice(dotIdx + 1).toLowerCase();
  if (!allowedExts || !allowedExts.has(ext)) return null;
  return rel;
}

function parseHtmlAttrList(attrsRaw) {
  const raw = String(attrsRaw || '');
  const n = raw.length;
  const list = [];
  let i = 0;
  while (i < n) {
    while (i < n && /[\s/]/.test(raw[i])) i++;
    if (i >= n) break;
    const nameStart = i;
    while (i < n && !/[\s=/>]/.test(raw[i])) i++;
    if (i === nameStart) {
      i++;
      continue;
    }
    const name = raw.slice(nameStart, i);
    let val = '';
    let hasValue = false;
    let j = i;
    while (j < n && /\s/.test(raw[j])) j++;
    if (j < n && raw[j] === '=') {
      hasValue = true;
      j++;
      while (j < n && /\s/.test(raw[j])) j++;
      if (j < n && (raw[j] === '"' || raw[j] === "'")) {
        const q = raw[j++];
        const vStart = j;
        while (j < n && raw[j] !== q) j++;
        val = raw.slice(vStart, j);
        if (j < n && raw[j] === q) j++;
      } else {
        const vStart = j;
        while (j < n && !/[\s>]/.test(raw[j])) j++;
        val = raw.slice(vStart, j);
      }
      i = j;
    }
    list.push({
      name,
      nameLower: name.toLowerCase(),
      val: decodeBasicHtmlEntities(val),
      hasValue,
    });
  }
  return list;
}

function parseHtmlTagAttributes(attrRaw) {
  const attrs = {};
  for (const item of parseHtmlAttrList(attrRaw)) {
    // HTML5 first-wins attribute precedence
    if (!Object.prototype.hasOwnProperty.call(attrs, item.nameLower)) {
      attrs[item.nameLower] = item.val;
    }
  }
  return attrs;
}

function escapeInlineStyleContent(cssText) {
  return String(cssText ?? '').replace(/<\/(style)/gi, '<\\/$1');
}

function escapeInlineScriptContent(jsText) {
  return String(jsText ?? '')
    .replace(/<!--/g, '<!\\u002d-')
    .replace(/<(\/)(script)(?=[\s/>]|$)/gi, '<\\/$2')
    .replace(/<(s)(cript)(?=[\s/>]|$)/gi, (_m, s, rest) => `<\\u00${s === 'S' ? '53' : '73'}${rest}`);
}

function safeHtmlCommentText(s) {
  return String(s ?? '').replace(/--/g, '- -').replace(/[<>]/g, '');
}

function safeCssCommentText(s) {
  let out = String(s ?? '').replace(/[<>]/g, '');
  let prev;
  do {
    prev = out;
    out = out.replace(/\*\//g, '* /').replace(/\/\*/g, '/ *');
  } while (out !== prev);
  return out.replace(/--/g, '- -');
}

function measureUtf8Bytes(text) {
  const s = String(text ?? '');
  if (typeof TextEncoder === 'function') {
    return new TextEncoder().encode(s).length;
  }
  try {
    return new Blob([s]).size;
  } catch (_) {
    return s.length;
  }
}

function guessHtmlImgMime(relPath, fallbackMime = '') {
  const lower = String(relPath || '').toLowerCase();
  if (lower.endsWith('.svg')) return 'image/svg+xml';
  if (lower.endsWith('.png')) return 'image/png';
  if (lower.endsWith('.jpg') || lower.endsWith('.jpeg')) return 'image/jpeg';
  if (lower.endsWith('.gif')) return 'image/gif';
  if (lower.endsWith('.webp')) return 'image/webp';
  if (lower.endsWith('.ico')) return 'image/x-icon';
  if (lower.endsWith('.avif')) return 'image/avif';
  if (lower.endsWith('.bmp')) return 'image/bmp';
  const cleanFallback = String(fallbackMime || '').split(';')[0].trim().toLowerCase();
  return cleanFallback || 'application/octet-stream';
}

async function blobToDataUrl(blob, relPath, fallbackMime = '') {
  const mime = guessHtmlImgMime(relPath, blob?.type || fallbackMime);
  if (mime === 'image/svg+xml') {
    const txt = await blob.text();
    return `data:image/svg+xml;charset=utf-8,${encodeURIComponent(txt)}`;
  }
  if (typeof blob?.arrayBuffer === 'function' && typeof btoa === 'function') {
    const buf = await blob.arrayBuffer();
    const bytes = new Uint8Array(buf);
    const chunks = [];
    const chunkSize = 0x8000;
    for (let i = 0; i < bytes.length; i += chunkSize) {
      chunks.push(String.fromCharCode.apply(null, bytes.subarray(i, i + chunkSize)));
    }
    return `data:${mime};base64,${btoa(chunks.join(''))}`;
  }
  if (typeof FileReader === 'function') {
    return await new Promise((resolve, reject) => {
      const reader = new FileReader();
      reader.onload = () => resolve(String(reader.result || TRANSPARENT_GIF_DATA_URL));
      reader.onerror = () => reject(reader.error || new Error('blob read failed'));
      reader.readAsDataURL(blob);
    });
  }
  const txt = await blob.text();
  return `data:${mime};charset=utf-8,${encodeURIComponent(txt)}`;
}

function rewriteHtmlTagAttrs(attrsRaw, { urlReplacements = null, stripLeakSrcset = false, rewriteStyleFn = null } = {}) {
  const attrList = parseHtmlAttrList(attrsRaw);
  const out = [];
  const seen = new Set();
  for (const attr of attrList) {
    if (seen.has(attr.nameLower)) continue;
    seen.add(attr.nameLower);
    if (urlReplacements && Object.prototype.hasOwnProperty.call(urlReplacements, attr.nameLower)) {
      const nextVal = urlReplacements[attr.nameLower];
      out.push(`${attr.name}="${esc(nextVal)}"`);
    } else if (stripLeakSrcset && (attr.nameLower === 'srcset' || attr.nameLower === 'imagesrcset')) {
      if (hasLeakableSrcset(attr.val)) {
        out.push(`data-taskflow-stripped-${attr.nameLower}="${esc(attr.val)}"`);
      } else if (attr.hasValue) {
        out.push(`${attr.name}="${esc(attr.val)}"`);
      } else {
        out.push(attr.name);
      }
    } else if (rewriteStyleFn && attr.nameLower === 'style' && attr.hasValue) {
      out.push(`style="${esc(rewriteStyleFn(attr.val))}"`);
    } else if (attr.hasValue) {
      out.push(`${attr.name}="${esc(attr.val)}"`);
    } else {
      out.push(attr.name);
    }
  }
  return out.length ? ` ${out.join(' ')}` : '';
}

function readCssIdent(s, start) {
  const n = s.length;
  let i = start;
  let ident = '';
  while (i < n) {
    const ch = s[i];
    if (/[a-zA-Z0-9_-]/.test(ch)) {
      ident += ch;
      i++;
      continue;
    }
    if (ch === '\\' && i + 1 < n && s[i + 1] !== '\n' && s[i + 1] !== '\r' && s[i + 1] !== '\f') {
      const hexMatch = /^([0-9a-fA-F]{1,6})(?:\r\n|[ \t\n\f\r])?/.exec(s.slice(i + 1, i + 9));
      if (hexMatch) {
        ident += safeHtmlCodePoint(parseInt(hexMatch[1], 16));
        i += 1 + hexMatch[0].length;
      } else {
        ident += s[i + 1];
        i += 2;
      }
      continue;
    }
    break;
  }
  return { ident, end: i };
}

function readCssString(s, start) {
  const n = s.length;
  const q = s[start];
  let i = start + 1;
  let value = '';
  while (i < n) {
    const ch = s[i];
    if (ch === q) {
      return { value, end: i + 1, closed: true };
    }
    if (ch === '\\') {
      if (i + 1 >= n) {
        i++;
        break;
      }
      if (s[i + 1] === '\r' && s[i + 2] === '\n') {
        i += 3;
        continue;
      }
      if (s[i + 1] === '\n' || s[i + 1] === '\r' || s[i + 1] === '\f') {
        i += 2;
        continue;
      }
      const hexMatch = /^([0-9a-fA-F]{1,6})(?:\r\n|[ \t\n\f\r])?/.exec(s.slice(i + 1, i + 9));
      if (hexMatch) {
        value += safeHtmlCodePoint(parseInt(hexMatch[1], 16));
        i += 1 + hexMatch[0].length;
      } else {
        value += s[i + 1];
        i += 2;
      }
      continue;
    }
    if (ch === '\n' || ch === '\r' || ch === '\f') {
      return { value, end: i, closed: false };
    }
    value += ch;
    i++;
  }
  return { value, end: i, closed: false };
}

function readCssUnquotedUrl(s, start) {
  const n = s.length;
  let i = start;
  let value = '';
  while (i < n) {
    const ch = s[i];
    if (/[\s()"';{}]/.test(ch)) break;
    if (ch === '\\') {
      if (i + 1 < n && s[i + 1] !== '\n' && s[i + 1] !== '\r' && s[i + 1] !== '\f') {
        const hexMatch = /^([0-9a-fA-F]{1,6})(?:\r\n|[ \t\n\f\r])?/.exec(s.slice(i + 1, i + 9));
        if (hexMatch) {
          value += safeHtmlCodePoint(parseInt(hexMatch[1], 16));
          i += 1 + hexMatch[0].length;
        } else {
          value += s[i + 1];
          i += 2;
        }
        continue;
      }
      break;
    }
    value += ch;
    i++;
  }
  return { value, end: i };
}

function readCssUrlCallArgs(s, afterParenIdx) {
  const n = s.length;
  let j = skipCssWsAndComments(s, afterParenIdx);
  let rawUrl = '';
  if (j < n && (s[j] === '"' || s[j] === "'")) {
    const strRes = readCssString(s, j);
    rawUrl = strRes.value;
    j = strRes.end;
  } else {
    const urlRes = readCssUnquotedUrl(s, j);
    rawUrl = urlRes.value;
    j = urlRes.end;
  }
  j = skipCssWsAndComments(s, j);
  if (j < n && s[j] === ')') {
    return { ok: true, rawUrl, end: j + 1 };
  }
  return { ok: false, rawUrl, end: j };
}

function isCssIdentStartAt(s, idx) {
  if (idx > 0 && (/[a-zA-Z0-9_-]/.test(s[idx - 1]) || s[idx - 1] === '\\')) return false;
  const ch = s[idx];
  return /[a-zA-Z_-]/.test(ch) || ch === '\\';
}

function skipCssWsAndComments(s, idx) {
  const n = s.length;
  let i = idx;
  while (i < n) {
    while (i < n && /\s/.test(s[i])) i++;
    if (i + 1 < n && s[i] === '/' && s[i + 1] === '*') {
      const close = s.indexOf('*/', i + 2);
      if (close < 0) return n;
      i = close + 2;
      continue;
    }
    break;
  }
  return i;
}

function neutralizeCssImportsLinear(cssText, onNeutralized = null) {
  const s = String(cssText ?? '');
  const n = s.length;
  const parts = [];
  let lastIdx = 0;
  let i = 0;
  while (i < n) {
    const ch = s[i];
    if (ch === '/' && s[i + 1] === '*') {
      const close = s.indexOf('*/', i + 2);
      if (close < 0) break;
      i = close + 2;
      continue;
    }
    if (ch === '"' || ch === "'") {
      i = readCssString(s, i).end;
      continue;
    }
    if (ch === '@') {
      const kw = readCssIdent(s, i + 1);
      if (kw.ident.toLowerCase() !== 'import') {
        i = Math.max(kw.end, i + 1);
        continue;
      }
      let j = skipCssWsAndComments(s, kw.end);
      let rawRef = '';
      if (j < n && (s[j] === '"' || s[j] === "'")) {
        const strRes = readCssString(s, j);
        rawRef = strRes.value;
        j = strRes.end;
      } else if (j < n && isCssIdentStartAt(s, j)) {
        const fnKw = readCssIdent(s, j);
        if (fnKw.ident.toLowerCase() === 'url' && s[fnKw.end] === '(') {
          const urlRes = readCssUrlCallArgs(s, fnKw.end + 1);
          rawRef = urlRes.rawUrl;
          j = urlRes.end;
        } else {
          i = Math.max(fnKw.end, j + 1);
          continue;
        }
      } else {
        i = Math.max(j, i + 1);
        continue;
      }
      while (j < n) {
        if (s[j] === '/' && s[j + 1] === '*') {
          const close = s.indexOf('*/', j + 2);
          if (close < 0) {
            j = n;
            break;
          }
          j = close + 2;
          continue;
        }
        if (s[j] === '"' || s[j] === "'") {
          j = readCssString(s, j).end;
          continue;
        }
        if (s[j] === ';' || s[j] === '{' || s[j] === '}') break;
        j++;
      }
      const ruleEnd = s[j] === ';' ? j + 1 : j;
      const cleanRef = decodeBasicHtmlEntities(rawRef.trim());
      if (isParentOriginLeakableRef(cleanRef)) {
        if (onNeutralized) onNeutralized(cleanRef);
        parts.push(s.slice(lastIdx, i));
        parts.push(`/* taskflow-preview: skipped @import ${safeCssCommentText(cleanRef)} */`);
        lastIdx = ruleEnd;
      }
      i = Math.max(ruleEnd, i + 1);
      continue;
    }
    i++;
  }
  if (lastIdx === 0) return s;
  parts.push(s.slice(lastIdx));
  return parts.join('');
}

function scanCssUrlAndImageSet(cssText, onUrlRef) {
  const s = neutralizeCssImportsLinear(cssText);
  const n = s.length;
  const parts = [];
  let lastIdx = 0;
  let i = 0;
  while (i < n) {
    const ch = s[i];
    if (ch === '/' && s[i + 1] === '*') {
      const close = s.indexOf('*/', i + 2);
      if (close < 0) break;
      i = close + 2;
      continue;
    }
    if (ch === '"' || ch === "'") {
      i = readCssString(s, i).end;
      continue;
    }
    if (isCssIdentStartAt(s, i)) {
      const kw = readCssIdent(s, i);
      const kwLower = kw.ident.toLowerCase();
      if (s[kw.end] === '(') {
        if (kwLower === 'url') {
          const urlRes = readCssUrlCallArgs(s, kw.end + 1);
          if (urlRes.ok) {
            const cleanUrl = decodeBasicHtmlEntities(urlRes.rawUrl.trim());
            const fullCall = s.slice(i, urlRes.end);
            const repl = onUrlRef(cleanUrl, fullCall);
            if (repl !== null && repl !== fullCall) {
              parts.push(s.slice(lastIdx, i), repl);
              lastIdx = urlRes.end;
            }
            i = urlRes.end;
          } else {
            i = Math.max(urlRes.end, kw.end + 1);
          }
          continue;
        }
        if (kwLower === 'image-set' || kwLower === '-webkit-image-set') {
          let j = kw.end + 1;
          let depth = 1;
          const setParts = [];
          let setLast = i;
          while (j < n && depth > 0) {
            if (s[j] === '/' && s[j + 1] === '*') {
              const close = s.indexOf('*/', j + 2);
              if (close < 0) {
                j = n;
                break;
              }
              j = close + 2;
              continue;
            }
            if (s[j] === '"' || s[j] === "'") {
              const strStart = j;
              const strRes = readCssString(s, j);
              j = strRes.end;
              if (depth === 1) {
                const cleanUrl = decodeBasicHtmlEntities(strRes.value.trim());
                const replUrl = onUrlRef(cleanUrl, null);
                if (replUrl !== null) {
                  setParts.push(s.slice(setLast, strStart), `"${replUrl}"`);
                  setLast = j;
                }
              }
              continue;
            }
            if (depth === 1 && isCssIdentStartAt(s, j)) {
              const innerKw = readCssIdent(s, j);
              if (innerKw.ident.toLowerCase() === 'url' && s[innerKw.end] === '(') {
                const urlRes = readCssUrlCallArgs(s, innerKw.end + 1);
                if (urlRes.ok) {
                  const cleanUrl = decodeBasicHtmlEntities(urlRes.rawUrl.trim());
                  const fullCall = s.slice(j, urlRes.end);
                  const repl = onUrlRef(cleanUrl, fullCall);
                  if (repl !== null && repl !== fullCall) {
                    setParts.push(s.slice(setLast, j), repl);
                    setLast = urlRes.end;
                  }
                  j = urlRes.end;
                } else {
                  j = Math.max(urlRes.end, innerKw.end + 1);
                }
              } else {
                j = Math.max(innerKw.end, j + 1);
              }
              continue;
            }
            if (s[j] === '(') {
              depth++;
              j++;
              continue;
            }
            if (s[j] === ')') {
              depth--;
              j++;
              continue;
            }
            j++;
          }
          if (setLast > i) {
            parts.push(s.slice(lastIdx, i));
            parts.push(...setParts, s.slice(setLast, j));
            lastIdx = j;
          }
          i = j;
          continue;
        }
      }
      i = Math.max(kw.end, i + 1);
      continue;
    }
    i++;
  }
  if (lastIdx === 0) return s;
  parts.push(s.slice(lastIdx));
  return parts.join('');
}

function collectCssRelativeImageRefs(cssText, cssBaseDir) {
  const refs = [];
  scanCssUrlAndImageSet(cssText, rawUrl => {
    if (isRelativeHtmlRef(rawUrl)) {
      refs.push({
        rawUrl,
        relPath: resolveHtmlRelativeAssetPath(rawUrl, cssBaseDir, HTML_ASSET_IMG_EXTS),
      });
    }
    return null;
  });
  return refs;
}

function cssHasLeakableRef(cssText) {
  let neutralized = false;
  const afterImport = neutralizeCssImportsLinear(cssText, () => {
    neutralized = true;
  });
  if (neutralized) return true;
  let found = false;
  scanCssUrlAndImageSet(afterImport, rawUrl => {
    if (isParentOriginLeakableRef(rawUrl)) found = true;
    return null;
  });
  return found;
}

function rewriteCssRelativeImageUrls(cssText, cssBaseDir, imgAssetMap, budgetRef = null) {
  return scanCssUrlAndImageSet(cssText, (rawUrl, originalUrlCall) => {
    if (!isParentOriginLeakableRef(rawUrl)) {
      return originalUrlCall !== null ? originalUrlCall : null;
    }
    const relPath = isRelativeHtmlRef(rawUrl)
      ? resolveHtmlRelativeAssetPath(rawUrl, cssBaseDir, HTML_ASSET_IMG_EXTS)
      : null;
    const asset = relPath && imgAssetMap ? imgAssetMap.get(relPath) : null;
    let nextUrl = TRANSPARENT_GIF_DATA_URL;
    if (asset?.dataUrl) {
      const addBytes = asset.sizeBytes || measureUtf8Bytes(asset.dataUrl);
      if (!budgetRef || budgetRef.used + addBytes <= budgetRef.max) {
        if (budgetRef) budgetRef.used += addBytes;
        nextUrl = asset.dataUrl;
      }
    }
    return originalUrlCall !== null ? `url("${nextUrl}")` : nextUrl;
  });
}

const HTML_RAWTEXT_BODY_TAGS = new Set([
  'style',
  'title',
  'textarea',
  'xmp',
  'iframe',
  'noembed',
  'noframes',
  'noscript',
]);

function findHtmlScriptEnd(src, lowerSrc, start) {
  const n = src.length;
  let k = start;
  let state = 'normal'; // normal | escaped | doubleEscaped
  while (k < n) {
    if (state === 'normal') {
      const cmtIdx = lowerSrc.indexOf('<!--', k);
      const endIdx = lowerSrc.indexOf('</script', k);
      if (endIdx < 0 && cmtIdx < 0) return null;
      if (cmtIdx >= 0 && (endIdx < 0 || cmtIdx < endIdx)) {
        state = 'escaped';
        k = cmtIdx + 4;
        continue;
      }
      const nextCh = src[endIdx + 8] || '';
      if (!nextCh || /[\s/>]/.test(nextCh)) {
        const gt = src.indexOf('>', endIdx + 8);
        if (gt >= 0) return { endTagStart: endIdx, endTagGt: gt };
        return null;
      }
      k = endIdx + 8;
      continue;
    }
    const cmtEnd = lowerSrc.indexOf('-->', k);
    const bangEnd = lowerSrc.indexOf('--!>', k);
    const closeScript = lowerSrc.indexOf('</script', k);
    const openScript = state === 'escaped' ? lowerSrc.indexOf('<script', k) : -1;
    const candidates = [];
    if (cmtEnd >= 0) candidates.push({ pos: cmtEnd, kind: 'end_cmt', len: 3 });
    if (bangEnd >= 0) candidates.push({ pos: bangEnd, kind: 'end_cmt', len: 4 });
    if (closeScript >= 0) candidates.push({ pos: closeScript, kind: 'close_script', len: 8 });
    if (openScript >= 0) candidates.push({ pos: openScript, kind: 'open_script', len: 7 });
    if (!candidates.length) return null;
    candidates.sort((a, b) => a.pos - b.pos);
    const first = candidates[0];
    if (first.kind === 'end_cmt') {
      state = 'normal';
      k = first.pos + first.len;
      continue;
    }
    if (first.kind === 'open_script') {
      const nextCh = src[first.pos + 7] || '';
      if (!nextCh || /[\s/>]/.test(nextCh)) {
        state = 'doubleEscaped';
      }
      k = first.pos + 7;
      continue;
    }
    // close_script
    const nextCh = src[first.pos + 8] || '';
    if (!nextCh || /[\s/>]/.test(nextCh)) {
      const gt = src.indexOf('>', first.pos + 8);
      if (state === 'doubleEscaped') {
        state = 'escaped';
        k = gt >= 0 ? gt + 1 : first.pos + 8;
        continue;
      }
      if (gt >= 0) return { endTagStart: first.pos, endTagGt: gt };
      return null;
    }
    k = first.pos + 8;
  }
  return null;
}

function scanHtmlTokensLinear(htmlText) {
  const src = String(htmlText ?? '');
  const n = src.length;
  const tokens = [];
  let lastBodyCloseIdx = -1;
  let lowerSrc = null;
  const getLowerSrc = () => (lowerSrc === null ? (lowerSrc = src.toLowerCase()) : lowerSrc);
  let foreignDepth = 0;
  let i = 0;

  while (i < n) {
    const lt = src.indexOf('<', i);
    if (lt < 0) break;

    if (src.startsWith('<!--', lt)) {
      if (src[lt + 4] === '>') {
        i = lt + 5;
        continue;
      }
      if (src[lt + 4] === '-' && src[lt + 5] === '>') {
        i = lt + 6;
        continue;
      }
      const cEnd1 = src.indexOf('-->', lt + 4);
      const cEnd2 = src.indexOf('--!>', lt + 4);
      if (cEnd1 < 0 && cEnd2 < 0) break;
      i = cEnd1 >= 0 && (cEnd2 < 0 || cEnd1 <= cEnd2) ? cEnd1 + 3 : cEnd2 + 4;
      continue;
    }

    if (src[lt + 1] === '?' || src[lt + 1] === '!') {
      if (foreignDepth > 0 && src.startsWith('<![CDATA[', lt)) {
        const cdataEnd = src.indexOf(']]>', lt + 9);
        if (cdataEnd < 0) break;
        i = cdataEnd + 3;
        continue;
      }
      const gt = src.indexOf('>', lt + 2);
      if (gt < 0) break;
      i = gt + 1;
      continue;
    }

    if (src[lt + 1] === '/') {
      if (lt + 2 >= n) break;
      if (!/[a-zA-Z]/.test(src[lt + 2])) {
        const gt = src.indexOf('>', lt + 2);
        if (gt < 0) break;
        i = gt + 1;
        continue;
      }
      let nameEnd = lt + 3;
      while (nameEnd < n && /[a-zA-Z0-9:-]/.test(src[nameEnd])) nameEnd++;
      const closeTagLower = src.slice(lt + 2, nameEnd).toLowerCase();
      const gt = src.indexOf('>', nameEnd);
      if (gt < 0) break;
      if (closeTagLower === 'body') {
        lastBodyCloseIdx = lt;
      } else if ((closeTagLower === 'svg' || closeTagLower === 'math') && foreignDepth > 0) {
        foreignDepth--;
      }
      i = gt + 1;
      continue;
    }

    if (lt + 1 >= n || !/[a-zA-Z]/.test(src[lt + 1])) {
      i = lt + 1;
      continue;
    }
    let nameEnd = lt + 2;
    while (nameEnd < n && !isHtmlAsciiWs(src[nameEnd]) && src[nameEnd] !== '/' && src[nameEnd] !== '>') {
      nameEnd++;
    }
    const tagLower = src.slice(lt + 1, nameEnd).toLowerCase();
    let j = nameEnd;
    let attrState = 'beforeName'; // beforeName | name | afterName | beforeVal | unquoted | quoted
    let quote = '';
    let gt = -1;
    while (j < n) {
      const ch = src[j];
      if (attrState === 'quoted') {
        if (ch === quote) attrState = 'beforeName';
        j++;
        continue;
      }
      if (ch === '>') {
        gt = j;
        break;
      }
      if (attrState === 'beforeName') {
        if (ch === '/' || isHtmlAsciiWs(ch)) {
          j++;
          continue;
        }
        attrState = 'name';
        j++;
        continue;
      }
      if (attrState === 'name') {
        if (ch === '=') attrState = 'beforeVal';
        else if (isHtmlAsciiWs(ch)) attrState = 'afterName';
        else if (ch === '/') attrState = 'beforeName';
        j++;
        continue;
      }
      if (attrState === 'afterName') {
        if (ch === '=') attrState = 'beforeVal';
        else if (isHtmlAsciiWs(ch)) {
          /* remain in afterName */
        } else if (ch === '/') attrState = 'beforeName';
        else attrState = 'name';
        j++;
        continue;
      }
      if (attrState === 'beforeVal') {
        if (isHtmlAsciiWs(ch)) {
          j++;
          continue;
        }
        if (ch === '"' || ch === "'") {
          quote = ch;
          attrState = 'quoted';
          j++;
          continue;
        }
        attrState = 'unquoted';
        j++;
        continue;
      }
      // unquoted attribute value: '=' and quotes stay literal per HTML5
      if (isHtmlAsciiWs(ch)) attrState = 'beforeName';
      j++;
    }
    if (gt < 0) break;

    let attrsRaw = src.slice(nameEnd, gt);
    let selfClosing = false;
    const scMatch = /\s*(\/)\s*$/.exec(attrsRaw);
    if (scMatch) {
      const beforeSlash = attrsRaw.slice(0, scMatch.index);
      if (!beforeSlash || /[\s"']$/.test(beforeSlash) || /\.[a-z0-9]{1,8}$/i.test(beforeSlash)) {
        selfClosing = true;
        attrsRaw = beforeSlash;
      }
    }

    const inForeign = foreignDepth > 0;
    if ((tagLower === 'svg' || tagLower === 'math') && !selfClosing) {
      foreignDepth++;
    }

    if ((tagLower === 'script' || HTML_RAWTEXT_BODY_TAGS.has(tagLower)) && !(inForeign && selfClosing)) {
      if (tagLower === 'script') {
        const scriptEnd = findHtmlScriptEnd(src, getLowerSrc(), gt + 1);
        if (!scriptEnd) break;
        tokens.push({
          kind: 'script',
          tagLower: 'script',
          start: lt,
          end: scriptEnd.endTagGt + 1,
          tagEnd: gt + 1,
          attrsRaw,
          innerText: src.slice(gt + 1, scriptEnd.endTagStart),
        });
        i = scriptEnd.endTagGt + 1;
        continue;
      }
      const lower = getLowerSrc();
      const needle = `</${tagLower}`;
      let k = gt + 1;
      let endTagStart = -1;
      let endTagGt = -1;
      while (k < n) {
        const hit = lower.indexOf(needle, k);
        if (hit < 0) break;
        const nextCh = src[hit + needle.length] || '';
        if (!nextCh || /[\s/>]/.test(nextCh)) {
          const cGt = src.indexOf('>', hit + needle.length);
          if (cGt >= 0) {
            endTagStart = hit;
            endTagGt = cGt;
            break;
          }
        }
        k = hit + 1;
      }
      if (endTagStart < 0) break;
      if (tagLower === 'style') {
        tokens.push({
          kind: 'style',
          tagLower: 'style',
          start: lt,
          end: endTagGt + 1,
          attrsRaw,
          innerText: src.slice(gt + 1, endTagStart),
        });
      } else if (/\bstyle\s*=/i.test(attrsRaw)) {
        tokens.push({
          kind: 'tag',
          tagLower,
          start: lt,
          end: gt + 1,
          attrsRaw,
          selfClosing: false,
        });
      }
      i = endTagGt + 1;
      continue;
    }

    if (
      tagLower === 'link' ||
      tagLower === 'meta' ||
      tagLower === 'img' ||
      tagLower === 'source' ||
      tagLower === 'video' ||
      tagLower === 'input' ||
      tagLower === 'image' ||
      tagLower === 'feimage' ||
      /\b(?:style|background)\s*=/i.test(attrsRaw)
    ) {
      tokens.push({
        kind: 'tag',
        tagLower,
        start: lt,
        end: gt + 1,
        attrsRaw,
        selfClosing,
      });
    }
    i = gt + 1;
  }

  return { tokens, lastBodyCloseIdx };
}

function classifyHtmlParsedToken(tok, baseDir) {
  if (tok.kind === 'style') {
    const cssAttrs = parseHtmlTagAttributes(tok.attrsRaw);
    const hasLeakCss = cssHasLeakableRef(tok.innerText);
    const hasLeakInlineStyle = cssAttrs.style && cssHasLeakableRef(cssAttrs.style);
    if (!hasLeakCss && !hasLeakInlineStyle) return { kind: 'passthrough' };
    const relImgs = collectCssRelativeImageRefs(tok.innerText, baseDir);
    if (hasLeakInlineStyle) {
      relImgs.push(...collectCssRelativeImageRefs(cssAttrs.style, baseDir));
    }
    return {
      kind: 'inline_style',
      attrsRaw: tok.attrsRaw,
      cssText: tok.innerText,
      hasLeakInlineStyle,
      relImgs,
    };
  }
  if (tok.kind === 'script') {
    const attrs = parseHtmlTagAttributes(tok.attrsRaw);
    const src = attrs.src;
    if (isParentOriginLeakableRef(src)) {
      const scriptType = String(attrs.type || '').trim().toLowerCase();
      const scriptMime = scriptType.split(';')[0].trim();
      if (scriptMime === 'module') {
        return { kind: 'module_script', raw: src };
      }
      if (!scriptMime || /^(?:text|application)\/(?:javascript|ecmascript|x-javascript)$/i.test(scriptMime)) {
        return {
          kind: 'classic_script',
          raw: src,
          isDefer: Object.prototype.hasOwnProperty.call(attrs, 'defer'),
          relPath: isRelativeHtmlRef(src)
            ? resolveHtmlRelativeAssetPath(src, baseDir, HTML_ASSET_SCRIPT_EXTS)
            : null,
        };
      }
      return { kind: 'passthrough' };
    }
    const scriptStyle = attrs.style || '';
    const hasScriptStyleLeak = Boolean(scriptStyle && cssHasLeakableRef(scriptStyle));
    if (hasScriptStyleLeak) {
      return {
        kind: 'attr_rewrite',
        tagLower: 'script',
        startOnly: true,
        tagEnd: tok.tagEnd,
        attrsRaw: tok.attrsRaw,
        selfClosing: false,
        urlAttr: '',
        raw: '',
        relPath: null,
        hasInlineStyleLeak: true,
        styleRelImgs: collectCssRelativeImageRefs(scriptStyle, baseDir),
      };
    }
    return { kind: 'passthrough' };
  }
  const attrs = parseHtmlTagAttributes(tok.attrsRaw);
  const inlineStyle = attrs.style || '';
  const hasInlineStyleLeak = Boolean(inlineStyle && cssHasLeakableRef(inlineStyle));
  const styleRelImgs = hasInlineStyleLeak ? collectCssRelativeImageRefs(inlineStyle, baseDir) : [];
  const hasBgLeak = isParentOriginLeakableRef(attrs.background);
  const bgRelPath = hasBgLeak && isRelativeHtmlRef(attrs.background)
    ? resolveHtmlRelativeAssetPath(attrs.background, baseDir, HTML_ASSET_IMG_EXTS)
    : null;

  if (tok.tagLower === 'link') {
    const href = attrs.href;
    const relTokens = String(attrs.rel || '').toLowerCase().split(/\s+/).filter(Boolean);
    const hasLeakHref = isParentOriginLeakableRef(href);
    const hasLeakImgSet = hasLeakableSrcset(attrs.imagesrcset);
    if (hasLeakHref && relTokens.includes('stylesheet')) {
      return {
        kind: 'stylesheet',
        raw: href,
        media: attrs.media || '',
        relPath: isRelativeHtmlRef(href)
          ? resolveHtmlRelativeAssetPath(href, baseDir, HTML_ASSET_CSS_EXTS)
          : null,
      };
    }
    if (hasLeakHref || hasLeakImgSet) {
      return {
        kind: relTokens.some(t => t === 'icon' || t === 'shortcut' || t === 'apple-touch-icon') ? 'icon' : 'leak_link',
        raw: href || attrs.imagesrcset || '',
      };
    }
  } else if (tok.tagLower === 'meta') {
    const httpEquiv = String(attrs['http-equiv'] || '').trim().toLowerCase();
    if (httpEquiv === 'refresh' || httpEquiv === 'location') {
      return { kind: 'leak_link', raw: `meta[http-equiv=${httpEquiv}]` };
    }
  } else if (tok.tagLower === 'img') {
    const hasLeakSrc = isParentOriginLeakableRef(attrs.src);
    const hasLeakSet = hasLeakableSrcset(attrs.srcset);
    if (hasLeakSrc || hasLeakSet || hasInlineStyleLeak) {
      return {
        kind: 'image',
        attrsRaw: tok.attrsRaw,
        selfClosing: tok.selfClosing,
        raw: attrs.src || '',
        hasLeakSrc,
        hasLeakSet,
        hasInlineStyleLeak,
        styleRelImgs,
        relPath: hasLeakSrc && isRelativeHtmlRef(attrs.src)
          ? resolveHtmlRelativeAssetPath(attrs.src, baseDir, HTML_ASSET_IMG_EXTS)
          : null,
      };
    }
  } else if (tok.tagLower === 'source') {
    const hasLeakSrc = isParentOriginLeakableRef(attrs.src);
    const hasLeakSet = hasLeakableSrcset(attrs.srcset);
    if (hasLeakSrc || hasLeakSet || hasInlineStyleLeak) {
      return {
        kind: 'media_source',
        attrsRaw: tok.attrsRaw,
        selfClosing: tok.selfClosing,
        hasLeakSrc,
        hasLeakSet,
        hasInlineStyleLeak,
        styleRelImgs,
      };
    }
  } else if (tok.tagLower === 'video') {
    const hasLeakPoster = isParentOriginLeakableRef(attrs.poster);
    if (hasLeakPoster || hasInlineStyleLeak) {
      return {
        kind: 'attr_rewrite',
        tagLower: 'video',
        attrsRaw: tok.attrsRaw,
        selfClosing: tok.selfClosing,
        urlAttr: hasLeakPoster ? 'poster' : '',
        raw: attrs.poster || '',
        relPath: hasLeakPoster && isRelativeHtmlRef(attrs.poster)
          ? resolveHtmlRelativeAssetPath(attrs.poster, baseDir, HTML_ASSET_IMG_EXTS)
          : null,
        hasInlineStyleLeak,
        styleRelImgs,
      };
    }
  } else if (tok.tagLower === 'input') {
    const isImgInput = String(attrs.type || '').trim().toLowerCase() === 'image';
    const hasLeakSrc = isImgInput && isParentOriginLeakableRef(attrs.src);
    if (hasLeakSrc || hasInlineStyleLeak) {
      return {
        kind: 'attr_rewrite',
        tagLower: 'input',
        attrsRaw: tok.attrsRaw,
        selfClosing: tok.selfClosing,
        urlAttr: hasLeakSrc ? 'src' : '',
        raw: attrs.src || '',
        relPath: hasLeakSrc && isRelativeHtmlRef(attrs.src)
          ? resolveHtmlRelativeAssetPath(attrs.src, baseDir, HTML_ASSET_IMG_EXTS)
          : null,
        hasInlineStyleLeak,
        styleRelImgs,
      };
    }
  } else if (tok.tagLower === 'image' || tok.tagLower === 'feimage') {
    const leakAttrs = [];
    if (isParentOriginLeakableRef(attrs.href)) {
      const rawUrl = attrs.href || '';
      leakAttrs.push({
        urlAttr: 'href',
        raw: rawUrl,
        relPath: isRelativeHtmlRef(rawUrl)
          ? resolveHtmlRelativeAssetPath(rawUrl, baseDir, HTML_ASSET_IMG_EXTS)
          : null,
      });
    }
    if (isParentOriginLeakableRef(attrs['xlink:href'])) {
      const rawUrl = attrs['xlink:href'] || '';
      leakAttrs.push({
        urlAttr: 'xlink:href',
        raw: rawUrl,
        relPath: isRelativeHtmlRef(rawUrl)
          ? resolveHtmlRelativeAssetPath(rawUrl, baseDir, HTML_ASSET_IMG_EXTS)
          : null,
      });
    }
    if (leakAttrs.length || hasInlineStyleLeak) {
      const primary = leakAttrs[0] || { urlAttr: '', raw: '', relPath: null };
      const extraUrlAttrs = leakAttrs.slice(1);
      return {
        kind: 'attr_rewrite',
        tagLower: tok.tagLower,
        attrsRaw: tok.attrsRaw,
        selfClosing: tok.selfClosing,
        urlAttr: primary.urlAttr,
        raw: primary.raw,
        relPath: primary.relPath,
        extraUrlAttrs,
        hasInlineStyleLeak,
        styleRelImgs,
      };
    }
  }

  if (hasInlineStyleLeak || hasBgLeak) {
    return {
      kind: 'attr_rewrite',
      tagLower: tok.tagLower,
      attrsRaw: tok.attrsRaw,
      selfClosing: tok.selfClosing,
      urlAttr: hasBgLeak ? 'background' : '',
      raw: attrs.background || '',
      relPath: bgRelPath,
      hasInlineStyleLeak,
      styleRelImgs,
    };
  }
  return { kind: 'passthrough' };
}

function inspectHtmlLocalReferences(htmlText, baseDir = '') {
  const src = String(htmlText ?? '');
  const localStyles = [];
  const localIcons = [];
  const localScripts = [];
  const localModules = [];
  const localImages = [];
  const inlineStyleImages = [];
  let hasInlineStyleRefs = false;
  let hasExtraLeak = false;
  const { tokens } = scanHtmlTokensLinear(src);
  for (const tok of tokens) {
    const info = classifyHtmlParsedToken(tok, baseDir);
    if (info.kind === 'stylesheet') localStyles.push({ raw: info.raw, relPath: info.relPath });
    else if (info.kind === 'icon') localIcons.push({ raw: info.raw });
    else if (info.kind === 'leak_link' || info.kind === 'media_source') hasExtraLeak = true;
    else if (info.kind === 'classic_script') localScripts.push({ raw: info.raw, relPath: info.relPath });
    else if (info.kind === 'module_script') localModules.push({ raw: info.raw });
    else if (info.kind === 'image') localImages.push({ raw: info.raw, relPath: info.relPath });
    else if (info.kind === 'attr_rewrite') {
      hasExtraLeak = true;
      if (info.urlAttr && info.relPath) inlineStyleImages.push({ raw: info.raw, relPath: info.relPath });
      if (Array.isArray(info.extraUrlAttrs)) {
        info.extraUrlAttrs.forEach(item => {
          if (item.relPath) inlineStyleImages.push({ raw: item.raw, relPath: item.relPath });
        });
      }
    } else if (info.kind === 'inline_style') {
      hasInlineStyleRefs = true;
    }
    if (Array.isArray(info.relImgs)) info.relImgs.forEach(r => inlineStyleImages.push(r));
    if (Array.isArray(info.styleRelImgs)) {
      hasInlineStyleRefs = hasInlineStyleRefs || info.styleRelImgs.length > 0;
      info.styleRelImgs.forEach(r => inlineStyleImages.push(r));
    }
  }
  const hasAnyLocalRef =
    localStyles.length > 0 ||
    localIcons.length > 0 ||
    localScripts.length > 0 ||
    localModules.length > 0 ||
    localImages.length > 0 ||
    hasInlineStyleRefs ||
    hasExtraLeak;
  return {
    localStyles,
    localIcons,
    localScripts,
    localModules,
    localImages,
    inlineStyleImages,
    hasAnyLocalRef,
  };
}

function resolveAttrRewriteReplacements(info, imgMap = null, budgetRef = null, stats = null) {
  const items = [];
  if (info.urlAttr) items.push({ urlAttr: info.urlAttr, raw: info.raw, relPath: info.relPath });
  if (Array.isArray(info.extraUrlAttrs)) items.push(...info.extraUrlAttrs);
  if (!items.length) return null;
  const urlReplacements = {};
  for (const item of items) {
    if (!imgMap) {
      urlReplacements[item.urlAttr] = TRANSPARENT_GIF_DATA_URL;
      continue;
    }
    const imgEntry = item.relPath ? imgMap.get(item.relPath) : null;
    const imgBytes = imgEntry?.sizeBytes || 0;
    const canInline = Boolean(imgEntry?.dataUrl && budgetRef && budgetRef.used + imgBytes <= budgetRef.max);
    if (canInline) {
      budgetRef.used += imgBytes;
      if (stats) stats.inlinedImages++;
      urlReplacements[item.urlAttr] = imgEntry.dataUrl;
    } else {
      if (stats) stats.skippedAssets.push(item.raw);
      urlReplacements[item.urlAttr] = TRANSPARENT_GIF_DATA_URL;
    }
  }
  return urlReplacements;
}

function neutralizeRelativeHtmlAssetsSync(htmlText, baseDir = '') {
  const src = String(htmlText ?? '');
  const { tokens } = scanHtmlTokensLinear(src);
  if (!tokens.length) return src;
  const parts = [];
  let lastIdx = 0;
  for (const tok of tokens) {
    const info = classifyHtmlParsedToken(tok, baseDir);
    if (info.kind === 'passthrough') continue;
    parts.push(src.slice(lastIdx, tok.start));
    const closeSuffix = info.selfClosing ? ' />' : '>';
    const styleFn = info.hasInlineStyleLeak || info.hasLeakInlineStyle
      ? cssVal => rewriteCssRelativeImageUrls(cssVal, baseDir, null, null)
      : null;
    if (info.kind === 'stylesheet') {
      parts.push(`<!-- taskflow-preview: hydrating local stylesheet ${safeHtmlCommentText(info.raw)} -->`);
    } else if (info.kind === 'icon' || info.kind === 'leak_link') {
      parts.push('<!-- taskflow-preview: stripped link -->');
    } else if (info.kind === 'module_script') {
      parts.push(`<!-- taskflow-preview: skipped ES module script ${safeHtmlCommentText(info.raw)} -->`);
    } else if (info.kind === 'classic_script') {
      parts.push(`<!-- taskflow-preview: pending local script ${safeHtmlCommentText(info.raw)} -->`);
    } else if (info.kind === 'inline_style') {
      const attrsStr = rewriteHtmlTagAttrs(info.attrsRaw, { rewriteStyleFn: styleFn });
      parts.push(`<style${attrsStr}>${escapeInlineStyleContent(rewriteCssRelativeImageUrls(info.cssText, baseDir, null, null))}</style>`);
    } else if (info.kind === 'image') {
      const attrsStr = rewriteHtmlTagAttrs(info.attrsRaw, {
        urlReplacements: info.hasLeakSrc ? { src: TRANSPARENT_GIF_DATA_URL } : null,
        stripLeakSrcset: info.hasLeakSet,
        rewriteStyleFn: styleFn,
      });
      parts.push(`<img${attrsStr}${closeSuffix}`);
    } else if (info.kind === 'media_source') {
      const attrsStr = rewriteHtmlTagAttrs(info.attrsRaw, {
        urlReplacements: info.hasLeakSrc ? { src: TRANSPARENT_GIF_DATA_URL } : null,
        stripLeakSrcset: info.hasLeakSet,
        rewriteStyleFn: styleFn,
      });
      parts.push(`<source${attrsStr}${closeSuffix}`);
    } else if (info.kind === 'attr_rewrite') {
      const attrsStr = rewriteHtmlTagAttrs(info.attrsRaw, {
        urlReplacements: resolveAttrRewriteReplacements(info),
        rewriteStyleFn: styleFn,
      });
      parts.push(`<${info.tagLower}${attrsStr}${closeSuffix}`);
      if (info.startOnly && info.tagEnd != null) {
        lastIdx = info.tagEnd;
        continue;
      }
    }
    lastIdx = tok.end;
  }
  if (lastIdx === 0) return src;
  parts.push(src.slice(lastIdx));
  return parts.join('');
}

function getWsHtmlHydratedCache(cacheKey) {
  const cached = wsHtmlHydratedCache.get(cacheKey);
  if (!cached) return null;
  wsHtmlHydratedCache.delete(cacheKey);
  wsHtmlHydratedCache.set(cacheKey, cached);
  return cached;
}

function setWsHtmlHydratedCache(cacheKey, entry) {
  if (wsHtmlHydratedCache.has(cacheKey)) {
    wsHtmlHydratedCache.delete(cacheKey);
  }
  while (wsHtmlHydratedCache.size >= WS_HTML_HYDRATED_CACHE_MAX) {
    const oldest = wsHtmlHydratedCache.keys().next().value;
    if (oldest === undefined) break;
    wsHtmlHydratedCache.delete(oldest);
  }
  wsHtmlHydratedCache.set(cacheKey, entry);
}

async function fetchSingleWorkspaceHtmlAsset(wsId, scope, source, kind, relPath, maxBytes, cacheVariant = '') {
  const assetKey = [wsId, scope, source, cacheVariant || '', relPath].join('\x1f');
  const cached = wsHtmlAssetCache.get(assetKey);
  if (cached && cached.kind === kind && (cached.rawBytes ?? cached.sizeBytes ?? 0) <= maxBytes) {
    wsHtmlAssetCache.delete(assetKey);
    wsHtmlAssetCache.set(assetKey, cached);
    return cached;
  }
  const startEpoch = wsHtmlAssetCacheEpoch;
  const { blob, contentType } = await api.fetchWorkspaceFileBlob(wsId, relPath, { scope, source });
  const blobSize = Number(blob?.size ?? 0);
  if (blobSize > maxBytes) {
    throw new Error(`asset exceeds max bytes (${blobSize} > ${maxBytes})`);
  }
  let entry;
  if (kind === 'image') {
    const dataUrl = await blobToDataUrl(blob, relPath, contentType);
    entry = {
      kind,
      dataUrl,
      rawBytes: blobSize || measureUtf8Bytes(dataUrl),
      sizeBytes: measureUtf8Bytes(dataUrl),
      wsId,
      scope,
    };
  } else {
    const text = await blob.text();
    const byteSize = measureUtf8Bytes(text);
    if (byteSize > maxBytes) {
      throw new Error(`decoded asset exceeds max bytes (${byteSize} > ${maxBytes})`);
    }
    entry = { kind, text, rawBytes: byteSize, sizeBytes: byteSize, wsId, scope };
  }
  if (startEpoch === wsHtmlAssetCacheEpoch && entry.sizeBytes <= WS_HTML_ASSET_CACHE_MAX_BYTES) {
    if (wsHtmlAssetCache.has(assetKey)) {
      const prev = wsHtmlAssetCache.get(assetKey);
      wsHtmlAssetCacheBytes = Math.max(0, wsHtmlAssetCacheBytes - (prev?.sizeBytes || 0));
      wsHtmlAssetCache.delete(assetKey);
    }
    while (
      wsHtmlAssetCache.size >= WS_HTML_ASSET_CACHE_MAX ||
      (wsHtmlAssetCache.size > 0 && wsHtmlAssetCacheBytes + entry.sizeBytes > WS_HTML_ASSET_CACHE_MAX_BYTES)
    ) {
      const oldestKey = wsHtmlAssetCache.keys().next().value;
      if (oldestKey === undefined) break;
      const oldest = wsHtmlAssetCache.get(oldestKey);
      wsHtmlAssetCache.delete(oldestKey);
      wsHtmlAssetCacheBytes = Math.max(0, wsHtmlAssetCacheBytes - (oldest?.sizeBytes || 0));
    }
    wsHtmlAssetCache.set(assetKey, entry);
    wsHtmlAssetCacheBytes += entry.sizeBytes;
  }
  return entry;
}

async function hydrateSandboxedHtmlWorkspaceAssets(htmlText, assetCtx = {}) {
  const src = String(htmlText ?? '');
  const wsId = assetCtx.wsId || '';
  const scope = assetCtx.scope || 'workspace';
  const source = assetCtx.source || 'auto';
  const cacheVariant = assetCtx.cacheVariant || '';
  const filePath = assetCtx.filePath || '';
  const allowScripts = Boolean(assetCtx.allowScripts);
  const baseDir = feParentDir(filePath);
  const stats = {
    inlinedCss: 0,
    inlinedScripts: 0,
    inlinedImages: 0,
    skippedModules: [],
    skippedScripts: [],
    skippedAssets: [],
  };
  const info = inspectHtmlLocalReferences(src, baseDir);
  if (!wsId || !filePath || !info.hasAnyLocalRef) {
    return { html: info.hasAnyLocalRef ? neutralizeRelativeHtmlAssetsSync(src, baseDir) : src, stats };
  }

  const cacheKey = [wsId, scope, source, cacheVariant, filePath, allowScripts ? 1 : 0, fnv1a32Hex(src)].join('\x1f');
  const cached = getWsHtmlHydratedCache(cacheKey);
  if (cached) return cached;

  const startEpoch = wsHtmlAssetCacheEpoch;
  const scheduled = new Map();
  const enqueueTask = (kind, relPath, maxBytes) => {
    if (!relPath) return;
    const key = `${kind}\x1f${relPath}`;
    if (scheduled.has(key) || scheduled.size >= MAX_HTML_ASSET_COUNT) return;
    scheduled.set(key, { kind, relPath, maxBytes });
  };

  info.localStyles.forEach(item => enqueueTask('css', item.relPath, MAX_HTML_CSS_BYTES));
  info.localImages.forEach(item => enqueueTask('image', item.relPath, MAX_HTML_IMG_BYTES));
  (info.inlineStyleImages || []).forEach(item => enqueueTask('image', item.relPath, MAX_HTML_IMG_BYTES));
  if (allowScripts) {
    info.localScripts.forEach(item => enqueueTask('script', item.relPath, MAX_HTML_SCRIPT_BYTES));
  }

  const cssMap = new Map();
  const scriptMap = new Map();
  const imgMap = new Map();
  await Promise.all(
    Array.from(scheduled.values()).map(async task => {
      try {
        const res = await fetchSingleWorkspaceHtmlAsset(
          wsId,
          scope,
          source,
          task.kind,
          task.relPath,
          task.maxBytes,
          cacheVariant
        );
        if (task.kind === 'css') cssMap.set(task.relPath, res.text);
        else if (task.kind === 'script') scriptMap.set(task.relPath, res.text);
        else if (task.kind === 'image') imgMap.set(task.relPath, res);
      } catch (_) {}
    })
  );

  // Hydrate single-level relative url(...) image references inside fetched CSS files within remaining count budget.
  const cssImgTasks = [];
  for (const [cssRelPath, cssText] of cssMap.entries()) {
    for (const ref of collectCssRelativeImageRefs(cssText, feParentDir(cssRelPath))) {
      if (!ref.relPath || imgMap.has(ref.relPath)) continue;
      if (scheduled.size >= MAX_HTML_ASSET_COUNT) break;
      const key = `image\x1f${ref.relPath}`;
      if (!scheduled.has(key)) {
        scheduled.set(key, { kind: 'image', relPath: ref.relPath, maxBytes: MAX_HTML_IMG_BYTES });
        cssImgTasks.push(ref.relPath);
      }
    }
  }
  if (cssImgTasks.length) {
    await Promise.all(
      cssImgTasks.map(async relPath => {
        try {
          const res = await fetchSingleWorkspaceHtmlAsset(
            wsId,
            scope,
            source,
            'image',
            relPath,
            MAX_HTML_IMG_BYTES,
            cacheVariant
          );
          imgMap.set(relPath, res);
        } catch (_) {}
      })
    );
  }

  const budgetRef = { used: 0, max: MAX_HTML_TOTAL_INLINED_BYTES };
  const { tokens, lastBodyCloseIdx } = scanHtmlTokensLinear(src);
  const parts = [];
  const deferredScripts = [];
  let lastIdx = 0;
  let adjustedBodyCloseIdx = -1;

  for (const tok of tokens) {
    const token = classifyHtmlParsedToken(tok, baseDir);
    if (token.kind === 'passthrough') continue;
    if (lastBodyCloseIdx >= 0 && lastBodyCloseIdx >= lastIdx && lastBodyCloseIdx <= tok.start) {
      adjustedBodyCloseIdx = parts.map(p => p.length).reduce((a, b) => a + b, 0) + (lastBodyCloseIdx - lastIdx);
    }
    parts.push(src.slice(lastIdx, tok.start));
    const closeSuffix = token.selfClosing ? ' />' : '>';
    const styleFn = token.hasInlineStyleLeak || token.hasLeakInlineStyle
      ? cssVal => rewriteCssRelativeImageUrls(cssVal, baseDir, imgMap, budgetRef)
      : null;

    if (token.kind === 'stylesheet') {
      const rawCss = token.relPath ? cssMap.get(token.relPath) : null;
      const cssBaseBytes = rawCss != null ? measureUtf8Bytes(rawCss) : 0;
      if (rawCss != null && budgetRef.used + cssBaseBytes <= budgetRef.max) {
        budgetRef.used += cssBaseBytes;
        const rewrittenCss = rewriteCssRelativeImageUrls(rawCss, feParentDir(token.relPath), imgMap, budgetRef);
        stats.inlinedCss++;
        const mediaAttr = token.media ? ` media="${esc(token.media)}"` : '';
        parts.push(`<style${mediaAttr} data-taskflow-inlined="${esc(token.relPath)}">\n${escapeInlineStyleContent(rewrittenCss)}\n</style>`);
      } else {
        stats.skippedAssets.push(token.raw);
        parts.push(`<!-- taskflow-preview: skipped local stylesheet ${safeHtmlCommentText(token.raw)} -->`);
      }
    } else if (token.kind === 'inline_style') {
      const attrsStr = rewriteHtmlTagAttrs(token.attrsRaw, { rewriteStyleFn: styleFn });
      const rewrittenInlineCss = rewriteCssRelativeImageUrls(token.cssText, baseDir, imgMap, budgetRef);
      parts.push(`<style${attrsStr}>${escapeInlineStyleContent(rewrittenInlineCss)}</style>`);
    } else if (token.kind === 'icon' || token.kind === 'leak_link') {
      parts.push('<!-- taskflow-preview: stripped link -->');
    } else if (token.kind === 'module_script') {
      stats.skippedModules.push(token.raw);
      parts.push(`<!-- taskflow-preview: skipped ES module script ${safeHtmlCommentText(token.raw)} -->`);
    } else if (token.kind === 'classic_script') {
      const jsText = allowScripts && token.relPath ? scriptMap.get(token.relPath) : null;
      const jsBytes = jsText != null ? measureUtf8Bytes(jsText) : 0;
      if (allowScripts && jsText != null && budgetRef.used + jsBytes <= budgetRef.max) {
        budgetRef.used += jsBytes;
        stats.inlinedScripts++;
        const scriptTag = `<script data-taskflow-inlined="${esc(token.relPath)}">\n${escapeInlineScriptContent(jsText)}\n</script>`;
        if (token.isDefer) {
          parts.push(`<!-- taskflow-preview: deferred local script ${safeHtmlCommentText(token.raw)} -->`);
          deferredScripts.push(scriptTag);
        } else {
          parts.push(scriptTag);
        }
      } else {
        stats.skippedScripts.push(token.raw);
        parts.push(`<!-- taskflow-preview: skipped local script ${safeHtmlCommentText(token.raw)} -->`);
      }
    } else if (token.kind === 'image') {
      let nextSrcOrNull = null;
      if (token.hasLeakSrc) {
        const imgEntry = token.relPath ? imgMap.get(token.relPath) : null;
        const imgBytes = imgEntry?.sizeBytes || 0;
        const canInline = Boolean(imgEntry?.dataUrl && budgetRef.used + imgBytes <= budgetRef.max);
        if (canInline) {
          budgetRef.used += imgBytes;
          stats.inlinedImages++;
          nextSrcOrNull = imgEntry.dataUrl;
        } else {
          stats.skippedAssets.push(token.raw);
          nextSrcOrNull = TRANSPARENT_GIF_DATA_URL;
        }
      }
      const attrsStr = rewriteHtmlTagAttrs(token.attrsRaw, {
        urlReplacements: nextSrcOrNull !== null ? { src: nextSrcOrNull } : null,
        stripLeakSrcset: token.hasLeakSet,
        rewriteStyleFn: styleFn,
      });
      parts.push(`<img${attrsStr}${closeSuffix}`);
    } else if (token.kind === 'media_source') {
      const attrsStr = rewriteHtmlTagAttrs(token.attrsRaw, {
        urlReplacements: token.hasLeakSrc ? { src: TRANSPARENT_GIF_DATA_URL } : null,
        stripLeakSrcset: token.hasLeakSet,
        rewriteStyleFn: styleFn,
      });
      parts.push(`<source${attrsStr}${closeSuffix}`);
    } else if (token.kind === 'attr_rewrite') {
      const urlReplacements = resolveAttrRewriteReplacements(token, imgMap, budgetRef, stats);
      const attrsStr = rewriteHtmlTagAttrs(token.attrsRaw, { urlReplacements, rewriteStyleFn: styleFn });
      parts.push(`<${token.tagLower}${attrsStr}${closeSuffix}`);
      if (token.startOnly && token.tagEnd != null) {
        lastIdx = token.tagEnd;
        continue;
      }
    }
    lastIdx = tok.end;
  }
  if (lastBodyCloseIdx >= 0 && lastBodyCloseIdx >= lastIdx) {
    adjustedBodyCloseIdx = parts.map(p => p.length).reduce((a, b) => a + b, 0) + (lastBodyCloseIdx - lastIdx);
  }
  parts.push(src.slice(lastIdx));

  let outHtml = parts.join('');
  if (deferredScripts.length > 0) {
    const deferBlock = `\n${deferredScripts.join('\n')}\n`;
    if (adjustedBodyCloseIdx >= 0) {
      outHtml = `${outHtml.slice(0, adjustedBodyCloseIdx)}${deferBlock}${outHtml.slice(adjustedBodyCloseIdx)}`;
    } else {
      outHtml = `${outHtml}${deferBlock}`;
    }
  }
  const result = { html: outHtml, stats, wsId, scope };
  if (startEpoch === wsHtmlAssetCacheEpoch) {
    setWsHtmlHydratedCache(cacheKey, result);
  }
  return result;
}

function applySandboxedHtmlIframe(iframeEl, htmlText, allowScripts = false, assetCtx = null) {
  if (!iframeEl) return null;
  const scriptsEnabled = Boolean(allowScripts);
  // Security invariant: never combine allow-scripts with allow-same-origin or allow-top-navigation.
  const sandboxVal = scriptsEnabled ? 'allow-scripts' : '';
  const sandboxChanged =
    iframeEl._lastSandbox !== sandboxVal || iframeEl.getAttribute('sandbox') !== sandboxVal;
  if (iframeEl.getAttribute('referrerpolicy') !== 'no-referrer') {
    iframeEl.setAttribute('referrerpolicy', 'no-referrer');
  }
  if (sandboxChanged) {
    iframeEl.setAttribute('sandbox', sandboxVal);
    iframeEl._lastSandbox = sandboxVal;
  }

  const writeSrcdoc = rawHtml => {
    const src = injectSandboxedHtmlCsp(rawHtml, scriptsEnabled);
    if (iframeEl._lastSrcdoc !== src) {
      iframeEl.srcdoc = src;
      iframeEl._lastSrcdoc = src;
    }
  };

  if (!assetCtx || !assetCtx.wsId || !assetCtx.filePath) {
    iframeEl._hydrateSeq = (iframeEl._hydrateSeq || 0) + 1;
    writeSrcdoc(neutralizeRelativeHtmlAssetsSync(htmlText, ''));
    return null;
  }

  const scope = assetCtx.scope || 'workspace';
  const source = assetCtx.source || 'auto';
  const cacheVariant = assetCtx.cacheVariant || '';
  const baseDir = feParentDir(assetCtx.filePath);
  const cacheKey = [assetCtx.wsId, scope, source, cacheVariant, assetCtx.filePath, scriptsEnabled ? 1 : 0, fnv1a32Hex(htmlText)].join('\x1f');
  const cached = getWsHtmlHydratedCache(cacheKey);
  if (cached) {
    iframeEl._hydrateSeq = (iframeEl._hydrateSeq || 0) + 1;
    writeSrcdoc(cached.html);
    return null;
  }

  const info = inspectHtmlLocalReferences(htmlText, baseDir);
  if (!info.hasAnyLocalRef) {
    iframeEl._hydrateSeq = (iframeEl._hydrateSeq || 0) + 1;
    writeSrcdoc(htmlText);
    return null;
  }

  const seq = (iframeEl._hydrateSeq = (iframeEl._hydrateSeq || 0) + 1);
  // Immediately replace document when disabling scripts (ON -> OFF) or on first paint;
  // keep existing rendered frame only during same-sandbox live edits to avoid FOUC flash.
  if (!iframeEl._lastSrcdoc || (sandboxChanged && !scriptsEnabled)) {
    writeSrcdoc(neutralizeRelativeHtmlAssetsSync(htmlText, baseDir));
  }
  return hydrateSandboxedHtmlWorkspaceAssets(htmlText, {
    wsId: assetCtx.wsId,
    scope,
    source,
    cacheVariant,
    filePath: assetCtx.filePath,
    allowScripts: scriptsEnabled,
  })
    .then(res => {
      if (!iframeEl.isConnected || iframeEl._hydrateSeq !== seq) return;
      writeSrcdoc(res?.html ?? neutralizeRelativeHtmlAssetsSync(htmlText, baseDir));
    })
    .catch(() => {
      if (!iframeEl.isConnected || iframeEl._hydrateSeq !== seq) return;
      writeSrcdoc(neutralizeRelativeHtmlAssetsSync(htmlText, baseDir));
    });
}

async function fetchRichPreviewData(
  wsId,
  filePath,
  {
    scope = 'workspace',
    source = 'auto',
    largeMode = 'head',
    prevData = null,
    prevMediaSig = '',
    prevObjectUrl = null,
    entryMeta = null,
    silent = false,
    allowScripts = false,
  } = {}
) {
  if (feDetectKind(filePath) === 'image') {
    const buildMetaSig = m =>
      m ? [wsId, scope, filePath, m.size_bytes ?? '', m.mtime || '', m.sha256 || ''].join('\x1f') : '';
    let latestMeta = null;
    if (silent && prevObjectUrl) {
      latestMeta = await api
        .getWorkspaceFileContent(wsId, filePath, { scope, mode: 'head', source })
        .catch(() => null);
      const nextSig = buildMetaSig(latestMeta || entryMeta);
      if (latestMeta && nextSig && nextSig === prevMediaSig) {
        return { unchanged: true };
      }
    }
    const [{ blob, contentType }, probedMeta] = await Promise.all([
      api.fetchWorkspaceFileBlob(wsId, filePath, { scope, source }),
      latestMeta
        ? Promise.resolve(latestMeta)
        : api.getWorkspaceFileContent(wsId, filePath, { scope, mode: 'head', source }).catch(() => null),
    ]);
    const effMeta = probedMeta || entryMeta;
    const metaSig =
      buildMetaSig(effMeta) || [wsId, scope, filePath, blob.size].join('\x1f');
    const nextUrl = URL.createObjectURL(blob);
    return {
      unchanged: false,
      kind: 'image',
      imgObjectUrl: nextUrl,
      svgObjectUrl: null,
      mediaSig: metaSig,
      htmlFullText: null,
      htmlFullTooLarge: false,
      contentData: {
        is_binary: false,
        mime_type: contentType || effMeta?.mime_type || 'image/*',
        size_bytes: blob.size,
        mtime: effMeta?.mtime || null,
        sha256: effMeta?.sha256 || null,
        zone: effMeta?.zone || (scope === 'tmp' ? 'tmp' : scope === 'data' ? 'process_data' : 'workspace'),
      },
    };
  }

  const data = await api.getWorkspaceFileContent(wsId, filePath, {
    scope,
    mode: largeMode,
    source,
  });
  const sameHash =
    prevData &&
    data &&
    prevData.size_bytes === data.size_bytes &&
    prevData.mtime === data.mtime &&
    prevData.mode === data.mode &&
    prevData.truncated === data.truncated &&
    ((prevData.sha256 && data.sha256 && prevData.sha256 === data.sha256) ||
      (!prevData.sha256 &&
        !data.sha256 &&
        typeof prevData.content === 'string' &&
        typeof data.content === 'string' &&
        fnv1a32Hex(prevData.content) === fnv1a32Hex(data.content)));
  if (silent && sameHash) {
    return { unchanged: true };
  }

  const kind = feDetectKind(filePath, data);
  let nextSvgUrl = null;
  let htmlFullText = null;
  let htmlFullTooLarge = false;

  if (kind === 'svg' && data && !data.is_binary) {
    if (data.truncated && data.size_bytes <= MAX_RICH_PREVIEW_BLOB_BYTES) {
      const { blob } = await api.fetchWorkspaceFileBlob(wsId, filePath, { scope, source });
      const svgBlob = blob.type === 'image/svg+xml' ? blob : new Blob([blob], { type: 'image/svg+xml' });
      nextSvgUrl = URL.createObjectURL(svgBlob);
    } else if (!data.truncated && typeof data.content === 'string') {
      const svgBlob = new Blob([data.content], { type: 'image/svg+xml' });
      nextSvgUrl = URL.createObjectURL(svgBlob);
    }
  } else if (kind === 'html' && data && !data.is_binary) {
    if (!data.truncated) {
      htmlFullText = data.content || '';
    } else if (data.size_bytes <= MAX_RICH_PREVIEW_BLOB_BYTES) {
      const { blob } = await api.fetchWorkspaceFileBlob(wsId, filePath, { scope, source });
      htmlFullText = await blob.text();
    } else {
      htmlFullTooLarge = true;
    }
    if (htmlFullText !== null && !htmlFullTooLarge) {
      if (silent) {
        invalidateWsHtmlAssetCache(wsId, scope);
      }
      const localInfo = inspectHtmlLocalReferences(htmlFullText, feParentDir(filePath));
      if (localInfo.hasAnyLocalRef) {
        await hydrateSandboxedHtmlWorkspaceAssets(htmlFullText, {
          wsId,
          scope,
          filePath,
          source,
          allowScripts: Boolean(allowScripts),
        }).catch(() => null);
      }
    }
  }

  return {
    unchanged: false,
    kind,
    contentData: data,
    imgObjectUrl: null,
    svgObjectUrl: nextSvgUrl,
    mediaSig: '',
    htmlFullText,
    htmlFullTooLarge,
  };
}

function buildMediaPreviewHtml({
  url,
  alt,
  sizeBytes,
  isSvg = false,
  naturalSize = null,
  darkBg = false,
  zoom = 100,
  fitMode = true,
  viewMode = 'rendered',
  rawContent = '',
  truncBanner = '',
  truncated = false,
  codeWrap = false,
  prefix = 'fe',
}) {
  const dimsText = naturalSize ? `${naturalSize.width} × ${naturalSize.height} px` : '';
  const svgSwitchHtml = isSvg
    ? '<div class="flex items-center justify-between gap-2 mb-2">' +
      '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">' +
      `<button type="button" data-${prefix}-svg="rendered" class="seg-pill${viewMode === 'rendered' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">渲染预览</button>` +
      `<button type="button" data-${prefix}-svg="raw" class="seg-pill${viewMode === 'raw' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">SVG 源码</button>` +
      '</div><span class="text-[11px] text-slate-400">通过安全 &lt;img&gt; 上下文隔离脚本渲染</span></div>'
    : '';

  if (isSvg && viewMode === 'raw') {
    const txt = rawContent || '';
    return (
      svgSwitchHtml +
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>SVG 源码 (${txt.split('\n').length} 行)</span>` +
      `<label class="inline-flex items-center gap-1 cursor-pointer"><input type="checkbox" id="${prefix}-code-wrap-chk" ${codeWrap ? 'checked' : ''} /> 自动换行</label>` +
      `</div><div class="fe-code-lines${codeWrap ? ' wrap' : ''} max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(txt, 'code', 'svg')}</div></div>`
    );
  }

  if (isSvg && !url) {
    return (
      svgSwitchHtml +
      '<div class="p-6 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 space-y-2">' +
      `<div class="font-bold">SVG 文件较大 (${formatBytes(sizeBytes)})，超过内联图形渲染上限 (5 MB)</div>` +
      '<div class="text-[11px]">请切换「SVG 源码」查看局部内容或点击「下载原文件」。</div>' +
      '</div>'
    );
  }

  const useFitClass = fitMode && zoom === 100;
  const imgStyle = useFitClass
    ? ''
    : naturalSize && naturalSize.width > 0
      ? `width:${Math.max(1, Math.round((naturalSize.width * zoom) / 100))}px;height:auto;max-width:none;`
      : isSvg
        ? `width:${Math.max(1, Math.round((640 * zoom) / 100))}px;min-height:${Math.max(1, Math.round((240 * zoom) / 100))}px;height:auto;max-width:none;`
        : `width:${zoom}%;height:auto;max-width:none;`;
  return (
    svgSwitchHtml +
    (truncated && isSvg ? '<div class="px-3 py-1.5 mb-2 rounded-lg border border-emerald-200 bg-emerald-50 text-emerald-800 text-[11px]">已自动拉取完整 SVG 矢量文件进行无损渲染。</div>' : '') +
    '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
    '<div class="px-3 py-2 bg-slate-50 border-b border-slate-200 flex flex-wrap items-center justify-between gap-2 text-[11px]">' +
    `<div class="flex items-center gap-2"><span>${isSvg ? 'SVG 安全预览' : '图片预览'} (${formatBytes(sizeBytes)})</span><span id="${prefix}-media-dims" class="badge-mono text-slate-500">${esc(dimsText)}</span></div>` +
    '<div class="flex flex-wrap items-center gap-1.5">' +
    `<button type="button" id="${prefix}-media-bg-btn" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100">${darkBg ? '浅色背景' : '深色背景'}</button>` +
    `<button type="button" data-${prefix}-zoom-fit="1" class="px-2 py-0.5 rounded border ${fitMode ? 'border-indigo-300 bg-indigo-50 text-indigo-700 font-semibold' : 'border-slate-200 bg-white hover:bg-slate-100'}">适应</button>` +
    `<button type="button" data-${prefix}-zoom-set="100" class="px-2 py-0.5 rounded border ${!fitMode && zoom === 100 ? 'border-indigo-300 bg-indigo-50 text-indigo-700 font-semibold' : 'border-slate-200 bg-white hover:bg-slate-100'}">100%</button>` +
    `<button type="button" data-${prefix}-zoom="-25" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100">－</button>` +
    `<span class="badge-mono min-w-[38px] text-center">${zoom}%</span>` +
    `<button type="button" data-${prefix}-zoom="25" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100">＋</button>` +
    '</div></div>' +
    `<div class="fe-media-canvas${darkBg ? ' dark-bg' : ''} p-6 min-h-[260px] flex overflow-auto">` +
    `<img id="${prefix}-media-img" src="${url}" data-is-svg="${isSvg ? '1' : '0'}" alt="${esc(alt)}" class="${useFitClass ? 'fit-mode' : ''}" style="${imgStyle}" />` +
    '</div></div>'
  );
}

function bindMediaImageHandlers(prefix, st) {
  const img = document.getElementById(`${prefix}-media-img`);
  if (!img) return;
  const isSvg = img.getAttribute('data-is-svg') === '1';
  const updateDims = () => {
    if (img.naturalWidth > 0 && img.naturalHeight > 0) {
      img.classList.remove('svg-no-intrinsic-size');
      img.style.minHeight = '';
      st.mediaNaturalSize = { width: img.naturalWidth, height: img.naturalHeight };
      const dimEl = document.getElementById(`${prefix}-media-dims`);
      if (dimEl) dimEl.textContent = `${img.naturalWidth} × ${img.naturalHeight} px`;
      if (!st.mediaFitMode) {
        const px = Math.max(1, Math.round((img.naturalWidth * (st.mediaZoom || 100)) / 100));
        img.style.width = `${px}px`;
      }
      if (prefix === 'qfp' && typeof syncQuickFilePreviewSub === 'function') {
        syncQuickFilePreviewSub();
      }
    } else if (isSvg) {
      img.classList.toggle('svg-no-intrinsic-size', Boolean(st.mediaFitMode && (st.mediaZoom || 100) === 100));
      if (!st.mediaFitMode || (st.mediaZoom || 100) !== 100) {
        const z = st.mediaZoom || 100;
        img.style.width = `${Math.max(1, Math.round((640 * z) / 100))}px`;
        img.style.minHeight = `${Math.max(1, Math.round((240 * z) / 100))}px`;
      } else {
        img.style.minHeight = '';
      }
      const dimEl = document.getElementById(`${prefix}-media-dims`);
      if (dimEl) dimEl.textContent = '矢量自适应';
    }
  };
  const onErr = () => {
    const canvas = img.parentElement;
    if (canvas) {
      canvas.innerHTML = '<div class="text-rose-600 font-medium text-center m-auto">⚠ 图像解码或加载失败</div>';
    }
  };
  if (img.complete) {
    if (img.naturalWidth > 0 || isSvg) updateDims();
    else onErr();
  }
  img.addEventListener('load', updateDims);
  img.addEventListener('error', onErr);
}

function formatHtmlLocalRefSummary(items) {
  const names = [];
  const seen = new Set();
  for (const item of items || []) {
    const clean = String(item?.relPath || item?.raw || '').trim();
    if (!clean) continue;
    const base = clean.split('/').pop() || clean;
    if (!seen.has(base)) {
      seen.add(base);
      names.push(base);
    }
  }
  if (!names.length) return '';
  if (names.length <= 2) return names.join('、');
  return `${names.slice(0, 2).join('、')} 等 ${names.length} 项`;
}

function buildHtmlPreviewHtml({
  rawContent = '',
  fullText = null,
  tooLarge = false,
  sizeBytes = 0,
  viewMode = 'rendered',
  viewport = 'auto',
  allowScripts = false,
  truncBanner = '',
  truncated = false,
  codeWrap = false,
  prefix = 'fe',
  frameId = 'fe-html-iframe',
  filePath = '',
}) {
  const modeBar =
    '<div class="flex flex-wrap items-center justify-between gap-2 mb-2">' +
    '<div class="flex flex-wrap items-center gap-2">' +
    '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">' +
    `<button type="button" data-${prefix}-html="rendered" class="seg-pill${viewMode === 'rendered' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">渲染预览</button>` +
    `<button type="button" data-${prefix}-html="raw" class="seg-pill${viewMode === 'raw' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">HTML 源码</button>` +
    '</div>' +
    (viewMode === 'rendered'
      ? '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5 text-[11px]">' +
        `<button type="button" data-${prefix}-html-vp="auto" class="seg-pill${viewport === 'auto' ? ' active' : ''} px-2 py-0.5 rounded font-medium">自适应</button>` +
        `<button type="button" data-${prefix}-html-vp="desktop" class="seg-pill${viewport === 'desktop' ? ' active' : ''} px-2 py-0.5 rounded font-medium">桌面 1280</button>` +
        `<button type="button" data-${prefix}-html-vp="mobile" class="seg-pill${viewport === 'mobile' ? ' active' : ''} px-2 py-0.5 rounded font-medium">移动 390</button>` +
        '</div>' +
        `<label class="inline-flex items-center gap-1 px-2 py-0.5 rounded-lg border border-slate-200 bg-white cursor-pointer select-none text-[11px]"><input type="checkbox" id="${prefix}-html-scripts-chk" ${allowScripts ? 'checked' : ''} /> <span>沙箱脚本</span></label>`
      : '') +
    '</div>' +
    `<span class="text-[11px] text-slate-500">已启用严格隔离沙箱 (${allowScripts ? 'allow-scripts · 禁用网络/同源访问' : '纯静态无脚本 · 禁用网络/同源访问'})</span>` +
    '</div>';

  if (viewMode === 'raw') {
    const txt = rawContent || '';
    return (
      modeBar +
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>HTML 源码视图 · ${txt.split('\n').length} 行</span>` +
      `<label class="inline-flex items-center gap-1 cursor-pointer"><input type="checkbox" id="${prefix}-code-wrap-chk" ${codeWrap ? 'checked' : ''} /> 自动换行</label>` +
      `</div><div class="fe-code-lines${codeWrap ? ' wrap' : ''} max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(txt, 'code', 'html')}</div></div>`
    );
  }

  if (tooLarge || fullText === null) {
    return (
      modeBar +
      '<div class="p-6 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 space-y-2">' +
      `<div class="font-bold">HTML 文件体积过大 (${formatBytes(sizeBytes)})，超过在线完整渲染上限 (5 MB)</div>` +
      '<div class="text-[11px]">请切换「HTML 源码」查看截取源码，或点击「下载原文件」在本地浏览器打开。</div>' +
      '</div>'
    );
  }

  const vpCls = viewport === 'desktop' ? ' vp-desktop' : viewport === 'mobile' ? ' vp-mobile' : '';
  const largeNote = truncated
    ? '<div class="px-3 py-1.5 mb-2 rounded-lg border border-emerald-200 bg-emerald-50 text-emerald-800 text-[11px]">已自动拉取完整 HTML 文档进行沙箱渲染。</div>'
    : '';
  const localInfo = filePath ? inspectHtmlLocalReferences(fullText, feParentDir(filePath)) : null;
  let assetHint = '';
  if (!allowScripts && localInfo && localInfo.localScripts.length > 0) {
    const sampleNames = formatHtmlLocalRefSummary(localInfo.localScripts);
    assetHint = `<div class="px-3 py-1.5 mb-2 rounded-lg border border-amber-200 bg-amber-50 text-amber-900 text-[11px]">检测到本地脚本（${esc(sampleNames)}），当前为纯静态无脚本沙箱，依赖脚本的样式可能未生效；勾选上方「沙箱脚本」可内联执行本地脚本（仍严格禁用网络与同源访问）。</div>`;
  } else if (allowScripts && localInfo && localInfo.localModules.length > 0) {
    const sampleModNames = formatHtmlLocalRefSummary(localInfo.localModules);
    assetHint = `<div class="px-3 py-1.5 mb-2 rounded-lg border border-slate-200 bg-slate-50 text-slate-600 text-[11px]">已内联同工作区样式与本地脚本；ES 模块脚本（${esc(sampleModNames)}）在静态沙箱中已跳过，仅展示静态布局与样式。</div>`;
  }
  return (
    modeBar +
    largeNote +
    assetHint +
    `<div class="fe-html-frame-wrap"><iframe id="${frameId}" class="fe-html-iframe${vpCls}" sandbox="${allowScripts ? 'allow-scripts' : ''}" referrerpolicy="no-referrer" title="HTML 安全沙箱预览"></iframe></div>`
  );
}

function feDetectKind(filePath, contentResp = null) {
  const lower = String(filePath || '').toLowerCase();
  const mime = String(contentResp?.mime_type || '').toLowerCase();
  if (/\.(png|jpe?g|webp|gif|bmp|ico|avif)$/.test(lower)) return 'image';
  if (contentResp?.is_binary) return 'binary';
  if (lower.endsWith('.md') || lower.endsWith('.markdown')) return 'markdown';
  if (lower.endsWith('.html') || lower.endsWith('.htm') || mime.startsWith('text/html')) return 'html';
  if (lower.endsWith('.svg') || mime === 'image/svg+xml') return 'svg';
  if (lower.endsWith('.json') || lower.endsWith('.ndjson')) return 'json';
  if (contentResp?.truncated || lower.endsWith('.log')) return 'log_or_code';
  return 'code';
}

function isRichPreviewableKind(kind) {
  return kind === 'markdown' || kind === 'image' || kind === 'svg' || kind === 'html';
}

function feFileIcon(node) {
  const tag = (label, cls) =>
    `<span class="badge-mono text-[9px] font-bold px-1 py-0.5 rounded border ${cls} shrink-0">${label}</span>`;
  if (node.isDir) {
    if (node.path === 'artifacts') return tag('ART', 'bg-emerald-50 text-emerald-700 border-emerald-200');
    if (node.path === 'tmp') return tag('TMP', 'bg-amber-50 text-amber-700 border-amber-200');
    if (node.path === '.taskflow') return tag('SYS', 'bg-violet-50 text-violet-700 border-violet-200');
    return tag('DIR', 'bg-slate-100 text-slate-600 border-slate-200');
  }
  const lower = String(node.path || '').toLowerCase();
  if (lower.endsWith('.md') || lower.endsWith('.markdown')) {
    return tag('MD', 'bg-indigo-50 text-indigo-700 border-indigo-200');
  }
  if (lower.endsWith('.html') || lower.endsWith('.htm')) {
    return tag('HTML', 'bg-orange-50 text-orange-700 border-orange-200');
  }
  if (lower.endsWith('.json') || lower.endsWith('.ndjson')) {
    return tag('JSON', 'bg-cyan-50 text-cyan-700 border-cyan-200');
  }
  if (/\.(svg|png|jpe?g|webp|gif|bmp|ico|avif)$/.test(lower)) {
    return tag('IMG', 'bg-violet-50 text-violet-700 border-violet-200');
  }
  if (/\.(tar\.gz|tgz|zip|gz|bin|exe)$/.test(lower)) {
    return tag('BIN', 'bg-amber-50 text-amber-700 border-amber-200');
  }
  if (lower.endsWith('.log')) {
    return tag('LOG', 'bg-slate-100 text-slate-700 border-slate-200');
  }
  return tag('TXT', 'bg-slate-50 text-slate-500 border-slate-200');
}

function feZoneBadge(zone, relPath = '') {
  if (zone === 'process_data') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-cyan-200 bg-cyan-50 text-cyan-800 text-[10px] font-semibold">中间数据 · 只读</span>';
  }
  if (zone === 'artifacts') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[10px] font-semibold">成果 · 同步</span>';
  }
  if (zone === 'tmp') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[10px] font-semibold">临时 · 仅本机</span>';
  }
  if (zone === 'system') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-violet-200 bg-violet-50 text-violet-700 text-[10px] font-semibold">系统目录</span>';
  }
  const cleanPath = String(relPath || '').replace(/^\/+/, '');
  if (cleanPath === 'drafts' || cleanPath.startsWith('drafts/')) {
    return '<span class="px-1.5 py-0.5 rounded-full border border-indigo-200 bg-indigo-50 text-indigo-700 text-[10px] font-semibold">草案 · Git</span>';
  }
  return '<span class="px-1.5 py-0.5 rounded-full border border-slate-200 bg-slate-100 text-slate-700 text-[10px] font-semibold">工作区文件</span>';
}

function renderWorkspaceFileLinkButton(labelHtml, scope, relPath, opts = null, lineAnchor = '') {
  const kind = feDetectKind(relPath);
  const icon = kind === 'markdown' ? '📝' : kind === 'image' || kind === 'svg' ? '🖼' : kind === 'html' ? '🌐' : '📄';
  const kindCls = kind === 'markdown' ? 'kind-md' : kind === 'image' || kind === 'svg' ? 'kind-img' : kind === 'html' ? 'kind-html' : '';
  const srcMode = effectiveScopeSource(scope, opts?.source);
  const tip = `${relPath}${lineAnchor || ''}（点击${isRichPreviewableKind(kind) ? '即时预览' : '在文件浏览器中查看'}）`;
  return `<button type="button" data-action="wc-open-ws-file" ${opts?.wsId ? `data-ws-id="${esc(opts.wsId)}"` : ''} data-scope="${esc(scope)}" data-path="${esc(relPath)}" data-source="${esc(srcMode)}" title="${esc(tip)}" class="acp-file-link ${kindCls}">${icon} ${labelHtml}${lineAnchor ? `<span class="opacity-65 ml-0.5">${esc(lineAnchor)}</span>` : ''}</button>`;
}

function renderWorkspaceInlineImageFigure(altHtml, scope, relPath, opts, rawCaption = '') {
  const wsId = opts?.wsId || '';
  const srcMode = effectiveScopeSource(scope, opts?.source);
  const captionText = altHtml || esc(rawCaption || relPath);
  const openBtn = wsId
    ? `<button type="button" data-action="wc-open-ws-file" data-ws-id="${esc(wsId)}" data-scope="${esc(scope)}" data-path="${esc(relPath)}" data-source="${esc(srcMode)}" class="text-indigo-600 hover:underline font-medium shrink-0">大图预览</button>`
    : '';
  return `<figure class="ws-inline-img-card" data-ws-inline-img="1" data-ws-id="${esc(wsId)}" data-scope="${esc(scope)}" data-path="${esc(relPath)}" data-source="${esc(srcMode)}"><div class="ws-inline-img-placeholder" data-inline-img-slot="1">🖼 正在加载工作区图片 <span class="badge-mono">${esc(relPath)}</span> ...</div><figcaption class="ws-inline-img-caption"><span class="truncate">${captionText}</span>${openBtn}</figcaption></figure>`;
}

function invalidateWsInlineImgCache(wsId = null, scope = null, relPath = null) {
  wsInlineImgCacheEpoch++;
  for (const [key, entry] of wsInlineImgCache.entries()) {
    const matchWs = !wsId || entry.wsId === wsId;
    const matchScope = !scope || entry.scope === scope;
    const matchPath = !relPath || entry.relPath === relPath;
    if (matchWs && matchScope && matchPath) {
      if (entry?.url) {
        try { URL.revokeObjectURL(entry.url); } catch (_) {}
      }
      wsInlineImgCache.delete(key);
    }
  }
}

async function hydrateWorkspaceInlineImages(container) {
  if (!container || typeof container.querySelectorAll !== 'function') return;
  const figures = Array.from(container.querySelectorAll('figure[data-ws-inline-img="1"]'));
  if (!figures.length) return;

  await Promise.all(figures.map(async fig => {
    const wsId = fig.getAttribute('data-ws-id');
    const scope = fig.getAttribute('data-scope') || 'workspace';
    const relPath = fig.getAttribute('data-path') || '';
    const source = effectiveScopeSource(scope, fig.getAttribute('data-source') || 'auto');
    if (!wsId || !relPath) return;

    const cacheKey = [wsId, scope, source, relPath].join(WS_INLINE_IMG_KEY_SEP);
    if (fig.dataset.imgLoadedKey === cacheKey && wsInlineImgCache.has(cacheKey)) return;

    const slot = fig.querySelector('[data-inline-img-slot="1"]');
    if (!slot) return;

    const applyUrl = url => {
      if (!fig.isConnected) return;
      const altText = fig.querySelector('figcaption span')?.textContent || relPath;
      const img = document.createElement('img');
      img.src = url;
      img.alt = altText;
      img.className = 'ws-inline-img-thumb cursor-zoom-in';
      img.title = `${relPath}（点击即时大图预览）`;
      const isSvgRel = relPath.toLowerCase().endsWith('.svg');
      const syncSvgSize = () => {
        if (isSvgRel && img.naturalWidth === 0) {
          img.classList.add('svg-no-intrinsic-size');
        }
      };
      img.addEventListener('load', syncSvgSize);
      img.addEventListener('error', () => {
        if (!fig.isConnected) return;
        const errDiv = document.createElement('div');
        errDiv.className = 'text-[11px] text-rose-600 px-2 py-1';
        errDiv.textContent = `⚠ 图片解码或加载失败 (${relPath})`;
        img.replaceWith(errDiv);
      });
      img.addEventListener('click', () => {
        if (typeof openQuickFilePreview === 'function') {
          openQuickFilePreview(wsId, { scope, path: relPath, source });
        }
      });
      slot.replaceWith(img);
      if (img.complete) syncSvgSize();
      fig.dataset.imgLoadedKey = cacheKey;
    };

    const cached = wsInlineImgCache.get(cacheKey);
    if (cached?.url) {
      wsInlineImgCache.delete(cacheKey);
      wsInlineImgCache.set(cacheKey, cached);
      applyUrl(cached.url);
      return;
    }

    const startEpoch = wsInlineImgCacheEpoch;
    let req = wsInlineImgInflight.get(cacheKey);
    if (!req) {
      req = api
        .fetchWorkspaceFileBlob(wsId, relPath, { scope, source })
        .then(({ blob, contentType }) => {
          const isSvg = relPath.toLowerCase().endsWith('.svg') || /^image\/svg\+xml/i.test(contentType || '');
          const safeBlob = isSvg && blob.type !== 'image/svg+xml'
            ? new Blob([blob], { type: 'image/svg+xml' })
            : blob;
          if (safeBlob.size > MAX_RICH_PREVIEW_BLOB_BYTES) {
            throw new Error(`图片体积超过内联预览上限 (${formatBytes(safeBlob.size)})`);
          }
          const url = URL.createObjectURL(safeBlob);
          if (startEpoch !== wsInlineImgCacheEpoch) {
            revokeObjectUrlSafely(url);
            throw new Error('图片缓存已失效，请重试');
          }
          if (wsInlineImgCache.size >= WS_INLINE_IMG_CACHE_MAX) {
            const oldestKey = wsInlineImgCache.keys().next().value;
            const oldest = wsInlineImgCache.get(oldestKey);
            wsInlineImgCache.delete(oldestKey);
            if (oldest?.url) {
              try { URL.revokeObjectURL(oldest.url); } catch (_) {}
            }
          }
          const entry = {
            wsId,
            scope,
            source,
            relPath,
            url,
            sizeBytes: safeBlob.size,
            contentType: safeBlob.type || contentType || '',
          };
          wsInlineImgCache.set(cacheKey, entry);
          return entry;
        })
        .finally(() => {
          wsInlineImgInflight.delete(cacheKey);
        });
      wsInlineImgInflight.set(cacheKey, req);
    }

    try {
      const entry = await req;
      applyUrl(entry.url);
    } catch (err) {
      if (slot && fig.isConnected) {
        slot.innerHTML =
          `⚠ 图片加载失败 (${esc(relPath)}): ${esc(err?.message || '无法读取')} ` +
          '<button type="button" data-inline-img-retry="1" class="ml-1.5 px-1.5 py-0.5 rounded border border-slate-300 bg-white text-slate-700 hover:bg-slate-100 text-[10px]">重试</button>';
        slot.querySelector('[data-inline-img-retry]')?.addEventListener('click', ev => {
          ev.stopPropagation();
          wsInlineImgCache.delete(cacheKey);
          slot.innerHTML = `🖼 正在加载工作区图片 <span class="badge-mono">${esc(relPath)}</span> ...`;
          hydrateWorkspaceInlineImages(container);
        });
      }
    }
  }));
}

function feRenderMarkdownSafe(mdText, opts = null) {
  const lines = String(mdText || '').replace(/\r\n/g, '\n').split('\n');
  const html = [];
  let inCode = false;
  let codeLines = [];
  let listTag = null;
  let listItems = [];
  let inTable = false;
  let tableRows = [];
  const inlineFmt = s => {
    const tokens = [];
    const stash = frag => {
      const idx = tokens.length;
      tokens.push(frag);
      return `\uE000TK${idx}\uE001`;
    };
    const expandTokens = str => {
      let cur = String(str || '');
      for (let pass = 0; pass < 4 && cur.indexOf('\uE000TK') !== -1; pass++) {
        cur = cur.replace(/\uE000TK(\d+)\uE001/g, (_, idx) => tokens[Number(idx)] ?? '');
      }
      return cur;
    };
    const toPlainEscapedText = str =>
      expandTokens(str)
        .replace(/<[^>]*>/g, '')
        .replace(/"/g, '&quot;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .trim();
    const sanitizeLinkInnerHtml = frag =>
      expandTokens(frag)
        .replace(/<a\b[^>]*>([\s\S]*?)<\/a>/gi, '$1')
        .replace(/<button\b[^>]*>[\s\S]*?<\/button>/gi, '');
    const replaceMarkdownBracketLinks = (text, isImage, replacer) => {
      const MAX_URL_LEN = 2048;
      let res = '';
      let i = 0;
      while (i < text.length) {
        let openBracket = -1;
        if (isImage) {
          if (text[i] === '!' && text[i + 1] === '[') openBracket = i + 1;
        } else if (text[i] === '[' && (i === 0 || text[i - 1] !== '!')) {
          openBracket = i;
        }
        if (openBracket === -1) {
          res += text[i++];
          continue;
        }
        const closeBracket = text.indexOf(']', openBracket + 1);
        if (
          closeBracket === -1 ||
          (!isImage && closeBracket === openBracket + 1) ||
          text[closeBracket + 1] !== '('
        ) {
          res += text[i++];
          continue;
        }
        let depth = 1;
        let k = closeBracket + 2;
        let validUrl = true;
        while (k < text.length && depth > 0 && k - (closeBracket + 2) <= MAX_URL_LEN) {
          const ch = text[k];
          if (ch === '(') depth++;
          else if (ch === ')') depth--;
          else if (/\s/.test(ch)) {
            validUrl = false;
            break;
          }
          k++;
        }
        if (!validUrl || depth !== 0) {
          res += text[i++];
          continue;
        }
        const innerLabel = text.slice(openBracket + 1, closeBracket);
        const rawEscUrl = text.slice(closeBracket + 2, k - 1);
        if (!rawEscUrl) {
          res += text[i++];
          continue;
        }
        res += replacer(innerLabel, rawEscUrl);
        i = k;
      }
      return res;
    };

    let out = esc(String(s || '').replace(/[\uE000\uE001]/g, ''));
    out = out.replace(/`([^`]+)`/g, (_, codeBody) => stash(`<code>${codeBody}</code>`));

    // Render Markdown images before links so `!` is never left dangling
    out = replaceMarkdownBracketLinks(out, true, (altHtml, escapedUrl) => {
      const rawUrl = escapedUrl.replace(/&amp;/g, '&').trim();
      const safeAltAttr = toPlainEscapedText(altHtml);
      const safeCaption = expandTokens(altHtml);
      if (/^https?:\/\//i.test(rawUrl)) {
        return stash(
          `<figure class="ws-inline-img-card"><a href="${esc(rawUrl)}" target="_blank" rel="noopener noreferrer" class="block"><img src="${esc(rawUrl)}" alt="${safeAltAttr}" loading="lazy" referrerpolicy="no-referrer" class="ws-inline-img-thumb" /></a>${safeCaption ? `<figcaption class="ws-inline-img-caption"><span>${safeCaption}</span></figcaption>` : ''}</figure>`
        );
      }
      if (/^(javascript|vbscript|data):/i.test(rawUrl) || rawUrl.startsWith('//')) {
        return stash(`<span class="acp-file-chip">🚫 ${safeCaption || '已拦截不安全图片链接'}</span>`);
      }
      if (opts?.wsId) {
        const resolved = resolveRelativeScopedPath(rawUrl, opts);
        if (resolved && resolved.relPath) {
          const linkOpts = { ...opts, source: resolved.source };
          const k = feDetectKind(resolved.relPath);
          if (k === 'image' || k === 'svg') {
            return stash(renderWorkspaceInlineImageFigure(safeCaption, resolved.scope, resolved.relPath, linkOpts, resolved.relPath));
          }
          return stash(renderWorkspaceFileLinkButton(safeCaption || esc(resolved.relPath), resolved.scope, resolved.relPath, linkOpts, resolved.lineAnchor));
        }
      }
      if (/^file:\/\//i.test(rawUrl)) {
        const resolved = resolveWorkspaceFileLink(rawUrl, opts);
        return stash(`<span class="acp-file-chip" title="${esc(resolved.fullPath || rawUrl)}">🖼 ${safeCaption || esc(resolved.relPath || rawUrl)}</span>`);
      }
      return stash(`<span class="acp-file-chip">🖼 ${safeCaption || esc(rawUrl)}</span>`);
    });

    out = replaceMarkdownBracketLinks(out, false, (label, escapedUrl) => {
      const rawUrl = escapedUrl.replace(/&amp;/g, '&').trim();
      const safeLabelHtml = sanitizeLinkInnerHtml(label);
      if (/^https?:\/\//i.test(rawUrl)) {
        return stash(`<a href="${esc(rawUrl)}" target="_blank" rel="noopener noreferrer">${safeLabelHtml}</a>`);
      }
      if (/^(javascript|vbscript|data):/i.test(rawUrl) || rawUrl.startsWith('//')) {
        return stash(`<span>${safeLabelHtml}</span>`);
      }
      if (opts?.wsId && !rawUrl.startsWith('#')) {
        const resolved = resolveRelativeScopedPath(rawUrl, opts);
        if (resolved && resolved.relPath && (resolved.explicit || opts?.allowRelativeLinks)) {
          return stash(
            renderWorkspaceFileLinkButton(
              safeLabelHtml,
              resolved.scope,
              resolved.relPath,
              { ...opts, source: resolved.source },
              resolved.lineAnchor
            )
          );
        }
      }
      if (/^file:\/\//i.test(rawUrl)) {
        const resolved = resolveWorkspaceFileLink(rawUrl, opts);
        return stash(`<span class="acp-file-chip" title="${esc(resolved.fullPath || rawUrl)}">${resolved.isDir ? '📁' : '📄'} ${safeLabelHtml}</span>`);
      }
      return `[${expandTokens(label)}](${escapedUrl})`;
    });

    out = out
      .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>')
      .replace(/(^|[^\*])\*([^\s*][^*]*?)\*/g, '$1<em>$2</em>');
    out = expandTokens(out);
    return out;
  };
  const renderCodeBlock = codeStr =>
    `<div class="md-code-wrap relative group"><button type="button" data-action="copy-md-code" class="md-copy-code">复制</button><pre><code>${esc(codeStr)}</code></pre></div>`;
  const flushList = () => {
    if (listTag) {
      html.push(
        `<${listTag}>${listItems
          .map(it => {
            const taskMatch = /^\[( |x|X)\]\s+(.*)$/.exec(it);
            if (taskMatch && listTag === 'ul') {
              const checked = taskMatch[1].toLowerCase() === 'x';
              return `<li class="list-none -ml-4 flex items-start gap-1.5"><input type="checkbox" disabled ${checked ? 'checked' : ''} class="mt-1 rounded border-slate-300" /><span>${inlineFmt(taskMatch[2])}</span></li>`;
            }
            return `<li>${inlineFmt(it)}</li>`;
          })
          .join('')}</${listTag}>`
      );
      listTag = null;
      listItems = [];
    }
  };
  const flushTable = () => {
    if (inTable && tableRows.length) {
      const head = tableRows[0];
      const body = tableRows.slice(2);
      html.push(
        `<table><thead><tr>${head.map(c => `<th>${inlineFmt(c)}</th>`).join('')}</tr></thead>` +
          `<tbody>${body.map(r => `<tr>${r.map(c => `<td>${inlineFmt(c)}</td>`).join('')}</tr>`).join('')}</tbody></table>`
      );
      inTable = false;
      tableRows = [];
    }
  };
  lines.forEach(line => {
    if (/^```/.test(line.trim())) {
      flushList();
      flushTable();
      if (!inCode) {
        inCode = true;
        codeLines = [];
      } else {
        html.push(renderCodeBlock(codeLines.join('\n')));
        inCode = false;
        codeLines = [];
      }
      return;
    }
    if (inCode) {
      codeLines.push(line);
      return;
    }
    if (/^\s*\|.*\|\s*$/.test(line)) {
      flushList();
      inTable = true;
      tableRows.push(line.trim().slice(1, -1).split('|').map(c => c.trim()));
      return;
    } else {
      flushTable();
    }
    if (/^\s*[-*]\s+/.test(line)) {
      if (listTag && listTag !== 'ul') flushList();
      listTag = 'ul';
      listItems.push(line.replace(/^\s*[-*]\s+/, ''));
      return;
    } else if (/^\s*\d+\.\s+/.test(line)) {
      if (listTag && listTag !== 'ol') flushList();
      listTag = 'ol';
      listItems.push(line.replace(/^\s*\d+\.\s+/, ''));
      return;
    } else {
      flushList();
    }
    const t = line.trim();
    if (!t) return;
    if (/^###\s+/.test(t)) html.push(`<h3>${inlineFmt(t.slice(4))}</h3>`);
    else if (/^##\s+/.test(t)) html.push(`<h2>${inlineFmt(t.slice(3))}</h2>`);
    else if (/^#\s+/.test(t)) html.push(`<h1>${inlineFmt(t.slice(2))}</h1>`);
    else if (/^>\s+/.test(t)) html.push(`<blockquote>${inlineFmt(t.slice(2))}</blockquote>`);
    else {
      const renderedLine = inlineFmt(t);
      if (/^<figure\b[\s\S]*<\/figure>$/.test(renderedLine)) html.push(renderedLine);
      else html.push(`<p>${renderedLine}</p>`);
    }
  });
  flushList();
  flushTable();
  if (inCode) {
    html.push(renderCodeBlock(codeLines.join('\n')));
  }
  return html.join('\n');
}

function feHighlightLine(rawLine, kind, lang) {
  const escaped = esc(rawLine);
  if (kind === 'json') {
    return escaped
      .replace(/^(\s*&quot;[^&]+&quot;)(\s*:)/, '<span class="fe-tk-key">$1</span>$2')
      .replace(/:\s*(&quot;[^&]*&quot;)/g, ': <span class="fe-tk-str">$1</span>')
      .replace(/:\s*(-?\d+(?:\.\d+)?)/g, ': <span class="fe-tk-num">$1</span>')
      .replace(/:\s*(true|false|null)\b/g, ': <span class="fe-tk-bool">$1</span>');
  }
  if (kind === 'log_or_code' || lang === 'log') {
    if (/\bERROR\b/.test(rawLine)) return `<span class="fe-log-err">${escaped}</span>`;
    if (/\bWARN\b/.test(rawLine)) return `<span class="fe-log-warn">${escaped}</span>`;
    if (/\bINFO\b/.test(rawLine)) return `<span class="fe-log-info">${escaped}</span>`;
  }
  if (/^\s*(#|\/\/)/.test(rawLine)) return `<span class="fe-tk-cmt">${escaped}</span>`;
  return escaped.replace(
    /\b(pub|fn|let|use|import|from|return|if|else|set|echo|async|await)\b/g,
    '<span class="fe-tk-kw">$1</span>'
  );
}

function feRenderCodeLines(text, kind, lang) {
  return String(text || '')
    .split('\n')
    .map(
      (line, i) =>
        `<div class="fe-code-line"><span class="fe-ln">${i + 1}</span><span class="fe-lc">${feHighlightLine(line, kind, lang)}</span></div>`
    )
    .join('');
}

function syncWorkspaceFilesHeaderMeta() {
  if (!feState.open || !feState.wsId) return;
  const w = feCurrentWorkspace();
  if (!w) return;

  const switcher = document.getElementById('fe-ws-switcher');
  if (switcher) {
    const list = state.allWorkspaces.length ? state.allWorkspaces : [w];
    const sig = list.map(item => `${item.workspace_id}:${item.name}`).join('|');
    if (sig !== feState.lastSwitcherSig && document.activeElement !== switcher) {
      switcher.innerHTML = list
        .map(
          item =>
            `<option value="${esc(item.workspace_id)}" ${item.workspace_id === w.workspace_id ? 'selected' : ''}>${esc(item.workspace_id)} · ${esc(item.name)}</option>`
        )
        .join('');
      feState.lastSwitcherSig = sig;
    } else if (switcher.value !== w.workspace_id && document.activeElement !== switcher) {
      switcher.value = w.workspace_id;
    }
  }

  const isDataScope = feState.scope === 'data';
  const isTmpScope = feState.scope === 'tmp';
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) {
    titleEl.textContent = isDataScope
      ? `中间数据只读浏览 · ${w.name}`
      : isTmpScope
        ? `临时目录只读浏览 · ${w.name}`
        : `工作区文件管理 · ${w.name}`;
  }
  if (subEl) {
    subEl.textContent = isDataScope
      ? `${w.workspace_id} · 中间数据目录 ${w.active_data_dir || '未分配'} · 节点 ${w.assigned_node_id || '待调度'}`
      : isTmpScope
        ? `${w.workspace_id} · 独立临时目录 tmp/${w.workspace_id} (只读实时) · 节点 ${w.assigned_node_id || '待调度'}`
        : `${w.workspace_id} · workspaces/${w.work_dir || w.workspace_id} · 节点 ${w.assigned_node_id || '待调度'} · Epoch ${w.current_epoch}`;
  }

  const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100 text-slate-700' };
  const stEl = document.getElementById('fe-ws-status');
  if (stEl) {
    stEl.className = `px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
    stEl.textContent = sm.label;
  }

  const modeBadge = document.getElementById('fe-scope-mode-badge');
  if (modeBadge) {
    if (isDataScope) {
      modeBadge.className =
        'px-2 py-0.5 rounded-full border border-cyan-200 bg-cyan-50 text-cyan-800 text-[11px] font-semibold';
      modeBadge.textContent = '只读';
    } else if (isTmpScope) {
      modeBadge.className =
        'px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[11px] font-semibold';
      modeBadge.textContent = '只读';
    } else if (feCanEditWorkspaceFiles(w)) {
      modeBadge.className =
        'px-2 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-semibold';
      modeBadge.textContent = '可编辑';
    } else {
      modeBadge.className =
        'px-2 py-0.5 rounded-full border border-slate-200 bg-slate-100 text-slate-700 text-[11px] font-semibold';
      modeBadge.textContent = '只读';
    }
  }

  document.querySelectorAll('#fe-scope-switch-wrap [data-fe-scope]').forEach(btn => {
    const s = btn.getAttribute('data-fe-scope');
    const active = s === feState.scope;
    btn.classList.toggle('active', active);
    btn.classList.toggle('text-slate-600', !active);
  });

  const opsBar = document.getElementById('fe-ws-ops-bar');
  if (opsBar) {
    opsBar.classList.toggle('hidden', !feCanEditWorkspaceFiles(w));
  }

  const consoleBtn = document.getElementById('fe-act-console');
  if (consoleBtn) {
    consoleBtn.classList.remove('hidden');
    if (w.status === 'AWAITING_INPUT') {
      consoleBtn.className =
        'px-2.5 py-1.5 rounded-lg bg-violet-600 text-white hover:bg-violet-700 font-semibold';
      consoleBtn.textContent = '控制台 (待响应)';
    } else {
      consoleBtn.className =
        'px-2.5 py-1.5 rounded-lg bg-slate-900 text-white hover:bg-slate-800 font-medium';
      consoleBtn.textContent = '控制台';
    }
  }
  const migrateBtn = document.getElementById('fe-act-migrate');
  if (migrateBtn) {
    migrateBtn.textContent = w.status === 'UNBOUND' ? '派发节点' : '迁移';
  }

  const relRootEl = document.getElementById('fe-rel-root');
  if (relRootEl) {
    relRootEl.textContent = isDataScope
      ? `data_dir (${w.data_repo_branch || w.process_data_store?.work_branch || w.process_data_store?.base_ref || '--'})`
      : isTmpScope
        ? `tmp/${w.workspace_id}`
        : `workspaces/${w.work_dir || w.workspace_id}`;
  }

  const metaSumEl = document.getElementById('fe-meta-summary');
  if (metaSumEl) {
    metaSumEl.innerHTML =
      `<span>节点：<b class="text-slate-800">${esc(w.assigned_node_id || '待调度')}</b></span>` +
      `<span>Epoch ${w.current_epoch} · v${w.context_revision}</span>` +
      `<span>提交 ${esc((w.head_commit_sha || '--').slice(0, 8))}</span>` +
      (w.active_item_id ? `<span class="text-indigo-700">当前项：${esc(w.active_item_id)}</span>` : '');
  }
  feRenderStatusBanners(w, feState.treeData);
}

function feRenderStatusBanners(w, treeResp) {
  if (!w) return;
  const isDataScope = feState.scope === 'data';
  const isTmpScope = feState.scope === 'tmp';
  const canLive = Boolean(treeResp?.can_live);

  const syncBanner = document.getElementById('fe-sync-banner');
  if (syncBanner) {
    const hasPendingSync = Boolean(
      feCanEditWorkspaceFiles(w) &&
        w.assigned_node_id &&
        w.head_commit_sha &&
        w.head_commit_sha !== w.node_synced_commit_sha
    );
    syncBanner.classList.toggle('hidden', !hasPendingSync);
    if (hasPendingSync) {
      const isRunning = w.status === 'ACTIVE' || w.status === 'AWAITING_INPUT';
      const headShort = (w.head_commit_sha || '--').slice(0, 8);
      const nodeShort = (w.node_synced_commit_sha || '未知').slice(0, 8);
      syncBanner.innerHTML =
        `<div class="flex flex-wrap items-center gap-2">` +
        `<span class="px-2 py-0.5 rounded-full bg-amber-200 text-amber-950 font-bold">待分派同步</span>` +
        `<span>控制面提交 <code class="badge-mono font-bold">${esc(headShort)}</code> 尚未分派到节点 <b class="badge-mono">${esc(w.assigned_node_id)}</b>（节点当前：<code class="badge-mono">${esc(nodeShort)}</code>）${isRunning ? ' · 当前有任务运行中，需确认后分派' : ''}</span>` +
        `</div>` +
        `<button type="button" id="fe-dispatch-sync-btn" class="px-3 py-1 rounded-lg bg-amber-600 text-white font-semibold hover:bg-amber-700 shrink-0">立即分派到节点</button>`;
    }
  }

  const wsGitBar = document.getElementById('fe-ws-git-bar');
  const gs = state.wsGitStatusById[w.workspace_id] || null;
  const gsLoading = Boolean(state.wsGitStatusLoading[w.workspace_id]);
  const canRefreshRemote = Boolean(w.assigned_node_id && w.status !== 'MIGRATING');

  if (wsGitBar) {
    wsGitBar.classList.toggle('hidden', isDataScope || isTmpScope);
    if (!isDataScope && !isTmpScope) {
      const wsRepo = gs?.workspace_repo || null;
      const wsFallbackBranch =
        (w.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED' && w.current_epoch > 0
          ? `ws/${w.workspace_id}/epoch-${w.current_epoch}`
          : w.git_source?.base_ref || 'main';
      const branchTxt = wsRepo?.detached_head ? '游离 HEAD' : wsRepo?.branch || wsFallbackBranch;
      const shaShort = (wsRepo?.head_sha || w.head_commit_sha || '--').slice(0, 8);
      const expKey = `${w.workspace_id}:workspace`;
      const expanded = Boolean(state.wsGitDirtyExpanded[expKey]);
      const showDirtyBtn = Boolean(wsRepo && wsRepo.dirty_count > 0);
      wsGitBar.innerHTML =
        `<div class="flex flex-wrap items-center gap-2 min-w-0">` +
        `<span class="px-2 py-0.5 rounded-full bg-indigo-100 border border-indigo-300 text-indigo-900 font-bold">工作目录 Git</span>` +
        `<span class="badge-mono">分支 <b>${esc(branchTxt)}</b> @ <b>${esc(shaShort)}</b></span>` +
        renderGitLocalBadge(wsRepo) +
        renderGitRemoteBadge(wsRepo) +
        (wsRepo?.error && wsRepo.sync_state === 'REMOTE_UNREACHABLE'
          ? `<span class="text-rose-700 truncate max-w-xs" title="${esc(wsRepo.error)}">${esc(wsRepo.error)}</span>`
          : '') +
        `</div>` +
        `<div class="flex items-center gap-1.5 shrink-0">` +
        (showDirtyBtn
          ? `<button type="button" data-git-toggle-dirty="${esc(expKey)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-50 text-amber-900 font-semibold">${expanded ? '收起未提交' : `未提交清单 (${wsRepo.dirty_count})`}</button>`
          : '') +
        `<button type="button" data-git-refresh-ws="${esc(w.workspace_id)}" data-git-scope="workspace" ${!canRefreshRemote || gsLoading ? 'disabled' : ''} class="px-2.5 py-1 rounded-lg border border-indigo-300 bg-white hover:bg-indigo-100 text-indigo-800 font-semibold disabled:opacity-40">${gsLoading ? '核对中...' : '检查远端'}</button>` +
        `<button type="button" id="fe-clean-tmp-btn" ${canLive ? '' : 'disabled'} title="清理节点本地 $TASKFLOW_TMP_DIR 临时文件" class="px-2.5 py-1 rounded-lg border border-slate-300 bg-white hover:bg-rose-50 hover:text-rose-700 hover:border-rose-300 text-slate-700 font-semibold disabled:opacity-40">🧹 清理 tmp/</button>` +
        `</div>` +
        (expanded ? renderGitDirtySamplePanel(wsRepo) : '');
    }
  }

  const dataGitBar = document.getElementById('fe-data-git-bar');
  if (dataGitBar) {
    const ds = treeResp?.data_repo_summary;
    const liveDataRepo = gs?.data_repo || null;
    const pdsEnabled = Boolean(w.process_data_store?.enabled || ds?.enabled || liveDataRepo?.enabled);
    dataGitBar.classList.toggle('hidden', !isDataScope || !pdsEnabled);
    if (isDataScope && pdsEnabled) {
      const fallbackDataRepo = liveDataRepo || {
        scope: 'DATA',
        enabled: true,
        is_git_repo: Boolean(ds || w.data_repo_head_sha),
        source: canLive ? 'AGENT_LIVE' : 'CONTROL_CACHE',
        branch: ds?.branch || w.data_repo_branch || w.process_data_store?.work_branch || w.process_data_store?.base_ref || 'main',
        detached_head: false,
        head_sha: ds?.head_sha || w.data_repo_head_sha || null,
        dirty_count: ds?.dirty_count ?? w.data_repo_dirty_count ?? 0,
        has_uncommitted_changes: (ds?.dirty_count ?? w.data_repo_dirty_count ?? 0) > 0,
        has_remote: ds?.has_remote ?? Boolean(w.process_data_store?.git_repo_url),
        remote_ref: ds?.remote_ref || null,
        remote_sha: ds?.remote_sha || null,
        sync_state: ds?.sync_state || 'UNKNOWN',
        ahead_count: ds?.ahead_count ?? null,
        behind_count: ds?.behind_count ?? null,
        remote_checked_live: false,
        dirty_sample: [],
      };
      const repoUrl = liveDataRepo?.remote_url || ds?.git_repo_url || w.process_data_store?.git_repo_url || '--';
      const branch = fallbackDataRepo.detached_head ? '游离 HEAD' : fallbackDataRepo.branch || 'main';
      const shaShort = (fallbackDataRepo.head_sha || '--').slice(0, 8);
      const diskMb =
        ds?.disk_used_mb != null && ds.disk_used_mb > 0
          ? ds.disk_used_mb
          : (w.data_disk_used_mb ?? ds?.disk_used_mb ?? 0);
      const polLabel = DATA_POLICY_LABELS[ds?.sync_policy || w.process_data_store?.sync_policy] || '自动提交并推送';
      const expKey = `${w.workspace_id}:data`;
      const expanded = Boolean(state.wsGitDirtyExpanded[expKey]);
      const showDirtyBtn = Boolean(fallbackDataRepo.dirty_count > 0);
      dataGitBar.innerHTML =
        `<div class="flex flex-wrap items-center gap-2 min-w-0">` +
        `<span class="px-2 py-0.5 rounded-full bg-cyan-100 border border-cyan-300 text-cyan-900 font-bold">过程数据 Git 仓库</span>` +
        `<span class="badge-mono truncate max-w-xs" title="${esc(repoUrl)}">${esc(repoUrl)}</span>` +
        `<span class="badge-mono">分支 <b>${esc(branch)}</b> @ <b>${esc(shaShort)}</b></span>` +
        renderGitLocalBadge(fallbackDataRepo) +
        renderGitRemoteBadge(fallbackDataRepo) +
        `<span class="badge-mono">占用 ${esc(formatDiskMb(diskMb))}</span>` +
        `<span class="text-slate-600">${esc(polLabel)}</span>` +
        (fallbackDataRepo.error && fallbackDataRepo.sync_state === 'REMOTE_UNREACHABLE'
          ? `<span class="text-rose-700 truncate max-w-xs" title="${esc(fallbackDataRepo.error)}">${esc(fallbackDataRepo.error)}</span>`
          : '') +
        `</div>` +
        `<div class="flex items-center gap-1.5 shrink-0">` +
        (showDirtyBtn
          ? `<button type="button" data-git-toggle-dirty="${esc(expKey)}" class="px-2.5 py-1 rounded-lg border border-amber-300 bg-white hover:bg-amber-50 text-amber-900 font-semibold">${expanded ? '收起未提交' : `未提交清单 (${fallbackDataRepo.dirty_count})`}</button>`
          : '') +
        `<button type="button" data-git-refresh-ws="${esc(w.workspace_id)}" data-git-scope="data" ${!canRefreshRemote || gsLoading ? 'disabled' : ''} class="px-2.5 py-1 rounded-lg border border-cyan-300 bg-white hover:bg-cyan-100 text-cyan-900 font-semibold disabled:opacity-40">${gsLoading ? '核对中...' : '检查远端'}</button>` +
        `<button type="button" id="fe-data-refresh-btn" ${canLive ? '' : 'disabled'} title="拉取远端最新提交（仅工作树干净且可 fast-forward 时自动更新）" class="px-2.5 py-1 rounded-lg border border-emerald-300 bg-white hover:bg-emerald-50 text-emerald-800 font-semibold disabled:opacity-40 shrink-0">↓ 拉取刷新</button>` +
        `<button type="button" id="fe-data-push-btn" ${canLive ? '' : 'disabled'} class="px-3 py-1 rounded-lg bg-cyan-700 text-white font-semibold hover:bg-cyan-800 disabled:opacity-40 shrink-0">立即推送远端</button>` +
        `</div>` +
        (expanded ? renderGitDirtySamplePanel(fallbackDataRepo) : '') +
        renderDataSyncGuidanceBanner(w, fallbackDataRepo, ds);
    }
  }
}

async function openWorkspaceFilesView(wsId, opts = {}) {
  if (
    feState.open &&
    feState.editing &&
    feState.editDraft !== feState.editOriginal &&
    !opts._confirmedDiscard &&
    typeof feConfirmDiscardIfDirty === 'function'
  ) {
    feConfirmDiscardIfDirty(() => openWorkspaceFilesView(wsId, { ...opts, _confirmedDiscard: true }));
    return;
  }
  closeWsDetail();
  closeContextDrawer();
  closeModal('md-preview-modal');
  closeModal('fe-file-op-modal');
  closeModal('fe-conflict-modal');
  const qfpModal = document.getElementById('ws-file-preview-modal');
  if (qfpState?.open || (qfpModal && !qfpModal.classList.contains('hidden'))) {
    closeModal('ws-file-preview-modal');
  }
  if (state.liveConsole?.open) {
    clearConsolePendingAttachments();
    clearConsoleDetailDelayTimer();
    if (_consoleRenderTimerId) {
      clearTimeout(_consoleRenderTimerId);
      _consoleRenderTimerId = 0;
    }
    if (_consoleRenderRafId) {
      cancelAnimationFrame(_consoleRenderRafId);
      _consoleRenderRafId = 0;
    }
    if (state.liveConsole._jumpBottomFallbackTimer) {
      clearTimeout(state.liveConsole._jumpBottomFallbackTimer);
      state.liveConsole._jumpBottomFallbackTimer = null;
    }
    state.liveConsole._jumpingBottomUntil = 0;
    state.liveConsole.open = false;
    state.liveConsole.fullscreen = false;
    disconnectConsoleSse();
    document.getElementById('wc-main-card')?.classList.remove('wc-fullscreen');
    document.getElementById('wc-exit-fullscreen-btn')?.classList.add('hidden');
    document.getElementById('wc-fs-title')?.classList.add('hidden');
  }
  feState.open = true;
  feState.wsId = wsId;
  feResetScopeBrowseState(opts.scope);
  if (opts.path) {
    const cleanP = String(opts.path).replace(/^\/+|\/+$/g, '');
    if (cleanP) {
      feState.selectedPath = cleanP;
      const parts = cleanP.split('/');
      let acc = '';
      for (let i = 0; i < parts.length - 1; i++) {
        acc = acc ? `${acc}/${parts[i]}` : parts[i];
        feState.expanded.add(acc);
      }
      if (feState.scope === 'workspace' && (cleanP === '.taskflow' || cleanP.startsWith('.taskflow/'))) {
        feState.showHidden = true;
      }
    }
  }
  const autoChk = document.getElementById('fe-autorefresh-chk');
  if (autoChk) autoChk.checked = Boolean(feState.autoRefresh);
  feSyncAutoRefreshTimer();

  state.activeTab = 'workspace-files';
  syncConsoleImmersiveChrome('workspace-files');
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    b.classList.toggle('active', b.dataset.tab === 'workspaces');
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== 'tab-workspace-files');
  });
  closeMobileSidebar();
  if (opts.updateHash !== false && !state._applyingRoute) {
    syncHash();
  }

  syncWorkspaceFilesHeaderMeta();
  loadWorkspaceGitStatus(wsId, { refreshRemote: false, scope: 'all', silent: true });
  await loadWorkspaceFilesTree({ preservePath: Boolean(feState.selectedPath) });
  window.scrollTo({ top: 0, behavior: 'smooth' });
}

async function feLoadDirLevel(dirPath, { append = false, renderAfter = true } = {}) {
  if (!feState.open || !feState.wsId) return null;
  const ctx = {
    wsId: feState.wsId,
    scope: feState.scope,
    treeSeq: feState.treeSeq,
    showHidden: feState.showHidden,
    hideIgnored: feState.hideIgnored,
    requestedSource: feState.requestedSource,
  };
  const key = dirPath || '';
  const prev = feState.dirCache[key] || { entries: [], total: 0, hasMore: false, nextOffset: 0 };
  const offset = append ? (prev.nextOffset || prev.entries.length || 0) : 0;
  feState.dirCache[key] = { ...prev, loading: true, error: null };
  if (renderAfter) renderWorkspaceFilesView();

  const sameCtx = () =>
    feState.open &&
    feState.wsId === ctx.wsId &&
    feState.scope === ctx.scope &&
    feState.treeSeq === ctx.treeSeq &&
    feState.showHidden === ctx.showHidden &&
    feState.hideIgnored === ctx.hideIgnored &&
    feState.requestedSource === ctx.requestedSource;

  try {
    const resp = await api.getWorkspaceFileTree(ctx.wsId, {
      scope: ctx.scope,
      dir: key,
      recursive: false,
      includeHidden: ctx.showHidden,
      hideIgnored: ctx.hideIgnored,
      limit: 200,
      offset,
      source: ctx.requestedSource,
    });
    if (!sameCtx()) return null;

    const merged = append ? [...(prev.entries || [])] : [];
    const seen = new Set(merged.map(e => e.path));
    (resp.entries || []).forEach(entry => {
      feState.entryMeta[entry.path] = entry;
      if (!seen.has(entry.path)) {
        seen.add(entry.path);
        merged.push(entry);
      }
    });
    feState.dirCache[key] = {
      entries: merged,
      total: resp.total_in_dir ?? merged.length,
      hasMore: Boolean(resp.has_more),
      nextOffset: resp.next_offset ?? merged.length,
      loading: false,
      error: null,
    };
    if (key === '') {
      feState.treeData = resp;
    }
    return resp;
  } catch (err) {
    if (sameCtx()) {
      feState.dirCache[key] = {
        ...prev,
        loading: false,
        error: err.message,
      };
      if (renderAfter) toast(`加载目录失败：${err.message}`, true);
    }
    throw err;
  } finally {
    if (renderAfter && sameCtx()) {
      renderWorkspaceFilesView();
    }
  }
}

async function loadWorkspaceFilesTree({ preservePath = true, isAutoRefresh = false } = {}) {
  if (!feState.open || !feState.wsId) return;
  const seq = ++feState.treeSeq;
  const ctxWsId = feState.wsId;
  const ctxScope = feState.scope;
  const ctxSource = feState.requestedSource;
  const isStale = () =>
    seq !== feState.treeSeq ||
    !feState.open ||
    feState.wsId !== ctxWsId ||
    feState.scope !== ctxScope ||
    feState.requestedSource !== ctxSource;

  if (!isAutoRefresh) {
    feState.treeLoading = true;
    feState.treeError = null;
    renderWorkspaceFilesView();
  }

  try {
    if (!preservePath) {
      feState.dirCache = {};
      feState.entryMeta = {};
    } else {
      Object.keys(feState.dirCache).forEach(k => {
        if (k !== '' && (!feState.expanded.has(k) || feState.entryMeta[k]?.is_dir === false)) {
          delete feState.dirCache[k];
        }
      });
    }
    const resp = await feLoadDirLevel('', { append: false, renderAfter: false });
    if (isStale()) return;

    Array.from(feState.expanded).forEach(k => {
      if (k && feState.entryMeta[k]?.is_dir === false) {
        feState.expanded.delete(k);
        delete feState.dirCache[k];
      }
    });

    const selIsVirtualDir = feIsVirtualQuickJumpDir(feState.selectedPath, feState.scope);
    const selMetaPre = feState.selectedPath ? feState.entryMeta[feState.selectedPath] : null;
    const shouldLoadSelectedDir = Boolean(
      preservePath &&
        feState.selectedPath &&
        (!selMetaPre || selMetaPre.is_dir) &&
        (selMetaPre?.is_dir || feState.expanded.has(feState.selectedPath) || selIsVirtualDir) &&
        (feState.selectedPath !== 'tmp' || resp?.source === 'AGENT_LIVE')
    );

    const allExpanded = Array.from(feState.expanded).filter(
      d => d && d !== '' && !(shouldLoadSelectedDir && d === feState.selectedPath)
    );
    const expandedToReload = isAutoRefresh ? allExpanded.slice(-10) : allExpanded;
    if (expandedToReload.length) {
      await Promise.all(
        expandedToReload.map(d =>
          feLoadDirLevel(d, { append: false, renderAfter: false }).catch(() => null)
        )
      );
      if (isStale()) return;
      Array.from(feState.expanded).forEach(k => {
        if (k && feState.entryMeta[k]?.is_dir === false) {
          feState.expanded.delete(k);
          delete feState.dirCache[k];
        }
      });
    }

    if (shouldLoadSelectedDir) {
      try {
        await feLoadDirLevel(feState.selectedPath, { append: false, renderAfter: false });
      } catch (dirErr) {
        if (isStale()) return;
        if (selIsVirtualDir && feIsNotFoundError(dirErr)) {
          feState.dirCache[feState.selectedPath] = {
            entries: [],
            total: 0,
            hasMore: false,
            nextOffset: 0,
            loading: false,
            error: null,
          };
        }
      }
      if (isStale()) return;
    }

    feState.treeLoading = false;
    feState.treeData = resp;

    if (!preservePath || !feState.selectedPath) {
      const prevSelected = feState.selectedPath;
      const rootEntries = feState.dirCache['']?.entries || [];
      const filesOnly = rootEntries.filter(e => !e.is_dir);
      const preferred = filesOnly.find(e => e.path === 'README.md') || filesOnly[0];
      const nextSelected = preferred ? preferred.path : '';
      if (nextSelected !== prevSelected) {
        feState.contentSeq = (feState.contentSeq || 0) + 1;
        feRevokeSvgUrl();
        feState.htmlAllowScripts = false;
      }
      feState.selectedPath = nextSelected;
    }

    if (feState.search.trim()) {
      await feRunSearch({ renderAfter: false });
      if (isStale()) return;
    }

    if (resp?.source === 'UNAVAILABLE') {
      if (!feState.editing) {
        feState.contentSeq = (feState.contentSeq || 0) + 1;
        feRevokeSvgUrl();
        feState.contentData = null;
        feState.contentError = null;
      }
      renderWorkspaceFilesView();
      return;
    }

    const selMeta = feState.entryMeta[feState.selectedPath];
    const isVirtualDir = feIsVirtualQuickJumpDir(feState.selectedPath, feState.scope);
    if (selMeta && !selMeta.is_dir && !feState.editing) {
      await loadWorkspaceFilePreview(selMeta.path, { resetLargeMode: !preservePath, silent: isAutoRefresh });
    } else if (feState.selectedPath && !selMeta && feState.selectedPath !== 'tmp') {
      if (feState.dirCache[feState.selectedPath] || isVirtualDir) {
        if (!feState.editing) {
          feState.contentSeq = (feState.contentSeq || 0) + 1;
          feRevokeSvgUrl();
          feState.contentData = null;
          feState.contentError = null;
        }
        renderWorkspaceFilesView();
      } else {
        await loadWorkspaceFilePreview(feState.selectedPath, { resetLargeMode: !preservePath, silent: isAutoRefresh });
      }
    } else {
      if (!feState.editing) {
        feState.contentSeq = (feState.contentSeq || 0) + 1;
        feRevokeSvgUrl();
        feState.contentData = null;
        feState.contentError = null;
      }
      renderWorkspaceFilesView();
    }
  } catch (err) {
    if (isStale()) return;
    feState.treeLoading = false;
    feState.treeError = err.message;
    renderWorkspaceFilesView();
    toast(err.message, true);
  }
}

async function feRunSearch({ renderAfter = true } = {}) {
  const q = feState.search.trim();
  const sSeq = ++feState.searchSeq;
  const ctxWsId = feState.wsId;
  const ctxScope = feState.scope;
  if (!q) {
    feState.searchResults = null;
    feState.searchTruncated = false;
    feState.searchLoading = false;
    if (renderAfter) renderWorkspaceFilesView();
    return;
  }
  if (feState.treeData?.source === 'UNAVAILABLE') {
    feState.searchResults = [];
    feState.searchTruncated = false;
    feState.searchLoading = false;
    if (renderAfter) renderWorkspaceFilesView();
    return;
  }
  feState.searchLoading = true;
  if (renderAfter) renderWorkspaceFilesView();
  try {
    const res = await api.searchWorkspaceFiles(ctxWsId, {
      scope: ctxScope,
      q,
      includeHidden: feState.showHidden,
      hideIgnored: feState.hideIgnored,
      limit: 100,
      source: feState.requestedSource,
    });
    if (sSeq !== feState.searchSeq || feState.wsId !== ctxWsId || feState.scope !== ctxScope || !feState.open) return;
    feState.searchResults = res.entries || [];
    feState.searchTruncated = Boolean(res.truncated);
    (feState.searchResults || []).forEach(e => {
      feState.entryMeta[e.path] = e;
    });
  } catch (err) {
    if (sSeq !== feState.searchSeq || feState.wsId !== ctxWsId || feState.scope !== ctxScope || !feState.open) return;
    feState.searchResults = [];
    toast(`搜索失败：${err.message}`, true);
  } finally {
    if (sSeq === feState.searchSeq && feState.wsId === ctxWsId && feState.scope === ctxScope) {
      feState.searchLoading = false;
      if (renderAfter && feState.open) renderWorkspaceFilesView();
    }
  }
}

async function loadWorkspaceFilePreview(filePath, { resetLargeMode = false, silent = false } = {}) {
  if (!feState.open || !feState.wsId || !filePath) return;
  if (resetLargeMode) feState.largeMode = 'head';
  const seq = ++feState.contentSeq;
  const ctxWsId = feState.wsId;
  const ctxScope = feState.scope;
  const ctxSource = feEffectiveRequestSource();
  const isStale = () =>
    seq !== feState.contentSeq ||
    feState.selectedPath !== filePath ||
    !feState.open ||
    feState.wsId !== ctxWsId ||
    feState.scope !== ctxScope ||
    feEffectiveRequestSource() !== ctxSource;

  const keepExistingPreview = Boolean(silent && feState.contentData && !feState.contentError);
  if (!keepExistingPreview) {
    feState.contentLoading = true;
    feState.contentError = null;
    feState.contentData = null;
    feState.editing = false;
    feRevokeSvgUrl();
    renderWorkspaceFilesView();
  }

  try {
    if (!keepExistingPreview && feDetectKind(filePath) === 'html') {
      invalidateWsHtmlAssetCache(ctxWsId, ctxScope);
    }
    const fetched = await fetchRichPreviewData(ctxWsId, filePath, {
      scope: ctxScope,
      source: ctxSource,
      largeMode: feState.largeMode,
      prevData: feState.contentData,
      prevMediaSig: feState._lastMediaSig,
      prevObjectUrl: feState.imgObjectUrl,
      entryMeta: feState.entryMeta[filePath] || null,
      silent: keepExistingPreview,
      allowScripts: feState.htmlAllowScripts,
    });
    if (isStale()) {
      revokeObjectUrlSafely(fetched?.imgObjectUrl);
      revokeObjectUrlSafely(fetched?.svgObjectUrl);
      return;
    }
    if (fetched.unchanged) {
      if (keepExistingPreview) renderWorkspaceFilesView();
      return;
    }
    const oldSvg = feState.svgObjectUrl;
    const oldImg = feState.imgObjectUrl;
    feState.contentLoading = false;
    feState.contentError = null;
    feState.contentData = fetched.contentData;
    feState.svgObjectUrl = fetched.svgObjectUrl;
    feState.imgObjectUrl = fetched.imgObjectUrl;
    feState.htmlFullText = fetched.htmlFullText;
    feState.htmlFullTooLarge = Boolean(fetched.htmlFullTooLarge);
    feState._lastMediaSig = fetched.mediaSig || '';
    feState.mediaNaturalSize = null;
    invalidateWsInlineImgCache(ctxWsId, ctxScope, filePath);
    renderWorkspaceFilesView();
    if (oldSvg && oldSvg !== feState.svgObjectUrl) revokeObjectUrlSafely(oldSvg);
    if (oldImg && oldImg !== feState.imgObjectUrl) revokeObjectUrlSafely(oldImg);
  } catch (err) {
    if (isStale()) return;
    feRevokeSvgUrl();
    feState.contentLoading = false;
    feState.contentError = err.message;
    feState.contentData = null;
    renderWorkspaceFilesView();
  }
}

function feStartInlineEditor() {
  const w = feCurrentWorkspace();
  if (!feCanEditWorkspaceFiles(w) || feIsProtectedPath(feState.selectedPath)) return;
  if (!feState.contentData || feState.contentData.is_binary || feState.contentData.truncated) return;
  feState.editing = true;
  feState.editPath = feState.selectedPath;
  feState.editOriginal = feState.contentData.content || '';
  feState.editDraft = feState.editOriginal;
  feState.editBaseSha256 = feState.contentData.sha256 || null;
  renderWorkspaceFilesView();
  setTimeout(() => {
    document.getElementById('fe-editor-textarea')?.focus();
  }, 20);
}

async function feSaveEditedFile({ autoDispatch = true } = {}) {
  if (!feState.editing || !feState.wsId || !feState.editPath || feState.editSaving) return;
  const opWsId = feState.wsId;
  const opScope = feState.scope;
  const opPath = feState.editPath;
  const w = feCurrentWorkspace();
  feState.editSaving = true;
  renderWorkspaceFilesView();
  try {
    const resp = await api.putWorkspaceFileContent(opWsId, {
      path: opPath,
      content: feState.editDraft,
      base_sha256: feState.editBaseSha256,
      base_commit_sha: w?.head_commit_sha || null,
      auto_dispatch: autoDispatch,
    });
    invalidateWsInlineImgCache(opWsId, opScope, opPath);
    invalidateWsHtmlAssetCache(opWsId, opScope);
    if (feState.wsId !== opWsId || feState.scope !== opScope) {
      feState.editSaving = false;
      return;
    }
    feState.editing = false;
    feState.editSaving = false;
    feState.editOriginal = feState.editDraft;
    if (resp.pending_sync && !resp.dispatched) {
      feState.requestedSource = 'git';
    }
    toast(resp.message || '文件已保存并提交至控制面 Git', false);
    if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
      feOpenConflictModal(resp);
    }
    await refreshData();
    if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
      await loadWorkspaceFilesTree({ preservePath: true });
      await loadWorkspaceGitStatus(opWsId, { refreshRemote: false, scope: 'all', silent: true });
    }
  } catch (err) {
    feState.editSaving = false;
    if (feState.open && feState.wsId === opWsId) {
      renderWorkspaceFilesView();
    }
    if (err.status === 409 && Array.isArray(err.body?.conflicts) && err.body.conflicts.length > 0) {
      feOpenConflictModal(err.body);
    } else if (err.status === 409) {
      openConfirm({
        title: '控制面文件版本已变化',
        sub: '保存冲突 (409)',
        message: err.message || '控制面已有新提交，是否重新加载最新内容（当前未保存草稿将丢失）？',
        target: opPath,
        confirmText: '重新加载最新内容',
        danger: true,
        onConfirm: async () => {
          feState.editing = false;
          await refreshData();
          if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
            await loadWorkspaceFilesTree({ preservePath: true });
          }
        },
      });
    } else {
      toast(err.message, true);
    }
  }
}

function feOpenConflictModal(conflictResp) {
  feState.conflictData = conflictResp;
  const sub = document.getElementById('fe-conflict-sub');
  const body = document.getElementById('fe-conflict-body');
  if (sub) {
    sub.textContent = conflictResp?.message || '检测到节点存在未提交修改冲突';
  }
  if (body) {
    const list = conflictResp?.conflicts || [];
    body.innerHTML =
      list
        .map(
          c => `
        <div class="rounded-xl border border-slate-200 overflow-hidden bg-white">
          <div class="px-3.5 py-2 bg-slate-100 border-b border-slate-200 flex items-center justify-between gap-2">
            <span class="badge-mono font-bold text-slate-900">${esc(c.path)}</span>
            ${c.node_sha256 ? `<span class="badge-mono text-[10px] text-slate-500">节点 SHA: ${esc(c.node_sha256.slice(0, 12))}</span>` : ''}
          </div>
          <div class="p-3 fe-diff-grid">
            <div>
              <div class="text-[11px] font-semibold text-indigo-700 mb-1">控制面目标版本 (Git HEAD)</div>
              <pre class="p-2.5 rounded-lg bg-slate-900 text-slate-100 font-mono text-[11px] overflow-auto max-h-60">${esc(c.control_content ?? '(控制面无该文件或已删除)')}</pre>
            </div>
            <div>
              <div class="text-[11px] font-semibold text-amber-800 mb-1">节点本地当前版本 (未提交)</div>
              <pre class="p-2.5 rounded-lg bg-amber-950/90 text-amber-50 font-mono text-[11px] overflow-auto max-h-60">${esc(c.node_content ?? '(节点本地不可读或二进制文件)')}</pre>
            </div>
          </div>
        </div>
      `
        )
        .join('') || '<div class="text-slate-500">无具体文本差异详情</div>';
  }
  openModal('fe-conflict-modal');
}

async function feDispatchToNode({ forceOverwrite = false } = {}) {
  if (!feState.wsId) return;
  const syncBtn = document.getElementById('fe-dispatch-sync-btn');
  const forceBtn = document.getElementById('fe-conflict-force-btn');
  if (syncBtn) syncBtn.disabled = true;
  if (forceBtn) forceBtn.disabled = true;
  try {
    const resp = await api.dispatchWorkspaceFiles(feState.wsId, {
      force_overwrite: forceOverwrite,
      changed_paths: [],
    });
    if (forceOverwrite) closeModal('fe-conflict-modal');
    invalidateWsInlineImgCache(feState.wsId, feState.scope);
    invalidateWsHtmlAssetCache(feState.wsId, feState.scope);
    toast(resp.message || '已同步至工作节点');
    await refreshData();
    await loadWorkspaceFilesTree({ preservePath: true });
    loadWorkspaceGitStatus(feState.wsId, { refreshRemote: false, scope: 'all', silent: true });
  } catch (err) {
    if (err.status === 409 && err.body?.conflicts) {
      feOpenConflictModal(err.body);
    } else {
      toast(err.message, true);
    }
  } finally {
    if (syncBtn) syncBtn.disabled = false;
    if (forceBtn) forceBtn.disabled = false;
  }
}

function feOpenFileOpModal(mode, targetPath = '') {
  feState.fileOpMode = mode;
  feState.fileOpTargetPath = targetPath;
  const titleEl = document.getElementById('fe-file-op-title');
  const fromWrap = document.getElementById('fe-file-op-from-wrap');
  const fromEl = document.getElementById('fe-file-op-from');
  const labelEl = document.getElementById('fe-file-op-label');
  const inputEl = document.getElementById('fe-file-op-input');
  const curDirPrefix =
    feState.selectedPath && feState.entryMeta[feState.selectedPath]?.is_dir && !feIsProtectedPath(feState.selectedPath)
      ? `${feState.selectedPath}/`
      : '';
  if (mode === 'new-file') {
    if (titleEl) titleEl.textContent = '新建工作区文件';
    if (fromWrap) fromWrap.classList.add('hidden');
    if (labelEl) labelEl.textContent = '新文件相对路径';
    if (inputEl) inputEl.value = `${curDirPrefix}notes.md`;
  } else if (mode === 'new-dir') {
    if (titleEl) titleEl.textContent = '新建工作区目录';
    if (fromWrap) fromWrap.classList.add('hidden');
    if (labelEl) labelEl.textContent = '新目录相对路径';
    if (inputEl) inputEl.value = `${curDirPrefix || 'docs/'}new-folder`;
  } else if (mode === 'rename') {
    if (titleEl) titleEl.textContent = '重命名 / 移动工作区路径';
    if (fromWrap) fromWrap.classList.remove('hidden');
    if (fromEl) fromEl.textContent = targetPath;
    if (labelEl) labelEl.textContent = '目标相对路径';
    if (inputEl) inputEl.value = targetPath;
  }
  openModal('fe-file-op-modal');
  setTimeout(() => inputEl?.focus(), 30);
}

function renderWorkspaceFilesView() {
  if (!feState.open || !feState.wsId) return;
  syncWorkspaceFilesHeaderMeta();

  const w = feCurrentWorkspace() || {
    workspace_id: feState.wsId,
    work_dir: feState.wsId,
  };
  const isDataScope = feState.scope === 'data';
  const isTmpScope = feState.scope === 'tmp';
  const canEditWs = feCanEditWorkspaceFiles(w);

  const card = document.getElementById('fe-main-card');
  if (card) {
    card.className = feState.fullscreen
      ? 'fixed inset-0 z-[45] bg-white flex flex-col overflow-hidden rounded-none border-none'
      : 'bg-white rounded-2xl border border-slate-200 shadow-sm flex flex-col overflow-hidden h-[calc(100vh-275px)] min-h-[540px]';
  }
  syncFullscreenBodyLock();
  const treePane = document.getElementById('fe-tree-pane');
  if (treePane) treePane.style.width = `${feState.treeWidth}px`;
  const fsBtn = document.getElementById('fe-fullscreen-btn');
  if (fsBtn) fsBtn.textContent = feState.fullscreen ? '退出全屏' : '全屏';

  const treeResp = feState.treeData;
  const isLive = treeResp?.source === 'AGENT_LIVE';
  const isUnavailable = treeResp?.source === 'UNAVAILABLE';
  const canLive = Boolean(treeResp?.can_live);

  const sbEl = document.getElementById('fe-source-badge');
  if (sbEl) {
    if (!treeResp) {
      sbEl.className = 'px-2 py-0.5 rounded-full border border-slate-200 bg-slate-50 text-slate-600 text-[11px] font-semibold';
      sbEl.textContent = '加载数据源...';
    } else if (isUnavailable) {
      sbEl.className = 'px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[11px] font-semibold';
      sbEl.textContent = isTmpScope ? '节点离线 (仅本机在线可用)' : '节点离线 (仅远端 Git)';
    } else if (isLive) {
      sbEl.className = 'px-2 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-semibold';
      sbEl.textContent = '节点实时磁盘';
    } else {
      const shaShort = (treeResp.commit_sha || '--').slice(0, 8);
      sbEl.className = 'px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[11px] font-semibold';
      sbEl.textContent = `检查点快照 (${shaShort})`;
    }
  }

  document.getElementById('fe-abs-root').textContent =
    treeResp?.root_display_path || (isDataScope ? (w.active_data_dir || '--') : '--');

  const swWrap = document.getElementById('fe-source-switch-wrap');
  if (swWrap) {
    swWrap.classList.toggle('hidden', isDataScope || isTmpScope || !canLive);
    swWrap.querySelectorAll('[data-fe-source]').forEach(btn => {
      const m = btn.getAttribute('data-fe-source');
      const active = (m === 'live' && isLive) || (m === 'git' && !isLive);
      btn.classList.toggle('active', active);
      btn.classList.toggle('text-slate-600', !active);
    });
  }
  const hiddenChk = document.getElementById('fe-hidden-chk');
  if (hiddenChk) hiddenChk.checked = feState.showHidden;
  const ignoreWrap = document.getElementById('fe-hide-ignored-wrap');
  if (ignoreWrap) ignoreWrap.classList.toggle('hidden', !isDataScope);
  const ignoreChk = document.getElementById('fe-hide-ignored-chk');
  if (ignoreChk) ignoreChk.checked = feState.hideIgnored;
  const clearSearchBtn = document.getElementById('fe-search-clear-btn');
  if (clearSearchBtn) clearSearchBtn.classList.toggle('hidden', !feState.search);

  const banner = document.getElementById('fe-source-banner');
  if (banner) {
    if (feState.treeLoading && !treeResp) {
      banner.className = 'px-4 py-2 border-b border-slate-200 bg-slate-50 text-slate-600 text-[11px] flex items-center justify-between gap-2 shrink-0';
      banner.innerHTML = `<span>正在加载${isDataScope ? '中间数据' : isTmpScope ? '临时' : '工作区'}目录...</span>`;
    } else if (isUnavailable) {
      banner.className = 'px-4 py-2 border-b border-amber-200 bg-amber-50 text-amber-900 text-[11px] flex flex-wrap items-center justify-between gap-2 shrink-0';
      banner.innerHTML = `<span>${esc(treeResp.notice || (isTmpScope ? '承载节点不在线，临时目录暂不可实时浏览' : '承载节点不在线，中间数据目录暂不可实时浏览'))}</span><span class="badge-mono">${isTmpScope ? '仅节点在线可用' : '只读 · 远端恢复可用'}</span>`;
    } else if (isLive) {
      banner.className = `px-4 py-2 border-b ${isDataScope ? 'border-cyan-200 bg-cyan-50/70 text-cyan-950' : isTmpScope ? 'border-amber-200 bg-amber-50/70 text-amber-950' : 'border-emerald-200 bg-emerald-50/70 text-emerald-900'} text-[11px] flex flex-wrap items-center justify-between gap-2 shrink-0`;
      banner.innerHTML = `<span>${esc(treeResp.notice || '实时读取节点目录')}</span><span class="badge-mono">${isDataScope ? '过程数据只读' : isTmpScope ? '临时目录只读' : '在线可编辑 · 控制面分派'}</span>`;
    } else if (treeResp) {
      const shaShort = (treeResp.commit_sha || '--').slice(0, 8);
      banner.className = 'px-4 py-2 border-b border-amber-200 bg-amber-50 text-amber-900 text-[11px] flex flex-wrap items-center justify-between gap-2 shrink-0';
      banner.innerHTML = `<span>${esc(treeResp.notice || '检查点快照')}</span><span class="badge-mono">提交：${esc(shaShort)}</span>`;
    }
  }

  const rootCache = feState.dirCache[''] || { entries: [] };
  const jumpEl = document.getElementById('fe-jump-bar');
  if (jumpEl) {
    if (isDataScope) {
      jumpEl.innerHTML =
        `<button type="button" data-fe-jump="" class="px-2.5 py-1 rounded-full border font-semibold ${!feState.selectedPath ? 'border-cyan-400 bg-cyan-50 text-cyan-900' : 'border-slate-200 bg-white text-slate-700'}">过程数据根目录</button>` +
        `<span class="text-[11px] text-slate-500">已默认过滤 .git / 忽略构建目录（只读查看）</span>`;
    } else if (isTmpScope) {
      jumpEl.innerHTML =
        `<button type="button" data-fe-jump="" class="px-2.5 py-1 rounded-full border font-semibold ${!feState.selectedPath ? 'border-amber-400 bg-amber-50 text-amber-900' : 'border-slate-200 bg-white text-slate-700'}">临时目录根目录</button>` +
        `<button type="button" data-fe-jump="chat-attachments" class="px-2.5 py-1 rounded-full border font-semibold ${feState.selectedPath === 'chat-attachments' ? 'border-amber-400 bg-amber-50 text-amber-900' : 'border-slate-200 bg-white text-slate-700'}">chat-attachments/</button>` +
        `<span class="text-[11px] text-slate-500">节点本地临时文件实时只读浏览（运行期私钥已隔离屏蔽）</span>`;
    } else {
      const jumpItems = [
        { path: '', label: '根目录' },
        { path: 'artifacts', label: 'artifacts/ 成果目录' },
        { path: 'drafts', label: 'drafts/ 草案目录' },
        { path: '.taskflow', label: '.taskflow/ 上下文' },
      ];
      jumpEl.innerHTML = jumpItems
        .map(j => {
          const active =
            feState.selectedPath === j.path ||
            (j.path && feState.selectedPath.startsWith(`${j.path}/`));
          const cls = active
            ? 'border-indigo-300 bg-indigo-50 text-indigo-700'
            : j.dashed
              ? 'border-dashed border-slate-300 bg-slate-100 text-slate-500'
              : 'border-slate-200 bg-white text-slate-700 hover:border-indigo-300';
          return `<button type="button" data-fe-jump="${esc(j.path)}" class="px-2.5 py-1 rounded-full border font-semibold ${cls}">${esc(j.label)}</button>`;
        })
        .join('');
    }
  }

  const treeScroll = document.getElementById('fe-tree-scroll');
  const treeFooter = document.getElementById('fe-tree-footer');
  const contentEl = document.getElementById('fe-content-scroll');

  if (feState.treeError) {
    treeScroll.innerHTML = `<div class="p-4 text-rose-700 bg-rose-50 border border-rose-200 rounded-xl m-1">${esc(feState.treeError)}</div>`;
    treeFooter.innerHTML = '<span>加载失败</span>';
    contentEl.innerHTML = `<div class="p-6 rounded-2xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2"><div class="font-bold">无法加载目录列表</div><div>${esc(feState.treeError)}</div><button type="button" id="fe-retry-tree-btn" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold">重试</button></div>`;
    return;
  }

  if (isUnavailable) {
    treeScroll.innerHTML = '<div class="py-8 px-3 text-center text-slate-400">节点不在线，目录树暂不可用</div>';
    treeFooter.innerHTML = `<span>${isTmpScope ? '临时目录离线视图' : '只读离线视图'}</span><span>--</span>`;
    if (isTmpScope) {
      contentEl.innerHTML =
        '<div class="p-8 rounded-2xl border border-amber-200 bg-amber-50/70 space-y-3">' +
        '<div class="font-bold text-sm text-amber-950">临时目录暂不可实时浏览</div>' +
        `<div class="text-slate-700">${esc(treeResp?.notice || '承载节点不在线，临时目录仅保存在运行节点本地，不随 Git 同步或跨节点迁移。')}</div>` +
        `<div class="text-[11px] text-slate-600">临时目录用于存放对话附件（<code class="badge-mono">chat-attachments/</code>）及一次性运行中间产物；当承载节点恢复在线或将工作区调度至在线节点后可实时浏览。</div>` +
        (!w.assigned_node_id
          ? '<div><button type="button" id="fe-unavailable-dispatch-btn" class="px-3.5 py-1.5 rounded-lg bg-amber-600 text-white font-semibold hover:bg-amber-700">派发至在线节点</button></div>'
          : '') +
        '</div>';
      return;
    }
    const ds = treeResp?.data_repo_summary;
    const repoUrl = ds?.git_repo_url || w.process_data_store?.git_repo_url || '--';
    const branch = ds?.branch || w.data_repo_branch || w.process_data_store?.work_branch || w.process_data_store?.base_ref || '--';
    const sha = ds?.head_sha || w.data_repo_head_sha || '--';
    if (!w.process_data_store?.enabled) {
      contentEl.innerHTML =
        '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 space-y-3">' +
        '<div class="font-bold text-sm text-slate-900">当前工作区尚未启用中间数据目录</div>' +
        '<div class="text-slate-600">启用中间数据目录并配置独立远端 Git 仓库后，节点可按 <code class="font-mono">data_roots</code> 选盘存放源码与大体积构建/验证产物，并在迁移时自动通过 Git 恢复。</div>' +
        '<div><button type="button" id="fe-unavailable-settings-btn" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">前往工作区设置</button></div>' +
        '</div>';
      return;
    }
    contentEl.innerHTML =
      '<div class="p-8 rounded-2xl border border-amber-200 bg-amber-50/70 space-y-3">' +
      '<div class="font-bold text-sm text-amber-950">中间数据目录暂不可实时浏览</div>' +
      `<div class="text-slate-700">${esc(treeResp?.notice || '承载节点不在线，中间数据目录暂不可实时浏览。')}</div>` +
      `<div class="p-3.5 rounded-xl bg-white border border-amber-200 grid grid-cols-1 sm:grid-cols-2 gap-2.5 text-[11px]">` +
      `<div><div class="text-slate-500">远端 Git 仓库</div><div class="flex items-center gap-1.5"><span class="badge-mono font-semibold text-slate-900 break-all">${esc(repoUrl)}</span>${repoUrl !== '--' ? `<button type="button" data-action="copy-text" data-copy="${esc(repoUrl)}" class="shrink-0 px-1.5 py-0.5 rounded border border-slate-200 bg-slate-50 hover:bg-slate-100 text-[10px]">复制</button>` : ''}</div></div>` +
      `<div><div class="text-slate-500">最近记录分支 / 提交</div><div class="flex items-center gap-1.5"><span class="badge-mono font-semibold text-slate-900">${esc(branch)} @ ${esc(sha.slice(0, 12))}</span>${sha !== '--' ? `<button type="button" data-action="copy-text" data-copy="${esc(sha)}" class="shrink-0 px-1.5 py-0.5 rounded border border-slate-200 bg-slate-50 hover:bg-slate-100 text-[10px]">复制 SHA</button>` : ''}</div></div>` +
      `<div><div class="text-slate-500">上次记录节点路径</div><div class="badge-mono text-slate-700 break-all">${esc(w.active_data_dir || '尚未绑定')}</div></div>` +
      `<div><div class="text-slate-500">只读与恢复说明</div><div class="text-slate-600">过程数据体积较大且为严格只读，调度到在线节点后自动从远端 Git 克隆恢复。</div></div>` +
      '</div>' +
      (!w.assigned_node_id
        ? '<div><button type="button" id="fe-unavailable-dispatch-btn" class="px-3.5 py-1.5 rounded-lg bg-amber-600 text-white font-semibold hover:bg-amber-700">派发至在线节点</button></div>'
        : '') +
      '</div>';
    return;
  }

  if (!feState.dirCache[''] && feState.treeLoading) {
    treeScroll.innerHTML = '<div class="py-8 text-center text-slate-400">正在逐级加载目录...</div>';
    contentEl.innerHTML = '<div class="py-10 text-center text-slate-400">正在加载根目录...</div>';
    return;
  }

  const q = feState.search.trim().toLowerCase();
  feState.flatRows = [];
  const hl = text => {
    if (!q) return esc(text);
    const idx = text.toLowerCase().indexOf(q);
    if (idx < 0) return esc(text);
    return `${esc(text.slice(0, idx))}<mark class="fe-hl">${esc(text.slice(idx, idx + q.length))}</mark>${esc(text.slice(idx + q.length))}`;
  };

  const rowsHtml = [];
  if (q) {
    if (feState.searchLoading) {
      rowsHtml.push('<div class="py-6 text-center text-slate-400">正在搜索全目录...</div>');
    } else {
      const results = feState.searchResults || [];
      results.forEach(entry => {
        feState.flatRows.push({
          path: entry.path,
          name: entry.name,
          isDir: entry.is_dir,
          zone: entry.zone,
        });
        const isSel = feState.selectedPath === entry.path;
        rowsHtml.push(
          `<div class="fe-tree-row${isSel ? ' selected' : ''}" role="treeitem" data-fe-tree="${esc(entry.path)}" data-fe-dir="${entry.is_dir ? '1' : '0'}" style="padding-left:10px;">` +
            `<span class="w-4 text-center shrink-0">${feFileIcon({ isDir: entry.is_dir, path: entry.path })}</span>` +
            `<span class="flex-1 min-w-0 truncate" title="${esc(entry.path)}">${hl(entry.path)}</span>` +
            `<span class="badge-mono text-[10px] text-slate-400 shrink-0">${entry.is_dir ? '目录' : formatBytes(entry.size_bytes)}</span>` +
            '</div>'
        );
      });
      if (feState.searchTruncated) {
        rowsHtml.push('<div class="px-3 py-2 text-[11px] text-amber-700 bg-amber-50 rounded-lg m-1">搜索结果已截断，请输入更精确关键词</div>');
      }
    }
  } else {
    function walkDir(dirKey, depth) {
      const cache = feState.dirCache[dirKey];
      if (!cache) return;
      (cache.entries || []).forEach(entry => {
        feState.flatRows.push({
          path: entry.path,
          name: entry.name,
          isDir: entry.is_dir,
          zone: entry.zone,
        });
        const isExp = entry.is_dir && feState.expanded.has(entry.path);
        const childCache = entry.is_dir ? feState.dirCache[entry.path] : null;
        const isSel = feState.selectedPath === entry.path;
        let tag = '';
        if (feState.scope === 'workspace' && entry.is_dir && depth === 0) {
          if (entry.path === 'artifacts') tag = '<span class="px-1 rounded text-[9px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200">Git</span>';
          else if (entry.path === 'drafts') tag = '<span class="px-1 rounded text-[9px] font-bold bg-indigo-50 text-indigo-700 border border-indigo-200">Git</span>';
          else if (entry.path === 'tmp') tag = '<span class="px-1 rounded text-[9px] font-bold bg-amber-50 text-amber-800 border border-amber-200">本地</span>';
          else if (entry.path === '.taskflow') tag = '<span class="px-1 rounded text-[9px] font-bold bg-violet-50 text-violet-700 border border-violet-200">系统</span>';
        }
        if (entry.ignored) {
          tag += '<span class="px-1 rounded text-[9px] bg-slate-100 text-slate-500 border border-slate-200">忽略</span>';
        }
        const caretGlyph = !entry.is_dir
          ? ''
          : childCache?.loading
            ? '⋯'
            : entry.has_children === false
              ? '·'
              : isExp
                ? '▾'
                : '▸';
        rowsHtml.push(
          `<div class="fe-tree-row${isSel ? ' selected' : ''}" role="treeitem" data-fe-tree="${esc(entry.path)}" data-fe-dir="${entry.is_dir ? '1' : '0'}" style="padding-left:${8 + depth * 15}px;">` +
            `<span class="w-3.5 text-center text-[10px] text-slate-400 shrink-0" data-fe-caret="${esc(entry.path)}">${caretGlyph}</span>` +
            `<span class="w-4 text-center shrink-0">${feFileIcon({ isDir: entry.is_dir, path: entry.path })}</span>` +
            `<span class="flex-1 min-w-0 truncate" title="${esc(entry.path)}">${esc(entry.name)}</span>` +
            tag +
            `<span class="badge-mono text-[10px] text-slate-400 shrink-0">${entry.is_dir ? (childCache ? `${childCache.total}项` : '目录') : formatBytes(entry.size_bytes)}</span>` +
            '</div>'
        );
        if (entry.is_dir && isExp) {
          if (childCache?.loading && !childCache.entries?.length) {
            rowsHtml.push(`<div class="py-1 text-[11px] text-slate-400" style="padding-left:${24 + depth * 15}px;">正在加载子目录...</div>`);
          } else if (childCache) {
            walkDir(entry.path, depth + 1);
            if (childCache.hasMore) {
              rowsHtml.push(
                `<div class="py-1" style="padding-left:${22 + depth * 15}px;">` +
                  `<button type="button" data-fe-load-more="${esc(entry.path)}" class="px-2 py-0.5 rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 text-[10px] font-semibold">加载更多 (${childCache.entries.length}/${childCache.total})</button>` +
                  '</div>'
              );
            }
          }
        }
      });
      if (dirKey === '' && cache.hasMore) {
        rowsHtml.push(
          `<div class="py-1.5 px-2">` +
            `<button type="button" data-fe-load-more="" class="w-full py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 text-[11px] font-semibold">加载更多根目录项 (${cache.entries.length}/${cache.total})</button>` +
            '</div>'
        );
      }
    }
    walkDir('', 0);
  }

  treeScroll.innerHTML = rowsHtml.length
    ? rowsHtml.join('')
    : `<div class="py-8 text-center text-slate-400">${q ? `没有匹配 “${esc(feState.search)}” 的文件` : '当前目录为空'}</div>`;

  const loadedCount = Object.values(feState.dirCache).reduce((acc, c) => acc + (c.entries?.length || 0), 0);
  const scopeRoleText = isDataScope ? '过程数据只读' : isTmpScope ? '临时目录只读' : (canEditWs ? '可编辑' : '只读');
  treeFooter.innerHTML = q
    ? `<span>搜索命中 ${(feState.searchResults || []).length} 项</span><span class="badge-mono">${isDataScope ? '过程数据只读' : isTmpScope ? '临时目录只读' : '工作区'}</span>`
    : `<span>当前根目录 ${rootCache.total ?? rootCache.entries.length} 项 · 已展开加载 ${loadedCount} 项</span><span class="badge-mono">${scopeRoleText}</span>`;

  const parts = feState.selectedPath ? feState.selectedPath.split('/') : [];
  const rootLabel = isDataScope ? 'data_dir' : isTmpScope ? `tmp/${w.workspace_id}` : `workspaces/${w.work_dir || w.workspace_id}`;
  let crumbs = `<button type="button" data-fe-select="" class="badge-mono px-1.5 py-0.5 rounded text-indigo-700 font-semibold hover:bg-indigo-50">${esc(rootLabel)}</button>`;
  let acc = '';
  parts.forEach((p, i) => {
    acc = acc ? `${acc}/${p}` : p;
    crumbs += '<span class="text-slate-400">/</span>';
    crumbs +=
      i === parts.length - 1
        ? `<span class="badge-mono px-1.5 py-0.5 font-bold text-slate-900">${esc(p)}</span>`
        : `<button type="button" data-fe-select="${esc(acc)}" class="badge-mono px-1.5 py-0.5 rounded text-indigo-700 font-semibold hover:bg-indigo-50">${esc(p)}</button>`;
  });
  document.getElementById('fe-breadcrumbs').innerHTML = crumbs;

  if (feState.selectedPath === 'tmp' && !isLive && !isDataScope) {
    contentEl._feContentSig = '';
    contentEl.innerHTML =
      '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 text-center space-y-2.5">' +
      '<div class="font-bold text-sm text-slate-900">tmp/ 目录在检查点快照模式下不可用</div>' +
      `<div class="text-slate-600 max-w-lg mx-auto"><code>tmp/</code> 仅保存在计算节点本机磁盘，不随检查点提交或跨节点迁移。${canLive ? '点击下方按钮可切换至节点实时磁盘查看。' : '当前工作区未绑定在线节点，无法读取本机临时目录。'}</div>` +
      (canLive ? '<button type="button" id="fe-inline-to-live" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">切换为实时磁盘</button>' : '') +
      '</div>';
    return;
  }

  const selMeta = feState.selectedPath ? feState.entryMeta[feState.selectedPath] : null;
  const isSelectedDir =
    !feState.selectedPath ||
    Boolean(selMeta?.is_dir) ||
    feIsVirtualQuickJumpDir(feState.selectedPath, feState.scope) ||
    Boolean(selMeta?.is_dir !== false && feState.dirCache[feState.selectedPath]);

  if (isSelectedDir && !feState.editing) {
    contentEl._feContentSig = '';
    const dirKey = feState.selectedPath || '';
    const dirCache = feState.dirCache[dirKey];
    let info = '';
    if (isDataScope) {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-cyan-200 bg-cyan-50 text-cyan-950"><b>中间数据目录（严格只读）</b>：由运行节点本地选盘挂载并受独立 Git 仓库版本控制；跨节点迁移后通过远端 Git 恢复。</div>';
    } else if (isTmpScope) {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-amber-200 bg-amber-50 text-amber-900"><b>临时目录（节点本地只读）</b>：仅保存在当前运行节点的临时目录（包含 <code class="badge-mono">chat-attachments/</code>），不进入 Git、不随迁移搬运。</div>';
    } else if (dirKey === 'artifacts') {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-emerald-200 bg-emerald-50 text-emerald-900"><b>artifacts/（默认成果目录）</b>：写入产物默认随检查点同步，离线亦可浏览下载。</div>';
    } else if (dirKey === 'tmp') {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-amber-200 bg-amber-50 text-amber-900"><b>tmp/（节点本地临时目录）</b>：仅保存在当前节点磁盘，不迁移且禁止 Web 编辑。</div>';
    }
    if (!dirCache || (dirCache.loading && !dirCache.entries?.length && !dirCache.error)) {
      contentEl.innerHTML = `${info}<div class="p-8 rounded-2xl border border-slate-200 text-center text-slate-400">正在加载目录 <code class="badge-mono">${esc(dirKey || '/')}</code> ...</div>`;
      return;
    }
    if (dirCache.error && !dirCache.entries?.length) {
      contentEl.innerHTML =
        `${info}<div class="p-6 rounded-xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2">` +
        `<div class="font-bold">加载目录失败</div>` +
        `<div>${esc(dirCache.error)}</div>` +
        `<button type="button" id="fe-retry-dir-btn" data-fe-retry-dir="${esc(dirKey)}" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold hover:bg-rose-700">重试</button>` +
        `</div>`;
      return;
    }
    const items = dirCache.entries || [];
    if (!items.length) {
      contentEl.innerHTML = `${info}<div class="p-8 rounded-2xl border border-dashed border-slate-300 text-center text-slate-500">目录 <code class="badge-mono">${esc(dirKey || '/')}</code> 当前为空</div>`;
      return;
    }
    const rows = items
      .map(ch => {
        const z = feZoneBadge(ch.zone, ch.path);
        const editableChild = canEditWs && !feIsProtectedPath(ch.path);
        const acts = ch.is_dir
          ? `<button type="button" data-fe-select="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">打开</button>` +
            (editableChild ? ` <button type="button" data-fe-rename="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">重命名</button> <button type="button" data-fe-delete="${esc(ch.path)}" data-fe-dir-flag="1" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100 text-[11px]">删除</button>` : '')
          : `<button type="button" data-fe-select="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">${editableChild ? '查看 / 编辑' : '预览'}</button> <button type="button" data-fe-download="${esc(ch.path)}" class="px-2 py-1 rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 text-[11px]">下载</button>` +
            (editableChild ? ` <button type="button" data-fe-rename="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">重命名</button> <button type="button" data-fe-delete="${esc(ch.path)}" data-fe-dir-flag="0" class="px-2 py-1 rounded border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100 text-[11px]">删除</button>` : '');
        return (
          '<tr class="border-b border-slate-100 hover:bg-slate-50">' +
          `<td class="py-2 px-3"><button type="button" data-fe-select="${esc(ch.path)}" class="inline-flex items-center gap-1.5 font-semibold text-slate-900 hover:text-indigo-700 hover:underline">${feFileIcon({ isDir: ch.is_dir, path: ch.path })}<span class="badge-mono">${esc(ch.name)}${ch.is_dir ? '/' : ''}</span></button></td>` +
          `<td class="py-2 px-3">${z}</td>` +
          `<td class="py-2 px-3 badge-mono text-slate-600">${ch.is_dir ? '目录' : formatBytes(ch.size_bytes)}</td>` +
          `<td class="py-2 px-3 badge-mono text-slate-400">${esc(ch.mtime || '-')}</td>` +
          `<td class="py-2 px-3 text-right whitespace-nowrap">${acts}</td>` +
          '</tr>'
        );
      })
      .join('');
    const moreBtn = dirCache.hasMore
      ? `<div class="mt-2 flex justify-center"><button type="button" data-fe-load-more="${esc(dirKey)}" class="px-4 py-1.5 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 font-semibold">加载更多 (${items.length} / ${dirCache.total})</button></div>`
      : '';
    contentEl.innerHTML =
      info +
      `<div class="rounded-xl border border-slate-200 overflow-hidden"><table class="w-full text-left"><thead class="bg-slate-50 text-[11px] text-slate-600 border-b border-slate-200"><tr><th class="py-2 px-3">名称</th><th class="py-2 px-3">分区</th><th class="py-2 px-3">大小</th><th class="py-2 px-3">修改时间</th><th class="py-2 px-3 text-right">${canEditWs ? '文件操作' : '只读操作'}</th></tr></thead><tbody>` +
      rows +
      '</tbody></table></div>' +
      moreBtn;
    return;
  }

  // File Preview / Inline Editor View
  const fData = feState.contentData;
  const fSize = fData ? fData.size_bytes : (selMeta?.size_bytes ?? 0);
  const fMtime = fData?.mtime || selMeta?.mtime || '-';
  const fZone = fData?.zone || selMeta?.zone || (isDataScope ? 'process_data' : isTmpScope ? 'tmp' : 'workspace');
  const hasText = Boolean(fData && !fData.is_binary && typeof fData.content === 'string');
  const editableFile =
    canEditWs && !feIsProtectedPath(feState.selectedPath) && fData && !fData.is_binary && !fData.truncated;
  const previewKind = fData ? feDetectKind(feState.selectedPath, fData) : feDetectKind(feState.selectedPath);
  const showQuickPrevBtn = Boolean(!feState.editing && fData && isRichPreviewableKind(previewKind));

  const metaCard =
    '<div class="p-3 rounded-xl border border-slate-200 bg-slate-50 flex flex-wrap items-center justify-between gap-2">' +
    '<div class="min-w-0">' +
    `<div class="flex flex-wrap items-center gap-2">${feFileIcon({ isDir: false, path: feState.selectedPath })}<span class="badge-mono font-bold text-slate-900">${esc(feState.selectedPath)}</span>${feZoneBadge(fZone, feState.selectedPath)}</div>` +
    `<div class="text-[11px] text-slate-500 mt-1">大小：<span class="badge-mono">${formatBytes(fSize)}</span> · 修改时间：<span class="badge-mono">${esc(fMtime)}</span>${fData?.mime_type ? ` · 类型：<span class="badge-mono">${esc(fData.mime_type)}</span>` : ''} · ${isDataScope || !editableFile ? '只读' : '可在线编辑'}</div>` +
    '</div>' +
    '<div class="flex flex-wrap gap-1.5">' +
    (showQuickPrevBtn
      ? '<button type="button" id="fe-open-quick-preview-btn" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-white text-indigo-700 hover:bg-indigo-50 font-semibold">大窗预览</button>'
      : '') +
    (editableFile && !feState.editing
      ? '<button type="button" id="fe-start-edit-btn" class="px-3 py-1 rounded-lg bg-emerald-600 text-white font-semibold hover:bg-emerald-700">编辑文件</button>'
      : '') +
    (canEditWs && !feIsProtectedPath(feState.selectedPath) && !feState.editing
      ? `<button type="button" data-fe-rename="${esc(feState.selectedPath)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium">重命名</button><button type="button" data-fe-delete="${esc(feState.selectedPath)}" data-fe-dir-flag="0" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100 font-medium">删除</button>`
      : '') +
    (hasText ? '<button type="button" id="fe-copy-content-btn" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium">复制内容</button>' : '') +
    `<button type="button" data-fe-download="${esc(feState.selectedPath)}" class="px-3 py-1 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">下载原文件</button>` +
    '</div></div>';

  const mdRenderOpts = {
    wsId: feState.wsId,
    scope: feState.scope,
    baseDir: feParentDir(feState.selectedPath),
    workDir: w?.work_dir || feState.wsId,
    activeDataDir: w?.active_data_dir || '',
    source: feEffectiveRequestSource(),
    allowRelativeLinks: true,
  };

  if (feState.editing && feState.editPath === feState.selectedPath) {
    contentEl._feContentSig = '';
    const isMd = /\.(md|markdown)$/i.test(feState.editPath);
    const isHtml = /\.(html|htm)$/i.test(feState.editPath);
    const supportsSplit = isMd || isHtml;
    const dirty = feState.editDraft !== feState.editOriginal;
    const editorToolbar =
      '<div class="p-2.5 rounded-xl border border-indigo-200 bg-indigo-50/70 flex flex-wrap items-center justify-between gap-2">' +
      '<div class="flex items-center gap-2">' +
      `<span id="fe-editor-dirty-badge" class="px-2 py-0.5 rounded-full text-[11px] font-semibold ${dirty ? 'bg-amber-100 text-amber-900 border border-amber-300' : 'bg-white text-slate-600 border border-slate-200'}">${dirty ? '● 未保存更改' : '已与控制面同步'}</span>` +
      '<span class="text-[11px] text-slate-600">快捷键 Ctrl+S 保存</span>' +
      (supportsSplit
        ? `<button type="button" id="fe-toggle-md-split" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-white text-indigo-700 font-medium">${feState.editMdSplit ? '隐藏右侧实时预览' : `开启 ${isHtml ? 'HTML' : 'Markdown'} 分栏预览`}</button>`
        : '') +
      '</div>' +
      '<div class="flex flex-wrap items-center gap-1.5">' +
      '<button type="button" id="fe-edit-cancel-btn" class="px-3 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium">取消编辑</button>' +
      `<button type="button" id="fe-edit-save-only-btn" ${feState.editSaving ? 'disabled' : ''} class="px-3 py-1 rounded-lg border border-indigo-200 bg-white text-indigo-700 hover:bg-indigo-50 font-semibold disabled:opacity-40">仅存控制面</button>` +
      `<button type="button" id="fe-edit-save-btn" ${feState.editSaving ? 'disabled' : ''} class="px-3.5 py-1 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700 disabled:opacity-40">${feState.editSaving ? '提交中...' : '保存并同步 (Ctrl+S)'}</button>` +
      '</div></div>';

    let editBody = `<textarea id="fe-editor-textarea" class="fe-editor-ta">${esc(feState.editDraft)}</textarea>`;
    if (isMd && feState.editMdSplit) {
      editBody = `<div class="fe-editor-split"><textarea id="fe-editor-textarea" class="fe-editor-ta">${esc(feState.editDraft)}</textarea><div id="fe-editor-md-live" class="fe-md-view p-4 rounded-xl border border-slate-200 bg-white max-h-[540px] overflow-auto">${feRenderMarkdownSafe(feState.editDraft, mdRenderOpts)}</div></div>`;
    } else if (isHtml && feState.editMdSplit) {
      const hintInfo = buildSplitEditorHtmlHintContent(
        feState.editDraft,
        feParentDir(feState.editPath || feState.selectedPath),
        Boolean(feState.htmlAllowScripts)
      );
      const editHintHtml = `<div id="fe-editor-html-hint" class="${hintInfo.className}">${esc(hintInfo.text)}</div>`;
      editBody = `<div class="fe-editor-split"><textarea id="fe-editor-textarea" class="fe-editor-ta">${esc(feState.editDraft)}</textarea><div class="rounded-xl border border-slate-200 bg-white overflow-hidden flex flex-col"><div class="px-3 py-1.5 border-b border-slate-200 bg-slate-50 text-[11px] text-slate-600 flex items-center justify-between gap-2"><span>HTML 沙箱实时预览</span><div class="flex items-center gap-2"><label class="inline-flex items-center gap-1 cursor-pointer select-none"><input type="checkbox" id="fe-editor-html-scripts-chk" ${feState.htmlAllowScripts ? 'checked' : ''} /> <span>沙箱脚本</span></label><span id="fe-editor-html-sandbox-badge" class="badge-mono text-[10px] text-slate-400">sandbox=&quot;${feState.htmlAllowScripts ? 'allow-scripts' : ''}&quot;</span></div></div>${editHintHtml}<iframe id="fe-editor-html-live" class="fe-html-iframe flex-1 border-0 rounded-none shadow-none" sandbox="${feState.htmlAllowScripts ? 'allow-scripts' : ''}" referrerpolicy="no-referrer" title="HTML 实时编辑沙箱预览"></iframe></div></div>`;
    }

    contentEl.innerHTML = metaCard + editorToolbar + editBody;
    if (isMd && feState.editMdSplit) {
      hydrateWorkspaceInlineImages(document.getElementById('fe-editor-md-live'));
    } else if (isHtml && feState.editMdSplit) {
      applySandboxedHtmlIframe(
        document.getElementById('fe-editor-html-live'),
        feState.editDraft,
        feState.htmlAllowScripts,
        {
          wsId: feState.wsId,
          scope: feState.scope,
          filePath: feState.editPath || feState.selectedPath,
          source: feEffectiveRequestSource(),
        }
      );
    }
    return;
  }

  if (feState.contentLoading) {
    contentEl._feContentSig = '';
    contentEl.innerHTML = `${metaCard}<div class="p-10 rounded-xl border border-slate-200 text-center text-slate-400">正在加载文件内容...</div>`;
    return;
  }
  if (feState.contentError) {
    contentEl._feContentSig = '';
    contentEl.innerHTML = `${metaCard}<div class="p-6 rounded-xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2"><div class="font-bold">读取文件失败</div><div>${esc(feState.contentError)}</div><button type="button" id="fe-retry-content-btn" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold">重试</button></div>`;
    return;
  }
  if (!fData) {
    contentEl._feContentSig = '';
    contentEl.innerHTML = metaCard;
    return;
  }

  const contentSig = [
    feState.wsId,
    feState.scope,
    feEffectiveRequestSource(),
    feState.selectedPath,
    feState._manualRefreshGen,
    editableFile ? 1 : 0,
    canEditWs ? 1 : 0,
    fSize,
    fMtime,
    fData.sha256 || '',
    fData.content ? fnv1a32Hex(fData.content) : '',
    fData.mode || '',
    fData.truncated ? 1 : 0,
    feState.imgObjectUrl || '',
    feState.svgObjectUrl || '',
    feState.htmlFullTooLarge ? 'ERR' : (feState.htmlFullText != null ? fnv1a32Hex(feState.htmlFullText) : ''),
    feState.mdViewMode,
    feState.htmlViewMode,
    feState.htmlViewport,
    feState.htmlAllowScripts ? 1 : 0,
    feState.svgViewMode,
    feState.jsonViewMode,
    feState.codeWrap ? 1 : 0,
    feState.mediaDarkBg ? 1 : 0,
    feState.mediaZoom,
    feState.mediaFitMode ? 1 : 0,
  ].join('|');
  if (contentEl._feContentSig === contentSig) {
    return;
  }
  contentEl._feContentSig = contentSig;

  let bodyHtml = '';
  const kind = previewKind;
  const truncBanner = fData.truncated
    ? '<div class="px-3.5 py-2.5 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 flex flex-wrap items-center justify-between gap-2">' +
      `<span>文件体积 <b class="badge-mono">${formatBytes(fData.size_bytes)}</b> 超过在线文本预览上限，当前仅截取<b>${fData.mode === 'tail' ? '尾部 64 KB' : '头部 256 KB'}</b>（返回 ${formatBytes(fData.preview_bytes)}）；完整内容请点击「下载原文件」。</span>` +
      '<div class="inline-flex p-0.5 rounded-lg bg-amber-100 gap-0.5">' +
      `<button type="button" data-fe-large="head" class="px-2.5 py-1 rounded font-semibold ${fData.mode !== 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">头部 256 KB</button>` +
      `<button type="button" data-fe-large="tail" class="px-2.5 py-1 rounded font-semibold ${fData.mode === 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">尾部 64 KB</button>` +
      '</div></div>'
    : '';

  if (kind === 'binary') {
    bodyHtml =
      '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 text-center space-y-2">' +
      '<div class="font-bold text-sm text-slate-900">二进制或非文本文件不支持在线文本预览</div>' +
      `<div class="text-slate-600">类型：<code class="badge-mono">${esc(fData.mime_type)}</code> · 大小：<code class="badge-mono">${formatBytes(fData.size_bytes)}</code></div>` +
      (fData.sha256 ? `<div class="text-[11px] text-slate-500 break-all">SHA-256：<code class="badge-mono">${esc(fData.sha256)}</code></div>` : '') +
      `<button type="button" data-fe-download="${esc(feState.selectedPath)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">下载原文件 (${formatBytes(fData.size_bytes)})</button>` +
      '</div>';
  } else if (kind === 'image' && feState.imgObjectUrl) {
    bodyHtml = buildMediaPreviewHtml({
      url: feState.imgObjectUrl,
      alt: feState.selectedPath,
      sizeBytes: fData.size_bytes,
      isSvg: false,
      naturalSize: feState.mediaNaturalSize,
      darkBg: feState.mediaDarkBg,
      zoom: feState.mediaZoom,
      fitMode: feState.mediaFitMode,
      prefix: 'fe',
    });
  } else if (kind === 'svg') {
    bodyHtml = buildMediaPreviewHtml({
      url: feState.svgObjectUrl,
      alt: feState.selectedPath,
      sizeBytes: fData.size_bytes,
      isSvg: true,
      naturalSize: feState.mediaNaturalSize,
      darkBg: feState.mediaDarkBg,
      zoom: feState.mediaZoom,
      fitMode: feState.mediaFitMode,
      viewMode: feState.svgViewMode,
      rawContent: fData.content || '',
      truncBanner,
      truncated: Boolean(fData.truncated),
      codeWrap: feState.codeWrap,
      prefix: 'fe',
    });
  } else if (kind === 'html') {
    bodyHtml = buildHtmlPreviewHtml({
      rawContent: fData.content || '',
      fullText: feState.htmlFullText,
      tooLarge: feState.htmlFullTooLarge,
      sizeBytes: fData.size_bytes,
      viewMode: feState.htmlViewMode,
      viewport: feState.htmlViewport,
      allowScripts: feState.htmlAllowScripts,
      truncBanner,
      truncated: Boolean(fData.truncated),
      codeWrap: feState.codeWrap,
      prefix: 'fe',
      frameId: 'fe-html-iframe',
      filePath: feState.selectedPath,
    });
  } else if (kind === 'markdown' && !fData.truncated) {
    const rawText = fData.content || '';
    bodyHtml =
      '<div class="flex items-center justify-between gap-2">' +
      '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">' +
      `<button type="button" data-fe-md="rendered" class="seg-pill${feState.mdViewMode === 'rendered' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">渲染预览</button>` +
      `<button type="button" data-fe-md="raw" class="seg-pill${feState.mdViewMode === 'raw' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">Markdown 源码</button>` +
      `</div><span class="text-[11px] text-slate-400">安全 HTML 转义渲染${editableFile ? ' · 可点击「编辑文件」' : '（只读）'}</span></div>`;
    bodyHtml +=
      feState.mdViewMode === 'rendered'
        ? `<div class="fe-md-view p-5 rounded-xl border border-slate-200 bg-white">${feRenderMarkdownSafe(rawText, mdRenderOpts)}</div>`
        : `<div class="rounded-xl border border-slate-200 overflow-hidden"><div class="fe-code-lines max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(rawText, 'code', 'md')}</div></div>`;
  } else if (kind === 'json' && !fData.truncated) {
    const rawJson = fData.content || '';
    let pretty = rawJson;
    try {
      pretty = JSON.stringify(JSON.parse(rawJson), null, 2);
    } catch (_) {}
    const txt = feState.jsonViewMode === 'pretty' ? pretty : rawJson.replace(/\s+/g, ' ');
    bodyHtml =
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      '<div class="inline-flex p-0.5 rounded bg-slate-700 gap-0.5">' +
      `<button type="button" data-fe-json="pretty" class="px-2 py-0.5 rounded font-semibold ${feState.jsonViewMode === 'pretty' ? 'bg-white text-indigo-700' : 'text-slate-300'}">格式化高亮</button>` +
      `<button type="button" data-fe-json="raw" class="px-2 py-0.5 rounded font-semibold ${feState.jsonViewMode === 'raw' ? 'bg-white text-indigo-700' : 'text-slate-300'}">紧凑原始文本</button>` +
      `</div><span>JSON · ${txt.split('\n').length} 行</span></div>` +
      `<div class="fe-code-lines max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(txt, 'json', 'json')}</div></div>`;
  } else {
    const txt = fData.content || '';
    const ext = feState.selectedPath.includes('.') ? feState.selectedPath.split('.').pop().toUpperCase() : 'TEXT';
    bodyHtml =
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>文本 / 源码视图 (${esc(ext)}) · ${txt.split('\n').length} 行</span>` +
      `<label class="inline-flex items-center gap-1 cursor-pointer"><input type="checkbox" id="fe-code-wrap-chk" ${feState.codeWrap ? 'checked' : ''} /> 自动换行</label>` +
      `</div><div class="fe-code-lines${feState.codeWrap ? ' wrap' : ''} max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(txt, kind, ext.toLowerCase())}</div></div>`;
  }

  contentEl.innerHTML = metaCard + bodyHtml;
  if (kind === 'html' && feState.htmlViewMode === 'rendered' && !feState.htmlFullTooLarge && feState.htmlFullText !== null) {
    applySandboxedHtmlIframe(
      document.getElementById('fe-html-iframe'),
      feState.htmlFullText,
      feState.htmlAllowScripts,
      {
        wsId: feState.wsId,
        scope: feState.scope,
        filePath: feState.selectedPath,
        source: feEffectiveRequestSource(),
      }
    );
  } else if (kind === 'markdown' && feState.mdViewMode === 'rendered') {
    hydrateWorkspaceInlineImages(contentEl);
  } else if (kind === 'image' || (kind === 'svg' && feState.svgViewMode === 'rendered')) {
    bindMediaImageHandlers('fe', feState);
  }
}

async function feSelectPath(path, openDir = true, _confirmedDiscard = false, opts = {}) {
  if (
    !_confirmedDiscard &&
    feState.editing &&
    feState.editDraft !== feState.editOriginal &&
    path !== feState.editPath
  ) {
    feConfirmDiscardIfDirty(() => feSelectPath(path, openDir, true, opts));
    return;
  }

  const mySelectSeq = (feState.selectSeq = (feState.selectSeq || 0) + 1);
  const ctxWsId = feState.wsId;
  const ctxScope = feState.scope;
  const isStale = () =>
    !feState.open ||
    feState.selectSeq !== mySelectSeq ||
    feState.wsId !== ctxWsId ||
    feState.scope !== ctxScope ||
    feState.selectedPath !== path;

  const metaPre = feState.entryMeta[path];
  const isVirtualDir = feIsVirtualQuickJumpDir(path, feState.scope);
  const isKnownFilePre = Boolean(metaPre && !metaPre.is_dir);
  const isDirPre =
    !path ||
    (!isKnownFilePre &&
      (Boolean(opts.forceDir) || isVirtualDir || Boolean(metaPre?.is_dir) || Boolean(feState.dirCache[path])));
  if (isKnownFilePre && path) {
    feState.expanded.delete(path);
    if (feState.dirCache[path]) delete feState.dirCache[path];
  }

  let needReload = false;
  if (feState.scope === 'workspace' && (path === '.taskflow' || path.startsWith('.taskflow/')) && !feState.showHidden) {
    feState.showHidden = true;
    needReload = true;
  }
  if (path !== feState.selectedPath) {
    feState.htmlAllowScripts = false;
  }
  feState.editing = false;
  feState.selectedPath = path;

  if (openDir && path && feState.search.trim()) {
    clearTimeout(feState.searchTimer);
    feState.searchTimer = null;
    feState.search = '';
    feState.searchResults = null;
    feState.searchTruncated = false;
    feState.searchLoading = false;
    feState.searchSeq++;
    const searchEl = document.getElementById('fe-tree-search');
    if (searchEl) searchEl.value = '';
  }

  if (openDir && path && isDirPre) {
    feState.expanded.add(path);
  }

  const parts = path ? path.split('/') : [];
  let acc = '';
  for (let i = 0; i < parts.length - 1; i++) {
    acc = acc ? `${acc}/${parts[i]}` : parts[i];
    feState.expanded.add(acc);
    if (!needReload && (!feState.dirCache[acc] || feState.dirCache[acc].error)) {
      await feLoadDirLevel(acc, { append: false, renderAfter: false }).catch(() => null);
      if (isStale()) return;
    }
  }

  if (!state._applyingRoute) {
    syncHash();
  }

  if (needReload) {
    await loadWorkspaceFilesTree({ preservePath: true });
    if (isStale()) return;
    return;
  }

  const meta = feState.entryMeta[path];
  const isKnownFile = Boolean(meta && !meta.is_dir);
  const isDir =
    !path ||
    (!isKnownFile &&
      (Boolean(opts.forceDir) || isVirtualDir || Boolean(meta?.is_dir) || Boolean(feState.dirCache[path])));
  if (isKnownFile && path) {
    feState.expanded.delete(path);
    if (feState.dirCache[path]) delete feState.dirCache[path];
  } else if (isDir && openDir && path) {
    feState.expanded.add(path);
  }

  if (isDir) {
    if (path !== 'tmp' || feState.treeData?.source === 'AGENT_LIVE') {
      if (!feState.dirCache[path] || feState.dirCache[path].error) {
        try {
          await feLoadDirLevel(path, { append: false, renderAfter: false });
        } catch (err) {
          if (isStale()) return;
          if ((opts.forceDir || isVirtualDir) && path && feIsNotFoundError(err)) {
            feState.dirCache[path] = {
              entries: [],
              total: 0,
              hasMore: false,
              nextOffset: 0,
              loading: false,
              error: null,
            };
          }
        }
        if (isStale()) return;
      }
    }
    if (isStale()) return;
    feState.contentSeq = (feState.contentSeq || 0) + 1;
    feRevokeSvgUrl();
    feState.contentData = null;
    feState.contentError = null;
    renderWorkspaceFilesView();
  } else {
    if (isStale()) return;
    await loadWorkspaceFilePreview(path, { resetLargeMode: true });
  }
}

document.getElementById('cw-pds-enabled')?.addEventListener('change', e => {
  document.getElementById('cw-pds-fields')?.classList.toggle('hidden', !e.target.checked);
});
document.getElementById('pm-pds-enabled')?.addEventListener('change', e => {
  document.getElementById('pm-pds-fields')?.classList.toggle('hidden', !e.target.checked);
});
document.getElementById('pm-pds-normalize-branch-btn')?.addEventListener('click', async e => {
  const wsId = state.patchWsId;
  if (!wsId) return;
  const btn = e.currentTarget;
  btn.disabled = true;
  try {
    const updatedWs = await api.normalizeWorkspaceDataRepoBranch(wsId);
    await refreshData();
    populateProcessDataStoreForm('pm', updatedWs.process_data_store, updatedWs.data_repo_branch, {
      branchLocked: state.patchPdsBranchLocked,
    });
    state.patchHasLegacyPdsBranch = Boolean(
      updatedWs.process_data_store?.enabled &&
        (updatedWs.process_data_store?.work_branch || '').trim()
    );
    state.patchInitialPdsJson = JSON.stringify(
      readProcessDataStoreForm('pm', updatedWs.process_data_store)
    );
    renderPatchDryRun();
    toast('已将过程数据仓库分支归一至主线分支');
  } catch (err) {
    btn.disabled = false;
    toast(`分支归一失败：${err.message}`, true);
  }
});

document.getElementById('fe-ws-switcher')?.addEventListener('change', e => {
  const nextWsId = e.target.value;
  if (!nextWsId) return;
  if (feState.editing && feState.editDraft !== feState.editOriginal) {
    e.target.value = feState.wsId || '';
    feConfirmDiscardIfDirty(() => openWorkspaceFilesView(nextWsId, { scope: feState.scope }));
    return;
  }
  openWorkspaceFilesView(nextWsId, { scope: feState.scope });
});
document.getElementById('fe-back-to-list-btn')?.addEventListener('click', () => switchTab('workspaces'));
document.getElementById('fe-act-detail')?.addEventListener('click', () => {
  if (feState.wsId) openWsDetail(feState.wsId);
});
document.getElementById('fe-act-console')?.addEventListener('click', () => {
  if (!feState.wsId) return;
  const targetWsId = feState.wsId;
  const go = () => openLiveConsole(targetWsId);
  if (typeof feConfirmDiscardIfDirty === 'function') {
    feConfirmDiscardIfDirty(go);
  } else {
    go();
  }
});
document.getElementById('fe-act-context')?.addEventListener('click', () => {
  if (feState.wsId) openContextDrawer(feState.wsId);
});
document.getElementById('fe-act-states')?.addEventListener('click', () => {
  if (feState.wsId) openStatesModal(feState.wsId);
});
document.getElementById('fe-act-patch')?.addEventListener('click', () => {
  if (feState.wsId) openPatchWorkspaceModal(feState.wsId);
});
document.getElementById('fe-act-migrate')?.addEventListener('click', () => {
  if (feState.wsId) openMigrateDialog(feState.wsId);
});

document.getElementById('fe-file-op-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  if (!feState.wsId) return;
  const opWsId = feState.wsId;
  const opScope = feState.scope;
  const target = (document.getElementById('fe-file-op-input')?.value || '').trim().replace(/^\/+/, '');
  if (!target) return;
  const w = feCurrentWorkspace();
  const baseCommit = w?.head_commit_sha || null;
  try {
    let resp = null;
    if (feState.fileOpMode === 'new-file') {
      resp = await api.putWorkspaceFileContent(opWsId, {
        path: target,
        content: '',
        base_commit_sha: baseCommit,
        message: `create ${target}`,
        auto_dispatch: true,
      });
      closeModal('fe-file-op-modal');
      invalidateWsInlineImgCache(opWsId, opScope);
      invalidateWsHtmlAssetCache(opWsId, opScope);
      if (feState.wsId !== opWsId || feState.scope !== opScope) return;
      if (resp.pending_sync && !resp.dispatched) {
        feState.requestedSource = 'git';
      }
      toast(resp.message || `已创建 ${target}`);
      if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
        feOpenConflictModal(resp);
      }
      await refreshData();
      if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
        await loadWorkspaceFilesTree({ preservePath: false });
        await loadWorkspaceGitStatus(opWsId, { refreshRemote: false, scope: 'all', silent: true });
        await feSelectPath(target, false, true);
        if (feState.open && feState.wsId === opWsId && feState.scope === opScope && feState.selectedPath === target) {
          feStartInlineEditor();
        }
      }
      return;
    } else if (feState.fileOpMode === 'new-dir') {
      resp = await api.mkdirWorkspaceFile(opWsId, {
        path: target,
        auto_dispatch: true,
      });
      closeModal('fe-file-op-modal');
      invalidateWsInlineImgCache(opWsId, opScope);
      invalidateWsHtmlAssetCache(opWsId, opScope);
      if (feState.wsId !== opWsId || feState.scope !== opScope) return;
      if (resp.pending_sync && !resp.dispatched) {
        feState.requestedSource = 'git';
      }
      toast(resp.message || `已创建目录 ${target}`);
      if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
        feOpenConflictModal(resp);
      }
      const dirClean = target.replace(/\/+$/, '');
      const segs = dirClean.split('/');
      let acc = '';
      for (const seg of segs) {
        acc = acc ? `${acc}/${seg}` : seg;
        feState.expanded.add(acc);
        delete feState.dirCache[acc];
      }
      delete feState.dirCache[''];
      await refreshData();
      if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
        await loadWorkspaceFilesTree({ preservePath: true });
        await loadWorkspaceGitStatus(opWsId, { refreshRemote: false, scope: 'all', silent: true });
        await feSelectPath(dirClean, true, true);
      }
      return;
    } else if (feState.fileOpMode === 'rename') {
      const oldPath = feState.fileOpTargetPath;
      resp = await api.renameWorkspaceFile(opWsId, {
        from_path: oldPath,
        to_path: target,
        base_commit_sha: baseCommit,
        auto_dispatch: true,
      });
      closeModal('fe-file-op-modal');
      invalidateWsInlineImgCache(opWsId, opScope);
      invalidateWsHtmlAssetCache(opWsId, opScope);
      if (feState.wsId !== opWsId || feState.scope !== opScope) return;
      if (resp.pending_sync && !resp.dispatched) {
        feState.requestedSource = 'git';
      }
      toast(resp.message || `已重命名为 ${target}`);
      if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
        feOpenConflictModal(resp);
      }
      feState.selectedPath = target;
      Object.keys(feState.dirCache).forEach(k => {
        if (k === oldPath || k.startsWith(`${oldPath}/`)) {
          delete feState.dirCache[k];
        }
      });
      Object.keys(feState.entryMeta).forEach(k => {
        if (k === oldPath || k.startsWith(`${oldPath}/`)) {
          delete feState.entryMeta[k];
        }
      });
      Array.from(feState.expanded).forEach(k => {
        if (k === oldPath || k.startsWith(`${oldPath}/`)) {
          feState.expanded.delete(k);
        }
      });
      const tParts = target.split('/');
      let acc = '';
      for (let i = 0; i < tParts.length - 1; i++) {
        acc = acc ? `${acc}/${tParts[i]}` : tParts[i];
        feState.expanded.add(acc);
      }
      delete feState.dirCache[''];
      await refreshData();
      if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
        await loadWorkspaceFilesTree({ preservePath: true });
        await loadWorkspaceGitStatus(opWsId, { refreshRemote: false, scope: 'all', silent: true });
        await feSelectPath(target, false, true);
      }
    }
  } catch (err) {
    toast(err.message, true);
  }
});

document.addEventListener('click', async e => {
  if (!feState.open) return;

  const scopeBtn = e.target.closest('#fe-scope-switch-wrap [data-fe-scope]');
  if (scopeBtn) {
    const nextScope = scopeBtn.getAttribute('data-fe-scope');
    if (nextScope && nextScope !== feState.scope) {
      feConfirmDiscardIfDirty(async () => {
        feResetScopeBrowseState(nextScope);
        if (!state._applyingRoute) syncHash();
        loadWorkspaceGitStatus(feState.wsId, { refreshRemote: false, scope: 'all', silent: true });
        await loadWorkspaceFilesTree({ preservePath: false });
      });
    }
    return;
  }

  if (e.target.id === 'fe-new-file-btn') {
    feOpenFileOpModal('new-file');
    return;
  }
  if (e.target.id === 'fe-new-dir-btn') {
    feOpenFileOpModal('new-dir');
    return;
  }
  if (e.target.id === 'fe-dispatch-sync-btn') {
    await feDispatchToNode({ forceOverwrite: false });
    return;
  }
  if (e.target.id === 'fe-conflict-force-btn') {
    await feDispatchToNode({ forceOverwrite: true });
    return;
  }
  if (e.target.id === 'fe-conflict-reload-btn') {
    closeModal('fe-conflict-modal');
    await refreshData();
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  if (e.target.id === 'fe-search-clear-btn') {
    clearTimeout(feState.searchTimer);
    feState.searchTimer = null;
    feState.search = '';
    feState.searchResults = null;
    feState.searchTruncated = false;
    feState.searchLoading = false;
    feState.searchSeq++;
    const searchEl = document.getElementById('fe-tree-search');
    if (searchEl) searchEl.value = '';
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-unavailable-settings-btn') {
    if (feState.wsId) openPatchWorkspaceModal(feState.wsId);
    return;
  }
  if (e.target.id === 'fe-unavailable-dispatch-btn') {
    if (feState.wsId) openMigrateDialog(feState.wsId);
    return;
  }
  if (e.target.id === 'fe-data-refresh-btn') {
    const wsId = feState.wsId;
    if (!wsId) return;
    const btn = e.target;
    if (btn.disabled) return;
    btn.disabled = true;
    try {
      const res = await api.refreshWorkspaceDataRepo(wsId);
      const shaShort = (res.head_commit_sha || '').slice(0, 8);
      if (res.status === 'FAST_FORWARDED') {
        toast(`已拉取更新数据目录分支 ${res.data_repo_branch} (${shaShort})`);
      } else if (res.status === 'ALREADY_UP_TO_DATE') {
        toast(`数据目录分支 ${res.data_repo_branch} (${shaShort}) 已是最新`);
      } else {
        toast(res.message || `已跳过拉取 (${res.status})`, true);
      }
      await refreshData();
      invalidateWsInlineImgCache(wsId, 'data');
      invalidateWsHtmlAssetCache(wsId);
      if (feState.wsId === wsId) {
        await loadWorkspaceFilesTree({ preservePath: true });
        await loadWorkspaceGitStatus(wsId, { refreshRemote: false, scope: 'all', silent: true });
      }
    } catch (err) {
      toast(err.message, true);
    } finally {
      btn.disabled = false;
      if (feState.wsId === wsId) {
        renderWorkspaceFilesView();
      }
    }
    return;
  }
  if (e.target.id === 'fe-clean-tmp-btn') {
    const wsId = feState.wsId;
    if (!wsId) return;
    const btn = e.target;
    if (btn.disabled) return;
    btn.disabled = true;
    try {
      const stats = await api.getWorkspaceTmpStats(wsId);
      if (feState.wsId !== wsId) return;
      const kb = (stats.total_bytes / 1024).toFixed(1);
      if (stats.file_count === 0 && stats.dir_count === 0) {
        toast('临时目录 tmp/ 当前为空，无需清理');
        return;
      }
      if (!confirm(`确认清空工作区临时目录 tmp/？\n共 ${stats.file_count} 个文件、${stats.dir_count} 个目录，占用约 ${kb} KB。\n（不影响工作目录 Git 与数据目录）`)) {
        return;
      }
      const res = await api.cleanWorkspaceTmp(wsId);
      invalidateWsInlineImgCache(wsId, 'tmp');
      invalidateWsHtmlAssetCache(wsId, 'tmp');
      invalidateWsInlineImgCache(wsId, 'workspace');
      invalidateWsHtmlAssetCache(wsId, 'workspace');
      toast(`已清理 tmp/：删除 ${res.removed_files} 个文件、${res.removed_dirs} 个目录，释放 ${(res.freed_bytes / 1024).toFixed(1)} KB`);
      if (feState.wsId === wsId) {
        if (feState.scope === 'tmp') {
          feState.dirCache = {};
          feState.entryMeta = {};
          feState.expanded = new Set(['']);
          if (feState.selectedPath) {
            feState.selectedPath = '';
            feState.contentData = null;
            feState.contentError = null;
            feState.contentSeq = (feState.contentSeq || 0) + 1;
            feRevokeSvgUrl();
          }
        } else if (feState.scope === 'workspace') {
          Object.keys(feState.dirCache).forEach(k => {
            if (k === 'tmp' || k.startsWith('tmp/')) delete feState.dirCache[k];
          });
          Object.keys(feState.entryMeta).forEach(k => {
            if (k === 'tmp' || k.startsWith('tmp/')) delete feState.entryMeta[k];
          });
          Array.from(feState.expanded).forEach(k => {
            if (k === 'tmp' || k.startsWith('tmp/')) feState.expanded.delete(k);
          });
          if (feState.selectedPath && feState.selectedPath.startsWith('tmp/')) {
            feState.selectedPath = 'tmp';
            feState.contentData = null;
            feState.contentError = null;
            feState.contentSeq = (feState.contentSeq || 0) + 1;
            feRevokeSvgUrl();
          }
        }
        await loadWorkspaceFilesTree({ preservePath: true });
      }
    } catch (err) {
      toast(err.message, true);
    } finally {
      btn.disabled = false;
      if (feState.wsId === wsId) {
        renderWorkspaceFilesView();
      }
    }
    return;
  }
  if (e.target.id === 'fe-data-push-btn') {
    try {
      const btn = e.target;
      btn.disabled = true;
      const res = await api.pushWorkspaceDataRepo(feState.wsId, {});
      if (res.pushed_changes === false) {
        toast(`无新增变更，远端分支 ${res.data_repo_branch} (${(res.head_commit_sha || '').slice(0, 8)}) 已是最新`);
      } else {
        toast(`已推送中间数据分支 ${res.data_repo_branch} (${(res.head_commit_sha || '').slice(0, 8)})`);
      }
      await refreshData();
      await loadWorkspaceFilesTree({ preservePath: true });
      await loadWorkspaceGitStatus(feState.wsId, { refreshRemote: false, scope: 'all', silent: true });
    } catch (err) {
      toast(err.message, true);
    } finally {
      renderWorkspaceFilesView();
    }
    return;
  }
  if (e.target.id === 'fe-start-edit-btn') {
    feStartInlineEditor();
    return;
  }
  if (e.target.id === 'fe-edit-cancel-btn') {
    feConfirmDiscardIfDirty(() => {
      feState.editing = false;
      renderWorkspaceFilesView();
    });
    return;
  }
  if (e.target.id === 'fe-edit-save-btn') {
    await feSaveEditedFile({ autoDispatch: true });
    return;
  }
  if (e.target.id === 'fe-edit-save-only-btn') {
    await feSaveEditedFile({ autoDispatch: false });
    return;
  }
  if (e.target.id === 'fe-toggle-md-split') {
    feState.editMdSplit = !feState.editMdSplit;
    renderWorkspaceFilesView();
    return;
  }

  const renameBtn = e.target.closest('[data-fe-rename]');
  if (renameBtn) {
    feOpenFileOpModal('rename', renameBtn.getAttribute('data-fe-rename'));
    return;
  }
  const delBtn = e.target.closest('[data-fe-delete]');
  if (delBtn) {
    const delPath = delBtn.getAttribute('data-fe-delete');
    const isDirFlag = delBtn.getAttribute('data-fe-dir-flag') === '1';
    const opWsId = feState.wsId;
    const opScope = feState.scope;
    openConfirm({
      title: '删除工作区路径',
      sub: '确认从控制面 Git 仓库删除路径',
      message: `确认从控制面 Git 仓库删除「${delPath}」？${isDirFlag ? '将递归删除目录下全部文件。' : ''}`,
      target: delPath,
      confirmText: '确认删除',
      danger: true,
      onConfirm: async () => {
        try {
          const resp = await api.deleteWorkspaceFile(opWsId, delPath, {
            recursive: isDirFlag,
            auto_dispatch: true,
          });
          invalidateWsInlineImgCache(opWsId, opScope);
          invalidateWsHtmlAssetCache(opWsId, opScope);
          if (feState.wsId !== opWsId || feState.scope !== opScope) return;
          if (resp.pending_sync && !resp.dispatched) {
            feState.requestedSource = 'git';
          }
          toast(resp.message || `已删除 ${delPath}`);
          if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
            feOpenConflictModal(resp);
          }
          Object.keys(feState.dirCache).forEach(k => {
            if (k === delPath || k.startsWith(`${delPath}/`)) delete feState.dirCache[k];
          });
          Object.keys(feState.entryMeta).forEach(k => {
            if (k === delPath || k.startsWith(`${delPath}/`)) delete feState.entryMeta[k];
          });
          Array.from(feState.expanded).forEach(k => {
            if (k === delPath || k.startsWith(`${delPath}/`)) feState.expanded.delete(k);
          });
          const parentDel = feParentDir(delPath);
          if (parentDel) delete feState.dirCache[parentDel];
          delete feState.dirCache[''];
          if (feState.selectedPath === delPath || feState.selectedPath.startsWith(`${delPath}/`)) {
            feState.selectedPath = '';
            feState.editing = false;
            feState.contentData = null;
            feState.contentError = null;
            feState.contentSeq = (feState.contentSeq || 0) + 1;
            feRevokeSvgUrl();
          }
          await refreshData();
          if (feState.open && feState.wsId === opWsId && feState.scope === opScope) {
            await loadWorkspaceFilesTree({ preservePath: true });
            await loadWorkspaceGitStatus(opWsId, { refreshRemote: false, scope: 'all', silent: true });
          }
        } catch (err) {
          toast(err.message, true);
        }
      },
    });
    return;
  }

  const moreBtn = e.target.closest('[data-fe-load-more]');
  if (moreBtn) {
    const dirKey = moreBtn.getAttribute('data-fe-load-more') || '';
    await feLoadDirLevel(dirKey, { append: true, renderAfter: true });
    return;
  }

  const srcBtn = e.target.closest('[data-fe-source]');
  if (srcBtn) {
    feState.requestedSource = srcBtn.getAttribute('data-fe-source');
    feState.dirCache = {};
    feState.contentSeq = (feState.contentSeq || 0) + 1;
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  const jumpBtn = e.target.closest('[data-fe-jump]');
  if (jumpBtn) {
    await feSelectPath(jumpBtn.getAttribute('data-fe-jump'), true, false, { forceDir: true });
    return;
  }
  const caret = e.target.closest('[data-fe-caret]');
  if (caret) {
    const cp = caret.getAttribute('data-fe-caret');
    if (feState.expanded.has(cp)) {
      feState.expanded.delete(cp);
      renderWorkspaceFilesView();
    } else {
      feState.expanded.add(cp);
      if (!feState.dirCache[cp] || feState.dirCache[cp].error) {
        await feLoadDirLevel(cp, { append: false, renderAfter: true }).catch(() => null);
      }
      renderWorkspaceFilesView();
    }
    return;
  }
  const treeRow = e.target.closest('[data-fe-tree]');
  if (treeRow) {
    const tp = treeRow.getAttribute('data-fe-tree');
    const isDir = treeRow.getAttribute('data-fe-dir') === '1';
    if (isDir) {
      if (feState.selectedPath === tp) {
        if (feState.expanded.has(tp)) feState.expanded.delete(tp);
        else feState.expanded.add(tp);
      } else {
        feState.expanded.add(tp);
      }
    }
    await feSelectPath(tp, false);
    return;
  }
  const selBtn = e.target.closest('[data-fe-select]');
  if (selBtn) {
    await feSelectPath(selBtn.getAttribute('data-fe-select'), true);
    return;
  }
  const dlBtn = e.target.closest('[data-fe-download]');
  if (dlBtn) {
    const path = dlBtn.getAttribute('data-fe-download');
    try {
      const info = await api.downloadWorkspaceFile(feState.wsId, path, {
        scope: feState.scope,
        source: feEffectiveRequestSource(),
      });
      toast(`已下载原文件：${info.filename} (${formatBytes(info.sizeBytes)})`);
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }
  const mdBtn = e.target.closest('[data-fe-md]');
  if (mdBtn) {
    feState.mdViewMode = mdBtn.getAttribute('data-fe-md');
    renderWorkspaceFilesView();
    return;
  }
  const htmlBtn = e.target.closest('[data-fe-html]');
  if (htmlBtn) {
    feState.htmlViewMode = htmlBtn.getAttribute('data-fe-html');
    renderWorkspaceFilesView();
    return;
  }
  const htmlVpBtn = e.target.closest('[data-fe-html-vp]');
  if (htmlVpBtn) {
    feState.htmlViewport = htmlVpBtn.getAttribute('data-fe-html-vp');
    renderWorkspaceFilesView();
    return;
  }
  const svgBtn = e.target.closest('[data-fe-svg]');
  if (svgBtn) {
    feState.svgViewMode = svgBtn.getAttribute('data-fe-svg');
    renderWorkspaceFilesView();
    return;
  }
  const jsBtn = e.target.closest('[data-fe-json]');
  if (jsBtn) {
    feState.jsonViewMode = jsBtn.getAttribute('data-fe-json');
    renderWorkspaceFilesView();
    return;
  }
  const lgBtn = e.target.closest('[data-fe-large]');
  if (lgBtn) {
    feState.largeMode = lgBtn.getAttribute('data-fe-large');
    await loadWorkspaceFilePreview(feState.selectedPath, { resetLargeMode: false });
    return;
  }
  const fitBtn = e.target.closest('[data-fe-zoom-fit]');
  if (fitBtn) {
    feState.mediaFitMode = true;
    feState.mediaZoom = 100;
    renderWorkspaceFilesView();
    return;
  }
  const setZmBtn = e.target.closest('[data-fe-zoom-set]');
  if (setZmBtn) {
    feState.mediaFitMode = false;
    feState.mediaZoom = Math.max(25, Math.min(400, Number(setZmBtn.getAttribute('data-fe-zoom-set')) || 100));
    renderWorkspaceFilesView();
    return;
  }
  const zmBtn = e.target.closest('[data-fe-zoom]');
  if (zmBtn) {
    feState.mediaFitMode = false;
    feState.mediaZoom = Math.max(25, Math.min(400, feState.mediaZoom + Number(zmBtn.getAttribute('data-fe-zoom'))));
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-media-bg-btn') {
    feState.mediaDarkBg = !feState.mediaDarkBg;
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-open-quick-preview-btn') {
    if (feState.wsId && feState.selectedPath) {
      await openQuickFilePreview(feState.wsId, {
        scope: feState.scope,
        path: feState.selectedPath,
        source: feEffectiveRequestSource(),
      });
    }
    return;
  }
  if (e.target.id === 'fe-inline-to-live') {
    feState.requestedSource = 'live';
    feState.dirCache = {};
    feState.contentSeq = (feState.contentSeq || 0) + 1;
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  if (e.target.id === 'fe-retry-tree-btn') {
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  if (e.target.id === 'fe-retry-dir-btn') {
    const dirKey = e.target.getAttribute('data-fe-retry-dir') || '';
    const ctxWsId = feState.wsId;
    const ctxScope = feState.scope;
    const ctxTreeSeq = feState.treeSeq;
    delete feState.dirCache[dirKey];
    try {
      await feLoadDirLevel(dirKey, { append: false, renderAfter: true });
    } catch (dirErr) {
      if (
        feState.open &&
        feState.wsId === ctxWsId &&
        feState.scope === ctxScope &&
        feState.treeSeq === ctxTreeSeq &&
        feIsVirtualQuickJumpDir(dirKey, ctxScope) &&
        feIsNotFoundError(dirErr)
      ) {
        feState.dirCache[dirKey] = {
          entries: [],
          total: 0,
          hasMore: false,
          nextOffset: 0,
          loading: false,
          error: null,
        };
        renderWorkspaceFilesView();
      }
    }
    return;
  }
  if (e.target.id === 'fe-retry-content-btn') {
    feState._manualRefreshGen++;
    invalidateWsInlineImgCache(feState.wsId, feState.scope, feState.selectedPath);
    invalidateWsHtmlAssetCache(feState.wsId, feState.scope);
    await loadWorkspaceFilePreview(feState.selectedPath, { resetLargeMode: false });
    return;
  }
  if (e.target.id === 'fe-upload-md-btn') {
    document.getElementById('fe-upload-md-input')?.click();
    return;
  }
  if (e.target.id === 'fe-copy-content-btn') {
    const txt = feState.contentData?.content || '';
    if (txt) {
      copyTextWithFallback(txt).then(
        () => toast('已复制文件内容到剪贴板'),
        () => toast('复制失败', true)
      );
    }
    return;
  }
  if (e.target.id === 'fe-copy-path-btn') {
    const w = feCurrentWorkspace();
    const prefix =
      feState.scope === 'data'
        ? (w?.active_data_dir || 'data_dir')
        : feState.scope === 'tmp'
          ? `tmp/${w?.workspace_id || feState.wsId}`
          : `workspaces/${w?.work_dir || feState.wsId}`;
    const rel = `${prefix}${feState.selectedPath ? `/${feState.selectedPath}` : ''}`;
    copyTextWithFallback(rel).then(
      () => toast(`已复制路径：${rel}`),
      () => toast('复制失败', true)
    );
    return;
  }
  if (e.target.id === 'fe-refresh-btn') {
    feState._manualRefreshGen++;
    invalidateWsInlineImgCache(feState.wsId, feState.scope);
    invalidateWsHtmlAssetCache(feState.wsId, feState.scope);
    await Promise.all([
      loadWorkspaceFilesTree({ preservePath: true }),
      loadWorkspaceGitStatus(feState.wsId, { refreshRemote: false, scope: 'all', silent: true }),
    ]);
    toast(
      feState.scope === 'data'
        ? '已刷新中间数据目录'
        : feState.scope === 'tmp'
          ? '已刷新临时目录'
          : '已刷新工作目录'
    );
    return;
  }
  if (e.target.id === 'fe-fullscreen-btn') {
    feState.fullscreen = !feState.fullscreen;
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-collapse-all') {
    feState.expanded = new Set(['']);
    renderWorkspaceFilesView();
    return;
  }
});

document.addEventListener('click', async e => {
  const refreshGitBtn = e.target.closest('[data-git-refresh-ws]');
  if (refreshGitBtn) {
    const wsId = refreshGitBtn.getAttribute('data-git-refresh-ws');
    const scope = refreshGitBtn.getAttribute('data-git-scope') || 'all';
    if (wsId) {
      await loadWorkspaceGitStatus(wsId, {
        refreshRemote: true,
        scope,
        force: true,
        silent: false,
      });
    }
    return;
  }
  const toggleDirtyBtn = e.target.closest('[data-git-toggle-dirty]');
  if (toggleDirtyBtn) {
    const key = toggleDirtyBtn.getAttribute('data-git-toggle-dirty');
    if (key) {
      state.wsGitDirtyExpanded[key] = !state.wsGitDirtyExpanded[key];
      if (feState.open && feState.wsId && key.startsWith(`${feState.wsId}:`)) {
        feRenderStatusBanners(feCurrentWorkspace(), feState.treeData);
      }
      if (state.openWsId && key.startsWith(`${state.openWsId}:`)) {
        renderWsDetail({ preserveForm: true });
      }
    }
    return;
  }
  const harvestBtn = e.target.closest('[data-open-harvest-audit]');
  if (harvestBtn) {
    const wsId = harvestBtn.getAttribute('data-open-harvest-audit');
    if (wsId) openHarvestAuditModal(wsId);
    return;
  }
  const harvestActBtn = e.target.closest('[data-harvest-action]');
  if (harvestActBtn) {
    const act = harvestActBtn.getAttribute('data-harvest-action');
    const wsId = state.wsHarvestAuditModalWsId || state.liveConsole?.wsId;
    if (!wsId) return;
    if (act === 'refresh') {
      if (
        state.wsHarvestAuditLoading[wsId] ||
        state.wsHarvestAuditSyncingByWs[wsId] ||
        state.wsHarvestAuditCleaningByWs[wsId]
      ) {
        return;
      }
      delete state.wsHarvestAuditErrorToast[wsId];
      await loadWorkspaceHarvestAudit(wsId, { refresh: true, silent: false });
    } else if (act === 'clean-tmp') {
      if (state.wsHarvestAuditCleaningByWs[wsId] || state.wsHarvestAuditSyncingByWs[wsId]) {
        return;
      }
      delete state.wsHarvestAuditErrorToast[wsId];
      state.wsHarvestAuditCleaningByWs[wsId] = true;
      renderHarvestAuditModal(wsId);
      try {
        await api.cleanWorkspaceTmp(wsId);
        invalidateWsInlineImgCache(wsId, 'tmp');
        invalidateWsHtmlAssetCache(wsId, 'tmp');
        toast('工作区临时目录已清理');
        await loadWorkspaceHarvestAudit(wsId, { refresh: true, silent: false });
        if (feState.open && feState.wsId === wsId && feState.scope === 'tmp') {
          await loadWorkspaceFilesTree({ preservePath: true });
        }
      } catch (err) {
        state.wsHarvestAuditErrorToast[wsId] = err.message || '清理临时目录失败';
        toast(`清理临时目录失败: ${err.message}`, true);
      } finally {
        state.wsHarvestAuditCleaningByWs[wsId] = false;
        if (state.wsHarvestAuditModalWsId === wsId) {
          renderHarvestAuditModal(wsId);
        }
      }
    } else if (act === 'open-drafts') {
      closeModal('harvest-audit-modal');
      if (state.liveConsole?.fullscreen) {
        state.liveConsole.fullscreen = false;
        syncWorkspaceConsoleHeaderMeta();
      }
      const rpt = state.wsHarvestAuditById[wsId];
      const execState = Number(rpt?.awaiting_review_drafts || 0) > 0 ? 'AWAITING_REVIEW' : 'ALL';
      draftsMod?.openDispatchedForWorkspace?.(wsId, { skipLoad: true, execState });
      switchTab('drafts');
    } else if (act === 'sync-delivery') {
      if (state.wsHarvestAuditSyncingByWs[wsId] || state.wsHarvestAuditCleaningByWs[wsId]) {
        return;
      }
      const commitSha = String(document.getElementById('ha-sync-commit-inp')?.value || '').trim();
      const releaseTag = String(document.getElementById('ha-sync-tag-inp')?.value || '').trim();
      if (!commitSha && !releaseTag) {
        state.wsHarvestAuditErrorToast[wsId] = '请至少填写 Commit SHA 或 Release Tag';
        renderHarvestAuditModal(wsId);
        toast('请至少填写 Commit SHA 或 Release Tag', true);
        return;
      }
      delete state.wsHarvestAuditErrorToast[wsId];
      state.wsHarvestAuditDraftInputs[wsId] = { commit: commitSha, tag: releaseTag };
      state.wsHarvestAuditSyncingByWs[wsId] = true;
      renderHarvestAuditModal(wsId);
      try {
        const res = await api.syncWorkspaceDeliveryState(wsId, {
          commit_sha: commitSha || null,
          release_tag: releaseTag || null,
        });
        const cnt = Array.isArray(res?.updated_draft_ids) ? res.updated_draft_ids.length : 0;
        const flushedCnt = Array.isArray(res?.flushed_draft_md_ids) ? res.flushed_draft_md_ids.length : 0;
        if (cnt > 0) {
          delete state.wsHarvestAuditDraftInputs[wsId];
          const bodyEl = document.getElementById('harvest-audit-modal-body');
          const curCommitEl = document.getElementById('ha-sync-commit-inp');
          if (curCommitEl) curCommitEl.value = String(bodyEl?.dataset?.defaultCommit ?? '');
          const curTagEl = document.getElementById('ha-sync-tag-inp');
          if (curTagEl) curTagEl.value = '';
          if (state.wsHarvestAuditModalWsId === wsId) {
            renderHarvestAuditModal(wsId, { preserveInputs: false });
          }
        }
        const msg =
          cnt === 0
            ? '当前工作区无待同步交付记录的已分派草案'
            : res?.deferred_draft_md_flush
              ? `已落库交付状态（${cnt} 份草案）；工作区运行中，将在空闲后自动回刷 DRAFT.md`
              : flushedCnt > 0
                ? `已同步 ${cnt} 份草案交付状态并刷新 ${flushedCnt} 份 DRAFT.md`
                : `已同步 ${cnt} 份草案交付状态（DRAFT.md 已是最新）`;
        toast(msg);
        await loadWorkspaceHarvestAudit(wsId, { refresh: true, silent: false });
      } catch (err) {
        state.wsHarvestAuditErrorToast[wsId] = err.message || '同步交付状态失败';
        toast(`同步交付状态失败: ${err.message}`, true);
      } finally {
        state.wsHarvestAuditSyncingByWs[wsId] = false;
        if (state.wsHarvestAuditModalWsId === wsId) {
          renderHarvestAuditModal(wsId);
        }
      }
    }
    return;
  }
  const openFilesBtn = e.target.closest('[data-git-open-files]');
  if (openFilesBtn) {
    const wsId = openFilesBtn.getAttribute('data-git-open-files');
    const scope = openFilesBtn.getAttribute('data-git-scope') || 'workspace';
    if (wsId) {
      if (state.liveConsole?.fullscreen) {
        state.liveConsole.fullscreen = false;
        syncWorkspaceConsoleHeaderMeta();
      }
      await openWorkspaceFilesView(wsId, { scope });
    }
    return;
  }
});

document.addEventListener('input', e => {
  if (e.target.id === 'ha-sync-commit-inp' || e.target.id === 'ha-sync-tag-inp') {
    const wsId = state.wsHarvestAuditModalWsId;
    if (wsId) {
      const prev = state.wsHarvestAuditDraftInputs[wsId] || {};
      state.wsHarvestAuditDraftInputs[wsId] = {
        commit: e.target.id === 'ha-sync-commit-inp' ? e.target.value : prev.commit,
        tag: e.target.id === 'ha-sync-tag-inp' ? e.target.value : prev.tag,
      };
    }
    return;
  }
  if (e.target.id === 'fe-editor-textarea' && feState.editing) {
    feState.editDraft = e.target.value;
    const badge = document.getElementById('fe-editor-dirty-badge');
    if (badge) {
      const dirty = feState.editDraft !== feState.editOriginal;
      badge.className = `px-2 py-0.5 rounded-full text-[11px] font-semibold ${
        dirty ? 'bg-amber-100 text-amber-900 border border-amber-300' : 'bg-white text-slate-600 border border-slate-200'
      }`;
      badge.textContent = dirty ? '● 未保存更改' : '已与控制面同步';
    }
    const livePreview = document.getElementById('fe-editor-md-live');
    if (livePreview) {
      clearTimeout(feState._editMdDebounceTimer);
      feState._editMdDebounceTimer = setTimeout(() => {
        const mdEl = document.getElementById('fe-editor-md-live');
        if (mdEl && feState.editing) {
          const w = feCurrentWorkspace();
          mdEl.innerHTML = feRenderMarkdownSafe(feState.editDraft, {
            wsId: feState.wsId,
            scope: feState.scope,
            baseDir: feParentDir(feState.editPath || feState.selectedPath),
            workDir: w?.work_dir || feState.wsId,
            activeDataDir: w?.active_data_dir || '',
            source: feEffectiveRequestSource(),
            allowRelativeLinks: true,
          });
          hydrateWorkspaceInlineImages(mdEl);
        }
      }, 120);
    }
    const liveHtmlFrame = document.getElementById('fe-editor-html-live');
    if (liveHtmlFrame) {
      clearTimeout(feState._editHtmlDebounceTimer);
      feState._editHtmlDebounceTimer = setTimeout(() => {
        const frameNow = document.getElementById('fe-editor-html-live');
        if (frameNow && feState.editing) {
          applySandboxedHtmlIframe(frameNow, feState.editDraft, feState.htmlAllowScripts, {
            wsId: feState.wsId,
            scope: feState.scope,
            filePath: feState.editPath || feState.selectedPath,
            source: feEffectiveRequestSource(),
          });
          syncSplitEditorHtmlHint();
        }
      }, 250);
    }
  }
});

document.addEventListener('change', async e => {
  if (e.target.id === 'fe-upload-md-input' && feState.wsId) {
    const rawFiles = Array.from(e.target.files || []);
    e.target.value = '';
    if (!rawFiles.length) return;
    let targetDir = 'docs';
    if (feState.selectedPath) {
      const selMeta = feState.entryMeta[feState.selectedPath];
      if (selMeta?.is_dir && !feIsProtectedPath(feState.selectedPath)) {
        targetDir = feState.selectedPath.replace(/\/+$/, '');
      } else if (feState.selectedPath.includes('/')) {
        const parentDir = feState.selectedPath.slice(0, feState.selectedPath.lastIndexOf('/'));
        if (parentDir && !feIsProtectedPath(parentDir)) {
          targetDir = parentDir;
        }
      }
    }
    const binaryExtRe = /\.(png|jpe?g|gif|webp|bmp|avif|ico|pdf|zip|gz|tar|7z|rar|exe|dll|so|dylib|bin|woff2?|ttf|otf|mp3|mp4|wav|mov)$/i;
    try {
      const upserts = [];
      let totalBatchBytes = 0;
      for (const f of rawFiles) {
        if (f.size > 2 * 1024 * 1024) {
          toast(`文件 ${f.name} 超过 2 MB 在线上传限制`, true);
          return;
        }
        if (binaryExtRe.test(f.name)) {
          toast(`文件 ${f.name} 为二进制格式，不支持作为文本文件上传`, true);
          return;
        }
        totalBatchBytes += f.size;
        if (totalBatchBytes > 3.5 * 1024 * 1024) {
          toast('单次批量上传总大小不可超过 3.5 MB', true);
          return;
        }
        const headBytes = new Uint8Array(await f.slice(0, 8192).arrayBuffer());
        if (headBytes.includes(0)) {
          toast(`文件 ${f.name} 包含二进制内容，不支持作为文本文件上传`, true);
          return;
        }
        upserts.push({ path: `${targetDir}/${f.name}`, content: await f.text() });
      }
      const w = feCurrentWorkspace();
      const resp = await api.batchWorkspaceFiles(feState.wsId, {
        upserts,
        deletes: [],
        base_commit_sha: w?.head_commit_sha || null,
        auto_dispatch: true,
      });
      if (resp.pending_sync && !resp.dispatched) {
        feState.requestedSource = 'git';
      }
      toast(resp.message || `已上传 ${upserts.length} 份文本到 ${targetDir}/`);
      if (Array.isArray(resp.conflicts) && resp.conflicts.length > 0) {
        feOpenConflictModal(resp);
      }
      feState.expanded.add(targetDir);
      delete feState.dirCache[targetDir];
      invalidateWsInlineImgCache(feState.wsId, feState.scope);
      invalidateWsHtmlAssetCache(feState.wsId, feState.scope);
      await refreshData();
      await loadWorkspaceFilesTree({ preservePath: true });
      await loadWorkspaceGitStatus(feState.wsId, { refreshRemote: false, scope: 'all', silent: true });
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }
  if (!feState.open) return;
  if (e.target.id === 'fe-hidden-chk') {
    feState.showHidden = e.target.checked;
    if (feState.showHidden) feState.expanded.add('.taskflow');
    feState.dirCache = {};
    await loadWorkspaceFilesTree({ preservePath: true });
  } else if (e.target.id === 'fe-hide-ignored-chk') {
    feState.hideIgnored = e.target.checked;
    feState.dirCache = {};
    await loadWorkspaceFilesTree({ preservePath: true });
  } else if (e.target.id === 'fe-autorefresh-chk') {
    feState.autoRefresh = Boolean(e.target.checked);
    feSyncAutoRefreshTimer();
  } else if (e.target.id === 'fe-code-wrap-chk') {
    feState.codeWrap = e.target.checked;
    renderWorkspaceFilesView();
  } else if (e.target.id === 'fe-html-scripts-chk') {
    feState.htmlAllowScripts = Boolean(e.target.checked);
    renderWorkspaceFilesView();
  } else if (e.target.id === 'fe-editor-html-scripts-chk') {
    clearTimeout(feState._editHtmlDebounceTimer);
    feState._editHtmlDebounceTimer = null;
    feState.htmlAllowScripts = Boolean(e.target.checked);
    const frameNow = document.getElementById('fe-editor-html-live');
    if (frameNow && feState.editing) {
      applySandboxedHtmlIframe(frameNow, feState.editDraft, feState.htmlAllowScripts, {
        wsId: feState.wsId,
        scope: feState.scope,
        filePath: feState.editPath || feState.selectedPath,
        source: feEffectiveRequestSource(),
      });
    }
    const badgeEl = document.getElementById('fe-editor-html-sandbox-badge');
    if (badgeEl) {
      badgeEl.textContent = `sandbox="${feState.htmlAllowScripts ? 'allow-scripts' : ''}"`;
    }
    syncSplitEditorHtmlHint();
  }
});

function buildSplitEditorHtmlHintContent(draft, baseDir, htmlAllowScripts) {
  const editLocalInfo = inspectHtmlLocalReferences(draft || '', baseDir || '');
  if (!htmlAllowScripts && editLocalInfo.localScripts.length > 0) {
    return {
      className: 'px-3 py-1 border-b border-amber-200 bg-amber-50 text-amber-900 text-[10px]',
      text: `检测到本地脚本（${formatHtmlLocalRefSummary(editLocalInfo.localScripts)}），勾选右侧「沙箱脚本」可内联预览脚本效果。`,
    };
  }
  if (htmlAllowScripts && editLocalInfo.localModules.length > 0) {
    return {
      className: 'px-3 py-1 border-b border-slate-200 bg-slate-50 text-slate-600 text-[10px]',
      text: `已跳过 ES 模块脚本（${formatHtmlLocalRefSummary(editLocalInfo.localModules)}），仅展示静态布局与样式。`,
    };
  }
  return { className: 'hidden', text: '' };
}

function syncSplitEditorHtmlHint() {
  const el = document.getElementById('fe-editor-html-hint');
  if (!el) return;
  const info = buildSplitEditorHtmlHintContent(
    feState.editDraft,
    feParentDir(feState.editPath || feState.selectedPath),
    Boolean(feState.htmlAllowScripts)
  );
  el.className = info.className;
  el.textContent = info.text;
}

document.getElementById('fe-tree-search')?.addEventListener('input', e => {
  feState.search = e.target.value;
  clearTimeout(feState.searchTimer);
  const clearBtn = document.getElementById('fe-search-clear-btn');
  if (clearBtn) clearBtn.classList.toggle('hidden', !feState.search);
  if (!feState.search.trim()) {
    feState.searchResults = null;
    feState.searchTruncated = false;
    feState.searchLoading = false;
    feState.searchSeq++;
    renderWorkspaceFilesView();
    return;
  }
  feState.searchTimer = setTimeout(() => {
    feRunSearch({ renderAfter: true });
  }, 220);
});

document.addEventListener('keydown', e => {
  if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 's' && feState.open && feState.editing) {
    e.preventDefault();
    feSaveEditedFile({ autoDispatch: true });
    return;
  }
  if (e.isComposing || e.keyCode === 229 || e.key !== 'Escape') return;
  const dismissLayers = [
    // Descending z-index stack (reverse DOM order within equal z-index) matching frontend/index.html
    { id: 'confirm-modal', fn: () => closeModal('confirm-modal') },
    { id: 'harvest-audit-modal', fn: () => closeModal('harvest-audit-modal') },
    { id: 'draft-att-preview-modal', fn: () => closeModal('draft-att-preview-modal') },
    { id: 'draft-cleanup-modal', fn: () => closeModal('draft-cleanup-modal') },
    { id: 'draft-followup-modal', fn: () => closeModal('draft-followup-modal') },
    { id: 'draft-complete-modal', fn: () => closeModal('draft-complete-modal') },
    { id: 'draft-reroute-modal', fn: () => closeModal('draft-reroute-modal') },
    {
      id: 'ws-file-preview-modal',
      fn: () => {
        if (qfpState.fullscreen) {
          qfpState.fullscreen = false;
          syncFullscreenBodyLock();
          renderQuickFilePreview();
          return;
        }
        closeModal('ws-file-preview-modal');
      },
    },
    { id: 'draft-dispatch-modal', fn: () => closeModal('draft-dispatch-modal') },
    { id: 'draft-merge-modal', fn: () => closeModal('draft-merge-modal') },
    { id: 'quick-capture-modal', fn: () => closeModal('quick-capture-modal') },
    { id: 'ws-resource-bind-modal', fn: () => closeModal('ws-resource-bind-modal') },
    { id: 'resource-refs-drawer', fn: closeResourceRefsDrawer },
    { id: 'fe-conflict-modal', fn: () => closeModal('fe-conflict-modal') },
    { isOpen: () => Boolean(state.openRowMenuWsId), fn: closeWsRowMenu },
    { id: 'draft-webhook-drawer', fn: () => closeModal('draft-webhook-drawer') },
    { id: 'draft-triage-settings-drawer', fn: () => closeModal('draft-triage-settings-drawer') },
    { id: 'draft-detail-drawer', fn: () => closeModal('draft-detail-drawer') },
    { id: 'credential-rotate-modal', fn: () => closeModal('credential-rotate-modal') },
    { id: 'credential-editor-modal', fn: () => closeModal('credential-editor-modal') },
    { id: 'resource-editor-modal', fn: () => closeModal('resource-editor-modal') },
    { id: 'raw-log-modal', fn: () => closeModal('raw-log-modal') },
    { id: 'md-preview-modal', fn: () => closeModal('md-preview-modal') },
    { id: 'fe-file-op-modal', fn: () => closeModal('fe-file-op-modal') },
    { id: 'patch-workspace-modal', fn: () => closeModal('patch-workspace-modal') },
    { id: 'states-modal', fn: () => closeModal('states-modal') },
    { id: 'migrate-modal', fn: () => closeModal('migrate-modal') },
    { id: 'create-node-modal', fn: () => closeModal('create-node-modal') },
    { id: 'create-workspace-modal', fn: () => closeModal('create-workspace-modal') },
    { id: 'admin-auth-modal', fn: () => closeModal('admin-auth-modal') },
    { id: 'update-jobs-drawer-backdrop', fn: closeUpdateDrawer },
    { id: 'host-drawer-backdrop', fn: closeHostDrawer },
    { id: 'context-drawer-backdrop', fn: closeContextDrawer },
    { id: 'ws-detail-backdrop', fn: closeWsDetail },
    {
      isOpen: () =>
        Boolean(
          state.liveConsole?.open &&
            !document.getElementById('wc-more-menu')?.classList.contains('hidden')
        ),
      fn: () => setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false, { restoreFocus: true }),
    },
    {
      isOpen: () =>
        Boolean(
          state.liveConsole?.open &&
            !document.getElementById('wc-new-session-box')?.classList.contains('hidden')
        ),
      fn: () => {
        const box = document.getElementById('wc-new-session-box');
        const activeInside = Boolean(
          box && typeof document.activeElement !== 'undefined' && box.contains?.(document.activeElement)
        );
        box?.classList.add('hidden');
        renderWorkspaceConsoleControls();
        if (activeInside) {
          document.getElementById('wc-session-select')?.focus?.();
        }
      },
    },
    {
      isOpen: () =>
        Boolean(
          state.liveConsole?.open &&
            !state.liveConsole?.fullscreen &&
            !document.getElementById('wc-ws-manage-menu')?.classList.contains('hidden')
        ),
      fn: () => setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false, { restoreFocus: true }),
    },
  ];
  for (const layer of dismissLayers) {
    if (typeof layer.isOpen === 'function') {
      if (layer.isOpen()) {
        layer.fn();
        return;
      }
      continue;
    }
    const el = document.getElementById(layer.id);
    if (el && !el.classList.contains('hidden')) {
      layer.fn();
      return;
    }
  }
  if (state.liveConsole?.fullscreen) {
    state.liveConsole.fullscreen = false;
    syncWorkspaceConsoleHeaderMeta();
  } else if (typeof feState !== 'undefined' && feState.fullscreen) {
    feState.fullscreen = false;
    renderWorkspaceFilesView();
  }
});
window.addEventListener('resize', () => {
  if (state.openRowMenuWsId) closeWsRowMenu();
});
window.addEventListener('scroll', () => {
  if (state.openRowMenuWsId) closeWsRowMenu();
}, { passive: true });
document.getElementById('workspaces-table-wrap')?.querySelector('.overflow-x-auto')?.addEventListener('scroll', () => {
  if (state.openRowMenuWsId) closeWsRowMenu();
}, { passive: true });

document.getElementById('fe-tree-scroll')?.addEventListener('keydown', async e => {
  if (!feState.flatRows.length) return;
  const idx = feState.flatRows.findIndex(n => n.path === feState.selectedPath);
  if (e.key === 'ArrowDown') {
    e.preventDefault();
    const next = feState.flatRows[Math.min(feState.flatRows.length - 1, idx + 1)];
    if (next) await feSelectPath(next.path, false);
  } else if (e.key === 'ArrowUp') {
    e.preventDefault();
    const prev = feState.flatRows[Math.max(0, idx <= 0 ? 0 : idx - 1)];
    if (prev) await feSelectPath(prev.path, false);
  } else if (e.key === 'ArrowRight') {
    e.preventDefault();
    const cur = feState.flatRows[idx];
    if (cur && cur.isDir) {
      feState.expanded.add(cur.path);
      if (!feState.dirCache[cur.path]) {
        await feLoadDirLevel(cur.path, { append: false, renderAfter: false }).catch(() => null);
      }
      renderWorkspaceFilesView();
    }
  } else if (e.key === 'ArrowLeft') {
    e.preventDefault();
    const curL = feState.flatRows[idx];
    if (curL && curL.isDir && feState.expanded.has(curL.path)) {
      feState.expanded.delete(curL.path);
      renderWorkspaceFilesView();
    } else if (curL && curL.path.includes('/')) {
      await feSelectPath(curL.path.split('/').slice(0, -1).join('/'), false);
    }
  } else if (e.key === 'Enter') {
    e.preventDefault();
    const curE = feState.flatRows[idx];
    if (curE && curE.isDir) {
      if (feState.expanded.has(curE.path)) {
        feState.expanded.delete(curE.path);
      } else {
        feState.expanded.add(curE.path);
        if (!feState.dirCache[curE.path]) {
          await feLoadDirLevel(curE.path, { append: false, renderAfter: false }).catch(() => null);
        }
      }
      renderWorkspaceFilesView();
    }
  }
});

(() => {
  const resizer = document.getElementById('fe-pane-resizer');
  const box = document.getElementById('fe-split-container');
  if (!resizer || !box) return;
  let dragging = false;
  resizer.addEventListener('mousedown', e => {
    e.preventDefault();
    dragging = true;
    resizer.classList.add('dragging');
  });
  window.addEventListener('mousemove', e => {
    if (!dragging) return;
    const rect = box.getBoundingClientRect();
    feState.treeWidth = Math.max(220, Math.min(540, Math.round(e.clientX - rect.left)));
    const tp = document.getElementById('fe-tree-pane');
    if (tp) tp.style.width = `${feState.treeWidth}px`;
  });
  window.addEventListener('mouseup', () => {
    if (dragging) {
      dragging = false;
      resizer.classList.remove('dragging');
    }
  });
})();


// ===========================================================================
// TaskFlow v2.2: Shared Resources, Multi-Credential Vault & Dynamic Mounting
// ===========================================================================

const RES_KIND_META = {
  SERVER: { label: '服务器', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  ENDPOINT: { label: '服务端点', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  KV_CONFIG: { label: '通用配置', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
};

const CRED_KIND_META = {
  PASSWORD: { label: '账号密码', cls: 'bg-amber-50 text-amber-800 border-amber-200' },
  API_TOKEN: { label: 'API Token', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  SSH_KEY: { label: 'SSH 私钥', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  KV_SECRET: { label: '组合秘钥', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const RES_SOURCE_META = {
  DIRECT_RESOURCE: { label: '直接挂载', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  RESOURCE_SELECTOR: { label: '规则命中', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  BASTION_AUTO: { label: '跳板机自动带入', cls: 'bg-amber-50 text-amber-800 border-amber-200' },
};

function parseKeyValLines(raw) {
  const out = {};
  String(raw || '')
    .split(/\r?\n/)
    .forEach(line => {
      const trimmed = line.trim();
      if (!trimmed) return;
      const idx = trimmed.indexOf('=');
      if (idx <= 0) return;
      const k = trimmed.slice(0, idx).trim();
      const v = trimmed.slice(idx + 1).trim();
      if (k) out[k] = v;
    });
  return out;
}

function formatKeyValLines(mapObj) {
  return Object.entries(mapObj || {})
    .map(([k, v]) => `${k}=${v}`)
    .join('\n');
}

function inspectEnvAliasesText(raw) {
  // Backend expects BTreeMap<source_field, target_env_var> (e.g. {"TOKEN": "GH_TOKEN"}),
  // while the UI displays "TARGET_ENV=SOURCE_FIELD" for readability.
  const map = {};
  const invalidParts = [];
  String(raw || '')
    .split(/[,;\n]/)
    .forEach(part => {
      const trimmed = part.trim();
      if (!trimmed) return;
      const idx = trimmed.indexOf('=');
      if (idx <= 0) {
        invalidParts.push(trimmed);
        return;
      }
      const envName = trimmed.slice(0, idx).trim();
      const targetPath = trimmed.slice(idx + 1).trim();
      if (!envName || !targetPath) {
        invalidParts.push(trimmed);
        return;
      }
      map[targetPath] = envName;
    });
  return { map, invalidParts };
}

function parseEnvAliasesText(raw) {
  return inspectEnvAliasesText(raw).map;
}

function formatEnvAliasesText(mapObj) {
  return Object.entries(mapObj || {})
    .map(([fieldSpec, envName]) => `${envName}=${fieldSpec}`)
    .join(', ');
}

function normalizeBindingForRequest(b) {
  return {
    ...(b.binding_id ? { binding_id: b.binding_id } : {}),
    target: b.target,
  };
}

function syncResourcesPrimaryCta(activeSubTab) {
  const isCreds = activeSubTab === 'credentials';
  const createResBtn = document.getElementById('open-create-resource-btn');
  const createCredBtn = document.getElementById('open-create-credential-btn');
  const primaryCls =
    'px-3 py-1.5 rounded-lg bg-slate-900 border border-slate-900 text-white hover:bg-slate-800 font-semibold';
  const secondaryCls =
    'px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-semibold text-slate-700';
  if (createResBtn) createResBtn.className = isCreds ? secondaryCls : primaryCls;
  if (createCredBtn) createCredBtn.className = isCreds ? primaryCls : secondaryCls;
}

function setResourcesSubTab(sub, { updateHash = true } = {}) {
  const next = sub === 'credentials' ? 'credentials' : 'assets';
  state.resourcesSubTab = next;
  document.getElementById('res-subview-assets')?.classList.toggle('hidden', next !== 'assets');
  document.getElementById('res-subview-credentials')?.classList.toggle('hidden', next !== 'credentials');
  document.getElementById('res-toolbar-filter-assets')?.classList.toggle('hidden', next !== 'assets');
  document
    .getElementById('res-toolbar-filter-credentials')
    ?.classList.toggle('hidden', next !== 'credentials');
  document.getElementById('res-subtab-assets')?.classList.toggle('active', next === 'assets');
  document.getElementById('res-subtab-assets')?.classList.toggle('text-slate-600', next !== 'assets');
  document.getElementById('res-subtab-credentials')?.classList.toggle('active', next === 'credentials');
  document.getElementById('res-subtab-credentials')?.classList.toggle('text-slate-600', next !== 'credentials');
  syncResourcesPrimaryCta(next);
  renderResourcesPage();
  if (updateHash && !state._applyingRoute) {
    syncHash();
  }
}

function syncSelectGroupOptions(selectEl, items, currentVal, allLabel = '全部分组') {
  if (!selectEl) return 'all';
  const groups = [...new Set(items.map(x => x.owner_group).filter(Boolean))].sort();
  const options = [`<option value="all">${esc(allLabel)}</option>`].concat(
    groups.map(g => `<option value="${esc(g)}">${esc(g)}</option>`)
  );
  selectEl.innerHTML = options.join('');
  const next = groups.includes(currentVal) ? currentVal : 'all';
  selectEl.value = next;
  return next;
}

function syncCredInputType(el) {
  if (!el) return;
  const v = (el.value || '').trim();
  el.type = v.startsWith('cred:') ? 'text' : 'password';
}

function populateCredentialPickers() {
  const httpCompatCreds = state.credentials.filter(c => c.kind !== 'SSH_KEY');
  const credSig = httpCompatCreds
    .map(c => `${c.credential_id}:${c.name}:${c.kind}:${c.masked_preview || ''}`)
    .join('|');
  let optsHtml = null;
  ['cw-ext-cred-pick', 'cw-pds-cred-pick', 'pm-pds-cred-pick'].forEach(id => {
    const el = document.getElementById(id);
    if (el && el.dataset.credSig !== credSig) {
      if (optsHtml === null) {
        optsHtml = ['<option value="">凭据库...</option>']
          .concat(
            httpCompatCreds.map(
              c =>
                `<option value="${esc(c.credential_id)}">${esc(c.name)} (${esc(c.kind)} · ${esc(c.masked_preview || '')})</option>`
            )
          )
          .join('');
      }
      el.dataset.credSig = credSig;
      const prev = el.value;
      el.innerHTML = optsHtml;
      el.value = prev;
    }
  });
}

function wireCredPicker(pickId, inputId) {
  const inp = document.getElementById(inputId);
  if (inp) {
    syncCredInputType(inp);
    inp.addEventListener('input', () => syncCredInputType(inp));
  }
  document.getElementById(pickId)?.addEventListener('change', e => {
    const credId = e.target.value;
    if (!credId) return;
    if (inp) {
      inp.value = `cred:${credId}`;
      syncCredInputType(inp);
      inp.dispatchEvent(new Event('input', { bubbles: true }));
    }
    e.target.value = '';
  });
}

function renderResourcesPage() {
  const assetsEl = document.getElementById('res-stat-assets');
  const credsEl = document.getElementById('res-stat-creds');
  const wsMountsEl = document.getElementById('res-stat-ws-mounts');
  const credRefsEl = document.getElementById('res-stat-cred-refs');
  if (assetsEl) assetsEl.textContent = String(state.resources.length);
  if (credsEl) credsEl.textContent = String(state.credentials.length);
  if (wsMountsEl) {
    const wsMounts = state.resources.reduce(
      (acc, r) => acc + Number(r.bound_workspace_count || 0),
      0
    );
    wsMountsEl.textContent = String(wsMounts);
  }
  if (credRefsEl) {
    const credRefs = state.credentials.reduce(
      (acc, c) => acc + Number(c.reference_count || 0),
      0
    );
    credRefsEl.textContent = String(credRefs);
  }
  syncResourcesPrimaryCta(state.resourcesSubTab);

  state.resFilters.group = syncSelectGroupOptions(
    document.getElementById('res-filter-group'),
    state.resources,
    state.resFilters.group
  );
  state.credFilters.group = syncSelectGroupOptions(
    document.getElementById('cred-filter-group'),
    state.credentials,
    state.credFilters.group
  );

  if (state.resourcesSubTab === 'credentials') {
    renderCredentialsTable();
  } else {
    renderResourceCards();
  }
}

function renderResourceCards() {
  const grid = document.getElementById('res-assets-grid');
  if (!grid) return;
  const f = state.resFilters;
  const q = f.q.trim().toLowerCase();
  const tag = f.tag.trim().toLowerCase();
  const credById = Object.fromEntries(state.credentials.map(c => [c.credential_id, c]));
  const resById = Object.fromEntries(state.resources.map(r => [r.resource_id, r]));

  const filtered = state.resources.filter(r => {
    const kind = r.spec?.kind || 'KV_CONFIG';
    if (f.kind !== 'all' && kind !== f.kind) return false;
    if (f.group !== 'all' && r.owner_group !== f.group) return false;
    if (tag) {
      const envTag = r.spec?.environment ? `env:${r.spec.environment}` : '';
      const allTags = [...(r.tags || []), ...(envTag ? [envTag] : [])];
      if (!allTags.some(t => t.toLowerCase().includes(tag))) return false;
    }
    if (q) {
      const hay = [
        r.resource_id,
        r.name,
        r.default_alias,
        r.owner_group,
        r.description,
        r.spec?.host,
        r.spec?.endpoint_url,
        r.spec?.environment,
        ...(r.tags || []),
      ]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });

  if (!filtered.length) {
    grid.innerHTML = `
      <div class="col-span-full bg-white rounded-2xl border border-dashed border-slate-300 p-8 text-center text-xs text-slate-500 space-y-2.5">
        <div class="font-semibold text-slate-700">${state.resources.length ? '当前筛选条件下无匹配共享资产' : '尚未添加任何共享资产（服务器 / 服务端点 / 通用配置）'}</div>
        <div class="text-[11px] text-slate-400">单资产支持多用途凭据槽位（<code class="badge-mono">ssh / sudo / api</code> 等）与跳板机链式挂载，并可按分组或标签一键挂载到工作区。</div>
        <div class="flex flex-wrap items-center justify-center gap-2">
          ${state.resources.length ? '<button type="button" data-res-clear-filter="1" class="px-3 py-1.5 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 text-slate-700 font-semibold">清空筛选</button>' : ''}
          <button type="button" data-res-open-create="1" class="px-3 py-1.5 rounded-lg bg-slate-900 text-white font-semibold hover:bg-slate-800">+ 新建共享资产</button>
        </div>
      </div>
    `;
    return;
  }

  grid.innerHTML = filtered
    .map(r => {
      const spec = r.spec || {};
      const km = RES_KIND_META[spec.kind] || RES_KIND_META.KV_CONFIG;
      const slots = Array.isArray(spec.credential_slots) ? spec.credential_slots : [];
      const bastion = spec.bastion_resource_id ? resById[spec.bastion_resource_id] : null;
      const wsCount = Number(r.bound_workspace_count || 0);
      const bastionDepCount = state.resources.filter(
        other => other.resource_id !== r.resource_id && other.spec?.bastion_resource_id === r.resource_id
      ).length;
      const refTotal = wsCount + bastionDepCount;

      let endpointLine = '';
      if (spec.kind === 'SERVER') {
        const hasHost = Boolean((spec.host || '').trim());
        const addr = `${spec.host || '--'}:${spec.port || 22}`;
        endpointLine = `<div class="badge-mono text-[11px] text-slate-800 bg-slate-50 border border-slate-200 rounded-lg px-2.5 py-1.5 flex items-center justify-between gap-2">
          <span class="truncate font-semibold">${esc(addr)}</span>
          ${hasHost ? `<button type="button" data-res-copy="${esc(addr)}" class="res-copy-btn px-1.5 py-0.5 rounded border text-[10px] font-sans font-semibold shrink-0" title="复制主机与端口">复制</button>` : ''}
        </div>`;
      } else if (spec.kind === 'ENDPOINT') {
        const epUrl = spec.endpoint_url || '';
        endpointLine = `<div class="badge-mono text-[11px] text-slate-800 bg-slate-50 border border-slate-200 rounded-lg px-2.5 py-1.5 flex items-center justify-between gap-2">
          <span class="truncate" title="${esc(epUrl)}"><span class="font-semibold text-violet-700">${esc(spec.protocol || 'https')}</span> · ${esc(epUrl || '--')}</span>
          ${epUrl ? `<button type="button" data-res-copy="${esc(epUrl)}" class="res-copy-btn px-1.5 py-0.5 rounded border text-[10px] font-sans font-semibold shrink-0" title="复制端点 URL">复制</button>` : ''}
        </div>`;
      } else {
        const kvKeys = Object.keys(spec.entries || {});
        endpointLine = `<div class="text-[11px] text-slate-600 bg-slate-50 border border-slate-200 rounded-lg px-2.5 py-1.5">
          配置项 (${kvKeys.length})：<span class="badge-mono">${esc(kvKeys.slice(0, 4).join(', ') || '空')}${kvKeys.length > 4 ? ' ...' : ''}</span>
        </div>`;
      }

      const slotsHtml = slots.length
        ? `<div class="space-y-1.5">
             <div class="text-[10px] font-semibold text-slate-500">凭据槽位 (${slots.length})</div>
             ${slots
               .map(sl => {
                 const c = credById[sl.credential_id];
                 const cm = c ? CRED_KIND_META[c.kind] : null;
                 return `<div class="px-2.5 py-1.5 rounded-xl bg-slate-50 border border-slate-200 space-y-0.5">
                   <div class="flex items-center gap-1.5 min-w-0">
                     <span class="badge-mono px-1.5 py-0 rounded bg-indigo-50 border border-indigo-200 text-[10px] font-bold text-indigo-700 shrink-0">${esc(sl.role)}</span>
                     <span class="truncate font-semibold text-slate-700 text-[11px] flex-1">${c ? esc(c.name) : esc(sl.credential_id)}</span>
                     ${cm ? `<span class="px-1.5 py-0 rounded-full border text-[10px] font-semibold shrink-0 ${cm.cls}">${esc(cm.label)}</span>` : ''}
                   </div>
                   <div class="badge-mono text-[10px] text-slate-500 truncate pl-0.5">${esc(c ? c.masked_preview : '凭据缺失')}</div>
                 </div>`;
               })
               .join('')}
           </div>`
        : '';

      const refBtn = `<button type="button" data-res-refs="${esc(r.resource_id)}" class="res-ref-btn ${refTotal > 0 ? 'is-active' : ''}" title="${refTotal > 0 ? `工作区挂载 ${wsCount} · 跳板依赖 ${bastionDepCount}，点击反查详情` : '暂无直接引用或跳板依赖'}">
        ${refTotal > 0 ? `${refTotal} 引用 ↗` : '0 引用'}
      </button>`;

      const delBtn =
        refTotal > 0
          ? `<button type="button" data-res-del="${esc(r.resource_id)}" class="res-del-guarded px-2.5 py-1 rounded-lg border font-medium" title="当前存在引用，点击查看引用明细">🔒 删除</button>`
          : `<button type="button" data-res-del="${esc(r.resource_id)}" class="px-2.5 py-1 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100 font-medium">删除</button>`;

      return `
        <div class="bg-white rounded-2xl border border-slate-200 shadow-sm p-4 flex flex-col justify-between gap-3 text-xs hover:border-indigo-200 hover:shadow-md transition">
          <div class="space-y-2.5">
            <div class="flex items-start justify-between gap-2">
              <div class="min-w-0">
                <div class="flex flex-wrap items-center gap-1.5">
                  <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${km.cls}">${esc(km.label)}</span>
                  <span class="badge-mono px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 text-[10px] font-semibold">${esc(r.default_alias)}</span>
                  <span class="text-[10px] text-slate-400">rev ${r.revision || 1}</span>
                </div>
                <h3 class="text-sm font-bold text-slate-900 mt-1 truncate">${esc(r.name)}</h3>
                <div class="badge-mono text-[10px] text-slate-400 truncate">${esc(r.resource_id)}</div>
              </div>
              ${refBtn}
            </div>
            ${endpointLine}
            ${
              spec.bastion_resource_id
                ? `<div class="text-[11px] text-amber-800 bg-amber-50 border border-amber-200 rounded-lg px-2 py-1 truncate">跳板机：${esc(bastion ? `${bastion.name} (${bastion.default_alias})` : spec.bastion_resource_id)}</div>`
                : ''
            }
            <div class="flex flex-wrap items-center gap-1 text-[10px]">
              <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 font-medium">组: ${esc(r.owner_group || 'default')}</span>
              ${
                spec.environment
                  ? `<span class="badge-mono px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 border border-indigo-200 font-medium">env: ${esc(spec.environment)}</span>`
                  : ''
              }
              ${(r.tags || []).map(t => `<span class="badge-mono px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-800 border border-cyan-200">${esc(t)}</span>`).join('')}
            </div>
            ${slotsHtml}
            ${r.description ? `<p class="text-[11px] text-slate-500 line-clamp-2">${esc(r.description)}</p>` : ''}
          </div>
          <div class="pt-2.5 border-t border-slate-100 flex items-center justify-between gap-2 text-[11px]">
            <span class="text-slate-400">${formatTimeHtml(r.updated_at)}</span>
            <div class="flex items-center gap-1.5">
              <button type="button" data-res-edit="${esc(r.resource_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium">编辑</button>
              ${delBtn}
            </div>
          </div>
        </div>
      `;
    })
    .join('');
}

function renderCredentialsTable() {
  const tbody = document.getElementById('res-creds-tbody');
  if (!tbody) return;
  const f = state.credFilters;
  const q = f.q.trim().toLowerCase();
  const filtered = state.credentials.filter(c => {
    if (f.kind !== 'all' && c.kind !== f.kind) return false;
    if (f.group !== 'all' && c.owner_group !== f.group) return false;
    if (q) {
      const hay = [c.credential_id, c.name, c.owner_group, c.description, ...(c.tags || [])]
        .filter(Boolean)
        .join(' ')
        .toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });

  if (!filtered.length) {
    tbody.innerHTML = `<tr><td colspan="7" class="py-8 text-center text-slate-400">${
      state.credentials.length ? '当前筛选下无匹配凭据' : '尚未录入访问凭据，点击右上角「+ 新增凭据」'
    }</td></tr>`;
    return;
  }

  tbody.innerHTML = filtered
    .map(c => {
      const cm = CRED_KIND_META[c.kind] || { label: c.kind, cls: 'bg-slate-100 text-slate-700 border-slate-200' };
      const hdrHint =
        c.kind === 'API_TOKEN' && (c.header_name || c.scheme)
          ? `<div class="badge-mono text-[10px] text-slate-500 mt-0.5">${esc(c.header_name || 'Authorization')}: ${esc(c.scheme || 'Bearer')}</div>`
          : '';
      return `
        <tr class="border-b border-slate-100 hover:bg-slate-50/70">
          <td class="py-2.5 px-4">
            <div class="font-bold text-slate-900">${esc(c.name)}</div>
            <div class="badge-mono text-[10px] text-slate-400">${esc(c.credential_id)}</div>
          </td>
          <td class="py-2.5 px-3">
            <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${cm.cls}">${esc(cm.label)}</span>
            ${hdrHint}
          </td>
          <td class="py-2.5 px-3">
            <span class="badge-mono px-2 py-0.5 rounded bg-slate-100 border border-slate-200 text-slate-700 text-[11px]">${esc(c.masked_preview || '****')}</span>
          </td>
          <td class="py-2.5 px-3">
            <div class="flex flex-wrap gap-1 text-[10px]">
              <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700">${esc(c.owner_group || 'default')}</span>
              ${(c.tags || []).map(t => `<span class="badge-mono px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-800 border border-cyan-200">${esc(t)}</span>`).join('')}
            </div>
          </td>
          <td class="py-2.5 px-3 text-[11px] text-slate-600">
            <span class="badge-mono font-semibold">rev ${c.revision || 1}</span>
            <div class="text-[10px] text-slate-400">${c.rotated_at ? `轮换于 ${esc(formatTime(c.rotated_at))}` : esc(formatTime(c.updated_at))}</div>
          </td>
          <td class="py-2.5 px-3">
            <button type="button" data-cred-refs="${esc(c.credential_id)}" class="res-ref-btn ${Number(c.reference_count || 0) > 0 ? 'is-active' : ''}" title="${Number(c.reference_count || 0) > 0 ? '点击反查引用中的资产、工作区与 Git/PDS' : '当前无引用'}">
              ${Number(c.reference_count || 0) > 0 ? `${Number(c.reference_count || 0)} 引用 ↗` : '0 引用'}
            </button>
          </td>
          <td class="py-2.5 px-4 text-right whitespace-nowrap space-x-1">
            <button type="button" data-cred-rotate="${esc(c.credential_id)}" class="px-2 py-1 rounded-lg border border-amber-200 bg-amber-50 text-amber-800 hover:bg-amber-100 font-semibold">轮换</button>
            <button type="button" data-cred-edit="${esc(c.credential_id)}" class="px-2 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50">编辑</button>
            ${
              Number(c.reference_count || 0) > 0
                ? `<button type="button" data-cred-del="${esc(c.credential_id)}" class="res-del-guarded px-2 py-1 rounded-lg border font-medium" title="当前被 ${Number(c.reference_count || 0)} 处引用，点击查看引用明细">🔒 删除</button>`
                : `<button type="button" data-cred-del="${esc(c.credential_id)}" class="px-2 py-1 rounded-lg border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100">删除</button>`
            }
          </td>
        </tr>
      `;
    })
    .join('');
}

function summarizeBindingInputs(bindings) {
  const list = Array.isArray(bindings) ? bindings : [];
  if (!list.length) return '暂未配置共享资产或独立凭据';
  let sel = 0;
  let dirRes = 0;
  let dirCred = 0;
  list.forEach(b => {
    const mode = b?.target?.mode;
    if (mode === 'RESOURCE_SELECTOR') sel++;
    else if (mode === 'DIRECT_RESOURCE') dirRes++;
    else if (mode === 'DIRECT_CREDENTIAL') dirCred++;
  });
  return `已配置：${sel} 条分组/标签规则 · ${dirRes} 项直接资产 · ${dirCred} 份独立凭据`;
}

function renderCwResSummary() {
  const el = document.getElementById('cw-res-summary');
  if (el) el.textContent = summarizeBindingInputs(state.cwResourceBindings);
}

async function renderPatchResSummary(wsId) {
  const el = document.getElementById('pm-res-summary');
  if (!el || !wsId) return;
  try {
    const view = await api.getWorkspaceResources(wsId);
    state.wsResourcesById[wsId] = view;
    if (state.patchWsId !== wsId) return;
    const total =
      (view.servers?.length || 0) +
      (view.endpoints?.length || 0) +
      (view.kv_configs?.length || 0);
    el.innerHTML = `${esc(summarizeBindingInputs(view.bindings))}（实际生效 ${total} 项资产，${view.credentials?.length || 0} 份独立凭据，${view.env_vars?.length || 0} 个环境变量${
      view.pending_sync ? ' · <strong class="text-amber-700">待同步</strong>' : ''
    }）`;
  } catch (_) {
    if (el) el.textContent = '无法加载挂载信息';
  }
}

function syncWorkspaceResourceDigestsInState(wsId, view) {
  if (!wsId || !view) return;
  const bundleDigest = view.resource_bundle_digest ?? null;
  const syncedDigest = view.node_synced_resource_digest ?? null;
  const patchWs = ws => {
    if (!ws || ws.workspace_id !== wsId) return;
    ws.resource_bundle_digest = bundleDigest;
    ws.node_synced_resource_digest = syncedDigest;
  };
  patchWs(state.wsDetail?.workspace);
  patchWs(state.liveConsole?.detail?.workspace);
  (state.workspaces || []).forEach(patchWs);
  (state.allWorkspaces || []).forEach(patchWs);
}

function renderWorkspaceConsolePendingBanner() {
  const banner = document.getElementById('wc-res-pending-banner');
  const txt = document.getElementById('wc-res-pending-text');
  if (!banner) return;
  const wsId = state.liveConsole?.wsId;
  const w = getConsoleWorkspace();
  const cached = wsId ? state.wsResourcesById[wsId] : null;
  const isPending = cached
    ? Boolean(cached.pending_sync)
    : Boolean(
        w?.assigned_node_id &&
          (w.resource_bundle_digest || null) !== (w.node_synced_resource_digest || null)
      );
  banner.classList.toggle('hidden', !isPending);
  if (isPending && txt) {
    txt.textContent = '检测到共享资产或凭据更新（当前会话未被中断），将在下一执行项启动前自动同步或点击立即同步。';
  }
}

async function triggerWorkspaceResourcesSync(wsId, { force = false } = {}) {
  try {
    const view = await api.syncWorkspaceResources(wsId, { force });
    state.wsResourcesById[wsId] = view;
    syncWorkspaceResourceDigestsInState(wsId, view);
    const totalRes =
      (view.servers?.length || 0) +
      (view.endpoints?.length || 0) +
      (view.kv_configs?.length || 0);
    toast(
      `已下发节点同步（${totalRes} 项资产，${view.credentials?.length || 0} 份凭据，${view.env_vars?.length || 0} 个环境变量）`
    );
    if (state.openWsId === wsId) renderWsDetail({ preserveForm: true });
    if (state.patchWsId === wsId) renderPatchResSummary(wsId);
    if (state.liveConsole?.wsId === wsId) renderWorkspaceConsolePendingBanner();
    await refreshData();
  } catch (err) {
    if (
      err.status === 409 &&
      !force &&
      /ACTIVE|AWAITING_INPUT|force=true/i.test(err.message || '')
    ) {
      openConfirm({
        title: '确认在运行中立即同步资源？',
        sub: `工作区 ${wsId}`,
        message: '工作区当前处于 ACTIVE / AWAITING_INPUT 状态。强制同步将刷新运行目录的凭据文件，且当前任务结束后的新会话将加载最新配置。是否强制同步？',
        target: wsId,
        confirmText: '强制立即同步',
        danger: true,
        onConfirm: () => triggerWorkspaceResourcesSync(wsId, { force: true }),
      });
      return;
    }
    toast(err.message, true);
  }
}

function renderWsDetailResourcesSection(w, view, pending) {
  const servers = view?.servers || [];
  const endpoints = view?.endpoints || [];
  const creds = view?.credentials || [];
  const kvs = view?.kv_configs || [];
  const envVars = view?.env_vars || [];
  const bindings = view?.bindings || [];
  const totalMounted = servers.length + endpoints.length + creds.length + kvs.length;

  const sourceBadge = mode => {
    const m = RES_SOURCE_META[mode] || RES_SOURCE_META.DIRECT_RESOURCE;
    return `<span class="px-1.5 py-0.5 rounded border text-[10px] ${m.cls}">${esc(m.label)}</span>`;
  };

  const mountedItemsHtml =
    totalMounted > 0
      ? `
        <div class="flex flex-wrap gap-1.5">
          ${servers
            .map(
              s => `<span class="inline-flex items-center gap-1 px-2 py-1 rounded-lg border border-slate-200 bg-slate-50 text-[11px]">
                <span class="font-semibold text-sky-700">SRV</span>
                <span class="badge-mono font-bold">${esc(s.alias)}</span>
                <span class="text-slate-500">${esc(s.host)}:${esc(s.port)}</span>
                ${sourceBadge(s.source_mode)}
              </span>`
            )
            .join('')}
          ${endpoints
            .map(
              ep => `<span class="inline-flex items-center gap-1 px-2 py-1 rounded-lg border border-slate-200 bg-slate-50 text-[11px]">
                <span class="font-semibold text-violet-700">EP</span>
                <span class="badge-mono font-bold">${esc(ep.alias)}</span>
                <span class="text-slate-500">${esc(ep.protocol)}</span>
                ${sourceBadge(ep.source_mode)}
              </span>`
            )
            .join('')}
          ${creds
            .map(
              c => `<span class="inline-flex items-center gap-1 px-2 py-1 rounded-lg border border-indigo-200 bg-indigo-50/60 text-[11px]">
                <span class="font-semibold text-indigo-700">CRED</span>
                <span class="badge-mono font-bold">${esc(c.alias)}</span>
                <span class="text-slate-500">${esc(c.masked_preview || c.kind)}</span>
              </span>`
            )
            .join('')}
          ${kvs
            .map(
              k => `<span class="inline-flex items-center gap-1 px-2 py-1 rounded-lg border border-slate-200 bg-slate-50 text-[11px]">
                <span class="font-semibold text-slate-700">KV</span>
                <span class="badge-mono font-bold">${esc(k.alias)}</span>
                ${sourceBadge(k.source_mode)}
              </span>`
            )
            .join('')}
        </div>
      `
      : '<div class="text-[11px] text-slate-400">当前工作区未挂载任何共享资产或独立凭据，点击右上角「配置挂载」可按组/标签一键导入或单独挂载。</div>';

  const tab = state.wsResPreviewTab || 'cheat';
  const sshSample = servers.length
    ? `ssh -F "$TASKFLOW_SSH_CONFIG" ${servers[0].alias}`
    : '';
  const tabBodyHtml =
    tab === 'json'
      ? `
        <div class="space-y-1.5">
          <div class="flex items-center justify-between text-[11px] text-slate-500">
            <span>路径：<code class="font-mono">$TASKFLOW_RESOURCES_FILE</code>（非敏感目录索引，敏感明文隔离不展示）</span>
            <button type="button" data-action="copy-text" data-copy="${esc(JSON.stringify(view?.resources_json_preview || {}, null, 2))}" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-50 text-slate-700">复制 JSON</button>
          </div>
          <pre class="bg-slate-900 text-slate-100 p-3 rounded-xl font-mono text-[11px] overflow-x-auto max-h-56">${esc(JSON.stringify(view?.resources_json_preview || {}, null, 2))}</pre>
        </div>
      `
      : tab === 'ssh'
        ? `
          <div class="space-y-1.5">
            <div class="flex items-center justify-between text-[11px] text-slate-500">
              <span>路径：<code class="font-mono">$TASKFLOW_SSH_CONFIG</code>（自动包含 ProxyJump 跳板链路）</span>
              ${view?.ssh_config_preview ? `<button type="button" data-action="copy-text" data-copy="${esc(view.ssh_config_preview)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-50 text-slate-700">复制 SSH Config</button>` : ''}
            </div>
            <pre class="bg-slate-900 text-slate-100 p-3 rounded-xl font-mono text-[11px] overflow-x-auto max-h-56">${esc(view?.ssh_config_preview || '# 当前未挂载带 SSH 凭据的服务器资产')}</pre>
          </div>
        `
        : `
          <div class="space-y-2">
            ${
              sshSample
                ? `<div class="flex items-center justify-between gap-2 px-2.5 py-1.5 rounded-lg bg-slate-900 text-slate-100 font-mono text-[11px]">
                     <span class="truncate">$ ${esc(sshSample)}</span>
                     <button type="button" data-action="copy-text" data-copy="${esc(sshSample)}" class="px-2 py-0.5 rounded bg-slate-800 hover:bg-slate-700 text-slate-200 shrink-0">复制</button>
                   </div>`
                : ''
            }
            ${
              envVars.length
                ? `<div class="grid grid-cols-1 sm:grid-cols-2 gap-1.5 max-h-52 overflow-y-auto pr-1">
                    ${envVars
                      .map(
                        ev => `<div class="flex items-center justify-between gap-1.5 px-2 py-1 rounded-lg border border-slate-200 bg-slate-50 text-[11px]">
                          <div class="min-w-0 truncate">
                            <span class="badge-mono font-semibold text-slate-800">${ev.sensitive ? '🔒 ' : ''}${esc(ev.name)}</span>
                            <span class="text-[10px] text-slate-400 ml-1">${esc(ev.source_alias)}</span>
                          </div>
                          <button type="button" data-action="copy-text" data-copy="$${esc(ev.name)}" class="px-1.5 py-0.5 rounded border border-slate-200 bg-white hover:bg-slate-100 text-[10px] shrink-0">复制引用</button>
                        </div>`
                      )
                      .join('')}
                  </div>`
                : '<div class="text-[11px] text-slate-400">暂无注入环境变量</div>'
            }
          </div>
        `;

  return `
    <div class="rounded-xl border border-slate-200 overflow-hidden">
      <div class="px-3.5 py-2 bg-slate-50 flex flex-wrap items-center justify-between gap-2">
        <button type="button" id="wd-res-toggle" class="flex items-center gap-2 text-left font-semibold text-slate-700">
          <span>${state.wdResOpen ? '▾' : '▸'} 已挂载共享资产与环境变量速查（${totalMounted} 项 · ${envVars.length} 个变量）</span>
          ${pending ? '<span class="px-2 py-0.5 rounded-full bg-amber-100 text-amber-800 border border-amber-300 text-[10px] font-semibold">待同步</span>' : ''}
        </button>
        <div class="flex items-center gap-1.5 text-[11px]">
          ${w.assigned_node_id ? `<button type="button" data-action="ws-res-sync" data-ws-id="${esc(w.workspace_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 font-medium text-slate-700">同步到节点</button>` : ''}
          <button type="button" data-action="ws-res-bind" data-ws-id="${esc(w.workspace_id)}" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 font-semibold">配置挂载</button>
        </div>
      </div>
      <div class="${state.wdResOpen ? '' : 'hidden'} p-3 border-t border-slate-200 bg-white space-y-3">
        ${
          bindings.length
            ? `<div class="text-[11px] text-slate-500">${esc(summarizeBindingInputs(bindings))}</div>`
            : ''
        }
        ${mountedItemsHtml}
        ${
          view?.conflicts?.length
            ? `<div class="p-2 rounded-lg border border-rose-200 bg-rose-50 text-rose-800 text-[11px]">${view.conflicts.map(c => esc(c.message)).join('<br>')}</div>`
            : ''
        }
        <div class="pt-2 border-t border-slate-100 space-y-2">
          <div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5 text-[11px]">
            <button type="button" data-ws-res-tab="cheat" class="ws-res-code-tab ${tab === 'cheat' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">环境变量速查</button>
            <button type="button" data-ws-res-tab="json" class="ws-res-code-tab ${tab === 'json' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">resources.json</button>
            <button type="button" data-ws-res-tab="ssh" class="ws-res-code-tab ${tab === 'ssh' ? 'active' : 'text-slate-600'} px-2.5 py-1 rounded-md font-semibold">ssh_config</button>
          </div>
          ${tabBodyHtml}
        </div>
      </div>
    </div>
  `;
}

// ---------------------------------------------------------------------------
// Resource & Credential Editors + Delete Guards + References Drawer
// ---------------------------------------------------------------------------

function appendSlotRow(listEl, slot = {}) {
  if (!listEl) return;
  const row = document.createElement('div');
  row.className = 're-slot-row grid grid-cols-1 sm:grid-cols-12 gap-2 items-center p-2 rounded-lg border border-slate-200 bg-white';
  const credOpts = ['<option value="">选择凭据 *</option>']
    .concat(
      state.credentials.map(
        c =>
          `<option value="${esc(c.credential_id)}" ${slot.credential_id === c.credential_id ? 'selected' : ''}>${esc(c.name)} (${esc(c.kind)} · ${esc(c.masked_preview || '')})</option>`
      )
    )
    .join('');
  row.innerHTML = `
    <input type="text" class="re-slot-role sm:col-span-3 px-2 py-1.5 border border-slate-200 rounded-lg font-mono" value="${esc(slot.role || '')}" placeholder="用途角色，如 ssh / sudo" />
    <select class="re-slot-cred sm:col-span-5 px-2 py-1.5 border border-slate-200 rounded-lg bg-white">${credOpts}</select>
    <input type="text" class="re-slot-note sm:col-span-3 px-2 py-1.5 border border-slate-200 rounded-lg" value="${esc(slot.note || '')}" placeholder="备注（可选）" />
    <button type="button" class="re-slot-del sm:col-span-1 px-2 py-1.5 rounded-lg border border-rose-200 text-rose-600 hover:bg-rose-50 font-bold">×</button>
  `;
  row.querySelector('.re-slot-del')?.addEventListener('click', () => row.remove());
  listEl.appendChild(row);
}

function readSlotRows(listEl) {
  if (!listEl) return [];
  const slots = [];
  listEl.querySelectorAll('.re-slot-row').forEach(row => {
    const role = row.querySelector('.re-slot-role')?.value.trim() || '';
    const credential_id = row.querySelector('.re-slot-cred')?.value.trim() || '';
    const note = row.querySelector('.re-slot-note')?.value.trim() || '';
    if (role || credential_id) {
      slots.push({ role, credential_id, note });
    }
  });
  return slots;
}

function appendKvRow(listEl, key = '', val = '', secret = false) {
  if (!listEl) return;
  const row = document.createElement('div');
  row.className = 'kv-pair-row grid grid-cols-12 gap-2 items-center';
  row.innerHTML = `
    <input type="text" class="kv-pair-key col-span-5 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" value="${esc(key)}" placeholder="键名，如 API_KEY" />
    <input type="${secret ? 'password' : 'text'}" class="kv-pair-val col-span-6 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" value="${esc(val)}" placeholder="${secret ? '输入密文值' : '配置值'}" />
    <button type="button" class="kv-pair-del col-span-1 px-2 py-1.5 rounded-lg border border-rose-200 bg-white text-rose-600 hover:bg-rose-50 font-bold">×</button>
  `;
  row.querySelector('.kv-pair-del')?.addEventListener('click', () => row.remove());
  listEl.appendChild(row);
}

function readKvRows(listEl) {
  const entries = {};
  if (!listEl) return entries;
  listEl.querySelectorAll('.kv-pair-row').forEach(row => {
    const k = row.querySelector('.kv-pair-key')?.value.trim() || '';
    const v = row.querySelector('.kv-pair-val')?.value ?? '';
    if (!k && String(v).trim() !== '') {
      throw new Error('存在已填值但缺少键名的配置项，请补全键名或删除该行');
    }
    if (k) {
      if (Object.prototype.hasOwnProperty.call(entries, k)) {
        throw new Error(`配置键名重复：${k}`);
      }
      entries[k] = String(v);
    }
  });
  return entries;
}

function syncResourceEditorKindPanels() {
  const kind = document.getElementById('re-kind')?.value || 'SERVER';
  document.getElementById('re-spec-server')?.classList.toggle('hidden', kind !== 'SERVER');
  document.getElementById('re-spec-endpoint')?.classList.toggle('hidden', kind !== 'ENDPOINT');
  document.getElementById('re-spec-kv')?.classList.toggle('hidden', kind !== 'KV_CONFIG');
}

function openResourceEditor(resId = null) {
  const res = resId ? state.resources.find(r => r.resource_id === resId) : null;
  document.getElementById('re-id').value = res?.resource_id || '';
  document.getElementById('re-title').textContent = res ? `编辑共享资产 · ${res.name}` : '新建共享资产';
  const kindEl = document.getElementById('re-kind');
  const kind = res?.spec?.kind || 'SERVER';
  kindEl.value = kind;
  kindEl.disabled = Boolean(res);
  document.getElementById('re-name').value = res?.name || '';
  document.getElementById('re-alias').value = res?.default_alias || '';
  document.getElementById('re-group').value = res?.owner_group || 'default';
  document.getElementById('re-tags').value = (res?.tags || []).join(', ');
  document.getElementById('re-desc').value = res?.description || '';

  const bastionSel = document.getElementById('re-srv-bastion');
  if (bastionSel) {
    const servers = state.resources.filter(r => r.spec?.kind === 'SERVER' && r.resource_id !== res?.resource_id);
    bastionSel.innerHTML = ['<option value="">不通过跳板机直连</option>']
      .concat(servers.map(s => `<option value="${esc(s.resource_id)}">${esc(s.name)} (${esc(s.spec?.host || s.default_alias)})</option>`))
      .join('');
    bastionSel.value = res?.spec?.bastion_resource_id || '';
  }

  document.getElementById('re-srv-host').value = res?.spec?.kind === 'SERVER' ? res.spec.host || '' : '';
  document.getElementById('re-srv-port').value = res?.spec?.kind === 'SERVER' ? String(res.spec.port || 22) : '22';
  document.getElementById('re-srv-os').value = res?.spec?.kind === 'SERVER' ? res.spec.os_family || '' : '';
  document.getElementById('re-srv-env').value = res?.spec?.kind === 'SERVER' ? res.spec.environment || '' : '';
  document.getElementById('re-srv-extra').value = res?.spec?.kind === 'SERVER' ? formatKeyValLines(res.spec.extra_meta) : '';
  const srvSlots = document.getElementById('re-srv-slots-list');
  if (srvSlots) {
    srvSlots.innerHTML = '';
    const list = res?.spec?.kind === 'SERVER' ? res.spec.credential_slots || [] : [];
    list.forEach(sl => appendSlotRow(srvSlots, sl));
  }

  const protoSel = document.getElementById('re-ep-protocol');
  if (protoSel) {
    protoSel.querySelectorAll('option[data-custom-proto="1"]').forEach(o => o.remove());
    const protoVal = res?.spec?.kind === 'ENDPOINT' ? res.spec.protocol || 'https' : 'https';
    if (![...protoSel.options].some(o => o.value === protoVal)) {
      const opt = document.createElement('option');
      opt.value = protoVal;
      opt.textContent = protoVal;
      opt.dataset.customProto = '1';
      protoSel.appendChild(opt);
    }
    protoSel.value = protoVal;
  }
  document.getElementById('re-ep-url').value = res?.spec?.kind === 'ENDPOINT' ? res.spec.endpoint_url || '' : '';
  document.getElementById('re-ep-env').value = res?.spec?.kind === 'ENDPOINT' ? res.spec.environment || '' : '';
  document.getElementById('re-ep-headers').value = res?.spec?.kind === 'ENDPOINT' ? formatKeyValLines(res.spec.extra_meta) : '';
  const epSlots = document.getElementById('re-ep-slots-list');
  if (epSlots) {
    epSlots.innerHTML = '';
    const list = res?.spec?.kind === 'ENDPOINT' ? res.spec.credential_slots || [] : [];
    list.forEach(sl => appendSlotRow(epSlots, sl));
  }

  const kvList = document.getElementById('re-kv-rows');
  if (kvList) {
    kvList.innerHTML = '';
    const entries = res?.spec?.kind === 'KV_CONFIG' ? Object.entries(res.spec.entries || {}) : [];
    if (entries.length) {
      entries.forEach(([k, v]) => appendKvRow(kvList, k, v, false));
    } else {
      appendKvRow(kvList, '', '', false);
    }
  }

  syncResourceEditorKindPanels();
  openModal('resource-editor-modal');
}

function syncSecretKindPanels(prefix, kind) {
  document.getElementById(`${prefix}-sec-password`)?.classList.toggle('hidden', kind !== 'PASSWORD');
  document.getElementById(`${prefix}-sec-token`)?.classList.toggle('hidden', kind !== 'API_TOKEN');
  document.getElementById(`${prefix}-sec-ssh`)?.classList.toggle('hidden', kind !== 'SSH_KEY');
  document.getElementById(`${prefix}-sec-kv`)?.classList.toggle('hidden', kind !== 'KV_SECRET');
}

function resetSecretInputs(prefix) {
  const clearIds = [
    `${prefix}-pwd-user`,
    `${prefix}-pwd-pass`,
    `${prefix}-tok-val`,
    `${prefix}-tok-endpoint`,
    `${prefix}-ssh-user`,
    `${prefix}-ssh-key`,
    `${prefix}-ssh-passphrase`,
  ];
  clearIds.forEach(id => {
    const el = document.getElementById(id);
    if (el) el.value = '';
  });
  const scheme = document.getElementById(`${prefix}-tok-scheme`);
  if (scheme) {
    scheme.querySelectorAll('option[data-custom-scheme="1"]').forEach(o => o.remove());
    scheme.value = 'Bearer';
  }
  const hdr = document.getElementById(`${prefix}-tok-header`);
  if (hdr) hdr.value = 'Authorization';
  const kvBox = document.getElementById(prefix === 'ce' ? 'ce-kv-secret-rows' : 'cr-kv-rows');
  if (kvBox) {
    kvBox.innerHTML = '';
    appendKvRow(kvBox, '', '', true);
  }
}

function buildSecretPayloadFromPrefix(prefix, kind) {
  if (kind === 'PASSWORD') {
    const username = document.getElementById(`${prefix}-pwd-user`)?.value.trim() || '';
    const password = document.getElementById(`${prefix}-pwd-pass`)?.value || '';
    if (!username || !password) throw new Error('请填写用户名和密码');
    return { kind: 'PASSWORD', username, password };
  }
  if (kind === 'API_TOKEN') {
    const token = document.getElementById(`${prefix}-tok-val`)?.value.trim() || '';
    const scheme = document.getElementById(`${prefix}-tok-scheme`)?.value.trim() || 'Bearer';
    const header_name = document.getElementById(`${prefix}-tok-header`)?.value.trim() || 'Authorization';
    const epHint = document.getElementById(`${prefix}-tok-endpoint`)?.value.trim() || '';
    if (!token) throw new Error('请填写 API Token 密文');
    return {
      kind: 'API_TOKEN',
      token,
      scheme,
      header_name,
      ...(epHint ? { endpoint_hint: epHint } : {}),
    };
  }
  if (kind === 'SSH_KEY') {
    const username = document.getElementById(`${prefix}-ssh-user`)?.value.trim() || '';
    const private_key = document.getElementById(`${prefix}-ssh-key`)?.value.trim() || '';
    const passphrase = document.getElementById(`${prefix}-ssh-passphrase`)?.value || '';
    if (!username || !private_key) throw new Error('请填写 SSH 登录用户名和私钥 PEM 内容');
    return {
      kind: 'SSH_KEY',
      username,
      private_key,
      ...(passphrase ? { passphrase } : {}),
    };
  }
  const kvBox = document.getElementById(prefix === 'ce' ? 'ce-kv-secret-rows' : 'cr-kv-rows');
  const entries = readKvRows(kvBox);
  if (!Object.keys(entries).length || Object.values(entries).some(v => !v)) {
    throw new Error('请至少填写一个完整的秘钥键值对（键与值均不能为空）');
  }
  return { kind: 'KV_SECRET', entries };
}

function openCredentialEditor(credId = null) {
  const cred = credId ? state.credentials.find(c => c.credential_id === credId) : null;
  document.getElementById('ce-id').value = cred?.credential_id || '';
  document.getElementById('ce-title').textContent = cred ? `编辑凭据元数据 · ${cred.name}` : '录入新访问凭据';
  const kindEl = document.getElementById('ce-kind');
  const kind = cred?.kind || 'PASSWORD';
  kindEl.value = kind;
  kindEl.disabled = Boolean(cred);
  document.getElementById('ce-name').value = cred?.name || '';
  document.getElementById('ce-group').value = cred?.owner_group || 'default';
  document.getElementById('ce-tags').value = (cred?.tags || []).join(', ');
  document.getElementById('ce-desc').value = cred?.description || '';
  document.getElementById('ce-edit-hint')?.classList.toggle('hidden', !cred);
  document.getElementById('ce-secret-wrap')?.classList.toggle('hidden', Boolean(cred));
  resetSecretInputs('ce');
  if (!cred) {
    syncSecretKindPanels('ce', kind);
  }
  openModal('credential-editor-modal');
}

function openCredentialRotateModal(credId) {
  const cred = state.credentials.find(c => c.credential_id === credId);
  if (!cred) return;
  document.getElementById('cr-id').value = cred.credential_id;
  document.getElementById('cr-kind').value = cred.kind;
  document.getElementById('cr-title').textContent = `轮换凭据密文 · ${cred.name}`;
  document.getElementById('cr-sub').textContent = `${cred.credential_id} · 当前摘要 ${cred.masked_preview} · rev ${cred.revision || 1}`;
  resetSecretInputs('cr');
  if (cred.kind === 'API_TOKEN') {
    const schSel = document.getElementById('cr-tok-scheme');
    if (schSel && cred.scheme) {
      schSel.querySelectorAll('option[data-custom-scheme="1"]').forEach(o => o.remove());
      if (![...schSel.options].some(o => o.value === cred.scheme)) {
        const opt = document.createElement('option');
        opt.value = cred.scheme;
        opt.textContent = cred.scheme;
        opt.dataset.customScheme = '1';
        schSel.appendChild(opt);
      }
      schSel.value = cred.scheme;
    }
    const hdrEl = document.getElementById('cr-tok-header');
    if (hdrEl && cred.header_name) hdrEl.value = cred.header_name;
  }
  syncSecretKindPanels('cr', cred.kind);
  openModal('credential-rotate-modal');
}

function closeResourceRefsDrawer() {
  closeModal('resource-refs-drawer');
}

async function openReferencesDrawer(type, id, conflictNotice = '', prefetchedResp = null) {
  try {
    const isCred = type === 'credential';
    const resp =
      prefetchedResp ||
      (isCred ? await api.getCredentialReferences(id) : await api.getResourceReferences(id));
    const titleEl = document.getElementById('rref-title');
    const subEl = document.getElementById('rref-sub');
    const hintEl = document.getElementById('rref-delete-hint');
    const assetsWrap = document.getElementById('rref-assets-wrap');
    const assetsList = document.getElementById('rref-assets-list');
    const wsList = document.getElementById('rref-workspaces-list');

    const obj = isCred
      ? state.credentials.find(c => c.credential_id === id)
      : state.resources.find(r => r.resource_id === id);
    if (titleEl) titleEl.textContent = `引用关系排查 · ${obj?.name || id}`;
    if (subEl) {
      subEl.textContent = isCred
        ? `${id} · 共 ${resp.reference_count || 0} 处直接引用`
        : `${id} · 直接引用 ${resp.direct_reference_count || 0} · 规则命中 ${resp.selector_match_count || 0}`;
    }
    if (hintEl) {
      hintEl.classList.toggle('hidden', !conflictNotice);
      hintEl.textContent = conflictNotice || '';
    }

    const refs = resp.references || [];
    const assetRefs = refs.filter(r => r.target_kind === 'SHARED_RESOURCE');
    const otherRefs = refs.filter(r => r.target_kind !== 'SHARED_RESOURCE');

    if (assetsWrap && assetsList) {
      assetsWrap.classList.toggle('hidden', assetRefs.length === 0);
      assetsList.innerHTML = assetRefs
        .map(
          r => `<div class="p-2.5 rounded-xl border border-slate-200 bg-slate-50 flex items-center justify-between gap-2">
            <div class="min-w-0">
              <div class="font-semibold text-slate-900 truncate">${esc(r.target_name)}</div>
              <div class="badge-mono text-[10px] text-slate-500">${esc(r.target_id)} · ${esc(r.detail || '')}</div>
            </div>
            <button type="button" data-rref-edit-res="${esc(r.target_id)}" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-100 text-[11px] font-medium shrink-0">查看资产</button>
          </div>`
        )
        .join('');
    }

    if (wsList) {
      wsList.innerHTML = otherRefs.length
        ? otherRefs
            .map(r => {
              const isWs = r.target_kind.startsWith('WORKSPACE');
              const jumpAttr = isWs
                ? `data-rref-open-ws="${esc(r.target_id)}"`
                : `data-rref-edit-res="${esc(r.target_id)}"`;
              return `<div class="p-2.5 rounded-xl border border-slate-200 bg-slate-50 flex items-center justify-between gap-2">
                <div class="min-w-0">
                  <div class="flex items-center gap-1.5">
                    <span class="px-1.5 py-0.5 rounded bg-white border border-slate-200 text-[10px] font-mono">${esc(r.target_kind)}</span>
                    <span class="font-semibold text-slate-900 truncate">${esc(r.target_name)}</span>
                  </div>
                  <div class="badge-mono text-[10px] text-slate-500 mt-0.5 truncate">${esc(r.target_id)}${r.detail ? ` · ${esc(r.detail)}` : ''}</div>
                </div>
                <button type="button" ${jumpAttr} class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 text-[11px] font-semibold shrink-0">${isWs ? '打开工作区' : '查看资产'}</button>
              </div>`;
            })
            .join('')
        : '<div class="p-4 text-center text-slate-400 border border-dashed border-slate-200 rounded-xl">暂无工作区或跳板依赖引用，可安全删除或调整</div>';
    }

    openModal('resource-refs-drawer');
  } catch (err) {
    toast(err.message, true);
  }
}

async function handleDeleteResource(resId) {
  if (state._deletePrecheckBusy) return;
  const res = state.resources.find(r => r.resource_id === resId);
  const bastionDepCount = state.resources.filter(
    other => other.resource_id !== resId && other.spec?.bastion_resource_id === resId
  ).length;
  const refTotal = Number(res?.bound_workspace_count || 0) + bastionDepCount;
  let selectorOnly = false;
  if (refTotal > 0) {
    state._deletePrecheckBusy = true;
    try {
      const refs = await api.getResourceReferences(resId);
      if (Number(refs.direct_reference_count || 0) > 0) {
        toast('资产存在直接引用或被用作跳板机，请先解除引用', true);
        await openReferencesDrawer(
          'resource',
          resId,
          `当前存在 ${refs.direct_reference_count} 处直接引用或跳板依赖，请先解除引用后再删除`,
          refs
        );
        return;
      }
      selectorOnly = Number(refs.selector_match_count || 0) > 0;
    } catch (_) {
      // Fall back to standard delete confirmation & backend 409 handling if pre-check fails.
    } finally {
      state._deletePrecheckBusy = false;
    }
  }
  openConfirm({
    title: '确认删除共享资产',
    sub: selectorOnly
      ? '当前仅通过标签/分组规则匹配工作区，删除后将自动触发受影响工作区重新同步'
      : '如存在工作区直接挂载或作为其他服务器跳板机将被拒绝',
    message: `确认删除共享资产「${res?.name || resId}」？`,
    target: resId,
    confirmText: '确认删除',
    danger: true,
    onConfirm: async () => {
      try {
        const resp = await api.deleteResource(resId);
        toast(
          resp?.dispatched_count || resp?.pending_sync_count
            ? `已删除资产，已自动同步 ${resp.dispatched_count} 个工作区，${resp.pending_sync_count} 个待同步`
            : `已删除共享资产 ${resId}`
        );
        await refreshData();
      } catch (err) {
        if (err.status === 409) {
          toast('资产仍被直接引用或用作跳板机，请先解除引用', true);
          await openReferencesDrawer('resource', resId, err.message);
        } else {
          toast(err.message, true);
        }
      }
    },
  });
}

async function handleDeleteCredential(credId) {
  if (state._deletePrecheckBusy) return;
  const cred = state.credentials.find(c => c.credential_id === credId);
  if (Number(cred?.reference_count || 0) > 0) {
    state._deletePrecheckBusy = true;
    try {
      const refs = await api.getCredentialReferences(credId);
      if (Number(refs.reference_count || 0) > 0) {
        toast('该凭据仍在被引用，请先解绑引用后再删除', true);
        await openReferencesDrawer(
          'credential',
          credId,
          `当前存在 ${refs.reference_count} 处资产槽位、工作区或 Git/PDS 引用，请先解除引用后再删除`,
          refs
        );
        return;
      }
      if (cred) cred.reference_count = 0;
    } catch (_) {
      // Fall back to standard delete confirmation & backend 409 handling if pre-check fails.
    } finally {
      state._deletePrecheckBusy = false;
    }
  }
  openConfirm({
    title: '确认删除凭据',
    sub: '删除前会校验资产槽位、工作区及 Git/PDS 引用保护',
    message: `确认从凭据保险库删除「${cred?.name || credId}」？此操作不可恢复。`,
    target: credId,
    confirmText: '确认删除',
    danger: true,
    onConfirm: async () => {
      try {
        await api.deleteCredential(credId);
        toast(`已删除凭据 ${credId}`);
        await refreshData();
      } catch (err) {
        if (err.status === 409) {
          toast('该凭据仍在被引用，请先解绑引用后再删除', true);
          await openReferencesDrawer('credential', credId, err.message);
        } else {
          toast(err.message, true);
        }
      }
    },
  });
}

// ---------------------------------------------------------------------------
// Workspace Resource & Multi-Credential Binding Modal
// ---------------------------------------------------------------------------

let _wrbPreviewTimer = null;
let _wrbPreviewSeq = 0;

function switchWrbTab(tab) {
  const next = tab === 'direct' ? 'direct' : 'selector';
  state.bindModalCtx.tab = next;
  if (next === 'selector') {
    renderWrbSelectors();
  }
  document.getElementById('wrb-panel-selector')?.classList.toggle('hidden', next !== 'selector');
  document.getElementById('wrb-panel-direct')?.classList.toggle('hidden', next !== 'direct');
  document.getElementById('wrb-tab-selector')?.classList.toggle('active', next === 'selector');
  document.getElementById('wrb-tab-selector')?.classList.toggle('text-slate-600', next !== 'selector');
  document.getElementById('wrb-tab-direct')?.classList.toggle('active', next === 'direct');
  document.getElementById('wrb-tab-direct')?.classList.toggle('text-slate-600', next !== 'direct');
}

function renderWrbSelectors() {
  const listEl = document.getElementById('wrb-sel-list');
  if (!listEl) return;
  const rules = state.bindModalCtx.bindings
    .map((b, idx) => ({ b, idx }))
    .filter(x => x.b?.target?.mode === 'RESOURCE_SELECTOR');
  if (!rules.length) {
    listEl.innerHTML = '<div class="p-3 rounded-xl border border-dashed border-slate-200 text-center text-slate-400 text-[11px]">尚未添加分组/标签动态挂载规则（可在上方选择条件添加，或在「逐项选择」中手动挂载）</div>';
    return;
  }
  listEl.innerHTML = rules
    .map(({ b, idx }) => {
      const t = b.target;
      const parts = [];
      parts.push(`分组: ${t.owner_group || '全部'}`);
      if (t.required_tags?.length) parts.push(`标签(AND): ${t.required_tags.join(', ')}`);
      if (t.kinds?.length) parts.push(`类型: ${t.kinds.join('/')}`);
      if (t.alias_prefix) parts.push(`前缀: ${t.alias_prefix}`);
      return `
        <div class="px-3 py-2 rounded-xl border border-cyan-200 bg-cyan-50/50 flex flex-wrap items-center justify-between gap-2 text-[11px]">
          <div class="flex flex-wrap items-center gap-1.5">
            <span class="px-1.5 py-0.5 rounded bg-cyan-600 text-white font-semibold text-[10px]">动态规则</span>
            <span class="font-mono text-slate-800">${esc(parts.join(' · '))}</span>
          </div>
          <button type="button" data-wrb-del-idx="${idx}" class="px-2 py-0.5 rounded border border-rose-200 bg-white text-rose-600 hover:bg-rose-50 font-medium">移除</button>
        </div>
      `;
    })
    .join('');
}

function renderWrbDirectLists() {
  const resList = document.getElementById('wrb-dir-res-list');
  const credList = document.getElementById('wrb-dir-cred-list');
  const resQ = (document.getElementById('wrb-dir-res-q')?.value || '').trim().toLowerCase();
  const credQ = (document.getElementById('wrb-dir-cred-q')?.value || '').trim().toLowerCase();
  const bindings = state.bindModalCtx.bindings;

  if (resList) {
    const items = state.resources.filter(r => {
      if (!resQ) return true;
      return `${r.name} ${r.default_alias} ${r.owner_group} ${(r.tags || []).join(' ')}`.toLowerCase().includes(resQ);
    });
    resList.innerHTML = items.length
      ? items
          .map(r => {
            const idx = bindings.findIndex(
              b => b?.target?.mode === 'DIRECT_RESOURCE' && b.target.resource_id === r.resource_id
            );
            const checked = idx >= 0;
            const t = checked ? bindings[idx].target : null;
            const km = RES_KIND_META[r.spec?.kind] || RES_KIND_META.KV_CONFIG;
            const envPh =
              r.spec?.kind === 'KV_CONFIG'
                ? '环境变量别名：VAR=CONFIG_KEY'
                : '环境变量别名：VAR=role.field';
            return `
              <div class="p-2 rounded-xl border ${checked ? 'border-indigo-300 bg-indigo-50/40' : 'border-slate-200 bg-white'} space-y-1.5 text-[11px]">
                <label class="flex items-start gap-2 cursor-pointer">
                  <input type="checkbox" class="wrb-dir-res-cb mt-0.5 rounded border-slate-300" data-res-id="${esc(r.resource_id)}" ${checked ? 'checked' : ''} />
                  <div class="min-w-0 flex-1">
                    <div class="flex flex-wrap items-center gap-1.5">
                      <span class="px-1.5 py-0.5 rounded border text-[10px] ${km.cls}">${esc(km.label)}</span>
                      <span class="font-bold text-slate-900">${esc(r.name)}</span>
                      <span class="badge-mono text-[10px] text-slate-500">${esc(r.default_alias)}</span>
                    </div>
                  </div>
                </label>
                ${
                  checked
                    ? `<div class="pl-5 grid grid-cols-1 sm:grid-cols-2 gap-1.5">
                        <input type="text" data-wrb-res-alias="${idx}" value="${esc(t.alias_override || '')}" placeholder="别名覆盖（可选，默认 ${esc(r.default_alias)}）" class="wrb-res-alias-inp px-2 py-1 border border-slate-200 rounded bg-white font-mono text-[11px]" />
                        <input type="text" data-wrb-res-env="${idx}" value="${esc(formatEnvAliasesText(t.env_aliases))}" placeholder="${envPh}" class="wrb-res-env-inp px-2 py-1 border border-slate-200 rounded bg-white font-mono text-[11px]" />
                      </div>`
                    : ''
                }
              </div>
            `;
          })
          .join('')
      : '<div class="text-center text-slate-400 py-4">无匹配共享资产</div>';
  }

  if (credList) {
    const items = state.credentials.filter(c => {
      if (!credQ) return true;
      return `${c.name} ${c.credential_id} ${c.owner_group} ${(c.tags || []).join(' ')}`.toLowerCase().includes(credQ);
    });
    credList.innerHTML = items.length
      ? items
          .map(c => {
            const idx = bindings.findIndex(
              b => b?.target?.mode === 'DIRECT_CREDENTIAL' && b.target.credential_id === c.credential_id
            );
            const checked = idx >= 0;
            const t = checked ? bindings[idx].target : null;
            const cm = CRED_KIND_META[c.kind] || { label: c.kind, cls: 'bg-slate-100 text-slate-700 border-slate-200' };
            const credEnvPh =
              c.kind === 'PASSWORD'
                ? '映射：MY_USER=USERNAME, MY_PASS=PASSWORD'
                : c.kind === 'SSH_KEY'
                  ? '映射：MY_KEY=KEY_FILE'
                  : c.kind === 'KV_SECRET'
                    ? '映射：MY_VAR=KEY_NAME'
                    : '映射：GH_TOKEN=TOKEN';
            return `
              <div class="p-2 rounded-xl border ${checked ? 'border-indigo-300 bg-indigo-50/40' : 'border-slate-200 bg-white'} space-y-1.5 text-[11px]">
                <label class="flex items-start gap-2 cursor-pointer">
                  <input type="checkbox" class="wrb-dir-cred-cb mt-0.5 rounded border-slate-300" data-cred-id="${esc(c.credential_id)}" ${checked ? 'checked' : ''} />
                  <div class="min-w-0 flex-1">
                    <div class="flex flex-wrap items-center gap-1.5">
                      <span class="px-1.5 py-0.5 rounded border text-[10px] ${cm.cls}">${esc(cm.label)}</span>
                      <span class="font-bold text-slate-900">${esc(c.name)}</span>
                      <span class="badge-mono text-[10px] text-slate-500">${esc(c.masked_preview || '')}</span>
                    </div>
                  </div>
                </label>
                ${
                  checked
                    ? `<div class="pl-5 grid grid-cols-1 sm:grid-cols-2 gap-1.5">
                        <input type="text" data-wrb-cred-alias="${idx}" value="${esc(t.alias || '')}" placeholder="工作区别名 *（如 cloudflare）" class="wrb-cred-alias-inp px-2 py-1 border border-slate-200 rounded bg-white font-mono text-[11px]" />
                        <input type="text" data-wrb-cred-env="${idx}" value="${esc(formatEnvAliasesText(t.env_aliases))}" placeholder="${credEnvPh}" class="wrb-cred-env-inp px-2 py-1 border border-slate-200 rounded bg-white font-mono text-[11px]" />
                      </div>`
                    : ''
                }
              </div>
            `;
          })
          .join('')
      : '<div class="text-center text-slate-400 py-4">无匹配独立凭据</div>';
  }
}

async function refreshBindModalPreviewNow() {
  const seq = ++_wrbPreviewSeq;
  const ctx = state.bindModalCtx;
  const statsEl = document.getElementById('wrb-preview-stats');
  const errEl = document.getElementById('wrb-preview-error');
  const bodyEl = document.getElementById('wrb-preview-body');
  const saveBtn = document.getElementById('wrb-save-btn');
  const targetWsId = ctx.mode === 'workspace' && ctx.wsId ? ctx.wsId : '_draft';
  const invalidSyntax = ctx.bindings.flatMap(b => b._invalidEnvAliases || []);
  try {
    const view = await api.previewWorkspaceResources(
      targetWsId,
      ctx.bindings.map(normalizeBindingForRequest)
    );
    if (seq !== _wrbPreviewSeq) return;
    ctx.preview = view;
    ctx.error = invalidSyntax.length
      ? `环境变量别名格式错误（需为 ENV_VAR=FIELD）：${invalidSyntax.join(', ')}`
      : null;
    const conflicts = [...(view.conflicts || [])];
    if (invalidSyntax.length) {
      conflicts.unshift({
        kind: 'INVALID_ENV_ALIAS_SYNTAX',
        message: `环境变量别名格式错误（应为 TARGET_ENV=SOURCE_FIELD）：${invalidSyntax.join(', ')}`,
      });
    }
    const totalRes =
      (view.servers?.length || 0) +
      (view.endpoints?.length || 0) +
      (view.kv_configs?.length || 0);
    if (statsEl) {
      statsEl.textContent = `命中 ${totalRes} 项资产 · ${view.credentials?.length || 0} 份独立凭据 · ${view.env_vars?.length || 0} 个环境变量`;
    }
    if (errEl) {
      errEl.classList.toggle('hidden', conflicts.length === 0);
      errEl.innerHTML = conflicts.map(c => `<div>• ${esc(c.message)}</div>`).join('');
    }
    if (saveBtn) saveBtn.disabled = conflicts.length > 0;
    if (bodyEl) {
      const pills = [];
      (view.servers || []).forEach(s => {
        pills.push(`<span class="px-2 py-0.5 rounded-lg border border-slate-200 bg-white">${esc(s.alias)} (${esc(s.host)}) · ${esc((RES_SOURCE_META[s.source_mode] || {}).label || s.source_mode)}</span>`);
      });
      (view.endpoints || []).forEach(ep => {
        pills.push(`<span class="px-2 py-0.5 rounded-lg border border-slate-200 bg-white">${esc(ep.alias)} (${esc(ep.protocol)})</span>`);
      });
      (view.credentials || []).forEach(c => {
        pills.push(`<span class="px-2 py-0.5 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-800">${esc(c.alias)} · ${esc(c.masked_preview)}</span>`);
      });
      (view.kv_configs || []).forEach(k => {
        pills.push(`<span class="px-2 py-0.5 rounded-lg border border-slate-200 bg-white">${esc(k.alias)} (KV)</span>`);
      });
      bodyEl.innerHTML = pills.length
        ? `<div class="flex flex-wrap gap-1.5">${pills.join('')}</div>${
            view.env_vars?.length
              ? `<div class="mt-2 pt-2 border-t border-slate-200 text-[10px] text-slate-500">注入环境变量：<span class="badge-mono text-slate-700">${esc(view.env_vars.map(e => e.name).slice(0, 14).join(', '))}${view.env_vars.length > 14 ? ` ...(+${view.env_vars.length - 14})` : ''}</span></div>`
              : ''
          }`
        : '<span class="text-slate-400">当前配置未命中任何资产或凭据（保存后将清空挂载）</span>';
    }
  } catch (err) {
    if (seq !== _wrbPreviewSeq) return;
    ctx.error = err.message;
    if (errEl) {
      errEl.classList.remove('hidden');
      errEl.textContent = err.message;
    }
    if (saveBtn) saveBtn.disabled = true;
  }
}

function scheduleBindModalPreview() {
  clearTimeout(_wrbPreviewTimer);
  _wrbPreviewTimer = setTimeout(() => {
    _wrbPreviewTimer = null;
    refreshBindModalPreviewNow();
  }, 200);
}

async function openWsResourceBindModal({ mode = 'workspace', wsId = null } = {}) {
  let initialBindings = [];
  if (mode === 'draft') {
    initialBindings = JSON.parse(JSON.stringify(state.cwResourceBindings || []));
  } else if (wsId) {
    try {
      const view = await api.getWorkspaceResources(wsId);
      state.wsResourcesById[wsId] = view;
      initialBindings = (view.bindings || []).map(b => ({
        binding_id: b.binding_id,
        target: JSON.parse(JSON.stringify(b.target)),
      }));
    } catch (err) {
      toast(err.message, true);
      return;
    }
  }

  state.bindModalCtx = {
    mode,
    wsId,
    bindings: initialBindings,
    preview: null,
    error: null,
    tab: 'selector',
  };

  const titleEl = document.getElementById('wrb-title');
  const badgeEl = document.getElementById('wrb-mode-badge');
  if (titleEl) {
    titleEl.textContent = mode === 'draft' ? '配置新建工作区的共享资产与凭据' : `配置工作区共享资产与多凭据挂载 · ${wsId}`;
  }
  if (badgeEl) {
    badgeEl.textContent = mode === 'draft' ? '创建前预配置' : wsId;
  }

  syncSelectGroupOptions(
    document.getElementById('wrb-sel-group'),
    state.resources,
    'all',
    '全部分组'
  );
  const selGrp = document.getElementById('wrb-sel-group');
  if (selGrp) selGrp.value = 'all';
  document.getElementById('wrb-sel-tags').value = '';
  document.getElementById('wrb-sel-prefix').value = '';
  const dirResQ = document.getElementById('wrb-dir-res-q');
  if (dirResQ) dirResQ.value = '';
  const dirCredQ = document.getElementById('wrb-dir-cred-q');
  if (dirCredQ) dirCredQ.value = '';
  document.querySelectorAll('.wrb-sel-kind-cb').forEach(cb => {
    cb.checked = false;
  });

  switchWrbTab('selector');
  renderWrbSelectors();
  renderWrbDirectLists();
  const saveBtn = document.getElementById('wrb-save-btn');
  if (saveBtn) saveBtn.disabled = true;
  openModal('ws-resource-bind-modal');
  await refreshBindModalPreviewNow();
}

// Event Listeners for v2.2 Shared Resources & Credentials
document.getElementById('res-subtab-assets')?.addEventListener('click', () => setResourcesSubTab('assets'));
document.getElementById('res-subtab-credentials')?.addEventListener('click', () => setResourcesSubTab('credentials'));
document.getElementById('open-create-resource-btn')?.addEventListener('click', () => openResourceEditor());
document.getElementById('open-create-credential-btn')?.addEventListener('click', () => openCredentialEditor());

document.querySelectorAll('.res-kind-pill').forEach(btn => {
  btn.addEventListener('click', () => {
    state.resFilters.kind = btn.dataset.kind || 'all';
    document.querySelectorAll('.res-kind-pill').forEach(p => {
      const act = p.dataset.kind === state.resFilters.kind;
      p.classList.toggle('active', act);
      p.classList.toggle('text-slate-600', !act);
    });
    renderResourceCards();
  });
});
document.getElementById('res-filter-group')?.addEventListener('change', e => {
  state.resFilters.group = e.target.value || 'all';
  renderResourceCards();
});
document.getElementById('res-filter-tag')?.addEventListener('input', e => {
  state.resFilters.tag = e.target.value || '';
  renderResourceCards();
});
document.getElementById('res-filter-q')?.addEventListener('input', e => {
  state.resFilters.q = e.target.value || '';
  renderResourceCards();
});
document.getElementById('res-filter-reset')?.addEventListener('click', () => {
  state.resFilters = { kind: 'all', group: 'all', tag: '', q: '' };
  document.querySelectorAll('.res-kind-pill').forEach(p => {
    p.classList.toggle('active', p.dataset.kind === 'all');
    p.classList.toggle('text-slate-600', p.dataset.kind !== 'all');
  });
  const grp = document.getElementById('res-filter-group');
  if (grp) grp.value = 'all';
  const tag = document.getElementById('res-filter-tag');
  if (tag) tag.value = '';
  const q = document.getElementById('res-filter-q');
  if (q) q.value = '';
  renderResourceCards();
});

document.querySelectorAll('.cred-kind-pill').forEach(btn => {
  btn.addEventListener('click', () => {
    state.credFilters.kind = btn.dataset.kind || 'all';
    document.querySelectorAll('.cred-kind-pill').forEach(p => {
      const act = p.dataset.kind === state.credFilters.kind;
      p.classList.toggle('active', act);
      p.classList.toggle('text-slate-600', !act);
    });
    renderCredentialsTable();
  });
});
document.getElementById('cred-filter-group')?.addEventListener('change', e => {
  state.credFilters.group = e.target.value || 'all';
  renderCredentialsTable();
});
document.getElementById('cred-filter-q')?.addEventListener('input', e => {
  state.credFilters.q = e.target.value || '';
  renderCredentialsTable();
});
document.getElementById('cred-filter-reset')?.addEventListener('click', () => {
  state.credFilters = { kind: 'all', group: 'all', q: '' };
  document.querySelectorAll('.cred-kind-pill').forEach(p => {
    p.classList.toggle('active', p.dataset.kind === 'all');
    p.classList.toggle('text-slate-600', p.dataset.kind !== 'all');
  });
  const grp = document.getElementById('cred-filter-group');
  if (grp) grp.value = 'all';
  const q = document.getElementById('cred-filter-q');
  if (q) q.value = '';
  renderCredentialsTable();
});

function setResourcesHelpOpen(open) {
  const wrap = document.getElementById('res-help-wrap');
  const btn = document.getElementById('res-help-btn');
  if (wrap) wrap.classList.toggle('open', open);
  if (btn) btn.setAttribute('aria-expanded', open ? 'true' : 'false');
}

document.getElementById('res-help-btn')?.addEventListener('click', e => {
  e.stopPropagation();
  const isOpen = document.getElementById('res-help-wrap')?.classList.contains('open');
  setResourcesHelpOpen(!isOpen);
});
document.addEventListener('click', e => {
  const helpWrap = document.getElementById('res-help-wrap');
  if (helpWrap && !helpWrap.contains(e.target)) {
    setResourcesHelpOpen(false);
  }
});
document.addEventListener('keydown', e => {
  if (e.key === 'Escape') {
    setResourcesHelpOpen(false);
  }
});

document.getElementById('res-assets-grid')?.addEventListener('click', async e => {
  const clearFilterBtn = e.target.closest('[data-res-clear-filter]');
  if (clearFilterBtn) {
    document.getElementById('res-filter-reset')?.click();
    return;
  }
  const copyBtn = e.target.closest('[data-res-copy]');
  if (copyBtn) {
    const val = copyBtn.dataset.resCopy || '';
    if (!val) return;
    try {
      await copyTextWithFallback(val);
      if (copyBtn._resetTimer) clearTimeout(copyBtn._resetTimer);
      copyBtn.textContent = '已复制';
      copyBtn.classList.add('copied');
      copyBtn._resetTimer = setTimeout(() => {
        copyBtn._resetTimer = null;
        if (!copyBtn.isConnected) return;
        copyBtn.textContent = '复制';
        copyBtn.classList.remove('copied');
      }, 1500);
      toast(`已复制：${val}`);
    } catch (_) {
      toast('复制失败，请手动选中复制', true);
    }
    return;
  }
  const openCreate = e.target.closest('[data-res-open-create]');
  if (openCreate) return openResourceEditor();
  const refs = e.target.closest('[data-res-refs]');
  if (refs) return openReferencesDrawer('resource', refs.dataset.resRefs);
  const edit = e.target.closest('[data-res-edit]');
  if (edit) return openResourceEditor(edit.dataset.resEdit);
  const del = e.target.closest('[data-res-del]');
  if (del) return handleDeleteResource(del.dataset.resDel);
});

document.getElementById('res-creds-tbody')?.addEventListener('click', async e => {
  const rot = e.target.closest('[data-cred-rotate]');
  if (rot) return openCredentialRotateModal(rot.dataset.credRotate);
  const refs = e.target.closest('[data-cred-refs]');
  if (refs) return openReferencesDrawer('credential', refs.dataset.credRefs);
  const edit = e.target.closest('[data-cred-edit]');
  if (edit) return openCredentialEditor(edit.dataset.credEdit);
  const del = e.target.closest('[data-cred-del]');
  if (del) return handleDeleteCredential(del.dataset.credDel);
});

document.getElementById('re-kind')?.addEventListener('change', syncResourceEditorKindPanels);
document.getElementById('re-srv-add-slot-btn')?.addEventListener('click', () => {
  appendSlotRow(document.getElementById('re-srv-slots-list'));
});
document.getElementById('re-ep-add-slot-btn')?.addEventListener('click', () => {
  appendSlotRow(document.getElementById('re-ep-slots-list'));
});
document.getElementById('re-kv-add-row-btn')?.addEventListener('click', () => {
  appendKvRow(document.getElementById('re-kv-rows'), '', '', false);
});

document.getElementById('resource-editor-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const id = document.getElementById('re-id')?.value.trim() || '';
  const kind = document.getElementById('re-kind')?.value || 'SERVER';
  const name = document.getElementById('re-name')?.value.trim() || '';
  const default_alias = document.getElementById('re-alias')?.value.trim() || '';
  const owner_group = document.getElementById('re-group')?.value.trim() || 'default';
  const tags = splitCsv(document.getElementById('re-tags')?.value);
  const description = document.getElementById('re-desc')?.value.trim() || '';

  if (!name || !default_alias) {
    toast('请填写资产名称与默认别名', true);
    return;
  }

  let spec;
  try {
    const existingRes = id ? state.resources.find(r => r.resource_id === id) : null;
    if (kind === 'SERVER') {
      const host = document.getElementById('re-srv-host')?.value.trim() || '';
      if (!host) {
        toast('请填写服务器主机或 IP', true);
        return;
      }
      const port = Number(document.getElementById('re-srv-port')?.value || 22);
      if (!Number.isFinite(port) || port < 1 || port > 65535) {
        toast('SSH 端口需在 1 ~ 65535 之间', true);
        return;
      }
      const bastion = document.getElementById('re-srv-bastion')?.value.trim() || '';
      const os_family = document.getElementById('re-srv-os')?.value.trim() || '';
      const environment = document.getElementById('re-srv-env')?.value.trim() || '';
      const existingArch =
        existingRes?.spec?.kind === 'SERVER' ? existingRes.spec.arch : undefined;
      const slots = readSlotRows(document.getElementById('re-srv-slots-list'));
      if (slots.some(s => !s.role || !s.credential_id)) {
        toast('每个凭据槽位均需填写用途角色并选择凭据', true);
        return;
      }
      spec = {
        kind: 'SERVER',
        host,
        port: Math.floor(port),
        ...(os_family ? { os_family } : {}),
        ...(existingArch ? { arch: existingArch } : {}),
        ...(environment ? { environment } : {}),
        ...(bastion ? { bastion_resource_id: bastion } : {}),
        credential_slots: slots,
        extra_meta: parseKeyValLines(document.getElementById('re-srv-extra')?.value),
      };
    } else if (kind === 'ENDPOINT') {
      const protocol = document.getElementById('re-ep-protocol')?.value.trim() || 'https';
      const endpoint_url = document.getElementById('re-ep-url')?.value.trim() || '';
      if (!endpoint_url) {
        toast('请填写服务端点访问地址 URL', true);
        return;
      }
      const environment = document.getElementById('re-ep-env')?.value.trim() || '';
      const slots = readSlotRows(document.getElementById('re-ep-slots-list'));
      if (slots.some(s => !s.role || !s.credential_id)) {
        toast('每个凭据槽位均需填写用途角色并选择凭据', true);
        return;
      }
      spec = {
        kind: 'ENDPOINT',
        protocol,
        endpoint_url,
        ...(environment ? { environment } : {}),
        credential_slots: slots,
        extra_meta: parseKeyValLines(document.getElementById('re-ep-headers')?.value),
      };
    } else {
      const entries = readKvRows(document.getElementById('re-kv-rows'));
      spec = { kind: 'KV_CONFIG', entries };
    }

    const submitBtn = document.getElementById('re-submit-btn');
    if (submitBtn) submitBtn.disabled = true;
    try {
      if (id) {
        const resp = await api.patchResource(id, {
          name,
          default_alias,
          owner_group,
          tags,
          description,
          spec,
        });
        toast(
          resp.dispatched_count || resp.pending_sync_count
            ? `已更新资产 ${name}（已自动同步 ${resp.dispatched_count} 个工作区，${resp.pending_sync_count} 个待同步）`
            : `已更新共享资产 ${name}`
        );
      } else {
        const resp = await api.createResource({
          name,
          default_alias,
          owner_group,
          tags,
          description,
          spec,
        });
        toast(
          resp?.dispatched_count || resp?.pending_sync_count
            ? `已创建共享资产 ${name}（已自动同步 ${resp.dispatched_count || 0} 个工作区，${resp.pending_sync_count || 0} 个待同步）`
            : `已创建共享资产 ${name}`
        );
      }
      closeModal('resource-editor-modal');
      await refreshData();
    } finally {
      if (submitBtn) submitBtn.disabled = false;
    }
  } catch (err) {
    toast(err.message, true);
  }
});

document.getElementById('ce-kind')?.addEventListener('change', e => {
  syncSecretKindPanels('ce', e.target.value);
});
document.getElementById('ce-kv-secret-add-btn')?.addEventListener('click', () => {
  appendKvRow(document.getElementById('ce-kv-secret-rows'), '', '', true);
});
document.getElementById('cr-kv-add-btn')?.addEventListener('click', () => {
  appendKvRow(document.getElementById('cr-kv-rows'), '', '', true);
});

document.getElementById('credential-editor-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const id = document.getElementById('ce-id')?.value.trim() || '';
  const kind = document.getElementById('ce-kind')?.value || 'PASSWORD';
  const name = document.getElementById('ce-name')?.value.trim() || '';
  const owner_group = document.getElementById('ce-group')?.value.trim() || 'default';
  const tags = splitCsv(document.getElementById('ce-tags')?.value);
  const description = document.getElementById('ce-desc')?.value.trim() || '';

  if (!name) {
    toast('请填写凭据名称', true);
    return;
  }

  const submitBtn = document.getElementById('ce-submit-btn');
  if (submitBtn) submitBtn.disabled = true;
  try {
    if (id) {
      await api.patchCredential(id, { name, owner_group, tags, description });
      toast(`已更新凭据 ${name} 元数据`);
    } else {
      const payload = buildSecretPayloadFromPrefix('ce', kind);
      await api.createCredential({ name, owner_group, tags, description, payload });
      toast(`已加密保存凭据 ${name}`);
    }
    closeModal('credential-editor-modal');
    await refreshData();
  } catch (err) {
    toast(err.message, true);
  } finally {
    if (submitBtn) submitBtn.disabled = false;
  }
});

document.getElementById('credential-rotate-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const id = document.getElementById('cr-id')?.value.trim() || '';
  const kind = document.getElementById('cr-kind')?.value || 'PASSWORD';
  if (!id) return;
  const submitBtn = document.getElementById('cr-submit-btn');
  if (submitBtn) submitBtn.disabled = true;
  try {
    const payload = buildSecretPayloadFromPrefix('cr', kind);
    const resp = await api.rotateCredential(id, { payload });
    closeModal('credential-rotate-modal');
    toast(
      `已轮换凭据 rev ${resp.credential?.revision || ''}` +
        (resp.dispatched_count || resp.pending_sync_count
          ? `：立即同步 ${resp.dispatched_count} 个，标记待同步 ${resp.pending_sync_count} 个工作区`
          : '')
    );
    await refreshData();
  } catch (err) {
    toast(err.message, true);
  } finally {
    if (submitBtn) submitBtn.disabled = false;
  }
});

document.getElementById('close-resource-refs-drawer')?.addEventListener('click', closeResourceRefsDrawer);
document.getElementById('resource-refs-drawer')?.addEventListener('click', async e => {
  if (e.target === document.getElementById('resource-refs-drawer')) {
    closeResourceRefsDrawer();
    return;
  }
  const wsBtn = e.target.closest('[data-rref-open-ws]');
  if (wsBtn) {
    const wsId = wsBtn.dataset.rrefOpenWs;
    closeResourceRefsDrawer();
    if (wsId) await openWsDetail(wsId);
    return;
  }
  const resBtn = e.target.closest('[data-rref-edit-res]');
  if (resBtn) {
    const resId = resBtn.dataset.rrefEditRes;
    closeResourceRefsDrawer();
    if (resId) openResourceEditor(resId);
  }
});

document.getElementById('cw-open-res-bind-btn')?.addEventListener('click', () => {
  openWsResourceBindModal({ mode: 'draft', wsId: null });
});
document.getElementById('pm-open-res-bind-btn')?.addEventListener('click', () => {
  if (state.patchWsId) openWsResourceBindModal({ mode: 'workspace', wsId: state.patchWsId });
});
document.getElementById('wc-res-open-bind-btn')?.addEventListener('click', () => {
  if (state.liveConsole?.wsId) {
    openWsResourceBindModal({ mode: 'workspace', wsId: state.liveConsole.wsId });
  }
});
document.getElementById('wc-res-sync-now-btn')?.addEventListener('click', () => {
  if (state.liveConsole?.wsId) {
    triggerWorkspaceResourcesSync(state.liveConsole.wsId);
  }
});

document.getElementById('wrb-tab-selector')?.addEventListener('click', () => switchWrbTab('selector'));
document.getElementById('wrb-tab-direct')?.addEventListener('click', () => switchWrbTab('direct'));
document.getElementById('wrb-cancel-btn')?.addEventListener('click', () => closeModal('ws-resource-bind-modal'));

document.getElementById('wrb-sel-add-btn')?.addEventListener('click', () => {
  const grpVal = document.getElementById('wrb-sel-group')?.value || 'all';
  const owner_group = grpVal && grpVal !== 'all' ? grpVal : null;
  const required_tags = splitCsv(document.getElementById('wrb-sel-tags')?.value);
  const alias_prefix = document.getElementById('wrb-sel-prefix')?.value.trim() || null;
  const kinds = [...document.querySelectorAll('.wrb-sel-kind-cb:checked')].map(cb => cb.value);

  if (!owner_group && !required_tags.length && !kinds.length) {
    toast('请至少指定一个分组、环境标签或资产类型', true);
    return;
  }

  const normRuleKey = rule =>
    JSON.stringify({
      g: rule.owner_group || '',
      t: [...(rule.required_tags || [])].map(s => s.toLowerCase()).sort(),
      k: [...(rule.kinds || [])].sort(),
      p: rule.alias_prefix || '',
    });
  const candidateRule = {
    mode: 'RESOURCE_SELECTOR',
    owner_group,
    required_tags,
    kinds,
    alias_prefix,
  };
  const candKey = normRuleKey(candidateRule);
  const dupExists = state.bindModalCtx.bindings.some(
    b => b?.target?.mode === 'RESOURCE_SELECTOR' && normRuleKey(b.target) === candKey
  );
  if (dupExists) {
    toast('已存在相同的分组/环境标签规则', true);
    return;
  }

  state.bindModalCtx.bindings.push({
    target: candidateRule,
  });
  renderWrbSelectors();
  scheduleBindModalPreview();
});

document.getElementById('wrb-sel-list')?.addEventListener('click', e => {
  const btn = e.target.closest('[data-wrb-del-idx]');
  if (!btn) return;
  const idx = Number(btn.dataset.wrbDelIdx);
  if (Number.isInteger(idx) && idx >= 0) {
    state.bindModalCtx.bindings.splice(idx, 1);
    renderWrbSelectors();
    renderWrbDirectLists();
    scheduleBindModalPreview();
  }
});

document.getElementById('wrb-dir-res-q')?.addEventListener('input', renderWrbDirectLists);
document.getElementById('wrb-dir-cred-q')?.addEventListener('input', renderWrbDirectLists);

document.getElementById('wrb-dir-res-list')?.addEventListener('change', e => {
  const cb = e.target.closest('.wrb-dir-res-cb');
  if (!cb) return;
  const resId = cb.dataset.resId;
  const bindings = state.bindModalCtx.bindings;
  const idx = bindings.findIndex(
    b => b?.target?.mode === 'DIRECT_RESOURCE' && b.target.resource_id === resId
  );
  if (cb.checked && idx < 0) {
    bindings.push({
      target: {
        mode: 'DIRECT_RESOURCE',
        resource_id: resId,
        alias_override: null,
        env_aliases: {},
      },
    });
  } else if (!cb.checked && idx >= 0) {
    bindings.splice(idx, 1);
  }
  renderWrbSelectors();
  renderWrbDirectLists();
  scheduleBindModalPreview();
});

document.getElementById('wrb-dir-res-list')?.addEventListener('input', e => {
  const aliasInp = e.target.closest('.wrb-res-alias-inp');
  if (aliasInp) {
    const idx = Number(aliasInp.dataset.wrbResAlias);
    const b = state.bindModalCtx.bindings[idx];
    if (b?.target?.mode === 'DIRECT_RESOURCE') {
      b.target.alias_override = aliasInp.value.trim() || null;
      scheduleBindModalPreview();
    }
    return;
  }
  const envInp = e.target.closest('.wrb-res-env-inp');
  if (envInp) {
    const idx = Number(envInp.dataset.wrbResEnv);
    const b = state.bindModalCtx.bindings[idx];
    if (b?.target?.mode === 'DIRECT_RESOURCE') {
      const parsed = inspectEnvAliasesText(envInp.value);
      b.target.env_aliases = parsed.map;
      b._invalidEnvAliases = parsed.invalidParts;
      scheduleBindModalPreview();
    }
  }
});

document.getElementById('wrb-dir-cred-list')?.addEventListener('change', e => {
  const cb = e.target.closest('.wrb-dir-cred-cb');
  if (!cb) return;
  const credId = cb.dataset.credId;
  const bindings = state.bindModalCtx.bindings;
  const idx = bindings.findIndex(
    b => b?.target?.mode === 'DIRECT_CREDENTIAL' && b.target.credential_id === credId
  );
  if (cb.checked && idx < 0) {
    const cred = state.credentials.find(c => c.credential_id === credId);
    const existingAliases = new Set(
      bindings
        .filter(b => b?.target?.mode === 'DIRECT_CREDENTIAL')
        .map(b => String(b.target.alias || '').trim().toLowerCase())
    );
    let baseAlias =
      String(cred?.name || credId)
        .toLowerCase()
        .replace(/[^a-z0-9]+/g, '_')
        .replace(/^_+|_+$/g, '')
        .slice(0, 20) || 'cred';
    if (!/^[a-z]/.test(baseAlias)) {
      baseAlias = `cred_${baseAlias}`.slice(0, 20);
    }
    let uniqueAlias = baseAlias;
    let suffix = 2;
    while (existingAliases.has(uniqueAlias)) {
      uniqueAlias = `${baseAlias.slice(0, 20)}_${suffix++}`;
    }
    bindings.push({
      target: {
        mode: 'DIRECT_CREDENTIAL',
        credential_id: credId,
        alias: uniqueAlias,
        env_aliases: {},
      },
    });
  } else if (!cb.checked && idx >= 0) {
    bindings.splice(idx, 1);
  }
  renderWrbSelectors();
  renderWrbDirectLists();
  scheduleBindModalPreview();
});

document.getElementById('wrb-dir-cred-list')?.addEventListener('input', e => {
  const aliasInp = e.target.closest('.wrb-cred-alias-inp');
  if (aliasInp) {
    const idx = Number(aliasInp.dataset.wrbCredAlias);
    const b = state.bindModalCtx.bindings[idx];
    if (b?.target?.mode === 'DIRECT_CREDENTIAL') {
      b.target.alias = aliasInp.value.trim();
      scheduleBindModalPreview();
    }
    return;
  }
  const envInp = e.target.closest('.wrb-cred-env-inp');
  if (envInp) {
    const idx = Number(envInp.dataset.wrbCredEnv);
    const b = state.bindModalCtx.bindings[idx];
    if (b?.target?.mode === 'DIRECT_CREDENTIAL') {
      const parsed = inspectEnvAliasesText(envInp.value);
      b.target.env_aliases = parsed.map;
      b._invalidEnvAliases = parsed.invalidParts;
      scheduleBindModalPreview();
    }
  }
});

document.getElementById('wrb-save-btn')?.addEventListener('click', async () => {
  const modalEl = document.getElementById('ws-resource-bind-modal');
  const saveBtn = document.getElementById('wrb-save-btn');
  if (_wrbPreviewTimer) {
    clearTimeout(_wrbPreviewTimer);
    _wrbPreviewTimer = null;
    await refreshBindModalPreviewNow();
  }
  if (!modalEl || modalEl.classList.contains('hidden')) return;
  const ctx = state.bindModalCtx;
  if (ctx.bindings.some(b => (b._invalidEnvAliases?.length || 0) > 0)) {
    toast('存在格式错误的环境变量别名（应为 ENV_VAR=SOURCE_FIELD）', true);
    return;
  }
  if (!ctx.preview || (ctx.preview?.conflicts?.length || 0) > 0 || ctx.error) {
    toast('当前挂载配置存在冲突或尚未完成校验，请先解决后再保存', true);
    return;
  }
  for (const b of ctx.bindings) {
    if (b?.target?.mode === 'DIRECT_CREDENTIAL' && !String(b.target.alias || '').trim()) {
      toast('每份直接挂载的独立凭据均需填写工作区别名', true);
      switchWrbTab('direct');
      return;
    }
  }
  const normalized = ctx.bindings.map(normalizeBindingForRequest);
  if (ctx.mode === 'draft') {
    state.cwResourceBindings = normalized;
    renderCwResSummary();
    closeModal('ws-resource-bind-modal');
    toast(`已暂存工作区共享资产挂载规则（${normalized.length} 条）`);
    return;
  }
  if (!ctx.wsId) return;
  if (saveBtn) saveBtn.disabled = true;
  try {
    const view = await api.putWorkspaceResources(ctx.wsId, normalized);
    state.wsResourcesById[ctx.wsId] = view;
    syncWorkspaceResourceDigestsInState(ctx.wsId, view);
    closeModal('ws-resource-bind-modal');
    toast(
      view.dispatched
        ? `已保存并立即下发同步至节点`
        : view.pending_sync
          ? `已保存挂载配置，工作区已标记为待同步`
          : `已保存工作区挂载配置`
    );
    if (state.openWsId === ctx.wsId) renderWsDetail({ preserveForm: true });
    if (state.patchWsId === ctx.wsId) renderPatchResSummary(ctx.wsId);
    if (state.liveConsole?.wsId === ctx.wsId) renderWorkspaceConsolePendingBanner();
    await refreshData();
  } catch (err) {
    toast(err.message, true);
  } finally {
    if (saveBtn) saveBtn.disabled = false;
  }
});

wireCredPicker('cw-ext-cred-pick', 'cw-ext-cred');
wireCredPicker('cw-pds-cred-pick', 'cw-pds-cred');
wireCredPicker('pm-pds-cred-pick', 'pm-pds-cred');

function renderCwSourceDraftBanner() {
  const banner = document.getElementById('cw-source-draft-banner');
  const idEl = document.getElementById('cw-source-draft-id');
  if (!banner) return;
  if (state.cwSourceDraftId) {
    banner.classList.remove('hidden');
    if (idEl) idEl.textContent = state.cwSourceDraftId;
  } else {
    banner.classList.add('hidden');
    if (idEl) idEl.textContent = '--';
  }
}

document.getElementById('cw-unlink-draft-btn')?.addEventListener('click', () => {
  state.cwSourceDraftId = null;
  renderCwSourceDraftBanner();
  toast('已解除与来源草案的关联，本次仅创建独立工作区');
});

function openCreateWorkspacePrefill(draft) {
  state.cwSourceDraftId = draft?.draft_id || null;
  renderCwSourceDraftBanner();
  state.cwResourceBindings = [];
  ['cw-ext-cred', 'cw-pds-cred'].forEach(cid => {
    const inp = document.getElementById(cid);
    if (inp) {
      inp.value = '';
      syncCredInputType(inp);
    }
  });
  const nameEl = document.getElementById('cw-name');
  const goalEl = document.getElementById('cw-goal');
  const kwEl = document.getElementById('cw-routing-keywords');
  if (nameEl) nameEl.value = draft?.title || '';
  if (goalEl) goalEl.value = draft?.organized_summary || draft?.raw_content || '';
  if (kwEl) kwEl.value = (draft?.tags || []).join(',');
  renderCwResSummary();
  populateCredentialPickers();
  updateCreateDefaultsUI();
  syncAcpDefaultSelectPair('cw-acp-model', 'cw-acp-thought-level', '', '');
  renderCwMdList();
  openModal('create-workspace-modal');
}

if (typeof window !== 'undefined') {
  window.feRenderMarkdownSafe = feRenderMarkdownSafe;
}

const qfpState = {
  open: false,
  wsId: null,
  scope: 'workspace',
  path: '',
  requestedSource: 'auto',
  largeMode: 'head',
  mdViewMode: 'rendered',
  htmlViewMode: 'rendered',
  htmlViewport: 'auto',
  htmlAllowScripts: false,
  svgViewMode: 'rendered',
  jsonViewMode: 'pretty',
  codeWrap: false,
  mediaDarkBg: false,
  mediaZoom: 100,
  mediaFitMode: true,
  mediaNaturalSize: null,
  fullscreen: false,
  autoRefresh: false,
  autoRefreshTimer: null,
  loading: false,
  error: null,
  contentData: null,
  imgObjectUrl: null,
  svgObjectUrl: null,
  htmlFullText: null,
  htmlFullTooLarge: false,
  _lastMediaSig: '',
  _lastRenderSig: '',
  _manualRefreshGen: 0,
  seq: 0,
};

function syncQuickFilePreviewSub() {
  const subEl = document.getElementById('qfp-sub');
  if (!subEl) return;
  const scopeLabel = qfpState.scope === 'data' ? '中间数据' : qfpState.scope === 'tmp' ? '临时目录' : '工作区';
  const fData = qfpState.contentData;
  const subParts = [qfpState.wsId || '--', scopeLabel];
  if (fData) {
    subParts.push(formatBytes(fData.size_bytes));
    if (fData.mime_type) subParts.push(fData.mime_type);
    if (fData.mtime) subParts.push(`修改: ${fData.mtime}`);
  }
  if (qfpState.mediaNaturalSize) {
    subParts.push(`${qfpState.mediaNaturalSize.width}×${qfpState.mediaNaturalSize.height}`);
  }
  subEl.textContent = subParts.join(' · ');
}

function qfpSyncAutoRefreshTimer() {
  if (qfpState.autoRefreshTimer) {
    clearInterval(qfpState.autoRefreshTimer);
    qfpState.autoRefreshTimer = null;
  }
  if (qfpState.open && qfpState.autoRefresh) {
    qfpState.autoRefreshTimer = setInterval(() => {
      if (qfpState.open && qfpState.autoRefresh && !document.hidden) {
        loadQuickFilePreview({ silent: true });
      }
    }, 4000);
  }
}

function qfpRevokeUrls() {
  revokeObjectUrlSafely(qfpState.imgObjectUrl);
  qfpState.imgObjectUrl = null;
  revokeObjectUrlSafely(qfpState.svgObjectUrl);
  qfpState.svgObjectUrl = null;
}

function closeQuickFilePreview() {
  qfpState.open = false;
  qfpState.fullscreen = false;
  qfpState.seq++;
  qfpSyncAutoRefreshTimer();
  qfpRevokeUrls();
  qfpState.contentData = null;
  qfpState.htmlFullText = null;
  qfpState.htmlFullTooLarge = false;
  qfpState.mediaNaturalSize = null;
  qfpState._lastMediaSig = '';
  qfpState._lastRenderSig = '';
  document.getElementById('ws-file-preview-modal')?.classList.remove('qfp-fullscreen-backdrop');
  document.getElementById('qfp-dialog')?.classList.remove('qfp-fullscreen');
  syncFullscreenBodyLock();
  const bodyEl = document.getElementById('qfp-body');
  if (bodyEl) bodyEl.innerHTML = '';
}

function qfpEffectiveSource() {
  if (qfpState.scope === 'data' || qfpState.scope === 'tmp') return 'live';
  return qfpState.requestedSource || 'auto';
}

function renderQuickFilePreview() {
  if (!qfpState.open) return;
  const modalEl = document.getElementById('ws-file-preview-modal');
  const dialogEl = document.getElementById('qfp-dialog');
  const badgeEl = document.getElementById('qfp-kind-badge');
  const titleEl = document.getElementById('qfp-title');
  const fsBtn = document.getElementById('qfp-fullscreen-btn');
  const bodyEl = document.getElementById('qfp-body');
  if (!bodyEl) return;

  if (modalEl) modalEl.classList.toggle('qfp-fullscreen-backdrop', Boolean(qfpState.fullscreen));
  if (dialogEl) dialogEl.classList.toggle('qfp-fullscreen', Boolean(qfpState.fullscreen));
  syncFullscreenBodyLock();
  if (fsBtn) fsBtn.textContent = qfpState.fullscreen ? '退出全屏' : '全屏';
  if (titleEl) titleEl.textContent = qfpState.path || '--';

  const kind = feDetectKind(qfpState.path, qfpState.contentData);
  const badgeMeta =
    kind === 'html'
      ? ['HTML', 'bg-orange-50 text-orange-700 border-orange-200']
      : kind === 'svg'
        ? ['SVG', 'bg-violet-50 text-violet-700 border-violet-200']
        : kind === 'image'
          ? ['IMG', 'bg-violet-50 text-violet-700 border-violet-200']
          : kind === 'markdown'
            ? ['MD', 'bg-indigo-50 text-indigo-700 border-indigo-200']
            : kind === 'json'
              ? ['JSON', 'bg-cyan-50 text-cyan-700 border-cyan-200']
              : ['FILE', 'bg-slate-100 text-slate-700 border-slate-200'];
  if (badgeEl) {
    badgeEl.textContent = badgeMeta[0];
    badgeEl.className = `badge-mono text-[10px] font-bold px-1.5 py-0.5 rounded border ${badgeMeta[1]} shrink-0`;
  }

  const fData = qfpState.contentData;
  syncQuickFilePreviewSub();

  if (qfpState.loading && !fData) {
    qfpState._lastRenderSig = '';
    bodyEl.innerHTML = '<div class="h-full flex items-center justify-center text-slate-400">正在加载实时预览...</div>';
    return;
  }
  if (qfpState.error) {
    qfpState._lastRenderSig = '';
    const tmpHint =
      qfpState.scope === 'tmp'
        ? '<div class="text-[11px] text-rose-700/90">提示：临时目录附件仅保存在上传节点本地，若工作区已迁移或执行过临时目录清理，原临时文件将不可访问。</div>'
        : '';
    bodyEl.innerHTML = `<div class="p-6 rounded-xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2"><div class="font-bold">加载预览失败</div><div>${esc(qfpState.error)}</div>${tmpHint}<button type="button" id="qfp-retry-inline-btn" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold">重试</button></div>`;
    return;
  }
  if (!fData) {
    qfpState._lastRenderSig = '';
    bodyEl.innerHTML = '';
    return;
  }

  const renderSig = [
    qfpState.wsId,
    qfpState.scope,
    qfpState.path,
    qfpState._manualRefreshGen,
    fData.size_bytes,
    fData.mtime || '',
    fData.sha256 || '',
    fData.content ? fnv1a32Hex(fData.content) : '',
    fData.mode || '',
    fData.truncated ? 1 : 0,
    qfpState.imgObjectUrl || '',
    qfpState.svgObjectUrl || '',
    qfpState.htmlFullTooLarge ? 'ERR' : (qfpState.htmlFullText != null ? fnv1a32Hex(qfpState.htmlFullText) : ''),
    qfpState.mdViewMode,
    qfpState.htmlViewMode,
    qfpState.htmlViewport,
    qfpState.htmlAllowScripts ? 1 : 0,
    qfpState.svgViewMode,
    qfpState.jsonViewMode,
    qfpState.codeWrap ? 1 : 0,
    qfpState.mediaDarkBg ? 1 : 0,
    qfpState.mediaZoom,
    qfpState.mediaFitMode ? 1 : 0,
  ].join('|');
  if (qfpState._lastRenderSig === renderSig) {
    return;
  }
  qfpState._lastRenderSig = renderSig;

  const truncBanner = fData.truncated
    ? '<div class="px-3.5 py-2.5 mb-2 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 flex flex-wrap items-center justify-between gap-2">' +
      `<span>文件体积 <b class="badge-mono">${formatBytes(fData.size_bytes)}</b> 超过在线文本预览上限，当前仅截取<b>${fData.mode === 'tail' ? '尾部 64 KB' : '头部 256 KB'}</b>；完整内容请点击「下载原文件」。</span>` +
      '<div class="inline-flex p-0.5 rounded-lg bg-amber-100 gap-0.5">' +
      `<button type="button" data-qfp-large="head" class="px-2.5 py-1 rounded font-semibold ${fData.mode !== 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">头部 256 KB</button>` +
      `<button type="button" data-qfp-large="tail" class="px-2.5 py-1 rounded font-semibold ${fData.mode === 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">尾部 64 KB</button>` +
      '</div></div>'
    : '';

  const ws = state.allWorkspaces.find(w => w.workspace_id === qfpState.wsId) || state.workspaces.find(w => w.workspace_id === qfpState.wsId);
  const mdOpts = {
    wsId: qfpState.wsId,
    scope: qfpState.scope,
    baseDir: feParentDir(qfpState.path),
    workDir: ws?.work_dir || qfpState.wsId,
    activeDataDir: ws?.active_data_dir || '',
    source: qfpEffectiveSource(),
    allowRelativeLinks: true,
  };

  let html = '';
  if (kind === 'binary') {
    html =
      '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 text-center space-y-2">' +
      '<div class="font-bold text-sm text-slate-900">二进制或非文本文件不支持在线预览</div>' +
      `<div class="text-slate-600">类型：<code class="badge-mono">${esc(fData.mime_type)}</code> · 大小：<code class="badge-mono">${formatBytes(fData.size_bytes)}</code></div>` +
      '</div>';
  } else if (kind === 'image' && qfpState.imgObjectUrl) {
    html = buildMediaPreviewHtml({
      url: qfpState.imgObjectUrl,
      alt: qfpState.path,
      sizeBytes: fData.size_bytes,
      isSvg: false,
      naturalSize: qfpState.mediaNaturalSize,
      darkBg: qfpState.mediaDarkBg,
      zoom: qfpState.mediaZoom,
      fitMode: qfpState.mediaFitMode,
      prefix: 'qfp',
    });
  } else if (kind === 'svg') {
    html = buildMediaPreviewHtml({
      url: qfpState.svgObjectUrl,
      alt: qfpState.path,
      sizeBytes: fData.size_bytes,
      isSvg: true,
      naturalSize: qfpState.mediaNaturalSize,
      darkBg: qfpState.mediaDarkBg,
      zoom: qfpState.mediaZoom,
      fitMode: qfpState.mediaFitMode,
      viewMode: qfpState.svgViewMode,
      rawContent: fData.content || '',
      truncBanner,
      truncated: Boolean(fData.truncated),
      codeWrap: qfpState.codeWrap,
      prefix: 'qfp',
    });
  } else if (kind === 'html') {
    html = buildHtmlPreviewHtml({
      rawContent: fData.content || '',
      fullText: qfpState.htmlFullText,
      tooLarge: qfpState.htmlFullTooLarge,
      sizeBytes: fData.size_bytes,
      viewMode: qfpState.htmlViewMode,
      viewport: qfpState.htmlViewport,
      allowScripts: qfpState.htmlAllowScripts,
      truncBanner,
      truncated: Boolean(fData.truncated),
      codeWrap: qfpState.codeWrap,
      prefix: 'qfp',
      frameId: 'qfp-html-iframe',
      filePath: qfpState.path,
    });
  } else if (kind === 'markdown' && !fData.truncated) {
    const rawText = fData.content || '';
    html =
      '<div class="flex items-center justify-between gap-2 mb-2">' +
      '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">' +
      `<button type="button" data-qfp-md="rendered" class="seg-pill${qfpState.mdViewMode === 'rendered' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">渲染预览</button>` +
      `<button type="button" data-qfp-md="raw" class="seg-pill${qfpState.mdViewMode === 'raw' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">Markdown 源码</button>` +
      '</div><span class="text-[11px] text-slate-400">安全 Markdown 实时渲染（点击图/链接可跳转或放大）</span></div>';
    html +=
      qfpState.mdViewMode === 'rendered'
        ? `<div class="fe-md-view p-5 rounded-xl border border-slate-200 bg-white">${feRenderMarkdownSafe(rawText, mdOpts)}</div>`
        : `<div class="rounded-xl border border-slate-200 overflow-hidden"><div class="fe-code-lines max-h-[64vh] overflow-auto py-2.5">${feRenderCodeLines(rawText, 'code', 'md')}</div></div>`;
  } else if (kind === 'json' && !fData.truncated) {
    const rawJson = fData.content || '';
    let pretty = rawJson;
    try {
      pretty = JSON.stringify(JSON.parse(rawJson), null, 2);
    } catch (_) {}
    const txt = qfpState.jsonViewMode === 'pretty' ? pretty : rawJson.replace(/\s+/g, ' ');
    html =
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      '<div class="inline-flex p-0.5 rounded bg-slate-700 gap-0.5">' +
      `<button type="button" data-qfp-json="pretty" class="px-2 py-0.5 rounded font-semibold ${qfpState.jsonViewMode === 'pretty' ? 'bg-white text-indigo-700' : 'text-slate-300'}">格式化高亮</button>` +
      `<button type="button" data-qfp-json="raw" class="px-2 py-0.5 rounded font-semibold ${qfpState.jsonViewMode === 'raw' ? 'bg-white text-indigo-700' : 'text-slate-300'}">紧凑原始文本</button>` +
      `</div><span>JSON · ${txt.split('\n').length} 行</span></div>` +
      `<div class="fe-code-lines max-h-[64vh] overflow-auto py-2.5">${feRenderCodeLines(txt, 'json', 'json')}</div></div>`;
  } else {
    const txt = fData.content || '';
    const ext = qfpState.path.includes('.') ? qfpState.path.split('.').pop().toUpperCase() : 'TEXT';
    html =
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>文本 / 源码视图 (${esc(ext)}) · ${txt.split('\n').length} 行</span>` +
      `<label class="inline-flex items-center gap-1 cursor-pointer"><input type="checkbox" id="qfp-code-wrap-chk" ${qfpState.codeWrap ? 'checked' : ''} /> 自动换行</label>` +
      `</div><div class="fe-code-lines${qfpState.codeWrap ? ' wrap' : ''} max-h-[64vh] overflow-auto py-2.5">${feRenderCodeLines(txt, kind, ext.toLowerCase())}</div></div>`;
  }

  bodyEl.innerHTML = html;
  if (kind === 'html' && qfpState.htmlViewMode === 'rendered' && !qfpState.htmlFullTooLarge && qfpState.htmlFullText !== null) {
    applySandboxedHtmlIframe(
      document.getElementById('qfp-html-iframe'),
      qfpState.htmlFullText,
      qfpState.htmlAllowScripts,
      {
        wsId: qfpState.wsId,
        scope: qfpState.scope,
        filePath: qfpState.path,
        source: qfpEffectiveSource(),
      }
    );
  } else if (kind === 'markdown' && qfpState.mdViewMode === 'rendered') {
    hydrateWorkspaceInlineImages(bodyEl);
  } else if (kind === 'image' || (kind === 'svg' && qfpState.svgViewMode === 'rendered')) {
    bindMediaImageHandlers('qfp', qfpState);
  }
}

async function loadQuickFilePreview({ silent = false } = {}) {
  if (!qfpState.open || !qfpState.wsId || !qfpState.path) return;
  const seq = ++qfpState.seq;
  const targetPath = qfpState.path;
  const targetWsId = qfpState.wsId;
  const keepExisting = Boolean(silent && qfpState.contentData && !qfpState.error);
  if (!keepExisting) {
    qfpState.loading = true;
    qfpState.error = null;
    qfpState.contentData = null;
    qfpState.htmlFullText = null;
    qfpState.htmlFullTooLarge = false;
    qfpRevokeUrls();
    renderQuickFilePreview();
  }

  try {
    if (!keepExisting && feDetectKind(targetPath) === 'html') {
      invalidateWsHtmlAssetCache(targetWsId, qfpState.scope);
    }
    const entryMeta = feState.open && feState.wsId === targetWsId && feState.scope === qfpState.scope
      ? feState.entryMeta[targetPath] || null
      : null;
    const fetched = await fetchRichPreviewData(targetWsId, targetPath, {
      scope: qfpState.scope,
      source: qfpEffectiveSource(),
      largeMode: qfpState.largeMode,
      prevData: qfpState.contentData,
      prevMediaSig: qfpState._lastMediaSig,
      prevObjectUrl: qfpState.imgObjectUrl,
      entryMeta,
      silent: keepExisting,
      allowScripts: qfpState.htmlAllowScripts,
    });
    if (!qfpState.open || seq !== qfpState.seq || qfpState.path !== targetPath) {
      revokeObjectUrlSafely(fetched?.imgObjectUrl);
      revokeObjectUrlSafely(fetched?.svgObjectUrl);
      return;
    }
    if (fetched.unchanged) return;
    const oldImg = qfpState.imgObjectUrl;
    const oldSvg = qfpState.svgObjectUrl;
    qfpState.loading = false;
    qfpState.error = null;
    qfpState.contentData = fetched.contentData;
    qfpState.imgObjectUrl = fetched.imgObjectUrl;
    qfpState.svgObjectUrl = fetched.svgObjectUrl;
    qfpState.htmlFullText = fetched.htmlFullText;
    qfpState.htmlFullTooLarge = Boolean(fetched.htmlFullTooLarge);
    qfpState._lastMediaSig = fetched.mediaSig || '';
    qfpState.mediaNaturalSize = null;
    invalidateWsInlineImgCache(targetWsId, qfpState.scope, targetPath);
    renderQuickFilePreview();
    if (oldImg && oldImg !== qfpState.imgObjectUrl) revokeObjectUrlSafely(oldImg);
    if (oldSvg && oldSvg !== qfpState.svgObjectUrl) revokeObjectUrlSafely(oldSvg);
  } catch (err) {
    if (!qfpState.open || seq !== qfpState.seq || qfpState.path !== targetPath) return;
    qfpRevokeUrls();
    qfpState.loading = false;
    qfpState.error = err.message || '加载失败';
    qfpState.contentData = null;
    qfpState.htmlFullText = null;
    qfpState.htmlFullTooLarge = false;
    qfpState._lastMediaSig = '';
    qfpState._lastRenderSig = '';
    renderQuickFilePreview();
  }
}

async function openQuickFilePreview(wsId, { path, scope = 'workspace', source = 'auto' } = {}) {
  const cleanPath = String(path || '').replace(/^\/+|\/+$/g, '');
  if (!wsId || !cleanPath) return;
  qfpRevokeUrls();
  qfpState.open = true;
  qfpState.wsId = wsId;
  qfpState.scope = scope === 'data' ? 'data' : scope === 'tmp' ? 'tmp' : 'workspace';
  qfpState.path = cleanPath;
  qfpState.requestedSource = source || 'auto';
  qfpState.largeMode = 'head';
  qfpState.fullscreen = false;
  qfpState.mdViewMode = 'rendered';
  qfpState.htmlViewMode = 'rendered';
  qfpState.htmlViewport = 'auto';
  qfpState.htmlAllowScripts = false;
  qfpState.svgViewMode = 'rendered';
  qfpState.jsonViewMode = 'pretty';
  qfpState.mediaZoom = 100;
  qfpState.mediaFitMode = true;
  qfpState.contentData = null;
  qfpState.error = null;
  qfpState.htmlFullText = null;
  qfpState.htmlFullTooLarge = false;
  qfpState.mediaNaturalSize = null;
  qfpState._lastMediaSig = '';
  qfpState._lastRenderSig = '';
  const chk = document.getElementById('qfp-autorefresh-chk');
  if (chk) chk.checked = Boolean(qfpState.autoRefresh);
  qfpSyncAutoRefreshTimer();
  openModal('ws-file-preview-modal');
  await loadQuickFilePreview({ silent: false });
}

document.getElementById('md-preview-mode-rendered')?.addEventListener('click', () => {
  state._mdPreviewMode = 'rendered';
  renderMdPreviewModal();
});
document.getElementById('md-preview-mode-raw')?.addEventListener('click', () => {
  state._mdPreviewMode = 'raw';
  renderMdPreviewModal();
});

document.getElementById('qfp-autorefresh-chk')?.addEventListener('change', e => {
  qfpState.autoRefresh = Boolean(e.target.checked);
  qfpSyncAutoRefreshTimer();
});
document.getElementById('qfp-refresh-btn')?.addEventListener('click', () => {
  qfpState._manualRefreshGen++;
  invalidateWsInlineImgCache(qfpState.wsId, qfpState.scope, qfpState.path);
  invalidateWsHtmlAssetCache(qfpState.wsId, qfpState.scope);
  loadQuickFilePreview({ silent: false });
});
document.getElementById('qfp-fullscreen-btn')?.addEventListener('click', () => {
  qfpState.fullscreen = !qfpState.fullscreen;
  renderQuickFilePreview();
});
document.getElementById('qfp-open-explorer-btn')?.addEventListener('click', async () => {
  const wsId = qfpState.wsId;
  const scope = qfpState.scope;
  const path = qfpState.path;
  closeModal('ws-file-preview-modal');
  if (state.liveConsole?.fullscreen) {
    state.liveConsole.fullscreen = false;
    syncWorkspaceConsoleHeaderMeta();
  }
  if (wsId && path) {
    await openWorkspaceFilesView(wsId, { scope, path });
  }
});
document.getElementById('qfp-download-btn')?.addEventListener('click', async () => {
  if (!qfpState.wsId || !qfpState.path) return;
  try {
    const info = await api.downloadWorkspaceFile(qfpState.wsId, qfpState.path, {
      scope: qfpState.scope,
      source: qfpEffectiveSource(),
    });
    toast(`已下载原文件：${info.filename} (${formatBytes(info.sizeBytes)})`);
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('qfp-body')?.addEventListener('click', async e => {
  if (e.target.id === 'qfp-retry-inline-btn') {
    qfpState._manualRefreshGen++;
    invalidateWsInlineImgCache(qfpState.wsId, qfpState.scope, qfpState.path);
    invalidateWsHtmlAssetCache(qfpState.wsId, qfpState.scope);
    await loadQuickFilePreview({ silent: false });
    return;
  }
  const mdBtn = e.target.closest('[data-qfp-md]');
  if (mdBtn) {
    qfpState.mdViewMode = mdBtn.getAttribute('data-qfp-md');
    renderQuickFilePreview();
    return;
  }
  const htmlBtn = e.target.closest('[data-qfp-html]');
  if (htmlBtn) {
    qfpState.htmlViewMode = htmlBtn.getAttribute('data-qfp-html');
    renderQuickFilePreview();
    return;
  }
  const vpBtn = e.target.closest('[data-qfp-html-vp]');
  if (vpBtn) {
    qfpState.htmlViewport = vpBtn.getAttribute('data-qfp-html-vp');
    renderQuickFilePreview();
    return;
  }
  const svgBtn = e.target.closest('[data-qfp-svg]');
  if (svgBtn) {
    qfpState.svgViewMode = svgBtn.getAttribute('data-qfp-svg');
    renderQuickFilePreview();
    return;
  }
  const jsBtn = e.target.closest('[data-qfp-json]');
  if (jsBtn) {
    qfpState.jsonViewMode = jsBtn.getAttribute('data-qfp-json');
    renderQuickFilePreview();
    return;
  }
  const lgBtn = e.target.closest('[data-qfp-large]');
  if (lgBtn) {
    qfpState.largeMode = lgBtn.getAttribute('data-qfp-large');
    await loadQuickFilePreview({ silent: false });
    return;
  }
  const fitBtn = e.target.closest('[data-qfp-zoom-fit]');
  if (fitBtn) {
    qfpState.mediaFitMode = true;
    qfpState.mediaZoom = 100;
    renderQuickFilePreview();
    return;
  }
  const setZmBtn = e.target.closest('[data-qfp-zoom-set]');
  if (setZmBtn) {
    qfpState.mediaFitMode = false;
    qfpState.mediaZoom = Math.max(25, Math.min(400, Number(setZmBtn.getAttribute('data-qfp-zoom-set')) || 100));
    renderQuickFilePreview();
    return;
  }
  const zmBtn = e.target.closest('[data-qfp-zoom]');
  if (zmBtn) {
    qfpState.mediaFitMode = false;
    qfpState.mediaZoom = Math.max(25, Math.min(400, qfpState.mediaZoom + Number(zmBtn.getAttribute('data-qfp-zoom'))));
    renderQuickFilePreview();
    return;
  }
  if (e.target.id === 'qfp-media-bg-btn') {
    qfpState.mediaDarkBg = !qfpState.mediaDarkBg;
    renderQuickFilePreview();
  }
});
document.getElementById('qfp-body')?.addEventListener('change', e => {
  if (e.target.id === 'qfp-html-scripts-chk') {
    qfpState.htmlAllowScripts = Boolean(e.target.checked);
    renderQuickFilePreview();
  } else if (e.target.id === 'qfp-code-wrap-chk') {
    qfpState.codeWrap = Boolean(e.target.checked);
    renderQuickFilePreview();
  }
});

draftsMod = initDraftsModule({
  api,
  state,
  esc,
  toast,
  openModal,
  closeModal,
  openConfirm,
  copyTextWithFallback,
  refreshData,
  openWorkspaceFiles: (wsId, path) => openWorkspaceFilesView(wsId, { path }),
  openLiveConsole,
  openCreateWorkspacePrefill,
  stripPreviewMarkdown: stripConsolePreviewMarkdown,
  renderMarkdownSafe: feRenderMarkdownSafe,
  applySandboxedHtmlIframe,
  onDraftsMutated: wsId => {
    const targetWsId = wsId || (state.liveConsole?.open ? state.liveConsole.wsId : '');
    if (targetWsId && state.liveConsole?.open && state.liveConsole.wsId === targetWsId) {
      loadWorkspaceHarvestAudit(targetWsId, { refresh: true, silent: true });
    }
  },
});

[
  'ws-file-preview-modal',
  'md-preview-modal',
  'quick-capture-modal',
  'draft-merge-modal',
  'draft-dispatch-modal',
  'draft-complete-modal',
  'draft-followup-modal',
  'draft-cleanup-modal',
  'draft-att-preview-modal',
  'harvest-audit-modal',
  'draft-detail-drawer',
  'draft-triage-settings-drawer',
  'draft-webhook-drawer',
].forEach(id => {
  document.getElementById(id)?.addEventListener('click', e => {
    if (e.target === e.currentTarget) {
      closeModal(id);
    }
  });
});
