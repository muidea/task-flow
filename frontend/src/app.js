import { TaskFlowApiClient } from './api.js';

const api = new TaskFlowApiClient();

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
  AWAITING_INPUT: { label: '等待输入', badge: 'bg-violet-50 text-violet-700 border-violet-200' },
  IDLE: { label: '空闲常驻', badge: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  MIGRATING: { label: '迁移中', badge: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  PAUSED: { label: '已暂停', badge: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', badge: 'bg-teal-50 text-teal-700 border-teal-200' },
  BLOCKED: { label: '异常阻塞', badge: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const TASK_STATUS_META = {
  PENDING: { label: '待执行', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  IN_PROGRESS: { label: '执行中', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  AWAITING_INPUT: { label: '等待输入', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  PAUSED: { label: '已暂停', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', cls: 'bg-teal-50 text-teal-700 border-teal-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const ITEM_STATUS_META = {
  PENDING: { label: '排队中', cls: 'bg-slate-100 text-slate-600 border-slate-200' },
  READY: { label: '就绪', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  RUNNING: { label: '运行中', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  AWAITING_INPUT: { label: '等待输入', cls: 'bg-violet-50 text-violet-700 border-violet-200' },
  SESSION_IDLE: { label: '空闲挂起', cls: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  PAUSED: { label: '已暂停', cls: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', cls: 'bg-teal-50 text-teal-700 border-teal-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
  SKIPPED: { label: '已跳过', cls: 'bg-slate-100 text-slate-500 border-slate-200' },
};

const DRIVER_MODE_META = {
  PTY_CONSOLE: 'PTY 终端',
  STRUCTURED_IPC: '结构化 IPC',
};

const ADMIN_META = {
  ONLINE: { label: '在线', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  DRAINING: { label: '排空中', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  OFFLINE: { label: '已下线', cls: 'bg-slate-200 text-slate-700 border-slate-300' },
};

const HEALTH_META = {
  HEALTHY: { label: '健康', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  SUSPECT: { label: '疑似异常', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  UNREACHABLE: { label: '不可达', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const PHASE_META = {
  PRE_FETCHING: { label: '预拉取中', cls: 'bg-sky-50 text-sky-700 border-sky-200' },
  QUIESCING_SOURCE: { label: '冻结源节点', cls: 'bg-amber-50 text-amber-700 border-amber-200' },
  ACTIVATING_TARGET: { label: '激活目标节点', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  SUCCEEDED: { label: '已完成', cls: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  ROLLED_BACK: { label: '已回滚', cls: 'bg-orange-50 text-orange-700 border-orange-200' },
  FAILED: { label: '失败', cls: 'bg-rose-50 text-rose-700 border-rose-200' },
};

const ACTION_META = {
  DISPATCH: '派发',
  MIGRATE: '迁移',
  UNBIND: '解绑',
};

const MODE_META = {
  LIVE_CHECKPOINT: '检查点热迁移',
  COLD_TAKEOVER: '强制冷接管',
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
    title: '监控总览',
    subtitle: '全局工作区分布、计算节点槽位磁盘负载与主机资源状态一览',
  },
  workspaces: {
    title: '工作区与任务',
    subtitle: 'Workspace → WorkTask → TaskItem 三层编排、实时终端接管与上下文产物审查',
  },
  topology: {
    title: '节点与迁移',
    subtitle: '全宽计算节点拓扑视图，支持拖拽工作区跨节点迁移与主机硬件档案查看',
  },
  audit: {
    title: '迁移记录',
    subtitle: '工作区派发与跨节点三摘要迁移工单审计日志，支持 JSON/CSV 导出',
  },
};

const state = {
  activeTab: 'overview',
  workspaceViewMode: 'table',
  sidebarCollapsed: false,
  adminAuthRequired: false,
  authModalShownOnce: false,
  onboardTab: 'auto',
  osCmdMode: 'windows',
  unOsMode: 'windows',
  hostUninstallPurge: false,
  openHostNodeId: null,
  openWsId: null,
  wsDetail: null,
  openCtxWsId: null,
  ctxData: null,
  liveConsole: {
    wsId: null,
    epoch: 1,
    activeItemId: null,
    driverMode: 'PTY_CONSOLE',
    pendingInteraction: null,
    chunks: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    truncationMsg: '',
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
  workspaces: [],
  allWorkspaces: [],
  migrations: [],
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

function osIcon(family) {
  if (family === 'windows') return '🪟';
  if (family === 'linux') return '🐧';
  if (family === 'macos') return '🍎';
  return '💻';
}

function formatDuration(startedAt, finishedAt) {
  if (!startedAt || !finishedAt) return '进行中';
  const ms = Date.parse(finishedAt) - Date.parse(startedAt);
  if (!Number.isFinite(ms) || ms < 0) return '--';
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function closeMobileSidebar() {
  document.getElementById('sidebar')?.classList.add('-translate-x-full');
  document.getElementById('sidebar-backdrop')?.classList.add('hidden');
}

function switchTab(tab) {
  state.activeTab = tab;
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    b.classList.toggle('active', b.dataset.tab === tab);
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== `tab-${tab}`);
  });
  const meta = TAB_HEADERS[tab] || TAB_HEADERS.overview;
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = meta.title;
  if (subEl) subEl.textContent = meta.subtitle;
  closeMobileSidebar();
  if (tab === 'overview') {
    setTimeout(() => {
      state.charts.nodes?.resize();
      state.charts.status?.resize();
    }, 30);
  }
}

function updateAdminAuthBadge() {
  const btn = document.getElementById('admin-auth-btn');
  if (!btn) return;
  const hasToken = Boolean(api.getAdminToken());
  if (!state.adminAuthRequired) {
    btn.textContent = hasToken ? '免密模式 (已存Token)' : '免密模式';
    btn.className = 'px-2 py-0.5 text-[11px] font-medium rounded border border-slate-200 bg-slate-50 text-slate-600 hover:bg-slate-100';
  } else if (hasToken) {
    btn.textContent = '🔒 Bearer 已配置';
    btn.className = 'px-2 py-0.5 text-[11px] font-semibold rounded border border-emerald-200 bg-emerald-50 text-emerald-700 hover:bg-emerald-100';
  } else {
    btn.textContent = '🔑 需配置 Admin Token';
    btn.className = 'px-2 py-0.5 text-[11px] font-semibold rounded border border-rose-200 bg-rose-50 text-rose-700 hover:bg-rose-100';
  }
}

api.onAuthRequired = () => {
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

async function refreshData() {
  try {
    const status = document.getElementById('filter-status')?.value || 'all';
    const priority = document.getElementById('filter-priority')?.value || 'all';
    const nodeId = document.getElementById('filter-node')?.value || 'all';
    const q = document.getElementById('filter-q')?.value || '';

    const [overview, nodes, workspaces, allWorkspaces, migrations, updateStatus] = await Promise.all([
      api.getOverview(),
      api.getNodes(),
      api.getWorkspaces({ status, priority, node_id: nodeId, q }),
      api.getWorkspaces(),
      api.getMigrations(),
      api.getUpdateStatus().catch(() => null),
    ]);

    state.overview = overview;
    state.nodes = nodes;
    state.workspaces = workspaces;
    state.allWorkspaces = allWorkspaces;
    state.migrations = migrations;
    if (updateStatus) {
      state.updateStatus = updateStatus;
    }

    if (state.openWsId) {
      api.getWorkspaceDetail(state.openWsId)
        .then(detail => {
          state.wsDetail = detail;
          renderWsDetail();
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
}

function render() {
  const wsCount = document.getElementById('nav-workspaces-count');
  const nodesCount = document.getElementById('nav-nodes-count');
  if (wsCount) wsCount.textContent = String(state.allWorkspaces.length);
  if (nodesCount) nodesCount.textContent = String(state.nodes.length);

  renderOverview();
  renderNodeSelectors();
  renderWorkspaces();
  renderUpdateStrip();
  renderTopology();
  renderMigrations();
  if (state.openHostNodeId) {
    renderHostDrawer(state.openHostNodeId);
  }
  if (state.updateDrawerOpen) {
    renderUpdateDrawer();
  }
  bindDynamicDragAndDrop();
}

function renderOverview() {
  const ov = state.overview;
  if (!ov) return;
  const sb = ov.status_breakdown || {};
  document.getElementById('kpi-total').textContent = ov.total_workspaces ?? 0;
  document.getElementById('kpi-running').textContent = `${sb.ACTIVE || 0} / ${sb.AWAITING_INPUT || 0}`;
  document.getElementById('kpi-migrating').textContent = sb.MIGRATING || 0;
  document.getElementById('kpi-pending').textContent = `${sb.UNBOUND || 0} / ${sb.BLOCKED || 0}`;
  document.getElementById('kpi-nodes').textContent = `${ov.schedulable_nodes ?? ov.online_nodes} / ${ov.total_nodes}`;
  document.getElementById('kpi-slots').textContent = `${ov.used_slots} / ${ov.total_slots}`;

  const alertsEl = document.getElementById('overview-alerts');
  const drainingList = ov.draining_node_workspaces || [];
  const awaitingList = ov.awaiting_input_workspaces || [];
  alertsEl.innerHTML = `
    <div class="p-4 rounded-2xl border shadow-sm ${drainingList.length ? 'bg-amber-50 border-amber-200' : 'bg-white border-slate-200'}">
      <div class="text-xs font-semibold ${drainingList.length ? 'text-amber-800' : 'text-slate-600'}">
        待维护节点存量工作区 (${drainingList.length})
      </div>
      <div class="mt-2 space-y-1.5 text-xs">
        ${drainingList.map(w => `
          <div class="flex items-center justify-between bg-white/80 px-2.5 py-1.5 rounded-lg border border-amber-200 gap-2">
            <span class="truncate"><strong class="badge-mono">${esc(w.workspace_id)}</strong> ${esc(w.name)} (节点 ${esc(w.assigned_node_id || '-')})</span>
            <button data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-amber-600 text-white shrink-0">立即迁出</button>
          </div>
        `).join('') || '<div class="text-slate-400">暂无待迁出的存量工作区</div>'}
      </div>
    </div>
    <div class="p-4 rounded-2xl border shadow-sm ${awaitingList.length ? 'bg-violet-50 border-violet-200' : 'bg-white border-slate-200'}">
      <div class="text-xs font-semibold ${awaitingList.length ? 'text-violet-800' : 'text-slate-600'}">
        等待交互输入 / 审批工作区 (${awaitingList.length})
      </div>
      <div class="mt-2 space-y-1.5 text-xs">
        ${awaitingList.map(w => `
          <div class="flex items-center justify-between bg-white/80 px-2.5 py-1.5 rounded-lg border border-violet-200 gap-2">
            <span class="truncate"><strong class="badge-mono">${esc(w.workspace_id)}</strong> ${esc(w.name)} (Epoch ${w.current_epoch} · rev ${w.context_revision})</span>
            <button data-action="open-console" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-violet-700 text-white shrink-0">终端响应</button>
          </div>
        `).join('') || '<div class="text-slate-400">暂无等待交互输入的工作区</div>'}
      </div>
    </div>
  `;

  renderCharts(ov);
}

function renderCharts(ov) {
  if (typeof Chart === 'undefined') return;
  const nodeCtx = document.getElementById('chart-nodes');
  const statusCtx = document.getElementById('chart-status');
  if (!nodeCtx || !statusCtx) return;

  const labels = state.nodes.map(n => n.node_id);
  const usedSlotPct = state.nodes.map(n => Math.round((n.used_slots / Math.max(1, n.max_slots)) * 100));
  const reservedSlotPct = state.nodes.map(n => Math.round(((n.reserved_slots || 0) / Math.max(1, n.max_slots)) * 100));
  const diskPct = state.nodes.map(n => Math.round((n.disk_used_mb / Math.max(1, n.disk_total_mb)) * 100));

  if (state.charts.nodes) {
    state.charts.nodes.data.labels = labels;
    state.charts.nodes.data.datasets[0].data = usedSlotPct;
    state.charts.nodes.data.datasets[1].data = reservedSlotPct;
    state.charts.nodes.data.datasets[2].data = diskPct;
    state.charts.nodes.update('none');
  } else {
    state.charts.nodes = new Chart(nodeCtx, {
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
        scales: { x: { stacked: true }, y: { stacked: true, beginAtZero: true, max: 100 } },
      },
    });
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
        plugins: { legend: { position: 'bottom', labels: { boxWidth: 10, font: { size: 11 } } } },
      },
    });
  }
}

function renderNodeSelectors() {
  const filterNode = document.getElementById('filter-node');
  if (filterNode) {
    const prev = filterNode.value || 'all';
    filterNode.innerHTML = '<option value="all">全部节点</option>' +
      state.nodes.map(n => `<option value="${esc(n.node_id)}">${esc(n.name)} (${esc(n.node_id)})</option>`).join('');
    filterNode.value = prev;
  }

  const newWsNode = document.getElementById('new-ws-node-select');
  if (newWsNode) {
    const prev = newWsNode.value || '';
    newWsNode.innerHTML = '<option value="">留空，进入待调度池</option>' +
      state.nodes.map(n => {
        const disabled = n.admin_status !== 'ONLINE' || n.health_status !== 'HEALTHY' ? 'disabled' : '';
        return `<option value="${esc(n.node_id)}" ${disabled}>${esc(n.name)} (${esc(n.node_id)}) · 空闲 ${n.available_slots}/${n.max_slots}</option>`;
      }).join('');
    newWsNode.value = prev;
  }
}

function workspaceActionsHtml(w) {
  const ver = w.version ?? 0;
  const btns = [
    `<button data-action="open-detail" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50">编排</button>`,
  ];
  if (w.assigned_node_id) {
    const consoleCls = w.status === 'AWAITING_INPUT'
      ? 'px-2 py-1 rounded bg-violet-600 text-white font-semibold hover:bg-violet-700'
      : 'px-2 py-1 rounded bg-slate-900 text-white hover:bg-slate-800';
    btns.push(`<button data-action="open-console" data-id="${esc(w.workspace_id)}" class="${consoleCls}">终端</button>`);
  }
  btns.push(`<button data-action="open-context" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded border border-indigo-200 bg-indigo-50 text-indigo-700">上下文</button>`);

  if (w.status === 'IDLE' || w.status === 'BLOCKED') {
    btns.push(`<button data-action="ws-action" data-act="START" data-ver="${ver}" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">启动</button>`);
  } else if (w.status === 'ACTIVE' || w.status === 'AWAITING_INPUT') {
    btns.push(`<button data-action="ws-action" data-act="PAUSE" data-ver="${ver}" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded bg-slate-100 text-slate-700 border border-slate-200">暂停</button>`);
  } else if (w.status === 'PAUSED') {
    btns.push(`<button data-action="ws-action" data-act="RESUME" data-ver="${ver}" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">恢复</button>`);
  }

  const migrateLabel = w.status === 'UNBOUND' ? '派发' : '迁移';
  btns.push(`<button data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded bg-indigo-600 text-white">${migrateLabel}</button>`);
  btns.push(`<button data-action="del-workspace" data-id="${esc(w.workspace_id)}" class="px-2 py-1 rounded border border-rose-200 text-rose-600">删除</button>`);
  return btns.join(' ');
}

function renderWorkspaces() {
  const tbody = document.getElementById('workspaces-tbody');
  if (tbody) {
    tbody.innerHTML = state.workspaces.map(w => {
      const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100 text-slate-700' };
      const gitLabel = w.git_source?.source === 'EXTERNAL'
        ? `外部 Git: ${w.git_source.repo_url || '-'}`
        : `内置 Git (${w.git_source?.base_ref || 'main'})`;
      const policyLabel = w.retention_policy?.mode === 'GOAL_DECLARED_FILES'
        ? `白名单保留 (${(w.retention_policy.allow_globs || []).length} 规则)`
        : '仅上下文';
      const headShort = w.head_commit_sha ? w.head_commit_sha.slice(0, 8) : '--';
      const digestShort = w.context_digest_sha256 ? w.context_digest_sha256.slice(0, 8) : '--';
      return `
        <tr class="border-b border-slate-100 text-xs hover:bg-slate-50/70">
          <td class="py-3 px-4 max-w-md">
            <div class="flex items-center gap-2">
              <span class="badge-mono font-bold text-slate-900">${esc(w.workspace_id)}</span>
              <span class="font-semibold text-slate-800">${esc(w.name)}</span>
            </div>
            <div class="text-[11px] text-slate-600 truncate mt-0.5" title="${esc(w.common_goal)}">${esc(w.common_goal)}</div>
            <div class="badge-mono text-[10px] text-slate-400 truncate mt-0.5">${esc(gitLabel)} · ${esc(policyLabel)}</div>
          </td>
          <td class="py-3 px-3">
            <span class="px-2 py-0.5 rounded bg-slate-100 font-semibold">${esc(w.priority)}</span>
            <div class="text-[11px] text-slate-500 mt-1">Epoch ${w.current_epoch} · Rev ${w.context_revision}</div>
          </td>
          <td class="py-3 px-3">
            <span class="px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}">${esc(sm.label)}</span>
            ${w.pending_interaction ? '<div class="text-[10px] text-violet-700 font-semibold mt-1">⚡ 等待人工响应</div>' : ''}
            ${w.active_item_id ? `<div class="badge-mono text-[10px] text-slate-500 mt-0.5">当前项: ${esc(w.active_item_id)}</div>` : ''}
          </td>
          <td class="py-3 px-3 badge-mono">
            ${w.assigned_node_id ? `<span class="text-slate-900 font-semibold">${esc(w.assigned_node_id)}</span>` : '<span class="text-amber-600">待调度池</span>'}
          </td>
          <td class="py-3 px-3 badge-mono text-[11px] text-slate-600">
            <div>SHA: ${esc(headShort)}</div>
            <div>Digest: ${esc(digestShort)}</div>
          </td>
          <td class="py-3 px-4 text-right whitespace-nowrap">
            <div class="flex justify-end flex-wrap gap-1">${workspaceActionsHtml(w)}</div>
          </td>
        </tr>
      `;
    }).join('') || `<tr><td colspan="6" class="py-8 text-center text-xs text-slate-400">暂无匹配的工作区</td></tr>`;
  }

  const kanban = document.getElementById('workspaces-kanban-wrap');
  if (kanban) {
    kanban.innerHTML = WORKSPACE_STATES.map(st => {
      const sm = WS_STATUS_META[st];
      const list = state.workspaces.filter(w => w.status === st);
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
                <div class="font-semibold text-slate-900 truncate">${esc(w.name)}</div>
                <div class="text-[11px] text-slate-500 truncate">${esc(w.common_goal)}</div>
                <div class="text-[11px] text-slate-500 flex justify-between">
                  <span>Epoch ${w.current_epoch}</span>
                  <span class="badge-mono">${esc(w.assigned_node_id || '待分配')}</span>
                </div>
                <div class="flex gap-1 pt-1">
                  <button data-action="open-detail" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded border border-slate-200 text-[11px]">编排</button>
                  ${w.assigned_node_id ? `<button data-action="open-console" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded bg-slate-900 text-white text-[11px]">终端</button>` : `<button data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded bg-indigo-50 text-indigo-700 text-[11px] font-medium">派发</button>`}
                </div>
              </div>
            `).join('') || '<div class="text-[11px] text-slate-400 text-center py-4">空</div>'}
          </div>
        </div>
      `;
    }).join('');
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
    body.innerHTML = '<div class="text-slate-400 text-center py-8">正在加载工作区三层编排详情...</div>';
  }
  try {
    state.wsDetail = await api.getWorkspaceDetail(wsId);
    renderWsDetail();
  } catch (err) {
    toast(err.message, true);
  }
}

function closeWsDetail() {
  state.openWsId = null;
  state.wsDetail = null;
  const el = document.getElementById('ws-detail-backdrop');
  if (el) {
    el.classList.add('hidden');
    el.classList.remove('flex');
  }
}

function itemActionsHtml(it) {
  const btns = [];
  if (it.status === 'PENDING' || it.status === 'READY') {
    btns.push(`<button data-action="item-act" data-act="START" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">启动</button>`);
  }
  if (it.status === 'RUNNING' || it.status === 'AWAITING_INPUT') {
    btns.push(`<button data-action="item-act" data-act="PAUSE" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 border border-slate-200">暂停</button>`);
  }
  if (it.status === 'PAUSED' || it.status === 'SESSION_IDLE') {
    btns.push(`<button data-action="item-act" data-act="RESUME" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200">恢复</button>`);
  }
  if (it.status === 'FAILED' || it.status === 'COMPLETED' || it.status === 'SKIPPED') {
    btns.push(`<button data-action="item-act" data-act="RETRY" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded bg-sky-50 text-sky-700 border border-sky-200">重试</button>`);
  }
  if (!['COMPLETED', 'SKIPPED'].includes(it.status)) {
    btns.push(`<button data-action="item-act" data-act="SKIP" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded border border-slate-200 text-slate-600">跳过</button>`);
  }
  btns.push(`<button data-action="del-item" data-id="${esc(it.item_id)}" class="px-1.5 py-0.5 rounded border border-rose-200 text-rose-600">删除</button>`);
  return btns.join(' ');
}

function renderWsDetail() {
  const detail = state.wsDetail;
  if (!detail || !detail.workspace) return;
  const w = detail.workspace;
  const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100' };

  document.getElementById('ws-detail-title').textContent = `${w.name} (${w.workspace_id})`;
  const stBadge = document.getElementById('ws-detail-status');
  stBadge.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
  stBadge.textContent = sm.label;
  document.getElementById('ws-detail-sub').textContent = `节点 ${w.assigned_node_id || '待调度池'} · Epoch ${w.current_epoch} · Context Rev ${w.context_revision} · Goal: ${w.common_goal}`;

  const tasks = detail.tasks || [];
  const items = detail.items || [];

  const tasksHtml = tasks.map(t => {
    const tm = TASK_STATUS_META[t.status] || { label: t.status, cls: 'bg-slate-100' };
    const tItems = items.filter(it => it.task_id === t.task_id);
    const itemsHtml = tItems.map(it => {
      const im = ITEM_STATUS_META[it.status] || { label: it.status, cls: 'bg-slate-100' };
      const driver = DRIVER_MODE_META[it.driver_mode] || it.driver_mode;
      const outcomeStr = it.structured_outcome ? JSON.stringify(it.structured_outcome) : '';
      return `
        <div class="p-2.5 rounded-xl border border-slate-200 bg-white space-y-1.5">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex flex-wrap items-center gap-1.5 min-w-0">
              <span class="badge-mono text-[11px] font-bold text-indigo-700">#${it.step_index} ${esc(it.item_id)}</span>
              <span class="font-semibold text-slate-900">${esc(it.name)}</span>
              <span class="px-1.5 py-0.5 rounded-full border text-[10px] font-semibold ${im.cls}">${esc(im.label)} (${it.progress_pct}%)</span>
              <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px]">${esc(driver)}</span>
              ${it.cross_platform ? '<span class="px-1.5 py-0.5 rounded bg-cyan-50 text-cyan-700 border border-cyan-200 text-[10px]">跨平台</span>' : ''}
              ${it.resumable ? '<span class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">可续跑</span>' : ''}
            </div>
            <div class="flex flex-wrap gap-1 text-[11px]">${itemActionsHtml(it)}</div>
          </div>
          <div class="badge-mono text-[11px] text-slate-600 bg-slate-50 px-2 py-1 rounded border border-slate-100 break-all">$ ${esc(it.exec_command)}</div>
          ${it.depends_on?.length ? `<div class="text-[10px] text-slate-500">前置依赖: <span class="badge-mono">${esc(it.depends_on.join(', '))}</span></div>` : ''}
          ${outcomeStr ? `<div class="badge-mono text-[10px] text-emerald-800 bg-emerald-50/60 border border-emerald-200 rounded px-2 py-1 break-all">Outcome: ${esc(outcomeStr)}</div>` : ''}
          ${it.last_error ? `<div class="text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded px-2 py-1">${esc(it.last_error)}</div>` : ''}
        </div>
      `;
    }).join('') || '<div class="text-slate-400 text-center py-3 border border-dashed rounded-xl">该阶段暂无 TaskItem 执行项</div>';

    return `
      <div class="p-3.5 rounded-2xl border border-slate-200 bg-slate-50 space-y-2.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-2">
            <span class="badge-mono font-bold text-slate-900">L2 #${t.seq_order} ${esc(t.task_id)}</span>
            <span class="font-bold text-slate-800">${esc(t.name)}</span>
            <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${tm.cls}">${esc(tm.label)} · ${t.progress_pct}%</span>
          </div>
          <div class="flex items-center gap-1.5">
            <button data-action="del-work-task" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded border border-rose-200 bg-white text-rose-600 text-[11px]">删除阶段</button>
          </div>
        </div>
        ${t.goal_description ? `<div class="text-[11px] text-slate-600">${esc(t.goal_description)}</div>` : ''}
        <div class="space-y-2">${itemsHtml}</div>

        <form data-add-item-form="1" data-ws-id="${esc(w.workspace_id)}" data-task-id="${esc(t.task_id)}" class="pt-2 border-t border-slate-200/80 grid grid-cols-12 gap-1.5 items-center">
          <input name="name" required placeholder="新增执行项名称 *" class="col-span-3 px-2 py-1.5 border border-slate-200 rounded-lg bg-white" />
          <input name="exec_command" required placeholder="执行命令 (exec_command) *" class="col-span-4 px-2 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
          <select name="driver_mode" class="col-span-2 px-1.5 py-1.5 border border-slate-200 rounded-lg bg-white">
            <option value="PTY_CONSOLE">PTY 终端</option>
            <option value="STRUCTURED_IPC">结构化 IPC</option>
          </select>
          <input name="depends_on" placeholder="依赖 item_id (逗号)" class="col-span-2 px-2 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
          <button type="submit" class="col-span-1 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold">+ 项</button>
        </form>
      </div>
    `;
  }).join('') || '<div class="text-slate-400 text-center py-6 border border-dashed rounded-xl">暂无阶段任务 (WorkTask)</div>';

  const body = document.getElementById('ws-detail-body');
  if (!body) return;
  body.innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 grid grid-cols-2 sm:grid-cols-4 gap-3">
      <div><div class="text-[11px] text-slate-500">当前 Head SHA</div><div class="badge-mono font-semibold truncate">${esc(w.head_commit_sha || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">上下文三摘要</div><div class="badge-mono font-semibold truncate">${esc(w.context_digest_sha256 || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">资源配额</div><div class="font-semibold">${w.required_slots} 槽位 · ${w.disk_quota_mb} MB</div></div>
      <div><div class="text-[11px] text-slate-500">当前活跃执行项</div><div class="badge-mono font-semibold">${esc(w.active_item_id || '--')}</div></div>
      ${w.last_error ? `<div class="col-span-full text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded-lg px-2.5 py-1.5">${esc(w.last_error)}</div>` : ''}
    </div>

    <div class="space-y-3">
      <div class="flex items-center justify-between">
        <h4 class="font-bold text-slate-800">阶段任务与串行执行项 (WorkTask → TaskItem)</h4>
        <div class="flex gap-1.5">${workspaceActionsHtml(w)}</div>
      </div>
      ${tasksHtml}
    </div>

    <form data-add-task-form="1" data-ws-id="${esc(w.workspace_id)}" class="p-3.5 rounded-2xl border border-dashed border-indigo-300 bg-indigo-50/40 grid grid-cols-12 gap-2 items-center">
      <input name="name" required placeholder="新增阶段任务名称 *" class="col-span-4 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
      <input name="goal_description" placeholder="阶段目标说明..." class="col-span-5 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
      <select name="priority" class="col-span-1 px-1.5 py-1.5 border border-slate-200 rounded-lg bg-white">
        <option value="P0">P0</option>
        <option value="P1" selected>P1</option>
        <option value="P2">P2</option>
        <option value="P3">P3</option>
      </select>
      <button type="submit" class="col-span-2 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold">+ 新增阶段</button>
    </form>
  `;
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

function setSseBadge(label, cls) {
  const el = document.getElementById('lc-sse-badge');
  if (!el) return;
  el.textContent = label;
  el.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${cls}`;
}

function renderConsoleOutput() {
  const lc = state.liveConsole;
  const container = document.getElementById('lc-output');
  if (!container) return;

  const html = lc.chunks.map(c => {
    if (c.channel === 'SYSTEM_EVENT') {
      return `<div class="text-amber-300 text-[11px] my-1">[系统] ${esc(c.text)}</div>`;
    }
    if (c.channel === 'STDERR') {
      return `<span class="text-rose-300">${renderAnsiHtml(c.text)}</span>`;
    }
    return `<span>${renderAnsiHtml(c.text)}</span>`;
  }).join('');

  container.innerHTML = html || '<span class="text-slate-500">等待任务输出流...</span>';

  const truncBanner = document.getElementById('lc-truncation-banner');
  if (truncBanner) {
    if (lc.truncationMsg) {
      truncBanner.textContent = lc.truncationMsg;
      truncBanner.classList.remove('hidden');
    } else if (lc.oldestBufferedSeq > 1) {
      truncBanner.textContent = `历史日志已截断：仅保留自 seq #${lc.oldestBufferedSeq} 起的近期缓冲（2MB 环形缓冲窗口）`;
      truncBanner.classList.remove('hidden');
    } else {
      truncBanner.classList.add('hidden');
    }
  }

  if (document.getElementById('lc-autoscroll')?.checked) {
    container.scrollTop = container.scrollHeight;
  }
}

function renderConsoleInteraction() {
  const bar = document.getElementById('lc-interaction-bar');
  if (!bar) return;
  const inter = state.liveConsole.pendingInteraction;
  if (!inter) {
    bar.classList.add('hidden');
    bar.innerHTML = '';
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
      ${isSecret ? '<div class="text-[11px] text-violet-700">🔒 已启用 secret 模式：输入内容遮罩显示且不会写入终端输出环或检查点日志。</div>' : ''}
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

  bar.innerHTML = `
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="font-bold text-violet-900">⚡ 等待交互响应 (${esc(inter.item_id)})</div>
      <span class="badge-mono text-[10px] text-violet-600">interaction: ${esc(inter.interaction_id)}</span>
    </div>
    <div class="text-slate-800 font-medium">${esc(inter.prompt_message)}</div>
    ${controlsHtml}
  `;
}

function appendConsoleChunk(chunk) {
  const lc = state.liveConsole;
  if (!chunk || typeof chunk.seq !== 'number') return;
  if (lc.chunks.some(c => c.seq === chunk.seq)) return;
  lc.chunks.push(chunk);
  if (lc.chunks.length > 1500) {
    lc.chunks.splice(0, lc.chunks.length - 1500);
  }
  if (chunk.seq > lc.lastSeq) lc.lastSeq = chunk.seq;
  renderConsoleOutput();
}

function disconnectConsoleSse() {
  if (state.liveConsole.reconnectTimer) {
    clearTimeout(state.liveConsole.reconnectTimer);
    state.liveConsole.reconnectTimer = null;
  }
  if (state.liveConsole.sse) {
    try {
      state.liveConsole.sse.close();
    } catch (_) {}
    state.liveConsole.sse = null;
  }
}

function scheduleConsoleReconnect(wsId, baseReason) {
  if (state.liveConsole.wsId !== wsId) return;
  if (state.liveConsole.reconnectAttempts >= 5) {
    setSseBadge(`${baseReason} (请点击重连)`, 'border-rose-200 bg-rose-50 text-rose-700');
    return;
  }
  state.liveConsole.reconnectAttempts += 1;
  const attempt = state.liveConsole.reconnectAttempts;
  const delayMs = 1500 * attempt;
  setSseBadge(`${baseReason}，${(delayMs / 1000).toFixed(1)}s 后重连 (${attempt}/5)...`, 'border-amber-200 bg-amber-50 text-amber-700');
  state.liveConsole.reconnectTimer = setTimeout(() => {
    state.liveConsole.reconnectTimer = null;
    if (state.liveConsole.wsId === wsId) {
      connectConsoleSse(true);
    }
  }, delayMs);
}

async function connectConsoleSse(isRetry = false) {
  const wsId = state.liveConsole.wsId;
  if (!wsId) return;
  disconnectConsoleSse();
  if (!isRetry) {
    state.liveConsole.reconnectAttempts = 0;
  }
  setSseBadge('签发 Ticket...', 'border-amber-200 bg-amber-50 text-amber-700');

  try {
    const { ticket } = await api.issueStreamTicket(wsId);
    if (state.liveConsole.wsId !== wsId) return;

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

    es.addEventListener('state_changed', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (typeof data.epoch === 'number') state.liveConsole.epoch = data.epoch;
        if (data.active_item_id) state.liveConsole.activeItemId = data.active_item_id;
        if (data.workspace_status !== 'AWAITING_INPUT') {
          state.liveConsole.pendingInteraction = null;
          renderConsoleInteraction();
        }
        document.getElementById('lc-ws-badge').textContent = `${wsId} · Epoch ${state.liveConsole.epoch} · ${data.workspace_status || ''}`;
        refreshData();
      } catch (_) {}
    });

    es.addEventListener('awaiting_input', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (data?.interaction) {
          state.liveConsole.pendingInteraction = data.interaction;
          renderConsoleInteraction();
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
          if (data.message.includes('truncated') || data.message.includes('截断')) {
            state.liveConsole.truncationMsg = data.message;
          }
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

async function openLiveConsole(wsId) {
  const ws = state.allWorkspaces.find(w => w.workspace_id === wsId) || state.wsDetail?.workspace;
  state.liveConsole = {
    wsId,
    epoch: ws?.current_epoch || 1,
    activeItemId: ws?.active_item_id || null,
    driverMode: 'PTY_CONSOLE',
    pendingInteraction: ws?.pending_interaction || null,
    chunks: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    truncationMsg: '',
    sse: null,
    reconnectTimer: null,
    reconnectAttempts: 0,
  };
  document.getElementById('lc-title').textContent = `Live Attach Console · ${ws?.name || wsId}`;
  document.getElementById('lc-ws-badge').textContent = `${wsId} · Epoch ${state.liveConsole.epoch}`;
  document.getElementById('lc-mode-badge').textContent = '同步快照中...';
  openModal('live-console-modal');
  renderConsoleOutput();
  renderConsoleInteraction();

  try {
    const snap = await api.getWorkspaceRuntime(wsId, 200);
    if (state.liveConsole.wsId !== wsId) return;
    state.liveConsole.epoch = snap.epoch || state.liveConsole.epoch;
    state.liveConsole.activeItemId = snap.active_item_id || state.liveConsole.activeItemId;
    state.liveConsole.driverMode = snap.driver_mode || 'PTY_CONSOLE';
    state.liveConsole.oldestBufferedSeq = snap.oldest_buffered_seq || 0;
    state.liveConsole.chunks = Array.isArray(snap.recent_output_tail) ? [...snap.recent_output_tail] : [];
    state.liveConsole.lastSeq = snap.latest_output_seq || (state.liveConsole.chunks.at(-1)?.seq || 0);
    state.liveConsole.pendingInteraction = snap.pending_interaction || state.liveConsole.pendingInteraction;

    document.getElementById('lc-ws-badge').textContent = `${wsId} · Epoch ${state.liveConsole.epoch} · 节点 ${snap.node_id}`;
    document.getElementById('lc-mode-badge').textContent = DRIVER_MODE_META[state.liveConsole.driverMode] || state.liveConsole.driverMode;
    renderConsoleOutput();
    renderConsoleInteraction();
    await connectConsoleSse();
  } catch (err) {
    setSseBadge(`运行时未就绪: ${err.message}`, 'border-amber-200 bg-amber-50 text-amber-700');
  }
}

function closeLiveConsole() {
  disconnectConsoleSse();
  state.liveConsole.wsId = null;
  closeModal('live-console-modal');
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

// ---------------------------------------------------------------------------
// Context & Artifacts Inspector Drawer
// ---------------------------------------------------------------------------

async function openContextDrawer(wsId, selectedFile = null) {
  state.openCtxWsId = wsId;
  const el = document.getElementById('context-drawer-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
  document.getElementById('ctx-drawer-title').textContent = `上下文与产物浏览器 · ${wsId}`;
  document.getElementById('ctx-drawer-sub').textContent = '正在读取控制面 Builtin-Git 权威提交...';
  const body = document.getElementById('ctx-drawer-body');
  if (body) body.innerHTML = '<div class="text-slate-400 text-center py-8">加载中...</div>';

  try {
    const data = await api.getWorkspaceContext(wsId, selectedFile);
    state.ctxData = data;
    renderContextDrawer();
  } catch (err) {
    if (body) body.innerHTML = `<div class="p-4 rounded-xl bg-rose-50 border border-rose-200 text-rose-700">${esc(err.message)}</div>`;
  }
}

function closeContextDrawer() {
  state.openCtxWsId = null;
  state.ctxData = null;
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
  document.getElementById('ctx-drawer-sub').textContent = `Commit ${data.commit_sha || '--'} · Context Rev ${data.context_revision}`;

  const outcomesEntries = Object.entries(data.outcomes || {});
  const files = data.files || [];

  body.innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="font-bold text-slate-800">.taskflow/context.json 权威上下文</div>
      <pre class="bg-slate-900 text-slate-100 p-3 rounded-lg font-mono text-[11px] overflow-x-auto max-h-60">${esc(data.context_json ? JSON.stringify(data.context_json, null, 2) : '尚无提交的 context.json')}</pre>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="font-bold text-slate-800">结构化产物摘要 (.taskflow/outcomes/*.json · ${outcomesEntries.length} 份)</div>
      ${outcomesEntries.map(([name, val]) => `
        <div class="p-2.5 rounded-lg bg-white border border-slate-200 space-y-1">
          <div class="badge-mono font-semibold text-indigo-700">${esc(name)}</div>
          <pre class="text-[11px] font-mono text-slate-700 overflow-x-auto">${esc(JSON.stringify(val, null, 2))}</pre>
        </div>
      `).join('') || '<div class="text-slate-400">暂无结构化 outcome 文件</div>'}
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="font-bold text-slate-800">提交树留存文件清单 (${files.length} 个文件 · 点击预览)</div>
      <div class="grid grid-cols-1 sm:grid-cols-2 gap-1.5 max-h-52 overflow-y-auto">
        ${files.map(f => `
          <button type="button" data-action="preview-ctx-file" data-ws-id="${esc(data.workspace_id)}" data-file="${esc(f.path)}" class="px-2.5 py-1.5 rounded-lg border text-left flex items-center justify-between gap-2 ${data.selected_file === f.path ? 'border-indigo-400 bg-indigo-50 text-indigo-800' : 'border-slate-200 bg-white hover:bg-slate-50'}">
            <span class="badge-mono truncate">${esc(f.path)}</span>
            <span class="text-[10px] text-slate-400 shrink-0">${esc(formatBytes(f.size_bytes))}</span>
          </button>
        `).join('') || '<div class="text-slate-400 col-span-full">该提交树为空</div>'}
      </div>
      ${data.selected_file ? `
        <div class="pt-2 space-y-1">
          <div class="badge-mono font-semibold text-slate-800">文件预览: ${esc(data.selected_file)}</div>
          <pre class="bg-slate-900 text-slate-100 p-3 rounded-lg font-mono text-[11px] overflow-x-auto max-h-72">${esc(data.selected_file_content ?? '(无法以 UTF-8 预览或文件为空)')}</pre>
        </div>
      ` : ''}
    </div>
  `;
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
    const hdrVer = document.getElementById('header-version-badge');
    if (sbVer) sbVer.textContent = `Control Console v${us.control_version}`;
    if (hdrVer) hdrVer.textContent = `v${us.control_version}`;
  }
  if (!us) {
    el.innerHTML = `
      <div class="flex flex-wrap items-center justify-between gap-3 text-xs">
        <div class="flex items-center gap-2 text-slate-600">
          <span class="font-semibold text-slate-900">版本与在线升级</span>
          <span class="text-slate-400">正在同步集群版本信息...</span>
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
    : '<span class="text-slate-400">尚未拉取 Release 缓存</span>';
  const idleUpgradeable = (us.nodes || []).filter(n => n.update_available && n.can_upgrade && !n.active_job);
  const outdatedTotal = (us.nodes || []).filter(n => n.update_available).length;
  const legacyNodes = (us.nodes || []).filter(n => !n.current_version);
  const ctrlActive = us.control_active_job;
  const ctrlJobMeta = ctrlActive
    ? (UPDATE_JOB_META[ctrlActive.status] || { label: ctrlActive.status, cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' })
    : null;
  const canUpgradeCtrl = Boolean(us.control_update_available && us.control_active_migrations === 0 && !ctrlActive);
  const ctrlBtnTitle = !us.control_update_available
    ? 'Control 已是最新版本'
    : us.control_active_migrations > 0
      ? `仍有 ${us.control_active_migrations} 个进行中的迁移工单，请稍后升级`
      : ctrlActive
        ? `升级任务 ${ctrlActive.job_id} 进行中`
        : '执行 SQLite 备份并重启升级 Control';

  let clusterNodeSummaryBadge = '';
  if (outdatedTotal > 0) {
    clusterNodeSummaryBadge = `<span class="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">待升级节点 ${outdatedTotal} 台（空闲可升 ${idleUpgradeable.length} 台）</span>`;
  } else if (legacyNodes.length > 0) {
    clusterNodeSummaryBadge = `<span class="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">含 ${legacyNodes.length} 台旧版节点（未上报版本，需手动升级）</span>`;
  } else if (latest) {
    clusterNodeSummaryBadge = '<span class="px-2 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 text-[11px]">全部节点已是最新</span>';
  }

  el.innerHTML = `
    <div class="flex flex-wrap items-center justify-between gap-3">
      <div class="flex flex-wrap items-center gap-2.5 text-xs">
        <span class="font-bold text-slate-900">集群版本与在线升级</span>
        <span class="px-2 py-0.5 rounded-lg bg-slate-100 text-slate-700 border border-slate-200 badge-mono">
          Control v${esc(us.control_version)} (${esc(us.control_platform)})
        </span>
        ${hostingBadgeHtml(us.control_hosting_mode)}
        ${ctrlJobMeta ? `<span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${ctrlJobMeta.cls}">Control: ${esc(ctrlJobMeta.label)}</span>` : ''}
        <span class="text-slate-300">|</span>
        <span class="text-slate-600">GitHub 最新: ${latestLabel}</span>
        ${clusterNodeSummaryBadge}
        ${us.last_checked_at ? `<span class="text-[11px] text-slate-400">检查于 ${esc(us.last_checked_at)}</span>` : ''}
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
          ${us.control_update_available && latest ? `升级 Control -> v${esc(latest.version)}` : 'Control 已最新'}
        </button>
        <button data-action="upgrade-idle-nodes" type="button" ${idleUpgradeable.length > 0 ? '' : 'disabled'} class="px-3 py-1.5 rounded-lg font-medium ${idleUpgradeable.length > 0 ? 'bg-emerald-600 text-white hover:bg-emerald-700' : 'bg-slate-100 text-slate-400 border border-slate-200 cursor-not-allowed'}">
          升级全部空闲节点 (${idleUpgradeable.length})
        </button>
        <button data-action="open-update-drawer" type="button" class="px-3 py-1.5 rounded-lg border border-slate-200 hover:bg-slate-50 font-medium">
          更新记录 (${(us.recent_jobs || []).length})
        </button>
      </div>
    </div>
  `;
}

function renderTopology() {
  const poolWorkspaces = state.allWorkspaces.filter(w => !w.assigned_node_id && w.status !== 'COMPLETED');
  document.getElementById('pool-count').textContent = `${poolWorkspaces.length} 个待派发工作区`;
  document.getElementById('pending-pool-grid').innerHTML = poolWorkspaces.map(w => `
    <div draggable="true" data-drag-workspace="${esc(w.workspace_id)}" class="p-3 rounded-xl border border-amber-200 bg-amber-50/50 cursor-grab space-y-1 text-xs">
      <div class="flex items-center justify-between">
        <span class="badge-mono font-bold text-amber-800">${esc(w.workspace_id)}</span>
        <span class="px-1.5 py-0.5 rounded bg-white border border-amber-200">${esc(w.priority)} · ${w.required_slots} 槽位</span>
      </div>
      <div class="font-semibold text-slate-900">${esc(w.name)}</div>
      <div class="flex items-center justify-between pt-1">
        <span class="text-[11px] text-slate-500">${esc((w.affinity_tags || []).join(', ') || '通用标签')}</span>
        <button data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-indigo-600 text-white">派发</button>
      </div>
    </div>
  `).join('') || '<div class="col-span-full text-xs text-slate-400 py-3 text-center border border-dashed rounded-xl">待调度工作区池为空</div>';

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
      ? disks.map(d => `${d.name || d.mount_point}${d.is_workspace ? '[工作区]' : ''}: ${formatDiskMb(d.used_mb)} / ${formatDiskMb(d.total_mb)}`).join('\n')
      : `${formatDiskMb(n.disk_used_mb)} / ${formatDiskMb(n.disk_total_mb)}`;
    const osLabel = hi.os_name || hi.os_family || '待心跳上报 OS';
    const cpuArch = hi.cpu_cores ? `${hi.cpu_cores} vCPU · ${hi.arch || '--'}` : (hi.arch || 'CPU 待采集');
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

    let upgradeControlHtml = '';
    if (updJobMeta) {
      upgradeControlHtml = `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${updJobMeta.cls}">${esc(updJobMeta.label)} (${esc(updJob.job_id)})</span>`;
    } else if (upd?.update_available && latestVersion) {
      if (upd.can_upgrade) {
        upgradeControlHtml = `<button data-action="upgrade-node" data-id="${esc(n.node_id)}" type="button" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 text-[11px] font-medium">升级 Agent -> v${esc(latestVersion)}</button>`;
      } else {
        const reason = upd.block_reason || `节点仍在托管 ${hostedCnt} 个工作区，请先排空`;
        upgradeControlHtml = `
          <button disabled type="button" title="${esc(reason)}" class="px-2.5 py-1 rounded-lg bg-slate-100 text-slate-400 border border-slate-200 text-[11px] cursor-not-allowed">
            需先排空 (${hostedCnt})
          </button>
          ${n.admin_status !== 'DRAINING' && hostedCnt > 0 ? `<button data-action="drain-node" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg border border-amber-300 bg-amber-50 text-amber-700 hover:bg-amber-100 text-[11px] font-medium">置为排空</button>` : ''}
        `;
      }
    } else if (latestVersion && currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">版本已最新</span>';
    } else if (!currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">旧版 Agent（未上报版本）</span>';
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
            </div>
            <div class="badge-mono text-[11px] text-slate-500 mt-0.5 truncate">${esc(n.endpoint)} · ${esc(n.zone)}</div>
            <div class="flex flex-wrap gap-1 mt-1.5">
              ${(n.capability_tags || []).map(tag => `<span class="px-1.5 py-0.5 rounded bg-slate-100 text-[10px] text-slate-600">${esc(tag)}</span>`).join('')}
            </div>
          </div>
          <div class="flex flex-wrap items-center gap-1.5 shrink-0">
            <button data-action="view-host" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg bg-blue-50 text-blue-700 border border-blue-200 hover:bg-blue-100 text-xs font-medium">主机配置</button>
            <select data-action="node-admin" data-id="${esc(n.node_id)}" class="text-xs border border-slate-200 rounded-lg px-2 py-1 bg-white">
              <option value="ONLINE" ${n.admin_status === 'ONLINE' ? 'selected' : ''}>在线</option>
              <option value="DRAINING" ${n.admin_status === 'DRAINING' ? 'selected' : ''}>排空中</option>
              <option value="OFFLINE" ${n.admin_status === 'OFFLINE' ? 'selected' : ''}>已下线</option>
            </select>
            <button data-action="del-node" data-id="${esc(n.node_id)}" class="px-2 py-1 rounded-lg border border-rose-200 text-rose-600 text-xs">注销</button>
          </div>
        </div>

        <!-- Hardware Summary Chips -->
        <div class="flex flex-wrap items-center gap-1.5 text-[11px] bg-slate-50 border border-slate-100 rounded-xl px-2.5 py-2">
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">${osIcon(hi.os_family)} ${esc(osLabel)}</span>
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">⚙ ${esc(cpuArch)}</span>
          <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">💾 RAM ${esc(memTotal)}</span>
          ${primaryIp ? `<span class="badge-mono px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">🌐 ${esc(primaryIp)}</span>` : ''}
          ${currentVer ? `<span class="badge-mono px-2 py-0.5 rounded bg-white border ${upd?.update_available ? 'border-amber-300 text-amber-700 bg-amber-50' : 'border-slate-200 text-slate-500'}">Agent v${esc(currentVer)}${upd?.update_available && latestVersion ? ` -> v${esc(latestVersion)}` : ''}</span>` : ''}
          ${hostingBadgeHtml(hostingMode)}
        </div>

        ${upgradeControlHtml ? `<div class="flex flex-wrap items-center justify-between gap-2 px-2.5 py-1.5 rounded-xl bg-slate-50 border border-slate-100 text-[11px]"><span class="text-slate-500">在线版本维护</span><div class="flex flex-wrap items-center gap-1.5">${upgradeControlHtml}</div></div>` : ''}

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
                <span class="text-slate-400 ml-1">(Epoch ${w.current_epoch} · rev ${w.context_revision})</span>
              </div>
              <div class="flex gap-1 shrink-0">
                <button data-action="open-console" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-slate-900 text-white">终端</button>
                <button data-action="view-states" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white">快照</button>
                <button data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 font-medium">迁移</button>
              </div>
            </div>
          `).join('') || '<div class="text-xs text-slate-400 py-4 text-center border border-dashed rounded-xl">拖拽工作区卡片至此节点执行</div>'}
        </div>
      </div>
    `;
  }).join('') || '<div class="col-span-full bg-white p-8 rounded-2xl border text-center text-xs text-slate-400">暂无已注册的计算节点，请点击右上角“+ 接入节点”</div>';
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

  document.getElementById('host-drawer-body').innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800 flex items-center justify-between">
        <span>基础标识</span>
        <span class="badge-mono text-[11px] text-slate-500">最近心跳: ${esc(node.last_heartbeat_at || '--')}</span>
      </div>
      <div class="grid grid-cols-2 gap-3">
        <div><div class="text-[11px] text-slate-500">节点 ID</div><div class="badge-mono font-semibold text-slate-900">${esc(node.node_id)}</div></div>
        <div><div class="text-[11px] text-slate-500">主机名 (Hostname)</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.hostname || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">RPC Endpoint</div><div class="badge-mono font-semibold text-slate-900 break-all">${esc(node.endpoint)}</div></div>
        <div><div class="text-[11px] text-slate-500">宿主机运行时长</div><div class="font-semibold text-slate-900">${esc(formatUptime(hi.boot_uptime_secs))}</div></div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800 flex items-center justify-between">
        <span>操作系统与工具链</span>
        <span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-[11px]">${osIcon(hi.os_family)} ${esc(hi.os_family || '--')}</span>
      </div>
      <div class="grid grid-cols-2 gap-3">
        <div><div class="text-[11px] text-slate-500">操作系统名称</div><div class="font-semibold text-slate-900">${esc(hi.os_name || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">系统 / 内核版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.os_version || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">CPU 架构</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.arch || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">Git 版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.git_version || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">Agent 版本</div><div class="badge-mono font-semibold text-slate-900">${esc(hi.agent_version ? `v${hi.agent_version}` : '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">托管模式</div><div class="mt-0.5">${hostingBadgeHtml(hi.hosting_mode)}</div></div>
        <div><div class="text-[11px] text-slate-500">上报序号 (Seq)</div><div class="badge-mono font-semibold text-slate-900">#${node.last_report_seq}</div></div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2.5">
      <div class="font-bold text-slate-800">计算与存储资源</div>
      <div class="grid grid-cols-2 gap-3">
        <div class="col-span-2"><div class="text-[11px] text-slate-500">CPU 型号</div><div class="font-semibold text-slate-900">${esc(hi.cpu_model || '--')}</div></div>
        <div><div class="text-[11px] text-slate-500">逻辑核数 / 实时负载</div><div class="font-semibold text-slate-900">${hi.cpu_cores || '--'} 核 (${node.cpu_usage_pct.toFixed(1)}%)</div></div>
        <div><div class="text-[11px] text-slate-500">物理内存总计 / 使用率</div><div class="font-semibold text-slate-900">${esc(formatMemoryMb(hi.mem_total_mb))} (${node.mem_usage_pct.toFixed(1)}%)</div></div>
        <div><div class="text-[11px] text-slate-500">工作区磁盘已用 / 总量</div><div class="font-semibold text-slate-900">${esc(formatDiskMb(node.disk_used_mb))} / ${esc(formatDiskMb(node.disk_total_mb))}</div></div>
        <div><div class="text-[11px] text-slate-500">并发槽位 (已用/预留/最大)</div><div class="font-semibold text-slate-900">${node.used_slots} / ${node.reserved_slots || 0} / ${node.max_slots}</div></div>
      </div>
      ${Array.isArray(hi.disks) && hi.disks.length > 0 ? `
        <div class="pt-2 border-t border-slate-200/80 space-y-1.5">
          <div class="text-[11px] text-slate-500 font-medium">磁盘分区明细 (${hi.disks.length} 个本地分区)</div>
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
          ${(node.capability_tags || []).map(t => `<span class="px-2 py-0.5 rounded bg-white border border-slate-200 text-slate-700">${esc(t)}</span>`).join('') || '<span class="text-slate-400">无标签</span>'}
        </div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-rose-200 bg-rose-50/40 space-y-2">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="font-bold text-slate-800">一键卸载该节点</span>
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
}

function openHostDrawer(nodeId) {
  state.openHostNodeId = nodeId;
  renderHostDrawer(nodeId);
  const el = document.getElementById('host-drawer-backdrop');
  if (el) {
    el.classList.remove('hidden');
    el.classList.add('flex');
  }
}

function closeHostDrawer() {
  state.openHostNodeId = null;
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
  const releaseCard = latest
    ? `
      <div class="p-3.5 rounded-xl border border-indigo-200 bg-indigo-50/50 space-y-2">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="font-bold text-slate-900">最新缓存 Release: ${esc(latest.tag)} (v${esc(latest.version)})</div>
          <span class="text-[11px] text-slate-500">${esc(latest.published_at || us.last_checked_at || '--')}</span>
        </div>
        <div class="text-slate-600">${esc(latest.notes_summary || 'GitHub Release 离线校验包已就绪')}</div>
        <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-500">
          <span>仓库: <span class="badge-mono">${esc(us.github_repo)}</span> · 最低兼容 Control: <span class="badge-mono">v${esc(latest.min_compatible_control_version || '0.1.0')}</span></span>
          ${safeNotesUrl ? `<a href="${esc(safeNotesUrl)}" target="_blank" rel="noopener noreferrer" class="text-indigo-700 font-medium hover:underline">查看 GitHub Release ↗</a>` : ''}
        </div>
      </div>
    `
    : '<div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 text-slate-500">尚未检查到 GitHub Release 缓存，请点击“检查更新”。</div>';

  const jobs = us.recent_jobs || [];
  const jobsHtml = jobs.map(j => {
    const jm = UPDATE_JOB_META[j.status] || { label: j.status, cls: 'bg-slate-100 text-slate-700 border-slate-200' };
    return `
      <div class="p-3 rounded-xl border border-slate-200 bg-white space-y-1.5">
        <div class="flex flex-wrap items-center justify-between gap-2">
          <div class="flex flex-wrap items-center gap-1.5">
            <span class="badge-mono font-bold text-slate-800">${esc(j.job_id)}</span>
            <span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 text-[10px] font-semibold">${esc(j.role)}</span>
            <span class="badge-mono text-slate-700">${esc(j.target_id)}</span>
            ${hostingBadgeHtml(j.hosting_mode)}
          </div>
          <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${jm.cls}">${esc(jm.label)}</span>
        </div>
        <div class="flex flex-wrap items-center justify-between gap-2 text-[11px] text-slate-600">
          <span>版本: <span class="badge-mono">v${esc(j.from_version)} -> v${esc(j.to_version)}</span> (${esc(j.platform)})</span>
          <span class="badge-mono text-slate-400">${esc(j.started_at)}${j.finished_at ? ` -> ${esc(j.finished_at)}` : ''}</span>
        </div>
        ${j.backup_path ? `<div class="text-[11px] text-slate-500 truncate">备份: <span class="badge-mono">${esc(j.backup_path)}</span></div>` : ''}
        ${j.error_detail ? `<div class="text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded-lg px-2 py-1">${esc(j.error_detail)}</div>` : ''}
      </div>
    `;
  }).join('') || '<div class="text-slate-400 text-center py-6 border border-dashed rounded-xl">暂无在线升级执行记录</div>';

  body.innerHTML = `${releaseCard}<div class="space-y-2"><div class="font-bold text-slate-800">升级审计工单 (${jobs.length})</div>${jobsHtml}</div>`;
}

function renderMigrations() {
  const tbody = document.getElementById('migrations-tbody');
  if (!tbody) return;
  tbody.innerHTML = state.migrations.map(m => {
    const pm = PHASE_META[m.phase] || { label: m.phase, cls: 'bg-slate-100' };
    const actionLabel = ACTION_META[m.action_type] || m.action_type;
    const modeLabel = MODE_META[m.migration_mode] || m.migration_mode;
    const shaShort = m.sealed_commit_sha ? m.sealed_commit_sha.slice(0, 8) : '--';
    const digestShort = m.sealed_context_digest ? m.sealed_context_digest.slice(0, 8) : '--';
    const dur = formatDuration(m.started_at, m.finished_at);
    return `
      <tr class="border-b border-slate-100 text-xs hover:bg-slate-50">
        <td class="py-2.5 px-4">
          <div class="badge-mono font-semibold text-slate-800">${esc(m.order_id)}</div>
          <div class="badge-mono text-[11px] text-slate-400">${esc(m.started_at)}</div>
        </td>
        <td class="py-2.5 px-3">
          <div class="font-semibold text-indigo-700">${esc(actionLabel)}</div>
          <div class="text-[11px] text-slate-500">${esc(modeLabel)}</div>
        </td>
        <td class="py-2.5 px-3">
          <div class="badge-mono font-semibold">${esc(m.workspace_id)}</div>
          <div class="text-[11px] text-slate-500">Epoch ${m.from_epoch} → ${m.to_epoch} (Rev ${m.base_context_revision} → ${m.sealed_context_revision ?? '-'})</div>
        </td>
        <td class="py-2.5 px-3 badge-mono">${esc(m.source_node_id || '待调度池')} → <strong>${esc(m.target_node_id || '待调度池')}</strong></td>
        <td class="py-2.5 px-3"><span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${pm.cls}">${esc(pm.label)}</span></td>
        <td class="py-2.5 px-3 badge-mono text-[11px] text-slate-500">
          <div class="text-slate-700 font-semibold">${esc(dur)}</div>
          <div>SHA ${esc(shaShort)} · ${esc(digestShort)}</div>
        </td>
        <td class="py-2.5 px-4 text-slate-600">
          <div>${esc(m.reason || '-')}</div>
          ${m.error_detail ? `<div class="text-rose-600 text-[11px] mt-0.5">${esc(m.error_detail)}</div>` : ''}
        </td>
      </tr>
    `;
  }).join('') || `<tr><td colspan="7" class="py-8 text-center text-xs text-slate-400">暂无迁移记录</td></tr>`;
}

function bindDynamicDragAndDrop() {
  document.querySelectorAll('[data-drag-workspace]').forEach(el => {
    el.addEventListener('dragstart', e => {
      state.draggedWorkspaceId = el.dataset.dragWorkspace;
      e.dataTransfer.setData('text/plain', state.draggedWorkspaceId);
    });
  });

  document.querySelectorAll('.node-dropzone').forEach(zone => {
    zone.addEventListener('dragover', e => {
      e.preventDefault();
      zone.classList.add('drop-zone-active');
    });
    zone.addEventListener('dragleave', () => zone.classList.remove('drop-zone-active'));
    zone.addEventListener('drop', async e => {
      e.preventDefault();
      zone.classList.remove('drop-zone-active');
      const wsId = state.draggedWorkspaceId || e.dataTransfer.getData('text/plain');
      const targetNodeId = zone.dataset.dropNode;
      if (!wsId || !targetNodeId) return;
      try {
        await api.migrateWorkspace(wsId, {
          target_node_id: targetNodeId,
          mode: 'LIVE_CHECKPOINT',
          operator: 'workbench-user',
          reason: '节点拓扑拖拽迁移',
          force_takeover: false,
        });
        toast(`已下发迁移：${wsId} → ${targetNodeId}`);
        refreshData();
      } catch (err) {
        toast(err.message, true);
      }
    });
  });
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
  state.workspaceViewMode = 'table';
  document.getElementById('workspaces-table-wrap').classList.remove('hidden');
  document.getElementById('workspaces-kanban-wrap').classList.add('hidden');
  document.getElementById('view-table-btn').className = 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium';
  document.getElementById('view-kanban-btn').className = 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
});

document.getElementById('view-kanban-btn')?.addEventListener('click', () => {
  state.workspaceViewMode = 'kanban';
  document.getElementById('workspaces-table-wrap').classList.add('hidden');
  document.getElementById('workspaces-kanban-wrap').classList.remove('hidden');
  document.getElementById('view-kanban-btn').className = 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium';
  document.getElementById('view-table-btn').className = 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
});

document.getElementById('open-create-workspace-btn')?.addEventListener('click', () => openModal('create-workspace-modal'));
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

document.getElementById('ws-git-source-mode')?.addEventListener('change', e => {
  const isExt = e.target.value === 'external';
  const extWrap = document.getElementById('ws-ext-git-fields');
  if (extWrap) extWrap.classList.toggle('hidden', !isExt);
  const extInput = document.querySelector('#new-workspace-form input[name="external_repo_url"]');
  if (extInput) extInput.required = isExt;
});

document.getElementById('close-ws-detail')?.addEventListener('click', closeWsDetail);
document.getElementById('ws-detail-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('ws-detail-backdrop')) closeWsDetail();
});
document.getElementById('ws-detail-console-btn')?.addEventListener('click', () => {
  if (state.openWsId) openLiveConsole(state.openWsId);
});
document.getElementById('ws-detail-context-btn')?.addEventListener('click', () => {
  if (state.openWsId) openContextDrawer(state.openWsId);
});
document.getElementById('ws-detail-states-btn')?.addEventListener('click', () => {
  if (state.openWsId) openStatesModal(state.openWsId);
});

document.getElementById('close-context-drawer')?.addEventListener('click', closeContextDrawer);
document.getElementById('context-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('context-drawer-backdrop')) closeContextDrawer();
});

document.getElementById('close-live-console')?.addEventListener('click', closeLiveConsole);
document.getElementById('lc-reconnect-btn')?.addEventListener('click', () => connectConsoleSse());
document.getElementById('lc-interrupt-btn')?.addEventListener('click', async () => {
  try {
    await sendConsoleCommand({ action: 'INTERRUPT', item_id: state.liveConsole.activeItemId });
    toast('已发送 Ctrl+C 中断信号');
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('lc-pty-size')?.addEventListener('change', async e => {
  const [cols, rows] = String(e.target.value || '120x36').split('x').map(Number);
  try {
    await sendConsoleCommand({ action: 'RESIZE_PTY', cols: cols || 120, rows: rows || 36 });
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('lc-stdin-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const inp = document.getElementById('lc-stdin-input');
  const txt = inp?.value ?? '';
  if (!state.liveConsole.activeItemId) {
    toast('当前没有运行中的执行项', true);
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
    if (inp) inp.value = '';
  } catch (err) {
    toast(err.message, true);
  }
});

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

  const addTaskForm = e.target.closest('form[data-add-task-form]');
  if (addTaskForm) {
    e.preventDefault();
    const fd = new FormData(addTaskForm);
    const wsId = addTaskForm.dataset.wsId;
    try {
      await api.createWorkTask(wsId, {
        name: fd.get('name'),
        goal_description: fd.get('goal_description') || '',
        priority: fd.get('priority') || 'P1',
      });
      toast('已添加阶段任务 WorkTask');
      await openWsDetail(wsId);
      await refreshData();
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }

  const addItemForm = e.target.closest('form[data-add-item-form]');
  if (addItemForm) {
    e.preventDefault();
    const fd = new FormData(addItemForm);
    const wsId = addItemForm.dataset.wsId;
    const taskId = addItemForm.dataset.taskId;
    const deps = String(fd.get('depends_on') || '').split(/[,，]/).map(s => s.trim()).filter(Boolean);
    try {
      await api.createTaskItem(wsId, taskId, {
        name: fd.get('name'),
        exec_command: fd.get('exec_command'),
        driver_mode: fd.get('driver_mode') || 'PTY_CONSOLE',
        depends_on: deps,
      });
      toast('已添加执行项 TaskItem');
      await openWsDetail(wsId);
      await refreshData();
    } catch (err) {
      toast(err.message, true);
    }
  }
});

// Delegated Click Actions
document.addEventListener('click', async e => {
  const closeBtn = e.target.closest('[data-close-modal]');
  if (closeBtn) {
    closeModal(closeBtn.dataset.closeModal);
    return;
  }
  const btn = e.target.closest('[data-action]');
  if (!btn) return;
  const action = btn.dataset.action;
  try {
    if (action === 'open-detail') {
      await openWsDetail(btn.dataset.id);
    } else if (action === 'open-console') {
      await openLiveConsole(btn.dataset.id);
    } else if (action === 'open-context') {
      await openContextDrawer(btn.dataset.id);
    } else if (action === 'preview-ctx-file') {
      await openContextDrawer(btn.dataset.wsId, btn.dataset.file);
    } else if (action === 'view-host') {
      openHostDrawer(btn.dataset.id);
    } else if (action === 'open-migrate') {
      openMigrateDialog(btn.dataset.id);
    } else if (action === 'view-states') {
      await openStatesModal(btn.dataset.id);
    } else if (action === 'ws-action') {
      await api.postWorkspaceAction(btn.dataset.id, {
        action: btn.dataset.act,
        expected_version: Number(btn.dataset.ver),
      });
      toast('工作区操作已提交');
      await refreshData();
    } else if (action === 'del-workspace') {
      await api.deleteWorkspace(btn.dataset.id);
      if (state.openWsId === btn.dataset.id) closeWsDetail();
      if (state.openCtxWsId === btn.dataset.id) closeContextDrawer();
      toast(`已删除工作区 ${btn.dataset.id}`);
      await refreshData();
    } else if (action === 'del-work-task') {
      await api.deleteWorkTask(btn.dataset.id);
      toast(`已删除阶段任务 ${btn.dataset.id}`);
      if (state.openWsId) await openWsDetail(state.openWsId);
      await refreshData();
    } else if (action === 'item-act') {
      await api.postTaskItemAction(btn.dataset.id, { action: btn.dataset.act });
      toast('执行项操作已提交');
      if (state.openWsId) await openWsDetail(state.openWsId);
      await refreshData();
    } else if (action === 'del-item') {
      await api.deleteTaskItem(btn.dataset.id);
      toast(`已删除执行项 ${btn.dataset.id}`);
      if (state.openWsId) await openWsDetail(state.openWsId);
      await refreshData();
    } else if (action === 'lc-answer-choice') {
      const inter = state.liveConsole.pendingInteraction;
      if (!inter) return;
      await sendConsoleCommand({
        action: 'ANSWER_INTERACTION',
        item_id: inter.item_id,
        interaction_id: inter.interaction_id,
        response: { choice: btn.dataset.choice },
      });
      state.liveConsole.pendingInteraction = null;
      renderConsoleInteraction();
      toast(`已选择: ${btn.dataset.choice}`);
    } else if (action === 'lc-approve-proposals') {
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
      await api.deleteNode(btn.dataset.id);
      if (state.openHostNodeId === btn.dataset.id) {
        closeHostDrawer();
      }
      toast(`已注销节点 ${btn.dataset.id}`);
      await refreshData();
    } else if (action === 'check-updates') {
      state.checkingUpdates = true;
      renderUpdateStrip();
      try {
        const rel = await api.checkUpdates({ prerelease: resolveIncludePrereleases() });
        toast(`已获取最新版本 v${rel.version}`);
      } finally {
        state.checkingUpdates = false;
      }
      await refreshData();
    } else if (action === 'upgrade-control') {
      if (!window.confirm('确认执行 Control 在线升级？升级前会自动通过 VACUUM INTO 备份数据库，服务将在短暂停顿后自动重启。')) {
        return;
      }
      const job = await api.triggerControlUpdate({ allow_prerelease: resolveIncludePrereleases() });
      toast(`Control 升级已启动 (${job.job_id})，等待重启上线`);
      await refreshData();
    } else if (action === 'upgrade-node') {
      const job = await api.triggerNodeUpdate(btn.dataset.id, {});
      toast(`节点 ${btn.dataset.id} 升级已触发 (${job.job_id})`);
      await refreshData();
    } else if (action === 'upgrade-idle-nodes') {
      const res = await api.triggerBatchNodeUpdate({});
      toast(`已触发 ${res.triggered.length} 台空闲节点升级，跳过 ${res.skipped.length} 台`);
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
  const fd = new FormData(e.target);
  const reqId = makeKey('req');
  const gitMode = fd.get('git_source_mode') || 'builtin';
  const baseRef = String(fd.get('git_base_ref') || 'main').trim() || 'main';
  const extUrl = String(fd.get('external_repo_url') || '').trim();
  if (gitMode === 'external' && !extUrl) {
    toast('请填写外部 Git 仓库 URL', true);
    e.target.querySelector('input[name="external_repo_url"]')?.focus();
    return;
  }
  const gitSource = gitMode === 'external'
    ? { source: 'EXTERNAL', repo_url: extUrl, base_ref: baseRef }
    : { source: 'BUILTIN_MANAGED', base_ref: baseRef };

  const globs = String(fd.get('goal_declared_files') || '')
    .split(/[,，]/)
    .map(s => s.trim())
    .filter(Boolean);
  const retentionPolicy = globs.length > 0
    ? { mode: 'GOAL_DECLARED_FILES', allow_globs: globs, deny_globs: [] }
    : { mode: 'CONTEXT_ONLY' };

  const initialNode = String(fd.get('assigned_node_id') || '').trim() || null;

  try {
    const ws = await api.createWorkspace(
      {
        name: fd.get('name'),
        common_goal: fd.get('goal'),
        retention_policy: retentionPolicy,
        git_source: gitSource,
        priority: fd.get('priority') || 'P1',
        required_slots: Number(fd.get('required_slots') || 1),
        disk_quota_mb: Number(fd.get('disk_quota_mb') || 1024),
        affinity_tags: String(fd.get('affinity_tags') || '').split(/[,，]/).map(s => s.trim()).filter(Boolean),
        assigned_node_id: null,
      },
      reqId
    );

    const task = await api.createWorkTask(ws.workspace_id, {
      name: fd.get('initial_task_title') || '主执行序列',
      goal_description: fd.get('goal') || '',
      priority: fd.get('priority') || 'P1',
    });

    await api.createTaskItem(ws.workspace_id, task.task_id, {
      name: '初始执行步骤',
      driver_mode: fd.get('interaction_mode') || 'PTY_CONSOLE',
      exec_command: fd.get('exec_command'),
      resumable: Boolean(fd.get('resumable')),
      cross_platform: Boolean(fd.get('cross_platform')),
    });

    if (initialNode) {
      await api.migrateWorkspace(ws.workspace_id, {
        target_node_id: initialNode,
        mode: 'LIVE_CHECKPOINT',
        operator: 'workbench-user',
        reason: '创建时初始派发',
        force_takeover: false,
      });
    }

    e.target.reset();
    document.getElementById('ws-ext-git-fields')?.classList.add('hidden');
    closeModal('create-workspace-modal');
    toast(`已创建工作区 ${ws.workspace_id}`);
    refreshData();
  } catch (err) {
    toast(err.message, true);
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
  downloadFile('taskflow-migrations.json', JSON.stringify(state.migrations, null, 2), 'application/json');
});

document.getElementById('export-csv-btn')?.addEventListener('click', () => {
  const header = ['order_id', 'workspace_id', 'action_type', 'migration_mode', 'source_node_id', 'target_node_id', 'from_epoch', 'to_epoch', 'phase', 'started_at', 'finished_at', 'reason'];
  const rows = state.migrations.map(m =>
    header.map(k => `"${String(m[k] ?? '').replace(/"/g, '""')}"`).join(',')
  );
  downloadFile('taskflow-migrations.csv', [header.join(','), ...rows].join('\n'), 'text/csv');
});

['filter-status', 'filter-priority', 'filter-node'].forEach(id => {
  document.getElementById(id)?.addEventListener('change', refreshData);
});
document.getElementById('filter-q')?.addEventListener('input', refreshData);

window.addEventListener('DOMContentLoaded', () => {
  initOnboardControlUrlIfEmpty();
  updateOnboardCommandPreview();
  updateUninstallCommandPreview();
  updateAdminAuthBadge();
  refreshAuthStatus();
  refreshData();
  setInterval(refreshData, 4000);
});
