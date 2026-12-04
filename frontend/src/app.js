import { TaskFlowApiClient } from './api.js';

const api = new TaskFlowApiClient();

const SEVEN_STATES = [
  'PENDING',
  'RUNNING',
  'SESSION_IDLE',
  'MIGRATING',
  'PAUSED',
  'COMPLETED',
  'FAILED',
];

const STATUS_META = {
  PENDING: { label: '待调度', badge: 'bg-amber-50 text-amber-700 border-amber-200' },
  RUNNING: { label: '运行中', badge: 'bg-emerald-50 text-emerald-700 border-emerald-200' },
  SESSION_IDLE: { label: '空闲挂起', badge: 'bg-cyan-50 text-cyan-700 border-cyan-200' },
  MIGRATING: { label: '迁移中', badge: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
  PAUSED: { label: '已暂停', badge: 'bg-slate-100 text-slate-700 border-slate-200' },
  COMPLETED: { label: '已完成', badge: 'bg-teal-50 text-teal-700 border-teal-200' },
  FAILED: { label: '异常阻塞', badge: 'bg-rose-50 text-rose-700 border-rose-200' },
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
  ACTIVATING_TARGET: { label: '启动目标节点', cls: 'bg-indigo-50 text-indigo-700 border-indigo-200' },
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
  LIVE_CHECKPOINT: '热迁移',
  WARM_PAUSE: '温迁移',
  COLD_RESTART: '冷重启',
  UNBIND: '解绑',
};

const SESSION_MODE_META = {
  LONG_SESSION: '长会话',
  SHORT_BATCH: '批处理',
};

const REASON_META = {
  INIT: '初始化',
  PERIODIC_SAFEPOINT: '定期检查点',
  IDLE_SUSPEND: '空闲挂起',
  NODE_QUIESCE: '节点冻结',
  PRE_MIGRATE_FINAL: '迁移前同步',
  FINAL_COMPLETE: '执行完成',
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

function hostingBadgeHtml(mode) {
  const key = String(mode || 'manual')
    .trim()
    .toUpperCase()
    .replace(/-/g, '_');
  const hm = HOSTING_META[key] || { label: mode || '手动启动', cls: 'bg-slate-100 text-slate-700 border-slate-200' };
  return `<span class="px-2 py-0.5 rounded border text-[10px] font-medium ${hm.cls}">${esc(hm.label)}</span>`;
}

const TAB_HEADERS = {
  overview: {
    title: '监控总览',
    subtitle: '全局任务分布、计算节点槽位磁盘负载与主机资源状态一览',
  },
  tasks: {
    title: '任务管理',
    subtitle: '工作任务列表与七态看板双视图，支持筛选、暂停/唤醒与迁移追踪',
  },
  topology: {
    title: '节点与迁移',
    subtitle: '全宽计算节点拓扑视图，支持拖拽跨主机迁移与主机硬件档案查看',
  },
  audit: {
    title: '迁移记录',
    subtitle: '任务派发与跨节点迁移工单审计日志，支持 JSON/CSV 导出',
  },
};

const state = {
  activeTab: 'overview',
  taskViewMode: 'table',
  sidebarCollapsed: false,
  onboardTab: 'auto',
  osCmdMode: 'windows',
  unOsMode: 'windows',
  hostUninstallPurge: false,
  openHostNodeId: null,
  updateStatus: null,
  updateDrawerOpen: false,
  checkingUpdates: false,
  includePrereleases: null,
  overview: null,
  nodes: [],
  tasks: [],
  allTasks: [],
  migrations: [],
  draggedTaskId: null,
  charts: { nodes: null, status: null },
};

function esc(s) {
  return String(s ?? '')
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;');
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
  setTimeout(() => el.remove(), 3600);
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

function closeMobileSidebar() {
  const sb = document.getElementById('sidebar');
  const backdrop = document.getElementById('sidebar-backdrop');
  sb?.classList.add('-translate-x-full');
  backdrop?.classList.add('hidden');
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

async function refreshData() {
  try {
    const status = document.getElementById('filter-status')?.value || 'all';
    const priority = document.getElementById('filter-priority')?.value || 'all';
    const nodeId = document.getElementById('filter-node')?.value || 'all';
    const q = document.getElementById('filter-q')?.value || '';

    const [overview, nodes, tasks, allTasks, migrations, updateStatus] = await Promise.all([
      api.getOverview(),
      api.getNodes(),
      api.getTasks({ status, priority, node_id: nodeId, q }),
      api.getTasks(),
      api.getMigrations(),
      api.getUpdateStatus().catch(() => null),
    ]);

    state.overview = overview;
    state.nodes = nodes;
    state.tasks = tasks;
    state.allTasks = allTasks;
    state.migrations = migrations;
    if (updateStatus) {
      state.updateStatus = updateStatus;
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
  const tasksCount = document.getElementById('nav-tasks-count');
  const nodesCount = document.getElementById('nav-nodes-count');
  if (tasksCount) tasksCount.textContent = String(state.allTasks.length);
  if (nodesCount) nodesCount.textContent = String(state.nodes.length);

  renderOverview();
  renderNodeSelectors();
  renderTasks();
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
  document.getElementById('kpi-total').textContent = ov.total_tasks;
  document.getElementById('kpi-running').textContent = `${sb.RUNNING || 0} / ${sb.SESSION_IDLE || 0}`;
  document.getElementById('kpi-migrating').textContent = sb.MIGRATING || 0;
  document.getElementById('kpi-pending').textContent = `${sb.PENDING || 0} / ${sb.FAILED || 0}`;
  document.getElementById('kpi-nodes').textContent = `${ov.schedulable_nodes ?? ov.online_nodes} / ${ov.total_nodes}`;
  document.getElementById('kpi-slots').textContent = `${ov.used_slots} / ${ov.total_slots}`;

  const alertsEl = document.getElementById('overview-alerts');
  const drainingTasks = ov.draining_node_tasks || [];
  const idleTasks = ov.session_idle_tasks || [];
  alertsEl.innerHTML = `
    <div class="p-4 rounded-2xl border shadow-sm ${drainingTasks.length ? 'bg-amber-50 border-amber-200' : 'bg-white border-slate-200'}">
      <div class="text-xs font-semibold ${drainingTasks.length ? 'text-amber-800' : 'text-slate-600'}">
        待维护节点存量任务 (${drainingTasks.length})
      </div>
      <div class="mt-2 space-y-1.5 text-xs">
        ${drainingTasks.map(t => `
          <div class="flex items-center justify-between bg-white/80 px-2.5 py-1.5 rounded-lg border border-amber-200">
            <span><strong class="badge-mono">${esc(t.task_id)}</strong> ${esc(t.name)} (节点 ${esc(t.assigned_node_id)})</span>
            <button data-action="open-migrate" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded bg-amber-600 text-white">立即迁出</button>
          </div>
        `).join('') || '<div class="text-slate-400">暂无待迁出的存量任务</div>'}
      </div>
    </div>
    <div class="p-4 rounded-2xl border shadow-sm ${idleTasks.length ? 'bg-cyan-50 border-cyan-200' : 'bg-white border-slate-200'}">
      <div class="text-xs font-semibold ${idleTasks.length ? 'text-cyan-800' : 'text-slate-600'}">
        空闲挂起任务（建议迁移） (${idleTasks.length})
      </div>
      <div class="mt-2 space-y-1.5 text-xs">
        ${idleTasks.map(t => `
          <div class="flex items-center justify-between bg-white/80 px-2.5 py-1.5 rounded-lg border border-cyan-200">
            <span><strong class="badge-mono">${esc(t.task_id)}</strong> ${esc(t.name)} (${t.progress_pct}% · 第 ${t.current_epoch} 轮)</span>
            <button data-action="open-migrate" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded bg-cyan-700 text-white">择机迁移</button>
          </div>
        `).join('') || '<div class="text-slate-400">暂无空闲挂起任务</div>'}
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
  const counts = SEVEN_STATES.map(s => sb[s] || 0);
  const statusLabels = SEVEN_STATES.map(s => (STATUS_META[s] ? STATUS_META[s].label : s));
  if (state.charts.status) {
    state.charts.status.data.labels = statusLabels;
    state.charts.status.data.datasets[0].data = counts;
    state.charts.status.update('none');
  } else {
    state.charts.status = new Chart(statusCtx, {
      type: 'doughnut',
      data: {
        labels: statusLabels,
        datasets: [{
          data: counts,
          backgroundColor: ['#f59e0b', '#10b981', '#06b6d4', '#6366f1', '#64748b', '#14b8a6', '#f43f5e'],
        }],
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: false,
        plugins: { legend: { position: 'bottom', labels: { boxWidth: 10, font: { size: 10 } } } },
      },
    });
  }
}

function renderNodeSelectors() {
  const filterNode = document.getElementById('filter-node');
  if (filterNode) {
    const prev = filterNode.value || 'all';
    filterNode.innerHTML = `<option value="all">全部节点</option><option value="__POOL__">待调度池</option>` +
      state.nodes.map(n => `<option value="${esc(n.node_id)}">${esc(n.name)} (${esc(n.node_id)})</option>`).join('');
    filterNode.value = prev;
  }

  const taskNodeSel = document.getElementById('new-task-node-select');
  if (taskNodeSel) {
    const prev = taskNodeSel.value || '';
    taskNodeSel.innerHTML = `<option value="">放入待调度任务池</option>` +
      state.nodes.map(n => {
        const schedulable = n.admin_status === 'ONLINE' && n.health_status === 'HEALTHY';
        const adm = (ADMIN_META[n.admin_status] || { label: n.admin_status }).label;
        const hlth = (HEALTH_META[n.health_status] || { label: n.health_status }).label;
        return `<option value="${esc(n.node_id)}" ${schedulable ? '' : 'disabled'}>${esc(n.name)} · 空闲槽位 ${n.available_slots}/${n.max_slots} [${adm}/${hlth}]</option>`;
      }).join('');
    taskNodeSel.value = prev;
  }
}

function taskActionsHtml(t) {
  const btns = [];
  if (t.status !== 'COMPLETED') {
    btns.push(`<button data-action="open-migrate" data-id="${esc(t.task_id)}" class="px-2 py-1 rounded bg-indigo-600 text-white text-xs">迁移</button>`);
  }
  if (t.status === 'RUNNING') {
    btns.push(`<button data-action="task-action" data-id="${esc(t.task_id)}" data-act="PAUSE" data-ver="${t.version}" class="px-2 py-1 rounded border border-slate-200 text-xs">暂停</button>`);
  } else if (t.status === 'SESSION_IDLE' && t.assigned_node_id) {
    btns.push(`<button data-action="task-action" data-id="${esc(t.task_id)}" data-act="RESUME" data-ver="${t.version}" class="px-2 py-1 rounded border border-emerald-200 text-emerald-700 text-xs">唤醒</button>`);
  } else if (t.status === 'PAUSED' && t.assigned_node_id) {
    btns.push(`<button data-action="task-action" data-id="${esc(t.task_id)}" data-act="RESUME" data-ver="${t.version}" class="px-2 py-1 rounded border border-emerald-200 text-emerald-700 text-xs">恢复</button>`);
  } else if (t.status === 'FAILED' && t.assigned_node_id) {
    btns.push(`<button data-action="task-action" data-id="${esc(t.task_id)}" data-act="RETRY" data-ver="${t.version}" class="px-2 py-1 rounded border border-amber-200 text-amber-700 text-xs">重试</button>`);
  }
  btns.push(`<button data-action="view-states" data-id="${esc(t.task_id)}" class="px-2 py-1 rounded border border-slate-200 text-xs">检查点</button>`);
  if (t.status !== 'MIGRATING') {
    btns.push(`<button data-action="del-task" data-id="${esc(t.task_id)}" class="px-2 py-1 rounded border border-rose-200 text-rose-600 text-xs">删除</button>`);
  }
  return btns.join(' ');
}

function renderTasks() {
  const tbody = document.getElementById('tasks-tbody');
  if (tbody) {
    tbody.innerHTML = state.tasks.map(t => {
      const meta = STATUS_META[t.status] || { label: t.status, badge: 'bg-slate-100 text-slate-700' };
      const modeLabel = SESSION_MODE_META[t.session_mode] || t.session_mode;
      const shaShort = t.head_commit_sha ? t.head_commit_sha.slice(0, 8) : '未提交';
      return `
        <tr class="border-b border-slate-100 hover:bg-slate-50">
          <td class="py-3 px-4">
            <div class="badge-mono text-xs text-indigo-600 font-semibold">${esc(t.task_id)} · ${esc(modeLabel)}</div>
            <div class="font-semibold text-slate-900 text-xs">${esc(t.name)}</div>
            <div class="badge-mono text-[11px] text-slate-400 truncate max-w-md">${esc(t.exec_command)}</div>
          </td>
          <td class="py-3 px-3 text-xs">
            <span class="px-2 py-0.5 rounded bg-slate-100 font-semibold">${esc(t.priority)}</span>
            <span class="ml-1 badge-mono px-2 py-0.5 rounded bg-indigo-50 text-indigo-700">第 ${t.current_epoch} 轮</span>
          </td>
          <td class="py-3 px-3">
            <span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${meta.badge}">${esc(meta.label)}</span>
            ${t.last_error ? `<div class="text-[11px] text-rose-600 mt-1 truncate max-w-[180px]" title="${esc(t.last_error)}">${esc(t.last_error)}</div>` : ''}
          </td>
          <td class="py-3 px-3 text-xs">
            <div class="font-medium">${esc(t.assigned_node_id || '待调度池')}</div>
            <div class="text-[11px] text-slate-400">${t.required_slots} 槽位 · ${t.disk_quota_mb} MB</div>
          </td>
          <td class="py-3 px-3 text-xs">
            <div class="flex items-center gap-1.5">
              <span class="font-semibold">${t.progress_pct}%</span>
              <span class="text-slate-500">${esc(t.head_stage_name || 'init')}</span>
              <span class="badge-mono px-1.5 py-0.5 rounded bg-slate-100 text-[10px]">${esc(shaShort)}</span>
            </div>
            <div class="w-36 h-1.5 bg-slate-200 rounded-full overflow-hidden mt-1">
              <div class="h-full bg-indigo-600" style="width:${t.progress_pct}%"></div>
            </div>
          </td>
          <td class="py-3 px-4 text-right space-x-1 whitespace-nowrap">${taskActionsHtml(t)}</td>
        </tr>
      `;
    }).join('') || `<tr><td colspan="6" class="py-8 text-center text-xs text-slate-400">暂无匹配的工作任务</td></tr>`;
  }

  const kanban = document.getElementById('tasks-kanban-wrap');
  if (kanban) {
    kanban.innerHTML = SEVEN_STATES.map(st => {
      const items = state.tasks.filter(t => t.status === st);
      const meta = STATUS_META[st];
      return `
        <div class="kanban-col bg-white rounded-2xl border border-slate-200 p-3 flex flex-col gap-2">
          <div class="flex items-center justify-between pb-2 border-b border-slate-100">
            <span class="text-xs font-bold">${esc(meta.label)}</span>
            <span class="px-2 py-0.5 rounded-full text-[11px] border ${meta.badge}">${items.length}</span>
          </div>
          <div class="space-y-2">
            ${items.map(t => `
              <div class="p-2.5 rounded-xl border border-slate-200 bg-slate-50 space-y-1.5 text-xs">
                <div class="flex items-center justify-between">
                  <span class="badge-mono font-semibold text-indigo-700">${esc(t.task_id)}</span>
                  <span class="badge-mono text-[10px] px-1.5 py-0.5 rounded bg-white border">第 ${t.current_epoch} 轮</span>
                </div>
                <div class="font-semibold text-slate-800">${esc(t.name)}</div>
                <div class="text-[11px] text-slate-500">${esc(t.assigned_node_id || '待调度池')} · ${t.progress_pct}%</div>
                <div class="flex flex-wrap gap-1 pt-1">${taskActionsHtml(t)}</div>
              </div>
            `).join('') || '<div class="text-[11px] text-slate-400 text-center py-6">空</div>'}
          </div>
        </div>
      `;
    }).join('');
  }
}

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
      ? `仍有 ${us.control_active_migrations} 个进行中的迁移订单，请稍后升级`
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
  const poolTasks = state.allTasks.filter(t => !t.assigned_node_id && !['COMPLETED'].includes(t.status));
  document.getElementById('pool-count').textContent = `${poolTasks.length} 个待派发任务`;
  document.getElementById('pending-pool-grid').innerHTML = poolTasks.map(t => `
    <div draggable="true" data-drag-task="${esc(t.task_id)}" class="p-3 rounded-xl border border-amber-200 bg-amber-50/50 cursor-grab space-y-1 text-xs">
      <div class="flex items-center justify-between">
        <span class="badge-mono font-bold text-amber-800">${esc(t.task_id)}</span>
        <span class="px-1.5 py-0.5 rounded bg-white border border-amber-200">${esc(t.priority)} · ${t.required_slots} 槽位</span>
      </div>
      <div class="font-semibold text-slate-900">${esc(t.name)}</div>
      <div class="flex items-center justify-between pt-1">
        <span class="text-[11px] text-slate-500">${esc(t.affinity_tags.join(', ') || '通用标签')}</span>
        <button data-action="open-migrate" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded bg-indigo-600 text-white">派发</button>
      </div>
    </div>
  `).join('') || '<div class="col-span-full text-xs text-slate-400 py-3 text-center border border-dashed rounded-xl">待调度任务池为空</div>';

  const updateNodeMap = new Map((state.updateStatus?.nodes || []).map(u => [u.node_id, u]));
  const latestVersion = state.updateStatus?.latest_release?.version || null;

  document.getElementById('nodes-grid').innerHTML = state.nodes.map(n => {
    const hosted = state.allTasks.filter(t => t.assigned_node_id === n.node_id);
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

    let upgradeControlHtml = '';
    if (updJobMeta) {
      upgradeControlHtml = `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${updJobMeta.cls}">${esc(updJobMeta.label)} (${esc(updJob.job_id)})</span>`;
    } else if (upd?.update_available && latestVersion) {
      if (upd.can_upgrade) {
        upgradeControlHtml = `<button data-action="upgrade-node" data-id="${esc(n.node_id)}" type="button" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 text-[11px] font-medium">升级 Agent -> v${esc(latestVersion)}</button>`;
      } else {
        const reason = upd.block_reason || `节点仍在托管 ${upd.hosted_task_count} 个任务，请先排空`;
        upgradeControlHtml = `
          <button disabled type="button" title="${esc(reason)}" class="px-2.5 py-1 rounded-lg bg-slate-100 text-slate-400 border border-slate-200 text-[11px] cursor-not-allowed">
            需先排空 (${upd.hosted_task_count})
          </button>
          ${n.admin_status !== 'DRAINING' && upd.hosted_task_count > 0 ? `<button data-action="drain-node" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg border border-amber-300 bg-amber-50 text-amber-700 hover:bg-amber-100 text-[11px] font-medium">置为排空</button>` : ''}
        `;
      }
    } else if (latestVersion && currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">版本已最新</span>';
    } else if (!currentVer) {
      upgradeControlHtml = '<span class="px-2 py-0.5 rounded bg-amber-50 text-amber-700 border border-amber-200 text-[10px]">旧版 Agent（未上报版本，需手动升级至 v0.2.0+）</span>';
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
          ${hosted.map(t => `
            <div draggable="true" data-drag-task="${esc(t.task_id)}" class="p-2.5 rounded-xl border border-slate-200 bg-slate-50 flex items-center justify-between text-xs cursor-grab">
              <div class="truncate pr-2">
                <span class="badge-mono font-semibold text-indigo-700">${esc(t.task_id)}</span>
                <span class="font-medium ml-1">${esc(t.name)}</span>
                <span class="text-slate-400 ml-1">(${t.progress_pct}% · 第 ${t.current_epoch} 轮)</span>
              </div>
              <div class="flex gap-1 shrink-0">
                <button data-action="view-states" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded border border-slate-200 bg-white">记录</button>
                <button data-action="open-migrate" data-id="${esc(t.task_id)}" class="px-2 py-0.5 rounded bg-indigo-50 text-indigo-700 font-medium">迁移</button>
              </div>
            </div>
          `).join('') || '<div class="text-xs text-slate-400 py-4 text-center border border-dashed rounded-xl">拖拽任务卡片至此节点执行</div>'}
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

function formatDuration(startedAt, finishedAt) {
  if (!startedAt || !finishedAt) return '进行中';
  const ms = Date.parse(finishedAt) - Date.parse(startedAt);
  if (!Number.isFinite(ms) || ms < 0) return '--';
  if (ms < 1000) return `${ms}ms`;
  return `${(ms / 1000).toFixed(1)}s`;
}

function renderMigrations() {
  const tbody = document.getElementById('migrations-tbody');
  if (!tbody) return;
  tbody.innerHTML = state.migrations.map(m => {
    const pm = PHASE_META[m.phase] || { label: m.phase, cls: 'bg-slate-100' };
    const actionLabel = ACTION_META[m.action_type] || m.action_type;
    const modeLabel = MODE_META[m.migration_mode] || m.migration_mode;
    const baseRef = m.base_commit_sha ? m.base_commit_sha.slice(0, 8) : (m.base_state_id ? m.base_state_id.slice(0, 8) : '--');
    const finalRef = m.final_commit_sha ? m.final_commit_sha.slice(0, 8) : (m.final_state_id ? m.final_state_id.slice(0, 8) : '--');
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
          <div class="badge-mono font-semibold">${esc(m.task_id)}</div>
          <div class="text-[11px] text-slate-500">轮次 ${m.from_epoch} → ${m.to_epoch}</div>
        </td>
        <td class="py-2.5 px-3 badge-mono">${esc(m.source_node_id || '待调度池')} → <strong>${esc(m.target_node_id || '待调度池')}</strong></td>
        <td class="py-2.5 px-3"><span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${pm.cls}">${esc(pm.label)}</span></td>
        <td class="py-2.5 px-3 badge-mono text-[11px] text-slate-500">
          <div class="text-slate-700 font-semibold">${esc(dur)}</div>
          <div>${esc(baseRef)} → ${esc(finalRef)}</div>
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
  document.querySelectorAll('[data-drag-task]').forEach(el => {
    el.addEventListener('dragstart', e => {
      state.draggedTaskId = el.dataset.dragTask;
      e.dataTransfer.setData('text/plain', state.draggedTaskId);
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
      const taskId = state.draggedTaskId || e.dataTransfer.getData('text/plain');
      const targetNodeId = zone.dataset.dropNode;
      if (!taskId || !targetNodeId) return;
      try {
        await api.migrateTask(taskId, {
          target_node_id: targetNodeId,
          mode: 'LIVE_CHECKPOINT',
          operator: 'workbench-user',
          reason: '节点拓扑拖拽迁移',
        });
        toast(`已下发迁移：${taskId} → ${targetNodeId}`);
        refreshData();
      } catch (err) {
        toast(err.message, true);
      }
    });
  });
}

function openMigrateDialog(taskId) {
  const task = state.allTasks.find(t => t.task_id === taskId) || state.tasks.find(t => t.task_id === taskId);
  document.getElementById('mig-task-id').value = taskId;
  document.getElementById('mig-task-badge').textContent = task ? `${task.task_id} (第 ${task.current_epoch} 轮)` : taskId;
  const sel = document.getElementById('mig-target-node');
  const affinity = new Set((task && task.affinity_tags) || []);
  const reqSlots = task ? task.required_slots : 1;
  const reqDisk = task ? task.disk_quota_mb : 128;

  const nodeOptions = state.nodes.map(n => {
    const ok = n.admin_status === 'ONLINE' && n.health_status === 'HEALTHY' && n.available_slots >= reqSlots && n.disk_free_mb >= reqDisk;
    const hits = (n.capability_tags || []).filter(t => affinity.has(t)).length;
    const matchInfo = affinity.size > 0 ? ` · 标签匹配 ${hits}/${affinity.size}` : '';
    const adm = (ADMIN_META[n.admin_status] || { label: n.admin_status }).label;
    const hlth = (HEALTH_META[n.health_status] || { label: n.health_status }).label;
    const disabled = !ok || (task && task.assigned_node_id === n.node_id);
    return `<option value="${esc(n.node_id)}" ${disabled ? 'disabled' : ''}>${esc(n.name)} (${esc(n.node_id)}) · 空闲槽位 ${n.available_slots}/${n.max_slots} · 磁盘 ${n.disk_free_mb}MB${matchInfo} [${adm}/${hlth}]</option>`;
  }).join('');

  sel.innerHTML = `<option value="">退回待调度任务池（解绑）</option>${nodeOptions}`;
  openModal('migrate-modal');
}

async function openStatesModal(taskId) {
  try {
    const states = await api.getTaskStates(taskId);
    document.getElementById('states-modal-sub').textContent = `任务 ${taskId} 共 ${states.length} 条检查点快照`;
    document.getElementById('states-list').innerHTML = states.map(s => {
      const reasonLabel = REASON_META[s.commit_reason] || s.commit_reason;
      return `
        <div class="p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-1.5">
          <div class="flex flex-wrap items-center justify-between gap-2">
            <div class="flex items-center gap-2">
              <span class="badge-mono font-bold text-indigo-700">第 ${s.epoch} 轮 · #${s.state_seq}</span>
              <span class="px-2 py-0.5 rounded bg-white border text-[11px]">${esc(reasonLabel)}</span>
              <span class="font-semibold">${s.progress_pct}% · ${esc(s.stage_name)}</span>
            </div>
            <span class="badge-mono text-[11px] text-slate-400">${esc(s.committed_at)}</span>
          </div>
          <div class="badge-mono text-[11px] text-slate-600">
            分支: ${esc(s.git_branch)} · 提交: <span class="text-slate-900 font-semibold">${esc(s.git_commit_sha)}</span> · 节点: ${esc(s.committed_by_node || '-')}
          </div>
          <div class="badge-mono text-[11px] text-slate-500">游标: ${esc(JSON.stringify(s.session_cursor))}</div>
        </div>
      `;
    }).join('') || '<div class="py-6 text-center text-slate-400">暂无检查点记录</div>';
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

// Sidebar & Navigation Event Bindings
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

// ResizeObserver so Chart.js adapts cleanly across sidebar collapse & viewport changes
const mainWorkspaceEl = document.getElementById('main-workspace');
if (typeof ResizeObserver !== 'undefined' && mainWorkspaceEl) {
  new ResizeObserver(() => {
    state.charts.nodes?.resize();
    state.charts.status?.resize();
  }).observe(mainWorkspaceEl);
}

// Task view toggle
document.getElementById('view-table-btn')?.addEventListener('click', () => {
  state.taskViewMode = 'table';
  document.getElementById('tasks-table-wrap').classList.remove('hidden');
  document.getElementById('tasks-kanban-wrap').classList.add('hidden');
  document.getElementById('view-table-btn').className = 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium';
  document.getElementById('view-kanban-btn').className = 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
});

document.getElementById('view-kanban-btn')?.addEventListener('click', () => {
  state.taskViewMode = 'kanban';
  document.getElementById('tasks-table-wrap').classList.add('hidden');
  document.getElementById('tasks-kanban-wrap').classList.remove('hidden');
  document.getElementById('view-kanban-btn').className = 'px-3 py-1.5 rounded-lg bg-slate-900 text-white font-medium';
  document.getElementById('view-table-btn').className = 'px-3 py-1.5 rounded-lg border border-slate-200 bg-white';
});

// Modal & Drawer Triggers
document.getElementById('open-create-task-btn')?.addEventListener('click', () => openModal('create-task-modal'));
document.getElementById('open-create-node-btn')?.addEventListener('click', () => {
  initOnboardControlUrlIfEmpty();
  updateOnboardCommandPreview();
  updateUninstallCommandPreview();
  openModal('create-node-modal');
});

document.getElementById('close-host-drawer')?.addEventListener('click', closeHostDrawer);
document.getElementById('host-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('host-drawer-backdrop')) {
    closeHostDrawer();
  }
});

document.getElementById('close-update-drawer')?.addEventListener('click', closeUpdateDrawer);
document.getElementById('update-jobs-drawer-backdrop')?.addEventListener('click', e => {
  if (e.target === document.getElementById('update-jobs-drawer-backdrop')) {
    closeUpdateDrawer();
  }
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
    if (action === 'view-host') {
      openHostDrawer(btn.dataset.id);
    } else if (action === 'open-migrate') {
      openMigrateDialog(btn.dataset.id);
    } else if (action === 'view-states') {
      await openStatesModal(btn.dataset.id);
    } else if (action === 'task-action') {
      await api.postTaskAction(btn.dataset.id, {
        action: btn.dataset.act,
        expected_version: Number(btn.dataset.ver),
      });
      toast('任务操作已提交');
      refreshData();
    } else if (action === 'del-task') {
      await api.deleteTask(btn.dataset.id);
      toast(`已删除任务 ${btn.dataset.id}`);
      refreshData();
    } else if (action === 'del-node') {
      await api.deleteNode(btn.dataset.id);
      if (state.openHostNodeId === btn.dataset.id) {
        closeHostDrawer();
      }
      toast(`已注销节点 ${btn.dataset.id}`);
      refreshData();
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
      toast(`已将节点 ${btn.dataset.id} 置为排空中，请迁移存量任务后升级`);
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
  const taskId = document.getElementById('mig-task-id').value;
  const targetVal = document.getElementById('mig-target-node').value;
  const mode = document.getElementById('mig-mode').value;
  const forceTakeover = document.getElementById('mig-force-takeover').checked;
  const reason = document.getElementById('mig-reason').value || '人工定向跨节点迁移';
  try {
    const order = await api.migrateTask(taskId, {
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

document.getElementById('new-task-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const fd = new FormData(e.target);
  const reqId = `req-${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
  try {
    await api.createTask(
      {
        name: fd.get('name'),
        exec_command: fd.get('exec_command'),
        git_repo_url: fd.get('git_repo_url'),
        git_base_ref: fd.get('git_base_ref') || 'main',
        session_mode: fd.get('session_mode') || 'LONG_SESSION',
        priority: fd.get('priority') || 'P2',
        required_slots: Number(fd.get('required_slots') || 1),
        disk_quota_mb: Number(fd.get('disk_quota_mb') || 1024),
        affinity_tags: String(fd.get('affinity_tags') || '').split(/[,，]/).map(s => s.trim()).filter(Boolean),
        assigned_node_id: fd.get('assigned_node_id') || null,
      },
      reqId
    );
    e.target.reset();
    closeModal('create-task-modal');
    toast('已创建新任务');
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
  const header = ['order_id', 'task_id', 'action_type', 'migration_mode', 'source_node_id', 'target_node_id', 'from_epoch', 'to_epoch', 'phase', 'started_at', 'finished_at', 'reason'];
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
  refreshData();
  setInterval(refreshData, 4000);
});
