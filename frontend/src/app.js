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
  ACP_AGENT: 'ACP 智能体',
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
  'workspace-console': {
    title: '工作区交互工作台',
    subtitle: '按需托管终端与 ACP 对话主视图 · 并发命令/工具可观测且不阻塞对话输入',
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
  wsDetailCtx: null,
  wdDocsOpen: false,
  wdAdvOpen: false,
  wdDagOpen: false,
  openCtxWsId: null,
  ctxData: null,
  cwGitSource: 'BUILTIN_MANAGED',
  cwAdvOpen: false,
  cwDryRunOpen: false,
  cwSeedFiles: [],
  cwSuggestedSteps: [],
  cwLastExtract: '',
  cwSubmitting: false,
  patchWsId: null,
  openRowMenuWsId: null,
  clusterProfiles: [],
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
    queuedPrompts: [],
    pendingInteraction: null,
    chunks: [],
    rawEvents: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    truncationMsg: '',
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
      : '由 Control Builtin Git 托管上下文与代码（main）';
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
    return '注意：当前保留策略为 CONTEXT_ONLY，首次检查点净化会清除 .md 文档；建议改为白名单保留。';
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
        : `<span class="text-emerald-700 font-semibold">✓ 节点 ${esc(sel.value)} 资源与标签兼容</span>`;
    } else {
      msgEl.textContent = '';
    }
  }

  const nodeLbl = sel.value ? `初始派发 ${sel.value}` : '自动调度';
  const retLbl = retMode === 'CONTEXT_ONLY' ? '仅保留 .taskflow' : `保留 ${globs || '白名单产物'}`;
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
      ? '首轮 Prompt（可选；留空可创建后直接进工作台对话）'
      : '例如：python3 agent_runner.py --workspace  或留空先建立空 Workspace';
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
        rule = `deny: ${hd}`;
      } else if (f.path.startsWith('artifacts/')) {
        keep = true;
        rule = 'artifacts/ 成果默认保留并迁移';
      } else if (retMode === 'CONTEXT_ONLY') {
        keep = false;
        rule = 'CONTEXT_ONLY 清理';
      } else {
        const ha = allow.find(a => globToRx(a).test(f.path));
        if (ha) {
          keep = true;
          rule = `allow: ${ha}`;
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

function openMdPreview(title, content) {
  const tEl = document.getElementById('md-preview-title');
  const bEl = document.getElementById('md-preview-body');
  if (tEl) tEl.textContent = title;
  if (bEl) bEl.textContent = content ?? '(文件内容为空或非 UTF-8)';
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
  const bw = 148;
  const bh = 44;
  const gx = 38;
  const gy = 14;
  const W = Math.max(460, cols.length * (bw + gx) + 28);
  const H = maxR * (bh + gy) + 28;
  const edges = [];
  const nodes = [];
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
    const fill =
      item.status === 'COMPLETED'
        ? '#ecfdf5'
        : item.status === 'RUNNING'
          ? '#eef2ff'
          : item.status === 'AWAITING_INPUT'
            ? '#f5f3ff'
            : '#f8fafc';
    const stroke =
      item.status === 'COMPLETED'
        ? '#10b981'
        : item.status === 'RUNNING'
          ? '#4f46e5'
          : item.status === 'AWAITING_INPUT'
            ? '#7c3aed'
            : '#cbd5e1';
    nodes.push(
      `<g transform="translate(${x},${y})"><rect width="${bw}" height="${bh}" rx="8" fill="${fill}" stroke="${stroke}" stroke-width="1.4" /><text x="8" y="17" font-size="10" font-weight="700" font-family="ui-monospace, monospace" fill="#334155">${esc(item.item_id)}</text><text x="8" y="33" font-size="11" font-weight="600" fill="#0f172a">${esc(String(item.name || '').slice(0, 14))}</text></g>`
    );
  });
  boxEl.innerHTML = `<svg width="${W}" height="${H}" viewBox="0 0 ${W} ${H}"><defs><marker id="dag-arr" markerWidth="6" markerHeight="6" refX="5" refY="3" orient="auto"><path d="M0,0 L6,3 L0,6 Z" fill="#94a3b8" /></marker></defs>${edges.join('')}${nodes.join('')}</svg>`;
}

function openPatchWorkspaceModal(wsId) {
  const ws =
    state.wsDetail?.workspace?.workspace_id === wsId
      ? state.wsDetail.workspace
      : state.workspaces.find(w => w.workspace_id === wsId) ||
        state.allWorkspaces.find(w => w.workspace_id === wsId);
  if (!ws) return;
  state.patchWsId = wsId;
  document.getElementById('pm-title').textContent = `Workspace 设置 · ${ws.workspace_id}`;
  document.getElementById('pm-name').value = ws.name || '';
  const pmWorkDir = document.getElementById('pm-work-dir');
  if (pmWorkDir) {
    pmWorkDir.value = ws.work_dir || ws.workspace_id || '';
    const locked = Boolean(ws.assigned_node_id || ws.status === 'MIGRATING');
    pmWorkDir.disabled = locked;
    const hintEl = document.getElementById('pm-work-dir-hint');
    if (hintEl) {
      hintEl.textContent = locked
        ? `工作区已绑定或迁移中，固定目录已锁定：workspaces/${ws.work_dir || ws.workspace_id}`
        : `未绑定前可修改固定目录；Agent 实际路径 <workspace_root>/workspaces/${ws.work_dir || ws.workspace_id}（含 tmp/ 与 artifacts/）。`;
    }
  }
  document.getElementById('pm-prio').value = ws.priority || 'P1';
  document.getElementById('pm-goal').value = ws.common_goal || '';
  document.getElementById('pm-tags').value = (ws.affinity_tags || []).join(',');
  const rp = ws.retention_policy || { mode: 'CONTEXT_ONLY' };
  document.getElementById('pm-ret-mode').value = rp.mode || 'CONTEXT_ONLY';
  document.getElementById('pm-allow').value = (rp.allow_globs || []).join(',');
  document.getElementById('pm-deny').value = (rp.deny_globs || []).join(',');
  const decl = (rp.mode || 'CONTEXT_ONLY') === 'GOAL_DECLARED_FILES';
  document.getElementById('pm-allow-wrap')?.classList.toggle('hidden', !decl);
  document.getElementById('pm-deny-wrap')?.classList.toggle('hidden', !decl);
  const tp = ws.default_input_timeout || { policy: 'KEEP_WAITING' };
  document.getElementById('pm-timeout').value = tp.policy || 'KEEP_WAITING';
  document.getElementById('pm-timeout-secs-wrap')?.classList.toggle('hidden', tp.policy === 'KEEP_WAITING');
  document.getElementById('pm-timeout-secs').value = String(tp.after_secs || 1800);
  document.getElementById('pm-auto-plan').checked = Boolean(ws.allow_auto_plan_mutation);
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

function syncFullscreenBodyLock() {
  const anyFs = Boolean(
    state.liveConsole?.fullscreen || (typeof feState !== 'undefined' && feState.fullscreen)
  );
  document.body.classList.toggle('overflow-hidden', anyFs);
}

function closeMobileSidebar() {
  document.getElementById('sidebar')?.classList.add('-translate-x-full');
  document.getElementById('sidebar-backdrop')?.classList.add('hidden');
}

function switchTab(tab) {
  state.activeTab = tab;
  if (typeof feState !== 'undefined') {
    feState.open = false;
    feState.fullscreen = false;
    feRevokeSvgUrl();
  }
  if (tab !== 'workspace-console' && state.liveConsole?.open) {
    state.liveConsole.open = false;
    state.liveConsole.fullscreen = false;
    disconnectConsoleSse();
  }
  if (tab !== 'workspace-console') {
    document.getElementById('wc-main-card')?.classList.remove('wc-fullscreen');
    document.getElementById('wc-exit-fullscreen-btn')?.classList.add('hidden');
    document.getElementById('wc-fs-title')?.classList.add('hidden');
  }
  syncFullscreenBodyLock();
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    const match = b.dataset.tab === tab || (tab === 'workspace-console' && b.dataset.tab === 'workspaces');
    b.classList.toggle('active', match);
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

    const [overview, nodes, workspaces, allWorkspaces, migrations, updateStatus, profilesResp] = await Promise.all([
      api.getOverview(),
      api.getNodes(),
      api.getWorkspaces({ status, priority, node_id: nodeId, q }),
      api.getWorkspaces(),
      api.getMigrations(),
      api.getUpdateStatus().catch(() => null),
      api.getClusterAgentProfiles().catch(() => null),
    ]);

    state.overview = overview;
    state.nodes = nodes;
    state.workspaces = workspaces;
    state.allWorkspaces = allWorkspaces;
    state.migrations = migrations;
    if (updateStatus) {
      state.updateStatus = updateStatus;
    }
    if (profilesResp && Array.isArray(profilesResp.profiles)) {
      state.clusterProfiles = profilesResp.profiles;
    }

    if (state.openWsId) {
      const targetWsId = state.openWsId;
      Promise.all([
        api.getWorkspaceDetail(targetWsId),
        api.getWorkspaceContext(targetWsId).catch(() => null),
      ])
        .then(([detail, ctx]) => {
          if (state.openWsId !== targetWsId) return;
          state.wsDetail = detail;
          state.wsDetailCtx = ctx;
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
  if (typeof feState !== 'undefined' && feState.open) {
    syncWorkspaceFilesHeaderMeta();
  }
  if (state.liveConsole?.open && state.liveConsole.wsId) {
    const curWs = state.allWorkspaces.find(w => w.workspace_id === state.liveConsole.wsId);
    if (curWs) {
      state.liveConsole.wsStatus = curWs.status;
      state.liveConsole.epoch = curWs.current_epoch;
      state.liveConsole.activeItemId = curWs.active_item_id || state.liveConsole.activeItemId;
      const turnClosed = reconcileConsoleWorkspaceState(curWs);
      syncLiveConsoleInteractiveState();
      if (!state.liveConsole.interactive) {
        disconnectConsoleSse();
      }
      if (turnClosed) {
        renderConsoleOutput();
      } else {
        syncWorkspaceConsoleHeaderMeta();
        renderWorkspaceConsoleControls();
        renderConsoleBanner();
      }
    }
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
    updateCreateDefaultsUI();
  }
}

function resolvePrimaryWsAction(w) {
  const ver = w.version ?? 0;
  if (w.status === 'AWAITING_INPUT' && w.assigned_node_id) {
    return {
      kind: 'console',
      html: `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-violet-600 text-white hover:bg-violet-700 font-semibold">终端响应</button>`,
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
      kind: 'start',
      html: `<button type="button" data-action="ws-action" data-act="START" data-ver="${ver}" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-emerald-600 text-white hover:bg-emerald-700 font-semibold">启动</button>`,
    };
  }
  if (w.status === 'ACTIVE' || w.status === 'IDLE' || w.status === 'UNBOUND') {
    return {
      kind: 'console',
      html: `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" class="ws-act-btn inline-flex bg-slate-900 text-white hover:bg-slate-800 font-semibold">${w.status === 'UNBOUND' ? '按需交互' : '交互台'}</button>`,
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
  const btns = [
    primary.html,
    `<button type="button" data-action="open-detail" data-id="${idAttr}" class="ws-act-btn hidden xl:inline-flex border border-slate-200 bg-white text-slate-700 hover:bg-slate-50">编排</button>`,
    secondary2xl,
    `<button type="button" data-action="toggle-ws-menu" data-id="${idAttr}" aria-haspopup="menu" aria-expanded="${isMenuOpen ? 'true' : 'false'}" class="ws-act-more-btn" title="更多操作">···</button>`,
  ];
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
    `<button type="button" role="menuitem" data-action="open-files" data-id="${idAttr}" class="ws-menu-item"><span>📂 文件浏览主视图</span></button>`,
    `<button type="button" role="menuitem" data-action="open-detail" data-id="${idAttr}" class="ws-menu-item"><span>🧩 任务三层编排</span></button>`,
    `<button type="button" role="menuitem" data-action="open-context" data-id="${idAttr}" class="ws-menu-item"><span>📜 上下文与产物</span></button>`,
    `<button type="button" role="menuitem" data-action="view-states" data-id="${idAttr}" class="ws-menu-item"><span>🔖 检查点谱系</span></button>`,
  ];
  const consoleLabel = w.assigned_node_id
    ? (['ACTIVE', 'AWAITING_INPUT', 'IDLE'].includes(w.status) ? '💬 交互工作台 (ACP / 终端)' : '💬 工作台快照与历史')
    : '💬 交互工作台 (按需托管)';
  items.push(`<button type="button" role="menuitem" data-action="open-console" data-id="${idAttr}" class="ws-menu-item"><span>${consoleLabel}</span></button>`);
  items.push('<div class="ws-menu-divider"></div>');
  items.push('<div class="ws-menu-header">生命周期与调度</div>');
  if (w.status === 'IDLE' || w.status === 'BLOCKED') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="START" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>▶ 启动执行</span></button>`);
  } else if (w.status === 'ACTIVE' || w.status === 'AWAITING_INPUT') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="PAUSE" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>⏸ 暂停工作区</span></button>`);
  } else if (w.status === 'PAUSED') {
    items.push(`<button type="button" role="menuitem" data-action="ws-action" data-act="RESUME" data-ver="${ver}" data-id="${idAttr}" class="ws-menu-item"><span>▶ 恢复工作区</span></button>`);
  }
  const migrateText = w.status === 'UNBOUND' ? '🚀 派发到节点' : '⇄ 迁移 / 解绑';
  items.push(`<button type="button" role="menuitem" data-action="open-migrate" data-id="${idAttr}" class="ws-menu-item"><span>${migrateText}</span></button>`);
  items.push('<div class="ws-menu-divider"></div>');
  items.push(`<button type="button" role="menuitem" data-action="del-workspace" data-id="${idAttr}" class="ws-menu-item ws-menu-item-danger"><span>🗑 删除工作区</span></button>`);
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
  if (state.openRowMenuWsId) {
    const openWs = state.workspaces.find(w => w.workspace_id === state.openRowMenuWsId);
    const menu = document.getElementById('ws-row-menu');
    if (!openWs) {
      closeWsRowMenu();
    } else if (menu && !menu.classList.contains('hidden')) {
      menu.innerHTML = buildWsRowMenuHtml(openWs);
    }
  }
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
          <td class="py-3 px-4 max-w-md min-w-[240px]">
            <button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="group inline-flex flex-wrap items-center gap-1.5 text-left max-w-full" title="点击直接进入该工作区文件浏览主视图">
              <span class="text-slate-400 group-hover:text-indigo-600 transition-colors shrink-0" aria-hidden="true">📂</span>
              <span class="badge-mono font-bold text-indigo-700 group-hover:underline shrink-0">${esc(w.workspace_id)}</span>
              <span class="font-semibold text-slate-900 group-hover:text-indigo-700 group-hover:underline truncate">${esc(w.name)}</span>
            </button>
            <div class="text-[11px] text-slate-600 truncate mt-0.5" title="${esc(w.common_goal)}">${esc(w.common_goal)}</div>
            <div class="badge-mono text-[10px] text-slate-400 truncate mt-0.5">${esc(gitLabel)} · workspaces/${esc(w.work_dir || w.workspace_id)} · ${esc(policyLabel)}</div>
          </td>
          <td class="py-3 px-3 whitespace-nowrap">
            <span class="px-2 py-0.5 rounded bg-slate-100 font-semibold">${esc(w.priority)}</span>
            <div class="text-[11px] text-slate-500 mt-1">Epoch ${w.current_epoch} · Rev ${w.context_revision}</div>
          </td>
          <td class="py-3 px-3 whitespace-nowrap">
            <span class="px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}">${esc(sm.label)}</span>
            ${w.pending_interaction ? '<div class="text-[10px] text-violet-700 font-semibold mt-1">⚡ 等待人工响应</div>' : ''}
            ${w.active_item_id ? `<div class="badge-mono text-[10px] text-slate-500 mt-0.5 max-w-[148px] truncate" title="${esc(w.active_item_id)}">当前项: ${esc(w.active_item_id)}</div>` : ''}
          </td>
          <td class="py-3 px-3 badge-mono whitespace-nowrap">
            ${w.assigned_node_id ? `<span class="inline-block max-w-[180px] xl:max-w-[230px] truncate align-bottom text-slate-900 font-semibold" title="${esc(w.assigned_node_id)}">${esc(w.assigned_node_id)}</span>` : '<span class="text-amber-600">待调度池</span>'}
          </td>
          <td class="hidden xl:table-cell py-3 px-3 badge-mono text-[11px] text-slate-600 whitespace-nowrap">
            <div>SHA: ${esc(headShort)}</div>
            <div>Digest: ${esc(digestShort)}</div>
          </td>
          <td class="py-3 px-4 text-right whitespace-nowrap w-[1%]">
            ${workspaceActionsHtml(w)}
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
                <button type="button" data-action="open-files" data-id="${esc(w.workspace_id)}" class="font-semibold text-slate-900 hover:text-indigo-700 hover:underline truncate block w-full text-left" title="点击直接进入文件浏览主视图">📂 ${esc(w.name)}</button>
                <div class="text-[11px] text-slate-500 truncate">${esc(w.common_goal)}</div>
                <div class="text-[11px] text-slate-500 flex justify-between">
                  <span>Epoch ${w.current_epoch}</span>
                  <span class="badge-mono">${esc(w.assigned_node_id || '待分配')}</span>
                </div>
                <div class="flex gap-1 pt-1">
                  <button data-action="open-files" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-medium">文件</button>
                  <button data-action="open-detail" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded border border-slate-200 text-[11px]">编排</button>
                  <button data-action="open-console" data-id="${esc(w.workspace_id)}" class="flex-1 py-1 rounded bg-slate-900 text-white text-[11px]">${w.status === 'AWAITING_INPUT' ? '响应' : '交互台'}</button>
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
    const [detail, ctx] = await Promise.all([
      api.getWorkspaceDetail(wsId),
      api.getWorkspaceContext(wsId).catch(() => null),
    ]);
    state.wsDetail = detail;
    state.wsDetailCtx = ctx;
    renderWsDetail();
  } catch (err) {
    toast(err.message, true);
  }
}

function closeWsDetail() {
  state.openWsId = null;
  state.wsDetail = null;
  state.wsDetailCtx = null;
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

function renderWsDetail(opts = {}) {
  const detail = state.wsDetail;
  if (!detail || !detail.workspace) return;
  const w = detail.workspace;
  const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100' };

  document.getElementById('ws-detail-title').textContent = `${w.name} (${w.workspace_id})`;
  const stBadge = document.getElementById('ws-detail-status');
  stBadge.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
  stBadge.textContent = sm.label;
  document.getElementById('ws-detail-sub').textContent = `节点 ${w.assigned_node_id || '待调度池'} · 目录 workspaces/${w.work_dir || w.workspace_id} · Epoch ${w.current_epoch} · Context Rev ${w.context_revision} · Goal: ${w.common_goal}`;
  const detailConBtn = document.getElementById('ws-detail-console-btn');
  if (detailConBtn) {
    detailConBtn.classList.remove('hidden');
    detailConBtn.textContent = w.status === 'AWAITING_INPUT' ? '终端响应' : '交互工作台';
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

  const tasksHtml = tasks.map(t => {
    const tm = TASK_STATUS_META[t.status] || { label: t.status, cls: 'bg-slate-100' };
    const tItems = items.filter(it => it.task_id === t.task_id);
    const itemsHtml = tItems.map(it => {
      const im = ITEM_STATUS_META[it.status] || { label: it.status, cls: 'bg-slate-100' };
      const driver = DRIVER_MODE_META[it.driver_mode] || it.driver_mode;
      const acpCfg = it.driver_mode === 'ACP_AGENT' ? (it.driver_config || {}) : null;
      const outcomeStr = it.structured_outcome ? JSON.stringify(it.structured_outcome) : '';
      return `
        <div class="p-2.5 rounded-xl border border-slate-200 bg-white space-y-1.5">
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
              ${acpCfg ? `<button type="button" data-action="open-console" data-id="${esc(w.workspace_id)}" data-session="${esc(acpCfg.session_key || 'main')}" class="px-1.5 py-0.5 rounded bg-slate-900 text-white font-medium">进入对话</button>` : ''}
              ${itemActionsHtml(it)}
            </div>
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
      </div>
    `;
  }).join('') || '<div class="text-slate-400 text-center py-6 border border-dashed border-slate-300 rounded-xl">空工作区：暂无任务阶段，在上方输入执行项名称和命令即可自动建段编排。</div>';

  body.innerHTML = `
    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 grid grid-cols-2 sm:grid-cols-4 gap-3">
      <div><div class="text-[11px] text-slate-500">当前 Head SHA</div><div class="badge-mono font-semibold truncate">${esc(w.head_commit_sha || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">上下文三摘要</div><div class="badge-mono font-semibold truncate">${esc(w.context_digest_sha256 || '--')}</div></div>
      <div><div class="text-[11px] text-slate-500">资源配额</div><div class="font-semibold">${w.required_slots} 槽位 · ${w.disk_quota_mb} MB</div></div>
      <div><div class="text-[11px] text-slate-500">当前活跃执行项</div><div class="badge-mono font-semibold">${esc(w.active_item_id || '--')}</div></div>
      ${w.last_error ? `<div class="col-span-full text-[11px] text-rose-700 bg-rose-50 border border-rose-200 rounded-lg px-2.5 py-1.5">${esc(w.last_error)}</div>` : ''}
    </div>

    <!-- Supplemental Context Docs Accordion -->
    <div class="rounded-xl border border-slate-200 overflow-hidden">
      <button type="button" id="wd-docs-toggle" class="w-full px-3.5 py-2 bg-slate-50 hover:bg-slate-100 flex items-center justify-between text-left font-semibold text-slate-700">
        <span>${state.wdDocsOpen ? '▾' : '▸'} 补充上下文文档（${ctxFiles.length} 份 · 不替代工作区定义）</span>
        <span class="text-[11px] text-slate-500 font-normal">${canEditCtx ? '支持待调度工作区上传/移除 .md' : isBuiltinGit ? '已绑定节点，只读查看' : '外部 Git 模式由仓库自带'}</span>
      </button>
      <div class="${state.wdDocsOpen ? '' : 'hidden'} p-3 border-t border-slate-200 bg-white space-y-2">
        <div class="flex flex-wrap items-center gap-1.5">
          ${
            canEditCtx
              ? `<input id="wd-add-md-input" type="file" accept=".md,.markdown,text/markdown" multiple class="hidden" />
                 <button type="button" id="wd-add-md-btn" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-semibold text-slate-700">+ 上传补充 .md</button>`
              : `<span class="text-[11px] text-slate-400">${isBuiltinGit ? '提示：工作区解绑（UNBOUND）后可在线补充或移除 .md' : '外部 Git 仓库请在仓库内维护文档'}</span>`
          }
          ${ctxFiles
            .map(
              f => `
            <span class="inline-flex items-center rounded-lg border border-indigo-200 bg-indigo-50 overflow-hidden">
              <button type="button" data-action="preview-ws-md" data-ws-id="${esc(w.workspace_id)}" data-file="${esc(f.path)}" class="px-2.5 py-1 text-indigo-700 font-medium hover:bg-indigo-100">📄 ${esc(f.path)}</button>
              ${
                canEditCtx
                  ? `<button type="button" data-action="del-ws-md" data-ws-id="${esc(w.workspace_id)}" data-file="${esc(f.path)}" class="px-1.5 py-1 border-l border-indigo-200 text-rose-600 hover:bg-rose-50 font-bold" title="移除该补充文档">×</button>`
                  : ''
              }
            </span>
          `
            )
            .join('')}
          ${!ctxFiles.length && canEditCtx ? '<span class="text-[11px] text-slate-400">暂无补充文档，可按需上传说明或规范</span>' : ''}
        </div>
        ${
          isContextOnly && (ctxFiles.length > 0 || canEditCtx)
            ? '<div class="text-[11px] text-amber-800 bg-amber-50 border border-amber-200 rounded-lg px-2.5 py-1">当前保留模式为 CONTEXT_ONLY，首次检查点净化会清除非 .taskflow 文件；如需持久保留请先在「设置 (PATCH)」中切换为白名单模式。</div>'
            : ''
        }
      </div>
    </div>

    <!-- Quick-Add TaskItem Card (Minimal Default + Collapsed Advanced) -->
    <form id="wd-quick-add-form" data-ws-id="${esc(w.workspace_id)}" class="p-3.5 rounded-2xl border border-slate-200 bg-slate-50/70 space-y-2.5">
      <div class="flex flex-wrap items-center justify-between gap-2">
        <span class="font-bold text-slate-800">快速添加执行项（默认自动归入当前阶段并即时调度）</span>
        <div class="flex items-center gap-3 text-[11px]">
          ${items.length >= 2 ? `<button type="button" id="wd-dag-toggle" class="font-semibold text-indigo-600 hover:underline">${state.wdDagOpen ? '隐藏 DAG 依赖图' : '查看 DAG 依赖图'}</button>` : ''}
          <button type="button" id="wd-adv-toggle" class="font-semibold text-indigo-600 hover:underline">${state.wdAdvOpen ? '▾ 收起高级微调' : '▸ 高级微调（阶段/依赖/驱动/钩子）'}</button>
        </div>
      </div>
      <div class="grid grid-cols-1 sm:grid-cols-12 gap-2 items-center">
        <input id="qt-name" name="name" required placeholder="执行项名称 *" class="sm:col-span-4 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white" />
        <input id="qt-cmd" name="exec_command" required placeholder="执行命令 (exec_command) *，如 pytest -q" class="sm:col-span-6 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
        <button type="submit" class="sm:col-span-2 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">+ 添加执行项</button>
      </div>

      <div id="wd-adv-body" class="${state.wdAdvOpen ? '' : 'hidden'} pt-2.5 border-t border-dashed border-slate-300 space-y-2.5">
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
          <div>
            <label class="block font-medium text-slate-600 mb-1">归属阶段 (WorkTask)</label>
            <div class="flex gap-1.5">
              <select id="qt-task-select" class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white">
                ${tasks.length ? tasks.map(t => `<option value="${esc(t.task_id)}" ${defaultTask && t.task_id === defaultTask.task_id ? 'selected' : ''}>L2 #${t.seq_order} ${esc(t.name)}</option>`).join('') : '<option value="__auto__">主执行序列 (自动创建)</option>'}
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
              <option value="PTY_CONSOLE" selected>PTY 实时终端 (PTY_CONSOLE)</option>
              <option value="STRUCTURED_IPC">结构化 NDJSON 侧信道 (STRUCTURED_IPC)</option>
              <option value="ACP_AGENT">ACP 智能体会话 (ACP_AGENT)</option>
            </select>
          </div>
        </div>
        <div id="qt-acp-box" class="hidden grid grid-cols-2 sm:grid-cols-4 gap-2 p-2.5 rounded-xl border border-indigo-200 bg-indigo-50/40">
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">Agent Profile</label>
            <select id="qt-acp-profile" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono">
              ${(state.clusterProfiles.length ? state.clusterProfiles.map(v => v.profile).filter(Boolean) : [{ id: 'agy', available: true }]).map(p => `<option value="${esc(p.id)}" ${p.available ? '' : 'disabled'}>${esc(p.id)}${p.version ? ` v${esc(p.version)}` : ''}</option>`).join('')}
            </select>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">SessionMode</label>
            <select id="qt-acp-mode" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white">
              <option value="MULTI_TURN" selected>MULTI_TURN (常会话)</option>
              <option value="SINGLE_TURN">SINGLE_TURN (单轮)</option>
            </select>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">session_key</label>
            <input id="qt-acp-key" list="qt-session-list" value="main" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono" />
            <datalist id="qt-session-list">${existingSessionKeys.map(k => `<option value="${esc(k)}"></option>`).join('')}</datalist>
          </div>
          <div>
            <label class="block text-[11px] font-medium text-slate-600 mb-1">权限策略</label>
            <select id="qt-acp-perm" class="w-full px-2 py-1 border border-slate-200 rounded-lg bg-white font-mono">
              <option value="AUTO_IN_WORKSPACE" selected>AUTO_IN_WORKSPACE</option>
              <option value="APPROVE_WRITES">APPROVE_WRITES</option>
              <option value="APPROVE_ALL">APPROVE_ALL</option>
            </select>
          </div>
        </div>
        <div class="grid grid-cols-1 sm:grid-cols-2 gap-2.5">
          <div>
            <label class="block font-medium text-slate-600 mb-1">前置依赖项 (depends_on)</label>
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
                  : '<span class="text-slate-400">暂无前序可执行项</span>'
              }
            </div>
          </div>
          <div>
            <label class="block font-medium text-slate-600 mb-1">优雅冻结钩子 (quiesce_hook_cmd，可选)</label>
            <input id="qt-hook" placeholder="例如：./scripts/flush_checkpoint.sh" class="w-full px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
          </div>
        </div>
        <div class="flex flex-wrap items-center gap-4 text-slate-700">
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="qt-resumable" type="checkbox" checked class="rounded border-slate-300" />
            <span>支持断点续跑 (<code class="font-mono">resumable</code>)</span>
          </label>
          <label class="flex items-center gap-1.5 cursor-pointer">
            <input id="qt-cross" type="checkbox" class="rounded border-slate-300" />
            <span>声明可跨 OS 迁移</span>
          </label>
        </div>
      </div>
    </form>

    <div id="wd-dag-box" class="${state.wdDagOpen && items.length >= 2 ? '' : 'hidden'} p-3 rounded-xl border border-slate-200 bg-white overflow-x-auto"></div>

    <div class="space-y-3">
      <div class="flex items-center justify-between">
        <h4 class="font-bold text-slate-800">阶段任务与执行项 (WorkTask → TaskItem)</h4>
        <div class="flex flex-wrap gap-1.5">${workspaceActionsHtml(w)}</div>
      </div>
      ${tasksHtml}
    </div>
  `;

  if (state.wdDagOpen && items.length >= 2) {
    renderDagSvgInto(document.getElementById('wd-dag-box'), items);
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

  body.querySelector('#wd-docs-toggle')?.addEventListener('click', () => {
    state.wdDocsOpen = !state.wdDocsOpen;
    renderWsDetail();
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
        ? '首轮 Prompt / 指令 *，如 请排查 auth 中间件问题'
        : '执行命令 (exec_command) *，如 pytest -q';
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
      toast(`已为 ${w.workspace_id} 补充 ${files.length} 份 .md 上下文文档`);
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

function setSseBadge(label, cls) {
  const el = document.getElementById('wc-sse-badge');
  if (!el) return;
  el.textContent = label;
  el.className = `px-2 py-0.5 rounded-full border text-[11px] font-semibold ${cls}`;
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
  if (typeof payload.rawOutput === 'string' && payload.rawOutput) {
    parts.push(payload.rawOutput);
  } else if (payload.rawOutput && typeof payload.rawOutput === 'object') {
    parts.push(JSON.stringify(payload.rawOutput, null, 2));
  }
  if (Array.isArray(payload.content)) {
    payload.content.forEach(item => {
      if (item?.content?.text) parts.push(item.content.text);
      else if (typeof item?.text === 'string') parts.push(item.text);
    });
  }
  if (!parts.length && payload.rawInput) {
    parts.push(typeof payload.rawInput === 'string' ? payload.rawInput : JSON.stringify(payload.rawInput, null, 2));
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
      completed: fromHistory,
      stopReason: '',
    };
    bucket.turnOrder.push(turnIdx);
    bucket.turnOrder.sort((a, b) => a - b);
  }
  const turn = bucket.turns[turnIdx];
  const kind = String(rec.kind || '');
  const payload = rec.payload || {};

  if (kind === 'USER_PROMPT') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
      turn.completed = false;
    }
    turn.userText = extractAcpText(payload) || turn.userText;
    turn.timestamp = rec.timestamp || turn.timestamp;
    if (!fromHistory && skey === lc.sessionKey && rec.seq > 0 && !turn.completed) {
      lc.turnStreaming = true;
    }
  } else if (kind === 'AGENT_THOUGHT_CHUNK') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
      turn.completed = false;
    }
    turn.thoughtText += extractAcpText(payload);
  } else if (kind === 'AGENT_MESSAGE_CHUNK') {
    if (turn.optimisticFailed) {
      turn.optimisticFailed = false;
      turn.assistantText = '';
      turn.completed = false;
    }
    turn.assistantText += extractAcpText(payload);
  } else if (kind === 'PLAN') {
    if (Array.isArray(payload.entries)) {
      turn.planEntries = payload.entries;
    }
  } else if (kind === 'TOOL_CALL' || kind === 'TOOL_CALL_UPDATE') {
    const execId = String(payload.toolCallId || payload.id || `exec-${rec.seq || makeKey('t')}`);
    let ex = lc.executions.find(x => x.exec_id === execId);
    if (!ex) {
      const targetLoc = Array.isArray(payload.locations) && payload.locations[0]?.path
        ? payload.locations[0].path
        : (payload.rawInput?.path || payload.rawInput?.command || '');
      ex = {
        exec_id: execId,
        session_key: skey,
        kind: String(payload.kind || '').toLowerCase() === 'execute' ? 'command' : 'tool',
        name: payload.title || payload.name || payload.toolName || 'tool_call',
        target: targetLoc,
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
  } else if (kind === 'TURN_COMPLETED') {
    turn.completed = true;
    turn.stopReason = payload.stop_reason || 'end_turn';
    if (payload.error && !turn.assistantText) {
      turn.assistantText = `**执行失败**：\`${payload.error}\``;
    }
    if (!fromHistory && skey === lc.sessionKey) {
      lc.turnStreaming = false;
      lc.executions.forEach(ex => {
        if (ex.session_key === skey && ex.turn === turnIdx && ex.status === 'running') {
          ex.status = payload.error ? 'failed' : 'completed';
        }
      });
    }
  } else if (kind === 'SESSION_CLOSED') {
    turn.completed = true;
    if (!fromHistory && skey === lc.sessionKey) {
      lc.turnStreaming = false;
    }
  }
}

function syncWorkspaceConsoleHeaderMeta() {
  const lc = state.liveConsole;
  if (!lc.open || !lc.wsId) return;
  const w = getConsoleWorkspace();
  const switcher = document.getElementById('wc-ws-switcher');
  if (switcher && state.allWorkspaces.length) {
    const sig = state.allWorkspaces.map(x => `${x.workspace_id}:${x.status}`).join('|');
    if (switcher.dataset.sig !== sig) {
      switcher.dataset.sig = sig;
      switcher.innerHTML = state.allWorkspaces
        .map(x => `<option value="${esc(x.workspace_id)}">${esc(x.workspace_id)} · ${esc(x.name)}</option>`)
        .join('');
    }
    switcher.value = lc.wsId;
  }

  const wsName = w?.name || lc.wsId;
  const st = w?.status || lc.wsStatus || '';
  const sm = WS_STATUS_META[st] || { label: st || '--', badge: 'bg-slate-100 text-slate-700 border-slate-200' };
  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = `工作区交互工作台 · ${wsName}`;
  if (subEl) subEl.textContent = `${lc.wsId} · 按需托管终端与 ACP 对话主视图 · 并发命令/工具可观测且不阻塞对话输入`;

  const stEl = document.getElementById('wc-ws-status');
  if (stEl) {
    stEl.className = `px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
    stEl.textContent = sm.label;
  }

  const nodeId = w?.assigned_node_id || lc.snapshot?.node_id || null;
  const epoch = w?.current_epoch ?? lc.epoch ?? 1;
  const hostEl = document.getElementById('wc-hosting-badge');
  if (hostEl) {
    if (nodeId) {
      hostEl.className = 'px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-emerald-50 text-emerald-700 border-emerald-200';
      hostEl.textContent = `● 已托管 @ ${nodeId} (Epoch ${epoch})`;
    } else {
      hostEl.className = 'px-2.5 py-0.5 rounded-full border text-[11px] font-semibold bg-slate-100 text-slate-700 border-slate-200';
      hostEl.textContent = '○ 未托管 (按需调度)';
    }
  }

  const migBtn = document.getElementById('wc-act-migrate');
  if (migBtn) migBtn.textContent = st === 'UNBOUND' ? '🚀 派发节点' : '⇄ 跨节点迁移';

  const goalEl = document.getElementById('wc-ws-goal');
  if (goalEl) goalEl.textContent = `目标：${w?.common_goal || '--'}`;
  const metaEl = document.getElementById('wc-ws-meta');
  if (metaEl) {
    const rev = w?.context_revision ?? 0;
    const sha = (w?.head_commit_sha || '--').slice(0, 8);
    metaEl.textContent = `workspaces/${w?.work_dir || lc.wsId} · Epoch ${epoch} · Rev ${rev} · SHA ${sha}`;
  }

  const card = document.getElementById('wc-main-card');
  const fsBtn = document.getElementById('wc-fullscreen-btn');
  const exitFsBtn = document.getElementById('wc-exit-fullscreen-btn');
  const fsTitle = document.getElementById('wc-fs-title');
  const isFs = Boolean(lc.fullscreen);
  if (card) card.classList.toggle('wc-fullscreen', isFs);
  if (fsBtn) fsBtn.textContent = isFs ? '✕ 退出全屏' : '⛶ 沉浸全屏';
  if (exitFsBtn) exitFsBtn.classList.toggle('hidden', !isFs);
  if (fsTitle) {
    fsTitle.classList.toggle('hidden', !isFs);
    fsTitle.textContent = isFs ? `${lc.wsId} · ${wsName}` : '';
  }
  syncFullscreenBodyLock();
}

function renderWorkspaceConsoleControls() {
  const lc = state.liveConsole;
  if (!lc.open) return;
  const chPill = document.getElementById('wc-channel-pill');
  const acpCtrl = document.getElementById('wc-acp-controls');
  const ptyCtrl = document.getElementById('wc-pty-controls');

  if (chPill) {
    if (lc.channel === 'pty') {
      chPill.className = 'px-2.5 py-1 rounded-lg border border-slate-800 bg-slate-900 text-white text-[11px] font-semibold';
      chPill.textContent = `🖥️ 主通道：${DRIVER_MODE_META[lc.driverMode] || '托管终端'}`;
    } else if (lc.channel === 'acp') {
      chPill.className = 'px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-800 text-[11px] font-semibold';
      const bucket = ensureSessionBucket(lc.sessionKey);
      chPill.textContent = `💬 主通道：ACP 对话 (${bucket.turnOrder.length} 轮)`;
    } else {
      chPill.className = 'px-2.5 py-1 rounded-lg border border-slate-200 bg-white text-slate-700 text-[11px] font-semibold';
      chPill.textContent = '⏸ 主通道：按需待选';
    }
  }
  acpCtrl?.classList.toggle('hidden', lc.channel === 'pty');
  ptyCtrl?.classList.toggle('hidden', lc.channel !== 'pty');

  const sessSel = document.getElementById('wc-session-select');
  if (sessSel) {
    const opts = lc.sessionKeys.map(k => {
      const cnt = lc.turnsBySession[k]?.turnOrder?.length || 0;
      return `<option value="${esc(k)}">${esc(k)}${cnt ? ` (${cnt}轮)` : ''}</option>`;
    }).join('') + '<option value="__new__">+ 新建会话...</option>';
    sessSel.innerHTML = opts;
    sessSel.value = lc.sessionKey;
  }

  const profSel = document.getElementById('wc-profile-select');
  if (profSel) {
    const profiles = state.clusterProfiles.length
      ? state.clusterProfiles.map(v => v.profile).filter(Boolean)
      : [{ id: 'agy', available: true }];
    profSel.innerHTML = profiles
      .map(p => `<option value="${esc(p.id)}" ${p.available ? '' : 'disabled'}>${esc(p.id)}${p.version ? ` v${esc(p.version)}` : ''}</option>`)
      .join('');
    if ([...profSel.options].some(o => o.value === lc.agentProfile && !o.disabled)) {
      profSel.value = lc.agentProfile;
    }
  }

  const permSel = document.getElementById('wc-perm-select');
  if (permSel) permSel.value = lc.permissionMode || 'AUTO_IN_WORKSPACE';

  const items = lc.detail?.items || [];
  const activeIdleItem = items.find(
    it =>
      it.driver_mode === 'ACP_AGENT' &&
      it.status === 'SESSION_IDLE' &&
      (it.driver_config?.session_key || 'main') === lc.sessionKey
  );
  document.getElementById('wc-complete-session-btn')?.classList.toggle(
    'hidden',
    !(lc.channel === 'acp' && activeIdleItem && lc.interactive)
  );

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
        ? '输入文本并回车发送至当前托管终端 stdin...'
        : '当前工作区暂无运行中的 PTY 终端，可先在上方“切换/启动托管终端”';
    }
    if (submitBtn) {
      submitBtn.disabled = !lc.interactive;
      submitBtn.textContent = '写入 stdin';
    }
    stopBtn?.classList.add('hidden');
  } else {
    if (prefixEl) {
      prefixEl.textContent = 'ACP >';
      prefixEl.className = 'badge-mono text-indigo-600 font-bold shrink-0';
    }
    const isMigrating = lc.wsStatus === 'MIGRATING';
    if (inpEl) {
      inpEl.disabled = isMigrating;
      inpEl.placeholder = isMigrating
        ? '工作区正在迁移中，请稍候...'
        : lc.turnStreaming
          ? 'Agent 正在回复，你仍可随时输入下一句（自动排队衔接）...'
          : runCnt > 0
            ? `后台有 ${runCnt} 条工具/命令运行中，输入不受阻（Enter 发送 ACP 对话）...`
            : `输入指令与 ${lc.agentProfile} 对话（会话 ${lc.sessionKey} · 未托管时将自动按需调度）...`;
    }
    if (submitBtn) {
      submitBtn.disabled = isMigrating;
      submitBtn.textContent = lc.turnStreaming ? '排队发送' : '发送';
    }
    stopBtn?.classList.toggle('hidden', !(lc.channel === 'acp' && lc.turnStreaming && lc.interactive));
  }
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
    listEl.innerHTML = filtered.length
      ? filtered.map(ex => {
          const sel = ex.exec_id === lc.selectedExecId;
          const badge = ex.status === 'running'
            ? '<span class="px-1.5 py-0.5 rounded bg-emerald-100 text-emerald-700 font-semibold text-[10px]">● 运行中</span>'
            : ex.status === 'awaiting_approval'
              ? '<span class="px-1.5 py-0.5 rounded bg-violet-100 text-violet-700 font-semibold text-[10px]">⏳ 待审批</span>'
              : ex.status === 'blocked'
                ? '<span class="px-1.5 py-0.5 rounded bg-rose-100 text-rose-700 font-semibold text-[10px]">🚫 拦截</span>'
                : ex.status === 'stopped' || ex.status === 'failed'
                  ? `<span class="px-1.5 py-0.5 rounded bg-amber-100 text-amber-800 font-semibold text-[10px]">${ex.status === 'failed' ? '✕ 失败' : '⏹ 已停止'}</span>`
                  : '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 font-semibold text-[10px]">✓ 完成</span>';
          return `
            <div data-select-exec="${esc(ex.exec_id)}" class="p-2.5 cursor-pointer hover:bg-slate-50 flex items-center justify-between gap-2 ${sel ? 'bg-indigo-50/70 border-l-2 border-indigo-600' : ''}">
              <div class="min-w-0">
                <div class="flex items-center gap-1.5">
                  <span class="text-[11px]">${ex.kind === 'command' ? '⚙️' : '🔧'}</span>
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

  const detailEl = document.getElementById('wc-tool-detail');
  if (!detailEl) return;
  const selEx = listAll.find(e => e.exec_id === lc.selectedExecId);
  if (!selEx) {
    detailEl.innerHTML = '<div class="flex-1 flex items-center justify-center text-slate-400 p-4">选择上方命令或工具查看实时输出与详情</div>';
    return;
  }
  const outputText = selEx.output || (lc.channel === 'pty' && selEx.kind === 'command'
    ? lc.chunks.map(c => c.text).join('')
    : '(暂无输出内容)');
  detailEl.innerHTML = `
    <div class="px-3.5 py-2 border-b border-slate-200 bg-white flex flex-wrap items-center justify-between gap-2 text-[11px] shrink-0">
      <div class="min-w-0">
        <div class="badge-mono font-bold text-slate-900 truncate">${esc(selEx.name)}</div>
        <div class="text-slate-500 truncate">${esc(selEx.target || selEx.detail || '')} · Turn #${selEx.turn || 0}</div>
      </div>
      ${selEx.status === 'running' && lc.interactive ? '<button type="button" data-action="wc-interrupt-turn" class="px-2 py-1 rounded bg-rose-600 text-white font-semibold shrink-0">中断执行</button>' : ''}
    </div>
    <pre class="console-screen flex-1 overflow-y-auto p-3 text-[11px] whitespace-pre-wrap break-words">${esc(outputText)}</pre>
  `;
}

function renderAcpTurnCard(turn) {
  const lc = state.liveConsole;
  const userHtml = turn.userText ? `
    <div class="flex justify-end">
      <div class="max-w-[82%] space-y-1">
        <div class="text-right text-[10px] text-slate-400 badge-mono">你 · Turn #${turn.turnIndex} · ${esc(lc.sessionKey)} ${turn.timestamp ? `· ${esc(turn.timestamp)}` : ''}</div>
        <div class="px-3.5 py-2.5 rounded-2xl rounded-tr-sm bg-indigo-600 text-white shadow-sm leading-relaxed whitespace-pre-wrap">${esc(turn.userText)}</div>
      </div>
    </div>
  ` : '';

  const thoughtHtml = turn.thoughtText ? `
    <details class="rounded-xl border border-slate-200 bg-slate-50 px-3 py-1.5 text-[11px] text-slate-600">
      <summary class="cursor-pointer font-medium select-none text-slate-700">💭 思考过程 (thought)</summary>
      <div class="mt-1.5 pt-1.5 border-t border-slate-200 leading-relaxed whitespace-pre-wrap">${esc(turn.thoughtText)}</div>
    </details>
  ` : '';

  const planHtml = (turn.planEntries && turn.planEntries.length) ? `
    <div class="rounded-xl border border-slate-200 bg-slate-50/70 px-3 py-2 text-[11px] space-y-1">
      <div class="font-semibold text-slate-700">📋 执行计划</div>
      ${turn.planEntries.map(p => {
        const st = String(p.status || '').toLowerCase();
        const mark = st === 'completed' ? '<span class="text-emerald-600">✓</span>' : st === 'in_progress' ? '<span class="text-indigo-600">●</span>' : '<span class="text-amber-600">○</span>';
        return `<div class="flex items-center gap-1.5">${mark}<span>${esc(p.content || p.title || '')}</span></div>`;
      }).join('')}
    </div>
  ` : '';

  const execRefs = (turn.execIds || []).map(id => lc.executions.find(e => e.exec_id === id)).filter(Boolean);
  const execHtml = execRefs.length ? `
    <div class="flex flex-wrap gap-1.5">
      ${execRefs.map(ex => {
        const stBadge = ex.status === 'running'
          ? '<span class="text-emerald-700 font-semibold">● 运行中</span>'
          : ex.status === 'awaiting_approval'
            ? '<span class="text-violet-700 font-semibold">⏳ 待审批</span>'
            : ex.status === 'blocked'
              ? '<span class="text-rose-700 font-semibold">🚫 拦截</span>'
              : ex.status === 'failed' || ex.status === 'stopped'
                ? '<span class="text-amber-700 font-semibold">✕ 中止</span>'
                : '<span class="text-emerald-700 font-semibold">✓ 完成</span>';
        return `
          <button type="button" data-open-exec="${esc(ex.exec_id)}" class="inline-flex items-center gap-1.5 px-2.5 py-1 rounded-lg border border-slate-200 bg-slate-50 hover:bg-indigo-50 hover:border-indigo-200 text-[11px] text-left transition">
            <span>${ex.kind === 'command' ? '⚙️' : '🔧'}</span>
            <span class="badge-mono font-semibold text-slate-800 max-w-[240px] truncate">${esc(ex.name)}</span>
            ${ex.target ? `<code class="badge-mono text-slate-500 max-w-[160px] truncate">${esc(ex.target)}</code>` : ''}
            ${stBadge}
          </button>
        `;
      }).join('')}
    </div>
  ` : '';

  const hasAssistantBody = Boolean(turn.thoughtText || turn.planEntries?.length || execRefs.length || turn.assistantText || !turn.completed);
  const assistantHtml = hasAssistantBody ? `
    <div class="flex justify-start">
      <div class="max-w-[92%] w-full sm:w-auto sm:min-w-[380px] space-y-1">
        <div class="flex items-center gap-1.5 text-[10px] text-slate-500 badge-mono">
          <span class="px-1.5 py-0.5 rounded bg-indigo-50 text-indigo-700 font-semibold">${esc(lc.agentProfile)}</span>
          <span>Turn #${turn.turnIndex}</span>
          ${!turn.completed ? '<span class="text-emerald-600 font-semibold acp-pulse-dot">● 输出中</span>' : ''}
        </div>
        <div class="p-3.5 rounded-2xl rounded-tl-sm bg-white border border-slate-200 shadow-sm space-y-2.5">
          ${thoughtHtml}
          ${planHtml}
          ${execHtml}
          <div class="acp-msg-prose text-slate-800 leading-relaxed">${turn.assistantText ? feRenderMarkdownSafe(turn.assistantText) : '<span class="text-slate-400">正在等待 Agent 响应...</span>'}</div>
        </div>
      </div>
    </div>
  ` : '';

  return userHtml + assistantHtml;
}

function renderConsoleOutput() {
  const lc = state.liveConsole;
  if (!lc.open) return;
  syncWorkspaceConsoleHeaderMeta();
  renderWorkspaceConsoleControls();
  renderConsoleBanner();

  const vp = document.getElementById('wc-primary-viewport');
  if (vp) {
    if (lc.channel === 'pty') {
      vp.className = 'console-screen flex-1 overflow-y-auto p-4 whitespace-pre-wrap break-words text-[12px]';
      const html = lc.chunks.map(c => {
        if (c.channel === 'SYSTEM_EVENT') return `<div class="text-amber-300 text-[11px] my-1">[系统] ${esc(c.text)}</div>`;
        if (c.channel === 'STDERR') return `<span class="text-rose-300">${renderAnsiHtml(c.text)}</span>`;
        return `<span>${renderAnsiHtml(c.text)}</span>`;
      }).join('');
      vp.innerHTML = html || '<span class="text-slate-500">等待托管终端输出流...</span>';
      if (document.getElementById('wc-autoscroll')?.checked !== false) {
        vp.scrollTop = vp.scrollHeight;
      }
    } else if (lc.channel === 'acp') {
      vp.className = 'flex-1 overflow-y-auto bg-slate-50/70 p-4 space-y-3 text-[12px]';
      const bucket = ensureSessionBucket(lc.sessionKey);
      const turnsHtml = bucket.turnOrder.map(idx => renderAcpTurnCard(bucket.turns[idx])).join('');
      const queuedHtml = (lc.queuedPrompts || []).map((q, idx) => `
        <div class="flex justify-end">
          <div class="max-w-[80%] space-y-1">
            <div class="text-right text-[10px] text-amber-700 badge-mono">⏳ 已排队待发 (#${idx + 1})</div>
            <div class="px-3.5 py-2 rounded-2xl rounded-tr-sm bg-indigo-50 border border-indigo-200 text-indigo-950">${esc(q)}</div>
          </div>
        </div>
      `).join('');
      vp.innerHTML = turnsHtml + queuedHtml || `
        <div class="h-full flex items-center justify-center text-slate-400 text-xs">
          当前会话 (${esc(lc.sessionKey)}) 暂无历史记录，请在下方直接输入指令开始对话
        </div>
      `;
      vp.scrollTop = vp.scrollHeight;
    } else {
      const w = getConsoleWorkspace();
      const nodeId = w?.assigned_node_id || null;
      vp.className = 'flex-1 overflow-y-auto bg-slate-50/60 p-6 flex items-center justify-center';
      vp.innerHTML = `
        <div class="max-w-xl w-full bg-white rounded-2xl border border-slate-200 shadow-sm p-6 space-y-4 text-xs">
          <div>
            <div class="font-bold text-sm text-slate-900">${nodeId ? `工作区当前空闲（已托管于 ${esc(nodeId)}）` : '工作区当前未托管（按需调度）'}</div>
            <p class="text-slate-500 mt-1 leading-relaxed">
              ${nodeId
                ? '你可以按需选择下方的推进方式：开启 ACP 多轮对话，或拉起交互式托管终端 (PTY Shell)。'
                : '当前工作区未占用节点槽位。在下方输入发送首句 ACP 对话，或点击启动托管终端时，系统将自动按需调度兼容节点并激活工作区。'}
            </p>
          </div>
          <div class="grid grid-cols-1 sm:grid-cols-2 gap-3">
            <button type="button" data-action="wc-start-acp" class="p-4 rounded-xl border-2 border-indigo-200 bg-indigo-50/50 hover:bg-indigo-50 text-left space-y-1 transition">
              <div class="font-bold text-indigo-900 text-xs">💬 开启 ACP 对话 (${esc(lc.agentProfile)})</div>
              <div class="text-[11px] text-indigo-700">进入多轮对话流，工具与命令并发可见且不锁输入</div>
            </button>
            <button type="button" data-action="wc-start-pty-prompt" class="p-4 rounded-xl border border-slate-200 bg-slate-50 hover:bg-slate-100 text-left space-y-1 transition">
              <div class="font-bold text-slate-900 text-xs">🖥️ 启动托管终端 (PTY Shell)</div>
              <div class="text-[11px] text-slate-600">按需拉起交互终端，可随时查看实时流与输入 stdin</div>
            </button>
          </div>
          <div id="wc-pty-launch-box" class="hidden p-3 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
            <label class="block font-semibold text-slate-700">启动托管终端命令</label>
            <div class="flex gap-2">
              <input id="wc-pty-launch-cmd" type="text" value="${esc(resolveDefaultPtyCommand(w))}" class="flex-1 px-2.5 py-1.5 border border-slate-200 rounded-lg bg-white font-mono" />
              <button type="button" data-action="wc-confirm-start-pty" class="px-3 py-1.5 rounded-lg bg-slate-900 text-white font-semibold">启动并进入</button>
            </div>
          </div>
          <div class="text-[11px] text-slate-400 text-center">提示：直接在最下方输入框提问按 Enter 也会自动按需托管并开启 ACP 对话</div>
        </div>
      `;
    }
  }

  renderToolsPane();
}

function reconcileConsoleWorkspaceState(curWs) {
  const lc = state.liveConsole;
  const st = curWs?.status || lc.wsStatus || '';
  if (!['PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(st)) {
    return false;
  }
  let changed = false;
  if (lc.turnStreaming) {
    lc.turnStreaming = false;
    changed = true;
  }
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
  return changed;
}

function renderConsoleBanner() {
  const lc = state.liveConsole;
  const truncBanner = document.getElementById('wc-truncation-banner');
  if (!truncBanner) return;
  const w = getConsoleWorkspace();
  const st = w?.status || lc.wsStatus || '';
  const wsErr = String(w?.last_error || '').trim();
  const baseCls = 'px-4 py-2 border-b text-[11px] shrink-0';

  if (wsErr && ['PAUSED', 'BLOCKED'].includes(st)) {
    const stLabel = WS_STATUS_META[st]?.label || st;
    truncBanner.className = `${baseCls} bg-rose-50 border-rose-200 text-rose-800`;
    truncBanner.textContent = `当前工作区状态为「${stLabel}」· 最近错误：${wsErr}`;
    truncBanner.classList.remove('hidden');
  } else if (!lc.interactive && lc.wsStatus && lc.wsStatus !== 'IDLE' && lc.wsStatus !== 'UNBOUND') {
    const stLabel = WS_STATUS_META[lc.wsStatus]?.label || lc.wsStatus;
    truncBanner.className = `${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
    truncBanner.textContent = `当前工作区状态为「${stLabel}」，Agent 上暂无实时流（仍可在 ACP 对话区直接发送指令重新激活）。`;
    truncBanner.classList.remove('hidden');
  } else if (lc.truncationMsg) {
    truncBanner.className = `${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
    truncBanner.textContent = lc.truncationMsg;
    truncBanner.classList.remove('hidden');
  } else if (lc.oldestBufferedSeq > 1) {
    truncBanner.className = `${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
    truncBanner.textContent = `历史日志已截断：仅保留自 seq #${lc.oldestBufferedSeq} 起的近期缓冲（2MB 环形缓冲窗口）`;
    truncBanner.classList.remove('hidden');
  } else {
    truncBanner.className = `hidden ${baseCls} bg-amber-50 border-amber-200 text-amber-900`;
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
}

function renderConsoleInteraction() {
  const bar = document.getElementById('wc-interaction-bar');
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
      <div class="font-bold text-violet-900">⚡ 等待交互响应 / 权限审批 (${esc(inter.item_id)})</div>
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
  lc.rawEvents.push(`[${chunk.channel || 'STDOUT'} seq=${chunk.seq}] ${String(chunk.text || '').trimEnd()}`);
  if (lc.rawEvents.length > 600) lc.rawEvents.splice(0, lc.rawEvents.length - 600);
  if (chunk.seq > lc.lastSeq) lc.lastSeq = chunk.seq;
  if (lc.open) renderConsoleOutput();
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
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;
  const st = getConsoleWorkspace()?.status || state.liveConsole.wsStatus || '';
  if (['PAUSED', 'COMPLETED', 'UNBOUND', 'MIGRATING'].includes(st)) {
    disconnectConsoleSse();
    syncLiveConsoleInteractiveState();
    return;
  }
  if (state.liveConsole.reconnectAttempts >= 5) {
    setSseBadge(`${baseReason} (请点击更多->重连)`, 'border-rose-200 bg-rose-50 text-rose-700');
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
  setSseBadge('签发 Ticket...', 'border-amber-200 bg-amber-50 text-amber-700');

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
        renderConsoleOutput();
        if (upd.kind === 'TURN_COMPLETED') {
          refreshConsoleDetailAsync(wsId);
        }
        if (wasStreaming && !state.liveConsole.turnStreaming && state.liveConsole.queuedPrompts.length > 0) {
          const nextPrompt = state.liveConsole.queuedPrompts.shift();
          setTimeout(() => submitAcpWorkspaceTurn(nextPrompt), 120);
        }
      } catch (_) {}
    });

    es.addEventListener('state_changed', ev => {
      try {
        const data = JSON.parse(ev.data);
        if (typeof data.epoch === 'number') state.liveConsole.epoch = data.epoch;
        if (data.active_item_id) state.liveConsole.activeItemId = data.active_item_id;
        if (data.workspace_status) state.liveConsole.wsStatus = data.workspace_status;
        if (data.workspace_status !== 'AWAITING_INPUT') {
          state.liveConsole.pendingInteraction = null;
          renderConsoleInteraction();
        }
        if (
          data.item_status === 'SESSION_IDLE' ||
          data.workspace_status === 'IDLE' ||
          ['BLOCKED', 'PAUSED', 'COMPLETED'].includes(data.workspace_status) ||
          ['FAILED', 'PAUSED', 'COMPLETED', 'SKIPPED'].includes(data.item_status)
        ) {
          state.liveConsole.turnStreaming = false;
          if (
            ['BLOCKED', 'PAUSED', 'COMPLETED'].includes(data.workspace_status) ||
            ['FAILED', 'PAUSED', 'COMPLETED', 'SKIPPED'].includes(data.item_status)
          ) {
            const b = ensureSessionBucket(state.liveConsole.sessionKey);
            const lastIdx = b.turnOrder.at(-1);
            if (lastIdx && b.turns[lastIdx] && !b.turns[lastIdx].completed) {
              b.turns[lastIdx].completed = true;
              if (
                !b.turns[lastIdx].assistantText &&
                (data.workspace_status === 'BLOCKED' || data.item_status === 'FAILED')
              ) {
                b.turns[lastIdx].assistantText = '**当前轮执行失败或已阻断，请查看右侧工具输出或重新发送指令。**';
              }
            }
          }
          refreshConsoleDetailAsync(wsId);
        }
        syncLiveConsoleInteractiveState();
        if (!state.liveConsole.interactive) {
          disconnectConsoleSse();
        }
        renderConsoleOutput();
        refreshData();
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
    turnStreaming: false,
    queuedPrompts: [],
    pendingInteraction: ws?.pending_interaction || null,
    chunks: [],
    rawEvents: [],
    lastSeq: 0,
    oldestBufferedSeq: 0,
    truncationMsg: '',
    detail: null,
    snapshot: null,
    sse: null,
    reconnectTimer: null,
    reconnectAttempts: 0,
  };

  state.activeTab = 'workspace-console';
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    b.classList.toggle('active', b.dataset.tab === 'workspaces');
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== 'tab-workspace-console');
  });
  closeMobileSidebar();

  setSseBadge('加载工作区状态...', 'border-amber-200 bg-amber-50 text-amber-700');
  renderConsoleOutput();
  renderConsoleInteraction();
  window.scrollTo({ top: 0, behavior: 'smooth' });

  const [detailRes, snapRes] = await Promise.allSettled([
    api.getWorkspaceDetail(wsId),
    api.getWorkspaceRuntime(wsId, 200),
  ]);
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;

  const detail = detailRes.status === 'fulfilled' ? detailRes.value : null;
  const snap = snapRes.status === 'fulfilled' ? snapRes.value : null;
  state.liveConsole.detail = detail;
  state.liveConsole.snapshot = snap;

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
    const activeAcp = acpItems.find(it => it.item_id === state.liveConsole.activeItemId)
      || acpItems.find(it => ['RUNNING', 'AWAITING_INPUT', 'SESSION_IDLE'].includes(it.status))
      || acpItems.at(-1);
    if (activeAcp) {
      state.liveConsole.sessionKey = activeAcp.driver_config?.session_key || 'main';
      state.liveConsole.agentProfile = activeAcp.driver_config?.agent_profile || state.liveConsole.agentProfile;
      state.liveConsole.permissionMode = activeAcp.driver_config?.permission_mode || state.liveConsole.permissionMode;
    } else if (snap?.sessions?.[0]?.session_key) {
      state.liveConsole.sessionKey = snap.sessions[0].session_key;
      state.liveConsole.agentProfile = snap.sessions[0].agent_profile || state.liveConsole.agentProfile;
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

  const hist = await loadSessionHistoryIntoConsole(wsId, state.liveConsole.sessionKey);
  if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;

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
  disconnectConsoleSse();
  state.liveConsole.open = false;
  state.liveConsole.fullscreen = false;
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

function refreshConsoleDetailAsync(wsId) {
  if (!wsId) return;
  api.getWorkspaceDetail(wsId)
    .then(detail => {
      if (state.liveConsole.wsId !== wsId || !state.liveConsole.open) return;
      state.liveConsole.detail = detail;
      if (detail?.workspace) {
        state.liveConsole.wsStatus = detail.workspace.status;
        state.liveConsole.epoch = detail.workspace.current_epoch;
        state.liveConsole.activeItemId = detail.workspace.active_item_id || state.liveConsole.activeItemId;
      }
      renderWorkspaceConsoleControls();
      syncWorkspaceConsoleHeaderMeta();
    })
    .catch(() => {});
}

async function submitAcpWorkspaceTurn(promptText) {
  const lc = state.liveConsole;
  const txt = String(promptText || '').trim();
  if (!lc.wsId || !txt) return;

  if (lc.turnStreaming) {
    lc.queuedPrompts.push(txt);
    renderConsoleOutput();
    toast('当前轮正在输出，已加入对话队列');
    return;
  }

  const wsId = lc.wsId;
  lc.channel = 'acp';
  lc.turnStreaming = true;
  const bucket = ensureSessionBucket(lc.sessionKey);
  const lastIdx = bucket.turnOrder.at(-1);
  const lastTurn = lastIdx ? bucket.turns[lastIdx] : null;
  let nextLocalTurn;
  if (lastTurn && lastTurn.optimisticFailed) {
    nextLocalTurn = lastIdx;
    lastTurn.userText = txt;
    lastTurn.thoughtText = '';
    lastTurn.assistantText = '';
    lastTurn.planEntries = [];
    lastTurn.execIds = [];
    lastTurn.timestamp = new Date().toISOString();
    lastTurn.completed = false;
    lastTurn.stopReason = '';
    lastTurn.optimisticFailed = false;
  } else {
    nextLocalTurn = (lastIdx || 0) + 1;
    if (!bucket.turns[nextLocalTurn]) {
      bucket.turns[nextLocalTurn] = {
        turnIndex: nextLocalTurn,
        userText: txt,
        thoughtText: '',
        assistantText: '',
        planEntries: [],
        execIds: [],
        timestamp: new Date().toISOString(),
        completed: false,
        stopReason: '',
        optimisticFailed: false,
      };
      bucket.turnOrder.push(nextLocalTurn);
    }
  }
  renderConsoleOutput();

  try {
    const resp = await api.submitWorkspaceTurn(wsId, {
      prompt: txt,
      session_key: lc.sessionKey,
      agent_profile: lc.agentProfile,
      permission_mode: lc.permissionMode,
      idempotency_key: makeKey('turn'),
    });
    if (state.liveConsole.wsId !== wsId) return;
    if (resp?.epoch) lc.epoch = resp.epoch;
    if (resp?.item_id) lc.activeItemId = resp.item_id;
    lc.driverMode = 'ACP_AGENT';
    lc.wsStatus = 'ACTIVE';
    lc.interactive = true;
    await Promise.all([refreshData(), api.getWorkspaceDetail(wsId).then(d => {
      if (state.liveConsole.wsId === wsId) state.liveConsole.detail = d;
    }).catch(() => {})]);
    if (state.liveConsole.wsId !== wsId) return;
    const curWs = getConsoleWorkspace();
    if (curWs?.status) lc.wsStatus = curWs.status;
    if (curWs && ['PAUSED', 'BLOCKED', 'COMPLETED', 'UNBOUND'].includes(curWs.status)) {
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
      renderConsoleOutput();
    }
  } catch (err) {
    lc.turnStreaming = false;
    const failedTurn = bucket.turns[nextLocalTurn];
    if (failedTurn) {
      failedTurn.completed = true;
      failedTurn.optimisticFailed = true;
      if (!failedTurn.assistantText) {
        failedTurn.assistantText = `**发送失败**：\`${String(err.message || err).replace(/`/g, "'")}\``;
      }
    }
    toast(`发送 ACP 对话失败: ${err.message}`, true);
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
  const ws =
    state.workspaces.find(w => w.workspace_id === data.workspace_id) ||
    state.allWorkspaces.find(w => w.workspace_id === data.workspace_id);
  const isBuiltinGit = !ws || (ws.git_source?.source || 'BUILTIN_MANAGED') === 'BUILTIN_MANAGED';
  const canEditCtx = Boolean(
    isBuiltinGit && (!ws || (!ws.assigned_node_id && ws.status !== 'MIGRATING'))
  );
  const selectedIsSystem =
    data.selected_file === '.gitignore' || (data.selected_file || '').startsWith('.taskflow/');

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
      <div class="flex flex-wrap items-center justify-between gap-2">
        <div class="font-bold text-slate-800">提交树留存文件清单 (${files.length} 个文件 · 点击预览)</div>
        ${
          canEditCtx
            ? `<div>
                 <input id="ctx-add-md-input" type="file" accept=".md,.markdown,text/markdown" multiple class="hidden" />
                 <button type="button" id="ctx-add-md-btn" class="px-2.5 py-1 rounded-lg border border-indigo-200 bg-indigo-50 text-indigo-700 font-semibold hover:bg-indigo-100">+ 补充 .md</button>
               </div>`
            : `<span class="text-[11px] text-slate-400">${isBuiltinGit ? '已绑定节点，解绑后可补充 .md' : '外部 Git 模式'}</span>`
        }
      </div>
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
          <div class="flex items-center justify-between gap-2">
            <div class="badge-mono font-semibold text-slate-800">文件预览: ${esc(data.selected_file)}</div>
            ${
              canEditCtx && !selectedIsSystem
                ? `<button type="button" data-action="del-ctx-file" data-ws-id="${esc(data.workspace_id)}" data-file="${esc(data.selected_file)}" class="px-2 py-0.5 rounded border border-rose-200 text-rose-600 text-[11px] hover:bg-rose-50">移除此文档</button>`
                : ''
            }
          </div>
          <pre class="bg-slate-900 text-slate-100 p-3 rounded-lg font-mono text-[11px] overflow-x-auto max-h-72">${esc(data.selected_file_content ?? '(无法以 UTF-8 预览或文件为空)')}</pre>
        </div>
      ` : ''}
    </div>
  `;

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
      toast(`已补充 ${entries.length} 份 .md 文档到提交树`);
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
    clusterNodeSummaryBadge = `<span class="px-2 py-0.5 rounded-full bg-amber-50 text-amber-700 border border-amber-200 text-[11px]">待升级节点 ${outdatedTotal} 台（可直接升级 ${idleUpgradeable.length} 台）</span>`;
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
          升级全部可升级节点 (${idleUpgradeable.length})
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
    const busyCnt = upd ? (upd.busy_task_count ?? n.busy_workspace_count ?? 0) : (n.busy_workspace_count ?? 0);
    const idleCnt = Math.max(0, hostedCnt - busyCnt);
    const needsLegacyDrain = !hi.supports_idle_inplace_upgrade && hostedCnt > 0;

    let upgradeControlHtml = '';
    if (updJobMeta) {
      upgradeControlHtml = `<span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${updJobMeta.cls}">${esc(updJobMeta.label)} (${esc(updJob.job_id)})</span>`;
    } else if (upd?.update_available && latestVersion) {
      if (upd.can_upgrade) {
        const upgradeTitle = idleCnt > 0
          ? `节点当前无活跃执行任务（含 ${idleCnt} 个空闲工作区），升级将自动静默重启并热恢复`
          : '节点无活跃执行任务，可直接升级';
        upgradeControlHtml = `<button data-action="upgrade-node" data-id="${esc(n.node_id)}" type="button" title="${esc(upgradeTitle)}" class="px-2.5 py-1 rounded-lg bg-indigo-600 text-white hover:bg-indigo-700 text-[11px] font-medium">升级 Agent -> v${esc(latestVersion)}${idleCnt > 0 ? ` (含 ${idleCnt} 空闲)` : ''}</button>`;
      } else {
        const reason = upd.block_reason || (busyCnt > 0
          ? `节点仍有 ${busyCnt} 个执行中的工作区，请等待执行完成或先排空`
          : needsLegacyDrain
            ? `旧版 Agent 尚托管 ${hostedCnt} 个工作区，首次升级需先排空`
            : '节点当前不可升级');
        const disabledLabel = busyCnt > 0
          ? `执行中不可升 (${busyCnt})`
          : needsLegacyDrain
            ? `旧版需先排空 (${hostedCnt})`
            : '暂不可升级';
        upgradeControlHtml = `
          <button disabled type="button" title="${esc(reason)}" class="px-2.5 py-1 rounded-lg bg-slate-100 text-slate-400 border border-slate-200 text-[11px] cursor-not-allowed">
            ${disabledLabel}
          </button>
          ${n.admin_status !== 'DRAINING' && (busyCnt > 0 || needsLegacyDrain) ? `<button data-action="drain-node" data-id="${esc(n.node_id)}" type="button" class="px-2 py-1 rounded-lg border border-amber-300 bg-amber-50 text-amber-700 hover:bg-amber-100 text-[11px] font-medium">置为排空</button>` : ''}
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
              ${(n.capability_tags || []).map(tag => {
                const isAcp = String(tag).startsWith('acp:');
                return `<span class="px-1.5 py-0.5 rounded text-[10px] ${isAcp ? 'badge-mono bg-indigo-50 text-indigo-700 border border-indigo-200 font-semibold' : 'bg-slate-100 text-slate-600'}">${esc(tag)}</span>`;
              }).join('')}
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
          ${(node.capability_tags || []).map(t => `<span class="px-2 py-0.5 rounded bg-white border ${String(t).startsWith('acp:') ? 'border-indigo-200 bg-indigo-50 text-indigo-700 badge-mono font-semibold' : 'border-slate-200 text-slate-700'}">${esc(t)}</span>`).join('') || '<span class="text-slate-400">无标签</span>'}
        </div>
      </div>
    </div>

    <div class="p-3.5 rounded-xl border border-slate-200 bg-slate-50 space-y-2">
      <div class="flex items-center justify-between">
        <span class="font-bold text-slate-800">已探测 ACP Agent Profiles</span>
        <span class="text-[11px] text-slate-500">来自 agent.toml + 自动探测</span>
      </div>
      ${Array.isArray(hi.agent_profiles) && hi.agent_profiles.length ? `
        <div class="border border-slate-200 rounded-lg overflow-hidden bg-white">
          <table class="w-full text-left text-[11px]">
            <thead class="bg-slate-100 text-slate-600 border-b border-slate-200">
              <tr><th class="py-1.5 px-2.5">Profile</th><th class="py-1.5 px-2.5">版本 / 来源</th><th class="py-1.5 px-2.5">状态</th></tr>
            </thead>
            <tbody>
              ${hi.agent_profiles.map(p => `
                <tr class="border-b border-slate-100 last:border-b-0">
                  <td class="py-1.5 px-2.5">
                    <div class="badge-mono font-bold text-indigo-700">${esc(p.id)}</div>
                    <div class="text-[10px] text-slate-500">${esc(p.name || p.driver || 'ACP_AGENT')}</div>
                  </td>
                  <td class="py-1.5 px-2.5 badge-mono text-slate-700">
                    <div>${esc(p.version ? `v${p.version}` : '--')}</div>
                    <div class="text-[10px] text-slate-400">${esc(p.source || '--')} · ${esc(p.default_permission_mode || 'AUTO_IN_WORKSPACE')}</div>
                  </td>
                  <td class="py-1.5 px-2.5">
                    ${p.available
                      ? '<span class="px-1.5 py-0.5 rounded-full bg-emerald-50 text-emerald-700 border border-emerald-200 font-semibold text-[10px]">available</span>'
                      : '<span class="px-1.5 py-0.5 rounded-full bg-rose-50 text-rose-700 border border-rose-200 font-semibold text-[10px]">unavailable</span>'}
                  </td>
                </tr>
              `).join('')}
            </tbody>
          </table>
        </div>
      ` : '<div class="text-[11px] text-slate-400">当前节点尚未上报 ACP Agent Profiles</div>'}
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

document.getElementById('open-create-workspace-btn')?.addEventListener('click', () => {
  updateCreateDefaultsUI();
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

document.getElementById('cw-adv-btn')?.addEventListener('click', () => {
  state.cwAdvOpen = !state.cwAdvOpen;
  document.getElementById('cw-adv-body')?.classList.toggle('hidden', !state.cwAdvOpen);
  const lbl = document.getElementById('cw-adv-label');
  if (lbl) {
    lbl.textContent = `${state.cwAdvOpen ? '▾' : '▸'} 高级选项（调度节点、产物保留与试算、交互超时与资源配额）`;
  }
  const tag = document.getElementById('cw-adv-tag');
  if (tag) tag.textContent = state.cwAdvOpen ? '已展开' : '已折叠';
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
});
document.getElementById('pm-timeout')?.addEventListener('change', e => {
  document.getElementById('pm-timeout-secs-wrap')?.classList.toggle('hidden', e.target.value === 'KEEP_WAITING');
});
document.getElementById('patch-workspace-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const wsId = state.patchWsId;
  if (!wsId) return;
  const existingWs =
    state.wsDetail?.workspace?.workspace_id === wsId
      ? state.wsDetail.workspace
      : state.workspaces.find(w => w.workspace_id === wsId) ||
        state.allWorkspaces.find(w => w.workspace_id === wsId);
  const prevRp = existingWs?.retention_policy || {};
  const retMode = document.getElementById('pm-ret-mode')?.value || 'CONTEXT_ONLY';
  const retentionPolicy =
    retMode === 'CONTEXT_ONLY'
      ? { mode: 'CONTEXT_ONLY' }
      : {
          mode: 'GOAL_DECLARED_FILES',
          allow_globs: splitCsv(document.getElementById('pm-allow')?.value),
          deny_globs: splitCsv(document.getElementById('pm-deny')?.value),
          ...(prevRp.max_file_size_bytes != null
            ? { max_file_size_bytes: prevRp.max_file_size_bytes }
            : {}),
          ...(prevRp.total_max_bytes != null ? { total_max_bytes: prevRp.total_max_bytes } : {}),
          ...(prevRp.max_file_count != null ? { max_file_count: prevRp.max_file_count } : {}),
        };
  const tp = document.getElementById('pm-timeout')?.value || 'KEEP_WAITING';
  const timeoutPolicy =
    tp === 'KEEP_WAITING'
      ? { policy: 'KEEP_WAITING' }
      : { policy: tp, after_secs: Number(document.getElementById('pm-timeout-secs')?.value || 1800) };

  const pmWorkDirVal = document.getElementById('pm-work-dir')?.disabled
    ? undefined
    : (document.getElementById('pm-work-dir')?.value.trim() || undefined);
  try {
    await api.patchWorkspace(wsId, {
      name: document.getElementById('pm-name')?.value.trim(),
      ...(pmWorkDirVal ? { work_dir: pmWorkDirVal } : {}),
      priority: document.getElementById('pm-prio')?.value,
      common_goal: document.getElementById('pm-goal')?.value.trim(),
      affinity_tags: splitCsv(document.getElementById('pm-tags')?.value),
      retention_policy: retentionPolicy,
      default_input_timeout: timeoutPolicy,
      allow_auto_plan_mutation: Boolean(document.getElementById('pm-auto-plan')?.checked),
    });
    closeModal('patch-workspace-modal');
    toast(`已更新 ${wsId} 配置`);
    if (state.openWsId === wsId) await openWsDetail(wsId);
    await refreshData();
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
document.getElementById('wc-act-files')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openWorkspaceFilesView(state.liveConsole.wsId);
});
document.getElementById('wc-act-context')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openContextDrawer(state.liveConsole.wsId);
});
document.getElementById('wc-act-states')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openStatesModal(state.liveConsole.wsId);
});
document.getElementById('wc-act-patch')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openPatchWorkspaceModal(state.liveConsole.wsId);
});
document.getElementById('wc-act-migrate')?.addEventListener('click', () => {
  if (state.liveConsole.wsId) openMigrateDialog(state.liveConsole.wsId);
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
  document.getElementById('wc-more-menu')?.classList.toggle('hidden');
});
document.getElementById('wc-session-select')?.addEventListener('change', async e => {
  const val = e.target.value;
  const box = document.getElementById('wc-new-session-box');
  if (val === '__new__') {
    box?.classList.remove('hidden');
    document.getElementById('wc-new-session-input')?.focus();
    return;
  }
  box?.classList.add('hidden');
  state.liveConsole.sessionKey = val;
  ensureSessionBucket(val);
  if (state.liveConsole.wsId) {
    await loadSessionHistoryIntoConsole(state.liveConsole.wsId, val);
  }
  renderConsoleOutput();
});
document.getElementById('wc-new-session-ok')?.addEventListener('click', async () => {
  const inp = document.getElementById('wc-new-session-input');
  const k = (inp?.value || '').trim().replace(/[^a-zA-Z0-9_-]/g, '-');
  if (!k) return;
  if (inp) inp.value = '';
  document.getElementById('wc-new-session-box')?.classList.add('hidden');
  state.liveConsole.sessionKey = k;
  ensureSessionBucket(k);
  if (state.liveConsole.channel === 'idle') state.liveConsole.channel = 'acp';
  if (state.liveConsole.wsId) {
    await loadSessionHistoryIntoConsole(state.liveConsole.wsId, k);
  }
  renderConsoleOutput();
  toast(`已切换到会话 ${k}`);
});
document.getElementById('wc-new-session-cancel')?.addEventListener('click', () => {
  document.getElementById('wc-new-session-box')?.classList.add('hidden');
  renderWorkspaceConsoleControls();
});
document.getElementById('wc-profile-select')?.addEventListener('change', e => {
  state.liveConsole.agentProfile = e.target.value;
});
document.getElementById('wc-perm-select')?.addEventListener('change', e => {
  state.liveConsole.permissionMode = e.target.value;
  toast(`ACP 权限策略已设为 ${e.target.value}`);
});
document.getElementById('wc-complete-session-btn')?.addEventListener('click', async () => {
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
  try {
    await sendConsoleCommand({
      action: 'COMPLETE_SESSION_TURN',
      session_key: lc.sessionKey,
      item_id: idleItem.item_id,
    });
    toast(`已结束常会话 ${lc.sessionKey}`);
    await refreshData();
    await openLiveConsole(lc.wsId, { sessionKey: lc.sessionKey, channel: 'acp' });
  } catch (err) {
    toast(err.message, true);
  }
});
document.getElementById('wc-more-switch-pty')?.addEventListener('click', () => {
  document.getElementById('wc-more-menu')?.classList.add('hidden');
  state.liveConsole.channel = 'pty';
  renderConsoleOutput();
});
document.getElementById('wc-more-switch-acp')?.addEventListener('click', () => {
  document.getElementById('wc-more-menu')?.classList.add('hidden');
  state.liveConsole.channel = 'acp';
  renderConsoleOutput();
});
document.getElementById('wc-more-reconnect')?.addEventListener('click', async () => {
  document.getElementById('wc-more-menu')?.classList.add('hidden');
  if (!state.liveConsole.interactive) {
    if (state.liveConsole.wsId) await openLiveConsole(state.liveConsole.wsId);
    return;
  }
  connectConsoleSse();
});
document.getElementById('wc-more-raw-logs')?.addEventListener('click', () => {
  document.getElementById('wc-more-menu')?.classList.add('hidden');
  const lc = state.liveConsole;
  const subEl = document.getElementById('raw-log-sub');
  const bodyEl = document.getElementById('raw-log-body');
  if (subEl) subEl.textContent = `${lc.wsId || '--'} · session=${lc.sessionKey}`;
  if (bodyEl) bodyEl.textContent = (lc.rawEvents || []).join('\n') || '(暂无原始事件日志)';
  openModal('raw-log-modal');
});
document.getElementById('wc-more-release-host')?.addEventListener('click', async () => {
  document.getElementById('wc-more-menu')?.classList.add('hidden');
  await releaseWorkspaceHost();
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
document.getElementById('wc-stop-turn-btn')?.addEventListener('click', async () => {
  if (!ensureLiveConsoleInteractive()) return;
  try {
    await sendConsoleCommand({ action: 'INTERRUPT', item_id: state.liveConsole.activeItemId });
    if (!state.liveConsole.sse) {
      state.liveConsole.turnStreaming = false;
      renderWorkspaceConsoleControls();
    }
    toast('已发送中断信号 (session/cancel)，等待当前轮收尾');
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
document.getElementById('wc-composer-form')?.addEventListener('submit', async e => {
  e.preventDefault();
  const inp = document.getElementById('wc-composer-input');
  const txt = inp?.value ?? '';
  if (!txt.trim() && state.liveConsole.channel !== 'pty') return;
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
      if (inp) inp.value = '';
    } catch (err) {
      toast(err.message, true);
    }
    return;
  }
  if (inp) inp.value = '';
  await submitAcpWorkspaceTurn(txt);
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
      toast('已添加执行项 TaskItem');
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
    document.getElementById('wc-more-menu')?.classList.add('hidden');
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
  if (!btn) return;
  if (btn.closest('#ws-row-menu')) {
    closeWsRowMenu();
  }
  const action = btn.dataset.action;
  try {
    if (action === 'open-detail') {
      await openWsDetail(btn.dataset.id);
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
      await sendConsoleCommand({ action: 'INTERRUPT', item_id: state.liveConsole.activeItemId });
      toast('已发送中断信号');
    } else if (action === 'open-context') {
      await openContextDrawer(btn.dataset.id);
    } else if (action === 'preview-ctx-file') {
      await openContextDrawer(btn.dataset.wsId, btn.dataset.file);
    } else if (action === 'del-ctx-file') {
      state.ctxData = await api.deleteWorkspaceContextFile(btn.dataset.wsId, btn.dataset.file);
      renderContextDrawer();
      toast(`已移除补充文档 ${btn.dataset.file}`);
      if (state.openWsId === btn.dataset.wsId) openWsDetail(btn.dataset.wsId);
      refreshData();
    } else if (action === 'preview-ws-md') {
      const ctx = await api.getWorkspaceContext(btn.dataset.wsId, btn.dataset.file);
      openMdPreview(btn.dataset.file, ctx?.selected_file_content || '');
    } else if (action === 'del-ws-md') {
      await api.deleteWorkspaceContextFile(btn.dataset.wsId, btn.dataset.file);
      toast(`已移除补充文档 ${btn.dataset.file}`);
      await openWsDetail(btn.dataset.wsId);
      if (state.openCtxWsId === btn.dataset.wsId) openContextDrawer(btn.dataset.wsId);
      await refreshData();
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
  const goal = document.getElementById('cw-goal')?.value.trim() || '';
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
  const timeoutPolicy =
    tp === 'KEEP_WAITING'
      ? { policy: 'KEEP_WAITING' }
      : {
          policy: tp,
          after_secs: Number(document.getElementById('cw-timeout-secs')?.value || 1800),
        };

  const customWsId = (document.getElementById('cw-id')?.value || '').trim();
  const customWorkDir = (document.getElementById('cw-work-dir')?.value || '').trim();
  const ownerGroup = (document.getElementById('cw-group')?.value || 'default').trim() || 'default';
  const priority = document.getElementById('cw-prio')?.value || 'P1';
  const requiredSlots = Number(document.getElementById('cw-slots')?.value || 1);
  const diskQuotaMb = Number(document.getElementById('cw-disk')?.value || 2048);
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

  state.cwSubmitting = true;
  if (submitBtn) {
    submitBtn.disabled = true;
    submitBtn.textContent = '提交中...';
  }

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
        ...(seedFiles.length ? { seed_files: seedFiles } : {}),
        assigned_node_id: null,
      },
      reqId
    );

    try {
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
    state.cwSeedFiles = [];
    state.cwSuggestedSteps = [];
    state.cwLastExtract = '';
    setCwGitSource('BUILTIN_MANAGED');
    document.getElementById('cw-timeout-secs-wrap')?.classList.add('hidden');
    renderCwMdList();
    closeModal('create-workspace-modal');
    if (followUpErr) {
      toast(`工作区 ${createdWs.workspace_id} 已创建，但后续步骤失败：${followUpErr.message}`, true);
    } else {
      toast(`已创建工作区 ${createdWs.workspace_id}`);
    }
    await refreshData();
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

// ---------------------------------------------------------------------------
// Workspace Read-Only File Explorer Main View
// ---------------------------------------------------------------------------

const feState = {
  open: false,
  wsId: null,
  requestedSource: 'auto', // 'auto' | 'live' | 'git'
  showHidden: false,
  search: '',
  expanded: new Set(['', 'artifacts', 'tmp', 'src', 'docs']),
  selectedPath: '',
  mdViewMode: 'rendered',
  jsonViewMode: 'pretty',
  codeWrap: false,
  largeMode: 'head',
  mediaDarkBg: false,
  mediaZoom: 100,
  fullscreen: false,
  treeWidth: 300,
  treeLoading: false,
  treeError: null,
  treeData: null,
  treeRoot: null,
  treeSeq: 0,
  contentLoading: false,
  contentError: null,
  contentData: null,
  contentSeq: 0,
  svgObjectUrl: null,
  lastSwitcherSig: '',
  flatRows: [],
};

function feEffectiveRequestSource() {
  if (feState.treeData?.source === 'AGENT_LIVE') return 'live';
  if (feState.treeData?.source === 'CONTROL_GIT_SNAPSHOT') return 'git';
  return feState.requestedSource || 'auto';
}

function feRevokeSvgUrl() {
  if (feState.svgObjectUrl) {
    try {
      URL.revokeObjectURL(feState.svgObjectUrl);
    } catch (_) {}
    feState.svgObjectUrl = null;
  }
}

function feDetectKind(filePath, contentResp = null) {
  if (contentResp?.is_binary) return 'binary';
  const lower = String(filePath || '').toLowerCase();
  if (lower.endsWith('.md') || lower.endsWith('.markdown')) return 'markdown';
  if (lower.endsWith('.json') || lower.endsWith('.ndjson')) return 'json';
  if (lower.endsWith('.svg')) return 'svg';
  if (contentResp?.truncated || lower.endsWith('.log')) return 'log_or_code';
  return 'code';
}

function feFileIcon(node) {
  if (node.isDir) {
    if (node.path === 'artifacts') return '📦';
    if (node.path === 'tmp') return '🧪';
    if (node.path === '.taskflow') return '⚙️';
    return feState.expanded.has(node.path) ? '📂' : '📁';
  }
  const lower = String(node.path || '').toLowerCase();
  if (lower.endsWith('.md') || lower.endsWith('.markdown')) return '📝';
  if (lower.endsWith('.json') || lower.endsWith('.ndjson')) return '🔧';
  if (
    lower.endsWith('.svg') ||
    lower.endsWith('.png') ||
    lower.endsWith('.jpg') ||
    lower.endsWith('.jpeg') ||
    lower.endsWith('.webp') ||
    lower.endsWith('.gif')
  ) {
    return '🖼️';
  }
  if (
    lower.endsWith('.tar.gz') ||
    lower.endsWith('.tgz') ||
    lower.endsWith('.zip') ||
    lower.endsWith('.gz') ||
    lower.endsWith('.bin') ||
    lower.endsWith('.exe')
  ) {
    return '📦';
  }
  if (lower.endsWith('.log')) return '📜';
  return '📄';
}

function feZoneBadge(zone) {
  if (zone === 'artifacts') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[10px] font-semibold">📦 成果 · Git同步</span>';
  }
  if (zone === 'tmp') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[10px] font-semibold">🧪 临时 · 仅本机</span>';
  }
  if (zone === 'system') {
    return '<span class="px-1.5 py-0.5 rounded-full border border-violet-200 bg-violet-50 text-violet-700 text-[10px] font-semibold">⚙️ .taskflow 系统</span>';
  }
  return '<span class="px-1.5 py-0.5 rounded-full border border-slate-200 bg-slate-100 text-slate-700 text-[10px] font-semibold">📁 工作区文件</span>';
}

function feBuildTreeFromEntries(entries, isLive) {
  const root = {
    name: '',
    path: '',
    isDir: true,
    zone: 'workspace',
    size: 0,
    mtime: null,
    childrenMap: {},
    children: [],
    fileCount: 0,
  };

  function ensureDir(dirPath, zoneHint = 'workspace', mtimeHint = null) {
    if (!dirPath) return root;
    const parts = dirPath.split('/');
    let cur = root;
    let acc = '';
    for (let i = 0; i < parts.length; i++) {
      acc = acc ? `${acc}/${parts[i]}` : parts[i];
      if (!cur.childrenMap[parts[i]]) {
        const z =
          parts[0] === 'artifacts'
            ? 'artifacts'
            : parts[0] === 'tmp'
              ? 'tmp'
              : parts[0] === '.taskflow'
                ? 'system'
                : zoneHint;
        cur.childrenMap[parts[i]] = {
          name: parts[i],
          path: acc,
          isDir: true,
          zone: z,
          size: 0,
          mtime: mtimeHint,
          childrenMap: {},
          children: [],
          fileCount: 0,
        };
      }
      cur = cur.childrenMap[parts[i]];
    }
    return cur;
  }

  ensureDir('artifacts', 'artifacts');
  if (isLive) ensureDir('tmp', 'tmp');

  (entries || []).forEach(entry => {
    const cleanPath = String(entry.path || '').replace(/^\/+/, '');
    if (!cleanPath) return;
    if (entry.is_dir) {
      const dirNode = ensureDir(cleanPath, entry.zone || 'workspace', entry.mtime || null);
      if (entry.mtime && !dirNode.mtime) dirNode.mtime = entry.mtime;
      return;
    }
    const parts = cleanPath.split('/');
    const parent = ensureDir(parts.slice(0, -1).join('/'), entry.zone || 'workspace');
    parent.childrenMap[parts[parts.length - 1]] = {
      name: entry.name || parts[parts.length - 1],
      path: cleanPath,
      isDir: false,
      zone: entry.zone || 'workspace',
      size: Number(entry.size_bytes || 0),
      mtime: entry.mtime || null,
      hidden: Boolean(entry.hidden),
      entry,
    };
  });

  function finalize(node) {
    if (!node.isDir) return { size: node.size, files: 1 };
    const vals = Object.values(node.childrenMap);
    vals.sort((a, b) => (a.isDir !== b.isDir ? (a.isDir ? -1 : 1) : a.name.localeCompare(b.name)));
    node.children = vals;
    let totalSize = 0;
    let totalFiles = 0;
    vals.forEach(ch => {
      const res = finalize(ch);
      totalSize += res.size;
      totalFiles += res.files;
    });
    node.size = totalSize;
    node.fileCount = totalFiles;
    return { size: totalSize, files: totalFiles };
  }
  finalize(root);
  return root;
}

function feFindNode(tree, targetPath) {
  if (!tree) return null;
  if (!targetPath) return tree;
  const parts = targetPath.split('/');
  let cur = tree;
  for (const p of parts) {
    if (!cur || !cur.isDir) return null;
    cur = cur.childrenMap[p] || null;
  }
  return cur;
}

function feRenderMarkdownSafe(mdText) {
  const lines = String(mdText || '').replace(/\r\n/g, '\n').split('\n');
  const html = [];
  let inCode = false;
  let codeLines = [];
  let listTag = null;
  let listItems = [];
  let inTable = false;
  let tableRows = [];
  const inlineFmt = s =>
    esc(s)
      .replace(/`([^`]+)`/g, '<code>$1</code>')
      .replace(/\*\*([^*]+)\*\*/g, '<strong>$1</strong>');
  const flushList = () => {
    if (listTag) {
      html.push(`<${listTag}>${listItems.map(it => `<li>${inlineFmt(it)}</li>`).join('')}</${listTag}>`);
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
        html.push(`<pre><code>${esc(codeLines.join('\n'))}</code></pre>`);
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
    else html.push(`<p>${inlineFmt(t)}</p>`);
  });
  flushList();
  flushTable();
  if (inCode) {
    html.push(`<pre><code>${esc(codeLines.join('\n'))}</code></pre>`);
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
  const w =
    state.allWorkspaces.find(x => x.workspace_id === feState.wsId) ||
    state.workspaces.find(x => x.workspace_id === feState.wsId);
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

  const titleEl = document.getElementById('page-title');
  const subEl = document.getElementById('page-subtitle');
  if (titleEl) titleEl.textContent = `工作区文件浏览 · ${w.name}`;
  if (subEl) {
    subEl.textContent = `${w.workspace_id} · workspaces/${w.work_dir || w.workspace_id} · 节点 ${w.assigned_node_id || '待调度'} · Epoch ${w.current_epoch}`;
  }

  const sm = WS_STATUS_META[w.status] || { label: w.status, badge: 'bg-slate-100 text-slate-700' };
  const stEl = document.getElementById('fe-ws-status');
  if (stEl) {
    stEl.className = `px-2.5 py-0.5 rounded-full border text-[11px] font-semibold ${sm.badge}`;
    stEl.textContent = sm.label;
  }

  const consoleBtn = document.getElementById('fe-act-console');
  if (consoleBtn) {
    consoleBtn.classList.remove('hidden');
    if (w.status === 'AWAITING_INPUT') {
      consoleBtn.className =
        'px-2.5 py-1.5 rounded-lg bg-violet-600 text-white hover:bg-violet-700 font-semibold';
      consoleBtn.textContent = '⚡ 交互台 (待审批)';
    } else {
      consoleBtn.className =
        'px-2.5 py-1.5 rounded-lg bg-slate-900 text-white hover:bg-slate-800 font-medium';
      consoleBtn.textContent = '💬 交互工作台';
    }
  }
  const migrateBtn = document.getElementById('fe-act-migrate');
  if (migrateBtn) {
    migrateBtn.textContent = w.status === 'UNBOUND' ? '🚀 派发节点' : '⇄ 跨节点迁移';
  }

  document.getElementById('fe-rel-root').textContent = `workspaces/${w.work_dir || w.workspace_id}`;
  const metaSumEl = document.getElementById('fe-meta-summary');
  if (metaSumEl) {
    metaSumEl.innerHTML =
      `<span>节点: <b class="text-slate-800">${esc(w.assigned_node_id || '待调度')}</b></span>` +
      `<span>Epoch ${w.current_epoch} · Rev ${w.context_revision}</span>` +
      `<span>SHA ${esc((w.head_commit_sha || '--').slice(0, 8))}</span>` +
      (w.active_item_id ? `<span class="text-indigo-700">当前项: ${esc(w.active_item_id)}</span>` : '');
  }
}

async function openWorkspaceFilesView(wsId) {
  closeWsDetail();
  closeContextDrawer();
  feRevokeSvgUrl();
  feState.open = true;
  feState.wsId = wsId;
  feState.requestedSource = 'auto';
  feState.search = '';
  feState.selectedPath = '';
  feState.largeMode = 'head';
  feState.treeData = null;
  feState.treeRoot = null;
  feState.contentData = null;
  feState.contentError = null;
  feState.expanded = new Set(['', 'artifacts', 'tmp', 'src', 'docs']);
  const searchEl = document.getElementById('fe-tree-search');
  if (searchEl) searchEl.value = '';

  state.activeTab = 'workspace-files';
  document.querySelectorAll('.nav-btn[data-tab]').forEach(b => {
    b.classList.toggle('active', b.dataset.tab === 'workspaces');
  });
  document.querySelectorAll('.tab-panel').forEach(p => {
    p.classList.toggle('hidden', p.id !== 'tab-workspace-files');
  });
  closeMobileSidebar();

  syncWorkspaceFilesHeaderMeta();
  await loadWorkspaceFilesTree({ preservePath: false });
  window.scrollTo({ top: 0, behavior: 'smooth' });
}

async function loadWorkspaceFilesTree({ preservePath = true } = {}) {
  if (!feState.open || !feState.wsId) return;
  const seq = ++feState.treeSeq;
  feState.treeLoading = true;
  feState.treeError = null;
  renderWorkspaceFilesView();

  try {
    const resp = await api.getWorkspaceFileTree(feState.wsId, {
      includeHidden: feState.showHidden,
      source: feState.requestedSource,
    });
    if (seq !== feState.treeSeq || !feState.open) return;

    feState.treeLoading = false;
    feState.treeData = resp;
    const isLive = resp.source === 'AGENT_LIVE';
    feState.treeRoot = feBuildTreeFromEntries(resp.entries || [], isLive);

    if (!preservePath || !feState.selectedPath) {
      const filesOnly = (resp.entries || []).filter(e => !e.is_dir);
      const preferred =
        filesOnly.find(e => e.path === 'README.md') ||
        filesOnly.find(e => e.path.startsWith('artifacts/')) ||
        filesOnly[0];
      feState.selectedPath = preferred ? preferred.path : '';
    } else if (feState.selectedPath === 'tmp' && resp.source === 'CONTROL_GIT_SNAPSHOT') {
      // Keep virtual tmp explanation card
    } else if (!feFindNode(feState.treeRoot, feState.selectedPath)) {
      feState.selectedPath = '';
    }

    const selNode = feFindNode(feState.treeRoot, feState.selectedPath);
    if (selNode && !selNode.isDir) {
      await loadWorkspaceFilePreview(selNode.path, { resetLargeMode: !preservePath });
    } else {
      feState.contentData = null;
      feState.contentError = null;
      renderWorkspaceFilesView();
    }
  } catch (err) {
    if (seq !== feState.treeSeq || !feState.open) return;
    feState.treeLoading = false;
    feState.treeError = err.message;
    renderWorkspaceFilesView();
    toast(err.message, true);
  }
}

async function loadWorkspaceFilePreview(filePath, { resetLargeMode = false } = {}) {
  if (!feState.open || !feState.wsId || !filePath) return;
  if (resetLargeMode) feState.largeMode = 'head';
  const seq = ++feState.contentSeq;
  feState.contentLoading = true;
  feState.contentError = null;
  feState.contentData = null;
  feRevokeSvgUrl();
  renderWorkspaceFilesView();

  try {
    const data = await api.getWorkspaceFileContent(feState.wsId, filePath, {
      mode: feState.largeMode,
      source: feEffectiveRequestSource(),
    });
    if (seq !== feState.contentSeq || feState.selectedPath !== filePath || !feState.open) return;
    feState.contentLoading = false;
    feState.contentData = data;
    if (data && !data.is_binary && data.mime_type === 'image/svg+xml' && typeof data.content === 'string') {
      const blob = new Blob([data.content], { type: 'image/svg+xml' });
      feState.svgObjectUrl = URL.createObjectURL(blob);
    }
    renderWorkspaceFilesView();
  } catch (err) {
    if (seq !== feState.contentSeq || feState.selectedPath !== filePath || !feState.open) return;
    feState.contentLoading = false;
    feState.contentError = err.message;
    renderWorkspaceFilesView();
  }
}

function renderWorkspaceFilesView() {
  if (!feState.open || !feState.wsId) return;
  syncWorkspaceFilesHeaderMeta();

  const w =
    state.allWorkspaces.find(x => x.workspace_id === feState.wsId) ||
    state.workspaces.find(x => x.workspace_id === feState.wsId) || {
      workspace_id: feState.wsId,
      work_dir: feState.wsId,
    };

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
  if (fsBtn) fsBtn.textContent = feState.fullscreen ? '🗗 退出全屏' : '⛶ 沉浸全屏';

  const treeResp = feState.treeData;
  const isLive = treeResp?.source === 'AGENT_LIVE';
  const canLive = Boolean(treeResp?.can_live);

  const sbEl = document.getElementById('fe-source-badge');
  if (sbEl) {
    if (!treeResp) {
      sbEl.className = 'px-2 py-0.5 rounded-full border border-slate-200 bg-slate-50 text-slate-600 text-[11px] font-semibold';
      sbEl.textContent = '加载数据源...';
    } else if (isLive) {
      sbEl.className = 'px-2 py-0.5 rounded-full border border-emerald-200 bg-emerald-50 text-emerald-700 text-[11px] font-semibold';
      sbEl.textContent = '🟢 Agent 实时磁盘 (Live)';
    } else {
      const shaShort = (treeResp.commit_sha || '--').slice(0, 8);
      sbEl.className = 'px-2 py-0.5 rounded-full border border-amber-200 bg-amber-50 text-amber-800 text-[11px] font-semibold';
      sbEl.textContent = `🟠 Git 检查点快照 (${shaShort})`;
    }
  }

  document.getElementById('fe-abs-root').textContent = treeResp?.root_display_path || '--';

  const swWrap = document.getElementById('fe-source-switch-wrap');
  if (swWrap) {
    swWrap.classList.toggle('hidden', !canLive);
    swWrap.querySelectorAll('[data-fe-source]').forEach(btn => {
      const m = btn.getAttribute('data-fe-source');
      const active = (m === 'live' && isLive) || (m === 'git' && !isLive);
      btn.classList.toggle('active', active);
      btn.classList.toggle('text-slate-600', !active);
    });
  }
  const hiddenChk = document.getElementById('fe-hidden-chk');
  if (hiddenChk) hiddenChk.checked = feState.showHidden;

  const banner = document.getElementById('fe-source-banner');
  if (banner) {
    if (feState.treeLoading && !treeResp) {
      banner.className = 'px-4 py-2 border-b border-slate-200 bg-slate-50 text-slate-600 text-[11px] flex items-center justify-between gap-2 shrink-0';
      banner.innerHTML = '<span>正在加载工作区目录树...</span>';
    } else if (isLive) {
      banner.className = 'px-4 py-2 border-b border-emerald-200 bg-emerald-50/70 text-emerald-900 text-[11px] flex flex-wrap items-center justify-between gap-2 shrink-0';
      banner.innerHTML = `<span>✅ ${esc(treeResp.notice || '实时读取节点工作目录')}</span><span class="badge-mono">Agent Live · /api/v1/workspaces/${esc(feState.wsId)}/files/*</span>`;
    } else if (treeResp) {
      const shaShort = (treeResp.commit_sha || '--').slice(0, 8);
      banner.className = 'px-4 py-2 border-b border-amber-200 bg-amber-50 text-amber-900 text-[11px] flex flex-wrap items-center justify-between gap-2 shrink-0';
      banner.innerHTML = `<span>⚠️ ${esc(treeResp.notice || 'Builtin-Git 检查点快照')}</span><span class="badge-mono">Git Commit: ${esc(shaShort)}</span>`;
    }
  }

  const entries = treeResp?.entries || [];
  const artCnt = entries.filter(e => !e.is_dir && e.zone === 'artifacts').length;
  const tmpCnt = entries.filter(e => !e.is_dir && e.zone === 'tmp').length;
  const sysCnt = entries.filter(e => !e.is_dir && e.zone === 'system').length;
  const jumpItems = [
    { path: '', label: '📁 根目录' },
    { path: 'artifacts', label: `📦 artifacts/ 成果文件 (${artCnt})` },
    {
      path: 'tmp',
      label: `🧪 tmp/ 临时文件 (${isLive ? tmpCnt : '仅在线'})`,
      dashed: !isLive,
    },
    {
      path: '.taskflow',
      label: `⚙️ .taskflow/ 上下文 (${feState.showHidden ? sysCnt : '点击显示'})`,
    },
  ];
  document.getElementById('fe-jump-bar').innerHTML = jumpItems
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

  const treeScroll = document.getElementById('fe-tree-scroll');
  const treeFooter = document.getElementById('fe-tree-footer');
  const contentEl = document.getElementById('fe-content-scroll');

  if (feState.treeError) {
    treeScroll.innerHTML = `<div class="p-4 text-rose-700 bg-rose-50 border border-rose-200 rounded-xl m-1">${esc(feState.treeError)}</div>`;
    treeFooter.innerHTML = '<span>加载失败</span>';
    contentEl.innerHTML = `<div class="p-6 rounded-2xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2"><div class="font-bold">无法加载工作区目录树</div><div>${esc(feState.treeError)}</div><button type="button" id="fe-retry-tree-btn" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold">重试</button></div>`;
    return;
  }
  if (!feState.treeRoot) {
    treeScroll.innerHTML = '<div class="py-8 text-center text-slate-400">正在加载目录树...</div>';
    contentEl.innerHTML = '<div class="py-10 text-center text-slate-400">正在同步工作区目录结构...</div>';
    return;
  }

  let selectedNode = feFindNode(feState.treeRoot, feState.selectedPath);
  if (!selectedNode && feState.selectedPath === 'tmp' && !isLive) {
    selectedNode = { name: 'tmp', path: 'tmp', isDir: true, virtualUnavailableTmp: true, children: [] };
  } else if (!selectedNode) {
    feState.selectedPath = '';
    selectedNode = feState.treeRoot;
  }

  const q = feState.search.trim().toLowerCase();
  feState.flatRows = [];
  const matchesFilter = n => {
    if (!q) return true;
    if (n.name.toLowerCase().includes(q) || n.path.toLowerCase().includes(q)) return true;
    return n.isDir && n.children.some(matchesFilter);
  };
  const hl = text => {
    if (!q) return esc(text);
    const idx = text.toLowerCase().indexOf(q);
    if (idx < 0) return esc(text);
    return `${esc(text.slice(0, idx))}<mark class="fe-hl">${esc(text.slice(idx, idx + q.length))}</mark>${esc(text.slice(idx + q.length))}`;
  };

  const rowsHtml = [];
  function walk(node, depth) {
    if (node.path !== '' && !matchesFilter(node)) return;
    if (node.path !== '') {
      feState.flatRows.push(node);
      const isExp = q ? true : feState.expanded.has(node.path);
      const isSel = feState.selectedPath === node.path;
      let tag = '';
      if (node.isDir && depth === 0) {
        if (node.path === 'artifacts') tag = '<span class="px-1 rounded text-[9px] font-bold bg-emerald-50 text-emerald-700 border border-emerald-200">Git</span>';
        else if (node.path === 'tmp') tag = '<span class="px-1 rounded text-[9px] font-bold bg-amber-50 text-amber-800 border border-amber-200">本地</span>';
        else if (node.path === '.taskflow') tag = '<span class="px-1 rounded text-[9px] font-bold bg-violet-50 text-violet-700 border border-violet-200">系统</span>';
      }
      rowsHtml.push(
        `<div class="fe-tree-row${isSel ? ' selected' : ''}" role="treeitem" data-fe-tree="${esc(node.path)}" data-fe-dir="${node.isDir ? '1' : '0'}" style="padding-left:${8 + depth * 15}px;">` +
          `<span class="w-3.5 text-center text-[10px] text-slate-400 shrink-0" data-fe-caret="${esc(node.path)}">${node.isDir ? (isExp ? '▾' : '▸') : ''}</span>` +
          `<span class="w-4 text-center shrink-0">${feFileIcon(node)}</span>` +
          `<span class="flex-1 min-w-0 truncate" title="${esc(node.path)}">${hl(node.name)}</span>` +
          tag +
          `<span class="badge-mono text-[10px] text-slate-400 shrink-0">${node.isDir ? `${node.fileCount}项` : formatBytes(node.size)}</span>` +
          '</div>'
      );
    }
    if (node.isDir && (node.path === '' || q || feState.expanded.has(node.path))) {
      node.children.forEach(ch => walk(ch, node.path === '' ? 0 : depth + 1));
    }
  }
  walk(feState.treeRoot, 0);
  treeScroll.innerHTML = rowsHtml.length
    ? rowsHtml.join('')
    : `<div class="py-8 text-center text-slate-400">没有匹配 “${esc(feState.search)}” 的文件</div>`;

  let dirTotal = 0;
  let fileTotal = 0;
  (function cnt(n) {
    if (n.isDir) {
      if (n.path) dirTotal++;
      n.children.forEach(cnt);
    } else {
      fileTotal++;
    }
  })(feState.treeRoot);
  treeFooter.innerHTML =
    `<span>${fileTotal} 文件 / ${dirTotal} 目录${treeResp?.truncated ? ' (已截断)' : ''}</span>` +
    `<span class="badge-mono">${formatBytes(feState.treeRoot.size)}</span>`;

  const parts = feState.selectedPath ? feState.selectedPath.split('/') : [];
  let crumbs = `<button type="button" data-fe-select="" class="badge-mono px-1.5 py-0.5 rounded text-indigo-700 font-semibold hover:bg-indigo-50">workspaces/${esc(w.work_dir || w.workspace_id)}</button>`;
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

  if (selectedNode.virtualUnavailableTmp) {
    contentEl.innerHTML =
      '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 text-center space-y-2.5">' +
      '<div class="text-3xl">🧪</div>' +
      '<div class="font-bold text-sm text-slate-900">tmp/ 目录在 Git 检查点快照模式下不可用</div>' +
      `<div class="text-slate-600 max-w-lg mx-auto"><code>tmp/</code> 仅保存在计算节点本机磁盘（用于临时日志与缓存），默认不入 Git 仓库。${canLive ? '点击上方「Agent 实时磁盘」即可查看节点本机 tmp/ 内容。' : '当前工作区未绑定在线健康节点，无法连接本机磁盘。'}</div>` +
      (canLive ? '<button type="button" id="fe-inline-to-live" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">切换为 Agent 实时磁盘</button>' : '') +
      '</div>';
    return;
  }

  if (selectedNode.isDir) {
    let info = '';
    if (selectedNode.path === 'artifacts') {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-emerald-200 bg-emerald-50 text-emerald-900">📦 <b>artifacts/（默认成果目录）</b>：写入 <code class="badge-mono">$TASKFLOW_ARTIFACTS_DIR</code> 的产出默认随 Git 检查点自动同步，离线亦可浏览下载。</div>';
    } else if (selectedNode.path === 'tmp') {
      info = '<div class="px-3.5 py-2.5 rounded-xl border border-amber-200 bg-amber-50 text-amber-900">🧪 <b>tmp/（节点本机临时目录）</b>：写入 <code class="badge-mono">$TASKFLOW_TMP_DIR</code>，仅保留于本机磁盘、不入 Git，迁移到其他节点后会重建空目录。</div>';
    }
    if (!selectedNode.children.length) {
      contentEl.innerHTML = `${info}<div class="p-8 rounded-2xl border border-dashed border-slate-300 text-center text-slate-500">目录 <code class="badge-mono">${esc(selectedNode.path || '/')}</code> 当前为空</div>`;
      return;
    }
    const rows = selectedNode.children
      .map(ch => {
        const z =
          ch.zone === 'artifacts'
            ? '<span class="px-1.5 py-0.5 rounded bg-emerald-50 text-emerald-700 border border-emerald-200 text-[10px]">成果</span>'
            : ch.zone === 'tmp'
              ? '<span class="px-1.5 py-0.5 rounded bg-amber-50 text-amber-800 border border-amber-200 text-[10px]">仅本机临时</span>'
              : ch.zone === 'system'
                ? '<span class="px-1.5 py-0.5 rounded bg-violet-50 text-violet-700 border border-violet-200 text-[10px]">系统</span>'
                : '<span class="px-1.5 py-0.5 rounded bg-slate-100 text-slate-700 border border-slate-200 text-[10px]">工作区</span>';
        const acts = ch.isDir
          ? `<button type="button" data-fe-select="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">打开</button>`
          : `<button type="button" data-fe-select="${esc(ch.path)}" class="px-2 py-1 rounded border border-slate-200 bg-white hover:bg-slate-50 text-[11px]">预览</button> <button type="button" data-fe-download="${esc(ch.path)}" class="px-2 py-1 rounded border border-indigo-200 bg-indigo-50 text-indigo-700 hover:bg-indigo-100 text-[11px]">⬇ 下载</button>`;
        return (
          '<tr class="border-b border-slate-100 hover:bg-slate-50">' +
          `<td class="py-2 px-3"><button type="button" data-fe-select="${esc(ch.path)}" class="inline-flex items-center gap-1.5 font-semibold text-slate-900 hover:text-indigo-700 hover:underline"><span>${feFileIcon(ch)}</span><span class="badge-mono">${esc(ch.name)}${ch.isDir ? '/' : ''}</span></button></td>` +
          `<td class="py-2 px-3">${z}</td>` +
          `<td class="py-2 px-3 badge-mono text-slate-600">${ch.isDir ? `${ch.fileCount} 项 (${formatBytes(ch.size)})` : formatBytes(ch.size)}</td>` +
          `<td class="py-2 px-3 badge-mono text-slate-400">${esc(ch.mtime || '-')}</td>` +
          `<td class="py-2 px-3 text-right whitespace-nowrap">${acts}</td>` +
          '</tr>'
        );
      })
      .join('');
    contentEl.innerHTML =
      info +
      '<div class="rounded-xl border border-slate-200 overflow-hidden"><table class="w-full text-left"><thead class="bg-slate-50 text-[11px] text-slate-600 border-b border-slate-200"><tr><th class="py-2 px-3">名称</th><th class="py-2 px-3">分区</th><th class="py-2 px-3">大小</th><th class="py-2 px-3">修改时间</th><th class="py-2 px-3 text-right">只读操作</th></tr></thead><tbody>' +
      rows +
      '</tbody></table></div>';
    return;
  }

  // File Preview View
  const fData = feState.contentData;
  const fSize = fData ? fData.size_bytes : selectedNode.size;
  const fMtime = fData?.mtime || selectedNode.mtime || '-';
  const fZone = fData?.zone || selectedNode.zone;
  const hasText = Boolean(fData && !fData.is_binary && typeof fData.content === 'string');

  const metaCard =
    '<div class="p-3 rounded-xl border border-slate-200 bg-slate-50 flex flex-wrap items-center justify-between gap-2">' +
    '<div class="min-w-0">' +
    `<div class="flex flex-wrap items-center gap-2"><span class="text-base">${feFileIcon(selectedNode)}</span><span class="badge-mono font-bold text-slate-900">${esc(selectedNode.path)}</span>${feZoneBadge(fZone)}</div>` +
    `<div class="text-[11px] text-slate-500 mt-1">大小：<span class="badge-mono">${formatBytes(fSize)}</span> · 修改时间：<span class="badge-mono">${esc(fMtime)}</span>${fData?.mime_type ? ` · MIME：<span class="badge-mono">${esc(fData.mime_type)}</span>` : ''} · 权限：只读</div>` +
    '</div>' +
    '<div class="flex flex-wrap gap-1.5">' +
    (hasText ? '<button type="button" id="fe-copy-content-btn" class="px-2.5 py-1 rounded-lg border border-slate-200 bg-white hover:bg-slate-50 font-medium">📋 复制内容</button>' : '') +
    `<button type="button" data-fe-download="${esc(selectedNode.path)}" class="px-3 py-1 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">⬇ 下载原文件</button>` +
    '</div></div>';

  if (feState.contentLoading) {
    contentEl.innerHTML = `${metaCard}<div class="p-10 rounded-xl border border-slate-200 text-center text-slate-400">正在加载文件内容预览...</div>`;
    return;
  }
  if (feState.contentError) {
    contentEl.innerHTML = `${metaCard}<div class="p-6 rounded-xl border border-rose-200 bg-rose-50 text-rose-800 space-y-2"><div class="font-bold">读取文件失败</div><div>${esc(feState.contentError)}</div><button type="button" id="fe-retry-content-btn" class="px-3 py-1 rounded-lg bg-rose-600 text-white font-semibold">重试</button></div>`;
    return;
  }
  if (!fData) {
    contentEl.innerHTML = metaCard;
    return;
  }

  let bodyHtml = '';
  const kind = feDetectKind(selectedNode.path, fData);
  const truncBanner = fData.truncated
    ? '<div class="px-3.5 py-2.5 rounded-xl border border-amber-200 bg-amber-50 text-amber-900 flex flex-wrap items-center justify-between gap-2">' +
      `<span>⚠️ 文件体积 <b class="badge-mono">${formatBytes(fData.size_bytes)}</b> 超过在线预览上限，当前仅截取<b>${fData.mode === 'tail' ? '尾部 64 KB (Tail)' : '头部 256 KB'}</b>（实际返回 ${formatBytes(fData.preview_bytes)}）；完整文件请点击「下载原文件」。</span>` +
      '<div class="inline-flex p-0.5 rounded-lg bg-amber-100 gap-0.5">' +
      `<button type="button" data-fe-large="head" class="px-2.5 py-1 rounded font-semibold ${fData.mode !== 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">头部 256 KB</button>` +
      `<button type="button" data-fe-large="tail" class="px-2.5 py-1 rounded font-semibold ${fData.mode === 'tail' ? 'bg-white text-amber-900 shadow-sm' : 'text-amber-800'}">尾部 64 KB (Tail)</button>` +
      '</div></div>'
    : '';

  if (kind === 'binary') {
    bodyHtml =
      '<div class="p-8 rounded-2xl border border-slate-200 bg-slate-50 text-center space-y-2">' +
      '<div class="text-4xl">📦</div>' +
      '<div class="font-bold text-sm text-slate-900">二进制 / 非文本文件不支持在线文本预览</div>' +
      `<div class="text-slate-600">MIME：<code class="badge-mono">${esc(fData.mime_type)}</code> · 大小：<code class="badge-mono">${formatBytes(fData.size_bytes)}</code></div>` +
      (fData.sha256 ? `<div class="text-[11px] text-slate-500 break-all">SHA-256：<code class="badge-mono">${esc(fData.sha256)}</code></div>` : '') +
      `<button type="button" data-fe-download="${esc(selectedNode.path)}" class="px-4 py-1.5 rounded-lg bg-indigo-600 text-white font-semibold hover:bg-indigo-700">⬇ 下载原文件 (${formatBytes(fData.size_bytes)})</button>` +
      '</div>';
  } else if (kind === 'svg' && feState.svgObjectUrl) {
    bodyHtml =
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-2 bg-slate-50 border-b border-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>🖼️ SVG 安全隔离预览 (${formatBytes(fData.size_bytes)})</span>` +
      '<div class="flex items-center gap-1.5">' +
      `<button type="button" id="fe-media-bg-btn" class="px-2 py-0.5 rounded border border-slate-200 bg-white">${feState.mediaDarkBg ? '☀️ 浅色棋盘' : '🌙 深色背景'}</button>` +
      '<button type="button" data-fe-zoom="-20" class="px-2 py-0.5 rounded border border-slate-200 bg-white">－</button>' +
      `<span class="badge-mono">${feState.mediaZoom}%</span>` +
      '<button type="button" data-fe-zoom="20" class="px-2 py-0.5 rounded border border-slate-200 bg-white">＋</button>' +
      '</div></div>' +
      `<div class="fe-media-canvas${feState.mediaDarkBg ? ' dark-bg' : ''} p-6 min-h-[260px] flex items-center justify-center overflow-auto">` +
      `<img src="${feState.svgObjectUrl}" alt="${esc(selectedNode.name)}" style="transform:scale(${feState.mediaZoom / 100});transform-origin:center;transition:transform 150ms ease;max-width:100%;" />` +
      '</div></div>';
  } else if (kind === 'markdown' && !fData.truncated) {
    const rawText = fData.content || '';
    bodyHtml =
      '<div class="flex items-center justify-between gap-2">' +
      '<div class="inline-flex p-0.5 rounded-lg bg-slate-100 border border-slate-200 gap-0.5">' +
      `<button type="button" data-fe-md="rendered" class="seg-pill${feState.mdViewMode === 'rendered' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">渲染预览</button>` +
      `<button type="button" data-fe-md="raw" class="seg-pill${feState.mdViewMode === 'raw' ? ' active' : ''} px-2.5 py-1 rounded-md font-semibold">Markdown 源码</button>` +
      '</div><span class="text-[11px] text-slate-400">安全 HTML 转义渲染（只读）</span></div>';
    bodyHtml +=
      feState.mdViewMode === 'rendered'
        ? `<div class="fe-md-view p-5 rounded-xl border border-slate-200 bg-white">${feRenderMarkdownSafe(rawText)}</div>`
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
    const ext = selectedNode.path.includes('.') ? selectedNode.path.split('.').pop().toUpperCase() : 'TEXT';
    bodyHtml =
      truncBanner +
      '<div class="rounded-xl border border-slate-200 overflow-hidden">' +
      '<div class="px-3 py-1.5 bg-slate-800 text-slate-200 flex items-center justify-between text-[11px]">' +
      `<span>文本 / 源码只读视图 (${esc(ext)}) · ${txt.split('\n').length} 行</span>` +
      `<label class="inline-flex items-center gap-1 cursor-pointer"><input type="checkbox" id="fe-code-wrap-chk" ${feState.codeWrap ? 'checked' : ''} /> 自动换行</label>` +
      `</div><div class="fe-code-lines${feState.codeWrap ? ' wrap' : ''} max-h-[520px] overflow-auto py-2.5">${feRenderCodeLines(txt, kind, ext.toLowerCase())}</div></div>`;
  }

  contentEl.innerHTML = metaCard + bodyHtml;
}

async function feSelectPath(path, openDir = true) {
  let needTreeReload = false;
  if ((path === '.taskflow' || path.startsWith('.taskflow/')) && !feState.showHidden) {
    feState.showHidden = true;
    needTreeReload = true;
  }
  feState.selectedPath = path;
  const parts = path ? path.split('/') : [];
  let acc = '';
  for (let i = 0; i < parts.length - 1; i++) {
    acc = acc ? `${acc}/${parts[i]}` : parts[i];
    feState.expanded.add(acc);
  }
  if (openDir && path) feState.expanded.add(path);

  if (needTreeReload) {
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  const node = feFindNode(feState.treeRoot, path);
  if (node && !node.isDir) {
    await loadWorkspaceFilePreview(node.path, { resetLargeMode: true });
  } else {
    feState.contentData = null;
    feState.contentError = null;
    renderWorkspaceFilesView();
  }
}

document.getElementById('fe-ws-switcher')?.addEventListener('change', e => {
  if (e.target.value) openWorkspaceFilesView(e.target.value);
});
document.getElementById('fe-back-to-list-btn')?.addEventListener('click', () => switchTab('workspaces'));
document.getElementById('fe-act-detail')?.addEventListener('click', () => {
  if (feState.wsId) openWsDetail(feState.wsId);
});
document.getElementById('fe-act-console')?.addEventListener('click', () => {
  if (feState.wsId) openLiveConsole(feState.wsId);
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

document.addEventListener('click', async e => {
  if (!feState.open) return;

  const srcBtn = e.target.closest('[data-fe-source]');
  if (srcBtn) {
    feState.requestedSource = srcBtn.getAttribute('data-fe-source');
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  const jumpBtn = e.target.closest('[data-fe-jump]');
  if (jumpBtn) {
    await feSelectPath(jumpBtn.getAttribute('data-fe-jump'), true);
    return;
  }
  const caret = e.target.closest('[data-fe-caret]');
  if (caret) {
    const cp = caret.getAttribute('data-fe-caret');
    if (feState.expanded.has(cp)) feState.expanded.delete(cp);
    else feState.expanded.add(cp);
    renderWorkspaceFilesView();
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
  const zmBtn = e.target.closest('[data-fe-zoom]');
  if (zmBtn) {
    feState.mediaZoom = Math.max(60, Math.min(180, feState.mediaZoom + Number(zmBtn.getAttribute('data-fe-zoom'))));
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-media-bg-btn') {
    feState.mediaDarkBg = !feState.mediaDarkBg;
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-inline-to-live') {
    feState.requestedSource = 'live';
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  if (e.target.id === 'fe-retry-tree-btn') {
    await loadWorkspaceFilesTree({ preservePath: true });
    return;
  }
  if (e.target.id === 'fe-retry-content-btn') {
    await loadWorkspaceFilePreview(feState.selectedPath, { resetLargeMode: false });
    return;
  }
  if (e.target.id === 'fe-copy-content-btn') {
    const txt = feState.contentData?.content || '';
    if (navigator.clipboard && txt) navigator.clipboard.writeText(txt).catch(() => {});
    toast('已复制文件内容到剪贴板');
    return;
  }
  if (e.target.id === 'fe-copy-path-btn') {
    const w =
      state.allWorkspaces.find(x => x.workspace_id === feState.wsId) ||
      state.workspaces.find(x => x.workspace_id === feState.wsId);
    const rel = `workspaces/${w?.work_dir || feState.wsId}${feState.selectedPath ? `/${feState.selectedPath}` : ''}`;
    if (navigator.clipboard) navigator.clipboard.writeText(rel).catch(() => {});
    toast(`已复制相对路径：${rel}`);
    return;
  }
  if (e.target.id === 'fe-refresh-btn') {
    await loadWorkspaceFilesTree({ preservePath: true });
    toast('已刷新工作目录');
    return;
  }
  if (e.target.id === 'fe-fullscreen-btn') {
    feState.fullscreen = !feState.fullscreen;
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-expand-all' && feState.treeRoot) {
    (function exp(n) {
      if (n.isDir) {
        feState.expanded.add(n.path);
        n.children.forEach(exp);
      }
    })(feState.treeRoot);
    renderWorkspaceFilesView();
    return;
  }
  if (e.target.id === 'fe-collapse-all') {
    feState.expanded = new Set(['']);
    renderWorkspaceFilesView();
    return;
  }
});

document.addEventListener('change', async e => {
  if (!feState.open) return;
  if (e.target.id === 'fe-hidden-chk') {
    feState.showHidden = e.target.checked;
    if (feState.showHidden) feState.expanded.add('.taskflow');
    await loadWorkspaceFilesTree({ preservePath: true });
  } else if (e.target.id === 'fe-code-wrap-chk') {
    feState.codeWrap = e.target.checked;
    renderWorkspaceFilesView();
  }
});

document.getElementById('fe-tree-search')?.addEventListener('input', e => {
  feState.search = e.target.value;
  renderWorkspaceFilesView();
});

document.addEventListener('keydown', e => {
  if (e.isComposing || e.keyCode === 229 || e.key !== 'Escape') return;
  if (state.openRowMenuWsId) {
    closeWsRowMenu();
    return;
  }
  const moreMenu = document.getElementById('wc-more-menu');
  if (moreMenu && !moreMenu.classList.contains('hidden')) {
    moreMenu.classList.add('hidden');
    return;
  }
  const newSessionBox = document.getElementById('wc-new-session-box');
  if (newSessionBox && !newSessionBox.classList.contains('hidden')) {
    newSessionBox.classList.add('hidden');
    renderWorkspaceConsoleControls();
    return;
  }
  const overlayIds = [
    'ws-detail-backdrop',
    'context-drawer-backdrop',
    'host-drawer-backdrop',
    'update-jobs-drawer-backdrop',
    'admin-auth-modal',
    'create-workspace-modal',
    'create-node-modal',
    'migrate-modal',
    'states-modal',
    'patch-workspace-modal',
    'md-preview-modal',
    'raw-log-modal',
  ];
  if (overlayIds.some(id => !document.getElementById(id)?.classList.contains('hidden'))) {
    return;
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
      if (feState.expanded.has(curE.path)) feState.expanded.delete(curE.path);
      else feState.expanded.add(curE.path);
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
