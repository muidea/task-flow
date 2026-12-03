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

const state = {
  activeTab: 'overview',
  taskViewMode: 'table',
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

async function refreshData() {
  try {
    const status = document.getElementById('filter-status')?.value || 'all';
    const priority = document.getElementById('filter-priority')?.value || 'all';
    const nodeId = document.getElementById('filter-node')?.value || 'all';
    const q = document.getElementById('filter-q')?.value || '';

    const [overview, nodes, tasks, allTasks, migrations] = await Promise.all([
      api.getOverview(),
      api.getNodes(),
      api.getTasks({ status, priority, node_id: nodeId, q }),
      api.getTasks(),
      api.getMigrations(),
    ]);

    state.overview = overview;
    state.nodes = nodes;
    state.tasks = tasks;
    state.allTasks = allTasks;
    state.migrations = migrations;

    const conn = document.getElementById('conn-badge');
    conn.textContent = '服务已连接';
    conn.className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-emerald-50 text-emerald-700 border border-emerald-200';

    render();
  } catch (err) {
    const conn = document.getElementById('conn-badge');
    conn.textContent = `连接异常 (${err.message})`;
    conn.className = 'px-2.5 py-1 rounded-full text-xs font-medium bg-rose-50 text-rose-700 border border-rose-200';
  }
}

function render() {
  renderOverview();
  renderNodeSelectors();
  renderTasks();
  renderTopology();
  renderMigrations();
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
    <div class="p-4 rounded-2xl border ${drainingTasks.length ? 'bg-amber-50 border-amber-200' : 'bg-white border-slate-200'}">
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
    <div class="p-4 rounded-2xl border ${idleTasks.length ? 'bg-cyan-50 border-cyan-200' : 'bg-white border-slate-200'}">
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
            <div class="badge-mono text-[11px] text-slate-400 truncate max-w-xs">${esc(t.exec_command)}</div>
          </td>
          <td class="py-3 px-3 text-xs">
            <span class="px-2 py-0.5 rounded bg-slate-100 font-semibold">${esc(t.priority)}</span>
            <span class="ml-1 badge-mono px-2 py-0.5 rounded bg-indigo-50 text-indigo-700">第 ${t.current_epoch} 轮</span>
          </td>
          <td class="py-3 px-3">
            <span class="px-2 py-0.5 rounded-full border text-[11px] font-semibold ${meta.badge}">${esc(meta.label)}</span>
            ${t.last_error ? `<div class="text-[11px] text-rose-600 mt-1 truncate max-w-[160px]" title="${esc(t.last_error)}">${esc(t.last_error)}</div>` : ''}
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
  `).join('') || '<div class="col-span-3 text-xs text-slate-400 py-4 text-center border border-dashed rounded-xl">待调度任务池为空</div>';

  document.getElementById('nodes-grid').innerHTML = state.nodes.map(n => {
    const hosted = state.allTasks.filter(t => t.assigned_node_id === n.node_id);
    const slotPct = Math.min(100, Math.round((n.used_slots / Math.max(1, n.max_slots)) * 100));
    const diskPct = Math.min(100, Math.round((n.disk_used_mb / Math.max(1, n.disk_total_mb)) * 100));
    const adm = ADMIN_META[n.admin_status] || { label: n.admin_status, cls: 'bg-slate-100' };
    const hlth = HEALTH_META[n.health_status] || { label: n.health_status, cls: 'bg-slate-100' };

    return `
      <div data-drop-node="${esc(n.node_id)}" class="node-dropzone bg-white rounded-2xl p-4 border-2 border-slate-200 space-y-3">
        <div class="flex flex-wrap items-start justify-between gap-2">
          <div>
            <div class="flex items-center gap-1.5">
              <span class="font-bold text-slate-900 text-sm">${esc(n.name)}</span>
              <span class="badge-mono text-xs text-slate-500">(${esc(n.node_id)})</span>
              <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${adm.cls}">${adm.label}</span>
              <span class="px-2 py-0.5 rounded-full border text-[10px] font-semibold ${hlth.cls}">${hlth.label}</span>
            </div>
            <div class="badge-mono text-[11px] text-slate-500 mt-0.5">${esc(n.endpoint)} · ${esc(n.zone)}</div>
            <div class="flex flex-wrap gap-1 mt-1.5">
              ${(n.capability_tags || []).map(tag => `<span class="px-1.5 py-0.5 rounded bg-slate-100 text-[10px] text-slate-600">${esc(tag)}</span>`).join('')}
            </div>
          </div>
          <div class="flex items-center gap-1.5">
            <select data-action="node-admin" data-id="${esc(n.node_id)}" class="text-xs border border-slate-200 rounded-lg px-2 py-1 bg-white">
              <option value="ONLINE" ${n.admin_status === 'ONLINE' ? 'selected' : ''}>在线</option>
              <option value="DRAINING" ${n.admin_status === 'DRAINING' ? 'selected' : ''}>排空中</option>
              <option value="OFFLINE" ${n.admin_status === 'OFFLINE' ? 'selected' : ''}>已下线</option>
            </select>
            <button data-action="del-node" data-id="${esc(n.node_id)}" class="px-2 py-1 rounded-lg border border-rose-200 text-rose-600 text-xs">注销</button>
          </div>
        </div>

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
          <div class="p-2 rounded-lg bg-slate-50">
            <div class="flex justify-between"><span>磁盘</span><span>${diskPct}%</span></div>
            <div class="w-full h-1.5 bg-slate-200 rounded-full mt-1"><div class="h-full bg-cyan-600 rounded-full" style="width:${diskPct}%"></div></div>
          </div>
        </div>

        <div class="space-y-1.5">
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
  }).join('') || '<div class="col-span-2 bg-white p-8 rounded-2xl border text-center text-xs text-slate-400">暂无已注册的计算节点</div>';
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

// Event bindings
document.querySelectorAll('[data-tab]').forEach(btn => {
  btn.addEventListener('click', () => {
    state.activeTab = btn.dataset.tab;
    document.querySelectorAll('[data-tab]').forEach(b => b.classList.remove('active'));
    btn.classList.add('active');
    document.querySelectorAll('.tab-panel').forEach(p => p.classList.add('hidden'));
    document.getElementById(`tab-${state.activeTab}`)?.classList.remove('hidden');
  });
});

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

document.getElementById('open-create-task-btn')?.addEventListener('click', () => openModal('create-task-modal'));
document.getElementById('open-create-node-btn')?.addEventListener('click', () => openModal('create-node-modal'));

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
    if (action === 'open-migrate') {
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
      toast(`已注销节点 ${btn.dataset.id}`);
      refreshData();
    }
  } catch (err) {
    toast(err.message, true);
  }
});

document.addEventListener('change', async e => {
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
  refreshData();
  setInterval(refreshData, 4000);
});
