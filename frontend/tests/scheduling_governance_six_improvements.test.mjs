import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');
const apiSrc = fs.readFileSync(path.join(FRONTEND_DIR, 'src/api.js'), 'utf8');
const draftsSrc = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');
const appSrc = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');
const indexHtml = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createHarness() {
  const dom = new Map();
  const docListeners = new Map();
  const toasts = [];
  const apiCalls = {
    reviewManagedSubsession: [],
    batchDraftAction: [],
    listTodos: [],
  };

  function mkClassList(el) {
    return {
      add(...cls) {
        const s = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && s.add(c));
        el.className = Array.from(s).join(' ');
      },
      remove(...cls) {
        const rm = new Set(cls);
        el.className = (el.className || '')
          .split(/\s+/)
          .filter(c => c && !rm.has(c))
          .join(' ');
      },
      contains(c) {
        return (el.className || '').split(/\s+/).includes(c);
      },
      toggle(c, force) {
        if (force === undefined) {
          if (this.contains(c)) {
            this.remove(c);
            return false;
          }
          this.add(c);
          return true;
        }
        if (force) this.add(c);
        else this.remove(c);
        return Boolean(force);
      },
    };
  }

  function mkEl(id, cls = '') {
    const el = {
      id,
      className: cls,
      innerHTML: '',
      textContent: '',
      value: '',
      checked: false,
      disabled: false,
      dataset: {},
      style: {},
      scrollTop: 50,
      listeners: new Map(),
      attrs: new Map(),
      setAttribute(k, v) {
        this.attrs.set(k, String(v));
      },
      getAttribute(k) {
        return this.attrs.get(k) || '';
      },
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      },
      click() {
        const fns = this.listeners.get('click') || [];
        fns.forEach(fn => fn({ target: this, preventDefault() {}, stopPropagation() {} }));
      },
      querySelector() {
        return null;
      },
      querySelectorAll() {
        return [];
      },
      focus() {},
      scrollIntoView() {},
    };
    el.classList = mkClassList(el);
    dom.set(id, el);
    return el;
  }

  for (const id of [
    'wc-subsessions-bar',
    'wc-queued-items-bar',
    'wc-session-select',
    'wc-output-viewport',
    'todo-inbox-drawer-backdrop',
    'todo-inbox-drawer',
    'todo-drawer-body',
    'todo-drawer-search',
    'todo-tab-open',
    'todo-tab-closed',
    'todo-group-ws',
    'todo-group-prio',
    'global-todo-count',
    'wc-todo-count',
    'todo-drawer-open-badge',
    'open-todo-drawer-btn',
    'wc-act-todo-drawer',
    'overview-todos-card',
    'confirm-modal',
    'confirm-modal-title',
    'confirm-modal-sub',
    'confirm-modal-msg',
    'confirm-modal-target',
    'confirm-modal-check-wrap',
    'confirm-modal-check',
    'confirm-modal-check-label',
    'confirm-modal-ok',
    'confirm-modal-cancel',
    'toast-stack',
  ]) {
    mkEl(id, id.includes('modal') || id.includes('drawer') ? 'hidden' : '');
  }

  const sandbox = {
    console,
    Date,
    URL,
    URLSearchParams,
    encodeURIComponent,
    decodeURIComponent,
    setTimeout: fn => {
      if (typeof fn === 'function') fn();
      return 1;
    },
    clearTimeout: () => {},
    setInterval: () => 1,
    clearInterval: () => {},
    requestAnimationFrame: fn => fn(),
    localStorage: { getItem: () => '', setItem: () => {}, removeItem: () => {} },
    sessionStorage: { getItem: () => '', setItem: () => {}, removeItem: () => {} },
    navigator: { clipboard: { writeText: async () => {} } },
    EventSource: class {
      constructor() {}
      close() {}
      addEventListener() {}
    },
    fetch: async (url, init = {}) => {
      const m = init.method || 'GET';
      const body = init.body ? JSON.parse(init.body) : null;
      if (url.includes('/subsessions/') && url.endsWith('/review')) {
        apiCalls.reviewManagedSubsession.push({ url, method: m, body });
        return {
          ok: true,
          status: 200,
          headers: { get: () => 'application/json' },
          json: async () => ({ subsession: { status: 'DESTROYED', review_decision: 'CANCEL' }, destroyed: true }),
          text: async () => '{}',
        };
      }
      if (url.endsWith('/drafts/batch')) {
        apiCalls.batchDraftAction.push({ url, method: m, body });
        return {
          ok: true,
          status: 200,
          headers: { get: () => 'application/json' },
          json: async () => ({
            succeeded_ids: body.draft_ids.slice(0, 1),
            skipped: body.draft_ids.slice(1).map(id => ({ draft_id: id, reason: 'running' })),
          }),
          text: async () => '{}',
        };
      }
      if (url.includes('/todos')) {
        apiCalls.listTodos.push({ url, method: m });
        return {
          ok: true,
          status: 200,
          headers: { get: () => 'application/json' },
          json: async () => ({ items: [], total_open: 0 }),
          text: async () => '{}',
        };
      }
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({}),
        text: async () => '{}',
      };
    },
    window: {
      location: { origin: 'http://127.0.0.1:19080', hash: '#/overview', pathname: '/', search: '' },
      addEventListener: () => {},
      removeEventListener: () => {},
      confirm: () => {
        throw new Error('should use styled openConfirm modal instead of window.confirm');
      },
      matchMedia: () => ({ matches: false, addEventListener() {} }),
    },
    document: {
      getElementById: id => dom.get(id) || null,
      querySelector: () => null,
      querySelectorAll: () => [],
      createElement: tag => mkEl(`dyn-${tag}-${Math.random()}`),
      addEventListener: (type, fn) => {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
      body: mkEl('body'),
      documentElement: mkEl('html'),
    },
    toast: (msg, isErr) => toasts.push({ msg, isErr: Boolean(isErr) }),
  };
  sandbox.globalThis = sandbox;
  sandbox.window.document = sandbox.document;
  sandbox.self = sandbox.window;

  const combined =
    `${apiSrc.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\n` +
    `${draftsSrc.replace(/^import[\s\S]*?;\s*/gm, '').replace(/export\s+function\s+/g, 'function ')}\n` +
    `${appSrc.replace(/^import[\s\S]*?;\s*/gm, '')}\n` +
    `globalThis.__exp = { state, api, renderConsoleSubSessionsBar, collectWorkspaceSubSessions, canTriggerConsoleMainReclaim, ingestSessionUpdate, openTodoDrawer, renderTodoDrawer, closeTodoDrawer, openConfirm, getTurnRenderSig: typeof getTurnRenderSig === 'function' ? getTurnRenderSig : null };`;

  vm.runInNewContext(combined, sandbox, { filename: 'app-test-bundle.js' });
  const exp = sandbox.__exp;
  return { sandbox, exp, dom, toasts, apiCalls };
}

test('zero-inline CSP remains clean across all 4 frontend files', () => {
  for (const [name, content] of [
    ['index.html', indexHtml],
    ['api.js', apiSrc],
    ['drafts.js', draftsSrc],
    ['app.js', appSrc],
  ]) {
    const hits = content.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || [];
    assert.deepEqual(hits, [], `${name} must contain zero inline event handlers`);
  }
});

test('managed subsession bar shows cancel button, model fallback, live activity chip, and CANCELLED state', async () => {
  const { exp, dom, apiCalls } = createHarness();
  const nowIso = new Date().toISOString();
  exp.state.liveConsole = {
    ...exp.state.liveConsole,
    open: true,
    wsId: 'WS-SUB-1',
    wsStatus: 'ACTIVE',
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    turnsBySession: {},
    sessionKeys: ['main', 'sub-run1', 'sub-can1'],
    snapshot: {
      node_id: 'node-1',
      sessions: [
        {
          session_key: 'sub-run1',
          agent_profile: 'agy',
          status: 'RUNNING',
          turn_count: 1,
          event_count: 42,
          last_activity_at: nowIso,
          current_model: 'gemini-2.5-pro',
        },
      ],
    },
    detail: {
      workspace: { workspace_id: 'WS-SUB-1', status: 'ACTIVE', assigned_node_id: 'node-1' },
      items: [
        {
          item_id: 'ITM-RUN-1',
          name: 'Slice A',
          status: 'RUNNING',
          driver_mode: 'ACP_AGENT',
          driver_config: { session_key: 'sub-run1' },
          updated_at: nowIso,
        },
        {
          item_id: 'ITM-CAN-1',
          name: 'Cancelled Slice',
          status: 'SKIPPED',
          driver_mode: 'ACP_AGENT',
          driver_config: { session_key: 'sub-can1' },
          updated_at: nowIso,
        },
      ],
      linked_drafts: [],
      dispatched_drafts_by_item: {},
      managed_subsessions: [
        {
          subsession_id: 'SUB-RUN1',
          session_key: 'sub-run1',
          title: 'Slice A',
          item_id: 'ITM-RUN-1',
          status: 'RUNNING',
          model: 'gemini-2.5-pro',
          live_event_count: 42,
          last_activity_at: nowIso,
          focus_repos: ['magiccas'],
        },
        {
          subsession_id: 'SUB-CAN1',
          session_key: 'sub-can1',
          title: 'Cancelled Slice',
          item_id: 'ITM-CAN-1',
          status: 'CANCELLED',
          review_decision: 'CANCEL',
          focus_repos: [],
        },
      ],
    },
  };

  exp.renderConsoleSubSessionsBar();
  const barHtml = dom.get('wc-subsessions-bar').innerHTML;
  assert.match(barHtml, /42 事件/);
  assert.match(barHtml, /gemini-2\.5-pro/);
  assert.match(barHtml, /data-subsess-act="cancel-managed"/);
  assert.match(barHtml, /作废 ✕/);

  exp.state.liveConsole._showClosedSubSessions = true;
  exp.renderConsoleSubSessionsBar();
  const rowsAfterPurge = exp.collectWorkspaceSubSessions();
  // Purged ephemeral sub-can1 (status=CANCELLED) must be pruned cleanly by isDestroyedEphemeralSubSession
  assert.equal(rowsAfterPurge.find(r => r.sessionKey === 'sub-can1'), undefined);

  // Non-ephemeral managed subsession with status=CANCELLED must render 已作废 in closed history
  exp.state.liveConsole.sessionKeys.push('worker-can1');
  exp.state.liveConsole.detail.items.push({
    item_id: 'ITM-WCAN-1',
    name: 'Worker Cancelled Slice',
    status: 'SKIPPED',
    driver_mode: 'ACP_AGENT',
    driver_config: { session_key: 'worker-can1' },
    updated_at: nowIso,
  });
  exp.state.liveConsole.detail.managed_subsessions.push({
    subsession_id: 'SUB-WCAN1',
    session_key: 'worker-can1',
    title: 'Worker Cancelled Slice',
    item_id: 'ITM-WCAN-1',
    status: 'CANCELLED',
    review_decision: 'CANCEL',
    focus_repos: [],
  });
  exp.renderConsoleSubSessionsBar();
  const expandedHtml = dom.get('wc-subsessions-bar').innerHTML;
  assert.match(expandedHtml, /已作废/);

  const rows = exp.collectWorkspaceSubSessions();
  const cancelled = rows.find(r => r.sessionKey === 'worker-can1');
  assert.ok(cancelled);
  assert.equal(cancelled.stateCode, 'closed');
  assert.equal(cancelled.managedDecision, 'CANCEL');

  // Verify reviewManagedSubsession API helper hits /subsessions/{id}/review with CANCEL
  await exp.api.reviewManagedSubsession('WS-SUB-1', 'SUB-RUN1', {
    decision: 'CANCEL',
    note: 'manual cancel',
  });
  assert.equal(apiCalls.reviewManagedSubsession.length, 1);
  assert.match(apiCalls.reviewManagedSubsession[0].url, /\/workspaces\/WS-SUB-1\/subsessions\/SUB-RUN1\/review$/);
  assert.equal(apiCalls.reviewManagedSubsession[0].body.decision, 'CANCEL');
});

test('ingestSessionUpdate coalesces quiesce-replayed USER_PROMPT without duplicating turn slot', () => {
  const { exp } = createHarness();
  exp.state.liveConsole = {
    ...exp.state.liveConsole,
    open: true,
    wsId: 'WS-Q-1',
    sessionKey: 'main',
    turnsBySession: {},
    sessionKeys: ['main'],
  };

  exp.ingestSessionUpdate(
    {
      seq: 10,
      workspace_id: 'WS-Q-1',
      task_id: 'TSK-1',
      item_id: 'ITM-1',
      session_key: 'main',
      turn_index: 3,
      kind: 'USER_PROMPT',
      payload: { prompt: 'Run full migration' },
      timestamp: '2027-01-01T00:00:00Z',
    },
    false
  );
  exp.ingestSessionUpdate(
    {
      seq: 11,
      workspace_id: 'WS-Q-1',
      task_id: 'TSK-1',
      item_id: 'ITM-1',
      session_key: 'main',
      turn_index: 3,
      kind: 'AGENT_MESSAGE_CHUNK',
      payload: { content: { text: 'Working...' } },
      timestamp: '2027-01-01T00:00:05Z',
    },
    false
  );
  exp.ingestSessionUpdate(
    {
      seq: 20,
      workspace_id: 'WS-Q-1',
      task_id: 'TSK-1',
      item_id: 'ITM-1',
      session_key: 'main',
      turn_index: 3,
      kind: 'USER_PROMPT',
      payload: { prompt: 'Run full migration', replayed_after_quiesce: true },
      timestamp: '2027-01-01T00:01:00Z',
    },
    false
  );

  const bucket = exp.state.liveConsole.turnsBySession.main;
  assert.deepEqual(Array.from(bucket.turnOrder), [3]);
  assert.equal(bucket.turns[3].replayedAfterQuiesce, true);
  assert.equal(bucket.turns[3].replayCount, 1);
  assert.equal(bucket.turns[3].userText, 'Run full migration');
  assert.match(bucket.turns[3].assistantText, /Working/);
});

test('todo drawer resets scrollTop on open, shows manual batch draft controls without nesting buttons, and requires openConfirm', async () => {
  const { exp, dom, apiCalls } = createHarness();
  const bodyEl = dom.get('todo-drawer-body');
  bodyEl.scrollTop = 180;
  exp.state.todoDrawer.statusTab = 'OPEN';
  exp.state.todoDrawer.groupMode = 'workspace';
  exp.state.todoDrawer.openTotal = 2;
  exp.state.todoDrawer.items = [
    {
      todo_id: 'derived:DRAFT:DRF-1',
      workspace_id: 'WS-D1',
      workspace_name: 'Demo',
      workspace_status: 'IDLE',
      source_layer: 'DERIVED',
      kind: 'DRAFT_AWAITING_REVIEW',
      draft_id: 'DRF-1',
      status: 'OPEN',
      priority: 'P2',
      title: 'Draft 1',
      summary: 'Ready',
      created_at: '2027-01-01T00:00:00Z',
      updated_at: '2027-01-01T00:00:00Z',
    },
    {
      todo_id: 'derived:DRAFT:DRF-2',
      workspace_id: 'WS-D1',
      workspace_name: 'Demo',
      workspace_status: 'IDLE',
      source_layer: 'DERIVED',
      kind: 'DRAFT_AWAITING_REVIEW',
      draft_id: 'DRF-2',
      status: 'OPEN',
      priority: 'P2',
      title: 'Draft 2',
      summary: 'Running',
      created_at: '2027-01-01T00:00:00Z',
      updated_at: '2027-01-01T00:00:00Z',
    },
  ];

  exp.openTodoDrawer();
  assert.equal(bodyEl.scrollTop, 0, 'openTodoDrawer must reset scrollTop to 0');
  const html = bodyEl.innerHTML;
  assert.match(html, /data-todo-batch-draft-act="COMPLETE"/);
  assert.doesNotMatch(html, /data-todo-batch-draft-act="ARCHIVE"/);
  assert.match(html, /data-todo-batch-ws="WS-D1"/);
  // Ensure no <button> is nested inside another <button>
  assert.equal(/<button[^>]*>(?:(?!<\/button>).)*<button/s.test(html), false);
  // Confirm NO automatic batchDraftAction occurred on render/open
  assert.equal(apiCalls.batchDraftAction.length, 0);

  // Synthetic ARCHIVE click must be ignored (no confirm modal, no API request)
  const drawerEl = dom.get('todo-inbox-drawer');
  const listeners = drawerEl.listeners.get('click') || [];
  assert.ok(listeners.length >= 1);
  exp.state.confirmCallback = null;
  listeners[0]({
    target: {
      closest: sel =>
        sel === '[data-todo-batch-draft-act]'
          ? { dataset: { todoBatchDraftAct: 'ARCHIVE', todoBatchWs: 'WS-D1' } }
          : null,
    },
  });
  assert.equal(exp.state.confirmCallback, null);
  assert.equal(apiCalls.batchDraftAction.length, 0);

  // Trigger manual batch COMPLETE click via delegated drawer listener
  const fakeBtn = {
    dataset: { todoBatchDraftAct: 'COMPLETE', todoBatchWs: 'WS-D1' },
  };
  listeners[0]({
    target: {
      closest: sel => (sel === '[data-todo-batch-draft-act]' ? fakeBtn : null),
    },
  });
  // Before user clicks confirm in modal, no API request may fire
  assert.equal(apiCalls.batchDraftAction.length, 0);
  assert.equal(typeof exp.state.confirmCallback, 'function');
  await exp.state.confirmCallback();
  assert.equal(apiCalls.batchDraftAction.length, 1);
  assert.deepEqual(apiCalls.batchDraftAction[0].body.draft_ids, ['DRF-1', 'DRF-2']);
  assert.equal(apiCalls.batchDraftAction[0].body.action, 'COMPLETE');
  assert.equal(Boolean(exp.state.todoDrawer._batchInFlight), false);
});
