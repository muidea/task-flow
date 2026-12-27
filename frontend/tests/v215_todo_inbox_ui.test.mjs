import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const indexHtml = fs.readFileSync(path.join(frontendDir, 'index.html'), 'utf8');
const apiSrc = fs.readFileSync(path.join(frontendDir, 'src/api.js'), 'utf8');
const draftsSrc = fs.readFileSync(path.join(frontendDir, 'src/drafts.js'), 'utf8');
const appSrc = fs.readFileSync(path.join(frontendDir, 'src/app.js'), 'utf8');

test('v2.15 HTML keeps 5-nav-item contract and zero inline event handlers', () => {
  const navButtons = indexHtml.match(/<button[^>]+data-tab="[^"]+"[^>]*class="nav-btn/g) || [];
  assert.equal(navButtons.length, 5, 'left sidebar must keep exactly 5 main nav items');

  for (const [name, content] of [
    ['index.html', indexHtml],
    ['api.js', apiSrc],
    ['drafts.js', draftsSrc],
    ['app.js', appSrc],
  ]) {
    const hits = content.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || [];
    assert.deepEqual(hits, [], `${name} must have zero inline on*= handlers`);
  }

  for (const id of [
    'open-todo-drawer-btn',
    'global-todo-count',
    'wc-act-todo-drawer',
    'wc-todo-count',
    'overview-todos-card',
    'todo-inbox-drawer-backdrop',
    'todo-inbox-drawer',
    'todo-drawer-body',
    'todo-drawer-search',
    'manual-todo-modal',
    'manual-todo-form',
  ]) {
    assert.ok(indexHtml.includes(`id="${id}"`), `index.html missing #${id}`);
  }
});

test('v2.15 ApiClient exposes todo endpoints with proper URLs and payloads', async () => {
  const calls = [];
  const modSrc = `${apiSrc.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\nglobalThis.__ApiClient = TaskFlowApiClient;`;
  const sandbox = {
    URLSearchParams,
    encodeURIComponent,
    fetch: async (url, init) => {
      calls.push({ url, method: init?.method || 'GET', body: init?.body || null });
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({}),
        text: async () => '{}',
      };
    },
    localStorage: { getItem: () => '', setItem: () => {}, removeItem: () => {} },
    window: { location: { origin: 'http://127.0.0.1:8080' } },
  };
  vm.runInNewContext(modSrc, sandbox);
  const client = new sandbox.__ApiClient('http://127.0.0.1:8080/api/v1');
  await client.listTodos({ workspace_id: 'WS-1', status: 'OPEN', include_derived: true, limit: 50 });
  await client.createWorkspaceTodo('WS-1', { kind: 'MANUAL_FOLLOWUP', title: 'Check logs' });
  await client.resolveWorkspaceTodo('WS-1', 'TD-1', { note: 'done' });
  await client.dismissWorkspaceTodo('WS-1', 'TD-2', { note: 'skip' });

  assert.equal(calls.length, 4);
  assert.match(calls[0].url, /\/todos\?workspace_id=WS-1&status=OPEN&include_derived=true&limit=50$/);
  assert.equal(calls[0].method, 'GET');
  assert.match(calls[1].url, /\/workspaces\/WS-1\/todos$/);
  assert.equal(calls[1].method, 'POST');
  assert.match(calls[2].url, /\/workspaces\/WS-1\/todos\/TD-1\/resolve$/);
  assert.match(calls[3].url, /\/workspaces\/WS-1\/todos\/TD-2\/dismiss$/);
});

function createTodoUiHarness() {
  const dom = new Map();
  const docListeners = new Map();
  const toasts = [];
  const calls = {
    openLiveConsole: [],
    switchTab: [],
    openDispatched: [],
    confirmDiscard: [],
    resolve: [],
    dismiss: [],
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
        el.className = (el.className || '').split(/\s+/).filter(c => c && !rm.has(c)).join(' ');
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

  function makeEl(id, cls = '') {
    const el = {
      id,
      className: cls,
      innerHTML: '',
      textContent: '',
      value: '',
      dataset: {},
      style: {},
      listeners: new Map(),
      scrollTop: 0,
      setAttribute() {},
      getAttribute() { return ''; },
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      },
      scrollIntoView() {},
      focus() {},
      querySelector() { return null; },
      querySelectorAll() { return []; },
    };
    el.classList = mkClassList(el);
    dom.set(id, el);
    return el;
  }

  makeEl('global-todo-count');
  makeEl('wc-todo-count');
  makeEl('todo-drawer-open-badge');
  makeEl('open-todo-drawer-btn', 'border-indigo-200 bg-indigo-50 text-indigo-700');
  makeEl('wc-act-todo-drawer', 'border-indigo-200 bg-indigo-50 text-indigo-700');
  makeEl('todo-inbox-drawer-backdrop', 'hidden');
  makeEl('todo-inbox-drawer', 'hidden');
  makeEl('todo-tab-open');
  makeEl('todo-tab-closed');
  makeEl('todo-group-ws');
  makeEl('todo-group-prio');
  makeEl('todo-drawer-body');
  makeEl('todo-drawer-search');
  makeEl('overview-todos-card', 'hidden');
  makeEl('manual-todo-modal', 'hidden');
  makeEl('manual-todo-form');
  makeEl('manual-todo-submit-btn');
  makeEl('manual-todo-source');
  makeEl('manual-todo-title');
  makeEl('manual-todo-summary');
  makeEl('manual-todo-priority');
  makeEl('wc-ws-switcher');
  makeEl('wc-ws-switcher-label');
  makeEl('wc-ws-switcher-summary');
  makeEl('wc-ws-switcher-search-wrap', 'hidden');
  makeEl('wc-ws-switcher-search');
  makeEl('wc-ws-switcher-list');
  makeEl('fe-ws-switcher');
  makeEl('fe-ws-switcher-label');
  makeEl('fe-ws-switcher-summary');
  makeEl('fe-ws-switcher-search-wrap', 'hidden');
  makeEl('fe-ws-switcher-search');
  makeEl('fe-ws-switcher-list');

  const seedItems = [
    {
      todo_id: 'TD-SOFT-1',
      workspace_id: 'WS-A',
      workspace_name: 'Alpha',
      workspace_status: 'IDLE',
      source_layer: 'PERSISTED',
      kind: 'PLAN_CONFIRM',
      status: 'OPEN',
      priority: 'P1',
      title: 'Confirm Plan A/B',
      summary: 'Choose one',
      options: ['1A', '1B'],
      session_key: 'main',
      turn_index: 7,
      created_at: '2026-12-23T10:00:00Z',
      updated_at: '2026-12-23T10:00:00Z',
    },
    {
      todo_id: 'derived:AWAITING_INPUT:INT-1',
      workspace_id: 'WS-B',
      workspace_name: 'Beta',
      workspace_status: 'AWAITING_INPUT',
      source_layer: 'DERIVED',
      kind: 'AWAITING_INPUT',
      status: 'OPEN',
      priority: 'P0',
      title: 'Approve command',
      summary: 'Approval required',
      options: [],
      interaction_id: 'INT-1',
      created_at: '2026-12-23T09:50:00Z',
      updated_at: '2026-12-23T09:50:00Z',
    },
    {
      todo_id: 'derived:DRAFT_AWAITING_REVIEW:DRF-1',
      workspace_id: 'WS-A',
      workspace_name: 'Alpha',
      workspace_status: 'IDLE',
      source_layer: 'DERIVED',
      kind: 'DRAFT_AWAITING_REVIEW',
      status: 'OPEN',
      priority: 'P2',
      title: 'Draft DRF-1 waiting review',
      summary: 'Manual review required',
      options: [],
      draft_id: 'DRF-1',
      created_at: '2026-12-23T09:40:00Z',
      updated_at: '2026-12-23T09:40:00Z',
    },
    {
      todo_id: 'TD-OLD-1',
      workspace_id: 'WS-A',
      workspace_name: 'Alpha',
      workspace_status: 'IDLE',
      source_layer: 'PERSISTED',
      kind: 'INFO_SUPPLEMENT',
      status: 'RESOLVED',
      resolution_kind: 'AUTO_ON_USER_TURN',
      priority: 'P1',
      title: 'Old resolved item',
      summary: '',
      options: [],
      session_key: 'main',
      turn_index: 3,
      created_at: '2026-12-23T08:00:00Z',
      updated_at: '2026-12-23T08:05:00Z',
      resolved_at: '2026-12-23T08:05:00Z',
    },
  ];

  const startMarker = '// v2.15 Cross-Workspace Unified Todo Inbox';
  const startIdx = appSrc.indexOf(startMarker);
  assert.ok(startIdx > 0, 'v2.15 section must exist in app.js');
  const todoBlock = appSrc.slice(startIdx);

  const state = {
    activeTab: 'overview',
    openWsId: 'WS-A',
    overview: {
      open_todos_total: 3,
      open_todos_by_workspace: { 'WS-A': 2, 'WS-B': 1 },
      awaiting_input_workspaces: [{ workspace_id: 'WS-B' }],
    },
    allWorkspaces: [
      { workspace_id: 'WS-A', name: 'Alpha', status: 'IDLE', assigned_node_id: 'n1' },
      { workspace_id: 'WS-B', name: 'Beta', status: 'AWAITING_INPUT', assigned_node_id: 'n1' },
    ],
    overviewTodos: [],
    todoDrawer: {
      open: false,
      statusTab: 'OPEN',
      groupMode: 'workspace',
      filter: 'all',
      search: '',
      collapsedGroups: {},
      items: [],
      openTotal: 0,
      byWorkspaceCounts: {},
      byKindCounts: {},
      loading: false,
      _reqSeq: 0,
      _actionInFlight: new Set(),
    },
    liveConsole: { wsId: 'WS-A', sessionKey: 'main', activeItemId: 'ITM-1' },
    manualTodoTarget: null,
    manualTodoSubmitting: false,
  };

  const sandbox = {
    state,
    feState: { wsId: 'WS-A' },
    esc: s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'),
    renderWorkspaceStatusBadgeHtml: st => `<span>${st}</span>`,
    toast: (msg, isErr) => toasts.push({ msg, isErr: Boolean(isErr) }),
    openModal: id => dom.get(id)?.classList.remove('hidden'),
    closeModal: id => {
      if (id === 'manual-todo-modal' && state.manualTodoSubmitting) return;
      dom.get(id)?.classList.add('hidden');
      if (id === 'manual-todo-modal') {
        state.manualTodoTarget = null;
        state.manualTodoSubmitting = false;
      }
    },
    switchTab: (tab, opts) => calls.switchTab.push({ tab, opts }),
    openLiveConsole: (wsId, opts) => calls.openLiveConsole.push({ wsId, opts }),
    feConfirmDiscardIfDirty: fn => {
      calls.confirmDiscard.push(true);
      fn();
    },
    draftsMod: {
      openDispatchedForWorkspace: (wsId, opts) => calls.openDispatched.push({ wsId, opts }),
    },
    api: {
      listTodos: async params => {
        calls.listTodos.push(params);
        return {
          items: seedItems,
          open_total: 3,
          by_workspace_counts: { 'WS-A': 2, 'WS-B': 1 },
          by_kind_counts: { PLAN_CONFIRM: 1, AWAITING_INPUT: 1, DRAFT_AWAITING_REVIEW: 1 },
        };
      },
      resolveWorkspaceTodo: async (wsId, todoId) => {
        calls.resolve.push({ wsId, todoId });
        const orig = seedItems.find(x => x.todo_id === todoId);
        return {
          todo: { ...orig, status: 'RESOLVED', resolution_kind: 'MANUAL_RESOLVE' },
          open_total: 2,
        };
      },
      dismissWorkspaceTodo: async (wsId, todoId) => {
        calls.dismiss.push({ wsId, todoId });
        const orig = seedItems.find(x => x.todo_id === todoId);
        return {
          todo: { ...orig, status: 'DISMISSED', resolution_kind: 'MANUAL_DISMISS' },
          open_total: 2,
        };
      },
      createWorkspaceTodo: async () => ({}),
    },
    document: {
      getElementById: id => dom.get(id) || null,
      querySelectorAll: () => [],
      querySelector: () => null,
      addEventListener(type, fn) {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
    },
    setTimeout: () => 0,
    Promise,
    Date,
    Number,
    String,
    Array,
    Map,
    Set,
    Math,
    Boolean,
  };
  vm.runInNewContext(todoBlock, sandbox);
  return { sandbox, state, dom, docListeners, toasts, calls };
}

test('v2.15 Todo drawer grouping, filters, derived lock invariant, Alt+T, and precision jump', async () => {
  const { sandbox, state, dom, docListeners, calls } = createTodoUiHarness();

  sandbox.syncTodoBadgesFromOverview(state.overview);
  assert.equal(dom.get('global-todo-count').textContent, '3');
  assert.equal(dom.get('wc-todo-count').textContent, '2');
  assert.equal(
    dom.get('wc-act-todo-drawer').title,
    '当前工作区待办 2 项 · 全部工作区待办 3 项 (Alt+T)'
  );
  assert.ok(dom.get('open-todo-drawer-btn').classList.contains('bg-rose-50'));
  assert.ok(!dom.get('wc-act-todo-drawer').classList.contains('bg-rose-50'));

  // Switching active workspace updates #wc-todo-count, title, and urgency styling.
  state.liveConsole = { wsId: 'WS-B' };
  sandbox.updateTodoBadgeDom(state.overview.open_todos_total);
  assert.equal(dom.get('global-todo-count').textContent, '3');
  assert.equal(dom.get('wc-todo-count').textContent, '1');
  assert.equal(
    dom.get('wc-act-todo-drawer').title,
    '当前工作区待办 1 项 · 全部工作区待办 3 项 (Alt+T)'
  );
  assert.ok(dom.get('wc-act-todo-drawer').classList.contains('bg-rose-50'));
  state.liveConsole = { wsId: '' };
  sandbox.updateTodoBadgeDom(state.overview.open_todos_total);
  assert.equal(dom.get('wc-todo-count').textContent, '3');
  assert.equal(dom.get('wc-act-todo-drawer').title, '跨工作区待办列表 (Alt+T)');
  state.liveConsole = { wsId: 'WS-A', sessionKey: 'main', activeItemId: 'ITM-1' };
  sandbox.updateTodoBadgeDom(state.overview.open_todos_total);

  // Open via Alt+T shortcut
  const keyListeners = docListeners.get('keydown') || [];
  keyListeners.forEach(fn => fn({ altKey: true, ctrlKey: false, metaKey: false, key: 't', preventDefault() {} }));
  assert.equal(state.todoDrawer.open, true);
  assert.ok(!dom.get('todo-inbox-drawer').classList.contains('hidden'));

  await sandbox.loadTodoDrawerData();
  const wsGroupedHtml = dom.get('todo-drawer-body').innerHTML;
  assert.ok(wsGroupedHtml.includes('data-todo-toggle-group="WS-A"'));
  assert.ok(wsGroupedHtml.includes('data-todo-toggle-group="WS-B"'));
  assert.ok(wsGroupedHtml.includes('人工终验 · 不可忽略'));

  // Derived items must NEVER render resolve or dismiss buttons
  assert.ok(!/data-todo-act="resolve" data-todo-id="derived:/.test(wsGroupedHtml));
  assert.ok(!/data-todo-act="dismiss" data-todo-id="derived:/.test(wsGroupedHtml));
  // Persisted items DO render resolve and dismiss buttons
  assert.ok(wsGroupedHtml.includes('data-todo-act="resolve" data-todo-id="TD-SOFT-1"'));
  assert.ok(wsGroupedHtml.includes('data-todo-act="dismiss" data-todo-id="TD-SOFT-1"'));

  // Priority mode orders P0 before P1
  state.todoDrawer.groupMode = 'priority';
  sandbox.renderTodoDrawer();
  const prioHtml = dom.get('todo-drawer-body').innerHTML;
  assert.ok(
    prioHtml.indexOf('derived:AWAITING_INPUT:INT-1') < prioHtml.indexOf('TD-SOFT-1'),
    'P0 item must appear before P1 item in priority mode'
  );

  // Filter: draft only
  state.todoDrawer.filter = 'draft';
  sandbox.renderTodoDrawer();
  const draftOnly = dom.get('todo-drawer-body').innerHTML;
  assert.ok(draftOnly.includes('derived:DRAFT_AWAITING_REVIEW:DRF-1'));
  assert.ok(!draftOnly.includes('TD-SOFT-1'));

  // Closed tab fetches status=ALL and renders resolved audit item
  state.todoDrawer.filter = 'all';
  const drawerListeners = dom.get('todo-inbox-drawer').listeners.get('click') || [];
  const listCallsBeforeClosed = calls.listTodos.length;
  drawerListeners.forEach(fn =>
    fn({
      target: {
        closest: sel =>
          sel === '[data-todo-status-tab]' ? { dataset: { todoStatusTab: 'CLOSED' } } : null,
      },
    })
  );
  await Promise.resolve();
  assert.equal(calls.listTodos.length, listCallsBeforeClosed + 1);
  assert.equal(calls.listTodos[calls.listTodos.length - 1].status, 'ALL');
  assert.ok(dom.get('todo-drawer-body').innerHTML.includes('TD-OLD-1'));
  assert.ok(dom.get('todo-drawer-body').innerHTML.includes('AUTO_ON_USER_TURN'));

  // Jump from workspace-files triggers dirty check for BOTH draft and console todos
  state.activeTab = 'workspace-files';
  sandbox.handleJumpToTodo('derived:DRAFT_AWAITING_REVIEW:DRF-1');
  assert.equal(calls.confirmDiscard.length, 1);
  assert.equal(calls.switchTab[0].tab, 'drafts');
  assert.equal(calls.openDispatched[0].wsId, 'WS-A');
  assert.equal(calls.openDispatched[0].opts.execState, 'AWAITING_REVIEW');
  assert.equal(calls.openDispatched[0].opts.highlightDraftId, 'DRF-1');

  sandbox.handleJumpToTodo('TD-SOFT-1');
  assert.equal(calls.confirmDiscard.length, 2);
  assert.equal(calls.openLiveConsole[0].wsId, 'WS-A');
  assert.equal(calls.openLiveConsole[0].opts.focusTarget.turnIndex, 7);
  assert.equal(calls.openLiveConsole[0].opts.focusTarget.todoId, 'TD-SOFT-1');

  // Resolve persisted todo updates badges & overview summary
  await sandbox.handleTodoStatusAction('TD-SOFT-1', 'resolve');
  assert.equal(calls.resolve.length, 1);
  assert.equal(dom.get('global-todo-count').textContent, '2');

  // Overview summary card renders top items with summary, source ref, age, and zero inline handlers
  state.activeTab = 'overview';
  sandbox.renderOverviewTodosCard();
  const ovHtml = dom.get('overview-todos-card').innerHTML;
  assert.ok(!dom.get('overview-todos-card').classList.contains('hidden'));
  assert.ok(ovHtml.includes('跨工作区待办 (2)'));
  assert.ok(ovHtml.includes('Approval required'));
  assert.ok(ovHtml.includes('Manual review required'));
  assert.ok(ovHtml.includes('INT-1'));
  assert.ok(ovHtml.includes('DRF-1'));
  assert.ok(ovHtml.includes('· '));
  assert.equal(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/.test(ovHtml), false);
});

test('v2.15 overview todo summary ignores stale responses and switchTab triggers immediate refresh', async () => {
  const { sandbox, state, dom } = createTodoUiHarness();
  const resolvers = [];
  sandbox.api.listTodos = async () =>
    new Promise(resolve => {
      resolvers.push(resolve);
    });

  const pOld = sandbox.loadOverviewTodosSummary();
  const pNew = sandbox.loadOverviewTodosSummary();
  resolvers[1]({
    items: [
      {
        todo_id: 'TD-FRESH',
        workspace_id: 'WS-A',
        workspace_name: 'Alpha',
        workspace_status: 'IDLE',
        source_layer: 'PERSISTED',
        kind: 'PLAN_CONFIRM',
        status: 'OPEN',
        priority: 'P1',
        title: 'Fresh Title',
        summary: 'Fresh Summary',
        options: [],
        created_at: new Date(Date.now() - 120000).toISOString(),
        updated_at: new Date().toISOString(),
      },
    ],
    open_total: 1,
    by_workspace_counts: { 'WS-A': 1 },
    by_kind_counts: { PLAN_CONFIRM: 1 },
  });
  await pNew;
  resolvers[0]({
    items: [
      {
        todo_id: 'TD-STALE',
        workspace_id: 'WS-A',
        workspace_name: 'Alpha',
        workspace_status: 'IDLE',
        source_layer: 'PERSISTED',
        kind: 'PLAN_CONFIRM',
        status: 'OPEN',
        priority: 'P1',
        title: 'Stale Title',
        summary: 'Stale Summary',
        options: [],
        created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
      },
    ],
    open_total: 9,
    by_workspace_counts: { 'WS-A': 9 },
    by_kind_counts: { PLAN_CONFIRM: 9 },
  });
  await pOld;

  assert.equal(state.overviewTodos.length, 1);
  assert.equal(state.overviewTodos[0].todo_id, 'TD-FRESH');
  assert.equal(state.todoDrawer.openTotal, 1);
  assert.equal(state.overview.open_todos_total, 1);
  assert.deepEqual({ ...state.overview.open_todos_by_workspace }, { 'WS-A': 1 });
  assert.equal(sandbox.getWorkspaceOpenTodoCount('WS-A'), 1);
  assert.equal(sandbox.getWorkspaceOpenTodoCount('WS-B'), 0);
  const ovHtml = dom.get('overview-todos-card').innerHTML;
  assert.ok(ovHtml.includes('跨工作区待办 (1)'));
  assert.ok(ovHtml.includes('Fresh Title'));
  assert.ok(ovHtml.includes('Fresh Summary'));
  assert.ok(ovHtml.includes('TD-FRESH'));
  assert.equal(ovHtml.includes('Stale Title'), false);

  sandbox.api.listTodos = async () => ({
    items: [],
    open_total: 0,
    by_workspace_counts: {},
    by_kind_counts: {},
  });
  await sandbox.loadOverviewTodosSummary();
  assert.equal(state.overview.open_todos_total, 0);
  assert.deepEqual({ ...state.overview.open_todos_by_workspace }, {});
  assert.equal(dom.get('global-todo-count').textContent, '0');
  assert.equal(dom.get('overview-todos-card').classList.contains('hidden'), true);
  assert.equal(dom.get('overview-todos-card').innerHTML, '');

  assert.match(
    appSrc,
    /if\s*\(normalized === 'overview'\)\s*\{[\s\S]{0,220}loadOverviewTodosSummary\(\{\s*silent:\s*true\s*\}\)/
  );
});

test('v2.15 in-flight listTodos cannot roll back committed status actions or drawer refresh', async () => {
  // Scenario A: in-flight loadOverviewTodosSummary vs committed resolve
  {
    const { sandbox, state, dom } = createTodoUiHarness();
    await sandbox.loadTodoDrawerData();
    assert.equal(state.todoDrawer.openTotal, 3);

    let resolveOverview = null;
    sandbox.api.listTodos = async () =>
      new Promise(resolve => {
        resolveOverview = resolve;
      });
    const pOverview = sandbox.loadOverviewTodosSummary();

    await sandbox.handleTodoStatusAction('TD-SOFT-1', 'resolve');
    assert.equal(state.todoDrawer.openTotal, 2);
    assert.equal(state.overview.open_todos_total, 2);

    resolveOverview({
      items: [
        {
          todo_id: 'TD-SOFT-1',
          workspace_id: 'WS-A',
          workspace_name: 'Alpha',
          workspace_status: 'IDLE',
          source_layer: 'PERSISTED',
          kind: 'PLAN_CONFIRM',
          status: 'OPEN',
          priority: 'P1',
          title: 'Confirm Plan A/B',
          summary: 'Choose one',
          options: ['1A', '1B'],
          created_at: '2026-12-23T10:00:00Z',
          updated_at: '2026-12-23T10:00:00Z',
        },
      ],
      open_total: 3,
      by_workspace_counts: { 'WS-A': 2, 'WS-B': 1 },
      by_kind_counts: { PLAN_CONFIRM: 1 },
    });
    await pOverview;

    assert.equal(state.todoDrawer.openTotal, 2);
    assert.equal(state.overview.open_todos_total, 2);
    assert.equal(state.overviewTodos.some(x => x.todo_id === 'TD-SOFT-1'), false);
    assert.equal(dom.get('global-todo-count').textContent, '2');
    assert.ok(dom.get('overview-todos-card').innerHTML.includes('跨工作区待办 (2)'));
  }

  // Scenario B: in-flight loadOverviewTodosSummary invalidated by newer loadTodoDrawerData
  {
    const { sandbox, state } = createTodoUiHarness();
    const resolvers = [];
    sandbox.api.listTodos = async () =>
      new Promise(resolve => {
        resolvers.push(resolve);
      });

    const pOverview = sandbox.loadOverviewTodosSummary();
    const pDrawer = sandbox.loadTodoDrawerData();
    resolvers[1]({
      items: [
        {
          todo_id: 'TD-DRAWER-NEW',
          workspace_id: 'WS-A',
          workspace_name: 'Alpha',
          workspace_status: 'IDLE',
          source_layer: 'PERSISTED',
          kind: 'PLAN_CONFIRM',
          status: 'OPEN',
          priority: 'P1',
          title: 'Drawer Fresh',
          summary: '',
          options: [],
          created_at: '2026-12-23T10:00:00Z',
          updated_at: '2026-12-23T10:00:00Z',
        },
      ],
      open_total: 1,
      by_workspace_counts: { 'WS-A': 1 },
      by_kind_counts: { PLAN_CONFIRM: 1 },
    });
    await pDrawer;

    resolvers[0]({
      items: [
        {
          todo_id: 'TD-OV-STALE',
          workspace_id: 'WS-B',
          workspace_name: 'Beta',
          workspace_status: 'IDLE',
          source_layer: 'PERSISTED',
          kind: 'PLAN_CONFIRM',
          status: 'OPEN',
          priority: 'P1',
          title: 'Overview Stale',
          summary: '',
          options: [],
          created_at: '2026-12-23T10:00:00Z',
          updated_at: '2026-12-23T10:00:00Z',
        },
      ],
      open_total: 4,
      by_workspace_counts: { 'WS-B': 4 },
      by_kind_counts: { PLAN_CONFIRM: 4 },
    });
    await pOverview;

    assert.equal(state.todoDrawer.openTotal, 1);
    assert.equal(state.overview.open_todos_total, 1);
    assert.equal(state.overviewTodos.length, 1);
    assert.equal(state.overviewTodos[0].todo_id, 'TD-DRAWER-NEW');
  }

  // Scenario C: in-flight non-silent loadTodoDrawerData vs committed dismiss clears loading and prevents rollback
  {
    const { sandbox, state } = createTodoUiHarness();
    await sandbox.loadTodoDrawerData();

    let resolveDrawer = null;
    sandbox.api.listTodos = async () =>
      new Promise(resolve => {
        resolveDrawer = resolve;
      });
    const pDrawer = sandbox.loadTodoDrawerData();
    assert.equal(state.todoDrawer.loading, true);

    await sandbox.handleTodoStatusAction('TD-SOFT-1', 'dismiss');
    assert.equal(state.todoDrawer.loading, false);
    assert.equal(state.todoDrawer.openTotal, 2);

    resolveDrawer({
      items: [
        {
          todo_id: 'TD-SOFT-1',
          workspace_id: 'WS-A',
          workspace_name: 'Alpha',
          workspace_status: 'IDLE',
          source_layer: 'PERSISTED',
          kind: 'PLAN_CONFIRM',
          status: 'OPEN',
          priority: 'P1',
          title: 'Confirm Plan A/B',
          summary: 'Choose one',
          options: ['1A', '1B'],
          created_at: '2026-12-23T10:00:00Z',
          updated_at: '2026-12-23T10:00:00Z',
        },
      ],
      open_total: 3,
      by_workspace_counts: { 'WS-A': 2, 'WS-B': 1 },
      by_kind_counts: { PLAN_CONFIRM: 1 },
    });
    await pDrawer;

    assert.equal(state.todoDrawer.loading, false);
    assert.equal(state.todoDrawer.openTotal, 2);
    assert.equal(state.overview.open_todos_total, 2);
    assert.equal(
      state.todoDrawer.items.find(x => x.todo_id === 'TD-SOFT-1')?.status,
      'DISMISSED'
    );
  }
});

test('v2.15 workspace switcher sig includes todo count and renders todo badge', () => {
  assert.match(appSrc, /getWorkspaceOpenTodoCount\(x\.workspace_id\)/);
  assert.match(appSrc, /data-ws-todo-badge=/);
  assert.match(appSrc, /open-todo-drawer-btn/);
  assert.match(appSrc, /wc-mark-turn-todo/);
  assert.match(appSrc, /\{ id: 'manual-todo-modal', fn: \(\) => closeModal\('manual-todo-modal'\) \}/);
  assert.match(appSrc, /\{ id: 'todo-inbox-drawer', fn: closeTodoDrawer \}/);
  assert.match(draftsSrc, /data-draft-card=/);
  assert.match(draftsSrc, /_pendingHighlightDraftId/);
});

test('v2.15 dismissLayers z-index order, manual-todo-modal initial classes, and close guard', () => {
  const modalTagMatch = indexHtml.match(/<div\s+id="manual-todo-modal"[^>]*>/);
  assert.ok(modalTagMatch, 'index.html must contain #manual-todo-modal tag');
  const classMatch = modalTagMatch[0].match(/class="([^"]*)"/);
  assert.ok(classMatch, '#manual-todo-modal must have class attribute');
  const classes = classMatch[1].split(/\s+/);
  assert.ok(classes.includes('hidden'), '#manual-todo-modal must start hidden');
  assert.equal(classes.includes('flex'), false, '#manual-todo-modal must not start with flex class');

  const dlStart = appSrc.indexOf('const dismissLayers = [');
  assert.ok(dlStart > 0, 'dismissLayers must exist in app.js');
  const dlEnd = appSrc.indexOf('];', dlStart);
  assert.ok(dlEnd > dlStart);
  const dlBlock = appSrc.slice(dlStart, dlEnd);

  const idxCrw = dlBlock.indexOf("id: 'context-refresh-wizard-modal'");
  const idxManual = dlBlock.indexOf("id: 'manual-todo-modal'");
  const idxHarvest = dlBlock.indexOf("id: 'harvest-audit-modal'");
  assert.ok(idxCrw > 0 && idxManual > idxCrw && idxHarvest > idxManual,
    'manual-todo-modal must sit between context-refresh-wizard-modal (z-59) and harvest-audit-modal (z-58)');

  const idxPreview = dlBlock.indexOf("id: 'ws-file-preview-modal'");
  const idxDrawer = dlBlock.indexOf("id: 'todo-inbox-drawer'");
  const idxDispatch = dlBlock.indexOf("id: 'draft-dispatch-modal'");
  assert.ok(idxPreview > 0 && idxDrawer > idxPreview && idxDispatch > idxDrawer,
    'todo-inbox-drawer must sit between ws-file-preview-modal (z-56) and draft-dispatch-modal (z-55)');

  assert.match(appSrc, /if \(id === 'manual-todo-modal' && state\.manualTodoSubmitting\) return;/);
  assert.match(appSrc, /else if \(id === 'manual-todo-modal'\)/);
});

test('v2.15 openManualTodoModal normalizes float sub-slot turnIndex and guards submit in flight', async () => {
  const { sandbox, state, dom } = createTodoUiHarness();
  const createdPayloads = [];
  let resolveCreate;
  sandbox.api.createWorkspaceTodo = async (wsId, payload) => {
    createdPayloads.push({ wsId, payload });
    return new Promise(resolve => {
      resolveCreate = resolve;
    });
  };
  sandbox.api.listTodos = async () => ({
    items: [],
    open_total: 0,
    by_workspace_counts: {},
    by_kind_counts: {},
  });

  // Negative & NaN normalize to null
  sandbox.openManualTodoModal('-1');
  assert.equal(state.manualTodoTarget.turnIndex, null);
  sandbox.openManualTodoModal('NaN');
  assert.equal(state.manualTodoTarget.turnIndex, null);

  // Float sub-slot 209.001 normalizes to integer 209
  sandbox.openManualTodoModal('209.001');
  assert.equal(state.manualTodoTarget.turnIndex, 209);
  assert.equal(dom.get('manual-todo-source').textContent, 'WS-A · main · Turn #209');
  assert.equal(dom.get('manual-todo-title').value, '跟进 Turn #209');

  // While submitting: duplicate submit is ignored and closeModal is blocked
  const formListeners = dom.get('manual-todo-form').listeners.get('submit') || [];
  assert.equal(formListeners.length, 1);
  const p1 = formListeners[0]({ preventDefault() {} });
  assert.equal(state.manualTodoSubmitting, true);
  assert.equal(dom.get('manual-todo-submit-btn').disabled, true);
  assert.equal(createdPayloads.length, 1);
  assert.equal(createdPayloads[0].payload.turn_index, 209);

  // Duplicate submit ignored
  await formListeners[0]({ preventDefault() {} });
  assert.equal(createdPayloads.length, 1);

  // closeModal blocked in flight and preserves manualTodoTarget
  sandbox.closeModal('manual-todo-modal');
  assert.equal(dom.get('manual-todo-modal').classList.contains('hidden'), false);
  assert.ok(state.manualTodoTarget !== null);

  resolveCreate({ todo_id: 'TD-MAN-1' });
  await p1;
  assert.equal(state.manualTodoSubmitting, false);
  assert.equal(dom.get('manual-todo-submit-btn').disabled, false);
  assert.equal(dom.get('manual-todo-modal').classList.contains('hidden'), true);
  assert.equal(state.manualTodoTarget, null);
});
