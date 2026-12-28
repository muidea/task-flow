import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

function loadAppSource() {
  const raw = fs
    .readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8')
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .replace(/\bbootstrap\(\);?\s*$/, '');
  return `${raw}
;globalThis.__qt = {
  state,
  openLiveConsole,
  closeLiveConsole,
  renderConsoleOutput,
  renderConsolePromptQueueBar,
  submitAcpWorkspaceTurn,
  drainQueuedAcpPromptIfReady,
  ingestSessionUpdate,
  renderAcpTurnCard,
  computeAcpTurnRenderSig,
  recallActiveAcpTurn,
  scheduleSubSessionDetailRefresh,
  getConsoleInputHistoryList,
  syncConsoleQueuedTurnsFromServer,
  refreshConsoleQueuedTurnsAsync,
  normalizeQueuedPromptItem,
  resolveQueueTargetFromBtn,
  pruneDestroyedEphemeralSubSessions,
  postWireQueueEntryOnChain,
};`;
}

function createQueuedTurnsHarness(opts = {}) {
  const store = {
    'WS-A': {
      ws: {
        workspace_id: 'WS-A',
        name: 'Workspace A',
        status: 'ACTIVE',
        version: 1,
        assigned_node_id: 'node-1',
        current_epoch: 1,
        active_item_id: 'ITM-A1',
      },
      items: [{ item_id: 'ITM-A1', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } }],
      queued_turns: [...(opts.initialQueueA || [])],
    },
    'WS-B': {
      ws: {
        workspace_id: 'WS-B',
        name: 'Workspace B',
        status: 'IDLE',
        version: 1,
        assigned_node_id: 'node-1',
        current_epoch: 1,
        active_item_id: null,
      },
      items: [],
      queued_turns: [...(opts.initialQueueB || [])],
    },
  };

  let qSeq = 1;
  const apiCalls = [];
  const toasts = [];
  const domById = new Map();

  const createEl = (tag = 'div', id = '') => {
    const el = {
      tagName: String(tag || 'div').toUpperCase(),
      id,
      className: '',
      value: '',
      textContent: '',
      _innerHTML: '',
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        for (const c of this.children) c.parentNode = null;
        this.children = [];
      },
      disabled: false,
      title: '',
      options: [],
      selectedIndex: 0,
      style: {},
      dataset: {},
      scrollTop: 0,
      scrollHeight: 400,
      clientHeight: 200,
      parentNode: null,
      children: [],
      listeners: new Map(),
      attributes: new Map(),
      get firstElementChild() {
        return this.children[0] || null;
      },
      get nextElementSibling() {
        if (!this.parentNode) return null;
        const idx = this.parentNode.children.indexOf(this);
        return idx >= 0 && idx + 1 < this.parentNode.children.length
          ? this.parentNode.children[idx + 1]
          : null;
      },
      classList: {
        _set: new Set(),
        add(...xs) { xs.forEach(x => this._set.add(x)); },
        remove(...xs) { xs.forEach(x => this._set.delete(x)); },
        toggle(x, force) {
          if (force === true) { this._set.add(x); return true; }
          if (force === false) { this._set.delete(x); return false; }
          if (this._set.has(x)) { this._set.delete(x); return false; }
          this._set.add(x);
          return true;
        },
        contains(x) { return this._set.has(x); },
      },
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      },
      async dispatchEvent(ev) {
        const list = this.listeners.get(ev.type) || [];
        for (const fn of list) await fn({ preventDefault() {}, stopPropagation() {}, target: this, ...ev });
      },
      appendChild(c) {
        if (c.parentNode && c.parentNode !== this) {
          c.parentNode.children = c.parentNode.children.filter(x => x !== c);
        }
        c.parentNode = this;
        this.children.push(c);
        if (this.id === 'toast-box') {
          toasts.push({ msg: c.textContent, isError: String(c.className || '').includes('bg-rose-700') });
        }
        return c;
      },
      insertBefore(newNode, refNode) {
        if (!refNode) return this.appendChild(newNode);
        this.children = this.children.filter(x => x !== newNode);
        const idx = this.children.indexOf(refNode);
        newNode.parentNode = this;
        if (idx >= 0) this.children.splice(idx, 0, newNode);
        else this.children.push(newNode);
        return newNode;
      },
      remove() {
        if (this.parentNode) {
          this.parentNode.children = this.parentNode.children.filter(x => x !== this);
          this.parentNode = null;
        }
      },
      closest() { return null; },
      contains() { return false; },
      querySelector(sel) {
        if (sel.includes('data-queued-prompts-host')) {
          return this.children.find(c => c.attributes.get('data-queued-prompts-host') === '1') || null;
        }
        return null;
      },
      querySelectorAll(sel) {
        if (sel === ':scope > [data-turn-card]') {
          return this.children.filter(c => c.attributes.has('data-turn-card'));
        }
        return [];
      },
      setAttribute(k, v) { this.attributes.set(k, String(v)); },
      getAttribute(k) { return this.attributes.get(k) ?? null; },
      hasAttribute(k) { return this.attributes.has(k); },
      removeAttribute(k) { this.attributes.delete(k); },
      focus() {},
      scrollTo() {},
    };
    if (id) domById.set(id, el);
    return el;
  };

  for (const id of [
    'wc-composer-input',
    'wc-composer-form',
    'wc-primary-viewport',
    'wc-prompt-queue-bar',
    'wc-queued-items-bar',
    'wc-subsessions-bar',
    'wc-banner',
    'wc-interaction-bar',
    'wc-composer-attachments',
    'wc-acp-status-bar',
    'wc-acp-model-effort-pill',
    'wc-jump-bottom-btn',
    'wc-stop-turn-btn',
    'wc-send-btn',
    'wc-send-urgent-btn',
    'wc-composer-attach-btn',
    'wc-perm-select',
    'wc-session-select',
    'wc-profile-select',
    'wc-agent-profile',
    'wc-tools-pane',
    'toast-box',
  ]) {
    createEl('div', id);
  }
  const tabPanel = createEl('div', 'tab-workspace-console');
  tabPanel.classList.add('hidden');
  domById.set('wc-composer-input', createEl('textarea', 'wc-composer-input'));

  const doc = {
    body: createEl('body'),
    documentElement: createEl('html'),
    activeElement: null,
    listeners: new Map(),
    getElementById(id) { return domById.get(id) || null; },
    createElement(tag) { return createEl(tag); },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    },
    async dispatchEvent(ev) {
      const list = this.listeners.get(ev.type) || [];
      for (const fn of list) await fn({ preventDefault() {}, stopPropagation() {}, ...ev });
    },
  };

  let deferredResolveA = null;
  const mockApi = {
    token: 'tok',
    setToken() {},
    getWorkspaces: async () => Object.values(store).map(s => s.ws),
    getNodes: async () => [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }],
    getOverview: async () => ({ status_breakdown: {} }),
    getDrafts: async () => [],
    getMigrations: async () => [],
    getWorkspaceResources: async () => null,
    getWorkspaceGovernance: async () => null,
    getWorkspaceRuntime: async wsId => ({
      workspace_id: wsId,
      workspace_status: store[wsId]?.ws?.status || 'IDLE',
      driver_mode: 'ACP_AGENT',
      sessions: [],
      executions: [],
    }),
    getWorkspaceSessionHistory: async () => ({ events: [] }),
    getWorkspaceDetail: async wsId => ({
      workspace: store[wsId].ws,
      items: store[wsId].items,
      tasks: [],
      linked_drafts: [],
      queued_turns: [...store[wsId].queued_turns],
    }),
    getWorkspaceQueuedTurns: async wsId => {
      apiCalls.push({ op: 'list', wsId });
      if (typeof opts.onListQueuedTurns === 'function') {
        return await opts.onListQueuedTurns(wsId);
      }
      return { workspace_id: wsId, queued_turns: [...store[wsId].queued_turns] };
    },
    submitWorkspaceTurn: async (wsId, payload) => {
      apiCalls.push({ op: 'submit', wsId, payload });
      if (typeof opts.onSubmitTurn === 'function') {
        return await opts.onSubmitTurn(wsId, payload);
      }
      if (opts.deferFirstTurn && wsId === 'WS-A' && !payload.queue_if_busy) {
        return await new Promise(res => { deferredResolveA = res; });
      }
      if (opts.deferWhenIdleWsA && wsId === 'WS-A' && store['WS-A'].ws.status === 'IDLE' && store['WS-A'].items.length === 0) {
        return await new Promise(res => { deferredResolveA = res; });
      }
      const wsRec = store[wsId];
      const busy = wsRec.items.some(i => i.status === 'RUNNING') || wsRec.queued_turns.length > 0;
      if (payload.queue_if_busy && busy) {
        const dup = payload.idempotency_key && wsRec.queued_turns.find(q => q.idempotency_key === payload.idempotency_key);
        if (dup) {
          return { workspace_id: wsId, task_id: '', item_id: '', session_key: payload.session_key || 'main', dispatched_action: 'QUEUED', epoch: 1, queued_turn: dup, queued_turns: [...wsRec.queued_turns] };
        }
        const qt = {
          queue_id: `QTN-${qSeq++}`,
          workspace_id: wsId,
          session_key: payload.session_key || 'main',
          agent_profile: payload.agent_profile || 'agy',
          permission_mode: payload.permission_mode || 'AUTO_IN_WORKSPACE',
          prompt: payload.prompt,
          attachments: payload.attachments || [],
          idempotency_key: payload.idempotency_key || null,
          urgent: Boolean(payload.urgent),
          sort_order: payload.urgent ? -10 : qSeq * 10,
          status: 'QUEUED',
          created_at: new Date().toISOString(),
          updated_at: new Date().toISOString(),
        };
        if (qt.urgent) wsRec.queued_turns.unshift(qt);
        else wsRec.queued_turns.push(qt);
        return {
          workspace_id: wsId,
          task_id: '',
          item_id: '',
          session_key: qt.session_key,
          dispatched_action: 'QUEUED',
          epoch: 1,
          queued_turn: qt,
          queued_turns: [...wsRec.queued_turns],
        };
      }
      return {
        workspace_id: wsId,
        task_id: 'TSK-1',
        item_id: 'ITM-NEW',
        session_key: payload.session_key || 'main',
        dispatched_action: 'DISPATCH_ITEM',
        epoch: 1,
        queued_turns: [...wsRec.queued_turns],
      };
    },
    deleteWorkspaceQueuedTurn: async (wsId, queueId) => {
      apiCalls.push({ op: 'delete', wsId, queueId });
      const wsRec = store[wsId];
      const idx = wsRec.queued_turns.findIndex(q => q.queue_id === queueId);
      assert.ok(idx >= 0, `expected queued item ${queueId}`);
      if (wsRec.queued_turns[idx].status === 'DISPATCHING') {
        const err = new Error('queued turn is DISPATCHING and cannot be withdrawn');
        err.status = 409;
        throw err;
      }
      const [removed] = wsRec.queued_turns.splice(idx, 1);
      return { workspace_id: wsId, deleted: true, queued_turn: removed, queued_turns: [...wsRec.queued_turns] };
    },
    promoteWorkspaceQueuedTurn: async (wsId, queueId, payload) => {
      apiCalls.push({ op: 'promote', wsId, queueId, payload });
      if (typeof opts.onPromote === 'function') {
        return await opts.onPromote(wsId, queueId, payload);
      }
      const wsRec = store[wsId];
      const idx = wsRec.queued_turns.findIndex(q => q.queue_id === queueId);
      assert.ok(idx >= 0, `expected queued item ${queueId}`);
      if (wsRec.queued_turns[idx].status === 'DISPATCHING') {
        const err = new Error('queued turn is DISPATCHING');
        err.status = 409;
        throw err;
      }
      const [item] = wsRec.queued_turns.splice(idx, 1);
      item.urgent = true;
      wsRec.queued_turns.unshift(item);
      const mode = payload?.delivery_mode || (payload?.interrupt_active ? 'INTERRUPT_ACTIVE' : 'PIN_ONLY');
      return {
        workspace_id: wsId,
        queue_id: queueId,
        action: mode === 'INTERRUPT_ACTIVE' ? 'PROMOTED_AND_INTERRUPTED' : 'PROMOTED',
        queued_turns: [...wsRec.queued_turns],
      };
    },
    postWorkspaceInput: async (wsId, payload) => {
      apiCalls.push({ op: 'input', wsId, payload });
      return { accepted: true, deduplicated: false, epoch: 1, created_item_ids: [] };
    },
    sendWorkspaceInput: async (wsId, payload) => {
      apiCalls.push({ op: 'input', wsId, payload });
      return { accepted: true, deduplicated: false, epoch: 1, created_item_ids: [] };
    },
    issueStreamTicket: async () => ({ ticket: 'tkt' }),
    buildStreamUrl: () => '/stream',
  };

  class MockEventSource {
    addEventListener() {}
    close() {}
  }

  const sandbox = {
    window: { scrollTo() {}, addEventListener() {}, location: { hash: '' } },
    document: doc,
    api: mockApi,
    initDraftsModule: () => ({}),
    Event: class Event { constructor(t) { this.type = t; } },
    history: { replaceState() {}, pushState() {} },
    TaskFlowApiClient: class MockClient {
      constructor() {
        Object.assign(this, mockApi);
      }
    },
    navigator: {},
    localStorage: { _m: new Map(), getItem(k) { return this._m.get(k) || null; }, setItem(k, v) { this._m.set(k, String(v)); }, removeItem(k) { this._m.delete(k); } },
    location: { hash: '' },
    EventSource: MockEventSource,
    toast: (msg, isErr) => toasts.push({ msg, isErr: Boolean(isErr) }),
    setTimeout,
    clearTimeout,
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => cb(),
    cancelAnimationFrame: () => {},
    FormData: class {},
    URL: { createObjectURL: () => 'blob:x', revokeObjectURL: () => {} },
    DOMParser: class { parseFromString() { return doc; } },
    fetch: async () => ({ ok: true, json: async () => ({}) }),
    console,
    setImmediate,
  };
  sandbox.globalThis = sandbox;
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.document = doc;
  vm.createContext(sandbox);
  vm.runInContext(loadAppSource(), sandbox, { filename: 'app.js' });

  async function clickAction(action, extra = {}) {
    const btn = createEl('button');
    btn.dataset = { action, ...extra };
    btn.closest = sel => (sel === '[data-action]' ? btn : null);
    await doc.dispatchEvent({ type: 'click', target: btn });
    await new Promise(r => setImmediate(r));
  }

  return {
    qt: sandbox.__qt,
    store,
    apiCalls,
    toasts,
    domById,
    clickAction,
    resolveDeferredA: val => deferredResolveA && deferredResolveA(val),
  };
}

test('Server queued turns survive workspace switch and render session-isolated bar + viewport', async () => {
  const { qt, store, domById } = createQueuedTurnsHarness();
  await qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  await qt.submitAcpWorkspaceTurn('主会话排队-1');
  await qt.submitAcpWorkspaceTurn('主会话排队-2');
  assert.equal(store['WS-A'].queued_turns.length, 2);

  // Add a sub-1 queued item on server
  store['WS-A'].queued_turns.push({
    queue_id: 'QTN-SUB1',
    workspace_id: 'WS-A',
    session_key: 'sub-1',
    agent_profile: 'agy',
    permission_mode: 'AUTO_IN_WORKSPACE',
    prompt: '子会话专属指令',
    attachments: [],
    urgent: false,
    status: 'QUEUED',
  });

  // Switch away to WS-B and back to WS-A
  await qt.openLiveConsole('WS-B', { sessionKey: 'main', channel: 'acp' });
  assert.equal(qt.state.liveConsole.queuedPrompts.length, 0);

  await qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });
  const barMain = domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(barMain.includes('主会话排队-1'));
  assert.ok(barMain.includes('主会话排队-2'));
  assert.ok(!barMain.includes('子会话专属指令'), 'sub-1 item must NOT leak into main bar');
  assert.ok(barMain.includes('置顶'));

  // Switching to sub-1 shows only sub-1 item
  await qt.openLiveConsole('WS-A', { sessionKey: 'sub-1', channel: 'acp' });
  const barSub = domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(barSub.includes('子会话专属指令'));
  assert.ok(!barSub.includes('主会话排队-1'));
});

test('Withdraw, cancel, promote, DISPATCHING 409 guard, and drainQueuedAcpPromptIfReady server bypass', async () => {
  const { qt, store, apiCalls, toasts, domById, clickAction } = createQueuedTurnsHarness({
    initialQueueA: [
      {
        queue_id: 'QTN-100',
        workspace_id: 'WS-A',
        session_key: 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '第一条',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
      {
        queue_id: 'QTN-200',
        workspace_id: 'WS-A',
        session_key: 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '第二条',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
    ],
  });
  await qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // Server-backed items must NOT be drained by frontend even if WS becomes idle
  store['WS-A'].ws.status = 'IDLE';
  store['WS-A'].items = [];
  qt.state.liveConsole.wsStatus = 'IDLE';
  qt.state.liveConsole.detail = { workspace: store['WS-A'].ws, items: [] };
  qt.state.liveConsole.turnStreaming = false;
  qt.drainQueuedAcpPromptIfReady();
  assert.equal(apiCalls.filter(c => c.op === 'submit').length, 0, 'frontend must NOT double-submit server-backed queueId items');

  // Promote QTN-200 without interrupting -> moves to front
  await clickAction('wc-promote-queue', { idx: '1', queueId: 'QTN-200' });
  assert.deepEqual(store['WS-A'].queued_turns.map(q => q.queue_id), ['QTN-200', 'QTN-100']);

  // Mark QTN-200 DISPATCHING on server before client knows -> clicking edit hits 409 and refuses to clobber input
  store['WS-A'].queued_turns[0].status = 'DISPATCHING';
  const inp = domById.get('wc-composer-input');
  inp.value = '用户当前草稿';
  await clickAction('wc-edit-queue', { idx: '0', queueId: 'QTN-200' });
  assert.equal(inp.value, '用户当前草稿', '409 DISPATCHING must never clobber composer input');
  assert.ok(toasts.some(t => t.isError && t.msg.includes('DISPATCHING')));

  // Edit QTN-100 succeeds -> deletes on server & restores text
  inp.value = '';
  await clickAction('wc-edit-queue', { idx: '1', queueId: 'QTN-100' });
  assert.equal(inp.value, '第一条');
  assert.deepEqual(store['WS-A'].queued_turns.map(q => q.queue_id), ['QTN-200']);
});

test('Rapid consecutive submit flushes pending wire item to WS-A even after switching to WS-B', async () => {
  const { qt, store, apiCalls, resolveDeferredA } = createQueuedTurnsHarness({
    deferWhenIdleWsA: true,
  });
  store['WS-A'].ws.status = 'IDLE';
  store['WS-A'].items = [];

  await qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });
  // Msg 1 starts in-flight HTTP call (deferred)
  const p1 = qt.submitAcpWorkspaceTurn('极速消息1');
  assert.equal(qt.state.liveConsole._sendingTurn, true);

  // Msg 2 submitted immediately while Msg 1 is in-flight
  await qt.submitAcpWorkspaceTurn('极速消息2');
  assert.equal(qt.state.liveConsole.queuedPrompts.length, 1);

  // User immediately switches to WS-B BEFORE Msg 1 HTTP resolves!
  await qt.openLiveConsole('WS-B', { sessionKey: 'main', channel: 'acp' });
  assert.equal(qt.state.liveConsole.wsId, 'WS-B');

  // Now Msg 1 HTTP resolves -> Msg 2 must flush to WS-A server queue in the background!
  store['WS-A'].items = [{ item_id: 'ITM-1', status: 'RUNNING', driver_mode: 'ACP_AGENT' }];
  resolveDeferredA({
    workspace_id: 'WS-A',
    task_id: 'TSK-1',
    item_id: 'ITM-1',
    session_key: 'main',
    dispatched_action: 'DISPATCH_ITEM',
    epoch: 1,
    queued_turns: [],
  });
  await p1;
  await new Promise(r => setTimeout(r, 30));

  const submitMsg2 = apiCalls.find(
    c => c.op === 'submit' && c.wsId === 'WS-A' && c.payload.prompt === '极速消息2'
  );
  assert.ok(submitMsg2, 'Msg 2 must be persisted to WS-A after switching to WS-B');
  assert.equal(submitMsg2.payload.queue_if_busy, true);
  assert.equal(store['WS-A'].queued_turns.length, 1);
  assert.equal(store['WS-A'].queued_turns[0].prompt, '极速消息2');
});

test('P1-11 & P1-14: drain guard skips _pendingWire & other session, wire urgent blocked, mid-POST withdraw deletes server row', async () => {
  let resolveSlowPost = null;
  let storeRef = null;
  const h = createQueuedTurnsHarness({
    onSubmitTurn: async (wsId, payload) => {
      if (payload.prompt === '在途撤回消息') {
        return await new Promise(res => {
          resolveSlowPost = () => {
            const qt = {
              queue_id: 'QTN-MID-CANCEL',
              workspace_id: wsId,
              session_key: 'main',
              agent_profile: 'agy',
              permission_mode: 'AUTO_IN_WORKSPACE',
              prompt: payload.prompt,
              attachments: [],
              idempotency_key: payload.idempotency_key,
              urgent: false,
              status: 'QUEUED',
            };
            storeRef[wsId].queued_turns.push(qt);
            res({
              workspace_id: wsId,
              task_id: '',
              item_id: '',
              session_key: 'main',
              dispatched_action: 'QUEUED',
              epoch: 1,
              queued_turn: qt,
              queued_turns: [...storeRef[wsId].queued_turns],
            });
          };
        });
      }
      return {
        workspace_id: wsId,
        task_id: 'TSK-1',
        item_id: 'ITM-DIRECT',
        session_key: 'main',
        dispatched_action: 'DISPATCH_ITEM',
        epoch: 1,
        queued_turns: [],
      };
    },
  });
  storeRef = h.store;

  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // 1. Start slow wire enqueue while busy
  const postPromise = h.qt.submitAcpWorkspaceTurn('在途撤回消息', { forceQueue: true });
  await new Promise(r => setImmediate(r));
  assert.equal(h.qt.state._pendingWireQueueByWs['WS-A'].length, 1);
  assert.equal(h.qt.state.liveConsole.queuedPrompts[0]._pendingWire, true);

  // Clicking send-queued-now on _pendingWire entry must block safely
  await h.clickAction('wc-send-queued-now', { idx: '0' });
  assert.ok(h.toasts.some(t => t.isError && t.msg.includes('同步至服务端')));

  // Simulate IDLE transiently while _pendingWire is in flight -> drainQueuedAcpPromptIfReady must NOT double-submit!
  h.store['WS-A'].ws.status = 'IDLE';
  h.store['WS-A'].items = [];
  h.qt.state.liveConsole.wsStatus = 'IDLE';
  h.qt.state.liveConsole.detail = { workspace: h.store['WS-A'].ws, items: [] };
  h.qt.state.liveConsole.turnStreaming = false;
  h.qt.drainQueuedAcpPromptIfReady();
  assert.equal(h.apiCalls.filter(c => c.op === 'submit').length, 1);

  // Other session head item must NOT drain in main session
  h.qt.state._pendingWireQueueByWs['WS-A'][0]._cancelled = false;
  const savedWire = h.qt.state._pendingWireQueueByWs['WS-A'];
  h.qt.state._pendingWireQueueByWs['WS-A'] = [];
  h.qt.state.liveConsole.queuedPrompts = [{ text: '属于sub1', sessionKey: 'sub-1' }];
  h.qt.drainQueuedAcpPromptIfReady();
  assert.equal(h.qt.state.liveConsole.queuedPrompts.length, 1);
  h.qt.state._pendingWireQueueByWs['WS-A'] = savedWire;
  h.qt.syncConsoleQueuedTurnsFromServer('WS-A', null);

  // 2. Withdraw mid-POST -> sets _cancelled=true; when server resolves QTN-MID-CANCEL, frontend deletes it
  await h.clickAction('wc-cancel-queue', { idx: '0' });
  assert.equal(savedWire[0]._cancelled, true);
  resolveSlowPost();
  await postPromise;
  await new Promise(r => setImmediate(r));
  assert.ok(
    h.apiCalls.some(c => c.op === 'delete' && c.queueId === 'QTN-MID-CANCEL'),
    'cancelled mid-POST wire item must issue DELETE once server returns queue_id'
  );
  assert.equal(h.store['WS-A'].queued_turns.length, 0);
});

test('P1-12, P1-13, P1-15, P1-16 & P2-8: stale queueId never falls back to idx, refresh seq/pending, sub-* bucket hydration & FAILED badge', async () => {
  const listResolvers = [];
  let listCount = 0;
  let promoteErr = true;
  const h = createQueuedTurnsHarness({
    onListQueuedTurns: async wsId => {
      listCount += 1;
      if (listCount <= 2) {
        return await new Promise(res => listResolvers.push(res));
      }
      return {
        workspace_id: wsId,
        queued_turns: [
          {
            queue_id: 'QTN-FRESH',
            workspace_id: wsId,
            session_key: 'sub-7',
            agent_profile: 'agy',
            permission_mode: 'AUTO_IN_WORKSPACE',
            prompt: '子会话Fresh排队项',
            status: 'FAILED',
            last_error: '400 invalid request',
            urgent: false,
          },
        ],
      };
    },
    onPromote: async () => {
      if (promoteErr) {
        promoteErr = false;
        const e = new Error('promote conflict');
        e.status = 409;
        throw e;
      }
      return { workspace_id: 'WS-A', queue_id: 'QTN-FRESH', action: 'PROMOTED', queued_turns: [] };
    },
    onSubmitTurn: async wsId => ({
      workspace_id: wsId,
      task_id: 'TSK-9',
      item_id: 'ITM-DIRECT-WIRE',
      session_key: 'main',
      dispatched_action: 'DISPATCH_ITEM',
      epoch: 3,
      queued_turns: [],
    }),
  });

  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // P1-13: Concurrent refresh queues pending re-run & discards stale seq
  const r1 = h.qt.refreshConsoleQueuedTurnsAsync('WS-A');
  const r2 = h.qt.refreshConsoleQueuedTurnsAsync('WS-A');
  assert.equal(listResolvers.length, 1);
  // Newer mutation sync bumps seq before r1 settles -> r1 stale result must be discarded!
  h.qt.syncConsoleQueuedTurnsFromServer('WS-A', [
    { queue_id: 'QTN-REAL', session_key: 'sub-7', prompt: '真实队列项', status: 'FAILED', last_error: '400 bad' },
  ]);
  listResolvers[0]({
    workspace_id: 'WS-A',
    queued_turns: [{ queue_id: 'QTN-STALE', session_key: 'main', prompt: '陈旧覆盖项', status: 'QUEUED' }],
  });
  await Promise.all([r1, r2]);
  await new Promise(r => setImmediate(r));
  // Pending re-run executed; resolve listResolvers[1]
  assert.equal(listResolvers.length, 2);
  listResolvers[1]({
    workspace_id: 'WS-A',
    queued_turns: [
      {
        queue_id: 'QTN-FRESH',
        session_key: 'sub-7',
        prompt: '子会话Fresh排队项',
        status: 'FAILED',
        last_error: '400 invalid request',
      },
    ],
  });
  await new Promise(r => setImmediate(r));

  // P1-15: sub-7 is hydrated into sessionKeys and protected from pruning even without items/linkedDraft
  assert.ok(h.qt.state.liveConsole.sessionKeys.includes('sub-7'));
  h.qt.pruneDestroyedEphemeralSubSessions(h.qt.state.liveConsole);
  assert.ok(h.qt.state.liveConsole.sessionKeys.includes('sub-7'));

  // Switch to sub-7 and verify P1-8 FAILED badge + tooltip + P1-12 no idx fallback
  await h.qt.openLiveConsole('WS-A', { sessionKey: 'sub-7', channel: 'acp' });
  h.store['WS-A'].queued_turns = [
    {
      queue_id: 'QTN-FRESH',
      workspace_id: 'WS-A',
      session_key: 'sub-7',
      prompt: '子会话Fresh排队项',
      status: 'FAILED',
      last_error: '400 invalid request',
    },
  ];
  h.qt.syncConsoleQueuedTurnsFromServer('WS-A', h.store['WS-A'].queued_turns);
  const barHtml = h.domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(barHtml.includes('派发失败'));
  assert.ok(barHtml.includes('重试置顶'));
  assert.ok(barHtml.includes('400 invalid request'));

  // P1-12: Stale queueId with valid idx=0 MUST return null rather than falling back to idx=0
  const staleRes = h.qt.resolveQueueTargetFromBtn(
    { dataset: { queueId: 'QTN-DOES-NOT-EXIST', idx: '0' } },
    h.qt.state.liveConsole
  );
  assert.equal(staleRes.item, null);
  assert.equal(staleRes.origIdx, -1);

  // P2-8: Failed wc-promote-queue triggers refresh; clicking edit on sub-7 while composer session != sub-7 does NOT clobber
  await h.clickAction('wc-promote-queue', { idx: '0', queueId: 'QTN-FRESH' });
  assert.ok(listCount >= 3, 'failed wc-promote-queue must refresh queue from server');

  const inp = h.domById.get('wc-composer-input');
  inp.value = 'main草稿保留';
  h.qt.state.liveConsole.sessionKey = 'main';
  await h.clickAction('wc-edit-queue', { idx: '0', queueId: 'QTN-FRESH' });
  assert.equal(inp.value, 'main草稿保留');

  // P1-16: Immediate dispatch on wire entry updates liveConsole epoch/activeItemId/wsStatus
  const wire = {
    idempotencyKey: 'qturn-direct-1',
    sessionKey: 'main',
    agentProfile: 'agy',
    permissionMode: 'AUTO_IN_WORKSPACE',
    urgent: false,
    text: '直接派发wire项',
    attachments: [],
    displayEntry: { text: '直接派发wire项', idempotencyKey: 'qturn-direct-1', _pendingWire: true, _localOnly: true },
  };
  h.qt.state._pendingWireQueueByWs['WS-A'] = [wire];
  await h.qt.postWireQueueEntryOnChain('WS-A', wire);
  assert.equal(h.qt.state.liveConsole.epoch, 3);
  assert.equal(h.qt.state.liveConsole.activeItemId, 'ITM-DIRECT-WIRE');
});

test('Mid-turn append keeps button labels, sends APPEND_ACTIVE without INTERRUPT, handles fallback, and renders/dedups appended USER_PROMPT', async () => {
  let promoteBehavior = 'append';
  let h;
  h = createQueuedTurnsHarness({
    initialQueueA: [
      {
        queue_id: 'QTN-APP-1',
        workspace_id: 'WS-A',
        session_key: 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '轮中追加第一条',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
      {
        queue_id: 'QTN-APP-2',
        workspace_id: 'WS-A',
        session_key: 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '降级置顶第二条',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
    ],
    onPromote: async (wsId, queueId, payload) => {
      const wsRec = h.store[wsId];
      const idx = wsRec.queued_turns.findIndex(q => q.queue_id === queueId);
      assert.ok(idx >= 0);
      assert.equal(payload?.delivery_mode, 'APPEND_ACTIVE');
      assert.equal(payload?.interrupt_active, undefined);
      if (promoteBehavior === 'append') {
        wsRec.queued_turns.splice(idx, 1);
        return {
          workspace_id: wsId,
          queue_id: queueId,
          action: 'PROMOTED_AND_APPENDED',
          queued_turns: [...wsRec.queued_turns],
        };
      }
      const [item] = wsRec.queued_turns.splice(idx, 1);
      item.urgent = true;
      wsRec.queued_turns.unshift(item);
      return {
        workspace_id: wsId,
        queue_id: queueId,
        action: 'PROMOTED_FALLBACK_QUEUED',
        fallback_reason: '当前会话正在等待审批或交互输入，已置顶待确认后优先执行',
        queued_turns: [...wsRec.queued_turns],
      };
    },
  });
  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // 1. Verify exact preserved button labels
  const barHtml = h.domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(barHtml.includes('立即提交'), 'queue row must keep 立即提交 label');
  assert.ok(barHtml.includes('⚡ 立即提交所选 (#1)'), 'header button must keep ⚡ 立即提交所选 label');
  assert.ok(!barHtml.includes('中断并插队'), 'must NOT introduce interrupt button copy');

  // 2. Clicking wc-send-queued-now -> PROMOTED_AND_APPENDED (zero INTERRUPT)
  await h.clickAction('wc-send-queued-now', { idx: '0', queueId: 'QTN-APP-1' });
  const promoteCalls = h.apiCalls.filter(c => c.op === 'promote');
  assert.equal(promoteCalls.length, 1);
  assert.equal(promoteCalls[0].payload.delivery_mode, 'APPEND_ACTIVE');
  assert.equal(h.store['WS-A'].queued_turns.length, 1);
  assert.ok(h.toasts.some(t => !t.isError && t.msg === '已追加到当前执行轮'));

  // 3. Clicking wc-send-selected-queue-now when agent falls back -> PROMOTED_FALLBACK_QUEUED preserves item & shows reason
  promoteBehavior = 'fallback';
  await h.clickAction('wc-send-selected-queue-now', {});
  assert.equal(h.apiCalls.filter(c => c.op === 'promote').length, 2);
  assert.equal(h.store['WS-A'].queued_turns.length, 1);
  assert.ok(h.toasts.some(t => !t.isError && t.msg.includes('等待审批或交互输入')));

  // 4. Local-only fallback (!queueId) while busy moves to front WITHOUT interrupting
  h.qt.state.liveConsole.queuedPrompts = [
    { text: '本地第一条', sessionKey: 'main' },
    { text: '本地第二条', sessionKey: 'main' },
  ];
  await h.clickAction('wc-send-queued-now', { idx: '1' });
  assert.equal(h.qt.state.liveConsole.queuedPrompts[0].text, '本地第二条');
  assert.ok(h.toasts.some(t => !t.isError && t.msg === '已置顶到队首，当前轮结束后将优先执行'));
  assert.equal(h.qt.state.liveConsole._urgentInterrupting, false);

  // 5. ingestSessionUpdate + renderAcpTurnCard for USER_PROMPT (appended: true) live SSE + fromHistory dedup
  const lc = h.qt.state.liveConsole;
  lc.activeItemId = 'ITM-A1';
  h.qt.ingestSessionUpdate(
    {
      seq: 10,
      turn_index: 3,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T09:00:00Z',
      payload: { prompt: '初始主指令' },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  h.qt.ingestSessionUpdate(
    {
      seq: 11,
      turn_index: 3,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T09:00:02Z',
      payload: {
        prompt: '补充追加细节',
        appended: true,
        attachments: [
          {
            rel_path: 'chat-attachments/t1/spec.png',
            filename: 'spec.png',
            mime_type: 'image/png',
            size_bytes: 2048,
          },
        ],
      },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  // Duplicate replay from history must NOT duplicate appended bubble or split turn slot
  h.qt.ingestSessionUpdate(
    {
      seq: 11,
      turn_index: 3,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T09:00:02Z',
      payload: {
        prompt: '补充追加细节',
        appended: true,
        attachments: [
          {
            rel_path: 'chat-attachments/t1/spec.png',
            filename: 'spec.png',
            mime_type: 'image/png',
            size_bytes: 2048,
          },
        ],
      },
    },
    { fromHistory: true, expectedWsId: 'WS-A', expectedLc: lc }
  );
  h.qt.ingestSessionUpdate(
    {
      seq: 12,
      turn_index: 3,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'AGENT_MESSAGE_CHUNK',
      timestamp: '2026-12-15T09:00:03Z',
      payload: { content: { text: '已结合追加需求完成处理。' } },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );

  const bucket = lc.turnsBySession.main;
  assert.deepEqual([...bucket.turnOrder], [3], 'appended prompt must stay in same turn_index slot');
  assert.equal(bucket.turns[3].userText, '初始主指令');
  assert.equal(bucket.turns[3].appendedPrompts.length, 1);

  const cardHtml = h.qt.renderAcpTurnCard(bucket.turns[3]);
  assert.ok(cardHtml.includes('初始主指令'));
  assert.ok(cardHtml.includes('补充追加细节'));
  assert.ok(cardHtml.includes('>追加<'));
  assert.ok(cardHtml.includes('data-action="wc-open-turn-att"'));
  assert.ok(!/<[a-z][^>]*\son[a-z]+\s*=/i.test(cardHtml), 'rendered turn card must remain strictly CSP-safe');
  assert.equal(h.apiCalls.filter(c => c.op === 'input').length, 0, 'append flow must never call INTERRUPT input');
});

test('Mid-turn append hardening: single-flight lock, ws-switch toast isolation, recall/slot-reuse cleanup, seq=0 dedup & sub-* queue sync', async () => {
  let resolveSlowPromote = null;
  let promoteCalls = [];
  let runtimeCalls = [];
  let h;
  h = createQueuedTurnsHarness({
    initialQueueA: [
      {
        queue_id: 'QTN-H1',
        workspace_id: 'WS-A',
        session_key: 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '单飞锁测试项',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
      {
        queue_id: 'QTN-H2',
        workspace_id: 'WS-A',
        session_key: 'sub-1',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: '子会话排队项',
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      },
    ],
    onPromote: async (wsId, queueId, payload) => {
      promoteCalls.push({ wsId, queueId, payload });
      if (queueId === 'QTN-H1') {
        return await new Promise(res => {
          resolveSlowPromote = res;
        });
      }
      const wsRec = h.store[wsId];
      const idx = wsRec.queued_turns.findIndex(q => q.queue_id === queueId);
      const [moved] = wsRec.queued_turns.splice(idx, 1);
      moved.urgent = true;
      wsRec.queued_turns.unshift(moved);
      const action = payload?.delivery_mode === 'PIN_ONLY' ? 'PROMOTED_AND_DISPATCHED' : 'PROMOTED';
      if (action === 'PROMOTED_AND_DISPATCHED') {
        wsRec.ws.status = 'ACTIVE';
      }
      return {
        workspace_id: wsId,
        queue_id: queueId,
        action,
        queued_turns: [...wsRec.queued_turns],
      };
    },
  });

  // Track getWorkspaceRuntime calls
  const origGetRuntime = h.qt.state ? null : null;
  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // 1. Single-flight lock on rapid double-click keeps exact T0 labels and prevents duplicate API calls
  const slowClickPromise = h.clickAction('wc-send-queued-now', { idx: '0', queueId: 'QTN-H1' });
  await new Promise(r => setImmediate(r));
  assert.ok(h.qt.state._promotingQueueByWs['WS-A'], '_promotingQueueByWs must be set while RPC is in flight');
  const lockedBarHtml = h.domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(lockedBarHtml.includes('立即提交') && !lockedBarHtml.includes('中断并提交中...'));
  assert.ok(lockedBarHtml.includes('data-action="wc-send-queued-now"'), 'row promote button stays present');
  assert.ok(lockedBarHtml.includes('disabled'), 'in-flight promote disables queue buttons');

  // Second click on same or another item in WS-A is ignored while in-flight
  await h.clickAction('wc-send-queued-now', { idx: '0', queueId: 'QTN-H1' });
  await h.clickAction('wc-promote-queue', { idx: '0', queueId: 'QTN-H1' });
  assert.equal(promoteCalls.length, 1, 'duplicate clicks must NOT issue second promote RPC');

  // Switch to WS-B before WS-A promote settles -> background success toast must NOT bleed onto WS-B!
  await h.qt.openLiveConsole('WS-B', { sessionKey: 'main', channel: 'acp' });
  h.toasts.length = 0;
  h.store['WS-A'].queued_turns.shift();
  resolveSlowPromote({
    workspace_id: 'WS-A',
    queue_id: 'QTN-H1',
    action: 'PROMOTED_AND_APPENDED',
    queued_turns: [...h.store['WS-A'].queued_turns],
  });
  await slowClickPromise;
  assert.equal(h.qt.state._promotingQueueByWs['WS-A'], undefined, 'in-flight lock must clear in finally');
  assert.equal(
    h.toasts.filter(t => !t.isError && t.msg.includes('已追加到当前执行轮')).length,
    0,
    'background WS-A promote success must NOT leak toast onto WS-B view'
  );

  // 2. wc-promote-queue sends explicit { delivery_mode: 'PIN_ONLY' } & syncs on PROMOTED_AND_DISPATCHED
  h.store['WS-A'].queued_turns = [
    {
      queue_id: 'QTN-PIN-1',
      workspace_id: 'WS-A',
      session_key: 'main',
      agent_profile: 'agy',
      permission_mode: 'AUTO_IN_WORKSPACE',
      prompt: '显式置顶派发',
      attachments: [],
      urgent: false,
      status: 'QUEUED',
    },
  ];
  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });
  h.store['WS-A'].ws.status = 'IDLE';
  await h.clickAction('wc-promote-queue', { idx: '0', queueId: 'QTN-PIN-1' });
  const pinCall = promoteCalls.find(c => c.queueId === 'QTN-PIN-1');
  assert.equal(pinCall?.payload?.delivery_mode, 'PIN_ONLY');
  assert.equal(pinCall?.payload?.interrupt_active, undefined);
  assert.equal(h.qt.state.liveConsole.wsStatus, 'ACTIVE');
  assert.equal(h.qt.state.liveConsole.driverMode, 'ACP_AGENT');

  // 3. Local-only !isBusy + 409 fallback never locks _urgentInterrupting
  h.store['WS-A'].ws.status = 'ACTIVE';
  h.store['WS-A'].items = [{ item_id: 'ITM-A1', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } }];
  h.qt.state.liveConsole.queuedPrompts = [{ text: '本地空闲竞争', sessionKey: 'main' }];
  await h.clickAction('wc-send-queued-now', { idx: '0' });
  assert.equal(h.qt.state.liveConsole._urgentInterrupting, false);

  // 4. seq === 0 same-second distinct text & attachment-only dedup + append_id + render sig + input history
  const lc = h.qt.state.liveConsole;
  lc.activeItemId = 'ITM-A1';
  h.qt.ingestSessionUpdate(
    {
      seq: 0,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:00Z',
      payload: { prompt: '主提示' },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  // Same-second appended text #1 (seq=0)
  h.qt.ingestSessionUpdate(
    {
      seq: 0,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:00Z',
      payload: { prompt: '同秒追加正文A', appended: true, append_id: 'AID-1' },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  // Duplicate replay by append_id (even with different seq) is deduped
  h.qt.ingestSessionUpdate(
    {
      seq: 99,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:00Z',
      payload: { prompt: '同秒追加正文A', appended: true, append_id: 'AID-1' },
    },
    { fromHistory: true, expectedWsId: 'WS-A', expectedLc: lc }
  );
  // Same-second attachment-only #2 and #3 (different rel_path, seq=0, empty prompt) must both survive
  h.qt.ingestSessionUpdate(
    {
      seq: 0,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:00Z',
      payload: {
        prompt: '',
        appended: true,
        attachments: [{ rel_path: 'chat-attachments/t5/img1.png', filename: 'img1.png', mime_type: 'image/png', size_bytes: 10 }],
      },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  h.qt.ingestSessionUpdate(
    {
      seq: 0,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:00Z',
      payload: {
        prompt: '',
        appended: true,
        attachments: [{ rel_path: 'chat-attachments/t5/img2.png', filename: 'img2.png', mime_type: 'image/png', size_bytes: 20 }],
      },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );

  const turn5 = lc.turnsBySession.main.turns[5];
  assert.equal(turn5.appendedPrompts.length, 3, 'seq=0 same-second text & attachment-only appends must not collide');
  turn5.completed = true;
  const sigBefore = h.qt.computeAcpTurnRenderSig(turn5, lc, h.store['WS-A'].ws, new Map());
  turn5.appendedPrompts[0].text = '同秒追加正文B';
  const sigAfter = h.qt.computeAcpTurnRenderSig(turn5, lc, h.store['WS-A'].ws, new Map());
  assert.notEqual(sigBefore, sigAfter, 'render sig must detect same-length appended text edits');
  turn5.completed = false;

  const seededHist = h.qt.getConsoleInputHistoryList('WS-A');
  assert.ok(seededHist.includes('主提示'));
  assert.ok(seededHist.includes('同秒追加正文B'));

  // 5. Recall restores base + appended text/attachments, blocks late SSE resurrection, and slot reuse clears old appendedPrompts
  await h.qt.recallActiveAcpTurn(5);
  const composerVal = h.domById.get('wc-composer-input').value;
  assert.ok(composerVal.includes('主提示') && composerVal.includes('同秒追加正文B'), `expected restored appended prompt in composer, got: ${composerVal}`);

  // Late SSE appended prompt arriving while turn 5 is recalled must NOT flip completed=false or turnStreaming=true
  h.qt.ingestSessionUpdate(
    {
      seq: 105,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A1',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:02Z',
      payload: { prompt: '迟到追加包', appended: true, append_id: 'AID-LATE' },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  assert.equal(turn5.completed, true);
  assert.equal(lc.turnStreaming, false);

  // Reused turn slot (same turn_index=5 with new item_id) must wipe old appendedPrompts
  h.qt.ingestSessionUpdate(
    {
      seq: 106,
      turn_index: 5,
      session_key: 'main',
      item_id: 'ITM-A2-NEW',
      kind: 'USER_PROMPT',
      timestamp: '2026-12-15T10:00:05Z',
      payload: { prompt: '重开第5轮主指令' },
    },
    { expectedWsId: 'WS-A', expectedLc: lc }
  );
  assert.equal(turn5.userText, '重开第5轮主指令');
  assert.equal((turn5.appendedPrompts || []).length, 0, 'reused turn slot must clear prior recalled appendedPrompts');

  // 6. scheduleSubSessionDetailRefresh syncs detail.queued_turns
  h.store['WS-A'].queued_turns = [
    {
      queue_id: 'QTN-SUB-NEW',
      workspace_id: 'WS-A',
      session_key: 'sub-1',
      agent_profile: 'agy',
      permission_mode: 'AUTO_IN_WORKSPACE',
      prompt: '子会话实时刷新同步',
      attachments: [],
      urgent: false,
      status: 'QUEUED',
    },
  ];
  h.qt.scheduleSubSessionDetailRefresh('WS-A');
  await new Promise(r => setTimeout(r, 420));
  assert.ok(
    (h.qt.state._serverQueuedTurnsByWs['WS-A'] || []).some(q => q.queueId === 'QTN-SUB-NEW'),
    'sub-session detail refresh must sync queued_turns'
  );
});

test('Direct composer submit while busy sends append_if_active=true (APPENDED_ACTIVE + QUEUED fallback) while forceQueue sends false', async () => {
  let nextMode = 'append';
  const submitted = [];
  const h = createQueuedTurnsHarness({
    onSubmitTurn: async (wsId, payload) => {
      submitted.push({ wsId, payload });
      if (payload.append_if_active && nextMode === 'append') {
        return {
          workspace_id: wsId,
          task_id: 'TSK-1',
          item_id: 'ITM-A1',
          session_key: payload.session_key || 'main',
          dispatched_action: 'APPENDED_ACTIVE',
          epoch: 1,
          queued_turns: [],
        };
      }
      if (payload.append_if_active && nextMode === 'fallback') {
        const qt = {
          queue_id: 'QTN-FB-1',
          workspace_id: wsId,
          session_key: payload.session_key || 'main',
          agent_profile: 'agy',
          permission_mode: 'AUTO_IN_WORKSPACE',
          prompt: payload.prompt,
          attachments: [],
          urgent: false,
          status: 'QUEUED',
        };
        return {
          workspace_id: wsId,
          task_id: '',
          item_id: '',
          session_key: qt.session_key,
          dispatched_action: 'QUEUED',
          epoch: 1,
          queued_turn: qt,
          queued_turns: [qt],
          fallback_reason: '当前会话正在等待审批或交互输入，已加入提交队列待确认后执行',
        };
      }
      const qt = {
        queue_id: 'QTN-FQ-1',
        workspace_id: wsId,
        session_key: payload.session_key || 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: payload.prompt,
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      };
      return {
        workspace_id: wsId,
        task_id: '',
        item_id: '',
        session_key: qt.session_key,
        dispatched_action: 'QUEUED',
        epoch: 1,
        queued_turn: qt,
        queued_turns: [qt],
      };
    },
  });
  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });

  // 1. Normal busy submit -> append_if_active=true -> APPENDED_ACTIVE
  await h.qt.submitAcpWorkspaceTurn('直接追加到运行轮');
  assert.equal(submitted.at(-1).payload.append_if_active, true);
  assert.equal(submitted.at(-1).payload.queue_if_busy, true);
  assert.ok(h.toasts.some(t => !t.isError && t.msg === '已自动追加到当前执行轮'));

  // 2. Fallback QUEUED surfaces fallback_reason toast
  nextMode = 'fallback';
  await h.qt.submitAcpWorkspaceTurn('降级入队消息');
  assert.equal(submitted.at(-1).payload.append_if_active, true);
  assert.ok(h.toasts.some(t => !t.isError && t.msg.includes('等待审批或交互输入')));

  // 3. forceQueue=true sends append_if_active=false
  await h.qt.submitAcpWorkspaceTurn('显式排下一轮', { forceQueue: true });
  assert.equal(submitted.at(-1).payload.append_if_active, false);
  assert.equal(submitted.at(-1).payload.queue_if_busy, true);
});

test('Transient SessionIdle data archive conflicts and silent QUEUED fallbacks recover without error card or toast', async () => {
  let attempt = 0;
  const h = createQueuedTurnsHarness({
    onSubmitTurn: async (wsId, payload) => {
      attempt += 1;
      if (attempt === 1) {
        const qt = {
          queue_id: 'QTN-SILENT-1',
          workspace_id: wsId,
          session_key: payload.session_key || 'main',
          agent_profile: 'agy',
          permission_mode: 'AUTO_IN_WORKSPACE',
          prompt: payload.prompt,
          attachments: [],
          urgent: false,
          status: 'QUEUED',
        };
        h.store[wsId].queued_turns = [qt];
        return {
          workspace_id: wsId,
          task_id: '',
          item_id: '',
          session_key: qt.session_key,
          dispatched_action: 'QUEUED',
          epoch: 1,
          queued_turn: qt,
          queued_turns: [qt],
        };
      }
      if (attempt === 2) {
        const err = new Error(
          'conflict: workspace WS-A is draining pending SessionIdle data archive'
        );
        err.status = 409;
        throw err;
      }
      const qt = {
        queue_id: 'QTN-SILENT-2',
        workspace_id: wsId,
        session_key: payload.session_key || 'main',
        agent_profile: 'agy',
        permission_mode: 'AUTO_IN_WORKSPACE',
        prompt: payload.prompt,
        attachments: [],
        urgent: false,
        status: 'QUEUED',
      };
      h.store[wsId].queued_turns = [qt];
      return {
        workspace_id: wsId,
        task_id: '',
        item_id: '',
        session_key: qt.session_key,
        dispatched_action: 'QUEUED',
        epoch: 1,
        queued_turn: qt,
        queued_turns: [qt],
      };
    },
  });

  await h.qt.openLiveConsole('WS-A', { sessionKey: 'main', channel: 'acp' });
  h.store['WS-A'].ws.status = 'IDLE';
  h.store['WS-A'].items = [];
  h.qt.state.liveConsole.wsStatus = 'IDLE';
  h.qt.state.liveConsole.detail = { workspace: h.store['WS-A'].ws, items: [] };
  h.qt.state.liveConsole.turnStreaming = false;

  // 1. Non-busy submit receiving QUEUED without fallback_reason emits zero toast & zero failed turn card
  await h.qt.submitAcpWorkspaceTurn('静默入队消息');
  assert.equal(h.toasts.length, 0);
  const bucket1 = h.qt.state.liveConsole.turnsBySession.main;
  assert.equal(
    bucket1.turnOrder.some(idx => bucket1.turns[idx]?.optimisticFailed),
    false
  );
  assert.equal(h.qt.state.liveConsole.queuedPrompts.length, 1);
  assert.equal(h.qt.state.liveConsole.queuedPrompts[0].queueId, 'QTN-SILENT-1');

  // 2. Non-busy submit hitting 409 draining pending SessionIdle data archive silently falls back to enqueue
  h.store['WS-A'].queued_turns = [];
  if (h.qt.state._serverQueuedTurnsByWs) h.qt.state._serverQueuedTurnsByWs['WS-A'] = [];
  h.qt.state.liveConsole.queuedPrompts = [];
  h.qt.state.liveConsole.wsStatus = 'IDLE';
  h.qt.state.liveConsole.detail = { workspace: h.store['WS-A'].ws, items: [], queued_turns: [] };
  h.qt.state.liveConsole.turnStreaming = false;
  await h.qt.submitAcpWorkspaceTurn('归档冲突自动恢复');
  assert.equal(h.toasts.length, 0);
  assert.equal(attempt, 3);
  const bucket2 = h.qt.state.liveConsole.turnsBySession.main;
  assert.equal(
    bucket2.turnOrder.some(
      idx =>
        bucket2.turns[idx]?.optimisticFailed ||
        String(bucket2.turns[idx]?.assistantText || '').includes('发送失败')
    ),
    false
  );
  assert.equal(h.qt.state.liveConsole.queuedPrompts.length, 1);
  assert.equal(h.qt.state.liveConsole.queuedPrompts[0].queueId, 'QTN-SILENT-2');
});
