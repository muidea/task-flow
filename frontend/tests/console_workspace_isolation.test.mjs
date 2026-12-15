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
;globalThis.__iso = {
  state,
  render,
  openLiveConsole,
  closeLiveConsole,
  connectConsoleSse,
  disconnectConsoleSse,
  loadSessionHistoryIntoConsole,
  ingestSessionUpdate,
  appendConsoleChunk,
  scheduleConsoleReconnect,
  renderConsoleOutput,
  switchConsoleSession,
  releaseWorkspaceHost,
  stopOccupyingOtherItemForAcp,
};`;
}

function createIsolationHarness() {
  const domById = new Map();
  const esInstances = [];
  const ticketRequests = [];
  const docListeners = new Map();
  const pendingTimeouts = new Map();
  let timerSeq = 1;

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
    'wc-acp-status-pill',
    'wc-sse-badge',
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
    'tab-workspace-console',
  ]) {
    createEl('div', id);
  }
  domById.set('wc-composer-input', createEl('textarea', 'wc-composer-input'));

  const doc = {
    body: createEl('body'),
    documentElement: createEl('html'),
    activeElement: null,
    getElementById(id) { return domById.get(id) || null; },
    createElement(tag) { return createEl(tag); },
    querySelector() { return null; },
    querySelectorAll() { return []; },
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
    async dispatchEvent(ev) {
      const list = docListeners.get(ev.type) || [];
      for (const fn of list) await fn({ preventDefault() {}, stopPropagation() {}, ...ev });
    },
  };

  class MockEventSource {
    constructor(url) {
      this.url = url;
      this.closed = false;
      this.listeners = new Map();
      this.onopen = null;
      this.onerror = null;
      esInstances.push(this);
    }
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    }
    emit(type, payload) {
      const ev = { data: JSON.stringify(payload) };
      for (const fn of this.listeners.get(type) || []) {
        fn(ev);
      }
    }
    close() {
      this.closed = true;
    }
  }

  let issueTicketImpl = async wsId => ({ ticket: `tkt-${wsId}-${ticketRequests.length}` });
  let detailImpl = async wsId => ({
    workspace: wsRecords[wsId],
    items: wsItems[wsId] || [],
    tasks: [],
    linked_drafts: [],
    queued_turns: [],
  });
  let runtimeImpl = async wsId => ({
    workspace_id: wsId,
    workspace_status: wsRecords[wsId]?.status || 'ACTIVE',
    driver_mode: 'ACP_AGENT',
    sessions: [{ session_key: 'main', agent_profile: 'agy', status: 'RUNNING', turn_count: 1 }],
    executions: [],
    recent_output_tail: [],
    latest_output_seq: 0,
  });
  let historyImpl = async wsId => ({ events: wsHistory[wsId] || [], meta: { turn_count: (wsHistory[wsId] || []).length } });
  let itemActionImpl = async () => ({});
  let migrateImpl = async () => ({});

  const wsRecords = {
    'WS-A': {
      workspace_id: 'WS-A',
      name: 'taskflow 软件开发',
      status: 'ACTIVE',
      version: 1,
      assigned_node_id: 'node-1',
      current_epoch: 1,
      active_item_id: 'ITM-A1',
    },
    'WS-B': {
      workspace_id: 'WS-B',
      name: 'thoughtflow 软件开发',
      status: 'ACTIVE',
      version: 1,
      assigned_node_id: 'node-1',
      current_epoch: 1,
      active_item_id: 'ITM-B1',
    },
  };
  const wsItems = {
    'WS-A': [{ item_id: 'ITM-A1', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } }],
    'WS-B': [{ item_id: 'ITM-B1', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } }],
  };
  const wsHistory = {
    'WS-A': [],
    'WS-B': [
      { seq: 1, workspace_id: 'WS-B', task_id: 'T-B', item_id: 'ITM-B1', session_key: 'main', turn_index: 28, kind: 'USER_PROMPT', payload: { prompt: '同意' }, timestamp: '2026-12-15T06:00:00Z' },
      { seq: 2, workspace_id: 'WS-B', task_id: 'T-B', item_id: 'ITM-B1', session_key: 'main', turn_index: 28, kind: 'AGENT_MESSAGE_CHUNK', payload: { text: 'thoughtflow 正常内容' }, timestamp: '2026-12-15T06:00:01Z' },
      { seq: 3, workspace_id: 'WS-B', task_id: 'T-B', item_id: 'ITM-B1', session_key: 'main', turn_index: 28, kind: 'TURN_COMPLETED', payload: {}, timestamp: '2026-12-15T06:00:02Z' },
    ],
  };

  const mockApi = {
    getWorkspaces: async () => ({ workspaces: Object.values(wsRecords) }),
    getNodes: async () => [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }],
    getOverview: async () => ({ status_breakdown: {} }),
    getDrafts: async () => ({ drafts: [] }),
    getMigrations: async () => [],
    getWorkspaceResources: async () => [],
    getWorkspaceGovernance: async () => null,
    getWorkspaceGitStatus: async () => ({}),
    getWorkspaceHarvestAudit: async () => ({}),
    getWorkspaceDetail: wsId => detailImpl(wsId),
    getWorkspaceRuntime: wsId => runtimeImpl(wsId),
    getWorkspaceSessionHistory: wsId => historyImpl(wsId),
    getWorkspaceQueuedTurns: async () => ({ queued_turns: [] }),
    postTaskItemAction: (itemId, body) => itemActionImpl(itemId, body),
    migrateWorkspace: (wsId, body) => migrateImpl(wsId, body),
    triggerDraft: async () => ({ dispatch_state: 'RUNNING' }),
    issueStreamTicket: wsId => {
      ticketRequests.push(wsId);
      return issueTicketImpl(wsId);
    },
    buildStreamUrl: (wsId, tkt) => `/api/v1/workspaces/${wsId}/stream?ticket=${tkt}`,
  };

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
    toast: () => {},
    setTimeout: (fn, ms) => {
      const id = timerSeq++;
      pendingTimeouts.set(id, { fn, ms });
      return id;
    },
    clearTimeout: id => { pendingTimeouts.delete(id); },
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => { cb(); return 0; },
    cancelAnimationFrame: () => {},
    FormData: class {},
    URLSearchParams,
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

  const iso = sandbox.__iso;
  iso.state.allWorkspaces = Object.values(wsRecords);
  iso.state.workspaces = Object.values(wsRecords);
  iso.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }];
  iso.state.nodesLoaded = true;

  function getViewportText() {
    const vp = domById.get('wc-primary-viewport');
    return vp.children.map(c => c.innerHTML || '').join('\n');
  }

  async function clickAction(action, extra = {}) {
    const btn = createEl('button');
    btn.dataset = { action, ...extra };
    btn.closest = sel => (sel === '[data-action]' ? btn : null);
    await doc.dispatchEvent({ type: 'click', target: btn });
    await new Promise(r => setImmediate(r));
  }

  return {
    iso,
    domById,
    esInstances,
    ticketRequests,
    pendingTimeouts,
    wsHistory,
    wsRecords,
    clickAction,
    setIssueTicketImpl: fn => { issueTicketImpl = fn; },
    setDetailImpl: fn => { detailImpl = fn; },
    setHistoryImpl: fn => { historyImpl = fn; },
    setItemActionImpl: fn => { itemActionImpl = fn; },
    setMigrateImpl: fn => { migrateImpl = fn; },
    getViewportText,
  };
}

test('Concurrent connectConsoleSse + stale WS-A events cannot bleed Turn #247 into WS-B', async () => {
  const h = createIsolationHarness();
  const deferredTicketsA = [];
  h.setIssueTicketImpl(wsId => {
    if (wsId === 'WS-A') {
      return new Promise(res => deferredTicketsA.push(res));
    }
    return Promise.resolve({ ticket: `tkt-${wsId}` });
  });

  const openAP = h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  await new Promise(r => setImmediate(r));
  assert.equal(deferredTicketsA.length, 1);

  // Resolve the first ticket so esA1 actually opens
  deferredTicketsA[0]({ ticket: 'tkt-A-1' });
  await openAP;
  const esA1 = h.esInstances.find(es => es.url.includes('/workspaces/WS-A/'));
  assert.ok(esA1 && !esA1.closed, 'esA1 should be open initially for WS-A');

  // Trigger a competing connectConsoleSse whose ticket stays in flight across WS-B switch
  const secondConnP = h.iso.connectConsoleSse();
  await new Promise(r => setImmediate(r));
  assert.equal(deferredTicketsA.length, 2);

  await h.iso.openLiveConsole('WS-B', { channel: 'acp' });

  // Now resolve the stale second ticket from WS-A
  deferredTicketsA[1]({ ticket: 'tkt-A-2' });
  await secondConnP;
  await new Promise(r => setImmediate(r));

  const openSources = h.esInstances.filter(es => !es.closed);
  assert.equal(openSources.length, 1, 'strictly one EventSource for WS-B must remain open');
  assert.ok(openSources[0].url.includes('/workspaces/WS-B/'), 'active EventSource must belong to WS-B');
  assert.equal(h.esInstances.filter(es => es.url.includes('/workspaces/WS-A/')).length, 1, 'stale in-flight WS-A ticket must not instantiate a zombie EventSource after switch');

  // Inject all 7 event kinds from stale closed esA1 (simulating buffered browser callbacks after close)
  assert.equal(esA1.closed, true, 'esA1 must be closed after switching to WS-B');

  esA1.emit('session_update', {
    update: {
      seq: 200,
      workspace_id: 'WS-A',
      task_id: 'T-A',
      item_id: 'ITM-A1',
      session_key: 'main',
      turn_index: 247,
      kind: 'AGENT_THOUGHT_CHUNK',
      payload: { text: '正在等待智能体响应（来自WS-A Turn 247）' },
      timestamp: '2026-12-15T06:01:00Z',
    },
  });
  esA1.emit('output', {
    chunk: { seq: 500, workspace_id: 'WS-A', channel: 'STDOUT', text: 'stale-output-from-A' },
  });
  esA1.emit('state_changed', {
    workspace_id: 'WS-A',
    epoch: 99,
    workspace_status: 'BLOCKED',
    active_item_id: 'ITM-LEAK',
    item_status: 'FAILED',
  });
  esA1.emit('awaiting_input', {
    workspace_id: 'WS-A',
    interaction: { interaction_id: 'INT-LEAK', workspace_id: 'WS-A', prompt_text: 'leak' },
  });
  esA1.emit('proposed_items', {
    workspace_id: 'WS-A',
    interaction: { interaction_id: 'PROP-LEAK', workspace_id: 'WS-A', prompt_text: 'leak' },
  });
  esA1.emit('system_event', {
    seq: 501,
    workspace_id: 'WS-A',
    message: 'sys-leak-A',
  });
  esA1.onerror();

  h.iso.renderConsoleOutput();
  const vp = h.getViewportText();
  assert.ok(!vp.includes('247'), 'Turn #247 from WS-A must never appear inside WS-B viewport');
  assert.ok(!vp.includes('来自WS-A'), 'WS-A thought content must not appear in WS-B');
  assert.equal(h.iso.state.liveConsole.turnsBySession.main.turns[247], undefined);
  assert.equal(h.iso.state.liveConsole.wsStatus, 'ACTIVE', 'WS-B status must not be clobbered by WS-A state_changed');
  assert.equal(h.iso.state.liveConsole.epoch, 1, 'WS-B epoch must not be clobbered by WS-A');
  assert.equal(h.iso.state.liveConsole.pendingInteraction, null);
  assert.equal(h.iso.state.liveConsole.chunks.length, 0);
  assert.equal(h.iso.state.liveConsole.sse, openSources[0], 'stale esA1.onerror must not clear WS-B EventSource');

  // Verify WS-B's own SSE still works cleanly
  openSources[0].emit('session_update', {
    update: {
      seq: 4,
      workspace_id: 'WS-B',
      task_id: 'T-B',
      item_id: 'ITM-B1',
      session_key: 'main',
      turn_index: 29,
      kind: 'AGENT_MESSAGE_CHUNK',
      payload: { text: 'WS-B 新轮回复' },
      timestamp: '2026-12-15T06:02:00Z',
    },
  });
  h.iso.renderConsoleOutput();
  assert.ok(h.getViewportText().includes('WS-B 新轮回复'));
});

test('ingestSessionUpdate and appendConsoleChunk drop mismatched workspace_id payloads on active stream', async () => {
  const h = createIsolationHarness();
  await h.iso.openLiveConsole('WS-B', { channel: 'acp' });

  const esB = h.esInstances.find(es => !es.closed && es.url.includes('/workspaces/WS-B/'));
  assert.ok(esB);

  esB.emit('session_update', {
    update: {
      seq: 10,
      workspace_id: 'WS-A',
      task_id: 'T-A',
      item_id: 'ITM-A1',
      session_key: 'main',
      turn_index: 247,
      kind: 'USER_PROMPT',
      payload: { prompt: 'wrong-workspace-prompt' },
      timestamp: '2026-12-15T06:03:00Z',
    },
  });
  esB.emit('output', {
    chunk: { seq: 11, workspace_id: 'WS-A', channel: 'STDOUT', text: 'wrong-workspace-chunk' },
  });

  h.iso.renderConsoleOutput();
  assert.equal(h.iso.state.liveConsole.turnsBySession.main.turns[247], undefined);
  assert.equal(h.iso.state.liveConsole.chunks.length, 0);
  assert.ok(!h.getViewportText().includes('wrong-workspace-prompt'));
});

test('Rapid WS-A -> WS-B -> WS-A rejects stale WS-A openLiveConsole & loadSessionHistoryIntoConsole writes', async () => {
  const h = createIsolationHarness();
  let resolveStaleHistA = null;
  let histCalls = 0;

  h.setHistoryImpl(wsId => {
    if (wsId === 'WS-A') {
      histCalls += 1;
      if (histCalls === 1) {
        return new Promise(res => { resolveStaleHistA = res; });
      }
      return Promise.resolve({
        events: [
          { seq: 10, workspace_id: 'WS-A', task_id: 'T-A', item_id: 'ITM-A1', session_key: 'main', turn_index: 2, kind: 'USER_PROMPT', payload: { prompt: 'fresh-A-prompt' }, timestamp: '2026-12-15T06:05:00Z' },
        ],
        meta: { turn_count: 2 },
      });
    }
    return Promise.resolve({ events: h.wsHistory[wsId] || [], meta: { turn_count: 1 } });
  });

  const staleOpenA = h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  await h.iso.openLiveConsole('WS-B', { channel: 'acp' });
  await h.iso.openLiveConsole('WS-A', { channel: 'acp' });

  // Now stale WS-A #1 history resolves AFTER WS-A #2 already became active
  resolveStaleHistA({
    events: [
      { seq: 1, workspace_id: 'WS-A', task_id: 'T-A', item_id: 'ITM-A1', session_key: 'main', turn_index: 1, kind: 'USER_PROMPT', payload: { prompt: 'stale-A-prompt' }, timestamp: '2026-12-15T06:04:00Z' },
    ],
    meta: { turn_count: 1 },
  });
  await staleOpenA;
  await new Promise(r => setImmediate(r));

  h.iso.renderConsoleOutput();
  const vp = h.getViewportText();
  assert.ok(vp.includes('fresh-A-prompt'));
  assert.ok(!vp.includes('stale-A-prompt'), 'stale lc instance must NOT mutate reopened WS-A console');
  assert.equal(h.esInstances.filter(es => !es.closed).length, 1);
});

test('openLiveConsole blocks premature render() SSE connection while _opening is true', async () => {
  const h = createIsolationHarness();
  let resolveDetail = null;
  h.setDetailImpl(wsId => {
    if (wsId === 'WS-A') {
      return new Promise(res => {
        resolveDetail = () => res({
          workspace: h.wsRecords['WS-A'],
          items: [{ item_id: 'ITM-A1', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } }],
          tasks: [],
          linked_drafts: [],
          queued_turns: [],
        });
      });
    }
    return Promise.resolve({ workspace: h.wsRecords[wsId], items: [], tasks: [], linked_drafts: [], queued_turns: [] });
  });

  const openP = h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  assert.equal(h.iso.state.liveConsole._opening, true);

  // Trigger render() mid-flight (simulating periodic refreshData completion during open)
  h.iso.render();
  await Promise.resolve();
  assert.equal(h.ticketRequests.length, 0, 'render() must NOT race connectConsoleSse while _opening=true');

  resolveDetail();
  await openP;
  assert.equal(h.iso.state.liveConsole._opening, false);
  assert.equal(h.ticketRequests.length, 1);
  assert.equal(h.esInstances.filter(es => !es.closed).length, 1);
});

test('openLiveConsole immediately hydrates queuedPrompts from _serverQueuedTurnsByWs & _pendingWireQueueByWs', async () => {
  const h = createIsolationHarness();
  h.iso.state._serverQueuedTurnsByWs['WS-A'] = [{ queueId: 'QTN-1', sessionKey: 'main', text: '服务端持久化排队项', attachments: [], status: 'QUEUED' }];
  h.iso.state._pendingWireQueueByWs['WS-A'] = [{ idempotencyKey: 'k2', displayEntry: '在途待传项' }];

  const openP = h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  assert.equal(h.iso.state.liveConsole.queuedPrompts.length, 2);
  assert.equal(h.iso.state.liveConsole.queuedPrompts[0].queueId, 'QTN-1');
  await openP;
});

test('Superseded connectConsoleSse settling first on same workspace preserves _sseConnecting until latest ticket finishes', async () => {
  const h = createIsolationHarness();
  await h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  const initialTicketCount = h.ticketRequests.length;

  const pending = [];
  h.setIssueTicketImpl(() => new Promise((res, rej) => pending.push({ res, rej })));

  const firstP = h.iso.connectConsoleSse();
  await new Promise(r => setImmediate(r));
  assert.equal(pending.length, 1);
  assert.equal(h.iso.state.liveConsole._sseConnecting, true);

  const secondP = h.iso.connectConsoleSse();
  await new Promise(r => setImmediate(r));
  assert.equal(pending.length, 2);
  assert.equal(h.iso.state.liveConsole._sseConnecting, true);

  // Superseded first ticket resolves first; _sseConnecting must remain true and render() must NOT trigger a 3rd ticket.
  pending[0].res({ ticket: 'tkt-stale-1' });
  await firstP;
  await new Promise(r => setImmediate(r));
  assert.equal(h.iso.state.liveConsole._sseConnecting, true);
  h.iso.render();
  await Promise.resolve();
  assert.equal(h.ticketRequests.length, initialTicketCount + 2);

  // Superseded retry rejecting later would similarly not clear _sseConnecting; here resolving latest opens single EventSource.
  pending[1].res({ ticket: 'tkt-fresh-2' });
  await secondP;
  assert.equal(h.iso.state.liveConsole._sseConnecting, false);
  const openSources = h.esInstances.filter(es => !es.closed);
  assert.equal(openSources.length, 1);
  assert.ok(openSources[0].url.includes('tkt-fresh-2'));
});

test('P1-17 & P2-9: cross-workspace guards on async console actions and closeLiveConsole timer cleanup', async () => {
  const h = createIsolationHarness();
  await h.iso.openLiveConsole('WS-A', { channel: 'acp' });

  // P2-9: closeLiveConsole clears _jumpBottomFallbackTimer and resets _opening
  const fallbackTimerId = h.iso.state.liveConsole._jumpBottomFallbackTimer = setTimeout(() => {}, 10000);
  h.iso.state.liveConsole._opening = true;
  h.iso.closeLiveConsole();
  assert.equal(h.iso.state.liveConsole._jumpBottomFallbackTimer, null);
  assert.equal(h.iso.state.liveConsole._opening, false);
  assert.equal(h.pendingTimeouts.has(fallbackTimerId), false);

  // Re-open WS-A and capture liveConsole reference
  await h.iso.openLiveConsole('WS-A', { channel: 'acp' });

  // 1. In-flight wc-start-queued-item across WS-A -> WS-B switch
  let resolveItemAct = null;
  h.setItemActionImpl(() => new Promise(res => { resolveItemAct = res; }));
  const startP = h.clickAction('wc-start-queued-item', { itemId: 'ITM-A-Q', itemStatus: 'PENDING' });
  await new Promise(r => setImmediate(r));
  await h.iso.openLiveConsole('WS-B', { channel: 'acp' });
  const wsBRef = h.iso.state.liveConsole;
  resolveItemAct({});
  await startP;
  assert.equal(h.iso.state.liveConsole, wsBRef);
  assert.equal(h.iso.state.liveConsole.wsId, 'WS-B');

  // 2. In-flight releaseWorkspaceHost across WS-B -> WS-A switch
  let resolveMigrate = null;
  h.setMigrateImpl(() => new Promise(res => { resolveMigrate = res; }));
  const relP = h.iso.releaseWorkspaceHost();
  await new Promise(r => setImmediate(r));
  await h.iso.openLiveConsole('WS-A', { channel: 'acp' });
  resolveMigrate({});
  await relP;
  assert.equal(h.iso.state.liveConsole.wsId, 'WS-A');
  assert.equal(h.iso.state.liveConsole.channel, 'acp');

  // 3. In-flight stopOccupyingOtherItemForAcp across WS-A -> WS-B switch
  let resolveStop = null;
  h.setItemActionImpl(() => new Promise(res => { resolveStop = res; }));
  const stopP = h.iso.stopOccupyingOtherItemForAcp('ITM-PTY-A', { switchChannel: true });
  await new Promise(r => setImmediate(r));
  await h.iso.openLiveConsole('WS-B', { channel: 'pty' });
  resolveStop({});
  await stopP;
  assert.equal(h.iso.state.liveConsole.wsId, 'WS-B');
  assert.equal(h.iso.state.liveConsole.channel, 'pty');

  // 4. In-flight wc-switch-running-session across WS-B -> WS-A switch
  let resolveHist = null;
  h.setHistoryImpl(() => new Promise(res => { resolveHist = res; }));
  const swBtnP = h.clickAction('wc-switch-running-session', { session: 'sub-9' });
  await new Promise(r => setImmediate(r));
  h.setHistoryImpl(async () => ({ events: [], meta: { turn_count: 0 } }));
  await h.iso.openLiveConsole('WS-A', { channel: 'acp', sessionKey: 'main' });
  resolveHist({ events: [], meta: { turn_count: 1 } });
  await swBtnP;
  assert.equal(h.iso.state.liveConsole.wsId, 'WS-A');
  assert.equal(h.iso.state.liveConsole.sessionKey, 'main');
});
