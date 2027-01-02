import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import test from 'node:test';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

function loadAppHooks() {
  const raw = fs
    .readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8')
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .replace(/\bbootstrap\(\);?\s*$/, '');
  return `${raw}
;globalThis.__sr = {
  state,
  api,
  collectWorkspaceSubSessions,
  isDestroyedEphemeralSubSession,
  pruneDestroyedEphemeralSubSessions,
  renderConsoleSubSessionsBar,
  renderWorkspaceConsoleControls,
  ingestSessionUpdate,
  switchConsoleSession,
  deriveAcpExecutionStatus,
  scheduleSubSessionDetailRefresh,
  scheduleConsoleDetailRefresh,
  applyFetchedConsoleState,
  connectConsoleSse,
  syncWorkspaceConsoleHeaderMeta,
  renderAcpStatusIndicators,
};`;
}

function createEl(tag = 'div', id = '', domById = null, toasts = null) {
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
      this._lastRenderedHtml = this._innerHTML;
    },
    _lastRenderedHtml: '',
    disabled: false,
    title: '',
    options: [],
    selectedIndex: 0,
    style: {},
    dataset: {},
    scrollTop: 0,
    scrollHeight: 400,
    clientHeight: 200,
    children: [],
    parentNode: null,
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
    listeners: new Map(),
    attributes: new Map(),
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
    appendChild(c) {
      if (c.parentNode && c.parentNode !== this) {
        c.parentNode.children = c.parentNode.children.filter(x => x !== c);
      }
      c.parentNode = this;
      this.children.push(c);
      if (this.id === 'toast-box' && toasts) {
        toasts.push(String(c.textContent || ''));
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
    querySelector() { return null; },
    querySelectorAll() { return []; },
    setAttribute(k, v) { this.attributes.set(k, String(v)); },
    getAttribute(k) { return this.attributes.get(k) ?? null; },
    hasAttribute(k) { return this.attributes.has(k); },
    removeAttribute(k) { this.attributes.delete(k); },
    focus() {},
    scrollTo() {},
  };
  if (id && domById) domById.set(id, el);
  return el;
}

function createHarness(opts = {}) {
  const domById = new Map();
  const toasts = [];
  for (const id of [
    'wc-subsessions-bar',
    'wc-session-select',
    'wc-profile-select',
    'wc-perm-select',
    'wc-channel-pill',
    'wc-acp-controls',
    'wc-pty-controls',
    'wc-acp-status-pill',
    'wc-acp-status-bar',
    'wc-acp-model-effort-pill',
    'wc-stop-turn-btn',
    'wc-primary-viewport',
    'wc-review-barrier-bar',
    'wc-queued-items-bar',
    'wc-banner',
    'wc-interaction-bar',
    'wc-composer-input',
    'wc-send-btn',
    'wc-ws-goal',
    'wc-ws-meta',
    'toast-box',
  ]) {
    createEl('div', id, domById, toasts);
  }
  const eventSources = [];
  class FakeEventSource {
    constructor(url) {
      this.url = url;
      this.listeners = new Map();
      this.closed = false;
      eventSources.push(this);
    }
    addEventListener(type, fn) {
      if (!this.listeners.has(type)) this.listeners.set(type, []);
      this.listeners.get(type).push(fn);
    }
    emit(type, data) {
      const fns = this.listeners.get(type) || [];
      for (const fn of fns) fn({ data: JSON.stringify(data) });
    }
    close() {
      this.closed = true;
    }
  }

  const doc = {
    body: createEl('body', '', domById, toasts),
    documentElement: createEl('html', '', domById, toasts),
    activeElement: null,
    getElementById: id => domById.get(id) || null,
    createElement: tag => createEl(tag, '', domById, toasts),
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener() {},
  };

  let detailFetches = 0;
  let runtimeFetches = 0;
  const mockStore = opts.store || {};

  const sandbox = {
    console,
    setTimeout,
    clearTimeout,
    setInterval: (fn, ms) => {
      const id = setInterval(fn, ms);
      id?.unref?.();
      return id;
    },
    clearInterval,
    requestAnimationFrame: fn => setTimeout(() => fn(Date.now()), 0),
    cancelAnimationFrame: id => clearTimeout(id),
    Date,
    Math,
    JSON,
    URL,
    URLSearchParams,
    Map,
    Set,
    Array,
    Object,
    String,
    Number,
    Boolean,
    RegExp,
    Error,
    Promise,
    performance: { now: () => Date.now() },
    localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    location: { hash: '', origin: 'http://127.0.0.1:19080', pathname: '/', search: '' },
    history: { replaceState() {}, pushState() {} },
    navigator: { clipboard: { writeText: async () => {} } },
    EventSource: FakeEventSource,
    document: doc,
    window: null,
    addEventListener() {},
    removeEventListener() {},
    matchMedia: () => ({ matches: false, addEventListener() {}, removeEventListener() {} }),
    getComputedStyle: () => ({}),
    requestResizeFrame: null,
    setImmediate,
    clearImmediate,
    AbortController,
    TextEncoder,
    TextDecoder,
    api: null,
    TaskFlowApiClient: class TaskFlowApiClient {
      constructor() {
        Object.assign(this, {
          token: 'tok',
          setToken() {},
          issueStreamTicket: async () => ({ ticket: 'tkt-1' }),
          buildStreamUrl: (wsId, ticket) => `http://127.0.0.1:19080/api/v1/workspaces/${wsId}/stream?ticket=${ticket}`,
          getWorkspaceDetail: async wsId => {
            detailFetches += 1;
            return mockStore[wsId]?.detail || null;
          },
          getWorkspaceRuntime: async wsId => {
            runtimeFetches += 1;
            return mockStore[wsId]?.snap || null;
          },
          getWorkspaceGovernance: async () => null,
          getWorkspaceHarvestAudit: async () => null,
          getWorkspaceSessionHistory: async () => ({ events: [] }),
          getWorkspaceProfileOptions: async () => null,
          getWorkspaces: async () => [],
          getNodes: async () => [],
          getOverview: async () => ({ status_breakdown: {} }),
        });
      }
    },
    initDraftsModule: () => ({
      refreshDraftsBadge() {},
      renderDrafts() {},
      bindEvents() {},
    }),
    draftsMod: null,
    fetch: async () => ({ ok: true, json: async () => ({}) }),
  };
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(loadAppHooks(), sandbox);
  const sr = sandbox.__sr;
  sr.state.workspaces = Object.values(mockStore).map(s => s.detail?.workspace).filter(Boolean);
  return {
    sr,
    domById,
    toasts,
    eventSources,
    getDetailFetches: () => detailFetches,
    getRuntimeFetches: () => runtimeFetches,
  };
}

test('screenshot pasted-1798855011963: completed managed subsession under active auto-review shows reviewing, never 已回收 or 已结束', () => {
  const wsId = 'WS-20261220-7F7F93';
  const detail = {
    workspace: {
      workspace_id: wsId,
      name: 'magicPlatform平台功能开发和维护',
      status: 'ACTIVE',
      version: 532,
      current_epoch: 1,
      assigned_node_id: 'desktop-algmm1r-wsl-3628d8',
      context_revision: 532,
      head_commit_sha: '83ad2a0d00000000000000000000000000000000',
    },
    items: [
      {
        item_id: 'ITM-BAA2E987',
        name: 'Layer 1 - CAS signed login_ctx (Slice A)',
        status: 'COMPLETED',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'sub-d33c9459', agent_profile: 'agy', model: 'Orchestrator (Neon)' },
        updated_at: '2027-01-02T01:54:51Z',
      },
      {
        item_id: 'ITM-2EC3DAA7',
        name: 'auto review',
        status: 'RUNNING',
        exec_type: 'ACP_REVIEW',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'review-RCY-EA9A75F1E542', agent_profile: 'agy' },
        updated_at: '2027-01-02T01:55:10Z',
      },
    ],
    linked_drafts: [],
    dispatched_drafts_by_item: {},
    managed_subsessions: [
      {
        subsession_id: 'SUB-D33C9459',
        session_key: 'sub-d33c9459',
        title: 'Layer 1 - CAS signed login_ctx (Slice A)',
        item_id: 'ITM-BAA2E987',
        status: 'RUNNING',
        review_decision: null,
        focus_repos: ['magiccas'],
      },
    ],
    active_review_cycle: {
      cycle_id: 'RCY-EA9A75F1E542',
      workspace_id: wsId,
      source_item_id: 'ITM-BAA2E987',
      source_session_key: 'sub-d33c9459',
      current_review_item_id: 'ITM-2EC3DAA7',
      current_review_session_key: 'review-RCY-EA9A75F1E542',
      status: 'REVIEWING',
      barrier_released: false,
    },
  };
  const h = createHarness({ store: { [wsId]: { detail, snap: { workspace_id: wsId, workspace_status: 'ACTIVE', sessions: [] } } } });
  Object.assign(h.sr.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    channel: 'acp',
    interactive: true,
    sessionKey: 'sub-d33c9459',
    sessionKeys: ['main', 'sub-d33c9459'],
    detail,
    snapshot: { workspace_id: wsId, workspace_status: 'ACTIVE', sessions: [] },
    turnsBySession: { 'sub-d33c9459': { turnOrder: [1], turns: { 1: { completed: true } }, closed: true } },
  });

  const rows = h.sr.collectWorkspaceSubSessions();
  const subRow = rows.find(r => r.sessionKey === 'sub-d33c9459');
  assert.ok(subRow, 'sub-d33c9459 must remain visible in active subsession list');
  assert.equal(subRow.stateCode, 'reviewing');

  h.sr.renderConsoleSubSessionsBar();
  const barHtml = h.domById.get('wc-subsessions-bar').innerHTML;
  assert.match(barHtml, /1 评审中/);
  assert.match(barHtml, /只读评审中/);
  assert.doesNotMatch(barHtml, /1 已回收/);
  assert.doesNotMatch(barHtml, /全部历史子会话均已回收/);

  h.sr.renderWorkspaceConsoleControls();
  const selHtml = h.domById.get('wc-session-select').innerHTML;
  assert.match(selHtml, /sub-d33c9459 \(1 轮 · 评审中\)/);
  assert.doesNotMatch(selHtml, /已结束会话/);
  assert.doesNotMatch(selHtml, /已结束\)/);

  // When review finishes and managedSub is ACCEPTED (awaiting cleanup), show 清理中 / 已验收 · 清理中
  detail.active_review_cycle = null;
  detail.items = [detail.items[0]];
  detail.managed_subsessions[0].status = 'ACCEPTED';
  h.sr.renderConsoleSubSessionsBar();
  const acceptedBar = h.domById.get('wc-subsessions-bar').innerHTML;
  assert.match(acceptedBar, /已验收 · 清理中/);
  assert.doesNotMatch(acceptedBar, /1 已回收/);
  h.sr.renderWorkspaceConsoleControls();
  assert.match(h.domById.get('wc-session-select').innerHTML, /sub-d33c9459 \(1 轮 · 清理中\)/);
});

test('SESSION_CLOSED destroyed=true on active sub-* prunes, switches to main, and preserves main ACTIVE status', async () => {
  const wsId = 'WS-DESTROY-1';
  const detail = {
    workspace: { workspace_id: wsId, name: 'ws', status: 'ACTIVE', version: 5, current_epoch: 1, active_item_id: 'ITM-MAIN' },
    items: [
      { item_id: 'ITM-MAIN', name: 'main', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } },
      { item_id: 'ITM-SUB', name: 'sub', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-abc', agent_profile: 'agy' } },
    ],
    linked_drafts: [],
    managed_subsessions: [{ subsession_id: 'SUB-ABC', session_key: 'sub-abc', item_id: 'ITM-SUB', status: 'ACCEPTED', title: 'sub' }],
  };
  const snap = {
    workspace_id: wsId,
    workspace_status: 'ACTIVE',
    sessions: [
      { session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN', turn_count: 2 },
      { session_key: 'sub-abc', status: 'RUNNING', active_item_id: 'ITM-SUB', turn_count: 1 },
    ],
  };
  const h = createHarness({ store: { [wsId]: { detail, snap } } });
  Object.assign(h.sr.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    channel: 'acp',
    interactive: true,
    sessionKey: 'sub-abc',
    sessionKeys: ['main', 'sub-abc'],
    detail,
    snapshot: snap,
    turnsBySession: {
      main: { turnOrder: [1], turns: { 1: { completed: false } }, seenSeqs: new Set(), seenContentKeys: new Set(), events: [] },
      'sub-abc': { turnOrder: [1], turns: { 1: { completed: false } }, seenSeqs: new Set(), seenContentKeys: new Set(), events: [] },
    },
  });

  h.sr.ingestSessionUpdate({
    seq: 99,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-SUB',
    session_key: 'sub-abc',
    turn_index: 1,
    kind: 'SESSION_CLOSED',
    payload: { reason: 'reclaimed_and_destroyed', destroyed: true },
    timestamp: '2027-01-02T02:00:00Z',
  });
  await new Promise(r => setTimeout(r, 30));

  assert.equal(h.sr.state.liveConsole.sessionKey, 'main');
  assert.deepEqual(Array.from(h.sr.state.liveConsole.sessionKeys), ['main']);
  assert.equal(h.sr.state.liveConsole.wsStatus, 'ACTIVE', 'main ACTIVE status must NOT be clobbered to IDLE');
  assert.equal(h.sr.state.liveConsole.detail.items.find(i => i.item_id === 'ITM-MAIN').status, 'RUNNING');
  assert.equal(h.sr.state.liveConsole.detail.items.find(i => i.item_id === 'ITM-SUB').status, 'COMPLETED');
  assert.ok(h.toasts.some(t => t.includes('已切换回 main')));
});

test('state_changed with subsessions_updated=true triggers full refresh and prunes newly destroyed subsession', async () => {
  const wsId = 'WS-SSE-SUB';
  const store = {
    [wsId]: {
      detail: {
        workspace: { workspace_id: wsId, name: 'ws', status: 'ACTIVE', version: 10, current_epoch: 1, active_item_id: 'ITM-MAIN' },
        items: [
          { item_id: 'ITM-MAIN', name: 'main', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } },
          { item_id: 'ITM-SUB-1', name: 'sub', status: 'COMPLETED', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-old', agent_profile: 'agy' } },
        ],
        linked_drafts: [],
        managed_subsessions: [{ subsession_id: 'SUB-OLD', session_key: 'sub-old', item_id: 'ITM-SUB-1', status: 'DESTROYED', title: 'sub' }],
        queued_turns: [],
      },
      snap: {
        workspace_id: wsId,
        workspace_status: 'ACTIVE',
        sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN', turn_count: 3 }],
      },
    },
  };
  const h = createHarness({ store });
  Object.assign(h.sr.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    channel: 'acp',
    interactive: true,
    turnStreaming: true,
    sessionKey: 'main',
    sessionKeys: ['main', 'sub-old'],
    detail: { ...store[wsId].detail, managed_subsessions: [{ subsession_id: 'SUB-OLD', session_key: 'sub-old', item_id: 'ITM-SUB-1', status: 'ACCEPTED', title: 'sub' }] },
    snapshot: { ...store[wsId].snap },
    turnsBySession: { main: { turnOrder: [1], turns: { 1: { completed: false } }, seenSeqs: new Set(), seenContentKeys: new Set(), events: [] } },
  });

  await h.sr.connectConsoleSse();
  assert.equal(h.eventSources.length, 1);
  h.eventSources[0].emit('state_changed', {
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'ACTIVE',
    progress_pct: 0,
    subsessions_updated: true,
    timestamp: '2027-01-02T02:01:00Z',
  });
  await new Promise(r => setTimeout(r, 180));

  assert.ok(h.getDetailFetches() >= 1);
  assert.ok(h.getRuntimeFetches() >= 1);
  assert.equal(h.sr.state.liveConsole.turnStreaming, true);
  assert.deepEqual(Array.from(h.sr.state.liveConsole.sessionKeys), ['main']);
});

test('USER_PROMPT and TURN_COMPLETED on main while viewing sub-* update snapshot session status immediately', () => {
  const wsId = 'WS-BG-MAIN';
  const detail = {
    workspace: { workspace_id: wsId, name: 'ws', status: 'IDLE', version: 2, current_epoch: 1 },
    items: [
      { item_id: 'ITM-MAIN', name: 'main', status: 'SESSION_IDLE', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', agent_profile: 'agy' } },
      { item_id: 'ITM-SUB', name: 'sub', status: 'COMPLETED', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-view', agent_profile: 'agy' } },
    ],
    linked_drafts: [],
    managed_subsessions: [{ subsession_id: 'SUB-VIEW', session_key: 'sub-view', item_id: 'ITM-SUB', status: 'PENDING_MAIN_REVIEW', title: 'sub' }],
  };
  const h = createHarness({ store: { [wsId]: { detail, snap: { workspace_id: wsId, workspace_status: 'IDLE', sessions: [] } } } });
  Object.assign(h.sr.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'IDLE',
    channel: 'acp',
    interactive: true,
    sessionKey: 'sub-view',
    sessionKeys: ['main', 'sub-view'],
    detail,
    snapshot: { workspace_id: wsId, workspace_status: 'IDLE', sessions: [] },
    turnsBySession: { 'sub-view': { turnOrder: [1], turns: { 1: { completed: true } } } },
  });

  h.sr.ingestSessionUpdate({
    seq: 11,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 5,
    kind: 'USER_PROMPT',
    payload: { prompt: 'reviewing sub-view' },
    timestamp: '2027-01-02T02:02:00Z',
  });
  assert.equal(h.sr.deriveAcpExecutionStatus().code, 'busy_other_session');
  assert.equal(h.sr.deriveAcpExecutionStatus().runningSessionKey, 'main');

  h.sr.ingestSessionUpdate({
    seq: 12,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 5,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn' },
    timestamp: '2027-01-02T02:02:10Z',
  });
  assert.notEqual(h.sr.deriveAcpExecutionStatus().code, 'busy_other_session');
  assert.equal(h.sr.state.liveConsole.detail.items.find(i => i.item_id === 'ITM-MAIN').status, 'SESSION_IDLE');
});

test('scheduleSubSessionDetailRefresh runs full applyFetchedConsoleState pipeline and switches away from destroyed subsession', async () => {
  const wsId = 'WS-FULL-SYNC';
  const store = {
    [wsId]: {
      detail: {
        workspace: { workspace_id: wsId, name: 'ws', status: 'IDLE', version: 4, current_epoch: 1 },
        items: [
          { item_id: 'ITM-SUB-DEAD', name: 'sub', status: 'COMPLETED', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-dead', agent_profile: 'agy' } },
        ],
        linked_drafts: [],
        managed_subsessions: [{ subsession_id: 'SUB-DEAD', session_key: 'sub-dead', item_id: 'ITM-SUB-DEAD', status: 'DESTROYED', title: 'sub' }],
        queued_turns: [{ queue_id: 'QTN-1', workspace_id: wsId, session_key: 'main', prompt: 'next turn', status: 'QUEUED', attachments: [], urgent: false }],
      },
      snap: { workspace_id: wsId, workspace_status: 'IDLE', sessions: [] },
    },
  };
  const h = createHarness({ store });
  Object.assign(h.sr.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    channel: 'acp',
    interactive: true,
    sessionKey: 'sub-dead',
    sessionKeys: ['main', 'sub-dead'],
    detail: { ...store[wsId].detail, managed_subsessions: [{ subsession_id: 'SUB-DEAD', session_key: 'sub-dead', item_id: 'ITM-SUB-DEAD', status: 'PENDING_MAIN_REVIEW', title: 'sub' }] },
    snapshot: { workspace_id: wsId, workspace_status: 'ACTIVE', sessions: [] },
    turnsBySession: { 'sub-dead': { turnOrder: [1], turns: { 1: { completed: true } }, seenSeqs: new Set(), seenContentKeys: new Set(), events: [] } },
  });

  h.sr.scheduleSubSessionDetailRefresh(wsId, 50);
  await new Promise(r => setTimeout(r, 320));

  assert.equal(h.sr.state.liveConsole.wsStatus, 'IDLE');
  assert.equal(h.sr.state.liveConsole.sessionKey, 'main');
  assert.deepEqual(Array.from(h.sr.state.liveConsole.sessionKeys), ['main']);
  assert.ok((h.sr.state._serverQueuedTurnsByWs?.[wsId] || []).some(q => q.queueId === 'QTN-1'));
});
