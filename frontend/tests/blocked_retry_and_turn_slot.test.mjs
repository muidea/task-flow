import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

const apiCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/api.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');
const appCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');

function createHarness(apiOverrides = {}) {
  const domById = new Map();
  const docListeners = new Map();
  const toasts = [];
  const sseInstances = [];
  const pendingTimeouts = new Map();
  const pendingIntervals = new Map();
  let timerSeq = 1;

  function makeClassList(el) {
    return {
      add(...cls) {
        const set = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && set.add(c));
        el.className = Array.from(set).join(' ');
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
        if (force) {
          this.add(c);
          return true;
        }
        this.remove(c);
        return false;
      },
    };
  }

  let sandbox;
  function createEl(tag, id = '') {
    const el = {
      tagName: String(tag || 'DIV').toUpperCase(),
      id,
      className: '',
      innerHTML: '',
      textContent: '',
      value: '',
      disabled: false,
      title: '',
      options: [],
      selectedIndex: 0,
      dataset: {},
      style: {},
      scrollTop: 0,
      scrollHeight: 1000,
      clientHeight: 400,
      parentNode: null,
      children: [],
      _attrs: {},
      _listeners: {},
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
      setAttribute(k, v) {
        this._attrs[k] = String(v);
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this._attrs, k) ? this._attrs[k] : null;
      },
      removeAttribute(k) {
        delete this._attrs[k];
      },
      addEventListener(type, fn) {
        const arr = this._listeners[type] || [];
        arr.push(fn);
        this._listeners[type] = arr;
      },
      appendChild(c) {
        c.parentNode = this;
        this.children.push(c);
        return c;
      },
      insertBefore(c, refNode) {
        c.parentNode = this;
        const pos = refNode ? this.children.indexOf(refNode) : -1;
        if (pos >= 0) this.children.splice(pos, 0, c);
        else this.children.push(c);
        return c;
      },
      remove() {
        if (!this.parentNode) return;
        this.parentNode.children = this.parentNode.children.filter(x => x !== this);
        this.parentNode = null;
      },
      querySelector() {
        return null;
      },
      querySelectorAll() {
        return [];
      },
      focus() {},
      closest() {
        return null;
      },
    };
    el.classList = makeClassList(el);
    if (id) domById.set(id, el);
    return el;
  }

  for (const id of [
    'wc-lifecycle-actions',
    'wc-manage-pause-slot',
    'wc-ws-manage-menu',
    'wc-ws-manage-btn',
    'wc-acp-status-bar',
    'wc-truncation-banner',
    'wc-output-viewport',
    'wc-prompt-input',
    'wc-send-btn',
    'wc-sse-badge',
    'wc-host-pill',
    'wc-channel-pill',
    'wc-session-select',
    'wc-model-pill-btn',
    'wc-acp-form',
    'wc-act-migrate',
    'wc-ws-switcher',
    'wc-goal-sub',
    'wc-ctx-rev',
    'wc-queued-items-bar',
    'wc-subsessions-bar',
    'wc-prompt-queue-bar',
    'wc-composer-attach-chips',
    'wc-composer-attach-btn',
    'wc-pty-actions',
    'wc-stop-turn-btn',
    'wc-complete-sess-btn',
    'wc-cmd-prefix',
    'wc-pending-submit-bar',
    'wc-tools-pane',
    'wc-jump-bottom-btn',
    'wc-session-status-line',
    'ws-row-menu',
    'toast-stack',
  ]) {
    createEl('div', id);
  }
  domById.set('wc-prompt-input', createEl('textarea', 'wc-prompt-input'));
  domById.set('wc-acp-form', createEl('form', 'wc-acp-form'));
  domById.set('wc-session-select', createEl('select', 'wc-session-select'));

  sandbox = {
    console,
    setTimeout: (fn, ms = 0) => {
      const id = timerSeq++;
      pendingTimeouts.set(id, { fn, ms });
      return id;
    },
    clearTimeout: id => {
      pendingTimeouts.delete(id);
    },
    setInterval: (fn, ms = 0) => {
      const id = timerSeq++;
      pendingIntervals.set(id, { fn, ms });
      return id;
    },
    clearInterval: id => {
      pendingIntervals.delete(id);
    },
    URL,
    Date,
    Math,
    JSON,
    Promise,
    Set,
    Map,
    Array,
    Object,
    String,
    Number,
    Boolean,
    RegExp,
    Error,
    AbortController: globalThis.AbortController,
    fetch: async () => {
      throw new Error('unexpected real fetch');
    },
    requestAnimationFrame: cb => {
      cb(0);
      return 1;
    },
    cancelAnimationFrame: () => {},
    confirm: () => true,
    EventSource: class {
      constructor(url) {
        this.url = url;
        this._listeners = new Map();
        sseInstances.push(this);
      }
      addEventListener(type, fn) {
        const arr = this._listeners.get(type) || [];
        arr.push(fn);
        this._listeners.set(type, arr);
      }
      close() {
        this.closed = true;
      }
    },
    document: {
      body: createEl('body', ''),
      hidden: false,
      activeElement: null,
      createElement: t => createEl(t, ''),
      getElementById: id => domById.get(id) || null,
      querySelector: sel => (sel.startsWith('#') ? domById.get(sel.slice(1)) || null : null),
      querySelectorAll: () => [],
      addEventListener(type, fn) {
        const arr = docListeners.get(type) || [];
        arr.push(fn);
        docListeners.set(type, arr);
      },
      async dispatchEvent(ev) {
        for (const fn of docListeners.get(ev.type) || []) {
          await fn({ preventDefault() {}, ...ev });
        }
      },
    },
    location: { hash: '' },
    history: { replaceState() {}, pushState() {} },
    Event: class {
      constructor(t) {
        this.type = t;
      }
    },
  };
  sandbox.window = sandbox;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};

  const apiCode = apiCodeRaw.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient');
  const draftsCode = draftsCodeRaw.replace(
    /export\s+function\s+initDraftsModule/,
    'function initDraftsModule'
  );
  const appCode = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .replace(/\bbootstrap\(\);?\s*$/, '');

  vm.createContext(sandbox);
  vm.runInContext(apiCode, sandbox, { filename: 'api.js' });
  vm.runInContext(draftsCode, sandbox, { filename: 'drafts.js' });
  vm.runInContext(
    `${appCode}
;globalThis.__testHooks = {
  state,
  api,
  applyFetchedConsoleState,
  syncWorkspaceConsoleHeaderMeta,
  syncLiveConsoleInteractiveState,
  renderAcpStatusIndicators,
  renderConsoleBanner,
  renderConsoleOutput,
  ingestSessionUpdate,
  loadSessionHistoryIntoConsole,
  resolveSessionDisplayTurnCount,
  submitAcpWorkspaceTurn,
  connectConsoleSse,
  refreshData,
};`,
    sandbox,
    { filename: 'app.js' }
  );

  const hooks = sandbox.__testHooks;
  hooks.api.getAdminToken = () => '';
  hooks.api.issueStreamTicket = async () => ({ ticket: 'tkt-1' });
  hooks.api.buildStreamUrl = wsId => `/api/v1/workspaces/${wsId}/stream`;
  hooks.api.getOverview = async () => ({ workspaces: hooks.state.allWorkspaces });
  hooks.api.getNodes = async () => ({ nodes: hooks.state.nodes || [] });
  hooks.api.getMigrations = async () => ({ migrations: [] });
  hooks.api.getWorkspaces = async () => ({ workspaces: hooks.state.allWorkspaces });
  hooks.api.getDrafts = async () => ({ drafts: [] });
  hooks.api.getWorkspaceResources = async () => [];
  hooks.api.getWorkspaceSessionHistory = async () => ({ events: [] });
  hooks.api.getWorkspaceGitStatus = async () => ({});
  hooks.api.getWorkspaceHarvestAudit = async () => ({});
  hooks.api.getWorkspaceRuntime = async wsId => ({ workspace_id: wsId, status: 'IDLE', sessions: [] });
  Object.assign(hooks.api, apiOverrides);

  // Stub toast without mutating DOM
  hooks.state.overview = { workspaces: [] };

  async function clickAction(action, dataset = {}) {
    const btn = {
      dataset: { action, ...dataset },
      closest(sel) {
        if (sel === '[data-action]' || sel === 'button') return btn;
        return null;
      },
      getAttribute(k) {
        if (k === 'data-action') return action;
        return null;
      },
    };
    await sandbox.document.dispatchEvent({ type: 'click', target: btn });
  }

  function clearTimers() {
    pendingTimeouts.clear();
    pendingIntervals.clear();
  }

  return { hooks, domById, sseInstances, clickAction, clearTimers };
}

test('ws-action deduplicates in-flight clicks, retries once on 409 version mismatch, updates status bar Retry button & reconnects SSE', async () => {
  let actionResolve;
  const actionCalls = [];
  let wsServer = {
    workspace_id: 'WS-BLK',
    name: 'Blocked WS',
    status: 'BLOCKED',
    version: 3,
    assigned_node_id: 'node-1',
    current_epoch: 1,
    active_item_id: 'ITM-1',
    last_error: 'ACP prompt timed out',
  };

  const { hooks, domById, sseInstances, clickAction, clearTimers } = createHarness({
    postWorkspaceAction: async (wsId, payload) => {
      actionCalls.push({ wsId, payload });
      if (actionCalls.length === 1) {
        const err = new Error('[ERR_CONFLICT] optimistic lock mismatch for WS-BLK: expected 2, actual 3');
        err.status = 409;
        throw err;
      }
      return await new Promise(resolve => {
        actionResolve = () => {
          wsServer = { ...wsServer, status: 'IDLE', version: 4, last_error: null };
          resolve(wsServer);
        };
      });
    },
    getWorkspaceDetail: async wsId => ({
      workspace: { ...wsServer },
      tasks: [],
      items: [{ item_id: 'ITM-1', status: wsServer.status === 'BLOCKED' ? 'FAILED' : 'SESSION_IDLE', last_error: wsServer.last_error }],
    }),
    getWorkspaceRuntime: async wsId => ({
      workspace_id: wsId,
      node_id: 'node-1',
      status: wsServer.status,
      sessions: [],
    }),
    getWorkspaces: async () => ({ workspaces: [{ ...wsServer }] }),
  });

  hooks.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }];
  // Intentionally seed stale version 2 in local cache while server is at version 3
  hooks.state.allWorkspaces = [{ ...wsServer, version: 2 }];
  hooks.state.workspaces = [{ ...wsServer, version: 2 }];
  hooks.state.liveConsole.open = true;
  hooks.state.liveConsole.wsId = 'WS-BLK';
  hooks.state.liveConsole.wsStatus = 'BLOCKED';
  hooks.state.liveConsole.channel = 'acp';
  hooks.state.liveConsole.sessionKey = 'main';
  hooks.state.liveConsole.detail = {
    workspace: { ...wsServer, version: 2 },
    items: [{ item_id: 'ITM-1', status: 'FAILED', last_error: 'ACP prompt timed out' }],
  };

  hooks.syncLiveConsoleInteractiveState();
  assert.equal(hooks.state.liveConsole.interactive, false, 'BLOCKED workspace must have lc.interactive = false');

  hooks.syncWorkspaceConsoleHeaderMeta();
  hooks.renderAcpStatusIndicators();
  const statusBarHtml = domById.get('wc-acp-status-bar').innerHTML;
  assert.ok(statusBarHtml.includes('data-action="ws-action"'), 'blocked bottom bar must include retry START button');
  assert.ok(statusBarHtml.includes('▶ 重试启动'), 'blocked bottom bar must display ▶ 重试启动');

  // Trigger click (pass stale dataset.ver=1 -> picks up 2 -> 409 -> fetches detail ver=3 -> awaits slow 2nd call)
  const firstClickPromise = clickAction('ws-action', { act: 'START', ver: '1', id: 'WS-BLK' });
  await new Promise(r => setImmediate(r));
  await new Promise(r => setImmediate(r));

  assert.equal(hooks.state._wsActionInFlight['WS-BLK'], 'START');
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('disabled'), 'header button must be disabled in flight');
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('启动中...'));

  // Double-click while in flight must be ignored
  await clickAction('ws-action', { act: 'START', ver: '2', id: 'WS-BLK' });
  assert.equal(actionCalls.length, 2, 'duplicate click during in-flight START must be deduplicated');
  assert.equal(actionCalls[0].payload.expected_version, 2);
  assert.equal(actionCalls[1].payload.expected_version, 3);

  actionResolve();
  await firstClickPromise;

  assert.equal(hooks.state._wsActionInFlight['WS-BLK'], undefined);
  assert.equal(hooks.state.liveConsole.wsStatus, 'IDLE');
  assert.equal(hooks.state.liveConsole.interactive, true, 'after BLOCKED -> IDLE recovery lc.interactive becomes true');
  assert.ok(sseInstances.length >= 1, 'SSE stream must reconnect after recovery to IDLE');
  clearTimers();
});

test('submitAcpWorkspaceTurn survives transient post-submit detail failure and ingestSessionUpdate splits duplicate turn_index idempotently', async () => {
  const { hooks, sseInstances, clearTimers } = createHarness({
    submitWorkspaceTurn: async () => ({
      item_id: 'ITM-2',
      epoch: 1,
      session_key: 'main',
    }),
    getWorkspaceDetail: async () => {
      throw new Error('transient network error');
    },
  });

  const ws = {
    workspace_id: 'WS-DUP',
    name: 'Dup Slot',
    status: 'BLOCKED',
    version: 5,
    assigned_node_id: 'node-1',
    current_epoch: 1,
    active_item_id: 'ITM-1',
    last_error: 'ACP timed out',
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.workspaces = [ws];
  hooks.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }];
  hooks.state.liveConsole.open = true;
  hooks.state.liveConsole.wsId = 'WS-DUP';
  hooks.state.liveConsole.wsStatus = 'BLOCKED';
  hooks.state.liveConsole.channel = 'acp';
  hooks.state.liveConsole.sessionKey = 'main';
  hooks.state.liveConsole.detail = { workspace: ws, items: [] };

  // Pre-seed history with two turns both sharing turn_index = 209 (e.g. from pre-fix timed-out turn + retry)
  hooks.api.getWorkspaceSessionHistory = async () => ({
    meta: { turn_count: 209 },
    events: [
      { seq: 7101, turn_index: 209, item_id: 'ITM-1', kind: 'USER_PROMPT', payload: { prompt: 'First attempt 209' }, timestamp: '2026-12-14T07:38:23Z' },
      { seq: 7157, turn_index: 209, item_id: 'ITM-1', kind: 'TURN_COMPLETED', payload: { stop_reason: 'error', error: 'timed out' }, timestamp: '2026-12-14T08:38:23Z' },
      { seq: 7201, turn_index: 209, item_id: 'ITM-2', kind: 'USER_PROMPT', payload: { prompt: 'Retry attempt 209' }, timestamp: '2026-12-14T08:39:16Z' },
      { seq: 7250, turn_index: 209, item_id: 'ITM-2', kind: 'AGENT_MESSAGE_CHUNK', payload: { text: 'Recovered answer' }, timestamp: '2026-12-14T08:40:00Z' },
      { seq: 7251, turn_index: 209, item_id: 'ITM-2', kind: 'TURN_COMPLETED', payload: { stop_reason: 'end_turn' }, timestamp: '2026-12-14T08:40:01Z' },
    ],
  });

  await hooks.loadSessionHistoryIntoConsole('WS-DUP', 'main');
  const bucket = hooks.state.liveConsole.turnsBySession.main;
  assert.deepEqual(Array.from(bucket.turnOrder), [209, 209.001], 'duplicate turn_index=209 after completed turn must split cleanly');
  assert.equal(bucket.turns[209].userText, 'First attempt 209');
  assert.equal(bucket.turns[209].turnIndex, 209);
  assert.equal(bucket.turns[209.001].userText, 'Retry attempt 209');
  assert.equal(bucket.turns[209.001].turnIndex, 209);
  assert.equal(bucket.turns[209.001].assistantText, 'Recovered answer');

  // Offline count must still honor hist.meta.turn_count (209) even though history was truncated to 2 cards!
  assert.equal(hooks.resolveSessionDisplayTurnCount('main'), 209);

  // Replaying same events with fromHistory again must stay idempotent (still [209, 209.001])
  await hooks.loadSessionHistoryIntoConsole('WS-DUP', 'main');
  assert.deepEqual(Array.from(bucket.turnOrder), [209, 209.001]);

  // Submitting next turn while pre-submit status is BLOCKED & post-submit detail fetch fails transiently
  // must keep lc.interactive=true, allocate integer Turn #210 (NOT 210.001!), and connect SSE.
  await hooks.submitAcpWorkspaceTurn('Next turn after 209');
  assert.ok(bucket.turns[210], 'next optimistic turn after 209.001 must allocate integer turnIndex 210');
  assert.equal(bucket.turns[210].turnIndex, 210);
  assert.equal(bucket.turns[210.001], undefined);
  assert.equal(hooks.state.liveConsole.wsStatus, 'ACTIVE');
  assert.equal(hooks.state.liveConsole.interactive, true);
  assert.ok(sseInstances.length >= 1, 'SSE must connect instead of disconnecting on transient detail fetch error');
  clearTimers();
});
