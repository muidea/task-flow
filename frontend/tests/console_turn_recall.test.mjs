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
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createTurnRecallHarness(apiOverrides = {}) {
  const domById = new Map();
  const toasts = [];
  const docListeners = new Map();
  const navBtns = [];
  const tabPanels = [];
  const pendingTimeouts = new Map();
  const pendingIntervals = new Map();
  const revokedUrls = [];
  let timerSeq = 1;
  let blobSeq = 1;
  let lastEventSource = null;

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
      _innerHTML: '',
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        for (const c of this.children) c.parentNode = null;
        this.children = [];
        this._virtualBufCountdown = this._innerHTML.includes('data-wc-buf-countdown="1"')
          ? { textContent: '' }
          : null;
        this._virtualBufBar = this._innerHTML.includes('data-wc-buf-bar="1"')
          ? { style: { width: '100%' } }
          : null;
      },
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
      hasAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this._attrs, k);
      },
      removeAttribute(k) {
        delete this._attrs[k];
      },
      appendChild(c) {
        if (c.parentNode && c.parentNode !== this) {
          c.parentNode.children = c.parentNode.children.filter(x => x !== c);
        } else {
          this.children = this.children.filter(x => x !== c);
        }
        c.parentNode = this;
        this.children.push(c);
        if (this.id === 'toast-box') {
          toasts.push({
            msg: c.textContent,
            isError: String(c.className || '').includes('bg-rose-700'),
          });
        }
        return c;
      },
      insertBefore(newNode, refNode) {
        if (!refNode) return this.appendChild(newNode);
        this.children = this.children.filter(x => x !== newNode);
        const idx = this.children.indexOf(refNode);
        newNode.parentNode = this;
        if (idx >= 0) {
          this.children.splice(idx, 0, newNode);
        } else {
          this.children.push(newNode);
        }
        return newNode;
      },
      remove() {
        if (this.parentNode) {
          this.parentNode.children = this.parentNode.children.filter(x => x !== this);
          this.parentNode = null;
        }
      },
      addEventListener(type, fn) {
        if (!this._listeners[type]) this._listeners[type] = [];
        this._listeners[type].push(fn);
      },
      async dispatchEvent(ev = {}) {
        const evt = { preventDefault() {}, target: this, ...ev };
        for (const fn of this._listeners[evt.type] || []) {
          await fn(evt);
        }
      },
      async requestSubmit() {
        await this.dispatchEvent({ type: 'submit', target: this });
      },
      closest() {
        return null;
      },
      contains() {
        return false;
      },
      querySelector(sel) {
        if (sel === ':scope > [data-queued-prompts-host="1"]') {
          return this.children.find(c => c._attrs['data-queued-prompts-host'] === '1') || null;
        }
        if (sel === '[data-wc-buf-countdown="1"]') {
          for (const c of this.children) {
            if (c._virtualBufCountdown) return c._virtualBufCountdown;
          }
          return this._virtualBufCountdown || null;
        }
        if (sel === '[data-wc-buf-bar="1"]') {
          for (const c of this.children) {
            if (c._virtualBufBar) return c._virtualBufBar;
          }
          return this._virtualBufBar || null;
        }
        return null;
      },
      querySelectorAll(sel) {
        if (sel === ':scope > [data-turn-card]') {
          return this.children.filter(c => Object.prototype.hasOwnProperty.call(c._attrs, 'data-turn-card'));
        }
        return [];
      },
      focus() {
        if (sandbox?.document) {
          sandbox.document.activeElement = el;
        }
      },
      scrollTo(opts) {
        if (opts && typeof opts.top === 'number') this.scrollTop = opts.top;
      },
    };
    el.classList = makeClassList(el);
    return el;
  }

  const tagWithIdRe = /<([a-zA-Z0-9-]+)([^>]*\bid="([a-zA-Z0-9_-]+)"[^>]*)>/g;
  let im;
  while ((im = tagWithIdRe.exec(indexHtmlRaw)) !== null) {
    const [, tName, attrs, idVal] = im;
    if (!domById.has(idVal)) {
      const el = createEl(tName, idVal);
      const clsMatch = /\bclass="([^"]*)"/.exec(attrs);
      if (clsMatch) el.className = clsMatch[1];
      if (idVal.startsWith('tab-')) tabPanels.push(el);
      domById.set(idVal, el);
    }
  }
  const navTabRe = /data-tab="([^"]+)"/g;
  let nm;
  while ((nm = navTabRe.exec(indexHtmlRaw)) !== null) {
    const b = createEl('button');
    b.dataset.tab = nm[1];
    navBtns.push(b);
  }
  if (!domById.has('toast-box')) domById.set('toast-box', createEl('div', 'toast-box'));

  class MockFormData {
    constructor() {
      this.entries = [];
    }
    append(k, v, name) {
      this.entries.push({ k, v, name });
    }
  }

  class MockAbortSignal {
    constructor() {
      this.aborted = false;
      this._listeners = [];
    }
    addEventListener(t, fn) {
      if (t === 'abort') this._listeners.push(fn);
    }
  }

  class MockAbortController {
    constructor() {
      this.signal = new MockAbortSignal();
    }
    abort() {
      if (this.signal.aborted) return;
      this.signal.aborted = true;
      for (const fn of this.signal._listeners) fn();
    }
  }

  sandbox = {
    console,
    Math,
    Date,
    JSON,
    Set,
    Map,
    Array,
    Object,
    String,
    Number,
    Boolean,
    RegExp,
    Error,
    URLSearchParams,
    Uint8Array,
    Promise,
    encodeURIComponent,
    decodeURIComponent,
    FormData: MockFormData,
    AbortController: MockAbortController,
    URL: {
      createObjectURL: () => `blob:mock-att/${blobSeq++}`,
      revokeObjectURL: url => revokedUrls.push(url),
    },
    localStorage: {
      _m: {},
      getItem(k) {
        return this._m[k] || null;
      },
      setItem(k, v) {
        this._m[k] = String(v);
      },
      removeItem(k) {
        delete this._m[k];
      },
    },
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
    requestAnimationFrame: () => 1,
    cancelAnimationFrame: () => {},
    confirm: () => true,
    EventSource: class {
      constructor() {
        this._esListeners = new Map();
        lastEventSource = this;
      }
      addEventListener(type, fn) {
        const arr = this._esListeners.get(type) || [];
        arr.push(fn);
        this._esListeners.set(type, arr);
      }
      emit(type, payload) {
        for (const fn of this._esListeners.get(type) || []) {
          fn({ data: JSON.stringify(payload) });
        }
      }
      close() {}
    },
    document: {
      body: createEl('body', ''),
      hidden: false,
      activeElement: null,
      createElement: t => createEl(t, ''),
      getElementById: id => domById.get(id) || null,
      querySelector: sel => (sel.startsWith('#') ? domById.get(sel.slice(1)) || null : null),
      querySelectorAll: sel => {
        if (sel === '.nav-btn[data-tab]') return navBtns;
        if (sel === '.tab-panel') return tabPanels;
        return [];
      },
      addEventListener(type, fn) {
        const arr = docListeners.get(type) || [];
        arr.push(fn);
        docListeners.set(type, arr);
      },
      async dispatchEvent(ev) {
        const arr = docListeners.get(ev.type) || [];
        for (const fn of arr) {
          await fn({ preventDefault() {}, ...ev });
        }
      },
    },
    window: null,
    Event: class Event {
      constructor(t) {
        this.type = t;
      }
    },
    TaskFlowApiClient: class MockApi {
      constructor() {
        this.getAdminToken = () => '';
        this.issueStreamTicket = async () => ({ ticket: 'tkt-1' });
        this.buildStreamUrl = () => '/api/v1/workspaces/WS/stream';
        this.getWorkspaces = async () => ({ workspaces: app?.state?.allWorkspaces || [] });
        this.getNodes = async () => ({ nodes: app?.state?.nodes || [] });
        this.getDrafts = async () => ({ drafts: [] });
        this.getWorkspaceResources = async () => [];
        this.getWorkspaceSessionHistory = async () => ({ events: [] });
        this.getWorkspaceGitStatus = async () => ({});
        this.getWorkspaceHarvestAudit = async () => ({});
        Object.assign(this, apiOverrides);
      }
    },
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = { replaceState() {}, pushState() {} };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};

  vm.createContext(sandbox);

  const draftsSource = draftsCodeRaw.replace(
    /export\s+function\s+initDraftsModule/,
    'function initDraftsModule'
  );
  const appSource = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .replace(/\bbootstrap\(\);?\s*$/, '');

  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });
  vm.runInContext(
    appSource +
      `\n;globalThis.__tr = {
        state,
        api,
        renderConsoleOutput,
        renderWorkspaceConsoleControls,
        renderAcpTurnCard,
        ingestSessionUpdate,
        connectConsoleSse,
        reconcileActiveAcpRuntimeState,
        reconcileConsoleWorkspaceState,
        resolveSessionDisplayTurnCount,
        openLiveConsole,
        openWorkspaceFilesView,
        switchTab,
        switchConsoleSession,
        closeLiveConsole,
        undoPendingAcpSubmit,
        flushPendingAcpSubmit,
      };`,
    sandbox,
    { filename: 'app.js' }
  );

  const app = sandbox.__tr;
  function setupActiveAcpWs(wsId = 'WS-RECALL', sessionKey = 'main') {
    const ws = {
      workspace_id: wsId,
      name: 'Recall WS',
      status: 'IDLE',
      version: 1,
      assigned_node_id: 'node-1',
      current_epoch: 1,
      active_item_id: 'ITM-1',
    };
    app.state.allWorkspaces = [ws];
    app.state.workspaces = [ws];
    app.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true }];
    app.state.nodesLoaded = true;
    app.state.liveConsole = {
      ...app.state.liveConsole,
      open: true,
      wsId,
      wsStatus: 'IDLE',
      interactive: true,
      epoch: 1,
      activeItemId: 'ITM-1',
      driverMode: 'ACP_AGENT',
      channel: 'acp',
      sessionKey,
      agentProfile: 'agy',
      permissionMode: 'AUTO_IN_WORKSPACE',
      sessionKeys: [sessionKey],
      turnsBySession: {
        [sessionKey]: {
          turns: {},
          turnOrder: [],
          seenSeqs: new Set(),
          seenContentKeys: new Set(),
          events: [],
          lastModel: '',
          lastModelName: '',
          lastThoughtLevel: '',
          lastThoughtLevelName: '',
        },
      },
      executions: [],
      detail: { workspace: ws, items: [], tasks: [], linked_drafts: [] },
      snapshot: { workspace_id: wsId, status: 'IDLE', sessions: [], executions: [] },
      queuedPrompts: [],
      pendingAttachments: [],
      turnStreaming: false,
      _sendingTurn: false,
      _uploadingAttachments: false,
      _urgentInterrupting: false,
      _pendingSubmit: null,
      _submitSeq: 0,
      _activeSubmitReq: null,
      _recalledTurnsBySession: {},
      _pendingFlushUploadPromise: null,
    };
    app.renderWorkspaceConsoleControls();
    app.renderConsoleOutput();
  }

  function getViewportHtml() {
    const vp = domById.get('wc-primary-viewport');
    if (!vp) return '';
    if (vp.children.length > 0) {
      return vp.children.map(c => c.innerHTML || '').join('\n');
    }
    return vp.innerHTML || '';
  }

  async function clickAction(action, extraDataset = {}) {
    const btn = createEl('button');
    btn.dataset = { action, ...extraDataset };
    btn.closest = sel => (sel === '[data-action]' ? btn : null);
    await sandbox.document.dispatchEvent({ type: 'click', target: btn });
    await new Promise(r => setImmediate(r));
  }

  return {
    app,
    domById,
    toasts,
    createEl,
    pendingTimeouts,
    pendingIntervals,
    revokedUrls,
    sandbox,
    setupActiveAcpWs,
    getViewportHtml,
    clickAction,
    emitSseEvent: (type, payload) => {
      if (lastEventSource) lastEventSource.emit(type, payload);
    },
    clearTimers: () => {
      pendingTimeouts.clear();
      pendingIntervals.clear();
    },
  };
}

test('TaskFlowApiClient.submitWorkspaceTurn forwards signal into fetch when provided and omits otherwise', async () => {
  const fetchCalls = [];
  const apiSandbox = {
    JSON,
    String,
    Error,
    Promise,
    encodeURIComponent,
    URLSearchParams,
    Headers: globalThis.Headers,
    AbortController,
    window: {
      localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    },
    fetch: async (url, init) => {
      fetchCalls.push({ url, init });
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ epoch: 1, item_id: 'ITM-REAL' }),
        text: async () => '{"epoch":1,"item_id":"ITM-REAL"}',
      };
    },
  };
  vm.createContext(apiSandbox);
  vm.runInContext(
    apiCodeRaw.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient') +
      '\n;globalThis.__RealApiClient = TaskFlowApiClient;',
    apiSandbox,
    { filename: 'api.js' }
  );
  const RealTaskFlowApiClient = apiSandbox.__RealApiClient;
  const client = new RealTaskFlowApiClient('/api/v1');
  const ac = new AbortController();
  await client.submitWorkspaceTurn('WS-1', { prompt: 'hi' }, { signal: ac.signal });
  await client.submitWorkspaceTurn('WS-1', { prompt: 'hi2' });
  assert.equal(fetchCalls.length, 2);
  assert.equal(fetchCalls[0].url, '/api/v1/workspaces/WS-1/turns');
  assert.equal(fetchCalls[0].init.signal, ac.signal);
  assert.equal(Object.prototype.hasOwnProperty.call(fetchCalls[1].init, 'signal'), false);
});

test('2.5s submit buffer holds zero requests until flush, and undo/Escape restore prompt & local previewUrls safely', async () => {
  const uploadCalls = [];
  const turnCalls = [];
  const { app, domById, pendingTimeouts, pendingIntervals, revokedUrls, setupActiveAcpWs, getViewportHtml, clickAction, sandbox } =
    createTurnRecallHarness({
      uploadWorkspaceChatAttachments: async (wsId, fd) => {
        uploadCalls.push({ wsId, fd });
        return {
          attachments: [
            { rel_path: 'chat-attachments/mock/shot.png', filename: 'shot.png', mime_type: 'image/png', size_bytes: 2048 },
          ],
        };
      },
      submitWorkspaceTurn: async (wsId, payload) => {
        turnCalls.push({ wsId, payload });
        return { epoch: 1, item_id: 'ITM-TURN-1' };
      },
      getWorkspaceDetail: async wsId => ({ workspace: { workspace_id: wsId, status: 'ACTIVE', version: 2 }, items: [], tasks: [] }),
      getWorkspaceRuntime: async () => ({ sessions: [], executions: [] }),
    });

  setupActiveAcpWs('WS-BUF', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  inp.value = '检查 patch_draft 守卫边界';
  app.state.liveConsole.pendingAttachments = [
    {
      id: 'att-1',
      file: { name: 'shot.png', size: 2048, type: 'image/png' },
      uploadedRef: null,
      isImg: true,
      previewUrl: 'blob:local-shot-1',
    },
  ];
  await form.dispatchEvent({ type: 'submit', target: form });

  // Buffer active: zero API calls, composer cleared, buffer hint + indigo status pill + static qHost card rendered
  assert.equal(uploadCalls.length, 0);
  assert.equal(turnCalls.length, 0);
  assert.ok(app.state.liveConsole._pendingSubmit);
  const bufTimerId = app.state.liveConsole._pendingSubmit.timerId;
  const bufTickId = app.state.liveConsole._pendingSubmit.tickId;
  assert.ok(pendingTimeouts.has(bufTimerId));
  assert.ok(pendingIntervals.has(bufTickId));
  assert.equal(app.state.liveConsole._pendingSubmit.totalMs, 2500);
  assert.equal(inp.value, '');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 0);
  assert.equal(revokedUrls.length, 0, 'previewUrl must NOT be revoked while buffered');
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), false);
  const pill = domById.get('wc-acp-status-pill');
  assert.equal(pill.classList.contains('hidden'), false);
  assert.ok(pill.className.includes('border-indigo-200'));
  assert.ok(pill.innerHTML.includes('⏳ 缓冲'));
  assert.ok(pill.title.includes('撤销'));

  // 100ms tick updates countdown & progress bar + status pill without recreating qHost buttons on SSE render
  const vp = domById.get('wc-primary-viewport');
  const qHostBefore = vp.querySelector(':scope > [data-queued-prompts-host="1"]');
  const qHostHtmlBefore = qHostBefore.innerHTML;
  pendingIntervals.get(bufTickId).fn();
  assert.ok(vp.querySelector('[data-wc-buf-countdown="1"]').textContent.includes('后发送'));
  assert.ok(vp.querySelector('[data-wc-buf-bar="1"]').style.width.endsWith('%'));
  app.renderConsoleOutput();
  assert.equal(qHostBefore.innerHTML, qHostHtmlBefore, 'SSE re-render mid-buffer must keep qHost buttons stable');

  const vpBufHtml = getViewportHtml();
  assert.ok(vpBufHtml.includes('检查 patch_draft 守卫边界'));
  assert.ok(vpBufHtml.includes('data-action="wc-flush-pending-submit"'));
  assert.ok(vpBufHtml.includes('data-action="wc-undo-pending-submit"'));

  // Clicking undo restores text + local attachment WITHOUT revoking previewUrl and WITHOUT API calls, focuses input & hides pill
  await clickAction('wc-undo-pending-submit');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(bufTimerId), false);
  assert.equal(pendingIntervals.has(bufTickId), false);
  assert.equal(pendingIntervals.size, 0);
  assert.equal(inp.value, '检查 patch_draft 守卫边界');
  assert.equal(sandbox.document.activeElement, inp);
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.equal(domById.get('wc-composer-attachments').classList.contains('hidden'), false);
  assert.equal(revokedUrls.length, 0, 'restored attachment must preserve live previewUrl');
  assert.equal(uploadCalls.length, 0);
  assert.equal(turnCalls.length, 0);
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), true);
  assert.equal(pill.classList.contains('hidden'), true);
  assert.ok(!getViewportHtml().includes('检查 patch_draft 守卫边界'));

  // Re-submit and undo via Escape (once fullscreen/modals are closed)
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '检查 patch_draft 守卫边界');

  // Re-submit and test 2.5s auto-flush timer expiry -> uploads once, revokes local previewUrl & nulls ref, submits turn
  await form.dispatchEvent({ type: 'submit', target: form });
  const autoTimerId = app.state.liveConsole._pendingSubmit.timerId;
  await pendingTimeouts.get(autoTimerId).fn();
  await new Promise(r => setImmediate(r));
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(uploadCalls.length, 1);
  assert.equal(turnCalls.length, 1);
  assert.equal(turnCalls[0].payload.prompt, '检查 patch_draft 守卫边界');
  assert.equal(turnCalls[0].payload.attachments.length, 1);
  assert.deepEqual(revokedUrls, ['blob:local-shot-1']);
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), true);
});

test('Escape z-order (IME/menu/modal/fullscreen) and PTY switch cancel buffer without channel hijack', async () => {
  const cmdCalls = [];
  const turnCalls = [];
  const { app, domById, sandbox, setupActiveAcpWs, pendingTimeouts, clearTimers } = createTurnRecallHarness({
    sendWorkspaceInput: async (wsId, body) => {
      cmdCalls.push({ wsId, body });
      return {};
    },
    submitWorkspaceTurn: async (wsId, payload) => {
      turnCalls.push(payload);
      return { epoch: 1, item_id: 'ITM-HIJACK' };
    },
  });

  setupActiveAcpWs('WS-ESC', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');
  inp.value = '等待缓冲的消息';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);

  // IME composition Escape must NOT undo buffer
  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: true });
  assert.ok(app.state.liveConsole._pendingSubmit, 'IME isComposing Escape must be ignored');

  // Open menu + modal + fullscreen -> Escape dismisses modal -> menu -> fullscreen -> undo buffer
  const modal = domById.get('harvest-audit-modal');
  const moreMenu = domById.get('wc-more-menu');
  modal.classList.remove('hidden');
  moreMenu.classList.remove('hidden');
  app.state.liveConsole.fullscreen = true;
  app.renderWorkspaceConsoleControls();
  assert.ok(domById.get('wc-composer-buffer-hint').innerHTML.includes('按两次'));

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(modal.classList.contains('hidden'), true);
  assert.ok(app.state.liveConsole._pendingSubmit, '1st Escape dismisses top modal');

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(moreMenu.classList.contains('hidden'), true);
  assert.ok(app.state.liveConsole._pendingSubmit, '2nd Escape closes wc-more-menu');

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole.fullscreen, false);
  assert.ok(app.state.liveConsole._pendingSubmit, '3rd Escape exits fullscreen');

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '等待缓冲的消息');

  // Switching to PTY while buffer is active cancels buffer, restores prompt, and prevents timer hijack
  await form.dispatchEvent({ type: 'submit', target: form });
  const ptyTimerId = app.state.liveConsole._pendingSubmit.timerId;
  await domById.get('wc-more-switch-pty').dispatchEvent({ type: 'click' });
  assert.equal(app.state.liveConsole.channel, 'pty');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(ptyTimerId), false);
  assert.equal(inp.value, '等待缓冲的消息');
  assert.equal(turnCalls.length, 0);

  // PTY mode sends RAW_STDIN immediately with zero buffer
  app.state.liveConsole.driverMode = 'PTY_CONSOLE';
  app.state.liveConsole.activeItemId = 'ITM-PTY';
  inp.value = 'ls -la';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(cmdCalls.length, 1);
  assert.equal(cmdCalls[0].body.payload.action, 'RAW_STDIN');
  assert.equal(cmdCalls[0].body.payload.input_text, 'ls -la');
  clearTimers();
});

test('Rapid consecutive submit auto-flushes buffered turn first and queues follow-up in FIFO order', async () => {
  const turnCalls = [];
  const { app, domById, setupActiveAcpWs } = createTurnRecallHarness({
    submitWorkspaceTurn: async (wsId, payload) => {
      turnCalls.push(payload.prompt);
      // Keep running so second prompt stays queued in queuedPrompts
      return await new Promise(() => {});
    },
  });

  setupActiveAcpWs('WS-FIFO', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  inp.value = '第一条消息';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.equal(app.state.liveConsole._pendingSubmit.text, '第一条消息');
  assert.equal(turnCalls.length, 0);

  inp.value = '第二条消息';
  await form.dispatchEvent({ type: 'submit', target: form });
  await new Promise(r => setImmediate(r));

  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.deepEqual(turnCalls, ['第一条消息']);
  assert.equal(app.state.liveConsole.queuedPrompts.length, 1);
  assert.equal(app.state.liveConsole.queuedPrompts[0].text, '第二条消息');
  assert.equal(app.state.liveConsole.queuedPrompts[0].sessionKey, 'main');
  assert.equal(app.state.liveConsole.queuedPrompts[0]._pendingWire, true);
  assert.equal(app.state.liveConsole.queuedPrompts[0]._localOnly, true);
  assert.ok(String(app.state.liveConsole.queuedPrompts[0].idempotencyKey || '').length > 0);
});

test('Upload failure recovery preserves order & previewUrl, enforces 20MB cap, and guards concurrent queue edits', async () => {
  let resolveUpload = null;
  let rejectUpload = null;
  let failMode = true;
  const { app, domById, revokedUrls, toasts, setupActiveAcpWs, clickAction, clearTimers } = createTurnRecallHarness({
    uploadWorkspaceChatAttachments: async () => {
      if (failMode) {
        return await new Promise((res, rej) => {
          rejectUpload = rej;
          setImmediate(() => rej(new Error('upload 500')));
        });
      }
      return await new Promise(res => {
        resolveUpload = res;
      });
    },
    submitWorkspaceTurn: async () => ({ epoch: 1, item_id: 'ITM-UP' }),
  });

  setupActiveAcpWs('WS-UP', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  // 1. Single buffered flush upload failure preserves previewUrl and restores text/att
  inp.value = 'msg1';
  app.state.liveConsole.pendingAttachments = [
    { id: 'u-1', file: { name: 'a.png', size: 1024, type: 'image/png' }, uploadedRef: null, isImg: true, previewUrl: 'blob:keep-on-err' },
  ];
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  assert.equal(inp.value, 'msg1');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.equal(app.state.liveConsole._uploadingAttachments, false);
  assert.equal(revokedUrls.includes('blob:keep-on-err'), false);

  // 2. Rapid submit Msg 2 while Msg 1 has local file -> Msg 1 fails -> chronological "msg1\nmsg2"
  await form.dispatchEvent({ type: 'submit', target: form });
  inp.value = 'msg2';
  app.state.liveConsole.pendingAttachments = [
    { id: 'u-2', file: { name: 'b.bin', size: 2048, type: 'application/octet-stream' }, uploadedRef: null, isImg: false, previewUrl: null },
  ];
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.equal(inp.value, 'msg1\nmsg2');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 2);

  // 3. 20MB cap warning on restore overflow (when composer already holds 15MB and recall restores 6MB)
  inp.value = '';
  app.state.liveConsole.pendingAttachments = [
    { id: 'big-1', file: { name: 'big1.bin', size: 15 * 1024 * 1024, type: 'application/octet-stream' }, uploadedRef: null, isImg: false, previewUrl: null },
  ];
  app.state.liveConsole.queuedPrompts = [
    {
      text: 'overflow text',
      attachments: [
        { rel_path: 'chat-attachments/x/big2.bin', filename: 'big2.bin', mime_type: 'application/octet-stream', size_bytes: 6 * 1024 * 1024 },
      ],
    },
  ];
  app.state.liveConsole.turnStreaming = true;
  await clickAction('wc-edit-queue', { idx: '0' });
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('20MB')));

  // 4. Busy-path upload in flight MUST NOT wipe composer restored by concurrent wc-edit-queue
  failMode = false;
  app.state.liveConsole.queuedPrompts = ['queue-restored'];
  app.state.liveConsole.pendingAttachments = [
    { id: 'u-3', file: { name: 'c.png', size: 1024, type: 'image/png' }, uploadedRef: null, isImg: true, previewUrl: 'blob:busy-up' },
  ];
  inp.value = 'busy-upload-prompt';
  const busySubmitP = form.dispatchEvent({ type: 'submit', target: form });
  await new Promise(r => setImmediate(r));
  assert.equal(app.state.liveConsole._uploadingAttachments, true);
  assert.equal(inp.value, '', 'busy path must snapshot & clear composer BEFORE awaiting upload');
  await clickAction('wc-edit-queue', { idx: '0' });
  assert.equal(inp.value, 'queue-restored');
  resolveUpload({ attachments: [{ rel_path: 'chat-attachments/x/c.png', filename: 'c.png', mime_type: 'image/png', size_bytes: 1024 }] });
  await busySubmitP;
  assert.equal(inp.value, 'queue-restored', 'completing background upload must not wipe recalled queue item');
  clearTimers();
});

test('Running turn recall: hides empty thinking turn, preserves side-effect turn without waiting placeholder, guards double-click & Stop button', async () => {
  const cmdCalls = [];
  let interruptMode = 'ok';
  let resolveInterrupt = null;
  let turnCounter = 0;
  const { app, domById, toasts, setupActiveAcpWs, getViewportHtml, clickAction, clearTimers } = createTurnRecallHarness({
    submitWorkspaceTurn: async () => {
      turnCounter += 1;
      return { epoch: 1, item_id: `ITM-${turnCounter}` };
    },
    sendWorkspaceInput: async (wsId, body) => {
      cmdCalls.push(body);
      if (interruptMode === 'fail') throw new Error('rpc down');
      if (interruptMode === 'deferred') {
        return await new Promise(res => {
          resolveInterrupt = res;
        });
      }
      return {};
    },
    getWorkspaceDetail: async wsId => ({
      workspace: { workspace_id: wsId, status: 'ACTIVE', version: 2 },
      items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }],
      tasks: [],
    }),
  });

  setupActiveAcpWs('WS-RUN', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  // 1. Flush Turn #1 with 1 uploaded attachment & thinking chunk ONLY -> recall hides completely
  const attRef = { rel_path: 'chat-attachments/k/err.png', filename: 'err.png', mime_type: 'image/png', size_bytes: 1024 };
  app.state.liveConsole.pendingAttachments = [
    { id: 'u1', file: null, uploadedRef: attRef, isImg: true, previewUrl: null },
  ];
  inp.value = '分析这段报错原因';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  await new Promise(r => setImmediate(r));

  app.ingestSessionUpdate({
    seq: 1,
    item_id: 'ITM-1',
    session_key: 'main',
    turn_index: 1,
    kind: 'AGENT_THOUGHT_CHUNK',
    payload: { text: '先思考一下...' },
  });
  app.renderConsoleOutput();
  assert.ok(getViewportHtml().includes('data-action="wc-recall-turn" data-turn="1"'));
  assert.equal(app.resolveSessionDisplayTurnCount('main'), 1);

  await clickAction('wc-recall-turn', { turn: '1' });
  assert.equal(cmdCalls.length, 1);
  assert.equal(cmdCalls[0].payload.action, 'INTERRUPT');
  assert.equal(inp.value, '分析这段报错原因');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.equal(app.state.liveConsole.pendingAttachments[0].uploadedRef.rel_path, 'chat-attachments/k/err.png');
  assert.ok(!getViewportHtml().includes('分析这段报错原因'), 'empty recalled turn must be completely hidden from viewport');
  assert.equal(app.resolveSessionDisplayTurnCount('main'), 0, 'display turn count must exclude hidden empty recalled turn');

  // Cancelled TURN_COMPLETED with error string must NOT un-hide empty recalled turn or mark WS BLOCKED
  app.ingestSessionUpdate({
    seq: 2,
    item_id: 'ITM-1',
    session_key: 'main',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'cancelled', error: 'ACP turn cancelled' },
  });
  app.renderConsoleOutput();
  assert.notEqual(app.state.liveConsole.wsStatus, 'BLOCKED');
  assert.ok(!getViewportHtml().includes('ACP turn cancelled'));
  assert.ok(!getViewportHtml().includes('分析这段报错原因'));

  // Late TOOL_CALL arriving for that recalled turn auto-unhides it WITHOUT "正在等待智能体响应..."
  app.ingestSessionUpdate({
    seq: 3,
    item_id: 'ITM-1',
    session_key: 'main',
    turn_index: 1,
    kind: 'TOOL_CALL',
    payload: { toolCallId: 'tc-late-1', title: 'Edit app.js', status: 'completed' },
  });
  app.renderConsoleOutput();
  const lateHtml = getViewportHtml();
  assert.ok(lateHtml.includes('分析这段报错原因'));
  assert.ok(lateHtml.includes('已撤回重编'));
  assert.ok(lateHtml.includes('已中止'));
  assert.ok(lateHtml.includes('未自动回滚工作区文件'));
  assert.ok(!lateHtml.includes('正在等待智能体响应'), 'completed/cancelled tools-only turn must NOT show waiting placeholder');
  assert.ok(!lateHtml.includes('data-action="wc-recall-turn"'));

  // 2. Side-effect turn recall WITH pre-existing prose + Stop button non-recall check + double-click & INTERRUPT failure
  setupActiveAcpWs('WS-SIDE', 'main');
  cmdCalls.length = 0;
  inp.value = '先改个文件';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  await new Promise(r => setImmediate(r));
  app.ingestSessionUpdate({
    seq: 10,
    item_id: 'ITM-2',
    session_key: 'main',
    turn_index: 1,
    kind: 'AGENT_MESSAGE_CHUNK',
    payload: { text: '已经修改了 1 个文件' },
  });
  app.renderConsoleOutput();

  // Clicking Stop (#wc-stop-turn-btn) sends INTERRUPT only without altering composer draft
  inp.value = '保留中的新输入';
  await domById.get('wc-stop-turn-btn').dispatchEvent({ type: 'click' });
  assert.equal(cmdCalls.length, 1);
  assert.equal(inp.value, '保留中的新输入');
  assert.ok(!getViewportHtml().includes('已撤回重编'));

  // Interrupt failure rolls back recall cleanly without overwriting composer
  interruptMode = 'fail';
  await clickAction('wc-recall-turn', { turn: '1' });
  assert.equal(inp.value, '保留中的新输入');
  assert.ok(toasts.some(t => t.isError && t.msg.includes('撤回中止失败')));
  assert.ok(getViewportHtml().includes('data-action="wc-recall-turn"'));

  // Deferred INTERRUPT: double-click only issues ONE INTERRUPT & hides recall button immediately
  interruptMode = 'deferred';
  inp.value = '';
  const p1 = clickAction('wc-recall-turn', { turn: '1' });
  assert.ok(!getViewportHtml().includes('data-action="wc-recall-turn"'), 'pending recall hides button to avoid double click');
  const p2 = clickAction('wc-recall-turn', { turn: '1' });
  assert.equal(cmdCalls.length, 3, 'double-click must not send duplicate INTERRUPT');
  resolveInterrupt({});
  await Promise.all([p1, p2]);
  assert.equal(inp.value, '先改个文件');
  assert.ok(getViewportHtml().includes('已撤回重编'));
  clearTimers();
});

test('In-flight POST /turns races, reconcile/state_changed guards, startup turn_index reuse, and queue/teardown parity', async () => {
  const capturedSignals = [];
  const cmdCalls = [];
  let postBehavior = 'abortable';
  let delayedResolve = null;
  let apiTurnSeq = 0;

  const { app, domById, pendingTimeouts, pendingIntervals, revokedUrls, toasts, setupActiveAcpWs, getViewportHtml, clickAction, emitSseEvent, clearTimers } =
    createTurnRecallHarness({
      submitWorkspaceTurn: (wsId, payload, reqOpts = {}) => {
        apiTurnSeq += 1;
        capturedSignals.push(reqOpts.signal || null);
        if (postBehavior === 'manual') {
          return new Promise(res => {
            delayedResolve = res;
          });
        }
        return new Promise((resolve, reject) => {
          if (reqOpts.signal) {
            reqOpts.signal.addEventListener('abort', () => {
              const e = new Error('aborted');
              e.name = 'AbortError';
              reject(e);
            });
          }
        });
      },
      sendWorkspaceInput: async (wsId, body) => {
        cmdCalls.push(body);
        return {};
      },
      getWorkspaceDetail: async wsId => ({
        workspace: { workspace_id: wsId, status: 'ACTIVE', version: 2 },
        items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }],
        tasks: [],
      }),
      getWorkspaceRuntime: async () => ({
        sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-1', turn_count: 1 }],
        executions: [],
      }),
      getWorkspaceEvents: async () => ({ events: [] }),
      getWorkspaceFiles: async () => ({ items: [] }),
    });

  setupActiveAcpWs('WS-RACE', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  // 1a. In-flight POST /turns recall on cold/PAUSED workspace + rapid Turn #2 does NOT clobber Turn #2
  app.state.liveConsole.interactive = false;
  inp.value = '第一条在途';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  assert.ok(app.state.liveConsole._sendingTurn);
  assert.equal(capturedSignals[0].aborted, false);

  await clickAction('wc-recall-turn', { turn: '1' });
  assert.equal(capturedSignals[0].aborted, true);
  assert.equal(inp.value, '第一条在途');
  assert.equal(app.state.liveConsole._sendingTurn, false);
  // Immediately submit Turn #2 before settling microtasks -> slot 1 reused & _sendingTurn stays true!
  inp.value = '第二条重发';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  assert.equal(app.state.liveConsole._sendingTurn, true);
  await new Promise(r => setImmediate(r));
  assert.equal(app.state.liveConsole._sendingTurn, true, 'Turn #1 abort must NOT clobber Turn #2 _sendingTurn');
  // Recall Turn #2 too -> server-accepted SSE for aborted Turn #2 stays hidden and triggers compensating INTERRUPT
  await clickAction('wc-recall-turn', { turn: '1' });
  await new Promise(r => setImmediate(r));
  assert.ok(!getViewportHtml().includes('发送失败'));
  assert.ok(!getViewportHtml().includes('第二条重发'));
  app.ingestSessionUpdate({
    seq: 20,
    item_id: 'ITM-LATE',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: '第二条重发' },
  });
  app.renderConsoleOutput();
  assert.ok(!getViewportHtml().includes('第二条重发'), 'server SSE for aborted empty recall must remain hidden');
  assert.ok(cmdCalls.some(c => c.payload?.action === 'INTERRUPT' && c.payload?.item_id === 'ITM-LATE'));

  // 1b. Delayed POST /turns resolve AFTER abort on interactive=false sends compensating INTERRUPT & never flips ACTIVE
  setupActiveAcpWs('WS-DELAY', 'main');
  app.state.liveConsole.interactive = false;
  app.state.liveConsole.wsStatus = 'PAUSED';
  postBehavior = 'manual';
  cmdCalls.length = 0;
  inp.value = '延迟响应在途';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  await clickAction('wc-recall-turn', { turn: '1' });
  delayedResolve({ epoch: 2, item_id: 'ITM-DELAYED' });
  await new Promise(r => setImmediate(r));
  assert.equal(app.state.liveConsole.wsStatus, 'PAUSED', 'late resolve after abort must not overwrite wsStatus to ACTIVE');
  assert.ok(cmdCalls.some(c => c.payload?.action === 'INTERRUPT' && c.payload?.item_id === 'ITM-DELAYED'));

  // 2. reconcileActiveAcpRuntimeState, PERMISSION_REQUEST, state_changed, and startup-cancel turn_index reuse
  setupActiveAcpWs('WS-RECON', 'main');
  postBehavior = 'abortable';
  cmdCalls.length = 0;
  const bucketR = app.state.liveConsole.turnsBySession.main;
  bucketR.turns[1] = {
    turnIndex: 1,
    userText: '启动期撤回轮',
    thoughtText: 'thinking...',
    assistantText: '',
    planEntries: [],
    execIds: [],
    itemId: 'ITM-1',
    completed: true,
    hasCompletionEvent: false,
    stopReason: 'cancelled',
  };
  bucketR.turnOrder = [1];
  app.state.liveConsole._recalledTurnsBySession = { main: { 1: { recalledAt: Date.now(), hadSideFx: false, pending: false } } };
  app.reconcileActiveAcpRuntimeState();
  assert.equal(bucketR.turns[1].completed, true, 'reconcileActiveAcpRuntimeState must NOT re-open recalled turn');
  assert.equal(app.state.liveConsole.turnStreaming, false);

  await app.connectConsoleSse();
  emitSseEvent('state_changed', {
    workspace_id: 'WS-RECON',
    workspace_status: 'BLOCKED',
    item_status: 'FAILED',
    active_item_id: 'ITM-1',
  });
  assert.equal(bucketR.turns[1].assistantText, '', 'state_changed failure must NOT inject synthetic error into empty recall');

  app.ingestSessionUpdate({
    seq: 30,
    item_id: 'ITM-1',
    session_key: 'main',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'cancelled', error: 'cancelled on startup' },
  });
  // Now user submits Turn #2 (optimistic slot 2), and backend reuses turn_index=1
  bucketR.turns[2] = {
    turnIndex: 2,
    userText: '重发新指令',
    thoughtText: '',
    assistantText: '',
    planEntries: [],
    execIds: [],
    itemId: '',
    completed: false,
    hasCompletionEvent: false,
    stopReason: '',
  };
  bucketR.turnOrder = [1, 2];
  app.ingestSessionUpdate({
    seq: 31,
    item_id: 'ITM-2',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: '重发新指令' },
  });
  app.renderConsoleOutput();
  assert.equal(bucketR.turns[2], undefined, 'ghost optimistic Turn #2 must be pruned when backend reuses turn_index=1');
  assert.equal(app.state.liveConsole._recalledTurnsBySession.main[1], undefined, 'stale recall marker must be cleared');
  assert.ok(getViewportHtml().includes('重发新指令'));
  assert.ok(!getViewportHtml().includes('已撤回重编'));

  // 3. Queue copy unification in BOTH bar & viewport + wc-cancel-queue toast
  app.state.liveConsole.turnStreaming = true;
  app.state.liveConsole.queuedPrompts = [{ text: '排队第一条', attachments: [] }, { text: '排队第二条', attachments: [] }];
  app.renderConsoleOutput();
  app.renderWorkspaceConsoleControls();
  const qBarHtml = domById.get('wc-prompt-queue-bar').innerHTML;
  const vpQHtml = getViewportHtml();
  for (const h of [qBarHtml, vpQHtml]) {
    assert.ok(h.includes('↩ 撤回编辑'));
    assert.ok(h.includes('>撤销<'));
    assert.ok(!h.includes('>取消<'));
  }

  inp.value = '';
  await clickAction('wc-edit-queue', { idx: '0' });
  assert.equal(inp.value, '排队第一条');
  assert.equal(app.state.liveConsole.queuedPrompts.length, 1);

  await clickAction('wc-cancel-queue', { idx: '0' });
  assert.equal(app.state.liveConsole.queuedPrompts.length, 0);
  assert.ok(toasts.some(t => t.msg.includes('已撤销该排队指令')));

  // 4. Teardown on wc-switch-running-session, switchConsoleSession, openWorkspaceFilesView, switchTab, openLiveConsole & closeLiveConsole
  setupActiveAcpWs('WS-TD', 'main');
  inp.value = '切运行会话前缓冲';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  await clickAction('wc-switch-running-session', { session: 'sub-run' });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(app.state.liveConsole.sessionKey, 'sub-run');
  assert.equal(inp.value, '切运行会话前缓冲');

  inp.value = '切会话前缓冲';
  await form.dispatchEvent({ type: 'submit', target: form });
  await app.switchConsoleSession('sub-1');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '切会话前缓冲');

  await form.dispatchEvent({ type: 'submit', target: form });
  const filesTimerId = app.state.liveConsole._pendingSubmit.timerId;
  await app.openWorkspaceFilesView('WS-TD');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(filesTimerId), false);
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), true);

  setupActiveAcpWs('WS-TD2', 'main');
  inp.value = '切标签页前缓冲';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  app.switchTab('workspaces');
  assert.equal(app.state.liveConsole._pendingSubmit, null);

  setupActiveAcpWs('WS-TD3', 'main');
  app.state.allWorkspaces.push({ workspace_id: 'WS-OTHER', name: 'Other', status: 'IDLE', version: 1, current_epoch: 1 });
  inp.value = '跨工作区切换前缓冲';
  await form.dispatchEvent({ type: 'submit', target: form });
  const prevToastLen = toasts.length;
  await app.openLiveConsole('WS-OTHER');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.ok(toasts.slice(prevToastLen).some(t => t.msg.includes('已取消待发送的缓冲指令')));
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), true);

  setupActiveAcpWs('WS-CLOSE', 'main');
  inp.value = '关闭前缓冲';
  app.state.liveConsole.pendingAttachments = [
    { id: 'cl-1', file: { name: 'x.png', size: 512, type: 'image/png' }, uploadedRef: null, isImg: true, previewUrl: 'blob:close-1' },
  ];
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  const closeBufTimerId = app.state.liveConsole._pendingSubmit.timerId;
  const closeBufTickId = app.state.liveConsole._pendingSubmit.tickId;
  app.closeLiveConsole();
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(closeBufTimerId), false);
  assert.equal(pendingIntervals.has(closeBufTickId), false);
  assert.equal(pendingIntervals.size, 0);
  assert.ok(revokedUrls.includes('blob:close-1'));
  clearTimers();
});
