import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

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
      addEventListener() {}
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
        ingestSessionUpdate,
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
    app.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY' }];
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
      _pendingSubmit: null,
      _submitAbortCtrl: null,
      _submitAbortTurnKey: null,
      _submitAbortRecalled: false,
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
  };
}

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

  // Buffer active: zero API calls, composer cleared, buffer hint + dashed card rendered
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
  const vpBufHtml = getViewportHtml();
  assert.ok(vpBufHtml.includes('检查 patch_draft 守卫边界'));
  assert.ok(vpBufHtml.includes('data-action="wc-flush-pending-submit"'));
  assert.ok(vpBufHtml.includes('data-action="wc-undo-pending-submit"'));

  // Clicking undo restores text + local attachment WITHOUT revoking previewUrl and WITHOUT API calls
  await clickAction('wc-undo-pending-submit');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(bufTimerId), false);
  assert.equal(pendingIntervals.has(bufTickId), false);
  assert.equal(pendingIntervals.size, 0);
  assert.equal(inp.value, '检查 patch_draft 守卫边界');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.equal(revokedUrls.length, 0, 'restored attachment must preserve live previewUrl');
  assert.equal(uploadCalls.length, 0);
  assert.equal(turnCalls.length, 0);
  assert.equal(domById.get('wc-composer-buffer-hint').classList.contains('hidden'), true);
  assert.ok(!getViewportHtml().includes('检查 patch_draft 守卫边界'));

  // Re-submit and undo via Escape (once fullscreen/modals are closed)
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '检查 patch_draft 守卫边界');

  // Re-submit and click "立即发送" -> uploads once, revokes local previewUrl, and submits turn
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  await new Promise(r => setImmediate(r));
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(uploadCalls.length, 1);
  assert.equal(turnCalls.length, 1);
  assert.equal(turnCalls[0].payload.prompt, '检查 patch_draft 守卫边界');
  assert.equal(turnCalls[0].payload.attachments.length, 1);
  assert.deepEqual(revokedUrls, ['blob:local-shot-1']);
});

test('Escape z-order closes modal/fullscreen before undoing buffer, and PTY bypasses buffer completely', async () => {
  const cmdCalls = [];
  const { app, domById, sandbox, setupActiveAcpWs, toasts } = createTurnRecallHarness({
    sendWorkspaceInput: async (wsId, body) => {
      cmdCalls.push({ wsId, body });
      return {};
    },
  });

  setupActiveAcpWs('WS-ESC', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');
  inp.value = '等待缓冲的消息';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);

  // Open a modal + fullscreen -> 1st Escape closes modal, 2nd exits fullscreen, 3rd undoes buffer
  const modal = domById.get('harvest-audit-modal');
  modal.classList.remove('hidden');
  app.state.liveConsole.fullscreen = true;

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(modal.classList.contains('hidden'), true);
  assert.ok(app.state.liveConsole._pendingSubmit, '1st Escape must only dismiss top modal');

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole.fullscreen, false);
  assert.ok(app.state.liveConsole._pendingSubmit, '2nd Escape must exit fullscreen first');

  await sandbox.document.dispatchEvent({ type: 'keydown', key: 'Escape', isComposing: false });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '等待缓冲的消息');

  // PTY mode sends RAW_STDIN immediately with zero buffer
  app.state.liveConsole.channel = 'pty';
  app.state.liveConsole.driverMode = 'PTY_CONSOLE';
  app.state.liveConsole.activeItemId = 'ITM-PTY';
  inp.value = 'ls -la';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(cmdCalls.length, 1);
  assert.equal(cmdCalls[0].body.payload.action, 'RAW_STDIN');
  assert.equal(cmdCalls[0].body.payload.input_text, 'ls -la');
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
  assert.deepEqual(Array.from(app.state.liveConsole.queuedPrompts), ['第二条消息']);
});

test('Running turn recall: hides empty thinking turn, preserves side-effect turn with warning, and late TOOL_CALL un-hides safely', async () => {
  const cmdCalls = [];
  let turnCounter = 0;
  const { app, domById, setupActiveAcpWs, getViewportHtml, clickAction } = createTurnRecallHarness({
    submitWorkspaceTurn: async (wsId, payload) => {
      turnCounter += 1;
      return { epoch: 1, item_id: `ITM-${turnCounter}` };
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
  });

  setupActiveAcpWs('WS-RUN', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  // Flush Turn #1 with 1 uploaded attachment & thinking chunk ONLY (zero prose, zero tools)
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

  // Recall empty turn #1 -> INTERRUPT sent, prompt+uploadedRef restored, turn COMPLETELY hidden
  await clickAction('wc-recall-turn', { turn: '1' });
  assert.equal(cmdCalls.length, 1);
  assert.equal(cmdCalls[0].payload.action, 'INTERRUPT');
  assert.equal(inp.value, '分析这段报错原因');
  assert.equal(app.state.liveConsole.pendingAttachments.length, 1);
  assert.equal(app.state.liveConsole.pendingAttachments[0].uploadedRef.rel_path, 'chat-attachments/k/err.png');
  assert.ok(!getViewportHtml().includes('分析这段报错原因'), 'empty recalled turn must be completely hidden from viewport');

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

  // Late TOOL_CALL arriving for that recalled turn must auto-unhide it with side-effect warning!
  app.ingestSessionUpdate({
    seq: 3,
    item_id: 'ITM-1',
    session_key: 'main',
    turn_index: 1,
    kind: 'TOOL_CALL',
    payload: {
      toolCallId: 'tc-late-1',
      title: 'Edit app.js',
      status: 'completed',
    },
  });
  app.renderConsoleOutput();
  const lateHtml = getViewportHtml();
  assert.ok(lateHtml.includes('分析这段报错原因'), 'late TOOL_CALL must un-hide turn to prevent hiding side-effects');
  assert.ok(lateHtml.includes('已撤回重编'));
  assert.ok(lateHtml.includes('已中止'));
  assert.ok(lateHtml.includes('未自动回滚工作区文件'));
});

test('In-flight POST /turns recall aborts AbortController without optimisticFailed, and queue labels & teardown stay consistent', async () => {
  let capturedSignal = null;
  let rejectSubmit = null;
  const cmdCalls = [];
  const { app, domById, pendingTimeouts, pendingIntervals, revokedUrls, setupActiveAcpWs, getViewportHtml, clickAction } =
    createTurnRecallHarness({
      submitWorkspaceTurn: (wsId, payload, reqOpts = {}) => {
        capturedSignal = reqOpts.signal || null;
        return new Promise((resolve, reject) => {
          rejectSubmit = reject;
          if (capturedSignal) {
            capturedSignal.addEventListener('abort', () => {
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
    });

  setupActiveAcpWs('WS-ABORT', 'main');
  const inp = domById.get('wc-composer-input');
  const form = domById.get('wc-composer-form');

  // 1. Submit & flush -> pending POST /turns in flight
  inp.value = '在途请求测试';
  await form.dispatchEvent({ type: 'submit', target: form });
  await clickAction('wc-flush-pending-submit');
  assert.ok(app.state.liveConsole._sendingTurn);
  assert.ok(capturedSignal && capturedSignal.aborted === false);

  // Recall while POST /turns is in flight
  await clickAction('wc-recall-turn', { turn: '1' });
  await new Promise(r => setImmediate(r));
  assert.equal(capturedSignal.aborted, true);
  assert.equal(inp.value, '在途请求测试');
  assert.equal(app.state.liveConsole._sendingTurn, false);
  assert.ok(!getViewportHtml().includes('发送失败'));
  assert.ok(!getViewportHtml().includes('在途请求测试'));

  // 2. Queue copy unification (`↩ 撤回编辑` / `撤销`) & `wc-edit-queue` restoration
  app.state.liveConsole.turnStreaming = true;
  app.state.liveConsole.queuedPrompts = [{ text: '排队第一条', attachments: [] }];
  app.renderConsoleOutput();
  app.renderWorkspaceConsoleControls();
  const qBarHtml = domById.get('wc-prompt-queue-bar').innerHTML;
  assert.ok(qBarHtml.includes('↩ 撤回编辑'));
  assert.ok(qBarHtml.includes('>撤销<'));
  assert.ok(!qBarHtml.includes('>取消<'));

  inp.value = '';
  await clickAction('wc-edit-queue', { idx: '0' });
  assert.equal(inp.value, '排队第一条');
  assert.equal(app.state.liveConsole.queuedPrompts.length, 0);

  // 3. Teardown on switchConsoleSession restores buffer; closeLiveConsole revokes local previewUrls
  app.state.liveConsole.turnStreaming = false;
  inp.value = '切会话前缓冲';
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  await app.switchConsoleSession('sub-1');
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(inp.value, '切会话前缓冲');

  app.state.liveConsole.pendingAttachments = [
    { id: 'cl-1', file: { name: 'x.png', size: 512, type: 'image/png' }, uploadedRef: null, isImg: true, previewUrl: 'blob:close-1' },
  ];
  await form.dispatchEvent({ type: 'submit', target: form });
  assert.ok(app.state.liveConsole._pendingSubmit);
  const closeBufTimerId = app.state.liveConsole._pendingSubmit.timerId;
  const closeBufTickId = app.state.liveConsole._pendingSubmit.tickId;
  assert.ok(pendingTimeouts.has(closeBufTimerId));
  assert.ok(pendingIntervals.has(closeBufTickId));
  app.closeLiveConsole();
  assert.equal(app.state.liveConsole._pendingSubmit, null);
  assert.equal(pendingTimeouts.has(closeBufTimerId), false);
  assert.equal(pendingIntervals.has(closeBufTickId), false);
  assert.equal(pendingIntervals.size, 0);
  assert.ok(revokedUrls.includes('blob:close-1'));
});
