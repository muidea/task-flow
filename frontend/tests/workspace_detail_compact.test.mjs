import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

const apiCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/api.js'), 'utf8');
const appCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');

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

function createDetailHarness(detailCalls) {
  const domById = new Map();
  const docListeners = {};
  const fetchedUrls = [];

  function createEl(tagName = 'div', id = '') {
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      value: '',
      checked: false,
      disabled: false,
      dataset: {},
      attributes: {},
      _innerHTML: '',
      _textContent: '',
      _listeners: {},
      _parsed: [],
      options: [],
      style: {},
      focus() {},
      scrollIntoView() {},
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        this._parsed = [];
        const re = /<(button|input|select|div|span)\b([^>]*)>/gi;
        let m;
        while ((m = re.exec(this._innerHTML)) !== null) {
          const attrs = m[2] || '';
          const idm = /\bid="([^"]+)"/.exec(attrs);
          const actm = /\bdata-action="([^"]+)"/.exec(attrs);
          const ch = createEl(m[1], idm ? idm[1] : '');
          if (actm) ch.dataset.action = actm[1];
          ch.attributes = {};
          if (actm) ch.attributes['data-action'] = actm[1];
          this._parsed.push(ch);
        }
      },
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
      appendChild() {},
      remove() {},
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
      },
      addEventListener(type, fn) {
        if (!this._listeners[type]) this._listeners[type] = [];
        this._listeners[type].push(fn);
      },
      querySelector(sel) {
        const all = this.querySelectorAll(sel);
        return all.length ? all[0] : null;
      },
      querySelectorAll(sel) {
        const mAct = /^\[data-action="([^"]+)"\]$/.exec(String(sel || '').trim());
        if (mAct) return this._parsed.filter(c => c.dataset.action === mAct[1]);
        const mId = /^#([a-zA-Z0-9_-]+)$/.exec(String(sel || '').trim());
        if (mId) return this._parsed.filter(c => c.id === mId[1]);
        return [];
      },
      async click() {
        for (const fn of this._listeners.click || []) await fn({ preventDefault() {}, target: this });
      },
    };
    el.classList = makeClassList(el);
    if (id) domById.set(id, el);
    return el;
  }

  for (const id of [
    'ws-detail-backdrop',
    'ws-detail-body',
    'ws-detail-title',
    'ws-detail-status',
    'ws-detail-sub',
    'ws-detail-console-btn',
    'toast-box',
  ]) {
    createEl('div', id);
  }

  const sandbox = {
    console,
    Date,
    Math,
    JSON,
    Number,
    String,
    Boolean,
    Array,
    Object,
    Map,
    Set,
    RegExp,
    Error,
    Promise,
    URLSearchParams,
    encodeURIComponent,
    decodeURIComponent,
    setTimeout: () => 0,
    clearTimeout: () => {},
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => cb(),
    localStorage: { getItem: () => '', setItem() {}, removeItem() {} },
    navigator: { clipboard: { writeText: async () => {} } },
    confirm: () => true,
    alert: () => {},
    fetch: async url => {
      fetchedUrls.push(String(url));
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({ ok: true }),
        text: async () => JSON.stringify({ ok: true }),
      };
    },
    document: {
      body: createEl('body', 'body'),
      documentElement: createEl('html', 'html'),
      getElementById: id => domById.get(id) || null,
      createElement: tag => createEl(tag),
      querySelector: () => null,
      querySelectorAll: () => [],
      addEventListener: (type, fn) => {
        if (!docListeners[type]) docListeners[type] = [];
        docListeners[type].push(fn);
      },
    },
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = { replaceState() {}, pushState() {} };
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};

  vm.createContext(sandbox);
  const apiSource = apiCodeRaw.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient');
  vm.runInContext(apiSource, sandbox, { filename: 'api.js' });
  const draftsSource = draftsCodeRaw.replace(
    /export\s+function\s+initDraftsModule/,
    'function initDraftsModule'
  );
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });
  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__compact = { state, api, openWsDetail, renderWsDetail, closeWsDetail, refreshData, TaskFlowApiClient };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  const { state, api, openWsDetail, renderWsDetail, closeWsDetail, refreshData } = sandbox.__compact;
  api.getWorkspaceContext = async () => null;
  api.getWorkspaceResources = async () => null;
  api.getOverview = async () => ({});
  api.getNodes = async () => [];
  api.getWorkspaces = async () => [];
  api.getMigrations = async () => [];
  api.getUpdateStatus = async () => null;
  api.getClusterAgentProfiles = async () => ({ profiles: [] });
  api.getResources = async () => [];
  api.getCredentials = async () => [];
  api.getWorkspaceDetail = async (wsId, opts = {}) => {
    detailCalls.push({ wsId, compact: Boolean(opts?.compact) });
    return {
      workspace: {
        workspace_id: wsId,
        name: 'Compact Demo',
        status: 'IDLE',
        priority: 'P2',
        required_slots: 1,
        disk_quota_mb: 1024,
        git_source: { source: 'BUILTIN_MANAGED' },
      },
      tasks: [
        {
          task_id: 'TSK-1',
          seq_order: 1,
          name: 'Stage 1',
          status: 'COMPLETED',
          progress_pct: 100,
        },
      ],
      items: [
        {
          item_id: 'ITM-REV-1',
          task_id: 'TSK-1',
          step_index: 1,
          name: '独立只读评审 r1',
          exec_type: 'ACP_REVIEW',
          driver_mode: 'ACP_AGENT',
          driver_config: {
            session_key: 'review-1',
            prompt: 'Review prompt preview without dollar prefix',
          },
          exec_command: '',
          status: 'COMPLETED',
          progress_pct: 100,
        },
      ],
      compact: Boolean(opts?.compact),
      items_truncated: false,
      total_items_count: 1,
    };
  };

  return { state, api, openWsDetail, renderWsDetail, closeWsDetail, refreshData, domById, docListeners, fetchedUrls };
}

test('Wave 1 P0-1 TaskFlowApiClient compact detail query and getTaskItem endpoint', async () => {
  const { api, fetchedUrls } = createDetailHarness([]);
  const client = new api.constructor('/api/v1');
  await client.getWorkspaceDetail('WS-1');
  await client.getWorkspaceDetail('WS-1', { compact: true });
  await client.getTaskItem('ITM-42');

  assert.equal(fetchedUrls[0], '/api/v1/workspaces/WS-1');
  assert.equal(fetchedUrls[1], '/api/v1/workspaces/WS-1?compact=true');
  assert.equal(fetchedUrls[2], '/api/v1/items/ITM-42');
});

test('Wave 1 P0-1 renderWsDetail handles empty ACP exec_command, truncated banner, and reset on close', async () => {
  const detailCalls = [];
  const { state, renderWsDetail, closeWsDetail, domById } = createDetailHarness(detailCalls);
  state.openWsId = 'WS-1';
  state.wdShowAllItems = false;
  state.wsDetail = {
    workspace: {
      workspace_id: 'WS-1',
      name: 'Compact Demo',
      status: 'IDLE',
      priority: 'P2',
      required_slots: 1,
      disk_quota_mb: 1024,
      git_source: { source: 'BUILTIN_MANAGED' },
    },
    tasks: [
      {
        task_id: 'TSK-1',
        seq_order: 1,
        name: 'Stage 1',
        status: 'COMPLETED',
        progress_pct: 100,
      },
    ],
    items: [
      {
        item_id: 'ITM-REV-1',
        task_id: 'TSK-1',
        step_index: 1,
        name: '独立只读评审 r1',
        exec_type: 'ACP_REVIEW',
        driver_mode: 'ACP_AGENT',
        driver_config: {
          session_key: 'review-1',
          prompt: 'Review prompt preview without dollar prefix',
        },
        exec_command: '',
        status: 'COMPLETED',
        progress_pct: 100,
      },
    ],
    compact: true,
    items_truncated: true,
    total_items_count: 164,
  };

  renderWsDetail();
  const body = domById.get('ws-detail-body');
  assert.ok(body.innerHTML.includes('id="wd-items-truncated-banner"'));
  assert.ok(body.innerHTML.includes('164'));
  assert.ok(body.innerHTML.includes('Review prompt preview without dollar prefix'));
  assert.equal(body.innerHTML.includes('$ </span>'), false);

  const loadFullBtn = body.querySelector('[data-action="wd-load-full-items"]');
  assert.ok(loadFullBtn);
  await loadFullBtn.click();
  assert.equal(state.wdShowAllItems, true);
  assert.deepEqual(detailCalls, [{ wsId: 'WS-1', compact: false }]);
  assert.equal(body.innerHTML.includes('id="wd-items-truncated-banner"'), false);

  closeWsDetail();
  assert.equal(state.wdShowAllItems, false);
  assert.equal(state.openWsId, null);
});

test('Wave 1 P0-1 openWsDetail resets wdShowAllItems on ws switch, load-full failure stays compact, and edit-item hydrates terminal item', async () => {
  const detailCalls = [];
  const fetchedItemIds = [];
  const { state, api, openWsDetail, renderWsDetail, domById, docListeners } =
    createDetailHarness(detailCalls);

  // 1. Switching from WS-A (wdShowAllItems=true) directly to WS-B resets wdShowAllItems & requests compact=true.
  state.openWsId = 'WS-A';
  state.wdShowAllItems = true;
  state.wdEditingItemId = 'ITM-OLD';
  await openWsDetail('WS-B');
  assert.equal(state.openWsId, 'WS-B');
  assert.equal(state.wdShowAllItems, false);
  assert.equal(state.wdEditingItemId, null);
  assert.deepEqual(detailCalls, [{ wsId: 'WS-B', compact: true }]);

  // 2. Rejecting wd-load-full-items keeps wdShowAllItems=false and re-enables button.
  state.wsDetail = {
    workspace: {
      workspace_id: 'WS-B',
      name: 'Compact B',
      status: 'IDLE',
      priority: 'P2',
      required_slots: 1,
      disk_quota_mb: 1024,
      git_source: { source: 'BUILTIN_MANAGED' },
    },
    tasks: [
      {
        task_id: 'TSK-1',
        seq_order: 1,
        name: 'Stage 1',
        status: 'COMPLETED',
        progress_pct: 100,
      },
    ],
    items: [
      {
        item_id: 'ITM-TERM-1',
        task_id: 'TSK-1',
        step_index: 1,
        name: '长命令历史项',
        exec_type: 'SHELL',
        driver_mode: 'PTY_CONSOLE',
        exec_command: 'echo truncated…',
        status: 'COMPLETED',
        progress_pct: 100,
      },
    ],
    compact: true,
    items_truncated: true,
    total_items_count: 50,
  };
  api.getWorkspaceDetail = async (wsId, opts = {}) => {
    detailCalls.push({ wsId, compact: Boolean(opts?.compact) });
    throw new Error('network failed');
  };
  renderWsDetail();
  const body = domById.get('ws-detail-body');
  const loadFullBtn = body.querySelector('[data-action="wd-load-full-items"]');
  assert.ok(loadFullBtn);
  await loadFullBtn.click();
  assert.equal(state.wdShowAllItems, false);
  assert.equal(loadFullBtn.disabled, false);
  assert.equal(loadFullBtn.textContent, '加载全部历史项');

  // 3. Clicking edit-item on a compacted terminal item fetches full item via getTaskItem before opening form.
  const fullCmd = 'echo FULL_UNTRUNCATED_COMMAND_PAYLOAD_12345';
  api.getTaskItem = async itemId => {
    fetchedItemIds.push(itemId);
    return {
      ...state.wsDetail.items[0],
      exec_command: fullCmd,
    };
  };
  const editBtn = {
    dataset: { action: 'edit-item', id: 'ITM-TERM-1' },
    disabled: false,
    closest: sel => (sel === '[data-action]' ? editBtn : null),
  };
  for (const fn of docListeners.click || []) {
    await fn({ target: editBtn, preventDefault() {} });
  }
  assert.deepEqual(fetchedItemIds, ['ITM-TERM-1']);
  assert.equal(state.wdEditingItemId, 'ITM-TERM-1');
  assert.ok(body.innerHTML.includes(fullCmd));
  assert.equal(body.innerHTML.includes('echo truncated…'), false);
});

test('RCY-4DA1FCE385B7 F-01: refreshData polling does not cancel full-items load or terminal edit-item hydration', async () => {
  const detailCalls = [];
  const { state, api, renderWsDetail, closeWsDetail, refreshData, domById, docListeners } =
    createDetailHarness(detailCalls);

  state.openWsId = 'WS-RACE';
  state.wdShowAllItems = false;
  state.wsDetail = {
    workspace: {
      workspace_id: 'WS-RACE',
      name: 'Race Demo',
      status: 'IDLE',
      priority: 'P2',
      required_slots: 1,
      disk_quota_mb: 1024,
      git_source: { source: 'BUILTIN_MANAGED' },
    },
    tasks: [
      {
        task_id: 'TSK-1',
        seq_order: 1,
        name: 'Stage 1',
        status: 'COMPLETED',
        progress_pct: 100,
      },
    ],
    items: [
      {
        item_id: 'ITM-TERM',
        task_id: 'TSK-1',
        step_index: 1,
        name: '终态命令',
        exec_type: 'SHELL',
        driver_mode: 'PTY_CONSOLE',
        exec_command: 'echo truncated…',
        status: 'COMPLETED',
        progress_pct: 100,
      },
      {
        item_id: 'ITM-READY',
        task_id: 'TSK-1',
        step_index: 2,
        name: '就绪命令',
        exec_type: 'SHELL',
        driver_mode: 'PTY_CONSOLE',
        exec_command: 'echo ready',
        status: 'READY',
        progress_pct: 0,
      },
    ],
    compact: true,
    items_truncated: true,
    total_items_count: 80,
  };

  // 1. Slow wd-load-full-items must survive concurrent refreshData().
  let resolveFull;
  api.getWorkspaceDetail = (wsId, opts = {}) => {
    detailCalls.push({ wsId, compact: Boolean(opts?.compact) });
    if (!opts?.compact) {
      return new Promise(resolve => {
        resolveFull = resolve;
      });
    }
    return Promise.resolve(state.wsDetail);
  };
  renderWsDetail();
  const body = domById.get('ws-detail-body');
  const loadFullBtn = body.querySelector('[data-action="wd-load-full-items"]');
  assert.ok(loadFullBtn);
  const fullLoadPromise = loadFullBtn.click();
  const seqDuringFull = state.wdDetailReqSeq;
  assert.equal(state.wdLoadingFullItems, true);

  await refreshData();
  assert.equal(state.wdDetailReqSeq, seqDuringFull);
  assert.deepEqual(detailCalls, [{ wsId: 'WS-RACE', compact: false }]);

  resolveFull({
    ...state.wsDetail,
    compact: false,
    items_truncated: false,
    items: [
      { ...state.wsDetail.items[0], exec_command: 'echo FULL_LOADED' },
      state.wsDetail.items[1],
    ],
  });
  await fullLoadPromise;
  assert.equal(state.wdLoadingFullItems, false);
  assert.equal(state.wdShowAllItems, true);
  assert.ok(body.innerHTML.includes('echo FULL_LOADED'));

  // 2. Slow edit-item hydration on compacted terminal item must survive concurrent refreshData().
  state.wdShowAllItems = false;
  state.wsDetail = {
    ...state.wsDetail,
    compact: true,
    items_truncated: true,
    items: [
      { ...state.wsDetail.items[0], exec_command: 'echo truncated…' },
      state.wsDetail.items[1],
    ],
  };
  detailCalls.length = 0;
  let resolveItem;
  api.getTaskItem = () =>
    new Promise(resolve => {
      resolveItem = resolve;
    });
  const termEditBtn = {
    dataset: { action: 'edit-item', id: 'ITM-TERM' },
    disabled: false,
    closest: sel => (sel === '[data-action]' ? termEditBtn : null),
  };
  const hydratePromises = (docListeners.click || []).map(fn =>
    fn({ target: termEditBtn, preventDefault() {} })
  );
  const seqDuringHydrate = state.wdDetailReqSeq;
  assert.equal(state.wdHydratingItemId, 'ITM-TERM');

  await refreshData();
  assert.equal(state.wdDetailReqSeq, seqDuringHydrate);
  assert.deepEqual(detailCalls, []);

  resolveItem({
    ...state.wsDetail.items[0],
    exec_command: 'echo HYDRATED_FULL_COMMAND',
  });
  await Promise.all(hydratePromises);
  assert.equal(state.wdHydratingItemId, null);
  assert.equal(state.wdEditingItemId, 'ITM-TERM');
  assert.ok(body.innerHTML.includes('echo HYDRATED_FULL_COMMAND'));

  // 3. Non-terminal edit-item and cancel-edit-item both advance wdDetailReqSeq.
  const seqBeforeCancel = state.wdDetailReqSeq;
  const cancelBtn = {
    dataset: { action: 'cancel-edit-item' },
    disabled: false,
    closest: sel => (sel === '[data-action]' ? cancelBtn : null),
  };
  for (const fn of docListeners.click || []) {
    await fn({ target: cancelBtn, preventDefault() {} });
  }
  assert.ok(state.wdDetailReqSeq > seqBeforeCancel);
  assert.equal(state.wdEditingItemId, null);
  assert.equal(state.wdHydratingItemId, null);

  const seqBeforeReadyEdit = state.wdDetailReqSeq;
  const readyEditBtn = {
    dataset: { action: 'edit-item', id: 'ITM-READY' },
    disabled: false,
    closest: sel => (sel === '[data-action]' ? readyEditBtn : null),
  };
  for (const fn of docListeners.click || []) {
    await fn({ target: readyEditBtn, preventDefault() {} });
  }
  assert.ok(state.wdDetailReqSeq > seqBeforeReadyEdit);
  assert.equal(state.wdEditingItemId, 'ITM-READY');

  closeWsDetail();
  assert.equal(state.wdLoadingFullItems, false);
  assert.equal(state.wdHydratingItemId, null);
});
