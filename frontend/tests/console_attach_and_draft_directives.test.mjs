import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

const appCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createDirectiveAndAttachHarness() {
  const domById = new Map();
  const toasts = [];

  function makeClassList(el) {
    return {
      add(...cls) {
        const set = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && set.add(c));
        el.className = Array.from(set).join(' ');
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
          if (this.contains(c)) { this.remove(c); return false; }
          this.add(c); return true;
        }
        if (force) { this.add(c); return true; }
        this.remove(c); return false;
      },
    };
  }

  function createEl(tagName = 'div', id = '') {
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      attributes: {},
      dataset: {},
      style: {},
      value: '',
      checked: false,
      disabled: false,
      children: [],
      _innerHTML: '',
      _textContent: '',
      get innerHTML() { return this._innerHTML; },
      set innerHTML(v) { this._innerHTML = String(v ?? ''); },
      get textContent() { return this._textContent; },
      set textContent(v) { this._textContent = String(v ?? ''); },
      appendChild(child) {
        this.children.push(child);
        if (id === 'toast-box') {
          toasts.push({
            msg: child.textContent,
            isError: String(child.className || '').includes('bg-rose-700'),
          });
        }
        return child;
      },
      remove() {},
      getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null; },
      setAttribute(k, v) { this.attributes[k] = String(v); },
      addEventListener() {},
      dispatchEvent() {},
      closest() { return null; },
      querySelector() { return null; },
      querySelectorAll() { return []; },
    };
    el.classList = makeClassList(el);
    return el;
  }

  const tagWithIdRe = /<([a-zA-Z0-9-]+)([^>]*\bid="([a-zA-Z0-9_-]+)"[^>]*)>/g;
  let im;
  while ((im = tagWithIdRe.exec(indexHtmlRaw)) !== null) {
    const [, tName, , idVal] = im;
    if (!domById.has(idVal)) domById.set(idVal, createEl(tName, idVal));
  }
  if (!domById.has('toast-box')) domById.set('toast-box', createEl('div', 'toast-box'));

  let blobId = 1;
  class MockBlob {
    constructor(parts = [], opts = {}) {
      this.parts = parts;
      this.type = opts.type || '';
      this.size = 0;
    }
  }

  const sandbox = {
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
    Blob: MockBlob,
    URL: {
      createObjectURL: b => `blob:mock/${blobId++}:${b?.type || ''}`,
      revokeObjectURL: () => {},
    },
    navigator: { clipboard: { writeText: async () => {} } },
    localStorage: {
      _m: {},
      getItem(k) { return this._m[k] || null; },
      setItem(k, v) { this._m[k] = String(v); },
      removeItem(k) { delete this._m[k]; },
    },
    setTimeout: () => 1,
    clearTimeout: () => {},
    setInterval: () => 1,
    clearInterval: () => {},
    requestAnimationFrame: () => 1,
    cancelAnimationFrame: () => {},
    confirm: () => true,
    EventSource: class { addEventListener() {} close() {} },
    document: {
      body: createEl('body', ''),
      hidden: false,
      activeElement: null,
      createElement: t => createEl(t, ''),
      getElementById: id => domById.get(id) || null,
      querySelector: sel => (sel.startsWith('#') ? domById.get(sel.slice(1)) || null : null),
      querySelectorAll: () => [],
      addEventListener() {},
    },
    window: null,
    Event: class Event { constructor(t) { this.type = t; } },
    TaskFlowApiClient: class MockApi {},
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = { replaceState() {}, pushState() {} };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};

  vm.createContext(sandbox);

  const draftsSource = draftsCodeRaw
    .replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule')
    .replace(
      /return\s*\{\s*loadDraftsView,/,
      'globalThis.__draftHooks = { stripDraftPreviewMarkdown, resolveQcWorkspaceQuery, parseQcDirectives };\n  return {\n    loadDraftsView,'
    );
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });

  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__appHooks = { state, evaluateNodeOnlineForAttach, getConsoleAttachCapability, addConsolePendingFiles, clearConsolePendingAttachments };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  assert.ok(sandbox.__draftHooks, 'failed to attach __draftHooks from drafts.js');
  assert.ok(sandbox.__appHooks, 'failed to attach __appHooks from app.js');

  return {
    app: sandbox.__appHooks,
    drafts: sandbox.__draftHooks,
    toasts,
  };
}

test('evaluateNodeOnlineForAttach and getConsoleAttachCapability rely on admin_status & health_status, not legacy node.status', () => {
  const { app, toasts } = createDirectiveAndAttachHarness();
  const { state } = app;

  // WorkerNodeView does NOT expose node.status
  const onlineNode = { node_id: 'node-a', admin_status: 'ONLINE', health_status: 'HEALTHY', tunnel_connected: true };
  const onlineRes = app.evaluateNodeOnlineForAttach(onlineNode, 'node-a', true);
  assert.equal(onlineRes.ok, true);
  assert.equal(onlineRes.reason, '');

  // Before nodesLoaded=true on initial deep-link boot, optimistic allow
  const unloadedRes = app.evaluateNodeOnlineForAttach(null, 'node-a', false);
  assert.equal(unloadedRes.ok, true);
  assert.equal(unloadedRes.reason, '');
  // Once loaded, missing node fails clearly
  const missingRes = app.evaluateNodeOnlineForAttach(null, 'node-a', true);
  assert.equal(missingRes.ok, false);
  assert.match(missingRes.reason, /未在节点列表中找到或已下线/);

  // Various unavailable states
  const draining = app.evaluateNodeOnlineForAttach({ node_id: 'node-a', admin_status: 'DRAINING', health_status: 'HEALTHY' }, 'node-a', true);
  assert.equal(draining.ok, false);
  assert.match(draining.reason, /DRAINING\/HEALTHY/);

  const offline = app.evaluateNodeOnlineForAttach({ node_id: 'node-a', admin_status: 'OFFLINE', health_status: 'HEALTHY' }, 'node-a', true);
  assert.equal(offline.ok, false);
  assert.match(offline.reason, /OFFLINE\/HEALTHY/);

  const suspect = app.evaluateNodeOnlineForAttach({ node_id: 'node-a', admin_status: 'ONLINE', health_status: 'SUSPECT' }, 'node-a', true);
  assert.equal(suspect.ok, false);
  assert.match(suspect.reason, /ONLINE\/SUSPECT/);

  const unreachable = app.evaluateNodeOnlineForAttach({ node_id: 'node-a', admin_status: 'ONLINE', health_status: 'UNREACHABLE' }, 'node-a', true);
  assert.equal(unreachable.ok, false);
  assert.match(unreachable.reason, /ONLINE\/UNREACHABLE/);

  // getConsoleAttachCapability end-to-end state combinations
  state.liveConsole.open = true;
  state.liveConsole.wsId = 'WS-1';
  state.liveConsole.channel = 'pty';
  assert.equal(app.getConsoleAttachCapability().ok, false);

  state.liveConsole.channel = 'acp';
  state.allWorkspaces = [{ workspace_id: 'WS-1', status: 'MIGRATING', assigned_node_id: 'node-a' }];
  state.liveConsole.wsStatus = 'MIGRATING';
  assert.match(app.getConsoleAttachCapability().reason, /迁移中/);

  state.allWorkspaces = [{ workspace_id: 'WS-1', status: 'UNBOUND', assigned_node_id: null }];
  state.liveConsole.wsStatus = 'UNBOUND';
  assert.match(app.getConsoleAttachCapability().reason, /尚未绑定运行节点/);

  state.allWorkspaces = [{ workspace_id: 'WS-1', status: 'ACTIVE', assigned_node_id: 'node-a' }];
  state.liveConsole.wsStatus = 'ACTIVE';
  state.nodesLoaded = true;
  state.nodes = [onlineNode];
  assert.equal(app.getConsoleAttachCapability().ok, true);

  // Re-entrancy guard during active upload + file count/size validation
  state.liveConsole._uploadingAttachments = true;
  app.addConsolePendingFiles([{ name: 'late.png', type: 'image/png', size: 128 }]);
  assert.equal(state.liveConsole.pendingAttachments.length, 0);
  assert.match(toasts.at(-1).msg, /正在上传中/);
  assert.equal(toasts.at(-1).isError, true);

  state.liveConsole._uploadingAttachments = false;
  app.addConsolePendingFiles([
    { name: 'too-big.png', type: 'image/png', size: 11 * 1024 * 1024 },
    { name: 'ok.png', type: 'image/png', size: 1024 },
  ]);
  assert.equal(state.liveConsole.pendingAttachments.length, 1);
  assert.equal(state.liveConsole.pendingAttachments[0].file.name, 'ok.png');

  // Enforces max 5 attachments per turn
  app.clearConsolePendingAttachments();
  app.addConsolePendingFiles(
    Array.from({ length: 6 }, (_, idx) => ({
      name: `f${idx + 1}.png`,
      type: 'image/png',
      size: 512,
    }))
  );
  assert.equal(state.liveConsole.pendingAttachments.length, 5);
  assert.match(toasts.at(-1).msg, /单次最多附带 5 个文件/);

  // Enforces max 20MB total payload per turn
  app.clearConsolePendingAttachments();
  app.addConsolePendingFiles([
    { name: 'p1.bin', type: 'application/octet-stream', size: 8 * 1024 * 1024 },
    { name: 'p2.bin', type: 'application/octet-stream', size: 8 * 1024 * 1024 },
    { name: 'p3.bin', type: 'application/octet-stream', size: 8 * 1024 * 1024 },
  ]);
  assert.equal(state.liveConsole.pendingAttachments.length, 2);
  assert.match(toasts.at(-1).msg, /单次附件总大小不能超过 20MB/);
});

test('parseQcDirectives & resolveQcWorkspaceQuery support @/# quoted names, bang dispatch, conflict/ambiguity & fence isolation', () => {
  const { drafts } = createDirectiveAndAttachHarness();
  const wsList = [
    { workspace_id: 'WS-20261208-30A0A3', name: 'taskflow 软件开发', work_dir: 'WS-20261208-30A0A3', routing_keywords: ['taskflow'] },
    { workspace_id: 'WS-20261210-111111', name: '前端组件库 A', work_dir: 'ui-a', routing_keywords: ['ui'] },
    { workspace_id: 'WS-20261210-222222', name: '前端组件库 B', work_dir: 'ui-b', routing_keywords: ['ui'] },
  ];

  // Quoted workspace name with spaces + priority
  const p1 = drafts.parseQcDirectives('@"taskflow 软件开发" !P1 优化任务执行效率', wsList);
  assert.equal(p1.resolvedWorkspace?.workspace_id, 'WS-20261208-30A0A3');
  assert.equal(p1.prefixDirectExecute, true);
  assert.equal(p1.explicitPriority, 'P1');
  assert.equal(p1.hasConflict, false);

  // Hash + trailing bang + !acp mode
  const p2 = drafts.parseQcDirectives('#WS-20261208-30A0A3! !acp 立即核对交互', wsList);
  assert.equal(p2.resolvedWorkspace?.workspace_id, 'WS-20261208-30A0A3');
  assert.equal(p2.prefixDirectExecute, true);
  assert.equal(p2.cmdMode, 'ACP_TURN');

  // Hash without bang only binds workspace without auto-dispatch
  const p3 = drafts.parseQcDirectives('#taskflow 仅绑定待审视', wsList);
  assert.equal(p3.resolvedWorkspace?.workspace_id, 'WS-20261208-30A0A3');
  assert.equal(p3.prefixDirectExecute, false);

  // Reserved domain words (@工作 / @life) map to explicitDomain rather than workspace search
  const p4 = drafts.parseQcDirectives('@工作 #30A0A3 检查六位短后缀匹配', wsList);
  assert.equal(p4.explicitDomain, '工作');
  assert.equal(p4.resolvedWorkspace?.workspace_id, 'WS-20261208-30A0A3');
  assert.equal(p4.prefixDirectExecute, false);

  // Ambiguous keyword across two workspaces
  const p5 = drafts.parseQcDirectives('@ui 处理歧义候选', wsList);
  assert.equal(p5.hasAmbiguity, true);
  assert.equal(p5.resolvedWorkspace, null);
  assert.equal(p5.conflictCandidates.length, 2);

  // Multiple distinct workspaces trigger conflict and clear resolvedWorkspace
  const p6 = drafts.parseQcDirectives('@taskflow #"前端组件库 A" 跨区冲突', wsList);
  assert.equal(p6.hasConflict, true);
  assert.equal(p6.resolvedWorkspace, null);

  // Non-directive contexts (fenced code block, inline code, markdown heading, email, URL anchor) are ignored
  const p7 = drafts.parseQcDirectives(
    [
      '# 标题不应匹配为工作区',
      '```bash\n@taskflow !run\n```',
      '请参考 `@taskflow` 或联系 alice@taskflow.org 与 https://example.com#WS-20261208-30A0A3',
    ].join('\n\n'),
    wsList
  );
  assert.equal(p7.resolvedWorkspace, null);
  assert.equal(p7.prefixDirectExecute, false);
  assert.equal(p7.cmdDirect, false);

  // stripDraftPreviewMarkdown strips markdown chrome cleanly while preserving snake_case identifiers
  assert.equal(
    drafts.stripDraftPreviewMarkdown('# 标题\n- **粗体** 与 `code` 及 [链接](https://a.b)'),
    '标题 粗体 与 code 及 链接'
  );
  assert.equal(
    drafts.stripDraftPreviewMarkdown(
      '检查 pending_dispatched_drafts 与 summary_state=AWAITING_REVIEW、_private_var、**`foo_bar`**、`__init__` 及 _斜体_ __强调__ ~~删除~~'
    ),
    '检查 pending_dispatched_drafts 与 summary_state=AWAITING_REVIEW、_private_var、foo_bar、__init__ 及 斜体 强调 删除'
  );
});

test('triage settings drawer exposes #ts-enable-vision and submitQuickCapture shows LLM direct-dispatch status', async () => {
  // Verify HTML template in drafts.js wires #ts-enable-vision and submitQuickCapture text.
  assert.match(draftsCodeRaw, /id="ts-enable-vision"/);
  assert.match(draftsCodeRaw, /document\.getElementById\('ts-enable-vision'\)\?\.checked/);
  assert.match(draftsCodeRaw, /LLM 整理并分派中\.\.\./);

  // Exercise submitQuickCapture label for LLM_API vs RULES_ONLY modes.
  const domById = new Map();
  const mkEl = (id, props = {}) => ({
    id,
    value: '',
    checked: false,
    disabled: false,
    textContent: '',
    innerHTML: '',
    className: '',
    style: {},
    classList: { add() {}, remove() {}, contains() { return false; }, toggle() {} },
    setAttribute() {},
    getAttribute() { return null; },
    addEventListener() {},
    querySelector() { return null; },
    querySelectorAll() { return []; },
    ...props,
  });
  let seenBtnText = '';
  const btn = mkEl('qc-submit-btn');
  Object.defineProperty(btn, 'textContent', {
    get() { return this._t || ''; },
    set(v) {
      this._t = String(v);
      if (v && v !== '提交') seenBtnText = this._t;
    },
  });
  domById.set('qc-submit-btn', btn);
  domById.set('qc-content', mkEl('qc-content', { value: '@taskflow !P1 测试直派' }));
  domById.set('qc-workspace-sel', mkEl('qc-workspace-sel', { value: 'WS-1' }));
  domById.set('qc-dispatch-now', mkEl('qc-dispatch-now', { checked: true }));
  domById.set('ts-enable-vision', mkEl('ts-enable-vision', { checked: true }));

  const customSandbox = {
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
    Promise,
    URLSearchParams,
    setTimeout: () => 1,
    clearTimeout: () => {},
    localStorage: { getItem() { return null; }, setItem() {}, removeItem() {} },
    document: {
      body: mkEl('body'),
      getElementById: id => domById.get(id) || null,
      querySelector: sel => (sel.includes('ts-mode') ? { value: 'LLM_API' } : null),
      querySelectorAll: () => [],
      createElement: t => mkEl(t),
      addEventListener() {},
    },
    window: null,
    TaskFlowApiClient: class MockApi {},
  };
  customSandbox.window = customSandbox;
  customSandbox.window.addEventListener = () => {};
  vm.createContext(customSandbox);
  vm.runInContext(
    draftsCodeRaw
      .replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule')
      .replace(
        /return\s*\{\s*loadDraftsView,/,
        'globalThis.__h = { ds, collectTriageSettingsPayload, submitQuickCapture };\n  return {\n    loadDraftsView,'
      ),
    customSandbox
  );
  customSandbox.initDraftsModule({
    api: {
      createDraftJson: async () => ({ draft_id: 'DRF-1', status: 'DISPATCHED', dispatched_workspace_id: 'WS-1' }),
    },
    state: { allWorkspaces: [{ workspace_id: 'WS-1', name: 'taskflow' }] },
    toast: () => {},
    esc: s => String(s ?? ''),
    openModal: () => {},
    closeModal: () => {},
  });
  assert.equal(customSandbox.__h.collectTriageSettingsPayload().enable_vision_for_images, true);
  domById.get('ts-enable-vision').checked = false;
  assert.equal(customSandbox.__h.collectTriageSettingsPayload().enable_vision_for_images, false);

  customSandbox.__h.ds.triageSettings = { mode: 'LLM_API' };
  customSandbox.__h.ds.qcDispatchTouched = true;
  await customSandbox.__h.submitQuickCapture();
  assert.equal(seenBtnText, 'LLM 整理并分派中...');

  seenBtnText = '';
  domById.get('qc-content').value = '@taskflow !P1 规则直派';
  domById.get('qc-workspace-sel').value = 'WS-1';
  domById.get('qc-dispatch-now').checked = true;
  customSandbox.__h.ds.triageSettings = { mode: 'RULES_ONLY' };
  customSandbox.__h.ds.qcDispatchTouched = true;
  await customSandbox.__h.submitQuickCapture();
  assert.equal(seenBtnText, '提交并分派中...');
});

test('workspace top-bar quick capture auto-associates project draft while keeping Draft Inbox unchanged', async () => {
  // 1. Static wiring checks
  assert.match(indexHtmlRaw, /id="qc-workspace-context-badge"/);
  assert.match(appCodeRaw, /function getActiveWorkspaceContextIdForQuickCapture\(\)/);
  assert.match(appCodeRaw, /if\s*\(\s*state\.activeTab\s*===\s*'drafts'\s*\)\s*return\s*''/);
  assert.match(appCodeRaw, /state\.activeTab\s*===\s*'workspace-console'/);
  assert.match(appCodeRaw, /state\.activeTab\s*===\s*'workspace-files'/);
  assert.match(appCodeRaw, /getActiveWorkspaceId:\s*getActiveWorkspaceContextIdForQuickCapture/);
  assert.match(appCodeRaw, /wc-act-quick-capture[\s\S]{0,300}openQuickCapture\(/);
  assert.match(
    appCodeRaw,
    /id === 'quick-capture-modal'[\s\S]{0,100}onQuickCaptureClosed\?\.\(\)/
  );

  // 2. VM-based behavioral tests against initDraftsModule
  const domById = new Map();
  const makeClassList = el => ({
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
      if (force) {
        this.add(c);
        return true;
      }
      this.remove(c);
      return false;
    },
  });
  const mkEl = (id, props = {}) => {
    const listeners = new Map();
    const el = {
      id,
      value: '',
      checked: false,
      disabled: false,
      textContent: '',
      innerHTML: '',
      className: '',
      scrollTop: 0,
      style: {},
      setAttribute() {},
      getAttribute() {
        return null;
      },
      focus() {},
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      dispatch(type, ev = {}) {
        (listeners.get(type) || []).forEach(fn => fn(ev));
      },
      querySelector() {
        return null;
      },
      querySelectorAll() {
        return [];
      },
      ...props,
    };
    el.classList = makeClassList(el);
    return el;
  };

  class MockFormData {
    constructor() {
      this.entriesList = [];
    }
    append(k, v, name) {
      this.entriesList.push([k, v, name]);
    }
    get(k) {
      const found = this.entriesList.find(([key]) => key === k);
      return found ? found[1] : undefined;
    }
    has(k) {
      return this.entriesList.some(([key]) => key === k);
    }
  }

  domById.set('quick-capture-modal', mkEl('quick-capture-modal', { className: 'hidden' }));
  domById.set('qc-workspace-sel', mkEl('qc-workspace-sel'));
  domById.set(
    'qc-workspace-context-badge',
    mkEl('qc-workspace-context-badge', { className: 'hidden' })
  );
  domById.set('qc-dispatch-now', mkEl('qc-dispatch-now'));
  domById.set('qc-content', mkEl('qc-content'));
  domById.set('qc-directive-preview', mkEl('qc-directive-preview', { className: 'hidden' }));
  domById.set('qc-submit-btn', mkEl('qc-submit-btn'));
  domById.set('qc-error-bar', mkEl('qc-error-bar', { className: 'hidden' }));
  domById.set('qc-error-text', mkEl('qc-error-text'));
  domById.set('qc-att-preview', mkEl('qc-att-preview'));
  domById.set('qc-mention-popup', mkEl('qc-mention-popup', { className: 'hidden' }));
  domById.set('open-quick-capture-btn', mkEl('open-quick-capture-btn'));

  let activeWs = 'WS-A';
  let jsonCalls = [];
  let multipartCalls = [];
  let mutatedWsIds = [];
  let failNextJson = false;
  const mockState = {
    allWorkspaces: [
      { workspace_id: 'WS-A', name: '项目 Alpha', status: 'IDLE' },
      { workspace_id: 'WS-B', name: '项目 Beta', status: 'ACTIVE' },
    ],
    liveConsole: null,
    wsDetail: null,
  };

  const sandbox = {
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
    Promise,
    URLSearchParams,
    FormData: MockFormData,
    setTimeout: () => 1,
    clearTimeout: () => {},
    localStorage: {
      _m: new Map(),
      getItem(k) {
        return this._m.get(k) ?? null;
      },
      setItem(k, v) {
        this._m.set(k, String(v));
      },
      removeItem(k) {
        this._m.delete(k);
      },
    },
    document: {
      body: mkEl('body'),
      getElementById: id => domById.get(id) || null,
      querySelector: () => null,
      querySelectorAll: () => [],
      createElement: t => mkEl(t),
      addEventListener() {},
    },
    window: null,
    TaskFlowApiClient: class MockApi {},
  };
  sandbox.window = sandbox;
  sandbox.window.addEventListener = () => {};
  vm.createContext(sandbox);
  vm.runInContext(
    draftsCodeRaw
      .replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule')
      .replace(
        /return\s*\{\s*loadDraftsView,/,
        'globalThis.__qc = { ds, openQuickCapture, onQuickCaptureClosed, submitQuickCapture, updateQcDirectivePreview };\n  return {\n    loadDraftsView,'
      ),
    sandbox
  );

  const mod = sandbox.initDraftsModule({
    api: {
      listDrafts: async () => ({ entries: [], counts: {} }),
      createDraftJson: async payload => {
        jsonCalls.push(payload);
        if (failNextJson) {
          failNextJson = false;
          throw new Error('network down');
        }
        return {
          draft_id: `DRF-${jsonCalls.length}`,
          status: 'TRIAGED',
          matched_workspace_id: payload.workspace_id || null,
          user_locked_fields: payload.workspace_id ? ['matched_workspace_id', 'domain'] : [],
        };
      },
      createDraftMultipart: async fd => {
        multipartCalls.push(fd);
        return {
          draft_id: `DRF-MP-${multipartCalls.length}`,
          status: 'TRIAGED',
          matched_workspace_id: fd.get('workspace_id') || null,
          user_locked_fields: fd.get('workspace_id') ? ['matched_workspace_id', 'domain'] : [],
        };
      },
    },
    state: mockState,
    toast: () => {},
    esc: s => String(s ?? ''),
    openModal: id => domById.get(id)?.classList.remove('hidden'),
    closeModal: id => {
      domById.get(id)?.classList.add('hidden');
      if (id === 'quick-capture-modal') sandbox.__qc.onQuickCaptureClosed();
    },
    getActiveWorkspaceId: () => activeWs,
    onDraftsMutated: wsId => mutatedWsIds.push(wsId),
  });

  const sel = domById.get('qc-workspace-sel');
  const badge = domById.get('qc-workspace-context-badge');
  const chk = domById.get('qc-dispatch-now');
  const content = domById.get('qc-content');
  const preview = domById.get('qc-directive-preview');

  // A. Open from workspace console top bar (explicit workspaceId)
  mod.openQuickCapture({ workspaceId: 'WS-A' });
  assert.equal(sel.value, 'WS-A');
  assert.equal(badge.classList.contains('hidden'), false);
  assert.equal(chk.checked, false);
  assert.match(preview.innerHTML, /已关联当前工作区/);
  assert.match(preview.innerHTML, /项目草案/);

  // B. Submission failure retains qcContextWorkspaceId so retry sends workspace_id + domain=WORK
  content.value = '整理本轮发布复盘笔记';
  failNextJson = true;
  await sandbox.__qc.submitQuickCapture();
  assert.equal(sandbox.__qc.ds.qcContextWorkspaceId, 'WS-A');
  assert.equal(jsonCalls.length, 1);
  assert.equal(jsonCalls[0].workspace_id, 'WS-A');
  assert.equal(jsonCalls[0].domain, 'WORK');
  assert.equal(jsonCalls[0].dispatch_immediately, undefined);

  // Retry succeeds, clears context, fires onDraftsMutated('WS-A')
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.length, 2);
  assert.equal(jsonCalls[1].workspace_id, 'WS-A');
  assert.equal(jsonCalls[1].domain, 'WORK');
  assert.equal(sandbox.__qc.ds.qcContextWorkspaceId, '');
  assert.equal(badge.classList.contains('hidden'), true);
  assert.equal(mutatedWsIds.at(-1), 'WS-A');

  // C. Multipart submission with attachment appends workspace_id + domain=WORK
  mod.openQuickCapture({ workspaceId: 'WS-A' });
  content.value = '附截图说明';
  sandbox.__qc.ds.qcFiles = [{ name: 'shot.png' }];
  await sandbox.__qc.submitQuickCapture();
  assert.equal(multipartCalls.length, 1);
  assert.equal(multipartCalls[0].get('workspace_id'), 'WS-A');
  assert.equal(multipartCalls[0].get('domain'), 'WORK');

  // D. Explicit @个人 does NOT force domain=WORK
  mod.openQuickCapture({ workspaceId: 'WS-A' });
  content.value = '@个人 整理学习笔记';
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.at(-1).workspace_id, 'WS-A');
  assert.equal(jsonCalls.at(-1).domain, undefined);

  // E. Close resets context; switching WS-A -> WS-B binds WS-B with zero stale WS-A
  mod.openQuickCapture({ workspaceId: 'WS-A' });
  assert.equal(badge.classList.contains('hidden'), false);
  mod.onQuickCaptureClosed();
  assert.equal(sandbox.__qc.ds.qcContextWorkspaceId, '');
  assert.equal(badge.classList.contains('hidden'), true);
  activeWs = 'WS-B';
  // Event safety: MouseEvent-like argument ignored, falls back to getActiveWorkspaceId()
  mod.openQuickCapture({ preventDefault() {}, target: {} });
  assert.equal(sel.value, 'WS-B');
  assert.equal(badge.classList.contains('hidden'), false);

  // F. Manual dropdown change hides badge & omits auto-bound domain=WORK
  sel.value = '';
  sel.dispatch('change');
  assert.equal(badge.classList.contains('hidden'), true);
  content.value = '手动改为自动匹配';
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.at(-1).workspace_id, undefined);
  assert.equal(jsonCalls.at(-1).domain, undefined);

  mod.openQuickCapture({ workspaceId: 'WS-A' });
  sel.value = 'WS-B';
  sel.dispatch('change');
  assert.equal(badge.classList.contains('hidden'), true);
  content.value = '手动切到其他工作区';
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.at(-1).workspace_id, 'WS-B');
  assert.equal(jsonCalls.at(-1).domain, undefined);

  // G. Cold deep-link where allWorkspaces() is empty retains fallback option & selection
  mockState.allWorkspaces = [];
  mockState.liveConsole = {
    wsId: 'WS-COLD',
    detail: { workspace: { workspace_id: 'WS-COLD', name: '冷启动项目', status: 'ACTIVE' } },
  };
  activeWs = 'WS-COLD';
  mod.openQuickCapture({ workspaceId: 'WS-COLD' });
  assert.equal(sel.value, 'WS-COLD');
  assert.match(sel.innerHTML, /value="WS-COLD"/);
  assert.match(sel.innerHTML, /冷启动项目/);
  assert.equal(badge.classList.contains('hidden'), false);
  content.value = '冷启动项目问题记录';
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.at(-1).workspace_id, 'WS-COLD');
  assert.equal(jsonCalls.at(-1).domain, 'WORK');

  // H. Draft Inbox isolation (getActiveWorkspaceId returns '')
  mockState.allWorkspaces = [{ workspace_id: 'WS-A', name: '项目 Alpha', status: 'IDLE' }];
  activeWs = '';
  mod.openQuickCapture();
  assert.equal(sel.value, '');
  assert.equal(badge.classList.contains('hidden'), true);
  content.value = '普通随手记';
  await sandbox.__qc.submitQuickCapture();
  assert.equal(jsonCalls.at(-1).workspace_id, undefined);
  assert.equal(jsonCalls.at(-1).domain, undefined);
});
