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
;globalThis.__mio = {
  state,
  api,
  renderConsoleSessionStrip,
  renderConsoleSubSessionsBar,
  renderConsoleReviewBarrierBar,
  renderConsolePromptQueueBar,
  renderWorkspaceConsoleControls,
  renderToolsPane,
  renderAcpTurnCard,
  renderConsoleOutput,
  switchConsoleSession,
  closeLiveConsole,
  ingestSessionUpdate,
  handleConsoleQueueWithdrawAction,
  parseSubsessionReclaimPromptMeta,
  isControlledSubsessionComposerLocked,
  getConsoleExecutionsForScope,
  resolveReviewCycleOwnerMeta,
  saveConsoleSessionDraft,
  restoreConsoleSessionDraft,
  restorePromptIntoSessionDraft,
  collectWorkspaceSubSessions,
  triggerConsoleMainReclaimAction,
  confirmCancelManagedSubsessionAction,
  clearDestroyedConsoleSessionState,
  syncConsoleJumpBottomBtn,
  ensureSessionBucket,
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
    placeholder: '',
    options: [],
    selectedIndex: 0,
    style: {},
    dataset: {},
    scrollTop: 0,
    scrollHeight: 400,
    clientHeight: 200,
    children: [],
    parentNode: null,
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
      } else if (c.parentNode === this) {
        this.children = this.children.filter(x => x !== c);
      }
      c.parentNode = this;
      this.children.push(c);
      if (this.id === 'toast-box' && toasts) {
        toasts.push(String(c.textContent || ''));
      }
      return c;
    },
    insertBefore(c, ref = null) {
      if (c.parentNode) {
        c.parentNode.children = c.parentNode.children.filter(x => x !== c);
      }
      c.parentNode = this;
      const idx = ref ? this.children.indexOf(ref) : -1;
      if (idx >= 0) this.children.splice(idx, 0, c);
      else this.children.push(c);
      return c;
    },
    get firstElementChild() {
      return this.children[0] || null;
    },
    get nextElementSibling() {
      if (!this.parentNode) return null;
      const idx = this.parentNode.children.indexOf(this);
      return idx >= 0 ? this.parentNode.children[idx + 1] || null : null;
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
    scrollIntoView() {},
  };
  if (id && domById) domById.set(id, el);
  return el;
}

function createHarness() {
  const domById = new Map();
  const toasts = [];
  const docListeners = new Map();
  const tsBtns = [
    Object.assign(createEl('button', '', domById, toasts), { dataset: { toolsScope: 'current' } }),
    Object.assign(createEl('button', '', domById, toasts), { dataset: { toolsScope: 'all' } }),
  ];
  const tfBtns = [
    Object.assign(createEl('button', '', domById, toasts), { dataset: { toolsFilter: 'all' } }),
    Object.assign(createEl('button', '', domById, toasts), { dataset: { toolsFilter: 'running' } }),
    Object.assign(createEl('button', '', domById, toasts), { dataset: { toolsFilter: 'approval' } }),
  ];

  for (const id of [
    'wc-session-select-wrap',
    'wc-session-select',
    'wc-session-strip',
    'wc-subsessions-bar',
    'wc-review-barrier-bar',
    'wc-queued-items-bar',
    'wc-prompt-queue-bar',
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
    'wc-jump-bottom-btn',
    'wc-new-session-box',
    'wc-new-session-input',
    'wc-new-session-ok',
    'wc-banner',
    'wc-interaction-bar',
    'wc-composer-form',
    'wc-composer-prefix',
    'wc-composer-input',
    'wc-composer-submit',
    'wc-composer-attach-btn',
    'wc-composer-attachments',
    'wc-composer-buffer-hint',
    'wc-composer-review-hint',
    'wc-composer-guardrail',
    'wc-tools-pane',
    'wc-tools-pane-count',
    'wc-tools-list',
    'wc-tool-detail',
    'wc-tools-toggle-btn',
    'wc-tools-badge',
    'wc-tools-dot',
    'wc-ws-goal',
    'wc-ws-meta',
    'toast-box',
  ]) {
    createEl(id === 'wc-composer-input' ? 'textarea' : 'div', id, domById, toasts);
  }

  const reviewCardEls = [];
  const doc = {
    body: createEl('body', '', domById, toasts),
    documentElement: createEl('html', '', domById, toasts),
    activeElement: null,
    getElementById: id => domById.get(id) || null,
    createElement: tag => createEl(tag, '', domById, toasts),
    querySelector: () => null,
    querySelectorAll: sel => {
      if (sel === '.wc-ts-btn') return tsBtns;
      if (sel === '.wc-tf-btn') return tfBtns;
      if (sel === '[data-review-card]') return reviewCardEls;
      return [];
    },
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
  };

  const sandbox = {
    console,
    setTimeout: (fn, ms) => {
      const id = setTimeout(fn, ms);
      id?.unref?.();
      return id;
    },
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
    document: doc,
    window: null,
    addEventListener() {},
    removeEventListener() {},
    fetch: async () => ({ ok: true, status: 200, text: async () => '{}', json: async () => ({}) }),
    api: {
      deleteWorkspaceQueuedTurn: async () => ({ queued_turns: [] }),
      getWorkspaceSessionHistory: async () => ({ events: [] }),
      getWorkspaceAcpProfileOptions: async () => ({ options: [] }),
      reclaimWorkspaceSubsessions: async () => ({ status: 'NOOP' }),
      reviewManagedSubsession: async () => ({ destroyed: true }),
    },
    draftsMod: null,
    initDraftsModule: () => null,
    TaskFlowApiClient: class {},
  };
  sandbox.window = sandbox;
  vm.createContext(sandbox);
  vm.runInContext(loadAppHooks(), sandbox);

  const dispatchDocClick = async target => {
    const btn = {
      ...target,
      closest: target.closest || (() => null),
      getAttribute: target.getAttribute || (() => null),
    };
    const fns = docListeners.get('click') || [];
    const ev = {
      type: 'click',
      target: {
        closest(sel) {
          if (sel === '[data-action]' && btn.dataset?.action) return btn;
          if (sel === '[data-tools-scope]' && btn.dataset?.toolsScope) return btn;
          if (sel === '[data-tools-filter]' && btn.dataset?.toolsFilter) return btn;
          return null;
        },
      },
      preventDefault() {},
    };
    for (const fn of fns) {
      await fn(ev);
    }
  };

  return { mio: sandbox.__mio, domById, toasts, tsBtns, tfBtns, reviewCardEls, dispatchDocClick };
}

function seedMultiSubsessionState(mio) {
  const wsId = 'WS-MIO-1';
  const detail = {
    workspace: { workspace_id: wsId, name: 'mio-ws', status: 'ACTIVE', current_epoch: 1, active_item_id: 'ITM-MAIN' },
    items: [
      { item_id: 'ITM-MAIN', name: 'main', status: 'SESSION_IDLE', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'main', session_mode: 'MULTI_TURN', agent_profile: 'agy' } },
      { item_id: 'ITM-SUB-A', name: 'Layer 2B', status: 'COMPLETED', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-a2a', session_mode: 'SINGLE_TURN', agent_profile: 'agy' } },
      { item_id: 'ITM-SUB-B', name: 'Layer 4', status: 'COMPLETED', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'sub-2ed', session_mode: 'SINGLE_TURN', agent_profile: 'agy' } },
      { item_id: 'ITM-DRF', name: 'Draft Doc', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'draft-8c1', session_mode: 'SINGLE_TURN', agent_profile: 'agy' } },
      { item_id: 'ITM-REV-1', name: 'Review', status: 'COMPLETED', exec_type: 'ACP_REVIEW', driver_mode: 'ACP_AGENT', driver_config: { session_key: 'review-7218', is_review_session: true } },
    ],
    linked_drafts: [
      { draft_id: 'DRF-1', title: 'Draft Doc', status: 'DISPATCHED', dispatched_item_id: 'ITM-DRF', dispatched_session_key: 'draft-8c1' },
    ],
    managed_subsessions: [
      { subsession_id: 'SUB-A2A', session_key: 'sub-a2a', item_id: 'ITM-SUB-A', status: 'PENDING_MAIN_REVIEW', title: 'Layer 2B Runner' },
      { subsession_id: 'SUB-2ED', session_key: 'sub-2ed', item_id: 'ITM-SUB-B', status: 'PENDING_MAIN_REVIEW', title: 'Layer 4 Schema' },
    ],
    active_review_cycle: {
      cycle_id: 'RCY-7218',
      workspace_id: wsId,
      source_session_key: 'sub-a2a',
      current_review_session_key: 'review-7218',
      status: 'AWAITING_HUMAN',
      barrier_released: false,
      remediate_round: 2,
      max_remediate_rounds: 1,
      findings: [{ id: 'F-01', severity: 'P1', category: 'CONCURRENCY', title: 'epoch gap' }],
      escalation_reason: 'reached auto-fix cap',
    },
    review_cycles: [],
    queued_turns: [],
  };
  detail.review_cycles = [detail.active_review_cycle];
  mio.state.workspaces = [detail.workspace];
  Object.assign(mio.state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    channel: 'acp',
    interactive: true,
    sessionKey: 'main',
    sessionKeys: ['main', 'sub-a2a', 'sub-2ed', 'draft-8c1'],
    detail,
    snapshot: {
      workspace_id: wsId,
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'SESSION_IDLE', turn_count: 345 },
        { session_key: 'draft-8c1', status: 'RUNNING', turn_count: 1, active_item_id: 'ITM-DRF' },
      ],
    },
    turnsBySession: {},
    queuedPrompts: [
      { queue_id: 'QTN-1', session_key: 'main', prompt: 'main queued secret text', status: 'QUEUED', attachments: [] },
    ],
    executions: [
      { exec_id: 'EX-M1', session_key: 'main', kind: 'command', name: 'main-cmd', status: 'completed', target: 'ws', turn: 1 },
      { exec_id: 'EX-S1', session_key: 'sub-a2a', kind: 'command', name: 'sub-a-cmd', status: 'completed', target: 'runner', turn: 1 },
      { exec_id: 'EX-R1', session_key: 'review-7218', kind: 'tool', name: 'rev-diff', status: 'completed', target: 'session.go', turn: 1 },
      { exec_id: 'EX-D1', session_key: 'draft-8c1', kind: 'command', name: 'draft-grep', status: 'running', target: 'docs/', turn: 1 },
    ],
    _subSessionsCollapsed: true,
    _reviewBarrierExpanded: false,
    _queueShowAll: false,
    toolsScope: 'current',
    draftBySession: {},
    scrollBySession: {},
    _uiFoldBySession: {},
    _unreadSessions: {},
  });
}

test('2A session strip hides dropdown, collapses drawer, and separates 评审待决 vs 评审中', () => {
  const { mio, domById } = createHarness();
  seedMultiSubsessionState(mio);

  mio.renderConsoleSessionStrip();
  mio.renderConsoleSubSessionsBar();

  assert.equal(domById.get('wc-session-select-wrap').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-session-strip').classList.contains('hidden'), false);
  const stripHtml = domById.get('wc-session-strip').innerHTML;
  assert.match(stripHtml, /main/);
  assert.match(stripHtml, /sub-a2a/);
  assert.match(stripHtml, /评审待决/);
  assert.match(stripHtml, /待验收/);
  assert.match(stripHtml, /运行中/);
  assert.match(stripHtml, /管理 \(3\) ▾/);
  assert.equal(domById.get('wc-subsessions-bar').classList.contains('hidden'), true);

  // Expanding drawer reveals cards and splits 评审待决 cleanly from 评审中.
  mio.state.liveConsole._subSessionsCollapsed = false;
  mio.renderConsoleSubSessionsBar();
  assert.equal(domById.get('wc-subsessions-bar').classList.contains('hidden'), false);
  const barHtml = domById.get('wc-subsessions-bar').innerHTML;
  assert.match(barHtml, /1 评审待决/);
  assert.doesNotMatch(barHtml, /1 评审中/);
});

test('3A review barrier shows owner badge, stays single-line off-owner, expands & jumps cleanly', async () => {
  const { mio, domById, dispatchDocClick } = createHarness();
  seedMultiSubsessionState(mio);

  mio.renderConsoleReviewBarrierBar();
  const compactHtml = domById.get('wc-review-barrier-bar').innerHTML;
  assert.match(compactHtml, /归属 sub-a2a/);
  assert.match(compactHtml, /→ 前往 sub-a2a 裁决/);
  assert.match(compactHtml, /展开操作 ▾/);
  assert.doesNotMatch(compactHtml, /wc-remediate-review-cycle/);

  // Expand actions on non-owner session.
  await dispatchDocClick({ dataset: { action: 'wc-toggle-review-barrier-expand' } });
  const expandedHtml = domById.get('wc-review-barrier-bar').innerHTML;
  assert.match(expandedHtml, /wc-remediate-review-cycle/);
  assert.match(expandedHtml, /收起 ▴/);

  // Jump to owner session clears _reviewBarrierExpanded and sets scroll target.
  await dispatchDocClick({
    dataset: { action: 'wc-jump-review-owner', sessionKey: 'sub-a2a', cycleId: 'RCY-7218' },
  });
  assert.equal(mio.state.liveConsole.sessionKey, 'sub-a2a');
  assert.equal(mio.state.liveConsole._reviewBarrierExpanded, false);
});

test('1A guardrail locks managed sub-* outside review, unlocks for owner review supplement, and isolates drafts', async () => {
  const { mio, domById, dispatchDocClick } = createHarness();
  seedMultiSubsessionState(mio);

  // On main: composer shows dynamic route capsule + review quick-switch hint.
  mio.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-composer-form').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-composer-guardrail').classList.contains('hidden'), true);
  assert.match(domById.get('wc-composer-prefix').textContent, /→ main · 入队/);
  assert.equal(domById.get('wc-composer-review-hint').classList.contains('hidden'), false);

  // Carry draft from main -> sub-a2a (which owns active AWAITING_HUMAN review -> unlocked as 评审补充).
  domById.get('wc-composer-input').value = 'Please enforce epoch CAS';
  await dispatchDocClick({
    dataset: { action: 'wc-carry-draft-to-review', sessionKey: 'sub-a2a', cycleId: 'RCY-7218' },
  });
  assert.equal(mio.state.liveConsole.sessionKey, 'sub-a2a');
  assert.equal(domById.get('wc-composer-input').value, 'Please enforce epoch CAS');
  assert.equal(domById.get('wc-composer-form').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-composer-guardrail').classList.contains('hidden'), true);
  assert.match(domById.get('wc-composer-prefix').textContent, /→ sub-a2a · 评审补充/);
  assert.equal(mio.state.liveConsole.draftBySession.main, undefined);

  // Switch to sub-2ed (PENDING_MAIN_REVIEW, NOT review owner) -> locked behind 1A guardrail!
  await mio.switchConsoleSession('sub-2ed');
  assert.equal(mio.isControlledSubsessionComposerLocked(mio.state.liveConsole), true);
  assert.equal(domById.get('wc-composer-form').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-composer-guardrail').classList.contains('hidden'), false);
  assert.match(domById.get('wc-composer-guardrail').innerHTML, /受控子会话/);
  // sub-a2a draft stayed preserved separately!
  assert.equal(mio.state.liveConsole.draftBySession['sub-a2a'].text, 'Please enforce epoch CAS');

  // Switch to draft-8c1 (NOT a managed sub-*) -> stays open!
  await mio.switchConsoleSession('draft-8c1');
  assert.equal(mio.isControlledSubsessionComposerLocked(mio.state.liveConsole), false);
  assert.equal(domById.get('wc-composer-form').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-composer-guardrail').classList.contains('hidden'), true);

  // Background SSE chunk on main lights unread dot without switching session.
  mio.ingestSessionUpdate({
    seq: 99,
    workspace_id: 'WS-MIO-1',
    session_key: 'main',
    turn_index: 346,
    kind: 'AGENT_MESSAGE_CHUNK',
    payload: { text: 'new output' },
    timestamp: new Date().toISOString(),
  });
  assert.equal(mio.state.liveConsole._unreadSessions.main, true);

  // closeLiveConsole resets all new state cleanly.
  mio.closeLiveConsole({ switchToWorkspaces: false, updateHash: false });
  assert.equal(Object.keys(mio.state.liveConsole.draftBySession).length, 0);
  assert.equal(Object.keys(mio.state.liveConsole._unreadSessions).length, 0);
  assert.equal(mio.state.liveConsole.toolsScope, 'current');
  assert.equal(mio.state.liveConsole._queueShowAll, false);
  assert.equal(mio.state.liveConsole._reviewBarrierExpanded, false);
});

test('cross-session queue notice protects text until expanded, tools pane isolates scope, and reclaim prompt denoises', async () => {
  const { mio, domById, dispatchDocClick } = createHarness();
  seedMultiSubsessionState(mio);

  // On sub-a2a, queue bar shows count only without leaking main's prompt text until expanded.
  mio.state.liveConsole.sessionKey = 'sub-a2a';
  mio.renderConsolePromptQueueBar();
  const qCompact = domById.get('wc-prompt-queue-bar').innerHTML;
  assert.match(qCompact, /其他会话有 1 条排队/);
  assert.match(qCompact, /main: 1/);
  assert.equal(qCompact.includes('main queued secret text'), false);

  await dispatchDocClick({ dataset: { action: 'wc-toggle-queue-all' } });
  const qExpanded = domById.get('wc-prompt-queue-bar').innerHTML;
  assert.match(qExpanded, /main queued secret text/);
  assert.match(qExpanded, /disabled/);

  // Tools pane defaults to current scope (sub-a2a + its review-7218) and switches to all with badges.
  mio.state.liveConsole.toolsPaneOpen = true;
  mio.renderToolsPane();
  const curList = domById.get('wc-tools-list').innerHTML;
  assert.match(curList, /sub-a-cmd/);
  assert.match(curList, /rev-diff/);
  assert.equal(curList.includes('main-cmd'), false);

  mio.state.liveConsole.toolsScope = 'all';
  mio.renderToolsPane();
  const allList = domById.get('wc-tools-list').innerHTML;
  assert.match(allList, /main-cmd/);
  assert.match(allList, /draft-grep/);
  assert.match(allList, /review-7218/);

  // System reclaim prompt denoises into compact violet collapsible card.
  const meta = mio.parseSubsessionReclaimPromptMeta(
    '[TaskFlow 受控子会话验收通知]\n请核验 SUB-3C36BB7E 与 SUB-63900810。'
  );
  assert.ok(meta);
  assert.deepEqual(meta.ids, ['SUB-3C36BB7E', 'SUB-63900810']);
  const turnHtml = mio.renderAcpTurnCard({
    turnIndex: 345,
    userText: '[TaskFlow 受控子会话验收通知]\n请核验 SUB-3C36BB7E 与 SUB-63900810。',
    assistantText: 'done',
    completed: true,
    execIds: [],
    attachments: [],
    appendedPrompts: [],
    planEntries: [],
  });
  assert.match(turnHtml, /wc-reclaim-compact/);
  assert.match(turnHtml, /系统自动触发/);
  assert.match(turnHtml, /查看完整验收通知/);
});

test('zero-inline CSP invariant holds across updated index.html and app.js', () => {
  const re = /<[a-zA-Z][^>]*\son[a-z]+\s*=/gi;
  for (const rel of ['index.html', 'src/app.js']) {
    const src = fs.readFileSync(path.join(FRONTEND_DIR, rel), 'utf8');
    const hits = src.match(re);
    assert.equal(hits, null, `Found inline event handlers in ${rel}: ${JSON.stringify(hits)}`);
  }
});

test('F-01 cross-session queue withdraw-to-edit saves text and capped attachments into target draft', async () => {
  const { mio, domById, toasts } = createHarness();
  seedMultiSubsessionState(mio);

  const mkRef = (n, sizeBytes = 1024) => ({
    attachment_id: `att-${n}`,
    filename: `f${n}.txt`,
    mime_type: 'text/plain',
    size_bytes: sizeBytes,
    relative_path: `uploads/f${n}.txt`,
  });

  // Currently viewing sub-a2a with unsent draft; main already has 2 draft attachments.
  mio.state.liveConsole.sessionKey = 'sub-a2a';
  mio.state.liveConsole.draftBySession = {
    main: {
      text: 'existing main draft',
      attachments: [
        { id: 'd1', file: null, uploadedRef: mkRef('d1'), isImg: false, previewUrl: null },
        { id: 'd2', file: null, uploadedRef: mkRef('d2'), isImg: false, previewUrl: null },
      ],
    },
  };
  mio.state.liveConsole.queuedPrompts = [
    {
      queue_id: 'QTN-M1',
      session_key: 'main',
      prompt: 'restored main turn',
      status: 'QUEUED',
      attachments: [mkRef(1), mkRef(2), mkRef(3), mkRef(4)],
    },
  ];
  domById.get('wc-composer-input').value = 'sub-a2a draft untouched';

  let deletedArgs = null;
  mio.api.deleteWorkspaceQueuedTurn = async (wsId, qid) => {
    deletedArgs = { wsId, qid };
    return { queued_turns: [] };
  };

  await mio.handleConsoleQueueWithdrawAction(
    { dataset: { queueId: 'QTN-M1', idx: '0' } },
    true
  );

  assert.deepEqual(deletedArgs, { wsId: 'WS-MIO-1', qid: 'QTN-M1' });
  assert.equal(domById.get('wc-composer-input').value, 'sub-a2a draft untouched');
  assert.equal(mio.state.liveConsole.draftBySession.main.text, 'restored main turn\nexisting main draft');
  assert.equal(mio.state.liveConsole.draftBySession.main.attachments.length, 5);
  assert.ok(toasts.some(t => t.includes('已撤回到 main 会话草稿')));
  assert.ok(toasts.some(t => t.includes('超过 5 个或 20MB')));
  assert.ok(domById.get('wc-session-strip').innerHTML.includes('✎'));

  // Switching back to main restores the merged text & 5 attachments.
  await mio.switchConsoleSession('main');
  assert.equal(domById.get('wc-composer-input').value, 'restored main turn\nexisting main draft');
  assert.equal(mio.state.liveConsole.pendingAttachments.length, 5);

  // Local-only queue entry path also restores into target session draft instead of dropping.
  await mio.switchConsoleSession('sub-a2a');
  mio.state.liveConsole.draftBySession = {};
  mio.state.liveConsole.queuedPrompts = [
    { session_key: 'main', text: 'local queued main text', _localOnly: true, attachments: [] },
  ];
  await mio.handleConsoleQueueWithdrawAction({ dataset: { idx: '0' } }, true);
  assert.equal(mio.state.liveConsole.draftBySession.main.text, 'local queued main text');
  assert.equal(mio.state.liveConsole.queuedPrompts.length, 0);
});

test('F-02 free session stays active in strip with draft/queued turn and skips reclaim-all without live process', async () => {
  const { mio, domById } = createHarness();
  seedMultiSubsessionState(mio);

  // Create new free session via #wc-new-session-ok.
  const newInput = domById.get('wc-new-session-input');
  newInput.value = 'debug-1';
  const okListeners = domById.get('wc-new-session-ok').listeners.get('click') || [];
  for (const fn of okListeners) await fn({});
  assert.equal(mio.state.liveConsole.sessionKey, 'debug-1');

  const debugRow = mio.collectWorkspaceSubSessions().find(r => r.sessionKey === 'debug-1');
  assert.ok(debugRow);
  assert.equal(debugRow.stateCode, 'idle_live');
  assert.equal(debugRow.hasLiveProcess, false);

  mio.renderConsoleSessionStrip();
  let stripHtml = domById.get('wc-session-strip').innerHTML;
  assert.match(stripHtml, /debug-1/);
  assert.match(stripHtml, /空闲/);
  assert.equal(stripHtml.includes('已回收'), false);

  // Write draft in debug-1, switch back to main -> debug-1 stays visible with ✎.
  domById.get('wc-composer-input').value = 'inspect retry bug';
  await mio.switchConsoleSession('main');
  stripHtml = domById.get('wc-session-strip').innerHTML;
  assert.match(stripHtml, /debug-1/);
  assert.match(stripHtml, /✎/);

  // Closed free session with queued turn remains retained in active strip rows with 排队中 badge.
  mio.state.liveConsole.draftBySession = {};
  mio.ensureSessionBucket('old-free').closed = true;
  mio.state.liveConsole.queuedPrompts = [
    { queue_id: 'QTN-OF', session_key: 'old-free', prompt: 'queued on closed free', status: 'QUEUED' },
  ];
  mio.renderConsoleSessionStrip();
  stripHtml = domById.get('wc-session-strip').innerHTML;
  assert.match(stripHtml, /old-free/);
  assert.match(stripHtml, /排队中/);

  // Reclaim-all skips debug-1 (hasLiveProcess=false) and only targets live idle processes.
  const closedKeys = [];
  mio.api.sendWorkspaceInput = async (_wsId, body) => {
    closedKeys.push(body?.payload?.session_key);
    return { accepted: true };
  };
  mio.state.liveConsole.snapshot.sessions.push({ session_key: 'live-free', status: 'SESSION_IDLE', turn_count: 1 });
  mio.state.liveConsole._subSessionsCollapsed = false;
  mio.renderConsoleSubSessionsBar();
  const barListeners = domById.get('wc-subsessions-bar').listeners.get('click') || [];
  const reclaimAllBtn = {
    disabled: false,
    getAttribute: k => (k === 'data-subsess-act' ? 'reclaim-all' : null),
    closest: sel => (sel === '[data-subsess-act]' ? reclaimAllBtn : null),
  };
  for (const fn of barListeners) await fn({ target: reclaimAllBtn });
  assert.deepEqual(closedKeys, ['live-free']);
});

test('F-04 cross-workspace isolation, cancel-managed destroyed=false & draft cleanup, and drawer strip sync', async () => {
  const { mio, domById, toasts } = createHarness();
  seedMultiSubsessionState(mio);

  // 1. Cross-workspace switch while trigger-main-reclaim is in flight must not touch new workspace.
  let resolveReclaim;
  mio.api.reclaimWorkspaceSubsessions = () =>
    new Promise(resolve => {
      resolveReclaim = resolve;
    });
  const reclaimPromise = mio.triggerConsoleMainReclaimAction({ disabled: false });
  mio.state.liveConsole.wsId = 'WS-OTHER';
  mio.state.liveConsole.sessionKey = 'sub-other';
  resolveReclaim({ status: 'MANAGED_SUBSESSION_REVIEW_TRIGGERED' });
  await reclaimPromise;
  assert.equal(mio.state.liveConsole.wsId, 'WS-OTHER');
  assert.equal(mio.state.liveConsole.sessionKey, 'sub-other');

  // 2. cancel-managed with destroyed=false keeps local caches & draftBySession intact.
  seedMultiSubsessionState(mio);
  mio.state.liveConsole.sessionKey = 'sub-a2a';
  mio.ensureSessionBucket('sub-a2a');
  mio.state.liveConsole.draftBySession = { 'sub-a2a': { text: 'keep me', attachments: [] } };
  mio.api.reviewManagedSubsession = async () => ({ destroyed: false });
  mio.confirmCancelManagedSubsessionAction('SUB-A2A', 'sub-a2a', { disabled: false });
  await mio.state.confirmCallback();
  assert.ok(mio.state.liveConsole.turnsBySession['sub-a2a']);
  assert.equal(mio.state.liveConsole.draftBySession['sub-a2a'].text, 'keep me');
  assert.ok(toasts.some(t => t.includes('稍后自动销毁')));

  // 3. cancel-managed with destroyed=true cleans turns, keys, snapshot, draft and switches to main.
  mio.api.reviewManagedSubsession = async () => ({ destroyed: true });
  mio.confirmCancelManagedSubsessionAction('SUB-A2A', 'sub-a2a', { disabled: false });
  await mio.state.confirmCallback();
  assert.equal(mio.state.liveConsole.turnsBySession['sub-a2a'], undefined);
  assert.equal(mio.state.liveConsole.sessionKeys.includes('sub-a2a'), false);
  assert.equal(mio.state.liveConsole.draftBySession['sub-a2a'], undefined);
  assert.equal(mio.state.liveConsole.sessionKey, 'main');

  // 4. toggle-bar in #wc-subsessions-bar syncs #wc-session-strip drawer button label.
  seedMultiSubsessionState(mio);
  mio.state.liveConsole._subSessionsCollapsed = false;
  mio.renderConsoleSessionStrip();
  mio.renderConsoleSubSessionsBar();
  const barListeners = domById.get('wc-subsessions-bar').listeners.get('click') || [];
  const toggleBtn = {
    getAttribute: k => (k === 'data-subsess-act' ? 'toggle-bar' : null),
    closest: sel => (sel === '[data-subsess-act]' ? toggleBtn : null),
  };
  for (const fn of barListeners) await fn({ target: toggleBtn });
  assert.equal(mio.state.liveConsole._subSessionsCollapsed, true);
  assert.match(domById.get('wc-session-strip').innerHTML, /▾/);
});

test('F-05 per-session autoFollow syncs scrollTop restoration and review card jump', async () => {
  const { mio, domById, reviewCardEls } = createHarness();
  seedMultiSubsessionState(mio);

  const vp = domById.get('wc-primary-viewport');
  const jumpBtn = domById.get('wc-jump-bottom-btn');
  vp.scrollHeight = 1000;
  vp.clientHeight = 300;
  vp.scrollTop = 100;
  mio.state.liveConsole.autoFollow = false;

  // Scenario A: main scrolled up -> first switch to unvisited sub-a2a sticks to bottom with autoFollow=true.
  await mio.switchConsoleSession('sub-a2a');
  assert.equal(mio.state.liveConsole.autoFollow, true);
  assert.equal(mio.state.liveConsole.autoFollowBySession.main, false);
  assert.equal(mio.state.liveConsole.scrollBySession.main, 100);
  assert.equal(vp.scrollTop, vp.scrollHeight);

  // Scenario B: switch back to main -> restores scrollTop=100, autoFollow=false, jump-bottom visible.
  await mio.switchConsoleSession('main');
  assert.equal(vp.scrollTop, 100);
  assert.equal(mio.state.liveConsole.autoFollow, false);
  assert.equal(jumpBtn.classList.contains('hidden'), false);
  mio.renderConsoleOutput();
  assert.equal(vp.scrollTop, 100);

  // Scenario C: jumping to a review card disables autoFollow for the target session and calls scrollIntoView.
  let scrolledIntoView = false;
  reviewCardEls.push({
    getAttribute: k => (k === 'data-review-card' ? 'RCY-7218' : null),
    scrollIntoView: () => {
      scrolledIntoView = true;
    },
  });
  mio.state.liveConsole._pendingScrollToReviewCycleId = 'RCY-7218';
  await mio.switchConsoleSession('sub-a2a');
  assert.equal(scrolledIntoView, true);
  assert.equal(mio.state.liveConsole.autoFollow, false);
  assert.equal(mio.state.liveConsole.autoFollowBySession['sub-a2a'], false);
});
