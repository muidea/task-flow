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
const stylesCssRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');

function createConsoleUxHarness(apiOverrides = {}) {
  const domById = new Map();
  const toasts = [];
  const docListeners = new Map();
  const navBtns = [];
  const tabPanels = [];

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

  const qsaOverrides = new Map();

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
      children: [],
      parentNode: null,
      get firstElementChild() {
        return this.children[0] || null;
      },
      get nextElementSibling() {
        if (!this.parentNode) return null;
        const idx = this.parentNode.children.indexOf(this);
        return idx >= 0 ? this.parentNode.children[idx + 1] || null : null;
      },
      _attrs: {},
      _listeners: {},
      setAttribute(k, v) {
        this._attrs[k] = String(v);
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this._attrs, k) ? this._attrs[k] : null;
      },
      appendChild(c) {
        if (c && c.parentNode && Array.isArray(c.parentNode.children)) {
          const prevIdx = c.parentNode.children.indexOf(c);
          if (prevIdx >= 0) c.parentNode.children.splice(prevIdx, 1);
        }
        if (c && typeof c === 'object') c.parentNode = this;
        this.children.push(c);
        return c;
      },
      insertBefore(c, ref) {
        if (c && c.parentNode && Array.isArray(c.parentNode.children)) {
          const prevIdx = c.parentNode.children.indexOf(c);
          if (prevIdx >= 0) c.parentNode.children.splice(prevIdx, 1);
        }
        if (c && typeof c === 'object') c.parentNode = this;
        const refIdx = ref ? this.children.indexOf(ref) : -1;
        if (refIdx >= 0) this.children.splice(refIdx, 0, c);
        else this.children.push(c);
        return c;
      },
      remove() {
        if (this.parentNode && Array.isArray(this.parentNode.children)) {
          const idx = this.parentNode.children.indexOf(this);
          if (idx >= 0) this.parentNode.children.splice(idx, 1);
        }
        this.parentNode = null;
      },
      addEventListener(type, fn) {
        if (!this._listeners[type]) this._listeners[type] = [];
        this._listeners[type].push(fn);
      },
      async dispatchEvent(ev) {
        const evt = { preventDefault() {}, target: this, ...ev };
        for (const fn of this._listeners[evt.type] || []) {
          await fn(evt);
        }
      },
      closest() {
        return null;
      },
      contains() {
        return false;
      },
      querySelector() {
        return null;
      },
      querySelectorAll() {
        return [];
      },
      focus() {
        if (typeof sandbox !== 'undefined' && sandbox?.document) {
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

  const pendingTimers = new Map();
  let timerSeq = 1;

  let sandbox;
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
      pendingTimers.set(id, { fn, ms });
      return id;
    },
    clearTimeout: id => {
      pendingTimers.delete(id);
    },
    setInterval: () => 1,
    clearInterval: () => {},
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
        if (qsaOverrides.has(sel)) return qsaOverrides.get(sel)();
        if (sel === '.nav-btn[data-tab]') return navBtns;
        if (sel === '.tab-panel') return tabPanels;
        return [];
      },
      addEventListener(type, fn) {
        const arr = docListeners.get(type) || [];
        arr.push(fn);
        docListeners.set(type, arr);
      },
      dispatchEvent(ev) {
        const arr = docListeners.get(ev.type) || [];
        for (const fn of arr) fn({ preventDefault() {}, ...ev });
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
  const windowListeners = new Map();
  sandbox.window = sandbox;
  sandbox.window.innerWidth = 1280;
  sandbox.location = { hash: '' };
  sandbox.history = { replaceState() {}, pushState() {} };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = (type, fn) => {
    const arr = windowListeners.get(type) || [];
    arr.push(fn);
    windowListeners.set(type, arr);
  };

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
      `\n;globalThis.__v26 = {
        state,
        feState,
        api,
        window,
        toast: msg => globalThis.__toasts.push(msg),
        render,
        switchTab,
        openLiveConsole,
        openModal,
        closeModal,
        syncConsoleImmersiveChrome,
        syncWorkspaceConsoleHeaderMeta,
        syncWorkspaceFilesHeaderMeta,
        resolveConsoleEffectiveWorkspaceStatus,
        WS_STATUS_META,
        getWorkspaceStatusMeta,
        normalizeWorkspaceStatusKey,
        renderWorkspaceStatusBadgeHtml,
        renderWorkspaces,
        renderWorkspaceSwitcher,
        setWorkspaceSwitcherOpen,
        positionWorkspaceSwitcherMenu,
        selectWorkspaceFromSwitcher,
        resolveWorkspaceSwitcherItems,
        closeAllWorkspaceSwitchers,
        _wsSwitcherState,
        openWorkspaceFilesView,
        setSseBadge,
        renderWorkspaceConsoleHostAndSsePill,
        renderWorkspaceConsoleHarvestAuditPill,
        renderAcpModelEffortPill,
        renderAcpStatusIndicators,
        renderWorkspaceConsoleControls,
        renderWorkspaceConsolePendingBanner,
        triggerWorkspaceResourcesSync,
        renderWsDetailResourcesSection,
        renderWorkspaceFilesView,
        renderConsoleQueuedItemsBar,
        renderAcpTurnCard,
        computeAcpTurnRenderSig,
        ingestSessionUpdate,
        renderWsDetail,
        syncAcpDefaultSelectPair,
        resolveEffortDisplayMeta,
        resolveActiveSessionModelEffort,
        resolveAcpModelDisplayName,
        deriveAcpExecutionStatus,
        applyAcpModelEffortPayload,
        applyFetchedConsoleState,
        isSnapshotRunningNonAcp,
        reconcileConsoleDetailItemsWithSnapshot,
        mergeConsoleOutputTail,
        renderConsoleOutput,
        launchOnDemandPtyShell,
        stopOccupyingOtherItemForAcp,
        disconnectConsoleSse,
        schedulePtyDispatchResync,
        resolveActivePtyTargetItemId,
        markAcpRuntimeIdleInMemory,
        switchConsoleToAcpMode,
        getActiveConsolePtyItem,
        isOnDemandPtyItem,
        scheduleConsoleReconnect,
        syncLiveConsoleInteractiveState,
        connectConsoleSse,
        teardownWorkspaceFilesView,
        completeActiveAcpSession,
        setConsoleMenuOpen,
        scrollConsoleViewportToBottom,
        updateAdminAuthBadge,
        updateAcpClockDomOnly,
        formatReadableConsoleError,
        renderConsoleBanner,
        computeConsoleWorkspaceSyncSig,
        getConsoleAttachCapability,
        getConsoleActiveAppendStageMeta,
        isWorkspaceNodeInitializing,
        buildWsRowMenuHtml,
        syncWorkspaceRecordImmutably,
        enqueueComposerInput,
        submitAcpWorkspaceTurn,
        loadSessionHistoryIntoConsole,
      };`,
    sandbox,
    { filename: 'app.js' }
  );
  sandbox.__toasts = toasts;
  sandbox.toast = msg => toasts.push(msg);

  return {
    app: sandbox.__v26,
    doc: sandbox.document,
    win: sandbox.window,
    domById,
    pendingTimers,
    toasts,
    createEl,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
    dispatchWindowResize: () => {
      const arr = windowListeners.get('resize') || [];
      for (const fn of arr) fn({ type: 'resize' });
    },
    dispatchDocClick: async target => {
      const arr = docListeners.get('click') || [];
      const evt = { preventDefault() {}, target };
      for (const fn of arr) await fn(evt);
    },
    setQsaOverride: (sel, fn) => qsaOverrides.set(sel, fn),
    flushTimers: () => {
      const entries = Array.from(pendingTimers.entries());
      pendingTimers.clear();
      for (const [, entry] of entries) {
        if (typeof entry.fn === 'function') entry.fn();
      }
    },
  };
}

test('index.html enforces console UX deduplication, P0-P3 domain menus, and T0 static security invariants', () => {
  // Zero inline JS handler attributes in index.html
  assert.equal(/\son(click|change|input|submit|keydown)\s*=/i.test(indexHtmlRaw), false);

  // Sole desktop version entry in sidebar; header version badge mobile-only (lg:hidden)
  assert.match(indexHtmlRaw, /<button[^>]*id="sidebar-console-version"[^>]*type="button"/);
  assert.match(indexHtmlRaw, /<button[^>]*id="header-version-badge"[^>]*class="[^"]*\blg:hidden\b/);
  // Sidebar footer auth wrapper carries sb-label so sidebar collapse hides it cleanly
  assert.match(indexHtmlRaw, /<div class="sb-label flex items-center gap-1\.5 min-w-0 flex-1">\s*<div id="conn-badge"/);
  assert.match(indexHtmlRaw, /<button id="wc-ws-manage-btn"[^>]*aria-haspopup="menu"[^>]*aria-expanded="false"[^>]*aria-controls="wc-ws-manage-menu"/);
  assert.match(indexHtmlRaw, /<div id="wc-ws-manage-menu"[^>]*role="menu"[^>]*aria-labelledby="wc-ws-manage-btn"/);
  assert.match(indexHtmlRaw, /<div id="wc-ws-switcher-wrap"[^>]*\bmax-w-full\b/);
  assert.match(indexHtmlRaw, /<button id="wc-ws-switcher"[^>]*aria-haspopup="dialog"[^>]*aria-expanded="false"[^>]*aria-controls="wc-ws-switcher-menu"[^>]*\bmin-w-0\b[^>]*\bmax-w-full\b/);
  assert.match(indexHtmlRaw, /<div id="wc-ws-switcher-list"[^>]*role="listbox"[^>]*aria-labelledby="wc-ws-switcher"/);
  assert.match(indexHtmlRaw, /<div id="fe-ws-switcher-wrap"[^>]*\bmax-w-full\b/);
  assert.match(indexHtmlRaw, /<button id="fe-ws-switcher"[^>]*aria-haspopup="dialog"[^>]*aria-expanded="false"[^>]*aria-controls="fe-ws-switcher-menu"[^>]*\bmin-w-0\b[^>]*\bmax-w-full\b/);
  assert.match(indexHtmlRaw, /<div id="fe-ws-switcher-list"[^>]*role="listbox"[^>]*aria-labelledby="fe-ws-switcher"/);
  assert.doesNotMatch(indexHtmlRaw, /<select[^>]*id="(?:wc|fe)-ws-switcher"/);
  assert.match(indexHtmlRaw, /<button id="wc-more-btn"[^>]*aria-haspopup="menu"[^>]*aria-expanded="false"[^>]*aria-controls="wc-more-menu"/);
  assert.match(indexHtmlRaw, /<div id="wc-more-menu"[^>]*role="region"[^>]*aria-labelledby="wc-more-btn"/);
  assert.match(indexHtmlRaw, /<label for="wc-perm-select"/);
  const stylesCssRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');
  assert.equal(stylesCssRaw.includes('.acp-status-bar-running'), false);
  assert.match(stylesCssRaw, /#app-main-content\.console-immersive-main[\s\S]*flex:\s*0 0 auto;[\s\S]*height:\s*100dvh;[\s\S]*overflow-y:\s*auto;/);
  assert.doesNotMatch(stylesCssRaw, /#app-main-content\.console-immersive-main\s*\{[^}]*overflow-x:\s*visible/);
  assert.match(stylesCssRaw, /@media\s*\(max-height:\s*539px\)\s*\{\s*#app-main-content\.console-immersive-main\s*\{[^}]*flex:\s*0 0 auto;[^}]*overflow:\s*visible;/);
  assert.match(stylesCssRaw, /#app-main-content\.console-immersive-main\s*>\s*#tab-workspace-console:not\(\.hidden\)[\s\S]*margin-top:\s*0;/);
  assert.match(stylesCssRaw, /\.fe-media-canvas img\.svg-no-intrinsic-size/);
  assert.doesNotMatch(stylesCssRaw, /\.fe-media-canvas img\.fit-mode\.svg-no-intrinsic-size/);

  // Global header & main have stable IDs for immersive console mode
  assert.match(indexHtmlRaw, /<header[^>]*id="app-global-header"/);
  assert.match(indexHtmlRaw, /<main[^>]*id="app-main-content"/);

  // Workspace Manage menu houses low-frequency workspace ops & P3 release host (cross-node migrate is no longer bright blue primary button)
  const manageIdx = indexHtmlRaw.indexOf('id="wc-ws-manage-menu"');
  const fullscreenIdx = indexHtmlRaw.indexOf('id="wc-fullscreen-btn"');
  assert.ok(manageIdx > 0 && fullscreenIdx > manageIdx);
  const manageBlock = indexHtmlRaw.slice(manageIdx, fullscreenIdx);
  assert.ok(manageBlock.includes('id="wc-manage-pause-slot"'));
  assert.match(manageBlock, /id="wc-act-states"[^>]*role="menuitem"/);
  assert.match(manageBlock, /id="wc-act-patch"[^>]*role="menuitem"/);
  assert.match(manageBlock, /id="wc-act-context-refresh"[^>]*role="menuitem"/);
  assert.match(manageBlock, /id="wc-act-migrate"[^>]*role="menuitem"/);
  assert.match(manageBlock, /role="separator"/);
  assert.match(manageBlock, /id="wc-more-release-host"[^>]*role="menuitem"/);
  assert.doesNotMatch(manageBlock, /id="wc-act-migrate"[^>]*bg-indigo-600/);

  // T0 Invariant: context drawer stays strictly read-only (no force-refresh controls inside drawer HTML)
  const ctxDrawerStart = indexHtmlRaw.indexOf('id="context-drawer-backdrop"');
  const ctxDrawerEnd = indexHtmlRaw.indexOf('id="host-drawer-backdrop"', ctxDrawerStart);
  assert.ok(ctxDrawerStart > 0 && ctxDrawerEnd > ctxDrawerStart);
  const ctxDrawerSlice = indexHtmlRaw.slice(ctxDrawerStart, ctxDrawerEnd);
  assert.equal(ctxDrawerSlice.includes('强制刷新'), false);
  assert.equal(ctxDrawerSlice.includes('crw-'), false);

  // Session More menu houses session/stream ops + end-session, NOT release-host
  const moreIdx = indexHtmlRaw.indexOf('id="wc-more-menu"');
  const exitFsIdx = indexHtmlRaw.indexOf('id="wc-exit-fullscreen-btn"');
  assert.ok(moreIdx > 0 && exitFsIdx > moreIdx);
  const moreBlock = indexHtmlRaw.slice(moreIdx, exitFsIdx);
  assert.match(moreBlock, /<div role="menu"/);
  assert.match(moreBlock, /role="menuitem"[^>]*id="wc-more-refresh-status"/);
  assert.match(moreBlock, /role="menuitem"[^>]*id="wc-more-complete-session"/);
  assert.equal(moreBlock.includes('id="wc-more-release-host"'), false);

  // PTY toolbar includes explicit quick switch-to-ACP button alongside quick-launch
  const ptyCtrlStart = indexHtmlRaw.indexOf('id="wc-pty-controls"');
  assert.ok(ptyCtrlStart > 0 && moreIdx > ptyCtrlStart);
  const ptyCtrlSlice = indexHtmlRaw.slice(ptyCtrlStart, moreIdx);
  assert.match(ptyCtrlSlice, /<button[^>]*id="wc-pty-switch-acp-btn"[^>]*type="button"[^>]*>切换 ACP 对话<\/button>/);

  // T0 Invariant: #wc-jump-bottom-btn must sit immediately after #wc-primary-viewport inside same relative container
  const vpIdx = indexHtmlRaw.indexOf('id="wc-primary-viewport"');
  const jumpIdx = indexHtmlRaw.indexOf('id="wc-jump-bottom-btn"');
  assert.ok(vpIdx > 0 && jumpIdx > vpIdx && jumpIdx - vpIdx < 240);

  // T0 Invariant: single submit button inside #wc-composer-form; no standalone review append button
  const formStart = indexHtmlRaw.indexOf('id="wc-composer-form"');
  const formEnd = indexHtmlRaw.indexOf('</form>', formStart);
  const formSlice = indexHtmlRaw.slice(formStart, formEnd);
  const submitMatches = formSlice.match(/type="submit"/g) || [];
  assert.equal(submitMatches.length, 1);
  assert.ok(formSlice.includes('id="wc-stop-turn-btn"'));
  assert.equal(formSlice.includes('id="wc-composer-enqueue-btn"'), false);
  assert.equal(indexHtmlRaw.includes('wc-composer-enqueue'), false);
  assert.equal(formSlice.includes('id="wc-composer-append-review-btn"'), false);
  assert.equal(indexHtmlRaw.includes('追加评审补充'), false);
});

test('switchTab hides global header in workspace-console and restores it when switching away', () => {
  const { app, domById } = createConsoleUxHarness();
  const header = domById.get('app-global-header');
  const main = domById.get('app-main-content');

  app.state.liveConsole.open = true;
  app.switchTab('workspace-console', { updateHash: false });
  assert.equal(header.classList.contains('hidden'), true);
  assert.equal(main.classList.contains('console-immersive-main'), true);

  app.switchTab('workspaces', { updateHash: false });
  assert.equal(header.classList.contains('hidden'), false);
  assert.equal(main.classList.contains('console-immersive-main'), false);
});

test('syncWorkspaceConsoleHeaderMeta merges Node+SSE pill, deduplicates meta, and promotes Resume CTA on PAUSED', () => {
  const { app, domById } = createConsoleUxHarness();
  const ws = {
    workspace_id: 'WS-1',
    name: 'TaskFlow Core',
    status: 'ACTIVE',
    version: 3,
    assigned_node_id: 'node-alpha',
    current_epoch: 2,
    context_revision: 167,
    head_commit_sha: 'b097b13abcdef999',
    common_goal: 'Manage taskflow',
  };
  app.state.allWorkspaces = [ws];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    interactive: true,
    epoch: 2,
    sseLabel: 'SSE 实时连接中',
    sseTone: 'emerald',
  };

  app.syncWorkspaceConsoleHeaderMeta();

  // Unified Node + SSE pill shows concise node ID with Epoch+SSE in tooltip
  const hostEl = domById.get('wc-hosting-badge');
  assert.ok(hostEl.innerHTML.includes('node-alpha'));
  assert.equal(hostEl.innerHTML.includes('Epoch 2'), false);
  assert.ok(hostEl.title.includes('Epoch 2'));
  assert.ok(hostEl.title.includes('SSE 实时连接中'));
  assert.equal(hostEl.dataset.sseReconnect, '');

  // Compact meta omits workspaces/ and Epoch duplication
  const metaEl = domById.get('wc-ws-meta');
  assert.equal(metaEl.textContent, 'rev 167 · b097b13a');
  assert.ok(metaEl.title.includes('Epoch 2'));
  assert.ok(metaEl.title.includes('b097b13abcdef999'));

  // ACTIVE puts PAUSE inside manage menu, leaving topbar #wc-lifecycle-actions empty
  assert.equal(domById.get('wc-lifecycle-actions').innerHTML, '');
  assert.ok(domById.get('wc-manage-pause-slot').innerHTML.includes('data-act="PAUSE"'));

  // SSE degradation flips #wc-hosting-badge into clickable reconnect pill
  app.setSseBadge('重连中 (2/5)', 'border-amber-200 bg-amber-50 text-amber-700');
  assert.equal(hostEl.dataset.sseReconnect, '1');
  assert.ok(hostEl.innerHTML.includes('重连'));

  // PAUSED promotes Resume CTA into topbar #wc-lifecycle-actions and clears pause slot
  ws.status = 'PAUSED';
  app.state.liveConsole.wsStatus = 'PAUSED';
  app.syncWorkspaceConsoleHeaderMeta();
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('data-act="RESUME"'));
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('恢复运行'));
  assert.equal(domById.get('wc-manage-pause-slot').innerHTML, '');

  // Healthy harvest pill uses quiet slate styling while keeping expected text
  app.state.wsHarvestAuditById['WS-1'] = {
    workspace_id: 'WS-1',
    level: 'HEALTHY',
    pending_dispatched_drafts: 0,
  };
  app.renderWorkspaceConsoleHarvestAuditPill();
  const hPill = domById.get('wc-harvest-audit-pill');
  assert.ok(hPill.innerHTML.includes('✓ 已对齐'));
  assert.ok(hPill.innerHTML.includes('bg-slate-50'));
});

test('Effort display handles all 4 backend capability states across toolbar, turn card, and modal helper', () => {
  const { app, domById } = createConsoleUxHarness();
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    channel: 'acp',
    sessionKey: 'main',
    agentProfile: 'agy',
    interactive: true,
    detail: { workspace: { workspace_id: 'WS-1', status: 'ACTIVE' }, items: [] },
    snapshot: { sessions: [] },
    turnsBySession: {
      main: {
        turnOrder: [1],
        turns: {
          1: {
            turnIndex: 1,
            completed: true,
            modelId: 'gemini-pro-orchestrator-neon',
            modelName: 'Orchestrator (Neon)',
            thoughtLevel: '',
            thoughtLevelName: '',
            assistantText: 'done',
          },
        },
        currentModel: 'gemini-pro-orchestrator-neon',
        currentModelName: 'Orchestrator (Neon)',
        availableModels: [
          { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
          { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
        ],
        availableThoughtLevels: [],
      },
    },
    executions: [],
  };

  // State 3: Orchestrator with no server thought levels -> read-only Effort: 自适应 + NO duplicate "Orchestrator" label
  app.renderAcpModelEffortPill();
  const mePill = domById.get('wc-acp-model-effort-pill');
  assert.equal(mePill.classList.contains('hidden'), false);
  assert.ok(mePill.innerHTML.includes('>模型<'));
  assert.equal(/>\s*Orchestrator\s*<\/span>/.test(mePill.innerHTML), false);
  assert.ok(mePill.innerHTML.includes('>Effort<'));
  assert.ok(mePill.innerHTML.includes('自适应'));
  assert.doesNotMatch(mePill.innerHTML, /data-acp-config-select="thought_level"/);

  // State 1 (on Orchestrator too!): if server explicitly returns available_thought_levels, UI respects backend truth!
  app.state.liveConsole.turnsBySession.main.availableThoughtLevels = [
    { value: 'low', name: 'Low' },
    { value: 'high', name: 'High' },
  ];
  app.state.liveConsole.turnsBySession.main.currentThoughtLevel = 'high';
  app.renderAcpModelEffortPill();
  assert.match(mePill.innerHTML, /data-acp-config-select="thought_level"/);
  assert.ok(mePill.innerHTML.includes('border-purple-200'));

  // Non-Orchestrator with full snapshot where current_thought_level=null still preserves availableThoughtLevels!
  const nonOrchBucket = app.state.liveConsole.turnsBySession.main;
  app.applyAcpModelEffortPayload(
    nonOrchBucket,
    null,
    {
      current_model: 'gemini-4-neon',
      current_model_name: 'Gemini 4 Neon',
      current_thought_level: null,
      available_thought_levels: [
        { value: 'low', name: 'Low' },
        { value: 'medium', name: 'Medium' },
        { value: 'high', name: 'High' },
      ],
    },
    true,
    'main'
  );
  const resolved = app.resolveActiveSessionModelEffort('main');
  assert.equal(resolved.availableThoughtLevels.length, 3);
  assert.equal(resolved.thoughtLevel, '');
  app.renderAcpModelEffortPill();
  assert.match(mePill.innerHTML, /data-acp-config-select="thought_level"/);

  // Turn card header displays paired model + Effort badge across Orchestrator / explicit / non-Orch default
  // Also resolves raw modelId slug (when modelName absent) cleanly via AGY_FALLBACK_MODEL_OPTIONS
  const orchCard = app.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    modelId: 'gemini-pro-orchestrator-neon',
    modelName: '',
    thoughtLevel: '',
    assistantText: 'ok',
  });
  assert.ok(orchCard.includes('Orchestrator (Neon)'));
  assert.ok(orchCard.includes('Effort: 自适应'));

  const highCard = app.renderAcpTurnCard({
    turnIndex: 2,
    completed: true,
    modelId: 'gemini-4-neon',
    modelName: 'Gemini 4 Neon',
    thoughtLevel: 'high',
    thoughtLevelName: 'High',
    assistantText: 'ok',
  });
  assert.ok(highCard.includes('Effort: High'));
  assert.ok(highCard.includes('border-purple-200'));

  const defaultCard = app.renderAcpTurnCard({
    turnIndex: 3,
    completed: true,
    modelId: 'gemini-4-carbon',
    modelName: 'Gemini 4 Carbon',
    thoughtLevel: '',
    assistantText: 'ok',
  });
  assert.ok(defaultCard.includes('Effort: 默认'));

  // Modal default select pair updates Orchestrator wording cleanly
  const cwModel = domById.get('cw-acp-model');
  const cwThought = domById.get('cw-acp-thought-level');
  app.syncAcpDefaultSelectPair('cw-acp-model', 'cw-acp-thought-level', 'gemini-pro-orchestrator-neon', '');
  assert.equal(cwThought.disabled, true);
  assert.ok(cwThought.innerHTML.includes('自适应（自动调度）'));
  app.syncAcpDefaultSelectPair('cw-acp-model', 'cw-acp-thought-level', 'gemini-4-neon', 'medium');
  assert.equal(cwThought.disabled, false);
  assert.ok(cwThought.innerHTML.includes('默认 / 不指定'));
});

test('Console hides bottom duplicate bar during normal run/idle, moves Stop to composer, and shows intervention bar only when needed', () => {
  const { app, domById } = createConsoleUxHarness();
  const ws = { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', assigned_node_id: 'node-1' };
  app.state.allWorkspaces = [ws];

  const baseConsole = {
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main', 'sub-review-01'],
    agentProfile: 'agy',
    interactive: true,
    sseTone: 'emerald',
    sseLabel: 'SSE 实时连接中',
    activeItemId: 'ITM-1',
    executions: [],
    queuedPrompts: [],
    turnsBySession: {
      main: {
        turnOrder: [1],
        turns: {
          1: {
            turnIndex: 1,
            completed: false,
            startedAt: Date.now() - 30_000,
            lastEventAt: Date.now() - 10_000,
          },
        },
      },
    },
    detail: {
      workspace: ws,
      items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }],
    },
    snapshot: {
      node_id: 'node-1',
      sessions: [{ session_key: 'main', status: 'RUNNING', turn_count: 1, active_item_id: 'ITM-1' }],
    },
  };

  // 1. Normal active turn (<180s silence, healthy SSE): bottom yellow bar stays HIDDEN; single merged submit ("发送") carries Ctrl+Enter queue hint
  app.state.liveConsole = structuredClone(baseConsole);
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-channel-pill').textContent, 'ACP');
  assert.equal(domById.get('wc-acp-status-bar').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-stop-turn-btn').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-composer-enqueue-btn'), undefined);
  assert.equal(domById.get('wc-composer-submit').textContent, '发送');
  assert.ok(domById.get('wc-composer-submit').title.includes('Ctrl+Enter'));
  assert.ok(domById.get('wc-composer-input').placeholder.includes('排下一轮请按 Ctrl+Enter'));
  assert.equal(domById.get('wc-composer-input').placeholder.includes('请点「加入队列」'), false);
  assert.equal(domById.get('wc-acp-status-pill').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-acp-status-pill').innerHTML.includes('已运行'), false);

  // 1b. Non-appendable busy turn (guardAutoFix): single submit button switches to "加入队列"
  app.state.liveConsole.turnsBySession.main.turns[1].guardAutoFix = { round: 1, maxRounds: 2, failedRuleIds: ['r1'] };
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-composer-submit').textContent, '加入队列');
  assert.equal(domById.get('wc-composer-submit').title.includes('Ctrl+Enter'), false);
  delete app.state.liveConsole.turnsBySession.main.turns[1].guardAutoFix;

  // 1c. Cross-session busy (busy_other_session): single submit button switches to "加入队列"
  app.state.liveConsole.sessionKey = 'sub-other';
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-composer-submit').textContent, '加入队列');
  assert.equal(domById.get('wc-composer-submit').title.includes('Ctrl+Enter'), false);
  app.state.liveConsole.sessionKey = 'main';

  // 2. Idle main session: bar, pill, and Stop all hidden; submit reads "发送"; complete-session stays in More menu only
  app.state.liveConsole.turnsBySession.main.turns[1].completed = true;
  app.state.liveConsole.detail.items[0].status = 'SESSION_IDLE';
  app.state.liveConsole.snapshot.sessions[0].status = 'IDLE';
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-acp-status-bar').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-acp-status-pill').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-stop-turn-btn').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-composer-submit').textContent, '发送');
  assert.equal(domById.get('wc-complete-session-btn').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-more-complete-session').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-more-switch-acp').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-more-switch-pty').classList.contains('hidden'), false);

  // 3. Temporary idle sub-session reveals inline complete-session button
  app.state.liveConsole.sessionKey = 'sub-review-01';
  app.state.liveConsole.detail.items[0].driver_config.session_key = 'sub-review-01';
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-complete-session-btn').classList.contains('hidden'), false);

  // 4. Stalled turn (>=180s without event) triggers intervention bottom bar
  app.state.liveConsole = structuredClone(baseConsole);
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 190_000;
  app.state.liveConsole.turnsBySession.main.turns[1].startedAt = Date.now() - 250_000;
  app.renderAcpStatusIndicators();
  const bar = domById.get('wc-acp-status-bar');
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('超过 3 分钟无新事件'));
  assert.ok(bar.innerHTML.includes('data-action="wc-refresh-status"'));
  assert.ok(bar.innerHTML.includes('data-action="wc-interrupt-turn"'));

  // 5. SSE degraded in idle state triggers bottom alert bar with wc-reconnect-sse and updates text live
  app.state.liveConsole.turnsBySession.main.turns[1].completed = true;
  app.state.liveConsole.detail.items[0].status = 'SESSION_IDLE';
  app.state.liveConsole.snapshot.sessions[0].status = 'IDLE';
  app.setSseBadge('重连中 (1/5)', 'border-amber-200 bg-amber-50 text-amber-700');
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('重连中 (1/5)'));
  assert.ok(bar.innerHTML.includes('data-action="wc-reconnect-sse"'));
  app.setSseBadge('重连中 (2/5)', 'border-amber-200 bg-amber-50 text-amber-700');
  assert.ok(bar.innerHTML.includes('重连中 (2/5)'));
  app.setSseBadge('实时流连接断开', 'border-rose-200 bg-rose-50 text-rose-700');
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('实时流连接断开'));
  assert.ok(bar.innerHTML.includes('data-action="wc-reconnect-sse"'));

  // 6. Cross-session running shows switch button in bottom bar, keeps composer Stop hidden (no dual buttons),
  //    and does NOT confuse idle main timestamps with isStalled!
  app.state.liveConsole = structuredClone(baseConsole);
  app.state.liveConsole.ssePhase = 'connected';
  app.state.liveConsole.sseTone = 'emerald';
  app.state.liveConsole.sseLabel = 'SSE 实时连接中';
  app.state.liveConsole.sessionKey = 'main';
  app.state.liveConsole.turnsBySession.main.turns[1].completed = true;
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 900_000;
  app.state.liveConsole.snapshot.sessions = [
    { session_key: 'main', status: 'IDLE', last_activity_at: new Date(Date.now() - 900_000).toISOString() },
    { session_key: 'sub-review-01', status: 'RUNNING', active_item_id: 'ITM-2', last_activity_at: new Date().toISOString() },
  ];
  app.state.liveConsole.detail.items = [
    { item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'SESSION_IDLE', driver_config: { session_key: 'main' } },
    { item_id: 'ITM-2', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'sub-review-01' } },
  ];
  app.renderAcpStatusIndicators();
  assert.equal(bar.classList.contains('hidden'), false);
  assert.equal(bar.innerHTML.includes('分钟无新事件'), false);
  assert.ok(bar.innerHTML.includes('data-action="wc-switch-running-session"'));
  assert.ok(bar.innerHTML.includes('sub-review-01'));
  assert.equal(domById.get('wc-stop-turn-btn').classList.contains('hidden'), true);
});

test('Transient SSE handshake never flashes error/degraded bar, and PAUSED workspace avoids duplicate bottom bar', () => {
  const { app, domById } = createConsoleUxHarness();
  const ws = {
    workspace_id: 'WS-2',
    name: 'Demo',
    status: 'ACTIVE',
    version: 1,
    assigned_node_id: 'node-2',
    current_epoch: 1,
  };
  app.state.allWorkspaces = [ws];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-2',
    wsStatus: 'ACTIVE',
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    detail: { workspace: ws, items: [] },
    snapshot: { node_id: 'node-2', sessions: [] },
    turnsBySession: { main: { turnOrder: [], turns: {} } },
    executions: [],
  };

  app.setSseBadge('签发 Ticket...', 'border-amber-200 bg-amber-50 text-amber-700', { phase: 'connecting' });
  const hostEl = domById.get('wc-hosting-badge');
  const bar = domById.get('wc-acp-status-bar');
  assert.equal(hostEl.dataset.sseReconnect, '');
  assert.ok(hostEl.innerHTML.includes('连接中...'));
  assert.equal(hostEl.innerHTML.includes('重连'), false);
  assert.equal(bar.classList.contains('hidden'), true);

  // PAUSED with healthy offline SSE keeps bottom bar hidden while topbar promotes Resume
  ws.status = 'PAUSED';
  app.state.liveConsole.wsStatus = 'PAUSED';
  app.state.liveConsole.interactive = false;
  app.setSseBadge('离线快照 (已暂停)', 'border-slate-200 bg-slate-100 text-slate-600');
  app.syncWorkspaceConsoleHeaderMeta();
  app.renderAcpStatusIndicators();
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('恢复运行'));
  assert.equal(bar.classList.contains('hidden'), true);

  // When !w (workspace temporarily missing), clear stale lifecycle/pause actions
  app.state.allWorkspaces = [];
  app.state.liveConsole.detail = null;
  app.syncWorkspaceConsoleHeaderMeta();
  assert.equal(domById.get('wc-lifecycle-actions').innerHTML, '');
  assert.equal(domById.get('wc-manage-pause-slot').innerHTML, '');
});

test('Live Orchestrator switch clears stale thought levels even when runtime fetch fails', async () => {
  const { app, domById } = createConsoleUxHarness({
    sendWorkspaceInput: async () => ({ ok: true }),
    getWorkspaceRuntime: async () => {
      throw new Error('runtime fetch transient fail');
    },
  });
  const ws = { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', current_epoch: 1 };
  app.state.allWorkspaces = [ws];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    epoch: 1,
    channel: 'acp',
    sessionKey: 'main',
    agentProfile: 'agy',
    interactive: true,
    detail: { workspace: ws, items: [] },
    snapshot: { sessions: [{ session_key: 'main', status: 'IDLE' }] },
    turnsBySession: {
      main: {
        turnOrder: [],
        turns: {},
        currentModel: 'gemini-4-neon',
        currentModelName: 'Gemini 4 Neon',
        currentThoughtLevel: 'high',
        currentThoughtLevelName: 'High',
        availableModels: [
          { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
          { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
        ],
        availableThoughtLevels: [
          { value: 'low', name: 'Low' },
          { value: 'high', name: 'High' },
        ],
      },
    },
    executions: [],
  };

  const pill = domById.get('wc-acp-model-effort-pill');
  const fakeSel = {
    value: 'gemini-pro-orchestrator-neon',
    selectedIndex: 0,
    options: [{ textContent: 'Orchestrator (Neon)' }],
    getAttribute: k => (k === 'data-acp-config-select' ? 'model' : null),
    closest: s => (s === '[data-acp-config-select]' ? fakeSel : null),
  };
  await pill.dispatchEvent({ type: 'change', target: fakeSel });

  const bucket = app.state.liveConsole.turnsBySession.main;
  assert.equal(bucket.availableThoughtLevels.length, 0);
  assert.equal(bucket.currentThoughtLevel, null);
  assert.ok(pill.innerHTML.includes('自适应'));
  assert.doesNotMatch(pill.innerHTML, /data-acp-config-select="thought_level"/);
});

test('Menus sync aria-expanded and close on Escape, scroll pill clears unread state, and detail/clock/session confirm work', async () => {
  const { app, domById, createEl, dispatchDocEvent, setQsaOverride } = createConsoleUxHarness({
    getAdminToken: () => 'tok-1',
  });

  // Escape closes wc-ws-manage-menu and wc-more-menu + resets aria-expanded when liveConsole is open
  app.state.liveConsole.open = true;
  const manageBtn = domById.get('wc-ws-manage-btn');
  const manageMenu = domById.get('wc-ws-manage-menu');
  const moreBtn = domById.get('wc-more-btn');
  const moreMenu = domById.get('wc-more-menu');
  app.setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', true);
  assert.equal(manageMenu.classList.contains('hidden'), false);
  assert.equal(manageBtn.getAttribute('aria-expanded'), 'true');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(manageMenu.classList.contains('hidden'), true);
  assert.equal(manageBtn.getAttribute('aria-expanded'), 'false');

  app.setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', true);
  assert.equal(moreMenu.classList.contains('hidden'), false);
  assert.equal(moreBtn.getAttribute('aria-expanded'), 'true');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(moreMenu.classList.contains('hidden'), true);
  assert.equal(moreBtn.getAttribute('aria-expanded'), 'false');

  // Scroll helper resets unread indicator and hides #wc-jump-bottom-btn
  const vp = domById.get('wc-primary-viewport');
  vp.scrollTop = 0;
  vp.scrollHeight = 1200;
  vp.clientHeight = 400;
  app.state.liveConsole.open = true;
  app.state.liveConsole.channel = 'acp';
  app.state.liveConsole.hasUnreadBelow = true;
  app.scrollConsoleViewportToBottom({ smooth: true });
  assert.equal(app.state.liveConsole.hasUnreadBelow, false);
  assert.equal(app.state.liveConsole.autoFollow, true);
  assert.equal(domById.get('wc-jump-bottom-btn').classList.contains('hidden'), true);

  // Sidebar auth button reflects token state alongside global header auth button
  app.state.adminAuthRequired = true;
  app.updateAdminAuthBadge();
  assert.equal(domById.get('sidebar-auth-btn').textContent, '鉴权就绪');

  // renderWsDetail displays friendly model + Effort in both card text and tooltip
  app.state.openWsId = 'WS-1';
  app.state.wsDetail = {
    workspace: {
      workspace_id: 'WS-1',
      name: 'Proj',
      status: 'ACTIVE',
      priority: 'P1',
      required_slots: 1,
      disk_quota_mb: 512,
      default_acp_model: 'gemini-pro-orchestrator-neon',
      default_acp_thought_level: '',
    },
    tasks: [],
    items: [],
    linked_drafts: [],
  };
  app.renderWsDetail();
  const detailHtml = domById.get('ws-detail-body').innerHTML;
  assert.ok(detailHtml.includes('Orchestrator (Neon) · Effort: 自适应'));
  assert.ok(detailHtml.includes('title="Orchestrator (Neon) (gemini-pro-orchestrator-neon) · Effort: 自适应"'));

  // completeActiveAcpSession prompts confirm modal for persistent main session
  app.state.liveConsole.wsId = 'WS-1';
  app.state.liveConsole.interactive = true;
  app.state.liveConsole.sessionKey = 'main';
  app.state.liveConsole.detail = {
    workspace: { workspace_id: 'WS-1', status: 'ACTIVE' },
    items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'SESSION_IDLE', driver_config: { session_key: 'main' } }],
  };
  await app.completeActiveAcpSession();
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  assert.ok(domById.get('confirm-modal-title').textContent.includes('main'));

  // updateAcpClockDomOnly supports compact elapsed format (no "已运行" prefix on topbar pill)
  const compactClockEl = createEl('span');
  compactClockEl.dataset.acpElapsed = 'compact';
  const normalClockEl = createEl('span');
  setQsaOverride('[data-acp-elapsed]', () => [compactClockEl, normalClockEl]);
  setQsaOverride('[data-acp-silent]', () => []);
  app.state.liveConsole.detail.items[0].status = 'RUNNING';
  app.state.liveConsole.turnsBySession = {
    main: { turnOrder: [1], turns: { 1: { turnIndex: 1, completed: false, startedAt: Date.now() - 65_000, lastEventAt: Date.now() } } },
  };
  app.renderAcpStatusIndicators();
  app.updateAcpClockDomOnly();
  assert.match(compactClockEl.textContent, /^\d{2}:\d{2}$/);
  assert.match(normalClockEl.textContent, /^已运行 \d{2}:\d{2}$/);
});

test('P1/P2 console UX fixes: stalledMins tick, Escape z-order & focus return, async scrollTo, Orchestrator snapSess clear, openLiveConsole feState teardown, and hostEl disabled', async () => {
  const { app, doc, domById, createEl, dispatchDocEvent, setQsaOverride } = createConsoleUxHarness({
    sendWorkspaceInput: async () => ({ ok: true }),
    getWorkspaceRuntime: async () => {
      throw new Error('runtime fetch fail');
    },
    getWorkspaceDetail: async () => ({
      workspace: { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', assigned_node_id: 'node-1', current_epoch: 1 },
      tasks: [],
      items: [],
    }),
    getWorkspaceResources: async () => [],
    getWorkspaceSessionHistory: async () => ({ turns: [] }),
    getNodes: async () => [],
  });
  const ws = { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', assigned_node_id: 'node-1', current_epoch: 1 };
  app.state.allWorkspaces = [ws];

  // 1. #wc-hosting-badge disabled = !degraded
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    epoch: 1,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    ssePhase: 'connected',
    sseTone: 'emerald',
    sseLabel: 'SSE 实时连接中',
    detail: { workspace: ws, items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }] },
    snapshot: {
      node_id: 'node-1',
      sessions: [
        {
          session_key: 'main',
          status: 'IDLE',
          current_model: 'gemini-4-neon',
          current_thought_level: 'high',
          available_thought_levels: [{ value: 'high', name: 'High' }],
        },
      ],
    },
    turnsBySession: {
      main: {
        turnOrder: [1],
        turns: { 1: { turnIndex: 1, completed: false, startedAt: Date.now() - 200_000, lastEventAt: Date.now() - 185_000 } },
        currentModel: 'gemini-4-neon',
        currentThoughtLevel: 'high',
        availableModels: [
          { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
          { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
        ],
        availableThoughtLevels: [{ value: 'high', name: 'High' }],
      },
    },
    executions: [],
  };
  app.renderWorkspaceConsoleHostAndSsePill();
  const hostBtn = domById.get('wc-hosting-badge');
  assert.equal(hostBtn.disabled, true);
  assert.match(hostBtn.className, /cursor-default/);
  app.state.liveConsole.ssePhase = 'degraded';
  app.state.liveConsole.sseTone = 'amber';
  app.renderWorkspaceConsoleHostAndSsePill();
  assert.equal(hostBtn.disabled, false);
  assert.match(hostBtn.className, /cursor-pointer/);

  // 2. stalledMins ticks from 3 to 4 minutes and [data-acp-silent] stays consistent
  const headlineEl = createEl('span');
  const silentEl = createEl('span');
  setQsaOverride('[data-acp-stalled-headline]', () => [headlineEl]);
  setQsaOverride('[data-acp-silent]', () => [silentEl]);
  setQsaOverride('[data-acp-elapsed]', () => []);
  app.renderAcpStatusIndicators();
  const bar = domById.get('wc-acp-status-bar');
  assert.ok(bar.innerHTML.includes('已等待超过 3 分钟无新事件'));
  // Crossing minute boundary (3 -> 4 min) changes _lastStatusSig and triggers full status bar re-render
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 245_000;
  app.updateAcpClockDomOnly();
  assert.ok(bar.innerHTML.includes('已等待超过 4 分钟无新事件'));
  // Ticking within minute 4 updates DOM spans directly
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 255_000;
  app.updateAcpClockDomOnly();
  assert.equal(headlineEl.textContent, '已等待超过 4 分钟无新事件');
  assert.match(silentEl.textContent, /^最近事件 4m\d+s 前（等待模型\/子任务）$/);
  setQsaOverride('[data-acp-stalled-headline]', () => []);
  setQsaOverride('[data-acp-silent]', () => []);

  // 3. Escape respects z-index (modals before menu) and returns focus to menu button
  const manageBtn = domById.get('wc-ws-manage-btn');
  const manageMenu = domById.get('wc-ws-manage-menu');
  app.setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', true);
  app.openModal('states-modal');
  app.openModal('confirm-modal');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('states-modal').classList.contains('hidden'), false);
  assert.equal(manageMenu.classList.contains('hidden'), false);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('states-modal').classList.contains('hidden'), true);
  assert.equal(manageMenu.classList.contains('hidden'), false);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(manageMenu.classList.contains('hidden'), true);
  assert.equal(manageBtn.getAttribute('aria-expanded'), 'false');
  assert.equal(doc.activeElement, manageBtn);

  // Verify active element restored to trigger button
  app.setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('wc-more-menu').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-more-btn').getAttribute('aria-expanded'), 'false');
  assert.equal(doc.activeElement, domById.get('wc-more-btn'));

  // 4. Async smooth scrollTo keeps jump-bottom hidden during animation window
  const vp = domById.get('wc-primary-viewport');
  vp.scrollTo = () => {}; // Simulate async browser animation (scrollTop still at 0)
  vp.scrollTop = 0;
  vp.scrollHeight = 1400;
  vp.clientHeight = 400;
  app.state.liveConsole.hasUnreadBelow = true;
  app.scrollConsoleViewportToBottom({ smooth: true });
  await vp.dispatchEvent({ type: 'scroll' });
  assert.equal(domById.get('wc-jump-bottom-btn').classList.contains('hidden'), true);
  assert.equal(app.state.liveConsole.hasUnreadBelow, false);
  app.state.liveConsole._jumpingBottomUntil = Date.now() - 1;
  await vp.dispatchEvent({ type: 'scroll' });
  assert.equal(domById.get('wc-jump-bottom-btn').classList.contains('hidden'), false);

  // 5. Orchestrator switch clears snapSess.available_thought_levels when getWorkspaceRuntime fails
  const pill = domById.get('wc-acp-model-effort-pill');
  const sel = {
    value: 'gemini-pro-orchestrator-neon',
    selectedIndex: 0,
    options: [{ textContent: 'Orchestrator (Neon)' }],
    getAttribute: k => (k === 'data-acp-config-select' ? 'model' : null),
    closest: s => (s === '[data-acp-config-select]' ? sel : null),
  };
  await pill.dispatchEvent({ type: 'change', target: sel });
  assert.equal(app.state.liveConsole.snapshot.sessions[0].available_thought_levels.length, 0);
  assert.equal(app.state.liveConsole.snapshot.sessions[0].current_thought_level, null);
  assert.equal(app.resolveActiveSessionModelEffort().availableThoughtLevels.length, 0);
  assert.doesNotMatch(pill.innerHTML, /data-acp-config-select="thought_level"/);

  // 6. openLiveConsole tears down active File Explorer state
  app.feState.open = true;
  app.feState.editing = true;
  app.feState.htmlAllowScripts = true;
  await app.openLiveConsole('WS-1');
  assert.equal(app.feState.open, false);
  assert.equal(app.feState.editing, false);
  assert.equal(app.feState.htmlAllowScripts, false);
});

test('P1/P2 remediation: effort snapshot preservation, clock DOM safety, dirty console guard, z-order Escape, wheel cancel & reconnect badge', async () => {
  const { app, domById, createEl, dispatchDocEvent, setQsaOverride, flushTimers } = createConsoleUxHarness({
    sendWorkspaceInput: async () => {
      throw new Error('backend config option rejected');
    },
    getWorkspaceRuntime: async () => ({ workspace_id: 'WS-1', sessions: [] }),
    getWorkspaceDetail: async () => ({
      workspace: { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', assigned_node_id: 'node-1', current_epoch: 1 },
      tasks: [],
      items: [],
    }),
    getWorkspaceResources: async () => [],
    getWorkspaceSessionHistory: async () => ({ turns: [] }),
    getNodes: async () => [],
  });
  const ws = { workspace_id: 'WS-1', name: 'Proj', status: 'ACTIVE', assigned_node_id: 'node-1', current_epoch: 1 };
  app.state.allWorkspaces = [ws];
  app.state.workspaces = [ws];

  // 1. applyAcpModelEffortPayload preserves thoughtLevel on non-orchestrator snapshot omitting available_thought_levels
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    sessionKeys: ['main'],
    turnsBySession: {
      main: {
        turns: {},
        turnOrder: [],
        seenSeqs: new Set(),
        seenContentKeys: new Set(),
        events: [],
        currentModel: 'gemini-2.5-pro',
        currentThoughtLevel: 'high',
        availableThoughtLevels: [{ value: 'low', label: 'Low' }, { value: 'high', label: 'High' }],
      },
    },
    snapshot: {
      workspace_id: 'WS-1',
      sessions: [{ session_key: 'main', current_model: 'gemini-2.5-pro', current_thought_level: 'high' }],
    },
  };
  const bucket = app.state.liveConsole.turnsBySession.main;
  app.applyAcpModelEffortPayload(
    bucket,
    null,
    { current_model: 'gemini-2.5-pro', current_thought_level: 'high' },
    true,
    'main'
  );
  assert.equal(bucket.currentThoughtLevel, 'high');
  assert.equal(app.state.liveConsole.snapshot.sessions[0].current_thought_level, 'high');

  // applyFetchedConsoleState syncs snap.sessions into turnsBySession
  app.applyFetchedConsoleState('WS-1', null, {
    workspace_status: 'ACTIVE',
    epoch: 1,
    sessions: [
      {
        session_key: 'main',
        status: 'RUNNING',
        current_model: 'gemini-2.5-pro',
        current_thought_level: 'high',
      },
      {
        session_key: 'sub-a',
        status: 'RUNNING',
        current_model: 'claude-sonnet-4-6',
        current_thought_level: 'medium',
        available_thought_levels: [{ value: 'medium', name: 'Medium' }],
      },
    ],
  });
  assert.equal(app.state.liveConsole.turnsBySession['sub-a'].currentModel, 'claude-sonnet-4-6');
  assert.equal(app.state.liveConsole.turnsBySession['sub-a'].currentThoughtLevel, 'medium');

  // Switch failure rolls back _modelCleared
  bucket._modelCleared = true;
  const pill = domById.get('wc-acp-model-effort-pill');
  const failSel = {
    value: 'gemini-2.5-flash',
    selectedIndex: 0,
    options: [{ textContent: 'Gemini 2.5 Flash' }],
    getAttribute: k => (k === 'data-acp-config-select' ? 'model' : null),
    closest: s => (s === '[data-acp-config-select]' ? failSel : null),
  };
  await pill.dispatchEvent({ type: 'change', target: failSel });
  assert.equal(bucket._modelCleared, true);

  // 2. renderAcpStatusIndicators clears hidden bar and updateAcpClockDomOnly skips 0-min headline & never skips clock on sig transition
  const elapsedEl = createEl('span');
  const silentEl = createEl('span');
  const staleHeadlineEl = createEl('span');
  staleHeadlineEl.textContent = 'existing';
  const bar = domById.get('wc-acp-status-bar');
  app.state.liveConsole.detail = {
    workspace: ws,
    items: [{ item_id: 'ITM-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }],
  };
  app.state.liveConsole.turnsBySession.main.turnOrder = [1];
  app.state.liveConsole.turnsBySession.main.turns = {
    1: { turnIndex: 1, completed: false, startedAt: Date.now() - 200_000, lastEventAt: Date.now() - 190_000 },
  };
  app.renderAcpStatusIndicators();
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('已等待超过 3 分钟无新事件'));

  // Transition to non-stalled running state (!showBar): bar must be cleared, and crossing silence threshold must still update elapsedEl/silentEl
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 5_000;
  app.renderAcpStatusIndicators();
  assert.equal(bar.classList.contains('hidden'), true);
  assert.equal(bar.innerHTML, '');

  setQsaOverride('[data-acp-elapsed]', () => [elapsedEl]);
  setQsaOverride('[data-acp-silent]', () => [silentEl]);
  setQsaOverride('[data-acp-stalled-headline]', () => [staleHeadlineEl]);
  app.state.liveConsole.turnsBySession.main.turns[1].lastEventAt = Date.now() - 40_000; // enters long silence (sig change)
  app.updateAcpClockDomOnly();
  assert.match(elapsedEl.textContent, /^已运行 \d{2}:\d{2}$/);
  assert.match(silentEl.textContent, /^最近事件 \d+s 前/);
  assert.equal(staleHeadlineEl.textContent, 'existing');
  setQsaOverride('[data-acp-elapsed]', () => []);
  setQsaOverride('[data-acp-silent]', () => []);
  setQsaOverride('[data-acp-stalled-headline]', () => []);

  // 3. dynamic PAUSE menuitem role & #wc-new-session-box hide on tab leave/open
  app.syncWorkspaceConsoleHeaderMeta();
  assert.match(domById.get('wc-manage-pause-slot').innerHTML, /<button[^>]*role="menuitem"[^>]*data-act="PAUSE"/);
  const newSessBox = domById.get('wc-new-session-box');
  newSessBox.classList.remove('hidden');
  app.syncConsoleImmersiveChrome('workspaces');
  assert.equal(newSessBox.classList.contains('hidden'), true);

  // 4. openLiveConsole respects feConfirmDiscardIfDirty when File Explorer has unsaved edits; confirm & teardown resets state
  app.state.activeTab = 'workspace-files';
  app.feState.open = true;
  app.feState.editing = true;
  app.feState.editPath = 'README.md';
  app.feState.editOriginal = 'old';
  app.feState.editDraft = 'edited-unsaved';
  app.feState.treeLoading = true;
  app.feState.contentLoading = true;
  app.feState.treeError = 'err-t';
  app.feState.contentError = 'err-c';
  app.feState.conflictData = { conflicts: [{}] };
  domById.get('fe-main-card').className = 'fixed inset-0 z-[45]';
  app.openModal('fe-file-op-modal');
  app.openModal('fe-conflict-modal');
  const prevSeqs = {
    tree: app.feState.treeSeq,
    content: app.feState.contentSeq,
    search: app.feState.searchSeq,
    select: app.feState.selectSeq,
  };
  await app.openLiveConsole('WS-1');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  assert.equal(app.feState.open, true);
  assert.equal(app.feState.editDraft, 'edited-unsaved');
  app.closeModal('confirm-modal');

  app.teardownWorkspaceFilesView();
  assert.equal(app.feState.open, false);
  assert.equal(app.feState.editing, false);
  assert.equal(app.feState.editDraft, '');
  assert.equal(app.feState.treeLoading, false);
  assert.equal(app.feState.contentLoading, false);
  assert.equal(app.feState.treeError, null);
  assert.equal(app.feState.contentError, null);
  assert.equal(app.feState.conflictData, null);
  assert.ok(app.feState.treeSeq > prevSeqs.tree);
  assert.ok(app.feState.contentSeq > prevSeqs.content);
  assert.ok(app.feState.searchSeq > prevSeqs.search);
  assert.ok(app.feState.selectSeq > prevSeqs.select);
  assert.equal(domById.get('fe-file-op-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('fe-conflict-modal').classList.contains('hidden'), true);
  assert.ok(domById.get('fe-main-card').className.includes('min-h-[540px]'));

  // 5. Escape dismissLayers respects reverse DOM order for equal z-index and console fullscreen guards
  app.openModal('ws-file-preview-modal');
  app.openModal('draft-cleanup-modal');
  app.openModal('ws-resource-bind-modal');
  app.state.openRowMenuWsId = 'WS-1';
  dispatchDocEvent({ type: 'keydown', key: 'Escape' }); // closes draft-cleanup-modal (z-56 later DOM) before ws-file-preview-modal
  assert.equal(domById.get('draft-cleanup-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' }); // closes ws-file-preview-modal (z-56)
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' }); // closes ws-resource-bind-modal (z-55) before ws-row-menu (z-50)
  assert.equal(domById.get('ws-resource-bind-modal').classList.contains('hidden'), true);
  assert.equal(app.state.openRowMenuWsId, 'WS-1');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' }); // closes ws-row-menu
  assert.equal(app.state.openRowMenuWsId, null);

  // Fullscreen skips hidden wc-ws-manage-menu & exits fullscreen; non-open console ignores stale wc-more-menu
  app.state.liveConsole.open = true;
  app.state.liveConsole.fullscreen = true;
  app.setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(app.state.liveConsole.fullscreen, false);
  assert.equal(domById.get('wc-ws-manage-menu').classList.contains('hidden'), false);
  app.setConsoleMenuOpen('wc-ws-manage-menu', 'wc-ws-manage-btn', false);

  app.state.liveConsole.open = false;
  app.setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', true);
  newSessBox.classList.remove('hidden');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('wc-more-menu').classList.contains('hidden'), false);
  assert.equal(newSessBox.classList.contains('hidden'), false);
  app.setConsoleMenuOpen('wc-more-menu', 'wc-more-btn', false);
  newSessBox.classList.add('hidden');

  // 6. Wheel/touch/pointerdown cancels smooth jump + 720ms fallback timer re-syncs button
  const vp = domById.get('wc-primary-viewport');
  vp.scrollTo = () => {};
  vp.scrollTop = 0;
  vp.scrollHeight = 1400;
  vp.clientHeight = 400;
  app.state.liveConsole.open = true;
  app.state.liveConsole.channel = 'acp';
  app.scrollConsoleViewportToBottom({ smooth: true });
  assert.ok(app.state.liveConsole._jumpingBottomUntil > Date.now());
  await vp.dispatchEvent({ type: 'wheel' });
  assert.equal(app.state.liveConsole._jumpingBottomUntil, 0);
  assert.equal(app.state.liveConsole.autoFollow, false);
  assert.equal(domById.get('wc-jump-bottom-btn').classList.contains('hidden'), false);

  app.scrollConsoleViewportToBottom({ smooth: true });
  assert.ok(app.state.liveConsole._jumpingBottomUntil > 0);
  flushTimers();
  assert.equal(app.state.liveConsole._jumpingBottomUntil, 0);
  assert.equal(domById.get('wc-jump-bottom-btn').classList.contains('hidden'), false);

  // 7. scheduleConsoleReconnect concise terminal message
  app.state.liveConsole.reconnectAttempts = 5;
  app.scheduleConsoleReconnect('WS-1', '流连接中断');
  assert.equal(app.state.liveConsole.sseLabel, '流连接中断 · 自动重连失败');

  // 8. Escape dismiss order prioritizes #context-refresh-wizard-modal (z-59) above #harvest-audit-modal (z-58)
  app.openModal('harvest-audit-modal');
  app.openModal('context-refresh-wizard-modal');
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('context-refresh-wizard-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('harvest-audit-modal').classList.contains('hidden'), false);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('harvest-audit-modal').classList.contains('hidden'), true);
});

test('PTY -> ACP switch releases on-demand PTY, replaces broken SIGINT bar, confirms DAG stop, toggles PTY controls, and guards stale snapshot', async () => {
  const actionCalls = [];
  const inputCalls = [];
  let detailFetchCount = 0;
  let holdActionPromise = null;
  let wsDetailState = null;
  let runtimeSnapState = null;
  const { app, domById, pendingTimers, dispatchDocClick, toasts } = createConsoleUxHarness({
    postTaskItemAction: async (itemId, payload) => {
      actionCalls.push({ itemId, payload });
      if (holdActionPromise) {
        await holdActionPromise;
      }
      const nextStatus =
        payload?.action === 'SKIP'
          ? 'SKIPPED'
          : payload?.action === 'RESUME' || payload?.action === 'START'
            ? 'RUNNING'
            : 'PAUSED';
      if (wsDetailState) {
        const it = wsDetailState.items.find(x => x.item_id === itemId);
        if (it) it.status = nextStatus;
        if (nextStatus === 'RUNNING') {
          wsDetailState.workspace.status = 'ACTIVE';
          wsDetailState.workspace.active_item_id = itemId;
        } else {
          wsDetailState.workspace.status = 'IDLE';
          wsDetailState.workspace.active_item_id = null;
        }
      }
      if (runtimeSnapState) {
        if (nextStatus === 'RUNNING') {
          runtimeSnapState.workspace_status = 'ACTIVE';
          runtimeSnapState.active_item_id = itemId;
          runtimeSnapState.driver_mode = 'PTY_CONSOLE';
          runtimeSnapState.items_runtime_summary[itemId] = ['RUNNING', 0];
        } else {
          runtimeSnapState.workspace_status = 'IDLE';
          runtimeSnapState.active_item_id = null;
          delete runtimeSnapState.items_runtime_summary[itemId];
        }
      }
      return { item_id: itemId, status: nextStatus };
    },
    sendWorkspaceInput: async (wsId, body) => {
      inputCalls.push({ wsId, body });
      return { accepted: true };
    },
    getWorkspaceDetail: async () => {
      detailFetchCount += 1;
      return structuredClone(wsDetailState);
    },
    getWorkspaceRuntime: async () => structuredClone(runtimeSnapState),
    getWorkspaceSessionHistory: async () => ({ events: [] }),
    issueStreamTicket: async () => ({ ticket: 'tkt-1' }),
    buildStreamUrl: () => 'http://127.0.0.1/stream',
  });

  const makeLivePtyConsole = ({ itemName, driverConfig, initialChannel }) => {
    const ptyItem = {
      item_id: 'ITM-PTY-1',
      driver_mode: 'PTY_CONSOLE',
      driver_config: driverConfig,
      name: itemName,
      status: 'RUNNING',
    };
    const origWs = {
      workspace_id: 'WS-PTY-1',
      name: 'PTY Switch WS',
      status: 'ACTIVE',
      assigned_node_id: 'node-1',
      current_epoch: 2,
      active_item_id: 'ITM-PTY-1',
    };
    wsDetailState = {
      workspace: structuredClone(origWs),
      tasks: [],
      items: [ptyItem],
    };
    runtimeSnapState = {
      node_id: 'node-1',
      workspace_status: 'ACTIVE',
      epoch: 2,
      active_item_id: 'ITM-PTY-1',
      driver_mode: 'PTY_CONSOLE',
      items_runtime_summary: { 'ITM-PTY-1': ['RUNNING', 0] },
      sessions: [{ session_key: 'main', status: 'IDLE' }],
      recent_output_tail: [],
    };
    app.state.allWorkspaces = [origWs];
    app.state.workspaces = [origWs];
    app.state.liveConsole = {
      open: true,
      wsId: 'WS-PTY-1',
      wsStatus: 'ACTIVE',
      interactive: true,
      epoch: 2,
      activeItemId: 'ITM-PTY-1',
      driverMode: 'PTY_CONSOLE',
      channel: initialChannel,
      sessionKey: 'main',
      agentProfile: 'agy',
      permissionMode: 'AUTO_IN_WORKSPACE',
      sessionKeys: ['main'],
      turnsBySession: { main: { turns: {}, turnOrder: [], seenSeqs: new Set(), events: [] } },
      executions: [],
      chunks: [],
      rawEvents: [],
      queuedPrompts: [],
      pendingAttachments: [],
      detail: structuredClone(wsDetailState),
      snapshot: structuredClone(runtimeSnapState),
      sse: { close() {} },
      ssePhase: 'connected',
      sseTone: 'emerald',
      sseLabel: 'SSE 实时连接中',
    };
    app.renderConsoleOutput();
    return origWs;
  };

  // Scenario 1: Active on-demand PTY in PTY view -> click #wc-more-switch-acp sends SKIP (terminal), refreshes snapshot/detail immutably, and leaves ACP ready to send
  actionCalls.length = 0;
  const origWs1 = makeLivePtyConsole({
    itemName: '按需终端: bash -i',
    driverConfig: { on_demand_pty: true },
    initialChannel: 'pty',
  });
  assert.equal(domById.get('wc-pty-stop-btn').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-pty-quick-launch-btn').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-composer-input').disabled, false);

  await domById.get('wc-more-switch-acp').dispatchEvent({ type: 'click' });
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].itemId, 'ITM-PTY-1');
  assert.equal(actionCalls[0].payload.action, 'SKIP');
  assert.equal(app.state.liveConsole.channel, 'acp');
  const stAfter1 = app.deriveAcpExecutionStatus();
  assert.equal(stAfter1.isBusy, false);
  assert.equal(stAfter1.code, 'session_idle');
  assert.equal(domById.get('wc-composer-submit').textContent, '发送');
  assert.equal(domById.get('wc-acp-status-bar').classList.contains('hidden'), true);
  assert.equal(app.state.allWorkspaces[0].status, 'IDLE');
  assert.equal(origWs1.status, 'ACTIVE', 'syncWorkspaceRecordImmutably must not mutate prior workspace ref');

  // Scenario 2: Already on ACP view while on-demand PTY occupies workspace -> banner renders 回到 PTY 终端 + 结束终端 (NO broken wc-interrupt-turn), clicking wc-stop-other-item sends SKIP and releases workspace
  actionCalls.length = 0;
  makeLivePtyConsole({
    itemName: '按需终端: bash -i',
    driverConfig: { on_demand_pty: true },
    initialChannel: 'acp',
  });
  const bar = domById.get('wc-acp-status-bar');
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('data-action="wc-switch-pty-view"'));
  assert.ok(bar.innerHTML.includes('回到 PTY 终端'));
  assert.ok(bar.innerHTML.includes('data-action="wc-stop-other-item"'));
  assert.ok(bar.innerHTML.includes('结束终端'));
  assert.equal(bar.innerHTML.includes('data-action="wc-interrupt-turn"'), false);
  assert.equal(domById.get('wc-stop-turn-btn').classList.contains('hidden'), true);

  const stopTarget = {
    dataset: { action: 'wc-stop-other-item', itemId: 'ITM-PTY-1' },
    closest: sel => (sel === '[data-action]' ? stopTarget : null),
  };
  await dispatchDocClick(stopTarget);
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].payload.action, 'SKIP');
  const stAfter2 = app.deriveAcpExecutionStatus();
  assert.equal(stAfter2.isBusy, false);
  assert.equal(stAfter2.code, 'session_idle');
  assert.equal(domById.get('wc-composer-submit').textContent, '发送');

  // Scenario 3: Planned DAG PTY step -> switch to ACP does NOT silently stop it; clicking wc-stop-other-item opens #confirm-modal first
  actionCalls.length = 0;
  makeLivePtyConsole({
    itemName: '构建部署',
    driverConfig: null,
    initialChannel: 'pty',
  });
  assert.equal(app.isOnDemandPtyItem(wsDetailState.items[0]), false);
  await domById.get('wc-more-switch-acp').dispatchEvent({ type: 'click' });
  assert.equal(actionCalls.length, 0);
  assert.equal(app.state.liveConsole.channel, 'acp');
  assert.ok(bar.innerHTML.includes('停止任务'));
  assert.ok(bar.innerHTML.includes('回到 PTY 终端'));
  assert.ok(toasts.some(m => String(m).includes('仍在运行')));

  await dispatchDocClick(stopTarget);
  assert.equal(actionCalls.length, 0, 'DAG item stop must require confirmation');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  await domById.get('confirm-modal-ok').dispatchEvent({ type: 'click' });
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].payload.action, 'PAUSE');
  assert.equal(domById.get('wc-composer-submit').textContent, '发送');

  // Scenario 4: IDLE hosted workspace on PTY view shows 启动终端 and hides 结束终端, disabling PTY composer
  app.state.liveConsole.channel = 'pty';
  app.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-pty-quick-launch-btn').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-pty-stop-btn').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-composer-input').disabled, true);
  assert.equal(domById.get('wc-composer-submit').disabled, true);

  // Scenario 5: Mixed-version snapshot guard never reverts PAUSED PTY back to RUNNING when snap.workspace_status === 'IDLE'
  const detailMixed = {
    workspace: { workspace_id: 'WS-PTY-1', status: 'IDLE', active_item_id: null },
    items: [{ item_id: 'ITM-PTY-1', driver_mode: 'PTY_CONSOLE', status: 'PAUSED' }],
  };
  const snapMixed = {
    workspace_status: 'IDLE',
    active_item_id: null,
    sessions: [],
    items_runtime_summary: { 'ITM-PTY-1': ['RUNNING', 0] },
  };
  const patchedMixed = app.reconcileConsoleDetailItemsWithSnapshot(app.state.liveConsole, detailMixed, snapMixed);
  assert.equal(patchedMixed, false);
  assert.equal(detailMixed.items[0].status, 'PAUSED');

  // Scenario 6: Resuming PAUSED on-demand PTY via wc-start-queued-item switches channel -> 'pty', clears _localTurnEndedAt, merges tail, unlocks composer & stop button
  actionCalls.length = 0;
  makeLivePtyConsole({
    itemName: '按需终端: bash -l',
    driverConfig: { on_demand_pty: true },
    initialChannel: 'acp',
  });
  wsDetailState.workspace.status = 'IDLE';
  wsDetailState.workspace.active_item_id = null;
  wsDetailState.items[0].status = 'PAUSED';
  runtimeSnapState.workspace_status = 'IDLE';
  runtimeSnapState.active_item_id = null;
  runtimeSnapState.driver_mode = null;
  runtimeSnapState.items_runtime_summary = { 'ITM-PTY-1': ['PAUSED', 0] };
  runtimeSnapState.recent_output_tail = [
    { workspace_id: 'WS-PTY-1', seq: 6, channel: 'STDOUT', text: 'user@host:~/ws$ ' },
  ];
  runtimeSnapState.latest_output_seq = 6;
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.liveConsole.activeItemId = null;
  app.state.liveConsole.detail = structuredClone(wsDetailState);
  app.state.liveConsole.snapshot = structuredClone(runtimeSnapState);
  app.state.liveConsole._localTurnEndedAt = Date.now();
  app.state.liveConsole._localTurnEndedItemId = 'ITM-PTY-1';
  app.state.liveConsole.chunks = [];
  app.renderConsoleOutput();

  const startQueuedTarget = {
    dataset: {
      action: 'wc-start-queued-item',
      itemId: 'ITM-PTY-1',
      draftId: '',
      itemStatus: 'PAUSED',
    },
    closest: sel => (sel === '[data-action]' ? startQueuedTarget : null),
  };
  await dispatchDocClick(startQueuedTarget);
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].payload.action, 'RESUME');
  assert.equal(app.state.liveConsole.channel, 'pty');
  assert.equal(app.state.liveConsole._localTurnEndedAt, null);
  assert.equal(app.state.liveConsole.chunks.some(c => c.seq === 6 && c.text.includes('user@host')), true);
  assert.equal(domById.get('wc-composer-input').disabled, false);
  assert.equal(domById.get('wc-pty-stop-btn').classList.contains('hidden'), false);

  // Scenario 7: Active running PTY inside 15s inLocalEndGuard window (snap.sessions=[] & snap.workspace_status=ACTIVE) is NOT clobbered to SESSION_IDLE
  app.state.liveConsole._localTurnEndedAt = Date.now();
  app.state.liveConsole._localTurnEndedItemId = 'ITM-PTY-1';
  app.state.liveConsole._turnSubmittedAt = null;
  app.applyFetchedConsoleState(
    'WS-PTY-1',
    {
      workspace: {
        workspace_id: 'WS-PTY-1',
        status: 'ACTIVE',
        current_epoch: 2,
        active_item_id: 'ITM-PTY-1',
      },
      items: [
        {
          item_id: 'ITM-PTY-1',
          driver_mode: 'PTY_CONSOLE',
          driver_config: { on_demand_pty: true },
          name: '按需终端: bash -l',
          status: 'RUNNING',
        },
      ],
    },
    {
      workspace_status: 'ACTIVE',
      epoch: 2,
      active_item_id: 'ITM-PTY-1',
      driver_mode: 'PTY_CONSOLE',
      sessions: [],
      items_runtime_summary: { 'ITM-PTY-1': ['RUNNING', 0] },
      recent_output_tail: [],
    }
  );
  app.renderWorkspaceConsoleControls();
  assert.equal(app.state.liveConsole.wsStatus, 'ACTIVE');
  assert.equal(app.state.liveConsole.detail.items[0].status, 'RUNNING');
  assert.equal(app.resolveActivePtyTargetItemId(app.state.liveConsole), 'ITM-PTY-1');
  assert.equal(domById.get('wc-composer-input').disabled, false);
  assert.equal(domById.get('wc-pty-stop-btn').classList.contains('hidden'), false);

  // Scenario 8: Ctrl+D sends single EOF (input_text='' + close_stdin_eof=true), and #wc-queued-items-bar exposes wc-skip-queued-item (1-click on-demand vs confirm modal for DAG)
  inputCalls.length = 0;
  await domById.get('wc-pty-ctrld-btn').dispatchEvent({ type: 'click' });
  assert.equal(inputCalls.length, 1);
  assert.equal(inputCalls[0].body.payload.action, 'RAW_STDIN');
  assert.equal(inputCalls[0].body.payload.input_text, '');
  assert.equal(inputCalls[0].body.payload.close_stdin_eof, true);

  actionCalls.length = 0;
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.liveConsole.channel = 'acp';
  wsDetailState.workspace.status = 'IDLE';
  wsDetailState.workspace.active_item_id = null;
  wsDetailState.items = [
    {
      item_id: 'ITM-OD-Q',
      driver_mode: 'PTY_CONSOLE',
      driver_config: { on_demand_pty: true },
      name: '按需终端: bash -l',
      status: 'PAUSED',
    },
    {
      item_id: 'ITM-DAG-Q',
      driver_mode: 'PTY_CONSOLE',
      driver_config: null,
      name: 'Planned Build',
      status: 'READY',
    },
  ];
  runtimeSnapState.workspace_status = 'IDLE';
  runtimeSnapState.active_item_id = null;
  app.state.liveConsole.detail = structuredClone(wsDetailState);
  app.state.liveConsole.snapshot = structuredClone(runtimeSnapState);
  app.renderConsoleOutput();
  const qBarHtml = domById.get('wc-queued-items-bar').innerHTML;
  assert.ok(qBarHtml.includes('data-action="wc-skip-queued-item"'));
  assert.ok(qBarHtml.includes('中止 ✕'));
  assert.ok(qBarHtml.includes('跳过 ✕'));

  // 1-click abort on on-demand PTY queued item
  const skipOdTarget = {
    dataset: {
      action: 'wc-skip-queued-item',
      itemId: 'ITM-OD-Q',
      draftId: '',
      onDemandPty: '1',
    },
    closest: sel => (sel === '[data-action]' ? skipOdTarget : null),
  };
  await dispatchDocClick(skipOdTarget);
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].itemId, 'ITM-OD-Q');
  assert.equal(actionCalls[0].payload.action, 'SKIP');

  // Confirm modal required for planned DAG queued item
  actionCalls.length = 0;
  const skipDagTarget = {
    dataset: {
      action: 'wc-skip-queued-item',
      itemId: 'ITM-DAG-Q',
      draftId: '',
      onDemandPty: '0',
    },
    closest: sel => (sel === '[data-action]' ? skipDagTarget : null),
  };
  await dispatchDocClick(skipDagTarget);
  assert.equal(actionCalls.length, 0);
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  await domById.get('confirm-modal-ok').dispatchEvent({ type: 'click' });
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].itemId, 'ITM-DAG-Q');
  assert.equal(actionCalls[0].payload.action, 'SKIP');

  // Scenario 9: disconnectConsoleSse/workspace switch clears _ptyDispatchResyncTimer and drops stale in-flight wc-skip-queued-item workspace mutation
  app.schedulePtyDispatchResync('WS-PTY-1', 'ITM-OD-Q', 2);
  const resyncTimerId = app.state.liveConsole._ptyDispatchResyncTimer;
  assert.ok(resyncTimerId);
  app.disconnectConsoleSse();
  assert.equal(app.state.liveConsole._ptyDispatchResyncTimer, null);
  assert.equal(pendingTimers.has(resyncTimerId), false);

  let releaseStaleSkip = null;
  holdActionPromise = new Promise(resolve => {
    releaseStaleSkip = resolve;
  });
  const staleSkipPromise = dispatchDocClick(skipOdTarget);
  await new Promise(r => setImmediate(r));
  app.state.liveConsole = {
    open: true,
    wsId: 'WS-PTY-2',
    wsStatus: 'IDLE',
    channel: 'acp',
    sessionKey: 'main',
    chunks: [],
    rawEvents: [],
    turnsBySession: { main: { turns: {}, turnOrder: [], seenSeqs: new Set(), events: [] } },
    queuedPrompts: [],
    pendingAttachments: [],
    executions: [],
    detail: { workspace: { workspace_id: 'WS-PTY-2', status: 'IDLE' }, tasks: [], items: [] },
    snapshot: null,
  };
  const fetchesBeforeSwitch = detailFetchCount;
  releaseStaleSkip();
  holdActionPromise = null;
  await staleSkipPromise;
  assert.equal(detailFetchCount, fetchesBeforeSwitch);
  assert.equal(app.state.liveConsole.wsId, 'WS-PTY-2');
});

function wireWorkspaceSwitcherDomMock(doc, domById, createEl, kind) {
  const wrapEl = domById.get(`${kind}-ws-switcher-wrap`);
  const btnEl = domById.get(`${kind}-ws-switcher`);
  const menuEl = domById.get(`${kind}-ws-switcher-menu`);
  const searchInput = domById.get(`${kind}-ws-switcher-search`);
  const listEl = domById.get(`${kind}-ws-switcher-list`);
  menuEl.classList.add('hidden');
  domById.get(`${kind}-ws-switcher-search-wrap`).classList.add('hidden');

  btnEl.closest = sel => (sel === `#${kind}-ws-switcher-wrap` ? wrapEl : null);
  searchInput.closest = sel => (sel === `#${kind}-ws-switcher-wrap` ? wrapEl : null);
  menuEl.closest = sel => (sel === `#${kind}-ws-switcher-wrap` ? wrapEl : null);

  let htmlBuf = listEl.innerHTML || '';
  const optionEls = [];
  const decodeAttr = s =>
    String(s || '')
      .replace(/&quot;/g, '"')
      .replace(/&#39;/g, "'")
      .replace(/&lt;/g, '<')
      .replace(/&gt;/g, '>')
      .replace(/&amp;/g, '&');

  const rebuildOptions = html => {
    optionEls.length = 0;
    const optRe = /<button\b([^>]*)data-ws-switcher-opt="([^"]*)"([^>]*)data-ws-id="([^"]*)"([^>]*)>([\s\S]*?)<\/button>/g;
    let m;
    while ((m = optRe.exec(String(html || ''))) !== null) {
      const attrs = `${m[1]} ${m[3]} ${m[5]}`;
      const roleM = /\brole="([^"]*)"/.exec(attrs);
      const ariaLabelM = /\baria-label="([^"]*)"/.exec(attrs);
      const selectedM = /aria-selected="([^"]*)"/.exec(attrs);
      const tabIndexM = /tabindex="([^"]*)"/.exec(attrs);
      const statusM = /data-ws-status="([^"]*)"/.exec(attrs);
      const classM = /class="([^"]*)"/.exec(attrs);
      const optEl = createEl('button', '');
      if (classM) optEl.className = classM[1];
      if (roleM) optEl._attrs.role = roleM[1];
      if (ariaLabelM) optEl._attrs['aria-label'] = decodeAttr(ariaLabelM[1]);
      optEl._attrs['aria-selected'] = selectedM ? selectedM[1] : 'false';
      if (tabIndexM) optEl._attrs.tabindex = tabIndexM[1];
      optEl._attrs['data-ws-switcher-opt'] = decodeAttr(m[2]);
      optEl._attrs['data-ws-id'] = decodeAttr(m[4]);
      if (statusM) optEl._attrs['data-ws-status'] = decodeAttr(statusM[1]);
      optEl.dataset.wsSwitcherOpt = decodeAttr(m[2]);
      optEl.dataset.wsId = decodeAttr(m[4]);
      if (statusM) optEl.dataset.wsStatus = decodeAttr(statusM[1]);
      optEl.innerHTML = m[6];
      optEl._scrolled = false;
      optEl.scrollIntoView = () => {
        optEl._scrolled = true;
      };
      optEl.closest = sel => {
        if (sel === '[data-ws-switcher-opt]') return optEl;
        if (sel === `#${kind}-ws-switcher-wrap`) return wrapEl;
        return null;
      };
      optionEls.push(optEl);
    }
  };

  Object.defineProperty(listEl, 'innerHTML', {
    get() {
      return htmlBuf;
    },
    set(v) {
      htmlBuf = String(v ?? '');
      rebuildOptions(htmlBuf);
    },
    configurable: true,
  });

  listEl.querySelectorAll = sel => {
    if (sel === '[role="option"]' || sel === '[data-ws-id]') return optionEls.slice();
    return [];
  };
  listEl.querySelector = sel => {
    if (sel === '[aria-selected="true"]') {
      return optionEls.find(o => o.getAttribute('aria-selected') === 'true') || null;
    }
    return null;
  };
  listEl.contains = target => optionEls.includes(target);
  wrapEl.contains = target =>
    target === wrapEl ||
    target === btnEl ||
    target === menuEl ||
    target === searchInput ||
    optionEls.includes(target) ||
    target?.closest?.(`#${kind}-ws-switcher-wrap`) === wrapEl;
  return {
    wrapEl,
    btnEl,
    menuEl,
    searchInput,
    listEl,
    getOptions: () => optionEls.slice(),
  };
}

test('top workspace switcher (wc & fe) displays 8-state badges, keeps 3A stable order, filters >=8, isolates updates, and guards dirty fe edits', async () => {
  const detailCalls = [];
  const workspacesFixture = [
    { workspace_id: 'WS-1', name: 'alpha-run', status: 'ACTIVE', assigned_node_id: 'node-a', current_epoch: 2 },
    { workspace_id: 'WS-2', name: 'beta-wait', status: 'AWAITING_INPUT', assigned_node_id: 'node-b', current_epoch: 1 },
    { workspace_id: 'WS-3', name: 'gamma-blk', status: 'BLOCKED', assigned_node_id: 'node-c', current_epoch: 1 },
    { workspace_id: 'WS-4', name: 'delta-idle', status: 'IDLE', assigned_node_id: 'node-a', current_epoch: 3 },
    { workspace_id: 'WS-5', name: 'eps-mig', status: 'MIGRATING', assigned_node_id: 'node-b', current_epoch: 1 },
    { workspace_id: 'WS-6', name: 'zeta-pause', status: 'PAUSED', assigned_node_id: 'node-a', current_epoch: 1 },
    { workspace_id: 'WS-7', name: 'eta-done', status: 'COMPLETED', assigned_node_id: null, current_epoch: 1 },
    { workspace_id: 'WS-8', name: '<img src=x onerror=alert(1)>', status: 'UNBOUND', assigned_node_id: null, current_epoch: 1 },
  ];

  const { app, doc, domById, createEl, dispatchDocClick, dispatchDocEvent } = createConsoleUxHarness({
    getWorkspaces: async () => workspacesFixture,
    getNodes: async () => [],
    getWorkspaceDetail: async wsId => {
      detailCalls.push(wsId);
      const ws = workspacesFixture.find(w => w.workspace_id === wsId) || workspacesFixture[0];
      return { workspace: ws, tasks: [], items: [], linked_drafts: [] };
    },
    getWorkspaceRuntime: async wsId => ({ workspace_status: 'ACTIVE', active_item_id: null, sessions: [], items_runtime_summary: {} }),
    getWorkspaceSessionHistory: async () => [],
    getWorkspaceQueuedTurns: async () => ({ queued_turns: [] }),
    getWorkspaceGitStatus: async () => null,
    getWorkspaceHarvestAudit: async () => null,
    getWorkspaceResources: async () => [],
    getWorkspaceGovernance: async () => null,
    issueStreamTicket: async () => ({ ticket: 'tkt' }),
    getWorkspaceFileTree: async () => ({ path: '', entries: [], source: 'CONTROL_GIT_SNAPSHOT', can_live: false, total_in_dir: 0, has_more: false }),
    readWorkspaceFile: async () => ({ content: '', sha256: 'sha' }),
  });

  const wcMock = wireWorkspaceSwitcherDomMock(doc, domById, createEl, 'wc');
  const feMock = wireWorkspaceSwitcherDomMock(doc, domById, createEl, 'fe');

  // Test 1: < 8 workspaces hides search box
  app.state.allWorkspaces = workspacesFixture.slice(0, 3).map(w => ({ ...w }));
  app.state.liveConsole = {
    open: true,
    wsId: 'WS-1',
    wsStatus: 'ACTIVE',
    epoch: 2,
    turnsBySession: { main: { turns: {}, turnOrder: [], seenSeqs: new Set(), events: [] } },
    sessionKeys: ['main'],
    sessionKey: 'main',
    detail: { workspace: workspacesFixture[0], tasks: [], items: [] },
  };
  app.syncWorkspaceConsoleHeaderMeta();
  assert.equal(domById.get('wc-ws-switcher-search-wrap').classList.contains('hidden'), true);

  // Test 2: All 8 states rendered, trigger does not duplicate status badge, XSS escaped
  app.state.allWorkspaces = workspacesFixture.map(w => ({ ...w }));
  app.syncWorkspaceConsoleHeaderMeta();
  assert.equal(domById.get('wc-ws-switcher-label').textContent, 'alpha-run · WS-1');
  assert.equal(domById.get('wc-ws-switcher-label').textContent.includes('运行中'), false);
  assert.equal(domById.get('wc-ws-switcher-search-wrap').classList.contains('hidden'), false);

  const summaryHtml = domById.get('wc-ws-switcher-summary').innerHTML;
  assert.ok(summaryHtml.includes('共 8 个工作区'));
  assert.ok(summaryHtml.includes('运行 1'));
  assert.ok(summaryHtml.includes('待响应 1'));
  assert.ok(summaryHtml.includes('阻塞 1'));
  assert.ok(summaryHtml.includes('迁移 1'));
  assert.ok(summaryHtml.includes('待调度 1'));
  assert.ok(summaryHtml.includes('空闲 1'));
  assert.ok(summaryHtml.includes('暂停 1'));
  assert.ok(summaryHtml.includes('完成 1'));

  // All 8 states must have distinct badge & switcherBadge styles (with CTA isolation + AA contrast) and scoped CSS rules
  const allMetas = Object.values(app.WS_STATUS_META);
  assert.equal(new Set(allMetas.map(m => m.badge)).size, 8);
  assert.equal(new Set(allMetas.map(m => m.switcherBadge)).size, 8);
  assert.ok(app.WS_STATUS_META.ACTIVE.switcherBadge.includes('bg-emerald-700 text-white'));
  assert.ok(app.WS_STATUS_META.IDLE.badge.includes('border-cyan-600'));
  assert.equal(app.WS_STATUS_META.AWAITING_INPUT.badge.includes('bg-violet-600'), false);
  assert.equal(app.WS_STATUS_META.BLOCKED.badge.includes('bg-rose-600'), false);
  assert.ok(appCodeRaw.includes("['#f59e0b', '#10b981', '#8b5cf6', '#06b6d4', '#0284c7', '#64748b', '#14b8a6', '#e11d48']"));

  for (const st of Object.keys(app.WS_STATUS_META)) {
    assert.ok(
      stylesCssRaw.includes(`button.ws-switcher-opt[data-ws-status="${st}"]`),
      `styles.css missing button.ws-switcher-opt rule for data-ws-status="${st}"`
    );
  }
  assert.match(stylesCssRaw, /button\.ws-switcher-opt\.is-selected\s*\{[^}]*border-left-color:\s*var\(--ws-rail/);
  assert.match(stylesCssRaw, /button\.ws-switcher-opt\.is-archived:focus-visible\s*\{[^}]*opacity:\s*1;/);
  assert.match(stylesCssRaw, /button\.ws-switcher-opt:focus-visible\s*\{[^}]*outline-offset:\s*1px;/);
  assert.match(stylesCssRaw, /@media\s*\(prefers-reduced-motion:\s*reduce\)\s*\{[\s\S]*?\.ws-st-halo,\s*\.acp-pulse-dot\s*\{\s*animation:\s*none;/);
  assert.ok(indexHtmlRaw.includes('id="wc-ws-switcher-list"'));
  assert.ok(indexHtmlRaw.includes('max-h-[min(20rem,50vh)]'));

  const opts = wcMock.getOptions();
  assert.deepEqual(
    opts.map(o => o.dataset.wsId),
    ['WS-1', 'WS-2', 'WS-3', 'WS-4', 'WS-5', 'WS-6', 'WS-7', 'WS-8']
  );
  for (const ws of workspacesFixture) {
    const opt = opts.find(o => o.dataset.wsId === ws.workspace_id);
    assert.ok(opt, `missing option ${ws.workspace_id}`);
    const meta = app.WS_STATUS_META[ws.status];
    assert.equal(opt.getAttribute('role'), 'option');
    assert.ok((opt.getAttribute('aria-label') || '').includes(meta.label));
    assert.equal(opt.dataset.wsStatus, ws.status, `${ws.workspace_id} data-ws-status mismatch`);
    assert.equal(opt.classList.contains('is-selected'), ws.workspace_id === 'WS-1', `${ws.workspace_id} is-selected mismatch`);
    assert.equal(opt.classList.contains('is-archived'), ws.workspace_id === 'WS-7', `${ws.workspace_id} is-archived mismatch`);
    assert.ok(opt.innerHTML.includes(`class="ws-st-indicator" data-ws-indicator="${ws.status}" aria-hidden="true"`));
    assert.ok(opt.innerHTML.includes(meta.label), `${ws.workspace_id} missing badge label ${meta.label}`);
    assert.ok(opt.innerHTML.includes(meta.switcherBadge), `${ws.workspace_id} missing switcherBadge class`);
    const shouldPulse = ['ACTIVE', 'AWAITING_INPUT', 'MIGRATING'].includes(ws.status);
    assert.equal(opt.innerHTML.includes('acp-pulse-dot'), shouldPulse, `${ws.workspace_id} pulse mismatch`);
    assert.equal(opt.innerHTML.includes('ws-st-halo'), shouldPulse, `${ws.workspace_id} halo mismatch`);
    const svgMatches = opt.innerHTML.match(/<svg\b[^>]*>/g) || [];
    for (const tag of svgMatches) {
      assert.ok(tag.includes('aria-hidden="true"'), `decorative svg missing aria-hidden in ${ws.workspace_id}`);
    }
  }
  assert.ok(opts[0].innerHTML.includes('<svg') && opts[0].innerHTML.includes('ws-st-halo')); // ACTIVE
  assert.ok(opts[1].innerHTML.includes('<svg') && opts[1].innerHTML.includes('ws-st-halo')); // AWAITING_INPUT
  assert.ok(opts[2].innerHTML.includes('<svg') && opts[2].innerHTML.includes('text-rose-600')); // BLOCKED alert SVG
  assert.ok(opts[3].innerHTML.includes('border-cyan-500 bg-white')); // IDLE hollow ring
  assert.ok(opts[4].innerHTML.includes('<svg') && opts[4].innerHTML.includes('ws-st-halo')); // MIGRATING transfer SVG
  assert.ok(opts[5].innerHTML.includes('<svg') && opts[5].innerHTML.includes('text-slate-500')); // PAUSED SVG
  assert.ok(opts[6].innerHTML.includes('<svg') && opts[6].innerHTML.includes('text-teal-600')); // COMPLETED check SVG
  assert.ok(opts[7].innerHTML.includes('text-amber-600') && opts[7].innerHTML.includes('stroke-dasharray=')); // UNBOUND dashed SVG
  const xssOpt = opts.find(o => o.dataset.wsId === 'WS-8');
  assert.ok(xssOpt.innerHTML.includes('&lt;img src=x onerror=alert(1)&gt;'));
  assert.equal(xssOpt.innerHTML.includes('<img'), false);

  // Test 3: Open switcher, scroll + focus WS-4, live status change keeps 3A stable order, scrollTop & focus
  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), false);
  assert.equal(wcMock.btnEl.getAttribute('aria-expanded'), 'true');
  assert.equal(doc.activeElement, wcMock.searchInput);
  wcMock.listEl.scrollTop = 140;
  opts[3].focus();
  assert.equal(doc.activeElement, opts[3]);

  app.state.allWorkspaces = app.state.allWorkspaces.map(w =>
    w.workspace_id === 'WS-4' ? { ...w, status: 'ACTIVE' } : w
  );
  app.syncWorkspaceConsoleHeaderMeta();
  assert.equal(wcMock.menuEl.classList.contains('hidden'), false);
  assert.equal(wcMock.listEl.scrollTop, 140);
  const updatedOpts = wcMock.getOptions();
  assert.deepEqual(
    updatedOpts.map(o => o.dataset.wsId),
    ['WS-1', 'WS-2', 'WS-3', 'WS-4', 'WS-5', 'WS-6', 'WS-7', 'WS-8']
  );
  assert.equal(doc.activeElement, updatedOpts[3]);
  assert.ok(updatedOpts[3].innerHTML.includes('运行中'));
  assert.ok(updatedOpts[3].innerHTML.includes('acp-pulse-dot'));
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('运行 2'));

  // Test 4: effectiveStatus alignment when renderWorkspaceSwitcher receives statusOverride
  app.renderWorkspaceSwitcher('wc', {
    currentWsId: 'WS-4',
    currentWs: app.state.allWorkspaces[3],
    statusOverride: 'AWAITING_INPUT',
  });
  const overrideWs4 = wcMock.getOptions().find(o => o.dataset.wsId === 'WS-4');
  assert.equal(overrideWs4.dataset.wsStatus, 'AWAITING_INPUT');
  assert.ok(overrideWs4.innerHTML.includes('data-ws-indicator="AWAITING_INPUT"'));
  assert.ok(overrideWs4.innerHTML.includes(app.WS_STATUS_META.AWAITING_INPUT.switcherBadge));
  assert.ok(wcMock.btnEl.getAttribute('aria-label').includes('待响应'));
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('运行 1'));
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('待响应 2'));
  // Restore WS-1 selection cleanly
  app.renderWorkspaceSwitcher('wc', {
    currentWsId: 'WS-1',
    currentWs: app.state.allWorkspaces[0],
    statusOverride: 'ACTIVE',
  });

  // Test 5: Search filtering (tallies matched items + AA muted zero chips) and Escape/outside-click/menu mutual exclusion
  wcMock.searchInput.value = '待响应';
  await wcMock.searchInput.dispatchEvent({ type: 'input', target: wcMock.searchInput });
  assert.deepEqual(wcMock.getOptions().map(o => o.dataset.wsId), ['WS-2']);
  const filteredSummary = domById.get('wc-ws-switcher-summary').innerHTML;
  assert.ok(filteredSummary.includes('匹配 1 / 8'));
  assert.ok(filteredSummary.includes('待响应 1'));
  assert.ok(filteredSummary.includes('运行 0'));
  assert.ok(filteredSummary.includes('空闲 0'));
  assert.ok(filteredSummary.includes('text-slate-600'));

  wcMock.searchInput.value = 'nonexistent-xyz';
  await wcMock.searchInput.dispatchEvent({ type: 'input', target: wcMock.searchInput });
  assert.equal(wcMock.getOptions().length, 0);
  assert.ok(wcMock.listEl.innerHTML.includes('未找到匹配的工作区'));

  // Opening wc-ws-manage-btn closes wc-ws-switcher-menu and clears query
  await domById.get('wc-ws-manage-btn').dispatchEvent({ type: 'click' });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(wcMock.btnEl.getAttribute('aria-expanded'), 'false');
  assert.equal(wcMock.searchInput.value, '');
  assert.equal(wcMock.getOptions().length, 8);
  assert.equal(domById.get('wc-ws-manage-menu').classList.contains('hidden'), false);

  // Re-opening wc-ws-switcher closes wc-ws-manage-menu
  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  assert.equal(domById.get('wc-ws-manage-menu').classList.contains('hidden'), true);
  assert.equal(wcMock.menuEl.classList.contains('hidden'), false);

  // Escape closes wc-ws-switcher-menu and restores focus to trigger button
  app.state.liveConsole.fullscreen = false;
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(wcMock.btnEl.getAttribute('aria-expanded'), 'false');
  assert.equal(doc.activeElement, wcMock.btnEl);

  // Keyboard ArrowDown opens closed trigger directly onto selected option; ArrowDown/Up/Home/End navigate options
  await wcMock.btnEl.dispatchEvent({ type: 'keydown', key: 'ArrowDown' });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), false);
  assert.equal(doc.activeElement?.dataset?.wsId, 'WS-1');
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'ArrowDown' });
  assert.equal(doc.activeElement?.dataset?.wsId, 'WS-2');
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'End' });
  assert.equal(doc.activeElement?.dataset?.wsId, 'WS-8');
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'ArrowUp' });
  assert.equal(doc.activeElement?.dataset?.wsId, 'WS-7');
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'Home' });
  assert.equal(doc.activeElement?.dataset?.wsId, 'WS-1');

  // Outside click closes switcher
  await dispatchDocClick({ closest: () => null });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);

  // Enter inside search input selects the first matched workspace
  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  wcMock.searchInput.value = 'gamma-blk';
  await wcMock.searchInput.dispatchEvent({ type: 'input', target: wcMock.searchInput });
  assert.deepEqual(wcMock.getOptions().map(o => o.dataset.wsId), ['WS-3']);
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'Enter', target: wcMock.searchInput });
  await new Promise(r => setImmediate(r));
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(app.state.liveConsole.wsId, 'WS-3');
  assert.equal(domById.get('wc-ws-switcher-label').textContent, 'gamma-blk · WS-3');

  // Selecting BLOCKED WS-3 keeps readable selected styling + solid BLOCKED badge + status attribute
  const selectedBlocked = wcMock.getOptions().find(o => o.dataset.wsId === 'WS-3');
  assert.equal(selectedBlocked.classList.contains('is-selected'), true);
  assert.equal(selectedBlocked.dataset.wsStatus, 'BLOCKED');
  assert.ok(selectedBlocked.innerHTML.includes('font-bold text-indigo-950'));
  assert.ok(selectedBlocked.innerHTML.includes(app.WS_STATUS_META.BLOCKED.switcherBadge));

  // Selecting COMPLETED WS-7 removes is-archived while preserving selected contrast
  app.renderWorkspaceSwitcher('wc', {
    currentWsId: 'WS-7',
    currentWs: app.state.allWorkspaces[6],
  });
  const selectedCompleted = wcMock.getOptions().find(o => o.dataset.wsId === 'WS-7');
  assert.equal(selectedCompleted.classList.contains('is-selected'), true);
  assert.equal(selectedCompleted.classList.contains('is-archived'), false);
  assert.ok(selectedCompleted.innerHTML.includes('font-bold text-indigo-950'));

  // Restore clean 8-state allWorkspaces (undoing Test 3 IDLE->ACTIVE mutation) before restoring WS-1
  app.state.allWorkspaces = workspacesFixture.map(w => ({ ...w }));
  app.state.liveConsole.wsId = 'WS-1';
  app.syncWorkspaceConsoleHeaderMeta();

  // Test 6: Clicking same workspace is no-op; clicking another workspace switches liveConsole
  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  detailCalls.length = 0;
  await dispatchDocClick(wcMock.getOptions()[0]);
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(detailCalls.length, 0);

  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  await dispatchDocClick(wcMock.getOptions()[1]);
  await new Promise(r => setImmediate(r));
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(app.state.liveConsole.wsId, 'WS-2');
  assert.equal(detailCalls[0], 'WS-2');

  // Test 7 (4A): File explorer #fe-ws-switcher parity + dirty-editor confirmation guard
  app.feState.open = true;
  app.feState.wsId = 'WS-1';
  app.feState.fullscreen = false;
  app.state.liveConsole.open = false;
  app.syncWorkspaceFilesHeaderMeta();
  assert.equal(domById.get('fe-ws-switcher-label').textContent, 'alpha-run · WS-1');
  assert.equal(feMock.getOptions().length, 8);
  assert.ok(feMock.getOptions()[2].innerHTML.includes('已阻塞'));
  assert.equal(new Set(feMock.getOptions().map(o => o.dataset.wsStatus)).size, 8);
  for (const ws of workspacesFixture) {
    const feOpt = feMock.getOptions().find(o => o.dataset.wsId === ws.workspace_id);
    const wcOpt = wcMock.getOptions().find(o => o.dataset.wsId === ws.workspace_id);
    assert.equal(feOpt.dataset.wsStatus, ws.status);
    assert.equal(feOpt.classList.contains('is-selected'), ws.workspace_id === 'WS-1');
    assert.equal(feOpt.classList.contains('is-archived'), ws.workspace_id === 'WS-7');
    assert.ok(feOpt.innerHTML.includes(`data-ws-indicator="${ws.status}"`));
    assert.ok(feOpt.innerHTML.includes(app.WS_STATUS_META[ws.status].switcherBadge));
    if (wcOpt) {
      assert.equal(feOpt.dataset.wsStatus, wcOpt.dataset.wsStatus);
    }
  }

  // Dirty editor intercepts switch via confirm-modal without changing feState.wsId
  app.feState.editing = true;
  app.feState.editOriginal = 'before';
  app.feState.editDraft = 'after';
  await feMock.btnEl.dispatchEvent({ type: 'click' });
  assert.equal(feMock.menuEl.classList.contains('hidden'), false);
  await dispatchDocClick(feMock.getOptions()[3]);
  assert.equal(feMock.menuEl.classList.contains('hidden'), true);
  assert.equal(app.feState.wsId, 'WS-1');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);

  // Confirming discard switches feState.wsId to WS-4; cancelling keeps WS-1 unchanged (P2-11)
  await dispatchDocClick({
    closest: sel => (sel === '[data-close-modal]' ? { dataset: { closeModal: 'confirm-modal' } } : null),
  });
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), true);
  assert.equal(app.feState.wsId, 'WS-1');

  // Re-open dirty confirm and accept discard -> switches to WS-4
  await feMock.btnEl.dispatchEvent({ type: 'click' });
  await dispatchDocClick(feMock.getOptions()[3]);
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  await domById.get('confirm-modal-ok').dispatchEvent({ type: 'click' });
  await new Promise(r => setImmediate(r));
  assert.equal(app.feState.wsId, 'WS-4');
  assert.equal(domById.get('fe-ws-switcher-label').textContent, 'delta-idle · WS-4');

  await feMock.btnEl.dispatchEvent({ type: 'click' });
  assert.equal(feMock.menuEl.classList.contains('hidden'), false);
  let feEscPrevented = false;
  dispatchDocEvent({ type: 'keydown', key: 'Escape', preventDefault: () => { feEscPrevented = true; } });
  assert.equal(feEscPrevented, true);
  assert.equal(feMock.menuEl.classList.contains('hidden'), true);
  assert.equal(feMock.btnEl.getAttribute('aria-expanded'), 'false');
  assert.equal(doc.activeElement, feMock.btnEl);

  // Empty list renders "暂无工作区" (distinct from search-no-match)
  app.state.allWorkspaces = [];
  app.renderWorkspaceSwitcher('wc', { currentWsId: '', currentWs: null });
  assert.equal(wcMock.getOptions().length, 0);
  assert.ok(wcMock.listEl.innerHTML.includes('暂无工作区'));
  assert.equal(wcMock.listEl.innerHTML.includes('未找到匹配的工作区'), false);
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('运行 0'));
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('空闲 0'));

  // Edge-case normalization (whitespace/case, empty/null, prototype keys, XSS) & unknown chip across switcher & non-switcher consumers
  assert.equal(app.normalizeWorkspaceStatusKey(' active '), 'ACTIVE');
  assert.equal(app.normalizeWorkspaceStatusKey('__proto__'), 'UNKNOWN');
  assert.equal(app.normalizeWorkspaceStatusKey('constructor'), 'UNKNOWN');
  assert.equal(app.normalizeWorkspaceStatusKey('toString'), 'UNKNOWN');
  assert.equal(app.getWorkspaceStatusMeta('   ').label, '--');
  assert.equal(app.getWorkspaceStatusMeta(null).label, '--');
  assert.equal(app.getWorkspaceStatusMeta('toString').badge, 'bg-slate-100 text-slate-700 border-slate-200');

  app.state.allWorkspaces = [
    { workspace_id: 'WS-TRIM', name: 'trim-active', status: ' active ', assigned_node_id: null, current_epoch: 1 },
    { workspace_id: 'WS-PROTO', name: 'proto-ws', status: '__proto__', assigned_node_id: null, current_epoch: 1 },
    { workspace_id: 'WS-CTOR', name: 'ctor-ws', status: 'constructor', assigned_node_id: null, current_epoch: 1 },
    { workspace_id: 'WS-BLANK', name: 'blank-ws', status: '   ', assigned_node_id: null, current_epoch: 1 },
    { workspace_id: 'WS-XSS-ST', name: 'xss-st', status: 'CUSTOM<img src=x onerror=alert(1)>', assigned_node_id: null, current_epoch: 1 },
  ];
  app.renderWorkspaceSwitcher('wc', { currentWsId: 'WS-PROTO', currentWs: app.state.allWorkspaces[1] });
  const fallbackOpts = wcMock.getOptions();
  assert.equal(fallbackOpts.length, 5);
  assert.equal(fallbackOpts[0].dataset.wsStatus, 'ACTIVE');
  assert.ok(fallbackOpts[0].innerHTML.includes(app.WS_STATUS_META.ACTIVE.switcherBadge));
  assert.equal(fallbackOpts[1].dataset.wsStatus, 'UNKNOWN');
  assert.ok(fallbackOpts[1].innerHTML.includes('__proto__'));
  assert.equal(fallbackOpts[2].dataset.wsStatus, 'UNKNOWN');
  assert.equal(fallbackOpts[3].dataset.wsStatus, 'UNKNOWN');
  assert.ok(fallbackOpts[3].innerHTML.includes('>--<'));
  assert.equal(fallbackOpts[4].dataset.wsStatus, 'UNKNOWN');
  assert.ok(fallbackOpts[4].innerHTML.includes('CUSTOM&lt;img src=x onerror=alert(1)&gt;'));
  assert.equal(fallbackOpts[4].innerHTML.includes('<img'), false);
  assert.ok(domById.get('wc-ws-switcher-summary').innerHTML.includes('其他 4'));

  // Non-switcher consumers use prototype-safe meta.badge cleanly
  app.state.liveConsole.open = true;
  app.state.liveConsole.wsId = 'WS-PROTO';
  app.state.liveConsole.wsStatus = '__proto__';
  app.state.liveConsole.detail = { workspace: app.state.allWorkspaces[1], tasks: [], items: [] };
  app.syncWorkspaceConsoleHeaderMeta({ effectiveStatus: 'constructor' });
  assert.equal(domById.get('wc-ws-status').className.includes('undefined'), false);
  assert.equal(domById.get('wc-ws-status').textContent, 'constructor');

  app.state.workspaces = [
    { workspace_id: 'WS-T1', name: 'tbl-blocked', status: 'BLOCKED', common_goal: 'g', current_epoch: 1, context_revision: 1, version: 1, priority: 'HIGH' },
    { workspace_id: 'WS-T2', name: 'tbl-tostring', status: 'toString', common_goal: 'g', current_epoch: 1, context_revision: 1, version: 1, priority: 'LOW' },
  ];
  app.renderWorkspaces();
  const tbodyHtml = domById.get('workspaces-tbody').innerHTML;
  assert.ok(tbodyHtml.includes(app.WS_STATUS_META.BLOCKED.switcherBadge));
  assert.ok(tbodyHtml.includes('data-ws-status="BLOCKED"'));
  assert.ok(tbodyHtml.includes('data-ws-indicator="BLOCKED"'));
  assert.ok(tbodyHtml.includes('data-ws-status-badge="BLOCKED"'));
  assert.ok(tbodyHtml.includes('data-ws-status="UNKNOWN"'));
  assert.equal(tbodyHtml.includes('undefined'), false);
});

test('P1/P2 hardening: on-demand explicit bool, snapshot non-ACP filter, tail watermark/sort, switcher clamp/IME/roving tabindex, stop fallback, queue lock & cross-ws guard', async () => {
  const actionCalls = [];
  let holdPromise = null;
  const wsFixture = [
    { workspace_id: 'WS-H1', name: 'host-one', status: 'ACTIVE', assigned_node_id: 'n1', current_epoch: 1, version: 1 },
    { workspace_id: 'WS-H2', name: 'host-two', status: 'IDLE', assigned_node_id: 'n1', current_epoch: 1, version: 1 },
  ];
  let runtimeSnapOverride = {
    workspace_status: 'ACTIVE',
    active_item_id: 'ITM-PTY-FALLBACK',
    driver_mode: 'PTY_CONSOLE',
    sessions: [],
    items_runtime_summary: {},
  };
  const { app, doc, win, domById, createEl, dispatchDocClick, dispatchWindowResize } = createConsoleUxHarness({
    getWorkspaces: async () => wsFixture,
    getWorkspaceDetail: async wsId => ({
      workspace: wsFixture.find(w => w.workspace_id === wsId) || wsFixture[0],
      tasks: [{ task_id: 'T1' }],
      items: [],
      linked_drafts: [],
      queued_turns: [],
    }),
    getWorkspaceRuntime: async () => runtimeSnapOverride,
    getWorkspaceSessionHistory: async () => [],
    getWorkspaceQueuedTurns: async () => ({ queued_turns: [] }),
    issueStreamTicket: async () => ({ ticket: 't-1' }),
    postTaskItemAction: async (itemId, payload) => {
      actionCalls.push({ itemId, payload });
      if (holdPromise) await holdPromise;
      return { item_id: itemId, status: payload.action === 'SKIP' ? 'SKIPPED' : 'PAUSED' };
    },
  });

  const wcMock = wireWorkspaceSwitcherDomMock(doc, domById, createEl, 'wc');

  // 1. P1-5: explicit false overrides "按需终端:" prefix; BOM prefix works as fallback
  assert.equal(
    app.isOnDemandPtyItem({
      driver_mode: 'PTY_CONSOLE',
      driver_config: { on_demand_pty: false },
      name: '按需终端: planned step',
    }),
    false
  );
  assert.equal(
    app.isOnDemandPtyItem({
      driver_mode: 'PTY_CONSOLE',
      driver_config: null,
      name: '\uFEFF按需终端: bash',
    }),
    true
  );

  // 2. P1-13 & P1-14: isSnapshotRunningNonAcp excludes ACP_AGENT; markAcpRuntimeIdleInMemory is immutable and clears snapshot; render() preserves effectiveStatus
  app.state.allWorkspaces = wsFixture.map(w => ({ ...w }));
  app.state.activeTab = 'workspace-console';
  app.state.liveConsole.open = true;
  app.state.liveConsole.wsId = 'WS-H1';
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.liveConsole.epoch = 1;
  app.state.liveConsole._localTurnEndedAt = Date.now();
  app.state.liveConsole._localTurnEndedItemId = 'ITM-ACP-1';
  app.state.liveConsole.detail = {
    workspace: { ...wsFixture[0] },
    tasks: [],
    items: [{ item_id: 'ITM-ACP-1', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } }],
  };
  app.state.liveConsole.snapshot = {
    workspace_status: 'ACTIVE',
    active_item_id: 'ITM-ACP-1',
    driver_mode: 'ACP_AGENT',
    sessions: [],
  };
  assert.equal(app.isSnapshotRunningNonAcp(app.state.liveConsole.snapshot, app.state.liveConsole.detail), false);
  app.render();
  assert.equal(domById.get('wc-ws-status').textContent, '空闲中');
  assert.equal(
    app.resolveConsoleEffectiveWorkspaceStatus(app.state.liveConsole, { ...wsFixture[0] }),
    'IDLE'
  );

  const origWsRef = { ...wsFixture[0], status: 'ACTIVE' };
  app.state.allWorkspaces = [origWsRef, ...app.state.allWorkspaces.slice(1)];
  app.markAcpRuntimeIdleInMemory(app.state.liveConsole, { workspaceStatus: 'IDLE' });
  assert.notEqual(app.state.allWorkspaces[0], origWsRef);
  assert.equal(origWsRef.status, 'ACTIVE');
  assert.equal(app.state.allWorkspaces[0].status, 'IDLE');
  assert.equal(app.state.liveConsole.snapshot.workspace_status, 'IDLE');
  assert.equal(app.state.liveConsole.snapshot.active_item_id, null);

  // 3. P1-16: mergeConsoleOutputTail intra-batch dedup, seq sort, clear-screen watermark, and >1500 eviction floor
  const tailLc = { chunks: [], rawEvents: [], lastSeq: 0, _clearedBeforeSeq: 0, _minRetainedChunkSeq: 0 };
  const added1 = app.mergeConsoleOutputTail(tailLc, 'WS-H1', [
    { seq: 5, workspace_id: 'WS-H1', text: 'b' },
    { seq: 5, workspace_id: 'WS-H1', text: 'dup' },
    { seq: 2, workspace_id: 'WS-H1', text: 'a' },
  ], 5);
  assert.equal(added1, 2);
  assert.deepEqual(Array.from(tailLc.chunks, c => c.seq), [2, 5]);
  const prevLc = app.state.liveConsole;
  app.state.liveConsole = tailLc;
  await domById.get('wc-pty-clear-btn').dispatchEvent({ type: 'click' });
  assert.equal(tailLc._clearedBeforeSeq, 5);
  assert.equal(app.mergeConsoleOutputTail(tailLc, 'WS-H1', [{ seq: 4, text: 'old' }, { seq: 5, text: 'edge' }, { seq: 7, text: 'new' }], 7), 1);
  assert.deepEqual(Array.from(tailLc.chunks, c => c.seq), [7]);
  const bigBatch = [];
  for (let s = 10; s <= 1620; s += 1) bigBatch.push({ seq: s, workspace_id: 'WS-H1', text: 'x' });
  app.mergeConsoleOutputTail(tailLc, 'WS-H1', bigBatch, 1620);
  assert.equal(tailLc.chunks.length, 1500);
  assert.equal(tailLc._minRetainedChunkSeq, tailLc.chunks[0].seq);
  assert.equal(app.mergeConsoleOutputTail(tailLc, 'WS-H1', [{ seq: 15, workspace_id: 'WS-H1', text: 'evicted' }], 1620), 0);
  app.state.liveConsole = prevLc;

  // 4. P1-17, P1-19, P1-15, P2-6: switcher dynamic aria-label, viewport clamp on 375px & resize, IME guard, roving tabindex, focusout, fullscreen block
  win.innerWidth = 375;
  wcMock.wrapEl.getBoundingClientRect = () => ({ left: 260, right: 340, width: 80 });
  wcMock.menuEl.getBoundingClientRect = () => ({ left: 260, width: 288 });
  app.state.liveConsole.wsId = 'WS-H1';
  app.state.liveConsole.fullscreen = false;
  app.state.liveConsole.open = true;
  app.renderWorkspaceSwitcher('wc', { currentWsId: 'WS-H1', currentWs: app.state.allWorkspaces[0], statusOverride: 'IDLE' });
  assert.ok(wcMock.btnEl.getAttribute('aria-label').includes('host-one · WS-H1'));
  const initOpts = wcMock.getOptions();
  assert.equal(initOpts[0].getAttribute('tabindex'), '0');
  assert.equal(initOpts[1].getAttribute('tabindex'), '-1');

  await wcMock.btnEl.dispatchEvent({ type: 'click' });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), false);
  // Clamped so left >= 12 and right <= 363: wrapLeft 260 + left = desiredLeft (75) => delta = -185px
  assert.equal(wcMock.menuEl.style.left, '-185px');
  win.innerWidth = 340;
  wcMock.menuEl.getBoundingClientRect = () => ({ left: 0, width: 288 });
  dispatchWindowResize();
  assert.equal(wcMock.menuEl.style.left, '-220px');

  // IME composing keydown ignored
  const liveOpts = wcMock.getOptions();
  liveOpts[0].focus();
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'ArrowDown', isComposing: true });
  assert.equal(doc.activeElement, liveOpts[0]);
  await wcMock.btnEl.dispatchEvent({ type: 'keydown', key: 'ArrowDown', keyCode: 229 });
  assert.equal(doc.activeElement, liveOpts[0]);

  // ArrowDown moves roving tabindex
  await wcMock.menuEl.dispatchEvent({ type: 'keydown', key: 'ArrowDown' });
  assert.equal(doc.activeElement, liveOpts[1]);
  assert.equal(liveOpts[1].getAttribute('tabindex'), '0');
  assert.equal(liveOpts[0].getAttribute('tabindex'), '-1');

  // focusout to outside element closes without restoring focus
  const outsideEl = createEl('button', 'outside-btn');
  await wcMock.wrapEl.dispatchEvent({ type: 'focusout', relatedTarget: outsideEl });
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  assert.equal(wcMock.menuEl.style.left, '');

  // Fullscreen prevents opening
  app.state.liveConsole.fullscreen = true;
  app.setWorkspaceSwitcherOpen('wc', true);
  assert.equal(wcMock.menuEl.classList.contains('hidden'), true);
  app.state.liveConsole.fullscreen = false;

  // 5. P1-18: #wc-pty-stop-btn uses resolveActivePtyTargetItemId fallback when detail.items lacks running item
  actionCalls.length = 0;
  app.state.liveConsole.channel = 'pty';
  app.state.liveConsole.driverMode = 'PTY_CONSOLE';
  app.state.liveConsole.activeItemId = 'ITM-PTY-FALLBACK';
  app.state.liveConsole.detail = { workspace: wsFixture[0], tasks: [], items: [] };
  await domById.get('wc-pty-stop-btn').dispatchEvent({ type: 'click' });
  // Empty items -> non-on-demand fallback -> opens confirm modal
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  await domById.get('confirm-modal-ok').dispatchEvent({ type: 'click' });
  await new Promise(r => setImmediate(r));
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].itemId, 'ITM-PTY-FALLBACK');

  // 6. P2-8: Per-item in-flight lock blocks double-click on wc-skip-queued-item
  actionCalls.length = 0;
  let releaseHold = null;
  holdPromise = new Promise(r => { releaseHold = r; });
  app.state.liveConsole.detail = {
    workspace: { ...wsFixture[0], status: 'IDLE' },
    tasks: [],
    items: [{ item_id: 'ITM-LOCK-1', driver_mode: 'PTY_CONSOLE', driver_config: { on_demand_pty: true }, name: '按需终端: sh', status: 'PAUSED' }],
  };
  app.renderConsoleQueuedItemsBar();
  const skipTarget = {
    dataset: { action: 'wc-skip-queued-item', itemId: 'ITM-LOCK-1', draftId: '', onDemandPty: '1' },
    closest: sel => (sel === '[data-action]' ? skipTarget : null),
  };
  const p1 = dispatchDocClick(skipTarget);
  const p2 = dispatchDocClick(skipTarget);
  await new Promise(r => setImmediate(r));
  assert.equal(actionCalls.length, 1);
  assert.ok(domById.get('wc-queued-items-bar').innerHTML.includes('disabled'));
  releaseHold();
  holdPromise = null;
  await Promise.all([p1, p2]);

  // 7. P2-10: Cross-workspace item-act must not clear another open liveConsole's _localTurnEndedAt
  const endTs = Date.now();
  runtimeSnapOverride = {
    workspace_status: 'ACTIVE',
    active_item_id: 'ITM-ACP-1',
    driver_mode: 'ACP_AGENT',
    sessions: [],
    items_runtime_summary: {},
  };
  app.state.openWsId = 'WS-OTHER';
  app.state.liveConsole.open = true;
  app.state.liveConsole.wsId = 'WS-H1';
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.liveConsole._localTurnEndedAt = endTs;
  app.state.liveConsole._localTurnEndedItemId = 'ITM-ACP-1';
  const itemActTarget = {
    dataset: { action: 'item-act', act: 'START', id: 'ITM-OTHER-1' },
    closest: sel => (sel === '[data-action]' ? itemActTarget : null),
  };
  await dispatchDocClick(itemActTarget);
  assert.equal(app.state.liveConsole._localTurnEndedAt, endTs);
  assert.equal(app.state.liveConsole._localTurnEndedItemId, 'ITM-ACP-1');
});

test('multi-repo init UX: pending sync banner disabled while initializing and files subtitle shows init status', () => {
  const { app, domById } = createConsoleUxHarness();

  const banner = domById.get('wc-res-pending-banner');
  const txt = domById.get('wc-res-pending-text');
  const syncBtn = domById.get('wc-res-sync-now-btn');

  // 1a. PDS enabled + ACTIVE + assigned node + no active_data_dir -> initializing state
  const initWs = {
    workspace_id: 'WS-INIT-1',
    name: 'Init Multi Repo',
    work_dir: 'init-1',
    current_epoch: 1,
    status: 'ACTIVE',
    assigned_node_id: 'node-1',
    active_data_dir: null,
    resource_bundle_digest: 'digest-v2',
    node_synced_resource_digest: null,
    process_data_store: { enabled: true },
  };
  app.state.allWorkspaces = [initWs];
  app.state.liveConsole.wsId = 'WS-INIT-1';
  app.state.wsResourcesById = {};
  app.state._wsActionInFlight = {};

  app.renderWorkspaceConsolePendingBanner();
  assert.equal(banner.classList.contains('hidden'), false);
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '初始化中...');
  assert.equal(syncBtn.classList.contains('opacity-60'), true);
  assert.equal(syncBtn.classList.contains('cursor-not-allowed'), true);
  assert.ok(txt.textContent.includes('正在节点初始化中'));

  // 1a-ii. Stale wsResourcesById cache (pending_sync: true) MUST yield to matched live digests -> banner hides!
  app.state.wsResourcesById['WS-INIT-1'] = { pending_sync: true };
  initWs.active_data_dir = '/data/WS-INIT-1';
  initWs.node_synced_resource_digest = 'digest-v2';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(banner.classList.contains('hidden'), true);
  assert.equal(syncBtn.disabled, false);
  assert.equal(syncBtn.textContent, '立即同步到节点');
  assert.equal(syncBtn.classList.contains('opacity-60'), false);
  assert.equal(syncBtn.classList.contains('cursor-not-allowed'), false);

  // Restore pending digest with null active_data_dir across IDLE / MIGRATING / PAUSED / COMPLETED states
  app.state.wsResourcesById = {};
  initWs.active_data_dir = null;
  initWs.node_synced_resource_digest = null;

  initWs.status = 'IDLE';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '初始化中...');

  initWs.status = 'MIGRATING';
  initWs.active_data_dir = '/data/WS-INIT-1';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '迁移中...');

  initWs.status = 'PAUSED';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '已暂停（恢复后同步）');

  initWs.status = 'COMPLETED';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '已完成');

  // 1b. _wsActionInFlight['WS-INIT-1'] = 'START' while IDLE -> disabled '初始化中...'
  initWs.status = 'IDLE';
  app.state._wsActionInFlight['WS-INIT-1'] = 'START';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '初始化中...');
  assert.ok(txt.textContent.includes('正在节点初始化中'));

  // 1c. Workspace switch WS-INIT-1 (initializing) -> WS-NORMAL-2 -> back resets cleanly once active_data_dir set
  const normalWs = {
    workspace_id: 'WS-NORMAL-2',
    name: 'Normal',
    work_dir: 'n-2',
    current_epoch: 1,
    status: 'IDLE',
    assigned_node_id: 'node-1',
    active_data_dir: '/data/WS-NORMAL-2',
    resource_bundle_digest: 'd-new',
    node_synced_resource_digest: 'd-old',
    process_data_store: { enabled: true },
  };
  app.state.allWorkspaces = [initWs, normalWs];
  app.state.liveConsole.wsId = 'WS-NORMAL-2';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(banner.classList.contains('hidden'), false);
  assert.equal(syncBtn.disabled, false);
  assert.equal(syncBtn.textContent, '立即同步到节点');

  app.state.liveConsole.wsId = 'WS-INIT-1';
  delete app.state._wsActionInFlight['WS-INIT-1'];
  initWs.status = 'ACTIVE';
  initWs.active_data_dir = '/data/WS-INIT-1';
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(banner.classList.contains('hidden'), false);
  assert.equal(syncBtn.disabled, false);
  assert.equal(syncBtn.textContent, '立即同步到节点');
  assert.ok(txt.textContent.includes('检测到共享资产或凭据更新'));

  // Detail drawer section sync button disabled while initializing
  initWs.active_data_dir = null;
  const detailHtmlInit = app.renderWsDetailResourcesSection(initWs, null, true);
  assert.ok(detailHtmlInit.includes('disabled'));
  assert.ok(detailHtmlInit.includes('初始化中...'));
  initWs.active_data_dir = '/data/WS-INIT-1';

  // 1d. Without PDS (process_data_store.enabled = false) + null active_data_dir + ACTIVE -> button enabled
  initWs.process_data_store = { enabled: false };
  initWs.active_data_dir = null;
  app.renderWorkspaceConsolePendingBanner();
  assert.equal(syncBtn.disabled, false);
  assert.equal(syncBtn.textContent, '立即同步到节点');

  // 2. syncWorkspaceFilesHeaderMeta() subtitle & File Explorer UNAVAILABLE init labels
  const titleEl = domById.get('page-title');
  const subEl = domById.get('page-subtitle');
  const fileWs = {
    workspace_id: 'WS-FH-1',
    name: 'Files Header',
    work_dir: 'fh-1',
    current_epoch: 2,
    status: 'ACTIVE',
    assigned_node_id: 'node-1',
    active_data_dir: null,
    process_data_store: { enabled: false },
  };
  app.state.allWorkspaces = [fileWs];
  app.feState.open = true;
  app.feState.wsId = 'WS-FH-1';
  app.feState.scope = 'data';

  // PDS disabled must say '未启用', NOT '初始化中'/'待激活'
  app.feState.treeData = null;
  app.syncWorkspaceFilesHeaderMeta();
  assert.ok(titleEl.textContent.includes('数据目录只读浏览'));
  assert.equal(titleEl.textContent.includes('中间数据'), false);
  assert.ok(subEl.textContent.includes('数据目录 未启用'));
  assert.equal(subEl.textContent.includes('初始化中'), false);
  assert.equal(subEl.textContent.includes('待激活'), false);

  fileWs.process_data_store = { enabled: true };
  app.feState.treeData = { root_display_path: '/workdata/WS-INIT' };
  app.syncWorkspaceFilesHeaderMeta();
  assert.ok(subEl.textContent.includes('/workdata/WS-INIT'));
  assert.equal(subEl.textContent.includes('未分配'), false);

  app.feState.treeData = null;
  for (const st of ['ACTIVE', 'AWAITING_INPUT', 'IDLE']) {
    fileWs.status = st;
    app.syncWorkspaceFilesHeaderMeta();
    assert.ok(subEl.textContent.includes('初始化中'), `status=${st} should show 初始化中`);
  }

  fileWs.status = 'MIGRATING';
  app.syncWorkspaceFilesHeaderMeta();
  assert.ok(subEl.textContent.includes('迁移中'));

  fileWs.status = 'PAUSED';
  app.syncWorkspaceFilesHeaderMeta();
  assert.ok(subEl.textContent.includes('待激活'));
  assert.equal(subEl.textContent.includes('未分配'), false);

  fileWs.assigned_node_id = null;
  app.syncWorkspaceFilesHeaderMeta();
  assert.ok(subEl.textContent.includes('未分配'));

  // File Explorer UNAVAILABLE while sub-repo cloning renders init badges instead of offline wording
  fileWs.assigned_node_id = 'node-1';
  fileWs.status = 'ACTIVE';
  app.feState.treeData = {
    source: 'UNAVAILABLE',
    can_live: false,
    data_layout_mode: 'MULTI_SUBDIR',
    notice: "子仓 'api' 正在节点初始化克隆或尚未就绪（agent HTTP 404），请稍后刷新。",
    data_repo_summaries: [],
  };
  app.renderWorkspaceFilesView();
  assert.equal(domById.get('fe-source-badge').textContent, '初始化中 (稍后刷新)');
  assert.ok(domById.get('fe-tree-scroll').innerHTML.includes('子仓初始化克隆中，目录树暂未就绪'));
  assert.ok(domById.get('fe-tree-footer').innerHTML.includes('初始化等待视图'));
});

test('triggerWorkspaceResourcesSync distinguishes Agent init 409 toast from Control ACTIVE force-confirm modal', async () => {
  let nextErr = null;
  const { app, domById, toasts } = createConsoleUxHarness({
    syncWorkspaceResources: async () => {
      throw nextErr;
    },
  });

  // Agent 409 init conflict -> toast only, NO #confirm-modal
  nextErr = Object.assign(
    new Error('conflict: workspace WS-T1 is initializing on node; shared resources will sync automatically once ready'),
    { status: 409 }
  );
  await app.triggerWorkspaceResourcesSync('WS-T1');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), true);
  assert.ok(toasts.some(t => t.includes('initializing on node')));

  // Control 409 ACTIVE/force=true -> opens #confirm-modal
  nextErr = Object.assign(
    new Error('conflict: workspace is currently ACTIVE or AWAITING_INPUT; wait for next item/idle or confirm force=true'),
    { status: 409 }
  );
  await app.triggerWorkspaceResourcesSync('WS-T1');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('confirm-modal').classList.contains('flex'), true);
});

test('openLiveConsole does not force ACTIVE empty snapshot into PTY and #wc-pty-switch-acp-btn switches immediately without blocking on history', async () => {
  let wsDetail = {
    workspace: {
      workspace_id: 'WS-7B3BC7',
      name: 'magicLicense',
      status: 'ACTIVE',
      assigned_node_id: 'node-1',
      current_epoch: 1,
      active_item_id: null,
      version: 17,
    },
    tasks: [],
    items: [],
    queued_turns: [],
  };
  let runtimeSnap = {
    workspace_status: 'ACTIVE',
    driver_mode: null,
    active_item_id: null,
    sessions: [],
    recent_output_tail: [],
  };
  let historyImpl = async () => ({ workspace_id: 'WS-7B3BC7', session_key: 'main', events: [] });
  const actionCalls = [];
  let pendingSkipResolve = null;

  const { app, doc, domById, pendingTimers } = createConsoleUxHarness({
    getNodes: async () => [{ node: { node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', endpoint: 'tunnel://node-1' } }],
    getWorkspaceDetail: async wsId => ({ ...wsDetail, workspace: { ...wsDetail.workspace, workspace_id: wsId } }),
    getWorkspaceRuntime: async wsId => ({ ...runtimeSnap, workspace_id: wsId }),
    getWorkspaceResources: async () => ({ resources: [], resource_bundle_digest: 'd1', node_synced_resource_digest: 'd1' }),
    getWorkspaceSessionHistory: async (wsId, sk) => historyImpl(wsId, sk),
    getWorkspaceQueuedTurns: async () => ({ queued_turns: [] }),
    issueStreamTicket: async () => ({ ticket: 'sse-1', expires_in_secs: 30 }),
    buildStreamUrl: wsId => `http://127.0.0.1/api/v1/workspaces/${wsId}/stream`,
    postTaskItemAction: async (itemId, payload) => {
      actionCalls.push({ itemId, payload });
      if (pendingSkipResolve) {
        await new Promise(resolve => {
          const prev = pendingSkipResolve;
          pendingSkipResolve = () => {
            prev();
            resolve();
          };
        });
      }
      wsDetail = {
        ...wsDetail,
        workspace: { ...wsDetail.workspace, status: 'IDLE', active_item_id: null, version: 18 },
        items: [{ ...wsDetail.items[0], status: 'SKIPPED' }],
      };
      runtimeSnap = { ...runtimeSnap, workspace_status: 'IDLE', driver_mode: null, active_item_id: null };
      return { ok: true };
    },
  });

  app.state.allWorkspaces = [wsDetail.workspace];
  app.state.nodes = [{ node_id: 'node-1', admin_status: 'ONLINE', health_status: 'HEALTHY', endpoint: 'tunnel://node-1' }];
  app.state.nodesLoaded = true;

  // (1) ACTIVE workspace with empty driver_mode=null snapshot lands in 'idle' (NOT black-screen PTY)
  await app.openLiveConsole('WS-7B3BC7');
  assert.equal(app.state.liveConsole.channel, 'idle');
  assert.equal(domById.get('wc-composer-input').disabled, false);
  assert.equal(domById.get('wc-composer-prefix').textContent, '→ main · 发送');
  assert.equal(domById.get('wc-pty-controls').classList.contains('hidden'), true);

  // (2) Re-entering same workspace preserves user-selected 'acp' channel when no PTY item is active
  app.state.liveConsole.channel = 'acp';
  await app.openLiveConsole('WS-7B3BC7');
  assert.equal(app.state.liveConsole.channel, 'acp');

  // (3) Explicit snap.driver_mode === 'PTY_CONSOLE' on ACTIVE workspace still opens 'pty'
  runtimeSnap = { ...runtimeSnap, driver_mode: 'PTY_CONSOLE', active_item_id: 'ITM-PTY-LIVE' };
  wsDetail = {
    ...wsDetail,
    workspace: { ...wsDetail.workspace, active_item_id: 'ITM-PTY-LIVE' },
    items: [
      {
        item_id: 'ITM-PTY-LIVE',
        name: '构建终端',
        driver_mode: 'PTY_CONSOLE',
        driver_config: { on_demand_pty: false },
        status: 'RUNNING',
      },
    ],
  };
  await app.openLiveConsole('WS-7B3BC7');
  assert.equal(app.state.liveConsole.channel, 'pty');
  assert.equal(domById.get('wc-pty-controls').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-pty-switch-acp-btn').disabled, false);

  // (4a) Clicking #wc-pty-switch-acp-btn with running DAG PTY & pending history switches UI synchronously before history resolves
  let resolveHist1 = null;
  historyImpl = () =>
    new Promise(resolve => {
      resolveHist1 = resolve;
    });
  const switchPromise = domById.get('wc-pty-switch-acp-btn').dispatchEvent({ type: 'click' });
  assert.equal(app.state.liveConsole.channel, 'acp');
  assert.equal(domById.get('wc-pty-controls').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-acp-controls').classList.contains('hidden'), false);
  assert.equal(domById.get('wc-composer-input').disabled, false);
  assert.ok(resolveHist1, 'history fetch must have started');

  resolveHist1({
    workspace_id: 'WS-7B3BC7',
    session_key: 'main',
    events: [
      { kind: 'USER_PROMPT', session_key: 'main', turn_index: 1, timestamp: '2026-12-16T15:00:00Z', payload: { text: 'hi' } },
      { kind: 'AGENT_MESSAGE_CHUNK', session_key: 'main', turn_index: 1, timestamp: '2026-12-16T15:00:01Z', payload: { text: 'hello' } },
      { kind: 'TURN_COMPLETED', session_key: 'main', turn_index: 1, timestamp: '2026-12-16T15:00:02Z', payload: { stop_reason: 'END_TURN' } },
    ],
  });
  await switchPromise;
  assert.equal(app.state.liveConsole.turnsBySession.main.turnOrder.length, 1);

  // (4b) No running PTY + pending history: synchronously switches to ACP AND focuses #wc-composer-input before history resolves
  app.state.liveConsole.turnsBySession.main = { turnOrder: [], turns: {} };
  app.state.liveConsole.detail = { ...wsDetail, items: [] };
  app.state.liveConsole.activeItemId = null;
  app.state.liveConsole.driverMode = null;
  app.state.liveConsole.channel = 'pty';
  app.renderConsoleOutput();
  let resolveHistIdle = null;
  historyImpl = () =>
    new Promise(resolve => {
      resolveHistIdle = resolve;
    });
  doc.activeElement = null;
  const idleSwitchPromise = domById.get('wc-pty-switch-acp-btn').dispatchEvent({ type: 'click' });
  assert.equal(app.state.liveConsole.channel, 'acp');
  assert.equal(domById.get('wc-pty-controls').classList.contains('hidden'), true);
  assert.equal(domById.get('wc-composer-input').disabled, false);
  assert.equal(doc.activeElement, domById.get('wc-composer-input'));
  resolveHistIdle({ workspace_id: 'WS-7B3BC7', session_key: 'main', events: [] });
  await idleSwitchPromise;

  // Guard: if user switches back to PTY before pending history resolves, stale history must not hijack UI
  app.state.liveConsole.turnsBySession.main = { turnOrder: [], turns: {} };
  app.state.liveConsole.channel = 'pty';
  app.renderConsoleOutput();
  let resolveHist2 = null;
  historyImpl = () =>
    new Promise(resolve => {
      resolveHist2 = resolve;
    });
  const staleSwitch = domById.get('wc-pty-switch-acp-btn').dispatchEvent({ type: 'click' });
  app.state.liveConsole.channel = 'pty';
  app.renderWorkspaceConsoleControls();
  resolveHist2({
    workspace_id: 'WS-7B3BC7',
    session_key: 'main',
    events: [
      { kind: 'USER_PROMPT', session_key: 'main', turn_index: 2, timestamp: '2026-12-16T15:01:00Z', payload: { text: 'stale' } },
    ],
  });
  await staleSwitch;
  assert.equal(app.state.liveConsole.channel, 'pty');
  assert.equal(domById.get('wc-pty-controls').classList.contains('hidden'), false);

  // (5) Active on-demand PTY: #wc-pty-switch-acp-btn disables in-flight, sends SKIP, and switches to ACP
  actionCalls.length = 0;
  historyImpl = async () => ({ workspace_id: 'WS-7B3BC7', session_key: 'main', events: [] });
  wsDetail = {
    ...wsDetail,
    items: [
      {
        item_id: 'ITM-PTY-ONDEMAND',
        name: '按需终端: bash -i',
        driver_mode: 'PTY_CONSOLE',
        driver_config: { on_demand_pty: true },
        status: 'RUNNING',
      },
    ],
  };
  app.state.liveConsole.detail = wsDetail;
  app.state.liveConsole.activeItemId = 'ITM-PTY-ONDEMAND';
  app.state.liveConsole.channel = 'pty';
  app.renderConsoleOutput();
  let skipDone = false;
  pendingSkipResolve = () => {
    skipDone = true;
  };
  const onDemandSwitch = domById.get('wc-pty-switch-acp-btn').dispatchEvent({ type: 'click' });
  assert.equal(domById.get('wc-pty-switch-acp-btn').disabled, true);
  assert.equal(skipDone, false);
  pendingSkipResolve();
  await onDemandSwitch;
  assert.equal(skipDone, true);
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0].payload.action, 'SKIP');
  assert.equal(app.state.liveConsole.channel, 'acp');
  assert.equal(domById.get('wc-pty-switch-acp-btn').disabled, false);

  // (6) PAUSED workspace on PTY channel renders actionable switch-to-ACP prompt in banner & placeholder
  app.state.liveConsole.detail = { ...wsDetail, items: [] };
  app.state.liveConsole.activeItemId = null;
  app.state.liveConsole.wsStatus = 'PAUSED';
  app.state.liveConsole.interactive = false;
  app.state.liveConsole.channel = 'pty';
  app.renderConsoleOutput();
  assert.ok(domById.get('wc-truncation-banner').textContent.includes('切换 ACP 对话'));
  assert.ok(domById.get('wc-composer-input').placeholder.includes('切换 ACP 对话'));
  pendingTimers.clear();
});

test('renderAcpTurnCard surfaces empty completed turn failure notice for permission denial and generic tool failure', () => {
  const { app, pendingTimers } = createConsoleUxHarness();
  app.state.liveConsole.wsId = 'WS-EMPTY-FAIL';
  app.state.liveConsole.sessionKey = 'main';
  app.state.liveConsole.executions = [
    {
      exec_id: 'tc-perm',
      session_key: 'main',
      kind: 'tool',
      name: 'read_file',
      target: '/home/u/.cargo/registry/src/windows-service-0.8.1/src/service.rs',
      status: 'failed',
      output: 'permission check failed for read_file: user denied permission for read_file(...)',
      detail: 'type=read',
    },
    {
      exec_id: 'tc-gen',
      session_key: 'main',
      kind: 'command',
      name: 'cargo check',
      target: 'cargo check',
      status: 'failed',
      output: 'exit status 101',
      detail: 'type=execute',
    },
    {
      exec_id: 'tc-ok',
      session_key: 'main',
      kind: 'tool',
      name: 'read_file',
      target: 'src/main.rs',
      status: 'completed',
      output: 'fn main() {}',
      detail: 'type=read',
    },
  ];
  const makeTurn = (turnIndex, execIds, overrides = {}) => {
    const turn = {
      turnIndex,
      userText: '继续',
      assistantText: '',
      thoughtText: '',
      planEntries: [],
      execIds,
      completed: true,
      stopReason: 'end_turn',
      ...overrides,
    };
    app.state.liveConsole.turnsBySession.main = {
      turnOrder: [turnIndex],
      turns: { [turnIndex]: turn },
    };
    return turn;
  };

  // 1) Empty completed turn with permission-denied tool failure shows amber permission notice without mutating assistantText
  const permTurn = makeTurn(24, ['tc-perm']);
  const permHtml = app.renderAcpTurnCard(permTurn);
  assert.equal(permTurn.assistantText, '');
  assert.ok(permHtml.includes('data-empty-turn-failure-notice="permission"'));
  assert.ok(permHtml.includes('本轮在工具权限被拒绝后提前结束'));
  assert.ok(permHtml.includes('windows-service-0.8.1/src/service.rs'));
  assert.ok(!/\son[a-z]+\s*=/i.test(permHtml), 'must keep zero-inline CSP');

  // 2) Empty completed turn with generic failed tool shows rose tool_failed notice
  const genTurn = makeTurn(25, ['tc-gen']);
  const genHtml = app.renderAcpTurnCard(genTurn);
  assert.equal(genTurn.assistantText, '');
  assert.ok(genHtml.includes('data-empty-turn-failure-notice="tool_failed"'));
  assert.ok(genHtml.includes('本轮在工具调用失败后提前结束（共 1 项失败）'));

  // 3) Normal turn with assistant text, cancelled turn, or succeeded tool-only turn must NOT show notice
  const textTurn = makeTurn(26, ['tc-perm'], { assistantText: '已改为通过 run_command 读取依赖源码。' });
  assert.ok(!app.renderAcpTurnCard(textTurn).includes('data-empty-turn-failure-notice='));

  const cancelTurn = makeTurn(27, ['tc-perm'], { stopReason: 'cancelled' });
  assert.ok(!app.renderAcpTurnCard(cancelTurn).includes('data-empty-turn-failure-notice='));

  const okTurn = makeTurn(28, ['tc-ok']);
  assert.ok(!app.renderAcpTurnCard(okTurn).includes('data-empty-turn-failure-notice='));

  // 4) [F-03] End-to-end ingestSessionUpdate with status='denied'/'blocked' (no permission regex in output)
  // and synthetic tf-perm-guard-* payload must render permission notice.
  app.state.liveConsole.executions = [];
  delete app.state.liveConsole.turnsBySession.main;
  app.state.liveConsole.rawEvents = [];
  for (const [turnIdx, callId, rawStatus, rawTitle, rawOutput] of [
    [30, 'tc-denied', 'denied', 'read_file', 'access denied'],
    [31, 'tc-blocked', 'blocked', 'sandbox_op', ''],
    [
      32,
      'tf-perm-guard-tc-orig',
      'failed',
      'TaskFlow 权限边界拦截: read_file',
      'TaskFlow 已自动拦截越界只读路径权限请求（/etc/passwd）。',
    ],
  ]) {
    app.ingestSessionUpdate({
      session_key: 'main',
      turn_index: turnIdx,
      kind: 'USER_PROMPT',
      payload: { text: '继续' },
    });
    app.ingestSessionUpdate({
      session_key: 'main',
      turn_index: turnIdx,
      kind: 'TOOL_CALL',
      payload: { toolCallId: callId, kind: 'read', title: rawTitle, status: 'running' },
    });
    app.ingestSessionUpdate({
      session_key: 'main',
      turn_index: turnIdx,
      kind: 'TOOL_CALL_UPDATE',
      payload: { toolCallId: callId, kind: 'read', title: rawTitle, status: rawStatus, rawOutput },
    });
    app.ingestSessionUpdate({
      session_key: 'main',
      turn_index: turnIdx,
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn' },
    });
    const t = app.state.liveConsole.turnsBySession.main.turns[turnIdx];
    const html = app.renderAcpTurnCard(t);
    assert.ok(
      html.includes('data-empty-turn-failure-notice="permission"'),
      `turn ${turnIdx} (${rawStatus}) must render permission notice`
    );
  }

  // 5) [F-03] computeAcpTurnRenderSig must invalidate on completed->blocked and tool_failed->permission
  const sigTurn = app.state.liveConsole.turnsBySession.main.turns[32];
  const execMap = new Map();
  const sampleEx = {
    exec_id: 'tf-perm-guard-tc-orig',
    kind: 'tool',
    name: 'read_file',
    target: 'file.rs',
    status: 'completed',
    output: '',
  };
  execMap.set(sampleEx.exec_id, sampleEx);
  const sigCompleted = app.computeAcpTurnRenderSig(sigTurn, app.state.liveConsole, {}, execMap);
  sampleEx.status = 'blocked';
  const sigBlocked = app.computeAcpTurnRenderSig(sigTurn, app.state.liveConsole, {}, execMap);
  assert.notEqual(sigCompleted, sigBlocked, 'completed -> blocked must invalidate render cache');
  sampleEx.status = 'failed';
  sampleEx.output = 'exit status 1';
  const sigToolFailed = app.computeAcpTurnRenderSig(sigTurn, app.state.liveConsole, {}, execMap);
  sampleEx.output = 'permission check failed';
  const sigPermFailed = app.computeAcpTurnRenderSig(sigTurn, app.state.liveConsole, {}, execMap);
  assert.notEqual(
    sigToolFailed,
    sigPermFailed,
    'tool_failed -> permission output change must invalidate render cache'
  );

  pendingTimers.clear();
});

test('task workspaces list (table & kanban) matches top dropdown 8-state status display, edge cases, XSS escaping, and shared CSS rules', async () => {
  const { app, doc, domById, createEl } = createConsoleUxHarness();
  const wcMock = wireWorkspaceSwitcherDomMock(doc, domById, createEl, 'wc');

  const eightStateWorkspaces = [
    { workspace_id: 'WS-1', name: 'alpha-run', status: 'ACTIVE', assigned_node_id: 'node-a', current_epoch: 2, context_revision: 3, version: 1, priority: 'P1', common_goal: 'goal active', active_item_id: 'ITM-1' },
    { workspace_id: 'WS-2', name: 'beta-wait', status: 'AWAITING_INPUT', assigned_node_id: 'node-b', current_epoch: 1, context_revision: 1, version: 1, priority: 'P0', common_goal: 'goal await', pending_interaction: { id: 'pi-1' } },
    { workspace_id: 'WS-3', name: 'gamma-blk', status: 'BLOCKED', assigned_node_id: 'node-c', current_epoch: 1, context_revision: 2, version: 1, priority: 'P0', common_goal: 'goal blocked', blocked_reason: 'node tunnel offline' },
    { workspace_id: 'WS-4', name: 'eps-mig', status: 'MIGRATING', assigned_node_id: 'node-b', current_epoch: 1, context_revision: 1, version: 1, priority: 'P1', common_goal: 'goal migrate' },
    { workspace_id: 'WS-5', name: 'theta-unb', status: 'UNBOUND', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'goal unbound' },
    { workspace_id: 'WS-6', name: 'delta-idle', status: 'IDLE', assigned_node_id: 'node-a', current_epoch: 3, context_revision: 4, version: 1, priority: 'P2', common_goal: 'goal idle' },
    { workspace_id: 'WS-7', name: 'zeta-pause', status: 'PAUSED', assigned_node_id: 'node-a', current_epoch: 1, context_revision: 1, version: 1, priority: 'P3', common_goal: 'goal pause' },
    { workspace_id: 'WS-8', name: 'eta-done', status: 'COMPLETED', assigned_node_id: null, current_epoch: 1, context_revision: 5, version: 1, priority: 'P2', common_goal: 'goal done' },
  ];

  function extractRowsByWsId(tbodyHtml) {
    const map = new Map();
    const rowRe = /<tr\b([^>]*)>([\s\S]*?)<\/tr>/g;
    let m;
    while ((m = rowRe.exec(tbodyHtml)) !== null) {
      const attrs = m[1];
      const idM = /data-ws-id="([^"]*)"/.exec(attrs);
      const stM = /data-ws-status="([^"]*)"/.exec(attrs);
      const clsM = /class="([^"]*)"/.exec(attrs);
      if (idM) {
        map.set(idM[1], {
          attrs,
          status: stM ? stM[1] : '',
          className: clsM ? clsM[1] : '',
          body: m[2],
        });
      }
    }
    return map;
  }

  function extractKanbanCardBlocks(kanbanHtml) {
    // Parse each card via splitting on <div data-ws-id="..."> while tracking ws-kanban-card class
    const map = new Map();
    const chunks = kanbanHtml.split(/(?=<div\b[^>]*\bclass="ws-kanban-card\b)/g);
    for (const chunk of chunks) {
      if (!chunk.startsWith('<div')) continue;
      const openM = /^<div\b([^>]*)>([\s\S]*)$/.exec(chunk);
      if (!openM) continue;
      const attrs = openM[1];
      const idM = /data-ws-id="([^"]*)"/.exec(attrs);
      const stM = /data-ws-status="([^"]*)"/.exec(attrs);
      const clsM = /class="([^"]*)"/.exec(attrs);
      if (idM) {
        map.set(idM[1], {
          attrs,
          status: stM ? stM[1] : '',
          className: clsM ? clsM[1] : '',
          body: openM[2],
        });
      }
    }
    return map;
  }

  function extractKanbanCols(kanbanHtml) {
    const map = new Map();
    const chunks = kanbanHtml.split(/(?=<div\b[^>]*\bclass="kanban-col\b)/g);
    for (const chunk of chunks) {
      if (!chunk.startsWith('<div')) continue;
      const openM = /^<div\b([^>]*)>([\s\S]*)$/.exec(chunk);
      if (!openM) continue;
      const attrs = openM[1];
      const stM = /data-ws-status="([^"]*)"/.exec(attrs);
      if (stM) map.set(stM[1], { attrs, body: openM[2] });
    }
    return map;
  }

  // 1. Static CSS checks for shared 8-state table row, kanban column & kanban card rules
  for (const st of Object.keys(app.WS_STATUS_META)) {
    assert.ok(stylesCssRaw.includes(`tr.ws-table-row[data-ws-status="${st}"]`), `missing tr.ws-table-row CSS for ${st}`);
    assert.ok(stylesCssRaw.includes(`div.ws-kanban-card[data-ws-status="${st}"]`), `missing div.ws-kanban-card CSS for ${st}`);
    assert.ok(stylesCssRaw.includes(`div.kanban-col[data-ws-status="${st}"]`), `missing div.kanban-col CSS for ${st}`);
  }
  assert.match(stylesCssRaw, /tr\.ws-table-row\s*>\s*td:first-child\s*\{[^}]*box-shadow:\s*inset\s+3px\s+0\s+0\s+0\s+var\(--ws-rail/);
  assert.match(stylesCssRaw, /tr\.ws-table-row\.is-archived:focus-within[\s\S]*?opacity:\s*1;/);
  assert.match(stylesCssRaw, /div\.ws-kanban-card\.is-archived:focus-within[\s\S]*?opacity:\s*1;/);
  assert.match(stylesCssRaw, /div\.ws-kanban-card\s*\{[^}]*border-left:\s*3px\s+solid\s+var\(--ws-rail/);

  // 2. Render both top dropdown switcher and Task Workspaces list (table + kanban)
  app.state.allWorkspaces = eightStateWorkspaces.map(w => ({ ...w }));
  app.state.workspaces = eightStateWorkspaces.map(w => ({ ...w }));
  app.state.kanbanHideEmpty = false;
  app.renderWorkspaceSwitcher('wc', { currentWsId: 'WS-1', currentWs: eightStateWorkspaces[0] });
  app.renderWorkspaces();

  const wcOpts = wcMock.getOptions();
  const tbodyHtml = domById.get('workspaces-tbody').innerHTML;
  const kanbanHtml = domById.get('workspaces-kanban-wrap').innerHTML;
  const rowMap = extractRowsByWsId(tbodyHtml);
  const colMap = extractKanbanCols(kanbanHtml);
  const cardMap = extractKanbanCardBlocks(kanbanHtml);
  assert.equal(rowMap.size, 8);
  assert.equal(colMap.size, 8);
  assert.equal(cardMap.size, 8);

  for (const ws of eightStateWorkspaces) {
    const meta = app.WS_STATUS_META[ws.status];
    const shouldPulse = ['ACTIVE', 'AWAITING_INPUT', 'MIGRATING'].includes(ws.status);
    const wcOpt = wcOpts.find(o => o.dataset.wsId === ws.workspace_id);
    assert.ok(wcOpt, `missing top switcher opt for ${ws.workspace_id}`);
    const badgeInOpt = /<span data-ws-status-badge="[^"]+"[\s\S]*?<\/span>/.exec(wcOpt.innerHTML);
    assert.ok(badgeInOpt, `top switcher missing data-ws-status-badge for ${ws.workspace_id}`);

    // Table row parity
    const row = rowMap.get(ws.workspace_id);
    assert.ok(row, `missing table row for ${ws.workspace_id}`);
    assert.equal(row.status, ws.status);
    assert.ok(row.className.split(/\s+/).includes('ws-table-row'));
    assert.equal(row.className.split(/\s+/).includes('is-archived'), ws.status === 'COMPLETED');
    assert.ok(row.body.includes(`class="ws-st-indicator" data-ws-indicator="${ws.status}" aria-hidden="true"`));
    assert.equal(row.body.includes('acp-pulse-dot'), shouldPulse);
    assert.equal(row.body.includes('ws-st-halo'), shouldPulse);
    assert.ok(row.body.includes(`data-ws-status-badge="${ws.status}"`));
    assert.ok(row.body.includes(meta.switcherBadge), `table row missing switcherBadge for ${ws.status}`);
    assert.ok(row.body.includes(meta.label), `table row missing label for ${ws.status}`);
    assert.ok(row.body.includes(meta.titleCls), `table row missing titleCls for ${ws.status}`);
    const rowBadgeMatch = /<span data-ws-status-badge="[^"]+"[\s\S]*?<\/span>/.exec(row.body);
    assert.ok(rowBadgeMatch);
    assert.equal(rowBadgeMatch[0].replace('text-[11px]', 'text-[10px]'), badgeInOpt[0]);

    // Kanban column & card parity
    const col = colMap.get(ws.status);
    assert.ok(col, `missing kanban column for ${ws.status}`);
    assert.ok(col.body.includes(`data-ws-status-badge="${ws.status}"`));
    assert.ok(col.body.includes(meta.switcherBadge));
    const card = cardMap.get(ws.workspace_id);
    assert.ok(card, `missing kanban card for ${ws.workspace_id}`);
    assert.equal(card.status, ws.status);
    assert.equal(card.className.split(/\s+/).includes('is-archived'), ws.status === 'COMPLETED');
    assert.ok(card.body.includes(`class="ws-st-indicator" data-ws-indicator="${ws.status}" aria-hidden="true"`));
    assert.equal(card.body.includes('acp-pulse-dot'), shouldPulse);
    assert.equal(card.body.includes('ws-st-halo'), shouldPulse);
    assert.ok(card.body.includes(meta.titleCls));
    const btnTags = card.body.match(/<button\b[^>]*>/g) || [];
    assert.ok(btnTags.length >= 3);
    for (const tag of btnTags) {
      assert.ok(tag.includes('type="button"'), `kanban button missing type="button": ${tag}`);
    }
  }

  for (const html of [tbodyHtml, kanbanHtml]) {
    const svgs = html.match(/<svg\b[^>]*>/g) || [];
    assert.ok(svgs.length >= 8);
    for (const tag of svgs) {
      assert.ok(tag.includes('aria-hidden="true"'), `svg missing aria-hidden: ${tag}`);
    }
  }

  // 3. Edge cases: untrimmed/lowercase, kanbanHideEmpty, prototype keys, blank/null, XSS escaping
  app.state.kanbanHideEmpty = true;
  app.state.workspaces = [
    { workspace_id: 'WS-TRIM', name: 'trim-active', status: ' active ', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P1', common_goal: 'g' },
    { workspace_id: 'WS-PROTO', name: 'proto-ws', status: '__proto__', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'g' },
    { workspace_id: 'WS-CTOR', name: 'ctor-ws', status: 'constructor', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'g' },
    { workspace_id: 'WS-TOSTR', name: 'tostr-ws', status: 'toString', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'g' },
    { workspace_id: 'WS-BLANK', name: 'blank-ws', status: '   ', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'g' },
    { workspace_id: 'WS-NULL', name: 'null-ws', status: null, assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: 'g' },
    { workspace_id: 'WS-XSS', name: 'xss<img src=x onerror=alert(1)>', status: 'CUSTOM<img src=x onerror=alert(1)>', assigned_node_id: null, current_epoch: 1, context_revision: 1, version: 1, priority: 'P2', common_goal: '<svg onload=alert(1)>' },
  ];
  app.renderWorkspaces();

  const edgeTbody = domById.get('workspaces-tbody').innerHTML;
  const edgeRows = extractRowsByWsId(edgeTbody);
  assert.equal(edgeRows.get('WS-TRIM').status, 'ACTIVE');
  assert.ok(edgeRows.get('WS-TRIM').body.includes(app.WS_STATUS_META.ACTIVE.switcherBadge));
  assert.ok(edgeRows.get('WS-TRIM').body.includes('acp-pulse-dot'));
  for (const id of ['WS-PROTO', 'WS-CTOR', 'WS-TOSTR', 'WS-BLANK', 'WS-NULL', 'WS-XSS']) {
    const r = edgeRows.get(id);
    assert.equal(r.status, 'UNKNOWN');
    assert.ok(r.body.includes('bg-slate-100 text-slate-700 border-slate-200'));
    assert.ok(r.body.includes('data-ws-indicator="UNKNOWN"'));
  }
  assert.ok(edgeRows.get('WS-BLANK').body.includes('>--<'));
  assert.ok(edgeRows.get('WS-NULL').body.includes('>--<'));
  assert.equal(edgeTbody.includes('undefined'), false);
  assert.equal(edgeTbody.includes('<img'), false);
  assert.ok(edgeRows.get('WS-XSS').body.includes('xss&lt;img src=x onerror=alert(1)&gt;'));
  assert.ok(edgeRows.get('WS-XSS').body.includes('CUSTOM&lt;img src=x onerror=alert(1)&gt;'));

  const edgeCols = extractKanbanCols(domById.get('workspaces-kanban-wrap').innerHTML);
  assert.deepEqual(Array.from(edgeCols.keys()), ['ACTIVE']);
  assert.equal(domById.get('workspaces-kanban-wrap').innerHTML.includes('<img'), false);

  // 4. Live status transition updates table & kanban atomically
  app.state.kanbanHideEmpty = false;
  app.state.workspaces = [
    { workspace_id: 'WS-LIVE', name: 'live-ws', status: 'IDLE', assigned_node_id: 'node-1', current_epoch: 1, context_revision: 1, version: 1, priority: 'P1', common_goal: 'g' },
  ];
  app.renderWorkspaces();
  assert.equal(extractRowsByWsId(domById.get('workspaces-tbody').innerHTML).get('WS-LIVE').status, 'IDLE');

  for (const nextSt of ['ACTIVE', 'COMPLETED', 'BLOCKED']) {
    app.state.workspaces = [
      {
        workspace_id: 'WS-LIVE',
        name: 'live-ws',
        status: nextSt,
        assigned_node_id: 'node-1',
        current_epoch: 1,
        context_revision: 1,
        version: 2,
        priority: 'P1',
        common_goal: 'g',
        blocked_reason: nextSt === 'BLOCKED' ? 'blocked reason check' : '',
      },
    ];
    app.renderWorkspaces();
    const liveRow = extractRowsByWsId(domById.get('workspaces-tbody').innerHTML).get('WS-LIVE');
    const liveCard = extractKanbanCardBlocks(domById.get('workspaces-kanban-wrap').innerHTML).get('WS-LIVE');
    assert.equal(liveRow.status, nextSt);
    assert.equal(liveCard.status, nextSt);
    assert.equal(liveRow.className.split(/\s+/).includes('is-archived'), nextSt === 'COMPLETED');
    assert.equal(liveCard.className.split(/\s+/).includes('is-archived'), nextSt === 'COMPLETED');
    assert.ok(liveRow.body.includes(app.WS_STATUS_META[nextSt].switcherBadge));
    if (nextSt === 'BLOCKED') {
      assert.ok(liveRow.body.includes('blocked reason check'));
    }
  }

  // 5. Empty list vs filtered empty states
  app.state.workspaces = [];
  domById.get('filter-q').value = '';
  app.renderWorkspaces();
  assert.ok(domById.get('workspaces-tbody').innerHTML.includes('暂无工作区'));
  assert.equal(domById.get('workspaces-tbody').innerHTML.includes('无符合筛选条件的工作区'), false);

  domById.get('filter-q').value = 'no-such-ws';
  app.renderWorkspaces();
  assert.ok(domById.get('workspaces-tbody').innerHTML.includes('无符合筛选条件的工作区，可点击重置'));
  app.state.kanbanHideEmpty = true;
  app.renderWorkspaces();
  assert.ok(domById.get('workspaces-kanban-wrap').innerHTML.includes('暂无匹配的工作区'));
});

test('formatReadableConsoleError strips legacy raw JSON bodies and idle-channel console card matches workspace status', () => {
  const { app, domById } = createConsoleUxHarness();

  // 1. Legacy persisted 409 JSON error string is formatted cleanly without raw JSON braces or duplicate prefix
  const legacyErr =
    'node desktop-algmm1r-wsl-3628d8 /agent/v1/workspaces/WS-20261220-7F7F93/action returned 409 Conflict: {"code":"ERR_CONFLICT","message":"conflict: workspace is busy with another operation; please retry shortly (operation 2454 canceled before execution)"}';
  const cleaned = app.formatReadableConsoleError(legacyErr);
  assert.equal(
    cleaned,
    '节点 desktop-algmm1r-wsl-3628d8 (409)：workspace is busy with another operation; please retry shortly (operation 2454 canceled before execution)'
  );
  assert.equal(cleaned.includes('{"code"'), false);
  assert.equal(cleaned.includes('conflict:'), false);
  assert.equal(app.formatReadableConsoleError('conflict: conflict: busy'), 'conflict: busy');
  assert.equal(app.formatReadableConsoleError('invalid json {oops}'), 'invalid json {oops}');

  // 2. Idle-channel (0 turns) console card, banner, channel pill, and in-flight CTA across all statuses
  const vp = domById.get('wc-primary-viewport');
  const banner = domById.get('wc-truncation-banner');
  const chPill = domById.get('wc-channel-pill');
  const makeWs = (status, extra = {}) => ({
    workspace_id: 'WS-7F7F93',
    name: 'magicPlatform',
    status,
    version: 4,
    assigned_node_id: status === 'UNBOUND' ? null : 'desktop-algmm1r-wsl-3628d8',
    last_error: status === 'PAUSED' ? legacyErr : '',
    ...extra,
  });
  const setConsole = ws => {
    app.state.allWorkspaces = [ws];
    app.state.liveConsole = {
      ...app.state.liveConsole,
      open: true,
      wsId: ws.workspace_id,
      wsStatus: ws.status,
      channel: 'idle',
      sessionKey: 'main',
      agentProfile: 'agy',
      interactive: false,
      detail: { workspace: ws, items: [] },
      snapshot: { sessions: [] },
      turnsBySession: { main: { turnOrder: [], turns: {} } },
      executions: [],
      queuedPrompts: [],
    };
  };

  // PAUSED: cleaned banner, PAUSED card with RESUME CTA, never shows 工作区当前空闲, pill reads ACP (not 待选)
  setConsole(makeWs('PAUSED'));
  app.renderWorkspaceConsoleControls();
  app.renderConsoleBanner();
  app.renderConsoleOutput();
  assert.equal(chPill.textContent, 'ACP');
  assert.notEqual(chPill.textContent, '待选');
  assert.equal(banner.classList.contains('hidden'), false);
  assert.ok(banner.textContent.includes('节点 desktop-algmm1r-wsl-3628d8 (409)'));
  assert.equal(banner.textContent.includes('{"code"'), false);
  assert.ok(vp.innerHTML.includes('工作区已暂停（托管于 desktop-algmm1r-wsl-3628d8）'));
  assert.ok(vp.innerHTML.includes('data-act="RESUME"'));
  assert.ok(vp.innerHTML.includes('▶ 恢复运行'));
  assert.equal(vp.innerHTML.includes('工作区当前空闲'), false);

  // In-flight RESUME disables idle-card CTA with 恢复中... and restores once cleared
  app.state._wsActionInFlight = { 'WS-7F7F93': 'RESUME' };
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('恢复中...'));
  assert.match(vp.innerHTML, /data-act="RESUME"[^>]*disabled/);
  delete app.state._wsActionInFlight['WS-7F7F93'];
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('▶ 恢复运行'));

  // BLOCKED: shows受阻 card with START retry CTA
  setConsole(makeWs('BLOCKED', { last_error: 'conflict: conflict: node failed' }));
  app.renderConsoleBanner();
  app.renderConsoleOutput();
  assert.ok(banner.textContent.includes('conflict: node failed'));
  assert.equal(banner.textContent.includes('conflict: conflict:'), false);
  assert.ok(vp.innerHTML.includes('工作区当前受阻（托管于 desktop-algmm1r-wsl-3628d8）'));
  assert.ok(vp.innerHTML.includes('data-act="START"'));
  assert.equal(vp.innerHTML.includes('工作区当前空闲'), false);

  // MIGRATING: omits launch buttons
  setConsole(makeWs('MIGRATING'));
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('工作区正在迁移中'));
  assert.equal(vp.innerHTML.includes('data-action="wc-start-acp"'), false);
  assert.equal(vp.innerHTML.includes('data-action="wc-start-pty-prompt"'), false);
  assert.equal(vp.innerHTML.includes('工作区当前空闲'), false);

  // COMPLETED: shows completed card
  setConsole(makeWs('COMPLETED'));
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('工作区已收尾完成'));

  // IDLE (hosted) and UNBOUND preserve original headings
  setConsole(makeWs('IDLE'));
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('工作区当前空闲（已托管于 desktop-algmm1r-wsl-3628d8）'));

  setConsole(makeWs('UNBOUND'));
  app.renderConsoleOutput();
  assert.ok(vp.innerHTML.includes('工作区当前未托管（按需调度）'));
});

test('initializing state unifies header, fe header, switcher, table, pending banner, idle card, composer, attach, and transitions cleanly', () => {
  const { app, domById } = createConsoleUxHarness();
  const wsStatusEl = domById.get('wc-ws-status');
  const feStatusEl = domById.get('fe-ws-status');
  const lifeEl = domById.get('wc-lifecycle-actions');
  const vp = domById.get('wc-primary-viewport');
  const banner = domById.get('wc-res-pending-banner');
  const syncBtn = domById.get('wc-res-sync-now-btn');
  const inpEl = domById.get('wc-composer-input');
  const submitBtn = domById.get('wc-composer-submit');
  const swBtn = domById.get('wc-ws-switcher');
  const swList = domById.get('wc-ws-switcher-list');
  const tbody = domById.get('workspaces-tbody');

  const initWs = {
    workspace_id: 'WS-7F7F93',
    name: 'magicPlatform',
    status: 'ACTIVE',
    version: 3,
    priority: 'P1',
    common_goal: 'platform dev',
    assigned_node_id: 'desktop-algmm1r-wsl-3628d8',
    process_data_store: { enabled: true },
    active_data_dir: null,
    resource_bundle_digest: 'd2',
    node_synced_resource_digest: null,
    activating: false,
  };
  const normalWs = {
    workspace_id: 'WS-NORMAL',
    name: 'Normal Workspace',
    status: 'IDLE',
    version: 1,
    priority: 'P2',
    common_goal: 'normal',
    assigned_node_id: 'desktop-algmm1r-wsl-3628d8',
    process_data_store: { enabled: false },
    active_data_dir: null,
    activating: false,
  };

  app.state.allWorkspaces = [initWs, normalWs];
  app.state.workspaces = [initWs, normalWs];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-7F7F93',
    wsStatus: 'ACTIVE',
    channel: 'idle',
    sessionKey: 'main',
    agentProfile: 'agy',
    interactive: true,
    detail: { workspace: initWs, items: [] },
    snapshot: { sessions: [] },
    turnsBySession: { main: { turnOrder: [], turns: {} } },
    executions: [],
    queuedPrompts: [],
  };
  app.state.nodesLoaded = true;
  app.state.nodes = [
    {
      node_id: 'desktop-algmm1r-wsl-3628d8',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
    },
  ];
  app.feState.open = true;
  app.feState.wsId = 'WS-7F7F93';

  // 1. PDS initializing (ACTIVE + active_data_dir: null) -> EVERY surface agrees on 初始化中
  const sigInit = app.computeConsoleWorkspaceSyncSig(initWs);
  assert.equal(app.isWorkspaceNodeInitializing(initWs, 'ACTIVE'), true);
  app.syncWorkspaceConsoleHeaderMeta();
  app.syncWorkspaceFilesHeaderMeta();
  app.renderWorkspaces();
  app.renderWorkspaceConsoleControls();
  app.renderConsoleOutput();
  app.renderWorkspaceConsolePendingBanner();

  assert.equal(wsStatusEl.textContent, '初始化中');
  assert.ok(wsStatusEl.className.includes('bg-amber-50'));
  assert.equal(feStatusEl.textContent, '初始化中');
  assert.ok(swBtn.title.includes('初始化中'));
  assert.ok(swList.innerHTML.includes('初始化中'));
  assert.ok(tbody.innerHTML.includes('data-ws-status="ACTIVE"'));
  assert.ok(tbody.innerHTML.includes('>初始化中</span>'));
  assert.equal(banner.classList.contains('hidden'), false);
  assert.equal(syncBtn.disabled, true);
  assert.equal(syncBtn.textContent, '初始化中...');
  assert.ok(vp.innerHTML.includes('工作区正在节点初始化中（托管于 desktop-algmm1r-wsl-3628d8）'));
  assert.equal(vp.innerHTML.includes('工作区当前空闲'), false);
  assert.equal(vp.innerHTML.includes('data-action="wc-start-acp"'), false);
  assert.equal(vp.innerHTML.includes('data-action="wc-start-pty-prompt"'), false);
  assert.equal(inpEl.disabled, true);
  assert.equal(submitBtn.disabled, true);
  assert.equal(submitBtn.textContent, '初始化中...');
  assert.equal(app.getConsoleAttachCapability().ok, false);
  assert.ok(app.getConsoleAttachCapability().reason.includes('初始化中'));

  // 2. Non-PDS workspace with activating=true -> same unified 初始化中 state
  const actWs = { ...normalWs, status: 'IDLE', activating: true };
  app.state.allWorkspaces = [initWs, actWs];
  app.state.liveConsole.wsId = 'WS-NORMAL';
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.liveConsole.detail = { workspace: actWs, items: [] };
  app.syncWorkspaceConsoleHeaderMeta();
  app.renderWorkspaceConsoleControls();
  app.renderConsoleOutput();
  assert.equal(wsStatusEl.textContent, '初始化中');
  assert.equal(lifeEl.innerHTML, '');
  assert.ok(vp.innerHTML.includes('工作区正在节点初始化中'));
  assert.equal(inpEl.disabled, true);
  assert.equal(submitBtn.disabled, true);

  // 3. Cross-workspace switch to settled IDLE workspace resets composer & card immediately
  const settledNormal = { ...normalWs, activating: false };
  app.state.allWorkspaces = [initWs, settledNormal];
  app.state.liveConsole.detail = { workspace: settledNormal, items: [] };
  app.syncWorkspaceConsoleHeaderMeta();
  app.renderWorkspaceConsoleControls();
  app.renderConsoleOutput();
  assert.equal(wsStatusEl.textContent, '空闲中');
  assert.ok(vp.innerHTML.includes('工作区当前空闲（已托管于 desktop-algmm1r-wsl-3628d8）'));
  assert.equal(inpEl.disabled, false);
  assert.equal(submitBtn.disabled, false);
  assert.equal(submitBtn.textContent, '发送');
  assert.equal(app.getConsoleAttachCapability().ok, true);

  // 4. Non-initializing ACTIVE workspace never claims 工作区当前空闲
  const activeReady = {
    ...initWs,
    active_data_dir: '/data/WS-7F7F93',
    node_synced_resource_digest: 'd2',
    activating: false,
  };
  assert.notEqual(app.computeConsoleWorkspaceSyncSig(activeReady), sigInit);
  app.state.allWorkspaces = [activeReady, settledNormal];
  app.state.liveConsole.wsId = 'WS-7F7F93';
  app.state.liveConsole.wsStatus = 'ACTIVE';
  app.state.liveConsole.detail = { workspace: activeReady, items: [] };
  app.syncWorkspaceConsoleHeaderMeta();
  app.renderWorkspaceConsoleControls();
  app.renderConsoleOutput();
  assert.equal(wsStatusEl.textContent, '运行中');
  assert.ok(vp.innerHTML.includes('工作区运行中（已托管于 desktop-algmm1r-wsl-3628d8）'));
  assert.equal(vp.innerHTML.includes('工作区当前空闲'), false);
  assert.equal(inpEl.disabled, false);
  assert.equal(submitBtn.disabled, false);
});

test('F-01 and F-04: omitted activating resets on merge, and initializing locks PTY quick launch, composer enqueue, and row menu START', async () => {
  let createTaskCalls = 0;
  let createItemCalls = 0;
  let actionCalls = 0;
  let submitTurnCalls = 0;
  const { app, domById, toasts } = createConsoleUxHarness({
    api: {
      getWorkspaceDetail: async () => ({ workspace: initIdleWs, items: [] }),
      createWorkTask: async () => {
        createTaskCalls += 1;
        return { task_id: 'TSK-1' };
      },
      createTaskItem: async () => {
        createItemCalls += 1;
        return { item_id: 'ITM-1' };
      },
      postWorkspaceAction: async () => {
        actionCalls += 1;
        return {};
      },
      submitWorkspaceTurn: async () => {
        submitTurnCalls += 1;
        return {};
      },
    },
  });

  const cachedActWs = {
    workspace_id: 'WS-MERGE-1',
    name: 'Merge Test',
    status: 'IDLE',
    version: 2,
    priority: 'P2',
    common_goal: 'test',
    assigned_node_id: 'node-1',
    process_data_store: { enabled: false },
    active_data_dir: null,
    activating: true,
  };
  app.state.allWorkspaces = [cachedActWs];
  app.state.workspaces = [cachedActWs];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-MERGE-1',
    wsStatus: 'IDLE',
    channel: 'idle',
    sessionKey: 'main',
    interactive: true,
    detail: { workspace: cachedActWs, items: [] },
    snapshot: { sessions: [] },
    turnsBySession: { main: { turnOrder: [], turns: {} } },
    executions: [],
    queuedPrompts: [],
  };

  // F-01: response with version field and omitted activating resets activating=false everywhere.
  const settledNoActField = {
    workspace_id: 'WS-MERGE-1',
    name: 'Merge Test',
    status: 'IDLE',
    version: 3,
    priority: 'P2',
    common_goal: 'test',
    assigned_node_id: 'node-1',
    process_data_store: { enabled: false },
    active_data_dir: null,
  };
  app.applyFetchedConsoleState('WS-MERGE-1', { workspace: settledNoActField, items: [] }, null);
  assert.equal(app.state.allWorkspaces[0].activating, false);
  assert.equal(app.state.workspaces[0].activating, false);
  assert.equal(app.state.liveConsole.detail.workspace.activating, false);

  // Also test direct syncWorkspaceRecordImmutably when cached activating=true.
  app.state.allWorkspaces = [cachedActWs];
  app.state.workspaces = [cachedActWs];
  app.syncWorkspaceRecordImmutably(settledNoActField);
  assert.equal(app.state.allWorkspaces[0].activating, false);
  assert.equal(app.state.workspaces[0].activating, false);

  // F-04: initializing locks PTY quick launch, launchOnDemandPtyShell, enqueueComposerInput, and row menu START.
  const initIdleWs = {
    workspace_id: 'WS-LOCK-1',
    name: 'Lock Test',
    status: 'IDLE',
    version: 4,
    priority: 'P2',
    common_goal: 'lock',
    assigned_node_id: 'node-1',
    process_data_store: { enabled: true },
    active_data_dir: null,
    activating: true,
  };
  const settledIdleWs = { ...initIdleWs, active_data_dir: '/data/WS-LOCK-1', activating: false };
  const initActiveWs = { ...initIdleWs, status: 'ACTIVE' };

  app.state.allWorkspaces = [initIdleWs];
  app.state.workspaces = [initIdleWs];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-LOCK-1',
    wsStatus: 'IDLE',
    channel: 'pty',
    interactive: true,
    detail: { workspace: initIdleWs, items: [] },
    snapshot: { sessions: [] },
  };
  app.renderWorkspaceConsoleControls();
  const quickBtn = domById.get('wc-pty-quick-launch-btn');
  assert.equal(quickBtn.classList.contains('hidden'), false);
  assert.equal(quickBtn.disabled, true);
  assert.equal(quickBtn.textContent, '初始化中...');

  // Settled IDLE re-enables quick launch button.
  app.state.allWorkspaces = [settledIdleWs];
  app.state.liveConsole.detail = { workspace: settledIdleWs, items: [] };
  app.renderWorkspaceConsoleControls();
  assert.equal(quickBtn.disabled, false);
  assert.equal(quickBtn.textContent, '启动终端');

  // Re-enter initializing and test launchOnDemandPtyShell & enqueueComposerInput guards.
  app.state.allWorkspaces = [initIdleWs];
  app.state.liveConsole.detail = { workspace: initIdleWs, items: [] };
  await app.launchOnDemandPtyShell('bash');
  assert.equal(createTaskCalls, 0);
  assert.equal(createItemCalls, 0);
  assert.equal(actionCalls, 0);
  assert.ok(toasts.some(t => String(t).includes('初始化中')));

  toasts.length = 0;
  app.state.liveConsole.channel = 'acp';
  domById.get('wc-composer-input').value = 'should not enqueue';
  await app.enqueueComposerInput();
  assert.equal(submitTurnCalls, 0);
  assert.ok(toasts.some(t => String(t).includes('初始化中')));

  // Row menu START disabled while initializing IDLE, enabled once settled, and PAUSE stays enabled when ACTIVE.
  const initIdleMenu = app.buildWsRowMenuHtml(initIdleWs);
  assert.ok(initIdleMenu.includes('data-act="START"'));
  assert.ok(initIdleMenu.includes('disabled'));
  assert.ok(initIdleMenu.includes('初始化中...'));

  const settledIdleMenu = app.buildWsRowMenuHtml(settledIdleWs);
  assert.ok(settledIdleMenu.includes('data-act="START"'));
  assert.ok(settledIdleMenu.includes('启动运行'));
  assert.equal(settledIdleMenu.includes('初始化中...'), false);

  const initActiveMenu = app.buildWsRowMenuHtml(initActiveWs);
  assert.ok(initActiveMenu.includes('data-act="PAUSE"'));
  assert.ok(initActiveMenu.includes('暂停工作区'));
});

test('B3: initializing workspace suppresses console SSE, shows 初始化中 pill, and refreshData respects 5-attempt reconnect circuit breaker', async () => {
  let ticketCalls = 0;
  let eventSourceCalls = 0;
  const { app, domById } = createConsoleUxHarness({
    issueStreamTicket: async () => {
      ticketCalls += 1;
      return { ticket: `t-${ticketCalls}` };
    },
    buildStreamUrl: (wsId, ticket) => `http://test.local/api/v1/workspaces/${wsId}/stream?ticket=${ticket}`,
    getWorkspaceDetail: async () => ({
      workspace: app.state.allWorkspaces[0],
      items: [],
      tasks: [],
    }),
    getWorkspaceRuntime: async wsId => ({
      workspace_id: wsId,
      node_id: 'node-init-1',
      workspace_status: app.state.allWorkspaces[0]?.status || 'IDLE',
      epoch: 1,
      sessions: [],
    }),
  });
  // Install a lightweight EventSource stub on the harness window/global via connectConsoleSse test path.
  const origEventSource = globalThis.EventSource;
  globalThis.EventSource = class FakeEventSource {
    constructor(url) {
      eventSourceCalls += 1;
      this.url = url;
    }
    addEventListener() {}
    close() {}
  };
  try {
    const initWs = {
      workspace_id: 'WS-INIT-SSE',
      name: 'Init SSE',
      status: 'IDLE',
      assigned_node_id: 'node-init-1',
      current_epoch: 1,
      activating: true,
      process_data_store: { enabled: false },
      active_data_dir: null,
      version: 2,
    };
    app.state.activeTab = 'workspace-console';
    app.state.allWorkspaces = [initWs];
    app.state.workspaces = [initWs];
    Object.assign(app.state.liveConsole, {
      open: true,
      _opening: false,
      wsId: 'WS-INIT-SSE',
      wsStatus: 'IDLE',
      epoch: 1,
      interactive: true,
      sse: null,
      _sseConnecting: false,
      reconnectTimer: null,
      reconnectAttempts: 3,
      detail: { workspace: initWs, items: [], tasks: [] },
      snapshot: { node_id: 'node-init-1', workspace_status: 'IDLE', epoch: 1, sessions: [] },
    });

    // 1. While activating === true, SSE must NOT be opened and badge shows 初始化中.
    app.syncLiveConsoleInteractiveState();
    assert.equal(app.state.liveConsole.interactive, false);
    assert.equal(app.state.liveConsole.ssePhase, 'connecting');
    assert.equal(app.state.liveConsole.sseLabel, '节点初始化中...');
    app.renderWorkspaceConsoleHostAndSsePill();
    assert.ok(domById.get('wc-hosting-badge').innerHTML.includes('初始化中...'));
    await app.connectConsoleSse();
    assert.equal(ticketCalls, 0);
    assert.equal(eventSourceCalls, 0);
    app.scheduleConsoleReconnect('WS-INIT-SSE', '流连接中断');
    assert.equal(app.state.liveConsole.reconnectAttempts, 3);

    // 2. When activating transitions true -> false, render() flips interactive=true, resets attempts, and auto-connects.
    const readyWs = { ...initWs, activating: false, version: 3 };
    app.state.allWorkspaces = [readyWs];
    app.state.workspaces = [readyWs];
    app.state.liveConsole.detail = { workspace: readyWs, items: [], tasks: [] };
    app.render();
    // Flush microtask inside async connectConsoleSse triggered by render().
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(app.state.liveConsole.interactive, true);
    assert.equal(app.state.liveConsole.reconnectAttempts, 0);
    assert.equal(ticketCalls, 1);

    // 3. After 5 failed reconnect attempts, render() must NOT reset attempts or auto-reconnect;
    // explicit manual connectConsoleSse() MUST still reset and reconnect.
    app.state.liveConsole.sse = null;
    app.state.liveConsole._sseConnecting = false;
    app.state.liveConsole.reconnectTimer = null;
    app.state.liveConsole.reconnectAttempts = 5;
    app.render();
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(ticketCalls, 1);
    assert.equal(app.state.liveConsole.reconnectAttempts, 5);

    await app.connectConsoleSse();
    assert.equal(app.state.liveConsole.reconnectAttempts, 0);
    assert.equal(ticketCalls, 2);
  } finally {
    globalThis.EventSource = origEventSource;
  }
});

test('F-03: initializing hides contradictory reactivation banner, openLiveConsole syncs activating, and submitAcpWorkspaceTurn suppresses SSE', async () => {
  let ticketCalls = 0;
  let remoteDetail = null;
  let remoteRuntime = null;
  const { app, domById } = createConsoleUxHarness({
    getNodes: async () => [
      {
        node: {
          node_id: 'node-f03',
          admin_status: 'ONLINE',
          health_status: 'HEALTHY',
          endpoint: 'tunnel://node-f03',
        },
      },
    ],
    getWorkspaceDetail: async () => remoteDetail,
    getWorkspaceRuntime: async () => remoteRuntime,
    getWorkspaceResources: async () => ({
      resources: [],
      resource_bundle_digest: 'd1',
      node_synced_resource_digest: 'd1',
    }),
    getWorkspaceSessionHistory: async wsId => ({
      workspace_id: wsId,
      session_key: 'main',
      events: [],
    }),
    getWorkspaceQueuedTurns: async () => ({ queued_turns: [] }),
    issueStreamTicket: async () => {
      ticketCalls += 1;
      return { ticket: `f03-t-${ticketCalls}`, expires_in_secs: 30 };
    },
    buildStreamUrl: (wsId, ticket) =>
      `http://test.local/api/v1/workspaces/${wsId}/stream?ticket=${ticket}`,
    submitWorkspaceTurn: async () => ({
      epoch: 1,
      item_id: 'ITM-F03-1',
      queued_turns: [],
    }),
  });
  // 1. ACTIVE + activating === true hides contradictory "发送指令重新激活" banner while pill shows 初始化中.
  const activeInitWs = {
    workspace_id: 'WS-F03',
    name: 'F03 Test',
    status: 'ACTIVE',
    assigned_node_id: 'node-f03',
    current_epoch: 1,
    activating: true,
    process_data_store: { enabled: false },
    active_data_dir: null,
    version: 2,
  };
  app.state.activeTab = 'workspace-console';
  app.state.allWorkspaces = [activeInitWs];
  app.state.workspaces = [activeInitWs];
  Object.assign(app.state.liveConsole, {
    open: true,
    _opening: false,
    wsId: 'WS-F03',
    wsStatus: 'ACTIVE',
    epoch: 1,
    channel: 'acp',
    interactive: true,
    sse: null,
    _sseConnecting: false,
    detail: { workspace: activeInitWs, items: [], tasks: [] },
    snapshot: { node_id: 'node-f03', workspace_status: 'ACTIVE', epoch: 1, sessions: [] },
  });
  app.syncLiveConsoleInteractiveState();
  app.renderConsoleBanner();
  app.renderWorkspaceConsoleHostAndSsePill();
  const banner = domById.get('wc-truncation-banner');
  assert.ok(banner.classList.contains('hidden'));
  assert.equal(banner.textContent, '');
  assert.ok(domById.get('wc-hosting-badge').innerHTML.includes('初始化中...'));

  // 2a. openLiveConsole syncs fresh activating=true over stale state.allWorkspaces (activating=false) and suppresses SSE.
  const staleReadyWs = { ...activeInitWs, activating: false, version: 1 };
  app.state.allWorkspaces = [staleReadyWs];
  app.state.workspaces = [staleReadyWs];
  remoteDetail = {
    workspace: { ...activeInitWs, version: 2 },
    items: [],
    tasks: [],
    queued_turns: [],
  };
  remoteRuntime = {
    workspace_id: 'WS-F03',
    node_id: 'node-f03',
    workspace_status: 'ACTIVE',
    epoch: 1,
    sessions: [],
    recent_output_tail: [],
  };
  await app.openLiveConsole('WS-F03');
  assert.equal(app.state.allWorkspaces[0].activating, true);
  assert.equal(app.state.liveConsole.interactive, false);
  assert.equal(ticketCalls, 0);
  assert.equal(app.state.liveConsole.sse, null);

  // 2b. openLiveConsole with omitted activating (and version present) clears stale activating=true and connects SSE.
  const omittedActivatingWs = {
    workspace_id: 'WS-F03',
    name: 'F03 Test',
    status: 'ACTIVE',
    assigned_node_id: 'node-f03',
    current_epoch: 1,
    process_data_store: { enabled: false },
    active_data_dir: null,
    version: 3,
  };
  remoteDetail = { workspace: omittedActivatingWs, items: [], tasks: [], queued_turns: [] };
  await app.openLiveConsole('WS-F03');
  assert.equal(app.state.allWorkspaces[0].activating, false);
  assert.equal(app.state.liveConsole.interactive, true);
  assert.equal(ticketCalls, 1);
  assert.ok(app.state.liveConsole.sse !== null);

  // 3. Submit turn path whose post-turn detail reports activating=true re-syncs interactive=false and suppresses SSE.
  app.state.liveConsole.sse = null;
  app.state.liveConsole._sseConnecting = false;
  app.state.liveConsole._opening = false;
  app.state.liveConsole.wsStatus = 'IDLE';
  app.state.allWorkspaces = [{ ...activeInitWs, status: 'IDLE', activating: false, version: 4 }];
  app.state.workspaces = [{ ...activeInitWs, status: 'IDLE', activating: false, version: 4 }];
  app.state.liveConsole.detail = {
    workspace: app.state.allWorkspaces[0],
    items: [],
    tasks: [],
  };
  remoteDetail = {
    workspace: { ...activeInitWs, status: 'ACTIVE', activating: true, version: 5 },
    items: [],
    tasks: [],
    queued_turns: [],
  };
  await app.submitAcpWorkspaceTurn('hello while activating');
  assert.equal(app.state.allWorkspaces[0].activating, true);
  assert.equal(app.state.liveConsole.interactive, false);
  assert.equal(ticketCalls, 1);
  assert.equal(app.state.liveConsole.sse, null);
  assert.ok(domById.get('wc-truncation-banner').classList.contains('hidden'));
});

test('TaskFlowApiClient sends before_cursor/context query params and console preserves restarted same-seq events in chronological order', async () => {
  const { TaskFlowApiClient } = await import('../src/api.js');
  const seenUrls = [];
  const origFetch = globalThis.fetch;
  globalThis.fetch = async url => {
    seenUrls.push(String(url));
    return {
      ok: true,
      status: 200,
      headers: { get: () => 'application/json' },
      text: async () => '{}',
      json: async () => ({}),
    };
  };
  try {
    const client = new TaskFlowApiClient('http://localhost:19080');
    await client.getWorkspaceSessionHistory('WS-1', 'main', {
      coalesceChunks: true,
      maxTurns: 20,
      beforeSeq: 3,
      beforeCursor: 'v1|live|000000000000000a|2026-12-28T08:00:00Z|3',
      compactTools: true,
    });
    await client.getWorkspaceContext('WS-1', null, { includeOutcomes: false });
    await client.getWorkspaceContext('WS-1', 'README.md', { outcomesLimit: 50 });
  } finally {
    globalThis.fetch = origFetch;
  }
  assert.ok(seenUrls[0].includes('before_cursor=v1%7Clive%7C000000000000000a%7C'));
  assert.ok(!seenUrls[0].includes('before_seq='), 'before_cursor must supersede before_seq');
  assert.ok(seenUrls[1].includes('include_outcomes=false'));
  assert.ok(seenUrls[2].includes('file=README.md') && seenUrls[2].includes('outcomes_limit=50'));

  // Verify loadSessionHistoryIntoConsole uses beforeCursor and keeps pre-restart & post-restart seq=3 events in timestamp order.
  const calls = [];
  const appSrc = await import('node:fs').then(fs =>
    fs.readFileSync(new URL('../src/app.js', import.meta.url), 'utf8')
  );
  assert.ok(appSrc.includes('beforeCursor: beforeCursor ? null : beforeSeq') || appSrc.includes('beforeCursor,'));
  assert.ok(appSrc.includes('s:${seq}:${ev?.timestamp || \'\'}:'));
  const { app } = createConsoleUxHarness({
    getWorkspaceSessionHistory: async (wsId, sk, opts) => {
      calls.push({ wsId, sk, opts });
      if (opts?.beforeCursor) {
        return {
          events: [
            {
              seq: 3,
              turn_index: 1,
              kind: 'USER_PROMPT',
              timestamp: '2026-12-28T06:00:00Z',
              payload: { prompt: 'older turn' },
            },
          ],
          has_more: false,
          oldest_seq: 3,
          oldest_cursor: 'v1|live|0000000000000001|2026-12-28T06:00:00Z|3',
        };
      }
      return {
        events: [
          {
            seq: 3,
            turn_index: 2,
            kind: 'USER_PROMPT',
            timestamp: '2026-12-28T08:00:00Z',
            payload: { prompt: 'newer restarted turn' },
          },
        ],
        has_more: true,
        oldest_seq: 3,
        oldest_cursor: 'v1|live|0000000000000002|2026-12-28T08:00:00Z|3',
      };
    },
  });
  app.state.liveConsole.open = true;
  app.state.liveConsole.wsId = 'WS-WRAP';
  app.state.liveConsole.sessionKey = 'main';
  await app.loadSessionHistoryIntoConsole('WS-WRAP', 'main');
  const b = app.state.liveConsole.turnsBySession.main;
  assert.equal(b.historyOldestCursor, 'v1|live|0000000000000002|2026-12-28T08:00:00Z|3');
  assert.equal(b.historyHasMore, true);

  await app.loadSessionHistoryIntoConsole('WS-WRAP', 'main', {
    beforeCursor: b.historyOldestCursor,
  });
  assert.equal(calls.length, 2);
  assert.equal(calls[1].opts.beforeCursor, 'v1|live|0000000000000002|2026-12-28T08:00:00Z|3');
  assert.equal(b.events.length, 2, 'must not deduplicate distinct pre/post-restart seq=3 events');
  assert.equal(b.events[0].timestamp, '2026-12-28T06:00:00Z');
  assert.equal(b.events[1].timestamp, '2026-12-28T08:00:00Z');
  assert.equal(b.historyHasMore, false);
});
