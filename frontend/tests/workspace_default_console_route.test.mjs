import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const appSrc = fs.readFileSync(path.join(frontendDir, 'src/app.js'), 'utf8');
const draftsSrc = fs.readFileSync(path.join(frontendDir, 'src/drafts.js'), 'utf8');
const apiSrc = fs.readFileSync(path.join(frontendDir, 'src/api.js'), 'utf8');
const indexHtml = fs.readFileSync(path.join(frontendDir, 'index.html'), 'utf8');

function extractRange(src, startMarker, endMarker) {
  const s = src.indexOf(startMarker);
  assert.ok(s >= 0, `missing start marker: ${startMarker}`);
  const e = src.indexOf(endMarker, s);
  assert.ok(e > s, `missing end marker: ${endMarker}`);
  return src.slice(s, e);
}

function makeEl(id, extra = {}) {
  const cls = new Set();
  return {
    id,
    value: '',
    textContent: '',
    innerHTML: '',
    dataset: {},
    disabled: false,
    scrollTop: 0,
    style: {},
    classList: {
      add: (...cs) => cs.forEach(c => cls.add(c)),
      remove: (...cs) => cs.forEach(c => cls.delete(c)),
      toggle: (c, force) => {
        if (force === undefined) {
          if (cls.has(c)) cls.delete(c);
          else cls.add(c);
        } else if (force) {
          cls.add(c);
        } else {
          cls.delete(c);
        }
      },
      contains: c => cls.has(c),
    },
    setAttribute() {},
    getAttribute() {
      return null;
    },
    addEventListener() {},
    querySelector() {
      return null;
    },
    querySelectorAll() {
      return [];
    },
    closest() {
      return null;
    },
    ...extra,
  };
}

function createRouteHarness({ initialHash = '', detailImpl = null, discardConfirmImpl = null } = {}) {
  const calls = [];
  const toasts = [];
  const els = new Map();
  for (const id of [
    'filter-q',
    'filter-status',
    'filter-priority',
    'filter-node',
    'filter-group',
    'wc-primary-viewport',
    'wc-new-session-box',
  ]) {
    els.set(id, makeEl(id, { value: id === 'filter-q' ? '' : 'all' }));
  }

  const win = {
    location: { hash: initialHash },
    scrollTo() {},
    history: {
      replaceState(_s, _t, nextHash) {
        win.location.hash = nextHash;
      },
    },
  };
  const doc = {
    getElementById: id => els.get(id) || null,
    querySelectorAll: () => [],
    addEventListener() {},
  };

  const syncHashSrc = extractRange(appSrc, 'function syncHash() {', 'function setConsoleMenuOpen(');
  const openConsoleSrc = extractRange(
    appSrc,
    'async function openLiveConsole(wsId, opts = {}) {',
    'function closeLiveConsole('
  );
  const closeConsoleSrc = extractRange(
    appSrc,
    'function closeLiveConsole(',
    'async function sendConsoleCommand('
  );

  const state = {
    activeTab: 'overview',
    _applyingRoute: false,
    topoSubView: 'nodes',
    resourcesSubTab: 'assets',
    workspaceViewMode: 'table',
    nodes: [],
    nodesLoaded: true,
    allWorkspaces: [
      {
        workspace_id: 'WS-1',
        name: 'Alpha',
        status: 'ACTIVE',
        current_epoch: 1,
        context_revision: 1,
        assigned_node_id: 'node-1',
      },
    ],
    workspaces: [
      {
        workspace_id: 'WS-1',
        name: 'Alpha',
        status: 'ACTIVE',
        current_epoch: 1,
        context_revision: 1,
        assigned_node_id: 'node-1',
      },
    ],
    wsResourcesById: {},
    wsGovernanceById: {},
    liveConsole: {
      open: false,
      wsId: null,
      channel: 'idle',
      sessionKey: 'main',
      _opening: false,
      _pendingFocusTarget: null,
      _focusHashMeta: null,
    },
  };

  const feState = { wsId: null, scope: 'workspace', selectedPath: '' };
  const sandbox = {
    state,
    feState,
    window: win,
    document: doc,
    URLSearchParams,
    Date,
    Number,
    String,
    Array,
    Object,
    Boolean,
    Promise,
    setTimeout: () => 0,
    clearTimeout() {},
    requestAnimationFrame: () => 0,
    cancelAnimationFrame() {},
    _subSessionDetailRefreshTimer: null,
    _consoleRenderTimerId: 0,
    _consoleRenderRafId: 0,
    api: {
      getWorkspaceDetail: async (wsId, opts) => {
        calls.push(['api:detail', wsId, opts]);
        if (detailImpl) return detailImpl(wsId, opts);
        return {
          workspace: {
            workspace_id: wsId,
            name: 'Alpha',
            status: 'ACTIVE',
            current_epoch: 1,
            context_revision: 1,
            version: 1,
            assigned_node_id: 'node-1',
          },
          items: [],
          queued_turns: [],
        };
      },
      getWorkspaceRuntime: async () => ({
        workspace_status: 'ACTIVE',
        epoch: 1,
        driver_mode: 'ACP_AGENT',
        recent_output_tail: [],
        latest_output_seq: 0,
        oldest_buffered_seq: 0,
        sessions: [],
      }),
      getWorkspaceResources: async () => null,
      getWorkspaceSessionHistory: async () => ({ events: [] }),
      getNodes: async () => [],
    },
    toast: (msg, isErr) => toasts.push({ msg: String(msg), isErr: Boolean(isErr) }),
    switchTab: (tab, opts) => {
      calls.push(['switchTab', tab, opts?.updateHash]);
      state.activeTab = tab;
      if (opts?.updateHash !== false) sandbox.syncHash();
    },
    setTopoSubView: sub => calls.push(['setTopoSubView', sub]),
    setResourcesSubTab: sub => calls.push(['setResourcesSubTab', sub]),
    setWorkspaceViewMode: mode => {
      state.workspaceViewMode = mode;
      calls.push(['setWorkspaceViewMode', mode]);
    },
    renderWorkspaces: () => calls.push(['renderWorkspaces']),
    openWorkspaceFilesView: async (wsId, opts) => calls.push(['openWorkspaceFilesView', wsId, opts]),
    feEffectiveRepoId: () => '',
    feConfirmDiscardIfDirty: discardConfirmImpl ? discardConfirmImpl : fn => fn(),
    closeAllWorkspaceSwitchers() {},
    setWorkspaceConsoleGitPopoverOpen() {},
    teardownWorkspaceFilesView() {},
    cancelPendingAcpSubmit() {},
    clearConsolePendingAttachments() {},
    clearConsoleDetailDelayTimer() {},
    closeWsDetail() {},
    closeContextDrawer() {},
    closeHostDrawer() {},
    disconnectConsoleSse() {},
    stopAcpStatusTicker() {},
    clearConsolePostTurnTransition() {},
    getDefaultClusterAcpProfileId: () => 'agy',
    getMergedQueuedPromptsForWs: () => [],
    computeWorkspaceSyncStateSig: () => '',
    computeConsoleWorkspaceSyncSig: () => '',
    syncConsoleImmersiveChrome() {},
    closeMobileSidebar() {},
    setSseBadge() {},
    renderConsoleOutput() {},
    renderConsoleInteraction() {},
    renderConsoleReviewBarrierBar() {},
    renderConsoleQueuedItemsBar() {},
    renderConsolePromptQueueBar() {},
    callGovApi: async () => null,
    syncWorkspaceResourceDigestsInState() {},
    syncWorkspaceRecordImmutably() {},
    reconcileConsoleDetailItemsWithSnapshot() {},
    syncConsoleQueuedTurnsFromServer() {},
    refreshConsoleQueuedTurnsAsync: async () => {},
    isAutoReviewItem: () => false,
    isReviewSubsessionKey: () => false,
    ensureSessionBucket() {},
    normalizeQueuedPromptItem: q => ({ sessionKey: 'main', ...q }),
    mergeConsoleOutputTail() {},
    loadSessionHistoryIntoConsole: async () => ({ events: [] }),
    ingestSessionUpdate() {},
    reconcileActiveAcpRuntimeState() {},
    getActiveConsolePtyItem: () => null,
    getConsoleActiveOrUnresolvedReviewCycles: () => [],
    hydrateActiveReviewSessionsForConsole() {},
    syncLiveConsoleInteractiveState() {},
    fetchWorkspaceAcpProfileOptionsAsync: async () => {},
    applyConsolePendingFocusTarget() {},
    connectConsoleSse: async () => {},
  };

  vm.runInNewContext(`${syncHashSrc}\n${openConsoleSrc}\n${closeConsoleSrc}`, sandbox);
  return { sandbox, state, feState, win, els, calls, toasts };
}

test('default workspace links in list/search/kanban, overview, topology, migrations, refs, SI, and import route to console while preserving explicit actions', () => {
  // List row & kanban card title default to open-console, while explicit open-files & open-detail remain.
  const tbodyBlock = extractRange(appSrc, "const tbody = document.getElementById('workspaces-tbody');", "const kanban = document.getElementById('workspaces-kanban-wrap');");
  assert.ok(tbodyBlock.includes('data-action="open-console" data-id="${esc(w.workspace_id)}"'));
  assert.ok(tbodyBlock.includes('title="点击进入工作区控制台"'));
  assert.ok(!tbodyBlock.includes('title="点击打开文件浏览"'));

  const kanbanBlock = extractRange(appSrc, "const kanban = document.getElementById('workspaces-kanban-wrap');", 'async function openWsDetail(wsId) {');
  assert.ok(kanbanBlock.includes('data-action="open-console" data-id="${esc(w.workspace_id)}" class="${cardSm.titleCls}'));
  assert.ok(!kanbanBlock.includes('title="点击打开文件浏览"'));
  assert.ok(kanbanBlock.includes('data-action="open-files"'));
  assert.ok(kanbanBlock.includes('data-action="open-detail"'));

  // Explicit row menu and action bar keep open-files and open-detail.
  const actionsBlock = extractRange(appSrc, 'function resolvePrimaryWsAction(w) {', 'function closeWsRowMenu() {');
  assert.ok(actionsBlock.includes('data-action="open-files"'));
  assert.ok(actionsBlock.includes('data-action="open-detail"'));
  const menuBlock = extractRange(appSrc, 'function buildWsRowMenuHtml(w) {', 'function openWsRowMenu(wsId, anchorBtn) {');
  assert.ok(menuBlock.includes('data-action="open-files"'));
  assert.ok(menuBlock.includes('data-action="open-detail"'));
  assert.ok(menuBlock.includes('data-action="open-console"'));

  // Overview alerts: workspace labels jump to console; explicit 排查/迁出 actions preserved.
  const alertsBlock = extractRange(appSrc, "const alertsEl = document.getElementById('overview-alerts');", 'renderTopology');
  assert.ok(alertsBlock.includes('data-action="open-console" data-id="${esc(w.workspace_id)}" class="truncate text-left hover:underline"'));
  assert.ok(alertsBlock.includes('data-action="open-detail" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-rose-600 text-white">排查</button>'));
  assert.ok(alertsBlock.includes('data-action="open-migrate" data-id="${esc(w.workspace_id)}" class="px-2 py-0.5 rounded bg-amber-600 text-white shrink-0">迁出</button>'));

  // Topology pending pool & hosted rows: ID/name jump to console; explicit 派发/文件/编排/迁移 preserved.
  const topoBlock = extractRange(appSrc, 'function renderTopology() {', 'function renderHostDrawer(nodeId) {');
  assert.ok(topoBlock.includes('data-action="open-console" data-id="${esc(w.workspace_id)}" class="badge-mono font-bold text-amber-800 hover:underline text-left"'));
  assert.ok(topoBlock.includes('data-action="open-console" data-id="${esc(w.workspace_id)}" class="truncate pr-2 text-left hover:underline"'));
  assert.ok(topoBlock.includes('data-action="open-migrate"'));
  assert.ok(topoBlock.includes('data-action="open-files"'));
  assert.ok(topoBlock.includes('data-action="open-detail"'));

  // Migrations table ID link jumps to console; explicit data-files button preserved.
  assert.ok(appSrc.includes('data-action="open-console" data-id="${esc(m.workspace_id)}" class="badge-mono font-semibold text-indigo-700 hover:underline" title="点击进入工作区控制台"'));
  assert.ok(appSrc.includes('data-action="open-ws-data-files"'));

  // Resource refs drawer opens console; non-workspace refs untouched.
  const rrefHandler = extractRange(appSrc, "document.getElementById('resource-refs-drawer')?.addEventListener('click'", "document.getElementById('cw-open-res-bind-btn')");
  assert.ok(rrefHandler.includes('if (wsId) await openLiveConsole(wsId);'));
  assert.ok(!rrefHandler.includes('openWsDetail(wsId)'));
  assert.ok(appSrc.includes("const btnLabel = isWs ? '进入控制台' : isTriage ? '整理引擎设置' : '查看资产';"));

  // Self-inspection affected workspace chips jump to console; quick-nav ws-detail preserved.
  assert.ok(appSrc.includes('data-si-action="open-ws-console" data-si-ws-id="${esc(w)}"'));
  assert.ok(appSrc.includes("if (action === 'open-ws-console') {"));
  assert.ok(appSrc.includes("} else if (navKind === 'ws-detail' && targetWsId) {"));

  // Workspace import result button jumps to console.
  assert.ok(appSrc.includes('id="ws-imp-open-result-btn" data-ws-id="${esc(ws.workspace_id)}" class="px-3.5 py-1.5 rounded-lg bg-indigo-600 hover:bg-indigo-700 text-white font-semibold">进入工作区控制台</button>'));
  const impHandler = extractRange(appSrc, "document.getElementById('ws-import-modal')?.addEventListener('click'", 'function getMemberHubManagedLink(');
  assert.ok(impHandler.includes('if (wsId) await openLiveConsole(wsId);'));
});

test('applyHashRoute defaults #/workspaces/{wsId} to console, preserves explicit subroutes, and falls back safely on invalid routes', async () => {
  // 1. Default #/workspaces/WS-1 -> console + canonical #/workspaces/WS-1/console
  {
    const h = createRouteHarness({ initialHash: '#/workspaces/WS-1' });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.wsId, 'WS-1');
    assert.equal(h.win.location.hash, '#/workspaces/WS-1/console');
  }

  // 2. Default #/workspaces/WS-1?session=sub-2&turn=9 -> forwards sessionKey & focusTarget
  {
    const h = createRouteHarness({ initialHash: '#/workspaces/WS-1?session=sub-2&turn=9' });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.sessionKey, 'sub-2');
    assert.equal(h.state.liveConsole._pendingFocusTarget?.turnIndex, 9);
    assert.equal(h.win.location.hash, '#/workspaces/WS-1/console?session=sub-2&turn=9');
  }

  // 3. Explicit #/workspaces/WS-1/console
  {
    const h = createRouteHarness({ initialHash: '#/workspaces/WS-1/console' });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.wsId, 'WS-1');
  }

  // 4. Explicit #/workspaces/WS-1/files?scope=data&path=Cargo.toml stays Files view
  {
    const h = createRouteHarness({ initialHash: '#/workspaces/WS-1/files?scope=data&path=Cargo.toml' });
    await h.sandbox.applyHashRoute();
    const call = h.calls.find(c => c[0] === 'openWorkspaceFilesView');
    assert.ok(call);
    assert.equal(call[1], 'WS-1');
    assert.equal(call[2].scope, 'data');
    assert.equal(call[2].path, 'Cargo.toml');
  }

  // 5. #/workspaces?q=foo&status=ACTIVE stays list view with filters
  {
    const h = createRouteHarness({ initialHash: '#/workspaces?q=foo&status=ACTIVE' });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.els.get('filter-q').value, 'foo');
    assert.equal(h.els.get('filter-status').value, 'ACTIVE');
  }

  // 6. Malformed / blank / dot / colon / oversize / extra-segment sub-routes fall back cleanly to #/workspaces
  for (const badHash of [
    '#/workspaces/%20%20',
    '#/workspaces/%E0%A4%A',
    '#/workspaces/.',
    '#/workspaces/..',
    '#/workspaces/bad:id',
    `#/workspaces/${'x'.repeat(129)}`,
    '#/workspaces/WS-1/%E0%A4%A',
    '#/workspaces/WS-1/console/extra',
    '#/workspaces/WS-1/files/extra',
    '#/workspaces/WS-1/unknown',
  ]) {
    const h = createRouteHarness({ initialHash: badHash });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.activeTab, 'workspaces', badHash);
    assert.equal(h.win.location.hash, '#/workspaces', badHash);
    assert.ok(h.toasts.some(t => t.isErr), `expected warning toast for ${badHash}`);
  }
});

test('openLiveConsole handles invalid ids, 404, 403, 401, and transient 500 with real closeLiveConsole and preserves deep-link/auth semantics', async () => {
  // Invalid / traversal / blank IDs make zero API calls, respect updateHash:false, and fall back to workspaces once.
  for (const badId of ['', '   ', '.', '../bad', 'a/b', 'bad:id', 'x'.repeat(129)]) {
    const h = createRouteHarness({ initialHash: '#/workspaces/orig' });
    const res = await h.sandbox.openLiveConsole(badId, { updateHash: false });
    assert.equal(res, 'fallback');
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.win.location.hash, '#/workspaces/orig');
    assert.equal(h.calls.filter(c => c[0] === 'switchTab' && c[1] === 'workspaces').length, 1);
    assert.equal(h.calls.filter(c => c[0] === 'api:detail').length, 0);
    assert.ok(h.toasts.some(t => t.isErr));
  }

  // 404 ERR_NOT_FOUND via applyHashRoute -> closes console, falls back to #/workspaces with missing-workspace toast.
  {
    const h = createRouteHarness({
      initialHash: '#/workspaces/WS-MISSING',
      detailImpl: async () => {
        const err = new Error('[ERR_NOT_FOUND] workspace not found');
        err.status = 404;
        err.body = { code: 'ERR_NOT_FOUND' };
        throw err;
      },
    });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.liveConsole.open, false);
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.win.location.hash, '#/workspaces');
    assert.equal(h.calls.filter(c => c[0] === 'switchTab' && c[1] === 'workspaces').length, 1);
    assert.ok(h.toasts.some(t => t.isErr && t.msg.includes('不存在或已删除')));
  }

  // 403 Forbidden with updateHash:false -> single switchTab, preserves original hash & permission error.
  {
    const h = createRouteHarness({
      initialHash: '#/workspaces/WS-FORBIDDEN/console',
      detailImpl: async () => {
        const err = new Error('forbidden workspace access');
        err.status = 403;
        throw err;
      },
    });
    const res = await h.sandbox.openLiveConsole('WS-FORBIDDEN', { updateHash: false });
    assert.equal(res, 'fallback');
    assert.equal(h.state.liveConsole.open, false);
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.win.location.hash, '#/workspaces/WS-FORBIDDEN/console');
    assert.equal(h.calls.filter(c => c[0] === 'switchTab' && c[1] === 'workspaces').length, 1);
    assert.ok(h.toasts.some(t => t.isErr && t.msg.includes('forbidden')));
    assert.ok(!h.toasts.some(t => t.msg.includes('不存在或已删除')));
  }

  // [F-01] 401 Unauthorized via applyHashRoute -> closes console to workspaces tab WITHOUT overwriting deep-link hash.
  for (const deepHash of ['#/workspaces/WS-UNAUTH', '#/workspaces/WS-UNAUTH/console']) {
    const h = createRouteHarness({
      initialHash: deepHash,
      detailImpl: async () => {
        const err = new Error('unauthorized');
        err.status = 401;
        throw err;
      },
    });
    await h.sandbox.applyHashRoute();
    assert.equal(h.state.liveConsole.open, false);
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.win.location.hash, deepHash);
    assert.ok(!h.toasts.some(t => t.msg.includes('不存在或已删除')));
  }

  // [F-01] DOM click event passed to closeLiveConsole (wc-back-btn) still switches to workspaces and updates hash.
  {
    const h = createRouteHarness({ initialHash: '#/workspaces/WS-1/console' });
    h.state.liveConsole.open = true;
    h.state.liveConsole.wsId = 'WS-1';
    h.state.activeTab = 'workspace-console';
    h.sandbox.closeLiveConsole({ preventDefault() {} });
    assert.equal(h.state.liveConsole.open, false);
    assert.equal(h.state.activeTab, 'workspaces');
    assert.equal(h.win.location.hash, '#/workspaces');
  }

  // 500 transient error -> stays on workspace-console (degraded behavior preserved).
  {
    const h = createRouteHarness({
      detailImpl: async () => {
        const err = new Error('internal error');
        err.status = 500;
        throw err;
      },
    });
    const res = await h.sandbox.openLiveConsole('WS-500');
    assert.equal(res, 'ok');
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.open, true);
    assert.ok(!h.toasts.some(t => t.msg.includes('不存在或已删除')));
  }
});

test('[F-02] applyHashRoute guards concurrent hashchange races and async workspace-files dirty discard confirm', async () => {
  // 1. Concurrent route race: slow first request must not clear _applyingRoute or overwrite newer route hash.
  {
    let resolveSlow;
    const h = createRouteHarness({
      initialHash: '#/workspaces/WS-SLOW',
      detailImpl: wsId => {
        if (wsId === 'WS-SLOW') {
          return new Promise(resolve => {
            resolveSlow = resolve;
          });
        }
        return Promise.resolve({
          workspace: {
            workspace_id: wsId,
            name: 'Fast',
            status: 'ACTIVE',
            current_epoch: 1,
            context_revision: 1,
            version: 1,
          },
          items: [],
          queued_turns: [],
        });
      },
    });
    const p1 = h.sandbox.applyHashRoute();
    assert.equal(h.state._applyingRoute, true);

    h.win.location.hash = '#/workspaces/WS-FAST';
    const p2 = h.sandbox.applyHashRoute();
    await p2;
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.wsId, 'WS-FAST');
    assert.equal(h.win.location.hash, '#/workspaces/WS-FAST/console');
    assert.equal(h.state._applyingRoute, false);

    resolveSlow({
      workspace: {
        workspace_id: 'WS-SLOW',
        name: 'Slow',
        status: 'ACTIVE',
        current_epoch: 1,
        context_revision: 1,
        version: 1,
      },
      items: [],
      queued_turns: [],
    });
    await p1;
    assert.equal(h.state.liveConsole.wsId, 'WS-FAST');
    assert.equal(h.win.location.hash, '#/workspaces/WS-FAST/console');
    assert.equal(h.state._applyingRoute, false);
  }

  // 2. Dirty workspace-files async confirm: keep current tab/hash until confirmed, then navigate and sync hash.
  {
    let pendingProceed = null;
    const h = createRouteHarness({
      initialHash: '#/workspaces/WS-2',
      discardConfirmImpl: onProceed => {
        pendingProceed = onProceed;
      },
    });
    h.state.activeTab = 'workspace-files';
    h.feState.wsId = 'WS-1';
    h.win.location.hash = '#/workspaces/WS-2';

    await h.sandbox.applyHashRoute();
    assert.ok(typeof pendingProceed === 'function');
    assert.equal(h.state.activeTab, 'workspace-files');
    assert.equal(h.win.location.hash, '#/workspaces/WS-2');

    pendingProceed();
    await new Promise(resolve => setImmediate(resolve));
    await new Promise(resolve => setImmediate(resolve));
    assert.equal(h.state.activeTab, 'workspace-console');
    assert.equal(h.state.liveConsole.wsId, 'WS-2');
    assert.equal(h.win.location.hash, '#/workspaces/WS-2/console');
  }
});

test('frontend maintains zero-inline CSP after workspace default link updates', () => {
  for (const [name, content] of [
    ['index.html', indexHtml],
    ['api.js', apiSrc],
    ['drafts.js', draftsSrc],
    ['app.js', appSrc],
  ]) {
    const hits = content.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || [];
    assert.deepEqual(hits, [], `${name} must have zero inline on*= handlers`);
  }
});
