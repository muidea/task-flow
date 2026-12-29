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
const stylesCssRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function unescapeHtml(s) {
  return String(s || '')
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&amp;/g, '&');
}

function createDiffHarness(apiOverrides = {}) {
  const domById = new Map();
  const docListeners = new Map();
  const calls = {
    getWorkspaceGitDiffFiles: [],
    getWorkspaceGitDiffFile: [],
  };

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

  function createEl(tag, id = '') {
    const el = {
      tagName: String(tag || 'div').toUpperCase(),
      id,
      className: '',
      value: '',
      checked: false,
      disabled: false,
      textContent: '',
      _innerHTML: '',
      attrs: {},
      dataset: {},
      style: {},
      children: [],
      listeners: new Map(),
      classList: null,
      setAttribute(k, v) {
        this.attrs[k] = String(v);
        if (k === 'class') this.className = String(v);
        if (k === 'id') this.id = String(v);
        if (k.startsWith('data-')) {
          const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
          this.dataset[camel] = String(v);
        }
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null;
      },
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      },
      dispatch(type, ev = {}) {
        const event = { target: this, currentTarget: this, preventDefault() {}, stopPropagation() {}, ...ev };
        for (const fn of this.listeners.get(type) || []) fn(event);
      },
      closest(sel) {
        if (matches(this, sel)) return this;
        return null;
      },
      querySelectorAll(sel) {
        return this.children.filter(c => matches(c, sel));
      },
      querySelector(sel) {
        return this.querySelectorAll(sel)[0] || null;
      },
      focus() {},
      contains() {
        return false;
      },
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(val) {
        this._innerHTML = String(val || '');
        this.children = [];
        const tagRe = /<(input|button|select|textarea|span|div|tr|td)\b([^>]*)>/gi;
        let m;
        while ((m = tagRe.exec(this._innerHTML)) !== null) {
          const ch = createEl(m[1]);
          const attrRe = /([a-zA-Z0-9_-]+)="([^"]*)"/g;
          let am;
          while ((am = attrRe.exec(m[2] || '')) !== null) {
            ch.setAttribute(am[1], unescapeHtml(am[2]));
            if (am[1] === 'value') ch.value = unescapeHtml(am[2]);
          }
          if (ch.id) domById.set(ch.id, ch);
          this.children.push(ch);
        }
      },
    };
    el.classList = makeClassList(el);
    return el;
  }

  function matches(el, sel) {
    const s = String(sel || '').trim();
    if (!s) return false;
    if (s.startsWith('#')) return el.id === s.slice(1);
    const attrM = /^\[([a-zA-Z0-9_-]+)(?:="([^"]*)")?\]$/.exec(s);
    if (attrM) {
      const val = el.getAttribute(attrM[1]);
      return attrM[2] === undefined ? val !== null : val === attrM[2];
    }
    return false;
  }

  for (const id of [
    'toast-box',
    'wc-git-popover',
    'ws-file-preview-modal',
    'qfp-open-diff-btn',
    'ws-git-diff-modal',
    'gd-dialog',
    'gd-title',
    'gd-sub',
    'gd-repo-select',
    'gd-refresh-btn',
    'gd-fullscreen-btn',
    'gd-summary-bar',
    'gd-file-filter',
    'gd-file-list',
    'gd-file-toolbar',
    'gd-file-meta',
    'gd-context-select',
    'gd-wrap-chk',
    'gd-copy-patch-btn',
    'gd-open-explorer-btn',
    'gd-diff-body',
  ]) {
    const el = createEl(id.endsWith('select') ? 'select' : id.endsWith('btn') ? 'button' : 'div', id);
    if (id.endsWith('modal') || id === 'wc-git-popover' || id === 'qfp-open-diff-btn' || id === 'gd-repo-select') {
      el.classList.add('hidden');
    }
    domById.set(id, el);
  }

  const scopeBtns = ['workspace', 'data'].map(v => {
    const b = createEl('button');
    b.setAttribute('data-gd-scope', v);
    return b;
  });
  const modeBtns = ['working_tree', 'unpushed', 'last_commit'].map(v => {
    const b = createEl('button');
    b.setAttribute('data-gd-mode', v);
    return b;
  });
  const viewBtns = ['split', 'unified'].map(v => {
    const b = createEl('button');
    b.setAttribute('data-gd-view', v);
    return b;
  });

  const bodyEl = createEl('body');
  const documentMock = {
    body: bodyEl,
    activeElement: null,
    getElementById: id => domById.get(id) || null,
    querySelectorAll(sel) {
      if (sel === '[data-gd-scope]') return scopeBtns;
      if (sel === '[data-gd-mode]') return modeBtns;
      if (sel === '[data-gd-view]') return viewBtns;
      return [];
    },
    querySelector: () => null,
    createElement: tag => createEl(tag),
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
    removeEventListener() {},
  };

  function dispatchDocEvent(type, ev = {}) {
    const event = {
      target: ev.target || bodyEl,
      preventDefault() {},
      stopPropagation() {},
      ...ev,
    };
    for (const fn of docListeners.get(type) || []) fn(event);
  }

  class MockApiClient {
    constructor() {
      this.baseUrl = '/api/v1';
    }
    async _request() {
      return {};
    }
    async getWorkspaceGitDiffFiles(wsId, opts = {}) {
      calls.getWorkspaceGitDiffFiles.push({ wsId, opts });
      if (apiOverrides.getWorkspaceGitDiffFiles) {
        return apiOverrides.getWorkspaceGitDiffFiles(wsId, opts);
      }
      return {
        workspace_id: wsId,
        scope: (opts.scope || 'workspace').toUpperCase(),
        mode: opts.mode || 'working_tree',
        branch: 'master',
        head_sha: '112233445566',
        base_ref: 'HEAD',
        base_sha: '112233445566',
        target_label: '工作树 (含未提交)',
        total_files: 1,
        total_additions: 1,
        total_deletions: 1,
        truncated_files: false,
        files: [
          {
            path: 'src/lib.rs',
            status: 'MODIFIED',
            additions: 1,
            deletions: 1,
            is_binary: false,
          },
        ],
      };
    }
    async getWorkspaceGitDiffFile(wsId, opts = {}) {
      calls.getWorkspaceGitDiffFile.push({ wsId, opts });
      if (apiOverrides.getWorkspaceGitDiffFile) {
        return apiOverrides.getWorkspaceGitDiffFile(wsId, opts);
      }
      return {
        workspace_id: wsId,
        scope: (opts.scope || 'workspace').toUpperCase(),
        mode: opts.mode || 'working_tree',
        path: opts.path,
        status: 'MODIFIED',
        additions: 1,
        deletions: 1,
        is_binary: false,
        truncated: false,
        patch_bytes: 60,
        patch: [
          'diff --git a/src/lib.rs b/src/lib.rs',
          '--- a/src/lib.rs',
          '+++ b/src/lib.rs',
          '@@ -1,2 +1,2 @@',
          ' fn a() {}',
          '-let x = "<script>alert(1)</script>";',
          '+let x = "<script>safe(2)</script>";',
        ].join('\n'),
      };
    }
  }

  const sandbox = {
    window: {
      location: { hash: '', origin: 'http://127.0.0.1:19080' },
      addEventListener() {},
      removeEventListener() {},
      navigator: {},
    },
    document: documentMock,
    navigator: {},
    location: { hash: '', origin: 'http://127.0.0.1:19080' },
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
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    history: { replaceState() {}, pushState() {} },
    URL,
    URLSearchParams,
    AbortController,
    EventSource: class {
      addEventListener() {}
      close() {}
    },
    fetch: async () => ({ ok: true, status: 200, json: async () => ({}), text: async () => '' }),
    setTimeout,
    clearTimeout,
    setInterval: () => 0,
    clearInterval() {},
    requestAnimationFrame: cb => cb(),
    console,
    Date,
    Math,
    JSON,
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
    encodeURIComponent,
    decodeURIComponent,
    TaskFlowApiClient: MockApiClient,
    initDraftsModule: () => ({}),
  };
  sandbox.window.document = documentMock;
  sandbox.globalThis = sandbox;
  vm.createContext(sandbox);

  const apiStripped = apiCodeRaw
    .replace(/export\s+class\s+TaskFlowApiClient/, 'class __RealTaskFlowApiClient')
    .replace(/export\s*\{[\s\S]*?\};?/g, '')
    .replace(/\bTaskFlowApiClient\./g, '__RealTaskFlowApiClient.');
  vm.runInContext(apiStripped + '\n;globalThis.__RealApiClient = __RealTaskFlowApiClient;', sandbox);

  const stripped = appCodeRaw
    .replace(/^import\s+.*?;?\s*$/gm, '')
    .replace(/\binitDraftsView\s*\(/g, '(() => {})(')
    .replace(/bootstrap\(\);/, '');
  vm.runInContext(
    stripped +
      '\n;globalThis.__gd = { state, gitDiffState, parseDirtySampleEntryPath, splitDiffFilePath, parseUnifiedDiffPatch, computeIntralineDiffSegments, buildSplitDiffRows, renderUnifiedDiffHtml, renderSplitDiffHtml, findDirtyFileMetaInGitStatus, resolveMultiRepoPathForDiff, getGitDiffRepoSelectorInfo, renderGitDirtySamplePanel, renderWorkspaceConsoleGitPopover, openWorkspaceGitDiffModal, closeWorkspaceGitDiffModal, loadWorkspaceGitDiffFiles, loadWorkspaceGitDiffFile, renderWorkspaceGitDiffModal, openModal, closeModal };',
    sandbox
  );

  return {
    hooks: sandbox.__gd,
    RealApiClient: sandbox.__RealApiClient,
    domById,
    scopeBtns,
    modeBtns,
    viewBtns,
    calls,
    dispatchDocEvent,
  };
}

test('git diff HTML shell contains modal, toolbar controls, and zero inline event handlers', () => {
  assert.ok(indexHtmlRaw.includes('id="ws-git-diff-modal"'));
  assert.ok(indexHtmlRaw.includes('id="qfp-open-diff-btn"'));
  assert.ok(indexHtmlRaw.includes('data-gd-scope="workspace"'));
  assert.ok(indexHtmlRaw.includes('data-gd-scope="data"'));
  assert.ok(indexHtmlRaw.includes('data-gd-mode="working_tree"'));
  assert.ok(indexHtmlRaw.includes('data-gd-mode="unpushed"'));
  assert.ok(indexHtmlRaw.includes('data-gd-mode="last_commit"'));
  assert.ok(indexHtmlRaw.includes('data-gd-view="split"'));
  assert.ok(indexHtmlRaw.includes('data-gd-view="unified"'));
  assert.equal(/id="ws-git-diff-modal"[\s\S]*?\bon[a-z]+\s*=/.test(indexHtmlRaw), false);
});

test('TaskFlowApiClient serializes git-diff/files and git-diff/file queries accurately', async () => {
  const { RealApiClient } = createDiffHarness();
  const seen = [];
  const client = new RealApiClient('http://127.0.0.1:19080/api/v1');
  client._request = async url => {
    seen.push(url);
    return {};
  };
  await client.getWorkspaceGitDiffFiles('WS 1', {
    scope: 'data',
    repoId: 'backend',
    mode: 'unpushed',
  });
  await client.getWorkspaceGitDiffFile('WS 1', {
    scope: 'data',
    repoId: 'backend',
    path: 'src/new.rs',
    oldPath: 'src/old.rs',
    mode: 'last_commit',
    contextLines: 8,
    maxBytes: 65536,
  });
  assert.equal(
    seen[0],
    '/workspaces/WS%201/git-diff/files?scope=data&repo_id=backend&mode=unpushed'
  );
  assert.equal(
    seen[1],
    '/workspaces/WS%201/git-diff/file?scope=data&repo_id=backend&path=src%2Fnew.rs&old_path=src%2Fold.rs&mode=last_commit&context_lines=8&max_bytes=65536'
  );
});

test('pure diff parser, intraline highlighting, rename parsing, and XSS escaping work cleanly', () => {
  const { hooks } = createDiffHarness();
  assert.deepEqual({ ...hooks.parseDirtySampleEntryPath('old.rs -> new.rs') }, {
    oldPath: 'old.rs',
    path: 'new.rs',
  });
  assert.deepEqual({ ...hooks.parseDirtySampleEntryPath('artifacts/a.md') }, {
    oldPath: '',
    path: 'artifacts/a.md',
  });

  const patch = [
    'diff --git a/a.rs b/a.rs',
    '@@ -1,2 +1,2 @@',
    ' keep',
    '-let s = "<img src=x onerror=alert(1)>";',
    '+let s = "<img src=x onerror=safe(2)>";',
  ].join('\n');
  const parsed = hooks.parseUnifiedDiffPatch(patch);
  assert.equal(parsed.hunks.length, 1);

  const uniHtml = hooks.renderUnifiedDiffHtml(parsed, { wrap: true });
  assert.ok(uniHtml.includes('gd-wrap'));
  assert.ok(uniHtml.includes('gd-inline-del'));
  assert.ok(uniHtml.includes('gd-inline-add'));
  assert.ok(!uniHtml.includes('<img src=x'));
  assert.ok(uniHtml.includes('&lt;img src=x'));

  const splitHtml = hooks.renderSplitDiffHtml(parsed, { wrap: false });
  assert.ok(splitHtml.includes('gd-split-table'));
  assert.ok(splitHtml.includes('gd-split-divider'));
  assert.ok(!splitHtml.includes('<img src=x'));
  assert.ok(splitHtml.includes('&lt;img src=x'));

  // Long lines > 500 chars skip intraline highlighting cleanly (O(N) guard)
  assert.equal(hooks.computeIntralineDiffSegments('a'.repeat(501), 'b'.repeat(501)), null);
});

test('modal lifecycle, smart mode default, multi-repo prefix resolution, Escape z-order, stale guard, and entry points', async () => {
  let pendingResolve = null;
  const h = createDiffHarness({
    getWorkspaceGitDiffFiles: (wsId, opts) => {
      if (opts.mode === 'last_commit') {
        return new Promise(resolve => {
          pendingResolve = resolve;
        });
      }
      return Promise.resolve({
        workspace_id: wsId,
        scope: opts.scope.toUpperCase(),
        repo_id: opts.repoId || undefined,
        mode: opts.mode,
        branch: 'master',
        head_sha: 'abcdef01',
        base_ref: opts.mode === 'unpushed' ? 'origin/master' : 'HEAD',
        base_sha: '00112233',
        target_label: '工作树 (含未提交)',
        total_files: 1,
        total_additions: 1,
        total_deletions: 1,
        files: [
          { path: 'src/lib.rs', status: 'MODIFIED', additions: 1, deletions: 1, is_binary: false },
        ],
      });
    },
  });
  const { hooks, domById, dispatchDocEvent } = h;
  const wsId = 'WS-GD-1';
  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Diff WS',
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        repos: [
          { repo_id: 'api', mount_path: 'services/api', sync_policy: 'AUTO_COMMIT_PUSH' },
          { repo_id: 'docs', mount_path: 'ref/docs', sync_policy: 'READ_ONLY_PULL' },
        ],
      },
    },
  ];
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: {
      scope: 'WORKSPACE',
      enabled: true,
      is_git_repo: true,
      source: 'AGENT_LIVE',
      dirty_count: 1,
      dirty_sample: [{ code: ' M', path: 'artifacts/a.md' }],
      sync_state: 'IN_SYNC',
    },
    data_repos: [
      {
        repo_id: 'api',
        mount_path: 'services/api',
        enabled: true,
        sync_policy: 'AUTO_COMMIT_PUSH',
        status: {
          scope: 'DATA',
          enabled: true,
          is_git_repo: true,
          source: 'AGENT_LIVE',
          dirty_count: 0,
          sync_state: 'AHEAD',
          ahead_count: 2,
          dirty_sample: [],
        },
      },
    ],
  };

  // Clickable dirty sample panel & console popover include diff buttons
  const dirtyHtml = hooks.renderGitDirtySamplePanel(hooks.state.wsGitStatusById[wsId].workspace_repo, {
    wsId,
    scope: 'workspace',
  });
  assert.ok(dirtyHtml.includes('data-git-open-diff-file="WS-GD-1"'));
  assert.ok(dirtyHtml.includes('data-git-open-diff="WS-GD-1"'));

  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(domById.get('wc-git-popover').innerHTML.includes('data-git-open-diff="WS-GD-1"'));

  // Multi-repo path prefix resolution & dirty lookup
  assert.deepEqual(
    { ...hooks.resolveMultiRepoPathForDiff(hooks.state.workspaces[0], 'services/api/src/main.rs', 'ALL') },
    { repoId: 'api', relPath: 'src/main.rs' }
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'workspace', 'artifacts/a.md')?.code,
    ' M'
  );

  // Smart default mode selects 'unpushed' when clean and AHEAD
  await hooks.openWorkspaceGitDiffModal(wsId, { scope: 'data', repoId: 'api' });
  assert.equal(hooks.gitDiffState.mode, 'unpushed');
  assert.equal(domById.get('ws-git-diff-modal').classList.contains('hidden'), false);
  assert.ok(domById.get('gd-diff-body').innerHTML.includes('<mark class="gd-inline-del">alert(1</mark>'));
  assert.ok(domById.get('gd-diff-body').innerHTML.includes('<mark class="gd-inline-add">safe(2</mark>'));
  assert.ok(!domById.get('gd-diff-body').innerHTML.includes('<script>'));

  // Fullscreen toggle + Escape exits fullscreen first, then closes modal
  hooks.gitDiffState.fullscreen = true;
  hooks.renderWorkspaceGitDiffModal();
  assert.equal(domById.get('ws-git-diff-modal').classList.contains('gd-fullscreen-backdrop'), true);
  dispatchDocEvent('keydown', { key: 'Escape' });
  assert.equal(hooks.gitDiffState.fullscreen, false);
  assert.equal(domById.get('ws-git-diff-modal').classList.contains('hidden'), false);

  // Stale response after switching mode/closing must be ignored
  const stalePromise = hooks.loadWorkspaceGitDiffFiles();
  hooks.gitDiffState.mode = 'last_commit';
  const reqPromise = hooks.loadWorkspaceGitDiffFiles();
  assert.ok(typeof pendingResolve === 'function');
  hooks.closeModal('ws-git-diff-modal');
  assert.equal(hooks.gitDiffState.open, false);
  pendingResolve({
    workspace_id: wsId,
    scope: 'DATA',
    mode: 'last_commit',
    total_files: 99,
    files: [{ path: 'stale.rs', status: 'MODIFIED' }],
  });
  await Promise.all([stalePromise, reqPromise]);
  assert.equal(hooks.gitDiffState.filesResp, null);
});

test('git diff renders binary, empty, and error states cleanly', async () => {
  const h = createDiffHarness({
    getWorkspaceGitDiffFile: async () => ({
      workspace_id: 'WS-BIN',
      scope: 'DATA',
      mode: 'working_tree',
      path: 'logo.png',
      status: 'MODIFIED',
      is_binary: true,
      patch: '',
      notice: '二进制文件不支持文本逐行差异比对',
    }),
  });
  await h.hooks.openWorkspaceGitDiffModal('WS-BIN', { scope: 'workspace', path: 'logo.png' });
  assert.ok(h.domById.get('gd-diff-body').innerHTML.includes('二进制文件不支持文本逐行差异比对'));
  assert.equal(h.domById.get('gd-copy-patch-btn').disabled, true);
});

test('MULTI_SUBDIR distinguishes mounted explorer paths from sub-repo-relative paths explicitly', async () => {
  const { hooks, calls } = createDiffHarness({
    getWorkspaceGitDiffFiles: async (wsId, opts) => ({
      workspace_id: wsId,
      scope: opts.scope.toUpperCase(),
      repo_id: opts.repoId || undefined,
      mode: opts.mode,
      branch: 'master',
      head_sha: 'abcdef01',
      base_ref: 'HEAD',
      base_sha: 'abcdef01',
      total_files: 0,
      total_additions: 0,
      total_deletions: 0,
      files: [],
    }),
  });
  const wsId = 'WS-MULTI-SAME';
  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Same Name Subdir',
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        repos: [
          { repo_id: 'backend', mount_path: 'backend', sync_policy: 'AUTO_COMMIT_PUSH' },
          { repo_id: 'api', mount_path: 'services/api', sync_policy: 'AUTO_COMMIT_PUSH' },
        ],
      },
    },
  ];
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    data_repos: [
      {
        repo_id: 'backend',
        mount_path: 'backend',
        enabled: true,
        status: {
          dirty_sample: [{ code: ' M', path: 'backend/src/main.rs' }],
        },
      },
      {
        repo_id: 'api',
        mount_path: 'services/api',
        enabled: true,
        status: {
          dirty_sample: [{ code: ' M', path: 'src/main.rs' }],
        },
      },
    ],
  };

  // 1. resolveMultiRepoPathForDiff: unmounted (dirty_sample default) never strips mount_path
  assert.deepEqual(
    { ...hooks.resolveMultiRepoPathForDiff(hooks.state.workspaces[0], 'backend/src/main.rs', 'backend') },
    { repoId: 'backend', relPath: 'backend/src/main.rs' }
  );
  assert.deepEqual(
    {
      ...hooks.resolveMultiRepoPathForDiff(hooks.state.workspaces[0], 'src/main.rs', 'api', {
        pathIsMounted: false,
      }),
    },
    { repoId: 'api', relPath: 'src/main.rs' }
  );

  // 2. resolveMultiRepoPathForDiff: mounted (file explorer / QFP) strips exactly one mount layer
  assert.deepEqual(
    {
      ...hooks.resolveMultiRepoPathForDiff(
        hooks.state.workspaces[0],
        'services/api/src/main.rs',
        'api',
        { pathIsMounted: true }
      ),
    },
    { repoId: 'api', relPath: 'src/main.rs' }
  );
  assert.deepEqual(
    {
      ...hooks.resolveMultiRepoPathForDiff(
        hooks.state.workspaces[0],
        'backend/backend/src/main.rs',
        'backend',
        { pathIsMounted: true }
      ),
    },
    { repoId: 'backend', relPath: 'backend/src/main.rs' }
  );
  assert.deepEqual(
    {
      ...hooks.resolveMultiRepoPathForDiff(
        hooks.state.workspaces[0],
        'backend/src/main.rs',
        'backend',
        { pathIsMounted: true }
      ),
    },
    { repoId: 'backend', relPath: 'src/main.rs' }
  );
  assert.deepEqual(
    {
      ...hooks.resolveMultiRepoPathForDiff(
        hooks.state.workspaces[0],
        'backend/backend/src/main.rs',
        'ALL',
        { pathIsMounted: true }
      ),
    },
    { repoId: 'backend', relPath: 'backend/src/main.rs' }
  );

  // 3. openWorkspaceGitDiffModal forwards normalized sub-repo-relative paths to API
  await hooks.openWorkspaceGitDiffModal(wsId, {
    scope: 'data',
    repoId: 'api',
    path: 'services/api/src/main.rs',
    pathIsMounted: true,
  });
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.repoId, 'api');
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.path, 'src/main.rs');

  await hooks.openWorkspaceGitDiffModal(wsId, {
    scope: 'data',
    repoId: 'backend',
    path: 'backend/backend/src/main.rs',
    pathIsMounted: true,
  });
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.repoId, 'backend');
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.path, 'backend/src/main.rs');

  await hooks.openWorkspaceGitDiffModal(wsId, {
    scope: 'data',
    repoId: 'backend',
    path: 'backend/src/main.rs',
    pathIsMounted: false,
  });
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.repoId, 'backend');
  assert.equal(calls.getWorkspaceGitDiffFile.at(-1)?.opts.path, 'backend/src/main.rs');

  // 4. findDirtyFileMetaInGitStatus: default mounted mode (explorer tree/header)
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'services/api/src/main.rs', 'api')?.code,
    ' M'
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'src/main.rs', 'api'),
    null
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/backend/src/main.rs', 'backend')?.code,
    ' M'
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/src/main.rs', 'backend'),
    null
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/backend/src/main.rs', 'ALL')?.code,
    ' M'
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/src/main.rs', ''),
    null
  );

  // 5. findDirtyFileMetaInGitStatus: explicit unmounted mode (sub-repo-relative)
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/src/main.rs', 'backend', {
      pathIsMounted: false,
    })?.code,
    ' M'
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'src/main.rs', 'backend', {
      pathIsMounted: false,
    }),
    null
  );

  // 6. Mounted mode when backend dirty_sample is src/main.rs
  hooks.state.wsGitStatusById[wsId].data_repos[0].status.dirty_sample = [
    { code: ' M', path: 'src/main.rs' },
  ];
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/src/main.rs', 'backend')?.code,
    ' M'
  );
  assert.equal(
    hooks.findDirtyFileMetaInGitStatus(wsId, 'data', 'backend/backend/src/main.rs', 'backend'),
    null
  );
});

test('stacked ws-file-preview-modal and ws-git-diff-modal follow reverse DOM Escape z-order', async () => {
  const { hooks, domById, dispatchDocEvent } = createDiffHarness();
  const previewModal = domById.get('ws-file-preview-modal');
  const diffModal = domById.get('ws-git-diff-modal');

  // 1. Open quick file preview, then open git diff modal on top in fullscreen
  hooks.openModal('ws-file-preview-modal');
  assert.equal(previewModal.classList.contains('hidden'), false);

  await hooks.openWorkspaceGitDiffModal('WS-STACK', { scope: 'workspace', path: 'src/lib.rs' });
  hooks.gitDiffState.fullscreen = true;
  hooks.renderWorkspaceGitDiffModal();
  assert.equal(diffModal.classList.contains('hidden'), false);
  assert.equal(diffModal.classList.contains('gd-fullscreen-backdrop'), true);

  // 2. 1st Escape exits diff fullscreen only; both modals remain open
  dispatchDocEvent('keydown', { key: 'Escape' });
  assert.equal(hooks.gitDiffState.fullscreen, false);
  assert.equal(diffModal.classList.contains('hidden'), false);
  assert.equal(previewModal.classList.contains('hidden'), false);

  // 3. 2nd Escape closes top ws-git-diff-modal only; underlying ws-file-preview-modal stays open
  dispatchDocEvent('keydown', { key: 'Escape' });
  assert.equal(diffModal.classList.contains('hidden'), true);
  assert.equal(hooks.gitDiffState.open, false);
  assert.equal(previewModal.classList.contains('hidden'), false);

  // 4. 3rd Escape closes ws-file-preview-modal
  dispatchDocEvent('keydown', { key: 'Escape' });
  assert.equal(previewModal.classList.contains('hidden'), true);
});

test('split diff dual-mode layout, 2-line file list, default wrap, repo select width, and scroll reset work cleanly', async () => {
  // 1. HTML & CSS structural invariants
  assert.match(indexHtmlRaw, /id="gd-wrap-chk"[^>]*\bchecked\b/);
  assert.match(indexHtmlRaw, /id="gd-repo-select"[^>]*max-w-\[240px\]/);
  assert.match(stylesCssRaw, /\.gd-split-table\s*\{[^}]*table-layout:\s*fixed;/);
  assert.match(stylesCssRaw, /\.gd-split-table\s+\.gd-code\s*\{[^}]*overflow:\s*hidden;/);
  assert.ok(stylesCssRaw.includes('.gd-split-panes'));
  assert.ok(stylesCssRaw.includes('.gd-split-pane'));
  assert.ok(stylesCssRaw.includes('.gd-split-pane-table'));
  assert.ok(stylesCssRaw.includes('.gd-pane-line'));
  assert.match(stylesCssRaw, /\.gd-file-item\s*\{[^}]*align-items:\s*stretch;/);
  assert.match(
    stylesCssRaw,
    /\.gd-file-item-dir\s*\{[^}]*width:\s*100%;[^}]*max-width:\s*100%;[^}]*min-width:\s*0;/
  );

  const patch = [
    'diff --git a/docs/technical/native-application-live-delivery.md b/docs/technical/native-application-live-delivery.md',
    '@@ -1,3 +1,4 @@',
    ' context <img src=x onerror=alert(1)>',
    '-old very long line with <script>bad()</script> and suffix A',
    '+new very long line with <script>good()</script> and suffix B',
    '+added extra line to verify empty slot pairing',
    '\\ No newline at end of file',
  ].join('\n');

  const filesPayload = {
    workspace_id: 'WS-DIFF-LAYOUT',
    scope: 'DATA',
    repo_id: 'magicplatform',
    mode: 'working_tree',
    branch: 'master',
    head_sha: '71f351fb',
    base_ref: 'HEAD',
    base_sha: '71f351fb',
    target_label: '工作树 (含未提交)',
    total_files: 3,
    total_additions: 15,
    total_deletions: 4,
    files: [
      {
        path: 'tests/deployment/native-runtime-refresh-integration-check.sh',
        status: 'MODIFIED',
        additions: 10,
        deletions: 2,
        is_binary: false,
      },
      {
        path: 'README.md',
        status: 'MODIFIED',
        additions: 2,
        deletions: 1,
        is_binary: false,
      },
      {
        path: 'scripts/new-runtime-start.sh',
        old_path: 'scripts/old-runtime-start.sh',
        status: 'RENAMED',
        additions: 3,
        deletions: 1,
        is_binary: false,
      },
    ],
  };

  const { hooks, domById } = createDiffHarness({
    getWorkspaceGitDiffFiles: () => Promise.resolve(filesPayload),
    getWorkspaceGitDiffFile: (_wsId, opts) =>
      Promise.resolve({
        path: opts.path,
        old_path: opts.oldPath || undefined,
        status: opts.oldPath ? 'RENAMED' : 'MODIFIED',
        additions: 2,
        deletions: 1,
        is_binary: false,
        patch,
      }),
  });

  // 2. Default wrap is true
  assert.equal(hooks.gitDiffState.wrap, true);

  // 3. splitDiffFilePath helper
  assert.deepEqual({ ...hooks.splitDiffFilePath('tests/deployment/a.sh') }, {
    dir: 'tests/deployment',
    base: 'a.sh',
  });
  assert.deepEqual({ ...hooks.splitDiffFilePath('README.md') }, {
    dir: '',
    base: 'README.md',
  });

  // 4. Direct render checks
  const parsed = hooks.parseUnifiedDiffPatch(patch);
  const splitWrapHtml = hooks.renderSplitDiffHtml(parsed, { wrap: true });
  assert.ok(splitWrapHtml.includes('<table class="gd-split-table gd-wrap">'));
  assert.ok(splitWrapHtml.includes('<colgroup>'));
  assert.ok(splitWrapHtml.includes('calc(50% - 62px)'));
  assert.ok(!splitWrapHtml.includes('gd-split-panes'));
  assert.ok(splitWrapHtml.includes('gd-inline-del'));
  assert.ok(splitWrapHtml.includes('gd-inline-add'));
  assert.ok(!splitWrapHtml.includes('<img src=x'));
  assert.ok(splitWrapHtml.includes('&lt;img src=x'));
  assert.ok(!splitWrapHtml.includes('<script>'));

  const splitPaneHtml = hooks.renderSplitDiffHtml(parsed, { wrap: false });
  assert.ok(splitPaneHtml.includes('gd-split-panes'));
  assert.ok(splitPaneHtml.includes('gd-split-pane gd-split-pane-left'));
  assert.ok(splitPaneHtml.includes('gd-split-pane gd-split-pane-right gd-split-divider'));
  assert.ok(splitPaneHtml.includes('gd-pane-line'));
  assert.ok(splitPaneHtml.includes('gd-inline-del'));
  assert.ok(splitPaneHtml.includes('gd-inline-add'));
  assert.ok(!splitPaneHtml.includes('<img src=x'));
  assert.ok(splitPaneHtml.includes('&lt;img src=x'));
  assert.ok(!splitPaneHtml.includes('<script>'));
  const tbodyMatches = [...splitPaneHtml.matchAll(/<tbody>([\s\S]*?)<\/tbody>/g)];
  assert.equal(tbodyMatches.length, 2);
  const leftTrCount = (tbodyMatches[0][1].match(/<tr\b/g) || []).length;
  const rightTrCount = (tbodyMatches[1][1].match(/<tr\b/g) || []).length;
  assert.equal(leftTrCount, rightTrCount);
  assert.ok(leftTrCount >= 4);

  const uniWrapHtml = hooks.renderUnifiedDiffHtml(parsed, { wrap: true });
  assert.ok(uniWrapHtml.includes('<table class="gd-table gd-wrap">'));
  assert.ok(uniWrapHtml.includes('<colgroup>'));

  // 5. Open modal resets scrolls, renders 2-line file list, and defaults to wrapped single table
  const listEl = domById.get('gd-file-list');
  const diffBodyEl = domById.get('gd-diff-body');
  listEl.scrollTop = 180;
  listEl.scrollLeft = 40;
  diffBodyEl.scrollTop = 260;
  diffBodyEl.scrollLeft = 140;

  await hooks.openWorkspaceGitDiffModal('WS-DIFF-LAYOUT', { scope: 'data' });
  assert.equal(listEl.scrollTop, 0);
  assert.equal(listEl.scrollLeft, 0);
  assert.equal(diffBodyEl.scrollTop, 0);
  assert.equal(diffBodyEl.scrollLeft, 0);
  assert.ok(diffBodyEl.innerHTML.includes('<table class="gd-split-table gd-wrap">'));

  // Deep path renders filename on line 1 and dir on line 2
  const deepBtnMatch = listEl.innerHTML.match(
    /<button[^>]*data-gd-select-file="tests\/deployment\/native-runtime-refresh-integration-check\.sh"[^>]*>/
  );
  assert.ok(deepBtnMatch);
  assert.ok(deepBtnMatch[0].includes('items-stretch'));
  assert.ok(deepBtnMatch[0].includes('overflow-hidden'));
  assert.ok(
    listEl.innerHTML.includes(
      'gd-file-item-name font-mono text-[11px] font-semibold text-slate-800 break-all leading-snug">native-runtime-refresh-integration-check.sh</span>'
    )
  );
  assert.ok(
    listEl.innerHTML.includes(
      'gd-file-item-dir w-full min-w-0 font-mono text-[10px] text-slate-400 truncate pl-5">tests/deployment</div>'
    )
  );
  // Root file renders filename without dir div directly inside its button
  const readmeBtnMatch = listEl.innerHTML.match(
    /<button[^>]*data-gd-select-file="README\.md"[^>]*>([\s\S]*?)<\/button>/
  );
  assert.ok(readmeBtnMatch);
  assert.ok(readmeBtnMatch[1].includes('>README.md</span>'));
  assert.ok(!readmeBtnMatch[1].includes('gd-file-item-dir'));
  // Renamed file renders new filename on line 1 and old -> new on line 2
  const renameBtnMatch = listEl.innerHTML.match(
    /<button[^>]*data-gd-select-file="scripts\/new-runtime-start\.sh"[^>]*>([\s\S]*?)<\/button>/
  );
  assert.ok(renameBtnMatch);
  assert.ok(renameBtnMatch[1].includes('>new-runtime-start.sh</span>'));
  assert.ok(
    renameBtnMatch[1].includes(
      'gd-file-item-dir w-full min-w-0 font-mono text-[10px] text-slate-500 break-all pl-5">scripts/old-runtime-start.sh → scripts/new-runtime-start.sh</div>'
    )
  );

  // 6. Toggle wrap checkbox switches between wrapped single table and unwrapped dual panes
  const wrapChk = domById.get('gd-wrap-chk');
  assert.equal(wrapChk.checked, true);
  wrapChk.checked = false;
  wrapChk.dispatch('change');
  assert.equal(hooks.gitDiffState.wrap, false);
  assert.ok(diffBodyEl.innerHTML.includes('gd-split-panes'));
  wrapChk.checked = true;
  wrapChk.dispatch('change');
  assert.equal(hooks.gitDiffState.wrap, true);
  assert.ok(diffBodyEl.innerHTML.includes('<table class="gd-split-table gd-wrap">'));

  // 7. Switching file resets #gd-diff-body scrollTop and scrollLeft
  diffBodyEl.scrollTop = 320;
  diffBodyEl.scrollLeft = 90;
  await hooks.loadWorkspaceGitDiffFile('README.md', '');
  assert.equal(diffBodyEl.scrollTop, 0);
  assert.equal(diffBodyEl.scrollLeft, 0);
});

test('git diff summary shows ahead/diverged commit hint only when unpushed live SHAs match', async () => {
  let mockResp = null;
  const h = createDiffHarness({
    getWorkspaceGitDiffFiles: async (_wsId, opts) => ({
      ...mockResp,
      mode: opts.mode,
    }),
    getWorkspaceGitDiffFile: async () => ({
      workspace_id: 'WS-HINT',
      scope: 'DATA',
      mode: 'unpushed',
      path: 'frontend/index.html',
      status: 'MODIFIED',
      additions: 1,
      deletions: 1,
      patch: '@@ -1,1 +1,1 @@\n-old\n+new\n',
    }),
  });
  const { hooks, domById } = h;
  const wsId = 'WS-HINT';
  const summaryEl = domById.get('gd-summary-bar');

  // 1. Single-repo unpushed + AGENT_LIVE + matching SHAs + AHEAD (dirty_count=0)
  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'hint-ws',
      process_data_store: { enabled: true, layout_mode: 'SINGLE_ROOT' },
    },
  ];
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'SINGLE_ROOT',
    data_repo: {
      scope: 'DATA',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      head_sha: '30bb0ff9f1c29bcbd09eafc10644c8b847765db2',
      remote_sha: 'a886a39905c7d24b51cb7d9cf360dc9bc73eac5e',
      dirty_count: 0,
      sync_state: 'AHEAD',
      ahead_count: 4,
      behind_count: 0,
    },
  };
  mockResp = {
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: null,
    head_sha: '30bb0ff9f1c29bcbd09eafc10644c8b847765db2',
    base_ref: 'origin/master',
    base_sha: 'a886a39905c7d24b51cb7d9cf360dc9bc73eac5e',
    total_files: 5,
    total_additions: 1244,
    total_deletions: 88,
    files: [{ path: 'frontend/index.html', status: 'MODIFIED', additions: 4, deletions: 4 }],
  };
  await hooks.openWorkspaceGitDiffModal(wsId, { scope: 'data', mode: 'unpushed' });
  assert.ok(summaryEl.innerHTML.includes('共 <b class="badge-mono text-slate-900">5</b> 个变更文件'));
  assert.ok(summaryEl.innerHTML.includes('含 ↑4 待推送提交'));
  assert.ok(
    summaryEl.innerHTML.includes('当前差异覆盖本地领先远端的 4 个待推送提交（去重后共 5 个变更文件）')
  );
  assert.ok(!summaryEl.innerHTML.includes('及工作树未提交改动'));

  // 2. dirty_count > 0 adds worktree clause to tooltip
  hooks.state.wsGitStatusById[wsId].data_repo.dirty_count = 2;
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(
    summaryEl.innerHTML.includes(
      '当前差异覆盖本地领先远端的 4 个待推送提交及工作树未提交改动（去重后共 5 个变更文件）'
    )
  );

  // 3. Stale head_sha, stale base_sha, or CONTROL_CACHE suppresses badge
  hooks.state.wsGitStatusById[wsId].data_repo.head_sha = 'deadbeef0000';
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  hooks.state.wsGitStatusById[wsId].data_repo.head_sha = '30bb0ff9f1c29bcbd09eafc10644c8b847765db2';
  hooks.state.wsGitStatusById[wsId].data_repo.remote_sha = 'deadbeef1111';
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  hooks.state.wsGitStatusById[wsId].data_repo.remote_sha = 'a886a39905c7d24b51cb7d9cf360dc9bc73eac5e';
  hooks.state.wsGitStatusById[wsId].data_repo.source = 'CONTROL_CACHE';
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  // 4. DIVERGED with matching live SHAs displays commit divergence hint
  hooks.state.wsGitStatusById[wsId].data_repo.source = 'AGENT_LIVE';
  hooks.state.wsGitStatusById[wsId].data_repo.sync_state = 'DIVERGED';
  hooks.state.wsGitStatusById[wsId].data_repo.ahead_count = 2;
  hooks.state.wsGitStatusById[wsId].data_repo.behind_count = 3;
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(summaryEl.innerHTML.includes('分叉 ↑2/↓3 提交'));
  assert.ok(summaryEl.innerHTML.includes('当前分支与远端分叉（领先 2 / 落后 3 个提交）'));

  // 5. Switching to working_tree or last_commit hides the commit hint
  hooks.gitDiffState.mode = 'working_tree';
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('分叉 ↑2/↓3 提交'));
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  hooks.gitDiffState.mode = 'last_commit';
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('分叉 ↑2/↓3 提交'));
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  // 6. MULTI_SUBDIR matches strictly by repo_id without leaking sibling ahead_count
  hooks.gitDiffState.mode = 'unpushed';
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    data_repo: {
      scope: 'DATA',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      head_sha: 'aaaa1111',
      remote_sha: 'bbbb2222',
      sync_state: 'AHEAD',
      ahead_count: 99,
    },
    data_repos: [
      {
        repo_id: 'repo-a',
        sync_policy: 'AUTO_COMMIT_PUSH',
        status: {
          scope: 'DATA',
          enabled: true,
          source: 'AGENT_LIVE',
          is_git_repo: true,
          head_sha: 'aaaa1111',
          remote_sha: 'bbbb2222',
          dirty_count: 0,
          sync_state: 'AHEAD',
          ahead_count: 3,
        },
      },
      {
        repo_id: 'repo-b',
        sync_policy: 'AUTO_COMMIT_PUSH',
        status: {
          scope: 'DATA',
          enabled: true,
          source: 'AGENT_LIVE',
          is_git_repo: true,
          head_sha: 'aaaa1111',
          remote_sha: 'bbbb2222',
          dirty_count: 0,
          sync_state: 'AHEAD',
          ahead_count: 7,
        },
      },
    ],
  };
  hooks.gitDiffState.repoId = 'repo-a';
  hooks.gitDiffState.filesResp = {
    ...mockResp,
    repo_id: 'repo-a',
    head_sha: 'aaaa1111',
    base_sha: 'bbbb2222',
  };
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(summaryEl.innerHTML.includes('含 ↑3 待推送提交'));
  assert.ok(!summaryEl.innerHTML.includes('↑7'));
  assert.ok(!summaryEl.innerHTML.includes('↑99'));

  // Missing or unmatched repo_id must not leak sibling or aggregate data_repo
  hooks.gitDiffState.repoId = '';
  hooks.gitDiffState.filesResp = {
    ...mockResp,
    repo_id: '',
    head_sha: 'aaaa1111',
    base_sha: 'bbbb2222',
  };
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));

  hooks.gitDiffState.repoId = 'repo-missing';
  hooks.gitDiffState.filesResp = {
    ...mockResp,
    repo_id: 'repo-missing',
    head_sha: 'aaaa1111',
    base_sha: 'bbbb2222',
  };
  hooks.renderWorkspaceGitDiffModal();
  assert.ok(!summaryEl.innerHTML.includes('待推送提交'));
});

test('multi-repo diff modal filters project dropdown to changed repos, auto-redirects on mode/refresh, handles all-clean, and falls back to wsGitStatusById', async () => {
  let apiHandler = null;
  let pendingSwitchResolve = null;
  const h = createDiffHarness({
    getWorkspaceGitDiffFiles: (wsId, opts) => apiHandler(wsId, opts),
    getWorkspaceGitDiffFile: async (_wsId, opts) => ({
      workspace_id: 'WS-FILTER',
      scope: 'DATA',
      repo_id: opts.repoId || 'dirty-b',
      mode: opts.mode,
      path: opts.path,
      status: 'MODIFIED',
      additions: 1,
      deletions: 0,
      patch: '@@ -1,1 +1,1 @@\n-old\n+new\n',
    }),
  });
  const { hooks, domById, calls } = h;
  const wsId = 'WS-FILTER';
  const repoSel = domById.get('gd-repo-select');
  const summaryEl = domById.get('gd-summary-bar');
  const listEl = domById.get('gd-file-list');
  const bodyEl = domById.get('gd-diff-body');
  const subEl = domById.get('gd-sub');

  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Filter WS',
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        repos: [
          { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH' },
          { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH' },
          { repo_id: 'ro-dirty', mount_path: 'ro-dirty', sync_policy: 'READ_ONLY_PULL' },
        ],
      },
    },
  ];

  // 1. Open scope=data without repoId -> sends repoId:'' and renders only changed repos with counts
  apiHandler = async (_w, opts) => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: opts.repoId || 'dirty-b',
    mode: opts.mode,
    branch: 'master',
    head_sha: 'aaaa1111',
    base_ref: 'HEAD',
    base_sha: 'aaaa1111',
    target_label: '工作树 (含未提交)',
    total_files: opts.repoId === 'ro-dirty' ? 1 : 3,
    total_additions: 4,
    total_deletions: 1,
    files: [{ path: 'src/app.rs', status: 'MODIFIED', additions: 4, deletions: 1 }],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: true, changed_files: 3 },
      { repo_id: 'ro-dirty', mount_path: 'ro-dirty', sync_policy: 'READ_ONLY_PULL', has_changes: true, changed_files: 1 },
    ],
  });
  await hooks.openWorkspaceGitDiffModal(wsId, { scope: 'data' });
  assert.equal(calls.getWorkspaceGitDiffFiles[0].opts.repoId, '');
  assert.equal(hooks.gitDiffState.repoId, 'dirty-b');
  assert.equal(repoSel.disabled, false);
  assert.ok(!repoSel.innerHTML.includes('clean-a'));
  assert.ok(repoSel.innerHTML.includes('dirty-b (3)'));
  assert.ok(repoSel.innerHTML.includes('ro-dirty (1 · 只读)'));
  assert.ok(summaryEl.innerHTML.includes('变更项目 2/3'));

  // 2. Switching between changed repos keeps filtered dropdown intact (no clean-a flicker) during in-flight fetch
  apiHandler = () =>
    new Promise(resolve => {
      pendingSwitchResolve = resolve;
    });
  repoSel.value = 'ro-dirty';
  repoSel.dispatch('change');
  assert.ok(!repoSel.innerHTML.includes('clean-a'));
  assert.ok(repoSel.innerHTML.includes('dirty-b (3)'));
  assert.ok(repoSel.innerHTML.includes('ro-dirty (1 · 只读)'));
  pendingSwitchResolve({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: 'ro-dirty',
    mode: 'working_tree',
    total_files: 1,
    files: [{ path: 'README.md', status: 'MODIFIED', additions: 1, deletions: 0 }],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: true, changed_files: 3 },
      { repo_id: 'ro-dirty', mount_path: 'ro-dirty', sync_policy: 'READ_ONLY_PULL', has_changes: true, changed_files: 1 },
    ],
  });
  await new Promise(r => setTimeout(r, 0));

  // 3. Refresh after current repo becomes clean auto-redirects to remaining changed repo in 1 hop
  const prevLen = calls.getWorkspaceGitDiffFiles.length;
  apiHandler = async (_w, opts) => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: opts.repoId || 'dirty-b',
    mode: opts.mode,
    total_files: opts.repoId === 'dirty-b' ? 2 : 0,
    files:
      opts.repoId === 'dirty-b'
        ? [{ path: 'src/b.rs', status: 'MODIFIED', additions: 2, deletions: 0 }]
        : [],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: true, changed_files: 2 },
      { repo_id: 'ro-dirty', mount_path: 'ro-dirty', sync_policy: 'READ_ONLY_PULL', has_changes: false, changed_files: 0 },
    ],
  });
  await hooks.loadWorkspaceGitDiffFiles({ preferredPath: 'README.md', fromRefresh: true });
  assert.equal(calls.getWorkspaceGitDiffFiles.length - prevLen, 2);
  assert.equal(hooks.gitDiffState.repoId, 'dirty-b');
  assert.ok(!repoSel.innerHTML.includes('ro-dirty'));
  assert.ok(repoSel.innerHTML.includes('dirty-b (2)'));
  assert.ok(summaryEl.innerHTML.includes('变更项目 1/3'));

  // 4. [F-01]: All-clean state after refresh with non-empty selectedPath clears selectedPath,
  //    disables #gd-open-explorer-btn, disables #gd-repo-select with 0/3 copy, and renders empty notice.
  assert.equal(hooks.gitDiffState.selectedPath, 'src/b.rs');
  apiHandler = async () => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: 'clean-a',
    mode: 'working_tree',
    total_files: 0,
    files: [],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'ro-dirty', mount_path: 'ro-dirty', sync_policy: 'READ_ONLY_PULL', has_changes: false, changed_files: 0 },
    ],
  });
  await hooks.loadWorkspaceGitDiffFiles({
    preferredPath: hooks.gitDiffState.selectedPath,
    preferredOldPath: 'src/old_b.rs',
    fromRefresh: true,
  });
  assert.equal(hooks.gitDiffState.repoId, '');
  assert.equal(hooks.gitDiffState.selectedPath, '');
  assert.equal(hooks.gitDiffState.selectedOldPath, '');
  assert.equal(domById.get('gd-open-explorer-btn').disabled, true);
  assert.equal(repoSel.disabled, true);
  assert.ok(repoSel.innerHTML.includes('无变更项目 (0/3)'));
  assert.ok(summaryEl.innerHTML.includes('变更项目 0/3'));
  assert.ok(subEl.textContent.includes('全部 3 个项目均无文件变化'));
  assert.ok(listEl.innerHTML.includes('全部 3 个项目均无变更文件'));
  assert.ok(bodyEl.innerHTML.includes('全部 3 个项目均无变更文件'));

  // 4b. [F-01]: Error catch branch also clears stale selectedPath/selectedOldPath and disables open button
  hooks.gitDiffState.selectedPath = 'src/stale.rs';
  hooks.gitDiffState.selectedOldPath = 'src/old_stale.rs';
  apiHandler = async () => {
    throw new Error('network boom');
  };
  await hooks.loadWorkspaceGitDiffFiles({
    preferredPath: hooks.gitDiffState.selectedPath,
    preferredOldPath: hooks.gitDiffState.selectedOldPath,
    fromRefresh: true,
  });
  assert.equal(hooks.gitDiffState.selectedPath, '');
  assert.equal(hooks.gitDiffState.selectedOldPath, '');
  assert.equal(domById.get('gd-open-explorer-btn').disabled, true);

  // 4c. [F-02]: Partial unavailable repo_summaries never misreports green 0/N or all-clean
  apiHandler = async () => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: 'clean-a',
    mode: 'unpushed',
    total_files: 0,
    files: [],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      {
        repo_id: 'new-branch-b',
        mount_path: 'new-branch-b',
        sync_policy: 'AUTO_COMMIT_PUSH',
        has_changes: false,
        changed_files: 0,
        unavailable_reason: '当前分支尚未关联远端追踪分支 <script>x</script>',
      },
    ],
  });
  hooks.gitDiffState.mode = 'unpushed';
  await hooks.loadWorkspaceGitDiffFiles({ fromRefresh: true });
  const partialInfo = hooks.getGitDiffRepoSelectorInfo(wsId, 'unpushed');
  assert.equal(partialInfo.unavailableRepos.length, 1);
  assert.equal(repoSel.disabled, true);
  assert.ok(repoSel.innerHTML.includes('无变更 (1 仓无法比对)'));
  assert.ok(summaryEl.innerHTML.includes('1 仓无法比对'));
  assert.ok(!summaryEl.innerHTML.includes('变更项目 0/2'));
  assert.ok(summaryEl.innerHTML.includes('new-branch-b'));
  assert.ok(!summaryEl.innerHTML.includes('<script>'));
  assert.ok(subEl.textContent.includes('无已确认变更项目（1/2 仓无法比对）'));
  assert.ok(!subEl.textContent.includes('全部 2 个项目均无'));
  assert.ok(!listEl.innerHTML.includes('全部 2 个项目均无变更文件'));
  assert.ok(!bodyEl.innerHTML.includes('全部 2 个项目均无变更文件'));
  assert.ok(bodyEl.innerHTML.includes('new-branch-b'));
  assert.ok(!bodyEl.innerHTML.includes('<script>'));

  // 4d. [F-02]: Mixed changed + unavailable shows BOTH 变更项目 1/3 and 1 仓无法比对
  apiHandler = async (_w, opts) => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: opts.repoId || 'dirty-b',
    mode: 'unpushed',
    total_files: 2,
    files: [{ path: 'src/b.rs', status: 'MODIFIED', additions: 2, deletions: 0 }],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: true, changed_files: 2 },
      {
        repo_id: 'ro-dirty',
        mount_path: 'ro-dirty',
        sync_policy: 'READ_ONLY_PULL',
        has_changes: false,
        changed_files: 0,
        unavailable_reason: '数据子仓尚未在节点检出',
      },
    ],
  });
  await hooks.loadWorkspaceGitDiffFiles();
  assert.equal(repoSel.disabled, false);
  assert.ok(repoSel.innerHTML.includes('dirty-b (2)'));
  assert.ok(!repoSel.innerHTML.includes('ro-dirty'));
  assert.ok(summaryEl.innerHTML.includes('变更项目 1/3'));
  assert.ok(summaryEl.innerHTML.includes('1 仓无法比对'));
  hooks.gitDiffState.mode = 'working_tree';

  // 5. Mode switch auto-redirect single-hop guard (no infinite loop even if backend summaries disagree)
  const loopStart = calls.getWorkspaceGitDiffFiles.length;
  hooks.gitDiffState.repoId = 'clean-a';
  apiHandler = async (_w, opts) => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: opts.repoId === 'dirty-b' ? 'clean-a' : 'clean-a',
    mode: opts.mode,
    total_files: 0,
    files: [],
    repo_summaries: [
      { repo_id: 'clean-a', mount_path: 'clean-a', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: false, changed_files: 0 },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', sync_policy: 'AUTO_COMMIT_PUSH', has_changes: true, changed_files: 1 },
    ],
  });
  await hooks.loadWorkspaceGitDiffFiles();
  assert.equal(calls.getWorkspaceGitDiffFiles.length - loopStart, 2);

  // 6. Legacy Agent fallback (no repo_summaries) filters via reliable AGENT_LIVE wsGitStatusById
  hooks.closeModal('ws-git-diff-modal');
  assert.equal(hooks.gitDiffState.repoSummaries.length, 0);
  assert.equal(hooks.gitDiffState.repoSummariesWsId, null);
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    data_repos: [
      { repo_id: 'clean-a', mount_path: 'clean-a', enabled: true, status: { source: 'AGENT_LIVE', dirty_count: 0, sync_state: 'IN_SYNC' } },
      { repo_id: 'dirty-b', mount_path: 'dirty-b', enabled: true, status: { source: 'AGENT_LIVE', dirty_count: 4, sync_state: 'IN_SYNC' } },
      { repo_id: 'ro-dirty', mount_path: 'ro-dirty', enabled: true, status: { source: 'AGENT_LIVE', dirty_count: 0, sync_state: 'AHEAD', ahead_count: 1 } },
    ],
  };
  const wtInfo = hooks.getGitDiffRepoSelectorInfo(wsId, 'working_tree');
  assert.equal(wtInfo.hasAuthoritative, false);
  assert.equal(wtInfo.hasStatusFallback, true);
  assert.equal(wtInfo.changedRepos.length, 1);
  assert.equal(wtInfo.changedRepos[0].repo_id, 'dirty-b');
  assert.equal(wtInfo.changedRepos[0].changed_files, 4);

  const unpInfo = hooks.getGitDiffRepoSelectorInfo(wsId, 'unpushed');
  assert.equal(unpInfo.changedRepos.length, 2);
  assert.equal(unpInfo.changedRepos[1].repo_id, 'ro-dirty');
  assert.equal(unpInfo.changedRepos[1].countUnknown, true);

  // 6b. [F-03]: CONTROL_CACHE / DISABLED / is_git_repo=false / error must NOT trigger hasStatusFallback or disable #gd-repo-select
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    data_repos: [
      {
        repo_id: 'clean-a',
        mount_path: 'clean-a',
        enabled: true,
        status: {
          source: 'CONTROL_CACHE',
          is_git_repo: true,
          dirty_count: 0,
          has_uncommitted_changes: false,
          sync_state: 'UNKNOWN',
          dirty_sample: [],
        },
      },
      {
        repo_id: 'dirty-b',
        mount_path: 'dirty-b',
        enabled: true,
        status: {
          source: 'CONTROL_CACHE',
          is_git_repo: true,
          dirty_count: 0,
          has_uncommitted_changes: false,
          sync_state: 'UNKNOWN',
          dirty_sample: [],
        },
      },
      {
        repo_id: 'ro-dirty',
        mount_path: 'ro-dirty',
        enabled: true,
        status: {
          source: 'CONTROL_CACHE',
          is_git_repo: true,
          dirty_count: 0,
          has_uncommitted_changes: false,
          sync_state: 'UNKNOWN',
          dirty_sample: [],
        },
      },
    ],
  };
  const cacheWtInfo = hooks.getGitDiffRepoSelectorInfo(wsId, 'working_tree');
  assert.equal(cacheWtInfo.hasStatusFallback, false);
  assert.equal(cacheWtInfo.changedRepos.length, 3);
  apiHandler = async () => ({
    workspace_id: wsId,
    scope: 'DATA',
    repo_id: 'clean-a',
    mode: 'working_tree',
    total_files: 0,
    files: [],
  });
  await hooks.openWorkspaceGitDiffModal(wsId, { scope: 'data' });
  assert.equal(repoSel.disabled, false);
  assert.ok(repoSel.innerHTML.includes('clean-a'));
  assert.ok(repoSel.innerHTML.includes('dirty-b'));
  assert.ok(repoSel.innerHTML.includes('ro-dirty'));
  hooks.closeModal('ws-git-diff-modal');

  for (const badStatus of [
    { source: 'DISABLED', dirty_count: 0, has_uncommitted_changes: false, sync_state: 'UNKNOWN', dirty_sample: [] },
    { source: 'AGENT_LIVE', is_git_repo: false, dirty_count: 0, has_uncommitted_changes: false, sync_state: 'UNKNOWN', dirty_sample: [] },
    { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, has_uncommitted_changes: false, sync_state: 'IN_SYNC', error: 'git failed', dirty_sample: [] },
  ]) {
    hooks.state.wsGitStatusById[wsId] = {
      layout_mode: 'MULTI_SUBDIR',
      data_repos: [
        { repo_id: 'clean-a', mount_path: 'clean-a', enabled: true, status: badStatus },
        { repo_id: 'dirty-b', mount_path: 'dirty-b', enabled: true, status: { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, sync_state: 'IN_SYNC' } },
        { repo_id: 'ro-dirty', mount_path: 'ro-dirty', enabled: true, status: { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, sync_state: 'IN_SYNC' } },
      ],
    };
    assert.equal(hooks.getGitDiffRepoSelectorInfo(wsId, 'working_tree').hasStatusFallback, false);
  }

  // 6c. [F-03]: Ambiguous unpushed sync_states (UNKNOWN / REMOTE_UNREACHABLE / NO_TRACKING_REF / DETACHED_HEAD)
  //     must NOT be treated as confirmed clean in unpushed fallback mode.
  for (const ambState of ['UNKNOWN', 'REMOTE_UNREACHABLE', 'NO_TRACKING_REF', 'DETACHED_HEAD']) {
    hooks.state.wsGitStatusById[wsId] = {
      layout_mode: 'MULTI_SUBDIR',
      data_repos: [
        { repo_id: 'clean-a', mount_path: 'clean-a', enabled: true, status: { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, sync_state: 'IN_SYNC' } },
        { repo_id: 'dirty-b', mount_path: 'dirty-b', enabled: true, status: { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, sync_state: ambState } },
        { repo_id: 'ro-dirty', mount_path: 'ro-dirty', enabled: true, status: { source: 'AGENT_LIVE', is_git_repo: true, dirty_count: 0, sync_state: 'IN_SYNC' } },
      ],
    };
    const ambInfo = hooks.getGitDiffRepoSelectorInfo(wsId, 'unpushed');
    assert.equal(ambInfo.hasStatusFallback, false, `ambiguous unpushed state ${ambState} must disable fallback`);
    assert.equal(ambInfo.changedRepos.length, 3);
  }
});
