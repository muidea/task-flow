import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');
const apiCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/api.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');
const appCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');

function createHarness() {
  const domById = new Map();
  const docListeners = new Map();
  const timers = new Map();
  let nextTimerId = 1;
  const copiedTexts = [];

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

  function createEl(tagName = 'div', id = '') {
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      attributes: {},
      style: {},
      value: '',
      checked: false,
      disabled: false,
      scrollTop: 0,
      scrollHeight: 200,
      clientHeight: 100,
      children: [],
      _innerHTML: '',
      _textContent: '',
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(html) {
        this._innerHTML = String(html ?? '');
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
      },
      removeAttribute(k) {
        delete this.attributes[k];
      },
      appendChild(child) {
        this.children.push(child);
        return child;
      },
      remove() {},
      focus() {},
      select() {},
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
      classList: null,
    };
    el.classList = makeClassList(el);
    return el;
  }

  function ensureEl(id, tag = 'div', cls = '') {
    if (!domById.has(id)) {
      const el = createEl(tag, id);
      el.className = cls;
      domById.set(id, el);
    }
    return domById.get(id);
  }

  [
    'toast-box',
    'fe-main-card',
    'fe-content-scroll',
    'fe-tree-scroll',
    'fe-tree-footer',
    'fe-breadcrumbs',
    'fe-quick-jump',
    'fe-scope-hint',
    'fe-source-pill',
    'fe-sync-banner',
    'fe-ws-git-bar',
    'fe-data-git-bar',
    'fe-file-op-modal',
    'fe-conflict-modal',
    'fe-file-share-modal',
    'fe-share-file-sub',
    'fe-file-share-body',
    'fe-share-status-banner',
    'fe-share-link-box',
    'fe-share-url-input',
    'fe-share-copy-btn',
    'fe-share-copy-dl-btn',
    'fe-share-open-link',
    'fe-share-link-meta',
    'fe-share-ttl-select',
    'fe-share-regenerate-btn',
    'fe-share-active-count',
    'fe-share-revoke-all-btn',
    'fe-share-list',
    'md-preview-modal',
    'ws-file-preview-modal',
    'ws-git-diff-modal',
    'confirm-modal',
    'ws-detail-backdrop',
    'context-drawer-backdrop',
    'host-drawer-backdrop',
    'update-jobs-drawer-backdrop',
    'tab-workspace-files',
  ].forEach(id => ensureEl(id, 'div', id.includes('modal') ? 'hidden' : ''));
  for (const m of indexHtmlRaw.matchAll(/\bid="(fe-[a-z0-9-]+)"/gi)) {
    const id = m[1];
    ensureEl(id, id.includes('select') ? 'select' : 'div', id.includes('modal') ? 'hidden' : '');
  }
  ensureEl('fe-share-ttl-select', 'select', '').value = '86400';

  const document = {
    body: createEl('body', 'body'),
    documentElement: createEl('html', 'html'),
    hidden: false,
    activeElement: null,
    getElementById(id) {
      return domById.get(id) || null;
    },
    createElement(tag) {
      return createEl(tag);
    },
    querySelector() {
      return null;
    },
    querySelectorAll() {
      return [];
    },
    addEventListener(type, fn) {
      if (!docListeners.has(type)) docListeners.set(type, []);
      docListeners.get(type).push(fn);
    },
    removeEventListener(type, fn) {
      const list = docListeners.get(type);
      if (!list) return;
      const idx = list.indexOf(fn);
      if (idx >= 0) list.splice(idx, 1);
    },
    execCommand() {
      return true;
    },
  };

  const sandbox = {
    console,
    document,
    window: {
      location: { origin: 'http://127.0.0.1:19080', hash: '#/workspaces/WS-1/files', protocol: 'http:', host: '127.0.0.1:19080' },
      isSecureContext: true,
      innerWidth: 1280,
      innerHeight: 800,
      addEventListener() {},
      removeEventListener() {},
      scrollTo() {},
    },
    navigator: {
      clipboard: {
        writeText: async text => {
          copiedTexts.push(String(text));
        },
      },
    },
    location: { origin: 'http://127.0.0.1:19080', hash: '#/workspaces/WS-1/files', protocol: 'http:', host: '127.0.0.1:19080' },
    history: { replaceState() {} },
    localStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    sessionStorage: { getItem: () => null, setItem() {}, removeItem() {} },
    URL,
    URLSearchParams,
    Blob,
    Event: class { constructor(type) { this.type = type; } },
    KeyboardEvent: class { constructor(type, opts = {}) { this.type = type; Object.assign(this, opts); } },
    setTimeout(fn, ms) {
      const id = nextTimerId++;
      timers.set(id, { fn, ms });
      return id;
    },
    clearTimeout(id) {
      timers.delete(id);
    },
    setInterval() { return 1; },
    clearInterval() {},
    requestAnimationFrame(fn) { fn(); return 1; },
    cancelAnimationFrame() {},
    fetch: async () => ({ ok: true, status: 200, headers: new Map(), json: async () => ({}), text: async () => '' }),
    getComputedStyle: () => ({}),
    matchMedia: () => ({ matches: false, addEventListener() {} }),
    Chart: class {},
    mermaid: undefined,
  };
  sandbox.window.document = document;
  sandbox.window.navigator = sandbox.navigator;
  sandbox.globalThis = sandbox;

  const ctx = vm.createContext(sandbox);
  const stripModules = src =>
    src
      .replace(/^\s*import\s+[^;]+;\s*$/gm, '')
      .replace(/\bexport\s+(?=(?:async\s+)?(?:function|class|const|let|var)\b)/g, '');
  vm.runInContext(
    `${stripModules(apiCodeRaw)}\n${stripModules(draftsCodeRaw)}\n${stripModules(appCodeRaw)}\n` +
      `globalThis.__hooks = { TaskFlowApiClient, state, feState, api, openModal, closeModal, renderWorkspaceFilesView, teardownWorkspaceFilesView, openWorkspaceFileShareModal, createAndDisplayFileShare, revokeSingleFileShare, revokeAllFileShares, feIsBlockedSharePath, resolveFileShareFullUrl, resetFeFileShareModalState, renderFeFileShareModal };`,
    ctx
  );

  function dispatchDocEvent(ev) {
    const list = docListeners.get(ev.type) || [];
    for (const fn of list) {
      fn(ev);
    }
  }

  return { hooks: sandbox.__hooks, domById, copiedTexts, dispatchDocEvent, sandbox };
}

test('file share modal HTML anchors, initial hidden state, CSP zero-inline, and dismissLayers order', () => {
  const modalMatch = indexHtmlRaw.match(/<div\s+id="fe-file-share-modal"[^>]*>/);
  assert.ok(modalMatch, 'index.html must contain #fe-file-share-modal');
  const classMatch = modalMatch[0].match(/class="([^"]*)"/);
  assert.ok(classMatch);
  const classes = classMatch[1].split(/\s+/);
  assert.ok(classes.includes('hidden'), '#fe-file-share-modal must start hidden');
  assert.equal(classes.includes('flex'), false, '#fe-file-share-modal must not start with flex');

  for (const id of [
    'fe-share-file-sub',
    'fe-file-share-body',
    'fe-share-status-banner',
    'fe-share-link-box',
    'fe-share-url-input',
    'fe-share-copy-btn',
    'fe-share-copy-dl-btn',
    'fe-share-open-link',
    'fe-share-link-meta',
    'fe-share-ttl-select',
    'fe-share-regenerate-btn',
    'fe-share-active-count',
    'fe-share-revoke-all-btn',
    'fe-share-list',
  ]) {
    assert.ok(indexHtmlRaw.includes(`id="${id}"`), `missing #${id} in index.html`);
  }

  const ws = '[ ' + String.fromCharCode(9, 10, 13) + ']';
  const inlineRe = new RegExp('<[a-z][^>]*' + ws + '+on[a-z]+' + ws + '*=', 'i');
  for (const [label, src] of [
    ['index.html', indexHtmlRaw],
    ['api.js', apiCodeRaw],
    ['app.js', appCodeRaw],
  ]) {
    assert.equal(inlineRe.test(src), false, `inline event handler forbidden in ${label}`);
  }

  const dlStart = appCodeRaw.indexOf('const dismissLayers = [');
  const dlEnd = appCodeRaw.indexOf('];', dlStart);
  const dlBlock = appCodeRaw.slice(dlStart, dlEnd);
  const idxBind = dlBlock.indexOf("id: 'resource-refs-drawer'");
  const idxShare = dlBlock.indexOf("id: 'fe-file-share-modal'");
  const idxConflict = dlBlock.indexOf("id: 'fe-conflict-modal'");
  assert.ok(
    idxBind > 0 && idxShare > idxBind && idxConflict > idxShare,
    `dismissLayers order invalid: bind=${idxBind}, share=${idxShare}, conflict=${idxConflict}`
  );
});

test('TaskFlowApiClient file share methods build exact paths, query params, and bodies', async () => {
  const { hooks, sandbox } = createHarness();
  const calls = [];
  sandbox.fetch = async (url, opts = {}) => {
    calls.push({ url: String(url), method: opts.method || 'GET', body: opts.body ? JSON.parse(opts.body) : null });
    return {
      ok: true,
      status: 200,
      headers: { get: () => 'application/json' },
      json: async () => ({ ok: true }),
      text: async () => JSON.stringify({ ok: true }),
    };
  };

  const client = new hooks.TaskFlowApiClient('http://127.0.0.1:19080/api/v1');
  client.adminToken = 'adm-1';

  await client.createWorkspaceFileShare('WS/1', {
    path: 'docs/a.md',
    scope: 'data',
    repoId: 'repo-1',
    source: 'live',
    ttlSecs: 3600,
  });
  await client.listWorkspaceFileShares('WS/1', {
    path: 'docs/a.md',
    scope: 'data',
    repoId: 'repo-1',
    includeInactive: true,
  });
  await client.revokeWorkspaceFileShare('WS/1', 'FSH-ABCD123456');

  assert.equal(calls.length, 3);
  assert.equal(calls[0].method, 'POST');
  assert.equal(calls[0].url, 'http://127.0.0.1:19080/api/v1/workspaces/WS%2F1/files/shares');
  assert.deepEqual(calls[0].body, {
    path: 'docs/a.md',
    scope: 'data',
    source: 'live',
    ttl_secs: 3600,
    repo_id: 'repo-1',
  });
  assert.equal(calls[1].method, 'GET');
  assert.ok(calls[1].url.includes('/workspaces/WS%2F1/files/shares?'));
  assert.ok(calls[1].url.includes('path=docs%2Fa.md'));
  assert.ok(calls[1].url.includes('scope=data'));
  assert.ok(calls[1].url.includes('repo_id=repo-1'));
  assert.ok(calls[1].url.includes('include_inactive=true'));
  assert.equal(calls[2].method, 'DELETE');
  assert.equal(
    calls[2].url,
    'http://127.0.0.1:19080/api/v1/workspaces/WS%2F1/files/shares/FSH-ABCD123456'
  );
  assert.ok(hooks.feIsBlockedSharePath('workspace', '.taskflow/runtime/resources.json'));
  assert.ok(hooks.feIsBlockedSharePath('workspace', '.taskflow/runtime_state.json'));
  assert.ok(hooks.feIsBlockedSharePath('tmp', 'runtime/ssh/config'));
  assert.equal(hooks.feIsBlockedSharePath('workspace', 'docs/spec.md'), false);
});

test('file explorer renders share buttons on files only and hides for editing or blocked paths', () => {
  const { hooks, domById } = createHarness();
  const { state, feState } = hooks;
  state.allWorkspaces = [
    {
      workspace_id: 'WS-1',
      name: 'Alpha',
      work_dir: 'WS-1',
      status: 'IDLE',
      git_source: { kind: 'BUILTIN_MANAGED', base_ref: 'main' },
    },
  ];
  feState.open = true;
  feState.wsId = 'WS-1';
  feState.scope = 'workspace';
  feState.treeData = { source: 'AGENT_LIVE', can_edit: true };

  // Directory listing: regular file gets share button; dir and blocked runtime file do not.
  feState.selectedPath = '';
  feState.dirCache[''] = {
    entries: [
      { path: 'docs', name: 'docs', is_dir: true, zone: 'workspace', size_bytes: 0 },
      { path: 'docs/report.md', name: 'report.md', is_dir: false, zone: 'workspace', size_bytes: 120 },
      { path: '.taskflow/runtime/resources.json', name: 'resources.json', is_dir: false, zone: 'system', size_bytes: 12 },
    ],
    total: 3,
    hasMore: false,
    nextOffset: 3,
    loading: false,
    error: null,
  };
  hooks.renderWorkspaceFilesView();
  const dirHtml = domById.get('fe-content-scroll').innerHTML;
  assert.ok(dirHtml.includes('data-fe-share="docs/report.md"'), 'file row must render share button');
  assert.equal(dirHtml.includes('data-fe-share="docs"'), false, 'directory row must not render share button');
  assert.equal(
    dirHtml.includes('data-fe-share=".taskflow/runtime/resources.json"'),
    false,
    'blocked runtime file must not render share button'
  );

  // File preview bar: visible when viewing normal file, hidden while editing.
  feState.selectedPath = 'docs/report.md';
  feState.contentLoading = false;
  feState.contentError = null;
  feState.contentData = {
    path: 'docs/report.md',
    zone: 'workspace',
    size_bytes: 120,
    mime_type: 'text/markdown; charset=utf-8',
    is_binary: false,
    truncated: false,
    content: '# Hello',
  };
  feState.editing = false;
  hooks.renderWorkspaceFilesView();
  const previewHtml = domById.get('fe-content-scroll').innerHTML;
  assert.ok(previewHtml.includes('id="fe-share-file-btn"'), 'preview bar must show share button');
  assert.ok(previewHtml.includes('data-fe-share="docs/report.md"'));

  feState.editing = true;
  feState.editPath = 'docs/report.md';
  feState.editDraft = '# Hello';
  feState.editOriginal = '# Hello';
  hooks.renderWorkspaceFilesView();
  assert.equal(
    domById.get('fe-content-scroll').innerHTML.includes('id="fe-share-file-btn"'),
    false,
    'share button must hide while editing'
  );
});

test('one-click share modal creates, copies, lists, revokes, resets scrollTop, guards busy close & stale reqSeq', async () => {
  const { hooks, domById, copiedTexts, dispatchDocEvent } = createHarness();
  const { feState, state, api } = hooks;
  feState.open = true;
  feState.wsId = 'WS-1';
  feState.scope = 'workspace';
  feState.requestedSource = 'auto';

  const bodyEl = domById.get('fe-file-share-body');
  bodyEl.scrollTop = 180;

  let createCall = 0;
  let resolveSlowCreate;
  const revokedIds = [];
  api.createWorkspaceFileShare = async (wsId, payload) => {
    createCall++;
    if (createCall === 3) {
      return new Promise(resolve => {
        resolveSlowCreate = resolve;
      });
    }
    const id = createCall === 1 ? 'FSH-AAA111' : 'FSH-BBB222';
    return {
      share: {
        share_id: id,
        workspace_id: wsId,
        scope: payload.scope,
        path: payload.path,
        source: payload.source,
        created_at: '2026-12-30T05:00:00Z',
        expires_at: '2026-12-31T05:00:00Z',
        access_count: createCall - 1,
        active: true,
      },
      token: `tok_${id}`,
      share_path: `/share/files/tok_${id}`,
      share_url: `http://fallback/share/files/tok_${id}`,
      download_url: `http://fallback/share/files/tok_${id}?download=1`,
    };
  };
  api.listWorkspaceFileShares = async () => ({
    shares: [
      {
        share_id: 'FSH-AAA111',
        workspace_id: 'WS-1',
        scope: 'workspace',
        path: 'docs/report.md',
        created_at: '2026-12-30T05:00:00Z',
        expires_at: '2026-12-31T05:00:00Z',
        access_count: 2,
        active: true,
      },
    ],
  });
  api.revokeWorkspaceFileShare = async (_wsId, shareId) => {
    revokedIds.push(shareId);
    return { share_id: shareId, active: false };
  };

  await hooks.openWorkspaceFileShareModal('docs/report.md');
  assert.equal(bodyEl.scrollTop, 0, 'opening modal must reset scrollTop');
  assert.equal(domById.get('fe-file-share-modal').classList.contains('hidden'), false);
  assert.equal(
    domById.get('fe-share-url-input').value,
    'http://127.0.0.1:19080/share/files/tok_FSH-AAA111'
  );
  assert.equal(copiedTexts[0], 'http://127.0.0.1:19080/share/files/tok_FSH-AAA111');
  assert.equal(
    domById.get('fe-share-open-link').getAttribute('href'),
    'http://127.0.0.1:19080/share/files/tok_FSH-AAA111'
  );
  assert.equal(domById.get('fe-share-active-count').textContent, '(1)');
  assert.ok(domById.get('fe-share-list').innerHTML.includes('FSH-AAA111'));

  // TTL regenerate
  state.feFileShare.ttlSecs = 3600;
  await hooks.createAndDisplayFileShare({ autoCopy: true });
  assert.equal(copiedTexts[1], 'http://127.0.0.1:19080/share/files/tok_FSH-BBB222');

  // Revoke single
  await hooks.revokeSingleFileShare('FSH-AAA111');
  assert.deepEqual(revokedIds, ['FSH-AAA111']);
  assert.equal(domById.get('fe-share-active-count').textContent, '(0)');

  // Busy close guard & Escape dismissal when idle
  const slowPromise = hooks.createAndDisplayFileShare({ autoCopy: false });
  assert.equal(state.feFileShare.creating, true);
  hooks.closeModal('fe-file-share-modal');
  assert.equal(
    domById.get('fe-file-share-modal').classList.contains('hidden'),
    false,
    'closeModal must block closing while creating share'
  );

  // Teardown cancels stale response and closes modal
  hooks.teardownWorkspaceFilesView();
  assert.equal(domById.get('fe-file-share-modal').classList.contains('hidden'), true);
  assert.equal(state.feFileShare.open, false);
  resolveSlowCreate({
    share: { share_id: 'FSH-STALE', workspace_id: 'WS-1', expires_at: '2026-12-31T05:00:00Z' },
    token: 'tok_stale',
    share_path: '/share/files/tok_stale',
  });
  await slowPromise;
  assert.equal(state.feFileShare.latestShare, null, 'stale share response must be ignored');

  // Escape dismisses modal when idle
  hooks.openModal('fe-file-share-modal');
  state.feFileShare.open = true;
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('fe-file-share-modal').classList.contains('hidden'), true);
});
