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
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createMultiRepoHarness(apiOverrides = {}) {
  const domById = new Map();
  const toasts = [];
  const docListeners = new Map();

  function unescapeHtml(s) {
    return String(s || '')
      .replace(/&#39;/g, "'")
      .replace(/&quot;/g, '"')
      .replace(/&lt;/g, '<')
      .replace(/&gt;/g, '>')
      .replace(/&amp;/g, '&');
  }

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

  function parseHtmlElements(html) {
    const out = [];
    const tagRe = /<(input|button|select|textarea|span|div)\b([^>]*)>/gi;
    let m;
    while ((m = tagRe.exec(String(html || ''))) !== null) {
      const tag = m[1];
      const attrsStr = m[2] || '';
      const idMatch = /\bid="([^"]+)"/.exec(attrsStr);
      const child = createEl(tag, idMatch ? idMatch[1] : '');
      const attrRe = /([a-zA-Z0-9_-]+)="([^"]*)"/g;
      let am;
      while ((am = attrRe.exec(attrsStr)) !== null) {
        child.setAttribute(am[1], unescapeHtml(am[2]));
        if (am[1] === 'value') child.value = unescapeHtml(am[2]);
        if (am[1] === 'class') child.className = am[2];
        if (am[1].startsWith('data-')) {
          const camel = am[1]
            .slice(5)
            .replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
          child.dataset[camel] = unescapeHtml(am[2]);
        }
      }
      const attrsNoQuotes = attrsStr.replace(/"[^"]*"/g, '""');
      if (/(?:^|\s)disabled(?=\s|$)/i.test(attrsNoQuotes)) child.disabled = true;
      if (/(?:^|\s)checked(?=\s|$)/i.test(attrsNoQuotes)) child.checked = true;
      if (idMatch) domById.set(idMatch[1], child);
      out.push(child);
    }
    return out;
  }

  function matchesSelector(el, sel) {
    const s = String(sel || '').trim();
    if (!s) return false;
    if (s.startsWith('#')) return el.id === s.slice(1);
    const attrs = [];
    const re = /\[([a-zA-Z0-9_-]+)(?:="([^"]*)")?\]/g;
    let m;
    while ((m = re.exec(s)) !== null) {
      attrs.push([m[1], m[2]]);
    }
    if (!attrs.length) return false;
    return attrs.every(([k, v]) => {
      const actual = el.getAttribute(k);
      if (v === undefined) return actual !== null;
      return actual === v;
    });
  }

  function createEl(tagName = 'div', id = '') {
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      attributes: {},
      dataset: {},
      style: {},
      _listeners: {},
      value: '',
      checked: false,
      disabled: false,
      options: [],
      children: [],
      _parsed: [],
      _innerHTML: '',
      _textContent: '',
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        this._parsed = parseHtmlElements(this._innerHTML);
      },
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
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
      focus() {},
      setSelectionRange() {},
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
      },
      closest(sel) {
        return matchesSelector(this, sel) ? this : null;
      },
      querySelector(sel) {
        const all = this.querySelectorAll(sel);
        return all.length ? all[0] : null;
      },
      querySelectorAll(sel) {
        const out = [];
        for (const ch of this.children) {
          if (matchesSelector(ch, sel)) out.push(ch);
          if (typeof ch.querySelectorAll === 'function') {
            out.push(...ch.querySelectorAll(sel));
          }
        }
        for (const ch of this._parsed) {
          if (matchesSelector(ch, sel)) out.push(ch);
        }
        return out;
      },
      addEventListener(type, fn) {
        if (!this._listeners[type]) this._listeners[type] = [];
        this._listeners[type].push(fn);
      },
      async dispatchEvent(ev = {}) {
        const evt = { preventDefault() {}, target: this, currentTarget: this, ...ev };
        const res = [];
        for (const fn of this._listeners[evt.type] || []) {
          res.push(fn(evt));
        }
        await Promise.all(res);
      },
    };
    el.classList = makeClassList(el);
    if (id) domById.set(id, el);
    return el;
  }

  for (const id of [
    'toast-box',
    'wc-git-pill',
    'fe-abs-root',
    'fe-act-console',
    'fe-act-context',
    'fe-act-detail',
    'fe-act-migrate',
    'fe-act-patch',
    'fe-act-states',
    'fe-autorefresh-chk',
    'fe-back-to-list-btn',
    'fe-breadcrumbs',
    'fe-collapse-all',
    'fe-conflict-body',
    'fe-conflict-force-btn',
    'fe-conflict-modal',
    'fe-conflict-reload-btn',
    'fe-conflict-sub',
    'fe-content-scroll',
    'fe-copy-path-btn',
    'fe-data-git-bar',
    'fe-file-op-form',
    'fe-file-op-from',
    'fe-file-op-from-wrap',
    'fe-file-op-input',
    'fe-file-op-label',
    'fe-file-op-modal',
    'fe-file-op-submit',
    'fe-file-op-title',
    'fe-fullscreen-btn',
    'fe-hidden-chk',
    'fe-hide-ignored-chk',
    'fe-hide-ignored-wrap',
    'fe-jump-bar',
    'fe-main-card',
    'fe-meta-summary',
    'fe-new-dir-btn',
    'fe-new-file-btn',
    'fe-pane-resizer',
    'fe-refresh-btn',
    'fe-rel-root',
    'fe-scope-mode-badge',
    'fe-scope-switch-wrap',
    'fe-search-clear-btn',
    'fe-source-badge',
    'fe-source-banner',
    'fe-source-switch-wrap',
    'fe-split-container',
    'fe-sync-banner',
    'fe-tree-footer',
    'fe-tree-pane',
    'fe-tree-scroll',
    'fe-tree-search',
    'fe-upload-md-btn',
    'fe-upload-md-input',
    'fe-ws-git-bar',
    'fe-ws-ops-bar',
    'fe-ws-status',
    'fe-ws-switcher',
    'harvest-audit-modal',
    'harvest-audit-modal-body',
    'harvest-audit-ws-badge',
    'confirm-modal',
    'confirm-modal-title',
    'confirm-modal-sub',
    'confirm-modal-msg',
    'confirm-modal-target',
    'confirm-modal-ok',
    'patch-workspace-modal',
    'patch-workspace-form',
    'pm-title',
    'pm-name',
    'pm-work-dir',
    'pm-work-dir-hint',
    'pm-goal',
    'pm-prio',
    'pm-tags',
    'pm-routing-keywords',
    'pm-ret-mode',
    'pm-allow',
    'pm-deny',
    'pm-max-mb',
    'pm-timeout',
    'pm-timeout-secs',
    'pm-timeout-secs-wrap',
    'pm-auto-plan',
    'pm-acp-model',
    'pm-acp-thought-level',
    'pm-ctx-features-list',
    'pm-ctx-manifest-details',
    'pm-ctx-manifest-section',
    'pm-ctx-meta-ver-badge',
    'pm-ctx-open-wizard-btn',
    'pm-ctx-reanchor-kb',
    'pm-ctx-reanchor-turns',
    'pm-ctx-tier0',
    'pm-ctx-tier2',
    'pm-ctx-manifest-err',
    'pm-dryrun-box',
    'pm-dryrun-tbody',
    'pm-res-summary',
    'pm-test-path',
    'pm-allow-wrap',
    'pm-deny-wrap',
    'pm-max-mb-wrap',
    'pm-pds-layout-lock-badge',
    'pm-pds-topology-lock-note',
    'new-workspace-form',
    'cw-defaults-strip',
    'cw-node-compat',
    'cw-work-dir',
    'cw-id',
    'cw-cmd',
    'cw-submit-btn',
    'cw-pds-status-pill',
    'cw-pds-preview-mode-pill',
    'cw-pds-repos-heading',
    'cw-pds-storage-summary',
    'cw-pds-tree-preview',
    'cw-pds-derived-preview',
    'cw-pds-validation-summary',
    'new-ws-node-select',
    'mig-ws-id',
    'mig-ws-badge',
    'mig-target-node',
    'mig-pds-summary',
    'migrations-tbody',
    'audit-stats-strip',
    'audit-pagination',
  ]) {
    createEl('div', id);
  }

  for (const prefix of ['cw', 'pm']) {
    const chk = createEl('input', `${prefix}-pds-enabled`);
    chk.type = 'checkbox';
    const fields = createEl('div', `${prefix}-pds-fields`);
    const singlePanel = createEl('div', `${prefix}-pds-single-panel`);
    const multiPanel = createEl('div', `${prefix}-pds-multi-panel`);
    const bulkDrawer = createEl('div', `${prefix}-pds-bulk-drawer`);
    const bulkText = createEl('textarea', `${prefix}-pds-bulk-text`);
    const reposList = createEl('div', `${prefix}-pds-repos-list`);
    const multiErr = createEl('div', `${prefix}-pds-multi-err`);
    createEl('input', `${prefix}-pds-url`);
    const baseRef = createEl('input', `${prefix}-pds-base-ref`);
    baseRef.value = 'main';
    const policy = createEl('select', `${prefix}-pds-policy`);
    policy.value = 'AUTO_COMMIT_PUSH';
    createEl('input', `${prefix}-pds-cred`);
    createEl('select', `${prefix}-pds-cred-pick`);
    const disk = createEl('input', `${prefix}-pds-disk`);
    disk.value = '0';
    createEl('input', `${prefix}-pds-tags`);
    createEl('input', `${prefix}-pds-clone-depth`);
    createEl('p', `${prefix}-pds-legacy-branch-note`);
    if (prefix === 'pm') createEl('button', 'pm-pds-normalize-branch-btn');

    const bSingle = createEl('button');
    bSingle.setAttribute('data-pds-prefix', prefix);
    bSingle.setAttribute('data-pds-layout-btn', 'SINGLE_ROOT');
    const bMulti = createEl('button');
    bMulti.setAttribute('data-pds-prefix', prefix);
    bMulti.setAttribute('data-pds-layout-btn', 'MULTI_SUBDIR');
    const bAdd = createEl('button');
    bAdd.setAttribute('data-pds-add-repo', prefix);
    const bToggleBulk = createEl('button');
    bToggleBulk.setAttribute('data-pds-toggle-bulk', prefix);
    const bApplyBulk = createEl('button');
    bApplyBulk.setAttribute('data-pds-apply-bulk', prefix);

    fields.appendChild(bSingle);
    fields.appendChild(bMulti);
    fields.appendChild(singlePanel);
    multiPanel.appendChild(bAdd);
    multiPanel.appendChild(bToggleBulk);
    bulkDrawer.appendChild(bulkText);
    bulkDrawer.appendChild(bApplyBulk);
    multiPanel.appendChild(bulkDrawer);
    multiPanel.appendChild(reposList);
    multiPanel.appendChild(multiErr);
    fields.appendChild(multiPanel);
  }

  domById.get('pm-timeout').value = 'KEEP_WAITING';
  domById.get('pm-ret-mode').value = 'CONTEXT_ONLY';
  domById.get('pm-ctx-reanchor-turns').value = '0';
  domById.get('pm-ctx-reanchor-kb').value = '128';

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
    navigator: { clipboard: { writeText: async () => {} } },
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
    setTimeout: () => 1,
    clearTimeout: () => {},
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
      querySelectorAll: () => [],
      addEventListener(type, fn) {
        const arr = docListeners.get(type) || [];
        arr.push(fn);
        docListeners.set(type, arr);
      },
      async dispatchEvent(ev = {}) {
        const evt = { preventDefault() {}, ...ev };
        const res = [];
        for (const fn of docListeners.get(evt.type) || []) {
          res.push(fn(evt));
        }
        await Promise.all(res);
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
        Object.assign(
          this,
          {
            getOverview: async () => ({}),
            getNodes: async () => ({ nodes: [] }),
            getWorkspaces: async () => ({ workspaces: [] }),
            getResources: async () => ({ resources: [] }),
            getCredentials: async () => ({ credentials: [] }),
            getAdminAuthStatus: async () => ({ required: false, authenticated: true }),
            getWorkspace: async wsId => ({ workspace: { workspace_id: wsId } }),
            patchWorkspace: async () => ({}),
            getWorkspaceGitStatus: async () => ({ workspace_repo: {}, data_repo: {} }),
            getWorkspaceFilesTree: async () => ({ entries: [] }),
            pushWorkspaceDataRepo: async () => ({}),
            refreshWorkspaceDataRepo: async () => ({}),
            normalizeWorkspaceDataRepoBranch: async wsId => ({
              workspace_id: wsId,
              process_data_store: { enabled: true, layout_mode: 'SINGLE_ROOT', repos: [] },
              data_repo_branch: 'main',
            }),
            getWorkspaceHarvestAudit: async wsId => ({
              workspace_id: wsId,
              overall_level: 'HEALTHY',
              checks: [],
            }),
            syncWorkspaceDeliveryState: async () => ({ updated_draft_ids: [], flushed_draft_md_ids: [] }),
          },
          apiOverrides
        );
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
  const draftsSource = draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule');
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });

  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__v26Hooks = { state, feState, api, pdsFormState, normalizePdsMountPath, deriveRepoIdFromGitUrl, parseBulkRepoUrls, deriveMultiRepoRoles, validateMultiRepoDraftRows, setPdsLayoutMode, addPdsRepoRow, applyPdsBulkUrls, removePdsRepoRow, togglePdsRepoAdv, updatePdsRowField, resetPdsFormState, renderCreatePdsPreview, readProcessDataStoreForm, populateProcessDataStoreForm, openPatchWorkspaceModal, renderDataSyncGuidanceBanner, renderWsDetailGitStatusSection, renderWorkspaceConsoleGitPill, feRenderStatusBanners, renderHarvestAuditModal, loadWorkspaceGitStatus, buildCanonicalContextManifestPayload, populateContextManifestForm, readContextManifestForm, buildDraftFromContextRefreshPreview, validateContextRefreshDraft, normalizeHarvestDisplayObjFe, splitAcpAssistantHarvest, openMigrateDialog, renderMigrations };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return {
    hooks: sandbox.__v26Hooks,
    domById,
    toasts,
    createEl,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
  };
}

test('static CSP check: zero inline event handlers in index.html and new v2.6 app.js UI', () => {
  const inlineHtmlEvents = indexHtmlRaw.match(/\son[a-z]+\s*=/gi) || [];
  assert.deepEqual(inlineHtmlEvents, [], 'index.html must contain zero inline on*= event attributes');
  const pdsStart = appCodeRaw.indexOf('const PDS_REPO_ID_RE');
  const pdsEnd = appCodeRaw.indexOf('function readProcessDataStoreForm');
  assert.ok(pdsStart > 0 && pdsEnd > pdsStart);
  const pdsSection = appCodeRaw.slice(pdsStart, pdsEnd);
  assert.equal(/\bonclick\s*=|\bonchange\s*=|\boninput\s*=/i.test(pdsSection), false);
});

test('pure multi-repo helpers derive IDs, parse bulk URLs, derive roles, and catch nested/duplicate mount_paths', () => {
  const { hooks } = createMultiRepoHarness();
  assert.equal(hooks.normalizePdsMountPath('///services\\\\auth//'), 'services/auth');
  assert.equal(hooks.deriveRepoIdFromGitUrl('https://github.com/Acme/Portal-Web.git'), 'portal-web');
  assert.equal(hooks.deriveRepoIdFromGitUrl('git@gitlab.local:team/Backend.git'), 'backend');
  assert.equal(
    hooks.deriveRepoIdFromGitUrl('https://github.com/acme/backend.git', ['backend', 'backend-2']),
    'backend-3'
  );

  const toHost = v => JSON.parse(JSON.stringify(v));
  const parsedUrls = hooks.parseBulkRepoUrls(
    '# comment\n\nhttps://git.local/a.git\nhttps://git.local/a.git\nhttps://git.local/b.git\n'
  );
  assert.deepEqual(toHost(parsedUrls), ['https://git.local/a.git', 'https://git.local/b.git']);

  const roles = hooks.deriveMultiRepoRoles([
    { repo_id: 'spec', sync_policy: 'READ_ONLY_PULL', enabled: true },
    { repo_id: 'api', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
    { repo_id: 'web', sync_policy: 'MANUAL_PUSH_ONLY', enabled: true },
  ]);
  assert.deepEqual(toHost(roles), ['DEPENDENCY', 'PRIMARY', 'COMPONENT']);

  const nestedErr = hooks.validateMultiRepoDraftRows([
    { repo_id: 'services', mount_path: 'services', git_repo_url: 'https://git.local/s.git', base_ref: 'main', enabled: true },
    { repo_id: 'auth', mount_path: 'services/auth', git_repo_url: 'https://git.local/a.git', base_ref: 'main', enabled: true },
  ]);
  assert.equal(nestedErr.ok, false);
  assert.ok(nestedErr.rowErrors[0]?.some(m => m.includes('嵌套')));
  assert.ok(nestedErr.rowErrors[1]?.some(m => m.includes('嵌套')));

  const badSeg = hooks.validateMultiRepoDraftRows([
    { repo_id: 'bad', mount_path: 'a/../b', git_repo_url: 'https://git.local/a.git', base_ref: 'main', enabled: true },
  ]);
  assert.equal(badSeg.ok, false);

  const tooMany = hooks.validateMultiRepoDraftRows(
    Array.from({ length: 17 }, (_, i) => ({
      repo_id: `r-${i}`,
      mount_path: `r-${i}`,
      git_repo_url: `https://git.local/r-${i}.git`,
      base_ref: 'main',
      enabled: true,
    }))
  );
  assert.equal(tooMany.ok, false);

  const valid = hooks.validateMultiRepoDraftRows([
    { repo_id: 'backend', mount_path: 'backend', git_repo_url: 'https://git.local/b.git', base_ref: 'master', enabled: true },
    { repo_id: 'docs', mount_path: 'libs/docs', git_repo_url: 'https://git.local/d.git', base_ref: 'main', enabled: true },
  ]);
  assert.equal(valid.ok, true);
});

test('populateProcessDataStoreForm & readProcessDataStoreForm handle SINGLE_ROOT, MULTI_SUBDIR, and locks', () => {
  const { hooks, domById } = createMultiRepoHarness();
  domById.get('cw-pds-enabled').checked = true;
  hooks.populateProcessDataStoreForm('cw', {
    enabled: true,
    layout_mode: 'SINGLE_ROOT',
    git_repo_url: 'https://git.local/mono.git',
    base_ref: 'master',
    sync_policy: 'MANUAL_PUSH_ONLY',
    required_disk_mb: 512,
    storage_tags: ['nvme'],
  });
  const singleOut = hooks.readProcessDataStoreForm('cw');
  assert.equal(singleOut.layout_mode, 'SINGLE_ROOT');
  assert.equal(singleOut.git_repo_url, 'https://git.local/mono.git');
  assert.equal(Object.prototype.hasOwnProperty.call(singleOut, 'repos'), false);

  // Settings lock & multi-repo round-trip preserving existing secret credential_ref
  hooks.state.allWorkspaces = [
    {
      workspace_id: 'WS-1',
      name: 'polyrepo',
      status: 'ACTIVE',
      priority: 'P1',
      common_goal: 'goal',
      current_epoch: 1,
      assigned_node_id: 'node-1',
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        credential_ref: 'cred:shared-token',
        repos: [
          {
            repo_id: 'proto',
            mount_path: 'proto',
            git_repo_url: 'https://git.local/proto.git',
            base_ref: 'main',
            sync_policy: 'READ_ONLY_PULL',
            role: 'DEPENDENCY',
            enabled: true,
          },
          {
            repo_id: 'api',
            mount_path: 'api',
            git_repo_url: 'https://git.local/api.git',
            base_ref: 'master',
            work_branch: 'master',
            credential_ref: 'cred:api-secret',
            sync_policy: 'AUTO_COMMIT_PUSH',
            role: 'PRIMARY',
            enabled: true,
          },
        ],
      },
    },
  ];
  hooks.openPatchWorkspaceModal('WS-1');

  const lockBadge = domById.get('pm-pds-layout-lock-badge');
  assert.equal(lockBadge.classList.contains('hidden'), false);
  const pmFields = domById.get('pm-pds-fields');
  const layoutBtns = pmFields.querySelectorAll('[data-pds-layout-btn][data-pds-prefix="pm"]');
  assert.equal(layoutBtns.every(b => b.disabled === true), true);
  assert.equal(hooks.setPdsLayoutMode('pm', 'SINGLE_ROOT'), false);
  assert.equal(hooks.addPdsRepoRow('pm', 'https://git.local/new.git'), false);
  assert.equal(pmFields.querySelector('[data-pds-add-repo="pm"]').disabled, true);
  assert.equal(domById.get('pm-pds-topology-lock-note').classList.contains('hidden'), false);

  const multiOut = hooks.readProcessDataStoreForm('pm', {
    enabled: true,
    layout_mode: 'MULTI_SUBDIR',
    credential_ref: 'cred:shared-token',
    repos: [
      { repo_id: 'proto', mount_path: 'proto', git_repo_url: 'https://git.local/proto.git', base_ref: 'main', sync_policy: 'READ_ONLY_PULL' },
      { repo_id: 'api', mount_path: 'api', git_repo_url: 'https://git.local/api.git', base_ref: 'master', work_branch: 'master', credential_ref: 'cred:api-secret', sync_policy: 'AUTO_COMMIT_PUSH' },
    ],
  });
  assert.equal(multiOut.layout_mode, 'MULTI_SUBDIR');
  assert.equal(multiOut.git_repo_url, '');
  assert.equal(multiOut.repos.length, 2);
  assert.equal(multiOut.repos[0].role, 'DEPENDENCY');
  assert.equal(multiOut.repos[1].role, 'PRIMARY');
  assert.equal(multiOut.repos[1].credential_ref, 'cred:api-secret');

  // Unbound disabled PDS with layout_locked=true keeps layout toggle locked and preserves layout_mode on read
  const lockedDisabledWs = {
    workspace_id: 'WS-LOCKED-OFF',
    name: 'locked-off',
    status: 'UNBOUND',
    priority: 'P1',
    common_goal: 'goal',
    current_epoch: 0,
    assigned_node_id: null,
    process_data_store: {
      enabled: false,
      layout_locked: true,
      layout_mode: 'MULTI_SUBDIR',
    },
  };
  hooks.state.allWorkspaces.push(lockedDisabledWs);
  hooks.openPatchWorkspaceModal('WS-LOCKED-OFF');
  assert.equal(domById.get('pm-pds-layout-lock-badge').classList.contains('hidden'), false);
  assert.equal(hooks.setPdsLayoutMode('pm', 'SINGLE_ROOT'), false);
  const disabledOut = hooks.readProcessDataStoreForm('pm', lockedDisabledWs.process_data_store);
  assert.deepEqual(JSON.parse(JSON.stringify(disabledOut)), {
    enabled: false,
    layout_mode: 'MULTI_SUBDIR',
  });
});

test('patch-workspace-form retries with force_remove_dirty=true on DIRTY_REPO_REMOVAL_GUARD confirmation', async () => {
  const patchCalls = [];
  const ws = {
    workspace_id: 'WS-DIRTY',
    name: 'polyrepo',
    status: 'PAUSED',
    priority: 'P1',
    common_goal: 'goal',
    current_epoch: 1,
    assigned_node_id: 'node-1',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        { repo_id: 'backend', mount_path: 'backend', git_repo_url: 'https://git.local/b.git', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', role: 'PRIMARY', enabled: true },
        { repo_id: 'frontend', mount_path: 'frontend', git_repo_url: 'https://git.local/f.git', base_ref: 'main', sync_policy: 'AUTO_COMMIT_PUSH', role: 'COMPONENT', enabled: true },
      ],
    },
  };
  const { hooks, domById } = createMultiRepoHarness({
    patchWorkspace: async (_wsId, payload) => {
      patchCalls.push(payload);
      if (!payload.force_remove_dirty) {
        const err = new Error('[DIRTY_REPO_REMOVAL_GUARD] dirty repo frontend');
        err.status = 409;
        err.body = { code: 'DIRTY_REPO_REMOVAL_GUARD' };
        throw err;
      }
      return { workspace: ws };
    },
  });
  hooks.state.allWorkspaces = [ws];
  hooks.openPatchWorkspaceModal('WS-DIRTY');
  assert.equal(hooks.removePdsRepoRow('pm', 1), true);

  const form = domById.get('patch-workspace-form');
  await form.dispatchEvent({ type: 'submit', target: form });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 1);
  assert.equal(Boolean(patchCalls[0].force_remove_dirty), false);
  assert.equal(typeof hooks.state.confirmCallback, 'function');

  await hooks.state.confirmCallback();
  assert.equal(patchCalls.length, 2);
  assert.equal(patchCalls[1].force_remove_dirty, true);
  assert.equal(patchCalls[1].process_data_store.repos.length, 1);
});

test('renderDataSyncGuidanceBanner fixes MANUAL_PUSH_ONLY typo and suppresses READ_ONLY_PULL push hints', () => {
  const { hooks } = createMultiRepoHarness();
  const manualHtml = hooks.renderDataSyncGuidanceBanner(
    { process_data_store: { enabled: true, sync_policy: 'MANUAL_PUSH_ONLY' } },
    { enabled: true, dirty_count: 0, sync_state: 'IN_SYNC' }
  );
  assert.ok(manualHtml.includes('MANUAL_PUSH_ONLY'));

  const roCleanOrBehindHtml = hooks.renderDataSyncGuidanceBanner(
    { process_data_store: { enabled: true, sync_policy: 'READ_ONLY_PULL' } },
    { enabled: true, dirty_count: 5, sync_state: 'BEHIND', behind_count: 2 }
  );
  assert.ok(roCleanOrBehindHtml.includes('READ_ONLY_PULL'));
  assert.equal(roCleanOrBehindHtml.includes('未提交变更'), false);

  const roUpToDateHtml = hooks.renderDataSyncGuidanceBanner(
    { process_data_store: { enabled: true, sync_policy: 'READ_ONLY_PULL' } },
    { enabled: true, dirty_count: 3, sync_state: 'AHEAD', ahead_count: 2 }
  );
  assert.equal(roUpToDateHtml, '');
});

test('console git pill & file explorer multi-repo bar exclude READ_ONLY_PULL alerts, disable push, and render batch receipt', async () => {
  const refreshCalls = [];
  const pushCalls = [];
  const ws = {
    workspace_id: 'WS-MULTI',
    name: 'multi',
    work_dir: 'WS-MULTI',
    status: 'IDLE',
    assigned_node_id: 'node-1',
    current_epoch: 1,
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        { repo_id: 'api', mount_path: 'api', git_repo_url: 'https://git.local/api.git', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', role: 'PRIMARY', enabled: true },
        { repo_id: 'proto', mount_path: 'proto', git_repo_url: 'https://git.local/proto.git', base_ref: 'main', sync_policy: 'READ_ONLY_PULL', role: 'DEPENDENCY', enabled: true },
      ],
    },
  };
  const { hooks, domById, dispatchDocEvent } = createMultiRepoHarness({
    refreshWorkspaceDataRepo: async (wsId, payload) => {
      refreshCalls.push({ wsId, payload });
      return {
        workspace_id: wsId,
        data_repo_branch: 'main',
        head_commit_sha: 'aaaa1111',
        updated: true,
        status: 'FAST_FORWARDED',
        results: [
          { repo_id: 'api', mount_path: 'api', branch: 'master', head_commit_sha: '1111aaaa', status: 'ALREADY_UP_TO_DATE', message: 'up to date' },
          { repo_id: 'proto', mount_path: 'proto', branch: 'main', head_commit_sha: '2222bbbb', status: 'FAST_FORWARDED', updated: true, message: 'pulled' },
        ],
      };
    },
    pushWorkspaceDataRepo: async (wsId, payload) => {
      pushCalls.push({ wsId, payload });
      return {
        workspace_id: wsId,
        data_repo_branch: 'master',
        head_commit_sha: '3333cccc',
        pushed_changes: true,
        results: [
          { repo_id: 'api', mount_path: 'api', branch: 'master', head_commit_sha: '3333cccc', status: 'PUSHED', pushed_changes: true, message: 'ok' },
          { repo_id: 'proto', mount_path: 'proto', branch: 'main', head_commit_sha: '2222bbbb', status: 'SKIPPED_READ_ONLY', message: 'read-only' },
        ],
      };
    },
  });

  hooks.state.allWorkspaces = [ws];
  hooks.state.liveConsole = { open: true, wsId: 'WS-MULTI' };
  hooks.state.wsGitStatusById['WS-MULTI'] = {
    workspace_id: 'WS-MULTI',
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: { enabled: false },
    data_repo: { enabled: true },
    data_repos: [
      {
        repo_id: 'api',
        mount_path: 'api',
        role: 'PRIMARY',
        sync_policy: 'AUTO_COMMIT_PUSH',
        enabled: true,
        status: { scope: 'DATA', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, branch: 'master', head_sha: '1111aaaa', dirty_count: 0, sync_state: 'IN_SYNC' },
      },
      {
        repo_id: 'proto',
        mount_path: 'proto',
        role: 'DEPENDENCY',
        sync_policy: 'READ_ONLY_PULL',
        enabled: true,
        status: { scope: 'DATA', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, branch: 'main', head_sha: '2222bbbb', dirty_count: 4, ahead_count: 2, sync_state: 'AHEAD' },
      },
    ],
  };

  hooks.renderWorkspaceConsoleGitPill();
  const pillEl = domById.get('wc-git-pill');
  assert.equal(pillEl.classList.contains('hidden'), true, 'READ_ONLY_PULL dirty/ahead must not trigger console git pill alerts');

  hooks.feState.open = true;
  hooks.feState.wsId = 'WS-MULTI';
  hooks.feState.scope = 'data';
  hooks.feState.treeData = { can_live: true, data_layout_mode: 'MULTI_SUBDIR', entries: [] };
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  const bar = domById.get('fe-data-git-bar');
  assert.ok(bar.innerHTML.includes('data-fe-select-repo="proto"'));

  // Select read-only repo -> push disabled
  hooks.feState.selectedRepoId = 'proto';
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  assert.equal(domById.get('fe-data-push-btn').disabled, true);

  // Target refresh passes { repo_id: 'proto' }
  const refreshBtn = domById.get('fe-data-refresh-btn');
  await dispatchDocEvent({ type: 'click', target: refreshBtn });
  assert.equal(refreshCalls.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(refreshCalls[0].payload)), { repo_id: 'proto' });

  // Select writable repo 'api' -> push enabled and passes { repo_id: 'api' }
  hooks.feState.selectedRepoId = 'api';
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  assert.equal(domById.get('fe-data-push-btn').disabled, false);
  const pushBtn = domById.get('fe-data-push-btn');
  await dispatchDocEvent({ type: 'click', target: pushBtn });
  assert.equal(pushCalls.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(pushCalls[0].payload)), { repo_id: 'api' });

  // Batch receipt banner renders per-repo statuses
  hooks.feState.selectedRepoId = 'ALL';
  hooks.feState.lastDataOpReceipt = {
    wsId: 'WS-MULTI',
    op: 'push',
    results: [
      { repo_id: 'api', status: 'PUSHED', branch: 'master', head_commit_sha: '3333cccc', message: 'ok' },
      { repo_id: 'proto', status: 'SKIPPED_READ_ONLY', branch: 'main', head_commit_sha: '2222bbbb', message: 'skipped' },
    ],
  };
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  assert.ok(bar.innerHTML.includes('SKIPPED_READ_ONLY'));
});

test('harvest-audit-modal submits multi-repo commit_shas excluding READ_ONLY_PULL', async () => {
  const syncCalls = [];
  const ws = {
    workspace_id: 'WS-HA-MULTI',
    name: 'multi-audit',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        { repo_id: 'backend', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
        { repo_id: 'ref-ro', base_ref: 'main', sync_policy: 'READ_ONLY_PULL', enabled: true },
      ],
    },
    data_repos_state: [
      { repo_id: 'backend', mount_path: 'backend', branch: 'master', head_sha: 'abcdef123456', dirty_count: 0, disk_used_mb: 10 },
      { repo_id: 'ref-ro', mount_path: 'ref-ro', branch: 'main', head_sha: '999999999999', dirty_count: 0, disk_used_mb: 5 },
    ],
  };
  const { hooks, domById, createEl, dispatchDocEvent } = createMultiRepoHarness({
    syncWorkspaceDeliveryState: async (wsId, payload) => {
      syncCalls.push({ wsId, payload });
      return { updated_draft_ids: ['DRF-1'], flushed_draft_md_ids: ['DRF-1'] };
    },
  });
  hooks.state.allWorkspaces = [ws];
  hooks.state.wsHarvestAuditModalWsId = 'WS-HA-MULTI';
  hooks.state.wsHarvestAuditById['WS-HA-MULTI'] = {
    workspace_id: 'WS-HA-MULTI',
    overall_level: 'HEALTHY',
    checks: [],
  };
  hooks.renderHarvestAuditModal('WS-HA-MULTI');
  const bodyEl = domById.get('harvest-audit-modal-body');
  assert.equal(bodyEl.querySelectorAll('[data-ha-repo-sha]').length, 1);
  assert.equal(domById.get('ha-sync-repo-sha-backend').value, 'abcdef123456');
  assert.equal(domById.has('ha-sync-repo-sha-ref-ro'), false);

  const syncBtn = createEl('button');
  syncBtn.setAttribute('data-harvest-action', 'sync-delivery');
  await dispatchDocEvent({ type: 'click', target: syncBtn });
  assert.equal(syncCalls.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(syncCalls[0].payload.commit_shas)), { backend: 'abcdef123456' });
});

test('TaskFlowApiClient serializes repo_id in getWorkspaceGitStatus and refreshWorkspaceDataRepo', async () => {
  const fetchCalls = [];
  const sandbox = {
    URLSearchParams,
    JSON,
    fetch: async (url, init) => {
      fetchCalls.push({ url, init });
      return {
        ok: true,
        status: 200,
        json: async () => ({}),
      };
    },
  };
  vm.createContext(sandbox);
  vm.runInContext(
    `${apiCodeRaw.replace(/\bexport\s+class\s+/, 'class ')}\n;globalThis.TaskFlowApiClient = TaskFlowApiClient;`,
    sandbox,
    { filename: 'api.js' }
  );
  const client = new sandbox.TaskFlowApiClient('/api/v1');
  await client.getWorkspaceGitStatus('WS-API', { refreshRemote: true, scope: 'data', repoId: 'backend' });
  await client.refreshWorkspaceDataRepo('WS-API', { repo_id: 'proto' });
  await client.refreshWorkspaceDataRepo('WS-API');
  await client.getWorkspaceFileTree('WS-API', { scope: 'data', repoId: 'api' });
  await client.normalizeWorkspaceDataRepoBranch('WS-API', { repo_id: 'api' });
  await client.normalizeWorkspaceDataRepoBranch('WS-API');

  assert.ok(fetchCalls[0].url.includes('/workspaces/WS-API/git-status?'));
  assert.ok(fetchCalls[0].url.includes('repo_id=backend'));
  assert.equal(fetchCalls[1].url, '/api/v1/workspaces/WS-API/data-repo/refresh');
  assert.equal(fetchCalls[1].init.body, JSON.stringify({ repo_id: 'proto' }));
  assert.equal(fetchCalls[2].init.body, undefined);
  assert.ok(fetchCalls[3].url.includes('/workspaces/WS-API/files/tree?'));
  assert.ok(fetchCalls[3].url.includes('repo_id=api'));
  assert.equal(fetchCalls[4].url, '/api/v1/workspaces/WS-API/data-repo/normalize-branch');
  assert.equal(fetchCalls[4].init.headers['Content-Type'], 'application/json');
  assert.equal(fetchCalls[4].init.body, JSON.stringify({ repo_id: 'api' }));
  assert.equal(fetchCalls[5].init.body, undefined);
});

test('validateMultiRepoDraftRows catches non-adjacent prefix nesting across a, a-b, a/c', () => {
  const { hooks } = createMultiRepoHarness();
  const rows = [
    { repo_id: 'a', mount_path: 'a', git_repo_url: 'https://example.com/a.git', base_ref: 'main', enabled: true },
    { repo_id: 'a-b', mount_path: 'a-b', git_repo_url: 'https://example.com/a-b.git', base_ref: 'main', enabled: true },
    { repo_id: 'a-c', mount_path: 'a/c', git_repo_url: 'https://example.com/a-c.git', base_ref: 'main', enabled: true },
  ];
  const val = hooks.validateMultiRepoDraftRows(rows);
  assert.equal(val.ok, false);
  assert.ok(val.rowErrors[0]?.some(m => m.includes('重叠') || m.includes('嵌套')));
  assert.equal(val.rowErrors[1], undefined);
  assert.ok(val.rowErrors[2]?.some(m => m.includes('重叠') || m.includes('嵌套')));
});

test('hosted Settings modal locks container/existing repo identity while keeping added rows editable and showing normalize button', () => {
  const { hooks, domById } = createMultiRepoHarness();
  const ws = {
    workspace_id: 'WS-HOSTED-SET',
    name: 'Hosted Multi',
    work_dir: 'hosted-multi',
    common_goal: 'goal',
    priority: 'P1',
    default_input_timeout: { policy: 'KEEP_WAITING', after_secs: 1800 },
    retention_policy: { mode: 'CONTEXT_ONLY' },
    allow_auto_plan_mutation: false,
    status: 'IDLE',
    current_epoch: 1,
    assigned_node_id: 'node-a',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        {
          repo_id: 'api',
          mount_path: 'services/api',
          git_repo_url: 'https://example.com/api.git',
          base_ref: 'main',
          work_branch: 'taskflow/ws-hosted',
          sync_policy: 'AUTO_COMMIT_PUSH',
          enabled: true,
        },
      ],
    },
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.workspaces = [ws];
  hooks.openPatchWorkspaceModal('WS-HOSTED-SET');

  assert.equal(domById.get('pm-pds-enabled').disabled, true);
  assert.equal(hooks.pdsFormState.pm.hostedLocked, true);
  const reposList = domById.get('pm-pds-repos-list');
  assert.equal(reposList.querySelector('[data-pds-row-idx="0"][data-pds-field="git_repo_url"]').disabled, true);
  assert.equal(reposList.querySelector('[data-pds-row-idx="0"][data-pds-field="repo_id"]').disabled, true);
  assert.equal(reposList.querySelector('[data-pds-row-idx="0"][data-pds-field="mount_path"]').disabled, true);
  assert.equal(reposList.querySelector('[data-pds-row-idx="0"][data-pds-field="base_ref"]').disabled, false);
  const normBtn = reposList.querySelector('[data-pds-normalize-repo="api"]');
  assert.ok(normBtn, 'expected per-repo normalize button for taskflow/* legacy work_branch');

  hooks.addPdsRepoRow('pm');
  assert.equal(reposList.querySelector('[data-pds-row-idx="1"][data-pds-field="git_repo_url"]').disabled, false);
  assert.equal(reposList.querySelector('[data-pds-row-idx="1"][data-pds-field="repo_id"]').disabled, false);
  assert.equal(reposList.querySelector('[data-pds-row-idx="1"][data-pds-field="mount_path"]').disabled, false);
});

test('per-repo and single-repo normalize buttons forward expected payload and preserve all PDS lock flags', async () => {
  const normCalls = [];
  const updatedMultiWs = {
    workspace_id: 'WS-NORM-LOCK',
    current_epoch: 2,
    assigned_node_id: 'node-a',
    status: 'IDLE',
    data_repo_branch: 'main',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        {
          repo_id: 'api',
          mount_path: 'services/api',
          git_repo_url: 'https://example.com/api.git',
          base_ref: 'main',
          work_branch: null,
          sync_policy: 'AUTO_COMMIT_PUSH',
          enabled: true,
        },
      ],
    },
  };
  const { hooks, domById } = createMultiRepoHarness({
    getWorkspaces: async () => [],
    getMigrations: async () => [],
    getUpdateStatus: async () => ({}),
    getClusterAgentProfiles: async () => ({ profiles: [] }),
    normalizeWorkspaceDataRepoBranch: async (wsId, payload) => {
      normCalls.push({ wsId, payload: payload ?? null });
      return payload?.repo_id
        ? updatedMultiWs
        : {
            ...updatedMultiWs,
            process_data_store: {
              enabled: true,
              layout_mode: 'SINGLE_ROOT',
              git_repo_url: 'https://example.com/single.git',
              base_ref: 'main',
              work_branch: null,
              repos: [],
            },
          };
    },
  });
  hooks.state.patchWsId = 'WS-NORM-LOCK';
  hooks.state.patchPdsBranchLocked = false;
  hooks.state.patchPdsLayoutLocked = true;
  hooks.state.patchPdsMigratingLocked = false;
  hooks.state.patchPdsHostedLocked = true;
  hooks.populateProcessDataStoreForm(
    'pm',
    {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        {
          repo_id: 'api',
          mount_path: 'services/api',
          git_repo_url: 'https://example.com/api.git',
          base_ref: 'main',
          work_branch: 'taskflow/old-api',
          sync_policy: 'AUTO_COMMIT_PUSH',
          enabled: true,
        },
      ],
    },
    'main',
    {
      branchLocked: false,
      layoutLocked: true,
      topologyLocked: false,
      migratingLocked: false,
      hostedLocked: true,
    }
  );

  const fieldsEl = domById.get('pm-pds-fields');
  const perRepoBtn = domById.get('pm-pds-repos-list').querySelector('[data-pds-normalize-repo="api"]');
  await fieldsEl.dispatchEvent({ type: 'click', target: perRepoBtn });
  assert.deepEqual(JSON.parse(JSON.stringify(normCalls[0])), {
    wsId: 'WS-NORM-LOCK',
    payload: { repo_id: 'api' },
  });
  assert.equal(hooks.pdsFormState.pm.layoutLocked, true);
  assert.equal(hooks.pdsFormState.pm.hostedLocked, true);
  assert.equal(domById.get('pm-pds-enabled').disabled, true);

  const singleBtn = domById.get('pm-pds-normalize-branch-btn');
  await singleBtn.dispatchEvent({ type: 'click', currentTarget: singleBtn });
  assert.deepEqual(JSON.parse(JSON.stringify(normCalls[1])), {
    wsId: 'WS-NORM-LOCK',
    payload: null,
  });
  assert.equal(hooks.pdsFormState.pm.layoutLocked, true);
  assert.equal(hooks.pdsFormState.pm.hostedLocked, true);
  assert.equal(domById.get('pm-pds-enabled').disabled, true);
});

test('loadWorkspaceGitStatus merges partial repoId live update without wiping sibling repos and keeps data_repos on workspace fallback', async () => {
  let callNum = 0;
  const { hooks } = createMultiRepoHarness({
    getWorkspaceGitStatus: async (wsId, opts) => {
      callNum += 1;
      if (callNum === 1) {
        return {
          workspace_id: wsId,
          layout_mode: 'MULTI_SUBDIR',
          workspace_repo: { source: 'AGENT_LIVE', head_sha: 'ws1' },
          data_repo: { source: 'AGENT_LIVE', head_sha: 'a1' },
          data_repos: [
            { repo_id: 'api', enabled: true, status: { head_sha: 'a1', dirty_count: 1 } },
            { repo_id: 'web', enabled: true, status: { head_sha: 'w1', dirty_count: 0 } },
          ],
        };
      }
      if (opts.repoId === 'api') {
        return {
          workspace_id: wsId,
          layout_mode: 'MULTI_SUBDIR',
          workspace_repo: { source: 'AGENT_LIVE', head_sha: 'ws1' },
          data_repo: { source: 'AGENT_LIVE', head_sha: 'a2' },
          data_repos: [{ repo_id: 'api', enabled: true, status: { head_sha: 'a2', dirty_count: 0 } }],
        };
      }
      return {
        workspace_id: wsId,
        layout_mode: 'MULTI_SUBDIR',
        workspace_repo: { source: 'AGENT_LIVE', head_sha: 'ws2' },
        data_repo: { source: 'CONTROL_CACHE', head_sha: 'stale' },
        data_repos: [],
      };
    },
  });

  await hooks.loadWorkspaceGitStatus('WS-MERGE', { scope: 'all', silent: true });
  await hooks.loadWorkspaceGitStatus('WS-MERGE', { scope: 'data', repoId: 'api', silent: true });
  let cur = hooks.state.wsGitStatusById['WS-MERGE'];
  assert.equal(cur.data_repos.length, 2);
  assert.equal(cur.data_repos[0].status.head_sha, 'a2');
  assert.equal(cur.data_repos[1].repo_id, 'web');
  assert.equal(cur.data_repos[1].status.head_sha, 'w1');

  await hooks.loadWorkspaceGitStatus('WS-MERGE', { scope: 'workspace', silent: true });
  cur = hooks.state.wsGitStatusById['WS-MERGE'];
  assert.equal(cur.workspace_repo.head_sha, 'ws2');
  assert.equal(cur.data_repo.head_sha, 'a2');
  assert.equal(cur.data_repos.length, 2);
});

test('FeatureContextEntry.repo_ids round-trips through Settings manifest form and Refresh Wizard', async () => {
  const { hooks, domById } = createMultiRepoHarness();
  const ws = {
    workspace_id: 'WS-CTX-REPO',
    common_goal: 'multi repo billing',
    context_manifest: {
      tier0_charter_files: ['README.md'],
      tier2_index_files: [],
      feature_context_map: [
        {
          feature_key: 'billing-api',
          match_keywords: ['invoice'],
          spec_files: ['docs/billing.md'],
          test_commands: ['cargo test -p billing'],
          repo_ids: ['api', 'shared'],
          weight: 90,
          locked: true,
        },
      ],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 131072,
    },
  };
  hooks.populateContextManifestForm(ws);
  const listEl = domById.get('pm-ctx-features-list');
  assert.ok(listEl.innerHTML.includes('data-ctx-field="repo_ids"'));
  assert.equal(listEl.querySelector('[data-ctx-field="repo_ids"]').value, 'api, shared');

  await listEl.dispatchEvent({
    type: 'input',
    target: {
      getAttribute: k => (k === 'data-ctx-idx' ? '0' : k === 'data-ctx-field' ? 'repo_ids' : null),
      value: 'api, billing',
    },
  });
  listEl.innerHTML = '';
  const readRes = hooks.readContextManifestForm();
  assert.equal(readRes.ok, true);
  assert.deepEqual(JSON.parse(JSON.stringify(readRes.manifest.feature_context_map[0].repo_ids)), [
    'api',
    'billing',
  ]);

  const draft = hooks.buildDraftFromContextRefreshPreview({ proposed_manifest: readRes.manifest }, ws);
  assert.deepEqual(JSON.parse(JSON.stringify(draft.features[0].repo_ids)), ['api', 'billing']);
  const valDraft = hooks.validateContextRefreshDraft(draft);
  assert.equal(valDraft.ok, true);
  assert.deepEqual(JSON.parse(JSON.stringify(valDraft.manifest.feature_context_map[0].repo_ids)), [
    'api',
    'billing',
  ]);
});

test('harvest parser formats deliverables.data_repo_commits per-repo entries and ignores placeholders', () => {
  const { hooks } = createMultiRepoHarness();
  const md = [
    '完成多仓改动。',
    '```taskflow-harvest',
    JSON.stringify({
      goal_alignment: 'PASS',
      summary: 'api 与 web 均已更新',
      deliverables: {
        workspace_docs: ['README.md'],
        data_repo_commits: {
          api: '11112222',
          web: '33334444',
          empty: 'none',
        },
      },
      verification: ['cargo test'],
      open_items: [],
    }),
    '```',
  ].join('\n');
  const split = hooks.splitAcpAssistantHarvest(md, true);
  assert.equal(split.harvestBlocks.length, 1);
  const deliv = split.harvestBlocks[0].parsed.deliverables;
  assert.ok(deliv.includes('README.md'));
  assert.ok(deliv.includes('commit(api): 11112222'));
  assert.ok(deliv.includes('commit(web): 33334444'));
  assert.ok(!deliv.some(d => d.includes('empty')));
});

test('openMigrateDialog includes PDS required disk and renders multi-repo dirty warning; renderMigrations renders repo badges and data quick-jump', async () => {
  const treeCalls = [];
  const { hooks, domById, createEl, dispatchDocEvent } = createMultiRepoHarness({
    getWorkspaceFileTree: async (wsId, opts) => {
      treeCalls.push({ wsId, opts });
      return {
        workspace_id: wsId,
        work_dir: 'mig-ws',
        scope: opts.scope,
        dir: '',
        source: 'AGENT_LIVE',
        can_live: true,
        entries: [],
      };
    },
  });

  const ws = {
    workspace_id: 'WS-MIG-MULTI',
    name: 'Multi Mig UI',
    work_dir: 'mig-ws',
    current_epoch: 1,
    assigned_node_id: 'node-a',
    required_slots: 1,
    disk_quota_mb: 128,
    affinity_tags: ['ssd'],
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      required_disk_mb: 256,
      storage_tags: ['nvme'],
      repos: [
        { repo_id: 'api', sync_policy: 'REQUIRE_CLEAN_AND_PUSH', enabled: true },
        { repo_id: 'dep', sync_policy: 'READ_ONLY_PULL', enabled: true },
      ],
    },
    data_repos_state: [
      { repo_id: 'api', dirty_count: 2 },
      { repo_id: 'dep', dirty_count: 4 },
    ],
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.nodes = [
    {
      node_id: 'node-small',
      name: 'Small Node',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      available_slots: 2,
      max_slots: 4,
      disk_free_mb: 300,
      capability_tags: ['ssd'],
    },
    {
      node_id: 'node-big',
      name: 'Big Node',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      available_slots: 2,
      max_slots: 4,
      disk_free_mb: 600,
      capability_tags: ['ssd'],
    },
  ];

  hooks.openMigrateDialog('WS-MIG-MULTI');
  const selHtml = domById.get('mig-target-node').innerHTML;
  assert.ok(selHtml.includes('<option value="node-small" disabled>'));
  assert.ok(selHtml.includes('<option value="node-big" >'));
  const sumEl = domById.get('mig-pds-summary');
  assert.equal(sumEl.classList.contains('hidden'), false);
  assert.ok(sumEl.innerHTML.includes('2 个启用子仓'));
  assert.ok(sumEl.innerHTML.includes('REQUIRE_CLEAN_AND_PUSH×1'));
  assert.ok(sumEl.innerHTML.includes('api(2·需先干净提交)'));
  assert.ok(!sumEl.innerHTML.includes('dep('), 'READ_ONLY_PULL must not trigger dirty writable warning');

  hooks.state.migrations = [
    {
      order_id: 'MIG-OK',
      workspace_id: 'WS-MIG-MULTI',
      action_type: 'MIGRATE',
      migration_mode: 'LIVE_CHECKPOINT',
      phase: 'SUCCEEDED',
      from_epoch: 1,
      to_epoch: 2,
      base_context_revision: 1,
      sealed_context_revision: 2,
      sealed_data_repos: [
        { repo_id: 'api', commit_sha: 'abcdef123456', branch: 'main', skipped_read_only: false },
        { repo_id: 'dep', skipped_read_only: true },
      ],
      reason: 'ok mig',
    },
    {
      order_id: 'MIG-FAIL',
      workspace_id: 'WS-MIG-MULTI',
      action_type: 'MIGRATE',
      migration_mode: 'LIVE_CHECKPOINT',
      phase: 'ROLLED_BACK',
      from_epoch: 2,
      to_epoch: 2,
      base_context_revision: 2,
      error_detail: 'QUIESCING_SOURCE rolled back: pre-migrate paused flush blocked: api (dirty=2)',
      reason: 'fail mig',
    },
  ];
  hooks.renderMigrations();
  const tbodyHtml = domById.get('migrations-tbody').innerHTML;
  assert.ok(tbodyHtml.includes('api@abcdef12'));
  assert.ok(tbodyHtml.includes('dep (只读跳过)'));
  assert.ok(tbodyHtml.includes('data-action="open-ws-data-files"'));

  const jumpBtn = createEl('button');
  jumpBtn.setAttribute('data-action', 'open-ws-data-files');
  jumpBtn.dataset.action = 'open-ws-data-files';
  jumpBtn.dataset.id = 'WS-MIG-MULTI';
  await dispatchDocEvent({ type: 'click', target: jumpBtn });
  assert.equal(hooks.feState.scope, 'data');
  assert.equal(hooks.feState.wsId, 'WS-MIG-MULTI');
  assert.ok(treeCalls.some(c => c.wsId === 'WS-MIG-MULTI' && c.opts.scope === 'data'));
});

test('create-workspace wizard promotes PDS onto main canvas, widens modal, renders live tree/derived preview with secret redaction, and auto-expands nested path conflicts', async () => {
  const { hooks, domById } = createMultiRepoHarness();

  const cwPdsCardIdx = indexHtmlRaw.indexOf('id="cw-pds-card"');
  const cwAdvBtnIdx = indexHtmlRaw.indexOf('id="cw-adv-btn"');
  const cwAdvBodyIdx = indexHtmlRaw.indexOf('id="cw-adv-body"');
  assert.ok(cwPdsCardIdx > 0, 'index.html must contain #cw-pds-card');
  assert.ok(cwAdvBtnIdx > cwPdsCardIdx, '#cw-pds-card must be promoted before #cw-adv-btn (outside advanced options)');
  assert.ok(cwAdvBodyIdx > cwAdvBtnIdx);
  assert.ok(indexHtmlRaw.includes('id="cw-pds-tree-preview"'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-derived-preview"'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-validation-summary"'));

  const form = domById.get('new-workspace-form');
  form.className = 'max-w-3xl';
  const chk = domById.get('cw-pds-enabled');
  chk.checked = true;
  await chk.dispatchEvent({ type: 'change', target: chk });

  assert.equal(form.classList.contains('max-w-6xl'), true);
  assert.equal(form.classList.contains('max-w-3xl'), false);
  assert.equal(domById.get('cw-pds-status-pill').textContent, 'SINGLE_ROOT');
  assert.ok(domById.get('cw-pds-tree-preview').innerHTML.includes('SINGLE_ROOT'));

  assert.equal(hooks.setPdsLayoutMode('cw', 'MULTI_SUBDIR'), true);
  assert.equal(domById.get('cw-pds-status-pill').textContent, 'MULTI_SUBDIR · 1 仓');

  // Verify raw token redaction in both derived manifest preview & row footer
  domById.get('cw-pds-cred').value = 'raw-secret-xyz-1234';
  hooks.updatePdsRowField('cw', 0, 'git_repo_url', 'https://git.corp/platform/backend.git');
  const derivedRawHtml = domById.get('cw-pds-derived-preview').innerHTML;
  assert.equal(derivedRawHtml.includes('raw-secret-xyz-1234'), false);
  assert.ok(derivedRawHtml.includes('已隐匿'));
  const row0CredNote = domById.get('cw-pds-repos-list').querySelector('[data-pds-row-idx="0"][data-pds-cred-note]');
  assert.ok(row0CredNote);
  assert.equal(row0CredNote.textContent.includes('raw-secret-xyz-1234'), false);
  assert.ok(row0CredNote.textContent.includes('已隐匿'));

  // Switch default cred to a safe cred:... ref, add second repo, test row raw-token redaction & nested conflict
  domById.get('cw-pds-cred').value = 'cred:gitlab-internal';
  hooks.addPdsRepoRow('cw', 'https://github.com/acme/sub.git');
  hooks.updatePdsRowField('cw', 1, 'credential_ref', 'row-token-secret-888');
  hooks.updatePdsRowField('cw', 1, 'mount_path', 'backend/sub');

  const derivedSafeHtml = domById.get('cw-pds-derived-preview').innerHTML;
  assert.equal(derivedSafeHtml.includes('row-token-secret-888'), false);
  assert.ok(derivedSafeHtml.includes('cred:gitlab-internal'));
  assert.ok(derivedSafeHtml.includes('PRIMARY'));

  assert.equal(hooks.pdsFormState.cw.rows[1].advOpen, true, 'nested mount_path error must auto-expand row advanced drawer');
  const row1Adv = domById.get('cw-pds-repos-list').querySelector('[data-pds-row-idx="1"][data-pds-row-adv-panel]');
  assert.ok(row1Adv);
  assert.equal(row1Adv.classList.contains('hidden'), false);
  assert.ok(domById.get('cw-pds-tree-preview').innerHTML.includes('pds-tree-err'));
  assert.ok(domById.get('cw-pds-validation-summary').innerHTML.includes('⛔'));
  assert.equal(domById.get('cw-submit-btn').disabled, true);
  assert.equal(domById.get('cw-submit-btn').textContent, '存在配置冲突，无法创建');

  // Resolving conflict restores submit button & emerald validation summary
  hooks.updatePdsRowField('cw', 1, 'mount_path', 'frontend');
  assert.equal(domById.get('cw-submit-btn').disabled, false);
  assert.equal(domById.get('cw-submit-btn').textContent, '创建工作区');
  assert.ok(domById.get('cw-pds-validation-summary').innerHTML.includes('✓'));

  // Unchecking cw-pds-enabled collapses width back to max-w-3xl & re-enables submit
  chk.checked = false;
  await chk.dispatchEvent({ type: 'change', target: chk });
  assert.equal(form.classList.contains('max-w-3xl'), true);
  assert.equal(form.classList.contains('max-w-6xl'), false);
  assert.equal(domById.get('cw-pds-status-pill').textContent, '未启用');
});
