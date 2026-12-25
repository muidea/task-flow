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
const stylesCssRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');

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
      scrollTop: 0,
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
    'wc-git-popover-wrap',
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
    'confirm-modal-check-wrap',
    'confirm-modal-check-label',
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
    'pm-pds-cred-clear',
    'pm-pds-cred-apply-inherited-wrap',
    'pm-pds-repos-heading',
    'pm-pds-storage-details',
    'pm-submit-btn',
    'create-workspace-modal',
    'new-workspace-form',
    'cw-modal-body',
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
    'cw-pds-storage-details',
    'cw-pds-tree-preview',
    'cw-pds-derived-preview',
    'cw-pds-derived-tip',
    'cw-pds-validation-summary',
    'new-ws-node-select',
    'wc-git-popover',
    'mig-ws-id',
    'mig-ws-badge',
    'mig-target-node',
    'mig-pds-summary',
    'migration-detail-modal',
    'mig-detail-title',
    'mig-detail-sub',
    'mig-detail-body',
    'mig-detail-footer-meta',
    'states-modal',
    'states-modal-sub',
    'states-list',
    'migrations-tbody',
    'audit-stats-strip',
    'audit-pagination',
    'cw-git-hint',
    'cw-submit-btn',
  ]) {
    createEl('div', id);
  }
  const newWsFormEl = createEl('form', 'new-workspace-form');
  createEl('input', 'cw-name');
  createEl('textarea', 'cw-goal');
  createEl('input', 'cw-ext-url');
  const cwExtBranchEl = createEl('input', 'cw-ext-branch');
  cwExtBranchEl.value = 'master';
  const cwAcpSessionKeyEl = createEl('input', 'cw-acp-session-key');
  cwAcpSessionKeyEl.value = 'main';
  void newWsFormEl;
  const confirmChkEl = createEl('input', 'confirm-modal-check');
  confirmChkEl.type = 'checkbox';
  const applyInheritedEl = createEl('input', 'pm-pds-cred-apply-inherited');
  applyInheritedEl.type = 'checkbox';
  applyInheritedEl.checked = true;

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
    baseRef.value = 'master';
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

  domById.get('wc-git-popover').classList.add('hidden');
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
            searchWorkspaceFiles: async () => ({ entries: [], truncated: false }),
            getWorkspaceFileContent: async () => ({ content: '', is_binary: false }),
            getWorkspaceStates: async () => [],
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
      '\n;globalThis.__v26Hooks = { state, feState, api, pdsFormState, evalNodeCompat, normalizePdsMountPath, deriveRepoIdFromGitUrl, parseBulkRepoUrls, deriveMultiRepoRoles, isSshGitRepoUrl, setPdsPrimaryRepoRow, validateMultiRepoDraftRows, createEmptyPdsRow, resetCreatePdsModalUI, setCwGitSource, setPdsLayoutMode, addPdsRepoRow, applyPdsBulkUrls, removePdsRepoRow, togglePdsRepoAdv, updatePdsRowField, resetPdsFormState, renderCreatePdsPreview, readProcessDataStoreForm, resolvePdsRuntimeRepos, populateProcessDataStoreForm, openPatchWorkspaceModal, closeModal, renderDataSyncGuidanceBanner, renderGitRemoteBadge, renderWsDetailGitStatusSection, renderWorkspaceConsoleGitPill, renderWorkspaceConsoleGitPopover, classifyGitRepoPopoverSeverity, positionWorkspaceGitPopover, setWorkspaceConsoleGitPopoverOpen, feRenderStatusBanners, feRunSearch, loadWorkspaceFilesTree, loadWorkspaceFilePreview, renderHarvestAuditModal, loadWorkspaceGitStatus, buildCanonicalContextManifestPayload, populateContextManifestForm, readContextManifestForm, buildDraftFromContextRefreshPreview, validateContextRefreshDraft, resolveMultiRepoOwnerForPath, normalizeHarvestDisplayObjFe, splitAcpAssistantHarvest, openMigrateDialog, renderMigrations, openMigrationDetailModal, openStatesModal };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return {
    hooks: sandbox.__v26Hooks,
    domById,
    toasts,
    createEl,
    sandbox,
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
      tunnel_connected: true,
      available_slots: 2,
      max_slots: 4,
      disk_free_mb: 300,
      capability_tags: ['ssd'],
      host_info: {
        data_roots: [
          { path: '/data/nvme', writable: true, total_mb: 1024, available_mb: 200, tags: ['nvme'] },
        ],
      },
    },
    {
      node_id: 'node-big',
      name: 'Big Node',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      tunnel_connected: true,
      available_slots: 2,
      max_slots: 4,
      disk_free_mb: 600,
      capability_tags: ['ssd'],
      host_info: {
        data_roots: [
          { path: '/data/nvme', writable: true, total_mb: 2048, available_mb: 600, tags: ['nvme'] },
        ],
      },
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

test('create-workspace wizard keeps fixed modal frame across PDS toggles/layout switches, prevents preview overflow, redacts secrets, and auto-expands nested path conflicts', async () => {
  const { hooks, domById } = createMultiRepoHarness();

  const cwPdsCardIdx = indexHtmlRaw.indexOf('id="cw-pds-card"');
  const cwAdvBtnIdx = indexHtmlRaw.indexOf('id="cw-adv-btn"');
  const cwAdvBodyIdx = indexHtmlRaw.indexOf('id="cw-adv-body"');
  const pdsStageIdx = indexHtmlRaw.indexOf('class="pds-mode-stage"');
  const singlePanelIdx = indexHtmlRaw.indexOf('id="cw-pds-single-panel"');
  const multiPanelIdx = indexHtmlRaw.indexOf('id="cw-pds-multi-panel"');
  assert.ok(cwPdsCardIdx > 0, 'index.html must contain #cw-pds-card');
  assert.ok(cwAdvBtnIdx > cwPdsCardIdx, '#cw-pds-card must be promoted before #cw-adv-btn (outside advanced options)');
  assert.ok(cwAdvBodyIdx > cwAdvBtnIdx);
  assert.ok(pdsStageIdx > 0 && singlePanelIdx > pdsStageIdx && multiPanelIdx > singlePanelIdx);
  assert.ok(indexHtmlRaw.includes('id="cw-modal-body"'));
  assert.ok(indexHtmlRaw.includes('cw-modal-body'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-tree-preview"'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-derived-preview"'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-derived-tip"'));
  assert.ok(indexHtmlRaw.includes('id="cw-pds-validation-summary"'));

  const newWsFormTagMatch = /<form\b[^>]*\bid="new-workspace-form"[^>]*>/.exec(indexHtmlRaw);
  assert.ok(newWsFormTagMatch, 'index.html must declare #new-workspace-form');
  const newWsFormTag = newWsFormTagMatch[0];
  assert.ok(newWsFormTag.includes('cw-modal-shell'));
  assert.ok(newWsFormTag.includes('max-w-6xl'));
  assert.equal(newWsFormTag.includes('max-w-3xl'), false);
  assert.equal(newWsFormTag.includes('transition-[max-width]'), false);

  const modalShellCss = /\.cw-modal-shell\s*\{[^}]*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(modalShellCss.includes('height: min(88vh, 760px)'));
  const modalBodyCss = /\.cw-modal-body\s*\{[^}]*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(modalBodyCss.includes('scrollbar-gutter: stable'));
  const wizardSplitMedia =
    /@media\s*\(max-width:\s*1120px\)\s*\{\s*\.pds-wizard-split\s*\{[^}]*\}\s*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(wizardSplitMedia.includes('grid-template-columns: minmax(0, 1fr)'));
  const modeStageMedia =
    /@media\s*\(min-width:\s*1121px\)\s*\{\s*\.pds-mode-stage\s*\{[^}]*\}\s*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(modeStageMedia.includes('min-height: 184px'));
  const compactGridMedia =
    /@media\s*\(max-width:\s*720px\)\s*\{[\s\S]*?\.pds-repo-compact-grid\s*\{[^}]*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(compactGridMedia.includes('grid-template-columns: minmax(0, 1fr) minmax(0, 1fr)'));
  const treeBoxCss = /\.pds-tree-box\s*\{[^}]*\}/.exec(stylesCssRaw)?.[0] || '';
  assert.ok(treeBoxCss.includes('min-height:'));

  const form = domById.get('new-workspace-form');
  form.className = 'cw-modal-shell max-w-6xl w-full';
  const initialClassName = form.className;
  const chk = domById.get('cw-pds-enabled');
  chk.checked = true;
  await chk.dispatchEvent({ type: 'change', target: chk });

  assert.equal(form.className, initialClassName, 'enabling PDS must keep fixed modal width');
  assert.equal(form.classList.contains('max-w-3xl'), false);
  assert.equal(domById.get('cw-pds-status-pill').textContent, 'SINGLE_ROOT');
  const singleTreeLines = domById.get('cw-pds-tree-preview').innerHTML.split('\n');
  assert.ok(singleTreeLines.length >= 2);
  assert.equal(singleTreeLines[0].includes('SINGLE_ROOT'), false);
  assert.ok(singleTreeLines[1].includes('# SINGLE_ROOT'));
  const singleDerivedHtml = domById.get('cw-pds-derived-preview').innerHTML;
  assert.ok(singleDerivedHtml.includes('(根目录)'));
  assert.ok(singleDerivedHtml.includes('凭据：'));
  assert.ok(domById.get('cw-pds-derived-tip').textContent.includes('单仓模式默认以根目录作为 PRIMARY 仓库'));

  assert.equal(hooks.setPdsLayoutMode('cw', 'MULTI_SUBDIR'), true);
  assert.equal(form.className, initialClassName, 'switching to MULTI_SUBDIR must keep fixed modal width');
  assert.equal(domById.get('cw-pds-status-pill').textContent, 'MULTI_SUBDIR · 1 仓');
  const multiTreeLines = domById.get('cw-pds-tree-preview').innerHTML.split('\n');
  assert.ok(multiTreeLines.length >= 2);
  assert.equal(multiTreeLines[0].includes('容器根'), false);
  assert.ok(multiTreeLines[1].includes('# MULTI_SUBDIR 容器根'));
  assert.ok(domById.get('cw-pds-derived-tip').textContent.includes('多仓仅需填 Git URL'));

  assert.equal(hooks.setPdsLayoutMode('cw', 'SINGLE_ROOT'), true);
  assert.equal(form.className, initialClassName, 'switching back to SINGLE_ROOT must keep fixed modal width');
  assert.ok(domById.get('cw-pds-derived-tip').textContent.includes('单仓模式默认以根目录作为 PRIMARY 仓库'));
  assert.equal(hooks.setPdsLayoutMode('cw', 'MULTI_SUBDIR'), true);

  // Verify raw token redaction in both derived manifest preview & row footer
  domById.get('cw-pds-cred').value = 'raw-secret-xyz-1234';
  hooks.updatePdsRowField('cw', 0, 'git_repo_url', 'https://git.corp/platform/backend.git');
  const multiRepoTreeHtml = domById.get('cw-pds-tree-preview').innerHTML;
  assert.ok(multiRepoTreeHtml.includes('backend/'));
  assert.equal(
    multiRepoTreeHtml.includes('(.git · '),
    false,
    'MULTI_SUBDIR repo lines should omit redundant .git prefix'
  );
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

  // Unchecking cw-pds-enabled keeps fixed width, resets status pill & derived tip copy
  chk.checked = false;
  await chk.dispatchEvent({ type: 'change', target: chk });
  assert.equal(form.className, initialClassName, 'disabling PDS must keep fixed modal width');
  assert.equal(form.classList.contains('max-w-3xl'), false);
  assert.equal(domById.get('cw-pds-status-pill').textContent, '未启用');
  assert.ok(domById.get('cw-pds-derived-tip').textContent.includes('单仓模式默认以根目录作为 PRIMARY 仓库'));

  // Closing modal resets cw-modal-body scrollTop back to 0
  domById.get('cw-modal-body').scrollTop = 240;
  hooks.closeModal('create-workspace-modal');
  assert.equal(domById.get('cw-modal-body').scrollTop, 0);
});

test('P0-1: evalNodeCompat matches backend node_satisfies_process_data_store across data_roots, writable, and tags; SINGLE_ROOT #mig-pds-summary renders', () => {
  const { hooks, domById } = createMultiRepoHarness();
  const baseReq = {
    required_slots: 1,
    disk_quota_mb: 128,
    affinity_tags: ['linux'],
    process_data_store: {
      enabled: true,
      layout_mode: 'SINGLE_ROOT',
      sync_policy: 'REQUIRE_CLEAN_AND_PUSH',
      base_ref: 'main',
      required_disk_mb: 256,
      storage_tags: ['nvme'],
    },
  };
  const noRootsWithTags = {
    node_id: 'n-noroot',
    admin_status: 'ONLINE',
    health_status: 'HEALTHY',
    tunnel_connected: true,
    available_slots: 2,
    disk_free_mb: 2048,
    capability_tags: ['linux'],
    host_info: { data_roots: [] },
  };
  assert.ok(hooks.evalNodeCompat(noRootsWithTags, baseReq).some(m => m.includes('存储标签') || m.includes('storage_tags')));

  const roRootNode = {
    ...noRootsWithTags,
    host_info: {
      data_roots: [{ path: '/ro', writable: false, total_mb: 4096, available_mb: 2048, tags: ['nvme'] }],
    },
  };
  assert.ok(hooks.evalNodeCompat(roRootNode, baseReq).some(m => m.includes('数据盘根目录')));

  const validRootNode = {
    ...noRootsWithTags,
    host_info: {
      data_roots: [{ path: '/rw', writable: true, total_mb: 4096, available_mb: 512, tags: ['NVME'] }],
    },
  };
  assert.deepEqual(JSON.parse(JSON.stringify(hooks.evalNodeCompat(validRootNode, baseReq))), []);

  hooks.state.allWorkspaces = [
    {
      workspace_id: 'WS-SINGLE-MIG',
      required_slots: 1,
      disk_quota_mb: 128,
      affinity_tags: ['linux'],
      data_repo_dirty_count: 3,
      process_data_store: baseReq.process_data_store,
    },
  ];
  hooks.state.nodes = [{ ...validRootNode, name: 'Valid Root Node', max_slots: 4 }];
  hooks.openMigrateDialog('WS-SINGLE-MIG');
  const sumHtml = domById.get('mig-pds-summary').innerHTML;
  assert.equal(domById.get('mig-pds-summary').classList.contains('hidden'), false);
  assert.ok(sumHtml.includes('SINGLE_ROOT'));
  assert.ok(sumHtml.includes('REQUIRE_CLEAN_AND_PUSH'));
});

test('Scene 1-2 remediation: Windows/path/ref parity, empty row stays collapsed, duplicate banner suppressed, cred rotation, and checkbox-gated cancel recovery', async () => {
  const { hooks, domById, dispatchDocEvent } = createMultiRepoHarness({
    patchWorkspace: async () => {
      const err = new Error('[DIRTY_REPO_REMOVAL_GUARD] repo api has dirty changes');
      err.status = 409;
      err.body = { code: 'DIRTY_REPO_REMOVAL_GUARD' };
      throw err;
    },
  });

  // Backend path/ref validation parity
  const badRows = [
    { repo_id: 'a', mount_path: 'C:\\repo', git_repo_url: 'https://g/a.git', base_ref: 'taskflow/x', enabled: true },
    { repo_id: 'b', mount_path: 'svc/con.txt', git_repo_url: 'https://g/b.git', base_ref: 'main', enabled: true },
    { repo_id: 'c', mount_path: '.taskflow/sub', git_repo_url: 'https://g/c.git', base_ref: 'main', enabled: true },
  ];
  const valBad = hooks.validateMultiRepoDraftRows(badRows);
  assert.equal(valBad.ok, false);
  assert.ok(valBad.rowErrors[0].some(m => m.includes('盘符')));
  assert.ok(valBad.rowErrors[0].some(m => m.includes('taskflow/')));
  assert.ok(valBad.rowErrors[1].some(m => m.includes('Windows 保留设备名')));
  assert.ok(valBad.rowErrors[2].some(m => m.includes('.taskflow')));

  // F-P1-1 & F-P2-1: empty initial row does not auto-expand advOpen & duplicate #cw-pds-multi-err hidden when summary present
  domById.get('cw-pds-enabled').checked = true;
  hooks.setPdsLayoutMode('cw', 'MULTI_SUBDIR');
  assert.equal(hooks.pdsFormState.cw.rows[0].advOpen, false);
  assert.equal(domById.get('cw-pds-multi-err').classList.contains('hidden'), true);

  // F-P1-5 + F-P1-3 + F-P1-4: cred clear, checkbox gating, and cancel row recovery
  const ws = {
    workspace_id: 'WS-PATCH-REM',
    name: 'poly',
    status: 'PAUSED',
    priority: 'P1',
    common_goal: 'goal',
    current_epoch: 1,
    assigned_node_id: 'node-1',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      credential_ref: 'cred:old-def',
      repos: [
        { repo_id: 'api', mount_path: 'api', git_repo_url: 'https://g/api.git', base_ref: 'main', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
        { repo_id: 'web', mount_path: 'web', git_repo_url: 'https://g/web.git', base_ref: 'main', sync_policy: 'AUTO_COMMIT_PUSH', credential_ref: 'cred:web-own', enabled: true },
      ],
    },
    data_repos_state: [{ repo_id: 'api', branch: 'main', dirty_count: 2, ahead_count: 1 }],
  };
  hooks.state.allWorkspaces = [ws];
  hooks.openPatchWorkspaceModal('WS-PATCH-REM');
  assert.equal(domById.get('pm-pds-cred').value, 'cred:old-def');
  assert.equal(domById.get('pm-pds-cred-clear').classList.contains('hidden'), false);
  await domById.get('pm-pds-cred-clear').dispatchEvent({ type: 'click', target: domById.get('pm-pds-cred-clear') });
  assert.equal(domById.get('pm-pds-cred-apply-inherited-wrap').classList.contains('hidden'), false);
  domById.get('pm-pds-cred-apply-inherited').checked = false;
  const rotOut = hooks.readProcessDataStoreForm('pm', ws.process_data_store);
  assert.equal(rotOut.credential_ref, undefined);
  assert.equal(rotOut.repos[0].credential_ref, 'cred:old-def');
  assert.equal(rotOut.repos[1].credential_ref, 'cred:web-own');

  // Remove row 0 (api) -> trigger dirty guard -> check checkbox gate -> cancel restores row 0
  assert.equal(hooks.removePdsRepoRow('pm', 0), true);
  assert.equal(hooks.pdsFormState.pm.rows.length, 1);
  const form = domById.get('patch-workspace-form');
  await form.dispatchEvent({ type: 'submit', target: form });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(domById.get('confirm-modal-check-wrap').classList.contains('hidden'), false);
  assert.equal(domById.get('confirm-modal-ok').disabled, true);
  domById.get('confirm-modal-check').checked = true;
  domById.get('confirm-modal-check').onchange();
  assert.equal(domById.get('confirm-modal-ok').disabled, false);

  hooks.closeModal('confirm-modal');
  assert.equal(hooks.pdsFormState.pm.rows.length, 2);
  assert.equal(hooks.pdsFormState.pm.rows[0].repo_id, 'api');
  await dispatchDocEvent({ type: 'click', target: domById.get('patch-workspace-modal') });
});

test('Scene 3-4 remediation: NO_CHANGES emerald, ?repo_id= forwarding, DETACHED_HEAD + git popover, partial status race, and migration/state details', async () => {
  const calls = { tree: [], search: [], content: [] };
  const statesResp = [
    {
      epoch: 2,
      context_revision: 5,
      commit_reason: 'MIGRATION',
      purged_ephemeral_count: 1,
      committed_at: '2026-12-12T10:00:00Z',
      git_branch: 'master',
      git_commit_sha: '111122223333',
      committed_by_node: 'node-2',
      context_digest_sha256: 'digest123',
      active_item_cursor: null,
      data_repos_snapshot: [
        { repo_id: 'api', branch: 'main', commit_sha: 'abcdef123456', skipped_read_only: false },
        { repo_id: 'dep', branch: 'main', commit_sha: '999900001111', skipped_read_only: true },
      ],
    },
  ];
  let partialResolve;
  let gitReqNum = 0;
  const { hooks, domById, createEl, dispatchDocEvent } = createMultiRepoHarness({
    getWorkspaceFileTree: async (wsId, opts) => {
      calls.tree.push({ wsId, opts });
      return { source: 'AGENT_LIVE', can_live: true, data_layout_mode: 'MULTI_SUBDIR', entries: [] };
    },
    searchWorkspaceFiles: async (wsId, opts) => {
      calls.search.push({ wsId, opts });
      return { entries: [] };
    },
    getWorkspaceFileContent: async (wsId, path, opts) => {
      calls.content.push({ wsId, path, opts });
      return { content: 'ok', is_binary: false };
    },
    getWorkspaceStates: async () => statesResp,
    getWorkspaceGitStatus: async (wsId, opts) => {
      gitReqNum++;
      if (opts.repoId === 'api') {
        return new Promise(res => {
          partialResolve = () =>
            res({
              workspace_id: wsId,
              layout_mode: 'MULTI_SUBDIR',
              data_repos: [{ repo_id: 'api', enabled: true, status: { branch: 'main', head_sha: 'oldpartial' } }],
            });
        });
      }
      return {
        workspace_id: wsId,
        layout_mode: 'MULTI_SUBDIR',
        data_repos: [
          { repo_id: 'api', enabled: true, status: { branch: 'main', head_sha: 'freshfull' } },
          { repo_id: 'dep', enabled: true, status: { branch: 'main', head_sha: 'depfull' } },
        ],
      };
    },
  });

  const ws = {
    workspace_id: 'WS-S34',
    name: 's34',
    status: 'PAUSED',
    assigned_node_id: 'node-1',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        { repo_id: 'api', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
        { repo_id: 'dep', sync_policy: 'READ_ONLY_PULL', enabled: true },
      ],
    },
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.liveConsole.wsId = 'WS-S34';
  hooks.state.liveConsole.open = true;
  hooks.state.wsGitStatusById['WS-S34'] = {
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: { enabled: false },
    data_repos: [
      {
        repo_id: 'api',
        sync_policy: 'AUTO_COMMIT_PUSH',
        enabled: true,
        status: { scope: 'DATA', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, branch: 'HEAD', sync_state: 'DETACHED_HEAD' },
      },
      {
        repo_id: 'dep',
        sync_policy: 'READ_ONLY_PULL',
        enabled: true,
        status: { scope: 'DATA', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, branch: 'main', sync_state: 'IN_SYNC' },
      },
    ],
  };

  // F-P1-10 & F-P1-11: DETACHED_HEAD pill text + popover toggle
  hooks.renderWorkspaceConsoleGitPill();
  const pillHtml = domById.get('wc-git-pill').innerHTML;
  assert.ok(pillHtml.includes('游离HEAD'));
  assert.ok(pillHtml.includes('data-wc-git-popover-toggle="WS-S34"'));
  const toggleBtn = domById.get('wc-git-pill').querySelector('[data-wc-git-popover-toggle="WS-S34"]');
  await dispatchDocEvent({ type: 'click', target: toggleBtn });
  assert.equal(domById.get('wc-git-popover').classList.contains('hidden'), false);
  assert.ok(domById.get('wc-git-popover').innerHTML.includes('一键全部拉取'));

  // F-P1-12: out-of-order stale partial refresh does not clobber newer full refresh
  const pPartial = hooks.loadWorkspaceGitStatus('WS-S34', { scope: 'data', repoId: 'api', silent: true });
  await hooks.loadWorkspaceGitStatus('WS-S34', { scope: 'all', silent: true });
  partialResolve();
  await pPartial;
  assert.equal(hooks.state.wsGitStatusById['WS-S34'].data_repos[0].status.head_sha, 'freshfull');

  // F-P1-8 & F-P1-9 & F-P2-3: NO_CHANGES emerald, ALL cards, batch push text, ?repo_id= forwarding
  hooks.feState.open = true;
  hooks.feState.wsId = 'WS-S34';
  hooks.feState.scope = 'data';
  hooks.feState.selectedRepoId = 'ALL';
  hooks.feState.search = 'handler';
  hooks.feState.treeData = { can_live: true, data_layout_mode: 'MULTI_SUBDIR', entries: [] };
  hooks.feState.lastDataOpReceipt = {
    wsId: 'WS-S34',
    op: 'refresh',
    isBatch: true,
    results: [{ repo_id: 'api', status: 'NO_CHANGES', branch: 'main', head_commit_sha: 'abc12345' }],
  };
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  const barHtml = domById.get('fe-data-git-bar').innerHTML;
  assert.ok(barHtml.includes('border-emerald-200'));
  assert.ok(barHtml.includes('全部推送（跳过只读仓）'));

  const chipBtn = createEl('button');
  chipBtn.setAttribute('data-fe-select-repo', 'api');
  chipBtn.dataset.feSelectRepo = 'api';
  await dispatchDocEvent({ type: 'click', target: chipBtn });
  await hooks.loadWorkspaceFilePreview('src/main.rs');
  assert.ok(calls.tree.some(c => c.opts.repoId === 'api'));
  assert.ok(calls.search.some(c => c.opts.repoId === 'api'));
  assert.ok(calls.content.some(c => c.opts.repoId === 'api'));

  // F-P1-13: READ_ONLY_PULL SHA, migration detail modal, and states snapshot
  hooks.state.migrations = [
    {
      order_id: 'MIG-S4',
      workspace_id: 'WS-S34',
      action_type: 'MIGRATE',
      migration_mode: 'LIVE_CHECKPOINT',
      phase: 'ROLLED_BACK',
      from_epoch: 1,
      to_epoch: 2,
      base_context_revision: 4,
      sealed_data_repos: [
        { repo_id: 'api', commit_sha: '1234567890', branch: 'main', skipped_read_only: false },
        { repo_id: 'dep', commit_sha: 'feedface11', branch: 'main', skipped_read_only: true },
      ],
      error_detail: 'REQUIRE_CLEAN_AND_PUSH blocked api',
    },
  ];
  hooks.renderMigrations();
  const migHtml = domById.get('migrations-tbody').innerHTML;
  assert.ok(migHtml.includes('dep@feedface (只读跳过)'));
  assert.ok(migHtml.includes('data-repo-id="api"'));
  hooks.openMigrationDetailModal('MIG-S4');
  assert.equal(domById.get('migration-detail-modal').classList.contains('hidden'), false);
  assert.ok(domById.get('mig-detail-body').innerHTML.includes('mig-stepper'));
  assert.ok(domById.get('mig-detail-body').innerHTML.includes('feedface11'));

  await hooks.openStatesModal('WS-S34');
  assert.ok(domById.get('states-list').innerHTML.includes('dep@99990000'));
});

test('Scene 5 remediation: harvest audit per-repo checkbox & empty preservation, plus wizard repo_ids strict rules & path owner', async () => {
  const syncPayloads = [];
  const ws = {
    workspace_id: 'WS-S5',
    name: 's5',
    process_data_store: {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      repos: [
        { repo_id: 'api', mount_path: 'services/api', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
        { repo_id: 'web', mount_path: 'web', base_ref: 'main', sync_policy: 'AUTO_COMMIT_PUSH', enabled: true },
      ],
    },
    data_repos_state: [
      { repo_id: 'api', head_sha: 'aaa1111' },
      { repo_id: 'web', head_sha: 'bbb2222' },
    ],
  };
  const { hooks, domById, createEl, dispatchDocEvent } = createMultiRepoHarness({
    syncWorkspaceDeliveryState: async (_wsId, payload) => {
      syncPayloads.push(payload);
      return { updated_draft_ids: [], flushed_draft_md_ids: [] };
    },
  });
  hooks.state.allWorkspaces = [ws];
  hooks.state.wsHarvestAuditModalWsId = 'WS-S5';
  hooks.state.wsHarvestAuditById['WS-S5'] = {
    workspace_id: 'WS-S5',
    level: 'HEALTHY',
    checks: [],
  };

  hooks.renderHarvestAuditModal('WS-S5');
  assert.ok(domById.get('harvest-audit-modal-body').innerHTML.includes('不自动结单 DISPATCHED 草案'));
  // Simulate user clearing api SHA input to "" and unchecking web repo, then verify re-render preserves ""
  const apiShaInp = domById.get('ha-sync-repo-sha-api');
  apiShaInp.value = '';
  await dispatchDocEvent({ type: 'input', target: apiShaInp });
  const webChk = domById.get('ha-sync-repo-chk-web');
  webChk.checked = false;
  await dispatchDocEvent({ type: 'change', target: webChk });
  hooks.renderHarvestAuditModal('WS-S5');
  assert.equal(domById.get('ha-sync-repo-sha-api').value, '');
  assert.equal(domById.get('ha-sync-repo-chk-web').checked, false);

  domById.get('ha-sync-repo-sha-api').value = 'cafebabe1';
  const syncBtn = createEl('button');
  syncBtn.setAttribute('data-harvest-action', 'sync-delivery');
  await dispatchDocEvent({ type: 'click', target: syncBtn });
  assert.equal(syncPayloads.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(syncPayloads[0].commit_shas)), { api: 'cafebabe1' });

  // Wizard repo_ids strict validation + path owner matching
  assert.equal(hooks.resolveMultiRepoOwnerForPath('services/api/src/lib.rs', ws.process_data_store)?.repo_id, 'api');
  assert.equal(hooks.resolveMultiRepoOwnerForPath('artifacts/design.md', ws.process_data_store), null);

  const badCase = hooks.validateContextRefreshDraft({
    commonGoal: 'goal',
    tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 },
    tier0Files: [],
    charterNotes: [],
    features: [{ feature_key: 'f1', weight: 80, repo_ids: ['INVALID_ID'] }],
    tier2Files: [],
    pinnedT2Notes: [],
    lockedPaths: [],
    reanchorTurnInterval: 10,
    reanchorDeltaBytes: 131072,
  });
  assert.equal(badCase.ok, false);
  assert.equal(badCase.errorField, 'repo_ids');

  const dupCase = hooks.validateContextRefreshDraft({
    commonGoal: 'goal',
    tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 },
    tier0Files: [],
    charterNotes: [],
    features: [{ feature_key: 'f1', weight: 80, repo_ids: ['api', 'api'] }],
    tier2Files: [],
    pinnedT2Notes: [],
    lockedPaths: [],
    reanchorTurnInterval: 10,
    reanchorDeltaBytes: 131072,
  });
  assert.equal(dupCase.ok, false);
  assert.ok(dupCase.error.includes('重复'));
});

test('create workspace modal defaults Git main branch to master while preserving ACP session_key main', async () => {
  assert.match(indexHtmlRaw, /id="cw-ext-branch"[^>]*value="master"/);
  assert.match(indexHtmlRaw, /id="cw-pds-base-ref"[^>]*value="master"/);
  assert.match(indexHtmlRaw, /id="pm-pds-base-ref"[^>]*value="master"/);
  assert.match(indexHtmlRaw, /id="cw-git-hint"[^>]*>由内置仓库托管上下文与代码（master）</);
  assert.match(indexHtmlRaw, /id="cw-acp-session-key"[^>]*value="main"/);

  const createdPayloads = [];
  const { hooks, domById } = createMultiRepoHarness({
    createWorkspace: async payload => {
      createdPayloads.push(JSON.parse(JSON.stringify(payload)));
      return { workspace_id: `WS-NEW-${createdPayloads.length}`, name: payload.name, status: 'UNBOUND' };
    },
    getWorkspaces: async () => [],
    getOverview: async () => ({ status_breakdown: {} }),
    getNodes: async () => [],
  });

  hooks.setCwGitSource('BUILTIN_MANAGED');
  assert.equal(domById.get('cw-git-hint').textContent, '由内置仓库托管上下文与代码（master）');
  assert.equal(domById.get('cw-ext-branch').value, 'master');
  assert.equal(domById.get('cw-pds-base-ref').value, 'master');
  assert.equal(domById.get('cw-acp-session-key').value, 'main');
  assert.equal(hooks.createEmptyPdsRow().base_ref, 'master');

  domById.get('cw-ext-branch').value = 'develop';
  domById.get('cw-pds-base-ref').value = 'release';
  hooks.resetCreatePdsModalUI();
  assert.equal(domById.get('cw-ext-branch').value, 'master');
  assert.equal(domById.get('cw-pds-base-ref').value, 'master');

  // BUILTIN_MANAGED submission defaults base_ref to master
  domById.get('cw-name').value = 'ws-default-master';
  domById.get('cw-goal').value = 'verify master branch default';
  await domById.get('new-workspace-form').dispatchEvent({ type: 'submit' });
  assert.equal(createdPayloads.length, 1);
  assert.deepEqual(createdPayloads[0].git_source, { source: 'BUILTIN_MANAGED', base_ref: 'master' });

  // EXTERNAL with blank branch defaults to master; explicit legacy main stays preserved
  hooks.setCwGitSource('EXTERNAL');
  domById.get('cw-name').value = 'ws-ext-empty';
  domById.get('cw-goal').value = 'ext blank defaults master';
  domById.get('cw-ext-url').value = 'https://git.example.com/team/ext.git';
  domById.get('cw-ext-branch').value = '';
  await domById.get('new-workspace-form').dispatchEvent({ type: 'submit' });
  assert.equal(createdPayloads.length, 2);
  assert.equal(createdPayloads[1].git_source.base_ref, 'master');

  hooks.setCwGitSource('EXTERNAL');
  domById.get('cw-name').value = 'ws-ext-explicit-main';
  domById.get('cw-goal').value = 'ext explicit main preserved';
  domById.get('cw-ext-url').value = 'https://git.example.com/team/ext.git';
  domById.get('cw-ext-branch').value = 'main';
  await domById.get('new-workspace-form').dispatchEvent({ type: 'submit' });
  assert.equal(createdPayloads.length, 3);
  assert.equal(createdPayloads[2].git_source.base_ref, 'main');
  assert.equal(domById.get('cw-acp-session-key').value, 'main');
});

test('multi-repo PDS supports explicit PRIMARY promotion, preserves non-first PRIMARY on populate, and warns on SSH+HTTP cred', () => {
  const { hooks, domById } = createMultiRepoHarness();
  assert.equal(hooks.isSshGitRepoUrl('git@github.com:muidea/magicEngine.git'), true);
  assert.equal(hooks.isSshGitRepoUrl('ssh://git@github.com:443/muidea/magic.git'), true);
  assert.equal(hooks.isSshGitRepoUrl('https://github.com/muidea/magic.git'), false);
  assert.equal(hooks.isSshGitRepoUrl('C:\\repos\\magic.git'), false);

  hooks.populateProcessDataStoreForm(
    'pm',
    {
      enabled: true,
      layout_mode: 'MULTI_SUBDIR',
      credential_ref: 'cred:CRED-HTTP',
      repos: [
        { repo_id: 'common', mount_path: 'common', git_repo_url: 'git@github.com:muidea/magicCommon.git', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', role: 'COMPONENT', enabled: true },
        { repo_id: 'platform', mount_path: 'platform', git_repo_url: 'https://github.com/muidea/magicPlatform.git', base_ref: 'master', sync_policy: 'AUTO_COMMIT_PUSH', role: 'PRIMARY', enabled: true },
      ],
    },
    'master',
    { layoutLocked: true }
  );
  // Preserves explicit non-first PRIMARY from server.
  assert.deepEqual(
    hooks.deriveMultiRepoRoles(hooks.pdsFormState.pm.rows).slice(),
    ['COMPONENT', 'PRIMARY']
  );
  // Promoting row 0 switches PRIMARY to row 0.
  assert.equal(hooks.setPdsPrimaryRepoRow('pm', 0), true);
  assert.deepEqual(
    hooks.deriveMultiRepoRoles(hooks.pdsFormState.pm.rows).slice(),
    ['PRIMARY', 'COMPONENT']
  );
  // Switching row 0 to READ_ONLY_PULL demotes it to DEPENDENCY and falls back to row 1 as PRIMARY.
  hooks.updatePdsRowField('pm', 0, 'sync_policy', 'READ_ONLY_PULL');
  assert.deepEqual(
    hooks.deriveMultiRepoRoles(hooks.pdsFormState.pm.rows).slice(),
    ['DEPENDENCY', 'PRIMARY']
  );
  // SSH URL + inherited HTTP cred renders non-blocking warning while validation stays ok.
  const listHtml = domById.get('pm-pds-repos-list').innerHTML;
  assert.ok(listHtml.includes('data-pds-ssh-cred-warn="0"'));
  assert.ok(listHtml.includes('SSH 地址不会使用上方 HTTP 凭据'));
  const val = hooks.validateMultiRepoDraftRows(hooks.pdsFormState.pm.rows);
  assert.equal(val.ok, true);
});

test('console git popover widens layout, prevents truncation, sorts alerts first, filters, clamps viewport, and resets cleanly', async () => {
  assert.ok(indexHtmlRaw.includes('id="wc-git-popover-wrap"'));
  assert.ok(indexHtmlRaw.includes('id="wc-git-popover" role="dialog"'));
  assert.ok(indexHtmlRaw.includes('wc-git-popover hidden'));
  assert.ok(!indexHtmlRaw.includes('id="wc-git-popover" class="hidden absolute left-0 top-full mt-1.5 w-80 sm:w-96'));
  assert.ok(stylesCssRaw.includes('.wc-git-popover {'));
  assert.ok(stylesCssRaw.includes('width: min(36rem, calc(100vw - 1.5rem));'));
  assert.ok(stylesCssRaw.includes('.wc-git-popover-list {'));
  assert.ok(stylesCssRaw.includes('overscroll-behavior: contain;'));

  const h = createMultiRepoHarness();
  const { hooks, domById, dispatchDocEvent, createEl, sandbox } = h;
  for (const [elId, el] of domById.entries()) {
    if (elId.endsWith('-modal') || elId.endsWith('-backdrop')) {
      el.classList.add('hidden');
    }
  }
  const wsId = 'WS-11REPOS';
  const longWsBranch = 'ws/WS-20261220-7F7F93/epoch-1';
  const repoNames = [
    'magiccommon',
    'magicengine',
    'magicorm',
    'magicplatform',
    'magicrunner',
    'magiccas',
    'magiceesign-deployment-tools',
    'magicos-runtime-gateway',
    'magicpanel-web-console',
    'magicstorage-driver-kit',
    'magicsdk-integration-docs',
  ];
  const dataRepos = repoNames.map((name, idx) => {
    let syncPolicy = 'AUTO_COMMIT_PUSH';
    let role = idx === 3 ? 'PRIMARY' : 'COMPONENT';
    const status = {
      scope: 'DATA',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      branch: 'master',
      head_sha: `aaaa000${idx.toString(16)}1234`,
      dirty_count: 0,
      conflicted_count: 0,
      sync_state: 'IN_SYNC',
      ahead_count: 0,
      behind_count: 0,
      error: '',
    };
    if (name === 'magiccas') {
      // Dirty writable repo buried in the middle of the config list
      status.dirty_count = 14;
    } else if (name === 'magicpanel-web-console') {
      status.sync_state = 'NO_TRACKING_REF';
    } else if (name === 'magicos-runtime-gateway') {
      status.sync_state = 'DIVERGED';
      status.ahead_count = 2;
      status.behind_count = 3;
    } else if (name === 'magicstorage-driver-kit') {
      status.sync_state = 'REMOTE_UNREACHABLE';
      status.error = '<script>alert(1)</script> ssh timeout';
    } else if (name === 'magicsdk-integration-docs') {
      // READ_ONLY_PULL with dirty files must stay clean/synced (not alert)
      syncPolicy = 'READ_ONLY_PULL';
      role = 'DEPENDENCY';
      status.dirty_count = 7;
    }
    return {
      repo_id: name,
      mount_path: name === 'magiccommon' ? 'libs/magiccommon' : name,
      role,
      sync_policy: syncPolicy,
      enabled: true,
      status,
    };
  });

  const ws = {
    workspace_id: wsId,
    name: '11-repo workspace',
    status: 'ACTIVE',
    assigned_node_id: 'node-a',
    process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR', repos: dataRepos },
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.workspaces = [ws];
  hooks.state.liveConsole.wsId = wsId;
  hooks.state.liveConsole.open = true;
  hooks.state.liveConsole.fullscreen = false;
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: {
      scope: 'WORKSPACE',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      branch: longWsBranch,
      head_sha: 'dfb133c89999',
      dirty_count: 0,
      conflicted_count: 0,
      sync_state: 'IN_SYNC',
    },
    data_repos: dataRepos,
  };

  // Severity helper parity with pill
  assert.equal(hooks.classifyGitRepoPopoverSeverity(dataRepos[10].status, 'READ_ONLY_PULL').hasAlert, false);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(dataRepos[5].status, 'AUTO_COMMIT_PUSH').severity, 1);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(dataRepos[7].status, 'AUTO_COMMIT_PUSH').severity, 2);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(dataRepos[8].status, 'AUTO_COMMIT_PUSH').severity, 1);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(dataRepos[9].status, 'AUTO_COMMIT_PUSH').severity, 2);

  hooks.renderWorkspaceConsoleGitPill();
  const pillEl = domById.get('wc-git-pill');
  const popEl = domById.get('wc-git-popover');
  assert.ok(pillEl.innerHTML.includes('数据目录(4/11仓)'));
  assert.ok(pillEl.innerHTML.includes('aria-expanded="false"'));
  assert.ok(pillEl.innerHTML.includes('aria-controls="wc-git-popover"'));

  // Open popover via toggle button
  const toggleBtn = pillEl.querySelector('[data-wc-git-popover-toggle="WS-11REPOS"]');
  await dispatchDocEvent({ type: 'click', target: toggleBtn });
  assert.equal(popEl.classList.contains('hidden'), false);
  assert.equal(toggleBtn.getAttribute('aria-expanded'), 'true');

  const html = popEl.innerHTML;
  // All 11 repo names shown in full with zero truncation class on repo title, plus full branch name
  for (const name of repoNames) {
    assert.ok(html.includes(`>${name}</span>`), `missing full repo_id: ${name}`);
    assert.ok(!html.includes(`truncate">${name}`), `repo_id must not use truncate: ${name}`);
  }
  assert.ok(html.includes(`${longWsBranch}@dfb133c8`));
  assert.ok(html.includes('libs/magiccommon/'));
  assert.ok(html.includes('主仓'));
  assert.ok(html.includes('分叉 ↑2/↓3 提交'));
  assert.ok(html.includes('无远端追踪'));
  assert.ok(html.includes('14 未提交'));
  assert.ok(html.includes('远端失败'));
  assert.ok(html.includes('&lt;script&gt;alert(1)&lt;/script&gt; ssh timeout'));
  assert.ok(!html.includes('<script>alert(1)</script>'));
  // READ_ONLY_PULL synced repo displays both 只读 and 已同步 and ignores dirty_count=7
  assert.ok(html.includes('magicsdk-integration-docs'));
  assert.ok(html.includes('只读'));
  assert.ok(!html.includes('7 未提交'));
  // Sub-bar summary and filter controls
  assert.ok(html.includes('数据子仓 共 11 仓 · 4 仓待关注'));
  assert.ok(html.includes('全部 (11)'));
  assert.ok(html.includes('仅看待关注 (4)'));
  // Alert repos sorted before clean synced repos (urgent severity 2 first, then severity 1, then severity 0)
  const idxDiverged = html.indexOf('>magicos-runtime-gateway</span>');
  const idxUnreachable = html.indexOf('>magicstorage-driver-kit</span>');
  const idxDirty = html.indexOf('>magiccas</span>');
  const idxNoTrack = html.indexOf('>magicpanel-web-console</span>');
  const idxCleanFirst = html.indexOf('>magiccommon</span>');
  assert.ok(idxDiverged > 0 && idxUnreachable > idxDiverged && idxDirty > idxUnreachable && idxNoTrack > idxDirty && idxCleanFirst > idxNoTrack);

  // Switch filter to alerts only
  const alertsBtn = createEl('button');
  alertsBtn.setAttribute('data-wc-git-filter', 'alerts');
  alertsBtn.setAttribute('data-wc-git-in-popover', '1');
  await dispatchDocEvent({ type: 'click', target: alertsBtn });
  assert.equal(popEl.classList.contains('hidden'), false, 'clicking filter inside popover must not close it');
  assert.ok(popEl.innerHTML.includes('>magiccas</span>'));
  assert.ok(popEl.innerHTML.includes('>magicstorage-driver-kit</span>'));
  assert.ok(!popEl.innerHTML.includes('>magiccommon</span>'));
  assert.ok(!popEl.innerHTML.includes('>magicsdk-integration-docs</span>'));

  // Loading state disables refresh button
  hooks.state.wsGitStatusLoading[wsId] = true;
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('核对中...'));
  assert.ok(popEl.innerHTML.includes('disabled'));
  hooks.state.wsGitStatusLoading[wsId] = false;

  // Viewport clamping shifts popover left when near right edge
  sandbox.window.innerWidth = 800;
  domById.get('wc-git-popover-wrap').getBoundingClientRect = () => ({ left: 500, width: 160 });
  popEl.getBoundingClientRect = () => ({ left: 500, width: 576 });
  hooks.positionWorkspaceGitPopover();
  assert.equal(popEl.style.left, '-288px');

  // Escape closes popover, resets style.left and aria-expanded, and restores focus
  let focused = false;
  const freshToggle = pillEl.querySelector('[data-wc-git-popover-toggle="WS-11REPOS"]');
  freshToggle.focus = () => {
    focused = true;
  };
  await dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(popEl.classList.contains('hidden'), true);
  assert.equal(popEl.style.left, '');
  assert.equal(focused, true);

  // Re-opening resets filter back to 'all'
  hooks.setWorkspaceConsoleGitPopoverOpen(true, { wsId });
  assert.ok(popEl.innerHTML.includes('>magiccommon</span>'));

  // Outside click closes popover
  const outsideEl = createEl('div');
  await dispatchDocEvent({ type: 'click', target: outsideEl });
  assert.equal(popEl.classList.contains('hidden'), true);

  // Auto-reset filter when all alerts clear
  hooks.setWorkspaceConsoleGitPopoverOpen(true, { wsId });
  await dispatchDocEvent({ type: 'click', target: alertsBtn });
  assert.ok(!popEl.innerHTML.includes('>magiccommon</span>'));
  for (const r of dataRepos) {
    r.status.dirty_count = 0;
    r.status.sync_state = 'IN_SYNC';
    r.status.error = '';
  }
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('全部已同步'));
  assert.ok(popEl.innerHTML.includes('>magiccommon</span>'));

  // File explorer multi-repo overview card grid includes max height scroll and title attributes
  hooks.feState.open = true;
  hooks.feState.wsId = wsId;
  hooks.feState.scope = 'data';
  hooks.feState.selectedRepoId = 'ALL';
  hooks.feState.treeData = { can_live: true, data_layout_mode: 'MULTI_SUBDIR', entries: [] };
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  const feBarHtml = domById.get('fe-data-git-bar').innerHTML;
  assert.ok(feBarHtml.includes('max-h-44 overflow-y-auto pr-0.5'));
  assert.ok(feBarHtml.includes('title="magiceesign-deployment-tools"'));
});

test('RCY-4ADAECE16713 F-01/F-02/F-03: popover async loading guard, filter reset parity, and read-only/non-IN_SYNC badges', async () => {
  let fetchCount = 0;
  let resolveFetch = null;
  const wsId = 'WS-RCY-4ADAE';
  const h = createMultiRepoHarness({
    getWorkspaceGitStatus: () => {
      fetchCount += 1;
      return new Promise(resolve => {
        resolveFetch = resolve;
      });
    },
  });
  const { hooks, domById, dispatchDocEvent, createEl } = h;
  for (const [elId, el] of domById.entries()) {
    if (elId.endsWith('-modal') || elId.endsWith('-backdrop')) {
      el.classList.add('hidden');
    }
  }

  const makeRepo = (repoId, statusOverrides = {}, syncPolicy = 'AUTO_COMMIT_PUSH') => ({
    repo_id: repoId,
    mount_path: repoId,
    role: syncPolicy === 'READ_ONLY_PULL' ? 'DEPENDENCY' : 'COMPONENT',
    sync_policy: syncPolicy,
    enabled: true,
    status: {
      scope: 'DATA',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      branch: 'master',
      head_sha: '112233445566',
      dirty_count: 0,
      conflicted_count: 0,
      ahead_count: 0,
      behind_count: 0,
      sync_state: 'IN_SYNC',
      error: '',
      ...statusOverrides,
    },
  });

  const ws = {
    workspace_id: wsId,
    name: 'rcy-4adae',
    status: 'ACTIVE',
    assigned_node_id: 'node-a',
    process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR', repos: [] },
  };
  const gs = {
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: {
      scope: 'WORKSPACE',
      enabled: true,
      source: 'AGENT_LIVE',
      is_git_repo: true,
      branch: 'ws/WS-RCY-4ADAE/epoch-1',
      head_sha: 'abcdef012345',
      dirty_count: 2,
      conflicted_count: 0,
      sync_state: 'IN_SYNC',
    },
    data_repos: [
      makeRepo('writable-dirty', { dirty_count: 1 }),
      makeRepo('writable-clean', {}),
      makeRepo('ro-behind', { sync_state: 'BEHIND', behind_count: 3 }, 'READ_ONLY_PULL'),
      makeRepo('ro-diverged', { sync_state: 'DIVERGED', ahead_count: 1, behind_count: 2 }, 'READ_ONLY_PULL'),
      makeRepo('ro-detached', { sync_state: 'DETACHED_HEAD', detached_head: true }, 'READ_ONLY_PULL'),
      makeRepo('ro-synced', { sync_state: 'IN_SYNC' }, 'READ_ONLY_PULL'),
      makeRepo('no-remote', { sync_state: 'NO_REMOTE' }),
      makeRepo('unborn', { sync_state: 'UNBORN_BRANCH' }),
      makeRepo('unknown-live', { sync_state: 'UNKNOWN' }),
      makeRepo('cached-unknown', { source: 'CONTROL_CACHE', sync_state: 'UNKNOWN' }),
    ],
  };

  hooks.state.allWorkspaces = [ws];
  hooks.state.workspaces = [ws];
  hooks.state.liveConsole.wsId = wsId;
  hooks.state.liveConsole.open = true;
  hooks.state.liveConsole.fullscreen = false;
  hooks.state.wsGitStatusById[wsId] = gs;

  hooks.renderWorkspaceConsoleGitPill();
  hooks.setWorkspaceConsoleGitPopoverOpen(true, { wsId });
  const popEl = domById.get('wc-git-popover');

  // [F-03]: Severity stays non-alert for READ_ONLY_PULL BEHIND/DIVERGED/DETACHED_HEAD,
  // while cards render accurate badges instead of false green '已同步'.
  assert.equal(hooks.classifyGitRepoPopoverSeverity(gs.data_repos[2].status, 'READ_ONLY_PULL').hasAlert, false);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(gs.data_repos[3].status, 'READ_ONLY_PULL').hasAlert, false);
  assert.equal(hooks.classifyGitRepoPopoverSeverity(gs.data_repos[4].status, 'READ_ONLY_PULL').hasAlert, false);

  const extractCard = repoId => {
    const html = popEl.innerHTML;
    const marker = `>${repoId}</span>`;
    const pos = html.indexOf(marker);
    assert.ok(pos > 0, `card missing for ${repoId}`);
    const start = html.lastIndexOf('<div class="p-2.5 rounded-lg border', pos);
    const nextStart = html.indexOf('<div class="p-2.5 rounded-lg border', pos);
    return html.slice(start, nextStart === -1 ? html.length : nextStart);
  };

  const roBehindCard = extractCard('ro-behind');
  assert.ok(roBehindCard.includes('只读') && roBehindCard.includes('↓3 提交'));
  assert.ok(roBehindCard.includes('只读参考仓落后远端'));
  assert.ok(!roBehindCard.includes('已同步'));

  const roDivergedCard = extractCard('ro-diverged');
  assert.ok(roDivergedCard.includes('只读') && roDivergedCard.includes('分叉 ↑1/↓2 提交'));
  assert.ok(!roDivergedCard.includes('已同步'));

  const roDetachedCard = extractCard('ro-detached');
  assert.ok(roDetachedCard.includes('只读') && roDetachedCard.includes('游离HEAD'));
  assert.ok(!roDetachedCard.includes('已同步'));

  const roSyncedCard = extractCard('ro-synced');
  assert.ok(roSyncedCard.includes('只读') && roSyncedCard.includes('已同步'));

  const noRemoteCard = extractCard('no-remote');
  assert.ok(noRemoteCard.includes('无远端') && !noRemoteCard.includes('已同步'));

  const unbornCard = extractCard('unborn');
  assert.ok(unbornCard.includes('空仓库') && !unbornCard.includes('已同步'));

  const unknownLiveCard = extractCard('unknown-live');
  assert.ok(unknownLiveCard.includes('状态未知') && !unknownLiveCard.includes('已同步'));

  const cachedCard = extractCard('cached-unknown');
  assert.ok(cachedCard.includes('离线缓存') && !cachedCard.includes('已同步') && !cachedCard.includes('状态未知'));

  // [F-01]: Clicking [data-git-refresh-ws] immediately updates popover to loading/disabled,
  // blocks duplicate in-flight clicks, and restores on finally with fresh data.
  const refreshBtn = createEl('button');
  refreshBtn.setAttribute('data-git-refresh-ws', wsId);
  refreshBtn.setAttribute('data-git-scope', 'all');
  refreshBtn.setAttribute('data-wc-git-in-popover', '1');

  const p1 = dispatchDocEvent({ type: 'click', target: refreshBtn });
  assert.equal(fetchCount, 1);
  assert.equal(hooks.state.wsGitStatusLoading[wsId], true);
  assert.ok(popEl.innerHTML.includes('核对中...'));
  assert.ok(popEl.innerHTML.includes('disabled'));

  // Duplicate click while in flight must NOT fire a second request
  await dispatchDocEvent({ type: 'click', target: refreshBtn });
  assert.equal(fetchCount, 1);

  const refreshedGs = JSON.parse(JSON.stringify(gs));
  refreshedGs.data_repos[1].status.head_sha = '998877665544';
  resolveFetch(refreshedGs);
  await p1;

  assert.equal(hooks.state.wsGitStatusLoading[wsId], false);
  assert.ok(!popEl.innerHTML.includes('核对中...'));
  assert.ok(popEl.innerHTML.includes('检查远端'));
  assert.ok(popEl.innerHTML.includes('master@99887766'));

  // [F-02] Scenario A: wsHasAlert === true while dataRepos alerts drop to 0 -> filter resets to 'all'
  const alertsBtn = createEl('button');
  alertsBtn.setAttribute('data-wc-git-filter', 'alerts');
  alertsBtn.setAttribute('data-wc-git-in-popover', '1');
  await dispatchDocEvent({ type: 'click', target: alertsBtn });
  assert.ok(!popEl.innerHTML.includes('>writable-clean</span>'));
  hooks.state.wsGitStatusById[wsId].data_repos.forEach(r => {
    r.status.dirty_count = 0;
    r.status.sync_state = 'IN_SYNC';
  });
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(!popEl.innerHTML.includes('data-wc-git-filter="alerts"'));
  assert.ok(popEl.innerHTML.includes('>writable-clean</span>'));
  assert.ok(popEl.innerHTML.includes('>工作目录</span>'));

  // [F-02] Scenario B: wsHasAlert === false while ALL dataRepos become alerted -> filter resets to 'all'
  hooks.state.wsGitStatusById[wsId].workspace_repo.dirty_count = 0;
  hooks.state.wsGitStatusById[wsId].workspace_repo.sync_state = 'IN_SYNC';
  hooks.state.wsGitStatusById[wsId].data_repos[0].status.dirty_count = 3;
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  await dispatchDocEvent({ type: 'click', target: alertsBtn });
  assert.ok(!popEl.innerHTML.includes('>工作目录</span>'));
  for (const r of hooks.state.wsGitStatusById[wsId].data_repos) {
    if (r.sync_policy === 'READ_ONLY_PULL') {
      r.status.sync_state = 'REMOTE_UNREACHABLE';
    } else {
      r.status.dirty_count = 1;
    }
  }
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(!popEl.innerHTML.includes('data-wc-git-filter="alerts"'));
  assert.ok(popEl.innerHTML.includes('>工作目录</span>'));
});

test('scheme A: git pill, popover, file explorer chips, and remote badge distinguish commits from files', () => {
  const { hooks, domById } = createMultiRepoHarness();
  const wsId = 'WS-COMMIT-UNIT';
  const makeStatus = (overrides = {}) => ({
    scope: 'DATA',
    enabled: true,
    source: 'AGENT_LIVE',
    is_git_repo: true,
    branch: 'master',
    head_sha: '30bb0ff9aaaa',
    dirty_count: 0,
    conflicted_count: 0,
    ahead_count: 0,
    behind_count: 0,
    sync_state: 'IN_SYNC',
    error: '',
    ...overrides,
  });

  const ws = {
    workspace_id: wsId,
    name: 'commit-unit',
    status: 'ACTIVE',
    assigned_node_id: 'node-a',
    process_data_store: { enabled: true, layout_mode: 'SINGLE_ROOT', sync_policy: 'AUTO_COMMIT_PUSH' },
  };
  hooks.state.allWorkspaces = [ws];
  hooks.state.workspaces = [ws];
  hooks.state.liveConsole.wsId = wsId;
  hooks.state.liveConsole.open = true;

  const pillEl = domById.get('wc-git-pill');
  const popEl = domById.get('wc-git-popover');

  // 1. Single-repo AHEAD (exact screenshot case: ↑4 commits)
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'SINGLE_ROOT',
    workspace_repo: makeStatus({ scope: 'WORKSPACE' }),
    data_repo: makeStatus({ sync_state: 'AHEAD', ahead_count: 4 }),
  };
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录: ↑4 提交'));
  assert.ok(pillEl.innerHTML.includes('领先远端 4 个提交（待推送，非变更文件数）'));
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('↑4 提交'));
  assert.ok(popEl.innerHTML.includes('领先远端 4 个提交（待推送，非变更文件数）'));

  // 2. Single-repo dirty + AHEAD distinguishes files vs commits
  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({
    dirty_count: 2,
    sync_state: 'AHEAD',
    ahead_count: 4,
  });
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录: 2 未提交 · ↑4 提交'));
  assert.ok(pillEl.innerHTML.includes('2 个未提交文件'));
  assert.ok(pillEl.innerHTML.includes('领先远端 4 个提交（待推送，非变更文件数）'));
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('title="2 个未提交文件"'));
  assert.ok(popEl.innerHTML.includes('↑4 提交'));

  // 3. Single-repo BEHIND, DIVERGED, and null ahead_count
  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({
    sync_state: 'BEHIND',
    behind_count: 2,
  });
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录: ↓2 提交'));
  assert.ok(pillEl.innerHTML.includes('落后远端 2 个提交'));
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('↓2 提交'));
  assert.ok(popEl.innerHTML.includes('title="落后远端 2 个提交"'));

  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({
    sync_state: 'DIVERGED',
    ahead_count: 3,
    behind_count: 1,
  });
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录: 分叉 ↑3/↓1 提交'));
  assert.ok(pillEl.innerHTML.includes('与远端分叉（领先 3 / 落后 1 个提交）'));
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('分叉 ↑3/↓1 提交'));
  assert.ok(popEl.innerHTML.includes('title="与远端分叉（领先 3 / 落后 1 个提交）"'));

  const divergedBadgeHtml = hooks.renderGitRemoteBadge(hooks.state.wsGitStatusById[wsId].data_repo);
  assert.ok(divergedBadgeHtml.includes('与远端分叉（↑3 / ↓1 提交）'));
  assert.ok(divergedBadgeHtml.includes('领先 3 / 落后 1 个提交'));

  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({
    sync_state: 'AHEAD',
    ahead_count: null,
  });
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录: ↑? 提交'));

  // 4. READ_ONLY_PULL stays non-alert on pill and clear on popover; clean state hides pill
  ws.process_data_store.sync_policy = 'READ_ONLY_PULL';
  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({
    sync_state: 'AHEAD',
    ahead_count: 2,
  });
  hooks.renderWorkspaceConsoleGitPill();
  assert.equal(pillEl.classList.contains('hidden'), true);
  hooks.renderWorkspaceConsoleGitPopover(wsId);
  assert.ok(popEl.innerHTML.includes('↑2 提交'));
  assert.ok(popEl.innerHTML.includes('只读参考仓本地领先远端 2 个提交'));

  ws.process_data_store.sync_policy = 'AUTO_COMMIT_PUSH';
  hooks.state.wsGitStatusById[wsId].data_repo = makeStatus({ sync_state: 'IN_SYNC' });
  hooks.renderWorkspaceConsoleGitPill();
  assert.equal(pillEl.classList.contains('hidden'), true);

  // 5. Multi-repo aggregate pill & file explorer chips
  const multiRepos = [
    {
      repo_id: 'core',
      mount_path: 'core',
      role: 'PRIMARY',
      sync_policy: 'AUTO_COMMIT_PUSH',
      enabled: true,
      status: makeStatus({ dirty_count: 1, sync_state: 'AHEAD', ahead_count: 4 }),
    },
    {
      repo_id: 'sdk',
      mount_path: 'sdk',
      role: 'COMPONENT',
      sync_policy: 'AUTO_COMMIT_PUSH',
      enabled: true,
      status: makeStatus({ sync_state: 'BEHIND', behind_count: 2 }),
    },
    {
      repo_id: 'docs-ro',
      mount_path: 'docs-ro',
      role: 'DEPENDENCY',
      sync_policy: 'READ_ONLY_PULL',
      enabled: true,
      status: makeStatus({ sync_state: 'BEHIND', behind_count: 5 }),
    },
  ];
  ws.process_data_store = { enabled: true, layout_mode: 'MULTI_SUBDIR', repos: multiRepos };
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: makeStatus({ scope: 'WORKSPACE' }),
    data_repos: multiRepos,
  };
  hooks.renderWorkspaceConsoleGitPill();
  assert.ok(pillEl.innerHTML.includes('数据目录(2/3仓): 1 未提交 · ↑4 提交 · ↓2 提交'));
  assert.ok(pillEl.innerHTML.includes('1 个未提交文件'));
  assert.ok(pillEl.innerHTML.includes('共领先远端 4 个提交（待推送，非变更文件数）'));
  assert.ok(pillEl.innerHTML.includes('共落后远端 2 个提交'));

  hooks.feState.open = true;
  hooks.feState.wsId = wsId;
  hooks.feState.scope = 'data';
  hooks.feState.selectedRepoId = 'ALL';
  hooks.feState.treeData = { can_live: true, data_layout_mode: 'MULTI_SUBDIR', entries: [] };
  hooks.feRenderStatusBanners(ws, hooks.feState.treeData);
  const feBarHtml = domById.get('fe-data-git-bar').innerHTML;
  assert.ok(feBarHtml.includes('core · master 1改 ↑4 提交'));
  assert.ok(feBarHtml.includes('领先远端 4 个提交（待推送）'));
  assert.ok(feBarHtml.includes('sdk · master ↓2 提交'));
  assert.ok(feBarHtml.includes('落后远端 2 个提交'));
});

test('RCY-773F5FF04498 F-01: openPatchWorkspaceModal and populateProcessDataStoreForm unwrap NamedRepoGitStatus.status and fall back when live data_repos is empty', () => {
  const { hooks, domById } = createMultiRepoHarness();
  const wsId = 'WS-F01-UNWRAP';
  const pds = {
    enabled: true,
    layout_mode: 'MULTI_SUBDIR',
    layout_locked: true,
    repos: [
      {
        repo_id: 'api',
        mount_path: 'api',
        git_repo_url: 'https://git.local/api.git',
        base_ref: 'master',
        sync_policy: 'AUTO_COMMIT_PUSH',
        role: 'PRIMARY',
        enabled: true,
      },
      {
        repo_id: 'clean',
        mount_path: 'clean',
        git_repo_url: 'https://git.local/clean.git',
        base_ref: 'master',
        sync_policy: 'AUTO_COMMIT_PUSH',
        role: 'COMPONENT',
        enabled: true,
      },
    ],
  };
  const ws = {
    workspace_id: wsId,
    name: 'f01-unwrap',
    status: 'PAUSED',
    current_epoch: 1,
    assigned_node_id: 'node-a',
    process_data_store: pds,
    data_repos_state: [
      { repo_id: 'api', mount_path: 'api', branch: 'master', dirty_count: 2 },
    ],
  };
  hooks.state.allWorkspaces = [ws];

  // Scenario 1: live NamedRepoGitStatus nests branch/dirty_count/ahead_count under .status
  hooks.state.wsGitStatusById[wsId] = {
    layout_mode: 'MULTI_SUBDIR',
    data_repos: [
      {
        repo_id: 'api',
        mount_path: 'api',
        role: 'PRIMARY',
        sync_policy: 'AUTO_COMMIT_PUSH',
        enabled: true,
        status: {
          scope: 'DATA',
          enabled: true,
          source: 'AGENT_LIVE',
          is_git_repo: true,
          branch: 'feat/live',
          dirty_count: 3,
          ahead_count: 4,
          behind_count: 0,
          sync_state: 'AHEAD',
        },
      },
      {
        repo_id: 'clean',
        mount_path: 'clean',
        role: 'COMPONENT',
        sync_policy: 'AUTO_COMMIT_PUSH',
        enabled: true,
        status: {
          scope: 'DATA',
          enabled: true,
          source: 'AGENT_LIVE',
          is_git_repo: true,
          branch: 'main',
          dirty_count: 0,
          ahead_count: null,
          behind_count: 0,
          sync_state: 'IN_SYNC',
        },
      },
    ],
  };
  hooks.openPatchWorkspaceModal(wsId);
  const pmRowsEl = domById.get('pm-pds-repos-list');
  const liveHtml = pmRowsEl.innerHTML;
  assert.ok(liveHtml.includes('>feat/live</span>'));
  assert.ok(liveHtml.includes('title="本地 3 个未提交文件">dirty:3</span>'));
  assert.ok(liveHtml.includes('title="领先远端 4 个待推送提交">ahead:4</span>'));
  assert.ok(liveHtml.includes('>main</span>'));
  assert.equal((liveHtml.match(/dirty:/g) || []).length, 1);
  assert.equal((liveHtml.match(/ahead:/g) || []).length, 1);

  // Scenario 2: empty live data_repos array falls back to flat ws.data_repos_state
  hooks.state.wsGitStatusById[wsId] = { layout_mode: 'MULTI_SUBDIR', data_repos: [] };
  assert.deepEqual(
    JSON.parse(JSON.stringify(hooks.resolvePdsRuntimeRepos(wsId, ws))),
    ws.data_repos_state
  );
  hooks.openPatchWorkspaceModal(wsId);
  const fallbackHtml = pmRowsEl.innerHTML;
  assert.ok(fallbackHtml.includes('>master</span>'));
  assert.ok(fallbackHtml.includes('title="本地 2 个未提交文件">dirty:2</span>'));
  assert.ok(!fallbackHtml.includes('ahead:'));

  // Scenario 3: create modal ('cw') never renders runtime dirty/ahead badges
  hooks.populateProcessDataStoreForm('cw', pds, 'master', {
    runtimeRepos: [
      {
        repo_id: 'api',
        status: { branch: 'feat/live', dirty_count: 5, ahead_count: 6 },
      },
    ],
  });
  const cwHtml = domById.get('cw-pds-repos-list').innerHTML;
  assert.ok(!cwHtml.includes('dirty:'));
  assert.ok(!cwHtml.includes('ahead:'));
});
