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

const plain = v => JSON.parse(JSON.stringify(v));
const flushAsync = () => new Promise(resolve => setImmediate(resolve));

function unescapeHtml(s) {
  return String(s || '')
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&amp;/g, '&');
}

function createSharingHarness(apiOverrides = {}) {
  const domById = new Map();
  const staticElements = [];
  const toasts = [];
  const docListeners = new Map();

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

  function matchesSingleSelector(el, rawSel) {
    if (!el) return false;
    let s = String(rawSel || '').trim();
    if (!s) return false;
    if (s.includes(' ')) {
      const parts = s.split(/\s+/).filter(Boolean);
      return matchesSingleSelector(el, parts[parts.length - 1]);
    }
    const tagMatch = /^([a-zA-Z0-9_-]+)/.exec(s);
    if (tagMatch && !s.startsWith('#') && !s.startsWith('.') && !s.startsWith('[')) {
      if (String(el.tagName || '').toLowerCase() !== tagMatch[1].toLowerCase()) return false;
      s = s.slice(tagMatch[1].length);
    }
    const idRe = /#([a-zA-Z0-9_-]+)/g;
    let im;
    while ((im = idRe.exec(s)) !== null) {
      if (el.id !== im[1]) return false;
    }
    const clsRe = /\.([a-zA-Z0-9_-]+)/g;
    let cm;
    while ((cm = clsRe.exec(s)) !== null) {
      if (!el.classList.contains(cm[1])) return false;
    }
    const attrRe = /\[([a-zA-Z0-9_-]+)(?:="([^"]*)")?\]/g;
    let am;
    while ((am = attrRe.exec(s)) !== null) {
      const actual = el.getAttribute(am[1]);
      if (am[2] === undefined) {
        if (actual === null) return false;
      } else if (actual !== am[2]) {
        return false;
      }
    }
    if (!s && tagMatch) return true;
    return Boolean(tagMatch || /[#.\[]/.test(rawSel));
  }

  function matchesSelector(el, sel) {
    return String(sel || '')
      .split(',')
      .some(part => matchesSingleSelector(el, part.trim()));
  }

  function applyAttrs(el, attrsStr) {
    const attrRe = /([a-zA-Z0-9_-]+)="([^"]*)"/g;
    let am;
    while ((am = attrRe.exec(attrsStr || '')) !== null) {
      const k = am[1];
      const v = unescapeHtml(am[2]);
      el.setAttribute(k, v);
      if (k === 'value') el.value = v;
      if (k === 'class') el.className = v;
      if (k === 'type') el.type = v;
      if (k.startsWith('data-')) {
        const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        el.dataset[camel] = v;
      }
    }
    const attrsNoQuotes = (attrsStr || '').replace(/"[^"]*"/g, '""');
    if (/(?:^|\s)disabled(?=\s|$)/i.test(attrsNoQuotes)) el.disabled = true;
    if (/(?:^|\s)checked(?=\s|$)/i.test(attrsNoQuotes)) el.checked = true;
  }

  function parseHtmlElements(html) {
    const out = [];
    const src = String(html || '');
    const tagRe =
      /<(input|button|select|textarea|span|div|details|summary|pre|label|h3|h4|p|strong|ul|li|option|a)\b([^>]*)>/gi;
    let m;
    while ((m = tagRe.exec(src)) !== null) {
      const tag = m[1];
      const attrsStr = m[2] || '';
      const idMatch = /\bid="([^"]+)"/.exec(attrsStr);
      const child = createEl(tag, idMatch ? idMatch[1] : '');
      applyAttrs(child, attrsStr);
      if (idMatch) domById.set(idMatch[1], child);
      out.push(child);
    }
    return out;
  }

  function createEl(tagName = 'div', id = '') {
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      type: '',
      className: '',
      attributes: {},
      dataset: {},
      style: {},
      _listeners: {},
      value: '',
      checked: false,
      disabled: false,
      open: false,
      scrollTop: 0,
      options: [],
      parentNode: null,
      children: [],
      _parsed: [],
      _innerHTML: '',
      _textContent: '',
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        this.children = [];
        this._textContent = unescapeHtml(
          this._innerHTML.replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ').trim()
        );
        this._parsed = parseHtmlElements(this._innerHTML);
        if (this.tagName === 'SELECT') {
          const opts = [];
          const optRe = /<option\b([^>]*)>/gi;
          let om;
          while ((om = optRe.exec(this._innerHTML)) !== null) {
            const vm = /\bvalue="([^"]*)"/.exec(om[1]);
            const val = vm ? unescapeHtml(vm[1]) : '';
            const sel = /(?:^|\s)selected(?=\s|$)/i.test(om[1].replace(/"[^"]*"/g, '""'));
            opts.push({ value: val, selected: sel });
          }
          this.options = opts;
          const picked = opts.find(o => o.selected) || opts[0];
          if (picked) this.value = picked.value;
        }
      },
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
      appendChild(child) {
        child.parentNode = this;
        this.children.push(child);
        if (id === 'toast-box') {
          toasts.push({
            msg: child.textContent,
            isError: String(child.className || '').includes('bg-rose-700'),
          });
        }
        return child;
      },
      remove() {
        if (this.parentNode && Array.isArray(this.parentNode.children)) {
          this.parentNode.children = this.parentNode.children.filter(x => x !== this);
          this.parentNode = null;
        }
      },
      focus() {},
      reset() {},
      click() {
        return this.dispatchEvent({ type: 'click', target: this });
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
        if (k === 'id') {
          this.id = String(v);
          domById.set(this.id, this);
        }
        if (k === 'class') this.className = String(v);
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
          if (typeof ch.querySelectorAll === 'function') out.push(...ch.querySelectorAll(sel));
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
        for (const fn of this._listeners[evt.type] || []) res.push(fn(evt));
        await Promise.all(res);
      },
    };
    el.classList = makeClassList(el);
    if (id) domById.set(id, el);
    return el;
  }

  const htmlTagRe =
    /<(div|form|button|input|select|textarea|span|strong|p|h3|h4|section|tbody|table|ul|li|details|summary|pre|a|label)\b([^>]*)>/gi;
  let tm;
  while ((tm = htmlTagRe.exec(indexHtmlRaw)) !== null) {
    const tag = tm[1];
    const attrsStr = tm[2] || '';
    const idMatch = /\bid="([^"]+)"/.exec(attrsStr);
    const clsMatch = /\bclass="([^"]+)"/.exec(attrsStr);
    const hasRelevantAttr =
      idMatch ||
      (clsMatch &&
        /\b(skp-vis-pill|gk-status-pill|gov-cat-pill|nav-btn|tab-panel|res-kind-pill|cred-kind-pill)\b/.test(
          clsMatch[1]
        ));
    if (!hasRelevantAttr) continue;
    const el = createEl(tag, idMatch ? idMatch[1] : '');
    applyAttrs(el, attrsStr);
    if (tag.toLowerCase() === 'select') {
      const endIdx = indexHtmlRaw.indexOf('</select>', tm.index);
      if (endIdx > tm.index) {
        el.innerHTML = indexHtmlRaw.slice(tm.index + tm[0].length, endIdx);
      }
    }
    staticElements.push(el);
  }
  for (const id of ['toast-box', 'wc-git-popover']) {
    if (!domById.has(id)) createEl('div', id);
  }

  const fullSha1 = '1111111111111111111111111111111111111111';
  const fullSha2 = '2222222222222222222222222222222222222222';
  const packsStore = [
    {
      pack_id: 'skp-core-adr',
      slug: 'core-adr',
      name: '核心 ADR 规范',
      owner_group: 'core',
      tags: ['adr', 'arch'],
      description: '跨项目架构决策记录',
      visibility: 'OWNER_GROUP',
      allowed_workspace_ids: [],
      revision: 2,
      bound_workspace_count: 1,
      entries: [
        { path: 'adr/001.md', title: 'ADR 001', content_markdown: '# ADR 001\nUse SQLite.' },
      ],
      created_at: '2026-12-23T00:00:00Z',
      updated_at: '2026-12-23T01:00:00Z',
    },
    {
      pack_id: 'skp-free-pack',
      slug: 'free-pack',
      name: '未绑定知识包',
      owner_group: 'platform',
      tags: ['misc'],
      description: '无引用可删',
      visibility: 'ALL_WORKSPACES',
      allowed_workspace_ids: [],
      revision: 1,
      bound_workspace_count: 0,
      entries: [{ path: 'README.md', title: 'Readme', content_markdown: '# Free\n' }],
      created_at: '2026-12-23T00:00:00Z',
      updated_at: '2026-12-23T00:00:00Z',
    },
  ];
  const calls = {
    createPack: [],
    updatePack: [],
    deletePack: [],
    putExport: [],
    putBindings: [],
    preview: [],
    sync: [],
  };
  let syncAttempts = 0;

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
    TextEncoder,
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
    fetch: async () => ({ ok: true, status: 200, json: async () => ({}), text: async () => '{}' }),
    document: {
      body: createEl('body', 'body'),
      documentElement: createEl('html', 'html'),
      getElementById: id => domById.get(id) || null,
      createElement: tag => createEl(tag),
      querySelector: sel => staticElements.find(el => matchesSelector(el, sel)) || null,
      querySelectorAll: sel => staticElements.filter(el => matchesSelector(el, sel)),
      addEventListener: (type, fn) => {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
      async dispatchEvent(ev = {}) {
        const res = [];
        for (const fn of docListeners.get(ev.type) || []) res.push(fn(ev));
        await Promise.all(res);
      },
    },
    TaskFlowApiClient: class {
      constructor() {
        return Object.assign(
          {
            getOverview: async () => ({}),
            getNodes: async () => [],
            getWorkspaces: async () => [],
            getMigrations: async () => [],
            getResources: async () => [],
            getCredentials: async () => [],
            getClusterAgentProfiles: async () => ({ profiles: [] }),
            getUpdateStatus: async () => null,
            listGovernanceProfiles: async () => [],
            getWorkspaceGovernance: async () => null,
            getWorkspaceResources: async () => ({ bindings: [] }),
            getWorkspaceContext: async wsId => ({
              workspace_id: wsId,
              commit_sha: fullSha1,
              context_revision: 1,
              files: [],
              outcomes: {},
            }),
            getWorkspaceStates: async () => [],
            listSharedKnowledgePacks: async () => plain(packsStore),
            getSharedKnowledgePack: async id => {
              const p = packsStore.find(x => x.pack_id === id);
              if (!p) throw Object.assign(new Error('not found'), { status: 404 });
              return plain(p);
            },
            createSharedKnowledgePack: async payload => {
              calls.createPack.push(plain(payload));
              const created = {
                pack_id: `skp-${payload.slug}`,
                ...payload,
                revision: 1,
                bound_workspace_count: 0,
                created_at: '2026-12-23T02:00:00Z',
                updated_at: '2026-12-23T02:00:00Z',
              };
              packsStore.push(created);
              return plain(created);
            },
            updateSharedKnowledgePack: async (id, payload) => {
              calls.updatePack.push({ id, payload: plain(payload) });
              const p = packsStore.find(x => x.pack_id === id);
              p.name = payload.name;
              p.revision += 1;
              return { pack: plain(p), affected_workspace_ids: ['WS-DN'], dispatched_count: 1, pending_sync_count: 0 };
            },
            deleteSharedKnowledgePack: async id => {
              calls.deletePack.push(id);
              const p = packsStore.find(x => x.pack_id === id);
              if (p && p.bound_workspace_count > 0) {
                throw Object.assign(new Error('pack is still bound'), { status: 409 });
              }
              const idx = packsStore.findIndex(x => x.pack_id === id);
              if (idx >= 0) packsStore.splice(idx, 1);
            },
            listSharedKnowledgePackReferences: async id =>
              id === 'skp-core-adr'
                ? [
                    {
                      workspace_id: 'WS-DN',
                      workspace_name: 'Downstream',
                      binding_id: 'SCB-1',
                      alias: 'adr',
                      version_mode: 'PINNED_REVISION',
                      pinned_revision: 1,
                      updated_at: '2026-12-23T01:00:00Z',
                    },
                  ]
                : [],
            listSharedKnowledgePackRevisions: async id => [
              {
                pack_id: id,
                revision: 1,
                name: 'Rev 1',
                entries: [{ path: 'adr/001.md' }],
                content_digest: 'abcdef123456',
                created_at: '2026-12-23T00:00:00Z',
              },
            ],
            getWorkspaceContextExport: async () => ({
              enabled: false,
              visibility: 'DISABLED',
              allowed_consumer_workspace_ids: [],
              export_globs: [],
              include_delivery_summary: false,
              summary_max_entries: 5,
              export_revision: 0,
            }),
            putWorkspaceContextExport: async (wsId, payload) => {
              calls.putExport.push({ wsId, payload: plain(payload) });
              return {
                workspace_id: wsId,
                policy: { ...payload, export_revision: 1 },
                affected_consumer_workspace_ids: ['WS-OLD'],
                revoked_consumer_workspace_ids: ['WS-OLD'],
                dispatched_count: 1,
                pending_sync_count: 0,
              };
            },
            discoverWorkspaceSharedContext: async wsId => ({
              workspace_id: wsId,
              packs: [
                {
                  pack_id: 'skp-core-adr',
                  slug: 'core-adr',
                  name: '核心 ADR 规范',
                  revision: 2,
                },
              ],
              workspace_exports: [
                {
                  workspace_id: 'WS-UP',
                  workspace_name: 'Upstream',
                  export_revision: 3,
                  head_commit_sha: fullSha2,
                },
              ],
            }),
            getWorkspaceSharedContextBindings: async () => [
              {
                binding_id: 'SCB-1',
                alias: 'adr',
                source: {
                  kind: 'KNOWLEDGE_PACK',
                  pack_id: 'skp-core-adr',
                  version_mode: 'PINNED_REVISION',
                  pinned_revision: 1,
                },
                match_keywords: ['adr'],
                sort_order: 0,
                read_only_notice: null,
              },
              {
                binding_id: 'SCB-2',
                alias: 'up',
                source: {
                  kind: 'WORKSPACE_EXPORT',
                  source_workspace_id: 'WS-UP',
                  version_mode: 'PINNED_COMMIT',
                  pinned_commit_sha: fullSha1,
                  selected_paths: [],
                  include_delivery_summary: true,
                },
                match_keywords: ['api'],
                sort_order: 1,
                read_only_notice: null,
              },
            ],
            putWorkspaceSharedContextBindings: async (wsId, payload) => {
              calls.putBindings.push({ wsId, payload: plain(payload) });
              return {
                workspace_id: wsId,
                bindings: payload.bindings,
                shared_context_digest: 'aaaabbbbccccdddd',
                node_synced_shared_context_digest: 'aaaabbbbccccdddd',
                pending_sync: false,
                dispatched_count: 1,
                pending_sync_count: 0,
                warnings: [],
              };
            },
            previewWorkspaceSharedContext: async (wsId, payload) => {
              calls.preview.push({ wsId, payload: plain(payload) });
              return {
                workspace_id: wsId,
                bundle_digest: 'deadbeef1234',
                file_count: 2,
                total_bytes: 2048,
                total_redaction_hits: 3,
                upstream_newer_available: true,
                warnings: ['sample warning'],
                conflicts: ['sample conflict'],
              };
            },
            syncWorkspaceSharedContext: async (wsId, payload) => {
              calls.sync.push({ wsId, payload: plain(payload) });
              syncAttempts += 1;
              if (syncAttempts === 1 && !payload.force) {
                throw Object.assign(new Error('workspace is ACTIVE'), { status: 409 });
              }
              return {
                workspace_id: wsId,
                synced_shared_context_digest: 'aaaabbbbccccdddd',
                materialized_file_count: 2,
                total_bytes: 2048,
                dispatched: true,
              };
            },
            getWorkspaceSharedContext: async wsId => ({
              workspace_id: wsId,
              shared_context_digest: 'aaaabbbbccccdddd',
              node_synced_shared_context_digest: '1111222233334444',
              pending_sync: true,
              upstream_newer_available: true,
              upstream_updates: ['adr: r1 -> r2', `up: ${fullSha1} -> ${fullSha2}`],
              index_markdown: '# Index',
              bindings: [
                {
                  binding_id: 'SCB-1',
                  alias: 'adr',
                  source_kind: 'KNOWLEDGE_PACK',
                  source_ref_id: 'skp-core-adr',
                  source_label: 'pack:core-adr@r1',
                  version_mode: 'PINNED_REVISION',
                  resolved_version: 'r1',
                  latest_version: 'r2',
                  upstream_newer_available: true,
                  authorized: true,
                  file_count: 1,
                  total_bytes: 512,
                },
                {
                  binding_id: 'SCB-2',
                  alias: 'up',
                  source_kind: 'WORKSPACE_EXPORT',
                  source_ref_id: 'WS-UP',
                  source_label: 'ws:WS-UP@1111111',
                  version_mode: 'PINNED_COMMIT',
                  resolved_version: fullSha1,
                  latest_version: fullSha2,
                  upstream_newer_available: true,
                  authorized: true,
                  file_count: 1,
                  total_bytes: 1024,
                },
              ],
              files: [
                { rel_path: 'packs/adr/adr/001.md', size_bytes: 512 },
                { rel_path: 'workspaces/up/artifacts/api.md', size_bytes: 1024 },
              ],
            }),
          },
          apiOverrides
        );
      }
    },
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = {
    replaceState(_st, _t, h) {
      if (typeof h === 'string') sandbox.location.hash = h;
    },
    pushState(_st, _t, h) {
      if (typeof h === 'string') sandbox.location.hash = h;
    },
  };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};

  vm.createContext(sandbox);
  const draftsSource = draftsCodeRaw.replace(
    /export\s+function\s+initDraftsModule/,
    'function initDraftsModule'
  );
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });
  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__v213 = { state, api, setResourcesSubTab, renderResourcesPage, applyHashRoute, openSharedKnowledgePackModal, openSharedKnowledgePackPreviewModal, submitSharedKnowledgePackForm, openPatchWorkspaceModal, loadPatchSharedContext, closeModal, openContextDrawer, renderContextDrawerSharedContextReadOnlyHtml, renderContextDrawerGovernanceReadOnlyHtml, hydrateAutoAttachForm, readAutoAttachFormPayload, buildAutoAttachRulesPayload, renderContextRefreshWizard, savePwContextExport, addPwSharedBinding, upgradePwSharedBindingToLatest, previewPwSharedContext, savePwSharedBindings, syncPwSharedContext, loadGkProposals, openGkProposalModal, handleGkProposalAction, saveGkAutomationSettings };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });
  return {
    hooks: sandbox.__v213,
    domById,
    toasts,
    calls,
    fullSha1,
    fullSha2,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
  };
}

test('v2.13 zero-inline CSP and API client surface', () => {
  const ws = `[ \t\r\n]`;
  const re = new RegExp(`<([a-z][^>]*)${ws}+on[a-z]+${ws}*=`, 'i');
  for (const [name, src] of [
    ['index.html', indexHtmlRaw],
    ['app.js', appCodeRaw],
    ['drafts.js', draftsCodeRaw],
    ['api.js', apiCodeRaw],
  ]) {
    assert.equal(re.test(src), false, `inline event handler found in ${name}`);
  }
  assert.ok(indexHtmlRaw.includes('id="res-subtab-knowledge"'));
  assert.ok(indexHtmlRaw.includes('inline-flex flex-wrap p-0.5 rounded-lg bg-slate-100'));
  // F-01: index.html 全量 ID 唯一性断言，且 pm-modal-body 仅出现 1 次并位于 #patch-workspace-modal 内
  const idCounts = new Map();
  const idRe = /\bid="([^"]+)"/g;
  let idMatch;
  while ((idMatch = idRe.exec(indexHtmlRaw)) !== null) {
    idCounts.set(idMatch[1], (idCounts.get(idMatch[1]) || 0) + 1);
  }
  const dupIds = Array.from(idCounts.entries()).filter(([, count]) => count > 1);
  assert.deepEqual(dupIds, [], `duplicate HTML id(s) found in index.html: ${JSON.stringify(dupIds)}`);
  assert.equal(idCounts.get('pm-modal-body'), 1);
  const pmStart = indexHtmlRaw.indexOf('id="patch-workspace-modal"');
  const pmFormEnd = indexHtmlRaw.indexOf('</form>', pmStart);
  const pmBodyIdx = indexHtmlRaw.indexOf('id="pm-modal-body"');
  assert.ok(pmStart >= 0 && pmFormEnd > pmStart);
  assert.ok(pmBodyIdx > pmStart && pmBodyIdx < pmFormEnd);
  for (const method of [
    'listSharedKnowledgePacks',
    'createSharedKnowledgePack',
    'updateSharedKnowledgePack',
    'deleteSharedKnowledgePack',
    'getWorkspaceContextExport',
    'putWorkspaceContextExport',
    'discoverWorkspaceSharedContext',
    'getWorkspaceSharedContextBindings',
    'putWorkspaceSharedContextBindings',
    'previewWorkspaceSharedContext',
    'syncWorkspaceSharedContext',
    'getWorkspaceSharedContext',
  ]) {
    assert.ok(apiCodeRaw.includes(`${method}(`), `missing api method ${method}`);
  }
});

test('v2.13 4th subtab switching, hash route, filters, and knowledge pack CRUD/preview/409 delete', async () => {
  const { hooks, domById, calls, dispatchDocEvent } = createSharingHarness();
  hooks.state.sharedKnowledgePacks = await hooks.api.listSharedKnowledgePacks();
  hooks.state.activeTab = 'resources';

  hooks.setResourcesSubTab('knowledge');
  assert.equal(hooks.state.resourcesSubTab, 'knowledge');
  assert.equal(domById.get('res-subtab-knowledge').classList.contains('active'), true);
  assert.equal(domById.get('res-subview-knowledge').classList.contains('hidden'), false);
  assert.equal(domById.get('res-subview-governance').classList.contains('hidden'), true);
  assert.equal(domById.get('res-stat-knowledge').textContent, '2');
  assert.equal(domById.get('open-create-knowledge-pack-btn').className.includes('bg-slate-900'), true);
  assert.equal(domById.get('skp-packs-grid').innerHTML.includes('核心 ADR 规范'), true);

  // Filter & reset
  domById.get('skp-filter-q').value = '未绑定';
  await domById.get('skp-filter-q').dispatchEvent({ type: 'input' });
  assert.equal(domById.get('skp-packs-grid').innerHTML.includes('核心 ADR 规范'), false);
  assert.equal(domById.get('skp-packs-grid').innerHTML.includes('未绑定知识包'), true);
  await domById.get('skp-filter-reset').click();
  assert.equal(domById.get('skp-packs-grid').innerHTML.includes('核心 ADR 规范'), true);

  // Create modal resets scrollTop=0 & submits
  domById.get('skp-modal-body').scrollTop = 180;
  await hooks.openSharedKnowledgePackModal(null);
  assert.equal(domById.get('skp-modal-body').scrollTop, 0);
  domById.get('skp-slug').value = 'api-terms';
  domById.get('skp-name').value = 'API 术语表';
  hooks.state.skpEditorState.entries = [
    { path: 'terms.md', title: 'Terms', content_markdown: '# Terms\n' },
  ];
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(calls.createPack.length, 1);
  assert.equal(calls.createPack[0].slug, 'api-terms');

  // Edit modal loads references & revisions; Escape closes modal
  await hooks.openSharedKnowledgePackModal('skp-core-adr');
  assert.equal(domById.get('skp-refs-count').textContent, '1');
  assert.ok(domById.get('skp-revisions-list').innerHTML.includes('rev.1'));
  await dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('skp-editor-modal').classList.contains('hidden'), true);

  // Read-only preview modal has zero edit buttons & resets scrollTop=0
  domById.get('skp-preview-body').scrollTop = 120;
  await hooks.openSharedKnowledgePackPreviewModal('skp-core-adr');
  assert.equal(domById.get('skp-preview-body').scrollTop, 0);
  assert.ok(domById.get('skp-preview-body').innerHTML.includes('Use SQLite.'));
  assert.equal(/<(button|input|select|textarea)\b/i.test(domById.get('skp-preview-body').innerHTML), false);
  await dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('skp-preview-modal').classList.contains('hidden'), true);

  // Delete bound pack -> 409 surfaced; delete unbound pack -> succeeds
  await hooks.openSharedKnowledgePackModal('skp-core-adr');
  await domById.get('skp-delete-btn').click();
  await hooks.state.confirmCallback();
  assert.ok(domById.get('skp-error-box').textContent.includes('409 Conflict'));
  await hooks.openSharedKnowledgePackModal('skp-free-pack');
  await domById.get('skp-delete-btn').click();
  await hooks.state.confirmCallback();
  assert.equal(calls.deletePack.includes('skp-free-pack'), true);
});

test('v2.13 workspace settings shared context export, bindings, upgrade, preview, 409 force sync, and cleanup', async () => {
  const { hooks, domById, calls, fullSha2 } = createSharingHarness();
  hooks.state.allWorkspaces = [
    { workspace_id: 'WS-DN', name: 'Downstream', owner_group: 'core', status: 'ACTIVE', git_source: { source: 'BUILTIN_MANAGED' } },
  ];
  hooks.state.workspaces = hooks.state.allWorkspaces;
  domById.get('pm-modal-body').scrollTop = 240;

  hooks.openPatchWorkspaceModal('WS-DN');
  assert.equal(domById.get('pm-modal-body').scrollTop, 0);
  await flushAsync();
  await flushAsync();

  assert.equal(domById.get('pw-sc-sync-badge').textContent, 'pending_sync');
  assert.equal(domById.get('pw-sc-newer-badge').classList.contains('hidden'), false);
  assert.equal(hooks.state.pwScBindings.length, 2);

  // Save Opt-In export policy with EXPLICIT_WORKSPACES showing revoked consumer
  domById.get('pw-sc-exp-enabled').checked = true;
  domById.get('pw-sc-exp-visibility').value = 'EXPLICIT_WORKSPACES';
  domById.get('pw-sc-exp-allowed').value = 'WS-NEW';
  domById.get('pw-sc-exp-globs').value = 'artifacts/**';
  await hooks.savePwContextExport();
  assert.equal(calls.putExport.length, 1);
  assert.ok(domById.get('pw-sc-exp-feedback').textContent.includes('WS-OLD'));

  // One-click upgrade updates pinned_revision and full 40-char pinned_commit_sha
  hooks.upgradePwSharedBindingToLatest(0);
  hooks.upgradePwSharedBindingToLatest(1);
  assert.equal(hooks.state.pwScBindings[0].source.pinned_revision, 2);
  assert.equal(hooks.state.pwScBindings[1].source.pinned_commit_sha, fullSha2);

  // Preview renders quota, redaction hits, warnings, conflicts
  await hooks.previewPwSharedContext();
  const prevHtml = domById.get('pw-sc-preview-box').innerHTML;
  assert.ok(prevHtml.includes('脱敏命中 3'));
  assert.ok(prevHtml.includes('sample warning'));
  assert.ok(prevHtml.includes('sample conflict'));

  // Save bindings
  await hooks.savePwSharedBindings();
  assert.equal(calls.putBindings.length, 1);

  // Sync hits 409 -> confirm -> retries with force: true
  await hooks.syncPwSharedContext({ force: false });
  assert.equal(calls.sync.length, 1);
  assert.equal(calls.sync[0].payload.force, false);
  assert.equal(typeof hooks.state.confirmCallback, 'function');
  await hooks.state.confirmCallback();
  assert.equal(calls.sync.length, 2);
  assert.equal(calls.sync[1].payload.force, true);

  // Closing patch-workspace-modal cleans up pwSc* state
  hooks.closeModal('patch-workspace-modal');
  assert.equal(hooks.state.pwScExport, null);
  assert.deepEqual(plain(hooks.state.pwScBindings), []);
  assert.equal(hooks.state.pwScView, null);
});

test('v2.13 context drawer is strictly read-only and refresh wizard shows shared_context_hints', async () => {
  const { hooks, domById } = createSharingHarness();
  await hooks.openContextDrawer('WS-DN');
  const bodyHtml = domById.get('ctx-drawer-body').innerHTML;
  const start = bodyHtml.indexOf('id="ctx-drawer-shared-context-section"');
  const end = bodyHtml.indexOf('保留策略与清理概况', start);
  assert.ok(start >= 0 && end > start);
  const sharedSlice = bodyHtml.slice(start, end);
  assert.ok(sharedSlice.includes('待同步 pending_sync'));
  assert.ok(sharedSlice.includes('有上游新版'));
  assert.ok(sharedSlice.includes('ctx-drawer-shared-details'));
  assert.ok(sharedSlice.includes('workspaces/up/artifacts/api.md'));
  assert.equal(
    /<(button|input|select|textarea)\b/i.test(sharedSlice),
    false,
    'context drawer shared context section must contain ZERO interactive controls'
  );

  // Context Refresh Wizard Step 1 renders shared_context_hints when present
  hooks.state.ctxRefreshWizard = {
    open: true,
    wsId: 'WS-DN',
    step: 1,
    loading: false,
    submitting: false,
    error: null,
    mode: 'RULE',
    preview: {
      current_manifest: { drift_hints: [] },
      shared_context_hints: ['up: workspace WS-UP pinned at 1111111, latest is 2222222'],
      warnings: [],
    },
    draft: { tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 }, tier0Files: [] },
  };
  hooks.renderContextRefreshWizard();
  const crwHtml = domById.get('crw-body').innerHTML;
  assert.ok(crwHtml.includes('id="crw-step1-shared-context-hints"'));
  assert.ok(crwHtml.includes('WS-UP'));

  hooks.state.ctxRefreshWizard.preview.shared_context_hints = [];
  hooks.renderContextRefreshWizard();
  assert.equal(domById.get('crw-body').innerHTML.includes('crw-step1-shared-context-hints'), false);
});

function createDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

test('v2.13 F-02 stale-response guards, export input clearing, and explicit targetWsId force sync', async () => {
  const pendingExports = new Map();
  const pendingPreviews = new Map();
  const pendingPutBindings = new Map();
  const pendingSyncs = [];
  const syncLog = [];
  const viewsByWs = {
    'WS-A': {
      workspace_id: 'WS-A',
      shared_context_digest: 'aaaa1111bbbb2222',
      pending_sync: false,
      bindings: [],
      files: [],
    },
    'WS-B': {
      workspace_id: 'WS-B',
      shared_context_digest: 'bbbb3333cccc4444',
      pending_sync: false,
      bindings: [],
      files: [],
    },
  };
  const exportsByWs = {
    'WS-A': {
      enabled: true,
      visibility: 'EXPLICIT_WORKSPACES',
      allowed_consumer_workspace_ids: ['WS-C'],
      export_globs: ['docs/**'],
      include_delivery_summary: true,
      summary_max_entries: 4,
      export_revision: 1,
    },
    'WS-B': {
      enabled: false,
      visibility: 'DISABLED',
      allowed_consumer_workspace_ids: [],
      export_globs: ['src/**'],
      include_delivery_summary: false,
      summary_max_entries: 5,
      export_revision: 2,
    },
  };
  let nextExportGate = null;
  let nextPreviewGate = null;
  let nextBindingsGate = null;
  let nextSyncGate = null;
  let nextGetExportGate = null;

  const { hooks, domById } = createSharingHarness({
    getWorkspaceContextExport: async wsId => {
      if (nextGetExportGate && nextGetExportGate.wsId === wsId) {
        const g = nextGetExportGate;
        nextGetExportGate = null;
        return g.promise;
      }
      return plain(exportsByWs[wsId]);
    },
    getWorkspaceSharedContextBindings: async () => [],
    discoverWorkspaceSharedContext: async wsId => ({
      workspace_id: wsId,
      packs: [],
      workspace_exports: [],
    }),
    getWorkspaceSharedContext: async wsId => plain(viewsByWs[wsId]),
    putWorkspaceContextExport: async (wsId, payload) => {
      if (nextExportGate) {
        const g = nextExportGate;
        nextExportGate = null;
        pendingExports.set(wsId, payload);
        return g.promise;
      }
      return {
        workspace_id: wsId,
        policy: { ...payload, export_revision: 9 },
        revoked_consumer_workspace_ids: [],
        dispatched_count: 1,
        pending_sync_count: 0,
      };
    },
    previewWorkspaceSharedContext: async wsId => {
      if (nextPreviewGate) {
        const g = nextPreviewGate;
        nextPreviewGate = null;
        pendingPreviews.set(wsId, true);
        return g.promise;
      }
      return {
        workspace_id: wsId,
        bundle_digest: 'feedface1234',
        file_count: 1,
        total_bytes: 512,
        total_redaction_hits: 0,
        warnings: [],
        conflicts: [],
      };
    },
    putWorkspaceSharedContextBindings: async wsId => {
      if (nextBindingsGate) {
        const g = nextBindingsGate;
        nextBindingsGate = null;
        pendingPutBindings.set(wsId, true);
        return g.promise;
      }
      return { workspace_id: wsId, dispatched_count: 0, pending_sync_count: 0, warnings: [] };
    },
    syncWorkspaceSharedContext: async (wsId, payload) => {
      syncLog.push({ wsId, force: Boolean(payload?.force) });
      if (nextSyncGate) {
        const g = nextSyncGate;
        nextSyncGate = null;
        pendingSyncs.push(wsId);
        return g.promise;
      }
      return {
        workspace_id: wsId,
        synced_shared_context_digest: 'sync9999',
        materialized_file_count: 1,
        total_bytes: 1024,
        dispatched: true,
      };
    },
  });
  hooks.state.allWorkspaces = [
    { workspace_id: 'WS-A', name: 'WS A', owner_group: 'core', status: 'ACTIVE', git_source: { source: 'BUILTIN_MANAGED' } },
    { workspace_id: 'WS-B', name: 'WS B', owner_group: 'core', status: 'IDLE', git_source: { source: 'BUILTIN_MANAGED' } },
  ];
  hooks.state.workspaces = hooks.state.allWorkspaces;

  const openAndWait = async wsId => {
    hooks.openPatchWorkspaceModal(wsId);
    await flushAsync();
    await flushAsync();
  };

  // 1. Closing modal & starting loadPatchSharedContext clear stale export inputs
  await openAndWait('WS-A');
  assert.equal(domById.get('pw-sc-exp-enabled').checked, true);
  assert.equal(domById.get('pw-sc-exp-visibility').value, 'EXPLICIT_WORKSPACES');
  assert.equal(domById.get('pw-sc-exp-globs').value, 'docs/**');
  hooks.closeModal('patch-workspace-modal');
  assert.equal(domById.get('pw-sc-exp-enabled').checked, false);
  assert.equal(domById.get('pw-sc-exp-visibility').value, 'DISABLED');
  assert.equal(domById.get('pw-sc-exp-globs').value, '');

  domById.get('pw-sc-exp-enabled').checked = true;
  domById.get('pw-sc-exp-globs').value = 'stale/**';
  const loadBDeferred = createDeferred();
  nextGetExportGate = { wsId: 'WS-B', promise: loadBDeferred.promise };
  hooks.state.patchWsId = 'WS-B';
  hooks.loadPatchSharedContext('WS-B');
  assert.equal(domById.get('pw-sc-exp-enabled').checked, false);
  assert.equal(domById.get('pw-sc-exp-visibility').value, 'DISABLED');
  assert.equal(domById.get('pw-sc-exp-globs').value, '');
  loadBDeferred.resolve(plain(exportsByWs['WS-B']));
  await flushAsync();
  await flushAsync();
  assert.equal(domById.get('pw-sc-exp-globs').value, 'src/**');

  // 2. Stale savePwContextExport for WS-A does not overwrite WS-B form or submitting lock
  await openAndWait('WS-A');
  const expDeferred = createDeferred();
  nextExportGate = expDeferred;
  const saveExpPromise = hooks.savePwContextExport();
  hooks.closeModal('patch-workspace-modal');
  await openAndWait('WS-B');
  hooks.state.pwScSubmitting = true;
  expDeferred.resolve({
    workspace_id: 'WS-A',
    policy: {
      enabled: true,
      visibility: 'ALL_WORKSPACES',
      allowed_consumer_workspace_ids: [],
      export_globs: ['secret/**'],
      include_delivery_summary: true,
      summary_max_entries: 9,
      export_revision: 7,
    },
    revoked_consumer_workspace_ids: [],
    dispatched_count: 1,
    pending_sync_count: 0,
  });
  await saveExpPromise;
  assert.equal(hooks.state.pwScExport.enabled, false);
  assert.equal(domById.get('pw-sc-exp-enabled').checked, false);
  assert.equal(domById.get('pw-sc-exp-globs').value, 'src/**');
  assert.equal(domById.get('pw-sc-exp-feedback').textContent, '');
  assert.equal(hooks.state.pwScSubmitting, true);
  hooks.state.pwScSubmitting = false;

  // 3. Stale previewPwSharedContext for WS-A does not overwrite WS-B preview box
  await openAndWait('WS-A');
  const prevDeferred = createDeferred();
  nextPreviewGate = prevDeferred;
  const prevPromise = hooks.previewPwSharedContext();
  hooks.closeModal('patch-workspace-modal');
  await openAndWait('WS-B');
  prevDeferred.resolve({
    workspace_id: 'WS-A',
    bundle_digest: 'stale123456',
    file_count: 9,
    total_bytes: 9999,
    total_redaction_hits: 4,
    warnings: ['stale warning'],
    conflicts: [],
  });
  await prevPromise;
  assert.equal(hooks.state.pwScPreview, null);
  assert.equal(domById.get('pw-sc-preview-box').classList.contains('hidden'), true);
  assert.equal(domById.get('pw-sc-preview-box').innerHTML, '');

  // 4. Stale savePwSharedBindings for WS-A updates cache for WS-A but does not touch WS-B view/feedback/submitting
  await openAndWait('WS-A');
  const bindDeferred = createDeferred();
  nextBindingsGate = bindDeferred;
  viewsByWs['WS-A'] = {
    workspace_id: 'WS-A',
    shared_context_digest: 'updated-ws-a-digest',
    pending_sync: false,
    bindings: [],
    files: [],
  };
  const saveBindPromise = hooks.savePwSharedBindings();
  hooks.closeModal('patch-workspace-modal');
  await openAndWait('WS-B');
  hooks.state.pwScSubmitting = true;
  bindDeferred.resolve({
    workspace_id: 'WS-A',
    dispatched_count: 1,
    pending_sync_count: 0,
    pending_sync: false,
    warnings: [],
  });
  await saveBindPromise;
  assert.equal(hooks.state.wsSharedContextById['WS-A'].shared_context_digest, 'updated-ws-a-digest');
  assert.equal(hooks.state.pwScView.workspace_id, 'WS-B');
  assert.equal(domById.get('pw-sc-feedback').textContent, '');
  assert.equal(hooks.state.pwScSubmitting, true);
  hooks.state.pwScSubmitting = false;

  // 5. Stale syncPwSharedContext 409 ACTIVE for WS-A after switching to WS-B does not pop confirm
  await openAndWait('WS-A');
  hooks.state.confirmCallback = null;
  const syncStaleDeferred = createDeferred();
  nextSyncGate = syncStaleDeferred;
  const syncStalePromise = hooks.syncPwSharedContext({ force: false });
  hooks.closeModal('patch-workspace-modal');
  await openAndWait('WS-B');
  hooks.state.pwScSubmitting = true;
  syncStaleDeferred.reject(
    Object.assign(new Error('workspace is currently ACTIVE or AWAITING_INPUT; pass force=true'), {
      status: 409,
    })
  );
  await syncStalePromise;
  assert.equal(hooks.state.confirmCallback, null);
  assert.equal(domById.get('pw-sc-feedback').textContent, '');
  assert.equal(hooks.state.pwScSubmitting, true);
  hooks.state.pwScSubmitting = false;

  // 6. Confirm callback binds explicit targetWsId='WS-A' even if modal switched to WS-B before confirming
  await openAndWait('WS-A');
  hooks.state.confirmCallback = null;
  const sync409Deferred = createDeferred();
  nextSyncGate = sync409Deferred;
  const sync409Promise = hooks.syncPwSharedContext({ force: false });
  sync409Deferred.reject(
    Object.assign(new Error('workspace is currently ACTIVE or AWAITING_INPUT; pass force=true'), {
      status: 409,
    })
  );
  await sync409Promise;
  assert.equal(typeof hooks.state.confirmCallback, 'function');
  const confirmCb = hooks.state.confirmCallback;
  hooks.closeModal('patch-workspace-modal');
  await openAndWait('WS-B');
  hooks.state.pwScSubmitting = false;
  syncLog.length = 0;
  await confirmCb();
  assert.deepEqual(syncLog, [{ wsId: 'WS-A', force: true }]);
  assert.equal(hooks.state.pwScView.workspace_id, 'WS-B');
  assert.equal(domById.get('pw-sc-feedback').textContent, '');
});

test('v2.13 F-03 non-running 409 conflicts never prompt force sync', async () => {
  for (const errMsg of [
    'workspace is not hosted on an assigned node',
    "hosted node 'node-a' is offline or unreachable",
  ]) {
    const syncCalls = [];
    const { hooks, domById, toasts } = createSharingHarness({
      syncWorkspaceSharedContext: async (wsId, payload) => {
        syncCalls.push({ wsId, force: Boolean(payload?.force) });
        throw Object.assign(new Error(errMsg), { status: 409 });
      },
    });
    hooks.state.allWorkspaces = [
      { workspace_id: 'WS-OFF', name: 'Offline WS', owner_group: 'core', status: 'IDLE', git_source: { source: 'BUILTIN_MANAGED' } },
    ];
    hooks.state.workspaces = hooks.state.allWorkspaces;
    hooks.openPatchWorkspaceModal('WS-OFF');
    await flushAsync();
    await flushAsync();
    hooks.state.confirmCallback = null;

    await hooks.syncPwSharedContext({ force: false });
    assert.equal(hooks.state.confirmCallback, null, `must not open confirm for 409: ${errMsg}`);
    assert.equal(syncCalls.length, 1);
    assert.ok(domById.get('pw-sc-feedback').textContent.includes(errMsg));
    assert.ok(toasts.some(t => t.isError && t.msg.includes(errMsg)));
  }
});

test('v2.13 F-04 knowledge pack editor locks submit during load/failure and ignores stale submit', async () => {
  const getPackDeferred = createDeferred();
  let updateDeferred = null;
  let updateCalls = 0;

  const { hooks, domById } = createSharingHarness({
    getSharedKnowledgePack: async id => {
      if (id === 'skp-core-adr' && getPackDeferred.pending !== false) {
        return getPackDeferred.promise;
      }
      return {
        pack_id: id,
        slug: id === 'skp-core-adr' ? 'core-adr' : 'free-pack',
        name: id === 'skp-core-adr' ? '核心 ADR 规范' : '未绑定知识包',
        owner_group: 'core',
        tags: ['adr'],
        description: 'desc',
        visibility: 'OWNER_GROUP',
        allowed_workspace_ids: [],
        revision: 2,
        entries: [{ path: 'adr/001.md', title: 'ADR 001', content_markdown: '# ADR 001\n' }],
      };
    },
    updateSharedKnowledgePack: async () => {
      updateCalls += 1;
      if (updateDeferred) {
        const d = updateDeferred;
        updateDeferred = null;
        return d.promise;
      }
      return { dispatched_count: 1, pending_sync_count: 0 };
    },
  });

  // 1. Loading state locks submit, add-entry, and delete
  const openPromise = hooks.openSharedKnowledgePackModal('skp-core-adr');
  assert.equal(hooks.state.skpEditorState.loading, true);
  assert.equal(domById.get('skp-submit-btn').disabled, true);
  assert.equal(domById.get('skp-add-entry-btn').disabled, true);
  assert.equal(domById.get('skp-delete-btn').disabled, true);
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(updateCalls, 0);
  await domById.get('skp-add-entry-btn').click();
  assert.equal(hooks.state.skpEditorState.entries.length, 0);

  // 2. Load failure keeps submit & add-entry locked
  getPackDeferred.pending = false;
  getPackDeferred.reject(new Error('network timeout'));
  await openPromise;
  assert.equal(hooks.state.skpEditorState.loading, false);
  assert.ok(String(hooks.state.skpEditorState.loadError || '').includes('network timeout'));
  assert.equal(domById.get('skp-submit-btn').disabled, true);
  assert.equal(domById.get('skp-add-entry-btn').disabled, true);
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(updateCalls, 0);

  // 3. Stale submit resolve does not close reopened modal for another pack
  await hooks.openSharedKnowledgePackModal('skp-core-adr');
  assert.equal(hooks.state.skpEditorState.loading, false);
  assert.equal(hooks.state.skpEditorState.loadError, null);
  assert.equal(domById.get('skp-submit-btn').disabled, false);

  updateDeferred = createDeferred();
  const staleResolveDef = updateDeferred;
  const staleSubmitPromise = hooks.submitSharedKnowledgePackForm();
  assert.equal(updateCalls, 1);

  hooks.closeModal('skp-editor-modal');
  await hooks.openSharedKnowledgePackModal('skp-free-pack');
  assert.equal(domById.get('skp-editor-modal').classList.contains('hidden'), false);
  assert.equal(hooks.state.skpEditorState.packId, 'skp-free-pack');

  staleResolveDef.resolve({ dispatched_count: 1, pending_sync_count: 0 });
  await staleSubmitPromise;
  assert.equal(domById.get('skp-editor-modal').classList.contains('hidden'), false);
  assert.equal(hooks.state.skpEditorState.packId, 'skp-free-pack');
  assert.equal(domById.get('skp-submit-btn').disabled, false);

  // 4. Stale submit reject does not pollute error box or unlock/reset reopened modal
  await hooks.openSharedKnowledgePackModal('skp-core-adr');
  updateDeferred = createDeferred();
  const staleRejectDef = updateDeferred;
  const staleRejectPromise = hooks.submitSharedKnowledgePackForm();
  assert.equal(updateCalls, 2);

  hooks.closeModal('skp-editor-modal');
  await hooks.openSharedKnowledgePackModal('skp-free-pack');
  staleRejectDef.reject(new Error('stale server error'));
  await staleRejectPromise;
  assert.equal(domById.get('skp-editor-modal').classList.contains('hidden'), false);
  assert.equal(hooks.state.skpEditorState.packId, 'skp-free-pack');
  assert.equal(domById.get('skp-error-box').textContent, '');
  assert.equal(domById.get('skp-error-box').classList.contains('hidden'), true);
  assert.equal(domById.get('skp-submit-btn').disabled, false);
});

test('resources audit regressions: SKP active pill CSS, nav count, Chinese commas, preview fail, quota warning, and delete lock', async () => {
  const stylesCss = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');
  assert.match(stylesCss, /\.skp-vis-pill\.active/);

  const { hooks, domById, toasts } = createSharingHarness({
    getSharedKnowledgePack: async () => {
      throw new Error('detail 500');
    },
    updateSharedKnowledgePack: async () => ({
      dispatched_count: 0,
      pending_sync_count: 0,
      skipped_quota_workspace_ids: ['WS-OVER'],
    }),
  });

  // 1. Failed load locks #skp-delete-btn and replaces loading text with error
  await hooks.openSharedKnowledgePackModal('skp-broken');
  assert.equal(domById.get('skp-delete-btn').disabled, true);
  assert.equal(domById.get('skp-refs-count').textContent, '--');
  assert.ok(domById.get('skp-refs-list').innerHTML.includes('加载失败'));
  assert.ok(domById.get('skp-revisions-list').innerHTML.includes('加载失败'));

  // 2. Preview failure clears #skp-preview-sub from 正在加载...
  await hooks.openSharedKnowledgePackPreviewModal('skp-broken');
  assert.equal(domById.get('skp-preview-sub').textContent, '加载失败');

  // 3. #nav-resources-count includes sharedKnowledgePacks
  hooks.state.resources = [{ resource_id: 'r1', owner_group: 'default' }];
  hooks.state.credentials = [{ credential_id: 'c1', owner_group: 'default' }];
  hooks.state.governanceProfiles = [{ profile_id: 'g1', owner_group: 'default' }];
  hooks.state.sharedKnowledgePacks = [{ pack_id: 'p1', slug: 'p1', name: 'P1', owner_group: 'default', visibility: 'OWNER_GROUP', entries: [] }];
  hooks.renderResourcesPage();
  assert.equal(domById.get('nav-resources-count').textContent, '4');

  // 4. Chinese comma splitting & skipped_quota_workspace_ids toast & showSkpError scrollTop reset
  await hooks.openSharedKnowledgePackModal(null);
  domById.get('skp-modal-body').scrollTop = 260;
  domById.get('skp-slug').value = '';
  domById.get('skp-name').value = 'Test';
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(domById.get('skp-modal-body').scrollTop, 0);

  // Switch to edit success simulation for quota toast
  hooks.state.skpEditorState.mode = 'edit';
  hooks.state.skpEditorState.packId = 'skp-ok';
  hooks.state.skpEditorState.loadError = null;
  hooks.state.skpEditorState.loading = false;
  hooks.state.skpEditorState.submitting = false;
  hooks.state.skpEditorState.entries = [{ path: 'README.md', title: 'R', content_markdown: '# hi' }];
  domById.get('skp-name').value = 'Quota Pack';
  domById.get('skp-visibility').value = 'EXPLICIT_WORKSPACES';
  domById.get('skp-allowed-ws').value = 'WS-A，WS-B';
  await hooks.submitSharedKnowledgePackForm();
  assert.ok(toasts.some(t => t.isError && t.msg.includes('配额隔离 1 个: WS-OVER')));

  // 5. Static checks for splitCsvOrLines Chinese comma, sharedKnowledgePacksLoaded, and live preview update
  assert.match(appCodeRaw, /split\(\/\[\\r\\n,，\]\+\/\)/);
  assert.match(appCodeRaw, /!state\.sharedKnowledgePacksLoaded/);
  assert.match(appCodeRaw, /rowEl\.querySelector\('\.skp-preview-pre'\)/);
});

test('Batch 3 P2-1: exclude_globs round-trip, hit telemetry badge, f/e rev tag, and promote-to-pack prefill', async () => {
  const putExportCalls = [];
  const { hooks, domById } = createSharingHarness({
    getWorkspaceContextExport: async () => ({
      enabled: true,
      visibility: 'OWNER_GROUP',
      allowed_consumer_workspace_ids: [],
      export_globs: ['docs/**'],
      exclude_globs: ['docs/internal/**'],
      include_delivery_summary: true,
      summary_max_entries: 5,
      export_revision: 5,
      files_export_revision: 2,
    }),
    putWorkspaceContextExport: async (wsId, payload) => {
      putExportCalls.push({ wsId, payload: plain(payload) });
      return {
        workspace_id: wsId,
        policy: { ...payload, export_revision: 6, files_export_revision: 3 },
        revoked_consumer_workspace_ids: [],
        dispatched_count: 0,
        pending_sync_count: 0,
      };
    },
    getWorkspaceSharedContextBindings: async () => [
      {
        alias: 'up_a',
        source: {
          kind: 'WORKSPACE_EXPORT',
          source_workspace_id: 'WS-UP-1',
          version_mode: 'FOLLOW_LATEST',
        },
        match_keywords: [],
        sort_order: 0,
      },
      {
        alias: 'up_b',
        source: {
          kind: 'KNOWLEDGE_PACK',
          pack_id: 'skp-1',
          version_mode: 'FOLLOW_LATEST',
        },
        match_keywords: [],
        sort_order: 1,
      },
    ],
    discoverWorkspaceSharedContext: async wsId => ({
      workspace_id: wsId,
      packs: [],
      workspace_exports: [
        {
          workspace_id: 'WS-UP-1',
          workspace_name: 'Up One',
          export_revision: 7,
          files_export_revision: 3,
        },
      ],
    }),
    getWorkspaceSharedContext: async wsId => ({
      workspace_id: wsId,
      pending_sync: false,
      bindings: [
        {
          alias: 'up_a',
          source_label: 'ws:WS-UP-1@f3',
          authorized: true,
          recent_hit_count: 4,
          last_hit_at: '2026-12-27T01:02:03Z',
        },
        {
          alias: 'up_b',
          source_label: 'pack:core@r2',
          authorized: true,
          recent_hit_count: 0,
          last_hit_at: null,
        },
      ],
      files: [],
    }),
  });
  hooks.state.allWorkspaces = [
    { workspace_id: 'WS-PROMO-1', name: 'Promo Source', owner_group: 'platform' },
  ];
  hooks.openPatchWorkspaceModal('WS-PROMO-1');
  await flushAsync();
  await flushAsync();

  assert.equal(domById.get('pw-sc-exp-exclude-globs').value, 'docs/internal/**');
  assert.ok(domById.get('pw-sc-add-source').innerHTML.includes('f3/e7'));
  const listHtml = domById.get('pw-sc-bindings-list').innerHTML;
  assert.ok(listHtml.includes('ws:WS-UP-1@f3'));
  assert.ok(listHtml.includes('近30轮命中 4 次'));
  assert.ok(listHtml.includes('2026-12-27T01:02:03Z'));
  assert.ok(listHtml.includes('近30轮未命中'));

  domById.get('pw-sc-exp-exclude-globs').value = 'docs/internal/**\ndocs/wip/**';
  await hooks.savePwContextExport();
  assert.equal(putExportCalls.length, 1);
  assert.deepEqual(putExportCalls[0].payload.exclude_globs, ['docs/internal/**', 'docs/wip/**']);

  domById.get('pw-sc-promote-pack-btn').dispatchEvent({ type: 'click' });
  await flushAsync();
  assert.equal(domById.get('skp-slug').value, 'ws-promo-1-pack');
  assert.equal(domById.get('skp-name').value, 'Promo Source 沉淀规范');
  assert.equal(domById.get('skp-owner-group').value, 'platform');
});

test('v2.21 Phase 1: context drawer shows QUOTA_ISOLATED read-only badge and origin pack modal manages auto-sync mode & pause state', async () => {
  let lastUpdatePayload = null;
  const packRecord = {
    pack_id: 'skp-origin-auto',
    slug: 'origin-auto',
    name: 'Origin Auto Pack',
    owner_group: 'core',
    visibility: 'ALL_WORKSPACES',
    allowed_workspace_ids: [],
    tags: [],
    description: '',
    revision: 2,
    entries: [{ path: 'api.md', title: 'API', content_markdown: '# API\n' }],
    bound_workspace_count: 1,
    origin_metadata: {
      origin_workspace_id: 'WS-UP',
      origin_rel_paths: ['artifacts/api.md'],
      origin_content_digest: '0123456789abcdef',
      synced_at: '2026-12-29T00:00:00Z',
      sync_mode: 'AUTO_ON_COMMIT',
      auto_sync_paused: true,
      last_auto_sync_error: 'secret redaction hit (1)',
    },
  };
  const { hooks, domById } = createSharingHarness({
    getSharedKnowledgePack: async () => plain(packRecord),
    listSharedKnowledgePackReferences: async () => [],
    listSharedKnowledgePackRevisions: async () => [],
    listSharedKnowledgePacks: async () => [plain(packRecord)],
    updateSharedKnowledgePack: async (_id, payload) => {
      lastUpdatePayload = payload;
      return { pack: plain(packRecord), dispatched_count: 1, pending_sync_count: 0, skipped_quota_workspace_ids: [] };
    },
  });

  // 1) Read-only context drawer displays QUOTA_ISOLATED without mutating controls or inline handlers
  hooks.state.wsSharedContextById = {
    'WS-Q': {
      shared_context_digest: 'abcd1234',
      pending_sync: false,
      bindings: [
        {
          alias: 'huge_exp',
          source_label: 'ws:WS-HUGE@e1',
          version_mode: 'FOLLOW_LATEST',
          authorized: true,
          sync_health: 'QUOTA_ISOLATED',
          quota_detail: 'QUOTA_ISOLATED: 600000 > 524288 bytes',
        },
      ],
      files: [],
    },
  };
  const drawerHtml = hooks.renderContextDrawerSharedContextReadOnlyHtml('WS-Q');
  assert.ok(drawerHtml.includes('配额隔离'));
  assert.ok(drawerHtml.includes('QUOTA_ISOLATED: 600000 &gt; 524288 bytes'));
  assert.ok(!/<button\b/i.test(drawerHtml));
  assert.ok(!/\son[a-z]+\s*=/i.test(drawerHtml));

  // 2) Origin pack card displays paused badge
  hooks.state.sharedKnowledgePacks = [plain(packRecord)];
  hooks.state.sharedKnowledgePacksLoaded = true;
  hooks.setResourcesSubTab('knowledge');
  assert.ok(domById.get('skp-packs-grid').innerHTML.includes('自动同步已暂停'));

  // 3) Opening modal hydrates sync_mode and pause warning; resuming submits auto_sync_paused=false
  await hooks.openSharedKnowledgePackModal('skp-origin-auto');
  assert.equal(domById.get('skp-origin-sync-wrap').classList.contains('hidden'), false);
  assert.equal(domById.get('skp-origin-sync-mode').value, 'AUTO_ON_COMMIT');
  assert.equal(domById.get('skp-origin-error-banner').classList.contains('hidden'), false);
  assert.ok(domById.get('skp-origin-error-banner').textContent.includes('secret redaction hit'));
  domById.get('skp-origin-resume-auto-sync').checked = true;
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(lastUpdatePayload.origin_metadata.sync_mode, 'AUTO_ON_COMMIT');
  assert.equal(lastUpdatePayload.origin_metadata.auto_sync_paused, false);
  assert.equal(lastUpdatePayload.origin_metadata.last_auto_sync_error, null);
  assert.equal(lastUpdatePayload.origin_metadata.origin_content_digest, '0123456789abcdef');
  assert.equal(lastUpdatePayload.origin_metadata.synced_at, '2026-12-29T00:00:00Z');

  // 4) Opening create modal without origin metadata hides & resets panel
  await hooks.openSharedKnowledgePackModal(null);
  assert.equal(domById.get('skp-origin-sync-wrap').classList.contains('hidden'), true);
  assert.equal(domById.get('skp-origin-sync-mode').value, 'MANUAL');
  assert.equal(domById.get('skp-origin-resume-auto-sync').checked, false);
});

test('v2.21 Phase 2: ZERO_COPY_POINTER read-only badge and data_repo_exports round-trip', async () => {
  const putExportCalls = [];
  const { hooks, domById } = createSharingHarness({
    getWorkspaceContextExport: async () => ({
      enabled: true,
      visibility: 'OWNER_GROUP',
      allowed_consumer_workspace_ids: [],
      export_globs: [],
      exclude_globs: [],
      data_repo_exports: [
        { repo_id: 'api-repo', globs: ['openapi.yaml', 'docs/**/*.md'], exclude_globs: [] },
      ],
      include_delivery_summary: false,
      summary_max_entries: 5,
      export_revision: 1,
      files_export_revision: 1,
    }),
    putWorkspaceContextExport: async (wsId, payload) => {
      putExportCalls.push({ wsId, payload: plain(payload) });
      return { policy: payload, revoked_consumer_workspace_ids: [], dispatched_count: 0, pending_sync_count: 0 };
    },
    getWorkspaceSharedContextBindings: async () => [],
    discoverWorkspaceSharedContext: async () => ({ packs: [], workspace_exports: [] }),
    getWorkspaceSharedContext: async () => ({ bindings: [], files: [] }),
  });

  // 1) Read-only context drawer shows ZERO_COPY_POINTER badge without buttons or inline handlers
  hooks.state.wsSharedContextById = {
    'WS-ZC': {
      shared_context_digest: 'zc1234',
      pending_sync: false,
      bindings: [
        {
          alias: 'api',
          source_label: 'ws:WS-API@d2',
          version_mode: 'FOLLOW_LATEST',
          authorized: true,
          sync_health: 'OK',
          materialization_mode: 'ZERO_COPY_POINTER',
          pointer_mount_path: 'deps/api',
        },
      ],
      files: [],
    },
  };
  const drawerHtml = hooks.renderContextDrawerSharedContextReadOnlyHtml('WS-ZC');
  assert.ok(drawerHtml.includes('零拷贝指针'));
  assert.ok(drawerHtml.includes('$TASKFLOW_DATA_DIR/deps/api'));
  assert.ok(!/<button\b/i.test(drawerHtml));
  assert.ok(!/\son[a-z]+\s*=/i.test(drawerHtml));

  // 2) data_repo_exports hydrates & submits cleanly
  hooks.state.allWorkspaces = [
    { workspace_id: 'WS-EXP', name: 'Export WS', owner_group: 'core' },
  ];
  hooks.openPatchWorkspaceModal('WS-EXP');
  await flushAsync();
  await flushAsync();
  assert.equal(
    domById.get('pw-sc-exp-data-repos').value,
    'api-repo: openapi.yaml, docs/**/*.md'
  );
  domById.get('pw-sc-exp-data-repos').value = 'api-repo: openapi.yaml, proto/*.proto\nsdk: README.md';
  await hooks.savePwContextExport();
  assert.equal(putExportCalls.length, 1);
  assert.deepEqual(putExportCalls[0].payload.data_repo_exports, [
    { repo_id: 'api-repo', globs: ['openapi.yaml', 'proto/*.proto'], exclude_globs: [] },
    { repo_id: 'sdk', globs: ['README.md'], exclude_globs: [] },
  ]);

  // 3) Static check: index.html includes gp-p0-invariants & pw-sc-exp-data-repos with zero inline handlers
  assert.ok(indexHtmlRaw.includes('id="gp-p0-invariants"'));
  assert.ok(indexHtmlRaw.includes('id="pw-sc-exp-data-repos"'));
  assert.ok(appCodeRaw.includes("document.getElementById('gp-p0-invariants')"));
});

test('v2.21 Phase 3: proposals sub-tab, diff modal scrollTop reset, apply mutex, automation settings, and COLD drawer badge', async () => {
  let resolveApply;
  const applyPromise = new Promise(r => {
    resolveApply = r;
  });
  let applyCalls = 0;
  let savedSettings = null;

  const sampleProposal = {
    proposal_id: 'GKP-001',
    fingerprint: 'fp-1',
    kind: 'GOV_RULE_MERGE_OR_ADD',
    autonomy_level: 'L2_HUMAN_APPROVAL_REQUIRED',
    target_kind: 'GOVERNANCE_PROFILE',
    target_id: 'GOV-CORE',
    title: '补充门禁规范 <script>xss</script>',
    summary: '建议替换满额 charter 条目',
    diff_json: { section: 'charter_rules', item: 'new rule' },
    affected_workspace_ids: ['WS-A', 'WS-B'],
    reason_evidence_json: { source: 'SELF_INSPECTION' },
    base_revision: 3,
    applied_revision: null,
    status: 'PENDING',
  };

  const { hooks, domById } = createSharingHarness({
    listGovernanceKnowledgeProposals: async () => ({
      proposals: [sampleProposal],
      total: 1,
      summary: {
        pending_l2: 1,
        auto_applied_l1: 2,
        approved_applied: 0,
        rejected: 0,
        rolled_back: 0,
        quota_isolated_or_stale_bindings: 3,
      },
    }),
    getGovernanceKnowledgeProposal: async () => sampleProposal,
    dryRunGovernanceKnowledgeProposal: async () => ({
      ok: false,
      conflict: false,
      redaction_hits: 0,
      budget_ok: true,
      requires_replace_target: true,
      t0_chars_before: 400,
      t0_chars_after: 420,
      binding_bytes_before: 1024,
      binding_bytes_after: 2048,
      affected_workspace_ids: ['WS-A', 'WS-B'],
      warnings: [],
      errors: ['charter_rules at capacity'],
    }),
    applyGovernanceKnowledgeProposal: async (_id, payload) => {
      applyCalls += 1;
      await applyPromise;
      return {
        ...sampleProposal,
        status: 'APPROVED_APPLIED',
        applied_revision: 4,
        _payload: payload,
      };
    },
    getAutomationPolicySettings: async () => ({
      origin_default_sync_mode: 'MANUAL',
      auto_bind_autonomy_level: 'L2_HUMAN_APPROVAL_REQUIRED',
      freshness_barrier_failure_policy: 'WARN_AND_PROCEED',
      per_binding_max_bytes: 524288,
      cold_binding_zero_hit_turns: 30,
    }),
    updateAutomationPolicySettings: async payload => {
      savedSettings = payload;
      return { ...payload, updated_at: '2026-12-29T00:00:00Z' };
    },
  });

  // 1) Proposals sub-tab switches, loads summary strip, and renders zero-inline cards
  hooks.setResourcesSubTab('proposals', { updateHash: false });
  await flushAsync();
  await flushAsync();
  assert.equal(domById.get('gk-sum-pending-l2').textContent, '1');
  assert.equal(domById.get('gk-sum-auto-l1').textContent, '2');
  assert.equal(domById.get('gk-sum-abnormal-bindings').textContent, '3');
  assert.equal(domById.get('res-stat-proposals').textContent, '1');
  const gridHtml = domById.get('gk-proposals-grid').innerHTML;
  assert.ok(gridHtml.includes('data-gk-action="inspect"'));
  assert.ok(!gridHtml.includes('<script>'));
  assert.ok(!/\son[a-z]+\s*=/i.test(gridHtml));

  // 2) Modal opens, resets scrollTop to 0, escapes XSS, shows budget bars & replace target input
  const bodyEl = domById.get('gk-proposal-modal-body');
  bodyEl.scrollTop = 250;
  await hooks.openGkProposalModal('GKP-001');
  assert.equal(bodyEl.scrollTop, 0);
  const diffHtml = domById.get('gk-proposal-diff-pane').innerHTML;
  const impactHtml = domById.get('gk-proposal-impact-pane').innerHTML;
  assert.ok(!diffHtml.includes('<script>'));
  assert.ok(impactHtml.includes('400 -&gt; 420') || impactHtml.includes('400 -> 420'));
  assert.ok(impactHtml.includes('gk-modal-replace-idx'));

  // 3) In-flight mutex prevents duplicate apply submissions and locks close
  hooks.state.gkProposalModal.replaceTargetIndex = '0';
  const p1 = hooks.handleGkProposalAction('apply', 'GKP-001');
  const p2 = hooks.handleGkProposalAction('apply', 'GKP-001');
  assert.equal(applyCalls, 1);
  assert.equal(domById.get('gk-modal-apply-btn').disabled, true);
  assert.equal(domById.get('gk-modal-reject-btn').disabled, true);
  hooks.closeModal('gk-proposal-modal');
  assert.equal(hooks.state.gkProposalModal.open, true);
  resolveApply();
  await Promise.all([p1, p2]);
  assert.equal(hooks.state.gkProposalModal.submitting, false);
  assert.equal(hooks.state.gkProposalModal.proposal.status, 'APPROVED_APPLIED');

  // 4) Automation settings form hydrates and saves cleanly
  assert.equal(domById.get('gk-set-per-binding-bytes').value, '524288');
  domById.get('gk-set-barrier-policy').value = 'BLOCK_ON_REQUIRED_GOV';
  domById.get('gk-set-cold-turns').value = '20';
  await hooks.saveGkAutomationSettings();
  assert.equal(savedSettings.freshness_barrier_failure_policy, 'BLOCK_ON_REQUIRED_GOV');
  assert.equal(savedSettings.cold_binding_zero_hit_turns, 20);

  // 5) Read-only context drawer renders COLD badge with zero <button> and zero inline handlers
  hooks.state.wsSharedContextById['WS-COLD'] = {
    workspace_id: 'WS-COLD',
    shared_context_digest: 'abcdef0123456789',
    node_synced_shared_context_digest: 'abcdef0123456789',
    pending_sync: false,
    upstream_newer_available: false,
    upstream_updates: [],
    files: [],
    bindings: [
      {
        alias: 'legacy-pack',
        source_label: 'pack:legacy@r1',
        version_mode: 'FOLLOW_LATEST',
        authorized: true,
        sync_health: 'COLD',
        is_cold: true,
        zero_hit_streak: 32,
        materialization_mode: 'PROJECTED',
      },
    ],
  };
  const coldDrawerHtml = hooks.renderContextDrawerSharedContextReadOnlyHtml('WS-COLD');
  assert.ok(coldDrawerHtml.includes('已降冷 · 零命中'));
  assert.ok(!/<button\b/i.test(coldDrawerHtml));
  assert.ok(!/\son[a-z]+\s*=/i.test(coldDrawerHtml));

  // 6) Static zero-inline check for new HTML elements
  assert.ok(indexHtmlRaw.includes('id="res-subtab-proposals"'));
  assert.ok(indexHtmlRaw.includes('id="gk-proposal-modal"'));
  assert.ok(indexHtmlRaw.includes('id="gk-automation-settings-form"'));
});

test('v2.21 gap closure: auto_attach_rules forms, AUTO_SYNC badge, section_hints, p0_invariants & guard_subsumed drawer', () => {
  const { hooks, domById } = createSharingHarness();
  const indexHtmlRaw = fs.readFileSync(new URL('../index.html', import.meta.url), 'utf8');

  // 1) Static HTML anchors and zero-inline CSP
  for (const id of [
    'gp-auto-attach-details',
    'gp-aa-enabled',
    'gp-aa-owner-groups',
    'gp-aa-stack-markers',
    'gp-aa-repo-globs',
    'gp-aa-enforcement',
    'skp-auto-attach-details',
    'skp-aa-enabled',
    'skp-aa-owner-groups',
    'skp-aa-stack-markers',
    'skp-aa-repo-globs',
  ]) {
    assert.ok(indexHtmlRaw.includes(`id="${id}"`), `missing #${id}`);
  }
  assert.ok(!/\son[a-z]+\s*=/i.test(indexHtmlRaw.slice(indexHtmlRaw.indexOf('gp-auto-attach-details'), indexHtmlRaw.indexOf('gp-auto-attach-details') + 1800)));

  // 2) auto_attach_rules hydrate, serialize & reset cleanly
  hooks.hydrateAutoAttachForm(
    'gp',
    {
      enabled: true,
      owner_groups: ['core', 'platform'],
      stack_markers: ['Cargo.toml', 'go.mod'],
      repo_url_globs: ['github.com/muidea/*'],
      default_enforcement: 'REQUIRED',
    },
    true
  );
  assert.equal(domById.get('gp-aa-enabled').checked, true);
  assert.equal(domById.get('gp-auto-attach-details').open, true);
  assert.deepEqual(JSON.parse(JSON.stringify(hooks.readAutoAttachFormPayload('gp', true))), {
    enabled: true,
    owner_groups: ['core', 'platform'],
    stack_markers: ['Cargo.toml', 'go.mod'],
    repo_url_globs: ['github.com/muidea/*'],
    default_enforcement: 'REQUIRED',
  });
  hooks.hydrateAutoAttachForm('gp', null, true);
  assert.equal(domById.get('gp-aa-enabled').checked, false);
  assert.equal(domById.get('gp-aa-owner-groups').value, '');
  assert.equal(domById.get('gp-auto-attach-details').open, false);
  assert.equal(hooks.readAutoAttachFormPayload('gp', true), null);

  hooks.hydrateAutoAttachForm(
    'skp',
    { enabled: true, owner_groups: ['core'], stack_markers: ['package.json'], repo_url_globs: [] },
    false
  );
  assert.deepEqual(JSON.parse(JSON.stringify(hooks.readAutoAttachFormPayload('skp', false))), {
    enabled: true,
    owner_groups: ['core'],
    stack_markers: ['package.json'],
    repo_url_globs: [],
  });
  hooks.hydrateAutoAttachForm('skp', null, false);
  assert.equal(hooks.readAutoAttachFormPayload('skp', false), null);

  // 3) Read-only governance drawer renders p0_invariants & guard_subsumed with zero interactive controls
  hooks.state.wsGovernanceById = {
    'WS-GOV-RO': {
      governance_policy_revision: 5,
      bindings: [],
      effective_policy: {
        compiled_hash: '0123456789abcdef',
        p0_invariants: ['Never leak secrets', 'Keep zero-inline CSP'],
        guard_subsumed: [
          { text: 'Enforce [tag:fmt-check]', subsumed_by_rule_id: 'rust-fmt' },
        ],
        guard_rules: [],
        t0_compiled_anchor: '[T0 Policy]',
      },
    },
  };
  const govDrawerHtml = hooks.renderContextDrawerGovernanceReadOnlyHtml('WS-GOV-RO');
  assert.ok(govDrawerHtml.includes('ctx-drawer-gov-p0-invariants'));
  assert.ok(govDrawerHtml.includes('Never leak secrets'));
  assert.ok(govDrawerHtml.includes('ctx-drawer-gov-subsumed-details'));
  assert.ok(govDrawerHtml.includes('rust-fmt'));
  assert.ok(!/<(?:button|input|select|textarea|form)\b/i.test(govDrawerHtml));
  assert.ok(!/\son[a-z]+\s*=/i.test(govDrawerHtml));

  // 4) Read-only shared context drawer renders AUTO_SYNC badge & section_hints with zero interactive controls
  hooks.state.wsSharedContextById['WS-SH-RO'] = {
    workspace_id: 'WS-SH-RO',
    shared_context_digest: 'abcdef0123456789',
    node_synced_shared_context_digest: 'abcdef0123456789',
    pending_sync: false,
    upstream_newer_available: false,
    upstream_updates: [],
    files: [],
    bindings: [
      {
        alias: 'api-contract',
        source_label: 'pack:api@r2',
        version_mode: 'FOLLOW_LATEST',
        authorized: true,
        sync_health: 'OK',
        materialization_mode: 'PROJECTED',
        auto_sync_enabled: true,
        section_hints: ['path /v1/users (L5-L7)', 'service OrderService (L6-L8)'],
      },
    ],
  };
  const shDrawerHtml = hooks.renderContextDrawerSharedContextReadOnlyHtml('WS-SH-RO');
  assert.ok(shDrawerHtml.includes('自动同步'));
  assert.ok(shDrawerHtml.includes('ctx-drawer-shared-sections-details'));
  assert.ok(shDrawerHtml.includes('path /v1/users (L5-L7)'));
  assert.ok(shDrawerHtml.includes('service OrderService (L6-L8)'));
  assert.ok(!/<(?:button|input|select|textarea|form)\b/i.test(shDrawerHtml));
  assert.ok(!/\son[a-z]+\s*=/i.test(shDrawerHtml));
});

test('rcy_90bb_f03_clear_auto_attach_and_lazy_origin_sync_mode', async () => {
  const capturedUpdates = [];
  let settingsCalls = 0;
  let deferredSettings = null;
  const { hooks, domById } = createSharingHarness({
    getSharedKnowledgePack: async () => ({
      pack_id: 'skp-aa',
      slug: 'skp-aa',
      name: 'SKP AA',
      owner_group: 'core',
      visibility: 'ALL_WORKSPACES',
      allowed_workspace_ids: [],
      tags: [],
      description: '',
      revision: 1,
      entries: [{ path: 'README.md', title: 'Overview', content_markdown: '# hi' }],
      auto_attach_rules: {
        enabled: true,
        owner_groups: ['core'],
        stack_markers: ['Cargo.toml'],
        repo_url_globs: [],
      },
    }),
    updateSharedKnowledgePack: async (packId, payload) => {
      capturedUpdates.push({ packId, payload: plain(payload) });
      return { pack: { pack_id: packId, revision: 2 }, dispatched_count: 0, pending_sync_count: 0 };
    },
    listSharedKnowledgePacks: async () => [],
    listSharedKnowledgePackReferences: async () => [],
    listSharedKnowledgePackRevisions: async () => [],
    getAutomationPolicySettings: async () => {
      settingsCalls += 1;
      if (deferredSettings) return deferredSettings.promise;
      return { origin_default_sync_mode: 'AUTO_ON_COMMIT' };
    },
  });

  // 1) Edit save with cleared auto-attach form sends auto_attach_rules: null + clear_auto_attach_rules: true
  await hooks.openSharedKnowledgePackModal('skp-aa');
  assert.equal(domById.get('skp-aa-enabled').checked, true);
  hooks.hydrateAutoAttachForm('skp', null, false);
  await hooks.submitSharedKnowledgePackForm();
  assert.equal(capturedUpdates.length, 1);
  assert.equal(capturedUpdates[0].payload.auto_attach_rules, null);
  assert.equal(capturedUpdates[0].payload.clear_auto_attach_rules, true);

  // Also ensure governance profile edit form source sends clear_auto_attach_rules: gpAutoAttachRules === null
  assert.ok(
    appCodeRaw
      .replace(/\r\n/g, '\n')
      .includes(
        'auto_attach_rules: gpAutoAttachRules,\n        clear_auto_attach_rules: gpAutoAttachRules === null,'
      ),
    'expected governance profile edit submit to send clear_auto_attach_rules'
  );

  // 2) Creating origin pack without cached gkAutomationSettings fetches settings and applies origin_default_sync_mode
  hooks.state.gkAutomationSettings = null;
  await hooks.openSharedKnowledgePackModal(null, {
    slug: 'from-ws',
    name: 'From WS',
    origin_metadata: {
      origin_workspace_id: 'WS-ORIG',
      origin_rel_paths: ['docs/a.md'],
    },
  });
  assert.equal(settingsCalls, 1);
  assert.equal(hooks.state.gkAutomationSettings.origin_default_sync_mode, 'AUTO_ON_COMMIT');
  assert.equal(hooks.state.skpEditorState.originMetadata.sync_mode, 'AUTO_ON_COMMIT');
  assert.equal(domById.get('skp-origin-sync-mode').value, 'AUTO_ON_COMMIT');

  // 3) If user changes #skp-origin-sync-mode while settings fetch is in flight, late response does NOT overwrite user choice
  hooks.state.gkAutomationSettings = null;
  deferredSettings = createDeferred();
  const openDeferred = hooks.openSharedKnowledgePackModal(null, {
    slug: 'from-ws-2',
    name: 'From WS 2',
    origin_metadata: {
      origin_workspace_id: 'WS-ORIG',
      origin_rel_paths: ['docs/b.md'],
    },
  });
  const modeEl = domById.get('skp-origin-sync-mode');
  modeEl.value = 'AUTO_ON_IDLE';
  modeEl.dispatchEvent({ type: 'change', target: modeEl });
  deferredSettings.resolve({ origin_default_sync_mode: 'AUTO_ON_COMMIT' });
  await openDeferred;
  assert.equal(hooks.state.skpEditorState.originSyncModeUserTouched, true);
  assert.equal(modeEl.value, 'AUTO_ON_IDLE');

  // 4) Closing modal while settings fetch is in flight bumps reqSeq and prevents late overwrite
  hooks.state.gkAutomationSettings = null;
  deferredSettings = createDeferred();
  const openClosed = hooks.openSharedKnowledgePackModal(null, {
    slug: 'from-ws-3',
    name: 'From WS 3',
    origin_metadata: {
      origin_workspace_id: 'WS-ORIG',
      origin_rel_paths: ['docs/c.md'],
    },
  });
  assert.equal(modeEl.value, 'MANUAL');
  hooks.closeModal('skp-editor-modal');
  deferredSettings.resolve({ origin_default_sync_mode: 'AUTO_ON_COMMIT' });
  await openClosed;
  assert.equal(modeEl.value, 'MANUAL');
});

test('v2.21 UNBIND_MISMATCHED_PROFILE modal shows unbind/replace preview, dry.warnings, XSS escaping, and zero-inline CSP', async () => {
  const replaceProposal = {
    proposal_id: 'GKP-REP-1',
    fingerprint: 'si_ws_unbind_mismatch:WS-FE:gov-frontend-web',
    kind: 'GOV_WORKSPACE_GUARD_HYGIENE',
    autonomy_level: 'L2_HUMAN_APPROVAL_REQUIRED',
    target_kind: 'WORKSPACE_BINDING',
    target_id: 'WS-FE',
    title: '建议改绑失配规程',
    summary: '检测到 package.json，建议改绑。',
    diff_json: {
      action: 'UNBIND_MISMATCHED_PROFILE',
      profile_id: 'gov-frontend-web',
      replace_with_profile_id: 'gov-node-web-project',
    },
    affected_workspace_ids: ['WS-FE'],
    reason_evidence_json: { source: 'SELF_INSPECTION', basis: 'marker_mismatch' },
    base_revision: 0,
    applied_revision: null,
    status: 'PENDING',
  };
  let currentProposal = replaceProposal;
  let currentDry = {
    ok: true,
    conflict: false,
    redaction_hits: 0,
    budget_ok: true,
    requires_replace_target: false,
    t0_chars_before: 100,
    t0_chars_after: 120,
    binding_bytes_before: 0,
    binding_bytes_after: 0,
    affected_workspace_ids: ['WS-FE'],
    warnings: ['注意：变更后请核对 CI 门禁 <script>warn</script>'],
    errors: [],
  };
  const { hooks, domById } = createSharingHarness({
    getGovernanceKnowledgeProposal: async () => currentProposal,
    dryRunGovernanceKnowledgeProposal: async () => currentDry,
  });

  await hooks.openGkProposalModal('GKP-REP-1');
  const diffHtml = domById.get('gk-proposal-diff-pane').innerHTML;
  const impactHtml = domById.get('gk-proposal-impact-pane').innerHTML;
  assert.ok(diffHtml.includes('解绑失配规程'));
  assert.ok(diffHtml.includes('gov-frontend-web'));
  assert.ok(diffHtml.includes('gov-node-web-project'));
  assert.ok(diffHtml.includes('→ 改绑'));
  assert.ok(impactHtml.includes('注意：变更后请核对 CI 门禁'));
  assert.ok(!impactHtml.includes('<script>'));
  assert.ok(!/\son[a-z]+\s*=/i.test(diffHtml + impactHtml));

  // Unbind-only variant escapes injected profile_id and hides "→ 改绑".
  currentProposal = {
    ...replaceProposal,
    proposal_id: 'GKP-UNBIND-1',
    diff_json: {
      action: 'UNBIND_MISMATCHED_PROFILE',
      profile_id: 'gov-bad<script>x</script>',
      replace_with_profile_id: null,
    },
  };
  currentDry = { ...currentDry, warnings: [] };
  await hooks.openGkProposalModal('GKP-UNBIND-1');
  const unbindHtml = domById.get('gk-proposal-diff-pane').innerHTML;
  assert.ok(unbindHtml.includes('解绑失配规程'));
  assert.ok(!unbindHtml.includes('→ 改绑'));
  assert.ok(!unbindHtml.includes('<script>'));
  assert.ok(!/\son[a-z]+\s*=/i.test(unbindHtml));
});
