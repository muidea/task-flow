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

function unescapeHtml(s) {
  return String(s || '')
    .replace(/&#39;/g, "'")
    .replace(/&quot;/g, '"')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&amp;/g, '&');
}

function makeSeedProfiles() {
  return [
    {
      profile_id: 'gov-core-engineering',
      slug: 'core-engineering',
      name: '核心工程通用规程',
      category: 'CORE',
      owner_group: 'default',
      tags: ['universal', 't0'],
      description: '全仓通用底座红线与收口复核门槛',
      enabled: true,
      is_builtin: true,
      revision: 2,
      bound_workspace_count: 1,
      spec: {
        charter_rules: ['禁止静默绕过安全边界', '提交前必须执行真实门禁命令'],
        preflight_checklist: ['核实文件修改均在声明作用域内'],
        review_policy: {
          blocking_severities: ['P0', 'P1'],
          p2_as_info: true,
          allow_lgtm: true,
          max_fix_rounds: 1,
          recheck_scope_freeze: true,
        },
        guard_rules: [
          {
            rule_id: 'core-lint',
            name: 'Core Hygiene Guard',
            file_globs: ['**/*'],
            cwd_scope: 'DATA_ROOT',
            repo_selector: null,
            command: 'echo core-ok',
            enforcement: 'REQUIRED',
            auto_run: true,
            timeout_secs: 120,
            platforms: [],
            required_tools: ['node', 'go'],
          },
        ],
        playbook_markdown: '# Core Playbook\nFollow strict verification.',
      },
    },
    {
      profile_id: 'gov-frontend-web',
      slug: 'frontend-web',
      name: '前端 Web 规范',
      category: 'STACK',
      owner_group: 'default',
      tags: ['frontend', 'csp'],
      description: '零内联事件与弹窗滚动归零规范',
      enabled: true,
      is_builtin: true,
      revision: 1,
      bound_workspace_count: 0,
      spec: {
        charter_rules: ['禁止在 HTML 中出现内联 on* 事件属性'],
        preflight_checklist: ['node frontend/tests/run.mjs 全部通过'],
        review_policy: {
          blocking_severities: ['P0', 'P1'],
          p2_as_info: true,
          allow_lgtm: true,
          max_fix_rounds: 1,
          recheck_scope_freeze: true,
        },
        guard_rules: [
          {
            rule_id: 'fe-node-tests',
            name: 'Frontend Unit Tests',
            file_globs: ['frontend/**/*'],
            cwd_scope: 'DATA_ROOT',
            repo_selector: null,
            command: 'node frontend/tests/run.mjs',
            enforcement: 'REQUIRED',
            auto_run: true,
            timeout_secs: 120,
            platforms: [],
            required_tools: ['node', 'go'],
          },
        ],
        playbook_markdown: '# Frontend Playbook',
      },
    },
  ];
}

function createGovernanceHarness(apiOverrides = {}) {
  const domById = new Map();
  const staticElements = [];
  const toasts = [];
  const docListeners = new Map();
  const fetchCalls = [];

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
    const tagRe = /<(input|button|select|textarea|span|div|details|summary|pre|label|h3|h4|p|strong|ul|li|option|a)\b([^>]*)>/gi;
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
      scrollTop: 0,
      options: [],
      parentNode: null,
      children: [],
      _parsed: [],
      _innerHTML: '',
      _textContent: '',
      get firstElementChild() {
        return this.children[0] || null;
      },
      get nextElementSibling() {
        if (!this.parentNode) return null;
        const idx = this.parentNode.children.indexOf(this);
        return idx >= 0 ? this.parentNode.children[idx + 1] || null : null;
      },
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
        if (child.parentNode && Array.isArray(child.parentNode.children)) {
          child.parentNode.children = child.parentNode.children.filter(x => x !== child);
        }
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
      insertBefore(newNode, refNode) {
        if (!refNode) return this.appendChild(newNode);
        if (newNode.parentNode && Array.isArray(newNode.parentNode.children)) {
          newNode.parentNode.children = newNode.parentNode.children.filter(x => x !== newNode);
        }
        const idx = this.children.indexOf(refNode);
        newNode.parentNode = this;
        if (idx >= 0) {
          this.children.splice(idx, 0, newNode);
        } else {
          this.children.push(newNode);
        }
        return newNode;
      },
      contains(other) {
        if (!other) return false;
        if (other === this) return true;
        return this.children.some(c => c.contains?.(other)) || this._parsed.some(c => c.contains?.(other));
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
      setSelectionRange() {},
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

  // Auto-seed every static HTML element with id/classes/default select values from index.html
  const htmlTagRe = /<(div|form|button|input|select|textarea|span|p|h3|h4|section|tbody|table|ul|li|details|summary|pre|a|label)\b([^>]*)>/gi;
  let tm;
  while ((tm = htmlTagRe.exec(indexHtmlRaw)) !== null) {
    const tag = tm[1];
    const attrsStr = tm[2] || '';
    const idMatch = /\bid="([^"]+)"/.exec(attrsStr);
    const clsMatch = /\bclass="([^"]+)"/.exec(attrsStr);
    const hasRelevantAttr =
      idMatch ||
      (clsMatch && /\b(gov-cat-pill|nav-btn|tab-panel|res-kind-pill|cred-kind-pill)\b/.test(clsMatch[1])) ||
      /\bdata-cw-git=/.test(attrsStr);
    if (!hasRelevantAttr) continue;
    const el = createEl(tag, idMatch ? idMatch[1] : '');
    applyAttrs(el, attrsStr);
    if (tag.toLowerCase() === 'select') {
      const endIdx = indexHtmlRaw.indexOf('</select>', tm.index);
      if (endIdx > tm.index) {
        const selectInner = indexHtmlRaw.slice(tm.index + tm[0].length, endIdx);
        el.innerHTML = selectInner;
      }
    }
    staticElements.push(el);
  }

  // Ensure helper elements referenced synchronously during script init / modal submit exist
  for (const id of ['toast-box', 'wc-git-popover']) {
    if (!domById.has(id)) createEl('div', id);
  }
  for (const prefix of ['cw', 'pm']) {
    for (const attr of ['data-pds-layout-btn', 'data-pds-add-repo', 'data-pds-toggle-bulk', 'data-pds-apply-bulk']) {
      if (!staticElements.some(e => e.getAttribute('data-pds-prefix') === prefix && e.getAttribute(attr) !== null)) {
        const b = createEl('button');
        b.setAttribute('data-pds-prefix', prefix);
        if (attr === 'data-pds-layout-btn') b.setAttribute(attr, 'SINGLE_ROOT');
        else b.setAttribute(attr, prefix);
        staticElements.push(b);
      }
    }
  }

  const calls = {
    listGovernanceProfiles: [],
    getGovernanceProfile: [],
    createGovernanceProfile: [],
    updateGovernanceProfile: [],
    toggleGovernanceProfile: [],
    deleteGovernanceProfile: [],
    previewEffectiveGovernance: [],
    getWorkspaceGovernance: [],
    putWorkspaceGovernanceBindings: [],
    runWorkspaceGuards: [],
    promoteGovernanceLesson: [],
    createWorkspace: [],
    patchWorkspace: [],
    getWorkspaceContext: [],
    getWorkspaceHarvestAudit: [],
  };

  let profiles = makeSeedProfiles();
  const wsGovMap = new Map();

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
    fetch: async (url, opts) => {
      fetchCalls.push({ url, opts });
      return {
        ok: true,
        status: 200,
        text: async () => '{}',
      };
    },
    document: {
      body: createEl('body', ''),
      hidden: false,
      activeElement: null,
      createElement: t => createEl(t, ''),
      getElementById: id => domById.get(id) || null,
      querySelector: sel => {
        if (sel.startsWith('#')) return domById.get(sel.slice(1)) || null;
        return staticElements.find(el => matchesSelector(el, sel)) || null;
      },
      querySelectorAll: sel => staticElements.filter(el => matchesSelector(el, sel)),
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
            setAdminToken() {},
            getAdminToken() {
              return '';
            },
            getOverview: async () => ({}),
            getNodes: async () => [],
            getWorkspaces: async () => [],
            getMigrations: async () => [],
            getUpdateStatus: async () => null,
            getClusterAgentProfiles: async () => ({ profiles: [] }),
            getResources: async () => [],
            getCredentials: async () => [],
            getAdminAuthStatus: async () => ({ required: false, authenticated: true }),
            getDrafts: async () => [],
            getWorkspace: async wsId => ({ workspace: { workspace_id: wsId, work_dir: wsId } }),
            getWorkspaceDetail: async wsId => ({ workspace: { workspace_id: wsId, work_dir: wsId }, items: [] }),
            getWorkspaceResources: async () => null,
            getWorkspaceSessionHistory: async () => ({ events: [] }),
            createWorkspace: async payload => {
              calls.createWorkspace.push(payload);
              return {
                workspace_id: payload.workspace_id || 'WS-NEW-V27',
                work_dir: payload.work_dir || 'WS-NEW-V27',
                ...payload,
              };
            },
            patchWorkspace: async (wsId, payload) => {
              calls.patchWorkspace.push({ wsId, payload });
              return { workspace_id: wsId, ...payload };
            },
            getWorkspaceGitStatus: async () => ({ workspace_repo: {}, data_repo: {} }),
            getWorkspaceFilesTree: async () => ({ entries: [] }),
            searchWorkspaceFiles: async () => ({ entries: [], truncated: false }),
            getWorkspaceFileContent: async () => ({ content: '', is_binary: false }),
            getWorkspaceStates: async () => [],
            getWorkspaceContext: async wsId => {
              calls.getWorkspaceContext.push(wsId);
              return {
                workspace_id: wsId,
                charter: '# Charter',
                retention_policy: { mode: 'CONTEXT_ONLY' },
                context_manifest: {
                  metadata_version: 1,
                  features: [],
                  tier2_index_files: ['README.md'],
                  tier3_archive_files: [],
                  locked_paths: [],
                  reanchor_turn_interval: 0,
                  reanchor_delta_bytes: 131072,
                },
                commit_sha: 'abcdef123456',
              };
            },
            getWorkspaceHarvestAudit: async wsId => {
              calls.getWorkspaceHarvestAudit.push(wsId);
              return {
                workspace_id: wsId,
                level: 'WARN',
                pending_dispatched_drafts: 0,
                awaiting_review_drafts: 0,
                checks: [
                  {
                    key: 'governance_guards',
                    title: '托管客观门禁与共享规程对齐',
                    status: 'WARN',
                    summary: '1 项 REQUIRED 门禁失败',
                    details: ['fe-node-tests [FAILED exit=1]'],
                  },
                ],
              };
            },
            syncWorkspaceDeliveryState: async () => ({ updated_draft_ids: [], flushed_draft_md_ids: [] }),
            listGovernanceProfiles: async (params = {}) => {
              calls.listGovernanceProfiles.push(params);
              return profiles;
            },
            getGovernanceProfile: async profileId => {
              calls.getGovernanceProfile.push(profileId);
              const prof = profiles.find(p => p.profile_id === profileId) || profiles[0];
              return {
                profile: prof,
                revisions: [
                  {
                    revision: prof.revision,
                    change_note: '初始化内置模板',
                    created_at: '2026-12-13T10:00:00Z',
                  },
                ],
                bound_workspaces: [
                  {
                    workspace_id: 'WS-1',
                    workspace_name: 'Primary App',
                    version_mode: 'FOLLOW_LATEST',
                    effective_revision: prof.revision,
                  },
                ],
              };
            },
            createGovernanceProfile: async payload => {
              calls.createGovernanceProfile.push(payload);
              const created = {
                profile_id: `gov-${payload.slug}`,
                revision: 1,
                is_builtin: false,
                bound_workspace_count: 0,
                ...payload,
              };
              profiles = [...profiles, created];
              return created;
            },
            updateGovernanceProfile: async (profileId, payload) => {
              calls.updateGovernanceProfile.push({ profileId, payload });
              profiles = profiles.map(p =>
                p.profile_id === profileId ? { ...p, ...payload, revision: (p.revision || 1) + 1 } : p
              );
              const updated = profiles.find(p => p.profile_id === profileId);
              return {
                profile: updated,
                pinned_workspace_count: 0,
                synced_workspaces: [{ workspace_id: 'WS-1', status: 'SYNCED', detail: null }],
              };
            },
            toggleGovernanceProfile: async (profileId, payload) => {
              calls.toggleGovernanceProfile.push({ profileId, payload });
              profiles = profiles.map(p =>
                p.profile_id === profileId ? { ...p, enabled: Boolean(payload.enabled), revision: p.revision + 1 } : p
              );
              const updated = profiles.find(p => p.profile_id === profileId);
              return {
                profile: updated,
                pinned_workspace_count: 0,
                synced_workspaces: [{ workspace_id: 'WS-1', status: 'SYNCED', detail: null }],
              };
            },
            deleteGovernanceProfile: async profileId => {
              calls.deleteGovernanceProfile.push(profileId);
              const err = new Error('Conflict: bound workspaces exist');
              err.status = 409;
              err.body = {
                bound_workspaces: [{ workspace_id: 'WS-1', workspace_name: 'Primary App' }],
              };
              throw err;
            },
            previewEffectiveGovernance: async payload => {
              calls.previewEffectiveGovernance.push(payload);
              const n = Array.isArray(payload?.bindings) ? payload.bindings.length : 0;
              const hasExtra = (payload?.bindings || []).some(
                b => Array.isArray(b.extra_charter_rules) && b.extra_charter_rules.length > 0
              );
              return {
                total_anchor_budget: n > 0 ? 1920 : 1600,
                t0_char_count: hasExtra ? 168 : 112,
                t0_budget_max: 280,
                effective_policy: {
                  compiled_hash: 'deadbeefcafebabe',
                  t0_compiled_anchor: `[T0 Policy (rev=2 · core-engineering)]\nMust: 禁止静默绕过安全边界${hasExtra ? '\nExtra: must pass' : ''}`,
                  guard_rules: [],
                },
              };
            },
            getWorkspaceGovernance: async wsId => {
              calls.getWorkspaceGovernance.push(wsId);
              if (wsGovMap.has(wsId)) return wsGovMap.get(wsId);
              return {
                workspace_id: wsId,
                governance_policy_revision: 3,
                bindings: [
                  {
                    profile_id: 'gov-core-engineering',
                    profile_slug: 'core-engineering',
                    profile_name: '核心工程通用规程',
                    profile_enabled: true,
                    version_mode: 'PINNED_REVISION',
                    pinned_revision: 1,
                    latest_revision: 2,
                    effective_revision: 1,
                    update_available: true,
                    enabled: true,
                    disabled_guard_rule_ids: [],
                    extra_charter_rules: ['keep audit clean'],
                    available_guard_rules: [
                      {
                        rule_id: 'core-lint',
                        name: 'Core Hygiene Guard',
                        enforcement: 'REQUIRED',
                        auto_run: true,
                      },
                    ],
                    sort_order: 1,
                  },
                ],
                effective_policy: {
                  compiled_hash: '0123456789abcdef',
                  t0_compiled_anchor: '[T0 Policy (rev=1 · core-engineering)]\nMust: 禁止静默绕过安全边界',
                  guard_rules: [
                    { rule_id: 'core-lint', enforcement: 'REQUIRED' },
                  ],
                },
                latest_guard_runs: [
                  {
                    rule_id: 'core-lint',
                    rule_name: 'Core Hygiene Guard',
                    enforcement: 'REQUIRED',
                    status: 'PASSED',
                    exit_code: 0,
                    duration_ms: 42,
                    matched_files: ['src/lib.rs'],
                    output_tail_redacted: 'ok',
                  },
                ],
              };
            },
            putWorkspaceGovernanceBindings: async (wsId, payload) => {
              calls.putWorkspaceGovernanceBindings.push({ wsId, payload });
              const nextGov = {
                workspace_id: wsId,
                governance_policy_revision: 4,
                bindings: payload.bindings || [],
                effective_policy: {
                  compiled_hash: 'feedface12345678',
                  t0_compiled_anchor: '[T0 Policy (rev=2 · core-engineering)]',
                  guard_rules: [],
                },
                latest_guard_runs: [],
              };
              wsGovMap.set(wsId, nextGov);
              return {
                governance: nextGov,
                sync_result: payload.sync_if_online
                  ? { workspace_id: wsId, status: 'SYNCED', detail: null }
                  : null,
              };
            },
            runWorkspaceGuards: async (wsId, payload) => {
              calls.runWorkspaceGuards.push({ wsId, payload });
              return {
                guard_runs: [
                  {
                    rule_id: 'fe-node-tests',
                    rule_name: 'Frontend Unit Tests',
                    enforcement: 'REQUIRED',
                    status: 'PASSED',
                    exit_code: 0,
                    duration_ms: 88,
                  },
                ],
              };
            },
            promoteGovernanceLesson: async (profileId, payload) => {
              calls.promoteGovernanceLesson.push({ profileId, payload });
              if (payload.text_rule === 'DUP_RULE') {
                return { duplicate: true, next_revision: 2, affected_workspaces: [] };
              }
              return {
                duplicate: false,
                next_revision: 3,
                pinned_workspace_count: 1,
                affected_workspaces: [
                  { workspace_id: 'WS-1', workspace_name: 'Primary App', will_auto_sync: true },
                  { workspace_id: 'WS-2', workspace_name: 'Pinned App', will_auto_sync: false },
                ],
                synced_workspaces: payload.dry_run
                  ? []
                  : [{ workspace_id: 'WS-1', status: 'SYNCED', detail: null }],
              };
            },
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
  const draftsSource = draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule');
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });

  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__v27Hooks = { state, api, refreshData, syncHash, applyHashRoute, setResourcesSubTab, renderResourcesPage, renderGovernanceProfilesGrid, renderGovEditorGuardRows, openGovernanceProfileModal, buildCwGovBindingsPayload, renderCwGovernanceCard, refreshCwGovernancePreviewNow, resetCreateWorkspaceGovernanceUI, prepareCreateWorkspaceGovernance, openCreateWorkspacePrefill, formatGovHotSyncToast, syncPwGovBindingFromCatalog, openPatchWorkspaceModal, hydratePatchGovernanceState, renderPwGovernanceSection, buildPwGovBindingsPayload, resolveTurnGuardRuns, renderTurnGuardEvidenceHtml, formatMarkdownErrorBlock, computeAcpTurnRenderSig, renderAcpTurnCard, ingestSessionUpdate, ensureSessionBucket, openContextDrawer, renderContextDrawer, renderContextDrawerGovernanceReadOnlyHtml, renderHarvestAuditModal, loadWorkspaceHarvestAudit, openGovPromoteModal, buildGovPromotePayload, openModal, closeModal, requestStopActiveConsoleTurn, submitAcpWorkspaceTurn, getConsoleInputHistoryList, recallActiveAcpTurn, sanitizeGuardAutoFixMeta, sanitizeGuardRunsList, normalizeGuardCwdScope, renderGuardRepoBadgeHtml };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return {
    hooks: sandbox.__v27Hooks,
    domById,
    staticElements,
    toasts,
    calls,
    sandbox,
    createEl,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
  };
}

test('static CSP, API surface, sidebar 5-item layout, and fixed create-workspace modal invariants', async () => {
  // 1. Verify real TaskFlowApiClient methods + HTTP paths/queries
  const apiReqCalls = [];
  const apiSandbox = {
    URLSearchParams,
    encodeURIComponent,
    JSON,
    window: { location: { origin: 'http://127.0.0.1:19080' } },
    localStorage: { getItem: () => '', setItem() {}, removeItem() {} },
    fetch: async (url, opts) => {
      apiReqCalls.push({ url, method: opts?.method || 'GET', body: opts?.body || null });
      return { ok: true, status: 200, json: async () => ({}), text: async () => '{}' };
    },
  };
  vm.createContext(apiSandbox);
  vm.runInContext(
    apiCodeRaw.replace(/^export\s+/gm, '') + '\n;globalThis.__ApiCls = TaskFlowApiClient;',
    apiSandbox,
    { filename: 'api.js' }
  );
  const realClient = new apiSandbox.__ApiCls('/api/v1');
  const expectedMethods = [
    'listGovernanceProfiles',
    'getGovernanceProfile',
    'createGovernanceProfile',
    'updateGovernanceProfile',
    'toggleGovernanceProfile',
    'deleteGovernanceProfile',
    'promoteGovernanceLesson',
    'previewEffectiveGovernance',
    'getWorkspaceGovernance',
    'putWorkspaceGovernanceBindings',
    'runWorkspaceGuards',
  ];
  for (const m of expectedMethods) {
    assert.equal(typeof realClient[m], 'function', `TaskFlowApiClient missing ${m}`);
  }
  await realClient.listGovernanceProfiles({ category: 'CORE', enabled: false, q: ' rust ' });
  await realClient.getGovernanceProfile('gov-core-engineering');
  await realClient.createGovernanceProfile({ slug: 's1', name: 'S1' });
  await realClient.updateGovernanceProfile('gov-s1', { name: 'S1b' });
  await realClient.toggleGovernanceProfile('gov-s1', { enabled: false });
  await realClient.deleteGovernanceProfile('gov-s1');
  await realClient.promoteGovernanceLesson('gov-s1', { dry_run: true });
  await realClient.previewEffectiveGovernance({ bindings: [] });
  await realClient.getWorkspaceGovernance('WS-1');
  await realClient.putWorkspaceGovernanceBindings('WS-1', { bindings: [] });
  await realClient.runWorkspaceGuards('WS-1', {});
  assert.equal(apiReqCalls[0].url, '/api/v1/governance/profiles?category=CORE&enabled=false&q=rust');
  assert.equal(apiReqCalls[5].method, 'DELETE');
  assert.equal(apiReqCalls[9].method, 'PUT');
  assert.equal(apiReqCalls[10].url, '/api/v1/workspaces/WS-1/governance/run-guards');

  // 2. Zero inline on*= handlers in index.html & new v2.7 app.js code
  const inlineHtmlEvents = indexHtmlRaw.match(/\son[a-z]+\s*=/gi) || [];
  assert.deepEqual(inlineHtmlEvents, [], 'index.html must contain zero inline on*= event attributes');
  const v27Start = appCodeRaw.indexOf('function callGovApi');
  assert.ok(v27Start > 0);
  const v27Section = appCodeRaw.slice(v27Start);
  assert.equal(/\bon(?:click|change|input|submit)\s*=/i.test(v27Section), false);

  // 3. Left sidebar keeps exactly 5 nav tabs
  const navTabs = [...indexHtmlRaw.matchAll(/<button\s+data-tab="([^"]+)"/g)].map(m => m[1]);
  assert.deepEqual(navTabs, ['overview', 'drafts', 'workspaces', 'topology', 'resources']);

  // 4. Create-workspace fixed shell, mount position, Promote modal z-59 & gpm-modal-body
  const formMatch = /<form\b[^>]*id="new-workspace-form"[^>]*>/.exec(indexHtmlRaw);
  assert.ok(formMatch && formMatch[0].includes('cw-modal-shell'));
  const cwBodyPos = indexHtmlRaw.indexOf('id="cw-modal-body"');
  const cwGovPos = indexHtmlRaw.indexOf('id="cw-governance-card"');
  const cwAdvPos = indexHtmlRaw.indexOf('id="cw-adv-body"');
  assert.ok(cwBodyPos > 0 && cwGovPos > cwBodyPos && cwGovPos < cwAdvPos, '#cw-governance-card must sit on main canvas inside #cw-modal-body before advanced fold');
  assert.ok(indexHtmlRaw.includes('0 / 280 字符'));
  assert.ok(/id="gov-promote-modal"[^>]*z-\[59\]/.test(indexHtmlRaw), '#gov-promote-modal must use z-[59]');
  assert.ok(indexHtmlRaw.includes('id="gpm-modal-body"'));
  assert.ok(indexHtmlRaw.includes('<option value="DATA_REPO"'));

  // 5. Escape dismisses gov-promote-modal & gov-profile-modal above context-refresh-wizard-modal & patch-workspace-modal
  const { hooks: escHooks, domById: escDom, dispatchDocEvent: escDoc } = createGovernanceHarness();
  escHooks.openModal('patch-workspace-modal');
  escHooks.openModal('context-refresh-wizard-modal');
  escHooks.openModal('gov-profile-modal');
  escHooks.openModal('gov-promote-modal');
  await escDoc({ type: 'keydown', key: 'Escape' });
  assert.equal(escDom.get('gov-promote-modal').classList.contains('hidden'), true);
  assert.equal(escDom.get('gov-profile-modal').classList.contains('hidden'), false);
  await escDoc({ type: 'keydown', key: 'Escape' });
  assert.equal(escDom.get('gov-profile-modal').classList.contains('hidden'), true);
  assert.equal(escDom.get('context-refresh-wizard-modal').classList.contains('hidden'), false);
  await escDoc({ type: 'keydown', key: 'Escape' });
  assert.equal(escDom.get('context-refresh-wizard-modal').classList.contains('hidden'), true);
  assert.equal(escDom.get('patch-workspace-modal').classList.contains('hidden'), false);
});

test('Scene 1: 工程规程库 sub-tab routing, filtering, CRUD modal, toggle & 409 delete conflict', async () => {
  const { hooks, domById, staticElements, calls, toasts, sandbox } = createGovernanceHarness({
    getResources: async () => [{ resource_id: 'R-1', owner_group: 'default', name: 'Repo', kind: 'GIT_REPO', tags: [] }],
    getCredentials: async () => [{ credential_id: 'C-1', name: 'Tok', kind: 'HTTP_TOKEN', masked_preview: '***' }],
  });
  await hooks.refreshData();

  assert.equal(domById.get('nav-resources-count').textContent, '4', '#nav-resources-count must sum resources + credentials + governanceProfiles');

  // Switch via setResourcesSubTab & verify #/resources/governance routing
  hooks.state.activeTab = 'resources';
  hooks.setResourcesSubTab('governance');
  assert.equal(domById.get('res-stat-governance').textContent, '2');
  assert.equal(domById.get('res-subtab-governance').classList.contains('active'), true);
  assert.equal(domById.get('res-subview-governance').classList.contains('hidden'), false);
  assert.equal(domById.get('res-toolbar-filter-governance').classList.contains('hidden'), false);
  assert.equal(domById.get('res-subview-assets').classList.contains('hidden'), true);
  const grid = domById.get('gov-profiles-grid');
  assert.ok(grid.innerHTML.includes('核心工程通用规程') && grid.innerHTML.includes('前端 Web 规范'));

  // Hash restore to #/resources/governance
  hooks.setResourcesSubTab('assets');
  sandbox.location.hash = '#/resources/governance';
  await hooks.applyHashRoute();
  assert.equal(hooks.state.activeTab, 'resources');
  assert.equal(hooks.state.resourcesSubTab, 'governance');

  // Category pill + search filter + reset
  const corePill = staticElements.find(el => el.classList.contains('gov-cat-pill') && el.dataset.govCat === 'CORE');
  assert.ok(corePill);
  await corePill.click();
  assert.equal(grid.innerHTML.includes('核心工程通用规程'), true);
  assert.equal(grid.innerHTML.includes('前端 Web 规范'), false);

  const qInp = domById.get('gov-filter-q');
  qInp.value = 'not-found-xyz';
  await qInp.dispatchEvent({ type: 'input', target: qInp });
  assert.ok(grid.innerHTML.includes('当前筛选条件下暂无工程规程'));
  await domById.get('gov-filter-reset').click();
  assert.equal(grid.innerHTML.includes('前端 Web 规范'), true);

  // Create modal via #open-create-governance-btn + dynamic Guard row + submit
  domById.get('gp-modal-body').scrollTop = 180;
  await domById.get('open-create-governance-btn').click();
  assert.equal(domById.get('gov-profile-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('gp-modal-body').scrollTop, 0);
  assert.equal(domById.get('gp-slug').disabled, false);

  domById.get('gp-slug').value = 'rust-workspace';
  domById.get('gp-name').value = 'Rust 工程规范';
  domById.get('gp-charter-rules').value = '禁止 unwrap()\n提交前通过 clippy';
  domById.get('gp-preflight').value = 'cargo test';
  domById.get('gp-playbook').value = '# Rust Playbook';
  const hotMsg = hooks.formatGovHotSyncToast('测试同步', {
    pinned_workspace_count: 1,
    synced_workspaces: [
      { workspace_id: 'WS-A', status: 'SYNCED' },
      { workspace_id: 'WS-B', status: 'PENDING_OFFLINE' },
      { workspace_id: 'WS-C', status: 'FAILED' },
    ],
  });
  assert.equal(hotMsg.isError, true);
  assert.ok(hotMsg.text.includes('已热同步 1') && hotMsg.text.includes('离线待同步 1') && hotMsg.text.includes('同步失败 1') && hotMsg.text.includes('锁定版本跳过 1'));

  await domById.get('gp-add-guard-btn').click();
  assert.equal(hooks.state.govEditorState.guards.length, 1);
  const cmdInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="command"]');
  const timeoutInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="timeout_secs"]');
  const repoSelInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="repo_selector"]');
  const platInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="platforms"]');
  const reqToolsInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="required_tools"]');
  assert.ok(cmdInp && timeoutInp && repoSelInp && platInp && reqToolsInp);
  cmdInp.value = 'cargo test --lib';
  await domById.get('gp-guards-list').dispatchEvent({ type: 'input', target: cmdInp });
  timeoutInp.value = '999';
  await domById.get('gp-guards-list').dispatchEvent({ type: 'change', target: timeoutInp });
  assert.equal(timeoutInp.value, '600');
  repoSelInp.value = ' api ';
  await domById.get('gp-guards-list').dispatchEvent({ type: 'input', target: repoSelInp });
  platInp.value = 'linux,macos';
  await domById.get('gp-guards-list').dispatchEvent({ type: 'input', target: platInp });
  reqToolsInp.value = 'go, node';
  await domById.get('gp-guards-list').dispatchEvent({ type: 'input', target: reqToolsInp });

  await domById.get('gov-profile-form').dispatchEvent({ type: 'submit', target: domById.get('gov-profile-form') });
  assert.equal(calls.createGovernanceProfile.length, 1);
  assert.equal(calls.createGovernanceProfile[0].slug, 'rust-workspace');
  assert.deepEqual(plain(calls.createGovernanceProfile[0].spec.charter_rules), ['禁止 unwrap()', '提交前通过 clippy']);
  assert.equal(calls.createGovernanceProfile[0].spec.guard_rules[0].command, 'cargo test --lib');
  assert.equal(calls.createGovernanceProfile[0].spec.guard_rules[0].cwd_scope, 'DATA_REPO');
  assert.equal(calls.createGovernanceProfile[0].spec.guard_rules[0].timeout_secs, 600);
  assert.equal(calls.createGovernanceProfile[0].spec.guard_rules[0].repo_selector, 'api');
  assert.deepEqual(plain(calls.createGovernanceProfile[0].spec.guard_rules[0].platforms), ['linux', 'macos']);
  assert.deepEqual(plain(calls.createGovernanceProfile[0].spec.guard_rules[0].required_tools), ['go', 'node']);
  assert.equal(domById.get('gov-profile-modal').classList.contains('hidden'), true);

  // Edit existing profile + toggle + confirm-gated 409 delete conflict & BUILTIN_PROFILE_PROTECTED
  const editBtn = grid.querySelector('[data-gov-edit="gov-core-engineering"]');
  assert.ok(editBtn);
  await grid.dispatchEvent({ type: 'click', target: editBtn });
  assert.equal(calls.getGovernanceProfile[0], 'gov-core-engineering');
  const editReqToolsInp = domById.get('gp-guards-list').querySelector('[data-gp-g-field="required_tools"]');
  assert.equal(editReqToolsInp?.value, 'node,go');
  assert.equal(domById.get('gp-slug').disabled, true);
  assert.ok(domById.get('gp-bound-ws-list').innerHTML.includes('Primary App'));
  assert.ok(domById.get('gp-revisions-list').innerHTML.includes('初始化内置模板'));

  await domById.get('gp-delete-btn').click();
  assert.equal(calls.deleteGovernanceProfile.length, 0, 'delete must require confirmation modal first');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  await domById.get('confirm-modal-ok').click();
  assert.equal(calls.deleteGovernanceProfile[0], 'gov-core-engineering');
  assert.equal(domById.get('gp-delete-conflict-box').classList.contains('hidden'), false);
  assert.ok(domById.get('gp-delete-conflict-box').innerHTML.includes('409 Conflict'));
  assert.equal(domById.get('gov-profile-modal').classList.contains('hidden'), false);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('Primary App')));

  await domById.get('gp-toggle-enable-btn').click();
  assert.equal(calls.toggleGovernanceProfile.length, 1);
  assert.equal(calls.toggleGovernanceProfile[0].payload.enabled, false);
});

test('Scene 1b: BUILTIN_PROFILE_PROTECTED delete protection & strict review_policy preservation', async () => {
  const { hooks, domById, calls, toasts } = createGovernanceHarness({
    getGovernanceProfile: async id => ({
      profile: {
        profile_id: id,
        slug: 'core-engineering',
        name: '核心工程通用规程',
        category: 'CORE',
        owner_group: 'default',
        tags: [],
        description: '',
        enabled: true,
        is_builtin: true,
        revision: 2,
        spec: {
          charter_rules: ['keep safe'],
          preflight_checklist: [],
          review_policy: {
            blocking_severities: ['P0', 'P1', 'P2'],
            p2_as_info: false,
            allow_lgtm: false,
            max_fix_rounds: 2,
            recheck_scope_freeze: true,
          },
          guard_rules: [],
          playbook_markdown: '',
        },
      },
      bound_workspaces: [],
      revisions: [],
    }),
    deleteGovernanceProfile: async profileId => {
      calls.deleteGovernanceProfile.push(profileId);
      const err = new Error('Builtin profile cannot be deleted');
      err.status = 409;
      err.body = { code: 'BUILTIN_PROFILE_PROTECTED', error: '内置模板受系统保护，仅可编辑或停用' };
      throw err;
    },
  });
  await hooks.refreshData();
  await hooks.openGovernanceProfileModal('gov-core-engineering');
  await domById.get('gp-delete-btn').click();
  await domById.get('confirm-modal-ok').click();
  assert.ok(domById.get('gp-delete-conflict-box').innerHTML.includes('内置模板受保护'));
  assert.ok(toasts.some(t => t.isError && t.msg.includes('内置模板受系统保护')));

  await domById.get('gov-profile-form').dispatchEvent({ type: 'submit', target: domById.get('gov-profile-form') });
  assert.deepEqual(
    plain(calls.updateGovernanceProfile[0].payload.spec.review_policy.blocking_severities),
    ['P0', 'P1', 'P2'],
    'existing blocking_severities must be preserved rather than reset to [P0, P1]'
  );
  assert.equal(calls.updateGovernanceProfile[0].payload.spec.review_policy.max_fix_rounds, 2);
});

test('Scene 2: Create Workspace modal scrollTop reset, governance binding, live [T0 Policy] preview & submit', async () => {
  const { hooks, domById, calls } = createGovernanceHarness();
  await hooks.refreshData();

  domById.get('cw-modal-body').scrollTop = 320;
  await domById.get('open-create-workspace-btn').click();
  await hooks.refreshCwGovernancePreviewNow();
  assert.equal(domById.get('cw-modal-body').scrollTop, 0, '#cw-modal-body.scrollTop must reset to 0 on open');

  // Opt-out default pre-selects enabled gov-core-engineering with expanded 1920 preview.
  assert.equal(hooks.state.cwGovBindings.length, 1);
  assert.equal(hooks.state.cwGovBindings[0].profile_id, 'gov-core-engineering');
  assert.equal(domById.get('cw-gov-extra-charter').disabled, false);
  assert.ok(domById.get('cw-gov-budget-pill').textContent.includes('1920'));
  assert.ok(domById.get('cw-gov-preview-box').textContent.includes('[T0 Policy'));

  // Explicit opt-out unchecks gov-core-engineering and restores 1600 baseline UI.
  const cwList = domById.get('cw-gov-profiles-list');
  const chkOptOut = cwList.querySelector('[data-cw-gov-check="gov-core-engineering"]');
  assert.ok(chkOptOut);
  assert.equal(chkOptOut.checked, true);
  chkOptOut.checked = false;
  await cwList.dispatchEvent({ type: 'change', target: chkOptOut });
  assert.equal(hooks.state.cwGovUserTouched, true);
  assert.equal(hooks.state.cwGovBindings.length, 0);
  assert.equal(domById.get('cw-gov-budget-pill').textContent, '未挂载 · 1600 字基线');
  assert.equal(domById.get('cw-gov-char-stats').textContent, '0 / 280 字符');
  assert.equal(domById.get('cw-gov-extra-charter').disabled, true, '#cw-gov-extra-charter must be disabled when 0 profiles bound');

  // Re-check gov-core-engineering, switch to PINNED_REVISION, add extra rule & submit.
  const chk = cwList.querySelector('[data-cw-gov-check="gov-core-engineering"]');
  assert.ok(chk);
  chk.checked = true;
  await cwList.dispatchEvent({ type: 'change', target: chk });
  assert.equal(domById.get('cw-gov-extra-charter').disabled, false);

  const modeSel = cwList.querySelector('[data-cw-gov-mode="gov-core-engineering"]');
  assert.ok(modeSel);
  modeSel.value = 'PINNED_REVISION';
  await cwList.dispatchEvent({ type: 'change', target: modeSel });

  domById.get('cw-gov-extra-charter').value = 'must pass';
  await hooks.refreshCwGovernancePreviewNow();

  assert.ok(calls.previewEffectiveGovernance.length >= 3);
  const lastPreview = calls.previewEffectiveGovernance.at(-1);
  assert.equal(lastPreview.bindings[0].version_mode, 'PINNED_REVISION');
  assert.equal(lastPreview.bindings[0].pinned_revision, 2);
  assert.equal(lastPreview.bindings[0].sort_order, 1, 'create-workspace sort_order must be 1-based');
  assert.deepEqual(plain(lastPreview.bindings[0].extra_charter_rules), ['must pass']);
  assert.ok(domById.get('cw-gov-budget-pill').textContent.includes('1920'));
  assert.ok(domById.get('cw-gov-char-stats').textContent.includes('/ 280 字符'));
  assert.ok(domById.get('cw-gov-preview-box').textContent.includes('[T0 Policy'));

  domById.get('cw-name').value = 'Governance Test WS';
  domById.get('cw-goal').value = 'Verify governance bindings on create';
  await domById.get('new-workspace-form').dispatchEvent({ type: 'submit', target: domById.get('new-workspace-form') });

  assert.equal(calls.createWorkspace.length, 1);
  assert.equal(calls.createWorkspace[0].governance_bindings.length, 1);
  assert.equal(calls.createWorkspace[0].governance_bindings[0].profile_id, 'gov-core-engineering');
  assert.equal(calls.createWorkspace[0].governance_bindings[0].version_mode, 'PINNED_REVISION');
  assert.equal(hooks.state.cwGovBindings.length, 0, 'submit must reset create workspace governance bindings');
  assert.equal(domById.get('cw-gov-extra-charter').disabled, true);
});

test('Scene 2b: resetCreateWorkspaceGovernanceUI on prefill/close and stale preview race cancellation', async () => {
  let resolveSlow;
  const slowPromise = new Promise(r => {
    resolveSlow = r;
  });
  let previewCalls = 0;
  const { hooks, domById } = createGovernanceHarness({
    previewEffectiveGovernance: () => {
      previewCalls += 1;
      if (previewCalls === 2) return slowPromise;
      return Promise.resolve({
        total_anchor_budget: 1920,
        t0_char_count: 90,
        t0_budget_max: 280,
        effective_policy: { compiled_hash: 'aa', t0_compiled_anchor: 'fresh anchor', guard_rules: [] },
      });
    },
  });
  await hooks.refreshData();
  await hooks.openCreateWorkspacePrefill({ name: 'Pre', goal: 'Test' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(hooks.state.cwGovBindings.length, 1, 'prefill must also apply default gov-core-engineering opt-out binding');

  const cwList = domById.get('cw-gov-profiles-list');
  const chkOptOut = cwList.querySelector('[data-cw-gov-check="gov-core-engineering"]');
  chkOptOut.checked = false;
  await cwList.dispatchEvent({ type: 'change', target: chkOptOut });
  assert.equal(hooks.state.cwGovBindings.length, 0);

  const chk = cwList.querySelector('[data-cw-gov-check="gov-core-engineering"]');
  chk.checked = true;
  const slowTrigger = cwList.dispatchEvent({ type: 'change', target: chk });

  hooks.resetCreateWorkspaceGovernanceUI();
  assert.equal(hooks.state.cwGovBindings.length, 0);
  assert.equal(hooks.state.cwGovUserTouched, false);
  assert.equal(domById.get('cw-gov-extra-charter').disabled, true);
  assert.equal(domById.get('cw-gov-char-stats').textContent, '0 / 280 字符');

  resolveSlow({
    total_anchor_budget: 1920,
    t0_char_count: 250,
    t0_budget_max: 280,
    effective_policy: { compiled_hash: 'stale', t0_compiled_anchor: 'STALE_PREVIEW_SHOULD_IGNORE', guard_rules: [] },
  });
  await slowTrigger;
  assert.equal(domById.get('cw-gov-preview-box').textContent.includes('STALE_PREVIEW_SHOULD_IGNORE'), false);

  chk.checked = true;
  await cwList.dispatchEvent({ type: 'change', target: chk });
  assert.equal(domById.get('cw-gov-preview-box').textContent, 'fresh anchor');
  hooks.closeModal('create-workspace-modal');
  assert.equal(hooks.state.cwGovBindings.length, 0);
});

test('Scene 3: Edit Workspace modal hydrates PINNED update banner, guard exemption & extra charter PUT', async () => {
  const wsList = [
    {
      workspace_id: 'WS-1',
      name: 'Primary App',
      work_dir: 'WS-1',
      owner_group: 'default',
      common_goal: 'Ship safely',
      priority: 'P1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      affinity_tags: [],
      routing_keywords: [],
      context_manifest: { metadata_version: 1, features: [], tier2_index_files: [], tier3_archive_files: [], locked_paths: [] },
      process_data_store: { enabled: false },
    },
  ];
  const { hooks, domById, calls } = createGovernanceHarness({
    getWorkspaces: async () => wsList,
  });
  await hooks.refreshData();

  hooks.openPatchWorkspaceModal('WS-1');
  await new Promise(r => setTimeout(r, 10));

  assert.equal(calls.getWorkspaceGovernance[0], 'WS-1');
  assert.equal(domById.get('pw-gov-rev-badge').textContent, 'policy_rev=3');
  const pwList = domById.get('pw-gov-bindings-list');
  assert.ok(pwList.innerHTML.includes('新版 rev.2 可用'));

  // Upgrade pinned revision, toggle case-insensitive exemption, mount frontend-web, reorder, update extra charter
  const upgBtn = pwList.querySelector('[data-pw-gov-upgrade="0"]');
  await pwList.dispatchEvent({ type: 'click', target: upgBtn });
  assert.equal(hooks.state.pwGovBindings[0].pinned_revision, 2);
  assert.equal(hooks.state.pwGovBindings[0].available_guard_rules[0].command, undefined);
  assert.equal(hooks.state.pwGovBindings[0].available_guard_rules[0].rule_id, 'core-lint');

  hooks.state.pwGovBindings[0].disabled_guard_rule_ids = ['Core-Lint'];
  const disChk = pwList.querySelector('[data-pw-gov-disable-rule="0"]');
  disChk.checked = false;
  await pwList.dispatchEvent({ type: 'change', target: disChk });
  assert.deepEqual(plain(hooks.state.pwGovBindings[0].disabled_guard_rule_ids), [], 'unchecking must be case-insensitive');
  disChk.checked = true;
  await pwList.dispatchEvent({ type: 'change', target: disChk });
  assert.deepEqual(plain(hooks.state.pwGovBindings[0].disabled_guard_rule_ids), ['core-lint']);

  const extraTa = pwList.querySelector('[data-pw-gov-extra="0"]');
  extraTa.value = 'line a\nline b';
  await pwList.dispatchEvent({ type: 'input', target: extraTa });

  const addSel = domById.get('pw-gov-add-select');
  addSel.value = 'gov-frontend-web';
  await domById.get('pw-gov-add-btn').click();
  assert.equal(hooks.state.pwGovBindings.length, 2);

  // Move second row up -> puts gov-frontend-web at index 0
  const moveUpBtn = pwList.querySelector('[data-pw-gov-move-up="1"]');
  assert.ok(moveUpBtn);
  await pwList.dispatchEvent({ type: 'click', target: moveUpBtn });
  assert.equal(hooks.state.pwGovBindings[0].profile_id, 'gov-frontend-web');
  assert.equal(hooks.state.pwGovBindings[1].profile_id, 'gov-core-engineering');

  await domById.get('patch-workspace-form').dispatchEvent({ type: 'submit', target: domById.get('patch-workspace-form') });
  assert.equal(calls.patchWorkspace.length, 1);
  assert.equal(calls.putWorkspaceGovernanceBindings.length, 1);
  const putBindings = calls.putWorkspaceGovernanceBindings[0].payload.bindings;
  assert.equal(putBindings.length, 2);
  assert.equal(putBindings[0].profile_id, 'gov-frontend-web');
  assert.equal(putBindings[0].sort_order, 1);
  assert.equal(putBindings[1].profile_id, 'gov-core-engineering');
  assert.equal(putBindings[1].sort_order, 2);
  assert.equal(putBindings[1].pinned_revision, 2);
  assert.deepEqual(plain(putBindings[1].disabled_guard_rule_ids), ['core-lint']);
  assert.deepEqual(plain(putBindings[1].extra_charter_rules), ['line a', 'line b']);
});

test('Scene 3b: Fail-closed Patch hydration & partial PUT failure inline #pw-gov-sync-status error', async () => {
  const wsList = [
    {
      workspace_id: 'WS-1',
      name: 'Primary App',
      work_dir: 'WS-1',
      owner_group: 'default',
      common_goal: 'Ship safely',
      priority: 'P1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      affinity_tags: [],
      routing_keywords: [],
      context_manifest: { metadata_version: 1, features: [], tier2_index_files: [], tier3_archive_files: [], locked_paths: [] },
      process_data_store: { enabled: false },
    },
  ];
  const failLoad = createGovernanceHarness({
    getWorkspaces: async () => wsList,
    getWorkspaceGovernance: async () => {
      throw new Error('503 backend unavailable');
    },
  });
  await failLoad.hooks.refreshData();
  failLoad.hooks.openPatchWorkspaceModal('WS-1');
  await new Promise(r => setTimeout(r, 10));
  assert.ok(failLoad.hooks.state.pwGovLoadError);
  assert.equal(failLoad.domById.get('pw-gov-add-select').disabled, true);
  assert.equal(failLoad.domById.get('pw-gov-add-btn').disabled, true);
  await failLoad.domById.get('patch-workspace-form').dispatchEvent({ type: 'submit', target: failLoad.domById.get('patch-workspace-form') });
  assert.equal(failLoad.calls.patchWorkspace.length, 1);
  assert.equal(failLoad.calls.putWorkspaceGovernanceBindings.length, 0, 'must NOT overwrite bindings when governance load failed');

  const partialFail = createGovernanceHarness({
    getWorkspaces: async () => wsList,
    putWorkspaceGovernanceBindings: async () => {
      throw new Error('PUT bindings failed');
    },
  });
  await partialFail.hooks.refreshData();
  partialFail.hooks.openPatchWorkspaceModal('WS-1');
  await new Promise(r => setTimeout(r, 10));
  const addSel = partialFail.domById.get('pw-gov-add-select');
  addSel.value = 'gov-frontend-web';
  await partialFail.domById.get('pw-gov-add-btn').click();
  await partialFail.domById.get('patch-workspace-form').dispatchEvent({ type: 'submit', target: partialFail.domById.get('patch-workspace-form') });
  assert.equal(partialFail.calls.patchWorkspace.length, 1);
  assert.equal(partialFail.domById.get('patch-workspace-modal').classList.contains('hidden'), false);
  const statusEl = partialFail.domById.get('pw-gov-sync-status');
  assert.equal(statusEl.classList.contains('hidden'), false);
  assert.ok(statusEl.textContent.includes('PUT bindings failed'));
});

test('Scene 4: Console turn guard evidence badge/sig/accordion + strictly read-only context drawer', async () => {
  const { hooks, domById, createEl, dispatchDocEvent } = createGovernanceHarness();
  const wsId = 'WS-1';
  hooks.state.workspaces = [{ workspace_id: wsId, name: 'WS-1', work_dir: wsId, retention_policy: { mode: 'CONTEXT_ONLY' } }];
  hooks.state.liveConsole.wsId = wsId;
  hooks.state.liveConsole.sessionKey = 'main';
  hooks.state.liveConsole.detail = { items: [] };
  hooks.state.wsGovernanceById[wsId] = await hooks.api.getWorkspaceGovernance(wsId);

  const failedRuns = [
    {
      rule_id: 'fe-tests',
      rule_name: 'Frontend Suite',
      enforcement: 'REQUIRED',
      status: 'FAILED',
      exit_code: 1,
      duration_ms: 150,
      matched_files: ['frontend/src/app.js'],
      output_tail_redacted: 'AssertionError [TOKEN=***REDACTED***]',
    },
  ];
  const turn = {
    turnIndex: 1,
    itemId: 'ITM-1',
    completed: true,
    userPrompt: 'Run fix',
    assistantText: 'Done',
    thoughtText: '',
    blocks: [],
    guardRuns: failedRuns,
  };

  const sigClosed = hooks.computeAcpTurnRenderSig(turn, hooks.state.liveConsole, hooks.state.workspaces[0], {});
  const htmlClosed = hooks.renderAcpTurnCard(turn);
  assert.ok(htmlClosed.includes('门禁拦截 1 项 REQUIRED 失败'));
  assert.ok(htmlClosed.includes('***REDACTED***'));
  assert.equal(htmlClosed.includes('<details data-turn-guards="1" open'), false);

  hooks.state.liveConsole._openTurnGuards[1] = true;
  const sigOpen = hooks.computeAcpTurnRenderSig(turn, hooks.state.liveConsole, hooks.state.workspaces[0], {});
  assert.notEqual(sigOpen, sigClosed, 'computeAcpTurnRenderSig must reflect _openTurnGuards state');
  const htmlOpen = hooks.renderAcpTurnCard(turn);
  assert.ok(htmlOpen.includes('data-turn-guards="1" open'));

  // Session switch resets _openTurnGuards
  const switchBtn = createEl('button');
  switchBtn.setAttribute('data-action', 'wc-switch-running-session');
  switchBtn.dataset.action = 'wc-switch-running-session';
  switchBtn.dataset.session = 'review';
  await dispatchDocEvent({ type: 'click', target: switchBtn });
  assert.deepEqual(plain(hooks.state.liveConsole._openTurnGuards), {});

  // Read-only Context Drawer check: zero interactive controls in #ctx-drawer-governance-section
  await hooks.openContextDrawer(wsId);
  const drawerBody = domById.get('ctx-drawer-body');
  assert.ok(drawerBody.innerHTML.includes('id="ctx-drawer-governance-section"'));
  const govSec = drawerBody.querySelector('#ctx-drawer-governance-section');
  assert.ok(govSec);
  assert.ok(drawerBody.innerHTML.includes('policy_rev=3'));
  assert.ok(drawerBody.innerHTML.includes('[T0 Policy'));
  const secSliceStart = drawerBody.innerHTML.indexOf('id="ctx-drawer-governance-section"');
  const nextSectionIdx = drawerBody.innerHTML.indexOf('保留策略与清理概况', secSliceStart);
  const govSecHtml = drawerBody.innerHTML.slice(secSliceStart, nextSectionIdx > secSliceStart ? nextSectionIdx : undefined);
  assert.equal(/<(button|input|select|textarea)\b/i.test(govSecHtml), false, 'Context Drawer governance section must contain ZERO interactive controls');

  // Multi-turn & cross-session guard_runs isolation + SKIPPED_UNSUPPORTED_PLATFORM + empty-body guard card
  const turn2NoGuards = {
    turnIndex: 2,
    itemId: 'ITM-1',
    completed: true,
    userPrompt: 'Turn 2',
    assistantText: 'OK',
    thoughtText: '',
    blocks: [],
  };
  hooks.state.liveConsole.sessionKey = 'main';
  hooks.state.liveConsole.detail = {
    items: [
      {
        item_id: 'ITM-1',
        structured_outcome: { turn_count: 1, session_key: 'main', guard_runs: failedRuns },
      },
    ],
  };
  const resolvedT2 = hooks.resolveTurnGuardRuns(hooks.state.liveConsole, turn2NoGuards, { turns: { 1: turn, 2: turn2NoGuards } }, [1, 2]);
  assert.deepEqual(plain(resolvedT2), [], 'Turn 2 must NOT inherit Turn 1 item or unscoped latest_guard_runs');

  const skipAndGuardOnlyTurn = {
    turnIndex: 3,
    completed: true,
    userPrompt: 'Check platform skip',
    assistantText: '',
    thoughtText: '',
    blocks: [],
    guardRuns: [
      {
        rule_id: 'mac-check',
        rule_name: 'macOS Check',
        enforcement: 'REQUIRED',
        status: 'SKIPPED_UNSUPPORTED_PLATFORM',
        duration_ms: 1,
      },
    ],
  };
  const skipHtml = hooks.renderAcpTurnCard(skipAndGuardOnlyTurn);
  assert.ok(skipHtml.includes('门禁 0 项命中（1 项跳过）'));
  assert.ok(skipHtml.includes('mac-check'));
});

test('Scene 5: Harvest Audit run-guards card rendering & Promote Lesson dry_run/invalidation/refresh', async () => {
  const wsList = [
    {
      workspace_id: 'WS-1',
      name: 'Primary App',
      work_dir: 'WS-1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      process_data_store: { enabled: false },
    },
  ];
  const { hooks, domById, calls, dispatchDocEvent } = createGovernanceHarness({
    getWorkspaces: async () => wsList,
  });
  await hooks.refreshData();
  hooks.openModal('harvest-audit-modal');
  hooks.state.wsHarvestAuditModalWsId = 'WS-1';
  hooks.state.wsHarvestAuditById['WS-1'] = await hooks.api.getWorkspaceHarvestAudit('WS-1');

  hooks.renderHarvestAuditModal('WS-1');
  const auditBody = domById.get('harvest-audit-modal-body');
  const runGuardsBtn = auditBody.querySelector('[data-harvest-action="run-guards"]');
  assert.ok(runGuardsBtn);

  await dispatchDocEvent({ type: 'click', target: runGuardsBtn });
  assert.equal(calls.runWorkspaceGuards.length, 1);
  assert.equal(calls.runWorkspaceGuards[0].wsId, 'WS-1');
  assert.ok(hooks.state.wsManualGuardRunsByWs['WS-1']?.guard_runs?.length);
  assert.ok(auditBody.innerHTML.includes('fe-node-tests') && auditBody.innerHTML.includes('PASSED'), 'manual run-guards card must appear in harvest-audit-modal');

  // Open promote modal from console Manage menu item #wc-act-promote-lesson
  hooks.state.liveConsole.wsId = 'WS-1';
  await domById.get('wc-act-promote-lesson').click();
  assert.equal(domById.get('gov-promote-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('gpm-apply-btn').disabled, true, 'Apply button must stay disabled before dry_run');

  // Direct submit without dry_run must be blocked
  domById.get('gpm-text-rule').value = '始终归零 scrollTop';
  await domById.get('gov-promote-form').dispatchEvent({ type: 'submit', target: domById.get('gov-promote-form') });
  assert.equal(calls.promoteGovernanceLesson.length, 0);

  // Duplicate rule dry_run keeps apply disabled
  domById.get('gpm-text-rule').value = 'DUP_RULE';
  await domById.get('gpm-preview-btn').click();
  assert.equal(calls.promoteGovernanceLesson.at(-1).payload.dry_run, true);
  assert.equal(domById.get('gpm-apply-btn').disabled, true);
  assert.ok(domById.get('gpm-preview-result').innerHTML.includes('检测到重复条款'));

  // Valid guard_rules section toggle -> dry_run -> invalidation on auto-sync/change-note -> re-preview -> apply
  const secSel = domById.get('gpm-section-select');
  secSel.value = 'guard_rules';
  await secSel.dispatchEvent({ type: 'change', target: secSel });
  assert.equal(domById.get('gpm-text-wrap').classList.contains('hidden'), true);
  assert.equal(domById.get('gpm-guard-wrap').classList.contains('hidden'), false);
  assert.equal(domById.get('gpm-apply-btn').disabled, true);

  domById.get('gpm-guard-id').value = 'scroll-check';
  domById.get('gpm-guard-name').value = 'Scroll Reset Check';
  domById.get('gpm-guard-globs').value = 'frontend/**/*.js';
  domById.get('gpm-guard-cmd').value = 'node frontend/tests/run.mjs';
  await domById.get('gpm-preview-btn').click();
  assert.equal(calls.promoteGovernanceLesson.at(-1).payload.dry_run, true);
  assert.equal(calls.promoteGovernanceLesson.at(-1).payload.section, 'guard_rules');
  assert.equal(domById.get('gpm-apply-btn').disabled, false);
  assert.ok(domById.get('gpm-preview-result').innerHTML.includes('锁定版本 / 跳过自动热同步：Pinned App'));

  domById.get('gpm-change-note').value = 'edited after preview';
  await domById.get('gpm-change-note').dispatchEvent({ type: 'input', target: domById.get('gpm-change-note') });
  assert.equal(domById.get('gpm-apply-btn').disabled, true, 'gpm-change-note edit must invalidate preview');
  domById.get('gpm-auto-sync').checked = false;
  await domById.get('gpm-auto-sync').dispatchEvent({ type: 'change', target: domById.get('gpm-auto-sync') });
  assert.equal(domById.get('gpm-apply-btn').disabled, true, 'gpm-auto-sync change must invalidate preview');

  await domById.get('gpm-preview-btn').click();
  assert.equal(domById.get('gpm-apply-btn').disabled, false);

  // Stale submit check even if form input mutated without dispatching input event
  const prevLen = calls.promoteGovernanceLesson.length;
  domById.get('gpm-guard-cmd').value = 'mutated-without-event';
  await domById.get('gov-promote-form').dispatchEvent({ type: 'submit', target: domById.get('gov-promote-form') });
  assert.equal(calls.promoteGovernanceLesson.length, prevLen, 'stale snapshot mismatch must reject apply submit');

  domById.get('gpm-guard-cmd').value = 'node frontend/tests/run.mjs';
  await domById.get('gpm-preview-btn').click();
  const auditCallsBefore = calls.getWorkspaceHarvestAudit.length;
  const govCallsBefore = calls.getWorkspaceGovernance.length;
  await domById.get('gov-promote-form').dispatchEvent({ type: 'submit', target: domById.get('gov-promote-form') });
  assert.equal(calls.promoteGovernanceLesson.at(-1).payload.dry_run, false);
  assert.equal(domById.get('gov-promote-modal').classList.contains('hidden'), true);
  assert.ok(calls.getWorkspaceGovernance.length > govCallsBefore, 'apply must refresh wsGovernanceById');
  assert.ok(calls.getWorkspaceHarvestAudit.length > auditCallsBefore, 'apply must refresh open harvest-audit-modal');
});

test('Host env preflight: patch-workspace missing dependency toast, toolchain_preflight card & expanded guard banner', async () => {
  const wsList = [
    {
      workspace_id: 'WS-PF',
      name: 'Preflight Workspace',
      work_dir: 'WS-PF',
      owner_group: 'default',
      common_goal: 'Check preflight diagnostics',
      priority: 'P1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      affinity_tags: [],
      routing_keywords: [],
      context_manifest: { metadata_version: 1, features: [], tier2_index_files: [], tier3_archive_files: [], locked_paths: [] },
      process_data_store: { enabled: false },
    },
  ];
  const pfAuditCalls = [];
  const { hooks, domById, toasts, dispatchDocEvent } = createGovernanceHarness({
    getWorkspaces: async () => wsList,
    putWorkspaceGovernanceBindings: async (wsId, payload) => ({
      governance: {
        workspace_id: wsId,
        governance_policy_revision: 5,
        bindings: payload.bindings || [],
        effective_policy: { compiled_hash: 'aa112233', t0_compiled_anchor: '[T0 Policy]', guard_rules: [] },
        latest_guard_runs: [],
      },
      sync_result: { workspace_id: wsId, status: 'PENDING_OFFLINE', detail: null },
      preflight: {
        ok: false,
        node_id: 'node-pf',
        platform: 'linux',
        env_source: 'shell:/bin/bash -lic',
        effective_path_summary: '/usr/local/bin:/usr/bin',
        checked_tools: ['node'],
        missing: [
          {
            command: 'node',
            required_by: ['前端语法与单元测试 (fe-syntax-and-tests)'],
            guidance: '1) 安装方式：请按 Node.js 官方默认方式安装 <img src=x onerror=alert(1)>',
          },
        ],
        summary: '托管节点 node-pf 执行前依赖预检发现 1 项缺失工具：node',
      },
    }),
    getWorkspaceHarvestAudit: async (wsId, opts) => {
      pfAuditCalls.push({ wsId, opts });
      return {
        workspace_id: wsId,
        level: 'ATTENTION',
        pending_dispatched_drafts: 0,
        awaiting_review_drafts: 0,
        checks: [
          {
            key: 'governance_guards',
            title: '共享规程与托管门禁',
            status: 'WARN',
            summary: '1 条 REQUIRED 客观门禁最近执行失败',
            details: ['REQUIRED `fe-syntax-and-tests` 失败：status=ERROR'],
          },
          {
            key: 'toolchain_preflight',
            title: '托管节点工具依赖预检',
            status: 'WARN',
            summary: '托管节点 node-pf 执行前依赖预检发现 1 项缺失工具：node',
            details: ['缺少命令 `node`：请按 Node.js 官方默认方式安装 <script>alert(1)</script>'],
          },
        ],
      };
    },
    runWorkspaceGuards: async () => ({
      guard_runs: [
        {
          rule_id: 'fe-syntax-and-tests',
          rule_name: '前端语法与单元测试',
          enforcement: 'REQUIRED',
          status: 'ERROR',
          exit_code: null,
          duration_ms: 0,
          output_tail_redacted: '[PREFLIGHT_MISSING_DEPENDENCY] 使用前依赖预检未通过：当前托管节点缺少必需命令 `node`',
        },
      ],
    }),
  });

  await hooks.refreshData();
  hooks.state.liveConsole.open = true;
  hooks.state.liveConsole.wsId = 'WS-PF';
  hooks.openPatchWorkspaceModal('WS-PF');
  await new Promise(r => setTimeout(r, 10));
  const addSel = domById.get('pw-gov-add-select');
  addSel.value = 'gov-frontend-web';
  await domById.get('pw-gov-add-btn').click();
  await domById.get('patch-workspace-form').dispatchEvent({ type: 'submit', target: domById.get('patch-workspace-form') });

  assert.equal(
    domById.get('patch-workspace-modal').classList.contains('hidden'),
    false,
    'modal must remain OPEN when preflight.ok === false with missing tools'
  );
  const warnToast = toasts.find(
    t => t.isError && t.msg.includes('PENDING_OFFLINE') && t.msg.includes('缺失工具 (node)')
  );
  assert.ok(warnToast, 'warning toast must preserve sync status PENDING_OFFLINE and missing tool');
  const pwSync = domById.get('pw-gov-sync-status');
  assert.ok(pwSync.textContent.includes('缺少：node'));
  assert.ok(pwSync.textContent.includes('PENDING_OFFLINE'));
  assert.ok(pwSync.innerHTML.includes('shell:/bin/bash -lic'));
  assert.equal(pwSync.innerHTML.includes('<img src=x onerror=alert(1)>'), false, 'preflight guidance in modal must be escaped');
  assert.ok(pfAuditCalls.some(c => c.wsId === 'WS-PF' && c.opts?.refresh === true), 'open live console harvest audit must refresh');

  const openAuditFromPatch = pwSync.querySelector('[data-open-harvest-audit="WS-PF"]');
  assert.ok(openAuditFromPatch, '#pw-gov-sync-status must render data-open-harvest-audit button');
  await dispatchDocEvent({ type: 'click', target: openAuditFromPatch });
  assert.equal(domById.get('patch-workspace-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('harvest-audit-modal').classList.contains('hidden'), false);

  hooks.state.wsHarvestAuditById['WS-PF'] = await hooks.api.getWorkspaceHarvestAudit('WS-PF');
  hooks.renderHarvestAuditModal('WS-PF');
  const auditBody = domById.get('harvest-audit-modal-body');
  assert.ok(auditBody.innerHTML.includes('toolchain_preflight'));
  assert.ok(auditBody.innerHTML.includes('托管节点工具依赖预检'));
  assert.equal(auditBody.innerHTML.includes('<script>alert(1)</script>'), false, 'details must be HTML escaped');

  const runBtn = auditBody.querySelector('[data-harvest-action="run-guards"]');
  await dispatchDocEvent({ type: 'click', target: runBtn });
  assert.ok(auditBody.innerHTML.includes('<details open class="mt-1">'), 'preflight missing evidence must expand immediately');
  assert.ok(auditBody.innerHTML.includes('使用前依赖预检失败详情与排查指引'));
  assert.equal(/\bon[a-z]+\s*=/i.test(auditBody.innerHTML), false, 'rendered preflight HTML must stay zero-inline CSP');

  // Turn Card [PREFLIGHT_MISSING_DEPENDENCY] auto-expand + tri-state collapse + safe error fencing
  hooks.state.liveConsole.wsId = 'WS-PF';
  hooks.state.liveConsole.sessionKey = 'main';
  hooks.state.liveConsole._openTurnGuards = {};
  const pfTurn = {
    turnIndex: 9,
    itemId: 'ITM-PF',
    completed: true,
    userPrompt: 'Run guard',
    assistantText: hooks.formatMarkdownErrorBlock(
      '执行失败',
      '[PREFLIGHT_MISSING_DEPENDENCY] 缺少 `agy` CLI\n第二行指引'
    ),
    thoughtText: '',
    blocks: [],
    guardRuns: [
      {
        rule_id: 'fe-syntax-and-tests',
        rule_name: '前端测试',
        enforcement: 'REQUIRED',
        status: 'ERROR',
        exit_code: null,
        duration_ms: 0,
        output_tail_redacted: '[PREFLIGHT_MISSING_DEPENDENCY] 缺少命令 `node`',
      },
    ],
  };
  assert.ok(pfTurn.assistantText.includes('~~~~text\n[PREFLIGHT_MISSING_DEPENDENCY]'));
  const pfTurnOpenHtml = hooks.renderAcpTurnCard(pfTurn);
  assert.ok(pfTurnOpenHtml.includes('依赖预检缺失 (1 项)'), 'Turn Card badge must distinguish preflight missing dependency');
  assert.ok(pfTurnOpenHtml.includes('依赖预检失败'), 'Turn Card rule must render preflight pill');
  assert.ok(pfTurnOpenHtml.includes('data-turn-guards="9" open'), 'Turn Card preflight details must auto-expand by default');
  hooks.state.liveConsole._openTurnGuards[9] = false;
  const pfTurnCollapsedHtml = hooks.renderAcpTurnCard(pfTurn);
  assert.equal(pfTurnCollapsedHtml.includes('data-turn-guards="9" open'), false, 'explicit collapse must stick');
});

test('Scene 2c: prepareCreateWorkspaceGovernance async race cancellation, CORE fallback & empty catalog', async () => {
  let resolveList;
  const slowListPromise = new Promise(r => {
    resolveList = r;
  });
  const altCoreProfiles = [
    {
      profile_id: 'gov-core-engineering',
      slug: 'core-engineering',
      name: 'Disabled Primary Core',
      category: 'CORE',
      enabled: false,
      revision: 1,
      spec: { guard_rules: [] },
    },
    {
      profile_id: 'gov-alt-core',
      slug: 'alt-core',
      name: 'Backup Core Standard',
      category: 'CORE',
      enabled: true,
      revision: 3,
      spec: { guard_rules: [] },
    },
  ];
  const { hooks, domById } = createGovernanceHarness({
    listGovernanceProfiles: async () => slowListPromise,
    previewEffectiveGovernance: async () => ({
      total_anchor_budget: 1920,
      t0_char_count: 55,
      t0_budget_max: 280,
      effective_policy: { compiled_hash: 'alt', t0_compiled_anchor: '[T0 Policy alt]', guard_rules: [] },
    }),
  });
  hooks.state.governanceProfiles = [];
  hooks.openModal('create-workspace-modal');
  hooks.prepareCreateWorkspaceGovernance();
  // Reset while catalog fetch is in flight -> cancels stale callback!
  hooks.resetCreateWorkspaceGovernanceUI();
  resolveList(altCoreProfiles);
  await new Promise(r => setTimeout(r, 15));
  assert.equal(hooks.state.cwGovBindings.length, 0, 'cancelled catalog fetch must not apply default bindings');

  // Fresh cold open resolves disabled gov-core-engineering -> falls back to enabled CORE profile.
  const h2 = createGovernanceHarness({
    listGovernanceProfiles: async () => altCoreProfiles,
    previewEffectiveGovernance: async () => ({
      total_anchor_budget: 1920,
      t0_char_count: 55,
      t0_budget_max: 280,
      effective_policy: { compiled_hash: 'alt', t0_compiled_anchor: '[T0 Policy alt]', guard_rules: [] },
    }),
  });
  h2.hooks.state.governanceProfiles = [];
  h2.hooks.openModal('create-workspace-modal');
  h2.hooks.prepareCreateWorkspaceGovernance();
  await new Promise(r => setTimeout(r, 20));
  assert.equal(h2.hooks.state.cwGovBindings.length, 1);
  assert.equal(h2.hooks.state.cwGovBindings[0].profile_id, 'gov-alt-core');

  // Empty catalog leaves 0 bindings cleanly without error.
  const h3 = createGovernanceHarness({
    listGovernanceProfiles: async () => [],
  });
  h3.hooks.state.governanceProfiles = [];
  h3.hooks.openModal('create-workspace-modal');
  h3.hooks.prepareCreateWorkspaceGovernance();
  await new Promise(r => setTimeout(r, 20));
  assert.equal(h3.hooks.state.cwGovBindings.length, 0);
  assert.ok(h3.domById.get('cw-gov-profiles-list').innerHTML.includes('暂无可用的共享工程规程'));
});

test('Console MultiTurn guard_auto_fix cards, stop action, and TURN_COMPLETED guard_runs persistence', async () => {
  const sentCmds = [];
  const wsId = 'WS-AUTOFX';
  const { hooks, sandbox, createEl, dispatchDocEvent } = createGovernanceHarness({
    sendWorkspaceInput: async (targetWsId, cmd) => {
      sentCmds.push({ targetWsId, cmd });
      return { accepted: true };
    },
  });

  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'AutoFix Console',
      work_dir: wsId,
      status: 'ACTIVE',
      assigned_node_id: 'node-1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      process_data_store: { enabled: false },
    },
  ];
  const lc = hooks.state.liveConsole;
  lc.open = true;
  lc.wsId = wsId;
  lc.channel = 'acp';
  lc.sessionKey = 'main';
  lc.agentProfile = 'agy';
  lc.interactive = true;
  lc.activeItemId = 'ITM-MAIN';
  lc.detail = {
    workspace: hooks.state.workspaces[0],
    items: [
      {
        item_id: 'ITM-MAIN',
        name: 'ACP 会话 (main)',
        status: 'RUNNING',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'main', session_mode: 'MULTI_TURN' },
        guard_runs: [],
      },
    ],
  };

  // Turn 1: user turn completes with REQUIRED guard failure embedded on TURN_COMPLETED
  hooks.ingestSessionUpdate({
    seq: 1,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'implement feature' },
    timestamp: '2026-12-17T03:00:00Z',
  });
  hooks.ingestSessionUpdate({
    seq: 2,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'AGENT_MESSAGE_CHUNK',
    payload: { content: { text: 'initial impl done' } },
    timestamp: '2026-12-17T03:00:05Z',
  });
  const failedT1Guards = [
    {
      rule_id: 'rust-clippy',
      rule_name: 'Rust Clippy',
      source_profile_slug: 'rust-workspace',
      enforcement: 'REQUIRED',
      status: 'FAILED',
      exit_code: 101,
      duration_ms: 420,
      matched_files: ['crates/foo/src/lib.rs'],
      output_tail_redacted: 'error: unused import',
      executed_at: '2026-12-17T03:00:06Z',
    },
  ];
  hooks.ingestSessionUpdate({
    seq: 3,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: {
      stop_reason: 'end_turn',
      turn_count: 1,
      guard_runs: failedT1Guards,
    },
    timestamp: '2026-12-17T03:00:06Z',
  });

  // Turn 2: system-triggered guard_auto_fix turn arrives while active
  hooks.ingestSessionUpdate({
    seq: 4,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 2,
    kind: 'USER_PROMPT',
    payload: {
      prompt: '[TaskFlow 门禁自动修复 1/1]\n请修复 rust-clippy',
      guard_auto_fix: {
        round: 1,
        max_rounds: 1,
        failed_rule_ids: ['rust-clippy'],
        source_turn_count: 1,
      },
    },
    timestamp: '2026-12-17T03:00:07Z',
  });

  const bucket = hooks.ensureSessionBucket('main');
  const turn1 = bucket.turns[1];
  const turn2 = bucket.turns[2];
  assert.ok(turn2.guardAutoFix, 'USER_PROMPT with guard_auto_fix must populate turn.guardAutoFix');
  assert.equal(turn2.guardAutoFix.round, 1);
  assert.equal(turn2.guardAutoFix.maxRounds, 1);
  assert.deepEqual(plain(turn2.guardAutoFix.failedRuleIds), ['rust-clippy']);

  const activeT2Html = hooks.renderAcpTurnCard(turn2);
  assert.ok(activeT2Html.includes('🛡 门禁自动修复 1/1'));
  assert.ok(activeT2Html.includes('rust-clippy'));
  assert.ok(activeT2Html.includes('系统自动触发'));
  assert.ok(activeT2Html.includes('bg-amber-50 border border-amber-200 text-amber-950'));
  assert.equal(activeT2Html.includes('bg-indigo-600 text-white'), false, 'auto-fix prompt must not use indigo user bubble');
  assert.equal(activeT2Html.includes('data-action="wc-recall-turn"'), false, 'auto-fix prompt must not expose recall button');
  assert.ok(activeT2Html.includes('data-action="wc-stop-autofix-turn"'));
  assert.ok(activeT2Html.includes('⏹ 中止修复'));
  assert.ok(activeT2Html.includes('门禁自动修复 1/1'));

  assert.equal(
    hooks.computeAcpTurnRenderSig(turn2, lc, hooks.state.workspaces[0], {}),
    null,
    'active auto-fix turn must bypass signature cache so elapsed/stop controls refresh'
  );

  // Clicking data-action="wc-stop-autofix-turn" sends INTERRUPT
  const stopBtn = createEl('button');
  stopBtn.setAttribute('data-action', 'wc-stop-autofix-turn');
  stopBtn.dataset.action = 'wc-stop-autofix-turn';
  await dispatchDocEvent({ type: 'click', target: stopBtn });
  assert.equal(sentCmds.length, 1);
  assert.equal(sentCmds[0].targetWsId, wsId);
  assert.equal(sentCmds[0].cmd.payload.action, 'INTERRUPT');
  assert.equal(sentCmds[0].cmd.payload.item_id, 'ITM-MAIN');

  // Complete Turn 2 with PASSED guards and update detail.items[0].guard_runs to PASSED
  const passedT2Guards = [
    {
      rule_id: 'rust-clippy',
      rule_name: 'Rust Clippy',
      source_profile_slug: 'rust-workspace',
      enforcement: 'REQUIRED',
      status: 'PASSED',
      exit_code: 0,
      duration_ms: 310,
      matched_files: ['crates/foo/src/lib.rs'],
      output_tail_redacted: '',
      executed_at: '2026-12-17T03:00:12Z',
    },
  ];
  hooks.ingestSessionUpdate({
    seq: 5,
    workspace_id: wsId,
    task_id: 'TSK-1',
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 2,
    kind: 'TURN_COMPLETED',
    payload: {
      stop_reason: 'end_turn',
      turn_count: 2,
      guard_runs: passedT2Guards,
    },
    timestamp: '2026-12-17T03:00:12Z',
  });
  lc.detail.items[0].status = 'SESSION_IDLE';
  lc.detail.items[0].guard_runs = passedT2Guards;

  const sigCompleted = hooks.computeAcpTurnRenderSig(turn2, lc, hooks.state.workspaces[0], {});
  assert.ok(sigCompleted, 'completed auto-fix turn must produce non-null render signature');
  turn2.guardAutoFix.round = 2;
  const sigRound2 = hooks.computeAcpTurnRenderSig(turn2, lc, hooks.state.workspaces[0], {});
  assert.notEqual(sigRound2, sigCompleted, 'computeAcpTurnRenderSig must reflect guardAutoFix changes');
  turn2.guardAutoFix.round = 1;
  const completedT2Html = hooks.renderAcpTurnCard(turn2);
  assert.equal(completedT2Html.includes('data-action="wc-stop-autofix-turn"'), false, 'completed auto-fix card must hide stop button');
  assert.ok(completedT2Html.includes('门禁 1/1 通过'));

  // Turn 1 must preserve its historical FAILED guard evidence card even after Turn 2 updated detail.items[0]
  const preservedT1Html = hooks.renderAcpTurnCard(turn1);
  assert.ok(preservedT1Html.includes('门禁拦截 1 项 REQUIRED 失败'));
  assert.ok(preservedT1Html.includes('error: unused import'));
});

test('Console MultiTurn guard_auto_fix hardening: sanitizers, authoritative empty guard_runs, stop/interrupt concurrency, retry/recall/history exclusion & overflow pills', async () => {
  const sentCmds = [];
  let resolveSlowInterrupt = null;
  let interruptMode = 'ok';
  const submittedTurns = [];
  const wsId = 'WS-AF-HARDEN';
  const { hooks, toasts, createEl, dispatchDocEvent } = createGovernanceHarness({
    sendWorkspaceInput: async (targetWsId, cmd) => {
      sentCmds.push({ targetWsId, cmd });
      if (interruptMode === 'slow') {
        await new Promise(resolve => {
          resolveSlowInterrupt = resolve;
        });
      } else if (interruptMode === 'fail') {
        throw new Error('simulated interrupt transport failure');
      }
      return { accepted: true };
    },
    submitWorkspaceTurn: async (targetWsId, payload) => {
      submittedTurns.push({ targetWsId, payload });
      return {
        dispatched_action: 'STARTED',
        item_id: `ITM-${submittedTurns.length}`,
        epoch: 1,
      };
    },
  });

  // 1. Direct sanitizeGuardAutoFixMeta & sanitizeGuardRunsList boundary checks
  assert.equal(hooks.sanitizeGuardAutoFixMeta(null), null);
  assert.equal(hooks.sanitizeGuardAutoFixMeta([]), null);
  assert.equal(hooks.sanitizeGuardAutoFixMeta({}), null);
  assert.equal(hooks.sanitizeGuardAutoFixMeta({ round: 0, max_rounds: 1 }), null);
  assert.equal(hooks.sanitizeGuardAutoFixMeta({ round: 1, max_rounds: 0 }), null);
  assert.equal(hooks.sanitizeGuardAutoFixMeta({ round: 1.5, max_rounds: 2 }), null);
  const clampedMeta = hooks.sanitizeGuardAutoFixMeta({
    round: 2,
    max_rounds: 1,
    failed_rule_ids: ['rule-a', null, {}, '', '  rule-b  ', 123],
    source_turn_count: -1,
  });
  assert.equal(clampedMeta.round, 2);
  assert.equal(clampedMeta.maxRounds, 2, 'maxRounds must clamp to Math.max(round, max_rounds)');
  assert.deepEqual(plain(clampedMeta.failedRuleIds), ['rule-a', 'rule-b']);
  assert.equal(clampedMeta.sourceTurnCount, null, 'negative source_turn_count must normalize to null');

  assert.equal(hooks.sanitizeGuardRunsList(null), null);
  assert.equal(hooks.sanitizeGuardRunsList({ bad: true }), null);
  assert.deepEqual(plain(hooks.sanitizeGuardRunsList([null, [], 42, 'str', { rule_id: 'r1' }])), [{ rule_id: 'r1' }]);

  // Setup console workspace
  const staleFailedDetailRuns = [
    {
      rule_id: 'stale-rule',
      rule_name: 'Stale Rule',
      enforcement: 'REQUIRED',
      status: 'FAILED',
      exit_code: 1,
      duration_ms: 99,
    },
  ];
  hooks.state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Harden Console',
      work_dir: wsId,
      status: 'ACTIVE',
      assigned_node_id: 'node-1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      process_data_store: { enabled: false },
    },
  ];
  const lc = hooks.state.liveConsole;
  lc.open = true;
  lc.wsId = wsId;
  lc.channel = 'acp';
  lc.sessionKey = 'main';
  lc.agentProfile = 'agy';
  lc.interactive = true;
  lc.activeItemId = 'ITM-BASE';
  lc.detail = {
    workspace: hooks.state.workspaces[0],
    items: [
      {
        item_id: 'ITM-BASE',
        name: 'ACP 会话 (main)',
        status: 'RUNNING',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'main', session_mode: 'MULTI_TURN' },
        structured_outcome: { turn_count: 1, session_key: 'main', guard_runs: staleFailedDetailRuns },
        guard_runs: staleFailedDetailRuns,
      },
    ],
  };

  // 2. fromHistory: true preserves guardAutoFix + authoritative empty guard_runs: [] does NOT fall back to lc.detail.items
  hooks.ingestSessionUpdate(
    {
      seq: 1,
      workspace_id: wsId,
      item_id: 'ITM-BASE',
      session_key: 'main',
      turn_index: 1,
      kind: 'USER_PROMPT',
      payload: { prompt: 'normal user prompt' },
      timestamp: '2026-12-17T04:00:00Z',
    },
    { fromHistory: true }
  );
  hooks.ingestSessionUpdate(
    {
      seq: 2,
      workspace_id: wsId,
      item_id: 'ITM-BASE',
      session_key: 'main',
      turn_index: 1,
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn', turn_count: 1, guard_runs: [] },
      timestamp: '2026-12-17T04:00:05Z',
    },
    { fromHistory: true }
  );
  const bucket = hooks.ensureSessionBucket('main');
  const turn1 = bucket.turns[1];
  assert.deepEqual(
    plain(hooks.resolveTurnGuardRuns(lc, turn1, bucket, bucket.turnOrder)),
    [],
    'authoritative empty guard_runs [] must not fall back to stale detail.items'
  );
  // Malformed guard_runs entries must not crash resolveTurnGuardRuns, computeAcpTurnRenderSig, or renderTurnGuardEvidenceHtml
  hooks.ingestSessionUpdate(
    {
      seq: 3,
      workspace_id: wsId,
      item_id: 'ITM-BASE',
      session_key: 'main',
      turn_index: 1,
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn', turn_count: 1, guard_runs: [null, 42, 'bad'] },
      timestamp: '2026-12-17T04:00:06Z',
    },
    { fromHistory: true }
  );
  assert.deepEqual(plain(hooks.resolveTurnGuardRuns(lc, turn1, bucket, bucket.turnOrder)), []);
  assert.ok(hooks.computeAcpTurnRenderSig(turn1, lc, hooks.state.workspaces[0], new Map()));
  assert.equal(hooks.renderTurnGuardEvidenceHtml([null, 42, 'bad'], 1, lc), '');

  // Malformed guard_auto_fix must sanitize to null on USER_PROMPT
  hooks.ingestSessionUpdate({
    seq: 4,
    workspace_id: wsId,
    item_id: 'ITM-BAD',
    session_key: 'main',
    turn_index: 2,
    kind: 'USER_PROMPT',
    payload: { prompt: 'user prompt with bad meta', guard_auto_fix: { round: 0, max_rounds: 1 } },
    timestamp: '2026-12-17T04:00:07Z',
  });
  assert.equal(bucket.turns[2].guardAutoFix, null);
  hooks.ingestSessionUpdate({
    seq: 5,
    workspace_id: wsId,
    item_id: 'ITM-BAD',
    session_key: 'main',
    turn_index: 2,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn', turn_count: 2 },
    timestamp: '2026-12-17T04:00:08Z',
  });

  // 3. History replay auto-fix turn with empty prompt, >3 rules, optimisticFailed hiding wc-retry-turn, canStopAutoFix gates & recall exclusion
  hooks.ingestSessionUpdate(
    {
      seq: 6,
      workspace_id: wsId,
      item_id: 'ITM-AF',
      session_key: 'main',
      turn_index: 3,
      kind: 'USER_PROMPT',
      payload: {
        prompt: '',
        guard_auto_fix: {
          round: 1,
          max_rounds: 3,
          failed_rule_ids: ['rule-1', 'rule-2', 'rule-3', 'rule-4', 'rule-5'],
          source_turn_count: 2,
        },
      },
      timestamp: '2026-12-17T04:00:09Z',
    },
    { fromHistory: true }
  );
  const turn3 = bucket.turns[3];
  assert.equal(turn3.guardAutoFix?.round, 1);
  assert.equal(turn3.guardAutoFix?.maxRounds, 3);
  const t3ActiveHtml = hooks.renderAcpTurnCard(turn3);
  assert.ok(t3ActiveHtml.includes('🛡 门禁自动修复 1/3'), 'empty-prompt auto-fix card must still render header badge');
  assert.ok(t3ActiveHtml.includes('min-w-0'), 'auto-fix bubble container must include min-w-0');
  assert.ok(t3ActiveHtml.includes('break-all'), 'failed rule pills must allow break-all wrapping');
  assert.ok(t3ActiveHtml.includes('+2'), 'more than 3 failed rules must render +N overflow pill');
  assert.ok(t3ActiveHtml.includes('title="rule-4, rule-5"'), 'overflow pill title must list hidden rule IDs');
  assert.ok(t3ActiveHtml.includes('data-action="wc-stop-autofix-turn"'));

  // canStopAutoFix hidden when non-interactive, MIGRATING, or busy_other_session
  lc.interactive = false;
  assert.equal(hooks.renderAcpTurnCard(turn3).includes('data-action="wc-stop-autofix-turn"'), false);
  lc.interactive = true;
  hooks.state.workspaces[0].status = 'MIGRATING';
  assert.equal(hooks.renderAcpTurnCard(turn3).includes('data-action="wc-stop-autofix-turn"'), false);
  hooks.state.workspaces[0].status = 'ACTIVE';
  lc.snapshot = { sessions: [{ session_key: 'sub-other', status: 'RUNNING' }] };
  assert.equal(hooks.renderAcpTurnCard(turn3).includes('data-action="wc-stop-autofix-turn"'), false);
  lc.snapshot = null;

  // recallActiveAcpTurn must ignore auto-fix turn
  await hooks.recallActiveAcpTurn(3);
  assert.equal(sentCmds.length, 0, 'recallActiveAcpTurn must be a no-op on auto-fix turn');
  assert.equal(Boolean(turn3._recalling), false);

  // getConsoleInputHistoryList must exclude auto-fix turns even if it has prompt text
  turn3.userText = '[TaskFlow 门禁自动修复 1/3]\ninternal autofix text';
  assert.deepEqual(
    plain(hooks.getConsoleInputHistoryList(wsId)),
    ['normal user prompt', 'user prompt with bad meta'],
    'input history seed must exclude auto-fix turns'
  );

  // Failed auto-fix turn must NOT show wc-retry-turn, and assistant header must include flex-wrap & shrink-0
  turn3.optimisticFailed = true;
  turn3.assistantText = 'partial fail output';
  const t3FailedHtml = hooks.renderAcpTurnCard(turn3);
  assert.equal(t3FailedHtml.includes('data-action="wc-retry-turn"'), false, 'failed auto-fix must hide wc-retry-turn');
  assert.ok(t3FailedHtml.includes('flex-wrap items-center justify-between'));
  assert.ok(t3FailedHtml.includes('shrink-0'));

  // 4. submitAcpWorkspaceTurn must NEVER reuse failed auto-fix slot, and MUST clear stale guardAutoFix/guardRuns/systemContext when reusing normal optimisticFailed slot
  turn3.completed = true;
  lc.turnStreaming = false;
  lc.detail.items[0].status = 'SESSION_IDLE';
  await hooks.submitAcpWorkspaceTurn('follow up normal msg');
  assert.equal(submittedTurns.length, 1);
  assert.equal(bucket.turnOrder.at(-1), 4, 'must allocate new slot instead of reusing failed auto-fix slot 3');
  const turn4 = bucket.turns[4];
  assert.equal(turn4.guardAutoFix, null);
  assert.equal(turn4.guardRuns, null);

  // Prepare normal optimisticFailed slot (as catch block sets completed=true, optimisticFailed=true, turnStreaming=false) with leftover stale metadata and verify slot reuse resets it
  turn4.completed = true;
  turn4.optimisticFailed = true;
  turn4.guardRuns = [{ rule_id: 'old', status: 'PASSED' }];
  turn4.systemContext = 'stale ctx';
  lc.turnStreaming = false;
  await hooks.submitAcpWorkspaceTurn('retried normal msg');
  assert.equal(submittedTurns.length, 2);
  assert.equal(bucket.turnOrder.at(-1), 4, 'normal optimisticFailed slot must be reused');
  assert.equal(bucket.turns[4].userText, 'retried normal msg');
  assert.equal(bucket.turns[4].guardRuns, null);
  assert.equal(bucket.turns[4].guardAutoFix, null);
  assert.equal(bucket.turns[4].systemContext, '');

  // 5. requestStopActiveConsoleTurn + wc-interrupt-turn concurrency, workspace/session switch guard, busy_other_session/migrating rejection, and error catching
  lc.sse = null;
  lc.turnStreaming = true;
  lc.interactive = true;
  lc.activeItemId = 'ITM-MAIN';

  // busy_other_session toast rejection
  lc.snapshot = { sessions: [{ session_key: 'sub-9', status: 'RUNNING' }] };
  const prevToastCount = toasts.length;
  await hooks.requestStopActiveConsoleTurn();
  assert.equal(sentCmds.length, 0);
  assert.ok(toasts.length > prevToastCount && toasts.at(-1).isError === true);
  lc.snapshot = null;

  // migrating toast rejection
  hooks.state.workspaces[0].status = 'MIGRATING';
  const prevMigrCount = toasts.length;
  await hooks.requestStopActiveConsoleTurn();
  assert.equal(sentCmds.length, 0);
  assert.ok(toasts.length > prevMigrCount && toasts.at(-1).isError === true);
  hooks.state.workspaces[0].status = 'ACTIVE';

  // Single-flight dedup on rapid double invocation & cross-workspace switch guard
  interruptMode = 'slow';
  const p1 = hooks.requestStopActiveConsoleTurn();
  const p2 = hooks.requestStopActiveConsoleTurn();
  assert.equal(sentCmds.length, 1, 'rapid double stop must send only 1 INTERRUPT while in-flight');
  // Simulate user switching workspace while slow interrupt is in flight
  lc.wsId = 'WS-OTHER';
  lc.turnStreaming = true;
  resolveSlowInterrupt();
  await Promise.all([p1, p2]);
  assert.equal(lc.turnStreaming, true, 'stale interrupt completion must NOT clobber turnStreaming on switched workspace');
  assert.equal(lc._interruptInFlight, false);

  // Switch back and verify wc-interrupt-turn catches failure without throwing, then succeeds and resets !lc.sse turnStreaming
  lc.wsId = wsId;
  interruptMode = 'fail';
  const intBtn = createEl('button');
  intBtn.setAttribute('data-action', 'wc-interrupt-turn');
  intBtn.dataset.action = 'wc-interrupt-turn';
  await dispatchDocEvent({ type: 'click', target: intBtn });
  assert.equal(toasts.at(-1).isError, true);
  assert.equal(lc.turnStreaming, true);
  assert.equal(lc._interruptInFlight, false);

  interruptMode = 'ok';
  await dispatchDocEvent({ type: 'click', target: intBtn });
  assert.equal(sentCmds.length, 3);
  assert.equal(lc.turnStreaming, false, 'wc-interrupt-turn on !lc.sse must clear turnStreaming via unified handler');
});

test('MULTI_SUBDIR Guard defaults to DATA_REPO and renders escaped repo_id badge in turn & harvest cards', async () => {
  const { hooks, domById } = createGovernanceHarness({
    getWorkspaces: async () => [
      {
        workspace_id: 'WS-MULTI',
        name: 'Multi Repo WS',
        work_dir: 'WS-MULTI',
        retention_policy: { mode: 'CONTEXT_ONLY' },
        process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR' },
      },
    ],
  });
  await hooks.refreshData();

  // 1. index.html places DATA_REPO first inside #gpm-guard-cwd
  const gpmMatch = /<select[^>]*id="gpm-guard-cwd"[^>]*>([\s\S]*?)<\/select>/i.exec(indexHtmlRaw);
  assert.ok(gpmMatch, '#gpm-guard-cwd select must exist in index.html');
  const firstOpt = /<option[^>]*value="([^"]+)"/i.exec(gpmMatch[1]);
  assert.equal(firstOpt?.[1], 'DATA_REPO', '#gpm-guard-cwd must list DATA_REPO first');

  // 2. openGovPromoteModal & gp-add-guard-btn both default cwd_scope to DATA_REPO
  await hooks.openGovPromoteModal('WS-MULTI');
  assert.equal(domById.get('gpm-guard-cwd').value, 'DATA_REPO');
  domById.get('gpm-section-select').value = 'guard_rules';
  domById.get('gpm-guard-id').value = 'go-fmt-check';
  domById.get('gpm-guard-cmd').value = 'make fmt-check';
  const builtPromote = hooks.buildGovPromotePayload(true);
  assert.equal(builtPromote.payload.guard_rule.cwd_scope, 'DATA_REPO');

  await hooks.openGovernanceProfileModal(null);
  await domById.get('gp-add-guard-btn').click();
  assert.equal(hooks.state.govEditorState.guards[0].cwd_scope, 'DATA_REPO');

  // 3. Console turn guard card renders escaped repo:<repo_id> when present and omits when absent
  const turnCardHtml = hooks.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    assistantText: 'ok',
    guardRuns: [
      {
        rule_id: 'go-fmt-check',
        rule_name: 'Go fmt',
        enforcement: 'REQUIRED',
        status: 'PASSED',
        exit_code: 0,
        duration_ms: 120,
        repo_id: 'magiclicense',
        matched_files: [],
        output_tail_redacted: '',
      },
      {
        rule_id: 'xss-repo-guard',
        rule_name: 'XSS Check',
        enforcement: 'ADVISORY',
        status: 'PASSED',
        exit_code: 0,
        duration_ms: 10,
        repo_id: '<script>alert(1)</script>',
        matched_files: [],
        output_tail_redacted: '',
      },
      {
        rule_id: 'ws-no-repo',
        rule_name: 'Workspace Check',
        enforcement: 'ADVISORY',
        status: 'PASSED',
        exit_code: 0,
        duration_ms: 5,
        repo_id: null,
        matched_files: [],
        output_tail_redacted: '',
      },
    ],
  });
  assert.ok(turnCardHtml.includes('repo: magiclicense'));
  assert.equal(turnCardHtml.includes('<script>alert(1)</script>'), false);
  assert.ok(turnCardHtml.includes('repo: &lt;script&gt;alert(1)&lt;/script&gt;'));
  const repoBadgeCountTurn = (turnCardHtml.match(/repo: /g) || []).length;
  assert.equal(repoBadgeCountTurn, 2, 'must omit repo badge when repo_id is null');

  // 4. Harvest-audit modal renders escaped repo:<repo_id> badge too
  hooks.openModal('harvest-audit-modal');
  hooks.state.wsHarvestAuditModalWsId = 'WS-MULTI';
  hooks.state.wsHarvestAuditById['WS-MULTI'] = await hooks.api.getWorkspaceHarvestAudit('WS-MULTI');
  hooks.state.wsGovernanceById['WS-MULTI'] = {
    latest_guard_runs: [
      {
        rule_id: 'web-node-check-test',
        rule_name: 'Web Node Check',
        enforcement: 'REQUIRED',
        status: 'PASSED',
        exit_code: 0,
        duration_ms: 200,
        repo_id: 'magiclicense',
        matched_files: [],
        output_tail_redacted: '',
      },
      {
        rule_id: 'xss-modal-guard',
        rule_name: 'Modal XSS',
        enforcement: 'REQUIRED',
        status: 'FAILED',
        exit_code: 1,
        duration_ms: 5,
        repo_id: '<img src=x onerror=alert(2)>',
        matched_files: [],
        output_tail_redacted: 'fail',
      },
    ],
  };
  hooks.renderHarvestAuditModal('WS-MULTI');
  const modalHtml = domById.get('harvest-audit-modal-body').innerHTML;
  assert.ok(modalHtml.includes('repo: magiclicense'));
  assert.equal(modalHtml.includes('<img src=x'), false);
  assert.ok(modalHtml.includes('repo: &lt;img src=x onerror=alert(2)&gt;'));
});

test('P1-6/P1-7/P2-4/P2-5/P2-6 regression: render sig repo_id, cwd_scope normalization, promote race guard, and read-only scope display', async () => {
  let deferProfilesFetch = false;
  let resolveProfilesSlow = null;
  const createdPayloads = [];
  const { hooks, domById } = createGovernanceHarness({
    listGovernanceProfiles: () =>
      deferProfilesFetch
        ? new Promise(resolve => {
            resolveProfilesSlow = resolve;
          })
        : Promise.resolve([{ profile_id: 'gp-1', slug: 's1', name: 'S1', revision: 1, enabled: true }]),
    createGovernanceProfile: async body => {
      createdPayloads.push(body);
      return {
        profile: {
          profile_id: 'gp-norm-test',
          slug: body.slug,
          name: body.name,
          category: body.category,
          owner_group: body.owner_group,
          tags: body.tags || [],
          description: body.description || '',
          enabled: body.enabled,
          revision: 1,
          spec: body.spec,
          is_builtin: false,
          created_at: '2026-12-17T00:00:00Z',
          updated_at: '2026-12-17T00:00:00Z',
        },
      };
    },
  });

  // 1. P1-6: computeAcpTurnRenderSig must vary when repo_id changes or multiple entries share rule_id
  const turnRepoA = {
    turnIndex: 7,
    completed: true,
    assistantText: 'done',
    guardRuns: [
      { rule_id: 'rust-fmt', repo_id: 'repo-a', status: 'PASSED', duration_ms: 10 },
      { rule_id: 'rust-fmt', repo_id: 'repo-b', status: 'FAILED', duration_ms: 20 },
    ],
  };
  const turnRepoSwapped = {
    ...turnRepoA,
    guardRuns: [
      { rule_id: 'rust-fmt', repo_id: 'repo-c', status: 'PASSED', duration_ms: 10 },
      { rule_id: 'rust-fmt', repo_id: 'repo-b', status: 'FAILED', duration_ms: 20 },
    ],
  };
  const lcSig = { wsId: 'WS-SIG', sessionKey: 'main', turnsBySession: { main: { turnOrder: [], turns: {} } } };
  const sigA = hooks.computeAcpTurnRenderSig(turnRepoA, lcSig, {}, new Map());
  const sigB = hooks.computeAcpTurnRenderSig(turnRepoSwapped, lcSig, {}, new Map());
  assert.ok(sigA && sigB);
  assert.notEqual(sigA, sigB, 'render signature must include repo_id to detect multi-repo diffs');

  // 2. P1-7 & edge repo_id badges + wsManualGuardRunsByWs precedence & malformed entry sanitization
  assert.equal(hooks.renderGuardRepoBadgeHtml({ repo_id: '' }), '');
  assert.equal(hooks.renderGuardRepoBadgeHtml({ repo_id: '   ' }), '');
  const longBadge = hooks.renderGuardRepoBadgeHtml({ repo_id: 'services/very-long-subrepo-identifier' });
  assert.ok(longBadge.includes('title="services/very-long-subrepo-identifier"'));
  assert.ok(longBadge.includes('shrink-0'));

  hooks.state.wsHarvestAuditModalWsId = 'WS-EDGE';
  hooks.state.wsHarvestAuditById['WS-EDGE'] = {
    workspace_id: 'WS-EDGE',
    level: 'OK',
    pending_dispatched_drafts: 0,
    awaiting_review_drafts: 0,
    checks: [{ key: 'governance_guards', title: '共享规程与托管门禁', status: 'OK', summary: 'ok', details: [] }],
  };
  hooks.state.wsGovernanceById['WS-EDGE'] = {
    workspace_id: 'WS-EDGE',
    governance_policy_revision: 4,
    bindings: [
      {
        profile_name: 'Rust',
        profile_slug: 'rust-workspace',
        effective_revision: 3,
        version_mode: 'FOLLOW_LATEST',
        update_available: false,
        latest_revision: 3,
        profile_enabled: true,
        available_guard_rules: [
          {
            rule_id: 'rust-fmt',
            enforcement: 'REQUIRED',
            cwd_scope: 'DATA_REPO',
            repo_selector: 'services/api',
          },
          {
            rule_id: 'root-check',
            enforcement: 'ADVISORY',
            cwd_scope: 'DATA_ROOT',
            repo_selector: null,
          },
        ],
      },
    ],
    effective_policy: {
      compiled_hash: 'deadbeef12',
      t0_compiled_anchor: '[T0]',
      guard_rules: [
        {
          rule_id: 'rust-fmt',
          enforcement: 'REQUIRED',
          cwd_scope: 'DATA_REPO',
          repo_selector: 'services/api',
        },
        {
          rule_id: 'container-check',
          enforcement: 'ADVISORY',
          cwd_scope: 'DATA_ROOT',
          repo_selector: null,
        },
      ],
    },
    latest_guard_runs: [
      { rule_id: 'stale-gov', status: 'FAILED', enforcement: 'REQUIRED', repo_id: 'old-repo', duration_ms: 5 },
    ],
  };
  hooks.state.wsManualGuardRunsByWs['WS-EDGE'] = {
    guard_runs: [
      null,
      'invalid-entry',
      [],
      {
        rule_id: 'rust-fmt',
        rule_name: 'Rust fmt A',
        enforcement: 'REQUIRED',
        status: 'PASSED',
        exit_code: 0,
        duration_ms: 11,
        repo_id: 'repo-alpha',
        matched_files: ['src/lib.rs', 42],
        output_tail_redacted: '',
      },
      {
        rule_id: 'rust-fmt',
        rule_name: 'Rust fmt B',
        enforcement: 'REQUIRED',
        status: 'FAILED',
        exit_code: 1,
        duration_ms: 19,
        repo_id: '   ',
        matched_files: [],
        output_tail_redacted: 'err',
      },
    ],
  };
  hooks.renderHarvestAuditModal('WS-EDGE');
  const edgeAuditHtml = domById.get('harvest-audit-modal-body').innerHTML;
  assert.ok(edgeAuditHtml.includes('repo: repo-alpha'));
  assert.equal(edgeAuditHtml.includes('stale-gov'), false, 'wsManualGuardRunsByWs must take precedence over latest_guard_runs');
  assert.equal((edgeAuditHtml.match(/repo: /g) || []).length, 1, 'whitespace-only repo_id must omit badge');

  // 3. P2-6: compact read-only cwd_scope / repo_selector in Context Drawer (zero controls!) & Patch Governance
  const roHtml = hooks.renderContextDrawerGovernanceReadOnlyHtml('WS-EDGE');
  assert.ok(roHtml.includes('rust-fmt[REQUIRED · DATA_REPO:services/api]'));
  assert.ok(roHtml.includes('container-check[ADVISORY · DATA_ROOT]'));
  assert.equal(/<(button|input|select|textarea)\b/i.test(roHtml), false);

  hooks.state.pwGovBindings = hooks.state.wsGovernanceById['WS-EDGE'].bindings;
  hooks.renderPwGovernanceSection();
  const pwHtml = domById.get('pw-gov-bindings-list').innerHTML;
  assert.ok(pwHtml.includes('rust-fmt (REQUIRED · DATA_REPO:services/api)'));
  assert.ok(pwHtml.includes('root-check (ADVISORY · DATA_ROOT)'));

  // 4. P2-4: cwd_scope normalization & repo_selector disabled/cleared when switching off DATA_REPO
  assert.equal(hooks.normalizeGuardCwdScope('invalid'), 'DATA_REPO');
  assert.equal(hooks.normalizeGuardCwdScope('data_root'), 'DATA_ROOT');
  await hooks.openGovernanceProfileModal(null);
  await domById.get('gp-add-guard-btn').click();
  const listEl = domById.get('gp-guards-list');
  const selInpBefore = listEl.querySelector('[data-gp-g-field="repo_selector"]');
  assert.equal(selInpBefore.disabled, false);
  hooks.state.govEditorState.guards[0].repo_selector = 'services/api';
  const scopeSel = listEl.querySelector('[data-gp-g-field="cwd_scope"]');
  scopeSel.value = 'DATA_ROOT';
  await listEl.dispatchEvent({ type: 'change', target: scopeSel });
  assert.equal(hooks.state.govEditorState.guards[0].cwd_scope, 'DATA_ROOT');
  assert.equal(hooks.state.govEditorState.guards[0].repo_selector, null);
  const selInpDisabled = listEl.querySelector('[data-gp-g-field="repo_selector"]');
  assert.equal(selInpDisabled.disabled, true);

  domById.get('gp-slug').value = 'norm-scope-prof';
  domById.get('gp-name').value = 'Normalized Scope Profile';
  hooks.state.govEditorState.guards[0].command = 'echo ok';
  hooks.state.govEditorState.guards[0].cwd_scope = 'UNKNOWN_LEGACY';
  hooks.state.govEditorState.guards[0].repo_selector = 'legacy-repo';
  await domById.get('gov-profile-form').dispatchEvent({ type: 'submit', target: domById.get('gov-profile-form') });
  assert.equal(createdPayloads.length, 1);
  assert.equal(createdPayloads[0].spec.guard_rules[0].cwd_scope, 'DATA_REPO');
  assert.equal(createdPayloads[0].spec.guard_rules[0].repo_selector, 'legacy-repo');

  // 5. P2-5: closeModal preserves submitting=true and cancels slow openGovPromoteModal race + scrollTop reset after openModal
  hooks.state.govEditorState.submitting = true;
  hooks.closeModal('gov-profile-modal');
  assert.equal(hooks.state.govEditorState.submitting, true, 'closeModal must not reset in-flight editor submitting flag');
  hooks.state.govEditorState.submitting = false;

  hooks.state.govPromoteState.submitting = true;
  hooks.closeModal('gov-promote-modal');
  assert.equal(hooks.state.govPromoteState.submitting, true, 'closeModal must not reset in-flight promote submitting flag');
  hooks.state.govPromoteState.submitting = false;

  hooks.state.governanceProfiles = [];
  deferProfilesFetch = true;
  const promotePromise = hooks.openGovPromoteModal('WS-SLOW');
  assert.equal(typeof resolveProfilesSlow, 'function');
  hooks.closeModal('gov-promote-modal');
  resolveProfilesSlow([{ profile_id: 'gp-1', slug: 's1', name: 'S1', revision: 1, enabled: true }]);
  await promotePromise;
  deferProfilesFetch = false;
  assert.equal(domById.get('gov-promote-modal').classList.contains('hidden'), true, 'cancelled promote open must not resurrect modal');

  // Reopen cleanly with cached profiles -> scrollTop resets, invalidates preview, and gpm-guard-cwd change invalidates preview
  domById.get('gpm-modal-body').scrollTop = 240;
  await hooks.openGovPromoteModal('WS-CACHED');
  assert.equal(domById.get('gov-promote-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('gpm-modal-body').scrollTop, 0);
  hooks.state.govPromoteState.preview = { duplicate: false };
  domById.get('gpm-apply-btn').disabled = false;
  domById.get('gpm-guard-cwd').value = 'DATA_ROOT';
  await domById.get('gpm-guard-cwd').dispatchEvent({ type: 'change', target: domById.get('gpm-guard-cwd') });
  assert.equal(hooks.state.govPromoteState.preview, null);
  assert.equal(domById.get('gpm-apply-btn').disabled, true);
  domById.get('gpm-section-select').value = 'guard_rules';
  domById.get('gpm-guard-cwd').value = 'WEIRD';
  assert.equal(hooks.buildGovPromotePayload(true).payload.guard_rule.cwd_scope, 'DATA_REPO');
});

test('scheme A: renderTurnGuardEvidenceHtml counts executed denominator, sorts failures first, and collapses skipped rules', () => {
  const { hooks } = createGovernanceHarness();
  const lc = hooks.state.liveConsole;
  lc._openTurnGuards = {};
  lc._openTurnGuardsSkipped = {};

  const mkSkip = id => ({
    rule_id: id,
    rule_name: `Skip ${id}`,
    enforcement: 'REQUIRED',
    status: 'SKIPPED_NO_MATCH',
    duration_ms: 0,
    output_tail_redacted: 'no writable data repos matched rule/file_globs',
  });
  const mixedRuns = [
    mkSkip('fe-syntax-and-tests'),
    mkSkip('fe-csp-inline-scan'),
    {
      rule_id: 'go-fmt-check',
      rule_name: 'Go 代码格式检查',
      enforcement: 'REQUIRED',
      status: 'PASSED',
      exit_code: 0,
      duration_ms: 337,
      repo_id: 'magicrunner',
      output_tail_redacted: 'Code is properly formatted.',
    },
    {
      rule_id: 'go-unit-tests',
      rule_name: 'Go 全量单元测试',
      enforcement: 'ADVISORY',
      status: 'FAILED',
      exit_code: 2,
      duration_ms: 13,
      repo_id: 'magicrunner',
      output_tail_redacted: "make: *** No rule to make target 'test'.  Stop.",
    },
    mkSkip('web-node-check-test'),
    mkSkip('rust-fmt'),
    mkSkip('rust-clippy'),
    mkSkip('rust-lib-unit'),
  ];
  const html = hooks.renderTurnGuardEvidenceHtml(mixedRuns, 144, lc);
  assert.ok(html.includes('门禁 1/2 通过 · 1 项 ADVISORY 告警（6 项未命中跳过）'));
  assert.ok(html.includes('data-turn-guards-skipped="144"'));
  assert.ok(!html.includes('data-turn-guards-skipped="144" open'));
  assert.ok(html.includes('未命中 / 跳过规则（6 项）'));
  assert.ok(html.includes('+2'), 'preview tags cap at 4 with +2 overflow');
  assert.ok(!html.includes('<pre class="gov-guard-tail">no writable data repos matched rule/file_globs</pre>'));
  assert.ok(html.includes('no writable data repos matched rule/file_globs'));
  assert.ok(
    html.indexOf('go-unit-tests') < html.indexOf('go-fmt-check'),
    'ADVISORY FAILED card must sort before PASSED card'
  );

  // Explicit _openTurnGuardsSkipped state opens nested details and changes render sig
  const turnMock = {
    turnIndex: 144,
    completed: true,
    assistantText: 'ok',
    userText: 'run',
    execIds: [],
    attachments: [],
    appendedPrompts: [],
    planEntries: [],
    guardRuns: mixedRuns,
  };
  const sigClosed = hooks.computeAcpTurnRenderSig(turnMock, lc, { workspace_id: 'WS-G' }, new Map());
  lc._openTurnGuardsSkipped[144] = true;
  const sigOpen = hooks.computeAcpTurnRenderSig(turnMock, lc, { workspace_id: 'WS-G' }, new Map());
  assert.notEqual(sigOpen, sigClosed, 'computeAcpTurnRenderSig must reflect _openTurnGuardsSkipped changes');
  const htmlSkippedOpen = hooks.renderTurnGuardEvidenceHtml(mixedRuns, 144, lc);
  assert.ok(htmlSkippedOpen.includes('data-turn-guards-skipped="144" open'));

  // REQUIRED failure + SKIPPED_UNSUPPORTED_PLATFORM uses generic 跳过 suffix
  const reqMixed = [
    { rule_id: 'p1', rule_name: 'Pass', enforcement: 'REQUIRED', status: 'PASSED', duration_ms: 10 },
    { rule_id: 'f1', rule_name: 'Fail', enforcement: 'REQUIRED', status: 'FAILED', exit_code: 1, duration_ms: 20 },
    { rule_id: 's1', rule_name: 'PlatSkip', enforcement: 'REQUIRED', status: 'SKIPPED_UNSUPPORTED_PLATFORM', duration_ms: 0 },
  ];
  const reqHtml = hooks.renderTurnGuardEvidenceHtml(reqMixed, 2, lc);
  assert.ok(reqHtml.includes('门禁拦截 1 项 REQUIRED 失败 (1/2 通过)（1 项跳过）'));

  // All skipped (executed === 0) shows 0 项命中 and defaults skipped details open
  const allSkipHtml = hooks.renderTurnGuardEvidenceHtml([mkSkip('a'), mkSkip('b')], 3, lc);
  assert.ok(allSkipHtml.includes('门禁 0 项命中（2 项未命中跳过）'));
  assert.ok(allSkipHtml.includes('data-turn-guards-skipped="3" open'));
});

test('scheme A composable governance: repo_marker_files, Layer 2 guard overrides/extra guards, and read-only drawer hint', async () => {
  const { hooks, domById } = createGovernanceHarness();

  // 1. Profile editor guard rows include repo_marker_files and disable it only for WORKSPACE scope
  hooks.state.govEditorState = {
    mode: 'edit',
    profileId: 'gov-rust-workspace',
    guards: [
      {
        rule_id: 'go-fmt',
        name: 'Go fmt',
        cwd_scope: 'DATA_REPO',
        repo_selector: 'magic*,!magicwebportal',
        repo_marker_files: ['go.mod'],
        file_globs: ['**/*.go'],
        command: 'make fmt-check',
        enforcement: 'REQUIRED',
        auto_run: true,
        timeout_secs: 60,
        platforms: [],
        required_tools: [],
      },
      {
        rule_id: 'ws-doc',
        name: 'WS doc',
        cwd_scope: 'WORKSPACE',
        repo_selector: null,
        repo_marker_files: ['should-be-cleared'],
        file_globs: ['docs/**'],
        command: 'echo ok',
        enforcement: 'ADVISORY',
        auto_run: true,
        timeout_secs: 60,
        platforms: [],
        required_tools: [],
      },
    ],
  };
  hooks.renderGovEditorGuardRows();
  const gpListHtml = domById.get('gp-guards-list').innerHTML;
  assert.ok(gpListHtml.includes('data-gp-g-field="repo_marker_files"'));
  assert.ok(gpListHtml.includes('go.mod'));
  assert.ok(gpListHtml.includes('magic*,!magicwebportal'));
  assert.ok(gpListHtml.includes('disabled'));
  assert.ok(!/<[a-z][^>]*\son[a-z]+\s*=/i.test(gpListHtml), 'zero inline handlers in guard editor');

  // 2. Patch workspace Layer 2 guard_overrides & extra_guard_rules hydration, rendering, and serialization
  hooks.hydratePatchGovernanceState({
    governance_policy_revision: 3,
    bindings: [
      {
        profile_id: 'gov-go-web-makefile',
        profile_slug: 'go-web-makefile',
        profile_name: 'Go + Web',
        profile_enabled: true,
        version_mode: 'FOLLOW_LATEST',
        latest_revision: 3,
        effective_revision: 3,
        enabled: true,
        disabled_guard_rule_ids: [],
        extra_charter_rules: [],
        guard_overrides: [
          {
            rule_id: 'go-unit-tests',
            repo_selector: '!magicwebportal',
            repo_marker_files: ['go.mod'],
            enforcement: 'REQUIRED',
          },
        ],
        extra_guard_rules: [
          {
            rule_id: 'portal-lint',
            name: 'Portal lint',
            cwd_scope: 'DATA_REPO',
            repo_selector: 'magicwebportal',
            repo_marker_files: ['package.json'],
            file_globs: ['src/**'],
            command: 'make lint',
            enforcement: 'REQUIRED',
            auto_run: true,
            timeout_secs: 120,
          },
        ],
        available_guard_rules: [
          {
            rule_id: 'go-unit-tests',
            name: 'Go unit tests',
            enforcement: 'ADVISORY',
            auto_run: true,
            cwd_scope: 'DATA_REPO',
            repo_marker_files: ['go.mod'],
            file_globs: ['**/*.go', 'Makefile'],
          },
        ],
        sort_order: 1,
      },
    ],
  });
  hooks.renderPwGovernanceSection();
  const pwHtml = domById.get('pw-gov-bindings-list').innerHTML;
  assert.ok(pwHtml.includes('Layer 2 覆写共享 Guard (1) / 追加工作区私有 Guard (1)'));
  assert.ok(pwHtml.includes('!magicwebportal'));
  assert.ok(pwHtml.includes('portal-lint'));
  assert.ok(pwHtml.includes('marker=go.mod'));
  assert.ok(!/<[a-z][^>]*\son[a-z]+\s*=/i.test(pwHtml), 'zero inline handlers in Layer 2 binding section');

  const payload = hooks.buildPwGovBindingsPayload();
  assert.equal(payload.length, 1);
  assert.deepEqual(plain(payload[0].guard_overrides), [
    {
      rule_id: 'go-unit-tests',
      repo_selector: '!magicwebportal',
      repo_marker_files: ['go.mod'],
      enforcement: 'REQUIRED',
    },
  ]);
  assert.equal(payload[0].extra_guard_rules.length, 1);
  assert.equal(payload[0].extra_guard_rules[0].rule_id, 'portal-lint');
  assert.deepEqual(plain(payload[0].extra_guard_rules[0].repo_marker_files), ['package.json']);

  // 3. Read-only context drawer displays playbook path, markers, and override counts with zero interactive controls
  hooks.state.wsGovernanceById['WS-L2'] = {
    governance_policy_revision: 3,
    bindings: [
      {
        profile_name: 'Go + Web',
        profile_slug: 'go-web-makefile',
        effective_revision: 3,
        version_mode: 'FOLLOW_LATEST',
        guard_overrides: payload[0].guard_overrides,
        extra_guard_rules: payload[0].extra_guard_rules,
      },
    ],
    effective_policy: {
      compiled_hash: 'abcdef1234567890',
      t0_compiled_anchor: '[T0 Policy (rev=3 · go-web-makefile)]',
      guard_rules: [
        {
          rule_id: 'go-unit-tests',
          enforcement: 'REQUIRED',
          cwd_scope: 'DATA_REPO',
          repo_selector: '!magicwebportal',
          repo_marker_files: ['go.mod'],
        },
      ],
    },
  };
  const drawerHtml = hooks.renderContextDrawerGovernanceReadOnlyHtml('WS-L2');
  assert.ok(drawerHtml.includes('_effective_playbook.md'));
  assert.ok(drawerHtml.includes('L2覆写:1/私有:1'));
  assert.ok(drawerHtml.includes('marker=go.mod'));
  assert.ok(!/<(button|input|select|textarea)\b/i.test(drawerHtml), 'context drawer must stay strictly read-only');

  // 4. F-07 & F-05: stale override displays explicit missing option, scope-aware disabling works on overrides
  //    and extra_guard_rules, and cross-binding egAdd allocates unique ws-guard-1 / ws-guard-2 IDs.
  hooks.hydratePatchGovernanceState({
    governance_policy_revision: 4,
    bindings: [
      {
        profile_id: 'gov-a',
        profile_slug: 'prof-a',
        profile_name: 'Prof A',
        profile_enabled: true,
        version_mode: 'FOLLOW_LATEST',
        latest_revision: 2,
        effective_revision: 2,
        enabled: true,
        disabled_guard_rule_ids: [],
        extra_charter_rules: [],
        guard_overrides: [
          {
            rule_id: 'removed-guard',
            repo_selector: 'magic*',
            repo_marker_files: ['go.mod'],
          },
          {
            rule_id: 'root-guard',
            repo_selector: 'should-hide',
            repo_marker_files: ['Cargo.toml'],
          },
          {
            rule_id: 'ws-guard',
            repo_selector: 'should-hide-2',
            repo_marker_files: ['should-hide.txt'],
          },
        ],
        extra_guard_rules: [
          {
            rule_id: 'eg-root',
            name: 'EG root',
            cwd_scope: 'DATA_ROOT',
            repo_selector: 'hidden-sel',
            repo_marker_files: ['go.work'],
            file_globs: [],
            command: 'echo root',
            enforcement: 'ADVISORY',
            auto_run: true,
            timeout_secs: 60,
          },
          {
            rule_id: 'eg-ws',
            name: 'EG ws',
            cwd_scope: 'WORKSPACE',
            repo_selector: 'hidden-sel-2',
            repo_marker_files: ['hidden.mk'],
            file_globs: [],
            command: 'echo ws',
            enforcement: 'ADVISORY',
            auto_run: true,
            timeout_secs: 60,
          },
        ],
        available_guard_rules: [
          { rule_id: 'root-guard', name: 'Root', enforcement: 'REQUIRED', auto_run: true, cwd_scope: 'DATA_ROOT', file_globs: [] },
          { rule_id: 'ws-guard', name: 'WS', enforcement: 'REQUIRED', auto_run: true, cwd_scope: 'WORKSPACE', file_globs: [] },
        ],
        sort_order: 1,
      },
      {
        profile_id: 'gov-b',
        profile_slug: 'prof-b',
        profile_name: 'Prof B',
        profile_enabled: true,
        version_mode: 'FOLLOW_LATEST',
        latest_revision: 1,
        effective_revision: 1,
        enabled: true,
        disabled_guard_rule_ids: [],
        extra_charter_rules: [],
        guard_overrides: [],
        extra_guard_rules: [],
        available_guard_rules: [],
        sort_order: 2,
      },
    ],
  });
  hooks.renderPwGovernanceSection();
  const pwListEl = domById.get('pw-gov-bindings-list');
  const staleHtml = pwListEl.innerHTML;
  assert.ok(staleHtml.includes('value="removed-guard" selected'));
  assert.ok(staleHtml.includes('已在当前规程版本移除'));
  assert.ok(!staleHtml.includes('should-hide'));
  assert.ok(!staleHtml.includes('hidden-sel'));
  assert.ok(!staleHtml.includes('hidden.mk'));

  const ov0Sel = pwListEl.querySelector('[data-pw-gov-ov-field="rule_id"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  assert.ok(ov0Sel);
  const ov0Repo = pwListEl.querySelector('[data-pw-gov-ov-field="repo_selector"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  const ov0Mk = pwListEl.querySelector('[data-pw-gov-ov-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  assert.equal(ov0Repo.disabled, true);
  assert.equal(ov0Mk.disabled, true);

  const ov1Repo = pwListEl.querySelector('[data-pw-gov-ov-field="repo_selector"][data-pw-gov-idx="0"][data-pw-gov-oidx="1"]');
  const ov1Mk = pwListEl.querySelector('[data-pw-gov-ov-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-oidx="1"]');
  assert.equal(ov1Repo.disabled, true);
  assert.equal(ov1Mk.disabled, false);

  const ov2Repo = pwListEl.querySelector('[data-pw-gov-ov-field="repo_selector"][data-pw-gov-idx="0"][data-pw-gov-oidx="2"]');
  const ov2Mk = pwListEl.querySelector('[data-pw-gov-ov-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-oidx="2"]');
  assert.equal(ov2Repo.disabled, true);
  assert.equal(ov2Mk.disabled, true);

  const eg0Repo = pwListEl.querySelector('[data-pw-gov-eg-field="repo_selector"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]');
  const eg0Mk = pwListEl.querySelector('[data-pw-gov-eg-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]');
  assert.equal(eg0Repo.disabled, true);
  assert.equal(eg0Mk.disabled, false);

  const eg1Repo = pwListEl.querySelector('[data-pw-gov-eg-field="repo_selector"][data-pw-gov-idx="0"][data-pw-gov-eidx="1"]');
  const eg1Mk = pwListEl.querySelector('[data-pw-gov-eg-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-eidx="1"]');
  assert.equal(eg1Repo.disabled, true);
  assert.equal(eg1Mk.disabled, true);

  // Switching eg0 cwd_scope to WORKSPACE disables its marker field after re-render.
  const eg0Scope = pwListEl.querySelector('[data-pw-gov-eg-field="cwd_scope"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]');
  eg0Scope.value = 'WORKSPACE';
  await pwListEl.dispatchEvent({ type: 'change', target: eg0Scope });
  assert.equal(
    pwListEl.querySelector('[data-pw-gov-eg-field="repo_marker_files"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]').disabled,
    true
  );

  // Payload strips disallowed override fields for DATA_ROOT/WORKSPACE targets.
  const strippedPayload = hooks.buildPwGovBindingsPayload();
  assert.equal(strippedPayload[0].guard_overrides[1].repo_selector, undefined);
  assert.deepEqual(plain(strippedPayload[0].guard_overrides[1].repo_marker_files), ['Cargo.toml']);
  assert.equal(strippedPayload[0].guard_overrides[2].repo_selector, undefined);
  assert.equal(strippedPayload[0].guard_overrides[2].repo_marker_files, undefined);

  // Cross-binding egAdd allocates unique ws-guard-1 and ws-guard-2.
  const egAdd0 = pwListEl.querySelector('[data-pw-gov-eg-add="0"]');
  await pwListEl.dispatchEvent({ type: 'click', target: egAdd0 });
  const egAdd1 = pwListEl.querySelector('[data-pw-gov-eg-add="1"]');
  await pwListEl.dispatchEvent({ type: 'click', target: egAdd1 });
  assert.equal(hooks.state.pwGovBindings[0].extra_guard_rules.at(-1).rule_id, 'ws-guard-1');
  assert.equal(hooks.state.pwGovBindings[1].extra_guard_rules.at(-1).rule_id, 'ws-guard-2');

  // Removing stale override clears the deadlock.
  const rm0 = pwListEl.querySelector('[data-pw-gov-ov-remove="0:0"]');
  await pwListEl.dispatchEvent({ type: 'click', target: rm0 });
  assert.ok(!pwListEl.innerHTML.includes('已在当前规程版本移除'));
});

test('resources audit regressions: gov fail-closed edit, brace globs, full promote guard fields, and toggle lock', async () => {
  let rejectDetail = true;
  let toggleCalls = 0;
  let resolveToggle = null;
  const { hooks, domById } = createGovernanceHarness({
    getGovernanceProfile: async id => {
      if (rejectDetail) throw new Error('boom 500');
      return {
        profile: {
          profile_id: id,
          slug: 'rust-workspace',
          name: 'Rust',
          category: 'STACK',
          enabled: true,
          revision: 2,
          spec: { guard_rules: [] },
        },
        bound_workspaces: [],
        revisions: [],
      };
    },
    toggleGovernanceProfile: async () => {
      toggleCalls += 1;
      return new Promise(resolve => {
        resolveToggle = resolve;
      });
    },
  });
  await hooks.refreshData();

  // 1. Fail-closed on getGovernanceProfile error
  await hooks.openGovernanceProfileModal('gov-core-engineering');
  assert.equal(hooks.state.govEditorState.loading, false);
  assert.ok(String(hooks.state.govEditorState.loadError || '').includes('boom 500'));
  assert.equal(domById.get('gp-submit-btn').disabled, true);
  assert.equal(domById.get('gp-toggle-enable-btn').disabled, true);
  assert.equal(domById.get('gp-delete-btn').disabled, true);
  assert.equal(domById.get('gp-delete-conflict-box').classList.contains('hidden'), false);
  rejectDetail = false;

  // 2. Brace-aware file_globs in #gov-profile-modal
  await hooks.openGovernanceProfileModal(null);
  await domById.get('gp-add-guard-btn').click();
  const listEl = domById.get('gp-guards-list');
  const globsInp = listEl.querySelector('[data-gp-g-field="file_globs"]');
  globsInp.value = 'frontend/**/*.{js,mjs}, src/{a,b}.rs';
  await listEl.dispatchEvent({ type: 'input', target: globsInp });
  assert.deepEqual(plain(hooks.state.govEditorState.guards[0].file_globs), [
    'frontend/**/*.{js,mjs}',
    'src/{a,b}.rs',
  ]);

  // 3. Full guard fields & brace-aware globs in #gov-promote-modal
  await hooks.openGovPromoteModal('WS-PROMOTE');
  domById.get('gpm-section-select').value = 'guard_rules';
  domById.get('gpm-guard-id').value = 'fe-check';
  domById.get('gpm-guard-cmd').value = 'node test.mjs';
  domById.get('gpm-guard-globs').value = 'frontend/**/*.{js,mjs}';
  domById.get('gpm-guard-repo-selector').value = 'web*';
  domById.get('gpm-guard-repo-markers').value = 'package.json';
  domById.get('gpm-guard-timeout').value = '240';
  domById.get('gpm-guard-platforms').value = 'linux, macos';
  domById.get('gpm-guard-required-tools').value = 'node';
  domById.get('gpm-guard-autorun').checked = false;
  const built = hooks.buildGovPromotePayload(true);
  assert.deepEqual(plain(built.payload.guard_rule.file_globs), ['frontend/**/*.{js,mjs}']);
  assert.equal(built.payload.guard_rule.repo_selector, 'web*');
  assert.deepEqual(plain(built.payload.guard_rule.repo_marker_files), ['package.json']);
  assert.equal(built.payload.guard_rule.timeout_secs, 240);
  assert.deepEqual(plain(built.payload.guard_rule.platforms), ['linux', 'macos']);
  assert.deepEqual(plain(built.payload.guard_rule.required_tools), ['node']);
  assert.equal(built.payload.guard_rule.auto_run, false);

  // 4. Card [data-gov-toggle] single-flight lock
  hooks.renderGovernanceProfilesGrid();
  const grid = domById.get('gov-profiles-grid');
  const toggleBtn = grid.querySelector('[data-gov-toggle]');
  assert.ok(toggleBtn);
  const p1 = grid.dispatchEvent({ type: 'click', target: toggleBtn });
  const p2 = grid.dispatchEvent({ type: 'click', target: toggleBtn });
  assert.equal(toggleCalls, 1, 'concurrent toggle clicks must be deduplicated');
  resolveToggle({ synced_workspaces: [], pinned_workspace_count: 0 });
  await Promise.all([p1, p2]);
  assert.equal(hooks.state._govToggleInFlight.size, 0);

  // 5. formatGovHotSyncToast falls back to affected_workspaces pinned count when field omitted
  const toastInfo = hooks.formatGovHotSyncToast('已沉淀', {
    synced_workspaces: [],
    affected_workspaces: [{ version_mode: 'PINNED_REVISION' }],
  });
  assert.ok(toastInfo.text.includes('锁定版本跳过 1'));
});

test('RCY-399FCA66843D F-01: closing gov-profile-modal during in-flight submit/toggle never permanently locks submitting', async () => {
  let resolveUpdate = null;
  let resolveToggle = null;
  let createCalls = 0;
  const { hooks, domById } = createGovernanceHarness({
    updateGovernanceProfile: async () =>
      new Promise(resolve => {
        resolveUpdate = resolve;
      }),
    createGovernanceProfile: async payload => {
      createCalls += 1;
      return { profile_id: 'gov-reopened', revision: 1, ...payload };
    },
    toggleGovernanceProfile: async () =>
      new Promise(resolve => {
        resolveToggle = resolve;
      }),
  });
  await hooks.refreshData();

  // Part A: in-flight form submit closed mid-flight, reopened, then resolved
  await hooks.openGovernanceProfileModal('gov-core-engineering');
  const submitP = domById
    .get('gov-profile-form')
    .dispatchEvent({ type: 'submit', target: domById.get('gov-profile-form') });
  assert.equal(hooks.state.govEditorState.submitting, true);
  hooks.closeModal('gov-profile-modal');
  assert.equal(hooks.state.govEditorState.submitting, true, 'closeModal preserves in-flight submitting');
  await hooks.openGovernanceProfileModal(null);
  assert.equal(domById.get('gp-submit-btn').disabled, true);
  resolveUpdate({ profile: { profile_id: 'gov-core-engineering', revision: 3 }, synced_workspaces: [], pinned_workspace_count: 0 });
  await submitP;
  assert.equal(domById.get('gov-profile-modal').classList.contains('hidden'), false, 'stale resolve must not close reopened modal');
  assert.equal(hooks.state.govEditorState.submitting, false);
  assert.equal(domById.get('gp-submit-btn').disabled, false);

  domById.get('gp-slug').value = 'after-stale-submit';
  domById.get('gp-name').value = 'After Stale Submit';
  await domById
    .get('gov-profile-form')
    .dispatchEvent({ type: 'submit', target: domById.get('gov-profile-form') });
  assert.equal(createCalls, 1, 'reopened create modal must submit normally after stale update finishes');

  // Part B: in-flight #gp-toggle-enable-btn closed mid-flight, reopened, then resolved
  await hooks.openGovernanceProfileModal('gov-core-engineering');
  const toggleP = domById.get('gp-toggle-enable-btn').click();
  assert.equal(hooks.state.govEditorState.submitting, true);
  hooks.closeModal('gov-profile-modal');
  await hooks.openGovernanceProfileModal(null);
  assert.equal(domById.get('gp-submit-btn').disabled, true);
  resolveToggle({ profile: { profile_id: 'gov-core-engineering', revision: 4, enabled: false }, synced_workspaces: [], pinned_workspace_count: 0 });
  await toggleP;
  assert.equal(domById.get('gov-profile-modal').classList.contains('hidden'), false);
  assert.equal(hooks.state.govEditorState.submitting, false);
  assert.equal(domById.get('gp-submit-btn').disabled, false);
});

test('Batch 1 P0-1: guard_overrides timeout_secs renders, clamps, and serializes cleanly', () => {
  const { hooks, domById } = createGovernanceHarness();
  hooks.state.pwGovBindings = [
    {
      profile_id: 'gov-rust-workspace',
      profile_slug: 'rust-workspace',
      profile_name: 'Rust 工作区',
      profile_enabled: true,
      version_mode: 'FOLLOW_LATEST',
      pinned_revision: null,
      latest_revision: 1,
      effective_revision: 1,
      update_available: false,
      enabled: true,
      disabled_guard_rule_ids: [],
      extra_charter_rules: [],
      guard_overrides: [
        { rule_id: 'rust-lib-unit', enforcement: 'ADVISORY', timeout_secs: 240 },
        { rule_id: 'rust-fmt', timeout_secs: 5 },
      ],
      extra_guard_rules: [
        {
          rule_id: 'ws-extra',
          name: 'Extra',
          cwd_scope: 'DATA_REPO',
          repo_selector: null,
          repo_marker_files: [],
          file_globs: ['**/*.rs'],
          command: 'echo ok',
          enforcement: 'ADVISORY',
          auto_run: true,
          timeout_secs: 180,
          platforms: [],
          required_tools: [],
        },
      ],
      available_guard_rules: [
        { rule_id: 'rust-lib-unit', name: 'Unit', cwd_scope: 'DATA_REPO', enforcement: 'REQUIRED' },
        { rule_id: 'rust-fmt', name: 'Fmt', cwd_scope: 'DATA_REPO', enforcement: 'REQUIRED' },
      ],
      sort_order: 1,
    },
  ];
  hooks.renderPwGovernanceSection();
  const listEl = domById.get('pw-gov-bindings-list');
  const ovTsInput = listEl.querySelector('[data-pw-gov-ov-field="timeout_secs"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  assert.ok(ovTsInput, 'guard_overrides timeout_secs input must render');
  assert.equal(ovTsInput.value, '240');
  const egTsInput = listEl.querySelector('[data-pw-gov-eg-field="timeout_secs"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]');
  assert.ok(egTsInput, 'extra_guard_rules timeout_secs input must render');
  assert.equal(egTsInput.value, '180');

  const payload = hooks.buildPwGovBindingsPayload();
  assert.equal(payload[0].guard_overrides[0].timeout_secs, 240);
  assert.equal(payload[0].guard_overrides[1].timeout_secs, undefined, 'out-of-range timeout_secs must be omitted');
  assert.equal(payload[0].extra_guard_rules[0].timeout_secs, 180);

  // Edit via input event
  ovTsInput.value = '300';
  listEl.dispatchEvent({ type: 'input', target: ovTsInput });
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, 300);
  ovTsInput.value = '';
  listEl.dispatchEvent({ type: 'input', target: ovTsInput });
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, undefined);

  // Input does not prematurely clamp DOM value; change clamps and syncs DOM value.
  ovTsInput.value = '5';
  listEl.dispatchEvent({ type: 'input', target: ovTsInput });
  assert.equal(ovTsInput.value, '5');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, undefined);
  listEl.dispatchEvent({ type: 'change', target: ovTsInput });
  assert.equal(ovTsInput.value, '10');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, 10);

  ovTsInput.value = '999';
  listEl.dispatchEvent({ type: 'change', target: ovTsInput });
  assert.equal(ovTsInput.value, '600');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, 600);

  ovTsInput.value = 'abc';
  listEl.dispatchEvent({ type: 'change', target: ovTsInput });
  assert.equal(ovTsInput.value, '');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].guard_overrides[0].timeout_secs, undefined);

  // Extra guard rule timeout_secs: input keeps DOM value, '0' clamps to 10 (not 120), change clamps/resets.
  egTsInput.value = '5';
  listEl.dispatchEvent({ type: 'input', target: egTsInput });
  assert.equal(egTsInput.value, '5');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].extra_guard_rules[0].timeout_secs, 10);
  listEl.dispatchEvent({ type: 'change', target: egTsInput });
  assert.equal(egTsInput.value, '10');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].extra_guard_rules[0].timeout_secs, 10);

  egTsInput.value = '999';
  listEl.dispatchEvent({ type: 'change', target: egTsInput });
  assert.equal(egTsInput.value, '600');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].extra_guard_rules[0].timeout_secs, 600);

  egTsInput.value = '0';
  listEl.dispatchEvent({ type: 'input', target: egTsInput });
  assert.equal(egTsInput.value, '0');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].extra_guard_rules[0].timeout_secs, 10);

  egTsInput.value = '';
  listEl.dispatchEvent({ type: 'change', target: egTsInput });
  assert.equal(egTsInput.value, '120');
  assert.equal(hooks.buildPwGovBindingsPayload()[0].extra_guard_rules[0].timeout_secs, 120);
});

test('RCY-90437D66D8CC F-02: patch-workspace-form submit flushes uncommitted timeout_secs inputs', async () => {
  const wsList = [
    {
      workspace_id: 'WS-FLUSH',
      name: 'Flush Test WS',
      work_dir: 'WS-FLUSH',
      owner_group: 'default',
      common_goal: 'Preserve guard timeout overrides on Enter submit',
      priority: 'P1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      affinity_tags: [],
      routing_keywords: [],
      context_manifest: { metadata_version: 1, features: [], tier2_index_files: [], tier3_archive_files: [], locked_paths: [] },
      process_data_store: { enabled: false },
    },
  ];
  const submittedBindings = [];
  const { hooks, domById } = createGovernanceHarness({
    getWorkspaces: async () => wsList,
    getWorkspaceGovernance: async wsId => ({
      workspace_id: wsId,
      governance_policy_revision: 1,
      bindings: [
        {
          profile_id: 'gov-rust-workspace',
          profile_slug: 'rust-workspace',
          profile_name: 'Rust 工作区',
          profile_enabled: true,
          version_mode: 'FOLLOW_LATEST',
          pinned_revision: null,
          latest_revision: 1,
          effective_revision: 1,
          update_available: false,
          enabled: true,
          disabled_guard_rule_ids: [],
          extra_charter_rules: [],
          guard_overrides: [
            { rule_id: 'rust-lib-unit', enforcement: 'ADVISORY', timeout_secs: 240 },
          ],
          extra_guard_rules: [
            {
              rule_id: 'ws-extra',
              name: 'Extra',
              cwd_scope: 'DATA_REPO',
              repo_selector: null,
              repo_marker_files: [],
              file_globs: ['**/*.rs'],
              command: 'echo ok',
              enforcement: 'ADVISORY',
              auto_run: true,
              timeout_secs: 180,
              platforms: [],
              required_tools: [],
            },
          ],
          available_guard_rules: [
            { rule_id: 'rust-lib-unit', name: 'Unit', cwd_scope: 'DATA_REPO', enforcement: 'REQUIRED' },
          ],
          sort_order: 1,
        },
      ],
    }),
    putWorkspaceGovernanceBindings: async (wsId, payload) => {
      submittedBindings.push({ wsId, payload });
      return {};
    },
  });
  await hooks.refreshData();
  hooks.openPatchWorkspaceModal('WS-FLUSH');
  await new Promise(r => setTimeout(r, 10));

  const listEl = domById.get('pw-gov-bindings-list');
  const formEl = domById.get('patch-workspace-form');
  const ovTsInput = listEl.querySelector('[data-pw-gov-ov-field="timeout_secs"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  const egTsInput = listEl.querySelector('[data-pw-gov-eg-field="timeout_secs"][data-pw-gov-idx="0"][data-pw-gov-eidx="0"]');
  assert.ok(ovTsInput && egTsInput);

  // Simulate typing out-of-range values and pressing Enter (input only, NO change event).
  ovTsInput.value = '5';
  listEl.dispatchEvent({ type: 'input', target: ovTsInput });
  egTsInput.value = '999';
  listEl.dispatchEvent({ type: 'input', target: egTsInput });
  assert.equal(ovTsInput.value, '5');
  assert.equal(egTsInput.value, '999');

  await formEl.dispatchEvent({ type: 'submit', target: formEl });
  assert.equal(ovTsInput.value, '10', 'submit must flush and clamp guard_overrides timeout_secs DOM value');
  assert.equal(egTsInput.value, '600', 'submit must flush and clamp extra_guard_rules timeout_secs DOM value');
  assert.equal(submittedBindings.length, 1);
  assert.equal(submittedBindings[0].payload.bindings[0].guard_overrides[0].timeout_secs, 10);
  assert.equal(submittedBindings[0].payload.bindings[0].extra_guard_rules[0].timeout_secs, 600);

  // Reopen modal and submit with ovTsInput > 600 (input only, NO change).
  hooks.openPatchWorkspaceModal('WS-FLUSH');
  await new Promise(r => setTimeout(r, 10));
  const ovTsInput2 = listEl.querySelector('[data-pw-gov-ov-field="timeout_secs"][data-pw-gov-idx="0"][data-pw-gov-oidx="0"]');
  assert.ok(ovTsInput2);
  ovTsInput2.value = '999';
  listEl.dispatchEvent({ type: 'input', target: ovTsInput2 });
  assert.equal(ovTsInput2.value, '999');
  await formEl.dispatchEvent({ type: 'submit', target: formEl });
  assert.equal(ovTsInput2.value, '600');
  assert.equal(submittedBindings.length, 2);
  assert.equal(submittedBindings[1].payload.bindings[0].guard_overrides[0].timeout_secs, 600);
});

test('governance editor and workspace extra guard render empty file_globs warning for DATA_REPO auto_run rules', async () => {
  const { hooks, domById } = createGovernanceHarness({
    getWorkspaces: async () => [
      {
        workspace_id: 'WS-EMPTY-GLOB',
        name: 'Empty Glob WS',
        work_dir: 'WS-EMPTY-GLOB',
        retention_policy: { mode: 'CONTEXT_ONLY' },
        process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR' },
      },
    ],
    getWorkspaceGovernance: async () => ({
      workspace_id: 'WS-EMPTY-GLOB',
      governance_policy_revision: 1,
      bindings: [
        {
          binding_id: 'GBND-1',
          profile_id: 'gov-core',
          profile_slug: 'core-engineering',
          profile_name: '通用研发底座',
          profile_category: 'CORE',
          profile_enabled: true,
          version_mode: 'FOLLOW_LATEST',
          enabled: true,
          disabled_guard_rule_ids: [],
          extra_charter_rules: [],
          guard_overrides: [],
          extra_guard_rules: [
            {
              rule_id: 'unscoped-make-test',
              name: 'unscoped',
              cwd_scope: 'DATA_REPO',
              enforcement: 'ADVISORY',
              auto_run: true,
              file_globs: [],
              command: 'make test',
              timeout_secs: 120,
            },
          ],
          available_guard_rules: [],
        },
      ],
      latest_guard_runs: [],
    }),
  });
  await hooks.refreshData();
  await hooks.openGovernanceProfileModal(null);
  await domById.get('gp-add-guard-btn').click();
  const editorHtml = domById.get('gp-guards-list').innerHTML;
  assert.ok(editorHtml.includes('未配置 file_globs'), 'profile editor must warn on empty DATA_REPO auto_run file_globs');

  hooks.openPatchWorkspaceModal('WS-EMPTY-GLOB');
  await new Promise(r => setTimeout(r, 10));
  const pwHtml = domById.get('pw-gov-bindings-list').innerHTML;
  assert.ok(pwHtml.includes('未配置 file_globs'), 'workspace extra guard must warn on empty DATA_REPO auto_run file_globs');
});

test('Bind-time marker_warnings renders escaped amber banner, keeps modal open, and preserves zero-inline CSP', async () => {
  const wsList = [
    {
      workspace_id: 'WS-MW',
      name: 'Marker Warning Workspace',
      work_dir: 'WS-MW',
      owner_group: 'default',
      common_goal: 'Check marker warnings',
      priority: 'P1',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      affinity_tags: [],
      routing_keywords: [],
      context_manifest: { metadata_version: 1, features: [], tier2_index_files: [], tier3_archive_files: [], locked_paths: [] },
      process_data_store: { enabled: true },
    },
  ];
  const { hooks, domById, toasts } = createGovernanceHarness({
    getWorkspaces: async () => wsList,
    putWorkspaceGovernanceBindings: async (wsId, payload) => ({
      governance: {
        workspace_id: wsId,
        governance_policy_revision: 2,
        bindings: payload.bindings || [],
        effective_policy: { compiled_hash: 'bb11', t0_compiled_anchor: '[T0 Policy]', guard_rules: [] },
        latest_guard_runs: [],
      },
      sync_result: { workspace_id: wsId, status: 'SYNCED', detail: null },
      preflight: null,
      marker_warnings: [
        {
          profile_id: 'gov-frontend-web',
          profile_name: 'TaskFlow 零构建前端质量守卫',
          rule_ids: ['fe-syntax-and-tests', 'fe-csp-inline-scan'],
          expected_markers: ['frontend/tests/run.mjs', 'frontend/index.html'],
          message: '数据目录未命中特征文件 <img src=x onerror=alert(1)>',
          suggested_profile_id: 'gov-node-web-project',
        },
      ],
    }),
  });

  await hooks.refreshData();
  hooks.openPatchWorkspaceModal('WS-MW');
  await new Promise(r => setTimeout(r, 10));
  const addSel = domById.get('pw-gov-add-select');
  addSel.value = 'gov-frontend-web';
  await domById.get('pw-gov-add-btn').click();
  await domById.get('patch-workspace-form').dispatchEvent({ type: 'submit', target: domById.get('patch-workspace-form') });

  assert.equal(
    domById.get('patch-workspace-modal').classList.contains('hidden'),
    false,
    'modal must remain open when marker_warnings are returned'
  );
  const pwSync = domById.get('pw-gov-sync-status');
  assert.ok(pwSync.textContent.includes('检测到 1 项规程目录特征不匹配'));
  assert.ok(pwSync.textContent.includes('gov-node-web-project'));
  assert.ok(pwSync.textContent.includes('frontend/tests/run.mjs'));
  assert.equal(pwSync.innerHTML.includes('<img src=x onerror=alert(1)>'), false, 'marker warning HTML must be escaped');
  assert.equal(/<[^>]*\bon[a-z]+\s*=/i.test(pwSync.innerHTML), false, 'marker warning HTML must stay zero-inline CSP');
  assert.ok(
    toasts.some(t => t.isError && t.msg.includes('规程目录特征不匹配')),
    'warning toast must mention marker mismatch'
  );
});
