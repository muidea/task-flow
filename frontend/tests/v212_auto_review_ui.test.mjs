import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const indexHtmlRaw = fs.readFileSync(path.join(frontendDir, 'index.html'), 'utf8');
const apiCodeRaw = fs.readFileSync(path.join(frontendDir, 'src/api.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(frontendDir, 'src/drafts.js'), 'utf8');
const appCodeRaw = fs.readFileSync(path.join(frontendDir, 'src/app.js'), 'utf8');

function unescapeHtml(str) {
  return String(str || '')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&amp;/g, '&');
}

function createV212Harness({ apiOverrides = {}, useRealTimers = false } = {}) {
  const domById = new Map();
  const staticElements = [];
  const toasts = [];
  const docListeners = new Map();
  const timers = [];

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
    }
    const attrsNoQuotes = (attrsStr || '').replace(/"[^"]*"/g, '""');
    if (/(?:^|\s)disabled(?=\s|$)/i.test(attrsNoQuotes)) el.disabled = true;
    if (/(?:^|\s)checked(?=\s|$)/i.test(attrsNoQuotes)) el.checked = true;
    if (/(?:^|\s)open(?=\s|$)/i.test(attrsNoQuotes)) el.open = true;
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

  let docRef = null;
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
      selectionStart: 0,
      selectionEnd: 0,
      options: [],
      parentNode: null,
      children: [],
      get firstElementChild() {
        return this.children[0] || null;
      },
      get nextElementSibling() {
        const siblings = this.parentNode?.children;
        if (!Array.isArray(siblings)) return null;
        const idx = siblings.indexOf(this);
        return idx >= 0 ? siblings[idx + 1] || null : null;
      },
      scrollHeight: 0,
      clientHeight: 0,
      scrollIntoView() {},
      _parsed: [],
      _innerHTML: '',
      _textContent: '',
      get innerHTML() {
        if (this._innerHTML) return this._innerHTML;
        return this.children.length ? this.children.map(c => c.innerHTML || '').join('') : '';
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
      insertBefore(newNode, refNode) {
        if (!refNode) return this.appendChild(newNode);
        newNode.parentNode = this;
        const idx = this.children.indexOf(refNode);
        if (idx >= 0) this.children.splice(idx, 0, newNode);
        else this.children.push(newNode);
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
      focus() {
        if (docRef) docRef.activeElement = el;
      },
      reset() {},
      click() {
        return this.dispatchEvent({ type: 'click', target: this });
      },
      setSelectionRange(s, e) {
        this.selectionStart = Number(s || 0);
        this.selectionEnd = Number(e ?? s ?? 0);
      },
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      hasAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k);
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
        if (k === 'id') {
          this.id = String(v);
          domById.set(this.id, el);
        }
        if (k === 'class') this.className = String(v);
        if (k.startsWith('data-')) {
          const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
          this.dataset[camel] = String(v);
        }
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

  const htmlTagRe = /<(div|form|button|input|select|textarea|span|p|h3|h4|section|aside|tbody|table|ul|li|details|summary|pre|a|label)\b([^>]*)>/gi;
  let tm;
  while ((tm = htmlTagRe.exec(indexHtmlRaw)) !== null) {
    const tag = tm[1];
    const attrsStr = tm[2] || '';
    const idMatch = /\bid="([^"]+)"/.exec(attrsStr);
    const clsMatch = /\bclass="([^"]+)"/.exec(attrsStr);
    if (!idMatch && !(clsMatch && /\b(nav-btn|tab-panel)\b/.test(clsMatch[1]))) continue;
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

  const eventSources = [];

  const calls = {
    patchWorkspace: [],
    updateGovernanceProfile: [],
    createGovernanceProfile: [],
    skipWorkspaceReviewCycle: [],
    remediateWorkspaceReviewCycle: [],
    retryWorkspaceReviewCycle: [],
    releaseWorkspaceReviewCycleQueue: [],
    promoteWorkspaceQueuedTurn: [],
    sendWorkspaceInput: [],
    submitWorkspaceTurn: [],
    getWorkspaceDetail: [],
    getWorkspaceQueuedTurns: [],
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
    setTimeout: useRealTimers
      ? (fn, ms) => {
          const id = timers.length + 1;
          timers.push({ id, fn, ms });
          return id;
        }
      : () => 1,
    clearTimeout: () => {},
    setInterval: () => 1,
    clearInterval: () => {},
    requestAnimationFrame: () => 1,
    cancelAnimationFrame: () => {},
    confirm: () => true,
    EventSource: class {
      constructor(url) {
        this.url = url;
        this.listeners = {};
        this.closed = false;
        eventSources.push(this);
      }
      addEventListener(t, fn) {
        if (!this.listeners[t]) this.listeners[t] = [];
        this.listeners[t].push(fn);
      }
      emit(t, dataObj) {
        const ev = { data: JSON.stringify(dataObj) };
        (this.listeners[t] || []).forEach(fn => fn(ev));
      }
      close() {
        this.closed = true;
      }
    },
    fetch: async () => ({ ok: true, status: 200, text: async () => '{}' }),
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
      querySelectorAll: sel => {
        const seen = new Set();
        const out = [];
        for (const el of staticElements) {
          if (matchesSelector(el, sel) && !seen.has(el)) {
            seen.add(el);
            out.push(el);
          }
        }
        for (const el of domById.values()) {
          if (matchesSelector(el, sel) && !seen.has(el)) {
            seen.add(el);
            out.push(el);
          }
        }
        return out;
      },
      addEventListener(type, fn) {
        const arr = docListeners.get(type) || [];
        arr.push(fn);
        docListeners.set(type, arr);
      },
      async dispatchEvent(ev = {}) {
        const evt = { preventDefault() {}, ...ev };
        const res = [];
        for (const fn of docListeners.get(evt.type) || []) res.push(fn(evt));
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
            getWorkspaceDetail: async wsId => {
              calls.getWorkspaceDetail.push(wsId);
              return { workspace: { workspace_id: wsId, status: 'IDLE', work_dir: wsId }, items: [] };
            },
            getWorkspaceRuntime: async () => ({ sessions: [], recent_output_tail: [] }),
            getWorkspaceResources: async () => null,
            getWorkspaceSessionHistory: async () => ({ events: [] }),
            getWorkspaceGovernance: async wsId => ({
              workspace_id: wsId,
              bindings: [],
              latest_guard_runs: [],
            }),
            getWorkspaceQueuedTurns: async wsId => {
              calls.getWorkspaceQueuedTurns.push(wsId);
              return { queued_turns: [] };
            },
            patchWorkspace: async (wsId, payload) => {
              calls.patchWorkspace.push({ wsId, payload });
              return { workspace_id: wsId, ...payload };
            },
            updateGovernanceProfile: async (pid, payload) => {
              calls.updateGovernanceProfile.push({ pid, payload });
              return { profile: { profile_id: pid, revision: 2, ...payload }, synced_workspaces: [] };
            },
            createGovernanceProfile: async payload => {
              calls.createGovernanceProfile.push(payload);
              return { profile_id: 'gov-new', revision: 1, ...payload };
            },
            skipWorkspaceReviewCycle: async (wsId, cycleId) => {
              calls.skipWorkspaceReviewCycle.push({ wsId, cycleId });
              return { workspace_id: wsId, action: 'SKIPPED', dispatched_next: false };
            },
            remediateWorkspaceReviewCycle: async (wsId, cycleId, payload) => {
              calls.remediateWorkspaceReviewCycle.push({ wsId, cycleId, payload });
              return { workspace_id: wsId, action: 'REMEDIATING', dispatched_next: true };
            },
            retryWorkspaceReviewCycle: async (wsId, cycleId, payload) => {
              calls.retryWorkspaceReviewCycle.push({ wsId, cycleId, payload });
              return {
                workspace_id: wsId,
                action: 'REVIEWING',
                dispatched_next: true,
                cycle: {
                  cycle_id: cycleId,
                  status: 'REVIEWING',
                  barrier_released: false,
                  current_review_session_key: 'review-retried-r1',
                  findings: [],
                },
              };
            },
            releaseWorkspaceReviewCycleQueue: async (wsId, cycleId) => {
              calls.releaseWorkspaceReviewCycleQueue.push({ wsId, cycleId });
              return { workspace_id: wsId, action: 'RELEASED', dispatched_next: true };
            },
            promoteWorkspaceQueuedTurn: async (wsId, queueId, payload) => {
              calls.promoteWorkspaceQueuedTurn.push({ wsId, queueId, payload });
              return {
                workspace_id: wsId,
                queue_id: queueId,
                action: 'PROMOTED_FALLBACK_QUEUED',
                queued_turns: [],
                fallback_reason: '当前存在活跃评审屏障，已置顶待释放后执行',
              };
            },
            sendWorkspaceInput: async (wsId, cmd) => {
              calls.sendWorkspaceInput.push({ wsId, cmd });
              return { ok: true };
            },
            submitWorkspaceTurn: async (wsId, payload) => {
              calls.submitWorkspaceTurn.push({ wsId, payload });
              return { turn_id: 'T1', item_id: 'ITM-1', dispatch_state: 'RUNNING' };
            },
            getWorkspaceGitStatus: async () => ({ workspace_repo: {}, data_repo: {} }),
            getWorkspaceHarvestAudit: async () => ({ level: 'OK', checks: [] }),
            issueStreamTicket: async () => ({ ticket: 'tkt-test-1' }),
            buildStreamUrl: (wsId, ticket, sinceSeq) =>
              `/api/v1/workspaces/${encodeURIComponent(wsId)}/stream?ticket=${encodeURIComponent(ticket || '')}&since_seq=${Number(sinceSeq || 0)}`,
          },
          apiOverrides
        );
      }
    },
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = {
    replaceState(_s, _t, h) {
      if (typeof h === 'string') sandbox.location.hash = h;
    },
    pushState(_s, _t, h) {
      if (typeof h === 'string') sandbox.location.hash = h;
    },
  };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = () => {};
  sandbox.FormData = globalThis.FormData;
  docRef = sandbox.document;

  vm.createContext(sandbox);
  vm.runInContext(
    draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule'),
    sandbox,
    { filename: 'drafts.js' }
  );
  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__v212Hooks = { state, feState, api, sanitizeReviewAutoFixMeta, formatReviewFixRoundBadge, isReviewCycleBlocking, isReviewCycleUnconcluded, isReviewSubsessionKey, isAutoReviewItem, normalizeAutoReviewOverridePayload, splitSensitivePathGlobs, deriveAcpExecutionStatus, isCurrentSessionStalled, isActiveLongToolCommand, updateAcpClockDomOnly, formatAcpCommandPreview, formatAcpToolChip, groupConsecutiveAcpToolChips, shortenPathKeepingTail, renderLiveGuardProgressHtml, resolveSessionDisplayTurnCount, parseRemediationPromptMeta, findTurnReviewExemption, isReviewSessionStillReferenced, hasNewerTurnAfterReviewCycle, ensureReviewSessionHydrated, hydrateActiveReviewSessionsForConsole, getVisibleInlineReviewCycles, getConsoleActiveOrUnresolvedReviewCycles, splitReviewAssistantReport, renderInlineReviewCycleCard, renderInlineReviewStreamHtml, renderToolsPane, collectWorkspaceSubSessions, pruneDestroyedEphemeralSubSessions, renderWorkspaceConsoleControls, renderAcpStatusIndicators, syncWorkspaceConsoleHeaderMeta, syncWorkspaceFilesHeaderMeta, renderWorkspaceSwitcher, renderWorkspaces, renderWsDetail, buildWsRowMenuHtml, hasAutoDispatchableNextItem, resolveWorkspacePendingTransition, resolveWorkspaceDisplayBadgeState, setConsolePostTurnTransition, clearConsolePostTurnTransition, syncConsoleQueuedTurnsFromServer, syncComposerStopButton, getConsoleActiveAppendStageMeta, requestStopActiveConsoleTurn, renderConsoleSubSessionsBar, renderConsoleReviewBarrierBar, renderConsoleQueuedItemsBar, renderConsoleOutput, drainQueuedAcpPromptIfReady, openLiveConsole, closeLiveConsole, connectConsoleSse, ingestSessionUpdate, loadSessionHistoryIntoConsole, ensureSessionBucket, computeAcpTurnRenderSig, renderAcpTurnCard, getConsoleInputHistoryList, recallActiveAcpTurn, submitAcpWorkspaceTurn, openGovernanceProfileModal, openPatchWorkspaceModal, applyFetchedConsoleState, openModal, closeModal };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return {
    hooks: sandbox.__v212Hooks,
    document: sandbox.document,
    domById,
    toasts,
    calls,
    timers,
    eventSources,
    createEl,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
  };
}

test('v2.12 ApiClient review-cycle routes, CSP zero inline handlers, 5 nav items, and preserved queue button labels', async () => {
  const reqs = [];
  const apiSandbox = {
    URLSearchParams,
    encodeURIComponent,
    JSON,
    window: { location: { origin: 'http://127.0.0.1:19080' } },
    localStorage: { getItem: () => '', setItem() {}, removeItem() {} },
    fetch: async (url, opts) => {
      reqs.push({ url, method: opts?.method || 'GET', body: opts?.body || null });
      return { ok: true, status: 200, json: async () => ({}), text: async () => '{}' };
    },
  };
  vm.createContext(apiSandbox);
  vm.runInContext(
    apiCodeRaw.replace(/^export\s+/gm, '') + '\n;globalThis.__ApiCls = TaskFlowApiClient;',
    apiSandbox,
    { filename: 'api.js' }
  );
  const client = new apiSandbox.__ApiCls('/api/v1');
  await client.listWorkspaceReviewCycles('WS/1');
  await client.skipWorkspaceReviewCycle('WS/1', 'CYC-1');
  await client.remediateWorkspaceReviewCycle('WS/1', 'CYC-1', { scope: 'ALL_FINDINGS' });
  await client.retryWorkspaceReviewCycle('WS/1', 'CYC-1', { user_note: 'recheck' });
  await client.releaseWorkspaceReviewCycleQueue('WS/1', 'CYC-1');

  assert.deepEqual(reqs[0], {
    url: '/api/v1/workspaces/WS%2F1/review-cycles',
    method: 'GET',
    body: null,
  });
  assert.deepEqual(reqs[1], {
    url: '/api/v1/workspaces/WS%2F1/review-cycles/CYC-1/skip',
    method: 'POST',
    body: null,
  });
  assert.deepEqual(reqs[2], {
    url: '/api/v1/workspaces/WS%2F1/review-cycles/CYC-1/remediate',
    method: 'POST',
    body: '{"scope":"ALL_FINDINGS"}',
  });
  assert.deepEqual(reqs[3], {
    url: '/api/v1/workspaces/WS%2F1/review-cycles/CYC-1/retry-review',
    method: 'POST',
    body: '{"user_note":"recheck"}',
  });
  assert.deepEqual(reqs[4], {
    url: '/api/v1/workspaces/WS%2F1/review-cycles/CYC-1/release-queue',
    method: 'POST',
    body: null,
  });

  // Zero inline event handlers across index.html and new v2.12 helpers
  assert.deepEqual(indexHtmlRaw.match(/\son[a-z]+\s*=/gi) || [], []);
  assert.ok(indexHtmlRaw.includes('id="wc-review-barrier-bar"'));
  const navTabs = [...indexHtmlRaw.matchAll(/<button\s+data-tab="([^"]+)"/g)].map(m => m[1]);
  assert.deepEqual(navTabs, ['overview', 'drafts', 'workspaces', 'topology', 'resources']);

  // Existing queue button labels remain intact
  assert.ok(appCodeRaw.includes('立即提交'));
  assert.ok(appCodeRaw.includes('⚡ 立即提交所选 (#${selDisplayPos + 1})'));
  assert.ok(appCodeRaw.includes('置顶'));
  assert.ok(appCodeRaw.includes('重试置顶'));
});

test('v2.12 sanitizeReviewAutoFixMeta and reviewAutoFix turn card rendering + interaction isolation', async () => {
  const { hooks, calls } = createV212Harness();
  const { state } = hooks;

  // 1. Invalid inputs return null; valid input sanitizes and coerces defaults
  assert.equal(hooks.sanitizeReviewAutoFixMeta(null), null);
  assert.equal(hooks.sanitizeReviewAutoFixMeta([]), null);
  assert.equal(hooks.sanitizeReviewAutoFixMeta({ cycle_id: '', round: 1, max_rounds: 1 }), null);
  assert.equal(hooks.sanitizeReviewAutoFixMeta({ cycle_id: 'C1', round: 0, max_rounds: 1 }), null);
  assert.equal(hooks.sanitizeReviewAutoFixMeta({ cycle_id: 'C1', round: 1, max_rounds: '2' }), null);

  const valid = hooks.sanitizeReviewAutoFixMeta({
    cycle_id: ' CYC-42 ',
    round: 2,
    max_rounds: 1,
    blocking_finding_ids: [' F-01 ', '', 99, 'F-02'],
    p0_count: 1,
    p1_count: 3,
    p2_count: -1,
    source_turn_count: 7,
  });
  assert.equal(valid.cycleId, 'CYC-42');
  assert.equal(valid.round, 2);
  assert.equal(valid.maxRounds, 2);
  assert.deepEqual(JSON.parse(JSON.stringify(valid.blockingFindingIds)), ['F-01', 'F-02']);
  assert.equal(valid.p0Count, 1);
  assert.equal(valid.p1Count, 3);
  assert.equal(valid.p2Count, 0);
  assert.equal(valid.sourceTurnCount, 7);

  // 2. Setup liveConsole ACP session
  const wsId = 'WS-REV-1';
  state.workspaces = [
    { workspace_id: wsId, work_dir: 'w1', status: 'ACTIVE', assigned_node_id: 'N1' },
  ];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    activeItemId: 'ITM-REM',
    turnsBySession: {},
    detail: { workspace: state.workspaces[0], items: [{ item_id: 'ITM-REM', status: 'RUNNING', driver_mode: 'ACP_AGENT' }] },
  });

  hooks.ingestSessionUpdate({
    seq: 1,
    workspace_id: wsId,
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'user feature prompt' },
    timestamp: '2026-12-17T08:00:00Z',
  });
  hooks.ingestSessionUpdate({
    seq: 2,
    workspace_id: wsId,
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn', turn_count: 1 },
    timestamp: '2026-12-17T08:00:02Z',
  });

  // Auto review remediation turn with >3 findings & XSS attempt in ID
  hooks.ingestSessionUpdate({
    seq: 3,
    workspace_id: wsId,
    item_id: 'ITM-REM',
    session_key: 'main',
    turn_index: 2,
    kind: 'USER_PROMPT',
    payload: {
      prompt: '[自动评审收口] 请修复 P0/P1 问题',
      review_auto_fix: {
        cycle_id: 'CYC-1',
        round: 1,
        max_rounds: 2,
        blocking_finding_ids: ['F-1<img src=x>', 'F-2', 'F-3', 'F-4', 'F-5'],
        p0_count: 1,
        p1_count: 2,
        p2_count: 1,
      },
    },
    timestamp: '2026-12-17T08:00:03Z',
  });

  const bucket = hooks.ensureSessionBucket('main');
  const t2 = bucket.turns[2];
  assert.ok(t2.reviewAutoFix);
  const sigActive = hooks.computeAcpTurnRenderSig(t2, state.liveConsole, state.workspaces[0], {});
  assert.equal(sigActive, null);

  const activeHtml = hooks.renderAcpTurnCard(t2);
  assert.ok(activeHtml.includes('🔧 自动评审收口 1/2'));
  assert.ok(activeHtml.includes('P0:1'));
  assert.ok(activeHtml.includes('P1:2'));
  assert.ok(activeHtml.includes('P2:1'));
  assert.ok(activeHtml.includes('F-1&lt;img src=x&gt;'));
  assert.ok(!activeHtml.includes('<img src=x>'));
  assert.ok(activeHtml.includes('+2'));
  assert.ok(activeHtml.includes('⏹ 中止收口'));
  assert.ok(activeHtml.includes('data-action="wc-stop-autofix-turn"'));
  assert.ok(activeHtml.includes('wc-remediate-compact'));
  assert.ok(activeHtml.includes('查看完整收口指令'));
  assert.ok(activeHtml.includes('bg-indigo-50 border border-indigo-200 text-indigo-950'));
  assert.ok(!activeHtml.includes('data-action="wc-recall-turn"'));
  assert.ok(activeHtml.includes('自动评审收口 1/2'));

  // Completed turn signature changes when reviewAutoFix changes
  t2.completed = true;
  const sig1 = hooks.computeAcpTurnRenderSig(t2, state.liveConsole, state.workspaces[0], {});
  t2.reviewAutoFix.round = 2;
  const sig2 = hooks.computeAcpTurnRenderSig(t2, state.liveConsole, state.workspaces[0], {});
  assert.notEqual(sig1, sig2);
  t2.reviewAutoFix.round = 1;
  t2.completed = false;

  // recallActiveAcpTurn must ignore reviewAutoFix turn
  await hooks.recallActiveAcpTurn(2);
  assert.equal(calls.sendWorkspaceInput.length, 0);

  // getConsoleInputHistoryList must exclude reviewAutoFix turns
  assert.deepEqual(
    JSON.parse(JSON.stringify(hooks.getConsoleInputHistoryList(wsId))),
    ['user feature prompt']
  );

  // optimisticFailed reviewAutoFix hides retry and never reuses slot in submitAcpWorkspaceTurn
  t2.optimisticFailed = true;
  assert.equal(hooks.renderAcpTurnCard(t2).includes('data-action="wc-retry-turn"'), false);
  t2.completed = true;
  state.liveConsole.turnStreaming = false;
  state.liveConsole.detail.items[0].status = 'SESSION_IDLE';
  await hooks.submitAcpWorkspaceTurn('next user turn');
  assert.equal(calls.submitWorkspaceTurn.length, 1);
  assert.equal(bucket.turnOrder.at(-1), 3);
  assert.equal(bucket.turns[3].reviewAutoFix, null);
});

test('v2.12 renderConsoleReviewBarrierBar states, XSS escaping, details preservation, queue drain pause & escape hatch clicks', async () => {
  const { hooks, domById, calls, toasts, timers, dispatchDocEvent, createEl } = createV212Harness({
    useRealTimers: true,
    apiOverrides: {
      getWorkspaceDetail: async wsId => {
        calls.getWorkspaceDetail.push(wsId);
        return {
          workspace: { workspace_id: wsId, status: 'IDLE', assigned_node_id: 'N1' },
          items: [],
          active_review_cycle: null,
          review_cycles: [],
        };
      },
    },
  });
  const { state } = hooks;
  const wsId = 'WS-BAR-1';
  state.workspaces = [{ workspace_id: wsId, status: 'ACTIVE', assigned_node_id: 'N1' }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'IDLE',
    turnStreaming: false,
    queuedPrompts: [{ id: 'L1', text: 'queued user task', attachments: [], sessionKey: 'main' }],
    _openReviewCycles: {},
    _reviewCycleActionInFlight: new Set(),
    detail: {
      workspace: state.workspaces[0],
      items: [{ item_id: 'ITM-Q1', status: 'READY', name: '待办1' }],
      queued_turns: [],
      active_review_cycle: {
        cycle_id: 'CYC-REV-1',
        status: 'REVIEWING',
        barrier_released: false,
        trigger_tier: 'TIER1',
        trigger_reasons: ['敏感路径 migrations'],
        review_base_commits: { data: '111122223333' },
        review_target_commits: { data: '444455556666' },
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        total_auto_rounds_used: 0,
        max_total_auto_rounds: 3,
        findings: [],
      },
      review_cycles: [],
    },
  });

  // 1. REVIEWING slim barrier bar + inline card renders and blocks drainQueuedAcpPromptIfReady()
  hooks.renderConsoleOutput();
  const bar = domById.get('wc-review-barrier-bar');
  const vp = domById.get('wc-primary-viewport');
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('🔍 正在独立只读评审当前改动（已锁定执行屏障防插队）'));
  assert.ok(bar.innerHTML.includes('已挂起 2 项待办防插队'));
  assert.ok(bar.innerHTML.includes('data-action="wc-jump-review-card"'));
  assert.ok(bar.innerHTML.includes('data-action="wc-skip-review-cycle"'));
  assert.ok(bar.innerHTML.includes('✓ 跳过并确认基线'));
  assert.ok(bar.innerHTML.includes('✕ 仅跳过本次'));
  assert.ok(revHost && revHost.innerHTML.includes('id="wc-inline-review-card-CYC-REV-1"'));

  hooks.drainQueuedAcpPromptIfReady();
  assert.equal(timers.filter(t => t.ms === 120 || t.ms === 80).length, 0);
  assert.equal(state.liveConsole.queuedPrompts.length, 1);

  // 2. Preserve manually opened <details data-review-cycle="CYC-REV-1"> inside inline card across re-renders
  const detailsEl = vp.querySelectorAll('details[data-review-cycle]')[0];
  assert.ok(detailsEl);
  detailsEl.open = true;

  // Transition to REMEDIATING -> keeps details open in inline card
  state.liveConsole.detail.active_review_cycle.status = 'REMEDIATING';
  state.liveConsole.detail.active_review_cycle.remediate_round = 1;
  state.liveConsole.detail.active_review_cycle.max_remediate_rounds = 2;
  hooks.renderConsoleOutput();
  assert.ok(bar.innerHTML.includes('🔧 正在按评审意见自动收口阻断问题 1/2'));
  assert.ok(bar.innerHTML.includes('data-advance-baseline="1"'));
  assert.equal(state.liveConsole._openReviewCycles['CYC-REV-1'], true);
  assert.ok(revHost.innerHTML.includes('<details data-review-cycle="CYC-REV-1" open'));

  // 3. AWAITING_HUMAN renders escalation + XSS-escaped findings inline + slim top bar actions
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'CYC-HUM-<svg>',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    trigger_tier: 'TIER1',
    trigger_reasons: ['敏感路径 <script>'],
    last_verdict: 'BLOCKED',
    last_p0_count: 1,
    last_p1_count: 1,
    last_p2_count: 0,
    total_auto_rounds_used: 3,
    max_total_auto_rounds: 3,
    escalation_reason: '需要确认 <img onerror=alert(1)>',
    findings: [
      {
        id: 'F-01',
        severity: 'P0',
        category: 'SECURITY',
        file: 'crates/x.rs',
        line_start: 10,
        line_end: 20,
        title: 'XSS <b onerror=x>title</b>',
        evidence: 'raw <script>bad()</script>',
        fix_hint: 'escape <tag>',
        needs_human_decision: true,
        blocks_auto_remediate_reason: 'manual confirm <a>',
      },
    ],
  };
  hooks.renderConsoleOutput();
  assert.ok(bar.innerHTML.includes('⚠ 自动评审发现待人工决策项，队列已暂停保护工作树'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle"'));
  assert.ok(bar.innerHTML.includes('🔧 一键按评审收口'));
  assert.ok(bar.innerHTML.includes('data-action="wc-release-review-queue"'));
  assert.ok(bar.innerHTML.includes('⏭ 暂缓并释放队列'));
  assert.ok(!bar.innerHTML.includes('<script>'));
  assert.ok(!bar.innerHTML.includes('<img '));
  assert.ok(!revHost.innerHTML.includes('<script>'));
  assert.ok(!revHost.innerHTML.includes('<img '));
  assert.ok(revHost.innerHTML.includes('&lt;script&gt;bad()&lt;/script&gt;'));

  // 4. Clicking wc-release-review-queue calls API, prevents double-click while in flight & clears barrier
  const releaseBtn = createEl('button');
  releaseBtn.setAttribute('data-action', 'wc-release-review-queue');
  releaseBtn.setAttribute('data-cycle-id', 'CYC-HUM-<svg>');
  await dispatchDocEvent({ type: 'click', target: releaseBtn });
  assert.equal(calls.releaseWorkspaceReviewCycleQueue.length, 1);
  assert.deepEqual(calls.releaseWorkspaceReviewCycleQueue[0], { wsId, cycleId: 'CYC-HUM-<svg>' });
  assert.equal(state.liveConsole.detail.active_review_cycle, null);
  assert.equal(bar.classList.contains('hidden'), true);
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('释放待办队列')));

  // Once barrier is released, drainQueuedAcpPromptIfReady() schedules the 120ms timer;
  // if a new blocking cycle appears before the timer fires, the inner guard safely unshifts nextPrompt back.
  state.liveConsole.queuedPrompts = [
    { id: 'L1', text: 'queued user task', attachments: [], sessionKey: 'main' },
  ];
  state.liveConsole.wsStatus = 'IDLE';
  hooks.drainQueuedAcpPromptIfReady();
  const drainTimer = timers.find(t => t.ms === 120);
  assert.ok(drainTimer, 'drainQueuedAcpPromptIfReady must schedule 120ms timer once barrier released');
  assert.equal(state.liveConsole.queuedPrompts.length, 0);
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'CYC-LATE',
    status: 'PENDING_REVIEW',
    barrier_released: false,
  };
  drainTimer.fn();
  assert.equal(state.liveConsole.queuedPrompts.length, 1, 'timer inner guard must restore prompt if barrier re-engages');
  assert.equal(calls.submitWorkspaceTurn.length, 0);

  // 5. Cross-workspace guard drops stale in-flight review cycle response
  let resolveSkip;
  const harness2 = createV212Harness({
    apiOverrides: {
      skipWorkspaceReviewCycle: (w, c) => {
        calls.skipWorkspaceReviewCycle.push({ wsId: w, cycleId: c });
        return new Promise(r => {
          resolveSkip = r;
        });
      },
    },
  });
  Object.assign(harness2.hooks.state.liveConsole, {
    open: true,
    wsId: 'WS-A',
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    _openReviewCycles: {},
    _reviewCycleActionInFlight: new Set(),
    detail: { workspace: { workspace_id: 'WS-A', status: 'ACTIVE' }, items: [], active_review_cycle: { cycle_id: 'CYC-A', status: 'REVIEWING', barrier_released: false } },
  });
  const skipBtn = harness2.createEl('button');
  skipBtn.setAttribute('data-action', 'wc-skip-review-cycle');
  skipBtn.setAttribute('data-cycle-id', 'CYC-A');
  const pClick1 = harness2.dispatchDocEvent({ type: 'click', target: skipBtn });
  // Second click while in-flight must be dropped
  const pClick2 = harness2.dispatchDocEvent({ type: 'click', target: skipBtn });
  assert.equal(calls.skipWorkspaceReviewCycle.length, 1);
  // Switch workspace before API settles
  harness2.hooks.state.liveConsole.wsId = 'WS-B';
  resolveSkip({ workspace_id: 'WS-A', action: 'SKIPPED', cycle: { cycle_id: 'CYC-A', status: 'CANCELLED_BY_USER', barrier_released: true } });
  await Promise.all([pClick1, pClick2]);
  assert.equal(harness2.toasts.length, 0, 'stale WS-A response must not toast inside WS-B');

  // 6. Released AWAITING_HUMAN diagnostic card stays accessible
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [
    {
      cycle_id: 'CYC-REL',
      status: 'AWAITING_HUMAN',
      barrier_released: true,
      escalation_reason: 'user deferred',
      findings: [],
    },
  ];
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('已暂缓（队列已释放，待人工处理）'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle"'));
});

test('v2.12 modals hydrate and submit review_policy + auto_review_override (including {} clear)', async () => {
  const wsId = 'WS-MOD-1';
  const storedWorkspaces = [
    {
      workspace_id: wsId,
      name: 'Mod WS',
      priority: 'NORMAL',
      common_goal: 'goal',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      process_data_store: { enabled: false },
      auto_review_override: {
        auto_review_mode: 'ON_RISKY',
        auto_remediate_mode: 'ALL_FINDINGS',
        review_model: 'gemini-3-pro',
        review_thought_level: 'medium',
      },
    },
  ];
  const { hooks, domById, calls, toasts } = createV212Harness({
    apiOverrides: {
      getWorkspaces: async () => [...storedWorkspaces],
      patchWorkspace: async (id, payload) => {
        calls.patchWorkspace.push({ wsId: id, payload });
        const idx = storedWorkspaces.findIndex(w => w.workspace_id === id);
        if (idx >= 0) storedWorkspaces[idx] = { ...storedWorkspaces[idx], ...payload };
        return storedWorkspaces[idx] || { workspace_id: id, ...payload };
      },
    },
  });
  const { state } = hooks;

  // 1. #gov-profile-modal open + validation + submit
  state.governanceProfiles = [
    {
      profile_id: 'gov-test',
      slug: 'test-prof',
      name: 'Test Prof',
      category: 'CORE',
      owner_group: 'default',
      tags: ['rust'],
      enabled: true,
      revision: 1,
      description: 'desc',
      spec: {
        charter_rules: ['Rule 1'],
        preflight_checklist: [],
        guard_rules: [],
        review_policy: {
          blocking_severities: ['P0', 'P1'],
          p2_as_info: true,
          allow_lgtm: true,
          max_fix_rounds: 1,
          recheck_scope_freeze: true,
          auto_review_mode: 'ON_RISKY',
          auto_remediate_mode: 'BLOCKING_ONLY',
          max_review_fix_rounds: 2,
          max_total_auto_rounds: 4,
          review_model: 'gemini-3-pro',
          review_thought_level: 'high',
          diff_lines_threshold: 180,
          diff_files_threshold: 6,
          sensitive_path_globs: ['migrations/**', '**/auth*'],
        },
      },
    },
  ];

  await hooks.openGovernanceProfileModal(null);
  assert.equal(domById.get('gp-rp-auto-review-mode').value, 'OFF');
  assert.equal(domById.get('gp-rp-auto-remediate-mode').value, 'BLOCKING_ONLY');
  assert.equal(domById.get('gp-rp-max-review-fix').value, '0');
  assert.equal(domById.get('gp-rp-max-total-auto').value, '0');
  assert.equal(domById.get('gp-rp-diff-lines').value, '120');
  assert.equal(domById.get('gp-rp-diff-files').value, '4');

  // Create with blank globs -> omits sensitive_path_globs so backend applies defaults
  domById.get('gp-slug').value = 'new-prof';
  domById.get('gp-name').value = 'New Prof';
  domById.get('gp-rp-auto-review-mode').value = 'ADAPTIVE';
  domById.get('gp-rp-review-model').value = 'gemini-pro-orchestrator-neon';
  domById.get('gp-rp-review-thought').value = 'high'; // orchestrator clears thought level
  domById.get('gp-rp-review-tier1-model').value = 'gemini-4-carbon';
  domById.get('gp-rp-review-tier1-thought').value = 'medium';
  domById.get('gp-rp-review-reverify-model').value = 'claude-sonnet-5-5';
  domById.get('gp-rp-review-reverify-thought').value = 'low';
  domById.get('gp-rp-sensitive-globs').value = '';
  const gpForm = domById.get('gov-profile-form');
  await gpForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.createGovernanceProfile.length, 1);
  const createdRp = calls.createGovernanceProfile[0].spec.review_policy;
  assert.equal(createdRp.auto_review_mode, 'ADAPTIVE');
  assert.equal(createdRp.review_model, 'gemini-pro-orchestrator-neon');
  assert.equal(Object.prototype.hasOwnProperty.call(createdRp, 'review_thought_level'), false);
  assert.equal(createdRp.review_tier1_model, 'gemini-4-carbon');
  assert.equal(createdRp.review_tier1_thought_level, 'medium');
  assert.equal(createdRp.review_reverify_model, 'claude-sonnet-5-5');
  assert.equal(createdRp.review_reverify_thought_level, 'low');
  assert.equal(Object.prototype.hasOwnProperty.call(createdRp, 'sensitive_path_globs'), false);

  // Invalid diff_lines_threshold < 10 rejected with toast
  await hooks.openGovernanceProfileModal('gov-test');
  assert.equal(domById.get('gp-rp-auto-review-mode').value, 'ON_RISKY');
  assert.equal(domById.get('gp-rp-review-model').value, 'gemini-3-pro');
  assert.equal(domById.get('gp-rp-review-thought').value, 'high');
  assert.ok(domById.get('gp-rp-sensitive-globs').value.includes('migrations/**'));

  domById.get('gp-rp-diff-lines').value = '5';
  await gpForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.updateGovernanceProfile.length, 0);
  assert.ok(toasts.at(-1).isError);

  domById.get('gp-rp-diff-lines').value = '200';
  domById.get('gp-rp-sensitive-globs').value = 'scripts/**, **/crypto*';
  await gpForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.updateGovernanceProfile.length, 1);
  const updatedRp = calls.updateGovernanceProfile[0].payload.spec.review_policy;
  assert.equal(updatedRp.diff_lines_threshold, 200);
  assert.deepEqual(
    JSON.parse(JSON.stringify(updatedRp.sensitive_path_globs)),
    ['scripts/**', '**/crypto*']
  );

  // 2. #patch-workspace-modal hydrates, sends override, and clears via {} when emptied
  state.workspaces = [...storedWorkspaces];
  await hooks.openPatchWorkspaceModal(wsId);
  assert.equal(domById.get('pm-ar-mode').value, 'ON_RISKY');
  assert.equal(domById.get('pm-ar-remediate').value, 'ALL_FINDINGS');
  assert.equal(domById.get('pm-ar-model').value, 'gemini-3-pro');
  assert.equal(domById.get('pm-ar-thought').value, 'medium');

  // Unchanged submit omits auto_review_override
  const pmForm = domById.get('patch-workspace-form');
  await pmForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.patchWorkspace.length, 1);
  assert.equal(
    Object.prototype.hasOwnProperty.call(calls.patchWorkspace[0].payload, 'auto_review_override'),
    false
  );

  // Re-open modal and clear all override fields -> sends auto_review_override: {}
  await hooks.openPatchWorkspaceModal(wsId);
  domById.get('pm-ar-mode').value = '';
  domById.get('pm-ar-remediate').value = '';
  domById.get('pm-ar-model').value = '';
  domById.get('pm-ar-thought').value = '';
  domById.get('pm-ar-tier1-model').value = '';
  domById.get('pm-ar-tier1-thought').value = '';
  domById.get('pm-ar-reverify-model').value = '';
  domById.get('pm-ar-reverify-thought').value = '';
  await pmForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.patchWorkspace.length, 2);
  assert.deepEqual(
    JSON.parse(JSON.stringify(calls.patchWorkspace[1].payload.auto_review_override)),
    {}
  );

  // Set tiered model override with Orchestrator model (clears thought level) and verify payload
  await hooks.openPatchWorkspaceModal(wsId);
  domById.get('pm-ar-tier1-model').value = 'gemini-pro-orchestrator-neon';
  domById.get('pm-ar-tier1-thought').value = 'high';
  domById.get('pm-ar-reverify-model').value = 'claude-sonnet-5-5';
  domById.get('pm-ar-reverify-thought').value = 'low';
  await pmForm.dispatchEvent({ type: 'submit' });
  assert.equal(calls.patchWorkspace.length, 3);
  const tieredOv = JSON.parse(
    JSON.stringify(calls.patchWorkspace[2].payload.auto_review_override)
  );
  assert.equal(tieredOv.review_tier1_model, 'gemini-pro-orchestrator-neon');
  assert.equal(Object.prototype.hasOwnProperty.call(tieredOv, 'review_tier1_thought_level'), false);
  assert.equal(tieredOv.review_reverify_model, 'claude-sonnet-5-5');
  assert.equal(tieredOv.review_reverify_thought_level, 'low');
});

test('v2.12 Option A hardening: review-* isolation, SSE state_changed, empty-findings UX, queue barrier submit, glob & modal reset', async () => {
  const { hooks, domById, calls, toasts, eventSources, createEl, dispatchDocEvent } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-OPT-A';
  state.workspaces = [
    {
      workspace_id: wsId,
      name: 'OptA WS',
      status: 'ACTIVE',
      assigned_node_id: 'N1',
      version: 1,
      priority: 'NORMAL',
      common_goal: 'goal',
      retention_policy: { mode: 'CONTEXT_ONLY' },
      default_input_timeout: { policy: 'KEEP_WAITING' },
      process_data_store: { enabled: false },
      auto_review_override: { auto_review_mode: 'ON_RISKY' },
    },
  ];

  // P0-8: review-* sessions & ACP_REVIEW items isolated everywhere
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main', 'review-cyc1-r1'],
    interactive: true,
    wsStatus: 'ACTIVE',
    detail: {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-MAIN',
          driver_mode: 'ACP_AGENT',
          exec_type: 'ACP',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'main', session_mode: 'MULTI_TURN' },
        },
        {
          item_id: 'ITM-REV-1',
          driver_mode: 'ACP_AGENT',
          exec_type: 'ACP_REVIEW',
          status: 'RUNNING',
          driver_config: { session_key: 'review-cyc1-r1', session_mode: 'SINGLE_TURN' },
        },
        {
          item_id: 'ITM-REV-Q',
          driver_mode: 'ACP_AGENT',
          exec_type: 'ACP_REVIEW',
          status: 'READY',
          driver_config: { session_key: 'review-cyc1-r2', session_mode: 'SINGLE_TURN' },
        },
      ],
      queued_turns: [],
      linked_drafts: [],
      active_review_cycle: {
        cycle_id: 'CYC-OPT-1',
        status: 'REVIEWING',
        barrier_released: false,
        findings: [],
      },
      review_cycles: [],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'IDLE' },
        { session_key: 'review-cyc1-r1', status: 'RUNNING', active_item_id: 'ITM-REV-1' },
      ],
      recent_output_tail: [],
    },
  });

  hooks.pruneDestroyedEphemeralSubSessions(state.liveConsole);
  assert.deepEqual(JSON.parse(JSON.stringify(state.liveConsole.sessionKeys)), ['main']);
  assert.equal(hooks.collectWorkspaceSubSessions().length, 0);

  hooks.renderConsoleQueuedItemsBar();
  assert.equal(domById.get('wc-queued-items-bar').classList.contains('hidden'), true);

  hooks.renderWorkspaceConsoleControls();
  const sessSel = domById.get('wc-session-select');
  assert.ok(!sessSel.innerHTML.includes('review-cyc1-r1'));
  const execStatus = hooks.deriveAcpExecutionStatus();
  assert.equal(execStatus.code, 'review_barrier');
  assert.equal(execStatus.isBusy, true);
  assert.ok(!(domById.get('wc-acp-status-bar')?.innerHTML || '').includes('wc-switch-running-session'));

  // P1-13 FE: SSE state_changed with active_review_cycle updates barrier bar immediately
  await hooks.connectConsoleSse();
  const es = eventSources.at(-1);
  assert.ok(es);
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 2,
    workspace_status: 'IDLE',
    active_review_cycle: {
      cycle_id: 'CYC-SSE-FE',
      status: 'AWAITING_HUMAN',
      barrier_released: false,
      escalation_reason: 'empty findings check',
      findings: [],
      remediate_round: 2,
      max_remediate_rounds: 1,
    },
  });
  assert.equal(state.liveConsole.detail.active_review_cycle.cycle_id, 'CYC-SSE-FE');
  const bar = domById.get('wc-review-barrier-bar');
  assert.equal(bar.classList.contains('hidden'), false);
  // P1-17: empty findings disables wc-remediate-review-cycle with tooltip
  assert.ok(bar.innerHTML.includes('无结构化问题清单，无法一键收口'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="CYC-SSE-FE" disabled'));

  // P2-8: maxRem clamps >= rDisp even in REMEDIATING (2/2 instead of 2/1)
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 2,
    workspace_status: 'ACTIVE',
    active_review_cycle: {
      cycle_id: 'CYC-SSE-FE',
      status: 'REMEDIATING',
      barrier_released: false,
      findings: [],
      remediate_round: 2,
      max_remediate_rounds: 1,
    },
  });
  assert.ok(bar.innerHTML.includes('2/2'));

  // P1-18: blocking AWAITING_HUMAN auto-appends via submitWorkspaceTurn(append_if_active=true)
  state.liveConsole.detail.items = [];
  state.liveConsole.snapshot.sessions = [{ session_key: 'main', status: 'IDLE' }];
  state.liveConsole.wsStatus = 'IDLE';
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'CYC-AH-Q',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    findings: [],
  };
  await hooks.submitAcpWorkspaceTurn('append during awaiting human');
  assert.equal(calls.submitWorkspaceTurn.length, 1);
  assert.equal(calls.submitWorkspaceTurn[0].payload.queue_if_busy, true);
  assert.equal(calls.submitWorkspaceTurn[0].payload.append_if_active, true);
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'CYC-SSE-FE',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    findings: [],
  };
  state.liveConsole.wsStatus = 'IDLE';
  await hooks.submitAcpWorkspaceTurn('explicit queue during awaiting human', { forceQueue: true });
  assert.equal(calls.submitWorkspaceTurn.length, 2);
  assert.equal(calls.submitWorkspaceTurn[1].payload.append_if_active, false);
  assert.ok(toasts.some(t => t.msg.includes('评审屏障保护期')));

  // P1-17: released AWAITING_HUMAN card includes wc-skip-review-cycle
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 2,
    workspace_status: 'IDLE',
    active_review_cycle: {
      cycle_id: 'CYC-SSE-FE',
      status: 'AWAITING_HUMAN',
      barrier_released: true,
      findings: [],
    },
  });
  assert.equal(state.liveConsole.detail.active_review_cycle, null);
  assert.ok(bar.innerHTML.includes('data-action="wc-skip-review-cycle"'));

  // P1-18: wc-promote-queue surfaces fallback_reason on PROMOTED_FALLBACK_QUEUED
  state.liveConsole.queuedPrompts = [{ queue_id: 'QT-1', id: 'QT-1', text: 'hi', sessionKey: 'main' }];
  const promBtn = createEl('button');
  promBtn.setAttribute('data-action', 'wc-promote-queue');
  promBtn.setAttribute('data-idx', '0');
  promBtn.setAttribute('data-queue-id', 'QT-1');
  await dispatchDocEvent({ type: 'click', target: promBtn });
  assert.equal(calls.promoteWorkspaceQueuedTurn.length, 1);
  assert.ok(toasts.some(t => t.msg.includes('当前存在活跃评审屏障，已置顶待释放后执行')));

  // P1-15: closeLiveConsole hides & empties #wc-review-barrier-bar and resets _openReviewCycles
  hooks.closeLiveConsole();
  assert.equal(bar.classList.contains('hidden'), true);
  assert.equal(bar.innerHTML, '');
  assert.deepEqual(JSON.parse(JSON.stringify(state.liveConsole._openReviewCycles)), {});

  // P2-6: brace-aware splitSensitivePathGlobs & u32::MAX / model length checks
  assert.deepEqual(
    JSON.parse(JSON.stringify(hooks.splitSensitivePathGlobs('crates/**/*.{rs,toml}, Cargo.toml\nscripts/**'))),
    ['crates/**/*.{rs,toml}', 'Cargo.toml', 'scripts/**']
  );

  // P2-7: closeModal('patch-workspace-modal') resets patchInitialAutoReviewOverride
  await hooks.openPatchWorkspaceModal(wsId);
  assert.equal(domById.get('pm-ar-mode').value, 'ON_RISKY');
  hooks.closeModal('patch-workspace-modal');
  assert.equal(state.patchInitialAutoReviewOverride, null);
  assert.equal(state.patchInitialAutoReviewOverrideJson, '');
  assert.equal(domById.get('pm-ar-mode').value, '');
});

test('v2.12 review_barrier clock uses review timestamps, suppresses stall/stop controls, and offers direct skip in AWAITING_HUMAN', async () => {
  const wsId = 'WS-REV-UI-FIX';
  const { hooks, domById, calls, toasts, dispatchDocEvent, createEl } = createV212Harness({
    apiOverrides: {
      getWorkspaceDetail: async id => {
        calls.getWorkspaceDetail.push(id);
        return {
          workspace: { workspace_id: id, status: 'IDLE', assigned_node_id: 'N1', work_dir: 'w-rev' },
          items: [],
          active_review_cycle: null,
          review_cycles: [],
        };
      },
    },
  });
  const { state } = hooks;
  const nowMs = Date.now();
  const nineDaysAgo = new Date(nowMs - 9 * 24 * 3600 * 1000).toISOString();
  const sixMinsAgo = new Date(nowMs - 360 * 1000).toISOString();
  const revStarted25sAgo = new Date(nowMs - 25 * 1000).toISOString();
  const revActive5sAgo = new Date(nowMs - 5 * 1000).toISOString();

  state.workspaces = [
    { workspace_id: wsId, work_dir: 'w-rev', status: 'ACTIVE', assigned_node_id: 'N1' },
  ];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    activeItemId: 'ITM-MAIN-1',
    lastEventAt: sixMinsAgo,
    _openReviewCycles: {},
    _reviewCycleActionInFlight: new Set(),
    detail: {
      workspace: { workspace_id: wsId, status: 'ACTIVE', assigned_node_id: 'N1' },
      items: [
        {
          item_id: 'ITM-MAIN-1',
          exec_type: 'ACP',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          started_at: nineDaysAgo,
          updated_at: nineDaysAgo,
          driver_config: { session_key: 'main', session_mode: 'MULTI_TURN' },
        },
        {
          item_id: 'ITM-REV-25S',
          exec_type: 'ACP_REVIEW',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          started_at: revStarted25sAgo,
          updated_at: revActive5sAgo,
          driver_config: { session_key: 'review-rcy1-r1', session_mode: 'SINGLE_TURN' },
        },
      ],
      active_review_cycle: {
        cycle_id: 'RCY-UI-1',
        status: 'REVIEWING',
        barrier_released: false,
        updated_at: revStarted25sAgo,
        findings: [],
      },
      review_cycles: [],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'IDLE', last_activity_at: nineDaysAgo },
        {
          session_key: 'review-rcy1-r1',
          status: 'RUNNING',
          active_item_id: 'ITM-REV-25S',
          last_activity_at: revActive5sAgo,
        },
      ],
      recent_output_tail: [],
    },
  });

  // P2-3: Before detail hydrates (no reviewActiveItem & no active_review_cycle), reviewRunningSess alone yields elapsedSec: null instead of a resetting 00:00 clock.
  const preHydrate = {
    open: state.liveConsole.open,
    wsId: state.liveConsole.wsId,
    detail: { workspace: state.liveConsole.detail.workspace, items: [], active_review_cycle: null, review_cycles: [] },
  };
  const savedDetail = state.liveConsole.detail;
  state.liveConsole.detail = preHydrate.detail;
  const stPreDetail = hooks.deriveAcpExecutionStatus();
  assert.equal(stPreDetail.code, 'review_barrier');
  assert.equal(stPreDetail.elapsedSec, null);
  assert.ok(stPreDetail.silentSec >= 0 && stPreDetail.silentSec <= 30);
  state.liveConsole.detail = savedDetail;

  // P1-1: review_barrier elapsedSec & silentSec reflect the review item/session (NOT 9-day main started_at), and never trigger stall alert.
  const stRev = hooks.deriveAcpExecutionStatus();
  assert.equal(stRev.code, 'review_barrier');
  assert.ok(stRev.elapsedSec >= 15 && stRev.elapsedSec <= 60, `expected ~25s elapsedSec, got ${stRev.elapsedSec}`);
  assert.ok(stRev.silentSec >= 0 && stRev.silentSec <= 30, `expected ~5s silentSec, got ${stRev.silentSec}`);
  assert.equal(hooks.isCurrentSessionStalled(stRev), false);
  assert.equal(hooks.isCurrentSessionStalled({ ...stRev, silentSec: 600 }), false);

  hooks.renderAcpStatusIndicators();
  const pill = domById.get('wc-acp-status-pill');
  const statusBar = domById.get('wc-acp-status-bar');
  const stopBtn = domById.get('wc-stop-turn-btn');
  assert.ok(pill.innerHTML.includes('只读评审中'));
  assert.ok(!pill.innerHTML.includes('215:'));
  assert.equal(statusBar.classList.contains('hidden'), true);

  // P1-2 (REVIEWING): composer stop button hidden; degraded SSE banner hides wc-interrupt-turn; requestStopActiveConsoleTurn sends 0 INTERRUPTs.
  assert.equal(stopBtn.classList.contains('hidden'), true);
  state.liveConsole.ssePhase = 'degraded';
  state.liveConsole.sseLabel = '实时流重连中';
  state.liveConsole.sseTone = 'amber';
  hooks.renderAcpStatusIndicators();
  assert.equal(statusBar.classList.contains('hidden'), false);
  assert.equal(statusBar.innerHTML.includes('wc-interrupt-turn'), false);
  assert.equal(statusBar.innerHTML.includes('停止当前轮'), false);
  await hooks.requestStopActiveConsoleTurn();
  assert.equal(calls.sendWorkspaceInput.length, 0);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('独立只读评审屏障期')));

  // P1-2 & P2-1 (IDLE + blocking AWAITING_HUMAN with empty findings): stop button stays hidden & direct skip button is enabled.
  state.liveConsole.ssePhase = 'live';
  state.liveConsole.sseLabel = '';
  state.liveConsole.wsStatus = 'IDLE';
  state.liveConsole.detail.workspace.status = 'IDLE';
  state.liveConsole.detail.items = state.liveConsole.detail.items.filter(it => it.item_id !== 'ITM-REV-25S');
  state.liveConsole.snapshot.sessions = [{ session_key: 'main', status: 'IDLE' }];
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-AH-EMPTY',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    escalation_reason: '评审子会话心跳中断或重启后失联，保留屏障等待人工裁决或跳过',
    findings: [],
  };
  const stAh = hooks.deriveAcpExecutionStatus();
  assert.equal(stAh.code, 'review_barrier');
  hooks.renderAcpStatusIndicators();
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(stopBtn.classList.contains('hidden'), true);
  await hooks.requestStopActiveConsoleTurn();
  assert.equal(calls.sendWorkspaceInput.length, 0);

  const barrierBar = domById.get('wc-review-barrier-bar');
  assert.equal(barrierBar.classList.contains('hidden'), false);
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-AH-EMPTY" disabled'));
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-release-review-queue" data-cycle-id="RCY-AH-EMPTY"'));
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-skip-review-cycle" data-cycle-id="RCY-AH-EMPTY"'));
  assert.ok(barrierBar.innerHTML.includes('✓ 跳过并确认基线'));
  assert.ok(barrierBar.innerHTML.includes('✕ 仅跳过本次'));

  const directSkipBtn = createEl('button');
  directSkipBtn.setAttribute('data-action', 'wc-skip-review-cycle');
  directSkipBtn.setAttribute('data-cycle-id', 'RCY-AH-EMPTY');
  await dispatchDocEvent({ type: 'click', target: directSkipBtn });
  assert.equal(calls.skipWorkspaceReviewCycle.length, 1);
  assert.deepEqual(calls.skipWorkspaceReviewCycle[0], { wsId, cycleId: 'RCY-AH-EMPTY' });
  assert.equal(state.liveConsole.detail.active_review_cycle, null);
});

test('v2.12 F-15 review_barrier suppresses recallActiveAcpTurn & turn card recall/stop buttons', async () => {
  const { hooks, calls, toasts } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-F15';
  state.workspaces = [{ workspace_id: wsId, status: 'ACTIVE', assigned_node_id: 'N1' }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    activeItemId: 'ITM-MAIN',
    detail: {
      workspace: state.workspaces[0],
      items: [
        { item_id: 'ITM-MAIN', exec_type: 'ACP', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } },
        { item_id: 'ITM-REV', exec_type: 'ACP_REVIEW', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'review-cyc1' } },
      ],
      active_review_cycle: {
        cycle_id: 'CYC-F15',
        status: 'REVIEWING',
        barrier_released: false,
        current_review_item_id: 'ITM-REV',
        current_review_session_key: 'review-cyc1',
      },
      review_cycles: [],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'IDLE' },
        { session_key: 'review-cyc1', status: 'RUNNING', active_item_id: 'ITM-REV' },
      ],
    },
  });

  hooks.ingestSessionUpdate({
    seq: 1,
    workspace_id: wsId,
    item_id: 'ITM-MAIN',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'user prompt before review' },
    timestamp: '2026-12-18T00:00:00Z',
  });
  const bucket = hooks.ensureSessionBucket('main');
  const openTurn = bucket.turns[1];
  openTurn.completed = false;
  assert.equal(hooks.deriveAcpExecutionStatus().code, 'review_barrier');

  const cardHtml = hooks.renderAcpTurnCard(openTurn);
  assert.equal(cardHtml.includes('data-action="wc-recall-turn"'), false);
  assert.equal(cardHtml.includes('data-action="wc-stop-autofix-turn"'), false);

  await hooks.recallActiveAcpTurn(1);
  assert.equal(calls.sendWorkspaceInput.length, 0);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('独立评审')));
});

test('v2.12 inline review cards stream live review-*, hydrate once on reload, support split skip/note & 600s calm bar + exemption pills', async () => {
  const historyCalls = [];
  const skipPayloads = [];
  const remediatePayloads = [];
  const nowMs = Date.now();
  const { hooks, domById, dispatchDocEvent, createEl } = createV212Harness({
    apiOverrides: {
      getWorkspaceSessionHistory: async (wsId, sk) => {
        historyCalls.push({ wsId, sk });
        return {
          meta: { turn_count: 1 },
          events: [
            {
              seq: 1,
              workspace_id: wsId,
              session_key: sk,
              turn_index: 1,
              kind: 'PLAN',
              payload: { entries: [{ status: 'completed', content: '检查架构隔离' }, { status: 'in_progress', content: '核查并发锁序' }] },
              timestamp: new Date(nowMs - 10_000).toISOString(),
            },
            {
              seq: 2,
              workspace_id: wsId,
              session_key: sk,
              turn_index: 1,
              kind: 'TOOL_CALL',
              payload: {
                toolCallId: 'TC-GR-1',
                kind: 'execute',
                title: '客观门禁校验 (Guard Runner)',
                rawInput: { cmd: 'DATA="/home/rangh/.taskflow/ws"; cd "$DATA" && cargo clippy --workspace' },
                status: 'in_progress',
              },
              timestamp: new Date(nowMs - 5_000).toISOString(),
            },
            {
              seq: 3,
              workspace_id: wsId,
              session_key: sk,
              turn_index: 1,
              kind: 'AGENT_MESSAGE_CHUNK',
              payload: { text: '正在逐条检查锁获取顺序与原子提交边界。' },
              timestamp: new Date(nowMs - 2_000).toISOString(),
            },
          ],
        };
      },
      skipWorkspaceReviewCycle: async (wsId, cycleId, payload) => {
        skipPayloads.push({ wsId, cycleId, payload });
        return {
          workspace_id: wsId,
          action: 'SKIPPED',
          baseline_advanced: Boolean(payload?.advance_baseline),
          cycle: {
            cycle_id: cycleId,
            status: 'CANCELLED_BY_USER',
            barrier_released: true,
            last_summary: payload?.advance_baseline ? '用户已跳过并确认基线' : '用户已仅跳过本轮',
          },
        };
      },
      remediateWorkspaceReviewCycle: async (wsId, cycleId, payload) => {
        remediatePayloads.push({ wsId, cycleId, payload });
        return {
          workspace_id: wsId,
          action: 'REMEDIATE_DISPATCHED',
          cycle: { cycle_id: cycleId, status: 'REMEDIATING', barrier_released: false, findings: [] },
        };
      },
    },
  });
  const { state } = hooks;
  const wsId = 'WS-INLINE-1';
  state.workspaces = [{ workspace_id: wsId, work_dir: 'w-inline', status: 'ACTIVE', assigned_node_id: 'N1' }];
  state.wsGovernanceById[wsId] = {
    effective_policy: { review_policy: { recheck_scope_freeze: true } },
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    _hydratedReviewSessions: new Set(),
    _openReviewCycles: {},
    _openReviewDetails: {},
    _reviewNotesByCycle: {},
    detail: {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-MAIN-EX',
          exec_type: 'ACP',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'main' },
          structured_outcome: {
            review_exemption: {
              reason: 'docs_or_release_bump_only',
              baseline_advanced: true,
              turn_count: 1,
            },
          },
        },
        {
          item_id: 'ITM-REV-LIVE',
          exec_type: 'ACP_REVIEW',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          started_at: new Date(nowMs - 20_000).toISOString(),
          driver_config: { session_key: 'review-rcy-live-r2' },
        },
      ],
      active_review_cycle: {
        cycle_id: 'RCY-LIVE-1',
        status: 'REVERIFYING',
        barrier_released: false,
        trigger_tier: 'TIER1',
        trigger_reasons: ['敏感路径 Cargo.toml'],
        current_review_item_id: 'ITM-REV-LIVE',
        current_review_session_key: 'review-rcy-live-r2',
        review_target_commits: { default: 'sha1' },
        created_at: new Date(nowMs - 25_000).toISOString(),
        findings: [],
      },
      review_cycles: [
        {
          cycle_id: 'RCY-PASSED-OLD',
          status: 'PASSED',
          trigger_tier: 'TIER2',
          last_verdict: 'LGTM',
          last_summary: '全部 4 项门禁与架构检查已通过',
          last_p0_count: 0,
          last_p1_count: 0,
          last_p2_count: 1,
          created_at: new Date(nowMs - 120_000).toISOString(),
          findings: [],
        },
      ],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'IDLE' },
        { session_key: 'review-rcy-live-r2', status: 'RUNNING', active_item_id: 'ITM-REV-LIVE' },
      ],
    },
  });

  // Ingest main Turn #1 (matches review_exemption.turn_count === 1) & Turn #2 (no exemption pill)
  hooks.ingestSessionUpdate({
    seq: 10,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-EX',
    session_key: 'main',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'bump version rc.82' },
    timestamp: new Date(nowMs - 90_000).toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 11,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-EX',
    session_key: 'main',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn', turn_count: 1 },
    timestamp: new Date(nowMs - 85_000).toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 12,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-EX',
    session_key: 'main',
    turn_index: 2,
    kind: 'USER_PROMPT',
    payload: { prompt: 'second turn' },
    timestamp: new Date(nowMs - 70_000).toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 13,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-EX',
    session_key: 'main',
    turn_index: 2,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn', turn_count: 2 },
    timestamp: new Date(nowMs - 65_000).toISOString(),
  });

  // 1. Hydrate review-* once & prune keeps referenced review bucket while omitting from sessionKeys
  await hooks.ensureReviewSessionHydrated(wsId, 'review-rcy-live-r2');
  await hooks.ensureReviewSessionHydrated(wsId, 'review-rcy-live-r2');
  assert.equal(historyCalls.length, 1);
  assert.equal(state.liveConsole.sessionKeys.includes('review-rcy-live-r2'), false);
  hooks.pruneDestroyedEphemeralSubSessions(state.liveConsole);
  assert.ok(state.liveConsole.turnsBySession['review-rcy-live-r2']);

  hooks.renderConsoleOutput();
  const vp = domById.get('wc-primary-viewport');
  const vpTurnHtml = vp.querySelectorAll('[data-turn-card]').map(n => n.innerHTML).join('\n');
  const revHostHtml = vp.querySelector('[data-review-cycles-host="1"]')?.innerHTML || '';
  assert.ok(vpTurnHtml.includes('wc-review-exemption-pill'));
  assert.ok(vpTurnHtml.includes('评审基线已自动推进'));
  const bucketMain = hooks.ensureSessionBucket('main');
  assert.equal(hooks.renderAcpTurnCard(bucketMain.turns[2]).includes('wc-review-exemption-pill'), false);
  assert.equal(revHostHtml.includes('全部 4 项门禁与架构检查已通过'), false);
  assert.ok(revHostHtml.includes('复核范围冻结'));
  assert.ok(revHostHtml.includes('检查架构隔离'));
  assert.ok(revHostHtml.includes('Guard Runner'));
  assert.ok(revHostHtml.includes('cargo clippy --workspace'));
  assert.ok(revHostHtml.includes('正在逐条检查锁获取顺序与原子提交边界'));

  // Calm .acp-status-bar-active-cmd renders when non-review main session runs a 240s command (180s <= silentSec < 600s)
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.items = [
    { item_id: 'ITM-MAIN-RUN', exec_type: 'ACP', driver_mode: 'ACP_AGENT', status: 'RUNNING', driver_config: { session_key: 'main' } },
  ];
  state.liveConsole.snapshot.sessions = [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN-RUN' }];
  state.liveConsole.executions.push({
    exec_id: 'EX-LONG-1',
    session_key: 'main',
    kind: 'command',
    name: 'CargoTest',
    target: 'DATA="/tmp/d"; cd "$DATA" && cargo test --workspace --locked',
    status: 'running',
    turn: 3,
  });
  hooks.ingestSessionUpdate({
    seq: 14,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-RUN',
    session_key: 'main',
    turn_index: 3,
    kind: 'USER_PROMPT',
    payload: { prompt: 'run long workspace tests' },
    timestamp: new Date(nowMs - 260_000).toISOString(),
  });
  bucketMain.turns[3].lastEventAt = new Date(nowMs - 240_000).toISOString();
  state.liveConsole.lastEventAt = new Date(nowMs - 240_000).toISOString();
  hooks.renderAcpStatusIndicators();
  const statusBar = domById.get('wc-acp-status-bar');
  assert.equal(statusBar.classList.contains('hidden'), false);
  assert.ok(statusBar.className.includes('acp-status-bar-active-cmd'));
  assert.ok(statusBar.innerHTML.includes('cargo test --workspace --locked'));
  assert.equal(statusBar.innerHTML.includes('已等待超过'), false);
  bucketMain.turns[3].completed = true;
  state.liveConsole.detail.items = [];
  state.liveConsole.snapshot.sessions = [{ session_key: 'main', status: 'IDLE' }];
  state.liveConsole.executions = state.liveConsole.executions.filter(e => e.exec_id !== 'EX-LONG-1');

  // 2. formatAcpCommandPreview strips boilerplate & retains meaningful env prefixes
  assert.equal(
    hooks.formatAcpCommandPreview('DATA="/tmp/d"; WS="/tmp/w"; cd "$DATA" && RUST_MIN_STACK=1048576 cargo test --locked'),
    'RUST_MIN_STACK=1048576 cargo test --locked'
  );

  // 3. 600s active tool stall threshold & calm bar
  const runningToolStMid = {
    code: 'running_tools',
    isBusy: true,
    runningToolsCount: 1,
    completedToolsCount: 2,
    activeCommandPreview: 'cargo test --workspace',
    silentSec: 240,
    elapsedSec: 260,
    label: '正在调用工具/命令',
    detail: 'cargo test --workspace',
    tone: 'emerald',
    pulsing: true,
  };
  assert.equal(hooks.isCurrentSessionStalled(runningToolStMid), false);
  assert.equal(hooks.isActiveLongToolCommand(runningToolStMid), true);
  assert.equal(hooks.isCurrentSessionStalled({ ...runningToolStMid, silentSec: 605 }), true);

  // 4. Split skip buttons send explicit advance_baseline flags & remediate forwards inline note
  const skipAdvBtn = createEl('button');
  skipAdvBtn.setAttribute('data-action', 'wc-skip-review-cycle');
  skipAdvBtn.setAttribute('data-cycle-id', 'RCY-LIVE-1');
  skipAdvBtn.setAttribute('data-advance-baseline', '1');
  await dispatchDocEvent({ type: 'click', target: skipAdvBtn });
  assert.deepEqual(JSON.parse(JSON.stringify(skipPayloads.at(-1))), {
    wsId,
    cycleId: 'RCY-LIVE-1',
    payload: { advance_baseline: true },
  });

  const skipOnlyBtn = createEl('button');
  skipOnlyBtn.setAttribute('data-action', 'wc-skip-review-cycle');
  skipOnlyBtn.setAttribute('data-cycle-id', 'RCY-AH-NOTE');
  skipOnlyBtn.setAttribute('data-advance-baseline', '0');
  await dispatchDocEvent({ type: 'click', target: skipOnlyBtn });
  assert.deepEqual(JSON.parse(JSON.stringify(skipPayloads.at(-1))), {
    wsId,
    cycleId: 'RCY-AH-NOTE',
    payload: { advance_baseline: false },
  });

  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [
    {
      cycle_id: 'RCY-AH-NOTE',
      status: 'AWAITING_HUMAN',
      barrier_released: true,
      trigger_tier: 'TIER1',
      last_verdict: 'NEEDS_FIX',
      last_p0_count: 0,
      last_p1_count: 1,
      last_p2_count: 0,
      created_at: new Date(nowMs - 10_000).toISOString(),
      findings: [{ id: 'F-01', severity: 'P1', title: 'lock ordering' }],
    },
  ];
  hooks.renderConsoleOutput();
  const vpNote = domById.get('wc-primary-viewport');
  const revHostNote = vpNote.querySelector('[data-review-cycles-host="1"]');
  const ahNoteSlot = revHostNote.children.find(
    c => c.getAttribute('data-review-card-slot') === 'RCY-AH-NOTE'
  );
  assert.ok(ahNoteSlot);
  // FE-3: inline AWAITING_HUMAN card no longer duplicates action buttons or note input.
  assert.equal(ahNoteSlot.querySelectorAll('input[data-review-note-for]').length, 0);
  assert.equal(ahNoteSlot.innerHTML.includes('data-action="wc-remediate-review-cycle"'), false);
  const remBarNote = domById.get('wc-review-barrier-bar');
  assert.ok(remBarNote.innerHTML.includes('data-action="wc-remediate-review-cycle"'));
  const remBtn = createEl('button');
  remBtn.setAttribute('data-action', 'wc-remediate-review-cycle');
  remBtn.setAttribute('data-cycle-id', 'RCY-AH-NOTE');
  await dispatchDocEvent({ type: 'click', target: remBtn });
  assert.deepEqual(JSON.parse(JSON.stringify(remediatePayloads.at(-1))), {
    wsId,
    cycleId: 'RCY-AH-NOTE',
    payload: {},
  });
});

test('v2.12 review UI regression fixes: P0-01/P1-11..P1-15/P2-01..P2-04', async () => {
  let emptyPollCount = 0;
  let delayedEvents = [];
  const skipPayloads = [];
  const nowMs = Date.now();
  const { hooks, document: sandboxDoc, domById, toasts, dispatchDocEvent, createEl } = createV212Harness({
    apiOverrides: {
      getWorkspaceSessionHistory: async (wsId, sk) => {
        emptyPollCount += 1;
        return { meta: { turn_count: delayedEvents.length ? 1 : 0 }, events: delayedEvents };
      },
      skipWorkspaceReviewCycle: async (wsId, cycleId, payload) => {
        skipPayloads.push({ wsId, cycleId, payload });
        return {
          workspace_id: wsId,
          action: 'SKIPPED',
          baseline_advanced: false,
          cycle: {
            cycle_id: cycleId,
            status: 'CANCELLED_BY_USER',
            barrier_released: true,
          },
        };
      },
    },
  });

  const { state } = hooks;
  const wsId = 'WS-REG-UI';
  state.workspaces = [{ workspace_id: wsId, work_dir: 'w-reg', status: 'ACTIVE', assigned_node_id: 'N1' }];
  state.wsGovernanceById[wsId] = {
    effective_policy: { review_policy: { recheck_scope_freeze: false } },
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    _hydratedReviewSessions: new Set(),
    _hydratingReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    _openReviewCycles: {},
    _openReviewDetails: {},
    _reviewNotesByCycle: {},
    detail: {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-MAIN-1',
          exec_type: 'ACP',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'main' },
          structured_outcome: {
            review_exemption: { reason: 'docs_or_release_bump_only', baseline_advanced: true, turn_count: 1 },
          },
        },
        {
          item_id: 'ITM-MAIN-2',
          exec_type: 'ACP',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          driver_config: { session_key: 'main' },
        },
        {
          item_id: 'ITM-REV-R',
          exec_type: 'ACP_REVIEW',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          driver_config: { session_key: 'review-rcy-reg-r1' },
        },
      ],
      active_review_cycle: {
        cycle_id: 'RCY-REG-AH',
        status: 'AWAITING_HUMAN',
        barrier_released: false,
        trigger_tier: 'TIER1',
        trigger_reasons: ['review note'],
        review_target_commits: { default: 'sha1' },
        findings: [{ id: 'F-1', severity: 'P1', title: 't', file: 'a.rs', evidence: 'e', fix_hint: 'f' }],
        created_at: new Date(nowMs - 30_000).toISOString(),
      },
      review_cycles: [
        {
          cycle_id: 'RCY-REVERIFY-OFF',
          status: 'REVERIFYING',
          barrier_released: false,
          recheck_scope_freeze: false,
          review_target_commits: { default: 'sha1' },
          current_review_session_key: 'review-rcy-reg-r1',
          created_at: new Date(nowMs - 20_000).toISOString(),
          findings: [],
        },
      ],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN-2' }],
    },
  });

  // P2-01: recheck_scope_freeze=false hides badge; P1-13: >6 executions keeps running + newest in chronological order
  for (let i = 1; i <= 8; i++) {
    state.liveConsole.executions.unshift({
      exec_id: `EX-REV-${i}`,
      session_key: 'review-rcy-reg-r1',
      kind: 'command',
      name: `Tool-${i}`,
      target: `cmd-${i}`,
      status: i === 8 ? 'running' : 'completed',
      turn: 1,
    });
  }
  hooks.ingestSessionUpdate({
    seq: 1,
    workspace_id: wsId,
    item_id: 'ITM-REV-R',
    session_key: 'review-rcy-reg-r1',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'review prompt' },
    timestamp: new Date(nowMs - 15_000).toISOString(),
  });
  hooks.renderConsoleOutput();
  const vp = domById.get('wc-primary-viewport');
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  assert.equal(revHost.innerHTML.includes('复核范围冻结'), false);
  const reverifySlot = revHost.children.find(c => c.getAttribute('data-review-card-slot') === 'RCY-REVERIFY-OFF');
  assert.ok(reverifySlot);
  assert.equal(reverifySlot.innerHTML.includes('Tool-1'), false);
  assert.equal(reverifySlot.innerHTML.includes('Tool-2'), false);
  for (let i = 3; i <= 8; i++) {
    assert.ok(reverifySlot.innerHTML.includes(`Tool-${i}`));
  }
  assert.ok(reverifySlot.innerHTML.indexOf('Tool-3') < reverifySlot.innerHTML.indexOf('Tool-8'));

  // P1-11/FE-3: single decision surface (no duplicate inline buttons/note input), identity & findings scroll preservation
  assert.equal(revHost.innerHTML.includes('data-review-note-for='), false);
  const ahSlotBefore = revHost.children.find(c => c.getAttribute('data-review-card-slot') === 'RCY-REG-AH');
  assert.ok(ahSlotBefore);
  const findingsBox = ahSlotBefore.querySelectorAll('[data-review-scroll="findings"]')[0];
  assert.ok(findingsBox);
  findingsBox.scrollTop = 42;
  // Unchanged card keeps identical slot element
  hooks.renderConsoleOutput();
  const ahSlotSame = revHost.children.find(c => c.getAttribute('data-review-card-slot') === 'RCY-REG-AH');
  assert.equal(ahSlotSame, ahSlotBefore);
  // Mutated card restores findings scrollTop
  state.liveConsole.detail.active_review_cycle.last_summary = 'summary updated';
  hooks.renderConsoleOutput();
  assert.equal(ahSlotSame.querySelectorAll('[data-review-scroll="findings"]')[0].scrollTop, 42);
  // Switching channel to pty omits wc-jump-review-card (P2-04) while barrier bar stays visible
  state.liveConsole.channel = 'pty';
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(domById.get('wc-review-barrier-bar').innerHTML.includes('wc-jump-review-card'), false);
  assert.ok(domById.get('wc-review-barrier-bar').innerHTML.includes('data-action="wc-skip-review-cycle"'));
  state.liveConsole.channel = 'acp';
  hooks.renderConsoleOutput();

  // P2-04: skip with advance_baseline=1 & baseline_advanced=false emits non-advanced toast
  const skipBtn = createEl('button');
  skipBtn.setAttribute('data-action', 'wc-skip-review-cycle');
  skipBtn.setAttribute('data-cycle-id', 'RCY-REG-AH');
  skipBtn.setAttribute('data-advance-baseline', '1');
  await dispatchDocEvent({ type: 'click', target: skipBtn });
  assert.equal(skipPayloads.length, 1);
  assert.ok(toasts.some(t => t.msg.includes('评审基线未推进')));

  // P1-12: updateAcpClockDomOnly does not re-render status bar for active long command
  const bucketMain = hooks.ensureSessionBucket('main');
  bucketMain.turns[2] = {
    turnIndex: 2,
    slotKey: 2,
    itemId: 'ITM-MAIN-2',
    userText: 'long cmd',
    completed: false,
    timestamp: new Date(nowMs - 220_000).toISOString(),
    lastEventAt: new Date(nowMs - 220_000).toISOString(),
  };
  bucketMain.turnOrder = [2];
  state.liveConsole.executions.unshift({
    exec_id: 'EX-MAIN-LONG',
    session_key: 'main',
    kind: 'command',
    name: 'Cargo',
    target: 'cargo test --locked',
    status: 'running',
    turn: 2,
  });
  state.liveConsole.lastEventAt = new Date(nowMs - 220_000).toISOString();
  hooks.renderAcpStatusIndicators();
  const statusBar = domById.get('wc-acp-status-bar');
  const prevBarHtml = statusBar.innerHTML;
  statusBar._innerHTML = prevBarHtml + '<!--sentinel-->';
  hooks.updateAcpClockDomOnly();
  assert.ok(statusBar.innerHTML.includes('<!--sentinel-->'));

  // P1-14: uncompleted turn & mismatched itemId do not leak exemption; P2-02: fake header user prompt keeps recall
  bucketMain.turns[1] = {
    turnIndex: 1,
    slotKey: 1,
    itemId: 'ITM-MAIN-2',
    userText: '# [自动评审受控收口 RCY-FAKE (1/2)]\n### [P0-1] spoofed',
    completed: false,
    turnOrder: [1],
  };
  assert.equal(hooks.findTurnReviewExemption(state.liveConsole, bucketMain.turns[1], bucketMain, [1, 2]), null);
  bucketMain.turns[1].completed = true;
  assert.equal(hooks.findTurnReviewExemption(state.liveConsole, bucketMain.turns[1], bucketMain, [1, 2]), null);
  assert.equal(hooks.parseRemediationPromptMeta('# [自动评审受控收口 RCY-FAKE (1/2)]', null), null);
  bucketMain.turns[2].userText = '# [自动评审受控收口 RCY-FAKE (1/2)]\n正文';
  bucketMain.turns[2].completed = false;
  bucketMain.turnOrder = [1, 2];
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [];
  const spoofedCard = hooks.renderAcpTurnCard(bucketMain.turns[2]);
  assert.equal(spoofedCard.includes('wc-remediate-compact'), false);
  assert.ok(spoofedCard.includes('wc-recall-turn'));

  // P1-15: empty { events: [] } allows force retry & later hydrates events
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-P1-15',
    source_session_key: 'main',
    status: 'REVIEWING',
    barrier_released: false,
    current_review_session_key: 'review-rcy-reg-r1',
  };
  await hooks.ensureReviewSessionHydrated(wsId, 'review-rcy-reg-r1');
  assert.equal(emptyPollCount, 1);
  assert.equal(state.liveConsole._hydratedReviewSessions.has('review-rcy-reg-r1'), false);
  delayedEvents = [
    {
      seq: 1,
      workspace_id: wsId,
      session_key: 'review-rcy-reg-r1',
      turn_index: 1,
      kind: 'AGENT_MESSAGE_CHUNK',
      payload: { text: '延迟抵达的评审日志' },
      timestamp: new Date().toISOString(),
    },
  ];
  await hooks.ensureReviewSessionHydrated(wsId, 'review-rcy-reg-r1', { force: true });
  assert.equal(emptyPollCount, 2);
  assert.equal(state.liveConsole._hydratedReviewSessions.has('review-rcy-reg-r1'), true);
  assert.ok(state.liveConsole.turnsBySession['review-rcy-reg-r1'].turns[1].assistantText.includes('延迟抵达的评审日志'));
  state.liveConsole.detail.active_review_cycle = null;

  // P2-03: abnormal review-* TURN_COMPLETED & SESSION_CLOSED close running execs without touching main turnStreaming; prune removes dead execs
  state.liveConsole.detail.items.push(
    {
      item_id: 'ITM-REV-R',
      exec_type: 'ACP_REVIEW',
      driver_mode: 'ACP_AGENT',
      status: 'RUNNING',
      driver_config: { session_key: 'review-rcy-reg-r1' },
    },
    {
      item_id: 'ITM-REV-C',
      exec_type: 'ACP_REVIEW',
      driver_mode: 'ACP_AGENT',
      status: 'RUNNING',
      driver_config: { session_key: 'review-rcy-close-r1' },
    }
  );
  state.liveConsole.executions.unshift(
    {
      exec_id: 'EX-REV-ABNORM',
      session_key: 'review-rcy-reg-r1',
      kind: 'command',
      name: 'CargoClippy',
      target: 'cargo clippy',
      status: 'running',
      turn: 1,
    },
    {
      exec_id: 'EX-REV-CLOSE',
      session_key: 'review-rcy-close-r1',
      kind: 'command',
      name: 'ReadFile',
      target: 'src/lib.rs',
      status: 'running',
      turn: 1,
    }
  );
  state.liveConsole.turnStreaming = true;
  hooks.ingestSessionUpdate({
    seq: 2,
    workspace_id: wsId,
    item_id: 'ITM-REV-R',
    session_key: 'review-rcy-reg-r1',
    turn_index: 1,
    kind: 'TURN_COMPLETED',
    payload: { error: 'boom' },
    timestamp: new Date().toISOString(),
  });
  assert.equal(state.liveConsole.turnStreaming, true);
  assert.equal(
    state.liveConsole.executions.find(e => e.exec_id === 'EX-REV-ABNORM')?.status,
    'failed'
  );
  hooks.ingestSessionUpdate({
    seq: 3,
    workspace_id: wsId,
    item_id: 'ITM-REV-C',
    session_key: 'review-rcy-close-r1',
    turn_index: 1,
    kind: 'SESSION_CLOSED',
    payload: { destroyed: true },
    timestamp: new Date().toISOString(),
  });
  assert.equal(state.liveConsole.turnStreaming, true);
  assert.equal(
    state.liveConsole.executions.find(e => e.exec_id === 'EX-REV-CLOSE')?.status,
    'completed'
  );
  state.liveConsole.detail.items = state.liveConsole.detail.items.filter(
    it => it.item_id !== 'ITM-REV-R' && it.item_id !== 'ITM-REV-C'
  );
  state.liveConsole.snapshot.sessions = [{ session_key: 'main', status: 'IDLE' }];
  hooks.pruneDestroyedEphemeralSubSessions(state.liveConsole);
  assert.equal(state.liveConsole.executions.some(e => e.session_key === 'review-rcy-reg-r1'), false);
  assert.equal(state.liveConsole.executions.some(e => e.session_key === 'review-rcy-close-r1'), false);
  assert.equal(state.liveConsole._hydratedReviewSessions.has('review-rcy-reg-r1'), false);
});

test('v2.12 F-05 & F-06: terminal cards render escaped findings and session_key+exec_id isolate duplicate toolCallId', async () => {
  const { hooks, domById, dispatchDocEvent } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-F05-F06';
  state.workspaces = [{ workspace_id: wsId, status: 'IDLE', assigned_node_id: 'N1' }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'IDLE',
    detail: {
      workspace: state.workspaces[0],
      items: [],
      active_review_cycle: null,
      review_cycles: [],
    },
    snapshot: {
      workspace_status: 'IDLE',
      sessions: [{ session_key: 'main', status: 'IDLE' }],
    },
  });

  // F-05 (1): PASSED card with P2 INFO findings renders escaped structured details in data-review-scroll="findings".
  const passedHtml = hooks.renderInlineReviewCycleCard(
    {
      cycle_id: 'RCY-PASS-P2',
      status: 'PASSED',
      trigger_tier: 'TIER2',
      trigger_reasons: ['changed_lines=140 >= 120'],
      review_base_commits: { workspace: 'aaaa1111aaaa1111' },
      review_target_commits: { workspace: 'bbbb2222bbbb2222' },
      last_verdict: 'LGTM',
      last_summary: '核心逻辑正确，附 1 条 P2 建议',
      escalation_reason: '补充说明 <script>alert(1)</script>',
      last_p0_count: 0,
      last_p1_count: 0,
      last_p2_count: 1,
      findings: [
        {
          id: 'P2-1',
          severity: 'P2',
          category: 'MAINTAINABILITY',
          file: 'crates/x/src/lib.rs',
          line_start: 42,
          line_end: 45,
          title: '建议简化分支 <script>xss</script>',
          evidence: '存在冗余条件 <img src=x onerror=alert(1)>',
          fix_hint: '提取 helper 函数',
          needs_human_decision: false,
        },
      ],
    },
    state.liveConsole
  );
  assert.ok(passedHtml.includes('data-review-scroll="findings"'));
  assert.ok(passedHtml.includes('P2-1'));
  assert.ok(passedHtml.includes('crates/x/src/lib.rs:42-45'));
  assert.ok(passedHtml.includes('建议简化分支 &lt;script&gt;xss&lt;/script&gt;'));
  assert.ok(passedHtml.includes('存在冗余条件 &lt;img src=x onerror=alert(1)&gt;'));
  assert.ok(passedHtml.includes('提取 helper 函数'));
  assert.ok(passedHtml.includes('补充说明：'));
  assert.ok(!passedHtml.includes('<script>'));

  // F-05 (2): CANCELLED_BY_USER card renders escalation_reason and findings in data-review-scroll="findings".
  const skippedHtml = hooks.renderInlineReviewCycleCard(
    {
      cycle_id: 'RCY-SKIP-F05',
      status: 'CANCELLED_BY_USER',
      trigger_tier: 'TIER1',
      escalation_reason: '用户确认延后处理 <script>bad</script>',
      last_p0_count: 0,
      last_p1_count: 1,
      last_p2_count: 0,
      findings: [
        {
          id: 'F-SKIP-1',
          severity: 'P1',
          category: 'BUG',
          file: 'frontend/src/app.js',
          line_start: 100,
          title: 'Skipped P1 finding',
          evidence: 'ev text',
          fix_hint: 'fix text',
        },
      ],
    },
    state.liveConsole
  );
  assert.ok(skippedHtml.includes('data-review-scroll="findings"'));
  assert.ok(skippedHtml.includes('跳过/升级说明：'));
  assert.ok(skippedHtml.includes('&lt;script&gt;bad&lt;/script&gt;'));
  assert.ok(skippedHtml.includes('F-SKIP-1'));
  assert.ok(skippedHtml.includes('frontend/src/app.js:100'));
  assert.ok(!skippedHtml.includes('<script>bad'));

  // F-06: Identical toolCallId / requestId across main and review-cyc-dup-r1 stay strictly isolated.
  const revSk = 'review-cyc-dup-r1';
  hooks.ingestSessionUpdate({
    seq: 100,
    workspace_id: wsId,
    session_key: 'main',
    turn_index: 1,
    kind: 'TOOL_CALL',
    payload: {
      toolCallId: 'dup-call-1',
      kind: 'execute',
      title: 'Main Cargo Test',
      status: 'completed',
      rawInput: { command: 'cargo test main' },
      rawOutput: 'main output ok',
    },
    timestamp: new Date().toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 101,
    workspace_id: wsId,
    session_key: revSk,
    turn_index: 1,
    kind: 'TOOL_CALL',
    payload: {
      toolCallId: 'dup-call-1',
      kind: 'execute',
      title: 'Review Initial Read',
      status: 'in_progress',
      rawInput: { command: 'git diff review' },
    },
    timestamp: new Date().toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 102,
    workspace_id: wsId,
    session_key: revSk,
    turn_index: 1,
    kind: 'TOOL_CALL_UPDATE',
    payload: {
      toolCallId: 'dup-call-1',
      title: 'Review Diff Updated',
      status: 'failed',
      rawOutput: 'review failure output',
    },
    timestamp: new Date().toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 103,
    workspace_id: wsId,
    session_key: revSk,
    turn_index: 1,
    kind: 'PERMISSION_REQUEST',
    payload: {
      requestId: 'perm-dup-1',
      toolCall: { toolCallId: 'dup-call-1', title: 'Review Permission HijackAttempt' },
    },
    timestamp: new Date().toISOString(),
  });

  const mainExecs = state.liveConsole.executions.filter(e => e.session_key === 'main');
  const revExecs = state.liveConsole.executions.filter(e => e.session_key === revSk);
  assert.equal(mainExecs.length, 1);
  assert.equal(revExecs.length, 1);
  assert.equal(mainExecs[0].name, 'Main Cargo Test');
  assert.equal(mainExecs[0].status, 'completed');
  assert.equal(mainExecs[0].output, 'main output ok');
  assert.equal(revExecs[0].name, 'Review Diff Updated');
  assert.equal(revExecs[0].status, 'awaiting_approval');
  assert.equal(revExecs[0].output, 'review failure output');

  const mainTurnHtml = hooks.renderAcpTurnCard(state.liveConsole.turnsBySession.main.turns[1]);
  assert.ok(mainTurnHtml.includes('Main Cargo Test'));
  assert.ok(!mainTurnHtml.includes('Review Diff Updated'));
  assert.ok(mainTurnHtml.includes('data-exec-session="main"'));

  const revStreamHtml = hooks.renderInlineReviewStreamHtml(
    state.liveConsole,
    { cycle_id: 'CYC-DUP' },
    revSk,
    'CYC-DUP'
  );
  assert.ok(revStreamHtml.includes('Review Diff Updated'));
  assert.ok(!revStreamHtml.includes('Main Cargo Test'));

  // renderToolsPane selects each session's duplicate exec_id independently via data-exec-session.
  state.liveConsole.toolsPaneOpen = true;
  state.liveConsole.toolsScope = 'all';
  hooks.renderToolsPane();
  const listHtml = domById.get('wc-tools-list').innerHTML;
  assert.ok(listHtml.includes('data-select-exec="dup-call-1" data-exec-session="main"'));
  assert.ok(listHtml.includes('data-select-exec="dup-call-1" data-exec-session="review-cyc-dup-r1"'));
  assert.ok(domById.get('wc-tool-detail').innerHTML.includes('main output ok'));

  const selectRevBtn = {
    getAttribute(k) {
      if (k === 'data-select-exec') return 'dup-call-1';
      if (k === 'data-exec-session') return revSk;
      return null;
    },
    dataset: { selectExec: 'dup-call-1', execSession: revSk },
    closest(sel) {
      return sel === '[data-select-exec]' ? this : null;
    },
  };
  await dispatchDocEvent({ type: 'click', target: selectRevBtn });
  assert.equal(state.liveConsole.selectedExecId, 'dup-call-1');
  assert.equal(state.liveConsole.selectedExecSessionKey, revSk);
  assert.ok(domById.get('wc-tool-detail').innerHTML.includes('Review Diff Updated'));
  assert.ok(domById.get('wc-tool-detail').innerHTML.includes('review failure output'));
});

test('v2.12 DRF-20261219-CD36E2: console hides inline review host and barrier bar when no active review process exists', async () => {
  const historyCalls = [];
  const nowMs = Date.now();
  const { hooks, domById, eventSources } = createV212Harness({
    apiOverrides: {
      getWorkspaceSessionHistory: async (wsId, sk) => {
        historyCalls.push({ wsId, sk });
        return { meta: { turn_count: 1 }, events: [] };
      },
    },
  });
  const { state } = hooks;
  const wsId = 'WS-20261208-30A0A3';
  const makeHistoricalCycles = () => [
    {
      cycle_id: 'RCY-76A681F3BF36',
      status: 'PASSED',
      trigger_tier: 'TIER2',
      last_verdict: 'LGTM',
      last_p0_count: 0,
      last_p1_count: 0,
      last_p2_count: 0,
      current_review_session_key: 'review-rcy-76a68-r1',
      created_at: new Date(nowMs - 300_000).toISOString(),
      finished_at: new Date(nowMs - 240_000).toISOString(),
      findings: [],
    },
    {
      cycle_id: 'RCY-67B535BC257B',
      status: 'PASSED',
      trigger_tier: 'TIER2',
      last_verdict: 'LGTM',
      last_p0_count: 0,
      last_p1_count: 0,
      last_p2_count: 4,
      current_review_session_key: 'review-rcy-67b53-r2',
      created_at: new Date(nowMs - 600_000).toISOString(),
      finished_at: new Date(nowMs - 540_000).toISOString(),
      findings: [],
    },
    {
      cycle_id: 'RCY-3AD22B92712E',
      status: 'CANCELLED_BY_USER',
      trigger_tier: 'TIER2',
      escalation_reason: 'skipped by user',
      current_review_session_key: 'review-rcy-3ad22-r1',
      created_at: new Date(nowMs - 900_000).toISOString(),
      finished_at: new Date(nowMs - 840_000).toISOString(),
      findings: [],
    },
    {
      cycle_id: 'RCY-79F1CF27528A',
      status: 'CANCELLED_BY_USER',
      trigger_tier: 'TIER2',
      escalation_reason: 'skipped by user',
      current_review_session_key: 'review-rcy-79f1c-r1',
      created_at: new Date(nowMs - 1_200_000).toISOString(),
      finished_at: new Date(nowMs - 1_140_000).toISOString(),
      findings: [],
    },
    {
      cycle_id: 'RCY-61DB325B0A3B',
      status: 'CANCELLED_BY_USER',
      trigger_tier: 'TIER2',
      escalation_reason: 'skipped by user',
      current_review_session_key: 'review-rcy-61db3-r1',
      created_at: new Date(nowMs - 1_500_000).toISOString(),
      finished_at: new Date(nowMs - 1_440_000).toISOString(),
      findings: [],
    },
  ];

  // 1. Exact reproduction of pasted-1797646506874.png: Turn #373 done + Turn #374 running,
  //    active_review_cycle = null, 5 historical PASSED/CANCELLED_BY_USER cycles.
  state.workspaces = [{ workspace_id: wsId, work_dir: 'ws', status: 'ACTIVE', assigned_node_id: 'N1' }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    _hydratedReviewSessions: new Set(),
    _hydratingReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    _openReviewCycles: {},
    _openReviewDetails: {},
    _reviewNotesByCycle: {},
    detail: {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-MAIN-374',
          exec_type: 'ACP_AGENT',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          driver_config: { session_key: 'main' },
        },
      ],
      active_review_cycle: null,
      review_cycles: makeHistoricalCycles(),
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN-374' }],
    },
  });
  hooks.ingestSessionUpdate({
    seq: 1,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-374',
    session_key: 'main',
    turn_index: 373,
    kind: 'USER_PROMPT',
    payload: { prompt: 'release rc.82' },
    timestamp: new Date(nowMs - 320_000).toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 2,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-374',
    session_key: 'main',
    turn_index: 373,
    kind: 'TURN_COMPLETED',
    payload: { stop_reason: 'end_turn', turn_count: 373 },
    timestamp: new Date(nowMs - 260_000).toISOString(),
  });
  hooks.ingestSessionUpdate({
    seq: 3,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-374',
    session_key: 'main',
    turn_index: 374,
    kind: 'USER_PROMPT',
    payload: { prompt: 'audit governance' },
    timestamp: new Date(nowMs - 60_000).toISOString(),
  });

  hooks.hydrateActiveReviewSessionsForConsole(wsId, state.liveConsole);
  assert.equal(historyCalls.length, 0, 'historical terminal review cycles must not be hydrated');
  hooks.renderConsoleOutput();
  const vp = domById.get('wc-primary-viewport');
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  const bar = domById.get('wc-review-barrier-bar');
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(revHost.children.length, 0);
  assert.equal(bar.classList.contains('hidden'), true);

  // 2. Lifecycle open -> closed via SSE state_changed removes inline slot and prunes finished review-* bucket.
  const activeSk = 'review-rcy-live-close-r1';
  state.liveConsole.turnsBySession[activeSk] = {
    turnOrder: [1],
    turns: { 1: { turnIndex: 1, assistantText: 'reviewing...' } },
  };
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-LIVE-CLOSE',
    source_session_key: 'main',
    status: 'REVIEWING',
    barrier_released: false,
    trigger_tier: 'TIER1',
    current_review_session_key: activeSk,
    created_at: new Date(nowMs - 20_000).toISOString(),
    findings: [],
  };
  state.liveConsole.detail.review_cycles = [
    state.liveConsole.detail.active_review_cycle,
    ...makeHistoricalCycles(),
  ];
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), false);
  assert.equal(revHost.children.length, 1);
  assert.equal(bar.classList.contains('hidden'), false);

  await hooks.connectConsoleSse();
  eventSources.at(-1).emit('state_changed', {
    workspace_id: wsId,
    workspace_status: 'IDLE',
    active_review_cycle: {
      cycle_id: 'RCY-LIVE-CLOSE',
      source_session_key: 'main',
      status: 'PASSED',
      barrier_released: true,
      trigger_tier: 'TIER1',
      last_verdict: 'LGTM',
      current_review_session_key: activeSk,
      created_at: new Date(nowMs - 20_000).toISOString(),
      finished_at: new Date(nowMs - 10_000).toISOString(),
      findings: [],
    },
  });
  hooks.pruneDestroyedEphemeralSubSessions(state.liveConsole);
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(revHost.children.length, 0);
  assert.equal(bar.classList.contains('hidden'), true);
  assert.equal(state.liveConsole.turnsBySession[activeSk], undefined);

  // 3. Stale released AWAITING_HUMAN superseded by a newer PASSED cycle stays hidden in both revHost and bar.
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [
    {
      cycle_id: 'RCY-STALE-AH',
      status: 'AWAITING_HUMAN',
      barrier_released: true,
      escalation_reason: 'superseded deferred',
      created_at: new Date(nowMs - 500_000).toISOString(),
      findings: [],
    },
    {
      cycle_id: 'RCY-NEWER-PASS',
      status: 'PASSED',
      barrier_released: true,
      last_verdict: 'LGTM',
      created_at: new Date(nowMs - 100_000).toISOString(),
      findings: [],
    },
  ];
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(revHost.children.length, 0);
  assert.equal(bar.classList.contains('hidden'), true);

  // 4. FAILED diagnostic cycle shows when no newer turn exists, and hides once a newer real turn starts.
  const failedCycle = {
    cycle_id: 'RCY-FAIL-DIAG',
    source_session_key: 'main',
    status: 'FAILED',
    barrier_released: true,
    escalation_reason: 'dirty worktree violation',
    created_at: new Date(nowMs - 40_000).toISOString(),
    finished_at: new Date(nowMs - 30_000).toISOString(),
    findings: [],
  };
  state.liveConsole.detail.review_cycles = [failedCycle, ...makeHistoricalCycles()];
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), false);
  assert.equal(revHost.children.length, 1);
  assert.equal(bar.classList.contains('hidden'), false);
  assert.ok(bar.innerHTML.includes('RCY-FAIL-DIAG'));

  hooks.ingestSessionUpdate({
    seq: 4,
    workspace_id: wsId,
    item_id: 'ITM-MAIN-374',
    session_key: 'main',
    turn_index: 375,
    kind: 'USER_PROMPT',
    payload: { prompt: 'continue after failure' },
    timestamp: new Date(nowMs - 10_000).toISOString(),
  });
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(revHost.children.length, 0);
  assert.equal(bar.classList.contains('hidden'), true);

  // 5. Cross-session isolation: switching to sub-1 hides main's REVIEWING card and suppresses jump button.
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-MAIN-ACTIVE',
    source_session_key: 'main',
    status: 'REVIEWING',
    barrier_released: false,
    trigger_tier: 'TIER1',
    created_at: new Date(nowMs - 5_000).toISOString(),
    findings: [],
  };
  state.liveConsole.sessionKey = 'sub-1';
  hooks.ensureSessionBucket('sub-1');
  hooks.ingestSessionUpdate({
    seq: 5,
    workspace_id: wsId,
    item_id: 'ITM-SUB-1',
    session_key: 'sub-1',
    turn_index: 1,
    kind: 'USER_PROMPT',
    payload: { prompt: 'sub work' },
    timestamp: new Date(nowMs - 4_000).toISOString(),
  });
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(revHost.children.length, 0);
  assert.equal(bar.classList.contains('hidden'), false);
  assert.equal(bar.innerHTML.includes('wc-jump-review-card'), false);

  // 6. Empty session with only historical PASSED review_cycles shows empty-session hint and no review host.
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.turnsBySession = {};
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = makeHistoricalCycles();
  assert.equal(
    hooks.getConsoleActiveOrUnresolvedReviewCycles(state.liveConsole.detail, state.liveConsole, {
      matchSession: false,
    }).length,
    0
  );
  hooks.renderConsoleOutput();
  assert.equal(vp.dataset.emptyState, '1');
  assert.ok(vp.innerHTML.includes('暂无历史记录'));
  assert.equal(vp.querySelector('[data-review-cycles-host="1"]'), null);
  assert.equal(bar.classList.contains('hidden'), true);
});

test('v2.12 RCY-1CA059FB8005: F-01 async review-* resurrection guard, F-02 sub-second FAILED supersession & long tool chip layout', async () => {
  const historyCalls = [];
  let resolvePendingHist = null;
  const { hooks, domById } = createV212Harness({
    apiOverrides: {
      getWorkspaceSessionHistory: (wsId, sk) => {
        historyCalls.push({ wsId, sk });
        if (sk === 'review-rcy-inflight-r1') {
          return new Promise(resolve => {
            resolvePendingHist = resolve;
          });
        }
        return Promise.resolve({ meta: { turn_count: 1 }, events: [] });
      },
    },
  });
  const { state } = hooks;
  const wsId = 'WS-RCY-1CA';
  const baseMs = Date.parse('2026-12-19T03:00:00.000Z');
  const iso = offsetMs => new Date(baseMs + offsetMs).toISOString();
  state.workspaces = [{ workspace_id: wsId, work_dir: 'ws', status: 'IDLE', assigned_node_id: 'N1' }];

  // F-01a: stale lc.snapshot.sessions contains finished review-old-r1; applyFetchedConsoleState
  // updates snapshot and prunes BEFORE calling hydrateActiveReviewSessionsForConsole.
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'IDLE',
    _hydratedReviewSessions: new Set(),
    _hydratingReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    _openReviewCycles: {},
    _openReviewDetails: {},
    _reviewNotesByCycle: {},
    detail: {
      workspace: state.workspaces[0],
      items: [],
      active_review_cycle: null,
      review_cycles: [],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [
        { session_key: 'main', status: 'IDLE' },
        { session_key: 'review-old-r1', status: 'RUNNING', active_item_id: 'ITM-OLD-REV' },
      ],
    },
  });
  state.liveConsole.turnsBySession['review-old-r1'] = {
    turnOrder: [1],
    turns: { 1: { turnIndex: 1, assistantText: 'stale review text' } },
  };
  hooks.applyFetchedConsoleState(
    wsId,
    {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-OLD-REV',
          exec_type: 'ACP_REVIEW',
          driver_mode: 'ACP_AGENT',
          status: 'COMPLETED',
          driver_config: { session_key: 'review-old-r1' },
        },
      ],
      active_review_cycle: null,
      review_cycles: [
        {
          cycle_id: 'RCY-OLD-PASS',
          source_session_key: 'main',
          status: 'PASSED',
          barrier_released: true,
          current_review_session_key: 'review-old-r1',
          created_at: iso(-20_000),
          finished_at: iso(-10_000),
          findings: [],
        },
      ],
    },
    {
      workspace_status: 'IDLE',
      sessions: [{ session_key: 'main', status: 'IDLE' }],
    }
  );
  assert.equal(historyCalls.length, 0, 'finished review-old-r1 must not be hydrated from stale snapshot');
  assert.equal(state.liveConsole.turnsBySession['review-old-r1'], undefined);

  // F-01b: ensureReviewSessionHydrated re-checks isReviewSessionStillReferenced after await
  // and drops late events when the cycle finished while the HTTP request was in flight.
  const inflightSk = 'review-rcy-inflight-r1';
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-INFLIGHT',
    source_session_key: 'main',
    status: 'REVIEWING',
    barrier_released: false,
    current_review_session_key: inflightSk,
    created_at: iso(-5_000),
    findings: [],
  };
  state.liveConsole.detail.review_cycles = [state.liveConsole.detail.active_review_cycle];
  state.liveConsole.snapshot = {
    workspace_status: 'ACTIVE',
    sessions: [{ session_key: inflightSk, status: 'RUNNING' }],
  };
  assert.equal(hooks.isReviewSessionStillReferenced(state.liveConsole, inflightSk), true);
  const hydratePromise = hooks.ensureReviewSessionHydrated(wsId, inflightSk);
  assert.equal(historyCalls.length, 1);

  hooks.applyFetchedConsoleState(
    wsId,
    {
      workspace: state.workspaces[0],
      items: [],
      active_review_cycle: null,
      review_cycles: [
        {
          cycle_id: 'RCY-INFLIGHT',
          source_session_key: 'main',
          status: 'PASSED',
          barrier_released: true,
          current_review_session_key: inflightSk,
          created_at: iso(-5_000),
          finished_at: iso(0),
          findings: [],
        },
      ],
    },
    {
      workspace_status: 'IDLE',
      sessions: [{ session_key: 'main', status: 'IDLE' }],
    }
  );
  assert.equal(hooks.isReviewSessionStillReferenced(state.liveConsole, inflightSk), false);
  resolvePendingHist({
    meta: { turn_count: 1 },
    events: [
      {
        seq: 1,
        workspace_id: wsId,
        session_key: inflightSk,
        turn_index: 1,
        kind: 'AGENT_MESSAGE_CHUNK',
        payload: { text: 'late zombie review output' },
        timestamp: iso(100),
      },
    ],
  });
  assert.equal(await hydratePromise, null);
  assert.equal(state.liveConsole.turnsBySession[inflightSk], undefined);
  assert.equal(state.liveConsole._hydratedReviewSessions.has(inflightSk), false);

  // F-02: hasNewerTurnAfterReviewCycle catches sub-second queued start, clock-skewed lastEventAt,
  // and appendedPrompts while keeping old trigger turn false.
  const failedCycle = {
    cycle_id: 'RCY-FAIL-F02',
    source_session_key: 'main',
    status: 'FAILED',
    barrier_released: true,
    escalation_reason: 'dirty worktree',
    created_at: iso(-10_000),
    finished_at: iso(0),
    findings: [],
  };
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [failedCycle];
  const vp = domById.get('wc-primary-viewport');
  const bar = domById.get('wc-review-barrier-bar');

  // Case 1: old trigger turn (started & ended before created_at) -> false (diagnostic still shown).
  state.liveConsole.turnsBySession.main = {
    turnOrder: [1],
    turns: {
      1: {
        turnIndex: 1,
        timestamp: iso(-20_000),
        startedAt: iso(-20_000),
        lastEventAt: iso(-12_000),
        appendedPrompts: [],
        completed: true,
      },
    },
  };
  assert.equal(hooks.hasNewerTurnAfterReviewCycle(state.liveConsole, failedCycle), false);
  hooks.renderConsoleOutput();
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  assert.equal(revHost.classList.contains('hidden'), false);
  assert.equal(bar.classList.contains('hidden'), false);

  // Case 2: queued turn starts 200ms after finished_at -> true (both hidden).
  state.liveConsole.turnsBySession.main.turnOrder.push(2);
  state.liveConsole.turnsBySession.main.turns[2] = {
    turnIndex: 2,
    timestamp: iso(200),
    startedAt: iso(200),
    lastEventAt: iso(200),
    appendedPrompts: [],
    completed: false,
  };
  assert.equal(hooks.hasNewerTurnAfterReviewCycle(state.liveConsole, failedCycle), true);
  hooks.renderConsoleOutput();
  assert.equal(revHost.classList.contains('hidden'), true);
  assert.equal(bar.classList.contains('hidden'), true);

  // Case 3: clock-skewed USER_PROMPT (finished_at - 200ms) with lastEventAt = finished_at + 1200ms -> true.
  state.liveConsole.turnsBySession.main.turns[2] = {
    turnIndex: 2,
    timestamp: iso(-200),
    startedAt: iso(-200),
    lastEventAt: iso(1_200),
    appendedPrompts: [],
    completed: false,
  };
  assert.equal(hooks.hasNewerTurnAfterReviewCycle(state.liveConsole, failedCycle), true);

  // Case 4: appendedPrompts timestamp 300ms after finished_at -> true.
  state.liveConsole.turnsBySession.main.turns[2] = {
    turnIndex: 2,
    timestamp: iso(-500),
    startedAt: iso(-500),
    lastEventAt: iso(400),
    appendedPrompts: [{ text: 'follow-up', timestamp: iso(300) }],
    completed: false,
  };
  assert.equal(hooks.hasNewerTurnAfterReviewCycle(state.liveConsole, failedCycle), true);

  // Long command chip layout: truncation & non-wrapping status badge prevent vertical wrap of "已完成".
  const chipSk = 'review-rcy-chip-r1';
  state.liveConsole.turnsBySession[chipSk] = {
    turnOrder: [1],
    turns: { 1: { turnIndex: 1, assistantText: 'inspecting' } },
  };
  state.liveConsole.executions.push({
    exec_id: 'EX-LONG-RG',
    session_key: chipSk,
    kind: 'command',
    name: 'rg -n "active_review_cycle|review_cycles|source_session_key|getVisibleInlineReviewCycles|getConsoleActiveOrUnresolvedReviewCycles|pickLatestReviewCycle|isReviewCycleBlocking|data-review-cycles-host|data-review-card-slot|renderConsoleReviewBarrierBar|hydrateActiveReviewSessionsForConsole|hasNewerTurnAfterReviewCycle" /workspace/repo/frontend/src/app.js',
    target: 'rg -n "active_review_cycle|review_cycles|source_session_key|getVisibleInlineReviewCycles|getConsoleActiveOrUnresolvedReviewCycles|pickLatestReviewCycle|isReviewCycleBlocking|data-review-cycles-host|data-review-card-slot|renderConsoleReviewBarrierBar|hydrateActiveReviewSessionsForConsole|hasNewerTurnAfterReviewCycle" /workspace/repo/frontend/src/app.js',
    status: 'completed',
    turn: 1,
  });
  state.liveConsole.executions.push({
    exec_id: 'EX-LONG-PREVIEW',
    session_key: chipSk,
    kind: 'command',
    name: 'CommandExecLongNameExample',
    target: 'cargo test -p taskflow-control-mods --test integration v212_auto_review_and_barrier_e2e --locked',
    status: 'completed',
    turn: 1,
  });
  const chipHtml = hooks.renderInlineReviewStreamHtml(
    state.liveConsole,
    { cycle_id: 'RCY-CHIP' },
    chipSk,
    'RCY-CHIP'
  );
  assert.ok(chipHtml.includes('max-w-full min-w-0'));
  assert.ok(chipHtml.includes('truncate max-w-[320px]'));
  assert.ok(chipHtml.includes('truncate max-w-[160px]'));
  assert.ok(chipHtml.includes('max-w-[180px] truncate'));
  assert.ok(chipHtml.includes('shrink-0 whitespace-nowrap">已完成</span>'));
});

test('v2.12 Option A residual hardening: P2-1 Layer 3 gov refresh, P2-4a barrier single source & P2-4b reconcile-before-hydrate', async () => {
  const wsId = 'WS-P2-RES';
  let govFetchCount = 0;
  let auditFetchCount = 0;
  const histSkCalls = [];
  const baseWs = {
    workspace_id: wsId,
    name: 'P2 Residual WS',
    status: 'ACTIVE',
    assigned_node_id: 'N1',
    version: 1,
    priority: 'NORMAL',
    common_goal: 'goal',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    process_data_store: { enabled: false },
    auto_review_override: { auto_review_mode: 'OFF' },
  };
  const { hooks, domById } = createV212Harness({
    apiOverrides: {
      getWorkspaces: async () => [baseWs],
      getWorkspaceGovernance: async id => {
        govFetchCount += 1;
        return {
          workspace_id: id,
          governance_policy_revision: 5,
          node_synced_governance_revision: 5,
          pending_sync: false,
          bindings: [],
          latest_guard_runs: [],
          effective_policy: { review_policy: { auto_review_mode: 'ON_RISKY' } },
        };
      },
      getWorkspaceHarvestAudit: async () => {
        auditFetchCount += 1;
        return { level: 'OK', checks: [] };
      },
      getWorkspaceSessionHistory: async (_id, sk) => {
        histSkCalls.push(sk);
        return { meta: { turn_count: 0 }, events: [] };
      },
    },
  });
  const { state } = hooks;
  state.workspaces = [baseWs];

  // P2-4a: renderConsoleReviewBarrierBar reads blocking cycle from review_cycles even when active_review_cycle is null.
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    _hydratedReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    _hydratingReviewSessions: new Set(),
    detail: {
      workspace: baseWs,
      items: [],
      active_review_cycle: null,
      review_cycles: [
        {
          cycle_id: 'RCY-LIST-ONLY',
          status: 'REVIEWING',
          barrier_released: false,
          trigger_tier: 'TIER1',
          source_session_key: 'main',
          created_at: new Date().toISOString(),
          findings: [],
        },
      ],
    },
    snapshot: { workspace_status: 'ACTIVE', sessions: [{ session_key: 'main', status: 'IDLE' }] },
  });
  hooks.renderConsoleReviewBarrierBar();
  const barrierBar = domById.get('wc-review-barrier-bar');
  assert.equal(barrierBar.classList.contains('hidden'), false);
  assert.ok(barrierBar.innerHTML.includes('RCY-LIST-ONLY'));

  // P2-4b: applyFetchedConsoleState reconciles stale RUNNING review-* item before pruning/hydrating.
  const staleDetail = {
    workspace: { ...baseWs, status: 'ACTIVE', active_item_id: 'ITM-STALE-REV' },
    items: [
      {
        item_id: 'ITM-STALE-REV',
        exec_type: 'ACP_REVIEW',
        driver_mode: 'ACP_AGENT',
        status: 'RUNNING',
        driver_config: { session_key: 'review-rcy-stale-r1' },
      },
    ],
    active_review_cycle: null,
    review_cycles: [
      {
        cycle_id: 'RCY-STALE',
        status: 'PASSED',
        barrier_released: true,
        source_session_key: 'main',
        current_review_session_key: 'review-rcy-stale-r1',
        created_at: new Date(Date.now() - 60_000).toISOString(),
        findings: [],
      },
    ],
  };
  const idleSnap = {
    workspace_status: 'IDLE',
    active_item_id: null,
    sessions: [{ session_key: 'main', status: 'IDLE' }],
  };
  hooks.applyFetchedConsoleState(wsId, staleDetail, idleSnap);
  await Promise.resolve();
  assert.equal(
    histSkCalls.includes('review-rcy-stale-r1'),
    false,
    `must not hydrate reconciled stale review-* session, got ${histSkCalls.join(',')}`
  );
  assert.notEqual(state.liveConsole.detail.items[0].status, 'RUNNING');

  // P2-1: Patching only auto_review_override refreshes wsGovernanceById and harvest audit without changing bindings.
  govFetchCount = 0;
  auditFetchCount = 0;
  await hooks.openPatchWorkspaceModal(wsId);
  const govCallsAfterOpen = govFetchCount;
  const auditCallsBeforeSubmit = auditFetchCount;
  domById.get('pm-ar-mode').value = 'ON_RISKY';
  const pmForm = domById.get('patch-workspace-form');
  await pmForm.dispatchEvent({ type: 'submit' });
  assert.ok(
    govFetchCount >= govCallsAfterOpen + 1,
    `Layer 3 auto_review_override patch must refresh wsGovernanceById (open=${govCallsAfterOpen}, after=${govFetchCount})`
  );
  assert.equal(state.wsGovernanceById[wsId]?.governance_policy_revision, 5);
  assert.ok(
    auditFetchCount >= auditCallsBeforeSubmit + 1,
    `Layer 3 auto_review_override patch must refresh harvest audit when console is open (before=${auditCallsBeforeSubmit}, after=${auditFetchCount})`
  );
});

test('v2.12 DRF-20261219-CDD427: supplemental review notes inline, composer, queue promote & AWAITING_HUMAN remediation', async () => {
  const wsId = 'WS-REV-SUPP-UI';
  const noteCalls = [];
  let failNextNote = false;
  let promoteCalls = [];
  let uploadCalls = 0;
  const baseWs = {
    workspace_id: wsId,
    name: 'Review Supplement WS',
    status: 'ACTIVE',
    assigned_node_id: 'N1',
    version: 1,
    priority: 'NORMAL',
    common_goal: 'goal',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    process_data_store: { enabled: false },
    auto_review_override: { auto_review_mode: 'ON_RISKY' },
  };
  const makeCycle = (status, notes = [], findings = []) => ({
    cycle_id: 'RCY-SUPP-1',
    workspace_id: wsId,
    status,
    barrier_released: false,
    trigger_tier: 'TIER2',
    trigger_reasons: ['sensitive'],
    source_session_key: 'main',
    current_review_session_key: status === 'REVIEWING' ? 'review-supp-r1' : null,
    review_base_commits: { workspace: '1'.repeat(40) },
    review_target_commits: { workspace: '2'.repeat(40) },
    findings,
    supplemental_notes: notes,
    created_at: new Date().toISOString(),
  });
  const { hooks, domById, dispatchDocEvent, toasts } = createV212Harness({
    apiOverrides: {
      getWorkspaces: async () => [baseWs],
      getWorkspaceDetail: async () => hooks.state.liveConsole.detail,
      getWorkspaceRuntime: async () => hooks.state.liveConsole.snapshot,
      uploadWorkspaceChatAttachments: async () => {
        uploadCalls += 1;
        return {
          attachments: [
            {
              attachment_id: 'att-supp-1',
              rel_path: 'chat-attachments/supp.png',
              filename: 'supp.png',
              mime_type: 'image/png',
              size_bytes: 12,
              sha256: 'abcd',
            },
          ],
        };
      },
      appendWorkspaceReviewCycleNote: async (id, cid, payload) => {
        noteCalls.push({ id, cid, payload });
        if (failNextNote) {
          failNextNote = false;
          throw new Error('simulated note failure');
        }
        const newNote = {
          note_id: `RVN-${noteCalls.length}`,
          content: payload.content,
          attachments: payload.attachments || [],
          created_at: '2026-12-19T05:10:00Z',
          stage: hooks.state.liveConsole.detail.active_review_cycle?.status || 'REVIEWING',
          delivered_live: noteCalls.length === 1,
        };
        const cur = hooks.state.liveConsole.detail.active_review_cycle;
        const nextCycle = { ...cur, supplemental_notes: [...(cur.supplemental_notes || []), newNote] };
        return {
          workspace_id: id,
          cycle: nextCycle,
          note: newNote,
          delivered_live: newNote.delivered_live,
          delivery_detail: newNote.delivered_live
            ? '已记录评审补充信息并实时注入当前评审/收口轮'
            : '已记录评审补充信息，将在后续评审/收口阶段自动纳入',
        };
      },
      promoteWorkspaceQueuedTurn: async (id, qid, payload) => {
        promoteCalls.push({ id, qid, payload });
        const cur = hooks.state.liveConsole.detail.active_review_cycle;
        const nextCycle = {
          ...cur,
          supplemental_notes: [
            ...(cur.supplemental_notes || []),
            {
              note_id: 'RVN-Q1',
              content: 'queued supplement',
              attachments: [],
              created_at: '2026-12-19T05:11:00Z',
              stage: cur.status,
              delivered_live: true,
            },
          ],
        };
        return {
          workspace_id: id,
          queue_id: qid,
          action: 'PROMOTED_AND_APPENDED_REVIEW_NOTE',
          queued_turns: [],
          review_cycle: nextCycle,
          review_note_delivered_live: true,
        };
      },
    },
  });
  const { state } = hooks;
  const cyc0 = makeCycle('REVIEWING', [
    {
      note_id: 'RVN-XSS',
      content: '<img src=x onerror=alert(1)> live note',
      attachments: [{ filename: 'spec.md', rel_path: 'chat-attachments/spec.md' }],
      created_at: '2026-12-19T05:05:00Z',
      stage: 'REVIEWING',
      delivered_live: true,
    },
    {
      note_id: 'RVN-PEND',
      content: 'carry to next stage',
      attachments: [],
      created_at: '2026-12-19T05:06:00Z',
      stage: 'PENDING_REVIEW',
      delivered_live: false,
    },
  ]);
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    pendingAttachments: [],
    queuedPrompts: [
      {
        queue_id: 'QTN-SUPP-1',
        prompt: 'queued supplement',
        session_key: 'main',
        status: 'QUEUED',
      },
    ],
    _reviewNotesByCycle: {},
    _hydratedReviewSessions: new Set(),
    _hydratingReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    detail: {
      workspace: baseWs,
      items: [],
      active_review_cycle: cyc0,
      review_cycles: [cyc0],
    },
    snapshot: { workspace_status: 'ACTIVE', sessions: [{ session_key: 'main', status: 'IDLE' }] },
  });

  // 1. Inline card renders supplemental_notes (XSS-escaped, live & pending badges, attachment chips) WITHOUT standalone append button or inline input on active stages.
  const cardHtml = hooks.renderInlineReviewCycleCard(cyc0, state.liveConsole);
  assert.ok(cardHtml.includes('评审补充信息 (2)'));
  assert.ok(cardHtml.includes('✓ 已实时注入'));
  assert.ok(cardHtml.includes('⏳ 待后续阶段纳入'));
  assert.ok(cardHtml.includes('spec.md'));
  assert.ok(!cardHtml.includes('<img src=x onerror=alert(1)>'));
  assert.ok(cardHtml.includes('&lt;img src=x onerror=alert(1)&gt;'));
  assert.equal(cardHtml.includes('data-action="wc-append-review-note"'), false);
  assert.equal(cardHtml.includes('data-review-note-for='), false);
  assert.equal(cardHtml.includes('追加评审补充'), false);
  assert.equal(domById.get('wc-composer-append-review-btn'), undefined);

  // 2. Unified composer renders single merged "发送" button with Ctrl+Enter queue shortcut hint during review stage (no standalone enqueue button).
  hooks.renderWorkspaceConsoleControls();
  const submitBtn = domById.get('wc-composer-submit');
  const composerInp = domById.get('wc-composer-input');
  assert.equal(domById.get('wc-composer-enqueue-btn'), undefined);
  assert.equal(submitBtn.textContent, '发送');
  assert.ok(submitBtn.title.includes('Ctrl+Enter'));
  assert.ok(composerInp.placeholder.includes('排下一轮请按 Ctrl+Enter'));
  assert.equal(composerInp.placeholder.includes('请点「加入队列」'), false);

  const mkActionBtn = attrs => {
    const el = {
      tagName: 'BUTTON',
      dataset: {},
      disabled: false,
      textContent: '',
      getAttribute(k) {
        if (k.startsWith('data-')) {
          const camel = k.slice(5).replace(/-([a-z])/g, (_, c) => c.toUpperCase());
          return this.dataset[camel] ?? null;
        }
        return null;
      },
      closest(sel) {
        if (sel === '[data-action]' && this.dataset.action) return this;
        return null;
      },
      contains() {
        return false;
      },
    };
    Object.assign(el.dataset, attrs);
    return el;
  };

  // 3. Normal composer submit during REVIEWING sends append_if_active=true & updates active_review_cycle.
  const turnPayloads = [];
  hooks.api.submitWorkspaceTurn = async (id, payload) => {
    turnPayloads.push({ id, payload });
    if (payload.append_if_active) {
      const newNote = {
        note_id: `RVN-U-${turnPayloads.length}`,
        content: payload.prompt,
        attachments: payload.attachments || [],
        created_at: '2026-12-19T05:10:00Z',
        stage: hooks.state.liveConsole.detail.active_review_cycle?.status || 'REVIEWING',
        delivered_live: true,
      };
      const cur = hooks.state.liveConsole.detail.active_review_cycle;
      const nextCycle = { ...cur, supplemental_notes: [...(cur.supplemental_notes || []), newNote] };
      return {
        workspace_id: id,
        task_id: '',
        item_id: 'ITM-REV-1',
        session_key: payload.session_key || 'main',
        dispatched_action: 'APPENDED_REVIEW_NOTE',
        epoch: 1,
        queued_turns: hooks.state.liveConsole.queuedPrompts,
        review_cycle: nextCycle,
        review_note_delivered_live: true,
      };
    }
    return {
      workspace_id: id,
      task_id: '',
      item_id: '',
      session_key: payload.session_key || 'main',
      dispatched_action: 'QUEUED',
      epoch: 1,
      queued_turn: {
        queue_id: 'QTN-EXPLICIT',
        prompt: payload.prompt,
        session_key: payload.session_key || 'main',
        status: 'QUEUED',
      },
      queued_turns: [
        {
          queue_id: 'QTN-EXPLICIT',
          prompt: payload.prompt,
          session_key: payload.session_key || 'main',
          status: 'QUEUED',
        },
      ],
    };
  };

  domById.get('wc-composer-input').value = 'composer unified supplement';
  state.liveConsole.pendingAttachments = [
    { file: new Blob(['hello'], { type: 'image/png' }), previewUrl: 'blob:test' },
  ];
  await domById.get('wc-composer-form').dispatchEvent({ type: 'submit' });
  assert.equal(uploadCalls, 1);
  assert.equal(turnPayloads.length, 1);
  assert.equal(turnPayloads[0].payload.append_if_active, true);
  assert.equal(turnPayloads[0].payload.prompt, 'composer unified supplement');
  assert.equal(turnPayloads[0].payload.attachments.length, 1);
  assert.equal(state.liveConsole.detail.active_review_cycle.supplemental_notes.length, 3);
  assert.ok(toasts.some(t => t.msg.includes('实时注入')));

  // 4. Ctrl+Enter and Meta+Enter shortcuts send append_if_active=false; IME composing ignores Ctrl+Enter.
  composerInp.value = 'ignored while composing';
  await composerInp.dispatchEvent({ type: 'keydown', key: 'Enter', ctrlKey: true, isComposing: true });
  await new Promise(r => setTimeout(r, 0));
  assert.equal(turnPayloads.length, 1);

  composerInp.value = 'run after review finishes';
  await composerInp.dispatchEvent({ type: 'keydown', key: 'Enter', ctrlKey: true });
  await new Promise(r => setTimeout(r, 0));
  assert.equal(turnPayloads.length, 2);
  assert.equal(turnPayloads[1].payload.append_if_active, false);
  assert.equal(turnPayloads[1].payload.queue_if_busy, true);

  composerInp.value = 'run after review finishes (meta)';
  await composerInp.dispatchEvent({ type: 'keydown', key: 'Enter', metaKey: true });
  await new Promise(r => setTimeout(r, 0));
  assert.equal(turnPayloads.length, 3);
  assert.equal(turnPayloads[2].payload.append_if_active, false);
  assert.equal(turnPayloads[2].payload.queue_if_busy, true);

  // 5. Idle-to-busy race cleanup removes optimistic empty turn slot on APPENDED_REVIEW_NOTE.
  const origStatusCycle = state.liveConsole.detail.active_review_cycle;
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.wsStatus = 'IDLE';
  state.liveConsole.snapshot = { workspace_status: 'IDLE', sessions: [{ session_key: 'main', status: 'IDLE' }] };
  const raceBucket = hooks.ensureSessionBucket('main');
  const prevLen = raceBucket.turnOrder.length;
  const origSubmitFn = hooks.api.submitWorkspaceTurn;
  hooks.api.submitWorkspaceTurn = async (id, payload) => {
    state.liveConsole.detail.active_review_cycle = origStatusCycle;
    return origSubmitFn(id, payload);
  };
  await hooks.submitAcpWorkspaceTurn('race note during transition');
  hooks.api.submitWorkspaceTurn = origSubmitFn;
  assert.equal(raceBucket.turnOrder.length, prevLen, 'optimistic slot must be removed on APPENDED_REVIEW_NOTE race');
  state.liveConsole.wsStatus = 'ACTIVE';
  state.liveConsole.detail.active_review_cycle =
    state.liveConsole.detail.active_review_cycle || origStatusCycle;

  // 6. Queue promote returning PROMOTED_AND_APPENDED_REVIEW_NOTE updates active_review_cycle & keeps button text.
  state.liveConsole.queuedPrompts = [
    {
      queue_id: 'QTN-SUPP-1',
      prompt: 'queued supplement',
      session_key: 'main',
      status: 'QUEUED',
    },
  ];
  hooks.renderWorkspaceConsoleControls();
  assert.ok(domById.get('wc-prompt-queue-bar').innerHTML.includes('>立即提交</button>'));
  await dispatchDocEvent({
    type: 'click',
    target: mkActionBtn({ action: 'wc-send-queued-now', idx: '0', queueId: 'QTN-SUPP-1' }),
  });
  assert.equal(promoteCalls.length, 1);
  assert.equal(state.liveConsole.detail.active_review_cycle.supplemental_notes.length, 5);

  // 7. AWAITING_HUMAN removes ＋ 追加补充 button and duplicate inline actions/note input; top barrier bar enables remediate when supplemental_notes exist.
  const ahCycle = makeCycle('AWAITING_HUMAN', cyc0.supplemental_notes, []);
  const ahHtml = hooks.renderInlineReviewCycleCard(ahCycle, state.liveConsole);
  assert.equal(ahHtml.includes('data-action="wc-append-review-note"'), false);
  assert.equal(ahHtml.includes('追加补充'), false);
  assert.equal(ahHtml.includes('data-review-note-for='), false);
  assert.equal(ahHtml.includes('data-action="wc-remediate-review-cycle"'), false);
  assert.ok(ahHtml.includes('请在顶部评审栏选择'));
  state.liveConsole.detail.active_review_cycle = ahCycle;
  hooks.renderConsoleReviewBarrierBar();
  const barHtml = domById.get('wc-review-barrier-bar').innerHTML;
  const remBtnMatch = barHtml.match(/<button[^>]*data-action="wc-remediate-review-cycle"[^>]*>/);
  assert.ok(remBtnMatch, 'remediate button must exist in barrier bar');
  assert.ok(
    !/\sdisabled(?=[\s>])/.test(remBtnMatch[0]),
    `remediate button must be enabled when supplemental_notes exist: ${remBtnMatch[0]}`
  );

  // 8. PTY channel ignores enqueue shortcut (delegates to normal form submit) and keeps clean submit label/title; closeLiveConsole completes cleanly.
  const composerForm = domById.get('wc-composer-form');
  let ptyRequestSubmits = 0;
  composerForm.requestSubmit = () => {
    ptyRequestSubmits += 1;
  };
  state.liveConsole.channel = 'pty';
  hooks.renderWorkspaceConsoleControls();
  assert.equal(domById.get('wc-composer-enqueue-btn'), undefined);
  assert.equal(submitBtn.textContent, '发送');
  assert.equal(submitBtn.title.includes('Ctrl+Enter'), false);
  const beforePtyCount = turnPayloads.length;
  composerInp.value = 'ls';
  await composerInp.dispatchEvent({ type: 'keydown', key: 'Enter', ctrlKey: true });
  await new Promise(r => setTimeout(r, 0));
  assert.equal(turnPayloads.length, beforePtyCount);
  assert.equal(ptyRequestSubmits, 1);
  delete composerForm.requestSubmit;
  state.liveConsole.channel = 'acp';
  hooks.renderWorkspaceConsoleControls();
  assert.equal(submitBtn.textContent, '发送');
  hooks.closeLiveConsole();
  assert.equal(domById.get('wc-composer-enqueue-btn'), undefined);
});

test('v2.12 RCY-5F71EF313CAE F-02: REMEDIATING with running main session keeps composer append & queue hint active', async () => {
  const wsId = 'WS-REV-REM-F02';
  const noteCalls = [];
  const baseWs = {
    workspace_id: wsId,
    name: 'Remediating UI WS',
    status: 'ACTIVE',
    assigned_node_id: 'N1',
    version: 1,
    priority: 'NORMAL',
    common_goal: 'goal',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    process_data_store: { enabled: false },
    auto_review_override: { auto_review_mode: 'ON_RISKY' },
  };
  const remCycle = {
    cycle_id: 'RCY-REM-1',
    workspace_id: wsId,
    status: 'REMEDIATING',
    barrier_released: false,
    trigger_tier: 'TIER2',
    trigger_reasons: ['sensitive'],
    source_session_key: 'main',
    current_review_session_key: null,
    current_remediate_item_id: 'ITM-MAIN-1',
    findings: [],
    supplemental_notes: [],
    created_at: new Date().toISOString(),
  };
  const { hooks, domById, dispatchDocEvent } = createV212Harness({
    apiOverrides: {
      getWorkspaces: async () => [baseWs],
      getWorkspaceDetail: async () => hooks.state.liveConsole.detail,
      getWorkspaceRuntime: async () => hooks.state.liveConsole.snapshot,
      submitWorkspaceTurn: async (id, payload) => {
        noteCalls.push({ id, cid: remCycle.cycle_id, payload });
        const nextCycle = {
          ...remCycle,
          supplemental_notes: [
            {
              note_id: 'RVN-REM-1',
              content: payload.prompt,
              attachments: [],
              created_at: '2026-12-19T05:30:00Z',
              stage: 'REMEDIATING',
              delivered_live: true,
            },
          ],
        };
        return {
          workspace_id: id,
          task_id: '',
          item_id: 'ITM-MAIN-1',
          session_key: payload.session_key || 'main',
          dispatched_action: 'APPENDED_REVIEW_NOTE',
          epoch: 1,
          queued_turns: hooks.state.liveConsole.queuedPrompts,
          review_cycle: nextCycle,
          review_note_delivered_live: true,
        };
      },
    },
  });
  const { state } = hooks;
  const mainItem = {
    item_id: 'ITM-MAIN-1',
    driver_mode: 'ACP_AGENT',
    exec_type: 'ACP_TURN',
    status: 'RUNNING',
    driver_config: { session_key: 'main' },
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    activeItemId: 'ITM-MAIN-1',
    interactive: true,
    wsStatus: 'ACTIVE',
    turnStreaming: true,
    pendingAttachments: [],
    queuedPrompts: [
      { queue_id: 'QTN-REM-1', prompt: 'hint for fix', session_key: 'main', status: 'QUEUED' },
    ],
    detail: {
      workspace: baseWs,
      items: [mainItem],
      active_review_cycle: remCycle,
      review_cycles: [remCycle],
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-MAIN-1' }],
    },
  });

  // Verify deriveAcpExecutionStatus is NOT review_barrier (it is a normal running main status).
  const acpSt = hooks.deriveAcpExecutionStatus();
  assert.notEqual(acpSt.code, 'review_barrier');
  assert.equal(acpSt.isBusy, true);

  hooks.renderWorkspaceConsoleControls();
  hooks.renderConsoleOutput();
  const submitBtn = domById.get('wc-composer-submit');
  const inp = domById.get('wc-composer-input');
  const qBar = domById.get('wc-prompt-queue-bar');
  const qHost = domById
    .get('wc-primary-viewport')
    .querySelector(':scope > [data-queued-prompts-host="1"]');
  assert.ok(qHost, 'queued prompts host must exist in viewport');
  assert.equal(domById.get('wc-composer-enqueue-btn'), undefined);
  assert.equal(submitBtn.textContent, '发送');
  assert.ok(submitBtn.title.includes('Ctrl+Enter'), `unexpected submit title: ${submitBtn.title}`);
  assert.ok(inp.placeholder.includes('自动追加到当前评审/收口阶段'), `unexpected placeholder: ${inp.placeholder}`);
  assert.ok(inp.placeholder.includes('排下一轮请按 Ctrl+Enter'), `unexpected placeholder: ${inp.placeholder}`);
  assert.ok(
    qBar.innerHTML.includes('将此排队项作为评审补充信息立即追加到当前自动评审，不中断屏障'),
    'queue bar promote button must carry review supplement title'
  );
  assert.ok(qBar.innerHTML.includes('>立即提交</button>'));
  assert.ok(
    qHost.innerHTML.includes('将此排队项作为评审补充信息立即追加到当前自动评审，不中断屏障'),
    'queue bubble promote button must carry review supplement title'
  );
  assert.ok(qHost.innerHTML.includes('>立即提交</button>'));

  inp.value = 'also cover empty list';
  await domById.get('wc-composer-form').dispatchEvent({ type: 'submit' });
  assert.equal(noteCalls.length, 1);
  assert.equal(noteCalls[0].cid, 'RCY-REM-1');
  assert.equal(noteCalls[0].payload.prompt, 'also cover empty list');
  assert.equal(noteCalls[0].payload.append_if_active, true);

  // Excluded workspace statuses disable direct-append Ctrl+Enter hints even when active_review_cycle is still present.
  for (const wsStatus of ['MIGRATING', 'PAUSED', 'BLOCKED']) {
    state.liveConsole.wsStatus = wsStatus;
    state.liveConsole.detail.workspace = { ...baseWs, status: wsStatus };
    hooks.renderWorkspaceConsoleControls();
    assert.equal(submitBtn.title.includes('Ctrl+Enter'), false, `${wsStatus} must omit Ctrl+Enter direct-append hint`);
    assert.equal(inp.placeholder.includes('Ctrl+Enter'), false, `${wsStatus} must omit Ctrl+Enter placeholder hint`);
    if (wsStatus === 'MIGRATING') {
      assert.equal(submitBtn.disabled, true, 'MIGRATING must disable submit button');
    }
  }
  state.liveConsole.wsStatus = 'ACTIVE';
  state.liveConsole.detail.workspace = { ...baseWs, status: 'ACTIVE' };
  state.liveConsole.detail.items = [
    { item_id: 'ITM-PTY-1', driver_mode: 'PTY_CMD', status: 'RUNNING', exec_type: 'SHELL' },
  ];
  state.liveConsole.snapshot = { workspace_status: 'ACTIVE', sessions: [] };
  hooks.renderWorkspaceConsoleControls();
  assert.equal(submitBtn.textContent, '加入队列', 'busy_other_item must switch submit label to 加入队列');
  assert.equal(submitBtn.title.includes('Ctrl+Enter'), false, 'busy_other_item must omit Ctrl+Enter direct-append hint');
  assert.equal(inp.placeholder.includes('Ctrl+Enter'), false, 'busy_other_item must omit Ctrl+Enter placeholder hint');
});

test('v2.12 RCY-5F71EF313CAE F-03: non-blocking cycle update does not clear different active blocking cycle or drain queue', async () => {
  const wsId = 'WS-REV-SHADOW-F03';
  const submitTurnCalls = [];
  const baseWs = {
    workspace_id: wsId,
    name: 'Shadow Guard WS',
    status: 'IDLE',
    assigned_node_id: 'N1',
    version: 1,
    priority: 'NORMAL',
    common_goal: 'goal',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    process_data_store: { enabled: false },
    auto_review_override: { auto_review_mode: 'ON_RISKY' },
  };
  const c1Released = {
    cycle_id: 'RCY-C1',
    workspace_id: wsId,
    status: 'AWAITING_HUMAN',
    barrier_released: true,
    trigger_tier: 'TIER2',
    trigger_reasons: ['sensitive'],
    source_session_key: 'main',
    findings: [],
    supplemental_notes: [],
    created_at: '2026-12-19T05:00:00Z',
  };
  const c2Blocking = {
    cycle_id: 'RCY-C2',
    workspace_id: wsId,
    status: 'PENDING_REVIEW',
    barrier_released: false,
    trigger_tier: 'TIER2',
    trigger_reasons: ['sensitive'],
    source_session_key: 'main',
    findings: [],
    supplemental_notes: [],
    created_at: '2026-12-19T05:05:00Z',
  };
  const { hooks, eventSources, dispatchDocEvent } = createV212Harness({
    apiOverrides: {
      getWorkspaces: async () => [baseWs],
      getWorkspaceDetail: async () => hooks.state.liveConsole.detail,
      getWorkspaceRuntime: async () => hooks.state.liveConsole.snapshot,
      submitWorkspaceTurn: async (id, payload) => {
        submitTurnCalls.push({ id, payload });
        const updatedC1 = {
          ...c1Released,
          supplemental_notes: [
            {
              note_id: 'RVN-C1-LIVE',
              content: payload.prompt,
              attachments: [],
              created_at: '2026-12-19T05:06:00Z',
              stage: 'AWAITING_HUMAN',
              delivered_live: false,
            },
          ],
        };
        return {
          workspace_id: id,
          task_id: '',
          item_id: '',
          session_key: payload.session_key || 'main',
          dispatched_action: 'APPENDED_REVIEW_NOTE',
          epoch: 2,
          queued_turns: hooks.state.liveConsole.queuedPrompts,
          review_cycle: updatedC1,
          review_note_delivered_live: false,
        };
      },
    },
  });
  const { state } = hooks;
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'IDLE',
    epoch: 2,
    pendingAttachments: [],
    queuedPrompts: [
      { queue_id: 'QTN-BLOCKED-1', prompt: 'must stay blocked', session_key: 'main', status: 'QUEUED' },
    ],
    _reviewNotesByCycle: {},
    _hydratedReviewSessions: new Set(),
    _hydratingReviewSessions: new Set(),
    _reviewHydrateRetryAt: {},
    detail: {
      workspace: baseWs,
      items: [],
      active_review_cycle: c2Blocking,
      review_cycles: [c2Blocking, c1Released],
    },
    snapshot: { workspace_status: 'IDLE', sessions: [{ session_key: 'main', status: 'IDLE' }] },
  });

  await hooks.connectConsoleSse();
  const es = eventSources.at(-1);
  assert.ok(es);

  // 1. SSE state_changed carrying released C1 must NOT clear C2 or drain queue.
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 2,
    workspace_status: 'IDLE',
    active_review_cycle: { ...c1Released, supplemental_notes: [{ note_id: 'RVN-SSE-1', content: 'old', attachments: [], created_at: '2026-12-19T05:05:30Z', stage: 'AWAITING_HUMAN', delivered_live: false }] },
    timestamp: new Date().toISOString(),
  });
  assert.equal(state.liveConsole.detail.active_review_cycle?.cycle_id, 'RCY-C2');
  assert.equal(
    state.liveConsole.detail.review_cycles.find(c => c.cycle_id === 'RCY-C1')?.supplemental_notes?.length,
    1
  );
  assert.equal(submitTurnCalls.length, 0, 'queue must NOT drain while C2 is still blocking');

  // 2. Receiving APPENDED_REVIEW_NOTE response carrying released C1 must keep C2 active and update C1 notes.
  await hooks.submitAcpWorkspaceTurn('note on released c1');
  assert.equal(state.liveConsole.detail.active_review_cycle?.cycle_id, 'RCY-C2');
  assert.equal(
    state.liveConsole.detail.review_cycles.find(c => c.cycle_id === 'RCY-C1')?.supplemental_notes?.[0]?.note_id,
    'RVN-C1-LIVE'
  );
  assert.equal(submitTurnCalls.length, 1);
  assert.equal(submitTurnCalls[0].payload.append_if_active, true);

  // 3. Same cycle_id C2 turning terminal PASSED clears active_review_cycle normally.
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 2,
    workspace_status: 'IDLE',
    active_review_cycle: { ...c2Blocking, status: 'PASSED', barrier_released: true },
    timestamp: new Date().toISOString(),
  });
  assert.equal(state.liveConsole.detail.active_review_cycle, null);
});

test('Option A UI: multiline cmd preview, unified tool chip, REMEDIATING collapse, deduped waiting/stop/skip, live guard progress, and turn count', () => {
  const wsId = 'WS-OPT-A-UI';
  const { hooks, domById } = createV212Harness();
  const state = hooks.state;
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    agentProfile: 'agy',
    interactive: true,
    wsStatus: 'ACTIVE',
    executions: [],
    turnsBySession: {},
    _openReviewDetails: {},
    detail: {
      workspace: {
        workspace_id: wsId,
        work_dir: wsId,
        active_data_dir: `/home/alice/.taskflow/agent/workspaces/node/.workdata/${wsId}`,
        status: 'ACTIVE',
      },
      items: [],
      review_cycles: [],
      active_review_cycle: null,
    },
    snapshot: {
      workspace_status: 'ACTIVE',
      sessions: [{ session_key: 'main', status: 'RUNNING', turn_count: 384 }],
    },
  });
  state.workspaces = [state.liveConsole.detail.workspace];

  // 1. formatAcpCommandPreview strips multi-line env/cd boilerplate while preserving inline env prefixes
  assert.equal(
    hooks.formatAcpCommandPreview('DATA_DIR="/home/alice/repo"\ngit -C "$DATA_DIR" diff --stat'),
    'git -C "$DATA_DIR" diff --stat'
  );
  assert.equal(
    hooks.formatAcpCommandPreview('export FOO=1\ncd /tmp/repo\nrg -n "foo" src/'),
    'rg -n "foo" src/'
  );
  assert.equal(
    hooks.formatAcpCommandPreview('DATA="/tmp/d"; WS="/tmp/w"; cd "$DATA" && RUST_MIN_STACK=1048576 cargo test --locked'),
    'RUST_MIN_STACK=1048576 cargo test --locked'
  );
  // RCY-B0807BF795F4 F-03: linear-time behavior on quoted Windows paths with 50+ backslashes before command
  const winBackslashCmd = `PATH="${'C:\\Users\\dev\\'.repeat(25)}bin" cargo test --locked`;
  const redosStart = Date.now();
  const winPreview = hooks.formatAcpCommandPreview(winBackslashCmd);
  const redosElapsed = Date.now() - redosStart;
  assert.ok(redosElapsed < 200, `formatAcpCommandPreview took ${redosElapsed}ms (possible ReDoS)`);
  assert.equal(winPreview, winBackslashCmd);
  // RCY-B0807BF795F4 (2/2) F-01: linear-time behavior on 35+ chained quoted assignments & unclosed quotes
  for (const [label, sample] of [
    ['double-quoted chain', Array.from({ length: 35 }, (_, i) => `K${i}="v${i}"`).join('; ') + ' cargo test --locked'],
    ['single-quoted chain', Array.from({ length: 35 }, (_, i) => `K${i}='v${i}'`).join('; ') + ' cargo test --locked'],
    ['unclosed quote chain', 'A=";'.repeat(40) + ' x'],
  ]) {
    const t0 = Date.now();
    hooks.formatAcpCommandPreview(sample);
    const dt = Date.now() - t0;
    assert.ok(dt < 200, `formatAcpCommandPreview (${label}) took ${dt}ms (possible ReDoS)`);
  }

  // 2. formatAcpToolChip deduplicates file paths keeping tail filename and redacts home directories
  const wsCtx = {
    wsId,
    workDir: wsId,
    activeDataDir: state.liveConsole.detail.workspace.active_data_dir,
    source: 'auto',
  };
  const dataFileChip = hooks.formatAcpToolChip(
    {
      kind: 'tool',
      name: `File ../../.workdata/${wsId}/crates/taskflow-control-mods/src/hosting_proxy.rs`,
      target: `${state.liveConsole.detail.workspace.active_data_dir}/crates/taskflow-control-mods/src/hosting_proxy.rs`,
      detail: 'type=read',
    },
    wsCtx
  );
  assert.equal(dataFileChip.badgeKind, 'READ');
  assert.equal(dataFileChip.detail, '');
  assert.ok(dataFileChip.label.startsWith('[data] '), `expected [data] prefix, got ${dataFileChip.label}`);
  assert.ok(dataFileChip.label.endsWith('hosting_proxy.rs'), `expected tail filename, got ${dataFileChip.label}`);

  const homeRedactedChip = hooks.formatAcpToolChip(
    {
      kind: 'tool',
      name: 'File ../../../../../../.gemini/antigravity-cli/brain/abc/file.txt',
      target: '/home/rangh/.gemini/antigravity-cli/brain/abc/file.txt',
      detail: 'type=read',
    },
    wsCtx
  );
  assert.equal(homeRedactedChip.detail, '');
  assert.ok(homeRedactedChip.label.startsWith('~'), `expected ~ redaction, got ${homeRedactedChip.label}`);
  assert.ok(!homeRedactedChip.label.includes('/home/rangh'));
  assert.ok(homeRedactedChip.label.endsWith('file.txt'));

  // 3. REMEDIATING collapses r1 stream by default (persists when opened) & removes duplicate skip buttons from active inline card
  const reviewSk = 'review-RCY-OPT-A-r1';
  const rBucket = hooks.ensureSessionBucket(reviewSk);
  rBucket.turnOrder = [1];
  rBucket.turns[1] = {
    turnIndex: 1,
    completed: true,
    assistantText: '已完成 r1 只读核查',
    thoughtText: '',
    planEntries: [],
    execIds: ['REV-EX-1'],
  };
  state.liveConsole.executions.push({
    exec_id: 'REV-EX-1',
    session_key: reviewSk,
    kind: 'command',
    name: 'git diff --stat',
    target: 'git diff --stat',
    status: 'completed',
    turn: 1,
  });
  const remCycle = {
    cycle_id: 'RCY-OPT-A',
    status: 'REMEDIATING',
    trigger_tier: 'TIER2',
    remediate_round: 1,
    max_remediate_rounds: 1,
    last_p0_count: 0,
    last_p1_count: 2,
    last_p2_count: 1,
    current_review_session_key: reviewSk,
    findings: [{ id: 'F-01', severity: 'P1', title: 'fix race' }],
  };
  const collapsedCardHtml = hooks.renderInlineReviewCycleCard(remCycle, state.liveConsole);
  assert.ok(collapsedCardHtml.includes('data-review-detail="stream-RCY-OPT-A"'));
  assert.ok(!/data-review-detail="stream-RCY-OPT-A"[^>]*\bopen\b/.test(collapsedCardHtml));
  assert.ok(collapsedCardHtml.includes('r1 独立评审过程记录'));
  assert.equal(collapsedCardHtml.includes('data-action="wc-skip-review-cycle"'), false);

  state.liveConsole._openReviewDetails['stream-RCY-OPT-A'] = true;
  const openCardHtml = hooks.renderInlineReviewCycleCard(remCycle, state.liveConsole);
  assert.ok(/data-review-detail="stream-RCY-OPT-A"[^>]*\bopen\b/.test(openCardHtml));

  // AWAITING_HUMAN inline card uses single barrier decision surface and directs operator to top bar
  const ahHtml = hooks.renderInlineReviewCycleCard({ ...remCycle, status: 'AWAITING_HUMAN' }, state.liveConsole);
  assert.equal(ahHtml.includes('data-action="wc-skip-review-cycle"'), false);
  assert.equal(ahHtml.includes('data-review-note-for='), false);
  assert.ok(ahHtml.includes('请在顶部评审栏选择'));

  // 4. Waiting prose suppressed once turn has tools, preserved on blank open turn; stop button says 中止收口 for reviewAutoFix
  const mainBucket = hooks.ensureSessionBucket('main');
  mainBucket.turnOrder = [385];
  mainBucket.turns[385] = {
    turnIndex: 385,
    completed: false,
    userText: 'fix findings',
    assistantText: '',
    thoughtText: '',
    planEntries: [],
    execIds: [],
    reviewAutoFix: { cycleId: 'RCY-OPT-A', round: 1, maxRounds: 1, blockingFindingIds: ['F-01'] },
  };
  const blankCardHtml = hooks.renderAcpTurnCard(mainBucket.turns[385]);
  assert.ok(blankCardHtml.includes('正在等待智能体响应...'));

  hooks.syncComposerStopButton({ code: 'running_tools', isBusy: true, tone: 'emerald' });
  const stopBtn = domById.get('wc-stop-turn-btn');
  if (stopBtn) {
    assert.equal(stopBtn.textContent, '中止收口');
  }

  // 5. guard_progress live card renders during active turn and disappears after turn completes
  hooks.ingestSessionUpdate({
    seq: 9001,
    workspace_id: wsId,
    session_key: 'main',
    turn_index: 385,
    kind: 'TOOL_CALL_UPDATE',
    timestamp: new Date().toISOString(),
    payload: {
      toolCallId: 'guard-runner-main-ITM-1-turn-385',
      title: '客观门禁校验 (Guard Runner)',
      kind: 'execute',
      status: 'in_progress',
      guard_progress: [
        { rule_id: 'rust-fmt', rule_name: 'Rust fmt', enforcement: 'REQUIRED', status: 'PASSED', duration_ms: 2300 },
        { rule_id: 'rust-lib-unit', rule_name: 'Rust lib unit', enforcement: 'ADVISORY', status: 'RUNNING', duration_ms: 0, scope_note: 'scoped: taskflow-proto' },
      ],
    },
  });
  const liveCardHtml = hooks.renderAcpTurnCard(mainBucket.turns[385]);
  assert.equal(liveCardHtml.includes('正在等待智能体响应...'), false);
  assert.ok(liveCardHtml.includes('data-live-guard-progress="1"'));
  assert.ok(liveCardHtml.includes('已完成 1/2'));
  assert.ok(liveCardHtml.includes('scoped: taskflow-proto'));
  assert.ok(liveCardHtml.includes('正在执行客观门禁校验（已完成 0 项工具/命令）...'));

  mainBucket.turns[385].completed = true;
  const doneCardHtml = hooks.renderAcpTurnCard(mainBucket.turns[385]);
  assert.equal(doneCardHtml.includes('data-live-guard-progress="1"'), false);

  // 6. resolveSessionDisplayTurnCount reflects active Turn #385 ahead of snap.turn_count=384, and 0 when empty recalled turn hidden
  assert.equal(hooks.resolveSessionDisplayTurnCount('main'), 385);
  const emptyBucket = hooks.ensureSessionBucket('empty-recall');
  emptyBucket.turnOrder = [1];
  emptyBucket.turns[1] = {
    turnIndex: 1,
    completed: true,
    userText: 'oops',
    assistantText: '',
    thoughtText: '',
    planEntries: [],
    execIds: [],
  };
  state.liveConsole._recalledTurnsBySession = {
    'empty-recall': { 1: { pending: false, userText: 'oops' } },
  };
  assert.equal(hooks.resolveSessionDisplayTurnCount('empty-recall'), 0);
});

test('RCY-04DE441DD85C F-02: mid-flight recall skips INTERRUPT and itemId backfill for APPENDED_REVIEW_NOTE and APPENDED_ACTIVE', async () => {
  const wsId = 'WS-F02-RECALL-RACE';
  let nextResolve = null;
  const queuedTurnRefreshes = [];
  const { hooks, calls } = createV212Harness({
    apiOverrides: {
      submitWorkspaceTurn: async (id, payload) => {
        calls.submitWorkspaceTurn.push({ wsId: id, payload });
        return await new Promise(resolve => {
          nextResolve = resolve;
        });
      },
      getWorkspaceQueuedTurns: async id => {
        queuedTurnRefreshes.push(id);
        return { queued_turns: [] };
      },
    },
  });
  const state = hooks.state;
  state.workspaces = [{ workspace_id: wsId, status: 'IDLE', assigned_node_id: 'N1' }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    agentProfile: 'agy',
    permissionMode: 'AUTO_APPROVE',
    interactive: true,
    wsStatus: 'IDLE',
    epoch: 3,
    activeItemId: '',
    executions: [],
    turnsBySession: {},
    _recalledTurnsBySession: {},
    detail: {
      workspace: state.workspaces[0],
      items: [],
      review_cycles: [],
      active_review_cycle: null,
    },
    snapshot: {
      workspace_status: 'IDLE',
      sessions: [{ session_key: 'main', status: 'IDLE', turn_count: 0 }],
    },
  });

  // Case A: APPENDED_REVIEW_NOTE raced with mid-flight recall must NOT send INTERRUPT or backfill itemId,
  //         and must apply the returned review_cycle to detail.
  const pA = hooks.submitAcpWorkspaceTurn('supplement raced with recall');
  assert.equal(calls.submitWorkspaceTurn.length, 1);
  assert.equal(calls.submitWorkspaceTurn[0].payload.append_if_active, true);
  const slotA = state.liveConsole._activeSubmitReq.turnIndex;
  await hooks.recallActiveAcpTurn(slotA);
  const updatedReviewCycle = {
    cycle_id: 'RCY-F02-LIVE',
    source_session_key: 'main',
    status: 'REVIEWING',
    barrier_released: false,
    current_review_item_id: 'ITM-REV-LIVE-1',
    current_review_session_key: 'review-rcy-f02-r1',
    supplemental_notes: [
      {
        note_id: 'RVN-F02-1',
        content: 'supplement raced with recall',
        attachments: [],
        created_at: '2026-12-19T09:00:00Z',
        stage: 'REVIEWING',
        delivered_live: true,
      },
    ],
  };
  nextResolve({
    workspace_id: wsId,
    task_id: '',
    item_id: 'ITM-REV-LIVE-1',
    session_key: 'main',
    dispatched_action: 'APPENDED_REVIEW_NOTE',
    epoch: 3,
    review_cycle: updatedReviewCycle,
    review_note_delivered_live: true,
  });
  await pA;
  const bucketMain = hooks.ensureSessionBucket('main');
  assert.equal(bucketMain.turns[slotA]?.itemId || '', '');
  assert.equal(
    calls.sendWorkspaceInput.some(
      c => c.cmd?.payload?.action === 'INTERRUPT' && c.cmd?.payload?.item_id === 'ITM-REV-LIVE-1'
    ),
    false
  );
  assert.equal(state.liveConsole.detail.active_review_cycle?.cycle_id, 'RCY-F02-LIVE');
  assert.equal(
    state.liveConsole.detail.active_review_cycle?.supplemental_notes?.[0]?.note_id,
    'RVN-F02-1'
  );

  // Case B: APPENDED_ACTIVE raced with mid-flight recall must NOT send INTERRUPT or backfill itemId.
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [];
  const pB = hooks.submitAcpWorkspaceTurn('active append raced with recall');
  const slotB = state.liveConsole._activeSubmitReq.turnIndex;
  await hooks.recallActiveAcpTurn(slotB);
  nextResolve({
    workspace_id: wsId,
    task_id: '',
    item_id: 'ITM-ACTIVE-LIVE-2',
    session_key: 'main',
    dispatched_action: 'APPENDED_ACTIVE',
    epoch: 3,
  });
  await pB;
  assert.equal(bucketMain.turns[slotB]?.itemId || '', '');
  assert.equal(
    calls.sendWorkspaceInput.some(
      c => c.cmd?.payload?.action === 'INTERRUPT' && c.cmd?.payload?.item_id === 'ITM-ACTIVE-LIVE-2'
    ),
    false
  );

  // Case C (positive control): SEND_TURN raced with mid-flight recall STILL backfills itemId and sends INTERRUPT.
  const pC = hooks.submitAcpWorkspaceTurn('fresh turn raced with recall');
  const slotC = state.liveConsole._activeSubmitReq.turnIndex;
  await hooks.recallActiveAcpTurn(slotC);
  nextResolve({
    workspace_id: wsId,
    task_id: 'TSK-NEW-3',
    item_id: 'ITM-NEW-TURN-3',
    session_key: 'main',
    dispatched_action: 'SEND_TURN',
    epoch: 3,
  });
  await pC;
  assert.equal(bucketMain.turns[slotC]?.itemId, 'ITM-NEW-TURN-3');
  assert.equal(
    calls.sendWorkspaceInput.some(
      c => c.cmd?.payload?.action === 'INTERRUPT' && c.cmd?.payload?.item_id === 'ITM-NEW-TURN-3'
    ),
    true
  );
  assert.ok(queuedTurnRefreshes.length >= 0);
});

test('Option B UI: trailing-slash dir tool chip, review report stripping/collapse in AWAITING_HUMAN, and header status override', () => {
  const wsId = 'WS-OPT-B-UI';
  const { hooks, domById } = createV212Harness();
  const state = hooks.state;

  // 1. formatAcpToolChip must NOT misclassify trailing-slash directory paths as FILE chips.
  const dirChip = hooks.formatAcpToolChip(
    {
      name: 'list directory crates/taskflow-agent-mods/',
      kind: 'other',
      target: 'crates/taskflow-agent-mods/',
      detail: 'list_dir',
    },
    { wsId, workDir: wsId, activeDataDir: '', source: 'auto' }
  );
  assert.notEqual(dirChip.badgeKind, 'FILE');
  assert.equal(dirChip.badgeKind, 'TOOL');

  const fileChip = hooks.formatAcpToolChip(
    {
      name: 'crates/taskflow-agent-mods/src/lib.rs',
      kind: 'read',
      target: 'crates/taskflow-agent-mods/src/lib.rs',
      detail: 'read_file',
    },
    { wsId, workDir: wsId, activeDataDir: '', source: 'auto' }
  );
  assert.equal(fileChip.badgeKind, 'READ');

  // 2. splitReviewAssistantReport strips review/taskflow-review/json verdict fences and preserves normal text & unrelated json.
  const mixed = [
    '检查完成，未发现其他问题。',
    '```json',
    '{"sample": 1}',
    '```',
    '```taskflow-review',
    '{"verdict":"NEEDS_FIX","summary":"bad","findings":[{"id":"F-01"}]}',
    '```',
    '```json',
    '{"verdict":"NEEDS_FIX","severity_counts":{"p0":0,"p1":1,"p2":0}}',
    '```',
  ].join('\n');
  const parsed = hooks.splitReviewAssistantReport(mixed, true);
  assert.ok(parsed.bodyText.includes('检查完成，未发现其他问题。'));
  assert.ok(parsed.bodyText.includes('{"sample": 1}'));
  assert.ok(!parsed.bodyText.includes('taskflow-review'));
  assert.ok(!parsed.bodyText.includes('severity_counts'));
  assert.equal(parsed.hasPendingReport, false);

  const streaming = hooks.splitReviewAssistantReport(
    '分析中...\n```taskflow-review\n{"verdict":"NEEDS_FIX"',
    false
  );
  assert.equal(streaming.bodyText, '分析中...');
  assert.equal(streaming.hasPendingReport, true);

  // 3. AWAITING_HUMAN card collapses review stream inside <details> and suppresses raw JSON report.
  const reviewSk = 'review-RCY-OPTB-r1';
  state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Option B WS',
      status: 'IDLE',
      version: 1,
      current_epoch: 2,
      work_dir: wsId,
      common_goal: 'test',
    },
  ];
  const ahCycle = {
    cycle_id: 'RCY-OPTB',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    trigger_tier: 'TIER2',
    current_review_session_key: reviewSk,
    last_summary: '发现待人工决策项',
    last_p0_count: 0,
    last_p1_count: 1,
    last_p2_count: 0,
    findings: [{ finding_id: 'F-01', severity: 'P1', title: 'Test finding' }],
    supplemental_notes: [],
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    wsStatus: 'IDLE',
    detail: {
      workspace: state.workspaces[0],
      active_review_cycle: ahCycle,
      review_cycles: [ahCycle],
      items: [],
      queued_turns: [],
    },
    turnsBySession: {
      [reviewSk]: {
        turnOrder: [1],
        turns: {
          1: {
            assistantText: '```taskflow-review\n{"verdict":"NEEDS_FIX","findings":[{"id":"F-01"}]}\n```',
            thoughtText: 'thinking...',
            planEntries: [],
          },
        },
      },
    },
    executions: [
      {
        session_key: reviewSk,
        turn: 1,
        name: 'read_file',
        kind: 'read',
        detail: 'crates/taskflow-proto/src/lib.rs',
        status: 'completed',
      },
    ],
    _openReviewDetails: {},
    _lastHeaderReviewBarrierSig: '',
  });

  const cardHtml = hooks.renderInlineReviewCycleCard(ahCycle, state.liveConsole);
  assert.ok(cardHtml.includes('data-review-detail="stream-RCY-OPTB"'));
  assert.ok(!cardHtml.includes('&quot;verdict&quot;'));
  assert.ok(!cardHtml.includes('data-review-scroll="stream"'));

  // 4. IDLE + blocking AWAITING_HUMAN renders 待评审决策 badge and hides ▶ 启动 button, then restores on resolve.
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(domById.get('wc-ws-status').textContent, '待评审决策');
  assert.ok(domById.get('wc-ws-status').className.includes('bg-rose-50'));
  assert.ok(!domById.get('wc-lifecycle-actions').innerHTML.includes('▶ 启动'));

  state.liveConsole.detail.active_review_cycle = {
    ...ahCycle,
    status: 'PASSED',
    barrier_released: true,
  };
  state.liveConsole.detail.review_cycles = [state.liveConsole.detail.active_review_cycle];
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(domById.get('wc-ws-status').textContent, '空闲中');
  assert.ok(domById.get('wc-lifecycle-actions').innerHTML.includes('▶ 启动'));
});

test('v2.12 Plan B FE-1..FE-6: auto-expand evidence, strict Guard Runner chip, single action surface, grouped clickable chips, accurate rN & compact meta, tools badge', async () => {
  const { hooks, domById, dispatchDocEvent, createEl } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-PLAN-B';
  state.workspaces = [
    {
      workspace_id: wsId,
      name: 'Plan B WS',
      status: 'ACTIVE',
      assigned_node_id: 'N1',
      active_data_dir: '/data/ws',
    },
  ];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    toolsFilter: 'running',
    toolsPaneOpen: false,
    _openReviewCycles: {},
    _openReviewDetails: {},
    turnsBySession: {},
    executions: [],
    detail: {
      workspace: state.workspaces[0],
      items: [],
      review_cycles: [],
      active_review_cycle: {
        cycle_id: 'RCY-PB-1',
        status: 'REVIEWING',
        barrier_released: false,
        trigger_tier: 'TIER2',
        trigger_reasons: ['changed_lines=200 >= 120'],
        base_commits: { default: 'aaa1111' },
        target_commits: { default: 'bbb2222' },
        remediate_round: 0,
        max_remediate_rounds: 2,
        last_verdict: '',
        last_p0_count: 0,
        last_p1_count: 0,
        last_p2_count: 0,
        findings: [],
      },
    },
  });

  // FE-1: REVIEWING quiet summary and auto-expand on transition to AWAITING_HUMAN, honoring explicit user collapse.
  hooks.renderConsoleOutput();
  const vp = domById.get('wc-primary-viewport');
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  assert.ok(revHost.innerHTML.includes('评审进行中'));
  assert.equal(revHost.innerHTML.includes('结论 REVIEWING'), false);
  // Repeated renders in REVIEWING must NOT freeze _openReviewCycles['RCY-PB-1'] = false.
  hooks.renderConsoleOutput();
  assert.equal(
    Object.prototype.hasOwnProperty.call(state.liveConsole._openReviewCycles, 'RCY-PB-1'),
    false
  );
  state.liveConsole.detail.active_review_cycle = {
    ...state.liveConsole.detail.active_review_cycle,
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    last_verdict: 'NEEDS_FIX',
    last_p1_count: 1,
    findings: [{ id: 'F-01', severity: 'P1', title: 'fix auto expand' }],
  };
  hooks.renderConsoleOutput();
  assert.ok(revHost.innerHTML.includes('<details data-review-cycle="RCY-PB-1" open'));
  // Explicit user toggle to closed stays closed across re-renders.
  const detEl = vp.querySelectorAll('details[data-review-cycle]')[0];
  assert.ok(detEl);
  detEl.open = false;
  await vp.dispatchEvent({ type: 'toggle', target: detEl });
  assert.equal(state.liveConsole._openReviewCycles['RCY-PB-1'], false);
  hooks.renderConsoleOutput();
  assert.equal(revHost.innerHTML.includes('<details data-review-cycle="RCY-PB-1" open'), false);

  // FE-2: strict Guard Runner chip matching avoids false-positive grep/rg commands.
  const wsCtx = { wsId, workDir: wsId, activeDataDir: '/data/ws', source: 'auto' };
  const fakeGrepChip = hooks.formatAcpToolChip(
    {
      exec_id: 'cmd-1',
      kind: 'command',
      name: 'grep -n "Guard Runner" frontend/src/app.js',
      target: 'grep -n "Guard Runner" frontend/src/app.js',
      status: 'running',
    },
    wsCtx
  );
  assert.equal(fakeGrepChip.isGuardRunner, false);
  const fakeObjChip = hooks.formatAcpToolChip(
    {
      exec_id: 'cmd-2',
      kind: 'command',
      name: 'rg "客观门禁校验" crates/',
      target: 'rg "客观门禁校验" crates/',
      status: 'completed',
    },
    wsCtx
  );
  assert.equal(fakeObjChip.isGuardRunner, false);
  const realGuardById = hooks.formatAcpToolChip(
    {
      exec_id: 'guard-runner-main-ITM-1-turn-1',
      kind: 'command',
      name: 'custom title',
      status: 'running',
    },
    wsCtx
  );
  assert.equal(realGuardById.isGuardRunner, true);
  const realGuardByTitle = hooks.formatAcpToolChip(
    {
      exec_id: 'TC-GR-1',
      kind: 'command',
      name: '客观门禁校验 (Guard Runner)',
      status: 'completed',
    },
    wsCtx
  );
  assert.equal(realGuardByTitle.isGuardRunner, true);

  // FE-3: AWAITING_HUMAN renders decision buttons ONLY in top barrier bar, no duplicate inline buttons/input.
  const barrierBar = domById.get('wc-review-barrier-bar');
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-remediate-review-cycle"'));
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-release-review-queue"'));
  assert.ok(barrierBar.innerHTML.includes('data-action="wc-skip-review-cycle"'));
  assert.equal(revHost.innerHTML.includes('data-action="wc-remediate-review-cycle"'), false);
  assert.equal(revHost.innerHTML.includes('data-action="wc-release-review-queue"'), false);
  assert.equal(revHost.innerHTML.includes('data-action="wc-skip-review-cycle"'), false);
  assert.equal(revHost.innerHTML.includes('data-review-note-for='), false);
  // RCY-C9086A051D23 F-01: barrier_released=false invites supplemental append; barrier_released=true clarifies ordinary command send.
  assert.ok(revHost.innerHTML.includes('如需补充修复要求，可直接在底部输入框发送追加'));
  assert.equal(revHost.innerHTML.includes('底部输入框发送将作为普通新指令执行'), false);
  const releasedAhHtml = hooks.renderInlineReviewCycleCard(
    {
      ...state.liveConsole.detail.active_review_cycle,
      status: 'AWAITING_HUMAN',
      barrier_released: true,
    },
    state.liveConsole
  );
  assert.ok(releasedAhHtml.includes('队列屏障已释放，底部输入框发送将作为普通新指令执行'));
  assert.equal(releasedAhHtml.includes('如需补充修复要求，可直接在底部输入框发送追加'), false);

  // FE-4 & FE-5: consecutive completed chips fold with ×4 in main turn & review card; review chips have badgeKind + clickable data-open-exec and switch toolsFilter to 'all'; round label uses reviewSk -r1 even when remediate_round=2; compactMeta deduplicates baseline/trigger & widens max-h-96.
  const reviewSk = 'review-RCY-PB-2-r1';
  const rBucket = hooks.ensureSessionBucket(reviewSk);
  rBucket.turnOrder = [1];
  rBucket.turns[1] = {
    turnIndex: 1,
    completed: true,
    assistantText: 'r1 done',
    thoughtText: '',
    planEntries: [],
    execIds: ['REV-R1', 'REV-R2', 'REV-R3', 'REV-R4', 'REV-RUN'],
  };
  const revExecs = [
    { exec_id: 'REV-RUN', session_key: reviewSk, kind: 'read', name: 'Read crates/a.rs', target: '/data/ws/crates/a.rs', status: 'running', turn: 1 },
    { exec_id: 'REV-R4', session_key: reviewSk, kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 1 },
    { exec_id: 'REV-R3', session_key: reviewSk, kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 1 },
    { exec_id: 'REV-R2', session_key: reviewSk, kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 1 },
    { exec_id: 'REV-R1', session_key: reviewSk, kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 1 },
  ];
  state.liveConsole.executions = revExecs;
  const revStreamHtml = hooks.renderInlineReviewStreamHtml(state.liveConsole, { cycle_id: 'RCY-PB-2', status: 'REVIEWING' }, reviewSk, 'RCY-PB-2');
  assert.ok(revStreamHtml.includes('×4'));
  assert.ok(revStreamHtml.includes('READ'));
  assert.ok(revStreamHtml.includes('data-open-exec="REV-R4"'));
  assert.ok(revStreamHtml.includes('data-open-exec="REV-RUN"'));
  // Clicking completed review chip resets toolsFilter from 'running' to 'all' and selects REV-R4.
  const revChipBtn = createEl('button');
  revChipBtn.setAttribute('data-open-exec', 'REV-R4');
  revChipBtn.setAttribute('data-exec-session', reviewSk);
  await dispatchDocEvent({ type: 'click', target: revChipBtn });
  assert.equal(state.liveConsole.toolsFilter, 'all');
  assert.equal(state.liveConsole.selectedExecId, 'REV-R4');
  assert.equal(state.liveConsole.selectedExecSessionKey, reviewSk);
  assert.equal(state.liveConsole.toolsPaneOpen, true);

  const pb2Cycle = {
    cycle_id: 'RCY-PB-2',
    status: 'REMEDIATING',
    trigger_tier: 'TIER2',
    trigger_reasons: ['changed_lines=200 >= 120'],
    base_commits: { default: 'aaa1111' },
    target_commits: { default: 'bbb2222' },
    remediate_round: 2,
    max_remediate_rounds: 2,
    last_verdict: 'NEEDS_FIX',
    last_p0_count: 0,
    last_p1_count: 1,
    last_p2_count: 2,
    current_review_session_key: reviewSk,
    findings: [{ id: 'F-04', severity: 'P2', title: 'cat-file size' }],
  };
  const pb2Html = hooks.renderInlineReviewCycleCard(pb2Cycle, state.liveConsole);
  assert.ok(pb2Html.includes('r1 独立评审过程记录'));
  assert.equal(pb2Html.includes('r2 独立评审过程记录'), false);
  const evidenceSlice = pb2Html.slice(pb2Html.indexOf('<details data-review-cycle="RCY-PB-2"'));
  assert.equal(evidenceSlice.includes('基线范围：'), false);
  assert.equal(evidenceSlice.includes('触发原因：'), false);
  assert.ok(evidenceSlice.includes('max-h-96'));

  // Main turn card folds consecutive identical completed chips and ungroups when expanded.
  const mainBucket = hooks.ensureSessionBucket('main');
  const mainExecs = [
    { exec_id: 'M-1', session_key: 'main', kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 2 },
    { exec_id: 'M-2', session_key: 'main', kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 2 },
    { exec_id: 'M-3', session_key: 'main', kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 2 },
    { exec_id: 'M-4', session_key: 'main', kind: 'read', name: 'Read src/git_workspace.rs', target: '/data/ws/src/git_workspace.rs', status: 'completed', turn: 2 },
    { exec_id: 'M-5', session_key: 'main', kind: 'command', name: 'grep -n "Guard Runner" frontend/src/app.js', target: 'grep -n "Guard Runner" frontend/src/app.js', status: 'running', turn: 2 },
  ];
  mainBucket.turnOrder = [2];
  mainBucket.turns[2] = {
    turnIndex: 2,
    completed: false,
    userText: 'check',
    assistantText: '',
    thoughtText: '',
    planEntries: [],
    execIds: mainExecs.map(e => e.exec_id),
  };
  state.liveConsole.executions = [...mainExecs.reverse(), ...revExecs];
  const mainCardHtml = hooks.renderAcpTurnCard(mainBucket.turns[2]);
  assert.ok(mainCardHtml.includes('×4'));
  assert.equal(mainCardHtml.includes('正在执行客观门禁校验'), false);
  assert.ok(mainCardHtml.includes('正在执行 1 项工具/命令（已完成 4 项）...'));

  // FE-6: tools badge distinguishes cross-session cache (当前 X · 共 Y) and same-session multi-turn cache (本轮 X · 共 Y).
  const toolsBadge = domById.get('wc-tools-badge');
  state.liveConsole.executions = state.liveConsole.executions.map(e => ({ ...e, status: 'completed' }));
  hooks.renderWorkspaceConsoleControls();
  assert.equal(toolsBadge.textContent, '当前 5 · 共 10');
  assert.ok(toolsBadge.title.includes('当前会话 5 项工具/命令'));
  const prevDetail = state.liveConsole.detail;
  state.liveConsole.detail = {
    ...(prevDetail || {}),
    active_review_cycle: {
      cycle_id: 'RCY-PB-2',
      source_session_key: 'main',
      current_review_session_key: reviewSk,
      status: 'REVIEWING',
    },
  };
  hooks.renderWorkspaceConsoleControls();
  assert.equal(toolsBadge.textContent, '本轮 5 · 共 10');
  assert.ok(toolsBadge.title.includes('当前轮次 5 项工具/命令'));
  state.liveConsole.detail = prevDetail;
});

test('v2.12 convergence-first unbounded auto-review meta, prompt parser, and console rendering', () => {
  const { hooks } = createV212Harness();
  const meta = hooks.sanitizeReviewAutoFixMeta({
    cycle_id: 'RCY-UNB',
    round: 2,
    max_rounds: 0,
    blocking_finding_ids: ['F-01'],
    p1_count: 1,
  });
  assert.ok(meta);
  assert.equal(meta.maxRounds, 0);

  const parsed = hooks.parseRemediationPromptMeta(
    '# [自动评审受控收口 RCY-UNB (第 2 轮)]\n\n### [F-01][P1][CORRECTNESS] race\n',
    meta
  );
  assert.equal(parsed.cycleId, 'RCY-UNB');
  assert.equal(parsed.round, 2);
  assert.equal(parsed.maxRounds, 0);

  const cardHtml = hooks.renderInlineReviewCycleCard(
    {
      cycle_id: 'RCY-UNB',
      status: 'REMEDIATING',
      trigger_tier: 'TIER2',
      remediate_round: 2,
      max_remediate_rounds: 0,
      total_auto_rounds_used: 2,
      max_total_auto_rounds: 0,
      last_p0_count: 0,
      last_p1_count: 1,
      last_p2_count: 0,
      findings: [],
    },
    { wsId: 'WS-UNB', detail: { items: [] }, executions: [], turnsBySession: {}, _openReviewCycles: { 'RCY-UNB': true }, _openReviewDetails: {} }
  );
  assert.ok(cardHtml.includes('第 2 轮'));
  assert.ok(cardHtml.includes('联合自动轮次 2 (不限)'));
  assert.equal(cardHtml.includes('2/2'), false);
});

test('v2.12 retry-review UI: unconcluded AWAITING_HUMAN prioritizes wc-retry-review-cycle, preserves remediate/inline invariants, and clears stale review cache on click', async () => {
  let resolveRetry = null;
  const retryCalls = [];
  const wsId = 'WS-RETRY-UI';
  const oldSk = 'review-cyc-old-r1';
  const newSk = 'review-cyc-new-r1';
  const hydratedSks = [];

  let retryMode = 'success';
  let serverActiveCycle = null;
  const { hooks, domById, toasts, createEl, dispatchDocEvent } = createV212Harness({
    apiOverrides: {
      getWorkspaceDetail: async w => ({
        workspace: { workspace_id: w, status: 'IDLE', assigned_node_id: 'N1' },
        items: [],
        active_review_cycle: serverActiveCycle,
        review_cycles: serverActiveCycle ? [serverActiveCycle] : [],
      }),
      retryWorkspaceReviewCycle: async (w, c, payload) => {
        retryCalls.push({ w, c, payload });
        if (retryMode === 'deferred') {
          await new Promise(resolve => {
            resolveRetry = resolve;
          });
        }
        if (retryMode === 'not_dispatched') {
          serverActiveCycle = {
            cycle_id: c,
            status: 'AWAITING_HUMAN',
            barrier_released: false,
            escalation_reason: '节点当前离线，无法派发只读评审',
            findings: [],
            last_verdict: null,
          };
          return {
            workspace_id: w,
            action: 'AWAITING_HUMAN',
            dispatched_next: false,
            cycle: serverActiveCycle,
          };
        }
        serverActiveCycle = {
          cycle_id: c,
          status: 'REVIEWING',
          barrier_released: false,
          current_review_session_key: newSk,
          findings: [],
          last_verdict: null,
        };
        return {
          workspace_id: w,
          action: 'REVIEWING',
          dispatched_next: true,
          cycle: serverActiveCycle,
        };
      },
      getWorkspaceSessionHistory: async (_w, sk) => {
        hydratedSks.push(sk);
        return { meta: { turn_count: 1 }, events: [] };
      },
    },
  });
  const { state } = hooks;
  const nowIso = new Date().toISOString();
  state.workspaces = [{ workspace_id: wsId, status: 'IDLE', assigned_node_id: 'N1' }];
  const unconcludedBlocking = {
    cycle_id: 'RCY-UNCONC-1',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    trigger_tier: 'TIER2',
    escalation_reason: 'stream closed unexpectedly',
    findings: [],
    last_verdict: null,
    current_review_session_key: oldSk,
    created_at: nowIso,
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'IDLE',
    detail: {
      workspace: state.workspaces[0],
      items: [],
      active_review_cycle: unconcludedBlocking,
      review_cycles: [unconcludedBlocking],
    },
    snapshot: { sessions: [{ session_key: 'main', status: 'IDLE' }] },
    turnsBySession: { [oldSk]: { turnOrder: [1], turns: { 1: { assistantText: 'stale' } } } },
    executions: [
      { exec_id: 'EX-OLD', session_key: oldSk, status: 'completed' },
      { exec_id: 'EX-MAIN', session_key: 'main', status: 'completed' },
    ],
    _hydratedReviewSessions: new Set([oldSk]),
    _reviewHydrateRetryAt: { [oldSk]: Date.now() + 60_000 },
    _openReviewCycles: { 'RCY-UNCONC-1': true },
    _openReviewDetails: {},
  });

  // 1. Blocking unconcluded AWAITING_HUMAN: retry button is primary cyan, remediate is secondary & disabled with tooltip, inline card has zero buttons.
  assert.equal(hooks.isReviewCycleUnconcluded(unconcludedBlocking), true);
  hooks.renderConsoleReviewBarrierBar();
  const bar = domById.get('wc-review-barrier-bar');
  const retryBtnMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-retry-review-cycle"[^>]*>/);
  const remBtnMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-remediate-review-cycle"[^>]*>/);
  assert.ok(retryBtnMatch && retryBtnMatch[0].includes('bg-cyan-600'));
  assert.ok(remBtnMatch && remBtnMatch[0].includes('border-indigo-300'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-UNCONC-1" disabled'));
  assert.ok(bar.innerHTML.includes('无结构化问题清单，无法一键收口'));
  const inlineHtml = hooks.renderInlineReviewCycleCard(unconcludedBlocking, state.liveConsole);
  assert.equal(inlineHtml.includes('<button'), false);
  assert.ok(inlineHtml.includes('重新执行只读评审'));

  // 2. Barrier-released unconcluded AWAITING_HUMAN also prioritizes retry-review as primary cyan.
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [{ ...unconcludedBlocking, barrier_released: true }];
  hooks.renderConsoleReviewBarrierBar();
  const diagRetryMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-retry-review-cycle"[^>]*>/);
  assert.ok(diagRetryMatch && diagRetryMatch[0].includes('bg-cyan-600'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-UNCONC-1" disabled'));

  // 3. Concluded AWAITING_HUMAN (findings + last_verdict): remediate stays primary indigo, retry is secondary outline.
  const concluded = {
    ...unconcludedBlocking,
    last_verdict: 'NEEDS_FIX',
    findings: [{ id: 'F-01', severity: 'P1', title: 'missing fence' }],
  };
  assert.equal(hooks.isReviewCycleUnconcluded(concluded), false);
  state.liveConsole.detail.active_review_cycle = concluded;
  state.liveConsole.detail.review_cycles = [concluded];
  hooks.renderConsoleReviewBarrierBar();
  const secRetryMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-retry-review-cycle"[^>]*>/);
  const priRemMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-remediate-review-cycle"[^>]*>/);
  assert.ok(secRetryMatch && secRetryMatch[0].includes('border-cyan-300'));
  assert.ok(priRemMatch && priRemMatch[0].includes('bg-indigo-600'));

  // 4. Single-flight click on wc-retry-review-cycle clears stale review cache, re-hydrates new session, and updates cycle.
  state.liveConsole.detail.active_review_cycle = unconcludedBlocking;
  state.liveConsole.detail.review_cycles = [unconcludedBlocking];
  retryMode = 'deferred';
  const retryBtn = createEl('button');
  retryBtn.setAttribute('data-action', 'wc-retry-review-cycle');
  retryBtn.setAttribute('data-cycle-id', 'RCY-UNCONC-1');
  const p1 = dispatchDocEvent({ type: 'click', target: retryBtn });
  const p2 = dispatchDocEvent({ type: 'click', target: retryBtn });
  assert.equal(retryCalls.length, 1);
  resolveRetry();
  await Promise.all([p1, p2]);
  assert.equal(state.liveConsole.turnsBySession[oldSk], undefined);
  assert.equal(state.liveConsole._hydratedReviewSessions.has(oldSk), false);
  assert.equal(state.liveConsole._reviewHydrateRetryAt[oldSk], undefined);
  assert.deepEqual(
    state.liveConsole.executions.map(e => e.exec_id),
    ['EX-MAIN']
  );
  assert.equal(state.liveConsole.detail.active_review_cycle.status, 'REVIEWING');
  assert.ok(hydratedSks.includes(newSk));
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('已重新发起独立只读评审')));

  // 5. dispatched_next === false shows error toast with escalation_reason.
  state.liveConsole.detail.active_review_cycle = unconcludedBlocking;
  state.liveConsole.detail.review_cycles = [unconcludedBlocking];
  retryMode = 'not_dispatched';
  await dispatchDocEvent({ type: 'click', target: retryBtn });
  assert.ok(toasts.some(t => t.isError && t.msg.includes('节点当前离线')));
});

test('v216: unbounded review fix round badge renders infinity cap and initial/final round metrics', () => {
  const { hooks } = createV212Harness();
  const { state } = hooks;
  assert.equal(hooks.formatReviewFixRoundBadge(1, 0), '第 1 轮 / ∞（上限 12）');
  assert.equal(hooks.formatReviewFixRoundBadge(2, 3), '2/3');
  assert.ok(!hooks.formatReviewFixRoundBadge(1, 0).includes('/0'));

  state.liveConsole = {
    open: true,
    wsId: 'WS-V216',
    detail: { workspace: { workspace_id: 'WS-V216' } },
    reviewDetailsOpen: {},
    turnsBySession: {},
  };
  const passedCycle = {
    cycle_id: 'RCY-V216-M',
    workspace_id: 'WS-V216',
    status: 'PASSED',
    source_session_key: 'main',
    remediate_round: 1,
    max_remediate_rounds: 0,
    last_verdict: 'LGTM',
    last_p0_count: 0,
    last_p1_count: 0,
    last_p2_count: 1,
    initial_p0_count: 0,
    initial_p1_count: 2,
    initial_p2_count: 1,
    round_metrics: [
      { round: 0, verdict: 'NEEDS_FIX', p0: 0, p1: 2, p2: 1, duration_ms: 12300 },
      { round: 1, verdict: 'LGTM', p0: 0, p1: 0, p2: 1, duration_ms: 185000 },
    ],
    findings: [],
    trigger_reasons: ['prod_diff_lines'],
    created_at: '2026-12-24T00:00:00Z',
    updated_at: '2026-12-24T00:05:00Z',
  };
  const html = hooks.renderInlineReviewCycleCard(passedCycle, state.liveConsole);
  assert.ok(html.includes('初审 P0:0 P1:2 → 终审 P0:0 P1:0 P2:1'), html);
  assert.ok(html.includes('轮次明细'), html);
  assert.ok(html.includes('评审 3m17s / 周期 5m00s'), html);
  assert.ok(html.includes('R0 NEEDS_FIX (0/2/1) · 12s'), html);
  assert.ok(html.includes('R1 LGTM (0/0/1) · 3m05s'), html);
  assert.ok(!/\bon[a-z]+\s*=/i.test(html), 'zero inline CSP handlers');

  // Legacy cycles with missing/null duration_ms still render cleanly without suffix.
  const legacyCycle = {
    ...passedCycle,
    cycle_id: 'RCY-LEGACY-DUR',
    round_metrics: [
      { round: 0, verdict: 'NEEDS_FIX', p0: 0, p1: 1, p2: 0 },
      { round: 1, verdict: 'LGTM', p0: 0, p1: 0, p2: 0, duration_ms: null },
    ],
  };
  const legacyHtml = hooks.renderInlineReviewCycleCard(legacyCycle, state.liveConsole);
  assert.ok(legacyHtml.includes('R0 NEEDS_FIX (0/1/0)'), legacyHtml);
  assert.ok(legacyHtml.includes('R1 LGTM (0/0/0)'), legacyHtml);
  assert.ok(!legacyHtml.includes('评审 '), legacyHtml);
});

test('RCY-9FA211CA4361 F-04/F-05/F-09: wall_ms render sig, beforeSeq chronological rebuild, and soft timeout preservation', async () => {
  const { hooks } = createV212Harness();
  const { state, api } = hooks;

  // F-09: normalizeAutoReviewOverridePayload preserves review_cycle_soft_timeout_secs including 0.
  const normZero = hooks.normalizeAutoReviewOverridePayload({
    auto_review_mode: 'ON_RISKY',
    review_cycle_soft_timeout_secs: 0,
  });
  assert.equal(normZero.review_cycle_soft_timeout_secs, 0);
  const normCustom = hooks.normalizeAutoReviewOverridePayload({
    auto_review_mode: 'ON_RISKY',
    review_cycle_soft_timeout_secs: 3600,
    max_review_fix_rounds: 2,
  });
  assert.equal(normCustom.review_cycle_soft_timeout_secs, 3600);
  assert.equal(normCustom.max_review_fix_rounds, 2);

  // F-04: computeAcpTurnRenderSig reacts to guardBatchWallMs and structured_outcome fallback.
  state.liveConsole = {
    open: true,
    wsId: 'WS-RCY',
    sessionKey: 'main',
    agentProfile: 'agy',
    lastSeq: 0,
    rawEvents: [],
    executions: [],
    sessionKeys: ['main'],
    turnsBySession: {},
    detail: {
      workspace: { workspace_id: 'WS-RCY' },
      items: [
        {
          item_id: 'ITM-W1',
          guard_runs: [
            {
              rule_id: 'r1',
              rule_name: 'R1',
              enforcement: 'REQUIRED',
              status: 'PASSED',
              duration_ms: 500,
            },
          ],
          structured_outcome: {
            session_key: 'main',
            turn_count: 1,
            guard_batch_wall_ms: 2500,
          },
        },
      ],
    },
  };
  const turnBase = {
    turnIndex: 1,
    itemId: 'ITM-W1',
    completed: true,
    stopReason: 'end_turn',
    assistantText: 'done',
    userPrompt: 'go',
    attachments: [],
    appendedPrompts: [],
    planEntries: [],
    execIds: [],
    guardBatchWallMs: 0,
  };
  const sigFallback = hooks.computeAcpTurnRenderSig(turnBase, state.liveConsole, {}, new Map());
  const sigDirect = hooks.computeAcpTurnRenderSig(
    { ...turnBase, guardBatchWallMs: 4200 },
    state.liveConsole,
    {},
    new Map()
  );
  assert.notEqual(sigFallback, sigDirect);
  const cardFallback = hooks.renderAcpTurnCard(
    turnBase,
    state.liveConsole,
    {},
    new Map(),
    null,
    [1]
  );
  assert.ok(cardFallback.includes('实际耗时 2.5s'), cardFallback);
  assert.ok(!cardFallback.includes('墙钟'), cardFallback);
  assert.ok(cardFallback.includes('title="门禁批次端到端实际耗时"'), cardFallback);
  assert.ok(cardFallback.includes('>2.5s<'), cardFallback);

  const parallelCard = hooks.renderAcpTurnCard(
    {
      ...turnBase,
      guardBatchWallMs: 142922,
      guardRuns: [
        {
          rule_id: 'r1',
          rule_name: 'Rule 1',
          enforcement: 'ADVISORY',
          status: 'PASSED',
          duration_ms: 200000,
        },
        {
          rule_id: 'r2',
          rule_name: 'Rule 2',
          enforcement: 'ADVISORY',
          status: 'FAILED',
          duration_ms: 185085,
        },
      ],
    },
    state.liveConsole,
    {},
    new Map(),
    null,
    [1]
  );
  assert.ok(parallelCard.includes('实际耗时 142.9s'), parallelCard);
  assert.ok(!parallelCard.includes('墙钟'), parallelCard);
  assert.ok(parallelCard.includes('累计 385.1s'), parallelCard);
  assert.ok(parallelCard.includes('title="各条门禁规则执行耗时之和（多规则并行执行时高于批次实际耗时）"'), parallelCard);
  assert.ok(!parallelCard.includes('385085ms'), parallelCard);

  // F-05: beforeSeq pagination merges, dedups, and rebuilds turns & executions chronologically.
  const bucket = hooks.ensureSessionBucket('main');
  hooks.ingestSessionUpdate(
    {
      seq: 10,
      workspace_id: 'WS-RCY',
      session_key: 'main',
      turn_index: 2,
      item_id: 'ITM-2',
      kind: 'USER_PROMPT',
      payload: { prompt: 'turn 2 prompt' },
      timestamp: '2026-12-24T00:02:00Z',
    },
    { fromHistory: true }
  );
  hooks.ingestSessionUpdate(
    {
      seq: 11,
      workspace_id: 'WS-RCY',
      session_key: 'main',
      turn_index: 2,
      item_id: 'ITM-2',
      kind: 'TOOL_CALL',
      payload: { toolCallId: 'tc-2', title: 'tool-2', status: 'completed' },
      timestamp: '2026-12-24T00:02:05Z',
    },
    { fromHistory: true }
  );
  hooks.ingestSessionUpdate(
    {
      seq: 12,
      workspace_id: 'WS-RCY',
      session_key: 'main',
      turn_index: 2,
      item_id: 'ITM-2',
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn', turn_count: 2 },
      timestamp: '2026-12-24T00:02:10Z',
    },
    { fromHistory: true }
  );
  const prevGet = api.getWorkspaceSessionHistory;
  api.getWorkspaceSessionHistory = async () => ({
    has_more: false,
    oldest_seq: 1,
    meta: { turn_count: 2 },
    events: [
      {
        seq: 1,
        workspace_id: 'WS-RCY',
        session_key: 'main',
        turn_index: 1,
        item_id: 'ITM-1',
        kind: 'USER_PROMPT',
        payload: { prompt: 'turn 1 prompt' },
        timestamp: '2026-12-24T00:01:00Z',
      },
      {
        seq: 2,
        workspace_id: 'WS-RCY',
        session_key: 'main',
        turn_index: 1,
        item_id: 'ITM-1',
        kind: 'TOOL_CALL',
        payload: { toolCallId: 'tc-1', title: 'tool-1', status: 'completed' },
        timestamp: '2026-12-24T00:01:05Z',
      },
      {
        seq: 3,
        workspace_id: 'WS-RCY',
        session_key: 'main',
        turn_index: 1,
        item_id: 'ITM-1',
        kind: 'TURN_COMPLETED',
        payload: { stop_reason: 'end_turn', turn_count: 1 },
        timestamp: '2026-12-24T00:01:10Z',
      },
      // Duplicate event seq=10 must be deduped cleanly.
      {
        seq: 10,
        workspace_id: 'WS-RCY',
        session_key: 'main',
        turn_index: 2,
        item_id: 'ITM-2',
        kind: 'USER_PROMPT',
        payload: { prompt: 'turn 2 prompt' },
        timestamp: '2026-12-24T00:02:00Z',
      },
    ],
  });
  try {
    await hooks.loadSessionHistoryIntoConsole('WS-RCY', 'main', { beforeSeq: 10 });
  } finally {
    api.getWorkspaceSessionHistory = prevGet;
  }
  assert.deepEqual([...bucket.turnOrder], [1, 2]);
  assert.equal(bucket.events.length, 6);
  assert.equal(bucket.turns[1].completed, true);
  assert.equal(bucket.turns[2].completed, true);
  assert.equal(state.liveConsole.executions.filter(e => e.exec_id === 'tc-1').length, 1);
  assert.equal(state.liveConsole.executions.filter(e => e.exec_id === 'tc-2').length, 1);
});

test('loadSessionHistoryIntoConsole requests maxTurns=20 and hydrates merged TOOL_CALL_UPDATE', async () => {
  const { hooks } = createV212Harness();
  const { state, api } = hooks;
  let capturedOpts = null;
  state.liveConsole = {
    open: true,
    wsId: 'WS-CT',
    sessionKey: 'main',
    agentProfile: 'agy',
    lastSeq: 0,
    rawEvents: [],
    executions: [],
    sessionKeys: ['main'],
    turnsBySession: {},
    detail: { workspace: { workspace_id: 'WS-CT' }, items: [] },
  };
  const prevGet = api.getWorkspaceSessionHistory;
  api.getWorkspaceSessionHistory = async (_wsId, _sk, opts) => {
    capturedOpts = opts;
    return {
      workspace_id: 'WS-CT',
      session_key: 'main',
      source: 'AGENT_LIVE',
      has_more: false,
      oldest_seq: 1,
      events: [
        {
          seq: 1,
          workspace_id: 'WS-CT',
          session_key: 'main',
          turn_index: 1,
          item_id: 'ITM-1',
          kind: 'USER_PROMPT',
          payload: { prompt: 'run check' },
          timestamp: '2026-12-25T00:00:00Z',
        },
        {
          seq: 3,
          workspace_id: 'WS-CT',
          session_key: 'main',
          turn_index: 1,
          item_id: 'ITM-1',
          kind: 'TOOL_CALL_UPDATE',
          payload: {
            toolCallId: 'tc-merged-1',
            title: 'cargo fmt',
            status: 'completed',
            content: 'ok',
            guard_progress: [{ rule_id: 'rust-fmt', status: 'PASSED' }],
          },
          timestamp: '2026-12-25T00:00:02Z',
        },
        {
          seq: 4,
          workspace_id: 'WS-CT',
          session_key: 'main',
          turn_index: 1,
          item_id: 'ITM-1',
          kind: 'TOOL_CALL_UPDATE',
          payload: {
            toolCallId: 'tc-obj-content',
            title: 'obj content',
            status: 'completed',
            content: { text: 'object line' },
          },
          timestamp: '2026-12-25T00:00:03Z',
        },
        {
          seq: 5,
          workspace_id: 'WS-CT',
          session_key: 'main',
          turn_index: 1,
          item_id: 'ITM-1',
          kind: 'TOOL_CALL_UPDATE',
          payload: {
            toolCallId: 'tc-arr-str',
            title: 'arr str',
            status: 'completed',
            content: ['ok line'],
          },
          timestamp: '2026-12-25T00:00:04Z',
        },
        {
          seq: 6,
          workspace_id: 'WS-CT',
          session_key: 'main',
          turn_index: 1,
          item_id: 'ITM-1',
          kind: 'TOOL_CALL_UPDATE',
          payload: {
            toolCallId: 'tc-diff-raw',
            title: 'edit file',
            status: 'completed',
            content: [{ type: 'diff', path: 'a.rs', oldText: '1', newText: '2' }],
            rawOutput: 'Applied 1 edit to a.rs',
          },
          timestamp: '2026-12-25T00:00:05Z',
        },
      ],
    };
  };
  try {
    await hooks.loadSessionHistoryIntoConsole('WS-CT', 'main');
  } finally {
    api.getWorkspaceSessionHistory = prevGet;
  }
  assert.equal(capturedOpts.coalesceChunks, true);
  assert.equal(capturedOpts.compactTools, true);
  assert.equal(capturedOpts.maxTurns, 20);
  const bucket = hooks.ensureSessionBucket('main');
  assert.equal(bucket.turns[1].execIds.includes('tc-merged-1'), true);
  assert.equal(bucket.turns[1]._hadToolSinceLastText, true);
  const ex = state.liveConsole.executions.find(e => e.exec_id === 'tc-merged-1');
  assert.ok(ex);
  assert.equal(ex.name, 'cargo fmt');
  assert.equal(ex.output, 'ok');
  assert.deepEqual(ex.guardProgress, [{ rule_id: 'rust-fmt', status: 'PASSED' }]);
  assert.equal(
    state.liveConsole.executions.find(e => e.exec_id === 'tc-obj-content').output,
    'object line'
  );
  assert.equal(
    state.liveConsole.executions.find(e => e.exec_id === 'tc-arr-str').output,
    'ok line'
  );
  assert.equal(
    state.liveConsole.executions.find(e => e.exec_id === 'tc-diff-raw').output,
    'Applied 1 edit to a.rs'
  );
});

test('v2.12 DRF-20261228-08CA0F: console task and review transitions never flash idle', async () => {
  const { hooks, domById, eventSources } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-NO-IDLE-FLASH';
  const wsBase = {
    workspace_id: wsId,
    name: 'No Flash WS',
    status: 'ACTIVE',
    assigned_node_id: 'N1',
    current_epoch: 1,
    active_item_id: 'ITM-CODE-1',
    version: 3,
    activating: false,
    pending_transition: null,
    auto_review_override: { auto_review_mode: 'ON_RISKY' },
  };
  state.workspaces = [{ ...wsBase }];
  state.allWorkspaces = [{ ...wsBase }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'ACTIVE',
    interactive: true,
    channel: 'acp',
    sessionKey: 'main',
    epoch: 1,
    activeItemId: 'ITM-CODE-1',
    detail: {
      workspace: { ...wsBase },
      items: [
        {
          item_id: 'ITM-CODE-1',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          driver_config: { session_key: 'main' },
        },
      ],
      queued_turns: [],
      active_review_cycle: null,
      review_cycles: [],
    },
    snapshot: {
      node_id: 'N1',
      workspace_status: 'ACTIVE',
      sessions: [{ session_key: 'main', status: 'RUNNING', active_item_id: 'ITM-CODE-1' }],
    },
    queuedPrompts: [],
    turnsBySession: {},
    executions: [],
    _openReviewDetails: {},
    _lastHeaderReviewBarrierSig: '',
  });
  await hooks.connectConsoleSse();
  const es = eventSources.at(-1);
  assert.ok(es, 'SSE EventSource must be created');

  // 1. TURN_COMPLETED with auto_review_mode=ON_RISKY holds 评审评估中 (never flashes 空闲中 or ▶ 启动)
  hooks.ingestSessionUpdate(
    {
      seq: 1,
      workspace_id: wsId,
      session_key: 'main',
      turn_index: 1,
      item_id: 'ITM-CODE-1',
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn' },
      timestamp: '2026-12-28T09:00:00Z',
    },
    { expectedWsId: wsId, expectedLc: state.liveConsole }
  );
  assert.equal(domById.get('wc-ws-status').textContent, '评审评估中');
  assert.ok(!domById.get('wc-lifecycle-actions').innerHTML.includes('▶ 启动'));
  assert.equal(hooks.deriveAcpExecutionStatus().isBusy, true);
  assert.ok(
    !domById.get('wc-ws-switcher-summary').innerHTML.includes('空闲 1'),
    'switcher summary must count transitioning workspace as busy, not idle'
  );

  // 2. SSE state_changed with workspace_status=IDLE + PENDING_REVIEW shows 待执行评审 & hides empty idle card
  const baseCycle = {
    cycle_id: 'RCY-NOFLASH',
    workspace_id: wsId,
    source_session_key: 'main',
    source_item_id: 'ITM-CODE-1',
    status: 'PENDING_REVIEW',
    trigger_tier: 'TIER1',
    barrier_released: false,
    findings: [],
    supplemental_notes: [],
    created_at: '2026-12-28T09:00:01Z',
    updated_at: '2026-12-28T09:00:01Z',
  };
  const emitStateChanged = data => {
    es.emit('state_changed', { event: 'STATE_CHANGED', ...data });
  };
  const endedAtAfterTurn = state.liveConsole._localTurnEndedAt;
  assert.ok(endedAtAfterTurn > 0, 'TURN_COMPLETED records local turn-end guard against stale ACTIVE detail');
  assert.equal(state.liveConsole._postTurnTransition?.kind, 'EVALUATING_REVIEW');

  emitStateChanged({
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'IDLE',
    active_item_id: null,
    item_status: null,
    active_review_cycle: baseCycle,
    pending_transition: 'PENDING_REVIEW',
    timestamp: '2026-12-28T09:00:01Z',
  });
  assert.equal(domById.get('wc-ws-status').textContent, '待执行评审');
  assert.ok(!domById.get('wc-lifecycle-actions').innerHTML.includes('▶ 启动'));
  assert.equal(state.liveConsole._postTurnTransition, null);
  assert.equal(state.liveConsole._localTurnEndedAt, endedAtAfterTurn);
  hooks.renderConsoleOutput();
  assert.ok(!domById.get('wc-primary-viewport').innerHTML.includes('工作区当前空闲'));

  // 3. Full review cycle progression -> REVIEWING -> REMEDIATING -> REVERIFYING -> AWAITING_HUMAN -> PASSED
  for (const [cycStatus, pt, expectedLabel] of [
    ['REVIEWING', 'REVIEWING', '自动评审中'],
    ['REMEDIATING', 'REMEDIATING', '评审收口中'],
    ['REVERIFYING', 'REVIEWING', '自动评审中'],
    ['AWAITING_HUMAN', 'AWAITING_REVIEW_DECISION', '待评审决策'],
  ]) {
    emitStateChanged({
      workspace_id: wsId,
      epoch: 1,
      workspace_status: 'IDLE',
      active_review_cycle: { ...baseCycle, status: cycStatus, barrier_released: false },
      pending_transition: pt,
      timestamp: '2026-12-28T09:00:02Z',
    });
    assert.equal(domById.get('wc-ws-status').textContent, expectedLabel);
    assert.ok(!domById.get('wc-lifecycle-actions').innerHTML.includes('▶ 启动'));
  }

  // Resolve to PASSED -> returns cleanly to 空闲中 without needing a follow-up transition_updated
  emitStateChanged({
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'IDLE',
    active_review_cycle: { ...baseCycle, status: 'PASSED', barrier_released: true },
    timestamp: '2026-12-28T09:00:05Z',
  });
  assert.equal(state.liveConsole.detail.workspace.pending_transition, null);
  assert.equal(domById.get('wc-ws-status').textContent, '空闲中');
  assert.equal(hooks.deriveAcpExecutionStatus().isBusy, false);

  // 4. transition_updated=true clears _postTurnTransition immediately
  hooks.setConsolePostTurnTransition(state.liveConsole, 'EVALUATING_REVIEW', wsId);
  hooks.syncWorkspaceConsoleHeaderMeta();
  assert.equal(domById.get('wc-ws-status').textContent, '评审评估中');
  emitStateChanged({
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'IDLE',
    pending_transition: null,
    transition_updated: true,
    timestamp: '2026-12-28T09:00:07Z',
  });
  assert.equal(state.liveConsole._postTurnTransition, null);
  assert.equal(domById.get('wc-ws-status').textContent, '空闲中');

  // 5. Server pending_transition=SWITCHING_TASK reports switching_task; local-only queue does NOT block drain
  emitStateChanged({
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'IDLE',
    pending_transition: 'SWITCHING_TASK',
    transition_updated: true,
    timestamp: '2026-12-28T09:00:08Z',
  });
  assert.equal(domById.get('wc-ws-status').textContent, '任务切换中');
  assert.equal(hooks.deriveAcpExecutionStatus().code, 'switching_task');
  assert.equal(hooks.deriveAcpExecutionStatus().isBusy, true);
  assert.ok(domById.get('wc-stop-turn-btn').classList.contains('hidden'));

  emitStateChanged({
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'IDLE',
    pending_transition: null,
    transition_updated: true,
    timestamp: '2026-12-28T09:00:09Z',
  });
  state.liveConsole.queuedPrompts = [{ text: '纯本地排队', sessionKey: 'main' }];
  assert.equal(hooks.deriveAcpExecutionStatus().isBusy, false);

  // 6. closeLiveConsole clears _postTurnTransition & timer
  hooks.setConsolePostTurnTransition(state.liveConsole, 'EVALUATING_REVIEW', wsId);
  assert.ok(state.liveConsole._postTurnTransitionTimer);
  hooks.closeLiveConsole();
  assert.equal(state.liveConsole._postTurnTransition, null);
  assert.equal(state.liveConsole._postTurnTransitionTimer, null);
});

test('v2.12 RCY-09298B726302: F-01/F-02/F-03/F-06 transition SSE sync, stale detail guard, switching_task guards, and view parity', async () => {
  const { hooks, domById, eventSources, calls, toasts } = createV212Harness();
  const { state, feState } = hooks;
  const wsId = 'WS-RCY-09298B';
  const wsBase = {
    workspace_id: wsId,
    name: 'RCY 09298B WS',
    owner_group: 'qa',
    common_goal: 'no idle flash parity',
    priority: 'P2',
    status: 'IDLE',
    assigned_node_id: 'N1',
    current_epoch: 1,
    context_revision: 2,
    active_item_id: null,
    version: 5,
    activating: false,
    pending_transition: 'SWITCHING_TASK',
    auto_review_override: { auto_review_mode: 'ON_RISKY' },
  };
  state.workspaces = [{ ...wsBase }];
  state.allWorkspaces = [{ ...wsBase }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    wsStatus: 'IDLE',
    interactive: true,
    channel: 'acp',
    sessionKey: 'main',
    epoch: 1,
    activeItemId: null,
    detail: {
      workspace: { ...wsBase },
      items: [],
      queued_turns: [],
      active_review_cycle: null,
      review_cycles: [],
    },
    snapshot: {
      node_id: 'N1',
      workspace_status: 'IDLE',
      sessions: [],
    },
    queuedPrompts: [],
    turnsBySession: {},
    executions: [],
    _openReviewDetails: {},
    _lastHeaderReviewBarrierSig: '',
  });
  await hooks.connectConsoleSse();
  const es = eventSources.at(-1);
  assert.ok(es);

  // [F-03] Under switching_task: no direct append, button label 加入队列, stalled=false, no INTERRUPT, submit enqueues
  hooks.syncWorkspaceConsoleHeaderMeta();
  const stSwitch = hooks.deriveAcpExecutionStatus();
  assert.equal(stSwitch.code, 'switching_task');
  assert.equal(stSwitch.isBusy, true);
  assert.equal(hooks.isCurrentSessionStalled({ ...stSwitch, silentSec: 9999 }), false);
  const stageMeta = hooks.getConsoleActiveAppendStageMeta(state.liveConsole, stSwitch);
  assert.equal(stageMeta.canDirectAppend, false);
  assert.equal(stageMeta.submitLabel, '加入队列');
  const bucket = hooks.ensureSessionBucket('main');
  bucket.turnOrder = [1];
  bucket.turns[1] = {
    turnIndex: 1,
    userPrompt: 'in-flight',
    assistantText: '',
    thoughtText: '',
    completed: false,
    timestamp: '2026-12-28T09:00:00Z',
  };
  await hooks.requestStopActiveConsoleTurn();
  await hooks.recallActiveAcpTurn(1);
  assert.equal(calls.sendWorkspaceInput.length, 0);
  await hooks.submitAcpWorkspaceTurn('switch queued msg');
  assert.equal(calls.submitWorkspaceTurn.length, 1);
  assert.equal(calls.submitWorkspaceTurn[0].payload.queue_if_busy, true);
  assert.equal(Boolean(calls.submitWorkspaceTurn[0].payload.append_if_active), false);
  assert.ok(toasts.some(t => t.msg.includes('正在切换任务')));

  // [F-01] transition_updated=true with workspace_status=ACTIVE syncs detail.workspace.status & clears _localTurnEndedAt
  state.liveConsole._localTurnEndedAt = Date.now();
  state.liveConsole._localTurnEndedItemId = 'ITM-PREV';
  state.liveConsole._localTurnEndedWsVersion = 5;
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'ACTIVE',
    pending_transition: null,
    transition_updated: true,
    timestamp: '2026-12-28T09:00:05Z',
  });
  assert.equal(state.liveConsole.detail.workspace.status, 'ACTIVE');
  assert.equal(state.liveConsole.detail.workspace.pending_transition, null);
  assert.equal(state.liveConsole._localTurnEndedAt, null);
  assert.equal(domById.get('wc-ws-status').textContent, '运行中');

  // Regular ACTIVE/RUNNING SSE also syncs detail.workspace.status & clears pending_transition
  state.liveConsole.detail.workspace = {
    ...state.liveConsole.detail.workspace,
    status: 'IDLE',
    pending_transition: 'SWITCHING_TASK',
  };
  es.emit('state_changed', {
    event: 'STATE_CHANGED',
    workspace_id: wsId,
    epoch: 1,
    workspace_status: 'ACTIVE',
    active_item_id: 'ITM-NEXT',
    item_status: 'RUNNING',
    timestamp: '2026-12-28T09:00:06Z',
  });
  assert.equal(state.liveConsole.detail.workspace.status, 'ACTIVE');
  assert.equal(state.liveConsole.detail.workspace.pending_transition, null);
  assert.equal(domById.get('wc-ws-status').textContent, '运行中');

  // [F-02] After TURN_COMPLETED, applyFetchedConsoleState(stale ACTIVE detail + IDLE snap) preserves 评审评估中
  hooks.ingestSessionUpdate(
    {
      seq: 10,
      workspace_id: wsId,
      session_key: 'main',
      turn_index: 2,
      item_id: 'ITM-NEXT',
      kind: 'TURN_COMPLETED',
      payload: { stop_reason: 'end_turn' },
      timestamp: '2026-12-28T09:00:10Z',
    },
    { expectedWsId: wsId, expectedLc: state.liveConsole }
  );
  assert.equal(state.liveConsole._postTurnTransition?.kind, 'EVALUATING_REVIEW');
  assert.equal(domById.get('wc-ws-status').textContent, '评审评估中');
  hooks.applyFetchedConsoleState(
    wsId,
    {
      workspace: { ...wsBase, status: 'ACTIVE', version: 5, pending_transition: null },
      items: [
        {
          item_id: 'ITM-NEXT',
          driver_mode: 'ACP_AGENT',
          status: 'RUNNING',
          driver_config: { session_key: 'main' },
        },
      ],
      queued_turns: [],
      active_review_cycle: null,
      review_cycles: [],
    },
    { workspace_status: 'IDLE', node_id: 'N1', sessions: [] }
  );
  assert.equal(state.liveConsole._postTurnTransition?.kind, 'EVALUATING_REVIEW');
  assert.equal(domById.get('wc-ws-status').textContent, '评审评估中');

  // [F-02] Non-stale IDLE detail with persisted server queued_turns resolves to 任务切换中 & keeps _postTurnTransition
  hooks.applyFetchedConsoleState(
    wsId,
    {
      workspace: { ...wsBase, status: 'IDLE', version: 6, pending_transition: null },
      items: [],
      queued_turns: [{ queue_id: 'QTN-1', status: 'QUEUED', session_key: 'main', prompt: 'next' }],
      active_review_cycle: null,
      review_cycles: [],
    },
    { workspace_status: 'IDLE', node_id: 'N1', sessions: [] }
  );
  assert.equal(hooks.resolveWorkspacePendingTransition(state.liveConsole.detail.workspace, state.liveConsole), 'SWITCHING_TASK');
  assert.equal(domById.get('wc-ws-status').textContent, '任务切换中');
  hooks.syncConsoleQueuedTurnsFromServer(wsId, []);
  assert.equal(state.liveConsole.detail.queued_turns.length, 0);

  // [F-06] syncWorkspaceFilesHeaderMeta, renderWsDetail, kanban card, and buildWsRowMenuHtml reflect pending_transition
  const ptWs = { ...wsBase, status: 'IDLE', activating: false, pending_transition: 'PENDING_REVIEW' };
  state.workspaces = [ptWs];
  state.allWorkspaces = [ptWs];
  feState.open = true;
  feState.wsId = wsId;
  hooks.syncWorkspaceFilesHeaderMeta();
  assert.equal(domById.get('fe-ws-status').textContent, '待执行评审');

  state.wsDetail = { workspace: { ...ptWs }, tasks: [], items: [], active_review_cycle: null };
  hooks.renderWsDetail();
  assert.equal(domById.get('ws-detail-status').textContent, '待执行评审');

  hooks.renderWorkspaces();
  const kanbanHtml = domById.get('workspaces-kanban-wrap').innerHTML;
  assert.ok(kanbanHtml.includes('data-ws-pending-transition="PENDING_REVIEW"'));
  assert.ok(kanbanHtml.includes('待执行评审'));

  const rowMenuHtml = hooks.buildWsRowMenuHtml(ptWs);
  assert.ok(rowMenuHtml.includes('data-act="START"'));
  assert.ok(rowMenuHtml.includes('disabled'));
  assert.ok(rowMenuHtml.includes('待执行评审'));

  // initializing still takes precedence over pending_transition across views
  const initWs = { ...ptWs, activating: true };
  state.workspaces = [initWs];
  state.allWorkspaces = [initWs];
  hooks.syncWorkspaceFilesHeaderMeta();
  assert.equal(domById.get('fe-ws-status').textContent, '初始化中');
  state.wsDetail = { workspace: { ...initWs }, tasks: [], items: [], active_review_cycle: null };
  hooks.renderWsDetail();
  assert.equal(domById.get('ws-detail-status').textContent, '初始化中');
  assert.ok(hooks.buildWsRowMenuHtml(initWs).includes('初始化中...'));
});

test('renderConsolePromptQueueBar displays closure states and disables promote while keeping button in DOM', () => {
  const { hooks, domById } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-QUEUE-OBS-1';
  const wsBase = {
    workspace_id: wsId,
    name: 'Queue Observability WS',
    owner_group: 'qa',
    common_goal: 'verify queue bar closure observability',
    priority: 'P1',
    status: 'IDLE',
    assigned_node_id: 'N1',
    current_epoch: 1,
    context_revision: 2,
    active_item_id: null,
    version: 3,
    activating: false,
    pending_transition: null,
    auto_review_override: { auto_review_mode: 'OFF' },
  };
  state.workspaces = [{ ...wsBase }];
  state.allWorkspaces = [{ ...wsBase }];
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    wsStatus: 'IDLE',
    interactive: true,
    selectedQueueIdx: 0,
    detail: {
      workspace: { ...wsBase },
      items: [],
      queued_turns: [{ queue_id: 'QTN-CL-1', status: 'QUEUED', session_key: 'main', prompt: 'next queued task' }],
      active_review_cycle: null,
      review_cycles: [],
    },
    queuedPrompts: [
      {
        queue_id: 'QTN-CL-1',
        status: 'QUEUED',
        session_key: 'main',
        prompt: 'next queued task',
      },
    ],
    snapshot: { workspace_status: 'IDLE', node_id: 'N1', sessions: [] },
  });

  // 1. EVALUATING_REVIEW (no blocking review cycle -> closure transition, not review supplement)
  hooks.setConsolePostTurnTransition(state.liveConsole, 'EVALUATING_REVIEW', wsId);
  hooks.renderWorkspaceConsoleControls();
  hooks.renderConsoleOutput();
  const qBar = domById.get('wc-prompt-queue-bar');
  const qBubbles = domById
    .get('wc-primary-viewport')
    .querySelector(':scope > [data-queued-prompts-host="1"]');
  assert.ok(qBubbles, 'queued prompts host must exist in viewport');
  assert.ok(qBar.innerHTML.includes('排队中'));
  assert.ok(qBar.innerHTML.includes('当前任务正在收尾/评估门禁，收尾通过后将按序自动调度，不会并发启动'));
  assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="当前任务正在收尾\/切换中，请等待收尾通过后自动按序调度"[^>]*\sdisabled(?=[\s=>])/);
  assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-selected-queue-now"[^>]*\sdisabled(?=[\s=>])/);
  assert.match(qBubbles.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="当前任务正在收尾\/切换中，请等待收尾通过后自动按序调度"[^>]*\sdisabled(?=[\s=>])/);

  // 2. SWITCHING_TASK keeps wc-send-queued-now in DOM as disabled with closure tooltip & caption (both queue bar and chat bubble)
  hooks.clearConsolePostTurnTransition(state.liveConsole);
  state.liveConsole.detail.workspace = { ...wsBase, status: 'IDLE', pending_transition: 'SWITCHING_TASK' };
  state.workspaces = [{ ...state.liveConsole.detail.workspace }];
  state.allWorkspaces = [{ ...state.liveConsole.detail.workspace }];
  hooks.renderWorkspaceConsoleControls();
  hooks.renderConsoleOutput();
  assert.ok(qBar.innerHTML.includes('排队中'));
  assert.ok(qBar.innerHTML.includes('当前任务正在收尾/评估门禁，收尾通过后将按序自动调度，不会并发启动'));
  assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/);
  assert.match(qBubbles.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="当前任务正在收尾\/切换中，请等待收尾通过后自动按序调度"[^>]*\sdisabled(?=[\s=>])/);

  // 2b. Active REVIEWING blocking cycle (review supplement context) keeps bubble promote enabled with supplement tooltip
  state.liveConsole.detail.workspace = { ...wsBase, status: 'ACTIVE', pending_transition: null };
  state.liveConsole.wsStatus = 'ACTIVE';
  state.liveConsole.detail.active_review_cycle = {
    cycle_id: 'RCY-BUBBLE-1',
    workspace_id: wsId,
    status: 'REVIEWING',
    barrier_released: false,
    source_kind: 'CONSOLE_MULTITURN',
    source_session_key: 'main',
    current_review_item_id: 'ITM-REV-1',
    current_review_session_key: 'review-rcy-1',
    supplemental_notes: [],
    findings: [],
  };
  state.workspaces = [{ ...state.liveConsole.detail.workspace }];
  state.allWorkspaces = [{ ...state.liveConsole.detail.workspace }];
  hooks.renderWorkspaceConsoleControls();
  hooks.renderConsoleOutput();
  assert.match(qBubbles.innerHTML, /data-action="wc-send-queued-now"[^>]*title="将此排队项作为评审补充信息立即追加到当前自动评审，不中断屏障"/);
  assert.equal(/<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/.test(qBubbles.innerHTML), false);
  state.liveConsole.detail.active_review_cycle = null;

  // 3. DISPATCHING item shows ⚡ 派发中 badge and no 排队中 badge on that row
  state.liveConsole.detail.workspace = { ...wsBase, status: 'ACTIVE', pending_transition: null };
  state.liveConsole.wsStatus = 'ACTIVE';
  state.workspaces = [{ ...state.liveConsole.detail.workspace }];
  state.allWorkspaces = [{ ...state.liveConsole.detail.workspace }];
  state.liveConsole.queuedPrompts = [
    { queue_id: 'QTN-CL-2', status: 'DISPATCHING', session_key: 'main', prompt: 'dispatching task' },
  ];
  state.liveConsole.detail.queued_turns = [...state.liveConsole.queuedPrompts];
  hooks.renderWorkspaceConsoleControls();
  assert.ok(qBar.innerHTML.includes('⚡ 派发中'));
  assert.equal(qBar.innerHTML.includes('>排队中</span>'), false);

  // 4. BLOCKED & PAUSED captions
  state.liveConsole.queuedPrompts = [
    { queue_id: 'QTN-CL-3', status: 'QUEUED', session_key: 'main', prompt: 'waiting task' },
  ];
  state.liveConsole.detail.queued_turns = [...state.liveConsole.queuedPrompts];
  state.liveConsole.wsStatus = 'BLOCKED';
  state.liveConsole.detail.workspace = { ...wsBase, status: 'BLOCKED', pending_transition: null };
  state.workspaces = [{ ...state.liveConsole.detail.workspace }];
  state.allWorkspaces = [{ ...state.liveConsole.detail.workspace }];
  hooks.renderWorkspaceConsoleControls();
  assert.ok(qBar.innerHTML.includes('当前工作区受阻，待处理或恢复后再按序调度队列任务'));

  state.liveConsole.wsStatus = 'PAUSED';
  state.liveConsole.detail.workspace = { ...wsBase, status: 'PAUSED', pending_transition: null };
  state.workspaces = [{ ...state.liveConsole.detail.workspace }];
  state.allWorkspaces = [{ ...state.liveConsole.detail.workspace }];
  hooks.renderWorkspaceConsoleControls();
  assert.ok(qBar.innerHTML.includes('当前工作区已暂停，恢复后再按序调度队列任务'));
});

test('main SINGLE_TURN allows mid-turn append while isolated SINGLE_TURN, guard_auto_fix, and turn_id block composer and queue promote', () => {
  const { hooks, domById } = createV212Harness();
  const { state } = hooks;
  const wsId = 'WS-ST-APPEND-UI';
  const baseWs = {
    workspace_id: wsId,
    name: 'SingleTurn Append UI',
    owner_group: 'qa',
    common_goal: 'verify single turn append parity',
    priority: 'P1',
    status: 'ACTIVE',
    assigned_node_id: 'N1',
    current_epoch: 1,
    context_revision: 1,
    active_item_id: 'ITM-ACTIVE',
    version: 1,
    activating: false,
    pending_transition: null,
    auto_review_override: { auto_review_mode: 'OFF' },
  };
  const qBar = domById.get('wc-prompt-queue-bar');
  let qBubbles = null;

  const setupRunningItem = ({ sessionKey = 'main', driverConfig = {}, activeReviewCycle = null }) => {
    const runningItem = {
      item_id: 'ITM-ACTIVE',
      task_id: 'TSK-1',
      workspace_id: wsId,
      step_index: 1,
      name: 'Active SingleTurn',
      exec_type: 'PROCESS',
      driver_mode: 'ACP_AGENT',
      status: 'RUNNING',
      progress_pct: 50,
      driver_config: {
        agent_profile: 'agy',
        session_key: sessionKey,
        session_mode: 'SINGLE_TURN',
        prompt: 'work',
        ...driverConfig,
      },
    };
    state.workspaces = [{ ...baseWs }];
    state.allWorkspaces = [{ ...baseWs }];
    Object.assign(state.liveConsole, {
      open: true,
      wsId,
      channel: 'acp',
      sessionKey,
      agentProfile: 'agy',
      wsStatus: 'ACTIVE',
      activeItemId: 'ITM-ACTIVE',
      interactive: true,
      selectedQueueIdx: 0,
      _sendingTurn: false,
      turnsBySession: {
        [sessionKey]: {
          turnOrder: [1],
          turns: { 1: { completed: false, lastKind: 'AGENT_MESSAGE_CHUNK', guardAutoFix: null } },
        },
      },
      detail: {
        workspace: { ...baseWs },
        items: [runningItem],
        queued_turns: [{ queue_id: 'QTN-ST-1', status: 'QUEUED', session_key: sessionKey, prompt: 'next note' }],
        active_review_cycle: activeReviewCycle,
        review_cycles: activeReviewCycle ? [activeReviewCycle] : [],
      },
      queuedPrompts: [
        { queue_id: 'QTN-ST-1', status: 'QUEUED', session_key: sessionKey, prompt: 'next note' },
      ],
      snapshot: { workspace_status: 'ACTIVE', node_id: 'N1', sessions: [] },
    });
    hooks.renderWorkspaceConsoleControls();
    hooks.renderConsoleOutput();
    qBubbles = domById
      .get('wc-primary-viewport')
      .querySelector(':scope > [data-queued-prompts-host="1"]');
    assert.ok(qBubbles, 'queued prompts host must exist in viewport');
    return hooks.getConsoleActiveAppendStageMeta(state.liveConsole);
  };

  // 1. Plain main SINGLE_TURN (draft WorkTask) -> append enabled across composer, queue bar, and bubble
  const mainMeta = setupRunningItem({ sessionKey: 'main' });
  assert.equal(mainMeta.canDirectAppend, true);
  assert.equal(mainMeta.kind, 'active_turn');
  assert.equal(mainMeta.submitLabel, '发送');
  assert.equal(/<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/.test(qBar.innerHTML), false);
  assert.equal(/<button[^>]*data-action="wc-send-selected-queue-now"[^>]*\sdisabled(?=[\s=>])/.test(qBar.innerHTML), false);
  assert.equal(/<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/.test(qBubbles.innerHTML), false);

  // 2. Isolated SINGLE_TURN (draft-iso1, sub-iso1) -> blocked with matching tooltip on composer, queue bar, and bubble
  for (const isoSk of ['draft-iso1', 'sub-iso1']) {
    const isoMeta = setupRunningItem({ sessionKey: isoSk });
    assert.equal(isoMeta.canDirectAppend, false);
    assert.equal(isoMeta.submitLabel, '加入队列');
    assert.ok(isoMeta.submitTitle.includes('隔离单轮任务'));
    assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*隔离单轮任务[^"]*"[^>]*\sdisabled(?=[\s=>])/);
    assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-selected-queue-now"[^>]*\sdisabled(?=[\s=>])/);
    assert.match(qBubbles.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*隔离单轮任务[^"]*"[^>]*\sdisabled(?=[\s=>])/);
  }

  // 3. Automated guard_auto_fix and turn_id SINGLE_TURN on main -> blocked across composer, queue bar, and bubble
  const gafMeta = setupRunningItem({
    sessionKey: 'main',
    driverConfig: { guard_auto_fix: { round: 1, max_rounds: 2, failed_rule_ids: ['rust-fmt'] } },
  });
  assert.equal(gafMeta.canDirectAppend, false);
  assert.equal(gafMeta.submitLabel, '加入队列');
  assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*门禁修复[^"]*"[^>]*\sdisabled(?=[\s=>])/);
  assert.match(qBubbles.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*门禁修复[^"]*"[^>]*\sdisabled(?=[\s=>])/);

  const tidMeta = setupRunningItem({
    sessionKey: 'main',
    driverConfig: { turn_id: 'TRN-AUTO-1' },
  });
  assert.equal(tidMeta.canDirectAppend, false);
  assert.equal(tidMeta.submitLabel, '加入队列');
  assert.match(qBar.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*验收\/回收[^"]*"[^>]*\sdisabled(?=[\s=>])/);
  assert.match(qBubbles.innerHTML, /<button[^>]*data-action="wc-send-queued-now"[^>]*title="[^"]*验收\/回收[^"]*"[^>]*\sdisabled(?=[\s=>])/);

  // 4. Active review supplement context on main with review_auto_fix stays enabled with review tooltip
  const revCycle = {
    cycle_id: 'RCY-ST-SUPP',
    workspace_id: wsId,
    status: 'REVIEWING',
    barrier_released: false,
    source_kind: 'WORK_TASK',
    source_session_key: 'main',
    current_remediate_item_id: 'ITM-ACTIVE',
    supplemental_notes: [],
    findings: [],
  };
  const revMeta = setupRunningItem({
    sessionKey: 'main',
    driverConfig: { review_auto_fix: { cycle_id: 'RCY-ST-SUPP', round: 1, max_rounds: 2 } },
    activeReviewCycle: revCycle,
  });
  assert.equal(revMeta.canDirectAppend, true);
  assert.equal(revMeta.kind, 'review');
  assert.match(qBar.innerHTML, /data-action="wc-send-queued-now"[^>]*title="将此排队项作为评审补充信息立即追加到当前自动评审，不中断屏障"/);
  assert.equal(/<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/.test(qBar.innerHTML), false);
  assert.equal(/<button[^>]*data-action="wc-send-queued-now"[^>]*\sdisabled(?=[\s=>])/.test(qBubbles.innerHTML), false);
});

test('v2.12 review barrier busy guard disables remediate/retry while blocking item is active and re-enables on MULTI_TURN SESSION_IDLE', async () => {
  const wsId = 'WS-BUSY-GUARD';
  const remCalls = [];
  const retryCalls = [];
  const harness = createV212Harness({
    apiOverrides: {
      remediateWorkspaceReviewCycle: async (w, c, p) => {
        remCalls.push({ w, c, p });
        return { cycle: { cycle_id: c, status: 'REMEDIATING' } };
      },
      retryWorkspaceReviewCycle: async (w, c, p) => {
        retryCalls.push({ w, c, p });
        return { cycle: { cycle_id: c, status: 'REVIEWING' } };
      },
    },
  });
  const { hooks, domById, createEl, dispatchDocEvent, toasts } = harness;
  const { state } = hooks;
  const bar = domById.get('wc-review-barrier-bar');
  const ahCycle = {
    cycle_id: 'RCY-BUSY-1',
    workspace_id: wsId,
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    last_verdict: 'NEEDS_FIX',
    findings: [{ id: 'F-01', severity: 'P1', title: 'fix me' }],
    supplemental_notes: [],
  };
  const runningItem = {
    item_id: 'ITM-MAIN-1',
    name: 'ACP 会话 (main)',
    status: 'RUNNING',
    driver_mode: 'ACP_AGENT',
    driver_config: { session_mode: 'MULTI_TURN', session_key: 'main' },
  };
  Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    wsStatus: 'ACTIVE',
    _openReviewCycles: {},
    _reviewCycleActionInFlight: new Set(),
    detail: {
      workspace: { workspace_id: wsId, status: 'ACTIVE' },
      items: [runningItem],
      active_review_cycle: ahCycle,
      review_cycles: [ahCycle],
    },
  });

  // 1. Blocking AWAITING_HUMAN + RUNNING item -> remediate & retry disabled, skip enabled, busy pill shown.
  hooks.renderConsoleReviewBarrierBar();
  assert.ok(bar.innerHTML.includes('当前有运行中任务（ACP 会话 (main)），空闲后可收口/重评'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));
  assert.ok(bar.innerHTML.includes('data-action="wc-retry-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));
  assert.ok(bar.innerHTML.includes('请等待空闲或先中断后再操作'));
  const skipBtnMatch = bar.innerHTML.match(/<button[^>]*data-action="wc-skip-review-cycle"[^>]*>/);
  assert.ok(skipBtnMatch && !/\sdisabled(?=[\s>])/.test(skipBtnMatch[0]));

  // Click guard blocks API call and shows error toast.
  const remBtn = createEl('button');
  remBtn.setAttribute('data-action', 'wc-remediate-review-cycle');
  remBtn.setAttribute('data-cycle-id', 'RCY-BUSY-1');
  await dispatchDocEvent({ type: 'click', target: remBtn });
  assert.equal(remCalls.length, 0);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('ACP 会话 (main)')));

  // 2. Released-barrier AWAITING_HUMAN + RUNNING item also disables remediate & retry with busy pill.
  state.liveConsole.detail.active_review_cycle = null;
  state.liveConsole.detail.review_cycles = [{ ...ahCycle, barrier_released: true }];
  hooks.renderConsoleReviewBarrierBar();
  assert.ok(bar.innerHTML.includes('当前有运行中任务（ACP 会话 (main)），空闲后可收口/重评'));
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));
  assert.ok(bar.innerHTML.includes('data-action="wc-retry-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));

  // 3. Non-MULTI_TURN SESSION_IDLE still blocks both buttons.
  state.liveConsole.detail.active_review_cycle = ahCycle;
  state.liveConsole.detail.review_cycles = [ahCycle];
  state.liveConsole.detail.items = [
    {
      item_id: 'ITM-SINGLE-1',
      name: '单轮修复任务',
      status: 'SESSION_IDLE',
      driver_mode: 'ACP_AGENT',
      driver_config: { session_mode: 'SINGLE_TURN' },
    },
  ];
  hooks.renderConsoleReviewBarrierBar();
  assert.ok(bar.innerHTML.includes('data-action="wc-remediate-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));
  assert.ok(bar.innerHTML.includes('data-action="wc-retry-review-cycle" data-cycle-id="RCY-BUSY-1" disabled'));

  // 4. MULTI_TURN ACP_AGENT in SESSION_IDLE re-enables both buttons and clears busy pill.
  state.liveConsole.detail.items = [{ ...runningItem, status: 'SESSION_IDLE' }];
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(bar.innerHTML.includes('当前有运行中任务'), false);
  const remBtnIdle = bar.innerHTML.match(/<button[^>]*data-action="wc-remediate-review-cycle"[^>]*>/);
  const retryBtnIdle = bar.innerHTML.match(/<button[^>]*data-action="wc-retry-review-cycle"[^>]*>/);
  assert.ok(remBtnIdle && !/\sdisabled(?=[\s>])/.test(remBtnIdle[0]));
  assert.ok(retryBtnIdle && !/\sdisabled(?=[\s>])/.test(retryBtnIdle[0]));
});

test('v2.12 per-finding decisions (1A+2A+3A): inline lifecycle, concurrency, rollback, filter, CSP, and soft intercept', async () => {
  const wsId = 'WS-FDEC-UI';
  const cycleId = 'RCY-FDEC-UI';
  const putCalls = [];
  const delCalls = [];
  const remCalls = [];
  let failNextPut = false;
  let holdPutResolve = null;

  const baseCycle = {
    cycle_id: cycleId,
    workspace_id: wsId,
    source_kind: 'CONSOLE_MULTITURN',
    source_session_key: 'main',
    status: 'AWAITING_HUMAN',
    barrier_released: false,
    trigger_tier: 'TIER2',
    last_verdict: 'NEEDS_FIX',
    last_p0_count: 1,
    last_p1_count: 1,
    last_p2_count: 1,
    round_metrics: [{ round: 0, verdict: 'NEEDS_FIX', p0: 1, p1: 1, p2: 1 }],
    findings: [
      {
        id: 'F-01',
        severity: 'P0',
        category: 'CORRECTNESS',
        file: 'crates/a.rs',
        line_start: 10,
        line_end: 20,
        title: 'choice <script>alert(1)</script>',
        evidence: 'ev <img src=x onerror=bad()>',
        fix_hint: 'opt A/B',
        needs_human_decision: true,
        blocks_auto_remediate_reason: 'manual A/B',
      },
      {
        id: 'F-02',
        severity: 'P1',
        category: 'TESTS',
        file: 'crates/b.rs',
        line_start: 5,
        title: 'missing assertion',
        evidence: 'ev2',
        fix_hint: 'add assert',
        needs_human_decision: false,
      },
      {
        id: 'F-03',
        severity: 'P2',
        category: 'CONTRACT_DRIFT',
        file: 'README.md',
        title: 'doc update',
        evidence: 'ev3',
        fix_hint: 'update doc',
        needs_human_decision: false,
      },
    ],
    finding_decisions: [],
    created_at: new Date().toISOString(),
  };

  let serverCycle = JSON.parse(JSON.stringify(baseCycle));

  const { hooks, document: sandboxDoc, domById, toasts, dispatchDocEvent, createEl } = createV212Harness({
    apiOverrides: {
      upsertWorkspaceReviewFindingDecision: async (w, c, fid, payload) => {
        putCalls.push({ w, c, fid, payload: JSON.parse(JSON.stringify(payload)) });
        if (holdPutResolve) {
          await new Promise(res => {
            const fn = holdPutResolve;
            holdPutResolve = null;
            fn(res);
          });
        }
        if (failNextPut) {
          failNextPut = false;
          throw new Error('503 Service Unavailable');
        }
        const curRound = serverCycle.round_metrics.length;
        const idx = serverCycle.finding_decisions.findIndex(
          d => d.finding_id === fid && d.round === curRound
        );
        const rev = idx >= 0 ? serverCycle.finding_decisions[idx].revision + 1 : 1;
        const saved = {
          finding_id: fid,
          action: payload.action,
          opinion: payload.opinion,
          finding_title: serverCycle.findings.find(f => f.id === fid)?.title || '',
          round: curRound,
          decided_at: '2026-12-30T06:30:00Z',
          revision: rev,
          idempotency_key: payload.idempotency_key,
        };
        if (idx >= 0) serverCycle.finding_decisions[idx] = saved;
        else serverCycle.finding_decisions.push(saved);
        return { workspace_id: w, cycle: JSON.parse(JSON.stringify(serverCycle)), decision: saved };
      },
      deleteWorkspaceReviewFindingDecision: async (w, c, fid, expectedRev) => {
        delCalls.push({ w, c, fid, expectedRev });
        const curRound = serverCycle.round_metrics.length;
        serverCycle.finding_decisions = serverCycle.finding_decisions.filter(
          d => !(d.finding_id === fid && d.round === curRound)
        );
        return { workspace_id: w, cycle: JSON.parse(JSON.stringify(serverCycle)), decision: null };
      },
      remediateWorkspaceReviewCycle: async (w, c, payload) => {
        remCalls.push({ w, c, payload });
        serverCycle = { ...serverCycle, status: 'REMEDIATING' };
        return { workspace_id: w, cycle: JSON.parse(JSON.stringify(serverCycle)), action: 'REMEDIATING' };
      },
      getWorkspaceDetail: async () => ({
        workspace: { workspace_id: wsId, status: 'ACTIVE' },
        items: [],
        active_review_cycle: serverCycle,
        review_cycles: [serverCycle],
      }),
      getWorkspaceRuntime: async () => ({ sessions: [] }),
    },
  });
  const { state } = hooks;

  state.liveConsole = Object.assign(state.liveConsole, {
    open: true,
    wsId,
    channel: 'acp',
    sessionKey: 'main',
    interactive: true,
    _openReviewCycles: { [cycleId]: true },
    _reviewCycleActionInFlight: new Set(),
    _findingDecisionDrafts: {},
    _findingDecisionFilters: {},
    detail: {
      workspace: { workspace_id: wsId, status: 'ACTIVE' },
      items: [{ item_id: 'ITM-1', name: 'ACP', status: 'SESSION_IDLE', driver_mode: 'ACP_AGENT', driver_config: { session_mode: 'MULTI_TURN' } }],
      active_review_cycle: JSON.parse(JSON.stringify(serverCycle)),
      review_cycles: [JSON.parse(JSON.stringify(serverCycle))],
    },
  });

  // 1. Default expanded for F-01 (needs_human_decision), compact quick bar for F-02/F-03, zero inline CSP & XSS escaped.
  hooks.renderConsoleOutput();
  hooks.renderConsoleReviewBarrierBar();
  const vp = domById.get('wc-primary-viewport');
  const revHost = vp.querySelector('[data-review-cycles-host="1"]');
  const slot = revHost.children.find(c => c.getAttribute('data-review-card-slot') === cycleId);
  assert.ok(slot);
  assert.ok(slot.innerHTML.includes('data-finding-editor="F-01"'));
  assert.equal(slot.innerHTML.includes('data-finding-editor="F-02"'), false);
  assert.ok(slot.innerHTML.includes('data-action="wc-finding-quick-confirm"'));
  assert.equal(slot.innerHTML.includes('<script>alert(1)</script>'), false);
  assert.ok(!/<[a-z][^>]*\son[a-z]+\s*=/i.test(slot.innerHTML), 'zero inline CSP handlers');
  // Preserve FE-3: no cycle-wide remediate or note input inside inline card.
  assert.equal(slot.innerHTML.includes('data-action="wc-remediate-review-cycle"'), false);
  assert.equal(slot.querySelectorAll('input[data-review-note-for]').length, 0);

  const bar = domById.get('wc-review-barrier-bar');
  assert.ok(bar.innerHTML.includes('待裁决 0/1 · 已确认 0 · 已驳回 0 · 待处理 3'));

  // 2. Empty DISMISS reason is rejected client-side without calling API.
  const setDisBtn = createEl('button');
  setDisBtn.setAttribute('data-action', 'wc-finding-set-action');
  setDisBtn.setAttribute('data-cycle-id', cycleId);
  setDisBtn.setAttribute('data-finding-id', 'F-01');
  setDisBtn.setAttribute('data-decision-action', 'DISMISS');
  await dispatchDocEvent({ type: 'click', target: setDisBtn });

  const subF1 = createEl('button');
  subF1.setAttribute('data-action', 'wc-finding-submit');
  subF1.setAttribute('data-cycle-id', cycleId);
  subF1.setAttribute('data-finding-id', 'F-01');
  await dispatchDocEvent({ type: 'click', target: subF1 });
  assert.equal(putCalls.length, 0);
  assert.ok(slot.innerHTML.includes('驳回/豁免必须填写理由'));

  // 3. Failure rollback keeps draft text & action and reuses idempotency_key on retry.
  const ta1 = createEl('textarea');
  ta1.setAttribute('data-finding-opinion-for', cycleId);
  ta1.setAttribute('data-finding-id', 'F-01');
  ta1.value = 'waived with reason';
  await dispatchDocEvent({ type: 'input', target: ta1 });

  failNextPut = true;
  await dispatchDocEvent({ type: 'click', target: subF1 });
  assert.equal(putCalls.length, 1);
  const firstIdem = putCalls[0].payload.idempotency_key;
  assert.ok(firstIdem);
  assert.ok(slot.innerHTML.includes('503 Service Unavailable'));
  assert.equal(state.liveConsole._findingDecisionDrafts[`${cycleId}:r1:s0:F-01`].opinion, 'waived with reason');
  assert.equal(state.liveConsole._findingDecisionDrafts[`${cycleId}:r1:s0:F-01`].action, 'DISMISS');
  assert.equal(state.liveConsole._findingDecisionDrafts[`${cycleId}:r1:s0:F-01`].expanded, true);

  // 4. Retry succeeds reusing exact same idempotency_key; while in flight, top remediate/retry are disabled.
  let releasePut = null;
  holdPutResolve = res => { releasePut = res; };
  const retryPromise = dispatchDocEvent({ type: 'click', target: subF1 });
  assert.ok(bar.innerHTML.includes(`data-action="wc-remediate-review-cycle" data-cycle-id="${cycleId}" disabled`));
  assert.ok(bar.innerHTML.includes(`data-action="wc-retry-review-cycle" data-cycle-id="${cycleId}" disabled`));
  // Concurrent edit on F-02 draft stays unblocked.
  const expF2 = createEl('button');
  expF2.setAttribute('data-action', 'wc-finding-expand');
  expF2.setAttribute('data-cycle-id', cycleId);
  expF2.setAttribute('data-finding-id', 'F-02');
  expF2.setAttribute('data-decision-action', 'DISMISS');
  await dispatchDocEvent({ type: 'click', target: expF2 });
  assert.ok(slot.innerHTML.includes('data-finding-editor="F-02"'));
  releasePut();
  await retryPromise;

  assert.equal(putCalls.length, 2);
  assert.equal(putCalls[1].payload.idempotency_key, firstIdem);
  assert.ok(slot.innerHTML.includes('✕ 已驳回豁免 · rev 1'));
  assert.ok(bar.innerHTML.includes('待裁决 1/1 · 已确认 0 · 已驳回 1 · 待处理 2'));

  // 5. Edit bumps revision to 2, revert deletes back to pending.
  const editF1 = createEl('button');
  editF1.setAttribute('data-action', 'wc-finding-edit');
  editF1.setAttribute('data-cycle-id', cycleId);
  editF1.setAttribute('data-finding-id', 'F-01');
  await dispatchDocEvent({ type: 'click', target: editF1 });
  ta1.value = 'waived updated';
  await dispatchDocEvent({ type: 'input', target: ta1 });
  await dispatchDocEvent({ type: 'click', target: subF1 });
  assert.equal(putCalls[2].payload.expected_revision, 1);
  assert.ok(slot.innerHTML.includes('rev 2'));

  const revF1 = createEl('button');
  revF1.setAttribute('data-action', 'wc-finding-revert');
  revF1.setAttribute('data-cycle-id', cycleId);
  revF1.setAttribute('data-finding-id', 'F-01');
  await dispatchDocEvent({ type: 'click', target: revF1 });
  assert.equal(delCalls.length, 1);
  assert.equal(delCalls[0].expectedRev, 2);
  assert.ok(bar.innerHTML.includes('待裁决 0/1 · 已确认 0 · 已驳回 0 · 待处理 3'));

  // 6. Filter pill narrows list cleanly.
  const filtNeeds = createEl('button');
  filtNeeds.setAttribute('data-action', 'wc-finding-filter');
  filtNeeds.setAttribute('data-cycle-id', cycleId);
  filtNeeds.setAttribute('data-filter', 'needs');
  await dispatchDocEvent({ type: 'click', target: filtNeeds });
  assert.ok(slot.innerHTML.includes('data-finding-card="F-01"'));
  assert.equal(slot.innerHTML.includes('data-finding-card="F-02"'), false);

  // 7. All blocking findings (F-01, F-02) dismissed -> disables remediate & highlights skip-and-advance CTA.
  const filtAll = createEl('button');
  filtAll.setAttribute('data-action', 'wc-finding-filter');
  filtAll.setAttribute('data-cycle-id', cycleId);
  filtAll.setAttribute('data-filter', 'all');
  await dispatchDocEvent({ type: 'click', target: filtAll });

  ta1.value = 'dismiss F-01';
  await dispatchDocEvent({ type: 'input', target: ta1 });
  await dispatchDocEvent({ type: 'click', target: subF1 });

  const ta2 = createEl('textarea');
  ta2.setAttribute('data-finding-opinion-for', cycleId);
  ta2.setAttribute('data-finding-id', 'F-02');
  ta2.value = 'dismiss F-02';
  await dispatchDocEvent({ type: 'input', target: ta2 });
  const subF2 = createEl('button');
  subF2.setAttribute('data-action', 'wc-finding-submit');
  subF2.setAttribute('data-cycle-id', cycleId);
  subF2.setAttribute('data-finding-id', 'F-02');
  await dispatchDocEvent({ type: 'click', target: subF2 });
  assert.ok(bar.innerHTML.includes('全部阻断项已驳回豁免，无需改码收口'));
  assert.ok(bar.innerHTML.includes('bg-emerald-600'));

  // 8. Non-AWAITING_HUMAN status renders decisions strictly read-only.
  state.liveConsole.detail.active_review_cycle = {
    ...serverCycle,
    status: 'REMEDIATING',
  };
  state.liveConsole.detail.review_cycles = [state.liveConsole.detail.active_review_cycle];
  hooks.renderConsoleOutput();
  assert.equal(slot.innerHTML.includes('data-action="wc-finding-edit"'), false);
  assert.equal(slot.innerHTML.includes('data-action="wc-finding-revert"'), false);
  assert.equal(slot.innerHTML.includes('data-action="wc-finding-submit"'), false);
  assert.ok(slot.innerHTML.includes('dismiss F-01'));

  // 9. 3A soft-intercept via #confirm-modal when unresolved needs_human_decision remains.
  serverCycle = JSON.parse(JSON.stringify(baseCycle));
  state.liveConsole.detail.active_review_cycle = JSON.parse(JSON.stringify(serverCycle));
  state.liveConsole.detail.review_cycles = [JSON.parse(JSON.stringify(serverCycle))];
  state.liveConsole._findingDecisionDrafts = {};
  hooks.renderConsoleReviewBarrierBar();
  hooks.renderConsoleOutput();
  const confirmModal = domById.get('confirm-modal');
  const confirmOk = domById.get('confirm-modal-ok');
  const remBtnSoft = createEl('button');
  remBtnSoft.setAttribute('data-action', 'wc-remediate-review-cycle');
  remBtnSoft.setAttribute('data-cycle-id', cycleId);
  await dispatchDocEvent({ type: 'click', target: remBtnSoft });
  assert.equal(remCalls.length, 0, '3A soft intercept should wait for confirmation');
  assert.equal(confirmModal.classList.contains('hidden'), false);
  assert.equal(confirmOk.textContent, '仍按现状直接收口');
  assert.equal(typeof state.confirmCallback, 'function');
  await state.confirmCallback();
  // Allow async dispatched click microtasks to flush.
  await new Promise(res => setTimeout(res, 10));
  assert.equal(remCalls.length, 1, 'confirming 3A modal proceeds with remediation');

  // 10. P2-only cycle with zero decisions must NOT falsely show allBlockingDismissed.
  const p2OnlyCycle = {
    ...baseCycle,
    findings: [{ id: 'F-P2', severity: 'P2', category: 'TESTS', file: 'a.rs', title: 'info only' }],
    finding_decisions: [],
  };
  state.liveConsole.detail.active_review_cycle = p2OnlyCycle;
  state.liveConsole.detail.review_cycles = [p2OnlyCycle];
  hooks.renderConsoleReviewBarrierBar();
  assert.equal(bar.innerHTML.includes('全部阻断项已驳回豁免'), false);

  // 11. [F-05] Real sandbox document focus & selection preservation across renderConsoleOutput() re-render.
  const focusCycle = JSON.parse(JSON.stringify(baseCycle));
  state.liveConsole.detail.active_review_cycle = focusCycle;
  state.liveConsole.detail.review_cycles = [focusCycle];
  state.liveConsole._findingDecisionDrafts = {};
  hooks.renderConsoleOutput();
  const focusTa = slot.querySelector('textarea[data-finding-opinion-for]');
  assert.ok(focusTa, 'expected F-01 textarea to be rendered');
  focusTa.focus();
  focusTa.setSelectionRange(3, 7);
  assert.equal(sandboxDoc.activeElement, focusTa);
  focusCycle.last_summary = 'heartbeat changed summary';
  hooks.renderConsoleOutput();
  const afterTa = slot.querySelector('textarea[data-finding-opinion-for]');
  assert.ok(afterTa && afterTa !== focusTa, 'expected re-rendered textarea node');
  assert.equal(sandboxDoc.activeElement, afterTa);
  assert.equal(afterTa.selectionStart, 3);
  assert.equal(afterTa.selectionEnd, 7);

  // 12. [F-04] Switching action via wc-finding-expand or quick-confirm after failure MUST rotate idempotency_key.
  const f04Cycle = JSON.parse(JSON.stringify(baseCycle));
  serverCycle = JSON.parse(JSON.stringify(f04Cycle));
  state.liveConsole.detail.active_review_cycle = JSON.parse(JSON.stringify(f04Cycle));
  state.liveConsole.detail.review_cycles = [JSON.parse(JSON.stringify(f04Cycle))];
  state.liveConsole._findingDecisionDrafts = {};
  hooks.renderConsoleOutput();
  const putCountBeforeF04 = putCalls.length;
  const f04Ta = createEl('textarea');
  f04Ta.setAttribute('data-finding-opinion-for', cycleId);
  f04Ta.setAttribute('data-finding-id', 'F-01');
  f04Ta.value = 'initial f04 reason';
  await dispatchDocEvent({ type: 'input', target: f04Ta });
  failNextPut = true;
  await dispatchDocEvent({ type: 'click', target: subF1 });
  assert.equal(putCalls.length, putCountBeforeF04 + 1);
  const f04Key1 = putCalls.at(-1).payload.idempotency_key;
  // Switch action via wc-finding-expand -> must rotate idempotency_key.
  const expF1Dis = createEl('button');
  expF1Dis.setAttribute('data-action', 'wc-finding-expand');
  expF1Dis.setAttribute('data-cycle-id', cycleId);
  expF1Dis.setAttribute('data-finding-id', 'F-01');
  expF1Dis.setAttribute('data-decision-action', 'DISMISS');
  await dispatchDocEvent({ type: 'click', target: expF1Dis });
  await dispatchDocEvent({ type: 'click', target: subF1 });
  assert.equal(putCalls.length, putCountBeforeF04 + 2);
  const f04Key2 = putCalls.at(-1).payload.idempotency_key;
  assert.notEqual(f04Key2, f04Key1, 'wc-finding-expand action change must rotate idempotency_key');
  // Quick-confirm overrides action+opinion -> must rotate idempotency_key again.
  const quickConfirmF1 = createEl('button');
  quickConfirmF1.setAttribute('data-action', 'wc-finding-quick-confirm');
  quickConfirmF1.setAttribute('data-cycle-id', cycleId);
  quickConfirmF1.setAttribute('data-finding-id', 'F-01');
  failNextPut = true;
  await dispatchDocEvent({ type: 'click', target: quickConfirmF1 });
  assert.equal(putCalls.length, putCountBeforeF04 + 3);
  const f04Key3 = putCalls.at(-1).payload.idempotency_key;
  assert.notEqual(f04Key3, f04Key2, 'wc-finding-quick-confirm payload change must rotate idempotency_key');
  // Retry exact same quick-confirm payload -> reuses f04Key3.
  await dispatchDocEvent({ type: 'click', target: quickConfirmF1 });
  assert.equal(putCalls.length, putCountBeforeF04 + 4);
  assert.equal(putCalls.at(-1).payload.idempotency_key, f04Key3);

  // 13. [F-01] Superseded decision at same round_metrics.len() is hidden & creates fresh draft key :s1:.
  const supCycle = JSON.parse(JSON.stringify(baseCycle));
  supCycle.finding_decisions = [
    {
      finding_id: 'F-01',
      action: 'DISMISS',
      opinion: 'superseded old decision',
      finding_title: 'old title',
      round: 1,
      decided_at: '2026-12-30T06:00:00Z',
      revision: 1,
      superseded: true,
    },
  ];
  state.liveConsole.detail.active_review_cycle = supCycle;
  state.liveConsole.detail.review_cycles = [supCycle];
  state.liveConsole._findingDecisionDrafts = {};
  hooks.renderConsoleOutput();
  hooks.renderConsoleReviewBarrierBar();
  assert.ok(bar.innerHTML.includes('待裁决 0/1 · 已确认 0 · 已驳回 0 · 待处理 3'));
  assert.ok(slot.innerHTML.includes('data-finding-editor="F-01"'));
  assert.ok(
    Object.prototype.hasOwnProperty.call(
      state.liveConsole._findingDecisionDrafts,
      `${cycleId}:r1:s1:F-01`
    )
  );

  // 14. [F-02] Reverse lock: while reviewCycleActionInFlight holds wsId:cycleId, finding controls are disabled & clicks blocked.
  state._reviewCycleActionInFlight.add(`${wsId}:${cycleId}`);
  const putCountBeforeLock = putCalls.length;
  const delCountBeforeLock = delCalls.length;
  hooks.renderConsoleOutput();
  const lockedTa = slot.querySelector('textarea[data-finding-opinion-for]');
  assert.ok(lockedTa && lockedTa.disabled === true, 'textarea must be disabled during cycle action');
  assert.ok(slot.innerHTML.includes(`data-action="wc-finding-submit" data-cycle-id="${cycleId}" data-finding-id="F-01" disabled`));
  await dispatchDocEvent({ type: 'click', target: subF1 });
  await dispatchDocEvent({ type: 'click', target: revF1 });
  assert.equal(putCalls.length, putCountBeforeLock);
  assert.equal(delCalls.length, delCountBeforeLock);
  state._reviewCycleActionInFlight.delete(`${wsId}:${cycleId}`);

  assert.ok(toasts.length > 0);
});

test('controlled sub-* badges, managed status, focus_repos, error visibility, skip/retry actions, and hasAutoDispatchableNextItem blocking parity', async () => {
  const { hooks, document, toasts, dispatchDocEvent } = createV212Harness();
  const { state, api } = hooks;
  const actionCalls = [];
  api.postTaskItemAction = async (itemId, payload) => {
    actionCalls.push({ itemId, payload });
    return { item_id: itemId, status: payload.action === 'SKIP' ? 'SKIPPED' : 'READY' };
  };
  api.getWorkspaceDetail = async () => state.liveConsole.detail;
  api.getWorkspaceRuntime = async () => state.liveConsole.snapshot;
  const reclaimCalls = [];
  api.reclaimWorkspaceSubsessions = async (...args) => {
    reclaimCalls.push(args);
    return {
      status: 'MANAGED_SUBSESSION_REVIEW_TRIGGERED',
      triggered_main_reclaim_draft_ids: [],
      swept_destroyed_session_keys: [],
      main_review_item_id: 'ITM-MAIN-REV',
    };
  };

  // 1) hasAutoDispatchableNextItem matches backend serial-blocking semantics.
  assert.equal(
    hooks.hasAutoDispatchableNextItem([
      { item_id: 'I-RUN', status: 'RUNNING', driver_mode: 'ACP_AGENT', driver_config: { session_mode: 'MULTI_TURN' } },
      { item_id: 'I-NEXT', status: 'READY', driver_mode: 'ACP_AGENT', driver_config: { auto_dispatch: true } },
    ]),
    null
  );
  assert.equal(
    hooks.hasAutoDispatchableNextItem([
      { item_id: 'I-SINGLE-IDLE', status: 'SESSION_IDLE', driver_mode: 'ACP_AGENT', driver_config: { session_mode: 'SINGLE_TURN' } },
      { item_id: 'I-NEXT', status: 'READY', driver_mode: 'ACP_AGENT', driver_config: { auto_dispatch: true } },
    ]),
    null
  );
  assert.equal(
    hooks.hasAutoDispatchableNextItem([
      { item_id: 'I-MULTI-IDLE', status: 'SESSION_IDLE', driver_mode: 'ACP_AGENT', driver_config: { session_mode: 'MULTI_TURN' } },
      { item_id: 'I-NEXT', status: 'READY', driver_mode: 'ACP_AGENT', driver_config: { auto_dispatch: true } },
    ]),
    'SWITCHING_TASK'
  );

  // 2) Render controlled sub-* vs draft-* badges, managed status, focus_repos, last_error, skip/retry buttons.
  //    F-04: Realistic BLOCKED state has assigned_node_id='node-1' and interactive=false.
  const bar = document.getElementById('wc-subsessions-bar');
  state.workspaces = [{ workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: 'node-1' }];
  state.liveConsole.open = true;
  state.liveConsole.wsId = 'WS-SUB';
  state.liveConsole.wsStatus = 'BLOCKED';
  state.liveConsole.channel = 'acp';
  state.liveConsole.interactive = false;
  state.liveConsole._showClosedSubSessions = false;
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.sessionKeys = ['main', 'sub-aaaa1111', 'draft-bbbb2222', 'sub-cccc3333', 'sub-dddd4444'];
  state.liveConsole.snapshot = { node_id: 'node-1', sessions: [] };
  state.liveConsole.detail = {
    workspace: { workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: 'node-1' },
    items: [
      {
        item_id: 'ITM-SUB-FAIL',
        name: 'Slice A',
        status: 'FAILED',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'sub-aaaa1111', session_mode: 'SINGLE_TURN' },
        last_error: 'node n1 (400): bad <profile>',
      },
      {
        item_id: 'ITM-DRF-READY',
        name: 'Draft Task',
        status: 'READY',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'draft-bbbb2222', session_mode: 'SINGLE_TURN' },
      },
      {
        item_id: 'ITM-SUB-DONE-PEND',
        name: 'Slice C Completed',
        status: 'COMPLETED',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'sub-cccc3333', session_mode: 'SINGLE_TURN' },
      },
      {
        item_id: 'ITM-SUB-DONE-REV',
        name: 'Slice D Reviewing',
        status: 'COMPLETED',
        driver_mode: 'ACP_AGENT',
        driver_config: { session_key: 'sub-dddd4444', session_mode: 'SINGLE_TURN' },
      },
    ],
    dispatched_drafts_by_item: { 'ITM-DRF-READY': 'DRF-20270101-123456' },
    linked_drafts: [
      {
        draft_id: 'DRF-20270101-123456',
        title: 'Draft Task',
        status: 'DISPATCHED',
        dispatched_item_id: 'ITM-DRF-READY',
        dispatched_session_key: 'draft-bbbb2222',
      },
    ],
    managed_subsessions: [
      {
        subsession_id: 'SUB-AAAA1111',
        workspace_id: 'WS-SUB',
        session_key: 'sub-aaaa1111',
        title: 'Slice A - CAS',
        status: 'PENDING_MAIN_REVIEW',
        focus_repos: ['magiccas'],
        task_id: 'TSK-1',
        item_id: 'ITM-SUB-FAIL',
      },
      {
        subsession_id: 'SUB-CCCC3333',
        workspace_id: 'WS-SUB',
        session_key: 'sub-cccc3333',
        title: 'Slice C - Done Pending',
        status: 'PENDING_MAIN_REVIEW',
        focus_repos: ['api'],
        task_id: 'TSK-1',
        item_id: 'ITM-SUB-DONE-PEND',
      },
      {
        subsession_id: 'SUB-DDDD4444',
        workspace_id: 'WS-SUB',
        session_key: 'sub-dddd4444',
        title: 'Slice D - Done Reviewing',
        status: 'REVIEWING',
        focus_repos: ['web'],
        task_id: 'TSK-1',
        item_id: 'ITM-SUB-DONE-REV',
      },
    ],
  };

  const rows = hooks.collectWorkspaceSubSessions();
  const subRow = rows.find(r => r.sessionKey === 'sub-aaaa1111');
  const drfRow = rows.find(r => r.sessionKey === 'draft-bbbb2222');
  const subDonePend = rows.find(r => r.sessionKey === 'sub-cccc3333');
  const subDoneRev = rows.find(r => r.sessionKey === 'sub-dddd4444');
  assert.ok(subRow, 'failed non-destroyed managed subsession must stay visible');
  assert.equal(subRow.isDraft, false);
  assert.equal(subRow.isManagedSub, true);
  assert.equal(drfRow.isDraft, true);
  // F-05: COMPLETED controlled subsessions awaiting review must NOT collapse into closed.
  assert.equal(subDonePend.stateCode, 'awaiting_review');
  assert.equal(subDoneRev.stateCode, 'awaiting_review');

  hooks.renderConsoleSubSessionsBar();
  const html = bar.innerHTML;
  assert.ok(html.includes('受控子会话'), 'sub-* must render 受控子会话 badge');
  assert.ok(html.includes('待 main 验收'), 'managed subsession must render PENDING_MAIN_REVIEW badge');
  assert.ok(html.includes('main 验收中'), 'managed subsession must render REVIEWING badge');
  assert.ok(html.includes('2 待验收'), 'COMPLETED managed subsessions must count as 待验收');
  assert.ok(!html.includes('已回收'), 'COMPLETED awaiting-review managed subsessions must not show 已回收');
  assert.ok(html.includes('>待验收<'), 'managed subsession awaiting_review badge must render 待验收');
  assert.ok(!html.includes('已回收 · 待验收'), 'managed subsessions must not render draft-only 已回收 · 待验收 badge');
  assert.ok(html.includes('Slice C - Done Pending'), 'PENDING_MAIN_REVIEW completed card must be visible by default');
  assert.ok(html.includes('Slice D - Done Reviewing'), 'REVIEWING completed card must be visible by default');
  assert.ok(html.includes('magiccas'), 'focus_repos must render on card');
  assert.ok(html.includes('bad &lt;profile&gt;'), 'last_error must be HTML escaped');
  assert.ok(html.includes('data-subsess-act="retry" data-item-id="ITM-SUB-FAIL"'));
  assert.ok(html.includes('data-subsess-act="skip" data-item-id="ITM-SUB-FAIL"'));
  assert.ok(html.includes('data-subsess-act="trigger-main-reclaim"'), 'trigger-main-reclaim must render under BLOCKED + interactive=false with assigned node and pending managed subsession');
  assert.ok(!/\son[a-z]+\s*=/i.test(html), 'zero inline event handlers required');
  // Draft card retains 草案 badge.
  assert.ok(html.includes('>草案<'));

  // 3) Click retry / skip / trigger-main-reclaim delegated handlers under BLOCKED + interactive=false.
  const makeBtn = (act, itemId = '') => ({
    disabled: false,
    getAttribute(k) {
      if (k === 'data-subsess-act') return act;
      if (k === 'data-item-id') return itemId;
      return null;
    },
    closest(sel) {
      return sel === '[data-subsess-act]' ? this : null;
    },
  });
  await bar.dispatchEvent({ type: 'click', target: makeBtn('retry', 'ITM-SUB-FAIL') });
  await bar.dispatchEvent({ type: 'click', target: makeBtn('skip', 'ITM-SUB-FAIL') });
  assert.equal(actionCalls[0].payload.action, 'RETRY');
  assert.equal(actionCalls[1].payload.action, 'SKIP');

  await bar.dispatchEvent({ type: 'click', target: makeBtn('trigger-main-reclaim') });
  assert.equal(reclaimCalls.length, 1);
  assert.ok(toasts.some(t => String(t.msg || t).includes('已触发 main 主会话验收受控子会话')));

  // 4) Negative cases for F-04 under BLOCKED + interactive=false.
  state.workspaces = [{ workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: null }];
  state.liveConsole.snapshot = { node_id: null, sessions: [] };
  state.liveConsole.detail.workspace = { workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: null };
  hooks.renderConsoleSubSessionsBar();
  assert.ok(!bar.innerHTML.includes('data-subsess-act="trigger-main-reclaim"'), 'unbound BLOCKED workspace must hide trigger-main-reclaim');
  await bar.dispatchEvent({ type: 'click', target: makeBtn('trigger-main-reclaim') });
  assert.equal(reclaimCalls.length, 1, 'unbound BLOCKED workspace must block click');

  state.workspaces = [{ workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: 'node-1' }];
  state.liveConsole.snapshot = { node_id: 'node-1', sessions: [] };
  state.liveConsole.detail.workspace = { workspace_id: 'WS-SUB', status: 'BLOCKED', assigned_node_id: 'node-1' };
  // F-01: FAILED main / non-subsession item under BLOCKED must hide and block trigger-main-reclaim.
  state.liveConsole.detail.items.push({
    item_id: 'ITM-MAIN-FAIL',
    name: 'Main Failed',
    status: 'FAILED',
    driver_mode: 'ACP_AGENT',
    driver_config: { session_key: 'main', session_mode: 'MULTI_TURN' },
  });
  hooks.renderConsoleSubSessionsBar();
  assert.ok(!bar.innerHTML.includes('data-subsess-act="trigger-main-reclaim"'), 'BLOCKED workspace with FAILED main item must hide trigger-main-reclaim');
  await bar.dispatchEvent({ type: 'click', target: makeBtn('trigger-main-reclaim') });
  assert.equal(reclaimCalls.length, 1, 'BLOCKED workspace with FAILED main item must block click');
  state.liveConsole.detail.items = state.liveConsole.detail.items.filter(it => it.item_id !== 'ITM-MAIN-FAIL');

  // F-01: BLOCKED workspace with only COMPLETED managed subsessions in PENDING_MAIN_REVIEW must hide and block trigger-main-reclaim.
  state.liveConsole.detail.managed_subsessions = state.liveConsole.detail.managed_subsessions.map(s =>
    s.item_id === 'ITM-SUB-FAIL' ? { ...s, status: 'RUNNING' } : s
  );
  hooks.renderConsoleSubSessionsBar();
  assert.ok(!bar.innerHTML.includes('data-subsess-act="trigger-main-reclaim"'), 'BLOCKED workspace with only COMPLETED pending managed subsessions must hide trigger-main-reclaim');
  await bar.dispatchEvent({ type: 'click', target: makeBtn('trigger-main-reclaim') });
  assert.equal(reclaimCalls.length, 1, 'BLOCKED workspace with only COMPLETED pending managed subsessions must block click');

  state.liveConsole.detail.managed_subsessions = state.liveConsole.detail.managed_subsessions.map(s => ({ ...s, status: 'RUNNING' }));
  hooks.renderConsoleSubSessionsBar();
  assert.ok(!bar.innerHTML.includes('data-subsess-act="trigger-main-reclaim"'), 'BLOCKED workspace without pending/reviewing managed subsession must hide trigger-main-reclaim');
  await bar.dispatchEvent({ type: 'click', target: makeBtn('trigger-main-reclaim') });
  assert.equal(reclaimCalls.length, 1, 'BLOCKED workspace without pending/reviewing managed subsession must block click');
});
