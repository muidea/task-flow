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

function createDeferred() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

function createOnlineUpdateHarness({ apiOverrides = {}, mockTimers = false } = {}) {
  const domById = new Map();
  const docListeners = new Map();
  const windowListeners = new Map();
  const toasts = [];
  const intervalCalls = [];
  const clearedIntervals = [];
  let nextTimerId = 100;
  let reloadCount = 0;

  function makeClassList(el) {
    return {
      add(...cls) {
        const set = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && set.add(c));
        el.className = Array.from(set).join(' ');
      },
      remove(...cls) {
        const rm = new Set(cls);
        el.className = (el.className || '').split(/\s+/).filter(c => c && !rm.has(c)).join(' ');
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
    const _listeners = {};
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      attributes: {},
      dataset: {},
      style: {},
      value: '',
      checked: false,
      disabled: false,
      options: [],
      children: [],
      _listeners,
      _innerHTML: '',
      _textContent: '',
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
      },
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
      appendChild(child) {
        this.children.push(child);
        return child;
      },
      remove() {},
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
      },
      addEventListener(type, fn) {
        if (!_listeners[type]) _listeners[type] = [];
        _listeners[type].push(fn);
      },
      async trigger(type, evt = {}) {
        const fns = _listeners[type] || [];
        for (const fn of fns) {
          await fn({ target: el, preventDefault() {}, stopPropagation() {}, ...evt });
        }
      },
      dispatchEvent(evt) {
        const fns = _listeners[evt?.type] || [];
        for (const fn of fns) {
          fn(evt);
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
    };
    el.classList = makeClassList(el);
    return el;
  }

  const tagWithIdRe = /<([a-zA-Z0-9-]+)([^>]*\bid="([a-zA-Z0-9_-]+)"[^>]*)>/g;
  let im;
  while ((im = tagWithIdRe.exec(indexHtmlRaw)) !== null) {
    const [, tName, attrs, idVal] = im;
    const el = createEl(tName, idVal);
    const clsMatch = /\bclass="([^"]*)"/.exec(attrs);
    if (clsMatch) el.className = clsMatch[1];
    const valMatch = /\bvalue="([^"]*)"/.exec(attrs);
    if (valMatch) el.value = valMatch[1];
    if (/\bdisabled\b/.test(attrs)) el.disabled = true;
    domById.set(idVal, el);
  }
  const confirmCloseBtns = [createEl('button', ''), createEl('button', '')];

  const selectBlockRe = /<select[^>]*\bid="([a-zA-Z0-9_-]+)"[^>]*>([\s\S]*?)<\/select>/g;
  let sm;
  while ((sm = selectBlockRe.exec(indexHtmlRaw)) !== null) {
    const [, selId, body] = sm;
    const el = domById.get(selId);
    if (!el) continue;
    const optSel =
      /<option[^>]*\bvalue="([^"]*)"[^>]*\bselected\b/.exec(body) ||
      /<option[^>]*\bselected\b[^>]*\bvalue="([^"]*)"/.exec(body) ||
      /<option[^>]*\bvalue="([^"]*)"/.exec(body);
    if (optSel) el.value = optSel[1];
  }

  const toastBox = domById.get('toast-box') || createEl('div', 'toast-box');
  toastBox.appendChild = child => {
    toasts.push(child.textContent);
    toastBox.children.push(child);
    return child;
  };
  domById.set('toast-box', toastBox);

  class MockApi {
    async getOverview() {
      return { status_breakdown: {}, total_workspaces: 0, online_nodes: 0, total_nodes: 0 };
    }
    async getNodes() {
      return [];
    }
    async getWorkspaces() {
      return [];
    }
    async getMigrations() {
      return [];
    }
    async getUpdateStatus() {
      return null;
    }
    async getClusterAgentProfiles() {
      return { profiles: [] };
    }
    async getResources() {
      return [];
    }
    async getCredentials() {
      return [];
    }
    async listGovernanceProfiles() {
      return [];
    }
    async getDrafts() {
      return [];
    }
    async getHealthz() {
      return { ok: true };
    }
    async checkUpdates() {
      return { version: '0.2.0-rc.72' };
    }
    async triggerControlUpdate() {
      return { job_id: 'UPD-CTRL-1', to_version: '0.2.0-rc.72' };
    }
    async triggerNodeUpdate(nodeId) {
      return { job_id: `UPD-${nodeId}` };
    }
    async triggerBatchNodeUpdate() {
      return { triggered: [], skipped: [], rollout: null };
    }
    async cancelUpdateJob(jobId) {
      return { job_id: jobId, restored_admin_status: 'ONLINE' };
    }
    async cancelUpdateRollout(rolloutId) {
      return { rollout_id: rolloutId };
    }
    async retryFailedRollout() {
      return { triggered: [] };
    }
  }
  for (const [k, fn] of Object.entries(apiOverrides)) {
    MockApi.prototype[k] = fn;
  }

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
    Blob: class MockBlob {
      constructor(parts = [], opts = {}) {
        this.parts = parts;
        this.type = opts.type || '';
      }
    },
    URL: {
      createObjectURL: () => 'blob:mock/1',
      revokeObjectURL: () => {},
    },
    navigator: { clipboard: { writeText: async () => {} } },
    localStorage: {
      _m: {},
      getItem(k) {
        return Object.prototype.hasOwnProperty.call(this._m, k) ? this._m[k] : null;
      },
      setItem(k, v) {
        this._m[k] = String(v);
      },
      removeItem(k) {
        delete this._m[k];
      },
    },
    setTimeout: () => ++nextTimerId,
    clearTimeout: () => {},
    setInterval: mockTimers
      ? (fn, ms) => {
          const id = ++nextTimerId;
          intervalCalls.push({ id, fn, ms });
          return id;
        }
      : () => ++nextTimerId,
    clearInterval: mockTimers
      ? id => {
          clearedIntervals.push(id);
        }
      : () => {},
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
      querySelectorAll: sel => (sel === '#confirm-modal [data-close-modal="confirm-modal"]' ? confirmCloseBtns : []),
      addEventListener(type, fn) {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
    },
    window: null,
    Event: class Event {
      constructor(t) {
        this.type = t;
      }
    },
    TaskFlowApiClient: MockApi,
  };
  sandbox.window = sandbox;
  sandbox.location = {
    hash: '',
    origin: 'http://192.168.11.186:19080',
    reload() {
      reloadCount += 1;
    },
  };
  sandbox.history = { replaceState() {}, pushState() {} };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = (type, fn) => {
    if (!windowListeners.has(type)) windowListeners.set(type, []);
    windowListeners.get(type).push(fn);
  };

  vm.createContext(sandbox);
  const draftsSource = draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule');
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });

  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__v211Hooks = { api, state, render, renderOverview, renderTopology, renderUpdateDrawer, openUpdateDrawer, closeUpdateDrawer, openConfirm, closeModal, withUpdateFlightLock, startControlReconnectWatcher, reconcileControlUpgradeWatcher, renderControlReconnectBanner, refreshUpdateStatusFast, syncUpdateFastPolling, hasActiveUpdateWork };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  async function dispatchAction(action, id = '') {
    const btn = createEl('button', '');
    btn.dataset.action = action;
    if (id !== '') btn.dataset.id = id;
    btn.closest = sel => (sel === '[data-action]' ? btn : null);
    const evt = {
      target: btn,
      preventDefault() {},
      stopPropagation() {},
    };
    const handlers = docListeners.get('click') || [];
    for (const h of handlers) {
      await h(evt);
    }
  }

  return {
    hooks: sandbox.__v211Hooks,
    domById,
    confirmCloseBtns,
    toasts,
    intervalCalls,
    clearedIntervals,
    dispatchAction,
    docListeners,
    getReloadCount: () => reloadCount,
  };
}

test('TaskFlowApiClient serializes v2.11 healthz, cancel job, and rollout endpoints & HTML stays CSP-safe', async () => {
  const fetchCalls = [];
  let hangNext = false;
  const sandbox = {
    URLSearchParams,
    JSON,
    encodeURIComponent,
    AbortController,
    setTimeout,
    clearTimeout,
    fetch: async (url, init) => {
      fetchCalls.push({ url, init });
      if (hangNext) {
        return new Promise((_res, rej) => {
          init?.signal?.addEventListener('abort', () => rej(new Error('Request aborted')));
        });
      }
      return {
        ok: true,
        status: 200,
        json: async () => ({ ok: true }),
      };
    },
  };
  vm.createContext(sandbox);
  vm.runInContext(
    `${apiCodeRaw.replace(/\bexport\s+class\s+/, 'class ')}\n;globalThis.TaskFlowApiClient = TaskFlowApiClient;`,
    sandbox,
    { filename: 'api.js' }
  );
  const client = new sandbox.TaskFlowApiClient('http://127.0.0.1:19080/api/v1');
  await client.getHealthz();
  await client.cancelUpdateJob('UPD-123', { reason: 'manual' });
  await client.getUpdateRollouts(15);
  await client.getUpdateRollout('RLT-77');
  await client.cancelUpdateRollout('RLT-77');
  await client.retryFailedRollout('RLT-77');

  assert.equal(fetchCalls[0].url, 'http://127.0.0.1:19080/healthz');
  assert.equal(fetchCalls[0].init.method, 'GET');
  assert.equal(fetchCalls[0].init.cache, 'no-store');
  assert.ok(fetchCalls[0].init.signal, 'getHealthz must attach AbortController signal');

  hangNext = true;
  await assert.rejects(() => client.getHealthz(10), /aborted/i);
  assert.equal(fetchCalls[1].url, 'http://127.0.0.1:19080/api/v1/updates/jobs/UPD-123/cancel');
  assert.equal(fetchCalls[1].init.method, 'POST');
  assert.equal(fetchCalls[1].init.body, JSON.stringify({ reason: 'manual' }));
  assert.equal(fetchCalls[2].url, 'http://127.0.0.1:19080/api/v1/updates/rollouts?limit=15');
  assert.equal(fetchCalls[3].url, 'http://127.0.0.1:19080/api/v1/updates/rollouts/RLT-77');
  assert.equal(fetchCalls[4].url, 'http://127.0.0.1:19080/api/v1/updates/rollouts/RLT-77/cancel');
  assert.equal(fetchCalls[4].init.method, 'POST');
  assert.equal(fetchCalls[5].url, 'http://127.0.0.1:19080/api/v1/updates/rollouts/RLT-77/retry-failed');
  assert.equal(fetchCalls[5].init.method, 'POST');

  assert.match(indexHtmlRaw, /id="control-reconnect-banner"/);
  assert.match(indexHtmlRaw, /id="update-drawer-panel"[^>]*max-w-3xl/);
  assert.match(indexHtmlRaw, /id="sidebar-console-version"/);
  assert.match(indexHtmlRaw, /id="header-version-badge"/);
  assert.match(indexHtmlRaw, /集群版本与升级中心/);
  assert.doesNotMatch(indexHtmlRaw, /id="cluster-update-strip"/);
  assert.doesNotMatch(indexHtmlRaw, /id="overview-update-banner"/);
  const inlineHandlerRe = /\son(click|change|input|submit|keydown|keyup|mouseover|mouseout|focus|blur|load|error)=/i;
  assert.doesNotMatch(indexHtmlRaw, inlineHandlerRe);
  assert.doesNotMatch(appCodeRaw, inlineHandlerRe);
  assert.doesNotMatch(apiCodeRaw, inlineHandlerRe);
});

test('version badges and drawer trust authoritative control_update_available and consolidate upgrade entry to top-left badge', async () => {
  const { hooks, domById } = createOnlineUpdateHarness();
  hooks.state.overview = { status_breakdown: {} };
  hooks.state.nodes = [];
  hooks.state.allWorkspaces = [];

  // Case 1: control_version is higher than latest_release (rc.72 > rc.71) -> authoritative false prevents false update badge
  hooks.state.activeTab = 'overview';
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.72',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'SYSTEMD',
    control_update_available: false,
    control_active_migrations: 0,
    latest_release: { version: '0.2.0-rc.71', tag: 'v0.2.0-rc.71' },
    nodes: [],
    recent_jobs: [],
  };
  hooks.render();
  assert.equal(domById.get('sidebar-console-version').textContent, 'v0.2.0-rc.72 ⓘ');
  assert.equal(domById.get('header-version-badge').textContent, 'v0.2.0-rc.72');
  assert.equal(domById.get('overview-update-banner'), undefined);
  assert.equal(domById.get('cluster-update-strip'), undefined);
  hooks.renderUpdateDrawer();
  assert.match(domById.get('update-drawer-body').innerHTML, /<button data-action="upgrade-control" type="button" disabled[^>]*>\s*控制面已最新/);

  // Case 2: v-prefix differs ("v0.2.0-rc.71" vs "0.2.0-rc.71") with control_update_available: false -> still no false positive
  hooks.state.updateStatus = {
    ...hooks.state.updateStatus,
    control_version: 'v0.2.0-rc.71',
    control_update_available: false,
  };
  hooks.render();
  assert.equal(domById.get('sidebar-console-version').textContent, 'v0.2.0-rc.71 ⓘ');

  // Case 3: control_update_available: true -> advertises update on top-left badge and enables Control upgrade CTA in drawer
  hooks.state.updateStatus = {
    ...hooks.state.updateStatus,
    control_version: '0.2.0-rc.70',
    control_update_available: true,
    latest_release: { version: '0.2.0-rc.71', tag: 'v0.2.0-rc.71' },
  };
  hooks.render();
  assert.equal(domById.get('sidebar-console-version').textContent, 'v0.2.0-rc.70 · 有更新 ⓘ');
  assert.equal(domById.get('header-version-badge').textContent, 'v0.2.0-rc.70 · 有更新');
  hooks.renderUpdateDrawer();
  assert.match(domById.get('update-drawer-body').innerHTML, /<button data-action="upgrade-control" type="button"[^>]*>\s*升级控制面 -> v0\.2\.0-rc\.71/);

  // Case 4: control_update_available: false with outdated node -> top-left badge still alerts with node count
  hooks.state.nodes = [
    {
      node_id: 'n-out',
      name: 'Outdated Node',
      endpoint: 'tunnel://n-out',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      used_slots: 0,
      max_slots: 4,
      cpu_usage_pct: 5.0,
      mem_usage_pct: 20.0,
      disk_used_mb: 100,
      disk_total_mb: 1000,
      host_info: { agent_version: '0.2.0-rc.70', supports_idle_inplace_upgrade: true },
    },
  ];
  hooks.state.updateStatus = {
    ...hooks.state.updateStatus,
    control_version: '0.2.0-rc.71',
    control_update_available: false,
    nodes: [
      {
        node_id: 'n-out',
        name: 'Outdated Node',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.70',
        update_available: true,
        can_upgrade: true,
        active_job: { job_id: 'UPD-ACT-1', status: 'DOWNLOADING', progress_pct: 50 },
      },
    ],
  };
  hooks.state.activeTab = 'overview';
  hooks.render();
  const runtimeHtml = domById.get('overview-runtime-strip').innerHTML;
  assert.doesNotMatch(runtimeHtml, /data-action="open-update-drawer"/);
  assert.doesNotMatch(runtimeHtml, /版本与升级/);
  assert.equal(domById.get('sidebar-console-version').textContent, 'v0.2.0-rc.71 · 有更新 ⓘ');
  assert.equal(domById.get('header-version-badge').textContent, 'v0.2.0-rc.71 · 有更新');
  assert.match(domById.get('sidebar-console-version').title, /1 台计算节点可升级/);
  assert.match(domById.get('header-version-badge').title, /1 台计算节点可升级/);

  // Topology cards render read-only version only with zero upgrade controls/badges
  hooks.renderTopology();
  const gridHtml = domById.get('nodes-grid').innerHTML;
  assert.match(gridHtml, /v0\.2\.0-rc\.70/);
  assert.doesNotMatch(gridHtml, /-> v0\.2\.0-rc\.71/);
  assert.doesNotMatch(gridHtml, /版本维护/);
  assert.doesNotMatch(gridHtml, /data-action="upgrade-node"/);
  assert.doesNotMatch(gridHtml, /data-action="cancel-update-job"/);
  assert.doesNotMatch(gridHtml, /data-action="drain-node"/);
  assert.doesNotMatch(gridHtml, /data-action="open-update-drawer"/);
  assert.doesNotMatch(gridHtml, /支持原地升级|需排空升级/);

  // Both top-left version badges open the Update Center drawer
  hooks.closeUpdateDrawer();
  assert.equal(hooks.state.updateDrawerOpen, false);
  await domById.get('sidebar-console-version').trigger('click');
  assert.equal(hooks.state.updateDrawerOpen, true);
  hooks.closeUpdateDrawer();
  assert.equal(hooks.state.updateDrawerOpen, false);
  await domById.get('header-version-badge').trigger('click');
  assert.equal(hooks.state.updateDrawerOpen, true);
});

test('renderUpdateDrawer fixes agent/status filters and renders per-platform SHA256 digests', () => {
  const { hooks, domById } = createOnlineUpdateHarness();
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.70',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'SYSTEMD',
    control_update_available: true,
    control_active_migrations: 0,
    github_repo: 'muidea/task-flow',
    min_compatible_control_satisfied: true,
    latest_release: {
      version: '0.2.0-rc.72',
      tag: 'v0.2.0-rc.72',
      notes_summary: 'v2.11 update resilience',
      min_compatible_control_version: '0.2.0-rc.70',
      artifacts: {
        'linux-x86_64': {
          control: { filename: 'taskflow-control-linux-x86_64.tar.gz', sha256: 'aaaa1111sha', size_bytes: 2048 },
          agent: { filename: 'taskflow-agent-linux-x86_64.tar.gz', sha256: 'bbbb2222sha', size_bytes: 1024 },
        },
        'windows-x86_64': {
          control: { filename: 'taskflow-control-windows-x86_64.zip', sha256: 'cccc3333sha', size_bytes: 4096 },
          agent: { filename: 'taskflow-agent-windows-x86_64.zip', sha256: 'dddd4444sha', size_bytes: 3072 },
        },
      },
    },
    nodes: [],
    recent_jobs: [
      { job_id: 'JOB-CTRL-OK', role: 'CONTROL', target_id: 'control', status: 'SUCCEEDED', from_version: '0.2.0-rc.69', to_version: '0.2.0-rc.70', platform: 'linux-x86_64', hosting_mode: 'SYSTEMD', started_at: '2026-12-16T01:00:00Z' },
      { job_id: 'JOB-AGT-DL', role: 'AGENT', target_id: 'n-1', status: 'DOWNLOADING', progress_pct: 40, downloaded_bytes: 400, total_bytes: 1000, from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'linux-x86_64', hosting_mode: 'SYSTEMD', started_at: '2026-12-16T02:00:00Z' },
      { job_id: 'JOB-AGT-STG', role: 'AGENT', target_id: 'n-2', status: 'STAGING', progress_pct: 75, from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'windows-x86_64', hosting_mode: 'WIN_SERVICE', started_at: '2026-12-16T02:05:00Z' },
      { job_id: 'JOB-AGT-RB', role: 'AGENT', target_id: 'n-3', status: 'ROLLED_BACK', from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'linux-x86_64', hosting_mode: 'SYSTEMD', started_at: '2026-12-16T01:10:00Z', error_detail: 'healthz rollback' },
      { job_id: 'JOB-AGT-CAN', role: 'AGENT', target_id: 'n-4', status: 'CANCELLED', from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'windows-x86_64', hosting_mode: 'WIN_SERVICE', started_at: '2026-12-16T01:15:00Z' },
      { job_id: 'JOB-AGT-FAIL', role: 'AGENT', target_id: 'n-5', status: 'FAILED', from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'linux-x86_64', hosting_mode: 'SYSTEMD', started_at: '2026-12-16T01:20:00Z', error_detail: 'timeout' },
    ],
  };

  hooks.renderUpdateDrawer();
  const fullHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(fullHtml, /<option value="agent"/);
  assert.match(fullHtml, /<option value="ROLLED_BACK"/);
  assert.match(fullHtml, /<option value="CANCELLED"/);
  assert.match(fullHtml, /linux-x86_64 Control.*SHA256: aaaa1111sha/);
  assert.match(fullHtml, /linux-x86_64 Agent.*SHA256: bbbb2222sha/);
  assert.match(fullHtml, /windows-x86_64 Control.*SHA256: cccc3333sha/);
  assert.match(fullHtml, /windows-x86_64 Agent.*SHA256: dddd4444sha/);

  // Role filter: "agent" must match role === "AGENT"
  hooks.state.updateRoleFilter = 'agent';
  hooks.state.updateStatusFilter = 'all';
  hooks.renderUpdateDrawer();
  let bodyHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(bodyHtml, /升级记录 \(5\/6\)/);
  assert.doesNotMatch(bodyHtml, /JOB-CTRL-OK/);
  assert.match(bodyHtml, /JOB-AGT-DL/);

  // Status filter: RUNNING matches DOWNLOADING & STAGING, excludes CANCELLED / ROLLED_BACK / FAILED / SUCCEEDED
  hooks.state.updateRoleFilter = 'all';
  hooks.state.updateStatusFilter = 'RUNNING';
  hooks.renderUpdateDrawer();
  bodyHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(bodyHtml, /升级记录 \(2\/6\)/);
  assert.match(bodyHtml, /JOB-AGT-DL/);
  assert.match(bodyHtml, /JOB-AGT-STG/);
  assert.doesNotMatch(bodyHtml, /JOB-AGT-CAN/);
  assert.doesNotMatch(bodyHtml, /JOB-AGT-RB/);
  assert.doesNotMatch(bodyHtml, /JOB-AGT-FAIL/);

  // Status filter: ROLLED_BACK & CANCELLED
  hooks.state.updateStatusFilter = 'ROLLED_BACK';
  hooks.renderUpdateDrawer();
  bodyHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(bodyHtml, /升级记录 \(1\/6\)/);
  assert.match(bodyHtml, /JOB-AGT-RB/);

  hooks.state.updateStatusFilter = 'CANCELLED';
  hooks.renderUpdateDrawer();
  bodyHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(bodyHtml, /升级记录 \(1\/6\)/);
  assert.match(bodyHtml, /JOB-AGT-CAN/);
});

test('#confirm-modal _confirmBusy lock blocks duplicate submission, closeModal while pending, and resets on error', async () => {
  const { hooks, domById } = createOnlineUpdateHarness();
  const okBtn = domById.get('confirm-modal-ok');
  const modal = domById.get('confirm-modal');

  const d1 = createDeferred();
  let callCount = 0;
  hooks.openConfirm({
    title: '确认升级',
    confirmText: '开始升级',
    onConfirm: async () => {
      callCount += 1;
      await d1.promise;
    },
  });
  assert.ok(!modal.classList.contains('hidden'));

  const firstClick = okBtn.trigger('click');
  assert.equal(hooks.state._confirmBusy, true);
  assert.equal(okBtn.disabled, true);
  assert.equal(okBtn.textContent, '处理中...');

  // Attempt duplicate click & attempt closing modal while busy
  await okBtn.trigger('click');
  hooks.closeModal('confirm-modal');
  assert.equal(callCount, 1);
  assert.ok(!modal.classList.contains('hidden'));

  d1.resolve();
  await firstClick;
  assert.equal(hooks.state._confirmBusy, false);
  assert.ok(modal.classList.contains('hidden'));
  assert.equal(okBtn.disabled, false);

  // Error recovery: rejection must still clear _confirmBusy and close modal
  const d2 = createDeferred();
  hooks.openConfirm({
    title: '再次确认',
    confirmText: '执行',
    onConfirm: () => d2.promise,
  });
  const secondClick = okBtn.trigger('click');
  assert.equal(hooks.state._confirmBusy, true);
  d2.reject(new Error('boom'));
  await assert.rejects(() => secondClick, /boom/);
  assert.equal(hooks.state._confirmBusy, false);
  assert.equal(okBtn.disabled, false);
  assert.ok(modal.classList.contains('hidden'));
});

test('client single-flight locks prevent concurrent duplicate upgrade dispatches and release cleanly on error', async () => {
  let nodeCalls = 0;
  let batchCalls = 0;
  let ctrlCalls = 0;
  const nodeDeferred = createDeferred();
  const batchDeferred = createDeferred();
  const ctrlDeferred = createDeferred();
  const { hooks, domById, dispatchAction } = createOnlineUpdateHarness({
    apiOverrides: {
      triggerNodeUpdate: async () => {
        nodeCalls += 1;
        if (nodeCalls === 1) return nodeDeferred.promise;
        throw new Error('node dispatch failed');
      },
      triggerBatchNodeUpdate: async payload => {
        batchCalls += 1;
        return { ...(await batchDeferred.promise), _payload: payload };
      },
      triggerControlUpdate: async () => {
        ctrlCalls += 1;
        return ctrlDeferred.promise;
      },
    },
  });

  hooks.state.activeTab = 'topology';
  hooks.state.updateDrawerOpen = true;
  hooks.state.nodes = [
    {
      node_id: 'n-1',
      name: 'Node 1',
      endpoint: 'tunnel://n-1',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      used_slots: 0,
      max_slots: 4,
      cpu_usage_pct: 5.0,
      mem_usage_pct: 20.0,
      disk_used_mb: 100,
      disk_total_mb: 1000,
      host_info: { supports_idle_inplace_upgrade: true },
    },
  ];
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.70',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'SYSTEMD',
    control_update_available: true,
    control_active_migrations: 0,
    latest_release: { version: '0.2.0-rc.72', tag: 'v0.2.0-rc.72' },
    nodes: [
      {
        node_id: 'n-1',
        name: 'Node 1',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.70',
        update_available: true,
        can_upgrade: true,
        supports_upgrade_prestage: true,
      },
    ],
    recent_jobs: [],
  };

  // Single-node lock prevents duplicate click & shows in-flight disabled button
  const p1 = dispatchAction('upgrade-node', 'n-1');
  const p2 = dispatchAction('upgrade-node', 'n-1');
  assert.equal(nodeCalls, 1);
  assert.equal(hooks.state._updateActionInFlight['node:n-1'], true);
  assert.doesNotMatch(domById.get('nodes-grid').innerHTML, /data-action="upgrade-node"/);
  assert.match(domById.get('update-drawer-body').innerHTML, /<button data-action="upgrade-node" data-id="n-1" type="button" disabled[^>]*>下发中\.\.\.<\/button>/);
  nodeDeferred.resolve({ job_id: 'UPD-N1-1' });
  await Promise.all([p1, p2]);
  assert.equal(hooks.state._updateActionInFlight['node:n-1'], undefined);

  // Rejection in lock still releases key so a retry is possible
  await dispatchAction('upgrade-node', 'n-1');
  assert.equal(nodeCalls, 2);
  assert.equal(hooks.state._updateActionInFlight['node:n-1'], undefined);

  // Batch lock prevents duplicate concurrent batch apply and reflects in strip & drawer
  const b1 = dispatchAction('upgrade-idle-nodes');
  const b2 = dispatchAction('upgrade-idle-nodes');
  assert.equal(batchCalls, 1);
  assert.equal(hooks.state._updateActionInFlight.batch, true);
  assert.match(domById.get('update-drawer-body').innerHTML, /发布创建中\.\.\./);
  batchDeferred.resolve({ triggered: ['UPD-N1-2'], skipped: [], rollout: { rollout_id: 'RLT-2' } });
  await Promise.all([b1, b2]);
  assert.equal(hooks.state._updateActionInFlight.batch, undefined);

  // Control lock via withUpdateFlightLock disables upgrade-control button while pending
  const c1 = hooks.withUpdateFlightLock('control', () => hooks.api.triggerControlUpdate());
  const c2 = hooks.withUpdateFlightLock('control', () => hooks.api.triggerControlUpdate());
  assert.equal(ctrlCalls, 1);
  assert.equal(hooks.state._updateActionInFlight.control, true);
  assert.match(domById.get('update-drawer-body').innerHTML, /<button data-action="upgrade-control" type="button" disabled[^>]*>\s*升级启动中\.\.\./);
  ctrlDeferred.resolve({ job_id: 'UPD-CTRL-2' });
  await Promise.all([c1, c2]);
  assert.equal(hooks.state._updateActionInFlight.control, undefined);
});

test('renderUpdateDrawer rollout center actions, cancel job, retry-failed, reconnect watcher & polling lifecycle', async () => {
  const calls = { batchPayload: null, cancelledJob: null, cancelledRollout: null, retriedRollout: null, healthzFail: true };
  let returnedUpdateStatus = null;
  const { hooks, domById, dispatchAction, intervalCalls, clearedIntervals, getReloadCount } = createOnlineUpdateHarness({
    mockTimers: true,
    apiOverrides: {
      triggerBatchNodeUpdate: async p => {
        calls.batchPayload = p;
        return { triggered: ['UPD-1'], skipped: [], rollout: { rollout_id: 'RLT-NEW' } };
      },
      cancelUpdateJob: async id => {
        calls.cancelledJob = id;
        return { job_id: id, restored_admin_status: 'ONLINE' };
      },
      cancelUpdateRollout: async id => {
        calls.cancelledRollout = id;
        return { rollout_id: id };
      },
      retryFailedRollout: async id => {
        calls.retriedRollout = id;
        return { triggered: ['UPD-RETRY-1'] };
      },
      getHealthz: async () => {
        if (calls.healthzFail) throw new Error('connection refused');
        return { ok: true };
      },
      getUpdateStatus: async () => returnedUpdateStatus,
    },
  });

  // 1. Active rollout + cancel rollout + cancel job in drawer
  hooks.state.updateBatchStrategy = 'PARALLEL';
  hooks.state.updateBatchConcurrency = 5;
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.70',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'SYSTEMD',
    control_update_available: false,
    control_active_migrations: 0,
    latest_release: { version: '0.2.0-rc.72', tag: 'v0.2.0-rc.72' },
    active_rollout: {
      rollout_id: 'RLT-RUN-1',
      status: 'ROLLING',
      target_version: '0.2.0-rc.72',
      strategy: 'CANARY_THEN_PARALLEL',
      max_concurrency: 2,
      total_nodes: 3,
      succeeded_nodes: 1,
      in_progress_nodes: 1,
      failed_nodes: 0,
      skipped_nodes: 0,
    },
    nodes: [
      {
        node_id: 'n-1',
        name: 'Linux Worker',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.70',
        update_available: true,
        can_upgrade: false,
        supports_upgrade_prestage: true,
        active_job: { job_id: 'UPD-1', status: 'STAGING', progress_pct: 60, downloaded_bytes: 600, total_bytes: 1000 },
      },
      {
        node_id: 'n-2',
        name: 'Legacy Win',
        platform: 'windows-x86_64',
        current_version: '0.2.0-rc.68',
        update_available: true,
        can_upgrade: true,
        supports_upgrade_prestage: false,
        last_terminal_job: { job_id: 'UPD-0', status: 'FAILED', error_detail: 'checksum mismatch' },
      },
    ],
    recent_jobs: [
      { job_id: 'UPD-1', role: 'AGENT', target_id: 'n-1', status: 'STAGING', rollout_id: 'RLT-RUN-1', from_version: '0.2.0-rc.70', to_version: '0.2.0-rc.72', platform: 'linux-x86_64', hosting_mode: 'SYSTEMD', started_at: '2026-12-16T03:00:00Z' },
    ],
  };

  hooks.openUpdateDrawer();
  let drawerHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(drawerHtml, /RLT-RUN-1/);
  assert.match(drawerHtml, /滚动切换中/);
  assert.match(drawerHtml, /总计 3 · 成功 <strong[^>]*>1<\/strong> · 进行中 <strong[^>]*>1<\/strong>/);
  assert.match(drawerHtml, /data-action="cancel-rollout" data-id="RLT-RUN-1"/);
  assert.match(drawerHtml, /data-action="cancel-update-job" data-id="UPD-1"/);
  assert.match(drawerHtml, /支持后台预分发/);
  assert.match(drawerHtml, /直接切换/);
  assert.match(drawerHtml, /重试升级/);
  assert.ok(intervalCalls.length >= 1, 'fast polling should start while drawer/rollout is active');

  await dispatchAction('cancel-update-job', 'UPD-1');
  assert.equal(calls.cancelledJob, 'UPD-1');
  await dispatchAction('cancel-rollout', 'RLT-RUN-1');
  assert.equal(calls.cancelledRollout, 'RLT-RUN-1');

  // 2. Terminal failed rollout renders retry-failed CTA and executes retry + custom batch strategy
  hooks.state.updateStatus = {
    ...hooks.state.updateStatus,
    active_rollout: null,
    recent_rollouts: [
      {
        rollout_id: 'RLT-FAIL-9',
        status: 'PARTIAL_FAILED',
        target_version: '0.2.0-rc.72',
        strategy: 'PARALLEL',
        max_concurrency: 5,
        total_nodes: 2,
        succeeded_nodes: 1,
        in_progress_nodes: 0,
        failed_nodes: 1,
        skipped_nodes: 0,
        error_detail: 'canary aborted',
      },
    ],
  };
  hooks.renderUpdateDrawer();
  drawerHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(drawerHtml, /data-action="retry-rollout" data-id="RLT-FAIL-9"/);
  assert.match(drawerHtml, /重试失败节点/);

  await dispatchAction('retry-rollout', 'RLT-FAIL-9');
  assert.equal(calls.retriedRollout, 'RLT-FAIL-9');
  await dispatchAction('upgrade-idle-nodes');
  assert.deepEqual(
    { ...calls.batchPayload },
    { target_version: '0.2.0-rc.72', allow_prerelease: true, strategy: 'PARALLEL', max_concurrency: 5 }
  );

  // 3. Control reconnect watcher lifecycle: waiting_restart -> reconnecting -> upgraded_ready -> reload -> dismiss
  hooks.closeUpdateDrawer();
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.70',
    latest_release: { version: '0.2.0-rc.72' },
    nodes: [],
    recent_jobs: [],
  };
  hooks.syncUpdateFastPolling();
  const clearedBeforeWatcher = clearedIntervals.length;
  assert.ok(clearedBeforeWatcher >= 1, 'fast polling should stop when drawer closes and no active work remains');

  const bannerEl = domById.get('control-reconnect-banner');
  hooks.startControlReconnectWatcher('v0.2.0-rc.72', 'UPD-CTRL-72');
  assert.equal(hooks.state.controlUpgradeWatcher.phase, 'waiting_restart');
  assert.ok(!bannerEl.classList.contains('hidden'));
  assert.match(bannerEl.innerHTML, /已提交控制面升级至 v0\.2\.0-rc\.72/);

  // Control goes down -> phase transitions to reconnecting
  await hooks.refreshUpdateStatusFast();
  assert.equal(hooks.state.controlUpgradeWatcher.phase, 'reconnecting');
  assert.match(bannerEl.innerHTML, /Control 服务连接中断，正在等待新版本 v0\.2\.0-rc\.72 重启上线/);

  // Control restarts with old version and no active job -> rollback_or_failed
  calls.healthzFail = false;
  returnedUpdateStatus = {
    control_version: '0.2.0-rc.70',
    control_active_job: null,
    latest_release: { version: '0.2.0-rc.72' },
    nodes: [],
    recent_jobs: [],
  };
  await hooks.refreshUpdateStatusFast();
  assert.equal(hooks.state.controlUpgradeWatcher.phase, 'rollback_or_failed');
  assert.match(bannerEl.innerHTML, /升级未生效/);

  // Control restarts on target version -> upgraded_ready + reload button
  hooks.state.controlUpgradeWatcher.phase = 'reconnecting';
  returnedUpdateStatus = {
    control_version: '0.2.0-rc.72',
    control_active_job: null,
    latest_release: { version: '0.2.0-rc.72' },
    nodes: [],
    recent_jobs: [],
  };
  await hooks.refreshUpdateStatusFast();
  assert.equal(hooks.state.controlUpgradeWatcher.phase, 'upgraded_ready');
  assert.match(bannerEl.innerHTML, /控制面已升级/);
  assert.match(bannerEl.innerHTML, /data-action="reload-console-page"/);
  assert.match(bannerEl.innerHTML, /重新加载控制台/);

  await dispatchAction('reload-console-page');
  assert.equal(getReloadCount(), 1);

  await dispatchAction('dismiss-reconnect-banner');
  assert.equal(hooks.state.controlUpgradeWatcher, null);
  assert.ok(bannerEl.classList.contains('hidden'));
});

test('v2.11 UI hardening: TUNNEL_OFFLINE drawer parity, shared batch lock, check recovery, prerelease sync, seq guard & confirm busy UI', async () => {
  const retryDef = createDeferred();
  const slowStatus = createDeferred();
  const fastStatus = createDeferred();
  let useDeferredStatus = false;
  let statusCallIdx = 0;
  let batchAttemptedWhileRetrying = 0;

  const { hooks, domById, confirmCloseBtns, toasts, clearedIntervals, dispatchAction, docListeners } = createOnlineUpdateHarness({
    mockTimers: true,
    apiOverrides: {
      checkUpdates: async () => {
        throw new Error('github 403 rate limit');
      },
      retryFailedRollout: async () => retryDef.promise,
      triggerBatchNodeUpdate: async () => {
        batchAttemptedWhileRetrying += 1;
        return { triggered: [], skipped: [], rollout: null };
      },
      getUpdateStatus: async () => {
        if (!useDeferredStatus) return null;
        statusCallIdx += 1;
        if (statusCallIdx === 1) return slowStatus.promise;
        if (statusCallIdx === 2) return fastStatus.promise;
        return null;
      },
    },
  });

  // 1. #confirm-modal disables checkbox and close buttons while _confirmBusy is true
  const chk = domById.get('confirm-modal-check');
  const okBtn = domById.get('confirm-modal-ok');
  const busyDef = createDeferred();
  hooks.openConfirm({
    title: '锁定测试',
    requireCheckboxLabel: '确认风险',
    onConfirm: () => busyDef.promise,
  });
  chk.checked = true;
  await chk.onchange();
  assert.equal(okBtn.disabled, false);
  const busyClick = okBtn.trigger('click');
  assert.equal(chk.disabled, true);
  assert.ok(confirmCloseBtns.every(b => b.disabled === true));
  busyDef.resolve();
  await busyClick;
  assert.equal(chk.disabled, false);
  assert.ok(confirmCloseBtns.every(b => b.disabled === false));

  // 2. TUNNEL_OFFLINE drawer parity + retry-rollout visible on skipped_nodes>0 + shared batch lock + scrollTop preservation
  hooks.state.nodes = [
    { node_id: 'n-off', name: 'Offline Node', endpoint: 'tunnel://n-off', tunnel_connected: false, admin_status: 'ONLINE', health_status: 'HEALTHY', host_info: {} },
    { node_id: 'n-on', name: 'Online Node', endpoint: 'tunnel://n-on', tunnel_connected: true, admin_status: 'ONLINE', health_status: 'HEALTHY', host_info: {} },
  ];
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.71',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'SYSTEMD',
    latest_release: null,
    last_checked_at: null,
    active_rollout: null,
    recent_rollouts: [
      {
        rollout_id: 'RLT-SKIP-1',
        status: 'SUCCEEDED',
        target_version: '0.2.0-rc.72',
        strategy: 'PARALLEL',
        max_concurrency: 2,
        total_nodes: 2,
        succeeded_nodes: 1,
        in_progress_nodes: 0,
        failed_nodes: 0,
        skipped_nodes: 1,
      },
    ],
    nodes: [
      { node_id: 'n-off', name: 'Offline Node', platform: 'linux-x86_64', current_version: '', update_available: true, can_upgrade: true, supports_upgrade_prestage: true },
      { node_id: 'n-on', name: 'Online Node', platform: 'linux-x86_64', current_version: '0.2.0-rc.70', update_available: true, can_upgrade: true, supports_upgrade_prestage: true },
    ],
    recent_jobs: [],
  };

  const drawerBody = domById.get('update-drawer-body');
  drawerBody.scrollTop = 142;
  hooks.state.updateDrawerOpen = true;
  hooks.renderUpdateDrawer();
  assert.equal(drawerBody.scrollTop, 142);
  let html = drawerBody.innerHTML;
  assert.match(html, /linux-x86_64: 可升 1\/2/);
  assert.match(html, /待检查更新/);
  assert.match(html, /待同步版本/);
  assert.match(html, /反向隧道未连接，暂无法下发升级指令/);
  assert.match(html, /data-action="retry-rollout" data-id="RLT-SKIP-1"/);

  // retry-rollout holds shared 'batch' lock and blocks upgrade-idle-nodes until resolved
  const retryP = dispatchAction('retry-rollout', 'RLT-SKIP-1');
  assert.equal(hooks.state._updateActionInFlight.batch, true);
  assert.equal(hooks.state._updateActionInFlight['rollout:RLT-SKIP-1'], true);
  await dispatchAction('upgrade-idle-nodes');
  assert.equal(batchAttemptedWhileRetrying, 0, 'upgrade-idle-nodes must be blocked while retry-rollout holds batch lock');
  retryDef.resolve({ triggered: ['UPD-1'], skipped: [{ node_id: 'n-off', reason: 'offline' }] });
  await retryP;
  assert.ok(toasts.some(t => t.includes('跳过 1 台')));

  // 3. check-updates failure resets checkingUpdates cleanly in finally and shows error toast
  await dispatchAction('check-updates');
  assert.equal(hooks.state.checkingUpdates, false);
  assert.match(drawerBody.innerHTML, /检查更新/);
  assert.ok(toasts.some(t => t.includes('github 403 rate limit')));

  // 4. toggle-prerelease updates drawer checkbox and state cleanly
  const drawerToggle = { id: 'upd-drawer-prerelease', checked: true };
  domById.set('upd-drawer-prerelease', drawerToggle);
  for (const h of docListeners.get('change') || []) {
    await h({ target: { checked: false, closest: sel => (sel === '[data-action="toggle-prerelease"]' ? { checked: false } : null) } });
  }
  assert.equal(hooks.state.includePrereleases, false);
  assert.equal(drawerToggle.checked, false);

  // 5. controlUpgradeWatcher reconciles recent_jobs failure and stops polling
  hooks.closeUpdateDrawer();
  hooks.startControlReconnectWatcher('0.2.0-rc.72', 'UPD-CTRL-FAIL');
  assert.match(domById.get('control-reconnect-banner').innerHTML, /data-action="dismiss-reconnect-banner"/);
  const clearedBefore = clearedIntervals.length;
  hooks.reconcileControlUpgradeWatcher({
    control_version: '0.2.0-rc.71',
    control_active_job: null,
    recent_jobs: [{ job_id: 'UPD-CTRL-FAIL', status: 'FAILED', error_detail: 'checksum error' }],
    nodes: [],
  });
  assert.equal(hooks.state.controlUpgradeWatcher.phase, 'rollback_or_failed');
  assert.ok(clearedIntervals.length > clearedBefore, 'polling must stop when watcher enters rollback_or_failed');

  // 6. _updateStatusSeq drops stale update responses when a newer request resolved earlier
  hooks.state.controlUpgradeWatcher = null;
  useDeferredStatus = true;
  hooks.state.updateStatus = { control_version: '0.2.0-rc.70', nodes: [], recent_jobs: [] };
  const pSlow = hooks.refreshUpdateStatusFast();
  hooks.state._updateFastPollInFlight = false;
  const pFast = hooks.refreshUpdateStatusFast();
  fastStatus.resolve({ control_version: '0.2.0-rc.72', control_platform: 'linux-x86_64', control_hosting_mode: 'SYSTEMD', nodes: [], recent_jobs: [] });
  await pFast;
  slowStatus.resolve({ control_version: '0.2.0-rc.69', control_platform: 'linux-x86_64', control_hosting_mode: 'SYSTEMD', nodes: [], recent_jobs: [] });
  await pSlow;
  assert.equal(hooks.state.updateStatus.control_version, '0.2.0-rc.72');

  // 7. Detailed node upgrade block_reason renders in a wrapped sub-row with 暂不可升级 pill, then enables cleanly.
  hooks.state.nodes = [
    { node_id: 'n-busy', name: 'Busy WSL', admin_status: 'ONLINE', health_status: 'HEALTHY', connection_mode: 'TUNNEL', tunnel_connected: true },
  ];
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.96',
    control_platform: 'windows-x86_64',
    control_hosting_mode: 'win-service',
    latest_release: { version: '0.2.0-rc.96', tag: 'v0.2.0-rc.96', artifacts: {} },
    nodes: [
      {
        node_id: 'n-busy',
        name: 'Busy WSL',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.95',
        update_available: true,
        can_upgrade: false,
        busy_task_count: 1,
        supports_upgrade_prestage: true,
        block_reason: '节点尚有 1 个工作区正在暂停收尾（magicPlatform(WS-20261220-7F7F93: 暂停收尾中)），请稍候完成后升级',
      },
    ],
    recent_jobs: [],
  };
  hooks.renderUpdateDrawer();
  const busyHtml = drawerBody.innerHTML;
  assert.match(busyHtml, /暂不可升级/);
  assert.match(busyHtml, /break-words[^>]*>节点尚有 1 个工作区正在暂停收尾（magicPlatform\(WS-20261220-7F7F93: 暂停收尾中\)），请稍候完成后升级<\/div>/);
  assert.doesNotMatch(busyHtml, /data-action="upgrade-node" data-id="n-busy"/);

  hooks.state.updateStatus.nodes[0].can_upgrade = true;
  hooks.state.updateStatus.nodes[0].busy_task_count = 0;
  hooks.state.updateStatus.nodes[0].block_reason = null;
  hooks.renderUpdateDrawer();
  const readyHtml = drawerBody.innerHTML;
  assert.match(readyHtml, /data-action="upgrade-node" data-id="n-busy"/);
  assert.doesNotMatch(readyHtml, /暂不可升级/);

  // 8. !update_available right-side badge distinguishes missing version, tunnel offline, unchecked release, sim node, and up-to-date.
  const extractRightSlot = (html, nodeId) => {
    const marker = `(${nodeId})`;
    const start = html.indexOf(marker);
    assert.ok(start >= 0, `missing node card for ${nodeId}`);
    const slice = html.slice(start);
    const slotMatch = slice.match(/shrink-0">\s*([\s\S]*?)\s*<\/div>/);
    assert.ok(slotMatch, `missing right slot for ${nodeId}`);
    return slotMatch[1];
  };

  hooks.state.nodes = [
    { node_id: 'n-nover', name: 'NoVer Node', admin_status: 'ONLINE', health_status: 'HEALTHY', connection_mode: 'TUNNEL', tunnel_connected: true },
    { node_id: 'n-tunoff', name: 'TunnelOff Node', admin_status: 'ONLINE', health_status: 'HEALTHY', connection_mode: 'TUNNEL_OFFLINE', tunnel_connected: false },
    { node_id: 'n-sim', name: 'Sim Node', admin_status: 'ONLINE', health_status: 'HEALTHY', connection_mode: 'SIM', tunnel_connected: false },
    { node_id: 'n-ok', name: 'Current Node', admin_status: 'ONLINE', health_status: 'HEALTHY', connection_mode: 'TUNNEL', tunnel_connected: true },
  ];
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.96',
    control_platform: 'windows-x86_64',
    control_hosting_mode: 'win-service',
    latest_release: { version: '0.2.0-rc.96', tag: 'v0.2.0-rc.96', artifacts: {} },
    nodes: [
      {
        node_id: 'n-nover',
        name: 'NoVer Node',
        platform: '',
        current_version: '',
        update_available: false,
        can_upgrade: false,
        block_reason: '等待节点上报 HostInfo 平台与版本信息',
      },
      {
        node_id: 'n-tunoff',
        name: 'TunnelOff Node',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: false,
        can_upgrade: false,
        block_reason: '反向隧道未连接，暂无法下发升级指令',
      },
      {
        node_id: 'n-sim',
        name: 'Sim Node',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: false,
        can_upgrade: false,
        block_reason: '模拟节点不支持在线升级',
      },
      {
        node_id: 'n-ok',
        name: 'Current Node',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: false,
        can_upgrade: false,
        block_reason: null,
      },
    ],
    recent_jobs: [],
  };
  hooks.renderUpdateDrawer();
  const stateHtml = drawerBody.innerHTML;
  const noVerSlot = extractRightSlot(stateHtml, 'n-nover');
  assert.match(noVerSlot, /待同步版本/);
  assert.doesNotMatch(noVerSlot, /已是最新/);
  assert.match(stateHtml, /等待节点上报 HostInfo 平台与版本信息/);

  const tunOffSlot = extractRightSlot(stateHtml, 'n-tunoff');
  assert.match(tunOffSlot, /隧道未连接/);
  assert.doesNotMatch(tunOffSlot, /已是最新/);

  const simSlot = extractRightSlot(stateHtml, 'n-sim');
  assert.match(simSlot, /不支持升级/);
  assert.doesNotMatch(simSlot, /已是最新/);

  const okSlot = extractRightSlot(stateHtml, 'n-ok');
  assert.match(okSlot, /已是最新/);

  hooks.state.updateStatus.latest_release = null;
  hooks.renderUpdateDrawer();
  const uncheckedSlot = extractRightSlot(drawerBody.innerHTML, 'n-ok');
  assert.match(uncheckedSlot, /待检查更新/);
  assert.doesNotMatch(uncheckedSlot, /已是最新/);
});

test('TaskFlowApiClient serializes prestage endpoints and drawer handles busy-node pre-download and cache reuse telemetry', async () => {
  const fetchCalls = [];
  const apiSandbox = {
    URLSearchParams,
    JSON,
    encodeURIComponent,
    AbortController,
    setTimeout,
    clearTimeout,
    fetch: async (url, init) => {
      fetchCalls.push({ url, init });
      return { ok: true, status: 200, json: async () => ({ ok: true }) };
    },
  };
  vm.createContext(apiSandbox);
  vm.runInContext(
    `${apiCodeRaw.replace(/\bexport\s+class\s+/, 'class ')}\n;globalThis.TaskFlowApiClient = TaskFlowApiClient;`,
    apiSandbox,
    { filename: 'api.js' }
  );
  const client = new apiSandbox.TaskFlowApiClient('http://127.0.0.1:19080/api/v1');
  await client.prestageNodeUpdate('node-busy-1', { target_version: '0.2.0', allow_prerelease: true });
  await client.batchPrestageNodeUpdates({ node_ids: ['n1', 'n2'], max_concurrency: 2 });

  assert.equal(fetchCalls[0].url, 'http://127.0.0.1:19080/api/v1/updates/nodes/node-busy-1/prestage');
  assert.equal(fetchCalls[0].init.method, 'POST');
  assert.equal(fetchCalls[0].init.body, JSON.stringify({ target_version: '0.2.0', allow_prerelease: true }));
  assert.equal(fetchCalls[1].url, 'http://127.0.0.1:19080/api/v1/updates/nodes/batch-prestage');
  assert.equal(fetchCalls[1].init.method, 'POST');
  assert.equal(fetchCalls[1].init.body, JSON.stringify({ node_ids: ['n1', 'n2'], max_concurrency: 2 }));

  const prestageDeferred = createDeferred();
  const batchDeferred = createDeferred();
  let prestageCalls = 0;
  let batchPrestageCalls = 0;
  const { hooks, domById, dispatchAction } = createOnlineUpdateHarness({
    apiOverrides: {
      prestageNodeUpdate: async () => {
        prestageCalls += 1;
        return prestageDeferred.promise;
      },
      batchPrestageNodeUpdates: async () => {
        batchPrestageCalls += 1;
        return batchDeferred.promise;
      },
    },
  });

  const drawerBody = domById.get('update-drawer-body');
  hooks.state.updateDrawerOpen = true;
  hooks.state.nodes = [
    { node_id: 'n-busy', connection_mode: 'TUNNEL', tunnel_connected: true, admin_status: 'ONLINE', health_status: 'HEALTHY' },
    { node_id: 'n-staged-busy', connection_mode: 'TUNNEL', tunnel_connected: true, admin_status: 'ONLINE', health_status: 'HEALTHY' },
    { node_id: 'n-staged-idle', connection_mode: 'TUNNEL', tunnel_connected: true, admin_status: 'ONLINE', health_status: 'HEALTHY' },
  ];
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.96',
    control_platform: 'linux-x86_64',
    control_hosting_mode: 'systemd',
    control_update_available: false,
    control_active_migrations: 0,
    control_active_job: null,
    github_repo: 'muidea/task-flow',
    latest_release: { tag: 'v0.2.0-rc.97', version: '0.2.0-rc.97', artifacts: {} },
    last_checked_at: '2026-12-31T00:00:00Z',
    artifact_cache_stats: {
      external_downloads: 1,
      cache_hits: 2,
      coalesced_waits: 1,
      cached_platforms: ['linux-x86_64'],
    },
    nodes: [
      {
        node_id: 'n-busy',
        name: 'Busy Node',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: true,
        can_upgrade: false,
        can_prestage: true,
        busy_task_count: 1,
        supports_upgrade_prestage: true,
        prestaged_for_target: false,
        artifact_cached_on_control: true,
        block_reason: '节点尚有 1 个执行中工作区',
      },
      {
        node_id: 'n-staged-busy',
        name: 'Staged Busy',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: true,
        can_upgrade: false,
        can_prestage: false,
        busy_task_count: 1,
        supports_upgrade_prestage: true,
        prestaged_for_target: true,
        prestaged_version: '0.2.0-rc.97',
        artifact_cached_on_control: true,
        block_reason: '节点尚有 1 个执行中工作区',
      },
      {
        node_id: 'n-staged-idle',
        name: 'Staged Idle',
        platform: 'linux-x86_64',
        current_version: '0.2.0-rc.96',
        update_available: true,
        can_upgrade: true,
        can_prestage: false,
        busy_task_count: 0,
        supports_upgrade_prestage: true,
        prestaged_for_target: true,
        prestaged_version: '0.2.0-rc.97',
        artifact_cached_on_control: true,
        block_reason: null,
      },
    ],
    recent_jobs: [
      {
        job_id: 'UPD-PRE-99',
        role: 'AGENT',
        target_id: 'n-staged-busy',
        from_version: '0.2.0-rc.96',
        to_version: '0.2.0-rc.97',
        platform: 'linux-x86_64',
        hosting_mode: 'systemd',
        status: 'SUCCEEDED',
        job_mode: 'PRESTAGE',
        artifact_source: 'IN_FLIGHT_COALESCED',
        started_at: '2026-12-31T00:00:00Z',
        finished_at: '2026-12-31T00:00:10Z',
      },
    ],
  };

  hooks.renderUpdateDrawer();
  const html = drawerBody.innerHTML;
  assert.match(html, /预下载安装包 \(1\)/);
  assert.match(html, /已缓存/);
  assert.match(html, /制品下载复用：外部拉取 1 · 缓存复用 2 · 并发合并 1/);
  assert.match(html, /data-action="prestage-node" data-id="n-busy"/);
  assert.match(html, /已预下载（空闲后可升级）/);
  assert.match(html, /直接升级 \(已预下载\)/);
  assert.match(html, /控制面已缓存/);
  assert.match(html, /已预下载 v0\.2\.0-rc\.97/);
  assert.match(html, /预下载就绪/);
  assert.match(html, /合并并发下载/);
  const jobCardIdx = html.indexOf('UPD-PRE-99');
  assert.ok(jobCardIdx >= 0);
  const jobCardHtml = html.slice(jobCardIdx);
  assert.doesNotMatch(jobCardHtml, /升级成功/);

  // Single-flight lock on prestage-node prevents duplicate click dispatch while in flight.
  const p1 = dispatchAction('prestage-node', 'n-busy');
  const p2 = dispatchAction('prestage-node', 'n-busy');
  assert.equal(prestageCalls, 1);
  prestageDeferred.resolve({ job_id: 'UPD-PRE-1' });
  await Promise.all([p1, p2]);

  // Single-flight lock on batch prestage-nodes.
  const b1 = dispatchAction('prestage-nodes');
  const b2 = dispatchAction('prestage-nodes');
  assert.equal(batchPrestageCalls, 1);
  batchDeferred.resolve({ triggered: [{ job_id: 'UPD-PRE-2' }], already_staged: ['n-staged-busy'], skipped: [] });
  await Promise.all([b1, b2]);

  const inlineHandlerRe = /\son(click|change|input|submit|keydown|keyup|mouseover|mouseout|focus|blur|load|error)=/i;
  assert.doesNotMatch(html, inlineHandlerRe);
});
