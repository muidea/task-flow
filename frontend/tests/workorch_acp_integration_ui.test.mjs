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
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createClassList() {
  const set = new Set();
  return {
    add: (...cls) => cls.forEach(c => set.add(c)),
    remove: (...cls) => cls.forEach(c => set.delete(c)),
    contains: c => set.has(c),
    toggle: (c, force) => {
      if (force === undefined) {
        if (set.has(c)) {
          set.delete(c);
          return false;
        }
        set.add(c);
        return true;
      }
      if (force) set.add(c);
      else set.delete(c);
      return Boolean(force);
    },
    toString: () => [...set].join(' '),
  };
}

function makeEl(id = '', tag = 'DIV') {
  const listeners = new Map();
  let html = '';
  const el = {
    id,
    tagName: tag,
    value: '',
    checked: false,
    disabled: false,
    scrollTop: 99,
    className: '',
    classList: createClassList(),
    options: [],
    selectedIndex: 0,
    style: {},
    dataset: {},
    children: [],
    addEventListener(ev, fn) {
      if (!listeners.has(ev)) listeners.set(ev, []);
      listeners.get(ev).push(fn);
    },
    dispatchEvent(evObj) {
      const fns = listeners.get(evObj.type) || [];
      for (const fn of fns) fn(evObj);
    },
    get innerHTML() {
      return html;
    },
    set innerHTML(v) {
      html = String(v || '');
      if (tag === 'SELECT') {
        const opts = [];
        const re = /<option\s+value="([^"]*)"([^>]*)>([\s\S]*?)<\/option>/g;
        let m;
        while ((m = re.exec(html)) !== null) {
          opts.push({
            value: m[1],
            disabled: /\bdisabled\b/.test(m[2]),
            selected: /\bselected\b/.test(m[2]),
            textContent: m[3],
          });
        }
        el.options = opts;
        const sel = opts.find(o => o.selected);
        if (sel) el.value = sel.value;
      }
    },
    get textContent() {
      return html.replace(/<[^>]+>/g, '');
    },
    set textContent(v) {
      html = String(v || '');
    },
    querySelector: sel => null,
    querySelectorAll: () => [],
    closest: () => null,
    focus: () => {},
    appendChild: child => {
      el.children.push(child);
      return child;
    },
    remove: () => {},
    getAttribute: () => null,
    setAttribute: () => {},
    removeAttribute: () => {},
  };
  return el;
}

function loadAppHarness() {
  const elements = new Map();
  const ids = [
    'wc-acp-model-effort-pill',
    'cw-modal-body',
    'cw-acp-profile',
    'cw-default-acp-profile',
    'cw-acp-llm-endpoint',
    'cw-acp-llm-extra-endpoints',
    'cw-acp-model',
    'cw-acp-thought-level',
    'pm-modal-body',
    'pm-title',
    'pm-name',
    'pm-work-dir',
    'pm-work-dir-hint',
    'pm-prio',
    'pm-goal',
    'pm-tags',
    'pm-routing-keywords',
    'pm-ret-mode',
    'pm-allow',
    'pm-deny',
    'pm-max-mb',
    'pm-timeout',
    'pm-timeout-secs',
    'pm-auto-plan',
    'pm-default-acp-profile',
    'pm-acp-llm-endpoint',
    'pm-acp-llm-extra-endpoints',
    'pm-acp-model',
    'pm-acp-thought-level',
    'pm-ar-mode',
    'pm-ar-remediate',
    'pm-ar-profile',
    'pm-ar-llm-endpoint',
    'pm-ar-model',
    'pm-ar-thought',
    'pm-ar-tier1-model',
    'pm-ar-tier1-thought',
    'pm-ar-reverify-model',
    'pm-ar-reverify-thought',
    'host-drawer-title',
    'host-drawer-status',
    'host-drawer-sub',
    'host-drawer-body',
    'host-drawer-backdrop',
  ];
  for (const id of ids) {
    const tag = id.endsWith('profile') || id.endsWith('endpoint') || id.endsWith('mode') || id.endsWith('thought') || id.endsWith('thought-level') || id.endsWith('remediate') || id.endsWith('prio') || id.endsWith('timeout')
      ? 'SELECT'
      : 'DIV';
    elements.set(id, makeEl(id, tag));
  }
  const docListeners = new Map();
  const doc = {
    getElementById: id => {
      if (!elements.has(id)) {
        const tag = id.endsWith('profile') || id.endsWith('endpoint') || id.endsWith('mode') || id.endsWith('thought') || id.endsWith('thought-level') || id.endsWith('remediate') || id.endsWith('prio') || id.endsWith('timeout')
          ? 'SELECT'
          : 'DIV';
        elements.set(id, makeEl(id, tag));
      }
      return elements.get(id);
    },
    querySelector: () => null,
    querySelectorAll: () => [],
    addEventListener: (ev, fn) => {
      if (!docListeners.has(ev)) docListeners.set(ev, []);
      docListeners.get(ev).push(fn);
    },
    createElement: tag => makeEl('', tag.toUpperCase()),
    body: { classList: createClassList(), addEventListener: () => {} },
    hidden: false,
    activeElement: null,
  };
  const ctx = {
    window: {
      location: { hash: '', origin: 'http://127.0.0.1:19080', reload: () => {} },
      addEventListener: () => {},
      matchMedia: () => ({ matches: false, addEventListener: () => {} }),
      localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
      navigator: { clipboard: { writeText: async () => {} } },
    },
    document: doc,
    location: { hash: '', origin: 'http://127.0.0.1:19080' },
    localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
    navigator: { clipboard: { writeText: async () => {} } },
    fetch: async () => ({ ok: true, status: 200, json: async () => ({}) }),
    setTimeout: () => 0,
    clearTimeout: () => {},
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => cb(),
    cancelAnimationFrame: () => {},
    URL: globalThis.URL,
    URLSearchParams: globalThis.URLSearchParams,
    console,
    Date,
    Math,
    JSON,
    Object,
    Array,
    String,
    Number,
    Boolean,
    Set,
    Map,
    RegExp,
    Error,
    Promise,
    encodeURIComponent,
    decodeURIComponent,
    parseInt,
    parseFloat,
    isFinite: Number.isFinite,
    Number,
  };
  ctx.window.document = doc;
  const context = vm.createContext(ctx);
  vm.runInContext(
    apiCodeRaw.replace(/^export\s+/gm, '') +
      '\n' +
      draftsCodeRaw.replace(/^export\s+/gm, '') +
      '\n' +
      appCodeRaw
        .replace(/^import\s+[\s\S]*?;\s*/gm, '')
        .replace(/^refreshData\(\);\s*$/gm, ''),
    context
  );
  return { context, elements, docListeners };
}

test('v217 index.html exposes WorkOrch ACP profile, LLM endpoint, and review controls with zero inline handlers', () => {
  for (const id of [
    'cw-default-acp-profile',
    'cw-acp-llm-endpoint',
    'pm-default-acp-profile',
    'pm-acp-llm-endpoint',
    'pm-ar-profile',
    'pm-ar-llm-endpoint',
    'gp-rp-review-profile',
    'gp-rp-review-llm-endpoint',
  ]) {
    assert.ok(indexHtmlRaw.includes(`id="${id}"`), `missing #${id} in index.html`);
  }
  assert.ok(!/\son[a-z]+\s*=/i.test(indexHtmlRaw), 'index.html must stay zero-inline CSP');
});

test('v217 workorch-only cluster defaults to workorch, pill renders provider + custom model input, no agy fallback models', () => {
  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);
  state.clusterProfiles = [
    { profile: { id: 'workorch', name: 'WorkOrch', version: '0.1.0', available: true } },
  ];
  state.resources = [
    {
      resource_id: 'RES-EP-1',
      name: 'OpenAI Proxy',
      default_alias: 'llm_main',
      spec: { kind: 'ENDPOINT' },
    },
    {
      resource_id: 'RES-KV-1',
      name: 'Config Only',
      default_alias: 'cfg_only',
      spec: { kind: 'KV_CONFIG' },
    },
  ];
  assert.equal(vm.runInContext('getDefaultClusterAcpProfileId()', context), 'workorch');

  // Verify AGY fallback models are NOT rendered for workorch, while custom model input & provider select ARE rendered.
  state.liveConsole.open = true;
  state.liveConsole.channel = 'acp';
  state.liveConsole.wsId = 'WS-WO';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch';
  state.liveConsole.snapshot = {
    sessions: [
      {
        session_key: 'main',
        current_provider: 'openai',
        current_provider_name: 'OpenAI',
        available_providers: [
          { value: 'openai', name: 'OpenAI' },
          { value: 'anthropic', name: 'Anthropic' },
        ],
        current_model: '',
        available_models: [],
      },
    ],
  };
  vm.runInContext('renderAcpModelEffortPill()', context);
  const pillHtml = elements.get('wc-acp-model-effort-pill').innerHTML;
  assert.ok(pillHtml.includes('data-acp-config-select="provider"'), pillHtml);
  assert.ok(pillHtml.includes('data-acp-custom-model-input="1"'), pillHtml);
  assert.ok(!pillHtml.includes('gemini-4-neon'), 'must not leak AGY fallback models into workorch');
});

test('v217 normalizeAutoReviewOverridePayload preserves review_agent_profile and review_llm_endpoint_resource_id', () => {
  const { context } = loadAppHarness();
  const normalized = vm.runInContext(
    `normalizeAutoReviewOverridePayload({
      auto_review_mode: 'adaptive',
      review_agent_profile: 'workorch',
      review_llm_endpoint_resource_id: 'RES-REV-EP',
      review_model: 'claude-sonnet-4',
      review_thought_level: 'high',
    })`,
    context
  );
  assert.equal(normalized.auto_review_mode, 'ADAPTIVE');
  assert.equal(normalized.review_agent_profile, 'workorch');
  assert.equal(normalized.review_llm_endpoint_resource_id, 'RES-REV-EP');
  assert.equal(normalized.review_model, 'claude-sonnet-4');
});

test('v217 modal selects preserve unknown saved values, filter ENDPOINT only, and reset scrollTop', () => {
  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);
  state.clusterProfiles = [
    { profile: { id: 'workorch', version: '0.1.0', available: true } },
  ];
  state.resources = [
    { resource_id: 'RES-EP-1', name: 'LLM', default_alias: 'llm', spec: { kind: 'ENDPOINT' } },
    { resource_id: 'RES-SRV-1', name: 'Box', default_alias: 'srv', spec: { kind: 'SERVER' } },
  ];
  const epSel = elements.get('pm-acp-llm-endpoint');
  vm.runInContext(
    `populateLlmEndpointSelect(document.getElementById('pm-acp-llm-endpoint'), 'RES-OFFLINE-99', '沿用节点本地配置')`,
    context
  );
  assert.ok(epSel.innerHTML.includes('RES-EP-1'));
  assert.ok(!epSel.innerHTML.includes('RES-SRV-1'));
  assert.ok(epSel.innerHTML.includes('RES-OFFLINE-99'));
  assert.equal(epSel.value, 'RES-OFFLINE-99');

  const profSel = elements.get('pm-ar-profile');
  vm.runInContext(
    `populateAcpProfileSelect(document.getElementById('pm-ar-profile'), 'custom-offline', { emptyLabel: '跟随规程' })`,
    context
  );
  assert.ok(profSel.innerHTML.includes('custom-offline'));
  assert.equal(profSel.value, 'custom-offline');

  // Verify install command helper chooses platform-specific script.
  assert.ok(
    vm.runInContext(`buildWorkorchInstallCommand('windows')`, context).includes('install.ps1')
  );
  assert.ok(
    vm.runInContext(`buildWorkorchInstallCommand('linux')`, context).includes('install.sh')
  );

  // Actually open patch & create modals and verify scrollTop resets from 99 -> 0.
  const wsFixture = {
    workspace_id: 'WS-SCROLL',
    name: 'Scroll WS',
    work_dir: 'ws-scroll',
    priority: 'P1',
    common_goal: 'test scroll reset',
    status: 'IDLE',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    default_acp_profile: 'workorch',
    acp_llm_endpoint_resource_id: 'RES-EP-1',
    auto_review_override: { review_agent_profile: 'workorch' },
  };
  state.allWorkspaces = [wsFixture];
  state.workspaces = [wsFixture];
  const pmBody = elements.get('pm-modal-body');
  pmBody.scrollTop = 99;
  vm.runInContext(`openPatchWorkspaceModal('WS-SCROLL')`, context);
  assert.equal(pmBody.scrollTop, 0, 'openPatchWorkspaceModal must reset pm-modal-body.scrollTop');

  const cwBody = elements.get('cw-modal-body');
  cwBody.scrollTop = 99;
  vm.runInContext(`openCreateWorkspacePrefill({ draft_id: 'DRF-1', title: 'New', organized_summary: 'Goal' })`, context);
  assert.equal(cwBody.scrollTop, 0, 'openCreateWorkspacePrefill must reset cw-modal-body.scrollTop');
});

test('v217 renderHostDrawer shows steering capability badge and WorkOrch install guidance when missing', () => {
  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);
  state.nodes = [
    {
      node_id: 'NODE-1',
      name: 'Dev Box',
      endpoint: 'http://127.0.0.1:9001',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      cpu_usage_pct: 10,
      mem_usage_pct: 20,
      disk_used_mb: 100,
      disk_total_mb: 1000,
      used_slots: 0,
      reserved_slots: 0,
      max_slots: 4,
      last_report_seq: 1,
      host_info: {
        os_family: 'linux',
        agent_profiles: [
          {
            id: 'agy',
            name: 'Antigravity CLI',
            version: '1.0.0',
            available: true,
            source: 'auto',
            load_session: true,
            resume_session: true,
            steering_supported: true,
            embedded_context: true,
          },
        ],
      },
    },
  ];
  vm.runInContext(`renderHostDrawer('NODE-1')`, context);
  const bodyHtml = elements.get('host-drawer-body').innerHTML;
  assert.ok(bodyHtml.includes('steering'), 'must show steering capability badge');
  assert.ok(bodyHtml.includes('copy-workorch-install'), 'must show WorkOrch install guide when missing');
  assert.ok(bodyHtml.includes('install.sh'), 'linux node must show install.sh');

  // Once workorch is available, hide the install guide.
  state.nodes[0].host_info.agent_profiles.push({
    id: 'workorch',
    name: 'WorkOrch (ACP)',
    version: '0.2.0',
    available: true,
    source: 'auto',
    steering_supported: true,
  });
  vm.runInContext(`renderHostDrawer('NODE-1')`, context);
  const bodyHtmlAfter = elements.get('host-drawer-body').innerHTML;
  assert.ok(!bodyHtmlAfter.includes('copy-workorch-install'), 'must hide install guide when workorch available');
});

test('v217 ensureSharedResourcesLoadedForModal ignores stale responses, keeps desired unavailable profile enabled, and pill preserves custom input focus', async () => {
  const { context, elements } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);
  const resolvers = [];
  api.getResources = () =>
    new Promise(resolve => {
      resolvers.push(resolve);
    });
  state.resources = [];
  const epSel = elements.get('pm-acp-llm-endpoint');
  vm.runInContext(
    `ensureSharedResourcesLoadedForModal([{ id: 'pm-acp-llm-endpoint', value: 'RES-FIRST', emptyLabel: '沿用节点本地配置' }])`,
    context
  );
  epSel.value = 'RES-LIVE-EDIT';
  vm.runInContext(
    `ensureSharedResourcesLoadedForModal([{ id: 'pm-acp-llm-endpoint', value: 'RES-SECOND', emptyLabel: '沿用节点本地配置' }])`,
    context
  );
  // Resolve stale request first: must be ignored.
  resolvers[0]([
    { resource_id: 'RES-STALE', name: 'Stale', default_alias: 'stale', spec: { kind: 'ENDPOINT' } },
  ]);
  await Promise.resolve();
  assert.equal(state.resources.length, 0);
  // Resolve latest request: must apply and preserve live DOM selection.
  resolvers[1]([
    { resource_id: 'RES-FRESH', name: 'Fresh', default_alias: 'fresh', spec: { kind: 'ENDPOINT' } },
    { resource_id: 'RES-LIVE-EDIT', name: 'Live', default_alias: 'live', spec: { kind: 'ENDPOINT' } },
  ]);
  await Promise.resolve();
  assert.ok(epSel.innerHTML.includes('RES-FRESH'));
  assert.ok(!epSel.innerHTML.includes('RES-STALE'));
  assert.equal(epSel.value, 'RES-LIVE-EDIT');

  // Retained unavailable profile must remain enabled (not disabled).
  state.clusterProfiles = [
    { profile: { id: 'workorch', version: '0.1.0', available: false } },
  ];
  const profSel = elements.get('pm-ar-profile');
  vm.runInContext(
    `populateAcpProfileSelect(document.getElementById('pm-ar-profile'), 'workorch', { emptyLabel: '跟随规程' })`,
    context
  );
  const woOpt = profSel.options.find(o => o.value === 'workorch');
  assert.ok(woOpt && !woOpt.disabled, 'currently retained unavailable profile must stay enabled');

  // Pill must NOT overwrite innerHTML when user is actively typing in custom model input.
  const pill = elements.get('wc-acp-model-effort-pill');
  const doc = vm.runInContext('document', context);
  const fakeInput = { matches: sel => sel === '[data-acp-custom-model-input]' };
  pill.contains = el => el === fakeInput;
  pill.innerHTML = '<input data-acp-custom-model-input="1" value="draft-model" />';
  doc.activeElement = fakeInput;
  state.liveConsole.open = true;
  state.liveConsole.channel = 'acp';
  state.liveConsole.wsId = 'WS-WO';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch';
  state.liveConsole.snapshot = {
    sessions: [{ session_key: 'main', current_model: 'server-model', available_models: [] }],
  };
  vm.runInContext('renderAcpModelEffortPill()', context);
  assert.ok(pill.innerHTML.includes('draft-model'), 'focused custom model input must not be overwritten');
});

test('v217 submitAcpConfigOptionChange provider switch persists new model & thought_level for main session', async () => {
  const { context } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);
  const sentCmds = [];
  const patches = [];
  api.sendWorkspaceInput = async (wsId, body) => {
    sentCmds.push({ wsId, body });
    return { accepted: true };
  };
  api.getWorkspaceRuntime = async () => ({
    sessions: [
      {
        session_key: 'main',
        current_provider: 'anthropic',
        current_provider_name: 'Anthropic',
        current_model: 'claude-sonnet-4',
        current_model_name: 'Claude Sonnet 4',
        current_thought_level: 'high',
      },
    ],
  });
  api.patchWorkspace = async (wsId, patch) => {
    patches.push({ wsId, patch });
    return {
      workspace_id: wsId,
      default_acp_model: patch.default_acp_model || null,
      default_acp_thought_level: patch.default_acp_thought_level || null,
    };
  };
  state.liveConsole.open = true;
  state.liveConsole.interactive = true;
  state.liveConsole.wsId = 'WS-PROV';
  state.liveConsole.channel = 'acp';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.epoch = 1;
  state.liveConsole.snapshot = {
    sessions: [
      {
        session_key: 'main',
        current_provider: 'openai',
        current_model: 'gpt-4.1',
      },
    ],
  };

  await vm.runInContext(
    `submitAcpConfigOptionChange('provider', 'anthropic', 'Anthropic')`,
    context
  );
  assert.equal(sentCmds.length, 1);
  assert.equal(sentCmds[0].body.payload.action, 'SET_SESSION_CONFIG_OPTION');
  assert.equal(sentCmds[0].body.payload.config_id, 'provider');
  assert.equal(sentCmds[0].body.payload.value, 'anthropic');
  assert.equal(patches.length, 1);
  assert.equal(patches[0].wsId, 'WS-PROV');
  assert.equal(patches[0].patch.default_acp_model, 'claude-sonnet-4');
  assert.equal(patches[0].patch.default_acp_thought_level, 'high');
});

test('host drawer refresh-host-profiles button states, click sync, error unlock, and live select merge', async () => {
  const { context, elements, docListeners } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);

  // Create host drawer elements if absent.
  const ensureEl = id => {
    let el = elements.get(id);
    if (!el) {
      el = {
        id,
        innerHTML: '',
        textContent: '',
        className: '',
        classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
        querySelector() { return null; },
        querySelectorAll() { return []; },
        addEventListener() {},
      };
      elements.set(id, el);
    }
    return el;
  };
  ensureEl('host-drawer-title');
  ensureEl('host-drawer-status');
  ensureEl('host-drawer-sub');
  const bodyEl = ensureEl('host-drawer-body');
  ensureEl('host-drawer-backdrop');

  state.nodes = [
    {
      node_id: 'NODE-WIN-1',
      name: 'Win Node',
      endpoint: 'tunnel://NODE-WIN-1',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      tunnel_connected: true,
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 5.0,
      mem_usage_pct: 12.0,
      disk_total_mb: 102400,
      disk_used_mb: 20480,
      capability_tags: ['Process'],
      host_info: { os_family: 'windows', agent_profiles: [] },
    },
    {
      node_id: 'NODE-OFF-1',
      name: 'Offline Node',
      endpoint: 'tunnel://NODE-OFF-1',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'OFFLINE',
      tunnel_connected: false,
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 0.0,
      mem_usage_pct: 0.0,
      disk_total_mb: 102400,
      disk_used_mb: 20480,
      capability_tags: ['Process'],
      host_info: { os_family: 'windows', agent_profiles: [] },
    },
  ];
  state.clusterProfiles = [];
  state.openHostNodeId = 'NODE-WIN-1';
  state.hostEditing = false;

  vm.runInContext(`renderHostDrawer('NODE-OFF-1')`, context);
  assert.ok(
    bodyEl.innerHTML.includes('id="host-refresh-profiles-btn"') &&
      bodyEl.innerHTML.includes('disabled'),
    'offline node refresh button must be disabled'
  );

  vm.runInContext(`renderHostDrawer('NODE-WIN-1')`, context);
  assert.ok(bodyEl.innerHTML.includes('id="host-refresh-profiles-btn"'));
  assert.ok(bodyEl.innerHTML.includes('重新探测'));
  assert.ok(bodyEl.innerHTML.includes('30 秒内自动发现'));

  let resolveRefresh;
  let refreshCalls = 0;
  api.refreshNodeProfiles = async nodeId => {
    refreshCalls += 1;
    assert.equal(nodeId, 'NODE-WIN-1');
    return new Promise(res => {
      resolveRefresh = res;
    });
  };
  api.getClusterAgentProfiles = async () => ({
    profiles: [
      {
        profile: { id: 'workorch', version: '0.2.0', available: true },
        node_ids: ['NODE-WIN-1'],
      },
    ],
  });

  const fakeBtn = {
    dataset: { action: 'refresh-host-profiles', id: 'NODE-WIN-1' },
    disabled: false,
    closest: sel => (sel === '[data-action]' ? fakeBtn : null),
    getAttribute: () => null,
  };
  const fakeEvent = {
    target: fakeBtn,
  };
  const clickHandlers = docListeners?.get?.('click') || [];
  assert.ok(clickHandlers.length > 0, 'delegated click handler must be registered');
  const pendingClick = clickHandlers[0](fakeEvent);
  await Promise.resolve();
  assert.ok(bodyEl.innerHTML.includes('探测中...'), 'busy label must render while in-flight');
  assert.equal(refreshCalls, 1);

  resolveRefresh({
    node: {
      node_id: 'NODE-WIN-1',
      name: 'Win Node',
      endpoint: 'tunnel://NODE-WIN-1',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 5.0,
      mem_usage_pct: 12.0,
      disk_total_mb: 102400,
      disk_used_mb: 20480,
      capability_tags: ['Process', 'acp:workorch'],
      host_info: {
        os_family: 'windows',
        agent_profiles_updated_at: '2026-12-24T12:00:00Z',
        agent_profiles: [
          { id: 'workorch', name: 'WorkOrch (ACP)', version: '0.2.0', available: true },
        ],
      },
    },
    agent_profiles: [
      { id: 'workorch', name: 'WorkOrch (ACP)', version: '0.2.0', available: true },
    ],
  });
  await pendingClick;
  assert.ok(!state.hostRefreshingProfilesNodeIds.has('NODE-WIN-1'));
  assert.equal(state.nodes[0].tunnel_connected, true);
  assert.equal(state.nodes[0].connection_mode, 'TUNNEL');
  const refreshBtnMatch = bodyEl.innerHTML.match(/<button[^>]*id="host-refresh-profiles-btn"[^>]*>/);
  assert.ok(refreshBtnMatch, 'refresh button must remain rendered after refresh');
  const refreshBtnTagWithoutClass = refreshBtnMatch[0].replace(/\sclass="[^"]*"/, '');
  assert.ok(
    !/\bdisabled\b/.test(refreshBtnTagWithoutClass),
    `refresh button must stay enabled after refresh, got: ${refreshBtnMatch[0]}`
  );
  assert.ok(!bodyEl.innerHTML.includes('隧道断开'), 'must not display 隧道断开 after refresh');
  assert.equal(state.clusterProfiles.length, 1);
  assert.ok(bodyEl.innerHTML.includes('workorch'));
  assert.ok(bodyEl.innerHTML.includes('v0.2.0'));

  // populateAcpProfileSelect merges online healthy node profiles even if clusterProfiles is empty.
  state.clusterProfiles = [];
  const profSel = ensureEl('pm-ar-profile');
  vm.runInContext(
    `populateAcpProfileSelect(document.getElementById('pm-ar-profile'), '', { emptyLabel: '跟随规程' })`,
    context
  );
  assert.ok(profSel.innerHTML.includes('workorch'), profSel.innerHTML);

  // Error path releases refreshing lock cleanly.
  api.refreshNodeProfiles = async () => {
    throw new Error('simulated RPC error');
  };
  await clickHandlers[0](fakeEvent);
  assert.ok(!state.hostRefreshingProfilesNodeIds.has('NODE-WIN-1'));
});

test('formatVersionBadge and ACP selectors/drawer avoid duplicate v prefix like vv0.2.0', () => {
  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);
  assert.equal(vm.runInContext(`formatVersionBadge('v0.2.0')`, context), 'v0.2.0');
  assert.equal(vm.runInContext(`formatVersionBadge('V0.2.0-rc.1')`, context), 'v0.2.0-rc.1');
  assert.equal(vm.runInContext(`formatVersionBadge('vv0.2.0')`, context), 'v0.2.0');
  assert.equal(vm.runInContext(`formatVersionBadge('0.2.0')`, context), 'v0.2.0');
  assert.equal(vm.runInContext(`formatVersionBadge('dev')`, context), 'dev');
  assert.equal(vm.runInContext(`formatVersionBadge('  ')`, context), '');

  const ensureEl = id => {
    let el = elements.get(id);
    if (!el) {
      el = {
        id,
        innerHTML: '',
        textContent: '',
        className: '',
        value: '',
        options: [],
        classList: { add() {}, remove() {}, toggle() {}, contains() { return false; } },
        querySelector() { return null; },
        querySelectorAll() { return []; },
        addEventListener() {},
      };
      elements.set(id, el);
    }
    return el;
  };

  state.clusterProfiles = [
    { profile: { id: 'workorch', name: 'WorkOrch', version: 'v0.2.0', available: true } },
    { profile: { id: 'agy', name: 'AGY', version: '1.2.3', available: true } },
    { profile: { id: 'nightly', name: 'Nightly', version: 'dev', available: true } },
  ];
  state.nodes = [
    {
      node_id: 'NODE-V1',
      name: 'V1 Node',
      endpoint: 'tunnel://NODE-V1',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 1,
      mem_usage_pct: 2,
      disk_total_mb: 10240,
      disk_used_mb: 1024,
      capability_tags: ['Process', 'acp:workorch'],
      host_info: {
        os_family: 'linux',
        agent_version: 'v0.2.0-rc.106',
        agent_profiles: [
          { id: 'workorch', name: 'WorkOrch', version: 'v0.2.0', available: true },
          { id: 'agy', name: 'AGY', version: 'V1.2.3', available: true },
          { id: 'nightly', name: 'Nightly', version: 'dev', available: true },
        ],
      },
    },
  ];
  state.workspaces = [
    { workspace_id: 'WS-VER', name: 'WS Ver', assigned_node_id: 'NODE-V1', status: 'IDLE' },
  ];
  state.liveConsole.open = true;
  state.liveConsole.wsId = 'WS-VER';
  state.liveConsole.channel = 'acp';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch';

  const popSel = ensureEl('pm-ar-profile');
  vm.runInContext(
    `populateAcpProfileSelect(document.getElementById('pm-ar-profile'), 'workorch')`,
    context
  );
  assert.ok(popSel.innerHTML.includes('workorch v0.2.0'), popSel.innerHTML);
  assert.ok(popSel.innerHTML.includes('agy v1.2.3'), popSel.innerHTML);
  assert.ok(popSel.innerHTML.includes('nightly dev'), popSel.innerHTML);
  assert.ok(!popSel.innerHTML.includes('vv0.2.0'), popSel.innerHTML);

  const wcSel = ensureEl('wc-profile-select');
  vm.runInContext(`renderWorkspaceConsoleControls()`, context);
  assert.ok(wcSel.innerHTML.includes('workorch v0.2.0'), wcSel.innerHTML);
  assert.ok(!wcSel.innerHTML.includes('vv0.2.0'), wcSel.innerHTML);

  ensureEl('host-drawer-title');
  ensureEl('host-drawer-status');
  ensureEl('host-drawer-sub');
  const bodyEl = ensureEl('host-drawer-body');
  ensureEl('host-drawer-backdrop');
  vm.runInContext(`renderHostDrawer('NODE-V1')`, context);
  assert.ok(bodyEl.innerHTML.includes('v0.2.0-rc.106'), bodyEl.innerHTML);
  assert.ok(!bodyEl.innerHTML.includes('vv0.2.0'), bodyEl.innerHTML);
  assert.ok(!bodyEl.innerHTML.includes('vV1.2.3'), bodyEl.innerHTML);
  assert.ok(bodyEl.innerHTML.includes('v1.2.3'), bodyEl.innerHTML);
  assert.ok(bodyEl.innerHTML.includes('dev'), bodyEl.innerHTML);
});

test('workspace console agent switch isolates model/provider/effort, guards live process & ws defaults, drops stale probes, and preserves turn badge', async () => {
  const { context, elements } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);

  const ensureEl = id => {
    let el = elements.get(id);
    if (!el) {
      el = {
        id,
        innerHTML: '',
        textContent: '',
        className: '',
        value: '',
        options: [],
        classList: {
          _s: new Set(),
          add(c) { this._s.add(c); },
          remove(c) { this._s.delete(c); },
          toggle(c, f) { if (f === undefined ? !this._s.has(c) : f) this._s.add(c); else this._s.delete(c); },
          contains(c) { return this._s.has(c); },
        },
        querySelector() { return null; },
        querySelectorAll() { return []; },
        addEventListener() {},
        contains() { return false; },
        matches() { return false; },
      };
      elements.set(id, el);
    }
    return el;
  };

  state.clusterProfiles = [
    { profile: { id: 'agy', name: 'AGY', version: '1.0.0', available: true } },
    { profile: { id: 'workorch', name: 'WorkOrch', version: 'v0.2.0', available: true } },
  ];
  state.nodes = [
    {
      node_id: 'NODE-1',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      tunnel_connected: true,
      host_info: {
        agent_profiles: [
          { id: 'agy', available: true },
          { id: 'workorch', available: false },
        ],
      },
    },
  ];
  state.workspaces = [
    {
      workspace_id: 'WS-SW',
      name: 'Switch WS',
      assigned_node_id: 'NODE-1',
      status: 'IDLE',
      default_acp_profile: 'agy',
      default_acp_model: 'gemini-pro-orchestrator-neon',
    },
  ];
  state.liveConsole = {
    ...state.liveConsole,
    open: true,
    wsId: 'WS-SW',
    channel: 'acp',
    interactive: true,
    sessionKey: 'main',
    sessionKeys: ['main', 'wo-sess'],
    agentProfile: 'agy',
    epoch: 1,
    detail: {
      workspace: state.workspaces[0],
      items: [
        {
          item_id: 'ITM-AGY-1',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'main', agent_profile: 'agy' },
        },
        {
          item_id: 'ITM-WO-1',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'wo-sess', agent_profile: 'workorch' },
        },
      ],
    },
    snapshot: {
      sessions: [
        {
          session_key: 'main',
          agent_profile: 'agy',
          status: 'IDLE',
          current_model: 'gemini-pro-orchestrator-neon',
          current_model_name: 'Orchestrator (Neon)',
          available_models: [
            { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
            { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
          ],
          available_thought_levels: [],
        },
      ],
    },
    turnsBySession: {
      main: {
        agentProfile: 'agy',
        pendingAgentProfile: null,
        pendingByProfile: {},
        turnOrder: [1],
        turns: {
          1: {
            turnIndex: 1,
            agentProfile: 'agy',
            itemId: 'ITM-AGY-1',
            completed: true,
            modelId: 'gemini-pro-orchestrator-neon',
            modelName: 'Orchestrator (Neon)',
            assistantText: 'hello from agy',
          },
        },
        currentModel: 'gemini-pro-orchestrator-neon',
        currentModelName: 'Orchestrator (Neon)',
        availableModels: [
          { value: 'gemini-pro-orchestrator-neon', name: 'Orchestrator (Neon)' },
          { value: 'gemini-4-neon', name: 'Gemini 4 Neon' },
        ],
        availableThoughtLevels: [],
        currentProvider: null,
        currentProviderName: null,
        availableProviders: [],
      },
      'wo-sess': {
        agentProfile: 'workorch',
        pendingAgentProfile: null,
        pendingByProfile: {},
        turnOrder: [],
        turns: {},
        seenSeqs: new Set(),
        seenContentKeys: new Set(),
        events: [],
        availableProviders: [],
      },
    },
    profileOptionsByKey: {},
    _profileOptionsLoadingProfile: '',
    _profileOptionsReqSeq: 0,
    executions: [],
  };

  let sentCmds = [];
  let patchedWorkspaces = [];
  api.sendWorkspaceInput = async (_wsId, body) => {
    sentCmds.push(body);
    return { accepted: true };
  };
  api.patchWorkspace = async (_wsId, patch) => {
    patchedWorkspaces.push(patch);
    return { ...state.workspaces[0], ...patch };
  };

  // 1) Initial AGY state renders Orchestrator (Neon) and Effort: 自适应.
  const pill = ensureEl('wc-acp-model-effort-pill');
  const compatWarn = ensureEl('wc-profile-compat-warn');
  vm.runInContext(`renderWorkspaceConsoleControls()`, context);
  assert.ok(pill.innerHTML.includes('Orchestrator (Neon)'), pill.innerHTML);
  assert.ok(pill.innerHTML.includes('自适应'), pill.innerHTML);
  assert.ok(compatWarn.classList.contains('hidden'));

  // 2) Switch to workorch: immediately clears AGY options, updates compat warning, preserves Turn #1 agy badge.
  let resolveWoProbe;
  api.getWorkspaceAcpProfileOptions = async (_wsId, prof) => {
    assert.equal(prof, 'workorch');
    return new Promise(res => {
      resolveWoProbe = res;
    });
  };
  state.liveConsole.agentProfile = 'workorch';
  vm.runInContext(`renderWorkspaceConsoleControls()`, context);
  assert.ok(!pill.innerHTML.includes('Orchestrator (Neon)'), 'AGY model must clear immediately on switch');
  assert.ok(!pill.innerHTML.includes('自适应'), 'AGY adaptive effort must clear immediately on switch');
  assert.ok(!compatWarn.classList.contains('hidden'), 'compat warning must update for unavailable workorch');
  assert.ok(compatWarn.textContent.includes('workorch'));

  const turnCardHtml = vm.runInContext(
    `renderAcpTurnCard(state.liveConsole.turnsBySession.main.turns[1])`,
    context
  );
  assert.ok(turnCardHtml.includes('>agy</span>'), 'historical turn badge must stay agy');
  assert.ok(!turnCardHtml.includes('>workorch</span>'));

  // Kick off live probe and resolve WorkOrch real options -> Provider disabled until live session.
  const probePromise = vm.runInContext(
    `fetchWorkspaceAcpProfileOptionsAsync('WS-SW', 'workorch')`,
    context
  );
  resolveWoProbe({
    workspace_id: 'WS-SW',
    agent_profile: 'workorch',
    source: 'probed',
    current_provider: 'openai',
    current_provider_name: 'openai',
    available_providers: [
      { value: 'openai', name: 'openai' },
      { value: 'anthropic', name: 'anthropic' },
    ],
    current_model: 'gpt-4o',
    current_model_name: 'gpt-4o',
    available_models: [
      { value: 'gpt-4o', name: 'gpt-4o' },
      { value: 'o3', name: 'o3' },
    ],
    current_thought_level: 'medium',
    current_thought_level_name: 'Medium',
    available_thought_levels: [
      { value: 'low', name: 'Low' },
      { value: 'medium', name: 'Medium' },
      { value: 'high', name: 'High' },
    ],
  });
  await probePromise;
  assert.ok(pill.innerHTML.includes('data-acp-config-select="provider"'), pill.innerHTML);
  const provSelMatch = pill.innerHTML.match(/<select[^>]*data-acp-config-select="provider"[^>]*>/);
  assert.ok(provSelMatch, 'provider select must render');
  const provTagNoClass = provSelMatch[0].replace(/\sclass="[^"]*"/, '');
  assert.ok(/\bdisabled\b/.test(provTagNoClass), 'provider select must be disabled without live workorch session');
  assert.ok(pill.innerHTML.includes('o3'), pill.innerHTML);
  assert.ok(pill.innerHTML.includes('High'), pill.innerHTML);

  // 3) Changing workorch model while main runs live agy must NOT send SET_SESSION_CONFIG_OPTION or patch ws defaults.
  await vm.runInContext(`submitAcpConfigOptionChange('model', 'o3', 'o3')`, context);
  assert.equal(sentCmds.length, 0, 'must not send config option command to mismatched agy live session');
  assert.equal(patchedWorkspaces.length, 0, 'must not overwrite agy workspace default_acp_model with workorch model');
  assert.ok(pill.innerHTML.includes('下轮生效'), pill.innerHTML);

  // 4) Switching back to agy restores AGY model/effort and does NOT leak workorch pending 'o3'.
  state.liveConsole.agentProfile = 'agy';
  vm.runInContext(`renderWorkspaceConsoleControls()`, context);
  assert.ok(pill.innerHTML.includes('Orchestrator (Neon)'), pill.innerHTML);
  assert.ok(!pill.innerHTML.includes('o3'), 'workorch pending model must not leak into agy');
  const agyMeta = vm.runInContext(`resolveActiveSessionModelEffort('main', 'agy')`, context);
  assert.equal(agyMeta.modelId, 'gemini-pro-orchestrator-neon');
  assert.equal(agyMeta.availableProviders.length, 0);

  // 5) Out-of-order stale probe response must be discarded by _profileOptionsReqSeq.
  delete state.liveConsole.profileOptionsByKey.workorch;
  let resolveStale;
  api.getWorkspaceAcpProfileOptions = async () =>
    new Promise(res => {
      resolveStale = res;
    });
  const stalePromise = vm.runInContext(
    `fetchWorkspaceAcpProfileOptionsAsync('WS-SW', 'workorch', { force: true })`,
    context
  );
  // Simulate a newer probe superseding the stale one.
  state.liveConsole._profileOptionsReqSeq += 1;
  state.liveConsole._profileOptionsLoadingProfile = '';
  resolveStale({
    workspace_id: 'WS-SW',
    agent_profile: 'workorch',
    source: 'probed',
    current_model: 'stale-model-should-drop',
    available_models: [{ value: 'stale-model-should-drop', name: 'Stale' }],
  });
  await stalePromise;
  assert.ok(!state.liveConsole.profileOptionsByKey.workorch, 'stale probe response must be dropped');

  // 6) Cross-engine applyAcpModelEffortPayload clears old models & providers cleanly.
  const b = state.liveConsole.turnsBySession.main;
  vm.runInContext(
    `applyAcpModelEffortPayload(state.liveConsole.turnsBySession.main, null, {
      agent_profile: 'workorch',
      current_model: 'gpt-4o',
      available_models: [],
      current_provider: 'openai',
      available_providers: [{ value: 'openai', name: 'openai' }],
    }, true, 'main')`,
    context
  );
  assert.equal(b.agentProfile, 'workorch');
  assert.equal(b.availableModels.length, 0);
  assert.equal(b.availableProviders.length, 1);

  vm.runInContext(
    `applyAcpModelEffortPayload(state.liveConsole.turnsBySession.main, null, {
      agent_profile: 'agy',
      current_model: 'gemini-4-neon',
      available_models: [{ value: 'gemini-4-neon', name: 'Gemini 4 Neon' }],
    }, true, 'main')`,
    context
  );
  assert.equal(b.agentProfile, 'agy');
  assert.equal(b.currentProvider, null);
  assert.equal(b.availableProviders.length, 0);

  // 7) switchConsoleSession syncs lc.agentProfile to target session's agent_profile.
  api.getWorkspaceSessionHistory = async () => ({ events: [] });
  await vm.runInContext(`switchConsoleSession('wo-sess')`, context);
  assert.equal(state.liveConsole.sessionKey, 'wo-sess');
  assert.equal(state.liveConsole.agentProfile, 'workorch');
});

test('RCY-FDE8AA5CE6A0 regressions: force=true query, pendingByProfile reset, extra_meta object/JSON models, history replay & endpoint cache invalidation', async () => {
  const { context, elements } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);

  // [F-01] getWorkspaceAcpProfileOptions sends force=true (never force=1).
  let capturedUrl = '';
  const origReq = api._request;
  api._request = async url => {
    capturedUrl = url;
    return { source: 'probed' };
  };
  await api.getWorkspaceAcpProfileOptions('WS-F01', 'workorch', { force: true });
  assert.ok(capturedUrl.includes('agent_profile=workorch'), capturedUrl);
  assert.ok(capturedUrl.includes('force=true'), `expected force=true in ${capturedUrl}`);
  assert.ok(!capturedUrl.includes('force=1'), `must not send force=1 in ${capturedUrl}`);
  api._request = origReq;

  // [F-03] Incoming live model & thought levels reset stale cleared flags inside pendingByProfile.
  state.liveConsole = {
    ...state.liveConsole,
    open: true,
    wsId: 'WS-F03',
    channel: 'acp',
    interactive: true,
    sessionKey: 'main',
    agentProfile: 'agy',
    snapshot: { sessions: [{ session_key: 'main', agent_profile: 'agy' }] },
    turnsBySession: {
      main: {
        agentProfile: 'agy',
        pendingByProfile: {
          agy: {
            pendingModel: '',
            pendingThoughtLevel: '',
            _modelCleared: true,
            _thoughtLevelCleared: true,
            _thoughtLevelsCleared: true,
          },
        },
        turnOrder: [],
        turns: {},
        seenSeqs: new Set(),
        seenContentKeys: new Set(),
        events: [],
        availableModels: [],
        availableThoughtLevels: [],
        availableProviders: [],
      },
    },
    profileOptionsByKey: {},
    _profileOptionsLoadingProfile: '',
    _profileOptionsReqSeq: 0,
    executions: [],
  };
  vm.runInContext(
    `applyAcpModelEffortPayload(state.liveConsole.turnsBySession.main, null, {
      agent_profile: 'agy',
      current_model: 'gemini-4-neon',
      current_model_name: 'Gemini 4 Neon',
      current_thought_level: 'high',
      current_thought_level_name: 'High',
      available_models: [{ value: 'gemini-4-neon', name: 'Gemini 4 Neon' }],
      available_thought_levels: [
        { value: 'low', name: 'Low' },
        { value: 'high', name: 'High' },
      ],
    }, true, 'main')`,
    context
  );
  const f03Meta = vm.runInContext(`resolveActiveSessionModelEffort('main', 'agy')`, context);
  assert.equal(f03Meta.modelId, 'gemini-4-neon');
  assert.equal(f03Meta.thoughtLevel, 'high');
  assert.equal(f03Meta.availableThoughtLevels.length, 2);
  const f03Pend = state.liveConsole.turnsBySession.main.pendingByProfile.agy;
  assert.equal(f03Pend._modelCleared, false);
  assert.equal(f03Pend._thoughtLevelCleared, false);
  assert.equal(f03Pend._thoughtLevelsCleared, false);

  // [F-05] resolveBoundWorkorchEndpointPreview handles plain JSON object extra_meta and JSON array models.
  state.resources = [
    {
      resource_id: 'RES-EP-OBJ',
      spec: {
        kind: 'ENDPOINT',
        extra_meta: {
          api_style: 'openai',
          model: 'gpt-4.1',
          models: 'gpt-4.1,o3',
          reasoning_effort: 'high',
        },
      },
    },
    {
      resource_id: 'RES-EP-JSON',
      spec: {
        kind: 'ENDPOINT',
        extra_meta: {
          api_style: 'anthropic',
          model: 'claude-sonnet-4',
          models: '["claude-sonnet-4","claude-opus-4"]',
        },
      },
    },
  ];
  const epObjPreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ acp_llm_endpoint_resource_id: 'RES-EP-OBJ' }, 'workorch')`,
    context
  );
  assert.equal(epObjPreview.modelId, 'gpt-4.1');
  assert.equal(epObjPreview.providerId, 'openai');
  assert.equal(epObjPreview.thoughtLevel, 'high');
  assert.deepEqual(
    Array.from(epObjPreview.availableModels.map(m => m.value)),
    ['gpt-4.1', 'o3']
  );
  const epJsonPreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ acp_llm_endpoint_resource_id: 'RES-EP-JSON' }, 'workorch')`,
    context
  );
  assert.equal(epJsonPreview.providerId, 'anthropic');
  assert.deepEqual(
    Array.from(epJsonPreview.availableModels.map(m => m.value)),
    ['claude-sonnet-4', 'claude-opus-4']
  );

  // [F-06] Historical CONFIG_OPTION_UPDATE replay must NOT populate profileOptionsByKey.
  state.liveConsole.profileOptionsByKey = {};
  state.liveConsole.rawEvents = [];
  state.liveConsole.agentProfile = 'workorch';
  vm.runInContext(
    `ingestSessionUpdate({
      seq: 1,
      session_key: 'main',
      turn_index: 0,
      kind: 'CONFIG_OPTION_UPDATE',
      payload: {
        agent_profile: 'workorch',
        current_model: 'old-hist-model',
        available_models: [{ value: 'old-hist-model', name: 'Old Hist' }],
      },
    }, { fromHistory: true })`,
    context
  );
  assert.equal(
    state.liveConsole.profileOptionsByKey.workorch,
    undefined,
    'historical replay must not write profileOptionsByKey'
  );
  const probeCalls = [];
  api.getWorkspaceAcpProfileOptions = async (wsId, prof, opts) => {
    probeCalls.push({ wsId, prof, opts });
    return {
      workspace_id: wsId,
      agent_profile: prof,
      source: 'probed',
      current_model: 'fresh-live-model',
      available_models: [{ value: 'fresh-live-model', name: 'Fresh' }],
    };
  };
  await vm.runInContext(
    `fetchWorkspaceAcpProfileOptionsAsync('WS-F03', 'workorch')`,
    context
  );
  assert.equal(probeCalls.length, 1, 'must still probe live options after historical replay');
  assert.equal(state.liveConsole.profileOptionsByKey.workorch?.modelId, 'fresh-live-model');

  // [F-06] applyFetchedConsoleState invalidates profileOptionsByKey when endpoint resource ID changes.
  state.liveConsole.detail = {
    workspace: {
      workspace_id: 'WS-F03',
      status: 'IDLE',
      assigned_node_id: 'NODE-1',
      acp_llm_endpoint_resource_id: 'RES-EP-OBJ',
    },
    items: [],
  };
  // Prevent DOM errors in applyFetchedConsoleState helper lookups.
  for (const id of ['wc-acp-model-effort-pill', 'wc-profile-compat-warn']) {
    if (!elements.get(id)) {
      elements.set(id, makeEl(id));
    }
  }
  vm.runInContext(
    `applyFetchedConsoleState('WS-F03', {
      workspace: {
        workspace_id: 'WS-F03',
        status: 'IDLE',
        assigned_node_id: 'NODE-1',
        acp_llm_endpoint_resource_id: 'RES-EP-JSON',
      },
      items: [],
    }, null)`,
    context
  );
  await new Promise(r => setTimeout(r, 0));
  assert.ok(probeCalls.length >= 2, 'endpoint change must trigger force refetch');
  assert.equal(probeCalls[probeCalls.length - 1].opts?.force, true);
  assert.equal(
    state.liveConsole.profileOptionsByKey.workorch?.modelId,
    'fresh-live-model',
    'refetch resolves with fresh options after clearing stale cache'
  );
});

test('workorch v0.3.0 UI: option descriptions, unconfigured marker, protocol effort suppression, inject badge, and extra endpoints', () => {
  assert.ok(indexHtmlRaw.includes('id="cw-acp-llm-extra-endpoints"'));
  assert.ok(indexHtmlRaw.includes('id="pm-acp-llm-extra-endpoints"'));
  assert.ok(!/\son[a-z]+\s*=/i.test(indexHtmlRaw));

  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);

  // 1) Host drawer displays `inject` badge when provider_injection_supported=true.
  state.nodes = [
    {
      node_id: 'NODE-V030',
      name: 'V030 Node',
      endpoint: 'tunnel://node-v030',
      zone: 'default',
      admin_status: 'ACTIVE',
      health_status: 'HEALTHY',
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 5,
      mem_usage_pct: 10,
      disk_total_mb: 10000,
      disk_used_mb: 1000,
      capability_tags: ['acp:workorch'],
      last_report_seq: 1,
      host_info: {
        os_family: 'linux',
        agent_profiles: [
          {
            id: 'workorch',
            name: 'WorkOrch',
            driver: 'ACP_AGENT',
            version: '0.3.0',
            available: true,
            source: 'auto',
            steering_supported: true,
            provider_injection_supported: true,
          },
        ],
      },
    },
  ];
  vm.runInContext(`renderHostDrawer('NODE-V030')`, context);
  assert.ok(elements.get('host-drawer-body').innerHTML.includes('>inject</span>'));

  // 2) Pill renders description tooltips, (未配置) label, and suppresses effort for anthropic / empty reasoning_effort.
  state.liveConsole.open = true;
  state.liveConsole.channel = 'acp';
  state.liveConsole.interactive = true;
  state.liveConsole.wsId = 'WS-V030';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch';
  state.liveConsole.detail = {
    workspace: {
      workspace_id: 'WS-V030',
      default_acp_profile: 'workorch',
      default_acp_thought_level: 'high',
    },
    items: [],
  };
  state.liveConsole.turnsBySession = {
    main: {
      turnOrder: [1],
      turns: { 1: { turnIndex: 1, agentProfile: 'workorch', modelId: 'old-m', thoughtLevel: 'high' } },
      pendingByProfile: {},
    },
  };
  state.liveConsole.snapshot = {
    sessions: [
      {
        session_key: 'main',
        agent_profile: 'workorch',
        current_provider: 'corp-anth',
        current_provider_name: 'corp-anth',
        available_providers: [
          { value: 'corp-anth', name: 'corp-anth', description: 'anthropic · claude-sonnet-4 · image, cache' },
          { value: 'local-unconf', name: 'local-unconf', description: 'openai · gpt-4.1' },
        ],
        current_model: 'claude-sonnet-4',
        available_models: [
          { value: 'claude-sonnet-4', name: 'claude-sonnet-4', description: 'ctx 200k · max 8k' },
        ],
        available_thought_levels: [],
        active_provider_capabilities: {
          protocol: 'anthropic',
          configured: true,
          image_input: true,
          reasoning_effort: [],
        },
        provider_descriptors: [
          { name: 'corp-anth', capabilities: { protocol: 'anthropic', configured: true, reasoning_effort: [] } },
          { name: 'local-unconf', capabilities: { protocol: 'openai', configured: false, reasoning_effort: ['low', 'high'] } },
        ],
      },
    ],
  };
  const resolved = vm.runInContext(`resolveActiveSessionModelEffort('main', 'workorch')`, context);
  assert.equal(resolved.effortUnsupported, true);
  assert.equal(resolved.thoughtLevel, '');
  vm.runInContext('renderAcpModelEffortPill()', context);
  const pillHtml = elements.get('wc-acp-model-effort-pill').innerHTML;
  assert.ok(pillHtml.includes('title="anthropic · claude-sonnet-4 · image, cache"'), pillHtml);
  assert.ok(pillHtml.includes('title="ctx 200k · max 8k"'), pillHtml);
  assert.ok(pillHtml.includes('local-unconf (未配置)'), pillHtml);
  assert.ok(pillHtml.includes('>不支持</span>'), pillHtml);
  assert.ok(!pillHtml.includes('High'), 'must not borrow stale high effort on anthropic');

  // 3) Extra endpoint selector excludes primary endpoint and round-trips selections.
  state.resources = [
    { resource_id: 'EP-1', name: 'Primary', default_alias: 'ep1', spec: { kind: 'ENDPOINT' } },
    { resource_id: 'EP-2', name: 'Backup', default_alias: 'ep2', spec: { kind: 'ENDPOINT' } },
    { resource_id: 'KV-1', name: 'Ignored', default_alias: 'kv1', spec: { kind: 'KV_CONFIG' } },
  ];
  const extraEl = elements.get('pm-acp-llm-extra-endpoints');
  vm.runInContext(`populateExtraLlmEndpointsList(document.getElementById('pm-acp-llm-extra-endpoints'), ['EP-1', 'EP-2'], 'EP-1')`, context);
  assert.ok(!extraEl.innerHTML.includes('data-extra-llm-ep-id="EP-1"'));
  assert.ok(extraEl.innerHTML.includes('data-extra-llm-ep-id="EP-2"'));
  assert.ok(!extraEl.innerHTML.includes('data-extra-llm-ep-id="KV-1"'));
  const selected = vm.runInContext(`readExtraLlmEndpointsSelection(document.getElementById('pm-acp-llm-extra-endpoints'), 'EP-1')`, context);
  assert.deepEqual([...selected], ['EP-2']);
});

test('RCY-75C540DAF3D8 F-01 & F-05: extra-only preview has no default hijack, provider hot-switch refreshes/clears caps without borrowing primary caps', async () => {
  const { context, elements } = loadAppHarness();
  const { state, api } = vm.runInContext('({ state, api })', context);

  // [F-01] Extra-only workspace preview omits default provider/model/caps.
  state.resources = [
    {
      resource_id: 'EP-EXTRA',
      name: 'Extra Anth',
      default_alias: 'extra_anth',
      spec: {
        kind: 'ENDPOINT',
        endpoint_url: 'https://api.anthropic.com/v1/messages',
        credential_slots: [{ role: 'api_token', credential_id: 'C1' }],
        extra_meta: { api_style: 'anthropic', model: 'claude-sonnet-4' },
      },
    },
  ];
  const extraOnlyPreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ acp_llm_endpoint_resource_id: '', acp_llm_extra_endpoint_resource_ids: ['EP-EXTRA'] }, 'workorch')`,
    context
  );
  assert.equal(extraOnlyPreview.providerId, '');
  assert.equal(extraOnlyPreview.modelId, '');
  assert.equal(extraOnlyPreview.activeProviderCapabilities, null);
  assert.equal(extraOnlyPreview.providerDescriptors.length, 1);

  // [F-05] Hot-switching provider via submitAcpConfigOptionChange when snapshot omits inline active_provider_capabilities
  // refreshes from providerDescriptors and never borrows stale primary probedOpts capabilities.
  state.liveConsole.open = true;
  state.liveConsole.channel = 'acp';
  state.liveConsole.interactive = true;
  state.liveConsole.wsId = 'WS-F05';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch';
  state.liveConsole.detail = { workspace: { workspace_id: 'WS-F05', default_acp_profile: 'workorch' }, items: [] };
  state.liveConsole.profileOptionsByKey = {
    workorch: {
      source: 'probed',
      providerId: 'primary_ds',
      activeProviderCapabilities: { protocol: 'deepseek', configured: true, image_input: true, reasoning_effort: ['low', 'high'] },
      providerDescriptors: [],
    },
  };
  const dsDesc = { name: 'primary_ds', capabilities: { protocol: 'deepseek', configured: true, image_input: true, reasoning_effort: ['low', 'high'] } };
  const anthDesc = { name: 'backup_anth', capabilities: { protocol: 'anthropic', configured: true, image_input: false, reasoning_effort: [] } };
  state.liveConsole.turnsBySession = {
    main: {
      agentProfile: 'workorch',
      currentProvider: 'primary_ds',
      currentProviderName: 'primary_ds',
      availableProviders: [{ value: 'primary_ds', name: 'primary_ds' }, { value: 'backup_anth', name: 'backup_anth' }],
      activeProviderCapabilities: dsDesc.capabilities,
      providerDescriptors: [dsDesc, anthDesc],
      turnOrder: [],
      turns: {},
      pendingByProfile: {},
    },
  };
  state.liveConsole.snapshot = {
    sessions: [
      {
        session_key: 'main',
        agent_profile: 'workorch',
        current_provider: 'primary_ds',
        available_providers: [{ value: 'primary_ds', name: 'primary_ds' }, { value: 'backup_anth', name: 'backup_anth' }],
        active_provider_capabilities: dsDesc.capabilities,
        provider_descriptors: [dsDesc, anthDesc],
      },
    ],
  };
  api.sendWorkspaceInput = async () => ({ accepted: true });
  api.getWorkspaceRuntime = async () => ({
    sessions: [
      {
        session_key: 'main',
        agent_profile: 'workorch',
        current_provider: 'backup_anth',
        current_provider_name: 'backup_anth',
        current_model: 'claude-sonnet-4',
        available_providers: [{ value: 'primary_ds', name: 'primary_ds' }, { value: 'backup_anth', name: 'backup_anth' }],
        available_thought_levels: [],
        provider_descriptors: [dsDesc, anthDesc],
      },
    ],
  });
  await vm.runInContext(`submitAcpConfigOptionChange('provider', 'backup_anth', 'backup_anth')`, context);
  const afterSwitch = vm.runInContext(`resolveActiveSessionModelEffort('main', 'workorch')`, context);
  assert.equal(afterSwitch.providerId, 'backup_anth');
  assert.equal(afterSwitch.activeProviderCapabilities?.protocol, 'anthropic');
  assert.equal(afterSwitch.activeProviderCapabilities?.image_input, false);
  assert.equal(afterSwitch.effortUnsupported, true);
  assert.ok(elements.get('wc-acp-model-effort-pill').innerHTML.includes('>不支持</span>'));

  // Full snapshot with unknown provider clears capabilities to null and does NOT borrow primary_ds probedOpts caps.
  vm.runInContext(
    `applyAcpModelEffortPayload(state.liveConsole.turnsBySession.main, null, {
      agent_profile: 'workorch',
      current_provider: 'mystery_prov',
      available_providers: [{ value: 'mystery_prov', name: 'mystery_prov' }],
      provider_descriptors: [],
    }, true, 'main')`,
    context
  );
  const afterUnknown = vm.runInContext(`resolveActiveSessionModelEffort('main', 'workorch')`, context);
  assert.equal(afterUnknown.providerId, 'mystery_prov');
  assert.equal(afterUnknown.activeProviderCapabilities, null);
});

test('G-04 & G-06.2: single-primary alias naming matches v0.3+ injection and custom workorch profile ID is recognized', () => {
  const { context, elements } = loadAppHarness();
  const { state } = vm.runInContext('({ state })', context);
  state.resources = [
    {
      resource_id: 'RES-CORP-OA',
      name: 'Corp OpenAI',
      default_alias: 'corp_llm',
      spec: {
        kind: 'ENDPOINT',
        endpoint_url: 'https://api.openai.com/v1',
        credential_slots: [{ role: 'api_token', credential_id: 'C1' }],
        extra_meta: { api_style: 'openai', model: 'gpt-4.1' },
      },
    },
    {
      resource_id: 'RES-CORP-ANTH',
      name: 'Corp Anth',
      default_alias: 'corp_anth',
      spec: {
        kind: 'ENDPOINT',
        endpoint_url: 'https://api.anthropic.com/v1/messages',
        credential_slots: [{ role: 'api_token', credential_id: 'C2' }],
        extra_meta: { api_style: 'anthropic', model: 'claude-sonnet-4' },
      },
    },
  ];
  // 1) Offline / no node info: single primary uses default_alias ('corp_llm').
  state.nodes = [];
  state.clusterProfiles = [];
  const offlinePreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ acp_llm_endpoint_resource_id: 'RES-CORP-OA' }, 'workorch')`,
    context
  );
  assert.equal(offlinePreview.providerId, 'corp_llm');

  // 2) Explicitly legacy node (available=true, provider_injection_supported=false): falls back to protocol ('openai').
  state.nodes = [
    {
      node_id: 'NODE-LEGACY',
      name: 'Legacy Node',
      endpoint: 'tunnel://legacy',
      zone: 'default',
      admin_status: 'ACTIVE',
      health_status: 'HEALTHY',
      host_info: {
        os_family: 'linux',
        agent_profiles: [
          {
            id: 'workorch',
            name: 'WorkOrch',
            driver: 'ACP_AGENT',
            version: '0.2.0',
            available: true,
            provider_injection_supported: false,
            is_workorch: true,
          },
        ],
      },
    },
    {
      node_id: 'NODE-CUSTOM',
      name: 'Custom WorkOrch Node',
      endpoint: 'tunnel://custom',
      zone: 'default',
      admin_status: 'ACTIVE',
      health_status: 'HEALTHY',
      max_slots: 4,
      used_slots: 0,
      cpu_usage_pct: 5,
      mem_usage_pct: 10,
      disk_total_mb: 10000,
      disk_used_mb: 1000,
      capability_tags: ['acp:workorch-cn'],
      last_report_seq: 1,
      host_info: {
        os_family: 'linux',
        agent_profiles: [
          {
            id: 'workorch-cn',
            name: 'WorkOrch CN',
            driver: 'ACP_AGENT',
            version: '0.3.1',
            available: true,
            provider_injection_supported: true,
            is_workorch: true,
          },
        ],
      },
    },
  ];
  const legacyPreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ assigned_node_id: 'NODE-LEGACY', acp_llm_endpoint_resource_id: 'RES-CORP-OA' }, 'workorch')`,
    context
  );
  assert.equal(legacyPreview.providerId, 'openai');

  // 3) Custom profile ID with is_workorch=true gets preview, anthropic effort suppression, and hides install banner.
  const customPreview = vm.runInContext(
    `resolveBoundWorkorchEndpointPreview({ assigned_node_id: 'NODE-CUSTOM', acp_llm_endpoint_resource_id: 'RES-CORP-ANTH' }, 'workorch-cn')`,
    context
  );
  assert.ok(customPreview, 'custom workorch profile ID must produce endpoint preview');
  assert.equal(customPreview.providerId, 'corp_anth');
  assert.equal(customPreview.thoughtLevel, '');

  state.liveConsole.open = true;
  state.liveConsole.channel = 'acp';
  state.liveConsole.wsId = 'WS-CUSTOM-WO';
  state.liveConsole.sessionKey = 'main';
  state.liveConsole.agentProfile = 'workorch-cn';
  state.liveConsole.detail = {
    workspace: {
      workspace_id: 'WS-CUSTOM-WO',
      assigned_node_id: 'NODE-CUSTOM',
      default_acp_profile: 'workorch-cn',
      acp_llm_endpoint_resource_id: 'RES-CORP-ANTH',
    },
    items: [],
  };
  state.liveConsole.profileOptionsByKey = {};
  state.liveConsole.turnsBySession = {};
  state.liveConsole.snapshot = { sessions: [] };
  const resolvedCustom = vm.runInContext(
    `resolveActiveSessionModelEffort('main', 'workorch-cn')`,
    context
  );
  assert.equal(resolvedCustom.effortUnsupported, true);
  vm.runInContext(`renderHostDrawer('NODE-CUSTOM')`, context);
  assert.ok(
    !elements.get('host-drawer-body').innerHTML.includes('未检测到 WorkOrch (ACP) 引擎'),
    'custom is_workorch=true profile must suppress missing-WorkOrch banner'
  );
});
