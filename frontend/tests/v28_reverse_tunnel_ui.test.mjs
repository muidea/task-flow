import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import vm from 'node:vm';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const FRONTEND_DIR = path.resolve(__dirname, '..');

const appCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/app.js'), 'utf8');
const draftsCodeRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/drafts.js'), 'utf8');
const indexHtmlRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'index.html'), 'utf8');

function createV28TunnelHarness() {
  const domById = new Map();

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
      addEventListener() {},
      dispatchEvent() {},
      closest() {
        return null;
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

  const selectBlockRe = /<select[^>]*\bid="([a-zA-Z0-9_-]+)"[^>]*>([\s\S]*?)<\/select>/g;
  let sm;
  while ((sm = selectBlockRe.exec(indexHtmlRaw)) !== null) {
    const [, selId, body] = sm;
    const el = domById.get(selId);
    if (!el) continue;
    const optSel = /<option[^>]*\bvalue="([^"]*)"[^>]*\bselected\b/.exec(body)
      || /<option[^>]*\bselected\b[^>]*\bvalue="([^"]*)"/.exec(body)
      || /<option[^>]*\bvalue="([^"]*)"/.exec(body);
    if (optSel) el.value = optSel[1];
  }

  if (!domById.has('toast-box')) domById.set('toast-box', createEl('div', 'toast-box'));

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
      addEventListener() {},
    },
    window: null,
    Event: class Event {
      constructor(t) {
        this.type = t;
      }
    },
    TaskFlowApiClient: class MockApi {},
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '', origin: 'http://192.168.11.186:19080' };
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
      '\n;globalThis.__v28Hooks = { state, CONNECTION_MODE_META, resolveNodeConnectionMode, isNodeTunnelOffline, evalNodeCompat, evaluateNodeOnlineForAttach, selectBestNodeForPty, render, renderOverview, renderTopology, renderHostDrawer, renderUpdateDrawer, updateOnboardCommandPreview };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return { hooks: sandbox.__v28Hooks, domById };
}

test('HTML onboard panel is strict tunnel-only with zero legacy mode/port controls and zero inline handlers', () => {
  assert.doesNotMatch(indexHtmlRaw, /id="ob-connect-mode"/);
  assert.doesNotMatch(indexHtmlRaw, /id="ob-port-group"/);
  assert.doesNotMatch(indexHtmlRaw, /id="ob-port"/);
  assert.match(indexHtmlRaw, /Outbound 反向隧道/);
  assert.match(indexHtmlRaw, /placeholder="tunnel:\/\/node-02"/);
  assert.doesNotMatch(
    indexHtmlRaw,
    /\son(click|change|input|submit|keydown|keyup|mouseover|focus|blur)\s*=/i
  );
  assert.doesNotMatch(
    appCodeRaw,
    /\son(click|change|input|submit|keydown|keyup|mouseover|focus|blur)\s*=/i
  );

  const { hooks } = createV28TunnelHarness();
  assert.equal(hooks.CONNECTION_MODE_META.DIRECT, undefined);
  assert.ok(hooks.CONNECTION_MODE_META.TUNNEL);
  assert.ok(hooks.CONNECTION_MODE_META.TUNNEL_OFFLINE);
  assert.ok(hooks.CONNECTION_MODE_META.SIM);
});

test('renderTopology displays connection mode badges and disables upgrade when TUNNEL_OFFLINE', () => {
  const { hooks, domById } = createV28TunnelHarness();
  hooks.state.allWorkspaces = [];
  hooks.state.updateStatus = {
    latest_release: { version: '0.2.0-rc.66' },
    nodes: [
      {
        node_id: 'node-tunnel-off',
        update_available: true,
        can_upgrade: false,
        block_reason: '反向隧道未连接，暂无法下发升级指令',
        current_version: '0.2.0-rc.65',
        hosted_workspace_count: 0,
        busy_task_count: 0,
      },
      {
        node_id: 'node-tunnel-on',
        update_available: true,
        can_upgrade: true,
        current_version: '0.2.0-rc.65',
        hosted_workspace_count: 0,
        busy_task_count: 0,
      },
    ],
  };
  hooks.state.nodes = [
    {
      node_id: 'node-tunnel-on',
      name: 'Tunnel Online',
      endpoint: 'tunnel://node-tunnel-on',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      tunnel_connected_at: '2026-12-14T10:00:00Z',
      last_heartbeat_at: '2026-12-14T10:01:00Z',
      used_slots: 0,
      max_slots: 4,
      cpu_usage_pct: 5.0,
      mem_usage_pct: 20.0,
      disk_used_mb: 1000,
      disk_total_mb: 10000,
      capability_tags: ['Process'],
      host_info: { supports_idle_inplace_upgrade: true },
    },
    {
      node_id: 'node-tunnel-off',
      name: 'Tunnel Offline',
      endpoint: 'tunnel://node-tunnel-off',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'SUSPECT',
      connection_mode: 'TUNNEL_OFFLINE',
      tunnel_connected: false,
      last_heartbeat_at: '2026-12-14T09:50:00Z',
      used_slots: 0,
      max_slots: 4,
      cpu_usage_pct: 1.0,
      mem_usage_pct: 10.0,
      disk_used_mb: 1000,
      disk_total_mb: 10000,
      capability_tags: ['Process'],
      host_info: { supports_idle_inplace_upgrade: true },
    },
    {
      node_id: 'node-legacy-http',
      name: 'Legacy HTTP Row',
      endpoint: 'http://192.168.11.186:8081',
      zone: 'default',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL_OFFLINE',
      tunnel_connected: false,
      last_heartbeat_at: '2026-12-14T10:01:00Z',
      used_slots: 0,
      max_slots: 4,
      cpu_usage_pct: 2.0,
      mem_usage_pct: 15.0,
      disk_used_mb: 1000,
      disk_total_mb: 10000,
      capability_tags: ['Process'],
      host_info: {},
    },
  ];

  hooks.renderTopology();
  const gridHtml = domById.get('nodes-grid').innerHTML;
  assert.match(gridHtml, /反向隧道/);
  assert.match(gridHtml, /隧道断开/);
  assert.doesNotMatch(gridHtml, /直连/);
  assert.doesNotMatch(gridHtml, /data-action="upgrade-node"/);
  assert.doesNotMatch(gridHtml, /data-action="drain-node"/);
  assert.doesNotMatch(gridHtml, /data-action="cancel-update-job"/);
  assert.doesNotMatch(gridHtml, /版本维护/);

  hooks.renderUpdateDrawer();
  const drawerHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(drawerHtml, /反向隧道未连接，暂无法下发升级指令/);
  assert.doesNotMatch(drawerHtml, /data-action="upgrade-node" data-id="node-tunnel-off"/);
  assert.match(drawerHtml, /data-action="upgrade-node" data-id="node-tunnel-on"/);
});

test('renderHostDrawer renders connection mode badge and tunnel connection timestamp', () => {
  const { hooks, domById } = createV28TunnelHarness();
  hooks.state.nodes = [
    {
      node_id: 'node-win-nat',
      name: 'NAT Windows',
      endpoint: 'tunnel://node-win-nat',
      zone: 'az-nat',
      admin_status: 'ONLINE',
      health_status: 'HEALTHY',
      connection_mode: 'TUNNEL',
      tunnel_connected: true,
      tunnel_connected_at: '2026-12-14T08:30:00Z',
      last_heartbeat_at: '2026-12-14T08:31:00Z',
      last_report_seq: 42,
      cpu_usage_pct: 12.3,
      mem_usage_pct: 45.6,
      disk_used_mb: 2048,
      disk_total_mb: 20480,
      used_slots: 1,
      reserved_slots: 0,
      max_slots: 4,
      capability_tags: ['Process'],
      host_info: { os_family: 'windows', hosting_mode: 'WIN_SERVICE', agent_version: '0.2.0-rc.65' },
    },
    {
      node_id: 'node-nat-off',
      name: 'NAT Lost',
      endpoint: 'tunnel://node-nat-off',
      zone: 'az-nat',
      admin_status: 'ONLINE',
      health_status: 'UNREACHABLE',
      connection_mode: 'TUNNEL_OFFLINE',
      tunnel_connected: false,
      last_heartbeat_at: '2026-12-14T08:00:00Z',
      last_report_seq: 9,
      cpu_usage_pct: 0,
      mem_usage_pct: 0,
      disk_used_mb: 512,
      disk_total_mb: 10240,
      used_slots: 0,
      reserved_slots: 0,
      max_slots: 2,
      capability_tags: [],
      host_info: { os_family: 'linux' },
    },
  ];

  hooks.renderHostDrawer('node-win-nat');
  const onlineHtml = domById.get('host-drawer-body').innerHTML;
  assert.match(onlineHtml, /连接模式/);
  assert.match(onlineHtml, /反向隧道/);
  assert.match(onlineHtml, /隧道状态/);
  assert.match(onlineHtml, /已连接/);

  hooks.renderHostDrawer('node-nat-off');
  const offlineHtml = domById.get('host-drawer-body').innerHTML;
  assert.match(offlineHtml, /隧道断开/);
  assert.match(offlineHtml, /隧道未连接/);
});

test('updateOnboardCommandPreview emits tunnel-only flags across Windows, Linux, WSL, and CLI', () => {
  const { hooks, domById } = createV28TunnelHarness();
  const ctrlEl = domById.get('ob-control-url');
  const deployEl = domById.get('ob-deploy-source');
  const previewEl = domById.get('ob-cmd-preview');

  ctrlEl.value = 'http://192.168.11.186:19080';
  hooks.state.osCmdMode = 'windows';
  deployEl.value = 'intranet';
  hooks.updateOnboardCommandPreview();
  assert.match(previewEl.textContent, /-ControlUrl "http:\/\/192\.168\.11\.186:19080"/);
  assert.doesNotMatch(previewEl.textContent, /-ListenPort|-ConnectMode/);

  hooks.state.osCmdMode = 'linux';
  hooks.updateOnboardCommandPreview();
  assert.match(previewEl.textContent, /--control-url "http:\/\/192\.168\.11\.186:19080"/);
  assert.doesNotMatch(previewEl.textContent, /--connect-mode|--listen-port|--listen-addr/);

  hooks.state.osCmdMode = 'wsl';
  hooks.updateOnboardCommandPreview();
  assert.equal(domById.get('ob-wsl-hint').classList.contains('hidden'), false);
  assert.doesNotMatch(previewEl.textContent, /--connect-mode|--listen-port|--listen-addr/);

  deployEl.value = 'cli';
  hooks.updateOnboardCommandPreview();
  assert.match(previewEl.textContent, /--control-url "http:\/\/192\.168\.11\.186:19080"/);
  assert.doesNotMatch(previewEl.textContent, /--listen-addr|--connect-mode/);

  hooks.state.osCmdMode = 'windows';
  hooks.updateOnboardCommandPreview();
  assert.match(previewEl.textContent, /taskflow-agent\.exe/);
  assert.doesNotMatch(previewEl.textContent, /--listen-addr|--connect-mode/);
});

test('v28 hardening enforces TUNNEL_OFFLINE fallback for legacy rows, selector/attach/PTY exclusion, alerts, SIM drawer, and CLI flags', () => {
  const { hooks, domById } = createV28TunnelHarness();

  // 1. resolveNodeConnectionMode fallback priority matches strict tunnel-only backend enrich_node_view
  assert.equal(hooks.resolveNodeConnectionMode({ endpoint: 'sim://demo', tunnel_connected: true }), 'SIM');
  assert.equal(hooks.resolveNodeConnectionMode({ endpoint: 'http://10.0.0.2:8081', tunnel_connected: true }), 'TUNNEL');
  assert.equal(hooks.resolveNodeConnectionMode({ endpoint: 'tunnel://n1', tunnel_connected: false }), 'TUNNEL_OFFLINE');
  assert.equal(hooks.resolveNodeConnectionMode({ endpoint: 'http://10.0.0.2:8081', tunnel_connected: false }), 'TUNNEL_OFFLINE');
  assert.equal(hooks.resolveNodeConnectionMode({ endpoint: 'http://10.0.0.2:8081', connection_mode: 'DIRECT', tunnel_connected: false }), 'TUNNEL_OFFLINE');
  assert.equal(hooks.isNodeTunnelOffline({ endpoint: 'tunnel://n1', tunnel_connected: false }), true);
  assert.equal(hooks.isNodeTunnelOffline({ endpoint: 'http://10.0.0.2:8081', tunnel_connected: false }), true);
  assert.equal(hooks.isNodeTunnelOffline({ endpoint: 'tunnel://n1', tunnel_connected: true }), false);

  const tunOffNode = {
    node_id: 'node-tun-off-busy',
    name: 'Offline Busy',
    endpoint: 'tunnel://node-tun-off-busy',
    zone: 'default',
    admin_status: 'ONLINE',
    health_status: 'HEALTHY',
    connection_mode: 'TUNNEL_OFFLINE',
    tunnel_connected: false,
    available_slots: 4,
    max_slots: 4,
    used_slots: 0,
    cpu_usage_pct: 5.0,
    mem_usage_pct: 20.0,
    last_heartbeat_at: '2026-12-14T10:00:00Z',
    disk_used_mb: 100,
    disk_total_mb: 1000,
    disk_free_mb: 900,
    capability_tags: ['Process'],
    host_info: { supports_idle_inplace_upgrade: true },
  };
  const simNode = {
    node_id: 'node-sim',
    name: 'Sim Node',
    endpoint: 'sim://demo',
    zone: 'default',
    admin_status: 'ONLINE',
    health_status: 'HEALTHY',
    connection_mode: 'SIM',
    tunnel_connected: false,
    available_slots: 2,
    max_slots: 2,
    used_slots: 0,
    cpu_usage_pct: 1.0,
    mem_usage_pct: 10.0,
    last_heartbeat_at: '2026-12-14T10:00:00Z',
    disk_used_mb: 100,
    disk_total_mb: 1000,
    disk_free_mb: 900,
    capability_tags: ['Process'],
    host_info: {},
  };

  // 2. Scheduling, create-selector, attachment upload, and PTY auto-selection reject TUNNEL_OFFLINE
  const compatErrs = hooks.evalNodeCompat(tunOffNode, { required_slots: 1, disk_quota_mb: 100, affinity_tags: [] });
  assert.ok(compatErrs.some(e => e.includes('TUNNEL_OFFLINE')));
  const attachRes = hooks.evaluateNodeOnlineForAttach(tunOffNode, 'node-tun-off-busy', true);
  assert.equal(attachRes.ok, false);
  assert.match(attachRes.reason, /TUNNEL_OFFLINE/);

  hooks.state.allWorkspaces = [];
  hooks.state.nodes = [tunOffNode, simNode];
  assert.equal(hooks.selectBestNodeForPty({ required_slots: 1, disk_quota_mb: 10 })?.node_id, 'node-sim');

  // 3. Stale upd.can_upgrade=true and busyCnt>0 still render disabled '隧道未连接' on TUNNEL_OFFLINE, and renderUpdateStrip excludes it
  hooks.state.updateStatus = {
    control_version: '0.2.0-rc.65',
    control_platform: 'linux-x86_64',
    latest_release: { version: '0.2.0-rc.66' },
    nodes: [
      {
        node_id: 'node-tun-off-busy',
        update_available: true,
        can_upgrade: true,
        current_version: '0.2.0-rc.65',
        hosted_workspace_count: 1,
        busy_task_count: 1,
      },
    ],
  };
  hooks.state.overview = {
    status_breakdown: {},
    total_nodes: 2,
    schedulable_nodes: 1,
    total_slots: 6,
    used_slots: 0,
  };
  hooks.state.activeTab = 'overview';
  hooks.render();
  assert.equal(domById.get('nav-overview-badge').textContent, '1');
  assert.equal(domById.get('nav-nodes-warn').textContent, '1');
  assert.match(domById.get('overview-alerts').innerHTML, /隧道断开/);
  assert.match(domById.get('new-ws-node-select').innerHTML, /<option value="node-tun-off-busy" disabled>.*隧道断开<\/option>/);

  hooks.state.activeTab = 'topology';
  hooks.render();
  assert.equal(domById.get('cluster-update-strip'), undefined);
  assert.doesNotMatch(domById.get('nodes-grid').innerHTML, /data-action="upgrade-node"/);
  assert.doesNotMatch(domById.get('nodes-grid').innerHTML, /版本维护/);
  hooks.renderUpdateDrawer();
  const drawerHtml = domById.get('update-drawer-body').innerHTML;
  assert.match(drawerHtml, /批量升级可升级节点 \(0\)/);
  assert.match(drawerHtml, /反向隧道未连接，暂无法下发升级指令/);
  assert.doesNotMatch(drawerHtml, /data-action="upgrade-node" data-id="node-tun-off-busy"/);

  // 4. renderHostDrawer renders '模拟节点（无隧道）' for SIM nodes
  hooks.renderHostDrawer('node-sim');
  assert.match(domById.get('host-drawer-body').innerHTML, /模拟节点（无隧道）/);

  // 5. WSL CLI omits legacy --listen-addr and --connect-mode
  hooks.state.osCmdMode = 'wsl';
  domById.get('ob-deploy-source').value = 'cli';
  hooks.updateOnboardCommandPreview();
  assert.doesNotMatch(domById.get('ob-cmd-preview').textContent, /--listen-addr|--connect-mode/);
});
