import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const indexHtml = fs.readFileSync(path.join(frontendDir, 'index.html'), 'utf8');
const apiSrc = fs.readFileSync(path.join(frontendDir, 'src/api.js'), 'utf8');
const draftsSrc = fs.readFileSync(path.join(frontendDir, 'src/drafts.js'), 'utf8');
const appSrc = fs.readFileSync(path.join(frontendDir, 'src/app.js'), 'utf8');

test('v2.20 HTML preserves 5 nav items, 3-column runtime strip, modal shell, and zero inline handlers', () => {
  const navButtons = indexHtml.match(/<button[^>]+data-tab="[^"]+"[^>]*class="nav-btn/g) || [];
  assert.equal(navButtons.length, 5, 'left sidebar must keep exactly 5 main nav items');
  assert.ok(indexHtml.includes('id="overview-runtime-strip" class="grid grid-cols-1 lg:grid-cols-3 gap-4"'));
  for (const id of [
    'self-inspection-modal',
    'si-modal-health-badge',
    'si-modal-stage2-badge',
    'si-trigger-btn',
    'si-modal-tabs',
    'si-modal-error',
    'si-modal-body',
  ]) {
    assert.ok(indexHtml.includes(`id="${id}"`), `index.html missing #${id}`);
  }
  for (const [name, content] of [
    ['index.html', indexHtml],
    ['api.js', apiSrc],
    ['drafts.js', draftsSrc],
    ['app.js', appSrc],
  ]) {
    const hits = content.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || [];
    assert.deepEqual(hits, [], `${name} must have zero inline on*= handlers`);
  }
});

test('v2.20 drafts SOURCE_LABELS maps SELF_INSPECTION', () => {
  assert.ok(draftsSrc.includes("SELF_INSPECTION: '平台自检'"));
});

test('v2.20 ApiClient exposes all 10 self-inspection endpoints', async () => {
  const calls = [];
  const modSrc = `${apiSrc.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\nglobalThis.__ApiClient = TaskFlowApiClient;`;
  const sandbox = {
    URLSearchParams,
    encodeURIComponent,
    fetch: async (url, opts = {}) => {
      calls.push({ url: String(url), method: opts.method || 'GET', body: opts.body });
      return {
        ok: true,
        status: 200,
        headers: { get: () => 'application/json' },
        json: async () => ({}),
        text: async () => '{}',
      };
    },
  };
  vm.runInNewContext(modSrc, sandbox);
  const client = new sandbox.__ApiClient('http://localhost:19080/api/v1');
  await client.getSelfInspectionSettings();
  await client.updateSelfInspectionSettings({ enabled: true });
  await client.getSelfInspectionSummary();
  await client.listSelfInspectionRuns({ limit: 10, offset: 5 });
  await client.getSelfInspectionRun('SIR-1');
  await client.triggerSelfInspectionRun({ run_stage2: 'SKIP' });
  await client.cancelSelfInspectionRun('SIR-1');
  await client.patchSelfInspectionFinding('fp1', { action: 'SNOOZE', snooze_days: 7 });
  await client.createSelfInspectionDraft('fp1', { workspace_id: 'WS-1' });
  await client.createSelfInspectionTodo('fp1', { workspace_id: 'WS-1' });

  assert.equal(calls.length, 10);
  assert.equal(calls[0].method, 'GET');
  assert.ok(calls[0].url.endsWith('/api/v1/self-inspection/settings'));
  assert.equal(calls[1].method, 'PUT');
  assert.ok(calls[2].url.endsWith('/api/v1/self-inspection/summary'));
  assert.ok(calls[3].url.includes('/api/v1/self-inspection/runs?limit=10&offset=5'));
  assert.ok(calls[4].url.endsWith('/api/v1/self-inspection/runs/SIR-1'));
  assert.equal(calls[5].method, 'POST');
  assert.ok(calls[6].url.endsWith('/api/v1/self-inspection/runs/SIR-1/cancel'));
  assert.equal(calls[7].method, 'PATCH');
  assert.ok(calls[7].url.endsWith('/api/v1/self-inspection/findings/fp1'));
  assert.ok(calls[8].url.endsWith('/api/v1/self-inspection/findings/fp1/create-draft'));
  assert.ok(calls[9].url.endsWith('/api/v1/self-inspection/findings/fp1/create-todo'));
});

test('v2.20 overview health card, workspace options, XSS escaping, and modal reset', () => {
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const end = appSrc.indexOf('async function handleSelfInspectionTriggerNow()');
  assert.ok(start > 0 && end > start, 'self-inspection block must exist in app.js');
  const snippet = appSrc.slice(start, end);

  const errEl = { textContent: 'old err', classList: { add() {}, remove() {} } };
  const sandbox = {
    state: {
      selfInspectionSummary: null,
      selfInspection: {
        open: true,
        tab: 'settings',
        dimFilter: 'GOVERNANCE',
        statusFilter: 'closed',
        loading: true,
        triggering: true,
        saving: true,
        error: 'boom',
        runs: [],
        selectedRun: { run_id: 'SIR-9' },
        settings: null,
        actionInFlight: new Set(),
      },
      allWorkspaces: [
        {
          workspace_id: 'WS-1',
          name: '<img src=x> Alpha',
          process_data_store: { enabled: true },
          assigned_node_id: 'N-1',
        },
      ],
      nodes: [
        { node_id: 'N-1', admin_status: 'ONLINE', health_status: 'HEALTHY' },
      ],
    },
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    document: { getElementById: id => (id === 'si-modal-error' ? errEl : null) },
  };
  vm.runInNewContext(snippet, sandbox);

  // Empty state card
  const emptyCard = sandbox.renderOverviewSelfInspectionCardHtml();
  assert.ok(emptyCard.includes('未巡检'));
  assert.ok(emptyCard.includes('尚无巡检记录'));

  // Healthy state card
  sandbox.state.selfInspectionSummary = {
    health_score: 92,
    is_running: false,
    stage2_mode: 'OFF',
    open_findings_total: 1,
    open_by_dimension: { exec_runtime: 0, governance: 1, knowledge: 0, platform_code: 0 },
    latest_run: { inspected_workspace_count: 2, active_turns_count: 14, stage2_status: 'SKIPPED' },
  };
  sandbox.state.selfInspection.triggering = false;
  const okCard = sandbox.renderOverviewSelfInspectionCardHtml();
  assert.ok(okCard.includes('健康 92'));
  assert.ok(okCard.includes('三层/规程 1'));

  // Alert state card
  sandbox.state.selfInspectionSummary.health_score = 45;
  assert.ok(sandbox.renderOverviewSelfInspectionCardHtml().includes('告警 45'));

  // Workspace dropdown escapes XSS and displays PDS/node state
  const opts = sandbox.buildSiWorkspaceOptionsHtml('WS-1');
  assert.ok(!opts.includes('<img src=x>'));
  assert.ok(opts.includes('&lt;img src=x&gt; Alpha'));
  assert.ok(opts.includes('PDS已启用'));
  assert.ok(opts.includes('节点在线'));

  // Reset modal clears error/loading/selection/tab
  sandbox.resetSelfInspectionModalState();
  assert.equal(sandbox.state.selfInspection.open, false);
  assert.equal(sandbox.state.selfInspection.error, null);
  assert.equal(sandbox.state.selfInspection.selectedRun, null);
  assert.equal(sandbox.state.selfInspection.tab, 'findings');
  assert.equal(errEl.textContent, '');
});
