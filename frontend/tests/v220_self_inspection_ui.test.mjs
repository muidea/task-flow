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
  const end = appSrc.indexOf('async function handleSelfInspectionTriggerNow(');
  assert.ok(start > 0 && end > start, 'self-inspection block must exist in app.js');
  const snippet = appSrc.slice(start, end);

  const errEl = { textContent: 'old err', classList: { add() {}, remove() {} } };
  const bodyEl = { scrollTop: 120, innerHTML: '' };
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
        loadSeq: 3,
        actionInFlight: new Set(['fp-inflight']),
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
    document: {
      getElementById: id => {
        if (id === 'si-modal-error') return errEl;
        if (id === 'si-modal-body') return bodyEl;
        return null;
      },
    },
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

  // Reset modal clears error/loading/selection/tab, resets scrollTop, bumps loadSeq, and preserves in-flight flags
  sandbox.state.selfInspection.saving = true;
  sandbox.state.selfInspection.triggering = true;
  sandbox.resetSelfInspectionModalState();
  assert.equal(sandbox.state.selfInspection.open, false);
  assert.equal(sandbox.state.selfInspection.error, null);
  assert.equal(sandbox.state.selfInspection.selectedRun, null);
  assert.equal(sandbox.state.selfInspection.tab, 'findings');
  assert.equal(sandbox.state.selfInspection.loadSeq, 4);
  assert.equal(sandbox.state.selfInspection.saving, true);
  assert.equal(sandbox.state.selfInspection.triggering, true);
  assert.equal(sandbox.state.selfInspection.actionInFlight.has('fp-inflight'), true);
  assert.equal(errEl.textContent, '');
  assert.equal(bodyEl.scrollTop, 0);
});

test('v2.20 F-01 settings submit reads DOM before rendering and preserves edits on failure', async () => {
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  assert.ok(start > 0);
  const snippet = appSrc.slice(start);

  const listeners = {};
  const errEl = {
    textContent: '',
    hidden: true,
    classList: {
      add(c) {
        if (c === 'hidden') errEl.hidden = true;
      },
      remove(c) {
        if (c === 'hidden') errEl.hidden = false;
      },
    },
  };
  let bodyRenderCount = 0;
  let bodyInner = '<form id="si-settings-form"></form>';
  const bodyEl = {
    scrollTop: 80,
    get innerHTML() {
      return bodyInner;
    },
    set innerHTML(v) {
      bodyRenderCount++;
      bodyInner = v;
      // Simulate full overwrite of form DOM values from stale state if renderSelfInspectionModal runs prematurely.
      fields['si-set-interval-hours'].value = '24';
      fields['si-set-daily-time'].value = '03:00';
      fields['si-set-min-turns'].value = '3';
      fields['si-set-enabled'].checked = true;
      fields['si-set-auto-mode'].value = 'SUGGEST_ONLY';
      fields['si-set-max-drafts'].value = '3';
    },
  };
  const submitBtn = { disabled: false, textContent: '保存策略' };
  const closeBtn = { disabled: false };
  const tabBtn = { disabled: false, getAttribute: () => 'settings', className: '' };
  const fields = {
    'si-set-enabled': { checked: false },
    'si-set-schedule-mode': { value: 'INTERVAL_HOURS' },
    'si-set-interval-hours': { value: '6' },
    'si-set-daily-time': { value: '04:30' },
    'si-set-min-turns': { value: '0' },
    'si-set-stage2-mode': { value: 'LLM_API' },
    'si-set-idle-quiet': { value: '30' },
    'si-self-dev-ws': { value: 'WS-DEV' },
    'si-set-yield': { checked: false },
    'si-set-auto-mode': { value: 'AUTO_CREATE_DRAFTS_AND_TODOS' },
    'si-set-auto-min-sev': { value: 'P0' },
    'si-set-auto-conf': { value: '0.9' },
    'si-set-auto-ws': { value: '3' },
    'si-set-auto-occ': { value: '8' },
    'si-set-auto-cfg-occ': { value: '4' },
    'si-set-max-drafts': { value: '0' },
    'si-set-max-todos': { value: '2' },
    'si-auto-target-ws': { value: 'WS-TARGET' },
    'si-set-req-stage2': { checked: false },
    'si-modal-error': errEl,
    'si-modal-body': bodyEl,
    'si-modal-tabs': { querySelectorAll: () => [tabBtn] },
  };
  let capturedPayload = null;
  let shouldFail = false;
  const toasts = [];
  const sandbox = {
    state: {
      activeTab: 'overview',
      selfInspectionSummary: { health_score: 90, is_running: false },
      selfInspection: {
        open: true,
        tab: 'settings',
        dimFilter: 'all',
        statusFilter: 'open',
        loading: false,
        triggering: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: null,
        settings: { enabled: true, interval_hours: 24, daily_time_hhmm: '03:00', min_new_turns: 3, auto_max_drafts_per_24h: 3 },
        loadSeq: 0,
        actionInFlight: new Set(),
      },
      allWorkspaces: [],
      nodes: [],
    },
    api: {
      updateSelfInspectionSettings: async payload => {
        capturedPayload = payload;
        if (shouldFail) throw new Error('bad config');
        return { ...payload };
      },
      getSelfInspectionSummary: async () => ({ health_score: 90, is_running: false }),
    },
    document: {
      getElementById: id => fields[id] || null,
      querySelectorAll: sel => (sel.includes('data-close-modal') ? [closeBtn] : []),
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    setModalBusyUi: (_modalId, _submitId, busy) => {
      closeBtn.disabled = Boolean(busy);
    },
    renderOverview: () => {},
    openModal: () => {},
    toast: (msg, isErr) => toasts.push({ msg, isErr }),
    esc: s => String(s ?? ''),
    setTimeout,
  };
  vm.runInNewContext(snippet, sandbox);

  // 1. Successful submit sends exact edited DOM values (including 0s), NOT stale settings.
  await listeners.submit({
    target: { id: 'si-settings-form', querySelector: () => submitBtn },
    preventDefault() {},
  });
  assert.equal(capturedPayload.enabled, false);
  assert.equal(capturedPayload.schedule_mode, 'INTERVAL_HOURS');
  assert.equal(capturedPayload.interval_hours, 6);
  assert.equal(capturedPayload.daily_time_hhmm, '04:30');
  assert.equal(capturedPayload.min_new_turns, 0);
  assert.equal(capturedPayload.auto_action_mode, 'AUTO_CREATE_DRAFTS_AND_TODOS');
  assert.equal(capturedPayload.auto_min_severity, 'P0');
  assert.equal(capturedPayload.auto_min_confidence, 0.9);
  assert.equal(capturedPayload.auto_max_drafts_per_24h, 0);
  assert.equal(capturedPayload.auto_target_dev_workspace_id, 'WS-TARGET');
  assert.equal(sandbox.state.selfInspection.saving, false);
  assert.equal(closeBtn.disabled, false);
  assert.equal(tabBtn.disabled, false);

  // 2. Failed submit preserves edited DOM values without re-rendering body HTML.
  fields['si-set-interval-hours'].value = '12';
  fields['si-set-daily-time'].value = '05:15';
  shouldFail = true;
  const rendersBeforeFail = bodyRenderCount;
  await listeners.submit({
    target: { id: 'si-settings-form', querySelector: () => submitBtn },
    preventDefault() {},
  });
  assert.equal(capturedPayload.interval_hours, 12);
  assert.equal(bodyRenderCount, rendersBeforeFail, 'failed save must not wipe edited form DOM');
  assert.equal(fields['si-set-interval-hours'].value, '12');
  assert.equal(fields['si-set-daily-time'].value, '05:15');
  assert.equal(errEl.textContent, 'bad config');
  assert.equal(errEl.hidden, false);
  assert.equal(submitBtn.disabled, false);
  assert.equal(submitBtn.textContent, '保存策略');
  assert.equal(sandbox.state.selfInspection.saving, false);
});

test('v2.20 F-06 dismissLayers order, closeModal saving lock, scrollTop reset, loadSeq drop, and new run focus', async () => {
  // 1. dismissLayers registers self-inspection-modal (z-[57]) between draft-att-preview-modal (z-[58]) and draft-cleanup-modal (z-[56]).
  const attIdx = appSrc.indexOf("id: 'draft-att-preview-modal'");
  const siIdx = appSrc.indexOf("id: 'self-inspection-modal'");
  const cleanupIdx = appSrc.indexOf("id: 'draft-cleanup-modal'");
  assert.ok(attIdx > 0 && siIdx > attIdx && cleanupIdx > siIdx, 'dismissLayers z-order mismatch');

  // 2. closeModal blocks closing self-inspection-modal while saving=true.
  const closeStart = appSrc.indexOf('function closeModal(id) {');
  const closeEnd = appSrc.indexOf("  } else if (id === 'patch-workspace-modal') {", closeStart);
  assert.ok(closeStart > 0 && closeEnd > closeStart);
  const closeSnippet = `${appSrc.slice(closeStart, closeEnd)}\n  }\n}`;
  const modalEl = {
    hidden: false,
    classList: {
      add(c) {
        if (c === 'hidden') modalEl.hidden = true;
      },
      remove() {},
    },
  };
  let resetCalls = 0;
  const closeSandbox = {
    state: { selfInspection: { saving: true } },
    document: { getElementById: id => (id === 'self-inspection-modal' ? modalEl : null) },
    resetSelfInspectionModalState: () => {
      resetCalls++;
    },
  };
  vm.runInNewContext(closeSnippet, closeSandbox);
  closeSandbox.closeModal('self-inspection-modal');
  assert.equal(modalEl.hidden, false, 'closeModal must block when saving=true');
  assert.equal(resetCalls, 0);
  closeSandbox.state.selfInspection.saving = false;
  closeSandbox.closeModal('self-inspection-modal');
  assert.equal(modalEl.hidden, true);
  assert.equal(resetCalls, 1);

  // 3. openSelfInspectionModal, switch-tab scrollTop reset, late loadSeq drop, and handleSelfInspectionTriggerNow focusing new run.
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const snippet = appSrc.slice(start);
  const listeners = {};
  const bodyEl = { scrollTop: 240, innerHTML: '' };
  let resolveSlowSummary;
  let pollCalls = 0;
  const sandbox = {
    state: {
      activeTab: 'overview',
      selfInspectionSummary: { health_score: 80, is_running: false },
      selfInspection: {
        open: true,
        tab: 'history',
        dimFilter: 'all',
        statusFilter: 'open',
        loading: false,
        triggering: false,
        saving: false,
        error: null,
        runs: [{ run_id: 'SIR-OLD' }],
        selectedRun: { run_id: 'SIR-OLD', findings: [] },
        settings: {},
        loadSeq: 0,
        actionInFlight: new Set(),
      },
      allWorkspaces: [],
      nodes: [],
    },
    api: {
      getSelfInspectionSummary: () =>
        new Promise(r => {
          resolveSlowSummary = r;
        }),
      listSelfInspectionRuns: async () => ({ runs: [{ run_id: 'SIR-NEW' }, { run_id: 'SIR-OLD' }] }),
      getSelfInspectionSettings: async () => ({ enabled: true }),
      getSelfInspectionRun: async id => {
        pollCalls++;
        return {
          run_id: id,
          status: pollCalls === 1 ? 'RUNNING_STAGE1' : 'COMPLETED',
          findings: [],
          trigger_kind: 'MANUAL',
          active_turns_count: 1,
          duration_ms: 5,
        };
      },
      triggerSelfInspectionRun: async () => ({ run_id: 'SIR-NEW', status: 'RUNNING_STAGE1' }),
    },
    document: {
      getElementById: id => (id === 'si-modal-body' ? bodyEl : null),
      querySelectorAll: () => [],
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    setModalBusyUi: () => {},
    renderOverview: () => {},
    openModal: () => {},
    toast: () => {},
    esc: s => String(s ?? ''),
    setTimeout,
  };
  vm.runInNewContext(snippet, sandbox);

  // switch-tab resets scrollTop = 0
  bodyEl.scrollTop = 300;
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: name => (name === 'data-si-action' ? 'switch-tab' : 'findings'),
      }),
    },
  });
  assert.equal(sandbox.state.selfInspection.tab, 'findings');
  assert.equal(bodyEl.scrollTop, 0);

  // Late refresh response after resetSelfInspectionModalState() is ignored (does not overwrite selectedRun).
  const refreshPromise = sandbox.refreshSelfInspectionModalData();
  sandbox.resetSelfInspectionModalState();
  resolveSlowSummary({ health_score: 77, is_running: false });
  await refreshPromise;
  assert.equal(sandbox.state.selfInspection.selectedRun, null);
  assert.equal(sandbox.state.selfInspection.open, false);

  // handleSelfInspectionTriggerNow polls newly returned run_id until COMPLETED and focuses it.
  sandbox.api.getSelfInspectionSummary = async () => ({ health_score: 95, is_running: false });
  sandbox.state.selfInspection.open = true;
  sandbox.state.selfInspection.tab = 'history';
  sandbox.state.selfInspection.selectedRun = { run_id: 'SIR-OLD', findings: [] };
  await sandbox.handleSelfInspectionTriggerNow();
  assert.equal(sandbox.state.selfInspection.tab, 'findings');
  assert.equal(sandbox.state.selfInspection.selectedRun?.run_id, 'SIR-NEW');
  assert.ok(pollCalls >= 2, 'must poll new run until terminal');
});

test('v2.20 Phase 2 quick-nav prefill, classification filter, Stage 2 summary, and SKP origin_metadata', async () => {
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const snippet = appSrc.slice(start);
  const listeners = {};
  const bodyEl = { scrollTop: 0, innerHTML: '' };
  const ruleEl = { value: '' };
  const noteEl = { value: '' };
  let openedPromoteWs = null;
  let openedSkp = null;
  const sandbox = {
    state: {
      activeTab: 'overview',
      selfInspectionSummary: { health_score: 72, is_running: false },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'PLATFORM_CODE_IMPROVEMENT',
        loading: false,
        triggering: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: {
          run_id: 'SIR-P2',
          trigger_kind: 'SCHEDULED',
          active_turns_count: 8,
          duration_ms: 42,
          window_from: '2026-12-27T00:00:00.000Z',
          window_to: '2026-12-27T06:00:00.000Z',
          stage2_summary: {
            executive_summary: 'Stage 2 核验确认 1 项平台缺陷',
            inspected_git_head_sha: 'abcdef1234567890',
            is_dirty: true,
          },
          auto_actions: [
            {
              action: 'DRAFT_CREATED',
              finding_fingerprint: 'fp-code',
              draft_id: 'DRF-1',
              workspace_id: 'WS-A',
              title: '修复重复内部错误',
            },
            {
              action: 'TODO_CREATED',
              finding_fingerprint: 'fp-pack',
              todo_id: 'TDO-9',
              workspace_id: 'WS-ORG',
              title: '更新知识包溯源',
            },
          ],
          findings: [
            {
              finding_fingerprint: 'fp-code',
              dimension: 'PLATFORM_CODE',
              code: 'PLATFORM_CROSS_WS_INTERNAL_ERROR',
              severity: 'P1',
              status: 'OPEN',
              classification: 'PLATFORM_CODE_IMPROVEMENT',
              confidence: 0.91,
              title: '重复内部错误',
              summary: '详情摘要',
              affected_workspace_ids: ['WS-A'],
              evidence_refs: ['crates/foo.rs:12'],
              recommended_action: 'OPEN_GOV_PROMOTE',
              evidence: {},
            },
            {
              finding_fingerprint: 'fp-pack',
              dimension: 'KNOWLEDGE',
              code: 'SHARED_PACK_ORIGIN_DRIFT',
              severity: 'P1',
              status: 'OPEN',
              classification: 'CONFIG_OR_OPS',
              title: '知识包漂移',
              summary: '文件变更',
              affected_workspace_ids: ['WS-ORG'],
              recommended_action: 'OPEN_KNOWLEDGE_PACK',
              evidence: { pack_id: 'skp-origin' },
            },
          ],
        },
        settings: {},
        loadSeq: 0,
        actionInFlight: new Set(),
      },
      allWorkspaces: [{ workspace_id: 'WS-A' }],
      nodes: [],
    },
    api: {},
    document: {
      getElementById: id => {
        if (id === 'si-modal-body') return bodyEl;
        if (id === 'gpm-text-rule') return ruleEl;
        if (id === 'gpm-change-note') return noteEl;
        return null;
      },
      querySelectorAll: () => [],
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    closeModal: () => {},
    openGovPromoteModal: async wsId => {
      openedPromoteWs = wsId;
    },
    openContextRefreshWizard: async () => {},
    openSharedKnowledgePackModal: async (packId, prefill) => {
      openedSkp = { packId, prefill };
    },
    switchTab: () => {},
    setModalBusyUi: () => {},
    renderOverview: () => {},
    openModal: () => {},
    toast: () => {},
    esc: s => String(s ?? ''),
    setTimeout,
  };
  vm.runInNewContext(snippet, sandbox);

  const html = sandbox.renderSiFindingsTabHtml();
  assert.ok(html.includes('HEAD abcdef1234'));
  assert.ok(html.includes('工作树存在未提交改动'));
  assert.ok(html.includes('已创建改进草案 DRF-1 · WS-A：修复重复内部错误'));
  assert.ok(html.includes('已创建跟进待办 TDO-9 · WS-ORG：更新知识包溯源'));
  assert.ok(!html.includes('ACTION:'), 'must render real backend auto_actions fields instead of ACTION fallback');
  assert.ok(html.includes('crates/foo.rs:12'));
  assert.ok(html.includes('重复内部错误'));
  assert.ok(!html.includes('知识包漂移'), 'classFilter must hide non-matching finding');

  // Verify Stage 2 recommended_action aliases and canonical codes both resolve quick-nav.
  assert.equal(
    sandbox.getSiQuickNavSpec({ recommended_action: 'PROMOTE_RULE' })?.kind,
    'gov-promote'
  );
  assert.equal(
    sandbox.getSiQuickNavSpec({ recommended_action: 'UPDATE_SHARED_PACK', evidence: { pack_id: 'p1' } })?.kind,
    'knowledge-pack'
  );
  assert.equal(
    sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_GOVERNANCE_DIAG' })?.kind,
    'context-refresh'
  );
  assert.equal(
    sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_GOVERNANCE_DIAGNOSTICS' })?.kind,
    'context-refresh'
  );

  // quick-nav gov-promote prefills text rule and note
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: name =>
          name === 'data-si-action'
            ? 'quick-nav'
            : name === 'data-si-nav-kind'
              ? 'gov-promote'
              : 'fp-code',
      }),
    },
  });
  assert.equal(openedPromoteWs, 'WS-A');
  assert.ok(ruleEl.value.includes('重复内部错误'));
  assert.ok(noteEl.value.includes('PLATFORM_CROSS_WS_INTERNAL_ERROR'));

  // quick-nav knowledge-pack passes existing pack_id
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: name =>
          name === 'data-si-action'
            ? 'quick-nav'
            : name === 'data-si-nav-kind'
              ? 'knowledge-pack'
              : 'fp-pack',
      }),
    },
  });
  assert.equal(openedSkp.packId, 'skp-origin');

  // Verify app.js persists & refreshes origin_metadata in skpEditorState update/promote flows.
  assert.ok(appSrc.includes('state.skpEditorState.originMetadata = detail.origin_metadata || null'));
  assert.ok(appSrc.includes("origin_content_digest: ''"));
  assert.ok(appSrc.includes('origin_rel_paths: originRelPaths'));
});

test('v2.20 Batch 1+2 UX: trigger directive, cancel button, quick-nav targets, breakdown, trend, snooze, and Stage 2 settings', async () => {
  // Zero-inline new HTML controls exist inside #self-inspection-modal.
  assert.match(indexHtml, /<select[^>]*id="si-trigger-stage2-select"/);
  assert.match(indexHtml, /<button[^>]*id="si-cancel-btn"[^>]*data-si-action="cancel-run"/);
  assert.equal(/\son(click|change|input|submit|keydown)\s*=/i.test(indexHtml), false);

  const start = appSrc.indexOf('function getSiQuickNavSpec(finding)');
  const end = appSrc.indexOf("document.addEventListener('submit', async e => {", start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);

  const domById = new Map();
  const makeEl = (id, props = {}) => {
    const cls = new Set();
    const el = {
      id,
      value: '',
      textContent: '',
      innerHTML: '',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  makeEl('si-trigger-stage2-select', { value: 'SKIP' });
  makeEl('si-cancel-btn');
  makeEl('si-trigger-btn');
  makeEl('si-modal-health-badge');
  makeEl('si-modal-stage2-badge');
  makeEl('si-modal-body');
  makeEl('si-modal-error');
  makeEl('si-set-stage2-min-sev', { value: 'P2' });
  makeEl('si-set-stage2-profile', { value: 'workorch' });
  makeEl('si-set-stage2-llm-ep', { value: 'EP-SAVED' });
  makeEl('si-set-stage2-model', { value: 'm-fast' });
  makeEl('si-set-stage2-timeout', { value: '420' });
  makeEl('si-set-deep-interval', { value: '6' });

  const calls = [];
  const listeners = {};
  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [{ workspace_id: 'WS-1', name: 'Alpha', process_data_store: { enabled: true } }],
      nodes: [],
      resources: [{ resource_id: 'EP-1', name: 'Primary', spec: { kind: 'ENDPOINT' } }],
      selfInspectionSummary: {
        is_running: true,
        active_run_id: 'SIR-ACTIVE',
        health_score: 82,
        stage2_mode: 'LLM_API',
      },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [
          {
            run_id: 'SIR-2',
            trigger_kind: 'MANUAL',
            stage1_health_score: 90,
            inspected_workspace_count: 2,
            active_turns_count: 4,
            findings_count: 1,
            stage2_status: 'COMPLETED',
            duration_ms: 120,
          },
          {
            run_id: 'SIR-1',
            trigger_kind: 'SCHEDULED',
            stage1_health_score: 80,
            inspected_workspace_count: 2,
            active_turns_count: 3,
            findings_count: 2,
            stage2_status: 'SKIPPED',
            duration_ms: 90,
          },
        ],
        selectedRun: {
          run_id: 'SIR-2',
          trigger_kind: 'MANUAL',
          active_turns_count: 4,
          duration_ms: 120,
          stage1_health_score: 90,
          stage1_metrics: {
            health_score_breakdown: {
              base: 100,
              score: 90,
              p0_count: 0,
              p0_penalty: 0,
              p1_count: 1,
              p1_penalty: 8,
              p2_count: 1,
              p2_penalty: 2,
            },
          },
          stage2_summary: {
            executive_summary: 'verified summary',
            duration_ms: 850,
            agent_profile: 'workorch',
            model_id: 'm-fast',
            verified_refs_count: 2,
            total_refs_count: 3,
            yield_count: 1,
          },
          findings: [
            {
              finding_fingerprint: 'fp-tmp',
              dimension: 'EXEC_RUNTIME',
              code: 'STORAGE_TMP_OR_GIT_BLOAT',
              severity: 'P2',
              title: 'tmp bloat',
              summary: 'summary',
              affected_workspace_ids: ['WS-1'],
              occurrences: 1,
              status: 'OPEN',
              recommended_action: 'OPEN_STORAGE_CLEANUP',
              linked_draft_id: 'DRF-1',
              linked_todo_id: 'TODO-1',
              evidence: { tmp_dir_bytes: 99999999 },
            },
          ],
        },
        settings: {
          stage2_trigger_min_severity: 'P2',
          stage2_agent_profile: 'workorch',
          stage2_llm_endpoint_resource_id: 'EP-SAVED',
          stage2_model_id: 'm-fast',
          stage2_timeout_secs: 420,
          deep_full_review_interval_runs: 6,
        },
        actionInFlight: new Set(),
      },
    },
    api: {
      triggerSelfInspectionRun: async payload => {
        calls.push(['trigger', payload]);
        return { run_id: 'SIR-NEW' };
      },
      getSelfInspectionRun: async () => ({ status: 'COMPLETED' }),
      getSelfInspectionSummary: async () => ({ is_running: false }),
      cancelSelfInspectionRun: async id => {
        calls.push(['cancel', id]);
      },
      patchSelfInspectionFinding: async (fp, body) => {
        calls.push(['patch', fp, body]);
      },
      cleanWorkspaceTmp: async wsId => {
        calls.push(['clean-tmp', wsId]);
        return { freed_bytes: 1024 };
      },
    },
    draftsMod: {
      openDraftDetail: async did => calls.push(['open-draft', did]),
    },
    openTodoDrawer: () => calls.push(['open-todo']),
    openHarvestAuditModal: wsId => calls.push(['storage-cleanup', wsId]),
    openLiveConsole: async wsId => calls.push(['ws-console', wsId]),
    openWsDetail: async wsId => calls.push(['ws-detail', wsId]),
    switchTab: tab => calls.push(['tab', tab]),
    setResourcesSubTab: sub => calls.push(['res-subtab', sub]),
    closeModal: () => {},
    openModal: () => {},
    renderOverview: () => {},
    refreshSelfInspectionModalData: async () => {},
    toast: msg => calls.push(['toast', msg]),
    esc: s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'),
    getSiHealthBadgeMeta: score => ({ text: `${score}`, cls: 'x' }),
    SI_DIM_LABELS: { EXEC_RUNTIME: '运行态', GOVERNANCE: '三层/规程', KNOWLEDGE: '知识沉淀', PLATFORM_CODE: '平台代码' },
    SI_STAGE2_LABELS: { COMPLETED: '已完成', SKIPPED: '已跳过' },
    SI_FINDING_STATUS_LABELS: { OPEN: '未处理' },
    SI_CLASS_LABELS: {},
    document: {
      getElementById: id => domById.get(id) || null,
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    window: { confirm: () => true, prompt: () => 'false positive' },
    setTimeout,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  // All newly mapped recommended_action targets resolve cleanly.
  assert.equal(sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_STORAGE_CLEANUP' })?.kind, 'storage-cleanup');
  assert.equal(sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_EXECUTION_LOGS' })?.kind, 'ws-console');
  assert.equal(sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_TOPOLOGY' })?.kind, 'topology');
  assert.equal(sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_WORKSPACES' })?.kind, 'workspaces');
  assert.equal(sandbox.getSiQuickNavSpec({ recommended_action: 'OPEN_SHARED_CONTEXT' })?.kind, 'ws-detail');
  assert.deepEqual(
    JSON.parse(
      JSON.stringify(sandbox.getSiQuickNavSpec({ recommended_action: 'SUGGEST_SUBSESSION_SPLIT' }))
    ),
    { kind: 'ws-console', label: '打开控制台拆分任务' }
  );

  // Render findings tab: cancel visible, breakdown, Stage 2 metrics, clickable links, evidence <details>, tmp clean, snooze 1/7/30.
  sandbox.renderSelfInspectionModal();
  assert.equal(domById.get('si-cancel-btn').classList.contains('hidden'), false);
  const bodyHtml = domById.get('si-modal-body').innerHTML;
  assert.ok(!bodyHtml.includes('data-si-action="open-proposals"'));

  // Emitted proposals banner renders escaped fields with zero inline handlers and routes to proposals subtab.
  const prevMetrics = sandbox.state.selfInspection.selectedRun.stage1_metrics;
  sandbox.state.selfInspection.selectedRun.stage1_metrics = {
    ...(prevMetrics || {}),
    emitted_proposals: [
      {
        proposal_id: 'GKP-TEST-1',
        kind: 'SHARED_BINDING_AUTO_ATTACH',
        status: 'PENDING',
        target_id: 'WS-C',
        title: '<script>bad</script>建议挂载',
      },
    ],
  };
  sandbox.renderSelfInspectionModal();
  const propHtml = domById.get('si-modal-body').innerHTML;
  assert.ok(propHtml.includes('data-si-action="open-proposals"'));
  assert.ok(propHtml.includes('GKP-TEST-1'));
  assert.ok(propHtml.includes('&lt;script&gt;bad&lt;/script&gt;建议挂载'));
  assert.ok(!/\bon[a-z]+\s*=/i.test(propHtml));
  sandbox.state.selfInspection.saving = true;
  await listeners.click({
    target: { closest: () => ({ getAttribute: k => (k === 'data-si-action' ? 'open-proposals' : null) }) },
  });
  assert.ok(!calls.some(c => c[0] === 'res-subtab'));
  sandbox.state.selfInspection.saving = false;
  await listeners.click({
    target: { closest: () => ({ getAttribute: k => (k === 'data-si-action' ? 'open-proposals' : null) }) },
  });
  assert.ok(calls.some(c => c[0] === 'tab' && c[1] === 'resources'));
  assert.ok(calls.some(c => c[0] === 'res-subtab' && c[1] === 'proposals'));
  sandbox.state.selfInspection.selectedRun.stage1_metrics = prevMetrics;
  sandbox.renderSelfInspectionModal();
  assert.ok(bodyHtml.includes('健康分拆解'));
  assert.ok(bodyHtml.includes('引用核验 2/3'));
  assert.ok(bodyHtml.includes('抢占让渡 1'));
  assert.ok(bodyHtml.includes('data-si-action="open-draft"'));
  assert.ok(bodyHtml.includes('data-si-action="open-todo"'));
  assert.ok(bodyHtml.includes('查看结构化证据 (evidence)'));
  assert.ok(bodyHtml.includes('data-si-action="quick-clean-tmp"'));
  assert.ok(bodyHtml.includes('data-si-snooze-days="1"'));
  assert.ok(bodyHtml.includes('data-si-snooze-days="30"'));

  // History tab renders trend bar and +10 delta.
  sandbox.state.selfInspection.tab = 'history';
  sandbox.renderSelfInspectionModal();
  const histHtml = domById.get('si-modal-body').innerHTML;
  assert.ok(histHtml.includes('健康分趋势'));
  assert.ok(histHtml.includes('+10'));

  // Settings tab renders new Stage 2 fields and preserves unknown EP-SAVED.
  sandbox.state.selfInspection.tab = 'settings';
  sandbox.renderSelfInspectionModal();
  const setHtml = domById.get('si-modal-body').innerHTML;
  assert.ok(setHtml.includes('id="si-set-stage2-min-sev"'));
  assert.ok(setHtml.includes('EP-SAVED（当前保留/离线）'));
  const payload = sandbox.collectSiSettingsPayloadFromDom();
  assert.equal(payload.stage2_trigger_min_severity, 'P2');
  assert.equal(payload.stage2_agent_profile, 'workorch');
  assert.equal(payload.stage2_llm_endpoint_resource_id, 'EP-SAVED');
  assert.equal(payload.stage2_model_id, 'm-fast');
  assert.equal(payload.stage2_timeout_secs, 420);
  assert.equal(payload.deep_full_review_interval_runs, 6);

  // Trigger from modal reads #si-trigger-stage2-select ('SKIP').
  sandbox.state.selfInspectionSummary.is_running = false;
  await sandbox.handleSelfInspectionTriggerNow(true);
  assert.deepEqual(JSON.parse(JSON.stringify(calls.find(c => c[0] === 'trigger'))), [
    'trigger',
    { run_stage2: 'SKIP' },
  ]);

  // Cancel active run invokes cancelSelfInspectionRun('SIR-ACTIVE').
  sandbox.state.selfInspectionSummary.is_running = true;
  sandbox.state.selfInspectionSummary.active_run_id = 'SIR-ACTIVE';
  await listeners.click({
    target: { closest: () => ({ getAttribute: k => (k === 'data-si-action' ? 'cancel-run' : null) }) },
  });
  assert.deepEqual(calls.find(c => c[0] === 'cancel'), ['cancel', 'SIR-ACTIVE']);

  // Snooze 30d + WONT_FIX note + quick-clean-tmp + open-draft/open-todo.
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action'
            ? 'patch-finding'
            : k === 'data-si-patch'
              ? 'SNOOZE'
              : k === 'data-si-snooze-days'
                ? '30'
                : 'fp-tmp',
      }),
    },
  });
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'patch-finding' : k === 'data-si-patch' ? 'WONT_FIX' : 'fp-tmp',
      }),
    },
  });
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k => (k === 'data-si-action' ? 'quick-clean-tmp' : 'fp-tmp'),
      }),
    },
  });
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k => (k === 'data-si-action' ? 'open-draft' : 'DRF-1'),
      }),
    },
  });
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k => (k === 'data-si-action' ? 'open-todo' : 'TODO-1'),
      }),
    },
  });
  assert.deepEqual(
    JSON.parse(JSON.stringify(calls.filter(c => c[0] === 'patch').map(c => c[2]))),
    [
      { action: 'SNOOZE', snooze_days: 30 },
      { action: 'WONT_FIX', note: 'false positive' },
    ]
  );
  assert.deepEqual(calls.find(c => c[0] === 'clean-tmp'), ['clean-tmp', 'WS-1']);
  assert.deepEqual(calls.find(c => c[0] === 'open-draft'), ['open-draft', 'DRF-1']);
  assert.deepEqual(calls.find(c => c[0] === 'open-todo'), ['open-todo']);
});

test('v2.20.1 P0+P1+P2: live progress banner, polling lifecycle, settings preservation, budget badge, and attribution', async () => {
  assert.ok(indexHtml.includes('id="si-modal-live-banner"'));
  assert.ok(draftsSrc.includes("SELF_INSPECTION: '平台自检 (SELF_INSPECTION)'"));
  assert.equal(/\son(click|change|input|submit|keydown)\s*=/i.test(indexHtml), false);

  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const end = appSrc.indexOf("document.addEventListener('submit', async e => {", start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);

  const domById = new Map();
  const makeEl = (id, props = {}) => {
    const cls = new Set(['hidden']);
    const el = {
      id,
      value: 'FORCE',
      textContent: '',
      innerHTML: '',
      outerHTML: '',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  const bannerEl = makeEl('si-modal-live-banner');
  makeEl('si-modal-stage2-badge');
  makeEl('si-trigger-btn');
  const trigSel = makeEl('si-trigger-stage2-select', { value: 'FORCE' });
  makeEl('si-cancel-btn');
  makeEl('si-modal-health-badge');
  const bodyEl = makeEl('si-modal-body');
  makeEl('si-modal-error');
  makeEl('si-modal-tabs');
  const ovCard = makeEl('overview-self-inspection-card');

  const toasts = [];
  let scheduledTimers = [];
  let clearedTimers = [];
  let nextTimerId = 1;
  let summaryStep = 0;
  let runFetches = 0;
  const listeners = {};
  let closeCalls = 0;

  const liveSummary = {
    is_running: true,
    active_run_id: 'SIR-LIVE',
    health_score: 64,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    open_findings_total: 2,
    open_by_dimension: { exec_runtime: 1, governance: 1, knowledge: 0, platform_code: 0 },
    latest_run: {
      run_id: 'SIR-LIVE',
      inspected_workspace_count: 5,
      active_turns_count: 109,
      stage1_health_score: 64,
      stage2_status: 'RUNNING',
      status: 'RUNNING_STAGE2',
    },
    live_progress: {
      run_id: 'SIR-LIVE',
      stage: 'STAGE2_EXPLORING',
      detail: '正在只读检索平台源码并交叉比对根因...',
      started_at: new Date(Date.now() - 134_000).toISOString(),
      stage_started_at: new Date(Date.now() - 120_000).toISOString(),
      elapsed_ms: 134_000,
      timeout_secs: 300,
      stage1_findings_count: 2,
      stage2_candidate_count: 8,
      tool_calls_count: 14,
      recent_steps: ['read self_inspection.rs', 'grep stage2_skipped_budget'],
      last_heartbeat_at: new Date().toISOString(),
      agent_profile: 'agy',
      model_id: 'm1',
      stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    },
  };
  const finishedSummary = {
    ...liveSummary,
    is_running: false,
    active_run_id: null,
    live_progress: null,
    latest_run: {
      run_id: 'SIR-LIVE',
      inspected_workspace_count: 5,
      active_turns_count: 109,
      stage1_health_score: 68,
      stage2_status: 'COMPLETED',
      status: 'COMPLETED',
    },
  };

  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [],
      nodes: [],
      resources: [],
      selfInspectionSummary: liveSummary,
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: {
          run_id: 'SIR-HIST',
          trigger_kind: 'SCHEDULED',
          active_turns_count: 10,
          duration_ms: 240000,
          stage1_health_score: 64,
          stage2_status: 'DEFERRED_BUSY',
          stage2_summary: null,
          auto_actions: [{ action: 'DRAFT_CREATED', draft_id: 'DRF-THIS' }],
          findings: [
            {
              finding_fingerprint: 'fp-this',
              dimension: 'PLATFORM_CODE',
              code: 'CODE_A',
              severity: 'P1',
              title: 'This run draft',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              occurrences: 1,
              status: 'DRAFT_CREATED',
              linked_draft_id: 'DRF-THIS',
              evidence: {},
            },
            {
              finding_fingerprint: 'fp-other',
              dimension: 'GOVERNANCE',
              code: 'GOV_B',
              severity: 'P2',
              title: 'Budget skipped + other run draft',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              occurrences: 1,
              status: 'OPEN',
              linked_draft_id: 'DRF-OTHER',
              evidence: { stage2_skipped_budget: true },
            },
          ],
        },
        settings: { enabled: true },
        loadSeq: 0,
        stepsExpanded: false,
        livePollTimer: null,
        liveElapsedTimer: null,
        livePollSeq: 0,
        livePollInFlight: false,
        lastSummaryFetchedAt: Date.now(),
        liveRunStage1HydratedId: null,
        wasRunning: false,
        actionInFlight: new Set(),
      },
    },
    api: {
      triggerSelfInspectionRun: async () => ({ run_id: 'SIR-LIVE', status: 'RUNNING_STAGE1' }),
      getSelfInspectionRun: async id => {
        runFetches++;
        return {
          ...sandbox.state.selfInspection.selectedRun,
          run_id: id,
          status: 'RUNNING_STAGE2',
        };
      },
      getSelfInspectionSummary: async () => {
        summaryStep++;
        return summaryStep >= 3 ? finishedSummary : liveSummary;
      },
      listSelfInspectionRuns: async () => ({ runs: [finishedSummary.latest_run] }),
      getSelfInspectionSettings: async () => ({ enabled: true }),
    },
    document: {
      getElementById: id => domById.get(id) || null,
      querySelectorAll: () => [],
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    setModalBusyUi: () => {},
    openModal: () => {},
    closeModal: () => {
      closeCalls++;
      sandbox.resetSelfInspectionModalState();
    },
    renderOverview: () => {},
    toast: (msg, isErr) => toasts.push({ msg, isErr }),
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    setTimeout: (fn, ms) => {
      const id = nextTimerId++;
      scheduledTimers.push({ id, fn, ms, type: 'timeout' });
      return id;
    },
    clearTimeout: id => {
      clearedTimers.push(id);
    },
    setInterval: (fn, ms) => {
      const id = nextTimerId++;
      scheduledTimers.push({ id, fn, ms, type: 'interval' });
      return id;
    },
    clearInterval: id => {
      clearedTimers.push(id);
    },
    Date,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  // 1. Live banner + overview card + findings badges (DEFERRED_BUSY, budget skip, attribution).
  sandbox.renderSelfInspectionModal();
  assert.equal(bannerEl.classList.contains('hidden'), false);
  assert.equal(trigSel.disabled, true);
  assert.ok(bannerEl.innerHTML.includes('① Stage 1 增量聚合'));
  assert.ok(bannerEl.innerHTML.includes('已运行 02:14 / 超时上限 05:00'));
  assert.ok(bannerEl.innerHTML.includes('已执行 14 次只读工具'));
  assert.ok(bannerEl.innerHTML.includes('查看实时步骤 (2)'));
  assert.ok(bannerEl.innerHTML.includes('后台继续'));
  assert.ok(!bannerEl.innerHTML.includes('read self_inspection.rs'));

  // Toggle live steps expands recent_steps without overwriting #si-modal-body.
  const prevBody = bodyEl.innerHTML;
  await listeners.click({
    target: { closest: () => ({ getAttribute: k => (k === 'data-si-action' ? 'toggle-live-steps' : null) }) },
  });
  assert.ok(bannerEl.innerHTML.includes('read self_inspection.rs'));
  assert.ok(bannerEl.innerHTML.includes('收起步骤'));
  assert.equal(bodyEl.innerHTML, prevBody);

  // Findings badges.
  assert.ok(prevBody.includes('Stage 2 深度诊断因目标工作区繁忙或未就绪已顺延等待空闲窗口'));
  assert.ok(prevBody.includes('超出 Top-8 核验预算'));
  assert.ok(prevBody.includes('本轮创建草案: DRF-THIS'));
  assert.ok(prevBody.includes('关联草案(他轮/手动): DRF-OTHER'));

  // Overview card shows live indicator & CTA.
  const ovHtml = sandbox.renderOverviewSelfInspectionCardHtml();
  assert.ok(ovHtml.includes('Stage 2 只读源码核验'));
  assert.ok(ovHtml.includes('14 次工具'));
  assert.ok(ovHtml.includes('查看进度'));

  // 2. Trigger FORCE emits long-running toast and starts 2s live poll instead of abandoning after 3s.
  sandbox.state.selfInspectionSummary = { is_running: false, health_score: 64 };
  await sandbox.handleSelfInspectionTriggerNow(true);
  assert.ok(toasts.some(t => t.msg.includes('2–5 分钟')));
  assert.ok(scheduledTimers.some(t => t.type === 'timeout' && t.ms === 2000));

  // 3. Running poll transitions to terminal on summaryStep >= 3 while user is editing settings:
  //    preserves settings DOM (does NOT overwrite bodyEl.innerHTML), stops timers, and emits terminal toast.
  sandbox.state.selfInspection.tab = 'settings';
  bodyEl.innerHTML = '<form id="unsaved-settings">user edits</form>';
  const flushMicrotasks = async () => {
    for (let i = 0; i < 6; i++) await Promise.resolve();
  };
  const pollEntry = scheduledTimers.findLast(t => t.type === 'timeout' && t.ms === 2000);
  assert.ok(pollEntry, 'must schedule 2000ms poll timer');
  pollEntry.fn();
  await flushMicrotasks();
  assert.equal(sandbox.state.selfInspectionSummary.is_running, false);
  assert.equal(sandbox.state.selfInspection.wasRunning, false);
  assert.equal(bodyEl.innerHTML, '<form id="unsaved-settings">user edits</form>');
  assert.ok(toasts.some(t => t.msg.includes('SIR-LIVE 已完成') && t.msg.includes('健康分 68')));
  assert.ok(runFetches >= 1);

  // 4. Continue in background keeps polling if still running.
  sandbox.state.selfInspectionSummary = liveSummary;
  sandbox.state.selfInspection.open = true;
  sandbox.syncSelfInspectionLivePollingFromSummary(liveSummary, false);
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k => (k === 'data-si-action' ? 'continue-in-background' : null),
      }),
    },
  });
  assert.equal(closeCalls, 1);
  assert.ok(ovCard.outerHTML.includes('Stage 2 只读源码核验'));
  assert.ok(toasts.some(t => t.msg.includes('后台运行')));
  assert.ok(sandbox.state.selfInspection.livePollTimer !== null);

  // 5. External refreshData finish transition (notifyOnFinish: true) stops timers, emits toast, and refreshes health badge.
  toasts.length = 0;
  sandbox.state.selfInspection.open = true;
  sandbox.state.selfInspection.tab = 'settings';
  sandbox.state.selfInspection.wasRunning = true;
  const extFinished = { ...finishedSummary, health_score: 79 };
  sandbox.state.selfInspectionSummary = extFinished;
  sandbox.syncSelfInspectionLivePollingFromSummary(extFinished, true, { notifyOnFinish: true });
  await flushMicrotasks();
  assert.equal(sandbox.state.selfInspection.wasRunning, false);
  assert.equal(sandbox.state.selfInspection.livePollTimer, null);
  assert.ok(toasts.some(t => t.msg.includes('SIR-LIVE 已完成')));
  assert.ok(domById.get('si-modal-health-badge').textContent.includes('79'));
  sandbox.stopSiLiveTimers();
});

test('v2.20.1 RCY-F8D79136C0F2 F-01 & F-02 regressions: summarySeq guard, refreshData non-cached slot, settings fail unlock, and pendingLatestRunId refresh', async () => {
  // 1. Static guard on refreshData: must use shouldFetchSiSummary + Promise.resolve(null), never cached state.selfInspectionSummary.
  const rdStart = appSrc.indexOf('const shouldFetchSiSummary =');
  assert.ok(rdStart > 0, 'refreshData must compute shouldFetchSiSummary');
  const rdSlice = appSrc.slice(rdStart, rdStart + 1600);
  assert.ok(rdSlice.includes(': Promise.resolve(null),'));
  assert.ok(!rdSlice.includes('Promise.resolve(state.selfInspectionSummary)'));
  assert.ok(appSrc.includes('reqSiSeq >= (state.selfInspection.summarySeq || 0)'));

  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const snippet = appSrc.slice(start);

  const domById = new Map();
  const makeEl = (id, props = {}) => {
    const cls = new Set(['hidden']);
    const el = {
      id,
      value: 'AUTO',
      checked: true,
      textContent: '',
      innerHTML: '',
      outerHTML: '',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  const bannerEl = makeEl('si-modal-live-banner');
  const trigBtn = makeEl('si-trigger-btn');
  const trigSel = makeEl('si-trigger-stage2-select', { value: 'AUTO' });
  makeEl('si-cancel-btn');
  makeEl('si-modal-health-badge');
  makeEl('si-modal-stage2-badge');
  const bodyEl = makeEl('si-modal-body');
  const errEl = makeEl('si-modal-error');
  makeEl('si-modal-tabs');
  makeEl('overview-self-inspection-card');
  makeEl('si-set-enabled', { checked: true });
  makeEl('si-set-schedule-mode', { value: 'DAILY_TIME' });
  makeEl('si-set-interval-hours', { value: '24' });
  makeEl('si-set-daily-time', { value: '03:00' });
  makeEl('si-set-min-turns', { value: '3' });
  makeEl('si-set-stage2-mode', { value: 'READONLY_ACP_ON_SELF_WS' });
  makeEl('si-set-idle-quiet', { value: '15' });
  makeEl('si-self-dev-ws', { value: 'WS-1' });
  makeEl('si-set-yield', { checked: true });
  makeEl('si-set-auto-mode', { value: 'SUGGEST_ONLY' });
  makeEl('si-set-auto-min-sev', { value: 'P1' });
  makeEl('si-set-auto-conf', { value: '0.8' });
  makeEl('si-set-auto-ws', { value: '2' });
  makeEl('si-set-auto-occ', { value: '5' });
  makeEl('si-set-auto-cfg-occ', { value: '3' });
  makeEl('si-set-max-drafts', { value: '3' });
  makeEl('si-set-max-todos', { value: '5' });
  makeEl('si-auto-target-ws', { value: 'WS-1' });
  makeEl('si-set-req-stage2', { checked: true });

  const listeners = {};
  const toasts = [];
  const scheduled = [];
  let nextTid = 1;
  let resolveStalePoll;
  let resolveStaleRunningPoll;
  let summaryMode = 'stale-false';
  let runFetchCount = 0;

  const runningSummary = {
    is_running: true,
    active_run_id: 'SIR-NEW',
    health_score: 64,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    live_progress: {
      run_id: 'SIR-NEW',
      stage: 'STAGE2_EXPLORING',
      elapsed_ms: 5000,
      timeout_secs: 300,
      tool_calls_count: 2,
      recent_steps: [],
      last_heartbeat_at: new Date().toISOString(),
    },
    latest_run: { run_id: 'SIR-NEW', stage1_health_score: 64, status: 'RUNNING_STAGE2' },
  };
  const finishedSummary = {
    is_running: false,
    active_run_id: null,
    health_score: 88,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    live_progress: null,
    latest_run: {
      run_id: 'SIR-NEW',
      stage1_health_score: 88,
      stage2_status: 'COMPLETED',
      status: 'COMPLETED',
    },
  };

  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [],
      nodes: [],
      resources: [],
      selfInspectionSummary: runningSummary,
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: {
          run_id: 'SIR-NEW',
          trigger_kind: 'MANUAL',
          active_turns_count: 5,
          duration_ms: 100,
          stage1_health_score: 64,
          stage2_status: 'RUNNING',
          stage2_summary: null,
          findings: [],
        },
        settings: { enabled: true },
        loadSeq: 0,
        summarySeq: 0,
        pendingLatestRunId: null,
        stepsExpanded: false,
        livePollTimer: null,
        liveElapsedTimer: null,
        livePollSeq: 1,
        livePollInFlight: false,
        lastSummaryFetchedAt: Date.now(),
        liveRunStage1HydratedId: null,
        wasRunning: true,
        actionInFlight: new Set(),
      },
    },
    api: {
      triggerSelfInspectionRun: async () => ({ run_id: 'SIR-NEW', status: 'RUNNING_STAGE1' }),
      getSelfInspectionSummary: () => {
        if (summaryMode === 'stale-false') {
          return new Promise(r => {
            resolveStalePoll = r;
          });
        }
        if (summaryMode === 'stale-true') {
          return new Promise(r => {
            resolveStaleRunningPoll = r;
          });
        }
        if (summaryMode === 'running') return Promise.resolve(runningSummary);
        return Promise.resolve(finishedSummary);
      },
      getSelfInspectionRun: async id => {
        runFetchCount++;
        if (summaryMode === 'running') {
          return {
            run_id: id,
            trigger_kind: 'MANUAL',
            active_turns_count: 5,
            duration_ms: 200,
            stage1_health_score: 64,
            status: 'RUNNING_STAGE2',
            stage2_status: 'RUNNING',
            stage2_summary: null,
            findings: [],
          };
        }
        return {
          run_id: id,
          trigger_kind: 'MANUAL',
          active_turns_count: 5,
          duration_ms: 12000,
          stage1_health_score: 88,
          status: 'COMPLETED',
          stage2_status: 'COMPLETED',
          stage2_summary: { executive_summary: 'FINAL_STAGE2_DIAGNOSIS' },
          findings: [],
        };
      },
      listSelfInspectionRuns: async () => ({ runs: [finishedSummary.latest_run] }),
      getSelfInspectionSettings: async () => ({ enabled: true }),
      updateSelfInspectionSettings: async () => {
        throw new Error('save rejected');
      },
    },
    document: {
      getElementById: id => domById.get(id) || null,
      querySelectorAll: () => [],
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    setModalBusyUi: () => {},
    openModal: () => {},
    closeModal: () => {},
    renderOverview: () => {},
    toast: (msg, isErr) => toasts.push({ msg, isErr }),
    esc: s => String(s ?? ''),
    setTimeout: (fn, ms) => {
      const id = nextTid++;
      scheduled.push({ id, fn, ms, type: 'timeout' });
      return id;
    },
    clearTimeout: () => {},
    setInterval: (fn, ms) => {
      const id = nextTid++;
      scheduled.push({ id, fn, ms, type: 'interval' });
      return id;
    },
    clearInterval: () => {},
    Date,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  const flush = async () => {
    for (let i = 0; i < 8; i++) await Promise.resolve();
  };

  // F-01a: In-flight stale poll returning is_running=false after a newer trigger must be ignored (no false stop / toast).
  const stalePollPromise = sandbox.pollSelfInspectionLiveOnce(1);
  sandbox.state.selfInspectionSummary = { is_running: false };
  summaryMode = 'running';
  await sandbox.handleSelfInspectionTriggerNow(true);
  toasts.length = 0;
  resolveStalePoll(finishedSummary);
  await stalePollPromise;
  await flush();
  assert.equal(sandbox.state.selfInspectionSummary.is_running, true);
  assert.equal(sandbox.state.selfInspection.wasRunning, true);
  assert.equal(
    toasts.some(t => t.msg.includes('已完成')),
    false,
    'stale poll must not trigger terminal toast'
  );

  // F-01b: Stale running=true response arriving after terminal summary must not roll back status or duplicate toast.
  sandbox.state.selfInspection.livePollInFlight = false;
  sandbox.state.selfInspection.livePollSeq = 2;
  summaryMode = 'stale-true';
  const staleTruePromise = sandbox.pollSelfInspectionLiveOnce(2);
  summaryMode = 'finished';
  await sandbox.refreshSelfInspectionModalData({ selectLatest: true });
  resolveStaleRunningPoll(runningSummary);
  await staleTruePromise;
  await flush();
  assert.equal(sandbox.state.selfInspectionSummary.is_running, false);

  // F-02: Finish arriving during settings save failure must hide live banner, unlock trigger controls,
  // preserve edited form DOM, record pendingLatestRunId, and auto-refresh findings on switch-tab.
  sandbox.state.selfInspectionSummary = runningSummary;
  sandbox.state.selfInspection.wasRunning = true;
  sandbox.state.selfInspection.tab = 'settings';
  sandbox.state.selfInspection.selectedRun = {
    run_id: 'SIR-NEW',
    stage1_health_score: 64,
    stage2_summary: null,
    findings: [],
  };
  sandbox.renderSelfInspectionModal();
  assert.equal(bannerEl.classList.contains('hidden'), false);
  assert.equal(trigBtn.disabled, true);
  assert.equal(trigSel.disabled, true);

  bodyEl.innerHTML = '<form id="si-settings-form">edited-draft</form>';
  const submitBtn = { disabled: false, textContent: '保存策略' };
  const submitPromise = listeners.submit({
    target: { id: 'si-settings-form', querySelector: () => submitBtn },
    preventDefault() {},
  });
  // Run finishes while saving === true.
  sandbox.state.selfInspectionSummary = finishedSummary;
  await sandbox.handleSelfInspectionRunFinished(finishedSummary);
  await submitPromise;
  assert.equal(bannerEl.classList.contains('hidden'), true);
  assert.equal(trigBtn.disabled, false);
  assert.equal(trigBtn.textContent, '立即自检');
  assert.equal(trigSel.disabled, false);
  assert.equal(bodyEl.innerHTML, '<form id="si-settings-form">edited-draft</form>');
  assert.equal(errEl.textContent, 'save rejected');
  assert.equal(sandbox.state.selfInspection.pendingLatestRunId, 'SIR-NEW');

  const fetchesBeforeSwitch = runFetchCount;
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k => (k === 'data-si-action' ? 'switch-tab' : 'findings'),
      }),
    },
  });
  assert.equal(sandbox.state.selfInspection.tab, 'findings');
  assert.equal(sandbox.state.selfInspection.pendingLatestRunId, null);
  assert.ok(runFetchCount > fetchesBeforeSwitch);
  assert.ok(bodyEl.innerHTML.includes('FINAL_STAGE2_DIAGNOSIS'));
});

test('P2 config auto-todo settings, draft target tooltip, and GOV_WORKSPACE_GUARD_HYGIENE option preserve zero-inline CSP', () => {
  assert.ok(
    indexHtml.includes('<option value="GOV_WORKSPACE_GUARD_HYGIENE">工作区门禁精简/补全</option>'),
    'index.html #gk-filter-kind missing GOV_WORKSPACE_GUARD_HYGIENE option'
  );
  assert.ok(appSrc.includes('id="si-set-auto-p2-todos"'));
  assert.ok(appSrc.includes('id="si-set-auto-p2-occ"'));
  assert.ok(appSrc.includes('投递至平台研发目标工作区'));
  assert.ok(appSrc.includes('投递至受影响主责工作区'));

  const els = new Map([
    ['si-set-enabled', { checked: true }],
    ['si-set-schedule-mode', { value: 'DAILY_TIME' }],
    ['si-set-interval-hours', { value: '24' }],
    ['si-set-daily-time', { value: '03:00' }],
    ['si-set-min-turns', { value: '3' }],
    ['si-set-stage2-mode', { value: 'OFF' }],
    ['si-set-idle-quiet', { value: '15' }],
    ['si-self-dev-ws', { value: 'WS-DEV' }],
    ['si-set-yield', { checked: true }],
    ['si-set-auto-mode', { value: 'AUTO_CREATE_DRAFTS_AND_TODOS' }],
    ['si-set-auto-min-sev', { value: 'P1' }],
    ['si-set-auto-conf', { value: '0.8' }],
    ['si-set-auto-ws', { value: '2' }],
    ['si-set-auto-occ', { value: '5' }],
    ['si-set-auto-cfg-occ', { value: '3' }],
    ['si-set-auto-p2-todos', { checked: true }],
    ['si-set-auto-p2-occ', { value: '4' }],
    ['si-set-max-drafts', { value: '3' }],
    ['si-set-max-todos', { value: '5' }],
    ['si-auto-target-ws', { value: 'WS-DEV' }],
    ['si-set-req-stage2', { checked: true }],
  ]);
  const start = appSrc.indexOf('function parseSiIntField(');
  const end = appSrc.indexOf('async function refreshSelfInspectionModalData(');
  assert.ok(start > 0 && end > start);
  const sandbox = {
    document: { getElementById: id => els.get(id) || null },
    Number,
    Boolean,
    String,
    Math,
  };
  vm.runInNewContext(appSrc.slice(start, end), sandbox);
  const payload = sandbox.collectSiSettingsPayloadFromDom();
  assert.equal(payload.auto_create_p2_config_todos, true);
  assert.equal(payload.auto_p2_config_min_occurrences, 4);

  const reInline = new RegExp('<[a-z][^>]*[ \\t\\r\\n]+on[a-z]+[ \\t\\r\\n]*=', 'i');
  assert.ok(!reInline.test(indexHtml));
  assert.ok(!reInline.test(appSrc));
});

test('v2.20 deferred quiet-window banner, pending badge title, and immediate deferred toast', async () => {
  assert.ok(
    indexHtml.includes('id="si-modal-stage2-badge"') && indexHtml.includes('max-w-[360px] truncate'),
    '#si-modal-stage2-badge must clamp width and truncate to avoid modal header shift'
  );

  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const end = appSrc.indexOf("document.addEventListener('click', async e => {", start);
  assert.ok(start > 0 && end > start, 'self-inspection UI block must exist');
  const snippet = appSrc.slice(start, end);

  const domById = new Map();
  const makeEl = (id, init = {}) => {
    const classes = new Set();
    const el = {
      id,
      innerHTML: '',
      textContent: '',
      title: '',
      value: 'AUTO',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: c => classes.add(c),
        remove: c => classes.delete(c),
        contains: c => classes.has(c),
      },
      ...init,
    };
    domById.set(id, el);
    return el;
  };
  const s2Badge = makeEl('si-modal-stage2-badge');
  makeEl('si-modal-health-badge');
  makeEl('si-trigger-btn');
  makeEl('si-trigger-stage2-select', { value: 'AUTO' });
  makeEl('si-cancel-btn');
  makeEl('si-modal-live-banner');
  makeEl('si-modal-error');
  const bodyEl = makeEl('si-modal-body');

  const toasts = [];
  const quietReason =
    '节点 N-1 近期有业务派发 (items/execute)，等待静默期 15m（还需等待 6m12s；手动「立即自检」可跳过静默期）';
  const quietRun = {
    run_id: 'SIR-QUIET',
    trigger_kind: 'SCHEDULED',
    status: 'PARTIAL_STAGE1_ONLY',
    stage1_health_score: 84,
    stage2_status: 'DEFERRED_BUSY',
    stage2_summary: null,
    active_turns_count: 10,
    duration_ms: 420,
    warnings: [`Stage 2b 延后等待空闲窗口：${quietReason}`],
    findings: [],
    auto_actions: [],
  };
  const activeRun = {
    run_id: 'SIR-ACTIVE',
    trigger_kind: 'MANUAL',
    status: 'PARTIAL_STAGE1_ONLY',
    stage1_health_score: 84,
    stage2_status: 'DEFERRED_BUSY',
    stage2_summary: null,
    active_turns_count: 10,
    duration_ms: 410,
    warnings: ['Stage 2b 延后等待空闲窗口：目标工作区状态为 ACTIVE'],
    findings: [],
    auto_actions: [],
  };
  const summaryQuiet = {
    is_running: false,
    health_score: 84,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    pending_stage2_run_id: 'SIR-QUIET',
    stage2_idle_ready: false,
    stage2_idle_reason: quietReason,
    latest_run: quietRun,
  };
  const summaryActive = {
    is_running: false,
    health_score: 84,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    pending_stage2_run_id: 'SIR-ACTIVE',
    stage2_idle_ready: false,
    stage2_idle_reason: '目标工作区状态为 ACTIVE',
    latest_run: activeRun,
  };
  let triggerTarget = activeRun;
  let summaryTarget = summaryActive;
  const sandbox = {
    state: {
      activeTab: 'overview',
      selfInspectionSummary: summaryQuiet,
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [quietRun],
        selectedRun: quietRun,
        settings: { enabled: true },
        loadSeq: 0,
        summarySeq: 0,
        stepsExpanded: false,
        livePollTimer: null,
        liveElapsedTimer: null,
        livePollSeq: 0,
        livePollInFlight: false,
        lastSummaryFetchedAt: Date.now(),
        liveRunStage1HydratedId: null,
        wasRunning: false,
        actionInFlight: new Set(),
      },
    },
    api: {
      triggerSelfInspectionRun: async () => ({ run_id: triggerTarget.run_id, status: 'RUNNING_STAGE1' }),
      getSelfInspectionRun: async () => triggerTarget,
      getSelfInspectionSummary: async () => summaryTarget,
      listSelfInspectionRuns: async () => ({ runs: [triggerTarget] }),
      getSelfInspectionSettings: async () => ({ enabled: true }),
    },
    document: {
      getElementById: id => domById.get(id) || null,
      querySelectorAll: () => [],
      addEventListener: () => {},
    },
    nextSiSummarySeq: () => ++sandbox.state.selfInspection.summarySeq,
    acceptSiSummaryResponse: (_seq, s) => {
      if (s) sandbox.state.selfInspectionSummary = s;
    },
    setModalBusyUi: () => {},
    openModal: () => {},
    closeModal: () => {},
    renderOverview: () => {},
    toast: (msg, isErr) => toasts.push({ msg, isErr: Boolean(isErr) }),
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    setTimeout,
    clearTimeout,
    setInterval,
    clearInterval,
    Date,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  // 1. Quiet-window banner & pending badge text + title.
  sandbox.renderSelfInspectionModal();
  assert.equal(
    s2Badge.textContent,
    `Stage 2: 待空闲补跑 (SIR-QUIET) · ${quietReason}`
  );
  assert.equal(s2Badge.title, s2Badge.textContent);
  assert.ok(bodyEl.innerHTML.includes('Stage 2 深度诊断处于静默期等待'));
  assert.ok(bodyEl.innerHTML.includes('items/execute'));
  assert.ok(bodyEl.innerHTML.includes('6m12s'));

  // 2. Active/busy deferred banner.
  sandbox.state.selfInspectionSummary = summaryActive;
  sandbox.state.selfInspection.selectedRun = activeRun;
  sandbox.renderSelfInspectionModal();
  assert.ok(bodyEl.innerHTML.includes('Stage 2 深度诊断因当前节点或工作区未就绪已顺延等待空闲窗口'));
  assert.ok(bodyEl.innerHTML.includes('目标工作区状态为 ACTIVE'));

  // 3. handleSelfInspectionTriggerNow(true) emits deferred-reason toast when run resolves DEFERRED_BUSY immediately.
  triggerTarget = activeRun;
  summaryTarget = summaryActive;
  await sandbox.handleSelfInspectionTriggerNow(true);
  assert.ok(
    toasts.some(
      t =>
        !t.isErr &&
        t.msg.includes('SIR-ACTIVE') &&
        t.msg.includes('Stage 2 已顺延等待空闲窗口') &&
        t.msg.includes('目标工作区状态为 ACTIVE')
    ),
    `expected deferred toast, got ${JSON.stringify(toasts)}`
  );

  // 4. [F-02a] stage2_idle_ready === true never leaks "空闲就绪" into defer reason, toasts, or banner.
  const readyNoWarnRun = {
    run_id: 'SIR-READY-NOWARN',
    trigger_kind: 'MANUAL',
    status: 'PARTIAL_STAGE1_ONLY',
    stage1_health_score: 84,
    stage2_status: 'DEFERRED_BUSY',
    stage2_summary: null,
    active_turns_count: 2,
    duration_ms: 210,
    warnings: [],
    findings: [],
    auto_actions: [],
  };
  const summaryReady = {
    is_running: false,
    health_score: 84,
    stage2_mode: 'READONLY_ACP_ON_SELF_WS',
    pending_stage2_run_id: 'SIR-READY-NOWARN',
    stage2_idle_ready: true,
    stage2_idle_reason: '节点 N-1 空闲就绪',
    latest_run: readyNoWarnRun,
  };
  assert.equal(sandbox.extractSiDeferReason(readyNoWarnRun, summaryReady), '');
  assert.ok(!sandbox.formatSiDeferredToast(readyNoWarnRun, summaryReady).includes('空闲就绪'));
  const termReady = sandbox.formatSiTerminalToast(summaryReady);
  assert.ok(!termReady.msg.includes('空闲就绪'));
  sandbox.state.selfInspectionSummary = summaryReady;
  sandbox.state.selfInspection.selectedRun = readyNoWarnRun;
  sandbox.renderSelfInspectionModal();
  assert.ok(!bodyEl.innerHTML.includes('空闲就绪'));
  assert.ok(bodyEl.innerHTML.includes('Stage 2 深度诊断因目标工作区繁忙或未就绪已顺延等待空闲窗口'));

  // 5. [F-02b] Agent HTTP 409, RPC error, and unbound-node defer warnings extract even when stage2_idle_ready === true.
  for (const warnLine of [
    'Stage 2b Agent 启动返回 HTTP 409: agent busy',
    'Stage 2b Agent 启动 RPC 失败: tunnel closed',
    "工作区 'WS-1' 未绑定计算节点，跳过 Stage 2b。",
  ]) {
    const warnRun = { ...readyNoWarnRun, run_id: 'SIR-WARN', warnings: [warnLine] };
    assert.equal(sandbox.extractSiDeferReason(warnRun, summaryReady), warnLine);
    assert.ok(sandbox.formatSiDeferredToast(warnRun, summaryReady).includes(warnLine));
    sandbox.state.selfInspection.selectedRun = warnRun;
    sandbox.renderSelfInspectionModal();
    assert.ok(bodyEl.innerHTML.includes(warnLine));
  }

  // 6. [F-03a] Modal-open race: fast poll breaks at RUNNING_STAGE2, then refreshSelfInspectionModalData loads 409 DEFERRED_BUSY.
  const race409Run = {
    ...readyNoWarnRun,
    run_id: 'SIR-RACE-409',
    warnings: ['Stage 2b Agent 启动返回 HTTP 409: sidecar busy'],
  };
  let raceRunFetch = 0;
  sandbox.api.triggerSelfInspectionRun = async () => ({
    run_id: 'SIR-RACE-409',
    status: 'RUNNING_STAGE1',
  });
  sandbox.api.getSelfInspectionRun = async () => {
    raceRunFetch++;
    if (raceRunFetch === 1) {
      return { run_id: 'SIR-RACE-409', status: 'RUNNING_STAGE2' };
    }
    return race409Run;
  };
  sandbox.api.getSelfInspectionSummary = async () => ({
    ...summaryReady,
    pending_stage2_run_id: 'SIR-RACE-409',
    latest_run: race409Run,
  });
  sandbox.api.listSelfInspectionRuns = async () => ({ runs: [race409Run] });
  toasts.length = 0;
  sandbox.state.selfInspection.open = true;
  await sandbox.handleSelfInspectionTriggerNow(true);
  assert.ok(
    toasts.some(
      t =>
        !t.isErr &&
        t.msg.includes('SIR-RACE-409') &&
        t.msg.includes('Stage 2b Agent 启动返回 HTTP 409: sidecar busy')
    ),
    `expected Agent 409 deferred toast after RUNNING_STAGE2 break, got ${JSON.stringify(toasts)}`
  );

  // 7. [F-03b] Overview-card race (modal closed, selectedRun === null): falls back to latestSummary.latest_run for DEFERRED_BUSY & FAILED.
  const overviewDeferredRun = {
    run_id: 'SIR-OV-DEF',
    trigger_kind: 'MANUAL',
    status: 'PARTIAL_STAGE1_ONLY',
    stage1_health_score: 82,
    stage2_status: 'DEFERRED_BUSY',
  };
  sandbox.state.selfInspection.open = false;
  sandbox.state.selfInspection.selectedRun = null;
  sandbox.api.triggerSelfInspectionRun = async () => ({
    run_id: 'SIR-OV-DEF',
    status: 'RUNNING_STAGE1',
  });
  sandbox.api.getSelfInspectionRun = async () => ({
    run_id: 'SIR-OV-DEF',
    status: 'RUNNING_STAGE2',
  });
  sandbox.api.getSelfInspectionSummary = async () => ({
    is_running: false,
    health_score: 82,
    pending_stage2_run_id: 'SIR-OV-DEF',
    stage2_idle_ready: false,
    stage2_idle_reason: '节点 N-1 忙碌',
    latest_run: overviewDeferredRun,
  });
  toasts.length = 0;
  await sandbox.handleSelfInspectionTriggerNow(false);
  assert.ok(
    toasts.some(
      t =>
        !t.isErr &&
        t.msg.includes('SIR-OV-DEF') &&
        t.msg.includes('Stage 2 已顺延等待空闲窗口') &&
        t.msg.includes('节点 N-1 忙碌')
    ),
    `expected overview fallback deferred toast, got ${JSON.stringify(toasts)}`
  );

  const overviewFailedRun = {
    run_id: 'SIR-OV-FAIL',
    trigger_kind: 'MANUAL',
    status: 'FAILED',
    stage1_health_score: 80,
    stage2_status: 'FAILED',
  };
  sandbox.api.triggerSelfInspectionRun = async () => ({
    run_id: 'SIR-OV-FAIL',
    status: 'RUNNING_STAGE1',
  });
  sandbox.api.getSelfInspectionRun = async () => ({
    run_id: 'SIR-OV-FAIL',
    status: 'RUNNING_STAGE2',
  });
  sandbox.api.getSelfInspectionSummary = async () => ({
    is_running: false,
    health_score: 80,
    pending_stage2_run_id: null,
    stage2_idle_ready: true,
    stage2_idle_reason: '节点 N-1 空闲就绪',
    latest_run: overviewFailedRun,
  });
  toasts.length = 0;
  await sandbox.handleSelfInspectionTriggerNow(false);
  assert.ok(
    toasts.some(t => t.isErr && t.msg.includes('SIR-OV-FAIL') && t.msg.includes('执行失败')),
    `expected overview fallback FAILED toast, got ${JSON.stringify(toasts)}`
  );
});

test('SI create-draft/create-todo/patch-finding immediately patch in place, preserve scrollTop, sync badges, and recover on 409', async () => {
  const start = appSrc.indexOf('const SI_FINDING_STATUS_LABELS =');
  const end = appSrc.indexOf("document.addEventListener('submit', async e => {", start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);

  const domById = new Map();
  const makeEl = (id, props = {}) => {
    const cls = new Set();
    const el = {
      id,
      value: '',
      textContent: '',
      innerHTML: '',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  const bodyEl = makeEl('si-modal-body', { scrollTop: 320 });
  makeEl('si-modal-error');
  makeEl('si-modal-tabs');
  makeEl('si-modal-health-badge');
  makeEl('si-modal-stage2-badge');
  makeEl('si-modal-live-banner');
  makeEl('si-trigger-btn');
  makeEl('si-trigger-stage2-select');
  makeEl('si-cancel-btn');

  const listeners = {};
  const calls = [];
  const toasts = [];
  let summaryResolve;
  let holdSummary = false;
  let createDraftMode = 'ok';

  const mkRun = (status1 = 'OPEN', draft1 = null, todo2 = null) => ({
    run_id: 'SIR-FAST',
    trigger_kind: 'MANUAL',
    active_turns_count: 2,
    duration_ms: 100,
    stage1_health_score: 84,
    stage2_status: 'SKIPPED',
    stage1_metrics: {},
    findings: [
      {
        finding_fingerprint: 'fp-draft',
        dimension: 'PLATFORM_CODE',
        code: 'CODE_X',
        severity: 'P1',
        title: 'Need draft',
        summary: 's',
        affected_workspace_ids: ['WS-1'],
        occurrences: 1,
        status: status1,
        linked_draft_id: draft1,
        linked_todo_id: null,
        evidence: {},
      },
      {
        finding_fingerprint: 'fp-todo',
        dimension: 'GOVERNANCE',
        code: 'GOV_Y',
        severity: 'P2',
        title: 'Need todo',
        summary: 's',
        affected_workspace_ids: ['WS-1'],
        occurrences: 1,
        status: 'OPEN',
        linked_draft_id: null,
        linked_todo_id: todo2,
        evidence: {},
      },
    ],
  });

  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [],
      nodes: [],
      resources: [],
      todoDrawer: { open: false },
      selfInspectionSummary: { is_running: false, health_score: 84, open_findings_total: 2 },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: mkRun(),
        settings: { enabled: true },
        loadSeq: 0,
        summarySeq: 0,
        actionInFlight: new Set(),
      },
    },
    api: {
      createSelfInspectionDraft: async fp => {
        calls.push(['create-draft', fp]);
        if (createDraftMode === '409') {
          const e = new Error('active draft exists');
          e.status = 409;
          throw e;
        }
        return { draft_id: 'DRF-NEW-1' };
      },
      createSelfInspectionTodo: async fp => {
        calls.push(['create-todo', fp]);
        return { todo_id: 'TD-NEW-1' };
      },
      patchSelfInspectionFinding: async (fp, body) => {
        calls.push(['patch-finding', fp, body]);
        return { status: 'ACKNOWLEDGED', snoozed_until: null, note: null };
      },
      getSelfInspectionSummary: () => {
        calls.push(['get-summary']);
        if (holdSummary) {
          return new Promise(res => {
            summaryResolve = res;
          });
        }
        return Promise.resolve({ is_running: false, health_score: 84, open_findings_total: 2 });
      },
      getSelfInspectionRun: async runId => {
        calls.push(['get-run', runId]);
        return mkRun('DRAFT_CREATED', 'DRF-NEW-1', 'TD-NEW-1');
      },
      listSelfInspectionRuns: async () => {
        calls.push(['list-runs']);
        return { runs: [] };
      },
      getSelfInspectionSettings: async () => {
        calls.push(['get-settings']);
        return { enabled: true };
      },
    },
    draftsMod: {
      refreshDraftsBadge: async () => {
        calls.push(['refresh-drafts-badge']);
      },
      openDraftDetail: async (did, opts) => {
        calls.push(['open-draft', did, opts]);
      },
    },
    loadOverviewTodosSummary: async opts => {
      calls.push(['refresh-todos-summary', opts]);
    },
    loadTodoDrawerData: async opts => {
      calls.push(['refresh-todo-drawer', opts]);
    },
    renderOverview: () => calls.push(['render-overview']),
    closeModal: () => calls.push(['close-modal']),
    openModal: () => {},
    switchTab: tab => calls.push(['switch-tab', tab]),
    setResourcesSubTab: () => {},
    toast: (msg, isErr) => toasts.push({ msg, isErr }),
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    getSiHealthBadgeMeta: score => ({ text: `${score}`, cls: 'x' }),
    SI_DIM_LABELS: {
      EXEC_RUNTIME: '运行态',
      GOVERNANCE: '三层/规程',
      KNOWLEDGE: '知识沉淀',
      PLATFORM_CODE: '平台代码',
    },
    SI_STAGE2_LABELS: { SKIPPED: '已跳过' },
    document: {
      getElementById: id => domById.get(id) || null,
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    window: { confirm: () => true, prompt: () => '' },
    setTimeout,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  // 1. create-draft immediately patches card to DRAFT_CREATED + emerald 查看草案 button BEFORE summary resolves!
  holdSummary = true;
  bodyEl.scrollTop = 320;
  const draftClickPromise = listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-draft' : k === 'data-si-fp' ? 'fp-draft' : null,
      }),
    },
  });
  // Yield microtasks so createSelfInspectionDraft finishes while getSelfInspectionSummary is still pending.
  await Promise.resolve();
  await Promise.resolve();
  await Promise.resolve();
  const midHtml = bodyEl.innerHTML;
  assert.ok(!midHtml.includes('正在加载平台自检数据'), 'must not blank modal with loading spinner');
  assert.ok(midHtml.includes('已转草案'), 'must immediately show 已转草案 badge');
  assert.ok(midHtml.includes('border-emerald-200 bg-emerald-50 text-emerald-700'));
  assert.ok(midHtml.includes('查看草案 (DRF-NEW-1)'), 'must replace 转开发草案 with 查看草案');
  assert.ok(!/\bon[a-z]+\s*=/i.test(midHtml), 'rendered HTML must keep zero-inline CSP');
  assert.equal(bodyEl.scrollTop, 320, 'scrollTop must be preserved during immediate patch');
  assert.ok(
    calls.some(c => c[0] === 'refresh-drafts-badge'),
    'must immediately trigger draftsMod.refreshDraftsBadge()'
  );
  assert.ok(!calls.some(c => c[0] === 'list-runs'), 'findingMutationOnly must skip list-runs');
  assert.ok(!calls.some(c => c[0] === 'get-settings'), 'findingMutationOnly must skip get-settings');
  summaryResolve({ is_running: false, health_score: 84, open_findings_total: 2 });
  await draftClickPromise;
  assert.equal(bodyEl.scrollTop, 320, 'scrollTop must stay preserved after silent refresh');
  assert.ok(!calls.some(c => c[0] === 'render-overview'), 'silent refresh should patch overview card in place');

  // 2. open-draft passes { syncInbox: true }.
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'open-draft' : k === 'data-si-draft-id' ? 'DRF-NEW-1' : null,
      }),
    },
  });
  const openCall = calls.find(c => c[0] === 'open-draft');
  assert.deepEqual(JSON.parse(JSON.stringify(openCall)), [
    'open-draft',
    'DRF-NEW-1',
    { syncInbox: true },
  ]);

  // 3. create-todo and patch-finding immediately patch & refresh todos summary preserving scroll.
  holdSummary = false;
  calls.length = 0;
  bodyEl.scrollTop = 210;
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-todo' : k === 'data-si-fp' ? 'fp-todo' : null,
      }),
    },
  });
  assert.ok(calls.some(c => c[0] === 'refresh-todos-summary'));
  assert.equal(bodyEl.scrollTop, 210);

  calls.length = 0;
  bodyEl.scrollTop = 180;
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action'
            ? 'patch-finding'
            : k === 'data-si-patch'
              ? 'ACK'
              : k === 'data-si-fp'
                ? 'fp-todo'
                : null,
      }),
    },
  });
  assert.ok(calls.some(c => c[0] === 'refresh-todos-summary'));
  assert.equal(bodyEl.scrollTop, 180);

  // 4. 409 Conflict on create-draft still triggers silent modal refresh & drafts badge sync.
  calls.length = 0;
  createDraftMode = '409';
  sandbox.state.selfInspection.selectedRun = mkRun('OPEN', null, null);
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-draft' : k === 'data-si-fp' ? 'fp-draft' : null,
      }),
    },
  });
  await Promise.resolve();
  assert.ok(calls.some(c => c[0] === 'get-run' && c[1] === 'SIR-FAST'));
  assert.ok(calls.some(c => c[0] === 'refresh-drafts-badge'));
});

test('RCY-0F5CCE5A17A3 F-01 & F-02: tokenized actionInFlight lock resists stale finally release and preserves settings tab / saving state', async () => {
  const start = appSrc.indexOf('const SI_FINDING_STATUS_LABELS =');
  const end = appSrc.indexOf("document.addEventListener('submit', async e => {", start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);

  const domById = new Map();
  const makeEl = (id, props = {}) => {
    const cls = new Set();
    const el = {
      id,
      value: '',
      textContent: '',
      innerHTML: '',
      disabled: false,
      scrollTop: 0,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  const bodyEl = makeEl('si-modal-body', { scrollTop: 150 });
  makeEl('si-modal-error');
  makeEl('si-modal-tabs');
  makeEl('si-modal-health-badge');
  makeEl('si-modal-stage2-badge');
  makeEl('si-modal-live-banner');
  makeEl('si-trigger-btn');
  makeEl('si-trigger-stage2-select');
  makeEl('si-cancel-btn');

  const listeners = {};
  let summaryResolve1;
  let todoResolve2;
  let todoCalls = 0;
  let patchFail = false;

  const mkRun = () => ({
    run_id: 'SIR-RACE',
    trigger_kind: 'MANUAL',
    active_turns_count: 1,
    duration_ms: 50,
    stage1_health_score: 90,
    stage2_status: 'SKIPPED',
    stage1_metrics: {},
    findings: [
      {
        finding_fingerprint: 'fp-race',
        dimension: 'PLATFORM_CODE',
        code: 'CODE_R',
        severity: 'P1',
        title: 'Race item',
        summary: 's',
        affected_workspace_ids: ['WS-1'],
        occurrences: 1,
        status: 'OPEN',
        linked_draft_id: null,
        linked_todo_id: null,
        evidence: {},
      },
    ],
  });

  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [],
      nodes: [],
      resources: [],
      todoDrawer: { open: false },
      selfInspectionSummary: { is_running: false, health_score: 90, open_findings_total: 1 },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [],
        selectedRun: mkRun(),
        settings: { enabled: true },
        loadSeq: 0,
        summarySeq: 0,
        actionInFlight: new Set(),
      },
    },
    api: {
      createSelfInspectionDraft: async () => ({ draft_id: 'DRF-RACE-1' }),
      createSelfInspectionTodo: () => {
        todoCalls++;
        return new Promise(res => {
          todoResolve2 = res;
        });
      },
      patchSelfInspectionFinding: async () => {
        if (patchFail) throw new Error('boom');
        return { status: 'ACKNOWLEDGED', snoozed_until: null, note: null };
      },
      getSelfInspectionSummary: () =>
        new Promise(res => {
          summaryResolve1 = res;
        }),
      getSelfInspectionRun: async () => mkRun(),
    },
    draftsMod: { refreshDraftsBadge: async () => {} },
    loadOverviewTodosSummary: async () => {},
    renderOverview: () => {},
    closeModal: () => {},
    openModal: () => {},
    switchTab: () => {},
    setResourcesSubTab: () => {},
    toast: () => {},
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    getSiHealthBadgeMeta: score => ({ text: `${score}`, cls: 'x' }),
    SI_DIM_LABELS: { PLATFORM_CODE: '平台代码' },
    SI_STAGE2_LABELS: { SKIPPED: '已跳过' },
    document: {
      getElementById: id => domById.get(id) || null,
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
    },
    window: { confirm: () => true, prompt: () => '' },
    setTimeout,
  };
  vm.createContext(sandbox);
  vm.runInContext(snippet, sandbox);

  // [F-01] Handler 1 (create-draft) finishes write, releases lock #1, awaits summaryResolve1.
  const p1 = listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-draft' : k === 'data-si-fp' ? 'fp-race' : null,
      }),
    },
  });
  await Promise.resolve();
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(sandbox.state.selfInspection.actionInFlight.has('fp-race'), false);

  // Handler 2 (create-todo) acquires lock #2 on the SAME fp-race while handler 1 is still awaiting refresh.
  const p2 = listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-todo' : k === 'data-si-fp' ? 'fp-race' : null,
      }),
    },
  });
  await Promise.resolve();
  assert.equal(todoCalls, 1);
  assert.equal(sandbox.state.selfInspection.actionInFlight.has('fp-race'), true);

  // Handler 1 finishes its silent refresh & exits finally: MUST NOT clear handler 2's lock!
  summaryResolve1({ is_running: false, health_score: 90, open_findings_total: 1 });
  await p1;
  assert.equal(
    sandbox.state.selfInspection.actionInFlight.has('fp-race'),
    true,
    'stale handler 1 finally must not delete lock #2 held by handler 2'
  );
  // 3rd duplicate click while handler 2 is active must be rejected.
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-todo' : k === 'data-si-fp' ? 'fp-race' : null,
      }),
    },
  });
  assert.equal(todoCalls, 1);

  // resetSelfInspectionModalState() must not clear in-flight token entry.
  assert.ok(sandbox.state.selfInspection.actionInFlightKinds.has('fp-race'));
  sandbox.resetSelfInspectionModalState();
  assert.ok(sandbox.state.selfInspection.actionInFlightKinds.has('fp-race'));

  // Release handler 2 and ensure lock clears cleanly.
  todoResolve2({ todo_id: 'TD-RACE-2' });
  await p2;
  assert.equal(sandbox.state.selfInspection.actionInFlight.has('fp-race'), false);
  assert.equal(sandbox.state.selfInspection.actionInFlightKinds.has('fp-race'), false);

  // [F-02] Background silent refresh & action finally must NOT wipe settings tab or saving state.
  sandbox.state.selfInspection.open = true;
  sandbox.state.selfInspection.tab = 'settings';
  sandbox.state.selfInspection.saving = false;
  sandbox.state.selfInspection.selectedRun = mkRun();
  const sentinelHtml = '<form id="si-settings-form"><input id="unsaved-sentinel" value="dirty"></form>';
  bodyEl.innerHTML = sentinelHtml;

  const pDraftSettings = listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action' ? 'create-draft' : k === 'data-si-fp' ? 'fp-race' : null,
      }),
    },
  });
  await Promise.resolve();
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(bodyEl.innerHTML, sentinelHtml, 'early create-draft rerender must spare settings form');
  summaryResolve1({ is_running: false, health_score: 77, open_findings_total: 1 });
  await pDraftSettings;
  assert.equal(bodyEl.innerHTML, sentinelHtml, 'silent refresh finally must spare settings form');
  assert.equal(domById.get('si-modal-health-badge').textContent, '关注 77');

  // Action failure finally while on settings tab also spares bodyEl.
  patchFail = true;
  await listeners.click({
    target: {
      closest: () => ({
        getAttribute: k =>
          k === 'data-si-action'
            ? 'patch-finding'
            : k === 'data-si-patch'
              ? 'ACK'
              : k === 'data-si-fp'
                ? 'fp-race'
                : null,
      }),
    },
  });
  assert.equal(bodyEl.innerHTML, sentinelHtml, 'failure finally must spare settings form');

  // saving=true on findings tab also skips rewriting #si-modal-body.
  sandbox.state.selfInspection.tab = 'findings';
  sandbox.state.selfInspection.saving = true;
  bodyEl.innerHTML = '<div id="saving-sentinel">keep</div>';
  const pSaving = sandbox.refreshSelfInspectionModalData({
    silent: true,
    preserveScroll: true,
    findingMutationOnly: true,
  });
  summaryResolve1({ is_running: false, health_score: 66, open_findings_total: 1 });
  await pSaving;
  assert.equal(bodyEl.innerHTML, '<div id="saving-sentinel">keep</div>');
  assert.equal(domById.get('si-modal-health-badge').textContent, '关注 66');
});

test('RCY-0F5CCE5A17A3 F-03: initDraftsModule openDraftDetail(syncInbox) maps CAPTURED/TRIAGED/DISPATCHED, resets filters & pagination, resets scrollTop, and highlights card', async () => {
  const domById = new Map();
  const cardHighlights = new Map();
  let scrolledCard = null;
  const makeEl = (id, props = {}) => {
    const cls = new Set();
    const el = {
      id,
      value: '',
      textContent: '',
      innerHTML: '',
      className: '',
      scrollTop: 0,
      attrs: {},
      setAttribute(k, v) {
        this.attrs[k] = String(v);
      },
      getAttribute(k) {
        return this.attrs[k] ?? null;
      },
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        toggle: (c, force) => (force === undefined ? (cls.has(c) ? cls.delete(c) : cls.add(c)) : force ? cls.add(c) : cls.delete(c)),
        contains: c => cls.has(c),
      },
      addEventListener: () => {},
      querySelector: () => null,
      querySelectorAll: () => [],
      ...props,
    };
    domById.set(id, el);
    return el;
  };
  makeEl('draft-detail-drawer');
  const detailBody = makeEl('draft-detail-body', { scrollTop: 240 });
  makeEl('draft-detail-foot');
  makeEl('dd-id');
  makeEl('dd-heading');
  makeEl('draft-filter-domain', { value: 'WORK' });
  makeEl('draft-filter-kind', { value: 'ISSUE' });
  makeEl('draft-filter-workspace', { value: 'WS-1' });
  makeEl('draft-filter-search', { value: 'needle' });
  makeEl('draft-filter-att-btn');
  makeEl('draft-subtabs');
  const listEl = makeEl('draft-list', {
    querySelector: sel => {
      const m = /^\[data-draft-card="([^"]+)"\]$/.exec(sel);
      if (!m) return null;
      const did = m[1];
      const set = cardHighlights.get(did) || new Set();
      cardHighlights.set(did, set);
      return {
        classList: {
          add: c => set.add(c),
          remove: c => set.delete(c),
          contains: c => set.has(c),
        },
        scrollIntoView: () => {
          scrolledCard = did;
        },
      };
    },
  });
  makeEl('draft-kpis');
  makeEl('draft-empty');
  makeEl('nav-drafts-badge');

  const listeners = {};
  const listQueries = [];
  const draftsById = {
    'DRF-CAP-1': {
      draft_id: 'DRF-CAP-1',
      status: 'CAPTURED',
      title: 'Captured draft',
      raw_content: 'raw',
      triage_status: 'PENDING',
      created_at: '2026-12-31T00:00:00Z',
      updated_at: '2026-12-31T00:00:00Z',
    },
    'DRF-TRI-1': {
      draft_id: 'DRF-TRI-1',
      status: 'TRIAGED',
      title: 'Triaged draft',
      raw_content: 'raw',
      triage_status: 'DONE',
      created_at: '2026-12-31T00:00:00Z',
      updated_at: '2026-12-31T00:00:00Z',
    },
    'DRF-DISP-1': {
      draft_id: 'DRF-DISP-1',
      status: 'DISPATCHED',
      title: 'Dispatched draft',
      raw_content: 'raw',
      triage_status: 'DONE',
      dispatched_workspace_id: 'WS-1',
      created_at: '2026-12-31T00:00:00Z',
      updated_at: '2026-12-31T00:00:00Z',
    },
  };

  const sandbox = {
    console,
    Date,
    Math,
    URLSearchParams,
    setTimeout: fn => {
      // Do not keep event loop open with 2400ms highlight cleanup timers.
      return { fn };
    },
    clearTimeout: () => {},
    document: {
      activeElement: null,
      getElementById: id => domById.get(id) || null,
      addEventListener: (ev, fn) => {
        listeners[ev] = fn;
      },
      querySelectorAll: () => [],
    },
    window: { addEventListener: () => {} },
  };
  vm.createContext(sandbox);
  vm.runInContext(
    draftsSrc.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule'),
    sandbox,
    { filename: 'drafts.js' }
  );

  const draftsMod = sandbox.initDraftsModule({
    api: {
      getDraft: async id => draftsById[id],
      listDrafts: async q => {
        listQueries.push(JSON.parse(JSON.stringify(q)));
        return { entries: Object.values(draftsById), counts: { pending: 2, dispatched: 1, all: 3 } };
      },
      getDraftTriageSettings: async () => ({ mode: 'RULES_ONLY' }),
    },
    state: { activeTab: 'drafts', allWorkspaces: [{ workspace_id: 'WS-1', name: 'WS One' }], workspaces: [] },
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    toast: () => {},
    openModal: () => {},
    closeModal: () => {},
    openConfirm: () => Promise.resolve(true),
    copyTextWithFallback: () => Promise.resolve(true),
    refreshData: async () => {},
    openWorkspaceFiles: async () => {},
    openLiveConsole: async () => {},
    openCreateWorkspacePrefill: () => {},
    getActiveWorkspaceId: () => '',
  });

  // Dirty subTab, execState, filters, pagination (pageLimit=100 & exhausted=true via load-more), and scrollTop=240.
  await listeners.click({
    target: { id: 'x', closest: sel => (sel === '[data-draft-subtab]' ? { dataset: { draftSubtab: 'DISPATCHED' } } : null) },
  });
  await listeners.click({
    target: { id: 'x', closest: sel => (sel === '[data-draft-exec]' ? { dataset: { draftExec: 'RUNNING' } } : null) },
  });
  await listeners.click({
    target: { id: 'draft-load-more-btn', closest: () => null },
  });
  await listeners.click({
    target: { id: 'draft-load-more-btn', closest: () => null },
  });
  assert.equal(listQueries[listQueries.length - 1].limit, 150);
  await listeners.click({
    target: { id: 'x', closest: sel => (sel === '[data-draft-subtab]' ? { dataset: { draftSubtab: 'COMPLETED' } } : null) },
  });
  await listeners.click({
    target: { id: 'draft-load-more-btn', closest: () => null },
  });
  assert.equal(listQueries[listQueries.length - 1].limit, 100);
  domById.get('draft-filter-domain').value = 'WORK';
  domById.get('draft-filter-kind').value = 'ISSUE';
  domById.get('draft-filter-search').value = 'needle';
  detailBody.scrollTop = 240;

  // CAPTURED -> PENDING, filters & pageLimit=50 reset, detail scrollTop=0, card highlighted.
  listQueries.length = 0;
  await draftsMod.openDraftDetail('DRF-CAP-1', { syncInbox: true });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(detailBody.scrollTop, 0);
  assert.equal(listQueries[listQueries.length - 1].status, 'PENDING');
  assert.equal(listQueries[listQueries.length - 1].limit, 50);
  assert.equal(listQueries[listQueries.length - 1].exec_state, undefined);
  assert.equal(listQueries[listQueries.length - 1].domain, undefined);
  assert.equal(listQueries[listQueries.length - 1].kind, undefined);
  assert.equal(listQueries[listQueries.length - 1].matched_workspace_id, undefined);
  assert.equal(listQueries[listQueries.length - 1].q, undefined);
  assert.equal(listQueries[listQueries.length - 1].has_attachments, undefined);
  assert.equal(domById.get('draft-filter-domain').value, 'ALL');
  assert.equal(domById.get('draft-filter-kind').value, 'ALL');
  assert.equal(domById.get('draft-filter-search').value, '');
  assert.equal(scrolledCard, 'DRF-CAP-1');
  assert.ok(cardHighlights.get('DRF-CAP-1')?.has('todo-jump-highlight'));
  assert.ok(listEl.innerHTML.includes('DRF-CAP-1'));

  // TRIAGED -> PENDING.
  detailBody.scrollTop = 120;
  listQueries.length = 0;
  await draftsMod.openDraftDetail('DRF-TRI-1', { syncInbox: true });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(detailBody.scrollTop, 0);
  assert.equal(listQueries[listQueries.length - 1].status, 'PENDING');
  assert.equal(listQueries[listQueries.length - 1].limit, 50);
  assert.equal(scrolledCard, 'DRF-TRI-1');

  // DISPATCHED -> DISPATCHED.
  listQueries.length = 0;
  await draftsMod.openDraftDetail('DRF-DISP-1', { syncInbox: true });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(listQueries[listQueries.length - 1].status, 'DISPATCHED');
  assert.equal(listQueries[listQueries.length - 1].limit, 50);
  assert.equal(scrolledCard, 'DRF-DISP-1');
});

test('self-inspection split counts, breakdown suffix, and carried Stage 2 badge render with zero inline CSP', () => {
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  assert.ok(start > 0);
  const snippet = appSrc.slice(start);
  const sandbox = {
    window: { addEventListener: () => {} },
    setInterval: () => 1,
    clearInterval: () => {},
    setTimeout: () => 1,
    clearTimeout: () => {},
    state: {
      activeTab: 'overview',
      selfInspectionSummary: {
        health_score: 86,
        is_running: false,
        stage2_mode: 'READONLY_ACP_ON_SELF_WS',
        open_findings_total: 7,
        action_required_findings_total: 1,
        in_progress_findings_total: 6,
        open_by_dimension: { exec_runtime: 1, governance: 5, knowledge: 1, platform_code: 0 },
        latest_run: {
          run_id: 'SIR-2B43FC10',
          inspected_workspace_count: 6,
          active_turns_count: 83,
          stage2_status: 'COMPLETED',
        },
      },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        actionInFlight: new Set(),
        selectedRun: {
          run_id: 'SIR-2B43FC10',
          stage1_health_score: 86,
          stage1_metrics: {
            health_score_breakdown: {
              base: 100,
              score: 86,
              p2_count: 7,
              p2_penalty: 14,
              open_count: 1,
              in_progress_count: 6,
            },
          },
          findings: [
            {
              finding_fingerprint: 'fp-carried',
              dimension: 'GOVERNANCE',
              code: 'CONTEXT_MANIFEST_UNINITIALIZED_OR_STALE',
              severity: 'P2',
              status: 'DRAFT_CREATED',
              title: 'Carried finding',
              summary: 'Summary',
              affected_workspace_ids: ['WS-1'],
              occurrences: 5,
              classification: 'CONFIG_OR_OPS',
              confidence: 0.92,
              linked_draft_id: 'DRF-1',
              evidence: {
                stage2: {
                  root_cause: 'prev root',
                  carried_from_run_id: 'SIR-6634FB83',
                },
              },
            },
          ],
          warnings: [],
          auto_actions: [],
        },
      },
    },
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    document: { getElementById: () => null, addEventListener: () => {} },
  };
  vm.runInNewContext(snippet, sandbox);

  // Split counts when in_progress_findings_total > 0
  const splitCard = sandbox.renderOverviewSelfInspectionCardHtml();
  assert.ok(splitCard.includes('待处理 1 · 跟进中 6'), splitCard);
  assert.ok(!/on(click|change|input|submit)=/i.test(splitCard));

  // Backwards-compatible fallback when split fields are absent
  delete sandbox.state.selfInspectionSummary.action_required_findings_total;
  delete sandbox.state.selfInspectionSummary.in_progress_findings_total;
  const legacyCard = sandbox.renderOverviewSelfInspectionCardHtml();
  assert.ok(legacyCard.includes('未关闭 7'), legacyCard);

  // Breakdown suffix & carried Stage 2 badge
  const html = sandbox.renderSiFindingsTabHtml();
  assert.ok(html.includes('（待处理 1 · 跟进中 6）'), html);
  assert.ok(html.includes('沿用 SIR-6634FB83'), html);
  assert.ok(html.includes('查看草案 (DRF-1)'), html);
  assert.ok(!html.includes('代码基线已更新 · 建议复核'), html);
  assert.ok(!/on(click|change|input|submit)=/i.test(html));
});

test('SI control-plane draft guard and carried code baseline staleness badge', () => {
  const start = appSrc.indexOf('const SI_DIM_LABELS = {');
  const end = appSrc.indexOf("document.addEventListener('submit', async e => {", start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);

  const sandbox = {
    state: {
      activeTab: 'overview',
      allWorkspaces: [],
      nodes: [],
      resources: [],
      selfInspectionSummary: {
        health_score: 90,
        open_findings_total: 5,
        action_required_findings_total: 5,
        in_progress_findings_total: 0,
      },
      selfInspection: {
        open: true,
        tab: 'findings',
        dimFilter: 'all',
        statusFilter: 'open',
        classFilter: 'all',
        loading: false,
        triggering: false,
        cancelling: false,
        saving: false,
        error: null,
        runs: [],
        settings: {},
        actionInFlight: new Set(),
        selectedRun: {
          run_id: 'SIR-GUARD',
          trigger_kind: 'MANUAL',
          active_turns_count: 2,
          duration_ms: 10,
          stage1_health_score: 90,
          stage1_metrics: {},
          findings: [
            {
              finding_fingerprint: 'fp-manifest',
              dimension: 'GOVERNANCE',
              code: 'CONTEXT_MANIFEST_UNINITIALIZED_OR_STALE',
              severity: 'P2',
              status: 'OPEN',
              title: 'manifest open',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              evidence: {},
            },
            {
              finding_fingerprint: 'fp-trend',
              dimension: 'EXEC_RUNTIME',
              code: 'OVERSIZED_MULTIREPO_TURN_TREND',
              severity: 'P2',
              status: 'OPEN',
              title: 'trend open',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              evidence: {},
            },
            {
              finding_fingerprint: 'fp-bloat-ops',
              dimension: 'EXEC_RUNTIME',
              code: 'STORAGE_TMP_OR_GIT_BLOAT',
              severity: 'P2',
              status: 'OPEN',
              title: 'bloat ops',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              evidence: {},
            },
            {
              finding_fingerprint: 'fp-bloat-code',
              dimension: 'EXEC_RUNTIME',
              code: 'STORAGE_TMP_OR_GIT_BLOAT',
              severity: 'P2',
              status: 'OPEN',
              classification: 'PLATFORM_CODE_IMPROVEMENT',
              confidence: 0.9,
              title: 'bloat code',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              evidence: {
                stage2: {
                  carried_from_run_id: 'SIR-OLD',
                  carried_from_git_head_sha: '2e7dea461234',
                  carried_code_baseline_stale: true,
                },
              },
            },
            {
              finding_fingerprint: 'fp-t2',
              dimension: 'GOVERNANCE',
              code: 'T2_INDEX_DOCS_BLOAT',
              severity: 'P2',
              status: 'OPEN',
              title: 't2 bloat',
              summary: 's',
              affected_workspace_ids: ['WS-1'],
              evidence: {
                stage2: {
                  carried_from_run_id: 'SIR-OLD',
                  carried_code_baseline_stale: false,
                },
              },
            },
          ],
          warnings: [],
          auto_actions: [],
        },
      },
    },
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    document: { getElementById: () => null, addEventListener: () => {} },
  };
  vm.runInNewContext(snippet, sandbox);

  assert.ok(sandbox.getSiDraftBlockReason({ code: 'CONTEXT_MANIFEST_UNINITIALIZED_OR_STALE', dimension: 'GOVERNANCE' }));
  assert.ok(sandbox.getSiDraftBlockReason({ code: 'OVERSIZED_MULTIREPO_TURN_TREND', dimension: 'EXEC_RUNTIME' }));
  assert.ok(sandbox.getSiDraftBlockReason({ code: 'STORAGE_TMP_OR_GIT_BLOAT', dimension: 'EXEC_RUNTIME' }));
  assert.equal(sandbox.getSiDraftBlockReason({ code: 'T2_INDEX_DOCS_BLOAT', dimension: 'GOVERNANCE' }), '');
  assert.equal(
    sandbox.getSiDraftBlockReason({
      code: 'STORAGE_TMP_OR_GIT_BLOAT',
      dimension: 'EXEC_RUNTIME',
      classification: 'PLATFORM_CODE_IMPROVEMENT',
    }),
    ''
  );

  const html = sandbox.renderSiFindingsTabHtml();
  assert.equal((html.match(/控制台直接处理/g) || []).length, 3, html);
  assert.equal((html.match(/data-si-action="create-draft"/g) || []).length, 2, html);
  assert.ok(html.includes('沿用 SIR-OLD'), html);
  assert.equal((html.match(/代码基线已更新 · 建议复核/g) || []).length, 1, html);
  assert.ok(html.includes('2e7dea46'), html);
  assert.ok(!/on(click|change|input|submit)=/i.test(html));
});
