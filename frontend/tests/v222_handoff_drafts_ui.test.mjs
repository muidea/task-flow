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

test('v2.22 HTML modal anchors, dismissLayers z-order, and zero-inline CSP', () => {
  for (const id of [
    'handoff-draft-modal',
    'handoff-draft-form',
    'handoff-draft-body',
    'hd-origin-ctx',
    'hd-error',
    'hd-title-inp',
    'hd-reason-inp',
    'hd-summary-inp',
    'hd-target-ws-sel',
    'hd-priority-sel',
    'handoff-draft-submit-btn',
  ]) {
    assert.ok(indexHtml.includes(`id="${id}"`), `index.html missing #${id}`);
  }
  const attIdx = appSrc.indexOf("id: 'draft-att-preview-modal'");
  const siIdx = appSrc.indexOf("id: 'self-inspection-modal'");
  const cleanupIdx = appSrc.indexOf("id: 'draft-cleanup-modal'");
  const handoffIdx = appSrc.indexOf("id: 'handoff-draft-modal'");
  assert.ok(attIdx > 0 && siIdx > attIdx && cleanupIdx > siIdx && handoffIdx > cleanupIdx);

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

test('v2.22 ApiClient exposes createWorkspaceHandoffDraft and forwards origin_workspace_id', async () => {
  const calls = [];
  const modSrc = `${apiSrc.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\nglobalThis.__ApiClient = TaskFlowApiClient;`;
  const sandbox = {
    URLSearchParams,
    encodeURIComponent,
    fetch: async (url, opts = {}) => {
      calls.push({ url: String(url), method: opts.method || 'GET', body: opts.body });
      return {
        ok: true,
        status: 201,
        headers: { get: () => 'application/json' },
        json: async () => ({ draft: { draft_id: 'DRF-1' }, created: true }),
        text: async () => '{}',
      };
    },
  };
  vm.runInNewContext(modSrc, sandbox);
  const client = new sandbox.__ApiClient('http://localhost:19080/api/v1');
  await client.createWorkspaceHandoffDraft('WS-SRC', {
    title: 'Cross WS issue',
    reason_outside_workspace: 'belongs to backend',
    summary: 'details',
  });
  await client.listDrafts({ origin_workspace_id: 'WS-SRC' });
  assert.equal(calls[0].method, 'POST');
  assert.ok(calls[0].url.endsWith('/api/v1/workspaces/WS-SRC/handoff-drafts'));
  assert.ok(calls[1].url.includes('origin_workspace_id=WS-SRC'));
});

test('v2.22 drafts.js maps WORKSPACE_HANDOFF, escapes origin banner XSS, warns on origin dispatch, and exposes toggle', () => {
  assert.ok(draftsSrc.includes("WORKSPACE_HANDOFF: '工作区交接'"));
  assert.ok(draftsSrc.includes("WORKSPACE_HANDOFF: '工作区交接 (WORKSPACE_HANDOFF)'"));
  assert.ok(draftsSrc.includes('id="ts-auto-handoff-drafts"'));
  assert.ok(draftsSrc.includes('auto_handoff_drafts_enabled'));
  assert.ok(draftsSrc.includes('来源工作区·不建议回派'));

  const fnStart = draftsSrc.indexOf('function escapeDraftOriginHtml(');
  const fnEnd = draftsSrc.indexOf('const DISPATCH_PREF_KEY =', fnStart);
  assert.ok(fnStart > 0 && fnEnd > fnStart);
  const sandbox = {};
  vm.runInNewContext(draftsSrc.slice(fnStart, fnEnd), sandbox);
  const html = sandbox.renderDraftOriginBannerHtml(
    {
      origin: {
        origin_workspace_id: 'WS-SRC',
        origin_workspace_name: '<img src=x> Alpha',
        origin_task_id: 'TSK-9',
        origin_item_id: 'ITM-2',
        origin_turn_index: 5,
        handoff_depth: 1,
        reason_outside_workspace: '<script>alert(1)</script> backend only',
        target_workspace_hint: 'WS-DST',
      },
    },
    []
  );
  assert.ok(html.includes('data-draft-act="open-origin-ws"'));
  assert.ok(html.includes('&lt;img src=x&gt; Alpha'));
  assert.ok(html.includes('&lt;script&gt;alert(1)&lt;/script&gt; backend only'));
  assert.ok(!html.includes('<script>'));
  assert.ok(!html.includes('<img src=x>'));
  assert.ok(html.includes('任务 TSK-9 / 执行项 ITM-2 / 轮次 #5 / 链深 1'));
  assert.ok(html.includes('WS-DST'));
});

test('v2.22 harvest parser, quiet suppression, handoff chip, open-item button, and modal lifecycle', async () => {
  const start = appSrc.indexOf('const HARVEST_KNOWN_KEYS_FE =');
  const end = appSrc.indexOf('function isRestrictedWorkspaceRelPath(', start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);
  const sandbox = {
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    normalizeGoalAlignmentFe: s => String(s || '').trim().toUpperCase(),
    hasTaskflowScopeTokenFe: () => true,
    isEmptyOpenItemPlaceholderFe: s => !String(s || '').trim() || /^none$/i.test(String(s).trim()),
  };
  vm.runInNewContext(snippet, sandbox);

  const raw = JSON.stringify({
    scope: ['TSK-1'],
    goal_alignment: 'PASS',
    summary: 'completed local part',
    open_items: ['Wait for WS-DST schema change'],
    handoff_drafts: [
      {
        title: 'Add column in WS-DST',
        summary: 'Need migration',
        reason: 'Schema lives in WS-DST',
        target_workspace: 'WS-DST',
      },
      {
        title: 'Missing reason ignored',
        summary: 'Ignored',
        reason_outside_workspace: '',
      },
    ],
  });
  const block = { raw, unclosed: false, parsed: sandbox.normalizeHarvestDisplayObjFe(raw) };
  assert.equal(block.parsed.handoffDrafts.length, 1);
  assert.equal(block.parsed.handoffDrafts[0].targetWorkspaceHint, 'WS-DST');
  assert.equal(sandbox.isQuietPassHarvestBlocks([block], true), false);

  const html = sandbox.renderAcpTurnHarvestDetails([block], 7, true, true, {
    quiet: false,
    wsId: 'WS-SRC',
  });
  assert.ok(html.includes('跨区交接 1'));
  assert.ok(html.includes('Add column in WS-DST'));
  assert.ok(html.includes('data-action="wc-open-drafts-inbox"'));
  assert.ok(html.includes('data-action="wc-handoff-open-item"'));
  assert.ok(html.includes('↗ 转跨区草案'));
  assert.ok(!/on(click|change|input|submit)=/i.test(html));

  // Verify closeModal blocks when submitting=true and resets scrollTop/fields when idle.
  const closeStart = appSrc.indexOf('function closeModal(id) {');
  const closeEnd = appSrc.indexOf("  } else if (id === 'credential-rotate-modal') {", closeStart);
  assert.ok(closeStart > 0 && closeEnd > closeStart);
  const closeSnippet = `${appSrc.slice(closeStart, closeEnd)}\n  }\n}`;
  const els = new Map();
  const mkEl = (id, props = {}) => {
    const cls = new Set();
    const el = {
      id,
      value: 'dirty',
      textContent: 'old err',
      scrollTop: 95,
      disabled: true,
      classList: {
        add: (...c) => c.forEach(x => cls.add(x)),
        remove: (...c) => c.forEach(x => cls.delete(x)),
        contains: c => cls.has(c),
      },
      ...props,
    };
    els.set(id, el);
    return el;
  };
  mkEl('handoff-draft-modal');
  mkEl('handoff-draft-body', { scrollTop: 120 });
  mkEl('hd-error');
  mkEl('hd-title-inp');
  mkEl('hd-reason-inp');
  mkEl('hd-summary-inp');
  mkEl('hd-target-ws-sel', { value: 'WS-DST' });
  mkEl('hd-priority-sel', { value: 'P1' });
  mkEl('handoff-draft-submit-btn');

  const closeSandbox = {
    state: { handoffDraftModal: { submitting: true } },
    document: { getElementById: id => els.get(id) || null },
    resetSecretInputs: () => {},
  };
  vm.runInNewContext(closeSnippet, closeSandbox);
  closeSandbox.closeModal('handoff-draft-modal');
  assert.equal(els.get('handoff-draft-modal').classList.contains('hidden'), false);
  closeSandbox.state.handoffDraftModal.submitting = false;
  closeSandbox.closeModal('handoff-draft-modal');
  assert.equal(els.get('handoff-draft-modal').classList.contains('hidden'), true);
  assert.equal(closeSandbox.state.handoffDraftModal, null);
  assert.equal(els.get('handoff-draft-body').scrollTop, 0);
  assert.equal(els.get('hd-title-inp').value, '');
  assert.equal(els.get('hd-reason-inp').value, '');
  assert.equal(els.get('hd-summary-inp').value, '');
  assert.equal(els.get('hd-target-ws-sel').value, '');
  assert.equal(els.get('hd-priority-sel').value, 'P2');
  assert.equal(els.get('hd-error').classList.contains('hidden'), true);
  assert.equal(els.get('handoff-draft-submit-btn').disabled, false);
});

test('v2.22 [F-03] 11-key json/bare harvest fences are recognized and invalid handoff items do not consume the 3-item cap', () => {
  const start = appSrc.indexOf('const HARVEST_KNOWN_KEYS_FE =');
  const end = appSrc.indexOf('function isRestrictedWorkspaceRelPath(', start);
  assert.ok(start > 0 && end > start);
  const snippet = appSrc.slice(start, end);
  const sandbox = {
    esc: s =>
      String(s ?? '')
        .replace(/&/g, '&amp;')
        .replace(/</g, '&lt;')
        .replace(/>/g, '&gt;')
        .replace(/"/g, '&quot;'),
    normalizeGoalAlignmentFe: s => {
      const u = String(s || '').trim().toUpperCase();
      return ['PASS', 'INTENTIONAL_CHANGE', 'PARTIAL', 'BLOCKED'].includes(u) ? u : '';
    },
    hasTaskflowScopeTokenFe: v => JSON.stringify(v).includes('TSK-'),
    isEmptyOpenItemPlaceholderFe: s => !String(s || '').trim() || /^none$/i.test(String(s).trim()),
  };
  vm.runInNewContext(snippet, sandbox);

  const elevenKeyPayload = {
    scope: ['TSK-1'],
    goal_alignment: 'PASS',
    change_kind: 'FEATURE',
    summary: 'completed local scope with handoff',
    deliverables: { workspace_docs: [], data_repo_commit: null, release_tag: null },
    verification: ['node tests'],
    open_items: [],
    review_verdict: 'LGTM',
    severity_counts: { p0: 0, p1: 0, p2: 0 },
    needs_human_action: null,
    handoff_drafts: [
      { title: '', summary: 'missing title', reason: 'r0' },
      { title: 'none', summary: 'placeholder', reason_outside_workspace: 'r1' },
      { title: 'non-string reason', summary: 's', reason_outside_workspace: 123 },
      { title: 'Valid 1', summary: 'Sum 1', reason: 'Other WS 1' },
      { title: 'Valid 2', summary: 'Sum 2', reason_outside_workspace: 'Other WS 2' },
      { title: 'Valid 3', summary: 'Sum 3', reason: 'Other WS 3', target_workspace: 'none' },
      { title: 'Valid 4 capped', summary: 'Sum 4', reason: 'Other WS 4' },
    ],
  };
  assert.equal(Object.keys(elevenKeyPayload).length, 11);
  const raw11 = JSON.stringify(elevenKeyPayload, null, 2);
  assert.equal(sandbox.looksLikeHarvestJsonBodyFe(raw11), true);

  for (const fence of ['```json', '```']) {
    const split = sandbox.splitAcpAssistantHarvest(`Done.\n\n${fence}\n${raw11}\n\`\`\``, true);
    assert.equal(split.harvestBlocks.length, 1);
    assert.equal(split.bodyText.includes('handoff_drafts'), false);
    assert.deepEqual(
      Array.from(split.harvestBlocks[0].parsed.handoffDrafts, h => h.title),
      ['Valid 1', 'Valid 2', 'Valid 3']
    );
    assert.equal(split.harvestBlocks[0].parsed.handoffDrafts[2].targetWorkspaceHint, '');
  }
});

test('v2.22 [F-04] openHandoffDraftModal truncates fractional turns, resolves real activeTaskId, and resets scrollTop after openModal', () => {
  const fnStart = appSrc.indexOf('function openHandoffDraftModal(');
  const fnEnd = appSrc.indexOf("document.getElementById('handoff-draft-form')", fnStart);
  assert.ok(fnStart > 0 && fnEnd > fnStart);
  const fnSrc = appSrc.slice(fnStart, fnEnd);

  const runOpen = (lc, originWs, turnIndex) => {
    const trace = [];
    const els = new Map();
    const mkEl = id => {
      let scrollTopVal = 140;
      const cls = new Set(['hidden']);
      const el = {
        id,
        value: '',
        textContent: '',
        innerHTML: '',
        disabled: false,
        get scrollTop() {
          return scrollTopVal;
        },
        set scrollTop(v) {
          scrollTopVal = v;
          if (id === 'handoff-draft-body') trace.push(`scrollTop=${v}`);
        },
        classList: {
          add: (...c) => c.forEach(x => cls.add(x)),
          remove: (...c) => c.forEach(x => cls.delete(x)),
        },
      };
      els.set(id, el);
      return el;
    };
    for (const id of [
      'hd-origin-ctx',
      'hd-error',
      'hd-title-inp',
      'hd-reason-inp',
      'hd-summary-inp',
      'hd-priority-sel',
      'hd-target-ws-sel',
      'handoff-draft-body',
      'handoff-draft-submit-btn',
    ]) {
      mkEl(id);
    }
    const sandbox = {
      state: {
        allWorkspaces: [originWs, { workspace_id: 'WS-DST', name: 'Target' }],
        liveConsole: lc,
        handoffDraftModal: null,
      },
      document: { getElementById: id => els.get(id) || null },
      esc: s => String(s ?? ''),
      toast: () => {},
      openModal: id => trace.push(`openModal:${id}`),
    };
    vm.runInNewContext(fnSrc, sandbox);
    sandbox.openHandoffDraftModal(originWs.workspace_id, turnIndex, 'cross-ws item');
    return { ctx: sandbox.state.handoffDraftModal, trace };
  };

  // Fractional sub-slot turn truncated to integer; taskId resolved from lc.detail.items (no lc.activeTaskId).
  const r1 = runOpen(
    {
      wsId: 'WS-SRC',
      activeItemId: 'ITM-1',
      sessionKey: 'main',
      detail: {
        workspace: { active_task_id: 'TSK-WS-FALLBACK', active_item_id: 'ITM-1' },
        items: [{ item_id: 'ITM-1', task_id: 'TSK-ITEM-REAL' }],
      },
    },
    { workspace_id: 'WS-SRC', name: 'Origin', active_task_id: 'TSK-LIST' },
    209.001
  );
  assert.equal(r1.ctx.turnIndex, 209);
  assert.equal(r1.ctx.taskId, 'TSK-ITEM-REAL');
  assert.equal(r1.ctx.itemId, 'ITM-1');
  assert.deepEqual(Array.from(r1.trace), ['openModal:handoff-draft-modal', 'scrollTop=0']);

  // Fallback to lc.detail.workspace.active_task_id and reject invalid/out-of-range turnIndex.
  const r2 = runOpen(
    {
      wsId: 'WS-SRC',
      activeItemId: null,
      detail: { workspace: { active_task_id: 'TSK-WS-FALLBACK' }, items: [] },
    },
    { workspace_id: 'WS-SRC', name: 'Origin', active_task_id: 'TSK-LIST' },
    -1
  );
  assert.equal(r2.ctx.turnIndex, null);
  assert.equal(r2.ctx.taskId, 'TSK-WS-FALLBACK');

  const r3 = runOpen(
    { wsId: 'WS-OTHER' },
    { workspace_id: 'WS-SRC', name: 'Origin', active_task_id: 'TSK-LIST', active_item_id: 'ITM-L' },
    0x100000000
  );
  assert.equal(r3.ctx.turnIndex, null);
  assert.equal(r3.ctx.taskId, 'TSK-LIST');
  assert.equal(r3.ctx.itemId, 'ITM-L');

  const r4 = runOpen(null, { workspace_id: 'WS-SRC', name: 'Origin' }, 'abc');
  assert.equal(r4.ctx.turnIndex, null);

  // Verify drafts.js resets triage settings drawer scrollTop after openModal.
  const openIdx = draftsSrc.indexOf("openModal('draft-triage-settings-drawer');");
  const resetIdx = draftsSrc.indexOf('body.scrollTop = 0;', openIdx);
  assert.ok(openIdx > 0 && resetIdx > openIdx && resetIdx - openIdx < 80);
});
