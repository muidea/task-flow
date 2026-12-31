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

function createV25ConsoleHarness(apiOverrides = {}) {
  const domById = new Map();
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
        el.className = (el.className || '').split(/\s+/).filter(c => c && !rm.has(c)).join(' ');
      },
      contains(c) {
        return (el.className || '').split(/\s+/).includes(c);
      },
      toggle(c, force) {
        if (force === undefined) {
          if (this.contains(c)) { this.remove(c); return false; }
          this.add(c); return true;
        }
        if (force) { this.add(c); return true; }
        this.remove(c); return false;
      },
    };
  }

  function unescapeHtmlEntities(s) {
    return String(s || '')
      .replace(/&#39;/g, "'")
      .replace(/&quot;/g, '"')
      .replace(/&lt;/g, '<')
      .replace(/&gt;/g, '>')
      .replace(/&amp;/g, '&');
  }

  function parseCtxFeatureRows(htmlStr) {
    const blocks = String(htmlStr || '').split(/(?=<div\s+data-ctx-feature-row=")/g);
    const rows = [];
    for (const block of blocks) {
      const rm = /data-ctx-feature-row="(\d+)"/.exec(block);
      if (!rm) continue;
      const idx = rm[1];
      const fields = {};
      const inputRe = /<input[^>]*data-ctx-field="([^"]+)"[^>]*value="([^"]*)"[^>]*>/g;
      let m;
      while ((m = inputRe.exec(block)) !== null) {
        const inp = createEl('input');
        inp.setAttribute('data-ctx-idx', idx);
        inp.setAttribute('data-ctx-field', m[1]);
        inp.value = unescapeHtmlEntities(m[2]);
        fields[m[1]] = inp;
      }
      const taRe = /<textarea[^>]*data-ctx-field="([^"]+)"[^>]*>([\s\S]*?)<\/textarea>/g;
      while ((m = taRe.exec(block)) !== null) {
        const ta = createEl('textarea');
        ta.setAttribute('data-ctx-idx', idx);
        ta.setAttribute('data-ctx-field', m[1]);
        ta.value = unescapeHtmlEntities(m[2]);
        fields[m[1]] = ta;
      }
      const removeBtn = createEl('button');
      removeBtn.setAttribute('data-ctx-remove-feature', idx);
      removeBtn.closest = sel => (sel === '[data-ctx-remove-feature]' ? removeBtn : null);
      const rowEl = createEl('div');
      rowEl.setAttribute('data-ctx-feature-row', idx);
      rowEl._fields = fields;
      rowEl._removeBtn = removeBtn;
      rowEl.querySelector = sel => {
        const fm = /^\[data-ctx-field="([^"]+)"\]$/.exec(sel);
        return fm ? fields[fm[1]] || null : null;
      };
      rowEl.querySelectorAll = sel => (sel === '[data-ctx-remove-feature]' ? [removeBtn] : []);
      rows.push(rowEl);
    }
    return rows;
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
      options: [],
      selectedIndex: 0,
      scrollTop: 0,
      scrollHeight: 0,
      clientHeight: 0,
      children: [],
      _ctxRows: [],
      _innerHTML: '',
      _textContent: '',
      get innerHTML() { return this._innerHTML; },
      set innerHTML(v) {
        this._innerHTML = String(v ?? '');
        if (this.id === 'pm-ctx-features-list') {
          this._ctxRows = parseCtxFeatureRows(this._innerHTML);
        }
      },
      get textContent() { return this._textContent; },
      set textContent(v) { this._textContent = String(v ?? ''); },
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
      getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attributes, k) ? this.attributes[k] : null; },
      setAttribute(k, v) { this.attributes[k] = String(v); },
      addEventListener(type, fn) {
        if (!this._listeners[type]) this._listeners[type] = [];
        this._listeners[type].push(fn);
      },
      dispatchEvent(ev = {}) {
        const evt = { preventDefault() {}, target: this, ...ev };
        for (const fn of this._listeners[evt.type] || []) fn(evt);
      },
      closest() { return null; },
      contains() { return false; },
      querySelector(sel) {
        if (this.id === 'pm-ctx-features-list' && sel === '[data-ctx-feature-row]') {
          return this._ctxRows[0] || null;
        }
        return null;
      },
      querySelectorAll(sel) {
        if (this.id === 'pm-ctx-features-list' && sel === '[data-ctx-feature-row]') {
          return this._ctxRows;
        }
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
    if (!domById.has(idVal)) {
      const el = createEl(tName, idVal);
      const clsMatch = /\bclass="([^"]*)"/.exec(attrs);
      if (clsMatch) el.className = clsMatch[1];
      domById.set(idVal, el);
    }
  }
  if (!domById.has('toast-box')) domById.set('toast-box', createEl('div', 'toast-box'));

  let blobId = 1;
  class MockBlob {
    constructor(parts = [], opts = {}) {
      this.parts = parts;
      this.type = opts.type || '';
      this.size = 0;
    }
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
    Blob: MockBlob,
    URL: {
      createObjectURL: b => `blob:mock/${blobId++}:${b?.type || ''}`,
      revokeObjectURL: () => {},
    },
    navigator: { clipboard: { writeText: async () => {} } },
    localStorage: {
      _m: {},
      getItem(k) { return this._m[k] || null; },
      setItem(k, v) { this._m[k] = String(v); },
      removeItem(k) { delete this._m[k]; },
    },
    setTimeout: () => 1,
    clearTimeout: () => {},
    setInterval: () => 1,
    clearInterval: () => {},
    requestAnimationFrame: () => 1,
    cancelAnimationFrame: () => {},
    confirm: () => true,
    EventSource: class { addEventListener() {} close() {} },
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
    Event: class Event { constructor(t) { this.type = t; } },
    TaskFlowApiClient: class MockApi {
      constructor() {
        Object.assign(this, apiOverrides);
      }
    },
  };
  sandbox.document.addEventListener = (type, fn) => {
    const arr = docListeners.get(type) || [];
    arr.push(fn);
    docListeners.set(type, arr);
  };
  sandbox.document.dispatchEvent = ev => {
    const arr = docListeners.get(ev.type) || [];
    for (const fn of arr) fn(ev);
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
      '\n;globalThis.__appHooks = { state, api, draftsMod, openModal, closeModal, loadWorkspaceHarvestAudit, openHarvestAuditModal, splitAcpUserPrompt, summarizeInjectedContextTags, splitAcpAssistantHarvest, renderAcpTurnHarvestDetails, renderAcpTurnCard, renderConsoleOutput, switchConsoleSession, openLiveConsole, ingestSessionUpdate, renderWorkspaceConsoleHarvestAuditPill, renderHarvestAuditModal, openPatchWorkspaceModal, populateContextManifestForm, readContextManifestForm, renderContextDrawer, openContextDrawer, openContextRefreshWizard, renderContextRefreshWizard, closeContextRefreshWizard, startContextRefreshAuditFromWizard, scheduleContextRefreshAuditPolling, executeContextRefreshBatch, applyAuditProposalToWizard, syncContextRefreshWizardFooterAndTabs, validateContextTierWeights, computeContextTierBudgets, validateContextRefreshDraft, buildDraftFromContextRefreshPreview, normalizeAutoRefreshPolicy, normalizeGuardCwdScope, buildAcpDocCalibrationPrompt, dispatchAcpDocCalibrationFromWizard, submitContextRefreshWizard, loadWorkspaceStorageCleanupPreview, applyWorkspaceStorageCleanupSelection, renderHarvestStorageCleanupSectionHtml, getCrwGovDiagActionSpec, buildCanonicalContextManifestPayload, isSafeManifestRelPath, isSafeManifestRelPathOrDir, stripConsolePreviewMarkdown, collectWorkspaceSubSessions, renderConsoleSubSessionsBar };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  return {
    app: sandbox.__appHooks,
    domById,
    toasts,
    createEl,
    dispatchDocEvent: ev => sandbox.document.dispatchEvent(ev),
    setActiveElement: el => {
      sandbox.document.activeElement = el;
    },
  };
}

test('splitAcpUserPrompt and summarizeInjectedContextTags cleanly strip Goal & Contract Anchor preamble', () => {
  const { app } = createV25ConsoleHarness();
  const promptWithAnchor = [
    '[TaskFlow Goal & Contract Anchor]',
    '[T0 Charter (Weight 100)] Goal: Keep CSP & queue invariants clean.',
    '[T1 Scope (Weight 80)] task=TSK-1 item=ITM-1 | Accept: 1. Implement audit',
    '',
    '[Current Instruction]',
    '请补充前端控制台审计弹窗验证',
  ].join('\n');

  const split1 = app.splitAcpUserPrompt(promptWithAnchor, '');
  assert.equal(split1.userText, '请补充前端控制台审计弹窗验证');
  assert.match(split1.systemContext, /\[TaskFlow Goal & Contract Anchor\]/);
  const tags1 = app.summarizeInjectedContextTags(split1.systemContext);
  assert.ok(tags1.includes('目标契约锚点'), `expected 目标契约锚点 tag, got ${JSON.stringify(tags1)}`);

  const comboPrompt = [
    '[TaskFlow Directory Layout]',
    '- Workspace dir: /tmp/ws',
    '',
    '[TaskFlow Goal & Contract Anchor]',
    '[T0 Charter (Weight 100)] Must obey product invariants.',
    '',
    '[Current Instruction]',
    '修复并运行回归测试',
  ].join('\n');
  const split2 = app.splitAcpUserPrompt(comboPrompt, '');
  assert.equal(split2.userText, '修复并运行回归测试');
  const tags2 = app.summarizeInjectedContextTags(split2.systemContext);
  assert.ok(tags2.includes('目录布局'));
  assert.ok(tags2.includes('目标契约锚点'));

  const subPrompt = [
    '[TaskFlow Controlled Subsession Orchestration]',
    '- Create & execute via Control API',
    '',
    '[TaskFlow 派生子会话状态自动感知]',
    '- draft_id=DRF-9',
    '',
    '[Current Instruction]',
    '验收子会话产物',
  ].join('\n');
  const split3 = app.splitAcpUserPrompt(subPrompt, '');
  assert.equal(split3.userText, '验收子会话产物');
  const tags3 = app.summarizeInjectedContextTags(split3.systemContext);
  assert.ok(tags3.includes('受控子会话编排'));
  assert.ok(tags3.includes('派生子会话感知'));
});

test('renderWorkspaceConsoleHarvestAuditPill and renderHarvestAuditModal stay CSP-safe and render SKIPPED checks', () => {
  const { app, domById } = createV25ConsoleHarness();
  const { state } = app;
  const pill = domById.get('wc-harvest-audit-pill');
  const modalBody = domById.get('harvest-audit-modal-body');
  const modalBadge = domById.get('harvest-audit-modal-badge');
  assert.ok(pill, 'wc-harvest-audit-pill must exist in index.html');
  assert.ok(modalBody, 'harvest-audit-modal-body must exist in index.html');

  state.liveConsole.wsId = 'WS-V25';
  state.allWorkspaces = [{ workspace_id: 'WS-V25', name: '<img src=x onerror=alert(1)>', data_repo_head_sha: 'abc1234' }];

  for (const [level, label] of [
    ['HEALTHY', '已对齐'],
    ['ATTENTION', '待处理'],
    ['DRIFT', '存在偏移'],
  ]) {
    state.wsHarvestAuditById['WS-V25'] = {
      workspace_id: 'WS-V25',
      level,
      audited_at: '2026-12-11T15:00:00Z',
      cached: level === 'HEALTHY',
      node_online: level !== 'ATTENTION',
      pending_dispatched_drafts: level === 'HEALTHY' ? 0 : 2,
      tmp_reclaimable_bytes: 2048,
      checks: [
        { key: 'outcome_integrity', title: '轮次交付汇总', status: 'OK', summary: '正常', details: [] },
        { key: 'draft_action_sync', title: '草案与交付状态同步', status: 'INFO', summary: '2 个等待终验', details: ['DRF-1'] },
        { key: 'data_repo_anchor_parity', title: '数据仓库核对', status: 'SKIPPED', summary: '节点离线已跳过', details: ['<script>bad()</script>'] },
        { key: 'tmp_dir_cleanliness', title: '临时目录整洁度', status: 'WARN', summary: '残留 2048 B', details: [] },
        { key: 'orphan_subsessions', title: '孤立子会话', status: 'OK', summary: '无孤儿会话', details: [] },
      ],
    };

    app.renderWorkspaceConsoleHarvestAuditPill();
    assert.equal(pill.classList.contains('hidden'), false);
    assert.ok(pill.innerHTML.includes(label), `pill missing ${label}`);
    if (level === 'ATTENTION') {
      assert.ok(pill.innerHTML.includes('收尾审计: 待处理'));
    }
    assert.ok(!/onclick\s*=/i.test(pill.innerHTML), 'pill HTML must not contain inline handlers');
  }

  app.renderHarvestAuditModal('WS-V25');
  assert.ok(domById.get('harvest-audit-modal-title').textContent.includes('交付合规核对'));
  assert.ok(modalBadge.textContent.includes('DRIFT'));
  assert.ok(modalBody.innerHTML.includes('SKIPPED'));
  assert.ok(modalBody.innerHTML.includes('outcome_integrity'));
  assert.ok(modalBody.innerHTML.includes('orphan_subsessions'));
  assert.ok(modalBody.innerHTML.includes('data-harvest-action="sync-delivery"'));
  assert.ok(modalBody.innerHTML.includes('&lt;script&gt;bad()&lt;/script&gt;'));
  assert.ok(!/onclick\s*=/i.test(modalBody.innerHTML), 'modal HTML must not contain inline handlers');
  assert.ok(!/onclick\s*=/i.test(indexHtmlRaw.slice(indexHtmlRaw.indexOf('harvest-audit-modal'))));

  // Distinguish awaiting_review_drafts vs in-flight dispatched drafts (while preserving legacy fallback)
  state.wsHarvestAuditById['WS-V25'] = {
    workspace_id: 'WS-V25',
    level: 'ATTENTION',
    audited_at: '2026-12-12T09:00:00Z',
    cached: false,
    node_online: true,
    pending_dispatched_drafts: 2,
    awaiting_review_drafts: 1,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };
  app.renderWorkspaceConsoleHarvestAuditPill();
  assert.ok(pill.innerHTML.includes('1 待验收 · 1 推进中'), `got: ${pill.innerHTML}`);
  app.renderHarvestAuditModal('WS-V25');
  assert.ok(modalBody.innerHTML.includes('1 待验收 · 1 推进中'), `got: ${modalBody.innerHTML}`);

  state.wsHarvestAuditById['WS-V25'] = {
    workspace_id: 'WS-V25',
    level: 'HEALTHY',
    audited_at: '2026-12-12T09:01:00Z',
    cached: false,
    node_online: true,
    pending_dispatched_drafts: 1,
    awaiting_review_drafts: 0,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };
  app.renderWorkspaceConsoleHarvestAuditPill();
  assert.ok(pill.innerHTML.includes('1 推进中'), `got: ${pill.innerHTML}`);
  assert.ok(!pill.innerHTML.includes('待验收'), `in-flight-only pill should not say 待验收: ${pill.innerHTML}`);

  state.wsHarvestAuditById['WS-V25'] = {
    workspace_id: 'WS-V25',
    level: 'ATTENTION',
    audited_at: '2026-12-12T09:02:00Z',
    cached: false,
    node_online: true,
    pending_dispatched_drafts: 2,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };
  app.renderWorkspaceConsoleHarvestAuditPill();
  assert.ok(pill.innerHTML.includes('2 待验收'), `legacy fallback should say 2 待验收: ${pill.innerHTML}`);
});

test('TaskFlowApiClient harvest-audit and sync-delivery-state endpoints serialize expected HTTP requests', async () => {
  const calls = [];
  const apiSandbox = {
    URLSearchParams,
    encodeURIComponent,
    decodeURIComponent,
    Error,
    String,
    JSON,
    Object,
    FormData: class {},
    fetch: async (url, init) => {
      calls.push({ url, init });
      return {
        ok: true,
        status: 200,
        json: async () => ({ ok: true, url }),
      };
    },
  };
  apiSandbox.window = undefined;
  vm.createContext(apiSandbox);
  vm.runInContext(
    `${apiCodeRaw.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\n;globalThis.TaskFlowApiClient = TaskFlowApiClient;`,
    apiSandbox,
    { filename: 'api.js' }
  );

  const client = new apiSandbox.TaskFlowApiClient('http://127.0.0.1:18080/api/v1');
  client.setAdminToken('adm-secret');

  await client.getWorkspaceHarvestAudit('WS/1', { refresh: false });
  await client.getWorkspaceHarvestAudit('WS/1', { refresh: true });
  await client.syncWorkspaceDeliveryState('WS/1', {
    draft_ids: ['DRF-1'],
    commit_sha: '0123abcd',
    release_tag: 'v0.2.0-rc.50',
  });
  await client.previewWorkspaceContextRefresh('WS/1', { mode: 'RULE', focus_hint: 'wizard' });
  await client.applyWorkspaceContextRefresh('WS/1', { reanchor_only: true, force_reanchor: true });

  assert.equal(calls.length, 5);
  assert.equal(calls[0].url, 'http://127.0.0.1:18080/api/v1/workspaces/WS%2F1/harvest-audit?refresh=false');
  assert.equal(calls[0].init.headers.Authorization, 'Bearer adm-secret');
  assert.equal(calls[1].url, 'http://127.0.0.1:18080/api/v1/workspaces/WS%2F1/harvest-audit?refresh=true');
  assert.equal(calls[2].url, 'http://127.0.0.1:18080/api/v1/workspaces/WS%2F1/sync-delivery-state');
  assert.equal(calls[2].init.method, 'POST');
  assert.deepEqual(JSON.parse(calls[2].init.body), {
    draft_ids: ['DRF-1'],
    commit_sha: '0123abcd',
    release_tag: 'v0.2.0-rc.50',
  });
  assert.equal(calls[3].url, 'http://127.0.0.1:18080/api/v1/workspaces/WS%2F1/context/refresh-preview');
  assert.equal(calls[3].init.method, 'POST');
  assert.deepEqual(JSON.parse(calls[3].init.body), { mode: 'RULE', focus_hint: 'wizard' });
  assert.equal(calls[4].url, 'http://127.0.0.1:18080/api/v1/workspaces/WS%2F1/context/refresh-apply');
  assert.equal(calls[4].init.method, 'POST');
  assert.deepEqual(JSON.parse(calls[4].init.body), { reanchor_only: true, force_reanchor: true });
});

test('renderHarvestAuditModal prefers live wsGitStatusById SHA, preserves per-ws inputs/focus, and renders multiline pre-wrap', () => {
  const { app, domById, createEl, setActiveElement } = createV25ConsoleHarness();
  const { state } = app;
  const modalBody = domById.get('harvest-audit-modal-body');

  state.allWorkspaces = [
    { workspace_id: 'WS-A', name: 'Workspace A', data_repo_head_sha: 'db00001' },
    { workspace_id: 'WS-B', name: 'Workspace B', data_repo_head_sha: 'db00002' },
  ];
  state.wsGitStatusById['WS-A'] = { data_repo: { head_sha: 'live9999' } };
  state.wsHarvestAuditById['WS-A'] = {
    workspace_id: 'WS-A',
    level: 'ATTENTION',
    audited_at: '2026-12-12T00:00:00Z',
    cached: false,
    node_online: true,
    pending_dispatched_drafts: 1,
    tmp_reclaimable_bytes: 0,
    checks: [
      { key: 'data_repo_anchor_parity', title: 'Diff', status: 'WARN', summary: 'dirty', details: ['line1\nline2'] },
    ],
  };
  state.wsHarvestAuditById['WS-B'] = {
    workspace_id: 'WS-B',
    level: 'HEALTHY',
    audited_at: '2026-12-12T00:00:00Z',
    cached: true,
    node_online: true,
    pending_dispatched_drafts: 0,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };

  state.wsHarvestAuditModalWsId = 'WS-A';
  app.renderHarvestAuditModal('WS-A');
  assert.ok(modalBody.innerHTML.includes('value="live9999"'));
  assert.ok(modalBody.innerHTML.includes('whitespace-pre-wrap'));

  // Simulate user editing commit & tag inputs while focus is on #ha-sync-tag-inp
  const commitInp = createEl('input', 'ha-sync-commit-inp');
  commitInp.value = 'custom123';
  const tagInp = createEl('input', 'ha-sync-tag-inp');
  tagInp.value = 'v0.2.0-rc.52';
  let focused = false;
  let selection = null;
  tagInp.focus = () => { focused = true; };
  tagInp.setSelectionRange = (s, e) => { selection = [s, e]; };
  tagInp.selectionStart = 2;
  tagInp.selectionEnd = 5;
  domById.set('ha-sync-commit-inp', commitInp);
  domById.set('ha-sync-tag-inp', tagInp);
  setActiveElement(tagInp);

  state.wsHarvestAuditSyncingByWs['WS-A'] = true;
  app.renderHarvestAuditModal('WS-A');
  assert.ok(modalBody.innerHTML.includes('value="custom123"'));
  assert.ok(modalBody.innerHTML.includes('value="v0.2.0-rc.52"'));
  assert.ok(modalBody.innerHTML.includes('同步中…'));
  assert.equal(focused, true);
  assert.deepEqual(selection, [2, 5]);

  // Switching to WS-B must NOT leak WS-A inputs and must use per-ws syncing state
  state.wsHarvestAuditModalWsId = 'WS-B';
  app.renderHarvestAuditModal('WS-B');
  assert.ok(!modalBody.innerHTML.includes('custom123'));
  assert.ok(modalBody.innerHTML.includes('value="db00002"'));
  assert.ok(modalBody.innerHTML.includes('同步交付状态'));
});

test('loadWorkspaceHarvestAudit deduplicates inflight !refresh and discards out-of-order stale responses', async () => {
  const resolvers = [];
  let callCount = 0;
  const { app } = createV25ConsoleHarness({
    getWorkspaceHarvestAudit: async (wsId, { refresh }) => {
      callCount++;
      return new Promise(resolve => {
        resolvers.push({ wsId, refresh, resolve });
      });
    },
  });

  const p1 = app.loadWorkspaceHarvestAudit('WS-RACE', { refresh: false, silent: true });
  const p1Dup = app.loadWorkspaceHarvestAudit('WS-RACE', { refresh: false, silent: true });
  assert.equal(callCount, 1, 'concurrent !refresh must share inflight promise');

  const p2 = app.loadWorkspaceHarvestAudit('WS-RACE', { refresh: true, silent: true });
  assert.equal(callCount, 2, 'refresh=true must start newer seq request');

  // Resolve newer seq=2 FIRST, then stale seq=1 SECOND
  resolvers[1].resolve({ workspace_id: 'WS-RACE', level: 'HEALTHY', cached: false, checks: [] });
  await p2;
  resolvers[0].resolve({ workspace_id: 'WS-RACE', level: 'DRIFT', cached: true, checks: [] });
  await Promise.all([p1, p1Dup]);

  assert.equal(app.state.wsHarvestAuditById['WS-RACE'].cached, false);
  assert.equal(app.state.wsHarvestAuditById['WS-RACE'].level, 'HEALTHY');
  assert.equal(app.state.wsHarvestAuditLoading['WS-RACE'], false);
});

test('openDispatchedForWorkspace resets stale filters, honors skipLoad, and Escape closes harvest-audit-modal', async () => {
  let listDraftsCalls = 0;
  let lastListOpts = null;
  const { app, domById, dispatchDocEvent } = createV25ConsoleHarness({
    listDrafts: async opts => {
      listDraftsCalls++;
      lastListOpts = opts;
      return { entries: [], counts: { pending: 0, dispatched: 0, completed: 0, kept: 0, merged: 0, archived: 0, all: 0 }, total: 0 };
    },
  });

  domById.get('draft-filter-domain').value = 'LIFE';
  domById.get('draft-filter-kind').value = 'IDEA';
  domById.get('draft-filter-search').value = 'stale query';

  app.draftsMod.openDispatchedForWorkspace('WS-TARGET', { skipLoad: true });
  assert.equal(listDraftsCalls, 0);
  assert.equal(domById.get('draft-filter-domain').value, 'ALL');
  assert.equal(domById.get('draft-filter-kind').value, 'ALL');
  assert.equal(domById.get('draft-filter-workspace').value, 'WS-TARGET');
  assert.equal(domById.get('draft-filter-search').value, '');

  app.draftsMod.openDispatchedForWorkspace('WS-TARGET2');
  await new Promise(r => setImmediate(r));
  assert.equal(listDraftsCalls, 1);
  assert.equal(lastListOpts.status, 'DISPATCHED');
  assert.equal(lastListOpts.matched_workspace_id, 'WS-TARGET2');
  assert.equal(lastListOpts.domain, undefined);
  assert.equal(lastListOpts.kind, undefined);
  assert.equal(lastListOpts.q, undefined);

  const auditModal = domById.get('harvest-audit-modal');
  app.state.wsHarvestAuditModalWsId = 'WS-TARGET2';
  auditModal.classList.remove('hidden');
  dispatchDocEvent({ type: 'keydown', key: 'Escape', preventDefault() {} });
  assert.equal(auditModal.classList.contains('hidden'), true);
  assert.equal(app.state.wsHarvestAuditModalWsId, null);
});

test('splitAcpUserPrompt prioritizes double-newline separator over inline [Current Instruction] mentions', () => {
  const { app } = createV25ConsoleHarness();
  const prompt = [
    '[TaskFlow Directory Layout]',
    '- Workspace dir: /tmp/ws',
    '- Note mentions format on next line:',
    '[Current Instruction] is mentioned inside preamble quote',
    '',
    '[Current Instruction]',
    '真正的用户指令内容',
  ].join('\n');

  const parsed = app.splitAcpUserPrompt(prompt, '');
  assert.equal(parsed.userText, '真正的用户指令内容');
  assert.ok(parsed.systemContext.includes('is mentioned inside preamble quote'));
});

test('renderHarvestAuditModal guards cross-ws focus/inputs, disables inputs while syncing, clears draft inputs on sync, and resets on closeModal', async () => {
  let syncMode = 'fail';
  const { app, domById, createEl, setActiveElement, dispatchDocEvent } = createV25ConsoleHarness({
    syncWorkspaceDeliveryState: async (wsId, payload) => {
      if (syncMode === 'fail') {
        throw new Error('HTTP 500 mock error');
      }
      return {
        workspace_id: wsId,
        updated_draft_ids: ['DRF-1'],
        flushed_draft_md_ids: ['DRF-1'],
        deferred_draft_md_flush: false,
        commit_sha: payload.commit_sha,
        release_tag: payload.release_tag,
        synced_at: '2026-12-12T00:00:00Z',
      };
    },
    getWorkspaceHarvestAudit: async wsId => ({
      workspace_id: wsId,
      level: 'HEALTHY',
      audited_at: '2026-12-12T00:01:00Z',
      cached: false,
      node_online: true,
      pending_dispatched_drafts: 0,
      tmp_reclaimable_bytes: 0,
      checks: [],
    }),
  });

  const { state } = app;
  const modalBody = domById.get('harvest-audit-modal-body');
  state.allWorkspaces = [
    { workspace_id: 'WS-1', name: 'Workspace 1', data_repo_head_sha: 'aaaa1111' },
    { workspace_id: 'WS-2', name: 'Workspace 2', data_repo_head_sha: 'bbbb2222' },
  ];
  state.wsHarvestAuditById['WS-1'] = {
    workspace_id: 'WS-1',
    level: 'ATTENTION',
    audited_at: '2026-12-12T00:00:00Z',
    cached: false,
    node_online: true,
    pending_dispatched_drafts: 1,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };
  state.wsHarvestAuditById['WS-2'] = {
    workspace_id: 'WS-2',
    level: 'HEALTHY',
    audited_at: '2026-12-12T00:00:00Z',
    cached: true,
    node_online: true,
    pending_dispatched_drafts: 0,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };

  // Unmodified commit input tracks defaultSha updates cleanly when live git status refreshes
  state.wsHarvestAuditModalWsId = 'WS-1';
  app.renderHarvestAuditModal('WS-1');
  assert.equal(modalBody.dataset.wsId, 'WS-1');
  assert.equal(modalBody.dataset.defaultCommit, 'aaaa1111');

  const unmodifiedCommit = createEl('input', 'ha-sync-commit-inp');
  unmodifiedCommit.value = 'aaaa1111';
  const unmodifiedTag = createEl('input', 'ha-sync-tag-inp');
  unmodifiedTag.value = '';
  domById.set('ha-sync-commit-inp', unmodifiedCommit);
  domById.set('ha-sync-tag-inp', unmodifiedTag);
  state.wsGitStatusById['WS-1'] = { data_repo: { head_sha: 'live2222' } };
  app.renderHarvestAuditModal('WS-1');
  assert.equal(state.wsHarvestAuditDraftInputs['WS-1'], undefined);
  assert.ok(modalBody.innerHTML.includes('value="live2222"'));
  assert.equal(modalBody.dataset.defaultCommit, 'live2222');

  // Switch WS-1 -> WS-2 with focus still on WS-1 input: must NOT restore focus or copy WS-1 DOM values to WS-2
  const staleCommit = createEl('input', 'ha-sync-commit-inp');
  staleCommit.value = 'user-edited-sha';
  let ws2Focused = false;
  staleCommit.focus = () => { ws2Focused = true; };
  staleCommit.selectionStart = 1;
  staleCommit.selectionEnd = 4;
  domById.set('ha-sync-commit-inp', staleCommit);
  setActiveElement(staleCommit);

  state.wsHarvestAuditModalWsId = 'WS-2';
  app.renderHarvestAuditModal('WS-2');
  assert.equal(ws2Focused, false);
  assert.equal(state.wsHarvestAuditDraftInputs['WS-2'], undefined);
  assert.ok(modalBody.innerHTML.includes('value="bbbb2222"'));

  // Syncing disables commit/tag inputs and failure sets inline error banner; success clears draft inputs & error
  state.wsHarvestAuditModalWsId = 'WS-1';
  app.renderHarvestAuditModal('WS-1');
  const syncCommit = createEl('input', 'ha-sync-commit-inp');
  syncCommit.value = 'abcd1234';
  const syncTag = createEl('input', 'ha-sync-tag-inp');
  syncTag.value = 'v0.2.0-rc.99';
  domById.set('ha-sync-commit-inp', syncCommit);
  domById.set('ha-sync-tag-inp', syncTag);

  const syncBtn = {
    getAttribute: k => (k === 'data-harvest-action' ? 'sync-delivery' : null),
    closest(sel) { return sel === '[data-harvest-action]' ? this : null; },
  };
  dispatchDocEvent({ type: 'click', target: syncBtn });
  // Immediately while syncing is inflight, modal HTML shows disabled inputs
  assert.equal(state.wsHarvestAuditSyncingByWs['WS-1'], true);
  assert.ok(modalBody.innerHTML.includes('id="ha-sync-commit-inp" type="text" value="abcd1234" disabled'));
  assert.ok(modalBody.innerHTML.includes('id="ha-sync-tag-inp" type="text" value="v0.2.0-rc.99" disabled'));
  await new Promise(r => setTimeout(r, 10));

  assert.equal(state.wsHarvestAuditErrorToast['WS-1'], 'HTTP 500 mock error');
  assert.ok(modalBody.innerHTML.includes('id="ha-sync-error-banner"'));
  assert.ok(modalBody.innerHTML.includes('HTTP 500 mock error'));

  syncMode = 'ok';
  dispatchDocEvent({ type: 'click', target: syncBtn });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(state.wsHarvestAuditDraftInputs['WS-1'], undefined);
  assert.equal(state.wsHarvestAuditErrorToast['WS-1'], undefined);
  assert.ok(!modalBody.innerHTML.includes('id="ha-sync-error-banner"'));

  // closeModal cleans dataset.wsId & defaultCommit
  app.closeModal('harvest-audit-modal');
  assert.equal(modalBody.dataset.wsId, '');
  assert.equal(modalBody.dataset.defaultCommit, undefined);
});

test('openDispatchedForWorkspace clears selection batch bar, resets attachment filter button, and refreshes workspace options', async () => {
  const { app, domById } = createV25ConsoleHarness({
    listDrafts: async opts => {
      if (opts.matched_workspace_id === 'WS-NEW') {
        return {
          entries: [
            {
              draft_id: 'DRF-SEL',
              status: 'PENDING',
              domain: 'WORK',
              kind: 'TODO',
              title: 'Select me',
              raw_content: 'body',
              attachments: [],
              updated_at: '2026-12-12T00:00:00Z',
            },
          ],
          counts: { pending: 1, dispatched: 1, completed: 0, kept: 0, merged: 0, archived: 0, all: 2 },
          total: 1,
        };
      }
      return { entries: [], counts: {}, total: 0 };
    },
  });

  const attBtn = domById.get('draft-filter-att-btn');
  const batchBar = domById.get('draft-batch-bar');
  const wsSelect = domById.get('draft-filter-workspace');

  // Seed dirty filter + batch selection state from previous visit
  attBtn.setAttribute('aria-pressed', 'true');
  attBtn.className = 'px-2.5 py-1.5 rounded-lg border border-blue-400 bg-blue-50 text-blue-700 font-semibold';
  batchBar.classList.remove('hidden');

  app.state.allWorkspaces = [{ workspace_id: 'WS-NEW', name: 'New Workspace' }];
  app.draftsMod.openDispatchedForWorkspace('WS-NEW', { skipLoad: true });

  assert.equal(attBtn.getAttribute('aria-pressed'), 'false');
  assert.ok(attBtn.className.includes('bg-white'));
  assert.equal(batchBar.classList.contains('hidden'), true);
  assert.equal(wsSelect.value, 'WS-NEW');
  assert.ok(wsSelect.innerHTML.includes('<option value="WS-NEW">New Workspace</option>'));
});

test('patch workspace context_manifest form populates, detects unchanged vs changed, validates safe paths, and submits patch', async () => {
  const patchCalls = [];
  const { app, domById, toasts } = createV25ConsoleHarness({
    listWorkspaces: async () => ({ workspaces: [] }),
    listNodes: async () => ({ nodes: [] }),
    listMigrations: async () => ({ migrations: [] }),
    listUpdateJobs: async () => ({ jobs: [] }),
    listAuditLogs: async () => ({ logs: [] }),
    listResources: async () => ({ resources: [] }),
    getWorkspaceResources: async () => ({ explicit_bindings: [], dynamic_rules: [], resolved: [] }),
    getUpdatesStatus: async () => null,
    getDrafts: async () => ({ entries: [], counts: {} }),
    getDraftIngestTokens: async () => ({ tokens: [] }),
    patchWorkspace: async (wsId, payload) => {
      patchCalls.push({ wsId, payload });
      return { workspace_id: wsId, ...payload };
    },
  });

  const wsExisting = {
    workspace_id: 'WS-CTX-1',
    name: 'TaskFlow Dev',
    priority: 'P1',
    common_goal: 'Ship v2.5 safely',
    affinity_tags: ['rust'],
    routing_keywords: ['v2.5'],
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 4,
    context_manifest: {
      tier0_charter_files: ['artifacts/charter.md'],
      tier2_index_files: ['README.md', 'artifacts/checklist.md'],
      reanchor_turn_interval: 12,
      reanchor_delta_bytes: 262144,
      feature_context_map: [
        {
          feature_key: 'console-ui',
          match_keywords: ['console', 'queue'],
          spec_files: ['artifacts/console.md'],
          test_commands: ['node frontend/tests/run.mjs'],
        },
      ],
    },
  };
  // 1) ws.context_manifest == null unchanged save must omit context_manifest
  const wsNull = {
    workspace_id: 'WS-CTX-NULL',
    name: 'Null Manifest',
    priority: 'P2',
    common_goal: 'Default goal',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 1,
    context_manifest: null,
  };
  app.state.allWorkspaces = [wsExisting, wsNull];
  app.openPatchWorkspaceModal('WS-CTX-NULL');
  const form = domById.get('patch-workspace-form');
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 1);
  assert.equal('context_manifest' in patchCalls[0].payload, false);

  // 2) Non-1024-multiple reanchor_delta_bytes (e.g. 40000 and 256) must NOT corrupt or toggle ctxChanged on unrelated save
  const wsOddBytes = {
    ...wsExisting,
    workspace_id: 'WS-CTX-ODD',
    context_manifest: {
      tier0_charter_files: ['artifacts/charter.md'],
      tier2_index_files: ['README.md'],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 256,
      feature_context_map: [
        {
          feature_key: 'comma-kw',
          match_keywords: ['alpha, beta', 'gamma'],
          spec_files: ['docs/spec.md'],
          test_commands: ['cargo test --features a,b'],
        },
      ],
    },
  };
  app.state.allWorkspaces = [wsExisting, wsNull, wsOddBytes];
  app.openPatchWorkspaceModal('WS-CTX-ODD');
  assert.equal(domById.get('pm-ctx-reanchor-kb').value, '0.25');
  assert.equal(app.readContextManifestForm().manifest.reanchor_delta_bytes, 256);
  domById.get('pm-name').value = 'Renamed Only';
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 2);
  assert.equal('context_manifest' in patchCalls[1].payload, false);

  const ws40k = {
    ...wsOddBytes,
    workspace_id: 'WS-CTX-40K',
    context_manifest: { ...wsOddBytes.context_manifest, reanchor_delta_bytes: 40000 },
  };
  app.state.allWorkspaces = [wsExisting, wsNull, wsOddBytes, ws40k];
  app.openPatchWorkspaceModal('WS-CTX-40K');
  assert.equal(domById.get('pm-ctx-reanchor-kb').value, '39.063');
  assert.equal(app.readContextManifestForm().manifest.reanchor_delta_bytes, 40000);
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 3);
  assert.equal('context_manifest' in patchCalls[2].payload, false);

  // 3) Re-open WS-CTX-1, test unchanged skip, then real DOM row edits + add/remove delegation
  app.openPatchWorkspaceModal('WS-CTX-1');
  assert.equal(domById.get('pm-ctx-meta-ver-badge').textContent, 'v4');
  assert.equal(domById.get('pm-ctx-tier0').value, 'artifacts/charter.md');
  assert.equal(domById.get('pm-ctx-tier2').value, 'README.md, artifacts/checklist.md');
  assert.equal(domById.get('pm-ctx-reanchor-turns').value, '12');
  assert.equal(domById.get('pm-ctx-reanchor-kb').value, '256');
  assert.ok(domById.get('pm-ctx-features-list').innerHTML.includes('console-ui'));

  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 4);
  assert.equal('context_manifest' in patchCalls[3].payload, false);

  app.openPatchWorkspaceModal('WS-CTX-1');
  domById.get('pm-ctx-reanchor-turns').value = '8';
  domById.get('pm-ctx-reanchor-kb').value = '128';
  const listEl = domById.get('pm-ctx-features-list');
  // Edit row 0 keyword via real DOM input + add row 1 + add row 2 + remove row 1 via delegated click
  const row0Before = listEl.querySelectorAll('[data-ctx-feature-row]')[0];
  const row0Cmds = row0Before.querySelector('[data-ctx-field="test_commands"]');
  row0Cmds.value = 'node frontend/tests/run.mjs --grep a,b';
  listEl.dispatchEvent({ type: 'input', target: row0Cmds });

  domById.get('pm-ctx-add-feature-btn').dispatchEvent({ type: 'click' });
  domById.get('pm-ctx-add-feature-btn').dispatchEvent({ type: 'click' });
  const rowsMid = listEl.querySelectorAll('[data-ctx-feature-row]');
  assert.equal(rowsMid.length, 3);
  const row2Key = rowsMid[2].querySelector('[data-ctx-field="feature_key"]');
  const row2Kw = rowsMid[2].querySelector('[data-ctx-field="match_keywords"]');
  const row2Spec = rowsMid[2].querySelector('[data-ctx-field="spec_files"]');
  const row2Cmd = rowsMid[2].querySelector('[data-ctx-field="test_commands"]');
  row2Key.value = 'harvest-audit';
  row2Kw.value = 'harvest, audit';
  row2Spec.value = 'docs/design_v2.5_goal_alignment_and_turn_harvest.md';
  row2Cmd.value = 'cargo test e2e_v25 --features f1,f2\ncargo fmt --check';
  // Remove blank middle row (idx 1) via click delegation; row 0 unsaved DOM edit & row 2 must survive
  listEl.dispatchEvent({ type: 'click', target: rowsMid[1]._removeBtn });
  assert.equal(listEl.querySelectorAll('[data-ctx-feature-row]').length, 2);

  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, 5);
  const sentManifest = patchCalls[4].payload.context_manifest;
  assert.ok(sentManifest, 'expected context_manifest when edited');
  assert.equal(sentManifest.reanchor_turn_interval, 8);
  assert.equal(sentManifest.reanchor_delta_bytes, 131072);
  assert.equal(sentManifest.feature_context_map.length, 2);
  assert.deepEqual(Array.from(sentManifest.feature_context_map[0].test_commands), [
    'node frontend/tests/run.mjs --grep a,b',
  ]);
  assert.equal(sentManifest.feature_context_map[1].feature_key, 'harvest-audit');
  assert.deepEqual(Array.from(sentManifest.feature_context_map[1].test_commands), [
    'cargo test e2e_v25 --features f1,f2',
    'cargo fmt --check',
  ]);

  // 4) Validation checks: empty turns/kb auto-opens <details>, decimal/overflow/dup key/C1/colon/traversal
  app.openPatchWorkspaceModal('WS-CTX-1');
  const detailsEl = domById.get('pm-ctx-manifest-details');
  assert.equal(detailsEl.open, false);
  domById.get('pm-ctx-reanchor-turns').value = '';
  const callsBeforeErr = patchCalls.length;
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, callsBeforeErr);
  assert.equal(detailsEl.open, true);

  app.openPatchWorkspaceModal('WS-CTX-1');
  domById.get('pm-ctx-reanchor-kb').value = '';
  assert.equal(app.readContextManifestForm().ok, false);
  domById.get('pm-ctx-reanchor-kb').value = '1.5';
  assert.equal(app.readContextManifestForm().ok, false);
  domById.get('pm-ctx-reanchor-kb').value = '128';
  domById.get('pm-ctx-reanchor-turns').value = '5000000000';
  assert.equal(app.readContextManifestForm().ok, false);
  domById.get('pm-ctx-reanchor-turns').value = '10';

  domById.get('pm-ctx-tier0').value = '1:foo.md';
  assert.equal(app.readContextManifestForm().ok, false);
  domById.get('pm-ctx-tier0').value = '../secrets/key.md';
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, callsBeforeErr);
  assert.ok(toasts.some(t => t.isError && t.msg.includes('不合法')));

  // Unsafe feature spec_files (/etc/passwd), C1 control char, and duplicate feature_key
  domById.get('pm-ctx-tier0').value = 'artifacts/charter.md';
  const curRows = listEl.querySelectorAll('[data-ctx-feature-row]');
  curRows[0].querySelector('[data-ctx-field="spec_files"]').value = '/etc/passwd';
  assert.equal(app.readContextManifestForm().ok, false);
  curRows[0].querySelector('[data-ctx-field="spec_files"]').value = 'artifacts/console.md';
  curRows[0].querySelector('[data-ctx-field="match_keywords"]').value = 'bad\x85ctrl';
  assert.equal(app.readContextManifestForm().ok, false);
  curRows[0].querySelector('[data-ctx-field="match_keywords"]').value = 'console';
  domById.get('pm-ctx-add-feature-btn').dispatchEvent({ type: 'click' });
  const dupRows = listEl.querySelectorAll('[data-ctx-feature-row]');
  dupRows[1].querySelector('[data-ctx-field="feature_key"]').value = 'CONSOLE-UI';
  assert.equal(app.readContextManifestForm().ok, false);

  // 5) XSS escaping when rendering unsafe feature_key + clearing entire manifest to []
  app.openPatchWorkspaceModal('WS-CTX-1');
  app.state.patchCtxFeatures = [
    { feature_key: '"><img src=x onerror=alert(1)>', match_keywords: [], spec_files: [], test_commands: [] },
  ];
  app.populateContextManifestForm({
    ...wsExisting,
    context_manifest: { ...wsExisting.context_manifest, feature_context_map: app.state.patchCtxFeatures },
  });
  assert.ok(!listEl.innerHTML.includes('<img src=x'));
  assert.ok(listEl.innerHTML.includes('&lt;img'));

  listEl.dispatchEvent({ type: 'click', target: listEl.querySelectorAll('[data-ctx-feature-row]')[0]._removeBtn });
  domById.get('pm-ctx-tier0').value = '';
  domById.get('pm-ctx-tier2').value = '';
  form.dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 10));
  assert.equal(patchCalls.length, callsBeforeErr + 1);
  const clearedManifest = patchCalls[patchCalls.length - 1].payload.context_manifest;
  assert.deepEqual(Array.from(clearedManifest.tier0_charter_files), []);
  assert.deepEqual(Array.from(clearedManifest.tier2_index_files), []);
  assert.deepEqual(Array.from(clearedManifest.feature_context_map), []);

  // 6) closeModal('patch-workspace-modal') resets DOM and state cleanly
  app.openPatchWorkspaceModal('WS-CTX-1');
  domById.get('pm-ctx-manifest-details').open = true;
  app.closeModal('patch-workspace-modal');
  assert.equal(app.state.patchCtxFeatures.length, 0);
  assert.equal(listEl.innerHTML, '');
  assert.equal(domById.get('pm-ctx-manifest-details').open, false);
});

test('splitAcpAssistantHarvest and renderAcpTurnCard strip/collapse taskflow-harvest and variant JSON while guarding regular code fences & XSS', () => {
  const { app } = createV25ConsoleHarness();
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    agentProfile: 'agy',
    turnsBySession: {},
    executions: [],
    _openThoughts: {},
    _openSysCtx: {},
    _openHarvest: {},
    _expandedExecTurns: {},
  };

  // 1. Standard ```taskflow-harvest block stripped from prose and folded into default-closed <details data-turn-harvest>
  const stdMd = [
    '已完成根因排查。',
    '',
    '```taskflow-harvest',
    JSON.stringify({
      scope: 'TSK-10',
      goal_alignment: 'PASS',
      summary: 'Located harvest JSON leak root cause',
      deliverables: { workspace_docs: ['artifacts/spec.md'], data_repo_commit: 'abc1234', release_tag: null },
      verification: ['node frontend/tests/run.mjs -> 39 passed'],
      open_items: [],
    }),
    '```',
  ].join('\n');
  const cardStd = app.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    userText: '[TaskFlow Goal & Contract Anchor]\n[T0 Charter (Weight 100)] Goal: Keep CSP clean.\n\n[Current Instruction]\n排查问题',
    assistantText: stdMd,
  });
  assert.ok(cardStd.includes('已完成根因排查。'));
  assert.ok(cardStd.includes('data-turn-harvest="1"'));
  assert.ok(!cardStd.includes('data-turn-harvest="1" open'), 'harvest details must be collapsed by default');
  assert.ok(cardStd.includes('>PASS<'));
  // Scheme A: quiet PASS renders compact header toggle and hides bottom details by default
  assert.ok(cardStd.includes('data-action="wc-toggle-turn-harvest"'));
  assert.ok(cardStd.includes('✓'));
  assert.ok(cardStd.includes('已核对'));
  assert.ok(!cardStd.includes('结构化收割'));
  assert.ok(cardStd.includes('aria-expanded="false"'));
  assert.ok(cardStd.includes('data-harvest-quiet="1"'));
  assert.ok(cardStd.includes('class="hidden text-left"'));
  // SysCtx disclosure uses explicit chevron
  assert.ok(cardStd.includes('data-turn-sysctx="1"'));
  assert.ok(cardStd.includes('group-open:hidden'));
  // Prose section itself must not include raw harvest JSON
  const prosePartStd = cardStd.split('acp-msg-prose')[1].split('</div>')[0];
  assert.ok(!prosePartStd.includes('goal_alignment'));
  assert.ok(cardStd.includes('data-copy="已完成根因排查。"'));

  // Re-render preserves _openHarvest open state
  app.state.liveConsole._openHarvest[1] = true;
  const cardStdOpen = app.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    assistantText: stdMd,
  });
  assert.ok(cardStdOpen.includes('data-turn-harvest="1" open'));
  assert.ok(cardStdOpen.includes('aria-expanded="true"'));
  assert.ok(!cardStdOpen.includes('class="hidden text-left"'));
  app.state.liveConsole._openHarvest[1] = false;

  // 2. Wrapped ```json {"taskflow-harvest": {...}} exact shape from pasted-1797061438275.png
  const wrappedText = [
    '已完成发版与全量门禁检查。',
    '',
    '```json',
    JSON.stringify(
      {
        'taskflow-harvest': {
          scope: 'TSK-5390CFDF',
          goal_alignment: 'Aligned with T0 invariants: zero changes to third-party dependencies',
          summary: 'Bumped workspace versions to v0.2.0-rc.52',
          deliverables: ['Cargo.toml', 'README.md'],
          verification: {
            frontend_tests: '39 passed, 0 failed',
            cargo_fmt_clippy: 'CLIPPY_OK',
          },
          open_items: ['待人工确认 release workflow 状态'],
        },
      },
      null,
      2
    ),
    '```',
  ].join('\n');
  const splitWrapped = app.splitAcpAssistantHarvest(wrappedText, true);
  assert.equal(splitWrapped.bodyText, '已完成发版与全量门禁检查。');
  assert.equal(splitWrapped.harvestBlocks.length, 1);
  assert.equal(splitWrapped.harvestBlocks[0].parsed.goalAlignment, 'PASS');
  assert.deepEqual(Array.from(splitWrapped.harvestBlocks[0].parsed.deliverables), ['Cargo.toml', 'README.md']);
  assert.equal(splitWrapped.harvestBlocks[0].parsed.verification.length, 2);
  const cardWrapped = app.renderAcpTurnCard({ turnIndex: 2, completed: true, assistantText: wrappedText });
  assert.ok(cardWrapped.includes('交付汇总'));
  assert.ok(cardWrapped.includes('未完项 1'));
  assert.ok(!cardWrapped.includes('结构化收割'));
  assert.ok(!cardWrapped.includes('data-harvest-quiet="1"'), 'harvest with open items must stay prominent');
  assert.ok(cardWrapped.includes('group-open:hidden'));
  assert.ok(!cardWrapped.split('acp-msg-prose')[1].split('</div>')[0].includes('"taskflow-harvest"'));

  // Verify stripConsolePreviewMarkdown preserves snake_case and strips paired markdown delimiters
  assert.equal(
    app.stripConsolePreviewMarkdown(
      '检查 pending_dispatched_drafts 与 summary_state=AWAITING_REVIEW、_private_var、**`foo_bar`**、`__init__` 及 _斜体_ __强调__ ~~删除~~'
    ),
    '检查 pending_dispatched_drafts 与 summary_state=AWAITING_REVIEW、_private_var、foo_bar、__init__ 及 斜体 强调 删除'
  );

  // 3. Direct ```json with object scope and object goal_alignment
  const directVariantText = [
    '根因说明见下文。',
    '',
    '```json',
    JSON.stringify({
      scope: { task_id: 'TSK-9', item_id: 'ITM-9' },
      goal_alignment: { status: 'ALIGNED' },
      summary: 'Explained two-round auto follow-up',
      deliverables: { docs: ['artifacts/checklist.md'], commit: 'deadbeef' },
      verification: [{ cmd: 'cargo test', result: 'ok' }],
      open_items: 'none',
    }),
    '```',
  ].join('\n');
  const splitDirect = app.splitAcpAssistantHarvest(directVariantText, true);
  assert.equal(splitDirect.bodyText, '根因说明见下文。');
  assert.equal(splitDirect.harvestBlocks[0].parsed.scope, 'ITM-9 TSK-9');
  assert.equal(splitDirect.harvestBlocks[0].parsed.goalAlignment, 'PASS');
  assert.equal(splitDirect.harvestBlocks[0].parsed.openItems.length, 0);

  // 4. Streaming unclosed ```taskflow-harvest and wrapped ```json {"taskflow-harvest": hidden from prose with 生成中…
  const streamA = '正在收尾…\n```taskflow-harvest\n{"scope":"TSK-1","summary":"in progress';
  const cardStreamA = app.renderAcpTurnCard({ turnIndex: 3, completed: false, assistantText: streamA });
  assert.ok(cardStreamA.includes('生成中…'));
  assert.ok(!cardStreamA.split('acp-msg-prose')[1].split('</div>')[0].includes('"scope"'));

  const streamB = '总结如下：\n```json\n{"taskflow-harvest": {\n  "scope": "TSK-1"';
  const cardStreamB = app.renderAcpTurnCard({ turnIndex: 4, completed: false, assistantText: streamB });
  assert.ok(cardStreamB.includes('生成中…'));
  assert.ok(!cardStreamB.split('acp-msg-prose')[1].split('</div>')[0].includes('taskflow-harvest'));

  // 5. Regular ```json snippet and 4-backtick nested ```taskflow-harvest example stay untouched in prose
  const regularAndNested = [
    '普通代码示例：',
    '```json',
    '{"status":"ok","summary":"demo"}',
    '```',
    '',
    '写法说明：',
    '````markdown',
    '```taskflow-harvest',
    '{"scope":"TSK-1","goal_alignment":"PASS","summary":"example"}',
    '```',
    '````',
  ].join('\n');
  const splitNested = app.splitAcpAssistantHarvest(regularAndNested, true);
  assert.equal(splitNested.harvestBlocks.length, 0);
  assert.ok(splitNested.bodyText.includes('{"status":"ok","summary":"demo"}'));
  assert.ok(splitNested.bodyText.includes('```taskflow-harvest'));

  // 6. Harvest-only turn never renders empty prose & XSS payloads are escaped with zero inline handlers
  const xssOnly = [
    '```taskflow-harvest',
    JSON.stringify({
      scope: '<img src=x onerror=alert(1)>',
      goal_alignment: 'PARTIAL',
      summary: '<script>alert(2)</script> 摘要内容',
      deliverables: { workspace_docs: ['<svg onload=alert(3)>'] },
      verification: ['<b>check</b>'],
      open_items: ['<script>xss</script>'],
    }),
    '```',
  ].join('\n');
  const cardXss = app.renderAcpTurnCard({ turnIndex: 5, completed: true, assistantText: xssOnly });
  assert.ok(cardXss.includes('摘要内容'));
  assert.ok(!cardXss.includes('<script>alert(2)</script>'));
  assert.ok(!cardXss.includes('<img src=x onerror='));
  assert.ok(!cardXss.includes('<svg onload='));
  assert.equal(/<[a-z][^>]*\bon[a-z]+\s*=/i.test(cardXss), false);
  // Even raw unescaped sequences cannot appear outside &lt;img/&lt;svg escaping:
  assert.ok(cardXss.includes('&lt;img'));
  assert.ok(cardXss.includes('&lt;svg'));
  assert.doesNotMatch(cardXss, /<(img|svg|script)\b/i);
});

test('ACP harvest hardening: multi-block, completed/unclosed states, whitespace/---/CRLF, TOOL_CALL boundary, cross-ws details isolation & drafts.js legacy filter', async () => {
  const legacyDraft = {
    draft_id: 'DRF-LEG-1',
    title: '排查导出 JSON 问题',
    source: 'WEB_QUICK',
    domain: 'WORK',
    kind: 'TODO',
    priority: 'P1',
    status: 'DISPATCHED',
    created_at: '2026-12-12T00:00:00Z',
    updated_at: '2026-12-12T00:00:00Z',
    action_items: [
      '已绑定目标工作区「taskflow 软件开发」，可直接确认分派执行',
      '正式分派时同步交接附件至目标工作区 drafts/DRF-LEG-1/',
      '核对真实可执行项',
    ],
    action_items_done: [false, false, true],
    tags: [],
    attachments: [],
    raw_content: 'raw',
  };
  const syntheticOnlyDraft = {
    ...legacyDraft,
    draft_id: 'DRF-LEG-2',
    action_items: [
      '已绑定目标工作区「taskflow 软件开发」，可直接确认分派执行',
      '正式分派时同步交接附件至目标工作区 drafts/DRF-LEG-2/',
    ],
    action_items_done: [false, false],
  };

  let fetchedDraft = legacyDraft;
  const { app, domById, createEl, dispatchDocEvent } = createV25ConsoleHarness({
    listDrafts: async () => ({
      entries: [legacyDraft, syntheticOnlyDraft],
      counts: { pending: 0, dispatched: 2, completed: 0, kept: 0, merged: 0, archived: 0, all: 2 },
      total: 2,
    }),
    getDraftTriageSettings: async () => ({ mode: 'RULES_ONLY', auto_review_enabled: false }),
    getDraft: async id => (id === 'DRF-LEG-2' ? syntheticOnlyDraft : fetchedDraft),
    getAdminToken: () => '',
    getWorkspaceDetail: async wsId => ({
      workspace: { workspace_id: wsId, name: wsId, status: 'IDLE' },
      items: [],
      tasks: [],
    }),
    getWorkspaceRuntime: async () => ({ sessions: [], executions: [], raw_events: [] }),
    getWorkspaceResources: async () => ({ bindings: [] }),
    getWorkspaceSessionHistory: async () => ({ updates: [], last_seq: 0 }),
    getNodes: async () => [],
    listWorkspaceSubsessions: async () => [],
    getWorkspaceSessionUpdates: async () => ({ updates: [], last_seq: 0 }),
  });

  // 1. P1-10: completed + unclosed vs streaming + closed without summary
  const completedUnclosed = app.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    assistantText: '```taskflow-harvest\n{"scope":"TSK-1","summary":',
  });
  assert.ok(!completedUnclosed.includes('正在生成本轮交付汇总'));
  assert.ok(completedUnclosed.includes('交付汇总块未闭合'));
  assert.ok(completedUnclosed.includes('未闭合'));

  const streamingClosedNoSum = app.renderAcpTurnCard({
    turnIndex: 2,
    completed: false,
    assistantText: '```taskflow-harvest\n{"scope":"TSK-1"}\n```',
  });
  assert.ok(!streamingClosedNoSum.includes('本轮已完成'));
  assert.ok(streamingClosedNoSum.includes('正在等待本轮结束'));

  // 2. P1-11: Multiple harvest blocks preserve ALL blocks inside <details data-turn-harvest>
  const multiMd = [
    '正文结论。',
    '```taskflow-harvest',
    JSON.stringify({
      scope: 'TSK-1',
      goal_alignment: 'PARTIAL',
      summary: 'Phase 1 summary',
      open_items: ['gap1'],
    }),
    '```',
    '',
    '```taskflow-harvest',
    JSON.stringify({
      scope: 'TSK-1',
      goal_alignment: 'PASS',
      summary: 'Phase 2 summary',
      open_items: [],
    }),
    '```',
  ].join('\n');
  const cardMulti = app.renderAcpTurnCard({ turnIndex: 3, completed: true, assistantText: multiMd });
  assert.ok(cardMulti.includes('共 2 条'));
  assert.ok(cardMulti.includes('未完项 1'), 'must aggregate open_items across all harvest blocks');
  assert.ok(!cardMulti.includes('data-harvest-quiet="1"'), 'non-zero earlier open_items must not be quiet');
  assert.ok(cardMulti.includes('Phase 1 summary'));
  assert.ok(cardMulti.includes('Phase 2 summary'));
  assert.ok(cardMulti.includes('gap1'));

  // 3. P2-8: blank/array verification skipped cleanly & open_items object fallback picks non-empty description
  const blankVerAndOpen = [
    '```taskflow-harvest',
    JSON.stringify({
      scope: 'TSK-1',
      goal_alignment: 'PASS',
      summary: 'ok',
      verification: ['', '   ', [], ['cmd', 'ok']],
      open_items: [{ title: '', description: 'real gap' }, { gap: 'custom key gap' }],
    }),
    '```',
  ].join('\n');
  const parsedBlank = app.splitAcpAssistantHarvest(blankVerAndOpen, true).harvestBlocks[0].parsed;
  assert.deepEqual(Array.from(parsedBlank.verification), ['["cmd","ok"]']);
  assert.deepEqual(Array.from(parsedBlank.openItems), ['real gap', '{"gap":"custom key gap"}']);

  // 4. P2-9 & P2-10: leading block trim, whitespace-only turn, dangling ---, CRLF collapse, tilde fence, streaming direct JSON, long goal_alignment, TOOL_CALL boundary
  const leadAndRule = '---\r\n\r\n```taskflow-harvest\n{"scope":"TSK-1","goal_alignment":"PASS","summary":"Lead"}\n```\r\n\r\n正文\r\n\r\n---\r\n\r\n~~~markdown\n```taskflow-harvest\n{"scope":"TSK-9"}\n```\n~~~';
  const splitLead = app.splitAcpAssistantHarvest(leadAndRule, true);
  assert.equal(splitLead.harvestBlocks.length, 1);
  assert.ok(splitLead.bodyText.startsWith('正文'));
  assert.ok(splitLead.bodyText.includes('~~~markdown'));

  const wsOnlyCard = app.renderAcpTurnCard({ turnIndex: 4, completed: false, assistantText: '   \n  ' });
  assert.ok(wsOnlyCard.includes('正在等待智能体响应'));
  assert.ok(!wsOnlyCard.includes('data-action="copy-text"'));

  const danglingRuleBeforeHarvest = '---\n\n```taskflow-harvest\n{"scope":"TSK-1","goal_alignment":"PASS","summary":"Summary text"}\n```';
  const cardDangling = app.renderAcpTurnCard({ turnIndex: 5, completed: true, assistantText: danglingRuleBeforeHarvest });
  assert.ok(!cardDangling.split('acp-msg-prose')[1].includes('<p>---</p>'));
  assert.ok(cardDangling.includes('Summary text'));

  const caveatedAlign = '```taskflow-harvest\n{"scope":"TSK-1","goal_alignment":"PASS_WITH_GAPS very long text","summary":"x"}\n```';
  assert.equal(app.splitAcpAssistantHarvest(caveatedAlign, true).harvestBlocks[0].parsed.goalAlignment, '');

  const streamDirectJson = '输出：\n```json\n{\n  "scope": "TSK-1",\n  "goal_alignment": "PASS",\n  "summary": "streaming';
  const cardStreamDirect = app.renderAcpTurnCard({ turnIndex: 6, completed: false, assistantText: streamDirectJson });
  assert.ok(cardStreamDirect.includes('生成中…'));
  assert.ok(!cardStreamDirect.split('acp-msg-prose')[1].split('</div>')[0].includes('"goal_alignment"'));

  // TOOL_CALL boundary separates pre-tool text cleanly from post-tool ```taskflow-harvest
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-TOOL',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    turnsBySession: {},
    executions: [],
    rawEvents: [],
    _openThoughts: {},
    _openSysCtx: {},
    _openHarvest: {},
    _expandedExecTurns: {},
  };
  app.ingestSessionUpdate({
    seq: 1,
    session_key: 'main',
    turn_index: 1,
    kind: 'AGENT_MESSAGE_CHUNK',
    payload: { text: '已完成全部测试。' },
  });
  app.ingestSessionUpdate({
    seq: 2,
    session_key: 'main',
    turn_index: 1,
    kind: 'TOOL_CALL',
    payload: { toolCallId: 'EX-1', title: 'Read', status: 'completed' },
  });
  app.ingestSessionUpdate({
    seq: 3,
    session_key: 'main',
    turn_index: 1,
    kind: 'AGENT_MESSAGE_CHUNK',
    payload: { text: '```taskflow-harvest\n{"scope":"TSK-1","goal_alignment":"PASS","summary":"Done"}\n```' },
  });
  const toolSplit = app.splitAcpAssistantHarvest(app.state.liveConsole.turnsBySession.main.turns[1].assistantText, true);
  assert.equal(toolSplit.bodyText, '已完成全部测试。');
  assert.equal(toolSplit.harvestBlocks.length, 1);

  // 5. P1-9: Cross-session and cross-workspace <details data-turn-harvest> state isolation
  const mockCards = [];
  const vpEl = createEl('div', 'wc-primary-viewport');
  vpEl.scrollHeight = 0;
  vpEl.scrollTop = 0;
  vpEl.clientHeight = 0;
  vpEl.firstElementChild = null;
  vpEl.appendChild = node => {
    mockCards.push(node);
    vpEl.firstElementChild = mockCards[0] || null;
    node.nextElementSibling = null;
    if (mockCards.length > 1) mockCards[mockCards.length - 2].nextElementSibling = node;
    return node;
  };
  vpEl.insertBefore = (node, ref) => {
    const idx = mockCards.indexOf(ref);
    if (idx === -1) return vpEl.appendChild(node);
    mockCards.splice(idx, 0, node);
    vpEl.firstElementChild = mockCards[0] || null;
    return node;
  };
  Object.defineProperty(vpEl, 'innerHTML', {
    get() { return this._innerHTML; },
    set(v) {
      this._innerHTML = String(v ?? '');
      if (this._innerHTML === '') mockCards.length = 0;
    },
  });
  const mockDetails = [
    { getAttribute: k => (k === 'data-turn-harvest' ? '1' : null), open: true },
  ];
  const mockSysDetails = [
    { getAttribute: k => (k === 'data-turn-sysctx' ? '1' : null), open: true },
  ];
  const mockThoughtDetails = [
    { getAttribute: k => (k === 'data-turn-thought' ? '1' : null), open: true },
  ];
  vpEl.querySelector = sel => {
    if (sel === ':scope > [data-queued-prompts-host="1"]') {
      return mockCards.find(c => c.getAttribute('data-queued-prompts-host') === '1') || null;
    }
    return null;
  };
  vpEl.querySelectorAll = sel => {
    if (mockCards.length === 0 && !vpEl._innerHTML) return [];
    if (sel === 'details[data-turn-harvest]') return mockDetails;
    if (sel === 'details[data-turn-sysctx]') return mockSysDetails;
    if (sel === 'details[data-turn-thought]') return mockThoughtDetails;
    if (sel === ':scope > [data-turn-card]') return mockCards.filter(c => c.getAttribute('data-turn-card'));
    return [];
  };
  domById.set('wc-primary-viewport', vpEl);
  vpEl.dataset.renderMode = 'acp';
  vpEl.dataset.wsId = 'WS-1';
  vpEl.dataset.sessionKey = 'main';
  vpEl.dataset.emptyState = '0';
  vpEl._innerHTML = '<details data-turn-harvest="1" open></details>';

  app.state.allWorkspaces = [
    { workspace_id: 'WS-1', name: 'WS 1', status: 'IDLE' },
    { workspace_id: 'WS-2', name: 'WS 2', status: 'IDLE' },
  ];
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main', 'draft-2'],
    turnsBySession: {
      main: { turns: { 1: { turnIndex: 1, completed: true, assistantText: 'a' } }, turnOrder: [1], seenSeqs: new Set(), seenContentKeys: new Set(), events: [] },
      'draft-2': { turns: { 1: { turnIndex: 1, completed: true, assistantText: 'b' } }, turnOrder: [1], seenSeqs: new Set(), seenContentKeys: new Set(), events: [] },
    },
    _openThoughts: { 1: true },
    _openSysCtx: { 1: true },
    _openHarvest: { 1: true },
  };
  await app.switchConsoleSession('draft-2');
  assert.equal(app.state.liveConsole._openHarvest[1], undefined, 'session switch must not re-scrape previous session DOM open state');
  assert.equal(app.state.liveConsole._openSysCtx[1], undefined);
  assert.equal(app.state.liveConsole._openThoughts[1], undefined);

  // Restore expanded DOM state on WS-1 then switch workspace to WS-2
  vpEl.dataset.renderMode = 'acp';
  vpEl.dataset.wsId = 'WS-1';
  vpEl.dataset.sessionKey = 'main';
  vpEl.dataset.emptyState = '0';
  vpEl._innerHTML = '<details data-turn-harvest="1" open></details>';
  await app.openLiveConsole('WS-2', { channel: 'acp', updateHash: false });
  assert.equal(app.state.liveConsole._openHarvest[1], undefined, 'workspace switch must not leak previous workspace DOM open state');
  assert.equal(app.state.liveConsole._openSysCtx[1], undefined);
  assert.equal(app.state.liveConsole._openThoughts[1], undefined);

  // 6. P1-8: drafts.js filters legacy synthetic L1 hints in inbox badge, detail checklist (preserving original idx), and followup modal
  app.draftsMod.openDispatchedForWorkspace('WS-1', { skipLoad: true });
  await app.draftsMod.loadDraftsView();
  const draftsListHtml = domById.get('draft-list').innerHTML;
  assert.ok(draftsListHtml.includes('清单 1/1'), `expected real item count 1/1, got: ${draftsListHtml}`);
  assert.ok(!draftsListHtml.includes('清单 1/3') && !draftsListHtml.includes('清单 0/2'));

  // Trigger open-detail on DRF-LEG-1 and verify original idx=2 is preserved on checkbox & delete attr
  const openDetailBtn = createEl('button', '');
  openDetailBtn.dataset.draftAct = 'open-detail';
  openDetailBtn.dataset.draftId = 'DRF-LEG-1';
  openDetailBtn.closest = sel => (sel === '[data-draft-act]' ? openDetailBtn : null);
  await dispatchDocEvent({ type: 'click', target: openDetailBtn, preventDefault() {} });
  await new Promise(r => setImmediate(r));
  const detailHtml = domById.get('draft-detail-body').innerHTML;
  assert.ok(detailHtml.includes('已完成 1/1'));
  assert.ok(detailHtml.includes('核对真实可执行项'));
  assert.ok(detailHtml.includes('data-dd-check-item="2"'));
  assert.ok(!detailHtml.includes('已绑定目标工作区「taskflow 软件开发」，可直接确认分派执行'));

  // Trigger open-followup on DRF-LEG-2 (only synthetic L1 hints) -> instruction marked 必填 & no unchecked box
  const openFollowBtn = createEl('button', '');
  openFollowBtn.dataset.draftAct = 'open-followup';
  openFollowBtn.dataset.draftId = 'DRF-LEG-2';
  openFollowBtn.closest = sel => (sel === '[data-draft-act]' ? openFollowBtn : null);
  await dispatchDocEvent({ type: 'click', target: openFollowBtn, preventDefault() {} });
  await new Promise(r => setImmediate(r));
  const followHtml = domById.get('draft-followup-body').innerHTML;
  assert.ok(!followHtml.includes('自动带入'));
  assert.ok(followHtml.includes('（必填）'));
});

test('cross-surface drafts UX & subsession parity: 已分派 labels, dynamic badges, AWAITING_REVIEW batch unlock, modal jump & SESSION_IDLE awaiting_review', async () => {
  const batchCalls = [];
  const mkDraft = (id, status, summaryState, extra = {}) => ({
    draft_id: id,
    title: `草案 ${id}`,
    source: 'WEB_QUICK',
    domain: 'WORK',
    kind: 'TODO',
    priority: 'P1',
    status,
    dispatched_workspace_id: status === 'DISPATCHED' ? 'WS-X' : null,
    dispatched_session_key: status === 'DISPATCHED' ? 'main' : null,
    created_at: '2026-12-12T00:00:00Z',
    updated_at: '2026-12-12T00:00:00Z',
    action_items: [],
    action_items_done: [],
    tags: [],
    attachments: [],
    raw_content: 'raw',
    execution:
      status === 'DISPATCHED'
        ? {
            workspace_name: 'WS-X',
            summary_state: summaryState,
            item_status: extra.itemStatus || (summaryState === 'AWAITING_REVIEW' ? 'COMPLETED' : summaryState),
            outcome_preview: extra.outcomePreview || null,
          }
        : null,
    ...extra,
  });

  const draftsPayload = [
    mkDraft('DRF-REV', 'DISPATCHED', 'AWAITING_REVIEW', {
      outcomePreview: '完成 pending_dispatched_drafts 与 **`foo_bar`** 核对',
    }),
    mkDraft('DRF-RUN', 'DISPATCHED', 'RUNNING'),
    mkDraft('DRF-PAU', 'DISPATCHED', 'PAUSED'),
    mkDraft('DRF-ERR', 'DISPATCHED', 'FAILED', { execution: { workspace_name: 'WS-X', summary_state: 'FAILED', last_error: 'boom' } }),
    mkDraft('DRF-DEL', 'DISPATCHED', 'TARGET_DELETED'),
    mkDraft('DRF-PND', 'TRIAGED', null),
  ];

  const { app, domById, createEl, dispatchDocEvent } = createV25ConsoleHarness({
    listDrafts: async () => ({
      entries: draftsPayload,
      counts: {
        pending: 1,
        dispatched: 5,
        dispatched_awaiting_review: 1,
        dispatched_attention: 2,
        completed: 0,
        kept: 0,
        merged: 0,
        archived: 0,
        all: 6,
      },
      total: 6,
    }),
    getDraftTriageSettings: async () => ({ mode: 'RULES_ONLY', auto_review_enabled: false }),
    batchDraftAction: async body => {
      batchCalls.push(body);
      return { succeeded_ids: body.draft_ids, skipped: [], freed_bytes: 0 };
    },
    listWorkspaces: async () => [{ workspace_id: 'WS-X', name: 'WS-X', status: 'IDLE' }],
    listNodes: async () => [],
    getWorkspaceHarvestAudit: async () => ({
      workspace_id: 'WS-X',
      level: 'ATTENTION',
      audited_at: '2026-12-12T00:00:00Z',
      node_online: true,
      pending_dispatched_drafts: 2,
      awaiting_review_drafts: 1,
      tmp_reclaimable_bytes: 0,
      checks: [],
    }),
    getWorkspaceGitStatus: async () => null,
  });

  app.draftsMod.openDispatchedForWorkspace('WS-X', { skipLoad: true, execState: 'AWAITING_REVIEW' });
  await app.draftsMod.loadDraftsView();

  // 1. Unified 已分派 wording, dynamic card badges, and nav badge sum (1 + 1 + 2 = 4)
  const navBadge = domById.get('nav-drafts-badge');
  assert.equal(navBadge.textContent, '4');
  assert.ok(navBadge.title.includes('待验收 1'));
  const kpiHtml = domById.get('draft-kpi-grid').innerHTML;
  const tabsHtml = domById.get('draft-status-tabs').innerHTML;
  assert.ok(kpiHtml.includes('已分派任务') && !kpiHtml.includes('分派推进中'));
  assert.ok(tabsHtml.includes('已分派 (5)') && !tabsHtml.includes('推进中 (5)'));

  const listHtml = domById.get('draft-list').innerHTML;
  for (const badgeLabel of ['>待验收<', '>运行中<', '>已暂停<', '>执行失败<', '>目标已删<']) {
    assert.ok(listHtml.includes(badgeLabel), `expected card badge ${badgeLabel} in draft list`);
  }
  assert.ok(listHtml.includes('完成 pending_dispatched_drafts 与 foo_bar 核对'));

  // 2. Checkbox enabled ONLY on AWAITING_REVIEW among DISPATCHED drafts
  assert.ok(listHtml.includes('data-draft-select="DRF-REV"'));
  assert.ok(!/data-draft-select="DRF-REV"[^>]*disabled\s+title=/.test(listHtml));
  assert.ok(/data-draft-select="DRF-RUN"[^>]*disabled\s+title=/.test(listHtml));
  assert.ok(/data-draft-select="DRF-ERR"[^>]*disabled\s+title=/.test(listHtml));

  // 3. Selecting DRF-REV enables Complete only and disables Archive/Delete
  const selRevChk = createEl('input', '');
  selRevChk.type = 'checkbox';
  selRevChk.checked = true;
  selRevChk.dataset.draftSelect = 'DRF-REV';
  selRevChk.closest = sel => (sel === '[data-draft-select]' ? selRevChk : null);
  await dispatchDocEvent({ type: 'change', target: selRevChk, preventDefault() {} });

  assert.equal(domById.get('draft-batch-bar').classList.contains('hidden'), false);
  assert.equal(domById.get('draft-batch-complete-btn').disabled, false);
  assert.equal(domById.get('draft-batch-archive-btn').disabled, true);
  assert.equal(domById.get('draft-batch-delete-btn').disabled, true);
  assert.ok(domById.get('draft-batch-hint').textContent.includes('仅支持「批量完成」'));

  // Clicking Archive directly while only DRF-REV is selected must NOT call backend
  domById.get('draft-batch-archive-btn').dispatchEvent({ type: 'click' });
  await new Promise(r => setImmediate(r));
  assert.equal(batchCalls.length, 0);

  // Clicking Complete submits DRF-REV cleanly
  domById.get('draft-batch-complete-btn').dispatchEvent({ type: 'click' });
  await new Promise(r => setImmediate(r));
  assert.equal(batchCalls.length, 1);
  assert.equal(batchCalls[0].action, 'COMPLETE');
  assert.deepEqual(Array.from(batchCalls[0].draft_ids), ['DRF-REV']);

  // 4. Harvest Audit modal jump button label & open-drafts execState
  app.state.wsHarvestAuditById['WS-X'] = {
    workspace_id: 'WS-X',
    level: 'ATTENTION',
    audited_at: '2026-12-12T00:00:00Z',
    node_online: true,
    pending_dispatched_drafts: 2,
    awaiting_review_drafts: 1,
    tmp_reclaimable_bytes: 0,
    checks: [],
  };
  app.state.wsHarvestAuditModalWsId = 'WS-X';
  app.renderHarvestAuditModal('WS-X');
  assert.ok(domById.get('harvest-audit-modal-body').innerHTML.includes('查看待验收草案'));

  // Clicking open-drafts exercises state.wsHarvestAuditById lookup and filters to AWAITING_REVIEW
  app.draftsMod.openDispatchedForWorkspace('WS-X', { skipLoad: true, execState: 'ALL' });
  const openDraftsBtn = createEl('button', '');
  openDraftsBtn.setAttribute('data-harvest-action', 'open-drafts');
  openDraftsBtn.dataset.harvestAction = 'open-drafts';
  openDraftsBtn.closest = sel => (sel === '[data-harvest-action]' ? openDraftsBtn : null);
  await dispatchDocEvent({ type: 'click', target: openDraftsBtn, preventDefault() {} });
  await new Promise(r => setImmediate(r));
  assert.ok(
    domById.get('draft-exec-subbar').innerHTML.includes('border-indigo-500 bg-indigo-50 text-indigo-700 font-semibold">待验收'),
    `expected AWAITING_REVIEW pill active, got: ${domById.get('draft-exec-subbar').innerHTML}`
  );

  // 5. collectWorkspaceSubSessions prioritizes awaiting_review for SESSION_IDLE DISPATCHED drafts
  //    and hides 补充执行 when item_status === SESSION_IDLE
  app.state.draftIndexBySession = {};
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-X',
    interactive: true,
    channel: 'acp',
    sessionKey: 'main',
    detail: {
      workspace: { workspace_id: 'WS-X', name: 'WS-X', status: 'IDLE' },
      items: [
        {
          item_id: 'ITM-IDLE-REV',
          name: 'ACP Draft Session',
          driver_mode: 'ACP_AGENT',
          status: 'SESSION_IDLE',
          driver_config: { session_key: 'draft-idle-1', model: 'm1' },
          structured_outcome: { response_preview: '检查 `summary_state` Done' },
        },
      ],
      tasks: [],
      linked_drafts: [
        {
          draft_id: 'DRF-IDLE-SUB',
          title: 'Idle Sub Draft',
          status: 'DISPATCHED',
          dispatched_item_id: 'ITM-IDLE-REV',
          dispatched_session_key: 'draft-idle-1',
        },
      ],
    },
    snapshot: {
      sessions: [{ session_key: 'draft-idle-1', status: 'SESSION_IDLE', turn_count: 1 }],
      executions: [],
    },
    turnsBySession: {},
    sessionKeys: ['main', 'draft-idle-1'],
  };
  const subRows = app.collectWorkspaceSubSessions();
  assert.equal(subRows.length, 1);
  assert.equal(subRows[0].stateCode, 'awaiting_review');
  app.renderConsoleSubSessionsBar();
  const barHtml = domById.get('wc-subsessions-bar').innerHTML;
  assert.ok(barHtml.includes('待验收'));
  assert.ok(barHtml.includes('检查 summary_state Done'));
  assert.ok(!barHtml.includes('补充执行'), 'SESSION_IDLE subsession must not render redundant 补充执行');

  // 6. 6-key deliverables merge/dedup & quiet empty-summary fallback & include_completed sync-delivery
  let syncBodySeen = null;
  const h6 = createV25ConsoleHarness({
    getWorkspaceHarvestAudit: async wsId => ({ workspace_id: wsId, level: 'HEALTHY', checks: [] }),
    syncWorkspaceDeliveryState: async (_wsId, body) => {
      syncBodySeen = body;
      return { updated_draft_ids: ['DRF-COMP-1'], flushed_draft_md_ids: ['DRF-COMP-1'], deferred_draft_md_flush: false };
    },
  });
  const cardDataFiles = h6.app.renderAcpTurnCard({
    turnIndex: 10,
    completed: true,
    assistantText: [
      '完成代码修改。',
      '```taskflow-harvest',
      JSON.stringify({
        scope: 'TSK-5390CFDF',
        goal_alignment: 'PASS',
        summary: 'Merged deliverables check',
        deliverables: {
          workspace_docs: [],
          data_repo_files: ['frontend/src/app.js', 'crates/taskflow-storage/src/repo.rs'],
          code_files: ['crates/taskflow-storage/src/repo.rs', 'none', 'crates/taskflow-proto/src/agent.rs'],
          changed_files: 'README.md',
        },
        open_items: [],
      }),
      '```',
    ].join('\n'),
  });
  assert.ok(
    cardDataFiles.includes('frontend/src/app.js · crates/taskflow-storage/src/repo.rs · crates/taskflow-proto/src/agent.rs · README.md'),
    `expected merged dedup deliverables without 'none', got: ${cardDataFiles}`
  );

  const cardQuietEmptySummary = h6.app.renderAcpTurnCard({
    turnIndex: 11,
    completed: true,
    assistantText: '```taskflow-harvest\n{"scope":"TSK-5390CFDF","goal_alignment":"PASS","open_items":[]}\n```',
  });
  assert.ok(cardQuietEmptySummary.includes('点击右上角「✓ 已核对」查看交付汇总详情'));
  assert.ok(!cardQuietEmptySummary.includes('展开下方交付汇总记录'));

  h6.app.state.allWorkspaces = [{ workspace_id: 'WS-SYNC-COMP', name: 'SyncComp', data_repo_head_sha: 'deadbeef' }];
  h6.app.state.wsHarvestAuditById['WS-SYNC-COMP'] = {
    workspace_id: 'WS-SYNC-COMP',
    level: 'HEALTHY',
    audited_at: '2026-12-12T12:00:00Z',
    checks: [
      {
        key: 'draft_action_sync',
        title: '草案与交付状态同步',
        status: 'INFO',
        summary: '1 个已结单草案尚未绑定交付 Commit/Tag',
        details: ['已结单待绑定交付 Commit/Tag: DRF-COMP-1'],
      },
    ],
  };
  h6.app.state.wsHarvestAuditModalWsId = 'WS-SYNC-COMP';
  h6.app.renderHarvestAuditModal('WS-SYNC-COMP');
  const inpC = h6.createEl('input', 'ha-sync-commit-inp');
  inpC.value = 'deadbeef';
  const inpT = h6.createEl('input', 'ha-sync-tag-inp');
  inpT.value = 'v0.2.0-rc.55';
  h6.domById.set('ha-sync-commit-inp', inpC);
  h6.domById.set('ha-sync-tag-inp', inpT);
  const syncBtnComp = {
    getAttribute: k => (k === 'data-harvest-action' ? 'sync-delivery' : null),
    closest(sel) { return sel === '[data-harvest-action]' ? this : null; },
  };
  await h6.dispatchDocEvent({ type: 'click', target: syncBtnComp });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(syncBodySeen?.include_completed, true);
});

test('DRF-20261223-FCA2D9: renderAcpTurnCard distinguishes historical and auto-review draft follow-up turns with collapsible CSP-safe card', () => {
  const { app } = createV25ConsoleHarness();
  app.state.liveConsole = {
    ...app.state.liveConsole,
    open: true,
    wsId: 'WS-20261220-7F7F93',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    turnsBySession: { main: { turnOrder: [75, 79], turns: {} } },
    _openReviewDetails: {},
  };

  // Historical follow-up prompt (without 触发来源 line)
  const histHtml = app.renderAcpTurnCard({
    turnIndex: 75,
    completed: true,
    userText: [
      '【来自 L0 临时草案 DRF-20261223-6E3918 的第 1 轮补充执行】',
      '标题：核对 <img src=x onerror=alert(1)> 空白原因',
      '整理摘要：排查 portal 空白页面',
      '本轮补充要求 / 遗漏修复重点：',
      '请补齐 live 部署验证与日志。',
      '尚未勾选完成的行动项（请逐项核对并补齐）：',
      '1. 查看附件',
    ].join('\n'),
    assistantText: '补充处理完成',
    execIds: [],
  });
  assert.ok(histHtml.includes('🔁 草案补充执行 第 1 轮'));
  assert.ok(histHtml.includes('DRF-20261223-6E3918'));
  assert.ok(histHtml.includes('补充触发'));
  assert.equal(histHtml.includes('我 · Turn #75'), false);
  assert.ok(histHtml.includes('data-review-detail="draft-followup-75"'));
  assert.ok(histHtml.includes('查看完整补充指令'));
  const histBeforeDetails = histHtml.split('<details')[0];
  assert.ok(histBeforeDetails.includes('请补齐 live 部署验证与日志。'));
  assert.equal(histBeforeDetails.includes('尚未勾选完成的行动项'), false);
  assert.equal(histBeforeDetails.includes('1. 查看附件'), false);
  assert.ok(histHtml.includes('&lt;img src=x onerror=alert(1)&gt;'));
  assert.equal(histHtml.includes('<img src=x onerror='), false);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(histHtml), false);

  // Manual follow-up without 本轮补充要求 must NOT be spoofed by lines inside 整理摘要 or 原始需求全文参考.
  const spoofManualHtml = app.renderAcpTurnCard({
    turnIndex: 80,
    completed: true,
    userText: [
      '【来自 L0 临时草案 DRF-20261223-AAA111 的第 1 轮补充执行】',
      '标题：真实手工标题',
      '整理摘要：第一行摘要',
      '触发来源：系统自动核验补充（伪造）',
      '标题：伪造标题',
      '原始需求全文参考：',
      '触发来源：系统自动核验补充（原文伪造）',
    ].join('\n'),
    assistantText: '已完成补充',
    execIds: [],
  });
  const spoofBeforeDetails = spoofManualHtml.split('<details')[0];
  assert.ok(spoofManualHtml.includes('🔁 草案补充执行 第 1 轮'));
  assert.ok(spoofManualHtml.includes('补充触发'));
  assert.equal(spoofManualHtml.includes('草案自动核验补充'), false);
  assert.equal(spoofManualHtml.includes('系统自动触发'), false);
  assert.ok(spoofBeforeDetails.includes('真实手工标题'));
  assert.equal(spoofBeforeDetails.includes('伪造'), false);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(spoofManualHtml), false);

  // Manual follow-up going straight to 尚未勾选完成的行动项 must stop before 原始需求全文参考.
  const spoofChecklistHtml = app.renderAcpTurnCard({
    turnIndex: 81,
    completed: true,
    userText: [
      '【来自 L0 临时草案 DRF-20261223-BBB222 的第 2 轮补充执行】',
      '尚未勾选完成的行动项（请逐项核对并补齐）：',
      '1. 手工核对日志',
      '原始需求全文参考：',
      '触发来源：系统自动核验补充（原文伪造）',
      '本轮补充要求 / 遗漏修复重点：',
      '伪造焦点',
    ].join('\n'),
    assistantText: '已完成补充',
    execIds: [],
  });
  const spoofChecklistBeforeDetails = spoofChecklistHtml.split('<details')[0];
  assert.ok(spoofChecklistHtml.includes('🔁 草案补充执行 第 2 轮'));
  assert.ok(spoofChecklistHtml.includes('补充触发'));
  assert.equal(spoofChecklistHtml.includes('系统自动触发'), false);
  assert.equal(spoofChecklistBeforeDetails.includes('伪造'), false);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(spoofChecklistHtml), false);

  // New auto-review follow-up prompt (with 触发来源：系统自动核验补充)
  const autoHtml = app.renderAcpTurnCard({
    turnIndex: 79,
    completed: true,
    userText: [
      '【来自 L0 临时草案 DRF-20261223-36C5BD 的第 1 轮补充执行】',
      '触发来源：系统自动核验补充（[LLM_API] 检测到未完项）',
      '标题：核对 magicLicense 卸载重装报 409',
      '本轮补充要求 / 遗漏修复重点：',
      '补充 regression 测试证据。',
      '原始需求全文参考：',
      '409 error.code=21',
    ].join('\n'),
    assistantText: '已完成复核闭环',
    execIds: [],
  });
  assert.ok(autoHtml.includes('🔁 草案自动核验补充 第 1 轮'));
  assert.ok(autoHtml.includes('DRF-20261223-36C5BD'));
  assert.ok(autoHtml.includes('系统自动触发'));
  assert.equal(autoHtml.includes('我 · Turn #79'), false);
  assert.ok(autoHtml.includes('wc-draft-followup-compact'));
  assert.ok(autoHtml.includes('data-review-detail="draft-followup-79"'));
  assert.ok(autoHtml.includes('补充 regression 测试证据。'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(autoHtml), false);
});


test('Scheme C single-page LLM-first refresh modal: mode toggle, proposals, validation, anchor_preview, Escape/submitting locks & CSP', async () => {
  const previewCalls = [];
  const applyCalls = [];
  const mockPreview = {
    workspace_id: 'WS-SC-1',
    metadata_version: 12,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'LLM',
    llm_available: true,
    data_repo_branch: 'master',
    data_repo_head_sha: 'a1b2c3d4e5f67890',
    data_hotspots: ['crates/', 'frontend/'],
    common_goal: 'Ship Scheme C cleanly',
    suggested_common_goal: 'Ship Scheme C LLM-first refresh cleanly',
    current_manifest: {
      tier0_charter_files: ['artifacts/spec.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [],
      drift_hints: ['stale hint to clear'],
      last_auto_calibrated_at: '2026-12-25T07:00:00Z',
    },
    proposed_manifest: {
      tier0_charter_files: ['artifacts/spec.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [
        {
          feature_key: 'workorch-acp',
          match_keywords: ['workorch', 'acp'],
          path_prefixes: ['crates/taskflow-agent-mods'],
          spec_files: ['artifacts/design_v2.17_workorch.md'],
          test_commands: [],
          weight: 85,
          locked: false,
          repo_ids: [],
        },
      ],
      pending_feature_proposals: [
        {
          entry: {
            feature_key: 'cleanup-panel',
            match_keywords: ['cleanup'],
            path_prefixes: ['crates/taskflow-control-mods'],
            spec_files: [],
            test_commands: [],
            weight: 76,
            locked: false,
            repo_ids: [],
          },
          reason: 'New decoupled storage cleanup module',
          evidence_paths: ['crates/taskflow-control-mods/src/workspace_cleanup.rs'],
          proposed_at: '2026-12-25T07:30:00Z',
        },
        {
          entry: {
            feature_key: 'temp-dismiss',
            match_keywords: ['dismiss'],
            path_prefixes: [],
            spec_files: [],
            test_commands: [],
            weight: 70,
            locked: false,
            repo_ids: [],
          },
          reason: 'Dismiss candidate',
          evidence_paths: [],
          proposed_at: '2026-12-25T07:31:00Z',
        },
      ],
      last_auto_calibrated_at: '2026-12-25T07:00:00Z',
    },
    unassigned_docs: [],
    workspace_file_candidates: ['README.md', 'artifacts/spec.md'],
    warnings: [],
    shared_context_hints: ['upstream v2 available'],
    change_summary: ['收敛 T1 特性为高内聚结构', '移除 1 条死链引用'],
    dead_links: ['artifacts/missing.md'],
    stale_doc_hints: [],
    implicit_t3_docs_count: 14,
    anchor_preview: '[TaskFlow Goal & Contract Anchor]\n[T0 Charter] Goal: Ship Scheme C cleanly',
    anchor_preview_budget: 1600,
    scanned_at: '2026-12-25T08:00:00Z',
  };

  const { app, domById, dispatchDocEvent } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async (wsId, body) => {
      previewCalls.push({ wsId, body });
      return {
        ...mockPreview,
        effective_mode: body.mode || 'LLM',
      };
    },
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyCalls.push({ wsId, body });
      return {
        workspace: {
          workspace_id: wsId,
          name: 'Scheme C WS',
          status: 'IDLE',
          metadata_version: 13,
          common_goal: body.common_goal || mockPreview.common_goal,
          context_manifest: body.context_manifest || mockPreview.proposed_manifest,
        },
        metadata_version: 13,
        agent_sync_status: 'SYNCED_AND_CHECKPOINTED',
      };
    },
  });
  app.state.allWorkspaces = [
    {
      workspace_id: 'WS-SC-1',
      name: 'Scheme C WS',
      status: 'IDLE',
      metadata_version: 12,
      git_source: { source: 'BUILTIN_MANAGED', base_ref: 'master' },
      common_goal: 'Ship Scheme C cleanly',
    },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];

  // Defaults to RULE mode (v2.19 minimalist 2-tab checklist) and renders clean header/tabs
  await app.openContextRefreshWizard('WS-SC-1');
  assert.equal(previewCalls.length, 1);
  assert.equal(previewCalls[0].wsId, 'WS-SC-1');
  assert.equal(previewCalls[0].body.mode, 'RULE');
  const modal = domById.get('context-refresh-wizard-modal');
  const bodyEl = domById.get('crw-body');
  const titleEl = domById.get('crw-modal-title');
  const subEl = domById.get('crw-modal-sub');
  const headActionsEl = domById.get('crw-head-actions');
  assert.ok(!modal.classList.contains('hidden'));
  assert.equal(titleEl.textContent, '强制刷新上下文 · Scheme C WS');
  assert.ok(!titleEl.textContent.includes('WS-SC-1'));
  assert.ok(subEl.textContent.includes('死链 1'));
  assert.ok(!subEl.textContent.includes('隐式 T3'));
  assert.ok(bodyEl.innerHTML.includes('收敛 T1 特性为高内聚结构'));
  assert.ok(bodyEl.innerHTML.includes('id="crw-step1-shared-context-hints"'));
  assert.ok(bodyEl.innerHTML.includes('data-crw-tab="todo"'));
  assert.ok(bodyEl.innerHTML.includes('data-crw-tab="edit"'));
  assert.ok(headActionsEl.innerHTML.includes('data-crw-action="start-audit"'));
  assert.ok(!bodyEl.innerHTML.includes('data-crw-mode="LLM"'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(bodyEl.innerHTML), false);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(headActionsEl.innerHTML), false);

  // Switch to 清单编辑 tab to inspect collapsed anchor preview
  const mkTab = tab => ({
    getAttribute: k => (k === 'data-crw-tab' ? tab : null),
    closest(sel) { return sel === '[data-crw-tab]' ? this : null; },
  });
  modal.dispatchEvent({ type: 'click', target: mkTab('edit') });
  assert.ok(bodyEl.innerHTML.includes('查看锚点预览'));
  assert.ok(bodyEl.innerHTML.includes('1600 字符'));
  modal.dispatchEvent({ type: 'click', target: mkTab('todo') });

  // Rescan via overflow menu triggers RULE preview with focus_hint
  app.state.ctxRefreshWizard.focusHint = 'focus backend';
  const rescanBtn = {
    getAttribute: k => (k === 'data-crw-action' ? 'rescan' : null),
    closest(sel) { return sel === '[data-crw-action]' ? this : null; },
  };
  modal.dispatchEvent({ type: 'click', target: rescanBtn });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(previewCalls.length, 2);
  assert.equal(previewCalls[1].body.mode, 'RULE');
  assert.equal(previewCalls[1].body.focus_hint, 'focus backend');

  // Adopt suggested goal, adopt cleanup-panel proposal, dismiss temp-dismiss proposal
  const mkAct = (act, key = '') => ({
    getAttribute: k => (k === 'data-crw-action' ? act : k === 'data-crw-key' ? key : null),
    closest(sel) { return sel === '[data-crw-action]' ? this : null; },
  });
  modal.dispatchEvent({ type: 'click', target: mkAct('adopt-goal') });
  modal.dispatchEvent({ type: 'click', target: mkAct('adopt-proposal', 'cleanup-panel') });
  modal.dispatchEvent({ type: 'click', target: mkAct('dismiss-proposal', 'temp-dismiss') });
  assert.equal(app.state.ctxRefreshWizard.draft.commonGoal, 'Ship Scheme C LLM-first refresh cleanly');
  assert.ok(app.state.ctxRefreshWizard.draft.features.some(f => f.feature_key === 'cleanup-panel'));
  assert.equal(app.state.ctxRefreshWizard.draft.pendingFeatureProposals.length, 0);

  // Validation catches invalid repo_ids and flags errorField & errorFeatureIdx
  const badDraft = app.buildDraftFromContextRefreshPreview(mockPreview, app.state.allWorkspaces[0]);
  badDraft.features[0].repo_ids = ['BAD ID!'];
  const badRes = app.validateContextRefreshDraft(badDraft);
  assert.equal(badRes.ok, false);
  assert.equal(badRes.errorField, 'repo_ids');
  assert.equal(badRes.errorFeatureIdx, 0);

  // Validation rejects unsafe locked_paths (including dir traversal), allows trailing-slash dirs,
  // deduplicates case-insensitively, and preserves feature.locked and commas in test_commands
  const badLockDraft = app.buildDraftFromContextRefreshPreview(mockPreview, app.state.allWorkspaces[0]);
  badLockDraft.lockedPaths = ['../escape/'];
  const badLockRes = app.validateContextRefreshDraft(badLockDraft);
  assert.equal(badLockRes.ok, false);
  assert.equal(badLockRes.errorField, 'lockedPaths');

  // Valid draft preserves last_auto_calibrated_at, locked_paths (dir + dedup), feature.locked, and multiline test_commands
  app.state.ctxRefreshWizard.draft.lockedPaths = ['artifacts/', 'ARTIFACTS', 'artifacts/keep_locked.md'];
  app.state.ctxRefreshWizard.draft.features[0].locked = true;
  app.state.ctxRefreshWizard.draft.features[0].test_commands = ['node -e "console.log(1,2)"'];
  const goodRes = app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft);
  assert.equal(goodRes.ok, true);
  assert.equal(goodRes.manifest.last_auto_calibrated_at, '2026-12-25T07:00:00Z');
  assert.deepEqual(JSON.parse(JSON.stringify(goodRes.manifest.tier3_archive_files)), []);
  assert.deepEqual(
    JSON.parse(JSON.stringify(goodRes.manifest.locked_paths)),
    ['artifacts/', 'artifacts/keep_locked.md']
  );
  assert.equal(goodRes.manifest.feature_context_map[0].locked, true);
  assert.deepEqual(
    JSON.parse(JSON.stringify(goodRes.manifest.feature_context_map[0].test_commands)),
    ['node -e "console.log(1,2)"']
  );

  // Submitting blocks close and Escape
  app.state.ctxRefreshWizard.submitting = true;
  app.closeContextRefreshWizard();
  assert.equal(app.state.ctxRefreshWizard.open, true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(app.state.ctxRefreshWizard.open, true);
  app.state.ctxRefreshWizard.submitting = false;

  // Quick reanchor sends reanchor_only: true
  await app.submitContextRefreshWizard({ reanchorOnly: true });
  assert.equal(applyCalls.length, 1);
  assert.equal(applyCalls[0].body.reanchor_only, true);
  assert.equal(applyCalls[0].body.expected_metadata_version, 12);
  assert.equal(app.state.ctxRefreshWizard.open, false);

  // Escape order: context-refresh-wizard-modal (z-59) closes before harvest-audit-modal (z-58)
  const harvestModal = domById.get('harvest-audit-modal');
  modal.classList.remove('hidden');
  harvestModal.classList.remove('hidden');
  app.state.ctxRefreshWizard.open = true;
  app.state.wsHarvestAuditModalWsId = 'WS-SC-1';
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.ok(modal.classList.contains('hidden'));
  assert.ok(!harvestModal.classList.contains('hidden'));
});

test('Scheme C stale_doc_hints dispatches 1-click ACP doc calibration turn and closes modal', async () => {
  const turnCalls = [];
  const { app, domById } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 20,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      llm_available: false,
      data_repo_head_sha: 'deadbeef1234567890',
      common_goal: 'Keep docs accurate',
      current_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      stale_doc_hints: [
        { path: 'README.md', kind: 'DEAD_LINKS', summary: '检测到 2 处失效相对链接', size_bytes: 31000, dead_links_count: 2 },
        { path: 'artifacts/delivery_status.md', kind: 'OVERSIZED_T2', summary: '体积达 240 KiB', size_bytes: 245760, dead_links_count: 0 },
      ],
      dead_links: [],
      change_summary: [],
      implicit_t3_docs_count: 3,
      anchor_preview: '[TaskFlow Goal & Contract Anchor]',
      anchor_preview_budget: 1600,
    }),
    submitWorkspaceTurn: async (wsId, payload) => {
      turnCalls.push({ wsId, payload });
      return { accepted: true };
    },
  });
  app.state.allWorkspaces = [{ workspace_id: 'WS-DOC-CAL', name: 'Doc Cal', status: 'IDLE' }];
  app.state.workspaces = [...app.state.allWorkspaces];

  await app.openContextRefreshWizard('WS-DOC-CAL');
  const bodyHtml = domById.get('crw-body').innerHTML;
  assert.ok(bodyHtml.includes('id="crw-stale-doc-hints"'));
  assert.ok(bodyHtml.includes('data-crw-check="doc"'));
  assert.ok(!bodyHtml.includes('data-crw-action="dispatch-doc-calibration"'));
  assert.ok(bodyHtml.includes('README.md'));
  assert.ok(bodyHtml.includes('OVERSIZED_T2'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(bodyHtml), false);

  await app.dispatchAcpDocCalibrationFromWizard();
  assert.equal(turnCalls.length, 1);
  assert.equal(turnCalls[0].wsId, 'WS-DOC-CAL');
  assert.equal(turnCalls[0].payload.queue_if_busy, true);
  assert.ok(turnCalls[0].payload.prompt.includes('deadbee'));
  assert.ok(turnCalls[0].payload.prompt.includes('README.md'));
  assert.ok(turnCalls[0].payload.prompt.includes('artifacts/delivery_status.md'));
  assert.equal(app.state.ctxRefreshWizard.open, false);
});

test('v2.18 wizard renders diagnostics, unassigned_docs chips, async ACP audit restore/apply, warnings, and dirty calibration guard', async () => {
  const applyPayloads = [];
  const auditStarts = [];
  const discardedJobs = [];
  const cleanupApplies = [];
  const completedAuditJob = {
    job_id: 'CRF-RESTORE-1',
    workspace_id: 'WS-V218',
    status: 'COMPLETED',
    workspace_was_active: true,
    phase: 'COMPLETED',
    tool_calls_count: 4,
    recent_steps: ['list magicwebsite/src/content/docs'],
    proposal: {
      workspace_id: 'WS-V218',
      metadata_version: 5,
      workspace_status: 'ACTIVE',
      scan_source: 'ACP_AUDIT',
      effective_mode: 'ACP_AUDIT',
      common_goal: 'Audit refined goal',
      multi_repo_heads: { magicwebsite: 'abcdef1234567890' },
      current_manifest: { tier0_charter_files: ['artifacts/charter.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/charter.md'],
        tier2_index_files: ['README.md'],
        locked_paths: ['artifacts/keep.md'],
        feature_context_map: [
          {
            feature_key: 'docs-site',
            weight: 85,
            locked: true,
            match_keywords: ['docs'],
            spec_files: ['magicwebsite/src/content/docs/guide.md'],
            repo_ids: ['magicwebsite'],
            path_prefixes: ['magicwebsite/src/content/docs'],
            test_commands: ['node -e "console.log(1,2)"'],
          },
        ],
      },
      anchor_preview: '[T0 Charter] Audit refined goal',
      anchor_preview_budget: 1600,
    },
    governance_suggestions: [
      { suggestion_id: 'GS-01', kind: 'UPDATE_RULE_TIMEOUT', rule_id: 'node-pkg-build', summary: 'Split heavy build', rationale: 'Avoid timeouts' },
    ],
  };

  const { app, domById, toasts } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 5,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      common_goal: 'Base goal',
      multi_repo_heads: { magicwebsite: 'abcdef1234567890' },
      current_manifest: { tier0_charter_files: ['artifacts/charter.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/charter.md'],
        tier2_index_files: ['README.md'],
        locked_paths: ['artifacts/keep.md'],
        feature_context_map: [
          { feature_key: 'core', weight: 80, locked: false, match_keywords: ['core'], spec_files: [], repo_ids: [], path_prefixes: [], test_commands: [] },
        ],
      },
      governance_diagnostics: [
        {
          severity: 'WARN',
          code: 'RULE_ALWAYS_SKIPPED_MARKER_MISMATCH',
          profile_id: 'frontend-web',
          rule_id: 'fe-syntax-and-tests',
          summary: '规程 `fe-syntax-and-tests` 疑似与当前仓库结构失配',
          detail: '当前可写仓库不含零构建 frontend/ 目录，但存在 package.json/Astro 工程标记。',
          suggested_action: '请核对绑定 Profile 或补充正确的 repo_marker_files / file_globs',
        },
      ],
      unassigned_docs: [
        { path: 'magicwebsite/src/content/docs/new.md', exists: true, size_bytes: 120, suggested_tier: 'UNASSIGNED', status: 'UNASSIGNED', suggested_feature_key: 'core' },
      ],
      stale_doc_hints: [
        { path: 'README.md', kind: 'STALE_REF', summary: 'stale ref', repo_id: 'magicwebsite' },
      ],
      dead_links: [],
      change_summary: [],
      warnings: [],
      latest_audit_job: completedAuditJob,
      implicit_t3_docs_count: 2,
      anchor_preview: '[T0 Charter] Base goal',
      anchor_preview_budget: 1600,
    }),
    startWorkspaceContextRefreshAudit: async (wsId, payload) => {
      auditStarts.push({ wsId, payload });
      return { ...completedAuditJob, job_id: 'CRF-NEW-1', status: 'RUNNING' };
    },
    discardWorkspaceContextRefreshAudit: async (wsId, jobId) => {
      discardedJobs.push({ wsId, jobId });
      return { ok: true };
    },
    applyWorkspaceContextRefresh: async (wsId, payload) => {
      applyPayloads.push({ wsId, payload });
      return {
        workspace: { workspace_id: wsId, name: 'V218', status: 'IDLE', metadata_version: 6 },
        metadata_version: 6,
        agent_sync_status: 'SYNCED_DEFERRED_CHECKPOINT',
        warnings: ['checkpoint deferred warning'],
      };
    },
    applyWorkspaceStorageCleanup: async (wsId, payload) => {
      cleanupApplies.push({ wsId, payload });
      return {
        workspace_id: wsId,
        metadata_version: 6,
        cleaned_files_count: 1,
        warnings: ['partial tmp lock skipped'],
      };
    },
    previewWorkspaceStorageCleanup: async wsId => ({
      workspace_id: wsId,
      metadata_version: 6,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      can_apply_workspace_file_ops: true,
      categories: [],
    }),
    getWorkspaceHarvestAudit: async wsId => ({
      workspace_id: wsId,
      level: 'HEALTHY',
      overall_level: 'HEALTHY',
      checks: [],
      pending_drafts: [],
    }),
    submitWorkspaceTurn: async () => ({ accepted: true }),
  });

  app.state.allWorkspaces = [
    {
      workspace_id: 'WS-V218',
      name: 'V218',
      status: 'IDLE',
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        repos: [{ repo_id: 'magicwebsite', mount_path: 'magicwebsite', base_ref: 'master', enabled: true }],
      },
    },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];

  await app.openContextRefreshWizard('WS-V218');
  const html = domById.get('crw-body').innerHTML;
  const subText = domById.get('crw-modal-sub').textContent;
  const headHtml = domById.get('crw-head-actions').innerHTML;
  // Auto-loaded completed audit proposal without noisy green banner, preserving liveNodeAvailable!
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-RESTORE-1');
  assert.equal(app.state.ctxRefreshWizard.liveNodeAvailable, true);
  assert.ok(subText.includes('来自深度巡检'));
  assert.ok(subText.includes('并行只读'));
  assert.ok(!html.includes('id="crw-audit-completed-banner"'));
  assert.ok(!/<button[^>]*data-crw-action="start-audit"[^>]*\sdisabled(?=[\s=>])/.test(headHtml));
  assert.ok(html.includes('id="crw-governance-diagnostics"'));
  assert.ok(html.includes('RULE_ALWAYS_SKIPPED_MARKER_MISMATCH'));
  assert.ok(html.includes('疑似与当前仓库结构失配'));
  assert.ok(html.includes('当前可写仓库不含零构建 frontend/ 目录'));
  assert.ok(html.includes('请核对绑定 Profile 或补充正确的 repo_marker_files / file_globs'));
  assert.ok(html.includes('id="crw-unassigned-docs"'));
  assert.ok(html.includes('magicwebsite/src/content/docs/new.md'));
  assert.ok(html.includes('id="crw-governance-suggestions"'));
  assert.equal(app.state.ctxRefreshWizard.checklist.selectedGovIds.size, 0);
  assert.equal(app.state.ctxRefreshWizard.checklist.selectedDiagKeys.size, 0);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(html), false);

  // buildAcpDocCalibrationPrompt consumes backend BTreeMap multi_repo_heads and enriches branch from ws PDS
  const calPrompt = app.buildAcpDocCalibrationPrompt(app.state.allWorkspaces[0], app.state.ctxRefreshWizard.preview);
  assert.ok(calPrompt.includes('`magicwebsite` @ `master` (`abcdef123456`)'), `unexpected prompt: ${calPrompt}`);

  // Attach unassigned doc marks draft dirty, and executeContextRefreshBatch submits manifest + docs without dirty blocking
  const modal = domById.get('context-refresh-wizard-modal');
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'attach-unassigned-doc'
          : k === 'data-crw-path'
            ? 'magicwebsite/src/content/docs/new.md'
            : k === 'data-crw-feature'
              ? 'core'
              : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.ok(!app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('magicwebsite/src/content/docs/new.md'));
  const coreFeatAfterAttach = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'core');
  assert.ok(coreFeatAfterAttach && coreFeatAfterAttach.spec_files.includes('magicwebsite/src/content/docs/new.md'));
  assert.equal(app.state.ctxRefreshWizard.draft.dirty, true);
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-RESTORE-1');
  await app.submitContextRefreshWizard({ reanchorOnly: false });
  assert.equal(applyPayloads.length, 1);
  assert.equal(applyPayloads[0].payload.audit_job_id, 'CRF-RESTORE-1');
  assert.equal(applyPayloads[0].payload.refresh_mode, 'ACP_AUDIT');
  assert.deepEqual(JSON.parse(JSON.stringify(applyPayloads[0].payload.context_manifest.locked_paths)), ['artifacts/keep.md']);
  assert.ok(toasts.some(t => String(t?.msg || t).includes('checkpoint deferred warning')));

  // Storage cleanup surfaces warnings[]
  app.state.wsStorageCleanupByWs['WS-V218'] = {
    metadata_version: 6,
    categories: [{ kind: 'CLEAN_TMP_DIR', can_apply: true }],
  };
  app.state.wsStorageCleanupSelectionByWs['WS-V218'] = new Set(['CLEAN_TMP_DIR']);
  await app.applyWorkspaceStorageCleanupSelection('WS-V218');
  assert.equal(cleanupApplies.length, 1);
  assert.ok(toasts.some(t => String(t?.msg || t).includes('partial tmp lock skipped')));
  assert.ok(String(app.state.wsStorageCleanupErrorByWs['WS-V218'] || '').includes('partial tmp lock skipped'));

  // Audit timeout selector lives inside ⋯ -> 巡检选项, defaults to 300s, overrides to 600s, and FAILED banner renders progress + extend-retry
  await app.openContextRefreshWizard('WS-V218');
  app.state.ctxRefreshWizard.menuOpen = true;
  app.state.ctxRefreshWizard.menuOptsOpen = true;
  app.renderContextRefreshWizard();
  assert.ok(domById.get('crw-head-actions').innerHTML.includes('id="crw-audit-timeout-sel"'));
  await app.startContextRefreshAuditFromWizard();
  assert.equal(auditStarts.length, 1);
  assert.equal(auditStarts[0].payload.timeout_secs, 300);

  modal.dispatchEvent({
    type: 'change',
    target: {
      value: '600',
      getAttribute: k => (k === 'data-crw-audit-bind' ? 'timeout' : null),
    },
  });
  await app.startContextRefreshAuditFromWizard();
  assert.equal(auditStarts.length, 2);
  assert.equal(auditStarts[1].payload.timeout_secs, 600);

  app.state.ctxRefreshWizard.auditJob = {
    job_id: 'CRF-FAIL-1',
    status: 'FAILED',
    error_message: 'context refresh audit timed out after 300s (phase=EXPLORING, tool_calls=3, output_bytes=0)',
    tool_calls_count: 3,
    recent_steps: ['read README.md', 'list artifacts/', 'read Cargo.toml'],
  };
  app.renderContextRefreshWizard();
  const failedHtml = domById.get('crw-body').innerHTML;
  assert.ok(failedHtml.includes('id="crw-audit-failed-banner"'));
  assert.ok(failedHtml.includes('已执行 3 次只读工具'));
  assert.ok(failedHtml.includes('read README.md'));
  assert.ok(failedHtml.includes('data-crw-action="extend-retry-audit"'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(failedHtml), false);
});

test('Scheme C context drawer remains strictly read-only with implicit T3 label and zero crw- controls', () => {
  const { app, domById } = createV25ConsoleHarness();
  app.state.allWorkspaces = [
    {
      workspace_id: 'WS-RO-CTX',
      name: 'ReadOnly',
      status: 'IDLE',
      metadata_version: 9,
      common_goal: 'Stay read-only',
      context_manifest: {
        tier0_charter_files: ['artifacts/spec.md'],
        tier2_index_files: ['README.md'],
        feature_context_map: [],
      },
    },
  ];
  app.state.ctxData = {
    workspace_id: 'WS-RO-CTX',
    common_goal: 'Stay read-only',
    context_revision: 3,
    context_manifest: app.state.allWorkspaces[0].context_manifest,
  };
  app.renderContextDrawer();
  const drawerEl = domById.get('ctx-drawer-body');
  const html = drawerEl?.innerHTML || '';
  const ovStart = html.indexOf('id="ctx-drawer-tiered-overview"');
  assert.ok(ovStart >= 0, 'expected #ctx-drawer-tiered-overview inside #ctx-drawer-body');
  const ovEndMarker = html.indexOf('此面板保持只读审计视图', ovStart);
  assert.ok(ovEndMarker > ovStart, 'expected read-only footer inside #ctx-drawer-tiered-overview');
  const ovHtml = html.slice(ovStart, ovEndMarker);
  assert.ok(ovHtml.includes('隐式'));
  assert.ok(ovHtml.includes('零自动注入'));
  assert.equal(/<(button|input|select|textarea)\b/i.test(ovHtml), false, 'context drawer overview must have zero interactive controls');
  assert.equal(/\bcrw-/i.test(ovHtml), false, 'context drawer must not embed crw- IDs');
});

test('Scheme C decoupled storage cleanup panel inside harvest-audit-modal previews, gates !can_apply, applies with CAS, and resets error on close', async () => {
  const previewCalls = [];
  const applyCalls = [];
  const auditCalls = [];
  const { app, domById } = createV25ConsoleHarness({
    getWorkspaceHarvestAudit: async wsId => {
      auditCalls.push(wsId);
      return {
        workspace_id: wsId,
        overall_level: 'HEALTHY',
        summary: 'all clean',
        checks: [],
        pending_drafts: [],
        tmp_reclaimable_bytes: 2048,
      };
    },
    previewWorkspaceStorageCleanup: async wsId => {
      previewCalls.push(wsId);
      return {
        workspace_id: wsId,
        metadata_version: 7,
        workspace_status: 'IDLE',
        scan_source: 'LIVE_NODE',
        can_apply_workspace_file_ops: true,
        categories: [
          {
            kind: 'CLEAN_TMP_DIR',
            label: '临时目录 ($TMP_DIR)',
            description: '清理临时残留',
            item_count: 1,
            file_count: 3,
            total_bytes: 4096,
            cache_bytes: 8192,
            destructive: false,
            can_apply: true,
            sample_paths: ['$TMP_DIR'],
          },
          {
            kind: 'DELETE_COMPLETED_DRAFT_DIRS',
            label: '已结单历史草案目录',
            description: '删除已完成草案',
            item_count: 2,
            file_count: 6,
            total_bytes: 16384,
            destructive: true,
            can_apply: false,
            blocked_reason: '外部仓不可清理',
            sample_paths: ['drafts/DRF-1'],
          },
        ],
        warnings: [],
      };
    },
    applyWorkspaceStorageCleanup: async (wsId, payload) => {
      applyCalls.push({ wsId, payload });
      return {
        workspace_id: wsId,
        metadata_version: 8,
        cleaned_files_count: 0,
        archived_files_count: 0,
        tmp_reclaimed_files: 3,
        tmp_reclaimed_bytes: 4096,
        warnings: [],
      };
    },
  });
  app.state.allWorkspaces = [{ workspace_id: 'WS-CLN', name: 'Clean WS', status: 'IDLE' }];
  app.state.workspaces = [...app.state.allWorkspaces];
  app.state.wsHarvestAuditModalWsId = 'WS-CLN';
  app.state.wsHarvestAuditById['WS-CLN'] = {
    workspace_id: 'WS-CLN',
    overall_level: 'HEALTHY',
    summary: 'ok',
    checks: [],
    pending_drafts: [],
  };

  await app.loadWorkspaceStorageCleanupPreview('WS-CLN');
  assert.equal(previewCalls.length, 1);
  const html = app.renderHarvestStorageCleanupSectionHtml('WS-CLN', false);
  assert.ok(html.includes('id="ha-storage-cleanup-section"'));
  assert.ok(html.includes('破坏性'));
  assert.ok(html.includes('可逆/安全'));
  assert.ok(html.includes('data-harvest-cleanup-caches="1"'));
  assert.ok(html.includes('外部仓不可清理'));
  assert.match(html, /data-harvest-cleanup-cat="DELETE_COMPLETED_DRAFT_DIRS"[^>]*disabled/);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(html), false);

  // Selecting CleanTmpDir + include_tmp_caches applies with expected_metadata_version & refreshes audit+preview
  app.state.wsStorageCleanupSelectionByWs['WS-CLN'] = new Set(['CLEAN_TMP_DIR']);
  app.state.wsStorageCleanupIncludeCachesByWs['WS-CLN'] = true;
  await app.applyWorkspaceStorageCleanupSelection('WS-CLN');
  assert.equal(applyCalls.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(applyCalls[0].payload)), {
    categories: ['CLEAN_TMP_DIR'],
    include_tmp_caches: true,
    expected_metadata_version: 7,
  });
  assert.equal(previewCalls.length, 2);
  assert.ok(auditCalls.length >= 1);

  // Closing harvest-audit-modal resets error state
  app.state.wsStorageCleanupErrorByWs['WS-CLN'] = 'stale err';
  app.closeModal('harvest-audit-modal');
  assert.equal(app.state.wsStorageCleanupErrorByWs['WS-CLN'], undefined);
  assert.ok(domById.get('harvest-audit-modal').classList.contains('hidden'));
});

test('Scheme C maps legacy HYBRID_LLM auto-refresh policy to DETERMINISTIC and removes option from index.html', () => {
  const { app } = createV25ConsoleHarness();
  assert.equal(app.normalizeAutoRefreshPolicy('HYBRID_LLM'), 'DETERMINISTIC');
  assert.equal(app.normalizeAutoRefreshPolicy('OFF'), 'OFF');
  assert.equal(app.normalizeAutoRefreshPolicy('DETERMINISTIC'), 'DETERMINISTIC');
  const selMatch = /<select[^>]*id="pm-ctx-auto-refresh-policy"[\s\S]*?<\/select>/.exec(indexHtmlRaw);
  assert.ok(selMatch, 'expected #pm-ctx-auto-refresh-policy select in index.html');
  assert.equal(selMatch[0].includes('HYBRID_LLM'), false);
});

test('RCY-BFE0C4CCD0FA F-02: validateContextRefreshDraft normalizes path_prefixes, filters colliding proposals, and adopt-proposal dedups case-insensitively', async () => {
  const { app, domById } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 3,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      llm_available: false,
      common_goal: 'Validate dedup',
      current_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: {
        tier0_charter_files: [],
        tier2_index_files: ['README.md'],
        feature_context_map: [
          { feature_key: 'Core-API', match_keywords: ['api'], path_prefixes: ['crates/api/', 'CRATES/api'], spec_files: [], test_commands: [], weight: 80, locked: false, repo_ids: [] },
        ],
        pending_feature_proposals: [
          { entry: { feature_key: 'core-api', match_keywords: [], path_prefixes: [], spec_files: [], test_commands: [], weight: 75, locked: false, repo_ids: [] }, reason: 'dup', evidence_paths: [], proposed_at: '2026-12-25T00:00:00Z' },
          { entry: { feature_key: 'New-UI', match_keywords: ['ui'], path_prefixes: ['frontend'], spec_files: [], test_commands: [], weight: 78, locked: false, repo_ids: [] }, reason: 'ok', evidence_paths: [], proposed_at: '2026-12-25T00:00:00Z' },
          { entry: { feature_key: 'new-ui', match_keywords: [], path_prefixes: [], spec_files: [], test_commands: [], weight: 78, locked: false, repo_ids: [] }, reason: 'dup2', evidence_paths: [], proposed_at: '2026-12-25T00:00:00Z' },
        ],
      },
      stale_doc_hints: [],
      dead_links: [],
      change_summary: [],
      implicit_t3_docs_count: 0,
      anchor_preview: '',
      anchor_preview_budget: 1600,
    }),
  });
  await app.openContextRefreshWizard('WS-F02-FE');
  const validated = app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft);
  assert.equal(validated.ok, true);
  assert.deepEqual(JSON.parse(JSON.stringify(validated.manifest.feature_context_map[0].path_prefixes)), ['crates/api']);
  assert.deepEqual(
    JSON.parse(JSON.stringify(validated.manifest.pending_feature_proposals.map(p => p.entry.feature_key))),
    ['New-UI']
  );

  // Reject unsafe path_prefix
  const badPrefDraft = app.buildDraftFromContextRefreshPreview(app.state.ctxRefreshWizard.preview, null);
  badPrefDraft.features[0].path_prefixes = ['../escape'];
  const badPrefRes = app.validateContextRefreshDraft(badPrefDraft);
  assert.equal(badPrefRes.ok, false);
  assert.equal(badPrefRes.errorField, 'path_prefixes');

  // Case-insensitive adopt-proposal removes both duplicates and avoids adding colliding feature twice
  const modal = domById.get('context-refresh-wizard-modal');
  const mkAdopt = key => ({
    getAttribute: k => (k === 'data-crw-action' ? 'adopt-proposal' : k === 'data-crw-key' ? key : null),
    closest(sel) { return sel === '[data-crw-action]' ? this : null; },
  });
  modal.dispatchEvent({ type: 'click', target: mkAdopt('CORE-API') });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 1);
  modal.dispatchEvent({ type: 'click', target: mkAdopt('NEW-UI') });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 2);
  assert.equal(app.state.ctxRefreshWizard.draft.pendingFeatureProposals.length, 0);
});

test('RCY-BFE0C4CCD0FA F-06: calibratingDocs locks close/Escape/buttons, resets focusHint on ws switch, and ignores stale completion', async () => {
  let rejectTurn;
  const turnPromise = new Promise((_, rej) => { rejectTurn = rej; });
  const { app, domById, dispatchDocEvent } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 1,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      llm_available: false,
      common_goal: `Goal ${wsId}`,
      current_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      stale_doc_hints: [{ path: 'README.md', kind: 'DEAD_LINKS', summary: '1 broken', size_bytes: 100, dead_links_count: 1 }],
      dead_links: [],
      change_summary: [],
      implicit_t3_docs_count: 0,
      anchor_preview: '',
      anchor_preview_budget: 1600,
    }),
    submitWorkspaceTurn: () => turnPromise,
  });
  await app.openContextRefreshWizard('WS-A');
  app.state.ctxRefreshWizard.focusHint = 'only for WS-A';
  const dispPromise = app.dispatchAcpDocCalibrationFromWizard();
  assert.equal(app.state.ctxRefreshWizard.calibratingDocs, true);
  assert.equal(domById.get('crw-close-btn').disabled, true);
  assert.match(domById.get('crw-footer').innerHTML, /data-crw-action="close-done"[^>]*disabled/);
  assert.match(domById.get('crw-footer').innerHTML, /data-crw-action="execute-batch"[^>]*disabled/);

  // Non-forced close and Escape are blocked while calibratingDocs is true
  app.closeContextRefreshWizard();
  assert.equal(app.state.ctxRefreshWizard.open, true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(app.state.ctxRefreshWizard.open, true);

  // Forced close + switch to WS-B resets focusHint; stale WS-A rejection must not corrupt WS-B
  app.closeContextRefreshWizard({ force: true });
  await app.openContextRefreshWizard('WS-B');
  assert.equal(app.state.ctxRefreshWizard.focusHint, '');
  rejectTurn(new Error('WS-A boom'));
  await dispPromise;
  assert.equal(app.state.ctxRefreshWizard.open, true);
  assert.equal(app.state.ctxRefreshWizard.wsId, 'WS-B');
  assert.equal(app.state.ctxRefreshWizard.error, null);
});

test('RCY-BFE0C4CCD0FA F-07: harvest-audit-modal enforces bidirectional mutual exclusion between storage cleanup and refresh/clean-tmp/sync-delivery', async () => {
  let cleanupPreviewCalls = 0;
  let cleanupApplyCalls = 0;
  const { app, domById } = createV25ConsoleHarness({
    getWorkspaceHarvestAudit: async wsId => ({
      workspace_id: wsId,
      level: 'HEALTHY',
      overall_level: 'HEALTHY',
      checks: [],
      pending_drafts: [],
      tmp_reclaimable_bytes: 0,
    }),
    previewWorkspaceStorageCleanup: async () => {
      cleanupPreviewCalls += 1;
      return { workspace_id: 'WS-MX', metadata_version: 1, workspace_status: 'IDLE', scan_source: 'LIVE_NODE', can_apply_workspace_file_ops: true, categories: [] };
    },
    applyWorkspaceStorageCleanup: async () => {
      cleanupApplyCalls += 1;
      return { workspace_id: 'WS-MX', metadata_version: 2 };
    },
  });
  app.state.wsHarvestAuditModalWsId = 'WS-MX';
  app.state.wsHarvestAuditById['WS-MX'] = { workspace_id: 'WS-MX', level: 'HEALTHY', overall_level: 'HEALTHY', checks: [], pending_drafts: [], tmp_reclaimable_bytes: 0 };

  // When cleanup is applying, clean-tmp and sync-delivery buttons are disabled
  app.state.wsStorageCleanupApplyingByWs['WS-MX'] = true;
  app.renderHarvestAuditModal('WS-MX');
  const bodyHtml = domById.get('harvest-audit-modal-body').innerHTML;
  assert.match(bodyHtml, /data-harvest-action="clean-tmp"[^>]*disabled/);
  assert.match(bodyHtml, /id="ha-clean-tmp-include-caches"[^>]*disabled/);
  assert.match(bodyHtml, /data-harvest-action="sync-delivery"[^>]*disabled/);
  app.state.wsStorageCleanupApplyingByWs['WS-MX'] = false;

  // When syncing or cleaning is active, cleanup preview and apply bail out early
  app.state.wsStorageCleanupByWs['WS-MX'] = {
    workspace_id: 'WS-MX',
    metadata_version: 1,
    categories: [{ kind: 'CLEAN_TMP_DIR', can_apply: true }],
  };
  app.state.wsStorageCleanupSelectionByWs['WS-MX'] = new Set(['CLEAN_TMP_DIR']);
  app.state.wsHarvestAuditSyncingByWs['WS-MX'] = true;
  await app.loadWorkspaceStorageCleanupPreview('WS-MX');
  await app.applyWorkspaceStorageCleanupSelection('WS-MX');
  assert.equal(cleanupPreviewCalls, 0);
  assert.equal(cleanupApplyCalls, 0);

  app.state.wsHarvestAuditSyncingByWs['WS-MX'] = false;
  app.state.wsHarvestAuditCleaningByWs['WS-MX'] = true;
  await app.loadWorkspaceStorageCleanupPreview('WS-MX');
  await app.applyWorkspaceStorageCleanupSelection('WS-MX');
  assert.equal(cleanupPreviewCalls, 0);
  assert.equal(cleanupApplyCalls, 0);
});

test('v2.19 minimalist unified checklist: false-offline fix, opt-in gov/diag, subset docs, partial batch retry, restore snapshot, extend retry, healthy state, menu Escape', async () => {
  const applyCalls = [];
  const syncCalls = [];
  const govCalls = [];
  const turnCalls = [];
  const auditStarts = [];
  let failSharedOnce = true;

  const auditJob = {
    job_id: 'CRF-V219-1',
    workspace_id: 'WS-V219',
    status: 'COMPLETED',
    workspace_was_active: false,
    phase: 'COMPLETED',
    tool_calls_count: 2,
    recent_steps: ['read README.md'],
    proposal: {
      workspace_id: 'WS-V219',
      metadata_version: 8,
      workspace_status: 'IDLE',
      scan_source: 'ACP_AUDIT',
      effective_mode: 'ACP_AUDIT',
      common_goal: 'Ship v2.19 cleanly',
      current_manifest: { tier0_charter_files: ['artifacts/spec.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/spec.md'],
        tier2_index_files: ['README.md'],
        feature_context_map: [
          { feature_key: 'core', weight: 80, locked: false, match_keywords: ['core'], spec_files: ['README.md'], repo_ids: [], path_prefixes: [], test_commands: [] },
        ],
      },
      stale_doc_hints: [
        { path: 'README.md', kind: 'STALE_REF', summary: 'old sha' },
        { path: 'docs/guide.md', kind: 'OVERSIZED_T2', summary: 'too big' },
      ],
      change_summary: ['补齐 core 特性映射'],
      anchor_preview: '[T0] Ship v2.19 cleanly',
      anchor_preview_budget: 1600,
    },
    governance_suggestions: [
      {
        suggestion_id: 'GS-V219',
        kind: 'OVERRIDE_GUARD',
        target_profile_id: 'rust-workspace',
        rule_id: 'rust-lib-unit',
        summary: '将 rust-lib-unit 门禁升为必选',
        rationale: '近 10 轮全绿',
        suggested_patch: { enforcement: 'REQUIRED', auto_run: true },
      },
    ],
  };

  let healthyMode = false;
  const { app, domById, dispatchDocEvent } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async wsId => {
      if (healthyMode) {
        return {
          workspace_id: wsId,
          metadata_version: 9,
          workspace_status: 'IDLE',
          scan_source: 'LIVE_NODE',
          effective_mode: 'RULE',
          common_goal: 'Healthy',
          current_manifest: { tier0_charter_files: ['artifacts/spec.md'], tier2_index_files: ['README.md'], feature_context_map: [], drift_hints: [] },
          proposed_manifest: { tier0_charter_files: ['artifacts/spec.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
          stale_doc_hints: [],
          dead_links: [],
          change_summary: [],
          shared_context_hints: [],
          governance_diagnostics: [],
          unassigned_docs: [],
          warnings: [],
          anchor_preview: '[T0] Healthy',
          anchor_preview_budget: 1600,
        };
      }
      return {
        workspace_id: wsId,
        metadata_version: 8,
        workspace_status: 'IDLE',
        scan_source: 'LIVE_NODE',
        effective_mode: 'RULE',
        common_goal: 'Base goal',
        current_manifest: { tier0_charter_files: ['artifacts/spec.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
        proposed_manifest: { tier0_charter_files: ['artifacts/spec.md'], tier2_index_files: ['README.md'], feature_context_map: [] },
        shared_context_hints: ['up: new revision'],
        governance_diagnostics: [
          {
            code: 'RULE_ALWAYS_SKIPPED_MARKER_MISMATCH',
            severity: 'WARN',
            profile_id: 'frontend-web',
            rule_id: 'fe-legacy',
            summary: 'fe-legacy 失配',
            detail: 'no frontend dir',
            suggested_action: '停用或核对',
          },
        ],
        stale_doc_hints: [],
        dead_links: [],
        change_summary: [],
        unassigned_docs: [],
        warnings: [],
        latest_audit_job: auditJob,
        anchor_preview: '[T0] Base goal',
        anchor_preview_budget: 1600,
      };
    },
    applyWorkspaceContextRefresh: async (wsId, payload) => {
      applyCalls.push({ wsId, payload });
      return { workspace: { workspace_id: wsId, name: 'V219', status: 'IDLE', metadata_version: 9 }, metadata_version: 9, agent_sync_status: 'SYNCED' };
    },
    syncWorkspaceSharedContext: async (wsId, payload) => {
      syncCalls.push({ wsId, payload });
      if (failSharedOnce) {
        failSharedOnce = false;
        throw new Error('upstream timeout');
      }
      return { ok: true };
    },
    applyWorkspaceGovernanceAction: async (wsId, payload) => {
      govCalls.push({ wsId, payload });
      return { workspace_id: wsId, applied_kind: payload.kind, summary: 'ok', workspace: { workspace_id: wsId, name: 'V219', status: 'IDLE', metadata_version: 9 } };
    },
    submitWorkspaceTurn: async (wsId, payload) => {
      turnCalls.push({ wsId, payload });
      return { accepted: true };
    },
    startWorkspaceContextRefreshAudit: async (wsId, payload) => {
      auditStarts.push({ wsId, payload });
      return { ...auditJob, job_id: 'CRF-EXT-1', status: 'RUNNING' };
    },
  });
  app.state.allWorkspaces = [{ workspace_id: 'WS-V219', name: 'V219', status: 'IDLE' }];
  app.state.workspaces = [...app.state.allWorkspaces];

  await app.openContextRefreshWizard('WS-V219');
  const modal = domById.get('context-refresh-wizard-modal');

  // 1. False-offline fix + auto-load + restore-rule-snapshot
  assert.equal(app.state.ctxRefreshWizard.liveNodeAvailable, true);
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-V219-1');
  assert.ok(!/<button[^>]*data-crw-action="start-audit"[^>]*\sdisabled(?=[\s=>])/.test(domById.get('crw-head-actions').innerHTML));

  // Escape closes ⋯ menu first without closing modal
  const mkAct = act => ({
    getAttribute: k => (k === 'data-crw-action' ? act : null),
    closest(sel) { return sel === '[data-crw-action]' ? this : null; },
  });
  modal.dispatchEvent({ type: 'click', target: mkAct('toggle-menu') });
  assert.equal(app.state.ctxRefreshWizard.menuOpen, true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(app.state.ctxRefreshWizard.menuOpen, false);
  assert.equal(app.state.ctxRefreshWizard.open, true);

  // Restore rule snapshot & reload audit proposal
  modal.dispatchEvent({ type: 'click', target: mkAct('restore-rule-snapshot') });
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, null);
  assert.equal(app.state.ctxRefreshWizard.draft.commonGoal, 'Base goal');
  modal.dispatchEvent({ type: 'click', target: mkAct('load-audit-proposal') });
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-V219-1');

  // 2. Gov suggestion and diag default UNCHECKED; opt-in by checking them + uncheck docs/guide.md
  assert.equal(app.state.ctxRefreshWizard.checklist.selectedGovIds.size, 0);
  assert.equal(app.state.ctxRefreshWizard.checklist.selectedDiagKeys.size, 0);
  modal.dispatchEvent({
    type: 'change',
    target: {
      checked: true,
      getAttribute: k => (k === 'data-crw-check' ? 'gov' : k === 'data-crw-gov-id' ? 'GS-V219' : null),
    },
  });
  const diagKey = 'diag:RULE_ALWAYS_SKIPPED_MARKER_MISMATCH:frontend-web:fe-legacy';
  modal.dispatchEvent({
    type: 'change',
    target: {
      checked: true,
      getAttribute: k => (k === 'data-crw-check' ? 'diag' : k === 'data-crw-diag-key' ? diagKey : null),
    },
  });
  modal.dispatchEvent({
    type: 'change',
    target: {
      checked: false,
      getAttribute: k => (k === 'data-crw-check' ? 'doc' : k === 'data-crw-doc-key' ? 'docs/guide.md' : null),
    },
  });

  // 3. First batch run: manifest succeeds, shared-sync fails -> stays open with manifest marked done
  await app.executeContextRefreshBatch();
  assert.equal(applyCalls.length, 1);
  assert.equal(syncCalls.length, 1);
  assert.equal(govCalls.length, 0);
  assert.equal(turnCalls.length, 0);
  assert.equal(app.state.ctxRefreshWizard.open, true);
  assert.ok(app.state.ctxRefreshWizard.checklist.doneKeys.has('manifest'));
  assert.ok(domById.get('crw-body').innerHTML.includes('upstream timeout'));
  assert.ok(domById.get('crw-body').innerHTML.includes('已完成'));

  // 4. Retry batch skips manifest (done), succeeds shared-sync + gov + diag + subset doc calibration (README.md only!)
  await app.executeContextRefreshBatch();
  assert.equal(applyCalls.length, 1);
  assert.equal(syncCalls.length, 2);
  assert.equal(govCalls.length, 2);
  assert.equal(govCalls[0].payload.kind, 'OVERRIDE_GUARD');
  assert.equal(govCalls[0].payload.rule_id, 'rust-lib-unit');
  assert.deepEqual(JSON.parse(JSON.stringify(govCalls[0].payload.suggested_patch)), { enforcement: 'REQUIRED', auto_run: true });
  assert.equal(govCalls[1].payload.kind, 'DISABLE_GUARD_RULE');
  assert.equal(govCalls[1].payload.target_profile_id, 'frontend-web');
  assert.equal(govCalls[1].payload.rule_id, 'fe-legacy');
  assert.equal(turnCalls.length, 1);
  assert.ok(turnCalls[0].payload.prompt.includes('README.md'));
  assert.ok(!turnCalls[0].payload.prompt.includes('docs/guide.md'));
  assert.equal(app.state.ctxRefreshWizard.open, false);

  // 5. extend-retry-audit sends timeout_secs: 600
  await app.openContextRefreshWizard('WS-V219');
  app.state.ctxRefreshWizard.auditJob = { job_id: 'CRF-TO', status: 'FAILED', error_message: 'timeout' };
  app.renderContextRefreshWizard();
  modal.dispatchEvent({ type: 'click', target: mkAct('extend-retry-audit') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(auditStarts.length, 1);
  assert.equal(auditStarts[0].payload.timeout_secs, 600);

  // 6. Healthy 0-item state renders clean empty card + footer 完成
  healthyMode = true;
  await app.openContextRefreshWizard('WS-V219');
  const healthyHtml = domById.get('crw-body').innerHTML;
  assert.ok(healthyHtml.includes('上下文与规程状态健康，无需处理'));
  assert.ok(healthyHtml.includes('data-crw-action="quick-reanchor"'));
  assert.ok(healthyHtml.includes('data-crw-action="start-audit"'));
  assert.ok(domById.get('crw-footer').innerHTML.includes('>完成<'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(healthyHtml), false);
});

test('RCY-EA923B3AE345 F-01/F-02/F-06/F-07: live footer sync, concurrency lock, governance cache & refreshData, and isolated manifest/proposals/unassigned baseline', async () => {
  const applyCalls = [];
  const govCalls = [];
  const harvestCalls = [];
  const listWsCalls = [];
  let resolveBatchStep;
  const batchGate = new Promise(res => { resolveBatchStep = res; });
  let failSyncOnce = false;
  let mockAuditStatus = 'COMPLETED';

  const { app, domById } = createV25ConsoleHarness({
    getOverview: async () => ({}),
    getNodes: async () => [],
    getMigrations: async () => [],
    getWorkspaces: async () => {
      listWsCalls.push(1);
      return [];
    },
    getWorkspaceHarvestAudit: async (wsId, opts) => {
      harvestCalls.push({ wsId, opts });
      return { workspace_id: wsId, level: 'HEALTHY', overall_level: 'HEALTHY', checks: [], pending_drafts: [] };
    },
    previewWorkspaceContextRefresh: async wsId => {
      if (wsId === 'WS-HEALTHY') {
        return {
          workspace_id: wsId,
          metadata_version: 3,
          workspace_status: 'IDLE',
          scan_source: 'LIVE_NODE',
          effective_mode: 'RULE',
          common_goal: 'Initial healthy goal',
          current_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [], drift_hints: [] },
          proposed_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
          stale_doc_hints: [],
          dead_links: [],
          change_summary: [],
          shared_context_hints: [],
          governance_diagnostics: [],
          unassigned_docs: [],
          warnings: [],
          anchor_preview: '[T0] Initial healthy goal',
          anchor_preview_budget: 1600,
        };
      }
      return {
        workspace_id: wsId,
        metadata_version: 10,
        workspace_status: 'IDLE',
        scan_source: 'LIVE_NODE',
        effective_mode: 'RULE',
        common_goal: 'Current base goal',
        current_manifest: {
          tier0_charter_files: ['artifacts/base.md'],
          tier2_index_files: ['README.md'],
          feature_context_map: [
            {
              feature_key: 'existing',
              weight: 80,
              locked: false,
              match_keywords: ['existing'],
              spec_files: [],
              repo_ids: [],
              path_prefixes: [],
              test_commands: [],
              pending_feature_proposals: [],
            },
          ],
          pending_feature_proposals: [
            {
              reason: 'new feat',
              entry: {
                feature_key: 'alpha-prop',
                weight: 85,
                locked: false,
                match_keywords: ['alpha'],
                spec_files: [],
                repo_ids: [],
                path_prefixes: [],
                test_commands: [],
              },
            },
          ],
        },
        proposed_manifest: {
          tier0_charter_files: ['artifacts/proposed-only.md'],
          tier2_index_files: ['README.md'],
          feature_context_map: [
            {
              feature_key: 'proposed-feat',
              weight: 90,
              locked: false,
              match_keywords: ['prop'],
              spec_files: [],
              repo_ids: [],
              path_prefixes: [],
              test_commands: [],
            },
          ],
          pending_feature_proposals: [
            {
              reason: 'new feat',
              entry: {
                feature_key: 'alpha-prop',
                weight: 85,
                locked: false,
                match_keywords: ['alpha'],
                spec_files: [],
                repo_ids: [],
                path_prefixes: [],
                test_commands: [],
              },
            },
          ],
        },
        unassigned_docs: [{ path: 'docs/orphan.md', suggested_feature_key: 'existing' }],
        shared_context_hints: ['up: rev2'],
        governance_diagnostics: [],
        stale_doc_hints: [],
        dead_links: [],
        change_summary: ['proposed change'],
        warnings: [],
        latest_audit_job: {
          job_id: 'CRF-F07-1',
          workspace_id: wsId,
          status: 'COMPLETED',
          phase: 'COMPLETED',
          proposal: {
            workspace_id: wsId,
            metadata_version: 10,
            workspace_status: 'IDLE',
            scan_source: 'ACP_AUDIT',
            effective_mode: 'ACP_AUDIT',
            common_goal: 'Audit overwritten goal',
            current_manifest: {
              tier0_charter_files: ['artifacts/base.md'],
              tier2_index_files: ['README.md'],
              feature_context_map: [
                { feature_key: 'existing', weight: 80, locked: false, match_keywords: ['existing'], spec_files: [], repo_ids: [], path_prefixes: [], test_commands: [] },
              ],
            },
            proposed_manifest: {
              tier0_charter_files: ['artifacts/proposed-only.md'],
              tier2_index_files: ['README.md'],
              feature_context_map: [
                { feature_key: 'proposed-feat', weight: 90, locked: false, match_keywords: ['prop'], spec_files: [], repo_ids: [], path_prefixes: [], test_commands: [] },
              ],
              pending_feature_proposals: [
                {
                  reason: 'new feat',
                  entry: {
                    feature_key: 'alpha-prop',
                    weight: 85,
                    locked: false,
                    match_keywords: ['alpha'],
                    spec_files: [],
                    repo_ids: [],
                    path_prefixes: [],
                    test_commands: [],
                  },
                },
              ],
            },
            change_summary: ['audit proposal change'],
          },
          governance_suggestions: [
            {
              suggestion_id: 'GS-F06',
              kind: 'BIND_PROFILE',
              target_profile_id: 'rust-workspace',
              summary: 'Bind rust-workspace',
              rationale: 'match repo',
            },
          ],
        },
        anchor_preview: '[T0] Base',
        anchor_preview_budget: 1600,
      };
    },
    getWorkspaceContextRefreshAudit: async () => ({
      job_id: 'CRF-POLL-RACE',
      workspace_id: 'WS-ISO',
      status: mockAuditStatus,
      proposal: {
        workspace_id: 'WS-ISO',
        metadata_version: 10,
        workspace_status: 'IDLE',
        scan_source: 'ACP_AUDIT',
        effective_mode: 'ACP_AUDIT',
        common_goal: 'Should NOT overwrite during batch',
        current_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
        proposed_manifest: { tier0_charter_files: [], tier2_index_files: ['README.md'], feature_context_map: [] },
      },
      governance_suggestions: [],
    }),
    applyWorkspaceContextRefresh: async (wsId, payload) => {
      applyCalls.push({ wsId, payload });
      if (wsId === 'WS-LOCK') {
        await batchGate;
      }
      return {
        workspace: { workspace_id: wsId, name: wsId, status: 'IDLE', metadata_version: 11 },
        metadata_version: 11,
        agent_sync_status: 'SYNCED',
      };
    },
    syncWorkspaceSharedContext: async () => {
      if (failSyncOnce) {
        failSyncOnce = false;
        throw new Error('sync temporary failure');
      }
      return { ok: true };
    },
    applyWorkspaceGovernanceAction: async (wsId, payload) => {
      govCalls.push({ wsId, payload });
      return {
        workspace_id: wsId,
        applied_kind: payload.kind,
        summary: 'ok',
        governance: {
          workspace_id: wsId,
          governance_policy_revision: 7,
          node_synced_governance_revision: 7,
          pending_sync: false,
          bindings: [{ profile_slug: 'rust-workspace', enabled: true }],
          effective_policy: null,
          latest_guard_runs: [],
        },
        workspace: { workspace_id: wsId, name: wsId, status: 'IDLE', metadata_version: 11 },
      };
    },
  });

  app.state.allWorkspaces = [
    { workspace_id: 'WS-HEALTHY', name: 'Healthy', status: 'IDLE', common_goal: 'Initial healthy goal', git_source: { source: 'BUILTIN_MANAGED' } },
    { workspace_id: 'WS-ISO', name: 'Iso', status: 'IDLE', common_goal: 'Current base goal' },
    { workspace_id: 'WS-LOCK', name: 'Lock', status: 'IDLE', common_goal: 'Current base goal' },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];

  const modal = domById.get('context-refresh-wizard-modal');
  const mkTab = tab => ({
    getAttribute: k => (k === 'data-crw-tab' ? tab : null),
    closest(sel) { return sel === '[data-crw-tab]' ? this : null; },
  });
  const mkAct = act => ({
    getAttribute: k => (k === 'data-crw-action' ? act : null),
    closest(sel) { return sel === '[data-crw-action]' ? this : null; },
  });

  // F-01: Healthy 0-item -> edit tab -> input on common-goal updates #crw-footer WITHOUT rewriting #crw-body
  await app.openContextRefreshWizard('WS-HEALTHY');
  assert.ok(domById.get('crw-footer').innerHTML.includes('>完成<'));
  modal.dispatchEvent({ type: 'click', target: mkTab('edit') });
  const bodySnapshotBeforeInput = domById.get('crw-body').innerHTML;
  modal.dispatchEvent({
    type: 'input',
    target: {
      value: 'Edited healthy goal',
      getAttribute: k => (k === 'data-crw-bind' ? 'common-goal' : null),
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.dirty, true);
  assert.equal(app.state.ctxRefreshWizard.checklist.manifestSelected, true);
  assert.equal(domById.get('crw-body').innerHTML, bodySnapshotBeforeInput, 'input must not redraw #crw-body');
  assert.ok(domById.get('crw-footer').innerHTML.includes('一键处理 (1)'));
  assert.ok(domById.get('crw-footer').innerHTML.includes('data-crw-action="execute-batch"'));

  // crw-starter-charter-chk marks dirty and clears doneKeys('manifest')
  app.state.ctxRefreshWizard.checklist.doneKeys.add('manifest');
  modal.dispatchEvent({
    type: 'change',
    target: { id: 'crw-starter-charter-chk', checked: true, getAttribute: () => null },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.createStarterCharter, true);
  assert.equal(app.state.ctxRefreshWizard.checklist.doneKeys.has('manifest'), false);
  assert.ok(domById.get('crw-footer').innerHTML.includes('一键处理 (1)'));

  // F-07: Uncheck manifest, uncheck unassigned, keep ONLY proposals checked -> baseline current_manifest + no audit_job_id
  await app.openContextRefreshWizard('WS-ISO');
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-F07-1');
  modal.dispatchEvent({
    type: 'change',
    target: { checked: false, getAttribute: k => (k === 'data-crw-check' ? 'manifest' : null) },
  });
  modal.dispatchEvent({
    type: 'change',
    target: { checked: false, getAttribute: k => (k === 'data-crw-check' ? 'unassigned' : null) },
  });
  failSyncOnce = true;
  await app.executeContextRefreshBatch();
  assert.equal(applyCalls.length, 1);
  assert.equal(applyCalls[0].payload.common_goal, 'Current base goal');
  assert.equal(applyCalls[0].payload.audit_job_id, undefined);
  assert.equal(applyCalls[0].payload.refresh_mode, 'RULE');
  assert.deepEqual(
    JSON.parse(JSON.stringify(applyCalls[0].payload.context_manifest.tier0_charter_files)),
    ['artifacts/base.md']
  );
  assert.ok(applyCalls[0].payload.context_manifest.feature_context_map.some(f => f.feature_key === 'alpha-prop'));
  assert.ok(!applyCalls[0].payload.context_manifest.feature_context_map.some(f => f.feature_key === 'proposed-feat'));
  assert.equal(app.state.ctxRefreshWizard.checklist.doneKeys.has('proposals'), true);
  assert.equal(app.state.ctxRefreshWizard.checklist.doneKeys.has('manifest'), false);
  assert.equal(app.state.ctxRefreshWizard.checklist.doneKeys.has('unassigned'), false);
  // Applied audit job ID must remain untouched when manifest was unchecked!
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, 'CRF-F07-1');

  // F-01: feat.locked clears doneKeys('manifest') and syncs footer
  app.state.ctxRefreshWizard.checklist.doneKeys.add('manifest');
  modal.dispatchEvent({
    type: 'change',
    target: {
      checked: true,
      getAttribute: k => (k === 'data-crw-feat-field' ? 'locked' : k === 'data-crw-feat-idx' ? '0' : null),
    },
  });
  assert.equal(app.state.ctxRefreshWizard.checklist.doneKeys.has('manifest'), false);
  assert.ok(domById.get('crw-footer').innerHTML.includes('一键处理'));

  // F-06: Check gov suggestion + re-run batch -> syncs state.wsGovernanceById, calls refreshData (listWorkspaces) and harvest audit, marks auditJob APPLIED
  app.state.wsHarvestAuditModalWsId = 'WS-ISO';
  modal.dispatchEvent({
    type: 'change',
    target: { checked: true, getAttribute: k => (k === 'data-crw-check' ? 'manifest' : null) },
  });
  modal.dispatchEvent({
    type: 'change',
    target: {
      checked: true,
      getAttribute: k => (k === 'data-crw-check' ? 'gov' : k === 'data-crw-gov-id' ? 'GS-F06' : null),
    },
  });
  await app.executeContextRefreshBatch();
  assert.equal(app.state.ctxRefreshWizard.auditJob.status, 'APPLIED');
  assert.equal(app.state.ctxRefreshWizard.appliedAuditJobId, null);
  assert.equal(govCalls.length, 1);
  assert.equal(app.state.wsGovernanceById['WS-ISO']?.governance_policy_revision, 7);
  assert.ok(listWsCalls.length >= 1, 'refreshData must be invoked instead of undefined loadData');
  assert.ok(
    harvestCalls.some(c => c.wsId === 'WS-ISO' && c.opts?.refresh === true),
    'open harvest audit modal must refresh after governance action'
  );

  // F-02: While executingBatch is in flight, polling must NOT replace preview/checklist, and clicks/inputs/tabs are ignored
  await app.openContextRefreshWizard('WS-LOCK');
  const origPreview = app.state.ctxRefreshWizard.preview;
  const origChecklist = app.state.ctxRefreshWizard.checklist;
  const inFlightBatch = app.executeContextRefreshBatch();
  assert.equal(app.state.ctxRefreshWizard.executingBatch, true);

  modal.dispatchEvent({ type: 'click', target: mkTab('edit') });
  assert.equal(app.state.ctxRefreshWizard.tab, 'todo');
  modal.dispatchEvent({ type: 'click', target: mkAct('open-gov-from-audit') });
  assert.equal(app.state.ctxRefreshWizard.open, true);
  modal.dispatchEvent({
    type: 'input',
    target: { value: 'BLOCKED', getAttribute: k => (k === 'data-crw-bind' ? 'common-goal' : null) },
  });
  assert.notEqual(app.state.ctxRefreshWizard.draft.commonGoal, 'BLOCKED');

  mockAuditStatus = 'COMPLETED';
  app.scheduleContextRefreshAuditPolling('WS-LOCK', 'CRF-POLL-RACE');
  await new Promise(r => setTimeout(r, 20));
  assert.equal(app.state.ctxRefreshWizard.preview, origPreview);
  assert.equal(app.state.ctxRefreshWizard.checklist, origChecklist);

  // closeContextRefreshWizard({ force: true }) resets lock flags cleanly
  app.closeContextRefreshWizard({ force: true });
  assert.equal(app.state.ctxRefreshWizard.executingBatch, false);
  assert.equal(app.state.ctxRefreshWizard.submitting, false);
  assert.equal(app.state.ctxRefreshWizard.calibratingDocs, false);
  resolveBatchStep();
  await inFlightBatch;
});

test('multi-repo unassigned_docs respect 16-spec cap, route by repo mount, filter audit-tracked docs, and normalizeGuardCwdScope accepts variants', async () => {
  const applyCalls = [];
  const toasts = [];
  const makeSpecs = (prefix, n) => Array.from({ length: n }, (_, i) => `${prefix}/docs/s${i}.md`);
  const multiPds = {
    enabled: true,
    layout_mode: 'MULTI_SUBDIR',
    repos: [
      { repo_id: 'magicplatform', mount_path: 'magicplatform', enabled: true, sync_policy: 'AUTO_PUSH' },
      { repo_id: 'magicbase', mount_path: 'magicbase', enabled: true, sync_policy: 'AUTO_PUSH' },
    ],
  };

  const { app, domById } = createV25ConsoleHarness({
    getOverview: async () => ({}),
    getNodes: async () => [],
    getMigrations: async () => [],
    getWorkspaces: async () => [],
    previewWorkspaceContextRefresh: async wsId => {
      if (wsId === 'WS-FULL-16') {
        return {
          workspace_id: wsId,
          metadata_version: 5,
          workspace_status: 'IDLE',
          scan_source: 'LIVE_NODE',
          effective_mode: 'RULE',
          common_goal: 'Full 16 cap test',
          current_manifest: {
            tier0_charter_files: [],
            tier2_index_files: ['README.md'],
            feature_context_map: [
              {
                feature_key: 'magicplatform',
                weight: 85,
                locked: false,
                match_keywords: ['magicplatform'],
                spec_files: makeSpecs('magicplatform', 16),
                repo_ids: ['magicplatform'],
                path_prefixes: [],
                test_commands: [],
              },
            ],
          },
          proposed_manifest: {
            tier0_charter_files: [],
            tier2_index_files: ['README.md'],
            feature_context_map: [
              {
                feature_key: 'magicplatform',
                weight: 85,
                locked: false,
                match_keywords: ['magicplatform'],
                spec_files: makeSpecs('magicplatform', 16),
                repo_ids: ['magicplatform'],
                path_prefixes: [],
                test_commands: [],
              },
            ],
          },
          unassigned_docs: [
            { path: 'magicplatform/docs/extra-1.md', suggested_feature_key: 'magicplatform' },
            { path: 'magicplatform/docs/extra-2.md', suggested_feature_key: null },
          ],
          stale_doc_hints: [],
          dead_links: [],
          change_summary: [],
          shared_context_hints: [],
          governance_diagnostics: [],
          warnings: [],
          anchor_preview: '[T0] Full 16',
          anchor_preview_budget: 1600,
        };
      }
      return {
        workspace_id: wsId,
        metadata_version: 9,
        workspace_status: 'IDLE',
        scan_source: 'LIVE_NODE',
        effective_mode: 'RULE',
        common_goal: 'Multi-repo cap test',
        current_manifest: {
          tier0_charter_files: [],
          tier2_index_files: ['README.md'],
          feature_context_map: [
            {
              feature_key: 'magicplatform',
              weight: 85,
              locked: false,
              match_keywords: ['magicplatform'],
              spec_files: makeSpecs('magicplatform', 15),
              repo_ids: ['magicplatform'],
              path_prefixes: [],
              test_commands: [],
            },
            {
              feature_key: 'magicbase',
              weight: 80,
              locked: false,
              match_keywords: ['magicbase'],
              spec_files: makeSpecs('magicbase', 2),
              repo_ids: ['magicbase'],
              path_prefixes: [],
              test_commands: [],
            },
          ],
        },
        proposed_manifest: {
          tier0_charter_files: [],
          tier2_index_files: ['README.md'],
          feature_context_map: [
            {
              feature_key: 'magicplatform',
              weight: 85,
              locked: false,
              match_keywords: ['magicplatform'],
              spec_files: makeSpecs('magicplatform', 15),
              repo_ids: ['magicplatform'],
              path_prefixes: [],
              test_commands: [],
            },
            {
              feature_key: 'magicbase',
              weight: 80,
              locked: false,
              match_keywords: ['magicbase'],
              spec_files: makeSpecs('magicbase', 2),
              repo_ids: ['magicbase'],
              path_prefixes: [],
              test_commands: [],
            },
          ],
        },
        unassigned_docs: [
          { path: 'magicplatform/docs/mp-a.md', suggested_feature_key: 'magicplatform' },
          { path: 'magicplatform/docs/mp-b.md', suggested_feature_key: 'magicplatform' },
          { path: 'magicbase/docs/mb-1.md', suggested_feature_key: null },
          { path: 'magicbase/docs/mb-2.md', suggested_feature_key: null },
          { path: 'docs/orphan-no-owner.md', suggested_feature_key: null },
        ],
        stale_doc_hints: [],
        dead_links: [],
        change_summary: [],
        shared_context_hints: [],
        governance_diagnostics: [],
        warnings: [],
        anchor_preview: '[T0] Multi',
        anchor_preview_budget: 1600,
      };
    },
    applyWorkspaceContextRefresh: async (wsId, payload) => {
      applyCalls.push({ wsId, payload });
      return {
        workspace: { workspace_id: wsId, name: wsId, status: 'IDLE', metadata_version: 10 },
        metadata_version: 10,
        agent_sync_status: 'SYNCED',
      };
    },
  });

  app.state.allWorkspaces = [
    { workspace_id: 'WS-MP-CAP', name: 'magicPlatform', status: 'IDLE', common_goal: 'Multi-repo cap test', process_data_store: multiPds },
    { workspace_id: 'WS-FULL-16', name: 'magicPlatformFull', status: 'IDLE', common_goal: 'Full 16 cap test', process_data_store: multiPds },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];
  app.toast = (msg, isErr) => toasts.push({ msg: String(msg || ''), isErr: Boolean(isErr) });

  // 1. normalizeGuardCwdScope variants
  assert.equal(app.normalizeGuardCwdScope('DataRoot'), 'DATA_ROOT');
  assert.equal(app.normalizeGuardCwdScope('DATAROOT'), 'DATA_ROOT');
  assert.equal(app.normalizeGuardCwdScope('data-repo'), 'DATA_REPO');
  assert.equal(app.normalizeGuardCwdScope('Workspace'), 'WORKSPACE');
  assert.equal(app.normalizeGuardCwdScope('workspace_root'), 'WORKSPACE');
  assert.equal(app.normalizeGuardCwdScope('unknown'), 'DATA_REPO');

  // 2. Multi-repo cap scenario: magicbase docs route to magicbase, magicplatform fills 15->16, overflow stays in implicit T3
  await app.openContextRefreshWizard('WS-MP-CAP');
  assert.equal(app.state.ctxRefreshWizard.checklist.unassignedSelected, true);
  assert.equal(app.state.ctxRefreshWizard.checklist.unassignedTargets['magicbase/docs/mb-1.md'], 'magicbase');
  assert.equal(app.state.ctxRefreshWizard.checklist.unassignedTargets['magicbase/docs/mb-2.md'], 'magicbase');
  const bodyHtml = domById.get('crw-body').innerHTML;
  assert.ok(bodyHtml.includes('挂接 3 份未归组文档'));
  assert.ok(bodyHtml.includes('另有 1 份目标特性已达 16 份上限，1 份暂无明确归属'));
  // Unowned docs render +保护 without +挂接; owned docs render both.
  assert.ok(!/<button[^>]*data-crw-action="attach-unassigned-doc"[^>]*data-crw-path="docs\/orphan-no-owner\.md"/.test(bodyHtml));
  assert.ok(/<button[^>]*data-crw-action="lock-unassigned-doc"[^>]*data-crw-path="docs\/orphan-no-owner\.md"/.test(bodyHtml));
  // F-01: magicplatform is currently 15/16 (not full), so mp-a.md +挂接 button must NOT be disabled by batch simulation.
  const mpABtnMatch = bodyHtml.match(/<button[^>]*data-crw-path="magicplatform\/docs\/mp-a\.md"[^>]*>/);
  assert.ok(mpABtnMatch, 'mp-a.md attach button must render');
  assert.ok(!/\sdisabled(?=[\s=>])/.test(mpABtnMatch[0]), `mp-a.md button must remain enabled at 15/16: ${mpABtnMatch[0]}`);
  await app.executeContextRefreshBatch();
  assert.equal(applyCalls.length, 1);
  assert.equal(app.state.ctxRefreshWizard.open, false);
  const appliedFeats = applyCalls[0].payload.context_manifest.feature_context_map;
  const mpFeat = appliedFeats.find(f => f.feature_key === 'magicplatform');
  const mbFeat = appliedFeats.find(f => f.feature_key === 'magicbase');
  assert.equal(mpFeat.spec_files.length, 16);
  assert.ok(mpFeat.spec_files.includes('magicplatform/docs/mp-a.md'));
  assert.ok(!mpFeat.spec_files.includes('magicplatform/docs/mp-b.md'));
  assert.ok(!mpFeat.spec_files.includes('docs/orphan-no-owner.md'));
  assert.equal(mbFeat.spec_files.length, 4);
  assert.ok(mbFeat.spec_files.includes('magicbase/docs/mb-1.md'));
  assert.ok(mbFeat.spec_files.includes('magicbase/docs/mb-2.md'));

  // 3. Full 16/16 scenario: checkbox unchecked & disabled, +挂接 disabled, click blocked without mutating draft
  await app.openContextRefreshWizard('WS-FULL-16');
  assert.equal(app.state.ctxRefreshWizard.checklist.unassignedSelected, false);
  const fullHtml = domById.get('crw-body').innerHTML;
  assert.ok(fullHtml.includes('未归组文档（2 份已超出上限）'));
  assert.ok(/<input[^>]*data-crw-check="unassigned"[^>]*\sdisabled(?=[\s=>])/.test(fullHtml));
  assert.ok(/<button[^>]*data-crw-action="attach-unassigned-doc"[^>]*\sdisabled(?=[\s=>])/.test(fullHtml));
  const modal = domById.get('context-refresh-wizard-modal');
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'attach-unassigned-doc'
          : k === 'data-crw-path'
            ? 'magicplatform/docs/extra-1.md'
            : k === 'data-crw-feature'
              ? 'magicplatform'
              : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.features[0].spec_files.length, 16);

  // 4. applyAuditProposalToWizard filters basePreview.unassigned_docs already present in proposal.proposed_manifest
  app.state.ctxRefreshWizard.ruleSnapshot = {
    preview: {
      unassigned_docs: [
        { path: 'magicplatform/docs/already-added.md', suggested_feature_key: 'magicplatform' },
        { path: 'magicplatform/docs/still-missing.md', suggested_feature_key: 'magicplatform' },
      ],
      governance_diagnostics: [],
      shared_context_hints: [],
      dead_links: [],
    },
    draft: app.state.ctxRefreshWizard.draft,
    lastScannedMode: 'RULE',
  };
  app.state.ctxRefreshWizard.auditJob = {
    job_id: 'CRF-FILTER-1',
    status: 'COMPLETED',
    proposal: {
      workspace_id: 'WS-FULL-16',
      metadata_version: 5,
      workspace_status: 'IDLE',
      scan_source: 'ACP_AUDIT',
      effective_mode: 'ACP_AUDIT',
      common_goal: 'Audit goal',
      current_manifest: { tier0_charter_files: [], tier2_index_files: [], feature_context_map: [] },
      proposed_manifest: {
        tier0_charter_files: [],
        tier2_index_files: [],
        feature_context_map: [
          {
            feature_key: 'magicplatform',
            weight: 85,
            locked: false,
            match_keywords: [],
            spec_files: ['magicplatform/docs/already-added.md'],
            repo_ids: ['magicplatform'],
            path_prefixes: [],
            test_commands: [],
          },
        ],
      },
      unassigned_docs: [],
    },
  };
  const appliedOk = app.applyAuditProposalToWizard(
    app.state.ctxRefreshWizard,
    app.state.allWorkspaces[1],
    { markDirty: false }
  );
  assert.equal(appliedOk, true);
  assert.deepEqual(
    app.state.ctxRefreshWizard.preview.unassigned_docs.map(d => d.path),
    ['magicplatform/docs/still-missing.md']
  );

  // 5. F-02: features[0] (alpha, 2/16) is not full while features[1] (beta, 16/16) is full.
  // Keeping suggested_feature_key='beta' prevents mis-attaching beta docs into alpha.
  app.state.ctxRefreshWizard.preview = {
    workspace_id: 'WS-FULL-16',
    metadata_version: 5,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    common_goal: 'F-02 test',
    current_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      feature_context_map: [
        { feature_key: 'alpha', weight: 80, locked: false, match_keywords: [], spec_files: makeSpecs('alpha', 2), repo_ids: [], path_prefixes: [], test_commands: [] },
        { feature_key: 'beta', weight: 85, locked: false, match_keywords: [], spec_files: makeSpecs('beta', 16), repo_ids: [], path_prefixes: [], test_commands: [] },
      ],
    },
    proposed_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      feature_context_map: [
        { feature_key: 'alpha', weight: 80, locked: false, match_keywords: [], spec_files: makeSpecs('alpha', 2), repo_ids: [], path_prefixes: [], test_commands: [] },
        { feature_key: 'beta', weight: 85, locked: false, match_keywords: [], spec_files: makeSpecs('beta', 16), repo_ids: [], path_prefixes: [], test_commands: [] },
      ],
    },
    unassigned_docs: [{ path: 'artifacts/design_beta_extra.md', suggested_feature_key: 'beta' }],
    stale_doc_hints: [],
    dead_links: [],
    change_summary: [],
    shared_context_hints: [],
    governance_diagnostics: [],
    warnings: [],
    anchor_preview: '[T0] F-02',
    anchor_preview_budget: 1600,
  };
  app.state.ctxRefreshWizard.draft = app.buildDraftFromContextRefreshPreview(app.state.ctxRefreshWizard.preview, app.state.allWorkspaces[1]);
  app.state.ctxRefreshWizard.checklist = null;
  app.renderContextRefreshWizard();
  assert.equal(app.state.ctxRefreshWizard.checklist.unassignedSelected, false);
  assert.equal(app.state.ctxRefreshWizard.draft.features[0].spec_files.length, 2);
  assert.equal(app.state.ctxRefreshWizard.draft.features[1].spec_files.length, 16);

  // 6. F-03: attach-unassigned-doc creates missing NewFeature instead of falling back to features[0],
  // and refuses creating a 65th feature when already at 64.
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'attach-unassigned-doc'
          : k === 'data-crw-path'
            ? 'docs/new-feature.md'
            : k === 'data-crw-feature'
              ? 'NewFeature'
              : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.features[0].spec_files.length, 2);
  const createdNewFeat = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'NewFeature');
  assert.ok(createdNewFeat, 'missing target feature must be created with original casing');
  assert.deepEqual(JSON.parse(JSON.stringify(createdNewFeat.spec_files)), ['docs/new-feature.md']);

  app.state.ctxRefreshWizard.draft.features = Array.from({ length: 64 }, (_, i) => ({
    feature_key: `f-${i}`,
    weight: 80,
    locked: false,
    match_keywords: [],
    spec_files: [],
    repo_ids: [],
    path_prefixes: [],
    test_commands: [],
  }));
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'attach-unassigned-doc'
          : k === 'data-crw-path'
            ? 'docs/overflow-feat.md'
            : k === 'data-crw-feature'
              ? 'Feat65'
              : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 64);

  // 7. Writable subrepo without an existing feature creates a repo-scoped feature entry;
  // +保护 adds to lockedPaths, hides the doc from unassigned_docs, marks dirty, and enforces cap 64.
  const runnerPds = {
    enabled: true,
    layout_mode: 'MULTI_SUBDIR',
    repos: [
      { repo_id: 'magicplatform', mount_path: 'magicplatform', enabled: true, sync_policy: 'AUTO_PUSH' },
      { repo_id: 'magicrunner', mount_path: 'magicrunner', enabled: true, sync_policy: 'AUTO_PUSH' },
      { repo_id: 'refdocs', mount_path: 'refdocs', enabled: true, sync_policy: 'READ_ONLY_PULL' },
    ],
  };
  const runnerWs = {
    workspace_id: 'WS-RUNNER',
    name: 'runnerWs',
    status: 'IDLE',
    common_goal: 'Subrepo split test',
    process_data_store: runnerPds,
  };
  app.state.allWorkspaces.push(runnerWs);
  app.state.workspaces.push(runnerWs);
  app.state.ctxRefreshWizard.wsId = 'WS-RUNNER';
  app.state.ctxRefreshWizard.preview = {
    workspace_id: 'WS-RUNNER',
    metadata_version: 2,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    common_goal: 'Subrepo split test',
    current_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      locked_paths: [],
      feature_context_map: [
        { feature_key: 'magicplatform', weight: 85, locked: false, match_keywords: ['magicplatform'], spec_files: [], repo_ids: ['magicplatform'], path_prefixes: ['magicplatform'], test_commands: [] },
      ],
    },
    proposed_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      locked_paths: [],
      feature_context_map: [
        { feature_key: 'magicplatform', weight: 85, locked: false, match_keywords: ['magicplatform'], spec_files: [], repo_ids: ['magicplatform'], path_prefixes: ['magicplatform'], test_commands: [] },
      ],
    },
    unassigned_docs: [
      { path: 'magicrunner/docs/arch.md', suggested_feature_key: null },
      { path: 'refdocs/docs/guide.md', suggested_feature_key: null },
      { path: 'docs/orphan-keep.md', suggested_feature_key: null },
    ],
    stale_doc_hints: [],
    dead_links: [],
    change_summary: [],
    shared_context_hints: [],
    governance_diagnostics: [],
    warnings: [],
    anchor_preview: '[T0] runner',
    anchor_preview_budget: 1600,
  };
  app.state.ctxRefreshWizard.draft = app.buildDraftFromContextRefreshPreview(app.state.ctxRefreshWizard.preview, runnerWs);
  app.state.ctxRefreshWizard.checklist = null;
  app.renderContextRefreshWizard();
  const runnerHtml = domById.get('crw-body').innerHTML;
  assert.ok(runnerHtml.includes('新建子仓特性 magicrunner 并挂接'));
  // Read-only refdocs must NOT offer +挂接, only +保护.
  assert.ok(!/<button[^>]*data-crw-action="attach-unassigned-doc"[^>]*data-crw-path="refdocs\/docs\/guide\.md"/.test(runnerHtml));
  assert.ok(/<button[^>]*data-crw-action="lock-unassigned-doc"[^>]*data-crw-path="refdocs\/docs\/guide\.md"/.test(runnerHtml));

  // Click +挂接 on magicrunner/docs/arch.md creates magicrunner with repo_ids/path_prefixes/match_keywords.
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'attach-unassigned-doc'
          : k === 'data-crw-path'
            ? 'magicrunner/docs/arch.md'
            : k === 'data-crw-feature'
              ? 'magicrunner'
              : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  const runnerFeat = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'magicrunner');
  assert.ok(runnerFeat, 'magicrunner feature must be created');
  assert.deepEqual(JSON.parse(JSON.stringify(runnerFeat.repo_ids)), ['magicrunner']);
  assert.deepEqual(JSON.parse(JSON.stringify(runnerFeat.path_prefixes)), ['magicrunner']);
  assert.deepEqual(JSON.parse(JSON.stringify(runnerFeat.match_keywords)), ['magicrunner']);
  assert.deepEqual(JSON.parse(JSON.stringify(runnerFeat.spec_files)), ['magicrunner/docs/arch.md']);

  // Click +保护 on docs/orphan-keep.md adds to lockedPaths, marks dirty, and hides it from unassigned list.
  app.state.ctxRefreshWizard.draft.dirty = false;
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'lock-unassigned-doc'
          : k === 'data-crw-path'
            ? 'docs/orphan-keep.md'
            : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.dirty, true);
  assert.deepEqual(JSON.parse(JSON.stringify(app.state.ctxRefreshWizard.draft.lockedPaths)), ['docs/orphan-keep.md']);
  assert.ok(!domById.get('crw-body').innerHTML.includes('docs/orphan-keep.md'));

  // Enforce lockedPaths cap at 64.
  app.state.ctxRefreshWizard.draft.lockedPaths = Array.from({ length: 64 }, (_, i) => `docs/keep-${i}.md`);
  modal.dispatchEvent({
    type: 'click',
    target: {
      getAttribute: k =>
        k === 'data-crw-action'
          ? 'lock-unassigned-doc'
          : k === 'data-crw-path'
            ? 'refdocs/docs/guide.md'
            : null,
      closest(sel) { return sel === '[data-crw-action]' ? this : null; },
    },
  });
  assert.equal(app.state.ctxRefreshWizard.draft.lockedPaths.length, 64);

  // Tab 2 inline tip on spec_files label renders.
  app.state.ctxRefreshWizard.tab = 'edit';
  app.state.ctxRefreshWizard.expandedFeatIdx = 0;
  app.renderContextRefreshWizard();
  assert.ok(domById.get('crw-body').innerHTML.includes('前 4 篇内联注入锚点'));
  assert.equal(app.state.ctxRefreshWizard.draft.features[0].spec_files.length, 0);

  // F-03: Unchecking manifestSelected isolates lockedPaths to current_manifest.locked_paths
  // so computeCrwBatchSummary matches executeContextRefreshBatch payload.
  applyCalls.length = 0;
  app.state.ctxRefreshWizard.open = true;
  app.state.ctxRefreshWizard.tab = 'todo';
  app.state.ctxRefreshWizard.wsId = 'WS-RUNNER';
  app.state.ctxRefreshWizard.preview = {
    workspace_id: 'WS-RUNNER',
    metadata_version: 2,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    common_goal: 'Subrepo split test',
    current_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      locked_paths: [],
      feature_context_map: [
        { feature_key: 'magicplatform', weight: 85, locked: false, match_keywords: ['magicplatform'], spec_files: [], repo_ids: ['magicplatform'], path_prefixes: ['magicplatform'], test_commands: [] },
      ],
    },
    proposed_manifest: {
      tier0_charter_files: [],
      tier2_index_files: [],
      locked_paths: ['magicrunner/docs/arch.md'],
      feature_context_map: [
        { feature_key: 'magicplatform', weight: 85, locked: false, match_keywords: ['magicplatform'], spec_files: [], repo_ids: ['magicplatform'], path_prefixes: ['magicplatform'], test_commands: [] },
      ],
    },
    unassigned_docs: [
      { path: 'magicrunner/docs/arch.md', suggested_feature_key: null },
    ],
    stale_doc_hints: [],
    dead_links: [],
    change_summary: ['建议新增保护路径 magicrunner/docs/arch.md'],
    shared_context_hints: [],
    governance_diagnostics: [],
    warnings: [],
    anchor_preview: '[T0] runner',
    anchor_preview_budget: 1600,
  };
  app.state.ctxRefreshWizard.draft = app.buildDraftFromContextRefreshPreview(app.state.ctxRefreshWizard.preview, runnerWs);
  app.state.ctxRefreshWizard.checklist = null;
  app.renderContextRefreshWizard();
  // With manifestSelected=true (draft includes lockedPaths=['magicrunner/docs/arch.md']), unassigned row is hidden.
  assert.equal(app.state.ctxRefreshWizard.checklist.manifestSelected, true);
  assert.ok(!domById.get('crw-body').innerHTML.includes('id="crw-unassigned-docs"'));
  // Uncheck manifestSelected -> effective baseline drops to current_manifest (locked_paths=[]),
  // so doc reappears as attachable and matches executeContextRefreshBatch payload.
  app.state.ctxRefreshWizard.checklist.manifestSelected = false;
  app.state.ctxRefreshWizard.checklist.unassignedSelected = true;
  app.renderContextRefreshWizard();
  const uncheckedHtml = domById.get('crw-body').innerHTML;
  assert.ok(uncheckedHtml.includes('id="crw-unassigned-docs"'));
  assert.ok(uncheckedHtml.includes('挂接 1 份未归组文档'));
  assert.ok(uncheckedHtml.includes('data-crw-path="magicrunner/docs/arch.md"'));
  await app.executeContextRefreshBatch();
  assert.equal(applyCalls.length, 1);
  const f03Manifest = applyCalls[0].payload.context_manifest;
  assert.deepEqual(JSON.parse(JSON.stringify(f03Manifest.locked_paths || [])), []);
  const f03Runner = f03Manifest.feature_context_map.find(f => f.feature_key === 'magicrunner');
  assert.ok(f03Runner, 'isolated unassigned batch must attach magicrunner/docs/arch.md consistently with UI');
  assert.deepEqual(JSON.parse(JSON.stringify(f03Runner.spec_files)), ['magicrunner/docs/arch.md']);
});

test('Batch 1 P0-1: executeContextRefreshBatch surfaces applyWorkspaceGovernanceAction warnings', async () => {
  const { app, toasts } = createV25ConsoleHarness({
    applyWorkspaceGovernanceAction: async (wsId, payload) => ({
      workspace_id: wsId,
      applied_kind: payload.kind,
      summary: 'ok',
      warnings: ['OVERRIDE_GUARD 已忽略共享规则覆盖不支持的字段: cwd_scope'],
      governance: {
        workspace_id: wsId,
        governance_policy_revision: 3,
        node_synced_governance_revision: 3,
        pending_sync: false,
        bindings: [],
        effective_policy: null,
        latest_guard_runs: [],
      },
      workspace: { workspace_id: wsId, name: wsId, status: 'IDLE', metadata_version: 2 },
    }),
  });
  app.state.allWorkspaces = [
    { workspace_id: 'WS-WARN', name: 'Warn WS', status: 'IDLE', common_goal: 'g' },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];
  app.state.ctxRefreshWizard.open = true;
  app.state.ctxRefreshWizard.wsId = 'WS-WARN';
  app.state.ctxRefreshWizard.preview = {
    workspace_id: 'WS-WARN',
    metadata_version: 1,
    workspace_status: 'IDLE',
    current_manifest: { tier0_charter_files: [], tier2_index_files: [], feature_context_map: [] },
    proposed_manifest: { tier0_charter_files: [], tier2_index_files: [], feature_context_map: [] },
    unassigned_docs: [],
    stale_doc_hints: [],
    dead_links: [],
    change_summary: [],
    shared_context_hints: [],
    governance_diagnostics: [],
    warnings: [],
    anchor_preview: '',
    anchor_preview_budget: 1600,
  };
  app.state.ctxRefreshWizard.draft = app.buildDraftFromContextRefreshPreview(
    app.state.ctxRefreshWizard.preview,
    app.state.allWorkspaces[0]
  );
  app.state.ctxRefreshWizard.auditJob = {
    job_id: 'CRF-WARN',
    status: 'SUCCEEDED',
    governance_suggestions: [
      {
        suggestion_id: 'GS-01',
        kind: 'OVERRIDE_GUARD',
        target_profile_id: 'rust-workspace',
        rule_id: 'rust-lib-unit',
        summary: 'override test',
        suggested_patch: { timeout_secs: 240, cwd_scope: 'DATA_ROOT' },
      },
    ],
  };
  app.state.ctxRefreshWizard.checklist = {
    manifestSelected: false,
    proposalsSelected: false,
    unassignedSelected: false,
    sharedSelected: false,
    selectedGovIds: new Set(['GS-01']),
    selectedDiagKeys: new Set(),
    selectedDocKeys: new Set(),
    doneKeys: new Set(),
    failedErrors: {},
    runningKey: null,
    runningKeys: new Set(),
  };
  await app.executeContextRefreshBatch();
  assert.ok(
    toasts.some(t => t.isError && String(t.msg || '').includes('cwd_scope')),
    `expected warning toast surfacing ignored field cwd_scope, got: ${JSON.stringify(toasts)}`
  );
});

test('Batch 2 P1-3: ACTIVE cleanup modal promotes CLEAN_TMP_DIR quick action and displays git_reclaimed_bytes', async () => {
  const applyPayloads = [];
  const { app, domById, toasts, dispatchDocEvent } = createV25ConsoleHarness({
    previewWorkspaceStorageCleanup: async wsId => ({
      workspace_id: wsId,
      metadata_version: 5,
      workspace_status: 'ACTIVE',
      scan_source: 'LIVE_NODE',
      can_apply_workspace_file_ops: false,
      workspace_file_ops_blocked_reason: '工作区当前状态为 ACTIVE',
      categories: [
        {
          kind: 'CLEAN_TMP_DIR',
          label: '临时目录 ($TMP_DIR)',
          description: '清理残留',
          item_count: 1,
          file_count: 42,
          total_bytes: 125 * 1024 * 1024,
          destructive: false,
          can_apply: true,
          cache_bytes: 0,
          sample_paths: ['$TMP_DIR'],
        },
        {
          kind: 'COMPACT_WORKSPACE_GIT',
          label: '压缩工作区 Git 仓库 (git gc)',
          description: '压缩 .git 对象库',
          item_count: 1,
          file_count: 1,
          total_bytes: 512 * 1024 * 1024,
          destructive: false,
          can_apply: false,
          blocked_reason: '工作区当前状态为 ACTIVE',
          cache_bytes: 0,
          sample_paths: ['.git/objects'],
        },
      ],
      warnings: [],
    }),
    applyWorkspaceStorageCleanup: async (wsId, payload) => {
      applyPayloads.push({ wsId, payload });
      return {
        workspace_id: wsId,
        metadata_version: 5,
        cleaned_files_count: 0,
        archived_files_count: 0,
        tmp_reclaimed_files: 42,
        tmp_reclaimed_bytes: 125 * 1024 * 1024,
        git_reclaimed_bytes: 200 * 1024 * 1024,
        warnings: [],
      };
    },
  });
  app.state.allWorkspaces = [
    { workspace_id: 'WS-ACTIVE-CLEAN', name: 'Active', status: 'ACTIVE', common_goal: 'g' },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];
  app.state.wsHarvestAuditModalWsId = 'WS-ACTIVE-CLEAN';
  app.state.wsHarvestAuditById['WS-ACTIVE-CLEAN'] = { level: 'HEALTHY', checks: [] };
  await app.loadWorkspaceStorageCleanupPreview('WS-ACTIVE-CLEAN');
  const html = domById.get('harvest-audit-modal-body').innerHTML;
  assert.ok(html.includes('data-harvest-action="cleanup-apply-tmp-now"'), 'must render standalone tmp CTA in ACTIVE state');
  assert.ok(html.includes('立即清理临时目录'));
  assert.ok(html.includes('COMPACT_WORKSPACE_GIT'));

  dispatchDocEvent({
    type: 'click',
    target: {
      getAttribute: k => (k === 'data-harvest-action' ? 'cleanup-apply-tmp-now' : null),
      closest(sel) { return sel === '[data-harvest-action]' ? this : null; },
    },
  });
  await new Promise(r => setTimeout(r, 20));
  assert.equal(applyPayloads.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(applyPayloads[0].payload.categories)), ['CLEAN_TMP_DIR']);
  assert.ok(toasts.some(t => String(t.msg || '').includes('42 文件')));

  // Active state with ONLY CLEAN_TMP_DIR must not show the empty "以下其余类别需工作区空闲后执行" banner.
  app.state.wsStorageCleanupByWs['WS-ACTIVE-CLEAN'] = {
    metadata_version: 5,
    can_apply_workspace_file_ops: false,
    workspace_file_ops_blocked_reason: '工作区处于 ACTIVE 状态',
    categories: [
      { kind: 'CLEAN_TMP_DIR', can_apply: true, file_count: 5, total_bytes: 1024 },
    ],
    warnings: [],
  };
  const tmpOnlyHtml = app.renderHarvestStorageCleanupSectionHtml('WS-ACTIVE-CLEAN', false);
  assert.ok(tmpOnlyHtml.includes('data-harvest-action="cleanup-apply-tmp-now"'));
  assert.ok(!tmpOnlyHtml.includes('以下其余类别需工作区空闲后执行'));
  assert.ok(!tmpOnlyHtml.includes('工作区处于 ACTIVE 状态'));

  // Active state with blocked categories AND no CLEAN_TMP_DIR must still show the blocked banner.
  app.state.wsStorageCleanupByWs['WS-ACTIVE-CLEAN'] = {
    metadata_version: 5,
    can_apply_workspace_file_ops: false,
    workspace_file_ops_blocked_reason: '工作区处于 ACTIVE 状态',
    categories: [
      { kind: 'COMPACT_WORKSPACE_GIT', can_apply: false, total_bytes: 256 * 1024 * 1024 },
    ],
    warnings: [],
  };
  const blockedOnlyHtml = app.renderHarvestStorageCleanupSectionHtml('WS-ACTIVE-CLEAN', false);
  assert.ok(blockedOnlyHtml.includes('工作区处于 ACTIVE 状态'));
  assert.ok(!blockedOnlyHtml.includes('以下其余类别需工作区空闲后执行'));

  // Active state with BOTH CLEAN_TMP_DIR and blocked categories shows the "其余类别" banner.
  app.state.wsStorageCleanupByWs['WS-ACTIVE-CLEAN'] = {
    metadata_version: 5,
    can_apply_workspace_file_ops: false,
    workspace_file_ops_blocked_reason: '工作区处于 ACTIVE 状态',
    categories: [
      { kind: 'CLEAN_TMP_DIR', can_apply: true, file_count: 5, total_bytes: 1024 },
      { kind: 'COMPACT_WORKSPACE_GIT', can_apply: false, total_bytes: 256 * 1024 * 1024 },
    ],
    warnings: [],
  };
  const mixedHtml = app.renderHarvestStorageCleanupSectionHtml('WS-ACTIVE-CLEAN', false);
  assert.ok(mixedHtml.includes('data-harvest-action="cleanup-apply-tmp-now"'));
  assert.ok(mixedHtml.includes('以下其余类别需工作区空闲后执行'));

  // Unified selection apply reports git_reclaimed_bytes when present
  app.state.wsStorageCleanupByWs['WS-ACTIVE-CLEAN'] = {
    metadata_version: 5,
    can_apply_workspace_file_ops: true,
    categories: [
      { kind: 'COMPACT_WORKSPACE_GIT', can_apply: true, total_bytes: 512 * 1024 * 1024 },
    ],
  };
  app.state.wsStorageCleanupSelectionByWs['WS-ACTIVE-CLEAN'] = new Set(['COMPACT_WORKSPACE_GIT']);
  dispatchDocEvent({
    type: 'click',
    target: {
      getAttribute: k => (k === 'data-harvest-action' ? 'cleanup-apply' : null),
      closest(sel) { return sel === '[data-harvest-action]' ? this : null; },
    },
  });
  await new Promise(r => setTimeout(r, 20));
  assert.ok(toasts.some(t => String(t.msg || '').includes('Git 压缩释放')));
});

test('SQUASH_WORKSPACE_GIT_HISTORY renders destructive badge, offline block, and confirms before apply', async () => {
  const applyPayloads = [];
  const { app, dispatchDocEvent } = createV25ConsoleHarness({
    applyWorkspaceStorageCleanup: async (wsId, payload) => {
      applyPayloads.push({ wsId, payload });
      return {
        workspace_id: wsId,
        metadata_version: 2,
        git_reclaimed_bytes: 500 * 1024 * 1024,
        warnings: [],
      };
    },
    previewWorkspaceStorageCleanup: async () => ({
      workspace_id: 'WS-SQ',
      metadata_version: 2,
      can_apply_workspace_file_ops: true,
      categories: [],
      warnings: [],
    }),
  });
  app.state.allWorkspaces = [
    { workspace_id: 'WS-SQ', name: 'Squash', status: 'IDLE', common_goal: 'g' },
  ];
  app.state.workspaces = [...app.state.allWorkspaces];
  app.state.wsHarvestAuditModalWsId = 'WS-SQ';
  app.state.wsStorageCleanupByWs['WS-SQ'] = {
    metadata_version: 2,
    can_apply_workspace_file_ops: true,
    categories: [
      {
        kind: 'SQUASH_WORKSPACE_GIT_HISTORY',
        label: '压实工作区 Git 历史（重建根快照）',
        description: '保留当前 HEAD 全量文件，丢弃旧提交历史',
        item_count: 1,
        file_count: 1,
        total_bytes: 696 * 1024 * 1024,
        destructive: true,
        can_apply: false,
        blocked_reason: '承载节点离线，历史压实需节点在线同步重置本地 .git',
        sample_paths: ['.git/objects/pack'],
      },
    ],
  };
  const offHtml = app.renderHarvestStorageCleanupSectionHtml('WS-SQ', false);
  assert.ok(offHtml.includes('破坏性'));
  assert.ok(offHtml.includes('节点离线'));
  assert.ok(!/\son[a-z]+\s*=/i.test(offHtml), 'zero inline CSP handlers');

  app.state.wsStorageCleanupByWs['WS-SQ'].categories[0].can_apply = true;
  app.state.wsStorageCleanupByWs['WS-SQ'].categories[0].blocked_reason = null;
  app.state.wsStorageCleanupSelectionByWs['WS-SQ'] = new Set(['SQUASH_WORKSPACE_GIT_HISTORY']);
  dispatchDocEvent({
    type: 'click',
    target: {
      getAttribute: k => (k === 'data-harvest-action' ? 'cleanup-apply' : null),
      closest(sel) { return sel === '[data-harvest-action]' ? this : null; },
    },
  });
  await new Promise(r => setTimeout(r, 20));
  assert.equal(applyPayloads.length, 0, 'must wait for confirm modal before squashing');
  assert.equal(typeof app.state.confirmCallback, 'function');
  await app.state.confirmCallback();
  await new Promise(r => setTimeout(r, 20));
  assert.equal(applyPayloads.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(applyPayloads[0].payload.categories)), ['SQUASH_WORKSPACE_GIT_HISTORY']);
});

test('Batch 3 P2-2: getCrwGovDiagActionSpec maps GUARD_HEAVY_DURATION_WARNING timeout_secs step-ups', () => {
  const { app } = createV25ConsoleHarness({});
  app.state.ctxRefreshWizard = { ...(app.state.ctxRefreshWizard || {}), wsId: 'WS-HEAVY' };
  app.state.wsGovernanceById = {
    'WS-HEAVY': {
      effective_policy: {
        guard_rules: [
          { rule_id: 'cargo-test', timeout_secs: 120 },
          { rule_id: 'cargo-test-mid', timeout_secs: 240 },
          { rule_id: 'cargo-test-max', timeout_secs: 600 },
        ],
      },
    },
  };
  const s1 = app.getCrwGovDiagActionSpec({
    code: 'GUARD_HEAVY_DURATION_WARNING',
    profile_id: 'rust-workspace',
    rule_id: 'cargo-test',
    current_timeout_secs: 120,
  });
  assert.equal(s1.kind, 'OVERRIDE_GUARD');
  assert.deepEqual(JSON.parse(JSON.stringify(s1.suggested_patch)), { timeout_secs: 240 });

  // Live governance override takes precedence over stale diagnostic current_timeout_secs.
  app.state.wsGovernanceById['WS-HEAVY'].effective_policy.guard_rules[0].timeout_secs = 360;
  const s1Updated = app.getCrwGovDiagActionSpec({
    code: 'GUARD_HEAVY_DURATION_WARNING',
    profile_id: 'rust-workspace',
    rule_id: 'cargo-test',
    current_timeout_secs: 120,
  });
  assert.deepEqual(JSON.parse(JSON.stringify(s1Updated.suggested_patch)), { timeout_secs: 480 });

  app.state.wsGovernanceById['WS-HEAVY'].effective_policy.guard_rules[0].timeout_secs = 600;
  assert.equal(
    app.getCrwGovDiagActionSpec({
      code: 'GUARD_HEAVY_DURATION_WARNING',
      profile_id: 'rust-workspace',
      rule_id: 'cargo-test',
      current_timeout_secs: 120,
    }),
    null
  );

  const s2 = app.getCrwGovDiagActionSpec({
    code: 'GUARD_HEAVY_DURATION_WARNING',
    profile_id: 'rust-workspace',
    rule_id: 'cargo-test-mid',
  });
  assert.deepEqual(JSON.parse(JSON.stringify(s2.suggested_patch)), { timeout_secs: 360 });

  const s3 = app.getCrwGovDiagActionSpec({
    code: 'GUARD_HEAVY_DURATION_WARNING',
    profile_id: 'rust-workspace',
    rule_id: 'cargo-test-max',
  });
  assert.equal(s3, null);
});
