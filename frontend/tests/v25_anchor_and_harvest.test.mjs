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
      '\n;globalThis.__appHooks = { state, api, draftsMod, openModal, closeModal, loadWorkspaceHarvestAudit, openHarvestAuditModal, splitAcpUserPrompt, summarizeInjectedContextTags, splitAcpAssistantHarvest, renderAcpTurnHarvestDetails, renderAcpTurnCard, renderConsoleOutput, switchConsoleSession, openLiveConsole, ingestSessionUpdate, renderWorkspaceConsoleHarvestAuditPill, renderHarvestAuditModal, openPatchWorkspaceModal, populateContextManifestForm, readContextManifestForm, renderContextDrawer, openContextDrawer, openContextRefreshWizard, renderContextRefreshWizard, closeContextRefreshWizard, validateContextTierWeights, computeContextTierBudgets, formatT2MemoryLine, simulateContextAnchorPreview, validateContextRefreshDraft, assignContextWizardUnassignedDoc, buildDraftFromContextRefreshPreview, buildCanonicalContextManifestPayload, isSafeManifestRelPath, isSafeManifestRelPathOrDir, stripConsolePreviewMarkdown, collectWorkspaceSubSessions, renderConsoleSubSessionsBar };\n'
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

test('context force-refresh 5-step wizard, Manage menu entry, extended manifest preservation, and read-only context drawer', async () => {
  const previewCalls = [];
  const applyCalls = [];
  const patchCalls = [];
  const mockPreview = {
    workspace_id: 'WS-WIZ-1',
    metadata_version: 5,
    workspace_status: 'UNBOUND',
    scan_source: 'GIT_SNAPSHOT',
    effective_mode: 'RULE',
    llm_available: false,
    data_repo_branch: 'master',
    data_hotspots: ['frontend/src/app.js'],
    common_goal: 'Ship 5-step wizard',
    current_manifest: {
      tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [
        {
          feature_key: 'wizard',
          match_keywords: ['wizard'],
          spec_files: [],
          test_commands: ['node frontend/tests/run.mjs'],
          weight: 80,
          locked: false,
        },
      ],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 131072,
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      charter_notes: [],
      pinned_t2_notes: [],
      tier3_archive_files: [],
      locked_paths: ['artifacts/product_spec_and_ui_invariants.md'],
    },
    proposed_manifest: {
      tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [
        {
          feature_key: 'wizard',
          match_keywords: ['wizard'],
          spec_files: [],
          test_commands: ['node frontend/tests/run.mjs'],
          weight: 85,
          locked: false,
        },
      ],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 131072,
      tier_weights: { t0: 100, t1: 85, t2: 50, t3: 10 },
      charter_notes: ['Must keep context drawer read-only'],
      pinned_t2_notes: ['Finish Step 5 frontend verification'],
      tier3_archive_files: ['artifacts/report_old.md'],
      locked_paths: ['artifacts/product_spec_and_ui_invariants.md'],
    },
    tier0_signals: [
      { path: 'artifacts/product_spec_and_ui_invariants.md', exists: true, suggested_tier: 'T0', status: 'KEEP', locked: true, reason: 'locked' },
    ],
    feature_suggestions: [],
    unassigned_docs: [
      { path: 'docs/design_wizard.md', exists: true, suggested_tier: 'T1', status: 'UNASSIGNED', suggested_feature_key: 'wizard', reason: 'matched wizard keyword' },
    ],
    tier2_signals: [],
    tier3_signals: [
      { path: 'artifacts/report_old.md', exists: true, suggested_tier: 'T3', status: 'SUGGESTED', reason: 'historical report' },
    ],
    recent_deliveries: [
      { key: 'TSK-1|ITM-1|main|1|2026-12-12T00:00:00Z', task_id: 'TSK-1', session_key: 'main', turn_count: 1, summary: 'Old superseded turn', suggested_prune: true, reason: '重复同任务交付' },
      { key: 'TSK-2|ITM-2|main|2|2026-12-12T01:00:00Z', task_id: 'TSK-2', session_key: 'main', turn_count: 2, summary: 'Latest verified step', suggested_prune: false },
    ],
    warnings: [],
    scanned_at: '2026-12-12T02:00:00Z',
  };

  const { app, domById, createEl, dispatchDocEvent, toasts } = createV25ConsoleHarness({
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
    previewWorkspaceContextRefresh: async (wsId, body) => {
      previewCalls.push({ wsId, body });
      return mockPreview;
    },
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyCalls.push({ wsId, body });
      return {
        workspace: {
          workspace_id: wsId,
          name: 'Wizard WS',
          status: 'UNBOUND',
          common_goal: body.common_goal || 'Ship 5-step wizard',
          metadata_version: 6,
          context_manifest: body.context_manifest,
        },
        metadata_version: 6,
        agent_sync_status: 'DEFERRED_UNTIL_ACTIVE',
        checkpoint_triggered: false,
        reanchor_scheduled: true,
        pruned_delivery_count: (body.prune_recent_delivery_keys || []).length,
        starter_charter_written: false,
        warnings: [],
        applied_at: '2026-12-12T02:05:00Z',
      };
    },
  });

  const wsObj = {
    workspace_id: 'WS-WIZ-1',
    name: 'Wizard WS',
    status: 'UNBOUND',
    priority: 'P1',
    common_goal: 'Ship 5-step wizard',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 5,
    context_manifest: mockPreview.proposed_manifest,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];

  // 1) Untouched patch form save must preserve v2.6 manifest fields and omit context_manifest when unchanged
  app.openPatchWorkspaceModal('WS-WIZ-1');
  const readBack = app.readContextManifestForm();
  assert.equal(readBack.ok, true);
  assert.deepEqual(Array.from(readBack.manifest.charter_notes), ['Must keep context drawer read-only']);
  assert.equal(readBack.manifest.tier_weights.t1, 85);
  assert.equal(readBack.manifest.feature_context_map[0].weight, 85);
  domById.get('patch-workspace-form').dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(patchCalls.length, 1);
  assert.equal('context_manifest' in patchCalls[0].payload, false);

  // 2) Context drawer overview renders weights, collapsible T0-T3 details & notes strictly read-only (ZERO <button elements in overview card)
  app.state.openCtxWsId = 'WS-WIZ-1';
  app.state.ctxData = {
    workspace_id: 'WS-WIZ-1',
    commit_sha: 'abc123456789',
    context_revision: 12,
    context_json: { ok: true },
    outcomes: {},
    files: [],
  };
  app.state.ctxStates = [];
  app.renderContextDrawer();
  const drawerBodyHtml = domById.get('ctx-drawer-body').innerHTML;
  const overviewStart = drawerBodyHtml.indexOf('id="ctx-drawer-tiered-overview"');
  const overviewEnd = drawerBodyHtml.indexOf('保留策略与清理概况', overviewStart);
  assert.ok(overviewStart > 0 && overviewEnd > overviewStart);
  const overviewHtml = drawerBodyHtml.slice(overviewStart, overviewEnd);
  assert.ok(overviewHtml.includes('metadata v5'));
  assert.ok(overviewHtml.includes('权重 100'));
  assert.ok(overviewHtml.includes('权重 85'));
  assert.ok(overviewHtml.includes('Must keep context drawer read-only'));
  assert.ok(overviewHtml.includes('<details id="ctx-drawer-tiered-details"'));
  assert.ok(overviewHtml.includes('artifacts/product_spec_and_ui_invariants.md'));
  assert.ok(overviewHtml.includes('artifacts/report_old.md'));
  assert.ok(overviewHtml.includes('每 10 轮 / 128 KiB'));
  assert.equal(overviewHtml.includes('<button'), false, 'context drawer overview must stay strictly read-only');
  assert.equal(overviewHtml.includes('<input'), false, 'context drawer overview must stay strictly read-only');
  assert.equal(/\bon[a-z]+\s*=/i.test(overviewHtml), false, 'context drawer overview must stay CSP-safe');
  assert.equal(overviewHtml.includes('强制刷新') && overviewHtml.includes('<button'), false);

  // 3) Trigger wizard from Manage menu button #wc-act-context-refresh
  app.state.liveConsole = { ...app.state.liveConsole, open: true, wsId: 'WS-WIZ-1' };
  domById.get('wc-ws-manage-menu').classList.remove('hidden');
  await domById.get('wc-act-context-refresh').dispatchEvent({ type: 'click' });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(domById.get('wc-ws-manage-menu').classList.contains('hidden'), true);
  assert.equal(previewCalls.length, 1);
  assert.equal(previewCalls[0].wsId, 'WS-WIZ-1');
  assert.equal(domById.get('context-refresh-wizard-modal').classList.contains('hidden'), false);
  assert.ok(domById.get('crw-body').innerHTML.includes('GIT_SNAPSHOT'));

  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  // Navigate to Step 2 and test invalid weight rejection (t1 = 100 >= t0 = 100)
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });
  assert.equal(app.state.ctxRefreshWizard.step, 2);
  const t1WeightInp = createEl('input');
  t1WeightInp.setAttribute('data-crw-weight', 't1');
  t1WeightInp.value = '100';
  modalEl.dispatchEvent({ type: 'input', target: t1WeightInp });
  assert.equal(app.validateContextTierWeights(app.state.ctxRefreshWizard.draft.tierWeights).ok, false);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  assert.equal(app.state.ctxRefreshWizard.step, 2, 'invalid weights must block jumping to step 5');
  assert.ok(toasts.some(t => t.isError && t.msg.includes('严格递减')));

  // Fix weight to valid (t1 = 82)
  t1WeightInp.value = '82';
  modalEl.dispatchEvent({ type: 'input', target: t1WeightInp });
  assert.equal(app.validateContextTierWeights(app.state.ctxRefreshWizard.draft.tierWeights).ok, true);

  // Navigate to Step 3: unassigned docs default to IGNORE before explicit adoption, then assign -> T1:wizard
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  assert.ok(domById.get('crw-body').innerHTML.includes('<option value="IGNORE" selected>'));
  const docSel = createEl('select');
  docSel.setAttribute('data-crw-unassigned-doc', 'docs/design_wizard.md');
  docSel.value = 'T1:wizard';
  modalEl.dispatchEvent({ type: 'change', target: docSel });
  assert.ok(app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('docs/design_wizard.md'));

  // Navigate to Step 4 -> Step 5 -> verify live simulated anchor & submit apply
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  assert.ok(domById.get('crw-body').innerHTML.includes('TSK-1'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  assert.equal(app.state.ctxRefreshWizard.step, 5);
  assert.ok(domById.get('crw-body').innerHTML.includes('[TaskFlow Goal &amp; Contract Anchor]') || domById.get('crw-body').innerHTML.includes('[TaskFlow Goal & Contract Anchor]'));
  assert.ok(domById.get('crw-body').innerHTML.includes('T0 Charter (Weight 100)'));
  assert.ok(domById.get('crw-body').innerHTML.includes('docs/design_wizard.md'));

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-submit') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(applyCalls.length, 1);
  assert.equal(applyCalls[0].body.context_manifest.tier_weights.t1, 82);
  assert.deepEqual(applyCalls[0].body.prune_recent_delivery_keys, ['TSK-1|ITM-1|main|1|2026-12-12T00:00:00Z']);
  assert.ok(domById.get('crw-body').innerHTML.includes('工作区上下文强制刷新已完成'));
  assert.ok(domById.get('crw-body').innerHTML.includes('DEFERRED_UNTIL_ACTIVE'));

  // Escape closes wizard cleanly
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('context-refresh-wizard-modal').classList.contains('hidden'), true);
});

test('context force-refresh wizard closes P1-11..P1-16, P2-1, P2-7..P2-10 hardening checks', async () => {
  const applyPayloads = [];
  let resolveSlowApply = null;
  let getCtxCalls = 0;

  const { app, domById, createEl, dispatchDocEvent, toasts } = createV25ConsoleHarness({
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
    getWorkspaceContext: async () => {
      getCtxCalls += 1;
      return { ok: true };
    },
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 9,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      llm_available: true,
      common_goal: 'Harden context refresh',
      current_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: ['README.md'],
        feature_context_map: [
          {
            feature_key: 'wizard',
            match_keywords: Array.from({ length: 23 }, (_, i) => `kw-${i}`),
            spec_files: ['artifacts/stale.md'],
            test_commands: ['node frontend/tests/run.mjs'],
            weight: 85,
            locked: false,
          },
        ],
        reanchor_turn_interval: 10,
        reanchor_delta_bytes: 131072,
        tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
        charter_notes: [],
        pinned_t2_notes: [],
        tier3_archive_files: [],
        locked_paths: ['artifacts/'],
      },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: ['README.md'],
        feature_context_map: [
          {
            feature_key: 'wizard',
            match_keywords: Array.from({ length: 23 }, (_, i) => `kw-${i}`),
            spec_files: ['artifacts/stale.md'],
            test_commands: ['node frontend/tests/run.mjs'],
            weight: 85,
            locked: false,
          },
        ],
        reanchor_turn_interval: 10,
        reanchor_delta_bytes: 131072,
        tier_weights: { t0: 80, t1: 79, t2: 78, t3: 10 },
        charter_notes: ['Note A', 'Note B'],
        pinned_t2_notes: ['Pinned 1'],
        tier3_archive_files: ['drafts/DRF-1/'],
        locked_paths: ['artifacts/'],
      },
      tier0_signals: [],
      feature_suggestions: [
        {
          entry: { feature_key: 'wizard', weight: 85 },
          trend: '↑ 近期命中',
          stale_spec_files: ['artifacts/stale.md'],
          suggested_spec_files: ['docs/wiz.md'],
          suggested_keywords: ['KW-0', 'new-kw-24', 'overflow-kw-25'],
        },
      ],
      unassigned_docs: [
        {
          path: 'docs/new_wiz.md',
          exists: true,
          suggested_tier: 'T1',
          suggested_feature_key: 'wizard',
          status: 'UNASSIGNED',
          reason: 'Matched wizard keyword',
        },
      ],
      tier2_signals: [],
      tier3_signals: [],
      recent_deliveries: [
        {
          key: 'TSK-1|ITM-1|main|1|2026-12-12T00:00:00Z',
          task_id: 'TSK-1',
          session_key: 'main',
          turn_count: 1,
          summary: 'Valid milestone 1',
          suggested_prune: false,
        },
        {
          key: 'TSK-2|ITM-2|main|2|2026-12-12T00:10:00Z',
          task_id: 'TSK-2',
          session_key: 'main',
          turn_count: 2,
          summary: 'Valid milestone 2',
          suggested_prune: false,
        },
        {
          key: 'TSK-3|ITM-3|main|3|2026-12-12T00:20:00Z',
          task_id: 'TSK-3',
          session_key: 'main',
          turn_count: 3,
          summary: 'Valid milestone 3',
          suggested_prune: false,
        },
        {
          key: 'TSK-4|ITM-4|main|4|2026-12-12T00:30:00Z',
          task_id: 'TSK-4',
          session_key: 'main',
          turn_count: 4,
          summary: 'Valid milestone 4',
          suggested_prune: false,
        },
        {
          key: 'TSK-5|ITM-5|main|5|2026-12-12T00:40:00Z',
          task_id: 'TSK-5',
          session_key: 'main',
          turn_count: 5,
          summary: 'Valid milestone 5',
          suggested_prune: false,
        },
        {
          key: 'TSK-6|ITM-6|main|6|2026-12-12T00:50:00Z',
          task_id: 'TSK-6',
          session_key: 'main',
          turn_count: 6,
          summary: 'Valid milestone 6',
          suggested_prune: false,
        },
        {
          key: 'TSK-9|ITM-9|main|7|2026-12-12T01:00:00Z',
          task_id: 'TSK-9',
          session_key: 'main',
          turn_count: 7,
          summary: 'Old dup',
          suggested_prune: true,
        },
      ],
      warnings: [],
      scanned_at: '2026-12-12T03:00:00Z',
    }),
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyPayloads.push({ wsId, body });
      if (body?.common_goal === 'HOLD_SLOW') {
        return await new Promise(resolve => {
          resolveSlowApply = resolve;
        });
      }
      return {
        workspace: { workspace_id: wsId, name: 'Hardened', status: 'IDLE', metadata_version: 10, common_goal: body.common_goal || 'Harden context refresh', context_manifest: body.context_manifest },
        metadata_version: 10,
        agent_sync_status: 'SYNCED_DEFERRED_CHECKPOINT',
        checkpoint_triggered: false,
        reanchor_scheduled: true,
        pruned_delivery_count: 0,
        starter_charter_written: false,
        warnings: [],
        applied_at: '2026-12-12T03:05:00Z',
      };
    },
  });

  // P2-10: strict boolean/null/'' rejection & patchInitialManifestExtras cleared on closeModal
  assert.equal(app.validateContextTierWeights({ t0: true, t1: 80, t2: 50, t3: 10 }).ok, false);
  assert.equal(app.validateContextTierWeights({ t0: 100, t1: null, t2: '', t3: false }).ok, false);
  assert.equal(app.isSafeManifestRelPath(' .git/config'), false);
  assert.equal(app.isSafeManifestRelPath('./README.md'), false);
  assert.equal(app.isSafeManifestRelPathOrDir('drafts/DRF-1/'), true);
  assert.equal(app.isSafeManifestRelPathOrDir('.taskflow/'), false);

  const wsObj = {
    workspace_id: 'WS-HARDEN-FE',
    name: 'Hardened FE',
    status: 'IDLE',
    priority: 'P1',
    common_goal: 'Harden context refresh',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 9,
    context_manifest: {
      tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      charter_notes: ['Preserve'],
    },
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];
  app.openPatchWorkspaceModal('WS-HARDEN-FE');
  assert.ok(app.state.patchInitialManifestExtras);
  app.closeModal('patch-workspace-modal');
  assert.equal(app.state.patchInitialManifestExtras, null);

  // P2-1: budget parity + simulator <= 1600 chars with [Harvest Contract]
  const custB = app.computeContextTierBudgets({ t0: 80, t1: 79, t2: 78, t3: 10 });
  assert.ok(custB.t0Max >= 400 && custB.t0Max <= 620);
  assert.ok(custB.t2Max >= 350, `expected custom high T2 budget >= 350, got ${custB.t2Max}`);
  assert.ok(custB.t1Max >= 200);

  await app.openContextRefreshWizard('WS-HARDEN-FE');
  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  // P2-7: mode switch re-renders Step 1 with hint
  const llmRadio = createEl('input');
  llmRadio.name = 'crw-mode';
  llmRadio.value = 'LLM';
  modalEl.dispatchEvent({ type: 'change', target: llmRadio });
  assert.ok(domById.get('crw-body').innerHTML.includes('重新扫描盘面'));

  // P1-16: quick-reanchor sends empty prune keys & rebuild_t2_memory=false + expected_metadata_version
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('quick-reanchor') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(applyPayloads.length, 1);
  assert.equal(applyPayloads[0].body.reanchor_only, true);
  assert.equal(applyPayloads[0].body.rebuild_t2_memory, false);
  assert.deepEqual(Array.from(applyPayloads[0].body.prune_recent_delivery_keys), []);
  assert.equal(applyPayloads[0].body.expected_metadata_version, 9);

  // Reopen cleanly for Step 2..5 checks
  await app.openContextRefreshWizard('WS-HARDEN-FE');
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });

  // P1-14: directory lock 'artifacts/' unlocked via toggle-lock on child path
  assert.ok(domById.get('crw-body').innerHTML.includes('已锁定'));
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('toggle-lock', { 'data-crw-path': 'artifacts/product_spec_and_ui_invariants.md' }),
  });
  assert.deepEqual(Array.from(app.state.ctxRefreshWizard.draft.lockedPaths), []);

  // P1-16: emoji 120-codepoint safe truncation + control char & duplicate note rejection
  const noteInp = createEl('input', 'crw-add-charter-note-inp');
  domById.set('crw-add-charter-note-inp', noteInp);
  noteInp.value = '🚀'.repeat(125);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('add-charter-note') });
  const addedEmoji = app.state.ctxRefreshWizard.draft.charterNotes.at(-1);
  assert.equal(Array.from(addedEmoji).length, 120);
  assert.equal(addedEmoji.includes('\uFFFD'), false);

  noteInp.value = 'note a';
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('add-charter-note') });
  assert.ok(toasts.some(t => t.isError && t.msg.includes('重复')));

  // Step 3 checks: P1-15 feature keyword suggestion cap=24 & dedup + counter badge; P1-11 adopt-all & feature_key rename
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  assert.ok(domById.get('crw-body').innerHTML.includes('23/24'));
  assert.ok(domById.get('crw-body').innerHTML.includes('推荐关键词:'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-feature-suggestions', { 'data-crw-idx': '0' }) });
  const wizardKws = app.state.ctxRefreshWizard.draft.features[0].match_keywords;
  assert.equal(wizardKws.length, 24, 'keywords capped at MAX_MANIFEST_FEATURE_KEYWORDS=24');
  assert.ok(wizardKws.includes('new-kw-24'));
  assert.equal(wizardKws.includes('overflow-kw-25'), false);
  assert.ok(domById.get('crw-body').innerHTML.includes('24/24'));
  assert.ok(domById.get('crw-body').innerHTML.includes('已达上限'));

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-all-unassigned') });
  assert.equal(app.state.ctxRefreshWizard.draft.unassignedDecisions.get('docs/new_wiz.md'), 'T1:wizard');

  const fkInp = createEl('input');
  fkInp.setAttribute('data-crw-feat-idx', '0');
  fkInp.setAttribute('data-crw-feat-field', 'feature_key');
  fkInp.value = 'wizard-v2';
  modalEl.dispatchEvent({ type: 'input', target: fkInp });
  modalEl.dispatchEvent({ type: 'change', target: fkInp });
  assert.equal(app.state.ctxRefreshWizard.draft.unassignedDecisions.get('docs/new_wiz.md'), 'T1:wizard-v2');

  // P1-13: decimal feature weight rejected cleanly instead of defaulting to 80
  const fwInp = createEl('input');
  fwInp.setAttribute('data-crw-feat-idx', '0');
  fwInp.setAttribute('data-crw-feat-field', 'weight');
  fwInp.value = '80.5';
  modalEl.dispatchEvent({ type: 'input', target: fwInp });
  assert.equal(app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft).ok, false);
  fwInp.value = '88';
  modalEl.dispatchEvent({ type: 'input', target: fwInp });

  // P1-13: empty reanchor-turns & invalid reanchor-kb preserve raw text & fail validation
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const step4Html = domById.get('crw-body').innerHTML;
  assert.ok(step4Html.includes('同步清理空摘要与重复交付记忆（按任务+摘要去重）'));
  assert.equal(step4Html.includes('按 task_id 重建'), false);
  assert.ok(step4Html.includes('保留') && step4Html.includes('将裁剪删除'));

  // Quick action: keep recent 5 valid entries (drops TSK-1 & suggested_prune TSK-9)
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('prune-deliveries-keep-recent', { 'data-crw-keep': '5' }) });
  assert.deepEqual(
    Array.from(app.state.ctxRefreshWizard.draft.prunedDeliveryKeys).sort(),
    ['TSK-1|ITM-1|main|1|2026-12-12T00:00:00Z', 'TSK-9|ITM-9|main|7|2026-12-12T01:00:00Z']
  );

  // Quick action: keep all (none pruned), then back to suggested
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('prune-deliveries-none') });
  assert.equal(app.state.ctxRefreshWizard.draft.prunedDeliveryKeys.size, 0);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('prune-deliveries-suggested') });
  assert.deepEqual(
    Array.from(app.state.ctxRefreshWizard.draft.prunedDeliveryKeys),
    ['TSK-9|ITM-9|main|7|2026-12-12T01:00:00Z']
  );

  // If ALL 7 deliveries are checked for pruning, Step 5 warns clearly about Recent: none; unchecking hides warning
  for (let i = 1; i <= 6; i++) {
    const chk = createEl('input');
    chk.type = 'checkbox';
    chk.checked = true;
    chk.setAttribute('data-crw-delivery-prune', `TSK-${i}|ITM-${i}|main|${i}|2026-12-12T00:${String((i - 1) * 10).padStart(2, '0')}:00Z`);
    modalEl.dispatchEvent({ type: 'change', target: chk });
  }
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  assert.ok(domById.get('crw-body').innerHTML.includes('crw-empty-recent-warning'));
  assert.ok(domById.get('crw-body').innerHTML.includes('Recent: none'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('prune-deliveries-suggested') });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  assert.equal(domById.get('crw-body').innerHTML.includes('crw-empty-recent-warning'), false);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const turnsInp = createEl('input');
  turnsInp.setAttribute('data-crw-bind', 'reanchor-turns');
  turnsInp.value = '';
  modalEl.dispatchEvent({ type: 'input', target: turnsInp });
  assert.equal(app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft).ok, false);
  turnsInp.value = '10';
  modalEl.dispatchEvent({ type: 'input', target: turnsInp });

  const kbInp = createEl('input');
  kbInp.setAttribute('data-crw-bind', 'reanchor-kb');
  kbInp.value = 'bad-kb';
  modalEl.dispatchEvent({ type: 'input', target: kbInp });
  assert.equal(app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft).ok, false);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  assert.ok(domById.get('crw-body').innerHTML.includes('bad-kb'), 'invalid kb raw text must survive re-render');
  kbInp.value = '128';
  modalEl.dispatchEvent({ type: 'input', target: kbInp });

  // Simulator <= 1600 & contains [Harvest Contract]
  const sim = app.simulateContextAnchorPreview(app.state.ctxRefreshWizard.draft, { recent_deliveries: [] }, wsObj);
  assert.ok(Array.from(sim).length <= 1600);
  assert.ok(sim.includes('[Harvest Contract]'));

  // Neutral project-agnostic T0 default omits TaskFlow-specific invariants when tier0Files is empty and createStarterCharter is false
  const neutralSim = app.simulateContextAnchorPreview(
    {
      commonGoal: 'Generic Go Service',
      tier0Files: [],
      tier2Files: ['README.md'],
      createStarterCharter: false,
      charterNotes: [],
      pinnedT2Notes: [],
      features: [],
      tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 },
    },
    { recent_deliveries: [] },
    wsObj
  );
  assert.equal(neutralSim.includes('artifacts/product_spec_and_ui_invariants.md'), false);
  assert.equal(neutralSim.includes('queue/preview UI invariants'), false);
  assert.ok(neutralSim.includes('| Rules: no silent violation of workspace architecture, secret redaction, three-dir isolation, or manual draft completion.'));

  // P1-12 & P2-9: submitting blocks Escape close; forced mid-flight close still syncs state & re-renders open Context Drawer without double-fetching
  app.state.ctxRefreshWizard.draft.commonGoal = 'HOLD_SLOW';
  app.state.openCtxWsId = 'WS-HARDEN-FE';
  app.state.ctxData = { workspace_id: 'WS-HARDEN-FE', commit_sha: 'abc', context_revision: 1, context_json: {}, outcomes: {}, files: [], selected_file: 'README.md' };
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  const submitP = modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-submit') });
  assert.equal(domById.get('crw-close-btn').disabled, true);
  dispatchDocEvent({ type: 'keydown', key: 'Escape' });
  assert.equal(domById.get('context-refresh-wizard-modal').classList.contains('hidden'), false, 'Escape must not close while submitting');

  app.closeContextRefreshWizard({ force: true });
  resolveSlowApply({
    workspace: { ...wsObj, metadata_version: 10, common_goal: 'Synced After Force Close' },
    metadata_version: 10,
    agent_sync_status: 'SYNCED_DEFERRED_CHECKPOINT',
    checkpoint_triggered: false,
    reanchor_scheduled: true,
    pruned_delivery_count: 0,
    starter_charter_written: false,
    warnings: [],
    applied_at: '2026-12-12T03:06:00Z',
  });
  await submitP;
  await new Promise(r => setTimeout(r, 15));
  assert.equal(app.state.workspaces[0].metadata_version, 10, 'workspace cache must still update even after forced close');
  assert.equal(getCtxCalls, 0, 'open context drawer must refresh via renderContextDrawer without re-fetching');
});

test('simulateContextAnchorPreview aligns T2 index packing & newest-first order and Step 3 batch-adopts feature suggestions', async () => {
  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 5,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'LLM',
      llm_available: true,
      common_goal: 'Deliver TaskFlow cleanly',
      current_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: [
          'README.md',
          'artifacts/delivery_status_and_release_checklist.md',
          'artifacts/acp_workspace_model_effort_evaluation.md',
          'docs/taskflow_system_design_v1.0.md',
          'docs/taskflow_system_design.md',
        ],
        feature_context_map: [
          {
            feature_key: 'feat-a',
            match_keywords: Array.from({ length: 23 }, (_, i) => `k-${i}`),
            spec_files: ['artifacts/dead_link.md'],
            test_commands: ['cargo test -p taskflow-agent-mods --lib'],
            weight: 90,
          },
          {
            feature_key: 'feat-b',
            match_keywords: ['wizard'],
            spec_files: ['docs/wiz_old.md'],
            test_commands: ['node frontend/tests/run.mjs'],
            weight: 85,
          },
          {
            feature_key: 'feat-clean',
            match_keywords: ['already-synced'],
            spec_files: ['docs/already.md'],
            test_commands: [],
            weight: 80,
          },
        ],
        tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: [
          'README.md',
          'artifacts/delivery_status_and_release_checklist.md',
          'artifacts/acp_workspace_model_effort_evaluation.md',
          'docs/taskflow_system_design_v1.0.md',
          'docs/taskflow_system_design.md',
        ],
        feature_context_map: [
          {
            feature_key: 'feat-a',
            match_keywords: Array.from({ length: 23 }, (_, i) => `k-${i}`),
            spec_files: ['artifacts/dead_link.md'],
            test_commands: ['cargo test -p taskflow-agent-mods --lib'],
            weight: 90,
          },
          {
            feature_key: 'feat-b',
            match_keywords: ['wizard'],
            spec_files: ['docs/wiz_old.md'],
            test_commands: ['node frontend/tests/run.mjs'],
            weight: 85,
          },
          {
            feature_key: 'feat-clean',
            match_keywords: ['already-synced'],
            spec_files: ['docs/already.md'],
            test_commands: [],
            weight: 80,
          },
        ],
        tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      },
      tier0_signals: [],
      feature_suggestions: [
        {
          entry: { feature_key: 'feat-a', weight: 90 },
          stale_spec_files: ['artifacts/dead_link.md'],
          suggested_spec_files: ['docs/feat_a_new.md'],
          suggested_keywords: ['K-0', 'k-24-fit', 'k-25-drop'],
        },
        {
          entry: { feature_key: 'feat-b', weight: 85 },
          stale_spec_files: [],
          suggested_spec_files: ['docs/feat_b_new.md'],
          suggested_keywords: ['batch', 'Wizard'],
        },
        {
          entry: { feature_key: 'feat-clean', weight: 80 },
          stale_spec_files: [],
          suggested_spec_files: ['docs/already.md'],
          suggested_keywords: ['ALREADY-SYNCED'],
        },
      ],
      unassigned_docs: [],
      tier2_signals: [],
      tier3_signals: [],
      recent_deliveries: [
        { key: 'k0', task_id: 'TSK-0', summary: 'Oldest entry dropped cleanly', open_items: [] },
        { key: 'k0a', task_id: 'TSK-0A', summary: 'Fifth newest kept milestone A', open_items: [] },
        { key: 'k0b', task_id: 'TSK-0B', summary: 'Fourth newest kept milestone B', open_items: [] },
        { key: 'k1', task_id: 'TSK-1', summary: 'Turn 170 earlier milestone summary', open_items: ['gap-1'] },
        { key: 'k2', task_id: 'TSK-2', summary: 'Turn 171 intermediate summary', open_items: [] },
        { key: 'k3', task_id: 'TSK-3', summary: `Turn 172 latest live audit milestone ${'Z'.repeat(80)}`, open_items: ['gap-a', 'gap-b'] },
        { key: 'k4', task_id: 'TSK-4', summary: '   ', open_items: ['blank-ignored'] },
      ],
      warnings: [],
      scanned_at: '2026-12-13T03:00:00Z',
    }),
  });

  const wsObj = {
    workspace_id: 'WS-T2-PACK',
    name: 'T2 Pack',
    status: 'IDLE',
    common_goal: 'Deliver TaskFlow cleanly',
    metadata_version: 5,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];
  await app.openContextRefreshWizard('WS-T2-PACK');

  // 1. Simulator produces packed Index ,+N and newest-first Recent with 72-char clip & open=N
  const sim = app.simulateContextAnchorPreview(
    app.state.ctxRefreshWizard.draft,
    app.state.ctxRefreshWizard.preview,
    wsObj
  );
  assert.ok(Array.from(sim).length <= 1600);
  const t2Line = sim.split('\n').find(l => l.startsWith('[T2 Memory'));
  assert.ok(t2Line, `missing T2 line in ${sim}`);
  assert.ok(t2Line.includes(',+'), `expected packed Index,+N in ${t2Line}`);
  const pLatest = t2Line.indexOf('TSK-3:');
  const pMid = t2Line.indexOf('TSK-2:');
  assert.ok(pLatest > 0, `expected newest TSK-3 in ${t2Line}`);
  assert.ok(pMid === -1 || pLatest < pMid, `newest TSK-3 must precede TSK-2: ${t2Line}`);
  assert.equal(t2Line.includes('TSK-0:'), false);
  assert.equal(t2Line.includes('TSK-4:'), false);
  assert.ok(t2Line.includes('(open=2)') || t2Line.includes('Turn 172 latest'));

  // Even under T0+T1 saturation + pinned notes, newest TSK-3 survives
  const satDraft = {
    ...app.state.ctxRefreshWizard.draft,
    commonGoal: 'Long core project goal '.repeat(20),
    charterNotes: ['Redline A must stay intact', 'Redline B must stay intact'],
    pinnedT2Notes: ['Sprint sprint note A long text', 'Sprint note B long text'],
  };
  const simSat = app.simulateContextAnchorPreview(satDraft, app.state.ctxRefreshWizard.preview, wsObj);
  assert.ok(Array.from(simSat).length <= 1600);
  const t2Sat = simSat.split('\n').find(l => l.startsWith('[T2 Memory'));
  assert.ok(t2Sat && t2Sat.includes('TSK-3:'), `saturated simulator must preserve TSK-3: ${t2Sat}`);

  // 2. Step 3 shows batch adopt button with exact pending feature count (2), applies all respecting caps & dedup, and hides afterward
  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  const step3Before = domById.get('crw-body').innerHTML;
  assert.ok(step3Before.includes('data-crw-action="apply-all-feature-suggestions"'));
  assert.ok(step3Before.includes('一键采纳全部特性建议 (2)'));

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-all-feature-suggestions') });
  const featuresAfter = app.state.ctxRefreshWizard.draft.features;
  assert.equal(app.state.ctxRefreshWizard.draft.dirty, true);
  assert.deepEqual(Array.from(featuresAfter[0].spec_files), ['docs/feat_a_new.md']);
  assert.equal(featuresAfter[0].match_keywords.length, 24);
  assert.ok(featuresAfter[0].match_keywords.includes('k-24-fit'));
  assert.equal(featuresAfter[0].match_keywords.includes('k-25-drop'), false);
  assert.deepEqual(Array.from(featuresAfter[1].spec_files), ['docs/wiz_old.md', 'docs/feat_b_new.md']);
  assert.deepEqual(Array.from(featuresAfter[1].match_keywords), ['wizard', 'batch']);
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('2 项特性建议')));

  const step3After = domById.get('crw-body').innerHTML;
  assert.equal(step3After.includes('apply-all-feature-suggestions'), false);
});

test('Step 2 blocks redundant starter charter when T0 exists (allowing when empty) and Step 4 warns & demotes bloated T2 to T3', async () => {
  const applyPayloads = [];
  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    previewWorkspaceContextRefresh: async wsId => ({
      workspace_id: wsId,
      metadata_version: 6,
      workspace_status: 'IDLE',
      scan_source: 'LIVE_NODE',
      effective_mode: 'RULE',
      llm_available: true,
      common_goal: 'Test starter guard and T2 demote',
      current_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: [
          'README.md',
          'artifacts/delivery_status_and_release_checklist.md',
          'artifacts/acp_workspace_model_effort_evaluation.md',
          'docs/design_v1.3_online_update.md',
          'docs/DEPLOYMENT.md',
        ],
        tier3_archive_files: ['docs/design_v1.3_online_update.md'],
        feature_context_map: [],
        tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      },
      proposed_manifest: {
        tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
        tier2_index_files: [
          'README.md',
          'artifacts/delivery_status_and_release_checklist.md',
          'artifacts/acp_workspace_model_effort_evaluation.md',
          'docs/design_v1.3_online_update.md',
          'docs/DEPLOYMENT.md',
        ],
        tier3_archive_files: ['docs/design_v1.3_online_update.md'],
        feature_context_map: [],
        tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      },
      tier0_signals: [{ path: 'artifacts/product_spec_and_ui_invariants.md', exists: true, status: 'KEEP' }],
      feature_suggestions: [],
      unassigned_docs: [],
      tier2_signals: [
        { path: 'README.md', exists: true, suggested_tier: 'T2', status: 'KEEP', reason: '既有索引' },
        { path: 'artifacts/delivery_status_and_release_checklist.md', exists: true, suggested_tier: 'T2', status: 'KEEP', reason: '既有索引' },
        { path: 'artifacts/acp_workspace_model_effort_evaluation.md', exists: true, suggested_tier: 'T3', status: 'DEMOTE_T3', reason: '历史评估报告，建议归档至 T3' },
        { path: 'docs/design_v1.3_online_update.md', exists: true, suggested_tier: 'T3', status: 'DEMOTE_T3', reason: '历史 v1.x 旧版设计文档' },
        { path: 'docs/DEPLOYMENT.md', exists: true, suggested_tier: 'T2', status: 'KEEP', reason: '既有索引' },
      ],
      tier3_signals: [],
      recent_deliveries: [],
      warnings: [],
      scanned_at: '2026-12-13T04:15:00Z',
    }),
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyPayloads.push({ wsId, body });
      return {
        workspace: { workspace_id: wsId, name: 'Hardened', status: 'IDLE', metadata_version: 7, common_goal: body.common_goal, context_manifest: body.context_manifest },
        metadata_version: 7,
        agent_sync_status: 'SYNCED',
        checkpoint_triggered: true,
        reanchor_scheduled: true,
        pruned_delivery_count: 0,
        starter_charter_written: body.create_starter_charter,
        warnings: [],
        applied_at: '2026-12-13T04:16:00Z',
      };
    },
  });

  const wsObj = {
    workspace_id: 'WS-HARDEN-AD',
    name: 'Harden AD',
    status: 'IDLE',
    common_goal: 'Test starter guard and T2 demote',
    metadata_version: 6,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];
  await app.openContextRefreshWizard('WS-HARDEN-AD');

  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  // Step 4: bloated T2 (5 entries, 2 DEMOTE_T3) shows warning & batch demote + single-row demote
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const step4Before = domById.get('crw-body').innerHTML;
  assert.ok(step4Before.includes('id="crw-t2-bloat-warning"'));
  assert.ok(step4Before.includes('一键降级至 T3 (2)'));
  assert.ok(step4Before.includes('建议降级 T3'));

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('demote-all-t2-suggested') });
  assert.deepEqual(
    Array.from(app.state.ctxRefreshWizard.draft.tier2Files),
    ['README.md', 'artifacts/delivery_status_and_release_checklist.md', 'docs/DEPLOYMENT.md']
  );
  // Deduplicates docs/design_v1.3_online_update.md already present in tier3Files while adding evaluation doc
  assert.deepEqual(
    Array.from(app.state.ctxRefreshWizard.draft.tier3Files),
    ['docs/design_v1.3_online_update.md', 'artifacts/acp_workspace_model_effort_evaluation.md']
  );
  assert.equal(domById.get('crw-body').innerHTML.includes('crw-t2-bloat-warning'), false);

  // Single-row demote moves docs/DEPLOYMENT.md -> T3 as well
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('demote-tier2-to-t3', { 'data-crw-idx': '2' }) });
  assert.deepEqual(
    Array.from(app.state.ctxRefreshWizard.draft.tier2Files),
    ['README.md', 'artifacts/delivery_status_and_release_checklist.md']
  );
  assert.ok(app.state.ctxRefreshWizard.draft.tier3Files.includes('docs/DEPLOYMENT.md'));
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('降级至 T3')));

  // Step 2: when existing valid T0 exists, starter charter checkbox is disabled & cannot be forced true
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });
  const step2LockedHtml = domById.get('crw-body').innerHTML;
  assert.ok(step2LockedHtml.includes('id="crw-starter-charter-chk" type="checkbox"  disabled') || step2LockedHtml.includes('已有 T0 宪法文档，仅空白工作区需生成样板'));
  const starterChk = createEl('input', 'crw-starter-charter-chk');
  starterChk.type = 'checkbox';
  starterChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: starterChk });
  assert.equal(app.state.ctxRefreshWizard.draft.createStarterCharter, false);

  // Removing existing T0 re-enables starter charter checkbox and previews artifacts/charter.md WYSIWYG in Step 5
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-tier0', { 'data-crw-idx': '0' }) });
  assert.equal(app.state.ctxRefreshWizard.draft.tier0Files.length, 0);
  const step2EmptyHtml = domById.get('crw-body').innerHTML;
  assert.equal(step2EmptyHtml.includes('已有 T0 宪法文档，仅空白工作区需生成样板'), false);
  starterChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: starterChk });
  assert.equal(app.state.ctxRefreshWizard.draft.createStarterCharter, true);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  const step5Html = domById.get('crw-body').innerHTML;
  assert.ok(step5Html.includes('提交时新建 charter.md'));
  assert.ok(step5Html.includes('Must obey: artifacts/charter.md'));

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-submit') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(applyPayloads.length, 1);
  assert.equal(applyPayloads[0].body.create_starter_charter, true);
});

test('Option A: [TaskFlow T1 Focus Switch] preamble, path_prefixes/auto-cal/drift_hints round-trip, Step 3 new proposals & elastic anchor', async () => {
  const patchPayloads = [];
  const applyPayloads = [];
  const previewObj = {
    workspace_id: 'WS-OPT-A',
    metadata_version: 7,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    llm_available: false,
    common_goal: 'Deliver Option A cleanly',
    current_manifest: {
      tier0_charter_files: ['artifacts/t0.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [
        {
          feature_key: 'existing-feat',
          match_keywords: ['workspace', 'routing'],
          spec_files: ['artifacts/t0.md', 'README.md', 'docs/existing.md'],
          test_commands: ['cargo test -p taskflow-agent-mods --lib'],
          path_prefixes: ['crates/taskflow-agent-mods/src'],
          weight: 88,
        },
      ],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      last_refreshed_at: '2026-12-15T13:00:00Z',
      last_refresh_mode: 'RULE',
      last_auto_calibrated_at: '2026-12-15T14:00:00Z',
      drift_hints: ['连续 3 轮未命中任何 T1 特性，建议补充关键词或新建特性'],
    },
    proposed_manifest: {
      tier0_charter_files: ['artifacts/t0.md'],
      tier2_index_files: ['README.md'],
      feature_context_map: [
        {
          feature_key: 'existing-feat',
          match_keywords: ['workspace', 'routing'],
          spec_files: ['artifacts/t0.md', 'README.md', 'docs/existing.md'],
          test_commands: ['cargo test -p taskflow-agent-mods --lib'],
          path_prefixes: ['crates/taskflow-agent-mods/src'],
          weight: 88,
        },
      ],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      last_refreshed_at: '2026-12-15T13:00:00Z',
      last_refresh_mode: 'RULE',
      last_auto_calibrated_at: '2026-12-15T14:00:00Z',
      drift_hints: ['连续 3 轮未命中任何 T1 特性，建议补充关键词或新建特性'],
    },
    tier0_signals: [],
    feature_suggestions: [
      {
        entry: {
          feature_key: 'existing-feat',
          weight: 88,
          path_prefixes: ['crates/taskflow-agent-mods/src'],
        },
        stale_spec_files: [],
        duplicate_tier_specs: ['artifacts/t0.md', 'README.md'],
        noisy_keywords: ['workspace'],
        suggested_spec_files: ['docs/tunnel.md'],
        suggested_keywords: ['tunnel'],
        is_new_proposal: false,
      },
      {
        entry: {
          feature_key: 'new-subsys',
          match_keywords: ['subsys', 'sched'],
          spec_files: ['docs/new_subsys.md'],
          test_commands: [],
          path_prefixes: ['crates/new/src'],
          weight: 78,
        },
        trend: '✨ 建议新建特性',
        missing_guard: true,
        is_new_proposal: true,
      },
    ],
    unassigned_docs: [
      {
        path: 'docs/orphan_guide.md',
        exists: true,
        size_bytes: 512,
        suggested_tier: 'T1',
        suggested_feature_key: 'existing-feat',
        title_excerpt: 'Orphan Subsystem Architecture Guide',
        reason: '未绑定到任何分层',
      },
    ],
    tier2_signals: [],
    tier3_signals: [],
    recent_deliveries: [
      {
        key: 'k-old',
        task_id: 'TSK-OLD',
        summary: 'Earlier delivery summary that should fit only if whole entry fits',
        open_items: [],
      },
      {
        key: 'k-new',
        task_id: 'TSK-NEW',
        summary: 'Delivered tunnel retry & context calibration',
        open_items: ['[P2] minor cosmetic note', 'INFO: optional followup', 'P1: blocking regression'],
      },
    ],
    warnings: [],
    scanned_at: '2026-12-15T14:05:00Z',
  };

  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    patchWorkspace: async (wsId, body) => {
      patchPayloads.push({ wsId, body });
      return { workspace_id: wsId, ...body };
    },
    putWorkspaceGovernanceBindings: async () => {
      throw new Error('simulated gov sync error');
    },
    getWorkspaceGovernance: async wsId => ({
      workspace_id: wsId,
      governance_policy_revision: 1,
      bindings: [],
    }),
    listGovernanceProfiles: async () => [],
    previewWorkspaceContextRefresh: async () => previewObj,
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyPayloads.push({ wsId, body });
      return {
        workspace: { workspace_id: wsId, name: 'OptA', status: 'IDLE', metadata_version: 8, context_manifest: body.context_manifest },
        metadata_version: 8,
        agent_sync_status: 'SYNCED',
        checkpoint_triggered: false,
        reanchor_scheduled: true,
        pruned_delivery_count: 0,
        starter_charter_written: false,
        warnings: [],
        applied_at: '2026-12-15T14:10:00Z',
      };
    },
  });

  // 1) [TaskFlow T1 Focus Switch] preamble stripping & tag recognition
  const microPrompt = '[TaskFlow T1 Focus Switch]\nSwitched active T1 focus -> existing-feat\n\n[Current Instruction]\nContinue Step 2';
  const parsedMicro = app.splitAcpUserPrompt(microPrompt, '');
  assert.equal(parsedMicro.userText, 'Continue Step 2');
  assert.match(parsedMicro.systemContext, /\[TaskFlow T1 Focus Switch\]/);
  const microTags = app.summarizeInjectedContextTags(parsedMicro.systemContext);
  assert.deepEqual(Array.from(microTags), ['T1 特性切换']);

  // 1b) Continuation policy micro-anchor carrying [T0 Policy] / [Harvest Contract] emits distinct tag
  const contPolicyPrompt = '[TaskFlow T1 Focus Switch]\n[T0 Policy (rev=4)] SelfCheck: run guards\n[T1 Scope (Weight 80)] Features: existing-feat | RetryGuards: rust-clippy\n[Harvest Contract] End with ```taskflow-harvest JSON (scope: include TSK-1, goal_alignment, change_kind, deliverables.data_repo_commit clean hex/null, open_items[] technical P0/P1 gaps only, review_verdict + severity_counts).\n\n[Current Instruction]\n1 + 2';
  const parsedContPolicy = app.splitAcpUserPrompt(contPolicyPrompt, '');
  assert.equal(parsedContPolicy.userText, '1 + 2');
  const contTags = app.summarizeInjectedContextTags(parsedContPolicy.systemContext);
  assert.deepEqual(Array.from(contTags), ['续轮规程锚点']);

  // 2) Canonical serialization omits empty optional Option A keys and keeps populated ones
  const bareCanonical = app.buildCanonicalContextManifestPayload({
    tier0_charter_files: ['artifacts/t0.md'],
    tier2_index_files: ['README.md'],
    feature_context_map: [{ feature_key: 'core', match_keywords: ['core'], spec_files: [], test_commands: [], weight: 80 }],
    reanchor_turn_interval: 10,
    reanchor_delta_bytes: 131072,
  });
  assert.equal('last_auto_calibrated_at' in bareCanonical, false);
  assert.equal('drift_hints' in bareCanonical, false);
  assert.equal('path_prefixes' in bareCanonical.feature_context_map[0], false);

  // 3) Patch modal path_prefixes validation + preservation of auto-calibration metadata + read-only drawer rendering
  const wsObj = {
    workspace_id: 'WS-OPT-A',
    name: 'OptA',
    status: 'UNBOUND',
    priority: 'P1',
    common_goal: 'Deliver Option A cleanly',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 7,
    context_manifest: previewObj.current_manifest,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];

  app.openPatchWorkspaceModal('WS-OPT-A');
  const featuresListEl = domById.get('pm-ctx-features-list');
  assert.ok(featuresListEl.innerHTML.includes('data-ctx-field="path_prefixes"'));
  assert.ok(featuresListEl.innerHTML.includes('crates/taskflow-agent-mods/src'));
  const okPatch = app.readContextManifestForm();
  assert.equal(okPatch.ok, true);
  assert.deepEqual(Array.from(okPatch.manifest.feature_context_map[0].path_prefixes), ['crates/taskflow-agent-mods/src']);
  assert.equal(okPatch.manifest.last_auto_calibrated_at, '2026-12-15T14:00:00Z');
  assert.deepEqual(Array.from(okPatch.manifest.drift_hints), ['连续 3 轮未命中任何 T1 特性，建议补充关键词或新建特性']);

  featuresListEl._ctxRows[0]._fields.path_prefixes.value = '../escape';
  const badPatch = app.readContextManifestForm();
  assert.equal(badPatch.ok, false);
  assert.ok(badPatch.error.includes('越界'));

  app.state.openCtxWsId = 'WS-OPT-A';
  app.state.ctxData = { workspace_id: 'WS-OPT-A', commit_sha: 'deadbeef', context_revision: 7, context_json: {}, outcomes: {}, files: [] };
  app.state.ctxStates = [];
  app.renderContextDrawer();
  const drawerHtml = domById.get('ctx-drawer-body').innerHTML;
  const ovStart = drawerHtml.indexOf('id="ctx-drawer-tiered-overview"');
  const ovEnd = drawerHtml.indexOf('保留策略与清理概况', ovStart);
  const ovHtml = drawerHtml.slice(ovStart, ovEnd);
  assert.ok(ovHtml.includes('自动校准：2026-12-15T14:00:00Z'));
  assert.ok(ovHtml.includes('id="ctx-drawer-drift-hints"'));
  assert.ok(ovHtml.includes('连续 3 轮未命中任何 T1 特性'));
  assert.ok(ovHtml.includes('路径前缀'));
  assert.ok(ovHtml.includes('crates/taskflow-agent-mods/src'));
  assert.equal(ovHtml.includes('<button'), false);
  assert.equal(ovHtml.includes('<input'), false);
  assert.equal(/\bon[a-z]+\s*=/i.test(ovHtml), false);

  // 4) Context Refresh Wizard: Step 1 auto-cal/drift hints, Step 3 new proposals + noisy/dup pruning + title_excerpt + path_prefixes validation
  await app.openContextRefreshWizard('WS-OPT-A');
  const step1Html = domById.get('crw-body').innerHTML;
  assert.ok(step1Html.includes('自动校准: 2026-12-15T14:00:00Z'));
  assert.ok(step1Html.includes('id="crw-step1-drift-hints"'));

  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  const step3Before = domById.get('crw-body').innerHTML;
  assert.ok(step3Before.includes('一键采纳全部特性建议 (1)'));
  assert.ok(step3Before.includes('id="crw-new-feature-proposals"'));
  assert.ok(step3Before.includes('data-crw-action="adopt-new-feature"'));
  assert.ok(step3Before.includes('泛化噪音词'));
  assert.ok(step3Before.includes('与 T0/T2 重复'));
  assert.ok(step3Before.includes('Orphan Subsystem Architecture Guide'));
  assert.ok(step3Before.includes('data-crw-feat-field="path_prefixes"'));
  assert.equal(/\bon[a-z]+\s*=/i.test(step3Before), false);

  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('adopt-new-feature', { 'data-crw-new-feat-key': 'new-subsys' }),
  });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 2);
  assert.equal(app.state.ctxRefreshWizard.draft.features[1].feature_key, 'new-subsys');
  assert.deepEqual(Array.from(app.state.ctxRefreshWizard.draft.features[1].path_prefixes), ['crates/new/src']);
  assert.equal(domById.get('crw-body').innerHTML.includes('id="crw-new-feature-proposals"'), false);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-all-feature-suggestions') });
  const existingAfter = app.state.ctxRefreshWizard.draft.features[0];
  assert.deepEqual(Array.from(existingAfter.match_keywords), ['routing', 'tunnel']);
  assert.deepEqual(Array.from(existingAfter.spec_files), ['docs/existing.md', 'docs/tunnel.md']);
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('清理 1 泛化词') && t.msg.includes('去重 2 跨层文档')));

  // Invalid path_prefixes rejected with jumpStep: 3; valid draft omits stale drift_hints on manual apply
  app.state.ctxRefreshWizard.draft.features[0].path_prefixes = ['../bad'];
  const badWiz = app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft);
  assert.equal(badWiz.ok, false);
  assert.equal(badWiz.jumpStep, 3);
  app.state.ctxRefreshWizard.draft.features[0].path_prefixes = ['crates/taskflow-agent-mods/src'];
  const goodWiz = app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft);
  assert.equal(goodWiz.ok, true);
  assert.equal('drift_hints' in goodWiz.manifest, false);
  assert.deepEqual(Array.from(goodWiz.manifest.feature_context_map[0].path_prefixes), ['crates/taskflow-agent-mods/src']);

  // 5) Elastic simulator: omits empty T1 segments, deduplicates T0/T2 specs, filters P2/INFO open_items, packs whole T2 entries <= 1600
  const emptyFeatSim = app.simulateContextAnchorPreview(
    {
      commonGoal: 'Generic service',
      tier0Files: ['artifacts/t0.md'],
      tier2Files: ['README.md'],
      charterNotes: [],
      pinnedT2Notes: [],
      features: [],
      tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 },
    },
    { recent_deliveries: [] },
    wsObj
  );
  assert.equal(emptyFeatSim.includes('Features:'), false);
  assert.equal(emptyFeatSim.includes('Guard:'), false);
  assert.equal(emptyFeatSim.includes('Accept:'), false);

  const richSim = app.simulateContextAnchorPreview(
    {
      ...app.state.ctxRefreshWizard.draft,
      features: [
        {
          feature_key: 'existing-feat',
          spec_files: ['artifacts/t0.md', 'README.md', 'docs/existing.md'],
          test_commands: ['cargo test -p taskflow-agent-mods --lib'],
          weight: 90,
        },
      ],
    },
    previewObj,
    wsObj
  );
  assert.ok(Array.from(richSim).length <= 1600);
  const simT1 = richSim.split('\n').find(l => l.startsWith('[T1 Scope'));
  assert.ok(simT1 && simT1.includes('existing-feat[w=90](docs/existing.md)'));
  assert.equal(simT1.includes('artifacts/t0.md'), false);
  assert.equal(simT1.includes('README.md'), false);
  const simT2 = richSim.split('\n').find(l => l.startsWith('[T2 Memory'));
  assert.ok(simT2 && simT2.includes('TSK-NEW: Delivered tunnel retry & context calibration (open=1)'));

  // 6) P1-5, P1-9, P1-16..P1-19, P2-3, P2-4, P2-13, P2-14 frontend regressions
  // P2-3: empty segment '//' & segment leading/trailing whitespace rejected in isSafeManifestRelPath / OrDir
  app.state.ctxRefreshWizard.draft.tier0Files = ['frontend//src'];
  assert.equal(app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft).ok, false);
  app.state.ctxRefreshWizard.draft.tier0Files = ['artifacts/t0.md'];
  app.state.ctxRefreshWizard.draft.features[0].path_prefixes = ['frontend/src /'];
  assert.equal(app.validateContextRefreshDraft(app.state.ctxRefreshWizard.draft).ok, false);
  app.state.ctxRefreshWizard.draft.features[0].path_prefixes = ['crates/taskflow-agent-mods/src'];

  // P1-5: validateContextRefreshDraft preserves last_auto_calibrated_at on manual submit
  assert.equal(goodWiz.manifest.last_auto_calibrated_at, '2026-12-15T14:00:00Z');

  // P1-9: adopt-new-feature dedups, clamps integer weight & syncs unassignedDecisions
  const origDocChoice = {
    path: 'docs/new_subsys.md',
    exists: true,
    suggested_tier: 'UNASSIGNED',
    status: 'UNASSIGNED',
  };
  previewObj.unassigned_docs.push(origDocChoice);
  previewObj.feature_suggestions.push({
    entry: {
      feature_key: 'dup-adopt',
      match_keywords: ['DupKw', 'dupkw', '  valid-kw  '],
      spec_files: ['docs/new_subsys.md', 'docs/new_subsys.md'],
      path_prefixes: ['crates/dup/src/', 'crates/dup/src'],
      weight: 999,
    },
    is_new_proposal: true,
  });
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('adopt-new-feature', { 'data-crw-new-feat-key': 'dup-adopt' }),
  });
  const adoptedFeat = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'dup-adopt');
  assert.ok(adoptedFeat);
  assert.equal(adoptedFeat.weight, 100);
  assert.deepEqual(Array.from(adoptedFeat.match_keywords), ['DupKw', 'valid-kw']);
  assert.deepEqual(Array.from(adoptedFeat.spec_files), ['docs/new_subsys.md']);
  assert.equal(app.state.ctxRefreshWizard.draft.unassignedDecisions.get('docs/new_subsys.md'), 'T1:dup-adopt');

  // P1-16 & P2-13: locked feature & lockedPaths resist cleanup suggestions and remove-feature; case-insensitive lookup works
  const lockDraft = app.state.ctxRefreshWizard.draft;
  lockDraft.features[0].locked = true;
  lockDraft.features[0].match_keywords = ['workspace', 'routing'];
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('apply-feature-suggestions', { 'data-crw-idx': '0' }),
  });
  assert.ok(lockDraft.features[0].match_keywords.includes('workspace'));
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('remove-feature', { 'data-crw-idx': '0' }),
  });
  assert.equal(lockDraft.features[0].feature_key, 'existing-feat');
  lockDraft.features[0].locked = false;

  // P2-14 & P1-19 & P2-4: cross-feature spec dedup, drop draft=-, stream convergence INTENTIONAL_CHANGE, omit "Recent: none" when non-empty & budget tight
  const streamSim = app.simulateContextAnchorPreview(
    {
      commonGoal: 'Cross feat',
      tier0Files: ['artifacts/t0.md'],
      tier2Files: ['README.md'],
      charterNotes: [],
      pinnedT2Notes: [],
      tierWeights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      features: [
        { feature_key: 'feat-a', weight: 90, spec_files: ['docs/shared.md'], test_commands: [] },
        { feature_key: 'feat-b', weight: 85, spec_files: ['docs/shared.md', 'docs/only-b.md'], test_commands: [] },
      ],
    },
    {
      recent_deliveries: [
        { key: 's1', task_id: 'TSK-1', item_id: 'ITM-1', goal_alignment: 'PARTIAL', summary: 'Opened gap 1', open_items: ['P1: open bug'] },
        { key: 's2', task_id: 'TSK-1', item_id: 'ITM-1', goal_alignment: 'INTENTIONAL_CHANGE', summary: 'Closed intentionally', open_items: [] },
      ],
    },
    wsObj
  );
  const simT1Line = streamSim.split('\n').find(l => l.startsWith('[T1 Scope'));
  assert.ok(simT1Line);
  assert.equal(simT1Line.includes('draft=-'), false);
  assert.ok(simT1Line.includes('feat-a[w=90](docs/shared.md)'));
  assert.ok(simT1Line.includes('feat-b[w=85](docs/only-b.md)'));
  const simT2Conv = streamSim.split('\n').find(l => l.startsWith('[T2 Memory'));
  assert.ok(simT2Conv && simT2Conv.includes('Closed intentionally') && !simT2Conv.includes('(open='));
  assert.equal(app.isSafeManifestRelPath('a /b'), false);
  assert.equal(app.isSafeManifestRelPathOrDir('frontend/src /'), false);
  const tightT2 = app.formatT2MemoryLine(
    50,
    ['README.md', 'artifacts/design.md'],
    [],
    ['TSK-1: real delivery happened'],
    58
  );
  assert.equal(tightT2.includes('Recent: none'), false);
});

test('v2.10: auto_refresh_policy canonical omission, pending_feature_proposals adopt/dismiss, Q1 wizard signals, routing replay, and read-only drawer', async () => {
  const applyPayloads = [];
  const previewObj = {
    workspace_id: 'WS-V210-UI',
    metadata_version: 14,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    llm_available: true,
    common_goal: 'Deliver v2.10 context intelligence cleanly',
    current_manifest: {
      tier0_charter_files: ['artifacts/product_spec_and_ui_invariants.md'],
      tier2_index_files: ['README.md', 'docs/dup_twin.md'],
      tier3_archive_files: ['artifacts/report_old_reused.md'],
      locked_paths: [],
      feature_context_map: [
        {
          feature_key: 'core-router',
          match_keywords: ['router', 'shared_conflict_kw'],
          spec_files: [],
          test_commands: ['node frontend/tests/run.mjs'],
          path_prefixes: ['crates/core'],
          weight: 84,
          locked: false,
        },
        {
          feature_key: 'aux-router',
          match_keywords: ['shared_conflict_kw'],
          spec_files: [],
          test_commands: [],
          path_prefixes: [],
          weight: 90,
          locked: false,
        },
      ],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      auto_refresh_policy: 'DETERMINISTIC',
      pending_feature_proposals: [
        {
          entry: {
            feature_key: 'telemetry-mod',
            match_keywords: ['telemetry'],
            spec_files: ['artifacts/design_v2.10_telemetry.md'],
            test_commands: [],
            path_prefixes: ['crates/telemetry'],
            weight: 80,
          },
          reason: 'FEATURE turn matched 0 features',
          source_turn_id: 'TRN-1',
          evidence_paths: ['artifacts/design_v2.10_telemetry.md', 'crates/telemetry/src/lib.rs'],
          proposed_at: '2026-12-16T00:00:00Z',
        },
        {
          entry: {
            feature_key: 'discard-me',
            match_keywords: ['discard'],
            spec_files: [],
            test_commands: [],
            weight: 72,
          },
          reason: 'noise proposal to dismiss',
          proposed_at: '2026-12-16T00:01:00Z',
        },
      ],
    },
    proposed_manifest: null,
    tier0_signals: [],
    feature_suggestions: [
      {
        entry: {
          feature_key: 'core-router',
          weight: 86,
        },
        trend: '↑ 代码×2 + 文本×1 活跃命中（84 → 86）',
        conflicting_keywords: ['shared_conflict_kw'],
        suggested_remove_keywords: ['shared_conflict_kw'],
        suggested_path_prefixes: ['crates/control'],
        suggested_test_commands: ['cargo test -p taskflow-core --locked'],
        redundant_test_commands: ['node frontend/tests/run.mjs'],
        empty_specs_warning: true,
        is_new_proposal: false,
      },
    ],
    unassigned_docs: [],
    tier2_signals: [],
    tier3_signals: [],
    recent_deliveries: [],
    suggested_locked_paths: ['artifacts/product_spec_and_ui_invariants.md', 'artifacts/design_v2.10_telemetry.md'],
    t3_repromote_candidates: [
      {
        path: 'artifacts/report_old_reused.md',
        target_tier: 'T1',
        suggested_feature_key: 'core-router',
        reason: 'Recent turn modified this archived report',
      },
    ],
    duplicate_doc_twins: [
      {
        primary_path: 'artifacts/dup_twin.md',
        duplicate_path: 'docs/dup_twin.md',
        reason: 'Twin duplicate found across dirs',
      },
    ],
    routing_replay: [
      {
        turn_id: 'TRN-99',
        summary_excerpt: 'Updated telemetry and core-router paths',
        matched_features: ['core-router'],
        conflicting_keywords: ['shared_conflict_kw'],
        change_kind: 'FEATURE',
      },
    ],
    scanned_at: '2026-12-16T02:00:00Z',
  };
  previewObj.proposed_manifest = previewObj.current_manifest;

  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    patchWorkspace: async (wsId, body) => ({ workspace_id: wsId, ...body }),
    previewWorkspaceContextRefresh: async () => previewObj,
    applyWorkspaceContextRefresh: async (wsId, body) => {
      applyPayloads.push({ wsId, body });
      return {
        workspace: { workspace_id: wsId, name: 'v210', status: 'IDLE', metadata_version: 15, context_manifest: body.context_manifest },
        metadata_version: 15,
        agent_sync_status: 'SYNCED',
        checkpoint_triggered: false,
        reanchor_scheduled: true,
        pruned_delivery_count: 0,
        starter_charter_written: false,
        warnings: [],
        applied_at: '2026-12-16T02:05:00Z',
      };
    },
  });

  // 1) Canonical payload omits default auto_refresh_policy and empty pending_feature_proposals
  const canonicalDefault = app.buildCanonicalContextManifestPayload({
    tier0_charter_files: ['README.md'],
    tier2_index_files: [],
    feature_context_map: [],
    reanchor_turn_interval: 10,
    reanchor_delta_bytes: 131072,
    auto_refresh_policy: 'DETERMINISTIC',
    pending_feature_proposals: [],
  });
  assert.equal('auto_refresh_policy' in canonicalDefault, false);
  assert.equal('pending_feature_proposals' in canonicalDefault, false);

  const canonicalCustom = app.buildCanonicalContextManifestPayload({
    tier0_charter_files: ['README.md'],
    tier2_index_files: [],
    feature_context_map: [],
    reanchor_turn_interval: 10,
    reanchor_delta_bytes: 131072,
    auto_refresh_policy: 'HYBRID_LLM',
    pending_feature_proposals: previewObj.current_manifest.pending_feature_proposals,
  });
  assert.equal(canonicalCustom.auto_refresh_policy, 'HYBRID_LLM');
  assert.equal(canonicalCustom.pending_feature_proposals.length, 2);

  // 2) Patch modal binds pm-ctx-auto-refresh-policy and preserves pending proposals without false ctxChanged
  const wsV210 = {
    workspace_id: 'WS-V210-UI',
    name: 'v210UI',
    status: 'IDLE',
    priority: 'P1',
    common_goal: previewObj.common_goal,
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 14,
    context_manifest: previewObj.current_manifest,
  };
  app.state.workspaces = [wsV210];
  app.state.allWorkspaces = [wsV210];
  app.openPatchWorkspaceModal('WS-V210-UI');
  const pmPolicyEl = domById.get('pm-ctx-auto-refresh-policy');
  assert.equal(pmPolicyEl.value, 'DETERMINISTIC');
  pmPolicyEl.value = 'OFF';
  const patchRead = app.readContextManifestForm();
  assert.equal(patchRead.ok, true);
  assert.equal(patchRead.manifest.auto_refresh_policy, 'OFF');
  assert.equal(patchRead.manifest.pending_feature_proposals.length, 2);

  // 3) Read-only Context Drawer shows policy + pending proposals with ZERO interactive controls or inline events
  app.state.openCtxWsId = 'WS-V210-UI';
  app.state.ctxData = { workspace_id: 'WS-V210-UI', commit_sha: 'deadbeef', context_revision: 14, context_json: {}, outcomes: {}, files: [] };
  app.state.ctxStates = [];
  app.renderContextDrawer();
  const drawerHtml = domById.get('ctx-drawer-body').innerHTML;
  const ovStart = drawerHtml.indexOf('id="ctx-drawer-tiered-overview"');
  const ovEnd = drawerHtml.indexOf('保留策略与清理概况', ovStart);
  const ovHtml = drawerHtml.slice(ovStart, ovEnd);
  assert.ok(ovHtml.includes('id="ctx-drawer-auto-policy-badge"'));
  assert.ok(ovHtml.includes('轮后策略: DETERMINISTIC'));
  assert.ok(ovHtml.includes('id="ctx-drawer-pending-proposals"'));
  assert.ok(ovHtml.includes('telemetry-mod'));
  assert.equal(ovHtml.includes('<button'), false);
  assert.equal(ovHtml.includes('<input'), false);
  assert.equal(ovHtml.includes('<select'), false);
  assert.equal(/\bon[a-z]+\s*=/i.test(ovHtml), false);

  // 4) Wizard flows: Step 1 policy -> Step 2 lock-suggested -> Step 3 adopt/dismiss proposals & Q1 apply -> Step 4 repromote & archive twins -> Step 5 routing replay -> submit
  await app.openContextRefreshWizard('WS-V210-UI');
  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };
  const step1Html = domById.get('crw-body').innerHTML;
  assert.ok(step1Html.includes('id="crw-auto-refresh-policy"'));
  const crwPolicySel = createEl('select', 'crw-auto-refresh-policy');
  crwPolicySel.value = 'HYBRID_LLM';
  modalEl.dispatchEvent({ type: 'change', target: crwPolicySel });
  assert.equal(app.state.ctxRefreshWizard.draft.autoRefreshPolicy, 'HYBRID_LLM');

  // Step 2: lock-suggested-paths
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });
  const step2Html = domById.get('crw-body').innerHTML;
  assert.ok(step2Html.includes('id="crw-suggested-locked-paths"'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('lock-suggested-paths') });
  assert.ok(app.state.ctxRefreshWizard.draft.lockedPaths.includes('artifacts/product_spec_and_ui_invariants.md'));

  // Step 3: pending proposals + Q1 signals
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  const step3Html = domById.get('crw-body').innerHTML;
  assert.ok(step3Html.includes('id="crw-new-feature-proposals"'));
  assert.ok(step3Html.includes('跨特性冲突词: shared_conflict_kw'));
  assert.ok(step3Html.includes('与治理守卫冗余: node frontend/tests/run.mjs'));
  assert.ok(step3Html.includes('缺规范文档'));
  assert.ok(step3Html.includes('推荐前缀: crates/control'));
  assert.ok(step3Html.includes('推荐守卫: cargo test -p taskflow-core --locked'));
  assert.equal(/\bon[a-z]+\s*=/i.test(step3Html), false);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-pending-proposal', { 'data-crw-prop-key': 'telemetry-mod' }) });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('dismiss-pending-proposal', { 'data-crw-prop-key': 'discard-me' }) });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 3);
  assert.equal(app.state.ctxRefreshWizard.draft.pendingFeatureProposals.length, 0);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-all-feature-suggestions') });
  const f0 = app.state.ctxRefreshWizard.draft.features[0];
  assert.deepEqual(Array.from(f0.match_keywords), ['router']);
  assert.deepEqual(Array.from(f0.path_prefixes), ['crates/core', 'crates/control']);
  assert.deepEqual(Array.from(f0.test_commands), ['cargo test -p taskflow-core --locked']);
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('清理 1 冗余守卫')));

  // Step 4: repromote-t3-doc & archive-duplicate-twins
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const step4Html = domById.get('crw-body').innerHTML;
  assert.ok(step4Html.includes('id="crw-t3-repromote-list"'));
  assert.ok(step4Html.includes('id="crw-duplicate-doc-twins"'));
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('repromote-t3-doc', {
      'data-crw-path': 'artifacts/report_old_reused.md',
      'data-crw-tier': 'T1',
      'data-crw-feat': 'core-router',
    }),
  });
  assert.equal(app.state.ctxRefreshWizard.draft.tier3Files.includes('artifacts/report_old_reused.md'), false);
  assert.ok(app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('artifacts/report_old_reused.md'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('archive-duplicate-twins') });
  assert.ok(app.state.ctxRefreshWizard.draft.tier3Files.includes('docs/dup_twin.md'));
  assert.equal(app.state.ctxRefreshWizard.draft.tier2Files.includes('docs/dup_twin.md'), false);

  // Step 5: #crw-routing-replay live simulation + clean apply payload
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  const step5Html = domById.get('crw-body').innerHTML;
  assert.ok(step5Html.includes('id="crw-routing-replay"'));
  assert.ok(step5Html.includes('TRN-99'));
  assert.ok(step5Html.includes('FEATURE'));
  assert.ok(step5Html.includes('telemetry-mod'));
  assert.ok(step5Html.includes('core-router'));
  assert.equal(step5Html.includes('触发冲突关键词: shared_conflict_kw'), false, 'removed conflict kw must clear in live replay');
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-submit') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(applyPayloads.length, 1);
  assert.equal(applyPayloads[0].body.context_manifest.auto_refresh_policy, 'HYBRID_LLM');
  assert.equal('pending_feature_proposals' in applyPayloads[0].body.context_manifest, false);
});

test('v2.10 review remediation: P0-3 repromote safety, P1-10..13 simulator/live-conflicts/twins/proposals, P2-6..7 drawer/busy/extras', async () => {
  const patchPayloads = [];
  const fullT2Docs = Array.from({ length: 32 }, (_, i) => `docs/t2_${i}.md`);
  const fullT3Locked = Array.from({ length: 64 }, (_, i) => `docs/old_t3_${i}.md`);
  const previewObj = {
    workspace_id: 'WS-V210-REM',
    metadata_version: 15,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    llm_available: false,
    common_goal: 'Harden v2.10 remediation paths',
    current_manifest: {
      tier0_charter_files: ['artifacts/charter_t0.md', 'docs/t0_twin.md'],
      tier2_index_files: [...fullT2Docs.slice(0, 31), 'docs/dup_twin_archive.md'],
      tier3_archive_files: ['artifacts/repromote_full.md', 'artifacts/repromote_locked.md'],
      locked_paths: ['artifacts/repromote_locked.md'],
      feature_context_map: [
        {
          feature_key: 'f-primary',
          match_keywords: ['shared_kw', 'primary_only'],
          spec_files: ['artifacts/primary_spec.md'],
          test_commands: [],
          path_prefixes: ['crates/primary'],
          weight: 92,
          locked: false,
        },
        {
          feature_key: 'f-secondary',
          match_keywords: ['shared_kw', 'extra_drop_kw', 'sec_only'],
          spec_files: ['docs/locked_feat_twin.md'],
          test_commands: [],
          path_prefixes: ['crates/secondary'],
          weight: 72,
          locked: true,
        },
        {
          feature_key: 'existing-dup',
          match_keywords: ['dup'],
          spec_files: [],
          test_commands: [],
          weight: 80,
          locked: false,
        },
      ],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      auto_refresh_policy: 'DETERMINISTIC',
      pending_feature_proposals: [
        {
          entry: {
            feature_key: 'clean-adopted',
            match_keywords: ['clean'],
            spec_files: ['artifacts/design_clean_adopted.md'],
            test_commands: [],
            repo_ids: ['api', '../bad', 'INVALID ID'],
            path_prefixes: ['crates/clean', '../escape'],
            weight: 84,
          },
          reason: 'adopted reason',
          evidence_paths: ['artifacts/design_clean_adopted.md', 'crates/clean/src/lib.rs'],
          proposed_at: '2026-12-16T03:00:00Z',
        },
        {
          entry: {
            feature_key: 'existing-dup',
            match_keywords: ['dup'],
            spec_files: [],
            test_commands: [],
            weight: 75,
          },
          reason: 'duplicate feature proposal',
          proposed_at: '2026-12-16T03:01:00Z',
        },
        {
          entry: {
            feature_key: 'bad\nkey',
            match_keywords: ['bad'],
            spec_files: [],
            test_commands: [],
            weight: 70,
          },
          reason: 'invalid key proposal',
          proposed_at: '2026-12-16T03:02:00Z',
        },
        {
          entry: {
            feature_key: 'dismissed-one',
            match_keywords: ['dismissed'],
            spec_files: [],
            test_commands: [],
            weight: 70,
          },
          reason: 'dismiss me',
          proposed_at: '2026-12-16T03:03:00Z',
        },
      ],
    },
    proposed_manifest: null,
    tier0_signals: [],
    feature_suggestions: [
      {
        entry: { feature_key: 'f-primary', weight: 92 },
        conflicting_keywords: ['shared_kw'],
        suggested_remove_keywords: ['shared_kw'],
        is_new_proposal: false,
      },
      {
        entry: { feature_key: 'f-secondary', weight: 72 },
        conflicting_keywords: ['shared_kw'],
        suggested_remove_keywords: ['extra_drop_kw'],
        is_new_proposal: false,
      },
      {
        entry: {
          feature_key: 'dismissed-one',
          match_keywords: ['dismissed'],
          spec_files: [],
          test_commands: [],
          weight: 70,
        },
        is_new_proposal: true,
      },
    ],
    unassigned_docs: [
      { path: 'artifacts/design_clean_adopted.md', suggested_tier: 'T2' },
      { path: 'docs/dup_twin_archive.md', suggested_tier: 'T2' },
    ],
    tier2_signals: [],
    tier3_signals: [],
    recent_deliveries: [],
    suggested_locked_paths: ['docs/extra_lock.md'],
    t3_repromote_candidates: [
      {
        path: 'artifacts/repromote_full.md',
        target_tier: 'T1',
        suggested_feature_key: 'f-secondary',
        reason: 'target feature is locked and T2 is full (16)',
      },
    ],
    duplicate_doc_twins: [
      { primary_path: 'artifacts/t0_twin.md', duplicate_path: 'docs/t0_twin.md', reason: 'T0 protected' },
      { primary_path: 'artifacts/locked_feat_twin.md', duplicate_path: 'docs/locked_feat_twin.md', reason: 'locked feat spec protected' },
      { primary_path: 'artifacts/dup_twin_archive.md', duplicate_path: 'docs/dup_twin_archive.md', reason: 'safe to archive' },
    ],
    routing_replay: [
      {
        turn_id: 'TRN-REM-1',
        summary_excerpt: 'Replay check',
        matched_features: ['f-primary'],
        change_kind: 'BUGFIX',
      },
    ],
    scanned_at: '2026-12-16T03:10:00Z',
  };
  previewObj.proposed_manifest = previewObj.current_manifest;

  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    patchWorkspace: async (wsId, body) => {
      patchPayloads.push({ wsId, body });
      return { workspace_id: wsId, ...body };
    },
    putWorkspaceGovernanceBindings: async () => {
      throw new Error('simulated gov sync error');
    },
    getWorkspaceGovernance: async wsId => ({
      workspace_id: wsId,
      governance_policy_revision: 1,
      bindings: [],
    }),
    listGovernanceProfiles: async () => [],
    previewWorkspaceContextRefresh: async () => previewObj,
    applyWorkspaceContextRefresh: async () => ({}),
  });

  const wsSingle = {
    workspace_id: 'WS-V210-REM',
    name: 'v210Rem',
    status: 'IDLE',
    priority: 'P1',
    common_goal: previewObj.common_goal,
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 15,
    context_manifest: previewObj.current_manifest,
    process_data_store: { enabled: true, layout_mode: 'SINGLE_REPO' },
  };
  const wsMulti = {
    ...wsSingle,
    process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR' },
  };

  // P1-10: Simulator footer includes change_kind & switches data_repo_commits{} on MULTI_SUBDIR
  const simDraft = app.buildDraftFromContextRefreshPreview(previewObj, wsSingle);
  const simOutSingle = app.simulateContextAnchorPreview(simDraft, previewObj, wsSingle);
  const simOutMulti = app.simulateContextAnchorPreview(simDraft, previewObj, wsMulti);
  assert.ok(Array.from(simOutSingle).length <= 1600);
  assert.ok(Array.from(simOutMulti).length <= 1600);
  assert.ok(simOutSingle.includes('change_kind: FEATURE|BUGFIX|REFACTOR_OPS|RESEARCH_QA'));
  assert.ok(simOutSingle.includes('data_repo_commit, release_tag'));
  assert.ok(simOutMulti.includes('data_repo_commits{}, release_tag'));

  // P2-6: patch-workspace-form refreshes state.patchInitialManifestExtras after submit when modal stays open on gov sync failure
  app.state.workspaces = [wsSingle];
  app.state.allWorkspaces = [wsSingle];
  app.openPatchWorkspaceModal('WS-V210-REM');
  await new Promise(r => setTimeout(r, 10));
  app.state.pwGovLoading = false;
  app.state.pwGovLoadError = null;
  app.state.pwGovInitialJson = '[{"force":"diff"}]';
  domById.get('pm-ctx-auto-refresh-policy').value = 'HYBRID_LLM';
  domById.get('patch-workspace-form').dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(patchPayloads.length, 1);
  assert.equal(patchPayloads[0].body.context_manifest.auto_refresh_policy, 'HYBRID_LLM');
  assert.equal(app.state.patchInitialManifestExtras.auto_refresh_policy, 'HYBRID_LLM');
  app.api.putWorkspaceGovernanceBindings = async () => ({ governance: { workspace_id: 'WS-V210-REM', bindings: [] } });
  domById.get('patch-workspace-form').dispatchEvent({ type: 'submit' });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(patchPayloads.length, 2);
  assert.equal('context_manifest' in patchPayloads[1].body, false);
  app.closeModal('patch-workspace-modal');

  // P2-7: Read-only drawer shows escaped path_prefixes & evidence_paths with ZERO interactive controls or on*=
  app.state.openCtxWsId = 'WS-V210-REM';
  app.state.ctxData = { workspace_id: 'WS-V210-REM', commit_sha: 'deadbeef', context_revision: 15, context_json: {}, outcomes: {}, files: [] };
  app.state.ctxStates = [];
  app.renderContextDrawer();
  const drawerHtml = domById.get('ctx-drawer-body').innerHTML;
  const ovStart = drawerHtml.indexOf('id="ctx-drawer-tiered-overview"');
  const ovEnd = drawerHtml.indexOf('保留策略与清理概况', ovStart);
  const ovHtml = drawerHtml.slice(ovStart, ovEnd);
  assert.ok(ovHtml.includes('id="ctx-drawer-pending-proposals"'));
  assert.ok(ovHtml.includes('crates/clean'));
  assert.ok(ovHtml.includes('crates/clean/src/lib.rs'));
  assert.equal(ovHtml.includes('<button'), false);
  assert.equal(ovHtml.includes('<input'), false);
  assert.equal(ovHtml.includes('<select'), false);
  assert.equal(/\bon[a-z]+\s*=/i.test(ovHtml), false);

  // Open wizard for P0-3, P1-11..13, P2-6..7 checks
  await app.openContextRefreshWizard('WS-V210-REM');
  const modalEl = domById.get('context-refresh-wizard-modal');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  // P2-6: #crw-auto-refresh-policy disabled when busy & ignores change when submitting/loading
  app.state.ctxRefreshWizard.submitting = true;
  app.renderContextRefreshWizard();
  const busyStep1Html = domById.get('crw-body').innerHTML;
  assert.ok(/<select id="crw-auto-refresh-policy"[^>]*disabled/.test(busyStep1Html));
  const polSelBusy = createEl('select', 'crw-auto-refresh-policy');
  polSelBusy.value = 'OFF';
  modalEl.dispatchEvent({ type: 'change', target: polSelBusy });
  assert.equal(app.state.ctxRefreshWizard.draft.autoRefreshPolicy, 'DETERMINISTIC');
  app.state.ctxRefreshWizard.submitting = false;

  // P2-6: lock-suggested-paths cap toast when lockedPaths has 64 items
  app.state.ctxRefreshWizard.draft.lockedPaths = [...fullT3Locked];
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('lock-suggested-paths') });
  assert.ok(toasts.some(t => t.isError && t.msg.includes('64')));
  app.state.ctxRefreshWizard.draft.lockedPaths = ['artifacts/repromote_locked.md'];

  // P1-11 & P1-13: Step 3 adopt/dismiss & live multi-feature conflict owner protection
  const fPri = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'f-primary');
  const fSec = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'f-secondary');
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  assert.equal(domById.get('crw-body').innerHTML.includes('建议移除词: extra_drop_kw'), false);
  fSec.locked = false;
  app.renderContextRefreshWizard();
  const step3Before = domById.get('crw-body').innerHTML;
  assert.ok(step3Before.includes('建议移除词: extra_drop_kw'));

  // P1-13: reject invalid key without dropping from pendingFeatureProposals
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-pending-proposal', { 'data-crw-prop-key': 'bad\nkey' }) });
  assert.ok(toasts.some(t => t.isError && t.msg.includes('feature_key')));
  assert.ok(app.state.ctxRefreshWizard.draft.pendingFeatureProposals.some(p => p.entry.feature_key === 'bad\nkey'));

  // P1-13: remove duplicate proposal if feature_key already exists
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-pending-proposal', { 'data-crw-prop-key': 'existing-dup' }) });
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('已移除重复待审提案')));
  assert.equal(app.state.ctxRefreshWizard.draft.pendingFeatureProposals.some(p => p.entry.feature_key === 'existing-dup'), false);

  // P1-13: adopt valid proposal sanitizes repo_ids via PDS_REPO_ID_RE and syncs unassignedDecisions
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-pending-proposal', { 'data-crw-prop-key': 'clean-adopted' }) });
  const adoptedFeat = app.state.ctxRefreshWizard.draft.features.find(f => f.feature_key === 'clean-adopted');
  assert.ok(adoptedFeat);
  assert.deepEqual(Array.from(adoptedFeat.repo_ids), ['api']);
  assert.deepEqual(Array.from(adoptedFeat.path_prefixes), ['crates/clean']);
  assert.equal(app.state.ctxRefreshWizard.draft.unassignedDecisions.get('artifacts/design_clean_adopted.md'), 'T1:clean-adopted');

  // P1-13: dismiss suppresses re-surfacing in #crw-new-feature-proposals
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('dismiss-pending-proposal', { 'data-crw-prop-key': 'dismissed-one' }) });
  const step3AfterDismiss = domById.get('crw-body').innerHTML;
  assert.equal(step3AfterDismiss.includes('dismissed-one'), false);

  // P1-11: batch apply tests 2-feature live owner protection & cleanup
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-all-feature-suggestions') });
  assert.ok(fPri.match_keywords.includes('shared_kw'), 'primary owner must preserve shared_kw despite stale suggestion');
  assert.equal(fSec.match_keywords.includes('shared_kw'), false, 'secondary feature must drop live conflict shared_kw');
  assert.equal(fSec.match_keywords.includes('extra_drop_kw'), false, 'secondary feature must drop suggested extra_drop_kw');
  fSec.locked = true;

  // P0-3 & P1-12: Step 4 repromote refusal & T0/locked-feature twin protection
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const step4Html = domById.get('crw-body').innerHTML;
  assert.equal(step4Html.includes('docs/t0_twin.md'), false);
  assert.equal(step4Html.includes('docs/locked_feat_twin.md'), false);
  assert.ok(step4Html.includes('docs/dup_twin_archive.md'));

  // P0-3: unsafe, locked, and full-tier repromote attempts must preserve tier3Files
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('repromote-t3-doc', { 'data-crw-path': '../escape.md', 'data-crw-tier': 'T2' }) });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('repromote-t3-doc', { 'data-crw-path': 'artifacts/repromote_locked.md', 'data-crw-tier': 'T2' }) });
  app.state.ctxRefreshWizard.draft.tier2Files = [...fullT2Docs];
  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('repromote-t3-doc', {
      'data-crw-path': 'artifacts/repromote_full.md',
      'data-crw-tier': 'T1',
      'data-crw-feat': 'f-secondary',
    }),
  });
  assert.ok(app.state.ctxRefreshWizard.draft.tier3Files.includes('artifacts/repromote_full.md'));
  assert.ok(toasts.some(t => t.isError && t.msg.includes('目标层级容量已满')));

  // P1-12: archive-duplicate-twins archives only safe non-T0/non-locked twin & syncs unassignedDecisions; and warns when capped at 64
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('archive-duplicate-twins') });
  assert.ok(app.state.ctxRefreshWizard.draft.tier3Files.includes('docs/dup_twin_archive.md'));
  assert.equal(app.state.ctxRefreshWizard.draft.unassignedDecisions.get('docs/dup_twin_archive.md'), 'T3');
  assert.equal(app.state.ctxRefreshWizard.draft.tier3Files.includes('docs/t0_twin.md'), false);
  assert.equal(app.state.ctxRefreshWizard.draft.tier3Files.includes('docs/locked_feat_twin.md'), false);

  app.state.ctxRefreshWizard.draft.tier3Files = [...fullT3Locked];
  app.state.ctxRefreshWizard.preview.duplicate_doc_twins.push({
    primary_path: 'artifacts/cap_twin.md',
    duplicate_path: 'docs/cap_twin.md',
    reason: 'cap test',
  });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('archive-duplicate-twins') });
  assert.ok(toasts.some(t => t.isError && t.msg.includes('64')));

  // P2-7: Step 5 renders autoRefreshPolicy, pending proposals count, and #crw-routing-replay live simulation disclaimer
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  const step5Html = domById.get('crw-body').innerHTML;
  assert.ok(step5Html.includes('自动策略'));
  assert.ok(step5Html.includes('待审提案'));
  assert.ok(step5Html.includes('基于当前草稿实时模拟'));
});

test('context refresh wizard plan-A upgrades: doc review flag, goal/AGENTS/empty-shell actions, cleanup & diff patches, live replay, scrollTop reset', async () => {
  const previewCalls = [];
  const applyCalls = [];
  const previewResp = {
    workspace_id: 'WS-PLAN-A',
    metadata_version: 30,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'LLM',
    llm_available: true,
    llm_error_detail: 'timeout after 60s on primary endpoint',
    common_goal: 'Old verbose goal',
    suggested_common_goal: 'magicPlatform multi-repo unified development',
    total_unassigned_docs_count: 135,
    tmp_reclaimable_files: 574,
    tmp_reclaimable_bytes: 6402293,
    pending_draft_sync_count: 2,
    context_json_hygiene_count: 3,
    can_apply_workspace_file_ops: false,
    workspace_file_ops_blocked_reason: 'Workspace status ACTIVE blocks $WS_DIR edits',
    current_manifest: {
      tier0_charter_files: ['magicplatform/AGENTS.md', 'magiccas/AGENTS.md'],
      tier2_index_files: ['README.md'],
      tier3_archive_files: [],
      locked_paths: [],
      feature_context_map: [
        {
          feature_key: 'magiccas-core',
          match_keywords: ['cas'],
          spec_files: ['magiccas/docs/dup.md', 'magiccas/docs/ok.md'],
          test_commands: [],
          repo_ids: ['magiccas'],
          path_prefixes: ['magiccas/src'],
          weight: 80,
          locked: false,
        },
        {
          feature_key: 'empty-shell',
          match_keywords: [],
          spec_files: [],
          test_commands: [],
          repo_ids: [],
          path_prefixes: [],
          weight: 60,
          locked: false,
        },
      ],
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
    },
    proposed_manifest: null,
    tier0_signals: [],
    feature_suggestions: [
      {
        entry: { feature_key: 'magiccas-core', weight: 80 },
        suggested_remove_spec_files: ['magiccas/docs/dup.md'],
        is_empty_shell: false,
        is_new_proposal: false,
      },
      {
        entry: { feature_key: 'empty-shell', weight: 60 },
        is_empty_shell: true,
        cleanup_reason: 'No docs, prefixes, keywords, or guards',
        is_new_proposal: false,
      },
    ],
    unassigned_docs: [
      {
        path: 'magicorm/docs/design-orm.md',
        exists: true,
        suggested_tier: 'UNASSIGNED',
        status: 'UNASSIGNED',
      },
    ],
    tier2_signals: [],
    tier3_signals: [],
    recent_deliveries: [],
    cleanup_candidates: [
      {
        id: 'tmp:clean',
        kind: 'CLEAN_TMP_DIR',
        path: '$TMP_DIR',
        size_bytes: 6402293,
        file_count: 574,
        destructive: false,
        default_selected: false,
        reason: 'tmp leftovers',
      },
      {
        id: 'draft-dir:DRF-1',
        kind: 'DELETE_COMPLETED_DRAFT_DIR',
        path: 'drafts/DRF-1',
        size_bytes: 2048,
        file_count: 2,
        destructive: true,
        default_selected: false,
        reason: 'completed draft',
      },
      {
        id: 'archive:docs/old_report.md',
        kind: 'ARCHIVE_MOVE_FILE',
        path: 'docs/old_report.md',
        target_path: 'artifacts/archive/old_report.md',
        size_bytes: 1024,
        file_count: 1,
        destructive: false,
        default_selected: false,
        reason: 'move to archive',
      },
    ],
    doc_patch_proposals: [
      {
        id: 'det-doc:README.md',
        path: 'README.md',
        source: 'DETERMINISTIC_LINKS',
        base_sha256: 'abc123',
        summary: 'Rewrite archive link',
        diff_preview: '--- a/README.md\n+++ b/README.md\n-old\n+new\n',
        proposed_content: '# README\nnew\n',
        dead_links_count: 1,
        required_cleanup_ids: ['archive:docs/old_report.md'],
        default_selected: false,
      },
      {
        id: 'llm-doc:README.md',
        path: 'README.md',
        source: 'LLM_CONTENT_REVIEW',
        base_sha256: 'abc123',
        summary: 'Update baseline version',
        diff_preview: '--- a/README.md\n+++ b/README.md\n-rc.83\n+rc.99\n',
        proposed_content: '# README\nrc.99\n',
        dead_links_count: 0,
        required_cleanup_ids: [],
        default_selected: false,
      },
    ],
    routing_replay: [
      {
        turn_id: 'TRN-LIVE-1',
        summary_excerpt: 'Updated magic cas handler',
        matched_features: [],
        conflicting_keywords: [],
        changed_files: ['magiccas/src/login.go'],
        change_kind: 'FEATURE',
      },
    ],
    warnings: [],
  };
  previewResp.proposed_manifest = JSON.parse(JSON.stringify(previewResp.current_manifest));
  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
    previewWorkspaceContextRefresh: async (wsId, payload) => {
      previewCalls.push({ wsId, payload });
      return previewResp;
    },
    applyWorkspaceContextRefresh: async (wsId, payload) => {
      applyCalls.push({ wsId, payload });
      return {
        metadata_version: 31,
        agent_sync_status: 'SYNCED_AND_CHECKPOINTED',
        checkpoint_triggered: true,
        reanchor_scheduled: true,
        pruned_delivery_count: 1,
        cleaned_files_count: 1,
        archived_files_count: 1,
        patched_docs_count: 1,
        tmp_reclaimed_files: 574,
        tmp_reclaimed_bytes: 6402293,
        workspace_commit_sha: 'deadbeef12345678',
        warnings: [],
        applied_at: '2026-12-23T01:00:00Z',
        workspace: { workspace_id: wsId, status: 'IDLE', metadata_version: 31 },
      };
    },
  });
  app.state.workspaces = [
    {
      workspace_id: 'WS-PLAN-A',
      name: 'magicPlatform',
      status: 'IDLE',
      metadata_version: 30,
      process_data_store: {
        enabled: true,
        layout_mode: 'MULTI_SUBDIR',
        repos: [
          { repo_id: 'magicplatform', mount_path: 'magicplatform', role: 'PRIMARY', enabled: true },
          { repo_id: 'magiccas', mount_path: 'magiccas', role: 'MEMBER', enabled: true },
          { repo_id: 'magicorm', mount_path: 'magicorm', role: 'MEMBER', enabled: true },
        ],
      },
    },
  ];
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };
  const modalEl = domById.get('context-refresh-wizard-modal');
  const bodyEl = domById.get('crw-body');
  bodyEl.scrollTop = 240;

  await app.openContextRefreshWizard('WS-PLAN-A');
  assert.equal(bodyEl.scrollTop, 0, 'opening wizard must reset crw-body scrollTop to 0');

  // Step 1: badges, llm_error_detail, and include_doc_content_review flag in LLM mode
  const s1 = bodyEl.innerHTML;
  assert.ok(s1.includes('1 / 共 135'));
  assert.ok(s1.includes('可清理/归档项: 3'));
  assert.ok(s1.includes('6.11 MB'));
  assert.ok(s1.includes('待同步草案: 2'));
  assert.ok(s1.includes('crw-llm-error-detail'));
  const llmRadio = createEl('input');
  llmRadio.name = 'crw-mode';
  llmRadio.value = 'LLM';
  modalEl.dispatchEvent({ type: 'change', target: llmRadio });
  assert.ok(bodyEl.innerHTML.includes('crw-include-doc-review-chk'));
  assert.ok(
    bodyEl.innerHTML.includes('引擎已切换为 LLM'),
    'switching radio before rescan should show modeChanged banner'
  );
  const docRevChk = createEl('input', 'crw-include-doc-review-chk');
  docRevChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: docRevChk });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('rescan') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(previewCalls.at(-1).payload.include_doc_content_review, true);
  assert.ok(bodyEl.innerHTML.includes('crw-llm-error-detail'));
  assert.equal(
    bodyEl.innerHTML.includes('引擎已切换为 LLM'),
    false,
    'after LLM scan completes (even if fallen back to RULE), modeChanged banner must not contradict llm_error_detail'
  );

  // Step 2: adopt suggested goal & migrate non-primary AGENTS.md
  bodyEl.scrollTop = 180;
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '2' }) });
  assert.equal(bodyEl.scrollTop, 0, 'switching step must reset crw-body scrollTop to 0');
  const s2 = bodyEl.innerHTML;
  assert.ok(s2.includes('crw-suggested-goal-box'));
  assert.ok(s2.includes('crw-non-primary-agents-banner'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-suggested-goal') });
  assert.equal(app.state.ctxRefreshWizard.draft.commonGoal, 'magicPlatform multi-repo unified development');
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('migrate-non-primary-t0-agents') });
  assert.deepEqual(Array.from(app.state.ctxRefreshWizard.draft.tier0Files), ['magicplatform/AGENTS.md']);
  assert.ok(app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('magiccas/AGENTS.md'));

  // Step 3: unassigned sampled/total header, empty-shell removal, suggested_remove_spec_files
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  const s3 = bodyEl.innerHTML;
  assert.ok(s3.includes('已抽样 1 / 共 135 份'));
  assert.ok(s3.includes('空壳特性'));
  assert.ok(s3.includes('重复/错挂文档: magiccas/docs/dup.md'));
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-empty-shell-features') });
  assert.equal(app.state.ctxRefreshWizard.draft.features.length, 1);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-all-feature-suggestions') });
  assert.equal(app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('magiccas/docs/dup.md'), false);
  assert.ok(app.state.ctxRefreshWizard.draft.features[0].spec_files.includes('magiccas/docs/ok.md'));

  // Step 4: default unchecked destructive cleanups & doc patches, blocked WS edits vs enabled TMP clean
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '4' }) });
  const s4 = bodyEl.innerHTML;
  assert.ok(s4.includes('crw-sanitize-ctx-json-chk'));
  assert.ok(s4.includes('crw-ws-cleanup-section'));
  assert.ok(s4.includes('Workspace status ACTIVE blocks $WS_DIR edits'));
  assert.ok(s4.includes('<details'));
  assert.equal(/\bon[a-z]+\s*=/i.test(s4), false);
  assert.equal(app.state.ctxRefreshWizard.draft.cleanTmpDir, false);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedCleanupIds.size, 0);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.size, 0);
  assert.equal(app.state.ctxRefreshWizard.draft.sanitizeContextJson, true);

  assert.ok(s4.includes('依赖移档 ×1'));

  // Flip preview to writable after verifying blocked-state UI so dependency linkage & submit flow exercise enabled controls
  previewResp.can_apply_workspace_file_ops = true;

  // Select TMP clean, verify doc patch dependency auto-select, per-path mutual exclusion, and auto-uncheck
  const tmpChk = createEl('input');
  tmpChk.setAttribute('data-crw-cleanup-id', 'tmp:clean');
  tmpChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: tmpChk });
  const patchChk = createEl('input');
  patchChk.setAttribute('data-crw-doc-patch-id', 'det-doc:README.md');
  patchChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: patchChk });
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('det-doc:README.md'), true);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedCleanupIds.has('archive:docs/old_report.md'), true, 'selecting doc patch must auto-select required_cleanup_ids');

  const llmPatchChk = createEl('input');
  llmPatchChk.setAttribute('data-crw-doc-patch-id', 'llm-doc:README.md');
  llmPatchChk.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: llmPatchChk });
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('llm-doc:README.md'), true);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('det-doc:README.md'), false, 'same-path doc patches must be mutually exclusive');

  const patchChkAgain = createEl('input');
  patchChkAgain.setAttribute('data-crw-doc-patch-id', 'det-doc:README.md');
  patchChkAgain.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: patchChkAgain });
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('det-doc:README.md'), true);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('llm-doc:README.md'), false);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedCleanupIds.has('archive:docs/old_report.md'), true);

  const archUnchk = createEl('input');
  archUnchk.setAttribute('data-crw-cleanup-id', 'archive:docs/old_report.md');
  archUnchk.checked = false;
  modalEl.dispatchEvent({ type: 'change', target: archUnchk });
  assert.equal(app.state.ctxRefreshWizard.draft.selectedCleanupIds.has('archive:docs/old_report.md'), false);
  assert.equal(app.state.ctxRefreshWizard.draft.selectedDocPatchIds.has('det-doc:README.md'), false, 'unchecking required archive move must auto-uncheck dependent doc patch');

  const patchChkFinal = createEl('input');
  patchChkFinal.setAttribute('data-crw-doc-patch-id', 'det-doc:README.md');
  patchChkFinal.checked = true;
  modalEl.dispatchEvent({ type: 'change', target: patchChkFinal });
  assert.equal(app.state.ctxRefreshWizard.draft.selectedCleanupIds.has('archive:docs/old_report.md'), true);

  // Step 5: live simulateRoutingReplayForDraft, file ops summary, submit payload, result counters
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '5' }) });
  const s5 = bodyEl.innerHTML;
  assert.ok(s5.includes('crw-step5-file-ops-summary'));
  assert.ok(s5.includes('TMP_CLEAN'));
  assert.ok(s5.includes('RENAME 1'));
  assert.ok(s5.includes('PATCH 1'));
  assert.ok(s5.includes('SANITIZE_CTX'));
  assert.ok(s5.includes('magiccas-core'), 'live replay should match changed_files magiccas/src/login.go');
  assert.equal(/\bon[a-z]+\s*=/i.test(s5), false);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('apply-submit') });
  await new Promise(r => setTimeout(r, 15));
  assert.equal(applyCalls.length, 1);
  assert.equal(applyCalls[0].payload.clean_tmp_dir, true);
  assert.equal(applyCalls[0].payload.sanitize_context_json, true);
  assert.equal(applyCalls[0].payload.cleanup_actions.length, 1);
  assert.equal(applyCalls[0].payload.cleanup_actions[0].kind, 'ARCHIVE_MOVE_FILE');
  assert.equal(applyCalls[0].payload.doc_patches.length, 1);
  assert.equal(applyCalls[0].payload.doc_patches[0].base_sha256, 'abc123');
  assert.deepEqual(Array.from(applyCalls[0].payload.doc_patches[0].required_cleanup_ids), ['archive:docs/old_report.md']);
  const resHtml = bodyEl.innerHTML;
  assert.ok(resHtml.includes('清理 1 · 归档 1'));
  assert.ok(resHtml.includes('deadbeef'));
  assert.ok(resHtml.includes('6.11 MB'));
  assert.ok(toasts.some(t => !t.isError && t.msg.includes('v31')));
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

test('context refresh wizard enforces transactional doc/tier caps, splits spec vs cmd errors, and highlights offending feature card', async () => {
  const existingMagicormSpecs = Array.from({ length: 14 }, (_, i) => `magicorm/docs/spec-${i}.md`);
  const previewResp = {
    workspace_id: 'WS-CAP-UX',
    metadata_version: 54,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    llm_available: false,
    common_goal: 'Maintain magicPlatform repositories cleanly',
    current_manifest: {
      tier0_charter_files: ['artifacts/charter.md'],
      tier2_index_files: ['README.md'],
      tier3_archive_files: [],
      feature_context_map: [
        {
          feature_key: 'magicorm',
          match_keywords: ['orm', 'schema'],
          spec_files: existingMagicormSpecs,
          test_commands: ['go test ./...'],
          weight: 85,
        },
        {
          feature_key: 'locked-core',
          match_keywords: ['locked'],
          spec_files: ['locked/docs/keep.md'],
          test_commands: [],
          weight: 80,
          locked: true,
        },
      ],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 131072,
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      charter_notes: [],
      pinned_t2_notes: [],
      locked_paths: [],
    },
    proposed_manifest: null,
    tier0_signals: [],
    tier2_signals: [],
    tier3_signals: [],
    feature_suggestions: [],
    unassigned_docs: [
      {
        path: 'magicorm/docs/new-1.md',
        exists: true,
        size_bytes: 120,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: '新增文档匹配 magicorm',
        suggested_feature_key: 'magicorm',
      },
      {
        path: 'magicorm/docs/new-2.md',
        exists: true,
        size_bytes: 120,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: '新增文档匹配 magicorm',
        suggested_feature_key: 'magicorm',
      },
      {
        path: 'magicorm/docs/new-3.md',
        exists: true,
        size_bytes: 120,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: '新增文档匹配 magicorm',
        suggested_feature_key: 'magicorm',
      },
      {
        path: 'magicorm/docs/new-4.md',
        exists: true,
        size_bytes: 120,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: '新增文档匹配 magicorm',
        suggested_feature_key: 'magicorm',
      },
    ],
    recent_deliveries: [],
    warnings: [],
    data_hotspots: [],
    scanned_at: '2026-12-24T01:00:00Z',
  };
  previewResp.proposed_manifest = previewResp.current_manifest;

  const { app, domById, createEl, toasts } = createV25ConsoleHarness({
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
    previewWorkspaceContextRefresh: async () => previewResp,
  });

  const wsObj = {
    workspace_id: 'WS-CAP-UX',
    name: 'magicPlatform',
    status: 'IDLE',
    priority: 'P1',
    common_goal: 'Maintain magicPlatform repositories cleanly',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 54,
    context_manifest: previewResp.current_manifest,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];

  await app.openContextRefreshWizard('WS-CAP-UX');
  const modalEl = domById.get('context-refresh-wizard-modal');
  const bodyEl = domById.get('crw-body');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  const beforeAdoptHtml = bodyEl.innerHTML;
  assert.ok(beforeAdoptHtml.includes('data-crw-feat-counter="0:spec_files">14/16<'));
  assert.ok(beforeAdoptHtml.includes('data-crw-feat-counter="0:test_commands">1/16<'));
  assert.ok(beforeAdoptHtml.includes('（🔒 已锁定）'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(beforeAdoptHtml), false);

  // 1) adopt-all-unassigned adopts 2 docs up to 16/16 and skips 2 with clear toast
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-all-unassigned') });
  const draft = app.state.ctxRefreshWizard.draft;
  assert.equal(draft.features[0].spec_files.length, 16);
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-1.md'), 'T1:magicorm');
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-2.md'), 'T1:magicorm');
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-3.md'), undefined);
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-4.md'), undefined);
  assert.equal(app.validateContextRefreshDraft(draft).ok, true);
  assert.ok(
    toasts.some(t => !t.isError && t.msg.includes('magicorm') && t.msg.includes('跳过'))
  );
  const afterAdoptHtml = bodyEl.innerHTML;
  assert.ok(afterAdoptHtml.includes('16/16'));
  assert.ok(afterAdoptHtml.includes('已达上限'));
  assert.ok(afterAdoptHtml.includes('已满 16/16'));
  assert.ok(afterAdoptHtml.includes('目标已满 16/16'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(afterAdoptHtml), false);

  // 2) transactional assignContextWizardUnassignedDoc: T1 cap, source lock, target lock, T0/T2/T3 caps
  const rCapT1 = app.assignContextWizardUnassignedDoc('magicorm/docs/new-3.md', 'T1:magicorm');
  assert.equal(rCapT1.ok, false);
  assert.equal(rCapT1.code, 'CAP_T1');
  assert.equal(draft.features[0].spec_files.length, 16);

  // Move from T2 -> full T1 keeps doc in T2 atomically
  assert.equal(app.assignContextWizardUnassignedDoc('magicorm/docs/new-3.md', 'T2').ok, true);
  assert.ok(draft.tier2Files.includes('magicorm/docs/new-3.md'));
  const rMoveFail = app.assignContextWizardUnassignedDoc('magicorm/docs/new-3.md', 'T1:magicorm');
  assert.equal(rMoveFail.ok, false);
  assert.equal(rMoveFail.code, 'CAP_T1');
  assert.ok(draft.tier2Files.includes('magicorm/docs/new-3.md'));
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-3.md'), 'T2');

  // Locked source and locked target refused
  const rSrcLock = app.assignContextWizardUnassignedDoc('locked/docs/keep.md', 'T2');
  assert.equal(rSrcLock.ok, false);
  assert.equal(rSrcLock.code, 'SOURCE_LOCKED');
  assert.ok(draft.features[1].spec_files.includes('locked/docs/keep.md'));
  const rTargetLock = app.assignContextWizardUnassignedDoc('magicorm/docs/new-4.md', 'T1:locked-core');
  assert.equal(rTargetLock.ok, false);
  assert.equal(rTargetLock.code, 'FEATURE_LOCKED');

  // Manually deleting an adopted doc from spec_files and firing change resets unassignedDecisions to IGNORE
  draft.features[0].spec_files = draft.features[0].spec_files.filter(p => p !== 'magicorm/docs/new-2.md');
  const specInp = createEl('input');
  specInp.setAttribute('data-crw-feat-idx', '0');
  specInp.setAttribute('data-crw-feat-field', 'spec_files');
  specInp.value = draft.features[0].spec_files.join(', ');
  modalEl.dispatchEvent({ type: 'change', target: specInp });
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-2.md'), 'IGNORE');

  // T0 / T2 / T3 caps on both assignContextWizardUnassignedDoc and add-tier* / toggle-lock buttons
  const origT0 = [...draft.tier0Files];
  const origT2 = [...draft.tier2Files];
  const origT3 = [...draft.tier3Files];
  const origLocks = [...draft.lockedPaths];
  draft.tier0Files = Array.from({ length: 32 }, (_, i) => `artifacts/t0-${i}.md`);
  draft.tier2Files = Array.from({ length: 32 }, (_, i) => `docs/t2-${i}.md`);
  draft.tier3Files = Array.from({ length: 64 }, (_, i) => `archive/t3-${i}.md`);
  draft.lockedPaths = Array.from({ length: 64 }, (_, i) => `locks/l-${i}.md`);

  assert.equal(app.assignContextWizardUnassignedDoc('docs/over-t0.md', 'T0').code, 'CAP_T0');
  assert.equal(app.assignContextWizardUnassignedDoc('docs/over-t2.md', 'T2').code, 'CAP_T2');
  assert.equal(app.assignContextWizardUnassignedDoc('docs/over-t3.md', 'T3').code, 'CAP_T3');

  const t0Inp = createEl('input', 'crw-add-tier0-inp');
  t0Inp.value = 'artifacts/over-t0.md';
  domById.set('crw-add-tier0-inp', t0Inp);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('add-tier0') });
  assert.equal(draft.tier0Files.length, 32);

  const t2Inp = createEl('input', 'crw-add-tier2-inp');
  t2Inp.value = 'docs/over-t2.md';
  domById.set('crw-add-tier2-inp', t2Inp);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('add-tier2') });
  assert.equal(draft.tier2Files.length, 32);

  const t3Inp = createEl('input', 'crw-add-tier3-inp');
  t3Inp.value = 'archive/over-t3.md';
  domById.set('crw-add-tier3-inp', t3Inp);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('add-tier3') });
  assert.equal(draft.tier3Files.length, 64);

  await modalEl.dispatchEvent({
    type: 'click',
    target: makeCrwBtn('toggle-lock', { 'data-crw-path': 'docs/over-lock.md' }),
  });
  assert.equal(draft.lockedPaths.length, 64);

  draft.tier0Files = origT0;
  draft.tier2Files = origT2;
  draft.tier3Files = origT3;
  draft.lockedPaths = origLocks;

  // 3) Manual over-limit spec_files (18/16) vs test_commands (17/16) split errors + Step 3 next-step gate + jump button
  draft.features[0].spec_files = Array.from({ length: 18 }, (_, i) => `magicorm/docs/over-${i}.md`);
  const specErr = app.validateContextRefreshDraft(draft);
  assert.equal(specErr.ok, false);
  assert.equal(specErr.jumpStep, 3);
  assert.equal(specErr.errorFeatureIdx, 0);
  assert.equal(specErr.errorField, 'spec_files');
  assert.ok(specErr.error.includes('关联规范文档（18/16）'));
  assert.equal(specErr.error.includes('文档/测试命令均不能超过'), false);

  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('next-step') });
  assert.equal(app.state.ctxRefreshWizard.step, 3, 'next-step on Step 3 must block over-limit specs');
  const errStep3Html = bodyEl.innerHTML;
  assert.ok(errStep3Html.includes('data-crw-action="focus-error-feature"'));
  assert.ok(errStep3Html.includes('超上限 (+2)'));
  assert.ok(errStep3Html.includes('data-crw-feat-card="0" class="p-3 rounded-xl border border-rose-300 bg-rose-50/40'));
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(errStep3Html), false);

  // Restore specs, overflow test_commands (17/16)
  draft.features[0].spec_files = existingMagicormSpecs;
  draft.features[0].test_commands = Array.from({ length: 17 }, (_, i) => `echo test-${i}`);
  const cmdErr = app.validateContextRefreshDraft(draft);
  assert.equal(cmdErr.ok, false);
  assert.equal(cmdErr.jumpStep, 3);
  assert.equal(cmdErr.errorFeatureIdx, 0);
  assert.equal(cmdErr.errorField, 'test_commands');
  assert.ok(cmdErr.error.includes('守卫测试命令（17/16）'));
  assert.equal(cmdErr.error.includes('文档/测试命令均不能超过'), false);

  // 4) readContextManifestForm also splits reference doc vs guard command errors
  app.openPatchWorkspaceModal('WS-CAP-UX');
  const featuresListEl = domById.get('pm-ctx-features-list');
  assert.ok(featuresListEl.innerHTML.includes('14/16'));
  featuresListEl._ctxRows[0]._fields.spec_files.value = Array.from({ length: 18 }, (_, i) => `magicorm/docs/m-${i}.md`).join(', ');
  const patchSpecErr = app.readContextManifestForm();
  assert.equal(patchSpecErr.ok, false);
  assert.ok(patchSpecErr.error.includes('参考文档（18/16）'));
  featuresListEl._ctxRows[0]._fields.spec_files.value = 'magicorm/docs/ok.md';
  featuresListEl._ctxRows[0]._fields.test_commands.value = Array.from({ length: 17 }, (_, i) => `echo c-${i}`).join('\n');
  const patchCmdErr = app.readContextManifestForm();
  assert.equal(patchCmdErr.ok, false);
  assert.ok(patchCmdErr.error.includes('守卫测试命令（17/16）'));

  // 5) closing wizard resets errorFeatureIdx and errorField
  app.closeContextRefreshWizard({ force: true });
  assert.equal(app.state.ctxRefreshWizard.errorFeatureIdx, null);
  assert.equal(app.state.ctxRefreshWizard.errorField, null);
});

test('RCY-C870FA153BF8 F-01 & F-02: spec_files edits unlock/relock unassigned dropdowns in place and feature removals remap/clear errorFeatureIdx', async () => {
  const existingMagicormSpecs = Array.from({ length: 14 }, (_, i) => `magicorm/docs/spec-${i}.md`);
  const previewResp = {
    workspace_id: 'WS-RCY-F01-F02',
    metadata_version: 55,
    workspace_status: 'IDLE',
    scan_source: 'LIVE_NODE',
    effective_mode: 'RULE',
    llm_available: false,
    common_goal: 'Verify F-01 and F-02 fixes',
    current_manifest: {
      tier0_charter_files: ['artifacts/charter.md'],
      tier2_index_files: ['README.md'],
      tier3_archive_files: [],
      feature_context_map: [
        {
          feature_key: 'magicorm',
          match_keywords: ['orm'],
          spec_files: existingMagicormSpecs,
          test_commands: [],
          weight: 85,
        },
        {
          feature_key: 'locked-core',
          match_keywords: ['locked'],
          spec_files: ['locked/docs/keep.md'],
          test_commands: [],
          weight: 80,
          locked: true,
        },
      ],
      reanchor_turn_interval: 10,
      reanchor_delta_bytes: 131072,
      tier_weights: { t0: 100, t1: 80, t2: 50, t3: 10 },
      charter_notes: [],
      pinned_t2_notes: [],
      locked_paths: [],
    },
    proposed_manifest: null,
    tier0_signals: [],
    tier2_signals: [],
    tier3_signals: [],
    feature_suggestions: [],
    unassigned_docs: [
      {
        path: 'magicorm/docs/new-1.md',
        exists: true,
        size_bytes: 100,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: 'match magicorm',
        suggested_feature_key: 'magicorm',
      },
      {
        path: 'magicorm/docs/new-2.md',
        exists: true,
        size_bytes: 100,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: 'match magicorm',
        suggested_feature_key: 'magicorm',
      },
      {
        path: 'magicorm/docs/new-3.md',
        exists: true,
        size_bytes: 100,
        suggested_tier: 'T1',
        status: 'UNASSIGNED',
        locked: false,
        reason: 'match magicorm',
        suggested_feature_key: 'magicorm',
      },
    ],
    recent_deliveries: [],
    warnings: [],
    data_hotspots: [],
    scanned_at: '2026-12-24T02:10:00Z',
  };
  previewResp.proposed_manifest = previewResp.current_manifest;

  const { app, domById, createEl } = createV25ConsoleHarness({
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
    previewWorkspaceContextRefresh: async () => previewResp,
  });

  const wsObj = {
    workspace_id: 'WS-RCY-F01-F02',
    name: 'magicPlatform',
    status: 'IDLE',
    priority: 'P1',
    common_goal: 'Verify F-01 and F-02 fixes',
    retention_policy: { mode: 'CONTEXT_ONLY' },
    default_input_timeout: { policy: 'KEEP_WAITING' },
    allow_auto_plan_mutation: false,
    metadata_version: 55,
    context_manifest: previewResp.current_manifest,
  };
  app.state.workspaces = [wsObj];
  app.state.allWorkspaces = [wsObj];

  await app.openContextRefreshWizard('WS-RCY-F01-F02');
  const modalEl = domById.get('context-refresh-wizard-modal');
  const bodyEl = domById.get('crw-body');
  const makeCrwBtn = (action, extra = {}) => {
    const b = createEl('button');
    b.setAttribute('data-crw-action', action);
    for (const [k, v] of Object.entries(extra)) b.setAttribute(k, v);
    b.closest = sel => (sel === '[data-crw-action]' ? b : null);
    return b;
  };

  // --- F-01: 16/16 full -> manually delete 2 specs (16 -> 14) unlocks dropdown options & hides badge in place ---
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('go-step', { 'data-crw-step': '3' }) });
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('adopt-all-unassigned') });
  const draft = app.state.ctxRefreshWizard.draft;
  assert.equal(draft.features[0].spec_files.length, 16);
  const htmlFull = bodyEl.innerHTML;
  assert.ok(htmlFull.includes('data-crw-rec-status="magicorm/docs/new-3.md"'));
  assert.ok(htmlFull.includes('data-crw-rec-choice="T1:magicorm"'));
  assert.ok(htmlFull.includes('目标已满 16/16'));

  // Build mock select/option/badge elements matching rendered Step 3 DOM
  const makeOpt = (val, text, disabled = false) => {
    const o = createEl('option');
    o.value = val;
    o.textContent = text;
    o.disabled = disabled;
    o.setAttribute('value', val);
    return o;
  };
  const makeDocSelect = (docPath, selectedVal) => {
    const s = createEl('select');
    s.setAttribute('data-crw-unassigned-doc', docPath);
    s.value = selectedVal;
    s.options = [
      makeOpt('IGNORE', '暂不纳入', false),
      makeOpt('T0', '纳入 T0 核心宪法', false),
      makeOpt(
        'T1:magicorm',
        selectedVal === 'T1:magicorm' ? '归入 T1 · magicorm（已满 16/16）' : '归入 T1 · magicorm（已满 16/16）',
        selectedVal !== 'T1:magicorm'
      ),
      makeOpt('T1:locked-core', '归入 T1 · locked-core（🔒 已锁定）', true),
      makeOpt('T2', '纳入 T2 活跃索引', false),
      makeOpt('T3', '归档至 T3', false),
    ];
    return s;
  };
  const selNew2 = makeDocSelect('magicorm/docs/new-2.md', 'T1:magicorm');
  const selNew3 = makeDocSelect('magicorm/docs/new-3.md', 'IGNORE');
  const badgeNew3 = createEl('span');
  badgeNew3.setAttribute('data-crw-rec-status', 'magicorm/docs/new-3.md');
  badgeNew3.setAttribute('data-crw-rec-choice', 'T1:magicorm');
  badgeNew3.textContent = '目标已满 16/16';
  const counterEl = createEl('span');
  counterEl.textContent = '16/16';
  bodyEl.querySelector = sel => (sel === '[data-crw-feat-counter="0:spec_files"]' ? counterEl : null);
  bodyEl.querySelectorAll = sel => {
    if (sel === '[data-crw-unassigned-doc]') return [selNew2, selNew3];
    if (sel === '[data-crw-rec-status]') return [badgeNew3];
    return [];
  };

  // Dispatch input reducing magicorm.spec_files from 16 -> 14 (removing spec-0.md and adopted new-2.md)
  const reducedSpecs = draft.features[0].spec_files.filter(
    p => p !== 'magicorm/docs/spec-0.md' && p !== 'magicorm/docs/new-2.md'
  );
  assert.equal(reducedSpecs.length, 14);
  const specInp = createEl('input');
  specInp.setAttribute('data-crw-feat-idx', '0');
  specInp.setAttribute('data-crw-feat-field', 'spec_files');
  specInp.value = reducedSpecs.join(', ');
  modalEl.dispatchEvent({ type: 'input', target: specInp });
  modalEl.dispatchEvent({ type: 'change', target: specInp });

  const new3OptMagic = selNew3.options.find(o => o.value === 'T1:magicorm');
  assert.equal(new3OptMagic.disabled, false, 'option must unlock in place when spec_files drops to 14/16');
  assert.equal(new3OptMagic.textContent, '归入 T1 · magicorm (14/16)');
  assert.equal(badgeNew3.textContent, '');
  assert.equal(badgeNew3.classList.contains('hidden'), true);
  assert.equal(selNew2.value, 'IGNORE');
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-2.md'), 'IGNORE');
  assert.equal(selNew3.options.find(o => o.value === 'T1:locked-core').disabled, true);

  // Subsequent manual selection of T1:magicorm for new-3.md succeeds (14 -> 15)
  selNew3.value = 'T1:magicorm';
  modalEl.dispatchEvent({ type: 'change', target: selNew3 });
  assert.equal(draft.features[0].spec_files.length, 15);
  assert.equal(draft.unassignedDecisions.get('magicorm/docs/new-3.md'), 'T1:magicorm');

  // Re-attach mock querySelectorAll (renderContextRefreshWizard rewrote innerHTML, same bodyEl keeps props) and grow back to 16/16
  badgeNew3.textContent = '';
  badgeNew3.classList.add('hidden');
  selNew3.value = 'IGNORE';
  draft.unassignedDecisions.set('magicorm/docs/new-3.md', 'IGNORE');
  specInp.value = [...reducedSpecs, 'magicorm/docs/spec-0.md', 'magicorm/docs/new-2.md'].join(', ');
  modalEl.dispatchEvent({ type: 'input', target: specInp });
  assert.equal(new3OptMagic.disabled, true, 'option must re-disable when spec_files reaches 16/16');
  assert.equal(new3OptMagic.textContent, '归入 T1 · magicorm（已满 16/16）');
  assert.equal(badgeNew3.textContent, '目标已满 16/16');
  assert.equal(badgeNew3.classList.contains('hidden'), false);

  // --- F-02: remove-feature & remove-empty-shell-features remap or clear wiz.errorFeatureIdx ---
  delete bodyEl.querySelector;
  delete bodyEl.querySelectorAll;
  const wiz = app.state.ctxRefreshWizard;
  wiz.preview.feature_suggestions = [
    { is_new_proposal: false, is_empty_shell: true, entry: { feature_key: 'shell-0' } },
    { is_new_proposal: false, is_empty_shell: false, entry: { feature_key: 'helper-1' } },
    { is_new_proposal: false, is_empty_shell: false, entry: { feature_key: 'bad-2' } },
    { is_new_proposal: false, is_empty_shell: true, entry: { feature_key: 'shell-3' } },
  ];
  draft.features = [
    { feature_key: 'shell-0', match_keywords: [], spec_files: [], test_commands: [], repo_ids: [], path_prefixes: [], weight: 80, _weightText: '80', locked: false },
    { feature_key: 'helper-1', match_keywords: ['h'], spec_files: [], test_commands: [], repo_ids: [], path_prefixes: [], weight: 80, _weightText: '80', locked: false },
    { feature_key: 'bad-2', match_keywords: ['b'], spec_files: Array.from({ length: 18 }, (_, i) => `bad/docs/d-${i}.md`), test_commands: [], repo_ids: [], path_prefixes: [], weight: 80, _weightText: '80', locked: false },
    { feature_key: 'shell-3', match_keywords: [], spec_files: [], test_commands: [], repo_ids: [], path_prefixes: [], weight: 80, _weightText: '80', locked: false },
  ];
  wiz.step = 3;
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('next-step') });
  assert.equal(wiz.errorFeatureIdx, 2);
  assert.equal(wiz.errorField, 'spec_files');
  assert.ok(bodyEl.innerHTML.includes('data-crw-feat-card="2" class="p-3 rounded-xl border border-rose-300 bg-rose-50/40'));

  // Remove helper-1 (idx=1 < 2) -> errorFeatureIdx remaps 2 -> 1 (still bad-2)
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-feature', { 'data-crw-idx': '1' }) });
  assert.equal(draft.features[1].feature_key, 'bad-2');
  assert.equal(wiz.errorFeatureIdx, 1);
  assert.ok(wiz.error && wiz.error.includes('bad-2'));
  assert.ok(bodyEl.innerHTML.includes('data-crw-action="focus-error-feature"'));
  assert.ok(bodyEl.innerHTML.includes('data-crw-feat-card="1" class="p-3 rounded-xl border border-rose-300 bg-rose-50/40'));

  // Remove empty shells (shell-0 before bad-2, shell-3 after bad-2) -> errorFeatureIdx remaps 1 -> 0
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-empty-shell-features') });
  assert.deepEqual(Array.from(draft.features.map(f => f.feature_key)), ['bad-2']);
  assert.equal(wiz.errorFeatureIdx, 0);
  assert.ok(wiz.error && wiz.error.includes('bad-2'));
  assert.ok(bodyEl.innerHTML.includes('data-crw-feat-card="0" class="p-3 rounded-xl border border-rose-300 bg-rose-50/40'));

  // Remove bad-2 itself -> error state cleared completely
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-feature', { 'data-crw-idx': '0' }) });
  assert.equal(wiz.error, null);
  assert.equal(wiz.errorFeatureIdx, null);
  assert.equal(wiz.errorField, null);
  assert.equal(bodyEl.innerHTML.includes('data-crw-action="focus-error-feature"'), false);

  // Offending feature IS an empty shell -> remove-empty-shell-features clears error state cleanly
  wiz.preview.feature_suggestions = [
    { is_new_proposal: false, is_empty_shell: true, entry: { feature_key: 'bad-shell' } },
  ];
  draft.features = [
    { feature_key: 'bad-shell', match_keywords: [], spec_files: [], test_commands: [], repo_ids: [], path_prefixes: [], weight: 0, _weightText: '0', locked: false },
  ];
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('next-step') });
  assert.equal(wiz.errorFeatureIdx, 0);
  await modalEl.dispatchEvent({ type: 'click', target: makeCrwBtn('remove-empty-shell-features') });
  assert.equal(draft.features.length, 0);
  assert.equal(wiz.error, null);
  assert.equal(wiz.errorFeatureIdx, null);
  assert.equal(wiz.errorField, null);
  assert.equal(bodyEl.innerHTML.includes('data-crw-action="focus-error-feature"'), false);
  assert.equal(/<[a-z][^>]*\s+on[a-z]+\s*=/i.test(bodyEl.innerHTML), false);
});
