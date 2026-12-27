import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const feRoot = path.resolve(__dirname, '..');
const htmlSrc = fs.readFileSync(path.join(feRoot, 'index.html'), 'utf8');
const apiSrc = fs.readFileSync(path.join(feRoot, 'src/api.js'), 'utf8');
const draftsSrc = fs.readFileSync(path.join(feRoot, 'src/drafts.js'), 'utf8');
const appSrc = fs.readFileSync(path.join(feRoot, 'src/app.js'), 'utf8');

function extractFunc(src, name) {
  const asyncMarker = `async function ${name}(`;
  const syncMarker = `function ${name}(`;
  const asyncIdx = src.indexOf(asyncMarker);
  const start = asyncIdx >= 0 ? asyncIdx : src.indexOf(syncMarker);
  assert.ok(start >= 0, `function ${name} not found`);
  let depth = 0;
  let inBody = false;
  for (let i = start; i < src.length; i++) {
    const ch = src[i];
    if (ch === '{') {
      depth++;
      inBody = true;
    } else if (ch === '}') {
      depth--;
      if (inBody && depth === 0) {
        return src.slice(start, i + 1);
      }
    }
  }
  throw new Error(`unclosed function ${name}`);
}

test('v2.14 portability HTML anchors and zero-inline CSP invariant', () => {
  for (const id of [
    'ws-open-import-btn',
    'wc-act-export-portability',
    'ws-export-modal',
    'ws-import-modal',
    'ws-export-modal-body',
    'ws-import-modal-body',
  ]) {
    assert.ok(htmlSrc.includes(`id="${id}"`), `missing #${id} in index.html`);
  }

  const inlineEventRe =
    /<[^>]*\s+on(?:click|dblclick|change|input|submit|keydown|keyup|keypress|focus|blur|load|error|mouse\w+|pointer\w+|touch\w+|drag\w+|drop|contextmenu)\s*=/i;
  for (const [label, src] of [
    ['index.html', htmlSrc],
    ['api.js', apiSrc],
    ['drafts.js', draftsSrc],
    ['app.js', appSrc],
  ]) {
    const hit = src.match(inlineEventRe);
    assert.equal(hit, null, `forbidden inline event handler in ${label}: ${hit?.[0]}`);
  }
});

test('v2.14 dismissLayers z-index ordering preserves v2.20 assertion', () => {
  const attIdx = appSrc.indexOf("id: 'draft-att-preview-modal'");
  const siIdx = appSrc.indexOf("id: 'self-inspection-modal'");
  const impIdx = appSrc.indexOf("id: 'ws-import-modal'");
  const expIdx = appSrc.indexOf("id: 'ws-export-modal'");
  const cleanupIdx = appSrc.indexOf("id: 'draft-cleanup-modal'");
  assert.ok(
    attIdx > 0 && siIdx > attIdx && impIdx > siIdx && expIdx > impIdx && cleanupIdx > expIdx,
    `dismissLayers order invalid: att=${attIdx}, si=${siIdx}, imp=${impIdx}, exp=${expIdx}, cleanup=${cleanupIdx}`
  );
});

test('v2.14 closeModal guards busy state and cancels unapplied import staging only', async () => {
  const closeStart = appSrc.indexOf('function closeModal(id) {');
  const closeEnd = appSrc.indexOf("  } else if (id === 'patch-workspace-modal') {", closeStart);
  assert.ok(closeStart > 0 && closeEnd > closeStart);
  const closeSnippet = `${appSrc.slice(closeStart, closeEnd)}\n  }\n}`;

  const resetExpFn = extractFunc(appSrc, 'resetWsExportModalState');
  const cleanupImpFn = extractFunc(appSrc, 'cleanupAndResetWsImportModalState');

  const cancelled = [];
  const makeEl = () => {
    const el = { _hidden: false, textContent: '' };
    el.classList = {
      add(c) {
        if (c === 'hidden') el._hidden = true;
      },
      remove(c) {
        if (c === 'hidden') el._hidden = false;
      },
    };
    return el;
  };
  const els = {
    'ws-export-modal': makeEl(),
    'ws-export-modal-error': makeEl(),
    'ws-import-modal': makeEl(),
    'ws-import-modal-error': makeEl(),
  };

  const sandbox = {
    state: {
      wsExport: { open: true, submitting: true, reqSeq: 3, wsId: 'WS-1' },
      wsImport: { open: true, inspecting: true, applying: false, stagingId: 'STG-1', step: 'upload', reqSeq: 5 },
    },
    document: { getElementById: id => els[id] || null },
    api: {
      cancelWorkspaceImportStaging(sid) {
        cancelled.push(sid);
        return Promise.resolve({ ok: true });
      },
    },
    resetSelfInspectionModalState() {},
    closeQuickFilePreview() {},
    closeWorkspaceGitDiffModal() {},
    resetCreatePdsModalUI() {},
    resetCreateWorkspaceGovernanceUI() {},
    resetSecretInputs() {},
    renderCwSourceDraftBanner() {},
    setConfirmModalBusyUi() {},
  };
  vm.runInNewContext(`${resetExpFn}\n${cleanupImpFn}\n${closeSnippet}`, sandbox);

  // Busy guards block close
  sandbox.closeModal('ws-export-modal');
  assert.equal(els['ws-export-modal']._hidden, false);
  sandbox.closeModal('ws-import-modal');
  assert.equal(els['ws-import-modal']._hidden, false);
  assert.deepEqual(cancelled, []);

  // Closing unapplied import cancels staging & increments reqSeq
  sandbox.state.wsImport.inspecting = false;
  sandbox.state.wsImport.step = 'configure';
  sandbox.closeModal('ws-import-modal');
  assert.equal(els['ws-import-modal']._hidden, true);
  assert.deepEqual(cancelled, ['STG-1']);
  assert.equal(sandbox.state.wsImport.reqSeq, 6);

  // Closing completed import (step === 'done') does NOT cancel staging
  sandbox.state.wsImport = { open: true, inspecting: false, applying: false, stagingId: 'STG-2', step: 'done', reqSeq: 10 };
  els['ws-import-modal']._hidden = false;
  sandbox.closeModal('ws-import-modal');
  assert.equal(els['ws-import-modal']._hidden, true);
  assert.deepEqual(cancelled, ['STG-1']);

  // Closing idle export resets state & increments reqSeq
  sandbox.state.wsExport.submitting = false;
  sandbox.closeModal('ws-export-modal');
  assert.equal(els['ws-export-modal']._hidden, true);
  assert.equal(sandbox.state.wsExport.reqSeq, 4);
  assert.equal(sandbox.state.wsExport.wsId, '');
});

test('v2.14 scrollTop reset, reqSeq stale drop, badges, banners, and migrated_out confirm gate', async () => {
  const openExpFn = extractFunc(appSrc, 'openWsExportModal');
  const loadPfFn = extractFunc(appSrc, 'loadWsExportPreflight');
  const openImpFn = extractFunc(appSrc, 'openWsImportModal');
  const badgeFn = extractFunc(appSrc, 'renderMigratedOutBadgeHtml');
  const detailBannerFn = extractFunc(appSrc, 'renderMigratedOutDetailBannerHtml');
  const pendingBannerFn = extractFunc(appSrc, 'renderPortabilityPendingCredsBannerHtml');

  const expBody = { scrollTop: 320 };
  const impBody = { scrollTop: 180 };
  const makeModal = () => ({ classList: { add() {}, remove() {} } });
  let resolveSlow;
  const slowPromise = new Promise(r => {
    resolveSlow = r;
  });

  const sandbox = {
    state: { wsExport: { reqSeq: 0 }, wsImport: { reqSeq: 0 } },
    document: {
      getElementById(id) {
        if (id === 'ws-export-modal-body') return expBody;
        if (id === 'ws-import-modal-body') return impBody;
        if (id === 'ws-export-modal' || id === 'ws-import-modal') return makeModal();
        if (id === 'ws-export-modal-sub') return { textContent: '' };
        return null;
      },
    },
    api: { preflightWorkspaceExport: () => slowPromise },
    renderWsExportModal() {},
    renderWsImportModal() {},
    normalizeWorkspaceStatusKey: s => String(s || '').toUpperCase(),
    esc: s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'),
  };
  vm.runInNewContext(
    `${openExpFn}\n${loadPfFn}\n${openImpFn}\n${badgeFn}\n${detailBannerFn}\n${pendingBannerFn}`,
    sandbox
  );

  // scrollTop reset & stale reqSeq drop
  sandbox.openWsExportModal('WS-MIG-1');
  assert.equal(expBody.scrollTop, 0);
  // Advance reqSeq before slow preflight resolves
  sandbox.state.wsExport.reqSeq += 1;
  resolveSlow({ workspace_status: 'PAUSED', dependencies: [] });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(sandbox.state.wsExport.preflight, null, 'stale preflight response must be dropped');

  sandbox.openWsImportModal();
  assert.equal(impBody.scrollTop, 0);

  // Migrated-out badge & detail banner
  const migratedWs = {
    workspace_id: 'WS-M1',
    status: 'PAUSED',
    migrated_out_meta: { mode: 'MIGRATE', target_cluster_label: 'cluster-b' },
    portability_pending_creds: [
      { dep_key: 'cred:C1', source_label: 'git-token', usage_site: 'git_source.credential_ref' },
    ],
  };
  assert.ok(sandbox.renderMigratedOutBadgeHtml(migratedWs).includes('已迁出 · 已暂停'));
  assert.ok(sandbox.renderMigratedOutDetailBannerHtml(migratedWs).includes('cluster-b'));
  assert.equal(sandbox.renderMigratedOutBadgeHtml({ status: 'ACTIVE', migrated_out_meta: {} }), '');

  const pendingHtml = sandbox.renderPortabilityPendingCredsBannerHtml(migratedWs);
  assert.ok(pendingHtml.includes('待重绑凭证（已阻止启动）'));
  assert.ok(pendingHtml.includes('git-token'));
  assert.ok(pendingHtml.includes('data-action="open-patch"'));

  // Confirm gate exists before START/RESUME on migrated_out_meta
  assert.ok(appSrc.includes('确认重启已迁出工作区？'));
  assert.ok(appSrc.includes('preCachedWs?.migrated_out_meta'));
});
