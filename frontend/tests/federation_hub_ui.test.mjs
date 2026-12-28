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
      if (inBody && depth === 0) return src.slice(start, i + 1);
    }
  }
  throw new Error(`unclosed function ${name}`);
}

test('v2.14 Phase 2 preserves 5 nav buttons, HTML anchors, and zero-inline CSP invariant', () => {
  const navButtons = htmlSrc.match(/<button[^>]+data-tab="[^"]+"[^>]*class="nav-btn/g) || [];
  assert.equal(navButtons.length, 5, 'left sidebar must keep exactly 5 main nav items');

  for (const id of [
    'topo-view-federation-btn',
    'topo-fed-role-badge',
    'topo-fed-pending-badge',
    'topology-federation-view',
    'open-federation-view-btn',
    'fed-member-modal',
    'fed-member-form',
    'fed-member-token',
    'fed-token-modal',
    'fed-token-form',
    'fed-token-issued-box',
    'fed-token-issued-value',
    'fed-asset-sync-modal',
    'fed-asset-sync-modal-body',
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

test('v2.14 Phase 2 dismissLayers preserves z-index ordering invariant', () => {
  const attIdx = appSrc.indexOf("id: 'draft-att-preview-modal'");
  const siIdx = appSrc.indexOf("id: 'self-inspection-modal'");
  const impIdx = appSrc.indexOf("id: 'ws-import-modal'");
  const expIdx = appSrc.indexOf("id: 'ws-export-modal'");
  const fedAssetIdx = appSrc.indexOf("id: 'fed-asset-sync-modal'");
  const fedTokenIdx = appSrc.indexOf("id: 'fed-token-modal'");
  const fedMemberIdx = appSrc.indexOf("id: 'fed-member-modal'");
  const cleanupIdx = appSrc.indexOf("id: 'draft-cleanup-modal'");
  assert.ok(
    attIdx > 0 &&
      siIdx > attIdx &&
      impIdx > siIdx &&
      expIdx > impIdx &&
      fedAssetIdx > expIdx &&
      fedTokenIdx > fedAssetIdx &&
      fedMemberIdx > fedTokenIdx &&
      cleanupIdx > fedMemberIdx,
    'dismissLayers z-index order mismatch for federation modals'
  );
});

test('v2.14 Phase 2 TaskFlowApiClient exposes all 20 federation endpoints', async () => {
  const calls = [];
  const modSrc = `${apiSrc.replace(/export\s+class\s+TaskFlowApiClient/, 'class TaskFlowApiClient')}\nglobalThis.__ApiClient = TaskFlowApiClient;`;
  const sandbox = {
    URLSearchParams,
    encodeURIComponent,
    fetch: async (url, opts = {}) => {
      calls.push({ url: String(url), method: opts.method || 'GET' });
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

  await client.getFederationConfig();
  await client.updateFederationConfig({ role: 'HUB' });
  await client.listFederationMembers();
  await client.createFederationMember({ name: 'm1', endpoint_url: 'https://m1', peer_token: 't' });
  await client.patchFederationMember('FM-1', { name: 'm1b' });
  await client.deleteFederationMember('FM-1');
  await client.openFederationChannel('FM-1', {});
  await client.closeFederationChannel('FM-1');
  await client.refreshFederationCatalog('FM-1');
  await client.previewFederationDistribute('FM-1', {});
  await client.executeFederationDistribute('FM-1', {});
  await client.previewFederationAbsorb('FM-1', {});
  await client.executeFederationAbsorb('FM-1', {});
  await client.listFederationHubLinks({ sync_status: 'PENDING_PUSH' });
  await client.listFederationHubAudits({ limit: 10 });
  await client.listFederationMemberTokens();
  await client.createFederationMemberToken({ label: 'k1', scope: 'ASSETS_SYNC' });
  await client.revokeFederationMemberToken('FTOK-1');
  await client.listFederationMemberLinks();
  await client.detachFederationMemberAsset('FLNK-1');

  assert.equal(calls.length, 20);
  assert.ok(calls.some(c => c.method === 'PUT' && c.url.endsWith('/federation/config')));
  assert.ok(calls.some(c => c.method === 'POST' && c.url.endsWith('/federation/hub/members/FM-1/channel/open')));
  assert.ok(calls.some(c => c.method === 'POST' && c.url.endsWith('/federation/hub/members/FM-1/assets/absorb')));
  assert.ok(calls.some(c => c.method === 'GET' && c.url.includes('/federation/hub/assets/links?sync_status=PENDING_PUSH')));
  assert.ok(calls.some(c => c.method === 'DELETE' && c.url.endsWith('/federation/member/tokens/FTOK-1')));
  assert.ok(calls.some(c => c.method === 'POST' && c.url.endsWith('/federation/member/assets/FLNK-1/detach')));
});

test('v2.14 Phase 2 role-aware rendering, honest snapshot, HUB_MANAGED guard, close guards, scrollTop, and reqSeq', async () => {
  const host = { innerHTML: '' };
  const roleBadge = { textContent: '', _hidden: true, classList: { add() { roleBadge._hidden = true; }, remove() { roleBadge._hidden = false; } } };
  const pendingBadge = { textContent: '', _hidden: true, classList: { toggle(_, f) { pendingBadge._hidden = Boolean(f); } } };
  const memberTokInput = { value: 'tfed_secret_plaintext' };
  const issuedVal = { textContent: 'tfed_one_time_secret' };
  const issuedBox = { classList: { add() {}, remove() {} } };
  const makeModal = () => {
    const el = { _hidden: false };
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
  const modals = {
    'fed-member-modal': makeModal(),
    'fed-token-modal': makeModal(),
    'fed-asset-sync-modal': makeModal(),
    'fed-member-modal-body': { scrollTop: 120 },
    'fed-token-modal-body': { scrollTop: 90 },
    'fed-asset-sync-modal-body': { scrollTop: 140 },
    'fed-member-token': memberTokInput,
    'fed-token-issued-value': issuedVal,
    'fed-token-issued-box': issuedBox,
  };

  let resolveSlow;
  const slowCfg = new Promise(r => {
    resolveSlow = r;
  });

  const closeStart = appSrc.indexOf('function closeModal(id) {');
  const closeEnd = appSrc.indexOf("  } else if (id === 'patch-workspace-modal') {", closeStart);
  assert.ok(closeStart > 0 && closeEnd > closeStart);
  const closeSnippet = `${appSrc.slice(closeStart, closeEnd)}\n  }\n}`;

  const sandbox = {
    state: {
      activeTab: 'topology',
      topoSubView: 'federation',
      federation: {
        config: { role: 'STANDALONE', cluster_id: 'CLS-1', cluster_name: 'Solo', default_channel_idle_secs: 900 },
        members: [],
        hubLinks: [],
        memberLinks: [],
        tokens: [],
        audits: [],
        loading: false,
        saving: false,
        error: null,
        reqSeq: 0,
        memberModal: { open: true, memberId: null, submitting: true },
        tokenModal: { open: true, submitting: false, issuedToken: 'tfed_one_time_secret' },
        syncModal: { open: true, direction: 'DISTRIBUTE', memberId: 'FM-1', step: 'select', selected: [], loading: true, submitting: false, reqSeq: 2 },
      },
    },
    document: {
      getElementById(id) {
        if (id === 'topology-federation-view') return host;
        if (id === 'topo-fed-role-badge') return roleBadge;
        if (id === 'topo-fed-pending-badge') return pendingBadge;
        return modals[id] || null;
      },
    },
    api: {
      getFederationConfig: () => slowCfg,
    },
    renderResourcesPage() {},
    openModal() {},
    resetSelfInspectionModalState() {},
    resetWsExportModalState() {},
    cleanupAndResetWsImportModalState() {},
    closeQuickFilePreview() {},
    closeWorkspaceGitDiffModal() {},
    resetCreatePdsModalUI() {},
    resetCreateWorkspaceGovernanceUI() {},
    resetSecretInputs() {},
    renderCwSourceDraftBanner() {},
    setConfirmModalBusyUi() {},
    esc: s => String(s ?? '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;'),
  };

  vm.runInNewContext(
    [
      extractFunc(appSrc, 'getMemberHubManagedLink'),
      extractFunc(appSrc, 'renderFedManagedBadgeHtml'),
      extractFunc(appSrc, 'syncTopologyFedBadges'),
      extractFunc(appSrc, 'resetFedMemberModalState'),
      extractFunc(appSrc, 'resetFedTokenModalState'),
      extractFunc(appSrc, 'resetFedAssetSyncModalState'),
      extractFunc(appSrc, 'renderFedRoleBarHtml'),
      extractFunc(appSrc, 'renderFederationView'),
      extractFunc(appSrc, 'refreshFederationView'),
      extractFunc(appSrc, 'openFedMemberModal'),
      extractFunc(appSrc, 'openFedTokenModal'),
      closeSnippet,
    ].join('\n'),
    sandbox
  );

  // STANDALONE view
  sandbox.renderFederationView();
  assert.ok(host.innerHTML.includes('独立单集群模式'));

  // HUB view shows honest last_synced_at snapshot, explicit closed channel badge, and PENDING_PUSH badge
  sandbox.state.federation.config.role = 'HUB';
  sandbox.state.federation.members = [
    {
      member_id: 'FM-1',
      remote_cluster_id: 'CLS-MEM',
      name: 'member-prod',
      endpoint_url: 'https://mem.internal',
      channel_open: false,
      pending_push_count: 3,
      last_synced_at: '2026-12-28T01:00:00Z',
      last_catalog_snapshot: { workspaces: [{}], credentials: [{}, {}], shared_resources: [] },
    },
  ];
  sandbox.syncTopologyFedBadges();
  assert.equal(roleBadge.textContent, 'HUB');
  assert.equal(pendingBadge.textContent, '3');
  sandbox.renderFederationView();
  assert.ok(host.innerHTML.includes('通道未开启'));
  assert.ok(host.innerHTML.includes('2026-12-28T01:00:00Z'));
  assert.ok(host.innerHTML.includes('待推送 3 项'));
  assert.ok(host.innerHTML.includes('推送待同步项 (3)'));

  // MEMBER view & HUB_MANAGED helper
  sandbox.state.federation.config.role = 'MEMBER';
  sandbox.state.federation.memberLinks = [
    {
      link_id: 'FLNK-1',
      side: 'MEMBER',
      remote_cluster_id: 'CLS-HUB',
      asset_kind: 'CREDENTIAL',
      hub_asset_id: 'CRED-H1',
      member_asset_id: 'CRED-M1',
      ownership_mode: 'HUB_MANAGED',
      sync_status: 'IN_SYNC',
    },
  ];
  assert.equal(sandbox.getMemberHubManagedLink('CREDENTIAL', 'CRED-M1')?.link_id, 'FLNK-1');
  sandbox.renderFederationView();
  assert.ok(host.innerHTML.includes('联邦托管 · 只读'));
  assert.ok(host.innerHTML.includes('data-fed-detach-link="FLNK-1"'));

  // Busy guards block close; idle close clears sensitive token values
  sandbox.closeModal('fed-member-modal');
  assert.equal(modals['fed-member-modal']._hidden, false);
  sandbox.closeModal('fed-asset-sync-modal');
  assert.equal(modals['fed-asset-sync-modal']._hidden, false);

  sandbox.state.federation.memberModal.submitting = false;
  sandbox.closeModal('fed-member-modal');
  assert.equal(modals['fed-member-modal']._hidden, true);
  assert.equal(memberTokInput.value, '');

  sandbox.closeModal('fed-token-modal');
  assert.equal(modals['fed-token-modal']._hidden, true);
  assert.equal(issuedVal.textContent, '');
  assert.equal(sandbox.state.federation.tokenModal.issuedToken, '');

  // scrollTop reset on open
  sandbox.openFedMemberModal();
  assert.equal(modals['fed-member-modal-body'].scrollTop, 0);
  sandbox.openFedTokenModal();
  assert.equal(modals['fed-token-modal-body'].scrollTop, 0);

  // Stale reqSeq drop
  sandbox.refreshFederationView();
  sandbox.state.federation.reqSeq += 1;
  resolveSlow({ role: 'HUB', cluster_id: 'STALE', cluster_name: 'Stale' });
  await Promise.resolve();
  await Promise.resolve();
  assert.equal(sandbox.state.federation.config.role, 'MEMBER', 'stale federation config must be dropped');
});
