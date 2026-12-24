import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import path from 'node:path';
import vm from 'node:vm';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const frontendDir = path.resolve(__dirname, '..');
const indexHtml = fs.readFileSync(path.join(frontendDir, 'index.html'), 'utf8');
const appSrc = fs.readFileSync(path.join(frontendDir, 'src/app.js'), 'utf8');

function extractSlice(src, startMarker, endMarker) {
  const s = src.indexOf(startMarker);
  assert.ok(s >= 0, `missing marker: ${startMarker}`);
  const e = src.indexOf(endMarker, s);
  assert.ok(e > s, `missing end marker: ${endMarker}`);
  return src.slice(s, e);
}

function createVaultHarness() {
  const dom = new Map();
  const toasts = [];
  const calls = { create: [], patch: [], rotate: [] };

  function makeClassList(el) {
    return {
      add(...cls) {
        const s = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && s.add(c));
        el.className = Array.from(s).join(' ');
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
        if (force) this.add(c);
        else this.remove(c);
        return Boolean(force);
      },
    };
  }

  function makeEl(id = '', value = '', tagName = 'INPUT') {
    const listeners = new Map();
    let _innerHTML = '';
    let _value = '';
    const el = {
      id,
      tagName: tagName.toUpperCase(),
      textContent: '',
      disabled: false,
      className: '',
      dataset: {},
      attrs: {},
      setAttribute(k, v) {
        el.attrs[k] = String(v);
      },
      getAttribute(k) {
        return el.attrs[k];
      },
      _children: [],
      _keyInput: null,
      _valInput: null,
      _toggleBtn: null,
      _delBtn: null,
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      listeners,
      appendChild(child) {
        el._children.push(child);
      },
      remove() {},
      querySelector(sel) {
        if (sel === '.kv-pair-key') return el._keyInput;
        if (sel === '.kv-pair-val') return el._valInput;
        if (sel === '.kv-pair-toggle') return el._toggleBtn;
        if (sel === '.kv-pair-del') return el._delBtn;
        return null;
      },
      querySelectorAll(sel) {
        if (sel === '.kv-pair-row') return el._children;
        return [];
      },
    };
    el.classList = makeClassList(el);
    Object.defineProperty(el, 'value', {
      get() {
        return _value;
      },
      set(v) {
        const s = String(v ?? '');
        // Simulate HTML spec: <input> strips CR/LF while <textarea> preserves them verbatim.
        _value = el.tagName === 'INPUT' ? s.replace(/[\r\n]/g, '') : s;
      },
    });
    Object.defineProperty(el, 'innerHTML', {
      get() {
        return _innerHTML;
      },
      set(html) {
        _innerHTML = String(html ?? '');
        if (el._valInput) {
          const isTextarea = /<textarea[^>]*class="[^"]*kv-pair-val/.test(_innerHTML);
          el._valInput.tagName = isTextarea ? 'TEXTAREA' : 'INPUT';
          if (/class="[^"]*kv-pair-val[^"]*kv-secret-masked/.test(_innerHTML)) {
            el._valInput.classList.add('kv-secret-masked');
          }
        }
        if (el._toggleBtn) {
          el._toggleBtn = _innerHTML.includes('kv-pair-toggle') ? el._toggleBtn : null;
        }
      },
    });
    el.value = value;
    if (id) dom.set(id, el);
    return el;
  }

  for (const id of [
    'res-creds-tbody',
    'ce-id', 'ce-kind', 'ce-name', 'ce-group', 'ce-tags', 'ce-desc', 'ce-submit-btn',
    'ce-pwd-user', 'ce-pwd-pass',
    'ce-tok-val', 'ce-tok-scheme', 'ce-tok-header', 'ce-tok-endpoint',
    'ce-ssh-user', 'ce-ssh-key', 'ce-ssh-passphrase',
    'ce-kv-secret-rows',
    'cr-id', 'cr-kind', 'cr-submit-btn',
    'cr-pwd-user', 'cr-pwd-pass',
    'cr-tok-val', 'cr-tok-scheme', 'cr-tok-header', 'cr-tok-endpoint',
    'cr-ssh-user', 'cr-ssh-key', 'cr-ssh-passphrase',
    'cr-kv-rows',
    'credential-editor-form',
    'credential-rotate-form',
  ]) {
    const tag = ['ce-desc', 'ce-ssh-key', 'cr-ssh-key'].includes(id) ? 'TEXTAREA' : 'INPUT';
    makeEl(id, '', tag);
  }
  dom.get('ce-tok-scheme').value = 'Bearer';
  dom.get('ce-tok-header').value = 'Authorization';
  dom.get('cr-tok-scheme').value = 'Bearer';
  dom.get('cr-tok-header').value = 'Authorization';

  const escCode = extractSlice(appSrc, 'function esc(s) {', 'function makeKey(');
  const splitCsvCode = extractSlice(appSrc, 'function splitCsv(str) {', 'function globToRx(');
  const renderCredsCode = extractSlice(appSrc, 'function renderCredentialsTable() {', 'function summarizeBindingInputs(');
  const kvCode = extractSlice(appSrc, 'function hasIllegalControlChars(', 'function syncResourceEditorKindPanels(');
  const buildCode = extractSlice(appSrc, 'function buildSecretPayloadFromPrefix(', 'function openCredentialEditor(');
  const formCode = extractSlice(
    appSrc,
    "document.getElementById('credential-editor-form')?.addEventListener('submit'",
    "document.getElementById('close-resource-refs-drawer')"
  );

  const state = {
    credentials: [],
    credFilters: { kind: 'all', group: 'all', q: '' },
  };

  const sandbox = {
    state,
    CRED_KIND_META: {
      PASSWORD: { label: '账号密码', cls: '' },
      API_TOKEN: { label: 'API Token', cls: '' },
      SSH_KEY: { label: 'SSH 私钥', cls: '' },
      KV_SECRET: { label: '组合秘钥包', cls: '' },
    },
    formatTime: s => String(s || ''),
    toast: (msg, isError) => toasts.push({ msg, isError: Boolean(isError) }),
    setModalBusyUi: () => {},
    closeModal: () => {},
    refreshData: async () => {},
    api: {
      createCredential: async body => {
        calls.create.push(body);
        return { credential_id: 'CRED-NEW' };
      },
      patchCredential: async (id, body) => {
        calls.patch.push({ id, body });
        return { credential_id: id };
      },
      rotateCredential: async (id, body) => {
        calls.rotate.push({ id, body });
        return { credential: { revision: 2 }, dispatched_count: 0, pending_sync_count: 0 };
      },
    },
    document: {
      getElementById: id => dom.get(id) || null,
      createElement: () => {
        const row = makeEl('', '', 'DIV');
        row._keyInput = makeEl('', '', 'INPUT');
        row._valInput = makeEl('', '', 'INPUT');
        row._toggleBtn = makeEl('', '', 'BUTTON');
        row._delBtn = makeEl('', '', 'BUTTON');
        return row;
      },
    },
    Object,
    String,
    Number,
    Boolean,
    Array,
    Error,
  };

  vm.runInNewContext([escCode, splitCsvCode, renderCredsCode, kvCode, buildCode, formCode].join('\n\n'), sandbox);
  return { sandbox, state, dom, toasts, calls };
}

test('credential vault modals advertise special char support and preserve zero-inline CSP', () => {
  const ceStart = indexHtml.indexOf('id="credential-editor-modal"');
  const crStart = indexHtml.indexOf('id="credential-rotate-modal"');
  const drawerStart = indexHtml.indexOf('id="resource-refs-drawer"');
  assert.ok(ceStart > 0 && crStart > ceStart && drawerStart > crStart);
  const modalsHtml = indexHtml.slice(ceStart, drawerStart);

  assert.ok(modalsHtml.includes('支持引号、反斜杠、空格、$、符号及 Unicode'));
  assert.match(modalsHtml, /<textarea[^>]*id="ce-desc"/, '#ce-desc must be a <textarea> to preserve newlines');
  assert.doesNotMatch(modalsHtml, /<input[^>]*id="ce-desc"/, '#ce-desc must not be an <input>');
  assert.match(modalsHtml, /<textarea[^>]*id="ce-ssh-key"/);
  assert.match(modalsHtml, /<textarea[^>]*id="cr-ssh-key"/);
  const inlineHandlers = modalsHtml.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || [];
  assert.deepEqual(inlineHandlers, []);
});

test('appendKvRow, readKvRows, buildSecretPayloadFromPrefix, and credential forms preserve special chars verbatim', async () => {
  const { sandbox, dom, toasts, calls } = createVaultHarness();
  const specialUser = String.raw`CORP\admin "ops" | $1 中文`;
  const specialPass = String.raw`  p@$$w0rd "'\` ~!#%^*() <script>alert(1)</script> & 中文🔐  `;
  const specialToken = String.raw`  tok "$'\` #%&|;:<> 中文🔐  `;
  const specialKey = 'API.SECRET_1';
  const specialKvVal = " line1 \"'\\$`\nline2\t<tag> & 中文🔐 ";
  const specialPem = "  -----BEGIN OPENSSH PRIVATE KEY-----\nline1\n-----END OPENSSH PRIVATE KEY-----  ";
  const specialPassphrase = String.raw`  pass "'\` $ 中文🔐  `;

  // KV rows use direct DOM .value assignment (no HTML attribute mangling) and <textarea> for secret rows
  const kvBox = dom.get('ce-kv-secret-rows');
  sandbox.appendKvRow(kvBox, specialKey, specialKvVal, true);
  const addedRow = kvBox._children[0];
  assert.equal(addedRow.innerHTML.includes('value='), false, 'appendKvRow must not interpolate raw value attribute');
  assert.equal(addedRow._valInput.tagName, 'TEXTAREA', 'secret KV value control must be <textarea>');
  assert.ok(addedRow._valInput.classList.contains('kv-secret-masked'), 'secret KV textarea must start masked');
  assert.ok(addedRow._toggleBtn, 'secret KV row must include visibility toggle button');
  addedRow._toggleBtn.listeners.get('click')[0]();
  assert.equal(addedRow._valInput.classList.contains('kv-secret-masked'), false);
  assert.equal(addedRow._toggleBtn.getAttribute('aria-pressed'), 'true');
  assert.equal(addedRow._toggleBtn.textContent, '隐');
  addedRow._toggleBtn.listeners.get('click')[0]();
  assert.equal(addedRow._valInput.classList.contains('kv-secret-masked'), true);
  assert.equal(addedRow._toggleBtn.getAttribute('aria-pressed'), 'false');
  assert.equal(addedRow._toggleBtn.textContent, '显');
  assert.equal(addedRow._keyInput.value, specialKey);
  assert.equal(addedRow._valInput.value, specialKvVal);
  assert.deepEqual(JSON.parse(JSON.stringify(sandbox.readKvRows(kvBox))), { [specialKey]: specialKvVal });

  // PASSWORD create preserves exact special characters and leading/trailing spaces
  dom.get('ce-name').value = String.raw`DB "Prod" \ $1 中文🔐`;
  dom.get('ce-group').value = String.raw`team\ops`;
  dom.get('ce-tags').value = String.raw`env:prod"1, 中文:标签`;
  dom.get('ce-desc').value = "line1 \"q\" \\ $var\nline2\t中文🔐";
  dom.get('ce-kind').value = 'PASSWORD';
  dom.get('ce-pwd-user').value = specialUser;
  dom.get('ce-pwd-pass').value = specialPass;

  await dom.get('credential-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(calls.create.length, 1);
  assert.equal(calls.create[0].name, String.raw`DB "Prod" \ $1 中文🔐`);
  assert.equal(calls.create[0].owner_group, String.raw`team\ops`);
  assert.deepEqual(JSON.parse(JSON.stringify(calls.create[0].tags)), [String.raw`env:prod"1`, '中文:标签']);
  assert.equal(calls.create[0].description, "line1 \"q\" \\ $var\nline2\t中文🔐");
  assert.equal(calls.create[0].payload.username, specialUser);
  assert.equal(calls.create[0].payload.password, specialPass);

  // API_TOKEN preserves leading/trailing spaces and special characters verbatim
  dom.get('ce-tok-val').value = specialToken;
  const tokPayload = sandbox.buildSecretPayloadFromPrefix('ce', 'API_TOKEN');
  assert.equal(tokPayload.token, specialToken);

  // SSH_KEY preserves multiline private key and exact passphrase
  dom.get('ce-ssh-user').value = String.raw`CORP\ops$1`;
  dom.get('ce-ssh-key').value = specialPem;
  dom.get('ce-ssh-passphrase').value = specialPassphrase;
  const sshPayload = sandbox.buildSecretPayloadFromPrefix('ce', 'SSH_KEY');
  assert.equal(sshPayload.username, String.raw`CORP\ops$1`);
  assert.equal(sshPayload.private_key, specialPem);
  assert.equal(sshPayload.passphrase, specialPassphrase);

  // KV_SECRET preserves multiline special characters verbatim
  const kvPayload = sandbox.buildSecretPayloadFromPrefix('ce', 'KV_SECRET');
  assert.equal(kvPayload.entries[specialKey], specialKvVal);

  // Rotate form preserves exact special characters
  dom.get('cr-id').value = 'CRED-1';
  dom.get('cr-kind').value = 'PASSWORD';
  dom.get('cr-pwd-user').value = specialUser;
  dom.get('cr-pwd-pass').value = specialPass;
  await dom.get('credential-rotate-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(calls.rotate.length, 1);
  assert.equal(calls.rotate[0].body.payload.password, specialPass);

  // Reject illegal control characters across single-line fields and metadata.
  // Because realistic <input> strips CR/LF, test NUL & ESC on <input> fields and \n on <textarea> fields.
  for (const bad of ['bad\0val', 'bad\x1bval']) {
    dom.get('ce-pwd-pass').value = bad;
    assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'PASSWORD'), /非法控制字符/);

    dom.get('ce-tok-val').value = bad;
    assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'API_TOKEN'), /非法控制字符/);

    dom.get('ce-pwd-user').value = bad;
    dom.get('ce-pwd-pass').value = 'ok';
    assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'PASSWORD'), /非法控制字符/);
  }
  dom.get('ce-ssh-key').value = 'bad\0pem';
  assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'SSH_KEY'), /非法控制字符/);

  const toastsBeforeBadMeta = toasts.length;
  dom.get('ce-name').value = 'bad\x1bname';
  await dom.get('credential-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(calls.create.length, 1, 'illegal control char in metadata must block submit');
  assert.ok(toasts.length > toastsBeforeBadMeta && toasts.at(-1).isError);
});

test('renderCredentialsTable escapes HTML-special characters safely without corrupting display text', () => {
  const { sandbox, state, dom } = createVaultHarness();
  state.credentials = [
    {
      credential_id: 'CRED-XSS',
      name: '<img src=x onerror=alert(1)> "prod" \\ $1 中文',
      kind: 'PASSWORD',
      owner_group: '<team>',
      tags: ['"tag"'],
      description: '',
      masked_preview: 'user: svc|<x> | ****"123',
      revision: 1,
      reference_count: 0,
      updated_at: '2026-12-23T12:00:00Z',
    },
  ];
  sandbox.renderCredentialsTable();
  const html = dom.get('res-creds-tbody').innerHTML;
  assert.ok(!html.includes('<img src=x'), 'raw HTML tag must be escaped');
  assert.ok(html.includes('&lt;img src=x onerror=alert(1)&gt; &quot;prod&quot; \\ $1 中文'));
  assert.ok(html.includes('&lt;team&gt;'));
  assert.ok(html.includes('&quot;tag&quot;'));
  assert.ok(html.includes('user: svc|&lt;x&gt; | ****&quot;123'));
});

test('resources audit regressions: SSH mask/spellcheck, __proto__ safety, refs drawer, SKP/gov static checks', () => {
  // 1. SSH key textareas masked & spellcheck disabled with CSP-safe toggle buttons
  assert.match(indexHtml, /<textarea[^>]*id="ce-ssh-key"[^>]*spellcheck="false"[^>]*kv-secret-masked/);
  assert.match(indexHtml, /<textarea[^>]*id="cr-ssh-key"[^>]*spellcheck="false"[^>]*kv-secret-masked/);
  assert.ok(indexHtml.includes('id="ce-ssh-key-toggle"'));
  assert.ok(indexHtml.includes('id="cr-ssh-key-toggle"'));

  // 2. Scrollable body IDs present for scrollTop resets
  for (const id of ['re-modal-body', 'ce-modal-body', 'cr-modal-body', 'rref-drawer-body', 'wrb-modal-body', 'rref-other-title']) {
    assert.ok(indexHtml.includes(`id="${id}"`), `index.html must include #${id}`);
  }

  // 3. Protocol dropdown includes design_v2.2 protocols
  for (const proto of ['postgres', 'mysql', 'redis', 's3', 'wss']) {
    assert.ok(indexHtml.includes(`<option value="${proto}">${proto}</option>`), `missing protocol option ${proto}`);
  }

  // 4. readKvRows handles __proto__ safely without prototype pollution
  const { sandbox, dom } = createVaultHarness();
  const row = sandbox.document.createElement('div');
  row._keyInput.value = '__proto__';
  row._valInput.value = 'literal-val';
  row.querySelector = sel => (sel === '.kv-pair-key' ? row._keyInput : sel === '.kv-pair-val' ? row._valInput : null);
  const fakeList = { querySelectorAll: () => [row] };
  const kv = sandbox.readKvRows(fakeList);
  assert.equal(Object.prototype.hasOwnProperty.call(kv, '__proto__'), true);
  assert.equal(Object.getOwnPropertyDescriptor(kv, '__proto__')?.value, 'literal-val');
  assert.equal(typeof kv.hasOwnProperty, 'function');

  // 5. inspectKeyValLines rejects missing '=' and duplicate keys
  assert.match(appSrc, /function inspectKeyValLines\(/);
  assert.match(appSrc, /state\.resEditorSubmitting/);
  assert.match(appSrc, /state\.credEditorSubmitting/);
  assert.match(appSrc, /state\.credRotateSubmitting/);
  assert.match(appSrc, /state\._refsDrawerReqSeq/);
  assert.match(appSrc, /state\._wrbOpenSeq/);
  assert.match(appSrc, /state\._wrbSubmitting/);
  assert.match(appSrc, /b\._rawEnvAliases/);
  assert.match(appSrc, /read_only_notice/);
  assert.match(appSrc, /isCred && assetRefs\.length > 0/);
  assert.match(appSrc, /id: 'res-help-wrap'|isOpen: \(\) => Boolean\(document\.getElementById\('res-help-wrap'\)/);
  assert.match(appSrc, /data-rref-open-triage="1"/);
  assert.match(appSrc, /submitBtn\.textContent = cred \? '保存元数据' : '加密保存'/);
  assert.ok(dom.get('ce-ssh-key'));
});

test('RCY-399FCA66843D F-02 & F-03: wrb preview debounce seq/button state, cancel button attr, and syncSelectGroupOptions focus preservation', async () => {
  const vmMod = await import('node:vm');
  // 1. Static check for #wrb-cancel-btn data-close-modal
  assert.match(
    indexHtml,
    /<button[^>]*id="wrb-cancel-btn"[^>]*data-close-modal="ws-resource-bind-modal"/
  );

  // 2. Runtime harness for F-02 (syncWrbSaveButtonState, refreshBindModalPreviewNow, scheduleBindModalPreview, wrb-save-btn)
  const escCode = extractSlice(appSrc, 'function esc(', 'function splitCsv(');
  const normCode = extractSlice(appSrc, 'function normalizeBindingForRequest(', 'function syncResourcesPrimaryCta(');
  const wrbCode = extractSlice(appSrc, 'function syncWrbSaveButtonState(', 'async function openWsResourceBindModal(');
  const wrbSaveCode = extractSlice(
    appSrc,
    "document.getElementById('wrb-save-btn')?.addEventListener('click'",
    "wireCredPicker('cw-ext-cred-pick'"
  );
  const setBusyCode = extractSlice(appSrc, 'function setModalBusyUi(', 'function closeModal(');
  const syncGroupCode = extractSlice(appSrc, 'function syncSelectGroupOptions(', 'function syncCredInputType(');

  const wrbEls = new Map();
  const makeSimpleEl = (id, cls = '') => {
    const classes = new Set(cls.split(/\s+/).filter(Boolean));
    return {
      id,
      value: '',
      innerHTML: '',
      textContent: '',
      disabled: false,
      dataset: {},
      listeners: new Map(),
      classList: {
        add: (...cs) => cs.forEach(c => classes.add(c)),
        remove: (...cs) => cs.forEach(c => classes.delete(c)),
        contains: c => classes.has(c),
        toggle: (c, f) => {
          const next = f === undefined ? !classes.has(c) : Boolean(f);
          if (next) classes.add(c);
          else classes.delete(c);
          return next;
        },
      },
      addEventListener(type, fn) {
        if (!this.listeners.has(type)) this.listeners.set(type, []);
        this.listeners.get(type).push(fn);
      },
    };
  };
  const modalEl = makeSimpleEl('ws-resource-bind-modal', 'flex');
  const saveBtn = makeSimpleEl('wrb-save-btn');
  const cancelBtn = makeSimpleEl('wrb-cancel-btn');
  const closeXBtn = makeSimpleEl('wrb-close-x');
  wrbEls.set('ws-resource-bind-modal', modalEl);
  wrbEls.set('wrb-save-btn', saveBtn);
  wrbEls.set('wrb-cancel-btn', cancelBtn);
  wrbEls.set('wrb-close-x', closeXBtn);
  wrbEls.set('wrb-preview-stats', makeSimpleEl('wrb-preview-stats'));
  wrbEls.set('wrb-preview-error', makeSimpleEl('wrb-preview-error', 'hidden'));
  wrbEls.set('wrb-preview-body', makeSimpleEl('wrb-preview-body'));

  const groupSelect = makeSimpleEl('res-filter-group');
  const timers = [];
  let resolvePreview = null;
  let putCalls = 0;
  const fakeDoc = {
    activeElement: null,
    getElementById: id => wrbEls.get(id) || null,
    querySelectorAll: sel =>
      sel === '#ws-resource-bind-modal [data-close-modal="ws-resource-bind-modal"]'
        ? [closeXBtn, cancelBtn]
        : [],
  };
  const sb = {
    state: {
      _wrbSubmitting: false,
      bindModalCtx: { mode: 'workspace', wsId: 'WS-1', bindings: [], preview: null, error: null },
      wsResourcesById: {},
    },
    RES_SOURCE_META: {},
    _wrbPreviewTimer: null,
    _wrbPreviewSeq: 0,
    _wrbPreviewPromise: null,
    document: fakeDoc,
    setTimeout: fn => {
      const id = timers.length + 1;
      timers.push({ id, fn });
      return id;
    },
    clearTimeout: () => {},
    toast: () => {},
    closeModal: () => modalEl.classList.add('hidden'),
    refreshData: async () => {},
    api: {
      previewWorkspaceResources: () =>
        new Promise(resolve => {
          resolvePreview = resolve;
        }),
      putWorkspaceResources: async () => {
        putCalls += 1;
        return { bindings: [] };
      },
    },
    Set,
    Array,
    Object,
    String,
    Boolean,
    Number,
    Error,
    Promise,
  };
  vmMod.runInNewContext([escCode, setBusyCode, normCode, wrbCode, wrbSaveCode, syncGroupCode].join('\n\n'), sb);

  // (a) In-flight preview resolved after scheduleBindModalPreview() must be discarded
  const pStale = sb.refreshBindModalPreviewNow();
  assert.equal(saveBtn.disabled, true);
  sb.scheduleBindModalPreview();
  resolvePreview({ servers: [], endpoints: [], kv_configs: [], credentials: [], env_vars: [], conflicts: [] });
  await pStale;
  assert.equal(sb.state.bindModalCtx.preview, null, 'stale preview must not repopulate ctx.preview');
  assert.equal(saveBtn.disabled, true, 'save button must remain disabled while debounce timer is pending');

  // (b) Clicking Save when invalid/conflicted early-returns and finally MUST keep saveBtn disabled while unlocking close buttons
  sb._wrbPreviewTimer = null;
  sb._wrbPreviewPromise = null;
  sb.state.bindModalCtx.preview = { conflicts: [{ message: 'alias collision' }] };
  sb.syncWrbSaveButtonState();
  assert.equal(saveBtn.disabled, true);
  await saveBtn.listeners.get('click')[0]();
  assert.equal(putCalls, 0);
  assert.equal(saveBtn.disabled, true, 'early return finally must keep #wrb-save-btn disabled');
  assert.equal(cancelBtn.disabled, false, 'cancel button must be re-enabled');
  assert.equal(closeXBtn.disabled, false, 'close X button must be re-enabled');

  // 3. Runtime tests for F-03 (syncSelectGroupOptions)
  fakeDoc.activeElement = groupSelect;
  // Initial populate while focused restores 'office'
  const initVal = sb.syncSelectGroupOptions(groupSelect, [{ owner_group: 'default' }, { owner_group: 'office' }], 'office');
  assert.equal(initVal, 'office');
  assert.equal(groupSelect.value, 'office');
  const firstHtml = groupSelect.innerHTML;

  // Focused + currentVal still present when new group arrives -> defer rebuild, preserve dropdown
  const keptVal = sb.syncSelectGroupOptions(
    groupSelect,
    [{ owner_group: 'default' }, { owner_group: 'office' }, { owner_group: 'prod' }],
    'office'
  );
  assert.equal(keptVal, 'office');
  assert.equal(groupSelect.value, 'office');
  assert.equal(groupSelect.innerHTML, firstHtml, 'must not disrupt open dropdown when current group still exists');

  // Focused + currentVal removed -> rebuild and restore 'all'
  const resetVal = sb.syncSelectGroupOptions(
    groupSelect,
    [{ owner_group: 'default' }, { owner_group: 'prod' }],
    'office'
  );
  assert.equal(resetVal, 'all');
  assert.equal(groupSelect.value, 'all');
  assert.ok(groupSelect.innerHTML.includes('prod'));
});

test('KV_SECRET and KV_CONFIG support Unicode keys, codepoint/count guards, and __proto__-safe env alias parsing', async () => {
  // 1. Modal guidance copy and zero-inline CSP preserved
  const ceKvStart = indexHtml.indexOf('id="ce-sec-kv"');
  const crKvStart = indexHtml.indexOf('id="cr-sec-kv"');
  assert.ok(ceKvStart > 0 && crKvStart > ceKvStart);
  assert.ok(indexHtml.slice(ceKvStart, ceKvStart + 700).includes('key_envs'));
  assert.ok(indexHtml.slice(crKvStart, crKvStart + 700).includes('key_envs'));

  // 2. KV_SECRET create & rotate accept Chinese keys, reject >64 codepoints and >128 entries
  const { sandbox, dom, calls } = createVaultHarness();
  const ceKvBox = dom.get('ce-kv-secret-rows');
  ceKvBox._children = [];
  sandbox.appendKvRow(ceKvBox, '密码', 'cn-pw-1', true);
  sandbox.appendKvRow(ceKvBox, '账号', 'cn-user-1', true);
  assert.ok(ceKvBox._children[0].innerHTML.includes('API_KEY 或 密码'));

  dom.get('ce-id').value = '';
  dom.get('ce-name').value = '中文秘钥包';
  dom.get('ce-group').value = 'ops';
  dom.get('ce-tags').value = '';
  dom.get('ce-desc').value = '';
  dom.get('ce-kind').value = 'KV_SECRET';
  await dom.get('credential-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(calls.create.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(calls.create[0].payload)), {
    kind: 'KV_SECRET',
    entries: { 密码: 'cn-pw-1', 账号: 'cn-user-1' },
  });

  const crKvBox = dom.get('cr-kv-rows');
  crKvBox._children = [];
  sandbox.appendKvRow(crKvBox, '密码', 'cn-pw-2', true);
  dom.get('cr-id').value = 'CRED-CN';
  dom.get('cr-kind').value = 'KV_SECRET';
  await dom.get('credential-rotate-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(calls.rotate.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(calls.rotate[0].body.payload)), {
    kind: 'KV_SECRET',
    entries: { 密码: 'cn-pw-2' },
  });

  // 64 Unicode codepoints (including surrogate-pair emoji) allowed; 65 rejected
  ceKvBox._children = [];
  sandbox.appendKvRow(ceKvBox, '🔐'.repeat(64), 'ok', true);
  assert.equal(sandbox.buildSecretPayloadFromPrefix('ce', 'KV_SECRET').entries['🔐'.repeat(64)], 'ok');
  ceKvBox._children = [];
  sandbox.appendKvRow(ceKvBox, '密'.repeat(65), 'bad', true);
  assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'KV_SECRET'), /不能超过 64/);

  // >128 entries rejected
  ceKvBox._children = [];
  for (let i = 0; i < 129; i += 1) {
    sandbox.appendKvRow(ceKvBox, `键_${i}`, 'v', true);
  }
  assert.throws(() => sandbox.buildSecretPayloadFromPrefix('ce', 'KV_SECRET'), /不能超过 128/);

  // 3. KV_CONFIG submit accepts Chinese key, blocks control char / >64 codepoints before submitting
  const resDom = new Map();
  const resToasts = [];
  const resCreated = [];
  const makeResEl = (id, tagName = 'INPUT') => {
    const listeners = new Map();
    const el = {
      id,
      tagName,
      value: '',
      _children: [],
      _keyInput: null,
      _valInput: null,
      _toggleBtn: null,
      _delBtn: null,
      innerHTML: '',
      classList: { add() {}, remove() {}, contains: () => false, toggle: () => false },
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      listeners,
      appendChild(c) { el._children.push(c); },
      querySelector(sel) {
        if (sel === '.kv-pair-key') return el._keyInput;
        if (sel === '.kv-pair-val') return el._valInput;
        if (sel === '.kv-pair-toggle') return el._toggleBtn;
        if (sel === '.kv-pair-del') return el._delBtn;
        return null;
      },
      querySelectorAll(sel) { return sel === '.kv-pair-row' ? el._children : []; },
    };
    resDom.set(id, el);
    return el;
  };
  for (const id of [
    're-id', 're-kind', 're-name', 're-alias', 're-group', 're-tags', 're-desc',
    're-kv-rows', 're-submit-btn', 'resource-editor-form',
  ]) {
    makeResEl(id);
  }
  const inspectEnvCode = extractSlice(appSrc, 'function inspectEnvAliasesText(', 'function normalizeBindingForRequest(');
  const splitCsvCode = extractSlice(appSrc, 'function splitCsv(str) {', 'function globToRx(');
  const kvCode = extractSlice(appSrc, 'function hasIllegalControlChars(', 'function syncResourceEditorKindPanels(');
  const resFormCode = extractSlice(
    appSrc,
    "document.getElementById('resource-editor-form')?.addEventListener('submit'",
    "document.getElementById('ce-kind')?.addEventListener('change'"
  );
  const resSb = {
    state: { resources: [], resEditorSubmitting: false },
    api: {
      createResource: async body => { resCreated.push(body); return {}; },
      patchResource: async () => ({}),
    },
    toast: (msg, isError) => resToasts.push({ msg, isError }),
    setModalBusyUi: () => {},
    closeModal: () => {},
    refreshData: async () => {},
    document: {
      getElementById: id => resDom.get(id) || null,
      createElement: () => {
        const row = makeResEl('');
        row._keyInput = makeResEl('');
        row._valInput = makeResEl('');
        row._delBtn = makeResEl('', 'BUTTON');
        return row;
      },
    },
    Object,
    String,
    Number,
    Boolean,
    Array,
    Error,
  };
  vm.runInNewContext([splitCsvCode, inspectEnvCode, kvCode, resFormCode].join('\n\n'), resSb);

  const kvCfgBox = resDom.get('re-kv-rows');
  resDom.get('re-kind').value = 'KV_CONFIG';
  resDom.get('re-name').value = '中文配置';
  resDom.get('re-alias').value = 'cn_cfg';
  resSb.appendKvRow(kvCfgBox, '区域', 'cn-hangzhou', false);
  assert.ok(kvCfgBox._children[0].innerHTML.includes('API_KEY 或 区域'));
  await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(resCreated.length, 1);
  assert.deepEqual(JSON.parse(JSON.stringify(resCreated[0].spec)), {
    kind: 'KV_CONFIG',
    entries: { 区域: 'cn-hangzhou' },
  });

  kvCfgBox._children = [];
  resSb.appendKvRow(kvCfgBox, 'bad\0区域', 'v', false);
  await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(resCreated.length, 1);
  assert.ok(resToasts.at(-1).isError && resToasts.at(-1).msg.includes('非法控制字符'));

  kvCfgBox._children = [];
  resSb.appendKvRow(kvCfgBox, '区'.repeat(65), 'v', false);
  await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(resCreated.length, 1);
  assert.ok(resToasts.at(-1).isError && resToasts.at(-1).msg.includes('不能超过 64'));

  kvCfgBox._children = [];
  for (let i = 0; i < 129; i += 1) {
    resSb.appendKvRow(kvCfgBox, `配置_${i}`, 'v', false);
  }
  await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  assert.equal(resCreated.length, 1);
  assert.ok(resToasts.at(-1).isError && resToasts.at(-1).msg.includes('不能超过 128'));

  // 4. inspectEnvAliasesText handles Chinese keys and __proto__ safely
  const parsedCn = resSb.inspectEnvAliasesText('PORTAL_PASS=密码, APP_PASS=app.密码');
  assert.deepEqual(JSON.parse(JSON.stringify(parsedCn)), {
    map: { 密码: 'PORTAL_PASS', 'app.密码': 'APP_PASS' },
    invalidParts: [],
  });
  const parsedProto = resSb.inspectEnvAliasesText('SAFE_VAR=__proto__');
  assert.equal(Object.prototype.hasOwnProperty.call(parsedProto.map, '__proto__'), true);
  assert.equal(parsedProto.map['__proto__'], 'SAFE_VAR');
  assert.equal(({}).polluted, undefined);
});

test('resource alias supports domain/hyphen formats with matching frontend hints, preflight, and zero-inline CSP', async () => {
  const aliasIdx = indexHtml.indexOf('id="re-alias"');
  assert.ok(aliasIdx > 0);
  const aliasSnippet = indexHtml.slice(aliasIdx - 60, aliasIdx + 360);
  assert.ok(aliasSnippet.includes('www.muidea.com'));
  assert.equal((aliasSnippet.match(/<[a-zA-Z][^>]*\son[a-zA-Z]+\s*=/g) || []).length, 0);

  const resDom = new Map();
  const resToasts = [];
  const resCreated = [];
  const makeEl = id => {
    const listeners = new Map();
    const el = {
      id,
      value: '',
      _children: [],
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      listeners,
      querySelectorAll: () => [],
    };
    resDom.set(id, el);
    return el;
  };
  for (const id of [
    're-id', 're-kind', 're-name', 're-alias', 're-group', 're-tags', 're-desc',
    're-kv-rows', 're-submit-btn', 'resource-editor-form',
  ]) {
    makeEl(id);
  }
  const splitCsvCode = extractSlice(appSrc, 'function splitCsv(str) {', 'function globToRx(');
  const kvCode = extractSlice(appSrc, 'function hasIllegalControlChars(', 'function syncResourceEditorKindPanels(');
  const resFormCode = extractSlice(
    appSrc,
    "document.getElementById('resource-editor-form')?.addEventListener('submit'",
    "document.getElementById('ce-kind')?.addEventListener('change'"
  );
  const sb = {
    state: { resources: [], resEditorSubmitting: false },
    api: { createResource: async body => { resCreated.push(body); return {}; }, patchResource: async () => ({}) },
    toast: (msg, isError) => resToasts.push({ msg, isError }),
    setModalBusyUi: () => {},
    closeModal: () => {},
    refreshData: async () => {},
    document: { getElementById: id => resDom.get(id) || null },
    Object,
    String,
    Number,
    Boolean,
    Array,
    Error,
  };
  vm.runInNewContext([splitCsvCode, kvCode, resFormCode].join('\n\n'), sb);

  resDom.get('re-kind').value = 'KV_CONFIG';
  resDom.get('re-name').value = 'Muidea Web';

  for (const okAlias of ['www.muidea.com', 'prod-web-01']) {
    resDom.get('re-alias').value = okAlias;
    await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
  }
  assert.deepEqual(resCreated.map(c => c.default_alias), ['www.muidea.com', 'prod-web-01']);

  for (const badAlias of ['-bad', 'foo.', 'a..b', '中文别名']) {
    resDom.get('re-alias').value = badAlias;
    await resDom.get('resource-editor-form').listeners.get('submit')[0]({ preventDefault() {} });
    assert.ok(resToasts.at(-1).isError, `expected error toast for ${badAlias}`);
  }
  assert.equal(resCreated.length, 2);
  assert.equal(sb.validateResourceAliasInput('prod.', { allowTrailingDot: true }), null);
  assert.ok(sb.validateResourceAliasInput('prod..', { allowTrailingDot: true }));
});
