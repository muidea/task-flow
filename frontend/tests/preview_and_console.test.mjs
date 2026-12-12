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

function createHarness() {
  const domById = new Map();
  const docListeners = new Map();
  const winListeners = new Map();
  const timers = new Map();
  let nextTimerId = 1;
  const blobRegistry = new Map();
  const revokedUrls = [];
  let nextBlobId = 1;

  function makeClassList(el) {
    return {
      add(...cls) {
        const set = new Set((el.className || '').split(/\s+/).filter(Boolean));
        cls.forEach(c => c && set.add(c));
        el.className = Array.from(set).join(' ');
      },
      remove(...cls) {
        const rm = new Set(cls);
        el.className = (el.className || '')
          .split(/\s+/)
          .filter(c => c && !rm.has(c))
          .join(' ');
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

  function parseAttrs(attrStr) {
    const attrs = {};
    const dataset = {};
    const re = /([a-zA-Z0-9_:-]+)(?:\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s>]+)))?/g;
    let m;
    while ((m = re.exec(attrStr)) !== null) {
      const k = m[1];
      const v = m[2] ?? m[3] ?? m[4] ?? '';
      attrs[k] = v;
      if (k.startsWith('data-')) {
        const camel = k
          .slice(5)
          .replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        dataset[camel] = v;
      }
    }
    return { attrs, dataset };
  }

  function createEl(tagName = 'div', id = '') {
    const listeners = new Map();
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
      isConnected: true,
      scrollTop: 0,
      scrollHeight: 100,
      clientHeight: 100,
      options: [],
      children: [],
      _innerHTML: '',
      _textContent: '',
      srcdoc: '',
      _src: '',
      naturalWidth: 640,
      naturalHeight: 480,
      complete: true,
      get src() {
        return this._src;
      },
      set src(v) {
        this._src = v;
      },
      get textContent() {
        return this._textContent;
      },
      set textContent(v) {
        this._textContent = String(v ?? '');
      },
      get innerHTML() {
        return this._innerHTML;
      },
      set innerHTML(html) {
        this._innerHTML = String(html ?? '');
        this.children = [];
        const tagRe = /<([a-zA-Z0-9-]+)([^>]*)>/g;
        let m;
        while ((m = tagRe.exec(this._innerHTML)) !== null) {
          const tName = m[1];
          const { attrs, dataset } = parseAttrs(m[2]);
          const child = createEl(tName, attrs.id || '');
          Object.assign(child.attributes, attrs);
          Object.assign(child.dataset, dataset);
          child.className = attrs.class || '';
          if (attrs.id) domById.set(attrs.id, child);
          if (tName.toLowerCase() === 'figure') {
            const slice = this._innerHTML.slice(m.index, m.index + 800);
            const capM = /<figcaption[^>]*><span[^>]*>([^<]*)<\/span>/.exec(slice);
            if (capM) {
              child._capSpan = {
                textContent: capM[1]
                  .replace(/&amp;/g, '&')
                  .replace(/&lt;/g, '<')
                  .replace(/&gt;/g, '>')
                  .replace(/&quot;/g, '"'),
              };
            }
            const slotM = /data-inline-img-slot="1"/.exec(slice);
            if (slotM) {
              child._slotEl = {
                textContent: '',
                replaceWith(node) {
                  node.isConnected = true;
                  child._replacedImg = node;
                  child._slotEl = null;
                },
              };
            }
          }
          this.children.push(child);
        }
      },
      appendChild(child) {
        this.children.push(child);
        return child;
      },
      remove() {},
      getAttribute(k) {
        return Object.prototype.hasOwnProperty.call(this.attributes, k)
          ? this.attributes[k]
          : null;
      },
      setAttribute(k, v) {
        this.attributes[k] = String(v);
        if (k.startsWith('data-')) {
          const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
          this.dataset[camel] = String(v);
        }
        if (k === 'id') domById.set(String(v), this);
      },
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      dispatchEvent(ev) {
        const list = listeners.get(ev.type) || [];
        for (const fn of list) fn(ev);
      },
      click() {
        this.dispatchEvent({ type: 'click', target: this, currentTarget: this, preventDefault() {} });
      },
      focus() {},
      closest(sel) {
        const m = /^\[([a-zA-Z0-9_-]+)\]$/.exec(sel);
        if (m && Object.prototype.hasOwnProperty.call(this.attributes, m[1])) return this;
        if (sel.startsWith('#') && this.id === sel.slice(1)) return this;
        return null;
      },
      contains(node) {
        return node === this || this.children.includes(node);
      },
      querySelector(sel) {
        return this.querySelectorAll(sel)[0] || null;
      },
      querySelectorAll(sel) {
        if (sel === 'figure[data-ws-inline-img="1"]') {
          return this.children.filter(
            c => c.tagName === 'FIGURE' && c.getAttribute('data-ws-inline-img') === '1'
          );
        }
        if (sel === '[data-inline-img-slot="1"]') {
          return this._slotEl ? [this._slotEl] : [];
        }
        if (sel === 'figcaption span') {
          return this._capSpan ? [this._capSpan] : [];
        }
        if (sel === '[data-ctx-view]') {
          return this.children.filter(c => c.getAttribute('data-ctx-view') !== null);
        }
        const mAttr = /^\[([a-zA-Z0-9_-]+)\]$/.exec(sel);
        if (mAttr) {
          return this.children.filter(c => c.getAttribute(mAttr[1]) !== null);
        }
        if (sel.startsWith('#')) {
          const found = domById.get(sel.slice(1));
          return found ? [found] : [];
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
    const tName = im[1];
    const attrsPart = im[2];
    const idVal = im[3];
    if (!domById.has(idVal)) {
      const el = createEl(tName, idVal);
      const { attrs, dataset } = parseAttrs(attrsPart);
      Object.assign(el.attributes, attrs);
      Object.assign(el.dataset, dataset);
      el.className = attrs.class || '';
      domById.set(idVal, el);
    }
  }

  class MockBlob {
    constructor(parts, opts = {}) {
      this._text = parts
        .map(p => (p instanceof MockBlob ? p._text : String(p ?? '')))
        .join('');
      this.type = opts.type || '';
      this.size = Buffer.byteLength(this._text, 'utf8');
    }
    async text() {
      return this._text;
    }
  }

  const URLMock = {
    createObjectURL(blob) {
      const url = `blob:mock/${nextBlobId++}:${blob?.type || 'unknown'}:${blob?.size || 0}`;
      blobRegistry.set(url, blob);
      return url;
    },
    revokeObjectURL(url) {
      revokedUrls.push(url);
      blobRegistry.delete(url);
    },
  };

  const apiState = {
    blobCalls: [],
    contentCalls: [],
    detailCalls: [],
    runtimeCalls: [],
    files: {
      'artifacts/report.html': {
        content: '<!doctype html><html><body><h1>Live HTML Report</h1><script>window.__x=1;</script></body></html>',
        mime_type: 'text/html; charset=utf-8',
        sha256: 'sha-html-1',
        mtime: '2026-12-11T10:00:00Z',
        truncated: false,
      },
      'artifacts/big.html': {
        content: '<html><body><!-- truncated head -->',
        fullContent: '<!doctype html><html><body><h1>Full >256KB HTML Rendered</h1></body></html>',
        mime_type: 'text/html; charset=utf-8',
        sha256: 'sha-bightml-1',
        mtime: '2026-12-11T10:00:00Z',
        truncated: true,
        size_bytes: 400000,
      },
      'artifacts/huge.html': {
        content: '<html><body>huge',
        mime_type: 'text/html; charset=utf-8',
        sha256: 'sha-huge-1',
        mtime: '2026-12-11T10:00:00Z',
        truncated: true,
        size_bytes: 8 * 1024 * 1024,
      },
      'artifacts/chart.svg': {
        content: '<svg xmlns="http://www.w3.org/2000/svg"><circle r="10"/></svg>',
        mime_type: 'image/svg+xml',
        sha256: 'sha-svg-1',
        mtime: '2026-12-11T10:00:00Z',
        truncated: false,
      },
      'artifacts/shot.png': {
        binaryBody: 'PNGDATA_V1',
        mime_type: 'image/png',
        size_bytes: 10,
        mtime: '2026-12-11T10:00:00Z',
      },
      'docs/guide.md': {
        content: '# Guide\n\n![Architecture](../artifacts/shot.png)\n\nSee [HTML Report](../artifacts/report.html).',
        mime_type: 'text/markdown; charset=utf-8',
        sha256: 'sha-md-1',
        mtime: '2026-12-11T10:00:00Z',
        truncated: false,
      },
    },
    drafts: {
      'DRF-1': {
        draft_id: 'DRF-1',
        title: 'Test Draft',
        attachments: [
          { attachment_id: 'ATT-SVG', original_filename: 'arch.svg', mime_type: 'image/svg+xml', sha256: 'abc123', handover_status: 'PENDING' },
          { attachment_id: 'ATT-HTML', original_filename: 'preview.html', mime_type: 'text/html', sha256: 'def456', handover_status: 'PENDING' },
          { attachment_id: 'ATT-MD', original_filename: 'notes.md', mime_type: 'text/markdown', sha256: 'ghi789', handover_status: 'PENDING' },
        ],
      },
    },
  };

  let sandbox;
  class MockTaskFlowApiClient {
    async getWorkspaceFileTree(wsId, opts = {}) {
      const f = apiState.files;
      return {
        workspace_id: wsId,
        scope: opts.scope || 'workspace',
        source: 'AGENT_LIVE',
        can_live: true,
        root_display_path: `/workspaces/${wsId}`,
        entries: Object.keys(f).map(p => ({
          path: p,
          name: p.split('/').pop(),
          is_dir: false,
          size_bytes: f[p].size_bytes ?? Buffer.byteLength(f[p].content || f[p].binaryBody || '', 'utf8'),
          mtime: f[p].mtime,
          zone: p.startsWith('artifacts/') ? 'artifacts' : 'workspace',
        })),
        total_in_dir: Object.keys(f).length,
        has_more: false,
      };
    }
    async getWorkspaceFileContent(wsId, filePath, opts = {}) {
      apiState.contentCalls.push({ wsId, filePath, opts });
      const rec = apiState.files[filePath];
      if (!rec) throw new Error('404 not found');
      const rawUrl = rec.binaryBody || rec.fullContent || rec.content || '';
      return {
        path: filePath,
        is_binary: Boolean(rec.binaryBody),
        mime_type: rec.mime_type,
        size_bytes: rec.size_bytes ?? Buffer.byteLength(rawUrl, 'utf8'),
        preview_bytes: Buffer.byteLength(rec.content || '', 'utf8'),
        mode: opts.mode || 'head',
        truncated: Boolean(rec.truncated),
        sha256: rec.sha256 ?? null,
        mtime: rec.mtime,
        content: rec.content ?? null,
      };
    }
    async getWorkspaceDetail(wsId) {
      apiState.detailCalls.push(wsId);
      const w = (sandbox?.__test?.state?.allWorkspaces || []).find(x => x.workspace_id === wsId) || null;
      return { workspace: w, tasks: [], items: [] };
    }
    async getWorkspaceRuntime(wsId, limit = 50) {
      apiState.runtimeCalls.push({ wsId, limit });
      return { workspace_id: wsId, sessions: [] };
    }
    async fetchWorkspaceFileBlob(wsId, filePath, opts = {}) {
      apiState.blobCalls.push({ wsId, filePath, opts });
      const rec = apiState.files[filePath];
      if (!rec) throw new Error('404 blob not found');
      const body = rec.fullContent ?? rec.content ?? rec.binaryBody ?? '';
      return {
        blob: new MockBlob([body], { type: rec.mime_type }),
        contentType: rec.mime_type,
      };
    }
    async getWorkspaceContext(wsId, selectedFile = null) {
      const rec = selectedFile ? apiState.files[selectedFile] : null;
      return {
        workspace_id: wsId,
        commit_sha: 'deadbeef1234',
        context_revision: 3,
        outcomes: {},
        files: Object.keys(apiState.files).map(p => ({
          path: p,
          size_bytes: apiState.files[p].size_bytes ?? 128,
        })),
        selected_file: selectedFile,
        selected_file_content: rec && !rec.binaryBody ? rec.content : null,
      };
    }
    async getWorkspaceStates() {
      return [];
    }
    async downloadWorkspaceFile(wsId, filePath) {
      return { filename: filePath.split('/').pop(), sizeBytes: 123 };
    }
    async getDraft(id) {
      return apiState.drafts[id];
    }
    async fetchDraftAttachmentBlob(draftId, attId) {
      const d = apiState.drafts[draftId];
      const att = d.attachments.find(a => a.attachment_id === attId);
      const body =
        attId === 'ATT-SVG'
          ? '<svg xmlns="http://www.w3.org/2000/svg"><rect width="10" height="10"/></svg>'
          : attId === 'ATT-HTML'
            ? '<!doctype html><html><body><b>Draft HTML</b></body></html>'
            : '# Draft MD\n\n**bold** item';
      return { blob: new MockBlob([body], { type: att.mime_type }), contentType: att.mime_type };
    }
  }

  sandbox = {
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
    URL: URLMock,
    navigator: { clipboard: { writeText: async () => {} } },
    localStorage: {
      _m: {},
      getItem(k) { return this._m[k] || null; },
      setItem(k, v) { this._m[k] = String(v); },
      removeItem(k) { delete this._m[k]; },
    },
    setTimeout(fn, ms) {
      const id = nextTimerId++;
      timers.set(id, { type: 'timeout', fn, ms });
      return id;
    },
    clearTimeout(id) {
      timers.delete(id);
    },
    setInterval(fn, ms) {
      const id = nextTimerId++;
      timers.set(id, { type: 'interval', fn, ms });
      return id;
    },
    clearInterval(id) {
      timers.delete(id);
    },
    requestAnimationFrame(fn) {
      return sandbox.setTimeout(fn, 0);
    },
    cancelAnimationFrame(id) {
      timers.delete(id);
    },
    confirm: () => true,
    EventSource: class MockEventSource {
      constructor(u) { this.url = u; }
      addEventListener() {}
      close() {}
    },
    document: {
      body: createEl('body', ''),
      hidden: false,
      activeElement: null,
      createElement(tag) {
        return createEl(tag, '');
      },
      getElementById(id) {
        return domById.get(id) || null;
      },
      querySelector(sel) {
        if (sel.startsWith('#')) return domById.get(sel.slice(1)) || null;
        return null;
      },
      querySelectorAll() {
        return [];
      },
      addEventListener(type, fn) {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
    },
    window: null,
    Event: class Event { constructor(t) { this.type = t; } },
    TaskFlowApiClient: MockTaskFlowApiClient,
  };
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = {
    replaceState(_st, _t, url) {
      sandbox.location.hash = String(url || '');
    },
    pushState(_st, _t, url) {
      sandbox.location.hash = String(url || '');
    },
  };
  sandbox.window.location = sandbox.location;
  sandbox.window.history = sandbox.history;
  sandbox.window.scrollTo = () => {};
  sandbox.window.addEventListener = (type, fn) => {
    if (!winListeners.has(type)) winListeners.set(type, []);
    winListeners.get(type).push(fn);
  };

  vm.createContext(sandbox);

  const draftsSource = draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule');
  vm.runInContext(draftsSource, sandbox, { filename: 'drafts.js' });

  const strippedApp = appCodeRaw
    .replace(/^\s*import\s+.*?;?\s*$/gm, '')
    .concat(
      '\n;globalThis.__test = { state, feState, qfpState, draftsMod, apiStateRef: api, feDetectKind, feFileIcon, isRichPreviewableKind, resolveWorkspaceFileLink, resolveTurnAttachmentTarget, resolveRelativeScopedPath, effectiveScopeSource, formatAcpExecTarget, isRestrictedWorkspaceRelPath, normalizeRelativeWorkspacePath, resolveHtmlRelativeAssetPath, inspectHtmlLocalReferences, neutralizeRelativeHtmlAssetsSync, hydrateSandboxedHtmlWorkspaceAssets, invalidateWsHtmlAssetCache, HTML_ASSET_CSS_EXTS, HTML_ASSET_SCRIPT_EXTS, HTML_ASSET_IMG_EXTS, feRenderMarkdownSafe, hydrateWorkspaceInlineImages, bindMediaImageHandlers, buildMediaPreviewHtml, applySandboxedHtmlIframe, injectSandboxedHtmlCsp, escapeInlineScriptContent, fnv1a32Hex, openWorkspaceFilesView, loadWorkspaceFilesTree, loadWorkspaceFilePreview, renderWorkspaceFilesView, feLoadDirLevel, feSelectPath, feStartInlineEditor, feResetScopeBrowseState, feIsVirtualQuickJumpDir, openQuickFilePreview, closeQuickFilePreview, qfpSyncAutoRefreshTimer, loadQuickFilePreview, renderQuickFilePreview, openMdPreview, openContextDrawer, closeContextDrawer, renderToolsPane, renderAcpTurnCard, openModal, closeModal, render, scheduleConsoleDetailRefresh, refreshConsoleDetailAsync, formatToolOutputText, getConsoleDelayTimer: () => _consoleDetailDelayTimer };\n'
    );
  vm.runInContext(strippedApp, sandbox, { filename: 'app.js' });

  sandbox.__test.state.allWorkspaces = [
    {
      workspace_id: 'WS-1',
      name: 'Demo WS',
      work_dir: 'WS-1',
      status: 'ACTIVE',
      assigned_node_id: 'node-1',
      active_data_dir: '/data/ws1-repo',
      git_source: { source: 'BUILTIN_MANAGED' },
    },
  ];
  sandbox.__test.state.workspaces = sandbox.__test.state.allWorkspaces;

  async function dispatchDocClick(targetEl, extra = {}) {
    const ev = {
      target: targetEl,
      currentTarget: targetEl,
      ctrlKey: false,
      metaKey: false,
      shiftKey: false,
      preventDefault() {},
      ...extra,
    };
    for (const fn of docListeners.get('click') || []) {
      await fn(ev);
    }
  }

  async function dispatchDocKeydown(key) {
    const ev = {
      key,
      ctrlKey: false,
      metaKey: false,
      isComposing: false,
      keyCode: 27,
      preventDefault() {},
    };
    for (const fn of docListeners.get('keydown') || []) {
      await fn(ev);
    }
  }

  return {
    sandbox,
    t: sandbox.__test,
    domById,
    blobRegistry,
    revokedUrls,
    timers,
    apiState,
    createEl,
    dispatchDocClick,
    dispatchDocKeydown,
  };
}

test('file kind detection and path link blocklist enforcement', () => {
  const { t } = createHarness();

  assert.equal(t.feDetectKind('artifacts/report.html'), 'html');
  assert.equal(t.feDetectKind('artifacts/REPORT.HTM'), 'html');
  assert.equal(t.feDetectKind('artifacts/hero.avif'), 'image');
  assert.equal(t.feDetectKind('artifacts/bitmap.bmp'), 'image');
  assert.equal(t.feDetectKind('artifacts/chart.svg'), 'svg');
  assert.equal(t.feDetectKind('docs/readme.md'), 'markdown');
  assert.equal(t.feDetectKind('src/bin.dat', { is_binary: true }), 'binary');
  assert.equal(t.isRichPreviewableKind('html'), true);
  assert.equal(t.isRichPreviewableKind('svg'), true);
  assert.equal(t.isRichPreviewableKind('image'), true);
  assert.equal(t.isRichPreviewableKind('markdown'), true);
  assert.equal(t.isRichPreviewableKind('binary'), false);
  assert.match(t.feFileIcon({ isDir: false, path: 'a.html' }), />HTML</);
  assert.match(t.feFileIcon({ isDir: false, path: 'hero.avif' }), />IMG</);

  const wsCtx = { wsId: 'WS-1', workDir: 'WS-1', activeDataDir: '/data/ws1-repo', source: 'auto' };
  const tmpRes = t.resolveWorkspaceFileLink(
    'file:///home/u/.taskflow/.scratch/workspaces/WS-1/out/chart.html#L10',
    wsCtx
  );
  assert.equal(tmpRes.scope, 'tmp');
  assert.equal(tmpRes.relPath, 'out/chart.html');
  assert.equal(tmpRes.lineAnchor, '#L10');
  assert.equal(
    t.formatAcpExecTarget('/home/u/.taskflow/.scratch/workspaces/WS-1/out/chart.html', wsCtx),
    '[tmp] out/chart.html'
  );

  const wsRes = t.resolveWorkspaceFileLink('file:///home/u/.taskflow/workspaces/WS-1/artifacts/shot.png', wsCtx);
  assert.equal(wsRes.scope, 'workspace');
  assert.equal(wsRes.relPath, 'artifacts/shot.png');

  const dataRes = t.resolveWorkspaceFileLink('file:///data/ws1-repo/images/plot.svg', wsCtx);
  assert.equal(dataRes.scope, 'data');
  assert.equal(dataRes.relPath, 'images/plot.svg');

  assert.equal(
    t.resolveWorkspaceFileLink('file:///home/u/.taskflow/workspaces/WS-1/.taskflow/runtime/ssh/id_ed25519', wsCtx).scope,
    null
  );
  assert.equal(
    t.resolveWorkspaceFileLink('file:///home/u/.taskflow/workspaces/WS-1/../other/secret.txt', wsCtx).scope,
    null
  );
  assert.equal(t.normalizeRelativeWorkspacePath('../artifacts/shot.png', 'docs'), 'artifacts/shot.png');
  assert.equal(t.normalizeRelativeWorkspacePath('../../escape.png', 'docs'), null);
  assert.equal(t.normalizeRelativeWorkspacePath('.git/config', ''), null);
});

test('markdown safe renderer blocks XSS, avoids ReDoS/nested anchors, and hydrates inline images', async () => {
  const { t, createEl } = createHarness();
  const wsCtx = { wsId: 'WS-1', workDir: 'WS-1', activeDataDir: '/data/ws1-repo', source: 'auto' };

  const t0 = Date.now();
  const redosInput = '![a](' + '('.repeat(500);
  const redosOut = t.feRenderMarkdownSafe(redosInput, { ...wsCtx, baseDir: 'docs', allowRelativeLinks: true });
  assert.ok(Date.now() - t0 < 100, 'ReDoS input must finish quickly without backtracking hang');
  assert.match(redosOut, /\(\(\(/);

  const mdHtml = t.feRenderMarkdownSafe(
    [
      '![Preview](file:///home/u/.taskflow/workspaces/WS-1/artifacts/shot.png)',
      '![Evil](javascript:alert(1))',
      '![RelImg](../artifacts/chart.svg)',
      '![NonImgDoc](file:///home/u/.taskflow/workspaces/WS-1/docs/guide.md)',
      '![Say "quote" `code`](https://img.example/q.png)',
      '[`code-link`](https://example.com/code)',
      '[![badge](https://img.example/badge.svg)](https://example.com/badge)',
      '[EvilLink](data:text/html,<script>alert(1)</script>)',
      '[Report](file:///home/u/.taskflow/workspaces/WS-1/artifacts/report.html#L2)',
      '[RelDoc](intro.md)',
    ].join('\n\n'),
    { ...wsCtx, baseDir: 'docs', allowRelativeLinks: true }
  );
  assert.match(mdHtml, /data-ws-inline-img="1"/);
  assert.match(mdHtml, /data-path="artifacts\/shot\.png"/);
  assert.match(mdHtml, /data-path="artifacts\/chart\.svg"/);
  assert.match(mdHtml, /🚫 Evil/);
  assert.doesNotMatch(mdHtml, /alert\(1\)/);
  assert.doesNotMatch(mdHtml, /javascript:/);
  assert.doesNotMatch(mdHtml, /href="data:text\/html/);
  assert.match(mdHtml, /class="acp-file-link kind-html"/);
  assert.match(mdHtml, /class="acp-file-link kind-md"/);
  assert.match(mdHtml, /<a href="https:\/\/example\.com\/code"[^>]*><code>code-link<\/code><\/a>/);
  assert.doesNotMatch(mdHtml, /\uE000TK/);
  assert.match(mdHtml, /alt="Say &quot;quote&quot; code"/);
  assert.doesNotMatch(mdHtml, /<a[^>]*>\s*<figure[^>]*><a\b/i, 'linked badge must not nest <a> inside <a>');
  assert.equal(mdHtml.includes('!<button'), false, 'Markdown image must not leave dangling ! before link button');
  assert.equal(mdHtml.includes('data-path="docs/guide.md"'), true, 'non-image file:// inside ![]() falls back to clickable file button');

  const mdHost = createEl('div', 'test-md-host');
  mdHost.innerHTML = mdHtml;
  await t.hydrateWorkspaceInlineImages(mdHost);
  const figs = mdHost.querySelectorAll('figure[data-ws-inline-img="1"]');
  assert.equal(figs.length, 2);
  assert.ok(figs[0]._replacedImg, 'shot.png should hydrate to img element');
  assert.ok(figs[0]._replacedImg.src.startsWith('blob:mock/'));
  assert.ok(figs[1]._replacedImg, 'chart.svg should hydrate to img element');
  assert.match(figs[1]._replacedImg.src, /image\/svg\+xml/);
});

test('file explorer enforces static CSP HTML sandbox, viewport toggle, SVG source view, image zoom, and silent refresh', async () => {
  const { t, domById, revokedUrls, apiState } = createHarness();

  await t.openWorkspaceFilesView('WS-1', { path: 'artifacts/report.html', scope: 'workspace' });
  const feFrame = domById.get('fe-html-iframe');
  assert.ok(feFrame, 'File Explorer must render fe-html-iframe for .html');
  assert.equal(feFrame.getAttribute('sandbox'), '', 'HTML preview must default to scriptless sandbox=""');
  assert.match(feFrame.srcdoc, /Content-Security-Policy/i);
  assert.match(feFrame.srcdoc, /connect-src 'none'/i);
  assert.doesNotMatch(feFrame.srcdoc, /script-src/i);
  assert.equal(feFrame.getAttribute('referrerpolicy'), 'no-referrer');
  assert.match(feFrame.srcdoc, /Live HTML Report/);

  t.feState.selectedPath = 'artifacts/big.html';
  await t.loadWorkspaceFilePreview('artifacts/big.html', { resetLargeMode: true });
  const feBigFrame = domById.get('fe-html-iframe');
  assert.ok(feBigFrame);
  assert.match(feBigFrame.srcdoc, /Full >256KB HTML Rendered/);

  t.feState.htmlViewport = 'desktop';
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-html-iframe').className, /\bvp-desktop\b/);
  t.feState.htmlViewport = 'mobile';
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-html-iframe').className, /\bvp-mobile\b/);
  t.feState.htmlAllowScripts = true;
  t.renderWorkspaceFilesView();
  assert.equal(domById.get('fe-html-iframe').getAttribute('sandbox'), 'allow-scripts');
  assert.match(domById.get('fe-html-iframe').srcdoc, /script-src 'unsafe-inline'/);
  assert.match(domById.get('fe-html-iframe').srcdoc, /connect-src 'none'/);
  assert.equal(domById.get('fe-html-iframe').getAttribute('sandbox').includes('allow-same-origin'), false);
  t.feState.htmlViewport = 'auto';
  t.feState.htmlAllowScripts = false;

  t.feState.selectedPath = 'artifacts/report.html';
  await t.loadWorkspaceFilePreview('artifacts/report.html', { resetLargeMode: true });
  t.feStartInlineEditor();
  const feEditFrame = domById.get('fe-editor-html-live');
  assert.ok(feEditFrame, 'HTML split editor must render fe-editor-html-live');
  assert.equal(feEditFrame.getAttribute('sandbox'), '');
  assert.ok(domById.get('fe-editor-html-scripts-chk'), 'HTML split editor must expose script opt-in checkbox');
  assert.equal(feEditFrame.getAttribute('sandbox').includes('allow-same-origin'), false);
  t.feState.editing = false;

  t.feState.selectedPath = 'artifacts/chart.svg';
  await t.loadWorkspaceFilePreview('artifacts/chart.svg', { resetLargeMode: true });
  assert.ok(t.feState.svgObjectUrl);
  assert.match(domById.get('fe-content-scroll').innerHTML, /<img id="fe-media-img"/);
  t.feState.svgViewMode = 'raw';
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-content-scroll').innerHTML, /SVG 源码/);
  t.feState.svgViewMode = 'rendered';

  t.feState.selectedPath = 'artifacts/big.html';
  await t.loadWorkspaceFilePreview('artifacts/big.html', { resetLargeMode: true });
  const prevSha = t.feState.contentData.sha256;
  await t.loadWorkspaceFilesTree({ preservePath: true, isAutoRefresh: true });
  assert.equal(t.feState.contentData.sha256, prevSha);
  assert.equal(t.feState.contentLoading, false);

  t.feState.selectedPath = 'artifacts/shot.png';
  await t.loadWorkspaceFilePreview('artifacts/shot.png', { resetLargeMode: true });
  assert.equal(t.feState.mediaFitMode, true);
  assert.match(domById.get('fe-media-img').className, /\bfit-mode\b/);
  t.feState.mediaFitMode = false;
  t.feState.mediaZoom = 250;
  t.renderWorkspaceFilesView();
  assert.doesNotMatch(domById.get('fe-media-img').className, /\bfit-mode\b/);
  assert.match(domById.get('fe-content-scroll').innerHTML, /250%/);
  t.feState.mediaFitMode = true;
  t.feState.mediaZoom = 100;
  const imgUrl1 = t.feState.imgObjectUrl;
  assert.ok(imgUrl1);
  const blobCallsBefore = apiState.blobCalls.length;
  await t.loadWorkspaceFilePreview('artifacts/shot.png', { silent: true });
  assert.equal(apiState.blobCalls.length, blobCallsBefore);
  t.feState.entryMeta['artifacts/shot.png'] = {
    path: 'artifacts/shot.png',
    is_dir: false,
    size_bytes: 12,
    mtime: '2026-12-11T10:05:00Z',
  };
  apiState.files['artifacts/shot.png'].mtime = '2026-12-11T10:05:00Z';
  await t.loadWorkspaceFilePreview('artifacts/shot.png', { silent: true });
  const imgUrl2 = t.feState.imgObjectUrl;
  assert.notEqual(imgUrl2, imgUrl1);
  assert.ok(revokedUrls.includes(imgUrl1));

  t.feState.selectedPath = 'artifacts/huge.html';
  await t.loadWorkspaceFilePreview('artifacts/huge.html', { resetLargeMode: true });
  assert.equal(t.feState.htmlFullTooLarge, true);
  assert.match(domById.get('fe-content-scroll').innerHTML, /超过在线完整渲染上限/);
});

test('quick preview modal stays inside live console, exits fullscreen first on Escape, and cleans timers/DOM', async () => {
  const { t, domById, timers, createEl, dispatchDocClick, dispatchDocKeydown } = createHarness();

  assert.notEqual(t.fnv1a32Hex('abc1'), t.fnv1a32Hex('abc2'), 'fnv1a32Hex must distinguish same-length text edits');
  t.state.activeTab = 'workspace-console';
  t.state.liveConsole.open = true;
  t.state.liveConsole.toolsPaneOpen = true;
  t.state.liveConsole.wsId = 'WS-1';
  t.state.liveConsole.channel = 'acp';
  t.state.liveConsole.executions = [
    { exec_id: 'EX-1', kind: 'tool', name: 'write_file', target: 'artifacts/report.html', status: 'completed', turn: 1, output: 'ok' },
    { exec_id: 'EX-CMD', kind: 'command', name: 'Bash', target: 'artifacts/report.html', status: 'completed', turn: 1, output: 'ok' },
  ];
  t.state.liveConsole.selectedExecId = 'EX-CMD';
  t.renderToolsPane();
  assert.doesNotMatch(domById.get('wc-tool-detail').innerHTML, /实时预览/, 'command execution must not render file preview button');
  t.state.liveConsole.selectedExecId = 'EX-1';
  t.renderToolsPane();
  assert.match(domById.get('wc-tool-detail').innerHTML, /实时预览/);
  assert.match(
    t.formatToolOutputText({ args: { cmd: 'ls -la' } }),
    /"cmd": "ls -la"/
  );

  const clickLinkBtn = createEl('button', '');
  clickLinkBtn.setAttribute('data-action', 'wc-open-ws-file');
  clickLinkBtn.setAttribute('data-scope', 'workspace');
  clickLinkBtn.setAttribute('data-path', 'artifacts/report.html');
  await dispatchDocClick(clickLinkBtn);
  assert.equal(t.qfpState.open, true);
  assert.equal(t.state.activeTab, 'workspace-console', 'Quick preview must keep user inside Live Console without tab switch');
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false);
  const qfpFrame = domById.get('qfp-html-iframe');
  assert.ok(qfpFrame);
  assert.equal(qfpFrame.getAttribute('sandbox'), '');
  assert.match(qfpFrame.srcdoc, /connect-src 'none'/i);

  t.qfpState.fullscreen = true;
  t.renderQuickFilePreview();
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('qfp-fullscreen-backdrop'), true);
  t.qfpState.autoRefresh = true;
  t.qfpSyncAutoRefreshTimer();
  const qfpTimerId = t.qfpState.autoRefreshTimer;
  assert.ok(timers.has(qfpTimerId));
  await dispatchDocKeydown('Escape');
  assert.equal(t.qfpState.fullscreen, false, 'first Escape exits fullscreen without closing modal');
  assert.equal(t.qfpState.open, true);
  await dispatchDocKeydown('Escape');
  assert.equal(t.qfpState.open, false);
  assert.equal(timers.has(qfpTimerId), false);
  assert.equal(domById.get('qfp-body').innerHTML, '');
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), true);
});

test('markdown modal, context drawer, and draft attachments render sandboxed previews safely', async () => {
  const { t, domById, createEl, dispatchDocClick } = createHarness();

  t.openMdPreview('README.md', '# Title\n\n- **item**');
  assert.match(domById.get('md-preview-rendered').innerHTML, /<h1>Title<\/h1>/);
  assert.match(domById.get('md-preview-rendered').innerHTML, /<strong>item<\/strong>/);

  await t.openContextDrawer('WS-1', 'artifacts/report.html');
  const ctxFrame = domById.get('ctx-html-iframe');
  assert.ok(ctxFrame);
  assert.equal(ctxFrame.getAttribute('sandbox'), '');
  assert.match(ctxFrame.srcdoc, /connect-src 'none'/i);
  t.closeContextDrawer();
  assert.equal(domById.get('ctx-drawer-body').innerHTML, '');

  const previewBtn = createEl('button', '');
  previewBtn.setAttribute('data-draft-act', 'preview-att');
  previewBtn.setAttribute('data-draft-id', 'DRF-1');
  previewBtn.setAttribute('data-att-id', 'ATT-HTML');
  await dispatchDocClick(previewBtn);
  const attHtmlFrame = domById.get('draft-att-html-iframe');
  assert.ok(attHtmlFrame, 'Draft HTML attachment should render sandboxed iframe');
  assert.equal(attHtmlFrame.getAttribute('sandbox'), '');
  assert.match(attHtmlFrame.srcdoc, /connect-src 'none'/i);
  assert.match(attHtmlFrame.srcdoc, /Draft HTML/);

  previewBtn.setAttribute('data-att-id', 'ATT-SVG');
  await dispatchDocClick(previewBtn);
  assert.match(domById.get('draft-att-prev-body').innerHTML, /<img src="blob:mock\/.*image\/svg\+xml/);

  previewBtn.setAttribute('data-att-id', 'ATT-MD');
  await dispatchDocClick(previewBtn);
  assert.match(domById.get('draft-att-prev-body').innerHTML, /<h1>Draft MD<\/h1>/);
  assert.match(domById.get('draft-att-prev-body').innerHTML, /<strong>bold<\/strong>/);
  t.closeModal('draft-att-preview-modal');
  assert.equal(domById.get('draft-att-prev-body').innerHTML, '');
});

test('console queue refresh preserves 600ms chase timer and blocks stale epoch overwrites', () => {
  const { t } = createHarness();

  t.state.liveConsole.open = true;
  t.state.liveConsole.wsId = 'WS-1';
  t.state.liveConsole.epoch = 5;
  t.state.liveConsole.wsStatus = 'IDLE';
  t.state.allWorkspaces = [{ ...t.state.allWorkspaces[0], status: 'ACTIVE', current_epoch: 4 }];
  t.render();
  assert.equal(t.state.liveConsole.epoch, 5, 'stale epoch snapshot must not overwrite liveConsole');
  assert.equal(t.state.allWorkspaces[0].status, 'ACTIVE', 'render must not mutate state.allWorkspaces object');

  t.scheduleConsoleDetailRefresh('WS-1', 600);
  const delayIdBefore = t.getConsoleDelayTimer();
  assert.ok(delayIdBefore, '600ms follow-up refresh timer should be armed');
  t.refreshConsoleDetailAsync('WS-1');
  assert.equal(t.getConsoleDelayTimer(), delayIdBefore, 'immediate refresh must NOT clear the 600ms auto-dispatch timer');
});

test('sandboxed HTML preview safely hydrates workspace CSS/images/classic scripts without parent leaks or CSP relaxation', async () => {
  const { t, domById, apiState } = createHarness();

  // 1. Strict relative asset path & secret/traversal/extension guards
  assert.equal(t.resolveHtmlRelativeAssetPath('./src/styles.css?v=1', 'frontend', t.HTML_ASSET_CSS_EXTS), 'frontend/src/styles.css');
  assert.equal(t.resolveHtmlRelativeAssetPath('./vendor/tailwindcss.js', 'frontend', t.HTML_ASSET_SCRIPT_EXTS), 'frontend/vendor/tailwindcss.js');
  assert.equal(t.resolveHtmlRelativeAssetPath('./favicon.svg#icon', 'frontend', t.HTML_ASSET_IMG_EXTS), 'frontend/favicon.svg');

  for (const bad of [
    'https://cdn.example/a.js',
    '//cdn.example/a.js',
    '/abs.css',
    '../../escape.css',
    '.taskflow/context.json',
    '.taskflow/runtime/secret.css',
    '.git/config',
    '.env',
    'secrets/.env.css',
    'keys/id_rsa.js',
    'notes.txt',
  ]) {
    assert.equal(t.resolveHtmlRelativeAssetPath(bad, 'frontend', t.HTML_ASSET_CSS_EXTS), null, `CSS guard must reject ${bad}`);
    assert.equal(t.resolveHtmlRelativeAssetPath(bad, 'frontend', t.HTML_ASSET_SCRIPT_EXTS), null, `Script guard must reject ${bad}`);
    assert.equal(t.resolveHtmlRelativeAssetPath(bad, 'frontend', t.HTML_ASSET_IMG_EXTS), null, `Image guard must reject ${bad}`);
  }

  // 2. Register multi-file workspace HTML fixture mimicking frontend/index.html
  apiState.files['frontend/index.html'] = {
    content: [
      '<!doctype html><html><head>',
      '<link rel="icon" href="./favicon.ico" />',
      '<link rel="stylesheet" href="./src/styles.css" />',
      '<script src="./vendor/tailwindcss.js"></script>',
      '</head><body>',
      '<img src="./favicon.svg" alt="TaskFlow" />',
      '<img src="../../secret.png" alt="Escape" />',
      '<script type="module" src="./src/app.js"></script>',
      '</body></html>',
    ].join('\n'),
    mime_type: 'text/html; charset=utf-8',
    sha256: 'sha-idx-html',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };
  apiState.files['frontend/src/styles.css'] = {
    content: '.logo-bg { background: url("./logo.svg"); } /* </style> */',
    mime_type: 'text/css; charset=utf-8',
    sha256: 'sha-css-1',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };
  apiState.files['frontend/src/logo.svg'] = {
    content: '<svg xmlns="http://www.w3.org/2000/svg"><path d="M0 0"/></svg>',
    mime_type: 'image/svg+xml',
    sha256: 'sha-logo-svg',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };
  apiState.files['frontend/favicon.svg'] = {
    content: '<svg xmlns="http://www.w3.org/2000/svg"><circle r="8"/></svg>',
    mime_type: 'image/svg+xml',
    sha256: 'sha-fav-svg',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };
  apiState.files['frontend/vendor/tailwindcss.js'] = {
    content: 'window.__tw = "$& $$ $1 </script>ok";',
    mime_type: 'application/javascript; charset=utf-8',
    sha256: 'sha-tw-js',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };
  apiState.files['frontend/src/app.js'] = {
    content: 'console.log("module");',
    mime_type: 'application/javascript; charset=utf-8',
    sha256: 'sha-app-js',
    mtime: '2026-12-12T06:00:00Z',
    truncated: false,
  };

  // 3. Default allowScripts = false hydrates CSS + images safely without fetching JS or relaxing sandbox/CSP
  apiState.blobCalls.length = 0;
  await t.openQuickFilePreview('WS-1', { path: 'frontend/index.html', scope: 'workspace' });
  const qfpFrameStatic = domById.get('qfp-html-iframe');
  assert.ok(qfpFrameStatic, 'qfp-html-iframe should render');
  assert.equal(qfpFrameStatic.getAttribute('sandbox'), '');
  assert.match(qfpFrameStatic.srcdoc, /connect-src 'none'/i);
  assert.doesNotMatch(qfpFrameStatic.srcdoc, /script-src/i);
  assert.match(qfpFrameStatic.srcdoc, /<style data-taskflow-inlined="frontend\/src\/styles\.css">/);
  assert.match(qfpFrameStatic.srcdoc, /<\\\/style>/, '</style> inside CSS must be escaped');
  assert.match(qfpFrameStatic.srcdoc, /url\("data:image\/svg\+xml;charset=utf-8,/);
  assert.match(qfpFrameStatic.srcdoc, /<img src="data:image\/svg\+xml;charset=utf-8,/);
  assert.match(qfpFrameStatic.srcdoc, /src="data:image\/gif;base64,/, 'escaping relative image must be neutralized');
  assert.doesNotMatch(qfpFrameStatic.srcdoc, /\.\/favicon\.ico"[^>]*rel="icon"/);
  assert.doesNotMatch(qfpFrameStatic.srcdoc, /window\.__tw/);

  const fetchedPathsStatic = apiState.blobCalls.map(c => c.filePath);
  assert.equal(fetchedPathsStatic.includes('frontend/favicon.ico'), false, 'favicon.ico must not be fetched');
  assert.equal(fetchedPathsStatic.includes('frontend/vendor/tailwindcss.js'), false, 'script must not be fetched when allowScripts=false');
  assert.equal(fetchedPathsStatic.includes('frontend/src/app.js'), false, 'ES module script must never be fetched');
  assert.match(domById.get('qfp-body').innerHTML, /沙箱脚本/, 'static mode must show local-script hint');

  // 4. Opting into allowScripts = true inlines classic JS safely while keeping ES modules & allow-same-origin out
  apiState.blobCalls.length = 0;
  t.qfpState.htmlAllowScripts = true;
  t.renderQuickFilePreview();
  const qfpFrameScriptsImmediate = domById.get('qfp-html-iframe');
  assert.equal(qfpFrameScriptsImmediate.getAttribute('sandbox'), 'allow-scripts');
  assert.equal(qfpFrameScriptsImmediate.getAttribute('sandbox').includes('allow-same-origin'), false);
  await new Promise(resolve => setTimeout(resolve, 20));

  const qfpFrameScripts = domById.get('qfp-html-iframe');
  assert.equal(qfpFrameScripts.getAttribute('sandbox'), 'allow-scripts');
  assert.match(qfpFrameScripts.srcdoc, /script-src 'unsafe-inline'/);
  assert.match(qfpFrameScripts.srcdoc, /connect-src 'none'/i);
  assert.match(qfpFrameScripts.srcdoc, /<script data-taskflow-inlined="frontend\/vendor\/tailwindcss\.js">/);
  assert.ok(qfpFrameScripts.srcdoc.includes('$& $$ $1'), 'inlined JS must preserve $& $$ $1 replacement sequences verbatim');
  assert.match(qfpFrameScripts.srcdoc, /<\\\/script>ok/, '</script> inside JS must be escaped');
  assert.match(qfpFrameScripts.srcdoc, /skipped ES module script \.\/src\/app\.js/);
  assert.equal(apiState.blobCalls.some(c => c.filePath === 'frontend/src/app.js'), false, 'ES module must not be fetched');
  assert.match(domById.get('qfp-body').innerHTML, /ES 模块脚本/);

  // 5. Re-rendering on viewport switch uses hydrated cache with 0 extra fetches
  const callsAfterScriptHydrate = apiState.blobCalls.length;
  t.qfpState.htmlViewport = 'desktop';
  t.renderQuickFilePreview();
  assert.equal(apiState.blobCalls.length, callsAfterScriptHydrate, 'viewport switch must hit hydrated HTML cache with 0 extra fetches');
  assert.match(domById.get('qfp-html-iframe').srcdoc, /window\.__tw/);

  // 6. Invalidating HTML asset cache forces fresh fetch on next load
  t.invalidateWsHtmlAssetCache('WS-1', 'workspace');
  apiState.blobCalls.length = 0;
  await t.loadQuickFilePreview({ silent: false });
  assert.ok(apiState.blobCalls.some(c => c.filePath === 'frontend/src/styles.css'), 'cache invalidation must refetch CSS');
});

test('chat turn attachment click resolves tmp scope for current and legacy chat-attachments paths', async () => {
  const { t, domById, apiState, createEl, dispatchDocClick } = createHarness();

  assert.deepEqual(
    JSON.parse(JSON.stringify(t.resolveTurnAttachmentTarget('chat-attachments/att-1/shot.png'))),
    { scope: 'tmp', path: 'chat-attachments/att-1/shot.png', source: 'live' }
  );
  assert.deepEqual(
    JSON.parse(JSON.stringify(t.resolveTurnAttachmentTarget('tmp/chat-attachments/att-1/shot.png'))),
    { scope: 'tmp', path: 'chat-attachments/att-1/shot.png', source: 'live' }
  );
  assert.equal(t.resolveTurnAttachmentTarget('../escape.png'), null);
  assert.deepEqual(
    JSON.parse(JSON.stringify(t.resolveTurnAttachmentTarget('artifacts/report.html'))),
    { scope: 'workspace', path: 'artifacts/report.html', source: 'auto' }
  );

  apiState.files['chat-attachments/att-1/shot.png'] = {
    binaryBody: 'PNGDATA_ATT_V1',
    mime_type: 'image/png',
    size_bytes: 14,
    mtime: '2026-12-12T06:30:00Z',
  };
  apiState.files['chat-attachments/att-1/note.txt'] = {
    content: 'tmp note body',
    mime_type: 'text/plain; charset=utf-8',
    sha256: 'sha-att-note',
    mtime: '2026-12-12T06:30:00Z',
    truncated: false,
  };

  t.state.liveConsole.open = true;
  t.state.liveConsole.wsId = 'WS-1';
  apiState.blobCalls.length = 0;

  const btn = createEl('button', '');
  btn.setAttribute('data-action', 'wc-open-turn-att');
  btn.setAttribute('data-path', 'chat-attachments/att-1/shot.png');
  await dispatchDocClick(btn);

  assert.equal(t.qfpState.open, true);
  assert.equal(t.qfpState.scope, 'tmp');
  assert.equal(t.qfpState.path, 'chat-attachments/att-1/shot.png');
  assert.match(domById.get('qfp-sub').textContent, /临时目录/);
  assert.ok(
    apiState.blobCalls.some(
      c => c.filePath === 'chat-attachments/att-1/shot.png' && c.opts?.scope === 'tmp' && c.opts?.source === 'live'
    ),
    'chat attachment quick preview must fetch blob from scope=tmp&source=live'
  );

  // Legacy tmp/chat-attachments/... path strips prefix and still fetches from scope=tmp
  apiState.blobCalls.length = 0;
  btn.setAttribute('data-path', 'tmp/chat-attachments/att-1/shot.png');
  await dispatchDocClick(btn);
  assert.equal(t.qfpState.scope, 'tmp');
  assert.equal(t.qfpState.path, 'chat-attachments/att-1/shot.png');
  assert.ok(
    apiState.blobCalls.some(
      c => c.filePath === 'chat-attachments/att-1/shot.png' && c.opts?.scope === 'tmp' && c.opts?.source === 'live'
    )
  );

  // Non-rich-previewable attachment falls back to File Explorer on scope=tmp
  t.closeQuickFilePreview();
  btn.setAttribute('data-path', 'chat-attachments/att-1/note.txt');
  await dispatchDocClick(btn);
  assert.equal(t.feState.open, true);
  assert.equal(t.feState.scope, 'tmp');
  assert.equal(t.feState.selectedPath, 'chat-attachments/att-1/note.txt');

  // Missing tmp attachment renders helpful node-local cleanup/migration hint
  t.state.liveConsole.open = true;
  btn.setAttribute('data-path', 'chat-attachments/att-gone/missing.png');
  await dispatchDocClick(btn);
  assert.ok(t.qfpState.error, 'missing tmp attachment should record error');
  assert.match(domById.get('qfp-body').innerHTML, /临时目录附件仅保存在上传节点本地/);
});

test('unified three-dir resolution handles .workdata, env vars, custom scratch, Tools pane, and Markdown live images', async () => {
  const { t, domById, apiState, createEl } = createHarness();
  const wsCtx = { wsId: 'WS-1', workDir: 'WS-1', activeDataDir: '', source: 'auto' };

  // 1. Relative ../../.workdata & ../../.scratch + env vars + custom scratch_root
  const relData = t.resolveWorkspaceFileLink('../../.workdata/WS-1/frontend/src/app.js#L10', wsCtx);
  assert.equal(relData.scope, 'data');
  assert.equal(relData.relPath, 'frontend/src/app.js');
  assert.equal(relData.lineAnchor, '#L10');
  assert.equal(t.formatAcpExecTarget('../../.workdata/WS-1/frontend/src/app.js', wsCtx), '[data] frontend/src/app.js');

  const relTmp = t.resolveWorkspaceFileLink('../../.scratch/workspaces/WS-1/chat-attachments/att-1/a.png', wsCtx);
  assert.equal(relTmp.scope, 'tmp');
  assert.equal(relTmp.relPath, 'chat-attachments/att-1/a.png');
  assert.equal(t.formatAcpExecTarget('../../.scratch/workspaces/WS-1/chat-attachments/att-1/a.png', wsCtx), '[tmp] chat-attachments/att-1/a.png');

  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_DATA_DIR/README.md', wsCtx).scope, 'data');
  assert.equal(t.resolveWorkspaceFileLink('${TASKFLOW_DATA_DIR}/README.md', wsCtx).relPath, 'README.md');
  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_TMP_DIR/out/chart.html', wsCtx).scope, 'tmp');
  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_TMP_DIR/out/chart.html', wsCtx).relPath, 'out/chart.html');
  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_ARTIFACTS_DIR/spec.md', wsCtx).scope, 'workspace');
  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_ARTIFACTS_DIR/spec.md', wsCtx).relPath, 'artifacts/spec.md');

  // Custom TASKFLOW_SCRATCH_ROOT without /.scratch/ segment still classifies chat-attachments/ as tmp
  const customScratch = t.resolveWorkspaceFileLink('/mnt/nvme/tf-scratch/workspaces/WS-1/chat-attachments/att-1/a.png', wsCtx);
  assert.equal(customScratch.scope, 'tmp');
  assert.equal(customScratch.relPath, 'chat-attachments/att-1/a.png');
  assert.equal(t.formatAcpExecTarget('/mnt/nvme/tf-scratch/workspaces/WS-1/chat-attachments/att-1/a.png', wsCtx), '[tmp] chat-attachments/att-1/a.png');

  // Security guards reject .. escapes and tmp runtime/ssh secrets
  assert.equal(t.resolveWorkspaceFileLink('../../.workdata/WS-1/../escape.txt', wsCtx).scope, null);
  assert.equal(t.resolveWorkspaceFileLink('$TASKFLOW_TMP_DIR/runtime/ssh/id_ed25519', wsCtx).scope, null);

  // 2. renderToolsPane sets accurate data-scope & data-source="live" for .workdata, chat-attachments, and $TASKFLOW_TMP_DIR
  t.state.liveConsole.open = true;
  t.state.liveConsole.wsId = 'WS-1';
  t.state.liveConsole.toolsPaneOpen = true;
  t.state.liveConsole.channel = 'acp';
  t.state.liveConsole.executions = [
    { exec_id: 'EX-DATA', kind: 'tool', name: 'write_file', target: '../../.workdata/WS-1/artifacts/report.html', status: 'completed', turn: 1, output: 'ok' },
    { exec_id: 'EX-TMP', kind: 'tool', name: 'view_file', target: 'chat-attachments/att-1/shot.png', status: 'completed', turn: 1, output: 'ok' },
    { exec_id: 'EX-ENV', kind: 'tool', name: 'write_file', target: '$TASKFLOW_TMP_DIR/out/chart.html', status: 'completed', turn: 1, output: 'ok' },
  ];
  for (const [id, expScope, expPath] of [
    ['EX-DATA', 'data', 'artifacts/report.html'],
    ['EX-TMP', 'tmp', 'chat-attachments/att-1/shot.png'],
    ['EX-ENV', 'tmp', 'out/chart.html'],
  ]) {
    t.state.liveConsole.selectedExecId = id;
    t.renderToolsPane();
    const detailHtml = domById.get('wc-tool-detail').innerHTML;
    assert.match(detailHtml, new RegExp(`data-scope="${expScope}"`));
    assert.match(detailHtml, new RegExp(`data-path="${expPath.replace(/\./g, '\\.')}"`));
    assert.match(detailHtml, /data-source="live"/);
  }

  // 3. Markdown inline images & links route chat-attachments & env vars and force source="live" inside source="git" docs
  apiState.files['chat-attachments/att-1/shot.png'] = {
    binaryBody: 'PNGATT',
    mime_type: 'image/png',
    size_bytes: 6,
    mtime: '2026-12-12T07:00:00Z',
  };
  apiState.files['docs/plot.png'] = {
    binaryBody: 'PNGPLOT',
    mime_type: 'image/png',
    size_bytes: 7,
    mtime: '2026-12-12T07:00:00Z',
  };
  const mdOut = t.feRenderMarkdownSafe(
    [
      '![Shot](chat-attachments/att-1/shot.png)',
      '![Plot]($TASKFLOW_DATA_DIR/docs/plot.png)',
      '![GitSnapTmp](file:///home/u/.scratch/workspaces/WS-1/chat-attachments/att-1/shot.png)',
      '[DataDoc]($TASKFLOW_DATA_DIR/docs/guide.md)',
    ].join('\n\n'),
    { wsId: 'WS-1', workDir: 'WS-1', activeDataDir: '/data/ws1-repo', scope: 'workspace', source: 'git' }
  );
  assert.match(mdOut, /data-scope="tmp"[^>]*data-path="chat-attachments\/att-1\/shot\.png"[^>]*data-source="live"/);
  assert.match(mdOut, /data-scope="data"[^>]*data-path="docs\/plot\.png"[^>]*data-source="live"/);
  assert.match(mdOut, /data-scope="data"[^>]*data-path="docs\/guide\.md"[^>]*data-source="live"/);

  const mdHost = createEl('div', 'test-md-live-scope');
  mdHost.innerHTML = mdOut;
  apiState.blobCalls.length = 0;
  await t.hydrateWorkspaceInlineImages(mdHost);
  assert.ok(apiState.blobCalls.length > 0);
  for (const call of apiState.blobCalls) {
    assert.equal(call.opts.source, 'live', 'tmp/data inline image hydration must force source=live even from git-mode Markdown');
  }
});

test('file explorer handles tmp offline UI, tmp breadcrumbs, nonexistent quick-jump dirs, and resets htmlAllowScripts per file', async () => {
  const { t, domById } = createHarness();

  // 1. Offline UNAVAILABLE on scope=tmp shows dedicated tmp unavailable copy (not data store UI)
  t.feState.open = true;
  t.feState.wsId = 'WS-1';
  t.feState.scope = 'tmp';
  t.feState.treeLoading = false;
  t.feState.treeError = null;
  t.feState.treeData = {
    source: 'UNAVAILABLE',
    can_live: false,
    notice: '节点离线',
    entries: [],
  };
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-source-badge').textContent, /仅本机在线可用/);
  assert.match(domById.get('fe-content-scroll').innerHTML, /临时目录暂不可实时浏览/);
  assert.doesNotMatch(domById.get('fe-content-scroll').innerHTML, /中间数据目录/);

  // 2. Online scope=tmp uses tmp/WS-1 breadcrumb & empty dir fallback for quick-jump chat-attachments
  t.feState.treeData = {
    workspace_id: 'WS-1',
    scope: 'tmp',
    source: 'AGENT_LIVE',
    can_live: true,
    entries: [],
    total_in_dir: 0,
    has_more: false,
  };
  t.feState.dirCache = {
    '': { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: null },
  };
  t.feState.selectedPath = '';
  const origTree = t.apiStateRef.getWorkspaceFileTree;
  t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
    if (opts.dir === 'chat-attachments') throw new Error('HTTP 404');
    return {
      workspace_id: wsId,
      scope: opts.scope || 'tmp',
      source: 'AGENT_LIVE',
      can_live: true,
      entries: [],
      total_in_dir: 0,
      has_more: false,
    };
  };
  await t.feSelectPath('chat-attachments', true, false, { forceDir: true });
  t.apiStateRef.getWorkspaceFileTree = origTree;
  assert.match(domById.get('fe-breadcrumbs').innerHTML, /tmp\/WS-1/);
  assert.match(domById.get('fe-content-scroll').innerHTML, /目录 <code[^>]*>chat-attachments<\/code> 当前为空/);
  assert.doesNotMatch(domById.get('fe-content-scroll').innerHTML, /读取文件失败/);

  // 3. Switching to another file in File Explorer resets feState.htmlAllowScripts back to false
  await t.openWorkspaceFilesView('WS-1', { path: 'artifacts/report.html', scope: 'workspace' });
  t.feState.htmlAllowScripts = true;
  t.renderWorkspaceFilesView();
  assert.equal(domById.get('fe-html-iframe').getAttribute('sandbox'), 'allow-scripts');
  await t.feSelectPath('artifacts/big.html');
  assert.equal(t.feState.htmlAllowScripts, false, 'switching files must reset htmlAllowScripts to safe default false');
  assert.equal(domById.get('fe-html-iframe').getAttribute('sandbox'), '');
});

test('HTML hydration handles minified attrs, defer scripts, @import/srcset/root leaks, responsive SVG, and Escape modal z-order', async () => {
  const { t, domById, apiState, dispatchDocKeydown } = createHarness();

  // 1. Standalone applySandboxedHtmlIframe without assetCtx still neutralizes relative/root refs
  const { createEl } = createHarness();
  const standIframe = createEl('iframe', 'standalone-test');
  t.applySandboxedHtmlIframe(
    standIframe,
    '<html><head><link rel="stylesheet" href="./s.css"></head><body><img src="/root-leak.png"></body></html>',
    false
  );
  assert.doesNotMatch(standIframe.srcdoc, /href="\.\/s\.css"/);
  assert.match(standIframe.srcdoc, /src="data:image\/gif;base64,/);

  // 2. Minified attrs, entities, src= inside title, srcset, <source>, @import, root-relative leak, inline <style>, defer script
  apiState.files['site/page.html'] = {
    content: [
      '<!doctype html><html><head>',
      '<link rel="stylesheet"href="./css/a&amp;b.css">',
      '<link rel="stylesheet" href="/origin-leak.css">',
      '<style>@import "./base.css"; .hero{background:url("./img/logo.svg")}</style>',
      '<script defer type="text/javascript; charset=utf-8" src="./js/app.js"></script>',
      '</head><body>',
      '<picture><source srcset="./img/logo.svg 2x"><img title="see src=foo"src="./img/logo.svg" srcset="./img/logo.svg 2x"></picture>',
      '<div id="mount"></div>',
      '</body></html>',
    ].join('\n'),
    mime_type: 'text/html; charset=utf-8',
    sha256: 'sha-site-page',
    mtime: '2026-12-12T07:00:00Z',
    truncated: false,
  };
  apiState.files['site/css/a&b.css'] = {
    content: '@import url("../other.css"); .card{color:#111}',
    mime_type: 'text/css; charset=utf-8',
    sha256: 'sha-css-ab',
    mtime: '2026-12-12T07:00:00Z',
    truncated: false,
  };
  apiState.files['site/img/logo.svg'] = {
    content: '<svg viewBox="0 0 100 100" xmlns="http://www.w3.org/2000/svg"><circle r="10"/></svg>',
    mime_type: 'image/svg+xml',
    sha256: 'sha-logo',
    mtime: '2026-12-12T07:00:00Z',
    truncated: false,
  };
  apiState.files['site/js/app.js'] = {
    content: 'document.getElementById("mount").textContent="DEFER_OK";',
    mime_type: 'application/javascript',
    sha256: 'sha-js-defer',
    mtime: '2026-12-12T07:00:00Z',
    truncated: false,
  };

  const hydrated = await t.hydrateSandboxedHtmlWorkspaceAssets(apiState.files['site/page.html'].content, {
    wsId: 'WS-1',
    scope: 'workspace',
    filePath: 'site/page.html',
    source: 'auto',
    allowScripts: true,
  });
  assert.match(hydrated.html, /<style data-taskflow-inlined="site\/css\/a&amp;b\.css">/);
  assert.match(hydrated.html, /skipped @import \.\.\/other\.css/);
  assert.match(hydrated.html, /skipped local stylesheet \/origin-leak\.css/);
  assert.match(hydrated.html, /skipped @import \.\/base\.css/);
  assert.match(hydrated.html, /\.hero\{background:url\("data:image\/svg\+xml;charset=utf-8,/);
  assert.ok(hydrated.html.includes('title="see src=foo"'), 'title attr must not have src=foo corrupted');
  assert.match(hydrated.html, /<img title="see src=foo" src="data:image\/svg\+xml;charset=utf-8,/);
  assert.match(hydrated.html, /data-taskflow-stripped-srcset="\.\/img\/logo\.svg 2x"/);
  const deferIdx = hydrated.html.indexOf('<script data-taskflow-inlined="site/js/app.js">');
  const mountIdx = hydrated.html.indexOf('<div id="mount"></div>');
  const bodyCloseIdx = hydrated.html.indexOf('</body>');
  assert.ok(deferIdx > mountIdx && deferIdx < bodyCloseIdx, 'defer script must relocate after DOM body content and before </body>');

  // 3. Responsive SVG (naturalWidth === 0, complete === true, data-is-svg === '1') must NOT show error card
  t.qfpState.open = true;
  t.qfpState.wsId = 'WS-1';
  t.qfpState.path = 'artifacts/chart.svg';
  t.qfpState.contentData = { size_bytes: 50, mime_type: 'image/svg+xml' };
  domById.get('qfp-body').innerHTML = t.buildMediaPreviewHtml({
    url: 'blob:mock/svg-responsive',
    alt: 'artifacts/chart.svg',
    sizeBytes: 50,
    isSvg: true,
    prefix: 'qfp',
  });
  const mediaImg = domById.get('qfp-media-img');
  mediaImg.naturalWidth = 0;
  mediaImg.naturalHeight = 0;
  mediaImg.complete = true;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(mediaImg.classList.contains('svg-no-intrinsic-size'), true);
  assert.doesNotMatch(domById.get('qfp-body').innerHTML, /图像解码或加载失败/);

  // 4. confirm-modal on top of ws-file-preview-modal closes confirm-modal FIRST on Escape
  t.openModal('ws-file-preview-modal');
  t.openModal('confirm-modal');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false);
  await dispatchDocKeydown('Escape');
  assert.equal(domById.get('confirm-modal').classList.contains('hidden'), true, 'Escape must dismiss higher-z confirm-modal first');
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false, 'underlying ws-file-preview-modal must stay open');
});

test('P0/P1 HTML sandbox CSP, script breakout + Tailwind syntax, ReDoS guard, dual SVG image attrs, ON->OFF termination & SVG zoom', async () => {
  const { t, domById, createEl, apiState } = createHarness();

  // 1. P0 injectSandboxedHtmlCsp resists spoofed <head> in comments/script/template
  const spoofHtml = '<!-- <head> --><script>const h = "<head>";</script><template><head></head></template><div>Body</div>';
  const cspSpoof = t.injectSandboxedHtmlCsp(spoofHtml, false);
  assert.equal(cspSpoof.startsWith('<meta http-equiv="Content-Security-Policy"'), true);

  const doctypeHtml = '\uFEFF<!DOCTYPE html><!-- <head> --><html><body>ok</body></html>';
  const cspDoc = t.injectSandboxedHtmlCsp(doctypeHtml, true);
  assert.match(cspDoc, /^\uFEFF<!DOCTYPE html><meta http-equiv="Content-Security-Policy"/);
  assert.match(cspDoc, /script-src 'unsafe-inline'/);

  // 2. P0 escapeInlineScriptContent prevents HTML5 script double-escaped breakout & preserves valid Tailwind bundle
  const breakoutJs = 'const x = "<!-- <script>alert(1)</script> -->"; const y = 1;';
  const escapedBreakout = t.escapeInlineScriptContent(breakoutJs);
  assert.equal(escapedBreakout.includes('<!--'), false);
  assert.equal(/<script/i.test(escapedBreakout), false);
  assert.equal(/<\/script/i.test(escapedBreakout), false);
  assert.doesNotThrow(() => new vm.Script(escapedBreakout));

  const tailwindRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'vendor/tailwindcss.js'), 'utf8');
  const escapedTw = t.escapeInlineScriptContent(tailwindRaw);
  assert.doesNotThrow(() => new vm.Script(escapedTw));

  // 3. P1 HTML/CSS leak coverage: @import breakout, same-scheme http:/, duplicate attrs first-wins, dual SVG href/xlink:href, video/input/preload/style/background/image-set/data srcset/self-closing
  const advHtml = [
    '<!doctype html><html><head>',
    '<link rel="preload" as="style" href="./pre.css">',
    '<style>@import "*/evil.css"; @import url("./eof.css")</style>',
    '</head><body>',
    '<script>const fake = "</body>";</script><!-- </body> -->',
    '<script defer src="./deferred.js"></script>',
    '<img src="./shot.png" src="https://safe.example/ok.png">',
    '<img src=./shot.png/>',
    '<img srcset="data:image/png;base64,AAA,BBB 1x, ./shot.png 2x">',
    '<video poster="./shot.png"></video>',
    '<input type="image" src="http:/api/v1/workspaces">',
    '<div style="background:image-set(url(\x27./shot.png\x27) 1x, url(\x27https://ok.example/a.png\x27) 2x)"></div>',
    '<table background="./shot.png"></table>',
    '<svg><image href="./shot.png" xlink:href="/root-leak.png"><feImage xlink:href="https:leak.css"/></image></svg>',
    '<div id="dom-end"></div>',
    '</body></html>',
  ].join('\n');
  apiState.files['site/shot.png'] = {
    binaryBody: 'PNGDATA',
    mime_type: 'image/png',
    size_bytes: 7,
    mtime: '2026-12-12T08:00:00Z',
  };
  apiState.files['site/deferred.js'] = {
    content: 'window.__def = 1;',
    mime_type: 'application/javascript',
    sha256: 'sha-def',
    mtime: '2026-12-12T08:00:00Z',
  };

  // Sync neutralization guarantees zero parent leaks even without hydration
  const syncNeutral = t.neutralizeRelativeHtmlAssetsSync(advHtml, 'site');
  assert.equal(syncNeutral.includes('src="./shot.png"'), false);
  assert.equal(syncNeutral.includes('href="./pre.css"'), false);
  assert.equal(syncNeutral.includes('poster="./shot.png"'), false);
  assert.equal(syncNeutral.includes('http:/api/v1/workspaces'), false);
  assert.equal(syncNeutral.includes('xlink:href="/root-leak.png"'), false);
  assert.equal(syncNeutral.includes('https:leak.css'), false);
  assert.equal(syncNeutral.includes('background="./shot.png"'), false);
  assert.match(syncNeutral, /\* \/evil\.css/);
  // data: URI containing comma inside srcset must not be destroyed
  const dataSrcsetOnly = '<img srcset="data:image/png;base64,AAA,BBB 1x">';
  assert.equal(t.neutralizeRelativeHtmlAssetsSync(dataSrcsetOnly, ''), dataSrcsetOnly);

  // Hydrated placement of <script defer>: must land after #dom-end and before real closing </body>
  const hydAdv = await t.hydrateSandboxedHtmlWorkspaceAssets(advHtml, {
    wsId: 'WS-1',
    scope: 'workspace',
    filePath: 'site/index.html',
    source: 'auto',
    allowScripts: true,
  });
  const realBodyCloseIdx = hydAdv.html.lastIndexOf('</body>');
  const domEndIdx = hydAdv.html.indexOf('<div id="dom-end"></div>');
  const hydratedDefIdx = hydAdv.html.indexOf('<script data-taskflow-inlined="site/deferred.js">');
  assert.ok(hydratedDefIdx > domEndIdx && hydratedDefIdx < realBodyCloseIdx);
  assert.equal(hydAdv.html.includes('href="./shot.png"'), false);
  assert.equal(hydAdv.html.includes('xlink:href="/root-leak.png"'), false);

  // 4. Linear ReDoS guard (< 200ms on 20KB pathological inputs)
  const redosHtml = `${'<!-- '.repeat(2500)}<style>${'@import '.repeat(2500)}${'url("'.repeat(2500)}</style>`;
  const t0 = Date.now();
  t.inspectHtmlLocalReferences(redosHtml, '');
  t.neutralizeRelativeHtmlAssetsSync(redosHtml, '');
  assert.ok(Date.now() - t0 < 200, 'linear HTML/CSS scanner must finish within 200ms on adversarial input');

  // 5. applySandboxedHtmlIframe ON -> OFF immediately terminates active scripts and rejects safely
  const iframeEl = createEl('iframe', 'toggle-frame');
  const origBlob = t.apiStateRef.fetchWorkspaceFileBlob;
  let releaseSlowBlob;
  t.apiStateRef.fetchWorkspaceFileBlob = () =>
    new Promise((_res, rej) => {
      releaseSlowBlob = () => rej(new Error('network abort'));
    });
  const pendingOn = t.applySandboxedHtmlIframe(iframeEl, '<html><body><img src="./shot.png"><script src="./a.js"></script></body></html>', true, {
    wsId: 'WS-1',
    scope: 'workspace',
    filePath: 'site/slow.html',
    source: 'auto',
  });
  assert.equal(iframeEl.getAttribute('sandbox'), 'allow-scripts');
  const pendingOff = t.applySandboxedHtmlIframe(iframeEl, '<html><body><img src="./shot.png"><script src="./a.js"></script></body></html>', false, {
    wsId: 'WS-1',
    scope: 'workspace',
    filePath: 'site/slow.html',
    source: 'auto',
  });
  assert.equal(iframeEl.getAttribute('sandbox'), '');
  assert.equal(iframeEl.srcdoc.includes('src="./shot.png"'), false, 'ON->OFF must synchronously write neutralized srcdoc');
  if (releaseSlowBlob) releaseSlowBlob();
  await Promise.allSettled([pendingOn, pendingOff]);
  t.apiStateRef.fetchWorkspaceFileBlob = origBlob;
  assert.equal(iframeEl.srcdoc.includes('src="./shot.png"'), false, 'rejection fallback must stay neutralized');

  // 6. Intrinsic-sizeless SVG zoom computes explicit pixel dimensions when exiting fit mode
  t.qfpState.open = true;
  t.qfpState.mediaFitMode = false;
  t.qfpState.mediaZoom = 200;
  domById.get('qfp-body').innerHTML = t.buildMediaPreviewHtml({
    url: 'blob:mock/svg-zoom',
    alt: 'artifacts/chart.svg',
    sizeBytes: 50,
    isSvg: true,
    prefix: 'qfp',
  });
  const zoomImg = domById.get('qfp-media-img');
  zoomImg.naturalWidth = 0;
  zoomImg.naturalHeight = 0;
  zoomImg.complete = true;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(zoomImg.style.width, '1280px');
  assert.equal(zoomImg.style.minHeight, '480px');
  assert.equal(zoomImg.classList.contains('svg-no-intrinsic-size'), false);
});

test('P1/P2 scope resolution: Windows paths, rejected explicit non-fallthrough, bare $TASKFLOW_ARTIFACTS_DIR, %20 attachments, ACL parity & formatAcpExecTarget', () => {
  const { t, domById } = createHarness();
  const winCtx = {
    wsId: 'WS-1',
    workDir: 'WS-1',
    activeDataDir: 'D:\\custom\\WS-1',
    baseDir: 'docs',
  };

  // 1. Windows D:\ activeDataDir resolution
  const winRes = t.resolveRelativeScopedPath('D:\\custom\\WS-1\\sub\\note.md', winCtx);
  assert.deepEqual(JSON.parse(JSON.stringify({ s: winRes.scope, p: winRes.relPath, src: winRes.source })), {
    s: 'data',
    p: 'sub/note.md',
    src: 'live',
  });

  // 2. Rejected explicit paths must return null (no baseDir fallthrough)
  assert.equal(t.resolveRelativeScopedPath('D:\\outside\\secret.txt', winCtx), null);
  assert.equal(t.resolveRelativeScopedPath('../../.workdata/WS-1/../escape.txt', winCtx), null);
  assert.equal(t.resolveRelativeScopedPath('workspaces/WS-1/.taskflow/runtime_state.json', winCtx), null);
  const artDirLink = t.resolveWorkspaceFileLink('$TASKFLOW_ARTIFACTS_DIR', winCtx);
  assert.equal(artDirLink.isDir, true);
  assert.equal(artDirLink.relPath, 'artifacts');
  assert.equal(t.resolveRelativeScopedPath('$TASKFLOW_ARTIFACTS_DIR', winCtx), null);
  // Genuine relative Markdown link with baseDir still resolves
  const legRel = t.resolveRelativeScopedPath('../artifacts/shot.png', winCtx);
  assert.deepEqual(JSON.parse(JSON.stringify({ s: legRel.scope, p: legRel.relPath })), {
    s: 'workspace',
    p: 'artifacts/shot.png',
  });

  // 3. ACL parity case-insensitive & staging/old paths
  assert.equal(t.isRestrictedWorkspaceRelPath('.TASKFLOW/RUNTIME_STATE.JSON', 'workspace'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime.staging/tmp.json', 'workspace'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime.old/x', 'workspace'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('Runtime.Staging/cfg', 'tmp'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('Runtime.Old/cfg', 'tmp'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow-runtime/ssh/key', 'tmp'), true);

  // 4. %20/CJK and trailing-slash chat-attachments
  const encAtt = t.resolveTurnAttachmentTarget('chat-attachments/att%201/%E5%9B%BE%201.png');
  assert.deepEqual(JSON.parse(JSON.stringify(encAtt)), {
    scope: 'tmp',
    path: 'chat-attachments/att 1/图 1.png',
    source: 'live',
  });
  const encRelAtt = t.resolveRelativeScopedPath('chat-attachments/att%201/%E5%9B%BE%201.png', { baseDir: 'docs' });
  assert.equal(encRelAtt.scope, 'tmp');
  assert.equal(encRelAtt.relPath, 'chat-attachments/att 1/图 1.png');
  assert.equal(t.resolveTurnAttachmentTarget('chat-attachments/'), null);
  assert.equal(t.resolveTurnAttachmentTarget('chat-attachments/att-1/'), null);
  assert.equal(t.resolveRelativeScopedPath('chat-attachments/', winCtx), null);
  assert.equal(t.resolveRelativeScopedPath('chat-attachments', winCtx), null);
  assert.equal(t.resolveRelativeScopedPath('tmp/chat-attachments/', winCtx), null);

  // 5. formatAcpExecTarget & renderAcpTurnCard keep commands & traversal intact
  assert.equal(t.formatAcpExecTarget('cat /home/u/.workdata/WS-1/a.txt', winCtx), 'cat /home/u/.workdata/WS-1/a.txt');
  assert.equal(t.formatAcpExecTarget('  /home/u/.workdata/WS-1/a.txt', winCtx), '/home/u/.workdata/WS-1/a.txt');
  assert.equal(t.formatAcpExecTarget('../../.workdata/WS-1/../secret.txt', winCtx), '../../.workdata/WS-1/../secret.txt');
  assert.equal(t.formatAcpExecTarget('/home/u/My Dir/.workdata/WS-1/a b.txt', winCtx), '[data] a b.txt');

  // Render turn card with command target vs tool target
  t.state.liveConsole = {
    ...t.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    executions: [
      { exec_id: 'EX-CMD', kind: 'command', name: 'Bash', target: 'cat /data/ws1-repo/README.md', status: 'completed', turn: 1 },
      { exec_id: 'EX-TOOL', kind: 'tool', name: 'Read', target: '/data/ws1-repo/README.md', status: 'completed', turn: 1 },
    ],
  };
  const cardHtml = t.renderAcpTurnCard({ turnIndex: 1, promptText: 'hi', execIds: ['EX-CMD', 'EX-TOOL'], completed: true });
  assert.ok(cardHtml.includes('cat /data/ws1-repo/README.md'));
  assert.ok(cardHtml.includes('[data] README.md'));

  // Exact (scope, path, source) tuples in renderToolsPane
  t.state.liveConsole.toolsPaneOpen = true;
  t.state.liveConsole.selectedExecId = 'EX-TOOL';
  t.renderToolsPane();
  const toolDetail = domById.get('wc-tool-detail').innerHTML;
  assert.match(toolDetail, /data-scope="data"/);
  assert.match(toolDetail, /data-path="README\.md"/);
  assert.match(toolDetail, /data-source="live"/);
  // Command execution never shows file quick-preview button
  t.state.liveConsole.selectedExecId = 'EX-CMD';
  t.renderToolsPane();
  assert.doesNotMatch(domById.get('wc-tool-detail').innerHTML, /data-action="wc-open-ws-file"/);
});

test('P1/P2 File Explorer: modal cleanup, scope reset, feSelectPath race guard & dir 500 error card retry', async () => {
  const { t, domById, apiState, revokedUrls, dispatchDocClick } = createHarness();

  // 1. openWorkspaceFilesView closes md-preview-modal and ws-file-preview-modal
  t.openModal('md-preview-modal');
  await t.openQuickFilePreview('WS-1', { path: 'artifacts/report.html', scope: 'workspace' });
  assert.equal(domById.get('md-preview-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false);
  await t.openWorkspaceFilesView('WS-1');
  assert.equal(domById.get('md-preview-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), true);
  assert.equal(t.qfpState.open, false);

  // 2. #fe-scope-switch-wrap resets htmlAllowScripts, treeData, and revokes active media URL
  t.feState.htmlAllowScripts = true;
  const testBlobUrl = 'blob:mock/scope-switch-revoke';
  t.feState.imgObjectUrl = testBlobUrl;
  const scopeBtn = {
    getAttribute: k => (k === 'data-fe-scope' ? 'data' : null),
    closest: s => (s === '#fe-scope-switch-wrap [data-fe-scope]' ? scopeBtn : null),
  };
  await dispatchDocClick(scopeBtn);
  assert.equal(t.feState.scope, 'data');
  assert.equal(t.feState.htmlAllowScripts, false);
  assert.ok(revokedUrls.includes(testBlobUrl));

  // 3. Virtual chat-attachments deep-link in tmp scope avoids content 404
  const origTreeFn = t.apiStateRef.getWorkspaceFileTree;
  t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
    if (opts.dir === 'chat-attachments') {
      const e = new Error('[ERR_NOT_FOUND] resource not found');
      e.code = 'ERR_NOT_FOUND';
      throw e;
    }
    return origTreeFn(wsId, opts);
  };
  apiState.contentCalls.length = 0;
  await t.openWorkspaceFilesView('WS-1', { scope: 'tmp', path: 'chat-attachments' });
  assert.equal(apiState.contentCalls.some(c => c.filePath === 'chat-attachments'), false);
  assert.match(domById.get('fe-content-scroll').innerHTML, /目录 <code[^>]*>chat-attachments<\/code> 当前为空/);

  // 4. Dir HTTP 500 surfaces retry card instead of empty folder, and retry succeeds
  let failDir500 = true;
  t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
    if (opts.dir === 'broken-dir' && failDir500) {
      throw new Error('HTTP 500 Internal Server Error');
    }
    if (opts.dir === 'broken-dir') {
      return {
        workspace_id: wsId,
        scope: opts.scope || 'workspace',
        source: 'AGENT_LIVE',
        can_live: true,
        entries: [],
        total_in_dir: 0,
        has_more: false,
      };
    }
    return origTreeFn(wsId, opts);
  };
  await t.openWorkspaceFilesView('WS-1', { scope: 'workspace' });
  await t.feSelectPath('broken-dir', true, true, { forceDir: true });
  assert.match(domById.get('fe-content-scroll').innerHTML, /加载目录失败/);
  assert.match(domById.get('fe-content-scroll').innerHTML, /500 Internal Server Error/);
  assert.match(domById.get('fe-content-scroll').innerHTML, /id="fe-retry-dir-btn"/);
  failDir500 = false;
  const retryBtn = domById.get('fe-retry-dir-btn');
  await dispatchDocClick(retryBtn);
  assert.match(domById.get('fe-content-scroll').innerHTML, /目录 <code[^>]*>broken-dir<\/code> 当前为空/);
  t.apiStateRef.getWorkspaceFileTree = origTreeFn;

  // 5. feSelectPath stale-await race guard preserves newer preview and revokes stale blob
  const origBlobFn = t.apiStateRef.fetchWorkspaceFileBlob;
  let resolveSlowShot;
  t.apiStateRef.fetchWorkspaceFileBlob = async (wsId, filePath, opts) => {
    if (filePath === 'artifacts/shot.png') {
      await new Promise(r => { resolveSlowShot = r; });
    }
    return origBlobFn(wsId, filePath, opts);
  };
  const pSlow = t.feSelectPath('artifacts/shot.png');
  await new Promise(r => setTimeout(r, 0));
  await t.feSelectPath('artifacts/report.html');
  assert.equal(t.feState.selectedPath, 'artifacts/report.html');
  assert.equal(t.feState.contentData.path, 'artifacts/report.html');
  if (resolveSlowShot) resolveSlowShot();
  await pSlow;
  t.apiStateRef.fetchWorkspaceFileBlob = origBlobFn;
  assert.equal(t.feState.selectedPath, 'artifacts/report.html');
  assert.equal(t.feState.contentData.path, 'artifacts/report.html');
});

test('ACP tool call display deduplicates formatToolOutputText, refines collapse selection, and unifies failed/stopped labels', () => {
  const { t, domById } = createHarness();

  // 1. formatToolOutputText deduplicates identical trimmed rawOutput and content text while preserving distinct chunks
  const dupOut = t.formatToolOutputText({
    rawOutput: 'no edits were applied: target content not found  \n',
    content: [
      { content: { text: 'no edits were applied: target content not found' } },
      { text: 'line 42 hint' },
      { text: '  line 42 hint  ' },
    ],
  });
  assert.equal(
    dupOut,
    'no edits were applied: target content not found  \n\nline 42 hint'
  );

  // 2. renderAcpTurnCard with 6 failed + 145 completed preserves 2 recent failed + 2 recent completed and reports counts
  const execs = [];
  const execIds = [];
  for (let i = 1; i <= 6; i++) {
    const id = `EX-F-${i}`;
    execIds.push(id);
    execs.push({ exec_id: id, kind: 'tool', name: `Edit-${i}`, target: 'src/app.js', status: 'failed', turn: 1 });
  }
  for (let i = 1; i <= 145; i++) {
    const id = `EX-OK-${i}`;
    execIds.push(id);
    execs.push({ exec_id: id, kind: 'tool', name: `Read-${i}`, target: 'src/app.js', status: 'completed', turn: 1 });
  }
  t.state.liveConsole = {
    ...t.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    executions: execs,
  };
  const card151 = t.renderAcpTurnCard({ turnIndex: 1, promptText: 'fix all', execIds, completed: false });
  assert.equal(card151.includes('data-open-exec="EX-F-5"'), true);
  assert.equal(card151.includes('data-open-exec="EX-F-6"'), true);
  assert.equal(card151.includes('data-open-exec="EX-F-1"'), false);
  assert.equal(card151.includes('data-open-exec="EX-OK-144"'), true);
  assert.equal(card151.includes('data-open-exec="EX-OK-145"'), true);
  assert.equal(card151.includes('展开其余 147 项（共 151 项 · 含 6 项失败）'), true);

  // 3. Active running / awaiting_approval items stay unconditionally visible alongside completed
  t.state.liveConsole.executions = [
    { exec_id: 'EX-RUN', kind: 'command', name: 'RunTests', target: 'cargo test', status: 'running', turn: 2 },
    { exec_id: 'EX-WAIT', kind: 'tool', name: 'Write', target: 'a.js', status: 'awaiting_approval', turn: 2 },
    { exec_id: 'EX-FAIL', kind: 'tool', name: 'EditFail', target: 'b.js', status: 'failed', turn: 2 },
    { exec_id: 'EX-STOP', kind: 'tool', name: 'EditStop', target: 'c.js', status: 'stopped', turn: 2 },
    { exec_id: 'EX-DONE', kind: 'tool', name: 'ReadDone', target: 'd.js', status: 'completed', turn: 2 },
  ];
  const cardMixed = t.renderAcpTurnCard({
    turnIndex: 2,
    promptText: 'mixed',
    execIds: ['EX-RUN', 'EX-WAIT', 'EX-FAIL', 'EX-STOP', 'EX-DONE'],
    completed: false,
  });
  assert.equal(cardMixed.includes('data-open-exec="EX-RUN"'), true);
  assert.equal(cardMixed.includes('data-open-exec="EX-WAIT"'), true);
  assert.equal(cardMixed.includes('展开其余 1 项（共 5 项 · 含 1 项失败 · 含 1 项已中止）'), true);

  // 4. failed displays '失败' and stopped displays '已中止' consistently in turn card (expanded) and tools drawer
  t.state.liveConsole._expandedExecTurns = { 2: true };
  const cardExpanded = t.renderAcpTurnCard({
    turnIndex: 2,
    promptText: 'mixed',
    execIds: ['EX-FAIL', 'EX-STOP'],
    completed: true,
  });
  assert.match(cardExpanded, />失败<\/span>/);
  assert.match(cardExpanded, />已中止<\/span>/);

  t.state.liveConsole.toolsPaneOpen = true;
  t.state.liveConsole.toolsFilter = 'all';
  t.state.liveConsole.selectedExecId = 'EX-FAIL';
  t.renderToolsPane();
  const listHtml = domById.get('wc-tools-list').innerHTML;
  assert.match(listHtml, />失败<\/span>/);
  assert.match(listHtml, />已中止<\/span>/);
  assert.doesNotMatch(listHtml, />已停止<\/span>/);
});
