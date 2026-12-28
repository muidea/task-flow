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
      async dispatchEvent(ev) {
        const list = listeners.get(ev.type) || [];
        for (const fn of list) await fn(ev);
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
      const dirNorm = String(opts.dir || '').replace(/\\/g, '/').replace(/^\/+|\/+$/g, '');
      if (dirNorm && Object.prototype.hasOwnProperty.call(f, dirNorm)) {
        const err = new Error(`HTTP 400: path '${dirNorm}' is not a directory`);
        err.status = 400;
        throw err;
      }
      if (dirNorm) {
        const prefix = `${dirNorm}/`;
        const childMap = new Map();
        for (const p of Object.keys(f)) {
          if (!p.startsWith(prefix)) continue;
          const rest = p.slice(prefix.length);
          if (!rest) continue;
          const slashIdx = rest.indexOf('/');
          if (slashIdx >= 0) {
            const dName = rest.slice(0, slashIdx);
            const dPath = `${dirNorm}/${dName}`;
            if (!childMap.has(dPath)) {
              childMap.set(dPath, {
                path: dPath,
                name: dName,
                is_dir: true,
                has_children: true,
                size_bytes: 0,
                mtime: '2026-12-11T10:00:00Z',
                zone: dPath.startsWith('artifacts') ? 'artifacts' : 'workspace',
              });
            }
          } else {
            childMap.set(p, {
              path: p,
              name: rest,
              is_dir: false,
              size_bytes: f[p].size_bytes ?? Buffer.byteLength(f[p].content || f[p].binaryBody || '', 'utf8'),
              mtime: f[p].mtime,
              zone: p.startsWith('artifacts/') ? 'artifacts' : 'workspace',
            });
          }
        }
        const entries = Array.from(childMap.values());
        return {
          workspace_id: wsId,
          scope: opts.scope || 'workspace',
          source: 'AGENT_LIVE',
          can_live: true,
          root_display_path: `/workspaces/${wsId}`,
          entries,
          total_in_dir: entries.length,
          has_more: false,
        };
      }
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
    async putWorkspaceFileContent(wsId, body) {
      apiState.files[body.path] = {
        ...(apiState.files[body.path] || {}),
        content: body.content,
        mime_type: body.path.endsWith('.svg') ? 'image/svg+xml' : 'text/plain; charset=utf-8',
        sha256: 'sha-saved-new',
        mtime: '2026-12-12T10:00:00Z',
        truncated: false,
      };
      return { path: body.path, sha256: 'sha-saved-new', message: 'saved', dispatched: true };
    }
    async deleteWorkspaceFile(wsId, delPath) {
      for (const k of Object.keys(apiState.files)) {
        if (k === delPath || k.startsWith(`${delPath}/`)) delete apiState.files[k];
      }
      return { deleted: delPath, dispatched: true };
    }
    async getWorkspaceTmpStats() {
      return { file_count: 1, dir_count: 1, total_bytes: 128 };
    }
    async cleanWorkspaceTmp() {
      for (const k of Object.keys(apiState.files)) {
        if (k === 'tmp' || k.startsWith('tmp/')) delete apiState.files[k];
      }
      return { removed_files: 1, removed_dirs: 1, freed_bytes: 128 };
    }
    async getWorkspaceGitStatus() {
      return { workspace_status: null, data_repo_status: null };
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
      '\n;globalThis.__test = { state, feState, qfpState, draftsMod, apiStateRef: api, feDetectKind, feFileIcon, isRichPreviewableKind, resolveWorkspaceFileLink, resolveTurnAttachmentTarget, resolveRelativeScopedPath, effectiveScopeSource, formatAcpExecTarget, isRestrictedWorkspaceRelPath, normalizeRelativeWorkspacePath, resolveHtmlRelativeAssetPath, inspectHtmlLocalReferences, neutralizeRelativeHtmlAssetsSync, hydrateSandboxedHtmlWorkspaceAssets, invalidateWsHtmlAssetCache, HTML_ASSET_CSS_EXTS, HTML_ASSET_SCRIPT_EXTS, HTML_ASSET_IMG_EXTS, feRenderMarkdownSafe, hydrateWorkspaceInlineImages, bindMediaImageHandlers, buildMediaPreviewHtml, applySandboxedHtmlIframe, injectSandboxedHtmlCsp, escapeInlineScriptContent, decodeBasicHtmlEntities, splitSrcsetCandidates, safeCssCommentText, fnv1a32Hex, openWorkspaceFilesView, loadWorkspaceFilesTree, loadWorkspaceFilePreview, renderWorkspaceFilesView, feLoadDirLevel, feSelectPath, feLocatePathInDataScope, feStartInlineEditor, feSaveEditedFile, feResetScopeBrowseState, feIsVirtualQuickJumpDir, teardownWorkspaceFilesView, openQuickFilePreview, closeQuickFilePreview, qfpSyncAutoRefreshTimer, loadQuickFilePreview, renderQuickFilePreview, openMdPreview, openContextDrawer, closeContextDrawer, openStatesModal, evaluateWorkspaceRetentionPath, isDefaultRetainedWorkspacePath, findRecentPurgedStateForPath, cacheWorkspaceStates, renderCwDryRun, renderPatchDryRun, getCwMdRetentionWarning, renderToolsPane, renderAcpTurnCard, openModal, closeModal, render, computeWorkspaceSyncStateSig, connectConsoleSse, scheduleConsoleDetailRefresh, refreshConsoleDetailAsync, scheduleConsoleGitStatusRefresh, clearConsoleGitStatusDelayTimer, getConsoleGitStatusDelayTimer: () => _consoleGitStatusDelayTimer, scheduleConsoleHarvestAuditRefresh, clearConsoleHarvestAuditDelayTimer, getConsoleHarvestAuditDelayTimer: () => _consoleHarvestAuditDelayTimer, scheduleFeGitStatusRefresh, clearFeGitStatusDelayTimer, getFeGitStatusDelayTimer: () => _feGitStatusDelayTimer, syncHash, applyHashRoute, formatToolOutputText, getConsoleDelayTimer: () => _consoleDetailDelayTimer };\n'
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

  async function dispatchDocChange(targetEl) {
    const ev = { target: targetEl, currentTarget: targetEl, preventDefault() {} };
    for (const fn of docListeners.get('change') || []) {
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
    dispatchDocChange,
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

  // Ordered lists with nested sub-lists, blank lines, and interrupted continuations must preserve sequential numbering.
  const nestedOlHtml = t.feRenderMarkdownSafe(
    [
      '1. **工作区上下文沉淀即时刷新**：',
      '   - 清理 `$TASKFLOW_TMP_DIR`',
      '   - 同步 3 条草案交付',
      '2. **平台机制代码加固**：',
      '   - 修复 `harvest_scope_is_compatible`',
      '3. **全量验证收敛**：',
    ].join('\n')
  );
  assert.equal((nestedOlHtml.match(/<ol\b/g) || []).length, 1, 'nested bullets must not split parent <ol>');
  assert.equal((nestedOlHtml.match(/<\/ol>/g) || []).length, 1);
  assert.equal((nestedOlHtml.match(/<ul>/g) || []).length, 2);
  assert.match(
    nestedOlHtml,
    /^<ol><li><strong>工作区上下文沉淀即时刷新<\/strong>：<ul><li>[\s\S]*<\/ul><\/li><li><strong>平台机制代码加固<\/strong>：<ul><li>[\s\S]*<\/ul><\/li><li><strong>全量验证收敛<\/strong>：<\/li><\/ol>$/
  );

  const looseOlHtml = t.feRenderMarkdownSafe(['1. 第一项', '   - 子项A', '', '2. 第二项'].join('\n'));
  assert.equal((looseOlHtml.match(/<ol\b/g) || []).length, 1, 'blank line in loose ordered list must stay in single <ol>');

  const interruptedOlHtml = t.feRenderMarkdownSafe(
    ['1. 第一项', '', '中间说明段落', '', '2. 第二项', '3. 第三项'].join('\n')
  );
  assert.match(interruptedOlHtml, /^<ol><li>第一项<\/li><\/ol>\n<p>中间说明段落<\/p>\n<ol start="2"><li>第二项<\/li><li>第三项<\/li><\/ol>$/);

  const nestedOlAndTaskHtml = t.feRenderMarkdownSafe(
    [
      '1. 父一',
      '   1. 子一',
      '   2. 子二',
      '2. 父二',
      '',
      '- [x] 主任务 <img src=x onerror=alert(1)>',
      '  - 子说明',
    ].join('\n')
  );
  assert.equal((nestedOlAndTaskHtml.match(/<ol\b/g) || []).length, 2);
  assert.match(nestedOlAndTaskHtml, /<li>父一<ol><li>子一<\/li><li>子二<\/li><\/ol><\/li><li>父二<\/li>/);
  assert.match(nestedOlAndTaskHtml, /type="checkbox" disabled checked/);
  assert.match(nestedOlAndTaskHtml, /md-task-item/);
  assert.match(nestedOlAndTaskHtml, /shrink-0/);
  assert.match(nestedOlAndTaskHtml, /min-w-0 flex-1/);
  assert.match(nestedOlAndTaskHtml, /<ul><li>子说明<\/li><\/ul>/);
  assert.doesNotMatch(nestedOlAndTaskHtml, /<img\b/i);

  // Nested fenced code blocks, indented paragraphs/blockquotes/tables inside ordered lists keep single <ol>.
  const nestedBlocksInOl = t.feRenderMarkdownSafe(
    [
      '1. 第一步：',
      '   - 执行命令：',
      '     ```bash',
      '     cargo test',
      '     ```',
      '   补充说明段落',
      '   > 附注引用',
      '   | A | B |',
      '   |---|---|',
      '   | 1 | 2 |',
      '   - 验证输出',
      '1. 第二步：',
    ].join('\n')
  );
  assert.equal((nestedBlocksInOl.match(/<ol\b/g) || []).length, 1, 'indented blocks must not split <ol>');
  assert.ok(nestedBlocksInOl.includes('<code>cargo test</code>'), 'code indent must strip item indent');
  assert.ok(nestedBlocksInOl.includes('<p>补充说明段落</p>'));
  assert.ok(nestedBlocksInOl.includes('<blockquote>附注引用</blockquote>'));
  assert.ok(nestedBlocksInOl.includes('<table>'));
  assert.ok(nestedBlocksInOl.includes('<ul><li>验证输出</li></ul>'));

  // 4-backtick outer fence, ~~~ fence, + / 1) markers, 4-col tabs, 2-space top-level, 0->3->2 de-indent.
  const multiFenceAndTab = t.feRenderMarkdownSafe(
    [
      '````markdown',
      '```taskflow-harvest',
      '{"scope":"TSK-1","goal_alignment":"PASS","summary":"demo"}',
      '```',
      '````',
      '',
      '~~~text',
      '1. literal',
      '~~~',
      '',
      '  1. 顶层缩进一',
      '   + 三空格子项',
      '  + 两空格同级子项',
      '\t+ 四列Tab三级',
      '1. 顶层二',
      '',
      '1) 括号项一',
      '2) 括号项二',
    ].join('\n')
  );
  assert.equal((multiFenceAndTab.match(/md-code-wrap/g) || []).length, 2);
  assert.ok(multiFenceAndTab.includes('```taskflow-harvest'));
  assert.ok(multiFenceAndTab.includes('1. literal'));
  assert.equal((multiFenceAndTab.match(/<ol\b/g) || []).length, 2, 'one dot <ol> and one paren <ol>');
  assert.ok(
    multiFenceAndTab.includes('<ul><li>三空格子项</li><li>两空格同级子项<ul><li>四列Tab三级</li></ul></li></ul>')
  );
  assert.ok(multiFenceAndTab.includes('<ol><li>括号项一</li><li>括号项二</li></ol>'));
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
  assert.doesNotMatch(domById.get('fe-content-scroll').innerHTML, /数据目录/);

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

  // 4. [F-01] scope=data loading banner renders '正在加载数据目录...' without legacy '中间数据'
  t.feState.scope = 'data';
  t.feState.treeLoading = true;
  t.feState.treeData = null;
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-source-banner').innerHTML, /正在加载数据目录\.\.\./);
  assert.doesNotMatch(domById.get('fe-source-banner').innerHTML, /中间数据/);

  // 5. [F-03] scope=data directory listing renders '数据目录 · 只读' badge without legacy '中间数据'
  t.feState.treeLoading = false;
  t.feState.selectedPath = '';
  t.feState.treeData = {
    workspace_id: 'WS-1',
    scope: 'data',
    source: 'AGENT_LIVE',
    can_live: true,
    entries: [{ name: 'README.md', path: 'README.md', is_dir: false, zone: 'process_data', size_bytes: 12, mtime: '2026-12-27T00:00:00Z' }],
    total_in_dir: 1,
    has_more: false,
  };
  t.feState.dirCache = {
    '': { entries: t.feState.treeData.entries, total: 1, hasMore: false, nextOffset: 1, loading: false, error: null },
  };
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-content-scroll').innerHTML, /数据目录 · 只读/);
  assert.doesNotMatch(domById.get('fe-content-scroll').innerHTML, /中间数据/);
});

test('DRF-20261228-360F66: frontend copy unifies directory terms to 工作目录 / 数据目录 / 临时目录', () => {
  for (const [rel, content] of [
    ['index.html', indexHtmlRaw],
    ['src/app.js', appCodeRaw],
    ['src/drafts.js', draftsCodeRaw],
  ]) {
    assert.doesNotMatch(content, /过程数据/, `${rel} must not contain legacy term 过程数据`);
    assert.doesNotMatch(content, /中间数据/, `${rel} must not contain legacy term 中间数据`);
    assert.doesNotMatch(
      content,
      /工作区文档目录|工作区临时目录|隔离临时目录/,
      `${rel} must not contain non-canonical directory labels`
    );
  }

  const { t, domById } = createHarness();
  t.feState.open = true;
  t.feState.wsId = 'WS-1';
  t.feState.treeLoading = true;
  t.feState.treeData = null;

  for (const [scope, expected] of [
    ['workspace', '正在加载工作目录...'],
    ['data', '正在加载数据目录...'],
    ['tmp', '正在加载临时目录...'],
  ]) {
    t.feState.scope = scope;
    t.renderWorkspaceFilesView();
    assert.match(domById.get('fe-source-banner').innerHTML, new RegExp(expected));
  }

  t.feState.scope = 'data';
  t.feState.treeLoading = false;
  t.feState.selectedPath = '';
  t.feState.treeData = {
    workspace_id: 'WS-1',
    scope: 'data',
    source: 'AGENT_LIVE',
    can_live: true,
    entries: [],
    total_in_dir: 0,
    has_more: false,
  };
  t.feState.dirCache = {
    '': { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: null },
  };
  t.renderWorkspaceFilesView();
  assert.match(domById.get('fe-source-banner').innerHTML, /数据目录只读/);
  assert.match(domById.get('fe-tree-footer').innerHTML, /数据目录只读/);
  assert.match(domById.get('fe-jump-bar').innerHTML, /数据目录根目录/);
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

test('P0/P1 File Explorer remediation: file table select does not expand non-dir, deep dir select, .taskflow virtual jump, race guard, cache invalidation & prune', async () => {
  const { t, apiState, domById, createEl, dispatchDocClick, dispatchDocEvent } = createHarness();
  apiState.files['nested/sub/leaf.txt'] = {
    content: 'leaf ok',
    mime_type: 'text/plain; charset=utf-8',
    sha256: 'sha-leaf',
    mtime: '2026-12-12T00:00:00Z',
    truncated: false,
  };
  apiState.files['tmp/temp.txt'] = {
    content: 'tmp file',
    mime_type: 'text/plain; charset=utf-8',
    sha256: 'sha-tmp',
    mtime: '2026-12-12T00:00:00Z',
    truncated: false,
  };

  // 1. P0-1: Clicking [data-fe-select] on regular file never adds file to feState.expanded and refresh does not HTTP 400
  await t.openWorkspaceFilesView('WS-1', { scope: 'workspace' });
  const selBtn = createEl('button', '');
  selBtn.setAttribute('data-fe-select', 'artifacts/report.html');
  await dispatchDocClick(selBtn);
  assert.equal(t.feState.expanded.has('artifacts/report.html'), false);
  await t.loadWorkspaceFilesTree({ preservePath: true });
  assert.equal(t.feState.contentError, null);
  assert.equal(t.feState.contentData.path, 'artifacts/report.html');

  // 2. Deep-link directory selection when parent is unloaded resolves entry as directory after parent load
  t.feState.expanded = new Set(['']);
  t.feState.dirCache = { '': t.feState.dirCache[''] };
  await t.feSelectPath('nested/sub', true);
  assert.equal(t.feState.expanded.has('nested'), true);
  assert.equal(t.feState.expanded.has('nested/sub'), true);
  assert.ok(t.feState.dirCache['nested/sub']);
  assert.equal(t.feState.dirCache['nested/sub'].entries[0].path, 'nested/sub/leaf.txt');

  // 3. .taskflow is virtual quick-jump dir and triggers single loadWorkspaceFilesTree reload when turning on showHidden
  assert.equal(t.feIsVirtualQuickJumpDir('.taskflow', 'workspace'), true);
  const origTreeFn = t.apiStateRef.getWorkspaceFileTree;
  const treeCalls = [];
  t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
    treeCalls.push(opts);
    if (opts.dir === '.taskflow') {
      const err = new Error('[ERR_NOT_FOUND] missing');
      err.code = 'ERR_NOT_FOUND';
      throw err;
    }
    return origTreeFn(wsId, opts);
  };
  t.feState.showHidden = false;
  await t.feSelectPath('.taskflow', true, false, { forceDir: true });
  assert.equal(treeCalls.filter(c => c.dir === '.taskflow').length, 1);
  assert.equal(t.feState.dirCache['.taskflow'].error, null);

  // 4. #fe-retry-dir-btn 404 on virtual quick-jump dir recovers gracefully; caret retries cached errored dir
  t.feState.dirCache['artifacts'] = { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: 'HTTP 500' };
  t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
    if (opts.dir === 'artifacts') {
      const err = new Error('[ERR_NOT_FOUND] 404');
      err.code = 'ERR_NOT_FOUND';
      throw err;
    }
    if (opts.dir === 'errored-dir') {
      return { workspace_id: wsId, scope: 'workspace', source: 'AGENT_LIVE', can_live: true, entries: [], total_in_dir: 0, has_more: false };
    }
    return origTreeFn(wsId, opts);
  };
  const retryVirtualBtn = createEl('button', 'fe-retry-dir-btn');
  retryVirtualBtn.setAttribute('data-fe-retry-dir', 'artifacts');
  await dispatchDocClick(retryVirtualBtn);
  assert.equal(t.feState.dirCache['artifacts'].error, null);

  t.feState.expanded.delete('errored-dir');
  t.feState.dirCache['errored-dir'] = { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: 'boom' };
  const caretBtn = createEl('span', '');
  caretBtn.setAttribute('data-fe-caret', 'errored-dir');
  await dispatchDocClick(caretBtn);
  assert.equal(t.feState.dirCache['errored-dir'].error, null);

  // 5. feResetScopeBrowseState bumps treeSeq/contentSeq so slow cross-scope loads are ignored
  let releaseOldPreview;
  const origContent = t.apiStateRef.getWorkspaceFileContent;
  t.apiStateRef.getWorkspaceFileContent = async (wsId, filePath, opts) => {
    if (opts.scope === 'workspace' && filePath === 'nested/sub/leaf.txt') {
      await new Promise(r => { releaseOldPreview = r; });
    }
    return origContent(wsId, filePath, opts);
  };
  const pOldScope = t.feSelectPath('nested/sub/leaf.txt', false);
  await new Promise(r => setTimeout(r, 0));
  const seqBefore = { tree: t.feState.treeSeq, content: t.feState.contentSeq };
  t.feResetScopeBrowseState('data');
  assert.ok(t.feState.treeSeq > seqBefore.tree);
  assert.ok(t.feState.contentSeq > seqBefore.content);
  assert.equal(t.feState.treeLoading, false);
  assert.equal(t.feState.contentLoading, false);
  if (releaseOldPreview) releaseOldPreview();
  await pOldScope;
  assert.equal(t.feState.contentData, null);
  t.apiStateRef.getWorkspaceFileContent = origContent;
  t.apiStateRef.getWorkspaceFileTree = origTreeFn;

  // 6. feSaveEditedFile invalidates wsInlineImgCache for edited file
  await t.openWorkspaceFilesView('WS-1', { scope: 'workspace' });
  const mdChartHtml = t.feRenderMarkdownSafe('![Chart](artifacts/chart.svg)', {
    wsId: 'WS-1',
    scope: 'workspace',
    allowRelativeLinks: true,
  });
  const imgHost = createEl('div', 'inline-cache-host');
  imgHost.innerHTML = mdChartHtml;
  apiState.blobCalls.length = 0;
  await t.hydrateWorkspaceInlineImages(imgHost);
  assert.equal(apiState.blobCalls.length, 1);
  await t.hydrateWorkspaceInlineImages(imgHost);
  assert.equal(apiState.blobCalls.length, 1); // cache hit
  await t.feSelectPath('artifacts/chart.svg', false);
  t.feStartInlineEditor();
  t.feState.editDraft = '<svg xmlns="http://www.w3.org/2000/svg"><circle r="20"/></svg>';
  await t.feSaveEditedFile({ autoDispatch: true });
  const imgHost2 = createEl('div', 'inline-cache-host-2');
  imgHost2.innerHTML = mdChartHtml;
  await t.hydrateWorkspaceInlineImages(imgHost2);
  assert.equal(apiState.blobCalls.length, 2); // invalidated and refetched

  // 7. delete & clean-tmp prune expanded/dirCache/entryMeta; openWorkspaceFilesView closes fe-file-op-modal & fe-conflict-modal
  t.feState.expanded.add('nested');
  t.feState.expanded.add('nested/sub');
  t.feState.expanded.add('tmp');
  t.feState.dirCache['tmp'] = { entries: [], total: 0, hasMore: false, nextOffset: 0 };
  t.feState.entryMeta['tmp/temp.txt'] = { path: 'tmp/temp.txt', is_dir: false };
  const cleanBtn = createEl('button', 'fe-clean-tmp-btn');
  await dispatchDocClick(cleanBtn);
  assert.equal(t.feState.expanded.has('tmp'), false);
  assert.equal(t.feState.dirCache['tmp'], undefined);
  assert.equal(t.feState.entryMeta['tmp/temp.txt'], undefined);

  const delBtn = createEl('button', '');
  delBtn.setAttribute('data-fe-delete', 'nested/sub');
  delBtn.setAttribute('data-fe-dir-flag', '1');
  await dispatchDocClick(delBtn);
  const okBtn = domById.get('confirm-modal-ok');
  await okBtn.dispatchEvent({ type: 'click', target: okBtn, currentTarget: okBtn, preventDefault() {} });
  assert.equal(t.feState.expanded.has('nested/sub'), false);
  assert.equal(t.feState.dirCache['nested/sub'], undefined);
  assert.equal(t.feState.entryMeta['nested/sub/leaf.txt'], undefined);

  t.openModal('fe-file-op-modal');
  t.openModal('fe-conflict-modal');
  await t.openWorkspaceFilesView('WS-1', { scope: 'workspace' });
  assert.equal(domById.get('fe-file-op-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('fe-conflict-modal').classList.contains('hidden'), true);
});

test('P0-2/P1/P2 HTML sandbox tokenizer, meta-refresh/srcset/entities, media minHeight, ACP tool output & quota, and three-dir ACL/UNC parity', async () => {
  const { sandbox, t, domById, createEl, timers, dispatchDocChange } = createHarness();

  // 1. P0-2 CSP injection handles BOM, HTML comment fake <head>, early <script>, <meta refresh>, <script style=>, unquoted attrs & entity decode
  const trickyHtml =
    '\uFEFF<!-- <head> --><script>var early=1;</script><html lang=en><head><meta http-equiv="Refresh" content="0;url=https://evil.test"></head>' +
    '<body background=./bg.png><script style="background:url(./x.png)">var a=1;</script>' +
    '<textarea style="background:url(./y.png)">&lt;img src=./z.png&gt;</textarea>' +
    '<img src=&#x2E;&#x2F;shot.png><img srcset="https://ok.test/a,1.png 1x, ./shot.png 2x"></body></html>';
  const cspOut = t.injectSandboxedHtmlCsp(trickyHtml);
  const cspIdx = cspOut.indexOf('<meta http-equiv="Content-Security-Policy"');
  const scriptIdx = cspOut.indexOf('<script>var early=1;</script>');
  assert.ok(cspIdx >= 0 && cspIdx < scriptIdx, 'CSP must precede earliest executable script even behind BOM/comment');

  const neutralOut = t.neutralizeRelativeHtmlAssetsSync(trickyHtml, 'docs');
  assert.doesNotMatch(neutralOut, /http-equiv="Refresh"/i);
  assert.equal(neutralOut.includes('url(./x.png)'), false);
  assert.equal(neutralOut.includes('url(./y.png)'), false);
  assert.equal(neutralOut.includes('&#x2E;&#x2F;shot.png'), false);
  assert.equal(neutralOut.includes('./bg.png'), false);
  assert.ok(neutralOut.includes('https://ok.test/a,1.png 1x'));
  assert.equal(t.decodeBasicHtmlEntities('&lt;&#65;&#x42;&#x110000;'), '<AB\uFFFD');
  assert.deepEqual(
    JSON.parse(JSON.stringify(t.splitSrcsetCandidates('https://a.test/w=100,h=200/a.png 1x, ./b.png 2x').map(c => c.url))),
    ['https://a.test/w=100,h=200/a.png', './b.png']
  );
  assert.equal(t.safeCssCommentText('foo */ bar /* baz'), 'foo * / bar / * baz');

  // Linear CSS tokenizer neutralizes @import, url(), and image-set()
  const cssLeak = '<style>@import url("./sec.css"); body { background-image: image-set("./a.png" 1x, "/root.png" 2x); }</style>';
  const neutCss = t.neutralizeRelativeHtmlAssetsSync(cssLeak, 'docs');
  assert.match(neutCss, /skipped @import \.\/sec\.css/);
  assert.equal(neutCss.includes('@import url('), false);
  assert.equal(neutCss.includes('url('), false);
  assert.equal(neutCss.includes('./a.png'), false);
  assert.equal(neutCss.includes('/root.png'), false);

  // bindMediaImageHandlers clears minHeight when returning to fitMode
  t.qfpState.open = true;
  t.qfpState.mediaFitMode = false;
  t.qfpState.mediaZoom = 200;
  domById.get('qfp-body').innerHTML = t.buildMediaPreviewHtml({
    url: 'blob:mock/svg-toggle',
    alt: 'artifacts/chart.svg',
    sizeBytes: 50,
    isSvg: true,
    prefix: 'qfp',
  });
  const svgImg = domById.get('qfp-media-img');
  svgImg.naturalWidth = 0;
  svgImg.naturalHeight = 0;
  svgImg.complete = true;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(svgImg.style.minHeight, '480px');
  t.qfpState.mediaFitMode = true;
  t.qfpState.mediaZoom = 100;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(svgImg.style.minHeight, '');
  t.qfpState.mediaFitMode = false;
  t.qfpState.mediaZoom = 200;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(svgImg.style.minHeight, '480px');
  svgImg.naturalWidth = 100;
  svgImg.naturalHeight = 80;
  t.bindMediaImageHandlers('qfp', t.qfpState);
  assert.equal(svgImg.style.minHeight, '');

  // #fe-editor-html-scripts-chk clears pending _editHtmlDebounceTimer immediately
  t.feState.open = true;
  t.feState.editing = true;
  t.feState.editPath = 'artifacts/report.html';
  const timerId = sandbox.setTimeout(() => {}, 5000);
  t.feState._editHtmlDebounceTimer = timerId;
  const chk = createEl('input', 'fe-editor-html-scripts-chk');
  chk.checked = true;
  await dispatchDocChange(chk);
  assert.equal(t.feState._editHtmlDebounceTimer, null);
  assert.equal(timers.has(timerId), false);

  // 2. formatToolOutputText CRLF/primitive/no-input-fallback & balanced collapse quota
  assert.equal(
    t.formatToolOutputText({
      rawOutput: 'a\r\nb',
      content: [{ text: 'a\nb' }],
    }),
    'a\nb'
  );
  assert.equal(t.formatToolOutputText({ rawOutput: 0 }), '0');
  assert.equal(t.formatToolOutputText({ rawOutput: false }), 'false');
  assert.equal(
    t.formatToolOutputText({ rawOutput: '', rawInput: { cmd: 'rm -f a' } }),
    ''
  );
  assert.equal(
    t.formatToolOutputText({ content: [{ text: '   ' }], rawInput: { cmd: 'true' } }),
    ''
  );

  // 3 active + 2 failed + 2 stopped + 2 completed -> remaining=1 picks 1 failed (prioritized over stopped/completed)
  t.state.liveConsole = {
    ...t.state.liveConsole,
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    _expandedExecTurns: {},
    executions: [
      { exec_id: 'R1', kind: 'command', name: 'Run1', target: '', status: 'running', turn: 5 },
      { exec_id: 'R2', kind: 'command', name: 'Run2', target: '', status: 'running', turn: 5 },
      { exec_id: 'R3', kind: 'command', name: 'Run3', target: '', status: 'awaiting_approval', turn: 5 },
      { exec_id: 'S1', kind: 'tool', name: 'Stop1', target: '', status: 'stopped', turn: 5 },
      { exec_id: 'F1', kind: 'tool', name: 'Fail1', target: '', status: 'failed', turn: 5 },
      { exec_id: 'C1', kind: 'tool', name: 'Ok1', target: '', status: 'completed', turn: 5 },
    ],
  };
  const cardRem1 = t.renderAcpTurnCard({
    turnIndex: 5,
    promptText: 'quota',
    execIds: ['R1', 'R2', 'R3', 'S1', 'F1', 'C1'],
    completed: false,
  });
  assert.equal(cardRem1.includes('data-open-exec="F1"'), true);
  assert.equal(cardRem1.includes('data-open-exec="S1"'), false);

  // 3. Three-dir ACL backend parity, UNC/%2f, docs/workspaces/, $TASKFLOW_ARTIFACTS_DIR/., double-decode & formatAcpExecTarget
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime/resources.json', 'workspace'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime/ssh/config', 'workspace'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime/ssh/id_ed25519', 'workspace'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('tmp/.taskflow-runtime/resources.json', 'workspace'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('tmp/.taskflow-runtime.staging/x', 'workspace'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('runtime/resources.json', 'tmp'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('runtime/ssh/config', 'tmp'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('runtime/secret.json', 'tmp'), true);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime_state.json', 'data'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('.taskflow/runtime/ssh/id_rsa', 'data'), false);
  assert.equal(t.isRestrictedWorkspaceRelPath('.git/config', 'data'), true);

  const wsCtx = { workDir: 'WS-1', wsId: 'WS-1', activeDataDir: '/data/ws1-repo', baseDir: '' };
  assert.equal(t.resolveWorkspaceFileLink('\\\\server\\share\\workspaces\\WS-1\\a.txt', wsCtx).rejected, true);
  assert.equal(t.resolveWorkspaceFileLink('file://evil-host/workspaces/WS-1/a.txt', wsCtx).rejected, true);
  assert.equal(t.resolveRelativeScopedPath('//evil/workspaces/WS-1/a.txt', wsCtx), null);
  assert.equal(t.resolveRelativeScopedPath('%2fetc%2fpasswd', wsCtx), null);
  assert.equal(t.resolveRelativeScopedPath('%5cetc%5cpasswd', wsCtx), null);

  const guideRel = t.resolveRelativeScopedPath('docs/workspaces/guide.md', wsCtx);
  assert.equal(guideRel.scope, 'workspace');
  assert.equal(guideRel.relPath, 'docs/workspaces/guide.md');

  const artDot = t.resolveWorkspaceFileLink('$TASKFLOW_ARTIFACTS_DIR/.', wsCtx);
  assert.equal(artDot.isDir, true);
  assert.equal(artDot.relPath, 'artifacts');
  const dataRoot = t.resolveWorkspaceFileLink('$TASKFLOW_DATA_DIR', wsCtx);
  assert.equal(dataRoot.scope, 'data');
  assert.equal(dataRoot.isDir, true);
  const dataDot = t.resolveWorkspaceFileLink('$TASKFLOW_DATA_DIR/.', wsCtx);
  assert.equal(dataDot.scope, 'data');
  assert.equal(dataDot.rejected, false);
  assert.equal(dataDot.isDir, true);

  // %2520 in attachment path decodes once cleanly to literal %20
  const attDouble = t.resolveRelativeScopedPath('chat-attachments/att-1/a%2520b.png', wsCtx);
  assert.equal(attDouble.scope, 'tmp');
  assert.equal(attDouble.relPath, 'chat-attachments/att-1/a%20b.png');
  assert.equal(t.resolveTurnAttachmentTarget('C:\\outside\\a.png'), null);
  assert.equal(t.resolveTurnAttachmentTarget('artifacts'), null);

  // formatAcpExecTarget preserves multi-token commands with flags or shell separators
  assert.equal(t.formatAcpExecTarget('ls -la /data/ws1-repo/README.md', wsCtx), 'ls -la /data/ws1-repo/README.md');
  assert.equal(t.formatAcpExecTarget('./run.sh /data/ws1-repo/README.md', wsCtx), './run.sh /data/ws1-repo/README.md');
  assert.equal(t.formatAcpExecTarget('/data/ws1-repo/README.md && rm -rf /', wsCtx), '/data/ws1-repo/README.md && rm -rf /');
});

test('scheme A: console git refresh debounce/defer, ERR_NOT_FOUND hardening, cross-scope locate, and repo hash persistence', async () => {
  const { t, domById, apiState, timers, sandbox } = createHarness();
  const origGetGit = t.apiStateRef.getWorkspaceGitStatus;
  const origGetSearch = t.apiStateRef.searchWorkspaceFiles;
  const origGetTree = t.apiStateRef.getWorkspaceFileTree;
  const origGetContent = t.apiStateRef.getWorkspaceFileContent;

  const gitCalls = [];
  t.apiStateRef.getWorkspaceGitStatus = async (wsId, opts = {}) => {
    gitCalls.push({ wsId, opts });
    return {
      layout_mode: 'MULTI_SUBDIR',
      workspace_repo: { scope: 'WORKSPACE', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, sync_state: 'IN_SYNC' },
      data_repos: [],
    };
  };
  const toastChildren = () => domById.get('toast-box')?.children || [];

  try {
    // 1. Console git refresh debounce, cancellation on cleanup, and deferral when already loading
    t.state.liveConsole.open = true;
    t.state.liveConsole.wsId = 'WS-1';
    t.state.wsGitStatusLoading['WS-1'] = false;

    t.scheduleConsoleGitStatusRefresh('WS-1', 40);
    t.scheduleConsoleGitStatusRefresh('WS-1', 40);
    const cancelId = t.getConsoleGitStatusDelayTimer();
    assert.ok(cancelId);
    assert.equal(timers.has(cancelId), true);
    t.clearConsoleGitStatusDelayTimer();
    assert.equal(timers.has(cancelId), false);
    assert.equal(t.getConsoleGitStatusDelayTimer(), null);
    assert.equal(gitCalls.length, 0, 'cancelled git status refresh must not fire');

    t.scheduleConsoleGitStatusRefresh('WS-1', 25);
    const fireId = t.getConsoleGitStatusDelayTimer();
    assert.ok(fireId && timers.has(fireId));
    timers.get(fireId).fn();
    await Promise.resolve();
    assert.equal(gitCalls.length, 1);
    assert.equal(gitCalls[0].opts.refreshRemote, false);
    assert.equal(gitCalls[0].opts.scope, 'all');

    // Busy guard defers auto-refresh instead of clobbering an in-flight manual check
    t.state.wsGitStatusLoading['WS-1'] = true;
    t.scheduleConsoleGitStatusRefresh('WS-1', 20);
    const busyId = t.getConsoleGitStatusDelayTimer();
    assert.ok(busyId && timers.has(busyId));
    timers.get(busyId).fn();
    await Promise.resolve();
    assert.equal(gitCalls.length, 1, 'must defer when wsGitStatusLoading is already true');
    const retryId = t.getConsoleGitStatusDelayTimer();
    assert.ok(retryId && timers.has(retryId));
    assert.equal(timers.get(retryId).ms, 800);
    t.state.wsGitStatusLoading['WS-1'] = false;
    timers.get(retryId).fn();
    await Promise.resolve();
    assert.equal(gitCalls.length, 2, 'deferred retry must execute once in-flight check clears');

    // refreshConsoleDetailAsync schedules git refresh on busy -> idle transition
    t.state.liveConsole.wsStatus = 'ACTIVE';
    t.state.liveConsole.turnStreaming = true;
    t.state.liveConsole.channel = 'acp';
    t.state.liveConsole.interactive = true;
    const origGetDetail = t.apiStateRef.getWorkspaceDetail;
    const origGetRuntime = t.apiStateRef.getWorkspaceRuntime;
    t.apiStateRef.getWorkspaceDetail = async () => ({
      workspace: { workspace_id: 'WS-1', status: 'IDLE', current_epoch: 1 },
      items: [],
    });
    t.apiStateRef.getWorkspaceRuntime = async () => ({
      workspace_status: 'IDLE',
      driver_mode: 'ACP_AGENT',
      active_item_id: null,
      sessions: [],
    });
    t.refreshConsoleDetailAsync('WS-1');
    await new Promise(r => setImmediate(r));
    t.state.liveConsole.turnStreaming = false;
    t.apiStateRef.getWorkspaceDetail = origGetDetail;
    t.apiStateRef.getWorkspaceRuntime = origGetRuntime;
    assert.ok(t.getConsoleGitStatusDelayTimer(), 'busy -> idle transition must arm git status refresh');
    t.clearConsoleGitStatusDelayTimer();
    t.clearConsoleHarvestAuditDelayTimer();

    // 1b. Deterministic clock-skew regression: all 4 debounce schedulers preserve exact delayMs across millisecond ticks
    const origDate = sandbox.Date;
    let fakeNow = 1000;
    sandbox.Date = { now: () => ++fakeNow };
    try {
      t.scheduleConsoleGitStatusRefresh('WS-1', 800);
      const gId = t.getConsoleGitStatusDelayTimer();
      assert.ok(gId && timers.has(gId));
      assert.equal(timers.get(gId).ms, 800);
      t.clearConsoleGitStatusDelayTimer();

      t.scheduleFeGitStatusRefresh('WS-1', 250);
      const fId = t.getFeGitStatusDelayTimer();
      assert.ok(fId && timers.has(fId));
      assert.equal(timers.get(fId).ms, 250);
      t.clearFeGitStatusDelayTimer();

      t.scheduleConsoleHarvestAuditRefresh('WS-1', 300);
      const hId = t.getConsoleHarvestAuditDelayTimer();
      assert.ok(hId && timers.has(hId));
      assert.equal(timers.get(hId).ms, 300);
      t.clearConsoleHarvestAuditDelayTimer();

      t.scheduleConsoleDetailRefresh('WS-1', 500);
      const dId = t.getConsoleDelayTimer();
      assert.ok(dId && timers.has(dId));
      assert.equal(timers.get(dId).ms, 500);
      t.state.liveConsole.open = false;
      timers.get(dId).fn();
      t.state.liveConsole.open = true;
    } finally {
      sandbox.Date = origDate;
    }

    // 2. File explorer ERR_NOT_FOUND hides stale 0 B and action buttons, shows locate button only when PDS enabled
    t.state.allWorkspaces = [
      {
        workspace_id: 'WS-1',
        name: 'Multi WS',
        status: 'ACTIVE',
        assigned_node_id: 'node-1',
        process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR', repos: [] },
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;
    t.feState.open = true;
    t.feState.wsId = 'WS-1';
    t.feState.scope = 'workspace';
    t.feState.selectedPath = 'scripts/sync-data-vendors.sh';
    t.feState.treeData = { workspace_id: 'WS-1', scope: 'workspace', source: 'AGENT_LIVE', can_live: true, entries: [] };
    t.feState.dirCache = { '': { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: null } };
    t.feState.entryMeta = {};
    t.feState.contentLoading = false;
    t.feState.contentData = null;
    t.feState.contentError = "[ERR_NOT_FOUND] resource not found: file 'scripts/sync-data-vendors.sh' not found";
    t.renderWorkspaceFilesView();
    const errHtml = domById.get('fe-content-scroll').innerHTML;
    assert.ok(errHtml.includes('当前目录未找到该文件'));
    assert.ok(!errHtml.includes('大小：<span class="badge-mono">0 B</span>'));
    assert.ok(!errHtml.includes('id="fe-open-diff-btn"'));
    assert.ok(!errHtml.includes('data-fe-rename='));
    assert.ok(!errHtml.includes('data-fe-delete='));
    assert.ok(!errHtml.includes('data-fe-download='));
    assert.ok(errHtml.includes('id="fe-locate-in-data-btn"'));

    // Without PDS enabled, locate button is hidden
    t.state.allWorkspaces[0].process_data_store.enabled = false;
    t.state.wsGitStatusById['WS-1'] = { layout_mode: 'SINGLE_ROOT', data_repo: { enabled: false } };
    t.renderWorkspaceFilesView();
    assert.ok(!domById.get('fe-content-scroll').innerHTML.includes('id="fe-locate-in-data-btn"'));
    t.state.allWorkspaces[0].process_data_store.enabled = true;

    // 3. feLocatePathInDataScope: unique suffix match, basename fallback, multi-match, and miss
    let searchMode = 'unique';
    const searchQueries = [];
    const searchInputSnapshots = [];
    const searchInp = domById.get('fe-tree-search');
    const clearBtn = domById.get('fe-search-clear-btn');
    t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => ({
      workspace_id: wsId,
      scope: opts.scope || 'data',
      source: 'AGENT_LIVE',
      can_live: true,
      data_layout_mode: 'MULTI_SUBDIR',
      entries: [],
      total_in_dir: 0,
      has_more: false,
    });
    t.apiStateRef.getWorkspaceFileContent = async (wsId, filePath) => ({
      workspace_id: wsId,
      scope: 'data',
      path: filePath,
      mime_type: 'text/plain',
      size_bytes: 24,
      is_binary: false,
      content: '#!/bin/sh\necho ok\n',
    });
    t.apiStateRef.searchWorkspaceFiles = async (_wsId, opts = {}) => {
      searchQueries.push(opts.q);
      searchInputSnapshots.push({
        q: opts.q,
        inputVal: searchInp?.value ?? null,
        clearHidden: clearBtn ? clearBtn.classList.contains('hidden') : null,
      });
      if (searchMode === 'unique') {
        return {
          entries: [{ path: 'magicplatform/scripts/sync-data-vendors.sh', name: 'sync-data-vendors.sh', is_dir: false }],
          truncated: false,
        };
      }
      if (searchMode === 'fallback') {
        if (opts.q.includes('/')) return { entries: [], truncated: false };
        return {
          entries: [{ path: 'tools/sync-data-vendors.sh', name: 'sync-data-vendors.sh', is_dir: false }],
          truncated: false,
        };
      }
      if (searchMode === 'multi') {
        return {
          entries: [
            { path: 'repo-a/sync-data-vendors.sh', name: 'sync-data-vendors.sh', is_dir: false },
            { path: 'repo-b/sync-data-vendors.sh', name: 'sync-data-vendors.sh', is_dir: false },
          ],
          truncated: false,
        };
      }
      return { entries: [], truncated: false };
    };

    const locatedUnique = await t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    assert.equal(locatedUnique, 'magicplatform/scripts/sync-data-vendors.sh');
    assert.equal(t.feState.scope, 'data');
    assert.equal(t.feState.selectedPath, 'magicplatform/scripts/sync-data-vendors.sh');
    assert.ok(t.feState.expanded.has('magicplatform/scripts'));
    assert.ok(t.feState.dirCache.magicplatform, 'unique hit must load parent dir magicplatform into tree cache');
    assert.ok(
      t.feState.dirCache['magicplatform/scripts'],
      'unique hit must load parent dir magicplatform/scripts into tree cache'
    );
    assert.equal(t.feState.search, '');
    assert.equal(t.feState.searchResults, null);
    assert.equal(searchInp.value, '', 'unique hit must clear #fe-tree-search');
    assert.equal(clearBtn.classList.contains('hidden'), true, 'unique hit must hide #fe-search-clear-btn');
    assert.deepEqual(searchInputSnapshots, [
      { q: 'scripts/sync-data-vendors.sh', inputVal: 'scripts/sync-data-vendors.sh', clearHidden: false },
    ]);

    searchMode = 'fallback';
    searchQueries.length = 0;
    searchInputSnapshots.length = 0;
    const locatedFallback = await t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    assert.deepEqual(searchQueries, ['scripts/sync-data-vendors.sh', 'sync-data-vendors.sh']);
    assert.deepEqual(searchInputSnapshots, [
      { q: 'scripts/sync-data-vendors.sh', inputVal: 'scripts/sync-data-vendors.sh', clearHidden: false },
      { q: 'sync-data-vendors.sh', inputVal: 'sync-data-vendors.sh', clearHidden: false },
    ]);
    assert.equal(locatedFallback, 'tools/sync-data-vendors.sh');
    assert.equal(t.feState.search, '');
    assert.equal(searchInp.value, '', 'fallback unique hit must clear #fe-tree-search');
    assert.equal(clearBtn.classList.contains('hidden'), true);

    searchMode = 'multi';
    const locatedMulti = await t.feLocatePathInDataScope('sync-data-vendors.sh');
    assert.equal(locatedMulti, null);
    assert.equal(t.feState.search, 'sync-data-vendors.sh');
    assert.equal(searchInp.value, 'sync-data-vendors.sh', 'multi-match must keep query in #fe-tree-search');
    assert.equal(clearBtn.classList.contains('hidden'), false, 'multi-match must show #fe-search-clear-btn');
    assert.ok(toastChildren().some(el => el.textContent.includes('找到 2 个匹配文件')));

    searchMode = 'none';
    const locatedNone = await t.feLocatePathInDataScope('missing/file.sh');
    assert.equal(locatedNone, null);
    assert.equal(t.feState.search, 'file.sh');
    assert.equal(searchInp.value, 'file.sh', 'miss after fallback must keep basename query in #fe-tree-search');
    assert.equal(clearBtn.classList.contains('hidden'), false, 'miss must show #fe-search-clear-btn');
    assert.ok(
      toastChildren().some(
        el => el.textContent.includes('未找到 missing/file.sh') && el.className.includes('bg-rose-700')
      )
    );

    // 4. syncHash / applyHashRoute round-trip repo param only in data scope
    t.state.activeTab = 'workspace-files';
    t.feState.wsId = 'WS-1';
    t.feState.scope = 'data';
    t.feState.selectedRepoId = 'magicrunner';
    t.feState.selectedPath = 'go.mod';
    t.syncHash();
    assert.equal(
      sandbox.window.location.hash,
      '#/workspaces/WS-1/files?scope=data&repo=magicrunner&path=go.mod'
    );

    t.feState.scope = 'workspace';
    t.feState.selectedRepoId = 'magicrunner';
    t.syncHash();
    assert.equal(
      sandbox.window.location.hash,
      '#/workspaces/WS-1/files?path=go.mod',
      'workspace scope must not leak repo query param'
    );

    sandbox.window.location.hash = '#/workspaces/WS-1/files?scope=data&repo=magicrunner&path=go.mod';
    await t.applyHashRoute();
    assert.equal(t.feState.scope, 'data');
    assert.equal(t.feState.selectedRepoId, 'magicrunner');
    assert.equal(t.feState.selectedPath, 'go.mod');
  } finally {
    t.clearConsoleGitStatusDelayTimer();
    t.apiStateRef.getWorkspaceGitStatus = origGetGit;
    t.apiStateRef.searchWorkspaceFiles = origGetSearch;
    t.apiStateRef.getWorkspaceFileTree = origGetTree;
    t.apiStateRef.getWorkspaceFileContent = origGetContent;
    apiState.files;
  }
});

test('RCY-1B35455B419C: feLocatePathInDataScope handles UNAVAILABLE/treeError and concurrent race guards', async () => {
  const { t, domById, createEl, dispatchDocClick } = createHarness();
  const origGetGit = t.apiStateRef.getWorkspaceGitStatus;
  const origGetTree = t.apiStateRef.getWorkspaceFileTree;
  const origGetSearch = t.apiStateRef.searchWorkspaceFiles;
  const origGetContent = t.apiStateRef.getWorkspaceFileContent;

  const searchInp = domById.get('fe-tree-search');
  const clearBtn = domById.get('fe-search-clear-btn');
  const toastChildren = () => domById.get('toast-box')?.children || [];
  const toastsSince = startIdx => toastChildren().slice(startIdx).map(el => el.textContent);
  const deferred = () => {
    let resolve;
    let reject;
    const promise = new Promise((res, rej) => {
      resolve = res;
      reject = rej;
    });
    return { promise, resolve, reject };
  };
  const liveTreeResp = (wsId, scope = 'data') => ({
    workspace_id: wsId,
    scope,
    source: 'AGENT_LIVE',
    can_live: true,
    data_layout_mode: 'MULTI_SUBDIR',
    entries: [],
    total_in_dir: 0,
    has_more: false,
  });

  t.apiStateRef.getWorkspaceGitStatus = async () => ({
    layout_mode: 'MULTI_SUBDIR',
    workspace_repo: { scope: 'WORKSPACE', enabled: true, source: 'AGENT_LIVE', is_git_repo: true, sync_state: 'IN_SYNC' },
    data_repos: [],
  });

  try {
    t.state.allWorkspaces = [
      {
        workspace_id: 'WS-1',
        name: 'Multi WS',
        status: 'ACTIVE',
        assigned_node_id: 'node-1',
        process_data_store: { enabled: true, layout_mode: 'MULTI_SUBDIR', repos: [] },
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;
    t.feState.open = true;
    t.feState.wsId = 'WS-1';
    t.feState.scope = 'workspace';

    // 1. [F-03] UNAVAILABLE response clears search and emits zero fallback search / not-found toast
    let searchCalls = 0;
    t.apiStateRef.searchWorkspaceFiles = async () => {
      searchCalls++;
      return { entries: [], truncated: false };
    };
    t.apiStateRef.getWorkspaceFileTree = async wsId => ({
      workspace_id: wsId,
      scope: 'data',
      source: 'UNAVAILABLE',
      can_live: false,
      entries: [],
      total_in_dir: 0,
      has_more: false,
      notice: '节点离线',
    });
    let t0 = toastChildren().length;
    const unavailRes = await t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    assert.equal(unavailRes, null);
    assert.equal(searchCalls, 0, 'UNAVAILABLE must not run fallback search');
    assert.equal(t.feState.search, '');
    assert.equal(t.feState.searchResults, null);
    assert.equal(searchInp.value, '');
    assert.equal(clearBtn.classList.contains('hidden'), true);
    assert.equal(toastsSince(t0).some(msg => msg.includes('未找到')), false);

    // 2. [F-03] treeError clears search and emits zero fallback search / not-found toast
    searchCalls = 0;
    t.apiStateRef.getWorkspaceFileTree = async () => {
      throw new Error('data dir cloning');
    };
    t0 = toastChildren().length;
    const errRes = await t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    assert.equal(errRes, null);
    assert.equal(searchCalls, 0, 'treeError must not run fallback search');
    assert.equal(t.feState.treeError, 'data dir cloning');
    assert.equal(t.feState.search, '');
    assert.equal(t.feState.searchResults, null);
    assert.equal(searchInp.value, '');
    assert.equal(clearBtn.classList.contains('hidden'), true);
    assert.equal(toastsSince(t0).some(msg => msg.includes('未找到')), false);

    // 3a. [F-02] Race: switching sub-repo via [data-fe-select-repo] while tree fetch is in flight
    let firstTree = deferred();
    let treeCallCount = 0;
    t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => {
      treeCallCount++;
      if (treeCallCount === 1) return firstTree.promise;
      return liveTreeResp(wsId, opts.scope || 'data');
    };
    t.apiStateRef.searchWorkspaceFiles = async () => ({
      entries: [{ path: 'magicplatform/scripts/sync-data-vendors.sh', name: 'sync-data-vendors.sh', is_dir: false }],
      truncated: false,
    });
    t0 = toastChildren().length;
    const repoRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    const repoBtn = createEl('button', '');
    repoBtn.setAttribute('data-fe-select-repo', 'magicrunner');
    await dispatchDocClick(repoBtn);
    firstTree.resolve(liveTreeResp('WS-1', 'data'));
    assert.equal(await repoRacePromise, null);
    assert.equal(t.feState.selectedRepoId, 'magicrunner');
    assert.equal(toastsSince(t0).some(msg => msg.includes('数据目录')), false);

    // 3b. [F-02] Race: user types into #fe-tree-search while tree fetch is in flight
    firstTree = deferred();
    treeCallCount = 0;
    t0 = toastChildren().length;
    const typeRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    searchInp.value = 'manual-q';
    await searchInp.dispatchEvent({ type: 'input', target: searchInp });
    firstTree.resolve(liveTreeResp('WS-1', 'data'));
    assert.equal(await typeRacePromise, null);
    assert.equal(t.feState.search, 'manual-q');
    assert.equal(searchInp.value, 'manual-q');
    clearTimeout(t.feState.searchTimer);
    t.feState.searchTimer = null;
    assert.equal(toastsSince(t0).some(msg => msg.includes('数据目录')), false);

    // 3c. [F-02] Race: user clicks #fe-search-clear-btn while tree fetch is in flight
    firstTree = deferred();
    treeCallCount = 0;
    t0 = toastChildren().length;
    const clearRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    await dispatchDocClick(clearBtn);
    firstTree.resolve(liveTreeResp('WS-1', 'data'));
    assert.equal(await clearRacePromise, null);
    assert.equal(t.feState.search, '');
    assert.equal(searchInp.value, '');
    assert.equal(toastsSince(t0).some(msg => msg.includes('数据目录')), false);

    // 3d. [F-02] Race: scope reset (workspace -> data) while tree fetch is in flight
    firstTree = deferred();
    treeCallCount = 0;
    t0 = toastChildren().length;
    const resetRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    t.feResetScopeBrowseState('workspace');
    t.feResetScopeBrowseState('data');
    firstTree.resolve(liveTreeResp('WS-1', 'data'));
    assert.equal(await resetRacePromise, null);
    assert.equal(toastsSince(t0).some(msg => msg.includes('数据目录')), false);

    // 3e. [F-02] Race: teardownWorkspaceFilesView and reopen same ws/data while tree fetch is in flight
    firstTree = deferred();
    treeCallCount = 0;
    t0 = toastChildren().length;
    const teardownRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    t.teardownWorkspaceFilesView();
    t.feState.open = true;
    t.feState.wsId = 'WS-1';
    t.feState.scope = 'data';
    firstTree.resolve(liveTreeResp('WS-1', 'data'));
    assert.equal(await teardownRacePromise, null);
    assert.equal(toastsSince(t0).some(msg => msg.includes('数据目录')), false);

    // 3f. [F-02] Race: user selects another file while unique-hit feSelectPath content load is in flight
    const chosenPath = 'magicplatform/scripts/sync-data-vendors.sh';
    const chosenContent = deferred();
    t.apiStateRef.getWorkspaceFileTree = async (wsId, opts = {}) => liveTreeResp(wsId, opts.scope || 'data');
    t.apiStateRef.getWorkspaceFileContent = async (wsId, filePath) => {
      if (filePath === chosenPath) return chosenContent.promise;
      return {
        workspace_id: wsId,
        scope: 'data',
        path: filePath,
        mime_type: 'text/plain',
        size_bytes: 5,
        is_binary: false,
        content: 'other',
      };
    };
    t0 = toastChildren().length;
    const selectRacePromise = t.feLocatePathInDataScope('scripts/sync-data-vendors.sh');
    for (let i = 0; i < 10 && t.feState.selectedPath !== chosenPath; i++) {
      await new Promise(r => setImmediate(r));
    }
    assert.equal(t.feState.selectedPath, chosenPath);
    await t.feSelectPath('other/file.txt', true, true);
    chosenContent.resolve({
      workspace_id: 'WS-1',
      scope: 'data',
      path: chosenPath,
      mime_type: 'text/plain',
      size_bytes: 10,
      is_binary: false,
      content: 'stale body',
    });
    assert.equal(await selectRacePromise, null);
    assert.equal(t.feState.selectedPath, 'other/file.txt');
    assert.equal(toastsSince(t0).some(msg => msg.includes('已在数据目录定位')), false);
  } finally {
    clearTimeout(t.feState.searchTimer);
    t.feState.searchTimer = null;
    t.apiStateRef.getWorkspaceGitStatus = origGetGit;
    t.apiStateRef.getWorkspaceFileTree = origGetTree;
    t.apiStateRef.searchWorkspaceFiles = origGetSearch;
    t.apiStateRef.getWorkspaceFileContent = origGetContent;
  }
});

test('retention evaluator parity, purged-path ERR_NOT_FOUND attribution, context drawer read-only chips, and states modal', async () => {
  const { t, domById, dispatchDocClick } = createHarness();
  const origGetStates = t.apiStateRef.getWorkspaceStates;
  const origGetCtx = t.apiStateRef.getWorkspaceContext;
  const origGetContent = t.apiStateRef.getWorkspaceFileContent;

  try {
    // 1. Retention evaluator matches Rust WorkspaceSanitizer precedence and globset defaults.
    assert.equal(t.isDefaultRetainedWorkspacePath('docs/plan.txt'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('artifacts/out.bin'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('drafts/DRF-1/DRAFT.md'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('subsessions/SUB-1/BRIEF.md'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('README.md'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('nested/file.MD'), true);
    assert.equal(t.isDefaultRetainedWorkspacePath('.md'), false);
    assert.equal(t.isDefaultRetainedWorkspacePath('dir/.md'), false);
    assert.equal(t.isDefaultRetainedWorkspacePath('scripts/sync-data-vendors.sh'), false);

    assert.equal(
      t.evaluateWorkspaceRetentionPath('docs/plan.txt', { mode: 'CONTEXT_ONLY' }).retained,
      true
    );
    assert.equal(
      t.evaluateWorkspaceRetentionPath('scripts/sync-data-vendors.sh', { mode: 'CONTEXT_ONLY' })
        .reasonCode,
      'CONTEXT_ONLY'
    );
    const goalPolicy = {
      mode: 'GOAL_DECLARED_FILES',
      allow_globs: ['scripts/*.sh', 'docs/**'],
      deny_globs: ['**/*.tmp'],
    };
    // globset default literal_separator=false: scripts/*.sh matches nested scripts/a/b.sh.
    assert.equal(
      t.evaluateWorkspaceRetentionPath('scripts/a/b.sh', goalPolicy).reasonCode,
      'ALLOW_GLOB'
    );
    assert.equal(
      t.evaluateWorkspaceRetentionPath('docs/scratch.tmp', goalPolicy).reasonCode,
      'DENY_GLOB'
    );
    assert.equal(
      t.evaluateWorkspaceRetentionPath('other/file.sh', goalPolicy).reasonCode,
      'NOT_IN_ALLOW_GLOBS'
    );
    assert.equal(
      t.evaluateWorkspaceRetentionPath('other/file.sh', {
        mode: 'GOAL_DECLARED_FILES',
        allow_globs: ['docs/**', 'artifacts/**', 'drafts/**', '*.md'],
        deny_globs: ['**/*.tmp'],
      }).retained,
      false
    );

    // 2. ERR_NOT_FOUND policy-inferred -> confirmed after states hydrate, and stale-request safe.
    const defaultPolicy = {
      mode: 'GOAL_DECLARED_FILES',
      allow_globs: ['docs/**', 'artifacts/**', 'drafts/**', '*.md'],
      deny_globs: ['**/*.tmp'],
    };
    t.state.allWorkspaces = [
      {
        workspace_id: 'WS-RET',
        name: 'Retention WS',
        status: 'IDLE',
        head_commit_sha: 'sha-10',
        retention_policy: defaultPolicy,
        process_data_store: { enabled: false },
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;
    t.feState.open = true;
    t.feState.wsId = 'WS-RET';
    t.feState.scope = 'workspace';
    t.feState.selectedPath = 'scripts/sync-data-vendors.sh';
    t.feState.treeData = { workspace_id: 'WS-RET', scope: 'workspace', source: 'AGENT_LIVE', can_live: true, entries: [] };
    t.feState.dirCache = { '': { entries: [], total: 0, hasMore: false, nextOffset: 0, loading: false, error: null } };
    t.feState.entryMeta = {};
    t.feState.contentLoading = false;
    t.feState.contentData = null;
    t.feState.contentError = "[ERR_NOT_FOUND] resource not found: file 'scripts/sync-data-vendors.sh' not found";
    t.renderWorkspaceFilesView();
    const inferredHtml = domById.get('fe-content-scroll').innerHTML;
    assert.ok(inferredHtml.includes('可能已被工作区保留策略自动清理'));
    assert.ok(inferredHtml.includes('id="fe-notfound-settings-btn"'));
    assert.ok(inferredHtml.includes('docs/**, artifacts/**, drafts/**, *.md'));

    // Clicking #fe-notfound-settings-btn opens patch-workspace-modal for the current workspace.
    const patchModal = domById.get('patch-workspace-modal');
    patchModal.classList.add('hidden');
    await dispatchDocClick({ id: 'fe-notfound-settings-btn', closest: () => null });
    assert.equal(t.state.patchWsId, 'WS-RET');
    assert.equal(patchModal.classList.contains('hidden'), false);

    // Upgrade from policy-inferred to confirmed after states hydrate.
    let statesResolve;
    t.apiStateRef.getWorkspaceStates = () =>
      new Promise(resolve => {
        statesResolve = resolve;
      });
    t.apiStateRef.getWorkspaceFileContent = async () => {
      const err = new Error("[ERR_NOT_FOUND] resource not found: file 'scripts/sync-data-vendors.sh' not found");
      err.code = 'ERR_NOT_FOUND';
      throw err;
    };
    await t.loadWorkspaceFilePreview('scripts/sync-data-vendors.sh');
    statesResolve([
      {
        epoch: 1,
        context_revision: 10,
        commit_reason: 'IDLE_SUSPEND',
        purged_ephemeral_count: 1,
        purged_ephemeral_paths: ['scripts/sync-data-vendors.sh'],
        git_branch: 'ws/WS-RET/epoch-1',
        git_commit_sha: 'sha-10',
        context_digest_sha256: 'digest-10',
        active_item_cursor: {},
        committed_at: '2026-12-21T03:55:23Z',
      },
    ]);
    for (let i = 0; i < 6; i++) await new Promise(r => setImmediate(r));
    const confirmedHtml = domById.get('fe-content-scroll').innerHTML;
    assert.ok(confirmedHtml.includes('已确认被检查点自动清理'));
    assert.ok(confirmedHtml.includes('Epoch 1 · Rev 10'));
    assert.ok(confirmedHtml.includes('id="fe-notfound-settings-btn"'));

    // Retained missing path without purged hit must NOT show purge warning.
    t.feState.selectedPath = 'artifacts/never-created.md';
    t.renderWorkspaceFilesView();
    const retainedHtml = domById.get('fe-content-scroll').innerHTML;
    assert.ok(!retainedHtml.includes('已确认被检查点自动清理'));
    assert.ok(!retainedHtml.includes('可能已被工作区保留策略自动清理'));
    assert.ok(!retainedHtml.includes('id="fe-notfound-settings-btn"'));

    // Stale-request guard: switching file before getWorkspaceStates resolves must not overwrite new preview.
    t.state.allWorkspaces[0].head_commit_sha = 'sha-11';
    let staleStatesResolve;
    t.apiStateRef.getWorkspaceStates = () =>
      new Promise(resolve => {
        staleStatesResolve = resolve;
      });
    t.feState.selectedPath = 'scripts/old.sh';
    await t.loadWorkspaceFilePreview('scripts/old.sh');
    t.feState.selectedPath = 'artifacts/new.md';
    t.apiStateRef.getWorkspaceFileContent = async () => ({
      workspace_id: 'WS-RET',
      scope: 'workspace',
      path: 'artifacts/new.md',
      mime_type: 'text/markdown',
      size_bytes: 5,
      is_binary: false,
      content: 'hello',
    });
    await t.loadWorkspaceFilePreview('artifacts/new.md');
    staleStatesResolve([
      { epoch: 1, context_revision: 11, purged_ephemeral_paths: ['scripts/old.sh'] },
    ]);
    for (let i = 0; i < 6; i++) await new Promise(r => setImmediate(r));
    assert.equal(t.feState.selectedPath, 'artifacts/new.md');
    assert.equal(t.feState.contentError, null);
    assert.equal(t.feState.contentData?.content, 'hello');

    // 3. Context drawer (read-only + XSS escaping + overflow) and states modal chips.
    const xssPaths = [
      'scripts/<img src=x onerror=alert(1)>.sh',
      ...Array.from({ length: 14 }, (_, i) => `tmp_x/p_${i}.txt`),
    ];
    t.apiStateRef.getWorkspaceContext = async () => ({
      workspace_id: 'WS-RET',
      commit_sha: 'sha-11',
      context_revision: 11,
      context_json: null,
      outcomes: {},
      files: [],
      last_purged_ephemeral_count: xssPaths.length,
      last_purged_ephemeral_paths: xssPaths,
    });
    t.apiStateRef.getWorkspaceStates = async () => [
      {
        epoch: 1,
        context_revision: 11,
        commit_reason: 'IDLE_SUSPEND',
        purged_ephemeral_count: xssPaths.length,
        purged_ephemeral_paths: xssPaths,
        git_branch: 'ws/WS-RET/epoch-1',
        git_commit_sha: 'sha-11',
        context_digest_sha256: 'digest-11',
        active_item_cursor: {},
        committed_at: '2026-12-21T04:00:00Z',
      },
    ];
    await t.openContextDrawer('WS-RET');
    const drawerHtml = domById.get('ctx-drawer-body').innerHTML;
    assert.ok(drawerHtml.includes('最近检查点已清理路径'));
    assert.ok(drawerHtml.includes('&lt;img src=x onerror=alert(1)&gt;.sh'));
    assert.ok(!drawerHtml.includes('<img src=x'));
    assert.ok(drawerHtml.includes('+3'));
    const retStart = drawerHtml.indexOf('保留策略与清理概况');
    const retEnd = drawerHtml.indexOf('三目录架构分配详情');
    const retSection = drawerHtml.slice(retStart, retEnd);
    assert.ok(!retSection.includes('id="fe-notfound-settings-btn"'));
    assert.ok(!retSection.includes('<input'));
    assert.ok(!retSection.includes('<select'));

    await t.openStatesModal('WS-RET');
    const statesHtml = domById.get('states-list').innerHTML;
    assert.ok(statesHtml.includes('已清理路径（15）'));
    assert.ok(statesHtml.includes('&lt;img src=x onerror=alert(1)&gt;.sh'));
    assert.ok(!statesHtml.includes('<img src=x'));
    assert.ok(statesHtml.includes('+3'));

    // 4. renderPatchDryRun parity & Context Drawer fallback count/paths parity when states list is empty.
    const pmModeEl = domById.get('pm-ret-mode');
    const pmAllowEl = domById.get('pm-allow');
    const pmDenyEl = domById.get('pm-deny');
    const pmTestEl = domById.get('pm-test-path');
    const pmTbody = domById.get('pm-dryrun-tbody');
    pmModeEl.value = 'CONTEXT_ONLY';
    pmAllowEl.value = '';
    pmDenyEl.value = '';
    pmTestEl.value = 'scripts/sync-data-vendors.sh';
    t.renderPatchDryRun();
    let pmHtml = pmTbody.innerHTML;
    assert.ok(pmHtml.includes('docs/design.md'));
    assert.ok(pmHtml.includes('scripts/sync-data-vendors.sh'));
    const scriptRowCtx = pmHtml.slice(
      pmHtml.indexOf('scripts/sync-data-vendors.sh'),
      pmHtml.indexOf('</tr>', pmHtml.indexOf('scripts/sync-data-vendors.sh'))
    );
    const docsRowCtx = pmHtml.slice(
      pmHtml.indexOf('docs/design.md'),
      pmHtml.indexOf('</tr>', pmHtml.indexOf('docs/design.md'))
    );
    assert.ok(docsRowCtx.includes('保留'));
    assert.ok(scriptRowCtx.includes('清除'));
    pmModeEl.value = 'GOAL_DECLARED_FILES';
    pmAllowEl.value = 'scripts/**';
    t.renderPatchDryRun();
    pmHtml = pmTbody.innerHTML;
    const scriptRowAllow = pmHtml.slice(
      pmHtml.indexOf('scripts/sync-data-vendors.sh'),
      pmHtml.indexOf('</tr>', pmHtml.indexOf('scripts/sync-data-vendors.sh'))
    );
    assert.ok(scriptRowAllow.includes('保留'));

    // Check README.md default retained in CONTEXT_ONLY mode.
    pmModeEl.value = 'CONTEXT_ONLY';
    pmAllowEl.value = '';
    pmTestEl.value = 'README.md';
    t.renderPatchDryRun();
    const readmeRow = pmTbody.innerHTML.slice(
      pmTbody.innerHTML.indexOf('README.md'),
      pmTbody.innerHTML.indexOf('</tr>', pmTbody.innerHTML.indexOf('README.md'))
    );
    assert.ok(readmeRow.includes('保留'));

    // Context drawer fallback when getWorkspaceStates returns [].
    t.apiStateRef.getWorkspaceStates = async () => [];
    t.apiStateRef.getWorkspaceContext = async () => ({
      workspace_id: 'WS-RET',
      commit_sha: 'sha-12',
      context_revision: 12,
      context_json: null,
      outcomes: {},
      files: [],
      last_purged_ephemeral_count: 2,
      last_purged_ephemeral_paths: ['scripts/a.sh', 'scripts/b.sh'],
    });
    await t.openContextDrawer('WS-RET');
    const fbHtml = domById.get('ctx-drawer-body').innerHTML;
    assert.ok(fbHtml.includes('2 个'));
    assert.ok(fbHtml.includes('scripts/a.sh'));
    assert.ok(fbHtml.includes('scripts/b.sh'));
    const fbRetSection = fbHtml.slice(
      fbHtml.indexOf('保留策略与清理概况'),
      fbHtml.indexOf('三目录架构分配详情')
    );
    assert.ok(!fbRetSection.includes('<input'));
    assert.ok(!fbRetSection.includes('<select'));
    assert.ok(!fbRetSection.includes('id="fe-notfound-settings-btn"'));

    // 5. getCwMdRetentionWarning aligns with evaluateWorkspaceRetentionPath (no false alarm on default-retained docs/*.md).
    const cwModeEl = domById.get('cw-ret-mode');
    const cwAllowEl = domById.get('cw-allow-globs');
    const cwDenyEl = domById.get('cw-deny-globs');
    const prevGitSource = t.state.cwGitSource;
    const prevSeedFiles = t.state.cwSeedFiles;
    try {
      t.state.cwGitSource = 'BUILTIN_MANAGED';
      t.state.cwSeedFiles = [{ targetPath: 'docs/plan.md' }, { targetPath: 'README.md' }];
      cwModeEl.value = 'CONTEXT_ONLY';
      cwAllowEl.value = '';
      cwDenyEl.value = '';
      assert.equal(t.getCwMdRetentionWarning(), '');

      cwModeEl.value = 'GOAL_DECLARED_FILES';
      cwAllowEl.value = 'out/**';
      cwDenyEl.value = '';
      t.state.cwSeedFiles = [{ targetPath: 'docs/plan.md' }, { targetPath: 'notes.md' }];
      assert.equal(t.getCwMdRetentionWarning(), '');

      cwDenyEl.value = '**/*.md';
      t.state.cwSeedFiles = [{ targetPath: 'docs/plan.md' }];
      const denyWarn = t.getCwMdRetentionWarning();
      assert.ok(denyWarn.includes('docs/plan.md'));
      assert.ok(denyWarn.includes('将在首次检查点净化时被清除'));

      cwModeEl.value = 'CONTEXT_ONLY';
      cwDenyEl.value = '';
      t.state.cwSeedFiles = [{ targetPath: 'scripts/helper.txt' }];
      assert.ok(t.getCwMdRetentionWarning().includes('scripts/helper.txt'));

      cwModeEl.value = 'GOAL_DECLARED_FILES';
      cwAllowEl.value = 'out/**';
      assert.ok(t.getCwMdRetentionWarning().includes('scripts/helper.txt'));
    } finally {
      t.state.cwGitSource = prevGitSource;
      t.state.cwSeedFiles = prevSeedFiles;
    }
  } finally {
    t.apiStateRef.getWorkspaceStates = origGetStates;
    t.apiStateRef.getWorkspaceContext = origGetCtx;
    t.apiStateRef.getWorkspaceFileContent = origGetContent;
  }
});

test('workspace top-bar sync-state refresh accuracy: sig, idle commit, SSE state_committed, explorer, manual refresh', async () => {
  const eventSources = [];
  class MockEventSource {
    constructor(url) {
      this.url = url;
      this.listeners = new Map();
      this.closed = false;
      eventSources.push(this);
    }
    addEventListener(type, fn) {
      const list = this.listeners.get(type) || [];
      list.push(fn);
      this.listeners.set(type, list);
    }
    emit(type, payload) {
      const list = this.listeners.get(type) || [];
      for (const fn of list) fn({ data: JSON.stringify(payload) });
    }
    close() {
      this.closed = true;
    }
  }
  const { t, domById, timers, sandbox } = createHarness();
  const origEventSource = sandbox.EventSource;
  sandbox.EventSource = MockEventSource;
  const flushScheduledTimers = async () => {
    for (let round = 0; round < 5; round++) {
      const entries = Array.from(timers.entries());
      if (!entries.length) break;
      timers.clear();
      for (const [, entry] of entries) entry.fn();
      await new Promise(r => setImmediate(r));
    }
  };
  const gitCalls = [];
  const auditCalls = [];
  const resCalls = [];
  const detailCalls = [];
  const origGetGit = t.apiStateRef.getWorkspaceGitStatus;
  const origGetAudit = t.apiStateRef.getWorkspaceHarvestAudit;
  const origGetRes = t.apiStateRef.getWorkspaceResources;
  const origGetDetail = t.apiStateRef.getWorkspaceDetail;
  const origGetRuntime = t.apiStateRef.getWorkspaceRuntime;
  const origGetOverview = t.apiStateRef.getOverview;
  const origGetNodes = t.apiStateRef.getNodes;
  const origGetWorkspaces = t.apiStateRef.getWorkspaces;
  const origIssueTicket = t.apiStateRef.issueStreamTicket;
  const origBuildStreamUrl = t.apiStateRef.buildStreamUrl;

  t.apiStateRef.issueStreamTicket = async wsId => ({ ticket: `tkt-${wsId}` });
  t.apiStateRef.buildStreamUrl = (wsId, ticket, lastSeq) => `/stream/${wsId}?ticket=${ticket}&seq=${lastSeq}`;
  t.apiStateRef.getWorkspaceGitStatus = async (wsId, opts = {}) => {
    gitCalls.push({ wsId, opts });
    return {
      workspace_id: wsId,
      node_id: 'node-1',
      layout_mode: 'SINGLE_ROOT',
      workspace_repo: {
        scope: 'WORKSPACE',
        enabled: true,
        is_git_repo: true,
        source: 'AGENT_LIVE',
        branch: 'ws/WS-SYNC/epoch-1',
        head_sha: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
        dirty_count: 0,
        conflicted_count: 0,
        sync_state: 'IN_SYNC',
      },
      data_repo: {
        scope: 'DATA',
        enabled: true,
        is_git_repo: true,
        source: 'AGENT_LIVE',
        branch: 'master',
        head_sha: '2222222222222222222222222222222222222222',
        dirty_count: 0,
        conflicted_count: 0,
        sync_state: 'IN_SYNC',
      },
      data_repos: [],
    };
  };
  t.apiStateRef.getWorkspaceHarvestAudit = async (wsId, opts = {}) => {
    auditCalls.push({ wsId, opts });
    return {
      workspace_id: wsId,
      level: 'HEALTHY',
      pending_dispatched_drafts: 0,
      awaiting_review_drafts: 0,
      checks: [],
    };
  };
  t.apiStateRef.getWorkspaceResources = async wsId => {
    resCalls.push(wsId);
    return {
      resource_bundle_digest: 'sha256:new',
      node_synced_resource_digest: 'sha256:new',
      servers: [],
      endpoints: [],
      kv_configs: [],
      credentials: [],
      env_vars: [],
    };
  };
  t.apiStateRef.getWorkspaceDetail = async wsId => {
    detailCalls.push(wsId);
    return { workspace: t.state.allWorkspaces[0], items: [], tasks: [] };
  };
  t.apiStateRef.getWorkspaceRuntime = async () => ({
    workspace_status: 'IDLE',
    driver_mode: 'ACP_AGENT',
    active_item_id: null,
    sessions: [],
  });
  t.apiStateRef.getOverview = async () => ({});
  t.apiStateRef.getNodes = async () => [];
  t.apiStateRef.getWorkspaces = async () => t.state.allWorkspaces;

  try {
    // 1. computeWorkspaceSyncStateSig tracks commit/data/node/resource changes and ignores last_harvest_audited_at
    const baseWs = {
      workspace_id: 'WS-SYNC',
      name: 'Sync Test',
      status: 'IDLE',
      assigned_node_id: 'node-1',
      current_epoch: 1,
      context_revision: 5,
      head_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      node_synced_commit_sha: 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa',
      data_repo_branch: 'master',
      data_repo_head_sha: '1111111111111111111111111111111111111111',
      data_repo_dirty_count: 2,
      data_repos_state: [
        { repo_id: 'b', branch: 'main', head_sha: '2222', dirty_count: 1, archive_warning: null },
        { repo_id: 'a', branch: 'master', head_sha: '1111', dirty_count: 0, archive_warning: null },
      ],
      resource_bundle_digest: 'dig-1',
      node_synced_resource_digest: 'dig-1',
      last_harvest_audited_at: '2026-12-22T01:00:00Z',
    };
    const baseSig = t.computeWorkspaceSyncStateSig(baseWs);
    assert.equal(
      t.computeWorkspaceSyncStateSig({ ...baseWs, last_harvest_audited_at: '2026-12-22T02:00:00Z' }),
      baseSig,
      'last_harvest_audited_at must not affect sync sig (avoids 4s refresh loop)'
    );
    assert.notEqual(t.computeWorkspaceSyncStateSig({ ...baseWs, head_commit_sha: 'bbbb' }), baseSig);
    assert.notEqual(t.computeWorkspaceSyncStateSig({ ...baseWs, node_synced_commit_sha: 'bbbb' }), baseSig);
    assert.notEqual(t.computeWorkspaceSyncStateSig({ ...baseWs, data_repo_head_sha: '3333' }), baseSig);
    assert.notEqual(t.computeWorkspaceSyncStateSig({ ...baseWs, data_repo_dirty_count: 0 }), baseSig);
    assert.notEqual(
      t.computeWorkspaceSyncStateSig({
        ...baseWs,
        data_repos_state: [
          { repo_id: 'a', branch: 'master', head_sha: '1111', dirty_count: 0, archive_warning: null },
          { repo_id: 'b', branch: 'main', head_sha: '2222', dirty_count: 0, archive_warning: null },
        ],
      }),
      baseSig
    );
    assert.notEqual(t.computeWorkspaceSyncStateSig({ ...baseWs, resource_bundle_digest: 'dig-2' }), baseSig);

    // 2. Console ALREADY IDLE (prevBusy === false): render() with new commit refreshes git pill & harvest audit pill
    t.state.allWorkspaces = [{ ...baseWs }];
    t.state.workspaces = t.state.allWorkspaces;
    t.state.activeTab = 'workspace-console';
    t.state.liveConsole.open = true;
    t.state.liveConsole._opening = false;
    t.state.liveConsole.wsId = 'WS-SYNC';
    t.state.liveConsole.epoch = 1;
    t.state.liveConsole.wsStatus = 'IDLE';
    t.state.liveConsole.interactive = true;
    t.state.liveConsole.turnStreaming = false;
    t.state.liveConsole.detail = { workspace: { ...baseWs }, items: [] };
    t.state.liveConsole._lastGitSyncSig = baseSig;
    t.state.liveConsole._lastSyncedWsSig = 'initial';
    t.state.liveConsole._lastDetailFetchedAt = Date.now();
    t.state.wsGitStatusById['WS-SYNC'] = {
      workspace_id: 'WS-SYNC',
      layout_mode: 'SINGLE_ROOT',
      workspace_repo: { scope: 'WORKSPACE', enabled: true, is_git_repo: true, source: 'AGENT_LIVE', dirty_count: 2, sync_state: 'AHEAD', ahead_count: 1 },
      data_repo: { scope: 'DATA', enabled: true, is_git_repo: true, source: 'AGENT_LIVE', dirty_count: 0, sync_state: 'IN_SYNC' },
      data_repos: [],
    };
    t.state.wsHarvestAuditById['WS-SYNC'] = { workspace_id: 'WS-SYNC', level: 'DRIFT', pending_dispatched_drafts: 0, awaiting_review_drafts: 0 };

    t.state.allWorkspaces = [
      {
        ...baseWs,
        context_revision: 6,
        head_commit_sha: 'bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb',
        data_repo_head_sha: '2222222222222222222222222222222222222222',
        data_repo_dirty_count: 0,
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;
    t.render();
    await flushScheduledTimers();
    assert.ok(gitCalls.length >= 1, 'idle console render must refresh git status when sync sig advances');
    assert.ok(
      auditCalls.some(c => c.opts?.refresh === true),
      'idle console render must refresh harvest audit with refresh=true'
    );
    assert.equal(domById.get('wc-git-pill').classList.contains('hidden'), true, 'clean git status must hide alert pill');
    assert.ok(domById.get('wc-harvest-audit-pill').innerHTML.includes('已对齐'));

    // 3. SSE state_changed with state_committed=true refreshes without clobbering active running turn
    gitCalls.length = 0;
    auditCalls.length = 0;
    detailCalls.length = 0;
    t.state.liveConsole.wsStatus = 'ACTIVE';
    t.state.liveConsole.turnStreaming = true;
    t.state.liveConsole.activeItemId = 'ITM-LIVE';
    t.state.liveConsole._localTurnEndedAt = null;
    t.state.liveConsole.pendingInteraction = { interaction_id: 'INT-1' };
    await t.connectConsoleSse();
    const es = eventSources.at(-1);
    assert.ok(es, 'expected MockEventSource instance');
    es.emit('state_changed', {
      workspace_id: 'WS-SYNC',
      epoch: 1,
      workspace_status: 'IDLE',
      active_item_id: null,
      context_revision: 7,
      head_commit_sha: 'cccccccccccccccccccccccccccccccccccccccc',
      state_committed: true,
    });
    assert.equal(t.state.liveConsole.wsStatus, 'ACTIVE', 'state_committed must not clobber live wsStatus');
    assert.equal(t.state.liveConsole.turnStreaming, true, 'state_committed must not clobber turnStreaming');
    assert.equal(t.state.liveConsole.activeItemId, 'ITM-LIVE', 'state_committed must not clear activeItemId');
    assert.equal(t.state.liveConsole._localTurnEndedAt, null, 'state_committed must not stamp _localTurnEndedAt');
    assert.ok(t.state.liveConsole.pendingInteraction, 'state_committed must not clear pendingInteraction');
    assert.equal(domById.get('wc-ws-meta').textContent, 'rev 7 · cccccccc');
    await flushScheduledTimers();
    assert.ok(detailCalls.length >= 1, 'state_committed must refresh console detail');
    assert.ok(gitCalls.length >= 1, 'state_committed must refresh git status');
    assert.ok(auditCalls.some(c => c.opts?.refresh === true), 'state_committed must refresh harvest audit');

    // 3b. SSE state_changed with active_review_cycle status=CANCELLED_BY_USER refreshes git & harvest audit
    gitCalls.length = 0;
    auditCalls.length = 0;
    es.emit('state_changed', {
      workspace_id: 'WS-SYNC',
      epoch: 1,
      workspace_status: 'IDLE',
      active_item_id: null,
      active_review_cycle: { cycle_id: 'CYC-1', status: 'CANCELLED_BY_USER' },
    });
    await flushScheduledTimers();
    assert.ok(gitCalls.length >= 1, 'CANCELLED_BY_USER review cycle must refresh git status');
    assert.ok(
      auditCalls.some(c => c.opts?.refresh === true),
      'CANCELLED_BY_USER review cycle must refresh harvest audit with refresh=true'
    );

    // 4. File Explorer auto-refreshes git status when sync sig advances and cancels timer on teardown
    gitCalls.length = 0;
    t.state.liveConsole.open = false;
    t.feState.open = true;
    t.feState.wsId = 'WS-SYNC';
    t.feState._lastSyncStateSig = t.computeWorkspaceSyncStateSig(t.state.allWorkspaces[0]);
    t.state.allWorkspaces = [
      {
        ...t.state.allWorkspaces[0],
        context_revision: 8,
        head_commit_sha: 'dddddddddddddddddddddddddddddddddddddddd',
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;
    t.render();
    assert.ok(t.getFeGitStatusDelayTimer(), 'explorer sync sig change must schedule git status refresh');
    await flushScheduledTimers();
    assert.equal(gitCalls.length, 1, 'explorer must reload git status once timer fires');
    t.scheduleFeGitStatusRefresh('WS-SYNC', 50);
    assert.ok(t.getFeGitStatusDelayTimer());
    t.teardownWorkspaceFilesView();
    assert.equal(t.getFeGitStatusDelayTimer(), null, 'teardownWorkspaceFilesView must clear pending git status timer');

    // 5. #wc-more-refresh-status refreshes runtime + git status + harvest audit(refresh=true) + resources
    gitCalls.length = 0;
    auditCalls.length = 0;
    resCalls.length = 0;
    t.state.liveConsole.open = true;
    t.state.liveConsole.wsId = 'WS-SYNC';
    domById.get('wc-more-refresh-status').click();
    await new Promise(r => setImmediate(r));
    await flushScheduledTimers();
    assert.ok(gitCalls.length >= 1, 'wc-more-refresh-status must refresh git status');
    assert.ok(auditCalls.some(c => c.opts?.refresh === true), 'wc-more-refresh-status must refresh harvest audit');
    assert.ok(resCalls.includes('WS-SYNC'), 'wc-more-refresh-status must refresh workspace resources');
  } finally {
    t.clearConsoleGitStatusDelayTimer();
    t.clearConsoleHarvestAuditDelayTimer();
    t.clearFeGitStatusDelayTimer();
    sandbox.EventSource = origEventSource;
    t.apiStateRef.getWorkspaceGitStatus = origGetGit;
    t.apiStateRef.getWorkspaceHarvestAudit = origGetAudit;
    t.apiStateRef.getWorkspaceResources = origGetRes;
    t.apiStateRef.getWorkspaceDetail = origGetDetail;
    t.apiStateRef.getWorkspaceRuntime = origGetRuntime;
    t.apiStateRef.getOverview = origGetOverview;
    t.apiStateRef.getNodes = origGetNodes;
    t.apiStateRef.getWorkspaces = origGetWorkspaces;
    t.apiStateRef.issueStreamTicket = origIssueTicket;
    t.apiStateRef.buildStreamUrl = origBuildStreamUrl;
  }
});

test('DRF-20261228-D6C98C: strips embedded CSP meta, tracks skipped @import, forwards data repoId, and avoids caching failed hydrations', async () => {
  const { t, domById, createEl, apiState } = createHarness();

  // 1. Embedded CSP & CSP-Report-Only meta tags in prototype HTML must be stripped so inlined style/script run under TaskFlow's single sandbox CSP
  const protoHtml = [
    '<!doctype html><html><head>',
    '<meta http-equiv="Content-Security-Policy" content="default-src \'self\'; style-src \'self\'; script-src \'self\'">',
    '<meta http-equiv="Content-Security-Policy-Report-Only" content="default-src \'none\'">',
    '<link rel="stylesheet" href="./styles.css">',
    '</head><body><h1>ActFlow</h1><script src="./app.js"></script></body></html>',
  ].join('\n');
  apiState.files['artifacts/web-ui-prototype/index.html'] = {
    content: protoHtml,
    mime_type: 'text/html; charset=utf-8',
    sha256: 'sha-proto-html',
    mtime: '2026-12-28T11:20:00Z',
  };
  apiState.files['artifacts/web-ui-prototype/styles.css'] = {
    content: '@import "./theme.css"; body { background: #f8fafc; color: #0f172a; }',
    mime_type: 'text/css; charset=utf-8',
    sha256: 'sha-proto-css',
    mtime: '2026-12-28T11:20:00Z',
  };
  apiState.files['artifacts/web-ui-prototype/app.js'] = {
    content: 'document.body.dataset.ready = "1";',
    mime_type: 'application/javascript',
    sha256: 'sha-proto-js',
    mtime: '2026-12-28T11:20:00Z',
  };

  const refInfo = t.inspectHtmlLocalReferences(protoHtml, 'artifacts/web-ui-prototype');
  assert.equal(refInfo.hasEmbeddedCsp, true);
  assert.equal(refInfo.hasAnyLocalRef, true);

  const hydProto = await t.hydrateSandboxedHtmlWorkspaceAssets(protoHtml, {
    wsId: 'WS-PROTO',
    scope: 'workspace',
    filePath: 'artifacts/web-ui-prototype/index.html',
    source: 'auto',
    allowScripts: true,
  });
  assert.equal(hydProto.stats.strippedCspMeta, 2);
  assert.equal(hydProto.stats.inlinedCss, 1);
  assert.equal(hydProto.stats.inlinedScripts, 1);
  assert.deepEqual(Array.from(hydProto.stats.skippedImports), ['./theme.css']);
  assert.match(hydProto.html, /skipped @import \.\/theme\.css/);
  assert.match(hydProto.html, /<style data-taskflow-inlined="artifacts\/web-ui-prototype\/styles\.css">/);
  assert.match(hydProto.html, /<script data-taskflow-inlined="artifacts\/web-ui-prototype\/app\.js">/);
  assert.doesNotMatch(hydProto.html, /Content-Security-Policy/i);

  const protoFrame = createEl('iframe', 'qfp-html-iframe');
  const noteEl = createEl('div', 'qfp-html-iframe-hydrate-note');
  noteEl.classList.add('hidden');
  domById.set('qfp-html-iframe', protoFrame);
  domById.set('qfp-html-iframe-hydrate-note', noteEl);

  await t.applySandboxedHtmlIframe(protoFrame, protoHtml, true, {
    wsId: 'WS-PROTO',
    scope: 'workspace',
    filePath: 'artifacts/web-ui-prototype/index.html',
    source: 'auto',
  });
  const cspMatchesOn = protoFrame.srcdoc.match(/http-equiv="Content-Security-Policy"/gi) || [];
  assert.equal(cspMatchesOn.length, 1, 'srcdoc must contain exactly one TaskFlow sandbox CSP meta');
  assert.match(protoFrame.srcdoc, /style-src 'unsafe-inline'/);
  assert.match(protoFrame.srcdoc, /script-src 'unsafe-inline'/);
  assert.doesNotMatch(protoFrame.srcdoc, /style-src 'self'/i);
  assert.equal(noteEl.classList.contains('hidden'), false, 'skipped CSS @import must unhide hydrate note');
  assert.match(noteEl.textContent, /theme\.css/);

  await t.applySandboxedHtmlIframe(protoFrame, protoHtml, false, {
    wsId: 'WS-PROTO',
    scope: 'workspace',
    filePath: 'artifacts/web-ui-prototype/index.html',
    source: 'auto',
  });
  const cspMatchesOff = protoFrame.srcdoc.match(/http-equiv="Content-Security-Policy"/gi) || [];
  assert.equal(cspMatchesOff.length, 1);
  assert.doesNotMatch(protoFrame.srcdoc, /script-src 'unsafe-inline'/);

  // Standalone HTML with embedded CSP and no external links still strips author CSP
  const soloHtml =
    '<!doctype html><html><head><meta http-equiv="Content-Security-Policy" content="style-src \'self\'"><style>body{color:red}</style></head><body>ok</body></html>';
  const soloFrame = createEl('iframe', 'solo-csp-frame');
  await t.applySandboxedHtmlIframe(soloFrame, soloHtml, false, {
    wsId: 'WS-PROTO',
    scope: 'workspace',
    filePath: 'artifacts/solo.html',
    source: 'auto',
  });
  assert.equal((soloFrame.srcdoc.match(/http-equiv="Content-Security-Policy"/gi) || []).length, 1);
  assert.doesNotMatch(soloFrame.srcdoc, /style-src 'self'/i);

  // 2. Multi-repo scope='data' forwards repoId and isolates hydrated cache per repoId
  const origBlob = t.apiStateRef.fetchWorkspaceFileBlob;
  try {
    const repoBlobCalls = [];
    const repoCss = {
      'repo-a': 'body { color: #111111; }',
      'repo-b': 'body { color: #222222; }',
    };
    t.apiStateRef.fetchWorkspaceFileBlob = async (wsId, filePath, opts = {}) => {
      repoBlobCalls.push({ wsId, filePath, opts });
      if (filePath === 'proto/styles.css' && opts.scope === 'data') {
        const body = repoCss[opts.repoId];
        if (!body) throw new Error('missing repo css');
        return {
          blob: { size: body.length, type: 'text/css', text: async () => body },
          contentType: 'text/css; charset=utf-8',
        };
      }
      throw new Error('404 not found');
    };
    const dataHtml = '<!doctype html><html><head><link rel="stylesheet" href="./styles.css"></head><body>x</body></html>';
    const hydA = await t.hydrateSandboxedHtmlWorkspaceAssets(dataHtml, {
      wsId: 'WS-MULTI',
      scope: 'data',
      repoId: 'repo-a',
      filePath: 'proto/index.html',
      source: 'live',
      allowScripts: false,
    });
    const hydB = await t.hydrateSandboxedHtmlWorkspaceAssets(dataHtml, {
      wsId: 'WS-MULTI',
      scope: 'data',
      repoId: 'repo-b',
      filePath: 'proto/index.html',
      source: 'live',
      allowScripts: false,
    });
    assert.match(hydA.html, /#111111/);
    assert.match(hydB.html, /#222222/);
    assert.deepEqual(
      repoBlobCalls.map(c => c.opts.repoId),
      ['repo-a', 'repo-b']
    );

    // 3. Failed asset fetch records failedAssets, is NOT cached, surfaces hydrate note, and recovers cleanly
    let failCss = true;
    t.apiStateRef.fetchWorkspaceFileBlob = async (_wsId, filePath) => {
      if (filePath === 'recover/styles.css') {
        if (failCss) throw new Error('HTTP 502 bad gateway');
        const body = 'body { color: #059669; }';
        return {
          blob: { size: body.length, type: 'text/css', text: async () => body },
          contentType: 'text/css; charset=utf-8',
        };
      }
      throw new Error('404 not found');
    };
    const recHtml = '<!doctype html><html><head><link rel="stylesheet" href="./styles.css"></head><body>r</body></html>';
    await t.applySandboxedHtmlIframe(protoFrame, recHtml, false, {
      wsId: 'WS-REC',
      scope: 'workspace',
      filePath: 'recover/index.html',
      source: 'auto',
    });
    assert.equal(noteEl.classList.contains('hidden'), false, 'failed asset fetch must unhide hydrate note');
    assert.match(noteEl.textContent, /styles\.css/);

    failCss = false;
    await t.applySandboxedHtmlIframe(protoFrame, recHtml, false, {
      wsId: 'WS-REC',
      scope: 'workspace',
      filePath: 'recover/index.html',
      source: 'auto',
    });
    assert.match(protoFrame.srcdoc, /#059669/, 'failed hydration must not poison wsHtmlHydratedCache');
    assert.equal(noteEl.classList.contains('hidden'), true, 'recovered hydration must hide hydrate note');
  } finally {
    t.apiStateRef.fetchWorkspaceFileBlob = origBlob;
  }
});

test('RCY-A133BE687529 F-01 & F-02: quick-preview and download forward multi-repo repoId, repo switch resets preview & htmlAllowScripts, and drops stale loadWorkspaceFilePreview', async () => {
  const { t, domById, createEl, dispatchDocClick } = createHarness();
  const origContent = t.apiStateRef.getWorkspaceFileContent;
  const origBlob = t.apiStateRef.fetchWorkspaceFileBlob;
  const origDownload = t.apiStateRef.downloadWorkspaceFile;
  const origTree = t.apiStateRef.getWorkspaceFileTree;

  const repoHtml = {
    'repo-a': '<!doctype html><html><head><link rel="stylesheet" href="./styles.css"></head><body><h1>Repo A</h1></body></html>',
    'repo-b': '<!doctype html><html><head><link rel="stylesheet" href="./styles.css"></head><body><h1>Repo B</h1></body></html>',
  };
  const repoCss = {
    'repo-a': 'body { color: #aa1122; }',
    'repo-b': 'body { color: #22bb33; }',
  };
  const contentCalls = [];
  const blobCalls = [];
  const downloadCalls = [];
  let deferRepoAResolve = null;
  let deferRepoAContent = false;
  let deferRepoBTree = false;
  let deferRepoBTreeResolve = null;

  t.apiStateRef.getWorkspaceFileTree = async () => {
    const payload = {
      source: 'AGENT_LIVE',
      dir_path: '',
      entries: [{ path: 'proto/index.html', name: 'index.html', is_dir: false, size_bytes: 96, mtime: '2026-12-28T11:40:00Z', zone: 'process_data' }],
      total_in_dir: 1,
      has_more: false,
    };
    if (deferRepoBTree) {
      deferRepoBTree = false;
      return await new Promise(resolve => {
        deferRepoBTreeResolve = () => resolve(payload);
      });
    }
    return payload;
  };
  t.apiStateRef.getWorkspaceFileContent = async (wsId, filePath, opts = {}) => {
    contentCalls.push({ wsId, filePath, opts });
    if (filePath === 'proto/index.html' && opts.scope === 'data') {
      if (deferRepoAContent && opts.repoId === 'repo-a') {
        deferRepoAContent = false;
        return await new Promise(resolve => {
          deferRepoAResolve = () =>
            resolve({
              path: filePath,
              is_binary: false,
              mime_type: 'text/html; charset=utf-8',
              size_bytes: repoHtml['repo-a'].length,
              truncated: false,
              sha256: 'sha-a-html',
              mtime: '2026-12-28T11:40:00Z',
              content: repoHtml['repo-a'],
            });
        });
      }
      const body = repoHtml[opts.repoId];
      if (!body) throw new Error(`missing html for repo ${opts.repoId}`);
      return {
        path: filePath,
        is_binary: false,
        mime_type: 'text/html; charset=utf-8',
        size_bytes: body.length,
        truncated: false,
        sha256: `sha-${opts.repoId}-html`,
        mtime: '2026-12-28T11:40:00Z',
        content: body,
      };
    }
    throw new Error('404 not found');
  };
  t.apiStateRef.fetchWorkspaceFileBlob = async (wsId, filePath, opts = {}) => {
    blobCalls.push({ wsId, filePath, opts });
    if (filePath === 'proto/styles.css' && opts.scope === 'data') {
      const body = repoCss[opts.repoId];
      if (!body) throw new Error(`missing css for repo ${opts.repoId}`);
      return {
        blob: { size: body.length, type: 'text/css', text: async () => body },
        contentType: 'text/css; charset=utf-8',
      };
    }
    throw new Error('404 blob not found');
  };
  t.apiStateRef.downloadWorkspaceFile = async (wsId, filePath, opts = {}) => {
    downloadCalls.push({ wsId, filePath, opts });
    return { filename: filePath.split('/').pop(), sizeBytes: 42 };
  };

  try {
    t.state.allWorkspaces = [
      {
        workspace_id: 'WS-MULTI',
        name: 'Multi Repo WS',
        status: 'ACTIVE',
        assigned_node_id: 'node-1',
        process_data_store: {
          enabled: true,
          layout_mode: 'MULTI_SUBDIR',
          repos: [
            { repo_id: 'repo-a', mount_path: 'repo-a' },
            { repo_id: 'repo-b', mount_path: 'repo-b' },
          ],
        },
        git_source: { source: 'BUILTIN_MANAGED' },
      },
    ];
    t.state.workspaces = t.state.allWorkspaces;

    // F-01: clicking #fe-open-quick-preview-btn from multi-repo data explorer forwards repoId='repo-b'
    t.feState.open = true;
    t.feState.wsId = 'WS-MULTI';
    t.feState.scope = 'data';
    t.feState.selectedRepoId = 'repo-b';
    t.feState.selectedPath = 'proto/index.html';
    t.feState.entryMeta['proto/index.html'] = { path: 'proto/index.html', name: 'index.html', is_dir: false };

    const qfpBtn = createEl('button', 'fe-open-quick-preview-btn');
    await dispatchDocClick(qfpBtn);

    assert.equal(t.qfpState.repoId, 'repo-b', 'openQuickFilePreview must receive active repoId');
    assert.ok(contentCalls.some(c => c.filePath === 'proto/index.html' && c.opts.repoId === 'repo-b'));
    assert.ok(blobCalls.some(c => c.filePath === 'proto/styles.css' && c.opts.repoId === 'repo-b'));
    const qfpFrame = domById.get('qfp-html-iframe');
    assert.ok(qfpFrame, 'qfp-html-iframe must be rendered');
    assert.match(qfpFrame.srcdoc, /#22bb33/);
    assert.doesNotMatch(qfpFrame.srcdoc, /#aa1122/);

    // Sibling download parity: #qfp-download-btn & [data-fe-download] forward repoId
    const qfpDlBtn = domById.get('qfp-download-btn');
    await qfpDlBtn.dispatchEvent({ type: 'click', target: qfpDlBtn, preventDefault() {} });
    const feDlBtn = createEl('button', '');
    feDlBtn.setAttribute('data-fe-download', 'proto/index.html');
    await dispatchDocClick(feDlBtn);
    assert.deepEqual(
      downloadCalls.map(c => c.opts.repoId),
      ['repo-b', 'repo-b']
    );

    // F-02: switching repo cancels/drops stale in-flight repo-a preview and resets htmlAllowScripts
    t.feState.selectedRepoId = 'repo-a';
    t.feState.selectedPath = 'proto/index.html';
    t.feState.htmlAllowScripts = true;
    t.feState.contentData = null;
    t.feState.htmlFullText = null;
    deferRepoAContent = true;
    const stalePreviewPromise = t.loadWorkspaceFilePreview('proto/index.html', { resetLargeMode: true });
    assert.equal(typeof deferRepoAResolve, 'function', 'repo-a preview must be in flight');

    const switchToBBtn = createEl('button', '');
    switchToBBtn.setAttribute('data-fe-select-repo', 'repo-b');
    deferRepoBTree = true;
    const switchPromise = dispatchDocClick(switchToBBtn);
    await new Promise(r => setImmediate(r));

    assert.equal(t.feState.selectedRepoId, 'repo-b');
    assert.equal(t.feState.selectedPath, null, 'repo switch must clear selectedPath immediately');
    assert.equal(t.feState.htmlAllowScripts, false, 'repo switch must reset htmlAllowScripts immediately');
    assert.equal(t.feState.contentData, null, 'repo switch must clear contentData immediately');
    assert.equal(t.feState.htmlFullText, null, 'repo switch must clear htmlFullText immediately');

    deferRepoAResolve();
    await stalePreviewPromise;
    await new Promise(r => setImmediate(r));
    assert.equal(t.feState.contentData, null, 'stale repo-a response must be dropped while repo-b tree is in flight');
    assert.equal(t.feState.htmlFullText, null, 'stale repo-a htmlFullText must be dropped while repo-b tree is in flight');
    assert.equal(t.feState.selectedPath, null, 'stale repo-a response must not restore selectedPath');

    // Direct ctxRepoId guard inside loadWorkspaceFilePreview even without changing selectedPath or contentSeq
    t.feState.selectedRepoId = 'repo-a';
    t.feState.selectedPath = 'proto/index.html';
    deferRepoAContent = true;
    const p2 = t.loadWorkspaceFilePreview('proto/index.html', { resetLargeMode: true });
    assert.equal(typeof deferRepoAResolve, 'function');
    t.feState.selectedRepoId = 'repo-b';
    deferRepoAResolve();
    await p2;
    await new Promise(r => setImmediate(r));
    assert.equal(t.feState.contentData, null, 'ctxRepoId mismatch must drop stale repo-a preview');
    assert.equal(t.feState.htmlFullText, null, 'ctxRepoId mismatch must drop stale repo-a htmlFullText');

    // Restore null selectedPath and finish repo-b tree load -> auto-selected same-named HTML stays scripts-off and renders repo-b CSS
    t.feState.selectedPath = null;
    assert.equal(typeof deferRepoBTreeResolve, 'function', 'repo-b tree must be in flight');
    deferRepoBTreeResolve();
    await switchPromise;
    await new Promise(r => setImmediate(r));
    assert.equal(t.feState.selectedPath, 'proto/index.html');
    assert.equal(t.feState.htmlAllowScripts, false, 'same-named HTML after repo switch must stay scripts-off');
    const feFrame = domById.get('fe-html-iframe');
    assert.ok(feFrame, 'fe-html-iframe must be rendered');
    assert.match(feFrame.srcdoc, /#22bb33/);
    assert.doesNotMatch(feFrame.srcdoc, /#aa1122/);
  } finally {
    t.apiStateRef.getWorkspaceFileContent = origContent;
    t.apiStateRef.fetchWorkspaceFileBlob = origBlob;
    t.apiStateRef.downloadWorkspaceFile = origDownload;
    t.apiStateRef.getWorkspaceFileTree = origTree;
  }
});
