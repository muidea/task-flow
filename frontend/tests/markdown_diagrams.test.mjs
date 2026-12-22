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
const stylesCssRaw = fs.readFileSync(path.join(FRONTEND_DIR, 'src/styles.css'), 'utf8');

const SCREENSHOT_SEQ_DIAGRAM = [
  'sequenceDiagram',
  '    participant U as 租户用户 (t001.local.vpc)',
  '    participant P as Portal / Workbench (magicWebPortal)',
  '    participant R as magicPanel / Portal Biz (magicRunner)',
  '    participant C as magicCas (t001.local.vpc/oauth)',
  '    participant A as 原生应用私有页 (/datahub/ 或 /license/)',
  '',
  '    U->>P: 打开 /portal/ 或 /portal/applications/',
  '    P->>R: 查询已授权应用列表',
  '    R->>C: 实时校验主体对候选原生应用 AuthorizationOwners 的角色授权',
  '    C-->>R: 返回已授权的 owner 列表 (/modules/datahub, /modules/license)',
  '    R-->>P: 返回统一应用卡片 (模型应用 + 原生应用, 同源 entryURL=https://t001.local.vpc/datahub/)',
  '    U->>P: 点击「magicDataHub」卡片',
  '    P->>P: 路由至 /workbench/apps/magicDataHub?source=portal&deploymentId=...',
  '    P->>A: 同源 iframe 加载 /datahub/?embedded=1',
  '    A->>A: 读取 /datahub/api/v1/capabilities 获取 oauthClientId',
  '    A->>C: 静默 PKCE (prompt=none) GET /oauth/authorize (携带同源 magiccas_sso Cookie)',
  '    C-->>A: 302 回调 ?code=...&state=... (零交互、无登录页)',
  '    A->>C: POST /oauth/token (code + code_verifier)',
  '    C-->>A: 签发短时 RS256 Access Token (aud=api://magicdatahub, iss=https://t001.local.vpc)',
  '    A->>A: 调用 /datahub/api/v1/auth/me 渲染当前租户私有页面',
].join('\n');

function decodeBasicEntities(s) {
  return String(s || '')
    .replace(/&lt;/g, '<')
    .replace(/&gt;/g, '>')
    .replace(/&quot;/g, '"')
    .replace(/&#39;/g, "'")
    .replace(/&amp;/g, '&');
}

function createDiagramHarness({ mermaidImpl = null, preRegisterIds = [] } = {}) {
  const domById = new Map();
  const docListeners = new Map();
  const clipboardCopies = [];
  const createdDownloads = [];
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
      const v = decodeBasicEntities(m[2] ?? m[3] ?? m[4] ?? '');
      attrs[k] = v;
      if (k.startsWith('data-')) {
        const camel = k.slice(5).replace(/-([a-z])/g, (_, ch) => ch.toUpperCase());
        dataset[camel] = v;
      }
    }
    return { attrs, dataset };
  }

  function hasClass(el, cls) {
    return (el.className || '').split(/\s+/).includes(cls);
  }

  function matchesSimpleSelector(el, sel) {
    const parts = [];
    let rest = sel.trim();
    const tagM = /^[a-zA-Z0-9-]+/.exec(rest);
    if (tagM) {
      parts.push({ type: 'tag', val: tagM[0].toUpperCase() });
      rest = rest.slice(tagM[0].length);
    }
    const tokenRe = /#([a-zA-Z0-9_-]+)|\.([a-zA-Z0-9_-]+)|\[([a-zA-Z0-9_:-]+)(?:="([^"]*)")?\]/g;
    let tm;
    while ((tm = tokenRe.exec(rest)) !== null) {
      if (tm[1]) parts.push({ type: 'id', val: tm[1] });
      else if (tm[2]) parts.push({ type: 'class', val: tm[2] });
      else if (tm[3]) parts.push({ type: 'attr', key: tm[3], val: tm[4] });
    }
    if (!parts.length) return false;
    return parts.every(p => {
      if (p.type === 'tag') return el.tagName === p.val;
      if (p.type === 'id') return el.id === p.val;
      if (p.type === 'class') return hasClass(el, p.val);
      if (p.type === 'attr') {
        const has = Object.prototype.hasOwnProperty.call(el.attributes, p.key);
        if (!has) return false;
        return p.val === undefined ? true : el.attributes[p.key] === p.val;
      }
      return false;
    });
  }

  function createEl(tagName = 'div', id = '') {
    const listeners = new Map();
    const styleProps = {};
    const el = {
      tagName: String(tagName).toUpperCase(),
      id,
      className: '',
      attributes: {},
      dataset: {},
      parentElement: null,
      children: [],
      isConnected: true,
      disabled: false,
      scrollTop: 0,
      scrollLeft: 0,
      scrollHeight: 120,
      clientHeight: 120,
      _innerHTML: '',
      _textContent: '',
      style: {
        setProperty(k, v) {
          styleProps[k] = String(v);
          this[k] = String(v);
        },
        removeProperty(k) {
          delete styleProps[k];
          delete this[k];
        },
        getPropertyValue(k) {
          return styleProps[k] || '';
        },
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
        const markDetached = node => {
          for (const ch of node.children || []) {
            ch.isConnected = false;
            ch.parentElement = null;
            markDetached(ch);
          }
        };
        markDetached(this);
        this._innerHTML = String(html ?? '');
        this.children = [];
        parseChildrenInto(this, this._innerHTML);
      },
      contains(target) {
        if (target === this) return true;
        for (const ch of this.children || []) {
          if (ch.contains?.(target)) return true;
        }
        return false;
      },
      appendChild(child) {
        child.parentElement = this;
        this.children.push(child);
        if (child.id) domById.set(child.id, child);
        return child;
      },
      remove() {
        this.isConnected = false;
        if (this.parentElement) {
          this.parentElement.children = this.parentElement.children.filter(c => c !== this);
        }
        if (this.id && domById.get(this.id) === this) domById.delete(this.id);
      },
      click() {
        if (this.tagName === 'A' && this.download) {
          createdDownloads.push({ href: this.href, download: this.download });
        }
        for (const fn of listeners.get('click') || []) {
          fn({ target: this, currentTarget: this, preventDefault() {}, stopPropagation() {} });
        }
      },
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
        if (k === 'id') {
          this.id = String(v);
          domById.set(String(v), this);
        }
      },
      addEventListener(type, fn) {
        if (!listeners.has(type)) listeners.set(type, []);
        listeners.get(type).push(fn);
      },
      dispatch(type, ev = {}) {
        const eventObj = { target: this, currentTarget: this, preventDefault() {}, stopPropagation() {}, ...ev };
        for (const fn of listeners.get(type) || []) {
          fn(eventObj);
        }
      },
      closest(sel) {
        let cur = this;
        while (cur) {
          if (matchesSimpleSelector(cur, sel)) return cur;
          cur = cur.parentElement;
        }
        return null;
      },
      querySelectorAll(sel) {
        const results = [];
        const walk = node => {
          for (const ch of node.children || []) {
            if (matchesSimpleSelector(ch, sel)) results.push(ch);
            walk(ch);
          }
        };
        walk(this);
        return results;
      },
      querySelector(sel) {
        return this.querySelectorAll(sel)[0] || null;
      },
    };
    el.classList = makeClassList(el);
    if (id) {
      el.attributes.id = id;
      domById.set(id, el);
    }
    return el;
  }

  function parseChildrenInto(rootEl, html) {
    const voidTags = new Set(['br', 'hr', 'img', 'input', 'meta', 'link', 'path', 'rect', 'circle', 'line', 'polygon', 'polyline']);
    const stack = [rootEl];
    const tokenRe = /<(\/?)([a-zA-Z0-9-]+)([^>]*?)(\/?)>|([^<]+)/g;
    let m;
    while ((m = tokenRe.exec(html)) !== null) {
      if (m[5] !== undefined) {
        const top = stack[stack.length - 1];
        if (top && top !== rootEl) {
          top._textContent += decodeBasicEntities(m[5]);
        }
        continue;
      }
      const isClose = m[1] === '/';
      const tag = m[2].toLowerCase();
      const attrStr = m[3] || '';
      const selfClose = m[4] === '/' || voidTags.has(tag);
      if (isClose) {
        for (let i = stack.length - 1; i >= 1; i--) {
          if (stack[i].tagName.toLowerCase() === tag) {
            stack.length = i;
            break;
          }
        }
        continue;
      }
      const { attrs, dataset } = parseAttrs(attrStr);
      const child = createEl(tag, attrs.id || '');
      Object.assign(child.attributes, attrs);
      Object.assign(child.dataset, dataset);
      child.className = attrs.class || '';
      if (Object.prototype.hasOwnProperty.call(attrs, 'disabled')) {
        child.disabled = true;
      }
      const parent = stack[stack.length - 1];
      child.parentElement = parent;
      parent.children.push(child);
      if (!selfClose) {
        stack.push(child);
      }
    }
  }

  const headEl = createEl('head', 'mock-head');
  const bodyEl = createEl('body', 'mock-body');

  for (const id of [
    'md-diagram-zoom-modal',
    'md-dz-kind',
    'md-dz-title',
    'md-dz-mode-diagram',
    'md-dz-mode-source',
    'md-dz-zoom-controls',
    'md-dz-zoom-out',
    'md-dz-zoom-label',
    'md-dz-zoom-in',
    'md-dz-zoom-fit',
    'md-dz-zoom-reset',
    'md-dz-download-svg',
    'md-dz-copy-src',
    'md-dz-body',
    'md-dz-stage',
    'md-dz-source',
    'md-preview-modal',
    'md-preview-title',
    'md-preview-mode-rendered',
    'md-preview-mode-raw',
    'md-preview-rendered',
    'md-preview-body',
    'ws-file-preview-modal',
    'qfp-body',
    'draft-att-preview-modal',
    'draft-att-prev-title',
    'draft-att-prev-body',
    'ctx-drawer',
    'ctx-drawer-title',
    'ctx-drawer-sub',
    'ctx-drawer-body',
    'toast-box',
    'update-jobs-drawer-backdrop',
    'update-jobs-drawer-body',
    ...preRegisterIds,
  ]) {
    const el = createEl(id === 'md-dz-source' || id === 'md-preview-body' ? 'pre' : 'div', id);
    if (id.endsWith('-modal') || id.endsWith('-backdrop')) {
      el.classList.add('hidden');
    }
  }

  class MockBlob {
    constructor(parts, opts = {}) {
      this._text = parts.map(p => String(p)).join('');
      this.size = Buffer.byteLength(this._text, 'utf8');
      this.type = opts.type || '';
    }
    async text() {
      return this._text;
    }
    slice(start, end) {
      return new MockBlob([this._text.slice(start, end)], { type: this.type });
    }
  }

  class MockApiClient {
    async listWorkspaces() { return []; }
    async listNodes() { return []; }
    async listMigrations() { return []; }
    async listSharedResources() { return []; }
    async listCredentials() { return []; }
    async listDrafts() { return { items: [], counts: {} }; }
    async getUpdateStatus() { return { nodes: [], jobs: [] }; }
    async getWorkspaceContext() {
      return {
        workspace_id: 'WS-1',
        commit_sha: 'abc1234',
        files: [{ path: 'docs/arch.md', size_bytes: 120 }],
        selected_file: 'docs/arch.md',
        selected_file_content: '# Arch\n\n```mermaid\nflowchart TD\n  A[Start] --> B[End]\n```',
      };
    }
    async getWorkspaceStates() { return []; }
    async getWorkspaceFileContent() {
      return {
        path: 'docs/arch.md',
        size_bytes: 120,
        content_type: 'text/markdown',
        truncated: false,
        content: '# Arch\n\n```mermaid\nflowchart LR\n  X --> Y\n```',
      };
    }
    async downloadDraftAttachment() {
      return {
        blob: new MockBlob(['# Draft MD\n\n```mermaid\nflowchart TD\n  D1 --> D2\n```'], { type: 'text/markdown' }),
        contentType: 'text/markdown',
      };
    }
  }

  const sandbox = {
    console,
    isSecureContext: true,
    setTimeout,
    clearTimeout,
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => { cb(); return 1; },
    cancelAnimationFrame: () => {},
    performance: { now: () => Date.now() },
    Date,
    Math,
    JSON,
    Map,
    Set,
    Array,
    Object,
    String,
    Number,
    Boolean,
    RegExp,
    Error,
    Promise,
    Buffer,
    encodeURIComponent,
    decodeURIComponent,
    navigator: {
      clipboard: {
        async writeText(txt) {
          clipboardCopies.push(String(txt));
        },
      },
    },
    localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
    Blob: MockBlob,
    URL: {
      createObjectURL(blob) {
        const u = `blob:mock/${nextBlobId++}`;
        blobRegistry.set(u, blob);
        return u;
      },
      revokeObjectURL(u) {
        revokedUrls.push(u);
      },
    },
    EventSource: class EventSource { close() {} },
    fetch: async () => ({ ok: true, json: async () => ({}) }),
    document: {
      head: headEl,
      body: bodyEl,
      documentElement: bodyEl,
      createElement: tag => createEl(tag),
      getElementById: id => domById.get(id) || null,
      querySelector(sel) {
        if (sel.startsWith('#')) return domById.get(sel.slice(1)) || null;
        return null;
      },
      querySelectorAll: () => [],
      addEventListener(type, fn) {
        if (!docListeners.has(type)) docListeners.set(type, []);
        docListeners.get(type).push(fn);
      },
    },
    window: null,
    Event: class Event { constructor(t) { this.type = t; } },
    TaskFlowApiClient: MockApiClient,
  };
  if (mermaidImpl) {
    sandbox.mermaid = mermaidImpl;
  }
  sandbox.window = sandbox;
  sandbox.location = { hash: '' };
  sandbox.history = {
    replaceState(_st, _t, url) { sandbox.location.hash = String(url || ''); },
    pushState(_st, _t, url) { sandbox.location.hash = String(url || ''); },
  };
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
      '\n;globalThis.__test = { state, draftsMod, feRenderMarkdownSafe, hydrateMarkdownDiagrams, detectMermaidDiagramKind, sanitizeMermaidSvg, sanitizeMermaidStyleCss, initMermaidIfNeeded, scopeMermaidSvgIds, openMdDiagramZoomModal, renderMermaidSourceSerialized, mdDiagramSvgCache, mdDiagramErrorCache, mdDiagramInflight, mdDiagramSourceByKey, mdDiagramViewModeByKey, mdDiagramZoomState, openModal, closeModal, openMdPreview, openContextDrawer, renderAcpTurnCard, renderQuickFilePreview, qfpState, MAX_MERMAID_SOURCE_CHARS, MAX_MERMAID_DIAGRAMS_PER_CONTAINER };\n'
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

  async function dispatchDocClick(targetEl) {
    const ev = { target: targetEl, currentTarget: targetEl, preventDefault() {}, stopPropagation() {} };
    for (const fn of docListeners.get('click') || []) {
      await fn(ev);
    }
  }

  async function dispatchDocKeydown(key) {
    const ev = { key, ctrlKey: false, metaKey: false, isComposing: false, keyCode: 27, preventDefault() {} };
    for (const fn of docListeners.get('keydown') || []) {
      await fn(ev);
    }
  }

  return {
    t: sandbox.__test,
    domById,
    headEl,
    bodyEl,
    createEl,
    clipboardCopies,
    createdDownloads,
    blobRegistry,
    revokedUrls,
    dispatchDocClick,
    dispatchDocKeydown,
  };
}

test('offline mermaid vendor bundle and zoom lightbox markup satisfy offline and CSP invariants', () => {
  const vendorPath = path.join(FRONTEND_DIR, 'vendor/mermaid.min.js');
  assert.equal(fs.existsSync(vendorPath), true, 'frontend/vendor/mermaid.min.js must exist');
  const vendorSrc = fs.readFileSync(vendorPath, 'utf8');
  assert.ok(vendorSrc.length > 500_000, 'mermaid.min.js must be complete');
  assert.equal(/\bimport\s*\(/.test(vendorSrc), false, 'bundle must not use dynamic import()');
  assert.equal(/chunks\/mermaid\./.test(vendorSrc), false, 'bundle must not reference external chunks');
  assert.ok(vendorSrc.includes('mermaid'), 'bundle must expose mermaid');

  assert.equal(
    /<script[^>]*vendor\/mermaid\.min\.js/.test(indexHtmlRaw),
    false,
    'mermaid.min.js must be lazy-loaded on demand, not eagerly included in index.html head'
  );
  assert.match(indexHtmlRaw, /id="md-diagram-zoom-modal"[^>]*z-\[59\]/);
  assert.match(stylesCssRaw, /\.md-diagram-card\b/);
  assert.match(stylesCssRaw, /\.md-diagram-svg\.is-wide svg\b/);

  const ws = '[ ' + String.fromCharCode(9, 10, 13) + ']';
  const inlineHandlerRe = new RegExp('<[a-z][^>]*' + ws + '+on[a-z]+' + ws + '*=', 'i');
  assert.equal(inlineHandlerRe.test(indexHtmlRaw), false, 'index.html must have zero inline handlers');
  assert.equal(inlineHandlerRe.test(appCodeRaw), false, 'app.js must have zero inline handlers');
  assert.equal(inlineHandlerRe.test(draftsCodeRaw), false, 'drafts.js must have zero inline handlers');
});

test('detectMermaidDiagramKind matches explicit and bare Mermaid fences while sparing non-diagram code', () => {
  const { t } = createDiagramHarness();
  const kindOf = (lang, src) => {
    const r = t.detectMermaidDiagramKind(lang, src);
    return r ? { kind: r.kind, label: r.label } : null;
  };

  assert.deepEqual(kindOf('mermaid', 'flowchart TD\n  A --> B'), { kind: 'flowchart', label: '流程图' });
  assert.deepEqual(kindOf('mermaid', 'graph LR\n  A --> B'), { kind: 'flowchart', label: '流程图' });
  assert.deepEqual(kindOf('mmd', SCREENSHOT_SEQ_DIAGRAM), { kind: 'sequence', label: '时序图' });
  assert.deepEqual(kindOf('mermaid', 'stateDiagram-v2\n  [*] --> Active'), { kind: 'state', label: '状态图' });
  assert.deepEqual(kindOf('mermaid', 'classDiagram\n  A <|-- B'), { kind: 'class', label: '类图' });
  assert.deepEqual(kindOf('mermaid', 'erDiagram\n  USER ||--o{ ORDER : places'), { kind: 'er', label: 'ER 图' });
  assert.deepEqual(kindOf('mermaid', 'gantt\n  title Demo'), { kind: 'gantt', label: '甘特图' });
  assert.deepEqual(kindOf('mermaid', '---\ntitle: demo\n---\n%% comment\nflowchart TD\n  A-->B'), { kind: 'flowchart', label: '流程图' });
  assert.equal(kindOf('mermaid', '   \n  '), null);

  // Bare / unlabeled fence auto-detection (directly matches screenshot pasted-1797917553710.png!)
  assert.deepEqual(kindOf('', SCREENSHOT_SEQ_DIAGRAM), { kind: 'sequence', label: '时序图' });
  assert.deepEqual(kindOf('', 'flowchart TD\n  A --> B'), { kind: 'flowchart', label: '流程图' });
  assert.equal(kindOf('', 'graph of dependencies without direction'), null);
  assert.equal(kindOf('', 'const x = 1;'), null);

  // Explicit non-diagram languages must stay plain code blocks
  assert.equal(kindOf('markdown', 'sequenceDiagram\n  A->>B: hi'), null);
  assert.equal(kindOf('text', 'flowchart TD\n  A --> B'), null);
  assert.equal(kindOf('rust', 'sequenceDiagram\n  A->>B: hi'), null);

  const mdHtml = t.feRenderMarkdownSafe([
    '```',
    SCREENSHOT_SEQ_DIAGRAM,
    '```',
    '',
    '````markdown',
    '```mermaid',
    'flowchart TD',
    '  A --> B',
    '```',
    '````',
    '',
    '1. 第一步：',
    '   ```mermaid',
    '   flowchart LR',
    '     Start --> Finish',
    '   ```',
    '2. 第二步：完成',
  ].join('\n'));

  assert.equal((mdHtml.match(/data-md-diagram-card="1"/g) || []).length, 2, 'bare sequenceDiagram and nested mermaid should render as diagram cards');
  assert.equal((mdHtml.match(/class="md-code-wrap/g) || []).length, 1, 'fenced markdown example must remain plain code block');
  assert.match(mdHtml, /◇ 时序图/);
  assert.match(mdHtml, /◇ 流程图/);
  assert.equal((mdHtml.match(/<ol\b/g) || []).length, 1, 'nested mermaid fence must not break ordered list');
});

test('streaming unclosed fence stays in source mode without calling mermaid.render', async () => {
  let renderCalls = 0;
  const mockMermaid = {
    initialize() {},
    async render(id) {
      renderCalls++;
      return { svg: `<svg id="${id}" viewBox="0 0 600 300"><g><text>OK</text></g></svg>` };
    },
  };
  const { t, createEl } = createDiagramHarness({ mermaidImpl: mockMermaid });

  const unclosedMd = '```mermaid\nsequenceDiagram\n  U->>P: streaming';
  const streamingHtml = t.feRenderMarkdownSafe(unclosedMd, { streaming: true });
  assert.match(streamingHtml, /data-md-diagram-state="streaming"/);
  assert.match(streamingHtml, /生成中\.\.\./);

  const host = createEl('div', 'stream-host');
  host.innerHTML = streamingHtml;
  await t.hydrateMarkdownDiagrams(host);
  assert.equal(renderCalls, 0, 'unclosed streaming diagram must not invoke mermaid.render');

  const closedHtml = t.feRenderMarkdownSafe(`${unclosedMd}\n\`\`\``, { streaming: false });
  host.innerHTML = closedHtml;
  await t.hydrateMarkdownDiagrams(host);
  assert.equal(renderCalls, 1, 'closed diagram must hydrate via mermaid.render');
  assert.equal(host.querySelector('[data-md-diagram-card="1"]').dataset.mdDiagramState, 'rendered');
});

test('hydration caches SVG, scopes unique IDs, sanitizes XSS, and honors mode toggle across re-renders', async () => {
  let renderCalls = 0;
  const mockMermaid = {
    initialize() {},
    async render(id) {
      renderCalls++;
      return {
        svg: `<svg id="${id}" viewBox="0 0 920 420"><style>#${id} .actor{fill:#eef2ff}</style><defs><marker id="${id}-arrow"></marker></defs><script>alert(1)</script><iframe src="https://evil.example"></iframe><g data-x="1" on${'click'}="alert(2)"><a href="javascript:alert(3)" xlink:href="&#106;avascript:alert(4)"><rect width="100" height="40"/></a></g></svg>`,
      };
    },
  };
  const { t, createEl, dispatchDocClick, clipboardCopies } = createDiagramHarness({ mermaidImpl: mockMermaid });

  const src = '```mermaid\nsequenceDiagram\n  U->>P: hello\n```\n\n```mermaid\nsequenceDiagram\n  U->>P: hello\n```';
  const host = createEl('div', 'diag-host');
  host.innerHTML = t.feRenderMarkdownSafe(src);
  await t.hydrateMarkdownDiagrams(host);

  assert.equal(renderCalls, 1, 'identical diagrams should reuse cache and render only once');
  const cards = host.querySelectorAll('[data-md-diagram-card="1"]');
  assert.equal(cards.length, 2);

  const svgBox1 = cards[0].querySelector('.md-diagram-svg');
  const svgBox2 = cards[1].querySelector('.md-diagram-svg');
  assert.ok(svgBox1.innerHTML.includes('<svg'));
  assert.ok(svgBox1.classList.contains('is-wide'), 'wide 920px viewBox should enable min-width scrollable layout');

  // Unique scoped IDs prevent marker / style collisions
  const id1 = /id="(tf-mmd-\d+-i\d+)"/.exec(svgBox1.innerHTML)?.[1];
  const id2 = /id="(tf-mmd-\d+-i\d+)"/.exec(svgBox2.innerHTML)?.[1];
  assert.ok(id1 && id2 && id1 !== id2, `expected distinct scoped SVG ids, got ${id1} and ${id2}`);

  // Sanitization strips script, iframe, inline handlers, and javascript:/encoded URIs
  assert.equal(/<script/i.test(svgBox1.innerHTML), false);
  assert.equal(/<iframe/i.test(svgBox1.innerHTML), false);
  assert.equal(/alert\(2\)/i.test(svgBox1.innerHTML), false);
  assert.equal(/javascript:/i.test(svgBox1.innerHTML), false);
  assert.equal(/&#106;avascript:/i.test(svgBox1.innerHTML), false);

  // Toggle first card to Source mode -> persisted across re-render
  const srcBtn = cards[0].querySelector('[data-action="md-diagram-mode"][data-mode="source"]');
  await dispatchDocClick(srcBtn);
  assert.equal(cards[0].querySelector('.md-diagram-stage').classList.contains('hidden'), true);
  assert.equal(cards[0].querySelector('.md-diagram-source').classList.contains('hidden'), false);

  // Re-render embeds cached SVG synchronously with zero flicker and honors persisted Source mode
  const rerendered = t.feRenderMarkdownSafe('```mermaid\nsequenceDiagram\n  U->>P: hello\n```');
  assert.match(rerendered, /data-md-diagram-state="rendered"/);
  assert.match(rerendered, /md-diagram-stage hidden/);

  // Copy Source copies exact raw diagram text
  const copyBtn = cards[0].querySelector('[data-action="copy-md-diagram"]');
  await dispatchDocClick(copyBtn);
  assert.equal(clipboardCopies.at(-1), 'sequenceDiagram\n  U->>P: hello');
});

test('error fallback, oversize guard, per-container limit, and stale hydration race protection work cleanly', async () => {
  let resolveSlow = null;
  let notifySlowStarted = null;
  const slowStarted = new Promise(r => { notifySlowStarted = r; });
  let callCount = 0;
  const mockMermaid = {
    initialize() {},
    async render(id, source) {
      callCount++;
      if (source.includes('BROKEN')) {
        throw new Error('Parse error on line 2: unexpected token');
      }
      if (source.includes('SLOW')) {
        notifySlowStarted();
        await new Promise(resolve => {
          resolveSlow = resolve;
        });
      }
      return { svg: `<svg id="${id}" viewBox="0 0 300 120"><rect width="300" height="120"/></svg>` };
    },
  };
  const { t, createEl } = createDiagramHarness({ mermaidImpl: mockMermaid });

  // Syntax error degrades cleanly to source with concise banner
  const errHost = createEl('div', 'err-host');
  errHost.innerHTML = t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  BROKEN --> <script>\n```');
  await t.hydrateMarkdownDiagrams(errHost);
  const errCard = errHost.querySelector('[data-md-diagram-card="1"]');
  assert.equal(errCard.dataset.mdDiagramState, 'error');
  assert.equal(errCard.querySelector('.md-diagram-source').classList.contains('hidden'), false);
  assert.equal(errCard.querySelector('.md-diagram-stage').classList.contains('hidden'), true);
  assert.match(errCard.querySelector('.md-diagram-error').innerHTML, /Parse error/);

  // Oversize block (>32 KB) degrades without calling mermaid.render
  const callsBeforeOversize = callCount;
  const huge = 'flowchart TD\n' + '  A --> B\n'.repeat(4000);
  assert.ok(huge.length > t.MAX_MERMAID_SOURCE_CHARS);
  const bigHtml = t.feRenderMarkdownSafe(`\`\`\`mermaid\n${huge}\n\`\`\``);
  assert.match(bigHtml, /data-md-diagram-state="oversize"/);
  assert.equal(callCount, callsBeforeOversize);

  // Per-container cap (>40 diagrams) degrades excess cards to limit state
  const manyBlocks = Array.from({ length: t.MAX_MERMAID_DIAGRAMS_PER_CONTAINER + 2 }, (_, i) =>
    `\`\`\`mermaid\nflowchart TD\n  N${i} --> M${i}\n\`\`\``
  ).join('\n\n');
  const manyHost = createEl('div', 'many-host');
  manyHost.innerHTML = t.feRenderMarkdownSafe(manyBlocks);
  await t.hydrateMarkdownDiagrams(manyHost);
  const manyCards = manyHost.querySelectorAll('[data-md-diagram-card="1"]');
  assert.equal(manyCards.at(-1).dataset.mdDiagramState, 'limit');

  // Stale hydration guard discards late render after container refresh
  const raceHost = createEl('div', 'race-host');
  raceHost.innerHTML = t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  SLOW --> END\n```');
  const firstRun = t.hydrateMarkdownDiagrams(raceHost);
  await slowStarted;
  raceHost.innerHTML = t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  NEW --> END\n```');
  const secondRun = t.hydrateMarkdownDiagrams(raceHost);
  resolveSlow();
  await Promise.all([firstRun, secondRun]);
  const finalCard = raceHost.querySelector('[data-md-diagram-card="1"]');
  assert.equal(finalCard.dataset.mdDiagramState, 'rendered');
  assert.match(finalCard.querySelector('.md-diagram-raw-code').textContent, /NEW --> END/);
});

test('zoom lightbox modal lifecycle, controls, SVG download, Escape z-order, and all Markdown surfaces work', async () => {
  const mockMermaid = {
    initialize() {},
    async render(id) {
      return { svg: `<svg id="${id}" viewBox="0 0 800 400"><rect width="800" height="400"/></svg>` };
    },
  };
  const { t, domById, createEl, createdDownloads, blobRegistry, dispatchDocClick, dispatchDocKeydown } =
    createDiagramHarness({ mermaidImpl: mockMermaid });

  const host = createEl('div', 'zoom-host');
  host.innerHTML = t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  A --> B\n```');
  await t.hydrateMarkdownDiagrams(host);
  const card = host.querySelector('[data-md-diagram-card="1"]');
  const key = card.dataset.mdDiagramKey;

  // Simulate previous scroll offset before opening
  domById.get('md-dz-body').scrollTop = 320;
  domById.get('ws-file-preview-modal').classList.remove('hidden');
  t.openMdDiagramZoomModal({ key, kindLabel: '流程图', source: 'flowchart TD\n  A --> B' });
  assert.equal(domById.get('md-diagram-zoom-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('md-dz-body').scrollTop, 0, 'opening zoom modal must reset scrollTop');
  assert.equal(domById.get('md-dz-zoom-label').textContent, '适应');

  // Zoom in -> 125%, reset -> 100%, fit -> 适应
  domById.get('md-dz-zoom-in').click();
  assert.equal(domById.get('md-dz-zoom-label').textContent, '125%');
  domById.get('md-dz-zoom-reset').click();
  assert.equal(domById.get('md-dz-zoom-label').textContent, '100%');
  domById.get('md-dz-zoom-fit').click();
  assert.equal(domById.get('md-dz-zoom-label').textContent, '适应');

  // Download SVG exports image/svg+xml blob
  domById.get('md-dz-download-svg').click();
  assert.equal(createdDownloads.length, 1);
  assert.equal(createdDownloads[0].download, 'taskflow-diagram.svg');
  assert.equal(blobRegistry.get(createdDownloads[0].href).type, 'image/svg+xml;charset=utf-8');

  // Toggle Source inside zoom modal
  domById.get('md-dz-mode-source').click();
  assert.equal(domById.get('md-dz-source').classList.contains('hidden'), false);
  assert.equal(domById.get('md-dz-stage').classList.contains('hidden'), true);

  // Escape closes md-diagram-zoom-modal BEFORE underlying ws-file-preview-modal
  await dispatchDocKeydown('Escape');
  assert.equal(domById.get('md-diagram-zoom-modal').classList.contains('hidden'), true);
  assert.equal(domById.get('ws-file-preview-modal').classList.contains('hidden'), false);
  assert.equal(domById.get('md-dz-stage').innerHTML, '', 'close cleanup must clear zoom stage SVG');

  // Live Console turn card emits diagram card markup
  t.state.liveConsole = {
    open: true,
    wsId: 'WS-1',
    channel: 'acp',
    sessionKey: 'main',
    sessionKeys: ['main'],
    agentProfile: 'agy',
    turnsBySession: { main: { turnOrder: [1], turns: {} } },
    executions: [],
    _openThoughts: {},
    _openSysCtx: {},
    _openHarvest: {},
  };
  const cardHtml = t.renderAcpTurnCard({
    turnIndex: 1,
    completed: true,
    userText: 'draw sequence diagram',
    assistantText: '```\n' + SCREENSHOT_SEQ_DIAGRAM + '\n```',
    execIds: [],
    planEntries: [],
  });
  assert.match(cardHtml, /data-md-diagram-card="1"/);
  assert.match(cardHtml, /◇ 时序图/);

  // Supplemental MD Preview Modal hydrates Mermaid
  t.openMdPreview('docs/demo.md', '```mermaid\nflowchart TD\n  M1 --> M2\n```');
  await new Promise(r => setTimeout(r, 20));
  assert.equal(
    domById.get('md-preview-rendered').querySelector('[data-md-diagram-card="1"]').dataset.mdDiagramState,
    'rendered'
  );

  // Context Drawer MD Preview hydrates Mermaid
  await t.openContextDrawer('WS-1', 'docs/arch.md');
  await new Promise(r => setTimeout(r, 20));
  assert.equal(
    domById.get('ctx-drawer-body').querySelector('[data-md-diagram-card="1"]').dataset.mdDiagramState,
    'rendered'
  );

  // Quick File Preview modal hydrates Mermaid
  t.qfpState.open = true;
  t.qfpState.wsId = 'WS-1';
  t.qfpState.path = 'docs/arch.md';
  t.qfpState.mdViewMode = 'rendered';
  t.qfpState.contentData = { path: 'docs/arch.md', size_bytes: 100, truncated: false, content: '```mermaid\nflowchart LR\n  Q1 --> Q2\n```' };
  t.renderQuickFilePreview();
  await new Promise(r => setTimeout(r, 20));
  assert.equal(
    domById.get('qfp-body').querySelector('[data-md-diagram-card="1"]').dataset.mdDiagramState,
    'rendered'
  );

  // Click diagram retry after simulated load failure works when mermaid becomes available
  const failHarness = createDiagramHarness({ mermaidImpl: null });
  const retryHost = failHarness.createEl('div', 'retry-host');
  retryHost.innerHTML = failHarness.t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  R1 --> R2\n```');
  // In harness headEl exists, simulate script error to trigger retryable failure banner
  const hydrateP = failHarness.t.hydrateMarkdownDiagrams(retryHost);
  await Promise.resolve();
  const injectedScript = failHarness.headEl.querySelector('[data-taskflow-mermaid-loader="1"]');
  assert.ok(injectedScript, 'lazy loader should inject ./vendor/mermaid.min.js script tag');
  assert.equal(injectedScript.src, './vendor/mermaid.min.js');
  injectedScript.dispatch('error');
  await hydrateP;
  const retryCard = retryHost.querySelector('[data-md-diagram-card="1"]');
  assert.equal(retryCard.dataset.mdDiagramState, 'error');
  assert.ok(retryCard.querySelector('[data-action="md-diagram-retry"]'), 'load failure must offer retry button');
  void dispatchDocClick;
});

test('RCY-8DF16CCC1111 F-01: Mermaid secure whitelist locks theme config and SVG/CSS sanitizer blocks escapes & XSS', () => {
  let initCfg = null;
  const { t } = createDiagramHarness({
    mermaidImpl: {
      initialize(cfg) { initCfg = cfg; },
      async render() { return { svg: '' }; },
    },
  });
  t.initMermaidIfNeeded({ initialize(cfg) { initCfg = cfg; }, async render() { return { svg: '' }; } });
  assert.ok(Array.isArray(initCfg?.secure), 'mermaid.initialize must specify secure array');
  for (const key of ['themeCSS', 'fontFamily', 'altFontFamily', 'themeVariables', 'securityLevel']) {
    assert.ok(initCfg.secure.includes(key), `secure array must lock ${key}`);
  }

  // Fallback sanitizer defeats nested tag reconstruction, slash separators, `>` in quotes, SMIL tags,
  // encoded javascript:/data:image/svg+xml URIs, external image URLs, and CSS comment/import smuggling.
  const hostileSvg = [
    '<svg id="tf-mmd-7" viewBox="0 0 400 200">',
    '<style>/*{*/ } body { display: none !important; } .x { /* } */</style>',
    '<style>',
    '@import url("https://evil.example/leak.css");',
    'body { background: url(https://evil.example/bg.png); }',
    '#tf-mmd-7 .actor { fill: #eef2ff; background-image: url("https://evil.example/x.png"); stroke: #6366f1; }',
    '#tf-mmd-7 .bad { behavior: url(#x); color: expression(alert(1)); }',
    '#tf-mmd-7 .ok { fill: url(#local-grad); }',
    '</style>',
    '<scr<script>evil</script>ipt>alert(1)</scr<script>x</script>ipt>',
    `<g/on${'load'}=alert(2) title="a>b" on${'click'}="alert(3)">`,
    '<animate attributeName="href" values="javascript:alert(4)" />',
    '<set attributeName="onmouseover" to="alert(5)" />',
    '<animateMotion path="M0,0 L10,10" />',
    '<animateTransform type="rotate" />',
    '<image href="https://tracker.evil/pixel.png" width="10" height="10" />',
    '<a href="&#x6a;avascript:alert(6)" xlink:href="data:image/svg+xml,<svg/>"><text>bad</text></a>',
    '<a href="https://example.com/docs" style="color:#4f46e5;background:url(https://evil.example/s.png)"><text>ok</text></a>',
    '</g>',
    '</svg>',
  ].join('');
  const cleaned = t.sanitizeMermaidSvg(hostileSvg, 'tf-mmd-7');
  assert.equal(/<script/i.test(cleaned), false);
  assert.equal(/<animate/i.test(cleaned), false);
  assert.equal(/<set\b/i.test(cleaned), false);
  assert.equal(/alert\(/i.test(cleaned), false);
  assert.equal(/evil\.example/i.test(cleaned), false);
  assert.equal(/tracker\.evil/i.test(cleaned), false);
  assert.equal(/@import/i.test(cleaned), false);
  assert.equal(/display:\s*none/i.test(cleaned), false);
  assert.equal(/body\s*\{/i.test(cleaned), false);
  assert.equal(/expression\(/i.test(cleaned), false);
  assert.equal(/behavior:/i.test(cleaned), false);
  assert.equal(/javascript:/i.test(cleaned), false);
  assert.equal(/data:image\/svg\+xml/i.test(cleaned), false);
  assert.equal(/\bon(?:load|click)\s*=/i.test(cleaned), false);
  assert.match(cleaned, /#tf-mmd-7 \.actor \{ fill: #eef2ff; stroke: #6366f1; \}/);
  assert.match(cleaned, /#tf-mmd-7 \.ok \{ fill: url\(#local-grad\); \}/);
  assert.match(cleaned, /href="https:\/\/example\.com\/docs"/);
  assert.match(cleaned, /style="color:#4f46e5"/);

  // Verify fail-closed CSS sanitizer returns empty string when rootId is missing.
  assert.equal(t.sanitizeMermaidStyleCss('body { display: none; }', ''), '');
  assert.equal(t.sanitizeMermaidStyleCss('#other .x { fill: red; }', 'tf-mmd-7'), '');

  // Verify browser DOMParser + XMLSerializer primary path cleans DOM tree and <style>.
  class MockAttr {
    constructor(name, value) { this.name = name; this.value = value; }
  }
  class MockNode {
    constructor(nodeType, tagName, attrs = {}, textContent = '') {
      this.nodeType = nodeType;
      this.tagName = tagName;
      this.localName = tagName ? tagName.toLowerCase() : '';
      this.attributes = Object.entries(attrs).map(([k, v]) => new MockAttr(k, v));
      this.childNodes = [];
      this.parentNode = null;
      this.textContent = textContent;
    }
    appendChild(n) { n.parentNode = this; this.childNodes.push(n); }
    removeChild(n) { this.childNodes = this.childNodes.filter(x => x !== n); n.parentNode = null; }
    getAttribute(k) { return this.attributes.find(a => a.name === k)?.value ?? null; }
    setAttribute(k, v) {
      const ex = this.attributes.find(a => a.name === k);
      if (ex) ex.value = String(v);
      else this.attributes.push(new MockAttr(k, String(v)));
    }
    removeAttribute(k) { this.attributes = this.attributes.filter(a => a.name !== k); }
  }
  const serializeNode = n => {
    if (n.nodeType !== 1) return '';
    const attrsStr = n.attributes.map(a => ` ${a.name}="${a.value}"`).join('');
    const body = n.childNodes.length ? n.childNodes.map(serializeNode).join('') : n.textContent;
    return `<${n.localName}${attrsStr}>${body}</${n.localName}>`;
  };
  const vmSandboxDoc = (() => {
    const svgRoot = new MockNode(1, 'svg', { id: 'tf-mmd-9', [`on${'load'}`]: 'alert(1)' });
    const badStyle = new MockNode(1, 'style', {}, '/*{*/ } body { display: none; } #tf-mmd-9 .actor { fill: #eef2ff; }');
    const badAnimate = new MockNode(1, 'animate', { attributeName: 'href', values: 'javascript:alert(2)' });
    const commentNode = new MockNode(8, '', {}, 'hidden comment');
    const linkNode = new MockNode(1, 'image', { href: 'https://evil.example/img.png' });
    svgRoot.appendChild(badStyle);
    svgRoot.appendChild(badAnimate);
    svgRoot.appendChild(commentNode);
    svgRoot.appendChild(linkNode);
    return svgRoot;
  })();
  // Directly exercise DOMParser branch inside a dedicated VM context extracted from app.js.
  let usedDomParserInVm = false;
  const domCtx = {
    DOMParser: class {
      parseFromString() {
        usedDomParserInVm = true;
        return { documentElement: vmSandboxDoc, querySelector: () => null };
      }
    },
    XMLSerializer: class {
      serializeToString(el) { return serializeNode(el); }
    },
    Array,
    Set,
    String,
    Number,
    Boolean,
    RegExp,
    Math,
    Object,
    Map,
    encodeURIComponent,
    decodeURIComponent,
    console,
    setTimeout,
    clearTimeout,
    setInterval: () => 0,
    clearInterval: () => {},
    requestAnimationFrame: cb => { cb(); return 1; },
    cancelAnimationFrame: () => {},
    performance: { now: () => Date.now() },
    Date,
    JSON,
    Promise,
    Error,
    localStorage: { getItem: () => null, setItem: () => {}, removeItem: () => {} },
    navigator: { clipboard: { async writeText() {} } },
    EventSource: class { close() {} },
    fetch: async () => ({ ok: true, json: async () => ({}) }),
    document: { head: null, body: null, documentElement: null, createElement: () => ({ addEventListener() {}, setAttribute() {}, classList: { add() {}, remove() {}, toggle() {}, contains: () => false } }), getElementById: () => null, querySelector: () => null, querySelectorAll: () => [], addEventListener() {} },
    Event: class { constructor(ty) { this.type = ty; } },
    TaskFlowApiClient: class { async listWorkspaces() { return []; } async listNodes() { return []; } async listMigrations() { return []; } async listSharedResources() { return []; } async listCredentials() { return []; } async listDrafts() { return { items: [], counts: {} }; } async getUpdateStatus() { return { nodes: [], jobs: [] }; } },
  };
  domCtx.window = domCtx;
  domCtx.addEventListener = () => {};
  domCtx.scrollTo = () => {};
  domCtx.location = { hash: '' };
  domCtx.history = { replaceState() {}, pushState() {} };
  vm.createContext(domCtx);
  vm.runInContext(draftsCodeRaw.replace(/export\s+function\s+initDraftsModule/, 'function initDraftsModule'), domCtx);
  vm.runInContext(
    appCodeRaw.replace(/^\s*import\s+.*?;?\s*$/gm, '').concat('\n;globalThis.__domSanitize = sanitizeMermaidSvg;\n'),
    domCtx
  );
  const domCleaned = domCtx.__domSanitize('<svg id="tf-mmd-9"></svg>', 'tf-mmd-9');
  assert.equal(usedDomParserInVm, true, 'browser DOMParser path must be used when available');
  assert.equal(/onload/i.test(domCleaned), false);
  assert.equal(/<animate/i.test(domCleaned), false);
  assert.equal(/evil\.example/i.test(domCleaned), false);
  assert.equal(/display:\s*none/i.test(domCleaned), false);
  assert.match(domCleaned, /#tf-mmd-9 \.actor \{ fill: #eef2ff; \}/);
});

test('RCY-8DF16CCC1111 F-02: scopeMermaidSvgIds isolates unprefixed Mermaid 11 markers and local IDs across cards and zoom modal', async () => {
  const realStyleSeqSvg = id =>
    `<svg id="${id}" viewBox="0 0 800 320">` +
    `<style>#${id} .actor{fill:#eef2ff} #${id} #arrowhead path{fill:#334155} #${id} #filled-head-control{fill:#4f46e5} #global-leak{display:none}</style>` +
    `<defs>` +
    `<marker id="arrowhead"><path d="M0,0 L10,5 L0,10 z"/></marker>` +
    `<marker id="crosshead"><path d="M0,0 L10,10"/></marker>` +
    `<marker id="filled-head"><path d="M0,0 L8,4 L0,8 z"/></marker>` +
    `<marker id="filled-head-control"><path d="M0,0 L8,4 L0,8 z"/></marker>` +
    `<marker id="sequencenumber"><circle r="4"/></marker>` +
    `<marker id="arrowend"><path d="M0,0 L6,3 L0,6 z"/></marker>` +
    `<marker id="dependencyEnd"><path d="M0,0 L6,3 L0,6 z"/></marker>` +
    `<linearGradient id="grad1"></linearGradient>` +
    `</defs>` +
    `<line marker-end="url(#arrowhead)" marker-start="url('#filled-head')" stroke="url(#filled-head-control)"/>` +
    `<line marker-end="url(#crosshead)" marker-start="url(#arrowend)"/>` +
    `<path marker-end="url(#dependencyEnd)" marker-start="url(#sequencenumber)"/>` +
    `<use href="#grad1" xlink:href="#grad1"/>` +
    `<text id="lbl1">A</text><text id="lbl2">B</text>` +
    `<g aria-labelledby="lbl1 lbl2" aria-describedby="lbl2"></g>` +
    `</svg>`;

  const mockMermaid = {
    initialize() {},
    async render(id) {
      return { svg: realStyleSeqSvg(id) };
    },
  };
  const { t, domById, createEl } = createDiagramHarness({ mermaidImpl: mockMermaid });

  // Also ensure tf-mmd-1 replacement never corrupts tf-mmd-10.
  const boundaryChecked = t.scopeMermaidSvgIds('<svg id="tf-mmd-1"><g id="tf-mmd-10-node"></g></svg>', 'tf-mmd-1', 'tf-mmd-1-i9');
  assert.match(boundaryChecked, /id="tf-mmd-1-i9"/);
  assert.match(boundaryChecked, /id="tf-mmd-1-i9-tf-mmd-10-node"/);

  const md = [
    '```mermaid',
    'sequenceDiagram',
    '  U->>P: first',
    '```',
    '',
    '```mermaid',
    'sequenceDiagram',
    '  U->>P: first',
    '```',
  ].join('\n');
  const host = createEl('div', 'marker-host');
  host.innerHTML = t.feRenderMarkdownSafe(md);
  await t.hydrateMarkdownDiagrams(host);
  const cards = host.querySelectorAll('[data-md-diagram-card="1"]');
  const svg1 = cards[0].querySelector('.md-diagram-svg').innerHTML;
  const svg2 = cards[1].querySelector('.md-diagram-svg').innerHTML;

  t.openMdDiagramZoomModal({ key: cards[0].dataset.mdDiagramKey, kindLabel: '时序图', source: 'sequenceDiagram\n  U->>P: first' });
  const zoomSvg = domById.get('md-dz-stage').innerHTML;

  for (const name of ['arrowhead', 'crosshead', 'filled-head', 'filled-head-control', 'sequencenumber', 'arrowend', 'dependencyEnd']) {
    assert.equal(svg1.includes(`id="${name}"`), false, `svg1 must not retain unprefixed id="${name}"`);
    assert.equal(svg2.includes(`id="${name}"`), false, `svg2 must not retain unprefixed id="${name}"`);
    assert.equal(zoomSvg.includes(`id="${name}"`), false, `zoomSvg must not retain unprefixed id="${name}"`);
  }

  const root1 = /id="(tf-mmd-\d+-i\d+)"/.exec(svg1)?.[1];
  const root2 = /id="(tf-mmd-\d+-i\d+)"/.exec(svg2)?.[1];
  const rootZ = /id="(tf-mmd-\d+-zoom-\d+)"/.exec(zoomSvg)?.[1];
  assert.ok(root1 && root2 && rootZ && root1 !== root2 && root1 !== rootZ && root2 !== rootZ);

  assert.ok(svg1.includes(`id="${root1}-arrowhead"`));
  assert.ok(svg1.includes(`marker-end="url(#${root1}-arrowhead)"`));
  assert.ok(svg1.includes(`marker-start="url('#${root1}-filled-head')"`));
  assert.ok(svg1.includes(`stroke="url(#${root1}-filled-head-control)"`));
  assert.ok(svg1.includes(`#${root1} #${root1}-arrowhead path`));
  assert.ok(svg1.includes(`#${root1} #${root1}-filled-head-control { fill:#4f46e5; }`));
  assert.equal(svg1.includes('global-leak'), false);
  assert.ok(svg1.includes(`href="#${root1}-grad1"`));
  assert.ok(svg1.includes(`xlink:href="#${root1}-grad1"`));
  assert.ok(svg1.includes(`aria-labelledby="${root1}-lbl1 ${root1}-lbl2"`));
  assert.ok(svg1.includes(`aria-describedby="${root1}-lbl2"`));
  assert.ok(svg2.includes(`marker-end="url(#${root2}-arrowhead)"`));
  assert.ok(zoomSvg.includes(`marker-end="url(#${rootZ}-arrowhead)"`));
});

test('RCY-8DF16CCC1111 F-03: re-entrant hydration avoids livelock, coalesces inflight renders, and caches deterministic errors only', async () => {
  let resolveSlow = null;
  let slowStartedNotify = null;
  const slowStarted = new Promise(r => { slowStartedNotify = r; });
  let slowCalls = 0;
  let syntaxCalls = 0;
  let transientCalls = 0;
  let failTransientOnce = true;

  const mockMermaid = {
    initialize() {},
    async render(id, source) {
      if (source.includes('LIVE_SLOW')) {
        slowCalls++;
        slowStartedNotify();
        await new Promise(resolve => { resolveSlow = resolve; });
        return { svg: `<svg id="${id}" viewBox="0 0 300 120"><rect width="300" height="120"/></svg>` };
      }
      if (source.includes('BAD_SYNTAX')) {
        syntaxCalls++;
        throw new Error('Parse error on line 2: invalid syntax');
      }
      if (source.includes('TRANSIENT_ENGINE')) {
        transientCalls++;
        if (failTransientOnce) {
          failTransientOnce = false;
          throw new Error('流程图渲染引擎加载超时');
        }
        return { svg: `<svg id="${id}" viewBox="0 0 260 100"><rect width="260" height="100"/></svg>` };
      }
      return { svg: `<svg id="${id}" viewBox="0 0 200 100"><rect width="200" height="100"/></svg>` };
    },
  };
  const { t, createEl, dispatchDocClick } = createDiagramHarness({ mermaidImpl: mockMermaid });

  // 1. Re-entrant hydrateMarkdownDiagrams during in-flight render (simulating 80ms SSE ticks)
  // must mark card "hydrating", must NOT cancel the first render, and must coalesce inflight calls.
  const host = createEl('div', 'live-host');
  host.innerHTML = t.feRenderMarkdownSafe('```mermaid\nflowchart TD\n  LIVE_SLOW --> OK\n```');
  const p1 = t.hydrateMarkdownDiagrams(host);
  const card = host.querySelector('[data-md-diagram-card="1"]');
  assert.equal(card.dataset.mdDiagramState, 'hydrating', 'card must synchronously transition to hydrating');
  await slowStarted;

  // Simulate multiple SSE re-entries AND a second direct render call for same source
  const p2 = t.hydrateMarkdownDiagrams(host);
  const p3 = t.hydrateMarkdownDiagrams(host);
  const coalesced = t.renderMermaidSourceSerialized('flowchart TD\n  LIVE_SLOW --> OK');
  resolveSlow();
  await Promise.all([p1, p2, p3, coalesced]);

  assert.equal(slowCalls, 1, 're-entrant hydration and concurrent callers must coalesce into 1 render');
  assert.equal(card.dataset.mdDiagramState, 'rendered', 're-entry must not livelock/cancel valid in-flight render');
  assert.equal(t.mdDiagramInflight.size, 0, 'inflight map must clear after settle');

  // 2. Deterministic syntax error is cached: re-render emits stable error card without re-running mermaid.render.
  const errMd = '```mermaid\nflowchart TD\n  BAD_SYNTAX --> X\n```';
  const errHost = createEl('div', 'err-cache-host');
  errHost.innerHTML = t.feRenderMarkdownSafe(errMd);
  await t.hydrateMarkdownDiagrams(errHost);
  assert.equal(syntaxCalls, 1);
  assert.equal(errHost.querySelector('[data-md-diagram-card="1"]').dataset.mdDiagramState, 'error');

  const rerenderedErrHtml = t.feRenderMarkdownSafe(errMd);
  assert.match(rerenderedErrHtml, /data-md-diagram-state="error"/);
  assert.match(rerenderedErrHtml, /Parse error on line 2/);
  errHost.innerHTML = rerenderedErrHtml;
  await t.hydrateMarkdownDiagrams(errHost);
  assert.equal(syntaxCalls, 1, 'cached deterministic syntax error must not re-enter mermaid.render');

  // 3. Transient loader/timeout errors are NOT cached and remain retryable via md-diagram-retry.
  const retryMd = '```mermaid\nflowchart TD\n  TRANSIENT_ENGINE --> OK\n```';
  const retryHost = createEl('div', 'retry-only-host');
  retryHost.innerHTML = t.feRenderMarkdownSafe(retryMd);
  await t.hydrateMarkdownDiagrams(retryHost);
  assert.equal(transientCalls, 1);
  const retryCard = retryHost.querySelector('[data-md-diagram-card="1"]');
  assert.equal(retryCard.dataset.mdDiagramState, 'error');
  assert.equal(t.mdDiagramErrorCache.has(retryCard.dataset.mdDiagramKey), false, 'retryable timeout error must not be cached');

  const retryBtn = retryCard.querySelector('[data-action="md-diagram-retry"]');
  assert.ok(retryBtn, 'retry button must be shown for transient loader/timeout failure');
  await dispatchDocClick(retryBtn);
  await new Promise(r => setTimeout(r, 25));
  assert.equal(transientCalls, 2);
  assert.equal(retryCard.dataset.mdDiagramState, 'rendered');
});
