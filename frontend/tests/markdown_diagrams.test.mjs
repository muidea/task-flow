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
        this._innerHTML = String(html ?? '');
        this.children = [];
        parseChildrenInto(this, this._innerHTML);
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
      '\n;globalThis.__test = { state, draftsMod, feRenderMarkdownSafe, hydrateMarkdownDiagrams, detectMermaidDiagramKind, sanitizeMermaidSvg, scopeMermaidSvgIds, openMdDiagramZoomModal, mdDiagramSvgCache, mdDiagramSourceByKey, mdDiagramViewModeByKey, mdDiagramZoomState, openModal, closeModal, openMdPreview, openContextDrawer, renderAcpTurnCard, renderQuickFilePreview, qfpState, MAX_MERMAID_SOURCE_CHARS, MAX_MERMAID_DIAGRAMS_PER_CONTAINER };\n'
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
