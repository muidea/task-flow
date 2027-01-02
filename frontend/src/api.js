/**
 * TaskFlow v2.0 RESTful API Client
 * Connects to the Rust + modorch Control Plane (`taskflow-control`).
 */
const ADMIN_TOKEN_STORAGE_KEY = 'taskflow_admin_token';

export class TaskFlowApiClient {
  constructor(baseUrl) {
    this.baseUrl = (baseUrl || TaskFlowApiClient.defaultBaseUrl()).replace(/\/+$/, '');
    this.adminToken = TaskFlowApiClient.loadStoredToken();
    this.onAuthRequired = null;
  }

  static defaultBaseUrl() {
    if (
      typeof window !== 'undefined' &&
      window.location &&
      (window.location.protocol === 'http:' || window.location.protocol === 'https:')
    ) {
      return `${window.location.origin}/api/v1`;
    }
    return 'http://127.0.0.1:8080/api/v1';
  }

  static loadStoredToken() {
    try {
      if (typeof window !== 'undefined' && window.localStorage) {
        return window.localStorage.getItem(ADMIN_TOKEN_STORAGE_KEY) || '';
      }
    } catch (_) {}
    return '';
  }

  setBaseUrl(url) {
    this.baseUrl = url.replace(/\/+$/, '');
  }

  setAdminToken(token) {
    this.adminToken = String(token || '').trim();
    try {
      if (typeof window !== 'undefined' && window.localStorage) {
        if (this.adminToken) {
          window.localStorage.setItem(ADMIN_TOKEN_STORAGE_KEY, this.adminToken);
        } else {
          window.localStorage.removeItem(ADMIN_TOKEN_STORAGE_KEY);
        }
      }
    } catch (_) {}
  }

  getAdminToken() {
    return this.adminToken || '';
  }

  async _request(path, options = {}) {
    const headers = {
      'Content-Type': 'application/json',
      ...(options.headers || {}),
    };
    if (this.adminToken && !headers.Authorization) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }

    const res = await fetch(`${this.baseUrl}${path}`, {
      ...options,
      headers,
    });
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      let parsedBody = null;
      try {
        const body = await res.json();
        parsedBody = body;
        if (body && body.code && body.message) {
          msg = `[${body.code}] ${body.message}`;
        } else if (body && body.message) {
          msg = body.message;
        }
      } catch (_) {}
      const err = new Error(msg);
      err.status = res.status;
      err.body = parsedBody;
      throw err;
    }
    if (res.status === 204) return null;
    return res.json();
  }

  getAuthStatus() {
    return this._request('/auth/status');
  }

  getOverview() {
    return this._request('/overview');
  }

  getNodes() {
    return this._request('/nodes');
  }

  createNode(payload) {
    return this._request('/nodes', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchNode(nodeId, payload) {
    return this._request(`/nodes/${encodeURIComponent(nodeId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  deleteNode(nodeId) {
    return this._request(`/nodes/${encodeURIComponent(nodeId)}`, {
      method: 'DELETE',
    });
  }

  getWorkspaces(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, v);
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/workspaces${suffix}`);
  }

  createWorkspace(payload, requestId = null) {
    const headers = requestId ? { 'X-Request-Id': requestId } : {};
    return this._request('/workspaces', {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
    });
  }

  getWorkspaceDetail(wsId, { compact = false } = {}) {
    const qs = compact ? '?compact=true' : '';
    return this._request(`/workspaces/${encodeURIComponent(wsId)}${qs}`);
  }

  getTaskItem(itemId) {
    return this._request(`/items/${encodeURIComponent(itemId)}`);
  }

  patchWorkspace(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  deleteWorkspace(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}`, {
      method: 'DELETE',
    });
  }

  postWorkspaceAction(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/actions`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  migrateWorkspace(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/migrate`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getWorkspaceStates(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/states`);
  }

  getWorkspaceContext(wsId, file = null, opts = {}) {
    const qs = new URLSearchParams();
    if (file) qs.set('file', String(file));
    if (opts && opts.includeOutcomes === false) qs.set('include_outcomes', 'false');
    if (opts && opts.outcomesLimit !== null && opts.outcomesLimit !== undefined && Number(opts.outcomesLimit) > 0) {
      qs.set('outcomes_limit', String(Math.floor(Number(opts.outcomesLimit))));
    }
    const qstr = qs.toString();
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context${qstr ? `?${qstr}` : ''}`);
  }

  upsertWorkspaceContextFiles(wsId, files) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context/files`, {
      method: 'POST',
      body: JSON.stringify({ files }),
    });
  }

  deleteWorkspaceContextFile(wsId, path) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/context/files?path=${encodeURIComponent(path)}`,
      {
        method: 'DELETE',
      }
    );
  }

  getWorkspaceRuntime(wsId, tailLines = 200) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/runtime?tail_lines=${encodeURIComponent(tailLines)}`
    );
  }

  getWorkspaceAcpProfileOptions(wsId, agentProfile, { force = false } = {}) {
    const qs = new URLSearchParams();
    if (agentProfile) qs.set('agent_profile', String(agentProfile));
    if (force) qs.set('force', 'true');
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/acp-profile-options?${qs.toString()}`
    );
  }

  issueStreamTicket(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/stream-ticket`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  }

  buildStreamUrl(wsId, ticket, sinceSeq = 0) {
    const qs = new URLSearchParams();
    if (ticket) qs.set('ticket', ticket);
    if (sinceSeq && sinceSeq > 0) qs.set('since_seq', String(sinceSeq));
    return `${this.baseUrl}/workspaces/${encodeURIComponent(wsId)}/stream?${qs.toString()}`;
  }

  sendWorkspaceInput(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/input`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getClusterAgentProfiles() {
    return this._request('/agent-profiles');
  }

  refreshNodeProfiles(nodeId, payload = { force: true }) {
    return this._request(`/nodes/${encodeURIComponent(nodeId)}/profiles/refresh`, {
      method: 'POST',
      body: JSON.stringify(payload || { force: true }),
    });
  }

  submitWorkspaceTurn(wsId, payload, reqOpts = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/turns`, {
      method: 'POST',
      body: JSON.stringify(payload),
      ...(reqOpts && reqOpts.signal ? { signal: reqOpts.signal } : {}),
    });
  }

  reclaimWorkspaceSubsessions(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/subsessions/reclaim`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  reviewManagedSubsession(wsId, subId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/subsessions/${encodeURIComponent(subId)}/review`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  uploadWorkspaceChatAttachments(wsId, formData) {
    return this._requestRawForm(`/workspaces/${encodeURIComponent(wsId)}/chat-attachments`, formData, 'POST');
  }

  getWorkspaceSessionHistory(wsId, sessionKey, { coalesceChunks = true, maxTurns = null, beforeSeq = null, beforeCursor = null, compactTools = false } = {}) {
    const qs = new URLSearchParams();
    if (coalesceChunks) qs.set('coalesce_chunks', 'true');
    if (maxTurns !== null && maxTurns !== undefined && Number(maxTurns) > 0) {
      qs.set('max_turns', String(Math.floor(Number(maxTurns))));
    }
    if (beforeCursor) {
      qs.set('before_cursor', String(beforeCursor));
    } else if (beforeSeq !== null && beforeSeq !== undefined && Number(beforeSeq) > 0) {
      qs.set('before_seq', String(Math.floor(Number(beforeSeq))));
    }
    if (compactTools) qs.set('compact_tools', 'true');
    const qstr = qs.toString();
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/sessions/${encodeURIComponent(sessionKey)}/history${qstr ? `?${qstr}` : ''}`
    );
  }

  getWorkTasks(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/tasks`);
  }

  createWorkTask(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/tasks`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchWorkTask(taskId, payload) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  deleteWorkTask(taskId) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}`, {
      method: 'DELETE',
    });
  }

  getTaskItems(wsId, taskId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/tasks/${encodeURIComponent(taskId)}/items`
    );
  }

  createTaskItem(wsId, taskId, payload) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/tasks/${encodeURIComponent(taskId)}/items`,
      {
        method: 'POST',
        body: JSON.stringify(payload),
      }
    );
  }

  patchTaskItem(itemId, payload) {
    return this._request(`/items/${encodeURIComponent(itemId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  deleteTaskItem(itemId) {
    return this._request(`/items/${encodeURIComponent(itemId)}`, {
      method: 'DELETE',
    });
  }

  postTaskItemAction(itemId, payload) {
    return this._request(`/items/${encodeURIComponent(itemId)}/actions`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getMigrations() {
    return this._request('/migrations');
  }

  getUpdateStatus() {
    return this._request('/updates/status');
  }

  checkUpdates(payload = {}) {
    return this._request('/updates/check', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  triggerControlUpdate(payload = {}) {
    return this._request('/updates/control/apply', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  triggerNodeUpdate(nodeId, payload = {}) {
    return this._request(`/updates/nodes/${encodeURIComponent(nodeId)}/apply`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  prestageNodeUpdate(nodeId, payload = {}) {
    return this._request(`/updates/nodes/${encodeURIComponent(nodeId)}/prestage`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  triggerBatchNodeUpdate(payload = {}) {
    return this._request('/updates/nodes/batch-apply', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  batchPrestageNodeUpdates(payload = {}) {
    return this._request('/updates/nodes/batch-prestage', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  async getHealthz(timeoutMs = 5000) {
    const root = this.baseUrl.replace(/\/api\/v1$/, '');
    const hasAbort = typeof AbortController === 'function' && typeof setTimeout === 'function';
    const ctrl = hasAbort ? new AbortController() : null;
    const timer = ctrl && timeoutMs > 0 ? setTimeout(() => ctrl.abort(), timeoutMs) : null;
    try {
      const r = await fetch(`${root}/healthz`, {
        method: 'GET',
        cache: 'no-store',
        ...(ctrl ? { signal: ctrl.signal } : {}),
      });
      if (!r.ok) throw new Error(`HTTP ${r.status}`);
      return await r.json();
    } finally {
      if (timer !== null && typeof clearTimeout === 'function') {
        clearTimeout(timer);
      }
    }
  }

  cancelUpdateJob(jobId, payload = {}) {
    return this._request(`/updates/jobs/${encodeURIComponent(jobId)}/cancel`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getUpdateRollouts(limit = 20) {
    return this._request(`/updates/rollouts?limit=${encodeURIComponent(limit)}`);
  }

  getUpdateRollout(rolloutId) {
    return this._request(`/updates/rollouts/${encodeURIComponent(rolloutId)}`);
  }

  cancelUpdateRollout(rolloutId) {
    return this._request(`/updates/rollouts/${encodeURIComponent(rolloutId)}/cancel`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  }

  retryFailedRollout(rolloutId) {
    return this._request(`/updates/rollouts/${encodeURIComponent(rolloutId)}/retry-failed`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  }

  getWorkspaceFileTree(
    wsId,
    {
      scope = 'workspace',
      dir = '',
      recursive = false,
      includeHidden = false,
      hideIgnored = null,
      limit = 200,
      offset = 0,
      source = 'auto',
      repoId = '',
    } = {}
  ) {
    const qs = new URLSearchParams();
    if (scope) qs.set('scope', scope);
    if (dir) qs.set('dir', dir);
    qs.set('recursive', recursive ? 'true' : 'false');
    qs.set('include_hidden', includeHidden ? 'true' : 'false');
    if (hideIgnored !== null && hideIgnored !== undefined) {
      qs.set('hide_ignored', hideIgnored ? 'true' : 'false');
    }
    if (limit != null) qs.set('limit', String(limit));
    if (offset != null) qs.set('offset', String(offset));
    if (source) qs.set('source', source);
    if (repoId) qs.set('repo_id', String(repoId));
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/tree?${qs.toString()}`);
  }

  getWorkspaceGitStatus(wsId, { refreshRemote = false, scope = 'all', force = false, repoId = null } = {}) {
    const qs = new URLSearchParams();
    if (refreshRemote) qs.set('refresh_remote', 'true');
    if (scope) qs.set('scope', scope);
    if (force) qs.set('force', 'true');
    if (repoId) qs.set('repo_id', String(repoId));
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/git-status${suffix}`);
  }

  getWorkspaceGitDiffFiles(wsId, { scope = 'workspace', repoId = '', mode = 'working_tree' } = {}) {
    const qs = new URLSearchParams();
    qs.set('scope', scope || 'workspace');
    if (repoId && repoId !== 'ALL') qs.set('repo_id', String(repoId));
    if (mode) qs.set('mode', mode);
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/git-diff/files?${qs.toString()}`);
  }

  getWorkspaceGitDiffFile(
    wsId,
    {
      scope = 'workspace',
      repoId = '',
      path,
      oldPath = '',
      mode = 'working_tree',
      contextLines = 3,
      maxBytes = 262144,
    } = {}
  ) {
    const qs = new URLSearchParams();
    qs.set('scope', scope || 'workspace');
    if (repoId && repoId !== 'ALL') qs.set('repo_id', String(repoId));
    qs.set('path', String(path || ''));
    if (oldPath) qs.set('old_path', String(oldPath));
    if (mode) qs.set('mode', mode);
    if (contextLines != null) qs.set('context_lines', String(contextLines));
    if (maxBytes != null) qs.set('max_bytes', String(maxBytes));
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/git-diff/file?${qs.toString()}`);
  }

  searchWorkspaceFiles(
    wsId,
    {
      scope = 'workspace',
      q = '',
      includeHidden = false,
      hideIgnored = null,
      limit = 100,
      source = 'auto',
      repoId = '',
    } = {}
  ) {
    const qs = new URLSearchParams();
    if (scope) qs.set('scope', scope);
    qs.set('q', q);
    qs.set('include_hidden', includeHidden ? 'true' : 'false');
    if (hideIgnored !== null && hideIgnored !== undefined) {
      qs.set('hide_ignored', hideIgnored ? 'true' : 'false');
    }
    if (limit != null) qs.set('limit', String(limit));
    if (source) qs.set('source', source);
    if (repoId) qs.set('repo_id', String(repoId));
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/search?${qs.toString()}`);
  }

  getWorkspaceFileContent(
    wsId,
    path,
    { scope = 'workspace', mode = 'head', maxBytes = null, source = 'auto', repoId = '' } = {}
  ) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (scope) qs.set('scope', scope);
    if (mode) qs.set('mode', mode);
    if (maxBytes != null) qs.set('max_bytes', String(maxBytes));
    if (source) qs.set('source', source);
    if (repoId) qs.set('repo_id', String(repoId));
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/content?${qs.toString()}`);
  }

  putWorkspaceFileContent(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/content`, {
      method: 'PUT',
      body: JSON.stringify(payload),
    });
  }

  batchWorkspaceFiles(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/batch`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  mkdirWorkspaceFile(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/mkdir`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  renameWorkspaceFile(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/rename`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  deleteWorkspaceFile(
    wsId,
    path,
    { recursive = false, base_commit_sha = null, auto_dispatch = true } = {}
  ) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (recursive) qs.set('recursive', 'true');
    if (base_commit_sha) qs.set('base_commit_sha', base_commit_sha);
    qs.set('auto_dispatch', auto_dispatch ? 'true' : 'false');
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files?${qs.toString()}`, {
      method: 'DELETE',
    });
  }

  dispatchWorkspaceFiles(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/dispatch`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  pushWorkspaceDataRepo(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/data-repo/push`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  refreshWorkspaceDataRepo(wsId, payload = null) {
    const opts = { method: 'POST' };
    if (payload && typeof payload === 'object' && Object.keys(payload).length > 0) {
      opts.body = JSON.stringify(payload);
    }
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/data-repo/refresh`, opts);
  }

  normalizeWorkspaceDataRepoBranch(wsId, payload = null) {
    const opts = { method: 'POST' };
    if (payload && typeof payload === 'object') {
      opts.headers = { 'Content-Type': 'application/json' };
      opts.body = JSON.stringify(payload);
    }
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/data-repo/normalize-branch`,
      opts
    );
  }

  acknowledgeItemOutcome(wsId, itemId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/items/${encodeURIComponent(itemId)}/acknowledge-outcome`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  getWorkspaceTmpStats(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/tmp/stats`);
  }

  cleanWorkspaceTmp(wsId, { includeCaches = false } = {}) {
    const qstr = includeCaches ? '?include_caches=true' : '';
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/tmp/clean${qstr}`, {
      method: 'POST',
    });
  }

  async fetchWorkspaceFileBlob(wsId, path, { scope = 'workspace', source = 'auto', repoId = '' } = {}) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (scope) qs.set('scope', scope);
    if (source) qs.set('source', source);
    if (repoId) qs.set('repo_id', String(repoId));
    const headers = {};
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const res = await fetch(
      `${this.baseUrl}/workspaces/${encodeURIComponent(wsId)}/files/download?${qs.toString()}`,
      { headers }
    );
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      try {
        const body = await res.json();
        if (body && body.code && body.message) msg = `[${body.code}] ${body.message}`;
        else if (body && body.message) msg = body.message;
      } catch (_) {}
      throw new Error(msg);
    }
    const blob = await res.blob();
    return { blob, contentType: res.headers.get('Content-Type') || blob.type || '' };
  }

  async downloadWorkspaceFile(wsId, path, { scope = 'workspace', source = 'auto', repoId = '' } = {}) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (scope) qs.set('scope', scope);
    if (source) qs.set('source', source);
    if (repoId) qs.set('repo_id', String(repoId));
    const headers = {};
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const res = await fetch(
      `${this.baseUrl}/workspaces/${encodeURIComponent(wsId)}/files/download?${qs.toString()}`,
      { headers }
    );
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      try {
        const body = await res.json();
        if (body && body.code && body.message) msg = `[${body.code}] ${body.message}`;
        else if (body && body.message) msg = body.message;
      } catch (_) {}
      throw new Error(msg);
    }
    const disp = res.headers.get('Content-Disposition') || '';
    const starMatch = disp.match(/filename\*\s*=\s*(?:UTF-8|utf-8)''([^;]+)/i);
    const plainMatch = disp.match(/filename="([^"]+)"/i);
    const fallbackName = String(path).split('/').pop() || 'download.bin';
    let filename = fallbackName;
    if (starMatch && starMatch[1]) {
      try {
        filename = decodeURIComponent(starMatch[1].trim());
      } catch (_) {
        filename = (plainMatch && plainMatch[1]) || fallbackName;
      }
    } else if (plainMatch && plainMatch[1]) {
      filename = plainMatch[1];
    }
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    setTimeout(() => URL.revokeObjectURL(url), 1000);
    return { filename, sizeBytes: blob.size };
  }

  createWorkspaceFileShare(
    wsId,
    { path, scope = 'workspace', repoId = '', source = 'auto', ttlSecs = 86400 } = {}
  ) {
    const body = { path, scope, source, ttl_secs: Number(ttlSecs) || 86400 };
    if (repoId) body.repo_id = String(repoId);
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/shares`, {
      method: 'POST',
      body: JSON.stringify(body),
    });
  }

  listWorkspaceFileShares(
    wsId,
    { path = '', scope = '', repoId = '', includeInactive = false } = {}
  ) {
    const qs = new URLSearchParams();
    if (path) qs.set('path', String(path));
    if (scope) qs.set('scope', String(scope));
    if (repoId) qs.set('repo_id', String(repoId));
    if (includeInactive) qs.set('include_inactive', 'true');
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/shares${suffix}`);
  }

  revokeWorkspaceFileShare(wsId, shareId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/files/shares/${encodeURIComponent(shareId)}`,
      { method: 'DELETE' }
    );
  }

  // ============================================================
  // v2.2 Shared Resources & Credentials
  // ============================================================

  getCredentials(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, v);
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/credentials${suffix}`);
  }

  createCredential(payload) {
    return this._request('/credentials', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchCredential(credId, payload) {
    return this._request(`/credentials/${encodeURIComponent(credId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  rotateCredential(credId, payload) {
    return this._request(`/credentials/${encodeURIComponent(credId)}/rotate`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getCredentialReferences(credId) {
    return this._request(`/credentials/${encodeURIComponent(credId)}/references`);
  }

  deleteCredential(credId) {
    return this._request(`/credentials/${encodeURIComponent(credId)}`, {
      method: 'DELETE',
    });
  }

  getResources(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, v);
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/resources${suffix}`);
  }

  createResource(payload) {
    return this._request('/resources', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchResource(resId, payload) {
    return this._request(`/resources/${encodeURIComponent(resId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  getResourceReferences(resId) {
    return this._request(`/resources/${encodeURIComponent(resId)}/references`);
  }

  deleteResource(resId) {
    return this._request(`/resources/${encodeURIComponent(resId)}`, {
      method: 'DELETE',
    });
  }

  getWorkspaceResources(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/resources`);
  }

  putWorkspaceResources(wsId, bindings) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/resources`, {
      method: 'PUT',
      body: JSON.stringify({ bindings }),
    });
  }

  previewWorkspaceResources(wsId, bindings) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/resources/preview`, {
      method: 'POST',
      body: JSON.stringify({ bindings }),
    });
  }

  syncWorkspaceResources(wsId, { force = false } = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/resources/sync`, {
      method: 'POST',
      body: JSON.stringify({ force }),
    });
  }

  // ---- v2.3 Draft Inbox & Triage ----

  async _requestRawForm(path, formData, method = 'POST') {
    const headers = {};
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const res = await fetch(`${this.baseUrl}${path}`, {
      method,
      headers,
      body: formData,
    });
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      try {
        const body = await res.json();
        if (body && body.code && body.message) msg = `[${body.code}] ${body.message}`;
        else if (body && body.message) msg = body.message;
      } catch (_) {}
      const err = new Error(msg);
      err.status = res.status;
      throw err;
    }
    return res.json();
  }

  listDrafts(params = {}) {
    const q = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v !== undefined && v !== null && v !== '') q.set(k, String(v));
    });
    const qs = q.toString();
    return this._request(`/drafts${qs ? `?${qs}` : ''}`);
  }

  getDraft(draftId) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}`);
  }

  createDraftJson(payload) {
    return this._request('/drafts', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  createWorkspaceHandoffDraft(workspaceId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(workspaceId)}/handoff-drafts`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  createDraftMultipart(formData) {
    return this._requestRawForm('/drafts', formData, 'POST');
  }

  patchDraft(draftId, payload) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  deleteDraft(draftId) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}`, {
      method: 'DELETE',
    });
  }

  retriageDraft(draftId, { force_overwrite = false, async_triage = true } = {}) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/triage`, {
      method: 'POST',
      body: JSON.stringify({ force_overwrite, async_triage }),
    });
  }

  rematchDrafts(payload = {}) {
    return this._request('/drafts/rematch', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  rerouteDraft(draftId, payload) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/reroute`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  uploadDraftAttachmentsMultipart(draftId, formData) {
    return this._requestRawForm(`/drafts/${encodeURIComponent(draftId)}/attachments`, formData, 'POST');
  }

  deleteDraftAttachment(draftId, attId) {
    return this._request(
      `/drafts/${encodeURIComponent(draftId)}/attachments/${encodeURIComponent(attId)}`,
      { method: 'DELETE' }
    );
  }

  async fetchDraftAttachmentBlob(draftId, attId, { inline = false } = {}) {
    const headers = {};
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const qs = inline ? '?inline=true' : '';
    const res = await fetch(
      `${this.baseUrl}/drafts/${encodeURIComponent(draftId)}/attachments/${encodeURIComponent(attId)}${qs}`,
      { headers }
    );
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      throw new Error(`HTTP ${res.status}`);
    }
    const blob = await res.blob();
    return {
      blob,
      contentType: res.headers.get('content-type') || blob.type || 'application/octet-stream',
      contentDisposition: res.headers.get('content-disposition') || '',
    };
  }

  mergeDrafts(payload) {
    return this._request('/drafts/merge', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  dispatchDraft(draftId, payload) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/dispatch`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  triggerDraft(draftId) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/trigger`, {
      method: 'POST',
    });
  }

  followupDraft(draftId, payload = {}) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/followup`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  completeDraft(draftId, payload = {}) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/complete`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  reopenDraft(draftId, payload = {}) {
    return this._request(`/drafts/${encodeURIComponent(draftId)}/reopen`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  batchDraftAction(payload) {
    return this._request('/drafts/batch', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  previewDraftCleanup(payload) {
    return this._request('/drafts/cleanup/preview', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  executeDraftCleanup(payload) {
    return this._request('/drafts/cleanup', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getDraftCleanupSettings() {
    return this._request('/drafts/cleanup-settings');
  }

  updateDraftCleanupSettings(payload) {
    return this._request('/drafts/cleanup-settings', {
      method: 'PUT',
      body: JSON.stringify(payload),
    });
  }

  getDraftTriageSettings() {
    return this._request('/drafts/triage-settings');
  }

  updateDraftTriageSettings(payload) {
    return this._request('/drafts/triage-settings', {
      method: 'PUT',
      body: JSON.stringify(payload),
    });
  }

  testDraftTriageSettings(payload = null) {
    return this._request(
      '/drafts/triage-settings/test',
      payload
        ? {
            method: 'POST',
            body: JSON.stringify(payload),
          }
        : {
            method: 'POST',
          }
    );
  }

  listDraftIngestTokens() {
    return this._request('/drafts/ingest-tokens');
  }

  createDraftIngestToken(payload) {
    return this._request('/drafts/ingest-tokens', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchDraftIngestToken(tokenId, payload) {
    return this._request(`/drafts/ingest-tokens/${encodeURIComponent(tokenId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
  }

  rotateDraftIngestToken(tokenId) {
    return this._request(`/drafts/ingest-tokens/${encodeURIComponent(tokenId)}/rotate`, {
      method: 'POST',
      body: JSON.stringify({}),
    });
  }

  deleteDraftIngestToken(tokenId) {
    return this._request(`/drafts/ingest-tokens/${encodeURIComponent(tokenId)}`, {
      method: 'DELETE',
    });
  }

  getDraftConsistency() {
    return this._request('/drafts/consistency');
  }

  reconcileDraftConsistency() {
    return this._request('/drafts/consistency/reconcile', {
      method: 'POST',
      body: JSON.stringify({}),
    });
  }

  getWorkspaceHarvestAudit(wsId, { refresh = false } = {}) {
    const flag = refresh ? 'true' : 'false';
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/harvest-audit?refresh=${flag}`
    );
  }

  syncWorkspaceDeliveryState(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/sync-delivery-state`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  previewWorkspaceContextRefresh(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context/refresh-preview`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  applyWorkspaceContextRefresh(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context/refresh-apply`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  startWorkspaceContextRefreshAudit(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context/refresh-audit`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  getLatestWorkspaceContextRefreshAudit(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context/refresh-audit/latest`);
  }

  getWorkspaceContextRefreshAudit(wsId, jobId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/context/refresh-audit/${encodeURIComponent(jobId)}`
    );
  }

  cancelWorkspaceContextRefreshAudit(wsId, jobId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/context/refresh-audit/${encodeURIComponent(jobId)}/cancel`,
      { method: 'POST', body: JSON.stringify({}) }
    );
  }

  discardWorkspaceContextRefreshAudit(wsId, jobId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/context/refresh-audit/${encodeURIComponent(jobId)}/discard`,
      { method: 'POST', body: JSON.stringify({}) }
    );
  }

  previewWorkspaceStorageCleanup(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/storage/cleanup-preview`);
  }

  applyWorkspaceStorageCleanup(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/storage/cleanup-apply`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  listGovernanceProfiles(params = {}) {
    const qs = new URLSearchParams();
    if (params.category && params.category !== 'all') qs.set('category', params.category);
    if (params.enabled !== undefined && params.enabled !== null && params.enabled !== 'all') {
      qs.set('enabled', String(params.enabled));
    }
    if (params.q && String(params.q).trim()) qs.set('q', String(params.q).trim());
    const q = qs.toString();
    return this._request(`/governance/profiles${q ? `?${q}` : ''}`);
  }

  getGovernanceProfile(profileId) {
    return this._request(`/governance/profiles/${encodeURIComponent(profileId)}`);
  }

  createGovernanceProfile(payload) {
    return this._request('/governance/profiles', {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  updateGovernanceProfile(profileId, payload) {
    return this._request(`/governance/profiles/${encodeURIComponent(profileId)}`, {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  toggleGovernanceProfile(profileId, payload) {
    return this._request(`/governance/profiles/${encodeURIComponent(profileId)}/toggle`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  deleteGovernanceProfile(profileId) {
    return this._request(`/governance/profiles/${encodeURIComponent(profileId)}`, {
      method: 'DELETE',
    });
  }

  promoteGovernanceLesson(profileId, payload) {
    return this._request(`/governance/profiles/${encodeURIComponent(profileId)}/promote-lesson`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  previewEffectiveGovernance(payload) {
    return this._request('/governance/preview-effective', {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  getWorkspaceGovernance(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/governance`);
  }

  putWorkspaceGovernanceBindings(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/governance/bindings`, {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  runWorkspaceGuards(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/governance/run-guards`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  applyWorkspaceGovernanceAction(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/governance/apply-suggestion`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  getWorkspaceQueuedTurns(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/queued-turns`);
  }

  deleteWorkspaceQueuedTurn(wsId, queueId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/queued-turns/${encodeURIComponent(queueId)}`,
      {
        method: 'DELETE',
      }
    );
  }

  promoteWorkspaceQueuedTurn(wsId, queueId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/queued-turns/${encodeURIComponent(queueId)}/promote`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  listWorkspaceReviewCycles(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/review-cycles`);
  }

  skipWorkspaceReviewCycle(wsId, cycleId, payload) {
    const opts = {
      method: 'POST',
    };
    if (payload !== undefined) {
      opts.body = JSON.stringify(payload);
    }
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/skip`,
      opts
    );
  }

  remediateWorkspaceReviewCycle(wsId, cycleId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/remediate`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  retryWorkspaceReviewCycle(wsId, cycleId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/retry-review`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  releaseWorkspaceReviewCycleQueue(wsId, cycleId) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/release-queue`,
      {
        method: 'POST',
      }
    );
  }

  appendWorkspaceReviewCycleNote(wsId, cycleId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/notes`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  upsertWorkspaceReviewFindingDecision(wsId, cycleId, findingId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/findings/${encodeURIComponent(findingId)}/decision`,
      {
        method: 'PUT',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  deleteWorkspaceReviewFindingDecision(wsId, cycleId, findingId, expectedRevision = null) {
    const qs =
      expectedRevision != null && Number.isFinite(Number(expectedRevision))
        ? `?expected_revision=${encodeURIComponent(String(Number(expectedRevision)))}`
        : '';
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/review-cycles/${encodeURIComponent(cycleId)}/findings/${encodeURIComponent(findingId)}/decision${qs}`,
      {
        method: 'DELETE',
      }
    );
  }

  // ============================================================
  // v2.13 Cross-Workspace Information Sharing
  // ============================================================

  listSharedKnowledgePacks(params = {}) {
    const qs = new URLSearchParams();
    if (params.owner_group && params.owner_group !== 'all') {
      qs.set('owner_group', String(params.owner_group));
    }
    if (params.q && String(params.q).trim()) {
      qs.set('q', String(params.q).trim());
    }
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/shared-knowledge/packs${suffix}`);
  }

  getSharedKnowledgePack(packId) {
    return this._request(`/shared-knowledge/packs/${encodeURIComponent(packId)}`);
  }

  createSharedKnowledgePack(payload) {
    return this._request('/shared-knowledge/packs', {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  updateSharedKnowledgePack(packId, payload) {
    return this._request(`/shared-knowledge/packs/${encodeURIComponent(packId)}`, {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  deleteSharedKnowledgePack(packId) {
    return this._request(`/shared-knowledge/packs/${encodeURIComponent(packId)}`, {
      method: 'DELETE',
    });
  }

  listSharedKnowledgePackReferences(packId) {
    return this._request(`/shared-knowledge/packs/${encodeURIComponent(packId)}/references`);
  }

  listSharedKnowledgePackRevisions(packId) {
    return this._request(`/shared-knowledge/packs/${encodeURIComponent(packId)}/revisions`);
  }

  getWorkspaceContextExport(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context-export`);
  }

  putWorkspaceContextExport(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context-export`, {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  discoverWorkspaceSharedContext(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context/discover`);
  }

  getWorkspaceSharedContextBindings(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context/bindings`);
  }

  putWorkspaceSharedContextBindings(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context/bindings`, {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  previewWorkspaceSharedContext(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context/preview`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  syncWorkspaceSharedContext(wsId, { force = false } = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context/sync`, {
      method: 'POST',
      body: JSON.stringify({ force: Boolean(force) }),
    });
  }

  getWorkspaceSharedContext(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/shared-context`);
  }

  listTodos(params = {}) {
    const qs = new URLSearchParams();
    if (params.workspace_id) qs.set('workspace_id', params.workspace_id);
    if (params.status) qs.set('status', params.status);
    if (params.kind) qs.set('kind', params.kind);
    if (params.include_derived !== undefined) {
      qs.set('include_derived', params.include_derived ? 'true' : 'false');
    }
    if (params.limit) qs.set('limit', String(params.limit));
    const q = qs.toString();
    return this._request(`/todos${q ? `?${q}` : ''}`);
  }

  createWorkspaceTodo(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/todos`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  resolveWorkspaceTodo(wsId, todoId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/todos/${encodeURIComponent(todoId)}/resolve`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  dismissWorkspaceTodo(wsId, todoId, payload = {}) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/todos/${encodeURIComponent(todoId)}/dismiss`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  // v2.20 Periodic idle self-inspection endpoints
  getSelfInspectionSettings() {
    return this._request('/self-inspection/settings');
  }

  updateSelfInspectionSettings(payload) {
    return this._request('/self-inspection/settings', {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  getSelfInspectionSummary() {
    return this._request('/self-inspection/summary');
  }

  listSelfInspectionRuns(params = {}) {
    const qs = new URLSearchParams();
    if (params.limit) qs.set('limit', String(params.limit));
    if (params.offset !== undefined) qs.set('offset', String(params.offset));
    const q = qs.toString();
    return this._request(`/self-inspection/runs${q ? `?${q}` : ''}`);
  }

  getSelfInspectionRun(runId) {
    return this._request(`/self-inspection/runs/${encodeURIComponent(runId)}`);
  }

  triggerSelfInspectionRun(payload = {}) {
    return this._request('/self-inspection/runs', {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  cancelSelfInspectionRun(runId) {
    return this._request(`/self-inspection/runs/${encodeURIComponent(runId)}/cancel`, {
      method: 'POST',
    });
  }

  patchSelfInspectionFinding(fingerprint, payload) {
    return this._request(`/self-inspection/findings/${encodeURIComponent(fingerprint)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload || {}),
    });
  }

  createSelfInspectionDraft(fingerprint, payload = {}) {
    return this._request(
      `/self-inspection/findings/${encodeURIComponent(fingerprint)}/create-draft`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  createSelfInspectionTodo(fingerprint, payload = {}) {
    return this._request(
      `/self-inspection/findings/${encodeURIComponent(fingerprint)}/create-todo`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  // v2.21 Phase 2 & Phase 3 — Unified governance/knowledge proposals, automation settings & auto-attach
  listGovernanceKnowledgeProposals(params = {}) {
    const qs = new URLSearchParams();
    if (params.status && params.status !== 'all') qs.set('status', params.status);
    if (params.kind && params.kind !== 'all') qs.set('kind', params.kind);
    if (params.target_id) qs.set('target_id', params.target_id);
    if (params.workspace_id) qs.set('workspace_id', params.workspace_id);
    if (params.limit != null) qs.set('limit', String(params.limit));
    if (params.offset != null) qs.set('offset', String(params.offset));
    const q = qs.toString();
    return this._request(`/governance-knowledge/proposals${q ? `?${q}` : ''}`);
  }

  getGovernanceKnowledgeProposal(proposalId) {
    return this._request(`/governance-knowledge/proposals/${encodeURIComponent(proposalId)}`);
  }

  dryRunGovernanceKnowledgeProposal(proposalId, payload = {}) {
    return this._request(
      `/governance-knowledge/proposals/${encodeURIComponent(proposalId)}/dry-run`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  applyGovernanceKnowledgeProposal(proposalId, payload = {}) {
    return this._request(
      `/governance-knowledge/proposals/${encodeURIComponent(proposalId)}/apply`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  rejectGovernanceKnowledgeProposal(proposalId, payload = {}) {
    return this._request(
      `/governance-knowledge/proposals/${encodeURIComponent(proposalId)}/reject`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  rollbackGovernanceKnowledgeProposal(proposalId) {
    return this._request(
      `/governance-knowledge/proposals/${encodeURIComponent(proposalId)}/rollback`,
      {
        method: 'POST',
      }
    );
  }

  getAutomationPolicySettings() {
    return this._request('/governance-knowledge/automation-settings');
  }

  updateAutomationPolicySettings(payload = {}) {
    return this._request('/governance-knowledge/automation-settings', {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  evaluateWorkspaceAutoAttach(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/auto-attach/evaluate`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  // v2.14 Rev.2 Phase 1 — Offline workspace portability endpoints (Admin-only)
  preflightWorkspaceExport(wsId, payload = {}) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/export/preflight`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  async exportWorkspaceBundle(wsId, payload = {}) {
    const headers = { 'Content-Type': 'application/json' };
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const res = await fetch(`${this.baseUrl}/workspaces/${encodeURIComponent(wsId)}/export`, {
      method: 'POST',
      headers,
      body: JSON.stringify(payload || {}),
    });
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      let parsedBody = null;
      try {
        const body = await res.json();
        parsedBody = body;
        if (body && body.code && body.message) {
          msg = `[${body.code}] ${body.message}`;
        } else if (body && body.message) {
          msg = body.message;
        }
      } catch (_) {}
      const err = new Error(msg);
      err.status = res.status;
      err.body = parsedBody;
      throw err;
    }
    const cd = res.headers.get('content-disposition') || '';
    const fnMatch = cd.match(/filename="([^"]+)"/i);
    const filename = fnMatch ? fnMatch[1] : `${wsId}.tfws.tar.gz`;
    const blob = await res.blob();
    return {
      blob,
      filename,
      sha256: res.headers.get('x-taskflow-bundle-sha256') || '',
      redactionHits: Number(res.headers.get('x-taskflow-redaction-hits') || 0),
    };
  }

  async inspectWorkspaceImportBundle(fileOrBlob) {
    const headers = { 'Content-Type': 'application/gzip' };
    if (this.adminToken) {
      headers.Authorization = `Bearer ${this.adminToken}`;
    }
    const res = await fetch(`${this.baseUrl}/workspaces/import/inspect`, {
      method: 'POST',
      headers,
      body: fileOrBlob,
    });
    if (!res.ok) {
      if (res.status === 401 && typeof this.onAuthRequired === 'function') {
        this.onAuthRequired();
      }
      let msg = `HTTP ${res.status}`;
      let parsedBody = null;
      try {
        const body = await res.json();
        parsedBody = body;
        if (body && body.code && body.message) {
          msg = `[${body.code}] ${body.message}`;
        } else if (body && body.message) {
          msg = body.message;
        }
      } catch (_) {}
      const err = new Error(msg);
      err.status = res.status;
      err.body = parsedBody;
      throw err;
    }
    return res.json();
  }

  applyWorkspaceImport(stagingId, payload = {}) {
    return this._request(`/workspaces/import/${encodeURIComponent(stagingId)}/apply`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  cancelWorkspaceImportStaging(stagingId) {
    return this._request(`/workspaces/import/${encodeURIComponent(stagingId)}`, {
      method: 'DELETE',
    });
  }

  listWorkspacePortabilityAudits(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/portability/audits`);
  }

  // ============================================================
  // v2.14 Rev.2 Phase 2 Federation Hub-Initiated On-Demand & Assets
  // ============================================================

  getFederationConfig() {
    return this._request('/federation/config');
  }

  updateFederationConfig(payload = {}) {
    return this._request('/federation/config', {
      method: 'PUT',
      body: JSON.stringify(payload || {}),
    });
  }

  listFederationMembers() {
    return this._request('/federation/hub/members');
  }

  createFederationMember(payload) {
    return this._request('/federation/hub/members', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  patchFederationMember(memberId, payload = {}) {
    return this._request(`/federation/hub/members/${encodeURIComponent(memberId)}`, {
      method: 'PATCH',
      body: JSON.stringify(payload || {}),
    });
  }

  deleteFederationMember(memberId) {
    return this._request(`/federation/hub/members/${encodeURIComponent(memberId)}`, {
      method: 'DELETE',
    });
  }

  openFederationChannel(memberId, payload = {}) {
    return this._request(`/federation/hub/members/${encodeURIComponent(memberId)}/channel/open`, {
      method: 'POST',
      body: JSON.stringify(payload || {}),
    });
  }

  closeFederationChannel(memberId) {
    return this._request(`/federation/hub/members/${encodeURIComponent(memberId)}/channel/close`, {
      method: 'POST',
    });
  }

  refreshFederationCatalog(memberId) {
    return this._request(`/federation/hub/members/${encodeURIComponent(memberId)}/catalog/refresh`, {
      method: 'POST',
    });
  }

  previewFederationDistribute(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/assets/distribute/preview`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  executeFederationDistribute(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/assets/distribute`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  previewFederationAbsorb(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/assets/absorb/preview`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  executeFederationAbsorb(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/assets/absorb`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  listFederationHubLinks(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, String(v));
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/federation/hub/assets/links${suffix}`);
  }

  listFederationHubAudits(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, String(v));
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/federation/hub/audits${suffix}`);
  }

  listFederationMemberTokens() {
    return this._request('/federation/member/tokens');
  }

  createFederationMemberToken(payload) {
    return this._request('/federation/member/tokens', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  revokeFederationMemberToken(tokenId) {
    return this._request(`/federation/member/tokens/${encodeURIComponent(tokenId)}`, {
      method: 'DELETE',
    });
  }

  listFederationMemberLinks(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, String(v));
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/federation/member/assets/links${suffix}`);
  }

  detachFederationMemberAsset(linkId) {
    return this._request(`/federation/member/assets/${encodeURIComponent(linkId)}/detach`, {
      method: 'POST',
    });
  }

  federationHubWorkspaceDistributePreflight(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/workspaces/distribute/preflight`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  federationHubWorkspaceDistributeExecute(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/workspaces/distribute/execute`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  federationHubWorkspaceAbsorbPreflight(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/workspaces/absorb/preflight`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  federationHubWorkspaceAbsorbExecute(memberId, payload = {}) {
    return this._request(
      `/federation/hub/members/${encodeURIComponent(memberId)}/workspaces/absorb/execute`,
      {
        method: 'POST',
        body: JSON.stringify(payload || {}),
      }
    );
  }

  federationHubWorkspaceTransfers(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, String(v));
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/federation/hub/workspace-transfers${suffix}`);
  }
}
