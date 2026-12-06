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
      try {
        const body = await res.json();
        if (body && body.code && body.message) {
          msg = `[${body.code}] ${body.message}`;
        } else if (body && body.message) {
          msg = body.message;
        }
      } catch (_) {}
      const err = new Error(msg);
      err.status = res.status;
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

  getWorkspaceDetail(wsId) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}`);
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

  getWorkspaceContext(wsId, file = null) {
    const suffix = file ? `?file=${encodeURIComponent(file)}` : '';
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/context${suffix}`);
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

  submitWorkspaceTurn(wsId, payload) {
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/turns`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getWorkspaceSessionHistory(wsId, sessionKey) {
    return this._request(
      `/workspaces/${encodeURIComponent(wsId)}/sessions/${encodeURIComponent(sessionKey)}/history`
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

  triggerBatchNodeUpdate(payload = {}) {
    return this._request('/updates/nodes/batch-apply', {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  getWorkspaceFileTree(wsId, { includeHidden = false, source = 'auto' } = {}) {
    const qs = new URLSearchParams();
    qs.set('include_hidden', includeHidden ? 'true' : 'false');
    if (source) qs.set('source', source);
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/tree?${qs.toString()}`);
  }

  getWorkspaceFileContent(wsId, path, { mode = 'head', maxBytes = null, source = 'auto' } = {}) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (mode) qs.set('mode', mode);
    if (maxBytes != null) qs.set('max_bytes', String(maxBytes));
    if (source) qs.set('source', source);
    return this._request(`/workspaces/${encodeURIComponent(wsId)}/files/content?${qs.toString()}`);
  }

  async fetchWorkspaceFileBlob(wsId, path, { source = 'auto' } = {}) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (source) qs.set('source', source);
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

  async downloadWorkspaceFile(wsId, path, { source = 'auto' } = {}) {
    const qs = new URLSearchParams();
    qs.set('path', path);
    if (source) qs.set('source', source);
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
}
