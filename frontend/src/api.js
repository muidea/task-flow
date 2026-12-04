/**
 * TaskFlow v1.1 RESTful API Client
 * Connects to the Rust + modorch Control Plane (`taskflow-control`).
 */
export class TaskFlowApiClient {
  constructor(baseUrl) {
    this.baseUrl = (baseUrl || TaskFlowApiClient.defaultBaseUrl()).replace(/\/+$/, '');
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

  setBaseUrl(url) {
    this.baseUrl = url.replace(/\/+$/, '');
  }

  async _request(path, options = {}) {
    const res = await fetch(`${this.baseUrl}${path}`, {
      headers: {
        'Content-Type': 'application/json',
        ...(options.headers || {}),
      },
      ...options,
    });
    if (!res.ok) {
      let msg = `HTTP ${res.status}`;
      try {
        const body = await res.json();
        if (body && body.code && body.message) {
          msg = `[${body.code}] ${body.message}`;
        } else if (body && body.message) {
          msg = body.message;
        }
      } catch (_) {}
      throw new Error(msg);
    }
    if (res.status === 204) return null;
    return res.json();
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

  getTasks(params = {}) {
    const qs = new URLSearchParams();
    Object.entries(params).forEach(([k, v]) => {
      if (v && v !== 'all') qs.set(k, v);
    });
    const suffix = qs.toString() ? `?${qs.toString()}` : '';
    return this._request(`/tasks${suffix}`);
  }

  createTask(payload, requestId = null) {
    const headers = requestId ? { 'X-Request-Id': requestId } : {};
    return this._request('/tasks', {
      method: 'POST',
      headers,
      body: JSON.stringify(payload),
    });
  }

  deleteTask(taskId) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}`, {
      method: 'DELETE',
    });
  }

  getTaskStates(taskId) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}/states`);
  }

  postTaskAction(taskId, payload) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}/actions`, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
  }

  migrateTask(taskId, payload) {
    return this._request(`/tasks/${encodeURIComponent(taskId)}/migrate`, {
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

  listUpdateJobs(limit = 50) {
    return this._request(`/updates/jobs?limit=${encodeURIComponent(String(limit))}`);
  }
}
