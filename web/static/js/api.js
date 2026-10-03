/**
 * DevOps Jarvis — API Client Layer v2.0
 * Handles authentication, JWT lifecycle, typed REST calls,
 * and exponential-backoff retry logic.
 */

const API_BASE = window.location.origin;

class JarvisApi {
  constructor() {
    this.token = localStorage.getItem('jarvis_jwt') || '';
    this.userId = localStorage.getItem('jarvis_user_id') || 'operator-1';
    this.tenantId = localStorage.getItem('jarvis_tenant_id') || 'default-tenant';
    this._tokenValidated = false;
  }

  setCredentials(userId, tenantId, token = '') {
    this.userId = userId;
    this.tenantId = tenantId;
    this.token = token;
    this._tokenValidated = false;
    localStorage.setItem('jarvis_user_id', userId);
    localStorage.setItem('jarvis_tenant_id', tenantId);
    if (token) localStorage.setItem('jarvis_jwt', token);
    else localStorage.removeItem('jarvis_jwt');
  }

  /**
   * Ensure a valid JWT is held in memory. Validates existing token or
   * requests a new one from the dev /api/v1/auth/token endpoint.
   */
  async ensureToken() {
    if (this.token && this._tokenValidated) return this.token;

    if (this.token) {
      try {
        const res = await fetch(`${API_BASE}/api/v1/auth-check`, {
          headers: { Authorization: `Bearer ${this.token}` },
          signal: AbortSignal.timeout(4000),
        });
        if (res.ok) {
          this._tokenValidated = true;
          return this.token;
        }
      } catch (e) {
        // Fall through to refresh
      }
    }

    // Obtain a new dev token
    const res = await fetch(`${API_BASE}/api/v1/auth/token`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ user_id: this.userId, tenant_id: this.tenantId }),
      signal: AbortSignal.timeout(6000),
    });

    if (!res.ok) {
      throw new Error(`Auth failed: ${res.status} ${res.statusText}`);
    }

    const data = await res.json();
    this.token = data.access_token;
    this._tokenValidated = true;
    localStorage.setItem('jarvis_jwt', this.token);
    return this.token;
  }

  /**
   * Authenticated fetch with automatic retry and structured error extraction.
   * @param {string} endpoint - Relative API path
   * @param {RequestInit} [options={}]
   * @param {number} [retries=1]
   */
  async _fetch(endpoint, options = {}, retries = 1) {
    const token = await this.ensureToken();
    const headers = {
      'Content-Type': 'application/json',
      Authorization: `Bearer ${token}`,
      ...options.headers,
    };

    let lastError;
    for (let attempt = 0; attempt <= retries; attempt++) {
      try {
        const res = await fetch(`${API_BASE}${endpoint}`, {
          ...options,
          headers,
          signal: AbortSignal.timeout(12000),
        });

        if (res.status === 401) {
          // Token may have expired — force refresh on next call
          this._tokenValidated = false;
          this.token = '';
          throw new Error('Unauthorized — session expired');
        }

        if (!res.ok) {
          let detail = `${res.status} ${res.statusText}`;
          try {
            const errBody = await res.json();
            detail = errBody.detail || JSON.stringify(errBody);
          } catch (_) { /* use status text */ }
          throw new Error(detail);
        }

        return await res.json();
      } catch (err) {
        lastError = err;
        if (attempt < retries) {
          await new Promise(r => setTimeout(r, 600 * (attempt + 1)));
        }
      }
    }
    throw lastError;
  }

  // ── System ────────────────────────────────────────────────────────────────
  async getSystemStatus() {
    const res = await fetch(`${API_BASE}/api/v1/system/status`, {
      signal: AbortSignal.timeout(5000),
    });
    if (!res.ok) throw new Error('Status fetch failed');
    return res.json();
  }

  // ── Tasks ─────────────────────────────────────────────────────────────────
  async createTask(prompt, namespace = 'development', environment = 'development') {
    return this._fetch('/api/v1/tasks', {
      method: 'POST',
      body: JSON.stringify({ prompt, context: { namespace, environment } }),
    });
  }

  async getTask(taskId) {
    return this._fetch(`/api/v1/tasks/${taskId}`);
  }

  async getTaskAudit(taskId) {
    return this._fetch(`/api/v1/tasks/${taskId}/audit`);
  }

  // ── Approvals ──────────────────────────────────────────────────────────────
  async listApprovals() {
    return this._fetch('/api/v1/approvals');
  }

  async approveTask(approvalId, approverId, comment = '') {
    return this._fetch(`/api/v1/approvals/${approvalId}/approve`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  async rejectTask(approvalId, approverId, comment = '') {
    return this._fetch(`/api/v1/approvals/${approvalId}/reject`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  // ── Incidents, RCA & Remediation ──────────────────────────────────────────
  async listIncidents() {
    return this._fetch('/api/v1/incidents');
  }

  async getIncident(incidentId) {
    return this._fetch(`/api/v1/incidents/${incidentId}`);
  }

  async getIncidentRCA(incidentId) {
    return this._fetch(`/api/v1/incidents/${incidentId}/rca/latest`);
  }

  async triggerRCA(incidentId) {
    return this._fetch(`/api/v1/incidents/${incidentId}/rca/analyze`, {
      method: 'POST',
    });
  }

  async listRemediations(incidentId) {
    return this._fetch(`/api/v1/incidents/${incidentId}/remediations`);
  }

  async evaluateRemediation(incidentId, proposalId) {
    return this._fetch(`/api/v1/incidents/${incidentId}/remediations/${proposalId}/evaluate`, {
      method: 'POST',
    });
  }
}

// Singleton instance
window.api = new JarvisApi();
