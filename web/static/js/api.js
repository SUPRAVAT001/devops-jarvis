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
          const err = new Error(detail);
          err.status = res.status;
          throw err;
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

  // ── Control Loop ──────────────────────────────────────────────────────────
  async listControlLoopEvents({ limit = 50, offset = 0 } = {}) {
    const params = new URLSearchParams();
    if (limit != null) params.set('limit', String(limit));
    if (offset != null) params.set('offset', String(offset));
    const qs = params.toString() ? `?${params.toString()}` : '';
    return this._fetch(`/api/v1/control-loop/events${qs}`);
  }

  // ── Unified Audit Lineage ──────────────────────────────────────────────────
  async getTaskLineage(taskId) {
    if (!taskId) throw new Error('taskId is required');
    return this._fetch(`/api/v1/audit/lineage/tasks/${encodeURIComponent(taskId)}`);
  }

  async getCanaryLineage(rolloutId) {
    if (!rolloutId) throw new Error('rolloutId is required');
    return this._fetch(`/api/v1/audit/lineage/canary/${encodeURIComponent(rolloutId)}`);
  }

  async getMultiClusterLineage(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/audit/lineage/multi-cluster/${encodeURIComponent(planId)}`);
  }

  async exportLineage(entityType, entityId) {
    if (!entityType) throw new Error('entityType is required');
    if (!entityId) throw new Error('entityId is required');
    return this._fetch(`/api/v1/audit/lineage/${encodeURIComponent(entityType)}/${encodeURIComponent(entityId)}/export`);
  }

  // ── Multi-Cluster Canary Fleet Governance ──────────────────────────────────
  async listMultiClusterPlans() {
    return this._fetch('/api/v1/canary/multi-cluster/plans');
  }

  async getMultiClusterPlan(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/canary/multi-cluster/plans/${encodeURIComponent(planId)}`);
  }

  async approveMultiClusterPlan(planId, approverId = this.userId, comment = '') {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/canary/multi-cluster/plans/${encodeURIComponent(planId)}/approve`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  async rejectMultiClusterPlan(planId, approverId = this.userId, comment = '') {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/canary/multi-cluster/plans/${encodeURIComponent(planId)}/reject`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  // ── Multi-Action Remediation Plans (M10.1G) ───────────────────────────────
  async listRemediationPlans() {
    return this._fetch('/api/v1/remediations/plans');
  }

  async getRemediationPlan(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}`);
  }

  async createRemediationPlan(data) {
    return this._fetch('/api/v1/remediations/plans', {
      method: 'POST',
      body: JSON.stringify(data),
    });
  }

  async createSampleRemediationPlan(data = {}) {
    return this._fetch('/api/v1/remediations/plans/sample', {
      method: 'POST',
      body: JSON.stringify(data),
    });
  }

  async executeRemediationPlan(planId, data = {}) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/execute`, {
      method: 'POST',
      body: JSON.stringify(data),
    });
  }

  async approveRemediationPlanAction(planId, actionId, approverId = this.userId, comment = '') {
    if (!planId || !actionId) throw new Error('planId and actionId are required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/actions/${encodeURIComponent(actionId)}/approve`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  async rejectRemediationPlanAction(planId, actionId, approverId = this.userId, comment = '') {
    if (!planId || !actionId) throw new Error('planId and actionId are required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/actions/${encodeURIComponent(actionId)}/reject`, {
      method: 'POST',
      body: JSON.stringify({ approver_id: approverId, comment }),
    });
  }

  async verifyRemediationPlanAudit(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/verify-audit`, {
      method: 'POST',
    });
  }

  // ── M10.7: Governed Remediation Planning & Outcome Verification ──────────
  async createRemediationPlanFromIncident(analysisId, options = {}) {
    if (!analysisId) throw new Error('analysisId is required');
    return this._fetch('/api/v1/remediations/plans/from-incident', {
      method: 'POST',
      body: JSON.stringify({ analysis_id: analysisId, ...options }),
    });
  }

  async assessRemediationPlanRisk(planId, options = {}) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/assess-risk`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async simulateRemediationPlan(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/simulate`, {
      method: 'POST',
    });
  }

  async verifyRemediationPlanOutcome(planId, options = {}) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/remediations/plans/${encodeURIComponent(planId)}/verify-outcome`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  // ── Host Telemetry & Observable State Probing (M10.2) ─────────────────────────
  async observeHost(hostId, options = {}) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/observe`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async getLatestHostObservation(hostId) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/observations/latest`);
  }

  async observeHostService(hostId, serviceName) {
    if (!hostId || !serviceName) throw new Error('hostId and serviceName are required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/services/${encodeURIComponent(serviceName)}/observation`);
  }

  async listHostObservations() {
    return this._fetch('/api/v1/hosts/observations');
  }

  // ── Governed Host Discovery & Reconciliation (M10.4) ──────────────────────
  async triggerHostDiscoveryScan(options = {}) {
    return this._fetch('/api/v1/hosts/discovery/scan', {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async getHostDiscoveryRun(runId) {
    if (!runId) throw new Error('runId is required');
    return this._fetch(`/api/v1/hosts/discovery/runs/${encodeURIComponent(runId)}`);
  }

  async listHostDiscoveryRuns(limit = 50) {
    return this._fetch(`/api/v1/hosts/discovery/runs?limit=${encodeURIComponent(limit)}`);
  }

  async generateHostReconciliationPlan(runId, ignoreMissing = true) {
    if (!runId) throw new Error('runId is required');
    return this._fetch('/api/v1/hosts/reconciliation/plans', {
      method: 'POST',
      body: JSON.stringify({ run_id: runId, ignore_missing_when_filtered: ignoreMissing }),
    });
  }

  async getHostReconciliationPlan(planId) {
    if (!planId) throw new Error('planId is required');
    return this._fetch(`/api/v1/hosts/reconciliation/plans/${encodeURIComponent(planId)}`);
  }

  async listHostReconciliationPlans(limit = 50) {
    return this._fetch(`/api/v1/hosts/reconciliation/plans?limit=${encodeURIComponent(limit)}`);
  }

  async applyHostReconciliationPlan(planId, selectiveItemIds = null) {
    if (!planId) throw new Error('planId is required');
    const body = selectiveItemIds ? { selective_item_ids: selectiveItemIds } : {};
    return this._fetch(`/api/v1/hosts/reconciliation/plans/${encodeURIComponent(planId)}/apply`, {
      method: 'POST',
      body: JSON.stringify(body),
    });
  }

  // ── Host Health Intelligence & Dependency-Aware Assessment (M10.5) ────────
  async assessHostHealth(hostId, options = {}) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/health/assessments`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async getLatestHostHealthAssessment(hostId) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/health/assessments/latest`);
  }

  async getHostHealthAssessment(assessmentId) {
    if (!assessmentId) throw new Error('assessmentId is required');
    return this._fetch(`/api/v1/hosts/health/assessments/${encodeURIComponent(assessmentId)}`);
  }

  async listHostHealthAssessments(params = {}) {
    const qs = new URLSearchParams();
    if (params.host_id) qs.set('host_id', params.host_id);
    if (params.classification) qs.set('classification', params.classification);
    if (params.limit) qs.set('limit', params.limit);
    const query = qs.toString() ? `?${qs.toString()}` : '';
    return this._fetch(`/api/v1/hosts/health/assessments${query}`);
  }

  async getHostHealthImpact(hostId) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/health/impact`);
  }

  // ── Host Incident Correlation & Root-Cause Intelligence (M10.6) ────────
  async correlateHostIncident(hostId, options = {}) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/incident-analyses`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async getLatestHostIncidentAnalysis(hostId) {
    if (!hostId) throw new Error('hostId is required');
    return this._fetch(`/api/v1/hosts/${encodeURIComponent(hostId)}/incident-analyses/latest`);
  }

  async getHostIncidentAnalysis(analysisId) {
    if (!analysisId) throw new Error('analysisId is required');
    return this._fetch(`/api/v1/hosts/incident-analyses/${encodeURIComponent(analysisId)}`);
  }

  async listHostIncidentAnalyses(params = {}) {
    const qs = new URLSearchParams();
    if (params.host_id) qs.set('host_id', params.host_id);
    if (params.status) qs.set('status', params.status);
    if (params.limit) qs.set('limit', params.limit);
    const query = qs.toString() ? `?${qs.toString()}` : '';
    return this._fetch(`/api/v1/hosts/incident-analyses${query}`);
  }

  async getHostIncidentHypotheses(analysisId) {
    if (!analysisId) throw new Error('analysisId is required');
    return this._fetch(`/api/v1/hosts/incident-analyses/${encodeURIComponent(analysisId)}/hypotheses`);
  }

  async getHostIncidentImpact(analysisId) {
    if (!analysisId) throw new Error('analysisId is required');
    return this._fetch(`/api/v1/hosts/incident-analyses/${encodeURIComponent(analysisId)}/impact`);
  }

  /* -----------------------------------------------------------------------
   * M10.8: End-to-End Incident Lifecycle and Governed SRE Decisioning
   * --------------------------------------------------------------------- */

  async startIncidentLifecycle(incidentId, options = {}) {
    if (!incidentId) throw new Error('incidentId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle/start`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async getIncidentLifecycle(incidentId) {
    if (!incidentId) throw new Error('incidentId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle`);
  }

  async getIncidentLifecycleDecision(incidentId) {
    if (!incidentId) throw new Error('incidentId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle/decision`);
  }

  async stepIncidentLifecycle(incidentId, options = {}) {
    if (!incidentId) throw new Error('incidentId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle/step`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async approveIncidentLifecycleAction(incidentId, actionId) {
    if (!incidentId) throw new Error('incidentId is required');
    if (!actionId) throw new Error('actionId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle/approve`, {
      method: 'POST',
      body: JSON.stringify({ action_id: actionId }),
    });
  }

  async closeIncidentLifecycle(incidentId, options = {}) {
    if (!incidentId) throw new Error('incidentId is required');
    return this._fetch(`/api/v1/incidents/${encodeURIComponent(incidentId)}/lifecycle/close`, {
      method: 'POST',
      body: JSON.stringify(options),
    });
  }

  async listActiveIncidentLifecycles(params = {}) {
    const qs = new URLSearchParams();
    if (params.limit) qs.set('limit', params.limit);
    if (params.offset) qs.set('offset', params.offset);
    const query = qs.toString() ? `?${qs.toString()}` : '';
    return this._fetch(`/api/v1/incidents/lifecycle/active${query}`);
  }
}



// Singleton instance
window.api = new JarvisApi();
