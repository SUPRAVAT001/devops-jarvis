/**
 * DevOps Jarvis — Application Controller v4.0
 *
 * Single-page application orchestrator.
 * Uses window.JarvisService exclusively — no direct backend calls.
 * Replace mock-service.js with real-service.js to connect FastAPI.
 */
'use strict';

/* ══════════════════════════════════════════════════════════════════════════
   APP STATE
   ══════════════════════════════════════════════════════════════════════════ */
const App = {
  state: {
    page:          'dashboard',
    activeTaskId:  null,
    pollTimer:     null,
    deployFilters: { environment: 'all', status: 'all', search: '' },
    actFilters:    { type: 'all', environment: 'all', search: '' },
    taskHistory:   [],          // recently submitted task IDs
    approvalCache: {},          // approvalId → approval object
    systemStatus:  null,
    selectedDeplId: null,
    confirmPending: null,       // pending confirmation {resolve, reject}
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   PAGE TITLES
   ══════════════════════════════════════════════════════════════════════════ */
const PAGE_TITLES = {
  dashboard:      'Dashboard',
  agent:          'AI Agent',
  pipelines:      'CI/CD Pipelines',
  deployments:    'Deployments',
  infrastructure: 'Infrastructure',
  containers:     'Containers & Kubernetes',
  logs:           'AI Log Analysis',
  monitoring:     'Monitoring & Alerts',
  incidents:      'Incident Management',
  automation:     'Automation',
  security:       'Security',
  integrations:   'Integrations',
  settings:       'Settings',
};

/* ══════════════════════════════════════════════════════════════════════════
   BOOTSTRAP
   ══════════════════════════════════════════════════════════════════════════ */
document.addEventListener('DOMContentLoaded', () => {
  App.init();
});

App.init = async function () {
  Util.setGreeting();
  Nav.init();
  Search.init();
  Modal.init();
  Toast.init();

  // Sync identity from service
  const user = JarvisService.getUser();
  Util.setText('sidebar-user-name', user.user_id);
  Util.setText('tenant-display', user.tenant_id);
  Util.setVal('tenant-select', user.tenant_id);
  Util.setVal('auth-user-id', user.user_id);
  Util.setVal('auth-tenant-id', user.tenant_id);

  // Demo mode badge
  if (window.JarvisServiceMode === 'DEMO') {
    document.getElementById('demo-badge')?.removeAttribute('hidden');
  }

  // Restore saved theme
  const savedTheme = localStorage.getItem('jarvis_theme');
  if (savedTheme === 'dark') document.documentElement.classList.add('dk');

  // Service event listeners
  JarvisService.on('task', task => {
    if (task.task_id === App.state.activeTaskId) {
      Pages.agent.renderTask(task);
      Pages.dashboard.updateActiveCount();
    }
    if (task.status === 'SUCCESS' || task.status === 'FAILED' || task.status === 'ROLLED_BACK') {
      const icons = { SUCCESS: '🎉', FAILED: '❌', ROLLED_BACK: '↩️', REJECTED: '🚫' };
      Toast.show(task.status === 'SUCCESS' ? 'success' : 'error',
        `Task ${task.status.toLowerCase()}`,
        task.prompt.slice(0, 60) + '…');
    }
  });

  JarvisService.on('approval', appr => {
    Pages.agent.refreshApprovals();
    Pages.dashboard.refreshApprovals();
    if (appr.status === 'pending') {
      Toast.show('warning', 'Approval required', 'A high-risk operation needs your review.');
    }
  });

  JarvisService.on('deployment', () => {
    if (App.state.page === 'deployments') Pages.deployments.refresh();
  });

  JarvisService.on('activity', () => {
    Pages.dashboard.refreshActivity();
    if (App.state.page === 'activity') Pages.activity.refresh();
  });

  JarvisService.on('user', user => {
    Util.setText('sidebar-user-name', user.user_id);
    Util.setText('tenant-display', user.tenant_id);
  });

  // Initial page load
  Nav.navigate('dashboard');
  Pages.dashboard.init();

  // Background refresh
  setInterval(Pages.dashboard.refreshApprovals.bind(Pages.dashboard), 8000);
};

/* ══════════════════════════════════════════════════════════════════════════
   NAVIGATION
   ══════════════════════════════════════════════════════════════════════════ */
const Nav = {
  init() {
    document.querySelectorAll('.nav-item[data-page]').forEach(el => {
      el.addEventListener('click', () => Nav.navigate(el.dataset.page));
      el.addEventListener('keydown', e => {
        if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); Nav.navigate(el.dataset.page); }
      });
    });
    // Keyboard shortcut: ⌘K / Ctrl+K → search
    document.addEventListener('keydown', e => {
      if ((e.metaKey || e.ctrlKey) && e.key === 'k') { e.preventDefault(); Search.open(); }
      if (e.key === 'Escape') {
        document.querySelectorAll('.modal-overlay.active').forEach(m => m.classList.remove('active'));
      }
    });
  },

  navigate(pageId) {
    if (!PAGE_TITLES[pageId]) return;
    const prev = App.state.page;

    // Hide old page
    document.getElementById('page-' + prev)?.classList.remove('active');
    document.querySelector('.nav-item.active')?.classList.remove('active');

    // Show new page
    App.state.page = pageId;
    document.getElementById('page-' + pageId)?.classList.add('active');
    document.querySelector(`.nav-item[data-page="${pageId}"]`)?.classList.add('active');
    Util.setText('header-page-title', PAGE_TITLES[pageId]);
    window.scrollTo(0, 0);

    // Close any open overlays or drawers when switching pages
    Pages.deployments?.closeDetail();
    if (prev && prev !== pageId && typeof Pages[prev]?.unmount === 'function') {
      Pages[prev].unmount();
    }

    // Mount page
    Pages[pageId]?.mount();
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   PAGES
   ══════════════════════════════════════════════════════════════════════════ */
const Pages = {};

/* ── DASHBOARD ─────────────────────────────────────────────────────────── */
Pages.dashboard = {
  async init() { await this.refresh(); },

  mount() { this.refresh(); },

  async refresh() {
    await Promise.allSettled([
      this.refreshStatus(),
      this.refreshApprovals(),
      this.refreshActivity(),
      this.updateActiveCount(),
    ]);
    this.refreshDeploymentCount();
  },

  async refreshStatus() {
    try {
      const s = await JarvisService.getStatus();
      App.state.systemStatus = s;

      // Header dots
      this._setDot('k8s-dot',  s.kubernetes?.connected, 'dot-green');
      this._setDot('pg-dot',   s.postgres?.connected,   'dot-green');
      this._setDot('opa-dot',  s.policy_engine?.active, 'dot-purple');
      Util.setText('llm-text', `LLM: ${s.llm?.provider?.split(' ')[0] || '—'}`);

      // Dashboard stat cards
      this._setDashStatus('dash-k8s-status', 'dash-k8s-dot', s.kubernetes?.connected, 'Ready', 'Offline');
      this._setDashStatus('dash-pg-status',  'dash-pg-dot',  s.postgres?.connected,   'Active','Offline');
      Util.setText('dash-k8s-sub', s.kubernetes?.cluster || 'Minikube');

      // Infra page mirrors
      this._mirrorStatus('infra-k8s', s.kubernetes?.connected, `v${s.kubernetes?.version || '—'}`, 'Connected', 'Offline');
      this._mirrorStatus('infra-pg',  s.postgres?.connected,   s.postgres?.version || '—', 'Connected', 'Offline');
      this._mirrorStatus('infra-opa', s.policy_engine?.active, s.policy_engine?.mode || '—', 'Active', 'Offline');
      Util.setText('infra-llm-badge', s.llm?.model || '—');
    } catch (_) { /* silent — retain previous state */ }
  },

  _setDot(id, ok, cls) {
    const el = document.getElementById(id);
    if (!el) return;
    el.className = 'pulse-dot ' + (ok ? cls : 'dot-offline');
  },

  _setDashStatus(statId, dotId, ok, onTxt, offTxt) {
    const stat = document.getElementById(statId);
    if (stat) {
      stat.textContent = ok ? `● ${onTxt}` : `● ${offTxt}`;
      stat.style.color = ok ? 'var(--ok)' : 'var(--er)';
    }
    this._setDot(dotId, ok, 'dot-green');
  },

  _mirrorStatus(prefix, ok, sub, onTxt, offTxt) {
    const badge = document.getElementById(prefix + '-badge');
    const dot   = document.getElementById(prefix + '-dot');
    if (badge) { badge.textContent = ok ? onTxt : offTxt; badge.className = ok ? 'badge badge-ok' : 'badge badge-er'; }
    if (dot)   { dot.className = 'pulse-dot ' + (ok ? 'dot-green' : 'dot-offline'); }
    const sub2 = document.getElementById(prefix + '-sub');
    if (sub2) sub2.textContent = sub;
  },

  async refreshApprovals() {
    try {
      const list = await JarvisService.listApprovals();
      const count = list.length;

      // Nav badge
      const navBadge = document.getElementById('nav-approval-badge');
      if (navBadge) {
        navBadge.textContent = count;
        navBadge.classList.toggle('visible', count > 0);
      }

      // Dash stat
      const dashCount = document.getElementById('dash-pending-approvals');
      if (dashCount) { dashCount.textContent = count; dashCount.style.color = count > 0 ? 'var(--wn)' : ''; }

      // Dashboard approval banner
      const banner = document.getElementById('dash-approval-banner');
      if (banner) {
        if (count > 0) {
          banner.removeAttribute('hidden');
          const a = list[0];
          Util.setText('dash-appr-summary', `${a.environment} / ${a.target} — ${a.risk_level} risk`);
          document.getElementById('dash-appr-review-btn')?.setAttribute('data-approval-id', a.approval_id);
        } else {
          banner.setAttribute('hidden', '');
        }
      }

      // Also refresh agent approvals list
      Pages.agent.refreshApprovals(list);
    } catch (_) {}
  },

  async refreshActivity() {
    const el = document.getElementById('dash-activity');
    if (!el) return;
    try {
      let events = [];
      if (window.api && typeof window.api.listControlLoopEvents === 'function') {
        events = await window.api.listControlLoopEvents({ limit: 5 });
      } else {
        events = await JarvisService.listActivity({ limit: 5 });
      }
      if (!events || !events.length) {
        el.innerHTML = '<div class="tl-item"><span class="audit-empty">No recent control-loop activity.</span></div>';
        return;
      }
      el.innerHTML = events.map(e => `
        <div class="tl-item ${Util.eventCls(e.status)}">
          <div class="tl-title">${Util.escHtml(e.event_type || e.summary)}</div>
          <div class="tl-time">${Util.escHtml(e.aggregate_id || e.environment || 'system')} · ${Util.relTime(e.timestamp || e.created_at)}</div>
        </div>`).join('');
    } catch (_) {
      el.innerHTML = '<div class="tl-item"><span class="audit-empty">Failed to load activity.</span></div>';
    }
  },

  async updateActiveCount() {
    try {
      const tasks = await JarvisService.listTasks();
      const active = tasks.filter(t => !['SUCCESS','FAILED','REJECTED','ROLLED_BACK','CANCELLED','APPROVAL_EXPIRED'].includes(t.status)).length;
      Util.setText('dash-active-tasks', active);
    } catch (_) {}
  },

  async refreshDeploymentCount() {
    try {
      const deps = await JarvisService.listDeployments();
      Util.setText('dash-deployments', deps.length);
    } catch (_) {}
  },
};

/* ── AI AGENT ──────────────────────────────────────────────────────────── */
Pages.agent = {
  _pollTimer: null,

  mount() {
    this.refreshApprovals();
    if (App.state.activeTaskId) {
      JarvisService.getTask(App.state.activeTaskId).then(t => this.renderTask(t)).catch(() => {});
    }
  },

  async submit(prompt, environment, namespace) {
    if (!prompt.trim()) return;

    const submitBtn = document.getElementById('task-submit-btn');
    Util.setLoading(submitBtn, true, '<i class="fas fa-bolt"></i><span class="btn-text">Ask Jarvis</span>');

    try {
      const task = await JarvisService.createTask(prompt, environment, namespace);
      App.state.activeTaskId = task.task_id;
      App.state.taskHistory.unshift(task.task_id);
      if (App.state.taskHistory.length > 10) App.state.taskHistory.length = 10;

      // Show result panel
      document.getElementById('active-task-container').style.display = 'block';
      this.renderTask(task);
      Toast.show('info', 'Request submitted', task.prompt.slice(0, 60) + '…');

      // Render task label
      Util.setText('agent-task-label', prompt.length > 70 ? prompt.slice(0, 70) + '…' : prompt);

      // Navigate to agent if not already there
      if (App.state.page !== 'agent') Nav.navigate('agent');
    } catch (err) {
      Toast.show('error', 'Submission failed', err.message);
    } finally {
      Util.setLoading(submitBtn, false, '<i class="fas fa-bolt"></i><span class="btn-text">Ask Jarvis</span>');
    }
  },

  renderTask(task) {
    const st = (task.status || '').toUpperCase();

    // Status badge
    const badge = document.getElementById('active-task-status');
    if (badge) {
      badge.textContent  = st;
      badge.className    = 'badge ' + Util.statusBadgeCls(st);
    }

    // Task ID display
    Util.setText('active-task-id', task.task_id);

    // Human-facing progress bar
    this.renderHumanSteps(st);

    // Risk badge
    const riskEl = document.getElementById('task-risk-badge');
    if (riskEl && task.risk_level) {
      riskEl.textContent = task.risk_level + ' RISK';
      riskEl.className   = 'badge ' + ({ LOW: 'badge-ok', MEDIUM: 'badge-wn', HIGH: 'badge-er' }[task.risk_level] || 'badge-nt');
      riskEl.parentElement?.removeAttribute('hidden');
    }

    // Risk reason
    if (task.risk_reason) Util.setText('task-risk-reason', task.risk_reason);

    // 15-stage technical stepper
    this.renderPipelineStepper(st, task.current_step);

    // Approval panel inside agent
    if (st === 'AWAITING_APPROVAL' || st === 'REJECTED') {
      this.refreshApprovals();
    }

    // Show expand details on technical label
    const envLabel = document.getElementById('task-env-label');
    if (envLabel) envLabel.textContent = `${task.environment} / ${task.namespace}`;
  },

  HUMAN_STEPS: ['hstep-request', 'hstep-plan', 'hstep-approval', 'hstep-execute', 'hstep-verify'],
  HUMAN_STEP_MAP: {
    RECEIVED: [0], PARSING_INTENT: [0,1], INTENT_PARSED: [0,1],
    ASSESSING_REQUEST_RISK: [0,1], REQUEST_RISK_ASSESSED: [0,1],
    PLANNING: [0,1], PLAN_READY: [0,1], ASSESSING_PLAN_RISK: [0,1],
    PLAN_RISK_ASSESSED: [0,1], CHECKING_POLICY: [0,1], POLICY_PASSED: [0,1],
    AWAITING_APPROVAL: [0,1,2], APPROVED: [0,1,2,3],
    SIMULATING: [0,1,2,3], SIMULATION_PASSED: [0,1,2,3],
    EXECUTING: [0,1,2,3], VERIFYING: [0,1,2,3,4], SUCCESS: [0,1,2,3,4],
    FAILED: [0,1,2,3], ROLLED_BACK: [0,1,2,3],
  },
  FAILED_STATES: new Set(['FAILED','REJECTED','ROLLED_BACK','SIMULATION_FAILED','INTENT_FAILED','PLANNING_FAILED','APPROVAL_EXPIRED','CANCELLED']),

  renderHumanSteps(status) {
    const done = this.HUMAN_STEP_MAP[status] || [];
    const isFail = this.FAILED_STATES.has(status);

    this.HUMAN_STEPS.forEach((id, idx) => {
      const el  = document.getElementById(id);
      if (!el) return;
      const dot = el.querySelector('.task-step-dot');
      el.className = 'task-step';
      if (status === 'SUCCESS' && done.includes(idx)) {
        el.classList.add('done'); if (dot) dot.innerHTML = '✓';
      } else if (done.includes(idx)) {
        const isActive = idx === done[done.length - 1];
        if (isActive && !isFail) { el.classList.add('active'); if (dot) dot.innerHTML = idx + 1; }
        else { el.classList.add('done'); if (dot) dot.innerHTML = '✓'; }
      } else if (isFail && idx === done.length) {
        el.classList.add('failed'); if (dot) dot.innerHTML = '✕';
      } else {
        if (dot) dot.innerHTML = idx + 1;
      }
    });
  },

  // Pipeline stages (M1 state machine)
  PIPELINE_STAGES: [
    { id: 'RECEIVED',               label: 'Request Received' },
    { id: 'PARSING_INTENT',         label: 'Parsing Intent' },
    { id: 'INTENT_PARSED',          label: 'Intent Validated' },
    { id: 'ASSESSING_REQUEST_RISK', label: 'Request Risk Assessment' },
    { id: 'REQUEST_RISK_ASSESSED',  label: 'Risk Level Determined' },
    { id: 'PLANNING',               label: 'Deterministic Planning' },
    { id: 'PLAN_READY',             label: 'Plan Generated' },
    { id: 'ASSESSING_PLAN_RISK',    label: 'Plan Risk Assessment' },
    { id: 'PLAN_RISK_ASSESSED',     label: 'Plan Risk Evaluated' },
    { id: 'CHECKING_POLICY',        label: 'OPA Policy Check' },
    { id: 'POLICY_PASSED',          label: 'Policy Cleared' },
    { id: 'AWAITING_APPROVAL',      label: 'Awaiting Human Approval' },
    { id: 'APPROVED',               label: 'Approved' },
    { id: 'SIMULATING',             label: 'Preflight Simulation' },
    { id: 'SIMULATION_PASSED',      label: 'Simulation Passed' },
    { id: 'EXECUTING',              label: 'Executing' },
    { id: 'VERIFYING',              label: 'Verifying Rollout' },
    { id: 'SUCCESS',                label: 'Completed Successfully' },
  ],
  FAIL_STATES: new Set(['FAILED','ROLLED_BACK','SIMULATION_FAILED','INTENT_FAILED','PLANNING_FAILED','REJECTED','APPROVAL_EXPIRED','CANCELLED']),

  renderPipelineStepper(status, currentStep) {
    const el = document.getElementById('pipeline-stepper');
    if (!el) return;

    const norm = (status || '').toUpperCase();
    const cur  = (currentStep || norm).toUpperCase();
    const isFail = this.FAIL_STATES.has(norm);

    let activeIdx = this.PIPELINE_STAGES.findIndex(s => s.id === cur || s.id === norm);
    if (norm === 'SUCCESS') activeIdx = this.PIPELINE_STAGES.length - 1;
    if (norm === 'AWAITING_APPROVAL') activeIdx = this.PIPELINE_STAGES.findIndex(s => s.id === 'AWAITING_APPROVAL');
    if (norm === 'APPROVED') activeIdx = this.PIPELINE_STAGES.findIndex(s => s.id === 'APPROVED');

    el.innerHTML = this.PIPELINE_STAGES.map((stage, idx) => {
      let cls = 'step-row';
      let ind = String(idx + 1);
      if (norm === 'SUCCESS') { cls += ' step-passed'; ind = '✓'; }
      else if (norm === 'AWAITING_APPROVAL' && idx === activeIdx) { cls += ' step-awaiting'; ind = '⏳'; }
      else if (norm === 'AWAITING_APPROVAL' && idx < activeIdx)   { cls += ' step-passed'; ind = '✓'; }
      else if (isFail && idx === activeIdx) { cls += ' step-failed'; ind = '✕'; }
      else if (idx < activeIdx) { cls += ' step-passed'; ind = '✓'; }
      else if (idx === activeIdx) { cls += ' step-current'; ind = '<span class="spin" style="display:inline-block">⟳</span>'; }
      else { cls += ' step-pending'; }

      return `<div class="${cls}" role="listitem">
        <div class="step-indicator">${ind}</div>
        <div class="step-info">
          <div class="step-name">${Util.escHtml(stage.label)}</div>
          ${isFail && idx === activeIdx ? '<div class="step-error-label">Pipeline halted at this stage</div>' : ''}
        </div>
      </div>`;
    }).join('');

    // Auto-scroll to active step
    const activeRow = el.querySelector('.step-current, .step-awaiting');
    activeRow?.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  },

  async refreshApprovals(listArg) {
    const container = document.getElementById('approval-cards-list');
    const countBadge = document.getElementById('pending-approval-count');
    if (!container) return;

    try {
      const list = listArg || await JarvisService.listApprovals();
      // Cache
      list.forEach(a => { App.state.approvalCache[a.approval_id] = a; });

      if (countBadge) {
        countBadge.textContent = list.length;
        countBadge.style.display = list.length > 0 ? 'inline-flex' : 'none';
      }

      if (!list.length) {
        container.innerHTML = `<div class="no-approvals-state">
          <i class="fas fa-shield-halved"></i>
          <div>All operations within autonomous policy bounds.</div>
          <div style="margin-top:4px;opacity:.6">No pending approvals.</div>
        </div>`;
        return;
      }

      container.innerHTML = list.map(a => `
        <div class="approval-item">
          <div class="approval-item-header">
            <div>
              <div class="approval-item-title">${Util.escHtml(a.target || a.action_id)}</div>
              <div class="approval-item-meta">${Util.escHtml(a.environment)} · ${Util.escHtml(a.action_id)}</div>
            </div>
            <span class="badge ${a.risk_level === 'HIGH' ? 'badge-er' : 'badge-wn'}">${Util.escHtml(a.risk_level)} RISK</span>
          </div>
          <div class="approval-reason">${Util.escHtml(a.reason)}</div>
          <div style="font-size:11.5px;color:var(--sub);margin-top:6px">
            <i class="fas fa-clock"></i> Expires ${Util.relTime(a.expires_at)}
            &nbsp;·&nbsp; <i class="fas fa-user"></i> ${Util.escHtml(a.requester_id)}
          </div>
          <div class="approval-actions" style="margin-top:10px">
            <button class="btn btn-success btn-sm" onclick="Pages.agent.openApprovalModal('${Util.escHtml(a.approval_id)}')">
              <i class="fas fa-gavel"></i> Review &amp; Decide
            </button>
          </div>
        </div>`).join('');
    } catch (err) {
      container.innerHTML = `<div class="no-approvals-state"><i class="fas fa-exclamation-triangle"></i><div>Failed to load approvals.</div></div>`;
    }
  },

  openApprovalModal(approvalId) {
    const a = App.state.approvalCache[approvalId];
    if (!a) return;
    App.state.pendingApprovalId = approvalId;

    const det = document.getElementById('modal-approval-details');
    if (det) {
      det.innerHTML = `
        <div class="modal-section-label" style="margin-bottom:10px">Operation Details</div>
        ${Util.modalRow('Target',       a.target)}
        ${Util.modalRow('Environment',  a.environment)}
        ${Util.modalRow('Action',       a.action_id, 'mono-id')}
        ${Util.modalRow('Requester',    a.requester_id)}
        ${Util.modalRow('Risk Level',   `<span class="badge ${a.risk_level === 'HIGH' ? 'badge-er' : 'badge-wn'}">${a.risk_level}</span>`)}
        ${Util.modalRow('Blast Radius', a.blast_radius)}
        ${Util.modalRow('Rollback',     a.rollback_plan)}
        ${Util.modalRow('Expires',      Util.fmtTime(a.expires_at))}
        <div class="safety-notice"><div class="safety-notice-title"><i class="fas fa-shield"></i> Safety Guarantees</div>
          Rollback plan is pre-committed. Rejection triggers zero infrastructure changes.
        </div>
        <div style="margin-top:12px;font-size:13px;color:var(--mu)">${Util.escHtml(a.reason)}</div>`;
    }
    Util.setVal('approval-comment', '');
    Modal.open('approval-decision-modal');
  },

  async handleApprove() {
    const id = App.state.pendingApprovalId;
    if (!id) return;
    const comment = document.getElementById('approval-comment')?.value || '';
    const btn = document.getElementById('modal-confirm-approve');
    Util.setLoading(btn, true, '<i class="fas fa-check"></i> Approve &amp; Resume');
    try {
      await JarvisService.approve(id, comment);
      Modal.close('approval-decision-modal');
      Toast.show('success', 'Operation approved', 'Execution resuming…');
      Pages.agent.refreshApprovals();
      Pages.dashboard.refreshApprovals();
    } catch (err) {
      Toast.show('error', 'Approval failed', err.message);
    } finally {
      Util.setLoading(btn, false, '<i class="fas fa-check"></i> Approve &amp; Resume');
    }
  },

  async handleReject() {
    const id = App.state.pendingApprovalId;
    if (!id) return;
    const comment = document.getElementById('approval-comment')?.value || '';
    const confirmed = await Modal.confirm('Reject Operation', 'This will abort the task with no infrastructure changes. Continue?');
    if (!confirmed) return;
    const btn = document.getElementById('modal-confirm-reject');
    Util.setLoading(btn, true, '<i class="fas fa-ban"></i> Reject');
    try {
      await JarvisService.reject(id, comment);
      Modal.close('approval-decision-modal');
      Toast.show('warning', 'Operation rejected', 'Task has been cancelled.');
      Pages.agent.refreshApprovals();
      Pages.dashboard.refreshApprovals();
    } catch (err) {
      Toast.show('error', 'Rejection failed', err.message);
    } finally {
      Util.setLoading(btn, false, '<i class="fas fa-ban"></i> Reject');
    }
  },
};

/* ── DEPLOYMENTS ───────────────────────────────────────────────────────── */
Pages.deployments = {
  mount() { this.refresh(); },

  async refresh() {
    const listEl = document.getElementById('depl-list');
    if (!listEl) return;
    listEl.innerHTML = Util.skeletonRows(4);
    try {
      const deps = await JarvisService.listDeployments(App.state.deployFilters);
      if (!deps.length) {
        listEl.innerHTML = Util.emptyState('server', 'No deployments found', 'Try adjusting filters or ask Jarvis to deploy a service.');
        return;
      }
      listEl.innerHTML = deps.map(d => this.renderRow(d)).join('');
    } catch (err) {
      listEl.innerHTML = Util.errorState('Failed to load deployments: ' + err.message);
    }
  },

  renderRow(d) {
    const isReady = d.ready_replicas >= d.replicas;
    const statusCls = { Healthy: 'badge-ok', Warning: 'badge-wn', Failed: 'badge-er' }[d.status] || 'badge-nt';
    return `
      <tr class="depl-row" data-id="${d.id}" onclick="Pages.deployments.openDetail('${d.id}')" style="cursor:pointer" tabindex="0">
        <td><div class="depl-name">${Util.escHtml(d.name)}</div><div class="depl-ns">${Util.escHtml(d.namespace)}</div></td>
        <td><span class="env-tag env-${d.environment}">${Util.escHtml(d.environment)}</span></td>
        <td class="mono-id" style="font-size:12px">${Util.escHtml(d.image)}</td>
        <td>${d.ready_replicas}/${d.replicas} ${isReady ? '<span style="color:var(--ok)">✓</span>' : '<span style="color:var(--wn)">⚠</span>'}</td>
        <td><span class="badge ${statusCls}">${Util.escHtml(d.status)}</span></td>
        <td class="depl-meta">${Util.relTime(d.last_deployed_at)}</td>
      </tr>`;
  },

  async openDetail(id) {
    App.state.selectedDeplId = id;
    const panel = document.getElementById('depl-detail-panel');
    const overlay = document.getElementById('depl-detail-overlay');
    if (!panel || !overlay) return;
    overlay.removeAttribute('hidden');
    overlay.classList.add('active');
    panel.innerHTML = '<div style="padding:32px;text-align:center;color:var(--sub)"><i class="fas fa-circle-notch spin"></i> Loading…</div>';
    try {
      const d = await JarvisService.getDeployment(id);
      const isReady = d.ready_replicas >= d.replicas;
      const statusCls = { Healthy: 'badge-ok', Warning: 'badge-wn', Failed: 'badge-er' }[d.status] || 'badge-nt';
      panel.innerHTML = `
        <div class="detail-header">
          <div>
            <div class="detail-title">${Util.escHtml(d.name)}</div>
            <div class="detail-sub">${Util.escHtml(d.namespace)} · ${Util.escHtml(d.environment)}</div>
          </div>
          <div class="row" style="gap:8px">
            <span class="badge ${statusCls}">${Util.escHtml(d.status)}</span>
            <button class="btn btn-sm" onclick="Pages.deployments.closeDetail()">✕</button>
          </div>
        </div>
        <div class="detail-body">
          ${Util.detailRow('Image',     d.image, true)}
          ${Util.detailRow('Replicas',  `${d.ready_replicas}/${d.replicas} ready`)}
          ${Util.detailRow('Strategy',  d.strategy)}
          ${Util.detailRow('Namespace', d.namespace)}
          ${Util.detailRow('Environment', d.environment)}
          ${Util.detailRow('Created',   Util.fmtTime(d.created_at))}
          ${Util.detailRow('Last deployed', Util.relTime(d.last_deployed_at))}
          ${d.last_task_id ? Util.detailRow('Last task', `<span class="mono-id">${d.last_task_id.slice(0,16)}…</span>`) : ''}
        </div>
        <div style="padding:16px;border-top:1px solid var(--bd);display:flex;gap:8px;flex-wrap:wrap">
          <button class="btn btn-primary btn-sm" onclick="Pages.deployments.deployNew('${Util.escHtml(d.name)}','${Util.escHtml(d.environment)}')">
            <i class="fas fa-bolt"></i> Ask Jarvis to deploy
          </button>
          <button class="btn btn-sm" onclick="Pages.deployments.closeDetail()">Close</button>
        </div>`;
    } catch (err) {
      panel.innerHTML = Util.errorState('Failed to load deployment: ' + err.message);
    }
  },

  closeDetail() {
    const overlay = document.getElementById('depl-detail-overlay');
    if (overlay) {
      overlay.setAttribute('hidden', '');
      overlay.classList.remove('active');
    }
  },

  deployNew(name, env) {
    this.closeDetail();
    const ta = document.getElementById('prompt-input');
    if (ta) ta.value = `Deploy ${name} latest version to ${env}`;
    Nav.navigate('agent');
  },

  setEnvFilter(env) {
    App.state.deployFilters.environment = env;
    document.querySelectorAll('#depl-env-tabs .tab-btn').forEach(b => b.classList.toggle('active', b.dataset.env === env));
    this.refresh();
  },

  setSearch(q) {
    App.state.deployFilters.search = q;
    clearTimeout(this._searchTimer);
    this._searchTimer = setTimeout(() => this.refresh(), 300);
  },
};

/* ── INFRASTRUCTURE ─────────────────────────────────────────────────────── */
Pages.infrastructure = {
  mount() { this.refresh(); },

  async refresh() {
    await Promise.allSettled([
      this.refreshStatus(),
      this.refreshWorkloads(),
      this.refreshNamespaces(),
    ]);
  },

  async refreshStatus() {
    try {
      const s = await JarvisService.getStatus();
      // Mirror to infra page (done in dashboard.refreshStatus too)
      Pages.dashboard._mirrorStatus('infra-k8s', s.kubernetes?.connected, s.kubernetes?.version ? `v${s.kubernetes.version}` : '—', 'Connected', 'Offline');
      Pages.dashboard._mirrorStatus('infra-pg',  s.postgres?.connected,   s.postgres?.version || '—', 'Connected', 'Offline');
      Pages.dashboard._mirrorStatus('infra-opa', s.policy_engine?.active, s.policy_engine?.mode || '—', 'Active', 'Offline');
      Util.setText('infra-llm-badge', s.llm?.model || '—');
      Util.setText('infra-cluster-name', s.kubernetes?.cluster || '—');
      Util.setText('infra-k8s-version',  s.kubernetes?.version ? 'v' + s.kubernetes.version : '—');
      Util.setText('infra-pg-version',   s.postgres?.version || '—');
      Util.setText('infra-opa-rules',    s.policy_engine?.rules ? s.policy_engine.rules + ' rules' : '—');
    } catch (_) {}
  },

  async refreshWorkloads() {
    const el = document.getElementById('infra-workloads-list');
    if (!el) return;
    el.innerHTML = Util.skeletonRows(3);
    try {
      const ws = await JarvisService.listWorkloads();
      if (!ws.length) { el.innerHTML = Util.emptyState('server', 'No workloads detected'); return; }
      el.innerHTML = ws.map(w => {
        const ok = w.ready_replicas >= w.replicas;
        return `<div class="workload-item">
          <div>
            <div class="workload-name">${Util.escHtml(w.name)}</div>
            <div class="workload-meta">${Util.escHtml(w.namespace)} · <span class="workload-image">${Util.escHtml(w.image)}</span></div>
          </div>
          <span class="${ok ? 'ws-ready' : 'ws-progressing'}">${w.ready_replicas}/${w.replicas}${ok ? ' ✓' : ''}</span>
        </div>`;
      }).join('');
      // Also sync to deployments page container
      const el2 = document.getElementById('workloads-list');
      if (el2) el2.innerHTML = el.innerHTML;
    } catch (err) {
      el.innerHTML = Util.errorState(err.message);
    }
  },

  async refreshNamespaces() {
    const el = document.getElementById('infra-namespaces');
    if (!el) return;
    try {
      const ns = await JarvisService.listNamespaces();
      el.innerHTML = ns.map(n => `
        <div class="infra-ns-row">
          <div><span class="badge badge-ok" style="margin-right:8px">●</span>${Util.escHtml(n.name)}</div>
          <div style="font-size:12px;color:var(--mu)">${n.workloads} workload${n.workloads !== 1 ? 's' : ''}</div>
        </div>`).join('') || '<div class="audit-empty">No namespaces found.</div>';
    } catch (_) {}
  },
};

/* ── NEW PAGES ──────────────────────────────────────────────────────────── */
Pages.pipelines = { mount() {} };
Pages.containers = { mount() {} };
Pages.logs = { mount() {} };
Pages.monitoring = { mount() {} };
Pages.incidents = { mount() {} };
Pages.automation = { mount() {} };
Pages.security = { mount() {} };
Pages.integrations = { mount() {} };

/* ── ACTIVITY ───────────────────────────────────────────────────────────── */
Pages.activity = {
  _pollTimer: null,
  _inFlight: false,
  _reqSeq: 0,
  _events: [],

  async mount() {
    await this.refresh();
    if (!this._pollTimer) {
      this._pollTimer = setInterval(() => {
        if (App.state.page === 'activity' && document.visibilityState !== 'hidden') {
          this.refresh(true).catch(() => {});
        }
      }, 10000);
    }
  },

  unmount() {
    if (this._pollTimer) {
      clearInterval(this._pollTimer);
      this._pollTimer = null;
    }
    this._inFlight = false;
  },

  async refresh(silent = false) {
    if (this._inFlight) return;
    this._inFlight = true;
    const seq = ++this._reqSeq;
    const container = document.getElementById('activity-list') || document.getElementById('ar');
    if (!silent && container) {
      container.innerHTML = '<div class="loading-spinner">Loading control-loop events…</div>';
    }
    try {
      const data = window.api && typeof window.api.listControlLoopEvents === 'function'
        ? await window.api.listControlLoopEvents({ limit: 50, offset: 0 })
        : await JarvisService.listActivity({ limit: 50 });
      if (seq === this._reqSeq) {
        this._events = Array.isArray(data) ? data : (data?.events || []);
        this.render();
      }
    } catch (err) {
      if (seq === this._reqSeq && container) {
        container.innerHTML = `<div class="error-banner">Failed to load control-loop events: ${Util.escHtml(err.message)} <button class="btn btn-sm btn-primary" onclick="Pages.activity.refresh()">Retry</button></div>`;
      }
    } finally {
      this._inFlight = false;
    }
  },

  render() {
    const container = document.getElementById('activity-list') || document.getElementById('ar');
    if (!container) return;
    if (!this._events.length) {
      container.innerHTML = '<div class="empty-state">No control-loop events recorded.</div>';
      return;
    }
    container.innerHTML = this._events.map(e => `
      <div class="activity-row">
        <span class="activity-time">${Util.relTime(e.timestamp || e.created_at)}</span>
        <span class="activity-type"><b>${Util.escHtml(e.event_type || e.summary)}</b></span>
        <span class="activity-target"><code>${Util.escHtml(e.aggregate_id || e.environment || '—')}</code></span>
        <span class="badge ${Util.eventCls(e.status)}">${Util.escHtml(e.status)}</span>
      </div>`).join('');
  }
};

/* ── SETTINGS ───────────────────────────────────────────────────────────── */
Pages.settings = {
  mount() {
    const user = JarvisService.getUser();
    Util.setVal('settings-user-id',   user.user_id);
    Util.setVal('settings-tenant-id', user.tenant_id);
  },

  save() {
    const userId   = document.getElementById('settings-user-id')?.value.trim();
    const tenantId = document.getElementById('settings-tenant-id')?.value.trim();
    if (!userId || !tenantId) { Toast.show('warning', 'Validation error', 'User ID and Tenant ID are required.'); return; }
    JarvisService.setUser(userId, tenantId);
    Util.setVal('auth-user-id',   userId);
    Util.setVal('auth-tenant-id', tenantId);
    Toast.show('success', 'Identity updated', `Now acting as ${userId} / ${tenantId}`);
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   SEARCH
   ══════════════════════════════════════════════════════════════════════════ */
const Search = {
  init() {
    const input = document.getElementById('search-input');
    if (input) {
      input.addEventListener('input', e => this.query(e.target.value));
      input.addEventListener('keydown', e => { if (e.key === 'Escape') this.close(); });
    }
    document.getElementById('search-btn')?.addEventListener('click', () => this.open());
  },
  open() {
    Modal.open('search-modal');
    setTimeout(() => document.getElementById('search-input')?.focus(), 50);
    this.query('');
  },
  close() { Modal.close('search-modal'); },
  async query(q) {
    const res = document.getElementById('search-results');
    if (!res) return;
    if (!q.trim()) {
      res.innerHTML = `<div class="search-hint">Search deployments, tasks, and activity…</div>
        <div class="search-section-label">Quick navigation</div>
        ${Object.entries(PAGE_TITLES).map(([k,v]) => `<div class="search-result-item" onclick="Search.close();Nav.navigate('${k}')"><i class="fas fa-chevron-right" style="color:var(--sub);margin-right:8px"></i>${v}</div>`).join('')}`;
      return;
    }
    res.innerHTML = '<div class="search-hint"><i class="fas fa-circle-notch spin"></i> Searching…</div>';
    try {
      const r = await JarvisService.search(q);
      let html = '';
      if (r.deployments.length) {
        html += '<div class="search-section-label">Deployments</div>';
        html += r.deployments.map(d => `<div class="search-result-item" onclick="Search.close();Pages.deployments.openDetail('${d.id}');Nav.navigate('deployments')"><i class="fas fa-box" style="color:var(--ai2);margin-right:8px"></i>${Util.escHtml(d.name)} <span style="color:var(--sub)">— ${Util.escHtml(d.namespace)}</span></div>`).join('');
      }
      if (r.tasks.length) {
        html += '<div class="search-section-label">Recent Tasks</div>';
        html += r.tasks.map(t => `<div class="search-result-item" onclick="Search.close();App.state.activeTaskId='${t.task_id}';Nav.navigate('agent')"><i class="fas fa-bolt" style="color:var(--ai);margin-right:8px"></i>${Util.escHtml(t.prompt.slice(0,60))}</div>`).join('');
      }
      if (r.activity.length) {
        html += '<div class="search-section-label">Activity</div>';
        html += r.activity.map(e => `<div class="search-result-item" onclick="Search.close();Nav.navigate('activity')"><i class="fas fa-list" style="color:var(--mu);margin-right:8px"></i>${Util.escHtml(e.summary||e.event_type)}</div>`).join('');
      }
      if (!html) html = '<div class="search-hint">No results for "' + Util.escHtml(q) + '"</div>';
      res.innerHTML = html;
    } catch (_) {
      res.innerHTML = '<div class="search-hint">Search unavailable.</div>';
    }
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   MODAL SYSTEM
   ══════════════════════════════════════════════════════════════════════════ */
const Modal = {
  init() {
    // Auth modal
    document.getElementById('btn-auth-modal')?.addEventListener('click', () => Modal.open('auth-modal'));
    document.getElementById('header-user-avatar')?.addEventListener('click', () => Modal.open('auth-modal'));
    document.getElementById('auth-modal-close')?.addEventListener('click', () => Modal.close('auth-modal'));
    document.getElementById('auth-save-btn')?.addEventListener('click', () => Modal.saveIdentity());

    // Approval modal
    document.getElementById('approval-modal-close')?.addEventListener('click', () => Modal.close('approval-decision-modal'));
    document.getElementById('modal-confirm-approve')?.addEventListener('click', () => Pages.agent.handleApprove());
    document.getElementById('modal-confirm-reject')?.addEventListener('click',  () => Pages.agent.handleReject());

    // Confirm modal
    document.getElementById('confirm-ok-btn')?.addEventListener('click',     () => Modal._resolveConfirm(true));
    document.getElementById('confirm-cancel-btn')?.addEventListener('click', () => Modal._resolveConfirm(false));

    // Backdrop click closes
    document.querySelectorAll('.modal-overlay').forEach(o => {
      o.addEventListener('click', e => { if (e.target === o) o.classList.remove('active'); });
    });
    document.getElementById('depl-detail-overlay')?.addEventListener('click', e => {
      if (e.target.id === 'depl-detail-overlay') Pages.deployments.closeDetail();
    });
  },

  open(id)  { document.getElementById(id)?.classList.add('active'); },
  close(id) { document.getElementById(id)?.classList.remove('active'); },

  async saveIdentity() {
    const userId   = document.getElementById('auth-user-id')?.value.trim();
    const tenantId = document.getElementById('auth-tenant-id')?.value.trim();
    if (!userId || !tenantId) return;
    JarvisService.setUser(userId, tenantId);
    Util.setVal('settings-user-id',   userId);
    Util.setVal('settings-tenant-id', tenantId);
    Modal.close('auth-modal');
    Toast.show('success', 'Identity saved', `${userId} / ${tenantId}`);
    Pages.dashboard.refreshApprovals();
  },

  _confirmResolve: null,
  confirm(title, message) {
    return new Promise(resolve => {
      Modal._confirmResolve = resolve;
      Util.setText('confirm-title',   title);
      Util.setText('confirm-message', message);
      Modal.open('confirm-modal');
    });
  },
  _resolveConfirm(val) {
    Modal.close('confirm-modal');
    Modal._confirmResolve?.(val);
    Modal._confirmResolve = null;
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   TOAST SYSTEM
   ══════════════════════════════════════════════════════════════════════════ */
const Toast = {
  init() {
    const c = document.getElementById('toast-container');
    if (!c) {
      const el = document.createElement('div');
      el.id = 'toast-container';
      el.className = 'toast-container';
      document.body.appendChild(el);
    }
  },
  show(type, title, msg = '') {
    const c = document.getElementById('toast-container');
    if (!c) return;
    const icons = { success: 'fa-circle-check', error: 'fa-circle-xmark', warning: 'fa-triangle-exclamation', info: 'fa-circle-info' };
    const el = document.createElement('div');
    el.className = `toast toast-${type}`;
    el.innerHTML = `<div class="toast-icon"><i class="fas ${icons[type]||icons.info}"></i></div>
      <div class="toast-body">
        <div class="toast-title">${Util.escHtml(title)}</div>
        ${msg ? `<div class="toast-msg">${Util.escHtml(msg)}</div>` : ''}
      </div>`;
    c.appendChild(el);
    setTimeout(() => {
      el.classList.add('toast-out');
      el.addEventListener('animationend', () => el.remove(), { once: true });
      setTimeout(() => el.remove(), 400);
    }, 4200);
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   UTILITIES
   ══════════════════════════════════════════════════════════════════════════ */
const Util = {
  escHtml(s) {
    if (s == null) return '';
    return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#039;');
  },
  setText(id, text) { const el = document.getElementById(id); if (el) el.textContent = text ?? ''; },
  setVal(id, val)   { const el = document.getElementById(id); if (el) el.value = val ?? ''; },

  setLoading(btn, loading, html) {
    if (!btn) return;
    btn.disabled = loading;
    if (loading) { btn._restore = btn.innerHTML; btn.innerHTML = '<i class="fas fa-circle-notch spin"></i> '; }
    else          { btn.innerHTML = html ?? btn._restore ?? html; }
  },

  setGreeting() {
    const h = new Date().getHours();
    const g = h < 12 ? 'Good morning' : h < 18 ? 'Good afternoon' : 'Good evening';
    Util.setText('dashboard-greeting', g + '.');
  },

  relTime(iso) {
    if (!iso) return '—';
    const s = Math.floor((Date.now() - new Date(iso)) / 1000);
    if (s < 60) return `${s}s ago`;
    if (s < 3600) return `${Math.floor(s/60)}m ago`;
    if (s < 86400) return `${Math.floor(s/3600)}h ago`;
    return `${Math.floor(s/86400)}d ago`;
  },

  fmtTime(iso) {
    if (!iso) return '—';
    return new Date(iso).toLocaleString([], { month:'short', day:'numeric', hour:'2-digit', minute:'2-digit' });
  },

  eventCls(status) {
    return { success: '', failed: 'er', pending: 'wn' }[status] || '';
  },

  statusBadgeCls(status) {
    const map = {
      SUCCESS: 'badge-ok', POLICY_PASSED: 'badge-ok', SIMULATION_PASSED: 'badge-ok',
      AWAITING_APPROVAL: 'badge-wn', CHECKING_POLICY: 'badge-wn',
      FAILED: 'badge-er', REJECTED: 'badge-er', SIMULATION_FAILED: 'badge-er',
      ROLLED_BACK: 'badge-er',
    };
    return map[status] || 'badge-blue';
  },

  skeletonRows(n) {
    return Array(n).fill('<tr><td colspan="6"><div class="skeleton skeleton-line sk-w-full"></div></td></tr>').join('');
  },

  emptyState(icon, title, msg = '') {
    return `<tr><td colspan="6"><div class="empty-state"><i class="fas fa-${icon}"></i><div class="empty-state-title">${title}</div>${msg ? `<div class="empty-state-sub">${msg}</div>` : ''}</div></td></tr>`;
  },

  errorState(msg) {
    return `<tr><td colspan="6"><div class="empty-state" style="color:var(--er)"><i class="fas fa-exclamation-triangle"></i><div>${msg}</div></div></td></tr>`;
  },

  modalRow(label, value, cls = '') {
    return `<div class="modal-row"><span class="modal-label">${label}</span><span class="${cls}" style="max-width:260px;word-break:break-all;text-align:right">${value}</span></div>`;
  },

  detailRow(label, value, mono = false) {
    return `<div class="detail-row"><div class="detail-label">${label}</div><div class="${mono ? 'mono-id' : ''}">${value}</div></div>`;
  },
};

/* ══════════════════════════════════════════════════════════════════════════
   GLOBAL EVENT WIRING (called from HTML onclick)
   ══════════════════════════════════════════════════════════════════════════ */

// Expose modules globally
window.App   = App;
window.Nav   = Nav;
window.Pages = Pages;
window.Modal = Modal;
window.Search = Search;
window.Toast = Toast;
window.Util  = Util;

// Navigation
window.navigate = (page) => Nav.navigate(page);

// Dashboard quick submit
window.setDashPrompt = (text) => {
  Util.setVal('dash-prompt-input', text);
};
window.dashAskJarvis = () => {
  const p = document.getElementById('dash-prompt-input')?.value?.trim();
  if (!p) return;
  Util.setVal('prompt-input', p);
  Nav.navigate('agent');
  setTimeout(() => {
    document.getElementById('task-form')?.dispatchEvent(new Event('submit', { cancelable: true, bubbles: true }));
  }, 80);
};

// Agent page form
window.handleTaskFormSubmit = async (e) => {
  e?.preventDefault();
  const prompt = document.getElementById('prompt-input')?.value?.trim() || '';
  const env    = document.getElementById('env-select-visible')?.value || 'development';
  const ns     = document.getElementById('ns-input-visible')?.value?.trim() || env;
  Util.setVal('env-select', env);
  Util.setVal('ns-input', ns);
  await Pages.agent.submit(prompt, env, ns);
};

// Tenant select sync
document.addEventListener('DOMContentLoaded', () => {
  document.getElementById('tenant-select')?.addEventListener('change', e => {
    Util.setText('tenant-display', e.target.value);
    JarvisService.setUser(JarvisService.getUser().user_id, e.target.value);
    Toast.show('info', 'Tenant changed', e.target.value);
    Pages.dashboard.refreshApprovals();
  });
});

// Deployment filters
window.setDeployEnvFilter = (env) => Pages.deployments.setEnvFilter(env);
window.deploymentSearch   = (q)   => Pages.deployments.setSearch(q);
window.closeDeployDetail  = ()    => Pages.deployments.closeDetail();


// Settings save
window.handleSettingsSave = () => Pages.settings.save();

// Search
window.openSearch = () => Search.open();
window.closeSearch = () => Search.close();
window.searchQuery = (q) => Search.query(q);

// Theme toggle & select
window.toggleTheme = () => {
  const isDark = document.documentElement.classList.toggle('dk');
  localStorage.setItem('jarvis_theme', isDark ? 'dark' : 'light');
};
window.setTheme = (theme) => {
  if (theme === 'dark') {
    document.documentElement.classList.add('dk');
    localStorage.setItem('jarvis_theme', 'dark');
    Toast.show('info', 'Theme updated', 'Dark theme enabled');
  } else {
    document.documentElement.classList.remove('dk');
    localStorage.setItem('jarvis_theme', 'light');
    Toast.show('info', 'Theme updated', 'Light theme enabled');
  }
};

// Dashboard approval review
window.reviewApproval = (id) => {
  Pages.agent.openApprovalModal(id);
};

// Dashboard approval banner button
document.addEventListener('DOMContentLoaded', () => {
  document.getElementById('dash-appr-review-btn')?.addEventListener('click', e => {
    const id = e.currentTarget.dataset.approvalId;
    if (id) { Nav.navigate('agent'); Pages.agent.openApprovalModal(id); }
  });
});

// Preset chips on agent page
document.addEventListener('DOMContentLoaded', () => {
  document.querySelectorAll('.preset-chip').forEach(chip => {
    chip.addEventListener('click', () => {
      Util.setVal('prompt-input', chip.dataset.prompt || '');
      const env = chip.dataset.env || 'development';
      const env2 = document.getElementById('env-select-visible');
      if (env2) env2.value = env;
      Util.setVal('env-select', env);
      Util.setVal('ns-input', chip.dataset.ns || env);
      Toast.show('info', 'Preset loaded', chip.dataset.prompt?.slice(0, 50) + '…');
    });
  });

  // Env select sync
  document.getElementById('env-select-visible')?.addEventListener('change', e => {
    Util.setVal('env-select', e.target.value);
    Util.setVal('ns-input', e.target.value);
    const nsV = document.getElementById('ns-input-visible');
    if (nsV) nsV.value = e.target.value;
  });
});
