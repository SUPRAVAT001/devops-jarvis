/**
 * DevOps Jarvis — Main UI Controller v3.0
 * Orchestrates all UI interactions: pipeline stepper, task polling,
 * approval workflow, audit stream, and workload inspector.
 */

/* ==========================================================================
   PIPELINE STAGE DEFINITIONS (LLD v1.1 State Machine)
   ========================================================================== */
const PIPELINE_STAGES = [
  { id: 'PARSING_INTENT',         name: '1. Parsing Intent',          desc: 'LLM extracts structured IntentSchema (Zone 0→1)' },
  { id: 'INTENT_PARSED',          name: '2. Intent Validated',        desc: 'Pydantic validation confirms required attributes' },
  { id: 'ASSESSING_REQUEST_RISK', name: '3. Intent Risk Assessment',  desc: 'Deterministic Stage 1 risk scorer' },
  { id: 'REQUEST_RISK_ASSESSED',  name: '4. Intent Risk Verified',    desc: 'Impact classified: Low / Medium / High' },
  { id: 'PLANNING',               name: '5. Deterministic Planning',  desc: 'Generating declarative deployment & rollback plan' },
  { id: 'PLAN_READY',             name: '6. Plan Ready',              desc: 'Idempotency key & workload spec generated' },
  { id: 'ASSESSING_PLAN_RISK',    name: '7. Plan Risk Assessment',    desc: 'Deterministic Stage 2 plan risk scorer' },
  { id: 'PLAN_RISK_ASSESSED',     name: '8. Plan Risk Evaluated',     desc: 'Surge, namespace & replicas reviewed' },
  { id: 'CHECKING_POLICY',        name: '9. OPA Policy Gate',         desc: 'Rego policy: bounded-autonomy authority check' },
  { id: 'POLICY_PASSED',          name: '10. Policy Clearance',       desc: 'Autonomous execution authorized' },
  { id: 'SIMULATING',             name: '11. Environment Simulation', desc: 'Dry-run preflight checks on target cluster' },
  { id: 'SIMULATION_PASSED',      name: '12. Preflight Passed',       desc: 'Namespace quota & target readiness confirmed' },
  { id: 'EXECUTING',              name: '13. Execution Controller',   desc: 'Immutable deployment rollout to Minikube' },
  { id: 'VERIFYING',              name: '14. Post-Rollout Verify',    desc: 'Pod readiness & probe verification' },
  { id: 'SUCCESS',                name: '15. Operational Success',    desc: 'Workload active & healthy in target namespace' },
];

/* ==========================================================================
   STATE
   ========================================================================== */
let activeTaskId      = null;
let pollInterval      = null;
let approvalData      = null;   // currently open approval modal data
let lastAuditCount    = 0;
let lastAuditTaskId   = null;
let taskStartTime     = null;   // when the current task was submitted
let stageStartTimes   = {};     // { stageId: timestamp }
let lastActiveStageId = null;   // tracks stage transitions for timing

/* ==========================================================================
   BOOTSTRAP
   ========================================================================== */
document.addEventListener('DOMContentLoaded', async () => {
  renderPipelineEmpty();
  setupEventListeners();
  loadSavedIdentity();
  await Promise.allSettled([
    refreshSystemStatus(),
    refreshApprovals(),
    refreshWorkloads(),
  ]);

  // Background refresh cycles
  setInterval(refreshSystemStatus, 12000);
  setInterval(refreshApprovals,    6000);
  setInterval(refreshWorkloads,    15000);
});

/* ==========================================================================
   EVENT LISTENERS
   ========================================================================== */
function setupEventListeners() {
  // Preset chips
  document.querySelectorAll('.preset-chip').forEach(chip => {
    const activate = () => {
      const prompt = chip.dataset.prompt;
      const env    = chip.dataset.env    || 'development';
      const ns     = chip.dataset.ns     || 'development';
      setVal('prompt-input', prompt);
      setVal('env-select', env);
      setVal('ns-input', ns);
      toast('Preset loaded', prompt.substring(0, 60), 'info');
    };
    chip.addEventListener('click', activate);
    chip.addEventListener('keydown', e => (e.key === 'Enter' || e.key === ' ') && activate());
  });

  // Task submit form
  const form = document.getElementById('task-form');
  if (form) form.addEventListener('submit', handleTaskSubmit);

  // Env select → update namespace hint
  const envSel = document.getElementById('env-select');
  if (envSel) {
    envSel.addEventListener('change', e => {
      const nsInput = document.getElementById('ns-input');
      if (nsInput) nsInput.value = e.target.value;
    });
  }

  // Tenant dropdown
  const tenantSelect = document.getElementById('tenant-select');
  if (tenantSelect) {
    tenantSelect.addEventListener('change', async e => {
      window.api.setCredentials(window.api.userId, e.target.value, '');
      toast('Tenant changed', e.target.value, 'info');
      await refreshApprovals();
    });
  }

  // Auth modal
  bindModal('btn-auth-modal', 'auth-modal', 'auth-modal-close');
  document.getElementById('auth-save-btn')?.addEventListener('click', handleSaveIdentity);

  // Approval decision modal close
  document.getElementById('approval-modal-close')?.addEventListener('click', () => {
    closeModal('approval-decision-modal');
  });

  // Approval decisions
  document.getElementById('modal-confirm-approve')?.addEventListener('click', handleApprove);
  document.getElementById('modal-confirm-reject')?.addEventListener('click', handleReject);

  // Close modals on backdrop click
  document.querySelectorAll('.modal-overlay').forEach(overlay => {
    overlay.addEventListener('click', e => {
      if (e.target === overlay) overlay.classList.remove('active');
    });
  });

  // Keyboard: Escape closes modals
  document.addEventListener('keydown', e => {
    if (e.key === 'Escape') {
      document.querySelectorAll('.modal-overlay.active').forEach(m => m.classList.remove('active'));
    }
  });

  // Task ID copy-to-clipboard
  document.getElementById('active-task-id')?.addEventListener('click', () => {
    const id = document.getElementById('active-task-id')?.textContent;
    if (id && id !== '—') {
      navigator.clipboard.writeText(id).then(() => toast('Copied', 'Task ID copied to clipboard', 'info'));
    }
  });
}

/* ==========================================================================
   IDENTITY / AUTH
   ========================================================================== */
function loadSavedIdentity() {
  setVal('tenant-select',  window.api.tenantId);
  setVal('auth-user-id',   window.api.userId);
  setVal('auth-tenant-id', window.api.tenantId);
}

async function handleSaveIdentity() {
  const userId   = document.getElementById('auth-user-id')?.value.trim();
  const tenantId = document.getElementById('auth-tenant-id')?.value.trim();
  if (!userId || !tenantId) return;

  try {
    window.api.setCredentials(userId, tenantId, '');
    await window.api.ensureToken();
    closeModal('auth-modal');
    loadSavedIdentity();
    toast('Identity updated', `Logged in as ${userId} / ${tenantId}`, 'success');
    await refreshApprovals();
  } catch (err) {
    toast('Auth error', err.message, 'error');
  }
}

/* ==========================================================================
   SYSTEM STATUS TELEMETRY
   ========================================================================== */
async function refreshSystemStatus() {
  try {
    const s = await window.api.getSystemStatus();

    // Kubernetes
    updateMonitor(
      'k8s-dot', 'k8s-text',
      s.kubernetes?.connected,
      `${s.kubernetes?.cluster || 'Minikube'}: Ready`,
      'K8s: Offline',
    );

    // PostgreSQL
    updateMonitor(
      'pg-dot', 'pg-text',
      s.postgres?.connected,
      'PostgreSQL: Active',
      'PostgreSQL: Offline',
    );

    // OPA Policy
    const opaDot  = document.getElementById('opa-dot');
    const opaText = document.getElementById('opa-text');
    if (opaDot && opaText) {
      const active = s.policy_engine?.active;
      opaDot.className = `pulse-dot ${active ? 'dot-purple' : 'dot-offline'}`;
      opaText.textContent = active ? `Policy: ${s.policy_engine.mode || 'Enforcing'}` : 'Policy: Offline';
    }

    // LLM
    setText('llm-text', `LLM: ${s.llm?.provider || 'Unknown'}`);
  } catch (_) {
    // Silently fail — monitors retain last state
  }
}

function updateMonitor(dotId, textId, connected, onText, offText) {
  const dot  = document.getElementById(dotId);
  const text = document.getElementById(textId);
  if (!dot || !text) return;
  dot.className  = `pulse-dot ${connected ? 'dot-green' : 'dot-offline'}`;
  text.textContent = connected ? onText : offText;
}

/* ==========================================================================
   TASK SUBMISSION
   ========================================================================== */
async function handleTaskSubmit(e) {
  e.preventDefault();

  const prompt = document.getElementById('prompt-input')?.value.trim();
  const env    = document.getElementById('env-select')?.value || 'development';
  const ns     = document.getElementById('ns-input')?.value.trim()  || 'development';
  if (!prompt) return;

  const submitBtn = document.getElementById('task-submit-btn');
  setLoading(submitBtn, true, 'Submitting...');

  try {
    const res = await window.api.createTask(prompt, ns, env);
    activeTaskId  = res.task_id;
    taskStartTime = Date.now();
    stageStartTimes   = {};
    lastActiveStageId = null;

    // Show task header
    show('active-task-container');
    renderTaskId(res.task_id);
    setTaskStatusBadge('RECEIVED');

    renderPipelineStepper('RECEIVED', null);
    lastAuditCount  = 0;
    lastAuditTaskId = activeTaskId;

    // Clear audit log for the new task
    const auditContainer = document.getElementById('audit-log-stream');
    if (auditContainer) {
      auditContainer.innerHTML = '<div class="audit-empty">Task submitted — awaiting pipeline events…</div>';
    }

    toast('Task submitted', `ID: ${res.task_id.substring(0, 12)}…`, 'success');
    startTaskPolling(activeTaskId);
    await refreshApprovals();
  } catch (err) {
    toast('Submission failed', err.message, 'error');
  } finally {
    setLoading(submitBtn, false, '<i class="fas fa-bolt"></i> <span class="btn-text">Send AI Instruction</span>');
  }
}

/* ==========================================================================
   TASK ID DISPLAY
   ========================================================================== */
function renderTaskId(taskId) {
  const el = document.getElementById('active-task-id');
  if (!el) return;
  // Show full UUID but truncate visually for readability
  el.title        = taskId;
  el.textContent  = taskId;
  el.style.cursor = 'pointer';
}

/* ==========================================================================
   TASK POLLING
   ========================================================================== */
const TERMINAL_STATES = new Set([
  'success',
  'failed',
  'rejected',
  'rolled_back',
  'simulation_failed',
  'approval_expired',
  'intent_failed',
  'planning_failed',
  'rollback_failed',
  'cancelled',
]);

function startTaskPolling(taskId) {
  if (pollInterval) clearInterval(pollInterval);

  // First poll almost immediately for fast feedback
  setTimeout(() => pollTask(taskId), 200);

  // Then poll every 1.4s with a small jitter to avoid thundering-herd
  pollInterval = setInterval(() => {
    const jitter = Math.random() * 200;
    setTimeout(() => pollTask(taskId), jitter);
  }, 1400);
}

async function pollTask(taskId) {
  try {
    const task   = await window.api.getTask(taskId);
    const status = (task.status || '').toLowerCase();

    setTaskStatusBadge(task.status);
    renderPipelineStepper(task.status, task.current_step);

    // Update elapsed time counter
    updateElapsedDisplay();

    // Refresh audit trail (only when new events arrive)
    await refreshTaskAudit(taskId);

    if (status === 'awaiting_approval') {
      await refreshApprovals();
    }

    if (TERMINAL_STATES.has(status)) {
      clearInterval(pollInterval);
      pollInterval = null;
      await refreshWorkloads();
      const icons = { success: '🎉', failed: '❌', rejected: '🚫', rolled_back: '↩️' };
      toast(
        `Task ${status}`,
        `${icons[status] || ''} Pipeline ${status}`,
        status === 'success' ? 'success' : 'error',
      );
    }
  } catch (err) {
    console.error('Poll error:', err);
  }
}

/* ==========================================================================
   ELAPSED TIME DISPLAY
   ========================================================================== */
function updateElapsedDisplay() {
  if (!taskStartTime) return;
  const elapsed = Math.floor((Date.now() - taskStartTime) / 1000);
  const hint = document.querySelector('.task-pg-hint');
  if (hint) {
    hint.textContent = `Durable ExecutionContext · PostgreSQL · +${elapsed}s`;
  }
}

/* ==========================================================================
   PIPELINE STEPPER RENDERING
   ========================================================================== */
function renderPipelineEmpty() {
  const stepper = document.getElementById('pipeline-stepper');
  if (!stepper) return;
  stepper.innerHTML = `
    <div class="pipeline-empty">
      <div class="pipeline-empty-icon"><i class="fas fa-sitemap"></i></div>
      <div class="pipeline-empty-title">No active pipeline</div>
      <div class="pipeline-empty-desc">
        Submit a natural-language instruction above to start the
        15-stage LLD v1.1 deterministic safety pipeline.
      </div>
    </div>
  `;
}

function renderPipelineStepper(status, currentStep) {
  const stepper = document.getElementById('pipeline-stepper');
  if (!stepper) return;

  const normStatus = (status || '').toUpperCase();
  const normStep   = (currentStep || normStatus).toUpperCase();

  // Resolve the active stage index
  let activeIdx = PIPELINE_STAGES.findIndex(s => s.id === normStep || s.id === normStatus);
  if (normStatus === 'SUCCESS')           activeIdx = PIPELINE_STAGES.length - 1;
  if (normStatus === 'AWAITING_APPROVAL') activeIdx = 8; // CHECKING_POLICY gate
  if (normStatus === 'APPROVED')          activeIdx = 9; // POLICY_PASSED
  if (normStatus === 'SIMULATION_FAILED') activeIdx = 10; // SIMULATING preflight check
  if (normStatus === 'REJECTED' && activeIdx < 0) activeIdx = 8; // Policy gate rejection
  if (normStatus === 'PLANNING_FAILED')   activeIdx = 4;
  if (normStatus === 'INTENT_FAILED')     activeIdx = 0;

  // Track stage timing
  const currentStageId = PIPELINE_STAGES[activeIdx]?.id || normStep;
  if (currentStageId && currentStageId !== lastActiveStageId) {
    stageStartTimes[currentStageId] = Date.now();
    lastActiveStageId = currentStageId;
  }

  const isFailed = [
    'FAILED',
    'ROLLED_BACK',
    'REJECTED',
    'SIMULATION_FAILED',
    'APPROVAL_EXPIRED',
    'INTENT_FAILED',
    'PLANNING_FAILED',
    'ROLLBACK_FAILED',
    'CANCELLED',
  ].includes(normStatus);

  const rows = PIPELINE_STAGES.map((stage, idx) => {
    let rowClass  = 'step-row';
    let indicator = String(idx + 1);
    let duration  = '';

    if (normStatus === 'SUCCESS' && idx === PIPELINE_STAGES.length - 1) {
      rowClass  += ' step-success-final';
      indicator  = '✓';
      duration   = formatDuration(stageStartTimes[stage.id]);
    } else if (normStatus === 'SUCCESS' && idx < PIPELINE_STAGES.length - 1) {
      rowClass  += ' step-passed';
      indicator  = '✓';
    } else if (normStatus === 'AWAITING_APPROVAL' && idx === 8) {
      rowClass  += ' step-awaiting';
      indicator  = '⏳';
    } else if (normStatus === 'AWAITING_APPROVAL' && idx < 8) {
      rowClass  += ' step-passed';
      indicator  = '✓';
    } else if (isFailed && idx === activeIdx) {
      rowClass  += ' step-failed';
      indicator  = '✕';
    } else if (idx < activeIdx) {
      rowClass  += ' step-passed';
      indicator  = '✓';
    } else if (idx === activeIdx) {
      rowClass  += ' step-current';
      indicator  = '<i class="fas fa-circle-notch spin" style="font-size:0.8em"></i>';
      duration   = stageStartTimes[stage.id]
        ? `<span class="step-duration">${formatDuration(stageStartTimes[stage.id])}</span>`
        : '';
    } else {
      rowClass  += ' step-pending';
    }

    // Error annotation for failed stages
    const errorNote = (isFailed && idx === activeIdx)
      ? `<div class="step-error-label">Pipeline halted at this stage</div>` : '';

    return `
      <div class="${rowClass}" role="listitem">
        <div class="step-indicator">${indicator}</div>
        <div class="step-info">
          <div class="step-name">${stage.name}</div>
          <div class="step-desc">${stage.desc}</div>
          ${errorNote}
        </div>
        ${duration && typeof duration === 'string' && duration.includes('step-duration') ? duration : ''}
      </div>`;
  });

  stepper.innerHTML = rows.join('');

  // Auto-scroll to the active step
  const activeRow = stepper.querySelector('.step-current, .step-awaiting, .step-success-final');
  if (activeRow) {
    activeRow.scrollIntoView({ behavior: 'smooth', block: 'nearest' });
  }
}

function formatDuration(startTime) {
  if (!startTime) return '';
  const elapsed = Math.floor((Date.now() - startTime) / 1000);
  if (elapsed < 60) return `${elapsed}s`;
  const m = Math.floor(elapsed / 60);
  const s = elapsed % 60;
  return `${m}m${s}s`;
}

function setTaskStatusBadge(status) {
  const badge = document.getElementById('active-task-status');
  if (!badge) return;
  const cssKey = (status || '').toLowerCase().replace(/[^a-z_]/g, '_');
  badge.className = `task-status-pill status-${cssKey}`;
  badge.textContent = (status || '').toUpperCase();
}

/* ==========================================================================
   AUDIT TRAIL
   ========================================================================== */
async function refreshTaskAudit(taskId) {
  try {
    const events    = await window.api.getTaskAudit(taskId);
    const container = document.getElementById('audit-log-stream');
    if (!container) return;

    if (!events || events.length === 0) {
      if (container.children.length === 0) {
        container.innerHTML = '<div class="audit-empty">No audit events yet.</div>';
      }
      return;
    }

    // Only re-render if new events arrived
    if (taskId === lastAuditTaskId && events.length === lastAuditCount) return;
    lastAuditCount  = events.length;
    lastAuditTaskId = taskId;

    container.innerHTML = events.map((ev, idx) => {
      const time       = new Date(ev.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });
      const payloadStr = ev.payload ? JSON.stringify(ev.payload, null, 2) : '';
      const hasPayload = Boolean(payloadStr);
      const collapseId = `audit-payload-${idx}`;

      const payloadBlock = hasPayload
        ? `<details class="audit-payload-details">
             <summary class="audit-payload-toggle">
               <i class="fas fa-code"></i> Payload (${Object.keys(ev.payload || {}).length} keys)
             </summary>
             <div class="audit-payload">${escapeHtml(payloadStr)}</div>
           </details>`
        : '';

      return `
        <div class="audit-entry" role="log">
          <div class="audit-entry-header">
            <span class="audit-event-type">${escapeHtml(ev.event_type)}</span>
            <span class="audit-meta">${time} · <span class="audit-actor">${escapeHtml(ev.actor)}</span></span>
          </div>
          ${payloadBlock}
        </div>`;
    }).join('');

    // Auto-scroll to newest entry
    container.scrollTop = container.scrollHeight;
  } catch (err) {
    console.warn('Audit refresh failed:', err);
  }
}

/* ==========================================================================
   APPROVALS
   ========================================================================== */
let cachedApprovals = {};

async function refreshApprovals() {
  try {
    const list      = await window.api.listApprovals();
    const container = document.getElementById('approval-cards-list');
    const badge     = document.getElementById('pending-approval-count');

    if (!container) return;

    cachedApprovals = {};
    (list || []).forEach(a => { cachedApprovals[a.approval_id] = a; });

    if (badge) {
      badge.textContent   = list.length;
      badge.style.display = list.length > 0 ? 'inline-flex' : 'none';
    }

    if (!list || list.length === 0) {
      container.innerHTML = `
        <div class="no-approvals-state">
          <i class="fas fa-shield-halved"></i>
          <div>All operations within autonomous policy boundaries.</div>
          <div style="margin-top: 4px; opacity: 0.6;">No pending approvals.</div>
        </div>`;
      return;
    }

    container.innerHTML = list.map(appr => {
      const shortApprId = appr.approval_id.substring(0, 8) + '…';
      const shortTaskId = appr.task_id.substring(0, 8) + '…';
      const reasonPreview = (appr.reason || '').substring(0, 120) + ((appr.reason || '').length > 120 ? '…' : '');
      const expiryText = appr.expires_at ? new Date(appr.expires_at).toLocaleTimeString() : 'N/A';

      return `
        <div class="approval-item" role="listitem">
          <div class="approval-meta">
            <span class="approval-id" title="${escapeHtml(appr.approval_id)}">${escapeHtml(shortApprId)}</span>
            <span class="tag-high">${escapeHtml((appr.status || 'PENDING').toUpperCase())}</span>
          </div>
          <div class="approval-task-ref">
            Task <span class="mono-id" title="${escapeHtml(appr.task_id)}">${escapeHtml(shortTaskId)}</span>
            · Action <strong>${escapeHtml(appr.action_id)}</strong>
          </div>
          <div class="approval-reason">${escapeHtml(reasonPreview)}</div>
          <div style="font-size: 0.7rem; color: var(--text-subtle); margin: 6px 0 10px;">
            <i class="fas fa-clock" style="margin-right: 4px;"></i>Expires: ${escapeHtml(expiryText)}
            · <i class="fas fa-user" style="margin-left: 6px; margin-right: 4px;"></i>${escapeHtml(appr.requester_id || 'operator')}
          </div>
          <div class="approval-actions">
            <button
              class="btn btn-success btn-sm"
              onclick="openApprovalModal(${JSON.stringify(appr.approval_id)})"
              aria-label="Review approval decision"
            >
              <i class="fas fa-gavel"></i> Review Decision
            </button>
          </div>
        </div>`;
    }).join('');
  } catch (err) {
    console.warn('Approvals refresh failed:', err);
  }
}

window.openApprovalModal = (approvalId, taskIdFallback, reasonFallback) => {
  const appr = cachedApprovals[approvalId] || {
    approval_id: approvalId,
    task_id: taskIdFallback || 'unknown',
    action_id: 'deploy_workload',
    tenant_id: window.api.tenantId,
    requester_id: window.api.userId,
    reason: reasonFallback || 'Human authorization required by operational policy.',
    status: 'pending',
    expires_at: null,
  };

  approvalData = { approval_id: appr.approval_id, task_id: appr.task_id };

  const details = document.getElementById('modal-approval-details');
  if (details) {
    const expiresFormatted = appr.expires_at ? new Date(appr.expires_at).toLocaleString() : '1 hour window';
    details.innerHTML = `
      <div class="approval-modal-meta">
        <div class="approval-modal-row">
          <span class="approval-modal-label">Approval ID</span>
          <span class="mono-id neon-cyan" title="${escapeHtml(appr.approval_id)}">${escapeHtml(appr.approval_id)}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Task ID</span>
          <span class="mono-id neon-blue" title="${escapeHtml(appr.task_id)}">${escapeHtml(appr.task_id)}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Action</span>
          <span class="mono-id" style="color: var(--neon-amber);">${escapeHtml(appr.action_id || 'deploy_workload')}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Requester</span>
          <span class="mono-id">${escapeHtml(appr.requester_id || 'operator')}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Tenant</span>
          <span class="mono-id">${escapeHtml(appr.tenant_id || window.api.tenantId)}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Status</span>
          <span class="tag-high">${escapeHtml((appr.status || 'PENDING').toUpperCase())}</span>
        </div>
        <div class="approval-modal-row">
          <span class="approval-modal-label">Expires At</span>
          <span class="mono-id">${escapeHtml(expiresFormatted)}</span>
        </div>
      </div>
      <div class="approval-reason" style="margin-top: 10px;">
        <div style="font-weight: 600; margin-bottom: 4px; color: var(--neon-amber);">
          <i class="fas fa-shield-halved"></i> Policy Clearance Required
        </div>
        <div>${escapeHtml(appr.reason)}</div>
      </div>
      <div style="margin-top: 10px; padding: 10px; background: rgba(56, 189, 248, 0.05); border: 1px solid rgba(56, 189, 248, 0.15); border-radius: var(--r-sm); font-size: 0.75rem; color: var(--text-subtle);">
        <div style="color: var(--neon-cyan); font-weight: 600; margin-bottom: 3px;">
          <i class="fas fa-rotate-left"></i> Safety Guarantees Active
        </div>
        <div>• ExecutionContext & Rollback plan persisted durably in PostgreSQL.</div>
        <div>• Simulation preflight verification will run immediately upon approval.</div>
        <div>• Rejection aborts pipeline with zero infrastructure mutations.</div>
      </div>`;
  }

  setVal('approval-comment', '');
  openModal('approval-decision-modal');
};

async function handleApprove() {
  if (!approvalData) return;
  const comment = document.getElementById('approval-comment')?.value || '';
  const btn = document.getElementById('modal-confirm-approve');
  setLoading(btn, true, 'Approving...');
  try {
    await window.api.approveTask(approvalData.approval_id, window.api.userId, comment);
    closeModal('approval-decision-modal');
    activeTaskId = approvalData.task_id;
    renderTaskId(activeTaskId);
    show('active-task-container');
    toast('Operation approved', 'Resuming execution pipeline…', 'success');
    startTaskPolling(activeTaskId);
    await refreshApprovals();
  } catch (err) {
    toast('Approval failed', err.message, 'error');
  } finally {
    setLoading(btn, false, '<i class="fas fa-check"></i> Approve & Resume');
  }
}

async function handleReject() {
  if (!approvalData) return;
  const comment = document.getElementById('approval-comment')?.value || '';
  const btn = document.getElementById('modal-confirm-reject');
  setLoading(btn, true, 'Rejecting...');
  try {
    await window.api.rejectTask(approvalData.approval_id, window.api.userId, comment);
    closeModal('approval-decision-modal');
    activeTaskId = approvalData.task_id;
    toast('Operation rejected', 'Task marked as rejected.', 'warning');
    startTaskPolling(activeTaskId);
    await refreshApprovals();
  } catch (err) {
    toast('Rejection failed', err.message, 'error');
  } finally {
    setLoading(btn, false, '<i class="fas fa-ban"></i> Reject Operation');
  }
}

/* ==========================================================================
   KUBERNETES WORKLOAD INSPECTOR
   ========================================================================== */
window.refreshWorkloads = async function () {
  const container = document.getElementById('workloads-list');
  if (!container) return;

  // Skeleton loading state
  container.innerHTML = `
    <div class="skeleton skeleton-line sk-w-full"></div>
    <div class="skeleton skeleton-line sk-w-3q"></div>
    <div class="skeleton skeleton-line sk-w-half"></div>`;

  try {
    const workloads = await window.api.listWorkloads();

    if (!workloads || workloads.length === 0) {
      container.innerHTML = `
        <div style="color: var(--text-subtle); padding: 16px; text-align: center; font-size: 0.78rem;">
          <i class="fas fa-server" style="display:block; font-size: 1.4rem; margin-bottom: 8px; opacity: 0.3;"></i>
          No active deployments detected in Minikube.
        </div>`;
      return;
    }

    container.innerHTML = workloads.map(w => {
      const isReady    = w.ready_replicas >= w.replicas;
      const statusPct  = w.replicas > 0 ? Math.round((w.ready_replicas / w.replicas) * 100) : 0;

      return `
        <div class="workload-item" role="listitem">
          <div class="workload-info">
            <div class="workload-name">${escapeHtml(w.name)}</div>
            <div class="workload-meta">${escapeHtml(w.namespace)} · <span class="workload-image">${escapeHtml(w.image)}</span></div>
          </div>
          <div class="workload-right">
            <span class="workload-status ${isReady ? 'ws-ready' : 'ws-progressing'}">
              ${w.ready_replicas}/${w.replicas}${isReady ? ' ✓' : ''}
            </span>
          </div>
        </div>`;
    }).join('');
  } catch (err) {
    container.innerHTML = `
      <div style="color: var(--neon-rose); padding: 12px; font-size: 0.78rem; font-family: var(--font-mono);">
        <i class="fas fa-exclamation-triangle"></i> ${escapeHtml(err.message)}
      </div>`;
  }
};

/* ==========================================================================
   TOAST NOTIFICATION SYSTEM
   ========================================================================== */
function toast(title, message = '', type = 'info') {
  const container = getOrCreateToastContainer();
  const iconMap = {
    success: 'fa-circle-check',
    error:   'fa-circle-xmark',
    warning: 'fa-triangle-exclamation',
    info:    'fa-circle-info',
  };

  const el = document.createElement('div');
  el.className = `toast toast-${type}`;
  el.innerHTML = `
    <div class="toast-icon"><i class="fas ${iconMap[type] || 'fa-circle-info'}"></i></div>
    <div class="toast-body">
      <div class="toast-title">${escapeHtml(title)}</div>
      ${message ? `<div class="toast-msg">${escapeHtml(message)}</div>` : ''}
    </div>`;

  container.appendChild(el);

  // Auto-dismiss after 4 seconds
  setTimeout(() => {
    el.classList.add('toast-out');
    el.addEventListener('animationend', () => el.remove(), { once: true });
    setTimeout(() => el.remove(), 400);
  }, 4000);
}

function getOrCreateToastContainer() {
  let c = document.getElementById('toast-container');
  if (!c) {
    c = document.createElement('div');
    c.id = 'toast-container';
    c.className = 'toast-container';
    document.body.appendChild(c);
  }
  return c;
}

/* ==========================================================================
   UTILITY HELPERS
   ========================================================================== */
function setVal(id, value) {
  const el = document.getElementById(id);
  if (el) el.value = value;
}

function setText(id, text) {
  const el = document.getElementById(id);
  if (el) el.textContent = text;
}

function show(id) {
  const el = document.getElementById(id);
  if (el) el.style.display = 'flex';
}

function openModal(id) {
  document.getElementById(id)?.classList.add('active');
}

function closeModal(id) {
  document.getElementById(id)?.classList.remove('active');
}

function bindModal(openBtnId, modalId, closeBtnId) {
  document.getElementById(openBtnId)?.addEventListener('click', () => openModal(modalId));
  document.getElementById(closeBtnId)?.addEventListener('click', () => closeModal(modalId));
}

function setLoading(btn, isLoading, restoreHTML) {
  if (!btn) return;
  btn.disabled = isLoading;
  if (isLoading) {
    btn._restoreHTML = btn.innerHTML;
    btn.innerHTML = `<i class="fas fa-circle-notch spin"></i> ${restoreHTML}`;
  } else {
    btn.innerHTML = restoreHTML ?? btn._restoreHTML ?? restoreHTML;
  }
}

function escapeHtml(str) {
  if (str == null) return '';
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#039;');
}
