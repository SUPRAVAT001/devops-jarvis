/**
 * DevOps Jarvis — Mock Service Layer v1.0
 *
 * Architecture:
 *   UI → JarvisService interface (this file, mock implementation)
 *   Later: UI → JarvisService interface (real FastAPI via api.js)
 *
 * The UI uses window.JarvisService exclusively.
 * window.JarvisServiceMode = 'DEMO' | 'LIVE'
 */
'use strict';
(function (global) {

  /* ── Utilities ──────────────────────────────────────────────────────── */
  const genId = () => ([1e7] + -1e3 + -4e3 + -8e3 + -1e11).replace(/[018]/g, c =>
    (c ^ crypto.getRandomValues(new Uint8Array(1))[0] & 15 >> c / 4).toString(16));
  const nowISO = () => new Date().toISOString();
  const agoISO = s => new Date(Date.now() - s * 1000).toISOString();
  const sleep  = ms => new Promise(r => setTimeout(r, ms));
  const fmtTs  = iso => new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' });

  /* ── M1 Stage sequence with per-stage delays (ms) ──────────────────── */
  const STAGES = [
    ['RECEIVED',               150],
    ['PARSING_INTENT',         750],
    ['INTENT_PARSED',          250],
    ['ASSESSING_REQUEST_RISK', 550],
    ['REQUEST_RISK_ASSESSED',  200],
    ['PLANNING',               650],
    ['PLAN_READY',             200],
    ['ASSESSING_PLAN_RISK',    450],
    ['PLAN_RISK_ASSESSED',     150],
    ['CHECKING_POLICY',        380],
    ['POLICY_PASSED',          150],
    // AWAITING_APPROVAL / APPROVED inserted for HIGH risk
    ['SIMULATING',             950],
    ['SIMULATION_PASSED',      250],
    ['EXECUTING',              1400],
    ['VERIFYING',              750],
    ['SUCCESS',                0],
  ];

  const TERMINAL = new Set([
    'SUCCESS', 'AWAITING_APPROVAL', 'INTENT_FAILED', 'PLANNING_FAILED',
    'SIMULATION_FAILED', 'FAILED', 'ROLLED_BACK', 'REJECTED',
    'APPROVAL_EXPIRED', 'CANCELLED',
  ]);

  /* ── Scenario detection from prompt/environment ─────────────────────── */
  function detectScenario(prompt, env) {
    const p = (prompt || '').toLowerCase();
    const e = (env  || '').toLowerCase();

    if (e === 'production' || p.includes('production') || /\bprod\b/.test(p))
      return { risk: 'HIGH', reason: 'Production environment requires human authorization.' };
    if (p.includes('payment') || p.includes('stripe') || /\bdb\b/.test(p) || p.includes('database'))
      return { risk: 'HIGH', reason: 'Critical service modification requires human authorization.' };
    if (p.includes('delete') || p.includes('destroy') || p.includes('drop'))
      return { risk: 'HIGH', reason: 'Destructive operation requires human authorization.' };

    // Test scenario keywords
    if (p.includes('force-sim-fail'))
      return { risk: 'LOW', scenario: 'sim-fail',  reason: 'Standard development operation.' };
    if (p.includes('force-exec-fail'))
      return { risk: 'LOW', scenario: 'exec-fail', reason: 'Standard development operation.' };

    if (p.includes('scale') || /\breplica/.test(p))
      return { risk: 'MEDIUM', reason: 'Scaling operation assessed as medium risk.' };

    return { risk: 'LOW', reason: 'Standard development operation within autonomous policy bounds.' };
  }

  /* ── Plan generation from prompt ────────────────────────────────────── */
  function buildPlan(prompt, env, ns) {
    const p = (prompt || '').toLowerCase();
    if (p.includes('scale')) {
      const replicas = parseInt((p.match(/(\d+)\s*replica/) || [])[1] || '3', 10);
      const svc = (p.match(/scale\s+([\w-]+)/) || [])[1] || 'service';
      return { action_id: 'scale_deployment', target: { namespace: ns, deployment: svc, replicas }, idempotency_key: genId() };
    }
    if (p.includes('restart')) {
      const svc = (p.match(/restart\s+([\w-]+)/) || [])[1] || 'deployment';
      return { action_id: 'restart_deployment', target: { namespace: ns, deployment: svc }, idempotency_key: genId() };
    }
    // Default: deploy
    const imgM = p.match(/([\w][\w-]*):(\S+)/);
    const image = imgM ? imgM[0] : 'nginx:1.27';
    const name  = imgM ? imgM[1] : 'nginx';
    const reps  = parseInt((p.match(/(\d+)\s*replica/) || [])[1] || '2', 10);
    return {
      action_id: 'deploy_workload',
      target: { namespace: ns, deployment: name, image, replicas: reps },
      rollback: { strategy: 'previous_image', automatic: true },
      idempotency_key: genId(),
    };
  }

  /* ── Seed data ───────────────────────────────────────────────────────── */
  const SEED_DEPLOYMENTS = [
    { id: genId(), name: 'nginx',            namespace: 'development', environment: 'development', image: 'nginx:1.26',          replicas: 2, ready_replicas: 2, status: 'Healthy', strategy: 'RollingUpdate', created_at: agoISO(259200), last_deployed_at: agoISO(3600),  last_task_id: null },
    { id: genId(), name: 'api-gateway',      namespace: 'staging',     environment: 'staging',     image: 'api-gateway:2.4.1',   replicas: 3, ready_replicas: 3, status: 'Healthy', strategy: 'RollingUpdate', created_at: agoISO(604800), last_deployed_at: agoISO(7200),  last_task_id: null },
    { id: genId(), name: 'worker',           namespace: 'development', environment: 'development', image: 'worker:1.0.3',         replicas: 1, ready_replicas: 0, status: 'Warning', strategy: 'Recreate',     created_at: agoISO(432000), last_deployed_at: agoISO(1800),  last_task_id: null },
    { id: genId(), name: 'payments-service', namespace: 'production',  environment: 'production',  image: 'payments:2.3.9',       replicas: 4, ready_replicas: 4, status: 'Healthy', strategy: 'RollingUpdate', created_at: agoISO(2592000),last_deployed_at: agoISO(86400), last_task_id: null },
  ];

  const SEED_ACTIVITY = [
    { id: genId(), event_type: 'TASK_SUCCESS',       actor: 'operator-1', task_id: null, environment: 'development', timestamp: agoISO(3600),    status: 'success', summary: 'nginx deployment completed successfully',        payload: { deployment: 'nginx', replicas: 2 } },
    { id: genId(), event_type: 'APPROVAL_APPROVED',  actor: 'operator-1', task_id: null, environment: 'staging',     timestamp: agoISO(7200),    status: 'success', summary: 'api-gateway deployment approved',               payload: { comment: 'LGTM, tests passed' } },
    { id: genId(), event_type: 'RISK_ASSESSED',      actor: 'jarvis-ai',  task_id: null, environment: 'production',  timestamp: agoISO(86400),   status: 'success', summary: 'Risk assessed HIGH for production deployment',   payload: { risk_level: 'HIGH' } },
    { id: genId(), event_type: 'TASK_FAILED',        actor: 'jarvis-ai',  task_id: null, environment: 'development', timestamp: agoISO(172800),  status: 'failed',  summary: 'Worker restart failed: pod readiness probe',     payload: { error: 'Readiness probe failed after 3 attempts' } },
    { id: genId(), event_type: 'INTENT_PARSED',      actor: 'jarvis-ai',  task_id: null, environment: 'development', timestamp: agoISO(3700),    status: 'success', summary: 'Intent parsed: deploy nginx to development',     payload: { action_id: 'deploy_workload', confidence: 0.97 } },
    { id: genId(), event_type: 'APPROVAL_REJECTED',  actor: 'operator-1', task_id: null, environment: 'production',  timestamp: agoISO(259200),  status: 'failed',  summary: 'Production deploy rejected: pending review',     payload: { comment: 'Needs QA sign-off first' } },
  ];

  /* ── Main Mock Service class ─────────────────────────────────────────── */
  class MockService {
    constructor() {
      this._tasks       = new Map();
      this._approvals   = new Map();
      this._deployments = SEED_DEPLOYMENTS.map(d => ({ ...d }));
      this._activity    = [...SEED_ACTIVITY];
      this._cbs         = {};
      this._user        = {
        user_id:   localStorage.getItem('jarvis_user_id')   || 'operator-1',
        tenant_id: localStorage.getItem('jarvis_tenant_id') || 'default-tenant',
        role: 'platform-lead',
      };
    }

    /* ── Event bus ─────────────────────────────────────────────────────── */
    on(event, cb) {
      (this._cbs[event] = this._cbs[event] || []).push(cb);
      return () => { this._cbs[event] = (this._cbs[event] || []).filter(c => c !== cb); };
    }
    _emit(ev, data) { (this._cbs[ev] || []).forEach(c => { try { c(data); } catch(_) {} }); }

    /* ── Auth ──────────────────────────────────────────────────────────── */
    getUser() { return { ...this._user }; }
    setUser(userId, tenantId) {
      this._user.user_id   = userId;
      this._user.tenant_id = tenantId;
      localStorage.setItem('jarvis_user_id',   userId);
      localStorage.setItem('jarvis_tenant_id', tenantId);
      this._emit('user', { ...this._user });
    }

    /* ── Tasks ─────────────────────────────────────────────────────────── */
    async createTask(prompt, environment = 'development', namespace = 'development') {
      await sleep(200);
      const sc   = detectScenario(prompt, environment);
      const plan = buildPlan(prompt, environment, namespace);
      const task = {
        task_id:          genId(),
        prompt,
        environment,
        namespace,
        status:           'RECEIVED',
        current_step:     'RECEIVED',
        risk_level:       sc.risk,
        risk_reason:      sc.reason,
        plan,
        approval_id:      null,
        approval_required: sc.risk === 'HIGH',
        created_at:       nowISO(),
        updated_at:       nowISO(),
        result:           null,
        error:            null,
        _scenario:        sc.scenario || (sc.risk === 'HIGH' ? 'approval-required' : 'auto'),
        _log:             [],
        _seqIdx:          0,
        _seq:             null,
      };
      this._tasks.set(task.task_id, task);
      this._auditLog(task, 'RECEIVED', { prompt, environment, namespace });
      this._pushActivity('TASK_CREATED', prompt.slice(0, 72), task.task_id, environment, 'success', { prompt });
      this._schedule(task.task_id);
      this._emit('task', { ...task });
      return { ...task };
    }

    async getTask(id) {
      await sleep(40);
      const t = this._tasks.get(id);
      if (!t) throw new Error('Task not found: ' + id);
      return { ...t };
    }

    async listTasks() {
      await sleep(60);
      return [...this._tasks.values()].map(t => ({ ...t }))
        .sort((a, b) => new Date(b.created_at) - new Date(a.created_at));
    }

    async getTaskAudit(id) {
      await sleep(30);
      return (this._tasks.get(id)?._log || []).map(e => ({ ...e }));
    }

    /* ── Task simulation ───────────────────────────────────────────────── */
    _schedule(id) {
      const task = this._tasks.get(id);
      if (!task) return;

      // Build state sequence
      let seq = STAGES.map(([s]) => s);

      if (task._scenario === 'approval-required' || task.risk_level === 'HIGH') {
        // Insert AWAITING_APPROVAL before SIMULATING
        const i = seq.indexOf('SIMULATING');
        seq.splice(i, 0, 'AWAITING_APPROVAL');
      }
      if (task._scenario === 'sim-fail') {
        seq = seq.slice(0, seq.indexOf('SIMULATING') + 1).concat(['SIMULATION_FAILED']);
      }
      if (task._scenario === 'exec-fail') {
        seq = seq.slice(0, seq.indexOf('EXECUTING') + 1).concat(['FAILED', 'ROLLED_BACK']);
      }

      task._seq    = seq;
      task._seqIdx = 0;
      this._tick(id);
    }

    _tick(id) {
      const task = this._tasks.get(id);
      if (!task || !task._seq) return;

      const state = task._seq[task._seqIdx];
      if (!state) return;

      // Transition
      task.status       = state;
      task.current_step = state;
      task.updated_at   = nowISO();
      this._auditLog(task, state, this._payloadFor(task, state));
      this._emit('task', { ...task });

      // Special handling
      if (state === 'AWAITING_APPROVAL') {
        this._mkApproval(task);
        return; // Stop — resumes on approve()
      }
      if (state === 'SUCCESS') {
        this._onSuccess(task);
        return;
      }
      if (state === 'FAILED') {
        this._pushActivity('TASK_FAILED', task.prompt.slice(0, 60) + ' — failed', task.task_id, task.environment, 'failed', {});
        if (task._scenario === 'exec-fail' && task._seq[task._seqIdx + 1] === 'ROLLED_BACK') {
          task._seqIdx++;
          task._timer = setTimeout(() => this._tick(id), 800);
          return;
        }
      }
      if (state === 'ROLLED_BACK') {
        this._pushActivity('TASK_ROLLED_BACK', task.prompt.slice(0, 60) + ' — rolled back', task.task_id, task.environment, 'failed', {});
        return;
      }
      if (TERMINAL.has(state)) return;

      // Schedule next state
      const delayMs = (STAGES.find(([s]) => s === state) || [state, 400])[1];
      task._seqIdx++;
      if (task._seq[task._seqIdx]) {
        task._timer = setTimeout(() => this._tick(id), Math.max(delayMs, 180));
      }
    }

    _payloadFor(task, state) {
      const m = {
        RECEIVED:              { prompt: task.prompt, environment: task.environment },
        INTENT_PARSED:         { action_id: task.plan?.action_id, confidence: 0.96 },
        REQUEST_RISK_ASSESSED: { risk_level: task.risk_level, reason: task.risk_reason },
        PLAN_READY:            { plan: task.plan },
        POLICY_PASSED:         { policy: 'bounded_autonomy', authorized: true },
        AWAITING_APPROVAL:     { approval_id: task.approval_id, risk: task.risk_level },
        SIMULATION_PASSED:     { checks_passed: 3, namespace: task.namespace },
        SUCCESS:               { deployment: task.plan?.target?.deployment, ready: true },
      };
      return m[state] || {};
    }

    _auditLog(task, eventType, payload) {
      const actor = ['AWAITING_APPROVAL','APPROVED','REJECTED'].includes(eventType)
        ? this._user.user_id : 'jarvis-ai';
      task._log.push({ id: genId(), event_type: eventType, actor, timestamp: nowISO(), payload: payload || {} });
    }

    _mkApproval(task) {
      const a = {
        approval_id:  genId(),
        task_id:      task.task_id,
        action_id:    task.plan?.action_id || 'deploy_workload',
        requester_id: this._user.user_id,
        tenant_id:    this._user.tenant_id,
        risk_level:   task.risk_level,
        reason:       task.risk_reason,
        blast_radius: `Namespace: ${task.namespace}, Target: ${task.plan?.target?.deployment || 'service'}, Replicas: ${task.plan?.target?.replicas || 1}`,
        rollback_plan:'Automatic rollback to previous image version on failure.',
        target:       `${task.namespace}/${task.plan?.target?.deployment || 'service'}`,
        environment:  task.environment,
        status:       'pending',
        expires_at:   new Date(Date.now() + 3_600_000).toISOString(),
        comment:      '',
        created_at:   nowISO(),
      };
      this._approvals.set(a.approval_id, a);
      task.approval_id = a.approval_id;
      this._pushActivity('APPROVAL_REQUESTED', `Approval required: ${task.environment} deployment`, task.task_id, task.environment, 'pending', { risk: task.risk_level });
      this._emit('approval', { ...a });
    }

    _onSuccess(task) {
      const t = task.plan?.target;
      if (t?.deployment) {
        const dep = this._deployments.find(d => d.name === t.deployment && d.namespace === t.namespace);
        if (dep) {
          Object.assign(dep, {
            image: t.image || dep.image,
            replicas: t.replicas ?? dep.replicas,
            ready_replicas: t.replicas ?? dep.replicas,
            status: 'Healthy',
            last_deployed_at: nowISO(),
            last_task_id: task.task_id,
          });
        } else {
          this._deployments.push({
            id: genId(), name: t.deployment, namespace: t.namespace || task.namespace,
            environment: task.environment, image: t.image || 'service:latest',
            replicas: t.replicas || 1, ready_replicas: t.replicas || 1,
            status: 'Healthy', strategy: 'RollingUpdate',
            created_at: nowISO(), last_deployed_at: nowISO(), last_task_id: task.task_id,
          });
        }
      }
      this._pushActivity('TASK_SUCCESS', task.prompt.slice(0, 72) + ' — success', task.task_id, task.environment, 'success', {});
      this._emit('deployment', null);
    }

    _pushActivity(type, summary, taskId, env, status, payload) {
      this._activity.unshift({
        id: genId(), event_type: type, actor: this._user.user_id,
        task_id: taskId, environment: env || 'unknown',
        timestamp: nowISO(), status, summary, payload: payload || {},
      });
      if (this._activity.length > 200) this._activity.length = 200;
      this._emit('activity', null);
    }

    /* ── Approvals ─────────────────────────────────────────────────────── */
    async listApprovals() {
      await sleep(80);
      return [...this._approvals.values()]
        .filter(a => a.status === 'pending')
        .map(a => ({ ...a }));
    }

    async getApproval(id) {
      await sleep(40);
      const a = this._approvals.get(id);
      if (!a) throw new Error('Approval not found');
      return { ...a };
    }

    async approve(approvalId, comment = '') {
      await sleep(300);
      const a = this._approvals.get(approvalId);
      if (!a) throw new Error('Approval not found');
      if (a.status !== 'pending') throw new Error('Approval already decided');
      Object.assign(a, { status: 'approved', comment, decided_at: nowISO(), decided_by: this._user.user_id });

      const task = this._tasks.get(a.task_id);
      if (task && task.status === 'AWAITING_APPROVAL') {
        this._pushActivity('APPROVAL_APPROVED', `Approved by ${this._user.user_id}`, a.task_id, task.environment, 'success', { comment });
        this._auditLog(task, 'APPROVED', { comment, decided_by: this._user.user_id });
        task._seqIdx++;
        setTimeout(() => this._tick(a.task_id), 350);
      }
      this._emit('approval', { ...a });
      return { ...a };
    }

    async reject(approvalId, comment = '') {
      await sleep(300);
      const a = this._approvals.get(approvalId);
      if (!a) throw new Error('Approval not found');
      if (a.status !== 'pending') throw new Error('Approval already decided');
      Object.assign(a, { status: 'rejected', comment, decided_at: nowISO(), decided_by: this._user.user_id });

      const task = this._tasks.get(a.task_id);
      if (task) {
        Object.assign(task, { status: 'REJECTED', current_step: 'REJECTED', updated_at: nowISO(), error: comment || 'Operation rejected by operator' });
        this._auditLog(task, 'REJECTED', { comment, decided_by: this._user.user_id });
        this._pushActivity('APPROVAL_REJECTED', `Rejected by ${this._user.user_id}`, a.task_id, task.environment, 'failed', { comment });
        this._emit('task', { ...task });
      }
      this._emit('approval', { ...a });
      return { ...a };
    }

    /* ── Deployments ───────────────────────────────────────────────────── */
    async listDeployments(filters = {}) {
      await sleep(120);
      let list = this._deployments.map(d => ({ ...d }));
      if (filters.environment && filters.environment !== 'all')
        list = list.filter(d => d.environment === filters.environment);
      if (filters.status && filters.status !== 'all')
        list = list.filter(d => d.status === filters.status);
      if (filters.search) {
        const q = filters.search.toLowerCase();
        list = list.filter(d => d.name.includes(q) || d.image.includes(q) || d.namespace.includes(q));
      }
      return list;
    }

    async getDeployment(id) {
      await sleep(80);
      const d = this._deployments.find(x => x.id === id);
      if (!d) throw new Error('Deployment not found');
      return { ...d };
    }

    /* ── Infrastructure ────────────────────────────────────────────────── */
    async getStatus() {
      await sleep(200);
      return {
        mode:          'DEMO',
        kubernetes:    { connected: true,  cluster: 'jarvis-demo', nodes: 1, version: '1.28.3', namespaces: ['development','staging','production'] },
        postgres:      { connected: true,  db: 'jarvis_db', version: 'PostgreSQL 15.3' },
        policy_engine: { active: true,     mode: 'Bounded Autonomy (Demo)', rules: 8 },
        llm:           { provider: 'Demo (Structured Intent)', model: 'jarvis-mock-v1' },
      };
    }

    async listWorkloads() {
      await sleep(100);
      return this._deployments.map(d => ({
        name: d.name, namespace: d.namespace, environment: d.environment,
        image: d.image, replicas: d.replicas, ready_replicas: d.ready_replicas, status: d.status,
      }));
    }

    async listNamespaces() {
      await sleep(80);
      const ns = {};
      this._deployments.forEach(d => { ns[d.namespace] = (ns[d.namespace] || 0) + 1; });
      return Object.entries(ns).map(([name, count]) => ({
        name, status: 'Active', workloads: count,
        environment: name, // rough mapping
      }));
    }

    /* ── Activity ──────────────────────────────────────────────────────── */
    async listActivity(filters = {}) {
      await sleep(80);
      let list = [...this._activity];
      if (filters.search) {
        const q = filters.search.toLowerCase();
        list = list.filter(e => e.summary?.toLowerCase().includes(q) || e.event_type.toLowerCase().includes(q));
      }
      if (filters.type && filters.type !== 'all')
        list = list.filter(e => e.event_type === filters.type);
      if (filters.environment && filters.environment !== 'all')
        list = list.filter(e => e.environment === filters.environment);
      return list.slice(0, filters.limit || 50);
    }

    async getTaskActivity(taskId) {
      await sleep(30);
      return (this._tasks.get(taskId)?._log || []).map(e => ({ ...e }));
    }

    /* ── Search ─────────────────────────────────────────────────────────── */
    async search(query) {
      await sleep(100);
      const q = (query || '').toLowerCase().trim();
      if (!q) return { deployments: [], tasks: [], activity: [] };
      return {
        deployments: this._deployments.filter(d => d.name.includes(q) || d.namespace.includes(q) || d.image.includes(q)).slice(0, 5).map(d => ({ ...d })),
        tasks:       [...this._tasks.values()].filter(t => t.prompt.toLowerCase().includes(q)).slice(0, 5).map(t => ({ ...t })),
        activity:    this._activity.filter(e => e.summary?.toLowerCase().includes(q)).slice(0, 5).map(e => ({ ...e })),
      };
    }
  }

  /* ── Export ─────────────────────────────────────────────────────────── */
  global.JarvisService     = new MockService();
  global.JarvisServiceMode = 'DEMO';

})(window);
