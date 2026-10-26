"""
Host Service Executor stub for DevOps Jarvis M10.1A.

This module introduces the default-deny safety gate for host service actuation.
No HostServiceExecutor class is implemented in M10.1A; it is deferred to M10.1C.

Invariants (M10.1A — enforced from this milestone forward):
- allow_live_host_actuation defaults to False.
- No subprocess, os.system, os.popen, Paramiko, Fabric, or shell=True calls
  are permitted in any executor under src/jarvis/execution/.
- No SSH credentials, host addresses, or connection parameters are stored here.
- HostServiceExecutor (M10.1C) must check allow_live_host_actuation before
  performing any remote host operation.
- HostRollbackAction is deferred to M10.1B.

Location of guard (M10.1C reference):
    This module.  Import and set allow_live_host_actuation=True explicitly
    in production deployment configuration — never in tests or default config.
"""

# ---------------------------------------------------------------------------
# M10.1A — Default-deny host actuation guard
#
# This constant is introduced BEFORE any executor exists so that M10.1C
# cannot accidentally enable live host actuation without explicitly unlocking
# it.  Its value MUST remain False until M10.1C deliberately changes it via
# the same constructor-parameter opt-in pattern used by KubernetesExecutor.
#
# Pattern mirrors allow_live_canary_actuation in:
#     src/jarvis/execution/kubernetes_executor.py (line 71)
# ---------------------------------------------------------------------------
allow_live_host_actuation: bool = False
