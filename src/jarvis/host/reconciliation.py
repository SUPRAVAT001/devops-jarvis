"""
Governed host reconciliation engine for DevOps Jarvis M10.4.

Provides:
- generate_reconciliation_plan: Computes diff between discovery sweep and authoritative inventory,
  producing an advisory, non-mutating HostReconciliationPlan.
- apply_reconciliation_plan: Executes approved reconciliation actions against HostRepository,
  enforcing tenant isolation, optimistic concurrency checks, attribution, and selective adoption.

CRITICAL INVARIANTS:
1. NON-DESTRUCTIVE PLAN GENERATION: Plan generation is purely read-only and never modifies inventory.
2. OPTIMISTIC CONCURRENCY: Applying an action requires exact inventory_version match; stale actions abort.
3. ENVIRONMENT INTEGRITY: Authoritative environment provenance is never silently overwritten.
4. AUDIT TRACEABILITY: All applied actions record explicit actor attribution and state transition logs.
5. IDENTITY CONFLICT ISOLATION: Ambiguous host identity (e.g. same hostname with different ID or vice versa)
   is marked IDENTITY_CONFLICT and never automatically mutated.
"""

from __future__ import annotations

from datetime import datetime, timezone
import inspect
import logging
from typing import Any, Sequence
from uuid import uuid4

from jarvis.domain.host import (
    Host,
    HostAvailabilityStatus,
    HostCapabilities,
    HostConcurrencyConflictError,
    HostEnvironmentProvenance,
    HostLifecycleStatus,
    HostPlatform,
)
from jarvis.domain.host_discovery import (
    DiscoveredHost,
    DiscoveryRun,
    DiscoveryRunStatus,
    HostReconciliationPlan,
    ReconciliationActionItem,
    ReconciliationActionType,
    ReconciliationPlanStatus,
)
from jarvis.host.repository import HostRepository

logger = logging.getLogger("jarvis.host.reconciliation")


class ReconciliationPlanGenerationError(Exception):
    """Raised when plan generation fails due to invalid parameters or state."""


class ReconciliationPlanExecutionError(Exception):
    """Raised when plan execution fails."""


class ReconciliationPlanNotFoundError(ReconciliationPlanExecutionError, ValueError):
    """Raised when a reconciliation plan is not found in the tenant scope."""


class ReconciliationExecutionError(ReconciliationPlanExecutionError):
    """Alias for ReconciliationPlanExecutionError."""


async def _invoke_repo(func, *args, **kwargs):
    """Helper to cleanly invoke repository methods whether synchronous or asynchronous."""
    res = func(*args, **kwargs)
    if inspect.isawaitable(res):
        return await res
    return res


class HostReconciliationEngine:
    """
    Core engine responsible for generating advisory reconciliation plans
    and applying approved actions with optimistic concurrency and strict governance.
    """

    def generate_plan(
        self,
        tenant_id: str | None = None,
        discovery_run: DiscoveryRun | None = None,
        authoritative_hosts: Sequence[Host] | None = None,
        ignore_missing_when_filtered: bool = True,
        *,
        run: DiscoveryRun | None = None,
        existing_hosts: Sequence[Host] | None = None,
        include_unchanged: bool = True,
    ) -> HostReconciliationPlan:
        """
        Generate an advisory, non-mutating reconciliation plan.

        Compares discovery_run results against authoritative_hosts for tenant_id.
        """
        disc_run = discovery_run or run
        if disc_run is None:
            raise ReconciliationPlanGenerationError("discovery_run is required.")

        eff_tenant_id = tenant_id or disc_run.tenant_id
        if disc_run.tenant_id != eff_tenant_id:
            raise ReconciliationPlanGenerationError(
                f"Tenant ID mismatch: plan tenant '{eff_tenant_id}' != run tenant '{disc_run.tenant_id}'"
            )

        auth_hosts = authoritative_hosts if authoritative_hosts is not None else (existing_hosts or [])

        # Index authoritative hosts by host_id and lowercase hostname
        auth_by_id: dict[str, Host] = {h.host_id: h for h in auth_hosts}
        auth_by_name: dict[str, Host] = {h.hostname.lower(): h for h in auth_hosts}
        matched_auth_ids: set[str] = set()

        actions: list[ReconciliationActionItem] = []
        counts: dict[str, int] = {
            "register_candidate": 0,
            "metadata_update_candidate": 0,
            "identity_conflict": 0,
            "unobserved_in_source": 0,
            "unchanged": 0,
            "no_change": 0,
            "total_actions": 0,
        }

        # Track duplicates within the discovery sweep itself
        seen_disc_ids: dict[str, DiscoveredHost] = {}
        seen_disc_names: dict[str, DiscoveredHost] = {}

        # Step 1: Examine each discovered host
        for disc_host in disc_run.discovered_hosts:
            # Check for duplicate host_id within discovery sweep
            if disc_host.host_id in seen_disc_ids:
                counts["identity_conflict"] += 1
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=None,
                        existing_version=None,
                        reason=f"Duplicate host ID '{disc_host.host_id}' in discovery results.",
                        field_diffs={},
                        discovered_host=disc_host,
                        conflict_details={
                            "conflict_type": "DUPLICATE_DISCOVERY_HOST_ID",
                            "first_discovered": seen_disc_ids[disc_host.host_id].model_dump(),
                        },
                    )
                )
                continue

            # Check for duplicate hostname within discovery sweep
            if disc_host.hostname.lower() in seen_disc_names:
                counts["identity_conflict"] += 1
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=None,
                        existing_version=None,
                        reason=f"Duplicate hostname '{disc_host.hostname}' in discovery results.",
                        field_diffs={},
                        discovered_host=disc_host,
                        conflict_details={
                            "conflict_type": "DUPLICATE_DISCOVERY_HOSTNAME",
                            "first_discovered": seen_disc_names[disc_host.hostname.lower()].model_dump(),
                        },
                    )
                )
                continue

            seen_disc_ids[disc_host.host_id] = disc_host
            seen_disc_names[disc_host.hostname.lower()] = disc_host

            auth_by_host_id = auth_by_id.get(disc_host.host_id)
            auth_by_hostname = auth_by_name.get(disc_host.hostname.lower())

            # Identity conflict detection:
            # Case A: host_id matches auth_host_1, but hostname matches auth_host_2 (two different auth hosts)
            if (
                auth_by_host_id is not None
                and auth_by_hostname is not None
                and auth_by_host_id.host_id != auth_by_hostname.host_id
            ):
                counts["identity_conflict"] += 1
                matched_auth_ids.add(auth_by_host_id.host_id)
                matched_auth_ids.add(auth_by_hostname.host_id)
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=auth_by_host_id.host_id,
                        existing_version=auth_by_host_id.inventory_version,
                        reason=(
                            f"Identity collision: Discovered host ID '{disc_host.host_id}' matches "
                            f"authoritative host '{auth_by_host_id.hostname}', while hostname "
                            f"'{disc_host.hostname}' matches authoritative host '{auth_by_hostname.host_id}'."
                        ),
                        field_diffs={},
                        discovered_host=disc_host,
                        existing_host=auth_by_host_id.model_dump(),
                        conflict_details={
                            "matched_by_id_host": auth_by_host_id.model_dump(),
                            "matched_by_hostname_host": auth_by_hostname.model_dump(),
                            "conflict_type": "DUAL_HOST_COLLISION",
                        },
                    )
                )
                continue

            # Case B: host_id matches, but hostname is different
            if auth_by_host_id is not None and auth_by_host_id.hostname.lower() != disc_host.hostname.lower():
                counts["identity_conflict"] += 1
                matched_auth_ids.add(auth_by_host_id.host_id)
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=auth_by_host_id.host_id,
                        existing_version=auth_by_host_id.inventory_version,
                        reason=(
                            f"Hostname mismatch for host ID '{disc_host.host_id}': "
                            f"Authoritative hostname is '{auth_by_host_id.hostname}', but discovery observed '{disc_host.hostname}'."
                        ),
                        field_diffs={
                            "hostname": {
                                "authoritative": auth_by_host_id.hostname,
                                "discovered": disc_host.hostname,
                            }
                        },
                        discovered_host=disc_host,
                        existing_host=auth_by_host_id.model_dump(),
                        conflict_details={"conflict_type": "HOSTNAME_MISMATCH"},
                    )
                )
                continue

            # Case C: hostname matches, but host_id is different
            if auth_by_hostname is not None and auth_by_hostname.host_id != disc_host.host_id:
                counts["identity_conflict"] += 1
                matched_auth_ids.add(auth_by_hostname.host_id)
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=auth_by_hostname.host_id,
                        existing_version=auth_by_hostname.inventory_version,
                        reason=(
                            f"Host ID mismatch for hostname '{disc_host.hostname}': "
                            f"Authoritative host ID is '{auth_by_hostname.host_id}', but discovery observed '{disc_host.host_id}'."
                        ),
                        field_diffs={
                            "host_id": {
                                "authoritative": auth_by_hostname.host_id,
                                "discovered": disc_host.host_id,
                            }
                        },
                        discovered_host=disc_host,
                        existing_host=auth_by_hostname.model_dump(),
                        conflict_details={"conflict_type": "HOST_ID_MISMATCH"},
                    )
                )
                continue

            # Exact match found (both ID and hostname match)
            auth_host = auth_by_host_id
            if auth_host is not None:
                matched_auth_ids.add(auth_host.host_id)
                diffs: dict[str, dict[str, Any]] = {}
                is_env_conflict = False

                # Environment conflict check
                if disc_host.environment.lower() != auth_host.environment.lower():
                    diffs["environment"] = {
                        "authoritative": auth_host.environment,
                        "discovered": disc_host.environment,
                        "warning": "Discovered environment conflicts with authoritative inventory. Authoritative environment will NOT be overwritten.",
                    }
                    is_env_conflict = True

                # IP addresses check
                if sorted(disc_host.ip_addresses) != sorted(auth_host.ip_addresses):
                    diffs["ip_addresses"] = {
                        "authoritative": auth_host.ip_addresses,
                        "discovered": disc_host.ip_addresses,
                    }

                # FQDN check
                if disc_host.fqdn and disc_host.fqdn.lower() != (auth_host.fqdn or "").lower():
                    diffs["fqdn"] = {
                        "authoritative": auth_host.fqdn,
                        "discovered": disc_host.fqdn,
                    }

                # Platform check
                if disc_host.platform != auth_host.platform:
                    diffs["platform"] = {
                        "authoritative": auth_host.platform.model_dump(),
                        "discovered": disc_host.platform.model_dump(),
                    }

                # Capabilities check
                if disc_host.capabilities != auth_host.capabilities:
                    diffs["capabilities"] = {
                        "authoritative": auth_host.capabilities.model_dump(),
                        "discovered": disc_host.capabilities.model_dump(),
                    }

                # Availability check
                if disc_host.availability_status != auth_host.availability_status:
                    diffs["availability_status"] = {
                        "authoritative": auth_host.availability_status.value,
                        "discovered": disc_host.availability_status.value,
                    }

                if is_env_conflict:
                    counts["identity_conflict"] += 1
                    actions.append(
                        ReconciliationActionItem(
                            item_id=f"recitem-{uuid4().hex[:10]}",
                            action_type=ReconciliationActionType.IDENTITY_CONFLICT,
                            host_id=auth_host.host_id,
                            hostname=auth_host.hostname,
                            existing_host_id=auth_host.host_id,
                            existing_version=auth_host.inventory_version,
                            reason=f"Environment conflict: Discovered as '{disc_host.environment}' but authoritative is '{auth_host.environment}'.",
                            field_diffs=diffs,
                            discovered_host=disc_host,
                            existing_host=auth_host.model_dump(),
                            conflict_details={"conflict_type": "ENVIRONMENT_CONFLICT"},
                        )
                    )
                elif diffs:
                    counts["metadata_update_candidate"] += 1
                    actions.append(
                        ReconciliationActionItem(
                            item_id=f"recitem-{uuid4().hex[:10]}",
                            action_type=ReconciliationActionType.METADATA_UPDATE_CANDIDATE,
                            host_id=auth_host.host_id,
                            hostname=auth_host.hostname,
                            existing_host_id=auth_host.host_id,
                            existing_version=auth_host.inventory_version,
                            reason="Observed differences in host metadata during discovery sweep.",
                            field_diffs=diffs,
                            discovered_host=disc_host,
                            existing_host=auth_host.model_dump(),
                        )
                    )
                else:
                    counts["unchanged"] += 1
                    counts["no_change"] = counts["unchanged"]
                    if include_unchanged:
                        actions.append(
                            ReconciliationActionItem(
                                item_id=f"recitem-{uuid4().hex[:10]}",
                                action_type=ReconciliationActionType.NO_CHANGE,
                                host_id=auth_host.host_id,
                                hostname=auth_host.hostname,
                                existing_host_id=auth_host.host_id,
                                existing_version=auth_host.inventory_version,
                                reason="Discovered host metadata matches authoritative inventory perfectly.",
                                field_diffs={},
                                discovered_host=disc_host,
                                existing_host=auth_host.model_dump(),
                            )
                        )
            else:
                # Discovered host not present in authoritative inventory -> REGISTER_CANDIDATE
                counts["register_candidate"] += 1
                actions.append(
                    ReconciliationActionItem(
                        item_id=f"recitem-{uuid4().hex[:10]}",
                        action_type=ReconciliationActionType.REGISTER_CANDIDATE,
                        host_id=disc_host.host_id,
                        hostname=disc_host.hostname,
                        existing_host_id=None,
                        existing_version=None,
                        reason="Discovered host does not exist in authoritative inventory.",
                        field_diffs={
                            "status": {
                                "authoritative": "ABSENT",
                                "discovered": "ACTIVE",
                            }
                        },
                        discovered_host=disc_host,
                    )
                )

        # Step 2: Evaluate authoritative hosts unobserved in discovery sweep
        opts = disc_run.options or {}
        has_filter = bool(opts.get("tags_filter") or opts.get("environment"))
        should_evaluate_unobserved = (
            disc_run.status == DiscoveryRunStatus.COMPLETED
            and not disc_run.is_truncated
            and (not has_filter or not ignore_missing_when_filtered)
        )

        if should_evaluate_unobserved:
            for auth_host in auth_hosts:
                if auth_host.host_id not in matched_auth_ids:
                    counts["unobserved_in_source"] += 1
                    actions.append(
                        ReconciliationActionItem(
                            item_id=f"recitem-{uuid4().hex[:10]}",
                            action_type=ReconciliationActionType.UNOBSERVED_IN_SOURCE,
                            host_id=auth_host.host_id,
                            hostname=auth_host.hostname,
                            existing_host_id=auth_host.host_id,
                            existing_version=auth_host.inventory_version,
                            reason="Authoritative host was not observed in source discovery sweep.",
                            field_diffs={
                                "availability_status": {
                                    "authoritative": auth_host.availability_status.value,
                                    "discovered": "UNOBSERVED",
                                }
                            },
                            discovered_host=None,
                            existing_host=auth_host.model_dump(),
                        )
                    )

        counts["total_actions"] = len(actions)

        plan_id = f"recplan-{uuid4().hex[:12]}"
        return HostReconciliationPlan(
            plan_id=plan_id,
            tenant_id=eff_tenant_id,
            run_id=disc_run.run_id,
            status=ReconciliationPlanStatus.PROPOSED,
            created_at=datetime.now(timezone.utc),
            summary=counts,
            proposed_actions=actions,
            execution_results=[],
        )

    async def apply_plan(
        self,
        tenant_id: str | HostReconciliationPlan | None = None,
        plan: HostReconciliationPlan | None = None,
        host_repository: HostRepository | None = None,
        actor_id: str = "operator",
        selective_item_ids: Sequence[str] | None = None,
        *,
        host_repo: HostRepository | None = None,
        applied_by: str | None = None,
    ) -> HostReconciliationPlan:
        """
        Apply approved reconciliation action items to HostRepository.

        Enforces:
        - Exact tenant isolation
        - Optimistic concurrency conflict detection using existing_version
        - Selective execution if selective_item_ids is provided
        - Audit transition history recording with actor attribution
        - Identity conflicts are never automatically mutated (safely rejected/skipped)
        """
        if isinstance(tenant_id, HostReconciliationPlan):
            target_plan = tenant_id
            eff_tenant_id = target_plan.tenant_id
        else:
            target_plan = plan
            eff_tenant_id = tenant_id or (target_plan.tenant_id if target_plan else "")

        if target_plan is None:
            raise ReconciliationPlanExecutionError("HostReconciliationPlan is required.")

        if target_plan.tenant_id != eff_tenant_id:
            raise ReconciliationPlanExecutionError(
                f"Tenant ID mismatch: plan tenant '{target_plan.tenant_id}' != caller tenant '{eff_tenant_id}'"
            )

        repo = host_repository or host_repo
        if repo is None:
            raise ReconciliationPlanExecutionError("Authoritative host repository is required.")

        actor = applied_by or actor_id or "operator"

        if target_plan.status not in (ReconciliationPlanStatus.PROPOSED, ReconciliationPlanStatus.PARTIALLY_APPLIED):
            raise ReconciliationPlanExecutionError(
                f"Cannot apply plan in status '{target_plan.status}'. Plan must be PROPOSED or PARTIALLY_APPLIED."
            )

        target_item_ids = set(selective_item_ids) if selective_item_ids is not None else None
        now = datetime.now(timezone.utc)
        execution_results: list[dict[str, Any]] = list(target_plan.execution_results)

        applied_count = 0
        failed_count = 0
        skipped_count = 0

        for item in target_plan.proposed_actions:
            if target_item_ids is not None and item.item_id not in target_item_ids:
                continue

            result_entry: dict[str, Any] = {
                "item_id": item.item_id,
                "action_type": item.action_type.value,
                "host_id": item.host_id,
                "status": "PENDING",
                "timestamp": now.isoformat(),
            }

            try:
                if item.action_type == ReconciliationActionType.NO_CHANGE:
                    result_entry["status"] = "SKIPPED"
                    result_entry["reason"] = "Host metadata matches authoritative inventory. No change required."
                    skipped_count += 1

                elif item.action_type == ReconciliationActionType.IDENTITY_CONFLICT:
                    result_entry["status"] = "SKIPPED"
                    result_entry["reason"] = (
                        "IDENTITY_CONFLICT items require manual operator resolution and cannot be automated."
                    )
                    skipped_count += 1

                elif item.action_type == ReconciliationActionType.REGISTER_CANDIDATE:
                    if item.discovered_host is None:
                        result_entry["status"] = "FAILED"
                        result_entry["error"] = "Missing discovered host payload for registration."
                        failed_count += 1
                        execution_results.append(result_entry)
                        continue

                    disc = item.discovered_host
                    new_host = Host(
                        tenant_id=eff_tenant_id,
                        host_id=disc.host_id,
                        hostname=disc.hostname,
                        fqdn=disc.fqdn,
                        ip_addresses=disc.ip_addresses,
                        platform=disc.platform,
                        environment=disc.environment,
                        environment_provenance=disc.environment_provenance,
                        lifecycle_status=disc.lifecycle_status,
                        availability_status=disc.availability_status,
                        capabilities=disc.capabilities,
                        enabled=True,
                        inventory_version=1,
                    )
                    saved = await _invoke_repo(repo.register, new_host, actor_id=actor)
                    result_entry["status"] = "SUCCESS"
                    result_entry["new_version"] = saved.inventory_version
                    applied_count += 1

                elif item.action_type == ReconciliationActionType.METADATA_UPDATE_CANDIDATE:
                    try:
                        existing = await _invoke_repo(repo.get, item.host_id, tenant_id=eff_tenant_id)
                    except TypeError:
                        existing = await _invoke_repo(repo.get, eff_tenant_id, item.host_id)

                    if existing is None:
                        result_entry["status"] = "FAILED"
                        result_entry["error"] = f"Host '{item.host_id}' no longer exists in inventory."
                        failed_count += 1
                        execution_results.append(result_entry)
                        continue

                    if item.existing_version is not None and existing.inventory_version != item.existing_version:
                        result_entry["status"] = "CONFLICT"
                        result_entry["error"] = (
                            f"Optimistic concurrency conflict on host '{item.host_id}': "
                            f"expected version {item.existing_version}, found {existing.inventory_version}."
                        )
                        failed_count += 1
                        execution_results.append(result_entry)
                        continue

                    updates: dict[str, Any] = {}
                    if item.discovered_host is not None:
                        disc = item.discovered_host
                        if "ip_addresses" in item.field_diffs:
                            updates["ip_addresses"] = disc.ip_addresses
                        if "fqdn" in item.field_diffs:
                            updates["fqdn"] = disc.fqdn
                        if "platform" in item.field_diffs:
                            updates["platform"] = disc.platform
                        if "capabilities" in item.field_diffs:
                            updates["capabilities"] = disc.capabilities
                        if "availability_status" in item.field_diffs:
                            updates["availability_status"] = disc.availability_status

                    if updates:
                        updated_host = existing.model_copy(
                            update={
                                **updates,
                                "inventory_version": existing.inventory_version,
                            }
                        )
                        try:
                            saved = await _invoke_repo(
                                repo.update,
                                updated_host,
                                expected_version=item.existing_version,
                                actor_id=actor,
                            )
                        except TypeError:
                            saved = await _invoke_repo(
                                repo.update,
                                eff_tenant_id,
                                item.host_id,
                                updates=updates,
                                expected_version=item.existing_version,
                                actor_id=actor,
                            )
                        result_entry["status"] = "SUCCESS"
                        result_entry["new_version"] = saved.inventory_version
                        applied_count += 1
                    else:
                        result_entry["status"] = "SKIPPED"
                        result_entry["reason"] = "No applicable metadata updates found."
                        skipped_count += 1

                elif item.action_type == ReconciliationActionType.UNOBSERVED_IN_SOURCE:
                    # In governed advisory reconciliation, unobserved host reachability is set OFFLINE if approved.
                    # It NEVER decommissions or deletes the host.
                    try:
                        existing = await _invoke_repo(repo.get, item.host_id, tenant_id=eff_tenant_id)
                    except TypeError:
                        existing = await _invoke_repo(repo.get, eff_tenant_id, item.host_id)

                    if existing is None:
                        result_entry["status"] = "FAILED"
                        result_entry["error"] = f"Host '{item.host_id}' no longer exists in inventory."
                        failed_count += 1
                        execution_results.append(result_entry)
                        continue

                    if item.existing_version is not None and existing.inventory_version != item.existing_version:
                        result_entry["status"] = "CONFLICT"
                        result_entry["error"] = (
                            f"Optimistic concurrency conflict on host '{item.host_id}': "
                            f"expected version {item.existing_version}, found {existing.inventory_version}."
                        )
                        failed_count += 1
                        execution_results.append(result_entry)
                        continue

                    try:
                        saved = await _invoke_repo(
                            repo.set_availability_status,
                            item.host_id,
                            HostAvailabilityStatus.OFFLINE,
                            tenant_id=eff_tenant_id,
                            actor_id=actor,
                        )
                    except TypeError:
                        saved = await _invoke_repo(
                            repo.set_availability_status,
                            eff_tenant_id,
                            item.host_id,
                            HostAvailabilityStatus.OFFLINE,
                            actor_id=actor,
                        )
                    result_entry["status"] = "SUCCESS"
                    result_entry["new_version"] = saved.inventory_version
                    applied_count += 1

                else:
                    result_entry["status"] = "SKIPPED"
                    result_entry["reason"] = f"Action type '{item.action_type}' not supported for direct application."
                    skipped_count += 1

            except HostConcurrencyConflictError as exc:
                result_entry["status"] = "CONFLICT"
                result_entry["error"] = str(exc)
                failed_count += 1
            except Exception as exc:
                logger.exception("Failed to apply reconciliation item %s", item.item_id)
                result_entry["status"] = "FAILED"
                result_entry["error"] = str(exc)
                failed_count += 1

            execution_results.append(result_entry)

        final_status = ReconciliationPlanStatus.APPLIED
        if failed_count > 0:
            final_status = (
                ReconciliationPlanStatus.PARTIALLY_APPLIED
                if applied_count > 0
                else ReconciliationPlanStatus.FAILED
            )
        elif applied_count == 0 and skipped_count > 0:
            final_status = ReconciliationPlanStatus.PROPOSED

        return HostReconciliationPlan(
            plan_id=target_plan.plan_id,
            tenant_id=target_plan.tenant_id,
            run_id=target_plan.run_id,
            status=final_status,
            created_at=target_plan.created_at,
            summary=target_plan.summary,
            proposed_actions=target_plan.proposed_actions,
            execution_results=execution_results,
            applied_by=actor,
            applied_at=datetime.now(timezone.utc),
        )
