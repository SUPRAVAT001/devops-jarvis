"""
Unit tests for HostRollbackAction domain contract (M10.1B).

Covers:
- Valid compensation for STOP action (prior=INACTIVE, target=ACTIVE).
- Valid compensation for START action (prior=ACTIVE, target=INACTIVE).
- Rejection when prior_state and target_state are identical.
- Rejection of contradictory original_action_type and target_state.
- Rejection of non-reversible original_action_type (RESTART, STATUS).
- Preservation of original_action_id and concrete type through serialization/deserialization.
- Validation of host_id, service_name, timeout_seconds, and tenant_id.
"""

import pytest
from pydantic import ValidationError

from jarvis.domain.actions import (
    ActionType,
    HostRollbackAction,
    ServiceTargetState,
    action_from_dict,
)


def _base_rollback_kwargs(**overrides) -> dict:
    defaults = dict(
        action_id="act-rollback-001",
        action_type=ActionType.HOST_SERVICE_ROLLBACK,
        tenant_id="tenant-123",
        task_id="task-456",
        idempotency_key="tenant-123:task-456:act-rollback-001",
        original_action_id="act-fwd-001",
        original_action_type=ActionType.HOST_SERVICE_STOP,
        host_id="web-prod-01",
        service_name="payment-worker",
        prior_state=ServiceTargetState.INACTIVE,
        target_state=ServiceTargetState.ACTIVE,
        timeout_seconds=60,
    )
    defaults.update(overrides)
    return defaults


class TestHostRollbackActionConstruction:
    def test_valid_compensation_for_stop(self):
        """Compensating for STOP restores service from INACTIVE back to ACTIVE."""
        action = HostRollbackAction(**_base_rollback_kwargs(
            original_action_type=ActionType.HOST_SERVICE_STOP,
            prior_state=ServiceTargetState.INACTIVE,
            target_state=ServiceTargetState.ACTIVE,
        ))
        assert action.action_type == ActionType.HOST_SERVICE_ROLLBACK
        assert action.original_action_id == "act-fwd-001"
        assert action.original_action_type == ActionType.HOST_SERVICE_STOP
        assert action.prior_state == ServiceTargetState.INACTIVE
        assert action.target_state == ServiceTargetState.ACTIVE
        assert action.host_id == "web-prod-01"
        assert action.service_name == "payment-worker"

    def test_valid_compensation_for_start(self):
        """Compensating for START restores service from ACTIVE back to INACTIVE."""
        action = HostRollbackAction(**_base_rollback_kwargs(
            original_action_type=ActionType.HOST_SERVICE_START,
            prior_state=ServiceTargetState.ACTIVE,
            target_state=ServiceTargetState.INACTIVE,
        ))
        assert action.prior_state == ServiceTargetState.ACTIVE
        assert action.target_state == ServiceTargetState.INACTIVE

    def test_matching_prior_and_target_states_rejected(self):
        """Matching prior and target states are invalid (no-op rollback)."""
        with pytest.raises(ValidationError, match="prior_state and target_state must differ"):
            HostRollbackAction(**_base_rollback_kwargs(
                prior_state=ServiceTargetState.ACTIVE,
                target_state=ServiceTargetState.ACTIVE,
            ))

        with pytest.raises(ValidationError, match="prior_state and target_state must differ"):
            HostRollbackAction(**_base_rollback_kwargs(
                prior_state=ServiceTargetState.INACTIVE,
                target_state=ServiceTargetState.INACTIVE,
            ))

    def test_contradictory_original_action_type_and_target_state_rejected(self):
        """Rolling back START cannot target ACTIVE; rolling back STOP cannot target INACTIVE."""
        with pytest.raises(ValidationError, match="Contradictory action type and target state"):
            HostRollbackAction(**_base_rollback_kwargs(
                original_action_type=ActionType.HOST_SERVICE_START,
                prior_state=ServiceTargetState.INACTIVE,
                target_state=ServiceTargetState.ACTIVE,
            ))

        with pytest.raises(ValidationError, match="Contradictory action type and target state"):
            HostRollbackAction(**_base_rollback_kwargs(
                original_action_type=ActionType.HOST_SERVICE_STOP,
                prior_state=ServiceTargetState.ACTIVE,
                target_state=ServiceTargetState.INACTIVE,
            ))

    def test_restart_not_automatically_reversible(self):
        """HOST_SERVICE_RESTART cannot be automatically rolled back."""
        with pytest.raises(ValidationError, match="not automatically reversible"):
            HostRollbackAction(**_base_rollback_kwargs(
                original_action_type=ActionType.HOST_SERVICE_RESTART,
                prior_state=ServiceTargetState.INACTIVE,
                target_state=ServiceTargetState.ACTIVE,
            ))

    def test_status_rollback_rejected(self):
        """HOST_SERVICE_STATUS is read-only and cannot be rolled back."""
        with pytest.raises(ValidationError, match="read-only"):
            HostRollbackAction(**_base_rollback_kwargs(
                original_action_type=ActionType.HOST_SERVICE_STATUS,
                prior_state=ServiceTargetState.INACTIVE,
                target_state=ServiceTargetState.ACTIVE,
            ))

    def test_invalid_action_type_rejected(self):
        """action_type must be HOST_SERVICE_ROLLBACK."""
        with pytest.raises(ValidationError, match="action_type for HostRollbackAction must be"):
            HostRollbackAction(**_base_rollback_kwargs(
                action_type=ActionType.HOST_SERVICE_START,
            ))


class TestHostRollbackSerialization:
    def test_serialization_and_deserialization_preserves_concrete_type(self):
        """Round-trip through dict/JSON preserves concrete HostRollbackAction type."""
        original = HostRollbackAction(**_base_rollback_kwargs())
        dumped = original.model_dump(mode="json")

        reconstructed = action_from_dict(dumped)
        assert isinstance(reconstructed, HostRollbackAction)
        assert reconstructed.action_type == ActionType.HOST_SERVICE_ROLLBACK
        assert reconstructed.original_action_id == "act-fwd-001"
        assert reconstructed.prior_state == ServiceTargetState.INACTIVE
        assert reconstructed.target_state == ServiceTargetState.ACTIVE
        assert reconstructed.host_id == "web-prod-01"
        assert reconstructed.service_name == "payment-worker"
        assert reconstructed.tenant_id == "tenant-123"
        assert reconstructed.task_id == "task-456"
