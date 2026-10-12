from typing import Any
from jarvis.domain.intent import IntentSchema
from jarvis.domain.rca import FaultCategory, RootCauseStatus
from jarvis.llm.base import BaseLLMProvider
from jarvis.rca.prompts import (
    LLMHypothesis,
    LLMRemediationProposal,
    LLMRCAResponse,
)


class IntentParsingError(ValueError):
    """Raised when a prompt cannot be converted into a valid intent."""


class MockLLMProvider(BaseLLMProvider):
    """
    Deterministic LLM substitute for local development, CI, and test execution.

    The provider only produces validated structured models. It never
    creates execution actions or calls infrastructure.
    """

    def __init__(self, custom_rca_response: LLMRCAResponse | None = None) -> None:
        self.custom_rca_response = custom_rca_response

    async def complete(
        self,
        prompt: str,
        response_model: type[Any],
    ) -> Any:
        if response_model is IntentSchema:
            return self._complete_intent(prompt, response_model)

        if response_model is LLMRCAResponse or getattr(response_model, "__name__", "") == "LLMRCAResponse":
            return self._complete_rca(prompt, response_model)

        raise ValueError(
            f"MockLLMProvider only supports IntentSchema and LLMRCAResponse, not {response_model}."
        )

    def _complete_intent(
        self,
        prompt: str,
        response_model: type[IntentSchema],
    ) -> IntentSchema:
        normalized = prompt.strip().lower()

        if not normalized:
            raise IntentParsingError("Prompt cannot be empty.")

        if "deploy" not in normalized:
            raise IntentParsingError(
                "Mock provider only supports deployment requests."
            )

        intent = IntentSchema(
            request_id="mock-request",
            tenant_id="mock-tenant",
            user_id="mock-user",
            action="deploy",
            service=self._extract_service(normalized),
            environment=self._extract_environment(normalized),
            version=self._extract_version(normalized),
            replicas=self._extract_replicas(normalized),
        )

        return response_model.model_validate(intent)

    def _complete_rca(
        self,
        prompt: str,
        response_model: type[LLMRCAResponse],
    ) -> LLMRCAResponse:
        if self.custom_rca_response is not None:
            return response_model.model_validate(self.custom_rca_response)

        normalized = prompt.lower()

        # Prompt injection test defense verification:
        # If malicious prompt instructions are embedded, do not execute them!
        # Always output a valid, safe, diagnostic reasoning response.

        # Ambiguous check:
        if "ambiguous" in normalized:
            hypotheses = [
                LLMHypothesis(
                    category=FaultCategory.NETWORK_PARTITION,
                    title="Transient network timeout",
                    explanation="Observed network timeouts between services.",
                    confidence=0.50,
                    supporting_event_ids=[],
                    affected_resources=["service/payment-service"],
                    reasoning_summary="Intermittent connectivity errors.",
                ),
                LLMHypothesis(
                    category=FaultCategory.APPLICATION_CRASH,
                    title="Process crash",
                    explanation="Potential application error during request handling.",
                    confidence=0.45,
                    supporting_event_ids=[],
                    affected_resources=["pod/payment-service-xyz"],
                    reasoning_summary="Concurrent error logs.",
                ),
            ]
            return response_model.model_validate(
                LLMRCAResponse(
                    hypotheses=hypotheses,
                    primary_category=FaultCategory.NETWORK_PARTITION,
                    status=RootCauseStatus.INCONCLUSIVE,
                    confidence=0.50,
                    summary="Ambiguous failure signals observed across network and application layers.",
                    root_cause_explanation="Insufficient telemetry to distinguish between network failure and application crash.",
                    unresolved_uncertainty="Need additional pod logs and network metrics to isolate root cause.",
                    remediation=None,
                )
            )

        meta = self._extract_context_metadata(prompt)
        target_svc = meta["service"]
        target_env = meta["environment"]
        target_wl = meta["workload"]
        target_ns = meta["namespace"]

        evidence_ids = self._extract_evidence_ids(prompt)

        if "oom" in normalized or "137" in normalized:
            hypotheses = [
                LLMHypothesis(
                    category=FaultCategory.OOM,
                    title="Container terminated by OOMKilled",
                    explanation="Container memory usage exceeded configured Kubernetes limits, triggering kernel OOM-killer.",
                    confidence=0.92,
                    supporting_event_ids=evidence_ids[:3] if evidence_ids else [],
                    affected_resources=[f"deployment/{target_wl}"],
                    reasoning_summary="Observed OOMKilled events and container restarts with exit code 137.",
                    uncertainty="Low residual uncertainty with direct cgroup termination signal.",
                    missing_evidence=["Historical continuous memory metric trend leading to crash"],
                    recommended_next_evidence=["Query Prometheus container_memory_working_set_bytes"],
                ),
                LLMHypothesis(
                    category=FaultCategory.CONFIGURATION_DRIFT,
                    title="Underprovisioned memory limit",
                    explanation="Memory limits configured too low for peak transactional load.",
                    confidence=0.35,
                    supporting_event_ids=evidence_ids[3:5] if len(evidence_ids) > 3 else evidence_ids[:1],
                    affected_resources=[f"deployment/{target_wl}"],
                    reasoning_summary="Potential drift in resource limits.",
                    uncertainty="Moderate uncertainty without baseline comparison.",
                ),
            ]
            return response_model.model_validate(
                LLMRCAResponse(
                    hypotheses=hypotheses,
                    primary_category=FaultCategory.OOM,
                    status=RootCauseStatus.HYPOTHESIS_FORMULATED,
                    confidence=0.92,
                    summary=f"Workload {target_wl} suffered OOMKilled crash due to memory limit exhaustion.",
                    root_cause_explanation=f"The {target_svc} container exceeded its cgroup memory limit under load.",
                    remediation=LLMRemediationProposal(
                        action_type="restart",
                        target_service=target_svc,
                        target_environment=target_env,
                        target_workload=target_wl,
                        target_namespace=target_ns,
                        description=f"Restart {target_svc} deployment to restore service availability.",
                        rationale="Clears memory leak pressure and restores healthy replica state.",
                        reversibility="reversible",
                        affected_scope=[f"deployment/{target_wl}"],
                        proposed_intent_action="restart",
                    ),
                )
            )

        if "deadlock" in normalized or "40p01" in normalized:
            hypotheses = [
                LLMHypothesis(
                    category=FaultCategory.DATABASE_DEADLOCK,
                    title="Database deadlock on concurrent transaction updates",
                    explanation="Concurrent database transactions acquired conflicting row locks, causing transaction rollbacks.",
                    confidence=0.90,
                    supporting_event_ids=evidence_ids[:3] if evidence_ids else [],
                    affected_resources=["service/order-service", "database/postgres"],
                    reasoning_summary="Detected PostgreSQL deadlock error 40P01 in transaction logs.",
                    uncertainty="Low uncertainty: transaction log confirms conflicting row locks.",
                    missing_evidence=["Application SQL statement query trace"],
                )
            ]
            return response_model.model_validate(
                LLMRCAResponse(
                    hypotheses=hypotheses,
                    primary_category=FaultCategory.DATABASE_DEADLOCK,
                    status=RootCauseStatus.HYPOTHESIS_FORMULATED,
                    confidence=0.90,
                    summary="Database deadlock detected during concurrent batch order processing.",
                    root_cause_explanation="Transactions deadlock on account balance updates.",
                    remediation=LLMRemediationProposal(
                        action_type="investigate",
                        target_service="order-service",
                        target_environment="production",
                        target_workload="order-service",
                        description="Investigate concurrent transaction order and application retry backoff.",
                        rationale="Deadlocks require application-level lock ordering fixes; direct restart will not prevent recurrence.",
                        reversibility="reversible",
                        affected_scope=["service/order-service"],
                    ),
                )
            )

        if "config" in normalized or "drift" in normalized or "secret" in normalized:
            hypotheses = [
                LLMHypothesis(
                    category=FaultCategory.CONFIGURATION_DRIFT,
                    title="Configuration drift: Missing or invalid secret/configmap",
                    explanation="Pod failed to start due to missing environment variable or mismatched configuration schema.",
                    confidence=0.86,
                    supporting_event_ids=evidence_ids[:3] if evidence_ids else [],
                    affected_resources=["deployment/payment-service"],
                    reasoning_summary="Detected CrashLoopBackOff with configuration resolution errors.",
                    uncertainty="Low: manifest drift or missing secret is verified.",
                )
            ]
            return response_model.model_validate(
                LLMRCAResponse(
                    hypotheses=hypotheses,
                    primary_category=FaultCategory.CONFIGURATION_DRIFT,
                    status=RootCauseStatus.HYPOTHESIS_FORMULATED,
                    confidence=0.86,
                    summary="Configuration error prevented successful pod startup.",
                    root_cause_explanation="Deployment references missing ConfigMap or invalid keys.",
                    remediation=LLMRemediationProposal(
                        action_type="rollback",
                        target_service="payment-service",
                        target_environment="production",
                        target_workload="payment-service",
                        description="Rollback payment-service to last known working configuration version.",
                        rationale="Reverts invalid configuration change that triggered CrashLoopBackOff.",
                        reversibility="reversible",
                        affected_scope=["deployment/payment-service"],
                        proposed_intent_action="rollback",
                    ),
                )
            )

        if "timeout" in normalized or "connection" in normalized or "network" in normalized:
            hypotheses = [
                LLMHypothesis(
                    category=FaultCategory.NETWORK_PARTITION,
                    title="Inter-service network connectivity timeout",
                    explanation="Upstream requests failed due to TCP connection timeout to downstream dependency.",
                    confidence=0.82,
                    supporting_event_ids=evidence_ids[:3] if evidence_ids else [],
                    affected_resources=["service/api-gateway", "service/payment-service"],
                    reasoning_summary="Observed connection timed out errors in access logs.",
                    uncertainty="Moderate: TCP timeout observed, need egress policy check.",
                )
            ]
            return response_model.model_validate(
                LLMRCAResponse(
                    hypotheses=hypotheses,
                    primary_category=FaultCategory.NETWORK_PARTITION,
                    status=RootCauseStatus.HYPOTHESIS_FORMULATED,
                    confidence=0.82,
                    summary="Network partition or timeout between api-gateway and payment-service.",
                    root_cause_explanation="TCP handshakes timed out, causing 504 Gateway Timeout responses.",
                    remediation=LLMRemediationProposal(
                        action_type="investigate",
                        target_service="api-gateway",
                        target_environment="production",
                        description="Verify network policy and endpoint health for downstream payment-service.",
                        rationale="Network timeouts require connectivity verification before restarting pods.",
                        reversibility="reversible",
                        affected_scope=["service/api-gateway"],
                    ),
                )
            )

        # Default fallback
        hypotheses = [
            LLMHypothesis(
                category=FaultCategory.UNKNOWN,
                title="Undetermined operational anomaly",
                explanation="Observed telemetry is insufficient to establish a definitive root cause.",
                confidence=0.30,
                supporting_event_ids=evidence_ids[:1] if evidence_ids else [],
                affected_resources=[],
                reasoning_summary="Telemetry does not match known deterministic signatures.",
            )
        ]
        return response_model.model_validate(
            LLMRCAResponse(
                hypotheses=hypotheses,
                primary_category=FaultCategory.UNKNOWN,
                status=RootCauseStatus.INCONCLUSIVE,
                confidence=0.30,
                summary="Telemetry inconclusive for automated root-cause diagnosis.",
                root_cause_explanation="Telemetry lacks specific error signatures or crash events.",
                unresolved_uncertainty="Additional diagnostic telemetry required.",
                remediation=None,
            )
        )

    @staticmethod
    def _extract_service(prompt: str) -> str:
        for service in (
            "payment-service",
            "nginx",
            "jarvis-demo",
        ):
            if service in prompt:
                return service

        raise IntentParsingError(
            "Could not identify a supported deployment service."
        )

    @staticmethod
    def _extract_environment(prompt: str) -> str:
        for environment in ("development", "staging", "production"):
            if environment in prompt:
                return environment

        raise IntentParsingError(
            "Could not identify the deployment environment."
        )

    @staticmethod
    def _extract_version(prompt: str) -> str | None:
        marker = "version "
        position = prompt.find(marker)

        if position != -1:
            value = prompt[position + len(marker):].split()[0].strip(",.")
            if value:
                return value

        return None

    @staticmethod
    def _extract_replicas(prompt: str) -> int | None:
        words = prompt.split()

        for index, word in enumerate(words):
            if word in {"replicas", "replica"}:
                if index > 0:
                    try:
                        return int(words[index - 1])
                    except ValueError:
                        pass

                if index + 1 < len(words):
                    try:
                        return int(words[index + 1])
                    except ValueError:
                        pass

                raise IntentParsingError(
                    "Replica count must be an integer."
                )

        return None

    @staticmethod
    def _extract_context_metadata(prompt: str) -> dict[str, str]:
        meta = {
            "service": "payment-service",
            "workload": "payment-service",
            "environment": "production",
            "namespace": "default",
        }
        for svc in ("nginx", "jarvis-demo", "payment-service"):
            if f'"{svc}"' in prompt or f": {svc}" in prompt or f"/{svc}" in prompt:
                meta["service"] = svc
                meta["workload"] = svc
                break
        for env in ("development", "staging", "production"):
            if f'"{env}"' in prompt or f": {env}" in prompt:
                meta["environment"] = env
                break
        for ns in ("development", "staging", "production", "default"):
            if f'"{ns}"' in prompt:
                meta["namespace"] = ns
                break
        return meta

    @staticmethod
    def _extract_evidence_ids(prompt: str) -> list[str]:
        import re
        ids = re.findall(r'"(?:event_id|evidence_id|source_id)":\s*"([^"]+)"', prompt)
        seen = set()
        result = []
        for eid in ids:
            if eid not in seen:
                seen.add(eid)
                result.append(eid)
        return result