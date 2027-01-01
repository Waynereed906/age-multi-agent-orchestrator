"""Small, deterministic AGE control plane for one-wave agent orchestration.

The governor validates structure and convergence; it does not establish that
agent proposals are true, safe, or authorized to execute.
"""

from __future__ import annotations

from collections import Counter, OrderedDict
from dataclasses import dataclass
from enum import Enum
import hashlib
import unicodedata
from typing import Protocol, Sequence
from uuid import uuid4


class AGEError(ValueError):
    """Base class for a rejected AGE request or configuration."""


class EnvelopeViolation(AGEError):
    """A hard E0 envelope bound was exceeded."""


class IngressRejected(AGEError):
    """G3 could not produce a structurally valid task."""


class DecisionStatus(str, Enum):
    SETTLED = "settled"
    UNRESOLVED = "unresolved"


class FallbackMode(str, Enum):
    NORMAL = "normal"
    CONTACT_PRIMACY_PASSIVE_ECHO = "contact_primacy_passive_echo"


@dataclass(frozen=True)
class AGEConfig:
    max_task_chars: int = 10_000
    max_agents: int = 8
    max_proposal_chars: int = 4_000
    quorum: int | None = None
    echo_history_size: int = 512

    def __post_init__(self) -> None:
        if min(
            self.max_task_chars,
            self.max_agents,
            self.max_proposal_chars,
            self.echo_history_size,
        ) < 1:
            raise ValueError("AGE limits must be positive")
        if self.quorum is not None and not 1 <= self.quorum <= self.max_agents:
            raise ValueError("quorum must be between 1 and max_agents")


@dataclass(frozen=True)
class AgentRequest:
    run_id: str
    correlation_id: str
    sequence: int
    task: str
    contact_template: str


@dataclass(frozen=True)
class AgentResponse:
    agent_id: str
    run_id: str
    correlation_id: str
    sequence: int
    message_id: str
    proposal: str


class Agent(Protocol):
    @property
    def agent_id(self) -> str: ...

    def respond(self, request: AgentRequest) -> AgentResponse: ...


@dataclass(frozen=True)
class EchoObservation:
    agent_id: str
    proposal_digest: str
    repeated_across_runs: bool
    prior_run_count: int


@dataclass(frozen=True)
class LayerEvent:
    layer: str
    outcome: str
    detail: str


@dataclass(frozen=True)
class Decision:
    run_id: str
    status: DecisionStatus
    answer: str | None
    required_quorum: int
    vote_count: int
    eligible_agents: tuple[str, ...]
    unavailable_agents: tuple[str, ...]
    rejected_messages: tuple[str, ...]
    fallback_mode: FallbackMode
    echoes: tuple[EchoObservation, ...]
    events: tuple[LayerEvent, ...]


class EchoLedger:
    """Bounded, process-local echo observations; never influences voting."""

    def __init__(self, max_entries: int = 512) -> None:
        if max_entries < 1:
            raise ValueError("max_entries must be positive")
        self._max_entries = max_entries
        self._runs_by_proposal: OrderedDict[tuple[str, str], set[str]] = OrderedDict()

    def observe(
        self, run_id: str, responses: Sequence[AgentResponse]
    ) -> tuple[EchoObservation, ...]:
        observations: list[EchoObservation] = []
        for response in responses:
            normalized = _normalize_proposal(response.proposal)
            key = (response.agent_id, normalized)
            prior_runs = self._runs_by_proposal.get(key, set())
            prior_count = len(prior_runs)
            observations.append(
                EchoObservation(
                    agent_id=response.agent_id,
                    proposal_digest=hashlib.sha256(normalized.encode("utf-8")).hexdigest(),
                    repeated_across_runs=any(prior != run_id for prior in prior_runs),
                    prior_run_count=prior_count,
                )
            )
            prior_runs.add(run_id)
            self._runs_by_proposal[key] = prior_runs
            self._runs_by_proposal.move_to_end(key)
            while len(self._runs_by_proposal) > self._max_entries:
                self._runs_by_proposal.popitem(last=False)
        return tuple(observations)


class AGEOrchestrator:
    """Govern a single request wave and settle only a unique quorum proposal."""

    def __init__(self, config: AGEConfig | None = None, echo_ledger: EchoLedger | None = None):
        self.config = config or AGEConfig()
        self.echo_ledger = echo_ledger or EchoLedger(self.config.echo_history_size)

    def run(self, task: str, agents: Sequence[Agent]) -> Decision:
        events: list[LayerEvent] = []
        normalized_task = self._admit_task(task, agents, events)
        agent_list = tuple(agents)
        agent_ids = tuple(agent.agent_id for agent in agent_list)
        if any(not isinstance(agent_id, str) or not agent_id.strip() for agent_id in agent_ids):
            raise IngressRejected("G3 requires every agent to have a non-empty string agent_id")
        if len(set(agent_ids)) != len(agent_ids):
            raise IngressRejected("G3 requires unique agent_id values")
        events.append(LayerEvent("G1", "locked", "Unique agent identities and one request phase established"))
        events.append(LayerEvent("A3", "bounded", "Single wave; fan-out is within the configured envelope"))

        run_id = str(uuid4())
        correlation_id = str(uuid4())
        request = AgentRequest(
            run_id=run_id,
            correlation_id=correlation_id,
            sequence=1,
            task=normalized_task,
            contact_template=normalized_task,
        )
        responses: list[AgentResponse] = []
        unavailable: list[str] = []
        rejected: list[str] = []
        seen_message_ids: set[str] = set()

        for agent in agent_list:
            try:
                response = agent.respond(request)
            except (ConnectionError, TimeoutError):
                unavailable.append(agent.agent_id)
                events.append(LayerEvent("G1", "channel_lost", f"No usable reply from {agent.agent_id}"))
                continue

            reason = self._response_rejection(response, agent.agent_id, request, seen_message_ids)
            if reason is not None:
                rejected.append(f"{agent.agent_id}: {reason}")
                events.append(LayerEvent("G1", "rejected", f"Reply from {agent.agent_id}: {reason}"))
                continue
            assert isinstance(response, AgentResponse)
            seen_message_ids.add(response.message_id)
            responses.append(response)

        required_quorum = self.config.quorum or (len(agent_list) // 2 + 1)
        if required_quorum > len(agent_list):
            raise EnvelopeViolation("configured quorum exceeds the number of participating agents")

        echoes = self.echo_ledger.observe(run_id, responses)
        if echoes:
            events.append(LayerEvent("Echo", "passive", "Recurring proposals observed; echo telemetry did not alter votes"))

        normalized_votes = Counter(_normalize_proposal(response.proposal) for response in responses)
        representative: dict[str, str] = {}
        for response in responses:
            representative.setdefault(_normalize_proposal(response.proposal), response.proposal.strip())
        ranked = normalized_votes.most_common()
        winner_key = ranked[0][0] if ranked else None
        has_unique_winner = len(ranked) == 1 or (len(ranked) > 1 and ranked[0][1] > ranked[1][1])
        settled = bool(
            winner_key is not None
            and normalized_votes[winner_key] >= required_quorum
            and has_unique_winner
        )
        if settled:
            events.append(LayerEvent("G2", "settled", f"Unique proposal reached quorum {required_quorum}"))
            answer = representative[winner_key]
            status = DecisionStatus.SETTLED
        else:
            events.append(LayerEvent("G2", "unresolved", f"No unique proposal reached quorum {required_quorum}"))
            answer = None
            status = DecisionStatus.UNRESOLVED

        fallback = (
            FallbackMode.CONTACT_PRIMACY_PASSIVE_ECHO
            if unavailable or rejected
            else FallbackMode.NORMAL
        )
        if fallback is FallbackMode.CONTACT_PRIMACY_PASSIVE_ECHO:
            events.append(LayerEvent("Fallback", "contact_primacy", "Count only valid current-run replies; keep echo layer passive"))

        return Decision(
            run_id=run_id,
            status=status,
            answer=answer,
            required_quorum=required_quorum,
            vote_count=normalized_votes[winner_key] if settled and winner_key is not None else 0,
            eligible_agents=tuple(response.agent_id for response in responses),
            unavailable_agents=tuple(unavailable),
            rejected_messages=tuple(rejected),
            fallback_mode=fallback,
            echoes=echoes,
            events=tuple(events),
        )

    def _admit_task(
        self, task: str, agents: Sequence[Agent], events: list[LayerEvent]
    ) -> str:
        if not isinstance(task, str):
            raise IngressRejected("G3 requires task to be a string")
        if len(task) > self.config.max_task_chars:
            raise EnvelopeViolation("task exceeds max_task_chars")
        if not agents:
            raise IngressRejected("at least one agent is required")
        if len(agents) > self.config.max_agents:
            raise EnvelopeViolation("agent fan-out exceeds max_agents")
        events.append(LayerEvent("E0", "within_envelope", "Task and fan-out bounds satisfied"))
        cleaned = "".join(
            char
            for char in task
            if unicodedata.category(char) != "Cs"
            and (unicodedata.category(char) != "Cc" or char in "\n\t")
        ).strip()
        if not cleaned:
            raise IngressRejected("G3 removed all content or task is empty")
        if len(cleaned) > self.config.max_task_chars:
            raise EnvelopeViolation("normalized task exceeds max_task_chars")
        events.append(LayerEvent("G3", "normalized", "Control characters removed; task retained as untrusted content"))
        return cleaned

    def _response_rejection(
        self,
        response: object,
        expected_agent_id: str,
        request: AgentRequest,
        seen_message_ids: set[str],
    ) -> str | None:
        if not isinstance(response, AgentResponse):
            return "reply does not match the AgentResponse contract"
        if response.agent_id != expected_agent_id:
            return "agent identity mismatch"
        if response.run_id != request.run_id or response.correlation_id != request.correlation_id:
            return "stale or cross-run correlation"
        if response.sequence != request.sequence:
            return "phase/sequence mismatch"
        if not isinstance(response.message_id, str) or not response.message_id.strip():
            return "message_id is missing"
        if response.message_id in seen_message_ids:
            return "duplicate message_id"
        if not isinstance(response.proposal, str):
            return "proposal must be a string"
        if len(response.proposal) > self.config.max_proposal_chars:
            return "proposal exceeds max_proposal_chars"
        if any(unicodedata.category(char) == "Cs" for char in response.proposal):
            return "proposal contains malformed Unicode"
        if not response.proposal.strip():
            return "proposal is empty"
        return None


def _normalize_proposal(proposal: str) -> str:
    return " ".join(proposal.split()).casefold()
