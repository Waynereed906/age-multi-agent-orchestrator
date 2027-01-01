import unittest

from age_orchestrator import (
    AGEConfig,
    AGEOrchestrator,
    AgentRequest,
    AgentResponse,
    DecisionStatus,
    EchoLedger,
    FallbackMode,
)
from age_orchestrator.core import EnvelopeViolation, IngressRejected


class FixedAgent:
    def __init__(self, agent_id, proposal):
        self.agent_id = agent_id
        self.proposal = proposal
        self.called = False

    def respond(self, request: AgentRequest) -> AgentResponse:
        self.called = True
        return AgentResponse(
            agent_id=self.agent_id,
            run_id=request.run_id,
            correlation_id=request.correlation_id,
            sequence=request.sequence,
            message_id=f"{self.agent_id}:{request.run_id}",
            proposal=self.proposal,
        )


class StaleAgent(FixedAgent):
    def respond(self, request: AgentRequest) -> AgentResponse:
        response = super().respond(request)
        return AgentResponse(
            agent_id=response.agent_id,
            run_id="old-run",
            correlation_id=response.correlation_id,
            sequence=response.sequence,
            message_id=response.message_id,
            proposal=response.proposal,
        )


class FailedAgent:
    agent_id = "offline"

    def respond(self, request: AgentRequest) -> AgentResponse:
        raise ConnectionError("channel unavailable")


class AGEOrchestratorTests(unittest.TestCase):
    def test_settles_on_unique_majority(self):
        decision = AGEOrchestrator().run(
            "  summarize the evidence  ",
            [FixedAgent("a", "Answer A"), FixedAgent("b", "answer   a"), FixedAgent("c", "Answer B")],
        )

        self.assertEqual(decision.status, DecisionStatus.SETTLED)
        self.assertEqual(decision.answer, "Answer A")
        self.assertEqual(decision.vote_count, 2)
        self.assertEqual(decision.required_quorum, 2)

    def test_stale_reply_is_rejected_and_does_not_count_toward_quorum(self):
        decision = AGEOrchestrator().run(
            "task",
            [StaleAgent("a", "same"), FixedAgent("b", "same"), FixedAgent("c", "different")],
        )

        self.assertEqual(decision.status, DecisionStatus.UNRESOLVED)
        self.assertEqual(decision.eligible_agents, ("b", "c"))
        self.assertEqual(len(decision.rejected_messages), 1)
        self.assertEqual(decision.fallback_mode, FallbackMode.CONTACT_PRIMACY_PASSIVE_ECHO)

    def test_channel_loss_fails_closed_when_remaining_votes_miss_quorum(self):
        decision = AGEOrchestrator().run(
            "task",
            [FixedAgent("a", "same"), FailedAgent(), FixedAgent("c", "other")],
        )

        self.assertEqual(decision.status, DecisionStatus.UNRESOLVED)
        self.assertIsNone(decision.answer)
        self.assertEqual(decision.unavailable_agents, ("offline",))
        self.assertEqual(decision.fallback_mode, FallbackMode.CONTACT_PRIMACY_PASSIVE_ECHO)

    def test_echo_layer_observes_recurrence_without_changing_votes(self):
        ledger = EchoLedger()
        orchestrator = AGEOrchestrator(echo_ledger=ledger)
        agents = [FixedAgent("a", "stable proposal")]

        first = orchestrator.run("task", agents)
        second = orchestrator.run("task", agents)

        self.assertEqual(first.status, DecisionStatus.SETTLED)
        self.assertFalse(first.echoes[0].repeated_across_runs)
        self.assertTrue(second.echoes[0].repeated_across_runs)
        self.assertEqual(second.status, DecisionStatus.SETTLED)

    def test_envelope_and_ingress_reject_out_of_bounds_inputs(self):
        orchestrator = AGEOrchestrator(AGEConfig(max_task_chars=4))
        with self.assertRaises(EnvelopeViolation):
            orchestrator.run("too long", [FixedAgent("a", "ok")])
        with self.assertRaises(IngressRejected):
            AGEOrchestrator().run("\x00\x01", [FixedAgent("a", "ok")])

    def test_duplicate_agent_ids_are_rejected(self):
        with self.assertRaises(IngressRejected):
            AGEOrchestrator().run("task", [FixedAgent("a", "one"), FixedAgent("a", "two")])

    def test_impossible_quorum_is_rejected_before_agent_invocation(self):
        agent = FixedAgent("a", "proposal")

        with self.assertRaises(EnvelopeViolation):
            AGEOrchestrator(AGEConfig(max_agents=3, quorum=2)).run("task", [agent])

        self.assertFalse(agent.called)


if __name__ == "__main__":
    unittest.main()
