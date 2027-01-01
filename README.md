# AGE Multi-Agent Orchestration

**A dependency-free Python control plane for governed, deterministic multi-agent orchestration.**

AGE (Adapting Governing Engine) coordinates a single request wave across agent adapters, validates every reply at the agent-governor seam, and settles only when one normalized proposal reaches a configured quorum. The reference implementation is designed for clear integration boundaries, bounded execution, and fail-closed decisions.

## What it does

The orchestrator sends one correlated request to each configured agent, validates replies at the interface seam, then settles only when a unique proposal reaches quorum. It returns an unresolved decision rather than inventing a fallback answer when convergence fails. It never executes tools or treats a proposal as authorization to act.

| Layer | Prototype responsibility |
| --- | --- |
| E0 — Envelope | Hard limits on task size, fan-out, proposal size, and quorum configuration. |
| G3 — Ingress Stripping | Rejects empty/malformed inputs and strips control characters from the task before dispatch. This is structural cleanup, not prompt-injection detection. |
| G1 — Seam Check | Correlates each reply to the run, agent, and phase; rejects stale, duplicate, malformed, or over-limit replies. |
| A3 — Second-order Invariance | Bounds fan-out and proposal bursts. The prototype uses one wave and does not run corrective retry loops. |
| G2 — Meta-Convergence | Uses deterministic normalized-proposal voting and requires a unique quorum winner. |
| Echo Governance | Keeps a bounded, in-memory history of per-agent proposal fingerprints. It reports recurring echoes but never changes votes or emits counter-actions. |

On communication failure or rejected replies, only valid current-run proposals can contribute to G2; echo history remains passive. If the remaining proposals do not form quorum, the result is `UNRESOLVED`. The rolling echo ledger is process-local and is not durable across restarts.

## Quick start

Requires Python 3.10+; there are no runtime or test dependencies.

```sh
PYTHONPATH=src python -m unittest discover -s tests -v
```

Implement the `Agent` protocol with an `agent_id` and a synchronous `respond(AgentRequest) -> AgentResponse` method. Keep external model/tool adapters outside the governor: validate their output as data, and enforce tool permissions separately before any action.

## Scope and limitations

This is a control-plane skeleton, not a production-ready safety guarantee. It does not prove semantic truth, detect prompt injection, persist telemetry, attribute higher-order causality, or coordinate distributed workers across machines. The in-memory echo ledger is bounded and passive by design. Production deployments need authenticated transport, durable event provenance, strict adapter/tool authorization, time/resource isolation, and fault-injection testing.
