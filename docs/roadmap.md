# Roadmap

## v0.1.x: Stable Foundation

Maintain the existing distributed-scheduling foundation: FastAPI, Redis-backed task and queue
records, workers, task lifecycle transitions, FIFO/SJF/Priority policies, tests, and Docker
Compose. This phase makes no formal policy-performance claim.

## v0.2.x: Experiment and Extension Interfaces

- Maintain the implemented TaskHandler, SchedulingPolicy, WorkerCapability, EventSink, and
  WorkloadTrace contracts.
- Keep structured experiment events, exportable records, validation, and run manifests stable.
- Add only generic capabilities that remain independent from downstream runtimes.

## v0.3.x: Recovery Compatibility and Hardening

- Maintain the implemented execution-lease, fencing, recovery, and optional idempotent-submission
  contracts.
- Harden fault handling only when changes preserve the documented task and API compatibility
  boundaries.
- Continue validating recovery behavior without making production or exactly-once claims.

## Downstream Research

Separate research repositories may reuse this foundation for LLM inference benchmarking and
load-aware scheduling. Those repositories own inference engines, model/GPU runtimes, dynamic
request loads, TTFT, TPOT, throughput, and domain-specific scheduling policies.

The roadmap is directional only; it does not promise dates or claim that planned work exists.
