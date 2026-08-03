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

## v0.3.x: Planned Recovery Hardening

- Lease recovery for tasks left `RUNNING` after worker loss.
- Idempotent submission.
- Explicit fault-recovery behavior and validation.

## Downstream Research

Separate research repositories may reuse this foundation for LLM inference benchmarking and
load-aware scheduling. Those repositories own inference engines, model/GPU runtimes, dynamic
request loads, TTFT, TPOT, throughput, and domain-specific scheduling policies.

The roadmap is directional only; it does not promise dates or claim that planned work exists.
