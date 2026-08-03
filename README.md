# MEC Distributed Task Scheduler

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)

[中文文档](README.zh-CN.md)

MEC Distributed Task Scheduler is a reusable Redis-backed distributed task-scheduling
foundation for downstream research systems, including future LLM inference benchmarking
and load-aware scheduling projects. It provides transparent task execution and
policy-control mechanics; it is not a standalone MEC scheduling-paper track or a
production service.

## Current Status

The project is in its **foundation** stage.

The v0.3.0 research-foundation release is prepared for review. It does not create a Git tag or
GitHub Release. A historical v0.1.0 tag exists; v0.3.0 is the first prepared version that includes
the extension, experiment-instrumentation, and recovery contracts described here.

| Area | Current implementation |
| --- | --- |
| Control plane | FastAPI |
| State and queue | Redis |
| Execution | Scalable workers with registered safe tasks |
| Policies | FIFO, Shortest Job First (SJF), Priority |
| Reliability mechanisms | Atomic claim, execution leases, fenced recovery, retry, timeout, heartbeat, cooperative cancellation, optional idempotent submission |
| Visibility | Streamlit dashboard |
| Deployment | Docker Compose |
| Verification | pytest, real-Redis tests, smoke test, CI |

Implemented: typed task submission, Redis task and queue records, the three basic
policies, atomic claiming, multiple workers, heartbeats, timeout isolation, retries,
cooperative cancellation, structured handler/policy contracts, bounded worker capabilities,
structured lifecycle events with JSONL export, deterministic workload replay, run manifests,
data validation, renewable execution leases, fenced expired-task recovery, optional idempotent
submission, dashboard visibility, Docker Compose, and automated tests.

Not implemented: formal policy-performance conclusions, end-to-end exactly-once execution,
high-availability Redis, authentication, multi-tenancy, Kubernetes, production security, GPU
workers, LLM inference engines, model execution, token metrics, TTFT, TPOT, or load-aware LLM
policies. `main` reports no conclusion that one policy is faster, fairer, or otherwise better
than another.

Future benchmarking must use reproducible workloads, repeated experiments, raw data, and
documented interpretation limits. The existing diagnostic benchmark utilities are not a
completed research evaluation or a general performance claim.

## Reliability Boundaries

- Redis WATCH/MULTI atomically prevents two successful concurrent workers from claiming the
  same queued record, binds a fresh execution token, and records a bounded execution lease.
- One state machine permits `PENDING -> QUEUED -> RUNNING -> SUCCESS`, `FAILED`, or
  `CANCELLED`, with retry from `RUNNING` to `QUEUED`.
- FIFO, SJF, and Priority have documented stable creation-time and task-ID tie-breaks.
- Workers register and refresh heartbeats; online/offline status is derived from heartbeat age.
- Registered tasks run in a child process with a real timeout. The worker renews its lease while
  it runs. Running cancellation remains cooperative and depends on handlers checking the
  cancellation signal.
- The separate recovery service requeues an expired leased task when retries remain, or records
  `FAILED` with `lease_expired`; a cancellation already requested at recovery time wins.
- Optional idempotency keys deduplicate the same normalized request while its task is active and
  through a bounded terminal-retention period. The same key with a different request is rejected.
- Redis is the source of truth for task, queue, lease, idempotency-index, policy, and worker state.

This is not end-to-end exactly-once execution. After an execution lease expires, the handler can
run again; external side effects therefore require the handler's own idempotency design. Fencing
prevents a stale worker from overwriting scheduler state, but cannot undo an external effect it
already performed. Redis persistence loss removes scheduler state, leases, and idempotency
indexes. Legacy `RUNNING` records without a lease are deliberately not guessed as expired and
require explicit operator action. These are intentional research-foundation limits, not
production guarantees.

## Quick Start

Docker Compose uses a scalable worker service:

~~~bash
docker compose up --build --scale worker=3
~~~

- FastAPI service: `http://localhost:8000`
- OpenAPI documentation: `http://localhost:8000/docs`
- Streamlit dashboard: `http://localhost:8501`

These are the default Docker Compose ports. To retain Redis data when stopping:

~~~bash
docker compose down
~~~

The project never removes volumes automatically. Only use `docker compose down -v` when you
explicitly want to discard the named demonstration volume.

Compose also starts one `recovery` service. It performs bounded scans for expired execution
leases; workers do not each scan all task records. See [configuration](docs/configuration.md) and
[failure recovery](docs/failure-recovery.md) before changing lease durations or running custom
handlers with external side effects.

For local development:

~~~bash
uv sync --all-groups
uv run ruff check .
uv run ruff format --check .
uv run pytest -q
~~~

## Architecture

~~~mermaid
flowchart TD
  User --> API
  API --> Repository
  Repository --> Redis
  WorkerRunner --> Repository
  WorkerRunner --> ChildProcess
  ChildProcess --> WorkerRunner
  API --> Streamlit
~~~

See [architecture documentation](docs/architecture.md) for keys, legal task transitions,
atomic-claim behavior, and failure modes.

## Relationship to Downstream Research

`mec-distributed-task-scheduler` supplies reusable queueing, worker registration and
heartbeats, task lifecycle handling, and basic policy-control interfaces. Downstream
research repositories can build controlled workloads and domain-specific experiments on
these mechanics without treating this repository as evidence for their results.

- [mec-rdho-offloading](https://github.com/Ryan-Yii/mec-rdho-offloading) is a separate,
  manuscript-oriented MEC optimization experiment project.
- A future LLM research repository may reuse this foundation for request queues, workers,
  lifecycle records, and policy invocation. It must own model inference, GPU workers,
  dynamic request loads, TTFT, TPOT, throughput, and load-aware policies. No unpublished
  repository link is asserted here.

See [LLM integration guidance](docs/llm-integration.md) and the implemented
[extension-point boundaries](docs/extension-points.md). The
[experiment schema](docs/experiment-schema.md) documents trace, manifest, event, export, and
validation contracts.

## Maintenance Status

The general Scheduler's main feature set is now frozen. Future changes are limited to bug fixes,
compatibility improvements, and the smallest interfaces required for downstream integration.
LLM inference policies, runtimes, and experiment results belong in separate research repositories.

See [v0.3.0 release notes](docs/release-notes/v0.3.0.md) and the
[maintenance roadmap](docs/roadmap.md).

## License

Released under the [MIT License](LICENSE).
