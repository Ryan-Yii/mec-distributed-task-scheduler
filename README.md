# MEC Distributed Task Scheduler

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/Ryan-Yii/mec-distributed-task-scheduler?label=release)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/releases/tag/v0.1.0)

[中文文档](README.zh-CN.md)

MEC Distributed Task Scheduler is a research-oriented reference implementation for studying reliable distributed task execution and policy-controlled scheduling. Phase 1 focuses on transparent system mechanics and reproducible behavior rather than production deployment.

## System Snapshot

| Area | Implementation |
| --- | --- |
| Control plane | FastAPI |
| State and queue | Redis |
| Execution | Scalable workers |
| Policies | FIFO, Shortest Job First, Priority |
| Reliability | Atomic claim, retries, timeout, heartbeats |
| Observability | Streamlit dashboard |
| Deployment | Docker Compose |
| Verification | pytest, real-Redis tests, smoke test, CI |

The current Phase 1 system is a general distributed task-scheduling foundation. It does not yet model wireless links, mobile devices, edge/cloud placement, transmission energy, or MEC offloading decisions. It also does not yet run arbitrary model training; its architecture is a controlled foundation for later ML workload handlers and scheduling research.

## Reliability Properties

- **Atomic claim:** Redis WATCH/MULTI makes a queued record unavailable to competing successful claimers before it becomes RUNNING.
- **Lifecycle rules:** one state machine permits PENDING -> QUEUED -> RUNNING -> SUCCESS, FAILED, or CANCELLED, with a retry path from RUNNING back to QUEUED.
- **Stable policies:** FIFO, SJF, and Priority use documented creation-time and task-ID tie-breaks.
- **Worker liveness:** workers register and refresh heartbeats; online/offline display is derived from heartbeat age.
- **Execution boundary:** registered tasks run in a child process with a real timeout. Running cancellation is cooperative and depends on handlers checking the cancellation signal.
- **Single source of truth:** Phase 1 task records, queue membership, policy, and worker state live in Redis.

This is not end-to-end exactly-once execution. A process failure after a claim can leave a record RUNNING; no automatic lease recovery is currently implemented. Handlers with external side effects need their own idempotency design. Redis persistence loss removes Phase 1 state. These boundaries are intentional research-system limitations, not production guarantees.

## Quick Start

Docker Compose uses a scalable worker service:

~~~bash
docker compose up --build --scale worker=3
~~~

- FastAPI service: <http://localhost:8000>
- OpenAPI documentation: <http://localhost:8000/docs>
- Streamlit dashboard: <http://localhost:8501>

These are the default Compose ports from `docker-compose.yml`; local process settings are configurable through `API_BASE_URL` and `REDIS_URL`. To retain Redis data when stopping:

~~~bash
docker compose down
~~~

The project never removes volumes automatically. Only use docker compose down -v when you explicitly want to discard the named demonstration volume.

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

See [architecture documentation](docs/architecture.md) for keys, legal task transitions, atomic-claim behavior, and failure modes.

## Reproducible Policy Benchmark

The benchmark runs the same fixed-seed, bounded sleep workload separately under FIFO, SJF, and Priority, with an isolated temporary Redis namespace per policy. It exports workload, configuration, raw task records, summaries, and environment metadata to a caller-chosen directory.

~~~bash
uv run python scripts/benchmark_policies.py \
  --task-count 24 --worker-count 3 --seed 20260722 \
  --output-dir benchmark-results/local
~~~

It reports throughput, mean/P50/P95 queue wait, mean/P95 turnaround, task completion outcomes, retry and timeout counts, and per-worker task counts when those values can be derived from persisted lifecycle timestamps. See [benchmarking.md](docs/benchmarking.md) for the workload design, output schema, and interpretation limits.

A compact, real local example is committed in [docs/examples/benchmark](docs/examples/benchmark), together with a validator that reconstructs its summaries from raw records:

~~~bash
uv run python scripts/validate_benchmark_output.py docs/examples/benchmark
~~~

| Policy | Completed tasks | Mean queue wait (s) | Mean turnaround (s) |
| --- | ---: | ---: | ---: |
| FIFO | 12 | 0.410 | 0.664 |
| SJF | 12 | 0.378 | 0.624 |
| Priority | 12 | 0.405 | 0.654 |

These measurements describe one local environment and demonstrate the benchmarking workflow only. They are not portable system-performance claims and do not establish universal policy superiority.

## Demo

1. Start Compose and confirm `GET /ready` plus three online workers at `GET /api/v1/workers`, both relative to the FastAPI base URL (`http://localhost:8000` by default).
2. Use the dashboard Generate demo batch, or run uv run python scripts/smoke_test.py.
3. Inspect state transitions, worker assignment, retries, and the current policy in the dashboard or through `GET /api/v1/stats` at the same base URL. Runnable examples are in [docs/api-examples.md](docs/api-examples.md).
4. Stop with docker compose down.

## Testing

The repository includes unit tests, real-Redis integration tests, and an HTTP smoke test. Run all local tests with uv run pytest -q; real-Redis integration tests require TEST_REDIS_URL and are skipped when it is absent. CI also checks Ruff and the Compose configuration across supported Python versions.

## Current Scope and Non-goals

Implemented: typed task submission; Redis queue and records; FIFO/SJF/Priority; atomic claim; multi-worker execution; heartbeats; timeout isolation; retries; cooperative cancellation; Streamlit observability; Docker Compose; automated tests.

Not implemented: network-aware MEC placement; device or edge/cloud topology modeling; bandwidth, transmission-latency, energy, or QoE offloading metrics; authentication; multi-tenancy; Kubernetes; HA Redis; production security; reinforcement learning; arbitrary code execution; or arbitrary model training.

## Roadmap

- **Phase 1.1: reproducible policy benchmarking** - completed deterministic workload generation, isolated namespaces, exported raw records, summary reconstruction, and local-example documentation; failure injection remains future work.
- **Phase 2: MEC-aware scheduling** - edge-node metadata, capacity/load, deadline-aware placement, network/execution latency, energy/QoE metrics, and dynamic workloads.
- **Phase 3: learning-based scheduling** - controlled ML workloads, contextual or RL policies, generalization tests, safety fallbacks, and comparison with rules and optimization.

## Related Projects

For manuscript-oriented QoE- and fairness-aware MEC optimization experiments, see [mec-rdho-offloading](https://github.com/Ryan-Yii/mec-rdho-offloading).

## License

Released under the [MIT License](LICENSE).
