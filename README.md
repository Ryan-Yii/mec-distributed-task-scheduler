# MEC Distributed Task Scheduler

[![CI](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml/badge.svg)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/actions/workflows/ci.yml)
[![Python](https://img.shields.io/badge/python-%3E%3D3.10-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![License](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Release](https://img.shields.io/github/v/release/Ryan-Yii/mec-distributed-task-scheduler?label=release)](https://github.com/Ryan-Yii/mec-distributed-task-scheduler/releases/tag/v0.1.0)

[中文文档](README.zh-CN.md)

MEC Distributed Task Scheduler is a research and teaching MVP that demonstrates safe,
Redis-backed distributed task scheduling. It is intended for GitHub presentation, undergraduate
research practice, and later ML Systems extensions - not production deployment.

## Why this project

The project makes the important mechanics visible: typed task validation, a central state
machine, policy-controlled claiming, worker heartbeats, retry records, timeout isolation, and
dashboard observability. Redis is deliberately the only state store in Phase 1.

## Features

- FastAPI API with automatic docs and uniform errors.
- Redis task records, queue, worker heartbeats, policy, and statistics.
- FIFO, Shortest Job First, and Priority policies; each uses a stable creation-time tie break.
- Three bounded built-in tasks: `sleep`, deterministic prime-count `compute`, and numeric
  `data_processing` statistics.
- Atomic task claiming, real child-process timeout, retries, and cooperative cancellation.
- Streamlit pages: Overview, Submit Task, Task Monitor, Workers.
- Docker Compose, pytest, Ruff, an end-to-end smoke test, and GitHub Actions.

## Verified release snapshot

`30 automated tests passed locally.` A real Redis atomic-claim integration scenario was
additionally verified inside the Docker Compose network, followed by an end-to-end smoke test
across three workers. The checks documented here are reproducible; no coverage or download
claims are implied.

## Architecture

```mermaid
flowchart TD
  User["User / Streamlit"] --> API["FastAPI"]
  API --> Redis["Redis"]
  Redis --> Queue["Scheduler / Queue"]
  Queue --> W1["Worker 1"]
  Queue --> W2["Worker 2"]
  Queue --> W3["Worker 3"]
  W1 --> Redis
  W2 --> Redis
  W3 --> Redis
```

See [architecture documentation](docs/architecture.md) for storage keys and reliability notes.

## Technology stack

Python 3.10+, FastAPI, Pydantic v2, redis-py, Redis, Streamlit, Docker Compose, pytest, httpx,
Ruff, uv, and GitHub Actions.

## Quick start

Docker Compose uses a scalable worker service. The main startup command intentionally specifies
the three default workers:

```bash
docker compose up --build --scale worker=3
```

Open:

- FastAPI: <http://localhost:8000>
- OpenAPI docs: <http://localhost:8000/docs>
- Streamlit: <http://localhost:8501>

Change `3` in `--scale worker=3` to adjust worker count. To stop while retaining Redis data:

```bash
docker compose down
```

For a clean demonstration dataset, run `docker compose down -v` first. This is deliberately
never done automatically.

## Local development

Use uv and the project-local Python 3.13 environment; source code remains compatible with
Python 3.10+.

```bash
uv sync --all-groups
uv run pytest -q
uv run ruff check .
uv run ruff format --check .
```

For an external Redis, set `REDIS_URL=redis://localhost:6379/0`, then run API, worker, and
dashboard processes separately:

```bash
uv run uvicorn mec_scheduler.api.app:app --reload
uv run python -m mec_scheduler.worker.main
uv run streamlit run src/mec_scheduler/dashboard/app.py
```

## Demo

1. Start the stack with the main Compose command.
2. Confirm `/ready` and `/api/v1/workers` (three online workers).
3. Use the dashboard's **Generate demo batch**, or run `uv run python scripts/smoke_test.py`.
4. Watch task transitions in Task Monitor, policy changes in Overview, and worker assignment.
5. Inspect `GET /api/v1/stats`; stop using `docker compose down`.

## Scheduling policies

| Policy | Primary order | Stable tie break |
| --- | --- | --- |
| FIFO | Earlier creation | Task ID |
| Shortest Job First | Lower `estimated_duration_seconds` | Earlier creation, task ID |
| Priority | Higher `priority` | Earlier creation, task ID |

Changing `PUT /api/v1/scheduler/policy` takes effect at the next claim because queued records
are ranked using the current policy rather than a stale enqueue score.

## Built-in tasks

| Type | Input | Bounded behavior |
| --- | --- | --- |
| `sleep` | `seconds` (0.1-30) | Cooperative wait, returns actual elapsed time |
| `compute` | `number_limit` or `iterations` | Deterministic bounded prime count |
| `data_processing` | numeric `values`, or `size` and `seed` | count, mean, min, max, sum |

No file uploads, arbitrary code, scikit-learn, or PyTorch are accepted.

## API and testing

See [API examples](docs/api-examples.md). Run all local tests with `uv run pytest -q`; real
Redis integration tests require `TEST_REDIS_URL`, and are automatically skipped when absent.

## Screenshots

The following images are captured from the running Compose stack:

![Overview](docs/images/overview.png)

![Task Monitor](docs/images/task-monitor.png)

![Workers](docs/images/workers.png)

![FastAPI docs](docs/images/api-docs.png)

<details>
<summary>Submit Task</summary>

![Submit Task](docs/images/submit-task.png)
</details>

## Structure

```text
src/mec_scheduler/
  api/          FastAPI routes and dependency wiring
  core/         settings, logging, public exceptions
  domain/       Pydantic records and central lifecycle transitions
  queue/        Redis keys and transactional repository
  scheduling/   FIFO, SJF, Priority policy strategies
  tasks/        safe registry and built-in handlers
  worker/       heartbeat, child-process executor, polling runner
  dashboard/    Streamlit API client and pages
tests/          unit and real-Redis integration suites
scripts/        public HTTP smoke test
```

## Limits and roadmap

Phase 1 has no authentication, multi-tenancy, file uploads, cross-region deployment, production
HA Redis, Kubernetes, metrics stack, dynamic scheduling, or forced termination of running work.
Running cancellation is cooperative. [The roadmap](docs/roadmap.md) defines Phase 2's controlled
`ml_training` extension with scikit-learn through the existing TaskHandler/TaskRegistry interfaces.
