# Phase 1 Design: MEC Distributed Task Scheduler

## Goal and scope

Phase 1 is a research and teaching MVP that accepts only safe, predefined demonstration
tasks and distributes them across independent Python workers. It demonstrates scheduler
semantics, task lifecycle, Redis persistence, and observability; it is not a production
high-availability platform. Authentication, arbitrary code execution, file uploads, and
ML training are intentionally out of scope.

## Architecture and data flow

`Streamlit -> FastAPI -> Redis <- scheduler/queue <- workers` is the only data path.
The dashboard calls the API rather than Redis. API routes validate requests and delegate
to `TaskRepository` and `SchedulerService`. A worker registers, refreshes a heartbeat,
atomically claims the next queued task, executes a registry handler in a child process,
and persists the terminal state or retry state.

## Redis structures

* `mec:task:{id}`: JSON task record.
* `mec:tasks`: set of known task IDs.
* `mec:queue`: sorted set of queued IDs. Its score is only an enqueue marker; claiming
  reads candidates and applies the currently selected policy, so policy changes take
  effect without a migration.
* `mec:worker:{id}`: JSON worker record; `mec:workers` is its ID set.
* `mec:settings:policy`: active scheduling policy.

## Scheduling and atomicity

The policy interface returns a stable tuple: FIFO `(created_at, id)`, SJF
`(estimated_duration, created_at, id)`, and Priority `(-priority, created_at, id)`.
Candidates are sorted on every claim, then a Redis `WATCH/MULTI` transaction removes one
candidate from the queue and changes it from `QUEUED` to `RUNNING`. A conflicting worker
retries, preventing duplicate claims while allowing policy changes to affect queued work.

## State machine, failure, and cancellation

The central state machine owns all legal transitions: `PENDING -> QUEUED -> RUNNING ->
SUCCESS`, plus cancellation and failure branches. A retry increments `retry_count`, saves
structured error history, then moves `RUNNING -> QUEUED`. Queued work cancels immediately;
running work receives `cancel_requested`, checked cooperatively by built-in handlers.
Child processes are terminated on timeout, producing a real timeout failure/retry.

## Workers and health

Workers write `idle`/`busy`/`stopped`, current task ID, and UTC heartbeat timestamps.
The API computes online status from the configured heartbeat age, so stale workers become
offline without deleting diagnostic records. Redis connectivity failures surface as a
consistent API error instead of being silently swallowed.

## Error handling and testing

Pydantic validates payloads and public inputs. Domain errors become a uniform
`{error: {code, message, details}}` response. Unit tests use fakeredis for isolated
behavior; integration tests use a separately reachable real Redis URL and are skipped if
unavailable. End-to-end smoke testing targets the compose stack. Tests cover transitions,
policies, validation, claiming, worker liveness, retries, cancellation, timeout behavior,
API behavior, and empty statistics.

## Phase 2 extension points

`TaskHandler` and `TaskRegistry` isolate typed validation and execution per task type.
Phase 2 can register `ml_training` with a Pydantic payload schema and JSON result without
changing queue, state, worker, or API mechanics. It will add controlled scikit-learn data,
model, hyperparameter, metric, and model-metadata handling before exploring dynamic or
learning-based scheduling.
