# Changelog

All notable changes to this project are documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
repository uses version labels for documented compatibility intent rather than creating a
release from this file.

## [Unreleased]

## [0.3.0] - 2026-08-03

### Added

- Structured task-handler and scheduling-policy registries with compatibility for the existing
  safe demo handlers and FIFO/SJF/Priority configuration.
- Bounded worker capability metadata, Redis-backed lifecycle events, JSONL exports,
  deterministic workload replay, run manifests, and experiment-data validation.
- Redis-time execution leases, UUID fencing tokens, bounded independent recovery scans, and
  at-least-once-style recovery of expired task executions.
- Optional idempotent task submission with canonical request fingerprints, hashed keys, bounded
  retention, and explicit conflict handling.

### Changed

- Worker completion, failure, retry, cancellation acknowledgement, and lease renewal now verify
  current Redis ownership before changing task state.
- Docker Compose now runs one independent recovery service alongside API, workers, Redis, and the
  dashboard.
- Active idempotency indexes now remain reserved until their task is terminal, then receive their
  configured retention TTL; malformed indexes and missing referenced tasks are repaired safely.
- Lease recovery now isolates malformed lease-indexed tasks and preflights operational Redis key
  types before multi-key state transitions.
- Repositioned the repository documentation as a reusable research-systems scheduling
  foundation and clarified downstream LLM research boundaries.

## [0.1.0]

### Added

- FastAPI task submission, lookup, cancellation, scheduler-policy, worker, health, and stats
  endpoints.
- Redis-backed task records, queue membership, worker records, and configured policy state.
- FIFO, Shortest Job First, and Priority task ordering with stable tie-breaks.
- Atomic queue claiming, registered safe demo tasks, isolated execution timeouts, retries,
  cooperative cancellation, and worker heartbeats.
- Streamlit dashboard, Docker Compose deployment, unit tests, Redis integration tests, and an
  HTTP smoke-test script.

### Security

- Task types are explicitly registered and payloads are validated; the API does not execute
  arbitrary submitted code.

[Unreleased]: https://github.com/Ryan-Yii/mec-distributed-task-scheduler/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/Ryan-Yii/mec-distributed-task-scheduler/compare/v0.1.0...v0.3.0
[0.1.0]: https://github.com/Ryan-Yii/mec-distributed-task-scheduler/tree/v0.1.0
