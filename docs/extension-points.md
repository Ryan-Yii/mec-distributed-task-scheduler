# Extension Points

This document describes the implemented extension contracts and their compatibility boundaries.
The core keeps a whitelist for handlers and built-in policies; registering a downstream handler or
policy is an explicit process-local action, not an API request for arbitrary code. These contracts
do not make this repository a production plugin marketplace.

## TaskHandler

**Responsibility:** execute one whitelisted, structured task type after scheduler validation.

**Input and output:** `TaskHandler.handle` receives a structured `TaskRecord` and cooperative
cancellation signal and returns a bounded, JSON-serializable `HandlerResult`. The built-in demo
handlers retain their legacy direct `execute(payload, cancel_event)` method for compatibility;
the worker execution boundary uses `handle`.

**Boundary:** the handler owns domain work and cooperative cancellation points. It must not
receive API-submitted Python source, execute arbitrary user code, directly mutate Redis task
state, choose another task, or decide retry policy.

## SchedulingPolicy

**Responsibility:** select or order eligible queued task records deterministically.

**Input and output:** `SchedulingPolicy` consumes structured queued records and returns a
selection ordering based only on documented inputs and stable tie-break rules. The registry ships
only FIFO, SJF, and Priority. Registry validation rejects non-queued inputs, duplicate IDs,
invented records, omitted records, and candidate mutation before a selection reaches Redis.

**Boundary:** it must not write Redis state, claim a task, start execution, update workers, or
embed GPU/model-specific runtime logic. The core scheduler retains atomic claim and lifecycle
transitions.

## WorkerCapability

**Responsibility:** describe safe, serializable worker capacity and eligibility metadata.

**Input and output:** `WorkerCapability` carries bounded `worker_type`, `capacity`,
`active_tasks`, `queue_depth`, and scalar `tags` fields. Registration and heartbeat persistence
use these fields, while the existing `last_heartbeat_at` field remains the canonical serialized
timestamp for compatibility with v0.1.0 worker JSON.

**Boundary:** capabilities do not run a model, query a device directly, reveal environment
secrets, or turn the foundation into a GPU-runtime abstraction. Downstream systems own
domain-specific hardware collection.

## EventSink

**Responsibility:** receive bounded, structured task and worker lifecycle events for development
and experiment records.

**Input and output:** `EventSink` accepts `EventRecord` values with an ID, type, timestamp, task
and worker references when applicable, attempt, policy, run ID, and bounded JSON-safe metadata.
The default repository sink is Redis-backed; `MemoryEventSink` supports development tests, and
both support ordered JSONL export through the repository.

**Boundary:** an event sink is not a distributed tracing product and must not silently corrupt
or replace core task state. It should not copy full task inputs by default or collect sensitive
environment variables.

## WorkloadTrace

**Responsibility:** define and replay a deterministic, validated arrival sequence for an
experiment.

**Input and output:** `WorkloadTrace` validates JSONL records with a unique request ID,
non-negative bounded arrival offset, size/priority/timeout fields, and a JSON-safe payload.
`TraceReplay` replays by offset with an optional speed multiplier and injected clock/sleeper, and
writes a `RunManifest` containing revision, policy, trace digest, configuration, and version.
Sleeper or submission failures stop replay immediately and do not write a success manifest.

**Boundary:** trace replay is not a policy comparison by itself. It does not establish
performance superiority, generate real model traffic, or replace downstream workload and metric
definitions.
