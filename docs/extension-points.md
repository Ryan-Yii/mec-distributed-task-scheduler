# Planned Extension Points

This document describes compatibility boundaries for future extension work. The stable public
extension interfaces below are **not implemented by v0.1.0**. Existing internal task and policy
classes support the current safe demo workload and three policies; they should not be treated as
the promised external plugin API.

## TaskHandler

**Responsibility:** execute one whitelisted, structured task type after scheduler validation.

**Input and output:** a future handler should receive a structured task record, a typed payload,
and a cancellation signal; it should return a structured, JSON-serializable execution result or
raise a mapped execution error.

**Boundary:** the handler owns domain work and cooperative cancellation points. It must not
receive API-submitted Python source, execute arbitrary user code, directly mutate Redis task
state, choose another task, or decide retry policy.

## SchedulingPolicy

**Responsibility:** select or order eligible queued task records deterministically.

**Input and output:** a future policy should consume structured queued records and return a
selection or ordering based only on documented inputs and stable tie-break rules.

**Boundary:** it must not write Redis state, claim a task, start execution, update workers, or
embed GPU/model-specific runtime logic. The core scheduler retains atomic claim and lifecycle
transitions.

## WorkerCapability

**Responsibility:** describe safe, serializable worker capacity and eligibility metadata.

**Input and output:** future registration and heartbeat messages may carry bounded fields such
as worker type, capacity, active task count, queue depth, and tags; the core should expose a
validated worker view.

**Boundary:** capabilities do not run a model, query a device directly, reveal environment
secrets, or turn the foundation into a GPU-runtime abstraction. Downstream systems own
domain-specific hardware collection.

## EventSink

**Responsibility:** receive bounded, structured task and worker lifecycle events for development
and experiment records.

**Input and output:** a future sink should accept events with an ID, type, timestamp, task and
worker references when applicable, attempt, policy, run ID, and JSON-safe metadata; it may
export JSONL.

**Boundary:** an event sink is not a distributed tracing product and must not silently corrupt
or replace core task state. It should not copy full task inputs by default or collect sensitive
environment variables.

## WorkloadTrace

**Responsibility:** define and replay a deterministic, validated arrival sequence for an
experiment.

**Input and output:** a future trace loader should accept schema-validated JSONL records with a
unique request ID, non-negative arrival offset, bounded size/priority/timeout fields, and a
safe payload reference; replay should emit submissions and a run manifest.

**Boundary:** trace replay is not a policy comparison by itself. It does not establish
performance superiority, generate real model traffic, or replace downstream workload and metric
definitions.
