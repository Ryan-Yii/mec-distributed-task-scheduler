# Experiment Data Schema

The extension instrumentation records mechanics and provenance for reproducible experiments. It
does not produce a distributed tracing system or a policy-performance conclusion.

## Workload Trace JSONL

Each line is validated by `WorkloadTraceEntry` before submission:

| Field | Type and constraint |
| --- | --- |
| `request_id` | unique non-empty string, at most 128 characters |
| `arrival_offset_ms` | integer from 0 to 86,400,000 |
| `estimated_size` | integer from 0 to 10,000,000 |
| `priority` | integer from 0 to 100, default 0 |
| `timeout_ms` | integer from 1,000 to 120,000, default 60,000 |
| `task_type` | registered task name, default `sleep` |
| `payload` | JSON object; the TaskRegistry validates its task-specific shape |

Replay sorts by `(arrival_offset_ms, request_id)`. `speed_multiplier` changes the injected arrival
clock; tests use an injected sleeper and do not wait in real time. `scripts/replay_workload.py`
submits only task types already present in the explicit built-in registry.

## Run Manifest JSON

Every successful replay writes a JSON manifest containing `run_id`, `started_at`, `git_commit`,
`policy`, `worker_count`, `random_seed`, `trace_name`, `trace_digest`, `configuration`, and
`software_version`. Git and package metadata are recorded as `null` when unavailable; the tool
does not fabricate a version. Configuration must be JSON serializable and includes the replay
speed multiplier.

## Task and Event JSONL

The repository exports task records sorted by `task_id` and events in sink append order. Events
contain only references and bounded metadata, not an unconditional copy of task payloads. Metadata
rejects non-JSON values, sensitive key names, and values over 4096 JSON bytes. Core task state is
committed before event delivery; a delivery failure is logged explicitly and does not roll back
or corrupt that state.

## Validation

Run:

~~~bash
uv run python scripts/validate_experiment_data.py \
  --tasks results/tasks.jsonl \
  --events results/events.jsonl \
  --run-id RUN_ID
~~~

The validator checks uniqueness, lifecycle timestamp order, terminal-event counts, references,
non-negative duration, allowed event transitions, and run-ID consistency. It returns a nonzero
exit code on any failure. It validates recorded mechanics only; it does not compare FIFO, SJF, or
Priority performance.
