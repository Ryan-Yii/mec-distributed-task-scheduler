# Policy Benchmarking

## Purpose

scripts/benchmark_policies.py is a small, reproducible systems benchmark for the scheduler existing FIFO, Shortest Job First (SJF), and Priority policies. It is designed to validate the measurement workflow, not to make a general policy-performance claim.

## Fair Comparison

One invocation generates a bounded deterministic sleep workload from one seed. Every policy receives the same task IDs, actual sleep durations, estimated durations, priorities, and stable creation timestamps. The policies execute in separate temporary Redis key namespaces, so their records and queues cannot mix.

The workload uses only the existing registered sleep handler. There is no warm-up workload because task-creation and worker-start timing are intentionally included in the same controlled Phase 1 path for each policy. Run a separate invocation before collecting data if you want a host-level cache or Docker warm-up.

## Run

Start an isolated Redis instance, for example the repository Compose stack, then run:

~~~bash
uv run python scripts/benchmark_policies.py \
  --redis-url redis://localhost:6379/15 \
  --task-count 24 --worker-count 3 --seed 20260722 \
  --min-seconds 0.1 --max-seconds 0.3 \
  --output-dir benchmark-results/local
~~~

Database 15 is only a default. The script never issues FLUSHDB, FLUSHALL, docker compose down -v, or any broad cleanup. It creates a unique benchmark namespace and deletes only keys within that namespace after it has exported the records.

## Outputs

| File | Contents |
| --- | --- |
| config.json | Seed, task/worker counts, sanitized Redis connection settings, revision, and interpretation boundary |
| workload.json | The shared fixed workload |
| summary.json | Per-policy metrics from persisted task records |
| task_records.json | Raw serialized lifecycle records per policy |
| environment.json | Python, platform, Redis version, timestamps, and Git revision when available |

Reported metrics are derived from real task timestamps:

- Throughput = terminal task count divided by measured elapsed wall time.
- Queue wait = started_at minus queued_at; mean, P50, and P95 use only records with both timestamps.
- Turnaround = finished_at minus queued_at; mean and P95 use only records with both timestamps.
- Completion outcomes, retry count, timeout count, and per-worker task counts come from persisted records.

The percentile implementation uses linear interpolation over sorted values. The script fails if a policy leaves a submitted task non-terminal or reports any non-successful task. To independently rebuild each summary from its raw records, run:

~~~bash
uv run python scripts/validate_benchmark_output.py benchmark-results/local
~~~

The validator checks the shared workload IDs and task fields across all policies, lifecycle timestamp ordering, terminal status, finite metrics, and every summary field derived from raw records.

## Interpretation Limits

Results depend on the local host, Redis process, worker count, Python process start overhead, selected workload, and one run timing. They do not measure network-aware MEC placement, resource contention, external side effects, fault recovery, or ML workload execution. A benchmark output is therefore evidence that the workflow ran under its recorded environment, not evidence of universal policy superiority.
