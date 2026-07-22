# Local Benchmark Example

This directory contains a real, small benchmark run from an isolated local Docker Redis container. It uses the existing `sleep` handler with 12 deterministic tasks, seed `20260722`, three workers, and the FIFO, Shortest Job First, and Priority policies.

| File | Purpose |
| --- | --- |
| `config.json` | Recorded run configuration, revision, and interpretation boundary |
| `environment.json` | Sanitized local environment details without a user name, host name, path, IP address, or credentials |
| `workload.json` | Shared task IDs, durations, estimates, and priorities |
| `task_records.json` | Raw lifecycle records for every policy |
| `summary.json` | Per-policy measurements derived from those records |

Rebuild and validate every summary without contacting Redis:

~~~bash
uv run python scripts/validate_benchmark_output.py docs/examples/benchmark
~~~

All policies receive the same workload. The validator checks task IDs and fields, timestamp order, terminal status, finite metrics, and reconstruction of each reported metric from raw task records.

These measurements describe one local environment and demonstrate the benchmarking workflow only. They are not portable system-performance claims and do not establish universal policy superiority.
