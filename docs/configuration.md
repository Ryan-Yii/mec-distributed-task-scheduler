# Configuration

Each process reads environment variables through the validated `Settings` model. Defaults support
local development. Copy `.env.example` when running outside Compose; do not commit credentials.

## Settings

| Environment variable | Default | Constraint and use |
| --- | --- | --- |
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection used by API, workers, recovery, and local tools |
| `API_BASE_URL` | `http://localhost:8000` | Dashboard API target |
| `SCHEDULING_POLICY` | `fifo` | Initial policy when Redis has no stored policy; supported values are `fifo`, `shortest_job_first`, and `priority` |
| `WORKER_HEARTBEAT_INTERVAL_SECONDS` | `2` | 0.1 to 60 seconds between worker loop/heartbeat updates |
| `WORKER_OFFLINE_AFTER_SECONDS` | `10` | 1 to 300 seconds used to derive displayed worker online state |
| `DEFAULT_TASK_TIMEOUT_SECONDS` | `60` | 1 to 120 seconds when submission omits a timeout |
| `DEFAULT_MAX_RETRIES` | `2` | 0 to 5 additional executions after the first |
| `TASK_LEASE_SECONDS` | `30` | Greater than 0 and at most 3600 seconds; Redis-time ownership window |
| `TASK_LEASE_RENEW_INTERVAL_SECONDS` | `10` | Greater than 0, below the lease duration, and at most 1800 seconds |
| `RECOVERY_SCAN_INTERVAL_SECONDS` | `2` | Greater than 0 and at most 300 seconds between recovery scans |
| `RECOVERY_BATCH_SIZE` | `100` | 1 to 10,000 expired lease candidates per scan |
| `IDEMPOTENCY_RETENTION_SECONDS` | `86400` | 1 to 2,592,000 seconds retained after an idempotent task reaches a terminal state |
| `LOG_LEVEL` | `INFO` | Application logging level |

`TASK_LEASE_RENEW_INTERVAL_SECONDS` must be strictly less than `TASK_LEASE_SECONDS`; invalid
settings stop process startup rather than silently selecting another value.

## Docker Compose

Compose supplies service-local values in `docker-compose.yml`. Changing `.env.example` alone does
not alter an already declared Compose environment block. Keep the worker and recovery lease
duration aligned, then recreate affected services:

~~~bash
docker compose up --build --scale worker=3
~~~

The services use these settings:

| Service | Relevant settings |
| --- | --- |
| `api` | Redis connection, default submission timeout/retries, idempotency retention |
| `worker` | Redis connection, heartbeat interval, lease duration, renewal interval |
| `recovery` | Redis connection, lease duration, recovery interval and batch size |
| `dashboard` | API base URL |

The recovery process must point at the same Redis database and scheduler namespace as the API and
workers. The default CLI uses namespace `mec`; test and experiment tools may supply isolated
prefixes directly to `TaskRepository`.

## Lease Selection

The default 30-second lease with 10-second renewal is intended for local demonstration, not a
universal production recommendation. A shorter lease detects worker loss sooner but provides less
tolerance for Redis interruptions and process scheduling delays. A longer lease delays recovery.
Set values from operational requirements and validate failure behavior under the intended
environment; this repository reports no performance conclusion for a particular setting.

Workers use Redis server time for persisted lease decisions. Their local monotonic clocks are used
only to stop local handler execution after they can no longer confirm ownership.

## Idempotency Keys

Task submission accepts an optional `idempotency_key` of 1 to 128 characters matching
`[A-Za-z0-9._:-]+`. The key is scoped to the scheduler Redis namespace and stored only as a
SHA-256-derived Redis key. The index contains a request fingerprint and task ID, not the raw key or
payload.

While its task is `QUEUED` or `RUNNING`, an idempotency index deliberately has no TTL: this
prevents a short retention setting from creating a duplicate active task. When the task reaches a
terminal state, the index receives `IDEMPOTENCY_RETENTION_SECONDS` once; matching retries do not
refresh it. Within that active-lifetime-plus-retention window:

- the same key and normalized request return the existing task;
- the same key with different logical fields returns `409 Conflict`;
- omitting the key always retains the existing create-a-new-task behavior.

After terminal retention expiry, the same key can create a new task. Redis persistence loss can
remove the index earlier. Submission idempotency does not deduplicate handler side effects during
lease recovery.

## Secrets and Experiment Records

Do not put credentials, tokens, or complete environment maps into worker tags, event metadata, or
run-manifest configuration. Those schemas reject common sensitive names and credential-bearing
URLs, but configuration files and runtime environment management remain the operator's
responsibility.

See [failure recovery](failure-recovery.md) for operational guarantees and limits.
