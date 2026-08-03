# Architecture

## Components

~~~mermaid
flowchart TD
  User --> API
  API --> Repository
  Repository --> Redis
  WorkerRunner --> Repository
  WorkerRunner --> ChildProcess
  ChildProcess --> WorkerRunner
  RecoveryService --> Repository
  API --> Streamlit
~~~

Streamlit makes HTTP calls only. FastAPI validates Pydantic requests and delegates persistence to
`TaskRepository`. A worker uses `claim_next` to atomically select an eligible queue record, binds
an execution token and lease, executes only a registered handler in a child process, renews the
lease, and then persists a fenced terminal or retry lifecycle result. The independent recovery
service performs bounded expired-lease scans; workers do not run recovery scans.

## Task Lifecycle

~~~mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> QUEUED: submit
  PENDING --> CANCELLED: cancel
  QUEUED --> RUNNING: atomic claim
  QUEUED --> CANCELLED: cancel
  RUNNING --> QUEUED: retryable failure or timeout
  RUNNING --> QUEUED: expired lease, retries remain
  RUNNING --> SUCCESS: handler succeeds
  RUNNING --> FAILED: retries exhausted or expired final lease
  RUNNING --> CANCELLED: cancellation observed
  SUCCESS --> [*]
  FAILED --> [*]
  CANCELLED --> [*]
~~~

These arrows match `domain/state_machine.py`. Retrying increments `retry_count`, stores an
`ErrorRecord`, clears the active execution token and ownership, and returns the record to the
queue. A cancellation request while a task is running sets a flag; a worker observes it while
bridging cooperative cancellation to the child handler. If its lease expires first, recovery
commits `CANCELLED` instead of requeueing it.

## Redis Keys

| Key | Type | Purpose |
| --- | --- | --- |
| mec:task:{id} | String JSON | Full task lifecycle record |
| mec:tasks | Set | All task IDs |
| mec:queue | Sorted set | Queued IDs; the live policy ranks loaded records at claim time |
| mec:worker:{id} | String JSON | Worker registration, heartbeat, current work |
| mec:workers | Set | All worker IDs |
| mec:settings:policy | String | fifo, shortest_job_first, or priority |
| mec:events | List | Append order of event IDs for development/experiment export |
| mec:event:{id} | String JSON | One bounded task or worker event |
| mec:leases | Sorted set | Leased task IDs scored by Redis-server expiry time |
| mec:idempotency:{sha256(key)} | Expiring string JSON | Request fingerprint and task ID for a bounded idempotency window |

The benchmark uses the same key schema under unique benchmark:... prefixes rather than the normal mec prefix.

## Atomic Claim and Policy Ordering

`TaskRepository.claim_next` watches the queue and queued task records, loads candidates, applies
the current configured policy, and then transactionally removes the selected ID from the queue,
writes a `RUNNING` record with a fresh UUID execution token and Redis-time lease, and updates the
lease sorted set. A conflicting claim or cancellation invalidates the watched transaction and is
retried. Policy code still performs selection only and never writes Redis.

| Policy | Primary order | Stable tie-break |
| --- | --- | --- |
| FIFO | Earlier creation | Task ID |
| SJF | Lower estimated duration | Earlier creation, task ID |
| Priority | Higher priority | Earlier creation, task ID |

Every renewal, terminal write, timeout retry, and running cancellation acknowledgement checks the
current worker, execution token, state, and Redis-time lease. This protects against two workers
successfully claiming the same queued record and fences an old worker after recovery. It is not
end-to-end exactly-once processing.

## Recovery and Idempotent Submission

The recovery process uses Redis `TIME`, reads at most `RECOVERY_BATCH_SIZE` expired members from
the lease sorted set, and uses `WATCH/MULTI` for each candidate. A still-expired `RUNNING` task is
requeued when another attempt is permitted, made `FAILED` with error code `lease_expired` when
attempts are exhausted, or made `CANCELLED` when cancellation was already requested. Concurrent
reapers serialize on the task, queue, and lease keys, so only one recovery changes state.

`max_retries` remains the number of additional executions after the first. `attempt` begins at
zero and increments on each successful claim; recovery itself does not increment it. Thus a task
can be claimed at most `max_retries + 1` times.

An optional API `idempotency_key` is hashed into the scheduler namespace. The first submission
atomically creates the task, queue entry, and fingerprint index. That index stays reserved while
the task is active, then receives its configured TTL atomically with a terminal transition. A
request with the same key and normalized logical fields returns the existing task; different
fields produce an explicit conflict. Omitting the key preserves create-a-new-task behavior.

## Failure Modes and Boundaries

- A worker crash can cause the handler to execute again after lease recovery. Recovery is
  at-least-once style, not exactly-once.
- Fencing protects scheduler state in Redis, but cannot undo handler side effects that occurred
  before a stale execution stopped. Handlers with external effects must be idempotent.
- A legacy `RUNNING` record without an execution token and lease is `legacy-unleased` and is not
  automatically recovered; an operator must handle it explicitly.
- Recovery removes an orphaned or malformed lease-indexed task entry and continues with the
  remainder of the bounded batch. It repairs an index score that disagrees with the persisted
  unexpired lease deadline; a `RUNNING` task missing from the lease index remains deliberately
  untouched rather than being guessed as expired.
- A timeout terminates the scheduler child process. It cannot roll back external effects a handler may already have produced.
- Running cancellation is cooperative; only handlers that reach a cancellation check can stop early.
- Heartbeat expiry changes the displayed online/offline state but does not reclaim work.
- Redis is the sole store. Redis data loss removes task, queue, policy, worker, lease,
  idempotency-index, and event state.
- The system provides no authentication, multi-tenancy, HA Redis, Kubernetes orchestration, or production security controls.

These explicit boundaries keep the implementation suitable as a reusable research-systems
foundation while avoiding production-system claims. Downstream repositories own domain-specific
workloads, runtimes, and performance conclusions.

Operational behavior and settings are detailed in [failure recovery](failure-recovery.md) and
[configuration](configuration.md).

## Instrumentation Ordering

The repository commits task or worker state first, then emits an event. Event delivery failures
are logged with the affected reference and never roll back or rewrite the committed core state.
The Redis sink preserves append order and can export JSONL; this event mechanism is intentionally
not a distributed tracing product and does not copy complete task input by default.
Append position, not timestamp uniqueness, defines order when multiple events share a timestamp.

Event records currently have no automatic TTL or compaction. Operators of long-running or shared
Redis instances must export and delete isolated experiment namespaces according to their own
retention policy. The scheduler does not silently discard events.
