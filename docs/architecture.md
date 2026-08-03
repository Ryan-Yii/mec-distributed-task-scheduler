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
  API --> Streamlit
~~~

Streamlit makes HTTP calls only. FastAPI validates Pydantic requests and delegates persistence to TaskRepository. A worker uses claim_next to atomically select an eligible queue record, executes only a registered handler in a child process, then persists the terminal or retry lifecycle result.

## Task Lifecycle

~~~mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> QUEUED: submit
  PENDING --> CANCELLED: cancel
  QUEUED --> RUNNING: atomic claim
  QUEUED --> CANCELLED: cancel
  RUNNING --> QUEUED: retryable failure or timeout
  RUNNING --> SUCCESS: handler succeeds
  RUNNING --> FAILED: retries exhausted
  RUNNING --> CANCELLED: cancellation observed
  SUCCESS --> [*]
  FAILED --> [*]
  CANCELLED --> [*]
~~~

These arrows match domain/state_machine.py. Retrying increments retry_count, stores an ErrorRecord, clears the result, and returns the record to the queue. A cancellation request while a task is running sets a flag; a worker observes it while bridging cooperative cancellation to the child handler.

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

The benchmark uses the same key schema under unique benchmark:... prefixes rather than the normal mec prefix.

## Atomic Claim and Policy Ordering

TaskRepository.claim_next watches the queue and queued task records, loads candidates, applies the current configured policy, and then transactionally removes the selected ID from the queue and writes a RUNNING record. A conflicting claim or cancellation invalidates the watched transaction and is retried.

| Policy | Primary order | Stable tie-break |
| --- | --- | --- |
| FIFO | Earlier creation | Task ID |
| SJF | Lower estimated duration | Earlier creation, task ID |
| Priority | Higher priority | Earlier creation, task ID |

This protects against two workers successfully claiming the same queued record. It is not end-to-end exactly-once processing.

## Failure Modes and Boundaries

- A worker can crash after a successful claim and before a terminal write; the record can remain RUNNING. Phase 1 has no lease or automatic recovery.
- A timeout terminates the scheduler child process. It cannot roll back external effects a handler may already have produced.
- Running cancellation is cooperative; only handlers that reach a cancellation check can stop early.
- Heartbeat expiry changes the displayed online/offline state but does not reclaim work.
- Redis is the sole Phase 1 store. Redis data loss removes task, queue, policy, and worker state.
- The system provides no authentication, multi-tenancy, HA Redis, Kubernetes orchestration, or production security controls.

These explicit boundaries keep the implementation suitable as a reusable research-systems
foundation while avoiding production-system claims. Downstream repositories own domain-specific
workloads, runtimes, and performance conclusions.

## Instrumentation Ordering

The repository commits task or worker state first, then emits an event. Event delivery failures
are logged with the affected reference and never roll back or rewrite the committed core state.
The Redis sink preserves append order and can export JSONL; this event mechanism is intentionally
not a distributed tracing product and does not copy complete task input by default.
Append position, not timestamp uniqueness, defines order when multiple events share a timestamp.

Event records currently have no automatic TTL or compaction. Operators of long-running or shared
Redis instances must export and delete isolated experiment namespaces according to their own
retention policy. The scheduler does not silently discard events.
