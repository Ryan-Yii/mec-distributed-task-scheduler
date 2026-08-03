# Failure Recovery

The scheduler uses execution leases and fencing tokens to recover tasks after worker loss. This
is at-least-once-style recovery. It is not end-to-end exactly-once execution and does not make the
system production grade.

## Execution Ownership

Each successful claim atomically changes a queued task to `RUNNING`, increments `attempt`, assigns
the worker, creates a fresh UUID `execution_token`, records Redis-server timestamps, and adds the
task to the lease sorted set. Redis is the ownership source of truth.

While a handler child process runs, its worker renews the lease. Renewal and every write made on
behalf of that execution verify all of the following against the current Redis record:

- status is `RUNNING`;
- worker ID matches;
- execution token matches;
- the current lease has not expired.

A mismatch raises a stale-execution error and leaves the current record unchanged. The public API
and exported task JSONL never expose the execution token.

## Recovery Process

Run one or more independent recovery processes rather than enabling every worker to scan tasks:

~~~bash
uv run python -m mec_scheduler.recovery.main
~~~

Docker Compose starts one `recovery` service by default. Each scan reads at most
`RECOVERY_BATCH_SIZE` expired members from the lease sorted set. `WATCH/MULTI` serializes each
recovery with claims, renewals, completions, retries, and cancellation updates. Multiple recovery
processes may run for availability, but only one can change a given expired execution.

The scanner removes an orphaned, terminal, or malformed task entry encountered through the lease
index and logs the repair, then continues with the rest of its bounded batch. For an unexpired
task whose index score disagrees with its persisted deadline, it repairs the score. A `RUNNING`
task missing from the lease index is not automatically recovered: absence is insufficient expiry
evidence and requires explicit operator diagnosis.

For an expired leased task, recovery atomically chooses one outcome:

| Condition | Outcome |
| --- | --- |
| Cancellation was requested | `CANCELLED` |
| `attempt < max_retries + 1` | increment `retry_count`, clear ownership, and return to `QUEUED` |
| No execution remains | `FAILED` with error code `lease_expired` |

Recovery does not increment `attempt`; the next successful claim does. `max_retries` retains its
existing meaning as the number of additional executions after the first.

## Worker Loss Sequence

1. Worker A claims attempt 1 and receives token A.
2. Worker A stops renewing, while its handler may or may not have produced an external effect.
3. The lease expires according to Redis server time.
4. Recovery requeues the task if another attempt is available.
5. Worker B claims attempt 2 and receives token B.
6. A late renewal, success, failure, retry, or cancellation acknowledgement from A is rejected.

Fencing prevents A from overwriting Scheduler state owned by B. It cannot undo an external write,
message, payment, or other effect that A's handler completed before stopping. Any handler that
performs external effects must use its own domain idempotency key or transaction design.

## Renewal Failure

A transient Redis error is logged and renewal is retried. The worker measures elapsed local time
only to stop its own child process conservatively: if it cannot confirm any renewal for a full
lease duration, it treats the lease as lost, terminates local execution, and does not write a
terminal task state. Redis `TIME`, not a worker clock, determines claim, renewal, and recovery
ordering across processes.

Choose a lease duration greater than expected transient Redis interruptions and a renewal interval
comfortably below the lease duration. Configuration validation requires
`0 < TASK_LEASE_RENEW_INTERVAL_SECONDS < TASK_LEASE_SECONDS`.

## Cancellation and Timeout Races

A queued cancellation removes queue membership and commits `CANCELLED` atomically. A running
cancellation sets `cancel_requested`; the handler remains responsible for observing its
cancellation signal. If recovery wins after the lease expires, it records `CANCELLED`. If the
current worker wins first, its acknowledgement is accepted only with the current token.

Timeout retry, normal completion, and recovery watch the same task and lease records. The first
valid transaction wins. A losing or delayed worker is fenced and must not convert rejection into
another task failure.

## Events

Core Redis state commits before best-effort instrumentation. Expiry records `lease_expired`, then
one of `task_retried`, `task_failed`, or `task_cancelled`; a retry is followed by `task_queued`.
Event delivery failure is logged and cannot roll back or disguise successful recovery. Events are
experiment records, not a distributed tracing product or a transactional outbox.

## Legacy Records

A pre-lease non-running task loads with compatible defaults. A legacy `RUNNING` task without an
execution token is classified as `legacy-unleased`. Recovery removes any invalid lease-index
reference but does not guess an expiry or automatically rerun the task. An operator must inspect
its handler side effects and explicitly migrate or cancel it. Diagnose candidates by listing
`RUNNING` task records with no `execution_token` or `lease_expires_at`; no background process
rewrites these records or repeatedly emits warnings for them.

## Idempotent Submission Is Separate

Optional submission idempotency prevents duplicate task creation for the same key and normalized
logical request during its configured retention window. It does not make handler execution
exactly once. Lease recovery can still execute the one stored task more than once.

See [configuration](configuration.md) for settings and
[the detailed design](design/task-lease-and-recovery.md) for Redis keys and transaction semantics.

## Remaining Limits

- Redis persistence loss can remove tasks, leases, queue membership, events, and idempotency
  indexes.
- There is no transactional outbox connecting task state to events.
- There is no external-side-effect fencing protocol supplied by the scheduler.
- Legacy unleased running tasks require operator judgment.
- Authentication, multi-tenancy, HA Redis, and production orchestration remain out of scope.
