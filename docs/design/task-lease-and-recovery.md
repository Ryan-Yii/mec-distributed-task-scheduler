# Task Lease, Recovery, and Idempotent Submission Design

## Scope and Guarantees

This design adds bounded recovery for workers that stop after claiming work and optional
idempotent submission. It provides at-least-once-style execution recovery. It does not provide
end-to-end exactly-once execution: a fenced worker cannot overwrite scheduler state, but an
external side effect already performed by its handler cannot be undone. Handlers remain
responsible for idempotent external effects. Redis persistence loss can still lose scheduler
state.

## State and Attempt Semantics

The existing task states remain `PENDING`, `QUEUED`, `RUNNING`, `SUCCESS`, `FAILED`, and
`CANCELLED`. A legal claim changes `QUEUED` to `RUNNING`; an expired `RUNNING` attempt changes to
`QUEUED`, `FAILED`, or `CANCELLED`. Terminal states remain immutable.

`max_retries` keeps its current compatibility meaning: the number of additional executions after
the first. `attempt` is one-based execution identity:

- a never-claimed task has `attempt = 0`;
- each successful claim increments `attempt` exactly once;
- recovery does not increment `attempt`;
- a recovered retry increments `retry_count` when it is requeued, and the next claim increments
  `attempt`;
- at most `max_retries + 1` attempts may be claimed.

Every claim creates a new unpredictable UUID `execution_token`. A token is valid only for the
task, worker, and attempt stored in Redis. Renewal, completion, execution failure, timeout retry,
and running-task cancellation acknowledgement verify the current token. A mismatch raises a
fencing error and does not change scheduler state.

## Lease Record

The persisted task record gains backward-compatible optional/default fields:

| Field | Meaning |
| --- | --- |
| `attempt` | One-based number of the current/latest claimed execution; default `0` |
| `execution_token` | Current fencing UUID while leased; absent from public API responses |
| `claimed_at` | Redis-server UTC time of the current claim |
| `lease_expires_at` | Redis-server UTC deadline |
| `last_renewed_at` | Redis-server UTC time of the latest successful renewal |

`worker_id` remains the owner reference. Redis is the source of truth. Claim, renewal, completion,
and recovery obtain time from Redis `TIME`; worker monotonic time is used only to stop local work
conservatively after renewal failures and never orders work across machines.

## Redis Keys

Existing task, queue, worker, policy, and event keys remain unchanged. Additive keys are:

| Key | Type | Purpose |
| --- | --- | --- |
| `{prefix}:leases` | Sorted set | task ID scored by lease-expiry Unix seconds |
| `{prefix}:idempotency:{sha256(key)}` | Expiring string JSON | request fingerprint and task ID |

The raw idempotency key and request payload are not stored in the idempotency index. The
namespace prefix scopes the key. An index is intentionally persistent while its task is `QUEUED`
or `RUNNING`, so a short configured retention cannot duplicate active work. The configured
retention TTL begins atomically only when the task becomes `SUCCESS`, `FAILED`, or `CANCELLED`;
repeated matching requests do not refresh it. Task records keep their existing retention behavior.

## Atomic Claim

Claim keeps policy selection outside Redis writes, then uses `WATCH/MULTI` on the queue and
candidate task records:

1. read eligible queued records and validate policy output is the same unmodified candidate set;
2. select one candidate;
3. verify the task is still `QUEUED` and remains a queue member;
4. read Redis server time and create a fresh UUID token;
5. in one transaction remove the queue member, write `RUNNING`, worker ownership, incremented
   attempt, token, claim/renewal timestamps, and lease deadline, and add the lease ZSET member;
6. emit `task_claimed` only after the transaction succeeds.

`WATCH` retries resolve worker races. A process-local lock is never used as a substitute for Redis
atomicity.

## Renewal and Worker Behavior

Configuration uses:

- `TASK_LEASE_SECONDS` with `> 0`;
- `TASK_LEASE_RENEW_INTERVAL_SECONDS` with
  `0 < interval < TASK_LEASE_SECONDS`;
- `RECOVERY_SCAN_INTERVAL_SECONDS` with `> 0`;
- `RECOVERY_BATCH_SIZE` as a finite positive scan bound.

The worker parent execution loop renews while the isolated handler process runs. Renewal watches
the task, verifies `RUNNING`, worker ID, token, and an unexpired current lease, then atomically
updates the task timestamps and lease ZSET score using Redis server time. Terminal or cancelled
tasks cannot renew.

Transient Redis failures are logged and retried. If no renewal succeeds for a full local lease
duration, the worker terminates its child process and treats ownership as lost; it does not write a
terminal state. A stale-token response stops work immediately. Normal completion stops renewal
because the parent loop ends before the fenced terminal write.

## Recovery/Reaper

One independent reaper CLI is enabled explicitly; workers do not scan all tasks. Each pass reads
at most `RECOVERY_BATCH_SIZE` members from `{prefix}:leases` whose score is no later than Redis
server time. For each member it uses `WATCH/MULTI` to verify the task is still `RUNNING`, has the
same token represented by the observed record, and remains expired.

The atomic outcome is:

- if `cancel_requested`, write `CANCELLED`, clear the active token/lease, and retain the last
  worker ID as lifecycle history;
- if another attempt is allowed, append `lease_expired`, increment `retry_count`, clear ownership
  and lease fields, write `QUEUED`, add exactly one queue member, and remove the lease member;
- otherwise write `FAILED` with stable error code `lease_expired`, clear the active token/lease,
  retain the last worker ID as lifecycle history, and remove the lease member.

Recovery does not increment `attempt`. Concurrent reapers watch the same task and lease member;
only one transaction succeeds. Repeated scans see a non-running task or no lease member and are
no-ops. Scanning is sorted-set bounded, not an unbounded task-key scan.

Events are emitted only after the core transaction: `lease_expired`, followed by
`task_retried`/`task_queued`, `task_failed`, or `task_cancelled`. Event delivery remains
best-effort and cannot roll back or disguise the core recovery result.

## Fencing and Races

Every write from an executing worker reloads the Redis task under `WATCH` and verifies worker ID,
token, state, and lease deadline. If Worker A pauses, the reaper recovers, and Worker B claims, an
A renewal, success, failure, timeout retry, cancellation acknowledgement, or result write is
rejected. It cannot overwrite B or create a second terminal state. Rejection is explicit and
logged; it is not converted into task failure.

Cancellation, timeout, completion, and recovery serialize on the watched task key. A queued
cancellation removes the queue member atomically. A running cancellation sets only
`cancel_requested`; the current worker's terminal cancellation acknowledgement is fenced. An
expired task with a pending cancellation becomes `CANCELLED` rather than being retried. At the
lease boundary, the first valid transaction wins and every stale transaction retries validation.

## Idempotent Submission

`idempotency_key` is optional. Omitting it preserves the current behavior and creates a new task.
Keys are 1-128 characters from a documented portable character set. The Redis key uses SHA-256 of
the supplied key under the scheduler namespace.

The request fingerprint is SHA-256 of canonical JSON containing only logical task inputs after
defaults and handler payload validation: task type, normalized payload, priority, estimated
duration, timeout, and `max_retries`. It excludes generated IDs, timestamps, state, worker data,
run IDs, scheduling policy, and the idempotency key itself. JSON object keys are sorted; list
order remains meaningful. Non-finite JSON values are rejected. SHA-256 collision resistance is
the explicit practical identity assumption.

Submission watches the hashed idempotency key and task/queue registry keys. If absent, one
transaction creates the task, queues it, and stores the fingerprint/task-ID index without a TTL
while active. Concurrent equal submissions yield one task. The same key and fingerprint returns
the referenced current task without emitting a second submission event. The same key with a
different fingerprint raises an explicit HTTP `409 Conflict`. The index stores no plaintext
payload or raw idempotency key. If an index is malformed or references a missing task, submission
atomically removes the unusable index and its stale queue/registry reference, then retries; it
never returns a nonexistent task.

## Compatibility and Migration

Non-running legacy task JSON loads with defaults and follows normal behavior. A legacy `RUNNING`
record with no token or lease is classified as `legacy-unleased`: the automatic reaper does not
guess an expiry and never recovers it. An administrator must cancel or migrate it explicitly.
Legacy workers may finish only legacy-unleased records they already own; newly claimed work always
requires a token. Public task responses expose attempt and lease timestamps but never the
execution token.

Existing API calls without `idempotency_key`, Redis keys, FIFO/SJF/Priority behavior, worker JSON,
and task retry configuration remain compatible.

## Failure Boundaries

- Recovery is at-least-once style, not exactly-once.
- Fencing protects Redis scheduler state, not external side effects.
- A handler may execute more than once after lease expiry and must make external effects
  idempotent.
- Redis persistence loss can remove tasks, leases, and idempotency indexes.
- Idempotency lasts for a task's active lifetime plus the configured terminal retention TTL.
- Redis loss or intentional index expiry allows a later request with the same key to create new
  work.
- Legacy unleased running tasks require explicit administrative handling.
