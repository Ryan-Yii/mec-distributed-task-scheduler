# Architecture

## Components

```mermaid
flowchart TD
  User["User / Streamlit"] --> API["FastAPI API"]
  API --> Redis["Redis state store"]
  Redis --> Queue["Scheduler / Queue"]
  Queue --> W1["Worker 1"]
  Queue --> W2["Worker 2"]
  Queue --> W3["Worker 3"]
  W1 --> Redis
  W2 --> Redis
  W3 --> Redis
```

Streamlit makes HTTP calls only. FastAPI validates Pydantic requests and delegates persistence
to `TaskRepository`. Workers claim work using a Redis `WATCH/MULTI` transaction, run only a
registered handler in a child process, then store the lifecycle result in Redis.

## Redis keys

| Key | Type | Purpose |
| --- | --- | --- |
| `mec:task:{id}` | String JSON | Full task lifecycle record |
| `mec:tasks` | Set | All task IDs |
| `mec:queue` | Sorted set | Queued IDs; claim sorts records using the live policy |
| `mec:worker:{id}` | String JSON | Worker registration, heartbeat, current work |
| `mec:workers` | Set | All worker IDs |
| `mec:settings:policy` | String | `fifo`, `shortest_job_first`, or `priority` |

## Reliability boundaries

An atomic claim prevents two workers from receiving the same queued record. State transitions
are centralized. Heartbeat age calculates online/offline state. A task process is terminated
on timeout. Cancellation is immediate before execution and cooperative while running; it does
not forcibly interrupt arbitrary work. Redis is the only state store in this MVP.
