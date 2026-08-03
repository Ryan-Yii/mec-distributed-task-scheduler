# API Examples

The interactive OpenAPI UI is at `http://localhost:8000/docs`.

```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready

curl -X POST http://localhost:8000/api/v1/tasks \
  -H 'content-type: application/json' \
  -d '{"task_type":"sleep","payload":{"seconds":1},"priority":5}'

# Optional: retrying this same logical request with the same key returns the same task.
# Reusing the key with different logical fields returns HTTP 409.
curl -X POST http://localhost:8000/api/v1/tasks \
  -H 'content-type: application/json' \
  -d '{"task_type":"sleep","payload":{"seconds":1},"priority":5,"idempotency_key":"request-001"}'

curl 'http://localhost:8000/api/v1/tasks?status=SUCCESS&limit=20'
curl http://localhost:8000/api/v1/workers
curl http://localhost:8000/api/v1/stats

curl -X PUT http://localhost:8000/api/v1/scheduler/policy \
  -H 'content-type: application/json' \
  -d '{"policy":"shortest_job_first"}'
```

Errors have this stable shape:

```json
{"error":{"code":"TASK_NOT_FOUND","message":"Task ... was not found","details":{}}}
```

Task responses expose `attempt`, `claimed_at`, `lease_expires_at`, and `last_renewed_at`. The
execution fencing token is private and is never included in the public response schema.
