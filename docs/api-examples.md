# API Examples

The interactive OpenAPI UI is at `http://localhost:8000/docs`.

```bash
curl http://localhost:8000/health
curl http://localhost:8000/ready

curl -X POST http://localhost:8000/api/v1/tasks \
  -H 'content-type: application/json' \
  -d '{"task_type":"sleep","payload":{"seconds":1},"priority":5}'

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
