from contextlib import asynccontextmanager

import fakeredis
import httpx
import pytest

from mec_scheduler.api.app import create_app
from mec_scheduler.api.dependencies import get_repository, get_settings
from mec_scheduler.core.config import Settings
from mec_scheduler.domain.models import WorkerCapability
from mec_scheduler.queue.repository import TaskRepository


@pytest.fixture
def app():
    application = create_app()
    repository = TaskRepository(fakeredis.FakeRedis(decode_responses=True), prefix="test")
    settings = Settings(redis_url="redis://unused", worker_offline_after_seconds=5)
    application.dependency_overrides[get_repository] = lambda: repository
    application.dependency_overrides[get_settings] = lambda: settings
    return application


@asynccontextmanager
async def client_for(app):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.mark.asyncio
async def test_health_and_ready(app) -> None:
    async with client_for(app) as client:
        assert (await client.get("/health")).json()["status"] == "ok"
        assert (await client.get("/ready")).json()["status"] == "ready"


@pytest.mark.asyncio
async def test_submit_read_list_and_cancel_queued_task(app) -> None:
    async with client_for(app) as client:
        response = await client.post(
            "/api/v1/tasks", json={"task_type": "sleep", "payload": {"seconds": 0.1}}
        )
        assert response.status_code == 201
        task_id = response.json()["id"]
        assert (await client.get(f"/api/v1/tasks/{task_id}")).json()["id"] == task_id
        assert (await client.get("/api/v1/tasks?status=QUEUED")).json()["total"] == 1
        assert (await client.post(f"/api/v1/tasks/{task_id}/cancel")).json()[
            "status"
        ] == "CANCELLED"


@pytest.mark.asyncio
async def test_rejects_unknown_task_and_bad_payload(app) -> None:
    async with client_for(app) as client:
        unknown = await client.post("/api/v1/tasks", json={"task_type": "bad", "payload": {}})
        invalid = await client.post(
            "/api/v1/tasks", json={"task_type": "sleep", "payload": {"seconds": 31}}
        )
    assert unknown.status_code == 422
    assert unknown.json()["error"]["code"] == "UNKNOWN_TASK_TYPE"
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "INVALID_TASK_PAYLOAD"


@pytest.mark.asyncio
async def test_batch_policy_workers_stats_and_not_found(app) -> None:
    async with client_for(app) as client:
        batch = await client.post(
            "/api/v1/tasks/batch",
            json={
                "tasks": [
                    {"task_type": "compute", "payload": {"number_limit": 10}},
                    {"task_type": "data_processing", "payload": {"values": [1, 2]}},
                ]
            },
        )
        assert batch.status_code == 201
        assert len(batch.json()) == 2
        assert (await client.get("/api/v1/tasks/absent")).status_code == 404
        assert (await client.get("/api/v1/scheduler/policy")).json()["policy"] == "fifo"
        updated = await client.put("/api/v1/scheduler/policy", json={"policy": "priority"})
        assert updated.json()["policy"] == "priority"
        assert (await client.get("/api/v1/workers")).json() == []
        stats = (await client.get("/api/v1/stats")).json()
        assert stats["total_tasks"] == 2
        assert stats["scheduling_policy"] == "priority"


@pytest.mark.asyncio
async def test_worker_api_serializes_capability_defaults_and_metadata(app) -> None:
    repository = app.dependency_overrides[get_repository]()
    repository.register_worker(
        "worker-capability",
        WorkerCapability(worker_type="edge", capacity=2, tags={"zone": "east"}),
    )

    async with client_for(app) as client:
        worker = (await client.get("/api/v1/workers")).json()[0]

    assert worker["worker_type"] == "edge"
    assert worker["capacity"] == 2
    assert worker["active_tasks"] == 0
    assert worker["queue_depth"] == 0
    assert worker["tags"] == {"zone": "east"}


def test_openapi_reflects_worker_and_experiment_fields(app) -> None:
    schemas = app.openapi()["components"]["schemas"]

    worker_fields = schemas["WorkerView"]["properties"]
    task_fields = schemas["TaskRecord"]["properties"]
    assert {
        "worker_type",
        "capacity",
        "active_tasks",
        "queue_depth",
        "tags",
    } <= worker_fields.keys()
    assert {"run_id", "estimated_size"} <= task_fields.keys()
