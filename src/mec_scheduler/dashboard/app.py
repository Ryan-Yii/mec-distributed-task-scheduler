"""Professional, native-component Streamlit monitoring and submission console."""

import os
import time
from typing import Any

import httpx
import streamlit as st

from mec_scheduler.dashboard.api_client import ApiClient


def _client() -> ApiClient:
    return ApiClient(os.getenv("API_BASE_URL", "http://localhost:8000"))


def _submit_payload(task_type: str) -> dict[str, Any]:
    """Render only the safe parameters for the selected built-in task."""
    if task_type == "sleep":
        return {"seconds": st.number_input("Seconds", 0.1, 30.0, 1.0, 0.1)}
    if task_type == "compute":
        return {"number_limit": st.number_input("Number limit", 2, 100_000, 1_000, 1)}
    raw_values = st.text_input("Values (comma separated)", "1, 2, 3")
    return {"values": [float(value.strip()) for value in raw_values.split(",") if value.strip()]}


def _overview(client: ApiClient) -> None:
    stats = client.get("/api/v1/stats")
    policy = client.get("/api/v1/scheduler/policy")
    st.subheader("Overview")
    columns = st.columns(5)
    columns[0].metric("Tasks", stats["total_tasks"])
    columns[1].metric("Queue", stats["queue_length"])
    columns[2].metric("Success rate", f"{stats['success_rate']:.0%}")
    columns[3].metric("Online workers", stats["online_workers"])
    columns[4].metric("Policy", policy["policy"])
    new_policy = st.selectbox(
        "Scheduling policy",
        ["fifo", "shortest_job_first", "priority"],
        index=["fifo", "shortest_job_first", "priority"].index(policy["policy"]),
    )
    if st.button("Apply policy"):
        client.put("/api/v1/scheduler/policy", {"policy": new_policy})
        st.rerun()
    st.bar_chart(stats["task_status_counts"])
    tasks = client.get("/api/v1/tasks?limit=10")["tasks"]
    st.dataframe(tasks, use_container_width=True, hide_index=True)


def _submit(client: ApiClient) -> None:
    st.subheader("Submit Task")
    task_type = st.selectbox("Task type", ["sleep", "compute", "data_processing"])
    payload = _submit_payload(task_type)
    priority = st.slider("Priority", 0, 100, 0)
    estimated = st.number_input("Estimated duration", 0.1, 120.0, 1.0, 0.1)
    timeout = st.number_input("Timeout", 1, 120, 60)
    retries = st.number_input("Max retries", 0, 5, 2)
    if st.button("Submit task"):
        client.post(
            "/api/v1/tasks",
            {
                "task_type": task_type,
                "payload": payload,
                "priority": priority,
                "estimated_duration_seconds": estimated,
                "timeout_seconds": timeout,
                "max_retries": retries,
            },
        )
        st.success("Task queued")
    if st.button("Generate demo batch"):
        client.post(
            "/api/v1/tasks/batch",
            {
                "tasks": [
                    {"task_type": "sleep", "payload": {"seconds": 0.2}, "priority": 1},
                    {"task_type": "compute", "payload": {"number_limit": 100}, "priority": 3},
                    {
                        "task_type": "data_processing",
                        "payload": {"values": [1, 2, 3]},
                        "priority": 2,
                    },
                ]
            },
        )
        st.success("Demo batch queued")


def _monitor(client: ApiClient) -> None:
    st.subheader("Task Monitor")
    status = st.selectbox(
        "Status", ["", "PENDING", "QUEUED", "RUNNING", "SUCCESS", "FAILED", "CANCELLED"]
    )
    query = f"?status={status}" if status else ""
    tasks = client.get(f"/api/v1/tasks{query}")["tasks"]
    st.dataframe(tasks, use_container_width=True, hide_index=True)
    if tasks:
        selected = st.selectbox("Task details", [task["id"] for task in tasks])
        task = client.get(f"/api/v1/tasks/{selected}")
        st.json(task)
        if task["status"] in {"PENDING", "QUEUED", "RUNNING"} and st.button("Cancel selected task"):
            client.post(f"/api/v1/tasks/{selected}/cancel", {})
            st.rerun()


def _workers(client: ApiClient) -> None:
    st.subheader("Workers")
    st.dataframe(client.get("/api/v1/workers"), use_container_width=True, hide_index=True)


def main() -> None:
    """Render the API-only dashboard and optional two-second auto refresh."""
    st.set_page_config(page_title="MEC Scheduler", page_icon="MEC", layout="wide")
    st.title("MEC Distributed Task Scheduler")
    auto_refresh = st.sidebar.checkbox("Auto refresh every 2 seconds", value=True)
    page = st.sidebar.radio("Page", ["Overview", "Submit Task", "Task Monitor", "Workers"])
    client = _client()
    try:
        if page == "Overview":
            _overview(client)
        elif page == "Submit Task":
            _submit(client)
        elif page == "Task Monitor":
            _monitor(client)
        else:
            _workers(client)
    except httpx.HTTPError as error:
        st.error(f"API is currently unavailable: {error}")
    if auto_refresh:
        time.sleep(2)
        st.rerun()


if __name__ == "__main__":
    main()
