import runpy
from pathlib import Path

from mec_scheduler.experiments import load_workload_trace

ROOT = Path(__file__).resolve().parents[2]


def test_custom_handler_example_runs() -> None:
    runpy.run_path(str(ROOT / "examples/custom_handler.py"), run_name="__main__")


def test_custom_policy_example_runs() -> None:
    runpy.run_path(str(ROOT / "examples/custom_policy.py"), run_name="__main__")


def test_workload_trace_example_is_valid() -> None:
    trace = load_workload_trace(ROOT / "examples/workload_trace.jsonl")

    assert [entry.request_id for entry in trace.entries] == ["req-001", "req-002"]
