import multiprocessing

import pytest
from pydantic import ValidationError

from mec_scheduler.tasks.builtin import (
    ComputePayload,
    DataProcessingPayload,
    SleepPayload,
    builtin_registry,
)


def test_sleep_payload_range_is_validated() -> None:
    assert SleepPayload(seconds=0.1).seconds == 0.1
    with pytest.raises(ValidationError):
        SleepPayload(seconds=31)


def test_compute_payload_requires_one_workload_option() -> None:
    with pytest.raises(ValidationError):
        ComputePayload()
    assert ComputePayload(number_limit=10).number_limit == 10


def test_data_processing_payload_is_bounded_and_deterministic() -> None:
    payload = DataProcessingPayload(size=3, seed=7)
    result = builtin_registry.get("data_processing").execute(payload, multiprocessing.Event())

    assert result["count"] == 3
    with pytest.raises(ValidationError):
        DataProcessingPayload(values=[])


def test_builtin_handlers_execute_safe_work() -> None:
    event = multiprocessing.Event()
    sleep_result = builtin_registry.get("sleep").execute(SleepPayload(seconds=0.1), event)
    compute_result = builtin_registry.get("compute").execute(ComputePayload(number_limit=10), event)

    assert sleep_result["waited_seconds"] >= 0.1
    assert compute_result["prime_count"] == 4


def test_registry_rejects_unknown_handler() -> None:
    with pytest.raises(KeyError):
        builtin_registry.get("unknown")
