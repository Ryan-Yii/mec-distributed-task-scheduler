import importlib.util
from pathlib import Path

import httpx
import pytest


def load_smoke_module():
    """Load the standalone HTTP smoke script without packaging it as application code."""
    script_path = Path(__file__).resolve().parents[2] / "scripts" / "smoke_test.py"
    specification = importlib.util.spec_from_file_location("smoke_test", script_path)
    assert specification is not None
    assert specification.loader is not None
    module = importlib.util.module_from_spec(specification)
    specification.loader.exec_module(module)
    return module


def test_wait_for_retries_transient_http_error(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = 0
    smoke_test = load_smoke_module()
    monkeypatch.setattr(smoke_test.time, "sleep", lambda _: None)

    def eventually_ready() -> bool:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("not ready")
        return True

    smoke_test.wait_for(eventually_ready, "test service", timeout=1)

    assert attempts == 2


def test_wait_for_reports_deadline() -> None:
    smoke_test = load_smoke_module()

    with pytest.raises(RuntimeError, match="Timed out waiting for test service"):
        smoke_test.wait_for(lambda: False, "test service", timeout=0)
