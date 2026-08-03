"""Shared validation for bounded JSON metadata that must not retain caller references."""

import json
from typing import Any
from urllib.parse import urlsplit

SENSITIVE_KEYS = {
    "api_key",
    "authorization",
    "cookie",
    "credentials",
    "env",
    "environment",
    "environment_variables",
    "password",
    "secret",
    "session_cookie",
}


def _contains_sensitive_data(value: Any, *, reject_credential_urls: bool) -> bool:
    if isinstance(value, dict):
        for key, nested in value.items():
            normalized = str(key).lower().replace("-", "_")
            if (
                normalized in SENSITIVE_KEYS
                or normalized.endswith(("_password", "_secret", "_token"))
                or normalized.startswith(("password_", "secret_"))
            ):
                return True
            if _contains_sensitive_data(nested, reject_credential_urls=reject_credential_urls):
                return True
    elif isinstance(value, (list, tuple)):
        return any(
            _contains_sensitive_data(item, reject_credential_urls=reject_credential_urls)
            for item in value
        )
    elif reject_credential_urls and isinstance(value, str):
        try:
            parsed = urlsplit(value)
        except ValueError:
            return True
        return bool(parsed.scheme and parsed.hostname and (parsed.username or parsed.password))
    return False


def normalize_json_object(
    value: dict[str, Any],
    *,
    label: str,
    max_bytes: int,
    reject_sensitive: bool = False,
    reject_credential_urls: bool = False,
) -> dict[str, Any]:
    """Return a canonical deep copy after portable JSON, size, and secret checks."""
    if reject_sensitive and _contains_sensitive_data(
        value, reject_credential_urls=reject_credential_urls
    ):
        raise ValueError(f"{label} contains sensitive data")
    try:
        encoded = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    except (TypeError, ValueError) as error:
        raise ValueError(f"{label} must be JSON serializable") from error
    if len(encoded) > max_bytes:
        raise ValueError(f"{label} must be at most {max_bytes} JSON bytes")
    return json.loads(encoded)
