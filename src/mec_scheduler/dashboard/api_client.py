"""Small resilient HTTP client used exclusively by dashboard pages."""

import httpx


class ApiClient:
    """Translate API unavailability into a friendly dashboard error."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")

    def get(self, path: str) -> object:
        """Issue a GET request and return decoded JSON."""
        response = httpx.get(f"{self.base_url}{path}", timeout=3)
        response.raise_for_status()
        return response.json()

    def post(self, path: str, payload: dict[str, object]) -> object:
        """Issue a POST request and return decoded JSON."""
        response = httpx.post(f"{self.base_url}{path}", json=payload, timeout=5)
        response.raise_for_status()
        return response.json()

    def put(self, path: str, payload: dict[str, object]) -> object:
        """Issue a PUT request and return decoded JSON."""
        response = httpx.put(f"{self.base_url}{path}", json=payload, timeout=5)
        response.raise_for_status()
        return response.json()
