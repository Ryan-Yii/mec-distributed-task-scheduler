"""Factory for one process-local Redis client with decoded strings."""

from redis import Redis


def create_redis_client(redis_url: str) -> Redis:
    """Create a Redis client; commands fail visibly if the server is unavailable."""
    return Redis.from_url(redis_url, decode_responses=True)
