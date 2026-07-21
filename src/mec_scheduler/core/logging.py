"""Minimal consistent logging setup shared by API and worker processes."""

import logging


def configure_logging(service_name: str, level: str = "INFO") -> None:
    """Configure the root handler once with useful operational context."""
    logging.basicConfig(
        level=level.upper(),
        format=f"%(asctime)s %(levelname)s {service_name} %(message)s",
    )
