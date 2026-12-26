"""Shared integration test fixtures."""

import os

import pytest


@pytest.fixture(scope="session")
def redis_endpoint() -> str:
    """Connect to a local test Redis instance on an isolated port."""
    port = int(os.environ.get("PLANQ_TEST_REDIS_PORT", "16379"))
    return f"redis://localhost:{port}"
