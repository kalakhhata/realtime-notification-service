"""
Pytest configuration and shared fixtures.

Sets up the async test environment and provides common test utilities.
"""

import pytest


@pytest.fixture(autouse=True)
def reset_app_state():
    """
    Reset FastAPI dependency overrides between tests.
    Prevents test pollution from leaking mock configurations.
    """
    from app.main import app
    app.dependency_overrides.clear()
    yield
    app.dependency_overrides.clear()
