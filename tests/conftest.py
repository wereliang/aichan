from __future__ import annotations

import pytest

from aichan.config import AgentConfig, AppConfig, SessionConfig, SQLiteConfig


@pytest.fixture
def agent_cfg() -> AgentConfig:
    return AgentConfig(
        base_url="http://localhost:8080",
        api_key="test-key",
        model="echo",
        timeout=10.0,
        stream=False,
    )


@pytest.fixture
def session_cfg() -> SessionConfig:
    return SessionConfig(
        backend="sqlite",
        ttl_seconds=1800,
        sqlite=SQLiteConfig(path=":memory:"),
    )
