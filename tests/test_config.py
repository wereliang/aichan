from __future__ import annotations

import tempfile

import pytest
from pydantic import ValidationError

from aichan.config import AppConfig, load_config


def test_load_valid_config() -> None:
    yaml_content = """
agent:
  base_url: "http://localhost:8080"
  api_key: "test-key"
  model: "echo"
channels:
  wecom:
    bot_id: "bot123"
    secret: "sec456"
"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(yaml_content)
        f.flush()
        cfg = load_config(f.name)

    assert cfg.agent.base_url == "http://localhost:8080"
    assert cfg.agent.api_key == "test-key"
    assert cfg.agent.timeout == 300.0
    assert cfg.session.backend == "sqlite"
    assert cfg.server.port == 8000
    assert cfg.channels.wecom is not None
    assert cfg.channels.wecom.bot_id == "bot123"


def test_missing_required_field() -> None:
    yaml_content = """
server:
  port: 9000
"""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(yaml_content)
        f.flush()
        with pytest.raises(ValidationError):
            load_config(f.name)


def test_defaults() -> None:
    cfg = AppConfig.model_validate(
        {"agent": {"base_url": "http://x", "api_key": "k"}}
    )
    assert cfg.server.host == "0.0.0.0"
    assert cfg.server.port == 8000
    assert cfg.agent.model == "default"
    assert cfg.session.backend == "sqlite"
    assert cfg.session.ttl_seconds == 1800
    assert cfg.channels.wecom is None
