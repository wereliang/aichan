from __future__ import annotations

from typing import Literal

import yaml
from pydantic import BaseModel


class ServerConfig(BaseModel):
    host: str = "0.0.0.0"
    port: int = 8000
    log_level: str = "info"


class AgentConfig(BaseModel):
    base_url: str
    api_key: str
    model: str = "default"
    timeout: float = 300.0
    stream: bool = True


class SQLiteConfig(BaseModel):
    path: str = "aichan.db"


class RedisSessionConfig(BaseModel):
    url: str = "redis://localhost:6379/0"


class SessionConfig(BaseModel):
    backend: Literal["sqlite", "redis"] = "sqlite"
    ttl_seconds: int = 1800
    sqlite: SQLiteConfig = SQLiteConfig()
    redis: RedisSessionConfig = RedisSessionConfig()


class WeComConfig(BaseModel):
    bot_id: str
    secret: str
    model: str | None = None


class FeishuConfig(BaseModel):
    app_id: str
    app_secret: str
    model: str | None = None


class ChannelsConfig(BaseModel):
    wecom: WeComConfig | None = None
    feishu: FeishuConfig | None = None


class AppConfig(BaseModel):
    server: ServerConfig = ServerConfig()
    agent: AgentConfig
    session: SessionConfig = SessionConfig()
    channels: ChannelsConfig = ChannelsConfig()


def load_config(path: str) -> AppConfig:
    with open(path) as f:
        raw = yaml.safe_load(f)
    return AppConfig.model_validate(raw)
