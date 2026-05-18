from __future__ import annotations

from aichan.config import SessionConfig
from aichan.session.base import SessionStore
from aichan.session.redis_store import RedisSessionStore
from aichan.session.sqlite_store import SQLiteSessionStore


async def create_session_store(cfg: SessionConfig) -> SessionStore:
    if cfg.backend == "sqlite":
        return await SQLiteSessionStore.create(cfg.sqlite.path, cfg.ttl_seconds)
    if cfg.backend == "redis":
        return await RedisSessionStore.create(cfg.redis.url, cfg.ttl_seconds)
    raise ValueError(f"unknown session backend: {cfg.backend}")


__all__ = [
    "SessionStore",
    "SQLiteSessionStore",
    "RedisSessionStore",
    "create_session_store",
]
