from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator

import httpx
from fastapi import FastAPI

from aichan.agent.client import AgentClient
from aichan.channels.base import ChannelAdapter
from aichan.channels.wecom.adapter import WeComAdapter
from aichan.config import load_config
from aichan.router import MessageRouter
from aichan.session import create_session_store

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    cfg_path = os.environ.get("AICHAN_CONFIG", "config.yaml")
    cfg = load_config(cfg_path)

    logging.basicConfig(
        level=getattr(logging, cfg.server.log_level.upper(), logging.INFO)
    )

    http_client = httpx.AsyncClient()
    session_store = await create_session_store(cfg.session)
    agent_client = AgentClient(http_client, cfg.agent)
    router = MessageRouter(session_store, agent_client)

    adapters: list[ChannelAdapter] = []
    if cfg.channels.wecom:
        adapter = WeComAdapter(cfg.channels.wecom, router)
        adapters.append(adapter)
    if cfg.channels.feishu:
        from aichan.channels.feishu.adapter import FeishuAdapter
        adapter = FeishuAdapter(cfg.channels.feishu, router)
        adapters.append(adapter)

    for adapter in adapters:
        await adapter.start()
        logger.info("channel started: %s/%s", adapter.channel_type.value, adapter.channel_id)

    app.state.adapters = adapters

    yield

    for adapter in adapters:
        await adapter.stop()
    await session_store.close()
    await http_client.aclose()


app = FastAPI(title="aichan", lifespan=lifespan)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


def run() -> None:
    import uvicorn

    cfg_path = os.environ.get("AICHAN_CONFIG", "config.yaml")
    cfg = load_config(cfg_path)

    host = os.environ.get("AICHAN_HOST", cfg.server.host)
    port = int(os.environ.get("AICHAN_PORT", str(cfg.server.port)))
    uvicorn.run("aichan.main:app", host=host, port=port)
