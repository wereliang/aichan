from __future__ import annotations

import json
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from aichan.agent.client import StreamChunk
from aichan.channels.feishu.adapter import FeishuAdapter
from aichan.config import FeishuConfig
from aichan.models import ChannelType


@pytest.fixture
def cfg() -> FeishuConfig:
    return FeishuConfig(app_id="cli_test123", app_secret="secret456")


@pytest.fixture
def mock_router():
    router = AsyncMock()
    return router


@pytest.fixture
def adapter(cfg: FeishuConfig, mock_router) -> FeishuAdapter:
    return FeishuAdapter(cfg, mock_router)


def test_channel_id(adapter: FeishuAdapter) -> None:
    assert adapter.channel_id == "cli_test123"


def test_channel_type(adapter: FeishuAdapter) -> None:
    assert adapter.channel_type == ChannelType.FEISHU


async def test_handle_message_text(adapter: FeishuAdapter, mock_router) -> None:
    """Text message is parsed and routed."""
    adapter._lark_client = MagicMock()
    adapter._lark_client.im = MagicMock()

    async def fake_stream():
        yield StreamChunk(delta="Hello!", session_id="s1")

    mock_router.handle_stream.return_value = fake_stream()

    data = MagicMock()
    data.event.message.message_id = "msg-001"
    data.event.message.message_type = "text"
    data.event.message.content = json.dumps({"text": "Hi there"})
    data.event.sender.sender_id.open_id = "ou_user123"

    await adapter._handle_message(data)

    mock_router.handle_stream.assert_called_once()
    call_args = mock_router.handle_stream.call_args.args[0]
    assert call_args.content == "Hi there"
    assert call_args.user_id == "ou_user123"
    assert call_args.channel_type == ChannelType.FEISHU


async def test_handle_message_empty_text(adapter: FeishuAdapter, mock_router) -> None:
    """Empty text message is ignored."""
    data = MagicMock()
    data.event.message.message_id = "msg-002"
    data.event.message.message_type = "text"
    data.event.message.content = json.dumps({"text": ""})
    data.event.sender.sender_id.open_id = "ou_user123"

    await adapter._handle_message(data)

    mock_router.handle_stream.assert_not_called()


async def test_handle_message_no_sender(adapter: FeishuAdapter, mock_router) -> None:
    """Message without sender is ignored."""
    data = MagicMock()
    data.event.message.message_id = "msg-003"
    data.event.message.message_type = "text"
    data.event.message.content = json.dumps({"text": "hello"})
    data.event.sender.sender_id.open_id = ""

    await adapter._handle_message(data)

    mock_router.handle_stream.assert_not_called()


async def test_handle_message_unsupported_type(adapter: FeishuAdapter, mock_router) -> None:
    """Non-text message types are skipped."""
    data = MagicMock()
    data.event.message.message_id = "msg-004"
    data.event.message.message_type = "image"
    data.event.message.content = "{}"
    data.event.sender.sender_id.open_id = "ou_user123"

    await adapter._handle_message(data)

    mock_router.handle_stream.assert_not_called()
