from __future__ import annotations

from unittest.mock import AsyncMock, patch

import pytest

from aichan.agent.client import StreamChunk
from aichan.channels.wecom import adapter as wecom_adapter
from aichan.channels.wecom.adapter import WeComAdapter, _build_thinking_display
from aichan.config import WeComConfig
from aichan.models import ChannelType


@pytest.fixture(autouse=True)
def _disable_throttle(monkeypatch):
    """Disable throttle so every chunk triggers a flush."""
    monkeypatch.setattr(wecom_adapter, "_FLUSH_INTERVAL", 0.0)
    monkeypatch.setattr(wecom_adapter, "_FLUSH_CHARS", 1)


@pytest.fixture
def cfg() -> WeComConfig:
    return WeComConfig(bot_id="bot123", secret="secret456")


@pytest.fixture
def mock_router():
    router = AsyncMock()
    router.handle.return_value = "AI reply"
    return router


@pytest.fixture
def adapter(cfg: WeComConfig, mock_router) -> WeComAdapter:
    return WeComAdapter(cfg, mock_router)


def test_channel_id(adapter: WeComAdapter) -> None:
    assert adapter.channel_id == "bot123"


def test_channel_type(adapter: WeComAdapter) -> None:
    assert adapter.channel_type == ChannelType.WECOM


async def test_on_text_message_stream(adapter: WeComAdapter, mock_router) -> None:
    """No thinking, content only: content chunks -> finish."""
    mock_client = AsyncMock()
    adapter._client = mock_client

    async def fake_stream():
        yield StreamChunk(delta="Hel", session_id="s1")
        yield StreamChunk(delta="lo!", session_id="s1")

    mock_router.handle_stream.return_value = fake_stream()

    frame = {
        "headers": {"req_id": "req-001"},
        "body": {
            "msgtype": "text",
            "from": {"userid": "user1"},
            "text": {"content": "Hello"},
        },
    }

    await adapter._on_text_message(frame)

    calls = mock_client.reply_stream.call_args_list
    # 2 content chunks + finish = 3
    assert len(calls) == 3

    assert calls[0].args[2] == "Hel"
    assert calls[0].kwargs["finish"] is False
    assert calls[1].args[2] == "Hello!"
    assert calls[1].kwargs["finish"] is False
    assert calls[2].args[2] == "Hello!"
    assert calls[2].kwargs["finish"] is True


async def test_on_text_message_empty_content(adapter: WeComAdapter, mock_router) -> None:
    adapter._client = AsyncMock()
    frame = {
        "headers": {"req_id": "req-002"},
        "body": {
            "msgtype": "text",
            "from": {"userid": "user1"},
            "text": {"content": ""},
        },
    }

    await adapter._on_text_message(frame)

    mock_router.handle_stream.assert_not_called()


async def test_on_text_message_duplicate_skipped(adapter: WeComAdapter, mock_router) -> None:
    mock_router.handle_stream.return_value = None
    adapter._client = AsyncMock()

    frame = {
        "headers": {"req_id": "req-003"},
        "body": {
            "msgtype": "text",
            "from": {"userid": "user1"},
            "text": {"content": "Hi"},
        },
    }

    await adapter._on_text_message(frame)

    adapter._client.reply_stream.assert_not_called()


def test_config_only_needs_bot_id_and_secret() -> None:
    cfg = WeComConfig(bot_id="b", secret="s")
    assert cfg.bot_id == "b"
    assert cfg.secret == "s"
    assert cfg.model is None


def test_build_thinking_display_in_progress() -> None:
    result = _build_thinking_display("Let me think", finished=False)
    assert "思考中" in result
    assert "> Let me think" in result
    assert "已完成思考" not in result


def test_build_thinking_display_finished() -> None:
    result = _build_thinking_display("Let me think", finished=True)
    assert "已完成思考" in result
    assert "> Let me think" in result


async def test_on_text_message_with_thinking(adapter: WeComAdapter, mock_router) -> None:
    """Thinking and content use separate stream_ids (two messages)."""
    mock_client = AsyncMock()
    adapter._client = mock_client

    async def fake_stream():
        yield StreamChunk(delta="", session_id="s1", reasoning="Thinking...")
        yield StreamChunk(delta="Answer", session_id="s1")

    mock_router.handle_stream.return_value = fake_stream()

    frame = {
        "headers": {"req_id": "req-think"},
        "body": {
            "msgtype": "text",
            "from": {"userid": "user1"},
            "text": {"content": "Why?"},
        },
    }

    await adapter._on_text_message(frame)

    calls = mock_client.reply_stream.call_args_list
    # thinking_chunk + thinking_finish + content_chunk + content_finish = 4
    assert len(calls) == 4

    # thinking in progress
    assert "思考中" in calls[0].args[2]
    assert "Thinking..." in calls[0].args[2]
    assert calls[0].kwargs["finish"] is False

    # thinking finished (first content chunk closes thinking)
    assert "已完成思考" in calls[1].args[2]
    assert calls[1].kwargs["finish"] is True

    # content chunk
    assert calls[2].args[2] == "Answer"
    assert calls[2].kwargs["finish"] is False

    # content finish
    assert calls[3].args[2] == "Answer"
    assert calls[3].kwargs["finish"] is True

    # thinking and content use different stream_ids
    thinking_sid = calls[0].args[1]
    content_sid = calls[2].args[1]
    assert thinking_sid != content_sid


async def test_on_text_message_thinking_only(adapter: WeComAdapter, mock_router) -> None:
    """Only thinking, no content: finish thinking message."""
    mock_client = AsyncMock()
    adapter._client = mock_client

    async def fake_stream():
        yield StreamChunk(delta="", session_id="s1", reasoning="Deep thought")

    mock_router.handle_stream.return_value = fake_stream()

    frame = {
        "headers": {"req_id": "req-think-only"},
        "body": {
            "msgtype": "text",
            "from": {"userid": "user1"},
            "text": {"content": "Think"},
        },
    }

    await adapter._on_text_message(frame)

    calls = mock_client.reply_stream.call_args_list
    # thinking_chunk + thinking_finish = 2
    assert len(calls) == 2

    assert "思考中" in calls[0].args[2]
    assert calls[0].kwargs["finish"] is False
    assert "已完成思考" in calls[1].args[2]
    assert calls[1].kwargs["finish"] is True


async def test_on_image_message(adapter: WeComAdapter, mock_router) -> None:
    """Image message downloads, base64-encodes, and passes to router."""
    mock_client = AsyncMock()
    adapter._client = mock_client
    mock_client.download_file.return_value = (b"\x89PNG fake image data", "image/png")

    async def fake_stream():
        yield StreamChunk(delta="A cat.", session_id="s1")

    mock_router.handle_stream.return_value = fake_stream()

    frame = {
        "headers": {"req_id": "req-img"},
        "body": {
            "msgtype": "image",
            "from": {"userid": "user1"},
            "image": {"url": "https://example.com/img.png", "aeskey": "key123"},
        },
    }

    await adapter._on_image_message(frame)

    mock_client.download_file.assert_called_once_with(
        "https://example.com/img.png", "key123"
    )

    call_args = mock_router.handle_stream.call_args
    msg = call_args.args[0]
    assert msg.content == ""
    assert len(msg.images) == 1
    assert msg.images[0].startswith("data:image/jpeg;base64,")


async def test_on_image_message_no_url(adapter: WeComAdapter, mock_router) -> None:
    """Image message with no URL is ignored."""
    mock_client = AsyncMock()
    adapter._client = mock_client

    frame = {
        "headers": {"req_id": "req-img-no-url"},
        "body": {
            "msgtype": "image",
            "from": {"userid": "user1"},
            "image": {},
        },
    }

    await adapter._on_image_message(frame)
    mock_router.handle_stream.assert_not_called()


async def test_on_image_message_download_fails(adapter: WeComAdapter, mock_router) -> None:
    """Download failure is handled gracefully."""
    mock_client = AsyncMock()
    adapter._client = mock_client
    mock_client.download_file.side_effect = Exception("network error")

    frame = {
        "headers": {"req_id": "req-img-fail"},
        "body": {
            "msgtype": "image",
            "from": {"userid": "user1"},
            "image": {"url": "https://example.com/img.png", "aeskey": "key"},
        },
    }

    await adapter._on_image_message(frame)
    mock_router.handle_stream.assert_not_called()


async def test_on_mixed_message(adapter: WeComAdapter, mock_router) -> None:
    """Mixed message collects text and images."""
    mock_client = AsyncMock()
    adapter._client = mock_client
    mock_client.download_file.return_value = (b"fake-image-bytes", "image/jpeg")

    async def fake_stream():
        yield StreamChunk(delta="Description.", session_id="s1")

    mock_router.handle_stream.return_value = fake_stream()

    frame = {
        "headers": {"req_id": "req-mixed"},
        "body": {
            "msgtype": "mixed",
            "from": {"userid": "user1"},
            "mixed": {
                "msg_item": [
                    {"msgtype": "text", "text": {"content": "What is this?"}},
                    {"msgtype": "image", "image": {"url": "https://example.com/a.jpg", "aeskey": "k1"}},
                    {"msgtype": "text", "text": {"content": "Please describe."}},
                ]
            },
        },
    }

    await adapter._on_mixed_message(frame)

    call_args = mock_router.handle_stream.call_args
    msg = call_args.args[0]
    assert "What is this?" in msg.content
    assert "Please describe." in msg.content
    assert len(msg.images) == 1
    assert msg.images[0].startswith("data:image/jpeg;base64,")


async def test_on_mixed_message_empty(adapter: WeComAdapter, mock_router) -> None:
    """Mixed message with no text and no images is ignored."""
    mock_client = AsyncMock()
    adapter._client = mock_client

    frame = {
        "headers": {"req_id": "req-mixed-empty"},
        "body": {
            "msgtype": "mixed",
            "from": {"userid": "user1"},
            "mixed": {"msg_item": []},
        },
    }

    await adapter._on_mixed_message(frame)
    mock_router.handle_stream.assert_not_called()
