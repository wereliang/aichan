from __future__ import annotations

import asyncio
import base64
import logging
import time
import uuid
from typing import TYPE_CHECKING

from aibot import WSClient, WSClientOptions
from aibot.types import WsFrame

from aichan.channels.base import ChannelAdapter
from aichan.config import WeComConfig
from aichan.models import ChannelType, StandardMessage

if TYPE_CHECKING:
    from aichan.router import MessageRouter

logger = logging.getLogger(__name__)

_WATCHDOG_INTERVAL = 60.0


_FLUSH_INTERVAL = 0.2  # seconds
_FLUSH_CHARS = 20


def _build_thinking_display(thinking: str, finished: bool) -> str:
    header = "已完成思考" if finished else "思考中"
    quoted = "\n".join(f"> {line}" for line in thinking.splitlines())
    return f"{header}\n{quoted}"


class WeComAdapter(ChannelAdapter):
    def __init__(self, cfg: WeComConfig, router: MessageRouter) -> None:
        self._cfg = cfg
        self._router = router
        self._client: WSClient | None = None
        self._watchdog_task: asyncio.Task | None = None

    @property
    def channel_id(self) -> str:
        return self._cfg.bot_id

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.WECOM

    async def start(self) -> None:
        self._client = WSClient(
            WSClientOptions(
                bot_id=self._cfg.bot_id,
                secret=self._cfg.secret,
                max_reconnect_attempts=-1,
            )
        )
        self._client.on("message", self._on_any_message)
        self._client.on("message.text", self._on_text_message)
        self._client.on("message.image", self._on_image_message)
        self._client.on("message.mixed", self._on_mixed_message)
        self._client.on("error", self._on_error)
        self._client.on("authenticated", self._on_authenticated)
        await self._client.connect()
        self._watchdog_task = asyncio.ensure_future(self._connection_watchdog())

    async def stop(self) -> None:
        if self._watchdog_task and not self._watchdog_task.done():
            self._watchdog_task.cancel()
            self._watchdog_task = None
        if self._client:
            self._client.disconnect()
            self._client = None

    async def _connection_watchdog(self) -> None:
        """Detect stuck connections where heartbeat died but reconnect didn't trigger."""
        logger.info("watchdog: started, interval=%.0fs", _WATCHDOG_INTERVAL)
        try:
            while True:
                await asyncio.sleep(_WATCHDOG_INTERVAL)
                if not self._client:
                    continue
                ws_mgr = getattr(self._client, "_ws_manager", None)
                if ws_mgr is None:
                    continue
                if ws_mgr.is_connected:
                    continue
                is_manual = getattr(ws_mgr, "_is_manual_close", False)
                if is_manual:
                    continue
                logger.warning("watchdog: websocket not connected, forcing reconnect")
                try:
                    await ws_mgr.connect()
                except Exception:
                    logger.exception("watchdog: reconnect failed")
        except asyncio.CancelledError:
            pass

    async def _on_any_message(self, frame: WsFrame) -> None:
        import json
        body = frame.get("body", {})
        msgtype = body.get("msgtype", "unknown")
        logger.info(
            "raw message received: msgtype=%s frame=%s",
            msgtype,
            json.dumps(frame, ensure_ascii=False, default=str)[:500],
        )

    async def _on_text_message(self, frame: WsFrame) -> None:
        body = frame.get("body", {})
        from_info = body.get("from", {})
        user_id = from_info.get("userid", "")
        text_info = body.get("text", {})
        content = text_info.get("content", "")

        if not user_id or not content:
            return

        msg_id = str(frame.get("headers", {}).get("req_id", ""))

        message = StandardMessage(
            channel_type=ChannelType.WECOM,
            channel_id=self._cfg.bot_id,
            user_id=user_id,
            content=content,
            raw_msg_id=msg_id,
            model=self._cfg.model,
        )

        await self._handle_stream_reply(frame, message)

    async def _handle_stream_reply(
        self, frame: WsFrame, message: StandardMessage
    ) -> None:
        stream = await self._router.handle_stream(message)
        if stream is None:
            return

        if not self._client:
            return

        msg_id = message.raw_msg_id
        thinking_sid = uuid.uuid4().hex
        content_sid = uuid.uuid4().hex
        thinking_text = ""
        content_text = ""
        thinking_flushed = ""
        content_flushed = ""
        last_thinking_flush = 0.0
        last_content_flush = 0.0

        def _should_flush(current: str, flushed: str, last_time: float) -> bool:
            new_chars = len(current) - len(flushed)
            elapsed = time.monotonic() - last_time
            return new_chars >= _FLUSH_CHARS or (new_chars > 0 and elapsed >= _FLUSH_INTERVAL)

        try:
            chunk_count = 0
            async for chunk in stream:
                chunk_count += 1
                logger.info(
                    "chunk #%d reasoning_len=%d delta_len=%d reasoning_preview=%.80s delta_preview=%.80s",
                    chunk_count,
                    len(chunk.reasoning),
                    len(chunk.delta),
                    chunk.reasoning[:80] if chunk.reasoning else "",
                    chunk.delta[:80] if chunk.delta else "",
                )

                if chunk.reasoning:
                    thinking_text += chunk.reasoning
                    if _should_flush(thinking_text, thinking_flushed, last_thinking_flush):
                        display = _build_thinking_display(thinking_text, finished=False)
                        await self._client.reply_stream(
                            frame, thinking_sid, display, finish=False
                        )
                        thinking_flushed = thinking_text
                        last_thinking_flush = time.monotonic()

                if chunk.delta:
                    if thinking_text and not content_text:
                        finished_display = _build_thinking_display(thinking_text, finished=True)
                        await self._client.reply_stream(
                            frame, thinking_sid, finished_display, finish=True
                        )
                        logger.info("thinking finished, total_len=%d", len(thinking_text))
                    content_text += chunk.delta
                    if _should_flush(content_text, content_flushed, last_content_flush):
                        await self._client.reply_stream(
                            frame, content_sid, content_text, finish=False
                        )
                        content_flushed = content_text
                        last_content_flush = time.monotonic()

            logger.info(
                "stream done: chunks=%d thinking_len=%d content_len=%d",
                chunk_count, len(thinking_text), len(content_text),
            )

            if thinking_text and not content_text:
                finished_display = _build_thinking_display(thinking_text, finished=True)
                await self._client.reply_stream(
                    frame, thinking_sid, finished_display, finish=True
                )
            elif content_text:
                await self._client.reply_stream(
                    frame, content_sid, content_text, finish=True
                )

        except Exception:
            logger.exception("stream reply failed for msg %s", msg_id)
            try:
                if thinking_text:
                    await self._client.reply_stream(
                        frame, thinking_sid, _build_thinking_display(thinking_text, finished=True), finish=True
                    )
                if content_text:
                    await self._client.reply_stream(
                        frame, content_sid, content_text, finish=True
                    )
            except Exception:
                pass

    async def _on_image_message(self, frame: WsFrame) -> None:
        body = frame.get("body", {})
        from_info = body.get("from", {})
        user_id = from_info.get("userid", "")

        if not user_id:
            return

        msg_id = str(frame.get("headers", {}).get("req_id", ""))
        image_info = body.get("image", {})
        image_url = image_info.get("url", "")

        if not image_url:
            return

        data_uri = await self._download_as_data_uri(
            image_url, image_info.get("aeskey")
        )
        if not data_uri:
            return

        message = StandardMessage(
            channel_type=ChannelType.WECOM,
            channel_id=self._cfg.bot_id,
            user_id=user_id,
            content="",
            raw_msg_id=msg_id,
            images=[data_uri],
            model=self._cfg.model,
        )

        await self._handle_stream_reply(frame, message)

    async def _on_mixed_message(self, frame: WsFrame) -> None:
        body = frame.get("body", {})
        from_info = body.get("from", {})
        user_id = from_info.get("userid", "")

        if not user_id:
            return

        msg_id = str(frame.get("headers", {}).get("req_id", ""))
        mixed_info = body.get("mixed", {})
        items = mixed_info.get("msg_item", [])

        text_parts: list[str] = []
        images: list[str] = []

        for item in items:
            item_type = item.get("msgtype", "")
            if item_type == "text":
                text_parts.append(item.get("text", {}).get("content", ""))
            elif item_type == "image":
                image_info = item.get("image", {})
                image_url = image_info.get("url", "")
                aeskey = image_info.get("aeskey")
                if image_url:
                    data_uri = await self._download_as_data_uri(image_url, aeskey)
                    if data_uri:
                        images.append(data_uri)

        content = "\n".join(text_parts).strip()
        if not content and not images:
            return

        message = StandardMessage(
            channel_type=ChannelType.WECOM,
            channel_id=self._cfg.bot_id,
            user_id=user_id,
            content=content,
            raw_msg_id=msg_id,
            images=images,
            model=self._cfg.model,
        )

        await self._handle_stream_reply(frame, message)

    async def _download_as_data_uri(
        self, url: str, aeskey: str | None
    ) -> str | None:
        if not self._client:
            return None
        try:
            data, _ = await self._client.download_file(url, aeskey)
            b64 = base64.b64encode(data).decode()
            return f"data:image/jpeg;base64,{b64}"
        except Exception:
            logger.exception("failed to download image")
            return None

    def _on_authenticated(self) -> None:
        logger.info("wecom bot authenticated, bot_id=%s", self._cfg.bot_id)

    def _on_error(self, error: Exception) -> None:
        logger.error("wecom bot error: %s", error)
