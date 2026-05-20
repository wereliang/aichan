from __future__ import annotations

import asyncio
import json
import logging
import threading
from typing import TYPE_CHECKING

import lark_oapi as lark
from lark_oapi.api.im.v1 import (
    P2ImMessageReceiveV1,
    ReplyMessageRequest,
    ReplyMessageRequestBody,
)

from aichan.channels.base import ChannelAdapter
from aichan.config import FeishuConfig
from aichan.models import ChannelType, StandardMessage

if TYPE_CHECKING:
    from aichan.router import MessageRouter

logger = logging.getLogger(__name__)


class FeishuAdapter(ChannelAdapter):
    def __init__(self, cfg: FeishuConfig, router: MessageRouter) -> None:
        self._cfg = cfg
        self._router = router
        self._lark_client: lark.Client | None = None
        self._ws_thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None

    @property
    def channel_id(self) -> str:
        return self._cfg.app_id

    @property
    def channel_type(self) -> ChannelType:
        return ChannelType.FEISHU

    async def start(self) -> None:
        self._loop = asyncio.get_running_loop()
        self._lark_client = lark.Client.builder() \
            .app_id(self._cfg.app_id) \
            .app_secret(self._cfg.app_secret) \
            .build()

        handler = lark.EventDispatcherHandler.builder("", "") \
            .register_p2_im_message_receive_v1(self._on_message_receive) \
            .build()

        ws_client = lark.ws.Client(
            self._cfg.app_id,
            self._cfg.app_secret,
            event_handler=handler,
            log_level=lark.LogLevel.INFO,
        )

        self._ws_thread = threading.Thread(
            target=self._run_ws_client,
            args=(ws_client,),
            daemon=True,
            name="feishu-ws",
        )
        self._ws_thread.start()
        logger.info("feishu websocket client started in background thread")

    def _run_ws_client(self, ws_client: lark.ws.Client) -> None:
        import lark_oapi.ws.client as ws_module
        new_loop = asyncio.new_event_loop()
        asyncio.set_event_loop(new_loop)
        ws_module.loop = new_loop
        try:
            ws_client.start()
        except Exception:
            logger.exception("feishu ws client exited unexpectedly")

    async def stop(self) -> None:
        self._lark_client = None

    def _on_message_receive(self, data: P2ImMessageReceiveV1) -> None:
        if self._loop is None:
            return
        asyncio.run_coroutine_threadsafe(
            self._handle_message(data), self._loop
        )

    async def _handle_message(self, data: P2ImMessageReceiveV1) -> None:
        try:
            event = data.event
            if not event or not event.message:
                return

            msg = event.message
            sender = event.sender

            message_id = msg.message_id or ""
            user_id = ""
            if sender and sender.sender_id:
                user_id = sender.sender_id.open_id or ""

            if not user_id:
                return

            content_str = msg.content or ""
            msg_type = msg.message_type or "text"

            text = ""
            if msg_type == "text":
                try:
                    content_obj = json.loads(content_str)
                    text = content_obj.get("text", "")
                except (json.JSONDecodeError, TypeError):
                    text = content_str
            else:
                logger.info("unsupported message type: %s", msg_type)
                return

            if not text:
                return

            message = StandardMessage(
                channel_type=ChannelType.FEISHU,
                channel_id=self._cfg.app_id,
                user_id=user_id,
                content=text,
                raw_msg_id=message_id,
                model=self._cfg.model,
            )

            await self._handle_reply(message)
        except Exception:
            logger.exception("failed to handle feishu message")

    async def _handle_reply(self, message: StandardMessage) -> None:
        stream = await self._router.handle_stream(message)
        if stream is None:
            return

        content_text = ""
        async for chunk in stream:
            if chunk.delta:
                content_text += chunk.delta

        if content_text and self._lark_client:
            await self._send_reply(message.raw_msg_id, content_text)

    async def _send_reply(self, message_id: str, text: str) -> None:
        if not self._lark_client:
            return

        content = json.dumps({"text": text})
        request = ReplyMessageRequest.builder() \
            .message_id(message_id) \
            .request_body(
                ReplyMessageRequestBody.builder()
                .msg_type("text")
                .content(content)
                .build()
            ) \
            .build()

        try:
            response = await asyncio.to_thread(
                self._lark_client.im.v1.message.reply, request
            )
            if not response.success():
                logger.error(
                    "feishu reply failed: code=%d msg=%s",
                    response.code,
                    response.msg,
                )
        except Exception:
            logger.exception("feishu reply error")
