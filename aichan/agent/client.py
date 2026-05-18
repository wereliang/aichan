from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass

import httpx

from aichan.config import AgentConfig
from aichan.models import AgentResponse

logger = logging.getLogger(__name__)


class AgentError(Exception):
    pass


@dataclass
class StreamChunk:
    delta: str
    session_id: str
    reasoning: str = ""


class AgentClient:
    def __init__(self, http_client: httpx.AsyncClient, cfg: AgentConfig) -> None:
        self._http = http_client
        self._cfg = cfg

    async def chat(
        self,
        user_message: str,
        session_id: str | None = None,
        model: str | None = None,
        images: list[str] | None = None,
    ) -> AgentResponse:
        logger.info("chat request session_id=%s", session_id)
        headers, payload = self._build_request(user_message, session_id, model, stream=False, images=images)

        try:
            return await self._chat_non_stream(headers, payload)
        except httpx.HTTPStatusError as exc:
            raise AgentError(
                f"agent returned {exc.response.status_code}: {exc.response.text}"
            ) from exc
        except httpx.TimeoutException as exc:
            raise AgentError("agent request timed out") from exc

    async def chat_stream(
        self,
        user_message: str,
        session_id: str | None = None,
        model: str | None = None,
        images: list[str] | None = None,
    ) -> AsyncIterator[StreamChunk]:
        logger.info("chat_stream request session_id=%s", session_id)
        headers, payload = self._build_request(user_message, session_id, model, stream=True, images=images)

        try:
            async with self._http.stream(
                "POST",
                f"{self._cfg.base_url}/v1/chat/completions",
                headers=headers,
                json=payload,
                timeout=self._cfg.timeout,
            ) as resp:
                resp.raise_for_status()
                resp_session_id = resp.headers.get("x-session-id", "")
                logger.info("chat_stream response session_id=%s", resp_session_id)
                async for line in resp.aiter_lines():
                    if not line.startswith("data: "):
                        continue
                    data = line[6:]
                    if data == "[DONE]":
                        break
                    chunk = json.loads(data)
                    delta = chunk["choices"][0].get("delta", {})
                    content = delta.get("content", "")
                    reasoning = delta.get("reasoning_content", "")
                    if content or reasoning:
                        yield StreamChunk(
                            delta=content,
                            session_id=resp_session_id,
                            reasoning=reasoning,
                        )
        except httpx.HTTPStatusError as exc:
            try:
                body = await exc.response.aread()
                detail = body.decode(errors="replace")
            except Exception:
                detail = ""
            raise AgentError(
                f"agent returned {exc.response.status_code}: {detail}"
            ) from exc
        except httpx.TimeoutException as exc:
            raise AgentError("agent request timed out") from exc

    def _build_request(
        self,
        user_message: str,
        session_id: str | None,
        model: str | None,
        stream: bool,
        images: list[str] | None = None,
    ) -> tuple[dict[str, str], dict]:
        headers: dict[str, str] = {
            "Authorization": f"Bearer {self._cfg.api_key}",
            "Content-Type": "application/json",
        }
        if session_id:
            headers["X-Session-Id"] = session_id

        if images:
            content_parts: list[dict] = [
                {"type": "image_url", "image_url": {"url": img}}
                for img in images
            ]
            if user_message:
                content_parts.append({"type": "text", "text": user_message})
            content: str | list[dict] = content_parts
        else:
            content = user_message

        payload = {
            "model": model or self._cfg.model,
            "messages": [{"role": "user", "content": content}],
            "stream": stream,
        }
        return headers, payload

    async def _chat_non_stream(
        self,
        headers: dict[str, str],
        payload: dict,
    ) -> AgentResponse:
        resp = await self._http.post(
            f"{self._cfg.base_url}/v1/chat/completions",
            headers=headers,
            json=payload,
            timeout=self._cfg.timeout,
        )
        resp.raise_for_status()
        body = resp.json()
        content = body["choices"][0]["message"]["content"]
        returned_session_id = resp.headers.get("x-session-id", "")
        logger.info("chat response session_id=%s", returned_session_id)
        return AgentResponse(content=content, session_id=returned_session_id)
