from __future__ import annotations

from datetime import datetime
from enum import Enum

from pydantic import BaseModel


class ChannelType(str, Enum):
    WECOM = "wecom"
    DINGTALK = "dingtalk"
    FEISHU = "feishu"


class MessageType(str, Enum):
    TEXT = "text"
    IMAGE = "image"


class StandardMessage(BaseModel):
    channel_type: ChannelType
    channel_id: str
    user_id: str
    content: str
    msg_type: MessageType = MessageType.TEXT
    raw_msg_id: str
    images: list[str] = []
    model: str | None = None


class AgentResponse(BaseModel):
    content: str
    session_id: str


class SessionInfo(BaseModel):
    channel_type: ChannelType
    channel_id: str
    user_id: str
    agent_session_id: str
    created_at: datetime
    updated_at: datetime
