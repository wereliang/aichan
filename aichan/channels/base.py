from __future__ import annotations

from abc import ABC, abstractmethod

from aichan.models import ChannelType


class ChannelAdapter(ABC):
    @abstractmethod
    async def start(self) -> None:
        """Start the channel connection (WebSocket, long polling, etc.)."""
        ...

    @abstractmethod
    async def stop(self) -> None:
        """Stop the channel connection and clean up resources."""
        ...

    @property
    @abstractmethod
    def channel_id(self) -> str: ...

    @property
    @abstractmethod
    def channel_type(self) -> ChannelType: ...
