from __future__ import annotations

from datetime import datetime, timezone

import aiosqlite

from aichan.models import ChannelType, SessionInfo
from aichan.session.base import SessionStore

_CREATE_TABLE = """
CREATE TABLE IF NOT EXISTS sessions (
    channel_type TEXT NOT NULL,
    channel_id   TEXT NOT NULL,
    user_id      TEXT NOT NULL,
    agent_session_id TEXT NOT NULL,
    created_at   TEXT NOT NULL,
    updated_at   TEXT NOT NULL,
    PRIMARY KEY (channel_type, channel_id, user_id)
)
"""


class SQLiteSessionStore(SessionStore):
    def __init__(self, db: aiosqlite.Connection, ttl_seconds: int) -> None:
        self._db = db
        self._ttl = ttl_seconds

    @classmethod
    async def create(cls, path: str, ttl_seconds: int) -> SQLiteSessionStore:
        db = await aiosqlite.connect(path)
        await db.execute("PRAGMA journal_mode=WAL")
        await db.execute(_CREATE_TABLE)
        await db.commit()
        return cls(db, ttl_seconds)

    async def get(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> SessionInfo | None:
        cursor = await self._db.execute(
            "SELECT agent_session_id, created_at, updated_at "
            "FROM sessions WHERE channel_type=? AND channel_id=? AND user_id=?",
            (channel_type.value, channel_id, user_id),
        )
        row = await cursor.fetchone()
        if row is None:
            return None

        updated_at = datetime.fromisoformat(row[2])
        elapsed = (datetime.now(timezone.utc) - updated_at).total_seconds()
        if elapsed > self._ttl:
            await self.delete(channel_type, channel_id, user_id)
            return None

        now = datetime.now(timezone.utc)
        await self._db.execute(
            "UPDATE sessions SET updated_at=? "
            "WHERE channel_type=? AND channel_id=? AND user_id=?",
            (now.isoformat(), channel_type.value, channel_id, user_id),
        )
        await self._db.commit()

        return SessionInfo(
            channel_type=channel_type,
            channel_id=channel_id,
            user_id=user_id,
            agent_session_id=row[0],
            created_at=datetime.fromisoformat(row[1]),
            updated_at=now,
        )

    async def create_or_update(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
        agent_session_id: str,
    ) -> SessionInfo:
        now = datetime.now(timezone.utc)
        await self._db.execute(
            "INSERT OR REPLACE INTO sessions "
            "(channel_type, channel_id, user_id, agent_session_id, created_at, updated_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (
                channel_type.value,
                channel_id,
                user_id,
                agent_session_id,
                now.isoformat(),
                now.isoformat(),
            ),
        )
        await self._db.commit()
        return SessionInfo(
            channel_type=channel_type,
            channel_id=channel_id,
            user_id=user_id,
            agent_session_id=agent_session_id,
            created_at=now,
            updated_at=now,
        )

    async def delete(
        self,
        channel_type: ChannelType,
        channel_id: str,
        user_id: str,
    ) -> None:
        await self._db.execute(
            "DELETE FROM sessions WHERE channel_type=? AND channel_id=? AND user_id=?",
            (channel_type.value, channel_id, user_id),
        )
        await self._db.commit()

    async def close(self) -> None:
        await self._db.close()
