from __future__ import annotations

import json
import time
from typing import List, Optional

import redis.asyncio as redis

from .models import SessionState, SessionStatus, Step


SESSION_KEY = "session:{session_id}"
THINKING_LIST_KEY = "session:{session_id}:thinking"
THINKING_CHANNEL = "session:{session_id}:thinking_stream"


class StateStore:
    """
    Thin abstraction over Redis for reasoning session state.
    """

    def __init__(self, redis_url: str = "redis://redis:6379/0") -> None:
        self._redis = redis.from_url(redis_url, decode_responses=True)

    async def create_session(self, session_id: str, query: str) -> SessionState:
        now = time.time()
        state = SessionState(
            session_id=session_id,
            query=query,
            status=SessionStatus.PLANNING,
            steps=[],
            current_step_index=0,
            created_at=now,
            updated_at=now,
        )
        await self._redis.set(SESSION_KEY.format(session_id=session_id), state.model_dump_json())
        return state

    async def save_session(self, state: SessionState) -> None:
        state.updated_at = time.time()
        await self._redis.set(
            SESSION_KEY.format(session_id=state.session_id), state.model_dump_json()
        )

    async def get_session(self, session_id: str) -> Optional[SessionState]:
        raw = await self._redis.get(SESSION_KEY.format(session_id=session_id))
        if not raw:
            return None
        data = json.loads(raw)
        # Pydantic v2: parse_obj via model_validate
        return SessionState.model_validate(data)

    async def append_thinking(self, session_id: str, message: str) -> None:
        key = THINKING_LIST_KEY.format(session_id=session_id)
        await self._redis.rpush(key, message)
        await self._redis.publish(
            THINKING_CHANNEL.format(session_id=session_id),
            json.dumps({"type": "thinking", "message": message}),
        )

    async def get_thinking_history(self, session_id: str) -> List[str]:
        key = THINKING_LIST_KEY.format(session_id=session_id)
        res = await self._redis.lrange(key, 0, -1)
        return res or []

    async def publish_status(self, session_id: str, state: SessionState) -> None:
        await self._redis.publish(
            THINKING_CHANNEL.format(session_id=session_id),
            json.dumps(
                {
                    "type": "status",
                    "status": state.status,
                    "current_step_index": state.current_step_index,
                    "total_steps": len(state.steps),
                    "final_answer": state.final_answer,
                    "error": state.error,
                }
            ),
        )

    async def subscribe_thinking_channel(self, session_id: str):
        """
        Returns a PubSub object subscribed to the thinking channel for this session.
        Caller is responsible for closing it.
        """
        channel = THINKING_CHANNEL.format(session_id=session_id)
        pubsub = self._redis.pubsub()
        await pubsub.subscribe(channel)
        return pubsub

