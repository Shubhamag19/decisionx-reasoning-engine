from __future__ import annotations

import asyncio
import json
from typing import AsyncGenerator

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse

from .llm_service import LLMService
from .models import SessionView, StartSessionRequest, StartSessionResponse
from .orchestrator import ReasoningOrchestrator
from .state_store import StateStore
from .tools import ToolRegistry


app = FastAPI(title="Resilient Reasoning Orchestrator", version="0.1.0")


async def get_state_store() -> StateStore:
    return StateStore()


async def get_orchestrator(
    store: StateStore = Depends(get_state_store),
) -> ReasoningOrchestrator:
    return ReasoningOrchestrator(store, LLMService(), ToolRegistry())


@app.post("/sessions", response_model=StartSessionResponse)
async def start_session(
    body: StartSessionRequest,
    orchestrator: ReasoningOrchestrator = Depends(get_orchestrator),
) -> StartSessionResponse:
    state = await orchestrator.start_session(body.query)
    return StartSessionResponse(session_id=state.session_id, status=state.status)


@app.get("/sessions/{session_id}", response_model=SessionView)
async def get_session(
    session_id: str,
    store: StateStore = Depends(get_state_store),
) -> SessionView:
    state = await store.get_session(session_id)
    if not state:
        raise HTTPException(status_code=404, detail="Session not found")
    history = await store.get_thinking_history(session_id)
    return SessionView(state=state, thinking_history=history)


@app.get("/sessions/{session_id}/stream")
async def stream_session(
    session_id: str,
    store: StateStore = Depends(get_state_store),
) -> StreamingResponse:
    state = await store.get_session(session_id)
    if not state:
        raise HTTPException(status_code=404, detail="Session not found")

    async def event_generator() -> AsyncGenerator[bytes, None]:
        # 1. Replay history
        history = await store.get_thinking_history(session_id)
        for msg in history:
            payload = json.dumps({"type": "thinking", "message": msg})
            yield f"data: {payload}\n\n".encode("utf-8")
            await asyncio.sleep(1.5)

        # Also send a snapshot of current status.
        snapshot = {
            "type": "status",
            "status": state.status,
            "current_step_index": state.current_step_index,
            "total_steps": len(state.steps),
            "final_answer": state.final_answer,
            "error": state.error,
        }
        yield f"data: {json.dumps(snapshot)}\n\n".encode("utf-8")

        # 2. Subscribe to live stream from Redis pub/sub.
        pubsub = await store.subscribe_thinking_channel(session_id)
        try:
            while True:
                message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=1.0)
                if message and message.get("type") == "message":
                    try:
                        data = json.loads(message["data"])
                    except json.JSONDecodeError:
                        continue
                    yield f"data: {json.dumps(data)}\n\n".encode("utf-8")

                # End stream if session has completed or failed.
                latest = await store.get_session(session_id)
                if latest and latest.status in {"COMPLETED", "FAILED"}:
                    break

                await asyncio.sleep(0.2)
        finally:
            await pubsub.close()

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )


@app.get("/health")
async def health() -> JSONResponse:
    return JSONResponse({"status": "ok"})

