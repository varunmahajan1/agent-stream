"""
SSE session queue manager.

Provides:
- ``SessionEventQueue``  — per-session pub/sub queue with multi-subscriber fan-out
- ``SSEManager``         — global registry keyed by session ID
"""

import asyncio
import json
import logging
from datetime import datetime, timezone
from typing import Dict, Optional

from .events import (
    AgentEvent,
    AgentSwitchEvent,
    AgentIntroEvent,
    ToolStartEvent,
    ToolDoneEvent,
)

logger = logging.getLogger(__name__)


class SessionEventQueue:
    """Per-session asyncio-based pub/sub queue for agent events.

    Multiple consumers can subscribe; each gets a private ``asyncio.Queue``
    that receives every emitted event. Dead/full subscriber queues are
    automatically removed on the next emit.

    Example::

        queue = SessionEventQueue("session-123")

        # Publisher side (agent loop)
        await queue.emit(ThinkingEvent(agent_name="coder", message="Writing file..."))

        # Consumer side (SSE endpoint)
        subscriber = queue.subscribe()
        async for event_dict in iter_events(subscriber):
            yield f"data: {json.dumps(event_dict)}\\n\\n"
    """

    def __init__(self, session_id: str, max_tool_history: int = 50) -> None:
        self.session_id = session_id
        self.max_tool_history = max_tool_history

        self._subscribers: set[asyncio.Queue] = set()
        self._current_agent: str = ""
        self._tool_history: list = []
        self._closed = False

    # ── Subscription ─────────────────────────────────────────────────────────

    def subscribe(self) -> asyncio.Queue:
        """Return a new subscriber queue. The first event is always ``connected``."""
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        self._subscribers.add(q)
        asyncio.create_task(self._send_connected(q))
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        """Remove a subscriber queue."""
        self._subscribers.discard(q)

    # ── Publishing ────────────────────────────────────────────────────────────

    async def emit(self, event: AgentEvent) -> None:
        """Broadcast an event to all active subscribers.

        Automatically sets ``session_id`` on the event and updates internal
        state (current agent, tool history).
        """
        if self._closed:
            return

        event.session_id = self.session_id
        payload = event.to_dict()

        # Update internal state for late-joining subscribers
        if isinstance(event, (AgentSwitchEvent,)):
            self._current_agent = event.to_name
        elif isinstance(event, AgentIntroEvent):
            self._current_agent = event.name
        elif isinstance(event, ToolStartEvent):
            self._current_agent = event.agent_name
        elif isinstance(event, ToolDoneEvent):
            self._tool_history.append({
                "id": event.tool_execution_id,
                "status": event.status,
                "result": event.result[:200],
            })
            self._tool_history = self._tool_history[-self.max_tool_history:]

        # Fan-out to subscribers; drop dead queues
        dead: set[asyncio.Queue] = set()
        for sub in self._subscribers:
            try:
                sub.put_nowait(payload)
            except asyncio.QueueFull:
                dead.add(sub)
                logger.debug("Dropped full subscriber queue for session %s", self.session_id)

        self._subscribers -= dead

    # ── State ─────────────────────────────────────────────────────────────────

    @property
    def current_agent(self) -> str:
        """Name of the agent currently active in this session."""
        return self._current_agent

    @property
    def tool_history(self) -> list:
        """Recent tool executions (last ``max_tool_history`` entries)."""
        return list(self._tool_history)

    def get_state(self) -> dict:
        """Snapshot of session state useful for replaying to new subscribers."""
        return {
            "currentAgent": self._current_agent,
            "toolHistory": self._tool_history,
        }

    # ── Lifecycle ─────────────────────────────────────────────────────────────

    def close(self) -> None:
        """Mark queue as closed and drop all subscribers."""
        self._closed = True
        self._subscribers.clear()

    # ── Helpers ───────────────────────────────────────────────────────────────

    async def _send_connected(self, q: asyncio.Queue) -> None:
        await q.put({
            "type": "connected",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "sessionId": self.session_id,
        })


class SSEManager:
    """Global registry of :class:`SessionEventQueue` instances.

    Thread-safe (uses an asyncio lock). Create one instance per application.

    Example (FastAPI)::

        from agent_stream import SSEManager
        from fastapi.responses import StreamingResponse

        manager = SSEManager()

        @app.get("/sessions/{session_id}/events")
        async def stream_events(session_id: str):
            queue = await manager.get_or_create(session_id)
            subscriber = queue.subscribe()

            async def generate():
                while True:
                    event = await asyncio.wait_for(subscriber.get(), timeout=30)
                    yield f"data: {json.dumps(event)}\\n\\n"

            return StreamingResponse(generate(), media_type="text/event-stream")
    """

    def __init__(self) -> None:
        self._queues: Dict[str, SessionEventQueue] = {}
        self._lock = asyncio.Lock()

    async def get_or_create(self, session_id: str) -> SessionEventQueue:
        """Return the queue for ``session_id``, creating it if needed."""
        async with self._lock:
            if session_id not in self._queues:
                self._queues[session_id] = SessionEventQueue(session_id)
            return self._queues[session_id]

    async def get(self, session_id: str) -> Optional[SessionEventQueue]:
        """Return the queue for ``session_id`` if it exists, else ``None``."""
        async with self._lock:
            return self._queues.get(session_id)

    async def remove(self, session_id: str) -> None:
        """Close and remove a session queue."""
        async with self._lock:
            if session_id in self._queues:
                self._queues[session_id].close()
                del self._queues[session_id]

    async def emit(self, session_id: str, event: AgentEvent) -> None:
        """Emit an event directly to a session (no-op if session not found)."""
        q = await self.get(session_id)
        if q:
            await q.emit(event)

    async def get_state(self, session_id: str) -> Optional[dict]:
        """Return current state for a session (agent name, tool history)."""
        q = await self.get(session_id)
        return q.get_state() if q else None

    @property
    def active_sessions(self) -> list[str]:
        """List of currently active session IDs."""
        return list(self._queues.keys())
