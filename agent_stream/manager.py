"""
SSE session queue manager.

Provides:
- ``SessionEventQueue``  — per-session pub/sub queue with multi-subscriber fan-out
- ``SSEManager``         — global registry keyed by session ID
"""

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Callable, Dict, Optional

from .events import (
    AgentEvent,
    AgentSwitchEvent,
    AgentIntroEvent,
    ToolStartEvent,
    ToolDoneEvent,
    ErrorEvent,
    StreamEndEvent,
)

logger = logging.getLogger(__name__)

#: Callback invoked on a contract violation (see ``SessionEventQueue``). Receives
#: the offending event: the dropped post-finish event, or the synthetic
#: ``StreamEndEvent(status="aborted")`` emitted when a queue is torn down without
#: a terminal event.
ViolationHook = Callable[[AgentEvent], None]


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

    def __init__(
        self,
        session_id: str,
        max_tool_history: int = 50,
        on_violation: Optional[ViolationHook] = None,
    ) -> None:
        self.session_id = session_id
        self.max_tool_history = max_tool_history
        #: Called on a contract violation (emit-after-finish, or teardown
        #: without a terminal event). Overridable at any time.
        self.on_violation = on_violation

        self._subscribers: set[asyncio.Queue] = set()
        self._current_agent: str = ""
        self._tool_history: list = []
        self._closed = False
        self._finished = False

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

        Emitting after :meth:`finish` is a contract violation: the event is
        dropped, a warning is logged, and :attr:`on_violation` is invoked.
        """
        if self._closed:
            return
        if self._finished:
            logger.warning(
                "Emit-after-finish on session %s: dropping %s event",
                self.session_id, getattr(event, "type", "?"),
            )
            self._invoke_violation(event)
            return

        self._dispatch(event)

    async def finish(self, status: str = "complete", reason: Optional[str] = None) -> None:
        """Emit the single terminal ``StreamEndEvent`` for this stream.

        Idempotent: the first call emits exactly one terminal event and records
        the finished state; subsequent calls (and calls after close) are no-ops
        and never raise. After this, further :meth:`emit` calls are dropped as
        contract violations.
        """
        if self._finished or self._closed:
            return
        self._finished = True
        self._dispatch(StreamEndEvent(status=status, reason=reason))

    @property
    def is_finished(self) -> bool:
        """True once a terminal ``StreamEndEvent`` has been emitted."""
        return self._finished

    def _dispatch(self, event: AgentEvent) -> None:
        """Stamp, serialise, update state, and fan out to subscribers."""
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

    def _invoke_violation(self, event: AgentEvent) -> None:
        """Invoke the ``on_violation`` hook, tolerating sync or async callbacks."""
        if self.on_violation is None:
            return
        try:
            result = self.on_violation(event)
            if asyncio.iscoroutine(result):
                asyncio.ensure_future(result)
        except Exception:   # pragma: no cover - callback misbehaviour must not break the stream
            logger.exception("on_violation callback raised for session %s", self.session_id)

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
        """Tear down the queue, guaranteeing a terminal event first.

        If the stream was never :meth:`finish`-ed, this auto-emits a
        ``StreamEndEvent(status="aborted")`` to every subscriber before dropping
        them and invokes :attr:`on_violation`. No subscriber ever sees a stream
        end without a terminal event. Idempotent.
        """
        if self._closed:
            return
        if not self._finished:
            self._finished = True
            abort = StreamEndEvent(status="aborted", reason="closed without terminal event")
            self._dispatch(abort)
            logger.warning(
                "Session %s closed without a terminal event; auto-aborting", self.session_id
            )
            self._invoke_violation(abort)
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
        """Close and remove a session queue.

        Closing enforces the terminal-event guarantee: if the queue was never
        finished, subscribers receive an auto-emitted ``StreamEndEvent``
        (``status="aborted"``) before teardown.
        """
        async with self._lock:
            if session_id in self._queues:
                self._queues[session_id].close()
                del self._queues[session_id]

    #: Alias for :meth:`remove` — reads better at cleanup call sites.
    close = remove

    @asynccontextmanager
    async def session(self, session_id: str):
        """Scope a session so the terminal-event guarantee is structural.

        On clean exit, emits ``finish("complete")`` if the block did not already
        finish. On exception, emits an ``ErrorEvent`` (error is content) followed
        by ``finish("error", reason=str(exc))``, then re-raises. Either way the
        stream ends with exactly one ``StreamEndEvent``.

        Example::

            async with manager.session(session_id) as queue:
                await queue.emit(AgentStartedEvent(name="coder", task="build"))
                ...   # any exception here still yields a terminal event
        """
        queue = await self.get_or_create(session_id)
        try:
            yield queue
        except Exception as exc:
            await queue.emit(ErrorEvent(severity="fatal", message=str(exc)))
            await queue.finish(status="error", reason=str(exc))
            raise
        else:
            await queue.finish(status="complete")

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
