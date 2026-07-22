"""
agent-stream — Typed SSE event system for multi-agent orchestration.

Usage:
    from agent_stream import SSEManager, AgentSwitchEvent, ToolStartEvent

    manager = SSEManager()
    queue = await manager.get_or_create(session_id)
    await queue.emit(AgentSwitchEvent(from_name="orchestrator", to_name="coder", reason="write files"))
"""

from .events import (
    AgentEvent,
    AgentSwitchEvent,
    AgentIntroEvent,
    ThinkingEvent,
    ToolStartEvent,
    ToolDoneEvent,
    ResponseChunkEvent,
    ResponseCompleteEvent,
    ErrorEvent,
    PingEvent,
    FormRequestEvent,
    FormSubmitEvent,
    PlanReadyEvent,
    PlanApprovedEvent,
    PlanRejectedEvent,
    AgentStartedEvent,
    TaskStatusChangeEvent,
    FileEvent,
    AgentMessageEvent,
    StreamEndEvent,
)
from .manager import SSEManager, SessionEventQueue

__all__ = [
    # Events
    "AgentEvent",
    "AgentSwitchEvent",
    "AgentIntroEvent",
    "ThinkingEvent",
    "ToolStartEvent",
    "ToolDoneEvent",
    "ResponseChunkEvent",
    "ResponseCompleteEvent",
    "ErrorEvent",
    "PingEvent",
    "FormRequestEvent",
    "FormSubmitEvent",
    "PlanReadyEvent",
    "PlanApprovedEvent",
    "PlanRejectedEvent",
    "AgentStartedEvent",
    "TaskStatusChangeEvent",
    "FileEvent",
    "AgentMessageEvent",
    "StreamEndEvent",
    # Manager
    "SSEManager",
    "SessionEventQueue",
]

__version__ = "0.2.0"
