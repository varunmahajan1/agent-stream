"""
Typed event definitions for multi-agent SSE streaming.

All events:
- Serialise to plain dicts via ``to_dict()`` for SSE/JSON transport
- Auto-timestamp on creation
- Carry a ``session_id`` set by the queue at emit time
"""

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, ClassVar, Dict, List, Optional


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


# ── Base ──────────────────────────────────────────────────────────────────────

@dataclass
class AgentEvent:
    """Base class for all agent events."""

    #: Marks the single terminal event of a stream. Only ``StreamEndEvent``
    #: sets this ``True`` — it lets clients/middleware detect the finalizer
    #: generically without matching on ``type``. See ``StreamEndEvent``.
    terminal: ClassVar[bool] = False

    type: str = ""
    timestamp: str = field(default_factory=_now)
    session_id: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "type": self.type,
            "timestamp": self.timestamp,
            "sessionId": self.session_id,
            "terminal": self.terminal,
        }


# ── Agent lifecycle ───────────────────────────────────────────────────────────

@dataclass
class AgentSwitchEvent(AgentEvent):
    """Emitted when one agent hands off work to another.

    Example use: orchestrator → coder when a file-write task starts.
    """
    from_name: str = ""
    from_capability: str = ""
    to_name: str = ""
    to_capability: str = ""
    reason: str = ""
    task: str = ""

    def __post_init__(self):
        self.type = "agent_switch"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "from": {"name": self.from_name, "capability": self.from_capability},
            "to": {"name": self.to_name, "capability": self.to_capability},
            "reason": self.reason,
            "task": self.task,
        })
        return d


@dataclass
class AgentIntroEvent(AgentEvent):
    """Emitted when an agent introduces itself at the start of its turn."""
    name: str = ""
    capability: str = ""
    greeting: str = ""
    task_description: str = ""

    def __post_init__(self):
        self.type = "agent_intro"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "name": self.name,
            "capability": self.capability,
            "greeting": self.greeting,
            "taskDescription": self.task_description,
        })
        return d


@dataclass
class AgentStartedEvent(AgentEvent):
    """Emitted when an agent starts working on a specific task."""
    name: str = ""
    task: str = ""

    def __post_init__(self):
        self.type = "agent_started"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"name": self.name, "task": self.task})
        return d


@dataclass
class AgentMessageEvent(AgentEvent):
    """Emitted when one agent sends a message to another (inter-agent comms)."""
    from_name: str = ""
    to_name: str = ""
    message: str = ""

    def __post_init__(self):
        self.type = "agent_message"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"from": self.from_name, "to": self.to_name, "message": self.message})
        return d


# ── Thinking ──────────────────────────────────────────────────────────────────

@dataclass
class ThinkingEvent(AgentEvent):
    """Emitted during agent reasoning phases for UI progress indicators.

    ``phase`` should be one of: planning, analyzing, executing, verifying, idle.
    """
    agent_name: str = ""
    message: str = ""
    phase: str = "planning"

    def __post_init__(self):
        self.type = "thinking"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"agentName": self.agent_name, "message": self.message, "phase": self.phase})
        return d


# ── Tool execution ────────────────────────────────────────────────────────────

@dataclass
class ToolStartEvent(AgentEvent):
    """Emitted when a tool call begins."""
    tool_execution_id: str = ""
    tool_name: str = ""
    args: Dict[str, Any] = field(default_factory=dict)
    agent_name: str = ""
    narration: str = ""

    def __post_init__(self):
        self.type = "tool_start"
        if not self.tool_execution_id:
            self.tool_execution_id = f"tool-{uuid.uuid4().hex[:8]}"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "toolExecutionId": self.tool_execution_id,
            "toolName": self.tool_name,
            "args": self.args,
            "agentName": self.agent_name,
            "narration": self.narration,
        })
        return d


@dataclass
class ToolDoneEvent(AgentEvent):
    """Emitted when a tool call completes (success or failure)."""
    tool_execution_id: str = ""
    result: str = ""
    status: str = "completed"   # "completed" | "failed"
    duration_ms: int = 0
    error: Optional[str] = None

    def __post_init__(self):
        self.type = "tool_done"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "toolExecutionId": self.tool_execution_id,
            "result": self.result,
            "status": self.status,
            "durationMs": self.duration_ms,
        })
        if self.error:
            d["error"] = self.error
        return d


# ── Response streaming ────────────────────────────────────────────────────────

@dataclass
class ResponseChunkEvent(AgentEvent):
    """Emitted for each text chunk during streaming response generation."""
    agent_name: str = ""
    chunk: str = ""
    is_first: bool = False
    is_last: bool = False

    def __post_init__(self):
        self.type = "response_chunk"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "agentName": self.agent_name,
            "chunk": self.chunk,
            "isFirst": self.is_first,
            "isLast": self.is_last,
        })
        return d


@dataclass
class ResponseCompleteEvent(AgentEvent):
    """Emitted when the agent's full response is ready."""
    agent_name: str = ""
    content: str = ""
    summary: str = ""
    tool_executions: List[Any] = field(default_factory=list)

    def __post_init__(self):
        self.type = "response_complete"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "agentName": self.agent_name,
            "content": self.content,
            "summary": self.summary,
            "toolExecutions": self.tool_executions,
        })
        return d


# ── Plan lifecycle ────────────────────────────────────────────────────────────

@dataclass
class FormRequestEvent(AgentEvent):
    """Emitted when an agent needs structured input from the user."""
    form_id: str = ""
    agent_name: str = ""
    message: str = ""
    fields: List[Dict[str, Any]] = field(default_factory=list)

    def __post_init__(self):
        self.type = "form_request"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "formId": self.form_id,
            "agentName": self.agent_name,
            "message": self.message,
            "fields": self.fields,
        })
        return d


@dataclass
class FormSubmitEvent(AgentEvent):
    """Emitted when the user submits form answers."""
    form_id: str = ""
    answers: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        self.type = "form_submit"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"formId": self.form_id, "answers": self.answers})
        return d


@dataclass
class PlanReadyEvent(AgentEvent):
    """Emitted when a plan is ready for user review."""
    agent_name: str = ""
    plan: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        self.type = "plan_ready"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"agentName": self.agent_name, "plan": self.plan})
        return d


@dataclass
class PlanApprovedEvent(AgentEvent):
    """Emitted when a plan is approved."""
    by: str = "user"

    def __post_init__(self):
        self.type = "plan_approved"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"by": self.by})
        return d


@dataclass
class PlanRejectedEvent(AgentEvent):
    """Emitted when a plan is rejected."""
    by: str = "user"
    reason: str = ""

    def __post_init__(self):
        self.type = "plan_rejected"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"by": self.by, "reason": self.reason})
        return d


# ── Kanban / task tracking ────────────────────────────────────────────────────

@dataclass
class TaskStatusChangeEvent(AgentEvent):
    """Emitted when a task changes status (useful for Kanban-style UIs)."""
    task_id: str = ""
    from_status: str = ""
    to_status: str = ""
    by: str = ""

    def __post_init__(self):
        self.type = "task_status_change"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "taskId": self.task_id,
            "from": self.from_status,
            "to": self.to_status,
            "by": self.by,
        })
        return d


# ── File operations ───────────────────────────────────────────────────────────

@dataclass
class FileEvent(AgentEvent):
    """Emitted when a file is created, updated, or deleted by an agent."""
    agent_name: str = ""
    path: str = ""
    operation: str = "created"  # "created" | "updated" | "deleted"

    def __post_init__(self):
        self.type = f"file_{self.operation}"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"agentName": self.agent_name, "path": self.path, "operation": self.operation})
        return d


# ── Utility ───────────────────────────────────────────────────────────────────

@dataclass
class ErrorEvent(AgentEvent):
    """Emitted on errors during agent execution."""
    severity: str = "error"     # "warning" | "error" | "fatal"
    message: str = ""
    details: str = ""
    retryable: bool = True

    def __post_init__(self):
        self.type = "error"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({
            "severity": self.severity,
            "message": self.message,
            "retryable": self.retryable,
        })
        if self.details:
            d["details"] = self.details
        return d


@dataclass
class PingEvent(AgentEvent):
    """Keepalive ping to prevent SSE connection timeouts."""
    def __post_init__(self):
        self.type = "ping"


# ── Terminal ──────────────────────────────────────────────────────────────────

@dataclass
class StreamEndEvent(AgentEvent):
    """The single terminal event that ends every stream.

    Clients finalize on exactly this event — never on ``ErrorEvent``. An error
    is content, not an ending; a stream that errored still ends with a
    ``StreamEndEvent`` carrying ``status="error"``. See the "terminal-event
    guarantee" section in the README.

    ``status`` is one of: ``complete`` (clean finish), ``error`` (finished
    because of a failure), ``aborted`` (torn down without a proper terminal).
    """
    terminal: ClassVar[bool] = True

    status: str = "complete"    # "complete" | "error" | "aborted"
    reason: Optional[str] = None

    def __post_init__(self):
        self.type = "stream_end"

    def to_dict(self) -> Dict[str, Any]:
        d = super().to_dict()
        d.update({"status": self.status})
        if self.reason:
            d["reason"] = self.reason
        return d
