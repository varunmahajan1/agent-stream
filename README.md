# agent-stream

**Typed SSE event system for multi-agent orchestration.**

Real-time streaming of agent handoffs, tool executions, thinking phases, and response chunks — with zero framework dependencies.

```bash
pip install agent-stream
```

---

## Why

Multi-agent systems produce rich runtime signals: one agent hands off to another, a tool starts executing, the model is "thinking". Without a standard event model, every project invents its own JSON schema and fan-out logic.

`agent-stream` gives you:
- **Typed events** — dataclasses for every meaningful agent lifecycle moment
- **SSE-ready** — each event serialises to a plain dict via `.to_dict()`
- **Multi-subscriber fan-out** — one session queue, many connected clients
- **Zero config** — just asyncio, no Redis, no message broker

---

## Quickstart

```python
from agent_stream import SSEManager, AgentSwitchEvent, ToolStartEvent, ToolDoneEvent

manager = SSEManager()

# In your agent loop (publisher)
async def run_agent_step(session_id: str):
    queue = await manager.get_or_create(session_id)

    await queue.emit(AgentSwitchEvent(
        from_name="orchestrator",
        to_name="coder",
        reason="Writing files",
        task="Create index.html",
    ))

    await queue.emit(ToolStartEvent(
        tool_name="write_file",
        args={"path": "index.html"},
        agent_name="coder",
        narration="Creating index.html...",
    ))

    # ... execute tool ...

    await queue.emit(ToolDoneEvent(
        tool_execution_id="tool-abc123",
        result="File written successfully",
        status="completed",
        duration_ms=42,
    ))
```

```python
# In your SSE endpoint (FastAPI example)
from fastapi import FastAPI
from fastapi.responses import StreamingResponse
import asyncio
import json

app = FastAPI()

@app.get("/sessions/{session_id}/events")
async def stream_events(session_id: str):
    queue = await manager.get_or_create(session_id)
    subscriber = queue.subscribe()

    async def generate():
        try:
            while True:
                try:
                    event = await asyncio.wait_for(subscriber.get(), timeout=30.0)
                    yield f"data: {json.dumps(event)}\n\n"
                except asyncio.TimeoutError:
                    # Keepalive ping
                    from agent_stream import PingEvent
                    ping = PingEvent()
                    ping.session_id = session_id
                    yield f"data: {json.dumps(ping.to_dict())}\n\n"
        except asyncio.CancelledError:
            queue.unsubscribe(subscriber)
            raise

    return StreamingResponse(generate(), media_type="text/event-stream")
```

---

## Event Reference

### Agent Lifecycle

| Event | When to emit |
|---|---|
| `AgentSwitchEvent` | One agent hands off work to another |
| `AgentIntroEvent` | An agent starts its turn (for display in UI) |
| `AgentStartedEvent` | An agent begins working on a specific task |
| `AgentMessageEvent` | Inter-agent communication |

### Tool Execution

| Event | When to emit |
|---|---|
| `ToolStartEvent` | Before executing a tool call |
| `ToolDoneEvent` | After a tool call completes (success or failure) |

### Response Streaming

| Event | When to emit |
|---|---|
| `ThinkingEvent` | While the model is reasoning (for spinners) |
| `ResponseChunkEvent` | Each text chunk during streaming generation |
| `ResponseCompleteEvent` | When the full response is ready |

### Plan Lifecycle

| Event | When to emit |
|---|---|
| `FormRequestEvent` | Agent needs structured input from user |
| `FormSubmitEvent` | User submits a form |
| `PlanReadyEvent` | A plan is ready for review |
| `PlanApprovedEvent` | User approves the plan |
| `PlanRejectedEvent` | User rejects the plan |

### Other

| Event | When to emit |
|---|---|
| `TaskStatusChangeEvent` | Task moves between status columns (Kanban) |
| `FileEvent` | File created, updated, or deleted by an agent |
| `ErrorEvent` | Error during agent execution |
| `PingEvent` | SSE keepalive (30s timeout prevention) |

---

## All events have the same base shape

```json
{
  "type": "agent_switch",
  "timestamp": "2024-01-15T10:30:00.000Z",
  "sessionId": "session-abc123",
  ...event-specific fields...
}
```

---

## SSEManager API

```python
manager = SSEManager()

# Get or create a queue for a session
queue = await manager.get_or_create(session_id)

# Emit directly via manager (convenience)
await manager.emit(session_id, event)

# Get current state (useful for reconnecting clients)
state = await manager.get_state(session_id)
# Returns: {"currentAgent": "coder", "toolHistory": [...]}

# Clean up when session ends
await manager.remove(session_id)

# Inspect active sessions
print(manager.active_sessions)
```

## SessionEventQueue API

```python
# Subscribe (returns an asyncio.Queue)
subscriber = queue.subscribe()

# Unsubscribe when client disconnects
queue.unsubscribe(subscriber)

# Inspect state
print(queue.current_agent)
print(queue.tool_history)   # Last 50 tool executions

# Close (signals all subscribers to stop)
queue.close()
```

---

## Frontend consumption (JavaScript)

```javascript
const source = new EventSource(`/sessions/${sessionId}/events`);

source.addEventListener('message', (e) => {
  const event = JSON.parse(e.data);

  switch (event.type) {
    case 'agent_switch':
      showAgentTransition(event.from.name, event.to.name);
      break;
    case 'tool_start':
      showToolRunning(event.toolName, event.narration);
      break;
    case 'tool_done':
      showToolComplete(event.toolExecutionId, event.status);
      break;
    case 'response_chunk':
      appendChunk(event.chunk);
      break;
    case 'response_complete':
      finalizeResponse(event.content);
      break;
    case 'ping':
      // keepalive — no action needed
      break;
  }
});
```

---

## License

MIT
