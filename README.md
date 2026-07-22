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
- **Terminal-event guarantee** — every stream ends with exactly one `StreamEndEvent`, on every code path (see below)

---

## The terminal-event guarantee

The worst streaming bug class in production agents is a stream that ends **without a terminal event**. The agent loop throws, or the process is cancelled, or a subscriber queue is torn down — and the client just stops receiving events. The UI spinner never resolves. The user stares at "Agent is thinking…" forever and assumes it hung. There's nothing in the event log that says "this is the end", so the frontend has no way to know the difference between *still working* and *dead*.

`agent-stream` makes that bug structurally impossible.

**The rule: an error is not an ending.** Every stream terminates with exactly one dedicated `StreamEndEvent`, and nothing else finalizes the stream. An `ErrorEvent` is **content** — it tells the user what went wrong — but the stream is still open until a `StreamEndEvent` arrives. This separation is deliberate: an agent can emit an error, recover, and keep streaming; only `StreamEndEvent` means "stop waiting."

Every code path is covered:

- **Clean finish** → `StreamEndEvent(status="complete")`
- **Failure** → an `ErrorEvent` (content) followed by `StreamEndEvent(status="error", reason=...)`
- **Torn down without finishing** → the manager auto-emits `StreamEndEvent(status="aborted", reason="closed without terminal event")` before dropping subscribers

The `terminal: ClassVar[bool]` flag (True only on `StreamEndEvent`) lets clients and middleware detect the finalizer generically, without hard-coding `type == "stream_end"`.

### Making it structural

The `finish()` method emits the terminal event exactly once and is idempotent — call it as many times as you like, from as many paths as you like:

```python
queue = await manager.get_or_create(session_id)
await queue.emit(ResponseCompleteEvent(agent_name="coder", content="Done."))
await queue.finish(status="complete")     # emits StreamEndEvent, records finished state
await queue.finish()                       # no-op, never raises

# Emitting after finish is a contract violation: dropped + logged + on_violation hook
await queue.emit(ThinkingEvent(...))       # dropped
```

The cleanest way to get the guarantee for free is `manager.session(...)`, which finalizes the stream whether the block returns or raises:

```python
async with manager.session(session_id) as queue:
    await queue.emit(AgentStartedEvent(name="coder", task="Build the feature"))
    await do_work(queue)          # if this raises, the client STILL gets a terminal event
    await queue.emit(ResponseCompleteEvent(agent_name="coder", content="Done."))
# clean exit → finish("complete"); exception → ErrorEvent + finish("error", ...) + re-raise
```

Even if you bypass all of that and just `close()` / `remove()` a session that never finished, subscribers still receive a `StreamEndEvent(status="aborted")` before teardown. **No subscriber ever sees a stream end without a terminal event.**

### Client-side rule

On the frontend, do exactly two things:

1. **Finalize the UI on the terminal event** — resolve the spinner, mark the turn done. Branch on `event.terminal` (or `event.type === "stream_end"`) and read `event.status` to show success / error / aborted.
2. **Treat `ErrorEvent` as content** — render it, but keep the stream open. Do **not** finalize on an error.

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
| `ErrorEvent` | Error during agent execution — **content, not a finalizer** |
| `StreamEndEvent` | **The terminal event** — ends the stream exactly once (`complete` / `error` / `aborted`) |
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

# Scope a session so the terminal-event guarantee is structural:
# clean exit → finish("complete"); exception → ErrorEvent + finish("error") + re-raise
async with manager.session(session_id) as queue:
    await queue.emit(AgentStartedEvent(name="coder", task="Build"))
    ...   # any exception here still yields a terminal event

# Emit directly via manager (convenience)
await manager.emit(session_id, event)

# Get current state (useful for reconnecting clients)
state = await manager.get_state(session_id)
# Returns: {"currentAgent": "coder", "toolHistory": [...]}

# Clean up when session ends (alias: manager.close) — enforces a terminal event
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

# End the stream — emits exactly one terminal StreamEndEvent (idempotent)
await queue.finish(status="complete")
await queue.finish(status="error", reason="model timeout")
print(queue.is_finished)    # True

# Get notified of contract violations (emit-after-finish, or teardown
# without a terminal event). Receives the offending event.
queue.on_violation = lambda event: log.warning("stream violation: %s", event.type)

# Close (auto-emits StreamEndEvent(status="aborted") if never finished)
queue.close()
```

---

## Frontend consumption (JavaScript)

```javascript
const source = new EventSource(`/sessions/${sessionId}/events`);

source.addEventListener('message', (e) => {
  const event = JSON.parse(e.data);

  // The ONE place the stream is finalized. Branch on the generic `terminal`
  // flag so this keeps working if new terminal types are ever added.
  if (event.terminal) {                 // === StreamEndEvent
    stopSpinner();
    source.close();
    if (event.status === 'error')   showStreamError(event.reason);
    if (event.status === 'aborted') showStreamAborted(event.reason);
    return;
  }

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
    case 'error':
      // Content, NOT an ending — render it and keep the stream open.
      // The spinner resolves only on the terminal event above.
      showInlineError(event.message);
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

---

## Related projects

Sibling libraries for building production LLM systems:

- [llm-meter](https://github.com/varunmahajan1/llm-meter) — token + cost metering for LLM calls
- [agent-runtime](https://github.com/varunmahajan1/agent-runtime) — orchestration runtime for multi-agent loops
- [promptshield](https://github.com/varunmahajan1/promptshield) — prompt-injection and jailbreak defenses
- [llm-failover](https://github.com/varunmahajan1/llm-failover) — provider failover and retry for LLM APIs
- [ssrfguard](https://github.com/varunmahajan1/ssrfguard) — SSRF protection for tool-calling agents
- [timeanchor](https://github.com/varunmahajan1/timeanchor) — deterministic time grounding for LLM prompts
- [channelfmt](https://github.com/varunmahajan1/channelfmt) — per-channel message formatting (WhatsApp, Slack, Telegram, …)
