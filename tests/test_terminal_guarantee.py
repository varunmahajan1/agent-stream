"""
Tests for the terminal-event guarantee (v0.2.0).

The guarantee: every stream ends with exactly one ``StreamEndEvent``, on every
code path. An ``ErrorEvent`` is content, never a finalizer.

Stdlib only — ``unittest.IsolatedAsyncioTestCase`` + ``asyncio``. Run with::

    python3 -m unittest discover -s tests
"""

import asyncio
import unittest

from agent_stream import (
    SSEManager,
    SessionEventQueue,
    StreamEndEvent,
    ThinkingEvent,
    ErrorEvent,
)


async def _drain(q: asyncio.Queue) -> list:
    """Return every payload currently sitting in a subscriber queue."""
    # Let the async ``connected`` bootstrap task (and any just-scheduled
    # dispatch) run before we read.
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    out = []
    while True:
        try:
            out.append(q.get_nowait())
        except asyncio.QueueEmpty:
            break
    return out


class TerminalFlagSerializationTests(unittest.IsolatedAsyncioTestCase):
    def test_stream_end_serializes_as_terminal(self):
        d = StreamEndEvent(status="complete").to_dict()
        self.assertEqual(d["type"], "stream_end")
        self.assertTrue(d["terminal"])
        self.assertEqual(d["status"], "complete")

    def test_reason_only_present_when_set(self):
        self.assertNotIn("reason", StreamEndEvent(status="complete").to_dict())
        self.assertEqual(
            StreamEndEvent(status="error", reason="boom").to_dict()["reason"], "boom"
        )

    def test_non_terminal_events_serialize_terminal_false(self):
        d = ThinkingEvent(agent_name="coder", message="thinking").to_dict()
        self.assertIn("terminal", d)
        self.assertFalse(d["terminal"])


class FinishIdempotencyTests(unittest.IsolatedAsyncioTestCase):
    async def test_finish_emits_exactly_one_terminal(self):
        queue = SessionEventQueue("s1")
        sub = queue.subscribe()

        self.assertFalse(queue.is_finished)
        await queue.finish(status="complete")
        self.assertTrue(queue.is_finished)

        # Second (and third) call is a silent no-op, never raises.
        await queue.finish(status="complete")
        await queue.finish(status="error", reason="ignored")

        payloads = await _drain(sub)
        terminals = [p for p in payloads if p.get("terminal")]
        self.assertEqual(len(terminals), 1)
        self.assertEqual(terminals[0]["status"], "complete")


class EmitAfterFinishViolationTests(unittest.IsolatedAsyncioTestCase):
    async def test_emit_after_finish_is_dropped_and_hooked(self):
        seen = []
        queue = SessionEventQueue("s2", on_violation=seen.append)
        sub = queue.subscribe()

        await queue.finish(status="complete")
        # This emit violates the contract.
        await queue.emit(ThinkingEvent(agent_name="coder", message="too late"))

        self.assertEqual(len(seen), 1)
        self.assertIsInstance(seen[0], ThinkingEvent)

        payloads = await _drain(sub)
        # Terminal delivered; the post-finish thinking event was dropped.
        self.assertEqual(sum(1 for p in payloads if p.get("terminal")), 1)
        self.assertFalse(any(p.get("type") == "thinking" for p in payloads))

    async def test_default_hook_is_none_and_does_not_raise(self):
        queue = SessionEventQueue("s2b")
        await queue.finish()
        # No hook configured — must still drop silently without raising.
        await queue.emit(ThinkingEvent(agent_name="x", message="y"))


class CloseWithoutFinishTests(unittest.IsolatedAsyncioTestCase):
    async def test_close_auto_aborts(self):
        seen = []
        queue = SessionEventQueue("s3", on_violation=seen.append)
        sub = queue.subscribe()
        await _drain(sub)  # flush the ``connected`` bootstrap

        queue.close()

        payloads = await _drain(sub)
        terminals = [p for p in payloads if p.get("terminal")]
        self.assertEqual(len(terminals), 1)
        self.assertEqual(terminals[0]["status"], "aborted")
        self.assertEqual(terminals[0]["reason"], "closed without terminal event")

        self.assertEqual(len(seen), 1)
        self.assertIsInstance(seen[0], StreamEndEvent)
        self.assertEqual(seen[0].status, "aborted")

    async def test_close_after_finish_does_not_double_terminal(self):
        seen = []
        queue = SessionEventQueue("s3b", on_violation=seen.append)
        sub = queue.subscribe()

        await queue.finish(status="complete")
        queue.close()

        payloads = await _drain(sub)
        self.assertEqual(sum(1 for p in payloads if p.get("terminal")), 1)
        # A clean finish is not a violation.
        self.assertEqual(seen, [])

    async def test_manager_remove_enforces_terminal(self):
        manager = SSEManager()
        queue = await manager.get_or_create("s3c")
        sub = queue.subscribe()
        await _drain(sub)

        await manager.remove("s3c")

        payloads = await _drain(sub)
        self.assertEqual(sum(1 for p in payloads if p.get("terminal")), 1)


class SessionContextManagerTests(unittest.IsolatedAsyncioTestCase):
    async def test_clean_exit_emits_complete(self):
        manager = SSEManager()

        async with manager.session("cm1") as queue:
            sub = queue.subscribe()
            await queue.emit(ThinkingEvent(agent_name="coder", message="working"))

        payloads = await _drain(sub)
        terminals = [p for p in payloads if p.get("terminal")]
        self.assertEqual(len(terminals), 1)
        self.assertEqual(terminals[0]["status"], "complete")

    async def test_exception_emits_error_then_terminal_and_reraises(self):
        manager = SSEManager()
        sub_holder = {}

        with self.assertRaises(ValueError):
            async with manager.session("cm2") as queue:
                sub_holder["sub"] = queue.subscribe()
                raise ValueError("kaboom")

        payloads = await _drain(sub_holder["sub"])

        error_events = [p for p in payloads if p.get("type") == "error"]
        terminals = [p for p in payloads if p.get("terminal")]

        self.assertEqual(len(error_events), 1)
        self.assertEqual(len(terminals), 1)
        self.assertEqual(terminals[0]["status"], "error")
        self.assertEqual(terminals[0]["reason"], "kaboom")

        # The error is NOT the terminal event — the terminal comes after it.
        error_idx = payloads.index(error_events[0])
        terminal_idx = payloads.index(terminals[0])
        self.assertLess(error_idx, terminal_idx)

    async def test_context_manager_does_not_double_finish(self):
        manager = SSEManager()

        async with manager.session("cm3") as queue:
            sub = queue.subscribe()
            await queue.finish(status="complete", reason="explicit")

        payloads = await _drain(sub)
        self.assertEqual(sum(1 for p in payloads if p.get("terminal")), 1)


if __name__ == "__main__":
    unittest.main()
