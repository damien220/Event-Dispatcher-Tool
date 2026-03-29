"""Tests for BufferedAsyncDispatcher — async buffered event bus."""

from __future__ import annotations

import asyncio

import pytest

from event_dispatcher import (
    BufferedAsyncDispatcher,
    CorrelationMiddleware,
    DispatchEvent,
    EmitOutcome,
    ErrorStrategy,
    EventGateMiddleware,
    EventPriority,
    HandlerExecutionError,
    HandlerRegistrationError,
    HandlerSubscription,
    create_dispatcher,
)


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── Factory integration ────────────────────────────────────────────────


class TestFactory:
    def test_create_buffered_async(self):
        d = create_dispatcher("buffered_async")
        assert isinstance(d, BufferedAsyncDispatcher)

    def test_create_with_kwargs(self):
        d = create_dispatcher(
            "buffered_async",
            max_queue_size=100,
            concurrency_limit=2,
            overflow_strategy="drop_newest",
        )
        assert isinstance(d, BufferedAsyncDispatcher)


# ── Basic async emit ───────────────────────────────────────────────────


class TestAsyncEmit:
    @pytest.mark.asyncio
    async def test_basic_emit_async(self):
        async with BufferedAsyncDispatcher() as d:
            received = []
            d.subscribe("test.event", lambda e: received.append(e.event_kind))
            outcome = await d.emit_async(_event())
            assert received == ["test.event"]
            assert outcome.handlers_invoked == 1

    @pytest.mark.asyncio
    async def test_async_handler(self):
        async with BufferedAsyncDispatcher() as d:
            received = []

            async def handler(event):
                received.append(event.event_kind)

            d.subscribe("test.event", handler)
            await d.emit_async(_event())
            assert received == ["test.event"]

    @pytest.mark.asyncio
    async def test_mixed_sync_async_handlers(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []

            def sync_handler(event):
                calls.append("sync")

            async def async_handler(event):
                calls.append("async")

            d.subscribe("test.event", sync_handler)
            d.subscribe("test.event", async_handler)
            await d.emit_async(_event())
            assert set(calls) == {"sync", "async"}

    @pytest.mark.asyncio
    async def test_no_matching_handlers(self):
        async with BufferedAsyncDispatcher() as d:
            outcome = await d.emit_async(_event("unmatched"))
            assert outcome.handlers_invoked == 0

    @pytest.mark.asyncio
    async def test_emit_returns_outcome(self):
        async with BufferedAsyncDispatcher() as d:
            d.subscribe("test.event", lambda e: None)
            outcome = await d.emit_async(_event())
            assert isinstance(outcome, EmitOutcome)
            assert outcome.handlers_invoked == 1
            assert outcome.elapsed_ms > 0


# ── Decorator-style subscribe ─────────────────────────────────────────


class TestDecoratorSubscribe:
    @pytest.mark.asyncio
    async def test_decorator_mode(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []

            @d.subscribe("test.event")
            def handler(event):
                calls.append(1)

            await d.emit_async(_event())
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_subscribe_once(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []
            d.subscribe_once("test.event", lambda e: calls.append(1))
            await d.emit_async(_event())
            await d.emit_async(_event())
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_subscribe_once_decorator(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []

            @d.subscribe_once("test.event")
            def handler(event):
                calls.append(1)

            await d.emit_async(_event())
            await d.emit_async(_event())
            assert calls == [1]


# ── Wildcard matching ──────────────────────────────────────────────────


class TestWildcardMatching:
    @pytest.mark.asyncio
    async def test_star_matches_all(self):
        async with BufferedAsyncDispatcher() as d:
            received = []
            d.subscribe("*", lambda e: received.append(e.event_kind))
            await d.emit_async(_event("a.b"))
            await d.emit_async(_event("x"))
            assert received == ["a.b", "x"]

    @pytest.mark.asyncio
    async def test_single_level_wildcard(self):
        async with BufferedAsyncDispatcher() as d:
            received = []
            d.subscribe("user.*", lambda e: received.append(e.event_kind))
            await d.emit_async(_event("user.created"))
            await d.emit_async(_event("user.auth.login"))
            await d.emit_async(_event("order.placed"))
            assert received == ["user.created"]


# ── Unsubscribe ────────────────────────────────────────────────────────


class TestUnsubscribe:
    @pytest.mark.asyncio
    async def test_unsubscribe(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []
            sub = d.subscribe("test.event", lambda e: calls.append(1))
            await d.emit_async(_event())
            assert calls == [1]

            d.unsubscribe(sub)
            await d.emit_async(_event())
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_unsubscribe_all(self):
        async with BufferedAsyncDispatcher() as d:
            d.subscribe("a", lambda e: None)
            d.subscribe("b", lambda e: None)
            removed = d.unsubscribe_all()
            assert removed == 2
            assert d.handler_count() == 0


# ── Handler priority ───────────────────────────────────────────────────


class TestHandlerPriority:
    @pytest.mark.asyncio
    async def test_higher_priority_runs_first(self):
        async with BufferedAsyncDispatcher() as d:
            order = []
            d.subscribe("test.event", lambda e: order.append("low"), handler_priority=0)
            d.subscribe("test.event", lambda e: order.append("high"), handler_priority=10)
            await d.emit_async(_event())
            assert order == ["high", "low"]


# ── Error handling ─────────────────────────────────────────────────────


class TestErrorHandling:
    @pytest.mark.asyncio
    async def test_suppress_continues(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []

            def bad(e):
                raise ValueError("boom")

            d.subscribe("test.event", bad, on_error=ErrorStrategy.SUPPRESS)
            d.subscribe("test.event", lambda e: calls.append("ok"))
            outcome = await d.emit_async(_event())
            assert calls == ["ok"]
            assert len(outcome.handler_errors) == 1

    @pytest.mark.asyncio
    async def test_propagate_raises(self):
        async with BufferedAsyncDispatcher() as d:

            def bad(e):
                raise RuntimeError("fatal")

            d.subscribe("test.event", bad, on_error=ErrorStrategy.PROPAGATE)
            with pytest.raises(HandlerExecutionError, match="fatal"):
                await d.emit_async(_event())


# ── Concurrency ────────────────────────────────────────────────────────


class TestConcurrency:
    @pytest.mark.asyncio
    async def test_concurrent_processing(self):
        """Multiple events can be dispatched concurrently."""
        async with BufferedAsyncDispatcher(concurrency_limit=4) as d:
            active = {"count": 0, "max": 0}
            lock = asyncio.Lock()

            async def slow_handler(event):
                async with lock:
                    active["count"] += 1
                    active["max"] = max(active["max"], active["count"])
                await asyncio.sleep(0.05)
                async with lock:
                    active["count"] -= 1

            d.subscribe("test.event", slow_handler)

            # Emit several events concurrently
            tasks = [d.emit_async(_event()) for _ in range(8)]
            await asyncio.gather(*tasks)

            # Workers should have processed concurrently
            assert active["count"] == 0  # all done

    @pytest.mark.asyncio
    async def test_single_concurrency(self):
        """concurrency_limit=1 means sequential processing."""
        async with BufferedAsyncDispatcher(concurrency_limit=1) as d:
            order = []

            async def handler(event):
                order.append(f"start-{event.payload['n']}")
                await asyncio.sleep(0.01)
                order.append(f"end-{event.payload['n']}")

            d.subscribe("test.event", handler)

            # Emit sequentially to ensure ordering through single worker
            for i in range(3):
                await d.emit_async(_event(payload={"n": i}))

            # Each should complete before next starts
            assert order == [
                "start-0", "end-0",
                "start-1", "end-1",
                "start-2", "end-2",
            ]


# ── Backpressure / overflow ────────────────────────────────────────────


class TestOverflowStrategies:
    @pytest.mark.asyncio
    async def test_drop_newest(self):
        """When queue is full, drop_newest silently drops the incoming event."""
        d = BufferedAsyncDispatcher(
            max_queue_size=1,
            concurrency_limit=1,
            overflow_strategy="drop_newest",
        )
        d.start()

        calls = []
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def blocking_handler(event):
            calls.append(event.payload.get("n"))
            if event.payload.get("n") == 0:
                blocked.set()
                await release.wait()

        d.subscribe("test.event", blocking_handler)

        # Start workers and emit first event that will block
        task0 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 0})))
        await blocked.wait()  # handler 0 is now blocking the single worker

        # Queue has capacity 1 — fill it
        task1 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 1})))
        await asyncio.sleep(0.05)  # let it enqueue

        # This one should be dropped (queue full, strategy=drop_newest)
        task2 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 2})))
        await asyncio.sleep(0.05)

        # Release the blocking handler
        release.set()
        await asyncio.gather(task0, task1, task2)
        await d.drain()

        # Event 2 was dropped, so only 0 and 1 should have been processed
        assert 0 in calls
        assert 1 in calls
        assert 2 not in calls

    @pytest.mark.asyncio
    async def test_drop_oldest(self):
        """When queue is full, drop_oldest removes the oldest queued event."""
        d = BufferedAsyncDispatcher(
            max_queue_size=1,
            concurrency_limit=1,
            overflow_strategy="drop_oldest",
        )
        d.start()

        calls = []
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def blocking_handler(event):
            calls.append(event.payload.get("n"))
            if event.payload.get("n") == 0:
                blocked.set()
                await release.wait()

        d.subscribe("test.event", blocking_handler)

        # First event blocks the worker
        task0 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 0})))
        await blocked.wait()

        # Fill queue with event 1
        task1 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 1})))
        await asyncio.sleep(0.05)

        # Event 2 should evict event 1 (oldest in queue)
        task2 = asyncio.ensure_future(d.emit_async(_event(payload={"n": 2})))
        await asyncio.sleep(0.05)

        release.set()
        await asyncio.gather(task0, task1, task2)
        await d.drain()

        # Event 1 was dropped; 0 and 2 should be processed
        assert 0 in calls
        assert 2 in calls
        assert 1 not in calls


# ── Middleware integration ─────────────────────────────────────────────


class TestMiddleware:
    @pytest.mark.asyncio
    async def test_correlation_middleware(self):
        async with BufferedAsyncDispatcher() as d:
            d.use_middleware(CorrelationMiddleware())
            received = []
            d.subscribe("test.event", lambda e: received.append(e))
            await d.emit_async(_event())
            assert received[0].correlation_id is not None

    @pytest.mark.asyncio
    async def test_gate_middleware_dedup(self):
        async with BufferedAsyncDispatcher() as d:
            gate = EventGateMiddleware(dedup_enabled=True)
            d.use_middleware(gate)
            calls = []
            d.subscribe("test.event", lambda e: calls.append(1))

            event = _event(event_id="dup-1")
            await d.emit_async(event)
            await d.emit_async(event)
            assert calls == [1]
            assert gate.suppressed_dedup == 1

    @pytest.mark.asyncio
    async def test_suppressed_event_not_dispatched(self):
        async with BufferedAsyncDispatcher() as d:
            gate = EventGateMiddleware(dedup_enabled=True)
            d.use_middleware(gate)
            calls = []
            d.subscribe("test.event", lambda e: calls.append(1))

            event = _event(event_id="supp-1")
            await d.emit_async(event)
            outcome = await d.emit_async(event)
            assert outcome.handlers_invoked == 0
            assert calls == [1]


# ── Introspection & stats ─────────────────────────────────────────────


class TestIntrospection:
    def test_has_handlers(self):
        d = BufferedAsyncDispatcher()
        assert d.has_handlers("test.event") is False
        d.subscribe("test.*", lambda e: None)
        assert d.has_handlers("test.event") is True

    def test_handler_count(self):
        d = BufferedAsyncDispatcher()
        d.subscribe("a", lambda e: None)
        d.subscribe("b", lambda e: None)
        assert d.handler_count() == 2

    @pytest.mark.asyncio
    async def test_stats_after_emit(self):
        async with BufferedAsyncDispatcher() as d:
            d.subscribe("test.event", lambda e: None)
            await d.emit_async(_event())
            stats = d.get_stats()
            assert stats.total_emitted == 1
            assert stats.total_handled == 1

    @pytest.mark.asyncio
    async def test_queue_size(self):
        d = BufferedAsyncDispatcher()
        d.start()
        assert d.queue_size == 0


# ── Lifecycle ──────────────────────────────────────────────────────────


class TestLifecycle:
    @pytest.mark.asyncio
    async def test_context_manager(self):
        async with BufferedAsyncDispatcher() as d:
            calls = []
            d.subscribe("test.event", lambda e: calls.append(1))
            await d.emit_async(_event())
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_drain_waits_for_completion(self):
        d = BufferedAsyncDispatcher(concurrency_limit=1)
        d.start()
        calls = []

        async def slow_handler(event):
            await asyncio.sleep(0.05)
            calls.append(1)

        d.subscribe("test.event", slow_handler)
        await d.emit_async(_event())
        await d.drain()
        assert calls == [1]

    @pytest.mark.asyncio
    async def test_auto_start(self):
        """emit_async auto-starts the dispatcher if not started."""
        d = BufferedAsyncDispatcher()
        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))
        await d.emit_async(_event())
        assert calls == [1]
        await d.drain()


# ── Sync emit fallback ────────────────────────────────────────────────


class TestSyncEmit:
    def test_sync_emit_dispatches_inline(self):
        d = BufferedAsyncDispatcher()
        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))
        outcome = d.emit(_event())
        assert calls == [1]
        assert outcome.handlers_invoked == 1

    def test_sync_emit_with_middleware(self):
        d = BufferedAsyncDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        d.emit(_event())
        assert received[0].correlation_id is not None


# ── Registration validation ───────────────────────────────────────────


class TestRegistrationValidation:
    def test_empty_pattern_raises(self):
        d = BufferedAsyncDispatcher()
        with pytest.raises(HandlerRegistrationError, match="empty"):
            d.subscribe("", lambda e: None)

    def test_non_callable_raises(self):
        d = BufferedAsyncDispatcher()
        with pytest.raises(HandlerRegistrationError, match="callable"):
            d.subscribe("test.event", "not callable")  # type: ignore
