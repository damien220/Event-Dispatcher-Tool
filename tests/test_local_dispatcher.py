"""Tests for LocalDispatcher — the core in-process event bus."""

from __future__ import annotations

import asyncio

import pytest

from event_dispatcher import (
    DispatchEvent,
    EmitOutcome,
    ErrorStrategy,
    EventPriority,
    HandlerExecutionError,
    HandlerRegistrationError,
    HandlerSubscription,
    LocalDispatcher,
    match_all,
)


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── Basic subscribe / emit ─────────────────────────────────────────────


class TestSubscribeAndEmit:
    def test_simple_emit(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("test.event", lambda e: received.append(e.event_kind))
        d.emit(_event())
        assert received == ["test.event"]

    def test_no_matching_handlers(self):
        d = LocalDispatcher()
        outcome = d.emit(_event("other.event"))
        assert outcome.handlers_invoked == 0

    def test_multiple_handlers(self):
        d = LocalDispatcher()
        calls = []
        d.subscribe("test.event", lambda e: calls.append("a"))
        d.subscribe("test.event", lambda e: calls.append("b"))
        d.emit(_event())
        assert set(calls) == {"a", "b"}

    def test_handler_receives_correct_event(self):
        d = LocalDispatcher()
        events = []
        d.subscribe("user.created", lambda e: events.append(e))
        event = _event("user.created", payload={"name": "alice"})
        d.emit(event)
        assert len(events) == 1
        assert events[0].payload == {"name": "alice"}
        assert events[0].event_id == event.event_id

    def test_emit_returns_outcome(self):
        d = LocalDispatcher()
        d.subscribe("test.event", lambda e: None)
        outcome = d.emit(_event())
        assert isinstance(outcome, EmitOutcome)
        assert outcome.handlers_invoked == 1
        assert outcome.handler_errors == []
        assert outcome.elapsed_ms > 0


# ── Decorator-style subscribe ─────────────────────────────────────────


class TestDecoratorSubscribe:
    def test_decorator_mode(self):
        d = LocalDispatcher()
        calls = []

        @d.subscribe("test.event")
        def handler(event):
            calls.append(event.event_kind)

        d.emit(_event())
        assert calls == ["test.event"]

    def test_decorator_returns_original_function(self):
        d = LocalDispatcher()

        @d.subscribe("x")
        def my_handler(event):
            return 42

        # The decorator should return the original function
        assert callable(my_handler)
        assert my_handler.__name__ == "my_handler"

    def test_subscribe_once_decorator(self):
        d = LocalDispatcher()
        calls = []

        @d.subscribe_once("test.event")
        def handler(event):
            calls.append(1)

        d.emit(_event())
        d.emit(_event())
        assert calls == [1]  # only once


# ── Wildcard matching ──────────────────────────────────────────────────


class TestWildcardMatching:
    def test_star_matches_all(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("*", lambda e: received.append(e.event_kind))
        d.emit(_event("a.b"))
        d.emit(_event("x"))
        assert received == ["a.b", "x"]

    def test_single_level_wildcard(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("user.*", lambda e: received.append(e.event_kind))
        d.emit(_event("user.created"))
        d.emit(_event("user.deleted"))
        d.emit(_event("order.placed"))
        d.emit(_event("user.auth.login"))  # Two levels deep — should NOT match
        assert received == ["user.created", "user.deleted"]

    def test_double_star_wildcard(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("user.**", lambda e: received.append(e.event_kind))
        d.emit(_event("user.created"))
        d.emit(_event("user.auth.login"))
        d.emit(_event("order.placed"))
        assert received == ["user.created", "user.auth.login"]

    def test_exact_match(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("user.created", lambda e: received.append(e.event_kind))
        d.emit(_event("user.created"))
        d.emit(_event("user.deleted"))
        assert received == ["user.created"]

    def test_double_star_matches_prefix_itself(self):
        d = LocalDispatcher()
        received = []
        d.subscribe("app.**", lambda e: received.append(e.event_kind))
        d.emit(_event("app"))
        assert received == ["app"]


# ── subscribe_once ─────────────────────────────────────────────────────


class TestSubscribeOnce:
    def test_fires_once(self):
        d = LocalDispatcher()
        calls = []
        d.subscribe_once("test.event", lambda e: calls.append(1))
        d.emit(_event())
        d.emit(_event())
        d.emit(_event())
        assert calls == [1]

    def test_other_handlers_unaffected(self):
        d = LocalDispatcher()
        once_calls = []
        persistent_calls = []
        d.subscribe_once("test.event", lambda e: once_calls.append(1))
        d.subscribe("test.event", lambda e: persistent_calls.append(1))
        d.emit(_event())
        d.emit(_event())
        assert once_calls == [1]
        assert persistent_calls == [1, 1]


# ── Unsubscribe ────────────────────────────────────────────────────────


class TestUnsubscribe:
    def test_unsubscribe_by_subscription(self):
        d = LocalDispatcher()
        calls = []
        sub = d.subscribe("test.event", lambda e: calls.append(1))
        d.emit(_event())
        assert calls == [1]

        assert d.unsubscribe(sub) is True
        d.emit(_event())
        assert calls == [1]  # no new call

    def test_unsubscribe_returns_false_for_unknown(self):
        d = LocalDispatcher()
        fake = HandlerSubscription(
            subscription_id="nonexistent",
            handler_fn=lambda e: None,
            event_pattern="x",
        )
        assert d.unsubscribe(fake) is False

    def test_unsubscribe_all(self):
        d = LocalDispatcher()
        d.subscribe("a", lambda e: None)
        d.subscribe("b", lambda e: None)
        d.subscribe("c", lambda e: None)
        removed = d.unsubscribe_all()
        assert removed == 3
        assert d.handler_count() == 0

    def test_unsubscribe_all_by_pattern(self):
        d = LocalDispatcher()
        d.subscribe("user.created", lambda e: None)
        d.subscribe("user.created", lambda e: None)
        d.subscribe("order.placed", lambda e: None)
        removed = d.unsubscribe_all("user.created")
        assert removed == 2
        assert d.handler_count() == 1


# ── Handler priority ───────────────────────────────────────────────────


class TestHandlerPriority:
    def test_higher_priority_runs_first(self):
        d = LocalDispatcher()
        order = []
        d.subscribe("test.event", lambda e: order.append("low"), handler_priority=0)
        d.subscribe("test.event", lambda e: order.append("high"), handler_priority=10)
        d.subscribe("test.event", lambda e: order.append("mid"), handler_priority=5)
        d.emit(_event())
        assert order == ["high", "mid", "low"]


# ── Event filters ──────────────────────────────────────────────────────


class TestEventFilters:
    def test_filter_excludes_events(self):
        d = LocalDispatcher()
        received = []
        d.subscribe(
            "order.*",
            lambda e: received.append(e.payload.get("region")),
            event_filter=lambda e: e.payload.get("region") == "us",
        )
        d.emit(_event("order.placed", payload={"region": "us"}))
        d.emit(_event("order.placed", payload={"region": "eu"}))
        assert received == ["us"]

    def test_filter_with_combinators(self):
        d = LocalDispatcher()
        received = []
        d.subscribe(
            "order.*",
            lambda e: received.append(1),
            event_filter=match_all(
                lambda e: e.event_priority >= EventPriority.HIGH,
                lambda e: e.payload.get("amount", 0) > 100,
            ),
        )
        d.emit(_event("order.placed", event_priority=EventPriority.HIGH, payload={"amount": 200}))
        d.emit(_event("order.placed", event_priority=EventPriority.LOW, payload={"amount": 200}))
        d.emit(_event("order.placed", event_priority=EventPriority.HIGH, payload={"amount": 50}))
        assert received == [1]


# ── Error handling ─────────────────────────────────────────────────────


class TestErrorHandling:
    def test_suppress_continues(self):
        d = LocalDispatcher()
        calls = []
        d.subscribe("test.event", lambda e: (_ for _ in ()).throw(ValueError("boom")), on_error=ErrorStrategy.SUPPRESS)
        d.subscribe("test.event", lambda e: calls.append("ok"))
        outcome = d.emit(_event())
        assert calls == ["ok"]
        assert len(outcome.handler_errors) == 1
        assert outcome.handlers_invoked == 2

    def test_propagate_raises(self):
        d = LocalDispatcher()

        def bad_handler(e):
            raise RuntimeError("fatal")

        d.subscribe("test.event", bad_handler, on_error=ErrorStrategy.PROPAGATE)
        with pytest.raises(HandlerExecutionError, match="fatal"):
            d.emit(_event())

    def test_propagate_stops_remaining_handlers(self):
        d = LocalDispatcher()
        calls = []

        def bad_handler(e):
            raise RuntimeError("stop")

        d.subscribe("test.event", bad_handler, handler_priority=10, on_error=ErrorStrategy.PROPAGATE)
        d.subscribe("test.event", lambda e: calls.append("after"), handler_priority=0)

        with pytest.raises(HandlerExecutionError):
            d.emit(_event())
        assert calls == []  # second handler never ran

    def test_dead_letter_strategy_continues(self):
        d = LocalDispatcher()
        calls = []

        def bad_handler(e):
            raise ValueError("fail")

        d.subscribe("test.event", bad_handler, on_error=ErrorStrategy.DEAD_LETTER)
        d.subscribe("test.event", lambda e: calls.append("ok"))
        outcome = d.emit(_event())
        assert calls == ["ok"]
        assert len(outcome.handler_errors) == 1


# ── Registration validation ───────────────────────────────────────────


class TestRegistrationValidation:
    def test_empty_pattern_raises(self):
        d = LocalDispatcher()
        with pytest.raises(HandlerRegistrationError, match="empty"):
            d.subscribe("", lambda e: None)

    def test_non_callable_raises(self):
        d = LocalDispatcher()
        with pytest.raises(HandlerRegistrationError, match="callable"):
            d.subscribe("test.event", "not a callable")  # type: ignore


# ── Introspection ──────────────────────────────────────────────────────


class TestIntrospection:
    def test_has_handlers(self):
        d = LocalDispatcher()
        assert d.has_handlers("test.event") is False
        d.subscribe("test.*", lambda e: None)
        assert d.has_handlers("test.event") is True

    def test_handler_count(self):
        d = LocalDispatcher()
        assert d.handler_count() == 0
        d.subscribe("a", lambda e: None)
        d.subscribe("b", lambda e: None)
        assert d.handler_count() == 2

    def test_handler_count_by_pattern(self):
        d = LocalDispatcher()
        d.subscribe("user.created", lambda e: None)
        d.subscribe("user.created", lambda e: None)
        d.subscribe("order.placed", lambda e: None)
        assert d.handler_count("user.created") == 2
        assert d.handler_count("order.placed") == 1


# ── Statistics ─────────────────────────────────────────────────────────


class TestStatistics:
    def test_initial_stats(self):
        d = LocalDispatcher()
        stats = d.get_stats()
        assert stats.total_emitted == 0
        assert stats.total_handled == 0
        assert stats.registered_handlers == 0

    def test_stats_after_emit(self):
        d = LocalDispatcher()
        d.subscribe("test.event", lambda e: None)
        d.subscribe("test.event", lambda e: None)
        d.emit(_event())
        stats = d.get_stats()
        assert stats.total_emitted == 1
        assert stats.total_handled == 2
        assert stats.registered_handlers == 2
        assert stats.avg_dispatch_ms > 0

    def test_per_kind_counts(self):
        d = LocalDispatcher()
        d.subscribe("*", lambda e: None)
        d.emit(_event("a"))
        d.emit(_event("a"))
        d.emit(_event("b"))
        stats = d.get_stats()
        assert stats.per_kind_counts == {"a": 2, "b": 1}

    def test_stats_track_failures(self):
        d = LocalDispatcher()

        def bad(e):
            raise ValueError("x")

        d.subscribe("test.event", bad)
        d.emit(_event())
        stats = d.get_stats()
        assert stats.total_failed == 1


# ── Async emit ─────────────────────────────────────────────────────────


class TestAsyncEmit:
    @pytest.mark.asyncio
    async def test_async_handler(self):
        d = LocalDispatcher()
        received = []

        async def handler(event):
            received.append(event.event_kind)

        d.subscribe("test.event", handler)
        outcome = await d.emit_async(_event())
        assert received == ["test.event"]
        assert outcome.handlers_invoked == 1

    @pytest.mark.asyncio
    async def test_mixed_sync_async_handlers(self):
        d = LocalDispatcher()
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
    async def test_async_error_propagate(self):
        d = LocalDispatcher()

        async def bad_handler(event):
            raise RuntimeError("async boom")

        d.subscribe("test.event", bad_handler, on_error=ErrorStrategy.PROPAGATE)
        with pytest.raises(HandlerExecutionError, match="async boom"):
            await d.emit_async(_event())

    @pytest.mark.asyncio
    async def test_async_subscribe_once(self):
        d = LocalDispatcher()
        calls = []

        async def handler(event):
            calls.append(1)

        d.subscribe_once("test.event", handler)
        await d.emit_async(_event())
        await d.emit_async(_event())
        assert calls == [1]


# ── Context manager ────────────────────────────────────────────────────


class TestContextManager:
    def test_sync_context_manager(self):
        with LocalDispatcher() as d:
            calls = []
            d.subscribe("a", lambda e: calls.append(1))
            d.emit(_event("a"))
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_async_context_manager(self):
        async with LocalDispatcher() as d:
            calls = []
            d.subscribe("a", lambda e: calls.append(1))
            await d.emit_async(_event("a"))
            assert calls == [1]
