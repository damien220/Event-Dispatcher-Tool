"""Tests for BrokeredDispatcher."""

from __future__ import annotations

import asyncio

import pytest

from event_dispatcher import (
    BrokeredDispatcher,
    CorrelationMiddleware,
    DispatchEvent,
    EmitOutcome,
    ErrorStrategy,
    EventPriority,
    HandlerExecutionError,
    HandlerRegistrationError,
    HandlerSubscription,
    create_dispatcher,
)
from event_dispatcher.brokers.in_process_broker import InProcessBroker


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


@pytest.fixture
def broker():
    """Provide a connected InProcessBroker."""
    return InProcessBroker()


@pytest.fixture
def dispatcher(broker):
    """Provide a BrokeredDispatcher with a connected InProcessBroker."""
    return BrokeredDispatcher(broker=broker)


# ── Factory ───────────────────────────────────────────────────────────


class TestFactory:
    def test_brokered_registered_in_factory(self):
        # BrokeredDispatcher requires a broker argument, so create_dispatcher
        # with just the kind will fail — but the kind should be available.
        from event_dispatcher.factory import is_dispatcher_available
        assert is_dispatcher_available("brokered") is True


# ── Basic emit (sync) ─────────────────────────────────────────────────


class TestSyncEmit:
    def test_basic_emit(self, dispatcher):
        calls = []
        dispatcher.subscribe("test.event", lambda e: calls.append(e.event_kind))
        outcome = dispatcher.emit(_event())
        assert calls == ["test.event"]
        assert outcome.handlers_invoked == 1

    def test_emit_returns_outcome(self, dispatcher):
        dispatcher.subscribe("test.event", lambda e: None)
        outcome = dispatcher.emit(_event())
        assert isinstance(outcome, EmitOutcome)
        assert outcome.handlers_invoked == 1
        assert outcome.elapsed_ms > 0

    def test_no_matching_handlers(self, dispatcher):
        outcome = dispatcher.emit(_event("unmatched"))
        assert outcome.handlers_invoked == 0


# ── Basic emit (async) ────────────────────────────────────────────────


class TestAsyncEmit:
    @pytest.mark.asyncio
    async def test_basic_emit_async(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            d.start()
            calls = []
            d.subscribe("test.event", lambda e: calls.append(e.event_kind))
            outcome = await d.emit_async(_event())
            assert calls == ["test.event"]
            assert outcome.handlers_invoked == 1

    @pytest.mark.asyncio
    async def test_async_handler(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            calls = []

            async def handler(event):
                calls.append(event.event_kind)

            d.subscribe("test.event", handler)
            await d.emit_async(_event())
            assert calls == ["test.event"]

    @pytest.mark.asyncio
    async def test_publishes_to_broker(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            broker_received = []
            await broker.subscribe_broker("events", lambda e: broker_received.append(e.event_kind))

            await d.emit_async(_event("published"))
            assert "published" in broker_received

    @pytest.mark.asyncio
    async def test_context_manager(self):
        broker = InProcessBroker()
        async with BrokeredDispatcher(broker=broker) as d:
            assert broker.is_connected() is True
            calls = []
            d.subscribe("test.event", lambda e: calls.append(1))
            await d.emit_async(_event())
            assert calls == [1]
        assert broker.is_connected() is False


# ── Decorator subscribe ───────────────────────────────────────────────


class TestDecoratorSubscribe:
    def test_decorator_mode(self, dispatcher):
        calls = []

        @dispatcher.subscribe("test.event")
        def handler(event):
            calls.append(1)

        dispatcher.emit(_event())
        assert calls == [1]

    @pytest.mark.asyncio
    async def test_subscribe_once(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            calls = []
            d.subscribe_once("test.event", lambda e: calls.append(1))
            await d.emit_async(_event())
            await d.emit_async(_event())
            assert calls == [1]

    @pytest.mark.asyncio
    async def test_subscribe_once_decorator(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            calls = []

            @d.subscribe_once("test.event")
            def handler(event):
                calls.append(1)

            await d.emit_async(_event())
            await d.emit_async(_event())
            assert calls == [1]


# ── Wildcard matching ─────────────────────────────────────────────────


class TestWildcardMatching:
    def test_star_matches_all(self, dispatcher):
        received = []
        dispatcher.subscribe("*", lambda e: received.append(e.event_kind))
        dispatcher.emit(_event("a.b"))
        dispatcher.emit(_event("x"))
        assert received == ["a.b", "x"]

    def test_single_level_wildcard(self, dispatcher):
        received = []
        dispatcher.subscribe("user.*", lambda e: received.append(e.event_kind))
        dispatcher.emit(_event("user.created"))
        dispatcher.emit(_event("user.auth.login"))
        dispatcher.emit(_event("order.placed"))
        assert received == ["user.created"]


# ── Unsubscribe ───────────────────────────────────────────────────────


class TestUnsubscribe:
    def test_unsubscribe(self, dispatcher):
        calls = []
        sub = dispatcher.subscribe("test.event", lambda e: calls.append(1))
        dispatcher.emit(_event())
        assert calls == [1]

        dispatcher.unsubscribe(sub)
        dispatcher.emit(_event())
        assert calls == [1]

    def test_unsubscribe_all(self, dispatcher):
        dispatcher.subscribe("a", lambda e: None)
        dispatcher.subscribe("b", lambda e: None)
        removed = dispatcher.unsubscribe_all()
        assert removed == 2
        assert dispatcher.handler_count() == 0


# ── Priority ──────────────────────────────────────────────────────────


class TestPriority:
    def test_higher_priority_first(self, dispatcher):
        order = []
        dispatcher.subscribe("test.event", lambda e: order.append("low"), handler_priority=0)
        dispatcher.subscribe("test.event", lambda e: order.append("high"), handler_priority=10)
        dispatcher.emit(_event())
        assert order == ["high", "low"]


# ── Error handling ────────────────────────────────────────────────────


class TestErrorHandling:
    def test_suppress_continues(self, dispatcher):
        calls = []

        def bad(e):
            raise ValueError("boom")

        dispatcher.subscribe("test.event", bad, on_error=ErrorStrategy.SUPPRESS)
        dispatcher.subscribe("test.event", lambda e: calls.append("ok"))
        outcome = dispatcher.emit(_event())
        assert calls == ["ok"]
        assert len(outcome.handler_errors) == 1

    def test_propagate_raises(self, dispatcher):
        def bad(e):
            raise RuntimeError("fatal")

        dispatcher.subscribe("test.event", bad, on_error=ErrorStrategy.PROPAGATE)
        with pytest.raises(HandlerExecutionError, match="fatal"):
            dispatcher.emit(_event())

    @pytest.mark.asyncio
    async def test_propagate_raises_async(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)

            def bad(e):
                raise RuntimeError("fatal")

            d.subscribe("test.event", bad, on_error=ErrorStrategy.PROPAGATE)
            with pytest.raises(HandlerExecutionError, match="fatal"):
                await d.emit_async(_event())


# ── Middleware ─────────────────────────────────────────────────────────


class TestMiddleware:
    @pytest.mark.asyncio
    async def test_middleware_applied(self):
        async with InProcessBroker() as broker:
            d = BrokeredDispatcher(broker=broker)
            d.use_middleware(CorrelationMiddleware())
            received = []
            d.subscribe("test.event", lambda e: received.append(e))
            await d.emit_async(_event())
            assert received[0].correlation_id is not None


# ── Introspection ─────────────────────────────────────────────────────


class TestIntrospection:
    def test_has_handlers(self, dispatcher):
        assert dispatcher.has_handlers("test.event") is False
        dispatcher.subscribe("test.*", lambda e: None)
        assert dispatcher.has_handlers("test.event") is True

    def test_handler_count(self, dispatcher):
        dispatcher.subscribe("a", lambda e: None)
        dispatcher.subscribe("b", lambda e: None)
        assert dispatcher.handler_count() == 2

    def test_stats(self, dispatcher):
        dispatcher.subscribe("test.event", lambda e: None)
        dispatcher.emit(_event())
        stats = dispatcher.get_stats()
        assert stats.total_emitted == 1
        assert stats.total_handled == 1


# ── Registration validation ───────────────────────────────────────────


class TestRegistrationValidation:
    def test_empty_pattern_raises(self, dispatcher):
        with pytest.raises(HandlerRegistrationError, match="empty"):
            dispatcher.subscribe("", lambda e: None)

    def test_non_callable_raises(self, dispatcher):
        with pytest.raises(HandlerRegistrationError, match="callable"):
            dispatcher.subscribe("test.event", "not callable")  # type: ignore


# ── Broker property ───────────────────────────────────────────────────


class TestBrokerProperty:
    def test_broker_accessible(self, dispatcher, broker):
        assert dispatcher.broker is broker
