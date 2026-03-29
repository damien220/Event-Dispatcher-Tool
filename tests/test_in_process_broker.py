"""Tests for InProcessBroker."""

from __future__ import annotations

import asyncio

import pytest

from event_dispatcher import DispatchEvent
from event_dispatcher.brokers.in_process_broker import InProcessBroker
from event_dispatcher.exceptions import EventBrokerError


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── Lifecycle ─────────────────────────────────────────────────────────


class TestLifecycle:
    @pytest.mark.asyncio
    async def test_connect_disconnect(self):
        broker = InProcessBroker()
        assert broker.is_connected() is False
        await broker.connect()
        assert broker.is_connected() is True
        await broker.disconnect()
        assert broker.is_connected() is False

    @pytest.mark.asyncio
    async def test_context_manager(self):
        async with InProcessBroker() as broker:
            assert broker.is_connected() is True
        assert broker.is_connected() is False

    @pytest.mark.asyncio
    async def test_publish_before_connect_raises(self):
        broker = InProcessBroker()
        with pytest.raises(EventBrokerError, match="not connected"):
            await broker.publish("ch", _event())

    @pytest.mark.asyncio
    async def test_subscribe_before_connect_raises(self):
        broker = InProcessBroker()
        with pytest.raises(EventBrokerError, match="not connected"):
            await broker.subscribe_broker("ch", lambda e: None)


# ── Publish & Subscribe ──────────────────────────────────────────────


class TestPubSub:
    @pytest.mark.asyncio
    async def test_basic_pub_sub(self):
        async with InProcessBroker() as broker:
            received = []
            await broker.subscribe_broker("ch1", lambda e: received.append(e.event_kind))
            await broker.publish("ch1", _event("hello"))
            assert received == ["hello"]

    @pytest.mark.asyncio
    async def test_multiple_subscribers(self):
        async with InProcessBroker() as broker:
            calls_a = []
            calls_b = []
            await broker.subscribe_broker("ch1", lambda e: calls_a.append(1))
            await broker.subscribe_broker("ch1", lambda e: calls_b.append(1))
            await broker.publish("ch1", _event())
            assert calls_a == [1]
            assert calls_b == [1]

    @pytest.mark.asyncio
    async def test_different_channels_isolated(self):
        async with InProcessBroker() as broker:
            ch1_calls = []
            ch2_calls = []
            await broker.subscribe_broker("ch1", lambda e: ch1_calls.append(1))
            await broker.subscribe_broker("ch2", lambda e: ch2_calls.append(1))
            await broker.publish("ch1", _event())
            assert ch1_calls == [1]
            assert ch2_calls == []

    @pytest.mark.asyncio
    async def test_wildcard_subscriber(self):
        async with InProcessBroker() as broker:
            received = []
            await broker.subscribe_broker("*", lambda e: received.append(e.event_kind))
            await broker.publish("any-channel", _event("foo"))
            assert received == ["foo"]

    @pytest.mark.asyncio
    async def test_async_callback(self):
        async with InProcessBroker() as broker:
            received = []

            async def handler(event):
                received.append(event.event_kind)

            await broker.subscribe_broker("ch1", handler)
            await broker.publish("ch1", _event("async-event"))
            assert received == ["async-event"]

    @pytest.mark.asyncio
    async def test_publish_no_subscribers(self):
        async with InProcessBroker() as broker:
            # Should not raise
            await broker.publish("empty-channel", _event())

    @pytest.mark.asyncio
    async def test_callback_error_does_not_crash(self):
        async with InProcessBroker() as broker:
            calls = []

            def bad_handler(event):
                raise ValueError("boom")

            await broker.subscribe_broker("ch1", bad_handler)
            await broker.subscribe_broker("ch1", lambda e: calls.append(1))
            # Second subscriber should not be blocked by error from bad_handler
            # (note: both run, bad one raises silently)
            await broker.publish("ch1", _event())


# ── Unsubscribe ───────────────────────────────────────────────────────


class TestUnsubscribe:
    @pytest.mark.asyncio
    async def test_unsubscribe_channel(self):
        async with InProcessBroker() as broker:
            calls = []
            await broker.subscribe_broker("ch1", lambda e: calls.append(1))
            await broker.publish("ch1", _event())
            assert calls == [1]

            await broker.unsubscribe_broker("ch1")
            await broker.publish("ch1", _event())
            assert calls == [1]  # No new calls

    @pytest.mark.asyncio
    async def test_unsubscribe_nonexistent(self):
        async with InProcessBroker() as broker:
            # Should not raise
            await broker.unsubscribe_broker("nonexistent")


# ── Introspection ─────────────────────────────────────────────────────


class TestIntrospection:
    @pytest.mark.asyncio
    async def test_channel_count(self):
        async with InProcessBroker() as broker:
            assert broker.channel_count == 0
            await broker.subscribe_broker("ch1", lambda e: None)
            await broker.subscribe_broker("ch2", lambda e: None)
            assert broker.channel_count == 2

    @pytest.mark.asyncio
    async def test_subscriber_count(self):
        async with InProcessBroker() as broker:
            assert broker.subscriber_count("ch1") == 0
            await broker.subscribe_broker("ch1", lambda e: None)
            await broker.subscribe_broker("ch1", lambda e: None)
            assert broker.subscriber_count("ch1") == 2
