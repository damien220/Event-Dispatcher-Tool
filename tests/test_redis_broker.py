"""Tests for RedisEventBroker.

These tests require a running Redis instance.  They are skipped
automatically if Redis is not available or db_accessor is not installed.
"""

from __future__ import annotations

import asyncio

import pytest

from event_dispatcher import DispatchEvent
from event_dispatcher.exceptions import EventBrokerError

# Skip if db_accessor is not installed
db_accessor = pytest.importorskip("db_accessor")

from event_dispatcher.brokers.redis_broker import RedisEventBroker


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


def _redis_available() -> bool:
    """Check if a Redis server is accessible on localhost:6379."""
    try:
        db = db_accessor.get_database("redis")
        db.connect({"host": "localhost", "port": 6379, "db": 15})
        db.disconnect()
        return True
    except Exception:
        return False


skip_no_redis = pytest.mark.skipif(
    not _redis_available(),
    reason="Redis server not available on localhost:6379",
)


# ── Construction ──────────────────────────────────────────────────────


class TestConstruction:
    def test_default_params(self):
        broker = RedisEventBroker()
        assert broker.is_connected() is False

    def test_custom_params(self):
        broker = RedisEventBroker(
            host="custom-host",
            port=6380,
            db_number=5,
            channel_prefix="myapp:",
        )
        assert broker.is_connected() is False


# ── Not connected errors ──────────────────────────────────────────────


class TestNotConnected:
    @pytest.mark.asyncio
    async def test_publish_before_connect(self):
        broker = RedisEventBroker()
        with pytest.raises(EventBrokerError, match="not connected"):
            await broker.publish("ch", _event())

    @pytest.mark.asyncio
    async def test_subscribe_before_connect(self):
        broker = RedisEventBroker()
        with pytest.raises(EventBrokerError, match="not connected"):
            await broker.subscribe_broker("ch", lambda e: None)

    @pytest.mark.asyncio
    async def test_unsubscribe_before_connect(self):
        broker = RedisEventBroker()
        with pytest.raises(EventBrokerError, match="not connected"):
            await broker.unsubscribe_broker("ch")


# ── Integration tests (require Redis) ─────────────────────────────────


@skip_no_redis
class TestRedisIntegration:
    @pytest.mark.asyncio
    async def test_connect_and_disconnect(self):
        broker = RedisEventBroker(db_number=15, channel_prefix="test:")
        await broker.connect()
        assert broker.is_connected() is True
        await broker.disconnect()
        assert broker.is_connected() is False

    @pytest.mark.asyncio
    async def test_context_manager(self):
        async with RedisEventBroker(db_number=15, channel_prefix="test:") as broker:
            assert broker.is_connected() is True
        assert broker.is_connected() is False

    @pytest.mark.asyncio
    async def test_publish_and_receive(self):
        received = []
        broker = RedisEventBroker(db_number=15, channel_prefix="test:")
        await broker.connect()

        await broker.subscribe_broker("events", lambda e: received.append(e.event_kind))
        # Small delay for subscription to be active
        await asyncio.sleep(0.1)

        await broker.publish("events", _event("hello.world"))
        # Give the listener thread time to process
        await asyncio.sleep(0.3)

        await broker.disconnect()
        assert "hello.world" in received

    @pytest.mark.asyncio
    async def test_unsubscribe_stops_delivery(self):
        received = []
        broker = RedisEventBroker(db_number=15, channel_prefix="test:")
        await broker.connect()

        await broker.subscribe_broker("ch1", lambda e: received.append(1))
        await asyncio.sleep(0.1)

        await broker.publish("ch1", _event())
        await asyncio.sleep(0.2)

        await broker.unsubscribe_broker("ch1")
        await asyncio.sleep(0.1)

        count_before = len(received)
        await broker.publish("ch1", _event())
        await asyncio.sleep(0.2)

        await broker.disconnect()
        assert len(received) == count_before
