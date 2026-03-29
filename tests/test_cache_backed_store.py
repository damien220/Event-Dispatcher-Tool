"""Tests for CacheBackedEventStore.

Uses the in-memory cache backend from cache_manager.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from event_dispatcher import DispatchEvent, EventPriority
from event_dispatcher.exceptions import EventStoreError

# Skip the entire module if cache_manager is not installed
cache_manager = pytest.importorskip("cache_manager")

from event_dispatcher.stores.cache_backed_store import CacheBackedEventStore


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


@pytest.fixture
def cache_store():
    """Provide a CacheBackedEventStore using the in-memory backend."""
    return CacheBackedEventStore(backend="memory")


# ── Store & Retrieve ──────────────────────────────────────────────────


class TestStoreAndRetrieve:
    def test_store_and_retrieve(self, cache_store):
        event = _event()
        cache_store.store(event)
        retrieved = cache_store.retrieve(event.event_id)
        assert retrieved is not None
        assert retrieved.event_id == event.event_id
        assert retrieved.event_kind == event.event_kind

    def test_retrieve_missing(self, cache_store):
        assert cache_store.retrieve("nonexistent") is None

    def test_store_preserves_fields(self, cache_store):
        event = _event(
            correlation_id="corr-1",
            payload={"key": "value", "nested": {"a": 1}},
            metadata={"trace": "xyz"},
            event_priority=EventPriority.HIGH,
        )
        cache_store.store(event)
        retrieved = cache_store.retrieve(event.event_id)
        assert retrieved.correlation_id == "corr-1"
        assert retrieved.payload == {"key": "value", "nested": {"a": 1}}
        assert retrieved.metadata == {"trace": "xyz"}
        assert retrieved.event_priority == EventPriority.HIGH

    def test_store_multiple(self, cache_store):
        events = [_event(event_id=f"e-{i}") for i in range(5)]
        for e in events:
            cache_store.store(e)
        assert cache_store.count() == 5
        for e in events:
            assert cache_store.retrieve(e.event_id) is not None


# ── Query ─────────────────────────────────────────────────────────────


class TestQuery:
    def _populate(self, store):
        events = [
            _event(kind="user.created", source="auth", event_id="q-1",
                   correlation_id="corr-a"),
            _event(kind="user.deleted", source="auth", event_id="q-2"),
            _event(kind="order.placed", source="shop", event_id="q-3",
                   correlation_id="corr-a"),
            _event(kind="order.shipped", source="shop", event_id="q-4"),
        ]
        for e in events:
            store.store(e)
        return events

    def test_query_all(self, cache_store):
        self._populate(cache_store)
        results = cache_store.query()
        assert len(results) == 4

    def test_query_by_event_kind(self, cache_store):
        self._populate(cache_store)
        results = cache_store.query(event_kind="user.created")
        assert len(results) == 1
        assert results[0].event_id == "q-1"

    def test_query_by_source(self, cache_store):
        self._populate(cache_store)
        results = cache_store.query(source="shop")
        assert len(results) == 2

    def test_query_by_correlation_id(self, cache_store):
        self._populate(cache_store)
        results = cache_store.query(correlation_id="corr-a")
        assert len(results) == 2

    def test_query_limit_and_offset(self, cache_store):
        self._populate(cache_store)
        page1 = cache_store.query(limit=2, offset=0)
        page2 = cache_store.query(limit=2, offset=2)
        assert len(page1) == 2
        assert len(page2) == 2

    def test_query_since(self, cache_store):
        now = datetime.now(timezone.utc)
        old = _event(event_id="old", timestamp=now - timedelta(hours=1))
        new = _event(event_id="new", timestamp=now)
        cache_store.store(old)
        cache_store.store(new)
        results = cache_store.query(since=now - timedelta(minutes=30))
        assert len(results) == 1
        assert results[0].event_id == "new"

    def test_query_no_match(self, cache_store):
        self._populate(cache_store)
        results = cache_store.query(event_kind="nonexistent")
        assert results == []


# ── Remove & Clear ────────────────────────────────────────────────────


class TestRemoveAndClear:
    def test_remove_existing(self, cache_store):
        event = _event()
        cache_store.store(event)
        assert cache_store.remove(event.event_id) is True
        assert cache_store.retrieve(event.event_id) is None

    def test_remove_nonexistent(self, cache_store):
        assert cache_store.remove("nope") is False

    def test_clear(self, cache_store):
        for i in range(3):
            cache_store.store(_event(event_id=f"e-{i}"))
        removed = cache_store.clear()
        assert removed == 3
        assert cache_store.count() == 0


# ── Count ─────────────────────────────────────────────────────────────


class TestCount:
    def test_count_empty(self, cache_store):
        assert cache_store.count() == 0

    def test_count_after_operations(self, cache_store):
        cache_store.store(_event(event_id="a"))
        cache_store.store(_event(event_id="b"))
        assert cache_store.count() == 2
        cache_store.remove("a")
        assert cache_store.count() == 1
