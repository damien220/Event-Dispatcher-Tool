"""Tests for InMemoryEventStore."""

from __future__ import annotations

import time
from datetime import datetime, timedelta, timezone

import pytest

from event_dispatcher import DispatchEvent, EventPriority
from event_dispatcher.stores.memory_store import InMemoryEventStore
from event_dispatcher.exceptions import EventStoreError


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── Construction ──────────────────────────────────────────────────────


class TestConstruction:
    def test_defaults(self):
        store = InMemoryEventStore()
        assert store.count() == 0

    def test_max_size_validation(self):
        with pytest.raises(EventStoreError, match="max_size"):
            InMemoryEventStore(max_size=0)

    def test_ttl_validation(self):
        with pytest.raises(EventStoreError, match="ttl_seconds"):
            InMemoryEventStore(ttl_seconds=-1)


# ── Store & Retrieve ──────────────────────────────────────────────────


class TestStoreAndRetrieve:
    def test_store_and_retrieve(self):
        store = InMemoryEventStore()
        event = _event()
        store.store(event)
        assert store.retrieve(event.event_id) == event

    def test_retrieve_missing_returns_none(self):
        store = InMemoryEventStore()
        assert store.retrieve("nonexistent") is None

    def test_store_multiple(self):
        store = InMemoryEventStore()
        events = [_event(event_id=f"e-{i}") for i in range(5)]
        for e in events:
            store.store(e)
        assert store.count() == 5
        for e in events:
            assert store.retrieve(e.event_id) == e

    def test_store_overwrites_duplicate_id(self):
        store = InMemoryEventStore()
        e1 = _event(event_id="same-id", source="first")
        e2 = _event(event_id="same-id", source="second")
        store.store(e1)
        store.store(e2)
        assert store.count() == 1
        assert store.retrieve("same-id").source == "second"


# ── Max size eviction ─────────────────────────────────────────────────


class TestMaxSize:
    def test_evicts_oldest(self):
        store = InMemoryEventStore(max_size=3)
        for i in range(5):
            store.store(_event(event_id=f"e-{i}"))
        assert store.count() == 3
        # Oldest two should be evicted
        assert store.retrieve("e-0") is None
        assert store.retrieve("e-1") is None
        assert store.retrieve("e-2") is not None
        assert store.retrieve("e-3") is not None
        assert store.retrieve("e-4") is not None

    def test_max_size_one(self):
        store = InMemoryEventStore(max_size=1)
        store.store(_event(event_id="a"))
        store.store(_event(event_id="b"))
        assert store.count() == 1
        assert store.retrieve("a") is None
        assert store.retrieve("b") is not None


# ── TTL expiration ────────────────────────────────────────────────────


class TestTTL:
    def test_expired_event_not_retrieved(self):
        store = InMemoryEventStore(ttl_seconds=0)
        store.store(_event(event_id="exp"))
        # ttl_seconds=0 means everything expires immediately
        time.sleep(0.01)
        assert store.retrieve("exp") is None

    def test_non_expired_event_retrieved(self):
        store = InMemoryEventStore(ttl_seconds=60)
        event = _event()
        store.store(event)
        assert store.retrieve(event.event_id) == event

    def test_count_excludes_expired(self):
        store = InMemoryEventStore(ttl_seconds=0)
        store.store(_event(event_id="a"))
        store.store(_event(event_id="b"))
        time.sleep(0.01)
        assert store.count() == 0


# ── Query ─────────────────────────────────────────────────────────────


class TestQuery:
    def _populate(self, store: InMemoryEventStore) -> list[DispatchEvent]:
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

    def test_query_all(self):
        store = InMemoryEventStore()
        self._populate(store)
        results = store.query()
        assert len(results) == 4

    def test_query_by_event_kind(self):
        store = InMemoryEventStore()
        self._populate(store)
        results = store.query(event_kind="user.created")
        assert len(results) == 1
        assert results[0].event_id == "q-1"

    def test_query_by_source(self):
        store = InMemoryEventStore()
        self._populate(store)
        results = store.query(source="shop")
        assert len(results) == 2

    def test_query_by_correlation_id(self):
        store = InMemoryEventStore()
        self._populate(store)
        results = store.query(correlation_id="corr-a")
        assert len(results) == 2

    def test_query_since(self):
        store = InMemoryEventStore()
        now = datetime.now(timezone.utc)
        old = _event(event_id="old", timestamp=now - timedelta(hours=1))
        new = _event(event_id="new", timestamp=now)
        store.store(old)
        store.store(new)
        results = store.query(since=now - timedelta(minutes=30))
        assert len(results) == 1
        assert results[0].event_id == "new"

    def test_query_until(self):
        store = InMemoryEventStore()
        now = datetime.now(timezone.utc)
        old = _event(event_id="old", timestamp=now - timedelta(hours=1))
        new = _event(event_id="new", timestamp=now)
        store.store(old)
        store.store(new)
        results = store.query(until=now - timedelta(minutes=30))
        assert len(results) == 1
        assert results[0].event_id == "old"

    def test_query_limit_and_offset(self):
        store = InMemoryEventStore()
        self._populate(store)
        page1 = store.query(limit=2, offset=0)
        page2 = store.query(limit=2, offset=2)
        assert len(page1) == 2
        assert len(page2) == 2
        assert page1[0].event_id != page2[0].event_id

    def test_query_no_match(self):
        store = InMemoryEventStore()
        self._populate(store)
        results = store.query(event_kind="nonexistent")
        assert results == []


# ── Remove & Clear ────────────────────────────────────────────────────


class TestRemoveAndClear:
    def test_remove_existing(self):
        store = InMemoryEventStore()
        event = _event()
        store.store(event)
        assert store.remove(event.event_id) is True
        assert store.retrieve(event.event_id) is None
        assert store.count() == 0

    def test_remove_nonexistent(self):
        store = InMemoryEventStore()
        assert store.remove("nope") is False

    def test_clear(self):
        store = InMemoryEventStore()
        for i in range(5):
            store.store(_event(event_id=f"e-{i}"))
        removed = store.clear()
        assert removed == 5
        assert store.count() == 0

    def test_clear_empty(self):
        store = InMemoryEventStore()
        assert store.clear() == 0
