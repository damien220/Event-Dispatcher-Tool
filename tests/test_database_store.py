"""Tests for DatabaseEventStore.

Uses SQLite as the real database backend via db_accessor.
"""

from __future__ import annotations

import os
import tempfile
from datetime import datetime, timedelta, timezone

import pytest

from event_dispatcher import DispatchEvent, EventPriority
from event_dispatcher.exceptions import EventStoreError

# Skip the entire module if db_accessor is not installed
db_accessor = pytest.importorskip("db_accessor")

from event_dispatcher.stores.database_store import (
    DatabaseEventStore,
    _event_to_row,
    _row_to_event,
)


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


@pytest.fixture
def db_store(tmp_path):
    """Provide a connected DatabaseEventStore backed by SQLite."""
    db_file = str(tmp_path / "test_events.db")
    store = DatabaseEventStore(
        db_type="sqlite",
        connection_details={"file": db_file},
        collection="test_events",
    )
    store.connect()
    yield store
    store.disconnect()


# ── Serialization roundtrip ───────────────────────────────────────────


class TestSerialization:
    def test_event_roundtrip(self):
        event = _event(
            correlation_id="corr-1",
            payload={"key": "value"},
            metadata={"trace": "abc"},
            event_priority=EventPriority.HIGH,
        )
        row = _event_to_row(event)
        restored = _row_to_event(row)
        assert restored.event_id == event.event_id
        assert restored.event_kind == event.event_kind
        assert restored.source == event.source
        assert restored.correlation_id == event.correlation_id
        assert restored.payload == event.payload
        assert restored.metadata == event.metadata
        assert restored.event_priority == event.event_priority

    def test_empty_correlation_roundtrip(self):
        event = _event(correlation_id=None)
        row = _event_to_row(event)
        restored = _row_to_event(row)
        assert restored.correlation_id is None


# ── Construction ──────────────────────────────────────────────────────


class TestConstruction:
    def test_not_connected_raises(self):
        store = DatabaseEventStore(
            db_type="sqlite",
            connection_details={"file": ":memory:"},
        )
        with pytest.raises(EventStoreError, match="not connected"):
            store.store(_event())

    def test_context_manager(self, tmp_path):
        db_file = str(tmp_path / "ctx.db")
        with DatabaseEventStore(
            db_type="sqlite",
            connection_details={"file": db_file},
        ) as store:
            event = _event()
            store.store(event)
            assert store.retrieve(event.event_id) is not None


# ── Store & Retrieve ──────────────────────────────────────────────────


class TestStoreAndRetrieve:
    def test_store_and_retrieve(self, db_store):
        event = _event()
        db_store.store(event)
        retrieved = db_store.retrieve(event.event_id)
        assert retrieved is not None
        assert retrieved.event_id == event.event_id
        assert retrieved.event_kind == event.event_kind

    def test_retrieve_missing(self, db_store):
        assert db_store.retrieve("nonexistent") is None

    def test_store_preserves_all_fields(self, db_store):
        event = _event(
            correlation_id="corr-123",
            payload={"amount": 99.5, "items": [1, 2, 3]},
            metadata={"user": "alice"},
            event_priority=EventPriority.CRITICAL,
        )
        db_store.store(event)
        retrieved = db_store.retrieve(event.event_id)
        assert retrieved.correlation_id == "corr-123"
        assert retrieved.payload == {"amount": 99.5, "items": [1, 2, 3]}
        assert retrieved.metadata == {"user": "alice"}
        assert retrieved.event_priority == EventPriority.CRITICAL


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

    def test_query_all(self, db_store):
        self._populate(db_store)
        results = db_store.query()
        assert len(results) == 4

    def test_query_by_event_kind(self, db_store):
        self._populate(db_store)
        results = db_store.query(event_kind="user.created")
        assert len(results) == 1

    def test_query_by_source(self, db_store):
        self._populate(db_store)
        results = db_store.query(source="shop")
        assert len(results) == 2

    def test_query_by_correlation_id(self, db_store):
        self._populate(db_store)
        results = db_store.query(correlation_id="corr-a")
        assert len(results) == 2

    def test_query_limit_and_offset(self, db_store):
        self._populate(db_store)
        page1 = db_store.query(limit=2, offset=0)
        page2 = db_store.query(limit=2, offset=2)
        assert len(page1) == 2
        assert len(page2) == 2

    def test_query_since(self, db_store):
        now = datetime.now(timezone.utc)
        old = _event(event_id="old", timestamp=now - timedelta(hours=1))
        new = _event(event_id="new", timestamp=now)
        db_store.store(old)
        db_store.store(new)
        results = db_store.query(since=now - timedelta(minutes=30))
        assert len(results) == 1
        assert results[0].event_id == "new"


# ── Remove & Clear ────────────────────────────────────────────────────


class TestRemoveAndClear:
    def test_remove_existing(self, db_store):
        event = _event()
        db_store.store(event)
        assert db_store.remove(event.event_id) is True
        assert db_store.retrieve(event.event_id) is None

    def test_remove_nonexistent(self, db_store):
        assert db_store.remove("nope") is False

    def test_clear(self, db_store):
        for i in range(3):
            db_store.store(_event(event_id=f"e-{i}"))
        removed = db_store.clear()
        assert removed == 3
        assert db_store.count() == 0


# ── Count ─────────────────────────────────────────────────────────────


class TestCount:
    def test_count(self, db_store):
        assert db_store.count() == 0
        db_store.store(_event(event_id="a"))
        db_store.store(_event(event_id="b"))
        assert db_store.count() == 2
