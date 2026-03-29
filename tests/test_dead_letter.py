"""Tests for DeadLetterRecord and DeadLetterStore."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from event_dispatcher import DispatchEvent
from event_dispatcher.dead_letter import DeadLetterRecord, DeadLetterStore


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── DeadLetterRecord ──────────────────────────────────────────────────


class TestDeadLetterRecord:
    def test_creation(self):
        event = _event()
        record = DeadLetterRecord(
            event=event,
            reason="handler failed",
            handler_name="my_handler",
            exception_type="ValueError",
            exception_message="boom",
            attempt_count=3,
        )
        assert record.event == event
        assert record.reason == "handler failed"
        assert record.handler_name == "my_handler"
        assert record.exception_type == "ValueError"
        assert record.exception_message == "boom"
        assert record.attempt_count == 3
        assert record.record_id  # auto-generated
        assert record.failed_at  # auto-generated

    def test_frozen(self):
        record = DeadLetterRecord(event=_event())
        with pytest.raises(AttributeError):
            record.reason = "changed"  # type: ignore

    def test_defaults(self):
        record = DeadLetterRecord(event=_event())
        assert record.reason == ""
        assert record.handler_name == ""
        assert record.exception_type == ""
        assert record.exception_message == ""
        assert record.attempt_count == 1


# ── DeadLetterStore — construction ────────────────────────────────────


class TestDeadLetterStoreConstruction:
    def test_default_max_size(self):
        store = DeadLetterStore()
        assert store.max_size == 1000

    def test_custom_max_size(self):
        store = DeadLetterStore(max_size=50)
        assert store.max_size == 50

    def test_invalid_max_size(self):
        with pytest.raises(ValueError, match="max_size"):
            DeadLetterStore(max_size=0)


# ── DeadLetterStore — add & get ───────────────────────────────────────


class TestAddAndGet:
    def test_add_and_get(self):
        store = DeadLetterStore()
        record = DeadLetterRecord(event=_event(), reason="fail")
        store.add(record)
        assert store.get(record.record_id) == record

    def test_get_missing(self):
        store = DeadLetterStore()
        assert store.get("nonexistent") is None

    def test_add_from_event(self):
        store = DeadLetterStore()
        event = _event()
        exc = ValueError("test error")
        record = store.add_from_event(
            event,
            reason="handler exploded",
            handler_name="bad_handler",
            exception=exc,
            attempt_count=3,
        )
        assert record.event == event
        assert record.reason == "handler exploded"
        assert record.handler_name == "bad_handler"
        assert record.exception_type == "ValueError"
        assert record.exception_message == "test error"
        assert record.attempt_count == 3
        assert store.get(record.record_id) is not None

    def test_add_from_event_no_exception(self):
        store = DeadLetterStore()
        record = store.add_from_event(_event(), reason="timeout")
        assert record.exception_type == ""
        assert record.exception_message == ""

    def test_get_by_event_id(self):
        store = DeadLetterStore()
        event = _event(event_id="evt-1")
        store.add_from_event(event, reason="fail-1")
        store.add_from_event(event, reason="fail-2")
        store.add_from_event(_event(event_id="evt-2"), reason="other")
        results = store.get_by_event_id("evt-1")
        assert len(results) == 2
        assert all(r.event.event_id == "evt-1" for r in results)


# ── DeadLetterStore — eviction ────────────────────────────────────────


class TestEviction:
    def test_evicts_oldest_at_max_size(self):
        store = DeadLetterStore(max_size=3)
        records = []
        for i in range(5):
            r = DeadLetterRecord(event=_event(event_id=f"e-{i}"), reason=f"r-{i}")
            store.add(r)
            records.append(r)
        assert store.count() == 3
        # Oldest two should be evicted
        assert store.get(records[0].record_id) is None
        assert store.get(records[1].record_id) is None
        assert store.get(records[2].record_id) is not None
        assert store.get(records[4].record_id) is not None


# ── DeadLetterStore — list_records ────────────────────────────────────


class TestListRecords:
    def test_list_all(self):
        store = DeadLetterStore()
        for i in range(3):
            store.add_from_event(_event(event_id=f"e-{i}"), reason=f"r-{i}")
        records = store.list_records()
        assert len(records) == 3

    def test_filter_by_event_kind(self):
        store = DeadLetterStore()
        store.add_from_event(_event(kind="user.created"), reason="a")
        store.add_from_event(_event(kind="order.placed"), reason="b")
        results = store.list_records(event_kind="user.created")
        assert len(results) == 1
        assert results[0].event.event_kind == "user.created"

    def test_filter_by_handler_name(self):
        store = DeadLetterStore()
        store.add_from_event(_event(), reason="a", handler_name="h1")
        store.add_from_event(_event(), reason="b", handler_name="h2")
        results = store.list_records(handler_name="h1")
        assert len(results) == 1

    def test_filter_by_since(self):
        store = DeadLetterStore()
        now = datetime.now(timezone.utc)
        old_record = DeadLetterRecord(
            event=_event(),
            reason="old",
            failed_at=now - timedelta(hours=2),
        )
        new_record = DeadLetterRecord(
            event=_event(),
            reason="new",
            failed_at=now,
        )
        store.add(old_record)
        store.add(new_record)
        results = store.list_records(since=now - timedelta(hours=1))
        assert len(results) == 1
        assert results[0].reason == "new"

    def test_limit_and_offset(self):
        store = DeadLetterStore()
        for i in range(5):
            store.add_from_event(_event(event_id=f"e-{i}"), reason=f"r-{i}")
        page1 = store.list_records(limit=2, offset=0)
        page2 = store.list_records(limit=2, offset=2)
        assert len(page1) == 2
        assert len(page2) == 2
        assert page1[0].record_id != page2[0].record_id


# ── DeadLetterStore — remove & clear ──────────────────────────────────


class TestRemoveAndClear:
    def test_remove_existing(self):
        store = DeadLetterStore()
        record = DeadLetterRecord(event=_event(), reason="x")
        store.add(record)
        assert store.remove(record.record_id) is True
        assert store.get(record.record_id) is None

    def test_remove_nonexistent(self):
        store = DeadLetterStore()
        assert store.remove("nope") is False

    def test_clear(self):
        store = DeadLetterStore()
        for i in range(3):
            store.add_from_event(_event(), reason=f"r-{i}")
        removed = store.clear()
        assert removed == 3
        assert store.count() == 0

    def test_clear_empty(self):
        store = DeadLetterStore()
        assert store.clear() == 0


# ── Count ─────────────────────────────────────────────────────────────


class TestCount:
    def test_count(self):
        store = DeadLetterStore()
        assert store.count() == 0
        store.add_from_event(_event(), reason="a")
        store.add_from_event(_event(), reason="b")
        assert store.count() == 2
