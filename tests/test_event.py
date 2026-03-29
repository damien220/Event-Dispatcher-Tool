"""Tests for DispatchEvent model and EventBuilder."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from event_dispatcher import DispatchEvent, EventBuilder, EventPriority


# ── DispatchEvent ──────────────────────────────────────────────────────

class TestDispatchEvent:
    def test_create_minimal(self):
        event = DispatchEvent(event_kind="test.basic")
        assert event.event_kind == "test.basic"
        assert event.source == ""
        assert event.event_id  # auto-generated, non-empty
        assert isinstance(event.timestamp, datetime)
        assert event.correlation_id is None
        assert event.payload == {}
        assert event.metadata == {}
        assert event.event_priority == EventPriority.NORMAL

    def test_create_full(self):
        ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
        event = DispatchEvent(
            event_kind="user.created",
            source="auth",
            event_id="fixed-id",
            timestamp=ts,
            correlation_id="corr-123",
            payload={"username": "alice"},
            metadata={"trace_id": "t-1"},
            event_priority=EventPriority.HIGH,
        )
        assert event.event_kind == "user.created"
        assert event.source == "auth"
        assert event.event_id == "fixed-id"
        assert event.timestamp == ts
        assert event.correlation_id == "corr-123"
        assert event.payload == {"username": "alice"}
        assert event.metadata == {"trace_id": "t-1"}
        assert event.event_priority == EventPriority.HIGH

    def test_immutable(self):
        event = DispatchEvent(event_kind="test.immutable")
        with pytest.raises(AttributeError):
            event.event_kind = "other"  # type: ignore[misc]

    def test_unique_ids(self):
        e1 = DispatchEvent(event_kind="a")
        e2 = DispatchEvent(event_kind="a")
        assert e1.event_id != e2.event_id

    def test_timestamp_is_utc(self):
        event = DispatchEvent(event_kind="a")
        assert event.timestamp.tzinfo is not None


# ── EventPriority ─────────────────────────────────────────────────────

class TestEventPriority:
    def test_ordering(self):
        assert EventPriority.LOW < EventPriority.NORMAL
        assert EventPriority.NORMAL < EventPriority.HIGH
        assert EventPriority.HIGH < EventPriority.CRITICAL

    def test_int_values(self):
        assert int(EventPriority.LOW) == 0
        assert int(EventPriority.CRITICAL) == 3


# ── EventBuilder ──────────────────────────────────────────────────────

class TestEventBuilder:
    def test_minimal_build(self):
        event = EventBuilder("order.placed").build()
        assert event.event_kind == "order.placed"
        assert event.source == ""
        assert event.event_priority == EventPriority.NORMAL

    def test_full_build(self):
        ts = datetime(2026, 6, 1, tzinfo=timezone.utc)
        event = (
            EventBuilder("order.placed")
            .with_source("shop")
            .with_event_id("custom-id")
            .with_timestamp(ts)
            .with_correlation_id("corr-999")
            .with_payload({"item": "widget"})
            .with_metadata({"region": "eu"})
            .with_priority(EventPriority.CRITICAL)
            .build()
        )
        assert event.event_kind == "order.placed"
        assert event.source == "shop"
        assert event.event_id == "custom-id"
        assert event.timestamp == ts
        assert event.correlation_id == "corr-999"
        assert event.payload == {"item": "widget"}
        assert event.metadata == {"region": "eu"}
        assert event.event_priority == EventPriority.CRITICAL

    def test_builder_is_fluent(self):
        builder = EventBuilder("x")
        assert builder.with_source("s") is builder
        assert builder.with_event_id("i") is builder
        assert builder.with_payload({}) is builder
        assert builder.with_metadata({}) is builder
        assert builder.with_priority(EventPriority.LOW) is builder
        assert builder.with_correlation_id("c") is builder

    def test_builder_produces_distinct_events(self):
        builder = EventBuilder("a").with_source("s")
        e1 = builder.build()
        e2 = builder.build()
        assert e1.event_id != e2.event_id
