"""Tests for event serialization/deserialization."""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from event_dispatcher import DispatchEvent, EventPriority
from event_dispatcher.event_serialization import (
    event_from_dict,
    event_from_json,
    event_to_dict,
    event_to_json,
)
from event_dispatcher.exceptions import EventSerializationError


def _event(**kwargs) -> DispatchEvent:
    defaults = {"event_kind": "test.event", "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── JSON roundtrip ────────────────────────────────────────────────────


class TestJsonRoundtrip:
    def test_basic_roundtrip(self):
        event = _event()
        json_str = event_to_json(event)
        restored = event_from_json(json_str)
        assert restored.event_id == event.event_id
        assert restored.event_kind == event.event_kind
        assert restored.source == event.source

    def test_full_fields_roundtrip(self):
        event = _event(
            correlation_id="corr-123",
            payload={"amount": 42.5, "items": [1, 2, 3]},
            metadata={"trace_id": "abc"},
            event_priority=EventPriority.CRITICAL,
        )
        restored = event_from_json(event_to_json(event))
        assert restored.correlation_id == "corr-123"
        assert restored.payload == {"amount": 42.5, "items": [1, 2, 3]}
        assert restored.metadata == {"trace_id": "abc"}
        assert restored.event_priority == EventPriority.CRITICAL

    def test_timestamp_preserved(self):
        now = datetime.now(timezone.utc)
        event = _event(timestamp=now)
        restored = event_from_json(event_to_json(event))
        assert restored.timestamp == now

    def test_none_correlation_id(self):
        event = _event(correlation_id=None)
        restored = event_from_json(event_to_json(event))
        assert restored.correlation_id is None

    def test_empty_payload(self):
        event = _event(payload={})
        restored = event_from_json(event_to_json(event))
        assert restored.payload == {}


# ── Dict roundtrip ────────────────────────────────────────────────────


class TestDictRoundtrip:
    def test_basic_roundtrip(self):
        event = _event()
        data = event_to_dict(event)
        assert isinstance(data, dict)
        restored = event_from_dict(data)
        assert restored.event_id == event.event_id
        assert restored.event_kind == event.event_kind

    def test_full_fields(self):
        event = _event(
            correlation_id="corr-1",
            payload={"key": "value"},
            event_priority=EventPriority.HIGH,
        )
        data = event_to_dict(event)
        restored = event_from_dict(data)
        assert restored.correlation_id == "corr-1"
        assert restored.payload == {"key": "value"}
        assert restored.event_priority == EventPriority.HIGH

    def test_timestamp_is_isoformat_string(self):
        event = _event()
        data = event_to_dict(event)
        assert isinstance(data["timestamp"], str)


# ── Error handling ────────────────────────────────────────────────────


class TestErrorHandling:
    def test_invalid_json_string(self):
        with pytest.raises(EventSerializationError, match="Invalid JSON"):
            event_from_json("not valid json")

    def test_missing_required_field(self):
        with pytest.raises(EventSerializationError, match="Malformed"):
            event_from_json('{"source": "test"}')

    def test_invalid_dict_missing_fields(self):
        with pytest.raises(EventSerializationError, match="Malformed"):
            event_from_dict({"source": "test"})

    def test_event_to_json_returns_string(self):
        result = event_to_json(_event())
        assert isinstance(result, str)

    def test_from_json_with_none(self):
        with pytest.raises(EventSerializationError):
            event_from_json(None)  # type: ignore
