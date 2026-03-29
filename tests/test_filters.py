"""Tests for event filter combinators."""

from __future__ import annotations

from event_dispatcher import DispatchEvent, EventPriority, match_all, match_any, negate


def _make_event(**kwargs) -> DispatchEvent:
    defaults = {"event_kind": "test.event", "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


class TestMatchAll:
    def test_all_true(self):
        pred = match_all(lambda e: True, lambda e: True)
        assert pred(_make_event()) is True

    def test_one_false(self):
        pred = match_all(lambda e: True, lambda e: False)
        assert pred(_make_event()) is False

    def test_empty_predicates(self):
        pred = match_all()
        assert pred(_make_event()) is True

    def test_single_predicate(self):
        pred = match_all(lambda e: e.event_kind == "test.event")
        assert pred(_make_event()) is True
        assert pred(_make_event(event_kind="other")) is False

    def test_payload_check(self):
        pred = match_all(
            lambda e: e.event_priority >= EventPriority.HIGH,
            lambda e: e.payload.get("region") == "us-east",
        )
        assert pred(
            _make_event(event_priority=EventPriority.HIGH, payload={"region": "us-east"})
        ) is True
        assert pred(
            _make_event(event_priority=EventPriority.LOW, payload={"region": "us-east"})
        ) is False
        assert pred(
            _make_event(event_priority=EventPriority.CRITICAL, payload={"region": "eu"})
        ) is False


class TestMatchAny:
    def test_one_true(self):
        pred = match_any(lambda e: False, lambda e: True)
        assert pred(_make_event()) is True

    def test_all_false(self):
        pred = match_any(lambda e: False, lambda e: False)
        assert pred(_make_event()) is False

    def test_empty_predicates(self):
        pred = match_any()
        assert pred(_make_event()) is False

    def test_first_match_short_circuits(self):
        calls = []

        def pred_a(e):
            calls.append("a")
            return True

        def pred_b(e):
            calls.append("b")
            return True

        pred = match_any(pred_a, pred_b)
        assert pred(_make_event()) is True
        assert calls == ["a"]  # short-circuited, b not called


class TestNegate:
    def test_inverts_true(self):
        pred = negate(lambda e: True)
        assert pred(_make_event()) is False

    def test_inverts_false(self):
        pred = negate(lambda e: False)
        assert pred(_make_event()) is True

    def test_composed(self):
        is_high = lambda e: e.event_priority >= EventPriority.HIGH
        is_not_high = negate(is_high)
        assert is_not_high(_make_event(event_priority=EventPriority.LOW)) is True
        assert is_not_high(_make_event(event_priority=EventPriority.CRITICAL)) is False


class TestCombinatorComposition:
    def test_match_all_with_negate(self):
        pred = match_all(
            lambda e: e.source == "test",
            negate(lambda e: e.event_kind == "skip.this"),
        )
        assert pred(_make_event(source="test", event_kind="ok.event")) is True
        assert pred(_make_event(source="test", event_kind="skip.this")) is False

    def test_match_any_with_match_all(self):
        pred = match_any(
            match_all(lambda e: e.source == "a", lambda e: e.event_priority == EventPriority.HIGH),
            match_all(lambda e: e.source == "b", lambda e: e.event_priority == EventPriority.LOW),
        )
        assert pred(_make_event(source="a", event_priority=EventPriority.HIGH)) is True
        assert pred(_make_event(source="b", event_priority=EventPriority.LOW)) is True
        assert pred(_make_event(source="a", event_priority=EventPriority.LOW)) is False
