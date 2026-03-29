"""Tests for the middleware pipeline and all built-in middleware."""

from __future__ import annotations

import logging
import time

import pytest

from event_dispatcher import (
    BaseEventMiddleware,
    CorrelationMiddleware,
    DispatchEvent,
    DispatchTimingMiddleware,
    EmitOutcome,
    ErrorStrategy,
    EventGateMiddleware,
    EventLoggingMiddleware,
    EventPriority,
    HandlerRetryMiddleware,
    LocalDispatcher,
)


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ── Middleware pipeline wiring ─────────────────────────────────────────


class TestMiddlewarePipeline:
    def test_use_middleware_registers(self):
        d = LocalDispatcher()
        mw = CorrelationMiddleware()
        d.use_middleware(mw)
        assert len(d.middleware) == 1

    def test_middleware_property_returns_copy(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        stack = d.middleware
        stack.clear()
        assert len(d.middleware) == 1  # original unaffected

    def test_before_emit_can_modify_event(self):
        """Middleware can replace the event (frozen dataclass replace)."""
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        d.emit(_event())
        assert received[0].correlation_id is not None

    def test_before_emit_can_suppress_event(self):
        """Returning None from before_emit suppresses dispatch."""

        class SuppressAll(BaseEventMiddleware):
            def before_emit(self, event):
                return None

            def after_emit(self, event, outcome):
                pass

        d = LocalDispatcher()
        d.use_middleware(SuppressAll())
        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))
        outcome = d.emit(_event())
        assert calls == []
        assert outcome.handlers_invoked == 0

    def test_after_emit_receives_outcome(self):
        captured = []

        class CaptureOutcome(BaseEventMiddleware):
            def before_emit(self, event):
                return event

            def after_emit(self, event, outcome):
                captured.append(outcome)

        d = LocalDispatcher()
        d.use_middleware(CaptureOutcome())
        d.subscribe("test.event", lambda e: None)
        d.emit(_event())
        assert len(captured) == 1
        assert captured[0].handlers_invoked == 1

    def test_middleware_order_before_emit(self):
        """before_emit runs in registration order."""
        order = []

        class TrackOrder(BaseEventMiddleware):
            def __init__(self, name):
                self._name = name

            def before_emit(self, event):
                order.append(f"before:{self._name}")
                return event

            def after_emit(self, event, outcome):
                order.append(f"after:{self._name}")

        d = LocalDispatcher()
        d.use_middleware(TrackOrder("A"))
        d.use_middleware(TrackOrder("B"))
        d.subscribe("test.event", lambda e: None)
        d.emit(_event())
        assert order == ["before:A", "before:B", "after:B", "after:A"]

    def test_suppressed_event_skips_after_emit(self):
        after_calls = []

        class SuppressMiddleware(BaseEventMiddleware):
            def before_emit(self, event):
                return None

            def after_emit(self, event, outcome):
                after_calls.append("should not happen")

        d = LocalDispatcher()
        d.use_middleware(SuppressMiddleware())
        d.emit(_event())
        assert after_calls == []

    @pytest.mark.asyncio
    async def test_middleware_works_with_emit_async(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        await d.emit_async(_event())
        assert received[0].correlation_id is not None

    def test_multiple_middleware_chained(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        d.use_middleware(EventLoggingMiddleware())

        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        d.emit(_event())
        assert received[0].correlation_id is not None


# ── CorrelationMiddleware ──────────────────────────────────────────────


class TestCorrelationMiddleware:
    def test_assigns_correlation_id_when_missing(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        d.emit(_event())
        assert received[0].correlation_id is not None
        assert len(received[0].correlation_id) > 0

    def test_preserves_existing_correlation_id(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("test.event", lambda e: received.append(e))
        d.emit(_event(correlation_id="my-corr-id"))
        assert received[0].correlation_id == "my-corr-id"

    def test_custom_id_factory(self):
        counter = {"n": 0}

        def factory():
            counter["n"] += 1
            return f"corr-{counter['n']}"

        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware(id_factory=factory))
        received = []
        d.subscribe("*", lambda e: received.append(e))
        d.emit(_event())
        d.emit(_event())
        assert received[0].correlation_id == "corr-1"
        assert received[1].correlation_id == "corr-2"

    def test_different_events_get_different_ids(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        received = []
        d.subscribe("*", lambda e: received.append(e))
        d.emit(_event("a"))
        d.emit(_event("b"))
        assert received[0].correlation_id != received[1].correlation_id


# ── EventLoggingMiddleware ─────────────────────────────────────────────


class TestEventLoggingMiddleware:
    def test_logs_emission(self, caplog):
        d = LocalDispatcher()
        d.use_middleware(EventLoggingMiddleware(
            logger_name="test.logging_mw",
            log_level=logging.INFO,
        ))
        d.subscribe("test.event", lambda e: None)

        with caplog.at_level(logging.INFO, logger="test.logging_mw"):
            d.emit(_event())

        assert any("Emitting event" in r.message for r in caplog.records)
        assert any("dispatched to" in r.message for r in caplog.records)

    def test_logs_handler_errors(self, caplog):
        d = LocalDispatcher()
        d.use_middleware(EventLoggingMiddleware(
            logger_name="test.logging_mw",
            error_level=logging.WARNING,
        ))

        def bad(e):
            raise ValueError("boom")

        d.subscribe("test.event", bad)

        with caplog.at_level(logging.WARNING, logger="test.logging_mw"):
            d.emit(_event())

        assert any("failed" in r.message.lower() for r in caplog.records)

    def test_log_payloads_option(self, caplog):
        d = LocalDispatcher()
        d.use_middleware(EventLoggingMiddleware(
            logger_name="test.logging_mw",
            log_payloads=True,
            log_level=logging.INFO,
        ))
        d.subscribe("test.event", lambda e: None)

        with caplog.at_level(logging.INFO, logger="test.logging_mw"):
            d.emit(_event(payload={"secret": "value"}))

        # The extra dict should contain payload
        log_extras = [r.__dict__ for r in caplog.records if "Emitting" in r.message]
        assert len(log_extras) > 0

    def test_does_not_suppress_events(self):
        d = LocalDispatcher()
        d.use_middleware(EventLoggingMiddleware())
        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))
        d.emit(_event())
        assert calls == [1]


# ── DispatchTimingMiddleware ───────────────────────────────────────────


class TestDispatchTimingMiddleware:
    def test_no_warning_under_threshold(self, caplog):
        d = LocalDispatcher()
        d.use_middleware(DispatchTimingMiddleware(
            slow_threshold_ms=10000,
            logger_name="test.timing_mw",
        ))
        d.subscribe("test.event", lambda e: None)

        with caplog.at_level(logging.WARNING, logger="test.timing_mw"):
            d.emit(_event())

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warnings) == 0

    def test_warns_when_slow(self, caplog):
        d = LocalDispatcher()
        d.use_middleware(DispatchTimingMiddleware(
            slow_threshold_ms=0.001,  # extremely low threshold
            logger_name="test.timing_mw",
        ))

        def slow_handler(e):
            time.sleep(0.01)

        d.subscribe("test.event", slow_handler)

        with caplog.at_level(logging.WARNING, logger="test.timing_mw"):
            d.emit(_event())

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warnings) >= 1
        assert "slow" in warnings[0].message.lower()

    def test_disabled_threshold(self, caplog):
        """threshold=0 means no warning ever."""
        d = LocalDispatcher()
        d.use_middleware(DispatchTimingMiddleware(
            slow_threshold_ms=0,
            logger_name="test.timing_mw",
        ))

        def slow_handler(e):
            time.sleep(0.01)

        d.subscribe("test.event", slow_handler)

        with caplog.at_level(logging.WARNING, logger="test.timing_mw"):
            d.emit(_event())

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert len(warnings) == 0

    def test_does_not_suppress_events(self):
        d = LocalDispatcher()
        d.use_middleware(DispatchTimingMiddleware())
        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))
        d.emit(_event())
        assert calls == [1]


# ── HandlerRetryMiddleware ─────────────────────────────────────────────


class TestHandlerRetryMiddleware:
    def test_tracks_retry_eligible_failures(self, caplog):
        d = LocalDispatcher()
        retry_mw = HandlerRetryMiddleware(
            max_attempts=3,
            logger_name="test.retry_mw",
        )
        d.use_middleware(retry_mw)

        def bad(e):
            raise ValueError("fail")

        d.subscribe("test.event", bad)

        with caplog.at_level(logging.INFO, logger="test.retry_mw"):
            d.emit(_event("test.event", event_id="evt-1"))

        assert "evt-1" in retry_mw.retry_counts
        assert any("eligible for retry" in r.message for r in caplog.records)

    def test_exhausted_retries_logged_as_warning(self, caplog):
        d = LocalDispatcher()
        retry_mw = HandlerRetryMiddleware(
            max_attempts=1,
            logger_name="test.retry_mw",
        )
        d.use_middleware(retry_mw)

        def bad(e):
            raise ValueError("fail")

        d.subscribe("test.event", bad)

        with caplog.at_level(logging.INFO, logger="test.retry_mw"):
            # First emit: attempt 1 tracked
            d.emit(_event("test.event", event_id="evt-1"))

        with caplog.at_level(logging.WARNING, logger="test.retry_mw"):
            # Second emit same event: exhausted
            d.emit(_event("test.event", event_id="evt-1"))

        warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
        assert any("exhausted" in r.message for r in warnings)

    def test_no_errors_clears_state(self):
        d = LocalDispatcher()
        retry_mw = HandlerRetryMiddleware(max_attempts=3)
        d.use_middleware(retry_mw)

        d.subscribe("test.event", lambda e: None)
        d.emit(_event("test.event", event_id="evt-clean"))
        assert "evt-clean" not in retry_mw.retry_counts

    def test_clear_state(self):
        d = LocalDispatcher()
        retry_mw = HandlerRetryMiddleware(max_attempts=3)
        d.use_middleware(retry_mw)

        def bad(e):
            raise ValueError("x")

        d.subscribe("test.event", bad)
        d.emit(_event("test.event", event_id="evt-1"))
        assert len(retry_mw.retry_counts) > 0

        retry_mw.clear_state()
        assert len(retry_mw.retry_counts) == 0

    def test_max_attempts_property(self):
        mw = HandlerRetryMiddleware(max_attempts=5)
        assert mw.max_attempts == 5


# ── EventGateMiddleware ────────────────────────────────────────────────


class TestEventGateMiddleware:
    def test_dedup_suppresses_duplicate_id(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True, dedup_ttl_seconds=60)
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        event = _event(event_id="dup-1")
        d.emit(event)
        d.emit(event)  # same event_id
        assert calls == [1]
        assert gate.suppressed_dedup == 1

    def test_dedup_allows_different_ids(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True)
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        d.emit(_event(event_id="a"))
        d.emit(_event(event_id="b"))
        assert calls == [1, 1]
        assert gate.suppressed_dedup == 0

    def test_dedup_ttl_expires(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True, dedup_ttl_seconds=0.05)
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        event = _event(event_id="ttl-1")
        d.emit(event)
        time.sleep(0.1)  # wait for TTL to expire
        d.emit(event)
        assert calls == [1, 1]

    def test_dedup_disabled(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=False)
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        event = _event(event_id="no-dedup")
        d.emit(event)
        d.emit(event)
        assert calls == [1, 1]

    def test_rate_limit_suppresses_excess(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(
            dedup_enabled=False,
            rate_limit_enabled=True,
            rate_limit_per_second=2,
        )
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        for _ in range(5):
            d.emit(_event())  # unique IDs each time

        assert len(calls) == 2
        assert gate.suppressed_rate == 3

    def test_rate_limit_per_kind(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(
            dedup_enabled=False,
            rate_limit_enabled=True,
            rate_limit_per_second=1,
        )
        d.use_middleware(gate)

        calls = []
        d.subscribe("*", lambda e: calls.append(e.event_kind))

        d.emit(_event("kind_a"))
        d.emit(_event("kind_a"))  # suppressed
        d.emit(_event("kind_b"))  # different kind, passes
        d.emit(_event("kind_b"))  # suppressed

        assert calls == ["kind_a", "kind_b"]

    def test_rate_limit_window_resets(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(
            dedup_enabled=False,
            rate_limit_enabled=True,
            rate_limit_per_second=1,
        )
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        d.emit(_event())
        d.emit(_event())  # suppressed
        time.sleep(1.1)  # wait for window reset
        d.emit(_event())  # should pass
        assert len(calls) == 2

    def test_clear_state(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True, rate_limit_enabled=True, rate_limit_per_second=1)
        d.use_middleware(gate)
        d.subscribe("test.event", lambda e: None)

        event = _event(event_id="clear-1")
        d.emit(event)
        d.emit(event)  # dedup suppressed
        assert gate.suppressed_dedup == 1

        gate.clear_state()
        assert gate.suppressed_dedup == 0
        assert gate.suppressed_rate == 0

    @pytest.mark.asyncio
    async def test_dedup_works_with_emit_async(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True)
        d.use_middleware(gate)

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        event = _event(event_id="async-dup")
        await d.emit_async(event)
        await d.emit_async(event)
        assert calls == [1]
        assert gate.suppressed_dedup == 1


# ── Combined middleware stack ──────────────────────────────────────────


class TestCombinedMiddleware:
    def test_full_stack(self):
        d = LocalDispatcher()
        d.use_middleware(CorrelationMiddleware())
        d.use_middleware(EventLoggingMiddleware())
        d.use_middleware(DispatchTimingMiddleware(slow_threshold_ms=10000))

        received = []
        d.subscribe("user.created", lambda e: received.append(e))
        d.emit(_event("user.created", payload={"name": "alice"}))

        assert len(received) == 1
        assert received[0].correlation_id is not None

    def test_gate_before_correlation(self):
        """Gate suppresses before correlation assigns an ID."""
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True)
        d.use_middleware(gate)
        d.use_middleware(CorrelationMiddleware())

        calls = []
        d.subscribe("test.event", lambda e: calls.append(1))

        event = _event(event_id="gate-first")
        d.emit(event)
        d.emit(event)
        assert calls == [1]

    def test_suppressed_event_counted_in_stats(self):
        d = LocalDispatcher()
        gate = EventGateMiddleware(dedup_enabled=True)
        d.use_middleware(gate)
        d.subscribe("test.event", lambda e: None)

        event = _event(event_id="stat-dup")
        d.emit(event)
        d.emit(event)

        stats = d.get_stats()
        assert stats.total_filtered >= 1
