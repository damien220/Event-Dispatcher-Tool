"""Tests for sibling package integrations."""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from unittest.mock import MagicMock, AsyncMock, patch

import pytest

from event_dispatcher import DispatchEvent, EventPriority, LocalDispatcher
from event_dispatcher.types import HandlerFailure


def _event(kind: str = "test.event", **kwargs) -> DispatchEvent:
    defaults = {"event_kind": kind, "source": "test"}
    defaults.update(kwargs)
    return DispatchEvent(**defaults)


# ═══════════════════════════════════════════════════════════════════════
# Logger integration
# ═══════════════════════════════════════════════════════════════════════


class TestLoggerIntegration:
    def test_has_logger_pkg(self):
        from event_dispatcher.integrations.logger_integration import has_logger_pkg
        # Should return a bool regardless of whether logger_pkg is installed
        assert isinstance(has_logger_pkg(), bool)

    def test_get_event_logger_returns_logger(self):
        from event_dispatcher.integrations.logger_integration import get_event_logger
        logger = get_event_logger("test_logger")
        assert logger is not None

    def test_get_event_logger_default_name(self):
        from event_dispatcher.integrations.logger_integration import get_event_logger
        logger = get_event_logger()
        assert logger is not None

    def test_event_logging_context(self):
        from event_dispatcher.integrations.logger_integration import event_logging_context
        event = _event(correlation_id="corr-1")
        with event_logging_context(event) as log:
            assert log is not None
            # Should not raise
            log.info("test message")

    def test_event_logging_context_with_extra(self):
        from event_dispatcher.integrations.logger_integration import event_logging_context
        event = _event()
        with event_logging_context(event, extra={"custom": "value"}) as log:
            log.info("test with extra")

    def test_log_event_emitted(self, caplog):
        from event_dispatcher.integrations.logger_integration import log_event_emitted
        event = _event("user.created")
        with caplog.at_level(logging.DEBUG):
            log_event_emitted(event)
        assert "user.created" in caplog.text

    def test_log_event_handled(self, caplog):
        from event_dispatcher.integrations.logger_integration import log_event_handled
        event = _event("user.created")
        with caplog.at_level(logging.DEBUG):
            log_event_handled(event, "my_handler")
        assert "my_handler" in caplog.text
        assert "user.created" in caplog.text

    def test_log_handler_error(self, caplog):
        from event_dispatcher.integrations.logger_integration import log_handler_error
        event = _event("user.created")
        exc = ValueError("test error")
        with caplog.at_level(logging.ERROR):
            log_handler_error(event, "bad_handler", exc)
        assert "bad_handler" in caplog.text
        assert "test error" in caplog.text


# ═══════════════════════════════════════════════════════════════════════
# Cache integration
# ═══════════════════════════════════════════════════════════════════════


class TestCacheIntegration:
    def test_has_cache_manager(self):
        from event_dispatcher.integrations.cache_integration import has_cache_manager
        assert isinstance(has_cache_manager(), bool)

    def test_list_cache_backends(self):
        from event_dispatcher.integrations.cache_integration import (
            has_cache_manager,
            list_cache_backends,
        )
        backends = list_cache_backends()
        assert isinstance(backends, list)
        if has_cache_manager():
            assert "memory" in backends

    def test_is_cache_backend_available(self):
        from event_dispatcher.integrations.cache_integration import (
            has_cache_manager,
            is_cache_backend_available,
        )
        if has_cache_manager():
            assert is_cache_backend_available("memory") is True
        else:
            assert is_cache_backend_available("memory") is False

    def test_create_cache_event_store(self):
        pytest.importorskip("cache_manager")
        from event_dispatcher.integrations.cache_integration import create_cache_event_store
        store = create_cache_event_store(backend="memory", ttl_seconds=60)
        event = _event()
        store.store(event)
        assert store.retrieve(event.event_id) is not None

    def test_create_event_cache(self):
        pytest.importorskip("cache_manager")
        from event_dispatcher.integrations.cache_integration import create_event_cache
        cache = create_event_cache(backend="memory")
        cache.set("test_key", "test_value")
        assert cache.get("test_key") == "test_value"


# ═══════════════════════════════════════════════════════════════════════
# Error integration
# ═══════════════════════════════════════════════════════════════════════


class TestErrorIntegration:
    def test_has_error_handler(self):
        from event_dispatcher.integrations.error_integration import has_error_handler
        assert isinstance(has_error_handler(), bool)

    def test_failure_to_structured_error_plain_exception(self):
        from event_dispatcher.integrations.error_integration import failure_to_structured_error
        failure = HandlerFailure(
            handler_name="my_handler",
            exception=ValueError("bad input"),
            elapsed_ms=1.5,
        )
        result = failure_to_structured_error(failure)
        assert result["success"] is False
        assert result["error"]["handler_name"] == "my_handler"
        assert result["error"]["message"] == "bad input"
        assert result["error"]["status_code"] == 500
        assert result["error"]["elapsed_ms"] == 1.5

    def test_failure_to_structured_error_code_mapping(self):
        from event_dispatcher.integrations.error_integration import failure_to_structured_error
        failure = HandlerFailure(
            handler_name="h",
            exception=TypeError("wrong type"),
        )
        result = failure_to_structured_error(failure)
        assert result["error"]["code"] == "TYPE_ERROR"

    def test_failure_with_base_app_exception(self):
        error_handler = pytest.importorskip("error_handler")
        from event_dispatcher.integrations.error_integration import failure_to_structured_error
        exc = error_handler.BaseAppException(
            message="custom error",
            code="CUSTOM_CODE",
            status_code=422,
            details={"field": "email"},
        )
        failure = HandlerFailure(handler_name="h", exception=exc)
        result = failure_to_structured_error(failure)
        assert result["error"]["code"] == "CUSTOM_CODE"
        assert result["error"]["status_code"] == 422
        assert result["error"]["details"] == {"field": "email"}

    def test_handle_exception_structured(self):
        from event_dispatcher.integrations.error_integration import handle_exception_structured
        result = handle_exception_structured(RuntimeError("boom"))
        assert result["status_code"] == 500
        assert result["body"]["success"] is False

    def test_classify_handler_errors(self):
        from event_dispatcher.integrations.error_integration import classify_handler_errors
        failures = [
            HandlerFailure(handler_name="h1", exception=ValueError("a")),
            HandlerFailure(handler_name="h2", exception=ValueError("b")),
            HandlerFailure(handler_name="h3", exception=TypeError("c")),
        ]
        grouped = classify_handler_errors(failures)
        assert "VALUE_ERROR" in grouped
        assert len(grouped["VALUE_ERROR"]) == 2
        assert "TYPE_ERROR" in grouped
        assert len(grouped["TYPE_ERROR"]) == 1


# ═══════════════════════════════════════════════════════════════════════
# Job Manager bridge
# ═══════════════════════════════════════════════════════════════════════


class TestJobManagerBridge:
    def test_has_job_manager(self):
        from event_dispatcher.integrations.job_manager_bridge import has_job_manager
        assert isinstance(has_job_manager(), bool)

    def test_job_event_to_dispatch_event(self):
        pytest.importorskip("job_manager")
        from job_manager import JobEvent, EventType
        from event_dispatcher.integrations.job_manager_bridge import (
            job_event_to_dispatch_event,
        )

        job_event = JobEvent(
            event_type=EventType.JOB_STARTED,
            job_id="job-123",
            job_name="data_sync",
        )
        dispatch_event = job_event_to_dispatch_event(job_event, source="scheduler")
        assert dispatch_event.event_kind == "job.job_started"
        assert dispatch_event.source == "scheduler"
        assert dispatch_event.payload["job_id"] == "job-123"
        assert dispatch_event.payload["job_name"] == "data_sync"

    def test_job_failed_gets_high_priority(self):
        pytest.importorskip("job_manager")
        from job_manager import JobEvent, EventType
        from event_dispatcher.integrations.job_manager_bridge import (
            job_event_to_dispatch_event,
        )

        job_event = JobEvent(
            event_type=EventType.JOB_FAILED,
            job_id="job-456",
            error_message="timeout",
        )
        dispatch_event = job_event_to_dispatch_event(job_event)
        assert dispatch_event.event_priority == EventPriority.HIGH
        assert dispatch_event.payload["error_message"] == "timeout"

    def test_job_event_forwarder(self):
        pytest.importorskip("job_manager")
        from job_manager import JobEvent, EventType
        from event_dispatcher.integrations.job_manager_bridge import JobEventForwarder

        dispatcher = LocalDispatcher()
        received = []
        dispatcher.subscribe("job.*", lambda e: received.append(e))

        forwarder = JobEventForwarder(dispatcher)
        job_event = JobEvent(
            event_type=EventType.JOB_SUCCEEDED,
            job_id="job-789",
            job_name="report_gen",
        )
        forwarder.on_event(job_event)

        assert len(received) == 1
        assert received[0].event_kind == "job.job_succeeded"
        assert received[0].payload["job_id"] == "job-789"

    def test_job_event_forwarder_filters_event_types(self):
        pytest.importorskip("job_manager")
        from job_manager import EventType
        from event_dispatcher.integrations.job_manager_bridge import JobEventForwarder

        forwarder = JobEventForwarder(
            dispatcher=LocalDispatcher(),
            event_types={EventType.JOB_FAILED},
        )
        assert forwarder.accepts(EventType.JOB_FAILED) is True
        assert forwarder.accepts(EventType.JOB_STARTED) is False

    def test_bind_event_trigger(self):
        pytest.importorskip("job_manager")
        from job_manager import EventTrigger
        from event_dispatcher.integrations.job_manager_bridge import bind_event_trigger

        dispatcher = LocalDispatcher()
        trigger = EventTrigger("data_ready")

        fired_payloads = []
        original_fire = trigger.fire
        trigger.fire = lambda payload=None: fired_payloads.append(payload)

        bind_event_trigger(dispatcher, "data.*", trigger)
        dispatcher.emit(_event("data.uploaded", payload={"file": "report.csv"}))

        assert len(fired_payloads) == 1
        assert fired_payloads[0]["file"] == "report.csv"

    def test_bind_event_trigger_with_mapper(self):
        pytest.importorskip("job_manager")
        from job_manager import EventTrigger
        from event_dispatcher.integrations.job_manager_bridge import bind_event_trigger

        dispatcher = LocalDispatcher()
        trigger = EventTrigger("process")

        fired_payloads = []
        trigger.fire = lambda payload=None: fired_payloads.append(payload)

        bind_event_trigger(
            dispatcher, "order.*", trigger,
            payload_mapper=lambda e: {"order_id": e.payload.get("order_id")},
        )
        dispatcher.emit(_event("order.placed", payload={"order_id": "o-1", "amount": 50}))

        assert fired_payloads == [{"order_id": "o-1"}]


# ═══════════════════════════════════════════════════════════════════════
# Notification bridge
# ═══════════════════════════════════════════════════════════════════════


class TestNotificationBridge:
    def test_has_notification_manager(self):
        from event_dispatcher.integrations.notification_bridge import has_notification_manager
        assert isinstance(has_notification_manager(), bool)

    def test_notification_rule_defaults(self):
        from event_dispatcher.integrations.notification_bridge import NotificationRule
        rule = NotificationRule(
            event_pattern="alert.*",
            recipient_id="ops-team",
        )
        assert rule.channels == ["slack"]
        assert rule.title_template == "Event: {event_kind}"

    def test_notification_rule_custom(self):
        from event_dispatcher.integrations.notification_bridge import NotificationRule
        rule = NotificationRule(
            event_pattern="order.failed",
            recipient_id="support",
            channels=["email", "slack"],
            title_template="Order failed: {event_kind}",
            body_template="Order from {source} failed (id={event_id})",
            channel_hint="email",
        )
        assert rule.channels == ["email", "slack"]
        assert rule.channel_hint == "email"

    def test_bridge_creation(self):
        pytest.importorskip("notification_manager")
        from event_dispatcher.integrations.notification_bridge import (
            EventNotificationBridge,
            NotificationRule,
        )

        dispatcher = LocalDispatcher()
        mock_manager = MagicMock()
        mock_manager.send = AsyncMock()

        rule = NotificationRule(
            event_pattern="alert.*",
            recipient_id="ops",
        )
        bridge = EventNotificationBridge(
            dispatcher=dispatcher,
            notification_manager=mock_manager,
            rules=[rule],
        )
        assert len(bridge.rules) == 1
        assert bridge.sent_count == 0

    def test_bridge_add_rule(self):
        pytest.importorskip("notification_manager")
        from event_dispatcher.integrations.notification_bridge import (
            EventNotificationBridge,
            NotificationRule,
        )

        dispatcher = LocalDispatcher()
        mock_manager = MagicMock()

        bridge = EventNotificationBridge(
            dispatcher=dispatcher,
            notification_manager=mock_manager,
        )
        bridge.add_rule(NotificationRule(
            event_pattern="error.*",
            recipient_id="dev-team",
        ))
        assert len(bridge.rules) == 1
        assert dispatcher.handler_count() == 1

    def test_bridge_builds_notification_on_emit(self):
        pytest.importorskip("notification_manager")
        from event_dispatcher.integrations.notification_bridge import (
            EventNotificationBridge,
            NotificationRule,
        )

        dispatcher = LocalDispatcher()
        mock_manager = MagicMock()
        mock_manager.send = AsyncMock()

        rule = NotificationRule(
            event_pattern="alert.*",
            recipient_id="ops",
            title_template="Alert: {event_kind}",
            body_template="From {source}: {event_kind}",
        )
        bridge = EventNotificationBridge(
            dispatcher=dispatcher,
            notification_manager=mock_manager,
            rules=[rule],
        )

        # Build notification without sending (test the build method)
        event = _event("alert.critical", source="monitor")
        notification = bridge._build_notification(event, rule)
        assert notification.title == "Alert: alert.critical"
        assert notification.body == "From monitor: alert.critical"

    def test_bridge_custom_factories(self):
        pytest.importorskip("notification_manager")
        from event_dispatcher.integrations.notification_bridge import (
            EventNotificationBridge,
            NotificationRule,
        )

        dispatcher = LocalDispatcher()
        mock_manager = MagicMock()

        rule = NotificationRule(
            event_pattern="*",
            recipient_id="admin",
            title_factory=lambda e: f"Custom: {e.event_kind.upper()}",
            body_factory=lambda e: f"Payload keys: {list(e.payload.keys())}",
        )
        bridge = EventNotificationBridge(
            dispatcher=dispatcher,
            notification_manager=mock_manager,
            rules=[rule],
        )
        event = _event("order.placed", payload={"item": "book", "qty": 2})
        notification = bridge._build_notification(event, rule)
        assert notification.title == "Custom: ORDER.PLACED"
        assert "item" in notification.body

    def test_create_notification_bridge_factory(self):
        pytest.importorskip("notification_manager")
        from event_dispatcher.integrations.notification_bridge import (
            NotificationRule,
            create_notification_bridge,
        )

        dispatcher = LocalDispatcher()
        mock_manager = MagicMock()
        rules = [NotificationRule(event_pattern="*", recipient_id="all")]
        bridge = create_notification_bridge(dispatcher, mock_manager, rules)
        assert len(bridge.rules) == 1
