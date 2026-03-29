"""Tests for the exception hierarchy."""

from __future__ import annotations

import pytest

from event_dispatcher import (
    EventBrokerError,
    EventDispatcherError,
    EventEmitError,
    EventSerializationError,
    EventStoreError,
    HandlerExecutionError,
    HandlerRegistrationError,
)


class TestExceptionHierarchy:
    def test_base_is_exception(self):
        exc = EventDispatcherError("boom")
        assert isinstance(exc, Exception)

    def test_all_inherit_from_base(self):
        subclasses = [
            EventEmitError,
            HandlerRegistrationError,
            HandlerExecutionError,
            EventStoreError,
            EventBrokerError,
            EventSerializationError,
        ]
        for cls in subclasses:
            exc = cls()
            assert isinstance(exc, EventDispatcherError)
            assert isinstance(exc, Exception)

    def test_default_messages(self):
        assert "dispatcher" in str(EventDispatcherError()).lower() or "error" in str(EventDispatcherError()).lower()
        assert EventEmitError().code == "EVENT_EMIT_ERROR"
        assert HandlerRegistrationError().code == "HANDLER_REGISTRATION_ERROR"
        assert HandlerExecutionError().code == "HANDLER_EXECUTION_ERROR"
        assert EventStoreError().code == "EVENT_STORE_ERROR"
        assert EventBrokerError().code == "EVENT_BROKER_ERROR"
        assert EventSerializationError().code == "EVENT_SERIALIZATION_ERROR"

    def test_status_codes(self):
        assert EventDispatcherError().status_code == 500
        assert HandlerRegistrationError().status_code == 400
        assert EventBrokerError().status_code == 503

    def test_details_and_previous(self):
        cause = ValueError("root cause")
        exc = EventEmitError(
            "something broke",
            details={"event_kind": "user.created"},
            previous=cause,
        )
        assert exc.details == {"event_kind": "user.created"}
        assert exc.previous is cause
        assert exc.__cause__ is cause

    def test_custom_message(self):
        exc = HandlerExecutionError("handler X failed")
        assert str(exc) == "handler X failed"
        assert exc.message == "handler X failed"

    def test_base_app_exception_integration(self):
        """Verify we integrate with BaseAppException when error_handler is installed."""
        try:
            from error_handler import BaseAppException
            exc = EventDispatcherError("test")
            assert isinstance(exc, BaseAppException)
            assert hasattr(exc, "to_dict")
        except ImportError:
            pytest.skip("error_handler not installed")
