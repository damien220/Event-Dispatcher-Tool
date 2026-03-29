"""Tests for the dispatcher factory."""

from __future__ import annotations

import pytest

from event_dispatcher import (
    AbstractEventDispatcher,
    LocalDispatcher,
    create_dispatcher,
    is_dispatcher_available,
    list_dispatcher_types,
    register_dispatcher,
)


class TestCreateDispatcher:
    def test_create_local(self):
        d = create_dispatcher("local")
        assert isinstance(d, LocalDispatcher)

    def test_default_is_local(self):
        d = create_dispatcher()
        assert isinstance(d, LocalDispatcher)

    def test_unknown_kind_raises(self):
        with pytest.raises(ValueError, match="Unknown dispatcher kind"):
            create_dispatcher("nonexistent")

    def test_error_message_lists_available(self):
        with pytest.raises(ValueError, match="local"):
            create_dispatcher("nope")


class TestListDispatcherTypes:
    def test_contains_local(self):
        types = list_dispatcher_types()
        assert "local" in types

    def test_returns_sorted(self):
        types = list_dispatcher_types()
        assert types == sorted(types)


class TestIsDispatcherAvailable:
    def test_local_available(self):
        assert is_dispatcher_available("local") is True

    def test_unknown_not_available(self):
        assert is_dispatcher_available("quantum") is False


class TestRegisterDispatcher:
    def test_register_custom(self):
        class CustomDispatcher(LocalDispatcher):
            pass

        register_dispatcher("custom_test", CustomDispatcher)
        try:
            assert is_dispatcher_available("custom_test") is True
            d = create_dispatcher("custom_test")
            assert isinstance(d, CustomDispatcher)
        finally:
            # Clean up
            from event_dispatcher.factory import _DISPATCHER_REGISTRY
            _DISPATCHER_REGISTRY.pop("custom_test", None)
