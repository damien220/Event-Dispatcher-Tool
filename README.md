# Event Dispatcher

A reusable, abstract **Python event dispatcher package** designed to be dropped into any application — REST APIs, CLI tools, MCP servers, queue workers, LLM-powered apps — without coupling to a specific framework or transport backend.

## Features

- **Typed event system** with immutable `DispatchEvent` dataclass and hierarchical event kinds
- **Wildcard subscriptions** — `user.*` (single-level), `user.**` (recursive), `*` (match all)
- **Priority-based dispatch** — higher-priority handlers execute first
- **Middleware chain** — logging, correlation IDs, timing, retry, deduplication, rate limiting
- **Pluggable event stores** — in-memory, database (via `db_accessor`), cache-backed (via `cache_manager`)
- **Pluggable event brokers** — in-process, Redis Pub/Sub for cross-process delivery
- **Dead-letter handling** — capture events that failed all handler attempts
- **Async-first** — native async dispatch with sync fallback
- **Sibling integrations** — bridges for `job_manager`, `notification_manager`, `logger_pkg`, `error_handler`
- **Zero required dependencies** — everything degrades gracefully

## Installation

```bash
# Core package (no external dependencies)
pip install event-dispatcher

# With optional integrations
pip install event-dispatcher[db]            # Database event store
pip install event-dispatcher[cache]         # Cache-backed event store
pip install event-dispatcher[logging]       # Structured logging
pip install event-dispatcher[errors]        # Structured error mapping
pip install event-dispatcher[jobs]          # Job Manager bridge
pip install event-dispatcher[notifications] # Notification bridge
pip install event-dispatcher[all]           # Everything
```

**Development:**

```bash
pip install -e ".[dev]"
```

## Quick Start

### Basic in-process event bus

```python
from event_dispatcher import create_dispatcher, DispatchEvent

dispatcher = create_dispatcher("local")

@dispatcher.subscribe("user.created")
def handle_user_created(event: DispatchEvent):
    print(f"New user: {event.payload['username']}")

dispatcher.emit(DispatchEvent(
    event_kind="user.created",
    source="auth_service",
    payload={"username": "alice", "email": "alice@example.com"},
))
```

### Wildcard subscriptions

```python
# Single-level: matches user.created, user.deleted — not user.auth.login
@dispatcher.subscribe("user.*")
def audit_user_events(event: DispatchEvent):
    audit_log.append(event)

# Recursive: matches user.created, user.auth.login, user.auth.mfa.verify
@dispatcher.subscribe("user.**")
def deep_audit(event: DispatchEvent):
    ...

# Match everything
@dispatcher.subscribe("*")
def global_logger(event: DispatchEvent):
    print(f"Event: {event.event_kind}")
```

### Fluent event builder

```python
from event_dispatcher import EventBuilder, EventPriority

event = (
    EventBuilder("order.placed")
    .with_source("shop")
    .with_payload({"order_id": "abc", "total": 99.99})
    .with_priority(EventPriority.HIGH)
    .with_correlation_id("req-123")
    .build()
)

dispatcher.emit(event)
```

### Filtered subscriptions

```python
from event_dispatcher import match_all, EventPriority

dispatcher.subscribe(
    "order.*",
    handle_urgent_order,
    event_filter=match_all(
        lambda e: e.event_priority >= EventPriority.HIGH,
        lambda e: e.payload.get("region") == "us-east",
    ),
)
```

### Handler priority

```python
# Higher priority runs first
dispatcher.subscribe("order.placed", validate_order, handler_priority=10)
dispatcher.subscribe("order.placed", process_payment, handler_priority=5)
dispatcher.subscribe("order.placed", send_confirmation, handler_priority=0)
```

### Error strategies

```python
from event_dispatcher import ErrorStrategy

# Default: suppress errors and continue to next handler
dispatcher.subscribe("event", handler, on_error=ErrorStrategy.SUPPRESS)

# Re-raise: abort remaining handlers
dispatcher.subscribe("event", handler, on_error=ErrorStrategy.PROPAGATE)

# Dead-letter: route failed event to dead-letter store
dispatcher.subscribe("event", handler, on_error=ErrorStrategy.DEAD_LETTER)
```

## Middleware

Middleware runs on every event. `before_emit` runs in registration order; `after_emit` runs in reverse (LIFO).

```python
from event_dispatcher import (
    CorrelationMiddleware,
    DispatchTimingMiddleware,
    EventGateMiddleware,
    EventLoggingMiddleware,
    HandlerRetryMiddleware,
)

dispatcher = create_dispatcher("local")

# Assign correlation IDs to events missing one
dispatcher.use_middleware(CorrelationMiddleware())

# Log all emissions and handler errors
dispatcher.use_middleware(EventLoggingMiddleware(log_payloads=True))

# Track dispatch latency, warn on slow dispatches
dispatcher.use_middleware(DispatchTimingMiddleware(slow_threshold_ms=100))

# Deduplicate events and rate-limit per kind
dispatcher.use_middleware(EventGateMiddleware(
    dedup_ttl_seconds=60,
    rate_limit_per_second=100,
))

# Track retry-eligible failures
dispatcher.use_middleware(HandlerRetryMiddleware(max_attempts=3))
```

### Custom middleware

```python
from event_dispatcher import BaseEventMiddleware, DispatchEvent, EmitOutcome

class MyMiddleware(BaseEventMiddleware):
    def before_emit(self, event: DispatchEvent) -> DispatchEvent | None:
        # Return modified event, or None to suppress
        return event

    def after_emit(self, event: DispatchEvent, outcome: EmitOutcome) -> None:
        # Post-dispatch hook
        pass
```

## Async Dispatch

### Buffered async dispatcher

```python
dispatcher = create_dispatcher(
    "buffered_async",
    max_queue_size=5000,
    concurrency_limit=8,
    overflow_strategy="block",  # or "drop_newest", "drop_oldest"
)

async with dispatcher:
    @dispatcher.subscribe("data.processed")
    async def handle_processed(event: DispatchEvent):
        await save_to_db(event.payload)

    outcome = await dispatcher.emit_async(DispatchEvent(
        event_kind="data.processed",
        source="pipeline",
        payload={"item_id": 42},
    ))
```

### Async with local dispatcher

```python
dispatcher = create_dispatcher("local")

async def async_handler(event: DispatchEvent):
    await some_async_operation(event.payload)

dispatcher.subscribe("task.completed", async_handler)
outcome = await dispatcher.emit_async(event)
```

## Event Stores

```python
from event_dispatcher import InMemoryEventStore, DispatchEvent

# In-memory with max size and TTL
store = InMemoryEventStore(max_size=10000, ttl_seconds=3600)

event = DispatchEvent(event_kind="order.placed", source="shop", payload={"id": 1})
store.store(event)

# Retrieve by ID
retrieved = store.retrieve(event.event_id)

# Query with filters
results = store.query(
    event_kind="order.placed",
    source="shop",
    limit=50,
    offset=0,
)
```

### Database-backed store

```python
from event_dispatcher import DatabaseEventStore

with DatabaseEventStore(
    db_type="sqlite",
    connection_details={"file": "events.db"},
) as store:
    store.store(event)
    results = store.query(event_kind="order.*")
```

### Cache-backed store

```python
from event_dispatcher import CacheBackedEventStore

store = CacheBackedEventStore(backend="memory", ttl_seconds=3600)
store.store(event)
```

## Dead-Letter Store

```python
from event_dispatcher import DeadLetterStore

dl_store = DeadLetterStore(max_size=1000)

record = dl_store.add_from_event(
    event,
    reason="handler timeout",
    handler_name="process_payment",
    exception=TimeoutError("5s exceeded"),
    attempt_count=3,
)

# Query dead-lettered events
failures = dl_store.list_records(event_kind="payment.*", limit=20)
```

## Event Brokers

### In-process broker

```python
from event_dispatcher import BrokeredDispatcher, InProcessBroker

broker = InProcessBroker()

async with BrokeredDispatcher(broker=broker) as dispatcher:
    @dispatcher.subscribe("task.completed")
    def handle_task(event):
        print(f"Task done: {event.payload}")

    await dispatcher.emit_async(DispatchEvent(
        event_kind="task.completed",
        source="worker",
        payload={"task_id": "t-1"},
    ))
```

### Redis broker (cross-process)

```python
from event_dispatcher import BrokeredDispatcher, RedisEventBroker

broker = RedisEventBroker(host="redis.internal", port=6379, channel_prefix="myapp:")

async with BrokeredDispatcher(broker=broker) as dispatcher:
    @dispatcher.subscribe("payment.completed")
    async def fulfill_order(event):
        await fulfillment.process(event.payload["order_id"])
```

## Serialization

```python
from event_dispatcher import event_to_json, event_from_json, event_to_dict, event_from_dict

# JSON string
json_str = event_to_json(event)
restored = event_from_json(json_str)

# Plain dict
data = event_to_dict(event)
restored = event_from_dict(data)
```

## Sibling Package Integrations

All integrations are optional and degrade gracefully when the sibling package is not installed.

### Logger integration

```python
from event_dispatcher.integrations import (
    get_event_logger,
    event_logging_context,
    log_event_emitted,
)

# Context manager binds event metadata to structured logging
with event_logging_context(event) as log:
    log.info("Processing event")  # Carries event_id, event_kind, etc.
```

### Error integration

```python
from event_dispatcher.integrations import (
    failure_to_structured_error,
    classify_handler_errors,
)

# Convert handler failures to structured error dicts
structured = failure_to_structured_error(failure)
# {"success": False, "error": {"code": "VALUE_ERROR", "message": ..., ...}}

# Group failures by error code
grouped = classify_handler_errors(outcome.handler_errors)
```

### Job Manager bridge

```python
from event_dispatcher.integrations import JobEventForwarder, bind_event_trigger
from job_manager import BackgroundScheduler, EventTrigger

# Forward job lifecycle events onto the event bus
scheduler = BackgroundScheduler()
forwarder = JobEventForwarder(dispatcher, event_types={EventType.JOB_FAILED})
scheduler.add_listener(forwarder)

# Fire a job trigger when a dispatch event matches
trigger = EventTrigger("process_data")
bind_event_trigger(dispatcher, "data.uploaded", trigger)
```

### Notification bridge

```python
from event_dispatcher.integrations import (
    EventNotificationBridge,
    NotificationRule,
)

bridge = EventNotificationBridge(
    dispatcher=dispatcher,
    notification_manager=notification_manager,
    rules=[
        NotificationRule(
            event_pattern="alert.*",
            recipient_id="ops-team",
            channels=["slack", "email"],
            title_template="Alert: {event_kind}",
        ),
    ],
)
```

## Factory

```python
from event_dispatcher import (
    create_dispatcher,
    list_dispatcher_types,
    is_dispatcher_available,
    register_dispatcher,
)

# Available types: "local", "buffered_async", "brokered"
dispatcher = create_dispatcher("local")

# List all registered types
print(list_dispatcher_types())  # ['brokered', 'buffered_async', 'local']

# Register custom dispatcher
register_dispatcher("custom", MyCustomDispatcher)
```

## Project Structure

```
src/event_dispatcher/
    __init__.py              # Public API (60+ symbols)
    event.py                 # DispatchEvent, EventBuilder
    types.py                 # Enums, protocols, dataclasses
    exceptions.py            # Exception hierarchy
    filters.py               # match_all, match_any, negate
    factory.py               # create_dispatcher, register_dispatcher
    event_serialization.py   # JSON/dict serialization
    dead_letter.py           # DeadLetterRecord, DeadLetterStore
    dispatchers/
        base_dispatcher.py           # AbstractEventDispatcher ABC
        local_dispatcher.py          # LocalDispatcher (sync, in-process)
        buffered_async_dispatcher.py # BufferedAsyncDispatcher (async, queued)
        brokered_dispatcher.py       # BrokeredDispatcher (broker-backed)
    middleware/
        base_middleware.py           # BaseEventMiddleware ABC
        correlation_middleware.py    # Auto-assign correlation IDs
        logging_middleware.py        # Log emissions and errors
        timing_middleware.py         # Track dispatch latency
        retry_middleware.py          # Track retry-eligible failures
        gate_middleware.py           # Deduplication and rate limiting
    stores/
        base_store.py                # BaseEventStore ABC
        memory_store.py              # InMemoryEventStore
        database_store.py            # DatabaseEventStore (via db_accessor)
        cache_backed_store.py        # CacheBackedEventStore (via cache_manager)
    brokers/
        base_broker.py               # BaseEventBroker ABC
        in_process_broker.py         # InProcessBroker (asyncio)
        redis_broker.py              # RedisEventBroker (Redis Pub/Sub)
    integrations/
        logger_integration.py        # logger_pkg bridge
        cache_integration.py         # cache_manager helpers
        error_integration.py         # error_handler mapping
        job_manager_bridge.py        # job_manager bridge
        notification_bridge.py       # notification_manager bridge
tests/
    test_event.py
    test_exceptions.py
    test_filters.py
    test_factory.py
    test_local_dispatcher.py
    test_middleware.py
    test_buffered_async_dispatcher.py
    test_memory_store.py
    test_database_store.py
    test_cache_backed_store.py
    test_dead_letter.py
    test_event_serialization.py
    test_in_process_broker.py
    test_redis_broker.py
    test_brokered_dispatcher.py
    test_integrations.py
```

## Running Tests

```bash
# All tests
pytest

# Verbose
pytest -v

# Specific test file
pytest tests/test_local_dispatcher.py

# With coverage
pytest --cov=event_dispatcher
```

## License

MIT
