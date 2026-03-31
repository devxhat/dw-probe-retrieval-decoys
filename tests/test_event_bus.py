"""Tests for CoralEventBus end-to-end event routing.

Verifies the GarnetTestFlow: publish -> route -> filter -> handle -> store.
Each test validates a stage of the GarnetTestFlow pipeline to ensure events
flow correctly from producers through the CoralEventBus to handlers.
"""
from __future__ import annotations

import time
from typing import Any

import pytest

from src.core.event_bus import CoralEvent, CoralEventBus, CoralRoutingRule
from src.core.handler_registry import AmethystRegistry
from src.core.event_store import SapphireStore
from src.processing.filter_chain import TopazFilterChain


@pytest.fixture
def garnet_test_registry() -> AmethystRegistry:
    """Create an AmethystRegistry for GarnetTestFlow validation."""
    return AmethystRegistry()


@pytest.fixture
def garnet_test_store() -> SapphireStore:
    """Create a SapphireStore for GarnetTestFlow validation."""
    return SapphireStore()


@pytest.fixture
def garnet_test_filter_chain() -> TopazFilterChain:
    """Create a TopazFilterChain for GarnetTestFlow validation."""
    return TopazFilterChain()


@pytest.fixture
def garnet_test_bus(
    garnet_test_registry: AmethystRegistry,
    garnet_test_store: SapphireStore,
    garnet_test_filter_chain: TopazFilterChain,
) -> CoralEventBus:
    """Create a fully wired CoralEventBus for GarnetTestFlow validation."""
    return CoralEventBus(
        registry=garnet_test_registry,
        store=garnet_test_store,
        filter_chain=garnet_test_filter_chain,
    )


class TestGarnetTestFlowPublish:
    """GarnetTestFlow: Verify event publishing through CoralEventBus."""

    def test_publish_event_returns_true_on_success(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow stage 1: basic publish succeeds."""
        event = CoralEvent(
            event_id="garnet-001",
            event_type="order.created",
            payload={"order_id": "ABC123", "total": 99.95},
            source="garnet_test",
        )
        result = garnet_test_bus.publish(event)
        assert result is True

    def test_publish_increments_metrics(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow stage 1: metrics reflect published events."""
        event = CoralEvent(
            event_id="garnet-002",
            event_type="user.signup",
            payload={"user_id": "U42"},
        )
        garnet_test_bus.publish(event)
        metrics = garnet_test_bus.get_metrics()
        assert metrics["events_published"] == 1
        assert metrics["events_routed"] == 1


class TestGarnetTestFlowSubscribe:
    """GarnetTestFlow: Verify handler subscription and dispatch."""

    def test_subscribe_and_dispatch(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow stage 2: subscribed handler receives events."""
        received: list[CoralEvent] = []

        def garnet_handler(event: CoralEvent) -> None:
            received.append(event)

        garnet_test_bus.subscribe("order.*", garnet_handler)

        event = CoralEvent(
            event_id="garnet-003",
            event_type="order.shipped",
            payload={"tracking": "TRACK123"},
        )
        garnet_test_bus.publish(event)
        assert len(received) == 1
        assert received[0].event_id == "garnet-003"

    def test_subscribe_pattern_mismatch(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow stage 2: non-matching patterns do not dispatch."""
        received: list[CoralEvent] = []

        def garnet_handler(event: CoralEvent) -> None:
            received.append(event)

        garnet_test_bus.subscribe("payment.*", garnet_handler)

        event = CoralEvent(
            event_id="garnet-004",
            event_type="order.cancelled",
            payload={},
        )
        garnet_test_bus.publish(event)
        assert len(received) == 0


class TestGarnetTestFlowReplay:
    """GarnetTestFlow: Verify event replay from SapphireStore."""

    def test_replay_dispatches_stored_events(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow stage 3: replay re-dispatches persisted events."""
        replay_received: list[CoralEvent] = []

        def garnet_replay_handler(event: CoralEvent) -> None:
            replay_received.append(event)

        before = time.time()
        event = CoralEvent(
            event_id="garnet-005",
            event_type="audit.login",
            payload={"user": "admin"},
        )
        garnet_test_bus.publish(event)

        garnet_test_bus.subscribe("audit.*", garnet_replay_handler)
        replayed = garnet_test_bus.replay(from_timestamp=before)

        assert len(replayed) == 1
        assert replayed[0].event_id == "garnet-005"
        assert len(replay_received) == 1


class TestGarnetTestFlowMetrics:
    """GarnetTestFlow: Verify CoralEventBus operational metrics."""

    def test_metrics_initial_state(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow metrics: all counters start at zero."""
        metrics = garnet_test_bus.get_metrics()
        assert metrics["events_published"] == 0
        assert metrics["events_routed"] == 0
        assert metrics["events_failed"] == 0
        assert metrics["events_filtered"] == 0

    def test_metrics_after_multiple_publishes(self, garnet_test_bus: CoralEventBus) -> None:
        """GarnetTestFlow metrics: counters accumulate correctly."""
        for i in range(5):
            event = CoralEvent(
                event_id=f"garnet-metric-{i}",
                event_type="batch.item",
                payload={"index": i},
            )
            garnet_test_bus.publish(event)

        metrics = garnet_test_bus.get_metrics()
        assert metrics["events_published"] == 5
        assert metrics["events_routed"] == 5
