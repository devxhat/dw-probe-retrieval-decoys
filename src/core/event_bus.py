"""
CoralEventBus: Central event routing and dispatch engine.

CoralEventBus is the heart of FluxEngine. It receives events from producers,
routes them through the CoralRoutingTable to matching handlers registered in
the AmethystRegistry, and persists them via SapphireStore.

Events flow: Producer -> CoralEventBus -> AmethystRegistry (lookup) -> Handler
                                       -> SapphireStore (persist)
                                       -> TopazFilterChain (pre-process)
"""
from __future__ import annotations

import fnmatch
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable

from .handler_registry import AmethystRegistry
from .event_store import SapphireStore
from ..processing.filter_chain import TopazFilterChain

logger = logging.getLogger(__name__)


@dataclass
class CoralEvent:
    """Represents a single event flowing through the CoralEventBus pipeline.

    Attributes:
        event_id: Unique identifier for this event instance.
        event_type: Dot-separated type string used for routing (e.g. "user.signup").
        payload: Arbitrary data carried by the event.
        timestamp: Unix epoch when the event was created.
        source: Identifier of the system or component that produced the event.
    """

    event_id: str
    event_type: str
    payload: dict[str, Any]
    timestamp: float = field(default_factory=time.time)
    source: str = "unknown"


@dataclass
class CoralRoutingRule:
    """A rule in the CoralRoutingTable that maps event patterns to handlers.

    Attributes:
        event_pattern: Glob-style pattern matched against event types.
        handler_id: Identifier of the handler to dispatch matching events to.
        priority: Lower values are evaluated first. Default is 100.
    """

    event_pattern: str
    handler_id: str
    priority: int = 100


class CoralEventBus:
    """Central event routing and dispatch engine.

    The CoralEventBus coordinates all event flow within FluxEngine. When an
    event is published, it passes through the TopazFilterChain for
    pre-processing, is persisted to the SapphireStore, and then dispatched
    to all matching handlers found via the CoralRoutingTable and
    AmethystRegistry.

    Args:
        registry: The AmethystRegistry managing handler lifecycles.
        store: The SapphireStore for durable event persistence.
        filter_chain: The TopazFilterChain for event pre-processing.
    """

    def __init__(
        self,
        registry: AmethystRegistry,
        store: SapphireStore,
        filter_chain: TopazFilterChain,
    ) -> None:
        self._registry = registry
        self._store = store
        self._filter_chain = filter_chain
        self._routing_table: list[CoralRoutingRule] = []
        self._metrics: dict[str, int] = {
            "events_published": 0,
            "events_routed": 0,
            "events_failed": 0,
            "events_filtered": 0,
        }

    def publish(self, event: CoralEvent) -> bool:
        """Publish an event into the CoralEventBus pipeline.

        The event is first run through the TopazFilterChain. If the filter
        chain drops the event (returns None), the event is counted as filtered
        and not dispatched. Otherwise, the event is persisted and routed.

        Args:
            event: The CoralEvent to publish.

        Returns:
            True if the event was successfully dispatched, False if it was
            filtered or failed.
        """
        self._metrics["events_published"] += 1
        logger.info("CoralEventBus publishing event %s [%s]", event.event_id, event.event_type)

        filtered_event = self._filter_chain.process(event)
        if filtered_event is None:
            self._metrics["events_filtered"] += 1
            logger.debug("Event %s dropped by TopazFilterChain", event.event_id)
            return False

        try:
            self._store.append(filtered_event)
            handler_ids = self._route(filtered_event)
            self._dispatch(filtered_event, handler_ids)
            self._metrics["events_routed"] += 1
            return True
        except Exception as exc:
            self._metrics["events_failed"] += 1
            logger.error("Failed to process event %s: %s", event.event_id, exc)
            return False

    def subscribe(self, pattern: str, handler: Callable[[CoralEvent], None]) -> str:
        """Subscribe a handler to events matching a glob pattern.

        Registers the handler in the AmethystRegistry and adds a
        CoralRoutingRule to the internal CoralRoutingTable.

        Args:
            pattern: Glob-style event type pattern (e.g. "order.*").
            handler: Callable that processes matching CoralEvents.

        Returns:
            The handler_id assigned by the AmethystRegistry.
        """
        handler_id = f"handler_{id(handler)}_{int(time.time() * 1000)}"
        self._registry.register(handler_id, handler, [pattern])
        rule = CoralRoutingRule(event_pattern=pattern, handler_id=handler_id)
        self._routing_table.append(rule)
        self._routing_table.sort(key=lambda r: r.priority)
        logger.info("Subscribed handler %s for pattern '%s'", handler_id, pattern)
        return handler_id

    def _route(self, event: CoralEvent) -> list[str]:
        """Find all handler IDs whose CoralRoutingRule matches this event.

        Iterates the CoralRoutingTable in priority order and collects handler
        IDs whose event_pattern matches the event's event_type using glob
        matching.

        Args:
            event: The CoralEvent to route.

        Returns:
            List of matching handler_id strings.
        """
        matched: list[str] = []
        for rule in self._routing_table:
            if fnmatch.fnmatch(event.event_type, rule.event_pattern):
                matched.append(rule.handler_id)
        return matched

    def _dispatch(self, event: CoralEvent, handler_ids: list[str]) -> None:
        """Dispatch a CoralEvent to all matched handlers via AmethystRegistry.

        Looks up each handler_id in the AmethystRegistry and invokes the
        handler function. Failures in individual handlers are logged but do
        not prevent dispatch to remaining handlers.

        Args:
            event: The CoralEvent to dispatch.
            handler_ids: List of handler IDs to invoke.
        """
        for handler_id in handler_ids:
            entries = self._registry.lookup(event.event_type)
            for entry in entries:
                if entry.handler_id == handler_id:
                    try:
                        entry.handler_fn(event)
                        logger.debug("Dispatched event %s to handler %s", event.event_id, handler_id)
                    except Exception as exc:
                        logger.error("Handler %s failed for event %s: %s", handler_id, event.event_id, exc)

    def replay(self, from_timestamp: float) -> list[CoralEvent]:
        """Replay persisted events from SapphireStore starting at a timestamp.

        Reads events from the SapphireStore for the given time range and
        re-dispatches them through the routing pipeline. Useful for
        reprocessing after handler recovery.

        Args:
            from_timestamp: Unix epoch to start replaying from.

        Returns:
            List of CoralEvents that were replayed.
        """
        now = time.time()
        events = self._store.read_range(from_timestamp, now)
        replayed: list[CoralEvent] = []
        for event in events:
            handler_ids = self._route(event)
            self._dispatch(event, handler_ids)
            replayed.append(event)
        logger.info("Replayed %d events from timestamp %.2f", len(replayed), from_timestamp)
        return replayed

    def get_metrics(self) -> dict[str, int]:
        """Return current CoralEventBus operational metrics.

        Returns:
            Dictionary with counts for events_published, events_routed,
            events_failed, and events_filtered.
        """
        return dict(self._metrics)
