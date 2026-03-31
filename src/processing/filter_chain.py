"""
TopazFilterChain: Composable event filter pipeline.

TopazFilterChain applies a sequence of TopazFilters to events before they
reach handlers. Each TopazFilter can modify, enrich, or drop events.
Filters are organized in a TopazFilterPipeline with configurable ordering.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from .transformer import JadeTransformer

logger = logging.getLogger(__name__)


class TopazFilter:
    """Base class for all filters in the TopazFilterChain.

    Subclasses must implement the apply method. A filter can return the
    event (possibly modified) to pass it downstream, or return None to
    drop the event from the pipeline entirely.

    Attributes:
        name: Human-readable name for this filter, used in logging and
            TopazFilterChain management.
        enabled: Whether this filter is active. Disabled filters are
            skipped during pipeline execution.
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self.enabled: bool = True
        self._invocation_count: int = 0
        self._drop_count: int = 0

    def apply(self, event: Any) -> Any | None:
        """Apply this filter to an event.

        Args:
            event: The event object to filter.

        Returns:
            The event (possibly modified) to continue the pipeline, or
            None to drop the event.
        """
        return event

    def get_stats(self) -> dict[str, int]:
        """Return invocation and drop statistics for this filter."""
        return {
            "invocations": self._invocation_count,
            "drops": self._drop_count,
        }


class TopazDeduplicationFilter(TopazFilter):
    """Drops duplicate events based on event_id.

    Maintains a bounded set of recently seen event IDs. Events whose
    event_id has been seen within the window are dropped.
    """

    def __init__(self, window_size: int = 10_000) -> None:
        super().__init__(name="deduplication")
        self._seen: set[str] = set()
        self._order: list[str] = []
        self._window_size = window_size

    def apply(self, event: Any) -> Any | None:
        self._invocation_count += 1
        event_id = getattr(event, "event_id", None)
        if event_id is None:
            return event
        if event_id in self._seen:
            self._drop_count += 1
            logger.debug("TopazDeduplicationFilter dropped duplicate event %s", event_id)
            return None
        self._seen.add(event_id)
        self._order.append(event_id)
        if len(self._order) > self._window_size:
            oldest = self._order.pop(0)
            self._seen.discard(oldest)
        return event


class TopazRateLimitFilter(TopazFilter):
    """Drops events that exceed a configured rate per event type.

    Tracks event counts per type within a sliding window and drops
    events once the threshold is reached.
    """

    def __init__(self, max_per_second: int = 1000) -> None:
        super().__init__(name="rate_limit")
        self._max_per_second = max_per_second
        self._counts: dict[str, list[float]] = {}

    def apply(self, event: Any) -> Any | None:
        self._invocation_count += 1
        import time

        event_type = getattr(event, "event_type", "unknown")
        now = time.time()

        if event_type not in self._counts:
            self._counts[event_type] = []

        timestamps = self._counts[event_type]
        cutoff = now - 1.0
        self._counts[event_type] = [t for t in timestamps if t > cutoff]

        if len(self._counts[event_type]) >= self._max_per_second:
            self._drop_count += 1
            logger.debug("TopazRateLimitFilter dropped event of type %s (rate exceeded)", event_type)
            return None

        self._counts[event_type].append(now)
        return event


@dataclass
class TopazFilterPipelineConfig:
    """Configuration for the TopazFilterChain pipeline ordering.

    Attributes:
        filter_order: Ordered list of filter names defining execution sequence.
        fail_open: If True, filter errors pass the event through. If False,
            filter errors drop the event.
    """

    filter_order: list[str] = field(default_factory=list)
    fail_open: bool = True


class TopazFilterChain:
    """Composable event filter pipeline.

    Manages an ordered sequence of TopazFilter instances. Events are passed
    through each filter in order. If any filter returns None, the event is
    dropped and subsequent filters are not invoked.

    The chain includes a built-in JadeTransformer filter for payload
    transformation that can be configured with transform rules.
    """

    def __init__(self, config: TopazFilterPipelineConfig | None = None) -> None:
        self._filters: list[TopazFilter] = []
        self._config = config or TopazFilterPipelineConfig()
        self._transformer = JadeTransformer()
        self._total_processed: int = 0
        self._total_dropped: int = 0

    def add_filter(self, filter_instance: TopazFilter) -> None:
        """Add a TopazFilter to the end of the chain.

        Args:
            filter_instance: The TopazFilter to append.
        """
        self._filters.append(filter_instance)
        self._config.filter_order.append(filter_instance.name)
        logger.info("TopazFilterChain added filter '%s'", filter_instance.name)

    def remove_filter(self, name: str) -> bool:
        """Remove a filter from the chain by name.

        Args:
            name: The name of the TopazFilter to remove.

        Returns:
            True if the filter was found and removed, False otherwise.
        """
        for i, f in enumerate(self._filters):
            if f.name == name:
                self._filters.pop(i)
                self._config.filter_order = [n for n in self._config.filter_order if n != name]
                logger.info("TopazFilterChain removed filter '%s'", name)
                return True
        return False

    def process(self, event: Any) -> Any | None:
        """Run an event through the full TopazFilterChain pipeline.

        Each enabled filter is applied in order. If a filter returns None,
        processing stops and the event is considered dropped. The built-in
        JadeTransformer is applied after all user-defined filters.

        Args:
            event: The event object to process.

        Returns:
            The processed event, or None if the event was dropped.
        """
        self._total_processed += 1
        current = event

        for topaz_filter in self._filters:
            if not topaz_filter.enabled:
                continue
            try:
                current = topaz_filter.apply(current)
            except Exception as exc:
                logger.error("TopazFilter '%s' raised %s", topaz_filter.name, exc)
                if not self._config.fail_open:
                    self._total_dropped += 1
                    return None
                continue

            if current is None:
                self._total_dropped += 1
                return None

        current = self._transformer.apply(current)
        return current

    def get_chain_stats(self) -> dict[str, Any]:
        """Return aggregate statistics for the entire TopazFilterChain.

        Returns:
            Dictionary with total_processed, total_dropped, and per-filter stats.
        """
        return {
            "total_processed": self._total_processed,
            "total_dropped": self._total_dropped,
            "filters": {f.name: f.get_stats() for f in self._filters},
        }
