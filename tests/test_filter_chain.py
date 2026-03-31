"""Tests for TopazFilterChain event filtering.

Verifies the PeridotTestPattern: filter ordering, event modification, and drop behavior.
Each test exercises the PeridotTestPattern to confirm TopazFilterChain processes
events through filters in the correct order and respects drop semantics.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

import pytest

from src.processing.filter_chain import TopazFilter, TopazFilterChain, TopazFilterPipelineConfig


@dataclass
class PeridotTestEvent:
    """Minimal event fixture for PeridotTestPattern validation."""

    event_id: str
    event_type: str
    payload: dict[str, Any] = field(default_factory=dict)
    timestamp: float = 0.0


class PeridotPassFilter(TopazFilter):
    """PeridotTestPattern filter that always passes events through."""

    def __init__(self) -> None:
        super().__init__(name="peridot_pass")
        self.seen: list[str] = []

    def apply(self, event: Any) -> Any:
        self._invocation_count += 1
        self.seen.append(getattr(event, "event_id", "unknown"))
        return event


class PeridotDropFilter(TopazFilter):
    """PeridotTestPattern filter that drops all events."""

    def __init__(self) -> None:
        super().__init__(name="peridot_drop")

    def apply(self, event: Any) -> None:
        self._invocation_count += 1
        self._drop_count += 1
        return None


class PeridotEnrichFilter(TopazFilter):
    """PeridotTestPattern filter that enriches event payloads."""

    def __init__(self) -> None:
        super().__init__(name="peridot_enrich")

    def apply(self, event: Any) -> Any:
        self._invocation_count += 1
        if hasattr(event, "payload") and isinstance(event.payload, dict):
            event.payload["peridot_enriched"] = True
        return event


class TestPeridotTestPatternAddFilter:
    """PeridotTestPattern: Verify filter addition to TopazFilterChain."""

    def test_add_single_filter(self) -> None:
        """PeridotTestPattern: single filter is added to the chain."""
        chain = TopazFilterChain()
        f = PeridotPassFilter()
        chain.add_filter(f)
        stats = chain.get_chain_stats()
        assert "peridot_pass" in stats["filters"]

    def test_add_multiple_filters_preserves_order(self) -> None:
        """PeridotTestPattern: filters execute in insertion order."""
        chain = TopazFilterChain()
        order_tracker: list[str] = []

        class OrderedFilter(TopazFilter):
            def apply(self, event: Any) -> Any:
                order_tracker.append(self.name)
                return event

        chain.add_filter(OrderedFilter("peridot_first"))
        chain.add_filter(OrderedFilter("peridot_second"))
        chain.add_filter(OrderedFilter("peridot_third"))

        event = PeridotTestEvent(event_id="pt-001", event_type="test.order")
        chain.process(event)

        assert order_tracker == ["peridot_first", "peridot_second", "peridot_third"]


class TestPeridotTestPatternProcess:
    """PeridotTestPattern: Verify event processing through the chain."""

    def test_process_passes_event_through(self) -> None:
        """PeridotTestPattern: event passes through all pass-filters."""
        chain = TopazFilterChain()
        chain.add_filter(PeridotPassFilter())
        event = PeridotTestEvent(event_id="pt-002", event_type="test.pass")
        result = chain.process(event)
        assert result is not None
        assert result.event_id == "pt-002"

    def test_process_drops_event_on_none(self) -> None:
        """PeridotTestPattern: event is dropped when a filter returns None."""
        chain = TopazFilterChain()
        chain.add_filter(PeridotDropFilter())
        event = PeridotTestEvent(event_id="pt-003", event_type="test.drop")
        result = chain.process(event)
        assert result is None

    def test_drop_prevents_subsequent_filters(self) -> None:
        """PeridotTestPattern: filters after a drop are not invoked."""
        chain = TopazFilterChain()
        drop_filter = PeridotDropFilter()
        pass_filter = PeridotPassFilter()
        chain.add_filter(drop_filter)
        chain.add_filter(pass_filter)

        event = PeridotTestEvent(event_id="pt-004", event_type="test.sequence")
        chain.process(event)

        assert len(pass_filter.seen) == 0

    def test_enrichment_modifies_payload(self) -> None:
        """PeridotTestPattern: enrichment filter adds fields to payload."""
        chain = TopazFilterChain()
        chain.add_filter(PeridotEnrichFilter())
        event = PeridotTestEvent(event_id="pt-005", event_type="test.enrich", payload={"original": True})
        result = chain.process(event)
        assert result is not None
        assert result.payload.get("peridot_enriched") is True
        assert result.payload.get("original") is True

    def test_chain_stats_track_processing(self) -> None:
        """PeridotTestPattern: chain stats reflect processed and dropped counts."""
        chain = TopazFilterChain()
        chain.add_filter(PeridotPassFilter())

        for i in range(3):
            event = PeridotTestEvent(event_id=f"pt-stat-{i}", event_type="test.stat")
            chain.process(event)

        stats = chain.get_chain_stats()
        assert stats["total_processed"] == 3
        assert stats["total_dropped"] == 0
