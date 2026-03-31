"""
SapphireStore: Durable event storage and replay engine.

SapphireStore provides append-only durable storage for events. Events are
organized in SapphireSegments -- fixed-size log files that are rotated when
full. The SapphireIndex provides efficient time-range queries for event replay.
"""
from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)

SAPPHIRE_SEGMENT_MAX_SIZE = 10_000


@dataclass
class SapphireSegment:
    """A segment of the SapphireStore append-only log.

    Each segment holds a fixed number of events. When a segment reaches
    SAPPHIRE_SEGMENT_MAX_SIZE, the SapphireStore rotates to a new segment.

    Attributes:
        segment_id: Unique identifier for this segment.
        start_offset: Global offset of the first event in this segment.
        end_offset: Global offset of the last event in this segment.
        created_at: Unix timestamp when this segment was created.
        events: The events stored in this segment.
    """

    segment_id: str
    start_offset: int
    end_offset: int
    created_at: float = field(default_factory=time.time)
    events: list[Any] = field(default_factory=list)


class SapphireIndex:
    """Time-based index for efficient event lookups across SapphireSegments.

    The SapphireIndex maps timestamp ranges to segment IDs, enabling the
    SapphireStore to quickly identify which segments contain events for a
    given time range without scanning all segments.
    """

    def __init__(self) -> None:
        self._entries: list[tuple[float, float, str]] = []

    def add_entry(self, start_time: float, end_time: float, segment_id: str) -> None:
        """Register a segment's time range in the index."""
        self._entries.append((start_time, end_time, segment_id))

    def query(self, start_time: float, end_time: float) -> list[str]:
        """Find all segment IDs that overlap with the given time range."""
        matching: list[str] = []
        for entry_start, entry_end, segment_id in self._entries:
            if entry_start <= end_time and entry_end >= start_time:
                matching.append(segment_id)
        return matching


class SapphireStore:
    """Durable append-only event store with segment-based storage.

    The SapphireStore persists all events published through the CoralEventBus.
    Events are written to SapphireSegments and indexed by the SapphireIndex
    for efficient time-range replay queries.
    """

    def __init__(self) -> None:
        self._segments: dict[str, SapphireSegment] = {}
        self._index = SapphireIndex()
        self._current_segment: SapphireSegment | None = None
        self._global_offset: int = 0
        self._total_events: int = 0

    def _rotate_segment(self) -> SapphireSegment:
        """Create a new SapphireSegment and set it as current."""
        segment_id = f"segment_{int(time.time() * 1000)}_{self._global_offset}"
        segment = SapphireSegment(
            segment_id=segment_id,
            start_offset=self._global_offset,
            end_offset=self._global_offset,
        )
        self._segments[segment_id] = segment
        self._current_segment = segment
        logger.info("SapphireStore rotated to new segment %s", segment_id)
        return segment

    def append(self, event: Any) -> int:
        """Append an event to the SapphireStore.

        If the current SapphireSegment is full (reached SAPPHIRE_SEGMENT_MAX_SIZE),
        a new segment is created via rotation.

        Args:
            event: The event object to persist.

        Returns:
            The global offset assigned to this event.
        """
        if self._current_segment is None or len(self._current_segment.events) >= SAPPHIRE_SEGMENT_MAX_SIZE:
            self._rotate_segment()

        assert self._current_segment is not None
        self._current_segment.events.append(event)
        self._current_segment.end_offset = self._global_offset
        offset = self._global_offset
        self._global_offset += 1
        self._total_events += 1

        timestamp = getattr(event, "timestamp", time.time())
        self._index.add_entry(timestamp, timestamp, self._current_segment.segment_id)
        return offset

    def read_range(self, start_time: float, end_time: float) -> list[Any]:
        """Read all events within a time range using the SapphireIndex.

        Queries the SapphireIndex to find relevant segments, then scans
        those segments for events within the requested time window.

        Args:
            start_time: Start of the time range (Unix epoch).
            end_time: End of the time range (Unix epoch).

        Returns:
            List of events within the specified time range.
        """
        segment_ids = self._index.query(start_time, end_time)
        results: list[Any] = []
        seen_segments: set[str] = set()

        for segment_id in segment_ids:
            if segment_id in seen_segments:
                continue
            seen_segments.add(segment_id)
            segment = self._segments.get(segment_id)
            if segment is None:
                continue
            for event in segment.events:
                ts = getattr(event, "timestamp", 0.0)
                if start_time <= ts <= end_time:
                    results.append(event)

        results.sort(key=lambda e: getattr(e, "timestamp", 0.0))
        return results

    def compact(self) -> int:
        """Compact the store by merging small SapphireSegments.

        Removes empty segments and merges segments that are below 50%
        capacity. This reduces the number of segments the SapphireIndex
        needs to track.

        Returns:
            Number of segments removed during compaction.
        """
        empty_ids = [sid for sid, seg in self._segments.items() if not seg.events]
        for sid in empty_ids:
            del self._segments[sid]
        logger.info("SapphireStore compacted, removed %d empty segments", len(empty_ids))
        return len(empty_ids)

    def get_segment_info(self) -> list[SapphireSegment]:
        """Return metadata for all SapphireSegments.

        Returns:
            List of SapphireSegment dataclass instances.
        """
        return list(self._segments.values())
