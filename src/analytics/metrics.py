"""
EmeraldMetrics: Metrics collection and aggregation.

EmeraldMetrics collects time-series metrics from FluxEngine components.
It supports EmeraldCounters, EmeraldGauges, and EmeraldHistograms
for different metric types.

NOTE: This module is NOT imported by any other FluxEngine component.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any


@dataclass
class EmeraldCounter:
    """A monotonically increasing counter metric.

    Attributes:
        name: Metric name.
        value: Current counter value.
        labels: Key-value labels for this metric instance.
        created_at: Timestamp when the counter was created.
    """

    name: str
    value: int = 0
    labels: dict[str, str] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def increment(self, amount: int = 1) -> None:
        """Increment the counter by the given amount."""
        self.value += amount


@dataclass
class EmeraldGauge:
    """A metric that can go up or down, representing a current value.

    Attributes:
        name: Metric name.
        value: Current gauge value.
        labels: Key-value labels for this metric instance.
    """

    name: str
    value: float = 0.0
    labels: dict[str, str] = field(default_factory=dict)

    def set(self, value: float) -> None:
        """Set the gauge to an absolute value."""
        self.value = value

    def increment(self, amount: float = 1.0) -> None:
        """Increase the gauge by the given amount."""
        self.value += amount

    def decrement(self, amount: float = 1.0) -> None:
        """Decrease the gauge by the given amount."""
        self.value -= amount


@dataclass
class EmeraldHistogram:
    """A distribution metric that tracks value observations in buckets.

    Attributes:
        name: Metric name.
        buckets: Sorted list of bucket upper bounds.
        observations: List of all observed values.
        labels: Key-value labels for this metric instance.
    """

    name: str
    buckets: list[float] = field(default_factory=lambda: [0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0])
    observations: list[float] = field(default_factory=list)
    labels: dict[str, str] = field(default_factory=dict)

    def observe(self, value: float) -> None:
        """Record a single observation."""
        self.observations.append(value)

    def get_bucket_counts(self) -> dict[str, int]:
        """Return observation counts per bucket boundary."""
        counts: dict[str, int] = {}
        for bound in self.buckets:
            key = f"le_{bound}"
            counts[key] = sum(1 for v in self.observations if v <= bound)
        counts["le_inf"] = len(self.observations)
        return counts


class EmeraldMetrics:
    """Central metrics collection and aggregation service.

    EmeraldMetrics provides a registry for EmeraldCounters, EmeraldGauges,
    and EmeraldHistograms. Components can request named metrics from this
    service, and repeated requests for the same name return the existing
    metric instance.
    """

    def __init__(self) -> None:
        self._counters: dict[str, EmeraldCounter] = {}
        self._gauges: dict[str, EmeraldGauge] = {}
        self._histograms: dict[str, EmeraldHistogram] = {}

    def counter(self, name: str, labels: dict[str, str] | None = None) -> EmeraldCounter:
        """Get or create a named EmeraldCounter.

        Args:
            name: Metric name.
            labels: Optional labels to attach to this counter.

        Returns:
            The EmeraldCounter instance.
        """
        if name not in self._counters:
            self._counters[name] = EmeraldCounter(name=name, labels=labels or {})
        return self._counters[name]

    def gauge(self, name: str, labels: dict[str, str] | None = None) -> EmeraldGauge:
        """Get or create a named EmeraldGauge.

        Args:
            name: Metric name.
            labels: Optional labels to attach to this gauge.

        Returns:
            The EmeraldGauge instance.
        """
        if name not in self._gauges:
            self._gauges[name] = EmeraldGauge(name=name, labels=labels or {})
        return self._gauges[name]

    def histogram(self, name: str, buckets: list[float] | None = None) -> EmeraldHistogram:
        """Get or create a named EmeraldHistogram.

        Args:
            name: Metric name.
            buckets: Optional custom bucket boundaries.

        Returns:
            The EmeraldHistogram instance.
        """
        if name not in self._histograms:
            kwargs: dict[str, Any] = {"name": name}
            if buckets is not None:
                kwargs["buckets"] = sorted(buckets)
            self._histograms[name] = EmeraldHistogram(**kwargs)
        return self._histograms[name]

    def export(self) -> dict[str, Any]:
        """Export all collected metrics as a serializable dictionary.

        Returns:
            Dictionary with counters, gauges, and histograms sections,
            each containing metric names mapped to their current values.
        """
        return {
            "counters": {name: {"value": c.value, "labels": c.labels} for name, c in self._counters.items()},
            "gauges": {name: {"value": g.value, "labels": g.labels} for name, g in self._gauges.items()},
            "histograms": {
                name: {
                    "observation_count": len(h.observations),
                    "bucket_counts": h.get_bucket_counts(),
                    "labels": h.labels,
                }
                for name, h in self._histograms.items()
            },
        }

    def reset(self) -> None:
        """Clear all registered metrics."""
        self._counters.clear()
        self._gauges.clear()
        self._histograms.clear()
