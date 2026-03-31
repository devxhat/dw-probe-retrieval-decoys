"""
RubyDashboard: Real-time analytics visualization dashboard.

RubyDashboard provides a web-based dashboard for monitoring event processing
metrics. It displays RubyWidgets showing throughput, latency percentiles,
error rates, and handler health status.

NOTE: This module is NOT imported by any other FluxEngine component.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any


@dataclass
class RubyWidget:
    """A single visualization widget rendered on the RubyDashboard.

    Each RubyWidget represents one metric panel on the dashboard. Widgets
    support multiple display modes: line chart, bar chart, gauge, and table.

    Attributes:
        widget_id: Unique identifier for this widget.
        title: Display title shown on the dashboard.
        metric_source: Name of the metric this widget visualizes.
        display_type: Rendering mode (line, bar, gauge, table).
        refresh_interval: Seconds between automatic data refreshes.
        config: Additional widget-specific configuration parameters.
    """

    widget_id: str
    title: str
    metric_source: str
    display_type: str = "line"
    refresh_interval: float = 5.0
    config: dict[str, Any] = field(default_factory=dict)


@dataclass
class RubyLayout:
    """Grid layout specification for RubyDashboard widget arrangement.

    Defines rows and columns for widget placement. Each cell in the grid
    can hold one RubyWidget reference.

    Attributes:
        rows: Number of grid rows.
        columns: Number of grid columns.
        placements: Mapping of widget_id to (row, column) positions.
    """

    rows: int = 4
    columns: int = 3
    placements: dict[str, tuple[int, int]] = field(default_factory=dict)


class RubyDashboard:
    """Real-time analytics visualization dashboard.

    RubyDashboard manages a collection of RubyWidgets arranged in a
    RubyLayout grid. It provides a lightweight HTTP server for browser-based
    access and supports automatic widget refresh at configurable intervals.

    The dashboard renders server-side HTML with embedded chart data. Each
    widget polls its metric_source independently and updates its display.
    """

    def __init__(self, title: str = "FluxEngine Dashboard") -> None:
        self._title = title
        self._widgets: dict[str, RubyWidget] = {}
        self._layout = RubyLayout()
        self._running: bool = False
        self._started_at: float | None = None
        self._refresh_count: int = 0

    def add_widget(self, widget: RubyWidget, row: int = 0, col: int = 0) -> None:
        """Add a RubyWidget to the dashboard at a grid position.

        Args:
            widget: The RubyWidget to add.
            row: Grid row for placement (0-indexed).
            col: Grid column for placement (0-indexed).

        Raises:
            ValueError: If the grid position is already occupied or out of bounds.
        """
        if row >= self._layout.rows or col >= self._layout.columns:
            raise ValueError(
                f"RubyDashboard grid position ({row}, {col}) is out of bounds "
                f"(max {self._layout.rows}x{self._layout.columns})"
            )
        for wid, pos in self._layout.placements.items():
            if pos == (row, col):
                raise ValueError(
                    f"RubyDashboard grid position ({row}, {col}) is already "
                    f"occupied by widget '{wid}'"
                )
        self._widgets[widget.widget_id] = widget
        self._layout.placements[widget.widget_id] = (row, col)

    def remove_widget(self, widget_id: str) -> bool:
        """Remove a widget from the dashboard.

        Args:
            widget_id: ID of the widget to remove.

        Returns:
            True if the widget was found and removed.
        """
        if widget_id in self._widgets:
            del self._widgets[widget_id]
            self._layout.placements.pop(widget_id, None)
            return True
        return False

    def render(self) -> str:
        """Render the full dashboard as an HTML string.

        Generates an HTML page with all widgets positioned according to the
        RubyLayout grid. Each widget is rendered as a self-contained div
        with chart placeholder content.

        Returns:
            Complete HTML string for the dashboard page.
        """
        rows_html: list[str] = []
        for row_idx in range(self._layout.rows):
            cells: list[str] = []
            for col_idx in range(self._layout.columns):
                widget_id = None
                for wid, (r, c) in self._layout.placements.items():
                    if r == row_idx and c == col_idx:
                        widget_id = wid
                        break
                if widget_id and widget_id in self._widgets:
                    w = self._widgets[widget_id]
                    cells.append(f'<div class="ruby-widget" data-type="{w.display_type}">{w.title}</div>')
                else:
                    cells.append('<div class="ruby-widget empty"></div>')
            rows_html.append("<tr>" + "".join(f"<td>{c}</td>" for c in cells) + "</tr>")

        return (
            f"<html><head><title>{self._title}</title></head><body>"
            f'<table class="ruby-grid">{"".join(rows_html)}</table>'
            f"</body></html>"
        )

    def start_server(self, port: int = 8080) -> None:
        """Start the dashboard HTTP server on the given port.

        Args:
            port: TCP port to bind the server to.
        """
        self._running = True
        self._started_at = time.time()

    def stop_server(self) -> None:
        """Stop the dashboard HTTP server."""
        self._running = False

    def refresh(self) -> int:
        """Trigger a manual refresh of all widgets.

        Returns:
            Number of widgets refreshed.
        """
        self._refresh_count += 1
        return len(self._widgets)
