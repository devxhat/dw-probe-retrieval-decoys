"""
AmethystRegistry: Handler registration and lifecycle management.

AmethystRegistry manages the lifecycle of event handlers. Each handler is
wrapped in an AmethystHandlerEntry that tracks its state, health, and
invocation statistics. The registry supports AmethystHandlerGroups for
load-balanced handler pools.
"""
from __future__ import annotations

import fnmatch
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)


@dataclass
class AmethystHandlerEntry:
    """A registered handler with lifecycle metadata.

    Attributes:
        handler_id: Unique identifier for this handler.
        handler_fn: The callable that processes events.
        event_patterns: Glob patterns this handler subscribes to.
        state: Current lifecycle state (active, paused, error).
        invocation_count: Total number of times this handler was invoked.
        last_invoked: Unix timestamp of the most recent invocation.
        error_count: Number of consecutive errors encountered.
    """

    handler_id: str
    handler_fn: Callable[..., Any]
    event_patterns: list[str]
    state: str = "active"
    invocation_count: int = 0
    last_invoked: float | None = None
    error_count: int = 0


class AmethystHandlerGroup:
    """A load-balanced pool of AmethystHandlerEntries for the same pattern set.

    AmethystHandlerGroups distribute events across multiple handlers using
    round-robin selection. This enables horizontal scaling of event processing.

    Args:
        group_id: Unique name for this handler group.
    """

    def __init__(self, group_id: str) -> None:
        self.group_id = group_id
        self._members: list[AmethystHandlerEntry] = []
        self._index: int = 0

    def add(self, entry: AmethystHandlerEntry) -> None:
        """Add a handler entry to this AmethystHandlerGroup."""
        self._members.append(entry)

    def remove(self, handler_id: str) -> bool:
        """Remove a handler from this group by ID. Returns True if found."""
        for i, member in enumerate(self._members):
            if member.handler_id == handler_id:
                self._members.pop(i)
                return True
        return False

    def next(self) -> AmethystHandlerEntry | None:
        """Get the next handler in round-robin order."""
        active = [m for m in self._members if m.state == "active"]
        if not active:
            return None
        entry = active[self._index % len(active)]
        self._index += 1
        return entry


class AmethystRegistry:
    """Central registry for event handler lifecycle management.

    The AmethystRegistry stores all AmethystHandlerEntry instances and provides
    lookup, registration, and health inspection. Handlers can be individually
    paused, resumed, or removed.
    """

    def __init__(self) -> None:
        self._handlers: dict[str, AmethystHandlerEntry] = {}
        self._groups: dict[str, AmethystHandlerGroup] = {}

    def register(
        self,
        handler_id: str,
        handler_fn: Callable[..., Any],
        patterns: list[str],
    ) -> AmethystHandlerEntry:
        """Register a new handler in the AmethystRegistry.

        Args:
            handler_id: Unique ID for the handler.
            handler_fn: Callable to invoke when matching events arrive.
            patterns: List of glob patterns this handler listens to.

        Returns:
            The created AmethystHandlerEntry.

        Raises:
            ValueError: If handler_id is already registered.
        """
        if handler_id in self._handlers:
            raise ValueError(f"Handler '{handler_id}' is already registered in AmethystRegistry")
        entry = AmethystHandlerEntry(
            handler_id=handler_id,
            handler_fn=handler_fn,
            event_patterns=patterns,
        )
        self._handlers[handler_id] = entry
        logger.info("AmethystRegistry registered handler %s for patterns %s", handler_id, patterns)
        return entry

    def unregister(self, handler_id: str) -> bool:
        """Remove a handler from the AmethystRegistry.

        Args:
            handler_id: ID of the handler to remove.

        Returns:
            True if the handler was found and removed, False otherwise.
        """
        if handler_id in self._handlers:
            del self._handlers[handler_id]
            logger.info("AmethystRegistry unregistered handler %s", handler_id)
            return True
        return False

    def lookup(self, event_type: str) -> list[AmethystHandlerEntry]:
        """Find all active handlers matching an event type.

        Iterates all registered AmethystHandlerEntry instances and returns
        those whose event_patterns match the given event_type and whose
        state is 'active'.

        Args:
            event_type: The dot-separated event type string to match.

        Returns:
            List of matching AmethystHandlerEntry objects.
        """
        results: list[AmethystHandlerEntry] = []
        for entry in self._handlers.values():
            if entry.state != "active":
                continue
            for pattern in entry.event_patterns:
                if fnmatch.fnmatch(event_type, pattern):
                    results.append(entry)
                    break
        return results

    def get_health(self, handler_id: str) -> dict[str, Any]:
        """Retrieve health information for a specific handler.

        Args:
            handler_id: ID of the handler to inspect.

        Returns:
            Dictionary with state, invocation_count, error_count, and
            last_invoked timestamp.

        Raises:
            KeyError: If the handler_id is not found.
        """
        if handler_id not in self._handlers:
            raise KeyError(f"Handler '{handler_id}' not found in AmethystRegistry")
        entry = self._handlers[handler_id]
        return {
            "handler_id": entry.handler_id,
            "state": entry.state,
            "invocation_count": entry.invocation_count,
            "error_count": entry.error_count,
            "last_invoked": entry.last_invoked,
        }

    def list_handlers(self) -> list[str]:
        """Return a sorted list of all registered handler IDs.

        Returns:
            List of handler_id strings.
        """
        return sorted(self._handlers.keys())
