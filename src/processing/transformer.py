"""
JadeTransformer: Event payload transformation engine.

JadeTransformer applies JadeTransformRules to event payloads, performing
field mapping, type coercion, and enrichment. Rules are defined as
JadeTransformSpec objects.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any, Callable

logger = logging.getLogger(__name__)


@dataclass
class JadeTransformSpec:
    """Specification for a single payload transformation rule.

    Each JadeTransformSpec defines a mapping from a source field to a target
    field, with an optional transform function applied during the mapping.

    Attributes:
        source_field: Dot-separated path to the source field in the payload.
        target_field: Dot-separated path to the target field in the payload.
        transform_fn: Optional callable applied to the source value before
            writing it to the target field. Defaults to identity.
        description: Human-readable description of what this rule does.
    """

    source_field: str
    target_field: str
    transform_fn: Callable[[Any], Any] = field(default_factory=lambda: lambda x: x)
    description: str = ""


class JadeTransformError(Exception):
    """Raised when a JadeTransformSpec fails to apply to an event payload."""

    def __init__(self, spec: JadeTransformSpec, original_error: Exception) -> None:
        self.spec = spec
        self.original_error = original_error
        super().__init__(
            f"JadeTransformer failed applying rule "
            f"'{spec.source_field}' -> '{spec.target_field}': {original_error}"
        )


class JadeTransformer:
    """Event payload transformation engine.

    JadeTransformer manages a collection of JadeTransformSpec rules and
    applies them to event payloads. Rules are executed in the order they
    were added. The transformer can operate as a standalone component or
    as a TopazFilter within the TopazFilterChain.

    When used as a TopazFilter, the apply method is called by the
    TopazFilterChain during event processing.
    """

    def __init__(self) -> None:
        self._rules: list[JadeTransformSpec] = []
        self._applied_count: int = 0
        self._error_count: int = 0
        self.name: str = "jade_transformer"
        self.enabled: bool = True

    def add_rule(self, spec: JadeTransformSpec) -> None:
        """Add a JadeTransformSpec to the transformer's rule set.

        Rules are applied in the order they are added. Duplicate rules
        (same source_field and target_field) are allowed and will both
        be executed.

        Args:
            spec: The JadeTransformSpec to add.
        """
        self._rules.append(spec)
        logger.info(
            "JadeTransformer added rule: %s -> %s (%s)",
            spec.source_field,
            spec.target_field,
            spec.description or "no description",
        )

    def remove_rule(self, source_field: str, target_field: str) -> bool:
        """Remove a transform rule by its field pair.

        Args:
            source_field: Source field path of the rule to remove.
            target_field: Target field path of the rule to remove.

        Returns:
            True if a matching rule was found and removed.
        """
        for i, rule in enumerate(self._rules):
            if rule.source_field == source_field and rule.target_field == target_field:
                self._rules.pop(i)
                return True
        return False

    @staticmethod
    def _get_nested(data: dict[str, Any], path: str) -> Any:
        """Retrieve a value from a nested dict using dot-separated path."""
        keys = path.split(".")
        current: Any = data
        for key in keys:
            if isinstance(current, dict):
                current = current.get(key)
            else:
                return None
        return current

    @staticmethod
    def _set_nested(data: dict[str, Any], path: str, value: Any) -> None:
        """Set a value in a nested dict using dot-separated path."""
        keys = path.split(".")
        current = data
        for key in keys[:-1]:
            if key not in current or not isinstance(current[key], dict):
                current[key] = {}
            current = current[key]
        current[keys[-1]] = value

    def apply(self, event: Any) -> Any:
        """Apply all JadeTransformSpec rules to an event's payload.

        If the event has no payload attribute or the payload is not a dict,
        the event is returned unmodified. Each rule reads from source_field,
        applies the transform_fn, and writes the result to target_field.

        Args:
            event: The event object whose payload will be transformed.

        Returns:
            The event with its payload transformed according to all rules.
        """
        if not self._rules:
            return event

        payload = getattr(event, "payload", None)
        if not isinstance(payload, dict):
            return event

        self._applied_count += 1

        for spec in self._rules:
            try:
                source_value = self._get_nested(payload, spec.source_field)
                if source_value is not None:
                    transformed = spec.transform_fn(source_value)
                    self._set_nested(payload, spec.target_field, transformed)
            except Exception as exc:
                self._error_count += 1
                logger.warning("JadeTransformer rule '%s' -> '%s' failed: %s", spec.source_field, spec.target_field, exc)

        return event

    def get_stats(self) -> dict[str, int]:
        """Return transformation statistics.

        Returns:
            Dictionary with applied_count, error_count, and rule_count.
        """
        return {
            "invocations": self._applied_count,
            "drops": 0,
            "errors": self._error_count,
            "rule_count": len(self._rules),
        }
