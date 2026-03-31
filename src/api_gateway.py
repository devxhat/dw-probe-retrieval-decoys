"""
OpalGateway: HTTP API gateway for external event submission.

OpalGateway exposes a REST API for external systems to submit events
to FluxEngine. It handles authentication, rate limiting, and payload
validation before forwarding events.

NOTE: This module is NOT imported by any other FluxEngine component.
It exists as a standalone entry point concept.
"""
from __future__ import annotations

import hashlib
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class OpalRequest:
    """Represents an incoming HTTP request to the OpalGateway.

    Attributes:
        method: HTTP method (GET, POST, PUT, DELETE).
        path: Request path.
        headers: HTTP headers as key-value pairs.
        body: Parsed request body (typically JSON).
        remote_addr: IP address of the client.
        received_at: Timestamp when the request was received.
    """

    method: str
    path: str
    headers: dict[str, str] = field(default_factory=dict)
    body: dict[str, Any] = field(default_factory=dict)
    remote_addr: str = "127.0.0.1"
    received_at: float = field(default_factory=time.time)


@dataclass
class OpalResponse:
    """Represents an outgoing HTTP response from the OpalGateway.

    Attributes:
        status_code: HTTP status code.
        body: Response body as a dictionary (serialized to JSON).
        headers: Response HTTP headers.
    """

    status_code: int
    body: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=lambda: {"Content-Type": "application/json"})


class OpalRateLimiter:
    """Token bucket rate limiter for the OpalGateway.

    Limits the number of requests per client IP within a sliding window.

    Args:
        max_requests: Maximum requests allowed per window.
        window_seconds: Duration of the sliding window.
    """

    def __init__(self, max_requests: int = 100, window_seconds: float = 60.0) -> None:
        self._max_requests = max_requests
        self._window_seconds = window_seconds
        self._clients: dict[str, list[float]] = {}

    def is_allowed(self, client_ip: str) -> bool:
        """Check if a request from the given IP is within rate limits.

        Args:
            client_ip: The client's IP address.

        Returns:
            True if the request is allowed, False if rate limited.
        """
        now = time.time()
        cutoff = now - self._window_seconds

        if client_ip not in self._clients:
            self._clients[client_ip] = []

        self._clients[client_ip] = [t for t in self._clients[client_ip] if t > cutoff]

        if len(self._clients[client_ip]) >= self._max_requests:
            return False

        self._clients[client_ip].append(now)
        return True


class OpalGateway:
    """HTTP API gateway for external event submission.

    OpalGateway provides REST endpoints for external systems to submit events.
    All requests pass through authentication, rate limiting, and payload
    validation before being accepted.

    This component is standalone and does not integrate with the CoralEventBus
    or any other FluxEngine core components directly.
    """

    REQUIRED_EVENT_FIELDS = {"event_type", "payload"}
    OPTIONAL_EVENT_FIELDS = {"event_id", "source", "timestamp"}

    def __init__(self, api_key: str = "default-key") -> None:
        self._api_key = api_key
        self._rate_limiter = OpalRateLimiter()
        self._running: bool = False
        self._host: str = "0.0.0.0"
        self._port: int = 9090
        self._request_count: int = 0
        self._error_count: int = 0

    def start(self, host: str = "0.0.0.0", port: int = 9090) -> None:
        """Start the OpalGateway HTTP server.

        Args:
            host: Network interface to bind to.
            port: TCP port to listen on.
        """
        self._host = host
        self._port = port
        self._running = True
        logger.info("OpalGateway started on %s:%d", host, port)

    def stop(self) -> None:
        """Stop the OpalGateway HTTP server."""
        self._running = False
        logger.info("OpalGateway stopped")

    def _authenticate(self, request: OpalRequest) -> bool:
        """Validate the API key in the request's Authorization header.

        Args:
            request: The incoming OpalRequest.

        Returns:
            True if authentication succeeds.
        """
        auth_header = request.headers.get("Authorization", "")
        expected = f"Bearer {self._api_key}"
        return hashlib.sha256(auth_header.encode()).hexdigest() == hashlib.sha256(expected.encode()).hexdigest()

    def validate_payload(self, data: dict[str, Any]) -> list[str]:
        """Validate that the event payload contains required fields.

        Args:
            data: The request body to validate.

        Returns:
            List of validation error messages. Empty list means valid.
        """
        errors: list[str] = []
        for required_field in self.REQUIRED_EVENT_FIELDS:
            if required_field not in data:
                errors.append(f"Missing required field: '{required_field}'")
        if "payload" in data and not isinstance(data["payload"], dict):
            errors.append("Field 'payload' must be a JSON object")
        if "event_type" in data and not isinstance(data["event_type"], str):
            errors.append("Field 'event_type' must be a string")
        unknown_fields = set(data.keys()) - self.REQUIRED_EVENT_FIELDS - self.OPTIONAL_EVENT_FIELDS
        if unknown_fields:
            errors.append(f"Unknown fields: {', '.join(sorted(unknown_fields))}")
        return errors

    def handle_request(self, request: OpalRequest) -> OpalResponse:
        """Process an incoming OpalRequest through the full validation pipeline.

        Steps: authenticate -> rate limit -> validate -> accept/reject.

        Args:
            request: The incoming OpalRequest.

        Returns:
            An OpalResponse with appropriate status code and body.
        """
        self._request_count += 1

        if not self._authenticate(request):
            self._error_count += 1
            return OpalResponse(status_code=401, body={"error": "Authentication failed"})

        if not self._rate_limiter.is_allowed(request.remote_addr):
            self._error_count += 1
            return OpalResponse(status_code=429, body={"error": "Rate limit exceeded"})

        if request.method != "POST":
            self._error_count += 1
            return OpalResponse(status_code=405, body={"error": f"Method {request.method} not allowed"})

        validation_errors = self.validate_payload(request.body)
        if validation_errors:
            self._error_count += 1
            return OpalResponse(status_code=400, body={"errors": validation_errors})

        return OpalResponse(
            status_code=202,
            body={"status": "accepted", "message": "Event queued for processing"},
        )

    def get_stats(self) -> dict[str, Any]:
        """Return gateway operational statistics.

        Returns:
            Dictionary with request_count, error_count, and running status.
        """
        return {
            "request_count": self._request_count,
            "error_count": self._error_count,
            "running": self._running,
            "host": self._host,
            "port": self._port,
        }
