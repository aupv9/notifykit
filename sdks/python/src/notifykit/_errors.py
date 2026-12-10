from __future__ import annotations

import json
from typing import Any

# Statuses worth trying again: the server, or something in front of it, is
# busy or restarting.
RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


class NotifyKitError(Exception):
    """Base class of every error the client raises or reports."""


class ApiError(NotifyKitError):
    """The server answered with an error status.

    ``code`` is the machine-readable ``error`` field of the body
    (``invalid_notification``, ``forbidden_tenant``, ``unauthorized``, ...), or
    ``http_<status>`` when the body isn't NotifyKit's (a proxy's error page).
    """

    def __init__(self, status: int, code: str, message: str) -> None:
        super().__init__(f"{status} {code}: {message}")
        self.status = status
        self.code = code
        self.message = message

    @property
    def retryable(self) -> bool:
        """408, 429 and 5xx: the same request may succeed later."""
        return self.status in RETRYABLE_STATUSES

    @classmethod
    def from_response(cls, status: int, body: bytes, reason: str = "") -> ApiError:
        """Reads ``{"error", "message"}`` from an error response."""
        try:
            parsed: Any = json.loads(body)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict) and isinstance(parsed.get("error"), str):
            message = parsed.get("message")
            return cls(status, parsed["error"], message if isinstance(message, str) else parsed["error"])
        text = body.decode("utf-8", errors="replace").strip()[:200]
        return cls(status, f"http_{status}", text or reason or "request failed")


class NotifyKitConnectionError(NotifyKitError):
    """No answer: the connection failed, or the request timed out.

    Not named ``ConnectionError`` so it never shadows the builtin.
    """
