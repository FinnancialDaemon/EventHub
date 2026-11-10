"""Errors of the event hub. The message is always safe to show to the user (never a secret)."""


class EventHubError(Exception):
    """Base class: a condition the hub knows how to report."""


class ConfigError(EventHubError):
    """Bad or missing configuration, or an unsafe environment."""


class AuthError(EventHubError):
    """Token problem; the message is safe to show (never contains a secret)."""


class PublishError(EventHubError):
    """A fact the store refuses. `status` is the HTTP status the API will map it to: 403 (this source may not publish this
    kind) or 422 (the fact is malformed). The message names the rule, never an echo of the offending value."""

    def __init__(self, status: int, message: str):
        super().__init__(message)
        self.status = status
