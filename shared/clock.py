"""The one clock of the backend: current UTC time as a *naive* datetime.

Stored timestamps, API payloads and Docker's parsed log timestamps are all
naive UTC, so an aware datetime cannot be compared with them.
``datetime.utcnow()`` returned the same value but is deprecated since Python
3.12; ``datetime.now()`` is not a replacement, as it is in the host's timezone.
"""

from datetime import datetime, timezone


def utcnow() -> datetime:
    """Current UTC time without tzinfo."""
    return datetime.now(timezone.utc).replace(tzinfo=None)
