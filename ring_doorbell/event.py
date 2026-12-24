"""Module for ring events."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, NamedTuple


@dataclass
class RingEvent:
    """Class for ring events."""

    id: str
    doorbot_id: int
    device_name: str
    device_kind: str
    now: float
    expires_in: float
    kind: str
    state: str | None
    is_update: bool = False
    detection_type: str | None = field(default=None, repr=False)
    description_provider: str | None = field(default=None, repr=False)
    # Notification text: Ring's generic message ("There is a Person at your
    # Front Door") or, on plans that include it, an AI description of the clip.
    # description_provider tells which: see util.is_ai_description().
    description: str | None = field(default=None, repr=False)
    # Ring sends one push per detection: a single ding (``id``) can carry
    # several detections, e.g. a person and then a package, each with its own
    # notification id (``riid``). A repeat push of the same detection (same
    # ``riid``, ``is_update`` True) typically only delivers a better
    # ``description``.
    riid: str | None = None
    # Image Ring attached to the notification: fetch it with
    # RingDoorBell.async_get_event_image() soon, Ring expires it within minutes.
    image_uuid: str | None = None
    # When the image was taken, in epoch seconds.
    image_taken_at: float | None = None
    # Battery percentage reported with a low_battery device alert.
    battery_level: int | None = None

    def __getitem__(self, key: str) -> Any:
        """Get a value by string."""
        return getattr(self, key)

    def get(self, key: str) -> Any | None:
        """Get a value by string and return None if not present."""
        return getattr(self, key) if hasattr(self, key) else None

    def get_key(self) -> RingEventKey:
        """Return the identificationkey for the event."""
        return RingEventKey(self.id, self.doorbot_id, self.kind, self.now)


class RingEventKey(NamedTuple):
    """Class to identify an event.

    Used for determining if messages are updates to events. One ding can hold
    several detections with the same key, so a push is only an update if both
    its key and its ``riid`` were seen before.
    """

    id: str
    doorbot_id: int
    kind: str
    now: float
