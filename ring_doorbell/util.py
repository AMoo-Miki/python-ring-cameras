"""Module for common utility functions."""

from __future__ import annotations

import asyncio
import datetime
import logging
from contextlib import suppress
from functools import update_wrapper
from threading import Lock
from typing import TYPE_CHECKING, Any
from warnings import warn

from typing_extensions import ParamSpec, TypeVar

from ring_doorbell.const import KIND_MOTION_OTHER, MOTION_SUBTYPES
from ring_doorbell.exceptions import RingError

if TYPE_CHECKING:
    from collections.abc import Callable, Coroutine

    from .auth import Auth
    from .generic import RingGeneric
    from .group import RingLightGroup
    from .listen.eventlistener import RingEventListener
    from .ring import Ring

    _T = TypeVar(
        "_T", bound=Auth | Ring | RingGeneric | RingLightGroup | RingEventListener
    )
    _R = TypeVar("_R")
    _P = ParamSpec("_P")

_logger = logging.getLogger(__name__)


def parse_datetime(datetime_str: str) -> datetime.datetime:
    """Parse a datetime string into a datetime object.

    Ring api has inconsistent datetime string patterns.
    """
    # Check if the datetime string contains a period which precedes 'Z',
    # indicating microseconds
    if "." in datetime_str and datetime_str.endswith("Z"):
        # String contains microseconds and ends with 'Z'
        format_str = "%Y-%m-%dT%H:%M:%S.%fZ"
    else:
        # String does not contain microseconds, should end with 'Z'
        # Could be updated to handle other formats
        format_str = "%Y-%m-%dT%H:%M:%SZ"
    try:
        res = datetime.datetime.strptime(datetime_str, format_str).replace(
            tzinfo=datetime.UTC
        )
    except ValueError:
        _logger.exception(
            "Unable to parse datetime string %s, defaulting to now time", datetime_str
        )
        res = datetime.datetime.now(datetime.UTC)
    return res


def image_content_type(data: bytes | None) -> str | None:
    """Return the media type of a Ring image by its leading bytes.

    Ring returns JPEG for most cameras but a raw H.264 frame (Annex B) for some,
    e.g. notification images from the Wired Doorbell Pro 4K.
    """
    if not data:
        return None
    if data.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if data.startswith((b"\x00\x00\x00\x01", b"\x00\x00\x01")):
        return "video/h264"
    return "application/octet-stream"


def resolve_motion_subtype(subtype: str | None, detection_type: str | None) -> str:
    """Return the motion subtype of a push, or other_motion when unknown.

    Pushes carry the computer vision classification in both ``subtype`` and
    ``detection_type``; they agree in practice, ``subtype`` is preferred.
    """
    for value in (subtype, detection_type):
        if value in MOTION_SUBTYPES:
            return value  # type: ignore[return-value]
    return KIND_MOTION_OTHER


def get_detection_types(entry: dict[str, Any]) -> list[str]:
    """Return every detection type of a history entry, in detection order.

    History records one entry per ding with a primary ``detection_type`` and a
    ``detection_types`` list of every detection in it (e.g. human then
    package_delivery). Handles both the doorbot history shape (``cv_properties``)
    and the location history shape (``cv``).
    """
    cv = entry.get("cv_properties") or entry.get("cv") or {}
    types = [
        dt["detection_type"]
        for dt in cv.get("detection_types") or []
        if dt.get("detection_type")
    ]
    if (primary := cv.get("detection_type")) and primary not in types:
        types.append(primary)
    return types


def is_ai_description(provider: str | None) -> bool:
    """Return whether a description provider marks the text as written by AI.

    Ring names every contributor in one comma-separated value, e.g.
    ``llm,identity,enriched_name``.
    """
    return isinstance(provider, str) and any(
        part.strip() == "llm" for part in provider.split(",")
    )


def snapshot_timestamp_to_datetime(
    timestamp_ms: float | None,
) -> datetime.datetime | None:
    """Convert a Ring snapshot millisecond epoch to a tz-aware datetime.

    Returns ``None`` when the timestamp is missing or zero, which Ring uses to
    indicate that no Snapshot Capture frame exists yet for the device.
    """
    if not timestamp_ms:
        return None
    return datetime.datetime.fromtimestamp(timestamp_ms / 1000, tz=datetime.UTC)


class _DeprecatedSyncApiHandler:
    def __init__(self, auth: Auth) -> None:
        self.auth = auth
        self._sync_lock = Lock()

    async def run_and_close_session(
        self,
        async_method: Callable[_P, Coroutine[Any, Any, _R]],
        *args: _P.args,
        **kwargs: _P.kwargs,
    ) -> _R:
        try:
            self._sync_lock.acquire()
            res = await async_method(*args, **kwargs)
        finally:
            with suppress(Exception):
                await self.auth.async_close()
            self._sync_lock.release()

        return res

    @staticmethod
    def check_no_loop(classname: str, method_name: str) -> None:
        current_loop = None
        with suppress(RuntimeError):
            current_loop = asyncio.get_running_loop()
        if current_loop:
            msg = (
                f"You cannot call deprecated sync function {classname}.{method_name} "
                "from within a running event loop."
            )
            raise RingError(msg)

    def get_api_query(
        self,
        class_instance: _T,
        method_name: str,
    ) -> Any:
        """Return deprecated sync api query attribute."""
        classname = type(class_instance).__name__

        def _deprecated_sync_function(
            async_func: Callable[_P, Coroutine[Any, Any, _R]],
        ) -> Callable[_P, _R]:
            def wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
                self.check_no_loop(classname, method_name)
                msg = (
                    f"{classname}.{method_name} is deprecated, use "
                    f"{classname}.{async_method_name}"
                )
                warn(msg, DeprecationWarning, stacklevel=1)
                return asyncio.run(
                    self.run_and_close_session(async_func, *args, **kwargs)
                )

            return update_wrapper(wrapper, async_func)

        async_method_name = f"async_{method_name}"
        async_method = getattr(class_instance, async_method_name)
        return _deprecated_sync_function(async_method)

    def get_api_property(
        self,
        class_instance: _T,
        method_name: str,
    ) -> Any:
        """Return deprecated sync api property value."""
        classname = type(class_instance).__name__
        self.check_no_loop(classname, method_name)
        async_method_name = f"async_get_{method_name}"
        msg = (
            f"{classname}.{method_name} is deprecated, use "
            f"{classname}.{async_method_name}"
        )
        warn(msg, DeprecationWarning, stacklevel=1)
        async_method = getattr(class_instance, async_method_name)
        return asyncio.run(self.run_and_close_session(async_method))

    def set_api_property(
        self,
        class_instance: _T,
        property_name: str,
        value: Any,
    ) -> None:
        """Set sync api property value."""
        classname = type(class_instance).__name__

        self.check_no_loop(classname, property_name)
        async_method_name = f"async_set_{property_name}"
        msg = (
            f"{classname}.{property_name} is deprecated, use "
            f"{classname}.{async_method_name}"
        )
        warn(msg, DeprecationWarning, stacklevel=1)
        async_method = getattr(class_instance, async_method_name)
        asyncio.run(self.run_and_close_session(async_method, value))
