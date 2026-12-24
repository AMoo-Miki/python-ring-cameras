"""Push client that copes with the Web Push headers Ring sends."""

from __future__ import annotations

import asyncio
import logging
from typing import TYPE_CHECKING, Any

from firebase_messaging import FcmPushClient, FcmPushClientRunState

if TYPE_CHECKING:
    from collections.abc import Callable

    from firebase_messaging.fcmpushclient import Message
    from firebase_messaging.proto.mcs_pb2 import DataMessageStanza

_logger = logging.getLogger(__name__)

# The app data keys holding a Web Push header, and the parameter of that
# header which firebase-messaging needs to decrypt the message.
_WEBPUSH_HEADER_PARAMS = {"crypto-key": "dh", "encryption": "salt"}

# How long to wait before reading from a connection that already failed
DEAD_CONNECTION_WAIT = 1


def normalize_webpush_header(header: str, name: str) -> str:
    """Reduce a Web Push header to its ``name`` parameter, with padding.

    ``Crypto-Key`` and ``Encryption`` are lists of parameters separated by
    ``;`` or ``,``, in no fixed order (RFC 8291 section 4). Names are not case
    sensitive, and values may be quoted or come without ``=`` padding. A sender
    that signs its pushes with VAPID sends ``dh=<key>; p256ecdsa=<key>``.

    firebase-messaging expects exactly ``<name>=<padded value>``, so that is
    what is returned. A header without the parameter is returned unchanged.
    """
    for segment in header.replace(",", ";").split(";"):
        param, sep, value = segment.strip().partition("=")
        if sep and param.lower() == name.lower():
            value = value.strip().strip('"').rstrip("=")
            return f"{name}={value}{'=' * (-len(value) % 4)}"
    return header


class RingFcmPushClient(FcmPushClient):
    """FcmPushClient that survives lost connections and Ring's messages.

    firebase-messaging slices the key and the salt off the Web Push headers
    by position. With a VAPID signed push that leaves the second parameter in
    the key, decoding raises, and because the exception is raised before the
    message is acknowledged the client shuts down and gets the same message
    again on every start.
    """

    def __init__(
        self,
        *args: Any,
        on_terminate: Callable[[], None] | None = None,
        on_state_change: Callable[[], None] | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialise with callbacks for a shutdown and for a new ``run_state``."""
        # The base class sets run_state, so these must exist before it does
        self._run_state = FcmPushClientRunState.CREATED
        self._on_state_change = on_state_change
        super().__init__(*args, **kwargs)
        self._on_terminate = on_terminate
        self._failed_reader: asyncio.StreamReader | None = None

    @property
    def run_state(self) -> FcmPushClientRunState:
        """Return the state of the connection."""
        return self._run_state

    @run_state.setter
    def run_state(self, state: FcmPushClientRunState) -> None:
        # A connection can drop and come back within seconds, which nobody who
        # only looks now and then would see
        changed = state != self._run_state
        self._run_state = state
        if changed and self._on_state_change:
            self._on_state_change()

    async def _receive_msg(self) -> Message | None:
        """Receive a message, without spinning on a connection that failed.

        A failed StreamReader raises its error again on every read, without
        suspending. While another task was resetting the connection,
        firebase-messaging (up to at least 0.4.5) kept reading it and logging
        the error, which blocked the event loop and so the reset itself.
        """
        if self.reader is not None and self.reader is self._failed_reader:
            await asyncio.sleep(DEAD_CONNECTION_WAIT)
            if (
                self.reader is self._failed_reader
                and self.reset_lock
                and self.reset_lock.locked()
            ):
                return None
        reader = self.reader
        try:
            return await super()._receive_msg()
        except (OSError, EOFError):
            self._failed_reader = reader
            raise

    def _app_data_by_key(
        self,
        p: DataMessageStanza,
        key: str,
        do_not_raise: bool = False,  # noqa: FBT001, FBT002
    ) -> str:
        value = super()._app_data_by_key(p, key, do_not_raise)
        if (name := _WEBPUSH_HEADER_PARAMS.get(key)) is not None:
            return normalize_webpush_header(value, name)
        return value

    def _handle_data_message(self, msg: DataMessageStanza) -> None:
        # Returning normally lets the caller acknowledge the message. If this
        # raised, the client would shut down without acknowledging and the
        # server would deliver the same message again after every restart.
        try:
            super()._handle_data_message(msg)
        except Exception:
            _logger.exception(
                "Unable to handle push message %s, skipping it", msg.persistent_id
            )

    def _terminate(self) -> None:
        """Shut down after an unrecoverable error, and say so at once."""
        super()._terminate()
        if self._on_terminate:
            try:
                self._on_terminate()
            except Exception:
                _logger.exception("Error in push client terminate callback")
