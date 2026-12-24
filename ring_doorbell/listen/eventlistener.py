"""Module for listening to firebase cloud messages and updating dings."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from aiohttp import ClientError
from firebase_messaging import FcmPushClientRunState, FcmRegisterConfig

from ring_doorbell.const import (
    API_URI,
    API_VERSION,
    DEFAULT_LISTEN_EVENT_EXPIRES_IN,
    DEVICE_ALERT_STATES,
    FCM_API_KEY,
    FCM_APP_ID,
    FCM_PROJECT_ID,
    FCM_RING_SENDER_ID,
    KIND_DEVICE_ALERT,
    KIND_DING,
    KIND_INTERCOM_UNLOCK,
    KIND_MOTION,
    PUSH_ACTION_DING,
    PUSH_ACTION_MOTION,
    PUSH_NOTIFICATION_KINDS,
    SUBSCRIPTION_ENDPOINT,
)
from ring_doorbell.event import RingEvent, RingEventKey
from ring_doorbell.exceptions import AuthenticationError, RingError
from ring_doorbell.util import parse_datetime, resolve_motion_subtype

from .fcmclient import RingFcmPushClient
from .listenerconfig import RingEventListenerConfig

if TYPE_CHECKING:
    from ring_doorbell.ring import Ring

_logger = logging.getLogger(__name__)

# Beyond any real time (the year 5138), and still safe to divide
MAX_TIMESTAMP_MS = 1e14

# Ring sends each device notice twice, usually within a second
DEVICE_ALERT_COPY_SECONDS = 30

OnNotificationCallable = Callable[[RingEvent], None]
CredentialsUpdatedCallable = Callable[[dict[str, Any]], None]
ConnectionCallable = Callable[[bool], None]


def _epoch_seconds(milliseconds: Any) -> float | None:
    """Return a push's millisecond timestamp in seconds, None if unusable."""
    valid = type(milliseconds) in (int, float) and 0 < milliseconds < MAX_TIMESTAMP_MS
    return milliseconds / 1000 if valid else None


@dataclass
class _Schedule:
    """Backoff and timing state of the listener's supervisor."""

    connect_delay: float
    refresh_delay: float
    next_refresh: float
    next_connect: float = 0.0
    down_since: float | None = None
    dead_since: float | None = None


class RingEventListener:
    """Class to connect to firebase cloud messaging."""

    # Ring appears to drop session info after ~24 hours, which silently stops
    # push notifications (ring-client-api refreshes every 12 hours for the same
    # reason), so the session and subscription are refreshed for as long as the
    # listener runs.
    SESSION_REFRESH_INTERVAL = 60 * 60 * 12
    # Backoff between failed attempts.
    RETRY_MIN_DELAY = 30
    RETRY_MAX_DELAY = 60 * 30
    # How often a healthy push connection is checked.
    WATCHDOG_INTERVAL = 60
    # How often it is checked while not connected, so a new connection is
    # reported promptly.
    CONNECTING_POLL_INTERVAL = 1
    # firebase-messaging retries a dropped connection itself (5 attempts with
    # growing sleeps; longer if connects time out) and then gives up for good.
    # While it is still retrying it gets this long before the listener takes
    # over.
    RECEIVER_DOWN_GRACE = 60 * 5
    # A connection that lasted this long was a working one. A server that accepts
    # the login and hangs up would otherwise be retried without any backoff.
    CONNECTION_STABLE_AFTER = 60
    # Once a push client is dead it is replaced at once if it had been working,
    # otherwise after a delay that doubles with each takeover that never
    # connects, so a long outage neither spins nor delays recovery much.
    RECONNECT_MIN_DELAY = 30
    RECONNECT_MAX_DELAY = 60 * 5
    # With the configured 60 second server heartbeat, a connection that has
    # received nothing for this long is dead even if it still reports STARTED.
    RECEIVER_STALE_AFTER = 60 * 5
    # On this many takeovers in a row without a connection, check in with FCM
    # and re-subscribe once, in case the registration itself is the problem.
    FULL_RECONNECT_AFTER = 3
    # A drop is reported only once it has lasted this long. Most last seconds and
    # lose next to nothing, but reporting them makes everything that depends on
    # the connection flicker to unavailable.
    CONNECTION_LOST_AFTER = 60

    _EXPECTED_ERRORS = (
        RingError,
        ClientError,
        TimeoutError,
        OSError,
        RuntimeError,
    )

    def __init__(
        self,
        ring: Ring,
        credentials: dict[str, Any] | None = None,
        credentials_updated_callback: CredentialsUpdatedCallable | None = None,
        *,
        config: RingEventListenerConfig | None = None,
    ) -> None:
        """Initialise the event listener with credentials.

        Provide a callback for when credentials are updated by FCM.
        """
        self._ring = ring

        self._callbacks: dict[int, OnNotificationCallable] = {}
        self._connection_callbacks: dict[int, ConnectionCallable] = {}
        self._connection_callback_counter = 0
        self.subscribed = False
        self.started = False
        self._device_model = self._ring.auth.get_device_model()

        self._credentials = credentials
        self._credentials_updated_callback = credentials_updated_callback

        self._receiver: RingFcmPushClient | None = None
        self._config: RingEventListenerConfig = (
            config or RingEventListenerConfig.default_config()
        )

        self._default_callback_id: int | None = None
        self._subscription_counter = 1
        self._intercom_unlock_counter: dict[int, int] = {}

        # asyncio primitives are created lazily inside the running loop
        self._lifecycle_lock: asyncio.Lock | None = None
        self._first_attempt_done: asyncio.Event | None = None
        self._wake_supervisor: asyncio.Event | None = None
        self._supervisor_task: asyncio.Task | None = None
        self._connect_ok = False
        self._was_working = False
        self._connected_since = 0.0
        self._subscription_refused = False
        self._stuck_count = 0
        self._last_connected = False
        self._reported_connected = False
        self._drop_report: asyncio.TimerHandle | None = None
        self._unexpected_logged: set[type[BaseException]] = set()
        self.fcm_token: str | None = None

        self._seen_events: set[tuple[RingEventKey, str]] = set()

    @property
    def connected(self) -> bool:
        """Return True when the push connection is up and subscribed with ring.

        ``started`` only means the listener is running; it may still be
        registering or recovering from a dropped connection. A connection that
        dropped less than ``CONNECTION_LOST_AFTER`` seconds ago still counts as
        connected. Always False when the listener is not started.
        """
        return self.started and (self._reported_connected or self._up)

    @property
    def _up(self) -> bool:
        """Return True when the connection is up at this moment."""
        return bool(
            self.started
            and self.subscribed
            and self._receiver
            and self._receiver.is_started()
        )

    def add_connection_callback(
        self, callback: ConnectionCallable
    ) -> Callable[[], None]:
        """Call ``callback(connected)`` whenever ``connected`` changes.

        Returns a function that removes the callback. Unlike notification
        callbacks these are kept across stop() and start().
        """
        self._connection_callback_counter += 1
        key = self._connection_callback_counter
        self._connection_callbacks[key] = callback

        def _remove() -> None:
            self._connection_callbacks.pop(key, None)

        return _remove

    def _update_connected(self) -> None:
        """Note a change of the connection, and report it when it is due."""
        up = self._up
        if up == self._last_connected:
            return
        self._last_connected = up
        _logger.debug("Push connection %s", "up" if up else "down")
        if up:
            self._connected_since = time.monotonic()
            self._cancel_drop_report()
            self._report_connected(connected=True)
        elif self._reported_connected:
            self._drop_report = asyncio.get_running_loop().call_later(
                self.CONNECTION_LOST_AFTER, self._report_drop
            )

    def _report_drop(self) -> None:
        """Report a drop that has lasted."""
        self._drop_report = None
        if self._up:
            # Back without anything having said so; record it, or the next drop
            # would go unnoticed
            self._update_connected()
        else:
            self._report_connected(connected=False)

    def _cancel_drop_report(self) -> None:
        if self._drop_report:
            self._drop_report.cancel()
            self._drop_report = None

    def _report_connected(self, *, connected: bool) -> None:
        """Tell the connection callbacks, unless they were last told the same."""
        if connected == self._reported_connected:
            return
        self._reported_connected = connected
        for callback in list(self._connection_callbacks.values()):
            try:
                callback(connected)
            except Exception:
                _logger.exception("Error in ring connection callback")

    def _credentials_updated_cb(self, creds: dict[str, Any]) -> None:
        self._credentials = creds
        if self._credentials_updated_callback:
            try:
                self._credentials_updated_callback(creds)
            except Exception:
                _logger.exception("Error in ring credentials callback")

    async def add_subscription_to_ring(self, token: str) -> None:
        """Add subscription to ring."""
        if not self._ring.session:
            await self._ring.async_create_session()

        session_patch_data = {
            "device": {
                "metadata": {
                    "api_version": API_VERSION,
                    "device_model": self._device_model,
                    "pn_dict_version": "2.0.0",
                    "pn_service": "fcm",
                },
                "os": "android",
                "push_notification_token": token,
            }
        }
        resp = await self._ring.auth.async_query(
            API_URI + SUBSCRIPTION_ENDPOINT,
            method="PATCH",
            json=session_patch_data,
            raise_for_status=False,
        )
        if resp.status_code != 204:
            _logger.error(
                "Unable to subscribe to ring push notifications, response was %s %s",
                resp.status_code,
                resp.text,
            )
            self.subscribed = False
            return

        self.subscribed = True
        # Update devices for the intercom unlock events
        if not self._ring.devices_data:
            await self._ring.async_update_devices()

    def add_notification_callback(self, callback: OnNotificationCallable) -> int:
        """Add a callback to be notified on event."""
        sub_id = self._subscription_counter

        self._callbacks[sub_id] = callback
        self._subscription_counter += 1

        return sub_id

    def remove_notification_callback(self, subscription_id: int) -> None:
        """Remove a notification callback by id."""
        if subscription_id == self._default_callback_id:
            msg = (
                "Cannot remove the default callback for ring-doorbell with value "
                f"{subscription_id}"
            )
            raise RingError(msg)

        if subscription_id not in self._callbacks:
            msg = f"ID {subscription_id} is not a valid callback id"
            raise RingError(msg)

        del self._callbacks[subscription_id]

    def _lock(self) -> asyncio.Lock:
        if self._lifecycle_lock is None:
            self._lifecycle_lock = asyncio.Lock()
        return self._lifecycle_lock

    async def stop(self) -> None:
        """Stop the listener and clear the notification callbacks.

        Safe to call at any time, including while start() is still connecting.
        start() and stop() are serialised, so a start() issued during a stop()
        runs after it completes.
        """
        async with self._lock():
            self.started = False
            self._connect_ok = False
            # A stop is not a drop that might mend, so report it without delay
            self._cancel_drop_report()
            self._report_connected(connected=False)

            task = self._supervisor_task
            self._supervisor_task = None
            try:
                if task and not task.done():
                    task.cancel()
                    if task is not asyncio.current_task():
                        # Unlike awaiting the task, this does not swallow a
                        # cancellation of stop() itself
                        await asyncio.wait({task})
            finally:
                # Also when stop() is cancelled, or the push client would go on
                # running in a listener that says it is stopped
                await self._stop_receiver()
                self._callbacks = {}
                self._default_callback_id = None
                self.subscribed = False
                self.fcm_token = None
                self._update_connected()

    async def start(
        self,
        *,
        timeout: int = 10,
    ) -> bool:
        """Start the listener.

        Registering, subscribing, refreshing the session and recovering a dead
        push connection happen in a background supervisor task that retries
        until stop() is called. This waits up to ``timeout`` seconds for the
        first attempt and returns whether it registered, subscribed and launched
        the push client; on False the listener keeps trying in the background.
        Use ``connected`` or add_connection_callback() to follow the connection.
        """
        async with self._lock():
            if not self.started:
                self._launch()
            task = self._supervisor_task
            first_attempt = self._first_attempt_done
        if TYPE_CHECKING:
            assert task
            assert first_attempt

        # Not under the lock, so that stop() can run meanwhile
        waiter = asyncio.ensure_future(first_attempt.wait())
        try:
            await asyncio.wait(
                {waiter, task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED
            )
        finally:
            waiter.cancel()
        return self._supervisor_task is task and self._connect_ok

    def _launch(self) -> None:
        """Register the ring callback and start the supervisor task."""
        _logger.debug("Starting event listener")
        self.started = True
        self._connect_ok = False
        self._was_working = False
        self._stuck_count = 0
        self._first_attempt_done = asyncio.Event()

        # Consumers may read active_alerts() inside their callback.
        self._default_callback_id = self._subscription_counter
        self._subscription_counter += 1
        self._callbacks = {
            self._default_callback_id: self._ring._add_event_to_dings_data,  # noqa: SLF001
            **self._callbacks,
        }
        self._supervisor_task = asyncio.create_task(self._supervise())

    async def _supervise(self) -> None:
        """Keep the push subscription alive until the listener is stopped.

        Connecting and refreshing each keep their own schedule and backoff, so
        a failure in one never stops the connection from being watched.
        """
        sched = _Schedule(
            connect_delay=self.RETRY_MIN_DELAY,
            refresh_delay=self.RETRY_MIN_DELAY,
            next_refresh=time.monotonic() + self.SESSION_REFRESH_INTERVAL,
        )
        while self.started:
            problem = self._receiver_problem()
            if problem is None:
                await self._when_healthy(sched)
            else:
                await self._when_unhealthy(sched, problem)
            self._update_connected()
            if self._first_attempt_done:
                self._first_attempt_done.set()
            # Not ``connected``: a drop not yet reported needs watching too
            if self._up:
                wait = min(
                    self.WATCHDOG_INTERVAL,
                    max(0, sched.next_refresh - time.monotonic()),
                )
            else:
                wait = self.CONNECTING_POLL_INTERVAL
            await self._sleep(wait)

    async def _sleep(self, wait: float) -> None:
        """Sleep until the next check, or until the push client dies."""
        if self._wake_supervisor is None:
            self._wake_supervisor = asyncio.Event()
        self._wake_supervisor.clear()
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(self._wake_supervisor.wait(), wait)

    def _on_receiver_terminated(self) -> None:
        """Have the supervisor replace a push client that shut itself down."""
        if self._wake_supervisor:
            self._wake_supervisor.set()

    async def _when_healthy(self, sched: _Schedule) -> None:
        sched.down_since = sched.dead_since = None
        if time.monotonic() - self._connected_since >= self.CONNECTION_STABLE_AFTER:
            self._was_working = True
            self._stuck_count = 0
        if time.monotonic() < sched.next_refresh:
            return
        try:
            await self._refresh_session()
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            wait = self._error_wait(ex, sched.refresh_delay)
            self._log_error(ex, wait)
            sched.next_refresh = time.monotonic() + wait
            sched.refresh_delay = min(sched.refresh_delay * 2, self.RETRY_MAX_DELAY)
        else:
            sched.refresh_delay = self.RETRY_MIN_DELAY
            sched.next_refresh = time.monotonic() + self.SESSION_REFRESH_INTERVAL

    async def _when_unhealthy(self, sched: _Schedule, problem: str) -> None:
        now = time.monotonic()
        if self._receiver is None:
            due = 0.0
        elif problem == "dead":
            sched.dead_since = sched.dead_since or now
            due = sched.dead_since + self._reconnect_delay()
        else:
            # firebase-messaging is still retrying; give it time first
            sched.down_since = sched.down_since or now
            due = sched.down_since + self.RECEIVER_DOWN_GRACE
        if now < max(due, sched.next_connect):
            return
        try:
            if self._receiver is None:
                await self._full_connect()
                # From the age of the session, which may be an older one
                sched.next_refresh = (
                    self._ring.session_refresh_time or time.monotonic()
                ) + self.SESSION_REFRESH_INTERVAL
            else:
                _logger.warning(
                    "Push connection %s, reconnecting",
                    "lost" if problem == "dead" else "stuck",
                )
                if not self._was_working:
                    self._stuck_count += 1
                await self._reconnect()
        except asyncio.CancelledError:
            raise
        except Exception as ex:  # noqa: BLE001
            wait = self._error_wait(ex, sched.connect_delay)
            self._log_error(ex, wait)
            sched.next_connect = time.monotonic() + wait
            sched.connect_delay = min(sched.connect_delay * 2, self.RETRY_MAX_DELAY)
        else:
            sched.connect_delay = self.RETRY_MIN_DELAY
            sched.down_since = sched.dead_since = None

    def _reconnect_delay(self) -> float:
        """Return how long to wait before replacing a dead push client.

        Immediately after a working connection drops; otherwise backing off, as
        each takeover that never connects means the network is still down.
        """
        if self._was_working:
            return 0
        return min(
            self.RECONNECT_MIN_DELAY * 2**self._stuck_count, self.RECONNECT_MAX_DELAY
        )

    def _error_wait(self, ex: Exception, delay: float) -> float:
        # A revoked login does not fix itself quickly; do not hammer the API
        return self.RETRY_MAX_DELAY if isinstance(ex, AuthenticationError) else delay

    def _log_error(self, ex: Exception, wait: float) -> None:
        if isinstance(ex, self._EXPECTED_ERRORS):
            _logger.warning(
                "Ring push listener error, retrying in %s seconds: %s", wait, ex
            )
        elif type(ex) not in self._unexpected_logged:
            # Full traceback once per error type, then a plain line
            self._unexpected_logged.add(type(ex))
            _logger.exception(
                "Unexpected ring push listener error, retrying in %s seconds", wait
            )
        else:
            _logger.warning(
                "Unexpected ring push listener error, retrying in %s seconds: %r",
                wait,
                ex,
            )

    def _receiver_problem(self) -> str | None:
        """Return "dead", "down" or None for a healthy push client.

        firebase-messaging leaves the client STOPPING after it gives up
        reconnecting, returns from its listen task without stopping when the
        first connection fails, and stops heartbeating for good if its monitor
        task errors, so its run state alone cannot be trusted.
        """
        receiver = self._receiver
        if receiver is None or receiver.run_state in (
            FcmPushClientRunState.STOPPING,
            FcmPushClientRunState.STOPPED,
        ):
            return "dead"
        if any(task.done() for task in receiver.tasks):
            return "dead"
        if not receiver.is_started():
            return "down"
        last = receiver.last_message_time
        if last is not None and time.time() - last > self.RECEIVER_STALE_AFTER:
            return "dead"
        return None

    def _new_receiver(self) -> RingFcmPushClient:
        return RingFcmPushClient(
            self._on_notification,
            FcmRegisterConfig(
                FCM_PROJECT_ID, FCM_APP_ID, FCM_API_KEY, FCM_RING_SENDER_ID
            ),
            self._credentials,
            self._credentials_updated_cb,
            config=self._config,
            http_client_session=self._ring.auth.session,
            on_terminate=self._on_receiver_terminated,
            on_state_change=self._update_connected,
        )

    async def _stop_receiver(self) -> None:
        receiver = self._receiver
        self._receiver = None
        # FcmPushClient.stop() fails if start() was never called on it
        if receiver and receiver.run_state != FcmPushClientRunState.CREATED:
            try:
                await receiver.stop()
            except Exception:  # noqa: BLE001
                _logger.debug("Error stopping push client", exc_info=True)

    async def _full_connect(self) -> None:
        """Check in to FCM, subscribe the token with ring and start the client."""
        self._connect_ok = False
        self._was_working = False
        await self._stop_receiver()
        receiver = self._new_receiver()
        try:
            token = await receiver.checkin_or_register()
        except (KeyError, TypeError, ValueError) as ex:
            if not self._credentials:
                raise
            # Corrupt stored credentials never recover; register afresh now
            _logger.warning(
                "Stored push credentials are unusable (%r), registering afresh", ex
            )
            self._credentials = None
            receiver = self._new_receiver()
            token = await receiver.checkin_or_register()
        if not token:
            msg = "Ring listener unable to check in to fcm"
            raise RingError(msg)
        self.fcm_token = token

        # Check-in may have registered a new token, so always re-subscribe; only
        # replace the session when it is old enough to have been dropped, or when
        # ring refused the last subscription, which may be why.
        refreshed = self._ring.session_refresh_time
        if (
            refreshed is None
            or time.monotonic() - refreshed > self.SESSION_REFRESH_INTERVAL
            or self._subscription_refused
        ):
            await self._ring.async_create_session()
        await self.add_subscription_to_ring(token)
        self._subscription_refused = not self.subscribed
        if not self.subscribed:
            msg = "Unable to subscribe to ring push notifications"
            raise RingError(msg)

        self._receiver = receiver
        await receiver.start()
        self._connect_ok = True

    async def _reconnect(self) -> None:
        """Replace a dead push client, reusing the registered credentials."""
        self._was_working = False
        if (
            not self._credentials
            or not self.subscribed
            or self._stuck_count == self.FULL_RECONNECT_AFTER
        ):
            await self._full_connect()
            return
        await self._stop_receiver()
        receiver = self._new_receiver()
        self._receiver = receiver
        await receiver.start()

    async def _refresh_session(self) -> None:
        if TYPE_CHECKING:
            assert self.fcm_token
        _logger.debug("Refreshing ring session")
        await self._ring.async_create_session()
        was_subscribed = self.subscribed
        await self.add_subscription_to_ring(self.fcm_token)
        if not self.subscribed:
            # The existing subscription most likely still works
            self.subscribed = was_subscribed
            msg = "Unable to re-subscribe to ring push notifications"
            raise RingError(msg)

    def _get_ding_event(self, gcm_data: dict[str, Any]) -> RingEvent:
        ding = gcm_data["ding"]
        action = gcm_data["action"]
        subtype = gcm_data.get("subtype")
        detection_type = ding.get("detection_type")
        if action.lower() == PUSH_ACTION_MOTION.lower():
            kind = KIND_MOTION
            state: str | None = resolve_motion_subtype(subtype, detection_type)
        elif action.lower() == PUSH_ACTION_DING.lower():
            kind = KIND_DING
            state = "ringing"
        else:
            kind = action
            state = subtype

        created_at = ding["created_at"]
        create_seconds = parse_datetime(created_at).timestamp()
        image_uuid = ding.get("image_uuid") or None
        return RingEvent(
            id=str(ding["id"]),
            kind=kind,
            doorbot_id=ding["doorbot_id"],
            device_name=ding["device_name"],
            device_kind=ding["device_kind"],
            now=create_seconds,
            expires_in=DEFAULT_LISTEN_EVENT_EXPIRES_IN,
            state=state,
            detection_type=detection_type,
            description=(gcm_data.get("aps") or {}).get("alert"),
            riid=ding.get("riid"),
            image_uuid=image_uuid,
            # A legacy push does not say when its image was taken
            image_taken_at=create_seconds if image_uuid else None,
        )

    def _get_intercom_unlock_event(self, gcm_data: dict[str, Any]) -> RingEvent | None:
        device_api_id = gcm_data["alarm_meta"]["device_zid"]
        if (device := self._ring.get_device_by_api_id(device_api_id)) is None:
            _logger.debug("Event received for unknown device id: %s", device_api_id)
            return None

        if device_api_id not in self._intercom_unlock_counter:
            self._intercom_unlock_counter[device_api_id] = 0
        self._intercom_unlock_counter[device_api_id] += 1
        return RingEvent(
            id=str(self._intercom_unlock_counter[device_api_id]),
            kind=KIND_INTERCOM_UNLOCK,
            doorbot_id=device_api_id,
            device_name=device.name,
            device_kind=device.kind,
            now=time.time(),
            expires_in=DEFAULT_LISTEN_EVENT_EXPIRES_IN,
            state="unlock",
        )

    def _check_is_update(self, ring_event: RingEvent) -> None:
        """Mark repeated detections as updates, including delayed descriptions."""
        now = time.time()
        seen_events = {
            (key, riid)
            for key, riid in self._seen_events
            if (now - key.now) < DEFAULT_LISTEN_EVENT_EXPIRES_IN
        }
        # As text, because an odd riid must not lose the push
        detection = (ring_event.get_key(), str(ring_event.riid))
        if detection in seen_events:
            ring_event.is_update = True
        else:
            seen_events.add(detection)
        self._seen_events = seen_events

    def _on_notification(
        self,
        notification: dict[str, dict[str, str]],
        persistent_id: str,  # noqa: ARG002
        obj: Any | None = None,  # noqa: ARG002
    ) -> None:
        try:
            msg_data = notification["data"]
            if "gcmData" in msg_data:
                gcm_data = json.loads(notification["data"]["gcmData"])
                ring_event = self._get_legacy_ring_event(gcm_data)
            else:
                ring_event = self._get_ring_event(msg_data)
        except (KeyError, IndexError, ValueError, TypeError, AttributeError):
            _logger.warning("Unable to parse Ring push notification")
            return

        if ring_event:
            self._check_is_update(ring_event)
            _logger.debug("Event received %s", ring_event)
            for callback in self._callbacks.values():
                callback(ring_event)
        else:
            _logger.debug("Unknown event received %s", msg_data)

    def _get_ring_event(self, msg_data: dict) -> RingEvent | None:
        if (android_config_str := msg_data.get("android_config")) is None or (
            data_str := msg_data.get("data")
        ) is None:
            _logger.debug(
                "Unexpected alert type in fcm message data.  Full message is:\n%s",
                json.dumps(msg_data),
            )
            return None

        android_config = json.loads(android_config_str)
        _logger.debug("Event data: %s android_config: %s", data_str, android_config_str)
        data = json.loads(data_str)
        event_category = android_config["category"]
        event_kind = PUSH_NOTIFICATION_KINDS.get(event_category, "Unknown")
        device = data["device"]
        event = data["event"]
        ding = event["ding"]
        event_id = ding.get("id")
        if event_id is None:
            event_id = event.get("riid")
        if event_id is None:
            event_id = (event.get("eventito") or {}).get("timestamp")
        if event_id is None:
            _logger.debug(
                "Unexpected Ring event without an id. Full message is:\n%s",
                json.dumps(msg_data),
            )
            return None
        created_at = ding["created_at"]
        create_seconds = parse_datetime(created_at).timestamp()
        state = ding.get("subtype")
        detection_type = ding.get("detection_type")
        if event_kind == KIND_MOTION:
            state = resolve_motion_subtype(state, detection_type)
        return RingEvent(
            str(event_id),
            device["id"],
            device_name=device.get("name"),
            device_kind=device.get("kind"),
            kind=event_kind,
            now=create_seconds,
            expires_in=DEFAULT_LISTEN_EVENT_EXPIRES_IN,
            state=state,
            detection_type=detection_type,
            description_provider=event.get("description_provider"),
            description=android_config.get("body"),
            riid=event.get("riid"),
            **self._get_image_fields(msg_data),
        )

    @staticmethod
    def _get_image_fields(msg_data: dict) -> dict[str, Any]:
        """Return the image_uuid/image_taken_at of a push's ``img`` payload."""
        try:
            img = json.loads(msg_data.get("img") or "{}")
        except (TypeError, ValueError):
            return {}
        if not isinstance(img, dict) or not (uuid := img.get("snapshot_uuid")):
            return {}
        return {
            "image_uuid": str(uuid),
            "image_taken_at": _epoch_seconds(img.get("timestamp")),
        }

    def _date_untimed_alert(self, device_id: int, state: str) -> float:
        """Return the time of a device notice that does not carry one.

        The two copies of a notice must get the same time, or the second one is
        not recognized as an update.
        """
        now = time.time()
        latest = max(
            (
                event.now
                for event in self._ring.push_dings_data
                if (event.doorbot_id, event.kind, event.state)
                == (device_id, KIND_DEVICE_ALERT, state)
            ),
            default=None,
        )
        if latest is not None and abs(now - latest) <= DEVICE_ALERT_COPY_SECONDS:
            return latest
        return now

    def _get_device_alert_event(self, gcm_data: dict) -> RingEvent | None:
        """Return a device_alert event for Ring's power/battery notices."""
        action = gcm_data.get("action")
        data = gcm_data.get("data")
        if (
            not isinstance(action, str)
            or not action.startswith("com.ring.push.")
            or not isinstance(data, dict)
            or not isinstance(device_id := data.get("doorbot_id"), int)
        ):
            return None
        if (state := DEVICE_ALERT_STATES.get(action)) is None:
            state = action.removeprefix("com.ring.push.").lower()
            _logger.debug("Unmapped device alert %s: %s", action, json.dumps(gcm_data))
        now = _epoch_seconds(data.get("timestamp_epoch_ms"))
        if now is None:
            now = self._date_untimed_alert(device_id, state)
        aps = gcm_data.get("aps") or {}
        level = data.get("battery_level")
        device = self._ring.get_device_by_api_id(device_id)
        return RingEvent(
            id=f"{state}-{int(now)}",
            doorbot_id=device_id,
            device_name=data.get("device_name") or (device.name if device else ""),
            device_kind=data.get("device_kind") or (device.kind if device else ""),
            now=now,
            expires_in=DEFAULT_LISTEN_EVENT_EXPIRES_IN,
            kind=KIND_DEVICE_ALERT,
            state=state,
            description=aps.get("alert") or aps.get("title"),
            battery_level=level if isinstance(level, int) else None,
        )

    def _get_legacy_ring_event(self, gcm_data: dict) -> RingEvent | None:
        re: RingEvent | None = None
        if "ding" in gcm_data:
            re = self._get_ding_event(gcm_data)
        elif (
            PUSH_NOTIFICATION_KINDS.get(gcm_data.get("action", ""))
            == KIND_INTERCOM_UNLOCK
        ):
            re = self._get_intercom_unlock_event(gcm_data)
        else:
            re = self._get_device_alert_event(gcm_data)
            if re is None and "community_alert" not in gcm_data:
                _logger.debug(
                    "Unexpected alert type in gcmData.  Full message is:\n%s",
                    json.dumps(gcm_data),
                )
        return re
