"""The tests for the Ring platform."""

import asyncio
import datetime
import json
import logging
import re
import time
from collections.abc import AsyncGenerator, Callable
from dataclasses import replace

import aiohttp
import pytest
from firebase_messaging import FcmPushClientRunState
from firebase_messaging.proto.mcs_pb2 import DataMessageStanza, LoginResponse
from freezegun import freeze_time
from freezegun.api import FrozenDateTimeFactory
from ring_doorbell import Ring, RingEvent
from ring_doorbell.exceptions import AuthenticationError, RingError
from ring_doorbell.listen import RingEventListener, RingEventListenerConfig
from ring_doorbell.listen.eventlistener import _Schedule
from ring_doorbell.listen.fcmclient import RingFcmPushClient

from tests.conftest import load_alert_v1, load_alert_v2, load_fixture


async def _until(condition: Callable[[], object], deadline: float = 10) -> None:
    """Wait for ``condition`` to become true, failing after ``deadline`` seconds."""
    async with asyncio.timeout(deadline):
        while not condition():  # noqa: ASYNC110
            await asyncio.sleep(0.005)


def _fast(listener: RingEventListener) -> RingEventListener:
    """Shrink the supervisor's timings so tests run quickly."""
    listener.RETRY_MIN_DELAY = 0.01
    listener.RETRY_MAX_DELAY = 0.05
    listener.WATCHDOG_INTERVAL = 0.01
    listener.RECEIVER_DOWN_GRACE = 0.02
    listener.CONNECTING_POLL_INTERVAL = 0.01
    listener.CONNECTION_STABLE_AFTER = 0
    listener.RECONNECT_MIN_DELAY = 0.01
    listener.RECONNECT_MAX_DELAY = 0.05
    listener.CONNECTION_LOST_AFTER = 0.2
    return listener


def _check_state_for_real(client: RingFcmPushClient) -> None:
    """Log ``client`` in, then answer is_started() from its state, not the mock."""
    client.run_state = FcmPushClientRunState.STARTED
    client.is_started = lambda: client.run_state == FcmPushClientRunState.STARTED


async def _connect(
    listener: RingEventListener,
) -> tuple[RingFcmPushClient, list[bool]]:
    """Start ``listener``, returning its client and what callbacks are told."""
    states: list[bool] = []
    listener.add_connection_callback(states.append)
    assert await listener.start() is True
    client = listener._receiver
    _check_state_for_real(client)
    assert states == [True]
    return client, states


@pytest.fixture(autouse=True)
async def _stop_listeners(monkeypatch) -> AsyncGenerator[None, None]:
    """Stop every listener a test leaves running, even when it fails."""
    created: list[RingEventListener] = []
    original_init = RingEventListener.__init__

    def _init(self, *args, **kwargs):  # noqa: ANN002, ANN003, ANN202
        original_init(self, *args, **kwargs)
        created.append(self)

    monkeypatch.setattr(RingEventListener, "__init__", _init)
    yield
    for listener in created:
        if listener.started:
            await listener.stop()


async def test_listen(auth, mocker):
    import firebase_messaging

    ring = Ring(auth)
    listener = RingEventListener(ring)

    await listener.start()
    assert firebase_messaging.FcmPushClient.checkin_or_register.call_count == 1
    assert firebase_messaging.FcmPushClient.start.call_count == 1
    assert listener.subscribed is True
    assert listener.started is True

    with pytest.raises(RingError, match="ID 10 is not a valid callback id"):
        listener.remove_notification_callback(10)

    with pytest.raises(
        RingError,
        match="Cannot remove the default callback for ring-doorbell with value 1",
    ):
        listener.remove_notification_callback(1)

    cbid = listener.add_notification_callback(lambda: 2)
    del listener._callbacks[1]
    listener.remove_notification_callback(cbid)


async def test_active_dings(auth, mocker):
    import firebase_messaging

    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    assert firebase_messaging.FcmPushClient.checkin_or_register.call_count == 1
    assert firebase_messaging.FcmPushClient.start.call_count == 1
    assert listener.subscribed is True
    assert listener.started is True
    num_active = len(ring.active_alerts())
    assert num_active == 0
    alertstoadd = 2
    for i in range(alertstoadd):
        msg = load_alert_v1("doorbot_ding", 123456781, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))
        msg = load_alert_v2("camera_motion", 123456782, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))
        msg = load_alert_v1("intercom_unlock", 185036587, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))

    dings = ring.active_alerts()
    assert len(dings) == num_active + alertstoadd * 3
    # Test with the same id which should overwrite
    # previous and keep the overall count the same
    for i in range(alertstoadd):
        msg = load_alert_v1("doorbot_ding", 123456781, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))
        msg = load_alert_v2("camera_motion", 123456782, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))

    dings = ring.active_alerts()
    assert len(dings) == num_active + alertstoadd * 3
    await listener.stop()


async def test_legacy_unlock_from_device(ring, mocker):
    listener = RingEventListener(ring)
    callback = mocker.Mock()
    listener.add_notification_callback(callback)
    msg = load_alert_v1("intercom_unlock", 185036587)
    data = json.loads(msg["data"]["gcmData"])
    data["action"] = "com.ring.push.INTERCOM_UNLOCK_FROM_DEVICE"
    msg["data"]["gcmData"] = json.dumps(data)

    listener._on_notification(msg, "1")

    assert callback.call_args.args[0].kind == "intercom_unlock"


async def test_modern_event_uses_eventito_timestamp_when_ding_id_missing(auth, mocker):
    """Test a modern event without a ding ID uses its eventito timestamp."""
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    callback = mocker.Mock()
    listener.add_notification_callback(callback)
    msg = load_alert_v2("camera_motion", 123456782)
    data = json.loads(msg["data"]["data"])
    data["event"]["ding"].pop("id")
    data["event"].pop("riid")
    data["event"]["eventito"] = {"timestamp": 1772800029955, "type": "human"}
    msg["data"]["data"] = json.dumps(data)

    listener._on_notification(msg, "1234567")

    event = callback.call_args.args[0]
    assert event.id == "1772800029955"
    assert event.doorbot_id == 123456782
    assert event.kind == "motion"

    listener._on_notification(msg, "1234568")

    assert callback.call_count == 2
    assert callback.call_args.args[0].is_update is True
    await listener.stop()


async def test_modern_event_without_identifier_is_ignored(auth, mocker):
    """Test a modern event without any stable identifier is ignored."""
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    callback = mocker.Mock()
    listener.add_notification_callback(callback)
    msg = load_alert_v2("camera_motion", 123456782)
    data = json.loads(msg["data"]["data"])
    data["event"]["ding"].pop("id")
    data["event"].pop("riid")
    data["event"]["eventito"].pop("timestamp")
    msg["data"]["data"] = json.dumps(data)

    listener._on_notification(msg, "1234567")

    callback.assert_not_called()
    await listener.stop()


async def test_ding_expirey(auth, mocker, freezer: FrozenDateTimeFactory):
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()

    assert listener.subscribed is True
    assert listener.started is True

    assert len(ring.push_dings_data) == 0
    assert len(ring.active_alerts()) == 0

    alertstoadd = 2
    for i in range(alertstoadd):
        msg = load_alert_v1("doorbot_ding", 123456781, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))
        msg = load_alert_v2("camera_motion", 123456782, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))
        msg = load_alert_v1("intercom_unlock", 185036587, ding_id_inc=i)
        listener._on_notification(msg, "1234567" + str(i))

    assert len(ring.push_dings_data) == 6
    assert len(ring.active_alerts()) == 6

    freezer.tick(datetime.timedelta(minutes=5))

    msg = load_alert_v1("doorbot_ding", 123456781, ding_id_inc=alertstoadd + 1)
    listener._on_notification(msg, "123456781" + str(alertstoadd + 1))

    assert len(ring.push_dings_data) == 1
    assert len(ring.active_alerts()) == 1


async def test_legacy_ding_kind(auth):
    """A legacy HANDLE_NEW_DING push is reported as a ding that is ringing."""
    ring = Ring(auth)
    listener = RingEventListener(ring)
    events = []
    listener.add_notification_callback(events.append)

    msg = load_alert_v1("doorbot_ding", 123456781)
    listener._on_notification(msg, "12345678")

    assert len(events) == 1
    assert events[0].kind == "ding"
    assert events[0].state == "ringing"


async def test_push_during_login_reaches_active_alerts(ring, mocker):
    listener = RingEventListener(ring)
    msg = load_alert_v1("doorbot_ding", 123456781)
    mocker.patch(
        "firebase_messaging.FcmPushClient.start",
        side_effect=lambda: listener._on_notification(msg, "early"),
    )
    await listener.start()
    try:
        assert any(event.kind == "ding" for event in ring.push_dings_data)
    finally:
        await listener.stop()


async def test_invalid_push_does_not_interrupt_next_message(ring, mocker, caplog):
    listener = RingEventListener(ring)
    callback = mocker.Mock()
    listener.add_notification_callback(callback)
    listener._on_notification({"data": {"gcmData": "private invalid JSON"}}, "bad")
    assert "private invalid JSON" not in caplog.text
    listener._on_notification(load_alert_v1("doorbot_ding", 123456781), "good")
    callback.assert_called_once()


async def test_callback_ids_survive_explicit_restart(ring):
    listener = RingEventListener(ring)
    old_id = listener.add_notification_callback(lambda _: None)
    await listener.start()
    await listener.stop()
    new_id = listener.add_notification_callback(lambda _: None)
    assert new_id != old_id
    with pytest.raises(RingError, match="not a valid callback id"):
        listener.remove_notification_callback(old_id)


async def test_callback_added_before_start_is_removable(auth):
    ring = Ring(auth)
    listener = RingEventListener(ring)
    callback_id = listener.add_notification_callback(lambda _: None)

    await listener.start()

    listener.remove_notification_callback(callback_id)
    with pytest.raises(
        RingError,
        match="Cannot remove the default callback for ring-doorbell with value 2",
    ):
        listener.remove_notification_callback(2)
    await listener.stop()


async def test_concurrent_starts_share_one_receiver(auth):
    import firebase_messaging

    ring = Ring(auth)
    listener = RingEventListener(ring)

    assert await asyncio.gather(listener.start(), listener.start()) == [True, True]
    firebase_messaging.FcmPushClient.checkin_or_register.assert_awaited_once()
    firebase_messaging.FcmPushClient.start.assert_awaited_once()
    await listener.stop()


async def test_connected_tracks_receiver_health(auth):
    import firebase_messaging

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    listener.RECEIVER_DOWN_GRACE = 60
    await listener.start()
    assert listener.started is True

    listener._receiver.run_state = FcmPushClientRunState.STARTED
    firebase_messaging.FcmPushClient.is_started.return_value = False

    await _until(lambda: not listener.connected)
    assert listener.started is True
    await listener.stop()
    firebase_messaging.FcmPushClient.stop.assert_awaited_once()


async def test_start_returns_once_the_client_is_launched(auth):
    import firebase_messaging

    logged_in = firebase_messaging.FcmPushClient.is_started
    logged_in.return_value = False
    listener = _fast(RingEventListener(Ring(auth)))
    listener.RECEIVER_DOWN_GRACE = 60
    states: list[bool] = []
    listener.add_connection_callback(states.append)

    assert await listener.start(timeout=1) is True
    assert listener.connected is False
    assert states == []

    logged_in.return_value = True
    await _until(lambda: states)
    assert listener.connected is True
    assert states == [True]


async def test_client_that_never_logs_in_is_replaced(auth):
    import firebase_messaging

    logged_in = firebase_messaging.FcmPushClient.is_started
    logged_in.return_value = False
    listener = _fast(RingEventListener(Ring(auth)))

    assert await listener.start() is True
    first = listener._receiver
    await _until(lambda: listener._receiver not in (first, None))
    assert listener.connected is False

    logged_in.return_value = True
    await _until(lambda: listener.connected)


async def test_registration_retries_and_delivers_doorbell_event(ring, mocker):
    import firebase_messaging

    creds = {"saved": True}
    listener = _fast(RingEventListener(ring, creds))
    checkin = firebase_messaging.FcmPushClient.checkin_or_register
    checkin.side_effect = [RuntimeError("registration failed")] * 2 + ["new-token"]

    assert await listener.start() is False
    assert listener.started
    assert not listener.connected
    assert not listener.subscribed
    callback = mocker.Mock()
    listener.add_notification_callback(callback)

    await _until(lambda: listener.connected)
    assert listener.subscribed
    assert listener._receiver.credentials is creds
    listener._receiver.callback(load_alert_v1("doorbot_ding", 123456781), "ding")
    callback.assert_called_once()
    assert callback.call_args.args[0].kind == "ding"
    assert checkin.await_count == 3


async def test_stop_during_registration_backoff(auth):
    import firebase_messaging

    checkin = firebase_messaging.FcmPushClient.checkin_or_register
    checkin.side_effect = RuntimeError("registration failed")
    listener = RingEventListener(Ring(auth))
    assert await listener.start() is False
    task = listener._supervisor_task

    await listener.stop()

    assert task.cancelled()
    assert not listener.started
    checkin.assert_awaited_once()


async def test_checkin_error_is_logged_and_nothing_is_stopped(auth, caplog):
    import firebase_messaging

    firebase_messaging.FcmPushClient.checkin_or_register.side_effect = ValueError(
        "registration failed"
    )
    listener = RingEventListener(Ring(auth))

    assert await listener.start() is False
    assert "registration failed" in caplog.text
    assert listener._receiver is None
    await listener.stop()
    firebase_messaging.FcmPushClient.stop.assert_not_awaited()


async def test_terminated_receiver_restarts_with_existing_callbacks(ring, mocker):
    listener = _fast(RingEventListener(ring))
    listener.RECEIVER_DOWN_GRACE = 60
    assert await listener.start() is True
    seen = []
    listener.add_notification_callback(lambda _: seen.extend(ring.active_alerts()))
    old = listener._receiver
    task = listener._supervisor_task
    checks = mocker.spy(listener, "_receiver_problem")

    old.run_state = FcmPushClientRunState.RESETTING
    mocker.patch.object(old, "is_started", return_value=False)
    await _until(lambda: checks.call_count >= 3)
    assert listener._receiver is old

    old._terminate()
    assert old.run_state == FcmPushClientRunState.STOPPING
    await _until(lambda: listener._receiver not in (old, None))
    assert listener._supervisor_task is task
    listener._on_notification(load_alert_v1("doorbot_ding", 123456781), "new")
    assert any(event.kind == "ding" for event in seen)


async def test_refused_refresh_subscription_is_retried(auth, putpatch_status_fixture):
    listener = _fast(RingEventListener(Ring(auth)))
    listener.SESSION_REFRESH_INTERVAL = 0.2
    listener.RETRY_MAX_DELAY = 0.01
    accepted: list[bool] = []
    refresh = listener._refresh_session

    async def _record_refresh() -> None:
        try:
            await refresh()
        except RingError:
            accepted.append(False)
            raise
        accepted.append(True)

    listener._refresh_session = _record_refresh
    assert await listener.start() is True

    url = "https://api.ring.com/clients_api/device"
    putpatch_status_fixture.overrides[url] = 500
    await _until(lambda: accepted.count(False) >= 2)

    # Accepted again: the retries end and the next refresh waits its full turn
    listener.SESSION_REFRESH_INTERVAL = 60
    del putpatch_status_fixture.overrides[url]
    await _until(lambda: True in accepted)
    done = len(accepted)
    await asyncio.sleep(0.1)
    assert len(accepted) == done
    assert listener.subscribed is True


def _slow_checkin(mocker) -> tuple[asyncio.Event, asyncio.Event]:
    """Hold registration until released; return the (reached, release) events."""
    reached, release = asyncio.Event(), asyncio.Event()

    async def _checkin() -> str:
        reached.set()
        await release.wait()
        return "foobar"

    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", side_effect=_checkin
    )
    return reached, release


async def test_second_start_during_slow_attempt_has_its_own_timeout(auth, mocker):
    reached, release = _slow_checkin(mocker)
    listener = RingEventListener(Ring(auth))
    first = asyncio.create_task(listener.start(timeout=5))
    await reached.wait()

    async with asyncio.timeout(2):
        assert await listener.start(timeout=0.05) is False
    assert not first.done()

    release.set()
    assert await first is True
    assert await listener.start(timeout=0) is True


async def test_stop_during_slow_attempt_gives_false_to_every_start(auth, mocker):
    reached, _ = _slow_checkin(mocker)
    listener = RingEventListener(Ring(auth))
    first = asyncio.create_task(listener.start())
    await reached.wait()
    second = asyncio.create_task(listener.start())
    await asyncio.sleep(0)

    async with asyncio.timeout(2):
        await listener.stop()
        assert await asyncio.gather(first, second) == [False, False]
    assert listener.started is False


async def test_stop_clears_the_subscription_and_token(auth):
    listener = RingEventListener(Ring(auth))
    assert await listener.start() is True
    assert listener.subscribed is True
    assert listener.fcm_token == "foobar"

    await listener.stop()

    assert listener.subscribed is False
    assert listener.fcm_token is None
    assert listener._default_callback_id is None


async def test_ring_callback_runs_first_after_every_start(ring):
    listener = RingEventListener(ring)
    seen: list[bool] = []

    for _ in range(2):
        listener.add_notification_callback(
            lambda event: seen.append(event in ring.push_dings_data)
        )
        await listener.start()
        listener._on_notification(load_alert_v1("doorbot_ding", 123456781), "1")
        await listener.stop()

    assert seen == [True, True]


async def test_cancelled_stop_still_cleans_up(auth):
    import firebase_messaging

    listener = RingEventListener(Ring(auth))
    assert await listener.start() is True
    listener._receiver.run_state = FcmPushClientRunState.STARTED

    stop_task = asyncio.create_task(listener.stop())
    await asyncio.sleep(0)  # stop() is now waiting for the supervisor
    stop_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stop_task

    firebase_messaging.FcmPushClient.stop.assert_awaited_once()
    assert listener._receiver is None
    assert listener._callbacks == {}
    assert listener.subscribed is False
    assert listener.fcm_token is None


@pytest.mark.nolistenmock
async def test_listen_subscribe_fail(auth, mocker, caplog, putpatch_status_fixture):
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value="foobar"
    )
    connectmock = mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)

    putpatch_status_fixture.overrides["https://api.ring.com/clients_api/device"] = 401

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    assert await listener.start() is False
    assert listener.started is True
    assert listener.subscribed is False
    assert listener.connected is False
    assert connectmock.call_count == 0
    assert (
        "Unable to subscribe to ring push notifications, response was 401 "
        in caplog.text
    )

    # Keeps retrying in the background and recovers once ring accepts it
    del putpatch_status_fixture.overrides["https://api.ring.com/clients_api/device"]
    await _until(lambda: listener.connected)
    assert listener.subscribed is True
    assert listener.connected is True
    assert connectmock.call_count == 1
    await listener.stop()


@pytest.mark.nolistenmock
async def test_listen_gcm_fail(auth, mocker):
    # Check in gets and error so register is called, the subscribe gets an error
    credentials = json.loads(load_fixture("ring_listen_credentials.json"))
    checkinmock = mocker.patch(
        "firebase_messaging.fcmregister.FcmRegister.gcm_check_in", return_value=None
    )
    registermock = mocker.patch(
        "firebase_messaging.fcmregister.FcmRegister.register", return_value=credentials
    )
    connectmock = mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)

    ring = Ring(auth)
    listener = RingEventListener(ring, credentials)
    assert await listener.start() is True
    # Check in gets and error so register is called
    assert checkinmock.call_count == 1
    assert registermock.call_count == 1
    assert listener.subscribed is True
    assert listener.started is True
    assert connectmock.call_count == 1
    await listener.stop()


@pytest.mark.nolistenmock
async def test_listen_fcm_fail(auth, mocker, caplog):
    checkinmock = mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value=None
    )
    connectmock = mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    assert await listener.start() is False
    assert listener.subscribed is False
    assert listener.connected is False
    assert connectmock.call_count == 0
    assert "Ring listener unable to check in to fcm" in caplog.text

    await _until(lambda: checkinmock.call_count >= 2)
    assert checkinmock.call_count >= 2  # still retrying
    await listener.stop()
    assert listener.started is False


@pytest.mark.nolistenmock
@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("Unable to establish subscription with Google Cloud Messaging."),
        aiohttp.ClientConnectionError("down"),
        TimeoutError(),
        RingError("boom"),
        KeyError("token"),
    ],
)
async def test_listen_register_errors_retried(auth, mocker, caplog, error):
    """Any registration error is retried until it succeeds."""
    checkinmock = mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        side_effect=[error, error, "foobar"],
    )
    mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    assert await listener.start() is False
    await _until(lambda: listener.connected)
    assert checkinmock.call_count == 3
    assert listener.connected is True
    assert listener.fcm_token == "foobar"
    assert "retrying in" in caplog.text
    await listener.stop()


@pytest.mark.nolistenmock
async def test_listen_auth_error_backs_off(auth, mocker):
    """A revoked login is retried at the maximum delay, not hammered."""
    checkinmock = mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value="foobar"
    )
    mocker.patch("firebase_messaging.FcmPushClient.start")
    ring = Ring(auth)
    mocker.patch.object(
        ring, "async_create_session", side_effect=AuthenticationError("revoked")
    )
    listener = _fast(RingEventListener(ring))
    listener.RETRY_MAX_DELAY = 60
    assert await listener.start() is False
    await asyncio.sleep(0.1)
    assert checkinmock.call_count == 1
    await listener.stop()


@pytest.mark.nolistenmock
async def test_stop_during_start(auth, mocker):
    """stop() while start() is still registering cleans up and does not raise."""
    registering = asyncio.Event()

    async def _slow_checkin(*_: object) -> None:
        registering.set()
        await asyncio.sleep(10)

    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        side_effect=_slow_checkin,
    )
    connectmock = mocker.patch("firebase_messaging.FcmPushClient.start")

    ring = Ring(auth)
    listener = RingEventListener(ring)
    start_task = asyncio.create_task(listener.start())
    await registering.wait()

    await listener.stop()  # FcmPushClient.stop is not mocked: must not crash
    assert await start_task is False
    assert listener.started is False
    assert listener._supervisor_task is None
    assert connectmock.call_count == 0


async def test_start_twice(auth):
    """A second start() does not orphan the first supervisor."""
    ring = Ring(auth)
    listener = RingEventListener(ring)
    assert await listener.start() is True
    task = listener._supervisor_task
    assert await listener.start() is True
    assert listener._supervisor_task is task
    await listener.stop()
    assert task.done()


async def test_session_refresh_repeats(auth, mocker):
    """The session and push subscription are refreshed repeatedly, not once."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    listener.SESSION_REFRESH_INTERVAL = 0.01
    create_session = mocker.spy(ring, "async_create_session")
    subscribe = mocker.spy(listener, "add_subscription_to_ring")

    assert await listener.start() is True
    await _until(lambda: create_session.call_count >= 3 and subscribe.call_count >= 3)

    # Initial session/subscription plus several refreshes
    assert create_session.call_count >= 3
    assert subscribe.call_count >= 3
    assert not listener._supervisor_task.done()
    await listener.stop()


async def test_session_refresh_survives_errors(auth, mocker, caplog):
    """A failed refresh is retried instead of ending the supervisor."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    listener.SESSION_REFRESH_INTERVAL = 0.01
    assert await listener.start() is True

    create_session = mocker.patch.object(
        ring, "async_create_session", side_effect=RingError("boom")
    )
    await _until(lambda: create_session.call_count >= 2)
    assert not listener._supervisor_task.done()
    assert "Ring push listener error, retrying in" in caplog.text
    assert "Traceback" not in caplog.text  # expected errors are not dumped

    create_session.side_effect = None
    calls = create_session.call_count
    await _until(lambda: create_session.call_count > calls)
    assert listener.connected is True
    await listener.stop()


async def test_watchdog_reconnects_dead_receiver(auth, mocker):
    """A push client that firebase-messaging gave up on is replaced."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    subscribe = mocker.spy(listener, "add_subscription_to_ring")
    assert await listener.start() is True
    dead = listener._receiver

    # What FcmPushClient._terminate() leaves behind after failed reconnects
    dead.run_state = FcmPushClientRunState.STOPPING
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        return_value="newtoken",
    )
    await _until(lambda: listener._receiver not in (dead, None) and listener._up)

    assert listener._receiver is not dead
    subscribe.assert_called_with("newtoken")
    assert listener.connected is True
    await listener.stop()


async def test_watchdog_reconnects_stuck_receiver(auth, mocker, caplog):
    """A push client stuck reconnecting past the grace period is replaced."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    assert await listener.start() is True
    stuck = listener._receiver

    stuck.run_state = FcmPushClientRunState.RESETTING
    mocker.patch.object(stuck, "is_started", return_value=False)
    await _until(lambda: listener._receiver not in (stuck, None))

    assert listener._receiver is not stuck
    assert "Push connection stuck, reconnecting" in caplog.text
    await listener.stop()


async def test_listen_resubscribes_on_token_change(auth, mocker):
    """A new FCM token after restart is sent to ring."""
    ring = Ring(auth)
    listener = RingEventListener(ring)
    subscribe = mocker.spy(listener, "add_subscription_to_ring")

    await listener.start()
    await listener.stop()
    subscribe.assert_called_with("foobar")

    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        return_value="newtoken",
    )
    await listener.start()
    subscribe.assert_called_with("newtoken")
    await listener.stop()


async def test_start_during_stop_keeps_default_callback(auth):
    """start() issued while stop() is running must not lose the ring callback.

    Home Assistant does this when its last entity is removed and a new one
    added straight away.
    """
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    assert await listener.start() is True

    stop_task = asyncio.create_task(listener.stop())
    start_task = asyncio.create_task(listener.start())
    await asyncio.gather(stop_task, start_task)

    assert listener.started is True
    assert ring._add_event_to_dings_data in listener._callbacks.values()
    assert not listener._supervisor_task.done()


async def test_brief_drop_is_not_reported(auth):
    """A connection that drops and returns in time counts as connected throughout."""
    listener = RingEventListener(Ring(auth))  # watchdog checks a minute apart
    listener.CONNECTION_LOST_AFTER = 0.1
    client, states = await _connect(listener)

    client.run_state = FcmPushClientRunState.RESETTING
    assert listener.connected is True
    client.run_state = FcmPushClientRunState.STARTING_LOGIN
    assert listener.connected is True
    client.run_state = FcmPushClientRunState.STARTED
    assert listener.connected is True

    await asyncio.sleep(0.3)
    assert states == [True]
    assert listener.connected is True
    assert listener._receiver is client


async def test_lasting_drop_is_reported(auth):
    """A drop that lasts is reported once, and the return at once."""
    listener = RingEventListener(Ring(auth))
    listener.CONNECTION_LOST_AFTER = 0.1
    client, states = await _connect(listener)
    seen_by_callback: list[bool] = []
    listener.add_connection_callback(
        lambda _: seen_by_callback.append(listener.connected)
    )

    client.run_state = FcmPushClientRunState.RESETTING
    assert listener.connected is True
    assert states == [True]
    await _until(lambda: states == [True, False])
    assert listener.connected is False

    # More changes while down say nothing new
    client.run_state = FcmPushClientRunState.STARTING_LOGIN
    await asyncio.sleep(0.3)
    assert states == [True, False]

    client.run_state = FcmPushClientRunState.STARTED
    assert states == [True, False, True]
    assert seen_by_callback == [False, True]

    # The next drop is given its own full period
    client.run_state = FcmPushClientRunState.RESETTING
    assert listener.connected is True
    await _until(lambda: states == [True, False, True, False])

    await listener.stop()
    assert states == [True, False, True, False]


async def test_short_drops_do_not_add_up(auth):
    """Each drop gets a full period of its own."""
    listener = RingEventListener(Ring(auth))
    listener.CONNECTION_LOST_AFTER = 0.5
    client, states = await _connect(listener)

    for _ in range(2):
        client.run_state = FcmPushClientRunState.RESETTING
        await asyncio.sleep(0.3)
        client.run_state = FcmPushClientRunState.STARTED

    await asyncio.sleep(0.6)
    assert states == [True]
    assert listener.connected is True


async def test_stop_during_a_drop_reports_it(auth):
    """stop() does not leave callbacks believing in a connection."""
    listener = RingEventListener(Ring(auth))
    listener.CONNECTION_LOST_AFTER = 0.1
    client, states = await _connect(listener)
    client.run_state = FcmPushClientRunState.RESETTING
    assert listener.connected is True
    assert states == [True]

    await listener.stop()
    assert states == [True, False]
    assert listener._drop_report is None  # no timer outlives the listener
    assert listener.connected is False
    await asyncio.sleep(0.3)
    assert states == [True, False]

    # Nothing is left over to disturb the next run
    assert await listener.start() is True
    await asyncio.sleep(0.3)
    assert states == [True, False, True]


async def test_drop_is_reported_while_connecting_hangs(auth):
    """The report does not wait for the supervisor."""
    import firebase_messaging

    listener = _fast(RingEventListener(Ring(auth)))
    client, states = await _connect(listener)
    connecting = asyncio.Event()

    async def _hang(*_: object) -> None:
        connecting.set()
        await asyncio.Event().wait()

    firebase_messaging.FcmPushClient.checkin_or_register.side_effect = _hang
    client._terminate()
    assert listener.connected is True
    await connecting.wait()

    await _until(lambda: states == [True, False])
    assert listener.connected is False


async def test_drop_is_checked_often(auth, mocker):
    """A drop not yet reported is watched as closely as a reported one."""
    listener = _fast(RingEventListener(Ring(auth)))
    listener.WATCHDOG_INTERVAL = 60
    listener.RECEIVER_DOWN_GRACE = 60
    listener.CONNECTION_LOST_AFTER = 60
    client, _ = await _connect(listener)
    await _until(lambda: listener._connect_ok)
    await asyncio.sleep(0.05)  # now sleeping until the next watchdog check
    checks = mocker.spy(listener, "_receiver_problem")

    client.run_state = FcmPushClientRunState.RESETTING
    listener._on_receiver_terminated()  # wake the supervisor

    await _until(lambda: checks.call_count >= 5, deadline=2)


async def test_unannounced_return_is_not_reported_lost(auth):
    """A connection found up when the time is up is up, and still watched."""
    listener = RingEventListener(Ring(auth))
    listener.CONNECTION_LOST_AFTER = 0.1
    client, states = await _connect(listener)
    client.run_state = FcmPushClientRunState.RESETTING
    client.is_started = lambda: True

    await asyncio.sleep(0.3)
    assert states == [True]
    assert listener.connected is True

    client.is_started = lambda: False
    client.run_state = FcmPushClientRunState.STARTING_LOGIN
    await _until(lambda: states == [True, False])


def _logged_waits(caplog) -> list[str]:
    return re.findall(r"retrying in ([\d.]+) seconds", caplog.text)


async def test_connecting_backs_off(auth, mocker, caplog):
    """The wait doubles with each failed attempt, up to the maximum."""
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        side_effect=RuntimeError("down"),
    )
    listener = _fast(RingEventListener(Ring(auth)))
    assert await listener.start() is False
    await _until(lambda: len(_logged_waits(caplog)) >= 5)
    assert _logged_waits(caplog)[:5] == ["0.01", "0.02", "0.04", "0.05", "0.05"]


async def test_refreshing_backs_off(auth, mocker, caplog):
    """The wait doubles with each failed refresh, up to the maximum."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    listener.SESSION_REFRESH_INTERVAL = 0.01
    assert await listener.start() is True
    mocker.patch.object(ring, "async_create_session", side_effect=RingError("boom"))
    await _until(lambda: len(_logged_waits(caplog)) >= 5)
    assert _logged_waits(caplog)[:5] == ["0.01", "0.02", "0.04", "0.05", "0.05"]


async def test_third_failed_takeover_registers_again(auth, listen_credentials):
    """The registration itself may be what keeps a client from logging in."""
    import firebase_messaging

    checkin = firebase_messaging.FcmPushClient.checkin_or_register
    firebase_messaging.FcmPushClient.is_started.return_value = False
    listener = _fast(RingEventListener(Ring(auth), listen_credentials))
    reconnect = listener._reconnect
    checkins: list[int] = []

    async def _reconnect() -> None:
        await reconnect()
        checkins.append(checkin.call_count)

    listener._reconnect = _reconnect
    assert await listener.start() is True
    await _until(lambda: len(checkins) >= 4)
    assert checkins[:4] == [1, 1, 2, 2]


async def test_takeover_without_a_subscription_subscribes(
    auth, mocker, listen_credentials
):
    listener = _fast(RingEventListener(Ring(auth), listen_credentials))
    assert await listener.start() is True
    subscribe = mocker.spy(listener, "add_subscription_to_ring")
    listener.subscribed = False
    listener._receiver.run_state = FcmPushClientRunState.STOPPING
    await _until(lambda: listener._up)
    assert subscribe.call_count == 1


async def test_start_that_was_stopped_ignores_a_later_start(auth, mocker):
    """A start() answers for its own run, not for the one that followed it."""
    listener = RingEventListener(Ring(auth))
    resume = asyncio.Event()
    wait = asyncio.wait

    async def _slow_to_resume(*args: object, **kwargs: object) -> object:
        result = await wait(*args, **kwargs)
        if "timeout" in kwargs:  # start(); stop() waits without one
            await resume.wait()
        return result

    mocker.patch("asyncio.wait", side_effect=_slow_to_resume)
    first = asyncio.create_task(listener.start())
    await _until(lambda: listener.connected)
    await listener.stop()
    mocker.patch("asyncio.wait", side_effect=wait)
    assert await listener.start() is True

    resume.set()
    assert await first is False


@pytest.mark.nolistenmock
@pytest.mark.parametrize("accepts", [False, True], ids=["rejects", "accepts"])
async def test_refusing_server_is_not_hammered(
    auth, mocker, listen_credentials, accepts
):
    """A server that rejects the login, or accepts it and hangs up, gets a rest.

    Drives a real FcmPushClient, which must give up so the listener backs off.
    """
    logins: list[float] = []

    async def _open_connection(*_: object, **__: object) -> tuple:
        logins.append(time.monotonic())
        response = LoginResponse(id="x")
        if not accepts:
            response.error.code = 1
            response.error.message = "no"
        content = response.SerializeToString()
        reader = asyncio.StreamReader()
        reader.feed_data(bytes([41, 3, len(content)]) + content)
        # Long enough for the supervisor to see the connection up
        asyncio.get_running_loop().call_later(0.03, reader.feed_eof)
        writer = mocker.MagicMock()
        writer.drain = writer.wait_closed = mocker.AsyncMock()
        return reader, writer

    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value="foobar"
    )
    mocker.patch(
        "firebase_messaging.FcmPushClient._open_connection",
        side_effect=_open_connection,
    )
    config = RingEventListenerConfig.default_config()
    config.reset_interval = 0.001
    listener = _fast(RingEventListener(Ring(auth), listen_credentials, config=config))
    listener.CONNECTION_STABLE_AFTER = 60
    listener.RECEIVER_DOWN_GRACE = 60
    listener.RECONNECT_MIN_DELAY = 0.05
    listener.RECONNECT_MAX_DELAY = 0.2
    states: list[bool] = []
    listener.add_connection_callback(states.append)

    assert await listener.start() is True
    await _until(lambda: listener._stuck_count >= 3)
    await listener.stop()

    assert (True in states) is accepts
    # Three per client: the first one and the three that replaced it
    assert len(logins) <= 12
    # The listener's own waits: 0.05, 0.1 and 0.2 seconds
    assert logins[-1] - logins[0] >= 0.15


def _schedule() -> _Schedule:
    return _Schedule(
        connect_delay=RingEventListener.RETRY_MIN_DELAY,
        refresh_delay=RingEventListener.RETRY_MIN_DELAY,
        next_refresh=time.monotonic() + 3600,
    )


async def test_silent_client_gets_its_grace_after_every_takeover(auth):
    """A client that never logs in is replaced once per grace period."""
    listener = RingEventListener(Ring(auth))
    assert await listener.start() is True
    sched = _schedule()
    sched.down_since = time.monotonic() - listener.RECEIVER_DOWN_GRACE
    client = listener._receiver
    await listener._when_unhealthy(sched, "down")
    assert listener._receiver is not client

    client = listener._receiver
    await listener._when_unhealthy(sched, "down")
    assert listener._receiver is client


async def test_healthy_check_starts_over(auth):
    """An earlier outage neither shortens the grace nor lengthens the delays."""
    listener = RingEventListener(Ring(auth))
    assert await listener.start() is True
    sched = _schedule()
    client = listener._receiver
    sched.down_since = sched.dead_since = time.monotonic() - 3600
    listener._stuck_count = 3

    await listener._when_healthy(sched)
    assert listener._stuck_count == 3  # it has only just connected
    listener._connected_since -= listener.CONNECTION_STABLE_AFTER
    await listener._when_healthy(sched)
    assert listener._stuck_count == 0

    await listener._when_unhealthy(sched, "down")
    assert listener._receiver is client


async def test_success_resets_the_backoff(auth, mocker):
    ring = Ring(auth)
    listener = RingEventListener(ring)
    assert await listener.start() is True
    create_session = mocker.patch.object(
        ring, "async_create_session", side_effect=RingError("boom")
    )
    sched = _schedule()
    sched.next_refresh = 0
    await listener._when_healthy(sched)
    assert sched.refresh_delay == 2 * listener.RETRY_MIN_DELAY
    create_session.side_effect = None
    sched.next_refresh = 0
    await listener._when_healthy(sched)
    assert sched.refresh_delay == listener.RETRY_MIN_DELAY

    listener._was_working = True
    reconnect = mocker.patch.object(
        listener, "_reconnect", side_effect=RingError("boom")
    )
    await listener._when_unhealthy(sched, "dead")
    assert sched.connect_delay == 2 * listener.RETRY_MIN_DELAY
    reconnect.side_effect = None
    sched.next_connect = 0
    await listener._when_unhealthy(sched, "dead")
    assert sched.connect_delay == listener.RETRY_MIN_DELAY


@pytest.mark.nolistenmock
async def test_refused_subscription_is_retried_with_a_new_session(auth, mocker):
    """Ring may refuse because it dropped the session."""
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value="foobar"
    )
    mocker.patch("firebase_messaging.FcmPushClient.start")
    ring = Ring(auth)
    await ring.async_create_session()
    create_session = mocker.spy(ring, "async_create_session")
    listener = RingEventListener(ring)
    sessions: list[int] = []

    async def _refuse_twice(_token: str) -> None:
        sessions.append(create_session.call_count)
        listener.subscribed = len(sessions) >= 3

    mocker.patch.object(listener, "add_subscription_to_ring", side_effect=_refuse_twice)
    for _ in range(2):
        with pytest.raises(RingError):
            await listener._full_connect()
    await listener._full_connect()
    assert sessions == [0, 1, 2]

    await listener._full_connect()
    assert create_session.call_count == 2  # not refused, so not replaced


async def test_old_session_is_replaced_when_connecting(auth, mocker):
    """The session is new after connecting, so its refresh is due later."""
    ring = Ring(auth)
    await ring.async_create_session()
    ring.session_refresh_time -= RingEventListener.SESSION_REFRESH_INTERVAL + 1
    create_session = mocker.spy(ring, "async_create_session")
    listener = RingEventListener(ring)
    sched = _Schedule(connect_delay=1, refresh_delay=1, next_refresh=0)

    await listener._when_unhealthy(sched, "dead")

    assert listener.connected is False  # not started, only connected by hand
    assert create_session.call_count == 1
    assert sched.next_refresh > time.monotonic()


async def test_reused_session_is_refreshed_by_its_age(auth):
    ring = Ring(auth)
    await ring.async_create_session()
    ring.session_refresh_time -= RingEventListener.SESSION_REFRESH_INTERVAL - 60
    sched = _schedule()
    await RingEventListener(ring)._when_unhealthy(sched, "dead")
    assert 0 < sched.next_refresh - time.monotonic() <= 60


async def test_working_connection_is_replaced_at_once_then_backs_off(
    auth, mocker, listen_credentials
):
    """Only the takeover right after a working connection skips the wait."""
    listener = RingEventListener(Ring(auth), listen_credentials)
    assert await listener.start() is True
    working = listener._receiver
    stop = mocker.spy(working, "stop")
    working.run_state = FcmPushClientRunState.STARTED
    sched = _schedule()
    listener._connected_since = time.monotonic() - listener.CONNECTION_STABLE_AFTER
    await listener._when_healthy(sched)

    await listener._when_unhealthy(sched, "dead")
    replacement = listener._receiver
    assert replacement is not working
    assert stop.call_count == 1  # or both would deliver every push

    await listener._when_unhealthy(sched, "dead")
    assert listener._receiver is replacement
    sched.dead_since -= listener.RECONNECT_MIN_DELAY
    await listener._when_unhealthy(sched, "dead")
    assert listener._receiver is not replacement


async def test_new_registration_is_reused(auth, mocker, caplog):
    """Also when the callback that should save the credentials fails."""
    credentials = {"fcm": "new"}

    saved = mocker.Mock(side_effect=ValueError("disk full"))
    listener = RingEventListener(Ring(auth), None, saved)

    async def _register() -> str:
        listener._credentials_updated_cb(credentials)  # as the push client does
        return "foobar"

    checkin = mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", side_effect=_register
    )
    assert await listener.start() is True
    saved.assert_called_once_with(credentials)
    assert "Error in ring credentials callback" in caplog.text

    await listener._reconnect()
    assert listener._receiver.credentials == credentials
    assert checkin.call_count == 1


async def test_connection_callback(auth):
    """Connection changes are reported and survive stop()/start()."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    states: list[bool] = []
    remove = listener.add_connection_callback(states.append)

    assert await listener.start() is True
    await asyncio.sleep(0.05)
    assert states == [True]
    await listener.stop()
    assert states == [True, False]
    assert listener._drop_report is None  # no timer outlives the listener

    await listener.start()
    await asyncio.sleep(0.05)
    assert states == [True, False, True]

    remove()
    await listener.stop()
    assert states == [True, False, True]


async def test_refresh_failure_keeps_connected(auth, caplog, putpatch_status_fixture):
    """A rejected re-subscribe does not report a working connection as down."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    listener.SESSION_REFRESH_INTERVAL = 0.01
    assert await listener.start() is True

    putpatch_status_fixture.overrides["https://api.ring.com/clients_api/device"] = 500
    await _until(lambda: "Unable to re-subscribe" in caplog.text)
    assert "Unable to re-subscribe to ring push notifications" in caplog.text
    assert listener.subscribed is True
    assert listener._up is True


@pytest.fixture
def listen_credentials():
    return json.loads(load_fixture("ring_listen_credentials.json"))


async def test_stale_receiver_reconnects_without_checkin(
    auth, mocker, listen_credentials
):
    """A connection that still says STARTED but receives nothing is replaced.

    A plain reconnect reuses the credentials: no FCM check-in, no new token.
    """
    import firebase_messaging

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, listen_credentials))
    assert await listener.start() is True
    checkins = firebase_messaging.FcmPushClient.checkin_or_register.call_count
    stale = listener._receiver
    stale.run_state = FcmPushClientRunState.STARTED
    stale.last_message_time = time.time() - listener.RECEIVER_STALE_AFTER - 1
    subscribe = mocker.spy(listener, "add_subscription_to_ring")

    await _until(lambda: listener._receiver not in (stale, None))
    assert listener._receiver is not stale
    assert firebase_messaging.FcmPushClient.checkin_or_register.call_count == checkins
    assert subscribe.call_count == 0


async def test_dead_monitor_task_reconnects(auth, listen_credentials):
    """A push client whose internal tasks died is replaced."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, listen_credentials))
    assert await listener.start() is True
    dead = listener._receiver
    dead.run_state = FcmPushClientRunState.STARTED
    monitor = asyncio.create_task(asyncio.sleep(0))
    await monitor
    dead.tasks = [monitor]

    await _until(lambda: listener._receiver not in (dead, None))
    assert listener._receiver is not dead


@pytest.mark.nolistenmock
async def test_blocked_push_port_backs_off(auth, mocker, listen_credentials):
    """With MCS unreachable the listener backs off instead of looping.

    Drives a real FcmPushClient whose connection attempts fail, which leaves it
    stuck without ever stopping itself.
    """
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register", return_value="foobar"
    )
    mocker.patch(
        "firebase_messaging.FcmPushClient._open_connection",
        side_effect=OSError("blocked"),
    )
    config = RingEventListenerConfig.default_config()
    config.connection_retry_count = 1
    config.start_seconds_before_retry_connect = 0.001

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, listen_credentials, config=config))
    listener.RETRY_MAX_DELAY = 1
    reconnects: list[float] = []
    original = listener._reconnect

    async def _reconnect() -> None:
        reconnects.append(time.monotonic())
        await original()

    listener._reconnect = _reconnect

    assert await listener.start() is True  # registered and launched
    await _until(lambda: len(reconnects) >= 2 and listener._stuck_count >= 2)
    assert listener.connected is False
    # Each takeover that never connects backs off further
    assert len(reconnects) >= 2
    assert listener._stuck_count >= 2


@pytest.mark.nolistenmock
async def test_corrupt_credentials_reregister(auth, mocker, listen_credentials):
    """Unusable stored credentials are dropped so a fresh registration happens."""
    register = mocker.patch(
        "firebase_messaging.fcmregister.FcmRegister.register",
        return_value=listen_credentials,
    )
    mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)
    updated: list[dict] = []

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, {"gcm": {}}, updated.append))
    assert await listener.start() is True  # re-registered straight away
    await asyncio.sleep(0.05)
    assert register.call_count == 1
    assert updated == [listen_credentials]
    assert listener.connected is True


@pytest.mark.nolistenmock
async def test_unexpected_error_logs_traceback_once(auth, mocker, caplog):
    mocker.patch(
        "firebase_messaging.FcmPushClient.checkin_or_register",
        side_effect=[ZeroDivisionError(), ZeroDivisionError(), "foobar"],
    )
    mocker.patch("firebase_messaging.FcmPushClient.start")
    mocker.patch("firebase_messaging.FcmPushClient.is_started", return_value=True)

    ring = Ring(auth)
    listener = _fast(RingEventListener(ring))
    await listener.start()
    await _until(lambda: listener.connected)
    assert listener.connected is True
    unexpected = [r for r in caplog.records if "Unexpected" in r.message]
    assert len(unexpected) == 2
    assert [r.exc_info is not None for r in unexpected] == [True, False]


def test_reconnect_delay(auth):
    """Dead clients are replaced at once after a drop, with backoff otherwise."""
    listener = RingEventListener(Ring(auth))
    listener._was_working = True
    assert listener._reconnect_delay() == 0

    listener._was_working = False
    delays = []
    for stuck in range(6):
        listener._stuck_count = stuck
        delays.append(listener._reconnect_delay())
    assert delays == [30, 60, 120, 240, 300, 300]


async def test_watchdog_runs_during_refresh_backoff(auth, mocker, listen_credentials):
    """A long refresh backoff (revoked login) does not stop dead-client recovery."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, listen_credentials))
    listener.SESSION_REFRESH_INTERVAL = 0.01
    listener.RETRY_MAX_DELAY = 60
    assert await listener.start() is True
    create_session = mocker.patch.object(
        ring, "async_create_session", side_effect=AuthenticationError("revoked")
    )
    # The refresh fails; the next attempt is 60s away
    await _until(lambda: create_session.called)

    dead = listener._receiver
    dead.run_state = FcmPushClientRunState.STOPPING
    await _until(lambda: listener._receiver not in (dead, None))
    assert listener._receiver is not dead


async def test_stop_propagates_its_own_cancellation(auth):
    """Cancelling stop() itself is not swallowed."""
    listener = RingEventListener(Ring(auth))
    assert await listener.start() is True

    async def _slow_to_cancel() -> None:
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            await asyncio.sleep(0.2)
            raise

    listener._supervisor_task.cancel()
    listener._supervisor_task = asyncio.create_task(_slow_to_cancel())
    await asyncio.sleep(0)
    stop_task = asyncio.create_task(listener.stop())
    await asyncio.sleep(0.05)
    stop_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await stop_task


async def test_connect_reuses_fresh_session(auth, mocker):
    """Connecting does not create a second session right after one was made."""
    ring = Ring(auth)
    await ring.async_create_session()
    create_session = mocker.spy(ring, "async_create_session")
    listener = RingEventListener(ring)
    assert await listener.start() is True
    assert create_session.call_count == 0


async def test_callbacks_survive_internal_reconnect(auth, listen_credentials):
    """Replacing a dead push client keeps every registered notification callback."""
    ring = Ring(auth)
    listener = _fast(RingEventListener(ring, listen_credentials))
    assert await listener.start() is True
    received: list = []
    listener.add_notification_callback(received.append)
    callbacks = dict(listener._callbacks)

    dead = listener._receiver
    dead.run_state = FcmPushClientRunState.STOPPING
    await _until(lambda: listener._receiver not in (dead, None))
    assert listener._receiver is not dead
    assert listener._callbacks == callbacks

    listener._receiver.callback(load_alert_v2("camera_motion", 123456782), "1")
    assert len(received) == 1


def _encrypted_push() -> tuple[dict, str, str, bytes, bytes]:
    """Return credentials, crypto key, salt and data of an encrypted push."""
    import os
    from base64 import urlsafe_b64encode

    import http_ece
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.hazmat.primitives.serialization import (
        Encoding,
        NoEncryption,
        PrivateFormat,
        PublicFormat,
    )

    receiver = ec.generate_private_key(ec.SECP256R1())
    sender = ec.generate_private_key(ec.SECP256R1())
    secret, salt = os.urandom(16), os.urandom(16)
    plain = b'{"data": "hello"}'
    raw = http_ece.encrypt(
        plain,
        salt=salt,
        private_key=sender,
        dh=receiver.public_key().public_bytes(
            Encoding.X962, PublicFormat.UncompressedPoint
        ),
        auth_secret=secret,
        version="aesgcm",
    )
    der = receiver.private_bytes(Encoding.DER, PrivateFormat.PKCS8, NoEncryption())
    credentials = {
        "keys": {
            "private": urlsafe_b64encode(der).decode(),
            "secret": urlsafe_b64encode(secret).decode(),
        }
    }
    crypto_key = urlsafe_b64encode(
        sender.public_key().public_bytes(Encoding.X962, PublicFormat.UncompressedPoint)
    ).decode()
    return credentials, crypto_key, urlsafe_b64encode(salt).decode(), raw, plain


def test_push_with_unpadded_keys_is_decrypted():
    """Before Python 3.15 firebase-messaging itself fails on unpadded base64."""
    credentials, key, salt, raw, plain = _encrypted_push()
    unpadded_key, unpadded_salt = key.rstrip("="), salt.rstrip("=")
    assert (unpadded_key, unpadded_salt) != (key, salt)

    received = []
    client = RingFcmPushClient(
        lambda data, *_: received.append(data), _register_config(), None
    )
    client.credentials = {**credentials, "gcm": {"app_id": "app"}}
    msg = DataMessageStanza(persistent_id="0:ok", raw_data=raw)
    msg.app_data.add(key="crypto-key", value=f"dh={unpadded_key}")
    msg.app_data.add(key="encryption", value=f"salt={unpadded_salt}")
    msg.app_data.add(key="subtype", value="app")
    client._handle_data_message(msg)
    assert received == [json.loads(plain)]


def _register_config():  # noqa: ANN202
    from firebase_messaging import FcmRegisterConfig

    return FcmRegisterConfig("project", "app", "key", "sender")


async def test_push_client_shutdown_is_replaced_at_once(auth, mocker):
    """A push client that shuts itself down is replaced at once, unreported.

    Without this the shutdown was only noticed at the next watchdog check, a
    minute later.
    """
    ring = Ring(auth)
    listener = RingEventListener(ring)  # watchdog checks a minute apart
    listener.RECONNECT_MIN_DELAY = 0
    states: list[bool] = []
    listener.add_connection_callback(states.append)
    assert await listener.start() is True
    await asyncio.sleep(0.05)
    dead = listener._receiver
    # The real check, not the fixture's mock
    dead.is_started = lambda: dead.run_state == FcmPushClientRunState.STARTED
    dead.run_state = FcmPushClientRunState.STARTED
    assert states == [True]

    dead._terminate()  # what firebase-messaging does on an unexpected error
    assert listener.connected is True
    await _until(lambda: listener._receiver not in (dead, None))
    await asyncio.sleep(0.05)
    assert states == [True]
    assert listener.connected is True
    await listener.stop()


@pytest.mark.parametrize(
    ("crypto_key", "encryption"),
    [
        ("dh={key};p256ecdsa={vapid}", "salt={salt}"),
        ("p256ecdsa={vapid};dh={key}", "salt={salt};rs=4096"),
        ("keyid=p256dh, dh={key}", 'salt="{salt}"'),
        ("dh={key}", "salt={salt}"),
    ],
)
def test_push_with_extra_header_params_is_decrypted(crypto_key, encryption):
    """Ring sends some pushes with a second key in the Crypto-Key header.

    firebase-messaging decodes everything after "dh=", so these failed with
    "Incorrect padding", or "Invalid EC key" once padded.
    """
    credentials, key, salt, raw, plain = _encrypted_push()
    _, vapid, *_ = _encrypted_push()
    received = []
    client = RingFcmPushClient(
        lambda data, *_: received.append(data), _register_config(), None
    )
    client.credentials = {**credentials, "gcm": {"app_id": "app"}}
    fmt = {"key": key.rstrip("="), "vapid": vapid.rstrip("="), "salt": salt.rstrip("=")}
    msg = DataMessageStanza(persistent_id="0:ok", raw_data=raw)
    msg.app_data.add(key="crypto-key", value=crypto_key.format(**fmt))
    msg.app_data.add(key="encryption", value=encryption.format(**fmt))
    msg.app_data.add(key="subtype", value="app")
    client._handle_data_message(msg)
    assert received == [json.loads(plain)]


@pytest.mark.parametrize(
    "fail",
    [
        pytest.param(lambda r: r.set_exception(ConnectionResetError()), id="reset"),
        pytest.param(lambda r: r.feed_eof(), id="closed"),
    ],
)
async def test_dead_connection_does_not_block_the_reset(mocker, caplog, fail):
    """The read loop waits while another task replaces a dead connection."""

    class DeadReader(asyncio.StreamReader):
        reads = 0

        async def readexactly(self, n: int) -> bytes:
            self.reads += 1
            if self.reads > 20:
                msg = "read loop is spinning"
                raise RuntimeError(msg)
            return await super().readexactly(n)

    client = RingFcmPushClient(lambda *_: None, _register_config())
    client.reset_lock = asyncio.Lock()
    client.stopping_lock = asyncio.Lock()
    client.do_listen = True
    client.first_message = False
    client.run_state = FcmPushClientRunState.STARTING_CONNECTION
    mocker.patch.object(client, "_connect_with_retry", return_value=True)
    mocker.patch.object(client, "_login")
    mocker.patch("ring_doorbell.listen.fcmclient.DEAD_CONNECTION_WAIT", 0.01)
    handled = asyncio.Event()
    mocker.patch.object(client, "_handle_message", side_effect=lambda _: handled.set())
    dead = DeadReader()
    fail(dead)
    client.reader = dead
    receive = mocker.spy(client, "_receive_msg")

    async with client.reset_lock:
        listen_task = asyncio.create_task(client._listen())
        await _until(lambda: dead.reads)
        await asyncio.sleep(0.1)  # time enough to spin, if it were going to
        assert not listen_task.done()
        assert dead.reads == 1
        assert receive.call_count < 30  # it waits, rather than polling nonstop
        client.reader = asyncio.StreamReader()
        # A heartbeat ping: tag 0, no content
        client.reader.feed_data(b"\x00\x00")

    await asyncio.wait_for(handled.wait(), 2)
    listen_task.cancel()
    assert caplog.text.count("Unexpected exception during read") == 1


def _push(device_id: int, push: dict) -> dict:
    """Build a v2 FCM message from a recorded push."""
    msg = load_alert_v2("camera_motion", device_id)
    data = json.loads(msg["data"]["data"])
    data["event"] = push["event"]
    msg["data"]["data"] = json.dumps(data)
    android_config = json.loads(msg["data"]["android_config"])
    android_config["body"] = push["body"]
    msg["data"]["android_config"] = json.dumps(android_config)
    return msg


async def test_package_delivery_pushes(auth, freezer: FrozenDateTimeFactory):
    """Replay a real package delivery: two detections under one ding.

    Ring sends one push per detection (person, then package), each with its own
    riid, followed by a repeat of each carrying an AI description.
    """
    freezer.move_to("2026-10-09T03:15:06Z")
    pushes = json.loads(load_fixture("listen/package_delivery_pushes.json"))
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)

    for i, push in enumerate(pushes):
        listener._on_notification(_push(123456782, push), str(i))

    assert [e.id for e in events] == ["7694493300000098294"] * 4
    assert [e.kind for e in events] == ["motion"] * 4
    assert [e.state for e in events] == [
        "human",
        "package_delivery",
        "human",
        "package_delivery",
    ]
    assert [e.riid[-4:] for e in events] == ["6164", "e063", "6164", "e063"]
    assert [e.is_update for e in events] == [False, False, True, True]
    assert [e.description_provider for e in events] == [
        "default",
        "default",
        "llm",
        "llm",
    ]
    assert events[1].description == (
        "A package has been detected in your Front Door Package Zone"
    )
    assert events[2].description == (
        "An Amazon delivery person is standing next to Amazon boxes."
    )


@pytest.mark.parametrize(
    ("subtype", "detection_type", "expected"),
    [
        ("package_delivery", "package_delivery", "package_delivery"),
        ("human", "human", "human"),
        ("vehicle", "vehicle", "vehicle"),
        ("motion", "motion", "other_motion"),
        (None, "package_delivery", "package_delivery"),
        ("loitering", "loitering", "other_motion"),
    ],
)
async def test_motion_state_v2(auth, subtype, detection_type, expected):
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)

    msg = load_alert_v2("camera_motion", 123456782)
    data = json.loads(msg["data"]["data"])
    data["event"]["ding"]["subtype"] = subtype
    data["event"]["ding"]["detection_type"] = detection_type
    msg["data"]["data"] = json.dumps(data)
    listener._on_notification(msg, "1")
    assert [e.state for e in events] == [expected]
    assert events[0].riid == data["event"]["riid"]
    assert events[0].description == "There is motion at your Garden Floodcam"


async def test_motion_state_legacy_package(auth):
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)

    msg = load_alert_v1("camera_motion", 123456782)
    gcm_data = json.loads(msg["data"]["gcmData"])
    gcm_data["subtype"] = "package_delivery"
    msg["data"]["gcmData"] = json.dumps(gcm_data)
    listener._on_notification(msg, "1")
    assert events[0].state == "package_delivery"


def _legacy(gcm_data: dict) -> dict:
    msg = json.loads(load_fixture("listen/fcmdata_v1.json"))
    msg["data"]["gcmData"] = json.dumps(gcm_data)
    return msg


POWER_LOST = {
    "aps": {"alert": "Back Yard stopped receiving power and is now in Low Power Mode."},
    "action": "com.ring.push.DEVICE_SWITCHED_TO_LOW_POWER_MODE",
    "data": {
        "device_name": "Back Yard",
        "device_kind": "cocoa_camera_v2",
        "doorbot_id": 987652,
        "location_id": "1234abcd-12cd-123f-de12-0123456789ab",
    },
}
LOW_BATTERY = {
    "aps": {"title": "Battery at 30% - Back Yard needs charging."},
    "action": "com.ring.push.LOW_BATTERY_ALERT",
    "data": {
        "doorbot_id": 987652,
        "device_kind": "cocoa_camera_v2",
        "device_name": "Back Yard",
        "battery_level": 30,
        "timestamp_epoch_ms": 1791576337000,
    },
}


async def test_device_alerts(auth, freezer: FrozenDateTimeFactory):
    freezer.move_to("2026-10-09T20:05:40Z")  # just after the battery notice's time
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)

    listener._on_notification(_legacy(POWER_LOST), "1")
    listener._on_notification(_legacy(LOW_BATTERY), "2")
    listener._on_notification(_legacy(LOW_BATTERY), "3")  # Ring sends twice
    unknown = {
        **POWER_LOST,
        "action": "com.ring.push.DEVICE_SWITCHED_TO_FULL_POWER_MODE",
    }
    listener._on_notification(_legacy(unknown), "4")

    power, battery, battery_again, other = events
    assert (power.kind, power.state, power.doorbot_id) == (
        "device_alert",
        "power_lost",
        987652,
    )
    assert power.description == (
        "Back Yard stopped receiving power and is now in Low Power Mode."
    )
    assert (battery.state, battery.battery_level, battery.now) == (
        "low_battery",
        30,
        1791576337.0,
    )
    assert battery.description == "Battery at 30% - Back Yard needs charging."
    assert battery_again.is_update is True
    # Not mapped yet: still delivered, named after the action
    assert other.state == "device_switched_to_full_power_mode"
    await listener.stop()


async def test_non_device_legacy_pushes_ignored(auth, caplog):
    caplog.set_level(logging.DEBUG, logger="ring_doorbell")
    ring = Ring(auth)
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)

    listener._on_notification(_legacy({"community_alert": {}}), "1")
    assert "Unexpected alert type" not in caplog.text

    listener._on_notification(_legacy({"action": "com.ring.push.X", "data": {}}), "2")
    listener._on_notification(
        _legacy({"action": "other", "data": {"doorbot_id": 1}}), "3"
    )
    assert caplog.text.count("Unexpected alert type") == 2
    assert events == []
    await listener.stop()


@pytest.mark.parametrize(
    "action",
    [
        "com.ring.push.INTERCOM_UNLOCK_FROM_APP",
        "com.ring.push.INTERCOM_UNLOCK_FROM_DEVICE",
    ],
)
async def test_unlock_is_not_a_device_alert(auth, action):
    listener, events = await _listening(Ring(auth))
    msg = load_alert_v1("intercom_unlock", 185036587)
    gcm_data = json.loads(msg["data"]["gcmData"])
    gcm_data["action"] = action
    gcm_data["data"] = {"doorbot_id": 185036587}

    listener._on_notification(_legacy(gcm_data), "1")

    assert [event.kind for event in events] == ["intercom_unlock"]


@pytest.mark.parametrize(
    "sent_ms",
    [None, "1791576337000", float("inf"), float("nan"), 10**400, -1, True],
    ids=["missing", "text", "infinite", "nan", "huge", "negative", "boolean"],
)
async def test_notice_without_a_usable_time_is_dated_now(
    auth, freezer: FrozenDateTimeFactory, sent_ms
):
    freezer.move_to("2026-10-09T20:05:40Z")
    listener, events = await _listening(Ring(auth))
    data = {**POWER_LOST["data"], "timestamp_epoch_ms": sent_ms}
    if sent_ms is None:
        del data["timestamp_epoch_ms"]

    listener._on_notification(_legacy({**POWER_LOST, "data": data}), "1")

    assert [event.now for event in events] == [time.time()]


@pytest.mark.parametrize("apart", [2, 30])
async def test_second_copy_of_a_notice_is_an_update(
    auth, freezer: FrozenDateTimeFactory, apart
):
    freezer.move_to("2026-10-09T20:05:40Z")
    ring = Ring(auth)
    listener, events = await _listening(ring)

    listener._on_notification(_legacy(POWER_LOST), "1")
    freezer.tick(apart)
    listener._on_notification(_legacy(POWER_LOST), "2")

    first, second = events
    assert (second.id, second.now) == (first.id, first.now)
    assert (first.is_update, second.is_update) == (False, True)
    assert len(ring.active_alerts()) == 1


@pytest.mark.parametrize(
    ("apart", "change"),
    [
        (31, {}),
        (-31, {}),
        (2, {"data": {**POWER_LOST["data"], "doorbot_id": 987653}}),
        (2, {"action": "com.ring.push.DEVICE_SWITCHED_TO_FULL_POWER_MODE"}),
    ],
    ids=["too_late", "clock_set_back", "another_camera", "another_state"],
)
async def test_separate_notices_are_not_updates(
    auth, freezer: FrozenDateTimeFactory, apart, change
):
    freezer.move_to("2026-10-09T20:05:40Z")
    listener, events = await _listening(Ring(auth))

    listener._on_notification(_legacy(POWER_LOST), "1")
    freezer.tick(apart)
    listener._on_notification(_legacy({**POWER_LOST, **change}), "2")

    first, second = events
    assert (second.now, second.is_update) == (time.time(), False)
    if not change:
        assert second.id != first.id  # Home Assistant tells them apart by it


async def test_notice_with_odd_or_missing_details(auth):
    """The account's own data fills in, and a level that is no number is left out."""
    ring = Ring(auth)
    await ring.async_update_devices()
    listener, events = await _listening(ring)
    data = {"doorbot_id": 987652, "battery_level": "30"}

    listener._on_notification(_legacy({**LOW_BATTERY, "data": data}), "1")

    (event,) = events
    device = ring.get_device_by_api_id(987652)
    assert device.name
    assert (event.device_name, event.device_kind) == (device.name, device.kind)
    assert event.battery_level is None


async def test_late_copy_takes_the_time_of_the_latest_notice(
    auth, freezer: FrozenDateTimeFactory
):
    freezer.move_to("2026-10-09T20:05:40Z")
    listener, events = await _listening(Ring(auth))

    for apart in (0, 31, 2):
        freezer.tick(apart)
        listener._on_notification(_legacy(POWER_LOST), "1")

    first, again, copy = events
    assert first.now != again.now == copy.now
    assert copy.is_update is True


_CREATED = "2026-10-09T03:15:00Z"


async def _listening(ring: Ring) -> tuple[RingEventListener, list]:
    listener = RingEventListener(ring)
    await listener.start()
    events: list = []
    listener.add_notification_callback(events.append)
    return listener, events


def _modern(change: Callable[[dict], object], *, kind: str = "motion") -> dict:
    """Build a v2 push whose ``data.event`` has been altered by ``change``."""
    msg = load_alert_v2("camera_motion", 123456782, created_at=_CREATED)
    data = json.loads(msg["data"]["data"])
    change(data["event"])
    msg["data"]["data"] = json.dumps(data)
    android_config = json.loads(msg["data"]["android_config"])
    android_config["category"] = f"com.ring.pn.live-event.{kind}"
    msg["data"]["android_config"] = json.dumps(android_config)
    return msg


async def test_package_stays_the_alert_after_every_later_push(
    auth, freezer: FrozenDateTimeFactory
):
    freezer.move_to("2026-10-09T03:15:06Z")
    pushes = json.loads(load_fixture("listen/package_delivery_pushes.json"))
    ring = Ring(auth)
    listener, _ = await _listening(ring)

    seen = []
    for i, push in enumerate(pushes):
        listener._on_notification(_push(123456782, push), str(i))
        (alert,) = ring.active_alerts()
        seen.append((alert.state, alert.riid[-4:], alert.description_provider))

    assert seen == [
        ("human", "6164", "default"),
        ("package_delivery", "e063", "default"),
        ("package_delivery", "e063", "default"),
        ("package_delivery", "e063", "llm"),
    ]


def _event(**changes: object) -> RingEvent:
    fields: dict = {
        "id": "1",
        "doorbot_id": 2,
        "device_name": "Door",
        "device_kind": "lpd_v1",
        "now": time.time(),
        "expires_in": 180,
        "kind": "motion",
        "state": "human",
        "riid": "a",
    }
    return RingEvent(**(fields | changes))


def _alert_after(ring: Ring, *events: RingEvent) -> RingEvent:
    originals = [replace(event) for event in events]
    for event in events:
        ring._add_event_to_dings_data(event)
    (alert,) = ring.active_alerts()
    assert list(events) == originals, "merging must not change what was pushed"
    return alert


@pytest.mark.parametrize(("repeated", "kept"), [(None, 30), (29, 29), (0, 0)])
async def test_repeat_keeps_the_battery_level_it_lacks(auth, repeated, kept):
    first = _event(
        kind="device_alert", state="low_battery", riid=None, battery_level=30
    )
    repeat = replace(first, is_update=True, battery_level=repeated)
    assert _alert_after(Ring(auth), first, repeat).battery_level == kept


async def test_first_push_becomes_the_alert(auth):
    first = _event()
    assert _alert_after(Ring(auth), first) == first


async def test_repeat_wins_but_keeps_what_it_lacks(auth):
    first = _event(detection_type="human", image_uuid="u1", image_taken_at=5.0)
    repeat = replace(
        first,
        state="other_motion",
        is_update=True,
        detection_type=None,
        image_uuid=None,
        image_taken_at=9.0,
    )
    alert = _alert_after(Ring(auth), first, repeat)
    assert (alert.state, alert.is_update) == ("other_motion", True)
    assert alert.detection_type == "human"
    assert (alert.image_uuid, alert.image_taken_at) == ("u1", 5.0)


async def test_repeat_with_its_own_image_takes_both_image_fields(auth):
    first = _event(detection_type="human", image_uuid="u1", image_taken_at=5.0)
    repeat = replace(
        first, detection_type="vehicle", image_uuid="u2", image_taken_at=None
    )
    alert = _alert_after(Ring(auth), first, repeat)
    assert alert.detection_type == "vehicle"
    assert (alert.image_uuid, alert.image_taken_at) == ("u2", None)


@pytest.mark.parametrize(
    ("earlier", "later", "expected"),
    [
        (("AI", "llm"), ("plain", "default"), ("AI", "llm")),
        (("AI", "llm,hero"), ("plain", None), ("AI", "llm,hero")),
        (("AI", "llm"), (None, "llm"), ("AI", "llm")),
        (("plain", "default"), (None, None), ("plain", "default")),
        (("plain", "default"), ("", "llm"), ("plain", "default")),
        (("AI", "llm"), ("newer AI", "llm"), ("newer AI", "llm")),
        (("plain", "default"), ("AI", "llm"), ("AI", "llm")),
        (("plain", "default"), ("other", None), ("other", None)),
        ((None, "llm"), ("plain", "default"), ("plain", "default")),
    ],
)
async def test_repeat_text(auth, earlier, later, expected):
    first = _event(description=earlier[0], description_provider=earlier[1])
    repeat = replace(first, description=later[0], description_provider=later[1])
    alert = _alert_after(Ring(auth), first, repeat)
    assert (alert.description, alert.description_provider) == expected


async def test_repeat_of_a_repeat_keeps_the_ai_text(auth):
    first = _event(description="AI", description_provider="llm", image_uuid="u")
    plain = replace(
        first, description="plain", description_provider=None, image_uuid=None
    )
    alert = _alert_after(Ring(auth), first, plain, replace(plain))
    assert (alert.description, alert.image_uuid) == ("AI", "u")


@pytest.mark.parametrize("later_by", [0, 3])
async def test_another_detection_replaces_and_carries_nothing(auth, later_by):
    first = _event(
        detection_type="human",
        image_uuid="u1",
        image_taken_at=5.0,
        description="AI",
        description_provider="llm",
    )
    second = _event(riid="b", now=first.now + later_by, state="package_delivery")
    assert _alert_after(Ring(auth), first, second) == second


@pytest.mark.parametrize("riid", ["a", "b"])
async def test_an_earlier_detection_changes_nothing(auth, riid):
    """A detection is its riid and its time: the same riid alone is not one."""
    first = _event()
    older = _event(riid=riid, now=first.now - 3, description="old")
    assert _alert_after(Ring(auth), first, older) == first


async def test_late_repeat_does_not_replace_a_detection_of_the_same_second(auth):
    person = _event()
    package = _event(riid="b", now=person.now, state="package_delivery")
    repeat = replace(person, is_update=True, description="AI")
    assert _alert_after(Ring(auth), person, package, repeat) == package


async def test_odd_riid_does_not_lose_the_push(auth):
    listener, events = await _listening(Ring(auth))
    with freeze_time(_CREATED):
        for _ in range(2):
            listener._on_notification(_modern(lambda e: e.update(riid=["a"])), "1")
    assert [event.is_update for event in events] == [False, True]


async def test_alerts_from_dings_use_text_ids(auth):
    ring = Ring(auth)
    push = _event(id="7")
    ring._add_event_to_dings_data(push)
    ding = {
        "id": 7,
        "doorbot_id": 2,
        "doorbot_description": "Door",
        "device_kind": "lpd_v1",
        "now": push.now,
        "expires_in": 180,
        "kind": "motion",
        "state": "ringing",
    }
    ring.dings_data = [ding, ding | {"id": 8}]
    assert sorted(alert.id for alert in ring.active_alerts()) == ["7", "8"]


async def test_two_detections_at_the_same_time_are_not_updates(auth):
    listener, events = await _listening(Ring(auth))
    with freeze_time(_CREATED):
        for riid in ["a", "b", "a", "b"]:
            listener._on_notification(_modern(lambda e, r=riid: e.update(riid=r)), "1")
    assert [event.is_update for event in events] == [False, False, True, True]
    assert events[0].get_key() == events[1].get_key()


@pytest.mark.parametrize(
    ("ding_id", "riid", "expected"),
    [
        ("55", "abc", "55"),
        (55, "abc", "55"),
        (None, "abc", "abc"),
        ("missing", "abc", "abc"),
        (None, None, "1724945621824"),
        ("missing", "missing", "1724945621824"),
    ],
)
async def test_modern_id(auth, ding_id, riid, expected):
    def change(event: dict) -> None:
        for target, key, value in [
            (event["ding"], "id", ding_id),
            (event, "riid", riid),
        ]:
            if value == "missing":
                del target[key]
            else:
                target[key] = value

    listener, events = await _listening(Ring(auth))
    listener._on_notification(_modern(change), "1")
    assert [event.id for event in events] == [expected]


async def test_modern_id_with_null_eventito_is_ignored_quietly(auth, caplog):
    listener, events = await _listening(Ring(auth))
    listener._on_notification(
        _modern(lambda e: (e["ding"].pop("id"), e.update(riid=None, eventito=None))),
        "1",
    )
    assert events == []
    assert "Unable to parse" not in caplog.text


@pytest.mark.parametrize(
    ("kind", "state"), [("motion", "other_motion"), ("ding", None)]
)
async def test_modern_push_without_subtype(auth, kind, state):
    def change(event: dict) -> None:
        del event["ding"]["subtype"]
        del event["ding"]["detection_type"]

    listener, events = await _listening(Ring(auth))
    listener._on_notification(_modern(change, kind=kind), "1")
    assert [(event.kind, event.state) for event in events] == [(kind, state)]


@pytest.mark.parametrize(
    ("img", "expected"),
    [
        ({"snapshot_uuid": "u:1", "timestamp": 1500}, ("u:1", 1.5)),
        ({"snapshot_uuid": "u"}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": "1500"}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": 0}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": -5}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": 10**400}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": float("inf")}, ("u", None)),
        ({"snapshot_uuid": "u", "timestamp": True}, ("u", None)),
        ({"snapshot_uuid": "", "timestamp": 1500}, (None, None)),
        ({"timestamp": 1500}, (None, None)),
        (["u"], (None, None)),
        ("missing", (None, None)),
        (None, (None, None)),
        ("", (None, None)),
        ("${img}", (None, None)),
    ],
)
async def test_modern_image_fields(auth, img, expected):
    msg = _modern(lambda _: None)
    if img == "missing":
        del msg["data"]["img"]
    elif img is None or isinstance(img, str):
        msg["data"]["img"] = img
    else:
        msg["data"]["img"] = json.dumps(img)

    listener, events = await _listening(Ring(auth))
    listener._on_notification(msg, "1")
    assert [(e.image_uuid, e.image_taken_at) for e in events] == [expected]


@pytest.mark.parametrize("image", ["u:1", None, ""])
async def test_legacy_push_fields(auth, image):
    msg = load_alert_v1("camera_motion", 123456782, created_at=_CREATED)
    gcm_data = json.loads(msg["data"]["gcmData"])
    gcm_data["ding"]["image_uuid"] = image
    gcm_data["ding"]["detection_type"] = "vehicle"
    del gcm_data["subtype"]
    msg["data"]["gcmData"] = json.dumps(gcm_data)

    listener, events = await _listening(Ring(auth))
    listener._on_notification(msg, "1")

    (event,) = events
    assert event.id == "12345678901234"
    assert event.state == "vehicle"
    assert event.riid == "0123456789abcdef0123456789abcdef"
    assert event.detection_type == "vehicle"
    assert event.description == "There is motion at your Front Floodcam"
    assert event.description_provider is None
    assert event.image_uuid == (image or None)
    assert event.image_taken_at == (event.now if image else None)


async def test_legacy_push_without_text_or_riid(auth):
    msg = load_alert_v1("doorbot_ding", 123456781)
    gcm_data = json.loads(msg["data"]["gcmData"])
    del gcm_data["aps"], gcm_data["ding"]["riid"], gcm_data["subtype"]
    msg["data"]["gcmData"] = json.dumps(gcm_data)

    listener, events = await _listening(Ring(auth))
    listener._on_notification(msg, "1")

    assert [(e.state, e.riid, e.description) for e in events] == [
        ("ringing", None, None)
    ]


async def test_intercom_unlock_id_is_text(ring):
    listener, events = await _listening(ring)
    listener._on_notification(load_alert_v1("intercom_unlock", 185036587), "1")
    assert [event.id for event in events] == ["1"]


async def test_raw_push_is_logged_at_debug(auth, caplog):
    caplog.set_level(logging.DEBUG, logger="ring_doorbell")
    listener, _ = await _listening(Ring(auth))
    msg = _modern(lambda _: None)
    listener._on_notification(msg, "1")
    assert (
        f"Event data: {msg['data']['data']} "
        f"android_config: {msg['data']['android_config']}"
    ) in caplog.text
