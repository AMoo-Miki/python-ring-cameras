"""Tests for the snapshot tracker."""

from __future__ import annotations

import asyncio
import json
import logging
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import AsyncMock

import pytest
from freezegun.api import FrozenDateTimeFactory
from ring_doorbell import Ring, RingDoorBell, RingEvent, RingImage, RingSnapshotTracker
from ring_doorbell.exceptions import RingError
from ring_doorbell.listen import RingEventListener
from ring_doorbell.snapshots import _FfmpegError
from ring_doorbell.util import image_content_type

from tests.conftest import load_alert_v2, load_fixture_as_dict

JPEG = b"\xff\xd8\xff\xe0jpeg\xff\xd9"
JPEG2 = b"\xff\xd8\xff\xe0newer\xff\xd9"
H264 = b"\x00\x00\x00\x01\x67\x4d\x00\x1fh264"
BATTERY_CAM = 987653
WIRED_CAM = 987652
FLOOD_CAM = 987654  # also wired
NOW = datetime(2026, 10, 9, 12, 0, 0, tzinfo=UTC)


def _battery(ring: Ring, interval: int | None = 3600) -> None:
    attrs = ring.devices_data["authorized_doorbots"][BATTERY_CAM]
    attrs["settings"]["power_mode"] = "battery"
    if interval is not None:
        attrs["settings"]["lite_24x7"] = {"frequency_secs": interval}


def _event(image_uuid: str | None, taken_at: datetime, **kwargs) -> RingEvent:  # noqa: ANN003
    return RingEvent(
        id=kwargs.get("id", "1"),
        doorbot_id=kwargs.get("doorbot_id", WIRED_CAM),
        device_name="Front Door",
        device_kind="lpd_v1",
        now=taken_at.timestamp(),
        expires_in=180,
        kind=kwargs.get("kind", "motion"),
        state="human",
        is_update=kwargs.get("is_update", False),
        riid=kwargs.get("riid"),
        image_uuid=image_uuid,
        image_taken_at=taken_at.timestamp(),
    )


def test_image_content_type():
    assert image_content_type(JPEG) == "image/jpeg"
    assert image_content_type(H264) == "video/h264"
    assert image_content_type(b"\x00\x00\x01\x67") == "video/h264"
    assert image_content_type(b"GIF89a") == "application/octet-stream"
    assert image_content_type(b"") is None
    assert image_content_type(None) is None


def test_battery_and_interval(ring):
    dev = ring.get_device_by_api_id(BATTERY_CAM)
    assert dev.operating_on_battery is False  # lpd_v1 is wired by kind
    assert dev.snapshot_interval is None
    _battery(ring, 600)
    assert dev.operating_on_battery is True
    assert dev.snapshot_interval == 600
    dev._attrs["settings"]["power_mode"] = "wired"
    assert dev.operating_on_battery is False


def test_is_due(ring):
    tracker = RingSnapshotTracker(ring, None)
    _battery(ring, 3600)
    battery = ring.get_device_by_api_id(BATTERY_CAM)
    wired = ring.devices()["doorbots"][0]

    # Wired cameras are always polled
    tracker.snapshot_timestamps[wired.device_api_id] = NOW
    assert tracker.is_due(wired, NOW) is True

    # Battery cameras: when nothing is known, then after interval + margin
    assert tracker.is_due(battery, NOW) is True
    tracker.snapshot_timestamps[BATTERY_CAM] = NOW
    assert tracker.is_due(battery, NOW + timedelta(seconds=3659)) is False
    assert tracker.is_due(battery, NOW + timedelta(seconds=3660)) is True

    # A battery camera without a known interval is assumed hourly
    del battery._attrs["settings"]["lite_24x7"]
    assert tracker.is_due(battery, NOW + timedelta(seconds=3659)) is False
    assert tracker.is_due(battery, NOW + timedelta(seconds=3660)) is True

    # A camera with no snapshot yet is not exempted
    tracker.snapshot_timestamps[BATTERY_CAM] = None
    assert tracker.is_due(battery, NOW) is True


async def test_poll_skips_battery_cameras_not_due(ring, mocker, freezer):
    freezer.move_to(NOW)
    _battery(ring, 3600)
    tracker = RingSnapshotTracker(ring, None)
    changed: list[int] = []
    tracker.add_callback(changed.append)
    timestamps = mocker.patch.object(
        ring,
        "async_get_snapshot_timestamps",
        AsyncMock(
            return_value={WIRED_CAM: NOW - timedelta(seconds=20), BATTERY_CAM: NOW}
        ),
    )

    await tracker.async_poll()
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert polled == {WIRED_CAM, BATTERY_CAM, FLOOD_CAM}
    assert sorted(changed) == [WIRED_CAM, BATTERY_CAM]

    # A minute later the battery camera, snapshotted at NOW, is not asked about
    freezer.move_to(NOW + timedelta(minutes=1))
    timestamps.return_value = {WIRED_CAM: NOW}
    await tracker.async_poll()
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert polled == {WIRED_CAM, FLOOD_CAM}

    # Once its next scheduled snapshot is due it is asked about again
    freezer.move_to(NOW + timedelta(seconds=3660))
    timestamps.return_value = {WIRED_CAM: NOW, BATTERY_CAM: NOW}
    await tracker.async_poll()
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert polled == {WIRED_CAM, BATTERY_CAM, FLOOD_CAM}
    assert changed.count(BATTERY_CAM) == 1  # unchanged time: no callback


async def test_poll_downloads_new_snapshots(ring, mocker):
    """Each new snapshot time is downloaded by the poll itself, once."""
    tracker = RingSnapshotTracker(ring, None)
    changed: list[int] = []
    tracker.add_callback(changed.append)
    dev = ring.get_device_by_api_id(WIRED_CAM)
    download = mocker.patch.object(
        type(dev), "async_get_stored_snapshot", AsyncMock(return_value=JPEG)
    )
    mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(return_value={WIRED_CAM: NOW})
    )
    await tracker.async_poll()
    image = tracker.image(WIRED_CAM, "snapshot")
    assert (image.content, image.taken_at, image.source) == (JPEG, NOW, "snapshot")
    assert tracker.latest_image(WIRED_CAM) == image
    assert changed == [WIRED_CAM]

    # Same time again: no download, no callback
    await tracker.async_poll()
    assert download.call_count == 1
    assert changed == [WIRED_CAM]

    # A newer time with an invalid image keeps the old image
    later = NOW + timedelta(minutes=1)
    ring.async_get_snapshot_timestamps.return_value = {WIRED_CAM: later}
    download.return_value = b"\xff\xd8\xff\xe0truncated"
    await tracker.async_poll()
    assert tracker.image(WIRED_CAM, "snapshot").content == JPEG
    assert changed == [WIRED_CAM, WIRED_CAM]  # the new time is still reported


async def test_latest_snapshot_reads_the_cache_only(ring, mocker):
    """async_get_latest_snapshot never makes a request."""
    query = mocker.patch.object(ring, "async_query", AsyncMock())
    dev = ring.get_device_by_api_id(WIRED_CAM)
    assert await dev.async_get_latest_snapshot() == (None, None)  # no tracker

    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    assert await dev.async_get_latest_snapshot() == (None, None)  # no image yet
    tracker._images["event"][WIRED_CAM] = RingImage(JPEG, NOW, "image/jpeg", "event")
    tracker._images["recording"][WIRED_CAM] = RingImage(
        JPEG2, NOW + timedelta(seconds=30), "image/jpeg", "recording"
    )
    for _ in range(5):  # bombard it
        assert await dev.async_get_latest_snapshot() == (
            JPEG2,
            NOW + timedelta(seconds=30),
        )
    assert query.call_count == 0
    await tracker.stop()


async def test_event_images(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    images = {"a": JPEG, "b": H264}
    fetch = mocker.patch.object(
        type(dev),
        "async_get_event_image",
        AsyncMock(side_effect=lambda uuid: images[uuid]),
    )
    changed: list[int] = []
    tracker.add_callback(changed.append)

    tracker.handle_event(_event("a", NOW, riid="r1"))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    image = tracker.event_image(WIRED_CAM)
    assert (image.content, image.taken_at, image.content_type) == (
        JPEG,
        NOW,
        "image/jpeg",
    )
    assert image.source == "event"
    assert changed == [WIRED_CAM]

    # The AI-description repeat of the same detection: no download
    tracker.handle_event(_event("a", NOW, riid="r1", is_update=True))
    # A later detection under the same ding (e.g. the package): replaces it
    tracker.handle_event(_event("b", NOW + timedelta(seconds=3), riid="r2"))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert fetch.call_count == 2
    image = tracker.event_image(WIRED_CAM)
    assert (image.content, image.content_type) == (H264, "video/h264")

    # An older image arriving late is ignored; non motion/ding kinds too
    tracker.handle_event(_event("a", NOW - timedelta(minutes=1), riid="r0"))
    tracker.handle_event(_event("a", NOW + timedelta(hours=1), kind="on_demand"))
    await asyncio.sleep(0)
    assert fetch.call_count == 2

    # latest_image picks the newest of the snapshot and event images
    mocker.patch.object(
        ring,
        "async_get_snapshot_timestamps",
        AsyncMock(return_value={WIRED_CAM: NOW + timedelta(minutes=5)}),
    )
    mocker.patch.object(
        type(dev), "async_get_stored_snapshot", AsyncMock(return_value=JPEG)
    )
    await RingSnapshotTracker.async_poll(tracker)  # unpatched
    assert tracker.latest_image(WIRED_CAM).source == "snapshot"
    await tracker.stop()


async def test_expired_event_image_is_ignored(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    mocker.patch.object(
        type(dev), "async_get_event_image", AsyncMock(side_effect=RingError("404"))
    )
    tracker.handle_event(_event("gone", NOW))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert tracker.event_image(WIRED_CAM) is None
    await tracker.stop()


async def test_listener_feeds_running_tracker(
    ring, mocker, freezer: FrozenDateTimeFactory
):
    """Notifications reach the tracker through the listener's ring callback."""
    freezer.move_to("2026-10-09T03:15:06Z")
    tracker = RingSnapshotTracker(ring, None)
    handle = mocker.patch.object(tracker, "handle_event")
    listener = RingEventListener(ring)
    await listener.start()

    msg = load_alert_v2("camera_motion", WIRED_CAM)
    msg["data"]["img"] = json.dumps(
        {"snapshot_uuid": "u-1:987652", "timestamp": 1791515702713}
    )
    listener._on_notification(msg, "1")
    assert handle.call_count == 0  # not started

    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    listener._on_notification(msg, "2")
    event = handle.call_args.args[0]
    assert event.image_uuid == "u-1:987652"
    assert event.image_taken_at == pytest.approx(1791515702.713)

    await tracker.stop()
    assert ring.snapshot_tracker is None
    await listener.stop()


async def test_start_stop(ring, mocker):
    poll = mocker.patch.object(RingSnapshotTracker, "async_poll", AsyncMock())
    tracker = RingSnapshotTracker(ring, None)
    tracker.POLL_INTERVAL = 0.01
    await tracker.start()
    await tracker.start()  # idempotent
    assert ring.snapshot_tracker is tracker
    with pytest.raises(RingError):
        await RingSnapshotTracker(ring, None).start()
    await asyncio.sleep(0.05)
    assert poll.call_count >= 2
    await tracker.stop()
    calls = poll.call_count
    await asyncio.sleep(0.05)
    assert poll.call_count == calls
    assert ring.snapshot_tracker is None


async def test_poll_errors_keep_running(ring, mocker, caplog):
    tracker = RingSnapshotTracker(ring, None)
    tracker.POLL_INTERVAL = 0.01
    mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(side_effect=RingError("x"))
    )
    await tracker.start()
    await asyncio.sleep(0.05)
    assert "Unable to poll snapshot times" in caplog.text
    assert not tracker._task.done()
    await tracker.stop()


def _poll_count(tracker, battery, start, minutes):  # noqa: ANN202
    """Count the ticks at which the battery camera would be asked about."""
    return sum(
        tracker.is_due(battery, start + timedelta(minutes=m)) for m in range(minutes)
    )


def test_poll_cadence_over_time(ring):
    """Battery cameras: hourly when on schedule; every tick when none/overdue.

    Overdue and no-snapshot cameras being asked every minute is deliberate:
    Ring has had its chance to take the scheduled snapshot, so the next one is
    shown as soon as the camera is back.
    """
    tracker = RingSnapshotTracker(ring, None)
    _battery(ring, 3600)
    battery = ring.get_device_by_api_id(BATTERY_CAM)

    # On schedule: Ring takes a snapshot every hour; the tracker learns the
    # latest one whenever it asks -> asked once per hour, 61s after each
    tracker.snapshot_timestamps[BATTERY_CAM] = None
    asked = []
    for minute in range(180):
        now = NOW + timedelta(minutes=minute)
        if tracker.is_due(battery, now):
            asked.append(minute)
            tracker.snapshot_timestamps[BATTERY_CAM] = NOW + timedelta(
                minutes=minute // 60 * 60
            )
    assert asked == [0, 61, 121]

    # Overdue (no new snapshot after the first): asked every minute once due
    tracker.snapshot_timestamps[BATTERY_CAM] = NOW
    assert _poll_count(tracker, battery, NOW, 61) == 0
    assert _poll_count(tracker, battery, NOW + timedelta(minutes=61), 60) == 60

    # No snapshot at all: asked every minute
    tracker.snapshot_timestamps[BATTERY_CAM] = None
    assert _poll_count(tracker, battery, NOW, 60) == 60


async def test_poll_waits_for_device_list(mocker):
    """Polling before the device list loads must not cache an empty one."""
    from ring_doorbell import Auth

    ring = Ring(Auth("test"))
    tracker = RingSnapshotTracker(ring, None)
    devices = mocker.spy(ring, "devices")
    await tracker.async_poll()
    assert devices.call_count == 0


async def test_poll_survives_removed_device(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    ring.video_devices()  # build the device objects
    del ring.devices_data["authorized_doorbots"][BATTERY_CAM]
    timestamps = mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(return_value={})
    )
    await tracker.async_poll()
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert BATTERY_CAM not in polled
    assert WIRED_CAM in polled


async def test_poll_keeps_known_times(ring, mocker):
    """A camera left out of Ring's answer keeps its time; times never go back."""
    tracker = RingSnapshotTracker(ring, None)
    changed: list[int] = []
    tracker.add_callback(changed.append)
    tracker.snapshot_timestamps[WIRED_CAM] = NOW
    mocker.patch.object(
        ring,
        "async_get_snapshot_timestamps",
        AsyncMock(return_value={WIRED_CAM: None, BATTERY_CAM: None}),
    )
    await tracker.async_poll()
    assert tracker.snapshot_timestamps[WIRED_CAM] == NOW
    assert tracker.snapshot_timestamps[BATTERY_CAM] is None

    ring.async_get_snapshot_timestamps.return_value = {
        WIRED_CAM: NOW - timedelta(minutes=5)
    }
    await tracker.async_poll()
    assert tracker.snapshot_timestamps[WIRED_CAM] == NOW
    assert changed == []


async def test_failed_snapshot_download_is_not_retried_at_once(ring, mocker, freezer):
    tracker = RingSnapshotTracker(ring, None)
    dev = ring.get_device_by_api_id(BATTERY_CAM)
    download = mocker.patch.object(
        type(dev), "async_get_stored_snapshot", AsyncMock(side_effect=RingError("x"))
    )
    mocker.patch.object(
        ring,
        "async_get_snapshot_timestamps",
        AsyncMock(return_value={BATTERY_CAM: NOW}),
    )
    for _ in range(5):
        await tracker.async_poll()  # the error never reaches the poll
    assert download.call_count == 1
    assert tracker.latest_image(BATTERY_CAM) is None

    # Retried after DOWNLOAD_RETRY_INTERVAL
    mocker.patch(
        "ring_doorbell.snapshots.time.monotonic",
        return_value=time.monotonic() + tracker.DOWNLOAD_RETRY_INTERVAL,
    )
    download.side_effect = None
    download.return_value = JPEG
    await tracker.async_poll()
    assert download.call_count == 2
    assert tracker.latest_image(BATTERY_CAM).content == JPEG


async def test_duplicate_push_while_downloading(ring, mocker):
    """A repeat push arriving before the first download finishes is skipped."""
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    fetch = mocker.patch.object(
        type(dev), "async_get_event_image", AsyncMock(return_value=JPEG)
    )
    tracker.handle_event(_event("a", NOW, riid="r1"))
    tracker.handle_event(_event("a", NOW, riid="r1", is_update=True))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert fetch.call_count == 1
    await tracker.stop()


async def test_tracker_error_does_not_block_other_callbacks(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    mocker.patch.object(tracker, "handle_event", side_effect=ValueError("bad"))
    ring._add_event_to_dings_data(_event("a", NOW))
    assert len(ring.push_dings_data) == 1
    await tracker.stop()


@pytest.mark.parametrize(
    ("img", "expected"),
    [
        ({"snapshot_uuid": "u", "timestamp": 1791515702713}, ("u", 1791515702.713)),
        ({"snapshot_uuid": "u", "timestamp": "1791515702713"}, ("u", None)),
        ({"snapshot_uuid": "u"}, ("u", None)),
        ({"timestamp": 1}, (None, None)),
        ("not json", (None, None)),
        (["list"], (None, None)),
    ],
)
async def test_push_image_fields(ring, img, expected):
    """Odd img payloads never break notification parsing."""
    listener = RingEventListener(ring)
    events: list[RingEvent] = []
    await listener.start()
    listener.add_notification_callback(events.append)
    msg = load_alert_v2("camera_motion", WIRED_CAM)
    msg["data"]["img"] = img if isinstance(img, str) else json.dumps(img)
    listener._on_notification(msg, "1")
    assert (events[0].image_uuid, events[0].image_taken_at) == expected
    await listener.stop()


async def test_poll_errors_back_off_and_warn_once(ring, mocker, caplog):
    tracker = RingSnapshotTracker(ring, None)
    tracker.POLL_INTERVAL = 0.001
    tracker.MAX_POLL_BACKOFF = 0.004
    mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(side_effect=RingError("x"))
    )
    await tracker.start()
    await asyncio.sleep(0.05)
    warnings = [r for r in caplog.records if r.levelname == "WARNING"]
    assert len(warnings) == 1
    assert ring.async_get_snapshot_timestamps.call_count >= 2
    await tracker.stop()


async def test_image_paths_ignore_removed_and_non_cameras(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    ring.video_devices()
    del ring.devices_data["authorized_doorbots"][BATTERY_CAM]
    assert await tracker._async_download_snapshot(BATTERY_CAM, NOW) is False
    tracker.handle_history(BATTERY_CAM, [_recording(1, NOW)])
    await asyncio.sleep(0)
    assert tracker.latest_image(BATTERY_CAM) is None

    # A ding from an intercom (not a camera) with an image id
    tracker.handle_event(_event("x", NOW, doorbot_id=185036587, kind="ding"))
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert tracker.event_image(185036587) is None
    await tracker.stop()


async def test_stop_clears_pending_downloads(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    tracker.handle_event(_event("a", NOW))
    await tracker.stop()  # cancels the download before it ran
    assert tracker._pending_event_images == {}


async def test_cancelled_start_leaves_nothing_running(ring, mocker):
    blocked = asyncio.Event()

    async def _slow_poll(*_: object) -> None:
        await blocked.wait()

    mocker.patch.object(RingSnapshotTracker, "async_poll", _slow_poll)
    tracker = RingSnapshotTracker(ring, None)
    start = asyncio.create_task(tracker.start())
    await asyncio.sleep(0.01)
    start.cancel()
    with pytest.raises(asyncio.CancelledError):
        await start
    assert tracker.started is False
    assert ring.snapshot_tracker is None


async def test_prune_removed_cameras(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    tracker.snapshot_timestamps[BATTERY_CAM] = NOW
    tracker.snapshot_timestamps[555] = NOW  # no longer on the account
    mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(return_value={})
    )
    await tracker.async_poll()
    assert 555 not in tracker.snapshot_timestamps
    assert BATTERY_CAM in tracker.snapshot_timestamps


async def test_push_to_image_end_to_end(ring, mocker, freezer: FrozenDateTimeFactory):
    """A real push through the listener ends up as the camera's event image."""
    freezer.move_to("2026-10-09T03:15:06Z")
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    fetch = mocker.patch.object(
        type(dev), "async_get_event_image", AsyncMock(return_value=H264)
    )
    listener = RingEventListener(ring)
    await listener.start()

    msg = load_alert_v2("camera_motion", WIRED_CAM)
    msg["data"]["img"] = json.dumps(
        {"snapshot_uuid": "u-1:987652", "timestamp": 1791515702713}
    )
    listener._on_notification(msg, "1")
    for _ in range(3):
        await asyncio.sleep(0)
    fetch.assert_called_once_with("u-1:987652")
    image = tracker.latest_image(WIRED_CAM)
    assert image.content_type == "video/h264"
    assert image.taken_at == datetime.fromtimestamp(1791515702.713, tz=UTC)
    await listener.stop()
    await tracker.stop()


def test_capture_off_is_never_polled(ring):
    tracker = RingSnapshotTracker(ring, None)
    _battery(ring, 3600)
    battery = ring.get_device_by_api_id(BATTERY_CAM)
    wired = ring.devices()["doorbots"][0]
    assert battery.snapshot_capture_enabled is None
    battery._attrs["settings"]["lite_24x7"]["enabled"] = False
    wired._attrs["settings"]["lite_24x7"] = {"enabled": False}
    assert battery.snapshot_capture_enabled is False
    # Neither with no snapshot, nor overdue, nor wired
    assert tracker.is_due(battery, NOW) is False
    tracker.snapshot_timestamps[BATTERY_CAM] = NOW - timedelta(days=1)
    assert tracker.is_due(battery, NOW) is False
    assert tracker.is_due(wired, NOW) is False


async def test_start_with_subset(ring, mocker):
    timestamps = mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(return_value={})
    )
    tracker = RingSnapshotTracker(ring, None)
    await tracker.start(devices=[ring.get_device_by_api_id(BATTERY_CAM)])
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert polled == {BATTERY_CAM}
    await tracker.stop()

    tracker = RingSnapshotTracker(ring, None)
    await tracker.start(devices=[WIRED_CAM])
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert polled == {WIRED_CAM}
    await tracker.stop()


def _recording(
    recording_id: int, created_at: datetime, status: str = "ready", duration: int = 20
) -> dict:
    return {
        "id": recording_id,
        "created_at": created_at,
        "duration": duration,
        "kind": "motion",
        "recording": {"status": status},
    }


async def _settle() -> None:
    for _ in range(5):
        await asyncio.sleep(0)


async def test_recording_frames(ring, mocker):
    """The middle frame of the newest ready recording is kept, once."""
    tracker = RingSnapshotTracker(ring, "ffmpeg")
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    url = mocker.patch.object(
        type(dev), "async_recording_url", AsyncMock(return_value="https://rec/1")
    )
    ffmpeg = mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    changed: list[int] = []
    tracker.add_callback(changed.append)

    history = [
        _recording(3, NOW + timedelta(minutes=2), status="processing"),
        _recording(2, NOW, duration=30),
        _recording(1, NOW - timedelta(minutes=5)),
    ]
    tracker.handle_history(WIRED_CAM, history)
    tracker.handle_history(WIRED_CAM, history)  # while extracting: skipped
    await _settle()
    url.assert_called_once_with(2)
    assert ffmpeg.call_args.args == ("-ss", "15.000", "-i", "https://rec/1")
    image = tracker.image(WIRED_CAM, "recording")
    assert (image.content, image.taken_at, image.source, image.event_id) == (
        JPEG,
        NOW + timedelta(seconds=15),
        "recording",
        "2",
    )
    assert changed == [WIRED_CAM]

    # Once kept, the same recording is not extracted again
    tracker.handle_history(WIRED_CAM, history)
    await _settle()
    assert url.call_count == 1

    # Recording 3 becomes ready (created_at as a string, as in raw history)
    history[0] = _recording(3, NOW + timedelta(minutes=2))
    history[0]["created_at"] = "2026-10-09T12:02:00.000Z"
    tracker.handle_history(WIRED_CAM, history)
    await _settle()
    assert tracker.image(WIRED_CAM, "recording").event_id == "3"
    assert tracker.latest_image(WIRED_CAM).source == "recording"
    await tracker.stop()


async def test_recording_frame_failures(ring, mocker):
    tracker = RingSnapshotTracker(ring, "ffmpeg")
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    url = mocker.patch.object(
        type(dev), "async_recording_url", AsyncMock(side_effect=RingError("x"))
    )
    ffmpeg = mocker.patch.object(
        tracker, "_async_ffmpeg", AsyncMock(side_effect=_FfmpegError("exited with 1"))
    )
    history = [_recording(2, NOW)]
    tracker.handle_history(WIRED_CAM, history)
    await _settle()
    tracker.handle_history(WIRED_CAM, history)  # failed recently: not retried yet
    await _settle()
    assert url.call_count == 1

    mocker.patch(
        "ring_doorbell.snapshots.time.monotonic",
        return_value=time.monotonic() + tracker.DOWNLOAD_RETRY_INTERVAL,
    )
    url.side_effect = None
    url.return_value = "https://rec/2"
    tracker.handle_history(WIRED_CAM, history)  # ffmpeg fails
    await _settle()
    assert ffmpeg.call_count == 2  # its middle, then its start
    assert tracker.latest_image(WIRED_CAM) is None
    await tracker.stop()


async def test_recordings_need_ffmpeg_and_a_running_tracker(ring, mocker):
    dev = ring.get_device_by_api_id(WIRED_CAM)
    url = mocker.patch.object(type(dev), "async_recording_url", AsyncMock())
    tracker = RingSnapshotTracker(ring, "ffmpeg")
    tracker.handle_history(WIRED_CAM, [_recording(1, NOW)])  # not started
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    tracker.handle_history(WIRED_CAM, [_recording(1, NOW)])  # no ffmpeg
    await _settle()
    assert url.call_count == 0
    await tracker.stop()


async def test_history_update_feeds_running_tracker(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    handle = mocker.patch.object(tracker, "handle_history")
    dev = ring.get_device_by_api_id(WIRED_CAM)
    await dev.async_history(limit=1)
    assert handle.call_count == 0  # not started

    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    history = await dev.async_history(limit=1)
    handle.assert_called_once_with(WIRED_CAM, history)

    handle.side_effect = ValueError("bad")
    assert await dev.async_history(limit=1) == history  # never breaks history
    await tracker.stop()


async def test_h264_event_images_are_converted(ring, mocker):
    tracker = RingSnapshotTracker(ring, "ffmpeg")
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    mocker.patch.object(
        type(dev), "async_get_event_image", AsyncMock(return_value=H264)
    )
    ffmpeg = mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    tracker.handle_event(_event("a", NOW))
    await _settle()
    assert ffmpeg.call_args.kwargs == {"data": H264}
    image = tracker.event_image(WIRED_CAM)
    assert (image.content, image.content_type) == (JPEG, "image/jpeg")

    # A frame ffmpeg cannot decode is not kept
    ffmpeg.side_effect = _FfmpegError("exited with 1")
    tracker.handle_event(_event("b", NOW + timedelta(seconds=5)))
    await _settle()
    assert tracker.event_image(WIRED_CAM).taken_at == NOW
    await tracker.stop()


async def test_missing_ffmpeg_is_reported_once(ring, caplog):
    tracker = RingSnapshotTracker(ring, "no-such-ffmpeg-binary")
    assert await tracker._async_ffmpeg("-i", "x") is None
    assert "Unable to run ffmpeg" in caplog.text
    assert tracker._ffmpeg is None
    # Raw H.264 frames are then kept as they are
    image = await tracker._async_image(H264, NOW, "event")
    assert image.content_type == "video/h264"


async def test_history_that_reaches_the_limit_feeds_the_tracker(ring, mocker):
    """The tracker is fed also when enough entries end the history queries."""
    tracker = RingSnapshotTracker(ring, None)
    handle = mocker.patch.object(tracker, "handle_history")
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    history = await dev.async_history(limit=1, enforce_limit=True)
    assert len(history) == 1
    handle.assert_called_once_with(WIRED_CAM, history)
    await tracker.stop()


@pytest.mark.parametrize("during_request", [False, True])
async def test_camera_leaving_the_account_does_not_break_polls(
    ring, mocker, during_request
):
    """A device update removes a camera between polls, or while one waits."""
    tracker = RingSnapshotTracker(ring, None)
    ring.video_devices()  # the device objects a poll will reuse
    without = load_fixture_as_dict("ring_devices.json")
    without["authorized_doorbots"] = []
    removed = False

    async def _remove() -> None:
        nonlocal removed
        removed = True
        mocker.patch.object(
            ring,
            "_async_query",
            AsyncMock(return_value=mocker.Mock(json=lambda: without)),
        )
        await ring.async_update_devices()

    async def _timestamps(devices: list) -> dict:
        answer = {d.device_api_id: NOW for d in devices}
        if during_request and not removed:
            await _remove()
        return answer

    timestamps = mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(side_effect=_timestamps)
    )
    mocker.patch(
        "ring_doorbell.doorbot.RingDoorBell.async_get_stored_snapshot",
        AsyncMock(return_value=JPEG),
    )
    await tracker.async_poll()
    if not during_request:
        assert tracker.latest_image(BATTERY_CAM) is not None
        await _remove()
    await tracker.async_poll()
    polled = {d.device_api_id for d in timestamps.call_args.args[0]}
    assert BATTERY_CAM not in polled
    assert WIRED_CAM in polled
    assert BATTERY_CAM not in tracker.snapshot_timestamps
    assert tracker.latest_image(BATTERY_CAM) is None


async def test_outdoor_cam_plus_without_power_data_is_on_battery(ring, mocker, freezer):
    """A dead battery is no longer reported; the camera must not be polled more."""
    freezer.move_to(NOW)
    cam_id = 987654
    attrs = ring.devices_data["stickup_cams"][cam_id]
    attrs["kind"] = "cocoa_camera_v2"
    attrs.pop("battery_life", None)
    attrs["health"] = {}
    attrs["settings"].pop("power_mode")
    camera = ring.get_device_by_api_id(cam_id)
    assert camera.operating_on_battery is True

    tracker = RingSnapshotTracker(ring, None)
    timestamps = mocker.patch.object(
        ring, "async_get_snapshot_timestamps", AsyncMock(return_value={cam_id: NOW})
    )
    mocker.patch.object(
        type(camera), "async_get_stored_snapshot", AsyncMock(return_value=JPEG)
    )

    def _asked() -> bool:
        return cam_id in {d.device_api_id for d in timestamps.call_args.args[0]}

    await tracker.async_poll()
    assert _asked()
    freezer.move_to(NOW + timedelta(seconds=3659))
    await tracker.async_poll()
    assert not _asked()
    freezer.move_to(NOW + timedelta(seconds=3660))
    await tracker.async_poll()
    assert _asked()


@pytest.mark.parametrize(
    ("power_mode", "present", "expected"),
    [
        (None, True, True),
        (None, False, False),
        (None, None, False),
        ("wired", True, False),
        ("solar", None, True),
    ],
)
def test_battery_of_an_unknown_model(ring, power_mode, present, expected):
    """A camera wrongly taken for a wired one would be asked every minute."""
    attrs = ring.devices_data["stickup_cams"][987654]
    attrs["kind"] = "a_future_camera"
    attrs["health"] = {"battery_present": present}
    attrs["settings"]["power_mode"] = power_mode
    camera = ring.get_device_by_api_id(987654)
    assert camera.operating_on_battery is expected


async def test_slow_older_image_does_not_replace_a_newer_one(ring, mocker):
    tracker = RingSnapshotTracker(ring, None)
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    release = asyncio.Event()

    async def _fetch(uuid: str) -> bytes:
        if uuid == "slow":
            await release.wait()
        return JPEG

    dev = ring.get_device_by_api_id(WIRED_CAM)
    mocker.patch.object(
        type(dev), "async_get_event_image", AsyncMock(side_effect=_fetch)
    )
    later = NOW + timedelta(seconds=3)
    tracker.handle_event(_event("slow", NOW, riid="r1"))
    tracker.handle_event(_event("fast", later, riid="r2"))
    async with asyncio.timeout(5):
        while tracker.event_image(WIRED_CAM) is None:  # noqa: ASYNC110
            await asyncio.sleep(0)
        release.set()
        await asyncio.gather(*tracker._downloads)
    assert tracker.event_image(WIRED_CAM).taken_at == later
    await tracker.stop()


async def test_recording_reply_without_a_url(ring, mocker):
    dev = ring.get_device_by_api_id(WIRED_CAM)
    mocker.patch.object(type(dev), "has_subscription", new=True)
    reply = mocker.Mock(status_code=200, json=dict)
    mocker.patch.object(ring, "async_query", AsyncMock(return_value=reply))
    assert await dev.async_recording_url(1) is None


async def _frame_tracker(ring, mocker) -> tuple[RingSnapshotTracker, AsyncMock]:
    """Return a running tracker and the mocked recording address request."""
    tracker = RingSnapshotTracker(ring, "ffmpeg")
    mocker.patch.object(tracker, "async_poll")
    await tracker.start()
    dev = ring.get_device_by_api_id(WIRED_CAM)
    url = mocker.patch.object(
        type(dev), "async_recording_url", AsyncMock(return_value="https://rec/1")
    )
    return tracker, url


async def _take(tracker: RingSnapshotTracker, *history: dict) -> None:
    """Feed a history response and wait for the download it starts."""
    tracker.handle_history(WIRED_CAM, list(history))
    async with asyncio.timeout(10):
        await asyncio.gather(*tracker._downloads)


def _pass_retry_interval(mocker, tracker: RingSnapshotTracker) -> None:
    later = time.monotonic() + tracker.DOWNLOAD_RETRY_INTERVAL + 1
    mocker.patch("ring_doorbell.snapshots.time.monotonic", return_value=later)


def _logged(caplog, level: int) -> list[str]:
    return [
        r.getMessage()
        for r in caplog.records
        if r.name == "ring_doorbell.snapshots" and r.levelno == level
    ]


def _stub_ffmpeg(mocker, script: str) -> None:
    """Run a Python script, given ffmpeg's arguments, in place of ffmpeg."""
    real = asyncio.create_subprocess_exec

    async def _exec(
        _binary: str, *args: str, **kwargs: Any
    ) -> asyncio.subprocess.Process:
        return await real(sys.executable, "-c", script, *args, **kwargs)

    mocker.patch("ring_doorbell.snapshots.asyncio.create_subprocess_exec", _exec)


def _unable(recording_id: int, reason: str) -> str:
    return f"Unable to take a frame of recording {recording_id} of Front: {reason}"


@pytest.mark.parametrize(
    ("url_result", "ffmpeg_error", "reason"),
    [
        (RingError("boom"), None, "boom"),
        ("https://rec/1", TimeoutError(), "ffmpeg did not finish in 30 seconds"),
        ("https://rec/1", "stub", "ffmpeg exited with 1: broken"),
    ],
    ids=["ring", "timeout", "ffmpeg"],
)
async def test_recording_failure_warns_once(
    ring, mocker, caplog, url_result, ffmpeg_error, reason
):
    caplog.set_level(logging.DEBUG, logger="ring_doorbell.snapshots")
    tracker, url = await _frame_tracker(ring, mocker)
    if isinstance(url_result, Exception):
        url.side_effect = url_result
    else:
        url.return_value = url_result
    if ffmpeg_error == "stub":
        _stub_ffmpeg(mocker, "import sys; sys.stderr.write('broken'); sys.exit(1)")
    elif ffmpeg_error:
        mocker.patch.object(
            tracker, "_async_ffmpeg", AsyncMock(side_effect=ffmpeg_error)
        )

    await _take(tracker, _recording(2, NOW))
    assert _logged(caplog, logging.WARNING) == [_unable(2, reason)]

    _pass_retry_interval(mocker, tracker)
    await _take(tracker, _recording(2, NOW))
    assert url.call_count == 2
    assert _logged(caplog, logging.WARNING) == [_unable(2, reason)]
    assert _unable(2, reason) in _logged(caplog, logging.DEBUG)
    await tracker.stop()


async def test_recording_failure_is_told_apart_by_cause_not_text(ring, mocker, caplog):
    tracker, url = await _frame_tracker(ring, mocker)
    url.side_effect = RingError("first")
    await _take(tracker, _recording(2, NOW))
    _pass_retry_interval(mocker, tracker)
    url.side_effect = RingError("second")
    await _take(tracker, _recording(2, NOW))
    assert _logged(caplog, logging.WARNING) == [_unable(2, "first")]
    await tracker.stop()


async def test_recording_failing_for_another_cause_warns_again(ring, mocker, caplog):
    tracker, url = await _frame_tracker(ring, mocker)
    _stub_ffmpeg(mocker, "import sys; sys.exit(1)")
    url.side_effect = RingError("boom")
    await _take(tracker, _recording(2, NOW))
    _pass_retry_interval(mocker, tracker)
    url.side_effect = None
    await _take(tracker, _recording(2, NOW))
    assert _logged(caplog, logging.WARNING) == [
        _unable(2, "boom"),
        _unable(2, "ffmpeg exited with 1"),
    ]
    await tracker.stop()


async def test_newer_recording_failing_warns_again(ring, mocker, caplog):
    tracker, url = await _frame_tracker(ring, mocker)
    url.side_effect = RingError("boom")
    await _take(tracker, _recording(2, NOW))
    await _take(tracker, _recording(3, NOW + timedelta(minutes=1)))
    assert _logged(caplog, logging.WARNING) == [
        _unable(2, "boom"),
        _unable(3, "boom"),
    ]
    await tracker.stop()


async def test_recording_frame_taken_after_a_failure(ring, mocker, caplog):
    caplog.set_level(logging.INFO, logger="ring_doorbell.snapshots")
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    url.side_effect = RingError("boom")
    await _take(tracker, _recording(2, NOW))
    _pass_retry_interval(mocker, tracker)
    url.side_effect = None
    await _take(tracker, _recording(2, NOW))
    assert tracker.image(WIRED_CAM, "recording").content == JPEG
    assert _logged(caplog, logging.INFO) == [
        "Took a frame of recording 2 of Front after an earlier failure"
    ]

    url.side_effect = RingError("boom")
    await _take(tracker, _recording(3, NOW + timedelta(minutes=1)))
    assert _logged(caplog, logging.WARNING)[-1] == _unable(3, "boom")
    assert len(_logged(caplog, logging.WARNING)) == 2
    assert tracker.image(WIRED_CAM, "recording").event_id == "2"
    await tracker.stop()


async def test_frame_of_another_recording_is_not_reported(ring, mocker, caplog):
    caplog.set_level(logging.INFO, logger="ring_doorbell.snapshots")
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    url.return_value = None
    await _take(tracker, _recording(2, NOW))
    url.return_value = "https://rec/3"
    await _take(tracker, _recording(3, NOW + timedelta(minutes=1)))
    assert tracker.image(WIRED_CAM, "recording").event_id == "3"
    assert _logged(caplog, logging.INFO) == []
    await tracker.stop()


async def test_ffmpeg_error_output_hides_the_video_address(ring, mocker, caplog):
    address = "https://video.example/clip.mp4?X-Signature=s3cr3tsignature&Expires=1"
    tracker, url = await _frame_tracker(ring, mocker)
    url.return_value = address
    _stub_ffmpeg(
        mocker,
        "import sys\n"
        "url = sys.argv[sys.argv.index('-i') + 1].encode()\n"
        "sys.stderr.buffer.write(b'\\xff ' + url + b' refused ' + "
        "url.replace(b'https', b'http') + b'\\n')\n"
        "sys.exit(3)",
    )
    await _take(tracker, _recording(2, NOW))
    assert _logged(caplog, logging.WARNING) == [
        _unable(2, "ffmpeg exited with 3: \ufffd <url> refused <url>")
    ]
    for part in ("video.example", "clip.mp4", "s3cr3t", "Expires"):
        assert part not in caplog.text
    await tracker.stop()


async def test_long_ffmpeg_error_output_hides_an_address_at_the_cut(
    ring, mocker, caplog
):
    tracker, url = await _frame_tracker(ring, mocker)
    url.return_value = "https://video.example/" + "s3cr3t" * 40
    _stub_ffmpeg(
        mocker,
        "import sys\n"
        "url = sys.argv[sys.argv.index('-i') + 1]\n"
        "sys.stderr.write('y' * 300 + ' ' + url + ' ' + 'x' * 400)\n"
        "sys.exit(1)",
    )
    await _take(tracker, _recording(2, NOW))
    kept = "y" * 93 + " <url> " + "x" * 400
    assert _logged(caplog, logging.WARNING) == [
        _unable(2, f"ffmpeg exited with 1: {kept}")
    ]
    assert "s3cr3t" not in caplog.text
    await tracker.stop()


async def test_recording_without_a_middle_frame_gives_its_first(ring, mocker, caplog):
    """The video can end long before its sound; the frame keeps its own time."""
    tracker, url = await _frame_tracker(ring, mocker)
    ffmpeg = mocker.patch.object(
        tracker,
        "_async_ffmpeg",
        AsyncMock(side_effect=[_FfmpegError("exited with 234"), JPEG]),
    )
    await _take(tracker, _recording(2, NOW))
    assert [call.args for call in ffmpeg.call_args_list] == [
        ("-ss", "10.000", "-i", "https://rec/1"),
        ("-i", "https://rec/1"),
    ]
    image = tracker.image(WIRED_CAM, "recording")
    assert (image.content, image.taken_at) == (JPEG, NOW)
    assert _logged(caplog, logging.WARNING) == []

    await _take(tracker, _recording(2, NOW))  # not taken again
    assert url.call_count == 1
    await tracker.stop()


async def test_first_frame_older_than_the_kept_one_is_taken_once(ring, mocker):
    """A recording that overlaps the one before it can start before its frame."""
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(
        tracker,
        "_async_ffmpeg",
        AsyncMock(side_effect=[JPEG, _FfmpegError("exited with 234"), JPEG]),
    )
    await _take(tracker, _recording(1, NOW))
    overlapping = _recording(2, NOW + timedelta(seconds=5))
    await _take(tracker, overlapping)
    await _take(tracker, overlapping)
    assert url.call_count == 2
    assert tracker.image(WIRED_CAM, "recording").event_id == "1"
    await tracker.stop()


async def test_recording_without_a_video_is_skipped(ring, mocker, caplog, freezer):
    """Ring gives some recordings it lists as ready no address, ever."""
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(RingDoorBell, "has_subscription", new=True)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    url.side_effect = {1: "https://rec/1", 2: None}.get
    changed: list[int] = []
    tracker.add_callback(changed.append)
    history = [_recording(2, NOW), _recording(1, NOW - timedelta(minutes=5))]

    # It ends 20 seconds after NOW, and may be unfinished for 5 minutes more
    freezer.move_to(NOW + timedelta(seconds=319))
    await _take(tracker, *history)
    assert not tracker.has_no_video(WIRED_CAM, 2)
    assert _logged(caplog, logging.WARNING) == []

    freezer.move_to(NOW + timedelta(seconds=320))
    _pass_retry_interval(mocker, tracker)
    await _take(tracker, *history)
    assert tracker.has_no_video(WIRED_CAM, 2)
    assert changed == [WIRED_CAM]
    skipped = "Ring has no video of recording 2 of Front, skipping it"
    assert _logged(caplog, logging.WARNING) == [skipped]

    # Not asked for again; the one before it is used
    await _take(tracker, *history)
    await _take(tracker, *history)
    assert [call.args for call in url.call_args_list] == [(2,), (2,), (1,)]
    assert tracker.image(WIRED_CAM, "recording").event_id == "1"
    assert not tracker.has_no_video(WIRED_CAM, 1)
    assert not tracker.has_no_video(BATTERY_CAM, 2)
    assert _logged(caplog, logging.WARNING) == [skipped]
    await tracker.stop()


async def test_skipped_recordings_go_with_their_camera(ring, mocker, freezer):
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(RingDoorBell, "has_subscription", new=True)
    freezer.move_to(NOW + timedelta(hours=1))
    url.return_value = None
    await _take(tracker, _recording(2, NOW))
    assert tracker.has_no_video(WIRED_CAM, 2)
    ring.devices_data.update({"doorbots": {}, "stickup_cams": {}})
    tracker._prune()
    assert not tracker.has_no_video(WIRED_CAM, 2)
    await tracker.stop()


async def test_late_video_is_used(ring, mocker, caplog, freezer):
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    freezer.move_to(NOW + timedelta(seconds=30))
    url.return_value = None
    await _take(tracker, _recording(2, NOW))
    url.return_value = "https://rec/2"
    _pass_retry_interval(mocker, tracker)
    await _take(tracker, _recording(2, NOW))
    assert tracker.image(WIRED_CAM, "recording").event_id == "2"
    assert _logged(caplog, logging.WARNING) == []
    await tracker.stop()


async def test_no_recording_is_skipped_without_a_subscription(ring, mocker):
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(RingDoorBell, "has_subscription", new=False)
    url.return_value = None
    await _take(tracker, _recording(2, NOW - timedelta(days=1)))
    url.assert_called_once_with(2)
    assert not tracker.has_no_video(WIRED_CAM, 2)
    await tracker.stop()


async def test_one_recording_at_a_time(ring, mocker):
    """An older recording that takes long cannot replace a newer one's frame."""
    tracker, url = await _frame_tracker(ring, mocker)
    done = asyncio.Event()

    async def _slow(*_args: str) -> bytes:
        await done.wait()
        return JPEG

    mocker.patch.object(tracker, "_async_ffmpeg", _slow)
    older, newer = _recording(1, NOW), _recording(2, NOW + timedelta(minutes=1))
    tracker.handle_history(WIRED_CAM, [older])
    tracker.handle_history(WIRED_CAM, [newer, older])
    done.set()
    await _take(tracker, newer, older)
    url.assert_called_once_with(1)
    await _take(tracker, newer, older)
    assert url.call_count == 2
    assert tracker.image(WIRED_CAM, "recording").event_id == "2"
    await tracker.stop()


async def test_newest_recording_is_the_one_with_the_newest_middle(ring, mocker):
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    await _take(
        tracker,
        _recording(2, NOW + timedelta(seconds=10), duration=10),
        _recording(1, NOW, duration=60),
    )
    url.assert_called_once_with(1)
    await tracker.stop()


async def test_frame_is_taken_again_for_a_camera_that_came_back(ring, mocker):
    tracker, url = await _frame_tracker(ring, mocker)
    mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    await _take(tracker, _recording(2, NOW))
    cameras = {f: ring.devices_data[f] for f in ("doorbots", "stickup_cams")}
    ring.devices_data.update({f: {} for f in cameras})
    tracker._prune()
    ring.devices_data.update(cameras)
    await _take(tracker, _recording(2, NOW))
    assert url.call_count == 2
    assert tracker.image(WIRED_CAM, "recording").event_id == "2"
    await tracker.stop()


async def test_recording_without_a_length_gives_its_first_frame(ring, mocker):
    tracker, _ = await _frame_tracker(ring, mocker)
    ffmpeg = mocker.patch.object(tracker, "_async_ffmpeg", AsyncMock(return_value=JPEG))
    await _take(tracker, _recording(2, NOW, duration=0))
    assert [call.args for call in ffmpeg.call_args_list] == [("-i", "https://rec/1")]
    assert tracker.image(WIRED_CAM, "recording").taken_at == NOW
    await tracker.stop()


async def test_recording_without_any_frame_is_given_up(ring, mocker, caplog):
    tracker, _ = await _frame_tracker(ring, mocker)
    ffmpeg = mocker.patch.object(
        tracker, "_async_ffmpeg", AsyncMock(side_effect=_FfmpegError("exited with 234"))
    )
    await _take(tracker, _recording(2, NOW))
    assert ffmpeg.call_count == 2
    assert _logged(caplog, logging.WARNING) == [_unable(2, "ffmpeg exited with 234")]
    await tracker.stop()


async def test_slow_recording_is_not_tried_at_its_start(ring, mocker):
    tracker, _ = await _frame_tracker(ring, mocker)
    ffmpeg = mocker.patch.object(
        tracker, "_async_ffmpeg", AsyncMock(side_effect=TimeoutError)
    )
    await _take(tracker, _recording(2, NOW))
    assert ffmpeg.call_count == 1
    await tracker.stop()


async def test_ffmpeg_giving_nothing_warns(ring, mocker, caplog):
    tracker, _ = await _frame_tracker(ring, mocker)
    _stub_ffmpeg(mocker, "")
    await _take(tracker, _recording(2, NOW))
    assert _logged(caplog, logging.WARNING) == [_unable(2, "ffmpeg exited with 0")]
    await tracker.stop()


async def test_no_frame_warning_without_camera_or_ffmpeg(ring, mocker, caplog):
    tracker, url = await _frame_tracker(ring, mocker)
    ring.video_devices()

    async def _remove(_recording_id: int) -> None:
        for family in ("doorbots", "stickup_cams"):
            ring.devices_data[family].pop(WIRED_CAM, None)

    # Removed while Ring is being asked
    url.side_effect = _remove
    await _take(tracker, _recording(2, NOW))
    await _take(tracker, _recording(3, NOW))  # removed before the download
    assert _logged(caplog, logging.WARNING) == []
    await tracker.stop()


async def test_missing_ffmpeg_gives_no_frame_warning(ring, mocker, caplog):
    tracker, _ = await _frame_tracker(ring, mocker)
    mocker.patch(
        "ring_doorbell.snapshots.asyncio.create_subprocess_exec",
        AsyncMock(side_effect=FileNotFoundError("gone")),
    )
    await _take(tracker, _recording(2, NOW))
    warnings = _logged(caplog, logging.WARNING)
    assert len(warnings) == 1
    assert warnings[0].startswith("Unable to run ffmpeg")
    await tracker.stop()


async def test_stopped_frame_download_logs_nothing(ring, mocker, caplog):
    tracker, url = await _frame_tracker(ring, mocker)

    async def _wait(_recording_id: int) -> None:
        await asyncio.Event().wait()

    url.side_effect = _wait
    tracker.handle_history(WIRED_CAM, [_recording(2, NOW)])
    await _settle()
    assert url.call_count == 1
    await tracker.stop()
    assert _logged(caplog, logging.WARNING) == []


async def test_undecodable_h264_image_gives_no_warning(ring, mocker, caplog):
    tracker, _ = await _frame_tracker(ring, mocker)
    _stub_ffmpeg(mocker, "import sys; sys.stdin.buffer.read(); sys.exit(1)")
    assert await tracker._async_image(H264, NOW, "event") is None
    assert _logged(caplog, logging.WARNING) == []
    await tracker.stop()
