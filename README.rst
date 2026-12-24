=====================
Python Ring Door Bell
=====================

.. image:: https://badge.fury.io/py/ring-doorbell.svg
    :alt: PyPI Version
    :target: https://badge.fury.io/py/ring-doorbell

.. image:: https://github.com/python-ring-doorbell/python-ring-doorbell/actions/workflows/ci.yml/badge.svg?branch=master
    :alt: Build Status
    :target: https://github.com/python-ring-doorbell/python-ring-doorbell/actions/workflows/ci.yml?branch=master

.. image:: https://coveralls.io/repos/github/python-ring-doorbell/python-ring-doorbell/badge.svg?branch=master
    :alt: Coverage
    :target: https://coveralls.io/github/python-ring-doorbell/python-ring-doorbell?branch=master

.. image:: https://readthedocs.org/projects/python-ring-doorbell/badge/?version=latest
    :alt: Documentation Status
    :target: https://python-ring-doorbell.readthedocs.io/?badge=latest

.. image:: https://img.shields.io/pypi/pyversions/ring-doorbell.svg
    :alt: Py Versions
    :target: https://pypi.python.org/pypi/ring-doorbell


Python Ring Door Bell is a library written for Python that exposes the Ring.com devices as Python objects.

There is also a command line interface that is work in progress. `Contributors welcome <https://python-ring-doorbell.readthedocs.io/latest/contributing.html>`_.

*Currently Ring.com does not provide an official API. The results of this project are merely from reverse engineering.*

Documentation: `http://python-ring-doorbell.readthedocs.io/ <http://python-ring-doorbell.readthedocs.io/>`_


Installation
------------

.. code-block:: bash

    # Installing from PyPi
    $ pip install ring_doorbell

    # Installing latest development
    $ pip install \
        git+https://github.com/python-ring-doorbell/python-ring-doorbell@master


Using the CLI
-------------

The CLI is work in progress and currently has the following commands:

1.  Show your devices::

    $ ring-doorbell

    Or::

    $ ring-doorbell show

#.  List your device names (with device kind)::

    $ ring-doorbell list

#.  Either count or download your vidoes or both::

    $ ring-doorbell videos --count --download-all

#.  Enable disable motion detection::

    $ ring-doorbell motion-detection --device-name "DEVICENAME" --on
    $ ring-doorbell motion-detection --device-name "DEVICENAME" --off

#.  Listen for push notifications like the ones sent to your phone::

    $ ring-doorbell listen

#.  List your ring groups::

    $ ring-doorbell groups

#.  Show your ding history::

    $ ring-doorbell history --device-name "Front Door"

#.  Show your currently active dings::

    $ ring-doorbell dings

#.  See or manage your doorbell in-home chime settings::

    $ ring-doorbell in-home-chime --device-name "Front Door"
    $ ring-doorbell in-home-chime --device-name "Front Door" type Mechanical
    $ ring-doorbell in-home-chime --device-name "Front Door" enabled True
    $ ring-doorbell in-home-chime --device-name "Front Door" duration 5

#.  Query a ring api url directly::

    $ ring-doorbell raw-query --url /clients_api/dings/active

#.  Run ``ring-doorbell --help`` or ``ring-doorbell <command> --help`` for full options

Using the API
-------------

The API has an async interface and a sync interface.  All api calls starting `async` are
asynchronous.  This is the preferred method of interacting with the ring api and the sync
versions are maintained for backwards compatability.

*You cannot call sync api functions from inside a running event loop.*

Initializing your Ring object
+++++++++++++++++++++++++++++

This code example is in the `test.py <https://github.com/python-ring-doorbell/python-ring-doorbell/blob/master/test.py>`_ file.
For the deprecated sync example see `test_sync.py <https://github.com/python-ring-doorbell/python-ring-doorbell/blob/master/test_sync.py>`_.

.. code-block:: python

    import getpass
    import asyncio
    import json
    from pathlib import Path

    from ring_doorbell import Auth, AuthenticationError, Requires2FAError, Ring

    user_agent = "YourProjectName-1.0"  # Change this
    cache_file = Path(user_agent + ".token.cache")


    def token_updated(token):
        cache_file.write_text(json.dumps(token))


    def otp_callback():
        auth_code = input("2FA code: ")
        return auth_code


    async def do_auth():
        username = input("Username: ")
        password = getpass.getpass("Password: ")
        auth = Auth(user_agent, None, token_updated)
        try:
            await auth.async_fetch_token(username, password)
        except Requires2FAError:
            await auth.async_fetch_token(username, password, otp_callback())
        return auth


    async def main():
        if cache_file.is_file():  # auth token is cached
            auth = Auth(user_agent, json.loads(cache_file.read_text()), token_updated)
            ring = Ring(auth)
            try:
                await ring.async_create_session()  # auth token still valid
            except AuthenticationError:  # auth token has expired
                auth = await do_auth()
        else:
            auth = await do_auth()  # Get new auth token
            ring = Ring(auth)

        await ring.async_update_data()

        devices = ring.devices()
        pprint(devices.all_devices)
        await auth.async_close()


    if __name__ == "__main__":
        asyncio.run(main())

Live View device discovery
++++++++++++++++++++++++++

Use ``ring.devices().live_view_devices`` to enumerate cameras, doorbells and
video intercoms. Use ``get_live_view_device(device_api_id)`` on ``ring.devices()``
to look up a device by its Ring ID. For recorded video, use ``video_devices``
to enumerate cameras and doorbells.

Event Listener
++++++++++++++

.. code-block:: python

    event_listener = RingEventListener(ring, credentials, credentials_updated_callback)
    event_listener.add_notification_callback(_event_handler(ring).on_event)
    await event_listener.start()

``start`` waits up to ``timeout`` seconds (10 by default) for the first attempt
to connect. It returns true once the listener has registered, subscribed and
launched the push client, and false if the attempt failed or is still running.
It does not raise when connecting fails: the listener retries in the background,
from 30 seconds up to 30 minutes apart, and replaces a push connection that dies.

The ``started`` property means the listener is running. ``connected`` means it is
also logged in and subscribed, which can be a moment after ``start`` returns.
A connection that drops and returns within a minute counts as connected
throughout; recovery starts at once all the same.
``add_connection_callback(callback)`` calls ``callback(connected)`` on every
change of ``connected``. It returns a function that removes the callback, and the
callback stays registered across a restart.

Call ``await event_listener.stop()`` at shutdown. This also clears the
notification callbacks.

Native event metadata
~~~~~~~~~~~~~~~~~~~~~

Push notifications say what Ring detected. Each push is one detection, and these
``RingEvent`` fields describe it:

* ``state``: for motion, ``human``, ``vehicle``, ``package_delivery`` or
  ``other_motion`` for anything else. The ``KIND_MOTION_*`` constants in
  ``ring_doorbell.const`` hold these values.
* ``detection_type``: Ring's own detection label, passed through unchanged,
  including labels the library does not know.
* ``id``: the ding, as text.
* ``riid``: the detection. One ding can hold several, for example a person and
  then a package, each in its own push with its own ``riid``.
* ``description``: the notification text, whether it is Ring's generic message
  or an AI description of the clip.
* ``description_provider``: the provider reported by Ring, or ``None``. The text
  is an AI description when one of its comma-separated parts is ``llm``, which
  ``ring_doorbell.util.is_ai_description()`` checks.
* ``image_uuid`` and ``image_taken_at``: the image attached to the notification
  and when it was taken, in epoch seconds. Ring expires the image within
  minutes.

Any of ``detection_type``, ``riid``, ``description``, ``description_provider``
and the image fields is ``None`` when Ring does not send it. Older style
notifications have no provider, and their ``image_taken_at`` is the time of the
ding. The library does not generate descriptions or infer delivery carriers from
text. Availability depends on Ring's device, account settings, subscription and
notification delivery.

Ring may first send a generic notification and later repeat the same detection
with an AI description. Notification callbacks receive the repeat with
``is_update=True`` and the same ``get_key()`` and ``riid``. Another detection of
the same ding has a different ``riid`` and is not an update.

``ring.active_alerts()`` returns one alert per device, ding and kind, holding the
latest detection. A repeat of that detection keeps the earlier
``detection_type`` and image if it lacks them, and the earlier description if
that was an AI description and the repeat is not, or if the repeat has no text.
Nothing is carried over from one detection to another, and a late repeat of an
earlier detection does not replace a later one.

.. code-block:: python

    from ring_doorbell.util import is_ai_description

    def on_event(event):
        if event.description and is_ai_description(event.description_provider):
            save_ai_description(event.get_key(), event.riid, event.description)
        if not event.is_update:
            handle_new_detection(event)

The description, its provider and ``detection_type`` are left out of the event's
default representation to avoid logging private text implicitly. Access the
fields explicitly. Debug logging does show the raw push, including its text.
These fields come from received push notifications; the library does not fetch
historical AI descriptions. ``async_history(detection_type=...)`` filters history
by any detection in a ding.

Ring's notices about a camera itself arrive as events of ``kind``
``device_alert``. Their ``state`` is ``power_lost`` or ``low_battery``; a notice
the library does not know yet is still delivered, with its name in lower case,
for example ``device_switched_to_full_power_mode``. ``description`` holds Ring's
text, and ``battery_level`` the battery percentage when Ring sends it. Ring sends
each notice twice, and the second one is marked ``is_update``.

Camera images
+++++++++++++

``RingSnapshotTracker`` keeps the newest image of each camera in memory, without
waking battery cameras to get it.

.. code-block:: python

    from ring_doorbell import RingSnapshotTracker

    def on_image(device_api_id):
        image = tracker.latest_image(device_api_id)
        if image:
            print(image.source, image.taken_at, image.content_type)

    tracker = RingSnapshotTracker(ring)
    remove_callback = tracker.add_callback(on_image)
    await tracker.start()  # or start(devices=[camera, ...])
    ...
    await tracker.stop()

It collects images from three places:

* Snapshot Capture. Snapshot times are polled once a minute, and each new
  snapshot is downloaded. A battery camera, solar included, is asked only once
  its next snapshot is due, because asking makes Ring take a new one. A battery
  camera with no snapshot yet, or an overdue one, is asked every minute. A camera
  with Snapshot Capture off is never asked.
* Notifications. The image attached to a motion or ding notification is
  downloaded as it arrives. This needs a running event listener.
* Recordings. The middle frame of the newest ready recording is taken with ffmpeg.
  This needs a subscription. Ring lists a few recordings as ready that have no
  video; those are skipped once they are five minutes old, and
  ``has_no_video(device_api_id, recording_id)`` returns ``True`` for them. They
  are found while taking frames, so not without ffmpeg.

The tracker does not update devices or history itself. Keep calling
``ring.async_update_devices()``, which tells it each camera's power mode and
Snapshot Capture settings, and ``async_history()`` on each camera, where it finds
new recordings.

ffmpeg is used for recordings and for notification images that Ring sends as a
raw H.264 frame. ``RingSnapshotTracker(ring, ffmpeg_binary=None)`` does without
it: no frames are taken from recordings, and a raw frame is kept as it is, with
the content type ``video/h264``.

``latest_image(device_api_id)`` returns the newest ``RingImage`` of the camera,
or ``None``. Reading it makes no requests. ``add_callback(callback)`` calls
``callback(device_api_id)`` when a camera has a newer image or Snapshot Capture
time, or a recording turns out to have no video, and returns a function that
removes the callback. ``stop`` keeps the
images already held.

On a doorbell or camera, ``async_get_latest_snapshot()`` returns the image and
its time from the running tracker, and only reads it. ``async_take_snapshot()``
is different: it asks Ring for a fresh image, which wakes a battery camera.

Listing devices linked to your account
++++++++++++++++++++++++++++++++++++++
.. code-block:: python

    # All devices
    devices = ring.devices()
    {'chimes': [<RingChime: Downstairs>],
    'doorbots': [<RingDoorBell: Front Door>]}

    # All doorbells
    doorbells = devices['doorbots']
    [<RingDoorBell: Front Door>]

    # All chimes
    chimes = devices['chimes']
    [<RingChime: Downstairs>]

    # All stickup cams
    stickup_cams = devices['stickup_cams']
    [<RingStickUpCam: Driveway>]

Playing with the attributes and functions
+++++++++++++++++++++++++++++++++++++++++
.. code-block:: python

    devices = ring.devices()
    for dev in list(devices['stickup_cams'] + devices['chimes'] + devices['doorbots']):
        await dev.async_update_health_data()
        print('Address:    %s' % dev.address)
        print('Family:     %s' % dev.family)
        print('ID:         %s' % dev.id)
        print('Name:       %s' % dev.name)
        print('Timezone:   %s' % dev.timezone)
        print('Wifi Name:  %s' % dev.wifi_name)
        print('Wifi RSSI:  %s' % dev.wifi_signal_strength)

        # setting dev volume
        print('Volume:     %s' % dev.volume)
        await dev.async_set_volume(5)
        print('Volume:     %s' % dev.volume)

        # play dev test shound
        if dev.family == 'chimes':
            await dev.async_test_sound(kind = 'ding')
            await dev.async_test_sound(kind = 'motion')

        # turn on lights on floodlight cam
        if dev.family == 'stickup_cams' and dev.lights:
            await dev.async_lights('on')


Showing door bell events
++++++++++++++++++++++++
.. code-block:: python

    devices = ring.devices()
    for doorbell in devices['doorbots']:

        # listing the last 15 events of any kind
        for event in await doorbell.async_history(limit=15):
            print('ID:       %s' % event['id'])
            print('Kind:     %s' % event['kind'])
            print('Answered: %s' % event['answered'])
            print('When:     %s' % event['created_at'])
            print('--' * 50)

        # get a event list only the triggered by motion
        events = await doorbell.async_history(kind='motion')


Downloading the last video triggered by a ding or motion event
++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++++
.. code-block:: python

    devices = ring.devices()
    doorbell = devices['doorbots'][0]
    await doorbell.async_recording_download(
        await doorbell.async_history(limit=100, kind='ding')[0]['id'],
                         filename='last_ding.mp4',
                         override=True)


Displaying the last video capture URL
+++++++++++++++++++++++++++++++++++++
.. code-block:: python

    print(await doorbell.async_recording_url(await doorbell.async_last_recording_id()))
    'https://ring-transcoded-videos.s3.amazonaws.com/99999999.mp4?X-Amz-Expires=3600&X-Amz-Date=20170313T232537Z&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=TOKEN_SECRET/us-east-1/s3/aws4_request&X-Amz-SignedHeaders=host&X-Amz-Signature=secret'

Controlling a Light Group
+++++++++++++++++++++++++
.. code-block:: python

    groups = ring.groups()
    group = groups['the-group-you-want']

    print(group.lights)
    # Prints True if lights are on, False if off

    # Turn on lights indefinitely
    await group.async_set_lights(True)

    # Turn off lights
    await group.async_set_lights(False)

    # Turn on lights for 30 seconds
    await group.async_set_lights(True, 30)

How to contribute
-----------------
See our `Contributing Page <https://python-ring-doorbell.readthedocs.io/latest/contributing.html>`_.


Credits && Thanks
-----------------

* This project was inspired and based on https://github.com/jeroenmoors/php-ring-api. Many thanks @jeroenmoors.
* A guy named MadBagger at Prism19 for his initial research (http://www.prism19.com/doorbot/second-pass-and-comm-reversing/)
* The creators of mitmproxy (https://mitmproxy.org/) great http and https traffic inspector
* @mfussenegger for his post on mitmproxy and virtualbox https://zignar.net/2015/12/31/sniffing-vbox-traffic-mitmproxy/
* To the project http://www.android-x86.org/ which allowed me to install Android on KVM.
* Many thanks to Carles Pina I Estany <carles@pina.cat> for creating the python-ring-doorbell Debian Package (https://tracker.debian.org/pkg/python-ring-doorbell).
