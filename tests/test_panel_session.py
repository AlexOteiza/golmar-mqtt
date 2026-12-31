"""End-to-end video session tests against a local fake monitor."""

import asyncio
import unittest
from unittest.mock import patch

import fake_panel
from bridge import Bridge
from golmar import live, live_server, quii
from golmar.link import LinkKeeper


class PanelSessionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.panel = await fake_panel.FakePanel().start()
        self.addCleanup(self.panel.close)
        self.opened = []

        async def connect():
            self.opened.append(fake_panel.FakeLink(self.panel))
            return self.opened[-1]

        self.links = LinkKeeper(connect, "test0123456789")

        async def open_session(handler, channel):
            return live.PanelSession(
                links=self.links, device_uid="test0123456789", panel_host="127.0.0.1",
                credentials=fake_panel.credentials(), on_frame=handler, channel=channel)

        async def no_public_address(_session):
            return None

        for item in (patch.object(live.PanelSession, "_public_address", no_public_address),
                     patch.object(quii, "SWITCH_PAUSE", 0.1),
                     patch.object(live, "RESUME_TIMEOUT", 0.5),
                     patch.object(live_server, "LINGER", 0.1),
                     patch.object(live_server, "REOPEN_DELAY", 0.05),
                     patch.object(live_server, "RETRY_DELAY", 0.1)):
            item.start()
            self.addCleanup(item.stop)
        self.server = live_server.LiveServer(open_session)
        self.server._server = unittest.mock.Mock()
        self.server.select_channel(1)
        self.addAsyncCleanup(self.server.stop)

    async def first_picture(self, feed):
        media = await asyncio.wait_for(feed.get(), 5)
        return media.payload[-1]

    async def wait_until(self, condition):
        async with asyncio.timeout(5):
            while not condition():
                await asyncio.sleep(0.02)

    async def test_switch_reuses_the_panel_connection(self):
        self.assertEqual(await self.first_picture(await self.server.join(1)), 1)
        self.server.select_channel(3)
        self.assertTrue(self.server.held)
        await self.wait_until(lambda: self.panel.stopped == 1)
        await asyncio.sleep(0.2)
        self.assertEqual(self.panel.played, [1])
        self.assertIsNone(await self.server.join(1))
        self.assertEqual(await self.first_picture(await self.server.join(3)), 3)
        self.assertEqual(self.panel.played, [1, 3])
        self.assertEqual(len(self.panel.links), 1)

    async def test_lost_held_connection_starts_a_new_one(self):
        await self.first_picture(await self.server.join(1))
        self.server.select_channel(3)
        self.panel.silent = True
        feed = await self.server.join(3)
        await asyncio.sleep(0.3)
        self.panel.links.clear()
        await self.wait_until(lambda: self.server._session is None or not self.server._session._resumed)
        self.panel.silent = False
        self.assertEqual(await self.first_picture(feed), 3)

    async def test_unused_hold_closes_the_session(self):
        with patch.object(live_server, "HOLD", 0.2):
            await self.first_picture(await self.server.join(1))
            self.server.select_channel(3)
            await self.wait_until(lambda: not self.server.active)
        self.assertFalse(self.server.held)
        self.assertEqual(self.server.last["reason"], "closed")

    async def test_reopening_soon_reuses_the_panel_connection(self):
        feed = await self.server.join(1)
        await self.first_picture(feed)
        self.server.leave(feed)
        await self.wait_until(lambda: self.panel.stopped == 1)
        self.assertTrue(self.server.held)
        self.assertEqual(await self.first_picture(await self.server.join(1)), 1)
        self.assertEqual(self.panel.played, [1, 1])
        self.assertEqual(len(self.panel.links), 1)

    async def test_busy_monitor_is_reported_without_a_retry(self):
        self.panel.hang_up = 1
        with patch.object(live_server, "BUSY_SHOWN", 0.3):
            self.assertIsNone(await asyncio.wait_for((await self.server.join(1)).get(), 5))
            self.assertTrue(self.server.busy)
            self.assertEqual(self.server.last["reason"], "Device busy")
            self.assertEqual(self.server.last["hang_up"], 1)
            self.assertEqual(self.panel.played, [1])
            await self.wait_until(lambda: not self.server.busy)

    async def test_request_after_a_busy_monitor_plays(self):
        self.panel.hang_up = 3
        await asyncio.wait_for((await self.server.join(1)).get(), 5)
        self.assertTrue(self.server.busy)
        self.panel.hang_up = None
        self.assertEqual(await self.first_picture(await self.server.join(1)), 1)
        self.assertFalse(self.server.busy)

    async def test_view_ended_because_the_monitor_is_needed(self):
        await self.first_picture(await self.server.join(1))
        link = next(iter(self.panel.links.values()))
        self.panel.end_view(link, next(iter(link["views"])), 1)
        await self.wait_until(lambda: not self.server.active)
        self.assertTrue(self.server.busy)
        self.assertEqual(self.server.last["reason"], "Device busy")

    async def test_other_hang_up_reasons_are_not_busy(self):
        self.panel.hang_up = 0
        await asyncio.wait_for((await self.server.join(1)).get(), 5)
        await self.wait_until(lambda: not self.server.active)
        self.assertFalse(self.server.busy)
        self.assertEqual(self.server.last["reason"], "Disconnected by the monitor")
        self.assertEqual(self.panel.played, [1, 1])

    async def test_video_sensor_shows_busy(self):
        bridge = Bridge.__new__(Bridge)
        bridge.channels, bridge.server, shown = [1, 3], self.server, {}
        bridge.state = shown.__setitem__
        self.server._on_change = bridge.video_changed
        self.panel.hang_up = 1
        await asyncio.wait_for((await self.server.join(1)).get(), 5)
        self.assertEqual((shown["video"], shown["video_result"]), ("busy", "Device busy"))

    async def test_signed_in_connection_serves_the_next_video(self):
        hold = patch.object(live_server, "HOLD", 0.1)
        hold.start()
        self.addCleanup(hold.stop)
        feed = await self.server.join(1)
        await self.first_picture(feed)
        self.server.leave(feed)
        await self.wait_until(lambda: not self.server.active)
        await self.first_picture(await self.server.join(1))
        self.assertEqual(len(self.opened), 1)
        self.assertTrue(self.server._session.startup["warm"])


class LinkKeeperTest(unittest.IsolatedAsyncioTestCase):
    async def test_replaces_a_discarded_connection(self):
        links = []

        async def connect():
            links.append(fake_panel.FakeLink(None))
            return links[-1]

        keeper = LinkKeeper(connect, "test")
        first = await keeper.get()
        self.assertIs(await keeper.get(), first)
        keeper.discard(first)
        self.assertIsNot(await keeper.get(), first)
        self.assertEqual([link.registered for link in links], [1, 1])

    async def test_cancelled_viewer_leaves_the_connection_ready(self):
        release = asyncio.Event()

        async def connect():
            await release.wait()
            return fake_panel.FakeLink(None)

        keeper = LinkKeeper(connect, "test")
        viewer = asyncio.create_task(keeper.get())
        await asyncio.sleep(0)
        viewer.cancel()
        await asyncio.gather(viewer, return_exceptions=True)
        release.set()
        await keeper.get()
        self.assertTrue(keeper.ready)

    async def test_failures_back_off(self):
        async def connect():
            raise OSError

        pauses = []

        async def sleep(delay):
            pauses.append(delay)
            if len(pauses) == 6:
                raise asyncio.CancelledError

        with patch("golmar.link.asyncio.sleep", sleep):
            with self.assertRaises(asyncio.CancelledError):
                await LinkKeeper(connect, "test").run()
        self.assertEqual(pauses, [30, 60, 120, 240, 480, 600])
