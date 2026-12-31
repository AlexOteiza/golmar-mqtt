"""Tests for switching the active portal camera."""

import asyncio
import unittest
from unittest.mock import Mock, patch

from golmar.live import LiveError
from golmar.live_server import LiveServer


class FakeSession:
    summary = {}
    startup = {}

    def __init__(self):
        self.stopped = asyncio.Event()

    async def run(self):
        await self.stopped.wait()
        return "closed"

    def hold(self):
        pass

    def stop(self):
        self.stopped.set()


class CameraSelectionTest(unittest.IsolatedAsyncioTestCase):
    async def test_switch_immediately_closes_old_viewers(self):
        async def open_session(handler, channel):
            return FakeSession()

        server = LiveServer(open_session)
        server._server = Mock()
        server.select_channel(1)
        feed = await server.join(1)
        await asyncio.sleep(0)
        server._streaming = True
        feed.put_nowait("old frame")
        server.select_channel(3)
        self.assertIsNone(feed.get_nowait())
        self.assertFalse(server.streaming(1))
        self.assertIsNone(await server.join(1))
        await server.stop()

    async def test_startup_retries_without_dropping_viewer(self):
        attempts = 0

        async def open_session(handler, channel):
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise LiveError("Temporary failure")
            return FakeSession()

        server = LiveServer(open_session)
        server._server = Mock()
        server.select_channel(1)
        with patch("golmar.live_server.RETRY_DELAY", 0.01):
            feed = await server.join(1)
            await asyncio.sleep(0.05)
        self.assertEqual(attempts, 2)
        self.assertIn(feed, server._viewers)
        await server.stop()

    async def test_switch_rejects_old_channel_and_starts_new_one(self):
        async def open_session(handler, channel):
            return FakeSession()

        server = LiveServer(open_session)
        server._server = Mock()
        server.select_channel(1)
        first = await server.join(1)
        self.assertIsNotNone(first)
        await asyncio.sleep(0)
        server.select_channel(3)
        self.assertIsNone(await server.join(1))
        second = await asyncio.wait_for(server.join(3), timeout=5)
        self.assertIsNotNone(second)
        self.assertIsNone(await server.join(1))
        await server.stop()

    async def test_switch_before_session_starts(self):
        async def open_session(handler, channel):
            return FakeSession()

        server = LiveServer(open_session)
        server._server = Mock()
        server.select_channel(1)
        await server.join(1)
        server.select_channel(3)
        second = await asyncio.wait_for(server.join(3), timeout=5)
        self.assertIsNotNone(second)
        await server.stop()
