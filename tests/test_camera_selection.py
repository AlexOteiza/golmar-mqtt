"""Tests for switching the active portal camera."""

import asyncio
import unittest
from unittest.mock import Mock

from golmar.live_server import LiveServer


class FakeSession:
    summary = {}

    def __init__(self):
        self.stopped = asyncio.Event()

    async def run(self):
        await self.stopped.wait()
        return "closed"

    def stop(self):
        self.stopped.set()


class CameraSelectionTest(unittest.IsolatedAsyncioTestCase):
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
