"""Tests for video credential refresh during a temporary JUS outage."""

import asyncio
import time
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, patch

from bridge import Bridge
from golmar import jus, live


class VideoCredentialsTest(unittest.IsolatedAsyncioTestCase):
    def make_bridge(self, expires):
        bridge = Bridge.__new__(Bridge)
        bridge.media_credentials = live.MediaCredentials(b"k" * 32, "test", expires)
        bridge.media_credentials_at = time.monotonic() - 601
        bridge.media_retry_at = 0
        bridge.media_refresh_task = None
        bridge.uid = "test"
        bridge.links = None
        bridge.jus = AsyncMock()
        bridge.jus.async_get_media_credentials.side_effect = jus.JusUnavailable()
        return bridge

    async def test_valid_cache_survives_temporary_outage(self):
        bridge = self.make_bridge(datetime.now(timezone.utc) + timedelta(hours=1))
        with patch.object(live, "PanelSession") as session:
            await bridge.open_video(None, 1)
            await bridge.open_video(None, 1)
            await bridge.media_refresh_task
        self.assertEqual(bridge.jus.async_get_media_credentials.await_count, 1)
        self.assertIs(session.call_args.kwargs["credentials"], bridge.media_credentials)

    async def test_valid_cache_does_not_wait_for_refresh(self):
        bridge = self.make_bridge(datetime.now(timezone.utc) + timedelta(hours=1))
        ready = asyncio.Event()

        async def slow_refresh(_uid):
            await ready.wait()
            return live.MediaCredentials(b"n" * 32, "new")

        bridge.jus.async_get_media_credentials.side_effect = slow_refresh
        with patch.object(live, "PanelSession") as session:
            await asyncio.wait_for(bridge.open_video(None, 1), timeout=0.5)
        self.assertIs(session.call_args.kwargs["credentials"], bridge.media_credentials)
        ready.set()
        await bridge.media_refresh_task
        self.assertEqual(bridge.media_credentials.dynamic_password, "new")

    async def test_expired_cache_is_not_used(self):
        bridge = self.make_bridge(datetime.now(timezone.utc) - timedelta(seconds=1))
        with self.assertRaises(jus.JusUnavailable):
            await bridge.open_video(None, 1)

    async def test_expiry_before_issue_uses_the_bounded_lifetime(self):
        bridge = self.make_bridge(datetime.now(timezone.utc) - timedelta(hours=2))
        bridge.media_credentials_at = time.monotonic() - 60
        with patch.object(live, "PanelSession"):
            await bridge.open_video(None, 1)
        bridge.jus.async_get_media_credentials.assert_not_awaited()
        bridge.media_credentials_at = time.monotonic() - 1201
        with self.assertRaises(jus.JusUnavailable):
            await bridge.open_video(None, 1)

    async def test_unknown_expiry_is_bounded(self):
        bridge = self.make_bridge(None)
        bridge.media_credentials_at = time.monotonic() - 1201
        with self.assertRaises(jus.JusUnavailable):
            await bridge.open_video(None, 1)
