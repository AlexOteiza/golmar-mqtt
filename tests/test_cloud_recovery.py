"""Tests for recovering from cloud session, token and startup failures."""

import asyncio
import ssl
import time
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from aiohttp import web

import bridge
from golmar import jus, oauth


def token(name, expires_in):
    return oauth.TokenSet(name, name + "-refresh",
                          datetime.now(timezone.utc) + timedelta(seconds=expires_in), None)


class CloudSessionTest(unittest.IsolatedAsyncioTestCase):
    async def test_login_cookie_is_not_sent_again(self):
        cookies = []

        async def handler(request):
            cookies.append(request.headers.get("Cookie"))
            response = web.Response()
            response.set_cookie("jsessionid", "old")
            return response

        app = web.Application()
        app.router.add_get("/", handler)
        runner = web.AppRunner(app)
        await runner.setup()
        self.addAsyncCleanup(runner.cleanup)
        site = web.TCPSite(runner, "127.0.0.1", 0)
        await site.start()
        # The default jar ignores IP addresses, so the test needs a host name.
        url = f"http://localhost:{runner.addresses[0][1]}/"
        with patch.object(bridge.ust, "vendor_tls", ssl.create_default_context):
            async with bridge.cloud_session() as session:
                for _ in range(2):
                    async with session.get(url) as response:
                        self.assertIn("jsessionid", response.cookies)
        self.assertEqual(cookies, [None, None])


class TokenTest(unittest.IsolatedAsyncioTestCase):
    def make_bridge(self):
        item = bridge.Bridge.__new__(bridge.Bridge)
        item.account, item.password_hash = "account", "hash"
        item.token_lock = asyncio.Lock()
        item.token = token("old", 0)
        item.oauth = AsyncMock()
        item.oauth.login_with_hash.return_value = token("new", 3600)
        return item

    async def test_rejected_refresh_signs_in_again(self):
        for error in (oauth.CloudAuthError(), oauth.CloudError()):
            item = self.make_bridge()
            item.oauth.refresh.side_effect = error
            self.assertEqual(await item.access(), "new")
            item.oauth.login_with_hash.assert_awaited_once()

    async def test_unavailable_cloud_keeps_the_token(self):
        item = self.make_bridge()
        item.oauth.refresh.side_effect = oauth.CloudUnavailable()
        with self.assertRaises(oauth.CloudUnavailable):
            await item.access()
        item.oauth.login_with_hash.assert_not_awaited()
        self.assertEqual(item.token.access_token, "old")

    async def test_beat_wakes_up_for_token_renewal(self):
        item = self.make_bridge()
        item.token = token("soon", 5 * 60 + 40)
        self.assertAlmostEqual(item.beat_delay(), 40, delta=2)
        item.token = token("later", 3600)
        self.assertEqual(item.beat_delay(), bridge.BEAT_INTERVAL)


class StartupTest(unittest.IsolatedAsyncioTestCase):
    def make_bridge(self, *results):
        item = bridge.Bridge.__new__(bridge.Bridge)
        item.jus = SimpleNamespace(_async_device_fields=AsyncMock(side_effect=results))
        return item

    async def test_startup_waits_for_the_cloud(self):
        item = self.make_bridge(jus.JusUnavailable(), jus.JusUnavailable(), [{"id": "monitor"}])
        with patch.object(bridge, "STARTUP_RETRY", 0.01):
            self.assertEqual(await item.inventory(asyncio.Event()), [{"id": "monitor"}])

    async def test_rejected_credentials_are_not_retried(self):
        item = self.make_bridge(jus.JusAuthError(), [])
        with self.assertRaises(jus.JusAuthError):
            await item.inventory(asyncio.Event())
        self.assertEqual(item.jus._async_device_fields.await_count, 1)

    async def test_stop_interrupts_the_wait(self):
        item = self.make_bridge(jus.JusUnavailable())
        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(0.05, stop.set)
        self.assertIsNone(await asyncio.wait_for(item.inventory(stop), 2))


class PushTest(unittest.IsolatedAsyncioTestCase):
    async def reconnect_delay(self, connected_for):
        """Run one push session that ends for token renewal and return the pause."""
        item = bridge.Bridge.__new__(bridge.Bridge)
        item.loop = asyncio.get_running_loop()
        item.cid, item.uid, item.states = "client", "monitor", {}
        item.publish = Mock()
        item.access = AsyncMock(return_value="token")
        item.request = AsyncMock(return_value={"code": 0})
        item.token = Mock(needs_refresh=Mock(return_value=True))
        client = Mock()
        client.subscribe.side_effect = lambda _topics: client.on_subscribe(
            client, None, 1, [Mock(is_failure=False)], None)
        started = time.monotonic()
        clock = Mock(monotonic=Mock(side_effect=[started, started + connected_for]))
        pause = AsyncMock(side_effect=asyncio.CancelledError)
        with patch.object(bridge.mqtt, "Client", return_value=client), \
                patch.object(bridge.ssl, "create_default_context"), \
                patch.object(bridge.oauth, "jwt_claims", return_value={"qv-uid": "1"}), \
                patch.object(bridge, "time", clock), \
                patch.object(bridge.asyncio, "sleep", pause):
            with self.assertRaises(asyncio.CancelledError):
                await item.push()
        client.disconnect.assert_called_once()
        return pause.await_args.args[0]

    async def test_renewal_reconnects_at_once(self):
        self.assertEqual(await self.reconnect_delay(3300), 1)

    async def test_short_session_backs_off(self):
        self.assertEqual(await self.reconnect_delay(5), bridge.PUSH_RETRY)
