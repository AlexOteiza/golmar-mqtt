"""Keep one registered UST connection ready between video sessions."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Awaitable, Callable

import aiohttp

from .ust import UstLink

_LOGGER = logging.getLogger(__name__)

CHECK_EVERY = 30.0
RETRY_MAX = 600.0
HEALTHY = 300.0


class LinkError(Exception):
    pass


class LinkKeeper:

    def __init__(self, connect: Callable[[], Awaitable[UstLink]], device_uid: str) -> None:
        self._connect = connect
        self._device_uid = device_uid
        self._link: UstLink | None = None
        self._opening: asyncio.Task[UstLink] | None = None
        self._opened_at = 0.0

    @property
    def ready(self) -> bool:
        return self._link is not None and self._link.alive

    @property
    def used_elsewhere(self) -> bool:
        return self.ready and self._link.used_elsewhere

    async def get(self) -> UstLink:
        """Return the open connection, or open one that outlives a cancelled viewer."""
        if self.ready:
            return self._link
        if self._opening is None or self._opening.done():
            self._opening = asyncio.create_task(self._open(), name="golmar_link")
            self._opening.add_done_callback(lambda task: task.cancelled() or task.exception())
        return await asyncio.shield(self._opening)

    async def _open(self) -> UstLink:
        old, self._link = self._link, None
        if old is not None:
            await asyncio.to_thread(old.close)
        try:
            link = await self._connect()
        except (OSError, RuntimeError, ValueError, KeyError, asyncio.TimeoutError,
                aiohttp.ClientError) as err:
            raise LinkError(f"Cannot connect to UST: {type(err).__name__}") from err
        link.register(self._device_uid)
        self._link = link
        self._opened_at = time.monotonic()
        return link

    def discard(self, link: UstLink) -> None:
        """Replace a connection that stopped answering on the next request."""
        link.alive = False

    async def run(self) -> None:
        """Reopen a lost connection, backing off while it keeps failing."""
        delay = CHECK_EVERY
        while True:
            pause = CHECK_EVERY
            if not self.ready:
                try:
                    await self.get()
                except LinkError as err:
                    _LOGGER.warning("%s", err)
                pause, delay = delay, min(delay * 2, RETRY_MAX)
            elif time.monotonic() - self._opened_at >= HEALTHY:
                delay = CHECK_EVERY
            await asyncio.sleep(pause)

    async def close(self) -> None:
        if self._opening is not None and not self._opening.done():
            self._opening.cancel()
            await asyncio.gather(self._opening, return_exceptions=True)
        link, self._link = self._link, None
        if link is not None:
            await asyncio.to_thread(link.close)
