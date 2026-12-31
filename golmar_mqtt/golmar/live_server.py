"""Local RTSP and MPEG-TS server. Only a playback request starts a session."""

from __future__ import annotations

import asyncio
from async_timeout import timeout
import logging
import secrets
import time
from collections.abc import Awaitable, Callable
from typing import Any

from . import quii
from .jus import JusAuthError, JusError
from .live import FrameHandler, LiveError, PanelBusy, PanelSession
from .mpegts import FrameClock, TsMuxer
from .rtsp import Feed, Media, RtspConnection

_LOGGER = logging.getLogger(__name__)

LINGER = 5.0
HOLD = 20.0
REOPEN_DELAY = 1.0
STOP_TIMEOUT = 5.0
REQUEST_TIMEOUT = 5.0
RETRY_DELAY = 2.0
BUSY_SHOWN = 30.0
MAX_BACKLOG = 600

SessionFactory = Callable[[FrameHandler, int], Awaitable[PanelSession]]


class LiveServer:

    def __init__(
        self, open_session: SessionFactory, on_change: Callable[[], None] = lambda: None
    ) -> None:
        self._open_session = open_session
        self._on_change = on_change
        self._server: asyncio.Server | None = None
        self._tickets: dict[int, str] = {}
        self._blocked_until = 0.0
        self._channel = 0
        self._selected: int | None = None
        self._closing = False
        self._held = False
        self._views = 0
        self._requested_at = 0.0
        self._viewers: set[Feed] = set()
        self._talkers: set[Feed] = set()
        self._clients: set[asyncio.Task[Any]] = set()
        self._task: asyncio.Task[None] | None = None
        self._session: PanelSession | None = None
        self._linger: asyncio.TimerHandle | None = None
        self._busy: asyncio.TimerHandle | None = None
        self._muxer = TsMuxer()
        self._clock = FrameClock()
        self._group: list[Media] = []
        self.keyframes: dict[int, bytes] = {}
        self._streaming = False
        self.last: dict[str, Any] = {}

    @property
    def active(self) -> bool:
        return self._task is not None and not self._task.done()

    @property
    def held(self) -> bool:
        """The panel connection is waiting for another view, without video."""
        return self._held

    @property
    def busy(self) -> bool:
        """The monitor recently reported that it is in use."""
        return self._busy is not None

    def showing(self, channel: int) -> bool:
        return self.active and not self._held and self._channel == channel

    def streaming(self, channel: int) -> bool:
        return self._streaming and self._channel == channel

    def select_channel(self, channel: int) -> None:
        """Stop the current video when the user selects another channel."""
        self._selected = channel
        if not self.active or self._held or self._channel == channel:
            return
        self._cancel_linger()
        self._release_session()

    def _release_session(self) -> None:
        """Hold a connection that was showing video and stop any other session."""
        if self._streaming and self._session is not None and not self._closing:
            self._hold_session()
        else:
            self._stop_session()

    def _hold_session(self) -> None:
        """Keep the panel connection briefly so the next view starts sooner."""
        self._held = True
        self._streaming = False
        self._dismiss_viewers()
        self._session.hold()
        self._linger = asyncio.get_running_loop().call_later(HOLD, self._stop_session)
        self._on_change()

    async def listen(self, channels):
        self._tickets = {channel: f"door{channel}" for channel in channels}
        self._server = await asyncio.start_server(self._serve, "127.0.0.1", 19554)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            self._server = None
        if (task := self._task) is not None:
            self._stop_session()
            await asyncio.wait({task}, timeout=STOP_TIMEOUT)
            if not task.done():
                task.cancel()
                await asyncio.wait({task})
        for client in list(self._clients):
            client.cancel()
        await asyncio.gather(*self._clients, return_exceptions=True)
        self._cancel_linger()
        self._clear_busy()
        self._tickets.clear()

    def door(self, ticket: str) -> int | None:
        for channel, valid in self._tickets.items():
            if secrets.compare_digest(valid.encode(), ticket.encode()):
                return channel
        return None

    def refusal(self, ticket: str) -> str:
        return "404 Not Found"


    async def _serve(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        self._clients.add(task)
        try:
            async with timeout(REQUEST_TIMEOUT):
                request = await reader.readuntil(b"\r\n\r\n")
            line = request.split(b"\r\n", 1)[0]
            if line.endswith(b" RTSP/1.0"):
                await RtspConnection(self, reader, writer).serve(request)
                return
            target = line.split(b" ", 2)[1].decode("ascii", "replace")
            ticket = target.removeprefix("/").removesuffix(".ts")
            if (channel := self.door(ticket)) is not None:
                await self._watch(writer, channel)
            else:
                await self._refuse(writer, self.refusal(ticket))
        except (
            OSError, EOFError, IndexError, ValueError, asyncio.LimitOverrunError
        ) as err:
            _LOGGER.debug("Player disconnected: %s", err)
        finally:
            self._clients.discard(task)
            writer.close()

    @staticmethod
    async def _refuse(writer: asyncio.StreamWriter, status: str) -> None:
        head = f"HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        writer.write(head.encode())
        await writer.drain()

    async def _watch(self, writer: asyncio.StreamWriter, channel: int) -> None:
        if (feed := await self.join(channel)) is None:
            await self._refuse(writer, "503 Service Unavailable")
            return
        try:
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: video/mp2t\r\n"
                b"Cache-Control: no-store\r\nConnection: close\r\n"
                b"Transfer-Encoding: chunked\r\n\r\n"
            )
            while (media := await feed.get()) is not None:
                if media.ts:
                    writer.write(b"%x\r\n%b\r\n" % (len(media.ts), media.ts))
                    await writer.drain()
            writer.write(b"0\r\n\r\n")
            await writer.drain()
        finally:
            self.leave(feed)

    async def join(self, channel: int) -> Feed | None:
        while True:
            if self._server is None or self._selected not in (None, channel):
                return None
            if self._closing and self._task is not None:
                await asyncio.wait({self._task})
                continue
            if self.active and not self._held and channel != self._channel:
                return None
            delay = self._blocked_until - time.monotonic()
            if not self.active and 0 < delay <= RETRY_DELAY + 0.1 and self._selected == channel:
                await asyncio.sleep(delay)
                continue
            break
        self._cancel_linger()
        if not self.active:
            if time.monotonic() < self._blocked_until:
                return None
            self._begin_view(channel)
            self._task = asyncio.create_task(self._run(), name="golmar_live")
            self._task.add_done_callback(self._finish_cancelled_start)
            self._on_change()
        elif self._held:
            self._held = False
            self._begin_view(channel)
            self._session.switch(channel)
            self._on_change()
        feed: Feed = asyncio.Queue()
        for media in self._group:
            feed.put_nowait(media)
        self._viewers.add(feed)
        return feed

    def _begin_view(self, channel: int) -> None:
        self._channel = channel
        self._views += 1
        self._requested_at = time.monotonic()
        self._clear_busy()
        self._reset_picture()

    def _finish_cancelled_start(self, task: asyncio.Task) -> None:
        """Clean up if a session was cancelled before its coroutine started."""
        if self._task is task and task.done():
            self._task = None
            self._closing = self._held = False
            self._reset_picture()
            self._dismiss_viewers()
            self._on_change()

    def join_talk(self, channel: int) -> Feed | None:
        if not self.showing(channel) or self._closing:
            return None
        feed: Feed = asyncio.Queue()
        self._talkers.add(feed)
        return feed

    def leave(self, feed: Feed) -> None:
        self._talkers.discard(feed)
        self._viewers.discard(feed)
        if not self._viewers and self.active and self._linger is None:
            loop = asyncio.get_running_loop()
            self._linger = loop.call_later(LINGER, self._release_session)

    def say(self, channel: int, samples: bytes) -> None:
        if self._session is not None and self.streaming(channel):
            self._session.say(samples)

    def _cancel_linger(self) -> None:
        if self._linger is not None:
            self._linger.cancel()
            self._linger = None


    def _clear_busy(self) -> None:
        if self._busy is not None:
            self._busy.cancel()
            self._busy = None

    def _busy_expired(self) -> None:
        self._clear_busy()
        self._on_change()

    def _reset_picture(self) -> None:
        self._muxer, self._clock, self._group = TsMuxer(), FrameClock(), []
        self._streaming = False

    def _dismiss_viewers(self) -> None:
        for feed in self._viewers | self._talkers:
            while not feed.empty():
                feed.get_nowait()
            feed.put_nowait(None)
        self._viewers.clear()
        self._talkers.clear()

    def _stop_session(self) -> None:
        self._cancel_linger()
        connected = self._streaming or self._held
        self._held = False
        if self.active:
            self._closing = True
            self._blocked_until = time.monotonic() + REOPEN_DELAY
            self._streaming = False
            self._dismiss_viewers()
            self._on_change()
        if self._session is not None:
            self._session.stop()
            if self.active and not connected:
                self._task.cancel()
        elif self.active:
            self._task.cancel()

    async def _run(self) -> None:
        started = time.monotonic()
        frames = sounds = 0
        reason = "cancelled"

        def on_frame(frame: quii.Frame, now: float) -> None:
            nonlocal frames, sounds
            if self._closing or self._held:
                return
            if frame.is_video:
                frames += 1
                was_streaming = self._streaming
                self._show(frame, now)
                if not was_streaming and self._streaming:
                    _LOGGER.info("Door%d first video after %.1fs %s", self._channel,
                                 time.monotonic() - self._requested_at, self._session.startup)
            elif frame.is_audio:
                sounds += 1
                if self._group:
                    pts = self._clock.at(frame.stamp)
                    self._broadcast(Media(frame.payload, pts, is_audio=True))

        try:
            failures = 0
            while True:
                views = self._views
                try:
                    self._session = await self._open_session(on_frame, self._channel)
                    if self._closing:
                        return
                    reason = await self._session.run()
                    break
                except (LiveError, JusError) as err:
                    reused = self._views != views
                    failures = 1 if reused else failures + 1
                    if (self._closing or self._held or failures == 2
                            or isinstance(err, (JusAuthError, PanelBusy))):
                        raise
                    steps = self._session.startup if self._session is not None else {}
                    self._session = None
                    _LOGGER.warning("Door%d startup failed (%s); retrying %s", self._channel,
                                    str(err) if isinstance(err, LiveError) else type(err).__name__,
                                    steps)
                    await asyncio.sleep(0 if reused else RETRY_DELAY)
                    if self._closing:
                        return
        except LiveError as err:
            reason = str(err)
            _LOGGER.warning("Video session failed: %s", reason)
            if isinstance(err, PanelBusy) and not self._closing:
                self._busy = asyncio.get_running_loop().call_later(BUSY_SHOWN, self._busy_expired)
        except Exception as err:
            reason = type(err).__name__
            _LOGGER.warning("Video error: %s", reason)
        finally:
            summary = self._session.summary if self._session is not None else {}
            self.last = {
                "reason": reason, "seconds": round(time.monotonic() - started, 1),
                "frames": frames, "audio_packets": sounds, "door": self._channel, **summary,
            }
            _LOGGER.info("Video session ended: %s", self.last)
            if not self._closing and reason not in ("closed", "time limit", "cancelled"):
                self._blocked_until = time.monotonic() + RETRY_DELAY
            self._session = None
            self._closing = self._held = False
            self._task = None
            self._reset_picture()
            self._dismiss_viewers()
            self._on_change()

    def _show(self, frame: quii.Frame, now: float) -> None:
        if frame.is_key:
            self.keyframes[self._channel] = frame.payload
            self._group = []
        elif not self._group:
            return
        pts = self._clock.pts(frame.stamp, now)
        media = Media(
            frame.payload, pts, ts=self._muxer.mux(frame.payload, pts, key=frame.is_key)
        )
        self._group.append(media)
        self._broadcast(media)
        if not self._streaming:
            self._streaming = True
            self._on_change()

    def _broadcast(self, media: Media) -> None:
        for feed in list(self._viewers):
            if feed.qsize() >= MAX_BACKLOG:
                self._viewers.discard(feed)
                feed.put_nowait(None)
            else:
                feed.put_nowait(media)
