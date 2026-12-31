"""P2P video negotiation and UDP transport over a shared UST connection."""

from __future__ import annotations

import asyncio
from async_timeout import timeout
import logging
import random
import socket
import struct
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

from . import quii, ust
from .link import LinkError, LinkKeeper

_LOGGER = logging.getLogger(__name__)

MAX_DURATION = 90.0
PANEL_PORT = 50000
CONNECT_TIMEOUT = 60.0
PUNCH_TIMEOUT = 10.0
# The first picture normally arrives 2.5 s after the panel connection.
FIRST_MEDIA_TIMEOUT = 6.0
RESUME_TIMEOUT = 6.0
STALL_TIMEOUT = 8.0
STATE_TIMEOUT = 1.0
CLOSE_TIMEOUT = 2.0
TICK = 0.02
STUN_SERVER = ("stun.home-assistant.io", 3478)
STUN_TIMEOUT = 1.0
STUN_COOKIE = 0x2112A442
DEFAULT_ROUTE_PROBE = "192.0.2.1"
KCP_PARAM = {
    "mode": "custom", "sndwnd": 150, "rcvwnd": 150, "nodelay": 2, "interval": 10, "resend": 2,
    "nc": 1, "rto": 10, "fastresend": 1, "mtu": 1400, "appCtrl": 0, "kcpVersion": "v1.0",
}

Address = tuple[str, int]
FrameHandler = Callable[[quii.Frame, float], None]
Trace = Callable[[Address, Address, bytes], None]


class LiveError(Exception):
    pass


class PanelBusy(LiveError):
    """The monitor refused or ended the view because it is in use."""


@dataclass(frozen=True, slots=True)
class MediaCredentials:

    key: bytes
    dynamic_password: str
    expires: datetime | None = None

    def __repr__(self) -> str:
        return f"MediaCredentials(expires={self.expires})"


class _Endpoint(asyncio.DatagramProtocol):
    def __init__(self, handler: Callable[[bytes, Address], None]) -> None:
        self._handler = handler

    def datagram_received(self, data: bytes, addr: Any) -> None:
        self._handler(data, addr[:2])

    def error_received(self, exc: Exception) -> None:
        _LOGGER.debug("UDP: %s", exc)


def local_address(remote: str) -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        probe.connect((remote or DEFAULT_ROUTE_PROBE, 9))
        return probe.getsockname()[0]


def parse_stun(data: bytes, transaction: bytes) -> Address | None:
    if len(data) < 20 or data[4:20] != struct.pack(">I", STUN_COOKIE) + transaction:
        return None
    pos = 20
    while pos + 4 <= len(data):
        kind, size = struct.unpack_from(">HH", data, pos)
        if kind == 0x0020 and size >= 8 and pos + 12 <= len(data):
            port, host = struct.unpack_from(">HI", data, pos + 6)
            return socket.inet_ntoa(struct.pack(">I", host ^ STUN_COOKIE)), port ^ 0x2112
        pos += 4 + size + -size % 4
    return None


class PanelSession:

    def __init__(
        self,
        *,
        links: LinkKeeper,
        device_uid: str,
        panel_host: str,
        credentials: MediaCredentials,
        on_frame: FrameHandler,
        channel: int = quii.CHANNEL_MAIN_DOOR,
        local_port: int = 0,
        trace: Trace | None = None,
    ) -> None:
        self._links = links
        self._device_uid = device_uid
        self._panel_host = panel_host
        self._credentials = credentials
        self._on_frame = on_frame
        self._channel = channel
        self._local_port = local_port
        self._trace = trace
        self._stop = asyncio.Event()
        self._transport: asyncio.DatagramTransport | None = None
        self._local: Address = ("0.0.0.0", 0)
        self._stun: tuple[bytes, asyncio.Future[Address]] | None = None
        self._last_media: float | None = None
        self._view_at = 0.0
        self._created_at = time.monotonic()
        self._held = False
        self._resumed = False
        self.steps: dict[str, float] = {}
        self.link: ust.UstLink | None = None
        self._warm = False
        self.asleep: bool | None = None
        self.quii: quii.LiveSession | None = None
        self.started_at: float | None = None

    def hold(self) -> None:
        """Stop the video and keep the panel connection for another view."""
        self._held = True
        self.quii.hold()

    def switch(self, channel: int) -> None:
        self._channel = channel
        self._last_media = None
        self._view_at = self._created_at = time.monotonic()
        self._held, self._resumed = False, True
        self.steps = {}
        self.quii.switch(channel)

    def _mark(self, step: str) -> None:
        """Record the seconds from the request to a startup step."""
        self.steps.setdefault(step, round(time.monotonic() - self._created_at, 1))

    def say(self, samples: bytes) -> None:
        if self.quii is not None:
            self.quii.say(samples)

    def stop(self) -> None:
        self._stop.set()
        if self.link is not None:
            self.link.wake()

    async def run(self, max_duration: float = MAX_DURATION) -> str:
        self._transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: _Endpoint(self._receive), local_addr=("0.0.0.0", self._local_port)
        )
        try:
            sock = self._transport.get_extra_info("socket")
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
            self._local = (local_address(self._panel_host), sock.getsockname()[1])
            public_address = asyncio.create_task(self._public_address())
            try:
                self.link = await self._open_link()
                self._mark("link")
                public = await public_address or ("", 0)
            finally:
                if not public_address.done():
                    public_address.cancel()
                await asyncio.gather(public_address, return_exceptions=True)
            try:
                info = await self._negotiate(self.link, public)
            except PanelBusy:
                raise
            except LiveError:
                self._links.discard(self.link)
                raise
            if info is None:
                return "cancelled"
            self.quii = quii.LiveSession(
                info,
                key=self._credentials.key,
                dynamic_password=self._credentials.dynamic_password,
                client_id=self.link.client_id,
                channel=self._channel,
            )
            await self._punch(info)
            self._mark("panel")
            if self._stop.is_set():
                return "cancelled"
            return await self._stream(info, min(max_duration, MAX_DURATION))
        finally:
            self._transport.close()
            if self.link is not None and self.link.in_session:
                self.link.in_session = False
                self.link.closed_at = time.monotonic()

    async def _open_link(self) -> ust.UstLink:
        self._warm = self._links.ready
        try:
            return await self._links.get()
        except LinkError as err:
            raise LiveError(str(err)) from err

    async def _check_free(self, link: ust.UstLink, asked_at: float | None) -> None:
        """Leave the monitor alone while someone else uses it.

        A request would interrupt them, and the monitor sends no video anyway.
        """
        while (link.used_elsewhere and asked_at is not None and link.state_at < asked_at
               and time.monotonic() < asked_at + STATE_TIMEOUT):
            await asyncio.sleep(0.05)
        if link.used_elsewhere:
            raise PanelBusy("In use on another device")

    async def _negotiate(self, link: ust.UstLink, public: Address) -> quii.P2pInfo | None:
        asked_at = None
        if self._warm:
            asked_at = time.monotonic()
            link.register(self._device_uid)
            await self._check_free(link, asked_at)
        await asyncio.to_thread(link.wait_for_state, 0.5, self._stop.is_set)
        if self._stop.is_set():
            return None
        link.publish(
            "update-netinfo",
            {
                "nettype": 4, "netsubtype": 0, "pub-ip": public[0], "pub-udpport": public[1],
                "loc-ip": [self._local[0]], "loc-udp-port": self._local[1],
            },
            full=True,
        )
        await asyncio.to_thread(link.wait_for_state, 0.8, self._stop.is_set)
        if self._stop.is_set():
            return None
        await asyncio.sleep(0.2)
        await self._check_free(link, asked_at)

        def make_request() -> dict[str, Any]:
            counter = random.randrange(1, 1000)
            flag_host, flag_port = public if public[0] else self._local
            return {
                "devid": self._device_uid,
                "session-flag": quii.session_flag(self._device_uid, flag_host, flag_port, counter),
                "requ-session-id": random.randrange(1, 0x10000) << 16 | counter,
                "force-trans": 0, "kcpParam": KCP_PARAM, "devTrans": {"monChn": -1},
            }

        self.asleep = link.asleep
        link.in_session = True
        connected = await asyncio.to_thread(
            link.connect, make_request, CONNECT_TIMEOUT, self._stop.is_set, asked_at=asked_at
        )
        if self._stop.is_set():
            return None
        if connected is None:
            raise LiveError("No answer while the monitor is awake" if link.asleep is False
                            else "No response to video request")
        self._mark("answer")
        request, answer = connected
        host = (answer.get("loc-ip") or [None])[0]
        if not host:
            numbers = {key: value for key, value in answer.items() if isinstance(value, int)}
            _LOGGER.warning("Video request answered without an address: %s", numbers)
            raise LiveError("Missing panel LAN address")
        return quii.P2pInfo(
            flag=answer.get("session-flag") or request["session-flag"],
            resp_id=int(answer.get("resp-session-id") or 0) & 0xFFFFFFFF,
            requ_id=request["requ-session-id"],
            lan=(host, int(answer.get("loc-udpport") or PANEL_PORT)),
            public=_endpoint(answer.get("pub-ip"), answer.get("pub-udpport")),
            utd=_endpoint(answer.get("utd-pub-ip"), answer.get("utd-pub-udpport")),
        )

    async def _public_address(self) -> Address | None:
        loop = asyncio.get_running_loop()
        transaction = random.randbytes(12)
        self._stun = (transaction, loop.create_future())
        try:
            async with timeout(STUN_TIMEOUT):
                found = await loop.getaddrinfo(
                    *STUN_SERVER, family=socket.AF_INET, type=socket.SOCK_DGRAM
                )
                request = struct.pack(">HHI", 0x0001, 0, STUN_COOKIE) + transaction
                self._transport.sendto(request, found[0][4])
                return await self._stun[1]
        except OSError as err:
            _LOGGER.debug("STUN timeout: %s", err)
            return None
        finally:
            self._stun = None

    async def _punch(self, info: quii.P2pInfo) -> None:
        deadline = time.monotonic() + PUNCH_TIMEOUT
        rounds = 0
        while not self._stop.is_set():
            self._send(info.lan, self.quii.connectivity_test(quii.TEST_LAN))
            if info.public:
                self._send(info.public, self.quii.connectivity_test(quii.TEST_PUBLIC))
            if info.utd and rounds % 5 == 0:
                self._send(info.utd, self.quii.connectivity_test(quii.TEST_UTD))
            rounds += 1
            await asyncio.sleep(0.2)
            if rounds >= 2 and self.quii.kcp.stats["test_replies"]:
                return
            if time.monotonic() > deadline:
                raise LiveError("Panel unreachable on LAN")


    async def _stream(self, info: quii.P2pInfo, max_duration: float) -> str:
        session = self.quii
        self.started_at = self._view_at = started = time.monotonic()
        session.start(started)
        probes = [(started + 0.05 + i * 0.03, size) for i, size in enumerate(range(500, 1401, 100))]
        while True:
            now = time.monotonic()
            while probes and now >= probes[0][0]:
                size = probes.pop(0)[1]
                nonce = random.randrange(0x10000)
                self._send(info.lan, quii.build_mtu_probe(info, size, quii.ms(time.time()), nonce))
            self._pump(now)
            viewed = now - self._view_at
            if session.hang_up is not None:
                reason = quii.HANG_UP_REASONS.get(
                    session.hang_up, f"Ended by the monitor (code {session.hang_up})")
            elif session.main.closed and not session.switching:
                reason = "Panel closed the connection"
            elif self._stop.is_set():
                reason = "closed"
            elif self._held:
                await asyncio.sleep(TICK)
                continue
            elif viewed >= max_duration:
                reason = "time limit"
            elif self._last_media is None and self._resumed and viewed > RESUME_TIMEOUT:
                reason = "Held connection lost"
            elif self._last_media is None and viewed > FIRST_MEDIA_TIMEOUT:
                reason = "No video from panel"
            elif self._last_media is not None and now - self._last_media > STALL_TIMEOUT:
                reason = "Video stalled"
            else:
                await asyncio.sleep(TICK)
                continue
            break

        deadline = time.monotonic() + CLOSE_TIMEOUT
        session.close(time.monotonic(), time.time())
        while not session.closed and (now := time.monotonic()) < deadline:
            self._pump(now)
            await asyncio.sleep(TICK)
        if session.hang_up in quii.HANG_UP_BUSY:
            self.link.taken()
            raise PanelBusy(reason)
        if self._last_media is None and reason != "closed":
            raise LiveError(reason)
        return reason

    def _receive(self, data: bytes, address: Address) -> None:
        if self._trace:
            self._trace(address, self._local, data)
        if self._stun is not None:
            found = parse_stun(data, self._stun[0])
            if found and not self._stun[1].done():
                self._stun[1].set_result(found)
                return
        if self.quii is None:
            return
        now = time.monotonic()
        self.quii.receive(data, address, now, time.time())
        for frame in self.quii.frames:
            if frame.is_video:
                self._last_media = now
                self._mark("video")
            self._on_frame(frame, now)
        self.quii.frames.clear()
        self._flush(now)

    def _pump(self, now: float) -> None:
        self.quii.tick(now, time.time())
        self._flush(now)

    def _flush(self, now: float) -> None:
        for address, datagram in self.quii.take_output(now):
            self._send(address, datagram)

    def _send(self, address: Address, datagram: bytes) -> None:
        if self._trace:
            self._trace(self._local, address, datagram)
        if self._transport is not None and not self._transport.is_closing():
            self._transport.sendto(datagram, address)

    @property
    def startup(self) -> dict[str, Any]:
        """Describe how the current view started, for the log."""
        if self._resumed:
            return {"reused": True, **self.steps}
        return {
            "warm": self._warm, "asleep": self.asleep,
            "requests": self.link.requests if self.link else 0, **self.steps,
        }

    @property
    def summary(self) -> dict[str, Any]:
        session = self.quii
        if session is None:
            return {}
        return {
            "kcp": dict(session.kcp.stats),
            "quii_messages": {hex(kind): count for kind, count in session.main.received.items()},
            "quii_desyncs": session.main.stream.desyncs,
            "fps_mode": session.fps_mode,
            "hang_up": session.hang_up,
            "missing_segments": len(session.kcp.missing),
            "unacked": session.kcp.unacked,
            "voice_packets": session.voice_sent,
            "clean_close": session.closed and not session.closed_by_panel,
        }


def _endpoint(host: str | None, port: object) -> Address | None:
    return (host, int(port)) if host and port else None
