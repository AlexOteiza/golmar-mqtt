"""A local monitor that speaks enough of the video protocol for the tests."""

import asyncio
import struct
import time

from golmar import live, quii

KEY = b"k" * 32
KEYFRAME = b"\0\0\0\1\x67\x42\0\0\1\x68\x01\0\0\1\x65"


def picture(channel):
    payload = KEYFRAME + bytes([channel]) * 40
    return (b"\0\0\1\xe1" + struct.pack("<IIH", len(payload), int(time.time()), 0)
            + b"\x02\0" + struct.pack("<HH", 352, 288) + payload)


class FakePanel(asyncio.DatagramProtocol):
    def __init__(self):
        self.silent = False
        self.hang_up = None
        self.links = {}
        self.played = []
        self.stopped = 0

    async def start(self):
        self.transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(
            lambda: self, local_addr=("127.0.0.1", 0))
        self.port = self.transport.get_extra_info("sockname")[1]
        self.task = asyncio.create_task(self.send_video())
        return self

    def close(self):
        self.task.cancel()
        self.transport.close()

    def datagram_received(self, data, address):
        if self.silent:
            return
        if reply := quii.reply_to_test(data):
            self.transport.sendto(reply, address)
        elif quii.is_kcp(data):
            conv = struct.unpack_from("<I", data, 0x1C)[0]
            link = self.links.setdefault(address, {"kcp": quii.KcpLink(conv), "views": {}, "seq": 0})
            for message in link["kcp"].receive(data):
                self.handle(link, message)
            self.flush(link, address)

    def flush(self, link, address):
        for datagram in link["kcp"].flush(time.monotonic()):
            self.transport.sendto(datagram, address)

    def handle(self, link, message):
        command = struct.unpack_from("<I", message, 0x14)[0]
        if command == quii.RB_CONNECT:
            reply = bytearray(message)
            struct.pack_into("<I", reply, 0x48, struct.unpack_from("<I", message, 0x28)[0] + 0x100)
            link["kcp"].send(bytes(reply))
        elif command == quii.RB_DATA:
            source = struct.unpack_from("<I", message, 0x2C)[0]
            body = message[0x38:]
            if body[0] == quii.T_FASTPLAY:
                channel = struct.unpack_from("<H", body, 0x0D)[0]
                self.played.append(channel)
                link["views"][source] = channel
                if self.hang_up is not None:
                    self.end_view(link, source, self.hang_up)
            elif quii.decrypt(KEY, body[:32])[0] == quii.T_STOP and source in link["views"]:
                self.stopped += 1
                del link["views"][source]
        elif command == quii.RB_DISCONNECT:
            source, dest = struct.unpack_from("<I", message, 0x2C)[0], 0
            link["kcp"].send(quii.rb_disconnect(source, dest))

    def end_view(self, link, source, reason):
        """End a view as the monitor does, giving a reason code."""
        message = quii.seal(KEY, quii.T_TRANSPARENT, bytes([reason]), timestamp=0,
                            tail=struct.pack("<HH", 1, quii.HANG_UP))
        link["kcp"].send(quii.rb_data(source, 0, link["seq"], message))
        link["seq"] += 1
        link["kcp"].send(quii.rb_disconnect(source, 0))
        del link["views"][source]

    async def send_video(self):
        while True:
            await asyncio.sleep(0.05)
            for address, link in self.links.items():
                if self.silent:
                    continue
                for source, channel in link["views"].items():
                    media = picture(channel)
                    header = bytearray(32)
                    header[0] = 0xA0
                    struct.pack_into("<I", header, 0x0B, len(media))
                    sealed = quii._aes(KEY, bytes(header), encrypt=True) + media
                    link["kcp"].send(quii.rb_data(source, 0, link["seq"], sealed))
                    link["seq"] += 1
                self.flush(link, address)


class FakeLink:
    client_id, asleep, requests, state_at = "client", True, 1, 0.0

    def __init__(self, panel):
        self.panel, self.alive, self.registered = panel, True, 0
        self.used_elsewhere = self.in_session = False

    def register(self, _device_uid):
        self.registered += 1

    def publish(self, *_args, **_options):
        pass

    def wait_for_state(self, _timeout, _stopped):
        pass

    def connect(self, make_request, _timeout, _stopped, asked_at=None):
        request = make_request()
        return request, {"session-flag": request["session-flag"], "resp-session-id": 7,
                         "loc-ip": ["127.0.0.1"], "loc-udpport": self.panel.port}

    def taken(self):
        self.used_elsewhere = True

    def wake(self):
        pass

    def close(self):
        self.alive = False


def credentials():
    return live.MediaCredentials(KEY, "test")
