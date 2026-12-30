"""Qualvision UST discovery and MQTT transport for on-demand video."""
from __future__ import annotations

import base64
import json
import logging
import queue
import ssl
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

_LOGGER = logging.getLogger(__name__)

MST_URL = "https://golmar.qvcloud.net/mst/query"
UST_TOPIC = "app/ust/json"
VERSION = "v3.3.6"
BROKER = ("mqttsr1.qvcloud.net", 1886)
ANSWER_TIMEOUT = 5.0
FIRST_ANSWER_TIMEOUT = 2.5
AWAKE_TIMEOUT = 35.0
SETTLE = 1.5


# --------------------------------------------------------------- cripto
def _tables() -> tuple[bytes, bytes, bytes]:
    raw = (Path("/config") / "ust_tables.bin").read_bytes()
    return raw[:0x1000], raw[0x1000:0x2000], raw[0x2000:0x3000]


def _derive_key(srcid: str) -> bytes:
    d1, d2, d3 = _tables()
    seed = bytearray(32)
    seed[0] = d2[d1[1]]
    for i in range(1, 32):
        prev = seed[i - 1]
        seed[i] = d2[((prev % 0x10) * prev) & 0xFFF]
    raw = srcid.encode()
    raw = (raw[:31] if len(raw) >= 32 else raw) + b"0" * (32 - min(len(raw), 31))
    for i in range(32):
        seed[i] = (seed[i] + raw[i]) & 0xFF
    sbox = bytearray(256)
    sbox[0] = d3[seed[0]]
    for i in range(1, 256):
        prev = sbox[i - 1]
        sbox[i] = d3[((prev % 0x10) * prev) & 0xFFF]

    def sub(w):
        return bytes(sbox[b] for b in w)

    rcon = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40]
    words = [bytearray(seed[i * 4:i * 4 + 4]) for i in range(8)]
    for i in range(8, 60):
        t = bytearray(words[i - 1])
        if i % 8 == 0:
            t = bytearray(sub(bytes(t)[1:] + bytes(t)[:1]))
            t[0] ^= rcon[i // 8 - 1]
        elif i % 8 == 4:
            t = bytearray(sub(bytes(t)))
        words.append(bytearray(a ^ b for a, b in zip(words[i - 8], t)))
    return b"".join(bytes(w) for w in words)[8:40]


def _decrypt(key: bytes, blob: str) -> str:
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    data = base64.b64decode(blob)
    dec = Cipher(algorithms.AES(key), modes.CBC(b"0" * 16)).decryptor()
    return (dec.update(data) + dec.finalize()).split(b"\x00", 1)[0].decode("utf-8", "replace")


def _parse_param(param: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for item in param.split("&"):
        if "=" in item:
            k, v = item.split("=", 1)
            out[k] = v
    return out


# ----------------------------------------------------------------- MST
def vendor_tls():
    ctx = ssl.create_default_context(cafile="/config/ust_ca.pem")
    ctx.check_hostname = False
    return ctx


async def fetch_param(session, client_id: str) -> str:
    body = (
        '<?xml version="1.0" encoding="UTF-8"?>'
        "<envelope><header><flag>tdkcloud</flag><command>query-hlrv2</command><seq>1</seq></header>"
        "<content><server-type>p2papp,sec-p2papp</server-type><oem>G0053,A0053</oem><devid></devid>"
        f"<public-ip></public-ip><client-id>{client_id}</client-id>"
        "<regionid>1</regionid><version>4456</version></content></envelope>"
    )
    headers = {"Content-Type": "application/xml;charset=utf-8", "User-Agent": "okhttp/4.9.1"}
    async with session.post(MST_URL, data=body, headers=headers, ssl=vendor_tls(), timeout=10, allow_redirects=False) as resp:
        text = await resp.text()
    import re

    m = re.search(r"<server-type>p2papp</server-type>.*?<param>(.*?)</param>", text, re.S)
    if not m:
        raise RuntimeError("Missing p2papp parameter")
    return m.group(1).replace("&amp;", "&")


# --------------------------------------------------------------- MQTT
def _derive_credentials(client_id: str, param: str) -> tuple[str, str]:
    fields = _parse_param(param)
    key = _derive_key(client_id)
    return _decrypt(key, fields["username"]), _decrypt(key, fields["password"])


def ust_message(command: str, client_id: str, content: dict | None, *, full: bool) -> str:
    client = {"id": client_id}
    if full:
        client |= {"type": "3", "oem": "G0053,A0053", "app": "4053"}
    message: dict[str, Any] = {
        "header": {"flag": "tdkcloud", "version": VERSION, "command": command, "client": client}
    }
    if content is not None:
        message["content"] = content
    return json.dumps(message, separators=(",", ":"))


class UstLink:

    def __init__(self, client_id: str, param: str) -> None:
        import paho.mqtt.client as mqtt

        self.client_id = client_id
        self._inbox: queue.Queue[dict[str, Any]] = queue.Queue()
        self._closing = False
        self.asleep: bool | None = None
        self._asleep_since = 0.0
        self.device_type = "normal"
        self._own_topic = f"{UST_TOPIC}/{client_id}"
        user, password = _derive_credentials(client_id, param)
        assets = Path("/config")

        api = getattr(mqtt, "CallbackAPIVersion", None)
        self._mqtt = mqtt.Client(
            **({"callback_api_version": api.VERSION2} if api else {}),
            client_id=f"app_{client_id}_{int(time.time()) % 100000}",
            clean_session=True,
            protocol=mqtt.MQTTv311,
        )
        ctx = ssl.create_default_context()
        ctx.load_verify_locations(cafile=str(assets / "ust_ca.pem"))
        ctx.load_cert_chain(str(assets / "ust_client.pem"), str(assets / "ust_client.key"))
        self._mqtt.tls_set_context(ctx)
        self._mqtt.username_pw_set(user, password)
        self._mqtt.will_set(
            self._own_topic, ust_message("unregister", client_id, None, full=True), qos=1
        )
        ready: queue.Queue[bool] = queue.Queue()
        self._mqtt.on_message = self._on_message
        self._mqtt.on_subscribe = lambda *_args: ready.put(True)
        self._mqtt.connect(*BROKER, keepalive=30)
        self._mqtt.loop_start()
        try:
            self._mqtt.subscribe(f"{client_id}/ust/json")
            ready.get(timeout=10)
        except queue.Empty:
            self.close()
            raise TimeoutError("UST subscription timed out") from None

    def _on_message(self, _client: object, _userdata: object, message: Any) -> None:
        try:
            payload = json.loads(message.payload)
        except ValueError:
            return
        self._inbox.put(payload)

    def publish(
        self, command: str, content: dict | None = None, *, full: bool = False, own: bool = False
    ) -> None:
        topic = self._own_topic if own else UST_TOPIC
        self._mqtt.publish(topic, ust_message(command, self.client_id, content, full=full))

    def wait_for_state(self, device_uid: str, timeout: float) -> None:
        """Allow registration to finish early when the monitor state is known."""
        deadline = time.monotonic() + timeout
        while self.asleep is None and not self._closing:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or self._next(remaining, device_uid) is None:
                break

    def connect(
        self, device_uid: str, make_request: Callable[[], dict[str, Any]], timeout: float
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        deadline = time.monotonic() + timeout
        requests: dict[str, dict[str, Any]] = {}
        while self._next(0, device_uid) is not None:
            pass
        while not self._closing and time.monotonic() < deadline:
            request = make_request() | {
                "devType": self.device_type,
                "devSubState": "sleep" if self.asleep else "awakened",
            }
            requests[request["session-flag"]] = request
            self.publish("p2pconnect", request)
            was_asleep = self.asleep
            wait = FIRST_ANSWER_TIMEOUT if len(requests) == 1 and self.asleep else ANSWER_TIMEOUT
            until = min(deadline, time.monotonic() + wait)
            while not self._closing and (left := until - time.monotonic()) > 0:
                if answer := self._read_answer(left, device_uid, requests, request):
                    return answer
                if self.asleep and not was_asleep:
                    break
            # A recently closed session can leave the monitor marked as awake.
            # Retry once before waiting for a state change that may take 35 s.
            if not self.asleep and len(requests) == 1:
                continue
            if not self.asleep:
                until = min(deadline, time.monotonic() + AWAKE_TIMEOUT)
                while not self._closing and not self.asleep:
                    if (left := until - time.monotonic()) <= 0:
                        break
                    if answer := self._read_answer(left, device_uid, requests, request):
                        return answer
            while not self._closing and self.asleep:
                if (left := self._asleep_since + SETTLE - time.monotonic()) <= 0:
                    break
                if answer := self._read_answer(left, device_uid, requests, request):
                    return answer
        return None

    def _read_answer(
        self, timeout: float, device_uid: str, requests: dict[str, dict[str, Any]],
        current: dict[str, Any],
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        message = self._next(timeout, device_uid)
        if message and message.get("header", {}).get("command") == "p2pconnect":
            answer = message.get("content") or {}
            flag = answer.get("session-flag") or current["session-flag"]
            if flag in requests:
                return requests[flag], answer
        return None

    def _next(self, timeout: float, device_uid: str) -> dict[str, Any] | None:
        try:
            message = self._inbox.get(timeout=timeout) if timeout else self._inbox.get_nowait()
        except queue.Empty:
            return None
        command = message.get("header", {}).get("command")
        content = message.get("content") or {}
        state = content.get("state-s")
        asleep = None
        if command == "device-state" and content.get("devid") == device_uid:
            asleep = {"aonline": True, "aoffline": False}.get(state)
        elif command == "sub-device-state" and isinstance(state, dict):
            if device_uid in (state.get("aonline") or ()):
                asleep = True
            elif device_uid in (state.get("aoffline") or ()):
                asleep = False
            types = dict(zip(content.get("devices") or (), content.get("types") or ()))
            self.device_type = types.get(device_uid) or self.device_type
        if asleep is not None:
            if asleep and self.asleep is False:
                self._asleep_since = time.monotonic()
            self.asleep = asleep
        return message

    def abort(self) -> None:
        self._closing = True
        self._inbox.put({})

    def close(self) -> None:
        self.abort()
        self._mqtt.disconnect()
        self._mqtt.loop_stop()
