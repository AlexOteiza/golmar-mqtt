"""Golmar MQTT for Home Assistant."""
import asyncio
import hashlib
import json
import logging
import os
import re
import secrets
import signal
import ssl
import time
import traceback
from datetime import datetime, timedelta
from pathlib import Path

import aiohttp
import paho.mqtt.client as mqtt

from golmar import jus, live, oauth, ust, const
from golmar.link import LinkKeeper
from golmar.live_server import LiveServer

LOG = logging.getLogger("golmar")
API = "https://tdkopenapir1.qvcloud.net/openapi-tdk/"
DATA = Path("/data")
BASE = "golmar"
STATUS = BASE + "/availability"
STARTUP_RETRY = 10
STARTUP_RETRY_MAX = 300
BEAT_INTERVAL = 300
PUSH_RETRY = 90
PUSH_HEALTHY = 300


def client_id():
    return "003-4053-" + secrets.token_hex(8)


def decode(value):
    return json.loads(value) if isinstance(value, str) else value


def result_code(response):
    """Require an explicit device response before reporting acceptance."""
    if response.get("result") not in (0, "0"):
        return "rejected" if response.get("result") is not None else "unknown"
    payload = decode(response.get("payload"))
    if not isinstance(payload, dict) or payload.get("error") is None:
        return "unknown"
    return "accepted" if payload["error"] in (0, "0") else "rejected"


def cloud_session():
    """Open the cloud HTTP session without a cookie jar.

    The JUS client sends its own transport cookie. A shared jar would also send
    the cookie of the previous login, and the server rejects reused sessions.
    """
    return aiohttp.ClientSession(connector=aiohttp.TCPConnector(ssl=ust.vendor_tls()),
                                 cookie_jar=aiohttp.DummyCookieJar())


def push_retry_delay(connected_for):
    """Resume a healthy subscription at once and back off after early failures."""
    return 1 if connected_for >= PUSH_HEALTHY else PUSH_RETRY


class Bridge:
    def __init__(self, config, session, broker):
        self.config = config
        self.session = session
        self.loop = asyncio.get_running_loop()
        self.channels = sorted(set(config["channels"]))
        self.locks = set(config["locks"])
        if any(not re.fullmatch(r"[1-9]\d*/[1-9]\d*", lock)
               or int(lock.split("/")[0]) not in self.channels for lock in self.locks):
            raise ValueError("Check channel and relay configuration")
        identity = DATA / "installation_id"
        if not identity.exists():
            identity.write_text(client_id())
        self.cid = identity.read_text().strip()
        self.account = config["account"].strip()
        self.password_hash = oauth.hash_password(config["password"])
        self.jus = jus.GolmarJusClient(session, account=self.account, client_id=self.cid,
                                      password_hash=self.password_hash, verify_tls=True)
        self.oauth = oauth.GolmarOAuth(session, client_id=self.cid, verify_tls=True)
        self.token = None
        self.token_lock = asyncio.Lock()
        self.device = None
        self.media_credentials = None
        self.media_credentials_at = 0.0
        self.media_retry_at = 0.0
        self.media_refresh_task = None
        self.uid = ""
        self.prefix = config["discovery_prefix"]
        self.discovery = {}
        self.states = {}
        self.commands = {}
        self.seen = {}
        self.last_action = 0
        self.action_task = None
        self.ready = False
        self.connected = asyncio.Event()
        self.links = None
        self.server = LiveServer(self.open_video, self.video_changed)
        self.camera_options = [f"Door{channel}" for channel in self.channels]
        self.local = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="golmar-mqtt",
                                 clean_session=True)
        self.local.username_pw_set(broker["username"], broker["password"])
        self.local.will_set(STATUS, "offline", qos=1, retain=True)
        self.local.on_connect = self.on_connect
        self.local.on_message = self.on_message
        self.local.on_disconnect = lambda *_: self.loop.call_soon_threadsafe(self.connected.clear)
        self.local.connect_async(broker["host"], int(broker["port"]), 30)

    def publish(self, topic, value, retain=False):
        if not isinstance(value, (str, bytes)):
            value = json.dumps(value, ensure_ascii=False)
        self.local.publish(topic, value, qos=1, retain=retain)

    def state(self, name, value):
        if self.states.get(name) != value:
            self.states[name] = value
            self.publish(f"{BASE}/state/{name}", value, True)

    def entity(self, kind, key, label, **options):
        topic = f"{self.prefix}/{kind}/{self.node}/{key}/config"
        config = dict(name=label, unique_id=f"{self.node}_{key}", device=self.device,
                      **options)
        if "availability" not in config:
            config["availability_topic"] = STATUS
        if kind in ("sensor", "binary_sensor"):
            config["state_topic"] = f"{BASE}/state/{key}"
        self.discovery[topic] = config
        if self.connected.is_set():
            self.publish(topic, config, True)

    def setup(self, device):
        self.uid = device["id"]
        self.node = "golmar_" + hashlib.sha256(self.uid.encode()).hexdigest()[:16]
        self.ready = self.config["allow_unlock"] and bool(device.get("out-auth-code"))
        self.device = dict(identifiers=[self.node], name=device.get("name") or "Golmar",
                           manufacturer="Golmar", model=device.get("model", "G2Call+"))
        selection_file = DATA / "selected_camera"
        selected = selection_file.read_text().strip() if selection_file.exists() else ""
        if selected not in self.camera_options:
            selected = self.camera_options[0]
        self.server.select_channel(int(selected.removeprefix("Door")))
        self.entity("select", "camera_select", "Portal camera",
                    options=self.camera_options, command_topic=f"{BASE}/command/camera_select",
                    state_topic=f"{BASE}/state/camera_select", qos=0, retain=False)
        self.state("camera_select", selected)
        for key, label, value in [
            ("api", "API G2Call+", "connected"),
            ("push", "MQTT Golmar", "starting" if self.config["push"] else "disabled"),
            ("channels", "Video channels", len(self.channels)),
            ("locks", "Configured relays", len(self.locks)),
            ("last_action", "Last command result", "idle"),
            ("last_event", "Last event", "none"),
            ("video", "Video session", "idle"),
        ]:
            self.entity("sensor", key, label, entity_category="diagnostic")
            self.state(key, value)
        self.entity("sensor", "video_result", "Last video result", entity_category="diagnostic")
        self.state("video_result", "idle")
        self.entity("sensor", "video_frames", "Last session frames", entity_category="diagnostic")
        self.state("video_frames", 0)
        self.entity("sensor", "video_mode", "Last reported video mode", entity_category="diagnostic")
        self.state("video_mode", "unknown")
        self.entity("event", "events", "Events", event_types=["ring", "call", "unlock"],
                    state_topic=f"{BASE}/event")
        self.entity("event", "ring", "Doorbell", event_types=["ring"], device_class="doorbell",
                    state_topic=f"{BASE}/ring")
        for channel in self.channels:
            key = f"door{channel}"
            self.entity("binary_sensor", key, f"Door{channel} live")
            self.state(key, "OFF")
            self.entity("camera", f"snapshot{channel}", f"Door{channel} last image",
                        topic=f"{BASE}/snapshot/{channel}")
        for target in sorted(self.locks):
            door, relay = target.split("/")
            key = f"door{door}_lock{relay}"
            topic = f"{BASE}/command/{key}"
            self.commands[topic] = (int(door), int(relay))
            self.entity("button", key, f"Open Door{door} Lock{relay}",
                        command_topic=topic, payload_press="OPEN", qos=0, retain=False,
                        enabled_by_default=self.config["allow_unlock"],
                        availability=[{"topic": STATUS}, {"topic": BASE + "/control"}],
                        availability_mode="all")


    def on_connect(self, client, _, flags, reason, properties):
        if not reason.is_failure:
            self.loop.call_soon_threadsafe(self.announce)
        else:
            LOG.error("MQTT connection rejected: %s", reason)

    def announce(self):
        self.local.subscribe("homeassistant/status", 0)
        self.local.subscribe(BASE + "/input/event", 0)
        self.local.subscribe(BASE + "/command/camera_select", 0)
        if self.config["allow_unlock"]:
            for topic in self.commands:
                self.local.subscribe(topic, 0)
        old = DATA / "discovery.json"
        if old.exists():
            for topic in set(json.loads(old.read_text())) - self.discovery.keys():
                if topic.startswith(self.prefix + "/") and topic.endswith("/config"):
                    self.publish(topic, "", True)
        old.write_text(json.dumps(list(self.discovery)))
        for topic, value in self.discovery.items():
            self.publish(topic, value, True)
        for key, value in self.states.items():
            self.publish(f"{BASE}/state/{key}", value, True)
        self.publish(BASE + "/control", "online" if self.ready else "offline", True)
        self.publish(STATUS, "online", True)
        self.connected.set()
        LOG.info("MQTT connected. %d entities", len(self.discovery))

    def on_message(self, client, _, message):
        if message.topic == "homeassistant/status" and message.payload == b"online":
            self.loop.call_soon_threadsafe(self.announce)
        elif not message.retain and not message.dup and message.qos == 0:
            self.loop.call_soon_threadsafe(self.receive, message.topic, message.payload)

    def receive(self, topic, payload):
        if topic == BASE + "/command/camera_select":
            selected = payload.decode("utf-8", "replace")
            if selected not in self.camera_options or selected == self.states.get("camera_select"):
                return
            self.server.select_channel(int(selected.removeprefix("Door")))
            (DATA / "selected_camera").write_text(selected)
            self.state("camera_select", selected)
        elif topic == BASE + "/input/event":
            try:
                event = json.loads(payload)
                kind, identifier = event["event_type"], event["id"]
                channel = event.get("channel")
                if kind not in ("ring", "call", "unlock") or not isinstance(identifier, str):
                    return
                if not identifier or len(identifier) > 128 or channel not in [None, *self.channels]:
                    return
            except (TypeError, KeyError, ValueError):
                return
            now = time.monotonic()
            self.seen = {k: t for k, t in self.seen.items() if now - t < 300}
            if identifier in self.seen:
                return
            self.seen[identifier] = now
            data = {"event_type": kind, "channel": channel}
            self.publish(BASE + "/event", data)
            if kind == "ring":
                self.publish(BASE + "/ring", data)
            self.state("last_event", f"{kind} Door{channel}" if channel else kind)
        elif self.ready and topic in self.commands and payload == b"OPEN":
            if self.action_task and not self.action_task.done():
                return
            if time.monotonic() - self.last_action < 3:
                return
            self.last_action = time.monotonic()
            self.action_task = asyncio.create_task(self.unlock(*self.commands[topic]))

    async def access(self):
        async with self.token_lock:
            if self.token is None:
                self.token = await self.oauth.login_with_hash(self.account, self.password_hash)
            elif self.token.needs_refresh(const.TOKEN_REFRESH_MARGIN):
                try:
                    self.token = await self.oauth.refresh(self.token.refresh_token)
                except oauth.CloudUnavailable:
                    raise
                except oauth.CloudError:
                    LOG.warning("Token refresh rejected; signing in again")
                    self.token = None
                    self.token = await self.oauth.login_with_hash(self.account, self.password_hash)
            return self.token.access_token

    async def request(self, path, body):
        token = await self.access()
        async with self.session.post(API + path, json=body, headers={"token": token},
                                     allow_redirects=False, ssl=ssl.create_default_context(),
                                     timeout=aiohttp.ClientTimeout(total=20)) as response:
            if response.status in (401, 403):
                self.token = None
            response.raise_for_status()
            return await response.json(content_type=None)

    async def unlock(self, door, relay):
        label = f"Door{door} Lock{relay}"
        self.state("last_action", label + " sending")
        try:
            device = await self.jus.async_get_device(self.uid)
            if not device.password or not device.auth_code:
                status = "missing credentials"
            else:
                body = dict(deviceId=self.uid, password=device.password, command="set.device.opendoor",
                            content=dict(door=door, locknumber=relay, password=device.auth_code,
                                         user="homeassistant"))
                status = result_code(await self.request("devctr/synccontrol/singledev", body))
        except Exception as exc:
            LOG.warning("Unknown unlock result (%s)", type(exc).__name__)
            status = "unknown"
        self.state("last_action", f"{label} {status}")

    async def open_video(self, handler, channel):
        now = time.monotonic()
        if self.media_credentials is None or not self._media_cache_valid(now):
            await self._refresh_media_credentials()
        elif (now - self.media_credentials_at > 600 and now >= self.media_retry_at
              and (self.media_refresh_task is None or self.media_refresh_task.done())):
            self.media_refresh_task = asyncio.create_task(self._refresh_media_in_background())
        credentials = self.media_credentials
        return live.PanelSession(links=self.links, device_uid=self.uid, panel_host="",
                                 credentials=credentials, on_frame=handler, channel=channel)

    async def open_link(self):
        """Open a UST connection with its own client ID."""
        cid = client_id()
        param = await ust.fetch_param(self.session, cid)
        link = await asyncio.to_thread(ust.UstLink, cid, param)
        link.on_change = lambda: self.loop.call_soon_threadsafe(self.show_status)
        return link

    async def _refresh_media_credentials(self):
        self.media_credentials = await self.jus.async_get_media_credentials(self.uid)
        self.media_credentials_at = time.monotonic()
        self.media_retry_at = 0.0

    async def _refresh_media_in_background(self):
        try:
            await self._refresh_media_credentials()
        except jus.JusError as err:
            self.media_retry_at = time.monotonic() + 60
            LOG.warning("Video credential refresh failed; retaining valid cache: %s", type(err).__name__)

    def _media_cache_valid(self, now):
        """Use cached credentials only within their known or bounded lifetime.

        An expiry that had already passed when the credentials were issued says
        nothing about them, so the bounded lifetime applies.
        """
        expires = self.media_credentials.expires
        issued = timedelta(seconds=now - self.media_credentials_at)
        if expires is not None and expires > datetime.now(expires.tzinfo) - issued:
            return datetime.now(expires.tzinfo) + timedelta(seconds=30) < expires
        return now - self.media_credentials_at < 1200

    def video_changed(self):
        for channel in self.channels:
            active = self.server.streaming(channel)
            self.state(f"door{channel}", "ON" if active else "OFF")
            if active:
                asyncio.create_task(self.snapshot(channel, self.server.keyframes[channel]))
        self.show_status()
        if not self.server.active and self.server.last:
            self.state("video_result", self.server.last["reason"])
            self.state("video_frames", self.server.last["frames"])
            self.state("video_mode", self.server.last.get("fps_mode") or "unknown")

    def show_status(self):
        status = "idle"
        if self.server.held:
            status = "standby"
        elif self.server.active and not self.server.closing:
            status = "live" if self.server._streaming else "connecting"
        elif self.links is not None and self.links.used_elsewhere:
            status = "busy"
            self.loop.call_later(ust.IN_USE_MAX, self.show_status)
        self.state("video", status)

    async def snapshot(self, channel, frame):
        process = await asyncio.create_subprocess_exec(
            "ffmpeg", "-loglevel", "error", "-f", "h264", "-i", "pipe:0",
            "-frames:v", "1", "-f", "image2pipe", "-vcodec", "mjpeg", "pipe:1",
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL)
        image, _ = await process.communicate(frame)
        if image.startswith(b"\xff\xd8"):
            self.publish(f"{BASE}/snapshot/{channel}", image, retain=True)

    def shadow(self, fields):
        for key in ("F1_state", "Private_mode_state", "Disarm_mode", "Alarm_zone_mode",
                    "Alarm_zone_state", "Fisheye_chn_state"):
            if isinstance(fields.get(key), int):
                name = key.lower()
                self.entity("sensor", name, key.replace("_", " "), entity_category="diagnostic")
                self.state(name, fields[key])
        for name in ("Switch_state", "Battery_info", "Smart_relay"):
            value = fields.get(name)
            if value is not None:
                key = name.lower()
                self.entity("sensor", key, name.replace("_", " "), entity_category="diagnostic",
                            json_attributes_topic=f"{BASE}/attributes/{key}")
                self.publish(f"{BASE}/attributes/{key}", {"data": value}, True)
                self.state(key, "reported")
        for item in fields.get("Lock_state") or []:
            if isinstance(item, dict) and item.get("channel") in self.channels and item.get("lock") in (1, 2) and "state" in item:
                key = f"lock_{item['channel']}_{item['lock']}"
                self.entity("sensor", key, f"Relay state Door{item['channel']} Lock{item['lock']}")
                self.state(key, item["state"])

    def cloud_message(self, client, _, message):
        try:
            data = json.loads(message.payload)
            if data.get("method") != "device_status_update":
                return
            payload = decode(data["payload"])
            if payload["thingId"] == self.uid:
                fields = decode(payload["filed"]["Device_state"])
                self.loop.call_soon_threadsafe(self.shadow, fields)
        except (ValueError, KeyError, TypeError, AttributeError):
            LOG.warning("Unrecognized state message")

    async def push(self):
        """Subscribe to device state using the installation ID."""
        while True:
            cloud = None
            subscribed_at = None
            try:
                token = await self.access()
                account_id = oauth.jwt_claims(token)["qv-uid"]
                identity = f"C_{account_id}_{self.cid}"
                cloud = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=identity,
                                    reconnect_on_failure=False)
                cloud.username_pw_set(identity, token)
                ctx = ssl.create_default_context()
                ctx.load_verify_locations("/config/ust_ca.pem")
                cloud.tls_set_context(ctx)
                cloud.on_message = self.cloud_message
                subscribed = asyncio.Event()
                lost = asyncio.Event()
                cloud.on_disconnect = lambda *_: self.loop.call_soon_threadsafe(lost.set)
                cloud.on_subscribe = lambda c, u, mid, codes, props: self.loop.call_soon_threadsafe(
                    subscribed.set if all(not code.is_failure for code in codes) else lost.set)
                await asyncio.to_thread(cloud.connect, "mqttsr1.qvcloud.net", 1886, 30)
                cloud.loop_start()
                cloud.subscribe([(f"tdk/client_api/users/get/{account_id}/{self.cid}/#", 1),
                                 (f"tdk/client_api/sys/get/{self.cid}/#", 1)])
                await asyncio.wait_for(subscribed.wait(), 12)
                field = {"thingId": self.uid, "fieldNames": ["Device_state"]}
                response = await self.request("device/status/sub",
                                              {"appId": "4053", "clientId": self.cid, "subData": [field]})
                if response.get("code") != 0:
                    raise RuntimeError("State subscription rejected")
                subscribed_at = time.monotonic()
                self.state("push", "subscribed")
                LOG.info("Subscribed to device state")
                response = await self.request("device/status", field)
                fields = (response.get("data") or {}).get("fields") or {}
                self.shadow(decode(fields.get("Device_state") or {}))
                while not lost.is_set() and not self.token.needs_refresh(const.TOKEN_REFRESH_MARGIN):
                    cloud.publish(f"tdk/client_api/sys/update/{self.cid}", json.dumps({
                        "method": "app_beat", "payload": "", "requestId": str(secrets.randbelow(65535)),
                        "timestamp": int(time.time() * 1000)}))
                    try:
                        await asyncio.wait_for(lost.wait(), self.beat_delay())
                    except asyncio.TimeoutError:
                        pass
            except oauth.CloudAuthError:
                self.state("push", "authentication rejected")
                return
            except Exception as exc:
                LOG.warning("MQTT Golmar: %s", type(exc).__name__)
            finally:
                if cloud:
                    cloud.disconnect()
                    await asyncio.to_thread(cloud.loop_stop)
            self.state("push", "reconnecting")
            connected_for = time.monotonic() - subscribed_at if subscribed_at is not None else 0
            await asyncio.sleep(push_retry_delay(connected_for))

    def beat_delay(self):
        """Wait for the next beat, or less when the token is due for renewal."""
        expires = self.token.access_expires_at
        if expires is None:
            return BEAT_INTERVAL
        renewal = expires - const.TOKEN_REFRESH_MARGIN - datetime.now(expires.tzinfo)
        return min(max(renewal.total_seconds(), 1), BEAT_INTERVAL)

    async def inventory(self, stop):
        """Read the account devices, waiting for the cloud to become reachable."""
        delay = STARTUP_RETRY
        while not stop.is_set():
            try:
                return await self.jus._async_device_fields()
            except jus.JusUnavailable:
                LOG.warning("G2Call+ cloud unavailable; retrying in %d s", delay)
            try:
                await asyncio.wait_for(stop.wait(), delay)
            except asyncio.TimeoutError:
                delay = min(delay * 2, STARTUP_RETRY_MAX)
        return None

    async def run(self):
        stop = asyncio.Event()
        for sig in (signal.SIGTERM, signal.SIGINT):
            self.loop.add_signal_handler(sig, stop.set)
        devices = await self.inventory(stop)
        if devices is None:
            return
        if len(devices) != 1:
            raise ValueError("Expected a single monitor")
        self.setup(devices[0])
        try:
            self.media_credentials = jus.media_credentials(devices[0])
            self.media_credentials_at = time.monotonic()
        except jus.JusError:
            LOG.warning("Video credentials missing from device inventory")
        else:
            expires = self.media_credentials.expires
            LOG.info("Video credentials expire in %s", "an unknown time" if expires is None else
                     f"{(expires - datetime.now(expires.tzinfo)).total_seconds() / 3600:.1f} h")
        self.links = LinkKeeper(self.open_link, self.uid)
        link_task = asyncio.create_task(self.links.run())
        await self.server.listen(self.channels)
        self.local.loop_start()
        await asyncio.wait_for(self.connected.wait(), 30)
        task = asyncio.create_task(self.push()) if self.config["push"] else None
        try:
            await stop.wait()
        finally:
            if task:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
            if self.media_refresh_task:
                self.media_refresh_task.cancel()
                await asyncio.gather(self.media_refresh_task, return_exceptions=True)
            await self.server.stop()
            link_task.cancel()
            await asyncio.gather(link_task, return_exceptions=True)
            await self.links.close()
            self.publish(STATUS, "offline", True)
            self.local.disconnect()
            await asyncio.to_thread(self.local.loop_stop)


async def main():
    config = json.loads((DATA / "options.json").read_text())
    for name in ("ust_ca.pem", "ust_client.pem", "ust_client.key", "ust_tables.bin"):
        if not (Path("/config") / name).is_file():
            LOG.error("Missing /config/%s", name)
            return
    if not config["account"] or not config["password"]:
        LOG.error("Set G2Call+ credentials in the add-on options")
        return
    if config["mqtt_user"]:
        broker = dict(host=config["mqtt_host"], port=config["mqtt_port"],
                      username=config["mqtt_user"], password=config["mqtt_password"])
    else:
        broker = await supervisor_mqtt()
    async with cloud_session() as session:
        await Bridge(config, session, broker).run()


async def supervisor_mqtt():
    async with aiohttp.ClientSession() as supervisor:
        async with supervisor.get("http://supervisor/services/mqtt",
                                  headers={"Authorization": "Bearer " + os.environ["SUPERVISOR_TOKEN"]},
                                  allow_redirects=False) as response:
            if response.status != 200:
                LOG.error("Supervisor MQTT unavailable (HTTP %s). Set mqtt_user and mqtt_password.",
                          response.status)
                response.raise_for_status()
            return (await response.json())["data"]


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    try:
        asyncio.run(main())
    except Exception as exc:
        frames = traceback.extract_tb(exc.__traceback__)
        LOG.error("Startup failed: %s (%s) at %s", type(exc).__name__, getattr(exc, "errno", None),
                  " ".join(f"{frame.name}:{frame.lineno}" for frame in frames[-5:]))
        raise SystemExit(1) from None
