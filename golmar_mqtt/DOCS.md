# Golmar MQTT

## Install

1. Add `https://github.com/AlexOteiza/golmar-mqtt` to the Home Assistant app store and install Golmar MQTT. Enable the MQTT integration and discovery.
2. Place the four UST files from your own G2Call+ installation in this app's configuration folder (`/addon_configs/<app_slug>/` on Samba). For a local build the slug is `local_golmar_mqtt`. The [upstream extraction utility](https://github.com/Sunek0/ha-golmar-g2call/blob/main/scripts/extract_ust_assets.py) accepts the base APK and ARM64 split. Copy only `ust_ca.pem`, `ust_client.pem`, `ust_client.key` and `ust_tables.bin`. Keep these files private.
3. Enter the G2Call+ account and password in the app options. If the Supervisor MQTT service is unavailable, enter the broker credentials in `mqtt_user` and `mqtt_password`. For Mosquitto with port 1883 published on the HA host, the default broker address is 127.0.0.1. Use a local broker with access control.
4. Configure `channels` using the door numbers in G2Call+. Set `locks` to the corresponding channel/relay pairs. The defaults describe a test installation. Check your own layout before setting `allow_unlock` to true.
5. Start the app. Check the log for MQTT discovery and the device state subscription. If the G2Call+ cloud is unreachable, the app keeps retrying and the entities appear once it responds.

## Video

For a go2rtc instance sharing the HA host network, add these entries under its existing `streams` section.

```yaml
streams:
  golmar_door1: rtsp://127.0.0.1:19554/door1
  golmar_door3: rtsp://127.0.0.1:19554/door3
```

Use the MQTT-discovered Portal camera selector to choose Door1 or Door3. Switching stops the previous video and rejects requests for the unselected channel. The panel connection stays open without video for 20 seconds after a switch or after the last viewer leaves, so the next video starts sooner. The video session sensor shows `standby` during that time. This also applies to direct RTSP and HTTP clients. The selected channel is saved across restarts.

Video startup uses valid cached credentials while refreshing them in the background. Transient failures before the first frame are retried once. The app stays connected to the G2Call+ session service between videos. The log shows how long each startup step took. The last image for each door is retained by the local MQTT broker so it remains available after restarts. These images may contain personal information and can be removed from the broker by clearing the corresponding snapshot topics.

The monitor serves one user at a time, and a request made while someone watches in the official app interrupts them. The video session sensor shows `busy` when someone else wakes the monitor or takes over the view. Until the monitor goes back to sleep, or for up to two minutes, the app answers playback requests as busy without contacting it. The last video result sensor keeps the reason. A monitor woken by a call or by its own screen also counts as busy.

Open the selected stream in go2rtc, or use a Home Assistant Generic Camera with `http://127.0.0.1:19554/door1.ts` or `http://127.0.0.1:19554/door3.ts` as its stream source. Keep playback on demand. Preloading a stream or requesting a live thumbnail also starts playback. The add-on listens on loopback. Viewers of the selected channel share the session. The session limit is 90 seconds. After a session closes, the panel needs time to return to standby, and a request made before that waits for it.

On the tested ART4W installation, the panel delivered only one video frame in audio and picture mode. In high video mode, both Door1 and Door3 delivered continuous video in local RTSP tests. Use the official app's video mode selector to choose high or low video. The add-on reads the reported mode and exposes it as a diagnostic sensor after each session. It does not change the panel's mode automatically. Mode changes may affect other users of the panel.

The RTSP session closes after a video stall. Reopening may obtain another snapshot. The add-on does not synthesize video frames.

The MQTT camera receives a retained JPEG when the first keyframe arrives. Audio backchannel support is experimental.

## Events and controls

The `MQTT Golmar` sensor indicates subscription status. The server may return an empty device state. State fields appear as they are reported. The doorbell event requires a compatible source. A trusted external receiver can publish this message to `golmar/input/event` with QoS 0 and retain disabled.

```json
{"event_type":"ring","channel":1,"id":"unique-event-id"}
```

Types are `ring`, `call` and `unlock`. Use a unique ID per event. The bridge suppresses duplicates for five minutes and publishes to `golmar/event` and, for rings, `golmar/ring`. No Android notification receiver is bundled.

The relay command topic is `golmar/command/door1_lock1` with payload `OPEN`. Use QoS 0, no retention and restrict access to trusted clients. Commands are serialized and never retried automatically. An accepted response confirms the command result only. A timeout is reported as unknown.

## Transport

The bridge uses the vendor CA for JUS, OAuth and MST. Their certificates do not match the DNS names, so these requests verify the chain without hostname verification. The OpenAPI and MQTT connections verify both. The add-on uses the host network for direct UDP video and loopback RTSP.
