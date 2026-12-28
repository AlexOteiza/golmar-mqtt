# Golmar MQTT

Home Assistant add-on for a single Golmar G2Call+ monitor. It uses MQTT Discovery for controls and diagnostics, and serves local RTSP on demand. The monitor keeps its normal cloud connection.

[Installation and configuration](golmar_mqtt/DOCS.md) Â· [Home Assistant app repository](https://github.com/AlexOteiza/golmar-mqtt)

## Current capabilities

- G2Call+ device inventory, MQTT device-state subscription and dynamic sensors for reported fields.
- One video session shared by viewers of the same channel. RTSP playback starts the session and the last viewer leaving ends it after a short grace period.
- MQTT cameras show the last image captured during playback. Use go2rtc for live video.
- Independently configurable relay buttons with explicit command results. Door control is opt-in.
- Doorbell and access event entities accept normalized MQTT input. The G2Call+ state subscription is working on the test monitor. Delivery of a real doorbell event through this subscription remains unverified. The bridge does not poll the event history.

## Tested on ART4HW/G2+

Home Assistant OS on a Raspberry Pi 4 registered 19 MQTT entities. The test installation reported Door1 and Door3, each with two relays. The cloud accepted both account topic subscriptions and the device state registration.

Both go2rtc sources returned a JPEG. In this installation the panel delivered one 352 × 288 keyframe per viewing session and continued sending audio. Continuous video is still under investigation. Relay commands were tested with a mock transport. Physical unlocking and actual doorbell delivery remain unverified.

## Development

Copy the `golmar_mqtt` directory to `/addons/local/golmar_mqtt` and run `ha store reload`. After source changes, run `ha addons rebuild local_golmar_mqtt` and restart the add-on. Keep the local configuration directory separate from the checkout. Use one installation per broker.

On Windows, run `./scripts/deploy-local.ps1` from the checkout to copy the app, rebuild and restart it. The script accepts `-Share`, `-Remote`, `-Port` and `-Identity` for the local Samba and SSH endpoints. Use `-CopyOnly` to stage a build without restarting Home Assistant.

The protocol modules in `golmar_mqtt/golmar` are adapted from [Sunek0/ha-golmar-g2call](https://github.com/Sunek0/ha-golmar-g2call/tree/a1b61ac0c573baf44820bd194121841b2c0c1482) under the MIT license. The original copyright and license are included. The MQTT and on-demand video design is inspired by [Ring-MQTT](https://github.com/tsightler/ring-mqtt).

This is an experimental community project. Golmar and Qualvision are trademarks of their respective owners.
