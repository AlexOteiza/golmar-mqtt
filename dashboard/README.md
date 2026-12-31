# Portal dashboard card

The card requires the WebRTC Camera integration and its dashboard resource, the Golmar MQTT selector, and Home Assistant camera entities for each stream and snapshot. Switching doors closes the previous player and shows the selected door's last snapshot. Tap the image or its play icon to start playback. Leaving the view closes the player.

Copy `golmar-portal-card.js` to `/config/www/` and register `/local/golmar-portal-card.js?v=4` as a JavaScript module under dashboard resources. Increment the version query when updating the file to refresh browser caches.

Example card configuration

```yaml
type: custom:golmar-portal-card
selector: select.portal_portal_camera
status: sensor.portal_video_session
doors:
  Door1:
    camera: camera.127_0_0_1
    stream: golmar_door1
    snapshot: camera.portal_door1_last_image
  Door3:
    camera: camera.127_0_0_1_2
    stream: golmar_door3
    snapshot: camera.portal_door3_last_image
```

The optional `status` is the add-on's video session sensor. With it, the card says that the device is busy as soon as the monitor reports it, instead of loading until it gives up.

The optional `stream` is the name of the door's RTSP source in go2rtc, as described in the app documentation. Playback uses it instead of the `camera` entity. The player can then finish connecting while the monitor wakes up, so it does not miss the first full picture. The panel sends one every 4 seconds.

Use the camera entity IDs from your own Home Assistant installation. The generic camera stream sources should point to the add-on's matching `door1.ts` and `door3.ts` endpoints. Keep stream preloading disabled.
