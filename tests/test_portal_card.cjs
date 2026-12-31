const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");

function loadCard() {
  const players = [];
  class Element extends EventTarget {
    constructor() {
      super();
      this.hidden = false;
      this.image = { getAttribute: () => null };
    }
    querySelector() { return this.image; }
    appendChild(player) { player.video = new Element(); }
    replaceChildren() {}
  }
  class CardBase extends Element {
    constructor() { super(); this.isConnected = true; }
    attachShadow() {
      const elements = Object.fromEntries(
        [".stage", ".poster", ".loading", ".retry"].map(name => [name, new Element()])
      );
      this.shadowRoot = { querySelector: name => elements[name] };
    }
  }
  class Player extends Element {
    setConfig(config) { this.config = config; }
    remove() { this.removed = true; }
    ondisconnect() { this.closed = true; }
  }
  let Card;
  const customElements = {
    get: () => undefined,
    define: (_name, value) => { Card = value; },
    whenDefined: async () => {}
  };
  const document = { createElement: () => {
    const player = new Player();
    players.push(player);
    return player;
  }};
  const source = fs.readFileSync(path.join(__dirname, "../dashboard/golmar-portal-card.js"), "utf8");
  vm.runInNewContext(source, {
    HTMLElement: CardBase, customElements, document, AbortController,
    setTimeout, clearTimeout, console
  });
  return { card: new Card(), players };
}

const settle = () => new Promise(resolve => setImmediate(resolve));

test("a busy monitor is shown at once and a tap retries", async () => {
  const { card, players } = loadCard();
  card.setConfig({ selector: "select.portal", status: "sensor.video", doors: {
    Door1: { camera: "camera.one", snapshot: "camera.image1" }
  }});
  const report = (state, last_changed) => {
    card.hass = { states: {
      "select.portal": { state: "Door1" }, "sensor.video": { state, last_changed }
    }};
  };
  report("busy", "1");
  assert.equal(card._poster.hidden, false);
  card._poster.dispatchEvent(new Event("click"));
  await settle();
  report("busy", "1");
  assert.equal(card._loading.hidden, false);
  report("connecting", "2");
  report("busy", "3");
  assert.equal(players[0].removed, true);
  assert.equal(card._loading.hidden, true);
  assert.equal(card._retry.hidden, false);
  assert.match(card._retry.textContent, /^Dispositivo ocupado/);
  card._retry.dispatchEvent(new Event("click"));
  await settle();
  report("busy", "3");
  assert.equal(players.length, 2);
  assert.equal(card._retry.hidden, true);
  assert.equal(card._loading.hidden, false);
  players[1].video.dispatchEvent(new Event("playing"));
  report("live", "4");
  assert.equal(card._loading.hidden, true);
  card.disconnectedCallback();
});

test("switching shows the selected snapshot and waits for a tap", async () => {
  const { card, players } = loadCard();
  card.setConfig({ selector: "select.portal", doors: {
    Door1: { camera: "camera.one", snapshot: "camera.image1" },
    Door3: { camera: "camera.three", stream: "golmar_door3", snapshot: "camera.image3" }
  }});
  const selectDoor = door => {
    card.hass = { states: {
      "select.portal": { state: door },
      "camera.image1": { attributes: { entity_picture: "/one.jpg" } },
      "camera.image3": { attributes: { entity_picture: "/three.jpg" } }
    }};
  };
  selectDoor("Door1");
  assert.equal(card._poster.image.src, "/one.jpg");
  selectDoor("Door3");
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(card._poster.image.src, "/three.jpg");
  assert.equal(card._poster.hidden, false);
  assert.equal(card._loading.hidden, true);
  assert.equal(players.length, 0);
  selectDoor("Door1");
  card._poster.dispatchEvent(new Event("click"));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(players[0].config.entity, "camera.one");
  assert.equal(card._loading.hidden, false);
  players[0].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, true);
  selectDoor("Door3");
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(players[0].closed, true);
  assert.equal(players[0].removed, true);
  assert.equal(players.length, 1);
  assert.equal(card._poster.image.src, "/three.jpg");
  assert.equal(card._poster.hidden, false);
  assert.equal(card._loading.hidden, true);
  card._poster.dispatchEvent(new Event("click"));
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(players[1].config.url, "golmar_door3");
  assert.equal(players[1].config.entity, undefined);
  assert.equal(card._loading.hidden, false);
  players[0].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, false);
  players[1].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, true);
  card.disconnectedCallback();
  assert.equal(players[1].closed, true);
});
