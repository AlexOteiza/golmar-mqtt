const test = require("node:test");
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const path = require("node:path");

test("switching closes the old player and waits for the new video", async () => {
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
  const card = new Card();
  card.setConfig({ selector: "select.portal", doors: {
    Door1: { camera: "camera.one", snapshot: "camera.image1" },
    Door3: { camera: "camera.three", snapshot: "camera.image3" }
  }});
  card.hass = { states: { "select.portal": { state: "Door1" } } };
  assert.equal(players.length, 0);
  await card._start();
  assert.equal(card._loading.hidden, false);
  players[0].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, true);
  card.hass = { states: { "select.portal": { state: "Door3" } } };
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(players[0].closed, true);
  assert.equal(players[0].removed, true);
  assert.equal(players[1].config.entity, "camera.three");
  assert.equal(card._loading.hidden, false);
  players[0].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, false);
  players[1].video.dispatchEvent(new Event("playing"));
  assert.equal(card._loading.hidden, true);
  card.disconnectedCallback();
  assert.equal(players[1].closed, true);
});
