// Home Assistant card for a single, on-demand Golmar portal stream.
const UNAVAILABLE = "Vídeo no disponible · Toca para reintentar";
const BUSY = "Dispositivo ocupado · Toca para reintentar";

class GolmarPortalCard extends HTMLElement {
  constructor() {
    super();
    this.attachShadow({ mode: "open" });
    this._generation = 0;
    this._requested = false;
    this.shadowRoot.innerHTML = `
      <style>
        :host { display: block; }
        ha-card { overflow: hidden; }
        .viewport {
          position: relative; width: 100%; aspect-ratio: 16 / 9;
          min-height: 160px; background: #101114; color: white; overflow: hidden;
        }
        .stage, .poster, .loading, .retry {
          position: absolute; inset: 0; width: 100%; height: 100%;
        }
        .stage > * { display: block; width: 100%; height: 100%; }
        .poster, .retry {
          border: 0; padding: 0; color: white; background: #101114;
          cursor: pointer; font: inherit;
        }
        .poster img { width: 100%; height: 100%; object-fit: cover; }
        .play {
          position: absolute; inset: 0; display: grid; place-items: center;
        }
        .play ha-icon {
          --mdc-icon-size: 32px; padding: 10px; border-radius: 50%;
          background: #000a; color: white;
        }
        .loading, .retry {
          display: flex; flex-direction: column; align-items: center;
          justify-content: center; gap: 12px; background: #101114;
        }
        .loading { pointer-events: none; font-size: 18px; }
        .spinner {
          width: 34px; height: 34px; border: 3px solid #ffffff40;
          border-top-color: white; border-radius: 50%;
          animation: spin 0.9s linear infinite;
        }
        @keyframes spin { to { transform: rotate(360deg); } }
        [hidden] { display: none !important; }
      </style>
      <ha-card>
        <div class="viewport">
          <div class="stage"></div>
          <button class="poster" aria-label="Play portal camera">
            <img alt="" hidden><span class="play" aria-hidden="true"><ha-icon icon="mdi:play"></ha-icon></span>
          </button>
          <div class="loading" role="status" hidden>
            <span class="spinner" aria-hidden="true"></span><span>Cargando…</span>
          </div>
          <button class="retry" hidden></button>
        </div>
      </ha-card>`;
    this._stage = this.shadowRoot.querySelector(".stage");
    this._poster = this.shadowRoot.querySelector(".poster");
    this._loading = this.shadowRoot.querySelector(".loading");
    this._retry = this.shadowRoot.querySelector(".retry");
    this._poster.addEventListener("click", () => this._start());
    this._retry.addEventListener("click", () => this._start());
  }

  setConfig(config) {
    if (!config.selector || !config.doors || !Object.keys(config.doors).length) {
      throw new Error("A selector and door configuration are required");
    }
    this._config = config;
    this._stop();
    this._door = undefined;
    this._requested = false;
    this._update();
  }

  set hass(hass) {
    this._hass = hass;
    if (this._player) this._player.hass = hass;
    this._update();
    const busy = this._busySince();
    if (this._requested && busy && busy !== this._knownBusy) this._fail(BUSY);
  }

  connectedCallback() { this._update(); }

  disconnectedCallback() {
    this._stop();
    this._requested = false;
    this._door = undefined;
  }

  getCardSize() { return 4; }

  _update() {
    if (!this._config || !this._hass || !this.isConnected) return;
    const door = this._hass.states[this._config.selector]?.state;
    if (!this._config.doors[door]) {
      this._stop();
      this._requested = false;
      this._door = undefined;
      this._poster.hidden = true;
      this._retry.hidden = true;
      this._loading.hidden = false;
      return;
    }
    if (door !== this._door) {
      this._stop();
      this._door = door;
      this._showPoster();
    } else if (!this._requested) {
      this._updatePosterImage();
    }
  }

  // When the monitor last reported that it is in use, if it still applies.
  _busySince() {
    const status = this._hass?.states[this._config?.status];
    return status?.state === "busy" ? status.last_changed : undefined;
  }

  _fail(message) {
    this._stop();
    this._knownBusy = this._busySince();
    this._loading.hidden = true;
    this._retry.textContent = message;
    this._retry.hidden = false;
  }

  _updatePosterImage() {
    const entry = this._config.doors[this._door];
    const picture = this._hass.states[entry?.snapshot]?.attributes?.entity_picture;
    const image = this._poster.querySelector("img");
    if (picture && image.getAttribute("src") !== picture) image.src = picture;
    image.hidden = !picture;
  }

  _showPoster() {
    this._requested = false;
    this._loading.hidden = true;
    this._retry.hidden = true;
    this._poster.hidden = false;
    this._updatePosterImage();
  }

  _stop() {
    this._generation++;
    clearTimeout(this._timeout);
    clearTimeout(this._bufferTimer);
    this._events?.abort();
    this._events = null;
    if (this._player) {
      const player = this._player;
      this._player = null;
      player.remove();
      clearTimeout(player.reconnectTID);
      clearTimeout(player.disconnectTID);
      if (player.video && typeof player.ondisconnect === "function") player.ondisconnect();
    }
    this._stage.replaceChildren();
  }

  async _start() {
    const entry = this._config?.doors[this._door];
    if (!entry || !this.isConnected) return;
    this._stop();
    this._requested = true;
    this._knownBusy = this._busySince();
    this._poster.hidden = true;
    this._retry.hidden = true;
    this._loading.hidden = false;
    const generation = this._generation;
    this._timeout = setTimeout(() => {
      if (generation === this._generation) this._fail(UNAVAILABLE);
    }, 60000);
    try {
      await customElements.whenDefined("webrtc-camera");
      if (generation !== this._generation || !this.isConnected) return;
      const player = document.createElement("webrtc-camera");
      player.setConfig({
        ...(entry.stream ? { url: entry.stream } : { entity: entry.camera }), mode: "webrtc,mse,hls", muted: true, intersection: 0
      });
      player.hass = this._hass;
      this._player = player;
      this._stage.appendChild(player);
      const video = player.video;
      if (!video) throw new Error("Video element unavailable");
      this._events = new AbortController();
      const options = { signal: this._events.signal };
      const ready = () => {
        if (generation !== this._generation) return;
        clearTimeout(this._timeout);
        clearTimeout(this._bufferTimer);
        this._loading.hidden = true;
      };
      video.addEventListener("playing", ready, options);
      video.addEventListener("timeupdate", () => {
        if (video.readyState >= 2 && !video.paused) ready();
      }, options);
      video.addEventListener("waiting", () => {
        if (video.paused) return;
        clearTimeout(this._bufferTimer);
        this._bufferTimer = setTimeout(() => {
          if (generation === this._generation) this._loading.hidden = false;
        }, 1200);
      }, options);
    } catch (error) {
      if (generation !== this._generation) return;
      this._fail(UNAVAILABLE);
      console.error("Golmar portal playback failed", error);
    }
  }
}

if (!customElements.get("golmar-portal-card")) {
  customElements.define("golmar-portal-card", GolmarPortalCard);
}
