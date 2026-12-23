const featureType = "alsavopro-status-feature";
const modeLabels = {
  heat: "Heat selected",
  cool: "Cool selected",
  auto: "Auto selected",
};

function supportsAlsavoPro(hass, context) {
  const attributes = hass?.states[context?.entity_id]?.attributes;
  return Boolean(attributes && Object.hasOwn(attributes, "configured_mode"));
}

class AlsavoProStatusFeature extends HTMLElement {
  constructor() {
    super();
    const root = this.attachShadow({ mode: "open" });
    const style = document.createElement("style");
    style.textContent = `
      :host { display: block; text-align: center; }
      p { margin: 0; overflow-wrap: anywhere; }
      .fault { color: var(--warning-color, var(--primary-text-color)); font-weight: 600; }
      .mode { color: var(--secondary-text-color); }
      .fault:not([hidden]) + .mode { margin-top: 4px; }
    `;
    this.faultLine = document.createElement("p");
    this.faultLine.className = "fault";
    this.faultLine.setAttribute("aria-live", "polite");
    this.modeLine = document.createElement("p");
    this.modeLine.className = "mode";
    root.append(style, this.faultLine, this.modeLine);
    this.render();
  }

  setConfig() {}

  static getStubConfig() {
    return { type: `custom:${featureType}` };
  }

  set hass(hass) {
    this.homeAssistant = hass;
    this.render();
  }

  set context(context) {
    this.entityId = context?.entity_id;
    this.render();
  }

  set stateObj(state) {
    this.entityId = state?.entity_id ?? this.entityId;
    this.render();
  }

  render() {
    const entity = this.homeAssistant?.states[this.entityId];
    const available = entity && !["unknown", "unavailable"].includes(entity.state);
    const fault = available ? entity.attributes.fault : null;
    const waiting = available && entity.attributes.waiting_for_water_flow;
    const stale = available && entity.attributes.data_stale;
    const mode = available ? modeLabels[entity.attributes.configured_mode] : null;
    const status = [
      waiting ? "Idle" : (entity?.state === "off" && fault ? "Off" : null),
      ...(fault ? fault.split(/[\r\n]+/) : []),
      stale ? "Last known reading" : null,
    ].filter(Boolean);
    this.faultLine.hidden = status.length === 0;
    this.faultLine.textContent = status.join(" · ");
    this.modeLine.hidden = !mode;
    this.modeLine.textContent = mode ?? "";
  }
}

if (!customElements.get(featureType)) {
  customElements.define(featureType, AlsavoProStatusFeature);
  window.customCardFeatures ??= [];
  window.customCardFeatures.push({
    type: featureType,
    name: "AlsavoPro heat pump status",
    isSupported: supportsAlsavoPro,
    supported: (state) => Boolean(state?.attributes && Object.hasOwn(state.attributes, "configured_mode")),
  });
}
