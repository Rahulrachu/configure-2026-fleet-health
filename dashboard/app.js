/* Fleet Health dashboard: live via Server-Sent Events from alerts_api (/api/stream). No build step. */
(() => {
  "use strict";
  const $ = (s) => document.querySelector(s);
  const COLORS = { healthy: "#34d399", watch: "#fbbf24", critical: "#fb7185", offline: "#64748b" };
  const ZONE_STYLE = {
    restricted: { color: "#fb7185", fillColor: "#fb7185", fillOpacity: 0.12, weight: 1.6, dashArray: "5 5" },
    depot: { color: "#5eead4", fillColor: "#5eead4", fillOpacity: 0.08, weight: 1.4 },
    speed_zone: { color: "#fbbf24", fillColor: "#fbbf24", fillOpacity: 0.09, weight: 1.4, dashArray: "2 5" },
    customer: { color: "#818cf8", fillColor: "#818cf8", fillOpacity: 0.09, weight: 1.4 },
  };
  const COMP_LABEL = { thermal: "Thermal", electrical: "Electrical", tyres: "Tyres", brakes: "Brakes", diagnostics: "Diagnostics", driving: "Driving" };
  const ICONS = {
    health: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 12h4l2-5 4 10 2-5h6"/></svg>',
    geofence: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 21s-7-6.2-7-11.5A7 7 0 0 1 19 9.5C19 14.8 12 21 12 21z"/><circle cx="12" cy="9.5" r="2.5"/></svg>',
    predictive: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 17l6-6 4 4 8-8"/><path d="M15 7h6v6"/></svg>',
    connectivity: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 8.8a15 15 0 0 1 20 0M5 12.5a10 10 0 0 1 14 0M8.5 16a5 5 0 0 1 7 0"/><circle cx="12" cy="19.5" r="1"/></svg>',
    resolved: '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12.5l4.5 4.5L19 7.5"/></svg>',
  };

  const state = { vehicles: new Map(), alerts: [], markers: new Map(), trails: new Map(), selected: null,
                  sort: "score", filter: "all", query: "", totals: [], fitted: false, history: new Map() };

  // ----------------------------------------------------------------- map
  const map = L.map("map", { zoomControl: false, attributionControl: true, preferCanvas: false }).setView([12.975, 77.63], 12);
  L.control.zoom({ position: "bottomright" }).addTo(map);
  // Basemap: keyless Esri Dark Gray Canvas (+ labels). If it fails (blocked network), fall back to
  // OpenStreetMap rendered dark via CSS; if that fails too, the blueprint grid background still shows.
  const ESRI = "https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/";
  const ESRI_ATTR = 'Tiles &copy; <a href="https://www.esri.com/">Esri</a> · HERE, Garmin, &copy; <a href="https://www.openstreetmap.org/copyright">OSM</a>';
  let tileErrors = 0, fellBack = false;
  const base = L.tileLayer(ESRI + "World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}", { maxZoom: 16, attribution: ESRI_ATTR, className: "esri-dark" }).addTo(map);
  map.createPane("labels").style.zIndex = 350;
  map.getPane("labels").style.pointerEvents = "none";
  const labels = L.tileLayer(ESRI + "World_Dark_Gray_Reference/MapServer/tile/{z}/{y}/{x}", { maxZoom: 16, pane: "labels", opacity: 0.8 }).addTo(map);
  base.on("tileerror", () => {
    if (fellBack || ++tileErrors < 6) return;
    fellBack = true;
    map.removeLayer(base); map.removeLayer(labels);
    L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", { maxZoom: 19, className: "osm-dark",
      attribution: '&copy; <a href="https://www.openstreetmap.org/copyright">OpenStreetMap</a>' }).addTo(map);
  });
  const trailLayer = L.layerGroup().addTo(map);
  const syncLabels = () => map.getContainer().classList.toggle("hide-gf-labels", map.getZoom() < 13);
  map.on("zoomend", syncLabels); syncLabels();
  const zoneLayer = L.layerGroup().addTo(map);

  function drawGeofences(list) {
    zoneLayer.clearLayers();
    for (const g of list) {
      const poly = L.polygon(g.polygon, ZONE_STYLE[g.kind] || ZONE_STYLE.customer).addTo(zoneLayer);
      poly.bindTooltip(g.name + (g.speed_limit_kph ? ` · ${g.speed_limit_kph} km/h` : ""), { permanent: true, direction: "center", className: "gf-label" });
    }
  }

  function markerHtml(v) {
    const st = v.online === false ? "offline" : v.status || "healthy";
    const sel = state.selected === v.vehicle_id ? " sel" : "";
    const hdg = (v.position && v.position.heading_deg) || 0;
    const label = state.selected === v.vehicle_id || st === "critical" || st === "offline" ? `<div class="vm-label">${v.vehicle_id.slice(-4)} · ${Math.round(v.score ?? 0)}</div>` : "";
    return `<div class="vm ${st}${sel}"><div class="halo"></div><div class="arrow" style="transform:rotate(${hdg}deg)"></div><div class="core"></div>${label}</div>`;
  }

  function upsertMarker(v) {
    if (!v.position || v.position.lat == null) return;
    const ll = [v.position.lat, v.position.lon];
    let m = state.markers.get(v.vehicle_id);
    const icon = L.divIcon({ className: "", html: markerHtml(v), iconSize: [34, 34], iconAnchor: [17, 17] });
    if (!m) {
      m = L.marker(ll, { icon, riseOnHover: true }).addTo(map);
      m.on("click", () => select(v.vehicle_id));
      state.markers.set(v.vehicle_id, m);
    } else {
      m.setLatLng(ll);
      m.setIcon(icon);
    }
    m.setZIndexOffset(v.status === "critical" || v.online === false ? 1000 : state.selected === v.vehicle_id ? 2000 : 0);
    let t = state.trails.get(v.vehicle_id);
    const col = COLORS[v.online === false ? "offline" : v.status] || COLORS.healthy;
    if (!t) { t = L.polyline(v.trail || [], { color: col, weight: 2, opacity: 0.35 }).addTo(trailLayer); state.trails.set(v.vehicle_id, t); }
    else { t.setLatLngs(v.trail || []); t.setStyle({ color: col }); }
  }

  // ----------------------------------------------------------------- helpers
  const scoreColor = (s) => (s >= 80 ? COLORS.healthy : s >= 60 ? COLORS.watch : COLORS.critical);
  const fmt = (n, d = 0) => (n == null || isNaN(n) ? "—" : Number(n).toLocaleString("en-IN", { maximumFractionDigits: d, minimumFractionDigits: d }));
  const ago = (ts) => { const s = Math.max(0, (Date.now() - ts) / 1000); return s < 60 ? `${Math.floor(s)}s` : s < 3600 ? `${Math.floor(s / 60)}m` : `${Math.floor(s / 3600)}h`; };
  const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

  function miniRing(score, status) {
    const c = 2 * Math.PI * 16, off = c * (1 - Math.max(0, Math.min(100, score || 0)) / 100);
    const col = status === "offline" ? COLORS.offline : scoreColor(score);
    return `<div class="mini-ring"><svg viewBox="0 0 42 42"><circle cx="21" cy="21" r="16" fill="none" stroke="rgba(255,255,255,.07)" stroke-width="3.5"/><circle cx="21" cy="21" r="16" fill="none" stroke="${col}" stroke-width="3.5" stroke-linecap="round" stroke-dasharray="${c}" stroke-dashoffset="${off}" style="transition:stroke-dashoffset .6s"/></svg><b style="color:${col}">${fmt(score)}</b></div>`;
  }

  // ----------------------------------------------------------------- fleet list
  function renderFleet() {
    const list = $("#vehicle-list");
    let vs = [...state.vehicles.values()].filter((v) => v.score != null);
    const q = state.query.toLowerCase();
    if (q) vs = vs.filter((v) => (v.vehicle_id + " " + (v.meta?.driver || "") + " " + (v.meta?.model || "")).toLowerCase().includes(q));
    vs.sort(state.sort === "id" ? (a, b) => a.vehicle_id.localeCompare(b.vehicle_id) : (a, b) => (b.online === false) - (a.online === false) || a.score - b.score);
    $("#fleet-count").textContent = state.vehicles.size;
    if (!vs.length) { list.innerHTML = `<li class="empty">${q ? "No match." : "Waiting for the first health snapshot on <code>vehicle-health</code>…"}</li>`; return; }
    list.innerHTML = vs.map((v) => {
      const st = v.online === false ? "offline" : v.status;
      const comps = v.components || {};
      const bars = Object.keys(COMP_LABEL).map((k) => `<i title="${COMP_LABEL[k]} ${fmt(comps[k])}" style="background:${scoreColor(comps[k] ?? 100)}"></i>`).join("");
      const crit = (v.active_alerts || []).length;
      const flag = st === "offline" || st === "critical" ? '<span class="flag"></span>' : crit ? '<span class="flag warning"></span>' : "";
      return `<li class="v ${state.selected === v.vehicle_id ? "sel" : ""}" data-id="${esc(v.vehicle_id)}">
        ${miniRing(v.score, st)}
        <div><div class="v-id">${esc(v.vehicle_id)}</div><div class="v-sub">${esc(v.meta?.driver || "")} · ${esc(v.meta?.model || "")}</div><div class="v-bars">${bars}</div></div>
        <div class="v-right"><div class="v-speed">${st === "offline" ? '<span style="color:#64748b">OFFLINE</span>' : fmt(v.position?.speed_kph) + "<span> km/h</span>"}</div>
        <div class="v-flags">${flag}<span class="pt ${esc(v.meta?.powertrain)}">${esc(v.meta?.powertrain || "")}</span></div></div></li>`;
    }).join("");
  }
  $("#vehicle-list").addEventListener("click", (e) => { const li = e.target.closest(".v"); if (li) select(li.dataset.id, true); });
  $("#search").addEventListener("input", (e) => { state.query = e.target.value; renderFleet(); });
  document.querySelectorAll(".seg button").forEach((b) => b.addEventListener("click", () => {
    document.querySelectorAll(".seg button").forEach((x) => x.classList.toggle("on", x === b)); state.sort = b.dataset.sort; renderFleet();
  }));

  // ----------------------------------------------------------------- alerts feed
  function alertMatches(a) {
    const f = state.filter;
    return f === "all" || (f === "critical" ? a.severity === "critical" : a.category === f);
  }
  function alertHtml(a) {
    const sev = a.state === "resolved" ? "resolved" : a.severity;
    const ico = a.state === "resolved" ? ICONS.resolved : ICONS[a.category] || ICONS.health;
    const fresh = Date.now() - (a.ts || 0) < 20000 ? " fresh" : "";
    return `<li class="a ${sev}${fresh}${a.acknowledged ? " acked" : ""}" data-v="${esc(a.vehicle_id)}" data-id="${esc(a.alert_id)}">
      <div class="a-ico">${ico}</div>
      <div><div class="a-top"><div class="a-title">${esc(a.title)}</div><div class="a-time" data-ts="${a.ts}">${ago(a.ts)}</div></div>
      <div class="a-msg">${esc(a.message)}</div>
      <div class="a-meta"><span class="a-veh">${esc(a.vehicle_id)}</span><span class="a-cat">${esc(a.category)}${a.geofence ? " · " + esc(a.geofence.name) : ""}</span>
      ${a.state === "open" && !a.acknowledged && a.severity !== "info" ? '<button class="a-ack">Ack</button>' : ""}</div></div></li>`;
  }
  function renderAlerts() {
    const items = state.alerts.filter(alertMatches).slice(0, 120);
    $("#alert-count").textContent = state.alerts.length;
    $("#alert-list").innerHTML = items.length ? items.map(alertHtml).join("") : '<li class="empty">No alerts in this view. The fleet is quiet.</li>';
  }
  $("#alert-list").addEventListener("click", async (e) => {
    const li = e.target.closest(".a"); if (!li) return;
    if (e.target.classList.contains("a-ack")) {
      e.stopPropagation();
      const r = await fetch(`/api/alerts/${li.dataset.id}/ack`, { method: "POST" });
      if (r.ok) { const a = state.alerts.find((x) => x.alert_id === li.dataset.id); if (a) a.acknowledged = true; renderAlerts(); }
      return;
    }
    select(li.dataset.v, true);
  });
  document.querySelectorAll("#chips button").forEach((b) => b.addEventListener("click", () => {
    document.querySelectorAll("#chips button").forEach((x) => x.classList.toggle("on", x === b)); state.filter = b.dataset.f; renderAlerts();
  }));

  function toast(a) {
    const el = document.createElement("div");
    el.className = "toast";
    el.innerHTML = `<i></i><div><b>${esc(a.title)}</b> · <span style="display:inline;font-family:var(--mono)">${esc(a.vehicle_id)}</span><span>${esc(a.message)}</span></div>`;
    $("#toasts").prepend(el);
    setTimeout(() => el.remove(), 4700);
  }

  // ----------------------------------------------------------------- drawer
  function select(id, fly) {
    state.selected = id;
    const v = state.vehicles.get(id);
    if (!v) return;
    $("#drawer").classList.add("open");
    $("#drawer").setAttribute("aria-hidden", "false");
    if (fly && v.position) map.flyTo([v.position.lat, v.position.lon], Math.max(map.getZoom(), 14), { duration: 0.9 });
    for (const x of state.vehicles.values()) upsertMarker(x);
    renderFleet();
    renderDrawer();
  }
  $("#drawer-close").addEventListener("click", () => {
    state.selected = null; $("#drawer").classList.remove("open"); $("#drawer").setAttribute("aria-hidden", "true");
    for (const x of state.vehicles.values()) upsertMarker(x); renderFleet();
  });

  function sig(label, val, unit, cls = "") { return `<div class="sig ${cls}"><span>${label}</span><b>${val}<small>${unit}</small></b></div>`; }

  function renderDrawer() {
    const v = state.vehicles.get(state.selected);
    if (!v) return;
    const st = v.online === false ? "offline" : v.status;
    const col = st === "offline" ? COLORS.offline : scoreColor(v.score);
    const g = $("#d-gauge"); const C = 314.16;
    g.style.strokeDashoffset = C * (1 - (v.score || 0) / 100); g.style.stroke = col;
    $("#d-score").textContent = fmt(v.score); $("#d-score").style.color = col;
    $("#d-status").textContent = st;
    $("#d-title").textContent = v.vehicle_id;
    $("#d-sub").innerHTML = `${esc(v.meta?.model)}<br>${esc(v.meta?.driver)} · ${esc(v.meta?.route)}`;
    const tags = [];
    tags.push(`<span class="tag">${esc(v.meta?.powertrain || "")}</span>`);
    for (const a of v.active_alerts || []) tags.push(`<span class="tag ${/OVERHEAT|BREACH|DEGRADED|LOST|OIL|DTC/.test(a) ? "critical" : "warning"}">${esc(a.replace(/_/g, " ").toLowerCase().replace("predict ", "predicted ").replace("tire", "tyre"))}</span>`);
    for (const z of v.zones || []) tags.push(`<span class="tag zone">in ${esc(z.replace("gf-", ""))}</span>`);
    $("#d-tags").innerHTML = tags.join("");
    const comps = v.components || {};
    $("#d-components").innerHTML = Object.keys(COMP_LABEL).map((k) => `<div class="comp"><span>${COMP_LABEL[k]}</span><div class="bar"><i style="width:${comps[k] ?? 0}%;background:${scoreColor(comps[k] ?? 0)}"></i></div><b>${fmt(comps[k])}</b></div>`).join("");
    const s = v.signals || {}; const tp = s.tire_pressure_kpa || {}; const minTp = Object.values(tp).length ? Math.min(...Object.values(tp)) : null;
    const cells = [sig("Speed", fmt(v.position?.speed_kph), "km/h")];
    if (s.engine_coolant_temp_c != null) cells.push(sig("Coolant", fmt(s.engine_coolant_temp_c, 1), "°C", s.engine_coolant_temp_c >= 110 ? "bad" : s.engine_coolant_temp_c >= 100 ? "warn" : ""));
    if (s.battery_pack_temp_c != null) cells.push(sig("Pack temp", fmt(s.battery_pack_temp_c, 1), "°C", s.battery_pack_temp_c >= 52 ? "bad" : s.battery_pack_temp_c >= 42 ? "warn" : ""));
    if (s.oil_pressure_kpa != null) cells.push(sig("Oil", fmt(s.oil_pressure_kpa), "kPa", s.oil_pressure_kpa < 100 ? "bad" : ""));
    if (s.battery_soc_pct != null) cells.push(sig("SoC", fmt(s.battery_soc_pct), "%", s.battery_soc_pct < 15 ? "bad" : s.battery_soc_pct < 25 ? "warn" : ""));
    if (s.fuel_level_pct != null) cells.push(sig("Fuel", fmt(s.fuel_level_pct), "%"));
    cells.push(sig("12V", fmt(s.aux_battery_v, 2), "V", s.aux_battery_v < 11.8 ? "bad" : ""));
    cells.push(sig("Min tyre", fmt(minTp), "kPa", minTp != null && minTp < 434 ? "bad" : minTp != null && minTp < 496 ? "warn" : ""));
    cells.push(sig("Brake pad", fmt(s.brake_pad_mm, 1), "mm", s.brake_pad_mm < 3 ? "warn" : ""));
    cells.push(sig("RPM", fmt(s.rpm), ""));
    if ((s.dtc || []).length) cells.push(sig("DTC", esc(s.dtc.join(" ")), "", "bad"));
    $("#d-signals").innerHTML = cells.slice(0, 9).join("");
    // history sparkline
    const h = (state.history.get(v.vehicle_id) || []).slice(-180);
    if (h.length > 1) {
      const W = 300, H = 70, xs = (i) => (i / (h.length - 1)) * W, ys = (s) => H - (s / 100) * H;
      const line = h.map((p, i) => `${i ? "L" : "M"}${xs(i).toFixed(1)},${ys(p).toFixed(1)}`).join("");
      $("#d-hist-line").setAttribute("d", line); $("#d-hist-area").setAttribute("d", `${line}L${W},${H}L0,${H}Z`);
      $("#d-hist-line").style.stroke = col; $("#d-hist-area").style.fill = col + "1f";
    }
    const p = v.predictions || {}; const pr = [];
    if (p.tyre_critical_in_min != null) pr.push(`Tyre reaches critical in <b>~${fmt(p.tyre_critical_in_min, 1)} min</b>`);
    if (p.overheat_in_min != null) pr.push(`Thermal limit in <b>~${fmt(p.overheat_in_min, 1)} min</b>`);
    $("#d-pred").innerHTML = pr.length ? pr.map((x) => `<div>↗ ${x}</div>`).join("") : '<div style="color:#5b6577">No degradation trend detected.</div>';
  }

  // ----------------------------------------------------------------- KPIs / stats
  function renderStats(s) {
    for (const k of ["tracking", "health", "geofence"]) {
      const topic = s.topics[k]; const r = s.rates_per_s[topic] ?? 0;
      $(`#rate-${k}`).textContent = fmt(r, 1);
      document.querySelector(`[data-topic="${k}"]`).textContent = topic;
      $(`#pn-${k}`).classList.toggle("flowing", r > 0 || (k === "geofence" && s.kafka.live));
    }
    $("#lat-p50").textContent = fmt(s.latency_ms.e2e_p50);
    $("#lat-p95").textContent = `p95 ${fmt(s.latency_ms.e2e_p95)}`;
    const f = s.fleet;
    $("#kpi-health").textContent = fmt(f.avg_health, 1);
    const ring = $("#kpi-ring"); ring.style.strokeDashoffset = 113.1 * (1 - (f.avg_health || 0) / 100); ring.style.stroke = scoreColor(f.avg_health || 0);
    $("#kpi-online").textContent = f.online; $("#kpi-total").textContent = `/${f.vehicles}`;
    $("#kpi-status").innerHTML = `<i class="healthy"></i>${f.by_status.healthy} <i class="watch"></i>${f.by_status.watch} <i class="critical"></i>${f.by_status.critical}`;
    $("#kpi-critical").textContent = f.open_critical; $("#kpi-open").textContent = `of ${f.open_alerts} open`;
    $("#kpi-critical").closest(".kpi").classList.toggle("zero", f.open_critical === 0);
    const total = s.totals[s.topics.tracking] || 0;
    $("#kpi-total-events").textContent = fmt(total);
    state.totals.push(s.rates_per_s[s.topics.tracking] || 0); if (state.totals.length > 60) state.totals.shift();
    const mx = Math.max(1, ...state.totals) * 1.35, W = 120, H = 34;
    const line = state.totals.map((r, i) => `${i ? "L" : "M"}${((i / Math.max(1, state.totals.length - 1)) * W).toFixed(1)},${(H - 2 - (r / mx) * (H - 6)).toFixed(1)}`).join("");
    $("#spark-line").setAttribute("d", line); $("#spark-area").setAttribute("d", `${line}L${W},${H}L0,${H}Z`);
    const tot = f.vehicles || 1, sb = $("#status-bar").children;
    sb[0].style.flex = f.by_status.healthy / tot; sb[1].style.flex = f.by_status.watch / tot; sb[2].style.flex = f.by_status.critical / tot;
    setLive(s.kafka.live ? "on" : "off", s.kafka.live ? "LIVE" : "NO DATA");
  }
  function setLive(cls, txt) { const el = $("#live"); el.className = "live " + cls; el.querySelector("b").textContent = txt; }

  // ----------------------------------------------------------------- ingest
  function applyVehicles(list) {
    for (const v of list) {
      state.vehicles.set(v.vehicle_id, v);
      const h = state.history.get(v.vehicle_id) || [];
      h.push(v.score); if (h.length > 180) h.shift(); state.history.set(v.vehicle_id, h);
      upsertMarker(v);
    }
    if (!state.fitted && state.markers.size >= 3) {
      state.fitted = true;
      const b = L.latLngBounds([...state.markers.values()].map((m) => m.getLatLng()));
      map.fitBounds(b.pad(0.15), { maxZoom: 13 });
    }
    renderFleet();
    if (state.selected) renderDrawer();
  }
  function applyAlerts(list, initial) {
    for (const a of list) {
      const i = state.alerts.findIndex((x) => x.alert_id === a.alert_id);
      if (i >= 0) state.alerts[i] = a; else state.alerts.unshift(a);
      if (!initial && a.state === "open" && a.severity === "critical" && !a.escalated_seen) toast(a);
    }
    state.alerts.sort((x, y) => (y.seq || 0) - (x.seq || 0));
    if (state.alerts.length > 400) state.alerts.length = 400;
    renderAlerts();
  }

  // ----------------------------------------------------------------- SSE
  let es, retry = 1000;
  function connect() {
    setLive("", "CONNECTING");
    es = new EventSource("/api/stream");
    es.addEventListener("init", (e) => {
      retry = 1000;
      const d = JSON.parse(e.data);
      drawGeofences(d.geofences || []);
      applyVehicles(d.vehicles || []);
      state.alerts = [];
      applyAlerts(d.alerts || [], true);
      renderStats(d.stats);
    });
    es.addEventListener("vehicles", (e) => applyVehicles(JSON.parse(e.data)));
    es.addEventListener("alerts", (e) => applyAlerts(JSON.parse(e.data), false));
    es.addEventListener("stats", (e) => renderStats(JSON.parse(e.data)));
    es.onerror = () => { setLive("off", "RECONNECTING"); es.close(); setTimeout(connect, retry); retry = Math.min(retry * 2, 10000); };
  }
  connect();

  // clock + relative times
  setInterval(() => {
    $("#clock").textContent = new Date().toLocaleTimeString("en-GB", { timeZone: "Asia/Kolkata", hour12: false });
    document.querySelectorAll(".a-time").forEach((el) => (el.textContent = ago(+el.dataset.ts)));
  }, 1000);
})();
