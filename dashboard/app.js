// Dashboard: reads the API every 60 s and paints every station on the map.
const API = (window.API_URL || "").replace(/\/$/, "");
const REFRESH_MS = 60000;
const COLORS = { red: "#c0392b", amber: "#e08e0b", green: "#1e7a4c", gray: "#9aa39e" };

const map = L.map("map").setView([19.4135, -99.1680], 13);
L.tileLayer("https://{s}.tile.openstreetmap.org/{z}/{x}/{y}.png", {
  maxZoom: 19,
  attribution: "&copy; OpenStreetMap contributors",
}).addTo(map);

const markers = new Map();
const fmt = new Intl.NumberFormat("es-MX");
let selectedId = null;

function colorFor(s) {
  if (!s.is_installed || !s.is_renting) return COLORS.gray;
  if (s.bikes === 0) return COLORS.red;
  if (s.bikes <= 3) return COLORS.amber;
  return COLORS.green;
}

function escapeHtml(text) {
  const div = document.createElement("div");
  div.textContent = text ?? "";
  return div.innerHTML;
}

function minutesSince(epochSeconds) {
  return Math.max(0, Math.round((Date.now() / 1000 - epochSeconds) / 60));
}

async function getJson(path) {
  const res = await fetch(`${API}${path}`);
  if (!res.ok) throw new Error(`${path} -> HTTP ${res.status}`);
  return res.json();
}

async function refresh() {
  try {
    const { summary, stations } = await getJson("/stations");
    document.getElementById("k-bikes").textContent = fmt.format(summary.bikes_available);
    document.getElementById("k-docks").textContent = fmt.format(summary.docks_available);
    document.getElementById("k-active").textContent = `${fmt.format(summary.active_stations)} / ${fmt.format(summary.stations)}`;
    document.getElementById("k-empty").textContent = fmt.format(summary.empty_stations);
    if (summary.last_update_ms) {
      const t = new Date(summary.last_update_ms);
      document.getElementById("updated").textContent = `Último dato: ${t.toLocaleTimeString("es-MX")}`;
    }

    for (const s of stations) {
      if (s.lat == null || s.lon == null) continue;
      const style = { radius: 6, color: "#fff", weight: 1, fillColor: colorFor(s), fillOpacity: 0.9 };
      let m = markers.get(s.station_id);
      if (!m) {
        m = L.circleMarker([s.lat, s.lon], style).addTo(map);
        m.on("click", () => showDetail(s.station_id));
        markers.set(s.station_id, m);
      } else {
        m.setStyle(style);
      }
      m.station = s;
      m.bindTooltip(`${escapeHtml(s.name || "Estación " + s.station_id)}<br>${s.bikes} bicis · ${s.docks} anclajes`);
    }
    if (selectedId) showDetail(selectedId, false);
  } catch (err) {
    document.getElementById("updated").textContent = `No se pudo cargar: ${err.message}`;
  }
}

function sparkline(points) {
  if (points.length < 2) return "<p class='hint'>Todavía no hay suficiente historial.</p>";
  const w = 280, h = 100, pad = 14;
  const t0 = points[0].ts, t1 = points[points.length - 1].ts;
  const maxB = Math.max(1, ...points.map(p => p.bikes));
  const x = t => pad + ((t - t0) / Math.max(1, t1 - t0)) * (w - 2 * pad);
  const y = b => h - pad - (b / maxB) * (h - 2 * pad);
  // Step line: the value holds until the next change
  let d = `M${x(points[0].ts)},${y(points[0].bikes)}`;
  for (let i = 1; i < points.length; i++) {
    d += ` H${x(points[i].ts)} V${y(points[i].bikes)}`;
  }
  return `<svg class="spark" viewBox="0 0 ${w} ${h}" role="img" aria-label="Bicis disponibles en el tiempo">
    <path d="${d}"></path>
    <text x="${pad}" y="10">${maxB} bicis</text>
    <text x="${pad}" y="${h - 2}">${new Date(t0).toLocaleTimeString("es-MX", { hour: "2-digit", minute: "2-digit" })}</text>
    <text x="${w - pad}" y="${h - 2}" text-anchor="end">ahora</text>
  </svg>`;
}

async function showDetail(stationId, loadHistory = true) {
  selectedId = stationId;
  document.querySelector("#detail .hint")?.remove();
  const s = markers.get(stationId)?.station;
  if (!s) return;
  const status = !s.is_installed || !s.is_renting ? "Fuera de servicio"
    : s.bikes === 0 ? `Sin bicis desde hace ${minutesSince(s.empty_since)} min` : "En servicio";
  const body = document.getElementById("detail-body");
  const previousHistory = document.getElementById("history")?.innerHTML;
  body.innerHTML = `
    <h2>${escapeHtml(s.name || "Estación " + s.station_id)}</h2>
    <div class="stat-row"><span>Bicis disponibles</span><b>${s.bikes}</b></div>
    <div class="stat-row"><span>Anclajes libres</span><b>${s.docks}</b></div>
    <div class="stat-row"><span>Capacidad</span><b>${s.capacity ?? "–"}</b></div>
    <div class="stat-row"><span>Estado</span><b>${status}</b></div>
    <div id="history"><p class="hint">Cargando historial…</p></div>`;
  if (!loadHistory && previousHistory) {
    document.getElementById("history").innerHTML = previousHistory;
    return;
  }
  try {
    const { points } = await getJson(`/stations/${encodeURIComponent(stationId)}/history?hours=24`);
    if (selectedId === stationId) document.getElementById("history").innerHTML = sparkline(points);
  } catch (err) {
    document.getElementById("history").innerHTML = `<p class="hint">No se pudo cargar el historial.</p>`;
  }
}

refresh();
setInterval(refresh, REFRESH_MS);
