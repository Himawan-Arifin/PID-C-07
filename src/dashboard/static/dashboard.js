const zoneFilter = document.getElementById("zone-filter");
const daysFilter = document.getElementById("days-filter");
const statusLabel = document.getElementById("connection-status");
const updatedLabel = document.getElementById("last-updated");

function escapeHtml(value) {
  return String(value ?? "").replace(/[&<>"']/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  }[char]));
}

function formatNumber(value, digits = 1) {
  return value == null ? "—" : Number(value).toFixed(digits);
}

function formatTime(value) {
  if (!value) return "Belum ada data";
  return new Date(value).toLocaleString("id-ID", {
    day: "2-digit", month: "short", hour: "2-digit", minute: "2-digit"
  });
}

function metricClass(value, min, max) {
  if (value == null) return "muted";
  return Number(value) < min || Number(value) > max ? "metric-warn" : "metric-good";
}

function durationClass(value) {
  if (value == null) return "muted";
  return Number(value) > 0 ? "metric-warn" : "metric-good";
}

async function getJson(url) {
  const response = await fetch(url, { headers: { Accept: "application/json" } });
  if (!response.ok) {
    const body = await response.json().catch(() => ({}));
    throw new Error(body.error || `HTTP ${response.status}`);
  }
  return response.json();
}

function updateZoneOptions(zones) {
  const selected = zoneFilter.value;
  const current = new Set(Array.from(zoneFilter.options, (option) => option.value));
  zones.forEach((zone) => {
    if (current.has(zone.zone_id)) return;
    const option = document.createElement("option");
    option.value = zone.zone_id;
    option.textContent = zone.zone_id;
    zoneFilter.append(option);
  });
  if (zones.some((zone) => zone.zone_id === selected)) zoneFilter.value = selected;
}

function renderZones(zones) {
  document.getElementById("zone-count").innerHTML =
    `${zones.length}<span class="summary-unit">bed</span>`;
  updateZoneOptions(zones);
  const body = document.getElementById("zone-rows");
  if (!zones.length) {
    body.innerHTML = '<tr><td class="empty-state" colspan="10">Dimensi zona belum tersedia.</td></tr>';
    return;
  }
  body.innerHTML = zones.map((zone) => `
    <tr>
      <td><span class="zone-name">${escapeHtml(zone.zone_id)}</span><span class="zone-crop">${escapeHtml(zone.crop_name || zone.zone_name || "Greenhouse")}</span></td>
      <td class="${metricClass(zone.avg_ph, 5.5, 6.5)}">${formatNumber(zone.avg_ph, 2)}</td>
      <td class="${metricClass(zone.avg_ec_ms_cm, 1.2, 2.4)}">${formatNumber(zone.avg_ec_ms_cm, 2)}</td>
      <td>${formatNumber(zone.avg_water_temp_c)} °C</td>
      <td>${formatNumber(zone.avg_air_temp_c)} °C</td>
      <td>${formatNumber(zone.avg_humidity_pct)}%</td>
      <td>${zone.avg_light_lux == null ? "—" : `${formatNumber(zone.avg_light_lux, 0)} lx`}</td>
      <td class="${durationClass(zone.ph_oor_minutes)}">${formatNumber(zone.ph_oor_minutes, 2)}</td>
      <td class="${durationClass(zone.ec_oor_minutes)}">${formatNumber(zone.ec_oor_minutes, 2)}</td>
      <td class="muted">${escapeHtml(formatTime(zone.updated_at))}</td>
    </tr>`).join("");
}

function drawChart(canvasId, rows, key, color, target, unit) {
  const canvas = document.getElementById(canvasId);
  const context = canvas.getContext("2d");
  const ratio = window.devicePixelRatio || 1;
  const width = canvas.clientWidth;
  const height = 180;
  canvas.width = width * ratio;
  canvas.height = height * ratio;
  context.scale(ratio, ratio);
  context.clearRect(0, 0, width, height);

  const left = 35, right = 9, top = 12, bottom = 26;
  const plotWidth = width - left - right;
  const plotHeight = height - top - bottom;
  const values = rows.map((row) => Number(row[key])).filter(Number.isFinite);
  const lower = Math.min(...values, target[0]);
  const upper = Math.max(...values, target[1]);
  const padding = Math.max((upper - lower) * 0.15, 0.1);
  const min = lower - padding, max = upper + padding;
  const x = (index) => left + (rows.length < 2 ? plotWidth / 2 : index * plotWidth / (rows.length - 1));
  const y = (value) => top + (max - value) * plotHeight / (max - min);

  context.font = "9px Segoe UI, Arial, sans-serif";
  context.textBaseline = "middle";
  for (let tick = 0; tick <= 4; tick += 1) {
    const value = min + (max - min) * tick / 4;
    const position = y(value);
    context.strokeStyle = "rgba(209,232,214,.09)";
    context.beginPath();
    context.moveTo(left, position);
    context.lineTo(width - right, position);
    context.stroke();
    context.fillStyle = "#789385";
    context.textAlign = "right";
    context.fillText(`${value.toFixed(1)} ${unit}`, left - 6, position);
  }

  const targetTop = y(target[1]), targetBottom = y(target[0]);
  context.fillStyle = "rgba(129,220,155,.07)";
  context.fillRect(left, targetTop, plotWidth, targetBottom - targetTop);
  context.strokeStyle = color;
  context.lineWidth = 2;
  context.beginPath();
  let started = false;
  rows.forEach((row, index) => {
    const value = Number(row[key]);
    if (!Number.isFinite(value)) { started = false; return; }
    if (!started) { context.moveTo(x(index), y(value)); started = true; }
    else context.lineTo(x(index), y(value));
  });
  context.stroke();

  if (rows.length) {
    context.fillStyle = "#789385";
    context.textAlign = "left";
    context.textBaseline = "top";
    context.fillText(formatTime(rows[0].time_id), left, height - 18);
    context.textAlign = "right";
    context.fillText(formatTime(rows[rows.length - 1].time_id), width - right, height - 18);
  }
}

function renderEvents(elementId, rows, type) {
  const container = document.getElementById(elementId);
  if (!rows.length) {
    container.innerHTML = '<div class="empty-state">Belum ada event tercatat.</div>';
    return;
  }
  container.innerHTML = rows.map((row) => {
    const isAlert = type === "alert";
    const title = isAlert
      ? `${row.metric} ${row.status === "BELOW_MIN" ? "di bawah batas" : "di atas batas"}`
      : row.recommendation || row.action;
    const detail = isAlert
      ? `${formatNumber(row.value, 2)} · rentang ${formatNumber(row.threshold_min, 2)}–${formatNumber(row.threshold_max, 2)}`
      : `${row.trigger_metric} ${formatNumber(row.trigger_avg_10m, 2)} · ambang ${formatNumber(row.threshold_limit, 2)} · cooldown ${row.cooldown_seconds || 0}s`;
    return `<div class="event-row">
      <span class="event-marker ${isAlert ? (row.severity === "HIGH" ? "alert-high" : "") : "recommendation"}"></span>
      <div class="event-main"><strong>${escapeHtml(row.zone_id)} · ${escapeHtml(title)}</strong><small>${escapeHtml(detail)}</small></div>
      <span class="event-time">${escapeHtml(formatTime(row.event_time))}</span>
    </div>`;
  }).join("");
}

async function refreshDashboard() {
  try {
    const [overview, alerts, recommendations, dq] = await Promise.all([
      getJson("/api/overview"),
      getJson("/api/alerts"),
      getJson("/api/recommendations"),
      getJson("/api/dq/latest")
    ]);
    renderZones(overview.zones);
    document.getElementById("alert-count").innerHTML =
      `${alerts.rows.length}<span class="summary-unit">event</span>`;
    document.getElementById("recommendation-count").innerHTML =
      `${recommendations.rows.length}<span class="summary-unit">event</span>`;
    document.getElementById("alert-list-count").textContent = alerts.rows.length;
    document.getElementById("recommendation-list-count").textContent = recommendations.rows.length;
    renderEvents("alert-list", alerts.rows, "alert");
    renderEvents("recommendation-list", recommendations.rows, "recommendation");
    if (dq.audit) {
      document.getElementById("dq-count").innerHTML =
        `${dq.audit.total_dirty_caught}<span class="summary-unit">kotor</span>`;
      document.getElementById("dq-detail").textContent =
        `${dq.audit.total_raw_records} raw · ${dq.audit.total_clean_records} bersih · ${formatTime(dq.audit.run_timestamp)}`;
    } else {
      document.getElementById("dq-count").innerHTML = `—<span class="summary-unit">kotor</span>`;
      document.getElementById("dq-detail").textContent = "Belum ada hasil Airflow ETL";
    }
    statusLabel.textContent = "Terhubung";
    statusLabel.previousElementSibling.style.background = "var(--green)";
    updatedLabel.textContent = `Diperbarui ${new Date().toLocaleTimeString("id-ID", { hour: "2-digit", minute: "2-digit", second: "2-digit" })}`;
    await refreshHistory();
  } catch (error) {
    statusLabel.textContent = `Gangguan: ${error.message}`;
    statusLabel.previousElementSibling.style.background = "var(--red)";
    console.error("Gagal memuat data dashboard:", error);
  }
}

async function refreshHistory() {
  const params = new URLSearchParams({ days: daysFilter.value });
  if (zoneFilter.value) params.set("zone", zoneFilter.value);
  const { rows } = await getJson(`/api/history?${params}`);
  document.getElementById("history-empty").hidden = rows.length > 0;
  drawChart("ph-chart", rows, "avg_ph", "#81dc9b", [5.5, 6.5], "pH");
  drawChart("ec-chart", rows, "avg_ec_ms_cm", "#6db9df", [1.2, 2.4], "EC");
}

zoneFilter.addEventListener("change", () => refreshHistory().catch((error) => console.error(error)));
daysFilter.addEventListener("change", () => refreshHistory().catch((error) => console.error(error)));
window.addEventListener("resize", () => refreshHistory().catch((error) => console.error(error)));
refreshDashboard();
window.setInterval(refreshDashboard, 10000);
