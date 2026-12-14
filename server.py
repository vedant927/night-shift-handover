import json
import os
from http.server import BaseHTTPRequestHandler, HTTPServer
from pipeline import OUTPUT_FILE, run_pipeline

HTML_PAGE = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<title>Night Shift Handover — NOC Console</title>
<style>
  :root {
    --bg: #0f172a; --card: #1e293b; --border: #334155;
    --text: #f8fafc; --muted: #94a3b8; --green: #22c55e;
    --red: #ef4444; --amber: #f59e0b; --purple: #a855f7; --slate: #475569;
  }
  body { font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--text); margin: 0; padding: 24px; }
  h1, h2 { margin-top: 0; }
  .header { display: flex; justify-content: space-between; align-items: center; border-bottom: 1px solid var(--border); padding-bottom: 16px; margin-bottom: 24px; }
  .grid-kpi { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 16px; margin-bottom: 28px; }
  .card { background: var(--card); border: 1px solid var(--border); border-radius: 10px; padding: 16px; }
  .card .label { font-size: 12px; text-transform: uppercase; color: var(--muted); letter-spacing: 0.05em; }
  .card .val { font-size: 28px; font-weight: 700; margin-top: 6px; }
  table { width: 100%; border-collapse: collapse; margin-top: 12px; font-size: 14px; }
  th, td { text-align: left; padding: 10px 12px; border-bottom: 1px solid var(--border); }
  th { color: var(--muted); font-weight: 600; }
  .badge { padding: 3px 8px; border-radius: 999px; font-size: 12px; font-weight: 600; }
  .badge-unplanned { background: rgba(239,68,68,0.2); color: #fca5a5; }
  .badge-planned { background: rgba(245,158,11,0.2); color: #fcd34d; }
  .badge-sleep { background: rgba(168,85,247,0.2); color: #d8b4fe; }
  .controls { display: flex; gap: 12px; margin-bottom: 12px; align-items: center; }
  input, select, button { background: var(--bg); color: var(--text); border: 1px solid var(--border); padding: 8px 12px; border-radius: 6px; }
  button { background: #2563eb; border-color: #2563eb; cursor: pointer; font-weight: 600; }
  .heatmap-wrap { max-height: 460px; overflow-y: auto; border: 1px solid var(--border); border-radius: 8px; }
  .hm-row { display: flex; align-items: center; border-bottom: 1px solid #1e293b; font-size: 11px; padding: 2px 8px; }
  .hm-label { width: 150px; flex-shrink: 0; font-family: monospace; }
  .hm-bars { display: flex; gap: 2px; flex: 1; }
  .hm-cell { height: 12px; flex: 1; border-radius: 2px; }
  .st-ok { background: var(--green); opacity: 0.75; }
  .st-down { background: var(--red); }
  .st-sleeping { background: var(--purple); }
  .st-decommissioned { background: var(--slate); }
  .legend { display: flex; gap: 16px; font-size: 12px; color: var(--muted); }
  .dot { display: inline-block; width: 10px; height: 10px; border-radius: 2px; margin-right: 5px; }
</style>
</head>
<body>
<div class="header">
  <div>
    <h1>Night Shift Handover Console</h1>
    <div style="color:var(--muted);font-size:14px;">480 Cells · 48 Hours (2026-12-07 00:00Z → 2026-12-09 00:00Z)</div>
  </div>
  <div>
    <span id="perf-tag" style="color:var(--muted);font-size:13px;margin-right:12px;"></span>
    <button onclick="rerunPipeline()">Re-run Pipeline</button>
  </div>
</div>

<div class="grid-kpi" id="kpi-cards"></div>

<div class="card" style="margin-bottom: 28px;">
  <h2>Sleeping-Cell Suspects (Day 2 Evidence)</h2>
  <table>
    <thead>
      <tr><th>Cell ID</th><th>Site</th><th>Vendor / Band</th><th>Day 1 Traffic</th><th>Day 2 Traffic</th><th>Day 1 Avg RRC</th><th>Day 2 Avg RRC</th><th>Zero-Traffic Intervals (D2)</th></tr>
    </thead>
    <tbody id="sleep-body"></tbody>
  </table>
</div>

<div class="card" style="margin-bottom: 28px;">
  <div style="display:flex;justify-content:space-between;align-items:center;">
    <h2>Site Incidents (≥ 2 Consecutive Down Intervals)</h2>
    <select id="inc-filter" onchange="renderIncidents()">
      <option value="all">All Incidents</option>
      <option value="unplanned">Unplanned Only</option>
      <option value="planned">Planned Only</option>
    </select>
  </div>
  <table>
    <thead>
      <tr><th>Site ID</th><th>Affected Cells</th><th>Start (UTC)</th><th>End (UTC)</th><th>Duration</th><th>Classification</th><th>Ticket</th></tr>
    </thead>
    <tbody id="inc-body"></tbody>
  </table>
</div>

<div class="card">
  <div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:12px;">
    <h2>480-Cell × 48-Hour Timeline Map</h2>
    <div class="legend">
      <span><i class="dot st-ok"></i>Healthy</span>
      <span><i class="dot st-down"></i>Down (avail=0)</span>
      <span><i class="dot st-sleeping"></i>Sleeping Suspect</span>
      <span><i class="dot st-decommissioned"></i>Decommissioned</span>
    </div>
  </div>
  <div class="controls">
    <input type="text" id="cell-search" placeholder="Filter by cell or site ID (e.g. MH9073)..." oninput="renderHeatmap()" style="width:280px;">
    <select id="cell-status-filter" onchange="renderHeatmap()">
      <option value="all">All 480 Cells</option>
      <option value="issues">Cells with Outages / Sleeping / Decomm</option>
    </select>
  </div>
  <div class="heatmap-wrap" id="heatmap"></div>
</div>

<script>
let DATA = null;

async function loadData() {
  const res = await fetch('/api/data');
  DATA = await res.json();
  renderAll();
}

async function rerunPipeline() {
  document.getElementById('perf-tag').textContent = 'Running 4-worker pipeline...';
  const res = await fetch('/api/rerun', { method: 'POST' });
  DATA = await res.json();
  renderAll();
}

function renderAll() {
  const a = DATA.answers;
  const m = DATA.metrics;
  document.getElementById('perf-tag').textContent = `${m.workers} workers · ${m.rows_per_sec.toLocaleString()} rows/sec (${m.elapsed_sec}s)`;

  document.getElementById('kpi-cards').innerHTML = `
    <div class="card"><div class="label">A1 · Clean Readings</div><div class="val">${a.A1_clean_readings.toLocaleString()}</div></div>
    <div class="card"><div class="label">A2 · Total Traffic</div><div class="val">${a.A2_total_traffic_gb.toLocaleString()} GB</div></div>
    <div class="card"><div class="label">A3 · Unplanned Incidents</div><div class="val" style="color:var(--red)">${a.A3_unplanned_incidents}</div></div>
    <div class="card"><div class="label">A4 · Mean PRB Util</div><div class="val">${a.A4_mean_prb_pct}%</div></div>
    <div class="card"><div class="label">A5 · Sleeping Cells</div><div class="val" style="color:var(--purple)">${DATA.sleeping_cells.length}</div></div>
  `;

  const sleepBody = document.getElementById('sleep-body');
  sleepBody.innerHTML = DATA.sleeping_cells.map(s => `
    <tr>
      <td><strong>${s.cell_id}</strong> <span class="badge badge-sleep">SLEEPING</span></td>
      <td>${s.site_id}</td>
      <td>${s.vendor} · ${s.band_mhz} MHz</td>
      <td>${s.day1_gb} GB</td>
      <td style="color:var(--purple);font-weight:700">${s.day2_gb} GB</td>
      <td>${s.day1_avg_rrc}</td>
      <td>${s.day2_avg_rrc}</td>
      <td>${s.zero_traffic_intervals_d2} / 288</td>
    </tr>
  `).join('') || '<tr><td colspan="8">No sleeping cells detected.</td></tr>';

  renderIncidents();
  renderHeatmap();
}

function renderIncidents() {
  const filter = document.getElementById('inc-filter').value;
  const list = DATA.incidents.filter(i => {
    if (filter === 'unplanned') return !i.planned;
    if (filter === 'planned') return i.planned;
    return true;
  });
  document.getElementById('inc-body').innerHTML = list.map(i => `
    <tr>
      <td><strong>${i.site_id}</strong></td>
      <td>${i.cells.join(', ')}</td>
      <td>${i.start_utc.replace('T', ' ').replace('+00:00', 'Z')}</td>
      <td>${i.end_utc.replace('T', ' ').replace('+00:00', 'Z')}</td>
      <td>${i.duration_min} min</td>
      <td>${i.planned ? '<span class="badge badge-planned">PLANNED</span>' : '<span class="badge badge-unplanned">UNPLANNED</span>'}</td>
      <td>${i.ticket || '—'}</td>
    </tr>
  `).join('');
}

function renderHeatmap() {
  const q = document.getElementById('cell-search').value.trim().toUpperCase();
  const mode = document.getElementById('cell-status-filter').value;
  const entries = Object.entries(DATA.heatmap).sort((a, b) => a[0].localeCompare(b[0]));

  const html = [];
  for (const [cid, info] of entries) {
    if (q && !cid.includes(q) && !info.site_id.includes(q)) continue;
    const hasIssue = info.hours.some(h => h !== 'ok');
    if (mode === 'issues' && !hasIssue) continue;

    const bars = info.hours.map((st, idx) => `<div class="hm-cell st-${st}" title="${cid} · Hour ${idx} (${st})"></div>`).join('');
    html.push(`<div class="hm-row"><div class="hm-label">${cid} (${info.vendor[0]})</div><div class="hm-bars">${bars}</div></div>`);
  }
  document.getElementById('heatmap').innerHTML = html.join('');
}

loadData();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/":
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.end_headers()
            self.wfile.write(HTML_PAGE.encode("utf-8"))
        elif self.path == "/api/data":
            if not os.path.exists(OUTPUT_FILE):
                data = run_pipeline(num_workers=4)
                with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
                    json.dump(data, f, indent=2)
            with open(OUTPUT_FILE, "r", encoding="utf-8") as f:
                payload = f.read()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(payload.encode("utf-8"))
        else:
            self.send_response(404)
            self.end_headers()

    def do_POST(self):
        if self.path == "/api/rerun":
            data = run_pipeline(num_workers=4)
            with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps(data).encode("utf-8"))


if __name__ == "__main__":
    if not os.path.exists(OUTPUT_FILE):
        data = run_pipeline(num_workers=4)
        with open(OUTPUT_FILE, "w", encoding="utf-8") as f:
            json.dump(data, f, indent=2)
    server = HTTPServer(("127.0.0.1", 8000), Handler)
    print("NOC Console running at http://127.0.0.1:8000")
    server.serve_forever()