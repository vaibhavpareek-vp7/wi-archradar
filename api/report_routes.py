"""
HTML Report generation routes - CAT-441
Provides a landing page UI and a self-contained HTML report per scan.
"""
import json
from datetime import datetime

from fastapi import APIRouter, Depends, HTTPException
from fastapi.responses import HTMLResponse
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select

from persistence.database import get_db
from persistence.models import (
    ScanRun, Service, Module, Edge, MappingIssue,
    ModuleSummary, AIServiceRoadmap, GraphSnapshot, RuntimeSnapshot, CodeSnapshot,
)

router = APIRouter(tags=["reports"])


# ── utilities ────────────────────────────────────────────────────────────────

def _esc(s) -> str:
    if s is None:
        return ""
    return (
        str(s)
        .replace("&", "&amp;")
        .replace("<", "&lt;")
        .replace(">", "&gt;")
        .replace('"', "&quot;")
    )


def _ff(v, d: int = 3) -> str:
    return f"{v:.{d}f}" if v is not None else "—"


def _dt(v) -> str:
    if v is None:
        return "—"
    if isinstance(v, datetime):
        return v.strftime("%Y-%m-%d %H:%M:%S UTC")
    return str(v)


def _risk_cls(score) -> str:
    if score is None:
        return "risk-na"
    if score >= 0.7:
        return "risk-high"
    if score >= 0.4:
        return "risk-med"
    return "risk-low"


def _risk_lbl(score) -> str:
    if score is None:
        return "N/A"
    if score >= 0.7:
        return f"High ({score:.2f})"
    if score >= 0.4:
        return f"Medium ({score:.2f})"
    return f"Low ({score:.2f})"


def _badge(text: str, cls: str = "gray") -> str:
    return f'<span class="badge badge-{cls}">{_esc(text)}</span>'


def _status_badge(status: str) -> str:
    color = {"completed": "green", "running": "blue", "failed": "red"}.get(status, "gray")
    return _badge(status, color)


def _json_block(data) -> str:
    if data is None:
        return "<em style='color:var(--text2)'>—</em>"
    try:
        text = json.dumps(data, indent=2, default=str)
    except Exception:
        text = str(data)
    return f'<pre class="json-block">{_esc(text)}</pre>'


# ── CSS ──────────────────────────────────────────────────────────────────────

_CSS = """
:root {
  --bg: #0f172a;
  --surface: #1e293b;
  --surface2: #273548;
  --border: #334155;
  --text: #e2e8f0;
  --text2: #94a3b8;
  --accent: #6366f1;
}
* { box-sizing: border-box; margin: 0; padding: 0; }
body {
  font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
  background: var(--bg);
  color: var(--text);
  font-size: 14px;
  display: flex;
  min-height: 100vh;
}
/* Sidebar */
.sidebar {
  width: 220px;
  background: var(--surface);
  border-right: 1px solid var(--border);
  padding: 0;
  position: sticky;
  top: 0;
  height: 100vh;
  overflow-y: auto;
  flex-shrink: 0;
}
.sidebar-logo {
  padding: 20px;
  font-size: 1.05rem;
  font-weight: 700;
  color: var(--accent);
  border-bottom: 1px solid var(--border);
  display: flex;
  align-items: center;
  gap: 8px;
}
.sidebar a {
  display: flex;
  align-items: center;
  gap: 8px;
  padding: 9px 20px;
  color: var(--text2);
  text-decoration: none;
  font-size: 0.875rem;
  border-left: 3px solid transparent;
  transition: all 0.15s;
}
.sidebar a:hover, .sidebar a.active {
  color: var(--text);
  background: rgba(99,102,241,0.1);
  border-left-color: var(--accent);
}
.sidebar-footer {
  padding: 16px 20px;
  font-size: 0.7rem;
  color: var(--text2);
  border-top: 1px solid var(--border);
  margin-top: 16px;
}
/* Main */
.main { flex: 1; padding: 32px; overflow-x: hidden; max-width: calc(100vw - 220px); }
.section { margin-bottom: 44px; }
.section-title {
  font-size: 1.15rem;
  font-weight: 700;
  color: var(--text);
  margin-bottom: 16px;
  padding-bottom: 10px;
  border-bottom: 1px solid var(--border);
  display: flex;
  align-items: center;
  gap: 10px;
}
/* Cards */
.cards {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(160px, 1fr));
  gap: 14px;
  margin-bottom: 20px;
}
.card {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 18px 16px;
}
.card-value { font-size: 1.9rem; font-weight: 700; color: var(--text); line-height: 1; }
.card-label { font-size: 0.75rem; color: var(--text2); margin-top: 6px; text-transform: uppercase; letter-spacing: 0.05em; }
/* Table */
.table-wrap { overflow-x: auto; border-radius: 10px; border: 1px solid var(--border); }
table { width: 100%; border-collapse: collapse; background: var(--surface); }
th {
  background: var(--surface2);
  padding: 10px 14px;
  text-align: left;
  font-size: 0.78rem;
  font-weight: 600;
  color: var(--text2);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  white-space: nowrap;
}
td {
  padding: 10px 14px;
  border-top: 1px solid var(--border);
  color: var(--text);
  vertical-align: top;
  font-size: 0.875rem;
}
tr:hover td { background: rgba(255,255,255,0.02); }
/* Badges */
.badge {
  display: inline-block;
  padding: 2px 8px;
  border-radius: 9999px;
  font-size: 0.72rem;
  font-weight: 600;
  white-space: nowrap;
}
.badge-green  { background: rgba(22,163,74,0.18);  color: #4ade80; border: 1px solid rgba(22,163,74,0.3); }
.badge-yellow { background: rgba(217,119,6,0.18);  color: #fbbf24; border: 1px solid rgba(217,119,6,0.3); }
.badge-red    { background: rgba(220,38,38,0.18);  color: #f87171; border: 1px solid rgba(220,38,38,0.3); }
.badge-blue   { background: rgba(37,99,235,0.18);  color: #60a5fa; border: 1px solid rgba(37,99,235,0.3); }
.badge-purple { background: rgba(124,58,237,0.18); color: #a78bfa; border: 1px solid rgba(124,58,237,0.3); }
.badge-gray   { background: rgba(107,114,128,0.18);color: #9ca3af; border: 1px solid rgba(107,114,128,0.3); }
/* Risk */
.risk-high { color: #f87171; font-weight: 600; }
.risk-med  { color: #fbbf24; font-weight: 600; }
.risk-low  { color: #4ade80; font-weight: 600; }
.risk-na   { color: var(--text2); }
/* Accordion */
details {
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  margin-bottom: 10px;
}
details > summary {
  padding: 13px 18px;
  cursor: pointer;
  font-weight: 600;
  display: flex;
  align-items: center;
  gap: 10px;
  list-style: none;
  user-select: none;
}
details > summary::-webkit-details-marker { display: none; }
details > summary::before {
  content: "▶";
  font-size: 0.65rem;
  color: var(--text2);
  transition: transform 0.15s;
  display: inline-block;
  flex-shrink: 0;
}
details[open] > summary::before { transform: rotate(90deg); }
details > .details-body { padding: 0 18px 16px; }
/* JSON block */
.json-block {
  background: var(--bg);
  border: 1px solid var(--border);
  border-radius: 6px;
  padding: 12px;
  font-size: 0.77rem;
  font-family: 'SF Mono', 'Fira Code', 'Cascadia Code', monospace;
  overflow-x: auto;
  max-height: 320px;
  overflow-y: auto;
  color: #94a3b8;
  white-space: pre-wrap;
  word-break: break-all;
}
/* Meta grid */
.meta-grid {
  display: grid;
  grid-template-columns: repeat(auto-fill, minmax(220px, 1fr));
  gap: 12px;
  background: var(--surface);
  border: 1px solid var(--border);
  border-radius: 10px;
  padding: 20px;
  margin-bottom: 20px;
}
.meta-item label {
  font-size: 0.72rem;
  color: var(--text2);
  text-transform: uppercase;
  letter-spacing: 0.05em;
  display: block;
  margin-bottom: 4px;
}
.meta-item span { font-size: 0.9rem; color: var(--text); font-weight: 500; word-break: break-all; }
/* Pipeline */
.pipeline { display: flex; flex-wrap: wrap; gap: 8px; }
.stage-pill {
  padding: 4px 12px;
  border-radius: 20px;
  font-size: 0.77rem;
  font-weight: 600;
  background: var(--surface2);
  border: 1px solid var(--border);
  color: var(--text2);
}
.stage-pill.done    { background: rgba(22,163,74,0.15);  color: #4ade80; border-color: rgba(22,163,74,0.3); }
.stage-pill.failed  { background: rgba(220,38,38,0.15);  color: #f87171; border-color: rgba(220,38,38,0.3); }
.stage-pill.running { background: rgba(37,99,235,0.15);  color: #60a5fa; border-color: rgba(37,99,235,0.3); }
/* Tabs */
.tab-bar { display: flex; gap: 8px; margin-bottom: 16px; border-bottom: 1px solid var(--border); padding-bottom: 12px; flex-wrap: wrap; }
.tab-btn {
  padding: 6px 16px;
  background: var(--surface2);
  border: 1px solid var(--border);
  border-radius: 6px;
  color: var(--text2);
  cursor: pointer;
  font-size: 0.84rem;
  font-weight: 600;
  text-transform: capitalize;
  transition: all 0.15s;
}
.tab-btn:hover, .tab-btn.active { background: var(--accent); color: #fff; border-color: var(--accent); }
/* Note */
.note { font-size: 0.78rem; color: var(--text2); margin-top: 8px; }
@media print { .sidebar { display: none; } .main { padding: 20px; max-width: 100vw; } }
"""


# ── section builders ─────────────────────────────────────────────────────────

def _sec_overview(scan_run, code_snapshot, services, modules, edges, mapping_issues) -> str:
    stage_status = scan_run.stage_status or {}
    stage_order = [
        "github_clone", "static_analysis", "runtime_analysis",
        "graph_construction", "risk_scoring", "module_embeddings",
        "ai_stage_1", "ai_stage_2", "finalization",
    ]
    pills = []
    for s in stage_order:
        info = stage_status.get(s, {})
        st = info.get("status", "pending") if isinstance(info, dict) else str(info)
        cls = {"completed": "done", "failed": "failed", "running": "running"}.get(st, "")
        pills.append(f'<span class="stage-pill {cls}">{_esc(s)}</span>')

    repo_name = _esc(code_snapshot.repo_name) if code_snapshot else "—"
    branch    = _esc(code_snapshot.branch) if code_snapshot else "—"
    commit    = _esc(code_snapshot.commit_sha[:8]) if (code_snapshot and code_snapshot.commit_sha) else "—"

    high_risk = sum(1 for m in modules if m.risk_score and m.risk_score >= 0.7)
    cards_data = [
        ("Services",        str(len(services)),        None),
        ("Modules",         str(len(modules)),          None),
        ("Edges",           str(len(edges)),            None),
        ("Mapping Issues",  str(len(mapping_issues)),   "yellow" if mapping_issues else None),
        ("High-Risk Modules", str(high_risk),           "red"    if high_risk      else None),
    ]
    def _card(lbl, val, color):
        style = ""
        if color == "red":    style = "color:#f87171"
        if color == "yellow": style = "color:#fbbf24"
        return f'<div class="card"><div class="card-value" style="{style}">{val}</div><div class="card-label">{lbl}</div></div>'

    cards_html  = "".join(_card(*c) for c in cards_data)
    pills_html  = "\n".join(pills)

    duration = "—"
    if scan_run.started_at and scan_run.completed_at:
        delta = (scan_run.completed_at - scan_run.started_at).total_seconds()
        m, s = divmod(int(delta), 60)
        duration = f"{m}m {s}s" if m else f"{s}s"

    return f"""
<section class="section" id="overview">
  <div class="section-title">📋 Scan Overview</div>
  <div class="meta-grid">
    <div class="meta-item"><label>Scan ID</label><span style="font-size:0.8rem;font-family:monospace">{_esc(scan_run.id)}</span></div>
    <div class="meta-item"><label>Status</label><span>{_status_badge(scan_run.status)}</span></div>
    <div class="meta-item"><label>Target Service</label><span>{_esc(scan_run.target_service)}</span></div>
    <div class="meta-item"><label>Repository</label><span>{repo_name}</span></div>
    <div class="meta-item"><label>Branch</label><span>{branch}</span></div>
    <div class="meta-item"><label>Commit</label><span style="font-family:monospace">{commit}</span></div>
    <div class="meta-item"><label>Created</label><span>{_dt(scan_run.created_at)}</span></div>
    <div class="meta-item"><label>Completed</label><span>{_dt(scan_run.completed_at)}</span></div>
    <div class="meta-item"><label>Duration</label><span>{duration}</span></div>
  </div>
  <div class="cards">{cards_html}</div>
  <div style="margin-top:4px">
    <div style="font-size:0.75rem;color:var(--text2);font-weight:600;text-transform:uppercase;letter-spacing:0.05em;margin-bottom:10px">Pipeline Stages</div>
    <div class="pipeline">{pills_html}</div>
  </div>
</section>"""


def _sec_services(services, modules) -> str:
    module_counts: dict = {}
    for m in modules:
        module_counts[m.service_id] = module_counts.get(m.service_id, 0) + 1

    rows = []
    for s in sorted(services, key=lambda x: (x.combined_risk_score or 0), reverse=True):
        mcount = module_counts.get(s.id, 0)
        type_badges = []
        if s.is_target:   type_badges.append(_badge("target",   "purple"))
        if s.is_external: type_badges.append(_badge("external", "blue"))
        type_cell = " ".join(type_badges) or _badge("internal", "gray")
        rows.append(f"""<tr>
          <td><strong>{_esc(s.name)}</strong></td>
          <td>{type_cell}</td>
          <td class="{_risk_cls(s.static_risk_score)}">{_risk_lbl(s.static_risk_score)}</td>
          <td class="{_risk_cls(s.runtime_risk_score)}">{_risk_lbl(s.runtime_risk_score)}</td>
          <td class="{_risk_cls(s.combined_risk_score)}">{_risk_lbl(s.combined_risk_score)}</td>
          <td>{_ff(s.runtime_betweenness_centrality, 4)}</td>
          <td>{s.runtime_max_trace_depth if s.runtime_max_trace_depth is not None else '—'}</td>
          <td>{mcount}</td>
        </tr>""")

    rows_html = "\n".join(rows) if rows else (
        '<tr><td colspan="8" style="text-align:center;color:var(--text2);padding:24px">No services found</td></tr>'
    )
    return f"""
<section class="section" id="services">
  <div class="section-title">🔧 Services ({len(services)})</div>
  <div class="table-wrap">
    <table>
      <thead><tr>
        <th>Name</th><th>Type</th>
        <th>Static Risk</th><th>Runtime Risk</th><th>Combined Risk</th>
        <th>Betweenness</th><th>Max Trace Depth</th><th>Modules</th>
      </tr></thead>
      <tbody>{rows_html}</tbody>
    </table>
  </div>
</section>"""


def _sec_graph(graph_snapshots) -> str:
    if not graph_snapshots:
        return """
<section class="section" id="graph">
  <div class="section-title">📊 Graph Analysis</div>
  <p style="color:var(--text2)">No graph snapshots available.</p>
</section>"""

    tabs, contents = [], []
    for i, gs in enumerate(graph_snapshots):
        tab_id = f"gtab{i}"
        active = " active" if i == 0 else ""
        tabs.append(
            f'<button class="tab-btn{active}" onclick="switchTab(this,\'{tab_id}\')">{_esc(gs.graph_type)}</button>'
        )

        bc      = gs.betweenness_centrality or {}
        pr      = gs.pagerank              or {}
        in_deg  = gs.in_degree_centrality  or {}
        out_deg = gs.out_degree_centrality or {}
        sccs    = gs.strongly_connected_components or []
        non_trivial = [c for c in sccs if len(c) > 1]

        # Top-20 nodes by PageRank
        top_pr = sorted(pr.items(), key=lambda x: float(x[1]), reverse=True)[:20]
        pr_rows = "".join(
            f"<tr>"
            f"<td style='font-family:monospace;font-size:0.8rem'>{_esc(node)}</td>"
            f"<td>{_ff(float(score), 5)}</td>"
            f"<td>{_ff(float(bc.get(node, 0)), 5)}</td>"
            f"<td>{_ff(float(in_deg.get(node, 0)), 4)}</td>"
            f"<td>{_ff(float(out_deg.get(node, 0)), 4)}</td>"
            f"</tr>"
            for node, score in top_pr
        )

        # SCC display
        scc_html = ""
        if non_trivial:
            scc_items = "".join(
                f'<div style="margin-bottom:8px"><span style="color:var(--text2);font-size:0.75rem">SCC {j+1} ({len(grp)} nodes)</span><br>'
                + " → ".join(
                    f'<code style="background:var(--bg);padding:1px 5px;border-radius:3px;font-size:0.78rem">{_esc(n)}</code>'
                    for n in grp
                ) + "</div>"
                for j, grp in enumerate(non_trivial[:10])
            )
            more = f'<p class="note">…and {len(non_trivial)-10} more</p>' if len(non_trivial) > 10 else ""
            scc_html = f"""
<div style="margin-top:20px">
  <div style="font-size:0.8rem;color:var(--text2);font-weight:600;text-transform:uppercase;letter-spacing:0.05em;margin-bottom:10px">
    Circular Dependencies — {len(non_trivial)} SCC(s) with &gt;1 node
  </div>
  <div style="background:var(--surface2);border:1px solid var(--border);border-radius:8px;padding:16px">
    {scc_items}{more}
  </div>
</div>"""

        metrics_table = (
            f'<div class="table-wrap"><table>'
            f'<thead><tr><th>Node</th><th>PageRank</th><th>Betweenness</th><th>In-Degree</th><th>Out-Degree</th></tr></thead>'
            f'<tbody>{pr_rows}</tbody></table></div>'
            f'<p class="note">Top 20 nodes by PageRank</p>'
        ) if pr_rows else ""

        display = "block" if i == 0 else "none"
        contents.append(f"""
<div id="{tab_id}" class="tab-content" style="display:{display}">
  <div class="cards" style="margin-top:12px">
    <div class="card"><div class="card-value">{gs.node_count}</div><div class="card-label">Nodes</div></div>
    <div class="card"><div class="card-value">{gs.edge_count}</div><div class="card-label">Edges</div></div>
    <div class="card"><div class="card-value">{len(sccs)}</div><div class="card-label">SCCs Total</div></div>
    <div class="card"><div class="card-value" style="{'color:#f87171' if non_trivial else ''}">{len(non_trivial)}</div><div class="card-label">Circular SCCs</div></div>
    <div class="card"><div class="card-value">{gs.max_trace_depth if gs.max_trace_depth is not None else '—'}</div><div class="card-label">Max Trace Depth</div></div>
  </div>
  {metrics_table}
  {scc_html}
</div>""")

    return f"""
<section class="section" id="graph">
  <div class="section-title">📊 Graph Analysis</div>
  <div class="tab-bar">{"".join(tabs)}</div>
  {"".join(contents)}
</section>"""


def _sec_runtime(runtime_snapshot) -> str:
    if not runtime_snapshot:
        return """
<section class="section" id="runtime">
  <div class="section-title">⚡ Runtime Snapshot</div>
  <p style="color:var(--text2)">No runtime snapshot available for this scan.</p>
</section>"""

    graph    = runtime_snapshot.runtime_graph or {}
    rt_svcs  = graph.get("services",             [])
    rt_edges = graph.get("edges",                [])
    ext_deps = graph.get("external_dependencies",[])

    svc_rows = "".join(
        f"""<tr>
          <td><strong>{_esc(s.get('service_name',''))}</strong></td>
          <td>{s.get('fan_in','—')}</td>
          <td>{s.get('fan_out','—')}</td>
          <td>{_ff(s.get('betweenness'), 4)}</td>
          <td>{'<span class="badge badge-red">Yes</span>' if s.get('in_circular_cluster') else '<span class="badge badge-green">No</span>'}</td>
        </tr>"""
        for s in rt_svcs
    )
    edge_rows = "".join(
        f"""<tr>
          <td>{_esc(e.get('source',''))}</td>
          <td>{_esc(e.get('target',''))}</td>
          <td>{_badge(e.get('edge_type',''), 'blue')}</td>
          <td>{'Yes' if e.get('bidirectional') else 'No'}</td>
        </tr>"""
        for e in rt_edges[:100]
    )
    ext_rows = "".join(
        f"<tr><td>{_esc(d.get('service',''))}</td><td>{_esc(d.get('dependency',''))}</td></tr>"
        for d in ext_deps[:50]
    )

    def _sub_table(title, count, header_html, body_html, show=True):
        if not show:
            return ""
        empty = '<tr><td colspan="10" style="text-align:center;color:var(--text2);padding:16px">—</td></tr>'
        return f"""
<div style="margin-bottom:20px">
  <div style="font-size:0.95rem;font-weight:700;color:var(--text);margin-bottom:10px">{title} ({count})</div>
  <div class="table-wrap">
    <table><thead>{header_html}</thead><tbody>{body_html or empty}</tbody></table>
  </div>
</div>"""

    svc_block = _sub_table(
        "Runtime Services", len(rt_svcs),
        "<tr><th>Service</th><th>Fan-In</th><th>Fan-Out</th><th>Betweenness</th><th>Circular</th></tr>",
        svc_rows, bool(rt_svcs),
    )
    edge_block = _sub_table(
        "Runtime Edges", len(rt_edges),
        "<tr><th>Source</th><th>Target</th><th>Type</th><th>Bidirectional</th></tr>",
        edge_rows, bool(rt_edges),
    )
    ext_block = _sub_table(
        "External Dependencies", len(ext_deps),
        "<tr><th>Service</th><th>Dependency</th></tr>",
        ext_rows, bool(ext_deps),
    )

    return f"""
<section class="section" id="runtime">
  <div class="section-title">⚡ Runtime Snapshot</div>
  <div class="meta-grid">
    <div class="meta-item"><label>APM Service</label><span>{_esc(runtime_snapshot.service_name)}</span></div>
    <div class="meta-item"><label>Window Start</label><span>{_dt(runtime_snapshot.window_start)}</span></div>
    <div class="meta-item"><label>Window End</label><span>{_dt(runtime_snapshot.window_end)}</span></div>
    <div class="meta-item"><label>Max Trace Depth</label><span>{graph.get('max_trace_depth', '—')}</span></div>
  </div>
  {svc_block}{edge_block}{ext_block}
</section>"""


def _sec_modules(services, modules) -> str:
    svc_map = {s.id: s for s in services}
    by_service: dict = {}
    for m in modules:
        by_service.setdefault(m.service_id, []).append(m)

    accordions = []
    for svc_id, svc_mods in sorted(
        by_service.items(),
        key=lambda x: (svc_map[x[0]].name if x[0] in svc_map else ""),
    ):
        svc = svc_map.get(svc_id)
        svc_name = svc.name if svc else "Unknown"

        high = sum(1 for m in svc_mods if m.risk_score and m.risk_score >= 0.7)
        count_label = f"{len(svc_mods)} modules"
        if high:
            count_label += f" · {high} high-risk"

        mod_rows = "".join(
            f"""<tr>
              <td style="font-family:monospace;font-size:0.78rem">{_esc(m.file_path)}</td>
              <td class="{_risk_cls(m.risk_score)}">{_risk_lbl(m.risk_score)}</td>
              <td>{len(m.http_calls or [])}</td>
              <td>{len(m.kafka_producers or [])}</td>
              <td>{len(m.kafka_consumers or [])}</td>
              <td>{len(m.celery_tasks or [])}</td>
              <td>{len(m.dependencies or [])}</td>
            </tr>"""
            for m in sorted(svc_mods, key=lambda x: (x.risk_score or 0), reverse=True)
        )

        accordions.append(f"""<details>
  <summary>
    <strong>{_esc(svc_name)}</strong>
    <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.8rem">{count_label}</span>
  </summary>
  <div class="details-body">
    <div class="table-wrap" style="margin-top:8px">
      <table>
        <thead><tr>
          <th>File Path</th><th>Risk</th>
          <th>HTTP Calls</th><th>Kafka Prod.</th><th>Kafka Cons.</th>
          <th>Celery Tasks</th><th>Imports</th>
        </tr></thead>
        <tbody>{mod_rows}</tbody>
      </table>
    </div>
  </div>
</details>""")

    content = "\n".join(accordions) if accordions else '<p style="color:var(--text2)">No modules found.</p>'
    return f"""
<section class="section" id="modules">
  <div class="section-title">📦 Module Dependencies ({len(modules)} modules)</div>
  {content}
</section>"""


def _sec_edges(edges) -> str:
    service_edges = [e for e in edges if e.source_type == "service"]
    module_edges  = [e for e in edges if e.source_type == "module"]

    def _edge_type_badge(t):
        cls = {"http": "blue", "kafka": "purple", "import": "gray"}.get(t, "gray")
        return _badge(t, cls)

    def _edge_table(edge_list, show_metrics: bool):
        rows = "".join(
            f"""<tr>
              <td style="font-family:monospace;font-size:0.8rem">{_esc(e.source_id)}</td>
              <td style="font-family:monospace;font-size:0.8rem">{_esc(e.target_id)}</td>
              <td>{_edge_type_badge(e.edge_type)}</td>
              <td>
                {'<span class="badge badge-green">static</span> ' if e.is_static else ''}
                {'<span class="badge badge-blue">runtime</span>' if e.is_runtime else ''}
              </td>
              {f'<td>{e.call_count if e.call_count is not None else "—"}</td>'
               f'<td>{_ff(e.p95_latency, 1)}{"ms" if e.p95_latency is not None else ""}</td>'
               f'<td class="{_risk_cls(e.error_rate)}">{_ff(e.error_rate, 4)}</td>' if show_metrics else ''}
            </tr>"""
            for e in edge_list[:100]
        )
        metrics_th = "<th>Call Count</th><th>P95 Latency</th><th>Error Rate</th>" if show_metrics else ""
        note = f'<p class="note">Showing first 100 of {len(edge_list)}</p>' if len(edge_list) > 100 else ""
        empty = '<tr><td colspan="7" style="text-align:center;color:var(--text2);padding:16px">No edges</td></tr>'
        return (
            f'<div class="table-wrap">'
            f'<table><thead><tr><th>Source</th><th>Target</th><th>Type</th><th>Confirmed</th>{metrics_th}</tr></thead>'
            f'<tbody>{rows or empty}</tbody></table></div>{note}'
        )

    return f"""
<section class="section" id="edges">
  <div class="section-title">🔗 Edges ({len(edges)} total)</div>
  <details open>
    <summary>
      <strong>Service Edges</strong>
      <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.8rem">{len(service_edges)}</span>
    </summary>
    <div class="details-body">{_edge_table(service_edges, True)}</div>
  </details>
  <details>
    <summary>
      <strong>Module Edges</strong>
      <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.8rem">{len(module_edges)}</span>
    </summary>
    <div class="details-body">{_edge_table(module_edges, False)}</div>
  </details>
</section>"""


def _sec_issues(mapping_issues) -> str:
    if not mapping_issues:
        return """
<section class="section" id="issues">
  <div class="section-title">⚠️ Mapping Issues</div>
  <div style="background:rgba(22,163,74,0.1);border:1px solid rgba(22,163,74,0.3);border-radius:8px;padding:16px;color:#4ade80">
    ✓ No unresolved mapping issues — all service/module references resolved successfully.
  </div>
</section>"""

    rows = "".join(
        f"""<tr>
          <td>{_badge(i.issue_type, 'yellow')}</td>
          <td>{_esc(i.description)}</td>
          <td style="font-family:monospace;font-size:0.78rem">{_esc(i.file_path) or '—'}</td>
          <td>{i.line_number if i.line_number else '—'}</td>
        </tr>"""
        for i in mapping_issues
    )
    return f"""
<section class="section" id="issues">
  <div class="section-title">⚠️ Mapping Issues ({len(mapping_issues)})</div>
  <div class="table-wrap">
    <table>
      <thead><tr><th>Type</th><th>Description</th><th>File</th><th>Line</th></tr></thead>
      <tbody>{rows}</tbody>
    </table>
  </div>
</section>"""


def _sec_code_health(modules) -> str:
    """CAT-411: Code health — bloated files and anti-pattern breakdown."""
    bloated = [
        m for m in modules
        if (m.line_count or 0) > 300
        or (m.code_quality_metrics or {}).get('is_large_file')
    ]
    bloated_sorted = sorted(bloated, key=lambda x: x.line_count or 0, reverse=True)

    # Build bloated files table
    bloat_rows = "".join(
        f"""<tr>
          <td style="font-family:monospace;font-size:0.78rem">{_esc(m.file_path)}</td>
          <td>{m.line_count if m.line_count is not None else '—'}</td>
          <td>{(m.code_quality_metrics or {}).get('anti_pattern_count', 0)}</td>
          <td>{len((m.code_quality_metrics or {}).get('large_functions', []))}</td>
          <td>{len((m.code_quality_metrics or {}).get('large_classes', []))}</td>
          <td>{len((m.code_quality_metrics or {}).get('high_complexity_functions', []))}</td>
          <td>{len((m.code_quality_metrics or {}).get('deep_nesting_functions', []))}</td>
          <td>{len((m.code_quality_metrics or {}).get('many_params_functions', []))}</td>
        </tr>"""
        for m in bloated_sorted
    )
    if not bloat_rows:
        bloat_rows = '<tr><td colspan="8" style="text-align:center;color:var(--text2);padding:16px">No bloated files detected (all files ≤ 300 lines)</td></tr>'

    # Anti-pattern details accordion per file
    detail_accordions = []
    modules_with_issues = [
        m for m in modules
        if (m.code_quality_metrics or {}).get('anti_pattern_count', 0) > 0
    ]
    modules_with_issues.sort(
        key=lambda x: (x.code_quality_metrics or {}).get('anti_pattern_count', 0),
        reverse=True
    )
    for m in modules_with_issues[:20]:
        qm = m.code_quality_metrics or {}
        rows_inner = []
        for lf in qm.get('large_functions', []):
            rows_inner.append(
                f'<tr><td>{_badge("large function", "yellow")}</td>'
                f'<td style="font-family:monospace">{_esc(lf["name"])}</td>'
                f'<td>{lf["lines"]} lines</td><td>line {lf["line"]}</td></tr>'
            )
        for lc in qm.get('large_classes', []):
            rows_inner.append(
                f'<tr><td>{_badge("god class", "red")}</td>'
                f'<td style="font-family:monospace">{_esc(lc["name"])}</td>'
                f'<td>{lc["method_count"]} methods</td><td>line {lc["line"]}</td></tr>'
            )
        for hc in qm.get('high_complexity_functions', []):
            rows_inner.append(
                f'<tr><td>{_badge("high complexity", "red")}</td>'
                f'<td style="font-family:monospace">{_esc(hc["name"])}</td>'
                f'<td>CC = {hc["complexity"]}</td><td>line {hc["line"]}</td></tr>'
            )
        for dn in qm.get('deep_nesting_functions', []):
            rows_inner.append(
                f'<tr><td>{_badge("deep nesting", "yellow")}</td>'
                f'<td style="font-family:monospace">{_esc(dn["name"])}</td>'
                f'<td>depth = {dn["depth"]}</td><td>line {dn["line"]}</td></tr>'
            )
        for mp in qm.get('many_params_functions', []):
            rows_inner.append(
                f'<tr><td>{_badge("too many params", "gray")}</td>'
                f'<td style="font-family:monospace">{_esc(mp["name"])}</td>'
                f'<td>{mp["param_count"]} params</td><td>line {mp["line"]}</td></tr>'
            )
        if not rows_inner:
            continue
        total = qm.get('anti_pattern_count', 0)
        detail_accordions.append(f"""<details>
  <summary>
    <span style="font-family:monospace;font-size:0.83rem">{_esc(m.file_path)}</span>
    <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.78rem">{total} issue{'s' if total != 1 else ''}</span>
  </summary>
  <div class="details-body">
    <div class="table-wrap" style="margin-top:8px">
      <table>
        <thead><tr><th>Type</th><th>Name</th><th>Metric</th><th>Location</th></tr></thead>
        <tbody>{"".join(rows_inner)}</tbody>
      </table>
    </div>
  </div>
</details>""")

    details_html = "\n".join(detail_accordions) if detail_accordions else ""

    total_issues = sum(
        (m.code_quality_metrics or {}).get('anti_pattern_count', 0)
        for m in modules
    )

    return f"""
<section class="section" id="code-health">
  <div class="section-title">🩺 Code Health ({total_issues} anti-patterns across {len(modules_with_issues)} files)</div>

  <div style="margin-bottom:24px">
    <div style="font-size:0.9rem;font-weight:700;color:var(--text);margin-bottom:10px">
      Bloated Files ({len(bloated)})
    </div>
    <div class="table-wrap">
      <table>
        <thead><tr>
          <th>File</th><th>Lines</th><th>Total Issues</th>
          <th>Large Fns</th><th>God Classes</th><th>High CC</th><th>Deep Nesting</th><th>Many Params</th>
        </tr></thead>
        <tbody>{bloat_rows}</tbody>
      </table>
    </div>
  </div>

  {('<div style="font-size:0.9rem;font-weight:700;color:var(--text);margin-bottom:10px">Anti-Pattern Details</div>' + details_html) if details_html else ''}
</section>"""


def _sec_endpoints(modules) -> str:
    """CAT-411: All API endpoints detected across the service."""
    all_endpoints = []
    for m in modules:
        for ep in (m.endpoints or []):
            all_endpoints.append({**ep, 'file': m.file_path})

    if not all_endpoints:
        return """
<section class="section" id="endpoints">
  <div class="section-title">🛣️ API Endpoints</div>
  <p style="color:var(--text2)">No API endpoints detected in this scan.</p>
</section>"""

    # Group by file
    by_file: dict = {}
    for ep in all_endpoints:
        by_file.setdefault(ep['file'], []).append(ep)

    _method_colors = {
        'GET': 'green', 'POST': 'blue', 'PUT': 'yellow',
        'DELETE': 'red', 'PATCH': 'purple',
    }

    def _method_badge(method: str) -> str:
        methods = [m.strip() for m in method.split(',')]
        return " ".join(_badge(m, _method_colors.get(m, 'gray')) for m in methods)

    accordions = []
    for file_path, eps in sorted(by_file.items()):
        rows = "".join(
            f"""<tr>
              <td>{_method_badge(ep['method'])}</td>
              <td style="font-family:monospace;font-size:0.82rem">{_esc(ep['path'])}</td>
              <td style="font-family:monospace;font-size:0.82rem">{_esc(ep['handler'])}</td>
              <td>{ep.get('param_count', '—')}</td>
              <td>{_badge(ep.get('framework', 'unknown'), 'gray')}</td>
              <td>{ep.get('line', '—')}</td>
            </tr>"""
            for ep in sorted(eps, key=lambda x: x.get('path', ''))
        )
        accordions.append(f"""<details>
  <summary>
    <span style="font-family:monospace;font-size:0.83rem">{_esc(file_path)}</span>
    <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.78rem">{len(eps)} endpoint{'s' if len(eps) != 1 else ''}</span>
  </summary>
  <div class="details-body">
    <div class="table-wrap" style="margin-top:8px">
      <table>
        <thead><tr>
          <th>Method</th><th>Path</th><th>Handler</th><th>Param Count</th><th>Framework</th><th>Line</th>
        </tr></thead>
        <tbody>{rows}</tbody>
      </table>
    </div>
  </div>
</details>""")

    return f"""
<section class="section" id="endpoints">
  <div class="section-title">🛣️ API Endpoints ({len(all_endpoints)} total across {len(by_file)} files)</div>
  {"".join(accordions)}
</section>"""


def _sec_ai(module_summaries, roadmaps, module_map, service_map) -> str:
    parts = []

    if module_summaries:
        accordions = []
        for ms in module_summaries:
            mod = module_map.get(ms.module_id)
            mod_name = mod.file_path if mod else ms.module_id
            accordions.append(f"""<details>
  <summary>
    <span style="font-family:monospace;font-size:0.83rem">{_esc(mod_name)}</span>
    <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.78rem">{_esc(ms.model_used)} · {_ff(ms.generation_time_seconds, 1)}s</span>
  </summary>
  <div class="details-body">{_json_block(ms.summary)}</div>
</details>""")
        parts.append(f"""
<div style="margin-bottom:28px">
  <div style="font-size:1rem;font-weight:700;color:var(--text);margin-bottom:12px">
    Module AI Summaries ({len(module_summaries)})
  </div>
  {"".join(accordions)}
</div>""")

    if roadmaps:
        accordions = []
        for r in roadmaps:
            svc = service_map.get(r.service_id)
            svc_name = svc.name if svc else r.service_id
            accordions.append(f"""<details>
  <summary>
    <strong>{_esc(svc_name)}</strong>
    <span style="margin-left:auto;color:var(--text2);font-weight:400;font-size:0.78rem">{_esc(r.model_used)} · {_ff(r.generation_time_seconds, 1)}s</span>
  </summary>
  <div class="details-body">{_json_block(r.roadmap)}</div>
</details>""")
        parts.append(f"""
<div>
  <div style="font-size:1rem;font-weight:700;color:var(--text);margin-bottom:12px">
    Service Roadmaps ({len(roadmaps)})
  </div>
  {"".join(accordions)}
</div>""")

    if not parts:
        parts.append('<p style="color:var(--text2)">No AI summaries or roadmaps available for this scan.</p>')

    return f"""
<section class="section" id="ai">
  <div class="section-title">🤖 AI Insights</div>
  {"".join(parts)}
</section>"""


# ── HTML assembler ───────────────────────────────────────────────────────────

def _build_report(
    scan_run, code_snapshot, runtime_snapshot,
    services, modules, edges, mapping_issues,
    module_summaries, roadmaps, graph_snapshots,
    module_map, service_map,
) -> str:
    sections = [
        _sec_overview(scan_run, code_snapshot, services, modules, edges, mapping_issues),
        _sec_services(services, modules),
        _sec_graph(graph_snapshots),
        _sec_runtime(runtime_snapshot),
        _sec_modules(services, modules),
        _sec_edges(edges),
        _sec_issues(mapping_issues),
        # CAT-411: new choke-point sections
        _sec_code_health(modules),
        _sec_endpoints(modules),
        _sec_ai(module_summaries, roadmaps, module_map, service_map),
    ]

    nav_items = [
        ("overview",     "📋", "Overview"),
        ("services",     "🔧", "Services"),
        ("graph",        "📊", "Graph"),
        ("runtime",      "⚡", "Runtime"),
        ("modules",      "📦", "Modules"),
        ("edges",        "🔗", "Edges"),
        ("issues",       "⚠️", "Issues"),
        ("code-health",  "🩺", "Code Health"),
        ("endpoints",    "🛣️", "Endpoints"),
        ("ai",           "🤖", "AI Insights"),
    ]
    nav_html = "\n".join(
        f'<a href="#{sid}" onclick="setActive(this)">{icon} {label}</a>'
        for sid, icon, label in nav_items
    )

    repo_name = code_snapshot.repo_name if code_snapshot else scan_run.target_service
    generated = _dt(datetime.utcnow())

    # Note: {{ and }} in f-string produce literal { } in output (needed for JS)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>AIP Report — {_esc(repo_name)}</title>
  <style>{_CSS}</style>
</head>
<body>
<nav class="sidebar">
  <div class="sidebar-logo">🏗️ AIP Report</div>
  {nav_html}
  <div class="sidebar-footer">Generated<br>{generated}</div>
</nav>
<main class="main">
  {"".join(sections)}
</main>
<script>
function setActive(el) {{
  document.querySelectorAll('.sidebar a').forEach(a => a.classList.remove('active'));
  el.classList.add('active');
}}
function switchTab(btn, tabId) {{
  const section = btn.closest('.section');
  section.querySelectorAll('.tab-content').forEach(t => t.style.display = 'none');
  section.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
  document.getElementById(tabId).style.display = 'block';
  btn.classList.add('active');
}}
const sections = document.querySelectorAll('.section');
const navLinks  = document.querySelectorAll('.sidebar a');
window.addEventListener('scroll', () => {{
  let current = '';
  sections.forEach(s => {{ if (window.scrollY >= s.offsetTop - 120) current = s.id; }});
  navLinks.forEach(a => {{ a.classList.toggle('active', a.getAttribute('href') === '#' + current); }});
}});
</script>
</body>
</html>"""


# ── routes ───────────────────────────────────────────────────────────────────

@router.get("/report", response_class=HTMLResponse, summary="Report Generator UI")
async def report_ui():
    """Landing page — enter a scan ID to generate a report."""
    return HTMLResponse("""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>AIP — Report Generator</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body {
      font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif;
      background: #0f172a; color: #e2e8f0;
      min-height: 100vh; display: flex; align-items: center; justify-content: center;
    }
    .card {
      background: #1e293b; border: 1px solid #334155; border-radius: 16px;
      padding: 48px; width: 100%; max-width: 500px;
      box-shadow: 0 25px 50px rgba(0,0,0,0.5);
    }
    .logo { font-size: 2.5rem; margin-bottom: 12px; }
    h1 { font-size: 1.45rem; font-weight: 700; color: #f1f5f9; }
    .sub { color: #64748b; margin: 10px 0 32px; font-size: 0.92rem; line-height: 1.5; }
    label { display: block; font-size: 0.8rem; font-weight: 600; color: #94a3b8;
            text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 8px; }
    input {
      width: 100%; padding: 12px 16px;
      background: #0f172a; border: 1px solid #334155; border-radius: 8px;
      color: #f1f5f9; font-size: 0.95rem; outline: none;
      transition: border-color 0.2s; font-family: monospace;
    }
    input:focus { border-color: #6366f1; box-shadow: 0 0 0 3px rgba(99,102,241,0.15); }
    button {
      margin-top: 18px; width: 100%; padding: 13px;
      background: #6366f1; color: #fff; border: none; border-radius: 8px;
      font-size: 0.95rem; font-weight: 600; cursor: pointer; transition: background 0.2s;
    }
    button:hover { background: #4f46e5; }
    button:active { background: #4338ca; }
    .hint { margin-top: 14px; font-size: 0.78rem; color: #475569; text-align: center; }
  </style>
</head>
<body>
<div class="card">
  <div class="logo">🏗️</div>
  <h1>Architecture Intelligence Platform</h1>
  <p class="sub">Generate a comprehensive HTML report for any completed scan — including services, modules, graph metrics, runtime snapshot, and AI insights.</p>
  <label for="sid">Scan ID</label>
  <input id="sid" type="text" placeholder="e.g. 3f2a1b4c-…" autocomplete="off" spellcheck="false">
  <button onclick="go()">Generate Report →</button>
  <p class="hint">Press Enter to generate</p>
</div>
<script>
  function go() {
    const id = document.getElementById('sid').value.trim();
    if (!id) { document.getElementById('sid').focus(); return; }
    window.location.href = '/scans/' + encodeURIComponent(id) + '/report';
  }
  document.getElementById('sid').addEventListener('keydown', e => { if (e.key === 'Enter') go(); });
</script>
</body>
</html>""")


@router.get("/scans/{scan_id}/report", response_class=HTMLResponse, summary="Generate HTML Report")
async def generate_report(scan_id: str, db: AsyncSession = Depends(get_db)):
    """Generate a self-contained HTML report for a scan."""

    scan_run = await db.get(ScanRun, scan_id)
    if not scan_run:
        raise HTTPException(status_code=404, detail=f"Scan '{scan_id}' not found")

    code_snapshot = None
    if scan_run.code_snapshot_id:
        code_snapshot = await db.get(CodeSnapshot, scan_run.code_snapshot_id)

    runtime_snapshot = None
    if scan_run.runtime_snapshot_id:
        runtime_snapshot = await db.get(RuntimeSnapshot, scan_run.runtime_snapshot_id)

    result = await db.execute(select(Service).where(Service.scan_run_id == scan_id))
    services = result.scalars().all()

    result = await db.execute(select(Module).where(Module.scan_run_id == scan_id))
    modules = result.scalars().all()

    result = await db.execute(select(Edge).where(Edge.scan_run_id == scan_id))
    edges = result.scalars().all()

    result = await db.execute(select(MappingIssue).where(MappingIssue.scan_run_id == scan_id))
    mapping_issues = result.scalars().all()

    result = await db.execute(select(ModuleSummary).where(ModuleSummary.scan_run_id == scan_id))
    module_summaries = result.scalars().all()

    result = await db.execute(select(AIServiceRoadmap).where(AIServiceRoadmap.scan_run_id == scan_id))
    roadmaps = result.scalars().all()

    result = await db.execute(select(GraphSnapshot).where(GraphSnapshot.scan_run_id == scan_id))
    graph_snapshots = result.scalars().all()

    module_map  = {m.id: m for m in modules}
    service_map = {s.id: s for s in services}

    html = _build_report(
        scan_run=scan_run,
        code_snapshot=code_snapshot,
        runtime_snapshot=runtime_snapshot,
        services=services,
        modules=modules,
        edges=edges,
        mapping_issues=mapping_issues,
        module_summaries=module_summaries,
        roadmaps=roadmaps,
        graph_snapshots=graph_snapshots,
        module_map=module_map,
        service_map=service_map,
    )
    return HTMLResponse(html)
