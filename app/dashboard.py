from html import escape

STYLE = """
body{font-family:-apple-system,"Segoe UI",Arial,sans-serif;background:#0d1117;color:#c9d1d9;max-width:980px;margin:0 auto;padding:20px}
h1{border-bottom:1px solid #30363d;padding-bottom:10px}
a{color:#58a6ff}
.card{background:#161b22;border:1px solid #30363d;border-radius:8px;padding:16px 20px;margin-top:20px}
.warn{border-left:4px solid #d29922}
table{width:100%;border-collapse:collapse}
th,td{text-align:left;padding:10px 8px;border-bottom:1px solid #30363d;vertical-align:top;font-size:14px}
th{color:#58a6ff}
.muted{color:#8b949e}
.success{color:#3fb950;font-weight:600}
.completed,.running,.incomplete{color:#d29922;font-weight:600}
.failed{color:#f85149;font-weight:600}
button{background:#238636;border:0;color:#fff;border-radius:6px;padding:10px 18px;font-size:14px;cursor:pointer}
button:disabled{opacity:.6;cursor:not-allowed}
pre{white-space:pre-wrap;word-break:break-word;font-size:12px}
"""

ROLES = {
    "railway": "Playground (latest copy of production)",
    "playground_original": "Playground as it was before the first overwrite",
    "railway_previous": "Copy from the run before",
    "ee_backup_staging": "Copy being loaded, or left from a failed run",
    "ee_backup_log": "Run history",
}


def text(value):
    return escape("" if value is None else str(value))


def run_row(run):
    state = str(run.get("status", "unknown"))
    details = [text(run.get("message") or run.get("step"))]
    if run.get("kept_old_as"):
        details.append(f"Old playground kept as <code>{text(run['kept_old_as'])}</code>.")
    shown = len(run.get("missing_tables") or [])
    if run.get("missing_count"):
        details.append(
            f"<details><summary>{text(run['missing_count'])} table(s) in the old playground are not in this copy"
            f" ({shown} listed)</summary><pre>{text(chr(10).join(run.get('missing_tables') or []))}</pre></details>"
        )
    if run.get("errors"):
        details.append(
            f"<details><summary>{text(run.get('error_count'))} error(s), showing {len(run['errors'])} line(s); full list in service logs</summary>"
            f"<pre>{text(chr(10).join(str(e) for e in run['errors']))}</pre></details>"
        )
    css = text(state.split(" ")[0])
    return (
        f"<tr><td>{text(run.get('started'))}<br><span class='muted'>{text(run.get('trigger'))}</span></td>"
        f"<td class='{css}'>{text(state)}</td>"
        f"<td>{text(run.get('minutes'))}</td><td>{text(run.get('tables'))}</td>"
        f"<td>{'<br>'.join(details)}</td></tr>"
    )


def database_row(database):
    name = str(database.get("name"))
    label = database.get("label") or {}
    note = ""
    if label.get("taken"):
        note = f"{label.get('status')}, taken {label.get('taken')}, {label.get('errors')} error(s)"
    return (
        f"<tr><td><code>{text(name)}</code></td><td>{text(ROLES.get(name, ''))}<br>"
        f"<span class='muted'>{text(note)}</span></td><td>{text(database.get('size_mb'))} MB</td></tr>"
    )


def render_dashboard(status):
    warnings = "".join(f"<div class='card warn'>{text(w)}</div>" for w in status.get("warnings") or [])
    runs = "".join(run_row(r) for r in status.get("runs") or []) or "<tr><td colspan='5' class='muted'>No runs yet.</td></tr>"
    databases = "".join(database_row(d) for d in status.get("databases") or []) or "<tr><td colspan='3' class='muted'>Not available.</td></tr>"
    running = status.get("running")
    current = status.get("current") or {}
    state = f"Running: {text(current.get('step'))}" if running else "Idle"
    return f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8"><meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Sentinel DB Backup</title><style>{STYLE}</style>
{'<meta http-equiv="refresh" content="15">' if running else ''}</head><body>
<h1>Sentinel DB Backup</h1>
<div class="card">
<p><strong>{state}</strong> &middot; Next automatic run: {text(status.get('next_run'))} (daily 03:00) &middot; <a href="/schema">View Schema</a></p>
<p class="muted">Production is read with pg_dump and copied over the playground: {text(status.get('target'))}.
Anything written to the playground is replaced at the next run.</p>
<button id="run" onclick="run()" {'disabled' if running else ''}>Back up now</button>
</div>
{warnings}
<div class="card"><h2>Runs</h2><table><thead><tr><th>Started</th><th>Result</th><th>Minutes</th><th>Tables</th><th>Details</th></tr></thead><tbody>{runs}</tbody></table></div>
<div class="card"><h2>Databases on the playground server</h2><table><thead><tr><th>Name</th><th>What it is</th><th>Size</th></tr></thead><tbody>{databases}</tbody></table></div>
<script>
async function run() {{
  if (!confirm("Copy production over the playground now?")) return;
  document.getElementById("run").disabled = true;
  try {{
    const res = await fetch("/trigger-backup", {{ method: "POST" }});
    alert((await res.json()).message);
  }} catch (e) {{ alert("Could not start the backup"); }}
  setTimeout(() => location.reload(), 1000);
}}
</script>
</body></html>"""
