import json
import threading
import time
import datetime
from html import escape

from fastapi import FastAPI, Request, BackgroundTasks
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

from . import backup
from .dashboard import render_dashboard

app = FastAPI(title="Sentinel Backup Service")


def prepare_target():
    try:
        config = backup.get_config()
        if backup.target_check(config) is None:
            backup.repair_target(config["target"])
            backup.ensure_log(config["target"])
            backup.mark_interrupted_runs(config["target"])
    except Exception as exc:
        backup.log(f"startup check: {exc}")


def scheduler_loop():
    prepare_target()
    while True:
        try:
            due = backup.next_run_time()
            backup.log(f"next scheduled backup: {due:%Y-%m-%d %H:%M} MYT")
            while datetime.datetime.now(backup.MYT) < due:
                time.sleep(30)
            backup.perform_backup("scheduled")
        except Exception as exc:
            backup.log(f"scheduler error: {exc}")
            time.sleep(60)


@app.on_event("startup")
def startup_event():
    threading.Thread(target=scheduler_loop, daemon=True).start()


def read_target(status):
    """Fills in the parts that come from the playground server. Each fails on its own and says why."""
    try:
        config = backup.get_config()
        status["target"] = backup.describe_target(config.get("target"))
        problem = backup.target_check(config)
        if problem:
            status["warnings"].append(problem)
        if not config.get("target"):
            return
        try:
            admin = backup.with_database(config["target"], backup.MAINTENANCE_DB)
            status["databases"] = [
                {"name": name, "size_mb": round(info["size"] / 1048576), "label": info["label"]}
                for name, info in backup.list_databases(admin).items()
            ]
        except Exception as exc:
            status["warnings"].append(backup.redact(f"Database list unavailable: {exc}"))
        try:
            status["runs"] = backup.load_runs(config["target"])
        except Exception as exc:
            status["warnings"].append(backup.redact(f"Run history unavailable: {exc}"))
    except Exception as exc:
        status["warnings"].append(backup.redact(f"Status unavailable: {exc}"))


def collect_status():
    """Everything the dashboard shows."""
    current = backup.current_run()
    status = {
        "running": backup.is_running(),
        "current": current,
        "next_run": f"{backup.next_run_time():%Y-%m-%d %H:%M} MYT",
        "target": "unknown",
        "runs": [],
        "databases": [],
        "warnings": [],
    }
    read_target(status)
    # A run that could not be written to the history is still shown.
    if current and all(run.get("id") != current.get("id") for run in status["runs"]):
        status["runs"].insert(0, current)
    return status


templates = Jinja2Templates(directory="app/templates")


@app.get("/", response_class=HTMLResponse)
def dashboard():
    status = collect_status()
    try:
        return HTMLResponse(render_dashboard(status))
    except Exception as exc:
        return HTMLResponse(
            f"<h1>Sentinel Backup</h1><p>Dashboard error: {escape(backup.redact(exc))}</p>"
            f"<pre>{escape(json.dumps(status, indent=2, default=str))}</pre>"
        )


@app.get("/status")
def status_json():
    return collect_status()


@app.get("/schema", response_class=HTMLResponse)
def schema_view(request: Request):
    try:
        with open("schema_metadata.json", "r") as f:
            schema_data = json.load(f)
    except (FileNotFoundError, ValueError):
        schema_data = {}

    return templates.TemplateResponse(
        request=request,
        name="schema.html",
        context={"request": request, "schema": schema_data}
    )


@app.post("/trigger-backup")
def trigger_backup(background_tasks: BackgroundTasks):
    if backup.is_running():
        return {"message": "A backup is already running."}
    background_tasks.add_task(backup.perform_backup, "manual")
    return {"message": "Backup started. The playground will be overwritten when it finishes."}


@app.get("/health")
def health_check():
    return {"status": "ok"}
