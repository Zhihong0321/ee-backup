"""Nightly copy of the production database over the playground database.

pg_dump reads production (read only) -> pg_restore loads it into a staging
database on the playground server -> staging takes the playground database's
name. The outgoing database is renamed, not deleted:

    playground_original  the playground as it was before the first overwrite (never removed)
    railway_previous     the copy from the run before
"""

import datetime
import json
import os
import re
import subprocess
import tempfile
import threading
from urllib.parse import urlparse, urlunparse

import psycopg
from psycopg import sql

MYT = datetime.timezone(datetime.timedelta(hours=8), "MYT")
BACKUP_HOUR = 3  # 03:00 Malaysia time, daily

MAINTENANCE_DB = "postgres"
STAGING_DB = "ee_backup_staging"
PREVIOUS_DB = "railway_previous"
ORIGINAL_DB = "playground_original"
LOG_DB = "ee_backup_log"
RESTORE_JOBS = "4"
TARGET_ENV_KEYS = ("PLAYTEST_DATABASE_URL", "PLAYTEST_DATABASE")

SUCCESS = "success"
WITH_ERRORS = "completed with errors"
INCOMPLETE = "incomplete"
FAILED = "failed"
RUNNING = "running"

_lock = threading.Lock()
_current = {}


def log(message):
    print(f"[backup] {redact(message)}", flush=True)


def now_text():
    return datetime.datetime.now(MYT).strftime("%Y-%m-%d %H:%M:%S MYT")


def next_run_time(now=None):
    now = (now or datetime.datetime.now(MYT)).astimezone(MYT)
    due = now.replace(hour=BACKUP_HOUR, minute=0, second=0, microsecond=0)
    if due <= now:
        due += datetime.timedelta(days=1)
    return due


def get_config():
    target = None
    for key in TARGET_ENV_KEYS:
        if os.getenv(key):
            target = os.getenv(key)
            break
    return {"source": os.getenv("DATABASE_URL"), "target": target}


def redact(text):
    return re.sub(r"(postgres(?:ql)?://[^:/\s'\"]+:)[^@\s'\"]+@", r"\1***@", str(text))


def with_database(url, database):
    return urlunparse(urlparse(url)._replace(path=f"/{database}"))


def database_name(url):
    return urlparse(url).path.lstrip("/") or "railway"


def describe_target(url):
    if not url:
        return "not configured"
    parsed = urlparse(url)
    return f"{parsed.hostname} / {database_name(url)}"


def same_server(url_a, url_b):
    a, b = urlparse(url_a), urlparse(url_b)
    return (a.hostname or "").lower() == (b.hostname or "").lower() and (a.port or 5432) == (b.port or 5432)


def connect(url):
    return psycopg.connect(url, autocommit=True, connect_timeout=30)


def query(url, statement, params=None):
    with connect(url) as conn:
        cur = conn.execute(statement, params)
        return cur.fetchall() if cur.description else []


def target_check(config):
    """Returns why the target must not be written to, or None. This only protects production."""
    if not config.get("source"):
        return "DATABASE_URL (production, the source) is not set."
    if not config.get("target"):
        return "PLAYTEST_DATABASE (the playground, the target) is not set."
    if same_server(config["source"], config["target"]):
        return "The target is the same server as production. Writing there would destroy production."
    try:
        statement = "SELECT system_identifier FROM pg_control_system()"
        source_id = query(config["source"], statement)[0][0]
        target_id = query(with_database(config["target"], MAINTENANCE_DB), statement)[0][0]
        if source_id == target_id:
            return "The target is the same Postgres cluster as production. Writing there would destroy production."
    except Exception as exc:
        log(f"cluster identity not compared: {exc}")
    return None


# --- server helpers ---------------------------------------------------------

def list_databases(admin_url):
    rows = query(
        admin_url,
        "SELECT datname, pg_database_size(datname), shobj_description(oid, 'pg_database'), datallowconn "
        "FROM pg_database WHERE NOT datistemplate ORDER BY datname",
    )
    databases = {}
    for name, size, comment, allow in rows:
        try:
            label = json.loads(comment) if comment else {}
            if not isinstance(label, dict):
                label = {"note": comment}
        except ValueError:
            label = {"note": comment}
        databases[name] = {"size": size, "label": label, "allow_connections": allow}
    return databases


def execute(admin_url, statement):
    query(admin_url, statement)


def create_database(admin_url, name):
    execute(admin_url, sql.SQL("CREATE DATABASE {} TEMPLATE template0").format(sql.Identifier(name)))


def drop_database(admin_url, name):
    execute(admin_url, sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def allow_connections(admin_url, name, allowed):
    value = sql.SQL("true" if allowed else "false")
    execute(admin_url, sql.SQL("ALTER DATABASE {} ALLOW_CONNECTIONS {}").format(sql.Identifier(name), value))


def rename_database(admin_url, old, new):
    """Closes open sessions, renames, and leaves the database accepting connections."""
    allow_connections(admin_url, old, False)
    renamed = False
    try:
        query(
            admin_url,
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = %s AND pid <> pg_backend_pid()",
            (old,),
        )
        execute(admin_url, sql.SQL("ALTER DATABASE {} RENAME TO {}").format(sql.Identifier(old), sql.Identifier(new)))
        renamed = True
    finally:
        allow_connections(admin_url, new if renamed else old, True)


def label_database(admin_url, name, label):
    execute(
        admin_url,
        sql.SQL("COMMENT ON DATABASE {} IS {}").format(sql.Identifier(name), sql.Literal(json.dumps(label))),
    )


def list_tables(url):
    rows = query(
        url,
        "SELECT n.nspname || '.' || c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relkind IN ('r', 'p') AND n.nspname NOT LIKE 'pg\\_%' AND n.nspname <> 'information_schema'",
    )
    return {row[0] for row in rows}


def repair_target(target_url):
    """Puts the playground back if an earlier run stopped half way through a swap."""
    admin = with_database(target_url, MAINTENANCE_DB)
    live = database_name(target_url)
    databases = list_databases(admin)
    if live in databases:
        if not databases[live]["allow_connections"]:
            allow_connections(admin, live, True)
        return
    for candidate in (PREVIOUS_DB, ORIGINAL_DB):
        if candidate in databases:
            log(f"{live} is missing; renaming {candidate} back to {live}")
            rename_database(admin, candidate, live)
            return


def swap_in(target_url, has_swapped_before):
    """Gives the staging database the playground's name. Returns where the outgoing one went."""
    admin = with_database(target_url, MAINTENANCE_DB)
    live = database_name(target_url)
    databases = list_databases(admin)
    kept_as = None

    if live in databases:
        if ORIGINAL_DB not in databases and not has_swapped_before:
            kept_as = ORIGINAL_DB
        else:
            kept_as = PREVIOUS_DB
            if PREVIOUS_DB in databases:
                outgoing = databases[live]["label"].get("status")
                previous = databases[PREVIOUS_DB]["label"].get("status")
                if outgoing == INCOMPLETE and previous != INCOMPLETE:
                    # Keep the older, whole copy rather than the half-loaded one.
                    drop_database(admin, live)
                    kept_as = None
                else:
                    drop_database(admin, PREVIOUS_DB)
        if kept_as:
            rename_database(admin, live, kept_as)

    try:
        rename_database(admin, STAGING_DB, live)
    except Exception:
        repair_target(target_url)
        raise
    return kept_as


# --- run history ------------------------------------------------------------

def ensure_log(target_url):
    admin = with_database(target_url, MAINTENANCE_DB)
    if LOG_DB not in list_databases(admin):
        create_database(admin, LOG_DB)
    query(
        with_database(target_url, LOG_DB),
        "CREATE TABLE IF NOT EXISTS runs (id text PRIMARY KEY, record jsonb NOT NULL)",
    )


def save_run(target_url, record):
    try:
        query(
            with_database(target_url, LOG_DB),
            "INSERT INTO runs (id, record) VALUES (%s, %s::jsonb) "
            "ON CONFLICT (id) DO UPDATE SET record = EXCLUDED.record",
            (record["id"], json.dumps(record)),
        )
    except Exception as exc:
        log(f"run history not saved: {exc}")


def load_runs(target_url, limit=30):
    rows = query(with_database(target_url, LOG_DB), "SELECT record FROM runs ORDER BY id DESC LIMIT %s", (limit,))
    return [row[0] for row in rows]


def mark_interrupted_runs(target_url):
    for record in load_runs(target_url):
        if record.get("status") == RUNNING:
            record["status"] = FAILED
            record["message"] = f"Interrupted by a restart during step: {record.get('step', 'unknown')}"
            save_run(target_url, record)


# --- the run ----------------------------------------------------------------

def run_command(command):
    environment = dict(os.environ, PGCONNECT_TIMEOUT="30")
    return subprocess.run(command, capture_output=True, text=True, errors="replace", env=environment)


def read_restore_result(returncode, stderr):
    """Returns (status, error_count, first error lines)."""
    lines = [line for line in (stderr or "").splitlines() if "error:" in line.lower()]
    ignored = re.search(r"errors ignored on restore:\s*(\d+)", stderr or "")
    if returncode == 0 and not ignored:
        return SUCCESS, 0, []
    samples = [redact(line)[:300] for line in lines[:15]] or [redact(stderr or "")[-1000:]]
    if ignored:
        return WITH_ERRORS, int(ignored.group(1)), samples
    return INCOMPLETE, max(len(lines), 1), samples


def current_run():
    return dict(_current)


def is_running():
    return _lock.locked()


def perform_backup(trigger="manual"):
    """Runs one copy. Always returns the run record; never raises."""
    if not _lock.acquire(blocking=False):
        log("a backup is already running")
        return current_run()
    try:
        return _perform_backup(trigger)
    finally:
        _lock.release()


def _perform_backup(trigger):
    started = datetime.datetime.now(MYT)
    record = {
        "id": started.strftime("%Y%m%d_%H%M%S"),
        "trigger": trigger,
        "started": now_text(),
        "status": RUNNING,
        "step": "checking",
        "message": "",
        "errors": [],
        "error_count": 0,
    }
    _current.clear()
    _current.update(record)
    config = get_config()
    target = config.get("target")
    dump_path = os.path.join(tempfile.gettempdir(), f"prod_{record['id']}.dump")
    writable = False

    def step(name):
        record["step"] = name
        _current.update(record)
        log(f"{record['id']}: {name}")
        if writable:
            save_run(target, record)

    try:
        problem = target_check(config)
        if problem:
            raise RuntimeError(problem)
        writable = True
        admin = with_database(target, MAINTENANCE_DB)
        live = database_name(target)
        repair_target(target)

        has_swapped_before = False
        try:
            ensure_log(target)
            has_swapped_before = any(run.get("swapped") for run in load_runs(target, 1000))
        except Exception as exc:
            log(f"run history unavailable: {exc}")

        step("dumping production")
        dumped = run_command(["pg_dump", config["source"], "--format=custom", "--no-owner", "-f", dump_path])
        if dumped.returncode != 0:
            raise RuntimeError(f"pg_dump failed: {(dumped.stderr or '').strip()[-2000:]}")
        record["dump_mb"] = round(os.path.getsize(dump_path) / 1048576, 1) if os.path.exists(dump_path) else None

        step("restoring into staging")
        drop_database(admin, STAGING_DB)
        create_database(admin, STAGING_DB)
        restored = run_command([
            "pg_restore", "--no-owner", "--jobs", RESTORE_JOBS,
            "-d", with_database(target, STAGING_DB), dump_path,
        ])
        status, count, samples = read_restore_result(restored.returncode, restored.stderr)
        record["error_count"], record["errors"] = count, samples
        if status != SUCCESS:
            log(f"pg_restore output:
{restored.stderr}")

        step("checking the copy")
        try:
            new_tables = list_tables(with_database(target, STAGING_DB))
            record["tables"] = len(new_tables)
        except Exception as exc:
            new_tables = None
            record["errors"].append(f"table count unavailable: {redact(exc)}"[:300])
        if status != SUCCESS and new_tables is not None and not new_tables:
            raise RuntimeError("pg_restore loaded no tables, so there is no copy to put in place.")
        try:
            if new_tables is not None and live in list_databases(admin):
                missing = sorted(list_tables(with_database(target, live)) - new_tables)
                record["missing_count"] = len(missing)
                record["missing_tables"] = missing
        except Exception as exc:
            log(f"old and new tables not compared: {exc}")

        step("overwriting the playground")
        record["kept_old_as"] = swap_in(target, has_swapped_before)
        record["swapped"] = True
        record["status"] = status
        record["message"] = f"Playground overwritten with production. {count} restore error(s)."
        try:
            label_database(admin, live, {"taken": record["started"], "status": status, "errors": count})
        except Exception as exc:
            log(f"copy not labeled: {exc}")
    except Exception as exc:
        record["status"] = FAILED
        record["message"] = redact(f"Failed while {record['step']}: {exc}")
    finally:
        record["finished"] = now_text()
        record["minutes"] = round((datetime.datetime.now(MYT) - started).total_seconds() / 60, 1)
        record["step"] = "done" if record["status"] != FAILED else record["step"]
        _current.update(record)
        if writable:
            save_run(target, record)
        try:
            if os.path.exists(dump_path):
                os.remove(dump_path)
        except OSError as exc:
            log(f"dump file not removed: {exc}")
        log(f"{record['id']}: {record['status']} - {record['message']}")
        for line in record["errors"]:
            log(f"{record['id']}: {line}")
    return record
