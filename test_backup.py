import os
import subprocess
import unittest
from unittest.mock import patch

from app import backup
from app.dashboard import render_dashboard

SOURCE = "postgresql://prod:s3cret@prod.internal:5432/railway"
TARGET = "postgresql://play:s3cret@play.internal:5432/railway"


class FakeServer:
    """Stands in for the playground server: database names and their labels."""

    def __init__(self, databases):
        self.databases = {name: {"size": 1, "label": label, "allow_connections": True} for name, label in databases.items()}
        self.runs = {}

    def patches(self, restore=(0, ""), dump=(0, ""), tables=None):
        tables = tables or {}

        def create(admin, name):
            self.databases[name] = {"size": 1, "label": {}, "allow_connections": True}

        def rename(admin, old, new):
            assert new not in self.databases, new
            self.databases[new] = self.databases.pop(old)

        def run_command(command):
            code, err = dump if command[0] == "pg_dump" else restore
            return subprocess.CompletedProcess(command, code, "", err)

        def list_tables(url):
            name = backup.database_name(url)
            return set(tables.get(name, {"public.a", "public.b"}))

        replacements = {
            "list_databases": lambda admin: dict(self.databases),
            "create_database": create,
            "drop_database": lambda admin, name: self.databases.pop(name, None),
            "rename_database": rename,
            "allow_connections": lambda *a: None,
            "label_database": lambda admin, name, label: self.databases[name].update(label=label),
            "ensure_log": lambda target: None,
            "save_run": lambda target, record: self.runs.update({record["id"] + str(len(self.runs)) * 0: dict(record)}),
            "load_runs": lambda target, limit=30: list(self.runs.values()),
            "run_command": run_command,
            "list_tables": list_tables,
            "query": lambda url, statement, params=None: [(url,)],
        }
        return [patch.object(backup, name, value) for name, value in replacements.items()]


class BackupTests(unittest.TestCase):
    def run_backup(self, server, **kwargs):
        patches = server.patches(**kwargs) + [
            patch.dict(os.environ, {"DATABASE_URL": SOURCE, "PLAYTEST_DATABASE": TARGET}, clear=True)
        ]
        for p in patches:
            p.start()
        try:
            return backup.perform_backup("test")
        finally:
            for p in reversed(patches):
                p.stop()
            # Runs inside one test share a second; give each its own history key.
            server.runs = {f"{i}": r for i, r in enumerate(server.runs.values())}

    def test_first_run_keeps_the_original_playground(self):
        server = FakeServer({"railway": {"note": "original"}})
        record = self.run_backup(server)
        self.assertEqual(record["status"], backup.SUCCESS)
        self.assertEqual(server.databases["playground_original"]["label"], {"note": "original"})
        self.assertEqual(server.databases["railway"]["label"]["status"], backup.SUCCESS)

    def test_later_runs_rotate_previous_and_never_touch_original(self):
        server = FakeServer({"railway": {"note": "original"}})
        for _ in range(3):
            self.run_backup(server)
        self.assertEqual(set(server.databases), {"railway", "railway_previous", "playground_original"})
        self.assertEqual(server.databases["playground_original"]["label"], {"note": "original"})

    def test_incomplete_copy_does_not_push_out_a_whole_one(self):
        server = FakeServer({
            "railway": {"status": backup.INCOMPLETE},
            "railway_previous": {"status": backup.SUCCESS, "note": "good"},
            "playground_original": {},
        })
        self.run_backup(server)
        self.assertEqual(server.databases["railway_previous"]["label"]["note"], "good")

    def test_restore_errors_still_overwrite_and_are_labeled(self):
        server = FakeServer({"railway": {}})
        record = self.run_backup(
            server,
            restore=(1, "pg_restore: error: role x missing\npg_restore: warning: errors ignored on restore: 1"),
            tables={"railway": {"public.a", "public.only_here"}},
        )
        self.assertEqual(record["status"], backup.WITH_ERRORS)
        self.assertEqual(record["error_count"], 1)
        self.assertEqual(record["missing_tables"], ["public.only_here"])
        self.assertIn("playground_original", server.databases)

    def test_dump_failure_leaves_playground_and_reports_without_password(self):
        server = FakeServer({"railway": {"note": "original"}})
        record = self.run_backup(server, dump=(1, f"could not connect to {SOURCE}"))
        self.assertEqual(record["status"], backup.FAILED)
        self.assertEqual(server.databases["railway"]["label"], {"note": "original"})
        self.assertNotIn("s3cret", record["message"])

    def test_restore_that_loads_nothing_leaves_playground(self):
        server = FakeServer({"railway": {"note": "original"}})
        record = self.run_backup(server, restore=(1, "pg_restore: error: connection lost"),
                                 tables={backup.STAGING_DB: set()})
        self.assertEqual(record["status"], backup.FAILED)
        self.assertEqual(server.databases["railway"]["label"], {"note": "original"})

    def test_production_is_never_a_target(self):
        problem = backup.target_check({"source": SOURCE, "target": "postgresql://x:y@prod.internal/other"})
        self.assertIn("destroy production", problem)

    def test_next_run_is_3am_malaysia(self):
        due = backup.next_run_time()
        self.assertEqual((due.hour, due.minute, due.utcoffset().total_seconds()), (3, 0, 8 * 3600))

    def test_dashboard_renders_with_missing_fields(self):
        html = render_dashboard({"runs": [{}], "databases": [{}], "warnings": ["<x>"]})
        self.assertIn("&lt;x&gt;", html)


if __name__ == "__main__":
    unittest.main()
