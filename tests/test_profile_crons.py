import importlib.util
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

os.environ.setdefault("DB_CONN_INFO", "postgresql://unused")
os.environ.setdefault("HERMES_API_BASE_URL", "http://hermes")
os.environ.setdefault("SANDBOX_MGR_API_BASE_URL", "http://sandbox_mgr:8000")

MODULE_PATH = Path(__file__).resolve().parents[1] / "main.py"
spec = importlib.util.spec_from_file_location("sandbox_event_main", MODULE_PATH)
assert spec is not None and spec.loader is not None
main = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = main
spec.loader.exec_module(main)


class ProfileAwareCronTests(unittest.TestCase):
    def test_hermes_jobs_path_uses_default_and_named_profile_prefixes(self):
        self.assertEqual(main.hermes_jobs_path("default"), "/api/jobs")
        self.assertEqual(main.hermes_jobs_path("agent-one"), "/p/agent-one/api/jobs")

    def test_require_profile_rejects_invalid_or_unknown_profile(self):
        with self.assertRaises(main.HTTPException) as invalid:
            main.require_profile("../default")
        self.assertEqual(invalid.exception.status_code, 400)

        with patch.object(main, "list_profiles", return_value=[{"id": "default"}]):
            with self.assertRaises(main.HTTPException) as unknown:
                main.require_profile("agent-missing")
        self.assertEqual(unknown.exception.status_code, 404)

    def test_list_crons_aggregates_profiles_and_reports_partial_failures(self):
        profiles = [
            {"id": "default", "display_name": "Primary"},
            {"id": "agent-two", "display_name": "Second"},
        ]

        def relay(path, params=None, method="GET"):
            self.assertEqual(method, "GET")
            if path == "/api/jobs":
                return {"jobs": [{"id": "aaaaaaaaaaaa", "name": "A"}]}
            raise main.HTTPException(status_code=503, detail="profile unavailable")

        with (
            patch.object(main, "list_profiles", return_value=profiles),
            patch.object(main, "hermes_api_relay", side_effect=relay),
            patch.object(main, "load_cron_states", return_value=({}, 0)),
        ):
            result = main.list_crons(
                limit=50,
                offset=0,
                include_paused=False,
                sort_by="next_run_at",
                sort_order="asc",
            )

        self.assertEqual(result["total"], 1)
        self.assertEqual(result["data"][0]["profile"], "default")
        self.assertEqual(result["data"][0]["profile_display_name"], "Primary")
        self.assertEqual(result["data"][0]["key"], "default:aaaaaaaaaaaa")
        self.assertEqual(result["profile_errors"]["agent-two"]["status_code"], 503)

    def test_profile_mutation_validates_then_relays_to_named_profile(self):
        with (
            patch.object(main, "require_profile", return_value={"id": "agent-two"}),
            patch.object(main, "hermes_api_relay", return_value={"ok": True}) as relay,
        ):
            result = main.run_cronjob("agent-two", "aaaaaaaaaaaa")

        self.assertEqual(result, {"ok": True})
        relay.assert_called_once_with(
            "/p/agent-two/api/jobs/aaaaaaaaaaaa/run", method="POST"
        )

    def test_mark_all_read_updates_every_profile(self):
        class Cursor:
            def fetchall(self):
                return [("aaaaaaaaaaaa",), ("bbbbbbbbbbbb",)]

        class Connection:
            def __enter__(self):
                return self

            def __exit__(self, *_args):
                return False

            def execute(self, query):
                self.query = query
                return Cursor()

        connection = Connection()
        with patch.object(main.psycopg, "connect", return_value=connection):
            result = main.mark_all_crons_read()

        self.assertEqual(result, {"updated": 2, "unread_total": 0})
        self.assertIn("target_type = 'cronjob'", connection.query)
        self.assertNotIn("profile =", connection.query)


class FakeRequest:
    def __init__(self, payload):
        self.payload = payload

    async def body(self):
        return json.dumps(self.payload).encode()


class EventProfileTests(unittest.IsolatedAsyncioTestCase):
    async def test_ingest_requires_profile(self):
        request = FakeRequest(
            {"event_type": "job:end", "context": {"job_id": "aaaaaaaaaaaa"}}
        )
        with self.assertRaises(main.HTTPException) as missing:
            await main.ingest_event(request)
        self.assertEqual(missing.exception.status_code, 400)


if __name__ == "__main__":
    unittest.main()
