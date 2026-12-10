import contextlib
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError
from urllib.request import Request

from prefect_cloud import api_test
from prefect_cloud.titanic_flow import CHARTS, validate_outputs


class Response(io.BytesIO):
    status = 200


class FakeOpener:
    def __init__(self):
        self.requests = []

    def open(self, request, timeout):
        self.requests.append(request)
        if request.full_url.endswith("/deployments/filter"):
            return Response(json.dumps([{
                "name": "deployment",
                "paused": False,
                "schedules": [{
                    "active": True,
                    "schedule": {"cron": "*/2 * * * *"},
                    "parameters": {"secret": "not-for-output"},
                }],
            }]).encode())
        return Response(b"[]")


class ApiTests(unittest.TestCase):
    def test_selected_fields_only_and_four_requests(self):
        opener = FakeOpener()
        env = {
            "PREFECT_API_URL": "https://api.prefect.cloud/api/accounts/a/workspaces/b",
            "PREFECT_API_KEY": "test-key-not-for-output",
        }
        output = io.StringIO()
        with patch.dict(os.environ, env), patch.object(api_test, "build_opener", return_value=opener):
            with contextlib.redirect_stdout(output):
                api_test.main()
        self.assertEqual(len(opener.requests), 4)
        self.assertEqual(output.getvalue().count("HTTP 200"), 4)
        self.assertIn("*/2 * * * *", output.getvalue())
        self.assertNotIn("not-for-output", output.getvalue())
        for request in opener.requests:
            self.assertEqual(request.method, "POST")
            self.assertEqual(json.loads(request.data)["limit"], 10)

    def test_refuses_untrusted_url_and_redirect(self):
        env = {"PREFECT_API_URL": "https://evil.example/api/accounts/a/workspaces/b",
               "PREFECT_API_KEY": "secret"}
        with patch.dict(os.environ, env), patch.object(api_test, "build_opener") as opener:
            with self.assertRaises(ValueError):
                api_test.main()
            opener.assert_not_called()
        with self.assertRaises(HTTPError):
            api_test.NoRedirect().redirect_request(
                Request("https://api.prefect.cloud/"), None, 302, "Found", {},
                "https://evil.example/",
            )


class OutputTests(unittest.TestCase):
    def test_missing_and_invalid_outputs_fail(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            data = root / "data"
            data.mkdir()
            with self.assertRaises(FileNotFoundError):
                validate_outputs.fn(root)
            for name in ("titanic.csv", "pipeline_log.txt", *CHARTS):
                (data / name).write_text("content", encoding="utf-8")
            (data / "titanic_cleaned.csv").write_text("survived,age\n1,\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                validate_outputs.fn(root)


if __name__ == "__main__":
    unittest.main()
